"""Deterministic offline tests for Robin superseded drain, steer pending windows, timeout SSOT, and unified response cleanup."""

from __future__ import annotations

import asyncio
import base64
import logging
import os
import threading
import time
from collections.abc import Awaitable
from typing import cast

import aiohttp

from starlette.responses import Response

import ve.core.config as _m_ve_core_config
import ve.gemini.common.contracts as _m_ve_gemini_common_contracts
import ve.gemini.common.models as _m_ve_gemini_common_models
import ve.gemini.robin.actor as _m_ve_gemini_robin_actor
import ve.gemini.robin.auth as _m_ve_gemini_robin_auth
import ve.gemini.robin.client as _m_ve_gemini_robin_client
import ve.gemini.robin.h2_mux as _m_ve_gemini_robin_h2_mux
import ve.gemini.robin.payload as _m_ve_gemini_robin_payload
import ve.gemini.robin.projectors as _m_ve_gemini_robin_projectors
import ve.gemini.robin.relay_client as _m_ve_gemini_robin_relay_client
import ve.gemini.robin.state as _m_ve_gemini_robin_state
import ve.gemini.robin.stream_decoder as _m_ve_gemini_robin_stream_decoder
import ve.gemini.robin.tool_ledger as _m_ve_gemini_robin_tool_ledger
from ve.core.paths import _ve_get_global, _ve_patch_global
from ve.gemini.robin.test._robin_steer_fakes import (
    _SF46_CRED_ID,
    _SF46_DEVICE_ID,
    _SF46_PNG_1X1_B64,
    _RobinSteerFakeCaptureHandler,
    _RobinSteerFakeHttpResp,
    _RobinSteerFakeHttpSession,
    _RobinSteerFakeInflightConnect,
    _RobinSteerFakeManagedResp,
    _RobinSteerFakeMux,
    _RobinSteerFakeOpenClient,
    _RobinSteerFakeOpenedStream,
    _RobinSteerFakeSlowWriter,
    _RobinSteerFakeSyncOnlyResp,
    _Sf46DummyResp,
    _Sf46DummySession,
    _Sf46GateIter,
    _sf46_build_completed_pq_frame,
)
from ve.testing.registry import selftest


@selftest("gemini.robin", inline=True)
def test_robin_superseded_active_drain_and_pre_identity_pause() -> None:
    """BUG_REPRO: active superseded old stream drains past grace without livelock, blocks rollover/EOF reconnect, and pauses new pre_identity_timeout."""

    async def _run() -> None:
        spec = _m_ve_gemini_common_models.GeminiModelSpec.from_public_id(
            "gemini:app/gemini-4-neon"
        )
        assert spec is not None

        # 1. Active old stream emitting frames past grace_seconds is NOT killed by steer_done_event
        #    and completes naturally without 100% CPU busy-spin
        run_act = _m_ve_gemini_robin_projectors._RobinRunState(
            run_id="run_act_drain_01",
            session_key="sk_act_01",
            client_session_id="sk_act_01",
            principal_id=_SF46_CRED_ID,
            conversation_id="c_act_01",
            last_pq_data_monotonic=time.monotonic() - 100.0,
        )
        dec_act = _m_ve_gemini_robin_stream_decoder._RobinStreamDecoder(
            "cmpl_act", 1, spec.public_id, run=run_act
        )
        # Simulate long-parked actor (older than grace_seconds) to verify no 0ms false-kill
        dec_act.last_pq_activity_monotonic = time.monotonic() - 100.0
        pq_finished_naturally = False

        async def _active_pq_pump() -> None:
            nonlocal pq_finished_naturally
            for _ in range(5):
                await asyncio.sleep(0.04)
                run_act.last_pq_data_monotonic = time.monotonic()
            pq_finished_naturally = True

        pq_t = asyncio.create_task(_active_pq_pump())
        sess_act = _Sf46DummySession()
        actor_act = _m_ve_gemini_robin_actor._RobinRunActor(
            session_id="sk_act_01",
            session_key="sk_act_01",
            boot_key="sk_act_01",
            full_key="",
            http_session=cast(aiohttp.ClientSession, sess_act),
            response=_Sf46DummyResp(),
            iterator=_Sf46GateIter(b""),
            decoder=dec_act,
            run=run_act,
            conversation_id="c_act_01",
            mux_queue=asyncio.Queue(),
            pq_pump_task=pq_t,
        )
        steer_done = asyncio.Event()
        drain_t = asyncio.create_task(
            _m_ve_gemini_robin_client._drain_and_close_superseded_actor(
                actor_act, steer_done, grace_seconds=0.12
            )
        )
        await asyncio.sleep(0.06)
        # Trigger steer_done while old stream is actively outputting -> must NOT kill pq_t
        steer_done.set()
        await asyncio.wait_for(drain_t, timeout=2.0)
        assert pq_finished_naturally is True
        assert sess_act.closed is True

        # 2. superseded_by_steer=True causes _pq_handle_unplanned_eof to return 8-tuple immediately
        eof_res = await actor_act._pq_handle_unplanned_eof(
            use_rollover_watchdog=True,
            active_recovery_fault=None,
            next_rollover_deadline=999.0,
            no_progress_reconnects=0,
            tool_wait_timeouts=0,
            in_unplanned_reconnect=False,
            progress_at_stream_open=(0, 0),
            live_max_at_stream_open=0,
        )
        assert len(eof_res) == 8
        assert eof_res[0] is False

        # 3. _remaining_pre_identity_timeout pauses while unparked old run in _ROBIN_ACTIVE_RUNS is active
        old_live_run = _m_ve_gemini_robin_projectors._RobinRunState(
            run_id="run_old_live_preid",
            session_key="sk_preid_01",
            client_session_id="sk_preid_01",
            principal_id=_SF46_CRED_ID,
            conversation_id="c_preid_01",
            execution_state="RUNNING",
            last_pq_data_monotonic=time.monotonic(),
        )
        new_steer_run = _m_ve_gemini_robin_projectors._RobinRunState(
            run_id="run_new_steer_preid",
            session_key="sk_preid_01",
            client_session_id="sk_preid_01",
            principal_id=_SF46_CRED_ID,
            conversation_id="c_preid_01",
            execution_state="RUNNING",
        )
        _m_ve_gemini_robin_state._robin_register_active_run(old_live_run)
        try:
            cli = _m_ve_gemini_robin_client.GeminiHTTPClient(
                credentials=[], backend=_m_ve_core_config.GEMINI_BACKEND_ROBIN
            )
            dec_new = _m_ve_gemini_robin_stream_decoder._RobinStreamDecoder(
                "cmpl_np", 1, spec.public_id, run=new_steer_run
            )
            act_new = _m_ve_gemini_robin_actor._RobinRunActor(
                session_id="sk_preid_01",
                session_key="sk_preid_01",
                boot_key="sk_preid_01",
                full_key="",
                http_session=cast(aiohttp.ClientSession, _Sf46DummySession()),
                response=_Sf46DummyResp(),
                iterator=_Sf46GateIter(b""),
                decoder=dec_new,
                run=new_steer_run,
                mux_queue=asyncio.Queue(),
            )
            att_new = _m_ve_gemini_robin_state._RobinAttemptContext(
                attempt_index=0,
                actor=act_new,
                decoder=dec_new,
                run=new_steer_run,
                session_id="sk_preid_01",
                superseded_actor=None,
                superseded_conv_id="c_preid_01",
            )
            now_t = time.monotonic()
            ls_pre = cli._StreamLoopState(
                spec=spec,
                base_payload={},
                messages=[],
                request=None,
                completion_id="cmpl_np",
                created_ts=1,
                session_key="sk_preid_01",
                boot_key="sk_preid_01",
                full_key="",
                robin_tools=[],
                has_robin_tools=False,
                prompt_context="",
                dsh_sandbox_mode="workspace-write",
                dsh_approval_policy="ask",
                active_principal=_SF46_CRED_ID,
                is_auxiliary_req=False,
                is_compaction_req=False,
                mid_turn_compacted=False,
                tail_human_user_texts=[],
                tail_human_attachments=[],
                idle_reminder_interval=60.0,
                pre_identity_timeout=10.0,
                poll_wait_timeout=0.1,
                attempt_started_monotonic=now_t - 50.0,
                pre_identity_anchor_monotonic=now_t - 50.0,
            )
            # Old run is actively outputting -> pre_identity_timeout pauses and remains > 0
            rem_active = cli._remaining_pre_identity_timeout(ls_pre, att_new, now_t)
            assert rem_active > 0.0
            assert ls_pre.pre_identity_anchor_monotonic == now_t

            # Once old run terminates, pre_identity_timeout resumes counting down
            old_live_run.execution_state = "TERMINAL"
            rem_after = cli._remaining_pre_identity_timeout(
                ls_pre, att_new, now_t + 11.0
            )
            assert rem_after <= 0.0
        finally:
            _m_ve_gemini_robin_state._robin_unregister_active_run(
                old_live_run.run_id, record_ended=False
            )

    asyncio.run(_run())


@selftest("gemini.robin", inline=True)
def test_robin_steer_pending_window_and_open_stream_observability() -> None:
    """Verify steer_pending guards active/parked runs during steer open window and _open_stream emits open_stream_error."""

    async def _run() -> None:
        spec = _m_ve_gemini_common_models.GeminiModelSpec.from_public_id(
            "gemini:app/gemini-4-neon"
        )
        assert spec is not None
        orig_dbg = _ve_get_global("_gemini_debug_log_event")
        orig_abort = _ve_get_global("_robin_send_abort_generation")
        orig_desktop_id = _ve_get_global("_robin_desktop_identity")
        dbg_events: list[tuple[str, str, dict[str, object]]] = []
        abort_calls: list[tuple[str, str]] = []

        def _cap_dbg(sid: str, evt: str, data: dict[str, object] | None = None) -> None:
            dbg_events.append((sid, evt, dict(data or {})))

        async def _fake_abort(
            session: object,
            access_token: str,
            conv_id: str,
            req_id: str,
            **kwargs: object,
        ) -> bool:
            _ = (session, access_token, kwargs)
            abort_calls.append((conv_id, req_id))
            return True

        orig_get_mux = _ve_get_global("_robin_get_http2_mux")

        async def _offline_get_mux(*_args: object, **_kwargs: object) -> object:
            raise RuntimeError("offline_h2_disabled_in_selftest")

        _ve_patch_global("_gemini_debug_log_event", _cap_dbg)
        _ve_patch_global("_robin_send_abort_generation", _fake_abort)
        _ve_patch_global("_robin_get_http2_mux", _offline_get_mux)
        try:
            # 1. steer_pending window guards _robin_find_active_steer_run_for_keys,
            #    _robin_park_stream, _robin_resolve_parked_actor_for_turn,
            #    _robin_release_parked_stream_sync, _robin_rollback_attempt_continuation,
            #    _cleanup_robin_attempt, and stream_decoder activate_veh_mcp_server.
            sid = "sk_a1_steer_pending_01"
            run_a = _m_ve_gemini_robin_projectors._RobinRunState(
                run_id="run_a1_window_01",
                session_key=sid,
                client_session_id=sid,
                principal_id=_SF46_CRED_ID,
                boot_key=sid,
                conversation_id="c_a1_01",
                request_id="r_a1_01",
                relay_enabled=True,
                execution_state="RUNNING",
            )
            run_a.steer_pending = True
            dec_a = _m_ve_gemini_robin_stream_decoder._RobinStreamDecoder(
                "cmpl_a1", 1, spec.public_id, run=run_a
            )
            sess_a = _Sf46DummySession()
            actor_a = _m_ve_gemini_robin_actor._RobinRunActor(
                session_id=sid,
                session_key=sid,
                boot_key=sid,
                full_key="",
                http_session=cast(aiohttp.ClientSession, sess_a),
                response=_Sf46DummyResp(),
                iterator=_Sf46GateIter(b""),
                decoder=dec_a,
                run=run_a,
                conversation_id="c_a1_01",
                request_id="r_a1_01",
                access_token="tok_a1",
                mux_queue=asyncio.Queue(),
            )
            _m_ve_gemini_robin_state._robin_register_active_run(run_a)
            try:
                # Same-session steer_pending run/actor surfaces conflict without popping parked actor
                assert (
                    _m_ve_gemini_robin_state._robin_find_active_steer_run_for_keys(
                        [sid]
                    )
                    is run_a
                )
                with _m_ve_gemini_robin_state._ROBIN_PARKED_STREAMS_LOCK:
                    _m_ve_gemini_robin_state._ROBIN_PARKED_STREAMS[sid] = actor_a
                tv_a = _m_ve_gemini_robin_payload._gemini_parse_transcript(
                    [{"role": "user", "content": "follow up steer"}]
                )
                resolved_a, kind_a, _ = (
                    _m_ve_gemini_robin_state._robin_resolve_parked_actor_for_turn(
                        tv_a,
                        session_id=sid,
                        session_key=sid,
                        boot_key=sid,
                        pop_matched=True,
                    )
                )
                assert resolved_a is actor_a and kind_a == "CONCURRENT_MID_TURN_STEER"
                assert (
                    _m_ve_gemini_robin_state._robin_peek_parked_stream(sid) is actor_a
                )

                # _robin_park_stream preserves steer_pending actor in its run:: slot
                run_b = _m_ve_gemini_robin_projectors._RobinRunState(
                    run_id="run_a1_other_02",
                    session_key=sid,
                    client_session_id=sid,
                    principal_id=_SF46_CRED_ID,
                    boot_key=sid,
                    conversation_id="c_a1_02",
                    request_id="r_a1_02",
                )
                dec_b = _m_ve_gemini_robin_stream_decoder._RobinStreamDecoder(
                    "cmpl_a1_b", 1, spec.public_id, run=run_b
                )
                sess_b = _Sf46DummySession()
                actor_b = _m_ve_gemini_robin_actor._RobinRunActor(
                    session_id=sid,
                    session_key=sid,
                    boot_key=sid,
                    full_key="",
                    http_session=cast(aiohttp.ClientSession, sess_b),
                    response=_Sf46DummyResp(),
                    iterator=_Sf46GateIter(b""),
                    decoder=dec_b,
                    run=run_b,
                    conversation_id="c_a1_02",
                    request_id="r_a1_02",
                    mux_queue=asyncio.Queue(),
                )
                _m_ve_gemini_robin_state._robin_park_stream(sid, actor_b)
                assert (
                    _m_ve_gemini_robin_state._robin_peek_parked_stream(
                        f"run::{run_a.run_id}"
                    )
                    is actor_a
                )
                assert sess_a.closed is False

                # stream_decoder blocks activate_veh_mcp_server while steer_pending
                dec_a._ingest_raw_tool_calls(
                    [
                        {
                            "name": "client:execute_mcp",
                            "id": "call_a1_pending",
                            "args": {
                                "ServerName": "veh",
                                "ToolName": _m_ve_gemini_common_models.GEMINI_ROBIN_VEH_MCP_STEER_TOOL_NAME,
                            },
                        }
                    ]
                )
                assert dec_a.pending_veh_mention_steer is False
                assert len(dec_a.pending_ert_outbound_frames) == 1

                # _cleanup_robin_attempt must NOT send AbortGeneration when steer_pending=True
                cred_a = _m_ve_gemini_common_models.GeminiOAuthCredential(
                    credential_id=_SF46_CRED_ID,
                    auth_method="gemini_app",
                    access_token="tok_a1",
                )
                client_a = _m_ve_gemini_robin_client.GeminiHTTPClient(
                    credentials=[cred_a],
                    backend=_m_ve_core_config.GEMINI_BACKEND_ROBIN,
                )
                ls_a = client_a._StreamLoopState(
                    spec=spec,
                    base_payload={"_ve_session_id": sid},
                    messages=[{"role": "user", "content": "hi"}],
                    request=None,
                    completion_id="cmpl_a1",
                    created_ts=1,
                    session_key=sid,
                    boot_key=sid,
                    full_key="",
                    robin_tools=[],
                    has_robin_tools=False,
                    prompt_context="",
                    dsh_sandbox_mode="workspace-write",
                    dsh_approval_policy="ask",
                    active_principal=_SF46_CRED_ID,
                    is_auxiliary_req=False,
                    is_compaction_req=False,
                    mid_turn_compacted=False,
                    tail_human_user_texts=[],
                    tail_human_attachments=[],
                    idle_reminder_interval=60.0,
                    pre_identity_timeout=60.0,
                    poll_wait_timeout=0.1,
                )
                att_a = _m_ve_gemini_robin_state._RobinAttemptContext(
                    attempt_index=0,
                    actor=actor_a,
                    decoder=dec_a,
                    run=run_a,
                    session_id=sid,
                    session_key=sid,
                    boot_key=sid,
                    full_key="",
                    messages=[{"role": "user", "content": "hi"}],
                    provisional_stored=True,
                    client_disconnected=True,
                )
                assert (
                    _m_ve_gemini_robin_state._robin_rollback_attempt_continuation(
                        att_a, session_id=sid
                    )
                    is False
                )
                await client_a._cleanup_robin_attempt(ls_a, att_a)
                assert not abort_calls
                assert run_a.cancellation_state == "NONE"
                assert att_a.actor_closed is False
                assert sess_a.closed is False
                assert run_a.deferred_cleanup_callback is not None

                # When external steer fails and resets steer_pending=False, deferred cleanup runs
                deferred_cb = run_a.deferred_cleanup_callback
                run_a.deferred_cleanup_callback = None
                run_a.steer_pending = False
                await deferred_cb()
                assert abort_calls == [("c_a1_01", "r_a1_01")]
                assert att_a.actor_closed is True
                assert sess_a.closed is True

                # _robin_release_parked_stream_sync skips remote abort while steer_pending
                run_a.steer_pending = True
                run_a.execution_state = "RUNNING"
                abort_calls.clear()
                _m_ve_gemini_robin_state._robin_release_parked_stream_sync(
                    actor_a, abort_remote=True
                )
                await asyncio.sleep(0.05)
                assert not abort_calls
            finally:
                with _m_ve_gemini_robin_state._ROBIN_PARKED_STREAMS_LOCK:
                    for k in list(_m_ve_gemini_robin_state._ROBIN_PARKED_STREAMS):
                        if k in (sid, f"run::{run_a.run_id}", f"run::{run_b.run_id}"):
                            _m_ve_gemini_robin_state._ROBIN_PARKED_STREAMS.pop(k, None)
                _m_ve_gemini_robin_state._robin_unregister_active_run(
                    run_a.run_id, record_ended=False
                )

            # 1b. Concurrent steer conflict (409) via real _gemini_refresh_robin_turn_plan
            #     preserves both Relay binding and live parked actor in _ROBIN_PARKED_STREAMS.
            sid_409 = "sk_a1_conflict_409"
            run_409 = _m_ve_gemini_robin_projectors._RobinRunState(
                run_id="run_a1_409",
                session_key=sid_409,
                client_session_id=sid_409,
                principal_id=_SF46_CRED_ID,
                boot_key=sid_409,
                conversation_id="c_a1_409",
                request_id="r_a1_409",
                execution_state="RUNNING",
                initial_messages=[{"role": "user", "content": "turn 1"}],
            )
            run_409.steer_pending = True
            dec_409 = _m_ve_gemini_robin_stream_decoder._RobinStreamDecoder(
                "cmpl_a1_409", 1, spec.public_id, run=run_409
            )
            sess_409 = _Sf46DummySession()
            resp_409 = _Sf46DummyResp()
            actor_409 = _m_ve_gemini_robin_actor._RobinRunActor(
                session_id=sid_409,
                session_key=sid_409,
                boot_key=sid_409,
                full_key="",
                http_session=cast(aiohttp.ClientSession, sess_409),
                response=resp_409,
                iterator=_Sf46GateIter(b""),
                decoder=dec_409,
                run=run_409,
                conversation_id="c_a1_409",
                request_id="r_a1_409",
                access_token="tok_409",
                mux_queue=asyncio.Queue(),
            )
            _m_ve_gemini_robin_relay_client._relay_bind_active_run(run_409, None)
            _m_ve_gemini_robin_state._robin_register_active_run(run_409)
            with _m_ve_gemini_robin_state._ROBIN_PARKED_STREAMS_LOCK:
                _m_ve_gemini_robin_state._ROBIN_PARKED_STREAMS[sid_409] = actor_409
            try:
                cred_409 = _m_ve_gemini_common_models.GeminiOAuthCredential(
                    credential_id=_SF46_CRED_ID,
                    auth_method="gemini_app",
                    access_token="tok_409",
                )
                client_409 = _m_ve_gemini_robin_client.GeminiHTTPClient(
                    credentials=[cred_409],
                    backend=_m_ve_core_config.GEMINI_BACKEND_ROBIN,
                )
                stream_409, err_409 = await client_409.chat_stream(
                    spec,
                    {
                        "_ve_session_id": sid_409,
                        "_ve_session_key": sid_409,
                        "_ve_boot_key": sid_409,
                    },
                    [
                        {"role": "user", "content": "turn 1"},
                        {"role": "user", "content": "steer conflict"},
                    ],
                )
                assert (
                    stream_409 is None
                    and err_409 is not None
                    and err_409.status_code == 409
                )
                # Active relay binding & parked actor for run_409 must remain intact and alive
                assert (
                    run_409.run_id in _m_ve_gemini_robin_relay_client._RELAY_ACTIVE_RUNS
                )
                assert (
                    _m_ve_gemini_robin_state._robin_peek_parked_stream(sid_409)
                    is actor_409
                )
                assert sess_409.closed is False
                assert resp_409.released is False
            finally:
                with _m_ve_gemini_robin_state._ROBIN_PARKED_STREAMS_LOCK:
                    _m_ve_gemini_robin_state._ROBIN_PARKED_STREAMS.pop(sid_409, None)
                _m_ve_gemini_robin_relay_client._relay_clear_active_run(run_409)
                _m_ve_gemini_robin_state._robin_unregister_active_run(
                    run_409.run_id, record_ended=False
                )

            # 1c. Non-parked active stream disconnects during steer_pending window + external steer succeeds
            #     -> deferred cleanup skips remote abort/rollback while closing http_session, pq_pump_task,
            #        and unregistering from _ROBIN_ACTIVE_RUNS.
            sid_np = "sk_a1_nonparked_steer_ok"
            run_np = _m_ve_gemini_robin_projectors._RobinRunState(
                run_id="run_a1_nonparked_ok",
                session_key=sid_np,
                client_session_id=sid_np,
                principal_id=_SF46_CRED_ID,
                boot_key=sid_np,
                conversation_id="c_a1_np_1",
                request_id="r_a1_np_1",
                execution_state="RUNNING",
                initial_messages=[{"role": "user", "content": "turn 1 np"}],
            )
            dec_np = _m_ve_gemini_robin_stream_decoder._RobinStreamDecoder(
                "cmpl_a1_np", 1, spec.public_id, run=run_np
            )
            sess_np = _Sf46DummySession()

            async def _np_pq_pump() -> None:
                await asyncio.sleep(60.0)

            pq_task_np = asyncio.create_task(_np_pq_pump())
            actor_np = _m_ve_gemini_robin_actor._RobinRunActor(
                session_id=sid_np,
                session_key=sid_np,
                boot_key=sid_np,
                full_key="",
                http_session=cast(aiohttp.ClientSession, sess_np),
                response=_Sf46DummyResp(),
                iterator=_Sf46GateIter(b""),
                decoder=dec_np,
                run=run_np,
                conversation_id="c_a1_np_1",
                request_id="r_a1_np_1",
                access_token="tok_np",
                mux_queue=asyncio.Queue(),
                pq_pump_task=pq_task_np,
            )
            cred_np = _m_ve_gemini_common_models.GeminiOAuthCredential(
                credential_id=_SF46_CRED_ID,
                auth_method="gemini_app",
                access_token="tok_np",
            )
            client_np_orig = _m_ve_gemini_robin_client.GeminiHTTPClient(
                credentials=[cred_np],
                backend=_m_ve_core_config.GEMINI_BACKEND_ROBIN,
            )
            ls_np = client_np_orig._StreamLoopState(
                spec=spec,
                base_payload={"_ve_session_id": sid_np},
                messages=[{"role": "user", "content": "turn 1 np"}],
                request=None,
                completion_id="cmpl_a1_np",
                created_ts=1,
                session_key=sid_np,
                boot_key=sid_np,
                full_key="",
                robin_tools=[],
                has_robin_tools=False,
                prompt_context="",
                dsh_sandbox_mode="workspace-write",
                dsh_approval_policy="ask",
                active_principal=_SF46_CRED_ID,
                is_auxiliary_req=False,
                is_compaction_req=False,
                mid_turn_compacted=False,
                tail_human_user_texts=[],
                tail_human_attachments=[],
                idle_reminder_interval=60.0,
                pre_identity_timeout=60.0,
                poll_wait_timeout=0.1,
            )
            att_np = _m_ve_gemini_robin_state._RobinAttemptContext(
                attempt_index=0,
                actor=actor_np,
                decoder=dec_np,
                run=run_np,
                session_id=sid_np,
                session_key=sid_np,
                boot_key=sid_np,
                full_key="",
                messages=[{"role": "user", "content": "turn 1 np"}],
            )
            steer_sess_np = _Sf46DummySession()

            async def _open_np(
                s: _m_ve_gemini_common_models.GeminiModelSpec,
                bp: dict[str, object],
            ) -> tuple[_m_ve_gemini_robin_actor._GeminiOpenedStream | None, None]:
                _ = (s, bp)
                assert run_np.steer_pending is True
                # Simulate original non-parked stream disconnecting mid-open
                await client_np_orig._cleanup_robin_attempt(ls_np, att_np)
                assert att_np.actor_closed is False
                assert sess_np.closed is False
                assert run_np.deferred_cleanup_callback is not None
                frame_ok = _sf46_build_completed_pq_frame(
                    "c_a1_np_1", "r_a1_np_2", "rc_a1_np_2", "steer done"
                )
                return (
                    _RobinSteerFakeOpenedStream.build(
                        frame=frame_ok,
                        session=steer_sess_np,
                        access_token="tok_np",
                    ),
                    None,
                )

            _m_ve_gemini_robin_state._robin_register_active_run(run_np)
            abort_calls.clear()
            try:
                client_np_steer = _RobinSteerFakeOpenClient(
                    credentials=[cred_np],
                    backend=_m_ve_core_config.GEMINI_BACKEND_ROBIN,
                    open_stream_fn=_open_np,
                )
                st_np, err_np = await client_np_steer.chat_stream(
                    spec,
                    {
                        "_ve_session_id": sid_np,
                        "_ve_session_key": sid_np,
                        "_ve_boot_key": sid_np,
                    },
                    [
                        {"role": "user", "content": "turn 1 np"},
                        {"role": "user", "content": "steer now np"},
                    ],
                )
                assert err_np is None and st_np is not None
                async for _ in st_np:
                    pass
                assert not abort_calls
                assert att_np.actor_closed is True
                assert sess_np.closed is True
                assert pq_task_np.done() is True
                assert (
                    run_np.run_id not in _m_ve_gemini_common_models._ROBIN_ACTIVE_RUNS
                )
            finally:
                if not pq_task_np.done():
                    pq_task_np.cancel()
                    await asyncio.gather(pq_task_np, return_exceptions=True)
                _m_ve_gemini_robin_state._robin_unregister_active_run(
                    run_np.run_id, record_ended=False
                )

            # 1e. External steer _open_stream returns 502 via real chat_stream ->
            #     _release_owned_steer_pending() resets steer_pending=False and invokes
            #     deferred_cleanup_callback to abort & close the disconnected original run.
            sid_fail_def = "sk_a1_steer_502_deferred"
            run_fd = _m_ve_gemini_robin_projectors._RobinRunState(
                run_id="run_a1_steer_502_def",
                session_key=sid_fail_def,
                client_session_id=sid_fail_def,
                principal_id=_SF46_CRED_ID,
                boot_key=sid_fail_def,
                conversation_id="c_a1_fd_1",
                request_id="r_a1_fd_1",
                execution_state="RUNNING",
                initial_messages=[{"role": "user", "content": "turn 1 fd"}],
            )
            dec_fd = _m_ve_gemini_robin_stream_decoder._RobinStreamDecoder(
                "cmpl_a1_fd", 1, spec.public_id, run=run_fd
            )
            sess_fd = _Sf46DummySession()
            actor_fd = _m_ve_gemini_robin_actor._RobinRunActor(
                session_id=sid_fail_def,
                session_key=sid_fail_def,
                boot_key=sid_fail_def,
                full_key="",
                http_session=cast(aiohttp.ClientSession, sess_fd),
                response=_Sf46DummyResp(),
                iterator=_Sf46GateIter(b""),
                decoder=dec_fd,
                run=run_fd,
                conversation_id="c_a1_fd_1",
                request_id="r_a1_fd_1",
                access_token="tok_fd",
                mux_queue=asyncio.Queue(),
            )
            ls_fd = _m_ve_gemini_robin_client.GeminiHTTPClient._StreamLoopState(
                spec=spec,
                base_payload={"_ve_session_id": sid_fail_def},
                messages=[{"role": "user", "content": "turn 1 fd"}],
                request=None,
                completion_id="cmpl_a1_fd",
                created_ts=1,
                session_key=sid_fail_def,
                boot_key=sid_fail_def,
                full_key="",
                robin_tools=[],
                has_robin_tools=False,
                prompt_context="",
                dsh_sandbox_mode="workspace-write",
                dsh_approval_policy="ask",
                active_principal=_SF46_CRED_ID,
                is_auxiliary_req=False,
                is_compaction_req=False,
                mid_turn_compacted=False,
                tail_human_user_texts=[],
                tail_human_attachments=[],
                idle_reminder_interval=60.0,
                pre_identity_timeout=60.0,
                poll_wait_timeout=0.1,
            )
            att_fd = _m_ve_gemini_robin_state._RobinAttemptContext(
                attempt_index=0,
                actor=actor_fd,
                decoder=dec_fd,
                run=run_fd,
                session_id=sid_fail_def,
                session_key=sid_fail_def,
                boot_key=sid_fail_def,
                full_key="",
                messages=[{"role": "user", "content": "turn 1 fd"}],
                client_disconnected=True,
            )
            client_fd_orig = _m_ve_gemini_robin_client.GeminiHTTPClient(
                credentials=[cred_np],
                backend=_m_ve_core_config.GEMINI_BACKEND_ROBIN,
            )

            async def _open_fd(
                s: _m_ve_gemini_common_models.GeminiModelSpec,
                bp: dict[str, object],
            ) -> tuple[
                _m_ve_gemini_robin_actor._GeminiOpenedStream | None,
                Response | None,
            ]:
                _ = (s, bp)
                assert run_fd.steer_pending is True
                await client_fd_orig._cleanup_robin_attempt(ls_fd, att_fd)
                assert att_fd.actor_closed is False
                assert run_fd.deferred_cleanup_callback is not None
                return (
                    None,
                    _m_ve_gemini_robin_client.JSONResponse(
                        {"error": {"message": "bad gateway"}}, status_code=502
                    ),
                )

            _m_ve_gemini_robin_state._robin_register_active_run(run_fd)
            abort_calls.clear()
            try:
                client_fd_steer = _RobinSteerFakeOpenClient(
                    credentials=[cred_np],
                    backend=_m_ve_core_config.GEMINI_BACKEND_ROBIN,
                    open_stream_fn=_open_fd,
                )
                st_fd, err_fd = await client_fd_steer.chat_stream(
                    spec,
                    {
                        "_ve_session_id": sid_fail_def,
                        "_ve_session_key": sid_fail_def,
                        "_ve_boot_key": sid_fail_def,
                    },
                    [
                        {"role": "user", "content": "turn 1 fd"},
                        {"role": "user", "content": "steer 502 fd"},
                    ],
                )
                assert st_fd is None and err_fd is not None
                assert getattr(err_fd, "status_code", None) == 502
                assert run_fd.steer_pending is False
                assert run_fd.deferred_cleanup_callback is None
                assert abort_calls == [("c_a1_fd_1", "r_a1_fd_1")]
                assert att_fd.actor_closed is True
                assert sess_fd.closed is True
            finally:
                _m_ve_gemini_robin_state._robin_unregister_active_run(
                    run_fd.run_id, record_ended=False
                )

            # 1f. External steer _open_stream returns transient 502 against a healthy parked
            #     actor -> original parked actor is re-parked alive in _ROBIN_PARKED_STREAMS.
            sid_repark = "sk_a1_steer_502_repark"
            run_rp = _m_ve_gemini_robin_projectors._RobinRunState(
                run_id="run_a1_steer_502_rp",
                session_key=sid_repark,
                client_session_id=sid_repark,
                principal_id=_SF46_CRED_ID,
                boot_key=sid_repark,
                conversation_id="c_a1_rp_1",
                request_id="r_a1_rp_1",
                execution_state="RUNNING",
                initial_messages=[{"role": "user", "content": "turn 1 rp"}],
            )
            dec_rp = _m_ve_gemini_robin_stream_decoder._RobinStreamDecoder(
                "cmpl_a1_rp", 1, spec.public_id, run=run_rp
            )
            sess_rp = _Sf46DummySession()
            resp_rp = _Sf46DummyResp()
            actor_rp = _m_ve_gemini_robin_actor._RobinRunActor(
                session_id=sid_repark,
                session_key=sid_repark,
                boot_key=sid_repark,
                full_key="",
                http_session=cast(aiohttp.ClientSession, sess_rp),
                response=resp_rp,
                iterator=_Sf46GateIter(b""),
                decoder=dec_rp,
                run=run_rp,
                conversation_id="c_a1_rp_1",
                request_id="r_a1_rp_1",
                access_token="tok_rp",
                mux_queue=asyncio.Queue(),
            )

            async def _open_rp(
                s: _m_ve_gemini_common_models.GeminiModelSpec,
                bp: dict[str, object],
            ) -> tuple[
                _m_ve_gemini_robin_actor._GeminiOpenedStream | None,
                Response | None,
            ]:
                _ = (s, bp)
                assert run_rp.steer_pending is True
                return (
                    None,
                    _m_ve_gemini_robin_client.JSONResponse(
                        {"error": {"message": "transient 502"}}, status_code=502
                    ),
                )

            _m_ve_gemini_robin_state._robin_register_active_run(run_rp)
            _m_ve_gemini_robin_state._robin_park_stream(sid_repark, actor_rp)
            try:
                client_rp_steer = _RobinSteerFakeOpenClient(
                    credentials=[cred_np],
                    backend=_m_ve_core_config.GEMINI_BACKEND_ROBIN,
                    open_stream_fn=_open_rp,
                )
                st_rp, err_rp = await client_rp_steer.chat_stream(
                    spec,
                    {
                        "_ve_session_id": sid_repark,
                        "_ve_session_key": sid_repark,
                        "_ve_boot_key": sid_repark,
                    },
                    [
                        {"role": "user", "content": "turn 1 rp"},
                        {"role": "user", "content": "steer transient 502 rp"},
                    ],
                )
                assert st_rp is None and err_rp is not None
                assert getattr(err_rp, "status_code", None) == 502
                assert run_rp.steer_pending is False
                assert sess_rp.closed is False
                assert resp_rp.released is False
                assert (
                    _m_ve_gemini_robin_state._robin_peek_parked_stream(sid_repark)
                    is actor_rp
                )
            finally:
                with _m_ve_gemini_robin_state._ROBIN_PARKED_STREAMS_LOCK:
                    for krp in (sid_repark, f"run::{run_rp.run_id}"):
                        _m_ve_gemini_robin_state._ROBIN_PARKED_STREAMS.pop(krp, None)
                _m_ve_gemini_robin_state._robin_unregister_active_run(
                    run_rp.run_id, record_ended=False
                )

            # 1d. TOCTOU during await _robin_ensure_attempt_remote_identity: if concurrent steer
            #     sets steer_pending=True mid-await, _cleanup_robin_attempt must NOT cancel pumps,
            #     mutate cancellation_state, or send AbortGeneration, and must attach deferred cleanup.
            sid_tc = "sk_a1_toctou_abort"
            run_tc = _m_ve_gemini_robin_projectors._RobinRunState(
                run_id="run_a1_toctou_01",
                session_key=sid_tc,
                client_session_id=sid_tc,
                principal_id=_SF46_CRED_ID,
                boot_key=sid_tc,
                conversation_id="c_a1_tc",
                request_id="r_a1_tc",
                execution_state="RUNNING",
            )
            run_tc.steer_pending = False
            dec_tc = _m_ve_gemini_robin_stream_decoder._RobinStreamDecoder(
                "cmpl_a1_tc", 1, spec.public_id, run=run_tc
            )
            sess_tc = _Sf46DummySession()
            pq_task_tc = asyncio.create_task(asyncio.sleep(60.0))
            actor_tc = _m_ve_gemini_robin_actor._RobinRunActor(
                session_id=sid_tc,
                session_key=sid_tc,
                boot_key=sid_tc,
                full_key="",
                http_session=cast(aiohttp.ClientSession, sess_tc),
                response=_Sf46DummyResp(),
                iterator=_Sf46GateIter(b""),
                decoder=dec_tc,
                run=run_tc,
                conversation_id="c_a1_tc",
                request_id="r_a1_tc",
                access_token="tok_tc",
                mux_queue=asyncio.Queue(),
                pq_pump_task=pq_task_tc,
            )
            ls_tc = client_np_orig._StreamLoopState(
                spec=spec,
                base_payload={"_ve_session_id": sid_tc},
                messages=[{"role": "user", "content": "turn 1 tc"}],
                request=None,
                completion_id="cmpl_a1_tc",
                created_ts=1,
                session_key=sid_tc,
                boot_key=sid_tc,
                full_key="",
                robin_tools=[],
                has_robin_tools=False,
                prompt_context="",
                dsh_sandbox_mode="workspace-write",
                dsh_approval_policy="ask",
                active_principal=_SF46_CRED_ID,
                is_auxiliary_req=False,
                is_compaction_req=False,
                mid_turn_compacted=False,
                tail_human_user_texts=[],
                tail_human_attachments=[],
                idle_reminder_interval=60.0,
                pre_identity_timeout=60.0,
                poll_wait_timeout=0.1,
            )
            att_tc = _m_ve_gemini_robin_state._RobinAttemptContext(
                attempt_index=0,
                actor=actor_tc,
                decoder=dec_tc,
                run=run_tc,
                session_id=sid_tc,
                session_key=sid_tc,
                boot_key=sid_tc,
                full_key="",
                messages=[{"role": "user", "content": "turn 1 tc"}],
                client_disconnected=True,
            )
            orig_ensure_id = _ve_get_global("_robin_ensure_attempt_remote_identity")

            async def _toctou_ensure_id(*_a: object, **_kw: object) -> tuple[str, str]:
                run_tc.steer_pending = True
                return "c_a1_tc", "r_a1_tc"

            _ve_patch_global("_robin_ensure_attempt_remote_identity", _toctou_ensure_id)
            abort_calls.clear()
            try:
                await client_np_orig._cleanup_robin_attempt(ls_tc, att_tc)
                assert not abort_calls
                assert run_tc.cancellation_state == "NONE"
                assert pq_task_tc.done() is False
                assert att_tc.actor_closed is False
                assert sess_tc.closed is False
                assert run_tc.deferred_cleanup_callback is not None
            finally:
                _ve_patch_global(
                    "_robin_ensure_attempt_remote_identity", orig_ensure_id
                )
                if not pq_task_tc.done():
                    pq_task_tc.cancel()
                    await asyncio.gather(pq_task_tc, return_exceptions=True)

            # 2. _open_stream observability: no_credentials 503, early ensure_access_token error,
            #    desktop_identity 503, HTTP >= 400 + refresh_401 error, and CancelledError.
            no_cred_client = _m_ve_gemini_robin_client.GeminiHTTPClient(
                credentials=[],
                backend=_m_ve_core_config.GEMINI_BACKEND_ROBIN,
            )
            dbg_events.clear()
            opened_0, err_0 = await no_cred_client._open_stream(
                spec, {"_ve_session_id": "sid_obs_0"}
            )
            assert opened_0 is None and err_0 is not None and err_0.status_code == 503
            obs_err_0 = [
                d
                for s, e, d in dbg_events
                if s == "sid_obs_0" and e == "open_stream_error"
            ]
            assert obs_err_0 and obs_err_0[-1]["open_stage"] == "no_credentials"
            assert obs_err_0[-1]["status_code"] == 503

            cred_obs = _m_ve_gemini_common_models.GeminiOAuthCredential(
                credential_id=_SF46_CRED_ID,
                auth_method="gemini_app",
                access_token="tok_obs",
            )
            captured_timeouts: list[aiohttp.ClientTimeout] = []

            class _ObsClient(_m_ve_gemini_robin_client.GeminiHTTPClient):
                mode: str = "token_err"

                async def ensure_access_token(
                    self,
                    session: aiohttp.ClientSession,
                    cred: _m_ve_gemini_common_models.GeminiOAuthCredential,
                    *,
                    force_refresh: bool = False,
                ) -> str:
                    _ = cred
                    if isinstance(session.timeout, aiohttp.ClientTimeout):
                        captured_timeouts.append(session.timeout)
                    if self.mode == "token_err":
                        raise RuntimeError("early token boom")
                    if self.mode == "cancel":
                        raise asyncio.CancelledError()
                    if self.mode == "http_401_refresh_err" and force_refresh:
                        raise RuntimeError("refresh exploded")
                    return "tok_obs_ok"

                def _candidate_targets(
                    self,
                    s: _m_ve_gemini_common_models.GeminiModelSpec,
                    bp: dict[str, object],
                    cr: _m_ve_gemini_common_models.GeminiOAuthCredential,
                    tok: str,
                    pid: str,
                ) -> list[tuple[str, str, dict[str, str], object]]:
                    _ = (s, bp, cr, pid)
                    if self.mode == "http_401_refresh_err":
                        return [
                            (
                                _m_ve_core_config.GEMINI_BACKEND_GENAI,
                                "https://example.invalid/stream",
                                {"Authorization": f"Bearer {tok}"},
                                {"q": "test"},
                            )
                        ]
                    return [
                        (b, u, h, p)
                        for b, u, h, p in super()._candidate_targets(
                            s, bp, cr, tok, pid
                        )
                    ]

            obs_client = _ObsClient(
                credentials=[cred_obs],
                backend=_m_ve_core_config.GEMINI_BACKEND_ROBIN,
            )
            dbg_events.clear()
            opened_1, err_1 = await obs_client._open_stream(
                spec, {"_ve_session_id": "sid_obs_1"}
            )
            assert opened_1 is None and err_1 is not None and err_1.status_code == 502
            assert captured_timeouts
            assert (
                captured_timeouts[-1].sock_connect
                == _m_ve_core_config.GEMINI_CONNECT_TIMEOUT_SECONDS
            )
            obs_err_1 = [
                d
                for s, e, d in dbg_events
                if s == "sid_obs_1" and e == "open_stream_error"
            ]
            assert obs_err_1 and obs_err_1[-1]["open_stage"] == "ensure_access_token"
            assert obs_err_1[-1]["error_type"] == "RuntimeError"

            class _MissingDesktopId:
                def missing_fields(self) -> list[str]:
                    return ["bundle_id"]

            _ve_patch_global("_robin_desktop_identity", lambda: _MissingDesktopId())
            obs_client.mode = "ok"
            dbg_events.clear()
            opened_2, err_2 = await obs_client._open_stream(
                spec, {"_ve_session_id": "sid_obs_2"}
            )
            assert opened_2 is None and err_2 is not None and err_2.status_code == 503
            obs_err_2 = [
                d
                for s, e, d in dbg_events
                if s == "sid_obs_2" and e == "open_stream_error"
            ]
            assert obs_err_2 and obs_err_2[-1]["open_stage"] == "desktop_identity"
            assert obs_err_2[-1]["status_code"] == 503

            obs_client.mode = "cancel"
            dbg_events.clear()
            got_cancelled = False
            try:
                await obs_client._open_stream(spec, {"_ve_session_id": "sid_obs_3"})
            except asyncio.CancelledError:
                got_cancelled = True
            assert got_cancelled is True
            obs_err_3 = [
                d
                for s, e, d in dbg_events
                if s == "sid_obs_3" and e == "open_stream_error"
            ]
            assert obs_err_3 and obs_err_3[-1]["cancelled"] is True

            # HTTP 401 + refresh_401 exception records open_stream_error with refresh_error
            orig_post = aiohttp.ClientSession.post

            async def _fake_post_401(
                self_sess: object, url: str, **kwargs: object
            ) -> _RobinSteerFakeHttpResp:
                _ = (self_sess, url, kwargs)
                return _RobinSteerFakeHttpResp(
                    status=401, body=b'{"error":{"message":"unauth"}}'
                )

            obs_genai = _ObsClient(
                credentials=[cred_obs],
                backend=_m_ve_core_config.GEMINI_BACKEND_GENAI,
            )
            obs_genai.mode = "http_401_refresh_err"
            dbg_events.clear()
            post_attr = "post"
            setattr(aiohttp.ClientSession, post_attr, _fake_post_401)
            try:
                opened_4, err_4 = await obs_genai._open_stream(
                    spec, {"_ve_session_id": "sid_obs_4"}
                )
            finally:
                setattr(aiohttp.ClientSession, post_attr, orig_post)
            assert opened_4 is None and err_4 is not None and err_4.status_code == 401
            obs_err_4 = [
                d
                for s, e, d in dbg_events
                if s == "sid_obs_4" and e == "open_stream_error"
            ]
            assert obs_err_4 and obs_err_4[-1]["open_stage"] == "refresh_401"
            assert obs_err_4[-1]["status_code"] == 401
            assert obs_err_4[-1]["backend"] == _m_ve_core_config.GEMINI_BACKEND_GENAI
            assert obs_err_4[-1]["targets_tried"] == 1
            assert "refresh exploded" in str(obs_err_4[-1].get("refresh_error") or "")
        finally:
            _ve_patch_global("_gemini_debug_log_event", orig_dbg)
            _ve_patch_global("_robin_send_abort_generation", orig_abort)
            _ve_patch_global("_robin_desktop_identity", orig_desktop_id)
            _ve_patch_global("_robin_get_http2_mux", orig_get_mux)
            with _m_ve_gemini_robin_state._ROBIN_SESSION_STATE_LOCK:
                for k, v in list(
                    _m_ve_gemini_robin_state._ROBIN_SESSION_STATE_CACHE.items()
                ):
                    if _SF46_CRED_ID in k or (
                        v is not None and v.principal_id == _SF46_CRED_ID
                    ):
                        _m_ve_gemini_robin_state._ROBIN_SESSION_STATE_CACHE.pop(k, None)

    asyncio.run(_run())


@selftest("gemini.robin", inline=True)
def test_robin_retry_after_naive_utc_and_bounded_cap() -> None:
    """Verify naive HTTP-date Retry-After is normalized as UTC and capped by GEMINI_TOTAL_TIMEOUT_SECONDS."""
    orig_tz = os.environ.get("TZ")
    has_tzset = hasattr(time, "tzset")
    try:
        os.environ["TZ"] = "America/Los_Angeles"
        if has_tzset:
            time.tzset()

        from datetime import datetime, timezone

        future_dt = datetime.fromtimestamp(time.time() + 120.0, tz=timezone.utc)
        naive_http_date = future_dt.strftime("%a, %d %b %Y %H:%M:%S")
        gmt_http_date = future_dt.strftime("%a, %d %b %Y %H:%M:%S GMT")
        past_dt = datetime.fromtimestamp(time.time() - 60.0, tz=timezone.utc)
        past_http_date = past_dt.strftime("%a, %d %b %Y %H:%M:%S GMT")

        parsed_naive = _m_ve_gemini_robin_auth._robin_parse_retry_after(
            {"retry-after": naive_http_date}
        )
        assert parsed_naive is not None and 90.0 <= parsed_naive <= 150.0
        parsed_gmt = _m_ve_gemini_robin_auth._robin_parse_retry_after(
            {"Retry-After": gmt_http_date}
        )
        assert parsed_gmt is not None and 90.0 <= parsed_gmt <= 150.0
        assert _m_ve_gemini_robin_auth._robin_parse_retry_after(
            {"retry-after": "999999"}
        ) == float(_m_ve_core_config.GEMINI_TOTAL_TIMEOUT_SECONDS)
        assert (
            _m_ve_gemini_robin_auth._robin_parse_retry_after({"retry-after": "-5"})
            is None
        )
        assert (
            _m_ve_gemini_robin_auth._robin_parse_retry_after({"retry-after": "nan"})
            is None
        )
        assert (
            _m_ve_gemini_robin_auth._robin_parse_retry_after({"retry-after": "inf"})
            is None
        )
        assert (
            _m_ve_gemini_robin_auth._robin_parse_retry_after(
                {"retry-after": past_http_date}
            )
            is None
        )
        assert (
            _m_ve_gemini_robin_auth._robin_parse_retry_after(
                {"retry-after": "10"}, max_seconds=-1.0
            )
            is None
        )
        assert (
            _m_ve_gemini_robin_auth._robin_parse_retry_after(
                {"retry-after": "10"}, max_seconds=float("nan")
            )
            is None
        )

        # End-to-end through _robin_upload_and_process_single_file on HTTP 429
        def _Sess429(hdrs: dict[str, str]) -> _RobinSteerFakeHttpSession:
            return _RobinSteerFakeHttpSession(
                status=429, body=b"rate limited", headers=hdrs
            )

        async def _run_e2e() -> None:
            spec_img = _m_ve_gemini_common_models._RobinAttachmentSpec(
                file_name="/w/workspace/test.png",
                mime_type="image/png",
                raw_bytes=base64.b64decode(_SF46_PNG_1X1_B64),
                file_type=1,
            )
            got_err_1: _m_ve_gemini_common_models._RobinUploadHttpError | None = None
            try:
                await _m_ve_gemini_robin_auth._robin_upload_and_process_single_file(
                    cast(
                        aiohttp.ClientSession,
                        _Sess429({"Retry-After": naive_http_date}),
                    ),
                    "tok_a2_01",
                    spec_img,
                    device_id=_SF46_DEVICE_ID,
                    run_process_file=False,
                )
            except _m_ve_gemini_common_models._RobinUploadHttpError as exc:
                got_err_1 = exc
            assert got_err_1 is not None and got_err_1.status_code == 429
            assert (
                got_err_1.retry_after_s is not None
                and 90.0 <= got_err_1.retry_after_s <= 150.0
            )

            got_err_2: _m_ve_gemini_common_models._RobinUploadHttpError | None = None
            try:
                await _m_ve_gemini_robin_auth._robin_upload_and_process_single_file(
                    cast(aiohttp.ClientSession, _Sess429({"Retry-After": "999999"})),
                    "tok_a2_02",
                    spec_img,
                    device_id=_SF46_DEVICE_ID,
                    run_process_file=False,
                )
            except _m_ve_gemini_common_models._RobinUploadHttpError as exc:
                got_err_2 = exc
            assert got_err_2 is not None and got_err_2.status_code == 429
            assert got_err_2.retry_after_s == float(
                _m_ve_core_config.GEMINI_TOTAL_TIMEOUT_SECONDS
            )

            # Actor ERT image upload must abort retry immediately when Retry-After: 3600 exceeds budget
            spec_m = _m_ve_gemini_common_models.GeminiModelSpec.from_public_id(
                "gemini:app/gemini-4-neon"
            )
            assert spec_m is not None
            sess_big_ra = _Sess429({"Retry-After": "3600"})
            run_ra = _m_ve_gemini_robin_projectors._RobinRunState(
                run_id="run_ra_3600",
                session_key="sk_ra_3600",
                client_session_id="sk_ra_3600",
                principal_id=_SF46_CRED_ID,
            )
            dec_ra = _m_ve_gemini_robin_stream_decoder._RobinStreamDecoder(
                "cmpl_ra_3600", 1, spec_m.public_id, run=run_ra
            )
            actor_ra = _m_ve_gemini_robin_actor._RobinRunActor(
                session_id="sk_ra_3600",
                session_key="sk_ra_3600",
                boot_key="sk_ra_3600",
                full_key="",
                http_session=cast(aiohttp.ClientSession, sess_big_ra),
                response=_Sf46DummyResp(),
                iterator=_Sf46GateIter(b""),
                decoder=dec_ra,
                run=run_ra,
                access_token="tok_ra_3600",
                mux_queue=asyncio.Queue(),
            )
            rec_ra = _m_ve_gemini_robin_tool_ledger._RobinToolOutputReconcile(
                frames=[b""],
                frame_records=[("tc_ra_1", None, "call_ra_1", "read_image", b"")],
                ert_image_frame_items=[
                    (
                        0,
                        {"tool_call_id": "tc_ra_1", "output": "ok"},
                        [
                            {
                                "mime_type": "image/png",
                                "data_b64": _SF46_PNG_1X1_B64,
                            }
                        ],
                    )
                ],
            )
            await actor_ra._upload_and_patch_ert_image_frames(rec_ra, timeout_s=1.0)
            assert sess_big_ra.post_count == 1

        asyncio.run(_run_e2e())
    finally:
        if orig_tz is None:
            os.environ.pop("TZ", None)
        else:
            os.environ["TZ"] = orig_tz
        if has_tzset:
            time.tzset()


@selftest("gemini.robin", inline=True)
def test_robin_h2_mux_aclose_all_live_shared_deadline() -> None:
    """Verify aclose_all_live shares one monotonic deadline across reader_tasks and wait_closed, with no 0.02s floor and zero leaks."""
    import warnings

    async def _run() -> None:
        def _SlowMux(reader_t: asyncio.Task[None]) -> _RobinSteerFakeMux:
            return _RobinSteerFakeMux(
                writer=_RobinSteerFakeSlowWriter(sleep_s=0.15),
                reader_task=reader_t,
            )

        async def _slow_reader() -> None:
            await asyncio.sleep(0.15)

        with warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter("always", RuntimeWarning)
            r_task = asyncio.create_task(_slow_reader())
            mux_fake = _SlowMux(r_task)
            mux_ref = cast(_m_ve_gemini_robin_h2_mux._RobinHTTP2Mux, mux_fake)
            _m_ve_gemini_robin_h2_mux._RobinHTTP2Mux._LIVE_MUXES.add(mux_ref)
            try:
                t0 = time.monotonic()
                closed_n = (
                    await _m_ve_gemini_robin_h2_mux._RobinHTTP2Mux.aclose_all_live(
                        timeout_s=0.12
                    )
                )
                elapsed = time.monotonic() - t0
                assert closed_n >= 1
                assert elapsed < 0.22
            finally:
                _m_ve_gemini_robin_h2_mux._RobinHTTP2Mux._LIVE_MUXES.discard(mux_ref)
                if not r_task.done():
                    r_task.cancel()
                    await asyncio.gather(r_task, return_exceptions=True)

            # Verify tiny timeout_s=0.005 is not inflated to 0.02s
            r_task2 = asyncio.create_task(_slow_reader())
            mux_fake2 = _SlowMux(r_task2)
            mux_ref2 = cast(_m_ve_gemini_robin_h2_mux._RobinHTTP2Mux, mux_fake2)
            _m_ve_gemini_robin_h2_mux._RobinHTTP2Mux._LIVE_MUXES.add(mux_ref2)
            seen_timeouts: list[float] = []
            orig_wait_for = asyncio.wait_for

            def _spy_wait_for(
                fut: object, *args: object, **kwargs: object
            ) -> Awaitable[object]:
                t_raw = args[0] if args else kwargs.get("timeout")
                t_val = float(t_raw) if isinstance(t_raw, (int, float)) else None
                if t_val is not None:
                    seen_timeouts.append(t_val)
                return orig_wait_for(cast(Awaitable[object], fut), timeout=t_val)

            wait_attr = "wait_for"
            setattr(asyncio, wait_attr, _spy_wait_for)
            try:
                await _m_ve_gemini_robin_h2_mux._RobinHTTP2Mux.aclose_all_live(
                    timeout_s=0.005
                )
            finally:
                setattr(asyncio, wait_attr, orig_wait_for)
                _m_ve_gemini_robin_h2_mux._RobinHTTP2Mux._LIVE_MUXES.discard(mux_ref2)
                if not r_task2.done():
                    r_task2.cancel()
                    await asyncio.gather(r_task2, return_exceptions=True)
            assert seen_timeouts and all(t <= 0.005 + 1e-6 for t in seen_timeouts)

            unawaited = [w for w in caught if "was never awaited" in str(w.message)]
            assert not unawaited

        # Real 127.0.0.1 loopback TCP socket closure with explicit ResourceWarning check
        async def _echo_client(
            reader: asyncio.StreamReader, writer: asyncio.StreamWriter
        ) -> None:
            try:
                await reader.read(16)
            finally:
                writer.close()
                await writer.wait_closed()

        import gc

        with warnings.catch_warnings(record=True) as tcp_caught:
            warnings.simplefilter("always", ResourceWarning)
            srv: asyncio.AbstractServer | None = await asyncio.start_server(
                _echo_client, "127.0.0.1", 0
            )
            c_reader: asyncio.StreamReader | None = None
            c_writer: asyncio.StreamWriter | None = None
            tcp_mux_ref: _m_ve_gemini_robin_h2_mux._RobinHTTP2Mux | None = None
            try:
                assert srv is not None and srv.sockets
                sock = srv.sockets[0]
                port = sock.getsockname()[1]
                c_reader, c_writer = await asyncio.open_connection("127.0.0.1", port)
                _ = c_reader

                tcp_mux_ref = cast(
                    _m_ve_gemini_robin_h2_mux._RobinHTTP2Mux,
                    _RobinSteerFakeMux(writer=c_writer, close_writer_on_nowait=True),
                )
                _m_ve_gemini_robin_h2_mux._RobinHTTP2Mux._LIVE_MUXES.add(tcp_mux_ref)
                closed_tcp = (
                    await _m_ve_gemini_robin_h2_mux._RobinHTTP2Mux.aclose_all_live(
                        timeout_s=1.0
                    )
                )
                assert closed_tcp >= 1
                assert c_writer.is_closing()
            finally:
                if tcp_mux_ref is not None:
                    _m_ve_gemini_robin_h2_mux._RobinHTTP2Mux._LIVE_MUXES.discard(
                        tcp_mux_ref
                    )
                if c_writer is not None and not c_writer.is_closing():
                    c_writer.close()
                    try:
                        await c_writer.wait_closed()
                    except Exception:
                        pass
                if srv is not None:
                    srv.close()
                    await srv.wait_closed()
            c_reader = None
            c_writer = None
            tcp_mux_ref = None
            srv = None
            gc.collect()
            res_warns = [
                w for w in tcp_caught if issubclass(w.category, ResourceWarning)
            ]
            assert not res_warns

    asyncio.run(_run())


@selftest("gemini.robin", inline=True)
def test_robin_steer_drain_task_bounded_cancel_on_abnormal_exit() -> None:
    """Verify abnormal cleanup cancels slow steer_drain_task within bounded timeout while normal handoff preserves it."""

    async def _run() -> None:
        spec = _m_ve_gemini_common_models.GeminiModelSpec.from_public_id(
            "gemini:app/gemini-4-neon"
        )
        assert spec is not None
        orig_quick = _ve_get_global("_ROBIN_STEER_DRAIN_QUICK_CHECK_S")
        orig_cancel = _ve_get_global("_ROBIN_PUMP_CANCEL_TIMEOUT_S")
        _ve_patch_global("_ROBIN_STEER_DRAIN_QUICK_CHECK_S", 0.03)
        _ve_patch_global("_ROBIN_PUMP_CANCEL_TIMEOUT_S", 0.2)
        try:
            cred = _m_ve_gemini_common_models.GeminiOAuthCredential(
                credential_id=_SF46_CRED_ID,
                auth_method="gemini_app",
                access_token="tok_b2",
            )
            client = _m_ve_gemini_robin_client.GeminiHTTPClient(
                credentials=[cred],
                backend=_m_ve_core_config.GEMINI_BACKEND_ROBIN,
            )

            def _make_pair(
                tag: str,
            ) -> tuple[
                _m_ve_gemini_robin_client.GeminiHTTPClient._StreamLoopState,
                _m_ve_gemini_robin_state._RobinAttemptContext[
                    _m_ve_gemini_robin_actor._RobinRunActor
                ],
                _Sf46DummySession,
                asyncio.Task[None],
            ]:
                run_n = _m_ve_gemini_robin_projectors._RobinRunState(
                    run_id=f"run_b2_{tag}",
                    session_key=f"sk_b2_{tag}",
                    client_session_id=f"sk_b2_{tag}",
                    principal_id=_SF46_CRED_ID,
                )
                dec_n = _m_ve_gemini_robin_stream_decoder._RobinStreamDecoder(
                    f"cmpl_b2_{tag}", 1, spec.public_id, run=run_n
                )
                sess_n = _Sf46DummySession()
                actor_n = _m_ve_gemini_robin_actor._RobinRunActor(
                    session_id=f"sk_b2_{tag}",
                    session_key=f"sk_b2_{tag}",
                    boot_key=f"sk_b2_{tag}",
                    full_key="",
                    http_session=cast(aiohttp.ClientSession, sess_n),
                    response=_Sf46DummyResp(),
                    iterator=_Sf46GateIter(b""),
                    decoder=dec_n,
                    run=run_n,
                    mux_queue=asyncio.Queue(),
                )
                old_sess = _Sf46DummySession()

                async def _slow_drain() -> None:
                    try:
                        await asyncio.sleep(10.0)
                    finally:
                        await old_sess.close()

                drain_t = asyncio.create_task(_slow_drain())
                ls_n = client._StreamLoopState(
                    spec=spec,
                    base_payload={"_ve_session_id": f"sk_b2_{tag}"},
                    messages=[{"role": "user", "content": "hi"}],
                    request=None,
                    completion_id=f"cmpl_b2_{tag}",
                    created_ts=1,
                    session_key=f"sk_b2_{tag}",
                    boot_key=f"sk_b2_{tag}",
                    full_key="",
                    robin_tools=[],
                    has_robin_tools=False,
                    prompt_context="",
                    dsh_sandbox_mode="workspace-write",
                    dsh_approval_policy="ask",
                    active_principal=_SF46_CRED_ID,
                    is_auxiliary_req=False,
                    is_compaction_req=False,
                    mid_turn_compacted=False,
                    tail_human_user_texts=[],
                    tail_human_attachments=[],
                    idle_reminder_interval=60.0,
                    pre_identity_timeout=60.0,
                    poll_wait_timeout=0.1,
                )
                att_n = _m_ve_gemini_robin_state._RobinAttemptContext(
                    attempt_index=0,
                    actor=actor_n,
                    decoder=dec_n,
                    run=run_n,
                    session_id=f"sk_b2_{tag}",
                    session_key=f"sk_b2_{tag}",
                    boot_key=f"sk_b2_{tag}",
                    full_key="",
                    messages=[{"role": "user", "content": "hi"}],
                    steer_done_event=asyncio.Event(),
                    steer_drain_task=drain_t,
                )
                return ls_n, att_n, old_sess, drain_t

            # 1. Abnormal cleanup cancels slow steer_drain_task and closes old_sess
            ls_abn, att_abn, old_sess_abn, drain_abn = _make_pair("abn")
            att_abn.client_disconnected = True
            await client._cleanup_robin_attempt(ls_abn, att_abn)
            assert att_abn.cleanup_done is True
            assert drain_abn.done() is True
            assert old_sess_abn.closed is True

            # 2. Normal completion does NOT kill active steer_drain_task
            ls_ok, att_ok, old_sess_ok, drain_ok = _make_pair("ok")
            try:
                att_ok.normal_completion_or_handoff = True
                att_ok.decoder.is_completed = True
                await client._cleanup_robin_attempt(ls_ok, att_ok)
                assert att_ok.cleanup_done is True
                assert drain_ok.done() is False
            finally:
                if not drain_ok.done():
                    drain_ok.cancel()
                    await asyncio.gather(drain_ok, return_exceptions=True)
            assert old_sess_ok.closed is True

            # 3. CancelledError during _cleanup_robin_attempt quick-check window cancels steer_drain_task
            _ve_patch_global("_ROBIN_STEER_DRAIN_QUICK_CHECK_S", 5.0)
            ls_qc, att_qc, old_sess_qc, drain_qc = _make_pair("quick_cancel")
            try:
                att_qc.client_disconnected = True
                outer_qc = asyncio.create_task(
                    client._cleanup_robin_attempt(ls_qc, att_qc)
                )
                for _ in range(40):
                    if att_qc.cleanup_task is not None:
                        break
                    await asyncio.sleep(0.005)
                assert att_qc.cleanup_task is not None
                await asyncio.sleep(0.02)
                att_qc.cleanup_task.cancel()
                await asyncio.gather(outer_qc, return_exceptions=True)
                await asyncio.gather(drain_qc, return_exceptions=True)
                assert drain_qc.cancelled() is True
                assert att_qc.cleanup_done is True
                assert old_sess_qc.closed is True
            finally:
                if not drain_qc.done():
                    drain_qc.cancel()
                    await asyncio.gather(drain_qc, return_exceptions=True)
                _ve_patch_global("_ROBIN_STEER_DRAIN_QUICK_CHECK_S", 0.05)

            # 4. chat_stream post-open deferred_cancel still closes opened stream and re-raises CancelledError
            sess_po = _Sf46DummySession()
            resp_po = _Sf46DummyResp()
            cancel_ert_po = _RobinSteerFakeManagedResp(
                fail_arelease=asyncio.CancelledError(
                    "simulated cancel in handover release"
                )
            )
            cred_po = _m_ve_gemini_common_models.GeminiOAuthCredential(
                credential_id=_SF46_CRED_ID,
                auth_method="gemini_app",
                access_token="tok_po",
            )
            po_cli = _RobinSteerFakeOpenClient(
                credentials=[cred_po],
                backend=_m_ve_core_config.GEMINI_BACKEND_ROBIN,
                opened_stream=_RobinSteerFakeOpenedStream.build(
                    frame=b"",
                    session=sess_po,
                    response=resp_po,
                    access_token="tok_po",
                ),
                handover_ert_override=(
                    cast(
                        _m_ve_gemini_common_contracts._RobinErtResponseProtocol,
                        cancel_ert_po,
                    ),
                    None,
                    b"",
                    0.0,
                    "",
                ),
                fail_collect_superseded_exc=RuntimeError(
                    "simulated post-open failure before actor init"
                ),
            )
            bp_po: dict[str, object] = {
                "_ve_session_id": "sk_b2_post_open_cancel",
                "_ve_session_key": "sk_b2_post_open_cancel",
                "_ve_boot_key": "sk_b2_post_open_cancel",
                "_ve_full_key": "",
                "_ve_query_text": "hi",
            }
            got_po_cancel = False
            try:
                await po_cli.chat_stream(
                    spec, bp_po, [{"role": "user", "content": "hi"}]
                )
            except asyncio.CancelledError:
                got_po_cancel = True
            finally:
                with _m_ve_gemini_robin_state._ROBIN_SESSION_STATE_LOCK:
                    for k, v in list(
                        _m_ve_gemini_robin_state._ROBIN_SESSION_STATE_CACHE.items()
                    ):
                        if _SF46_CRED_ID in k or (
                            v is not None and v.principal_id == _SF46_CRED_ID
                        ):
                            _m_ve_gemini_robin_state._ROBIN_SESSION_STATE_CACHE.pop(
                                k, None
                            )
            assert got_po_cancel is True
            assert cancel_ert_po.arelease_called is True
            assert sess_po.closed is True
            assert resp_po.released is True

            # Part 5 (P1-1): chat_stream cancelled while deferred_cleanup_callback is
            # suspended must unregister pre_run and close newly opened stream.
            new_sess_dc = _Sf46DummySession()
            new_resp_dc = _Sf46DummyResp()
            cb_entered = asyncio.Event()
            run_old_dc = _m_ve_gemini_robin_projectors._RobinRunState(
                run_id="run_defer_cancel_old",
                session_key="sk_defer_cancel",
                client_session_id="sk_defer_cancel",
                principal_id=_SF46_CRED_ID,
                boot_key="sk_defer_cancel",
                full_key="",
                conversation_id="c_defer_cancel",
                request_id="r_defer_cancel",
                execution_state="RUNNING",
                initial_messages=[{"role": "user", "content": "first turn"}],
            )
            _m_ve_gemini_robin_state._robin_register_active_run(run_old_dc)

            async def _hanging_deferred_cb() -> None:
                cb_entered.set()
                await asyncio.get_running_loop().create_future()

            async def _open_dc(
                s: _m_ve_gemini_common_models.GeminiModelSpec,
                bp: dict[str, object],
            ) -> tuple[_m_ve_gemini_robin_actor._GeminiOpenedStream | None, None]:
                _ = (s, bp)
                run_old_dc.deferred_cleanup_callback = _hanging_deferred_cb
                return (
                    _RobinSteerFakeOpenedStream.build(
                        frame=b"",
                        session=new_sess_dc,
                        response=new_resp_dc,
                        access_token="tok_dc",
                    ),
                    None,
                )

            dc_cli = _RobinSteerFakeOpenClient(
                credentials=[cred_po],
                backend=_m_ve_core_config.GEMINI_BACKEND_ROBIN,
                open_stream_fn=_open_dc,
            )
            bp_dc: dict[str, object] = {
                "_ve_session_id": "sk_defer_cancel",
                "_ve_session_key": "sk_defer_cancel",
                "_ve_boot_key": "sk_defer_cancel",
                "_ve_full_key": "",
                "_ve_query_text": "steer while old active",
                "_ve_robin_tools": [
                    {
                        "type": "function",
                        "function": {
                            "name": "bash",
                            "parameters": {"type": "object"},
                        },
                    }
                ],
            }
            steer_msgs_dc: list[dict[str, object]] = [
                {"role": "user", "content": "first turn"},
                {"role": "user", "content": "steer while old active"},
            ]
            dc_task: asyncio.Task[object] = asyncio.create_task(
                dc_cli.chat_stream(spec, bp_dc, steer_msgs_dc)
            )
            got_dc_cancel = False
            try:
                await asyncio.wait_for(cb_entered.wait(), timeout=2.0)
                dc_task.cancel()
                try:
                    await dc_task
                except asyncio.CancelledError:
                    got_dc_cancel = True
                assert got_dc_cancel is True
                assert new_sess_dc.closed is True
                assert new_resp_dc.released is True
                leaked_runs = [
                    r
                    for r in _m_ve_gemini_robin_state._ROBIN_ACTIVE_RUNS.values()
                    if r.session_key == "sk_defer_cancel"
                    and r.run_id != run_old_dc.run_id
                ]
                assert leaked_runs == []
            finally:
                if not dc_task.done():
                    dc_task.cancel()
                    await asyncio.gather(dc_task, return_exceptions=True)
                _m_ve_gemini_robin_state._robin_unregister_active_run(
                    run_old_dc.run_id, record_ended=False
                )
                with _m_ve_gemini_robin_state._ROBIN_SESSION_STATE_LOCK:
                    for k, v in list(
                        _m_ve_gemini_robin_state._ROBIN_SESSION_STATE_CACHE.items()
                    ):
                        if _SF46_CRED_ID in k or (
                            v is not None and v.principal_id == _SF46_CRED_ID
                        ):
                            _m_ve_gemini_robin_state._ROBIN_SESSION_STATE_CACHE.pop(
                                k, None
                            )

            # Part 6 (P1-3): _robin_shutdown_close_all_async marks ERT closing and
            # cancels in-flight _ert_inflight_tasks on parked actors.
            run_sd = _m_ve_gemini_robin_projectors._RobinRunState(
                run_id="run_shutdown_inflight",
                session_key="sk_shutdown_inflight",
                client_session_id="sk_shutdown_inflight",
                principal_id=_SF46_CRED_ID,
                boot_key="sk_shutdown_inflight",
            )
            dec_sd = _m_ve_gemini_robin_stream_decoder._RobinStreamDecoder(
                "cmpl_sd", 1, spec.public_id, run=run_sd
            )
            actor_sd = _m_ve_gemini_robin_actor._RobinRunActor(
                session_id="sk_shutdown_inflight",
                session_key="sk_shutdown_inflight",
                boot_key="sk_shutdown_inflight",
                full_key="",
                http_session=cast(aiohttp.ClientSession, _Sf46DummySession()),
                response=_Sf46DummyResp(),
                iterator=_Sf46GateIter(b""),
                decoder=dec_sd,
                run=run_sd,
                mux_queue=asyncio.Queue(),
            )
            inflight_sd: asyncio.Task[None] = asyncio.create_task(asyncio.sleep(60.0))
            actor_sd._ert_inflight_tasks.add(inflight_sd)
            _m_ve_gemini_robin_state._robin_park_stream(
                "sk_shutdown_inflight", actor_sd
            )
            try:
                await _m_ve_gemini_robin_state._robin_shutdown_close_all_async()
                assert actor_sd._is_ert_closing() is True
                assert inflight_sd.done() is True
                assert inflight_sd.cancelled() is True
            finally:
                if not inflight_sd.done():
                    inflight_sd.cancel()
                    await asyncio.gather(inflight_sd, return_exceptions=True)
                with _m_ve_gemini_robin_state._ROBIN_PARKED_STREAMS_LOCK:
                    _m_ve_gemini_robin_state._ROBIN_PARKED_STREAMS.pop(
                        "sk_shutdown_inflight", None
                    )
        finally:
            _ve_patch_global("_ROBIN_STEER_DRAIN_QUICK_CHECK_S", orig_quick)
            _ve_patch_global("_ROBIN_PUMP_CANCEL_TIMEOUT_S", orig_cancel)

    asyncio.run(_run())


@selftest("gemini.robin", inline=True)
def test_robin_timeout_constants_ssot_and_retry_behavior() -> None:
    """Verify patched config.py timeout/backoff constants take live effect in drain, aclose_all_live, and ERT image upload retry."""

    async def _run() -> None:
        spec = _m_ve_gemini_common_models.GeminiModelSpec.from_public_id(
            "gemini:app/gemini-4-neon"
        )
        assert spec is not None
        orig_grace = _ve_get_global("_ROBIN_STEER_SUPERSEDED_DRAIN_GRACE_S")
        orig_close = _ve_get_global("_ROBIN_TRANSPORT_CLOSE_TIMEOUT_S")
        orig_backoffs = _ve_get_global("_ROBIN_ERT_IMAGE_UPLOAD_TRANSIENT_BACKOFFS_S")
        orig_jmin = _ve_get_global("_ROBIN_ERT_IMAGE_UPLOAD_JITTER_MIN")
        orig_jmax = _ve_get_global("_ROBIN_ERT_IMAGE_UPLOAD_JITTER_MAX")
        orig_upload = _ve_get_global("_robin_upload_and_process_single_file")
        try:
            # 1. Dynamic _ROBIN_STEER_SUPERSEDED_DRAIN_GRACE_S without explicit grace_seconds
            _ve_patch_global("_ROBIN_STEER_SUPERSEDED_DRAIN_GRACE_S", 0.06)
            run_g = _m_ve_gemini_robin_projectors._RobinRunState(
                run_id="run_b3_grace",
                session_key="sk_b3_grace",
                client_session_id="sk_b3_grace",
                principal_id=_SF46_CRED_ID,
            )
            dec_g = _m_ve_gemini_robin_stream_decoder._RobinStreamDecoder(
                "cmpl_b3_g", 1, spec.public_id, run=run_g
            )
            pq_task = asyncio.create_task(asyncio.sleep(5.0))
            sess_g = _Sf46DummySession()
            actor_g = _m_ve_gemini_robin_actor._RobinRunActor(
                session_id="sk_b3_grace",
                session_key="sk_b3_grace",
                boot_key="sk_b3_grace",
                full_key="",
                http_session=cast(aiohttp.ClientSession, sess_g),
                response=_Sf46DummyResp(),
                iterator=_Sf46GateIter(b""),
                decoder=dec_g,
                run=run_g,
                mux_queue=asyncio.Queue(),
                pq_pump_task=pq_task,
            )
            try:
                t0 = time.monotonic()
                await _m_ve_gemini_robin_client._drain_and_close_superseded_actor(
                    actor_g, asyncio.Event()
                )
                assert (time.monotonic() - t0) < 0.5
                assert sess_g.closed is True
            finally:
                if not pq_task.done():
                    pq_task.cancel()
                    await asyncio.gather(pq_task, return_exceptions=True)

            # 2. Dynamic _ROBIN_TRANSPORT_CLOSE_TIMEOUT_S in aclose_all_live()
            _ve_patch_global("_ROBIN_TRANSPORT_CLOSE_TIMEOUT_S", 0.03)
            r_slow = asyncio.create_task(asyncio.sleep(5.0))

            mux_b3 = cast(
                _m_ve_gemini_robin_h2_mux._RobinHTTP2Mux,
                _RobinSteerFakeMux(reader_task=r_slow),
            )
            _m_ve_gemini_robin_h2_mux._RobinHTTP2Mux._LIVE_MUXES.add(mux_b3)
            try:
                t1 = time.monotonic()
                await _m_ve_gemini_robin_h2_mux._RobinHTTP2Mux.aclose_all_live()
                assert (time.monotonic() - t1) < 0.2
            finally:
                _m_ve_gemini_robin_h2_mux._RobinHTTP2Mux._LIVE_MUXES.discard(mux_b3)
                if not r_slow.done():
                    r_slow.cancel()
                    await asyncio.gather(r_slow, return_exceptions=True)

            # 3. Dynamic _ROBIN_ERT_IMAGE_UPLOAD_TRANSIENT_BACKOFFS_S + jitter
            _ve_patch_global("_ROBIN_ERT_IMAGE_UPLOAD_TRANSIENT_BACKOFFS_S", (0.01,))
            _ve_patch_global("_ROBIN_ERT_IMAGE_UPLOAD_JITTER_MIN", 1.0)
            _ve_patch_global("_ROBIN_ERT_IMAGE_UPLOAD_JITTER_MAX", 1.0)
            upload_attempts = 0
            sleep_calls: list[float] = []
            orig_asyncio_sleep = asyncio.sleep

            async def _recording_sleep(delay: float, result: object = None) -> object:
                sleep_calls.append(float(delay))
                return await orig_asyncio_sleep(0, result)

            async def _flaky_upload(
                session: aiohttp.ClientSession,
                access_token: str,
                spec_in: _m_ve_gemini_common_models._RobinAttachmentSpec,
                **kwargs: object,
            ) -> _m_ve_gemini_common_models._RobinAttachmentSpec:
                nonlocal upload_attempts
                _ = (session, access_token, kwargs)
                upload_attempts += 1
                if upload_attempts == 1:
                    raise _m_ve_gemini_common_models._RobinUploadHttpError(
                        "transient 503", status_code=503
                    )
                return _m_ve_gemini_common_models._RobinAttachmentSpec(
                    file_name=spec_in.file_name,
                    mime_type=spec_in.mime_type,
                    raw_bytes=spec_in.raw_bytes,
                    blob_id="/contrib_service/ttl_1d/selftest_b3_0001",
                    file_type=1,
                )

            _ve_patch_global("_robin_upload_and_process_single_file", _flaky_upload)
            run_u = _m_ve_gemini_robin_projectors._RobinRunState(
                run_id="run_b3_up",
                session_key="sk_b3_up",
                client_session_id="sk_b3_up",
                principal_id=_SF46_CRED_ID,
            )
            dec_u = _m_ve_gemini_robin_stream_decoder._RobinStreamDecoder(
                "cmpl_b3_u", 1, spec.public_id, run=run_u
            )
            actor_u = _m_ve_gemini_robin_actor._RobinRunActor(
                session_id="sk_b3_up",
                session_key="sk_b3_up",
                boot_key="sk_b3_up",
                full_key="",
                http_session=cast(aiohttp.ClientSession, _Sf46DummySession()),
                response=_Sf46DummyResp(),
                iterator=_Sf46GateIter(b""),
                decoder=dec_u,
                run=run_u,
                access_token="tok_b3",
                mux_queue=asyncio.Queue(),
            )
            rec = _m_ve_gemini_robin_tool_ledger._RobinToolOutputReconcile(
                frames=[b""],
                frame_records=[("tc_b3_1", None, "call_b3_1", "read_image", b"")],
                ert_image_frame_items=[
                    (
                        0,
                        {"tool_call_id": "tc_b3_1", "output": "ok"},
                        [
                            {
                                "mime_type": "image/png",
                                "data_b64": _SF46_PNG_1X1_B64,
                            }
                        ],
                    )
                ],
            )
            import unittest.mock

            with unittest.mock.patch.object(asyncio, "sleep", _recording_sleep):
                await actor_u._upload_and_patch_ert_image_frames(rec, timeout_s=1.0)
                assert upload_attempts == 2
                assert sleep_calls == [0.01]

                # Persistent 503: total attempts == 1 + len(transient_backoffs) == 2
                persistent_attempts = 0
                sleep_calls.clear()

                async def _always_503_upload(
                    session: aiohttp.ClientSession,
                    access_token: str,
                    spec_in: _m_ve_gemini_common_models._RobinAttachmentSpec,
                    **kwargs: object,
                ) -> _m_ve_gemini_common_models._RobinAttachmentSpec:
                    nonlocal persistent_attempts
                    _ = (session, access_token, spec_in, kwargs)
                    persistent_attempts += 1
                    raise _m_ve_gemini_common_models._RobinUploadHttpError(
                        "persistent 503", status_code=503
                    )

                _ve_patch_global(
                    "_robin_upload_and_process_single_file", _always_503_upload
                )
                rec_fail = _m_ve_gemini_robin_tool_ledger._RobinToolOutputReconcile(
                    frames=[b""],
                    frame_records=[("tc_b3_2", None, "call_b3_2", "read_image", b"")],
                    ert_image_frame_items=[
                        (
                            0,
                            {"tool_call_id": "tc_b3_2", "output": "ok"},
                            [
                                {
                                    "mime_type": "image/png",
                                    "data_b64": _SF46_PNG_1X1_B64,
                                }
                            ],
                        )
                    ],
                )
                await actor_u._upload_and_patch_ert_image_frames(
                    rec_fail, timeout_s=1.0
                )
                assert persistent_attempts == 1 + len((0.01,)) == 2
                assert sleep_calls == [0.01]
        finally:
            _ve_patch_global("_ROBIN_STEER_SUPERSEDED_DRAIN_GRACE_S", orig_grace)
            _ve_patch_global("_ROBIN_TRANSPORT_CLOSE_TIMEOUT_S", orig_close)
            _ve_patch_global(
                "_ROBIN_ERT_IMAGE_UPLOAD_TRANSIENT_BACKOFFS_S", orig_backoffs
            )
            _ve_patch_global("_ROBIN_ERT_IMAGE_UPLOAD_JITTER_MIN", orig_jmin)
            _ve_patch_global("_ROBIN_ERT_IMAGE_UPLOAD_JITTER_MAX", orig_jmax)
            _ve_patch_global("_robin_upload_and_process_single_file", orig_upload)

    asyncio.run(_run())


@selftest("gemini.robin", inline=True)
def test_robin_handover_release_protocol_and_debug_log() -> None:
    """Verify _release_handover_ert_resp dispatches via structural Protocol and logs debug on release error."""

    async def _run() -> None:
        debug_msgs: list[str] = []

        handler = _RobinSteerFakeCaptureHandler(debug_msgs, level=logging.DEBUG)
        orig_level = _m_ve_core_config._llm_log.level
        _m_ve_core_config._llm_log.setLevel(logging.DEBUG)
        _m_ve_core_config._llm_log.addHandler(handler)
        try:
            r_async = _RobinSteerFakeManagedResp(
                fail_arelease=RuntimeError("arelease boom")
            )
            await _m_ve_gemini_robin_client.GeminiHTTPClient._release_handover_ert_resp(
                r_async
            )
            assert r_async.preserved_vals == [False]
            assert r_async.arelease_called is True
            assert r_async.sync_released is True
            assert any("async release failed" in m for m in debug_msgs)

            # Sync-only response (like aiohttp.ClientResponse / _Sf46DummyResp)
            debug_msgs.clear()
            r_sync = _Sf46DummyResp()
            await _m_ve_gemini_robin_client.GeminiHTTPClient._release_handover_ert_resp(
                r_sync
            )
            assert r_sync.released is True
            assert not debug_msgs
        finally:
            _m_ve_core_config._llm_log.removeHandler(handler)
            _m_ve_core_config._llm_log.setLevel(orig_level)

    asyncio.run(_run())


@selftest("gemini.robin", inline=True)
def test_robin_release_parked_stream_sync_uses_protocol_and_cancels_inflight() -> None:
    """BUG_REPRO (P2-1): _robin_release_parked_stream_sync uses mark_ert_closing() to cancel un-registered inflight ERT connect task and release responses."""

    async def _run() -> None:
        gate = asyncio.Event()

        async def _inflight_connect() -> object:
            await gate.wait()
            return None

        async def _pq_pump() -> object:
            await gate.wait()
            return None

        inflight_task: asyncio.Task[object] = asyncio.create_task(_inflight_connect())
        pq_task: asyncio.Task[object] = asyncio.create_task(_pq_pump())
        await asyncio.sleep(0)

        ert_resp = _RobinSteerFakeManagedResp()
        pq_resp = _RobinSteerFakeManagedResp()
        sess = _Sf46DummySession()
        rec_ev = asyncio.Event()

        # Real _RobinRunActor exercising production mark_ert_closing() + _run_ert_cleanup()
        real_run = _m_ve_gemini_robin_projectors._RobinRunState(
            run_id="run_p21_real_01",
            session_key="sk_p21_01",
            client_session_id="sid_p21_01",
            principal_id=_SF46_CRED_ID,
            execution_state="RUNNING",
        )
        real_dec = _m_ve_gemini_robin_stream_decoder._RobinStreamDecoder(
            completion_id="cmpl_p21",
            created=0,
            model_id="gemini-3.1-pro",
        )
        real_actor = _m_ve_gemini_robin_actor._RobinRunActor(
            session_id="sid_p21_01",
            session_key="sk_p21_01",
            boot_key="bk_p21_01",
            full_key="fk_p21_01",
            http_session=cast(aiohttp.ClientSession, sess),
            response=cast(aiohttp.ClientResponse, pq_resp),
            iterator=_Sf46GateIter(b"", gate=gate),
            decoder=real_dec,
            run=real_run,
            ert_response=cast(
                _m_ve_gemini_common_contracts._RobinErtResponseProtocol, ert_resp
            ),
            pq_pump_task=pq_task,
            credential_id=_SF46_CRED_ID,
            access_token="",
            device_id=_SF46_DEVICE_ID,
        )
        real_actor.recovery_event = rec_ev
        # Deliberately NOT in _ert_inflight_tasks yet — P2-1 verifies mark_ert_closing() cancels & registers it
        real_actor._ert_connect_inflight = _RobinSteerFakeInflightConnect(inflight_task)
        assert inflight_task not in real_actor._ert_inflight_tasks

        _m_ve_gemini_robin_state._robin_release_parked_stream_sync(real_actor)

        assert real_actor._ert_closing is True
        assert real_actor._ert_connect_inflight is None
        assert inflight_task.cancelling() > 0 or inflight_task.cancelled()
        assert pq_task.cancelling() > 0 or pq_task.cancelled()
        assert rec_ev.is_set() is True
        assert ert_resp.preserved_vals == [False]
        assert ert_resp.keep_open is False
        assert ert_resp.release_calls >= 1
        assert pq_resp.preserved_vals == [False]
        assert pq_resp.keep_open is False
        assert pq_resp.release_calls >= 1

        # Await background cleanup tasks spawned by _robin_release_parked_stream_sync
        bg = list(_m_ve_gemini_robin_state._ROBIN_BG_TASKS)
        if bg:
            await asyncio.wait_for(
                asyncio.gather(*bg, return_exceptions=True), timeout=2.0
            )
        assert inflight_task.done() is True
        assert pq_task.done() is True
        assert sess.closed is True

        # Verify self-cancel guard in production _RobinRunActor.mark_ert_closing()
        # and idempotency of production _RobinRunActor._run_ert_cleanup().
        self_cancelled = False
        self_run = _m_ve_gemini_robin_projectors._RobinRunState(
            run_id="run_p21_self_01",
            session_key="sk_p21_self_01",
            client_session_id="sid_p21_self_01",
            principal_id=_SF46_CRED_ID,
            execution_state="RUNNING",
        )
        self_dec = _m_ve_gemini_robin_stream_decoder._RobinStreamDecoder(
            completion_id="cmpl_p21_self_01",
            created=0,
            model_id="gemini-3.1-pro",
            run=self_run,
        )
        self_sess = _Sf46DummySession()
        self_pq_resp = _Sf46DummyResp()
        self_ert_resp = _RobinSteerFakeManagedResp()
        self_pump_gate = asyncio.Event()

        async def _self_ert_pump() -> None:
            await self_pump_gate.wait()

        self_ert_pump_task: asyncio.Task[None] = asyncio.create_task(_self_ert_pump())
        self_actor = _m_ve_gemini_robin_actor._RobinRunActor(
            session_id="sid_p21_self_01",
            session_key="sk_p21_self_01",
            boot_key="bk_p21_self_01",
            full_key="fk_p21_self_01",
            http_session=cast(aiohttp.ClientSession, self_sess),
            response=cast(aiohttp.ClientResponse, self_pq_resp),
            iterator=_Sf46GateIter(b""),
            decoder=self_dec,
            run=self_run,
            ert_response=cast(
                _m_ve_gemini_common_contracts._RobinErtResponseProtocol, self_ert_resp
            ),
            ert_pump_task=self_ert_pump_task,
            credential_id=_SF46_CRED_ID,
            access_token="",
            device_id=_SF46_DEVICE_ID,
        )

        async def _self_caller() -> object:
            nonlocal self_cancelled
            cur = asyncio.current_task()
            assert cur is not None
            self_actor._ert_connect_inflight = _RobinSteerFakeInflightConnect(cur)
            ret = self_actor.mark_ert_closing()
            assert ret is cur
            assert cur in self_actor._ert_inflight_tasks
            assert cur.cancelling() == 0
            try:
                await asyncio.sleep(0)
            except asyncio.CancelledError:
                self_cancelled = True
                raise
            return "ok"

        self_task: asyncio.Task[object] = asyncio.create_task(_self_caller())
        res = await self_task
        assert res == "ok"
        assert self_cancelled is False
        assert self_actor._ert_closing is True

        # Production _run_ert_cleanup() must cancel ERT pump, release ERT response once,
        # and remain strictly idempotent on repeated calls.
        await self_actor._run_ert_cleanup()
        assert self_actor._ert_cleanup_done is True
        assert self_actor.ert_response is None
        assert self_ert_pump_task.done() is True
        assert self_ert_resp.preserved_vals == [False]
        assert self_ert_resp.release_calls == 1

        await self_actor._run_ert_cleanup()
        assert self_actor._ert_cleanup_done is True
        assert self_actor.ert_response is None
        assert self_ert_resp.preserved_vals == [False]
        assert self_ert_resp.release_calls == 1

    asyncio.run(_run())

    # Regression (P1-2): calling _robin_release_parked_stream_sync outside any running event loop
    # must NOT raise RuntimeError('no running event loop'), must cancel inflight ERT connect task,
    # synchronously release responses, and enqueue deferred async cleanup without leaking tasks/loops.
    no_running_loop = False
    try:
        asyncio.get_running_loop()
    except RuntimeError:
        no_running_loop = True
    assert no_running_loop is True

    tmp_loop = asyncio.new_event_loop()
    orig_deferred_len = len(_m_ve_gemini_robin_state._ROBIN_DEFERRED_ABORT_CALLBACKS)
    pending_task: asyncio.Task[object] | None = None
    try:

        async def _no_loop_inflight_waiter() -> object:
            await tmp_loop.create_future()
            return None

        pending_task = tmp_loop.create_task(_no_loop_inflight_waiter())
        no_loop_run = _m_ve_gemini_robin_projectors._RobinRunState(
            run_id="run_p12_noloop_01",
            session_key="sk_p12_noloop_01",
            client_session_id="sid_p12_noloop_01",
            principal_id=_SF46_CRED_ID,
            execution_state="RUNNING",
        )
        no_loop_dec = _m_ve_gemini_robin_stream_decoder._RobinStreamDecoder(
            completion_id="cmpl_p12_noloop_01",
            created=0,
            model_id="gemini-3.1-pro",
            run=no_loop_run,
        )
        no_loop_sess = _Sf46DummySession()
        no_loop_pq_resp = _RobinSteerFakeManagedResp()
        no_loop_ert_resp = _RobinSteerFakeManagedResp()
        no_loop_actor = _m_ve_gemini_robin_actor._RobinRunActor(
            session_id="sid_p12_noloop_01",
            session_key="sk_p12_noloop_01",
            boot_key="bk_p12_noloop_01",
            full_key="fk_p12_noloop_01",
            http_session=cast(aiohttp.ClientSession, no_loop_sess),
            response=cast(aiohttp.ClientResponse, no_loop_pq_resp),
            iterator=_Sf46GateIter(b""),
            decoder=no_loop_dec,
            run=no_loop_run,
            ert_response=cast(
                _m_ve_gemini_common_contracts._RobinErtResponseProtocol,
                no_loop_ert_resp,
            ),
            credential_id=_SF46_CRED_ID,
            access_token="",
            device_id=_SF46_DEVICE_ID,
        )
        no_loop_actor._ert_connect_inflight = _RobinSteerFakeInflightConnect(
            pending_task
        )

        _m_ve_gemini_robin_state._robin_release_parked_stream_sync(no_loop_actor)

        assert no_loop_actor._ert_closing is True
        assert no_loop_actor._ert_connect_inflight is None
        assert pending_task.cancelling() > 0 or pending_task.cancelled()
        assert no_loop_ert_resp.preserved_vals == [False]
        assert no_loop_ert_resp.keep_open is False
        assert no_loop_ert_resp.release_calls >= 1
        assert no_loop_pq_resp.preserved_vals == [False]
        assert no_loop_pq_resp.keep_open is False
        assert no_loop_pq_resp.release_calls >= 1
        assert (
            len(_m_ve_gemini_robin_state._ROBIN_DEFERRED_ABORT_CALLBACKS)
            > orig_deferred_len
        )
    finally:
        del _m_ve_gemini_robin_state._ROBIN_DEFERRED_ABORT_CALLBACKS[orig_deferred_len:]
        if pending_task is not None:
            if not pending_task.done():
                pending_task.cancel()
            tmp_loop.run_until_complete(
                asyncio.gather(pending_task, return_exceptions=True)
            )
        tmp_loop.close()


@selftest("gemini.robin", inline=True)
def test_robin_aclose_response_unified_cancel_and_dual_clear() -> None:
    """BUG_REPRO (Scheme 1): aclose_robin_response performs single dual-clear, sync fallback on CancelledError, and slow-path clean_finish."""

    async def _run() -> None:
        # 1. Normal managed response: clean_finish=False -> dual clear + arelease(reset=True)
        r_norm = _RobinSteerFakeManagedResp()
        await _m_ve_gemini_robin_h2_mux.aclose_robin_response(r_norm, reset=True)
        assert r_norm.preserved_vals == [False]
        assert r_norm.keep_open is False
        assert r_norm.arelease_resets == [True]
        assert r_norm.finish_timeouts == []

        # 2. Normal managed response: clean_finish=True -> dual clear + finish_cleanly
        r_clean = _RobinSteerFakeManagedResp()
        await _m_ve_gemini_robin_h2_mux.aclose_robin_response(
            r_clean, clean_finish=True, finish_timeout_s=1.5
        )
        assert r_clean.preserved_vals == [False]
        assert r_clean.keep_open is False
        assert r_clean.finish_timeouts == [1.5]
        assert r_clean.arelease_resets == []

        # 3. CancelledError during arelease -> sync release() fallback without duplicate preserve_for_handover(False), then re-raises
        r_cancel = _RobinSteerFakeManagedResp(fail_arelease=asyncio.CancelledError())
        got_cancel = False
        try:
            await _m_ve_gemini_robin_h2_mux.aclose_robin_response(r_cancel, reset=True)
        except asyncio.CancelledError:
            got_cancel = True
        assert got_cancel is True
        assert r_cancel.preserved_vals == [False]
        assert r_cancel.keep_open is False
        assert r_cancel.release_calls == 1

        # 4. RuntimeError during arelease -> debug log + sync release() fallback without duplicate preserve_for_handover(False)
        debug_msgs: list[str] = []

        handler = _RobinSteerFakeCaptureHandler(debug_msgs, level=logging.DEBUG)
        orig_level = _m_ve_core_config._llm_log.level
        _m_ve_core_config._llm_log.setLevel(logging.DEBUG)
        _m_ve_core_config._llm_log.addHandler(handler)
        try:
            r_err = _RobinSteerFakeManagedResp(fail_arelease=RuntimeError("mux_err"))
            await _m_ve_gemini_robin_h2_mux.aclose_robin_response(
                r_err, reset=True, log_prefix="Robin test"
            )
            assert r_err.preserved_vals == [False]
            assert r_err.keep_open is False
            assert r_err.release_calls == 1
            assert any(
                "async release failed" in m and "RuntimeError" in m for m in debug_msgs
            )
        finally:
            _m_ve_core_config._llm_log.removeHandler(handler)
            _m_ve_core_config._llm_log.setLevel(orig_level)

        # 5. Slow-path non-managed response with clean_finish=True -> invokes finish_cleanly
        class _SlowCleanResp:
            def __init__(self) -> None:
                self.keep_open = True
                self.finish_calls = 0

            async def finish_cleanly(
                self, timeout_seconds: float | None = None
            ) -> None:
                _ = timeout_seconds
                self.finish_calls += 1

        r_slow = _SlowCleanResp()
        await _m_ve_gemini_robin_h2_mux.aclose_robin_response(
            r_slow, clean_finish=True, finish_timeout_s=0.5
        )
        assert r_slow.keep_open is False
        assert r_slow.finish_calls == 1

        # 6. Sync-only response (only release(), no arelease()) hits _RobinReleasableResponseProtocol branch
        r_sync_only = _RobinSteerFakeSyncOnlyResp(keep_open=True)
        assert not isinstance(
            r_sync_only, _m_ve_gemini_common_contracts._RobinManagedResponseProtocol
        )
        assert not isinstance(
            r_sync_only,
            _m_ve_gemini_common_contracts._RobinAsyncReleasableResponseProtocol,
        )
        assert isinstance(
            r_sync_only, _m_ve_gemini_common_contracts._RobinReleasableResponseProtocol
        )
        await _m_ve_gemini_robin_h2_mux.aclose_robin_response(r_sync_only, reset=True)
        assert r_sync_only.keep_open is False
        assert r_sync_only.release_calls == 1

        # 7. close_robin_response_sync independent branches: clear_handover=False vs True on sync-only non-managed object
        r_sync_keep = _RobinSteerFakeSyncOnlyResp(keep_open=True)
        _m_ve_gemini_robin_h2_mux.close_robin_response_sync(
            r_sync_keep, clear_handover=False
        )
        assert r_sync_keep.keep_open is True
        assert r_sync_keep.release_calls == 1

        r_sync_clear = _RobinSteerFakeSyncOnlyResp(keep_open=True)
        _m_ve_gemini_robin_h2_mux.close_robin_response_sync(
            r_sync_clear, clear_handover=True
        )
        assert r_sync_clear.keep_open is False
        assert r_sync_clear.release_calls == 1

    asyncio.run(_run())


@selftest("gemini.robin", inline=True)
def test_robin_loop_lifecycle_closed_cross_thread_and_toctou() -> None:
    """Rework r1 item 1: real _RobinRunActor.mark_ert_closing and _robin_release_parked_stream_sync across closed loops, cross-thread running loops, and TOCTOU RuntimeError."""

    def _make_real_actor(
        run_id: str,
        pq_resp: _RobinSteerFakeManagedResp,
        ert_resp: _RobinSteerFakeManagedResp,
        inflight_task: asyncio.Task[object],
    ) -> _m_ve_gemini_robin_actor._RobinRunActor:
        run_obj = _m_ve_gemini_robin_projectors._RobinRunState(
            run_id=run_id,
            session_key=f"sk_{run_id}",
            client_session_id=f"sid_{run_id}",
            principal_id=_SF46_CRED_ID,
            execution_state="RUNNING",
        )
        dec_obj = _m_ve_gemini_robin_stream_decoder._RobinStreamDecoder(
            completion_id=f"cmpl_{run_id}",
            created=0,
            model_id="gemini-3.1-pro",
            run=run_obj,
        )
        actor_obj = _m_ve_gemini_robin_actor._RobinRunActor(
            session_id=f"sid_{run_id}",
            session_key=f"sk_{run_id}",
            boot_key=f"bk_{run_id}",
            full_key=f"fk_{run_id}",
            http_session=cast(aiohttp.ClientSession, _Sf46DummySession()),
            response=cast(aiohttp.ClientResponse, pq_resp),
            iterator=_Sf46GateIter(b""),
            decoder=dec_obj,
            run=run_obj,
            ert_response=cast(
                _m_ve_gemini_common_contracts._RobinErtResponseProtocol,
                ert_resp,
            ),
            credential_id=_SF46_CRED_ID,
            access_token="",
            device_id=_SF46_DEVICE_ID,
        )
        actor_obj._ert_connect_inflight = _RobinSteerFakeInflightConnect(inflight_task)
        return actor_obj

    # Group A: closed loop — start coroutine so it suspends, then close loop before cancel
    orig_deferred_len_a = len(_m_ve_gemini_robin_state._ROBIN_DEFERRED_ABORT_CALLBACKS)
    orig_bg_a = set(_m_ve_gemini_robin_state._ROBIN_BG_TASKS)
    closed_loop = asyncio.new_event_loop()
    closed_task: asyncio.Task[object] | None = None
    try:

        async def _suspended_on_closed() -> object:
            await closed_loop.create_future()
            return None

        closed_task = closed_loop.create_task(_suspended_on_closed())
        closed_loop.run_until_complete(asyncio.sleep(0))
        assert not closed_task.done()
        closed_loop.close()
        log_destroy_attr = "_log_destroy_pending"
        setattr(closed_task, log_destroy_attr, False)

        resp_a = _RobinSteerFakeManagedResp()
        ert_a = _RobinSteerFakeManagedResp()
        actor_a = _make_real_actor("run_r1_closed_loop_01", resp_a, ert_a, closed_task)
        ret_a = actor_a.mark_ert_closing()
        assert ret_a is None
        assert actor_a._ert_closing is True
        assert actor_a._ert_connect_inflight is None
        assert closed_task not in actor_a._ert_inflight_tasks

        # Also exercise _robin_release_parked_stream_sync with a closed-loop inflight task
        actor_a._ert_connect_inflight = _RobinSteerFakeInflightConnect(closed_task)
        _m_ve_gemini_robin_state._robin_release_parked_stream_sync(actor_a)
        assert ert_a.keep_open is False and ert_a.release_calls >= 1
        assert resp_a.keep_open is False and resp_a.release_calls >= 1
    finally:
        del _m_ve_gemini_robin_state._ROBIN_DEFERRED_ABORT_CALLBACKS[
            orig_deferred_len_a:
        ]
        for t in set(_m_ve_gemini_robin_state._ROBIN_BG_TASKS) - orig_bg_a:
            _m_ve_gemini_robin_state._ROBIN_BG_TASKS.discard(t)
        if not closed_loop.is_closed():
            closed_loop.close()

    # Group B: cross-thread running loop — cancel from main thread and verify cancelled() + done_callback cleanup
    orig_deferred_len_b = len(_m_ve_gemini_robin_state._ROBIN_DEFERRED_ABORT_CALLBACKS)
    orig_bg_b = set(_m_ve_gemini_robin_state._ROBIN_BG_TASKS)
    bg_loop = asyncio.new_event_loop()
    bg_ready = threading.Event()
    bg_task_holder: list[asyncio.Task[object] | None] = [None]

    def _run_bg_loop() -> None:
        asyncio.set_event_loop(bg_loop)

        async def _bg_waiter() -> object:
            await bg_loop.create_future()
            return None

        bg_task_holder[0] = bg_loop.create_task(_bg_waiter())
        bg_loop.call_soon(bg_ready.set)
        bg_loop.run_forever()

    bg_thread = threading.Thread(target=_run_bg_loop, daemon=True)
    bg_thread.start()
    try:
        assert bg_ready.wait(timeout=2.0)
        bg_task = bg_task_holder[0]
        assert bg_task is not None
        resp_b = _RobinSteerFakeManagedResp()
        ert_b = _RobinSteerFakeManagedResp()
        actor_b = _make_real_actor("run_r1_xthread_01", resp_b, ert_b, bg_task)
        ret_b = actor_b.mark_ert_closing()
        assert ret_b is bg_task
        actor_b._ert_connect_inflight = _RobinSteerFakeInflightConnect(bg_task)
        _m_ve_gemini_robin_state._robin_release_parked_stream_sync(actor_b)
        # Wait on main thread until background task settles cancelled
        deadline = time.monotonic() + 2.0
        while not bg_task.done() and time.monotonic() < deadline:
            time.sleep(0.01)
        assert bg_task.done() is True
        assert bg_task.cancelled() is True
        # Give done_callback a moment to run on bg_loop
        drain_deadline = time.monotonic() + 1.0
        while (
            bg_task in actor_b._ert_inflight_tasks and time.monotonic() < drain_deadline
        ):
            time.sleep(0.01)
        assert bg_task not in actor_b._ert_inflight_tasks
        assert ert_b.release_calls >= 1
        assert resp_b.release_calls >= 1
    finally:
        del _m_ve_gemini_robin_state._ROBIN_DEFERRED_ABORT_CALLBACKS[
            orig_deferred_len_b:
        ]
        for t in set(_m_ve_gemini_robin_state._ROBIN_BG_TASKS) - orig_bg_b:
            _m_ve_gemini_robin_state._ROBIN_BG_TASKS.discard(t)
        if bg_loop.is_running():
            bg_loop.call_soon_threadsafe(bg_loop.stop)
        bg_thread.join(timeout=2.0)
        bg_task_fin = bg_task_holder[0]
        if bg_task_fin is not None and not bg_task_fin.done():
            bg_task_fin.cancel()
            bg_loop.run_until_complete(
                asyncio.gather(bg_task_fin, return_exceptions=True)
            )
        if not bg_loop.is_closed():
            bg_loop.close()

    # Group C: TOCTOU RuntimeError during cancel() — safe fallback, no track_set leak
    orig_deferred_len_c = len(_m_ve_gemini_robin_state._ROBIN_DEFERRED_ABORT_CALLBACKS)
    orig_bg_c = set(_m_ve_gemini_robin_state._ROBIN_BG_TASKS)
    toctou_loop = asyncio.new_event_loop()
    toctou_task: asyncio.Task[object] | None = None
    orig_cancel: object = None
    toctou_cancel_attr = "cancel"
    try:

        async def _toctou_waiter() -> object:
            await toctou_loop.create_future()
            return None

        toctou_task = toctou_loop.create_task(_toctou_waiter())
        orig_cancel = toctou_task.cancel

        def _boom_cancel(msg: object = None) -> bool:
            _ = msg
            raise RuntimeError("TOCTOU loop closed during cancel")

        setattr(toctou_task, toctou_cancel_attr, _boom_cancel)
        resp_c = _RobinSteerFakeManagedResp()
        ert_c = _RobinSteerFakeManagedResp()
        actor_c = _make_real_actor("run_r1_toctou_01", resp_c, ert_c, toctou_task)
        ret_c = actor_c.mark_ert_closing()
        assert ret_c is None
        assert toctou_task not in actor_c._ert_inflight_tasks
        actor_c._ert_connect_inflight = _RobinSteerFakeInflightConnect(toctou_task)
        _m_ve_gemini_robin_state._robin_release_parked_stream_sync(actor_c)
        assert ert_c.release_calls >= 1
        assert resp_c.release_calls >= 1
    finally:
        if toctou_task is not None and orig_cancel is not None:
            setattr(toctou_task, toctou_cancel_attr, orig_cancel)
        del _m_ve_gemini_robin_state._ROBIN_DEFERRED_ABORT_CALLBACKS[
            orig_deferred_len_c:
        ]
        for t in set(_m_ve_gemini_robin_state._ROBIN_BG_TASKS) - orig_bg_c:
            _m_ve_gemini_robin_state._ROBIN_BG_TASKS.discard(t)
        if toctou_task is not None and not toctou_task.done():
            toctou_task.cancel()
            toctou_loop.run_until_complete(
                asyncio.gather(toctou_task, return_exceptions=True)
            )
        if not toctou_loop.is_closed():
            toctou_loop.close()

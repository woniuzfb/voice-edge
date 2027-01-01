"""Deterministic offline tests for Robin steer wire encoding, routing, delta isolation, and external lease boundaries."""

from __future__ import annotations

import asyncio
import json
import os
import time
import uuid
from collections.abc import Mapping
from typing import cast

import aiohttp

import ve.core.config as _m_ve_core_config
import ve.gemini.common.models as _m_ve_gemini_common_models
import ve.gemini.common.store as _m_ve_gemini_common_store
import ve.gemini.robin.actor as _m_ve_gemini_robin_actor
import ve.gemini.robin.client as _m_ve_gemini_robin_client
import ve.gemini.robin.payload as _m_ve_gemini_robin_payload
import ve.gemini.robin.projectors as _m_ve_gemini_robin_projectors
import ve.gemini.robin.relay_client as _m_ve_gemini_robin_relay_client
import ve.gemini.robin.relay_peer as _m_ve_gemini_robin_relay_peer
import ve.gemini.robin.state as _m_ve_gemini_robin_state
import ve.gemini.robin.stream_decoder as _m_ve_gemini_robin_stream_decoder
import ve.gemini.robin.tool_ledger as _m_ve_gemini_robin_tool_ledger
from ve.core.paths import _ve_get_global, _ve_patch_global
from ve.gemini.robin.test._robin_steer_fakes import (
    _SF46_CRED_ID,
    _SF46_DEVICE_ID,
    _SF46_PNG_DATA_URL,
    _RobinSteerFakeOAuthStore,
    _RobinSteerFakeOpenClient,
    _RobinSteerFakeOpenedStream,
    _Sf46DummyResp,
    _Sf46DummySession,
    _Sf46GateIter,
    _sf46_build_completed_pq_frame,
    _sf46_decode_fields,
)
from ve.testing.registry import selftest


@selftest("gemini.robin", inline=True)
def test_robin_steer_f46_wire_encoding_and_validation() -> None:
    """BUG_REPRO / Oracle 2: concurrent steer encodes f46.f4, omits f4, carries 2 repeated UserQuery.f3 attachments, and validates conv_id."""
    att1 = _m_ve_gemini_common_models._RobinAttachmentSpec(
        mime_type="image/png",
        file_name="sample_one.png",
        blob_id="/contrib_service/ttl_1d/selftest_blob_0001",
        cache_key="selftest_cache_key_0001",
        file_type=1,
    )
    att2 = _m_ve_gemini_common_models._RobinAttachmentSpec(
        mime_type="image/png",
        file_name="sample_two.png",
        blob_id="/contrib_service/ttl_1d/selftest_blob_0002",
        cache_key="selftest_cache_key_0002",
        file_type=1,
    )
    conv_id = "c_selftest_steer_wire_01"
    active_req_id = "r_selftest_active_01"
    steer_text = "Please inspect both attached synthetic images now."

    frames = _m_ve_gemini_robin_payload._robin_build_process_query_frames(
        query_text=steer_text,
        conversation_id=conv_id,
        thinking_level="HIGH",
        device_id=_SF46_DEVICE_ID,
        connected_folders=["/w/workspace"],
        include_thinking_field_48=True,
        attachments=[att1, att2],
        mode_variant_id="variant_selftest_01",
        steer_active_request_id=active_req_id,
    )
    assert len(frames) == 4, f"expected 4 frames for steer PQ, got {len(frames)}"

    # Decode frame[0] -> f1000 -> f1001 -> f1 (ClientGenerateRequest)
    f0 = _sf46_decode_fields(frames[0])
    assert 1000 in f0
    init_req = _sf46_decode_fields(cast(bytes, f0[1000][0][1]))
    f1001 = _sf46_decode_fields(cast(bytes, init_req[1001][0][1]))
    cgr = _sf46_decode_fields(cast(bytes, f1001[1][0][1]))

    # f4 (normal continuation) MUST be omitted; f46.f4 MUST carry active_req_id (NOT f46.f6)
    assert 4 not in cgr, "concurrent steer must strictly omit cgr.f4"
    assert 46 in cgr, "concurrent steer must write cgr.f46"
    f46 = _sf46_decode_fields(cast(bytes, cgr[46][0][1]))
    assert cast(bytes, f46[1][0][1]).decode("utf-8") == conv_id
    assert 6 not in f46, "concurrent steer must not write resumeTurn f46.f6"
    assert 4 in f46, "concurrent steer must write f46.f4"
    f46_f4 = _sf46_decode_fields(cast(bytes, f46[4][0][1]))
    f46_f4_f1 = _sf46_decode_fields(cast(bytes, f46_f4[1][0][1]))
    assert cast(bytes, f46_f4_f1[1][0][1]).decode("utf-8") == active_req_id

    # UserQuery (cgr.f1) carries steer text and 2 repeated UserQuery.f3 attachments
    uq = _sf46_decode_fields(cast(bytes, cgr[1][0][1]))
    assert cast(bytes, uq[1][0][1]).decode("utf-8") == steer_text
    uq_atts = uq.get(3, [])
    assert len(uq_atts) == 2, f"expected 2 UserQuery.f3 entries, got {len(uq_atts)}"
    expected_atts = [
        (att1.blob_id, att1.mime_type, att1.cache_key, att1.file_name),
        (att2.blob_id, att2.mime_type, att2.cache_key, att2.file_name),
    ]
    for idx, (exp_blob, exp_mime, exp_ck, exp_name) in enumerate(expected_atts):
        att_pb = _sf46_decode_fields(cast(bytes, uq_atts[idx][1]))
        meta_pb = _sf46_decode_fields(cast(bytes, att_pb[1][0][1]))
        assert cast(bytes, meta_pb[1][0][1]).decode("utf-8") == exp_blob
        assert meta_pb[2][0][1] == 1
        assert cast(bytes, meta_pb[3][0][1]).decode("utf-8") == exp_mime
        assert meta_pb[4][0][1] == 1
        assert cast(bytes, meta_pb[5][0][1]).decode("utf-8") == exp_ck
        assert cast(bytes, att_pb[2][0][1]).decode("utf-8") == exp_name

    # Preserve f47, f48, f49, f51, f56, f66 and frame[1..3]
    for req_field in (47, 48, 49, 51, 56, 66):
        assert req_field in cgr, f"missing cgr.f{req_field} in concurrent steer"
    f1 = _sf46_decode_fields(frames[1])
    assert 1008 in f1
    f2 = _sf46_decode_fields(frames[2])
    f2_inner = _sf46_decode_fields(cast(bytes, f2[1007][0][1]))
    assert cast(bytes, f2_inner[1][0][1]).decode("utf-8") == steer_text
    f3 = _sf46_decode_fields(frames[3])
    f3_inner = _sf46_decode_fields(cast(bytes, f3[1007][0][1]))
    assert f3_inner[2][0][1] == b""

    # Non-empty steer_active_request_id with empty conversation_id MUST raise ValueError
    raised_val_err = False
    try:
        _m_ve_gemini_robin_payload._robin_build_client_generate_request(
            query_text=steer_text,
            conversation_id="",
            steer_active_request_id=active_req_id,
        )
    except ValueError:
        raised_val_err = True
    assert raised_val_err, (
        "empty conversation_id + steer_active_request_id must raise ValueError"
    )

    # Empty steer_active_request_id keeps normal continuation f4 and omits f46
    normal_cgr_raw = _m_ve_gemini_robin_payload._robin_build_client_generate_request(
        query_text=steer_text,
        conversation_id=conv_id,
        parent_request_id="r_parent_01",
        parent_response_id="rc_parent_01",
        steer_active_request_id="",
    )
    normal_cgr = _sf46_decode_fields(normal_cgr_raw)
    assert 4 in normal_cgr
    assert 46 not in normal_cgr


@selftest("gemini.robin", inline=True)
def test_robin_steer_f46_routing_interleaving_and_zero_leak() -> None:
    """BUG_REPRO / Oracle 3: mid-turn steer routing, _ROBIN_ACTIVE_RUNS fallback, dual-stream interleaving, and zero ResourceWarning."""
    import warnings

    spec = _m_ve_gemini_common_models.GeminiModelSpec.from_public_id(
        "gemini:app/gemini-4-neon"
    )
    assert spec is not None
    trk = _m_ve_gemini_common_models.TurnRequestKind

    def _make_parked_actor(
        *,
        run_id: str,
        session_key: str,
        conv_id: str,
        req_id: str,
        resp_id: str,
        pending_tool_calls: list[dict[str, object]],
        pq_task: asyncio.Task[None] | None = None,
        initial_messages: list[dict[str, object]] | None = None,
    ) -> tuple[
        _m_ve_gemini_robin_actor._RobinRunActor,
        _m_ve_gemini_robin_projectors._RobinRunState,
        _Sf46DummySession,
    ]:
        run_st = _m_ve_gemini_robin_projectors._RobinRunState(
            run_id=run_id,
            session_key=session_key,
            client_session_id=session_key,
            principal_id=_SF46_CRED_ID,
            boot_key=session_key,
            full_key="",
            conversation_id=conv_id,
            request_id=req_id,
            response_id=resp_id,
            query_text="Initial task",
            initial_messages=[dict(m) for m in initial_messages]
            if initial_messages
            else [],
            execution_state="WAITING_TOOLS" if pending_tool_calls else "RUNNING",
            attachment_state="TOOL_HANDOFF" if pending_tool_calls else "STREAMING",
        )
        dec = _m_ve_gemini_robin_stream_decoder._RobinStreamDecoder(
            f"chatcmpl-{run_id}", int(time.time()), spec.public_id, run=run_st
        )
        dec.conversation_id = conv_id
        dec.request_id = req_id
        dec.response_id = resp_id
        dec.pending_tool_calls = [dict(tc) for tc in pending_tool_calls]
        sess = _Sf46DummySession()
        act = _m_ve_gemini_robin_actor._RobinRunActor(
            session_id=session_key,
            session_key=session_key,
            boot_key=session_key,
            full_key="",
            http_session=cast(aiohttp.ClientSession, sess),
            response=_Sf46DummyResp(),
            iterator=None,
            decoder=dec,
            run=run_st,
            conversation_id=conv_id,
            request_id=req_id,
            response_id=resp_id,
            pq_pump_task=pq_task,
            credential_id=_SF46_CRED_ID,
            access_token="tok_selftest_steer",
            device_id=_SF46_DEVICE_ID,
            pending_tool_calls=list(dec.pending_tool_calls),
        )
        return act, run_st, sess

    def _FakeSteerClient(
        *,
        credentials: list[_m_ve_gemini_common_models.GeminiOAuthCredential],
        steer_sess: _Sf46DummySession,
        steer_frame: bytes,
        gate: asyncio.Event | None,
        opened_sink: list[dict[str, object]],
    ) -> _RobinSteerFakeOpenClient:
        async def _open_fn(
            _spec: _m_ve_gemini_common_models.GeminiModelSpec,
            payload: dict[str, object],
        ) -> tuple[_m_ve_gemini_robin_actor._GeminiOpenedStream | None, None]:
            opened_sink.append(dict(payload))
            return (
                _RobinSteerFakeOpenedStream.build(
                    frame=steer_frame,
                    gate=gate,
                    session=steer_sess,
                ),
                None,
            )

        return _RobinSteerFakeOpenClient(
            credentials=credentials, open_stream_fn=_open_fn
        )

    async def _run_all_cases() -> None:
        abort_calls: list[tuple[str, str]] = []
        opened_payloads: list[dict[str, object]] = []
        orig_abort = _ve_get_global("_robin_send_abort_generation")

        async def _spy_abort(
            _session: object,
            _token: str,
            conv_id: str,
            req_id: str,
            **_kwargs: object,
        ) -> bool:
            abort_calls.append((conv_id, req_id))
            return True

        _ve_patch_global("_robin_send_abort_generation", _spy_abort)
        try:
            # --- Case A: Parked actor with pending ERT + 2 images -> CONCURRENT_MID_TURN_STEER ---
            base_init_msgs: list[dict[str, object]] = [
                {"role": "user", "content": "Open project workspace."},
                {"role": "assistant", "content": "Workspace ready."},
                {"role": "user", "content": "Inspect the project structure."},
            ]
            _, boot_a, _ = _m_ve_gemini_common_store._dsh_conversation_keys(
                _SF46_CRED_ID, base_init_msgs
            )
            act_a, run_a, _ = _make_parked_actor(
                run_id="run_sf46_case_a",
                session_key=boot_a,
                conv_id="c_sf46_a",
                req_id="r_sf46_a_active",
                resp_id="rc_sf46_a_active",
                pending_tool_calls=[
                    {
                        "id": "call_sf46_a1",
                        "type": "function",
                        "function": {"name": "bash", "arguments": '{"command":"ls"}'},
                    }
                ],
                initial_messages=base_init_msgs,
            )
            _m_ve_gemini_robin_state._robin_register_active_run(run_a)
            _m_ve_gemini_robin_state._robin_park_stream(boot_a, act_a)
            try:
                msgs_a: list[dict[str, object]] = [
                    *base_init_msgs,
                    {
                        "role": "assistant",
                        "content": "",
                        "tool_calls": [
                            {
                                "id": "call_sf46_a1",
                                "type": "function",
                                "function": {
                                    "name": "bash",
                                    "arguments": '{"command":"ls"}',
                                },
                            }
                        ],
                    },
                    {
                        "role": "tool",
                        "tool_call_id": "call_sf46_a1",
                        "name": "bash",
                        "content": "README.md\n[exit code: 0]",
                    },
                    {
                        "role": "user",
                        "content": [
                            {
                                "type": "text",
                                "text": "Switch focus to these two images",
                            },
                            {
                                "type": "image_url",
                                "image_url": {"url": _SF46_PNG_DATA_URL},
                            },
                            {
                                "type": "image_url",
                                "image_url": {
                                    "url": "data:image/png;base64,iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mP8z8BQDwAEhQGAhKmMIQAAAABJRU5ErkJggg=="
                                },
                            },
                        ],
                    },
                ]
                bp_a = _m_ve_gemini_robin_actor._gemini_base_payload(
                    spec,
                    {"model": spec.public_id, "stream": True},
                    msgs_a,
                    credential_id=_SF46_CRED_ID,
                )
                assert bp_a.get("_ve_request_kind") == trk.CONCURRENT_MID_TURN_STEER
                assert bp_a.get("_ve_robin_conv_id") == "c_sf46_a"
                assert bp_a.get("_ve_robin_steer_active_req_id") == "r_sf46_a_active"
                assert "_ve_robin_parent_req_id" not in bp_a
                assert "_ve_robin_parent_resp_id" not in bp_a
                assert bp_a.get("_ve_query_text") == "Switch focus to these two images"
                assert len(cast(list[object], bp_a.get("_ve_robin_attachments"))) == 2
                assert not abort_calls
            finally:
                _m_ve_gemini_robin_state._robin_evict_specific_parked_actor(
                    act_a, boot_a
                )
                _m_ve_gemini_robin_state._robin_unregister_active_run(
                    run_a.run_id, record_ended=False
                )

            # --- Case B: Parked actor with NO pending ERT (thinking/relay hop) + text steer ---
            act_b, run_b, _ = _make_parked_actor(
                run_id="run_sf46_case_b",
                session_key=boot_a,
                conv_id="c_sf46_b",
                req_id="r_sf46_b_active",
                resp_id="rc_sf46_b_active",
                pending_tool_calls=[],
                initial_messages=base_init_msgs,
            )
            _m_ve_gemini_robin_state._robin_register_active_run(run_b)
            _m_ve_gemini_robin_state._robin_park_stream(boot_a, act_b)
            try:
                msgs_b: list[dict[str, object]] = [
                    *base_init_msgs,
                    {"role": "user", "content": "Hold on, check module B instead."},
                ]
                bp_b = _m_ve_gemini_robin_actor._gemini_base_payload(
                    spec,
                    {"model": spec.public_id, "stream": True},
                    msgs_b,
                    credential_id=_SF46_CRED_ID,
                )
                assert bp_b.get("_ve_request_kind") == trk.CONCURRENT_MID_TURN_STEER
                assert bp_b.get("_ve_robin_conv_id") == "c_sf46_b"
                assert bp_b.get("_ve_robin_steer_active_req_id") == "r_sf46_b_active"
                assert bp_b.get("_ve_query_text") == "Hold on, check module B instead."
                assert "_ve_robin_attachments" not in bp_b
                assert not abort_calls
            finally:
                _m_ve_gemini_robin_state._robin_evict_specific_parked_actor(
                    act_b, boot_a
                )
                _m_ve_gemini_robin_state._robin_unregister_active_run(
                    run_b.run_id, record_ended=False
                )

            # --- Case C: Unparked active run in _ROBIN_ACTIVE_RUNS fallback ---
            run_c = _m_ve_gemini_robin_projectors._RobinRunState(
                run_id="run_sf46_case_c",
                session_key=boot_a,
                client_session_id=boot_a,
                principal_id=_SF46_CRED_ID,
                boot_key=boot_a,
                full_key="",
                conversation_id="c_sf46_c",
                request_id="r_sf46_c_active",
                response_id="rc_sf46_c_active",
                initial_messages=[dict(m) for m in base_init_msgs],
                execution_state="RUNNING",
            )
            _m_ve_gemini_robin_state._robin_register_active_run(run_c)
            try:
                msgs_c: list[dict[str, object]] = [
                    *base_init_msgs,
                    {
                        "role": "user",
                        "content": [
                            {"type": "text", "text": "Unparked active run steer"},
                            {
                                "type": "image_url",
                                "image_url": {"url": _SF46_PNG_DATA_URL},
                            },
                        ],
                    },
                ]
                bp_c = _m_ve_gemini_robin_actor._gemini_base_payload(
                    spec,
                    {"model": spec.public_id, "stream": True},
                    msgs_c,
                    credential_id=_SF46_CRED_ID,
                )
                assert bp_c.get("_ve_request_kind") == trk.CONCURRENT_MID_TURN_STEER
                assert bp_c.get("_ve_robin_conv_id") == "c_sf46_c"
                assert bp_c.get("_ve_robin_steer_active_req_id") == "r_sf46_c_active"
                assert bp_c.get("_ve_query_text") == "Unparked active run steer"
                assert len(cast(list[object], bp_c.get("_ve_robin_attachments"))) == 1
                plan_c = bp_c.get("_ve_turn_plan")
                assert isinstance(plan_c, _m_ve_gemini_robin_actor.GeminiTurnPlan)
                assert plan_c.matched_actor is None
                assert plan_c.superseded_run is run_c
            finally:
                _m_ve_gemini_robin_state._robin_unregister_active_run(
                    run_c.run_id, record_ended=False
                )

            # --- Case D: End-to-end dual-stream interleaving (Steer first, Orig first, Direct aclose) ---
            for mode in ("steer_first", "orig_first", "direct_aclose"):
                orig_release_ev = asyncio.Event()
                steer_release_ev = asyncio.Event()
                conv_m = f"c_sf46_{mode}"
                orig_req_m = f"r_sf46_orig_{mode}"
                orig_resp_m = f"rc_sf46_orig_{mode}"
                steer_req_m = f"r_sf46_steer_{mode}"
                steer_resp_m = f"rc_sf46_steer_{mode}"

                init_m: list[dict[str, object]] = [
                    {"role": "user", "content": f"Open session for {mode}"},
                    {"role": "assistant", "content": "Session ready."},
                    {"role": "user", "content": f"Start task for {mode}"},
                ]
                _, boot_m, _ = _m_ve_gemini_common_store._dsh_conversation_keys(
                    _SF46_CRED_ID, init_m
                )

                async def _orig_bg_pump(ev: asyncio.Event = orig_release_ev) -> None:
                    await ev.wait()

                orig_pq_task = asyncio.create_task(_orig_bg_pump())
                orig_actor, orig_run, orig_sess = _make_parked_actor(
                    run_id=f"run_sf46_orig_{mode}",
                    session_key=boot_m,
                    conv_id=conv_m,
                    req_id=orig_req_m,
                    resp_id=orig_resp_m,
                    pending_tool_calls=[],
                    pq_task=orig_pq_task,
                )
                _m_ve_gemini_robin_state._robin_register_active_run(orig_run)
                _m_ve_gemini_robin_state._robin_park_stream(boot_m, orig_actor)

                steer_msgs: list[dict[str, object]] = [
                    *init_m,
                    {
                        "role": "user",
                        "content": [
                            {"type": "text", "text": f"Steer message for {mode}"},
                            {
                                "type": "image_url",
                                "image_url": {"url": _SF46_PNG_DATA_URL},
                            },
                        ],
                    },
                ]
                bp_m = _m_ve_gemini_robin_actor._gemini_base_payload(
                    spec,
                    {"model": spec.public_id, "stream": True},
                    steer_msgs,
                    credential_id=_SF46_CRED_ID,
                )
                assert bp_m.get("_ve_request_kind") == trk.CONCURRENT_MID_TURN_STEER

                steer_frame = _sf46_build_completed_pq_frame(
                    conv_m, steer_req_m, steer_resp_m, f"Steer answer for {mode}"
                )
                steer_sess = _Sf46DummySession()
                fake_cred = _m_ve_gemini_common_models.GeminiOAuthCredential(
                    credential_id=_SF46_CRED_ID,
                    access_token="tok_selftest_steer",
                    refresh_token="rt_selftest",
                    expiry=time.time() + 3600,
                )
                client = _FakeSteerClient(
                    credentials=[fake_cred],
                    steer_sess=steer_sess,
                    steer_frame=steer_frame,
                    gate=steer_release_ev if mode == "orig_first" else None,
                    opened_sink=opened_payloads,
                )
                stream_obj, err_obj = await client.chat_stream(
                    spec,
                    bp_m,
                    steer_msgs,
                )
                assert err_obj is None and stream_obj is not None
                assert orig_run.superseded_by_steer is True

                if mode == "steer_first":
                    chunks: list[bytes] = []
                    async for ch in stream_obj:
                        chunks.append(ch)
                    assert any(b"Steer answer for steer_first" in c for c in chunks)
                    # Original stream finishes late after steer is already done
                    orig_release_ev.set()
                    await asyncio.sleep(0.05)
                elif mode == "orig_first":
                    # Original stream finishes first while steer is still waiting
                    orig_release_ev.set()
                    await asyncio.sleep(0.02)
                    steer_release_ev.set()
                    chunks_o: list[bytes] = []
                    async for ch in stream_obj:
                        chunks_o.append(ch)
                    assert any(b"Steer answer for orig_first" in c for c in chunks_o)
                else:
                    # Direct aclose without iterating
                    await stream_obj.aclose()
                    orig_release_ev.set()

                # Attempted late park / rollback on superseded orig_run must be no-op
                _m_ve_gemini_robin_state._robin_park_stream(boot_m, orig_actor)
                assert (
                    _m_ve_gemini_robin_state._robin_peek_parked_stream(boot_m) is None
                )
                _m_ve_gemini_robin_state._robin_rollback_uncommitted_run_continuation(
                    orig_run,
                    session_id=boot_m,
                    session_key=boot_m,
                    boot_key=boot_m,
                    credential_id=_SF46_CRED_ID,
                )

                # Wait briefly for any bg cleanup tasks
                for _ in range(20):
                    if not _m_ve_gemini_robin_state._ROBIN_BG_TASKS:
                        break
                    await asyncio.sleep(0.01)

                assert orig_sess.closed is True, f"orig session leaked in {mode}"
                assert steer_sess.closed is True, f"steer session leaked in {mode}"
                assert orig_pq_task.done(), f"orig pq_pump_task leaked in {mode}"
                assert not _m_ve_gemini_robin_state._ROBIN_BG_TASKS, (
                    f"_ROBIN_BG_TASKS not drained in {mode}"
                )
                if mode in ("steer_first", "orig_first"):
                    st_after = (
                        _m_ve_gemini_common_models._ROBIN_SESSION_STATE_CACHE.get(
                            boot_m
                        )
                    )
                    assert st_after is not None
                    assert st_after.conversation_id == conv_m
                    assert st_after.parent_request_id == steer_req_m
                    assert st_after.parent_response_id == steer_resp_m
                    assert st_after.binding_state == "committed"

                    # Explicit superseded_by_steer guard check on provisional & commit writes
                    orig_attempt = _m_ve_gemini_robin_state._RobinAttemptContext(
                        attempt_index=1,
                        actor=orig_actor,
                        decoder=orig_actor.decoder,
                        run=orig_run,
                        session_id=boot_m,
                        session_key=boot_m,
                        boot_key=boot_m,
                        full_key="",
                        messages=steer_msgs,
                        prompt_context="",
                        is_auxiliary_req=False,
                        is_compaction_req=False,
                        flush_cached_actor_only=False,
                    )
                    dummy_loop_state = cast(
                        _m_ve_gemini_robin_client.GeminiHTTPClient._StreamLoopState,
                        object(),
                    )
                    client._store_attempt_provisional(dummy_loop_state, orig_attempt)
                    assert orig_attempt.provisional_stored is False
                    await client._commit_robin_turn_continuation(
                        dummy_loop_state, orig_attempt
                    )
                    st_check = (
                        _m_ve_gemini_common_models._ROBIN_SESSION_STATE_CACHE.get(
                            boot_m
                        )
                    )
                    assert st_check is not None
                    assert st_check.conversation_id == conv_m
                    assert st_check.parent_request_id == steer_req_m
                    assert st_check.parent_response_id == steer_resp_m

            # --- Case E: Pre-open early exits (CancelledError & _relay_wait_ready=False) release superseded_actor ---
            for early_mode in ("pre_open_cancel", "relay_not_ready"):
                init_e: list[dict[str, object]] = [
                    {"role": "user", "content": f"Open session {early_mode}"},
                    {"role": "assistant", "content": "Ready."},
                    {"role": "user", "content": f"Start task {early_mode}"},
                ]
                _, boot_e, _ = _m_ve_gemini_common_store._dsh_conversation_keys(
                    _SF46_CRED_ID, init_e
                )
                act_e, run_e, sess_e = _make_parked_actor(
                    run_id=f"run_sf46_orig_{early_mode}",
                    session_key=boot_e,
                    conv_id=f"c_sf46_{early_mode}",
                    req_id=f"r_sf46_orig_{early_mode}",
                    resp_id=f"rc_sf46_orig_{early_mode}",
                    pending_tool_calls=[],
                )
                _m_ve_gemini_robin_state._robin_register_active_run(run_e)
                _m_ve_gemini_robin_state._robin_park_stream(boot_e, act_e)
                msgs_e: list[dict[str, object]] = [
                    *init_e,
                    {"role": "user", "content": f"Steer during {early_mode}"},
                ]
                bp_e = _m_ve_gemini_robin_actor._gemini_base_payload(
                    spec,
                    {"model": spec.public_id, "stream": True},
                    msgs_e,
                    credential_id=_SF46_CRED_ID,
                )
                assert bp_e.get("_ve_request_kind") == trk.CONCURRENT_MID_TURN_STEER
                fake_cred_e = _m_ve_gemini_common_models.GeminiOAuthCredential(
                    credential_id=_SF46_CRED_ID,
                    access_token="tok_selftest_early",
                    refresh_token="rt_selftest",
                    expiry=time.time() + 3600,
                )
                client_e = _FakeSteerClient(
                    credentials=[fake_cred_e],
                    steer_sess=_Sf46DummySession(),
                    steer_frame=_sf46_build_completed_pq_frame(
                        f"c_sf46_{early_mode}",
                        f"r_sf46_steer_{early_mode}",
                        f"rc_sf46_steer_{early_mode}",
                        "unreachable",
                    ),
                    gate=None,
                    opened_sink=[],
                )
                if early_mode == "pre_open_cancel":
                    orig_flush = _ve_get_global("_robin_flush_deferred_aborts")

                    async def _cancel_flush(*_args: object, **_kwargs: object) -> None:
                        raise asyncio.CancelledError()

                    _ve_patch_global("_robin_flush_deferred_aborts", _cancel_flush)
                    try:
                        cancelled_seen = False
                        try:
                            await client_e.chat_stream(spec, bp_e, msgs_e)
                        except asyncio.CancelledError:
                            cancelled_seen = True
                        assert cancelled_seen is True
                    finally:
                        _ve_patch_global("_robin_flush_deferred_aborts", orig_flush)
                else:
                    orig_relay_enabled = _ve_get_global("_relay_enabled")
                    orig_relay_wait = _ve_get_global("_relay_wait_ready")
                    bp_e["_ve_robin_tools"] = [
                        {
                            "type": "function",
                            "function": {
                                "name": "read",
                                "parameters": {"type": "object", "properties": {}},
                            },
                        }
                    ]

                    def _relay_always_on() -> bool:
                        return True

                    def _wait_false(*_args: object, **_kwargs: object) -> bool:
                        return False

                    _ve_patch_global("_relay_enabled", _relay_always_on)
                    _ve_patch_global("_relay_wait_ready", _wait_false)
                    try:
                        st_e, err_e = await client_e.chat_stream(spec, bp_e, msgs_e)
                        assert st_e is None and err_e is not None
                    finally:
                        _ve_patch_global("_relay_enabled", orig_relay_enabled)
                        _ve_patch_global("_relay_wait_ready", orig_relay_wait)

                for _ in range(20):
                    if not _m_ve_gemini_robin_state._ROBIN_BG_TASKS:
                        break
                    await asyncio.sleep(0.01)

                if early_mode == "pre_open_cancel":
                    assert sess_e.closed is True, (
                        f"superseded session leaked in {early_mode}"
                    )
                    assert (
                        _m_ve_gemini_robin_state._robin_peek_parked_stream(boot_e)
                        is None
                    )
                else:
                    # Transient relay_not_ready (503) preserves the healthy parked actor
                    # by re-parking it back into _ROBIN_PARKED_STREAMS instead of destroying it.
                    assert sess_e.closed is False
                    assert run_e.steer_pending is False
                    assert (
                        _m_ve_gemini_robin_state._robin_peek_parked_stream(boot_e)
                        is act_e
                    )
                    with _m_ve_gemini_robin_state._ROBIN_PARKED_STREAMS_LOCK:
                        for ke in (boot_e, f"run::{run_e.run_id}"):
                            _m_ve_gemini_robin_state._ROBIN_PARKED_STREAMS.pop(ke, None)
                _m_ve_gemini_robin_state._robin_unregister_active_run(
                    run_e.run_id, record_ended=False
                )

            # --- Case F: Secondary-plan downgrade from CONCURRENT_MID_TURN_STEER -> NEW_CONVERSATION_TURN ---
            case_f_nonce = uuid.uuid4().hex[:12]
            for dg_mode in ("with_committed_parent", "without_committed_parent"):
                init_f: list[dict[str, object]] = [
                    {
                        "role": "user",
                        "content": f"Open session {dg_mode} {case_f_nonce}",
                    },
                    {"role": "assistant", "content": "Ready."},
                    {"role": "user", "content": f"Followup {dg_mode} {case_f_nonce}"},
                ]
                _, boot_f, _ = _m_ve_gemini_common_store._dsh_conversation_keys(
                    _SF46_CRED_ID, init_f
                )
                dg_sink: list[dict[str, object]] = []
                if dg_mode == "with_committed_parent":
                    _m_ve_gemini_common_models._ROBIN_SESSION_STATE_CACHE[boot_f] = (
                        _m_ve_gemini_common_models._RobinSessionState(
                            session_key=boot_f,
                            client_session_id=boot_f,
                            principal_id=_SF46_CRED_ID,
                            boot_key=boot_f,
                            full_key="",
                            conversation_id="c_sf46_committed_parent",
                            parent_request_id="r_sf46_committed_parent",
                            parent_response_id="rc_sf46_committed_parent",
                            binding_state="committed",
                        )
                    )
                bp_f = _m_ve_gemini_robin_actor._gemini_base_payload(
                    spec,
                    {"model": spec.public_id, "stream": True},
                    init_f,
                    credential_id=_SF46_CRED_ID,
                )
                # Simulate stale first-pass steer metadata before actor disappeared
                bp_f["_ve_robin_steer_active_req_id"] = "r_sf46_stale_steer"
                bp_f["_ve_robin_conv_id"] = "c_sf46_stale_uncommitted"
                bp_f.pop("_ve_robin_parent_req_id", None)
                bp_f.pop("_ve_robin_parent_resp_id", None)
                fake_cred_f = _m_ve_gemini_common_models.GeminiOAuthCredential(
                    credential_id=_SF46_CRED_ID,
                    access_token="tok_selftest_dg",
                    refresh_token="rt_selftest",
                    expiry=time.time() + 3600,
                )
                dg_sess = _Sf46DummySession()
                client_f = _FakeSteerClient(
                    credentials=[fake_cred_f],
                    steer_sess=dg_sess,
                    steer_frame=_sf46_build_completed_pq_frame(
                        "c_sf46_dg_done", "r_sf46_dg_done", "rc_sf46_dg_done", "ok"
                    ),
                    gate=None,
                    opened_sink=dg_sink,
                )
                st_f, err_f = await client_f.chat_stream(spec, bp_f, init_f)
                assert err_f is None and st_f is not None
                async for _ in st_f:
                    pass
                assert dg_sess.closed is True
                assert len(dg_sink) == 1
                assert "_ve_robin_steer_active_req_id" not in dg_sink[0]
                if dg_mode == "with_committed_parent":
                    assert dg_sink[0].get("_ve_robin_conv_id") == (
                        "c_sf46_committed_parent"
                    )
                    assert dg_sink[0].get("_ve_robin_parent_req_id") == (
                        "r_sf46_committed_parent"
                    )
                    assert dg_sink[0].get("_ve_robin_parent_resp_id") == (
                        "rc_sf46_committed_parent"
                    )
                else:
                    assert "_ve_robin_conv_id" not in dg_sink[0]
                    assert "_ve_robin_parent_req_id" not in dg_sink[0]
                    assert "_ve_robin_parent_resp_id" not in dg_sink[0]

            # Case F(1): Downgrade with restored_st is None (no-assistant image Turn 1 + plain-text Turn 2)
            msgs_f1: list[dict[str, object]] = [
                {
                    "role": "user",
                    "content": [
                        {"type": "text", "text": "Turn 1 image prompt f1"},
                        {"type": "image_url", "image_url": {"url": _SF46_PNG_DATA_URL}},
                    ],
                },
                {"role": "user", "content": "Turn 2 plain text steer f1"},
            ]
            bp_f1 = _m_ve_gemini_robin_actor._gemini_base_payload(
                spec,
                {"model": spec.public_id, "stream": True},
                msgs_f1,
                credential_id=_SF46_CRED_ID,
            )
            bp_f1["_ve_robin_steer_active_req_id"] = "r_sf46_stale_f1"
            bp_f1["_ve_robin_conv_id"] = "c_sf46_stale_f1"
            bp_f1["_ve_robin_parent_req_id"] = "r_sf46_stale_parent_f1"
            bp_f1["_ve_robin_parent_resp_id"] = "rc_sf46_stale_parent_f1"
            bp_f1["_ve_conv_base_msg_idx"] = 99
            bp_f1["_ve_synced_turn_count"] = 3
            bp_f1["_ve_base_context_tokens"] = 999
            bp_f1["_ve_query_text"] = "Turn 2 plain text steer f1"
            bp_f1.pop("_ve_robin_attachments", None)
            bp_f1["_ve_robin_uploaded_attachments"] = [
                _m_ve_gemini_common_models._RobinAttachmentSpec(
                    mime_type="image/png",
                    file_name="stale_f1.png",
                    blob_id="/contrib_service/ttl_1d/selftest_stale_f1",
                    cache_key="selftest_stale_f1",
                    file_type=1,
                )
            ]
            f1_sink: list[dict[str, object]] = []
            f1_sess = _Sf46DummySession()
            client_f1 = _FakeSteerClient(
                credentials=[
                    _m_ve_gemini_common_models.GeminiOAuthCredential(
                        credential_id=_SF46_CRED_ID,
                        access_token="tok_selftest_dg_f1",
                        refresh_token="rt_selftest",
                        expiry=time.time() + 3600,
                    )
                ],
                steer_sess=f1_sess,
                steer_frame=_sf46_build_completed_pq_frame(
                    "c_sf46_dg_f1", "r_sf46_dg_f1", "rc_sf46_dg_f1", "ok_f1"
                ),
                gate=None,
                opened_sink=f1_sink,
            )
            st_f1, err_f1 = await client_f1.chat_stream(spec, bp_f1, msgs_f1)
            assert err_f1 is None and st_f1 is not None
            async for _ in st_f1:
                pass
            assert f1_sess.closed is True
            assert len(f1_sink) == 1
            assert "_ve_robin_steer_active_req_id" not in f1_sink[0]
            assert "_ve_robin_conv_id" not in f1_sink[0]
            assert "_ve_robin_parent_req_id" not in f1_sink[0]
            assert "_ve_robin_parent_resp_id" not in f1_sink[0]
            assert "_ve_robin_uploaded_attachments" not in f1_sink[0]
            assert f1_sink[0].get("_ve_conv_base_msg_idx") == 0
            assert f1_sink[0].get("_ve_synced_turn_count") == 0
            assert f1_sink[0].get("_ve_base_context_tokens") == 0
            q_f1_out = str(f1_sink[0].get("_ve_query_text") or "")
            assert "Turn 1 image prompt f1" in q_f1_out
            assert "Turn 2 plain text steer f1" in q_f1_out
            atts_f1_out = cast(
                list[object], f1_sink[0].get("_ve_robin_attachments") or []
            )
            assert len(atts_f1_out) == 1

            # Case F(2): Downgrade with restored_st is not None (older Turn 0 committed parent)
            msgs_f2: list[dict[str, object]] = [
                {
                    "role": "user",
                    "content": [
                        {"type": "text", "text": "Turn 0 committed prompt f2"},
                        {"type": "image_url", "image_url": {"url": _SF46_PNG_DATA_URL}},
                    ],
                },
                {"role": "assistant", "content": "Turn 0 committed reply f2."},
                {"role": "user", "content": "Turn 1 pending prompt f2"},
                {"role": "user", "content": "Turn 2 steer prompt f2"},
            ]
            _, boot_f2, _ = _m_ve_gemini_common_store._dsh_conversation_keys(
                _SF46_CRED_ID, msgs_f2
            )
            _, prior_turns_f2, _ = (
                _m_ve_gemini_common_store._robin_extract_turn_anchors(msgs_f2)
            )
            prior_hash_f2 = _m_ve_gemini_common_store._robin_compute_turns_hash(
                prior_turns_f2
            )
            _m_ve_gemini_common_models._ROBIN_SESSION_STATE_CACHE[boot_f2] = (
                _m_ve_gemini_common_models._RobinSessionState(
                    session_key=boot_f2,
                    client_session_id=boot_f2,
                    principal_id=_SF46_CRED_ID,
                    boot_key=boot_f2,
                    full_key="",
                    conversation_id="c_sf46_dg_t0",
                    parent_request_id="r_sf46_dg_t0",
                    parent_response_id="rc_sf46_dg_t0",
                    conv_base_msg_idx=0,
                    synced_turn_count=len(prior_turns_f2),
                    synced_turns_hash=prior_hash_f2,
                    context_tokens=1234,
                    binding_state="committed",
                )
            )
            bp_f2 = _m_ve_gemini_robin_actor._gemini_base_payload(
                spec,
                {"model": spec.public_id, "stream": True},
                msgs_f2,
                credential_id=_SF46_CRED_ID,
            )
            bp_f2["_ve_robin_steer_active_req_id"] = "r_sf46_stale_f2"
            bp_f2["_ve_robin_conv_id"] = "c_sf46_stale_f2"
            bp_f2.pop("_ve_robin_parent_req_id", None)
            bp_f2.pop("_ve_robin_parent_resp_id", None)
            bp_f2["_ve_conv_base_msg_idx"] = 9
            bp_f2["_ve_synced_turn_count"] = 9
            bp_f2["_ve_base_context_tokens"] = 9999
            bp_f2["_ve_query_text"] = "Turn 2 steer prompt f2"
            bp_f2["_ve_robin_attachments"] = [
                _m_ve_gemini_common_models._RobinAttachmentSpec(
                    mime_type="image/png",
                    file_name="stale_f2.png",
                    raw_bytes=b"stale",
                )
            ]
            bp_f2["_ve_robin_uploaded_attachments"] = [
                _m_ve_gemini_common_models._RobinAttachmentSpec(
                    mime_type="image/png",
                    file_name="stale_up_f2.png",
                    blob_id="/contrib_service/ttl_1d/selftest_stale_f2",
                    cache_key="selftest_stale_f2",
                    file_type=1,
                )
            ]
            f2_sink: list[dict[str, object]] = []
            f2_sess = _Sf46DummySession()
            client_f2 = _FakeSteerClient(
                credentials=[
                    _m_ve_gemini_common_models.GeminiOAuthCredential(
                        credential_id=_SF46_CRED_ID,
                        access_token="tok_selftest_dg_f2",
                        refresh_token="rt_selftest",
                        expiry=time.time() + 3600,
                    )
                ],
                steer_sess=f2_sess,
                steer_frame=_sf46_build_completed_pq_frame(
                    "c_sf46_dg_t0", "r_sf46_dg_f2", "rc_sf46_dg_f2", "ok_f2"
                ),
                gate=None,
                opened_sink=f2_sink,
            )
            st_f2, err_f2 = await client_f2.chat_stream(spec, bp_f2, msgs_f2)
            assert err_f2 is None and st_f2 is not None
            async for _ in st_f2:
                pass
            assert f2_sess.closed is True
            assert len(f2_sink) == 1
            assert "_ve_robin_steer_active_req_id" not in f2_sink[0]
            assert f2_sink[0].get("_ve_robin_conv_id") == "c_sf46_dg_t0"
            assert f2_sink[0].get("_ve_robin_parent_req_id") == "r_sf46_dg_t0"
            assert f2_sink[0].get("_ve_robin_parent_resp_id") == "rc_sf46_dg_t0"
            assert f2_sink[0].get("_ve_conv_base_msg_idx") == 0
            assert f2_sink[0].get("_ve_synced_turn_count") == len(prior_turns_f2)
            assert f2_sink[0].get("_ve_base_context_tokens") == 1234
            assert "_ve_robin_uploaded_attachments" not in f2_sink[0]
            assert "_ve_robin_attachments" not in f2_sink[0]
            q_f2_out = str(f2_sink[0].get("_ve_query_text") or "")
            assert "Turn 1 pending prompt f2" in q_f2_out
            assert "Turn 2 steer prompt f2" in q_f2_out
            assert "Turn 0 committed prompt f2" not in q_f2_out

            # Secondary-plan upgrade to plain-text CONCURRENT_MID_TURN_STEER must clear stale attachments
            init_u: list[dict[str, object]] = [
                {"role": "user", "content": "Open session upgrade_clear_att"},
                {"role": "assistant", "content": "Ready."},
                {"role": "user", "content": "Start task upgrade_clear_att"},
            ]
            _, boot_u, _ = _m_ve_gemini_common_store._dsh_conversation_keys(
                _SF46_CRED_ID, init_u
            )
            msgs_u: list[dict[str, object]] = [
                *init_u,
                {"role": "user", "content": "Plain text steer after upgrade"},
            ]
            bp_u = _m_ve_gemini_robin_actor._gemini_base_payload(
                spec,
                {"model": spec.public_id, "stream": True},
                msgs_u,
                credential_id=_SF46_CRED_ID,
            )
            bp_u["_ve_robin_attachments"] = [
                {"mime_type": "image/png", "data": b"stale", "name": "stale.png"}
            ]
            bp_u["_ve_robin_uploaded_attachments"] = [
                _m_ve_gemini_common_models._RobinAttachmentSpec(
                    mime_type="image/png",
                    file_name="stale_uploaded.png",
                    blob_id="/contrib_service/ttl_1d/selftest_stale_blob",
                    cache_key="selftest_stale_cache",
                    file_type=1,
                )
            ]
            act_u, run_u, sess_u = _make_parked_actor(
                run_id="run_sf46_orig_upgrade",
                session_key=boot_u,
                conv_id="c_sf46_upgrade",
                req_id="r_sf46_orig_upgrade",
                resp_id="rc_sf46_orig_upgrade",
                pending_tool_calls=[],
                initial_messages=init_u,
            )
            _m_ve_gemini_robin_state._robin_register_active_run(run_u)
            _m_ve_gemini_robin_state._robin_park_stream(boot_u, act_u)
            up_sink: list[dict[str, object]] = []
            up_sess = _Sf46DummySession()
            fake_cred_u = _m_ve_gemini_common_models.GeminiOAuthCredential(
                credential_id=_SF46_CRED_ID,
                access_token="tok_selftest_up",
                refresh_token="rt_selftest",
                expiry=time.time() + 3600,
            )
            client_u = _FakeSteerClient(
                credentials=[fake_cred_u],
                steer_sess=up_sess,
                steer_frame=_sf46_build_completed_pq_frame(
                    "c_sf46_upgrade",
                    "r_sf46_steer_upgrade",
                    "rc_sf46_steer_upgrade",
                    "ok_upgrade",
                ),
                gate=None,
                opened_sink=up_sink,
            )
            st_u, err_u = await client_u.chat_stream(spec, bp_u, msgs_u)
            assert err_u is None and st_u is not None
            async for _ in st_u:
                pass
            for _ in range(20):
                if not _m_ve_gemini_robin_state._ROBIN_BG_TASKS:
                    break
                await asyncio.sleep(0.01)
            assert up_sess.closed is True
            assert sess_u.closed is True
            assert len(up_sink) == 1
            assert up_sink[0].get("_ve_robin_steer_active_req_id") == (
                "r_sf46_orig_upgrade"
            )
            assert up_sink[0].get("_ve_query_text") == "Plain text steer after upgrade"
            assert "Start task upgrade_clear_att" not in str(
                up_sink[0].get("_ve_query_text")
            )
            assert "_ve_robin_attachments" not in up_sink[0]
            assert "_ve_robin_uploaded_attachments" not in up_sink[0]
            _m_ve_gemini_robin_state._robin_unregister_active_run(
                run_u.run_id, record_ended=False
            )

            assert all(
                not req_id.startswith("r_sf46_orig_") for _, req_id in abort_calls
            ), f"unexpected AbortGeneration on superseded orig run: {abort_calls}"
            assert len(opened_payloads) == 3
            assert all(p.get("_ve_robin_steer_active_req_id") for p in opened_payloads)
        finally:
            _ve_patch_global("_robin_send_abort_generation", orig_abort)
            with _m_ve_gemini_common_models._ROBIN_SESSION_STATE_LOCK:
                for k, v in list(
                    _m_ve_gemini_common_models._ROBIN_SESSION_STATE_CACHE.items()
                ):
                    if _SF46_CRED_ID in k or (
                        v is not None and v.principal_id == _SF46_CRED_ID
                    ):
                        _m_ve_gemini_common_models._ROBIN_SESSION_STATE_CACHE.pop(
                            k, None
                        )

    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always", ResourceWarning)
        asyncio.run(_run_all_cases())
    res_warns = [w for w in caught if issubclass(w.category, ResourceWarning)]
    assert not res_warns, f"unexpected ResourceWarning: {res_warns}"


@selftest("gemini.robin", inline=True)
def test_robin_steer_f46_preservation_boundaries() -> None:
    """PRESERVATION: idle image turn, Case 15d spliced text, crash/early/chained deferred recovery, resumeTurn f46.f6, and peer flag default."""
    spec = _m_ve_gemini_common_models.GeminiModelSpec.from_public_id(
        "gemini:app/gemini-4-neon"
    )
    assert spec is not None
    trk = _m_ve_gemini_common_models.TurnRequestKind

    # 1. Idle session with 2 images -> NEW_CONVERSATION_TURN (no steer_active_req_id)
    idle_msgs: list[dict[str, object]] = [
        {
            "role": "user",
            "content": [
                {"type": "text", "text": "Analyze these two charts"},
                {"type": "image_url", "image_url": {"url": _SF46_PNG_DATA_URL}},
                {
                    "type": "image_url",
                    "image_url": {
                        "url": "data:image/png;base64,iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mP8z8BQDwAEhQGAhKmMIQAAAABJRU5ErkJggg=="
                    },
                },
            ],
        }
    ]
    bp_idle = _m_ve_gemini_robin_actor._gemini_base_payload(
        spec,
        {"model": spec.public_id, "stream": True},
        idle_msgs,
        credential_id=_SF46_CRED_ID,
    )
    assert bp_idle.get("_ve_request_kind") == trk.NEW_CONVERSATION_TURN
    assert "_ve_robin_steer_active_req_id" not in bp_idle
    assert len(cast(list[object], bp_idle.get("_ve_robin_attachments"))) == 2

    # 2. Case 15d (matching pending tool output + pure text spliced steer) -> IN_FLIGHT_TOOL_CONTINUATION
    init_u: list[dict[str, object]] = [{"role": "user", "content": "Run checks"}]
    _, boot_p, _ = _m_ve_gemini_common_store._dsh_conversation_keys(
        _SF46_CRED_ID, init_u
    )
    run_15d = _m_ve_gemini_robin_projectors._RobinRunState(
        run_id="run_sf46_15d",
        session_key=boot_p,
        client_session_id=boot_p,
        principal_id=_SF46_CRED_ID,
        boot_key=boot_p,
        conversation_id="c_sf46_15d",
        request_id="r_sf46_15d",
        response_id="rc_sf46_15d",
        execution_state="WAITING_TOOLS",
    )
    inv_15d = _m_ve_gemini_robin_tool_ledger._RobinToolInvocation(
        invocation_id="inv_sf46_15d",
        run_id="run_sf46_15d",
        wire_call_id="wire_15d",
        wire_call_id_present=True,
        public_tool_call_id="call_15d_01",
        orig_call_name="run_command",
        dsh_tool_name="bash",
        orig_args={"CommandLine": "ls"},
        adapted_args={"command": "ls"},
        status="DISPATCHED",
    )
    run_15d.tool_ledger.by_public_id["call_15d_01"] = inv_15d
    dec_15d = _m_ve_gemini_robin_stream_decoder._RobinStreamDecoder(
        "chatcmpl-15d", int(time.time()), spec.public_id, run=run_15d
    )
    dec_15d.conversation_id = "c_sf46_15d"
    dec_15d.request_id = "r_sf46_15d"
    dec_15d.response_id = "rc_sf46_15d"
    dec_15d.pending_tool_calls = [
        {
            "id": "call_15d_01",
            "type": "function",
            "function": {"name": "bash", "arguments": '{"command":"ls"}'},
        }
    ]
    act_15d = _m_ve_gemini_robin_actor._RobinRunActor(
        session_id=boot_p,
        session_key=boot_p,
        boot_key=boot_p,
        full_key=boot_p,
        http_session=cast(aiohttp.ClientSession, _Sf46DummySession()),
        response=_Sf46DummyResp(),
        iterator=None,
        decoder=dec_15d,
        run=run_15d,
        conversation_id="c_sf46_15d",
        request_id="r_sf46_15d",
        response_id="rc_sf46_15d",
        pending_tool_calls=list(dec_15d.pending_tool_calls),
    )
    _m_ve_gemini_robin_state._robin_park_stream(boot_p, act_15d)
    try:
        msgs_15d: list[dict[str, object]] = [
            *init_u,
            {
                "role": "assistant",
                "content": "",
                "tool_calls": [
                    {
                        "id": "call_15d_01",
                        "type": "function",
                        "function": {"name": "bash", "arguments": '{"command":"ls"}'},
                    }
                ],
            },
            {
                "role": "tool",
                "tool_call_id": "call_15d_01",
                "name": "bash",
                "content": "ok\n[exit code: 0]",
            },
            {"role": "user", "content": "Also check tests please"},
        ]
        bp_15d = _m_ve_gemini_robin_actor._gemini_base_payload(
            spec,
            {"model": spec.public_id, "stream": True},
            msgs_15d,
            credential_id=_SF46_CRED_ID,
        )
        assert bp_15d.get("_ve_request_kind") == trk.IN_FLIGHT_TOOL_CONTINUATION

        # 3a. Missing active_request_id (very early parked actor) with image -> CRASH_RECOVERY_DEFERRED_CHAIN
        run_15d.request_id = ""
        dec_15d.request_id = ""
        act_15d.request_id = ""
        msgs_early_img: list[dict[str, object]] = [
            *msgs_15d[:-1],
            {
                "role": "user",
                "content": [
                    {"type": "text", "text": "Early image steer"},
                    {"type": "image_url", "image_url": {"url": _SF46_PNG_DATA_URL}},
                ],
            },
        ]
        bp_early = _m_ve_gemini_robin_actor._gemini_base_payload(
            spec,
            {"model": spec.public_id, "stream": True},
            msgs_early_img,
            credential_id=_SF46_CRED_ID,
        )
        assert bp_early.get("_ve_request_kind") == trk.CRASH_RECOVERY_DEFERRED_CHAIN

        # 3b. Queued ask_user_question chained follow-up with active_request_id -> CRASH_RECOVERY_DEFERRED_CHAIN
        run_15d.request_id = "r_sf46_15d"
        dec_15d.request_id = "r_sf46_15d"
        act_15d.request_id = "r_sf46_15d"
        run_15d.pending_chained_followup_texts.append("Queued answer")
        bp_chained = _m_ve_gemini_robin_actor._gemini_base_payload(
            spec,
            {"model": spec.public_id, "stream": True},
            msgs_early_img,
            credential_id=_SF46_CRED_ID,
        )
        assert bp_chained.get("_ve_request_kind") == trk.CRASH_RECOVERY_DEFERRED_CHAIN
        run_15d.pending_chained_followup_texts.clear()

        # 3c. Real crash recovery (tail_seen_turn_boundary) -> CRASH_RECOVERY_DEFERRED_CHAIN
        tv_boundary = _m_ve_gemini_robin_payload._gemini_parse_transcript(
            msgs_early_img
        )
        tv_boundary.tail_seen_turn_boundary = True
        _, kind_boundary, _ = (
            _m_ve_gemini_robin_state._robin_resolve_parked_actor_for_turn(
                tv_boundary,
                session_id=boot_p,
                session_key=boot_p,
                boot_key=boot_p,
                pop_matched=False,
            )
        )
        assert kind_boundary == trk.CRASH_RECOVERY_DEFERRED_CHAIN
    finally:
        _m_ve_gemini_robin_state._robin_evict_specific_parked_actor(act_15d, boot_p)

    # 4. resumeTurn f46.f6 remains byte-faithful (3 frames, f4 present, f46.f6 present, f46.f4 absent)
    resume_frames = _m_ve_gemini_robin_payload._robin_build_resume_turn_frames(
        conversation_id="c_sf46_resume",
        request_id="r_sf46_resume",
        device_id=_SF46_DEVICE_ID,
    )
    assert len(resume_frames) == 3
    rf0 = _sf46_decode_fields(resume_frames[0])
    r_init = _sf46_decode_fields(cast(bytes, rf0[1000][0][1]))
    r_1001 = _sf46_decode_fields(cast(bytes, r_init[1001][0][1]))
    r_cgr = _sf46_decode_fields(cast(bytes, r_1001[1][0][1]))
    assert 4 in r_cgr
    assert 46 in r_cgr
    r_f46 = _sf46_decode_fields(cast(bytes, r_cgr[46][0][1]))
    assert 6 in r_f46
    assert 4 not in r_f46

    # 5. VE_RELAY_PEER_ENABLED default stays "0"
    saved_env = os.environ.pop("VE_RELAY_PEER_ENABLED", None)
    try:
        assert _m_ve_gemini_robin_relay_peer._relay_peer_enabled() is False
    finally:
        if saved_env is not None:
            os.environ["VE_RELAY_PEER_ENABLED"] = saved_env


@selftest("gemini.robin", inline=True)
def test_robin_read_image_ert_guard_and_prod_mcp_exclusion() -> None:
    """BUG_REPRO / Oracle 4: production MCP tools/list excludes read_image without leaking tl_id; ERT f3/f4 prevents blinding and caps f4 at 1."""
    # 1. Production tools/list filter excludes read_image (plain and prefixed) and preserves other tools
    src_tools: list[dict[str, object]] = [
        {
            "name": "read_image",
            "description": "Read image",
            "inputSchema": {
                "type": "object",
                "properties": {"file_path": {"type": "string"}},
                "required": ["file_path"],
            },
        },
        {
            "name": "client:read_image",
            "description": "Prefixed read image",
            "inputSchema": {"type": "object", "properties": {}},
        },
        {
            "name": "veh:read_image",
            "description": "VEH prefixed read image",
            "inputSchema": {"type": "object", "properties": {}},
        },
        {
            "name": "read",
            "description": "Read text file",
            "inputSchema": {
                "type": "object",
                "properties": {"file_path": {"type": "string"}},
                "required": ["file_path"],
            },
        },
    ]
    filtered = _m_ve_gemini_robin_relay_client._relay_filter_prod_tools_list(src_tools)
    assert [t["name"] for t in filtered] == ["read"]

    # End-to-end _relay_mcp_post("tools/list"):
    # (a) when only read_image is active, tools/list returns [] and does NOT allocate/leak tl_id
    # (b) when read + read_image are active, read is returned with _ve_tl_id injected and source dict untouched
    async def _run_mcp_list_checks() -> None:
        orig_catalog_fn = _ve_get_global("_relay_merged_tool_catalog")
        tl_before = len(_m_ve_gemini_robin_relay_client._RELAY_ISSUED_TL_IDS)
        only_ri_tools: list[dict[str, object]] = [dict(src_tools[0])]
        mixed_tools: list[dict[str, object]] = [
            {
                "name": "read_image",
                "description": "Read image",
                "inputSchema": {
                    "type": "object",
                    "properties": {"file_path": {"type": "string"}},
                },
            },
            {
                "name": "read",
                "description": "Read text",
                "inputSchema": {
                    "type": "object",
                    "properties": {"file_path": {"type": "string"}},
                },
            },
        ]
        orig_read_props_keys = set(
            cast(
                dict[str, object],
                cast(dict[str, object], mixed_tools[1]["inputSchema"])["properties"],
            ).keys()
        )
        current_catalog: list[dict[str, object]] = only_ri_tools

        def _fake_catalog() -> list[dict[str, object]]:
            return current_catalog

        orig_oauth = _m_ve_gemini_robin_relay_client._RELAY_OAUTH_STORE

        _ve_patch_global("_relay_merged_tool_catalog", _fake_catalog)
        _ve_patch_global(
            "_RELAY_OAUTH_STORE", _RobinSteerFakeOAuthStore("tok_sf46_mcp")
        )
        _m_ve_gemini_robin_relay_client._RELAY_PEER_RUNS["run_sf46_mcp_list"] = cast(
            _m_ve_gemini_robin_relay_client._RelayPeerRunState, object()
        )
        try:
            body = json.dumps(
                {"jsonrpc": "2.0", "id": 1, "method": "tools/list", "params": {}}
            ).encode("utf-8")
            headers = {
                "content-type": "application/json",
                "accept": "application/json, text/event-stream",
                "authorization": "Bearer tok_sf46_mcp",
            }
            st1, _, raw1 = await _m_ve_gemini_robin_relay_client._relay_mcp_post(
                headers,
                body,
                http_id="h_sf46_1",
                connection_id="c_sf46_1",
                abort_evt=None,
            )
            assert st1 == 200
            assert json.loads(raw1)["result"]["tools"] == []
            assert (
                len(_m_ve_gemini_robin_relay_client._RELAY_ISSUED_TL_IDS) == tl_before
            ), "tools/list with only read_image must not leak tl_id"

            current_catalog = mixed_tools
            st2, _, raw2 = await _m_ve_gemini_robin_relay_client._relay_mcp_post(
                headers,
                body,
                http_id="h_sf46_2",
                connection_id="c_sf46_2",
                abort_evt=None,
            )
            assert st2 == 200
            tools2 = json.loads(raw2)["result"]["tools"]
            assert all(t.get("name") != "read_image" for t in tools2)
            assert [t.get("name") for t in tools2] == ["read"]
            props2 = tools2[0]["inputSchema"]["properties"]
            assert set(props2.keys()) == orig_read_props_keys | {"_ve_tl_id"}
            # Source dict must not be mutated
            assert "_ve_tl_id" not in cast(
                dict[str, object],
                cast(dict[str, object], mixed_tools[1]["inputSchema"])["properties"],
            )
        finally:
            _m_ve_gemini_robin_relay_client._RELAY_PEER_RUNS.pop(
                "run_sf46_mcp_list", None
            )
            _ve_patch_global("_relay_merged_tool_catalog", orig_catalog_fn)
            _ve_patch_global("_RELAY_OAUTH_STORE", orig_oauth)

    asyncio.run(_run_mcp_list_checks())

    # 2. payload.py _robin_project_tool_result_dict anti-blinding guard for read_image, view_file, execute_mcp, dict+note
    ert_atts = [
        {
            "blob_id": "/contrib_service/ttl_1d/selftest_ert_0001",
            "mime_type": "image/png",
            "file_name": "sample_photo.png",
        }
    ]
    proj_ri = _m_ve_gemini_robin_payload._robin_project_tool_result_dict(
        {
            "_orig_call_name": "read_image",
            "output": "Loaded image successfully",
            "_robin_ert_attachments": ert_atts,
        }
    )
    assert proj_ri["status"] == "success"
    assert proj_ri["content"] == "sample_photo.png"
    assert proj_ri["note"] == "Loaded image successfully"

    proj_vf = _m_ve_gemini_robin_payload._robin_project_tool_result_dict(
        {
            "_orig_call_name": "view_file",
            "output": "Viewed image file",
            "_robin_ert_attachments": ert_atts,
        }
    )
    assert proj_vf["content"] == "sample_photo.png"
    assert proj_vf["note"] == "Viewed image file"

    proj_dict_note = _m_ve_gemini_robin_payload._robin_project_tool_result_dict(
        {
            "_orig_call_name": "read_image",
            "output": {"note": "existing_note", "content": "mismatched_caption"},
            "_robin_ert_attachments": ert_atts,
        }
    )
    assert proj_dict_note["content"] == "sample_photo.png"
    assert proj_dict_note["note"] == "existing_note\nmismatched_caption"

    proj_mcp = _m_ve_gemini_robin_payload._robin_project_tool_result_dict(
        {
            "_orig_call_name": "execute_mcp",
            "_mcp_tool": "read_image",
            "output": "mcp output text",
            "_robin_ert_attachments": ert_atts,
        }
    )
    assert "content" not in proj_mcp

    # Error states (is_err=True / status="error") with attachments must also pop "content" and preserve note
    proj_ri_err_flag = _m_ve_gemini_robin_payload._robin_project_tool_result_dict(
        {
            "_orig_call_name": "read_image",
            "output": "Error: failed to decode image",
            "_robin_ert_attachments": ert_atts,
        }
    )
    assert "content" not in proj_ri_err_flag
    assert proj_ri_err_flag.get("status") == "error"
    assert "Error: failed to decode image" in str(
        proj_ri_err_flag.get("error") or proj_ri_err_flag.get("note") or ""
    )

    proj_ri_err_status = _m_ve_gemini_robin_payload._robin_project_tool_result_dict(
        {
            "_orig_call_name": "read_image",
            "output": {
                "status": "error",
                "note": "status_err_note",
                "content": "status_blinding_text",
            },
            "_robin_ert_attachments": ert_atts,
        }
    )
    assert "content" not in proj_ri_err_status
    assert proj_ri_err_status.get("note") == "status_err_note\nstatus_blinding_text"

    # 3. Direct call to _robin_build_execute_remote_tools_result_frame:
    #    - no in-place mutation of caller dict
    #    - lossless note merge + content aligned (read_image) or popped (other tool)
    #    - filters invalid attachment entries, caps f4 at 1 valid entry, cache_key == ""
    def _decode_pb_struct(raw: bytes) -> dict[str, object]:
        decoded: dict[str, object] = {}
        top = _sf46_decode_fields(raw)
        for _wt, entry_raw in top.get(1, []):
            entry = _sf46_decode_fields(cast(bytes, entry_raw))
            if 1 not in entry:
                continue
            key = cast(bytes, entry[1][0][1]).decode("utf-8")
            val_obj: object = None
            if 2 in entry:
                val_msg = _sf46_decode_fields(cast(bytes, entry[2][0][1]))
                if 3 in val_msg:
                    val_obj = cast(bytes, val_msg[3][0][1]).decode("utf-8")
                elif 4 in val_msg:
                    val_obj = bool(val_msg[4][0][1])
            decoded[key] = val_obj
        return decoded

    caller_dict: dict[str, object] = {
        "status": "success",
        "note": "orig_note",
        "content": "wrong_content_value",
    }
    caller_snapshot = dict(caller_dict)
    raw_atts: list[Mapping[str, str]] = [
        {"blob_id": "", "mime_type": "image/png", "file_name": "bad1.png"},
        {
            "blob_id": "/contrib_service/ttl_1d/selftest_ert_v1",
            "mime_type": "image/jpeg",
            "file_name": "good1.jpg",
        },
        {
            "blob_id": "/contrib_service/ttl_1d/selftest_ert_v2",
            "mime_type": "image/png",
            "file_name": "good2.png",
        },
    ]
    frame_ri = (
        _m_ve_gemini_robin_payload._robin_build_execute_remote_tools_result_frame(
            name="client:read_image",
            call_id="call_ert_sf46_01",
            response_dict=caller_dict,
            attachments=raw_atts,
        )
    )
    assert caller_dict == caller_snapshot, "caller response_dict must not be mutated"
    outer = _sf46_decode_fields(frame_ri)
    f2_inner = _sf46_decode_fields(cast(bytes, outer[2][0][1]))
    fn_resp = _sf46_decode_fields(cast(bytes, f2_inner[1][0][1]))
    f4_list = fn_resp.get(4, [])
    assert len(f4_list) == 1, f"expected single f4 entry, got {len(f4_list)}"
    f4_pb = _sf46_decode_fields(cast(bytes, f4_list[0][1]))
    f4_meta = _sf46_decode_fields(cast(bytes, f4_pb[1][0][1]))
    assert (
        cast(bytes, f4_meta[1][0][1]).decode("utf-8")
        == "/contrib_service/ttl_1d/selftest_ert_v1"
    )
    assert cast(bytes, f4_meta[3][0][1]).decode("utf-8") == "image/jpeg"
    assert 5 not in f4_meta or cast(bytes, f4_meta[5][0][1]) == b""
    assert cast(bytes, f4_pb[2][0][1]).decode("utf-8") == "good1.jpg"
    decoded_ri = _decode_pb_struct(cast(bytes, fn_resp[3][0][1]))
    assert decoded_ri.get("content") == "good1.jpg"
    assert decoded_ri.get("note") == "orig_note\nwrong_content_value"

    # Non-image tool with unequal content pops "content" cleanly without mutating caller_dict
    other_dict: dict[str, object] = {"note": "keep_me", "content": "blinding_text"}
    other_snap = dict(other_dict)
    frame_other = (
        _m_ve_gemini_robin_payload._robin_build_execute_remote_tools_result_frame(
            name="custom_tool",
            call_id="call_ert_sf46_02",
            response_dict=other_dict,
            attachments=raw_atts,
        )
    )
    assert other_dict == other_snap
    o_outer = _sf46_decode_fields(frame_other)
    o_f2 = _sf46_decode_fields(cast(bytes, o_outer[2][0][1]))
    o_fn = _sf46_decode_fields(cast(bytes, o_f2[1][0][1]))
    assert len(o_fn.get(4, [])) == 1
    decoded_other = _decode_pb_struct(cast(bytes, o_fn[3][0][1]))
    assert "content" not in decoded_other
    assert decoded_other.get("note") == "keep_me\nblinding_text"


@selftest("gemini.robin", inline=True)
def test_robin_veh_mention_dedup_ignores_markdown_code() -> None:
    """BUG_REPRO / PRESERVATION: `@VEH MCP Server` inside Markdown backticks/code fences must not suppress suffix injection."""
    has_mention = _m_ve_gemini_robin_client._robin_query_has_active_veh_mention
    suffix = _m_ve_gemini_common_store._VE_RELAY_VEH_MENTION_SUFFIX
    suffix_bytes = suffix.encode("utf-8")

    # 1. Backticks, unclosed runs, fenced code blocks, and suffix pasted inside code must NOT count as active mentions
    code_only_cases = [
        "首轮说明中提到了 `@VEH MCP Server` 作为示例。",
        "双反引号包裹 `` `@VEH MCP Server` `` 不算激活。",
        "请看 ``@VEH MCP Server",
        "Use ``foo ``` bar`` and ` @VEH MCP Server `",
        "示例围栏：\n```markdown\n@VEH MCP Server\n```\n请继续执行。",
        "波浪线围栏：\n~~~text\n请调用 @VEH MCP Server\n~~~\n结束。",
        "紧贴标识符 foo@VEH MCP Server 或 @VEH MCP Server_bar 不算激活。",
        f"代码块引用后缀：\n```text\n{suffix}\n```\n请继续。",
        f"行内反引号引用后缀：`{suffix.strip()}`",
    ]
    for txt in code_only_cases:
        assert has_mention(txt) is False, f"expected False for: {txt!r}"

    # 2. Active non-code mentions (including CRLF fences, longer close fences, leading inline triple-backticks, CJK punctuation) and existing suffix must return True
    active_cases = [
        "@VEH MCP Server\n请列出当前目录。",
        "请用 @VEH MCP Server 查询项目状态。",
        "请先看 `@VEH MCP Server` 文档，再用 @VEH MCP Server 执行。",
        "```md\r\nhello\r\n```\r\n请用 @VEH MCP Server",
        "```md\nhello\n````\n请用 @VEH MCP Server",
        "```code``` @VEH MCP Server\n请执行",
        "请用@VEH MCP Server，帮我看文件",
        f"普通问题{suffix}",
    ]
    for txt in active_cases:
        assert has_mention(txt) is True, f"expected True for: {txt!r}"

    # 3. End-to-end `_candidate_targets` verification
    spec = _m_ve_gemini_common_models.GeminiModelSpec.from_public_id(
        "gemini:app/gemini-4-neon"
    )
    assert spec is not None
    fake_cred = _m_ve_gemini_common_models.GeminiOAuthCredential(
        credential_id=_SF46_CRED_ID,
        access_token="tok_selftest_veh_mention",
        refresh_token="rt_selftest",
        expiry=time.time() + 3600,
    )
    client = _m_ve_gemini_robin_client.GeminiHTTPClient(
        credentials=[fake_cred],
        backend=_m_ve_core_config.GEMINI_BACKEND_ROBIN,
    )

    def _build_robin_wire_body(query_text: str) -> bytes:
        import gzip

        targets = client._candidate_targets(
            spec,
            {
                "_ve_query_text": query_text,
                "_ve_relay_inject_veh_mention": True,
                "_ve_robin_device_id": _SF46_DEVICE_ID,
                "_ve_robin_connected_folders": ["/w/workspace"],
                "_ve_robin_bard_mode_id": "mode_selftest",
            },
            fake_cred,
            "tok_selftest_veh_mention",
            "",
        )
        assert targets and targets[0][0] == _m_ve_core_config.GEMINI_BACKEND_ROBIN
        wire_body = targets[0][3]
        assert isinstance(wire_body, bytes)
        unpacked: list[bytes] = []
        pos = 0
        while pos + 5 <= len(wire_body):
            comp = wire_body[pos]
            flen = int.from_bytes(wire_body[pos + 1 : pos + 5], "big")
            chunk = wire_body[pos + 5 : pos + 5 + flen]
            unpacked.append(gzip.decompress(chunk) if comp == 1 else chunk)
            pos += 5 + flen
        return b"".join(unpacked)

    # Code-only inline backticks and fenced block -> suffix MUST be appended
    wire_inline = _build_robin_wire_body("文档里写了 `@VEH MCP Server` 的用法。")
    assert suffix_bytes in wire_inline

    wire_fence = _build_robin_wire_body("```\n@VEH MCP Server\n```\n请分析这段配置。")
    assert suffix_bytes in wire_fence

    # Active non-code mention -> suffix MUST NOT be appended
    wire_active = _build_robin_wire_body("请用 @VEH MCP Server 查询目录。")
    assert suffix_bytes not in wire_active

    # Existing suffix -> must NOT be duplicated
    wire_existing = _build_robin_wire_body(f"普通查询{suffix}")
    assert wire_existing.count(suffix_bytes) == wire_inline.count(suffix_bytes) >= 1


@selftest("gemini.robin", inline=True)
def test_robin_concurrent_steer_delta_isolation_and_boundaries() -> None:
    """Verify concurrent steer delta isolation across no-assistant, dual-attachment, repeat, pure-text, pure-image, chained steers, tool-injected media, and degraded context alignment."""
    import tempfile
    import warnings
    from pathlib import Path

    spec = _m_ve_gemini_common_models.GeminiModelSpec.from_public_id(
        "gemini:app/gemini-4-neon"
    )
    assert spec is not None
    trk = _m_ve_gemini_common_models.TurnRequestKind
    png_b_url = (
        "data:image/png;base64,"
        "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mP8z8BQDwAEhQGAhKmMIQAAAABJRU5ErkJggg=="
    )
    png_c_url = (
        "data:image/png;base64,"
        "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mNk+M9QDwADhgGAWjR9awAAAABJRU5ErkJggg=="
    )

    fake_cred = _m_ve_gemini_common_models.GeminiOAuthCredential(
        credential_id=_SF46_CRED_ID,
        access_token="tok_selftest_delta",
        refresh_token="rt_selftest_delta",
        expiry=time.time() + 3600,
    )

    def _make_active_run(
        *,
        run_id: str,
        boot_key: str,
        conv_id: str,
        req_id: str,
        initial_messages: list[dict[str, object]],
    ) -> _m_ve_gemini_robin_projectors._RobinRunState:
        return _m_ve_gemini_robin_projectors._RobinRunState(
            run_id=run_id,
            session_key=boot_key,
            client_session_id=boot_key,
            principal_id=_SF46_CRED_ID,
            boot_key=boot_key,
            full_key="",
            conversation_id=conv_id,
            request_id=req_id,
            response_id=f"rc_{run_id}",
            initial_messages=[dict(m) for m in initial_messages],
            execution_state="RUNNING",
        )

    def _decode_uq(
        frames: list[bytes],
    ) -> tuple[str, list[tuple[str, str]], str]:
        f0 = _sf46_decode_fields(frames[0])
        init_req = _sf46_decode_fields(cast(bytes, f0[1000][0][1]))
        f1001 = _sf46_decode_fields(cast(bytes, init_req[1001][0][1]))
        cgr = _sf46_decode_fields(cast(bytes, f1001[1][0][1]))
        assert 4 not in cgr
        f46 = _sf46_decode_fields(cast(bytes, cgr[46][0][1]))
        f46_f4 = _sf46_decode_fields(cast(bytes, f46[4][0][1]))
        f46_f4_f1 = _sf46_decode_fields(cast(bytes, f46_f4[1][0][1]))
        active_req_id = cast(bytes, f46_f4_f1[1][0][1]).decode("utf-8")
        uq = _sf46_decode_fields(cast(bytes, cgr[1][0][1]))
        q_text = cast(bytes, uq[1][0][1]).decode("utf-8")
        atts: list[tuple[str, str]] = []
        for _, raw_att in uq.get(3, []):
            att_pb = _sf46_decode_fields(cast(bytes, raw_att))
            meta_pb = _sf46_decode_fields(cast(bytes, att_pb[1][0][1]))
            blob = cast(bytes, meta_pb[1][0][1]).decode("utf-8")
            fname = cast(bytes, att_pb[2][0][1]).decode("utf-8")
            atts.append((blob, fname))
        return q_text, atts, active_req_id

    # --- 1. Explicit fallback when steer_src_run is None or initial_messages is empty ---
    fb_msgs: list[dict[str, object]] = [
        {"role": "system", "content": "System prompt"},
        {
            "role": "user",
            "content": [
                {"type": "text", "text": "Fallback turn 1"},
                {"type": "image_url", "image_url": {"url": _SF46_PNG_DATA_URL}},
            ],
        },
        {"role": "user", "content": "Fallback steer 2"},
    ]
    fb_tv = _m_ve_gemini_robin_payload._gemini_parse_transcript(fb_msgs)
    q_none, atts_none = (
        _m_ve_gemini_robin_payload._robin_extract_concurrent_steer_delta(
            fb_msgs, fb_tv, None
        )
    )
    assert q_none == "Fallback turn 1\n\nFallback steer 2"
    assert len(atts_none) == 1
    empty_run = _make_active_run(
        run_id="run_delta_empty_init",
        boot_key="bk_delta_empty",
        conv_id="c_delta_empty",
        req_id="r_delta_empty",
        initial_messages=[],
    )
    q_empty, atts_empty = (
        _m_ve_gemini_robin_payload._robin_extract_concurrent_steer_delta(
            fb_msgs, fb_tv, empty_run
        )
    )
    assert q_empty == "Fallback turn 1\n\nFallback steer 2"
    assert len(atts_empty) == 1

    def _run_client_capture(
        bp_in: dict[str, object],
        msgs_in: list[dict[str, object]],
        conv_id: str,
        req_id: str,
    ) -> dict[str, object]:
        async def _inner() -> dict[str, object]:
            cap_sink: list[dict[str, object]] = []
            cap_sess = _Sf46DummySession()

            async def _open_cap(
                _spec: _m_ve_gemini_common_models.GeminiModelSpec,
                payload: dict[str, object],
            ) -> tuple[_m_ve_gemini_robin_actor._GeminiOpenedStream | None, None]:
                cap_sink.append(dict(payload))
                fr = _sf46_build_completed_pq_frame(
                    conv_id, req_id, f"rc_{req_id}", "ok"
                )
                return (
                    _RobinSteerFakeOpenedStream.build(
                        frame=fr,
                        session=cap_sess,
                        access_token="tok_selftest_delta",
                    ),
                    None,
                )

            cap_cli = _RobinSteerFakeOpenClient(
                credentials=[fake_cred], open_stream_fn=_open_cap
            )
            st_c, err_c = await cap_cli.chat_stream(spec, bp_in, msgs_in)
            assert err_c is None and st_c is not None
            async for _ in st_c:
                pass
            for _ in range(20):
                if not _m_ve_gemini_robin_state._ROBIN_BG_TASKS:
                    break
                await asyncio.sleep(0.01)
            assert cap_sess.closed is True
            assert len(cap_sink) == 1
            return cap_sink[0]

        with warnings.catch_warnings(record=True) as caught_c:
            warnings.simplefilter("always", ResourceWarning)
            res = asyncio.run(_inner())
        assert not [w for w in caught_c if issubclass(w.category, ResourceWarning)]
        return res

    # --- 2. No-assistant dual-attachment steer (actor + client + wire decode + handle strip + [attachment]) ---
    init_2: list[dict[str, object]] = [
        {"role": "system", "content": "System delta 2"},
        {
            "role": "user",
            "content": [
                {"type": "text", "text": "Inspect first image A"},
                {"type": "image_url", "image_url": {"url": _SF46_PNG_DATA_URL}},
            ],
        },
    ]
    steer_2: list[dict[str, object]] = [
        *init_2,
        {
            "role": "user",
            "content": [
                {"type": "text", "text": "Actually check second image B"},
                {"type": "image_url", "image_url": {"url": png_b_url}},
            ],
        },
    ]
    sid_2 = "sess_delta_case2"
    run_2 = _make_active_run(
        run_id="run_delta_case2",
        boot_key=sid_2,
        conv_id="c_delta_2",
        req_id="r_delta_2_active",
        initial_messages=init_2,
    )
    _m_ve_gemini_robin_state._robin_register_active_run(run_2)
    try:
        bp_2 = _m_ve_gemini_robin_actor._gemini_base_payload(
            spec,
            {"model": spec.public_id, "stream": True, "prompt_cache_key": sid_2},
            steer_2,
            credential_id=_SF46_CRED_ID,
        )
        assert bp_2.get("_ve_request_kind") == trk.CONCURRENT_MID_TURN_STEER
        assert bp_2.get("_ve_query_text") == "Actually check second image B"
        assert "Inspect first image A" not in str(bp_2.get("_ve_query_text"))
        actor_atts_2 = cast(
            list[_m_ve_gemini_common_models._RobinAttachmentSpec],
            bp_2.get("_ve_robin_attachments"),
        )
        assert len(actor_atts_2) == 1

        # Re-verify via client.chat_stream secondary planning with stale uploaded attachments present
        bp_2_cli = dict(bp_2)
        bp_2_cli["_ve_robin_uploaded_attachments"] = [
            _m_ve_gemini_common_models._RobinAttachmentSpec(
                mime_type="image/png",
                file_name="stale_pre.png",
                blob_id="/contrib_service/ttl_1d/selftest_stale_pre",
                cache_key="selftest_stale_pre",
                file_type=1,
            )
        ]
        opened_2 = _run_client_capture(bp_2_cli, steer_2, "c_delta_2", "r_delta_2_new")
        assert opened_2.get("_ve_robin_steer_active_req_id") == "r_delta_2_active"
        assert opened_2.get("_ve_query_text") == "Actually check second image B"
        assert "_ve_robin_uploaded_attachments" not in opened_2
        plan_2 = opened_2.get("_ve_turn_plan")
        assert isinstance(plan_2, _m_ve_gemini_robin_actor.GeminiTurnPlan)
        assert plan_2.query_text == "Actually check second image B"
        cli_atts_2 = cast(
            list[_m_ve_gemini_common_models._RobinAttachmentSpec],
            opened_2.get("_ve_robin_attachments"),
        )
        assert len(cli_atts_2) == 1
        assert cli_atts_2[0].sha256 == actor_atts_2[0].sha256

        # Wire frame decode: only att_2 is serialized in UserQuery.f3
        uploaded_att2 = _m_ve_gemini_common_models._RobinAttachmentSpec(
            mime_type=cli_atts_2[0].mime_type,
            file_name="second_image.png",
            blob_id="/contrib_service/ttl_1d/selftest_blob_delta_02",
            cache_key="selftest_cache_delta_02",
            file_type=1,
        )
        frames_2 = _m_ve_gemini_robin_payload._robin_build_process_query_frames(
            query_text=str(opened_2.get("_ve_query_text") or ""),
            conversation_id="c_delta_2",
            thinking_level="HIGH",
            device_id=_SF46_DEVICE_ID,
            connected_folders=["/w/workspace"],
            include_thinking_field_48=True,
            attachments=[uploaded_att2],
            mode_variant_id="variant_selftest_01",
            steer_active_request_id="r_delta_2_active",
        )
        wire_q2, wire_atts2, wire_req2 = _decode_uq(frames_2)
        assert wire_req2 == "r_delta_2_active"
        assert wire_q2 == "Actually check second image B"
        assert "Inspect first image A" not in wire_q2
        assert wire_atts2 == [
            ("/contrib_service/ttl_1d/selftest_blob_delta_02", "second_image.png")
        ]

        # 2(a): Resolvable DSH file handle is stripped when attachment is extracted
        with tempfile.TemporaryDirectory() as tmpdir:
            sample_f = Path(tmpdir) / "sample_doc.txt"
            sample_bytes = b"synthetic delta document content"
            sample_f.write_bytes(sample_bytes)
            handle_txt = (
                f'[File "sample_doc.txt" ({len(sample_bytes)} bytes, '
                f"sha256:0000000000000000000000000000000000000000000000000000000000000001): "
                f'verbatim read-only copy saved at "{sample_f}".]\n'
                "Summarize this file only."
            )
            steer_2a: list[dict[str, object]] = [
                *init_2,
                {"role": "user", "content": handle_txt},
            ]
            tv_2a = _m_ve_gemini_robin_payload._gemini_parse_transcript(steer_2a)
            q_2a, atts_2a = (
                _m_ve_gemini_robin_payload._robin_extract_concurrent_steer_delta(
                    steer_2a, tv_2a, run_2
                )
            )
            assert len(atts_2a) == 1
            assert q_2a == "Summarize this file only."
            assert "[File " not in q_2a
            # Fallback path (steer_src_run is None) also strips resolvable DSH file handle
            q_2a_fb, atts_2a_fb = (
                _m_ve_gemini_robin_payload._robin_extract_concurrent_steer_delta(
                    steer_2a, tv_2a, None
                )
            )
            assert len(atts_2a_fb) >= 1
            assert "Summarize this file only." in q_2a_fb
            assert "[File " not in q_2a_fb

        # 2(b): Unextractable media part emits "[attachment]" placeholder and does NOT fall back to user_1
        steer_2b: list[dict[str, object]] = [
            *init_2,
            {
                "role": "user",
                "content": [
                    {
                        "type": "image_url",
                        "image_url": {"url": "https://example.invalid/unreachable.png"},
                    }
                ],
            },
        ]
        tv_2b = _m_ve_gemini_robin_payload._gemini_parse_transcript(steer_2b)
        q_2b, atts_2b = (
            _m_ve_gemini_robin_payload._robin_extract_concurrent_steer_delta(
                steer_2b, tv_2b, run_2
            )
        )
        assert q_2b == "[attachment]"
        assert "Inspect first image A" not in q_2b
        assert not atts_2b
    finally:
        _m_ve_gemini_robin_state._robin_unregister_active_run(
            run_2.run_id, record_ended=False
        )

    # --- 3. Identical-text repeat steer ---
    init_3: list[dict[str, object]] = [
        {"role": "system", "content": "System delta 3"},
        {"role": "user", "content": "Ping status"},
    ]
    steer_3: list[dict[str, object]] = [
        *init_3,
        {"role": "user", "content": "Ping status"},
    ]
    run_3 = _make_active_run(
        run_id="run_delta_case3",
        boot_key="bk_delta_3",
        conv_id="c_delta_3",
        req_id="r_delta_3",
        initial_messages=init_3,
    )
    tv_3 = _m_ve_gemini_robin_payload._gemini_parse_transcript(steer_3)
    q_3, atts_3 = _m_ve_gemini_robin_payload._robin_extract_concurrent_steer_delta(
        steer_3, tv_3, run_3
    )
    assert q_3 == "Ping status"
    assert not atts_3

    # --- 4. Image-then-text-only steer (both actor and client) ---
    init_4: list[dict[str, object]] = [
        {"role": "system", "content": "System delta 4"},
        {
            "role": "user",
            "content": [
                {"type": "text", "text": "Analyze image 4"},
                {"type": "image_url", "image_url": {"url": _SF46_PNG_DATA_URL}},
            ],
        },
    ]
    steer_4: list[dict[str, object]] = [
        *init_4,
        {"role": "user", "content": "Never mind the image, just answer in text."},
    ]
    sid_4 = "sess_delta_case4"
    run_4 = _make_active_run(
        run_id="run_delta_case4",
        boot_key=sid_4,
        conv_id="c_delta_4",
        req_id="r_delta_4_active",
        initial_messages=init_4,
    )
    _m_ve_gemini_robin_state._robin_register_active_run(run_4)
    try:
        bp_4 = _m_ve_gemini_robin_actor._gemini_base_payload(
            spec,
            {"model": spec.public_id, "stream": True, "prompt_cache_key": sid_4},
            steer_4,
            credential_id=_SF46_CRED_ID,
        )
        assert (
            bp_4.get("_ve_query_text") == "Never mind the image, just answer in text."
        )
        assert "_ve_robin_attachments" not in bp_4
        bp_4_cli = dict(bp_4)
        bp_4_cli["_ve_robin_uploaded_attachments"] = [
            _m_ve_gemini_common_models._RobinAttachmentSpec(
                mime_type="image/png",
                file_name="stale_4.png",
                blob_id="/contrib_service/ttl_1d/selftest_stale_4",
                cache_key="selftest_stale_4",
                file_type=1,
            )
        ]
        opened_4 = _run_client_capture(bp_4_cli, steer_4, "c_delta_4", "r_delta_4_new")
        assert opened_4.get("_ve_query_text") == (
            "Never mind the image, just answer in text."
        )
        plan_4 = opened_4.get("_ve_turn_plan")
        assert isinstance(plan_4, _m_ve_gemini_robin_actor.GeminiTurnPlan)
        assert plan_4.query_text == "Never mind the image, just answer in text."
        assert "_ve_robin_attachments" not in opened_4
        assert "_ve_robin_uploaded_attachments" not in opened_4
    finally:
        _m_ve_gemini_robin_state._robin_unregister_active_run(
            run_4.run_id, record_ended=False
        )

    # --- 5. Text-then-image-only steer (actor + client + wire fallback to att.file_name) ---
    init_5: list[dict[str, object]] = [
        {"role": "system", "content": "System delta 5"},
        {"role": "user", "content": "Initial text question 5"},
    ]
    steer_5: list[dict[str, object]] = [
        *init_5,
        {
            "role": "user",
            "content": [
                {"type": "image_url", "image_url": {"url": png_b_url}},
            ],
        },
    ]
    sid_5 = "sess_delta_case5"
    run_5 = _make_active_run(
        run_id="run_delta_case5",
        boot_key=sid_5,
        conv_id="c_delta_5",
        req_id="r_delta_5_active",
        initial_messages=init_5,
    )
    _m_ve_gemini_robin_state._robin_register_active_run(run_5)
    try:
        bp_5 = _m_ve_gemini_robin_actor._gemini_base_payload(
            spec,
            {"model": spec.public_id, "stream": True, "prompt_cache_key": sid_5},
            steer_5,
            credential_id=_SF46_CRED_ID,
        )
        atts_5 = cast(
            list[_m_ve_gemini_common_models._RobinAttachmentSpec],
            bp_5.get("_ve_robin_attachments"),
        )
        assert len(atts_5) == 1
        expected_q5 = str(atts_5[0].file_name or "").strip()
        assert expected_q5
        assert bp_5.get("_ve_query_text") == expected_q5
        opened_5 = _run_client_capture(
            dict(bp_5), steer_5, "c_delta_5", "r_delta_5_new"
        )
        assert opened_5.get("_ve_query_text") == expected_q5
        plan_5 = opened_5.get("_ve_turn_plan")
        assert isinstance(plan_5, _m_ve_gemini_robin_actor.GeminiTurnPlan)
        assert plan_5.query_text == expected_q5
        cli_atts_5 = cast(
            list[_m_ve_gemini_common_models._RobinAttachmentSpec],
            opened_5.get("_ve_robin_attachments"),
        )
        assert len(cli_atts_5) == 1
        uploaded_att5 = _m_ve_gemini_common_models._RobinAttachmentSpec(
            mime_type="image/png",
            file_name="pure_steer_img.png",
            blob_id="/contrib_service/ttl_1d/selftest_blob_delta_05",
            cache_key="selftest_cache_delta_05",
            file_type=1,
        )
        wire_bp_5 = dict(opened_5)
        wire_bp_5["_ve_robin_uploaded_attachments"] = [uploaded_att5]
        wire_bp_5["_ve_robin_device_id"] = _SF46_DEVICE_ID
        wire_bp_5["_ve_robin_connected_folders"] = ["/w/workspace"]
        wire_bp_5["_ve_robin_bard_mode_id"] = "mode_selftest_05"
        cli_5_wire = _m_ve_gemini_robin_client.GeminiHTTPClient(
            credentials=[fake_cred], backend=_m_ve_core_config.GEMINI_BACKEND_ROBIN
        )
        cands_5 = cli_5_wire._candidate_targets(
            spec, wire_bp_5, fake_cred, "tok_selftest_delta", ""
        )
        assert cands_5
        wire_body_5 = cast(bytes, cands_5[0][3])
        assert len(wire_body_5) > 5
        f0_len_5 = int.from_bytes(wire_body_5[1:5], "big")
        f0_payload_5 = wire_body_5[5 : 5 + f0_len_5]
        if wire_body_5[0] == 1:
            import gzip

            f0_payload_5 = gzip.decompress(f0_payload_5)
        wire_q5, wire_atts5, _ = _decode_uq([f0_payload_5])
        assert wire_q5 == expected_q5
        assert "Initial text question 5" not in wire_q5
        assert wire_atts5 == [
            ("/contrib_service/ttl_1d/selftest_blob_delta_05", "pure_steer_img.png")
        ]
    finally:
        _m_ve_gemini_robin_state._robin_unregister_active_run(
            run_5.run_id, record_ended=False
        )

    # --- 6. Two consecutive steers: verify real chat_stream records Steer 1 initial_messages ---
    async def _run_case6() -> None:
        init_6: list[dict[str, object]] = [
            {"role": "system", "content": "System delta 6"},
            {"role": "user", "content": "Turn 1 prompt u1"},
        ]
        steer_6_1: list[dict[str, object]] = [
            *init_6,
            {"role": "user", "content": "Steer 1 prompt u2"},
        ]
        steer_6_2: list[dict[str, object]] = [
            *steer_6_1,
            {"role": "user", "content": "Steer 2 prompt u3"},
        ]
        sid_6 = "sess_delta_case6"
        run_6_0 = _make_active_run(
            run_id="run_delta_6_orig",
            boot_key=sid_6,
            conv_id="c_delta_6",
            req_id="r_delta_6_orig",
            initial_messages=init_6,
        )
        _m_ve_gemini_robin_state._robin_register_active_run(run_6_0)
        gate_6 = asyncio.Event()
        opened_6: list[dict[str, object]] = []
        sess_6 = _Sf46DummySession()

        async def _open_gate_6(
            _spec: _m_ve_gemini_common_models.GeminiModelSpec,
            payload: dict[str, object],
        ) -> tuple[_m_ve_gemini_robin_actor._GeminiOpenedStream | None, None]:
            opened_6.append(dict(payload))
            frame_6 = _sf46_build_completed_pq_frame(
                "c_delta_6",
                "r_delta_6_steer1",
                "rc_delta_6_steer1",
                "ok_steer1",
            )
            return (
                _RobinSteerFakeOpenedStream.build(
                    frame=frame_6,
                    gate=gate_6,
                    session=sess_6,
                    access_token="tok_selftest_delta",
                ),
                None,
            )

        cli_6 = _RobinSteerFakeOpenClient(
            credentials=[fake_cred], open_stream_fn=_open_gate_6
        )
        try:
            bp_6_1 = _m_ve_gemini_robin_actor._gemini_base_payload(
                spec,
                {"model": spec.public_id, "stream": True, "prompt_cache_key": sid_6},
                steer_6_1,
                credential_id=_SF46_CRED_ID,
            )
            assert bp_6_1.get("_ve_query_text") == "Steer 1 prompt u2"
            st_6_1, err_6_1 = await cli_6.chat_stream(spec, bp_6_1, steer_6_1)
            assert err_6_1 is None and st_6_1 is not None

            async def _drain_6_1() -> None:
                async for _ in st_6_1:
                    pass

            task_6_1 = asyncio.create_task(_drain_6_1())
            for _ in range(30):
                if opened_6:
                    break
                await asyncio.sleep(0.01)
            assert len(opened_6) == 1
            assert opened_6[0].get("_ve_query_text") == "Steer 1 prompt u2"

            # Locate the real active run created for Steer 1 and verify its initial_messages
            active_6_runs = [
                r
                for r in list(_m_ve_gemini_robin_state._ROBIN_ACTIVE_RUNS.values())
                if r.client_session_id == sid_6 and r.run_id != run_6_0.run_id
            ]
            assert len(active_6_runs) == 1
            run_6_1 = active_6_runs[0]
            assert len(run_6_1.initial_messages) == len(steer_6_1)
            run_6_1.conversation_id = "c_delta_6"
            run_6_1.request_id = "r_delta_6_steer1"

            # Now Steer 2 arrives while Steer 1 is still active -> must send ONLY u3
            bp_6_2 = _m_ve_gemini_robin_actor._gemini_base_payload(
                spec,
                {"model": spec.public_id, "stream": True, "prompt_cache_key": sid_6},
                steer_6_2,
                credential_id=_SF46_CRED_ID,
            )
            assert bp_6_2.get("_ve_request_kind") == trk.CONCURRENT_MID_TURN_STEER
            assert bp_6_2.get("_ve_query_text") == "Steer 2 prompt u3"
            assert "Turn 1 prompt u1" not in str(bp_6_2.get("_ve_query_text"))
            assert "Steer 1 prompt u2" not in str(bp_6_2.get("_ve_query_text"))

            gate_6.set()
            await task_6_1
            for _ in range(20):
                if not _m_ve_gemini_robin_state._ROBIN_BG_TASKS:
                    break
                await asyncio.sleep(0.01)
            assert sess_6.closed is True
        finally:
            gate_6.set()
            _m_ve_gemini_robin_state._robin_unregister_active_run(
                run_6_0.run_id, record_ended=False
            )

    with warnings.catch_warnings(record=True) as caught_6:
        warnings.simplefilter("always", ResourceWarning)
        asyncio.run(_run_case6())
    assert not [w for w in caught_6 if issubclass(w.category, ResourceWarning)]

    # --- 7. Mid-turn steer after assistant(tool_calls) + tool + tool-injected media ---
    init_7: list[dict[str, object]] = [
        {"role": "system", "content": "System delta 7"},
        {"role": "user", "content": "Read sample image"},
        {
            "role": "assistant",
            "content": "",
            "tool_calls": [
                {
                    "id": "call_read_img_7",
                    "type": "function",
                    "function": {
                        "name": "read_image",
                        "arguments": '{"file_path":"/w/workspace/sample.png"}',
                    },
                }
            ],
        },
        {
            "role": "tool",
            "tool_call_id": "call_read_img_7",
            "name": "read_image",
            "content": "Image loaded.",
        },
        {
            "role": "user",
            "content": [
                {"type": "image_url", "image_url": {"url": _SF46_PNG_DATA_URL}},
            ],
        },
        {"role": "user", "content": "Check top-left corner"},
    ]
    steer_7: list[dict[str, object]] = [
        *init_7,
        {
            "role": "user",
            "content": [
                {"type": "image_url", "image_url": {"url": png_c_url}},
            ],
        },
    ]
    run_7 = _make_active_run(
        run_id="run_delta_case7",
        boot_key="bk_delta_7",
        conv_id="c_delta_7",
        req_id="r_delta_7",
        initial_messages=init_7,
    )
    tv_7 = _m_ve_gemini_robin_payload._gemini_parse_transcript(steer_7)
    q_7, atts_7 = _m_ve_gemini_robin_payload._robin_extract_concurrent_steer_delta(
        steer_7, tv_7, run_7
    )
    assert len(atts_7) == 1
    assert q_7 == str(atts_7[0].file_name or "").strip() and bool(q_7)
    # Verify extracted image is png_c_url (not skipped by tool-injected media quota and not _SF46_PNG_DATA_URL)
    tv_7_ref = _m_ve_gemini_robin_payload._gemini_parse_transcript(
        [
            {
                "role": "user",
                "content": [{"type": "image_url", "image_url": {"url": png_c_url}}],
            }
        ]
    )
    assert atts_7[0].sha256 == tv_7_ref.tail_human_attachments[0].sha256

    # --- 8. Degraded alignment: merged system (len(cur) <= len(src)) & front <system-reminder> user insertion ---
    # 8(a): Two system messages merged into one -> len(cur_msgs) == len(src_msgs)
    init_8a: list[dict[str, object]] = [
        {"role": "system", "content": "Sys part 1"},
        {"role": "system", "content": "Sys part 2"},
        {
            "role": "user",
            "content": [
                {"type": "text", "text": "Old turn u1"},
                {"type": "image_url", "image_url": {"url": _SF46_PNG_DATA_URL}},
            ],
        },
    ]
    steer_8a: list[dict[str, object]] = [
        {"role": "system", "content": "Sys part 1\nSys part 2"},
        {
            "role": "user",
            "content": [
                {"type": "text", "text": "Old turn u1"},
                {"type": "image_url", "image_url": {"url": _SF46_PNG_DATA_URL}},
            ],
        },
        {
            "role": "user",
            "content": [
                {"type": "text", "text": "Merged-sys steer u2"},
                {"type": "image_url", "image_url": {"url": png_b_url}},
            ],
        },
    ]
    assert len(steer_8a) == len(init_8a)
    run_8a = _make_active_run(
        run_id="run_delta_case8a",
        boot_key="bk_delta_8a",
        conv_id="c_delta_8a",
        req_id="r_delta_8a",
        initial_messages=init_8a,
    )
    tv_8a = _m_ve_gemini_robin_payload._gemini_parse_transcript(steer_8a)
    q_8a, atts_8a = _m_ve_gemini_robin_payload._robin_extract_concurrent_steer_delta(
        steer_8a, tv_8a, run_8a
    )
    assert q_8a == "Merged-sys steer u2"
    assert "Old turn u1" not in q_8a
    assert len(atts_8a) == 1

    # 8(b): Front <system-reminder> role=="user" inserted (len(cur_msgs) > len(src_msgs))
    init_8b: list[dict[str, object]] = [
        {"role": "system", "content": "System delta 8b"},
        {"role": "user", "content": "Old turn u1_8b"},
    ]
    steer_8b: list[dict[str, object]] = [
        {"role": "system", "content": "System delta 8b"},
        {
            "role": "user",
            "content": "<system-reminder>\nCurrent sandbox mode: workspace-write\n</system-reminder>",
        },
        {"role": "user", "content": "Old turn u1_8b"},
        {"role": "user", "content": "Reminder-shifted steer u2_8b"},
    ]
    assert len(steer_8b) > len(init_8b)
    run_8b = _make_active_run(
        run_id="run_delta_case8b",
        boot_key="bk_delta_8b",
        conv_id="c_delta_8b",
        req_id="r_delta_8b",
        initial_messages=init_8b,
    )
    tv_8b = _m_ve_gemini_robin_payload._gemini_parse_transcript(steer_8b)
    q_8b, atts_8b = _m_ve_gemini_robin_payload._robin_extract_concurrent_steer_delta(
        steer_8b, tv_8b, run_8b
    )
    assert q_8b == "Reminder-shifted steer u2_8b"
    assert "Old turn u1_8b" not in q_8b
    assert not atts_8b

    # 8(c): job_notice + dynamic reminder & pure dynamic reminder in tool continuation are NOT treated as human steer
    init_8c: list[dict[str, object]] = [
        {"role": "user", "content": "Run background task"},
        {
            "role": "assistant",
            "content": "",
            "tool_calls": [
                {
                    "id": "tc_8c_1",
                    "type": "function",
                    "function": {"name": "bash", "arguments": "{}"},
                }
            ],
        },
        {
            "role": "tool",
            "tool_call_id": "tc_8c_1",
            "name": "bash",
            "content": "started ok",
        },
    ]
    steer_8c: list[dict[str, object]] = [
        *init_8c,
        {
            "role": "user",
            "content": (
                "Background job job_888 finished [status: completed]. "
                "Read its output with job_output.\n\n"
                "<system-reminder>[Step Budget Notice]\nWrap up soon.\n</system-reminder>"
            ),
        },
        {
            "role": "user",
            "content": "<system-reminder>[VE Subagent Progress]\nStill running.\n</system-reminder>",
        },
    ]
    assert _m_ve_gemini_robin_payload._robin_effective_human_user_indices(steer_8c) == [
        0
    ]
    run_8c = _make_active_run(
        run_id="run_delta_case8c",
        boot_key="bk_delta_8c",
        conv_id="c_delta_8c",
        req_id="r_delta_8c",
        initial_messages=init_8c,
    )
    tv_8c = _m_ve_gemini_robin_payload._gemini_parse_transcript(steer_8c)
    q_8c, atts_8c = _m_ve_gemini_robin_payload._robin_extract_concurrent_steer_delta(
        steer_8c, tv_8c, run_8c
    )
    assert q_8c == "" and not atts_8c

    # Clean up any session cache entries created by _SF46_CRED_ID
    with _m_ve_gemini_robin_state._ROBIN_SESSION_STATE_LOCK:
        for k, v in list(_m_ve_gemini_robin_state._ROBIN_SESSION_STATE_CACHE.items()):
            if _SF46_CRED_ID in k or (
                v is not None and v.principal_id == _SF46_CRED_ID
            ):
                _m_ve_gemini_robin_state._ROBIN_SESSION_STATE_CACHE.pop(k, None)


@selftest("gemini.robin", inline=True)
def test_robin_steer_delta_tool_injected_media_alignment() -> None:
    """Verify fallback alignment in _robin_extract_concurrent_steer_delta excludes tool_injected_media user messages."""
    src_msgs: list[dict[str, object]] = [
        {"role": "system", "content": "System A"},
        {"role": "system", "content": "System B"},
        {"role": "user", "content": "Initial prompt"},
        {
            "role": "assistant",
            "content": "",
            "tool_calls": [
                {
                    "id": "tc_read_img_1",
                    "type": "function",
                    "function": {
                        "name": "read_image",
                        "arguments": '{"path": "/w/workspace/test.png"}',
                    },
                }
            ],
        },
        {
            "role": "tool",
            "tool_call_id": "tc_read_img_1",
            "content": "Image loaded: /w/workspace/test.png",
        },
        {
            "role": "user",
            "content": [
                {
                    "type": "image_url",
                    "image_url": {"url": _SF46_PNG_DATA_URL},
                }
            ],
        },
    ]
    # Fallback alignment: len(cur_msgs) <= len(src_msgs) after system merge + new steer text
    cur_msgs: list[dict[str, object]] = [
        {"role": "system", "content": "System A + B"},
        {"role": "user", "content": "Initial prompt"},
        {
            "role": "assistant",
            "content": "",
            "tool_calls": [
                {
                    "id": "tc_read_img_1",
                    "type": "function",
                    "function": {
                        "name": "read_image",
                        "arguments": '{"path": "/w/workspace/test.png"}',
                    },
                }
            ],
        },
        {
            "role": "tool",
            "tool_call_id": "tc_read_img_1",
            "content": "Image loaded: /w/workspace/test.png",
        },
        {
            "role": "user",
            "content": [
                {
                    "type": "image_url",
                    "image_url": {"url": _SF46_PNG_DATA_URL},
                }
            ],
        },
        {"role": "user", "content": "New steer instruction after image"},
    ]
    assert len(cur_msgs) <= len(src_msgs)
    src_idx = _m_ve_gemini_robin_payload._robin_effective_human_user_indices(src_msgs)
    cur_idx = _m_ve_gemini_robin_payload._robin_effective_human_user_indices(cur_msgs)
    assert src_idx == [2]
    assert cur_idx == [1, 5]

    run_a5 = _m_ve_gemini_robin_projectors._RobinRunState(
        run_id="run_a5_01",
        session_key="sk_a5_01",
        client_session_id="sk_a5_01",
        principal_id=_SF46_CRED_ID,
        initial_messages=src_msgs,
    )
    tv_a5 = _m_ve_gemini_robin_payload._gemini_parse_transcript(cur_msgs)
    delta_q, delta_atts = (
        _m_ve_gemini_robin_payload._robin_extract_concurrent_steer_delta(
            cur_msgs, tv_a5, run_a5
        )
    )
    assert delta_q == "New steer instruction after image"
    assert not delta_atts


@selftest("gemini.robin", inline=True)
def test_robin_steer_transition_lease_and_external_commit_boundary() -> None:
    """BUG_REPRO: _SteerTransition/_SteerLease enforces IDLE->OPENING->COMMITTED, non-owner no-op, and irreversible external commit."""

    async def _run() -> None:
        run = _m_ve_gemini_robin_projectors._RobinRunState(
            run_id="run_lease_01",
            session_key="sk_lease_01",
            client_session_id="sid_lease_01",
            principal_id=_SF46_CRED_ID,
            conversation_id="c_lease_01",
            request_id="r_lease_01",
            response_id="rc_lease_01",
        )
        deferred_calls: list[str] = []

        async def _deferred_cb() -> None:
            deferred_calls.append("ran")

        assert run.steer_transition.state == "IDLE"
        assert run.steer_pending is False
        assert run.superseded_by_steer is False

        # Holder 1 acquires OPENING; Holder 2 fails to acquire and MUST be a strict no-op on __aexit__
        async with _m_ve_gemini_robin_projectors._SteerLease(run) as lease1:
            assert lease1.acquired is True
            assert run.steer_pending is True
            assert run.steer_transition.state == "OPENING"
            run.deferred_cleanup_callback = _deferred_cb

            async with _m_ve_gemini_robin_projectors._SteerLease(run) as lease2:
                assert lease2.acquired is False
            # Non-owner exit must NOT release OPENING or invoke deferred cleanup
            assert run.steer_pending is True
            assert run.steer_transition.state == "OPENING"
            assert deferred_calls == []

        # Holder 1 exits uncommitted -> resets IDLE and runs deferred cleanup once
        assert run.steer_pending is False
        assert run.steer_transition.state == "IDLE"
        assert deferred_calls == ["ran"]

        # External steer commit boundary through real GeminiHTTPClient.chat_stream:
        # Once _open_stream succeeds with GEMINI_BACKEND_ROBIN, superseded_run.superseded_by_steer
        # is immediately committed and stays True even if handover subsequently fails,
        # while opened_local is cleaned up by the outer BaseException guard.
        init_msgs_ext: list[dict[str, object]] = [
            {"role": "user", "content": "Open workspace."},
            {"role": "assistant", "content": "Ready."},
            {"role": "user", "content": "turn 1 external steer lease"},
        ]
        _, bk_ext, _ = _m_ve_gemini_common_store._dsh_conversation_keys(
            _SF46_CRED_ID, init_msgs_ext
        )
        sup_run = _m_ve_gemini_robin_projectors._RobinRunState(
            run_id="run_ext_sup_01",
            session_key=bk_ext,
            client_session_id=bk_ext,
            principal_id=_SF46_CRED_ID,
            boot_key=bk_ext,
            full_key="",
            conversation_id="c_ext_sup_01",
            request_id="r_ext_sup_01",
            response_id="rc_ext_sup_01",
            execution_state="RUNNING",
            initial_messages=init_msgs_ext,
        )
        sup_sess = _Sf46DummySession()
        sup_resp = _Sf46DummyResp()
        sup_dec = _m_ve_gemini_robin_stream_decoder._RobinStreamDecoder(
            completion_id="cmpl_ext_sup_01",
            created=0,
            model_id="gemini-3.1-pro",
        )
        sup_dec.conversation_id = "c_ext_sup_01"
        sup_dec.request_id = "r_ext_sup_01"
        sup_dec.response_id = "rc_ext_sup_01"
        sup_actor = _m_ve_gemini_robin_actor._RobinRunActor(
            session_id=bk_ext,
            session_key=bk_ext,
            boot_key=bk_ext,
            full_key="",
            http_session=cast(aiohttp.ClientSession, sup_sess),
            response=cast(aiohttp.ClientResponse, sup_resp),
            iterator=_Sf46GateIter(b"", gate=asyncio.Event()),
            decoder=sup_dec,
            run=sup_run,
            conversation_id="c_ext_sup_01",
            request_id="r_ext_sup_01",
            response_id="rc_ext_sup_01",
            credential_id=_SF46_CRED_ID,
            access_token="tok_selftest_steer",
            device_id=_SF46_DEVICE_ID,
        )
        _m_ve_gemini_robin_state._robin_register_active_run(sup_run)
        _m_ve_gemini_robin_state._robin_park_stream(bk_ext, sup_actor)

        opened_sess = _Sf46DummySession()
        opened_resp = _Sf46DummyResp()
        opened_stream = _RobinSteerFakeOpenedStream.build(
            frame=_sf46_build_completed_pq_frame(
                "c_ext_sup_01", "r_ext_new_01", "rc_ext_new_01", "ok"
            ),
            session=opened_sess,
            response=opened_resp,
        )

        spec = _m_ve_gemini_common_models.GeminiModelSpec.from_public_id(
            "gemini-3.1-pro"
        )
        assert spec is not None
        steer_msgs_ext: list[dict[str, object]] = [
            *init_msgs_ext,
            {"role": "user", "content": "steer turn 2"},
        ]
        bp_ext = _m_ve_gemini_robin_actor._gemini_base_payload(
            spec,
            {"model": spec.public_id, "stream": True},
            steer_msgs_ext,
            credential_id=_SF46_CRED_ID,
        )
        assert (
            bp_ext.get("_ve_request_kind")
            == _m_ve_gemini_common_models.TurnRequestKind.CONCURRENT_MID_TURN_STEER
        )
        fake_cred_ext = _m_ve_gemini_common_models.GeminiOAuthCredential(
            credential_id=_SF46_CRED_ID,
            access_token="tok_selftest_steer",
            refresh_token="rt_selftest",
            expiry=time.time() + 3600,
        )
        client = _RobinSteerFakeOpenClient(
            credentials=[fake_cred_ext],
            opened_stream=opened_stream,
            fail_commit_exc=RuntimeError("injected handover failure after open"),
        )
        raised_exc = False
        try:
            await client.chat_stream(spec, bp_ext, steer_msgs_ext)
        except RuntimeError as exc:
            if "injected handover failure after open" in str(exc):
                raised_exc = True
            else:
                raise
        finally:
            _m_ve_gemini_robin_state._robin_evict_specific_parked_actor(
                sup_actor, bk_ext
            )
            _m_ve_gemini_robin_state._robin_unregister_active_run(
                sup_run.run_id, record_ended=False
            )

        assert raised_exc is True
        # Irreversible commit boundary: once _open_stream returned ROBIN, superseded_by_steer MUST stay True
        assert sup_run.steer_transition.is_committed() is True
        assert sup_run.superseded_by_steer is True
        assert sup_run.steer_pending is False
        # Outer BaseException guard cleaned up opened_stream resources
        assert opened_resp.released is True
        assert opened_sess.closed is True

        # --- P1-2 (a) & (b): release_unowned_superseded_actor(preserve_if_live=True) ---
        # Two-phase TERMINAL+SUCCEEDED+TOOL_HANDOFF+NONE actor is live and MUST be re-parked
        # under its original session_id secondary key even when prep.session_key differs.
        orig_sid_a = "sid_p12_orig_live_01"
        other_sk_a = "sk_p12_different_prep_01"
        sup_run_a = _m_ve_gemini_robin_projectors._RobinRunState(
            run_id="run_p12_live_01",
            session_key=orig_sid_a,
            client_session_id=orig_sid_a,
            principal_id=_SF46_CRED_ID,
            boot_key=orig_sid_a,
            full_key="",
            execution_state="TERMINAL",
            outcome_state="SUCCEEDED",
            attachment_state="TOOL_HANDOFF",
            cancellation_state="NONE",
        )
        sup_sess_a = _Sf46DummySession()
        sup_resp_a = _Sf46DummyResp()
        sup_dec_a = _m_ve_gemini_robin_stream_decoder._RobinStreamDecoder(
            completion_id="cmpl_p12_a",
            created=0,
            model_id="gemini-3.1-pro",
            run=sup_run_a,
        )
        sup_actor_a = _m_ve_gemini_robin_actor._RobinRunActor(
            session_id=orig_sid_a,
            session_key=orig_sid_a,
            boot_key=orig_sid_a,
            full_key="",
            http_session=cast(aiohttp.ClientSession, sup_sess_a),
            response=cast(aiohttp.ClientResponse, sup_resp_a),
            iterator=_Sf46GateIter(b"", gate=asyncio.Event()),
            decoder=sup_dec_a,
            run=sup_run_a,
            credential_id=_SF46_CRED_ID,
            access_token="tok_p12",
            device_id=_SF46_DEVICE_ID,
        )
        empty_view = _m_ve_gemini_robin_payload._gemini_parse_transcript([])
        empty_plan = _m_ve_gemini_robin_actor.GeminiTurnPlan(
            request_kind=_m_ve_gemini_common_models.TurnRequestKind.CONCURRENT_MID_TURN_STEER,
            transcript=empty_view,
            session_id=other_sk_a,
            session_key=other_sk_a,
            boot_key=other_sk_a,
            full_key="",
            has_remote_parent=False,
            query_text="",
            prompt_context="",
            dsh_sandbox_mode="workspace-write",
            dsh_approval_policy="ask",
            connected_folders=[],
        )
        prep_a = _m_ve_gemini_robin_client._RobinTurnPrepContext(
            spec=spec,
            base_payload={},
            messages=[],
            request=None,
            session_id=other_sk_a,
            session_key=other_sk_a,
            boot_key=other_sk_a,
            full_key="",
            robin_tools=[],
            has_robin_tools=False,
            prompt_context="",
            dsh_sandbox_mode="workspace-write",
            dsh_approval_policy="ask",
            active_principal=_SF46_CRED_ID,
            transcript=empty_view,
            plan=empty_plan,
            req_kind=_m_ve_gemini_common_models.TurnRequestKind.CONCURRENT_MID_TURN_STEER,
            is_uncompact_req=False,
            is_title_req=False,
            is_compaction_req=False,
            is_auxiliary_req=False,
            actor=None,
            superseded_actor=sup_actor_a,
            superseded_run=sup_run_a,
            flush_cached_actor_only=False,
            tail_human_user_texts=[],
            tail_human_attachments=[],
            tail_notice_user_count=0,
            last_asst_hop_key="",
            last_asst_tc_ids=set(),
            tail_tool_ids=set(),
            tail_tool_outputs=[],
            tail_spliced_user_texts=[],
            usage_acct_key=_SF46_CRED_ID,
        )
        try:
            prep_a.release_unowned_superseded_actor(preserve_if_live=True)
            assert prep_a.superseded_actor is None
            assert sup_sess_a.closed is False
            assert sup_resp_a.released is False
            assert (
                _m_ve_gemini_robin_state._ROBIN_PARKED_STREAMS.get(orig_sid_a)
                is sup_actor_a
            )
            assert (
                _m_ve_gemini_robin_state._ROBIN_PARKED_STREAMS.get(other_sk_a) is None
            )
        finally:
            _m_ve_gemini_robin_state._robin_evict_specific_parked_actor(
                sup_actor_a, orig_sid_a
            )

        # --- P1-2 (c): finalize_steer_exit ordering and exception-safe finally ---
        # (c1) Normal path: steer_lease.release() runs strictly BEFORE release_unowned_superseded_actor()
        # so run_deferred_even_if_committed=lambda: prep.superseded_actor is None sees the live actor.
        order_log: list[str] = []
        run_c1 = _m_ve_gemini_robin_projectors._RobinRunState(
            run_id="run_p12_c1",
            session_key="sk_p12_c1",
            client_session_id="sid_p12_c1",
            principal_id=_SF46_CRED_ID,
            execution_state="RUNNING",
        )
        sup_sess_c1 = _Sf46DummySession()
        sup_resp_c1 = _Sf46DummyResp()
        sup_dec_c1 = _m_ve_gemini_robin_stream_decoder._RobinStreamDecoder(
            completion_id="cmpl_p12_c1",
            created=0,
            model_id="gemini-3.1-pro",
            run=run_c1,
        )
        sup_actor_c1 = _m_ve_gemini_robin_actor._RobinRunActor(
            session_id="sid_p12_c1",
            session_key="sk_p12_c1",
            boot_key="sk_p12_c1",
            full_key="",
            http_session=cast(aiohttp.ClientSession, sup_sess_c1),
            response=cast(aiohttp.ClientResponse, sup_resp_c1),
            iterator=_Sf46GateIter(b"", gate=asyncio.Event()),
            decoder=sup_dec_c1,
            run=run_c1,
            credential_id=_SF46_CRED_ID,
            access_token="tok_p12",
            device_id=_SF46_DEVICE_ID,
        )
        deferred_c1_ran = False

        async def _deferred_c1() -> None:
            nonlocal deferred_c1_ran
            deferred_c1_ran = True
            order_log.append("deferred_c1")

        run_c1.deferred_cleanup_callback = _deferred_c1
        prep_c1 = _m_ve_gemini_robin_client._RobinTurnPrepContext(
            spec=spec,
            base_payload={},
            messages=[],
            request=None,
            session_id="sid_p12_c1",
            session_key="sk_p12_c1",
            boot_key="sk_p12_c1",
            full_key="",
            robin_tools=[],
            has_robin_tools=False,
            prompt_context="",
            dsh_sandbox_mode="workspace-write",
            dsh_approval_policy="ask",
            active_principal=_SF46_CRED_ID,
            transcript=empty_view,
            plan=empty_plan,
            req_kind=_m_ve_gemini_common_models.TurnRequestKind.CONCURRENT_MID_TURN_STEER,
            is_uncompact_req=False,
            is_title_req=False,
            is_compaction_req=False,
            is_auxiliary_req=False,
            actor=None,
            superseded_actor=sup_actor_c1,
            superseded_run=run_c1,
            flush_cached_actor_only=False,
            tail_human_user_texts=[],
            tail_human_attachments=[],
            tail_notice_user_count=0,
            last_asst_hop_key="",
            last_asst_tc_ids=set(),
            tail_tool_ids=set(),
            tail_tool_outputs=[],
            tail_spliced_user_texts=[],
            usage_acct_key=_SF46_CRED_ID,
        )

        def _check_predicate_c1() -> bool:
            is_none_now = prep_c1.superseded_actor is None
            order_log.append(f"predicate:{is_none_now}")
            return is_none_now

        assert run_c1.steer_transition.try_acquire() is True
        lease_c1 = _m_ve_gemini_robin_projectors._SteerLease(
            run_c1,
            already_acquired=True,
            run_deferred_even_if_committed=_check_predicate_c1,
        )
        lease_c1.mark_committed()
        prep_c1.steer_lease = lease_c1
        await prep_c1.finalize_steer_exit(preserve_if_live=True)
        # Because steer_lease.release() ran BEFORE release_unowned_superseded_actor(),
        # predicate saw superseded_actor is not None -> False -> deferred skipped,
        # and then release_unowned_superseded_actor() destroyed the committed superseded actor.
        assert order_log == ["predicate:False"]
        assert deferred_c1_ran is False
        assert prep_c1.superseded_actor is None
        assert sup_resp_c1.released is True

        # (c2) Exception path: even if steer_lease.release() raises, finally MUST still
        # invoke release_unowned_superseded_actor(preserve_if_live=True) and re-park live actor.
        orig_sid_c2 = "sid_p12_c2_exc"
        run_c2 = _m_ve_gemini_robin_projectors._RobinRunState(
            run_id="run_p12_c2",
            session_key=orig_sid_c2,
            client_session_id=orig_sid_c2,
            principal_id=_SF46_CRED_ID,
            boot_key=orig_sid_c2,
            execution_state="RUNNING",
        )
        sup_sess_c2 = _Sf46DummySession()
        sup_resp_c2 = _Sf46DummyResp()
        sup_dec_c2 = _m_ve_gemini_robin_stream_decoder._RobinStreamDecoder(
            completion_id="cmpl_p12_c2",
            created=0,
            model_id="gemini-3.1-pro",
            run=run_c2,
        )
        sup_actor_c2 = _m_ve_gemini_robin_actor._RobinRunActor(
            session_id=orig_sid_c2,
            session_key=orig_sid_c2,
            boot_key=orig_sid_c2,
            full_key="",
            http_session=cast(aiohttp.ClientSession, sup_sess_c2),
            response=cast(aiohttp.ClientResponse, sup_resp_c2),
            iterator=_Sf46GateIter(b"", gate=asyncio.Event()),
            decoder=sup_dec_c2,
            run=run_c2,
            credential_id=_SF46_CRED_ID,
            access_token="tok_p12",
            device_id=_SF46_DEVICE_ID,
        )

        def _boom_predicate_c2() -> bool:
            raise RuntimeError("lease_release_boom_p12")

        assert run_c2.steer_transition.try_acquire() is True
        lease_c2 = _m_ve_gemini_robin_projectors._SteerLease(
            run_c2,
            already_acquired=True,
            run_deferred_even_if_committed=_boom_predicate_c2,
        )
        prep_c2 = _m_ve_gemini_robin_client._RobinTurnPrepContext(
            spec=spec,
            base_payload={},
            messages=[],
            request=None,
            session_id="sk_p12_c2_other",
            session_key="sk_p12_c2_other",
            boot_key="sk_p12_c2_other",
            full_key="",
            robin_tools=[],
            has_robin_tools=False,
            prompt_context="",
            dsh_sandbox_mode="workspace-write",
            dsh_approval_policy="ask",
            active_principal=_SF46_CRED_ID,
            transcript=empty_view,
            plan=empty_plan,
            req_kind=_m_ve_gemini_common_models.TurnRequestKind.CONCURRENT_MID_TURN_STEER,
            is_uncompact_req=False,
            is_title_req=False,
            is_compaction_req=False,
            is_auxiliary_req=False,
            actor=None,
            superseded_actor=sup_actor_c2,
            superseded_run=run_c2,
            flush_cached_actor_only=False,
            tail_human_user_texts=[],
            tail_human_attachments=[],
            tail_notice_user_count=0,
            last_asst_hop_key="",
            last_asst_tc_ids=set(),
            tail_tool_ids=set(),
            tail_tool_outputs=[],
            tail_spliced_user_texts=[],
            usage_acct_key=_SF46_CRED_ID,
            steer_lease=lease_c2,
        )
        got_c2_exc = False
        try:
            try:
                await prep_c2.finalize_steer_exit(preserve_if_live=True)
            except RuntimeError as exc_c2:
                if "lease_release_boom_p12" in str(exc_c2):
                    got_c2_exc = True
                else:
                    raise
            assert got_c2_exc is True
            assert prep_c2.superseded_actor is None
            assert sup_sess_c2.closed is False
            assert sup_resp_c2.released is False
            assert (
                _m_ve_gemini_robin_state._ROBIN_PARKED_STREAMS.get(orig_sid_c2)
                is sup_actor_c2
            )
        finally:
            _m_ve_gemini_robin_state._robin_evict_specific_parked_actor(
                sup_actor_c2, orig_sid_c2
            )

    asyncio.run(_run())

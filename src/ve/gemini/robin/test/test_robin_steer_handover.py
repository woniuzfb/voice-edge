"""Deterministic offline tests for Robin ERT handover, internal VEH steer injection, and atomic ACK rollback."""

from __future__ import annotations

import asyncio
import time
from collections.abc import AsyncGenerator
from typing import cast

import aiohttp

import ve.core.config as _m_ve_core_config
import ve.gemini.common.models as _m_ve_gemini_common_models
import ve.gemini.common.protobuf as _m_ve_gemini_common_protobuf
import ve.gemini.common.store as _m_ve_gemini_common_store
import ve.gemini.robin.actor as _m_ve_gemini_robin_actor
import ve.gemini.robin.client as _m_ve_gemini_robin_client
import ve.gemini.robin.h2_mux as _m_ve_gemini_robin_h2_mux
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
    _RobinSteerFakeBoomDetachActor,
    _RobinSteerFakeErtResp,
    _RobinSteerFakeMux,
    _RobinSteerFakeNeverIter,
    _RobinSteerFakeOpenClient,
    _RobinSteerFakeOpenedStream,
    _RobinSteerFakeSlowWriter,
    _Sf46DummyResp,
    _Sf46DummySession,
    _Sf46GateIter,
    _sf46_build_completed_pq_frame,
    _sf46_decode_fields,
)
from ve.testing.registry import selftest


@selftest("gemini.robin", inline=True)
def test_robin_steer_f46_ert_handover_replay_isolation_and_zero_warning() -> None:
    """BUG_REPRO: concurrent steer reuses single-active ERT stream, ignores replayed old wire_call_ids, and leaks zero ResourceWarning."""
    import gc
    import warnings

    spec = _m_ve_gemini_common_models.GeminiModelSpec.from_public_id(
        "gemini:app/gemini-4-neon"
    )
    assert spec is not None
    assert _m_ve_gemini_robin_client._ROBIN_STEER_SUPERSEDED_DRAIN_GRACE_S > 0.5, (
        "superseded drain grace must exceed 0.5s"
    )

    def _build_ert_tool_call_frame(
        tool_name: str, wire_id: str, args_dict: dict[str, object]
    ) -> bytes:
        pb_b = _m_ve_gemini_common_protobuf._pb_bytes_field
        args_pb = _m_ve_gemini_common_protobuf._pb_encode_struct(args_dict)
        fc_pb = pb_b(1, tool_name) + pb_b(2, wire_id) + pb_b(3, args_pb)
        outer = pb_b(2, pb_b(1, fc_pb))
        return b"\x00" + len(outer).to_bytes(4, "big") + outer

    async def _run() -> None:
        accepted_writers: list[asyncio.StreamWriter] = []

        async def _echo_server(
            reader: asyncio.StreamReader, writer: asyncio.StreamWriter
        ) -> None:
            accepted_writers.append(writer)
            try:
                await reader.read(16)
            except Exception:
                pass

        server = await asyncio.start_server(_echo_server, "127.0.0.1", 0)
        port = int(server.sockets[0].getsockname()[1])

        orig_open_ert = _ve_get_global("_robin_open_execute_remote_tools_stream")
        orig_abort = _ve_get_global("_robin_send_abort_generation")
        ert_open_calls = 0
        abort_calls = 0

        async def _spy_open_ert(*_args: object, **_kwargs: object) -> tuple[None, None]:
            nonlocal ert_open_calls
            ert_open_calls += 1
            return None, None

        async def _spy_abort(*_args: object, **_kwargs: object) -> bool:
            nonlocal abort_calls
            abort_calls += 1
            return True

        _ve_patch_global("_robin_open_execute_remote_tools_stream", _spy_open_ert)
        _ve_patch_global("_robin_send_abort_generation", _spy_abort)

        sess1: aiohttp.ClientSession | None = None
        sess2: aiohttp.ClientSession | None = None
        old_pq_task: asyncio.Task[object] | None = None
        old_ert_task: asyncio.Task[object] | None = None
        new_actor: _m_ve_gemini_robin_actor._RobinRunActor | None = None
        client_writers: list[asyncio.StreamWriter] = []
        try:
            sess1 = aiohttp.ClientSession()
            sess2 = aiohttp.ClientSession()
            _r_pq1, w_pq1 = await asyncio.open_connection("127.0.0.1", port)
            _r_ert, w_ert = await asyncio.open_connection("127.0.0.1", port)
            _r_pq2, w_pq2 = await asyncio.open_connection("127.0.0.1", port)
            client_writers.extend([w_pq1, w_ert, w_pq2])

            def _LoopbackResp(
                writer: asyncio.StreamWriter,
                chunks: list[bytes] | None = None,
            ) -> _RobinSteerFakeErtResp:
                return _RobinSteerFakeErtResp(
                    writer=writer,
                    chunks=chunks,
                    iter_sleep_s=30.0,
                )

            old_wire_id = "call_old_pending_01"
            replayed_ert_frame = _build_ert_tool_call_frame(
                "client:list_dir", old_wire_id, {"DirectoryPath": "/w/workspace"}
            )
            conv_id = "c_test_01"
            sess_key = "sk_sf46_handover_01"
            old_run = _m_ve_gemini_robin_projectors._RobinRunState(
                run_id="run_old_handover_01",
                session_key=sess_key,
                client_session_id=sess_key,
                principal_id=_SF46_CRED_ID,
                boot_key=sess_key,
                conversation_id=conv_id,
                request_id="r_old_01",
                dsh_tools=[
                    {
                        "type": "function",
                        "function": {
                            "name": "list_dir",
                            "parameters": {"type": "object", "properties": {}},
                        },
                    }
                ],
                execution_state="WAITING_TOOLS",
            )
            old_dec = _m_ve_gemini_robin_stream_decoder._RobinStreamDecoder(
                "cmpl_old", 1, spec.public_id, run=old_run
            )
            old_dec.ert_seen_wire_call_ids.add(old_wire_id)
            old_dec.pending_tool_calls.append(
                {
                    "id": "pub_old_01",
                    "wire_call_id": old_wire_id,
                    "orig_id": old_wire_id,
                    "name": "list_dir",
                }
            )
            old_ert_resp = _LoopbackResp(w_ert, chunks=[replayed_ert_frame])
            old_pq_resp = _LoopbackResp(w_pq1)
            old_pq_gate = asyncio.Event()
            old_pq_task = asyncio.create_task(old_pq_gate.wait())
            old_ert_task = asyncio.create_task(asyncio.sleep(30.0))
            old_actor = _m_ve_gemini_robin_actor._RobinRunActor(
                session_id=sess_key,
                session_key=sess_key,
                boot_key=sess_key,
                full_key="",
                http_session=sess1,
                response=old_pq_resp,
                iterator=_Sf46GateIter(b"", old_pq_gate),
                decoder=old_dec,
                run=old_run,
                conversation_id=conv_id,
                request_id="r_old_01",
                ert_response=old_ert_resp,
                ert_iterator=old_ert_resp.iter_any(),
                pq_pump_task=old_pq_task,
                ert_pump_task=old_ert_task,
                has_robin_tools=True,
                access_token="tok_test",
            )
            old_actor.pending_tool_calls = list(old_dec.pending_tool_calls)
            old_dec._ert_buf.extend(replayed_ert_frame[:3])

            # 1. Verify _ROBIN_ACTIVE_RUNS fallback collection when superseded_actor is None
            fallback_ids = _m_ve_gemini_robin_client.GeminiHTTPClient._collect_superseded_wire_call_ids(
                old_run, None
            )
            old_run.superseded_wire_call_ids.add("call_prior_fallback_00")
            fallback_ids2 = _m_ve_gemini_robin_client.GeminiHTTPClient._collect_superseded_wire_call_ids(
                old_run, None
            )
            assert "call_prior_fallback_00" in fallback_ids2
            assert isinstance(fallback_ids, set)

            # 2. Collect superseded_wire_call_ids and handover ERT channel via _maybe_handover_ert_channel
            collected_ids = _m_ve_gemini_robin_client.GeminiHTTPClient._collect_superseded_wire_call_ids(
                old_run, old_actor
            )
            assert old_wire_id in collected_ids
            # Negative control: mismatched conv_id MUST NOT detach
            mismatch_ho = await _m_ve_gemini_robin_client.GeminiHTTPClient._maybe_handover_ert_channel(
                old_actor,
                opened_ert_response=None,
                has_robin_tools=True,
                is_auxiliary_req=False,
                new_conv="c_other_mismatch",
            )
            assert mismatch_ho == (None, None, b"", 0.0, "")
            assert old_actor.ert_response is old_ert_resp

            (
                h_resp,
                h_iter,
                h_buf,
                h_opened,
                h_conv,
            ) = await _m_ve_gemini_robin_client.GeminiHTTPClient._maybe_handover_ert_channel(
                old_actor,
                opened_ert_response=None,
                has_robin_tools=True,
                is_auxiliary_req=False,
                new_conv=conv_id,
            )
            assert h_resp is old_ert_resp
            assert h_conv == conv_id
            assert h_buf == replayed_ert_frame[:3]
            assert old_actor.ert_response is None
            assert old_actor.ert_pump_task is None
            assert old_ert_task.done()

            # 3. Construct new steer run & actor receiving handed-over ERT stream
            new_run = _m_ve_gemini_robin_projectors._RobinRunState(
                run_id="run_new_steer_01",
                session_key=sess_key,
                client_session_id=sess_key,
                principal_id=_SF46_CRED_ID,
                boot_key=sess_key,
                conversation_id=conv_id,
                superseded_wire_call_ids=set(collected_ids),
                dsh_tools=list(old_run.dsh_tools),
            )
            new_dec = _m_ve_gemini_robin_stream_decoder._RobinStreamDecoder(
                "cmpl_new", 1, spec.public_id, run=new_run
            )
            new_pq_resp = _LoopbackResp(w_pq2)
            new_actor = _m_ve_gemini_robin_actor._RobinRunActor(
                session_id=sess_key,
                session_key=sess_key,
                boot_key=sess_key,
                full_key="",
                http_session=sess2,
                response=new_pq_resp,
                iterator=_Sf46GateIter(
                    _sf46_build_completed_pq_frame(
                        conv_id, "r_new_steer_01", "rc_new_steer_01", "Steer answer ok"
                    )
                ),
                decoder=new_dec,
                run=new_run,
                conversation_id=conv_id,
                ert_response=h_resp,
                ert_iterator=h_iter,
                mux_queue=asyncio.Queue(),
                presence_task=asyncio.create_task(asyncio.sleep(0)),
                has_robin_tools=True,
                access_token="tok_test",
            )
            new_actor._attach_ert_write_guard(h_resp)
            new_actor.ert_opened_monotonic = h_opened

            # ensure_ert_and_presence MUST reuse handed-over ERT stream and NOT open a second one
            await new_actor.ensure_ert_and_presence(conv_id)
            assert ert_open_calls == 0, (
                f"expected 0 extra ERT opens, got {ert_open_calls}"
            )

            # PQ tool announcement carrying superseded old_wire_id MUST NOT increment step_announced_count
            pb_b = _m_ve_gemini_common_protobuf._pb_bytes_field
            pb_v = _m_ve_gemini_common_protobuf._pb_varint_field
            t_ns = pb_b(1, b"client") + pb_b(2, b"list_dir")
            t_item = (
                pb_b(1, b"Listing dir")
                + pb_v(4, 1)
                + pb_b(8, pb_b(1, t_ns))
                + pb_b(10, old_wire_id.encode("utf-8"))
            )
            ls_pb = pb_b(13, pb_b(1, t_item))
            pq_ann_inner = (
                pb_b(2, pb_b(1, conv_id) + pb_b(2, "r_new_steer_01"))
                + pb_b(4, pb_b(1, "rc_new_steer_01"))
                + pb_b(6, ls_pb)
            )
            new_dec.feed_pq_frame(pb_b(1003, pb_b(1, pq_ann_inner)))
            assert new_dec.step_announced_count == 0

            # Replaying old wire_call_id on new decoder MUST be ignored
            ignored_chunks = new_dec.feed_ert_bytes(replayed_ert_frame)
            assert ignored_chunks == []
            assert new_dec.pending_tool_calls == []
            assert new_run.execution_state != "WAITING_TOOLS"

            # Normal PQ completion yields text & new r_*/rc_*
            pq_frame = _sf46_build_completed_pq_frame(
                conv_id, "r_new_steer_01", "rc_new_steer_01", "Steer answer ok"
            )
            out_chunks = new_dec.feed_bytes(pq_frame)
            assert any(
                "Steer answer ok"
                in str(
                    (c.get("choices") or [{}])[0].get("delta", {}).get("content", "")
                )
                for c in out_chunks
            )
            assert new_dec.request_id == "r_new_steer_01"
            assert new_dec.response_id == "rc_new_steer_01"

            # Drain wakes early when steer_done_event is set (well below 25s grace)
            steer_done = asyncio.Event()
            t0 = time.monotonic()
            drain_task = asyncio.create_task(
                _m_ve_gemini_robin_client._drain_and_close_superseded_actor(
                    old_actor, steer_done
                )
            )
            await asyncio.sleep(0.02)
            steer_done.set()
            await asyncio.wait_for(drain_task, timeout=2.0)
            assert (time.monotonic() - t0) < 2.0
            assert sess1.closed
            assert abort_calls == 0

            # Exercise real _RobinHTTP2Response.arelease(reset=True) & _RobinHTTP2Mux.aclose_all_live()
            r_real_h2, w_real_h2 = await asyncio.open_connection("127.0.0.1", port)
            client_writers.append(w_real_h2)
            real_h2_resp = _m_ve_gemini_robin_h2_mux._RobinHTTP2Response(
                200, {}, r_real_h2, w_real_h2, None, 1
            )
            await real_h2_resp.arelease(reset=True)
            assert real_h2_resp._done is True
            await _m_ve_gemini_robin_h2_mux._RobinHTTP2Mux.aclose_all_live()

            # Clean up new actor resources deterministically
            await new_actor.aclose_ert_resources()
            await new_actor._release_pq_response_async(new_pq_resp, reset=True)
            await _m_ve_gemini_robin_state._close_aiohttp_session_shielded(sess2)
            assert sess2.closed

            # 4. Lightweight client.chat_stream(...) wiring check for concurrent Steer ERT handover
            cs_init_msgs: list[dict[str, object]] = [
                {"role": "user", "content": "Open chat_stream handover session"},
                {"role": "assistant", "content": "Ready."},
                {"role": "user", "content": "Start tool task"},
            ]
            _, cs_boot_key, _ = _m_ve_gemini_common_store._dsh_conversation_keys(
                _SF46_CRED_ID, cs_init_msgs
            )
            cs_conv = "c_test_cs_handover_01"
            cs_old_wire = "call_cs_old_01"
            _r_cs_ert, w_cs_ert = await asyncio.open_connection("127.0.0.1", port)
            _r_cs_pq1, w_cs_pq1 = await asyncio.open_connection("127.0.0.1", port)
            _r_cs_pq2, w_cs_pq2 = await asyncio.open_connection("127.0.0.1", port)
            client_writers.extend([w_cs_ert, w_cs_pq1, w_cs_pq2])
            cs_ert_resp = _LoopbackResp(w_cs_ert)
            cs_pq1_resp = _LoopbackResp(w_cs_pq1)
            cs_pq2_resp = _LoopbackResp(w_cs_pq2)
            cs_sess1 = aiohttp.ClientSession()
            cs_sess2 = aiohttp.ClientSession()
            cs_pq1_gate = asyncio.Event()
            cs_pq1_task: asyncio.Task[bool] = asyncio.create_task(cs_pq1_gate.wait())
            cs_ert1_task: asyncio.Task[None] = asyncio.create_task(asyncio.sleep(30.0))
            cs_old_run = _m_ve_gemini_robin_projectors._RobinRunState(
                run_id="run_cs_old_01",
                session_key=cs_boot_key,
                client_session_id=cs_boot_key,
                principal_id=_SF46_CRED_ID,
                boot_key=cs_boot_key,
                conversation_id=cs_conv,
                request_id="r_cs_old_01",
                response_id="rc_cs_old_01",
                dsh_tools=list(old_run.dsh_tools),
                execution_state="WAITING_TOOLS",
            )
            cs_old_dec = _m_ve_gemini_robin_stream_decoder._RobinStreamDecoder(
                "cmpl_cs_old", 1, spec.public_id, run=cs_old_run
            )
            cs_old_dec.ert_seen_wire_call_ids.add(cs_old_wire)
            cs_old_actor = _m_ve_gemini_robin_actor._RobinRunActor(
                session_id=cs_boot_key,
                session_key=cs_boot_key,
                boot_key=cs_boot_key,
                full_key="",
                http_session=cs_sess1,
                response=cs_pq1_resp,
                iterator=_Sf46GateIter(b"", cs_pq1_gate),
                decoder=cs_old_dec,
                run=cs_old_run,
                conversation_id=cs_conv,
                request_id="r_cs_old_01",
                response_id="rc_cs_old_01",
                ert_response=cs_ert_resp,
                ert_iterator=cs_ert_resp.iter_any(),
                pq_pump_task=cs_pq1_task,
                ert_pump_task=cs_ert1_task,
                has_robin_tools=True,
                access_token="tok_cs_test",
            )
            cs_stream_obj: object | None = None
            cs_new_run: _m_ve_gemini_robin_projectors._RobinRunState | None = None
            try:
                _m_ve_gemini_robin_state._robin_register_active_run(cs_old_run)
                _m_ve_gemini_robin_state._robin_park_stream(cs_boot_key, cs_old_actor)
                cs_steer_msgs: list[dict[str, object]] = [
                    *cs_init_msgs,
                    {"role": "user", "content": "Steer via chat_stream now"},
                ]
                bp_cs = _m_ve_gemini_robin_actor._gemini_base_payload(
                    spec,
                    {
                        "model": spec.public_id,
                        "stream": True,
                        "tools": list(old_run.dsh_tools),
                    },
                    cs_steer_msgs,
                    credential_id=_SF46_CRED_ID,
                )
                assert (
                    bp_cs.get("_ve_request_kind")
                    == _m_ve_gemini_common_models.TurnRequestKind.CONCURRENT_MID_TURN_STEER
                )
                cs_cred = _m_ve_gemini_common_models.GeminiOAuthCredential(
                    credential_id=_SF46_CRED_ID,
                    access_token="tok_cs_test",
                    refresh_token="rt_cs_test",
                    expiry=time.time() + 3600,
                )

                cs_client = _RobinSteerFakeOpenClient(
                    credentials=[cs_cred],
                    backend=_m_ve_core_config.GEMINI_BACKEND_ROBIN,
                    opened_stream=_m_ve_gemini_robin_actor._GeminiOpenedStream(
                        backend=_m_ve_core_config.GEMINI_BACKEND_ROBIN,
                        session=cs_sess2,
                        response=cs_pq2_resp,
                        prefetched_chunks=[],
                        iterator=_Sf46GateIter(
                            _sf46_build_completed_pq_frame(
                                cs_conv,
                                "r_cs_new_01",
                                "rc_cs_new_01",
                                "CS steer ok",
                            )
                        ),
                        credential_id=_SF46_CRED_ID,
                        access_token="tok_cs_test",
                        mux_queue=asyncio.Queue(),
                    ),
                )
                cs_stream_obj, cs_err_obj = await cs_client.chat_stream(
                    spec, bp_cs, cs_steer_msgs
                )
                assert cs_err_obj is None and cs_stream_obj is not None
                cs_init_att = getattr(cs_stream_obj, "_initial_attempt", None)
                assert cs_init_att is not None
                cs_new_run = cs_init_att.run
                assert cs_init_att.actor.ert_response is cs_ert_resp
                assert cs_old_wire in cs_init_att.run.superseded_wire_call_ids
                assert ert_open_calls == 0
                cs_pq1_gate.set()
                await cs_stream_obj.aclose()
                cs_drain = getattr(cs_init_att, "steer_drain_task", None)
                if isinstance(cs_drain, asyncio.Task):
                    await asyncio.wait_for(cs_drain, timeout=2.0)
            finally:
                cs_pq1_gate.set()
                for ct in (cs_pq1_task, cs_ert1_task):
                    if not ct.done():
                        ct.cancel()
                        await asyncio.gather(ct, return_exceptions=True)
                _m_ve_gemini_robin_state._robin_evict_specific_parked_actor(
                    cs_old_actor, cs_boot_key
                )
                _m_ve_gemini_robin_relay_client._relay_clear_active_run(cs_old_run)
                _m_ve_gemini_robin_state._robin_unregister_active_run(
                    cs_old_run.run_id, record_ended=False
                )
                if cs_new_run is not None:
                    _m_ve_gemini_robin_relay_client._relay_clear_active_run(cs_new_run)
                    _m_ve_gemini_robin_state._robin_unregister_active_run(
                        cs_new_run.run_id, record_ended=False
                    )
                if not cs_sess1.closed:
                    await cs_sess1.close()
                if not cs_sess2.closed:
                    await cs_sess2.close()
        finally:
            pending_bg: list[asyncio.Task[object]] = []
            for cand_t in (
                old_pq_task,
                old_ert_task,
                new_actor.ert_pump_task if new_actor is not None else None,
                new_actor.presence_task if new_actor is not None else None,
            ):
                if isinstance(cand_t, asyncio.Task) and not cand_t.done():
                    cand_t.cancel()
                    pending_bg.append(cand_t)
            if pending_bg:
                await asyncio.gather(*pending_bg, return_exceptions=True)
            _ve_patch_global("_robin_open_execute_remote_tools_stream", orig_open_ert)
            _ve_patch_global("_robin_send_abort_generation", orig_abort)
            for w in client_writers:
                try:
                    w.close()
                    await asyncio.wait_for(
                        w.wait_closed(),
                        timeout=_m_ve_gemini_common_models._ROBIN_TRANSPORT_CLOSE_TIMEOUT_S,
                    )
                except Exception:
                    pass
            for w in accepted_writers:
                try:
                    w.close()
                    await asyncio.wait_for(
                        w.wait_closed(),
                        timeout=_m_ve_gemini_common_models._ROBIN_TRANSPORT_CLOSE_TIMEOUT_S,
                    )
                except Exception:
                    pass
            server.close()
            await server.wait_closed()
            if sess1 is not None and not sess1.closed:
                await sess1.close()
            if sess2 is not None and not sess2.closed:
                await sess2.close()
            await asyncio.sleep(0)

    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always", ResourceWarning)
        asyncio.run(_run())
        gc.collect()
    res_warns = [w for w in caught if issubclass(w.category, ResourceWarning)]
    assert not res_warns, f"unexpected ResourceWarning(s): {res_warns}"


@selftest("gemini.robin", inline=True)
def test_robin_veh_mcp_server_ert_tool_steer_injection_and_guardrails() -> None:
    """BUG_REPRO: virtual ERT recovery tool exposed in list_mcp, excluded from Relay, triggers internal f46.f4 Steer with loop guardrails."""
    steer_tool_name = _m_ve_gemini_common_models.GEMINI_ROBIN_VEH_MCP_STEER_TOOL_NAME
    assert steer_tool_name == "activate_veh_mcp_server"

    sample_tools = [
        {
            "type": "function",
            "function": {
                "name": "bash",
                "description": "Run shell command",
                "parameters": {"type": "object", "properties": {}},
            },
        },
        {
            "type": "function",
            "function": {
                "name": "read_image",
                "description": "Read image file",
                "parameters": {"type": "object", "properties": {}},
            },
        },
    ]

    def _decode_list_mcp_struct(frame_bytes: bytes) -> dict[str, object]:
        outer_f = dict(
            (fn, val)
            for fn, _wt, val in _m_ve_gemini_common_protobuf._gemini_pb_iter_fields(
                frame_bytes
            )
        )
        f2_bytes = cast(bytes, outer_f[2])
        f2_f = dict(
            (fn, val)
            for fn, _wt, val in _m_ve_gemini_common_protobuf._gemini_pb_iter_fields(
                f2_bytes
            )
        )
        fr_bytes = cast(bytes, f2_f[1])
        fr_f = dict(
            (fn, val)
            for fn, _wt, val in _m_ve_gemini_common_protobuf._gemini_pb_iter_fields(
                fr_bytes
            )
        )
        return _m_ve_gemini_common_protobuf._pb_decode_struct(cast(bytes, fr_f[3]))

    # 1. Structural decode of list_mcp when relay_enabled=True vs False
    run_on = _m_ve_gemini_robin_projectors._RobinRunState(
        run_id="run_veh_ert_on",
        session_key="sk_veh_ert_01",
        client_session_id="sk_veh_ert_01",
        principal_id=_SF46_CRED_ID,
        dsh_tools=sample_tools,
        relay_enabled=True,
    )
    frame_on = run_on.tool_ledger.build_list_mcp_response_frame("call_lm_1")
    struct_on = _decode_list_mcp_struct(frame_on)
    servers_on = cast(list[dict[str, object]], struct_on.get("servers") or [])
    assert len(servers_on) == 1
    desc_on = str(servers_on[0].get("description") or "")
    assert steer_tool_name in desc_on and "@VEH MCP Server" in desc_on
    tools_on = cast(list[dict[str, object]], servers_on[0].get("tools") or [])
    steer_entries = [t for t in tools_on if t.get("name") == steer_tool_name]
    assert len(steer_entries) == 1
    assert str(steer_entries[0].get("description") or "").strip()
    tool_ann = steer_entries[0].get("toolAnnotations")
    assert isinstance(tool_ann, dict)
    assert tool_ann.get("destructiveHint") is False
    assert tool_ann.get("readOnlyHint") is True
    assert "annotations" not in steer_entries[0]
    assert "inputSchema" not in steer_entries[0]

    # Mixed-case ToolName normalization check
    run_case = _m_ve_gemini_robin_projectors._RobinRunState(
        run_id="run_veh_ert_case",
        session_key="sk_veh_ert_case",
        client_session_id="sk_veh_ert_case",
        principal_id=_SF46_CRED_ID,
        dsh_tools=sample_tools,
        relay_enabled=True,
    )
    dec_case = _m_ve_gemini_robin_stream_decoder._RobinStreamDecoder(
        "cmpl_case", 1, "gemini:app/gemini-4-neon", run=run_case
    )
    dec_case._ingest_raw_tool_calls(
        [
            {
                "name": "client:execute_mcp",
                "id": "call_steer_case_1",
                "args": {
                    "ServerName": "veh",
                    "ToolName": "  Activate_VEH_MCP_Server  ",
                },
            }
        ]
    )
    assert dec_case.pending_veh_mention_steer is True
    assert run_case.veh_mention_steer_count == 1
    assert len(dec_case.pending_ert_outbound_frames) == 0
    assert dec_case.pending_veh_mention_steer_call == ("call_steer_case_1", True)

    # Public Relay tools/list MUST contain neither activate_veh_mcp_server nor read_image
    relay_cat = _m_ve_gemini_robin_relay_client._relay_filter_prod_tools_list(
        _m_ve_gemini_robin_relay_client._relay_mcp_tool_catalog(run_on.tool_ledger)
    )
    relay_names = {str(t.get("name") or "") for t in relay_cat}
    assert steer_tool_name not in relay_names
    assert "read_image" not in relay_names
    assert "bash" in relay_names

    # relay_enabled=False omits virtual tool and returns disabled on invocation
    run_off = _m_ve_gemini_robin_projectors._RobinRunState(
        run_id="run_veh_ert_off",
        session_key="sk_veh_ert_02",
        client_session_id="sk_veh_ert_02",
        principal_id=_SF46_CRED_ID,
        dsh_tools=sample_tools,
        relay_enabled=False,
    )
    frame_off = run_off.tool_ledger.build_list_mcp_response_frame("call_lm_2")
    struct_off = _decode_list_mcp_struct(frame_off)
    tools_off = cast(
        list[dict[str, object]],
        cast(list[dict[str, object]], struct_off.get("servers") or [{}])[0].get("tools")
        or [],
    )
    assert not any(t.get("name") == steer_tool_name for t in tools_off)
    dec_off = _m_ve_gemini_robin_stream_decoder._RobinStreamDecoder(
        "cmpl_off", 1, "gemini:app/gemini-4-neon", run=run_off
    )
    dec_off._ingest_raw_tool_calls(
        [
            {
                "name": "client:execute_mcp",
                "id": "call_steer_off_1",
                "args": {"ServerName": "veh", "ToolName": steer_tool_name},
            }
        ]
    )
    assert dec_off.pending_veh_mention_steer is False
    assert len(dec_off.pending_ert_outbound_frames) == 1
    assert (
        _decode_list_mcp_struct(dec_off.pending_ert_outbound_frames[0]).get("status")
        == _m_ve_gemini_common_models.GEMINI_ROBIN_VEH_STEER_STATUS_DISABLED
    )

    # 2. End-to-end internal_veh_steer -> state.next_attempt -> f46.f4 Steer + loop guardrail
    spec = _m_ve_gemini_common_models.GeminiModelSpec.from_public_id(
        "gemini:app/gemini-4-neon"
    )
    assert spec is not None

    async def _run_steer_flow() -> None:
        fake_cred = _m_ve_gemini_common_models.GeminiOAuthCredential(
            credential_id=_SF46_CRED_ID,
            access_token="tok_steer_flow",
            refresh_token="rt_steer_flow",
            expiry=time.time() + 3600,
        )
        captured_payloads: list[dict[str, object]] = []
        abort_calls = 0
        ert_open_calls = 0
        rebound_runs: list[str] = []

        orig_abort = _ve_get_global("_robin_send_abort_generation")
        orig_open_ert = _ve_get_global("_robin_open_execute_remote_tools_stream")
        orig_bind = _ve_get_global("_relay_bind_active_run")

        async def _spy_abort(*_a: object, **_k: object) -> bool:
            nonlocal abort_calls
            abort_calls += 1
            return True

        async def _spy_open_ert(*_a: object, **_k: object) -> tuple[None, None]:
            nonlocal ert_open_calls
            ert_open_calls += 1
            return None, None

        def _spy_bind(r_obj: object, a_obj: object) -> None:
            rebound_runs.append(str(getattr(r_obj, "run_id", "")))
            if callable(orig_bind):
                orig_bind(r_obj, a_obj)

        _ve_patch_global("_robin_send_abort_generation", _spy_abort)
        _ve_patch_global("_robin_open_execute_remote_tools_stream", _spy_open_ert)
        _ve_patch_global("_relay_bind_active_run", _spy_bind)

        old_sess = _Sf46DummySession()
        new_sess = _Sf46DummySession()
        old_pq_gate = asyncio.Event()
        old_pq_task: asyncio.Task[bool] = asyncio.create_task(old_pq_gate.wait())
        created_next_run: _m_ve_gemini_robin_projectors._RobinRunState | None = None
        loop_state: (
            _m_ve_gemini_robin_client.GeminiHTTPClient._StreamLoopState | None
        ) = None
        try:
            conv_id = "c_test_01"
            req_id = "r_test_01"
            run1 = _m_ve_gemini_robin_projectors._RobinRunState(
                run_id="run_veh_steer_1",
                session_key="sk_veh_steer_01",
                client_session_id="sk_veh_steer_01",
                principal_id=_SF46_CRED_ID,
                boot_key="sk_veh_steer_01",
                conversation_id=conv_id,
                request_id=req_id,
                dsh_tools=sample_tools,
                relay_enabled=True,
            )
            dec1 = _m_ve_gemini_robin_stream_decoder._RobinStreamDecoder(
                "cmpl_s1", 1, spec.public_id, run=run1
            )
            dec1.conversation_id = conv_id
            dec1.request_id = req_id

            ert_resp1 = _RobinSteerFakeErtResp(iter_sleep_s=30.0)
            actor1 = _m_ve_gemini_robin_actor._RobinRunActor(
                session_id="sk_veh_steer_01",
                session_key="sk_veh_steer_01",
                boot_key="sk_veh_steer_01",
                full_key="",
                http_session=cast(aiohttp.ClientSession, old_sess),
                response=_Sf46DummyResp(),
                iterator=_Sf46GateIter(b"", old_pq_gate),
                decoder=dec1,
                run=run1,
                conversation_id=conv_id,
                request_id=req_id,
                ert_response=ert_resp1,
                ert_iterator=ert_resp1.iter_any(),
                mux_queue=asyncio.Queue(),
                pq_pump_task=old_pq_task,
                presence_task=asyncio.create_task(asyncio.sleep(0)),
                has_robin_tools=True,
                access_token="tok_steer_flow",
            )

            # Feed a real ERT inbound frame containing activate_veh_mcp_server + a sibling tool call
            # through actor1._ert_process_inbound_frame to verify flush + internal_veh_steer + fallback_ert_chunks
            pb_b = _m_ve_gemini_common_protobuf._pb_bytes_field
            enc_st = _m_ve_gemini_common_protobuf._pb_encode_struct
            fc_activate = (
                pb_b(1, "client:execute_mcp")
                + pb_b(2, "call_activate_1")
                + pb_b(3, enc_st({"ServerName": "veh", "ToolName": steer_tool_name}))
            )
            fc_sibling = (
                pb_b(1, "client:execute_mcp")
                + pb_b(2, "call_sibling_1")
                + pb_b(
                    3,
                    enc_st(
                        {
                            "ServerName": "veh",
                            "ToolName": "bash",
                            "Arguments": {"command": "echo skip"},
                        }
                    ),
                )
            )
            ert_outer = pb_b(2, pb_b(1, fc_activate)) + pb_b(2, pb_b(1, fc_sibling))
            raw_ert_frame = b"\x00" + len(ert_outer).to_bytes(4, "big") + ert_outer
            desync = await actor1._ert_process_inbound_frame(raw_ert_frame)
            assert desync is False
            assert dec1.pending_veh_mention_steer is False
            assert actor1.pending_internal_veh_steer is True
            assert run1.veh_mention_steer_count == 1
            assert len(ert_resp1.sent_frames) == 0
            assert actor1.mux_queue.qsize() == 1

            async def _open_steer_flow(
                spec: _m_ve_gemini_common_models.GeminiModelSpec,
                payload: dict[str, object],
            ) -> tuple[_m_ve_gemini_robin_actor._GeminiOpenedStream | None, None]:
                _ = spec
                captured_payloads.append(dict(payload))
                return (
                    _RobinSteerFakeOpenedStream.build(
                        frame=_sf46_build_completed_pq_frame(
                            conv_id,
                            "r_steer_next_01",
                            "rc_steer_next_01",
                            "MCP tools restored",
                        ),
                        session=new_sess,
                        access_token="tok_steer_flow",
                        mux_queue=asyncio.Queue(),
                    ),
                    None,
                )

            client = _RobinSteerFakeOpenClient(
                credentials=[fake_cred],
                backend=_m_ve_core_config.GEMINI_BACKEND_ROBIN,
                open_stream_fn=_open_steer_flow,
            )

            loop_state = client._StreamLoopState(
                spec=spec,
                base_payload={
                    "_ve_query_text": "initial",
                    "_ve_robin_attachments": ["stale"],
                    "_ve_robin_uploaded_attachments": ["stale_up"],
                    "_ve_robin_parent_req_id": "r_stale_parent",
                    "_ve_robin_parent_resp_id": "rc_stale_parent",
                    "_ve_relay_inject_veh_mention": True,
                    "_ve_relay_veh_tools_hash": "hash_stale",
                },
                messages=[{"role": "user", "content": "initial"}],
                request=None,
                completion_id="cmpl_s1",
                created_ts=1,
                session_key="sk_veh_steer_01",
                boot_key="sk_veh_steer_01",
                full_key="",
                robin_tools=sample_tools,
                has_robin_tools=True,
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
            attempt1 = _m_ve_gemini_robin_state._RobinAttemptContext(
                attempt_index=0,
                actor=actor1,
                decoder=dec1,
                run=run1,
                session_id="sk_veh_steer_01",
                session_key="sk_veh_steer_01",
                boot_key="sk_veh_steer_01",
                full_key="",
                messages=[{"role": "user", "content": "initial"}],
            )
            emitted_chunks: list[bytes] = []
            async for _chunk in client._consume_robin_attempt_events(
                loop_state, attempt1
            ):
                emitted_chunks.append(_chunk)

            assert not emitted_chunks, "sibling tool_calls must not leak on steer"
            assert actor1.pending_internal_veh_steer is False
            assert len(ert_resp1.sent_frames) == 1
            assert (
                _decode_list_mcp_struct(ert_resp1.sent_frames[0]).get("status")
                == _m_ve_gemini_common_models.GEMINI_ROBIN_VEH_STEER_STATUS_OK
            )
            assert loop_state.continue_loop is True
            assert loop_state.next_attempt is not None
            created_next_run = loop_state.next_attempt.run
            assert len(captured_payloads) == 1
            sent_p = captured_payloads[0]
            assert sent_p.get("_ve_relay_inject_veh_mention") is False
            for stale_k in (
                "_ve_robin_attachments",
                "_ve_robin_uploaded_attachments",
                "_ve_robin_parent_req_id",
                "_ve_robin_parent_resp_id",
                "_ve_relay_veh_tools_hash",
            ):
                assert stale_k not in sent_p, f"stale key not popped: {stale_k}"
            assert sent_p.get("_ve_robin_conv_id") == conv_id
            assert sent_p.get("_ve_robin_steer_active_req_id") == req_id
            assert _m_ve_gemini_robin_client._robin_query_has_active_veh_mention(
                str(sent_p.get("_ve_query_text") or "")
            )
            assert abort_calls == 0
            assert ert_open_calls == 0
            assert not old_pq_task.cancelled()

            # _cleanup_robin_attempt on attempt1 MUST NOT kill old_pq_task or abort
            await client._cleanup_robin_attempt(loop_state, attempt1)
            assert not old_pq_task.cancelled()
            assert abort_calls == 0

            next_attempt = loop_state.next_attempt
            assert next_attempt.actor.ert_response is ert_resp1
            assert next_attempt.run.run_id in rebound_runs

            # Second call to activate_veh_mcp_server on next_decoder MUST return already_injected
            next_dec = next_attempt.decoder
            next_dec._ingest_raw_tool_calls(
                [
                    {
                        "name": "client:execute_mcp",
                        "id": "call_activate_2",
                        "args": {"ServerName": "veh", "ToolName": steer_tool_name},
                    }
                ]
            )
            assert next_dec.pending_veh_mention_steer is False
            assert len(next_dec.pending_ert_outbound_frames) == 1
            assert (
                _decode_list_mcp_struct(next_dec.pending_ert_outbound_frames[0]).get(
                    "status"
                )
                == _m_ve_gemini_common_models.GEMINI_ROBIN_VEH_STEER_STATUS_ALREADY_INJECTED
            )

            # Normal ERT tool preservation on next_decoder
            next_dec._ingest_raw_tool_calls(
                [
                    {
                        "name": "client:execute_mcp",
                        "id": "call_bash_ok_1",
                        "args": {
                            "ServerName": "veh",
                            "ToolName": "bash",
                            "Arguments": {"command": "echo hi"},
                        },
                    }
                ]
            )
            assert len(next_dec.pending_tool_calls) == 1
            assert next_dec.pending_tool_calls[0]["name"] == "bash"

            # Finish drain cleanly
            old_pq_gate.set()
            if next_attempt.steer_done_event is not None:
                next_attempt.steer_done_event.set()
            if next_attempt.steer_drain_task is not None:
                await asyncio.wait_for(next_attempt.steer_drain_task, timeout=2.0)
            await next_attempt.actor.aclose_ert_resources()
        finally:
            old_pq_gate.set()
            na_ref = loop_state.next_attempt if loop_state is not None else None
            if na_ref is not None:
                sde = na_ref.steer_done_event
                if sde is not None:
                    try:
                        sde.set()
                    except Exception:
                        pass
                sdt = na_ref.steer_drain_task
                if isinstance(sdt, asyncio.Task) and not sdt.done():
                    sdt.cancel()
                    await asyncio.gather(sdt, return_exceptions=True)
                na_ert = na_ref.actor.ert_pump_task
                if isinstance(na_ert, asyncio.Task) and not na_ert.done():
                    na_ert.cancel()
                    await asyncio.gather(na_ert, return_exceptions=True)
            if not old_pq_task.done():
                old_pq_task.cancel()
                await asyncio.gather(old_pq_task, return_exceptions=True)
            if created_next_run is not None:
                _m_ve_gemini_robin_relay_client._relay_clear_active_run(
                    created_next_run
                )
                _m_ve_gemini_robin_state._robin_unregister_active_run(
                    created_next_run.run_id, record_ended=False
                )
            _ve_patch_global("_robin_send_abort_generation", orig_abort)
            _ve_patch_global("_robin_open_execute_remote_tools_stream", orig_open_ert)
            _ve_patch_global("_relay_bind_active_run", orig_bind)

    asyncio.run(_run_steer_flow())


@selftest("gemini.robin", inline=True)
def test_robin_ert_dual_image_upload_transient_retry() -> None:
    """BUG_REPRO: concurrent dual-image ERT upload retries transient errors and empty blob_id, refreshes 401, and skips 400."""

    async def _run() -> None:
        orig_upload = _ve_get_global("_robin_upload_and_process_single_file")
        orig_log_event = _ve_get_global("_gemini_debug_log_event")
        logged_events: list[tuple[str, dict[str, object]]] = []

        def _spy_log(_sid: str, ev: str, data: dict[str, object]) -> None:
            logged_events.append((ev, dict(data)))

        _ve_patch_global("_gemini_debug_log_event", _spy_log)

        def _make_actor_and_rec(
            *,
            token_refresher: object | None = None,
            image_names: tuple[str, ...] = ("img_a.png", "img_b.png"),
        ) -> tuple[
            _m_ve_gemini_robin_actor._RobinRunActor,
            _m_ve_gemini_robin_tool_ledger._RobinToolOutputReconcile,
        ]:
            run = _m_ve_gemini_robin_projectors._RobinRunState(
                run_id="run_img_retry",
                session_key="sk_img_retry",
                client_session_id="sk_img_retry",
                principal_id=_SF46_CRED_ID,
            )
            dec = _m_ve_gemini_robin_stream_decoder._RobinStreamDecoder(
                "cmpl_img", 1, "gemini:app/gemini-4-neon", run=run
            )
            cred = _m_ve_gemini_common_models.GeminiOAuthCredential(
                credential_id=_SF46_CRED_ID,
                access_token="tok_v1",
                refresh_token="rt_v1",
                expiry=time.time() + 3600,
            )
            actor = _m_ve_gemini_robin_actor._RobinRunActor(
                session_id="sk_img_retry",
                session_key="sk_img_retry",
                boot_key="sk_img_retry",
                full_key="",
                http_session=cast(aiohttp.ClientSession, _Sf46DummySession()),
                response=_Sf46DummyResp(),
                iterator=_Sf46GateIter(b""),
                decoder=dec,
                run=run,
                access_token="tok_v1",
                credential=cred,
                token_refresher=token_refresher,
            )
            rec = _m_ve_gemini_robin_tool_ledger._RobinToolOutputReconcile()
            rec.frames.append(b"\x00\x00\x00\x00\x00")
            imgs_list = [
                {
                    "mime_type": "image/png",
                    "data_b64": _SF46_PNG_1X1_B64,
                    "file_name": f"/w/workspace/{nm}",
                }
                for nm in image_names
            ]
            rec.ert_image_frame_items.append(
                (
                    0,
                    {
                        "name": "view_file",
                        "_orig_call_name": "client:view_file",
                        "_wire_call_id": "call_img_1",
                        "content": "ok",
                    },
                    imgs_list,
                )
            )
            return actor, rec

        try:
            # Case 1: Image 2 fails first with aiohttp.ClientError, then HTTP 503, then succeeds -> 2 blobs
            attempts_by_name: dict[str, int] = {}
            second_img_name = ""

            async def _upload_transient(
                _sess: object,
                _tok: str,
                spec: _m_ve_gemini_common_models._RobinAttachmentSpec,
                **_kw: object,
            ) -> _m_ve_gemini_common_models._RobinAttachmentSpec:
                nonlocal second_img_name
                nm = spec.file_name
                attempts_by_name[nm] = attempts_by_name.get(nm, 0) + 1
                cnt = attempts_by_name[nm]
                if "2" in nm:
                    second_img_name = nm
                    if cnt == 1:
                        raise aiohttp.ClientError("transient disconnect")
                    if cnt == 2:
                        raise _m_ve_gemini_common_models._RobinUploadHttpError(
                            "upload failed status=503", status_code=503
                        )
                return _m_ve_gemini_common_models._RobinAttachmentSpec(
                    mime_type=spec.mime_type,
                    file_name=spec.file_name,
                    blob_id=f"/contrib/blob_{nm}_{cnt}",
                )

            _ve_patch_global("_robin_upload_and_process_single_file", _upload_transient)
            actor1, rec1 = _make_actor_and_rec()
            await actor1._upload_and_patch_ert_image_frames(rec1)
            assert second_img_name and attempts_by_name[second_img_name] == 3
            assert logged_events[-1][0] == "ert_image_upload"
            assert logged_events[-1][1]["ert_attached_count"] == 2
            assert logged_events[-1][1]["upload_failed_count"] == 0

            # Case 2: Empty blob_id retried then encounters 401 refresh and succeeds
            attempts_c2: dict[str, int] = {}
            second_c2_name = ""

            async def _fake_refresh(*_a: object, **_k: object) -> str:
                return "tok_v2"

            async def _upload_empty_then_401(
                _sess: object,
                tok: str,
                spec: _m_ve_gemini_common_models._RobinAttachmentSpec,
                **_kw: object,
            ) -> _m_ve_gemini_common_models._RobinAttachmentSpec:
                nonlocal second_c2_name
                nm = spec.file_name
                attempts_c2[nm] = attempts_c2.get(nm, 0) + 1
                cnt = attempts_c2[nm]
                if "2" in nm:
                    second_c2_name = nm
                    if cnt == 1:
                        return _m_ve_gemini_common_models._RobinAttachmentSpec(
                            mime_type=spec.mime_type,
                            file_name=spec.file_name,
                            blob_id="",
                        )
                    if cnt == 2 and tok == "tok_v1":
                        raise _m_ve_gemini_common_models._RobinUploadHttpError(
                            "upload failed status=401", status_code=401
                        )
                return _m_ve_gemini_common_models._RobinAttachmentSpec(
                    mime_type=spec.mime_type,
                    file_name=spec.file_name,
                    blob_id=f"/contrib/blob_ok_{cnt}",
                )

            _ve_patch_global(
                "_robin_upload_and_process_single_file", _upload_empty_then_401
            )
            actor2, rec2 = _make_actor_and_rec(token_refresher=_fake_refresh)
            await actor2._upload_and_patch_ert_image_frames(rec2)
            assert second_c2_name and attempts_c2[second_c2_name] == 3
            assert logged_events[-1][1]["ert_attached_count"] == 2
            assert logged_events[-1][1]["upload_failed_count"] == 0

            # Case 3: HTTP 400 is NOT retried and upload_errors is sanitized
            attempts_c3 = 0

            async def _upload_400(
                _sess: object,
                _tok: str,
                _spec: _m_ve_gemini_common_models._RobinAttachmentSpec,
                **_kw: object,
            ) -> _m_ve_gemini_common_models._RobinAttachmentSpec:
                nonlocal attempts_c3
                attempts_c3 += 1
                raise _m_ve_gemini_common_models._RobinUploadHttpError(
                    "upload failed status=400 secret_token=abc", status_code=400
                )

            _ve_patch_global("_robin_upload_and_process_single_file", _upload_400)
            actor3, rec3 = _make_actor_and_rec(image_names=("img_bad.png",))
            await actor3._upload_and_patch_ert_image_frames(rec3)
            assert attempts_c3 == 1, f"HTTP 400 must not retry, got {attempts_c3}"
            ev_data = logged_events[-1][1]
            assert ev_data["upload_failed_count"] == 1
            errs = cast(list[dict[str, object]], ev_data.get("upload_errors") or [])
            assert len(errs) == 1
            assert errs[0] == {
                "error_type": "_RobinUploadHttpError",
                "status": 400,
                "attempts": 1,
            }

            # Case 4: Short caller timeout (0.5s) still retries once within scaled 0.75s budget
            attempts_c4 = 0

            async def _upload_short_retry(
                _sess: object,
                _tok: str,
                spec: _m_ve_gemini_common_models._RobinAttachmentSpec,
                **_kw: object,
            ) -> _m_ve_gemini_common_models._RobinAttachmentSpec:
                nonlocal attempts_c4
                attempts_c4 += 1
                if attempts_c4 == 1:
                    raise _m_ve_gemini_common_models._RobinEmptyBlobIdError(
                        "empty blob_id"
                    )
                return _m_ve_gemini_common_models._RobinAttachmentSpec(
                    mime_type=spec.mime_type,
                    file_name=spec.file_name,
                    blob_id="/contrib/blob_short_ok",
                )

            _ve_patch_global(
                "_robin_upload_and_process_single_file", _upload_short_retry
            )
            actor4, rec4 = _make_actor_and_rec(image_names=("img_short.png",))
            t_c4 = time.monotonic()
            await actor4._upload_and_patch_ert_image_frames(rec4, timeout_s=0.5)
            assert attempts_c4 == 2
            assert (time.monotonic() - t_c4) < 2.0
            assert logged_events[-1][1]["ert_attached_count"] == 1

            # Case 5: HTTP 429 with Retry-After exceeding remaining budget fails fast
            attempts_c5 = 0

            async def _upload_429_long_ra(
                _sess: object,
                _tok: str,
                _spec: _m_ve_gemini_common_models._RobinAttachmentSpec,
                **_kw: object,
            ) -> _m_ve_gemini_common_models._RobinAttachmentSpec:
                nonlocal attempts_c5
                attempts_c5 += 1
                raise _m_ve_gemini_common_models._RobinUploadHttpError(
                    "rate limited", status_code=429, retry_after_s=10.0
                )

            _ve_patch_global(
                "_robin_upload_and_process_single_file", _upload_429_long_ra
            )
            actor5, rec5 = _make_actor_and_rec(image_names=("img_429.png",))
            t_c5 = time.monotonic()
            await actor5._upload_and_patch_ert_image_frames(rec5, timeout_s=0.5)
            assert attempts_c5 == 1
            assert (time.monotonic() - t_c5) < 0.5
            assert logged_events[-1][1]["upload_failed_count"] == 1

            # Case 6: HTTP 501 is NOT retried
            attempts_c6 = 0

            async def _upload_501(
                _sess: object,
                _tok: str,
                _spec: _m_ve_gemini_common_models._RobinAttachmentSpec,
                **_kw: object,
            ) -> _m_ve_gemini_common_models._RobinAttachmentSpec:
                nonlocal attempts_c6
                attempts_c6 += 1
                raise _m_ve_gemini_common_models._RobinUploadHttpError(
                    "not implemented", status_code=501
                )

            _ve_patch_global("_robin_upload_and_process_single_file", _upload_501)
            actor6, rec6 = _make_actor_and_rec(image_names=("img_501.png",))
            await actor6._upload_and_patch_ert_image_frames(rec6, timeout_s=1.0)
            assert attempts_c6 == 1
            assert logged_events[-1][1]["upload_failed_count"] == 1
        finally:
            _ve_patch_global("_robin_upload_and_process_single_file", orig_upload)
            _ve_patch_global("_gemini_debug_log_event", orig_log_event)

    asyncio.run(_run())


@selftest("gemini.robin", inline=True)
def test_robin_ert_handover_cold_start_drain_and_negative_paths() -> None:
    """BUG_REPRO: cold-start handover_ert_buf drains without new bytes, detach resets on negative paths, and shutdown propagates CancelledError."""

    async def _run() -> None:
        pb_b = _m_ve_gemini_common_protobuf._pb_bytes_field
        enc_st = _m_ve_gemini_common_protobuf._pb_encode_struct

        # 1. Cold-start _ert_driver_loop drains complete frame in decoder._ert_buf before anext()
        run_cold = _m_ve_gemini_robin_projectors._RobinRunState(
            run_id="run_cold_drain_01",
            session_key="sk_cold_01",
            client_session_id="sk_cold_01",
            principal_id=_SF46_CRED_ID,
            conversation_id="c_cold_01",
            dsh_tools=[
                {
                    "type": "function",
                    "function": {
                        "name": "bash",
                        "description": "Run cmd",
                        "parameters": {"type": "object", "properties": {}},
                    },
                }
            ],
        )
        dec_cold = _m_ve_gemini_robin_stream_decoder._RobinStreamDecoder(
            "cmpl_cold", 1, "gemini:app/gemini-4-neon", run=run_cold
        )
        fc_cold = (
            pb_b(1, "client:execute_mcp")
            + pb_b(2, "call_cold_1")
            + pb_b(
                3,
                enc_st(
                    {
                        "ServerName": "veh",
                        "ToolName": "bash",
                        "Arguments": {"command": "echo cold"},
                    }
                ),
            )
        )
        outer_cold = pb_b(2, pb_b(1, fc_cold))
        full_cold_frame = b"\x00" + len(outer_cold).to_bytes(4, "big") + outer_cold
        dec_cold._ert_buf.extend(full_cold_frame)

        never_gate = asyncio.Event()

        cold_ert_resp = _Sf46DummyResp()
        actor_cold = _m_ve_gemini_robin_actor._RobinRunActor(
            session_id="sk_cold_01",
            session_key="sk_cold_01",
            boot_key="sk_cold_01",
            full_key="",
            http_session=cast(aiohttp.ClientSession, _Sf46DummySession()),
            response=_Sf46DummyResp(),
            iterator=_Sf46GateIter(b""),
            decoder=dec_cold,
            run=run_cold,
            conversation_id="c_cold_01",
            ert_response=cold_ert_resp,
            ert_iterator=_RobinSteerFakeNeverIter(never_gate),
            mux_queue=asyncio.Queue(),
            has_robin_tools=True,
        )
        drv_task = asyncio.create_task(
            actor_cold._ert_driver_loop(actor_cold.ert_iterator)
        )
        try:
            kind_c, item_c = await asyncio.wait_for(
                actor_cold.mux_queue.get(), timeout=1.0
            )
            assert kind_c == "ert_chunks"
            assert isinstance(item_c, list) and len(item_c) >= 1
            assert not dec_cold._ert_buf
        finally:
            actor_cold.mark_ert_closing()
            drv_task.cancel()
            await asyncio.gather(drv_task, return_exceptions=True)

        # 2. detach_ert_channel_for_handover: None/is_dead resets _ert_handing_over,
        #    and keep_open=True stays protected during old_iter.aclose()
        actor_neg = _m_ve_gemini_robin_actor._RobinRunActor(
            session_id="sk_neg_01",
            session_key="sk_neg_01",
            boot_key="sk_neg_01",
            full_key="",
            http_session=cast(aiohttp.ClientSession, _Sf46DummySession()),
            response=_Sf46DummyResp(),
            iterator=_Sf46GateIter(b""),
            decoder=dec_cold,
            run=run_cold,
            conversation_id="c_cold_01",
            ert_response=None,
            ert_iterator=None,
            mux_queue=asyncio.Queue(),
            has_robin_tools=True,
        )
        assert await actor_neg.detach_ert_channel_for_handover() is None
        assert actor_neg._ert_handing_over is False

        dead_resp = _Sf46DummyResp()
        dead_resp.release()
        actor_neg.ert_response = dead_resp
        assert await actor_neg.detach_ert_channel_for_handover() is None
        assert actor_neg._ert_handing_over is False

        aclose_saw_keep_open: list[bool] = []
        live_resp = _Sf46DummyResp()
        live_resp.keep_open = False

        async def _tracked_old_iter() -> AsyncGenerator[bytes, None]:
            try:
                await asyncio.sleep(30.0)
                yield b""
            finally:
                aclose_saw_keep_open.append(bool(live_resp.keep_open))

        old_gen = _tracked_old_iter()
        actor_neg.ert_response = live_resp
        actor_neg.ert_iterator = old_gen
        ho_ok = await actor_neg.detach_ert_channel_for_handover()
        assert ho_ok is not None
        assert actor_neg._ert_handing_over is True
        assert live_resp.keep_open is True
        # Advance generator closure check: aclose on unstarted async gen or started gen
        assert ho_ok[0] is live_resp

        # Started async gen closes under keep_open=True protection
        aclose_saw_keep_open.clear()
        live_resp2 = _Sf46DummyResp()
        live_resp2.keep_open = False

        async def _started_old_iter() -> AsyncGenerator[bytes, None]:
            try:
                yield b"chunk0"
                await asyncio.sleep(30.0)
            finally:
                aclose_saw_keep_open.append(bool(live_resp2.keep_open))

        started_gen = _started_old_iter()
        assert await anext(started_gen) == b"chunk0"
        actor_neg2 = _m_ve_gemini_robin_actor._RobinRunActor(
            session_id="sk_neg_02",
            session_key="sk_neg_02",
            boot_key="sk_neg_02",
            full_key="",
            http_session=cast(aiohttp.ClientSession, _Sf46DummySession()),
            response=_Sf46DummyResp(),
            iterator=_Sf46GateIter(b""),
            decoder=dec_cold,
            run=run_cold,
            conversation_id="c_cold_01",
            ert_response=live_resp2,
            ert_iterator=started_gen,
            mux_queue=asyncio.Queue(),
            has_robin_tools=True,
        )
        ho_ok2 = await actor_neg2.detach_ert_channel_for_handover()
        assert ho_ok2 is not None
        assert aclose_saw_keep_open == [True]
        assert live_resp2.keep_open is True

        # 3. aclose_all_live completes cleanup and re-raises CancelledError
        closed_mux_flag = False

        def _mark_mux_closed() -> None:
            nonlocal closed_mux_flag
            closed_mux_flag = True

        fake_mux = _RobinSteerFakeMux(
            writer=_RobinSteerFakeSlowWriter(
                sleep_s=0.05, on_wait_closed=_mark_mux_closed
            )
        )
        _m_ve_gemini_robin_h2_mux._RobinHTTP2Mux._LIVE_MUXES.add(
            cast(_m_ve_gemini_robin_h2_mux._RobinHTTP2Mux, fake_mux)
        )
        ac_task = asyncio.create_task(
            _m_ve_gemini_robin_h2_mux._RobinHTTP2Mux.aclose_all_live()
        )
        await asyncio.sleep(0.01)
        ac_task.cancel()
        raised_cancel = False
        try:
            await ac_task
        except asyncio.CancelledError:
            raised_cancel = True
        assert raised_cancel is True
        assert fake_mux.closed is True
        assert closed_mux_flag is True

    asyncio.run(_run())


@selftest("gemini.robin", inline=True)
def test_robin_internal_veh_steer_rollback_fallback_and_state_parity() -> None:
    """BUG_REPRO: internal_veh_steer rolls back on pre/post-open failures, delivers fallback_ert_chunks safely, and preserves run state parity."""

    async def _run() -> None:
        spec = _m_ve_gemini_common_models.GeminiModelSpec.from_public_id(
            "gemini:app/gemini-4-neon"
        )
        assert spec is not None
        sample_tools = [
            {
                "type": "function",
                "function": {
                    "name": "bash",
                    "description": "Run cmd",
                    "parameters": {"type": "object", "properties": {}},
                },
            }
        ]
        fake_cred = _m_ve_gemini_common_models.GeminiOAuthCredential(
            credential_id=_SF46_CRED_ID,
            access_token="tok_parity",
            refresh_token="rt_parity",
            expiry=time.time() + 3600,
        )

        # 1. Pre-open failure (missing conv/req id) rolls back count and delivers fallback_ert_chunks;
        #    also verify pending_internal_veh_steer blocks _handoff_ready
        run_fail = _m_ve_gemini_robin_projectors._RobinRunState(
            run_id="run_rollback_01",
            session_key="sk_rb_01",
            client_session_id="sk_rb_01",
            principal_id=_SF46_CRED_ID,
            dsh_tools=sample_tools,
            relay_enabled=True,
            veh_mention_steer_count=1,
        )
        dec_fail = _m_ve_gemini_robin_stream_decoder._RobinStreamDecoder(
            "cmpl_rb", 1, spec.public_id, run=run_fail
        )
        dec_fail.pending_tool_calls.append({"id": "call_prev_1", "name": "bash"})
        actor_fail = _m_ve_gemini_robin_actor._RobinRunActor(
            session_id="sk_rb_01",
            session_key="sk_rb_01",
            boot_key="sk_rb_01",
            full_key="",
            http_session=cast(aiohttp.ClientSession, _Sf46DummySession()),
            response=_Sf46DummyResp(),
            iterator=_Sf46GateIter(b""),
            decoder=dec_fail,
            run=run_fail,
            mux_queue=asyncio.Queue(),
            has_robin_tools=True,
        )
        actor_fail.pending_internal_veh_steer = True
        att_fail = _m_ve_gemini_robin_state._RobinAttemptContext(
            attempt_index=0,
            actor=actor_fail,
            decoder=dec_fail,
            run=run_fail,
            session_id="sk_rb_01",
            delivered_tool_ids={"call_prev_1"},
        )
        assert (
            _m_ve_gemini_robin_client.GeminiHTTPClient._handoff_ready(att_fail) is False
        )
        actor_fail.mux_queue.put_nowait(
            (
                _m_ve_gemini_common_models.GEMINI_ROBIN_INTERNAL_VEH_STEER_EVENT,
                {"conv_id": "", "active_req_id": "", "fallback_ert_chunks": []},
            )
        )
        client_rb = _m_ve_gemini_robin_client.GeminiHTTPClient(
            credentials=[fake_cred],
            backend=_m_ve_core_config.GEMINI_BACKEND_ROBIN,
        )
        ls_rb = client_rb._StreamLoopState(
            spec=spec,
            base_payload={"_ve_query_text": "hi"},
            messages=[{"role": "user", "content": "hi"}],
            request=None,
            completion_id="cmpl_rb",
            created_ts=1,
            session_key="sk_rb_01",
            boot_key="sk_rb_01",
            full_key="",
            robin_tools=sample_tools,
            has_robin_tools=True,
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
            attempt_started_monotonic=time.monotonic(),
        )
        async for _b in client_rb._consume_robin_attempt_events(ls_rb, att_fail):
            pass
        assert run_fail.veh_mention_steer_count == 0
        assert actor_fail.pending_internal_veh_steer is False
        assert att_fail.normal_completion_or_handoff is True
        assert ls_rb.event_loop_break is True

        # 2. Success path verifies veh_mcp_tools_hash, opened_mono, independent usage_abort_event,
        #    redundant next_opened.ert_response release, and save_run(next_run) after usage guard
        old_abort_ev = asyncio.Event()
        run_ok = _m_ve_gemini_robin_projectors._RobinRunState(
            run_id="run_parity_01",
            session_key="sk_par_01",
            client_session_id="sk_par_01",
            principal_id=_SF46_CRED_ID,
            conversation_id="c_par_01",
            request_id="r_par_01",
            dsh_tools=sample_tools,
            relay_enabled=True,
            veh_mention_steer_count=1,
            veh_mcp_tools_hash="hash_parity_xyz",
            opened_mono=1234.5,
            usage_abort_event=old_abort_ev,
        )
        dec_ok = _m_ve_gemini_robin_stream_decoder._RobinStreamDecoder(
            "cmpl_par", 1, spec.public_id, run=run_ok
        )
        dec_ok.conversation_id = "c_par_01"
        dec_ok.request_id = "r_par_01"
        h_ert_resp = _Sf46DummyResp()
        redundant_ert_resp = _Sf46DummyResp()
        new_sess_ok = _Sf46DummySession()
        actor_ok = _m_ve_gemini_robin_actor._RobinRunActor(
            session_id="sk_par_01",
            session_key="sk_par_01",
            boot_key="sk_par_01",
            full_key="",
            http_session=cast(aiohttp.ClientSession, _Sf46DummySession()),
            response=_Sf46DummyResp(),
            iterator=_Sf46GateIter(b""),
            decoder=dec_ok,
            run=run_ok,
            conversation_id="c_par_01",
            request_id="r_par_01",
            ert_response=h_ert_resp,
            ert_iterator=_Sf46GateIter(b"", asyncio.Event()),
            mux_queue=asyncio.Queue(),
            has_robin_tools=True,
        )
        actor_ok.mux_queue.put_nowait(
            (
                _m_ve_gemini_common_models.GEMINI_ROBIN_INTERNAL_VEH_STEER_EVENT,
                {
                    "conv_id": "c_par_01",
                    "active_req_id": "r_par_01",
                    "fallback_ert_chunks": [],
                },
            )
        )

        client_par = _RobinSteerFakeOpenClient(
            credentials=[fake_cred],
            backend=_m_ve_core_config.GEMINI_BACKEND_ROBIN,
            opened_stream=_m_ve_gemini_robin_actor._GeminiOpenedStream(
                backend=_m_ve_core_config.GEMINI_BACKEND_ROBIN,
                session=cast(aiohttp.ClientSession, new_sess_ok),
                response=_Sf46DummyResp(),
                prefetched_chunks=[],
                iterator=_Sf46GateIter(b""),
                ert_response=redundant_ert_resp,
                ert_iterator=redundant_ert_resp.iter_any(),
                credential_id=_SF46_CRED_ID,
                access_token="tok_parity",
                mux_queue=asyncio.Queue(),
            ),
        )
        ls_par = client_par._StreamLoopState(
            spec=spec,
            base_payload={"_ve_query_text": "hi"},
            messages=[{"role": "user", "content": "hi"}],
            request=None,
            completion_id="cmpl_par",
            created_ts=1,
            session_key="sk_par_01",
            boot_key="sk_par_01",
            full_key="",
            robin_tools=sample_tools,
            has_robin_tools=True,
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
            attempt_started_monotonic=time.monotonic(),
        )
        att_par = _m_ve_gemini_robin_state._RobinAttemptContext(
            attempt_index=0,
            actor=actor_ok,
            decoder=dec_ok,
            run=run_ok,
            session_id="sk_par_01",
        )
        try:
            async for _b in client_par._consume_robin_attempt_events(ls_par, att_par):
                pass
            assert ls_par.next_attempt is not None
            nr = ls_par.next_attempt.run
            assert nr.veh_mcp_tools_hash == "hash_parity_xyz"
            assert nr.opened_mono == 1234.5
            assert nr.usage_abort_event is not None
            assert nr.usage_abort_event is not old_abort_ev
            old_abort_ev.set()
            assert nr.usage_abort_event.is_set() is False
            assert redundant_ert_resp.released is True
            assert ls_par.next_attempt.superseded_actor is actor_ok
            assert ls_par.next_attempt.superseded_conv_id == "c_par_01"
            saved = (
                _m_ve_gemini_common_store.get_dsh_store()
                ._ensure_conn()
                .execute("SELECT run_id FROM runs WHERE run_id = ?", (nr.run_id,))
                .fetchone()
            )
            assert saved is not None and saved[0] == nr.run_id
            if ls_par.next_attempt.steer_done_event is not None:
                ls_par.next_attempt.steer_done_event.set()
            if ls_par.next_attempt.steer_drain_task is not None:
                await asyncio.wait_for(
                    ls_par.next_attempt.steer_drain_task, timeout=2.0
                )
        finally:
            if ls_par.next_attempt is not None:
                _m_ve_gemini_robin_relay_client._relay_clear_active_run(
                    ls_par.next_attempt.run
                )
                _m_ve_gemini_robin_state._robin_unregister_active_run(
                    ls_par.next_attempt.run.run_id, record_ended=False
                )

    asyncio.run(_run())


@selftest("gemini.robin", inline=True)
def test_robin_handover_preserve_before_clear_on_error() -> None:
    """Verify detach_ert_channel_for_handover calls preserve_for_handover before clearing fields so errors do not leak ERT resources."""

    async def _run() -> None:
        spec = _m_ve_gemini_common_models.GeminiModelSpec.from_public_id(
            "gemini:app/gemini-4-neon"
        )
        assert spec is not None

        run_a3 = _m_ve_gemini_robin_projectors._RobinRunState(
            run_id="run_a3_01",
            session_key="sk_a3_01",
            client_session_id="sk_a3_01",
            principal_id=_SF46_CRED_ID,
        )
        dec_a3 = _m_ve_gemini_robin_stream_decoder._RobinStreamDecoder(
            "cmpl_a3", 1, spec.public_id, run=run_a3
        )
        ert_resp = _RobinSteerFakeErtResp(
            always_open=True,
            fail_preserve_on_enable=RuntimeError("preserve boom"),
        )
        ert_iter = _Sf46GateIter(b"")

        async def _dummy_pump() -> None:
            await asyncio.sleep(5.0)

        pump_task = asyncio.create_task(_dummy_pump())
        try:
            sess_a3 = _Sf46DummySession()
            actor_a3 = _m_ve_gemini_robin_actor._RobinRunActor(
                session_id="sk_a3_01",
                session_key="sk_a3_01",
                boot_key="sk_a3_01",
                full_key="",
                http_session=cast(aiohttp.ClientSession, sess_a3),
                response=_Sf46DummyResp(),
                iterator=_Sf46GateIter(b""),
                decoder=dec_a3,
                run=run_a3,
                ert_response=ert_resp,
                ert_iterator=ert_iter,
                ert_pump_task=pump_task,
                mux_queue=asyncio.Queue(),
            )
            raised = False
            try:
                await actor_a3.detach_ert_channel_for_handover()
            except RuntimeError:
                raised = True
            assert raised is True
            assert actor_a3._ert_handing_over is False
            assert actor_a3.ert_response is ert_resp
            assert actor_a3.ert_iterator is ert_iter
            assert actor_a3.ert_pump_task is pump_task

            closed_ok = await actor_a3.aclose_ert_resources()
            assert closed_ok is True
            assert pump_task.done() is True
            assert ert_resp.released is True
        finally:
            if not pump_task.done():
                pump_task.cancel()
            await asyncio.gather(pump_task, return_exceptions=True)

    asyncio.run(_run())


@selftest("gemini.robin", inline=True)
def test_robin_activate_veh_mcp_server_atomic_ack() -> None:
    """Verify activate_veh_mcp_server defers ok ack until steer open succeeds, sends error on open failure, and stays idempotent on post-ack failure."""

    async def _run() -> None:
        spec = _m_ve_gemini_common_models.GeminiModelSpec.from_public_id(
            "gemini:app/gemini-4-neon"
        )
        assert spec is not None
        pb_b = _m_ve_gemini_common_protobuf._pb_bytes_field

        def _decode_ack_frame(frame: bytes) -> tuple[str, dict[str, object]]:
            raw = frame[5:] if len(frame) >= 5 and frame[0] == 0 else frame
            outer = _sf46_decode_fields(raw)
            f2_list = outer.get(2) or []
            assert f2_list and isinstance(f2_list[0][1], bytes)
            inner = _sf46_decode_fields(f2_list[0][1])
            resp_list = inner.get(1) or []
            assert resp_list and isinstance(resp_list[0][1], bytes)
            fr = _sf46_decode_fields(resp_list[0][1])
            wid = ""
            if fr.get(2) and isinstance(fr[2][0][1], bytes):
                wid = fr[2][0][1].decode("utf-8", errors="replace")
            st_list = fr.get(3) or []
            assert st_list and isinstance(st_list[0][1], bytes)
            parsed = _m_ve_gemini_common_protobuf._pb_decode_struct(st_list[0][1])
            return wid, parsed

        def _WritableErtResp(*, closed: bool = False) -> _RobinSteerFakeErtResp:
            return _RobinSteerFakeErtResp(closed=closed)

        def _make_activate_frame(wire_id: str) -> bytes:
            fc = (
                pb_b(1, "client:execute_mcp")
                + pb_b(3, wire_id)
                + pb_b(
                    2,
                    _m_ve_gemini_common_protobuf._pb_encode_struct(
                        {
                            "ServerName": "veh",
                            "ToolName": _m_ve_gemini_common_models.GEMINI_ROBIN_VEH_MCP_STEER_TOOL_NAME,
                            "Arguments": {},
                        }
                    ),
                )
            )
            outer = pb_b(2, pb_b(1, fc))
            return b"\x00" + len(outer).to_bytes(4, "big") + outer

        cred = _m_ve_gemini_common_models.GeminiOAuthCredential(
            credential_id=_SF46_CRED_ID,
            auth_method="gemini_app",
            access_token="tok_a4",
        )

        # Case 1: open failure -> sends error ack, rolls back count, delivers fallback
        run_fail = _m_ve_gemini_robin_projectors._RobinRunState(
            run_id="run_a4_fail",
            session_key="sk_a4_fail",
            client_session_id="sk_a4_fail",
            principal_id=_SF46_CRED_ID,
            conversation_id="c_a4_fail",
            request_id="r_a4_fail",
            relay_enabled=True,
        )
        dec_fail = _m_ve_gemini_robin_stream_decoder._RobinStreamDecoder(
            "cmpl_a4_f", 1, spec.public_id, run=run_fail
        )
        ert_fail = _WritableErtResp()
        sess_fail = _Sf46DummySession()
        actor_fail = _m_ve_gemini_robin_actor._RobinRunActor(
            session_id="sk_a4_fail",
            session_key="sk_a4_fail",
            boot_key="sk_a4_fail",
            full_key="",
            http_session=cast(aiohttp.ClientSession, sess_fail),
            response=_Sf46DummyResp(),
            iterator=_Sf46GateIter(b""),
            decoder=dec_fail,
            run=run_fail,
            conversation_id="c_a4_fail",
            request_id="r_a4_fail",
            ert_response=ert_fail,
            mux_queue=asyncio.Queue(),
        )
        await actor_fail._ert_process_inbound_frame(
            _make_activate_frame("call_a4_fail_1")
        )
        assert len(ert_fail.sent_frames) == 0
        assert run_fail.veh_mention_steer_count == 1
        await actor_fail.mux_queue.put(("pq_eof", None))

        async def _fail_open(
            s: _m_ve_gemini_common_models.GeminiModelSpec,
            payload: dict[str, object],
        ) -> tuple[_m_ve_gemini_robin_actor._GeminiOpenedStream | None, None]:
            _ = (s, payload)
            raise RuntimeError("simulated open fail")

        c_fail = _RobinSteerFakeOpenClient(
            credentials=[cred],
            backend=_m_ve_core_config.GEMINI_BACKEND_ROBIN,
            open_stream_fn=_fail_open,
        )
        ls_fail = c_fail._StreamLoopState(
            spec=spec,
            base_payload={"_ve_session_id": "sk_a4_fail"},
            messages=[{"role": "user", "content": "hi"}],
            request=None,
            completion_id="cmpl_a4_f",
            created_ts=1,
            session_key="sk_a4_fail",
            boot_key="sk_a4_fail",
            full_key="",
            robin_tools=[],
            has_robin_tools=True,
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
        att_fail = _m_ve_gemini_robin_state._RobinAttemptContext(
            attempt_index=0,
            actor=actor_fail,
            decoder=dec_fail,
            run=run_fail,
            session_id="sk_a4_fail",
            session_key="sk_a4_fail",
            boot_key="sk_a4_fail",
            full_key="",
            messages=[{"role": "user", "content": "hi"}],
        )
        async for _ in c_fail._consume_robin_attempt_events(ls_fail, att_fail):
            pass
        assert len(ert_fail.sent_frames) == 1
        wid_f, payload_f = _decode_ack_frame(ert_fail.sent_frames[0])
        assert wid_f == "call_a4_fail_1"
        assert (
            payload_f.get("status")
            == _m_ve_gemini_common_models.GEMINI_ROBIN_VEH_STEER_STATUS_ERROR
        )
        assert run_fail.veh_mention_steer_count == 0
        assert run_fail.steer_pending is False

        # Case 2: post-ack handover error -> ok already sent, no error re-send, count not rolled back, next_opened released
        run_pa = _m_ve_gemini_robin_projectors._RobinRunState(
            run_id="run_a4_postack",
            session_key="sk_a4_pa",
            client_session_id="sk_a4_pa",
            principal_id=_SF46_CRED_ID,
            conversation_id="c_a4_pa",
            request_id="r_a4_pa",
            relay_enabled=True,
        )
        dec_pa = _m_ve_gemini_robin_stream_decoder._RobinStreamDecoder(
            "cmpl_a4_pa", 1, spec.public_id, run=run_pa
        )
        ert_pa = _WritableErtResp()
        sess_pa = _Sf46DummySession()
        next_sess_pa = _Sf46DummySession()
        next_resp_pa = _Sf46DummyResp()

        actor_pa = _RobinSteerFakeBoomDetachActor(
            session_id="sk_a4_pa",
            session_key="sk_a4_pa",
            boot_key="sk_a4_pa",
            full_key="",
            http_session=cast(aiohttp.ClientSession, sess_pa),
            response=_Sf46DummyResp(),
            iterator=_Sf46GateIter(b""),
            decoder=dec_pa,
            run=run_pa,
            conversation_id="c_a4_pa",
            request_id="r_a4_pa",
            ert_response=ert_pa,
            mux_queue=asyncio.Queue(),
        )
        await actor_pa._ert_process_inbound_frame(_make_activate_frame("call_a4_pa_1"))
        assert len(ert_pa.sent_frames) == 0

        c_pa = _RobinSteerFakeOpenClient(
            credentials=[cred],
            backend=_m_ve_core_config.GEMINI_BACKEND_ROBIN,
            opened_stream=_RobinSteerFakeOpenedStream.build(
                frame=b"",
                session=next_sess_pa,
                response=next_resp_pa,
                access_token="tok_a4",
                mux_queue=asyncio.Queue(),
            ),
        )
        ls_pa = c_pa._StreamLoopState(
            spec=spec,
            base_payload={"_ve_session_id": "sk_a4_pa"},
            messages=[{"role": "user", "content": "hi"}],
            request=None,
            completion_id="cmpl_a4_pa",
            created_ts=1,
            session_key="sk_a4_pa",
            boot_key="sk_a4_pa",
            full_key="",
            robin_tools=[],
            has_robin_tools=True,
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
        att_pa = _m_ve_gemini_robin_state._RobinAttemptContext(
            attempt_index=0,
            actor=actor_pa,
            decoder=dec_pa,
            run=run_pa,
            session_id="sk_a4_pa",
            session_key="sk_a4_pa",
            boot_key="sk_a4_pa",
            full_key="",
            messages=[{"role": "user", "content": "hi"}],
        )
        pa_raised = False
        try:
            async for _ in c_pa._consume_robin_attempt_events(ls_pa, att_pa):
                pass
        except RuntimeError:
            pa_raised = True
        assert pa_raised is True
        assert len(ert_pa.sent_frames) == 1
        wid_pa, payload_pa = _decode_ack_frame(ert_pa.sent_frames[0])
        assert wid_pa == "call_a4_pa_1"
        assert (
            payload_pa.get("status")
            == _m_ve_gemini_common_models.GEMINI_ROBIN_VEH_STEER_STATUS_ERROR
        )
        assert run_pa.veh_mention_steer_count == 0
        assert run_pa.steer_pending is False
        assert next_resp_pa.released is True
        assert next_sess_pa.closed is True
        assert not any(
            r.session_key == "sk_a4_pa"
            for r in _m_ve_gemini_robin_state._ROBIN_ACTIVE_RUNS.values()
        )

        # Case 2b: successful handover commits next_attempt/superseded_by_steer first,
        # then sends status="ok" through next_actor's handed-over ERT channel.
        run_ok = _m_ve_gemini_robin_projectors._RobinRunState(
            run_id="run_a4_ok",
            session_key="sk_a4_ok",
            client_session_id="sk_a4_ok",
            principal_id=_SF46_CRED_ID,
            conversation_id="c_a4_ok",
            request_id="r_a4_ok",
            relay_enabled=True,
        )
        dec_ok = _m_ve_gemini_robin_stream_decoder._RobinStreamDecoder(
            "cmpl_a4_ok", 1, spec.public_id, run=run_ok
        )
        ert_ok = _WritableErtResp()
        sess_ok = _Sf46DummySession()
        next_sess_ok = _Sf46DummySession()
        next_resp_ok = _Sf46DummyResp()
        actor_ok = _m_ve_gemini_robin_actor._RobinRunActor(
            session_id="sk_a4_ok",
            session_key="sk_a4_ok",
            boot_key="sk_a4_ok",
            full_key="",
            http_session=cast(aiohttp.ClientSession, sess_ok),
            response=_Sf46DummyResp(),
            iterator=_Sf46GateIter(b""),
            decoder=dec_ok,
            run=run_ok,
            conversation_id="c_a4_ok",
            request_id="r_a4_ok",
            ert_response=ert_ok,
            ert_iterator=_Sf46GateIter(b""),
            mux_queue=asyncio.Queue(),
        )
        await actor_ok._ert_process_inbound_frame(_make_activate_frame("call_a4_ok_1"))
        assert len(ert_ok.sent_frames) == 0

        c_ok = _RobinSteerFakeOpenClient(
            credentials=[cred],
            backend=_m_ve_core_config.GEMINI_BACKEND_ROBIN,
            opened_stream=_RobinSteerFakeOpenedStream.build(
                frame=b"",
                session=next_sess_ok,
                response=next_resp_ok,
                access_token="tok_a4",
                mux_queue=asyncio.Queue(),
            ),
        )
        ls_ok = c_ok._StreamLoopState(
            spec=spec,
            base_payload={"_ve_session_id": "sk_a4_ok"},
            messages=[{"role": "user", "content": "hi"}],
            request=None,
            completion_id="cmpl_a4_ok",
            created_ts=1,
            session_key="sk_a4_ok",
            boot_key="sk_a4_ok",
            full_key="",
            robin_tools=[],
            has_robin_tools=True,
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
        att_ok = _m_ve_gemini_robin_state._RobinAttemptContext(
            attempt_index=0,
            actor=actor_ok,
            decoder=dec_ok,
            run=run_ok,
            session_id="sk_a4_ok",
            session_key="sk_a4_ok",
            boot_key="sk_a4_ok",
            full_key="",
            messages=[{"role": "user", "content": "hi"}],
        )
        try:
            async for _ in c_ok._consume_robin_attempt_events(ls_ok, att_ok):
                pass
            assert run_ok.superseded_by_steer is True
            assert actor_ok.ert_response is None
            assert ls_ok.next_attempt is not None
            assert ls_ok.next_attempt.actor.ert_response is ert_ok
            assert len(ert_ok.sent_frames) == 1
            wid_ok, payload_ok = _decode_ack_frame(ert_ok.sent_frames[0])
            assert wid_ok == "call_a4_ok_1"
            assert (
                payload_ok.get("status")
                == _m_ve_gemini_common_models.GEMINI_ROBIN_VEH_STEER_STATUS_OK
            )
            assert run_ok.veh_mention_steer_count == 1
            assert run_ok.steer_pending is False
        finally:
            if ls_ok.next_attempt is not None:
                if ls_ok.next_attempt.steer_done_event is not None:
                    ls_ok.next_attempt.steer_done_event.set()
                if (
                    ls_ok.next_attempt.steer_drain_task is not None
                    and not ls_ok.next_attempt.steer_drain_task.done()
                ):
                    ls_ok.next_attempt.steer_drain_task.cancel()
                    await asyncio.gather(
                        ls_ok.next_attempt.steer_drain_task, return_exceptions=True
                    )
                _m_ve_gemini_robin_state._robin_unregister_active_run(
                    ls_ok.next_attempt.run.run_id, record_ended=False
                )

        # Case 2c: detach_ert_channel_for_handover succeeds (actor.ert_response -> None),
        # then a post-handover step fails before OK is sent -> ERROR ACK is still delivered
        # via h_ert_resp, then h_ert_resp and next_opened are released with zero residue.
        run_c2c = _m_ve_gemini_robin_projectors._RobinRunState(
            run_id="run_a4_c2c",
            session_key="sk_a4_c2c",
            client_session_id="sk_a4_c2c",
            principal_id=_SF46_CRED_ID,
            conversation_id="c_a4_c2c",
            request_id="r_a4_c2c",
            relay_enabled=True,
        )
        dec_c2c = _m_ve_gemini_robin_stream_decoder._RobinStreamDecoder(
            "cmpl_a4_c2c", 1, spec.public_id, run=run_c2c
        )
        ert_c2c = _WritableErtResp()
        sess_c2c = _Sf46DummySession()
        next_sess_c2c = _Sf46DummySession()
        next_resp_c2c = _Sf46DummyResp()
        actor_c2c = _m_ve_gemini_robin_actor._RobinRunActor(
            session_id="sk_a4_c2c",
            session_key="sk_a4_c2c",
            boot_key="sk_a4_c2c",
            full_key="",
            http_session=cast(aiohttp.ClientSession, sess_c2c),
            response=_Sf46DummyResp(),
            iterator=_Sf46GateIter(b""),
            decoder=dec_c2c,
            run=run_c2c,
            conversation_id="c_a4_c2c",
            request_id="r_a4_c2c",
            ert_response=ert_c2c,
            ert_iterator=_Sf46GateIter(b""),
            mux_queue=asyncio.Queue(),
        )
        await actor_c2c._ert_process_inbound_frame(
            _make_activate_frame("call_a4_c2c_1")
        )
        assert len(ert_c2c.sent_frames) == 0

        c_c2c = _RobinSteerFakeOpenClient(
            credentials=[cred],
            backend=_m_ve_core_config.GEMINI_BACKEND_ROBIN,
            opened_stream=_RobinSteerFakeOpenedStream.build(
                frame=b"",
                session=next_sess_c2c,
                response=next_resp_c2c,
                access_token="tok_a4",
                mux_queue=asyncio.Queue(),
            ),
            fail_reconcile_exc=RuntimeError("post_handover_boom"),
        )
        ls_c2c = c_c2c._StreamLoopState(
            spec=spec,
            base_payload={"_ve_session_id": "sk_a4_c2c"},
            messages=[{"role": "user", "content": "hi"}],
            request=None,
            completion_id="cmpl_a4_c2c",
            created_ts=1,
            session_key="sk_a4_c2c",
            boot_key="sk_a4_c2c",
            full_key="",
            robin_tools=[],
            has_robin_tools=True,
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
        att_c2c = _m_ve_gemini_robin_state._RobinAttemptContext(
            attempt_index=0,
            actor=actor_c2c,
            decoder=dec_c2c,
            run=run_c2c,
            session_id="sk_a4_c2c",
            session_key="sk_a4_c2c",
            boot_key="sk_a4_c2c",
            full_key="",
            messages=[{"role": "user", "content": "hi"}],
        )
        caught_c2c = False
        try:
            async for _ in c_c2c._consume_robin_attempt_events(ls_c2c, att_c2c):
                pass
        except RuntimeError as exc_c2c:
            assert "post_handover_boom" in str(exc_c2c)
            caught_c2c = True
        assert caught_c2c
        assert actor_c2c.ert_response is None
        assert len(ert_c2c.sent_frames) == 1
        wid_c2c, payload_c2c = _decode_ack_frame(ert_c2c.sent_frames[0])
        assert wid_c2c == "call_a4_c2c_1"
        assert (
            payload_c2c.get("status")
            == _m_ve_gemini_common_models.GEMINI_ROBIN_VEH_STEER_STATUS_ERROR
        )
        assert run_c2c.veh_mention_steer_count == 0
        assert run_c2c.steer_pending is False
        assert ert_c2c.released is True
        assert next_resp_c2c.released is True
        assert next_sess_c2c.closed is True
        assert not any(
            r.session_key == "sk_a4_c2c"
            for r in _m_ve_gemini_robin_state._ROBIN_ACTIVE_RUNS.values()
        )

        # Case 3: external steer_pending=True -> internal steer is skipped and emits error ACK without clearing external steer_pending
        run_ext = _m_ve_gemini_robin_projectors._RobinRunState(
            run_id="run_a4_ext",
            session_key="sk_a4_ext",
            client_session_id="sk_a4_ext",
            principal_id=_SF46_CRED_ID,
            conversation_id="c_a4_ext",
            request_id="r_a4_ext",
            relay_enabled=True,
            veh_mention_steer_count=1,
        )
        run_ext.steer_pending = True
        dec_ext = _m_ve_gemini_robin_stream_decoder._RobinStreamDecoder(
            "cmpl_a4_ext", 1, spec.public_id, run=run_ext
        )
        ert_ext = _WritableErtResp()
        actor_ext = _m_ve_gemini_robin_actor._RobinRunActor(
            session_id="sk_a4_ext",
            session_key="sk_a4_ext",
            boot_key="sk_a4_ext",
            full_key="",
            http_session=cast(aiohttp.ClientSession, _Sf46DummySession()),
            response=_Sf46DummyResp(),
            iterator=_Sf46GateIter(b""),
            decoder=dec_ext,
            run=run_ext,
            conversation_id="c_a4_ext",
            request_id="r_a4_ext",
            ert_response=ert_ext,
            mux_queue=asyncio.Queue(),
        )
        await actor_ext.mux_queue.put(
            (
                _m_ve_gemini_common_models.GEMINI_ROBIN_INTERNAL_VEH_STEER_EVENT,
                {
                    "conv_id": "c_a4_ext",
                    "active_req_id": "r_a4_ext",
                    "fallback_ert_chunks": [],
                    "wire_call_id": "call_a4_ext_1",
                    "wire_call_id_present": True,
                },
            )
        )
        await actor_ext.mux_queue.put(("pq_eof", None))
        att_ext = _m_ve_gemini_robin_state._RobinAttemptContext(
            attempt_index=0,
            actor=actor_ext,
            decoder=dec_ext,
            run=run_ext,
            session_id="sk_a4_ext",
            session_key="sk_a4_ext",
            boot_key="sk_a4_ext",
            full_key="",
            messages=[{"role": "user", "content": "hi"}],
        )
        async for _ in c_fail._consume_robin_attempt_events(ls_fail, att_ext):
            pass
        assert len(ert_ext.sent_frames) == 1
        wid_ext, payload_ext = _decode_ack_frame(ert_ext.sent_frames[0])
        assert wid_ext == "call_a4_ext_1"
        assert (
            payload_ext.get("status")
            == _m_ve_gemini_common_models.GEMINI_ROBIN_VEH_STEER_STATUS_ERROR
        )
        assert run_ext.steer_pending is True

        # Case 4: empty wire_call_id with wire_call_id_present=False still sends ACK
        run_noid = _m_ve_gemini_robin_projectors._RobinRunState(
            run_id="run_a4_noid",
            session_key="sk_a4_noid",
            client_session_id="sk_a4_noid",
            principal_id=_SF46_CRED_ID,
            conversation_id="c_a4_noid",
            request_id="r_a4_noid",
            relay_enabled=True,
            veh_mention_steer_count=1,
        )
        dec_noid = _m_ve_gemini_robin_stream_decoder._RobinStreamDecoder(
            "cmpl_a4_noid", 1, spec.public_id, run=run_noid
        )
        ert_noid = _WritableErtResp()
        actor_noid = _m_ve_gemini_robin_actor._RobinRunActor(
            session_id="sk_a4_noid",
            session_key="sk_a4_noid",
            boot_key="sk_a4_noid",
            full_key="",
            http_session=cast(aiohttp.ClientSession, _Sf46DummySession()),
            response=_Sf46DummyResp(),
            iterator=_Sf46GateIter(b""),
            decoder=dec_noid,
            run=run_noid,
            conversation_id="c_a4_noid",
            request_id="r_a4_noid",
            ert_response=ert_noid,
            mux_queue=asyncio.Queue(),
        )
        await actor_noid.mux_queue.put(
            (
                _m_ve_gemini_common_models.GEMINI_ROBIN_INTERNAL_VEH_STEER_EVENT,
                {
                    "conv_id": "c_a4_noid",
                    "active_req_id": "r_a4_noid",
                    "fallback_ert_chunks": [],
                    "wire_call_id": "",
                    "wire_call_id_present": False,
                },
            )
        )
        await actor_noid.mux_queue.put(("pq_eof", None))
        att_noid = _m_ve_gemini_robin_state._RobinAttemptContext(
            attempt_index=0,
            actor=actor_noid,
            decoder=dec_noid,
            run=run_noid,
            session_id="sk_a4_noid",
            session_key="sk_a4_noid",
            boot_key="sk_a4_noid",
            full_key="",
            messages=[{"role": "user", "content": "hi"}],
        )
        async for _ in c_fail._consume_robin_attempt_events(ls_fail, att_noid):
            pass
        assert len(ert_noid.sent_frames) == 1
        wid_noid, payload_noid = _decode_ack_frame(ert_noid.sent_frames[0])
        assert wid_noid == ""
        assert (
            payload_noid.get("status")
            == _m_ve_gemini_common_models.GEMINI_ROBIN_VEH_STEER_STATUS_ERROR
        )

        # Case 5: pre_open_failed deferred_cb_pre closes attempt -> breaks event loop immediately
        #         without replaying fallback_ert_chunks.
        run_c5 = _m_ve_gemini_robin_projectors._RobinRunState(
            run_id="run_a4_c5_closed",
            session_key="sk_a4_c5",
            client_session_id="sk_a4_c5",
            principal_id=_SF46_CRED_ID,
            conversation_id="c_a4_c5",
            request_id="r_a4_c5",
            relay_enabled=True,
            veh_mention_steer_count=1,
        )
        dec_c5 = _m_ve_gemini_robin_stream_decoder._RobinStreamDecoder(
            "cmpl_a4_c5", 1, spec.public_id, run=run_c5
        )
        ert_c5 = _WritableErtResp()
        actor_c5 = _m_ve_gemini_robin_actor._RobinRunActor(
            session_id="sk_a4_c5",
            session_key="sk_a4_c5",
            boot_key="sk_a4_c5",
            full_key="",
            http_session=cast(aiohttp.ClientSession, _Sf46DummySession()),
            response=_Sf46DummyResp(),
            iterator=_Sf46GateIter(b""),
            decoder=dec_c5,
            run=run_c5,
            conversation_id="c_a4_c5",
            request_id="r_a4_c5",
            ert_response=ert_c5,
            mux_queue=asyncio.Queue(),
        )
        att_c5 = _m_ve_gemini_robin_state._RobinAttemptContext(
            attempt_index=0,
            actor=actor_c5,
            decoder=dec_c5,
            run=run_c5,
            session_id="sk_a4_c5",
            session_key="sk_a4_c5",
            boot_key="sk_a4_c5",
            full_key="",
            messages=[{"role": "user", "content": "hi"}],
        )

        async def _close_att_c5() -> None:
            att_c5.actor_closed = True

        run_c5.deferred_cleanup_callback = _close_att_c5
        ls_c5 = _m_ve_gemini_robin_client.GeminiHTTPClient._StreamLoopState(
            spec=spec,
            base_payload={"_ve_session_id": "sk_a4_c5"},
            messages=[{"role": "user", "content": "hi"}],
            request=None,
            completion_id="cmpl_a4_c5",
            created_ts=1,
            session_key="sk_a4_c5",
            boot_key="sk_a4_c5",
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
        await actor_c5.mux_queue.put(
            (
                _m_ve_gemini_common_models.GEMINI_ROBIN_INTERNAL_VEH_STEER_EVENT,
                {
                    "conv_id": "c_a4_c5",
                    "active_req_id": "r_a4_c5",
                    "fallback_ert_chunks": [
                        {"choices": [{"delta": {"content": "fb"}}]}
                    ],
                    "wire_call_id": "call_a4_c5_1",
                    "wire_call_id_present": True,
                },
            )
        )
        await actor_c5.mux_queue.put(("pq_eof", None))
        c5_emitted: list[bytes] = []
        async for chunk_c5 in c_fail._consume_robin_attempt_events(ls_c5, att_c5):
            c5_emitted.append(chunk_c5)
        assert ls_c5.event_loop_break is True
        assert att_c5.actor_closed is True
        assert not c5_emitted
        assert run_c5.steer_pending is False

        # Case 6: Internal VEH steer CancelledError after _open_stream succeeds ->
        #         pre-bound next_run is unregistered, old run Relay binding is restored,
        #         next_opened is closed, and steer_pending is reset.
        run_c6 = _m_ve_gemini_robin_projectors._RobinRunState(
            run_id="run_a4_c6_cancel",
            session_key="sk_a4_c6",
            client_session_id="sk_a4_c6",
            principal_id=_SF46_CRED_ID,
            conversation_id="c_a4_c6",
            request_id="r_a4_c6",
            relay_enabled=True,
            veh_mention_steer_count=1,
            dsh_tools=[{"type": "function", "function": {"name": "bash"}}],
            execution_state="RUNNING",
        )
        dec_c6 = _m_ve_gemini_robin_stream_decoder._RobinStreamDecoder(
            "cmpl_a4_c6", 1, spec.public_id, run=run_c6
        )

        ert_c6 = _RobinSteerFakeErtResp(
            fail_send_exc=asyncio.CancelledError("simulated cancel mid-ack")
        )
        actor_c6 = _m_ve_gemini_robin_actor._RobinRunActor(
            session_id="sk_a4_c6",
            session_key="sk_a4_c6",
            boot_key="sk_a4_c6",
            full_key="",
            http_session=cast(aiohttp.ClientSession, _Sf46DummySession()),
            response=_Sf46DummyResp(),
            iterator=_Sf46GateIter(b""),
            decoder=dec_c6,
            run=run_c6,
            conversation_id="c_a4_c6",
            request_id="r_a4_c6",
            ert_response=ert_c6,
            mux_queue=asyncio.Queue(),
        )
        next_sess_c6 = _Sf46DummySession()
        next_resp_c6 = _Sf46DummyResp()

        relay_run_on_rollback: list[object] = []

        def _record_relay_on_aclose(
            opened: _m_ve_gemini_robin_actor._GeminiOpenedStream | None,
            skip_ert_resp: object | None,
        ) -> None:
            _ = (opened, skip_ert_resp)
            relay_run_on_rollback.append(
                _m_ve_gemini_robin_relay_client._relay_active_run()
            )

        cred_c6 = _m_ve_gemini_common_models.GeminiOAuthCredential(
            credential_id=_SF46_CRED_ID,
            auth_method="gemini_app",
            access_token="tok_c6",
        )
        c_c6 = _RobinSteerFakeOpenClient(
            credentials=[cred_c6],
            backend=_m_ve_core_config.GEMINI_BACKEND_ROBIN,
            opened_stream=_RobinSteerFakeOpenedStream.build(
                frame=b"",
                session=next_sess_c6,
                response=next_resp_c6,
                access_token="tok_c6",
            ),
            on_aclose_opened_stream=_record_relay_on_aclose,
        )
        ls_c6 = _m_ve_gemini_robin_client.GeminiHTTPClient._StreamLoopState(
            spec=spec,
            base_payload={"_ve_session_id": "sk_a4_c6"},
            messages=[{"role": "user", "content": "hi"}],
            request=None,
            completion_id="cmpl_a4_c6",
            created_ts=1,
            session_key="sk_a4_c6",
            boot_key="sk_a4_c6",
            full_key="",
            robin_tools=[{"type": "function", "function": {"name": "bash"}}],
            has_robin_tools=True,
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
        att_c6 = _m_ve_gemini_robin_state._RobinAttemptContext(
            attempt_index=0,
            actor=actor_c6,
            decoder=dec_c6,
            run=run_c6,
            session_id="sk_a4_c6",
            session_key="sk_a4_c6",
            boot_key="sk_a4_c6",
            full_key="",
            messages=[{"role": "user", "content": "hi"}],
        )
        _m_ve_gemini_robin_state._robin_register_active_run(run_c6)
        _m_ve_gemini_robin_relay_client._relay_bind_active_run(run_c6, actor_c6)
        await actor_c6.mux_queue.put(
            (
                _m_ve_gemini_common_models.GEMINI_ROBIN_INTERNAL_VEH_STEER_EVENT,
                {
                    "conv_id": "c_a4_c6",
                    "active_req_id": "r_a4_c6",
                    "fallback_ert_chunks": [],
                    "wire_call_id": "call_a4_c6_1",
                    "wire_call_id_present": True,
                },
            )
        )
        got_c6_cancel = False
        try:
            async for _ in c_c6._consume_robin_attempt_events(ls_c6, att_c6):
                pass
        except asyncio.CancelledError:
            got_c6_cancel = True
        finally:
            final_relay_run = _m_ve_gemini_robin_relay_client._relay_active_run()
            _m_ve_gemini_robin_relay_client._relay_clear_active_run(run_c6)
            _m_ve_gemini_robin_state._robin_unregister_active_run(
                run_c6.run_id, record_ended=False
            )
        assert got_c6_cancel is True
        assert relay_run_on_rollback == [run_c6]
        assert final_relay_run is run_c6
        assert next_sess_c6.closed is True
        assert next_resp_c6.released is True
        assert run_c6.steer_pending is False

    asyncio.run(_run())


@selftest("gemini.robin", inline=True)
def test_robin_internal_veh_steer_ack_before_drain_and_bounded_cancel_reclaim() -> None:
    """BUG_REPRO (P2-2): internal VEH steer orchestration sends OK ACK before drain starts, and post-ACK rollback cancels/reclaims drain and resets actor_closed."""

    async def _run() -> None:
        spec = _m_ve_gemini_common_models.GeminiModelSpec.from_public_id(
            "gemini:app/gemini-4-neon"
        )
        assert spec is not None
        fake_cred = _m_ve_gemini_common_models.GeminiOAuthCredential(
            credential_id=_SF46_CRED_ID,
            auth_method="gemini_app",
            access_token="tok_p22",
            refresh_token="rt_p22",
            expiry=time.time() + 3600,
        )

        def _decode_ack_status(frame: bytes) -> tuple[str, dict[str, object]]:
            raw = frame[5:] if len(frame) >= 5 and frame[0] == 0 else frame
            outer = _sf46_decode_fields(raw)
            f2_list = outer.get(2) or []
            assert f2_list and isinstance(f2_list[0][1], bytes)
            inner = _sf46_decode_fields(f2_list[0][1])
            resp_list = inner.get(1) or []
            assert resp_list and isinstance(resp_list[0][1], bytes)
            fr = _sf46_decode_fields(resp_list[0][1])
            wid = ""
            if fr.get(2) and isinstance(fr[2][0][1], bytes):
                wid = fr[2][0][1].decode("utf-8", errors="replace")
            st_list = fr.get(3) or []
            assert st_list and isinstance(st_list[0][1], bytes)
            return wid, _m_ve_gemini_common_protobuf._pb_decode_struct(st_list[0][1])

        orig_drain = _ve_get_global("_drain_and_close_superseded_actor")

        # --- Part A: production _consume_robin_attempt_events sends real OK ACK strictly before drain task starts ---
        timeline_a: list[str] = []
        drain_started_a = asyncio.Event()
        drain_release_a = asyncio.Event()
        prev_ev_a = asyncio.Event()

        run_a = _m_ve_gemini_robin_projectors._RobinRunState(
            run_id="run_p22_a_01",
            session_key="sk_p22_a_01",
            client_session_id="sid_p22_a_01",
            principal_id=_SF46_CRED_ID,
            conversation_id="c_p22_a_01",
            request_id="r_p22_a_01",
            response_id="rc_p22_a_01",
            execution_state="RUNNING",
            relay_enabled=True,
        )
        dec_a = _m_ve_gemini_robin_stream_decoder._RobinStreamDecoder(
            completion_id="cmpl_p22_a",
            created=1,
            model_id=spec.public_id,
            run=run_a,
        )
        dec_a.conversation_id = "c_p22_a_01"
        dec_a.request_id = "r_p22_a_01"
        dec_a.response_id = "rc_p22_a_01"

        async def _on_ack_send_a(frames: list[bytes]) -> None:
            _ = frames
            timeline_a.append("ack_ok_send")
            assert run_a.superseded_by_steer is False
            assert prev_ev_a.is_set() is False
            assert not drain_started_a.is_set()
            await asyncio.sleep(0)

        ert_a = _RobinSteerFakeErtResp(on_send_frames=_on_ack_send_a)
        actor_a = _m_ve_gemini_robin_actor._RobinRunActor(
            session_id="sid_p22_a_01",
            session_key="sk_p22_a_01",
            boot_key="sk_p22_a_01",
            full_key="",
            http_session=cast(aiohttp.ClientSession, _Sf46DummySession()),
            response=_Sf46DummyResp(),
            iterator=_Sf46GateIter(b""),
            decoder=dec_a,
            run=run_a,
            conversation_id="c_p22_a_01",
            request_id="r_p22_a_01",
            response_id="rc_p22_a_01",
            ert_response=ert_a,
            ert_iterator=_Sf46GateIter(b""),
            mux_queue=asyncio.Queue(),
            credential_id=_SF46_CRED_ID,
            access_token="tok_p22",
            device_id=_SF46_DEVICE_ID,
            has_robin_tools=True,
        )
        next_sess_a = _Sf46DummySession()
        next_resp_a = _Sf46DummyResp()
        client_a = _RobinSteerFakeOpenClient(
            credentials=[fake_cred],
            backend=_m_ve_core_config.GEMINI_BACKEND_ROBIN,
            opened_stream=_RobinSteerFakeOpenedStream.build(
                frame=_sf46_build_completed_pq_frame(
                    "c_p22_a_01", "r_p22_a_next", "rc_p22_a_next", "ok"
                ),
                session=next_sess_a,
                response=next_resp_a,
                access_token="tok_p22",
                mux_queue=asyncio.Queue(),
            ),
        )
        ls_a = client_a._StreamLoopState(
            spec=spec,
            base_payload={"_ve_session_id": "sid_p22_a_01"},
            messages=[{"role": "user", "content": "hi"}],
            request=None,
            completion_id="cmpl_p22_a",
            created_ts=1,
            session_key="sk_p22_a_01",
            boot_key="sk_p22_a_01",
            full_key="",
            robin_tools=[],
            has_robin_tools=True,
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
            session_id="sid_p22_a_01",
            session_key="sk_p22_a_01",
            boot_key="sk_p22_a_01",
            full_key="",
            messages=[{"role": "user", "content": "hi"}],
            steer_done_event=prev_ev_a,
        )

        async def _fake_drain_a(
            actor: object,
            done_ev: asyncio.Event | None = None,
        ) -> None:
            _ = (actor, done_ev)
            timeline_a.append("drain_start")
            drain_started_a.set()
            await drain_release_a.wait()

        _ve_patch_global("_drain_and_close_superseded_actor", _fake_drain_a)
        _m_ve_gemini_robin_state._robin_register_active_run(run_a)
        await actor_a.mux_queue.put(
            (
                _m_ve_gemini_common_models.GEMINI_ROBIN_INTERNAL_VEH_STEER_EVENT,
                {
                    "conv_id": "c_p22_a_01",
                    "active_req_id": "r_p22_a_01",
                    "fallback_ert_chunks": [],
                    "wire_call_id": "call_p22_a_1",
                    "wire_call_id_present": True,
                },
            )
        )
        try:
            async for _ in client_a._consume_robin_attempt_events(ls_a, att_a):
                pass
            assert len(ert_a.sent_frames) == 1
            wid_a, payload_a = _decode_ack_status(ert_a.sent_frames[0])
            assert wid_a == "call_p22_a_1"
            assert (
                payload_a.get("status")
                == _m_ve_gemini_common_models.GEMINI_ROBIN_VEH_STEER_STATUS_OK
            )
            assert run_a.superseded_by_steer is True
            assert att_a.actor_closed is True
            assert prev_ev_a.is_set() is True
            assert ls_a.next_attempt is not None
            assert ls_a.next_attempt.steer_drain_task is not None
            await asyncio.wait_for(drain_started_a.wait(), timeout=2.0)
            assert timeline_a[:2] == ["ack_ok_send", "drain_start"]
        finally:
            drain_release_a.set()
            if (
                ls_a.next_attempt is not None
                and ls_a.next_attempt.steer_drain_task is not None
            ):
                await asyncio.wait_for(
                    asyncio.gather(
                        ls_a.next_attempt.steer_drain_task, return_exceptions=True
                    ),
                    timeout=2.0,
                )
            if ls_a.next_attempt is not None:
                _m_ve_gemini_robin_relay_client._relay_clear_active_run(
                    ls_a.next_attempt.run
                )
                _m_ve_gemini_robin_state._robin_unregister_active_run(
                    ls_a.next_attempt.run.run_id, record_ended=False
                )
            _m_ve_gemini_robin_state._robin_unregister_active_run(
                run_a.run_id, record_ended=False
            )
            _ve_patch_global("_drain_and_close_superseded_actor", orig_drain)

        # --- Part B: post-ACK exception enters production rollback block, cancels & bounded-reclaims drain, resets actor_closed ---
        drain_started_b = asyncio.Event()
        drain_release_b = asyncio.Event()
        drain_cancelled_b = False
        captured_drain_task_b: list[asyncio.Task[None] | None] = [None]
        actor_closed_before_exc: list[bool] = []

        run_b = _m_ve_gemini_robin_projectors._RobinRunState(
            run_id="run_p22_b_01",
            session_key="sk_p22_b_01",
            client_session_id="sid_p22_b_01",
            principal_id=_SF46_CRED_ID,
            conversation_id="c_p22_b_01",
            request_id="r_p22_b_01",
            response_id="rc_p22_b_01",
            execution_state="RUNNING",
            relay_enabled=True,
        )
        dec_b = _m_ve_gemini_robin_stream_decoder._RobinStreamDecoder(
            completion_id="cmpl_p22_b",
            created=1,
            model_id=spec.public_id,
            run=run_b,
        )
        dec_b.conversation_id = "c_p22_b_01"
        dec_b.request_id = "r_p22_b_01"
        dec_b.response_id = "rc_p22_b_01"
        ert_b = _RobinSteerFakeErtResp()
        actor_b = _m_ve_gemini_robin_actor._RobinRunActor(
            session_id="sid_p22_b_01",
            session_key="sk_p22_b_01",
            boot_key="sk_p22_b_01",
            full_key="",
            http_session=cast(aiohttp.ClientSession, _Sf46DummySession()),
            response=_Sf46DummyResp(),
            iterator=_Sf46GateIter(b""),
            decoder=dec_b,
            run=run_b,
            conversation_id="c_p22_b_01",
            request_id="r_p22_b_01",
            response_id="rc_p22_b_01",
            ert_response=ert_b,
            ert_iterator=_Sf46GateIter(b""),
            mux_queue=asyncio.Queue(),
            credential_id=_SF46_CRED_ID,
            access_token="tok_p22",
            device_id=_SF46_DEVICE_ID,
            has_robin_tools=True,
        )
        next_sess_b = _Sf46DummySession()
        next_resp_b = _Sf46DummyResp()

        async def _fake_drain_b(
            actor: object,
            done_ev: asyncio.Event | None = None,
        ) -> None:
            nonlocal drain_cancelled_b
            _ = (actor, done_ev)
            drain_started_b.set()
            try:
                await drain_release_b.wait()
            except asyncio.CancelledError:
                drain_cancelled_b = True
                raise

        async def _capture_before_post_ack_exc(
            commit_res: _m_ve_gemini_robin_client._SteerHandoverCommitResult,
        ) -> None:
            captured_drain_task_b[0] = commit_res.steer_drain_task
            actor_closed_before_exc.append(att_b.actor_closed)
            await asyncio.wait_for(drain_started_b.wait(), timeout=2.0)

        client_b = _RobinSteerFakeOpenClient(
            credentials=[fake_cred],
            backend=_m_ve_core_config.GEMINI_BACKEND_ROBIN,
            opened_stream=_RobinSteerFakeOpenedStream.build(
                frame=b"",
                session=next_sess_b,
                response=next_resp_b,
                access_token="tok_p22",
                mux_queue=asyncio.Queue(),
            ),
            on_after_commit=_capture_before_post_ack_exc,
            fail_after_commit_exc=RuntimeError("post_ack_boom_p22"),
        )
        ls_b = client_b._StreamLoopState(
            spec=spec,
            base_payload={"_ve_session_id": "sid_p22_b_01"},
            messages=[{"role": "user", "content": "hi"}],
            request=None,
            completion_id="cmpl_p22_b",
            created_ts=1,
            session_key="sk_p22_b_01",
            boot_key="sk_p22_b_01",
            full_key="",
            robin_tools=[],
            has_robin_tools=True,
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
        att_b = _m_ve_gemini_robin_state._RobinAttemptContext(
            attempt_index=0,
            actor=actor_b,
            decoder=dec_b,
            run=run_b,
            session_id="sid_p22_b_01",
            session_key="sk_p22_b_01",
            boot_key="sk_p22_b_01",
            full_key="",
            messages=[{"role": "user", "content": "hi"}],
        )
        _ve_patch_global("_drain_and_close_superseded_actor", _fake_drain_b)
        _m_ve_gemini_robin_state._robin_register_active_run(run_b)
        await actor_b.mux_queue.put(
            (
                _m_ve_gemini_common_models.GEMINI_ROBIN_INTERNAL_VEH_STEER_EVENT,
                {
                    "conv_id": "c_p22_b_01",
                    "active_req_id": "r_p22_b_01",
                    "fallback_ert_chunks": [],
                    "wire_call_id": "call_p22_b_1",
                    "wire_call_id_present": True,
                },
            )
        )
        caught_b = False
        try:
            try:
                async for _ in client_b._consume_robin_attempt_events(ls_b, att_b):
                    pass
            except RuntimeError as exc_b:
                if "post_ack_boom_p22" in str(exc_b):
                    caught_b = True
                else:
                    raise
            assert caught_b is True
            assert actor_closed_before_exc == [True]
            # Production rollback block must have cancelled & bounded-awaited drain task without test-side cancel
            drain_task_b = captured_drain_task_b[0]
            assert drain_task_b is not None
            assert drain_task_b.done() is True
            assert drain_cancelled_b is True
            # Production rollback must reset actor_closed and loop state while keeping superseded_by_steer=True (OK ACK already sent)
            assert att_b.actor_closed is False
            assert ls_b.next_attempt is None
            assert ls_b.continue_loop is False
            assert ls_b.event_loop_break is False
            assert run_b.superseded_by_steer is True
            assert len(ert_b.sent_frames) == 1
            wid_b, payload_b = _decode_ack_status(ert_b.sent_frames[0])
            assert wid_b == "call_p22_b_1"
            assert (
                payload_b.get("status")
                == _m_ve_gemini_common_models.GEMINI_ROBIN_VEH_STEER_STATUS_OK
            )
            assert ert_b.released is True
            assert next_resp_b.released is True
            assert next_sess_b.closed is True
            assert [
                r.run_id
                for r in _m_ve_gemini_robin_state._ROBIN_ACTIVE_RUNS.values()
                if r.session_key == "sk_p22_b_01"
            ] == [run_b.run_id]
        finally:
            drain_release_b.set()
            _ve_patch_global("_drain_and_close_superseded_actor", orig_drain)
            _m_ve_gemini_robin_state._robin_unregister_active_run(
                run_b.run_id, record_ended=False
            )

    asyncio.run(_run())


@selftest("gemini.robin", inline=True)
def test_robin_internal_steer_ert_handover_dedup_guard_and_ack_fail() -> None:
    """Rework r1 items 2 & 3: internal steer bypasses external gates, deduplicates ERT identity, clears old write_guard on pre-commit failure, and preserves commit when ACK fails."""

    async def _run() -> None:
        spec = _m_ve_gemini_common_models.GeminiModelSpec.from_public_id(
            "gemini:app/gemini-4-neon"
        )
        assert spec is not None
        fake_cred = _m_ve_gemini_common_models.GeminiOAuthCredential(
            credential_id=_SF46_CRED_ID,
            access_token="tok_r1_23",
            refresh_token="rt_r1_23",
            expiry=time.time() + 3600,
        )
        orig_drain = _ve_get_global("_drain_and_close_superseded_actor")

        async def _noop_drain(
            actor: object, done_ev: asyncio.Event | None = None
        ) -> None:
            _ = actor
            if done_ev is not None:
                done_ev.set()

        def _make_actor(
            run_id: str,
            conv_id: str,
            *,
            has_tools: bool,
            ert_resp: _RobinSteerFakeErtResp,
        ) -> tuple[
            _m_ve_gemini_robin_projectors._RobinRunState,
            _m_ve_gemini_robin_stream_decoder._RobinStreamDecoder,
            _m_ve_gemini_robin_actor._RobinRunActor,
        ]:
            run = _m_ve_gemini_robin_projectors._RobinRunState(
                run_id=run_id,
                session_key=f"sk_{run_id}",
                client_session_id=f"sid_{run_id}",
                principal_id=_SF46_CRED_ID,
                conversation_id=conv_id,
                request_id=f"r_{run_id}",
                response_id=f"rc_{run_id}",
                execution_state="RUNNING",
                relay_enabled=has_tools,
            )
            dec = _m_ve_gemini_robin_stream_decoder._RobinStreamDecoder(
                completion_id=f"cmpl_{run_id}",
                created=1,
                model_id=spec.public_id,
                run=run,
            )
            dec.conversation_id = conv_id
            dec.request_id = f"r_{run_id}"
            dec.response_id = f"rc_{run_id}"
            act = _m_ve_gemini_robin_actor._RobinRunActor(
                session_id=f"sid_{run_id}",
                session_key=f"sk_{run_id}",
                boot_key=f"sk_{run_id}",
                full_key="",
                http_session=cast(aiohttp.ClientSession, _Sf46DummySession()),
                response=_Sf46DummyResp(),
                iterator=_Sf46GateIter(b""),
                decoder=dec,
                run=run,
                conversation_id=conv_id,
                request_id=f"r_{run_id}",
                response_id=f"rc_{run_id}",
                ert_response=ert_resp,
                ert_iterator=_Sf46GateIter(b""),
                mux_queue=asyncio.Queue(),
                credential_id=_SF46_CRED_ID,
                access_token="tok_r1_23",
                device_id=_SF46_DEVICE_ID,
                has_robin_tools=has_tools,
            )
            return run, dec, act

        _ve_patch_global("_drain_and_close_superseded_actor", _noop_drain)
        try:
            # --- Group 1: internal steer bypasses external gates (has_robin_tools=False, is_auxiliary_req=True, old_conv != new_conv) ---
            for tag, has_tools, is_aux, new_conv in (
                ("no_tools", False, False, "c_old_1"),
                ("aux", True, True, "c_old_2"),
                ("diff_conv", True, False, "c_new_3"),
            ):
                ert_g = _RobinSteerFakeErtResp()
                run_g, dec_g, act_g = _make_actor(
                    f"run_r1_gate_{tag}",
                    "c_old_1"
                    if tag == "no_tools"
                    else ("c_old_2" if tag == "aux" else "c_old_3"),
                    has_tools=has_tools,
                    ert_resp=ert_g,
                )
                next_run_g = _m_ve_gemini_robin_projectors._RobinRunState(
                    run_id=f"run_r1_gate_next_{tag}",
                    session_key=run_g.session_key,
                    client_session_id=run_g.client_session_id,
                    principal_id=_SF46_CRED_ID,
                    conversation_id=new_conv,
                    execution_state="RUNNING",
                )
                next_dec_g = _m_ve_gemini_robin_stream_decoder._RobinStreamDecoder(
                    completion_id=f"cmpl_gate_{tag}",
                    created=1,
                    model_id=spec.public_id,
                    run=next_run_g,
                )
                next_dec_g.conversation_id = new_conv
                cli_g = _RobinSteerFakeOpenClient(credentials=[fake_cred])
                res_g = await cli_g._commit_steer_handover(
                    superseded_run=run_g,
                    superseded_actor=act_g,
                    next_run=next_run_g,
                    next_opened=_RobinSteerFakeOpenedStream.build(
                        frame=b"", access_token="tok_r1_23"
                    ),
                    next_decoder=next_dec_g,
                    session_id=run_g.client_session_id,
                    session_key=run_g.session_key,
                    boot_key=run_g.session_key,
                    full_key="",
                    has_robin_tools=has_tools,
                    is_auxiliary_req=is_aux,
                    new_conv_id=new_conv,
                    unconditional_ert_handover=True,
                )
                assert res_g.actor.ert_response is ert_g
                assert res_g.actor.conversation_id == new_conv
                assert act_g._ert_handing_over is True
                assert ert_g.released is False
                if res_g.steer_drain_task is not None:
                    await asyncio.wait_for(
                        asyncio.gather(res_g.steer_drain_task, return_exceptions=True),
                        timeout=2.0,
                    )
                _m_ve_gemini_robin_relay_client._relay_clear_active_run(next_run_g)
                _m_ve_gemini_robin_state._robin_unregister_active_run(
                    next_run_g.run_id, record_ended=False
                )

            # Group 1B: drive production _consume_robin_attempt_events internal VEH steer with has_robin_tools=False & is_auxiliary_req=True
            # so deleting unconditional_ert_handover=True at client.py:6999 fails immediately.
            ert_g1_prod = _RobinSteerFakeErtResp()
            run_g1p, dec_g1p, act_g1p = _make_actor(
                "run_r1_gate_prod_01",
                "c_gate_prod",
                has_tools=False,
                ert_resp=ert_g1_prod,
            )
            cli_g1p = _RobinSteerFakeOpenClient(
                credentials=[fake_cred],
                backend=_m_ve_core_config.GEMINI_BACKEND_ROBIN,
                opened_stream=_RobinSteerFakeOpenedStream.build(
                    frame=b"",
                    access_token="tok_r1_23",
                    mux_queue=asyncio.Queue(),
                ),
            )
            ls_g1p = cli_g1p._StreamLoopState(
                spec=spec,
                base_payload={"_ve_session_id": "sid_run_r1_gate_prod_01"},
                messages=[{"role": "user", "content": "hi"}],
                request=None,
                completion_id="cmpl_g1p",
                created_ts=1,
                session_key=run_g1p.session_key,
                boot_key=run_g1p.session_key,
                full_key="",
                robin_tools=[],
                has_robin_tools=False,
                prompt_context="",
                dsh_sandbox_mode="workspace-write",
                dsh_approval_policy="ask",
                active_principal=_SF46_CRED_ID,
                is_auxiliary_req=True,
                is_compaction_req=False,
                mid_turn_compacted=False,
                tail_human_user_texts=[],
                tail_human_attachments=[],
                idle_reminder_interval=60.0,
                pre_identity_timeout=60.0,
                poll_wait_timeout=0.1,
            )
            att_g1p = _m_ve_gemini_robin_state._RobinAttemptContext(
                attempt_index=0,
                actor=act_g1p,
                decoder=dec_g1p,
                run=run_g1p,
                session_id=run_g1p.client_session_id,
                session_key=run_g1p.session_key,
                boot_key=run_g1p.session_key,
                full_key="",
                messages=[{"role": "user", "content": "hi"}],
            )
            _m_ve_gemini_robin_state._robin_register_active_run(run_g1p)
            await act_g1p.mux_queue.put(
                (
                    _m_ve_gemini_common_models.GEMINI_ROBIN_INTERNAL_VEH_STEER_EVENT,
                    {
                        "conv_id": "c_gate_prod",
                        "active_req_id": run_g1p.request_id,
                        "fallback_ert_chunks": [],
                        "wire_call_id": "call_g1p_1",
                        "wire_call_id_present": True,
                    },
                )
            )
            try:
                async for _ in cli_g1p._consume_robin_attempt_events(ls_g1p, att_g1p):
                    pass
                assert ls_g1p.next_attempt is not None
                assert ls_g1p.next_attempt.actor.ert_response is ert_g1_prod
                assert ls_g1p.next_attempt.actor.conversation_id == "c_gate_prod"
                assert act_g1p._ert_handing_over is True
                if ls_g1p.next_attempt.steer_drain_task is not None:
                    await asyncio.wait_for(
                        asyncio.gather(
                            ls_g1p.next_attempt.steer_drain_task,
                            return_exceptions=True,
                        ),
                        timeout=2.0,
                    )
            finally:
                if ls_g1p.next_attempt is not None:
                    _m_ve_gemini_robin_relay_client._relay_clear_active_run(
                        ls_g1p.next_attempt.run
                    )
                    _m_ve_gemini_robin_state._robin_unregister_active_run(
                        ls_g1p.next_attempt.run.run_id, record_ended=False
                    )
                _m_ve_gemini_robin_state._robin_unregister_active_run(
                    run_g1p.run_id, record_ended=False
                )

            # --- Group 2: redundant ERT identity dedup (is h_ert_resp vs is not) ---
            ert_same = _RobinSteerFakeErtResp()
            run_s, dec_s, act_s = _make_actor(
                "run_r1_same_ert", "c_same", has_tools=True, ert_resp=ert_same
            )
            next_run_s = _m_ve_gemini_robin_projectors._RobinRunState(
                run_id="run_r1_same_ert_next",
                session_key=run_s.session_key,
                client_session_id=run_s.client_session_id,
                principal_id=_SF46_CRED_ID,
                conversation_id="c_same",
                execution_state="RUNNING",
            )
            cli_s = _RobinSteerFakeOpenClient(credentials=[fake_cred])
            res_s = await cli_s._commit_steer_handover(
                superseded_run=run_s,
                superseded_actor=act_s,
                next_run=next_run_s,
                next_opened=_RobinSteerFakeOpenedStream.build(
                    frame=b"", ert_response=ert_same, access_token="tok_r1_23"
                ),
                next_decoder=_m_ve_gemini_robin_stream_decoder._RobinStreamDecoder(
                    completion_id="cmpl_same",
                    created=1,
                    model_id=spec.public_id,
                    run=next_run_s,
                ),
                session_id=run_s.client_session_id,
                session_key=run_s.session_key,
                boot_key=run_s.session_key,
                full_key="",
                has_robin_tools=True,
                is_auxiliary_req=False,
                new_conv_id="c_same",
                unconditional_ert_handover=True,
            )
            assert res_s.released_redundant_ert is False
            assert ert_same.released is False
            if res_s.steer_drain_task is not None:
                await asyncio.wait_for(
                    asyncio.gather(res_s.steer_drain_task, return_exceptions=True),
                    timeout=2.0,
                )
            _m_ve_gemini_robin_relay_client._relay_clear_active_run(next_run_s)
            _m_ve_gemini_robin_state._robin_unregister_active_run(
                next_run_s.run_id, record_ended=False
            )

            ert_old = _RobinSteerFakeErtResp()
            ert_redundant = _RobinSteerFakeErtResp()
            run_d, dec_d, act_d = _make_actor(
                "run_r1_diff_ert", "c_diff", has_tools=True, ert_resp=ert_old
            )
            next_run_d = _m_ve_gemini_robin_projectors._RobinRunState(
                run_id="run_r1_diff_ert_next",
                session_key=run_d.session_key,
                client_session_id=run_d.client_session_id,
                principal_id=_SF46_CRED_ID,
                conversation_id="c_diff",
                execution_state="RUNNING",
            )
            res_d = await cli_s._commit_steer_handover(
                superseded_run=run_d,
                superseded_actor=act_d,
                next_run=next_run_d,
                next_opened=_RobinSteerFakeOpenedStream.build(
                    frame=b"", ert_response=ert_redundant, access_token="tok_r1_23"
                ),
                next_decoder=_m_ve_gemini_robin_stream_decoder._RobinStreamDecoder(
                    completion_id="cmpl_diff",
                    created=1,
                    model_id=spec.public_id,
                    run=next_run_d,
                ),
                session_id=run_d.client_session_id,
                session_key=run_d.session_key,
                boot_key=run_d.session_key,
                full_key="",
                has_robin_tools=True,
                is_auxiliary_req=False,
                new_conv_id="c_diff",
                unconditional_ert_handover=True,
            )
            assert res_d.released_redundant_ert is True
            assert ert_redundant.released is True
            assert ert_old.released is False
            if res_d.steer_drain_task is not None:
                await asyncio.wait_for(
                    asyncio.gather(res_d.steer_drain_task, return_exceptions=True),
                    timeout=2.0,
                )
            _m_ve_gemini_robin_relay_client._relay_clear_active_run(next_run_d)
            _m_ve_gemini_robin_state._robin_unregister_active_run(
                next_run_d.run_id, record_ended=False
            )

            # --- Group 3: pre-commit failure keeps _ert_handing_over=True, clears old write_guard so ERROR ACK sends, releases h_ert_resp once ---
            ert_guard = _RobinSteerFakeErtResp()
            guard_release_calls = 0
            orig_guard_release = ert_guard.release

            def _count_guard_release() -> None:
                nonlocal guard_release_calls
                guard_release_calls += 1
                orig_guard_release()

            release_attr = "release"
            setattr(ert_guard, release_attr, _count_guard_release)
            run_g3, dec_g3, act_g3 = _make_actor(
                "run_r1_guard_01", "c_guard", has_tools=True, ert_resp=ert_guard
            )
            # Bind old actor closing guard: once _ert_handing_over becomes True, _is_ert_closing() is True so send_grpc_frames MUST fail unless production calls set_write_guard(None)
            ert_guard.set_write_guard(lambda: not act_g3._is_ert_closing())
            cli_g3 = _RobinSteerFakeOpenClient(
                credentials=[fake_cred],
                backend=_m_ve_core_config.GEMINI_BACKEND_ROBIN,
                opened_stream=_RobinSteerFakeOpenedStream.build(
                    frame=b"",
                    ert_response=ert_guard,
                    access_token="tok_r1_23",
                    mux_queue=asyncio.Queue(),
                ),
                fail_collect_superseded_exc=RuntimeError("pre_commit_boom_r1"),
            )
            ls_g3 = cli_g3._StreamLoopState(
                spec=spec,
                base_payload={"_ve_session_id": "sid_run_r1_guard_01"},
                messages=[{"role": "user", "content": "hi"}],
                request=None,
                completion_id="cmpl_g3",
                created_ts=1,
                session_key=run_g3.session_key,
                boot_key=run_g3.session_key,
                full_key="",
                robin_tools=[],
                has_robin_tools=True,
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
            att_g3 = _m_ve_gemini_robin_state._RobinAttemptContext(
                attempt_index=0,
                actor=act_g3,
                decoder=dec_g3,
                run=run_g3,
                session_id=run_g3.client_session_id,
                session_key=run_g3.session_key,
                boot_key=run_g3.session_key,
                full_key="",
                messages=[{"role": "user", "content": "hi"}],
            )
            _m_ve_gemini_robin_state._robin_register_active_run(run_g3)
            await act_g3.mux_queue.put(
                (
                    _m_ve_gemini_common_models.GEMINI_ROBIN_INTERNAL_VEH_STEER_EVENT,
                    {
                        "conv_id": "c_guard",
                        "active_req_id": run_g3.request_id,
                        "fallback_ert_chunks": [],
                        "wire_call_id": "call_g3_1",
                        "wire_call_id_present": True,
                    },
                )
            )
            got_g3_exc = False
            try:
                try:
                    async for _ in cli_g3._consume_robin_attempt_events(ls_g3, att_g3):
                        pass
                except RuntimeError as exc_g3:
                    got_g3_exc = "pre_commit_boom_r1" in str(exc_g3)
                    if not got_g3_exc:
                        raise
                assert got_g3_exc is True
                assert act_g3._ert_handing_over is True
                assert len(ert_guard.sent_frames) == 1
                assert guard_release_calls == 1
                assert ert_guard.released is True
            finally:
                _m_ve_gemini_robin_state._robin_unregister_active_run(
                    run_g3.run_id, record_ended=False
                )

            # --- Group 4: ACK silent failure + post-commit exception preserves commit & reclaims drain task ---
            drain_started_g4 = asyncio.Event()
            drain_release_g4 = asyncio.Event()
            drain_cancelled_g4 = False
            captured_drain_g4: list[asyncio.Task[None] | None] = [None]

            async def _fake_drain_g4(
                actor: object, done_ev: asyncio.Event | None = None
            ) -> None:
                nonlocal drain_cancelled_g4
                _ = (actor, done_ev)
                drain_started_g4.set()
                try:
                    await drain_release_g4.wait()
                except asyncio.CancelledError:
                    drain_cancelled_g4 = True
                    raise

            ack_send_attempts_g4 = 0

            def _count_ack_attempt_g4(frames: list[bytes]) -> None:
                nonlocal ack_send_attempts_g4
                _ = frames
                ack_send_attempts_g4 += 1

            _ve_patch_global("_drain_and_close_superseded_actor", _fake_drain_g4)
            ert_g4 = _RobinSteerFakeErtResp(
                on_send_frames=_count_ack_attempt_g4,
                fail_send_exc=RuntimeError("ack_send_silent_fail"),
            )
            run_g4, dec_g4, act_g4 = _make_actor(
                "run_r1_ack_fail_01", "c_ack_fail", has_tools=True, ert_resp=ert_g4
            )
            run_g4.dsh_tools = [{"type": "function", "function": {"name": "read"}}]
            run_g4.veh_mention_steer_count = 1

            async def _capture_g4(
                commit_res: _m_ve_gemini_robin_client._SteerHandoverCommitResult,
            ) -> None:
                captured_drain_g4[0] = commit_res.steer_drain_task
                await asyncio.wait_for(drain_started_g4.wait(), timeout=2.0)

            cli_g4 = _RobinSteerFakeOpenClient(
                credentials=[fake_cred],
                backend=_m_ve_core_config.GEMINI_BACKEND_ROBIN,
                opened_stream=_RobinSteerFakeOpenedStream.build(
                    frame=b"",
                    access_token="tok_r1_23",
                    mux_queue=asyncio.Queue(),
                ),
                on_after_commit=_capture_g4,
                fail_after_commit_exc=RuntimeError("post_commit_boom_g4"),
            )
            ls_g4 = cli_g4._StreamLoopState(
                spec=spec,
                base_payload={"_ve_session_id": "sid_run_r1_ack_fail_01"},
                messages=[{"role": "user", "content": "hi"}],
                request=None,
                completion_id="cmpl_g4",
                created_ts=1,
                session_key=run_g4.session_key,
                boot_key=run_g4.session_key,
                full_key="",
                robin_tools=[{"type": "function", "function": {"name": "read"}}],
                has_robin_tools=True,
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
            att_g4 = _m_ve_gemini_robin_state._RobinAttemptContext(
                attempt_index=0,
                actor=act_g4,
                decoder=dec_g4,
                run=run_g4,
                session_id=run_g4.client_session_id,
                session_key=run_g4.session_key,
                boot_key=run_g4.session_key,
                full_key="",
                messages=[{"role": "user", "content": "hi"}],
            )
            _m_ve_gemini_robin_state._robin_register_active_run(run_g4)
            _m_ve_gemini_robin_relay_client._relay_bind_active_run(run_g4, act_g4)
            await act_g4.mux_queue.put(
                (
                    _m_ve_gemini_common_models.GEMINI_ROBIN_INTERNAL_VEH_STEER_EVENT,
                    {
                        "conv_id": "c_ack_fail",
                        "active_req_id": run_g4.request_id,
                        "fallback_ert_chunks": [],
                        "wire_call_id": "call_g4_1",
                        "wire_call_id_present": True,
                    },
                )
            )
            got_g4_exc = False
            try:
                try:
                    async for _ in cli_g4._consume_robin_attempt_events(ls_g4, att_g4):
                        pass
                except RuntimeError as exc_g4:
                    got_g4_exc = "post_commit_boom_g4" in str(exc_g4)
                    if not got_g4_exc:
                        raise
                assert got_g4_exc is True
                # ACK silently failed, yet handover committed -> must stay committed, keep count=1, NOT rebind old run to relay, and NOT attempt ERROR ACK
                assert run_g4.superseded_by_steer is True
                assert run_g4.veh_mention_steer_count == 1
                assert (
                    run_g4.run_id
                    not in _m_ve_gemini_robin_relay_client._RELAY_ACTIVE_RUNS
                )
                assert ack_send_attempts_g4 == 1
                assert len(ert_g4.sent_frames) == 0
                assert captured_drain_g4[0] is not None
                assert captured_drain_g4[0].done() is True
                assert drain_cancelled_g4 is True
            finally:
                drain_release_g4.set()
                _m_ve_gemini_robin_relay_client._relay_clear_active_run(run_g4)
                _m_ve_gemini_robin_state._robin_unregister_active_run(
                    run_g4.run_id, record_ended=False
                )
        finally:
            _ve_patch_global("_drain_and_close_superseded_actor", orig_drain)

    asyncio.run(_run())

"""Deterministic offline tests for Robin concurrent mid-turn steer (f46.f4) and read_image ERT guardrails."""

from __future__ import annotations

import asyncio
import json
import os
import time
from collections.abc import AsyncGenerator, Mapping
from typing import cast

import aiohttp

import ve.core.config as _m_ve_core_config
import ve.gemini.common.models as _m_ve_gemini_common_models
import ve.gemini.common.protobuf as _m_ve_gemini_common_protobuf
import ve.gemini.common.store as _m_ve_gemini_common_store
import ve.gemini.robin.actor as _m_ve_gemini_robin_actor
import ve.gemini.robin.client as _m_ve_gemini_robin_client
import ve.gemini.robin.h2_mux as _m_ve_gemini_robin_h2_mux
import ve.gemini.robin.payload as _m_ve_gemini_robin_payload
import ve.gemini.robin.projectors as _m_ve_gemini_robin_projectors
import ve.gemini.robin.relay_client as _m_ve_gemini_robin_relay_client
import ve.gemini.robin.relay_peer as _m_ve_gemini_robin_relay_peer
import ve.gemini.robin.state as _m_ve_gemini_robin_state
import ve.gemini.robin.stream_decoder as _m_ve_gemini_robin_stream_decoder
import ve.gemini.robin.tool_ledger as _m_ve_gemini_robin_tool_ledger
from ve.core.paths import _ve_get_global, _ve_patch_global
from ve.testing.registry import selftest

_SF46_PNG_1X1_B64 = "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mNk+A8AAQUBAScY42YAAAAASUVORK5CYII="
_SF46_PNG_DATA_URL = f"data:image/png;base64,{_SF46_PNG_1X1_B64}"
_SF46_CRED_ID = "cred_selftest_steer_f46_01"
_SF46_DEVICE_ID = "00000000-0000-4000-8000-000000000046"


def _sf46_decode_fields(raw: bytes) -> dict[int, list[tuple[int, object]]]:
    """Decode top-level protobuf fields into `{field_no: [(wire_type, value), ...]}`."""
    out: dict[int, list[tuple[int, object]]] = {}
    for fno, wtype, val in _m_ve_gemini_common_protobuf._pb_iter_fields(raw):
        out.setdefault(fno, []).append((wtype, val))
    return out


def _sf46_build_completed_pq_frame(
    conv_id: str,
    req_id: str,
    resp_id: str,
    answer_text: str,
) -> bytes:
    """Build a minimal completed ProcessQuery response frame carrying `(conv_id, req_id, resp_id, answer_text)`."""
    pb_b = _m_ve_gemini_common_protobuf._pb_bytes_field
    pb_v = _m_ve_gemini_common_protobuf._pb_varint_field
    inner_cand = pb_b(1, resp_id) + pb_b(2, pb_b(1, answer_text)) + pb_v(19, 2)
    inner_1003 = pb_b(2, pb_b(1, conv_id) + pb_b(2, req_id)) + pb_b(1, inner_cand)
    frames = [
        pb_b(1003, pb_b(1, inner_1003)),
        pb_b(1006, pb_v(1, 1)),
    ]
    return b"".join(b"\x00" + len(fr).to_bytes(4, "big") + fr for fr in frames)


class _Sf46DummySession:
    """Lightweight aiohttp.ClientSession stand-in tracking close state for zero-leak assertions."""

    def __init__(self) -> None:
        self.closed = False
        self.close_calls = 0

    async def close(self) -> None:
        self.closed = True
        self.close_calls += 1


class _Sf46DummyResp:
    """Lightweight HTTP response stand-in implementing `_RobinErtResponseProtocol`."""

    def __init__(self) -> None:
        self.keep_open = True
        self.released = False
        self._done = False
        self._ended = False
        self._last_data_monotonic = 0.0
        self._write_guard: object | None = None
        self.content = self

    @property
    def is_closed_or_ended(self) -> bool:
        return bool(self._done or self._ended or self.released)

    @property
    def last_data_monotonic(self) -> float:
        return self._last_data_monotonic

    def set_write_guard(self, guard: object) -> None:
        self._write_guard = guard

    def preserve_for_handover(self, enable: bool = True) -> None:
        self.keep_open = bool(enable)

    async def iter_any(self):
        if False:
            yield b""

    def release(self) -> None:
        self.released = True
        self._done = True

    async def arelease(self, *, reset: bool | None = None) -> None:
        _ = reset
        self.release()


class _Sf46GateIter:
    """Async byte-frame iterator gated by an asyncio.Event to control dual-stream interleaving."""

    def __init__(self, frame: bytes, gate: asyncio.Event | None = None) -> None:
        self._frame = frame
        self._gate = gate
        self._sent = False

    def __aiter__(self) -> _Sf46GateIter:
        return self

    async def __anext__(self) -> bytes:
        if self._sent:
            raise StopAsyncIteration
        if self._gate is not None:
            await self._gate.wait()
        self._sent = True
        return self._frame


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

    class _FakeSteerClient(_m_ve_gemini_robin_client.GeminiHTTPClient):
        def __init__(
            self,
            *,
            credentials: list[_m_ve_gemini_common_models.GeminiOAuthCredential],
            steer_sess: _Sf46DummySession,
            steer_frame: bytes,
            gate: asyncio.Event | None,
            opened_sink: list[dict[str, object]],
        ) -> None:
            super().__init__(credentials=credentials)
            self._steer_sess = steer_sess
            self._steer_frame = steer_frame
            self._gate = gate
            self._opened_sink = opened_sink

        async def _open_stream(
            self,
            _spec: _m_ve_gemini_common_models.GeminiModelSpec,
            payload: dict[str, object],
        ) -> tuple[
            _m_ve_gemini_robin_actor._GeminiOpenedStream | None,
            object,
        ]:
            self._opened_sink.append(dict(payload))
            return (
                _m_ve_gemini_robin_actor._GeminiOpenedStream(
                    backend=_m_ve_core_config.GEMINI_BACKEND_ROBIN,
                    session=cast(aiohttp.ClientSession, self._steer_sess),
                    response=_Sf46DummyResp(),
                    prefetched_chunks=[],
                    iterator=_Sf46GateIter(self._steer_frame, gate=self._gate),
                    credential_id=_SF46_CRED_ID,
                    access_token="tok_selftest_steer",
                    device_id=_SF46_DEVICE_ID,
                ),
                None,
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

                assert sess_e.closed is True, (
                    f"superseded session leaked in {early_mode}"
                )
                assert (
                    _m_ve_gemini_robin_state._robin_peek_parked_stream(boot_e) is None
                )
                _m_ve_gemini_robin_state._robin_unregister_active_run(
                    run_e.run_id, record_ended=False
                )

            # --- Case F: Secondary-plan downgrade from CONCURRENT_MID_TURN_STEER -> NEW_CONVERSATION_TURN ---
            for dg_mode in ("with_committed_parent", "without_committed_parent"):
                init_f: list[dict[str, object]] = [
                    {"role": "user", "content": f"Open session {dg_mode}"},
                    {"role": "assistant", "content": "Ready."},
                    {"role": "user", "content": f"Followup {dg_mode}"},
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
            act_u, run_u, sess_u = _make_parked_actor(
                run_id="run_sf46_orig_upgrade",
                session_key=boot_u,
                conv_id="c_sf46_upgrade",
                req_id="r_sf46_orig_upgrade",
                resp_id="rc_sf46_orig_upgrade",
                pending_tool_calls=[],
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
            assert "_ve_robin_attachments" not in up_sink[0]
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
                for k in list(_m_ve_gemini_common_models._ROBIN_SESSION_STATE_CACHE):
                    if _SF46_CRED_ID in k:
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

        class _FakeSf46OAuthStore:
            def is_token_valid(self, token: str) -> bool:
                return token == "tok_sf46_mcp"

        _ve_patch_global("_relay_merged_tool_catalog", _fake_catalog)
        _ve_patch_global("_RELAY_OAUTH_STORE", _FakeSf46OAuthStore())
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

            class _LoopbackResp:
                def __init__(
                    self,
                    writer: asyncio.StreamWriter,
                    chunks: list[bytes] | None = None,
                ) -> None:
                    self._write: asyncio.StreamWriter | None = writer
                    self._done = False
                    self._ended = False
                    self.closed = False
                    self.keep_open = True
                    self._chunks = list(chunks or [])
                    self.content = self
                    self._write_guard: object | None = None
                    self._last_data_monotonic: float = 0.0

                @property
                def is_closed_or_ended(self) -> bool:
                    return bool(self._done or self._ended or self.closed)

                @property
                def last_data_monotonic(self) -> float:
                    return self._last_data_monotonic

                def set_write_guard(self, guard: object) -> None:
                    self._write_guard = guard

                def preserve_for_handover(self, enable: bool = True) -> None:
                    self.keep_open = bool(enable)

                async def iter_any(self):
                    for ch in self._chunks:
                        self._last_data_monotonic = time.monotonic()
                        yield ch
                    await asyncio.sleep(30.0)

                def release(self) -> None:
                    self._done = True
                    self.closed = True
                    w = self._write
                    self._write = None
                    if w is not None:
                        try:
                            w.close()
                        except Exception:
                            pass

                async def arelease(self, *, reset: bool | None = None) -> None:
                    _ = reset
                    w = self._write
                    self.release()
                    if w is not None:
                        try:
                            await asyncio.wait_for(
                                w.wait_closed(),
                                timeout=_m_ve_gemini_common_models._ROBIN_TRANSPORT_CLOSE_TIMEOUT_S,
                            )
                        except Exception:
                            pass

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

                class _CsFakeOpenClient(_m_ve_gemini_robin_client.GeminiHTTPClient):
                    async def _open_stream(
                        self,
                        spec: _m_ve_gemini_common_models.GeminiModelSpec,
                        payload: dict[str, object],
                    ) -> tuple[
                        _m_ve_gemini_robin_actor._GeminiOpenedStream | None,
                        object | None,
                    ]:
                        _ = (spec, payload)
                        opened_cs = _m_ve_gemini_robin_actor._GeminiOpenedStream(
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
                        )
                        return opened_cs, None

                cs_client = _CsFakeOpenClient(
                    credentials=[cs_cred],
                    backend=_m_ve_core_config.GEMINI_BACKEND_ROBIN,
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
    assert len(dec_case.pending_ert_outbound_frames) == 1
    assert (
        _decode_list_mcp_struct(dec_case.pending_ert_outbound_frames[0]).get("status")
        == _m_ve_gemini_common_models.GEMINI_ROBIN_VEH_STEER_STATUS_OK
    )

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

            class _FakeErtResp:
                def __init__(self) -> None:
                    self._done = False
                    self._ended = False
                    self.closed = False
                    self.keep_open = True
                    self.content = self
                    self._write_guard: object | None = None
                    self._last_data_monotonic: float = 0.0
                    self.sent_frames: list[bytes] = []

                @property
                def is_closed_or_ended(self) -> bool:
                    return bool(self._done or self._ended or self.closed)

                @property
                def last_data_monotonic(self) -> float:
                    return self._last_data_monotonic

                def set_write_guard(self, guard: object) -> None:
                    self._write_guard = guard

                def preserve_for_handover(self, enable: bool = True) -> None:
                    self.keep_open = bool(enable)

                async def iter_any(self):
                    await asyncio.sleep(30.0)
                    yield b""

                async def send_grpc_frames(
                    self, frames: list[bytes], **_kw: object
                ) -> None:
                    self.sent_frames.extend(frames)

                def release(self) -> None:
                    self._done = True
                    self.closed = True

                async def arelease(self, *, reset: bool | None = None) -> None:
                    _ = reset
                    self.release()

            ert_resp1 = _FakeErtResp()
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
            assert len(ert_resp1.sent_frames) == 1
            assert (
                _decode_list_mcp_struct(ert_resp1.sent_frames[0]).get("status")
                == _m_ve_gemini_common_models.GEMINI_ROBIN_VEH_STEER_STATUS_OK
            )
            assert actor1.mux_queue.qsize() == 1

            class _SteerFakeOpenClient(_m_ve_gemini_robin_client.GeminiHTTPClient):
                async def _open_stream(
                    self,
                    spec: _m_ve_gemini_common_models.GeminiModelSpec,
                    payload: dict[str, object],
                ) -> tuple[
                    _m_ve_gemini_robin_actor._GeminiOpenedStream | None,
                    object | None,
                ]:
                    _ = spec
                    captured_payloads.append(dict(payload))
                    opened_ns = _m_ve_gemini_robin_actor._GeminiOpenedStream(
                        backend=_m_ve_core_config.GEMINI_BACKEND_ROBIN,
                        session=cast(aiohttp.ClientSession, new_sess),
                        response=_Sf46DummyResp(),
                        prefetched_chunks=[],
                        iterator=_Sf46GateIter(
                            _sf46_build_completed_pq_frame(
                                conv_id,
                                "r_steer_next_01",
                                "rc_steer_next_01",
                                "MCP tools restored",
                            )
                        ),
                        credential_id=_SF46_CRED_ID,
                        access_token="tok_steer_flow",
                        mux_queue=asyncio.Queue(),
                    )
                    return opened_ns, None

            client = _SteerFakeOpenClient(
                credentials=[fake_cred],
                backend=_m_ve_core_config.GEMINI_BACKEND_ROBIN,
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

        class _NeverYieldIter:
            def __aiter__(self) -> _NeverYieldIter:
                return self

            async def __anext__(self) -> bytes:
                await never_gate.wait()
                raise StopAsyncIteration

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
            ert_iterator=_NeverYieldIter(),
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

        class _SlowCancelWriter:
            def close(self) -> None:
                pass

            async def wait_closed(self) -> None:
                nonlocal closed_mux_flag
                closed_mux_flag = True
                await asyncio.sleep(0.05)

        class _FakeLiveMux:
            def __init__(self) -> None:
                self.writer = _SlowCancelWriter()
                self._reader_task = None
                self.closed = False

            def close_nowait(self) -> None:
                self.closed = True

        fake_mux = _FakeLiveMux()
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

        class _ParityOpenClient(_m_ve_gemini_robin_client.GeminiHTTPClient):
            async def _open_stream(
                self,
                spec: _m_ve_gemini_common_models.GeminiModelSpec,
                payload: dict[str, object],
            ) -> tuple[
                _m_ve_gemini_robin_actor._GeminiOpenedStream | None, object | None
            ]:
                _ = (spec, payload)
                return (
                    _m_ve_gemini_robin_actor._GeminiOpenedStream(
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
                    None,
                )

        client_par = _ParityOpenClient(
            credentials=[fake_cred],
            backend=_m_ve_core_config.GEMINI_BACKEND_ROBIN,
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

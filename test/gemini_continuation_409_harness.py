#!/usr/bin/env python3
"""Deterministic offline regression harness for Robin tool-continuation cached flush & 409 guardrails.

Covers:
  BUG_REPRO-1A: Cached TOOL_HANDOFF actor with stale empty PQ frame queued ahead of reconciled
                `ert_chunks` drains the full queue and delivers the cached answer without early break.
  BUG_REPRO-1B: Cached TOOL_HANDOFF actor with multiple `ert_chunks` batches (empty/filtered first,
                answer second) drains past the first batch without early break or 200ms coalesce stall.
  BUG_REPRO-2A: `pq_eof` emits only the undelivered answer suffix (respecting `last_sse_delivered_answer_len`)
                without duplicating `decoder.emitted_answer_text` and with a single outer `finalize()`.
  BUG_REPRO-2B: `pq_eof` emits a non-empty fallback notice when remote finished with zero content and no
                chained follow-up, while staying silent when a chained follow-up or cancellation exists.
  BUG_REPRO-3:  Concurrent subagent parking on a shared `boot_key` does not evict an independent
                remotely-completed `TOOL_HANDOFF` actor holding an unflushed cached reply.
  BUG_REPRO-4:  `_robin_resolve_parked_actor_for_turn(..., pop_matched=False)` is strictly read-only
                when encountering a dead parked actor (no purge or release).
  PRESERVATION-1: True orphaned tool continuation (no parked actor) fails closed with HTTP 409
                  `continuation_stream_missing`.
  PRESERVATION-2: Empty `TERMINAL + FAILED + TOOL_HANDOFF` actor remains classified as dead.
  PRESERVATION-3: `tail_has_aborted_tool` continues to evict the aborted actor and restore parent cursor.
"""

import argparse
import asyncio
import atexit
import json
import os
import shutil
import sys
import tempfile
import time
from collections.abc import AsyncGenerator, Callable
from typing import Any, cast

TMP = tempfile.mkdtemp(prefix="ve_cont_409_harness_")
atexit.register(shutil.rmtree, TMP, ignore_errors=True)
os.environ["VE_GEMINI_STATE_DB"] = os.path.join(TMP, "state.sqlite3")
os.environ["VE_ROBIN_SESSION_CACHE_FILE"] = os.path.join(TMP, "robin_sessions.json")

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)

import voice_edge as ve  # noqa: E402


class _DummyResp:
    def __init__(self) -> None:
        self.keep_open = False
        self.released = False

    def release(self) -> None:
        self.released = True


class _DummySession:
    def __init__(self) -> None:
        self.closed = False

    async def close(self) -> None:
        self.closed = True


def _grpc_frame(payload: bytes) -> bytes:
    return b"\x00" + len(payload).to_bytes(4, "big") + payload


def _pq_empty_frame(
    *,
    conversation_id: str,
    request_id: str,
    response_id: str = "",
) -> bytes:
    candidate = ve._pb_bytes_field(1, response_id) if response_id else b""
    inner = ve._pb_bytes_field(1, candidate)
    ids = ve._pb_bytes_field(1, conversation_id) + ve._pb_bytes_field(2, request_id)
    inner += ve._pb_bytes_field(2, ids)
    return _grpc_frame(ve._pb_bytes_field(1003, ve._pb_bytes_field(1, inner)))


def _pq_answer_frame(
    *,
    answer: str,
    conversation_id: str,
    request_id: str,
    response_id: str,
) -> bytes:
    candidate = (
        ve._pb_bytes_field(1, response_id)
        + ve._pb_bytes_field(2, ve._pb_bytes_field(1, answer))
        + ve._pb_varint_field(19, 2)
    )
    inner = ve._pb_bytes_field(1, candidate)
    ids = ve._pb_bytes_field(1, conversation_id) + ve._pb_bytes_field(2, request_id)
    inner += ve._pb_bytes_field(2, ids)
    return _grpc_frame(ve._pb_bytes_field(1003, ve._pb_bytes_field(1, inner)))


def _make_cred() -> ve.GeminiOAuthCredential:
    return ve.GeminiOAuthCredential(
        credential_id="cred_synth_409",
        refresh_token="rt_synth_409",
        access_token="at_synth_409",
        expiry=9999999999.0,
    )


def _make_spec() -> ve.GeminiModelSpec:
    spec = ve.GeminiModelSpec.from_public_id("gemini:gemini-4-argon")
    assert spec is not None
    return spec


def _make_opened(frames: list[bytes]) -> ve._GeminiOpenedStream:
    async def _gen() -> AsyncGenerator[bytes, None]:
        for frame in frames:
            yield frame

    return ve._GeminiOpenedStream(
        session=cast(Any, _DummySession()),
        response=cast(Any, _DummyResp()),
        backend="robin",
        prefetched_chunks=[],
        iterator=_gen(),
        credential_id="cred_synth_409",
        access_token="at_synth_409",
        server_token="srv_synth_409",
        device_id="dev_synth_409",
        bard_mode_id="mode_synth_409",
        mode_category=ve.GEMINI_ROBIN_MODE_CATEGORY_COMPLEX_TASK,
    )


def _make_tool_messages(
    *,
    user_text: str,
    tool_call_id: str,
    tool_name: str = "wait_agent",
    tool_result: str = '{"timedOut": false}',
    followup_user_text: str = "",
) -> list[Any]:
    msgs: list[Any] = [
        {"role": "user", "content": user_text},
        {
            "role": "assistant",
            "content": "",
            "tool_calls": [
                {
                    "id": tool_call_id,
                    "type": "function",
                    "function": {"name": tool_name, "arguments": "{}"},
                }
            ],
        },
        {
            "role": "tool",
            "tool_call_id": tool_call_id,
            "content": tool_result,
        },
    ]
    if followup_user_text:
        msgs.append({"role": "user", "content": followup_user_text})
    return msgs


def _make_cached_handoff_actor(
    *,
    run_id: str,
    session_id: str,
    session_key: str,
    boot_key: str,
    conv_id: str,
    req_id: str,
    resp_id: str,
    tool_call_id: str,
    spec: ve.GeminiModelSpec,
    initial_messages: list[Any],
    use_mux_resp: bool = False,
) -> ve._RobinRunActor:
    run = ve._RobinRunState(
        run_id=run_id,
        session_key=session_key,
        client_session_id=session_id,
        principal_id="cred_synth_409",
        boot_key=boot_key,
        conversation_id=conv_id,
        request_id=req_id,
        response_id=resp_id,
        execution_state="WAITING_TOOLS",
        attachment_state="TOOL_HANDOFF",
        initial_messages=list(initial_messages),
    )
    inv = ve._RobinToolInvocation(
        invocation_id=f"inv_{tool_call_id}",
        run_id=run.run_id,
        wire_call_id=f"wire_{tool_call_id}",
        wire_call_id_present=True,
        public_tool_call_id=tool_call_id,
        orig_call_name="custom_mcp__synth:wait_agent",
        dsh_tool_name="wait_agent",
        orig_args={},
        adapted_args={},
        source="relay",
        status="DISPATCHED",
    )
    run.tool_ledger.by_public_id[tool_call_id] = inv
    run.relay_mode = True
    dec = ve._RobinStreamDecoder(
        f"chatcmpl-{run_id}", 1700000000, spec.public_id, run=run
    )
    dec.conversation_id = conv_id
    dec.request_id = req_id
    dec.response_id = resp_id
    dec.delivered_tool_call_ids.add(tool_call_id)
    dec.pending_tool_calls = [
        {
            "id": tool_call_id,
            "name": "wait_agent",
            "_source": "relay",
            "_delivery_state": "DELIVERED_TO_DSH",
        }
    ]
    resp_obj: Any = (
        ve._RobinHTTP2Response(200, {}, None, None, None, 1, [], ended=True)
        if use_mux_resp
        else _DummyResp()
    )
    actor = ve._RobinRunActor(
        session_id=session_id,
        session_key=session_key,
        boot_key=boot_key,
        full_key="",
        http_session=cast(Any, _DummySession()),
        response=resp_obj,
        iterator=cast(Any, None),
        decoder=dec,
        run=run,
        credential_id="cred_synth_409",
        conversation_id=conv_id,
        request_id=req_id,
        response_id=resp_id,
        pending_tool_calls=list(dec.pending_tool_calls),
        mux_queue=asyncio.Queue(),
        has_robin_tools=True,
    )
    return actor


async def _collect_sse_events(
    stream_gen: AsyncGenerator[bytes, None],
) -> tuple[str, list[dict[str, Any]], int, int]:
    parts: list[str] = []
    events: list[dict[str, Any]] = []
    stop_count = 0
    done_count = 0
    async for raw_chunk in stream_gen:
        text = raw_chunk.decode("utf-8", errors="replace")
        for line in text.splitlines():
            if not line.startswith("data: "):
                continue
            data_str = line[6:].strip()
            if data_str == "[DONE]":
                done_count += 1
                continue
            obj = json.loads(data_str)
            events.append(obj)
            for ch in obj.get("choices") or []:
                if ch.get("finish_reason") == "stop":
                    stop_count += 1
                delta = ch.get("delta") or {}
                if delta.get("content"):
                    parts.append(str(delta["content"]))
    return "".join(parts), events, stop_count, done_count


def _build_continuation_payload(
    spec: ve.GeminiModelSpec,
    cred: ve.GeminiOAuthCredential,
    msgs: list[Any],
    session_id: str,
) -> dict[str, Any]:
    body: dict[str, Any] = {
        "model": spec.public_id,
        "stream": True,
        "messages": msgs,
        "user": session_id,
    }
    return ve._gemini_base_payload(spec, body, msgs, credential_id=cred.credential_id)


def _bug_repro_1a() -> list[str]:
    async def _run() -> list[str]:
        failures: list[str] = []
        spec = _make_spec()
        cred = _make_cred()
        sid = "sid_synth_repro_1a"
        msgs = _make_tool_messages(
            user_text="repro 1a prompt", tool_call_id="call_synth_repro_1a"
        )
        base_payload = _build_continuation_payload(spec, cred, msgs, sid)
        skey = str(base_payload.get("_ve_session_key") or sid)
        bkey = str(base_payload.get("_ve_boot_key") or skey)
        actor = _make_cached_handoff_actor(
            run_id="run_synth_repro_1a",
            session_id=sid,
            session_key=skey,
            boot_key=bkey,
            conv_id="c_synth_repro_1a",
            req_id="r_synth_repro_1a",
            resp_id="rc_synth_repro_1a",
            tool_call_id="call_synth_repro_1a",
            spec=spec,
            initial_messages=msgs[:1],
        )
        # 1. Queue stale pre-EOF empty PQ frame first
        actor.mux_queue.put_nowait(
            (
                "pq",
                _pq_empty_frame(
                    conversation_id="c_synth_repro_1a",
                    request_id="r_synth_repro_1a",
                ),
            )
        )
        # 2. Simulate ListConversationTurns reconcile mutating decoder state & queueing ert_chunks behind PQ frame
        expected_answer = "Cached final answer recovered after wait_agent reconcile."
        actor.decoder.is_completed = True
        actor.decoder.eod = True
        actor.decoder.response_id = "rc_synth_repro_1a"
        actor.run.answer_projector.update_snapshot(expected_answer)
        actor.run.answer_projector.flush()
        actor.decoder.emitted_answer_text = expected_answer
        rec_chunk = actor.decoder._make_chunk({"content": expected_answer})
        actor.mux_queue.put_nowait(("ert_chunks", [rec_chunk]))
        # 3. Retire via driver finalization
        actor._finalize_parked_or_terminal_from_driver(
            outcome="SUCCEEDED", reason="turn_completed"
        )
        ve._robin_park_stream(sid, actor)
        try:
            provider = ve.GeminiHTTPClient([cred], backend="robin")
            payload = _build_continuation_payload(spec, cred, msgs, sid)
            stream_gen, err_resp = await provider.chat_stream(spec, payload, msgs)
            if err_resp is not None or stream_gen is None:
                failures.append(f"BUG_REPRO-1A: unexpected error response: {err_resp}")
                return failures
            content, _events, stop_count, done_count = await _collect_sse_events(
                stream_gen
            )
            if content != expected_answer:
                failures.append(
                    f"BUG_REPRO-1A: expected cached answer {expected_answer!r}, got {content!r}"
                )
            if stop_count != 1 or done_count != 1:
                failures.append(
                    f"BUG_REPRO-1A: expected single stop/DONE (1, 1), got ({stop_count}, {done_count})"
                )
            sess_row = ve._GEMINI_DSH_STORE.find_session(
                session_key=skey,
                boot_key=bkey,
                principal_id=cred.credential_id,
            )
            saved_resp_id = (
                str(sess_row.get("parent_resp_id") or "")
                if isinstance(sess_row, dict)
                else ""
            )
            if saved_resp_id != "rc_synth_repro_1a":
                failures.append(
                    f"BUG_REPRO-1A: continuation store not updated with rc_synth_repro_1a: {sess_row!r}"
                )
        finally:
            ve._robin_evict_specific_parked_actor(actor)
        return failures

    return asyncio.run(_run())


def _bug_repro_1b() -> list[str]:
    async def _run() -> list[str]:
        failures: list[str] = []
        spec = _make_spec()
        cred = _make_cred()
        sid = "sid_synth_repro_1b"
        msgs = _make_tool_messages(
            user_text="repro 1b prompt", tool_call_id="call_synth_repro_1b"
        )
        base_payload = _build_continuation_payload(spec, cred, msgs, sid)
        skey = str(base_payload.get("_ve_session_key") or sid)
        bkey = str(base_payload.get("_ve_boot_key") or skey)
        actor = _make_cached_handoff_actor(
            run_id="run_synth_repro_1b",
            session_id=sid,
            session_key=skey,
            boot_key=bkey,
            conv_id="c_synth_repro_1b",
            req_id="r_synth_repro_1b",
            resp_id="rc_synth_repro_1b",
            tool_call_id="call_synth_repro_1b",
            spec=spec,
            initial_messages=msgs[:1],
            use_mux_resp=False,
        )
        expected_answer = "Second ert_chunks batch answer after thought first batch."
        actor.decoder.is_completed = True
        actor.decoder.eod = True
        actor.decoder.response_id = "rc_synth_repro_1b"
        actor.run.answer_projector.update_snapshot(expected_answer, final=True)
        actor.run.answer_projector.flush()
        actor.decoder.emitted_answer_text = expected_answer
        thought_chunk = actor.decoder._make_chunk(
            {"reasoning_content": "Internal thought before final answer."}
        )
        answer_chunk = actor.decoder._make_chunk({"content": expected_answer})
        actor.mux_queue.put_nowait(("ert_chunks", [thought_chunk]))
        actor.mux_queue.put_nowait(("ert_chunks", [answer_chunk]))
        actor._finalize_parked_or_terminal_from_driver(
            outcome="SUCCEEDED", reason="turn_completed"
        )
        ve._robin_park_stream(sid, actor)
        try:
            provider = ve.GeminiHTTPClient([cred], backend="robin")
            payload = _build_continuation_payload(spec, cred, msgs, sid)
            t0 = time.monotonic()
            stream_gen, err_resp = await provider.chat_stream(spec, payload, msgs)
            if err_resp is not None or stream_gen is None:
                failures.append(f"BUG_REPRO-1B: unexpected error response: {err_resp}")
                return failures
            content, _events, stop_count, done_count = await _collect_sse_events(
                stream_gen
            )
            elapsed_ms = (time.monotonic() - t0) * 1000.0
            if content != expected_answer:
                failures.append(
                    f"BUG_REPRO-1B: expected {expected_answer!r}, got {content!r}"
                )
            if stop_count != 1 or done_count != 1:
                failures.append(
                    f"BUG_REPRO-1B: expected single stop/DONE (1, 1), got ({stop_count}, {done_count})"
                )
            if elapsed_ms >= 180.0:
                failures.append(
                    f"BUG_REPRO-1B: unexpected stall ({elapsed_ms:.1f}ms >= 180ms)"
                )
        finally:
            ve._robin_evict_specific_parked_actor(actor)

        # Also verify H2/mux response skips the 200ms coalesce wait when pq_pump_task is done/None
        sid_h2 = "sid_synth_repro_1b_h2"
        msgs_h2 = _make_tool_messages(
            user_text="repro 1b h2 prompt", tool_call_id="call_synth_repro_1b_h2"
        )
        base_h2 = _build_continuation_payload(spec, cred, msgs_h2, sid_h2)
        skey_h2 = str(base_h2.get("_ve_session_key") or sid_h2)
        bkey_h2 = str(base_h2.get("_ve_boot_key") or skey_h2)
        actor_h2 = _make_cached_handoff_actor(
            run_id="run_synth_repro_1b_h2",
            session_id=sid_h2,
            session_key=skey_h2,
            boot_key=bkey_h2,
            conv_id="c_synth_repro_1b_h2",
            req_id="r_synth_repro_1b_h2",
            resp_id="rc_synth_repro_1b_h2",
            tool_call_id="call_synth_repro_1b_h2",
            spec=spec,
            initial_messages=msgs_h2[:1],
            use_mux_resp=True,
        )
        actor_h2.decoder.is_completed = True
        actor_h2.decoder.eod = True
        actor_h2.decoder.response_id = "rc_synth_repro_1b_h2"
        actor_h2.run.answer_projector.update_snapshot(expected_answer, final=True)
        actor_h2.run.answer_projector.flush()
        actor_h2.decoder.emitted_answer_text = expected_answer
        actor_h2.mux_queue.put_nowait(
            ("ert_chunks", [actor_h2.decoder._make_chunk({"reasoning_content": "t"})])
        )
        actor_h2.mux_queue.put_nowait(
            ("ert_chunks", [actor_h2.decoder._make_chunk({"content": expected_answer})])
        )
        actor_h2._finalize_parked_or_terminal_from_driver(
            outcome="SUCCEEDED", reason="turn_completed"
        )
        ve._robin_park_stream(sid_h2, actor_h2)
        try:
            provider_h2 = ve.GeminiHTTPClient([cred], backend="robin")
            payload_h2 = _build_continuation_payload(spec, cred, msgs_h2, sid_h2)
            t0_h2 = time.monotonic()
            stream_gen_h2, err_resp_h2 = await provider_h2.chat_stream(
                spec, payload_h2, msgs_h2
            )
            if err_resp_h2 is not None or stream_gen_h2 is None:
                failures.append(f"BUG_REPRO-1B(h2): unexpected error: {err_resp_h2}")
                return failures
            content_h2, _, stop_h2, done_h2 = await _collect_sse_events(stream_gen_h2)
            elapsed_h2 = (time.monotonic() - t0_h2) * 1000.0
            if content_h2 != expected_answer or stop_h2 != 1 or done_h2 != 1:
                failures.append(
                    f"BUG_REPRO-1B(h2): unexpected output ({content_h2!r}, {stop_h2}, {done_h2})"
                )
            if elapsed_h2 >= 180.0:
                failures.append(
                    f"BUG_REPRO-1B(h2): coalesce stall detected ({elapsed_h2:.1f}ms >= 180ms)"
                )
        finally:
            ve._robin_evict_specific_parked_actor(actor_h2)
        return failures

    return asyncio.run(_run())


def _bug_repro_2a() -> list[str]:
    async def _run() -> list[str]:
        failures: list[str] = []
        spec = _make_spec()
        cred = _make_cred()
        sid = "sid_synth_repro_2a"
        msgs = _make_tool_messages(
            user_text="repro 2a prompt", tool_call_id="call_synth_repro_2a"
        )
        base_payload = _build_continuation_payload(spec, cred, msgs, sid)
        skey = str(base_payload.get("_ve_session_key") or sid)
        bkey = str(base_payload.get("_ve_boot_key") or skey)
        actor = _make_cached_handoff_actor(
            run_id="run_synth_repro_2a",
            session_id=sid,
            session_key=skey,
            boot_key=bkey,
            conv_id="c_synth_repro_2a",
            req_id="r_synth_repro_2a",
            resp_id="rc_synth_repro_2a",
            tool_call_id="call_synth_repro_2a",
            spec=spec,
            initial_messages=msgs[:1],
        )
        prefix = "Already delivered prefix. "
        suffix = "Undelivered reconciled suffix."
        full_text = prefix + suffix
        actor.decoder.is_completed = True
        actor.decoder.eod = True
        actor.decoder.response_id = "rc_synth_repro_2a"
        actor.run.answer_projector.update_snapshot(full_text)
        actor.run.answer_projector.flush()
        actor.decoder.emitted_answer_text = full_text
        actor.run.last_sse_delivered_answer_len = len(prefix)
        actor._finalize_parked_or_terminal_from_driver(
            outcome="SUCCEEDED", reason="turn_completed"
        )
        ve._robin_park_stream(sid, actor)
        try:
            provider = ve.GeminiHTTPClient([cred], backend="robin")
            payload = _build_continuation_payload(spec, cred, msgs, sid)
            stream_gen, err_resp = await provider.chat_stream(spec, payload, msgs)
            if err_resp is not None or stream_gen is None:
                failures.append(f"BUG_REPRO-2A: unexpected error response: {err_resp}")
                return failures
            content, _events, stop_count, done_count = await _collect_sse_events(
                stream_gen
            )
            if content != suffix:
                failures.append(
                    f"BUG_REPRO-2A: expected exact undelivered suffix {suffix!r}, got {content!r}"
                )
            if actor.decoder.emitted_answer_text != full_text:
                failures.append(
                    f"BUG_REPRO-2A: emitted_answer_text mutated/duplicated: {actor.decoder.emitted_answer_text!r}"
                )
            delivered_len = getattr(actor.run, "last_sse_delivered_answer_len", -1)
            if delivered_len != len(full_text):
                failures.append(
                    f"BUG_REPRO-2A: expected last_sse_delivered_answer_len={len(full_text)}, got {delivered_len}"
                )
            if stop_count != 1 or done_count != 1:
                failures.append(
                    f"BUG_REPRO-2A: expected single stop/DONE (1, 1), got ({stop_count}, {done_count})"
                )
        finally:
            ve._robin_evict_specific_parked_actor(actor)
        return failures

    return asyncio.run(_run())


def _bug_repro_2b() -> list[str]:
    async def _run() -> list[str]:
        failures: list[str] = []
        spec = _make_spec()
        cred = _make_cred()

        # (i) Zero content + no chained followup -> non-empty fallback notice
        sid_fb = "sid_synth_repro_2b_fb"
        msgs_fb = _make_tool_messages(
            user_text="repro 2b fallback prompt", tool_call_id="call_synth_repro_2b_fb"
        )
        base_fb = _build_continuation_payload(spec, cred, msgs_fb, sid_fb)
        skey_fb = str(base_fb.get("_ve_session_key") or sid_fb)
        bkey_fb = str(base_fb.get("_ve_boot_key") or skey_fb)
        actor_fb = _make_cached_handoff_actor(
            run_id="run_synth_repro_2b_fb",
            session_id=sid_fb,
            session_key=skey_fb,
            boot_key=bkey_fb,
            conv_id="c_synth_repro_2b_fb",
            req_id="r_synth_repro_2b_fb",
            resp_id="rc_synth_repro_2b_fb",
            tool_call_id="call_synth_repro_2b_fb",
            spec=spec,
            initial_messages=msgs_fb[:1],
        )
        actor_fb.decoder.is_completed = True
        actor_fb.decoder.eod = True
        actor_fb.decoder.response_id = "rc_synth_repro_2b_fb"
        actor_fb.decoder.emitted_answer_text = ""
        actor_fb.run.answer_projector.committed_text = ""
        actor_fb._finalize_parked_or_terminal_from_driver(
            outcome="SUCCEEDED", reason="turn_completed"
        )
        ve._robin_park_stream(sid_fb, actor_fb)
        try:
            provider_fb = ve.GeminiHTTPClient([cred], backend="robin")
            payload_fb = _build_continuation_payload(spec, cred, msgs_fb, sid_fb)
            stream_gen, err_resp = await provider_fb.chat_stream(
                spec, payload_fb, msgs_fb
            )
            if err_resp is not None or stream_gen is None:
                failures.append(f"BUG_REPRO-2B(i): unexpected error: {err_resp}")
            else:
                content_fb, _ev, stop_fb, done_fb = await _collect_sse_events(
                    stream_gen
                )
                if not content_fb.strip():
                    failures.append(
                        "BUG_REPRO-2B(i): expected non-empty fallback notice on zero-content completed flush"
                    )
                if actor_fb.decoder.emitted_answer_text != content_fb:
                    failures.append(
                        "BUG_REPRO-2B(i): decoder.emitted_answer_text not updated with fallback text"
                    )
                if getattr(actor_fb.run, "last_sse_delivered_answer_len", 0) != len(
                    content_fb
                ):
                    failures.append(
                        "BUG_REPRO-2B(i): last_sse_delivered_answer_len not updated with fallback length"
                    )
                if stop_fb != 1 or done_fb != 1:
                    failures.append(
                        f"BUG_REPRO-2B(i): expected single stop/DONE (1, 1), got ({stop_fb}, {done_fb})"
                    )
        finally:
            ve._robin_evict_specific_parked_actor(actor_fb)

        # (ii) Chained followup present -> must NOT inject fallback notice before Turn 2
        sid_ch = "sid_synth_repro_2b_chain"
        msgs_ch = _make_tool_messages(
            user_text="repro 2b chain prompt",
            tool_call_id="call_synth_repro_2b_chain",
            followup_user_text="continue with step 2",
        )
        base_ch = _build_continuation_payload(spec, cred, msgs_ch, sid_ch)
        skey_ch = str(base_ch.get("_ve_session_key") or sid_ch)
        bkey_ch = str(base_ch.get("_ve_boot_key") or skey_ch)
        actor_ch = _make_cached_handoff_actor(
            run_id="run_synth_repro_2b_chain",
            session_id=sid_ch,
            session_key=skey_ch,
            boot_key=bkey_ch,
            conv_id="c_synth_repro_2b_chain",
            req_id="r_synth_repro_2b_chain",
            resp_id="rc_synth_repro_2b_chain",
            tool_call_id="call_synth_repro_2b_chain",
            spec=spec,
            initial_messages=msgs_ch[:1],
        )
        actor_ch.decoder.is_completed = True
        actor_ch.decoder.eod = True
        actor_ch.decoder.response_id = "rc_synth_repro_2b_chain"
        actor_ch.decoder.emitted_answer_text = ""
        actor_ch.run.answer_projector.committed_text = ""
        actor_ch._finalize_parked_or_terminal_from_driver(
            outcome="SUCCEEDED", reason="turn_completed"
        )
        ve._robin_park_stream(sid_ch, actor_ch)
        try:
            provider_ch = ve.GeminiHTTPClient([cred], backend="robin")

            async def _open_turn2(
                _spec: Any, _payload: dict[str, Any]
            ) -> tuple[ve._GeminiOpenedStream | None, Any]:
                return (
                    _make_opened(
                        [
                            _pq_answer_frame(
                                answer="Turn 2 chained answer.",
                                conversation_id="c_synth_repro_2b_chain",
                                request_id="r_synth_repro_2b_chain_2",
                                response_id="rc_synth_repro_2b_chain_2",
                            ),
                            _grpc_frame(
                                ve._pb_bytes_field(1006, ve._pb_varint_field(1, 1))
                            ),
                        ]
                    ),
                    None,
                )

            provider_ch._open_stream = cast(Any, _open_turn2)
            payload_ch = _build_continuation_payload(spec, cred, msgs_ch, sid_ch)
            stream_gen, err_resp = await provider_ch.chat_stream(
                spec, payload_ch, msgs_ch
            )
            if err_resp is not None or stream_gen is None:
                failures.append(f"BUG_REPRO-2B(ii): unexpected error: {err_resp}")
            else:
                content_ch, _ev, _stop, _done = await _collect_sse_events(stream_gen)
                if "未返回额外正文" in content_ch:
                    failures.append(
                        f"BUG_REPRO-2B(ii): fallback notice must not be injected when chained followup exists: {content_ch!r}"
                    )
                if "Turn 2 chained answer." not in content_ch:
                    failures.append(
                        f"BUG_REPRO-2B(ii): missing chained Turn 2 answer: {content_ch!r}"
                    )
        finally:
            ve._robin_evict_specific_parked_actor(actor_ch)

        # (iii) cancellation_state != "NONE" -> must NOT inject fallback notice
        sid_can = "sid_synth_repro_2b_cancel"
        msgs_can = _make_tool_messages(
            user_text="repro 2b cancel prompt",
            tool_call_id="call_synth_repro_2b_cancel",
        )
        base_can = _build_continuation_payload(spec, cred, msgs_can, sid_can)
        skey_can = str(base_can.get("_ve_session_key") or sid_can)
        bkey_can = str(base_can.get("_ve_boot_key") or skey_can)
        actor_can = _make_cached_handoff_actor(
            run_id="run_synth_repro_2b_cancel",
            session_id=sid_can,
            session_key=skey_can,
            boot_key=bkey_can,
            conv_id="c_synth_repro_2b_cancel",
            req_id="r_synth_repro_2b_cancel",
            resp_id="rc_synth_repro_2b_cancel",
            tool_call_id="call_synth_repro_2b_cancel",
            spec=spec,
            initial_messages=msgs_can[:1],
        )
        actor_can.decoder.is_completed = True
        actor_can.decoder.eod = True
        actor_can.decoder.response_id = "rc_synth_repro_2b_cancel"
        actor_can.decoder.emitted_answer_text = ""
        actor_can.run.answer_projector.committed_text = ""
        actor_can.run.cancellation_state = "REQUESTED"
        actor_can.run.execution_state = "WAITING_TOOLS"
        actor_can.run.outcome_state = "SUCCEEDED"
        actor_can.pending_tool_calls = []
        actor_can.decoder.pending_tool_calls = []
        ve._robin_park_stream(sid_can, actor_can)
        try:
            provider_can = ve.GeminiHTTPClient([cred], backend="robin")
            payload_can = _build_continuation_payload(spec, cred, msgs_can, sid_can)
            stream_gen, err_resp = await provider_can.chat_stream(
                spec, payload_can, msgs_can
            )
            if err_resp is not None or stream_gen is None:
                failures.append(
                    f"BUG_REPRO-2B(iii): expected stream (not 409) for cancelled flush exemption check, got {err_resp}"
                )
            else:
                content_can, _ev, _stop, _done = await _collect_sse_events(stream_gen)
                if "未返回额外正文" in content_can:
                    failures.append(
                        f"BUG_REPRO-2B(iii): fallback notice must not be injected when cancelled: {content_can!r}"
                    )
        finally:
            ve._robin_evict_specific_parked_actor(actor_can)

        return failures

    return asyncio.run(_run())


def _bug_repro_3() -> list[str]:
    failures: list[str] = []
    spec = _make_spec()
    shared_bk = "bk_synth_repro_3_shared"
    actor_a = _make_cached_handoff_actor(
        run_id="run_synth_repro_3_a",
        session_id="sid_synth_repro_3_a",
        session_key=shared_bk,
        boot_key=shared_bk,
        conv_id="c_synth_repro_3_a",
        req_id="r_synth_repro_3_a",
        resp_id="rc_synth_repro_3_a",
        tool_call_id="call_synth_repro_3_a",
        spec=spec,
        initial_messages=[{"role": "user", "content": "subagent A"}],
    )
    actor_a.decoder.is_completed = True
    actor_a.decoder.eod = True
    actor_a.run.answer_projector.committed_text = "cached reply for subagent A"
    actor_a.mux_queue.put_nowait(
        (
            "ert_chunks",
            [actor_a.decoder._make_chunk({"content": "cached reply for subagent A"})],
        )
    )
    actor_a._finalize_parked_or_terminal_from_driver(
        outcome="SUCCEEDED", reason="turn_completed"
    )
    actor_b = _make_cached_handoff_actor(
        run_id="run_synth_repro_3_b",
        session_id="sid_synth_repro_3_b",
        session_key=shared_bk,
        boot_key=shared_bk,
        conv_id="c_synth_repro_3_b",
        req_id="r_synth_repro_3_b",
        resp_id="",
        tool_call_id="call_synth_repro_3_b",
        spec=spec,
        initial_messages=[{"role": "user", "content": "subagent B"}],
    )
    try:
        ve._robin_park_stream(actor_a.session_id, actor_a)
        is_indep = ve._robin_is_independent_live_tool_actor(
            actor_a,
            session_id=actor_b.session_id,
            session_key=shared_bk,
            conv_id=actor_b.conversation_id,
            exclude_run_id=actor_b.run.run_id,
            exclude_pending_ids={"call_synth_repro_3_b"},
        )
        if not is_indep:
            failures.append(
                "BUG_REPRO-3: _robin_is_independent_live_tool_actor returned False for cached TOOL_HANDOFF actor"
            )
        ve._robin_park_stream(actor_b.session_id, actor_b)
        if getattr(actor_a.http_session, "closed", False):
            failures.append(
                "BUG_REPRO-3: concurrent subagent park closed cached TOOL_HANDOFF actor_a"
            )
        with ve._ROBIN_PARKED_STREAMS_LOCK:
            still_parked = (
                ve._ROBIN_PARKED_STREAMS.get(actor_a.session_id) is actor_a
                or ve._ROBIN_PARKED_STREAMS.get(f"run::{actor_a.run.run_id}") is actor_a
            )
        if not still_parked:
            failures.append(
                "BUG_REPRO-3: concurrent subagent park evicted cached TOOL_HANDOFF actor_a"
            )
    finally:
        ve._robin_evict_specific_parked_actor(actor_a)
        ve._robin_evict_specific_parked_actor(actor_b)
    return failures


def _bug_repro_4() -> list[str]:
    failures: list[str] = []
    spec = _make_spec()
    sid = "sid_synth_repro_4_dead"
    msgs = _make_tool_messages(
        user_text="repro 4 dead actor prompt", tool_call_id="call_synth_repro_4_dead"
    )
    actor = _make_cached_handoff_actor(
        run_id="run_synth_repro_4_dead",
        session_id=sid,
        session_key=sid,
        boot_key=sid,
        conv_id="c_synth_repro_4_dead",
        req_id="r_synth_repro_4_dead",
        resp_id="",
        tool_call_id="call_synth_repro_4_dead",
        spec=spec,
        initial_messages=msgs[:1],
    )
    actor.run.execution_state = "TERMINAL"
    actor.run.outcome_state = "FAILED"
    actor.run.attachment_state = "TOOL_HANDOFF"
    actor.pending_tool_calls = []
    actor.decoder.pending_tool_calls = []
    ve._robin_park_stream(sid, actor)
    try:
        tv = ve._gemini_parse_transcript(msgs)
        got, kind, _keys = ve._robin_resolve_parked_actor_for_turn(
            tv,
            session_id=sid,
            session_key=sid,
            boot_key=sid,
            pop_matched=False,
        )
        if got is not None or kind != "":
            failures.append(
                f"BUG_REPRO-4: expected (None, '') for dead actor probe, got ({got!r}, {kind!r})"
            )
        if getattr(actor.http_session, "closed", False):
            failures.append(
                "BUG_REPRO-4: pop_matched=False closed dead actor http_session"
            )
        with ve._ROBIN_PARKED_STREAMS_LOCK:
            still_present = ve._ROBIN_PARKED_STREAMS.get(sid) is actor
        if not still_present:
            failures.append(
                "BUG_REPRO-4: pop_matched=False purged dead actor from _ROBIN_PARKED_STREAMS"
            )
    finally:
        ve._robin_evict_specific_parked_actor(actor)
    return failures


def _pres_1_true_orphan_409() -> list[str]:
    async def _run() -> list[str]:
        failures: list[str] = []
        spec = _make_spec()
        cred = _make_cred()
        sid = "sid_synth_pres_orphan_409"
        msgs = _make_tool_messages(
            user_text="orphan 409 prompt", tool_call_id="call_synth_pres_orphan_409"
        )
        provider = ve.GeminiHTTPClient([cred], backend="robin")
        opened_calls = 0

        async def _unexpected_open(
            _spec: Any, _payload: dict[str, Any]
        ) -> tuple[ve._GeminiOpenedStream | None, Any]:
            nonlocal opened_calls
            opened_calls += 1
            return None, None

        provider._open_stream = cast(Any, _unexpected_open)
        payload = _build_continuation_payload(spec, cred, msgs, sid)
        stream_gen, err_resp = await provider.chat_stream(spec, payload, msgs)
        if stream_gen is not None or err_resp is None:
            failures.append(
                f"PRESERVATION-1: expected 409 JSONResponse, got stream={stream_gen!r}, err={err_resp!r}"
            )
            return failures
        if getattr(err_resp, "status_code", 0) != 409:
            failures.append(
                f"PRESERVATION-1: expected status_code=409, got {getattr(err_resp, 'status_code', None)}"
            )
        body_bytes = getattr(err_resp, "body", b"")
        body_obj = json.loads(body_bytes.decode("utf-8")) if body_bytes else {}
        err_code = str((body_obj.get("error") or {}).get("code") or "")
        if err_code != "continuation_stream_missing":
            failures.append(
                f"PRESERVATION-1: expected code='continuation_stream_missing', got {err_code!r}"
            )
        if opened_calls != 0:
            failures.append(
                f"PRESERVATION-1: true orphan must not open upstream stream, got {opened_calls} calls"
            )
        return failures

    return asyncio.run(_run())


def _pres_2_failed_handoff_dead() -> list[str]:
    failures: list[str] = []
    spec = _make_spec()
    actor = _make_cached_handoff_actor(
        run_id="run_synth_pres_dead",
        session_id="sid_synth_pres_dead",
        session_key="sk_synth_pres_dead",
        boot_key="bk_synth_pres_dead",
        conv_id="c_synth_pres_dead",
        req_id="r_synth_pres_dead",
        resp_id="",
        tool_call_id="call_synth_pres_dead",
        spec=spec,
        initial_messages=[{"role": "user", "content": "dead handoff"}],
    )
    actor.run.execution_state = "TERMINAL"
    actor.run.outcome_state = "FAILED"
    actor.run.attachment_state = "TOOL_HANDOFF"
    actor.pending_tool_calls = []
    actor.decoder.pending_tool_calls = []
    if not ve._robin_is_dead_parked_actor(actor):
        failures.append(
            "PRESERVATION-2: empty TERMINAL+FAILED+TOOL_HANDOFF actor must remain classified as dead"
        )
    return failures


def _pres_3_aborted_tool_parent_restore() -> list[str]:
    failures: list[str] = []
    spec = _make_spec()
    sid = "sid_synth_pres_abort"
    msgs: list[Any] = [
        {"role": "user", "content": "abort prompt"},
        {
            "role": "assistant",
            "content": "",
            "tool_calls": [
                {
                    "id": "call_synth_pres_abort",
                    "type": "function",
                    "function": {"name": "wait_agent", "arguments": "{}"},
                }
            ],
        },
        {
            "role": "tool",
            "tool_call_id": "call_synth_pres_abort",
            "content": "Error: tool call aborted.",
        },
        {"role": "user", "content": "next question after stop"},
    ]
    actor = _make_cached_handoff_actor(
        run_id="run_synth_pres_abort",
        session_id=sid,
        session_key=sid,
        boot_key=sid,
        conv_id="c_synth_pres_abort",
        req_id="r_synth_pres_abort_2",
        resp_id="",
        tool_call_id="call_synth_pres_abort",
        spec=spec,
        initial_messages=msgs[:1],
    )
    actor.run.parent_conv_id = "c_synth_pres_abort"
    actor.run.parent_req_id = "r_synth_pres_abort_1"
    actor.run.parent_resp_id = "rc_synth_pres_abort_1"
    st_committed = ve._robin_store_continuation(
        sid,
        msgs[:1],
        "c_synth_pres_abort",
        "r_synth_pres_abort_1",
        "rc_synth_pres_abort_1",
        credential_id=actor.credential_id,
        body={"session_id": sid},
        binding_state="committed",
    )
    st_prov = ve._robin_store_continuation(
        sid,
        msgs[:1],
        "c_synth_pres_abort",
        "r_synth_pres_abort_2",
        "rc_synth_pres_abort_provisional",
        credential_id=actor.credential_id,
        body={"session_id": sid},
        binding_state="provisional",
    )
    _ = st_committed
    actor.run.provisional_owner_epoch = (
        int(st_prov.owner_epoch) if st_prov is not None else 1
    )
    actor.session_key = st_prov.session_key if st_prov is not None else sid
    actor.boot_key = st_prov.boot_key if st_prov is not None else sid
    actor.full_key = st_prov.full_key if st_prov is not None else ""
    actor.run.session_key = actor.session_key
    actor.run.boot_key = actor.boot_key
    actor.run.full_key = actor.full_key
    ve._robin_park_stream(sid, actor)
    try:
        tv = ve._gemini_parse_transcript(msgs)
        if not tv.tail_has_aborted_tool:
            failures.append(
                "PRESERVATION-3: expected tail_has_aborted_tool=True for aborted tool transcript"
            )
            return failures
        got, kind, _keys = ve._robin_resolve_parked_actor_for_turn(
            tv,
            session_id=sid,
            session_key=sid,
            boot_key=sid,
            pop_matched=False,
        )
        if got is not None or kind != "":
            failures.append(
                f"PRESERVATION-3: expected (None, '') after aborted tool cleanup, got ({got!r}, {kind!r})"
            )
        with ve._ROBIN_PARKED_STREAMS_LOCK:
            still_parked = ve._ROBIN_PARKED_STREAMS.get(sid) is actor
        if still_parked:
            failures.append(
                "PRESERVATION-3: aborted tool actor should have been evicted during tail_has_aborted_tool cleanup"
            )
        sess_row = ve._GEMINI_DSH_STORE.find_session(
            session_key=actor.session_key,
            boot_key=actor.boot_key,
            principal_id=actor.credential_id,
        )
        saved_resp_id = (
            str(sess_row.get("parent_resp_id") or "")
            if isinstance(sess_row, dict)
            else ""
        )
        if saved_resp_id != "rc_synth_pres_abort_1":
            failures.append(
                f"PRESERVATION-3: expected parent cursor rc_synth_pres_abort_1 restored, got {sess_row!r}"
            )
    finally:
        ve._robin_evict_specific_parked_actor(actor)
    return failures


def _make_ask_actor(
    *,
    tag: str,
    sid: str,
    skey: str,
    bkey: str,
    tc_id: str,
    spec: ve.GeminiModelSpec,
    initial_messages: list[Any],
    question_text: str = "Choose next action?",
) -> ve._RobinRunActor:
    run = ve._RobinRunState(
        run_id=f"run_synth_{tag}",
        session_key=skey,
        client_session_id=sid,
        principal_id="cred_synth_409",
        boot_key=bkey,
        conversation_id=f"c_synth_{tag}",
        request_id=f"r_synth_{tag}",
        response_id=f"rc_synth_{tag}",
        execution_state="WAITING_TOOLS",
        attachment_state="TOOL_HANDOFF",
        initial_messages=list(initial_messages),
    )
    inv = ve._RobinToolInvocation(
        invocation_id=f"inv_{tc_id}",
        run_id=run.run_id,
        wire_call_id=f"wire_{tc_id}",
        wire_call_id_present=True,
        public_tool_call_id=tc_id,
        orig_call_name="custom_mcp__synth:ask_user_question",
        dsh_tool_name="ask_user_question",
        orig_args={"questions": [{"id": "q1", "question": question_text}]},
        adapted_args={"questions": [{"id": "q1", "question": question_text}]},
        source="relay",
        status="DISPATCHED",
    )
    run.tool_ledger.by_public_id[tc_id] = inv
    run.relay_mode = True
    dec = ve._RobinStreamDecoder(f"chatcmpl-{tag}", 1700000000, spec.public_id, run=run)
    dec.conversation_id = run.conversation_id
    dec.request_id = run.request_id
    dec.response_id = run.response_id
    dec.delivered_tool_call_ids.add(tc_id)
    dec.pending_tool_calls = [
        {
            "id": tc_id,
            "name": "ask_user_question",
            "_source": "relay",
            "_delivery_state": "DELIVERED_TO_DSH",
        }
    ]
    return ve._RobinRunActor(
        session_id=sid,
        session_key=skey,
        boot_key=bkey,
        full_key="",
        http_session=cast(Any, _DummySession()),
        response=cast(Any, _DummyResp()),
        iterator=cast(Any, None),
        decoder=dec,
        run=run,
        credential_id="cred_synth_409",
        conversation_id=run.conversation_id,
        request_id=run.request_id,
        response_id=run.response_id,
        pending_tool_calls=list(dec.pending_tool_calls),
        mux_queue=asyncio.Queue(),
        has_robin_tools=True,
    )


def _make_ask_messages(
    *,
    user_text: str,
    tool_call_id: str,
    tool_result: str,
    question_text: str = "Choose next action?",
    trailing_runtime_context: bool = False,
    followup_user_text: str = "",
) -> list[Any]:
    args_str = json.dumps(
        {"questions": [{"id": "q1", "question": question_text}]},
        ensure_ascii=False,
    )
    msgs: list[Any] = [
        {"role": "user", "content": user_text},
        {
            "role": "assistant",
            "content": "",
            "tool_calls": [
                {
                    "id": tool_call_id,
                    "type": "function",
                    "function": {"name": "ask_user_question", "arguments": args_str},
                }
            ],
        },
        {
            "role": "tool",
            "tool_call_id": tool_call_id,
            "name": "ask_user_question",
            "content": tool_result,
        },
    ]
    if trailing_runtime_context:
        msgs.append(
            {
                "role": "user",
                "content": (
                    "<system-reminder>\n"
                    "Current sandbox mode: workspace-write\n"
                    "</system-reminder>"
                ),
            }
        )
    if followup_user_text:
        msgs.append({"role": "user", "content": followup_user_text})
    return msgs


async def _noop_ensure_ert(_self: Any, _conv_id: str) -> None:
    return None


def _bug_repro_ask_r1() -> list[str]:
    async def _run() -> list[str]:
        failures: list[str] = []
        spec = _make_spec()
        cred = _make_cred()
        sid = "sid_synth_ask_r1"
        tc_id = "call_selftest_ask_r1"
        custom_reply = "ERROR: synthetic custom reply"
        tool_json = json.dumps(
            {
                "answers": [
                    {
                        "id": "q1",
                        "selected": [],
                        "custom": custom_reply,
                    }
                ]
            },
            ensure_ascii=False,
        )
        msgs = _make_ask_messages(
            user_text="synthetic task prompt r1",
            tool_call_id=tc_id,
            tool_result=tool_json,
            question_text="Proceed with synthetic plan?",
            trailing_runtime_context=True,
        )
        base_payload = _build_continuation_payload(spec, cred, msgs, sid)
        skey = str(base_payload.get("_ve_session_key") or sid)
        bkey = str(base_payload.get("_ve_boot_key") or skey)
        actor = _make_ask_actor(
            tag="ask_r1",
            sid=sid,
            skey=skey,
            bkey=bkey,
            tc_id=tc_id,
            spec=spec,
            initial_messages=msgs[:1],
            question_text="Proceed with synthetic plan?",
        )
        await actor._relay_abort_tool_call(tc_id)
        t1_answer = "Cached turn 1 answer after relay timeout."
        actor.decoder.is_completed = True
        actor.decoder.eod = True
        actor.run.answer_projector.update_snapshot(t1_answer, final=True)
        actor.run.answer_projector.flush()
        actor.decoder.emitted_answer_text = t1_answer
        actor.mux_queue.put_nowait(
            ("ert_chunks", [actor.decoder._make_chunk({"content": t1_answer})])
        )
        actor._finalize_parked_or_terminal_from_driver(
            outcome="SUCCEEDED", reason="turn_completed"
        )
        ve._robin_park_stream(sid, actor)
        captured_payloads: list[dict[str, Any]] = []
        orig_ensure_ert = ve._RobinRunActor.ensure_ert_and_presence
        ve._RobinRunActor.ensure_ert_and_presence = cast(Any, _noop_ensure_ert)
        try:
            provider = ve.GeminiHTTPClient([cred], backend="robin")

            async def _open_t2(
                _s: Any, pl: dict[str, Any]
            ) -> tuple[ve._GeminiOpenedStream | None, Any]:
                captured_payloads.append(dict(pl))
                frames = [
                    _pq_answer_frame(
                        answer="Turn 2 answer consuming ask reply.",
                        conversation_id=actor.conversation_id,
                        request_id="r_synth_ask_r1_t2",
                        response_id="rc_synth_ask_r1_t2",
                    ),
                    _grpc_frame(ve._pb_bytes_field(1006, ve._pb_varint_field(1, 1))),
                ]
                return _make_opened(frames), None

            provider._open_stream = cast(Any, _open_t2)
            payload = _build_continuation_payload(spec, cred, msgs, sid)
            stream_gen, err_resp = await provider.chat_stream(spec, payload, msgs)
            if err_resp is not None or stream_gen is None:
                failures.append(f"BUG_REPRO-ASK-R1: unexpected error: {err_resp}")
                return failures
            content, _events, stop_count, done_count = await _collect_sse_events(
                stream_gen
            )
            if len(captured_payloads) != 1:
                failures.append(
                    f"BUG_REPRO-ASK-R1: expected 1 Turn 2 open_stream call, got {len(captured_payloads)}"
                )
            else:
                q_txt = str(captured_payloads[0].get("_ve_query_text") or "")
                p_ctx = str(captured_payloads[0].get("_ve_robin_prompt_context") or "")
                if custom_reply not in q_txt:
                    failures.append(
                        f"BUG_REPRO-ASK-R1: Turn 2 query missing custom reply: {q_txt!r}"
                    )
                if "<crash_recovery_context>" in p_ctx:
                    failures.append(
                        f"BUG_REPRO-ASK-R1: Turn 2 prompt_context must not contain crash_recovery_context: {p_ctx!r}"
                    )
            if (
                t1_answer not in content
                or "Turn 2 answer consuming ask reply." not in content
            ):
                failures.append(
                    f"BUG_REPRO-ASK-R1: missing T1 or T2 content in SSE: {content!r}"
                )
            if ve._VE_CHAINED_TURN_SEP not in content:
                failures.append(
                    f"BUG_REPRO-ASK-R1: missing chained turn separator in SSE: {content!r}"
                )
            if stop_count != 1 or done_count != 1:
                failures.append(
                    f"BUG_REPRO-ASK-R1: expected (1, 1) stop/DONE, got ({stop_count}, {done_count})"
                )
            if actor.run.pending_chained_followup_texts:
                failures.append(
                    f"BUG_REPRO-ASK-R1: pending_chained_followup_texts not cleared: {actor.run.pending_chained_followup_texts!r}"
                )
        finally:
            ve._RobinRunActor.ensure_ert_and_presence = orig_ensure_ert
            ve._robin_evict_specific_parked_actor(actor)
        return failures

    return asyncio.run(_run())


def _bug_repro_ask_r2() -> list[str]:
    async def _run() -> list[str]:
        failures: list[str] = []
        spec = _make_spec()
        cred = _make_cred()
        sid = "sid_synth_ask_r2"
        tc_id = "call_selftest_ask_r2"
        tool_json = json.dumps(
            {
                "answers": [
                    {
                        "id": "q1",
                        "selected": ["Option Alpha"],
                        "custom": "proceed now",
                    }
                ]
            },
            ensure_ascii=False,
        )
        msgs = _make_ask_messages(
            user_text="synthetic task prompt r2",
            tool_call_id=tc_id,
            tool_result=tool_json,
            question_text="Select mode?",
        )
        base_payload = _build_continuation_payload(spec, cred, msgs, sid)
        skey = str(base_payload.get("_ve_session_key") or sid)
        bkey = str(base_payload.get("_ve_boot_key") or skey)
        actor = _make_ask_actor(
            tag="ask_r2",
            sid=sid,
            skey=skey,
            bkey=bkey,
            tc_id=tc_id,
            spec=spec,
            initial_messages=msgs[:1],
            question_text="Select mode?",
        )
        await actor._relay_abort_tool_call(tc_id)
        inv = actor.run.tool_ledger.by_public_id.get(tc_id)
        if (
            inv is None
            or inv.status != "REPORTED"
            or inv.retired_reason != "relay_abort"
        ):
            failures.append(
                f"BUG_REPRO-ASK-R2: expected retired_reason='relay_abort', got {inv!r}"
            )
            return failures
        # Turn 1 is still running (not terminal, not completed); queue Turn 1 answer + EOF
        t1_answer = "Turn 1 still-running completion."
        actor.mux_queue.put_nowait(
            (
                "pq",
                _pq_answer_frame(
                    answer=t1_answer,
                    conversation_id=actor.conversation_id,
                    request_id=actor.request_id,
                    response_id=actor.response_id,
                ),
            )
        )
        actor.mux_queue.put_nowait(("pq_eof", None))
        ve._robin_park_stream(sid, actor)
        captured_payloads: list[dict[str, Any]] = []
        orig_ensure_ert = ve._RobinRunActor.ensure_ert_and_presence
        ve._RobinRunActor.ensure_ert_and_presence = cast(Any, _noop_ensure_ert)
        try:
            provider = ve.GeminiHTTPClient([cred], backend="robin")

            async def _open_t2(
                _s: Any, pl: dict[str, Any]
            ) -> tuple[ve._GeminiOpenedStream | None, Any]:
                captured_payloads.append(dict(pl))
                frames = [
                    _pq_answer_frame(
                        answer="Turn 2 chained after running Turn 1.",
                        conversation_id=actor.conversation_id,
                        request_id="r_synth_ask_r2_t2",
                        response_id="rc_synth_ask_r2_t2",
                    ),
                    _grpc_frame(ve._pb_bytes_field(1006, ve._pb_varint_field(1, 1))),
                ]
                return _make_opened(frames), None

            provider._open_stream = cast(Any, _open_t2)
            payload = _build_continuation_payload(spec, cred, msgs, sid)
            stream_gen, err_resp = await provider.chat_stream(spec, payload, msgs)
            if err_resp is not None or stream_gen is None:
                failures.append(
                    f"BUG_REPRO-ASK-R2: expected ok stream (not 409), got err={err_resp!r}"
                )
                return failures
            content, _events, stop_count, done_count = await _collect_sse_events(
                stream_gen
            )
            if len(captured_payloads) != 1:
                failures.append(
                    f"BUG_REPRO-ASK-R2: expected 1 Turn 2 open_stream call, got {len(captured_payloads)}"
                )
            else:
                q_txt = str(captured_payloads[0].get("_ve_query_text") or "")
                if "Option Alpha" not in q_txt or "proceed now" not in q_txt:
                    failures.append(
                        f"BUG_REPRO-ASK-R2: Turn 2 query missing ask reply: {q_txt!r}"
                    )
            if (
                t1_answer not in content
                or "Turn 2 chained after running Turn 1." not in content
            ):
                failures.append(
                    f"BUG_REPRO-ASK-R2: missing T1 or T2 content: {content!r}"
                )
            if tc_id not in actor.run.chained_ask_tool_call_ids:
                failures.append(
                    "BUG_REPRO-ASK-R2: tool_call_id not recorded in chained_ask_tool_call_ids"
                )
            # Idempotency check: replaying the same tc_id must not re-extract
            dup_txt, dup_ids = ve._robin_extract_chained_ask_user_question_followup(
                [msgs[2]],
                last_asst_msg_for_hop=msgs[1],
                tool_ledger=actor.run.tool_ledger,
                active_decoder_pending_ids=set(),
                already_chained_ids=actor.run.chained_ask_tool_call_ids,
                retired_only=True,
            )
            if dup_txt or dup_ids:
                failures.append(
                    f"BUG_REPRO-ASK-R2: idempotent dedup failed: ({dup_txt!r}, {dup_ids!r})"
                )
            if stop_count != 1 or done_count != 1:
                failures.append(
                    f"BUG_REPRO-ASK-R2: expected (1, 1) stop/DONE, got ({stop_count}, {done_count})"
                )
        finally:
            ve._RobinRunActor.ensure_ert_and_presence = orig_ensure_ert
            ve._robin_evict_specific_parked_actor(actor)
        return failures

    return asyncio.run(_run())


def _pres_ask_p2_cancel_empty() -> list[str]:
    async def _run() -> list[str]:
        failures: list[str] = []
        spec = _make_spec()
        cred = _make_cred()
        variants = [
            (
                "empty_answers",
                '{"answers": [{"id": "q1", "selected": [], "custom": ""}]}',
            ),
            ("cancelled_bool", '{"cancelled": true}'),
            ("status_cancelled", '{"status": "cancelled"}'),
            ("plain_cancel", "ERROR: ASK_CANCELLED"),
        ]
        for v_name, tool_res in variants:
            sid = f"sid_synth_ask_p2_{v_name}"
            tc_id = f"call_selftest_ask_p2_{v_name}"
            msgs = _make_ask_messages(
                user_text=f"synthetic prompt p2 {v_name}",
                tool_call_id=tc_id,
                tool_result=tool_res,
            )
            base_payload = _build_continuation_payload(spec, cred, msgs, sid)
            skey = str(base_payload.get("_ve_session_key") or sid)
            bkey = str(base_payload.get("_ve_boot_key") or skey)
            actor = _make_ask_actor(
                tag=f"ask_p2_{v_name}",
                sid=sid,
                skey=skey,
                bkey=bkey,
                tc_id=tc_id,
                spec=spec,
                initial_messages=msgs[:1],
            )
            await actor._relay_abort_tool_call(tc_id)
            t1_answer = f"Cached T1 only for {v_name}."
            actor.decoder.is_completed = True
            actor.decoder.eod = True
            actor.run.answer_projector.update_snapshot(t1_answer, final=True)
            actor.run.answer_projector.flush()
            actor.decoder.emitted_answer_text = t1_answer
            actor.mux_queue.put_nowait(
                ("ert_chunks", [actor.decoder._make_chunk({"content": t1_answer})])
            )
            actor._finalize_parked_or_terminal_from_driver(
                outcome="SUCCEEDED", reason="turn_completed"
            )
            ve._robin_park_stream(sid, actor)
            opened = 0
            try:
                provider = ve.GeminiHTTPClient([cred], backend="robin")

                async def _unexpected_open(
                    _s: Any, _pl: dict[str, Any]
                ) -> tuple[ve._GeminiOpenedStream | None, Any]:
                    nonlocal opened
                    opened += 1
                    return None, None

                provider._open_stream = cast(Any, _unexpected_open)
                payload = _build_continuation_payload(spec, cred, msgs, sid)
                stream_gen, err_resp = await provider.chat_stream(spec, payload, msgs)
                if err_resp is not None or stream_gen is None:
                    failures.append(
                        f"PRESERVATION-ASK-P2({v_name}): unexpected err={err_resp!r}"
                    )
                    continue
                content, _events, stop_count, done_count = await _collect_sse_events(
                    stream_gen
                )
                if opened != 0:
                    failures.append(
                        f"PRESERVATION-ASK-P2({v_name}): must not open Turn 2, got {opened} opens"
                    )
                if content != t1_answer or stop_count != 1 or done_count != 1:
                    failures.append(
                        f"PRESERVATION-ASK-P2({v_name}): expected cached T1 only, got content={content!r}, stops={stop_count}, dones={done_count}"
                    )
            finally:
                ve._robin_evict_specific_parked_actor(actor)
        return failures

    return asyncio.run(_run())


def _pres_ask_p3_active_non_retired() -> list[str]:
    async def _run() -> list[str]:
        failures: list[str] = []
        spec = _make_spec()
        cred = _make_cred()
        sid = "sid_synth_ask_p3"
        tc_id = "call_selftest_ask_p3"
        tool_json = json.dumps(
            {"answers": [{"id": "q1", "selected": ["Yes"], "custom": ""}]},
            ensure_ascii=False,
        )
        msgs = _make_ask_messages(
            user_text="synthetic prompt p3",
            tool_call_id=tc_id,
            tool_result=tool_json,
        )
        base_payload = _build_continuation_payload(spec, cred, msgs, sid)
        skey = str(base_payload.get("_ve_session_key") or sid)
        bkey = str(base_payload.get("_ve_boot_key") or skey)
        actor = _make_ask_actor(
            tag="ask_p3",
            sid=sid,
            skey=skey,
            bkey=bkey,
            tc_id=tc_id,
            spec=spec,
            initial_messages=msgs[:1],
        )
        t1_answer = "Turn 1 answer after active ask delivery."
        actor.mux_queue.put_nowait(
            (
                "pq",
                _pq_answer_frame(
                    answer=t1_answer,
                    conversation_id=actor.conversation_id,
                    request_id=actor.request_id,
                    response_id=actor.response_id,
                ),
            )
        )
        actor.mux_queue.put_nowait(("pq_eof", None))
        ve._robin_park_stream(sid, actor)
        opened = 0
        orig_ensure_ert = ve._RobinRunActor.ensure_ert_and_presence
        ve._RobinRunActor.ensure_ert_and_presence = cast(Any, _noop_ensure_ert)
        try:
            provider = ve.GeminiHTTPClient([cred], backend="robin")

            async def _unexpected_open(
                _s: Any, _pl: dict[str, Any]
            ) -> tuple[ve._GeminiOpenedStream | None, Any]:
                nonlocal opened
                opened += 1
                return None, None

            provider._open_stream = cast(Any, _unexpected_open)
            payload = _build_continuation_payload(spec, cred, msgs, sid)
            stream_gen, err_resp = await provider.chat_stream(spec, payload, msgs)
            if err_resp is not None or stream_gen is None:
                failures.append(f"PRESERVATION-ASK-P3: unexpected err={err_resp!r}")
                return failures
            content, _events, stop_count, done_count = await _collect_sse_events(
                stream_gen
            )
            if opened != 0:
                failures.append(
                    f"PRESERVATION-ASK-P3: active non-retired ask must not open Turn 2, got {opened}"
                )
            if content != t1_answer or stop_count != 1 or done_count != 1:
                failures.append(
                    f"PRESERVATION-ASK-P3: expected T1 answer only, got {content!r}, ({stop_count}, {done_count})"
                )
            if actor.run.chained_ask_tool_call_ids:
                failures.append(
                    f"PRESERVATION-ASK-P3: chained_ask_tool_call_ids must stay empty, got {actor.run.chained_ask_tool_call_ids!r}"
                )
            inv_p3 = actor.run.tool_ledger.by_public_id.get(tc_id)
            if inv_p3 is None or "Yes" not in inv_p3.result_str:
                failures.append(
                    f"PRESERVATION-ASK-P3: expected delivered result_str containing 'Yes', got {inv_p3!r}"
                )
        finally:
            ve._RobinRunActor.ensure_ert_and_presence = orig_ensure_ert
            ve._robin_evict_specific_parked_actor(actor)
        return failures

    return asyncio.run(_run())


def _pres_ask_helper_and_order() -> list[str]:
    async def _run() -> list[str]:
        failures: list[str] = []
        # 1. Trailing decorative suffix parsed via raw_decode + custom with 'cancel'
        raw_decorated = (
            '{"answers": [{"id": "q1", "selected": ["Plan A"], "custom": "do not cancel step 2"}]}'
            "\n[harness trailing note]"
        )
        asst_msg: dict[str, Any] = {
            "role": "assistant",
            "tool_calls": [
                {
                    "id": "call_selftest_ask_dec",
                    "type": "function",
                    "function": {
                        "name": "ask_user_question",
                        "arguments": '{"questions": [{"id": "q1", "question": "Pick plan?"}]}',
                    },
                }
            ],
        }
        txt, ids = ve._robin_extract_chained_ask_user_question_followup(
            [
                {
                    "role": "tool",
                    "tool_call_id": "call_selftest_ask_dec",
                    "content": raw_decorated,
                }
            ],
            last_asst_msg_for_hop=asst_msg,
            retired_only=False,
        )
        if (
            "Plan A" not in txt
            or "do not cancel step 2" not in txt
            or ids != ["call_selftest_ask_dec"]
        ):
            failures.append(
                f"PRESERVATION-ASK-HELPER: raw_decode trailing suffix failed: ({txt!r}, {ids!r})"
            )
        # 2. Non-interactive tools and fork calls must return empty
        non_txt, non_ids = ve._robin_extract_chained_ask_user_question_followup(
            [
                {
                    "role": "tool",
                    "tool_call_id": "call_selftest_wait",
                    "name": "wait_agent",
                    "content": '{"answers": [{"id": "q1", "selected": ["X"]}]}',
                },
                {
                    "role": "tool",
                    "tool_call_id": "call_ve_fork_001",
                    "name": "ask_user_question",
                    "content": '{"answers": [{"id": "q1", "selected": ["X"]}]}',
                },
            ],
            retired_only=False,
        )
        if non_txt or non_ids:
            failures.append(
                f"PRESERVATION-ASK-HELPER: non-interactive or fork call leaked: ({non_txt!r}, {non_ids!r})"
            )
        # 3. Concurrent ask + human user text ordering in chat_stream: ask BEFORE user
        spec = _make_spec()
        cred = _make_cred()
        sid = "sid_synth_ask_order"
        tc_id = "call_selftest_ask_order"
        msgs = _make_ask_messages(
            user_text="synthetic prompt order",
            tool_call_id=tc_id,
            tool_result='{"answers": [{"id": "q1", "selected": ["First Ask Choice"], "custom": ""}]}',
            followup_user_text="Second human user message",
        )
        base_payload = _build_continuation_payload(spec, cred, msgs, sid)
        skey = str(base_payload.get("_ve_session_key") or sid)
        bkey = str(base_payload.get("_ve_boot_key") or skey)
        actor = _make_ask_actor(
            tag="ask_order",
            sid=sid,
            skey=skey,
            bkey=bkey,
            tc_id=tc_id,
            spec=spec,
            initial_messages=msgs[:1],
        )
        await actor._relay_abort_tool_call(tc_id)
        actor.decoder.is_completed = True
        actor.decoder.eod = True
        actor.run.answer_projector.update_snapshot("Cached T1", final=True)
        actor.run.answer_projector.flush()
        actor.decoder.emitted_answer_text = "Cached T1"
        actor.mux_queue.put_nowait(
            ("ert_chunks", [actor.decoder._make_chunk({"content": "Cached T1"})])
        )
        actor._finalize_parked_or_terminal_from_driver(
            outcome="SUCCEEDED", reason="turn_completed"
        )
        ve._robin_park_stream(sid, actor)
        captured_q: list[str] = []
        orig_ensure_ert = ve._RobinRunActor.ensure_ert_and_presence
        ve._RobinRunActor.ensure_ert_and_presence = cast(Any, _noop_ensure_ert)
        try:
            provider = ve.GeminiHTTPClient([cred], backend="robin")

            async def _open_t2(
                _s: Any, pl: dict[str, Any]
            ) -> tuple[ve._GeminiOpenedStream | None, Any]:
                captured_q.append(str(pl.get("_ve_query_text") or ""))
                frames = [
                    _pq_answer_frame(
                        answer="Turn 2 ordered answer.",
                        conversation_id=actor.conversation_id,
                        request_id="r_synth_ask_order_t2",
                        response_id="rc_synth_ask_order_t2",
                    ),
                    _grpc_frame(ve._pb_bytes_field(1006, ve._pb_varint_field(1, 1))),
                ]
                return _make_opened(frames), None

            provider._open_stream = cast(Any, _open_t2)
            payload = _build_continuation_payload(spec, cred, msgs, sid)
            stream_gen, err_resp = await provider.chat_stream(spec, payload, msgs)
            if err_resp is not None or stream_gen is None:
                failures.append(
                    f"PRESERVATION-ASK-HELPER: order stream err={err_resp!r}"
                )
                return failures
            await _collect_sse_events(stream_gen)
            if len(captured_q) != 1:
                failures.append(
                    f"PRESERVATION-ASK-HELPER: expected 1 Turn 2 query, got {len(captured_q)}"
                )
            else:
                q_all = captured_q[0]
                pos_ask = q_all.find("First Ask Choice")
                pos_usr = q_all.find("Second human user message")
                if pos_ask < 0 or pos_usr < 0 or pos_ask >= pos_usr:
                    failures.append(
                        f"PRESERVATION-ASK-HELPER: expected ask before user, got {q_all!r}"
                    )
        finally:
            ve._RobinRunActor.ensure_ert_and_presence = orig_ensure_ert
            ve._robin_evict_specific_parked_actor(actor)
        return failures

    return asyncio.run(_run())


CASES: list[tuple[str, str, Callable[[], list[str]]]] = [
    ("BUG_REPRO-1A", "BUG_REPRO", _bug_repro_1a),
    ("BUG_REPRO-1B", "BUG_REPRO", _bug_repro_1b),
    ("BUG_REPRO-2A", "BUG_REPRO", _bug_repro_2a),
    ("BUG_REPRO-2B", "BUG_REPRO", _bug_repro_2b),
    ("BUG_REPRO-3", "BUG_REPRO", _bug_repro_3),
    ("BUG_REPRO-4", "BUG_REPRO", _bug_repro_4),
    ("BUG_REPRO-ASK-R1", "BUG_REPRO", _bug_repro_ask_r1),
    ("BUG_REPRO-ASK-R2", "BUG_REPRO", _bug_repro_ask_r2),
    ("PRESERVATION-1", "PRESERVATION", _pres_1_true_orphan_409),
    ("PRESERVATION-2", "PRESERVATION", _pres_2_failed_handoff_dead),
    ("PRESERVATION-3", "PRESERVATION", _pres_3_aborted_tool_parent_restore),
    ("PRESERVATION-ASK-P2", "PRESERVATION", _pres_ask_p2_cancel_empty),
    ("PRESERVATION-ASK-P3", "PRESERVATION", _pres_ask_p3_active_non_retired),
    ("PRESERVATION-ASK-HELPER", "PRESERVATION", _pres_ask_helper_and_order),
]


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Deterministic regression harness for Robin cached flush and 409 guardrails."
    )
    parser.add_argument(
        "--group",
        choices=("all", "bug_repro", "preservation"),
        default="all",
        help="Filter which group of assertions to execute.",
    )
    args = parser.parse_args()
    all_failures: list[str] = []
    for name, group, fn in CASES:
        if args.group != "all" and group.lower() != args.group:
            continue
        case_failures = fn()
        if case_failures:
            print(f"[FAIL] {name}")
            for msg in case_failures:
                print(f"  - {msg}")
            all_failures.extend(case_failures)
        else:
            print(f"[PASS] {name}")
    if all_failures:
        print(f"\nSUMMARY: {len(all_failures)} failure(s)")
        return 1
    print("\nSUMMARY: ALL PASSED")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

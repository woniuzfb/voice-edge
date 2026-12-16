"""Pure-memory inline regression tests for Robin ERT/Relay abort lifecycle (synced from test/gemini_ert_relay_abort_regression_harness.py)."""

from __future__ import annotations

import asyncio
import json
from typing import AsyncGenerator, Awaitable, Sequence, TypedDict, cast

import aiohttp

import ve.gemini.common.models as _m_ve_gemini_common_models
import ve.gemini.common.protobuf as _m_ve_gemini_common_protobuf
import ve.gemini.robin.actor as _m_ve_gemini_robin_actor
import ve.gemini.robin.auth as _m_ve_gemini_robin_auth
import ve.gemini.robin.client as _m_ve_gemini_robin_client
import ve.gemini.robin.h2_mux as _m_ve_gemini_robin_h2_mux
import ve.gemini.robin.pq_recovery as _m_ve_gemini_robin_pq_recovery
import ve.gemini.robin.projectors as _m_ve_gemini_robin_projectors
import ve.gemini.robin.relay_client as _m_ve_gemini_robin_relay_client
import ve.gemini.robin.state as _m_ve_gemini_robin_state
import ve.gemini.robin.stream_decoder as _m_ve_gemini_robin_stream_decoder
import ve.gemini.robin.tool_ledger as _m_ve_gemini_robin_tool_ledger
import ve.gemini.robin.turn_reconcile as _m_ve_gemini_robin_turn_reconcile
from ve.core.paths import _ve_patch_global
from ve.testing.registry import selftest


def _era_setattr(obj: object, name: str, value: object) -> None:
    setattr(obj, name, value)


def _era_run_async_with_task_guard(
    coro: Awaitable[object],
    *,
    test_id: str = "run_async_with_task_guard",
    cancel_timeout: float = 0.5,
) -> object:
    """Run an awaitable on a fresh event loop and assert zero leaked asyncio tasks."""

    async def _fake_post_h2(*_a: object, **_kw: object) -> object:
        return _m_ve_gemini_robin_h2_mux._robin_synthetic_response(200, "ok")

    async def _runner() -> object:
        loop = asyncio.get_running_loop()
        current = asyncio.current_task(loop)
        baseline_tasks = {t for t in asyncio.all_tasks(loop) if not t.done()}
        body_exc: BaseException | None = None
        orig_post_h2 = _m_ve_gemini_robin_auth._robin_post_http2_grpc
        _ve_patch_global("_robin_post_http2_grpc", _fake_post_h2)
        try:
            return await coro
        except BaseException as exc:
            body_exc = exc
            raise
        finally:
            _ve_patch_global("_robin_post_http2_grpc", orig_post_h2)
            leaked = [
                t
                for t in asyncio.all_tasks(loop)
                if not t.done() and t is not current and t not in baseline_tasks
            ]
            if leaked:
                names = ", ".join(t.get_name() for t in leaked)
                for t in leaked:
                    t.cancel()
                try:
                    await asyncio.wait_for(
                        asyncio.gather(*leaked, return_exceptions=True),
                        timeout=cancel_timeout,
                    )
                except asyncio.TimeoutError:
                    pass
                if body_exc is None:
                    raise AssertionError(
                        f"{test_id}: leaked {len(leaked)} pending asyncio task(s): {names}"
                    )

    return asyncio.run(_runner())


class _era_DummyResp:
    def __init__(self) -> None:
        self.keep_open = False
        self.released = False

    def release(self) -> None:
        self.released = True


class _era_DummySession:
    def __init__(self) -> None:
        self.closed = False

    async def close(self) -> None:
        self.closed = True


def _era_grpc_frame(payload: bytes) -> bytes:
    return b"\x00" + len(payload).to_bytes(4, "big") + payload


def _era_pq_answer_frame(
    *,
    answer: str,
    conversation_id: str,
    request_id: str,
    response_id: str,
    completed: bool = True,
) -> bytes:
    candidate = _m_ve_gemini_common_protobuf._pb_bytes_field(
        1, response_id
    ) + _m_ve_gemini_common_protobuf._pb_bytes_field(
        2, _m_ve_gemini_common_protobuf._pb_bytes_field(1, answer)
    )
    if completed:
        candidate += _m_ve_gemini_common_protobuf._pb_varint_field(19, 2)
    inner = _m_ve_gemini_common_protobuf._pb_bytes_field(1, candidate)
    ids = _m_ve_gemini_common_protobuf._pb_bytes_field(
        1, conversation_id
    ) + _m_ve_gemini_common_protobuf._pb_bytes_field(2, request_id)
    inner += _m_ve_gemini_common_protobuf._pb_bytes_field(2, ids)
    return _era_grpc_frame(
        _m_ve_gemini_common_protobuf._pb_bytes_field(
            1003, _m_ve_gemini_common_protobuf._pb_bytes_field(1, inner)
        )
    )


def _era_pq_eod_frame() -> bytes:
    return _era_grpc_frame(
        _m_ve_gemini_common_protobuf._pb_bytes_field(
            1006, _m_ve_gemini_common_protobuf._pb_varint_field(1, 1)
        )
    )


def _era_make_cred() -> _m_ve_gemini_common_models.GeminiOAuthCredential:
    return _m_ve_gemini_common_models.GeminiOAuthCredential(
        credential_id="cred_synth_ert_relay",
        refresh_token="rt_synth_ert_relay",
        access_token="at_synth_ert_relay",
        expiry=9999999999.0,
    )


def _era_make_spec() -> _m_ve_gemini_common_models.GeminiModelSpec:
    spec = _m_ve_gemini_common_models.GeminiModelSpec.from_public_id(
        "gemini:gemini-4-argon"
    )
    assert spec is not None
    return spec


def _era_make_tool_messages(
    *,
    user_text: str,
    tool_call_id: str,
    tool_name: str = "bash",
    tool_result: str = '{"stdout": "ok"}',
) -> list[object]:
    return [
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


def _era_build_continuation_payload(
    spec: _m_ve_gemini_common_models.GeminiModelSpec,
    cred: _m_ve_gemini_common_models.GeminiOAuthCredential,
    msgs: list[object],
    session_id: str,
) -> dict[str, object]:
    body: dict[str, object] = {
        "model": spec.public_id,
        "stream": True,
        "messages": msgs,
        "user": session_id,
    }
    return _m_ve_gemini_robin_actor._gemini_base_payload(
        spec, body, msgs, credential_id=cred.credential_id
    )


def _era_make_resumable_actor(
    *,
    run_id: str,
    session_id: str,
    session_key: str,
    boot_key: str,
    conv_id: str,
    req_id: str,
    resp_id: str,
    init_tool_call_id: str,
    spec: _m_ve_gemini_common_models.GeminiModelSpec,
    initial_messages: list[object],
) -> _m_ve_gemini_robin_actor._RobinRunActor:
    run = _m_ve_gemini_robin_projectors._RobinRunState(
        run_id=run_id,
        session_key=session_key,
        client_session_id=session_id,
        principal_id="cred_synth_ert_relay",
        boot_key=boot_key,
        conversation_id=conv_id,
        request_id=req_id,
        response_id=resp_id,
        execution_state="WAITING_TOOLS",
        attachment_state="TOOL_HANDOFF",
        initial_messages=list(initial_messages),
    )
    inv = _m_ve_gemini_robin_tool_ledger._RobinToolInvocation(
        invocation_id=f"inv_{init_tool_call_id}",
        run_id=run.run_id,
        wire_call_id=f"wire_{init_tool_call_id}",
        wire_call_id_present=True,
        public_tool_call_id=init_tool_call_id,
        orig_call_name="custom_mcp__synth:bash",
        dsh_tool_name="bash",
        orig_args={"command": "echo init"},
        adapted_args={"command": "echo init"},
        source="relay",
        status="DISPATCHED",
    )
    run.tool_ledger.by_public_id[init_tool_call_id] = inv
    run.relay_mode = True
    dec = _m_ve_gemini_robin_stream_decoder._RobinStreamDecoder(
        f"chatcmpl-{run_id}", 1700000000, spec.public_id, run=run
    )
    dec.conversation_id = conv_id
    dec.request_id = req_id
    dec.response_id = resp_id
    dec.delivered_tool_call_ids.add(init_tool_call_id)
    dec.pending_tool_calls = [
        {
            "id": init_tool_call_id,
            "name": "bash",
            "_source": "relay",
            "_delivery_state": "DELIVERED_TO_DSH",
        }
    ]
    actor = _m_ve_gemini_robin_actor._RobinRunActor(
        session_id=session_id,
        session_key=session_key,
        boot_key=boot_key,
        full_key="",
        http_session=cast(aiohttp.ClientSession, _era_DummySession()),
        response=_era_DummyResp(),
        iterator=None,
        decoder=dec,
        run=run,
        credential_id="cred_synth_ert_relay",
        conversation_id=conv_id,
        request_id=req_id,
        response_id=resp_id,
        pending_tool_calls=list(dec.pending_tool_calls),
        mux_queue=asyncio.Queue(),
        has_robin_tools=True,
    )
    return actor


def _era_register_tool_on_actor(
    actor: _m_ve_gemini_robin_actor._RobinRunActor,
    *,
    tc_id: str,
    source: str,
    tool_name: str = "bash",
    job_id: str = "",
) -> tuple[_m_ve_gemini_robin_tool_ledger._RobinToolInvocation, dict[str, object]]:
    relay_ctx = {"job_id": job_id} if job_id else {}
    inv = _m_ve_gemini_robin_tool_ledger._RobinToolInvocation(
        invocation_id=f"inv_{tc_id}",
        run_id=actor.run.run_id,
        wire_call_id=f"wire_{tc_id}",
        wire_call_id_present=True,
        public_tool_call_id=tc_id,
        orig_call_name=f"custom_mcp__synth:{tool_name}"
        if source == "relay"
        else f"client:{tool_name}",
        dsh_tool_name=tool_name,
        orig_args={"command": "echo test"},
        adapted_args={"command": "echo test"},
        source=source,
        status="DISPATCHED",
        relay_ctx=dict(relay_ctx),
        relay_carrier_ctx=dict(relay_ctx),
    )
    actor.run.tool_ledger.by_public_id[tc_id] = inv
    idx = len(actor.decoder.pending_tool_calls)
    entry: dict[str, object] = {
        "index": idx,
        "id": tc_id,
        "name": tool_name,
        "wire_call_id": inv.wire_call_id,
        "_source": source,
        "_delivery_state": "PENDING",
    }
    actor.decoder.pending_tool_calls.append(entry)
    actor.pending_tool_calls = list(actor.decoder.pending_tool_calls)
    return inv, entry


def _era_make_tool_delta_item(
    *,
    tc_id: str,
    index: int,
    tool_name: str = "bash",
    args_json: str = '{"command": "echo ok"}',
) -> dict[str, object]:
    return {
        "index": index,
        "id": tc_id,
        "type": "function",
        "function": {"name": tool_name, "arguments": args_json},
    }


class _era_SseDetails(TypedDict):
    content: str
    tool_deltas: list[dict[str, object]]
    finish_reasons: list[str]
    errors: list[dict[str, object]]
    done_count: int
    events: list[dict[str, object]]


async def _era_collect_sse_details(
    stream_gen: AsyncGenerator[bytes, None],
) -> _era_SseDetails:
    content_parts: list[str] = []
    tool_deltas: list[dict[str, object]] = []
    finish_reasons: list[str] = []
    errors: list[dict[str, object]] = []
    done_count = 0
    events: list[dict[str, object]] = []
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
            if isinstance(obj.get("error"), dict):
                errors.append(obj["error"])
            for ch in obj.get("choices") or []:
                fr = ch.get("finish_reason")
                if fr:
                    finish_reasons.append(str(fr))
                delta = ch.get("delta") or {}
                if delta.get("content"):
                    content_parts.append(str(delta["content"]))
                for tc in delta.get("tool_calls") or []:
                    if isinstance(tc, dict):
                        tool_deltas.append(tc)
    return {
        "content": "".join(content_parts),
        "tool_deltas": tool_deltas,
        "finish_reasons": finish_reasons,
        "errors": errors,
        "done_count": done_count,
        "events": events,
    }


async def _era_noop_reconcile(
    *_args: object, **_kwargs: object
) -> list[dict[str, object]]:
    return []


async def _era_noop_ensure_fresh(self: object) -> None:
    _ = self


@selftest("gemini.robin", inline=True)
def test_era_bug_repro_1() -> list[str]:
    """Verify Fix 1: Relay tool call dispatched after ert_session_complete=True reaches DSH."""

    async def _run() -> list[str]:
        failures: list[str] = []
        spec = _era_make_spec()
        cred = _era_make_cred()
        sid = "sid_synth_ert_repro_1"
        init_tc = "call_synth_init_1"
        relay_tc = "call_synth_relay_1"
        msgs = _era_make_tool_messages(
            user_text="run relay after ert end", tool_call_id=init_tc
        )
        base_payload = _era_build_continuation_payload(spec, cred, msgs, sid)
        skey = str(base_payload.get("_ve_session_key") or sid)
        bkey = str(base_payload.get("_ve_boot_key") or skey)
        actor = _era_make_resumable_actor(
            run_id="run_synth_repro_1",
            session_id=sid,
            session_key=skey,
            boot_key=bkey,
            conv_id="c_synth_repro_1",
            req_id="r_synth_repro_1",
            resp_id="rc_synth_repro_1",
            init_tool_call_id=init_tc,
            spec=spec,
            initial_messages=msgs[:1],
        )
        actor.decoder.ert_session_complete = True
        actor.run.ert_transport_state = "ENDED"
        pump_task = asyncio.create_task(asyncio.sleep(30.0))
        actor.pq_pump_task = pump_task

        orig_submit = actor.submit_tool_results

        async def _submit_and_dispatch(
            messages: Sequence[object],
            *,
            dsh_sandbox_mode: str = "",
            dsh_approval_policy: str = "",
        ) -> str:
            res = await orig_submit(
                messages,
                dsh_sandbox_mode=dsh_sandbox_mode,
                dsh_approval_policy=dsh_approval_policy,
            )
            await actor._relay_dispatch_tool_call(
                "custom_mcp__synth:bash",
                {"command": "ls /w/workspace"},
                relay_tc,
                {"relay_routed_by": "test", "job_id": relay_tc},
            )
            actor.mux_queue.put_nowait(("pq_eof", None))
            return res

        _era_setattr(actor, "submit_tool_results", _submit_and_dispatch)
        _m_ve_gemini_robin_state._robin_park_stream(sid, actor)
        orig_rec = _m_ve_gemini_robin_turn_reconcile._robin_reconcile_via_list_turns
        _ve_patch_global("_robin_reconcile_via_list_turns", _era_noop_reconcile)
        try:
            provider = _m_ve_gemini_robin_client.GeminiHTTPClient(
                [cred], backend="robin"
            )
            payload = _era_build_continuation_payload(spec, cred, msgs, sid)
            stream_gen, err_resp = await provider.chat_stream(spec, payload, msgs)
            if err_resp is not None or stream_gen is None:
                failures.append(f"BUG_REPRO-1: unexpected error response: {err_resp}")
                return failures
            res = await _era_collect_sse_details(stream_gen)
            delivered_ids = [str(tc.get("id") or "") for tc in res["tool_deltas"]]
            if relay_tc not in delivered_ids:
                failures.append(
                    f"BUG_REPRO-1: expected Relay tool {relay_tc} in SSE deltas, got {delivered_ids}"
                )
            if "tool_calls" not in res["finish_reasons"]:
                failures.append(
                    f"BUG_REPRO-1: expected finish_reason='tool_calls', got {res['finish_reasons']}"
                )
            if res["errors"]:
                failures.append(f"BUG_REPRO-1: unexpected SSE errors: {res['errors']}")
            if relay_tc not in actor.decoder.delivered_tool_call_ids:
                failures.append(
                    "BUG_REPRO-1: relay tool not marked in decoder.delivered_tool_call_ids"
                )
            if actor.run.attachment_state != "TOOL_HANDOFF":
                failures.append(
                    f"BUG_REPRO-1: expected attachment_state='TOOL_HANDOFF', got {actor.run.attachment_state!r}"
                )
        finally:
            _ve_patch_global("_robin_reconcile_via_list_turns", orig_rec)
            pump_task.cancel()
            try:
                await pump_task
            except asyncio.CancelledError:
                pass
            _m_ve_gemini_robin_state._robin_evict_specific_parked_actor(actor)
        return failures

    return cast(
        list[str],
        _era_run_async_with_task_guard(_run(), test_id="test_era_bug_repro_1"),
    )


@selftest("gemini.robin", inline=True)
def test_era_bug_repro_2() -> list[str]:
    """Verify Fix 2 + Fix 0 (independent of Fix 1): stale undelivered Relay tool on completed turn."""

    async def _run() -> list[str]:
        failures: list[str] = []
        spec = _era_make_spec()
        cred = _era_make_cred()
        sid = "sid_synth_ert_repro_2"
        init_tc = "call_synth_init_2"
        stale_tc = "call_synth_stale_relay_2"
        stale_job = "job_synth_stale_relay_2"
        msgs = _era_make_tool_messages(
            user_text="complete turn with stale relay", tool_call_id=init_tc
        )
        base_payload = _era_build_continuation_payload(spec, cred, msgs, sid)
        skey = str(base_payload.get("_ve_session_key") or sid)
        bkey = str(base_payload.get("_ve_boot_key") or skey)
        actor = _era_make_resumable_actor(
            run_id="run_synth_repro_2",
            session_id=sid,
            session_key=skey,
            boot_key=bkey,
            conv_id="c_synth_repro_2",
            req_id="r_synth_repro_2",
            resp_id="rc_synth_repro_2",
            init_tool_call_id=init_tc,
            spec=spec,
            initial_messages=msgs[:1],
        )
        pump_task = asyncio.create_task(asyncio.sleep(30.0))
        actor.pq_pump_task = pump_task

        loop = asyncio.get_running_loop()
        waiter_fut: asyncio.Future[dict[str, object]] = loop.create_future()
        _m_ve_gemini_robin_relay_client._RELAY_HTTP_WAITERS[stale_job] = waiter_fut
        expected_answer = (
            "Full final answer delivered despite stale undelivered Relay tool."
        )

        orig_submit = actor.submit_tool_results

        async def _submit_and_seed(
            messages: Sequence[object],
            *,
            dsh_sandbox_mode: str = "",
            dsh_approval_policy: str = "",
        ) -> str:
            res = await orig_submit(
                messages,
                dsh_sandbox_mode=dsh_sandbox_mode,
                dsh_approval_policy=dsh_approval_policy,
            )
            _era_register_tool_on_actor(
                actor,
                tc_id=stale_tc,
                source="relay",
                tool_name="bash",
                job_id=stale_job,
            )
            actor.mux_queue.put_nowait(
                (
                    "pq",
                    _era_pq_answer_frame(
                        answer=expected_answer,
                        conversation_id="c_synth_repro_2",
                        request_id="r_synth_repro_2",
                        response_id="rc_synth_repro_2",
                        completed=True,
                    ),
                )
            )
            actor.mux_queue.put_nowait(("pq", _era_pq_eod_frame()))
            actor.mux_queue.put_nowait(("pq_eof", None))
            return res

        _era_setattr(actor, "submit_tool_results", _submit_and_seed)
        _m_ve_gemini_robin_state._robin_park_stream(sid, actor)
        orig_rec = _m_ve_gemini_robin_turn_reconcile._robin_reconcile_via_list_turns
        _ve_patch_global("_robin_reconcile_via_list_turns", _era_noop_reconcile)
        try:
            provider = _m_ve_gemini_robin_client.GeminiHTTPClient(
                [cred], backend="robin"
            )
            payload = _era_build_continuation_payload(spec, cred, msgs, sid)
            stream_gen, err_resp = await provider.chat_stream(spec, payload, msgs)
            if err_resp is not None or stream_gen is None:
                failures.append(f"BUG_REPRO-2: unexpected error response: {err_resp}")
                return failures
            res = await _era_collect_sse_details(stream_gen)
            if res["content"] != expected_answer:
                failures.append(
                    f"BUG_REPRO-2: expected answer {expected_answer!r}, got {res['content']!r}"
                )
            if res["finish_reasons"] != ["stop"]:
                failures.append(
                    f"BUG_REPRO-2: expected finish_reasons=['stop'], got {res['finish_reasons']}"
                )
            if res["errors"]:
                failures.append(f"BUG_REPRO-2: unexpected SSE errors: {res['errors']}")
            if res["done_count"] != 1:
                failures.append(
                    f"BUG_REPRO-2: expected done_count=1, got {res['done_count']}"
                )
            if actor.decoder.pending_tool_calls:
                failures.append(
                    f"BUG_REPRO-2: stale pending_tool_calls not retired: {actor.decoder.pending_tool_calls}"
                )
            if not waiter_fut.done():
                failures.append("BUG_REPRO-2: Relay waiter Future was not settled")
            else:
                settled = waiter_fut.result()
                if not settled.get("is_error"):
                    failures.append(
                        f"BUG_REPRO-2: expected Relay waiter settled with is_error=True, got {settled!r}"
                    )
            if stale_job in _m_ve_gemini_robin_relay_client._RELAY_HTTP_WAITERS:
                failures.append(
                    "BUG_REPRO-2: stale job_id leaked in _RELAY_HTTP_WAITERS"
                )
        finally:
            _m_ve_gemini_robin_relay_client._RELAY_HTTP_WAITERS.pop(stale_job, None)
            _ve_patch_global("_robin_reconcile_via_list_turns", orig_rec)
            pump_task.cancel()
            try:
                await pump_task
            except asyncio.CancelledError:
                pass
            _m_ve_gemini_robin_state._robin_evict_specific_parked_actor(actor)
        return failures

    return cast(
        list[str],
        _era_run_async_with_task_guard(_run(), test_id="test_era_bug_repro_2"),
    )


@selftest("gemini.robin", inline=True)
def test_era_preservation_1a() -> list[str]:
    """PRESERVATION-1A: is_completed=False + undelivered pending_tool_calls + pq_eof -> remote_incomplete."""

    async def _run() -> list[str]:
        failures: list[str] = []
        spec = _era_make_spec()
        cred = _era_make_cred()
        sid = "sid_synth_pres_1a"
        init_tc = "call_synth_init_p1a"
        stale_tc = "call_synth_undeliv_p1a"
        msgs = _era_make_tool_messages(
            user_text="incomplete turn eof", tool_call_id=init_tc
        )
        base_payload = _era_build_continuation_payload(spec, cred, msgs, sid)
        skey = str(base_payload.get("_ve_session_key") or sid)
        bkey = str(base_payload.get("_ve_boot_key") or skey)
        actor = _era_make_resumable_actor(
            run_id="run_synth_p1a",
            session_id=sid,
            session_key=skey,
            boot_key=bkey,
            conv_id="c_synth_p1a",
            req_id="r_synth_p1a",
            resp_id="rc_synth_p1a",
            init_tool_call_id=init_tc,
            spec=spec,
            initial_messages=msgs[:1],
        )
        pump_task = asyncio.create_task(asyncio.sleep(30.0))
        actor.pq_pump_task = pump_task

        orig_submit = actor.submit_tool_results

        async def _submit_and_seed(
            messages: Sequence[object],
            *,
            dsh_sandbox_mode: str = "",
            dsh_approval_policy: str = "",
        ) -> str:
            res = await orig_submit(
                messages,
                dsh_sandbox_mode=dsh_sandbox_mode,
                dsh_approval_policy=dsh_approval_policy,
            )
            _era_register_tool_on_actor(
                actor, tc_id=stale_tc, source="relay", tool_name="bash"
            )
            actor.mux_queue.put_nowait(
                (
                    "pq",
                    _era_pq_answer_frame(
                        answer="Partial answer before disconnect.",
                        conversation_id="c_synth_p1a",
                        request_id="r_synth_p1a",
                        response_id="rc_synth_p1a",
                        completed=False,
                    ),
                )
            )
            actor.mux_queue.put_nowait(("pq_eof", None))
            return res

        _era_setattr(actor, "submit_tool_results", _submit_and_seed)
        _m_ve_gemini_robin_state._robin_park_stream(sid, actor)
        orig_rec = _m_ve_gemini_robin_turn_reconcile._robin_reconcile_via_list_turns
        _ve_patch_global("_robin_reconcile_via_list_turns", _era_noop_reconcile)
        try:
            provider = _m_ve_gemini_robin_client.GeminiHTTPClient(
                [cred], backend="robin"
            )
            payload = _era_build_continuation_payload(spec, cred, msgs, sid)
            stream_gen, err_resp = await provider.chat_stream(spec, payload, msgs)
            if err_resp is not None or stream_gen is None:
                failures.append(f"PRESERVATION-1A: unexpected setup error: {err_resp}")
                return failures
            res = await _era_collect_sse_details(stream_gen)
            err_codes = [str(e.get("code") or "") for e in res["errors"]]
            if "remote_incomplete" not in err_codes:
                failures.append(
                    f"PRESERVATION-1A: expected remote_incomplete error, got errors={res['errors']}"
                )
            if "stop" in res["finish_reasons"]:
                failures.append(
                    f"PRESERVATION-1A: incomplete turn must not emit finish_reason='stop': {res['finish_reasons']}"
                )
        finally:
            _ve_patch_global("_robin_reconcile_via_list_turns", orig_rec)
            pump_task.cancel()
            try:
                await pump_task
            except asyncio.CancelledError:
                pass
            _m_ve_gemini_robin_state._robin_evict_specific_parked_actor(actor)
        return failures

    return cast(
        list[str],
        _era_run_async_with_task_guard(_run(), test_id="test_era_preservation_1a"),
    )


@selftest("gemini.robin", inline=True)
def test_era_preservation_1b() -> list[str]:
    """PRESERVATION-1B: pq_err with is_terminal_no_reconcile=True even when is_completed=True -> upstream_failed."""

    async def _run() -> list[str]:
        failures: list[str] = []
        spec = _era_make_spec()
        cred = _era_make_cred()
        sid = "sid_synth_pres_1b"
        init_tc = "call_synth_init_p1b"
        stale_tc = "call_synth_undeliv_p1b"
        msgs = _era_make_tool_messages(
            user_text="terminal pq_err test", tool_call_id=init_tc
        )
        base_payload = _era_build_continuation_payload(spec, cred, msgs, sid)
        skey = str(base_payload.get("_ve_session_key") or sid)
        bkey = str(base_payload.get("_ve_boot_key") or skey)
        actor = _era_make_resumable_actor(
            run_id="run_synth_p1b",
            session_id=sid,
            session_key=skey,
            boot_key=bkey,
            conv_id="c_synth_p1b",
            req_id="r_synth_p1b",
            resp_id="rc_synth_p1b",
            init_tool_call_id=init_tc,
            spec=spec,
            initial_messages=msgs[:1],
        )
        pump_task = asyncio.create_task(asyncio.sleep(30.0))
        actor.pq_pump_task = pump_task

        orig_submit = actor.submit_tool_results

        async def _submit_and_seed(
            messages: Sequence[object],
            *,
            dsh_sandbox_mode: str = "",
            dsh_approval_policy: str = "",
        ) -> str:
            res = await orig_submit(
                messages,
                dsh_sandbox_mode=dsh_sandbox_mode,
                dsh_approval_policy=dsh_approval_policy,
            )
            _era_register_tool_on_actor(
                actor, tc_id=stale_tc, source="relay", tool_name="bash"
            )
            actor.decoder.is_completed = True
            actor.decoder.eod = True
            actor.run.answer_projector.update_snapshot(
                "Answer before quota fault.", final=True
            )
            actor.run.answer_projector.flush()
            fault = _m_ve_gemini_robin_pq_recovery._RobinPqFault(
                kind="QUOTA_OR_DOWNGRADE",
                grpc_status=8,
                old_status="RESOURCE_EXHAUSTED",
                service_method="ProcessQuery",
                raw_message="Synthetic quota exceeded terminal fault",
                rule_id="synth_quota",
            )
            actor.mux_queue.put_nowait(
                (
                    "pq_err",
                    _m_ve_gemini_robin_pq_recovery._RobinPqFaultError(
                        fault.raw_message, fault=fault
                    ),
                )
            )
            return res

        _era_setattr(actor, "submit_tool_results", _submit_and_seed)
        _m_ve_gemini_robin_state._robin_park_stream(sid, actor)
        orig_rec = _m_ve_gemini_robin_turn_reconcile._robin_reconcile_via_list_turns
        _ve_patch_global("_robin_reconcile_via_list_turns", _era_noop_reconcile)
        try:
            provider = _m_ve_gemini_robin_client.GeminiHTTPClient(
                [cred], backend="robin"
            )
            payload = _era_build_continuation_payload(spec, cred, msgs, sid)
            stream_gen, err_resp = await provider.chat_stream(spec, payload, msgs)
            if err_resp is not None or stream_gen is None:
                failures.append(f"PRESERVATION-1B: unexpected setup error: {err_resp}")
                return failures
            res = await _era_collect_sse_details(stream_gen)
            if not res["errors"]:
                failures.append(
                    "PRESERVATION-1B: expected SSE upstream error on terminal pq_err"
                )
            if "stop" in res["finish_reasons"]:
                failures.append(
                    f"PRESERVATION-1B: terminal pq_err must not emit finish_reason='stop': {res['finish_reasons']}"
                )
            if actor.run.outcome_state != "FAILED":
                failures.append(
                    f"PRESERVATION-1B: expected outcome_state='FAILED', got {actor.run.outcome_state!r}"
                )
        finally:
            _ve_patch_global("_robin_reconcile_via_list_turns", orig_rec)
            pump_task.cancel()
            try:
                await pump_task
            except asyncio.CancelledError:
                pass
            _m_ve_gemini_robin_state._robin_evict_specific_parked_actor(actor)
        return failures

    return cast(
        list[str],
        _era_run_async_with_task_guard(_run(), test_id="test_era_preservation_1b"),
    )


@selftest("gemini.robin", inline=True)
def test_era_preservation_1c() -> list[str]:
    """PRESERVATION-1C: pq_err with cancellation_state != 'NONE' stays cancelled."""

    async def _run() -> list[str]:
        failures: list[str] = []
        spec = _era_make_spec()
        cred = _era_make_cred()
        sid = "sid_synth_pres_1c"
        init_tc = "call_synth_init_p1c"
        stale_tc = "call_synth_undeliv_p1c"
        msgs = _era_make_tool_messages(
            user_text="cancelled pq_err test", tool_call_id=init_tc
        )
        base_payload = _era_build_continuation_payload(spec, cred, msgs, sid)
        skey = str(base_payload.get("_ve_session_key") or sid)
        bkey = str(base_payload.get("_ve_boot_key") or skey)
        actor = _era_make_resumable_actor(
            run_id="run_synth_p1c",
            session_id=sid,
            session_key=skey,
            boot_key=bkey,
            conv_id="c_synth_p1c",
            req_id="r_synth_p1c",
            resp_id="rc_synth_p1c",
            init_tool_call_id=init_tc,
            spec=spec,
            initial_messages=msgs[:1],
        )
        pump_task = asyncio.create_task(asyncio.sleep(30.0))
        actor.pq_pump_task = pump_task

        orig_submit = actor.submit_tool_results

        async def _submit_and_seed(
            messages: Sequence[object],
            *,
            dsh_sandbox_mode: str = "",
            dsh_approval_policy: str = "",
        ) -> str:
            res = await orig_submit(
                messages,
                dsh_sandbox_mode=dsh_sandbox_mode,
                dsh_approval_policy=dsh_approval_policy,
            )
            _era_register_tool_on_actor(
                actor, tc_id=stale_tc, source="relay", tool_name="bash"
            )
            actor.decoder.is_completed = True
            actor.decoder.eod = True
            actor.run.cancellation_state = "CANCELLED_BY_REMOTE"
            actor.run.answer_projector.update_snapshot(
                "Partial text before remote cancel.", final=True
            )
            actor.run.answer_projector.flush()
            fault = _m_ve_gemini_robin_pq_recovery._RobinPqFault(
                kind="TRANSPORT_OR_RPC_TRANSIENT",
                grpc_status=14,
                old_status="UNAVAILABLE",
                service_method="ProcessQuery",
                raw_message="Synthetic transport drop during remote cancel",
                rule_id="synth_transient",
            )
            actor.mux_queue.put_nowait(
                (
                    "pq_err",
                    _m_ve_gemini_robin_pq_recovery._RobinPqFaultError(
                        fault.raw_message, fault=fault
                    ),
                )
            )
            return res

        _era_setattr(actor, "submit_tool_results", _submit_and_seed)
        _m_ve_gemini_robin_state._robin_park_stream(sid, actor)
        orig_rec = _m_ve_gemini_robin_turn_reconcile._robin_reconcile_via_list_turns
        orig_fresh = _m_ve_gemini_robin_actor._RobinRunActor._ensure_fresh_access_token
        _ve_patch_global("_robin_reconcile_via_list_turns", _era_noop_reconcile)
        _era_setattr(
            _m_ve_gemini_robin_actor._RobinRunActor,
            "_ensure_fresh_access_token",
            _era_noop_ensure_fresh,
        )
        try:
            provider = _m_ve_gemini_robin_client.GeminiHTTPClient(
                [cred], backend="robin"
            )
            payload = _era_build_continuation_payload(spec, cred, msgs, sid)
            stream_gen, err_resp = await provider.chat_stream(spec, payload, msgs)
            if err_resp is not None or stream_gen is None:
                failures.append(f"PRESERVATION-1C: unexpected setup error: {err_resp}")
                return failures
            res = await _era_collect_sse_details(stream_gen)
            if "stop" in res["finish_reasons"]:
                failures.append(
                    f"PRESERVATION-1C: cancelled run must not emit finish_reason='stop': {res['finish_reasons']}"
                )
            if not res["errors"]:
                failures.append(
                    "PRESERVATION-1C: expected error event on cancelled pq_err"
                )
            if actor.run.cancellation_state == "NONE":
                failures.append(
                    "PRESERVATION-1C: cancellation_state was unexpectedly cleared"
                )
        finally:
            _ve_patch_global("_robin_reconcile_via_list_turns", orig_rec)
            _m_ve_gemini_robin_actor._RobinRunActor._ensure_fresh_access_token = (
                orig_fresh
            )
            pump_task.cancel()
            try:
                await pump_task
            except asyncio.CancelledError:
                pass
            _m_ve_gemini_robin_state._robin_evict_specific_parked_actor(actor)
        return failures

    return cast(
        list[str],
        _era_run_async_with_task_guard(_run(), test_id="test_era_preservation_1c"),
    )


@selftest("gemini.robin", inline=True)
def test_era_preservation_2() -> list[str]:
    """PRESERVATION-2: ert_session_complete filters & retires ERT; flush_cached_actor_only filters/retires/settles Relay."""

    async def _run() -> list[str]:
        failures: list[str] = []
        spec = _era_make_spec()
        cred = _era_make_cred()

        # Part A: ert_session_complete=True filters ERT-source tool and retires it without leaving a ghost.
        sid_a = "sid_synth_pres_2a"
        init_tc_a = "call_synth_init_p2a"
        ert_tc_a = "call_synth_ert_drop_p2a"
        msgs_a = _era_make_tool_messages(
            user_text="filter ert on ended session", tool_call_id=init_tc_a
        )
        base_a = _era_build_continuation_payload(spec, cred, msgs_a, sid_a)
        skey_a = str(base_a.get("_ve_session_key") or sid_a)
        bkey_a = str(base_a.get("_ve_boot_key") or skey_a)
        actor_a = _era_make_resumable_actor(
            run_id="run_synth_p2a",
            session_id=sid_a,
            session_key=skey_a,
            boot_key=bkey_a,
            conv_id="c_synth_p2a",
            req_id="r_synth_p2a",
            resp_id="rc_synth_p2a",
            init_tool_call_id=init_tc_a,
            spec=spec,
            initial_messages=msgs_a[:1],
        )
        actor_a.decoder.ert_session_complete = True
        pump_a = asyncio.create_task(asyncio.sleep(30.0))
        actor_a.pq_pump_task = pump_a
        expected_a = "Answer after ERT tool filtered and retired."

        orig_submit_a = actor_a.submit_tool_results

        async def _submit_a(
            messages: Sequence[object],
            *,
            dsh_sandbox_mode: str = "",
            dsh_approval_policy: str = "",
        ) -> str:
            res = await orig_submit_a(
                messages,
                dsh_sandbox_mode=dsh_sandbox_mode,
                dsh_approval_policy=dsh_approval_policy,
            )
            _era_register_tool_on_actor(
                actor_a, tc_id=ert_tc_a, source="ert", tool_name="bash"
            )
            ert_chunk = actor_a.decoder._make_chunk(
                {"tool_calls": [_era_make_tool_delta_item(tc_id=ert_tc_a, index=0)]}
            )
            actor_a.mux_queue.put_nowait(("ert_chunks", [ert_chunk]))
            actor_a.mux_queue.put_nowait(
                (
                    "pq",
                    _era_pq_answer_frame(
                        answer=expected_a,
                        conversation_id="c_synth_p2a",
                        request_id="r_synth_p2a",
                        response_id="rc_synth_p2a",
                        completed=True,
                    ),
                )
            )
            actor_a.mux_queue.put_nowait(("pq", _era_pq_eod_frame()))
            actor_a.mux_queue.put_nowait(("pq_eof", None))
            return res

        _era_setattr(actor_a, "submit_tool_results", _submit_a)
        _m_ve_gemini_robin_state._robin_park_stream(sid_a, actor_a)
        orig_rec = _m_ve_gemini_robin_turn_reconcile._robin_reconcile_via_list_turns
        _ve_patch_global("_robin_reconcile_via_list_turns", _era_noop_reconcile)
        try:
            provider = _m_ve_gemini_robin_client.GeminiHTTPClient(
                [cred], backend="robin"
            )
            payload_a = _era_build_continuation_payload(spec, cred, msgs_a, sid_a)
            stream_a, err_a = await provider.chat_stream(spec, payload_a, msgs_a)
            if err_a is not None or stream_a is None:
                failures.append(f"PRESERVATION-2A: unexpected error response: {err_a}")
            else:
                res_a = await _era_collect_sse_details(stream_a)
                if res_a["tool_deltas"]:
                    failures.append(
                        f"PRESERVATION-2A: ERT tool should be filtered, got {res_a['tool_deltas']}"
                    )
                if res_a["content"] != expected_a:
                    failures.append(
                        f"PRESERVATION-2A: expected {expected_a!r}, got {res_a['content']!r}"
                    )
                if actor_a.decoder.pending_tool_calls:
                    failures.append(
                        f"PRESERVATION-2A: ERT tool left ghost in pending_tool_calls: {actor_a.decoder.pending_tool_calls}"
                    )
                inv_a = actor_a.run.tool_ledger.by_public_id.get(ert_tc_a)
                if inv_a is None or inv_a.status != "ABORTED":
                    failures.append(
                        f"PRESERVATION-2A: expected ERT invocation status='ABORTED', got {inv_a!r}"
                    )
        finally:
            pump_a.cancel()
            try:
                await pump_a
            except asyncio.CancelledError:
                pass
            _m_ve_gemini_robin_state._robin_evict_specific_parked_actor(actor_a)

        # Part B: flush_cached_actor_only=True filters Relay tool, retires it, settles waiter, delivers answer.
        sid_b = "sid_synth_pres_2b"
        init_tc_b = "call_synth_init_p2b"
        relay_tc_b = "call_synth_relay_flush_p2b"
        relay_job_b = "job_synth_relay_flush_p2b"
        msgs_b = _era_make_tool_messages(
            user_text="flush cached actor with relay", tool_call_id=init_tc_b
        )
        base_b = _era_build_continuation_payload(spec, cred, msgs_b, sid_b)
        skey_b = str(base_b.get("_ve_session_key") or sid_b)
        bkey_b = str(base_b.get("_ve_boot_key") or skey_b)
        actor_b = _era_make_resumable_actor(
            run_id="run_synth_p2b",
            session_id=sid_b,
            session_key=skey_b,
            boot_key=bkey_b,
            conv_id="c_synth_p2b",
            req_id="r_synth_p2b",
            resp_id="rc_synth_p2b",
            init_tool_call_id=init_tc_b,
            spec=spec,
            initial_messages=msgs_b[:1],
        )
        expected_b = (
            "Cached final answer delivered while Relay tool filtered and settled."
        )
        actor_b.decoder.is_completed = True
        actor_b.decoder.eod = True
        actor_b.run.answer_projector.update_snapshot(expected_b, final=True)
        actor_b.run.answer_projector.flush()
        actor_b.decoder.emitted_answer_text = expected_b
        actor_b._finalize_parked_or_terminal_from_driver(
            outcome="SUCCEEDED", reason="turn_completed"
        )
        # Seed a stale Relay tool chunk + active Relay waiter in the cached queue
        _era_register_tool_on_actor(
            actor_b,
            tc_id=relay_tc_b,
            source="relay",
            tool_name="bash",
            job_id=relay_job_b,
        )
        loop = asyncio.get_running_loop()
        waiter_b: asyncio.Future[dict[str, object]] = loop.create_future()
        _m_ve_gemini_robin_relay_client._RELAY_HTTP_WAITERS[relay_job_b] = waiter_b
        relay_chunk_b = actor_b.decoder._make_chunk(
            {"tool_calls": [_era_make_tool_delta_item(tc_id=relay_tc_b, index=0)]}
        )
        ans_chunk_b = actor_b.decoder._make_chunk({"content": expected_b})
        actor_b.mux_queue.put_nowait(("ert_chunks", [relay_chunk_b, ans_chunk_b]))
        _m_ve_gemini_robin_state._robin_park_stream(sid_b, actor_b)
        try:
            provider = _m_ve_gemini_robin_client.GeminiHTTPClient(
                [cred], backend="robin"
            )
            payload_b = _era_build_continuation_payload(spec, cred, msgs_b, sid_b)
            stream_b, err_b = await provider.chat_stream(spec, payload_b, msgs_b)
            if err_b is not None or stream_b is None:
                failures.append(f"PRESERVATION-2B: unexpected error response: {err_b}")
            else:
                res_b = await _era_collect_sse_details(stream_b)
                if res_b["tool_deltas"]:
                    failures.append(
                        f"PRESERVATION-2B: Relay tool must be filtered during flush_cached_actor_only, got {res_b['tool_deltas']}"
                    )
                if res_b["content"] != expected_b:
                    failures.append(
                        f"PRESERVATION-2B: expected {expected_b!r}, got {res_b['content']!r}"
                    )
                if res_b["finish_reasons"] != ["stop"]:
                    failures.append(
                        f"PRESERVATION-2B: expected finish_reasons=['stop'], got {res_b['finish_reasons']}"
                    )
                if actor_b.decoder.pending_tool_calls:
                    failures.append(
                        f"PRESERVATION-2B: Relay tool not retired: {actor_b.decoder.pending_tool_calls}"
                    )
                if not waiter_b.done() or not waiter_b.result().get("is_error"):
                    failures.append(
                        "PRESERVATION-2B: Relay waiter Future not settled with is_error=True"
                    )
        finally:
            _m_ve_gemini_robin_relay_client._RELAY_HTTP_WAITERS.pop(relay_job_b, None)
            _ve_patch_global("_robin_reconcile_via_list_turns", orig_rec)
            _m_ve_gemini_robin_state._robin_evict_specific_parked_actor(actor_b)
        return failures

    return cast(
        list[str],
        _era_run_async_with_task_guard(_run(), test_id="test_era_preservation_2"),
    )


@selftest("gemini.robin", inline=True)
def test_era_preservation_3() -> list[str]:
    """PRESERVATION-3: Mixed delivered + undelivered pending_tool_calls on completed pq_eof never enters TOOL_HANDOFF."""

    async def _run() -> list[str]:
        failures: list[str] = []
        spec = _era_make_spec()
        cred = _era_make_cred()
        sid = "sid_synth_pres_3"
        init_tc = "call_synth_init_p3"
        delivered_tc = "call_synth_delivered_a_p3"
        undelivered_tc = "call_synth_undelivered_b_p3"
        msgs = _era_make_tool_messages(
            user_text="mixed delivered undelivered", tool_call_id=init_tc
        )
        base_payload = _era_build_continuation_payload(spec, cred, msgs, sid)
        skey = str(base_payload.get("_ve_session_key") or sid)
        bkey = str(base_payload.get("_ve_boot_key") or skey)
        actor = _era_make_resumable_actor(
            run_id="run_synth_p3",
            session_id=sid,
            session_key=skey,
            boot_key=bkey,
            conv_id="c_synth_p3",
            req_id="r_synth_p3",
            resp_id="rc_synth_p3",
            init_tool_call_id=init_tc,
            spec=spec,
            initial_messages=msgs[:1],
        )
        pump_task = asyncio.create_task(asyncio.sleep(30.0))
        actor.pq_pump_task = pump_task

        orig_submit = actor.submit_tool_results

        async def _submit_and_seed(
            messages: Sequence[object],
            *,
            dsh_sandbox_mode: str = "",
            dsh_approval_policy: str = "",
        ) -> str:
            res = await orig_submit(
                messages,
                dsh_sandbox_mode=dsh_sandbox_mode,
                dsh_approval_policy=dsh_approval_policy,
            )
            _era_register_tool_on_actor(
                actor, tc_id=delivered_tc, source="relay", tool_name="bash"
            )
            _era_register_tool_on_actor(
                actor, tc_id=undelivered_tc, source="relay", tool_name="bash"
            )
            # Deliver ONLY tool A to DSH so attempt.delivered_tool_ids has A while B stays undelivered
            chunk_a = actor.decoder._make_chunk(
                {"tool_calls": [_era_make_tool_delta_item(tc_id=delivered_tc, index=0)]}
            )
            actor.mux_queue.put_nowait(("ert_chunks", [chunk_a]))
            actor.mux_queue.put_nowait(
                (
                    "pq",
                    _era_pq_answer_frame(
                        answer="Answer alongside mixed pending tools.",
                        conversation_id="c_synth_p3",
                        request_id="r_synth_p3",
                        response_id="rc_synth_p3",
                        completed=True,
                    ),
                )
            )
            actor.mux_queue.put_nowait(("pq", _era_pq_eod_frame()))
            actor.mux_queue.put_nowait(("pq_eof", None))
            return res

        _era_setattr(actor, "submit_tool_results", _submit_and_seed)
        _m_ve_gemini_robin_state._robin_park_stream(sid, actor)
        orig_rec = _m_ve_gemini_robin_turn_reconcile._robin_reconcile_via_list_turns
        _ve_patch_global("_robin_reconcile_via_list_turns", _era_noop_reconcile)
        try:
            provider = _m_ve_gemini_robin_client.GeminiHTTPClient(
                [cred], backend="robin"
            )
            payload = _era_build_continuation_payload(spec, cred, msgs, sid)
            stream_gen, err_resp = await provider.chat_stream(spec, payload, msgs)
            if err_resp is not None or stream_gen is None:
                failures.append(f"PRESERVATION-3: unexpected setup error: {err_resp}")
                return failures
            res = await _era_collect_sse_details(stream_gen)
            if "tool_calls" in res["finish_reasons"]:
                failures.append(
                    f"PRESERVATION-3: must never enter finish_reason='tool_calls', got {res['finish_reasons']}"
                )
            if actor.run.attachment_state == "TOOL_HANDOFF":
                failures.append(
                    "PRESERVATION-3: must never park into TOOL_HANDOFF when mixed delivered/undelivered tools exist"
                )
            remaining_ids = [
                str(tc.get("id") or "")
                for tc in actor.decoder.pending_tool_calls
                if isinstance(tc, dict)
            ]
            if undelivered_tc not in remaining_ids:
                failures.append(
                    f"PRESERVATION-3: undelivered tool {undelivered_tc} must not be partially retired; remaining={remaining_ids}"
                )
            err_codes = [str(e.get("code") or "") for e in res["errors"]]
            if "remote_incomplete" not in err_codes:
                failures.append(
                    f"PRESERVATION-3: expected remote_incomplete fail-closed error, got errors={res['errors']}"
                )
        finally:
            _ve_patch_global("_robin_reconcile_via_list_turns", orig_rec)
            pump_task.cancel()
            try:
                await pump_task
            except asyncio.CancelledError:
                pass
            _m_ve_gemini_robin_state._robin_evict_specific_parked_actor(actor)
        return failures

    return cast(
        list[str],
        _era_run_async_with_task_guard(_run(), test_id="test_era_preservation_3"),
    )


@selftest("gemini.robin", inline=True)
def test_era_preservation_4() -> list[str]:
    """PRESERVATION-4: Mixed ERT+Relay chunk realigns Relay index without mutating input; content+filtered tool preserves content."""

    async def _run() -> list[str]:
        failures: list[str] = []
        spec = _era_make_spec()
        cred = _era_make_cred()

        # Part A: Same chunk carries ERT (index=0) + Relay (index=1) under ert_session_complete=True
        sid_a = "sid_synth_pres_4a"
        init_tc_a = "call_synth_init_p4a"
        ert_tc_a = "call_synth_mix_ert_p4a"
        relay_tc_a = "call_synth_mix_relay_p4a"
        msgs_a = _era_make_tool_messages(
            user_text="mixed ert relay chunk", tool_call_id=init_tc_a
        )
        base_a = _era_build_continuation_payload(spec, cred, msgs_a, sid_a)
        skey_a = str(base_a.get("_ve_session_key") or sid_a)
        bkey_a = str(base_a.get("_ve_boot_key") or skey_a)
        actor_a = _era_make_resumable_actor(
            run_id="run_synth_p4a",
            session_id=sid_a,
            session_key=skey_a,
            boot_key=bkey_a,
            conv_id="c_synth_p4a",
            req_id="r_synth_p4a",
            resp_id="rc_synth_p4a",
            init_tool_call_id=init_tc_a,
            spec=spec,
            initial_messages=msgs_a[:1],
        )
        actor_a.decoder.ert_session_complete = True
        pump_a = asyncio.create_task(asyncio.sleep(30.0))
        actor_a.pq_pump_task = pump_a

        raw_mixed_chunk: dict[str, object] = {}
        raw_mixed_snapshot: dict[str, object] = {}
        orig_submit_a = actor_a.submit_tool_results

        async def _submit_a(
            messages: Sequence[object],
            *,
            dsh_sandbox_mode: str = "",
            dsh_approval_policy: str = "",
        ) -> str:
            nonlocal raw_mixed_chunk, raw_mixed_snapshot
            res = await orig_submit_a(
                messages,
                dsh_sandbox_mode=dsh_sandbox_mode,
                dsh_approval_policy=dsh_approval_policy,
            )
            _era_register_tool_on_actor(
                actor_a, tc_id=ert_tc_a, source="ert", tool_name="bash"
            )
            _era_register_tool_on_actor(
                actor_a, tc_id=relay_tc_a, source="relay", tool_name="bash"
            )
            raw_mixed_chunk = actor_a.decoder._make_chunk(
                {
                    "tool_calls": [
                        _era_make_tool_delta_item(tc_id=ert_tc_a, index=0),
                        _era_make_tool_delta_item(tc_id=relay_tc_a, index=1),
                    ]
                }
            )
            raw_mixed_snapshot = json.loads(json.dumps(raw_mixed_chunk))
            actor_a.mux_queue.put_nowait(("ert_chunks", [raw_mixed_chunk]))
            actor_a.mux_queue.put_nowait(("pq_eof", None))
            return res

        _era_setattr(actor_a, "submit_tool_results", _submit_a)
        _m_ve_gemini_robin_state._robin_park_stream(sid_a, actor_a)
        orig_rec = _m_ve_gemini_robin_turn_reconcile._robin_reconcile_via_list_turns
        _ve_patch_global("_robin_reconcile_via_list_turns", _era_noop_reconcile)
        try:
            provider = _m_ve_gemini_robin_client.GeminiHTTPClient(
                [cred], backend="robin"
            )
            payload_a = _era_build_continuation_payload(spec, cred, msgs_a, sid_a)
            stream_a, err_a = await provider.chat_stream(spec, payload_a, msgs_a)
            if err_a is not None or stream_a is None:
                failures.append(f"PRESERVATION-4A: unexpected error response: {err_a}")
            else:
                res_a = await _era_collect_sse_details(stream_a)
                delivered = res_a["tool_deltas"]
                if len(delivered) != 1 or delivered[0].get("id") != relay_tc_a:
                    failures.append(
                        f"PRESERVATION-4A: expected only Relay tool {relay_tc_a}, got {delivered}"
                    )
                elif delivered[0].get("index") != 0:
                    failures.append(
                        f"PRESERVATION-4A: expected Relay tool index realigned to 0, got {delivered[0].get('index')}"
                    )
                if raw_mixed_chunk != raw_mixed_snapshot:
                    failures.append(
                        "PRESERVATION-4A: original input chunk dict was mutated in place"
                    )
                pending_ids = [
                    str(tc.get("id") or "")
                    for tc in actor_a.decoder.pending_tool_calls
                    if isinstance(tc, dict)
                ]
                if pending_ids != [relay_tc_a]:
                    failures.append(
                        f"PRESERVATION-4A: expected pending_tool_calls=[{relay_tc_a}], got {pending_ids}"
                    )
        finally:
            pump_a.cancel()
            try:
                await pump_a
            except asyncio.CancelledError:
                pass
            _m_ve_gemini_robin_state._robin_evict_specific_parked_actor(actor_a)

        # Part B: Chunk with both `content` and filtered ERT `tool_calls` strips `tool_calls` and keeps `content`
        sid_b = "sid_synth_pres_4b"
        init_tc_b = "call_synth_init_p4b"
        ert_tc_b = "call_synth_content_ert_p4b"
        msgs_b = _era_make_tool_messages(
            user_text="content plus filtered ert", tool_call_id=init_tc_b
        )
        base_b = _era_build_continuation_payload(spec, cred, msgs_b, sid_b)
        skey_b = str(base_b.get("_ve_session_key") or sid_b)
        bkey_b = str(base_b.get("_ve_boot_key") or skey_b)
        actor_b = _era_make_resumable_actor(
            run_id="run_synth_p4b",
            session_id=sid_b,
            session_key=skey_b,
            boot_key=bkey_b,
            conv_id="c_synth_p4b",
            req_id="r_synth_p4b",
            resp_id="rc_synth_p4b",
            init_tool_call_id=init_tc_b,
            spec=spec,
            initial_messages=msgs_b[:1],
        )
        actor_b.decoder.ert_session_complete = True
        pump_b = asyncio.create_task(asyncio.sleep(30.0))
        actor_b.pq_pump_task = pump_b
        visible_text = "Visible content preserved alongside filtered ERT tool."
        raw_content_chunk: dict[str, object] = {}
        raw_content_snapshot: dict[str, object] = {}

        orig_submit_b = actor_b.submit_tool_results

        async def _submit_b(
            messages: Sequence[object],
            *,
            dsh_sandbox_mode: str = "",
            dsh_approval_policy: str = "",
        ) -> str:
            nonlocal raw_content_chunk, raw_content_snapshot
            res = await orig_submit_b(
                messages,
                dsh_sandbox_mode=dsh_sandbox_mode,
                dsh_approval_policy=dsh_approval_policy,
            )
            _era_register_tool_on_actor(
                actor_b, tc_id=ert_tc_b, source="ert", tool_name="bash"
            )
            raw_content_chunk = actor_b.decoder._make_chunk(
                {
                    "content": visible_text,
                    "tool_calls": [_era_make_tool_delta_item(tc_id=ert_tc_b, index=0)],
                }
            )
            raw_content_snapshot = json.loads(json.dumps(raw_content_chunk))
            actor_b.mux_queue.put_nowait(("ert_chunks", [raw_content_chunk]))
            actor_b.decoder.is_completed = True
            actor_b.decoder.eod = True
            actor_b.run.answer_projector.update_snapshot(visible_text, final=True)
            actor_b.run.answer_projector.flush()
            actor_b.mux_queue.put_nowait(("pq_eof", None))
            return res

        _era_setattr(actor_b, "submit_tool_results", _submit_b)
        _m_ve_gemini_robin_state._robin_park_stream(sid_b, actor_b)
        try:
            provider = _m_ve_gemini_robin_client.GeminiHTTPClient(
                [cred], backend="robin"
            )
            payload_b = _era_build_continuation_payload(spec, cred, msgs_b, sid_b)
            stream_b, err_b = await provider.chat_stream(spec, payload_b, msgs_b)
            if err_b is not None or stream_b is None:
                failures.append(f"PRESERVATION-4B: unexpected error response: {err_b}")
            else:
                res_b = await _era_collect_sse_details(stream_b)
                if visible_text not in res_b["content"]:
                    failures.append(
                        f"PRESERVATION-4B: expected visible content {visible_text!r}, got {res_b['content']!r}"
                    )
                if res_b["tool_deltas"]:
                    failures.append(
                        f"PRESERVATION-4B: filtered ERT tool leaked into SSE: {res_b['tool_deltas']}"
                    )
                if raw_content_chunk != raw_content_snapshot:
                    failures.append(
                        "PRESERVATION-4B: original content+tool chunk dict was mutated in place"
                    )
        finally:
            _ve_patch_global("_robin_reconcile_via_list_turns", orig_rec)
            pump_b.cancel()
            try:
                await pump_b
            except asyncio.CancelledError:
                pass
            _m_ve_gemini_robin_state._robin_evict_specific_parked_actor(actor_b)
        return failures

    return cast(
        list[str],
        _era_run_async_with_task_guard(_run(), test_id="test_era_preservation_4"),
    )

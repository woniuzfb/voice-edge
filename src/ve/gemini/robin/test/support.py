from __future__ import annotations
from ve.gemini.robin.actor import _gemini_base_payload
from ve.gemini.robin.actor import GeminiTurnPlan

from typing import (
    Any,
    AsyncGenerator,
    cast,
)
import base64
import json

from ve.gemini.aistudio.playground_client import _direct_aistudio_chat_response
from ve.gemini.common.models import (
    GeminiModelSpec,
)
from ve.gemini.common.protobuf import (
    _pb_bytes_field,
    _pb_varint_field,
    _robin_pack_grpc_frames,
)
from ve.gemini.robin.actor import _RobinRunActor
from ve.gemini.robin.client import GeminiHTTPClient
from ve.gemini.robin.projectors import _RobinRunState
from ve.gemini.robin.stream_decoder import _RobinStreamDecoder

_GOLDEN_TURN1_ZLIB_B64 = (
    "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"
    "w03Ty0Vi7r+DimPv"
)

_GOLDEN_TURN2_ZLIB_B64 = (
    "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"
)

# Self-test fixtures never point at a real home directory: a fictional absolute
# workspace keeps the suite portable and leaks nothing about the developer's machine.
_SELFTEST_WORKSPACE = "/w/workspace"

_SELFTEST_WORKSPACE_FILE = f"{_SELFTEST_WORKSPACE}/voice_edge.py"

_SELFTEST_DSH_CHECKOUT = "/w/deepseek-harness"


def _relay_test_actor(
    run: _RobinRunState,
    decoder: _RobinStreamDecoder,
    ert_response: Any = None,
) -> _RobinRunActor:
    """Build a real actor over a real decoder/ledger pair (no stubs for channel logic)."""

    class _FakeSession:
        closed = False

        async def close(self) -> None:
            return None

    return _RobinRunActor(
        session_id=run.client_session_id,
        session_key=run.session_key,
        boot_key=run.boot_key or run.session_key,
        full_key=run.full_key,
        http_session=cast(Any, _FakeSession()),
        response=None,
        iterator=None,
        decoder=decoder,
        run=run,
        ert_response=ert_response,
    )


def _relay_test_http_request(
    path: str,
    *,
    query: str = "",
    method: str = "GET",
    headers: dict[str, str] | None = None,
    body: bytes = b"",
) -> dict[str, Any]:
    return {
        "type": "http_request",
        "connection_id": "ws_selftest_0001",
        "http_id": "h_selftest_0001",
        "method": method,
        "path": path,
        "query": query,
        "headers": dict(headers or {}),
        "body_b64": base64.b64encode(body).decode("ascii") if body else "",
    }


async def _selftest_consume_sse_chunks(
    sse_iter: AsyncGenerator[bytes, None],
) -> tuple[dict[str, Any], str | None, dict[str, Any] | None, bool]:
    """Consume an OpenAI SSE byte iterator and aggregate content, reasoning, and indexed `tool_calls` deltas."""
    content_parts: list[str] = []
    reasoning_parts: list[str] = []
    tc_by_index: dict[int, dict[str, Any]] = {}
    finish_reason: str | None = None
    usage_out: dict[str, Any] | None = None
    saw_done = False
    async for raw_b in sse_iter:
        for line in raw_b.decode("utf-8", errors="replace").splitlines():
            if not line.startswith("data:"):
                continue
            payload_s = line[5:].strip()
            if not payload_s:
                continue
            if payload_s == "[DONE]":
                saw_done = True
                continue
            evt = json.loads(payload_s)
            if isinstance(evt.get("usage"), dict):
                usage_out = evt["usage"]
            for ch in evt.get("choices") or ():
                if ch.get("finish_reason"):
                    finish_reason = str(ch["finish_reason"])
                delta = ch.get("delta") or {}
                if delta.get("reasoning_content"):
                    reasoning_parts.append(str(delta["reasoning_content"]))
                if delta.get("content"):
                    content_parts.append(str(delta["content"]))
                if isinstance(delta.get("tool_calls"), list):
                    for tc_delta in delta["tool_calls"]:
                        if not isinstance(tc_delta, dict):
                            continue
                        idx = int(tc_delta.get("index", len(tc_by_index)))
                        slot = tc_by_index.get(idx)
                        if slot is None:
                            slot = {
                                "index": idx,
                                "id": "",
                                "type": "function",
                                "function": {"name": "", "arguments": ""},
                            }
                            tc_by_index[idx] = slot
                        if tc_delta.get("id"):
                            slot["id"] = str(tc_delta["id"])
                        if tc_delta.get("type"):
                            slot["type"] = str(tc_delta["type"])
                        fn_delta = tc_delta.get("function")
                        if isinstance(fn_delta, dict):
                            if fn_delta.get("name"):
                                slot["function"]["name"] = str(fn_delta["name"])
                            if fn_delta.get("arguments"):
                                slot["function"]["arguments"] += str(
                                    fn_delta["arguments"]
                                )
    asst_msg: dict[str, Any] = {
        "role": "assistant",
        "content": "".join(content_parts),
    }
    if reasoning_parts:
        asst_msg["reasoning_content"] = "".join(reasoning_parts)
    if tc_by_index:
        asst_msg["tool_calls"] = [tc_by_index[k] for k in sorted(tc_by_index)]
    return asst_msg, finish_reason, usage_out, saw_done


async def _selftest_drive_turn(
    client: GeminiHTTPClient,
    spec: GeminiModelSpec,
    body: dict[str, Any],
    messages: list[dict[str, Any]],
    *,
    credential_id: str = "cred_selftest",
    append_assistant: bool = True,
) -> dict[str, Any]:
    """Drive `_gemini_base_payload` + `client.chat_stream` end-to-end and reconstruct the streamed assistant turn."""
    base = _gemini_base_payload(spec, body, messages, credential_id=credential_id)
    plan_initial = base.get("_ve_turn_plan")
    assert isinstance(plan_initial, GeminiTurnPlan)
    gen, err_resp = await client.chat_stream(spec, dict(base), messages)
    plan_final = base.get("_ve_turn_plan")
    assert isinstance(plan_final, GeminiTurnPlan)
    if err_resp is not None:
        raw_err = bytes(err_resp.body).decode("utf-8", errors="replace")
        return {
            "status_code": err_resp.status_code,
            "error": json.loads(raw_err) if raw_err.strip() else {},
            "plan": plan_final,
            "base": base,
        }
    assert gen is not None
    asst_msg, finish_reason, usage_out, saw_done = await _selftest_consume_sse_chunks(
        gen
    )
    assert saw_done is True
    if append_assistant:
        messages.append(asst_msg)
    return {
        "status_code": 200,
        "assistant": asst_msg,
        "finish_reason": finish_reason,
        "usage": usage_out,
        "plan": plan_final,
        "base": base,
    }


async def _selftest_drive_aistudio_turn(
    spec: GeminiModelSpec,
    body: dict[str, Any],
    messages: list[dict[str, Any]],
    *,
    stream_mode: bool = True,
    append_assistant: bool = True,
) -> dict[str, Any]:
    """Drive `_direct_aistudio_chat_response` end-to-end (streaming or non-streaming) and reconstruct the response."""
    resp = await _direct_aistudio_chat_response(spec, body, messages, stream_mode)
    plan_final = body.get("_ve_turn_plan")
    assert isinstance(plan_final, GeminiTurnPlan)
    if stream_mode and hasattr(resp, "body_iterator"):
        asst_msg, finish_reason, usage_out, saw_done = (
            await _selftest_consume_sse_chunks(resp.body_iterator)  # type: ignore[arg-type]
        )
        assert saw_done is True
        if append_assistant:
            messages.append(asst_msg)
        return {
            "status_code": resp.status_code,
            "assistant": asst_msg,
            "finish_reason": finish_reason,
            "usage": usage_out,
            "plan": plan_final,
        }
    raw_json = json.loads(bytes(resp.body).decode("utf-8", errors="replace"))
    if resp.status_code != 200:
        return {
            "status_code": resp.status_code,
            "error": raw_json,
            "plan": plan_final,
        }
    ch0 = (raw_json.get("choices") or [{}])[0]
    asst_msg = dict(ch0.get("message") or {"role": "assistant", "content": ""})
    if append_assistant:
        messages.append(asst_msg)
    return {
        "status_code": resp.status_code,
        "assistant": asst_msg,
        "finish_reason": ch0.get("finish_reason"),
        "usage": raw_json.get("usage"),
        "plan": plan_final,
    }


def _selftest_mk_pq_frame(
    conv_id: str,
    req_id: str,
    resp_id: str,
    *,
    answer: str = "",
    thought: str = "",
    completed: bool = False,
    eod: bool = False,
    error_code: int = 0,
    error_msg: str = "",
) -> bytes:
    """Build a genuine gRPC-framed ProcessQueryResponse protobuf payload for self-tests."""
    if error_msg:
        err_body = _pb_varint_field(1, error_code or 13) + _pb_bytes_field(2, error_msg)
        return _robin_pack_grpc_frames([_pb_bytes_field(1005, err_body)])
    cand = _pb_bytes_field(1, resp_id)
    if answer:
        cand += _pb_bytes_field(2, _pb_bytes_field(1, answer))
    if thought:
        cand += _pb_bytes_field(12, _pb_bytes_field(1, thought))
    if completed:
        cand += _pb_varint_field(19, 2)
    ids_msg = _pb_bytes_field(1, conv_id) + _pb_bytes_field(2, req_id)
    inner = _pb_bytes_field(1, cand) + _pb_bytes_field(2, ids_msg)
    outer = _pb_bytes_field(1, inner)
    if eod:
        outer += _pb_varint_field(2, 1)
    return _robin_pack_grpc_frames([_pb_bytes_field(1003, outer)])


def _selftest_mk_list_turns_payload(
    conv_id: str,
    req_id: str,
    resp_id: str,
    *,
    answer: str = "",
    completed: bool = True,
) -> bytes:
    """Build a genuine gRPC-framed ListConversationTurnsResponse protobuf payload."""
    turn_id = _pb_bytes_field(1, conv_id) + _pb_bytes_field(2, req_id)
    resp_msg = _pb_bytes_field(1, resp_id)
    if answer:
        resp_msg += _pb_bytes_field(2, _pb_bytes_field(1, answer))
    if completed:
        resp_msg += _pb_varint_field(19, 2)
    turn_msg = _pb_bytes_field(1, turn_id) + _pb_bytes_field(
        4, _pb_bytes_field(1, resp_msg)
    )
    return _robin_pack_grpc_frames([_pb_bytes_field(1, turn_msg)])

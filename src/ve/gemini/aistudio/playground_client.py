from __future__ import annotations
from ve.gemini.aistudio.common import _AisSessionState

from typing import (
    Any,
    AsyncGenerator,
)
from starlette.responses import JSONResponse, Response
import asyncio
import json
import time
import uuid

import ve.gemini.common.flight_recorder as _m_ve_gemini_common_flight_recorder
from ve.gemini.aistudio.build_client import _direct_aistudio_build_chat_response
from ve.gemini.aistudio.build_store import (
    _ais_normalize_auth_error,
    _gemini_resolve_aistudio_turn_plan,
)
from ve.gemini.aistudio.common import (
    AISTUDIO_GENERATE_CONTENT_URL,
    _AIS_THOUGHT_SIG_STORE,
    _AisStopSequenceMatcher,
    _ais_encode_playground_request,
    _ais_extract_stale_edit_retries,
    _ais_get_model_info,
    _ais_model_attribution_banner,
)
from ve.gemini.aistudio.decoder import _AisSparseStreamDecoder
from ve.gemini.aistudio.runtime import (
    AIS_BROWSER_RUNTIME,
    _AIS_RETRY_BACKOFF_BASE_SECONDS,
    _ais_compute_transient_retry_delay,
    _ais_extract_user_query_and_prompt_context,
    _ais_is_transient_retryable_rpc_error,
    _ais_resolve_or_create_session,
    _ais_resolve_playground_history_title,
    _ais_sync_playground_history,
)
from ve.gemini.common.flight_recorder import _gemini_debug_log_event
from ve.gemini.common.models import (
    GeminiModelSpec,
    TurnRequestKind,
)
from ve.gemini.common.store import (
    _VE_UNCOMPACT_MARKER,
    _dsh_extract_title_request_boot_key,
)
from ve.gemini.robin.payload import _gemini_parse_transcript
from ve.gemini.robin.state import _robin_unmark_session_compacted
from ve.providers.opencode import _opencode_sse_response


async def _direct_aistudio_chat_response(
    spec: GeminiModelSpec,
    body: dict[str, Any],
    messages: list[Any],
    stream_mode: bool,
    *,
    request: Any = None,
) -> Response:
    """Execute an OpenAI `/v1/chat/completions` request via AI Studio (`Playground` or `Build`)."""
    pass
    if spec.aistudio_mode == "build":
        return await _direct_aistudio_build_chat_response(
            spec, body, messages, stream_mode, request=request
        )
    completion_id = f"chatcmpl-ais-{uuid.uuid4().hex[:24]}"
    created_ts = int(time.time())

    raw_tools = body.get("tools")
    has_tools = isinstance(raw_tools, list) and bool(raw_tools)
    pre_view = _gemini_parse_transcript(
        messages, body=body, tools=raw_tools, backend="aistudio"
    )
    if pre_view.is_uncompact_req:
        sess_state: _AisSessionState | None = None
        session_id = "default"
        boot_key = ""
        full_key = ""
        query_txt = _VE_UNCOMPACT_MARKER
        prompt_ctx = pre_view.prompt_context
        stale_edit_retries: list[tuple[str, dict[str, Any]]] = []
        transcript = pre_view
    elif pre_view.is_title_req:
        title_boot_key, query_txt = _dsh_extract_title_request_boot_key(
            messages, principal_id="aistudio"
        )
        session_id = title_boot_key or "default"
        boot_key = title_boot_key
        full_key = ""
        sess_state = None
        prompt_ctx = pre_view.prompt_context
        stale_edit_retries = []
        transcript = pre_view
    else:
        sess_state, session_id, boot_key, full_key = _ais_resolve_or_create_session(
            messages, body=body
        )
        query_txt, prompt_ctx = _ais_extract_user_query_and_prompt_context(
            messages, sess_state
        )
        stale_edit_retries = _ais_extract_stale_edit_retries(messages, sess_state)
        transcript = _gemini_parse_transcript(
            messages,
            body=body,
            tools=raw_tools,
            backend="aistudio",
            ais_session=sess_state,
        )

    _m_ve_gemini_common_flight_recorder._GEMINI_ACTIVE_AIS_SESSION_ID = session_id
    plan = _gemini_resolve_aistudio_turn_plan(
        messages,
        body=body,
        tools=raw_tools,
        session_id=session_id,
        boot_key=boot_key,
        full_key=full_key,
        query_text=query_txt,
        prompt_context=prompt_ctx,
        stale_edit_retries=stale_edit_retries,
        ais_session=sess_state,
        transcript=transcript,
    )
    req_kind = plan.request_kind
    is_title_req = req_kind == TurnRequestKind.AUX_TITLE
    is_compaction_req = req_kind == TurnRequestKind.AUX_COMPACTION
    is_auxiliary_req = transcript.is_auxiliary_req
    report_usage = not is_auxiliary_req

    if req_kind == TurnRequestKind.AUX_UNCOMPACT:
        _robin_unmark_session_compacted(messages, credential_id="aistudio", body=body)
        if stream_mode:

            async def _ais_uncompact_sse() -> AsyncGenerator[bytes, None]:
                c_body = {
                    "id": completion_id,
                    "object": "chat.completion.chunk",
                    "created": created_ts,
                    "model": spec.public_id,
                    "choices": [
                        {
                            "index": 0,
                            "delta": {"role": "assistant", "content": ""},
                            "finish_reason": None,
                        }
                    ],
                }
                c_end = {
                    "id": completion_id,
                    "object": "chat.completion.chunk",
                    "created": created_ts,
                    "model": spec.public_id,
                    "choices": [
                        {
                            "index": 0,
                            "delta": {},
                            "finish_reason": "stop",
                        }
                    ],
                }
                yield f"data: {json.dumps(c_body, ensure_ascii=False)}\n\n".encode(
                    "utf-8"
                )
                yield f"data: {json.dumps(c_end, ensure_ascii=False)}\n\n".encode(
                    "utf-8"
                )
                yield b"data: [DONE]\n\n"

            return _opencode_sse_response(_ais_uncompact_sse())

        return JSONResponse(
            {
                "id": completion_id,
                "object": "chat.completion",
                "created": created_ts,
                "model": spec.public_id,
                "choices": [
                    {
                        "index": 0,
                        "message": {"role": "assistant", "content": ""},
                        "finish_reason": "stop",
                    }
                ],
            }
        )

    dsh_policy = transcript.policy
    last_role = (
        str(messages[-1].get("role") or "")
        if messages and isinstance(messages[-1], dict)
        else ""
    )
    tail_roles = [
        str(m.get("role") or "") for m in messages[-4:] if isinstance(m, dict)
    ]

    _gemini_debug_log_event(
        session_id,
        "dsh_request",
        {
            "model": spec.public_id,
            "endpoint": spec.endpoint,
            "session_id": session_id,
            "boot_key": boot_key,
            "full_key": full_key,
            "request_kind": req_kind,
            "client_kind": transcript.client_kind,
            "transcript_summary": transcript.summary_dict(),
            "is_title_request": is_title_req,
            "is_compaction_request": is_compaction_req,
            "last_role": last_role,
            "tail_roles": tail_roles,
            "dsh_sandbox_mode": dsh_policy["sandbox_mode"],
            "dsh_approval_policy": dsh_policy["approval_policy"],
            "query_text": query_txt,
            "prompt_context_len": len(prompt_ctx),
            "has_tools": has_tools,
            "messages_count": len(messages),
        },
    )

    if req_kind == TurnRequestKind.AUX_TITLE:
        resolved_title = await _ais_resolve_playground_history_title(messages)
        _gemini_debug_log_event(
            session_id,
            "title_resolved",
            {"title": resolved_title, "source": "aistudio_playground_history"},
        )
        if stream_mode:

            async def _title_sse() -> AsyncGenerator[bytes, None]:
                c_body = {
                    "id": completion_id,
                    "object": "chat.completion.chunk",
                    "created": created_ts,
                    "model": spec.public_id,
                    "choices": [
                        {
                            "index": 0,
                            "delta": {"role": "assistant", "content": resolved_title},
                            "finish_reason": None,
                        }
                    ],
                }
                c_end = {
                    "id": completion_id,
                    "object": "chat.completion.chunk",
                    "created": created_ts,
                    "model": spec.public_id,
                    "choices": [
                        {
                            "index": 0,
                            "delta": {},
                            "finish_reason": "stop",
                        }
                    ],
                }
                yield f"data: {json.dumps(c_body, ensure_ascii=False)}\n\n".encode(
                    "utf-8"
                )
                yield f"data: {json.dumps(c_end, ensure_ascii=False)}\n\n".encode(
                    "utf-8"
                )
                yield b"data: [DONE]\n\n"

            return _opencode_sse_response(_title_sse())

        return JSONResponse(
            {
                "id": completion_id,
                "object": "chat.completion",
                "created": created_ts,
                "model": spec.public_id,
                "choices": [
                    {
                        "index": 0,
                        "message": {"role": "assistant", "content": resolved_title},
                        "finish_reason": "stop",
                    }
                ],
            }
        )

    if req_kind == TurnRequestKind.SHORT_CIRCUIT_POST_NOTICE:
        _gemini_debug_log_event(
            session_id,
            "post_turn_job_notice_ignored",
            {
                "source": "aistudio_playground",
                "messages_count": len(messages),
            },
        )
        if stream_mode:

            async def _ais_notice_ack_sse() -> AsyncGenerator[bytes, None]:
                c_role = {
                    "id": completion_id,
                    "object": "chat.completion.chunk",
                    "created": created_ts,
                    "model": spec.public_id,
                    "choices": [
                        {
                            "index": 0,
                            "delta": {"role": "assistant", "content": ""},
                            "finish_reason": None,
                        }
                    ],
                }
                c_end = {
                    "id": completion_id,
                    "object": "chat.completion.chunk",
                    "created": created_ts,
                    "model": spec.public_id,
                    "choices": [
                        {
                            "index": 0,
                            "delta": {},
                            "finish_reason": "stop",
                        }
                    ],
                }
                yield f"data: {json.dumps(c_role, ensure_ascii=False)}\n\n".encode(
                    "utf-8"
                )
                yield f"data: {json.dumps(c_end, ensure_ascii=False)}\n\n".encode(
                    "utf-8"
                )
                yield b"data: [DONE]\n\n"

            return _opencode_sse_response(_ais_notice_ack_sse())

        return JSONResponse(
            {
                "id": completion_id,
                "object": "chat.completion",
                "created": created_ts,
                "model": spec.public_id,
                "choices": [
                    {
                        "index": 0,
                        "message": {"role": "assistant", "content": ""},
                        "finish_reason": "stop",
                    }
                ],
            }
        )

    if req_kind == TurnRequestKind.SHORT_CIRCUIT_STALE_EDIT and sess_state is not None:
        synth_tcs: list[dict[str, Any]] = []
        for orig_cid, edit_args in stale_edit_retries:
            sess_state.stale_retried_call_ids.add(orig_cid)
            target_fp = str(
                edit_args.get("file_path") or edit_args.get("path") or ""
            ).strip()
            read_args = {"file_path": target_fp, "offset": 1, "limit": 1}
            synth_tcs.append(
                {
                    "index": len(synth_tcs),
                    "id": f"call_reread_{uuid.uuid4().hex[:12]}",
                    "type": "function",
                    "function": {
                        "name": "read",
                        "arguments": json.dumps(read_args, ensure_ascii=False),
                    },
                }
            )
            synth_tcs.append(
                {
                    "index": len(synth_tcs),
                    "id": f"call_reedit_{uuid.uuid4().hex[:12]}",
                    "type": "function",
                    "function": {
                        "name": "edit",
                        "arguments": json.dumps(edit_args, ensure_ascii=False),
                    },
                }
            )
        sess_state.active_pending_hop_key = ",".join(
            str(tc.get("id") or "").strip()
            for tc in synth_tcs
            if isinstance(tc, dict) and str(tc.get("id") or "").strip()
        )
        _gemini_debug_log_event(
            session_id,
            "ais_stale_edit_autoheal",
            {
                "retried_call_ids": [cid for cid, _ in stale_edit_retries],
                "synthesized_calls_count": len(synth_tcs),
            },
        )
        if stream_mode:

            async def _autoheal_sse() -> AsyncGenerator[bytes, None]:
                c_tc = {
                    "id": completion_id,
                    "object": "chat.completion.chunk",
                    "created": created_ts,
                    "model": spec.public_id,
                    "choices": [
                        {
                            "index": 0,
                            "delta": {
                                "role": "assistant",
                                "tool_calls": synth_tcs,
                            },
                            "finish_reason": None,
                        }
                    ],
                }
                c_fin = {
                    "id": completion_id,
                    "object": "chat.completion.chunk",
                    "created": created_ts,
                    "model": spec.public_id,
                    "choices": [
                        {
                            "index": 0,
                            "delta": {},
                            "finish_reason": "tool_calls",
                        }
                    ],
                }
                yield f"data: {json.dumps(c_tc, ensure_ascii=False)}\n\n".encode(
                    "utf-8"
                )
                yield f"data: {json.dumps(c_fin, ensure_ascii=False)}\n\n".encode(
                    "utf-8"
                )
                yield b"data: [DONE]\n\n"

            return _opencode_sse_response(_autoheal_sse())

        return JSONResponse(
            {
                "id": completion_id,
                "object": "chat.completion",
                "created": created_ts,
                "model": spec.public_id,
                "choices": [
                    {
                        "index": 0,
                        "message": {
                            "role": "assistant",
                            "content": None,
                            "tool_calls": synth_tcs,
                        },
                        "finish_reason": "tool_calls",
                    }
                ],
            }
        )

    stop_raw = body.get("stop")
    stop_list: list[str] = (
        [stop_raw]
        if isinstance(stop_raw, str) and stop_raw
        else [str(s) for s in stop_raw if isinstance(s, str) and s]
        if isinstance(stop_raw, list)
        else []
    )
    stop_matcher = _AisStopSequenceMatcher(stop_list)

    try:
        req_wire, contract, digest, page_prompt, has_system = (
            _ais_encode_playground_request(
                spec,
                body,
                messages,
                timezone=AIS_BROWSER_RUNTIME.timezone,
                sess_state=sess_state,
            )
        )
    except ValueError as exc:
        _gemini_debug_log_event(
            session_id,
            "ais_error",
            {"stage": "encode_request", "error": str(exc)},
        )
        return JSONResponse(
            {
                "error": {
                    "message": str(exc),
                    "type": "invalid_request_error",
                }
            },
            status_code=400,
        )

    model_info = _ais_get_model_info(spec.upstream_id)
    req_max = body.get("max_completion_tokens") or body.get("max_tokens")
    total_target_tokens = (
        min(int(req_max), model_info.output_limit)
        if isinstance(req_max, int) and req_max > 0
        else model_info.output_limit
    )
    attribution_banner = _ais_model_attribution_banner(spec)
    is_tool_continuation = req_kind == TurnRequestKind.IN_FLIGHT_TOOL_CONTINUATION

    async def _generate_sse() -> AsyncGenerator[bytes, None]:
        role_sent = False
        banner_sent = bool(is_auxiliary_req or is_tool_continuation)
        cur_wire = req_wire
        cur_digest = digest
        cur_page_prompt = page_prompt
        accumulated_tool_calls: list[dict[str, Any]] = []
        accumulated_reasoning: list[str] = []
        accumulated_answer: list[str] = []
        final_usage: dict[str, Any] | None = None
        final_finish_reason = "stop"
        t_start = time.monotonic()

        def _make_banner_sse_bytes() -> bytes:
            nonlocal role_sent, banner_sent
            banner_sent = True
            delta_b: dict[str, Any] = {"reasoning_content": f"{attribution_banner}\n\n"}
            if not role_sent:
                delta_b["role"] = "assistant"
                role_sent = True
            payload_b = {
                "id": completion_id,
                "object": "chat.completion.chunk",
                "created": created_ts,
                "model": spec.public_id,
                "choices": [{"index": 0, "delta": delta_b, "finish_reason": None}],
            }
            return f"data: {json.dumps(payload_b, ensure_ascii=False)}\n\n".encode(
                "utf-8"
            )

        for round_idx in range(4):
            saved_stop_pending = stop_matcher._pending
            for retry_attempt in range(3):
                stop_matcher._pending = saved_stop_pending
                stop_matcher.stopped = False
                decoder = _AisSparseStreamDecoder(has_system=has_system)
                raw_chunks: list[str] = []
                http_status = 200
                stream_aborted_by_stop = False
                had_round_output = False
                explicit_err_msg = ""
                explicit_err_code: Any = None
                explicit_err_status = 502

                _gemini_debug_log_event(
                    session_id,
                    "ais_stream_start",
                    {
                        "round_idx": round_idx,
                        "retry_attempt": retry_attempt,
                        "model": spec.upstream_id,
                        "root_slots": len(cur_wire),
                        "digest": cur_digest,
                        "page_prompt_len": len(cur_page_prompt),
                        "has_system": has_system,
                        "has_tools": bool(contract.tools_wire),
                        "continuation_token_present": bool(
                            len(cur_wire) > 16 and cur_wire[16]
                        ),
                    },
                )

                try:
                    async for frame_msg in AIS_BROWSER_RUNTIME.stream_rpc(
                        url=AISTUDIO_GENERATE_CONTENT_URL,
                        body_wire=cur_wire,
                        digest=cur_digest,
                        page_prompt=cur_page_prompt,
                        model=spec.upstream_id,
                        proof_field=5,
                        companion_count_tokens=(
                            round_idx == 0
                            and retry_attempt == 0
                            and bool(cur_page_prompt)
                        ),
                        request=request,
                        session_id=session_id,
                    ):
                        mtype = str(frame_msg.get("type") or "")
                        if mtype == "AIS_HEAD":
                            http_status = int(frame_msg.get("status") or 200)
                            _gemini_debug_log_event(
                                session_id,
                                "ais_head",
                                {
                                    "round_idx": round_idx,
                                    "retry_attempt": retry_attempt,
                                    "status": http_status,
                                },
                            )
                        elif mtype == "AIS_ERROR":
                            explicit_err_msg = str(
                                frame_msg.get("message") or "AI Studio bridge error"
                            )
                            explicit_err_code = frame_msg.get("code")
                            explicit_err_status = int(
                                frame_msg.get("httpStatus") or 502
                            )
                            break
                        elif mtype == "AIS_CHUNK":
                            chunk_data = str(frame_msg.get("data") or "")
                            raw_chunks.append(chunk_data)
                            if http_status >= 400:
                                continue
                            for ev in decoder.feed(chunk_data):
                                ev_type = ev.get("type")
                                if ev_type == "reasoning":
                                    had_round_output = True
                                    if not banner_sent:
                                        yield _make_banner_sse_bytes()
                                    accumulated_reasoning.append(ev["text"])
                                    delta_obj: dict[str, Any] = {
                                        "reasoning_content": ev["text"]
                                    }
                                    if not role_sent:
                                        delta_obj["role"] = "assistant"
                                        role_sent = True
                                    chunk_payload = {
                                        "id": completion_id,
                                        "object": "chat.completion.chunk",
                                        "created": created_ts,
                                        "model": spec.public_id,
                                        "choices": [
                                            {
                                                "index": 0,
                                                "delta": delta_obj,
                                                "finish_reason": None,
                                            }
                                        ],
                                    }
                                    yield f"data: {json.dumps(chunk_payload, ensure_ascii=False)}\n\n".encode(
                                        "utf-8"
                                    )
                                elif ev_type == "text":
                                    emit_txt, hit_stop = stop_matcher.push(ev["text"])
                                    if emit_txt:
                                        had_round_output = True
                                        if not banner_sent:
                                            yield _make_banner_sse_bytes()
                                        accumulated_answer.append(emit_txt)
                                        delta_obj = {"content": emit_txt}
                                        if not role_sent:
                                            delta_obj["role"] = "assistant"
                                            role_sent = True
                                        chunk_payload = {
                                            "id": completion_id,
                                            "object": "chat.completion.chunk",
                                            "created": created_ts,
                                            "model": spec.public_id,
                                            "choices": [
                                                {
                                                    "index": 0,
                                                    "delta": delta_obj,
                                                    "finish_reason": None,
                                                }
                                            ],
                                        }
                                        yield f"data: {json.dumps(chunk_payload, ensure_ascii=False)}\n\n".encode(
                                            "utf-8"
                                        )
                                    if hit_stop:
                                        stream_aborted_by_stop = True
                                        decoder.finished = True
                                        decoder.finish_reason = "stop"
                                        break
                                elif ev_type == "tool_call":
                                    had_round_output = True
                                    flushed = stop_matcher.flush()
                                    if flushed:
                                        if not banner_sent:
                                            yield _make_banner_sse_bytes()
                                        accumulated_answer.append(flushed)
                                        delta_obj = {"content": flushed}
                                        if not role_sent:
                                            delta_obj["role"] = "assistant"
                                            role_sent = True
                                        yield f"data: {json.dumps({'id': completion_id, 'object': 'chat.completion.chunk', 'created': created_ts, 'model': spec.public_id, 'choices': [{'index': 0, 'delta': delta_obj, 'finish_reason': None}]}, ensure_ascii=False)}\n\n".encode(
                                            "utf-8"
                                        )
                                    tc = dict(ev["tool_call"])
                                    tc["index"] = len(accumulated_tool_calls)
                                    accumulated_tool_calls.append(tc)
                                    _gemini_debug_log_event(
                                        session_id,
                                        "ais_tool_call",
                                        {
                                            "id": tc.get("id"),
                                            "name": (tc.get("function") or {}).get(
                                                "name"
                                            ),
                                            "has_signature": bool(
                                                tc.get("extra_content")
                                            ),
                                        },
                                    )
                except Exception as exc:
                    explicit_err_msg = str(exc) or type(exc).__name__
                    explicit_err_code = (
                        "timeout" if isinstance(exc, TimeoutError) else "bridge_error"
                    )
                    explicit_err_status = 504 if isinstance(exc, TimeoutError) else 502

                if explicit_err_msg:
                    if retry_attempt < 2 and _ais_is_transient_retryable_rpc_error(
                        explicit_err_status,
                        explicit_err_msg,
                        had_emitted_content=had_round_output,
                    ):
                        wait_delay = _ais_compute_transient_retry_delay(
                            explicit_err_status, explicit_err_msg, retry_attempt
                        )
                        _gemini_debug_log_event(
                            session_id,
                            "ais_transient_retry",
                            {
                                "round_idx": round_idx,
                                "retry_attempt": retry_attempt + 1,
                                "http_status": explicit_err_status,
                                "wait_sec": round(wait_delay, 2),
                                "message": explicit_err_msg,
                            },
                        )
                        await asyncio.sleep(wait_delay)
                        continue
                    if sess_state is not None:
                        sess_state.active_pending_hop_key = ""
                    norm_exp_msg, norm_exp_status, is_exp_auth = (
                        _ais_normalize_auth_error(
                            explicit_err_msg,
                            http_status=explicit_err_status,
                            err_code=explicit_err_code,
                        )
                    )
                    _gemini_debug_log_event(
                        session_id,
                        "ais_error",
                        {
                            "round_idx": round_idx,
                            "code": explicit_err_code,
                            "http_status": norm_exp_status,
                            "raw_message": explicit_err_msg,
                            "message": norm_exp_msg,
                        },
                    )
                    err_Chunk = {
                        "id": completion_id,
                        "object": "chat.completion.chunk",
                        "created": created_ts,
                        "model": spec.public_id,
                        "choices": [
                            {
                                "index": 0,
                                "delta": {},
                                "finish_reason": "error",
                            }
                        ],
                        "error": {
                            "message": norm_exp_msg,
                            "type": "aistudio_upstream_error",
                            "code": (
                                "aistudio_auth_expired"
                                if is_exp_auth
                                else explicit_err_code
                            ),
                            "_http_status": norm_exp_status,
                        },
                    }
                    yield f"data: {json.dumps(err_Chunk, ensure_ascii=False)}\n\n".encode(
                        "utf-8"
                    )
                    yield b"data: [DONE]\n\n"
                    return

                if http_status >= 400:
                    full_err = "".join(raw_chunks)
                    rpc_err = decoder.check_rpc_error_from_raw(full_err)
                    msg_txt = (
                        rpc_err[1]
                        if rpc_err
                        else (full_err[:400] or f"AI Studio HTTP {http_status}")
                    )
                    if retry_attempt < 2 and _ais_is_transient_retryable_rpc_error(
                        http_status,
                        msg_txt,
                        had_emitted_content=had_round_output,
                    ):
                        wait_delay = _ais_compute_transient_retry_delay(
                            http_status, msg_txt, retry_attempt
                        )
                        _gemini_debug_log_event(
                            session_id,
                            "ais_transient_retry",
                            {
                                "round_idx": round_idx,
                                "retry_attempt": retry_attempt + 1,
                                "http_status": http_status,
                                "wait_sec": round(wait_delay, 2),
                                "message": msg_txt,
                            },
                        )
                        await asyncio.sleep(wait_delay)
                        continue
                    if sess_state is not None:
                        sess_state.active_pending_hop_key = ""
                    norm_http_msg, norm_http_status, is_http_auth = (
                        _ais_normalize_auth_error(msg_txt, http_status=http_status)
                    )
                    _gemini_debug_log_event(
                        session_id,
                        "ais_error",
                        {
                            "round_idx": round_idx,
                            "http_status": norm_http_status,
                            "raw_message": msg_txt,
                            "message": norm_http_msg,
                        },
                    )
                    err_chunk = {
                        "id": completion_id,
                        "object": "chat.completion.chunk",
                        "created": created_ts,
                        "model": spec.public_id,
                        "choices": [
                            {"index": 0, "delta": {}, "finish_reason": "error"}
                        ],
                        "error": {
                            "message": norm_http_msg,
                            "type": "aistudio_upstream_error",
                            "code": (
                                "aistudio_auth_expired"
                                if is_http_auth
                                else "aistudio_upstream_error"
                            ),
                            "_http_status": norm_http_status,
                        },
                    }
                    yield f"data: {json.dumps(err_chunk, ensure_ascii=False)}\n\n".encode(
                        "utf-8"
                    )
                    yield b"data: [DONE]\n\n"
                    return

                if not decoder.finished and not stream_aborted_by_stop:
                    rpc_err = decoder.check_rpc_error_from_raw("".join(raw_chunks))
                    err_msg = (
                        rpc_err[1]
                        if rpc_err
                        else "AI Studio stream interrupted before finish frame"
                    )
                    if retry_attempt < 2 and _ais_is_transient_retryable_rpc_error(
                        http_status,
                        err_msg,
                        had_emitted_content=had_round_output,
                    ):
                        _gemini_debug_log_event(
                            session_id,
                            "ais_transient_retry",
                            {
                                "round_idx": round_idx,
                                "retry_attempt": retry_attempt + 1,
                                "http_status": http_status,
                                "message": err_msg,
                            },
                        )
                        await asyncio.sleep(
                            _AIS_RETRY_BACKOFF_BASE_SECONDS * (retry_attempt + 1)
                        )
                        continue
                    if sess_state is not None:
                        sess_state.active_pending_hop_key = ""
                    _gemini_debug_log_event(
                        session_id,
                        "ais_error",
                        {
                            "round_idx": round_idx,
                            "type": "aistudio_stream_interrupted",
                            "message": err_msg,
                        },
                    )
                    err_chunk = {
                        "id": completion_id,
                        "object": "chat.completion.chunk",
                        "created": created_ts,
                        "model": spec.public_id,
                        "choices": [
                            {"index": 0, "delta": {}, "finish_reason": "error"}
                        ],
                        "error": {
                            "message": err_msg,
                            "type": "aistudio_stream_interrupted",
                        },
                    }
                    yield f"data: {json.dumps(err_chunk, ensure_ascii=False)}\n\n".encode(
                        "utf-8"
                    )
                    yield b"data: [DONE]\n\n"
                    return

                if (
                    not had_round_output
                    and not accumulated_tool_calls
                    and decoder.finish_reason == "content_filter"
                    and retry_attempt < 2
                ):
                    _gemini_debug_log_event(
                        session_id,
                        "ais_transient_retry",
                        {
                            "round_idx": round_idx,
                            "retry_attempt": retry_attempt + 1,
                            "finish_code": decoder.finish_code,
                            "message": "Empty candidate with finish_reason=content_filter",
                        },
                    )
                    await asyncio.sleep(
                        _AIS_RETRY_BACKOFF_BASE_SECONDS * (retry_attempt + 1)
                    )
                    continue
                break

            if decoder.usage is not None:
                if final_usage is None or round_idx == 0:
                    final_usage = dict(decoder.usage)
                else:
                    prev_comp = int(final_usage.get("completion_tokens") or 0)
                    prev_reason = int(
                        (final_usage.get("completion_tokens_details") or {}).get(
                            "reasoning_tokens"
                        )
                        or 0
                    )
                    cur_prompt = int(decoder.usage.get("prompt_tokens") or 0)
                    cur_comp = int(decoder.usage.get("completion_tokens") or 0)
                    cur_reason = int(
                        (decoder.usage.get("completion_tokens_details") or {}).get(
                            "reasoning_tokens"
                        )
                        or 0
                    )
                    cur_cached = int(
                        (decoder.usage.get("prompt_tokens_details") or {}).get(
                            "cached_tokens"
                        )
                        or 0
                    )
                    merged_comp = prev_comp + cur_comp
                    merged_reason = prev_reason + cur_reason
                    final_usage = {
                        "prompt_tokens": cur_prompt,
                        "completion_tokens": merged_comp,
                        "total_tokens": cur_prompt + merged_comp,
                        "prompt_tokens_details": {"cached_tokens": cur_cached},
                        "completion_tokens_details": {
                            "reasoning_tokens": merged_reason
                        },
                    }
            final_finish_reason = (
                "tool_calls" if accumulated_tool_calls else decoder.finish_reason
            )

            # Check if multi-round output continuation applies
            should_continue = (
                not stream_aborted_by_stop
                and not accumulated_tool_calls
                and model_info.supports_output_continuation
                and bool(decoder.continuation_token)
                and (
                    decoder.finish_code == 22
                    or (
                        decoder.finish_code == 2
                        and (round_idx + 1) * 32768 < total_target_tokens
                    )
                )
            )
            if should_continue:
                next_max = min(total_target_tokens, (round_idx + 2) * 32768)
                _gemini_debug_log_event(
                    session_id,
                    "ais_continuation",
                    {
                        "round_idx": round_idx,
                        "finish_code": decoder.finish_code,
                        "next_max_tokens": next_max,
                    },
                )
                cur_wire, _, cur_digest, cur_page_prompt, _ = (
                    _ais_encode_playground_request(
                        spec,
                        body,
                        messages,
                        timezone=AIS_BROWSER_RUNTIME.timezone,
                        continuation_token=decoder.continuation_token,
                        round_max_tokens=next_max,
                        sess_state=sess_state,
                    )
                )
                continue
            break

        # Flush any held prefix from stop sequence matcher
        tail_txt = stop_matcher.flush()
        if tail_txt:
            if not banner_sent:
                yield _make_banner_sse_bytes()
            accumulated_answer.append(tail_txt)
            delta_obj = {"content": tail_txt}
            if not role_sent:
                delta_obj["role"] = "assistant"
                role_sent = True
            yield f"data: {json.dumps({'id': completion_id, 'object': 'chat.completion.chunk', 'created': created_ts, 'model': spec.public_id, 'choices': [{'index': 0, 'delta': delta_obj, 'finish_reason': None}]}, ensure_ascii=False)}\n\n".encode(
                "utf-8"
            )

        # Remember standalone thought signature for plain-text assistant turn recovery
        full_answer_str = "".join(accumulated_answer)
        full_reasoning_str = "".join(accumulated_reasoning)
        if (
            full_answer_str
            and decoder.last_thought_signature
            and not accumulated_tool_calls
        ):
            _AIS_THOUGHT_SIG_STORE.remember_turn_text(
                full_answer_str, decoder.last_thought_signature
            )

        # Post-validate local tool contract
        if contract.require_call and not accumulated_tool_calls:
            _gemini_debug_log_event(
                session_id,
                "ais_error",
                {
                    "type": "aistudio_tool_contract_error",
                    "reason": "missing_required_call",
                },
            )
            err_chunk = {
                "id": completion_id,
                "object": "chat.completion.chunk",
                "created": created_ts,
                "model": spec.public_id,
                "choices": [{"index": 0, "delta": {}, "finish_reason": "error"}],
                "error": {
                    "message": "Model did not call a required tool",
                    "type": "aistudio_tool_contract_error",
                },
            }
            yield f"data: {json.dumps(err_chunk, ensure_ascii=False)}\n\n".encode(
                "utf-8"
            )
            yield b"data: [DONE]\n\n"
            return

        if contract.allowed_names is not None and accumulated_tool_calls:
            for tc_chk in accumulated_tool_calls:
                called_name = str(
                    ((tc_chk.get("function") or {}).get("name")) or ""
                ).strip()
                if called_name and called_name not in contract.allowed_names:
                    _gemini_debug_log_event(
                        session_id,
                        "ais_error",
                        {
                            "type": "aistudio_tool_contract_error",
                            "reason": "disallowed_tool_call",
                            "name": called_name,
                        },
                    )
                    err_chunk = {
                        "id": completion_id,
                        "object": "chat.completion.chunk",
                        "created": created_ts,
                        "model": spec.public_id,
                        "choices": [
                            {"index": 0, "delta": {}, "finish_reason": "error"}
                        ],
                        "error": {
                            "message": f"Model called disallowed tool: {called_name}",
                            "type": "aistudio_tool_contract_error",
                        },
                    }
                    yield f"data: {json.dumps(err_chunk, ensure_ascii=False)}\n\n".encode(
                        "utf-8"
                    )
                    yield b"data: [DONE]\n\n"
                    return

        if (
            contract.max_calls is not None
            and len(accumulated_tool_calls) > contract.max_calls
        ):
            _gemini_debug_log_event(
                session_id,
                "ais_error",
                {
                    "type": "aistudio_tool_contract_error",
                    "reason": "parallel_tool_calls_violation",
                    "count": len(accumulated_tool_calls),
                },
            )
            err_chunk = {
                "id": completion_id,
                "object": "chat.completion.chunk",
                "created": created_ts,
                "model": spec.public_id,
                "choices": [{"index": 0, "delta": {}, "finish_reason": "error"}],
                "error": {
                    "message": "Model returned multiple tool calls when parallel_tool_calls=false",
                    "type": "aistudio_tool_contract_error",
                },
            }
            yield f"data: {json.dumps(err_chunk, ensure_ascii=False)}\n\n".encode(
                "utf-8"
            )
            yield b"data: [DONE]\n\n"
            return

        # Emit tool_calls delta (after any standalone thoughtSignature has been attached)
        if accumulated_tool_calls:
            if not banner_sent:
                yield _make_banner_sse_bytes()
            tc_delta: dict[str, Any] = {"tool_calls": accumulated_tool_calls}
            if not role_sent:
                tc_delta["role"] = "assistant"
                role_sent = True
            yield f"data: {json.dumps({'id': completion_id, 'object': 'chat.completion.chunk', 'created': created_ts, 'model': spec.public_id, 'choices': [{'index': 0, 'delta': tc_delta, 'finish_reason': None}]}, ensure_ascii=False)}\n\n".encode(
                "utf-8"
            )
            final_finish_reason = "tool_calls"

        if sess_state is not None:
            if accumulated_tool_calls:
                sess_state.active_pending_hop_key = ",".join(
                    str(tc.get("id") or "").strip()
                    for tc in accumulated_tool_calls
                    if isinstance(tc, dict) and str(tc.get("id") or "").strip()
                )
            else:
                sess_state.active_pending_hop_key = ""

        # Synchronize Playground History (`GenerateTitle` -> `CreatePrompt` / `UpdatePrompt`).
        # Run on initial creation (`not sess.title or not sess.prompt_id`), account switch,
        # or final turn completion (`not accumulated_tool_calls`), avoiding redundant
        # Google Drive `UpdatePrompt` round-trips on intermediate tool-call steps.
        if sess_state is not None and not is_auxiliary_req:
            cur_auth = AIS_BROWSER_RUNTIME.auth_key
            account_switched = bool(
                sess_state.prompt_id
                and sess_state.auth_key
                and cur_auth
                and sess_state.auth_key != cur_auth
            )
            if (
                not sess_state.title
                or not sess_state.prompt_id
                or account_switched
                or not accumulated_tool_calls
            ):
                cfg = (
                    req_wire[3]
                    if isinstance(req_wire, list) and len(req_wire) > 3
                    else None
                )
                effective_thinking_level = (
                    cfg[16][3]
                    if (
                        isinstance(cfg, list)
                        and len(cfg) > 16
                        and isinstance(cfg[16], list)
                        and len(cfg[16]) > 3
                        and isinstance(cfg[16][3], int)
                        and not isinstance(cfg[16][3], bool)
                    )
                    else None
                )
                await _ais_sync_playground_history(
                    sess_state,
                    spec,
                    messages=messages,
                    user_turn_text=page_prompt or query_txt,
                    reasoning_text=full_reasoning_str,
                    answer_text=full_answer_str,
                    tool_calls=accumulated_tool_calls,
                    usage=final_usage,
                    effective_thinking_level=effective_thinking_level,
                )

        finish_chunk: dict[str, Any] = {
            "id": completion_id,
            "object": "chat.completion.chunk",
            "created": created_ts,
            "model": spec.public_id,
            "choices": [
                {
                    "index": 0,
                    "delta": {},
                    "finish_reason": final_finish_reason,
                }
            ],
        }
        yield f"data: {json.dumps(finish_chunk, ensure_ascii=False)}\n\n".encode(
            "utf-8"
        )
        if report_usage and final_usage is not None:
            usage_chunk: dict[str, Any] = {
                "id": completion_id,
                "object": "chat.completion.chunk",
                "created": created_ts,
                "model": spec.public_id,
                "choices": [],
                "usage": final_usage,
            }
            yield f"data: {json.dumps(usage_chunk, ensure_ascii=False)}\n\n".encode(
                "utf-8"
            )
        _gemini_debug_log_event(
            session_id,
            "ais_done",
            {
                "finish_reason": final_finish_reason,
                "finish_code": decoder.finish_code,
                "tool_calls_count": len(accumulated_tool_calls),
                "answer_chars": len(full_answer_str),
                "reasoning_chars": len(full_reasoning_str),
                "usage": final_usage if report_usage else None,
                "elapsed_ms": round((time.monotonic() - t_start) * 1000.0, 1),
            },
        )
        yield b"data: [DONE]\n\n"

    if stream_mode:
        return _opencode_sse_response(_generate_sse())

    # Non-streaming aggregation
    content_parts: list[str] = []
    reasoning_parts: list[str] = []
    tool_calls_out: list[dict[str, Any]] = []
    finish_reason = "stop"
    usage_out: dict[str, Any] | None = None
    error_obj: dict[str, Any] | None = None

    async for raw_line in _generate_sse():
        line_str = raw_line.decode("utf-8", errors="replace").strip()
        if not line_str.startswith("data: "):
            continue
        data_part = line_str[6:].strip()
        if data_part == "[DONE]":
            break
        try:
            evt = json.loads(data_part)
        except Exception:
            continue
        if isinstance(evt.get("error"), dict):
            error_obj = evt["error"]
            break
        if isinstance(evt.get("usage"), dict):
            usage_out = evt["usage"]
        choices = evt.get("choices")
        if isinstance(choices, list) and choices:
            c0 = choices[0]
            if c0.get("finish_reason"):
                finish_reason = str(c0["finish_reason"])
            delta = c0.get("delta")
            if isinstance(delta, dict):
                if delta.get("reasoning_content"):
                    reasoning_parts.append(str(delta["reasoning_content"]))
                if delta.get("content"):
                    content_parts.append(str(delta["content"]))
                if isinstance(delta.get("tool_calls"), list):
                    tool_calls_out.extend(delta["tool_calls"])

    if error_obj is not None:
        clean_err = {k: v for k, v in error_obj.items() if k != "_http_status"}
        err_code = int(error_obj.get("_http_status") or 502)
        if err_code < 400 or err_code >= 600:
            err_code = 502
        return JSONResponse({"error": clean_err}, status_code=err_code)

    msg_out: dict[str, Any] = {
        "role": "assistant",
        "content": "".join(content_parts)
        if content_parts or not tool_calls_out
        else None,
    }
    if reasoning_parts:
        msg_out["reasoning_content"] = "".join(reasoning_parts)
    if tool_calls_out:
        msg_out["tool_calls"] = tool_calls_out
        finish_reason = "tool_calls"

    resp_payload: dict[str, Any] = {
        "id": completion_id,
        "object": "chat.completion",
        "created": created_ts,
        "model": spec.public_id,
        "choices": [
            {
                "index": 0,
                "message": msg_out,
                "finish_reason": finish_reason,
            }
        ],
    }
    if report_usage and usage_out is not None:
        resp_payload["usage"] = usage_out
    return JSONResponse(resp_payload)

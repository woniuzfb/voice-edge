from __future__ import annotations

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
from ve.gemini.aistudio.build_store import (
    _AIS_BUILD_SESSION_STORE,
    _AisBuildSession,
    _AisBuildStreamDecoder,
    _ais_bg_cancel_code_assistant,
    _ais_bg_cleanup_uninitialized_applet,
    _ais_build_extract_client_declarations,
    _ais_build_format_conversation_history,
    _ais_build_link_digest,
    _ais_build_links,
    _ais_build_transcribe_turn_parts,
    _ais_build_upload_submit_attachments,
    _ais_encode_build_request,
    _ais_extract_title_from_applet_payload,
    _ais_merge_continued_usage,
    _ais_normalize_auth_error,
    _ais_resolve_build_history_title,
    _gemini_resolve_aistudio_turn_plan,
)
from ve.gemini.aistudio.common import (
    AISTUDIO_CODE_ASSISTANT_OFFLINE_URL,
    AISTUDIO_CREATE_APPLET_URL,
    AISTUDIO_STREAM_CODE_ASSISTANT_URL,
    _AisStopSequenceMatcher,
    _ais_build_contents_and_system,
    _ais_encode_struct,
    _ais_extract_stale_edit_retries,
    _ais_model_attribution_banner,
)
from ve.gemini.aistudio.runtime import (
    AIS_BROWSER_RUNTIME,
    _AIS_BUILD_CONTINUE_HISTORY_PROMPT,
    _AIS_BUILD_EMPTY_REPLY_PROMPT,
    _AIS_BUILD_HISTORY_RULE,
    _ais_build_interrupted_prompt,
    _ais_build_tool_protocol,
    _ais_build_tool_retry_prompt,
    _ais_build_workspace_rule,
    _ais_extract_user_query_and_prompt_context,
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
from ve.gemini.robin.state import (
    _ROBIN_BG_TASKS,
    _robin_unmark_session_compacted,
)
from ve.providers.opencode import _opencode_sse_response


async def _direct_aistudio_build_chat_response(
    spec: GeminiModelSpec,
    body: dict[str, Any],
    messages: list[Any],
    stream_mode: bool,
    *,
    request: Any = None,
) -> Response:
    """Execute an OpenAI `/v1/chat/completions` request via AI Studio Build (`CodeAssistantOffline`)."""
    pass
    completion_id = f"chatcmpl-aisb-{uuid.uuid4().hex[:24]}"
    created_ts = int(time.time())

    raw_tools = body.get("tools")
    has_tools = isinstance(raw_tools, list) and bool(raw_tools)
    pre_view = _gemini_parse_transcript(
        messages, body=body, tools=raw_tools, backend="aistudio"
    )
    if pre_view.is_uncompact_req:
        build_tracker: _AisBuildSession | None = None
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
        build_tracker = None
        prompt_ctx = pre_view.prompt_context
        stale_edit_retries = []
        transcript = pre_view
    else:
        build_tracker, session_id, boot_key, full_key = (
            _AIS_BUILD_SESSION_STORE.resolve_or_create_tracker(messages, body=body)
        )
        query_txt, prompt_ctx = _ais_extract_user_query_and_prompt_context(
            messages, build_tracker
        )
        stale_edit_retries = _ais_extract_stale_edit_retries(messages, build_tracker)
        transcript = _gemini_parse_transcript(
            messages,
            body=body,
            tools=raw_tools,
            backend="aistudio",
            ais_session=build_tracker,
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
        ais_session=build_tracker,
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

            async def _ais_build_uncompact_sse() -> AsyncGenerator[bytes, None]:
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

            return _opencode_sse_response(_ais_build_uncompact_sse())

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
            "aistudio_mode": "build",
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
        resolved_title = await _ais_resolve_build_history_title(messages)
        _gemini_debug_log_event(
            session_id,
            "title_resolved",
            {"title": resolved_title, "source": "aistudio_build_history"},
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
            "post_turn_job_notice_short_circuit",
            {"aistudio_mode": "build", "messages_count": len(messages)},
        )
        if stream_mode:

            async def _ais_build_notice_sse() -> AsyncGenerator[bytes, None]:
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

            return _opencode_sse_response(_ais_build_notice_sse())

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

    if (
        req_kind == TurnRequestKind.SHORT_CIRCUIT_STALE_EDIT
        and build_tracker is not None
    ):
        synth_tcs: list[dict[str, Any]] = []
        for orig_cid, edit_args in stale_edit_retries:
            build_tracker.stale_retried_call_ids.add(orig_cid)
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
        build_tracker.active_pending_hop_key = ",".join(
            str(tc.get("id") or "").strip()
            for tc in synth_tcs
            if isinstance(tc, dict) and str(tc.get("id") or "").strip()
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

    try:
        declarations, contract, has_google_search = (
            _ais_build_extract_client_declarations(body)
        )
        raw_turns, sys_list = _ais_build_contents_and_system(
            messages,
            system_suffix=contract.system_suffix,
            sess_state=build_tracker,
        )
    except ValueError as exc:
        return JSONResponse(
            {
                "error": {
                    "message": str(exc),
                    "type": "invalid_request_error",
                }
            },
            status_code=400,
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
    attribution_banner = _ais_model_attribution_banner(spec)
    is_tool_continuation = req_kind == TurnRequestKind.IN_FLIGHT_TOOL_CONTINUATION
    declared_fn_names = [str(d["name"]) for d in declarations if d.get("name")]

    async def _generate_build_sse() -> AsyncGenerator[bytes, None]:
        role_sent = False
        banner_sent = bool(is_auxiliary_req or is_tool_continuation)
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

        cur_auth = AIS_BROWSER_RUNTIME.auth_key or "default"
        links = _ais_build_links(raw_turns)
        claimed_sess, start_idx, continued, history_groups = (
            _AIS_BUILD_SESSION_STORE.claim(
                cur_auth,
                raw_turns,
                links,
                boot_key=boot_key,
                full_key=full_key,
            )
        )
        dsh_attachment_notices: list[str] = []
        transcribed_turns: list[list[Any]] = [
            [
                _ais_build_transcribe_turn_parts(
                    t[0], extracted_notices=dsh_attachment_notices
                ),
                t[1],
            ]
            for t in raw_turns
            if isinstance(t, list) and len(t) >= 2 and isinstance(t[0], list)
        ]

        build_sess = claimed_sess
        if (
            build_sess is None
            and build_tracker is not None
            and build_tracker.applet_id
            and (build_tracker.auth_key or "default") == cur_auth
        ):
            build_sess = build_tracker
            if build_sess.tip_digest and len(links) >= 2:
                continued = True
                start_idx = links[-2].end
                history_groups = build_sess.history_group_count
        stream_aborted_by_stop = False
        last_decoder: _AisBuildStreamDecoder | None = None

        transcribed_end = (
            links[history_groups - 1].end
            if history_groups > 0 and history_groups <= len(links)
            else 0
        )
        history_xml, history_att_parts = _ais_build_format_conversation_history(
            transcribed_turns[:transcribed_end]
        )

        prompt_sections: list[str] = [
            _ais_build_workspace_rule(
                has_client_functions=bool(declarations),
                has_google_search=has_google_search,
            )
        ]
        if declarations:
            decl_json = json.dumps(
                declarations, ensure_ascii=False, separators=(",", ":")
            )
            prompt_sections.append(_ais_build_tool_protocol(decl_json))
        if history_xml:
            prompt_sections.append(_AIS_BUILD_HISTORY_RULE)
        if sys_list and isinstance(sys_list[0], list):
            sys_texts = [
                str(p[1])
                for p in sys_list[0]
                if isinstance(p, list)
                and len(p) > 1
                and isinstance(p[1], str)
                and p[1].strip()
            ]
            if sys_texts:
                prompt_sections.append("\n\n".join(sys_texts))
        if dsh_attachment_notices:
            prompt_sections.append("\n".join(dsh_attachment_notices))
        if history_xml:
            prompt_sections.append(history_xml)
        custom_instructions = "\n\n".join(s for s in prompt_sections if s.strip())

        submit_slice = [
            [list(t[0]), "user"] for t in transcribed_turns[start_idx:] if t and t[0]
        ]
        if not submit_slice:
            submit_slice = [[[[None, _AIS_BUILD_CONTINUE_HISTORY_PROMPT]], "user"]]
        if history_att_parts and start_idx == transcribed_end:
            submit_slice[0][0] = [*history_att_parts, *submit_slice[0][0]]

        try:
            submit_turns = await _ais_build_upload_submit_attachments(
                submit_slice, cur_auth
            )
        except Exception as exc:
            raw_err_u = str(exc) or "AI Studio /_/upload failed"
            err_msg_u, status_u, is_auth_u = _ais_normalize_auth_error(raw_err_u)
            err_chunk_u = {
                "id": completion_id,
                "object": "chat.completion.chunk",
                "created": created_ts,
                "model": spec.public_id,
                "choices": [{"index": 0, "delta": {}, "finish_reason": "error"}],
                "error": {
                    "message": err_msg_u,
                    "type": "aistudio_upstream_error",
                    "code": (
                        "aistudio_auth_expired"
                        if is_auth_u
                        else "aistudio_upload_error"
                    ),
                    "_http_status": status_u,
                },
            }
            yield f"data: {json.dumps(err_chunk_u, ensure_ascii=False)}\n\n".encode(
                "utf-8"
            )
            yield b"data: [DONE]\n\n"
            return

        applet_title_from_create = ""
        if build_sess is None or not build_sess.applet_id:
            continued = False
            clean_seed_prompt = ""
            if (
                start_idx == 0
                and submit_turns
                and isinstance(submit_turns[0], list)
                and submit_turns[0]
                and isinstance(submit_turns[0][0], list)
            ):
                for p_s in submit_turns[0][0]:
                    if (
                        isinstance(p_s, list)
                        and len(p_s) > 1
                        and isinstance(p_s[1], str)
                        and p_s[1].strip()
                        and not p_s[1].strip().startswith("```function_results")
                    ):
                        clean_seed_prompt = p_s[1].strip()
                        break
            if not clean_seed_prompt:
                clean_seed_prompt = query_txt.strip()
            try:
                create_wire = [
                    None,
                    [
                        "Untitled",
                        "Generated by Gemini.",
                        clean_seed_prompt or None,
                        None,
                        "default",
                    ],
                    None,
                    None,
                    1,
                ]
                applet_resp = await AIS_BROWSER_RUNTIME.call_rpc(
                    url=AISTUDIO_CREATE_APPLET_URL,
                    body_wire=create_wire,
                    proof_field=0,
                    timeout_sec=25.0,
                )
                applet_id = (
                    str(applet_resp[0] or "").strip()
                    if isinstance(applet_resp, list) and applet_resp
                    else ""
                )
                applet_title_from_create = _ais_extract_title_from_applet_payload(
                    applet_resp, target_applet_id=applet_id
                )
                if not applet_id:
                    raise RuntimeError("CreateApplet returned empty applet_id")
                _gemini_debug_log_event(
                    session_id,
                    "ais_build_applet_created",
                    {
                        "applet_id": applet_id,
                        "title": applet_title_from_create,
                        "boot_key": boot_key,
                        "full_key": full_key,
                    },
                )
            except Exception as exc:
                raw_err_c = str(exc) or "CreateApplet failed"
                err_msg_c, status_c, is_auth_c = _ais_normalize_auth_error(raw_err_c)
                err_chunk_c = {
                    "id": completion_id,
                    "object": "chat.completion.chunk",
                    "created": created_ts,
                    "model": spec.public_id,
                    "choices": [{"index": 0, "delta": {}, "finish_reason": "error"}],
                    "error": {
                        "message": err_msg_c,
                        "type": "aistudio_upstream_error",
                        "code": (
                            "aistudio_auth_expired"
                            if is_auth_c
                            else "aistudio_create_applet_error"
                        ),
                        "_http_status": status_c,
                    },
                }
                yield f"data: {json.dumps(err_chunk_c, ensure_ascii=False)}\n\n".encode(
                    "utf-8"
                )
                yield b"data: [DONE]\n\n"
                return
            if build_tracker is not None:
                build_tracker.last_prompt_tokens = 0
                build_tracker.remote_compaction_pending_notice = False
            if build_tracker is not None and not build_tracker.applet_id:
                build_sess = build_tracker
                build_sess.applet_id = applet_id
                build_sess.auth_key = cur_auth
                build_sess.history_group_count = history_groups
                if applet_title_from_create and not build_sess.title:
                    build_sess.title = applet_title_from_create
                build_sess.boot_key = boot_key or build_sess.boot_key
                build_sess.full_key = full_key or build_sess.full_key
            else:
                build_sess = _AisBuildSession(
                    applet_id=applet_id,
                    auth_key=cur_auth,
                    session_id=(
                        build_tracker.session_id if build_tracker else session_id
                    ),
                    history_group_count=history_groups,
                    title=(build_tracker.title if build_tracker else "")
                    or applet_title_from_create,
                    boot_key=boot_key,
                    full_key=full_key,
                    stale_retried_call_ids=(
                        build_tracker.stale_retried_call_ids if build_tracker else set()
                    ),
                    tool_hop_user_counts=(
                        build_tracker.tool_hop_user_counts if build_tracker else {}
                    ),
                    active_pending_hop_key=(
                        build_tracker.active_pending_hop_key if build_tracker else ""
                    ),
                    applet_ready_event=(
                        build_tracker.applet_ready_event
                        if build_tracker and build_tracker.applet_ready_event
                        else asyncio.Event()
                    ),
                    title_ready_event=(
                        build_tracker.title_ready_event
                        if build_tracker and build_tracker.title_ready_event
                        else asyncio.Event()
                    ),
                )
            _AIS_BUILD_SESSION_STORE.register_created(
                build_sess, boot_key=boot_key, full_key=full_key
            )

        cur_submit_turns = submit_turns
        cur_continued = continued
        last_err_msg = ""
        last_err_status = 502
        last_quota_exceeded = False

        for _cont_idx in range(4):
            req_wire, cur_digest, cur_page_prompt = _ais_encode_build_request(
                spec,
                body,
                cur_submit_turns,
                custom_instructions,
                build_sess.applet_id,
                continued=cur_continued,
            )
            generation_id = ""
            try:
                gen_resp = await AIS_BROWSER_RUNTIME.call_rpc(
                    url=AISTUDIO_CODE_ASSISTANT_OFFLINE_URL,
                    body_wire=req_wire,
                    digest=cur_digest,
                    page_prompt=cur_page_prompt,
                    proof_field=2,
                    timeout_sec=45.0,
                )
                if isinstance(gen_resp, list) and gen_resp:
                    generation_id = str(gen_resp[0] or "").strip()
                if not generation_id:
                    raise RuntimeError(
                        "CodeAssistantOffline returned empty generation_id"
                    )
            except Exception as exc:
                raw_err_s = str(exc)
                err_s, status_guess, is_auth_g = _ais_normalize_auth_error(raw_err_s)
                failed_aid = build_sess.applet_id
                if not cur_continued and not build_sess.tip_digest and failed_aid:
                    _AIS_BUILD_SESSION_STORE.discard_applet(failed_aid)
                    try:
                        loop_del = asyncio.get_running_loop()
                        del_task = loop_del.create_task(
                            _ais_bg_cleanup_uninitialized_applet(failed_aid)
                        )
                        _ROBIN_BG_TASKS.add(del_task)
                        del_task.add_done_callback(_ROBIN_BG_TASKS.discard)
                    except Exception:
                        pass
                _gemini_debug_log_event(
                    session_id,
                    "ais_build_error",
                    {
                        "stage": "code_assistant_offline",
                        "applet_id": failed_aid,
                        "continued": cur_continued,
                        "raw_error": raw_err_s,
                        "error": err_s,
                        "status": status_guess,
                        "auth_expired": is_auth_g,
                    },
                )
                err_chunk_g = {
                    "id": completion_id,
                    "object": "chat.completion.chunk",
                    "created": created_ts,
                    "model": spec.public_id,
                    "choices": [{"index": 0, "delta": {}, "finish_reason": "error"}],
                    "error": {
                        "message": err_s,
                        "type": "aistudio_upstream_error",
                        "code": (
                            "aistudio_auth_expired"
                            if is_auth_g
                            else "aistudio_upstream_error"
                        ),
                        "_http_status": status_guess,
                    },
                }
                yield f"data: {json.dumps(err_chunk_g, ensure_ascii=False)}\n\n".encode(
                    "utf-8"
                )
                yield b"data: [DONE]\n\n"
                return

            decoder = _AisBuildStreamDecoder(declared_fn_names)
            last_decoder = decoder
            stream_err_msg = ""
            stream_err_status = 200

            try:
                for _reopen_idx in range(6):
                    decoder.reset_stream_framer()
                    stream_wire = [generation_id, None, None, build_sess.applet_id]
                    async for frame_msg in AIS_BROWSER_RUNTIME.stream_rpc(
                        url=AISTUDIO_STREAM_CODE_ASSISTANT_URL,
                        body_wire=stream_wire,
                        digest="",
                        page_prompt="",
                        model=spec.upstream_id,
                        proof_field=0,
                        companion_count_tokens=False,
                        request=request,
                        session_id=session_id,
                    ):
                        mtype = str(frame_msg.get("type") or "")
                        if mtype == "AIS_HEAD":
                            stream_err_status = int(frame_msg.get("status") or 200)
                        elif mtype == "AIS_ERROR":
                            stream_err_msg = str(
                                frame_msg.get("message")
                                or "AI Studio Build stream error"
                            )
                            stream_err_status = int(frame_msg.get("httpStatus") or 502)
                            break
                        elif mtype == "AIS_CHUNK":
                            chunk_data = str(frame_msg.get("data") or "")
                            if stream_err_status >= 400:
                                stream_err_msg += chunk_data[:400]
                                continue
                            for ev in decoder.feed(chunk_data):
                                ev_type = ev.get("type")
                                if ev_type == "reasoning":
                                    if not banner_sent:
                                        yield _make_banner_sse_bytes()
                                    accumulated_reasoning.append(ev["text"])
                                    delta_obj: dict[str, Any] = {
                                        "reasoning_content": ev["text"]
                                    }
                                    if not role_sent:
                                        delta_obj["role"] = "assistant"
                                        role_sent = True
                                    yield f"data: {json.dumps({'id': completion_id, 'object': 'chat.completion.chunk', 'created': created_ts, 'model': spec.public_id, 'choices': [{'index': 0, 'delta': delta_obj, 'finish_reason': None}]}, ensure_ascii=False)}\n\n".encode(
                                        "utf-8"
                                    )
                                elif ev_type == "text":
                                    emit_txt, hit_stop = stop_matcher.push(ev["text"])
                                    if emit_txt:
                                        if not banner_sent:
                                            yield _make_banner_sse_bytes()
                                        accumulated_answer.append(emit_txt)
                                        delta_obj = {"content": emit_txt}
                                        if not role_sent:
                                            delta_obj["role"] = "assistant"
                                            role_sent = True
                                        yield f"data: {json.dumps({'id': completion_id, 'object': 'chat.completion.chunk', 'created': created_ts, 'model': spec.public_id, 'choices': [{'index': 0, 'delta': delta_obj, 'finish_reason': None}]}, ensure_ascii=False)}\n\n".encode(
                                            "utf-8"
                                        )
                                    if hit_stop:
                                        stream_aborted_by_stop = True
                                        decoder.answered = True
                                        break
                                elif ev_type == "tool_call":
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
                            if (
                                decoder.answered
                                or decoder.overran
                                or decoder.failed
                                or stream_aborted_by_stop
                            ):
                                break
                    if (
                        stream_err_msg
                        or decoder.step_finished
                        or decoder.answered
                        or decoder.overran
                        or decoder.failed
                        or stream_aborted_by_stop
                    ):
                        break
                    # Level 1 self-healing: stream closed while step status is still 2 (in progress) -> Reopen!
            except Exception as exc:
                stream_err_msg = str(exc) or type(exc).__name__
                stream_err_status = 504 if isinstance(exc, TimeoutError) else 502
            finally:
                completed_clean = bool(
                    decoder.failed
                    or decoder.step_failed_after_call
                    or decoder.step_finished
                    or decoder.answered
                    or (not stream_err_msg and decoder.called and not decoder.overran)
                )
                if generation_id and not completed_clean:
                    try:
                        loop_bg = asyncio.get_running_loop()
                        cancel_task = loop_bg.create_task(
                            _ais_bg_cancel_code_assistant(
                                generation_id, build_sess.applet_id
                            )
                        )
                        _ROBIN_BG_TASKS.add(cancel_task)
                        cancel_task.add_done_callback(_ROBIN_BG_TASKS.discard)
                    except Exception:
                        pass

            if decoder.block or (not decoder.failed and not stream_err_msg):
                for ev_tail in decoder.flush():
                    ev_type = ev_tail.get("type")
                    if ev_type == "text":
                        emit_txt, hit_stop = stop_matcher.push(ev_tail["text"])
                        if emit_txt:
                            if not banner_sent:
                                yield _make_banner_sse_bytes()
                            accumulated_answer.append(emit_txt)
                            delta_obj = {"content": emit_txt}
                            if not role_sent:
                                delta_obj["role"] = "assistant"
                                role_sent = True
                            yield f"data: {json.dumps({'id': completion_id, 'object': 'chat.completion.chunk', 'created': created_ts, 'model': spec.public_id, 'choices': [{'index': 0, 'delta': delta_obj, 'finish_reason': None}]}, ensure_ascii=False)}\n\n".encode(
                                "utf-8"
                            )
                        if hit_stop:
                            stream_aborted_by_stop = True
                    elif ev_type == "tool_call":
                        tc = dict(ev_tail["tool_call"])
                        tc["index"] = len(accumulated_tool_calls)
                        accumulated_tool_calls.append(tc)

            final_usage = _ais_merge_continued_usage(final_usage, decoder.usage)

            if stream_aborted_by_stop:
                break

            bad_called_names: list[str] = list(decoder.invalid_tool_names)
            allowed_or_declared: set[str] | None = (
                set(contract.allowed_names)
                if contract.allowed_names is not None
                else set(declared_fn_names)
                if declared_fn_names
                else None
            )
            if accumulated_tool_calls and allowed_or_declared is not None:
                for tc_chk in accumulated_tool_calls:
                    c_name = str(
                        ((tc_chk.get("function") or {}).get("name")) or ""
                    ).strip()
                    if c_name and c_name not in allowed_or_declared:
                        if c_name not in bad_called_names:
                            bad_called_names.append(c_name)

            over_max_calls = bool(
                contract.max_calls is not None
                and len(accumulated_tool_calls) > contract.max_calls
            )
            missing_required_call = bool(
                contract.require_call
                and not accumulated_tool_calls
                and not bad_called_names
                and not decoder.malformed
            )
            has_tool_error = bool(
                bad_called_names
                or over_max_calls
                or (decoder.malformed and not accumulated_tool_calls)
                or missing_required_call
            )

            if accumulated_tool_calls and not has_tool_error:
                break

            # Level 2a self-healing: invalid/undeclared/web tool called, malformed function_calls block, or tool contract violation
            if (
                has_tool_error
                and not decoder.failed
                and not stream_err_msg
                and _cont_idx < 3
            ):
                accumulated_tool_calls.clear()
                stop_matcher.flush()
                retry_prompt = _ais_build_tool_retry_prompt(
                    declared_names=declared_fn_names,
                    invalid_tool_names=bad_called_names,
                    allowed_names=contract.allowed_names,
                    max_calls=contract.max_calls if over_max_calls else None,
                    require_call=missing_required_call or contract.require_call,
                    malformed_block=bool(decoder.malformed),
                )
                _gemini_debug_log_event(
                    session_id,
                    "ais_build_tool_retry",
                    {
                        "applet_id": build_sess.applet_id,
                        "attempt": _cont_idx + 1,
                        "invalid_tools": bad_called_names,
                        "malformed": bool(decoder.malformed),
                        "over_max_calls": over_max_calls,
                        "missing_required_call": missing_required_call,
                    },
                )
                cur_continued = True
                cur_submit_turns = [[[[None, retry_prompt]], "user"]]
                continue

            # Level 2b self-healing: empty reply (only reasoning emitted, no visible text or tool calls)
            if (
                not decoder.failed
                and not stream_err_msg
                and not accumulated_answer
                and not decoder.overran
                and not decoder.malformed
                and _cont_idx < 3
            ):
                cur_continued = True
                cur_submit_turns = [[[[None, _AIS_BUILD_EMPTY_REPLY_PROMPT]], "user"]]
                continue

            # Level 3 self-healing: step cut off mid-reply by internal error after emitting partial text
            if (
                decoder.failed
                and not decoder.quota_exceeded
                and not stream_err_msg
                and accumulated_answer
                and not decoder.called
                and _cont_idx < 3
            ):
                cur_continued = True
                cur_submit_turns = [
                    [
                        [
                            [
                                None,
                                _ais_build_interrupted_prompt(
                                    "".join(accumulated_answer)
                                ),
                            ]
                        ],
                        "user",
                    ]
                ]
                continue

            if decoder.failed or stream_err_msg:
                last_err_msg = (
                    decoder.error_message
                    or stream_err_msg
                    or "AI Studio Build generation failed"
                )
                last_quota_exceeded = decoder.quota_exceeded
                last_err_status = (
                    429
                    if decoder.quota_exceeded
                    else (stream_err_status if stream_err_status >= 400 else 502)
                )
            break

        if last_err_msg and not accumulated_tool_calls:
            norm_err_f, norm_status_f, is_auth_f = _ais_normalize_auth_error(
                last_err_msg, http_status=last_err_status
            )
            if last_quota_exceeded:
                norm_status_f = 429
            failed_aid_f = build_sess.applet_id
            if (
                not cur_continued
                and not build_sess.tip_digest
                and not accumulated_answer
                and failed_aid_f
            ):
                _AIS_BUILD_SESSION_STORE.discard_applet(failed_aid_f)
                try:
                    loop_del_f = asyncio.get_running_loop()
                    del_task_f = loop_del_f.create_task(
                        _ais_bg_cleanup_uninitialized_applet(failed_aid_f)
                    )
                    _ROBIN_BG_TASKS.add(del_task_f)
                    del_task_f.add_done_callback(_ROBIN_BG_TASKS.discard)
                except Exception:
                    pass
            _gemini_debug_log_event(
                session_id,
                "ais_build_error",
                {
                    "stage": "stream_generation",
                    "applet_id": failed_aid_f,
                    "continued": cur_continued,
                    "raw_error": last_err_msg,
                    "error": norm_err_f,
                    "status": norm_status_f,
                    "quota_exceeded": last_quota_exceeded,
                    "auth_expired": is_auth_f,
                },
            )
            err_chunk_f = {
                "id": completion_id,
                "object": "chat.completion.chunk",
                "created": created_ts,
                "model": spec.public_id,
                "choices": [{"index": 0, "delta": {}, "finish_reason": "error"}],
                "error": {
                    "message": norm_err_f,
                    "type": "aistudio_upstream_error",
                    "code": (
                        "aistudio_auth_expired"
                        if is_auth_f
                        else "aistudio_upstream_error"
                    ),
                    "_http_status": norm_status_f,
                },
            }
            yield f"data: {json.dumps(err_chunk_f, ensure_ascii=False)}\n\n".encode(
                "utf-8"
            )
            yield b"data: [DONE]\n\n"
            return

        assert build_sess is not None
        if (
            last_decoder is not None
            and last_decoder.fallback_question_text
            and not accumulated_answer
            and not accumulated_tool_calls
        ):
            emit_q_txt, _ = stop_matcher.push(last_decoder.fallback_question_text)
            if emit_q_txt:
                if not banner_sent:
                    yield _make_banner_sse_bytes()
                accumulated_answer.append(emit_q_txt)
                delta_q: dict[str, Any] = {"content": emit_q_txt}
                if not role_sent:
                    delta_q["role"] = "assistant"
                    role_sent = True
                yield f"data: {json.dumps({'id': completion_id, 'object': 'chat.completion.chunk', 'created': created_ts, 'model': spec.public_id, 'choices': [{'index': 0, 'delta': delta_q, 'finish_reason': None}]}, ensure_ascii=False)}\n\n".encode(
                    "utf-8"
                )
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

        if (
            last_decoder is not None
            and last_decoder.malformed
            and not accumulated_tool_calls
            and not accumulated_answer
        ):
            err_chunk_m = {
                "id": completion_id,
                "object": "chat.completion.chunk",
                "created": created_ts,
                "model": spec.public_id,
                "choices": [{"index": 0, "delta": {}, "finish_reason": "error"}],
                "error": {
                    "message": "Model emitted a malformed function_calls block",
                    "type": "aistudio_tool_contract_error",
                    "_http_status": 502,
                },
            }
            yield f"data: {json.dumps(err_chunk_m, ensure_ascii=False)}\n\n".encode(
                "utf-8"
            )
            yield b"data: [DONE]\n\n"
            return

        if contract.require_call and not accumulated_tool_calls:
            err_chunk_r = {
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
            yield f"data: {json.dumps(err_chunk_r, ensure_ascii=False)}\n\n".encode(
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
                    err_chunk_a = {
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
                    yield f"data: {json.dumps(err_chunk_a, ensure_ascii=False)}\n\n".encode(
                        "utf-8"
                    )
                    yield b"data: [DONE]\n\n"
                    return

        if (
            contract.max_calls is not None
            and len(accumulated_tool_calls) > contract.max_calls
        ):
            err_chunk_p = {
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
            yield f"data: {json.dumps(err_chunk_p, ensure_ascii=False)}\n\n".encode(
                "utf-8"
            )
            yield b"data: [DONE]\n\n"
            return

        remote_compacted_this_step = False
        if final_usage is not None:
            cur_pt = int(final_usage.get("prompt_tokens") or 0)
            prev_pt = build_sess.last_prompt_tokens
            if (
                continued
                and cur_continued
                and prev_pt >= 80000
                and cur_pt > 0
                and (prev_pt - cur_pt) >= 40000
                and cur_pt < int(prev_pt * 0.75)
            ):
                remote_compacted_this_step = True
                build_sess.remote_compaction_pending_notice = True
                if build_tracker is not None and build_tracker is not build_sess:
                    build_tracker.remote_compaction_pending_notice = True
            if cur_pt > 0:
                build_sess.last_prompt_tokens = cur_pt
                if build_tracker is not None and build_tracker is not build_sess:
                    build_tracker.last_prompt_tokens = cur_pt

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
        elif (
            build_sess.remote_compaction_pending_notice
            and not is_auxiliary_req
            and accumulated_answer
        ):
            build_sess.remote_compaction_pending_notice = False
            if build_tracker is not None and build_tracker is not build_sess:
                build_tracker.remote_compaction_pending_notice = False
            joined_so_far = "".join(accumulated_answer)
            if "当前远端会话上下文已被 Google 服务端压缩" not in joined_so_far:
                comp_notice_txt = (
                    "\n\n> ⚠️ 提示：当前远端会话上下文已被 Google 服务端压缩。"
                )
                if not banner_sent:
                    yield _make_banner_sse_bytes()
                accumulated_answer.append(comp_notice_txt)
                delta_cn: dict[str, Any] = {"content": comp_notice_txt}
                if not role_sent:
                    delta_cn["role"] = "assistant"
                    role_sent = True
                yield f"data: {json.dumps({'id': completion_id, 'object': 'chat.completion.chunk', 'created': created_ts, 'model': spec.public_id, 'choices': [{'index': 0, 'delta': delta_cn, 'finish_reason': None}]}, ensure_ascii=False)}\n\n".encode(
                    "utf-8"
                )

        full_answer_str = "".join(accumulated_answer)
        full_reasoning_str = "".join(accumulated_reasoning)

        pending_hop_ids = (
            ",".join(
                str(tc.get("id") or "").strip()
                for tc in accumulated_tool_calls
                if isinstance(tc, dict) and str(tc.get("id") or "").strip()
            )
            if accumulated_tool_calls
            else ""
        )
        build_sess.active_pending_hop_key = pending_hop_ids
        if build_tracker is not None and build_tracker is not build_sess:
            build_tracker.active_pending_hop_key = pending_hop_ids

        # Save Applet continuation tip so subsequent tool-result steps / multi-turn messages reuse the exact same Applet
        if not is_auxiliary_req and (
            accumulated_answer
            or accumulated_tool_calls
            or (last_decoder is not None and last_decoder.finished)
        ):
            confirmed_b_title = build_sess.title or (
                build_tracker.title if build_tracker else ""
            )
            fallback_hud_title = confirmed_b_title or query_txt[:48]
            reply_parts: list[list[Any]] = []
            if full_answer_str.strip():
                reply_parts.append([None, full_answer_str])
            for tc_item in accumulated_tool_calls:
                fn_obj = tc_item.get("function") or {}
                fn_n = str(fn_obj.get("name") or "")
                try:
                    fn_a = json.loads(str(fn_obj.get("arguments") or "{}"))
                except Exception:
                    fn_a = {}
                p_fc: list[Any] = [None] * 15
                p_fc[10] = [
                    fn_n,
                    _ais_encode_struct(fn_a if isinstance(fn_a, dict) else {}),
                    str(tc_item.get("id") or ""),
                ]
                reply_parts.append(p_fc)
            prev_tip = links[-1].digest if links else ""
            new_tip_digest = _ais_build_link_digest(prev_tip, True, reply_parts)
            _AIS_BUILD_SESSION_STORE.save_completed(
                build_sess,
                tip_digest=new_tip_digest,
                boot_key=boot_key,
                full_key=full_key,
                title=confirmed_b_title,
            )
            if fallback_hud_title and not confirmed_b_title:
                with _AIS_BUILD_SESSION_STORE._lock:
                    if not _AIS_BUILD_SESSION_STORE.last_title:
                        _AIS_BUILD_SESSION_STORE.last_title = fallback_hud_title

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
            "ais_build_done",
            {
                "applet_id": build_sess.applet_id,
                "continued": cur_continued,
                "finish_reason": final_finish_reason,
                "tool_calls_count": len(accumulated_tool_calls),
                "answer_chars": len(full_answer_str),
                "reasoning_chars": len(full_reasoning_str),
                "step_failed_after_call": bool(
                    last_decoder is not None and last_decoder.step_failed_after_call
                ),
                "overran": bool(last_decoder is not None and last_decoder.overran),
                "remote_compacted": remote_compacted_this_step,
                "usage": final_usage if report_usage else None,
                "elapsed_ms": round((time.monotonic() - t_start) * 1000.0, 1),
            },
        )
        yield b"data: [DONE]\n\n"

    if stream_mode:
        return _opencode_sse_response(_generate_build_sse())

    content_parts: list[str] = []
    reasoning_parts: list[str] = []
    tool_calls_out: list[dict[str, Any]] = []
    finish_reason = "stop"
    usage_out: dict[str, Any] | None = None
    error_obj: dict[str, Any] | None = None

    async for raw_line in _generate_build_sse():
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

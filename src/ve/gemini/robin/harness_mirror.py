from __future__ import annotations

from typing import (
    Any,
    AsyncGenerator,
    Optional,
)
from starlette.responses import Response, StreamingResponse
import json

import ve.protocol.client_extract as _m_ve_protocol_client_extract
from ve.core.config import _llm_log
from ve.core.http_utils import _aclose_async_gen_shielded
from ve.gemini.common.models import _harness_enabled
from ve.gemini.common.store import (
    _dsh_conversation_keys,
    _dsh_extract_title_request_boot_key,
    _dsh_split_user_text_and_context,
)
from ve.gemini.robin.payload import _gemini_parse_transcript
from ve.protocol.client_extract import (
    _client_collect_attachments,
    _client_latest_user_message,
    _client_prompt_from_message,
    _harness_finish,
    _harness_mirror_event,
    _harness_ordered_user_content,
    _harness_user_message,
)


async def _gemini_prepare_harness_mirror(
    public_model: str,
    body: dict[str, Any],
    messages: list[Any],
) -> Optional[dict[str, Any]]:
    """Bind a non-VEH `gemini:` conversation to `voiceedge-harness` for passive session mirroring."""
    if not _harness_enabled(public_model):
        return None
    tv = _gemini_parse_transcript(messages, body=body, tools=body.get("tools"))
    if tv.client_kind == "veh":
        return None
    if (
        tv.is_uncompact_req
        or tv.is_compaction_req
        or tv.is_post_turn_notice_only
        or (tv.tail_has_aborted_tool and not tv.tail_human_user_texts)
        or (tv.fork_choice and tv.fork_choice.lower().startswith("cancel"))
    ):
        return None
    if tv.is_title_req:
        boot_key, first_human_text = _dsh_extract_title_request_boot_key(
            messages, principal_id="gemini_harness"
        )
        full_key = ""
        raw_last_u = _client_prompt_from_message(
            _client_latest_user_message(messages)
        ).strip()
        if (
            raw_last_u.startswith("Given the following")
            and "please reply with a title" in raw_last_u
        ):
            user_mirror_text = raw_last_u
        else:
            user_mirror_text = (
                "Given the following conversation, please reply with a title for the chat that is 3-4 words in length:\n\n"
                f"{first_human_text or raw_last_u}"
            )
    else:
        _, boot_key, full_key = _dsh_conversation_keys(
            "gemini_harness", messages, transcript=tv
        )
        user_mirror_text = ""
        if not tv.is_tool_continuation and tv.effective_last_role == "user":
            latest_u_msg = _client_latest_user_message(messages)
            latest_atts: list[dict[str, Any]] = []
            if isinstance(latest_u_msg, dict):
                try:
                    latest_atts = await _client_collect_attachments([latest_u_msg])
                except Exception:
                    latest_atts = []
            ordered_u = _harness_ordered_user_content(latest_u_msg, latest_atts)
            clean_u, _ = _dsh_split_user_text_and_context(ordered_u)
            fallback_u = (
                tv.tail_human_user_texts[-1].strip() if tv.tail_human_user_texts else ""
            )
            user_mirror_text = clean_u.strip() or ordered_u.strip() or fallback_u
        elif tv.is_tool_continuation and (
            tv.tail_steer_user_texts or tv.tail_human_user_texts
        ):
            user_mirror_text = "\n\n".join(
                t.strip()
                for t in (tv.tail_steer_user_texts or tv.tail_human_user_texts)
                if t and t.strip()
            )

    conversation_key = full_key or boot_key
    if not conversation_key:
        return None
    bind_payload: dict[str, Any] = {
        "conversation_key": conversation_key,
        "boot_key": boot_key,
        "full_key": full_key,
        "model": public_model,
    }
    cwd = str(tv.policy.get("workspace_root") or "").strip()
    if cwd:
        bind_payload["cwd"] = cwd
    try:
        response = await _m_ve_protocol_client_extract._harness_post(
            "/session/bind", bind_payload
        )
    except Exception as exc:
        _llm_log.warning(
            "[harness] gemini session bind failed; continuing without bridge: %s",
            exc,
        )
        return None
    try:
        sequence = int(response.get("sequence") or 0)
    except (TypeError, ValueError):
        sequence = 0
    return {
        "key": str(response.get("conversation_key") or conversation_key),
        "session_id": str(response.get("harness_session_id") or ""),
        "sequence": sequence,
        "openai_tools": [],
        "names": set(),
        "boot_key": boot_key or "",
        "full_key": full_key or "",
        "model": public_model,
        "pending_user_text": user_mirror_text,
        "user_synced": False,
    }


async def _gemini_harness_ensure_user_synced(bridge: dict[str, Any]) -> None:
    """Emit the deferred `voice-edge/sync` user message once confirmed not to be a fork prompt."""
    if bridge.get("user_synced"):
        return
    bridge["user_synced"] = True
    pending_u = str(bridge.get("pending_user_text") or "")
    if pending_u:
        await _harness_user_message(
            bridge, str(bridge.get("model") or "gemini"), pending_u
        )


async def _gemini_wrap_response_with_harness_mirror(
    resp: Response, bridge: Optional[dict[str, Any]]
) -> Response:
    """Tap a streaming or non-streaming `gemini:` response and mirror events to `voiceedge-harness`."""
    if bridge is None:
        return resp
    if isinstance(resp, StreamingResponse):
        orig_iter = resp.body_iterator

        async def _mirrored_sse_iter() -> AsyncGenerator[bytes | str, None]:
            step_text: list[str] = []
            step_reasoning: list[str] = []
            tc_by_index: dict[int, dict[str, Any]] = {}
            last_finish_reason = ""
            had_error = False
            saw_fork_prompt = False
            line_buf = ""

            def _ingest_sse_line(ln: str) -> None:
                nonlocal last_finish_reason, had_error, saw_fork_prompt
                s_ln = ln.strip()
                if not s_ln.startswith("data: "):
                    return
                data_s = s_ln[6:].strip()
                if not data_s or data_s == "[DONE]":
                    return
                try:
                    obj = json.loads(data_s)
                except Exception:
                    return
                if not isinstance(obj, dict):
                    return
                if "error" in obj:
                    had_error = True
                for ch in obj.get("choices") or ():
                    if not isinstance(ch, dict):
                        continue
                    delta = ch.get("delta") or {}
                    if isinstance(delta, dict):
                        r_part = delta.get("reasoning_content")
                        if isinstance(r_part, str) and r_part:
                            step_reasoning.append(r_part)
                        c_part = delta.get("content")
                        if isinstance(c_part, str) and c_part:
                            step_text.append(c_part)
                        tcs = delta.get("tool_calls")
                        if isinstance(tcs, list):
                            for tc_pos, tc in enumerate(tcs):
                                if not isinstance(tc, dict):
                                    continue
                                idx = int(tc.get("index", tc_pos))
                                entry = tc_by_index.setdefault(
                                    idx,
                                    {
                                        "id": "",
                                        "type": "function",
                                        "function": {"name": "", "arguments": ""},
                                    },
                                )
                                if tc.get("id"):
                                    entry["id"] = str(tc["id"])
                                fn = tc.get("function") or {}
                                if isinstance(fn, dict):
                                    if fn.get("name"):
                                        entry["function"]["name"] += str(fn["name"])
                                    if fn.get("arguments"):
                                        entry["function"]["arguments"] += str(
                                            fn["arguments"]
                                        )
                                if str(entry["id"]).startswith("call_ve_fork_"):
                                    saw_fork_prompt = True
                    fr = ch.get("finish_reason")
                    if isinstance(fr, str) and fr:
                        last_finish_reason = fr

            try:
                async for chunk in orig_iter:
                    if isinstance(chunk, (bytes, bytearray, memoryview)):
                        chunk_b = bytes(chunk)
                        chunk_txt = chunk_b.decode("utf-8", errors="replace")
                        out_chunk: bytes | str = chunk_b
                    else:
                        chunk_txt = str(chunk)
                        out_chunk = chunk_txt
                    line_buf += chunk_txt
                    while "\n" in line_buf:
                        one_line, line_buf = line_buf.split("\n", 1)
                        _ingest_sse_line(one_line)
                    if not saw_fork_prompt and not bridge.get("user_synced"):
                        await _gemini_harness_ensure_user_synced(bridge)
                    yield out_chunk
            except Exception:
                had_error = True
                raise
            finally:
                try:
                    if line_buf.strip():
                        _ingest_sse_line(line_buf)
                    if not saw_fork_prompt:
                        await _gemini_harness_ensure_user_synced(bridge)
                        final_text = (
                            "".join(step_text)
                            .replace("\n\n\u2063\n\n", "\n\n")
                            .replace("\u2063", "")
                        )
                        final_reasoning = "".join(step_reasoning)
                        final_tcs = [tc_by_index[k] for k in sorted(tc_by_index)]
                        eff_finish = (
                            "error"
                            if had_error
                            else (
                                last_finish_reason
                                or ("tool_calls" if final_tcs else "stop")
                            )
                        )
                        if final_text or final_reasoning or final_tcs:
                            await _harness_mirror_event(
                                bridge,
                                kind="step",
                                text=final_text,
                                reasoning=final_reasoning,
                                tool_calls=final_tcs or None,
                                finish_reason=eff_finish,
                            )
                        close_status = (
                            "error"
                            if had_error
                            else (
                                "tool_calls"
                                if eff_finish == "tool_calls"
                                else "completed"
                            )
                        )
                        await _harness_finish(bridge, close_status)
                finally:
                    await _aclose_async_gen_shielded(orig_iter)

        resp.body_iterator = _mirrored_sse_iter()
        return resp

    status_code = int(getattr(resp, "status_code", 200) or 200)
    if status_code >= 400:
        await _gemini_harness_ensure_user_synced(bridge)
        await _harness_finish(bridge, "error")
        return resp
    try:
        raw_body = bytes(getattr(resp, "body", b"") or b"")
        data = (
            json.loads(raw_body.decode("utf-8", errors="replace")) if raw_body else {}
        )
    except Exception:
        data = {}
    choices = data.get("choices") if isinstance(data, dict) else None
    if isinstance(choices, list) and choices and isinstance(choices[0], dict):
        ch0 = choices[0]
        raw_msg = ch0.get("message")
        msg: dict[str, Any] = raw_msg if isinstance(raw_msg, dict) else {}
        raw_tcs = msg.get("tool_calls")
        tcs: list[Any] = raw_tcs if isinstance(raw_tcs, list) else []
        if any(
            isinstance(tc, dict) and str(tc.get("id") or "").startswith("call_ve_fork_")
            for tc in tcs
        ):
            return resp
        await _gemini_harness_ensure_user_synced(bridge)
        text = (
            str(msg.get("content") or "")
            .replace("\n\n\u2063\n\n", "\n\n")
            .replace("\u2063", "")
        )
        reasoning = str(msg.get("reasoning_content") or "")
        finish_reason = str(
            ch0.get("finish_reason") or ("tool_calls" if tcs else "stop")
        )
        if text or reasoning or tcs:
            await _harness_mirror_event(
                bridge,
                kind="step",
                text=text,
                reasoning=reasoning,
                tool_calls=tcs or None,
                finish_reason=finish_reason,
            )
        await _harness_finish(
            bridge, "tool_calls" if finish_reason == "tool_calls" else "completed"
        )
    return resp

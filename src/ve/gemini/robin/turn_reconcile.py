from __future__ import annotations
from ve.gemini.common.contracts import RobinRunStateProtocol

from collections.abc import Mapping
from typing import (
    Any,
)
import aiohttp
import asyncio
import inspect
import json
import time
import urllib.parse

import ve.gemini.common.flight_recorder as _m_ve_gemini_common_flight_recorder
import ve.gemini.common.models as _m_ve_gemini_common_models
import ve.gemini.common.protobuf as _m_ve_gemini_common_protobuf
import ve.gemini.common.store as _m_ve_gemini_common_store
import ve.gemini.robin.auth as _m_ve_gemini_robin_auth
import ve.gemini.robin.h2_mux as _m_ve_gemini_robin_h2_mux
import ve.gemini.robin.payload as _m_ve_gemini_robin_payload
import ve.gemini.robin.projectors as _m_ve_gemini_robin_projectors
import ve.gemini.robin.stream_decoder as _m_ve_gemini_robin_stream_decoder
import ve.core.config as _m_ve_core_config
from ve.core.config import (
    _llm_log,
)


async def _robin_reconcile_via_list_turns(
    session: aiohttp.ClientSession | None,
    access_token: str,
    conversation_id: str,
    request_id: str,
    decoder: _m_ve_gemini_robin_stream_decoder._RobinStreamDecoder,
    *,
    device_id: str = "",
    server_token: str = "",
    timeout_s: float | None = None,
) -> list[dict[str, Any]]:
    """Reconcile an abnormally interrupted PQ stream against bounded `ListConversationTurns`."""
    if not (access_token and conversation_id and request_id):
        return []
    eff_timeout = max(
        0.02,
        float(
            _m_ve_core_config._ROBIN_RECONCILE_TIMEOUT_SECONDS
            if timeout_s is None
            else timeout_s
        ),
    )
    deadline = time.monotonic() + eff_timeout
    account_mode_id = _m_ve_gemini_robin_auth._robin_account_bard_mode_id(access_token)
    req_pb = _m_ve_gemini_robin_payload._robin_build_list_turns_frame(
        conversation_id=conversation_id,
        device_id=device_id,
        bard_mode_id=account_mode_id,
    )
    payload = _m_ve_gemini_common_protobuf._robin_pack_grpc_frames(
        [req_pb], compress=True
    )
    headers = _m_ve_gemini_common_protobuf._robin_apply_standard_grpc_headers(
        {
            "Authorization": f"Bearer {access_token}",
            "Content-Type": "application/grpc",
            "TE": "trailers",
            "grpc-accept-encoding": "identity,deflate,gzip",
            "User-Agent": _m_ve_gemini_common_models.GEMINI_ROBIN_GRPC_USER_AGENT,
            "x-ios-bundle-identifier": "com.google.GeminiMacOS",
            "accept-language": "en",
        },
        compressed=True,
    )
    if server_token:
        headers["X-Server-Token"] = server_token
    try:
        raw = b""
        if session is not None:
            if _m_ve_gemini_robin_h2_mux._robin_session_post_is_custom(session):
                rem = max(0.02, deadline - time.monotonic())
                resp = await asyncio.wait_for(
                    session.post(
                        _m_ve_gemini_common_models.GEMINI_ROBIN_LIST_TURNS_URL,
                        data=payload,
                        headers=headers,
                    ),
                    timeout=rem,
                )
                try:
                    rem = max(0.02, deadline - time.monotonic())
                    raw = (
                        await asyncio.wait_for(resp.read(), timeout=rem)
                        if hasattr(resp, "read")
                        else b""
                    )
                finally:
                    if hasattr(resp, "release"):
                        resp.release()
            else:
                rem = max(0.02, deadline - time.monotonic())
                resp = await asyncio.wait_for(
                    _m_ve_gemini_robin_auth._robin_post_http2_grpc(
                        _m_ve_gemini_common_models.GEMINI_ROBIN_LIST_TURNS_URL,
                        headers,
                        payload,
                        end_stream=True,
                        timeout_s=rem,
                    ),
                    timeout=rem,
                )
                try:
                    rem = max(0.02, deadline - time.monotonic())
                    raw = await asyncio.wait_for(resp.read(), timeout=rem)
                finally:
                    resp.release()
        if not raw:
            return []
        turns = _m_ve_gemini_robin_projectors._robin_parse_conversation_turns(raw)
        matched = next(
            (t for t in turns if str(t.get("request_id") or "") == request_id),
            None,
        )
        if matched is None:
            return []
        out_chunks: list[dict[str, Any]] = []
        if matched.get("response_id"):
            decoder.response_id = str(matched["response_id"])
            decoder.run.response_id = str(matched["response_id"])
        if matched.get("history_states_raw"):
            decoder.run.state_tape.reconcile_terminal_history(
                matched["history_states_raw"],
                response_id=decoder.response_id,
            )
            had_block_rows = (
                decoder.run.thought_projector.current_block_has_delivered_rows()
            )
            thought_delta = decoder.run.thought_projector.consume_delta()
            if thought_delta:
                out_chunks.extend(
                    decoder._emit_thought_with_attribution(
                        thought_delta, had_block_rows=had_block_rows
                    )
                )
        is_final = bool(matched.get("is_completed"))
        if matched.get("answer_text"):
            raw_answer = str(matched["answer_text"])
            ans_delta = decoder.run.answer_projector.update_snapshot(
                raw_answer, final=is_final
            )
            if is_final:
                proj_tail = decoder.run.answer_projector.flush()
                raw_stream = ans_delta + proj_tail
                visible_delta = (
                    decoder.action_card_filter.feed(raw_stream) if raw_stream else ""
                ) + decoder.action_card_filter.flush()
            else:
                visible_delta = (
                    decoder.action_card_filter.feed(ans_delta) if ans_delta else ""
                )
            if visible_delta:
                if (
                    is_final
                    and not decoder.emitted_answer_text.strip()
                    and not visible_delta.strip()
                    and (
                        decoder.action_card_filter.seen
                        or matched.get("has_action_card")
                        or matched.get("action_card_text")
                    )
                ):
                    visible_delta = ""
            if visible_delta:
                if decoder._pending_leading_ws:
                    visible_delta = decoder._pending_leading_ws + visible_delta
                    decoder._pending_leading_ws = ""
                out_chunks.extend(decoder._maybe_emit_model_attribution_chunk())
                decoder.emitted_answer_chars += len(visible_delta)
                decoder.emitted_answer_text += visible_delta
                out_chunks.append(decoder._make_chunk({"content": visible_delta}))
        if is_final:
            card_seen = bool(
                decoder.action_card_filter.seen
                or matched.get("has_action_card")
                or matched.get("action_card_text")
            )
            if card_seen:
                decoder.action_card_seen = True
                cleaned_card = (
                    _m_ve_gemini_robin_projectors._robin_clean_action_card_text(
                        str(matched.get("action_card_text") or "")
                    )
                )
                if cleaned_card:
                    decoder.action_card_clean_text = cleaned_card
            if (
                not decoder.emitted_answer_text.strip()
                and not decoder.pending_tool_calls
                and card_seen
            ):
                decoder._pending_leading_ws = ""
                decoder.pure_action_card_only = True
            elif not decoder.emitted_answer_text.strip():
                decoder._pending_leading_ws = ""
            decoder.is_completed = True
            decoder.eod = True
            decoder.run.execution_state = "TERMINAL"
            decoder.run.outcome_state = "SUCCEEDED"
            decoder.run.finalization_state = "CLOSED"
        return out_chunks
    except asyncio.TimeoutError:
        _llm_log.debug(
            "ListConversationTurns reconciliation timed out after %.1fs", eff_timeout
        )
        return []
    except Exception as exc:
        _llm_log.debug("ListConversationTurns reconciliation failed: %s", exc)
        return []


async def _robin_resolve_response_id_via_list_turns(
    session: aiohttp.ClientSession | None,
    access_token: str,
    conversation_id: str,
    request_id: str,
    *,
    device_id: str = "",
    server_token: str = "",
    timeout_s: float | None = None,
) -> str:
    """Resolve `response_id` (`rc_...`) via bounded `ListConversationTurns` when aborted before `rc_` arrived."""
    if not (access_token and conversation_id and request_id):
        return ""
    eff_timeout = max(
        0.02,
        float(
            _m_ve_core_config._ROBIN_RECONCILE_TIMEOUT_SECONDS
            if timeout_s is None
            else timeout_s
        ),
    )
    deadline = time.monotonic() + eff_timeout
    account_mode_id = _m_ve_gemini_robin_auth._robin_account_bard_mode_id(access_token)
    req_pb = _m_ve_gemini_robin_payload._robin_build_list_turns_frame(
        conversation_id=conversation_id,
        device_id=device_id,
        bard_mode_id=account_mode_id,
    )
    payload = _m_ve_gemini_common_protobuf._robin_pack_grpc_frames(
        [req_pb], compress=True
    )
    headers = _m_ve_gemini_common_protobuf._robin_apply_standard_grpc_headers(
        {
            "Authorization": f"Bearer {access_token}",
            "Content-Type": "application/grpc",
            "TE": "trailers",
            "grpc-accept-encoding": "identity,deflate,gzip",
            "User-Agent": _m_ve_gemini_common_models.GEMINI_ROBIN_GRPC_USER_AGENT,
            "x-ios-bundle-identifier": "com.google.GeminiMacOS",
            "accept-language": "en",
        },
        compressed=True,
    )
    if server_token:
        headers["X-Server-Token"] = server_token
    try:
        raw = b""
        if session is not None:
            if _m_ve_gemini_robin_h2_mux._robin_session_post_is_custom(session):
                rem = max(0.02, deadline - time.monotonic())
                resp = await asyncio.wait_for(
                    session.post(
                        _m_ve_gemini_common_models.GEMINI_ROBIN_LIST_TURNS_URL,
                        data=payload,
                        headers=headers,
                    ),
                    timeout=rem,
                )
                try:
                    rem = max(0.02, deadline - time.monotonic())
                    raw = (
                        await asyncio.wait_for(resp.read(), timeout=rem)
                        if hasattr(resp, "read")
                        else b""
                    )
                finally:
                    if hasattr(resp, "release"):
                        resp.release()
            else:
                rem = max(0.02, deadline - time.monotonic())
                resp = await asyncio.wait_for(
                    _m_ve_gemini_robin_auth._robin_post_http2_grpc(
                        _m_ve_gemini_common_models.GEMINI_ROBIN_LIST_TURNS_URL,
                        headers,
                        payload,
                        end_stream=True,
                        timeout_s=rem,
                    ),
                    timeout=rem,
                )
                try:
                    rem = max(0.02, deadline - time.monotonic())
                    raw = await asyncio.wait_for(resp.read(), timeout=rem)
                finally:
                    resp.release()
        if not raw:
            return ""
        turns = _m_ve_gemini_robin_projectors._robin_parse_conversation_turns(raw)
        matched = next(
            (t for t in turns if str(t.get("request_id") or "") == request_id),
            None,
        )
        if matched is not None and matched.get("response_id"):
            return str(matched["response_id"]).strip()
    except asyncio.TimeoutError:
        _llm_log.debug(
            "ListConversationTurns response_id lookup timed out after %.1fs",
            eff_timeout,
        )
    except Exception as exc:
        _llm_log.debug("ListConversationTurns response_id lookup failed: %s", exc)
    return ""


async def _robin_open_execute_remote_tools_stream(
    session: aiohttp.ClientSession,
    access_token: str,
    conversation_id: str,
    *,
    server_token: str = "",
    mux: _m_ve_gemini_robin_h2_mux._RobinHTTP2Mux | None = None,
    timeout_s: float | None = None,
    avoid_mux: object | None = None,
    err_out: dict[str, object] | None = None,
) -> tuple[Any, Any]:
    """Open the bidirectional `ExecuteRemoteTools` stream on the same HTTP/2 connection."""
    connect_pb = (
        _m_ve_gemini_robin_payload._robin_build_execute_remote_tools_connect_frame(
            conversation_id
        )
    )
    payload = _m_ve_gemini_common_protobuf._robin_pack_grpc_frames([connect_pb])
    headers = {
        "Authorization": f"Bearer {access_token}",
        "Content-Type": "application/grpc",
        "TE": "trailers",
        "grpc-accept-encoding": "identity,deflate,gzip",
        "User-Agent": _m_ve_gemini_common_models.GEMINI_ROBIN_GRPC_USER_AGENT,
        "x-ios-bundle-identifier": "com.google.GeminiMacOS",
        "accept-language": "en",
    }
    if server_token:
        headers["X-Server-Token"] = server_token
    if _m_ve_gemini_robin_h2_mux._robin_session_post_is_custom(session):
        resp: Any = await session.post(
            _m_ve_gemini_common_models.GEMINI_ROBIN_EXECUTE_REMOTE_TOOLS_URL,
            data=payload,
            headers=headers,
        )
        resp.keep_open = True
        return resp, resp.content.iter_any()
    post_err_out: dict[str, object] = err_out if err_out is not None else {}
    try:
        if timeout_s is not None:
            resp = await _m_ve_gemini_robin_auth._robin_post_http2_grpc(
                _m_ve_gemini_common_models.GEMINI_ROBIN_EXECUTE_REMOTE_TOOLS_URL,
                headers,
                payload,
                end_stream=False,
                mux=mux,
                timeout_s=timeout_s,
                avoid_mux=avoid_mux,
                err_out=post_err_out,
            )
        else:
            resp = await _m_ve_gemini_robin_auth._robin_post_http2_grpc(
                _m_ve_gemini_common_models.GEMINI_ROBIN_EXECUTE_REMOTE_TOOLS_URL,
                headers,
                payload,
                end_stream=False,
                mux=mux,
                avoid_mux=avoid_mux,
                err_out=post_err_out,
            )
    finally:
        if err_out is not None:
            for _k in ("phase", "error_kind", "attempted_mux"):
                if _k in post_err_out:
                    err_out[_k] = post_err_out[_k]
    _m_ve_gemini_common_flight_recorder._gemini_debug_log_event(
        conversation_id,
        "ert_connect",
        {
            "conversation_id": conversation_id,
            "status": resp.status,
            "same_mux": bool(mux is not None and getattr(resp, "_mux", None) is mux),
        },
    )
    if resp.status >= 400:
        if err_out is not None:
            detail = urllib.parse.unquote(str(resp.headers.get("grpc-message") or ""))
            if not detail and getattr(resp, "_pending", None):
                try:
                    raw_body = (
                        b"".join(resp._pending).decode("utf-8", "replace").strip()
                    )
                    try:
                        parsed_body = json.loads(raw_body)
                        detail = str(
                            (parsed_body.get("error") or {}).get("message") or raw_body
                        )
                    except Exception:
                        detail = raw_body
                except Exception:
                    detail = ""
            if not detail:
                detail = f"RobinService ExecuteRemoteTools returned HTTP {resp.status}"
            synth_kind = str(getattr(resp, "_synthetic_error_kind", "") or "")
            if resp.status == 401:
                err_kind = "auth_401"
            elif synth_kind:
                err_kind = synth_kind
            elif resp.status == 504:
                err_kind = "open_timeout"
            else:
                err_kind = "http_error"
            failed_mux = getattr(resp, "_mux", None)
            if failed_mux is None and err_kind != "get_mux_timeout":
                failed_mux = post_err_out.get("attempted_mux")
            err_out.update(
                {
                    "status": resp.status,
                    "error_kind": err_kind,
                    "detail": detail,
                    "mux": failed_mux,
                    "attempted_mux": post_err_out.get("attempted_mux"),
                }
            )
        resp.release()
        return None, None
    resp.keep_open = True
    return resp, resp.content.iter_any()


async def _robin_send_report_presence(
    session: aiohttp.ClientSession,
    access_token: str,
    conversation_id: str,
    *,
    device_id: str = "",
    server_token: str = "",
    mux: _m_ve_gemini_robin_h2_mux._RobinHTTP2Mux | None = None,
    is_active: bool = True,
    bard_mode_id: str | None = None,
    timeout_s: float | None = None,
    avoid_mux: object | None = None,
    err_out: dict[str, object] | None = None,
) -> bool:
    """Send unary `ReportClientPresence` heartbeat for an active task conversation."""
    if not conversation_id or not access_token:
        return False
    if avoid_mux is not None and mux is avoid_mux:
        mux = None
    deadline = (
        time.monotonic() + max(0.02, float(timeout_s))
        if timeout_s is not None
        else None
    )

    def _rem_budget() -> float | None:
        if deadline is None:
            return None
        return max(0.02, deadline - time.monotonic())

    try:
        resolved_mode_id = (
            bard_mode_id
            if bard_mode_id is not None
            else _m_ve_gemini_robin_auth._robin_account_bard_mode_id(access_token)
        )
        if not resolved_mode_id and device_id:
            if err_out is not None:
                err_out["phase"] = "resolve_mode"
            try:
                resolve_coro = _m_ve_gemini_robin_auth._robin_resolve_bard_mode_id(
                    session,
                    access_token,
                    device_id,
                    server_token=server_token,
                    session_id=conversation_id,
                )
                rem = _rem_budget()
                resolved_mode_id = (
                    await asyncio.wait_for(resolve_coro, timeout=rem)
                    if rem is not None
                    else await resolve_coro
                )
            except asyncio.TimeoutError:
                if err_out is not None:
                    err_out["error_kind"] = "resolve_mode_timeout"
                raise
        frame_pb = _m_ve_gemini_robin_payload._robin_build_report_presence_frame(
            conversation_id=conversation_id,
            device_id=device_id,
            is_active=is_active,
            bard_mode_id=resolved_mode_id,
        )
        payload = _m_ve_gemini_common_protobuf._robin_pack_grpc_frames([frame_pb])
        headers = {
            "Authorization": f"Bearer {access_token}",
            "Content-Type": "application/grpc",
            "TE": "trailers",
            "grpc-accept-encoding": "identity,deflate,gzip",
            "grpc-timeout": "59999998u",
            "User-Agent": _m_ve_gemini_common_models.GEMINI_ROBIN_GRPC_USER_AGENT,
            "x-ios-bundle-identifier": "com.google.GeminiMacOS",
            "accept-language": "en",
        }
        if server_token:
            headers["X-Server-Token"] = server_token
        if _m_ve_gemini_robin_h2_mux._robin_session_post_is_custom(session):
            if err_out is not None:
                err_out["phase"] = "custom_post"
            try:
                post_coro = session.post(
                    _m_ve_gemini_common_models.GEMINI_ROBIN_REPORT_PRESENCE_URL,
                    data=payload,
                    headers=headers,
                )
                rem = _rem_budget()
                resp = (
                    await asyncio.wait_for(post_coro, timeout=rem)
                    if rem is not None
                    else await post_coro
                )
            except asyncio.TimeoutError:
                if err_out is not None:
                    err_out["error_kind"] = "custom_post_timeout"
                raise
            if hasattr(resp, "release"):
                resp.release()
            return getattr(resp, "status", 200) < 400
        rem = _rem_budget()
        if rem is not None:
            resp = await _m_ve_gemini_robin_auth._robin_post_http2_grpc(
                _m_ve_gemini_common_models.GEMINI_ROBIN_REPORT_PRESENCE_URL,
                headers,
                payload,
                end_stream=True,
                mux=mux,
                timeout_s=rem,
                avoid_mux=avoid_mux,
                err_out=err_out,
            )
        else:
            resp = await _m_ve_gemini_robin_auth._robin_post_http2_grpc(
                _m_ve_gemini_common_models.GEMINI_ROBIN_REPORT_PRESENCE_URL,
                headers,
                payload,
                end_stream=True,
                mux=mux,
                avoid_mux=avoid_mux,
                err_out=err_out,
            )
        synth_kind = str(getattr(resp, "_synthetic_error_kind", "") or "")
        if synth_kind in (
            "get_mux_timeout",
            "open_timeout",
        ):
            if err_out is not None:
                err_out["error_kind"] = synth_kind
                err_out["attempted_mux"] = (
                    getattr(resp, "_mux", None) or err_out.get("attempted_mux") or mux
                )
            resp.release()
            raise asyncio.TimeoutError("Robin ReportClientPresence timed out")
        try:
            rem = _rem_budget()
            if rem is not None:
                await asyncio.wait_for(resp.read(), timeout=rem)
            else:
                await resp.read()
        except asyncio.TimeoutError:
            if err_out is not None:
                err_out["phase"] = "read_body"
                err_out["error_kind"] = "read_timeout"
                err_out["attempted_mux"] = (
                    getattr(resp, "_mux", None) or err_out.get("attempted_mux") or mux
                )
            raise
        finally:
            arelease_fn = getattr(resp, "arelease", None)
            release_fn = getattr(resp, "release", None)
            if callable(arelease_fn):
                try:
                    rel_res = arelease_fn(reset=True)
                    if inspect.isawaitable(rel_res):
                        await asyncio.wait_for(
                            rel_res,
                            timeout=_m_ve_core_config._ROBIN_RECONCILE_STREAM_RELEASE_TIMEOUT_SECONDS,
                        )
                except asyncio.CancelledError:
                    if callable(release_fn):
                        try:
                            release_fn()
                        except Exception:
                            pass
                    raise
                except Exception:
                    if callable(release_fn):
                        try:
                            release_fn()
                        except Exception:
                            pass
            elif callable(release_fn):
                try:
                    release_fn()
                except Exception:
                    pass
        return resp.status < 400
    except asyncio.TimeoutError:
        raise
    except Exception:
        return False


async def _robin_send_abort_generation(
    session: aiohttp.ClientSession | None,
    access_token: str,
    conversation_id: str,
    request_id: str,
    *,
    device_id: str = "",
    server_token: str = "",
    run: RobinRunStateProtocol | None = None,
    timeout_s: float | None = None,
) -> bool:
    """Send unary `RobinService/AbortGeneration` for an exact `(conversation_id, request_id)` target.

    Never substitutes `parent_request_id` if `request_id` is empty.
    """
    if not (conversation_id and request_id and access_token):
        return False
    if timeout_s is None:
        base_to = float(_m_ve_core_config._ROBIN_RECONCILE_TIMEOUT_SECONDS)
        effective_timeout_s = (
            base_to
            if base_to < 1.0
            else max(base_to, _m_ve_core_config._ROBIN_ABORT_REQUEST_MIN_TIMEOUT_S)
        )
    else:
        effective_timeout_s = float(timeout_s)
    deadline = time.monotonic() + max(0.05, effective_timeout_s)
    sid_dbg = (
        str(getattr(run, "client_session_id", "") or getattr(run, "session_key", ""))
        if run is not None
        else "default"
    ) or "default"
    run_id_dbg = str(getattr(run, "run_id", "") or "") if run is not None else ""
    if run is not None:
        run.cancellation_state = "SENT"
        _m_ve_gemini_common_store.get_dsh_store().record_outbound_action(
            run_id=run.run_id,
            action_type="AbortGeneration",
            target_conv_id=conversation_id,
            target_req_id=request_id,
            status="SENT",
        )
    account_mode_id = _m_ve_gemini_robin_auth._robin_account_bard_mode_id(access_token)
    frame_pb = _m_ve_gemini_robin_payload._robin_build_abort_generation_frame(
        conversation_id=conversation_id,
        request_id=request_id,
        device_id=device_id,
        bard_mode_id=account_mode_id,
    )
    payload = _m_ve_gemini_common_protobuf._robin_pack_grpc_frames(
        [frame_pb], compress=True
    )
    headers = _m_ve_gemini_common_protobuf._robin_apply_standard_grpc_headers(
        {
            "Authorization": f"Bearer {access_token}",
            "Content-Type": "application/grpc",
            "TE": "trailers",
            "grpc-accept-encoding": "identity,deflate,gzip",
            "User-Agent": _m_ve_gemini_common_models.GEMINI_ROBIN_GRPC_USER_AGENT,
            "x-ios-bundle-identifier": "com.google.GeminiMacOS",
            "accept-language": "en",
        },
        compressed=True,
    )
    if server_token:
        headers["X-Server-Token"] = server_token

    def _extract_response_meta(resp_obj: object) -> tuple[int, str, str]:
        status_val = int(getattr(resp_obj, "status", 200) or 0)
        grpc_status_val = ""
        grpc_msg_val = ""
        for container_attr in ("headers", "trailers"):
            container = getattr(resp_obj, container_attr, None)
            if isinstance(container, Mapping):
                for raw_k, raw_v in container.items():
                    k_lc = str(raw_k or "").strip().lower()
                    if k_lc == "grpc-status" and raw_v not in (None, ""):
                        grpc_status_val = str(raw_v).strip()
                    elif k_lc == "grpc-message" and raw_v not in (None, ""):
                        grpc_msg_val = urllib.parse.unquote(str(raw_v).strip())
        return status_val, grpc_status_val, grpc_msg_val

    http_status = 0
    grpc_status = ""
    grpc_message = ""
    err_detail = ""
    phase = ""
    error_kind = ""
    post_err_out: dict[str, object] = {}
    ok = False
    try:
        use_custom_session = bool(
            session is not None
            and not getattr(session, "closed", False)
            and _m_ve_gemini_robin_h2_mux._robin_session_post_is_custom(session)
        )
        if use_custom_session and session is not None:
            rem_post = max(0.02, deadline - time.monotonic())
            phase = "post_headers"
            resp = await asyncio.wait_for(
                session.post(
                    _m_ve_gemini_common_models.GEMINI_ROBIN_ABORT_GENERATION_URL,
                    data=payload,
                    headers=headers,
                ),
                timeout=rem_post,
            )
            try:
                read_fn = getattr(resp, "read", None)
                if callable(read_fn):
                    rem_read = max(0.02, deadline - time.monotonic())
                    read_res = read_fn()
                    if inspect.isawaitable(read_res):
                        await asyncio.wait_for(read_res, timeout=rem_read)
                http_status, grpc_status, grpc_message = _extract_response_meta(resp)
            except Exception as read_exc:
                http_status, grpc_status, grpc_message = _extract_response_meta(resp)
                phase = "read_body"
                error_kind = (
                    "read_timeout"
                    if isinstance(read_exc, asyncio.TimeoutError)
                    else type(read_exc).__name__
                )
                err_detail = f"{type(read_exc).__name__}: {read_exc}"
                ok = False
            else:
                ok = 200 <= http_status < 400 and grpc_status in ("", "0")
                if not ok:
                    if grpc_status and grpc_status not in ("", "0"):
                        error_kind = f"grpc_status_{grpc_status}"
                    elif http_status:
                        error_kind = f"http_{http_status}"
            finally:
                if hasattr(resp, "release"):
                    try:
                        resp.release()
                    except Exception:
                        pass
        else:
            rem_post = max(0.02, deadline - time.monotonic())
            post_fn = _m_ve_gemini_robin_auth._robin_post_http2_grpc
            accepts_timeout = False
            accepts_err_out = False
            try:
                sig = inspect.signature(post_fn)
                has_varkw = any(
                    p.kind == inspect.Parameter.VAR_KEYWORD
                    for p in sig.parameters.values()
                )
                accepts_timeout = has_varkw or ("timeout_s" in sig.parameters)
                accepts_err_out = has_varkw or ("err_out" in sig.parameters)
            except (TypeError, ValueError):
                pass
            outer_wait = rem_post + 0.25 if rem_post >= 0.5 else rem_post
            phase = "post_headers"
            if accepts_timeout and accepts_err_out:
                post_coro = post_fn(
                    _m_ve_gemini_common_models.GEMINI_ROBIN_ABORT_GENERATION_URL,
                    headers,
                    payload,
                    end_stream=True,
                    timeout_s=rem_post,
                    err_out=post_err_out,
                )
            elif accepts_timeout:
                post_coro = post_fn(
                    _m_ve_gemini_common_models.GEMINI_ROBIN_ABORT_GENERATION_URL,
                    headers,
                    payload,
                    end_stream=True,
                    timeout_s=rem_post,
                )
            elif accepts_err_out:
                post_coro = post_fn(
                    _m_ve_gemini_common_models.GEMINI_ROBIN_ABORT_GENERATION_URL,
                    headers,
                    payload,
                    end_stream=True,
                    err_out=post_err_out,
                )
            else:
                post_coro = post_fn(
                    _m_ve_gemini_common_models.GEMINI_ROBIN_ABORT_GENERATION_URL,
                    headers,
                    payload,
                    end_stream=True,
                )
            resp = await asyncio.wait_for(post_coro, timeout=outer_wait)
            if post_err_out.get("phase"):
                phase = str(post_err_out["phase"])
            if post_err_out.get("error_kind"):
                error_kind = str(post_err_out["error_kind"])
            elif getattr(resp, "_synthetic_error_kind", ""):
                error_kind = str(getattr(resp, "_synthetic_error_kind", ""))
            try:
                rem_read = max(0.02, deadline - time.monotonic())
                await asyncio.wait_for(resp.read(), timeout=rem_read)
                http_status, grpc_status, grpc_message = _extract_response_meta(resp)
            except Exception as read_exc:
                http_status, grpc_status, grpc_message = _extract_response_meta(resp)
                phase = "read_body"
                if isinstance(read_exc, asyncio.TimeoutError):
                    error_kind = "read_timeout"
                elif not error_kind:
                    error_kind = type(read_exc).__name__
                err_detail = f"{type(read_exc).__name__}: {read_exc}"
                ok = False
            else:
                ok = 200 <= http_status < 400 and grpc_status in ("", "0")
                if not ok and not error_kind:
                    if grpc_status and grpc_status not in ("", "0"):
                        error_kind = f"grpc_status_{grpc_status}"
                    elif http_status:
                        error_kind = f"http_{http_status}"
            finally:
                try:
                    resp.release()
                except Exception:
                    pass
    except Exception as exc:
        if post_err_out.get("phase"):
            phase = str(post_err_out["phase"])
        if post_err_out.get("error_kind"):
            error_kind = str(post_err_out["error_kind"])
        elif not error_kind:
            error_kind = (
                "post_timeout"
                if isinstance(exc, asyncio.TimeoutError)
                else type(exc).__name__
            )
        err_detail = f"{type(exc).__name__}: {exc}"
        ok = False

    terminal_status = "CONFIRMED" if ok else "FAILED"
    if run is not None:
        run.cancellation_state = terminal_status
        _m_ve_gemini_common_store.get_dsh_store().record_outbound_action(
            run_id=run.run_id,
            action_type="AbortGeneration",
            target_conv_id=conversation_id,
            target_req_id=request_id,
            status=terminal_status,
        )
    if ok:
        _llm_log.info(
            "Robin AbortGeneration confirmed (run=%s conv=%s req=%s http=%s grpc=%s)",
            run_id_dbg,
            conversation_id,
            request_id,
            http_status,
            grpc_status or "0",
        )
    else:
        _llm_log.warning(
            "Robin AbortGeneration failed (run=%s conv=%s req=%s phase=%s kind=%s http=%s grpc=%s msg=%s err=%s)",
            run_id_dbg,
            conversation_id,
            request_id,
            phase,
            error_kind,
            http_status,
            grpc_status,
            grpc_message,
            err_detail,
        )
    _m_ve_gemini_common_flight_recorder._gemini_debug_log_event(
        sid_dbg,
        "robin_abort_generation",
        {
            "run_id": run_id_dbg,
            "conv_id": conversation_id,
            "req_id": request_id,
            "phase": phase,
            "error_kind": error_kind,
            "http_status": http_status,
            "grpc_status": grpc_status,
            "grpc_message": grpc_message,
            "ok": ok,
            "error": err_detail,
        },
    )
    return ok

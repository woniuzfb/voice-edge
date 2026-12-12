from __future__ import annotations

import time

import ve.browser.doubao.client as _m_ve_browser_doubao_client
import ve.browser.qwen as _m_ve_browser_qwen
import ve.protocol.browser_state_store as _m_ve_protocol_browser_state_store
from ve.browser.deepseek import (
    _DEEPSEEK_HTTP_LAST_SESSION_BY_MODEL_TYPE,
    _DEEPSEEK_HTTP_LOCK,
    _deepseek_http_clear_last_session,
    _direct_deepseek_chat_response,
)
from ve.browser.doubao.client import (
    _DOUBAO_HTTP_CONVERSATION_LOCK,
    _direct_doubao_chat_response,
    _doubao_http_clear_last_conversation_id,
)
from ve.browser.m365 import _direct_m365_chat_response
from ve.browser.qwen import (
    _QWEN_HTTP_CHAT_LOCK,
    _direct_qwen_chat_response,
    _qwen_http_clear_chat_id,
)
from ve.core.config import (
    DEEPSEEK_BROWSER_MODEL_TYPES,
    M365_BROWSER_MODEL_TONES,
)
from ve.gemini.aistudio.build_store import _ais_clear_build_sessions
from ve.gemini.aistudio.runtime import (
    AIS_BROWSER_RUNTIME,
    _ais_clear_playground_sessions,
    _ais_reset_sessions_for_tests,
)
from ve.protocol.browser_state_store import (
    VOICE_EDGE_DISABLE_CONVERSATION_PERSISTENCE,
    VOICE_EDGE_RESTORE_LAST_CONVERSATION,
    _BROWSER_STATE_LOCK,
    _browser_persisted_conversation,
    _browser_state_read,
    _browser_state_read_unlocked,
    _browser_state_write_unlocked,
)
from ve.protocol.client_extract import (
    _M365_HTTP_CONVERSATION_LOCK,
    _M365_HTTP_LAST_BY_TONE,
)


def _browser_state_report() -> dict:
    """Secret-free summary of persisted + in-memory browser state for the
    extension panel. Never includes cookie values or Authorization tokens.
    """
    state = _browser_state_read()
    providers = state.get("providers", {}) if isinstance(state, dict) else {}

    def _auth_summary(provider: str) -> dict:
        raw = providers.get(provider, {}) if isinstance(providers, dict) else {}
        auth = raw.get("auth", {}) if isinstance(raw, dict) else {}
        cookies = auth.get("cookies") if isinstance(auth, dict) else None
        # DeepSeek does not keep a flat auth.cookies list; its cookies live
        # inside the Playwright storage_state blob (auth.storage_state.cookies).
        # Fall back to that so the panel does not report 0 cookies for DeepSeek.
        if not (isinstance(cookies, list) and cookies):
            storage_state = (
                auth.get("storage_state") if isinstance(auth, dict) else None
            )
            if isinstance(storage_state, dict):
                nested = storage_state.get("cookies")
                if isinstance(nested, list):
                    cookies = nested
        cookie_list = cookies if isinstance(cookies, list) else []
        names = sorted(
            {
                str(item.get("name") or "")
                for item in cookie_list
                if isinstance(item, dict) and item.get("name")
            }
        )
        return {
            # Raw stored-cookie count (DeepSeek keeps same-name cookies for
            # multiple domains, so this can exceed the number of unique names).
            "cookie_count": len(cookie_list),
            "cookie_names": names,
            "has_authorization": bool(
                str((auth or {}).get("authorization") or "").strip()
            ),
            "account_id": str((auth or {}).get("account_id") or ""),
            "has_sessionid": "sessionid" in names,
        }

    with _DEEPSEEK_HTTP_LOCK:
        ds_runtime = dict(_DEEPSEEK_HTTP_LAST_SESSION_BY_MODEL_TYPE)
    ds_conv = _browser_persisted_conversation("deepseek")
    ds_last_ids = ds_conv.get("last_conversation_ids", {})
    ds_last_ids = ds_last_ids if isinstance(ds_last_ids, dict) else {}
    ds_sessions = {}
    for mode in ("default", "expert", "vision"):
        ds_sessions[mode] = (
            str(ds_runtime.get(mode) or "").strip()
            or str(ds_last_ids.get(mode) or "").strip()
        )
    ds_modes = ds_conv.get("model_types", {})
    ds_mode_count = len(ds_modes) if isinstance(ds_modes, dict) else 0

    with _QWEN_HTTP_CHAT_LOCK:
        qwen_runtime_id = _m_ve_browser_qwen._QWEN_HTTP_LAST_CHAT_ID
    qwen_conv = _browser_persisted_conversation("qwen")
    qwen_id = (
        str(qwen_runtime_id or "").strip()
        or str(qwen_conv.get("conversation_id") or "").strip()
    )

    with _DOUBAO_HTTP_CONVERSATION_LOCK:
        db_runtime_id = _m_ve_browser_doubao_client._DOUBAO_HTTP_LAST_CONVERSATION_ID
    db_conv = _browser_persisted_conversation("doubao")
    db_id = (
        str(db_runtime_id or "").strip()
        or str(db_conv.get("conversation_id") or "").strip()
    )

    with _M365_HTTP_CONVERSATION_LOCK:
        m365_runtime_ids = dict(_M365_HTTP_LAST_BY_TONE)
    m365_conv = _browser_persisted_conversation("m365")
    m365_saved_ids = m365_conv.get("last_conversation_ids", {})
    m365_saved_ids = m365_saved_ids if isinstance(m365_saved_ids, dict) else {}
    m365_ids = {
        tone: str(m365_runtime_ids.get(tone) or m365_saved_ids.get(tone) or "").strip()
        for tone in M365_BROWSER_MODEL_TONES.values()
    }

    return {
        "type": "STATE_REPORT",
        "generated_at": int(time.time() * 1000),
        "state_path": str(
            _m_ve_protocol_browser_state_store.VOICE_EDGE_BROWSER_STATE_PATH
        ),
        "updated_at": float(state.get("updated_at") or 0.0)
        if isinstance(state, dict)
        else 0.0,
        "restore_last_conversation": bool(VOICE_EDGE_RESTORE_LAST_CONVERSATION),
        "conversation_persistence_disabled": bool(
            VOICE_EDGE_DISABLE_CONVERSATION_PERSISTENCE
        ),
        "providers": {
            "deepseek": {
                "sessions_by_mode": ds_sessions,
                "known_conversation_count": ds_mode_count,
                "auth": _auth_summary("deepseek"),
            },
            "qwen": {
                "conversation_id": qwen_id,
                "auth": _auth_summary("qwen"),
            },
            "doubao": {
                "conversation_id": db_id,
                "auth": _auth_summary("doubao"),
            },
            "m365": {
                "conversations_by_tone": m365_ids,
                "auth": _auth_summary("m365"),
            },
            "aistudio": AIS_BROWSER_RUNTIME.status_summary(),
        },
    }


def _browser_state_mutate(message: dict) -> dict:
    """Clear a stored conversation so the next request starts a fresh one.

    This reuses the exact clear helpers the stale-recovery path already uses.
    It never touches auth/cookies, never deletes a server-side conversation,
    and does not affect the XiaoAI bridge (which keeps its own in-process
    conversation id). Both "clear" and "new" map to the same safe action.
    """
    action = str(message.get("action") or "").strip().lower()
    provider = str(message.get("provider") or "").strip().lower()
    if action not in {"clear", "new"}:
        raise ValueError("unsupported state mutate action")
    if provider == "qwen":
        _qwen_http_clear_chat_id()
    elif provider == "doubao":
        _doubao_http_clear_last_conversation_id()
    elif provider == "deepseek":
        model_type = str(message.get("model_type") or "").strip().lower()
        modes = (
            (model_type,)
            if model_type in {"default", "expert", "vision"}
            else ("default", "expert", "vision")
        )
        for mode in modes:
            _deepseek_http_clear_last_session("", mode)
    elif provider == "m365":
        requested_tone = str(message.get("model_type") or "").strip()
        tones = (
            (M365_BROWSER_MODEL_TONES[requested_tone],)
            if requested_tone in M365_BROWSER_MODEL_TONES
            else tuple(M365_BROWSER_MODEL_TONES.values())
        )
        with _M365_HTTP_CONVERSATION_LOCK:
            for tone in tones:
                _M365_HTTP_LAST_BY_TONE[tone] = ""
        if not VOICE_EDGE_DISABLE_CONVERSATION_PERSISTENCE:
            with _BROWSER_STATE_LOCK:
                state = _browser_state_read_unlocked()
                conv = state["providers"]["m365"].setdefault("conversation", {})
                ids = conv.get("last_conversation_ids", {})
                if not isinstance(ids, dict):
                    ids = {}
                    conv["last_conversation_ids"] = ids
                for tone in tones:
                    ids.pop(tone, None)
                conv["tones"] = {
                    str(conversation_id): str(mapped_tone)
                    for mapped_tone, conversation_id in ids.items()
                    if str(mapped_tone) in M365_BROWSER_MODEL_TONES.values()
                    and str(conversation_id).strip()
                }
                _browser_state_write_unlocked(state)
    elif provider == "aistudio":
        ais_mode = str(message.get("model_type") or "").strip().lower()
        if ais_mode == "playground":
            _ais_clear_playground_sessions()
        elif ais_mode == "build":
            _ais_clear_build_sessions()
        else:
            _ais_reset_sessions_for_tests()
    else:
        raise ValueError("unsupported state mutate provider")
    report = _browser_state_report()
    report["mutated"] = {
        "provider": provider,
        "action": action,
        "model_type": str(message.get("model_type") or ""),
    }
    return report


def _sanitize_browser_chat_request(body: dict, messages: list) -> tuple[dict, list]:
    """Remove OpenAI tool-call protocol fields for plain browser chat models."""
    clean_body = dict(body or {})
    for key in (
        "tools",
        "tool_choice",
        "parallel_tool_calls",
        "functions",
        "function_call",
    ):
        clean_body.pop(key, None)

    clean_messages = []
    for message in messages or []:
        if not isinstance(message, dict):
            continue
        role = str(message.get("role", "") or "")
        # Tool result messages have no meaningful plain-chat equivalent.
        if role in {"tool", "function"}:
            continue
        clean = dict(message)
        clean.pop("tool_calls", None)
        clean.pop("function_call", None)
        clean.pop("tool_call_id", None)
        clean.pop("name", None)
        clean_messages.append(clean)
    return clean_body, clean_messages


async def dispatch_browser_chat_model(
    model_name: str,
    body: dict,
    messages: list,
    stream_mode: bool,
):
    if model_name == "LLM:doubao":
        return await _direct_doubao_chat_response(body, messages, stream_mode)
    if model_name == "LLM:qwen":
        return await _direct_qwen_chat_response(body, messages, stream_mode)
    if model_name in DEEPSEEK_BROWSER_MODEL_TYPES:
        return await _direct_deepseek_chat_response(
            model_name, body, messages, stream_mode
        )
    if model_name in M365_BROWSER_MODEL_TONES:
        return await _direct_m365_chat_response(model_name, body, messages, stream_mode)
    raise ValueError(f"No browser provider registered for model: {model_name}")

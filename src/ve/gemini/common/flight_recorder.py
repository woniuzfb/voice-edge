from __future__ import annotations

from typing import (
    Any,
)
from collections import OrderedDict, deque
from pathlib import Path
from datetime import datetime
import hashlib
import json
import os
import re
import shutil
import tempfile
import threading
import time

import ve.gemini.common.models as _m_ve_gemini_common_models
from ve.core.config import (
    VE_GEMINI_LOG_DEBUG,
    _llm_log,
    _ve_env_flag,
)
from ve.core.paths import entry_script_path

_GEMINI_DEBUG_DIR_PATH: Path | None = None

_GEMINI_DEBUG_DIR_LOGGED: bool = False

_GEMINI_DEBUG_LATEST_SYMLINK = Path("/tmp/ve_gemini_debug_latest")

_GEMINI_RECENT_DEBUG_LOCK = threading.Lock()

_GEMINI_RECENT_DEBUG_EVENTS: deque[dict[str, Any]] = deque(maxlen=250)

_GEMINI_RECENT_AIS_FRAMES: deque[dict[str, Any]] = deque(maxlen=250)

_GEMINI_LATEST_SESSIONS_INDEX: OrderedDict[str, dict[str, Any]] = OrderedDict()

_GEMINI_ACTIVE_AIS_SESSION_ID: str = ""


def _gemini_debug_enabled() -> bool:
    """Return True when Gemini session debug logging to local temp files is enabled."""
    if "VE_GEMINI_LOG_DEBUG" in os.environ:
        return _ve_env_flag("VE_GEMINI_LOG_DEBUG")
    return bool(VE_GEMINI_LOG_DEBUG)


def _gemini_peek_debug_dir() -> Path | None:
    """Return the active or latest debug directory without creating any directory or modifying symlinks."""
    with _m_ve_gemini_common_models._GEMINI_DEBUG_DIR_LOCK:
        if _GEMINI_DEBUG_DIR_PATH is not None and _GEMINI_DEBUG_DIR_PATH.is_dir():
            return _GEMINI_DEBUG_DIR_PATH
    try:
        if (
            _GEMINI_DEBUG_LATEST_SYMLINK.is_symlink()
            or _GEMINI_DEBUG_LATEST_SYMLINK.exists()
        ):
            resolved = _GEMINI_DEBUG_LATEST_SYMLINK.resolve()
            if resolved.is_dir():
                return resolved
    except OSError:
        pass
    return None


def _gemini_get_debug_dir() -> Path | None:
    """Return the local temporary directory for Gemini session debug logs, updating `/tmp/ve_gemini_debug_latest`."""
    global _GEMINI_DEBUG_DIR_PATH, _GEMINI_DEBUG_DIR_LOGGED
    if not _gemini_debug_enabled():
        return None
    with _m_ve_gemini_common_models._GEMINI_DEBUG_DIR_LOCK:
        if _GEMINI_DEBUG_DIR_PATH is None or not _GEMINI_DEBUG_DIR_PATH.is_dir():
            ts = datetime.now().strftime("%Y%m%d_%H%M%S")
            _GEMINI_DEBUG_DIR_PATH = Path(
                tempfile.mkdtemp(prefix=f"ve_gemini_debug_{ts}_{os.getpid()}_")
            )
            try:
                src_script = entry_script_path()
                if src_script.is_file():
                    shutil.copy2(src_script, _GEMINI_DEBUG_DIR_PATH / src_script.name)
            except Exception:
                pass
            if os.environ.get("_VE_TESTING_DISABLE_DEBUG_SYMLINK") != "1":
                try:
                    tmp_link = Path(f"/tmp/.ve_gemini_debug_latest_{os.getpid()}")
                    if tmp_link.is_symlink() or tmp_link.exists():
                        tmp_link.unlink()
                    tmp_link.symlink_to(_GEMINI_DEBUG_DIR_PATH)
                    tmp_link.replace(_GEMINI_DEBUG_LATEST_SYMLINK)
                except OSError:
                    pass
            _GEMINI_DEBUG_DIR_LOGGED = False
        if not _GEMINI_DEBUG_DIR_LOGGED:
            _GEMINI_DEBUG_DIR_LOGGED = True
            _llm_log.info(
                "Gemini debug session logs directory: %s (symlink: %s)",
                _GEMINI_DEBUG_DIR_PATH,
                _GEMINI_DEBUG_LATEST_SYMLINK,
            )
        return _GEMINI_DEBUG_DIR_PATH


def _gemini_debug_log_event(
    session_id: str, event_type: str, payload: dict[str, Any]
) -> Path | None:
    """Append a structured JSONL debug record to the session's temporary debug file and in-memory flight recorder."""
    if not _gemini_debug_enabled():
        return None
    dbg_dir = _gemini_get_debug_dir()
    if dbg_dir is None:
        return None
    safe_sid = (
        re.sub(r"[^a-zA-Z0-9._-]+", "_", str(session_id or "default")).strip("_")
        or "default"
    )
    target_file = dbg_dir / f"session_{safe_sid}.jsonl"
    now_ts = round(time.time(), 6)
    now_iso = datetime.now().isoformat()
    record = {
        "ts": now_ts,
        "iso": now_iso,
        "session_id": session_id,
        "event": event_type,
        "data": payload,
    }
    sessions_snapshot: list[dict[str, Any]] | None = None
    with _GEMINI_RECENT_DEBUG_LOCK:
        _GEMINI_RECENT_DEBUG_EVENTS.append(record)
        entry = _GEMINI_LATEST_SESSIONS_INDEX.get(session_id) or {
            "session_id": session_id,
            "session_file": target_file.name,
        }
        entry["session_file"] = target_file.name
        entry["last_event"] = event_type
        entry["updated_at"] = now_ts
        entry["updated_iso"] = now_iso
        if isinstance(payload, dict):
            for k in (
                "model",
                "client_kind",
                "request_kind",
                "session_key",
                "boot_key",
                "dsh_sandbox_mode",
                "transcript_summary",
            ):
                if payload.get(k) is not None:
                    entry[k] = payload[k]
        _GEMINI_LATEST_SESSIONS_INDEX[session_id] = entry
        _GEMINI_LATEST_SESSIONS_INDEX.move_to_end(session_id)
        while len(_GEMINI_LATEST_SESSIONS_INDEX) > 50:
            _GEMINI_LATEST_SESSIONS_INDEX.popitem(last=False)
        if event_type in (
            "dsh_request",
            "process_query_open",
            "ais_build_done",
            "ais_ready",
            "session_uncompacted",
            "title_resolved",
        ):
            sessions_snapshot = list(
                reversed(list(_GEMINI_LATEST_SESSIONS_INDEX.values()))
            )
    try:
        with target_file.open("a", encoding="utf-8") as f:
            f.write(json.dumps(record, ensure_ascii=False, default=str) + "\n")
        if sessions_snapshot is not None:
            idx_file = dbg_dir / "latest_sessions.json"
            idx_file.write_text(
                json.dumps(
                    {"updated_at": now_ts, "sessions": sessions_snapshot},
                    ensure_ascii=False,
                    indent=2,
                    default=str,
                ),
                encoding="utf-8",
            )
        return target_file
    except OSError:
        return None


_TOOL_CALL_EVENT_SEQ_LOCK = threading.Lock()

_TOOL_CALL_EVENT_SEQ = 0

_TOOL_CALL_WAIT_OWNERS: frozenset[str] = frozenset(
    {
        "LOCAL_RELAY_ROUTING",
        "ROBIN_TOOL_DISPATCH_OR_TRANSPORT",
        "DSH_TOOL_EXECUTION",
        "LOCAL_CONTINUATION_RECONCILE",
        "LOCAL_ERT_TRANSPORT_WRITE",
        "ROBIN_AFTER_TOOL_RESULT_OR_TRANSPORT",
        "ROBIN_EXPLICIT_ERROR",
        "CLIENT_ABORT_OR_DISCONNECT",
        "UNKNOWN",
    }
)


def _tool_call_args_digest(args: Any) -> str:
    """Return a 16-hex SHA-256 digest of canonical JSON args without logging raw payloads."""
    if args is None or args == {} or args == "":
        return ""
    try:
        canonical = json.dumps(args, sort_keys=True, ensure_ascii=False, default=str)
        return hashlib.sha256(canonical.encode("utf-8")).hexdigest()[:16]
    except Exception:
        return ""


def _emit_tool_call_event(
    session_id: str,
    *,
    phase: str,
    run: Any = None,
    decoder: Any = None,
    run_id: str = "",
    public_tool_call_id: str = "",
    wire_call_id: str = "",
    command_id: str = "",
    tool_name: str = "",
    source: str = "",
    execution_state: str = "",
    attachment_state: str = "",
    ert_transport_state: str = "",
    pending_ert: int | None = None,
    pending_relay: int | None = None,
    delivered: int | None = None,
    reconciled: int = 0,
    wait_owner: str = "UNKNOWN",
    elapsed_ms: float = 0.0,
    timeout_budget_ms: float = 0.0,
    attempt: int = 0,
    outcome: str = "",
    error_class: str = "",
    args_digest: str = "",
    payload_len: int = 0,
    extra: dict[str, Any] | None = None,
) -> Path | None:
    """Emit a privacy-safe structured `tool_call_event` debug record; swallow all errors."""
    global _TOOL_CALL_EVENT_SEQ
    try:
        if not _gemini_debug_enabled():
            return None
        with _TOOL_CALL_EVENT_SEQ_LOCK:
            _TOOL_CALL_EVENT_SEQ += 1
            seq = _TOOL_CALL_EVENT_SEQ
        eff_run_id = str(
            run_id or (getattr(run, "run_id", "") if run is not None else "")
        )
        eff_exec = str(
            execution_state
            or (getattr(run, "execution_state", "") if run is not None else "")
        )
        eff_attach = str(
            attachment_state
            or (getattr(run, "attachment_state", "") if run is not None else "")
        )
        eff_ert_state = str(
            ert_transport_state
            or (getattr(run, "ert_transport_state", "") if run is not None else "")
        )
        if pending_ert is None:
            pending_ert = (
                len(decoder._ert_pending_tool_calls())
                if decoder is not None and hasattr(decoder, "_ert_pending_tool_calls")
                else 0
            )
        if pending_relay is None:
            pending_relay = (
                len(decoder._relay_pending_tool_calls())
                if decoder is not None and hasattr(decoder, "_relay_pending_tool_calls")
                else 0
            )
        if delivered is None:
            delivered = (
                len(getattr(decoder, "delivered_tool_call_ids", set()) or set())
                if decoder is not None
                else 0
            )
        eff_owner = wait_owner if wait_owner in _TOOL_CALL_WAIT_OWNERS else "UNKNOWN"
        payload: dict[str, Any] = {
            "event_seq": seq,
            "ts": round(time.time(), 6),
            "monotonic_ts": round(time.monotonic(), 6),
            "run_id": eff_run_id,
            "public_tool_call_id": str(public_tool_call_id or ""),
            "wire_call_id": str(wire_call_id or ""),
            "command_id": str(command_id or ""),
            "tool_name": str(tool_name or ""),
            "source": str(source or ""),
            "phase": str(phase or ""),
            "execution_state": eff_exec,
            "attachment_state": eff_attach,
            "ert_transport_state": eff_ert_state,
            "pending_ert": int(pending_ert),
            "pending_relay": int(pending_relay),
            "delivered": int(delivered),
            "reconciled": int(reconciled),
            "wait_owner": eff_owner,
            "elapsed_ms": round(float(elapsed_ms), 2),
            "timeout_budget_ms": round(float(timeout_budget_ms), 2),
            "attempt": int(attempt),
            "outcome": str(outcome or ""),
            "error_class": str(error_class or ""),
            "args_digest": str(args_digest or ""),
            "payload_len": int(payload_len),
        }
        if extra:
            for ek, ev in extra.items():
                if ek not in payload:
                    payload[ek] = ev
        return _gemini_debug_log_event(
            str(session_id or "relay"), "tool_call_event", payload
        )
    except Exception:
        return None


def _gemini_log_ais_bridge_frame(
    direction: str, payload: dict[str, Any], *, session_id: str = ""
) -> None:
    """Record a `:5003/ws` AI Studio extension bridge frame to `ais_extension_bridge.jsonl`, session log, and flight recorder."""
    if not _gemini_debug_enabled():
        return
    eff_sid = str(session_id or _GEMINI_ACTIVE_AIS_SESSION_ID or "").strip()
    mtype = str(payload.get("type") or "")
    rid = str(payload.get("id") or "")
    summary: dict[str, Any] = {
        "direction": direction,
        "type": mtype,
        "id": rid,
    }
    if eff_sid:
        summary["session_id"] = eff_sid
    if mtype in ("AIS_CALL", "AIS_STREAM"):
        url = str(payload.get("url") or "")
        summary["rpc"] = url.rsplit("/", 1)[-1] if url else ""
        summary["model"] = str(payload.get("model") or "")
    elif mtype == "AIS_CHUNK":
        data_s = str(payload.get("data") or "")
        summary["seq"] = payload.get("seq")
        summary["chars"] = len(data_s)
        summary["preview"] = data_s[:200]
    elif mtype in ("AIS_HEAD", "AIS_END", "AIS_ERROR"):
        summary["status"] = payload.get("status") or payload.get("httpStatus")
        if payload.get("message"):
            summary["message"] = str(payload.get("message"))[:300]
    elif mtype == "AIS_READY":
        summary["service"] = payload.get("service")
        summary["tabUrl"] = payload.get("tabUrl")
    rec = {
        "ts": round(time.time(), 6),
        "iso": datetime.now().isoformat(),
        **summary,
    }
    with _GEMINI_RECENT_DEBUG_LOCK:
        _GEMINI_RECENT_AIS_FRAMES.append(rec)
    dbg_dir = _gemini_get_debug_dir()
    if dbg_dir is None:
        return
    bridge_file = dbg_dir / "ais_extension_bridge.jsonl"
    try:
        with bridge_file.open("a", encoding="utf-8") as f:
            f.write(json.dumps(rec, ensure_ascii=False, default=str) + "\n")
        if eff_sid:
            safe_sid = re.sub(r"[^a-zA-Z0-9._-]+", "_", eff_sid).strip("_") or "default"
            sess_file = dbg_dir / f"session_{safe_sid}.jsonl"
            sess_rec = {
                "ts": rec["ts"],
                "iso": rec["iso"],
                "session_id": eff_sid,
                "event": "ais_bridge_frame",
                "data": summary,
            }
            with sess_file.open("a", encoding="utf-8") as sf:
                sf.write(json.dumps(sess_rec, ensure_ascii=False, default=str) + "\n")
    except OSError:
        pass


def _redact_debug_event_for_api(
    entry: dict[str, Any], *, include_sensitive: bool = False
) -> dict[str, Any]:
    """Redact `query_text` in `/v1/internal/debug/recent` responses unless explicitly requested."""
    if include_sensitive:
        return dict(entry)
    out = dict(entry)
    q_txt = out.get("query_text")
    if isinstance(q_txt, str) and q_txt:
        out["query_text"] = f"<redacted len={len(q_txt)}>"
    data_obj = out.get("data")
    if isinstance(data_obj, dict):
        data_copy = dict(data_obj)
        dq_txt = data_copy.get("query_text")
        if isinstance(dq_txt, str) and dq_txt:
            data_copy["query_text"] = f"<redacted len={len(dq_txt)}>"
        out["data"] = data_copy
    return out


def _redact_ais_frame_for_api(
    frame: dict[str, Any], *, include_sensitive: bool = False
) -> dict[str, Any]:
    """Redact `preview` in `recent_ais_bridge_frames` unless explicitly requested."""
    if include_sensitive:
        return dict(frame)
    out = dict(frame)
    prev = out.get("preview")
    if isinstance(prev, str) and prev:
        out["preview"] = f"<redacted len={len(prev)}>"
    return out

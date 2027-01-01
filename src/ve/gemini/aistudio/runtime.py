from __future__ import annotations
from ve.core.ports import register_port_hook as _ve_register_port_hook
from ve.core.ports import require_port_hook
from ve.gemini.aistudio.common import _AisSessionState
from ve.gemini.aistudio.common import _AIS_SESSIONS_LOCK
from ve.gemini.aistudio.common import _AIS_SESSIONS_BY_KEY
from ve.gemini.aistudio.build_store import _AIS_BUILD_WORKSPACE_TOOLS
from ve.gemini.aistudio.build_store import _AIS_BUILD_CALL_QUESTION

from typing import (
    Any,
    AsyncGenerator,
    Iterable,
    Sequence,
    cast,
)
from pathlib import Path
import asyncio
import hashlib
import inspect
import json
import queue
import re
import threading
import time
import uuid

import ve.gemini.aistudio.build_store as _m_ve_gemini_aistudio_build_store
import ve.gemini.aistudio.common as _m_ve_gemini_aistudio_common
import ve.gemini.common.flight_recorder as _m_ve_gemini_common_flight_recorder
import ve.gemini.common.models as _m_ve_gemini_common_models
import ve.gemini.common.store as _m_ve_gemini_common_store
from ve.core.config import (
    GEMINI_TITLE_RECENT_WINDOW_SECONDS,
    GEMINI_TITLE_SESSION_WAIT_SECONDS,
    GEMINI_TITLE_WAIT_SECONDS,
    _llm_log,
    _ve_env_flag,
)


class AisBrowserRuntime:
    """Multiplexes AI Studio Playground RPCs over the shared `:5003/ws` extension bridge."""

    def __init__(self):
        self._lock = threading.RLock()
        self._ext_ws: Any = None
        self._loop: asyncio.AbstractEventLoop | None = None
        self._pending: dict[str, queue.Queue] = {}
        self._timezone: str = "UTC"
        self._ready_info: dict[str, Any] = {}
        self._auth_key: str = ""
        self._drive_status: str = "unknown"
        self._drive_error: str = ""
        self._drive_checked_at: float = 0.0
        self._models_synced_for_auth: str = ""
        self._models_sync_inflight: bool = False
        self._last_logged_ready_sig: tuple[Any, ...] | None = None
        self._custom_rpc_handler: Any = None

    @property
    def timezone(self) -> str:
        with self._lock:
            return self._timezone or "UTC"

    @property
    def auth_key(self) -> str:
        with self._lock:
            return self._auth_key

    @property
    def drive_status(self) -> str:
        with self._lock:
            return self._drive_status

    @property
    def drive_error(self) -> str:
        with self._lock:
            return self._drive_error

    def record_drive_status(self, status: str, error: str = "") -> None:
        norm = str(status or "").strip().lower()
        if norm not in ("authorized", "unauthorized", "unknown"):
            return
        with self._lock:
            self._drive_status = norm
            self._drive_error = str(error or "").strip() if norm != "authorized" else ""
            self._drive_checked_at = time.time()

    def status_summary(self) -> dict[str, Any]:
        with self._lock:
            ws_ok = bool(
                self._ext_ws is not None and not getattr(self._ext_ws, "closed", True)
            )
            ready = dict(self._ready_info)
            tz = self._timezone or "UTC"
            d_status = self._drive_status
            d_err = self._drive_error
            d_at = self._drive_checked_at
        raw_auth = ready.get("auth")
        auth_obj: dict[str, Any] = raw_auth if isinstance(raw_auth, dict) else {}
        tab_url = str(ready.get("tabUrl") or "").strip()
        m_u = re.search(r"/u/(\d+)/", tab_url)
        auth_user = str(
            (m_u.group(1) if m_u else "") or auth_obj.get("authUser") or "0"
        ).strip()
        with _m_ve_gemini_aistudio_common._AIS_DYNAMIC_MODELS_LOCK:
            dyn_count = len(_m_ve_gemini_aistudio_common._AIS_DYNAMIC_MODELS)
        latest_pid = ""
        latest_title = ""
        unique_sessions: dict[str, _AisSessionState] = {}
        with _AIS_SESSIONS_LOCK:
            for s in _AIS_SESSIONS_BY_KEY.values():
                unique_sessions[s.session_id] = s
        if unique_sessions:
            newest = max(unique_sessions.values(), key=lambda x: x.updated_at)
            latest_pid = newest.prompt_id
            latest_title = newest.title
        build_summary = _m_ve_gemini_aistudio_build_store._ais_build_status_summary()
        return {
            "bridge_connected": ws_ok,
            "service": str(ready.get("service") or "pending"),
            "timezone": tz,
            "tab_url": tab_url,
            "auth_ok": bool(auth_obj.get("ok")),
            "auth_user": auth_user,
            "tier": str(auth_obj.get("tier") or ""),
            "drive_status": d_status,
            "drive_error": d_err,
            "drive_checked_at": d_at,
            "dynamic_models_count": dyn_count,
            "session_count": len(unique_sessions),
            "last_prompt_id": latest_pid,
            "last_title": latest_title,
            **build_summary,
        }

    def attach_ws(self, ws: Any, loop: asyncio.AbstractEventLoop | None) -> None:
        with self._lock:
            self._ext_ws = ws
            self._loop = loop
            self._last_logged_ready_sig = None

    def detach_ws(self, ws: Any) -> None:
        with self._lock:
            if self._ext_ws is ws:
                self._ext_ws = None
                self._last_logged_ready_sig = None
            pending_queues = list(self._pending.values())
        for q in pending_queues:
            try:
                q.put_nowait(
                    {
                        "type": "AIS_ERROR",
                        "code": "bridge_disconnected",
                        "message": "Browser extension disconnected from :5003/ws",
                        "httpStatus": 503,
                    }
                )
            except queue.Full:
                pass

    async def sync_models_catalog(self) -> int:
        """Fetch `MakerSuiteService/ListModels` and populate `_AIS_DYNAMIC_MODELS`."""
        with self._lock:
            if self._models_sync_inflight:
                return 0
            self._models_sync_inflight = True
            target_auth = self._auth_key
        try:
            raw_models = await self.call_rpc(
                url=_m_ve_gemini_aistudio_common.AISTUDIO_LIST_MODELS_URL,
                body_wire=[],
                proof_field=0,
                timeout_sec=15.0,
            )
            count = _m_ve_gemini_aistudio_common._ais_update_dynamic_models(raw_models)
            if count > 0:
                with self._lock:
                    self._models_synced_for_auth = target_auth or "default"
                _m_ve_gemini_common_flight_recorder._gemini_debug_log_event(
                    "aistudio_bridge",
                    "ais_models_synced",
                    {"count": count, "auth_key": target_auth or "default"},
                )
            return count
        except Exception as exc:
            _m_ve_gemini_common_flight_recorder._gemini_debug_log_event(
                "aistudio_bridge",
                "ais_models_sync_error",
                {"error": str(exc)},
            )
            return 0
        finally:
            with self._lock:
                self._models_sync_inflight = False

    def on_ext_message(self, msg: dict[str, Any]) -> None:
        _m_ve_gemini_common_flight_recorder._gemini_log_ais_bridge_frame("ext->ve", msg)
        mtype = str(msg.get("type") or "")
        rid = str(msg.get("id") or "")
        if mtype == "AIS_READY":
            tz = str(msg.get("timezone") or "").strip()
            raw_auth = msg.get("auth")
            auth_obj: dict[str, Any] = raw_auth if isinstance(raw_auth, dict) else {}
            raw_drive = msg.get("drive")
            drive_obj: dict[str, Any] = raw_drive if isinstance(raw_drive, dict) else {}
            tab_url = str(msg.get("tabUrl") or "").strip()
            m_u = re.search(r"/u/(\d+)/", tab_url)
            url_u = m_u.group(1) if m_u else ""
            auth_user = str(url_u or auth_obj.get("authUser") or "0").strip()
            sapisid_tag = str(auth_obj.get("sapisidHash") or "").strip()
            computed_auth_key = (
                f"u:{auth_user}:{sapisid_tag}" if (auth_user or sapisid_tag) else ""
            )
            drive_st = str(drive_obj.get("status") or "").strip().lower()
            drive_err = str(drive_obj.get("error") or "").strip()
            should_sync_models = False
            bridge_loop: asyncio.AbstractEventLoop | None = None
            with self._lock:
                if tz:
                    self._timezone = tz
                self._ready_info = dict(msg)
                auth_switched = bool(
                    computed_auth_key
                    and self._auth_key
                    and computed_auth_key != self._auth_key
                )
                if computed_auth_key:
                    self._auth_key = computed_auth_key
                if drive_st in ("authorized", "unauthorized"):
                    self._drive_status = drive_st
                    self._drive_error = drive_err if drive_st != "authorized" else ""
                    self._drive_checked_at = time.time()
                elif auth_switched:
                    self._drive_status = "unknown"
                    self._drive_error = ""
                if (
                    self._custom_rpc_handler is None
                    and bool(auth_obj.get("ok"))
                    and bool(auth_obj.get("hasApiKey"))
                    and not self._models_sync_inflight
                    and self._models_synced_for_auth != (self._auth_key or "default")
                ):
                    should_sync_models = True
                    bridge_loop = self._loop
            if should_sync_models and bridge_loop is not None:
                try:
                    asyncio.run_coroutine_threadsafe(
                        self.sync_models_catalog(), bridge_loop
                    )
                except Exception:
                    pass
            # Suppress logging transient document_start `event="init"` when Drive OAuth status
            # is still "unknown" and the page's startup RPCs are about to settle it within ~200ms.
            ev_name = str(msg.get("event") or "").strip().lower()
            is_transient_init = bool(
                ev_name == "init"
                and self.drive_status == "unknown"
                and bool(auth_obj.get("ok"))
            )
            ready_sig = (
                str(msg.get("service") or "pending"),
                self.drive_status,
                tz or "UTC",
                tab_url,
            )
            with self._lock:
                should_log_ready = (
                    not is_transient_init and ready_sig != self._last_logged_ready_sig
                )
                if should_log_ready:
                    self._last_logged_ready_sig = ready_sig
            if should_log_ready:
                _llm_log.info(
                    "AI Studio page hook ready (service=%s drive=%s tz=%s url=%s)",
                    msg.get("service"),
                    self.drive_status,
                    tz or "UTC",
                    tab_url,
                )
                _m_ve_gemini_common_flight_recorder._gemini_debug_log_event(
                    "aistudio_bridge",
                    "ais_ready",
                    {
                        "service": msg.get("service"),
                        "drive": drive_obj or {"status": self.drive_status},
                        "timezone": tz or "UTC",
                        "tab_url": tab_url,
                        "auth": auth_obj,
                        "event": msg.get("event") or "",
                    },
                )
            if not rid:
                return
        with self._lock:
            q = self._pending.get(rid)
        if q is not None:
            try:
                q.put_nowait(msg)
            except queue.Full:
                _llm_log.warning("AIS relay queue full for id=%s", rid)

    async def _send_on_bridge_loop(self, payload: dict[str, Any]) -> None:
        _m_ve_gemini_common_flight_recorder._gemini_log_ais_bridge_frame(
            "ve->ext", payload
        )
        require_port_hook("m365_browser_runtime")()._ensure_loop()
        with self._lock:
            ws = self._ext_ws
            bridge_loop = (
                self._loop or require_port_hook("m365_browser_runtime")()._loop
            )
        if ws is None or getattr(ws, "closed", True) or bridge_loop is None:
            raise RuntimeError(
                "AI Studio browser extension is not connected to ws://127.0.0.1:5003/ws"
            )
        raw_str = json.dumps(payload, ensure_ascii=False)
        fut = asyncio.run_coroutine_threadsafe(ws.send_str(raw_str), bridge_loop)
        await asyncio.wrap_future(fut)

    def send_abort_fire_and_forget(
        self, rid: str, reason: str = "client-abort"
    ) -> None:
        if not rid:
            return
        abort_payload = {"type": "AIS_ABORT", "id": rid, "reason": reason}
        _m_ve_gemini_common_flight_recorder._gemini_log_ais_bridge_frame(
            "ve->ext", abort_payload
        )
        with self._lock:
            ws = self._ext_ws
            bridge_loop = self._loop
        if ws is None or getattr(ws, "closed", True) or bridge_loop is None:
            return
        raw_str = json.dumps(abort_payload, ensure_ascii=False)
        try:
            asyncio.run_coroutine_threadsafe(ws.send_str(raw_str), bridge_loop)
        except Exception:
            pass

    async def upload_attachment(
        self,
        *,
        data_b64: str,
        mime_type: str,
        file_name: str = "attachment",
        timeout_sec: float = 60.0,
    ) -> str:
        """Upload a binary attachment via the AI Studio `/_/upload` resumable protocol (`AIS_UPLOAD`)."""
        handler = self._custom_rpc_handler
        if callable(handler):
            res = handler(
                "AIS_UPLOAD",
                data_b64=data_b64,
                mime_type=mime_type,
                file_name=file_name,
            )
            if inspect.isawaitable(res):
                res = await res
            return str(res or "").strip()

        rid = "ais-up-" + uuid.uuid4().hex
        q: queue.Queue = queue.Queue(maxsize=256)
        with self._lock:
            self._pending[rid] = q
        completed_cleanly = False
        chunks: list[str] = []
        upload_path = ""
        http_status = 200
        try:
            await self._send_on_bridge_loop(
                {
                    "type": "AIS_UPLOAD",
                    "id": rid,
                    "dataBase64": data_b64,
                    "mimeType": mime_type,
                    "fileName": file_name,
                }
            )
            loop = asyncio.get_running_loop()
            deadline = time.monotonic() + timeout_sec
            while True:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise TimeoutError("AI Studio /_/upload timed out")
                wait_sec = min(0.4, max(0.05, remaining))
                try:
                    msg = await loop.run_in_executor(
                        None, lambda w=wait_sec: q.get(True, w)
                    )
                except queue.Empty:
                    continue
                mtype = str(msg.get("type") or "")
                if mtype == "AIS_HEAD":
                    http_status = int(msg.get("status") or 200)
                elif mtype == "AIS_CHUNK":
                    chunks.append(str(msg.get("data") or ""))
                elif mtype in ("AIS_END", "AIS_UPLOAD_DONE"):
                    completed_cleanly = True
                    if msg.get("uploadPath"):
                        upload_path = str(msg.get("uploadPath") or "").strip()
                    break
                elif mtype == "AIS_ERROR":
                    completed_cleanly = True
                    raise RuntimeError(
                        str(msg.get("message") or "AI Studio /_/upload failed")
                    )
            if http_status >= 400:
                raise RuntimeError(
                    f"AI Studio /_/upload HTTP {http_status}: {''.join(chunks)[:240]}"
                )
            final_path = upload_path or "".join(chunks).strip()
            if not final_path:
                raise RuntimeError("AI Studio /_/upload returned empty upload path")
            return final_path
        finally:
            with self._lock:
                self._pending.pop(rid, None)
            if not completed_cleanly:
                self.send_abort_fire_and_forget(rid, "upload-closed")

    async def call_rpc(
        self,
        *,
        url: str,
        body_wire: list[Any],
        digest: str = "",
        page_prompt: str = "",
        proof_field: int = 0,
        timeout_sec: float = 25.0,
    ) -> Any:
        """Execute a unary MakerSuite RPC (`GenerateTitle`, `CreatePrompt`, `UpdatePrompt`, `ListPrompts`, `ListModels`)."""
        is_drive_rpc = url in (
            _m_ve_gemini_aistudio_common.AISTUDIO_CREATE_PROMPT_URL,
            _m_ve_gemini_aistudio_common.AISTUDIO_UPDATE_PROMPT_URL,
            _m_ve_gemini_aistudio_common.AISTUDIO_LIST_PROMPTS_URL,
        )
        handler = self._custom_rpc_handler
        if callable(handler):
            try:
                res = handler(
                    "AIS_CALL",
                    url=url,
                    body_wire=body_wire,
                    digest=digest,
                    page_prompt=page_prompt,
                    proof_field=proof_field,
                )
                if inspect.isawaitable(res):
                    res = await res
                if is_drive_rpc:
                    self.record_drive_status("authorized")
                return res
            except Exception as exc:
                err_s = str(exc)
                if is_drive_rpc and (
                    "unauthorized_client" in err_s
                    or "HTTP 401" in err_s
                    or "HTTP 403" in err_s
                ):
                    self.record_drive_status("unauthorized", err_s[:200])
                raise

        rid = "ais-" + uuid.uuid4().hex
        q: queue.Queue = queue.Queue(maxsize=1024)
        with self._lock:
            self._pending[rid] = q
        completed_cleanly = False
        chunks: list[str] = []
        http_status = 200
        try:
            await self._send_on_bridge_loop(
                {
                    "type": "AIS_CALL",
                    "id": rid,
                    "url": url,
                    "method": "POST",
                    "body": json.dumps(
                        body_wire, ensure_ascii=False, separators=(",", ":")
                    ),
                    "digest": digest,
                    "pagePrompt": page_prompt,
                    "proofField": proof_field,
                    "companionCountTokens": False,
                }
            )
            loop = asyncio.get_running_loop()
            deadline = time.monotonic() + timeout_sec
            while True:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise TimeoutError(f"AI Studio unary RPC timed out: {url}")
                wait_sec = min(0.4, max(0.05, remaining))
                try:
                    msg = await loop.run_in_executor(
                        None, lambda w=wait_sec: q.get(True, w)
                    )
                except queue.Empty:
                    continue
                mtype = str(msg.get("type") or "")
                if mtype == "AIS_HEAD":
                    http_status = int(msg.get("status") or 200)
                elif mtype == "AIS_CHUNK":
                    chunks.append(str(msg.get("data") or ""))
                elif mtype == "AIS_END":
                    completed_cleanly = True
                    break
                elif mtype == "AIS_ERROR":
                    completed_cleanly = True
                    raise RuntimeError(
                        str(msg.get("message") or f"AI Studio RPC error ({url})")
                    )
            if http_status >= 400:
                body_preview = "".join(chunks)[:240]
                if is_drive_rpc and (
                    "unauthorized_client" in body_preview or http_status in (401, 403)
                ):
                    self.record_drive_status("unauthorized", body_preview)
                raise RuntimeError(
                    f"AI Studio unary RPC HTTP {http_status}: {body_preview}"
                )
            if is_drive_rpc:
                self.record_drive_status("authorized")
            raw_txt = "".join(chunks).strip()
            if not raw_txt:
                return None
            return json.loads(
                _m_ve_gemini_aistudio_common._ais_sparse_json_normalize(raw_txt)
            )
        finally:
            with self._lock:
                self._pending.pop(rid, None)
            if not completed_cleanly:
                self.send_abort_fire_and_forget(rid, "call-closed")

    async def stream_rpc(
        self,
        *,
        url: str,
        body_wire: list[Any],
        digest: str,
        page_prompt: str,
        model: str,
        proof_field: int = 5,
        companion_count_tokens: bool = True,
        first_event_timeout: float | None = None,
        idle_timeout: float | None = None,
        request: Any = None,
        session_id: str = "default",
    ) -> AsyncGenerator[dict[str, Any], None]:
        eff_first_timeout = (
            first_event_timeout
            if first_event_timeout is not None
            else _m_ve_gemini_aistudio_common.AISTUDIO_FIRST_BYTE_TIMEOUT
        )
        eff_idle_timeout = (
            idle_timeout
            if idle_timeout is not None
            else _m_ve_gemini_aistudio_common.AISTUDIO_STREAM_IDLE_TIMEOUT
        )
        handler = self._custom_rpc_handler
        if callable(handler):
            res = handler(
                "AIS_STREAM",
                url=url,
                body_wire=body_wire,
                digest=digest,
                page_prompt=page_prompt,
                model=model,
                proof_field=proof_field,
                companion_count_tokens=companion_count_tokens,
            )
            if inspect.isawaitable(res):
                res = await res
            for item in cast(Iterable[dict[str, Any]], res or []):
                yield item
            return

        rid = "ais-" + uuid.uuid4().hex
        q: queue.Queue = queue.Queue(maxsize=4096)
        with self._lock:
            self._pending[rid] = q
        completed_cleanly = False
        abort_reason = "stream-closed"
        try:
            await self._send_on_bridge_loop(
                {
                    "type": "AIS_STREAM",
                    "id": rid,
                    "url": url,
                    "method": "POST",
                    "body": json.dumps(
                        body_wire, ensure_ascii=False, separators=(",", ":")
                    ),
                    "digest": digest,
                    "pagePrompt": page_prompt,
                    "proofField": proof_field,
                    "model": f"models/{model}"
                    if not model.startswith("models/")
                    else model,
                    "companionCountTokens": companion_count_tokens,
                }
            )
            loop = asyncio.get_running_loop()
            got_any = False
            deadline = time.monotonic() + eff_first_timeout
            while True:
                if request is not None and hasattr(request, "is_disconnected"):
                    try:
                        if await request.is_disconnected():
                            abort_reason = "client-disconnect"
                            _m_ve_gemini_common_flight_recorder._gemini_debug_log_event(
                                session_id,
                                "ais_abort",
                                {"id": rid, "reason": abort_reason},
                            )
                            break
                    except Exception:
                        pass
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    abort_reason = "timeout"
                    raise TimeoutError(
                        "AI Studio timed out waiting for "
                        + (
                            "first response byte"
                            if not got_any
                            else "next stream chunk"
                        )
                    )
                wait_sec = min(0.5, max(0.05, remaining))
                try:
                    msg = await loop.run_in_executor(
                        None, lambda w=wait_sec: q.get(True, w)
                    )
                except queue.Empty:
                    continue
                got_any = True
                deadline = time.monotonic() + eff_idle_timeout
                mtype = str(msg.get("type") or "")
                if mtype == "AIS_HEAD":
                    yield msg
                elif mtype == "AIS_CHUNK":
                    yield msg
                elif mtype == "AIS_END":
                    completed_cleanly = True
                    yield msg
                    break
                elif mtype == "AIS_ERROR":
                    completed_cleanly = True
                    yield msg
                    break
        finally:
            with self._lock:
                self._pending.pop(rid, None)
            if not completed_cleanly:
                self.send_abort_fire_and_forget(rid, abort_reason)


AIS_BROWSER_RUNTIME = AisBrowserRuntime()


def _ais_persist_session_state(sess: _AisSessionState) -> None:
    """Persist AI Studio session mapping (`boot_key`/`full_key` -> `prompt_id`/`title`, including per-account `prompt_ids_by_auth`) to SQLite across restarts."""
    if not sess.boot_key and not sess.full_key:
        return
    base_key = sess.full_key or sess.boot_key or sess.session_id
    try:
        if sess.auth_key and sess.prompt_id:
            sess.prompt_ids_by_auth[sess.auth_key] = sess.prompt_id
        _m_ve_gemini_common_store.get_dsh_store().upsert_session(
            session_key=base_key,
            client_session_id=sess.session_id,
            principal_id=sess.auth_key or "aistudio",
            boot_key=sess.boot_key,
            full_key=sess.full_key,
            conversation_id=sess.prompt_id,
            title=sess.title,
        )
        for a_key, p_id in list(sess.prompt_ids_by_auth.items()):
            if a_key and p_id:
                _m_ve_gemini_common_store.get_dsh_store().upsert_session(
                    session_key=f"{base_key}::auth::{a_key}",
                    client_session_id=sess.session_id,
                    principal_id=a_key,
                    boot_key=sess.boot_key,
                    full_key=sess.full_key,
                    conversation_id=p_id,
                    title=sess.title,
                )
    except Exception:
        pass


def _ais_lookup_persisted_prompt_id_for_auth(
    sess: _AisSessionState, auth_key: str
) -> str:
    """Look up a previously persisted `prompt_id` for `(sess, auth_key)` in memory or SQLite."""
    if not auth_key:
        return ""
    cached = sess.prompt_ids_by_auth.get(auth_key, "")
    if cached:
        return cached
    base_key = sess.full_key or sess.boot_key or sess.session_id
    try:
        row = _m_ve_gemini_common_store.get_dsh_store().find_session(
            full_key=sess.full_key,
            boot_key=sess.boot_key,
            session_key=f"{base_key}::auth::{auth_key}" if base_key else "",
            principal_id=auth_key,
        )
        if row is not None:
            pid = str(row.get("conversation_id") or "").strip()
            if pid.startswith("prompts/"):
                sess.prompt_ids_by_auth[auth_key] = pid
                return pid
    except Exception:
        pass
    return ""


def _ais_clear_playground_sessions() -> None:
    """Clear stored Playground (`P`) sessions without touching Build (`B2`) sessions."""
    with _AIS_SESSIONS_LOCK:
        _AIS_SESSIONS_BY_KEY.clear()
    with _m_ve_gemini_common_store._GeminiDshStore._TOOL_HOP_RAM_LOCK:
        _m_ve_gemini_common_models._AIS_TOOL_HOP_USER_COUNTS.clear()
    default_live_db = (
        Path("~/.voice-edge/gemini_dsh_state.sqlite3").expanduser().resolve()
    )
    try:
        if (
            _m_ve_gemini_common_store.get_dsh_store().db_path.resolve()
            == default_live_db
            and not _ve_env_flag("VE_ALLOW_STATE_DB_RESET")
        ):
            return
        with _m_ve_gemini_common_store.get_dsh_store()._lock:
            conn = _m_ve_gemini_common_store.get_dsh_store()._ensure_conn()
            conn.execute(
                "DELETE FROM sessions WHERE conversation_id LIKE 'prompts/%' OR principal_id = 'aistudio' OR principal_id LIKE 'u:%'"
            )
            conn.commit()
    except Exception:
        pass


def _ais_reset_sessions_for_tests() -> None:
    _ais_clear_playground_sessions()
    _m_ve_gemini_aistudio_build_store._ais_clear_build_sessions()
    AIS_BROWSER_RUNTIME.record_drive_status("unknown")


def _ais_resolve_or_create_session(
    messages: Sequence[Any], body: dict[str, Any] | None = None
) -> tuple[_AisSessionState, str, str, str]:
    """Resolve or create dual-key (`boot_key` + `full_key`) AI Studio session state."""
    client_sid, boot_key, full_key = _m_ve_gemini_common_store._dsh_conversation_keys(
        "aistudio", messages, body=body
    )
    first_u, _ = _m_ve_gemini_common_store._dsh_extract_first_turn_identity(messages)
    msg_boot_key = (
        _m_ve_gemini_common_store._dsh_boot_key("aistudio", first_u)
        if first_u and first_u != "empty_user_message"
        else ""
    )
    has_prior = _m_ve_gemini_common_store._dsh_has_prior_turn(messages)
    stable_sid = boot_key or client_sid
    with _AIS_SESSIONS_LOCK:
        if has_prior:
            for k in (full_key, boot_key, msg_boot_key, client_sid):
                if k and k in _AIS_SESSIONS_BY_KEY:
                    existing = _AIS_SESSIONS_BY_KEY[k]
                    if full_key and not existing.full_key:
                        existing.full_key = full_key
                        _AIS_SESSIONS_BY_KEY[full_key] = existing
                        _ais_persist_session_state(existing)
                    if msg_boot_key and msg_boot_key not in _AIS_SESSIONS_BY_KEY:
                        _AIS_SESSIONS_BY_KEY[msg_boot_key] = existing
                    if first_u and not existing.first_user_text:
                        existing.first_user_text = first_u
                    return existing, existing.session_id, boot_key, full_key

            # Recover persisted Playground History session across process restarts
            row = _m_ve_gemini_common_store.get_dsh_store().find_session(
                full_key=full_key,
                boot_key=boot_key,
                session_key=full_key or boot_key,
            )
            if row is not None and (
                str(row.get("conversation_id") or "").startswith("prompts/")
                or str(row.get("title") or "").strip()
            ):
                restored_sid = str(
                    row.get("client_session_id") or boot_key or client_sid
                )
                restored_pid = str(row.get("conversation_id") or "").strip()
                restored_title = str(row.get("title") or "").strip()
                raw_princ = str(row.get("principal_id") or "").strip()
                restored_auth = "" if raw_princ == "aistudio" else raw_princ
                p_ev = asyncio.Event()
                t_ev = asyncio.Event()
                if restored_pid:
                    p_ev.set()
                if restored_title:
                    t_ev.set()
                init_pids = (
                    {restored_auth: restored_pid}
                    if restored_auth and restored_pid
                    else {}
                )
                restored = _AisSessionState(
                    session_id=restored_sid,
                    boot_key=boot_key or str(row.get("boot_key") or ""),
                    full_key=full_key or str(row.get("full_key") or ""),
                    updated_at=time.monotonic(),
                    prompt_id=restored_pid,
                    title=restored_title,
                    auth_key=restored_auth,
                    first_user_text=first_u,
                    prompt_ids_by_auth=init_pids,
                    prompt_ready_event=p_ev,
                    title_ready_event=t_ev,
                )
                if restored.boot_key:
                    _AIS_SESSIONS_BY_KEY[restored.boot_key] = restored
                if msg_boot_key:
                    _AIS_SESSIONS_BY_KEY[msg_boot_key] = restored
                if restored.session_id:
                    _AIS_SESSIONS_BY_KEY[restored.session_id] = restored
                if restored.full_key:
                    _AIS_SESSIONS_BY_KEY[restored.full_key] = restored
                if full_key and str(row.get("full_key") or "") != full_key:
                    _ais_persist_session_state(restored)
                return restored, restored.session_id, boot_key, full_key

        sess = _AisSessionState(
            session_id=stable_sid,
            boot_key=boot_key,
            full_key=full_key if has_prior else "",
            updated_at=time.monotonic(),
            first_user_text=first_u,
            prompt_ready_event=asyncio.Event(),
            title_ready_event=asyncio.Event(),
        )
        if boot_key:
            _AIS_SESSIONS_BY_KEY[boot_key] = sess
        if msg_boot_key:
            _AIS_SESSIONS_BY_KEY[msg_boot_key] = sess
        if client_sid:
            _AIS_SESSIONS_BY_KEY[client_sid] = sess
        if has_prior and full_key:
            _AIS_SESSIONS_BY_KEY[full_key] = sess
        return sess, sess.session_id, boot_key, full_key


def _ais_find_session_by_boot_key(
    boot_key: str, *, min_updated_at: float = 0.0
) -> _AisSessionState | None:
    if not boot_key:
        return None
    with _AIS_SESSIONS_LOCK:
        cand = _AIS_SESSIONS_BY_KEY.get(boot_key)
        if cand is not None and cand.updated_at >= min_updated_at:
            return cand
        best: _AisSessionState | None = None
        for s in _AIS_SESSIONS_BY_KEY.values():
            if s.boot_key == boot_key and s.updated_at >= min_updated_at:
                if best is None or s.updated_at > best.updated_at:
                    best = s
        return best


def _ais_build_prompt_run_settings(
    spec: _m_ve_gemini_common_models.GeminiModelSpec,
    model_info: _m_ve_gemini_aistudio_common._AisModelInfo,
    effective_thinking_level: str | int | None = None,
) -> list[Any]:
    """Encode the 48-slot model run settings array (`prompt[3]`) for `CreatePrompt` / `UpdatePrompt`."""
    arr: list[Any] = [None] * 48
    arr[0] = 1
    arr[2] = f"models/{model_info.model_id}"
    arr[4] = model_info.top_p
    arr[5] = model_info.top_k
    arr[6] = (
        32768 if model_info.supports_output_continuation else model_info.output_limit
    )
    arr[7] = _m_ve_gemini_aistudio_common._AIS_DEFAULT_SAFETY_SETTINGS
    arr[9] = 0
    arr[14] = 0
    arr[17] = 0
    arr[24] = -1
    if (
        isinstance(effective_thinking_level, int)
        and not isinstance(effective_thinking_level, bool)
        and effective_thinking_level > 0
    ):
        lvl = effective_thinking_level
    elif isinstance(effective_thinking_level, str) and effective_thinking_level:
        lvl = (
            _m_ve_gemini_aistudio_common._AIS_THINKING_LEVEL_CODES.get(
                effective_thinking_level.strip().upper(), 0
            )
            or _m_ve_gemini_aistudio_common._AIS_THINKING_LEVEL_CODES.get(
                spec.thinking_level or "", 0
            )
            or model_info.default_thinking_level
            or 3
        )
    else:
        lvl = (
            _m_ve_gemini_aistudio_common._AIS_THINKING_LEVEL_CODES.get(
                spec.thinking_level or "", 0
            )
            or model_info.default_thinking_level
            or 3
        )
    arr[28] = _m_ve_gemini_aistudio_common._ais_closest_supported_thinking_level(
        lvl, model_info.supported_thinking_levels
    )
    arr[30] = 0
    arr[31] = 0
    arr[32] = 0
    arr[33] = 0
    arr[34] = 0
    arr[41] = 0
    arr[42] = 0
    arr[47] = 0
    return arr


def _ais_build_prompt_turn_chunk(
    text: str,
    role: str,
    *,
    is_thought: bool = False,
    is_final_model: bool = False,
    token_count: int = 1,
) -> list[Any]:
    """Encode a 33-slot turn entry inside `prompt[13][0]` for `CreatePrompt` / `UpdatePrompt`."""
    chunk: list[Any] = [None] * 33
    chunk[0] = str(text or "")
    chunk[8] = role
    if is_final_model:
        chunk[16] = 1
    chunk[18] = max(1, int(token_count))
    if is_thought:
        chunk[19] = 1
    if role == "model":
        chunk[29] = [[None, str(text or "")]]
    now_ns = time.time_ns()
    chunk[32] = [now_ns // 1_000_000_000, int(now_ns % 1_000_000_000)]
    return chunk


def _ais_rebuild_history_turns_from_messages(
    messages: Sequence[Any],
    *,
    cur_user_text: str,
    cur_reasoning_text: str,
    cur_answer_text: str,
    in_tok: int,
    reason_tok: int,
    out_tok: int,
    sess_state: "_AisSessionState | None" = None,
) -> tuple[list[list[Any]], str, str]:
    """Reconstruct full Playground History turn chunks (`prompt[13][0]`) and `(first_user, first_model)` from `messages` + current turn."""
    msg_list = list(messages or [])
    mid_turn_user_indices = (
        _m_ve_gemini_common_store._ais_identify_mid_turn_user_indices(
            msg_list, sess_state
        )
    )
    turns: list[list[Any]] = []
    first_u = ""
    first_m = ""
    pending_compaction_summary = ""
    merged_user_buffer: list[str] = []

    def _flush_user_buffer(tok_override: int | None = None) -> None:
        nonlocal first_u
        if not merged_user_buffer:
            return
        combined_u = "\n\n".join(merged_user_buffer).strip()
        merged_user_buffer.clear()
        if not combined_u:
            return
        if not first_u:
            first_u = combined_u
        tok = tok_override if tok_override is not None else max(1, len(combined_u) // 3)
        turns.append(_ais_build_prompt_turn_chunk(combined_u, "user", token_count=tok))

    for msg_idx, msg in enumerate(msg_list):
        if not isinstance(msg, dict):
            continue
        role = str(msg.get("role") or "user").strip().lower()
        if role in ("system", "developer", "tool", "function"):
            continue
        if role == "assistant":
            _flush_user_buffer()
            raw_c = msg.get("content")
            if isinstance(raw_c, str):
                plain_a = raw_c.strip()
            elif isinstance(raw_c, list):
                plain_a = "".join(
                    str(b.get("text") or "")
                    for b in raw_c
                    if isinstance(b, dict) and b.get("text")
                ).strip()
            else:
                plain_a = ""
            tcalls = msg.get("tool_calls")
            has_tcalls = isinstance(tcalls, list) and bool(tcalls)
            if (
                not has_tcalls
                and pending_compaction_summary
                and _m_ve_gemini_common_store._dsh_is_compaction_duplicate_assistant(
                    plain_a, pending_compaction_summary
                )
            ):
                pending_compaction_summary = ""
                continue
            pending_compaction_summary = ""

            r_txt = _m_ve_gemini_aistudio_common._GEMINI_PROGRESS_REMINDER_RE.sub(
                "\n\n",
                _m_ve_gemini_aistudio_common._GEMINI_ATTRIBUTION_BANNER_RE.sub(
                    "", str(msg.get("reasoning_content") or "")
                ),
            ).strip()
            a_txt = plain_a
            if not a_txt and isinstance(tcalls, list) and tcalls:
                tc_names = [
                    str((tc.get("function") or {}).get("name") or "")
                    for tc in tcalls
                    if isinstance(tc, dict)
                ]
                a_txt = r_txt or f"Calling tools: {', '.join(n for n in tc_names if n)}"
            if not first_m and (a_txt or r_txt):
                first_m = (a_txt or r_txt).strip()
            if r_txt:
                turns.append(
                    _ais_build_prompt_turn_chunk(
                        r_txt,
                        "model",
                        is_thought=True,
                        token_count=max(1, len(r_txt) // 3),
                    )
                )
            if a_txt:
                turns.append(
                    _ais_build_prompt_turn_chunk(
                        a_txt,
                        "model",
                        is_final_model=True,
                        token_count=max(1, len(a_txt) // 3),
                    )
                )
            continue

        # User message
        if msg_idx in mid_turn_user_indices:
            continue
        raw_u = _m_ve_gemini_common_store._dsh_extract_message_plain_text(msg)
        clean_u, _ = _m_ve_gemini_common_store._dsh_split_user_text_and_context(raw_u)
        clean_u = clean_u.strip()
        if not clean_u or _m_ve_gemini_common_store._dsh_is_job_notice_text(clean_u):
            continue
        is_comp, _, sum_inner, _ = (
            _m_ve_gemini_common_store._dsh_parse_compaction_user_text(clean_u)
        )
        if is_comp and sum_inner:
            pending_compaction_summary = sum_inner
        merged_user_buffer.append(clean_u)

    _flush_user_buffer(tok_override=in_tok)
    if not turns and cur_user_text:
        if not first_u:
            first_u = cur_user_text
        turns.append(
            _ais_build_prompt_turn_chunk(cur_user_text, "user", token_count=in_tok)
        )
    if cur_reasoning_text:
        turns.append(
            _ais_build_prompt_turn_chunk(
                cur_reasoning_text,
                "model",
                is_thought=True,
                token_count=reason_tok,
            )
        )
    if cur_answer_text:
        if not first_m:
            first_m = cur_answer_text
        turns.append(
            _ais_build_prompt_turn_chunk(
                cur_answer_text,
                "model",
                is_final_model=True,
                token_count=out_tok,
            )
        )
    return turns, first_u, first_m


async def _ais_sync_playground_history(
    sess: _AisSessionState,
    spec: _m_ve_gemini_common_models.GeminiModelSpec,
    *,
    messages: Sequence[Any] = (),
    user_turn_text: str,
    reasoning_text: str,
    answer_text: str,
    tool_calls: Sequence[dict[str, Any]],
    usage: dict[str, Any] | None,
    effective_thinking_level: str | int | None = None,
) -> None:
    """Synchronize session title and turns into Playground History (`GenerateTitle` -> `CreatePrompt` / `UpdatePrompt`)."""
    model_info = _m_ve_gemini_aistudio_common._ais_get_model_info(spec.upstream_id)
    u_txt = str(user_turn_text or sess.first_user_text or "").strip()
    m_txt = str(answer_text or "").strip()
    if not m_txt and tool_calls:
        tc_names = [
            str((tc.get("function") or {}).get("name") or "")
            for tc in tool_calls
            if isinstance(tc, dict)
        ]
        m_txt = (
            str(reasoning_text or "").strip()
            or f"Calling tools: {', '.join(n for n in tc_names if n)}"
        )
    elif not m_txt:
        m_txt = str(reasoning_text or "").strip()

    in_tok = int((usage or {}).get("prompt_tokens") or max(1, len(u_txt) // 3))
    reason_tok = int(
        ((usage or {}).get("completion_tokens_details") or {}).get("reasoning_tokens")
        or max(1, len(reasoning_text) // 3)
    )
    out_tok = max(
        1,
        int((usage or {}).get("completion_tokens") or max(1, len(m_txt) // 3))
        - reason_tok,
    )

    rebuilt_turns, hist_first_u, hist_first_m = (
        _ais_rebuild_history_turns_from_messages(
            messages,
            cur_user_text=u_txt,
            cur_reasoning_text=reasoning_text,
            cur_answer_text=m_txt,
            in_tok=in_tok,
            reason_tok=reason_tok,
            out_tok=out_tok,
            sess_state=sess,
        )
    )
    sess.history_turns = rebuilt_turns
    if hist_first_u and not sess.first_user_text:
        sess.first_user_text = hist_first_u
    if hist_first_m and not sess.first_model_text:
        sess.first_model_text = hist_first_m

    cur_auth_key = AIS_BROWSER_RUNTIME.auth_key
    if sess.auth_key and sess.prompt_id:
        sess.prompt_ids_by_auth[sess.auth_key] = sess.prompt_id
    if cur_auth_key and sess.auth_key and sess.auth_key != cur_auth_key:
        # Google account switched in browser: restore this account's existing Drive prompt_id
        # (if this conversation was previously active on `cur_auth_key`) so `UpdatePrompt`
        # backfills the missing intermediate turns onto that existing Playground History entry
        # instead of creating a duplicate prompt.
        sess.prompt_id = _ais_lookup_persisted_prompt_id_for_auth(sess, cur_auth_key)
        sess.auth_key = cur_auth_key
    elif cur_auth_key and not sess.prompt_id:
        recovered_pid = _ais_lookup_persisted_prompt_id_for_auth(sess, cur_auth_key)
        if recovered_pid:
            sess.prompt_id = recovered_pid
            sess.auth_key = cur_auth_key

    async def _do_create_prompt(run_settings: list[Any], effective_title: str) -> None:
        prompt_wire: list[Any] = [None] * 14
        prompt_wire[3] = run_settings
        prompt_wire[4] = [effective_title]
        prompt_wire[12] = []
        prompt_wire[13] = [list(sess.history_turns)]
        create_resp = await AIS_BROWSER_RUNTIME.call_rpc(
            url=_m_ve_gemini_aistudio_common.AISTUDIO_CREATE_PROMPT_URL,
            body_wire=[prompt_wire],
            proof_field=0,
            timeout_sec=20.0,
        )
        if isinstance(create_resp, list) and create_resp:
            if isinstance(create_resp[0], str) and create_resp[0].strip():
                sess.prompt_id = create_resp[0].strip()
            if (
                len(create_resp) > 4
                and isinstance(create_resp[4], list)
                and create_resp[4]
                and isinstance(create_resp[4][0], str)
                and create_resp[4][0].strip()
            ):
                sess.title = create_resp[4][0].strip()
            if cur_auth_key:
                sess.auth_key = cur_auth_key
                if sess.prompt_id:
                    sess.prompt_ids_by_auth[cur_auth_key] = sess.prompt_id
            if sess.prompt_ready_event is not None:
                sess.prompt_ready_event.set()
            if sess.title and sess.title_ready_event is not None:
                sess.title_ready_event.set()

    try:
        if not sess.title:
            first_u = (sess.first_user_text or u_txt or "New chat").strip()
            first_m = (sess.first_model_text or m_txt or "OK").strip()
            sess.first_model_text = first_m
            title_binding = f"{first_u} {first_m}"
            title_digest = hashlib.sha256(title_binding.encode("utf-8")).hexdigest()
            title_resp = await AIS_BROWSER_RUNTIME.call_rpc(
                url=_m_ve_gemini_aistudio_common.AISTUDIO_GENERATE_TITLE_URL,
                body_wire=[first_u, first_m, None],
                digest=title_digest,
                page_prompt="",
                proof_field=3,
                timeout_sec=20.0,
            )
            if (
                isinstance(title_resp, list)
                and title_resp
                and isinstance(title_resp[0], str)
                and title_resp[0].strip()
            ):
                sess.title = title_resp[0].strip()
                if sess.title_ready_event is not None:
                    sess.title_ready_event.set()

        # Skip Google Drive CreatePrompt / UpdatePrompt when the active account's Drive OAuth
        # status is known to be "unauthorized" (the page hook re-probes GenerateAccessToken
        # in parallel with each new user turn's GenerateContent, so newly granted Drive access
        # flips drive_status to "authorized" before this point).
        if AIS_BROWSER_RUNTIME.drive_status == "unauthorized":
            if sess.title:
                _ais_persist_session_state(sess)
            return

        run_settings = _ais_build_prompt_run_settings(
            spec,
            model_info,
            effective_thinking_level=effective_thinking_level,
        )
        effective_title = sess.title or "Untitled prompt"
        if not sess.prompt_id:
            await _do_create_prompt(run_settings, effective_title)
        else:
            prompt_wire: list[Any] = [None] * 14
            prompt_wire[0] = sess.prompt_id
            prompt_wire[3] = run_settings
            prompt_wire[4] = [
                effective_title,
                None,
                None,
                None,
                None,
                None,
                None,
                None,
                None,
                None,
                None,
                [
                    ["version", "1"],
                    ["hasImages", "false"],
                    ["promptType", "CHUNKED_PROMPT"],
                ],
            ]
            prompt_wire[12] = []
            prompt_wire[13] = [list(sess.history_turns)]
            try:
                await AIS_BROWSER_RUNTIME.call_rpc(
                    url=_m_ve_gemini_aistudio_common.AISTUDIO_UPDATE_PROMPT_URL,
                    body_wire=[prompt_wire],
                    proof_field=0,
                    timeout_sec=20.0,
                )
                if cur_auth_key and sess.prompt_id:
                    sess.auth_key = cur_auth_key
                    sess.prompt_ids_by_auth[cur_auth_key] = sess.prompt_id
            except Exception:
                # Fallback to CreatePrompt if UpdatePrompt fails (e.g., Google account switched or Drive file removed)
                if cur_auth_key:
                    sess.prompt_ids_by_auth.pop(cur_auth_key, None)
                sess.prompt_id = ""
                await _do_create_prompt(run_settings, effective_title)

        _ais_persist_session_state(sess)
        _m_ve_gemini_common_flight_recorder._gemini_debug_log_event(
            sess.session_id,
            "ais_history_synced",
            {
                "prompt_id": sess.prompt_id,
                "title": sess.title,
                "turns_count": len(sess.history_turns),
            },
        )
    except Exception as exc:
        if sess.title or sess.prompt_id:
            _ais_persist_session_state(sess)
        _m_ve_gemini_common_flight_recorder._gemini_debug_log_event(
            sess.session_id,
            "ais_history_sync_error",
            {"error": str(exc)},
        )
    finally:
        if sess.title and sess.title_ready_event is not None:
            sess.title_ready_event.set()
        if sess.prompt_ready_event is not None:
            sess.prompt_ready_event.set()


def _ais_extract_title_from_list_prompts(
    raw_list_resp: Any,
    target_prompt_id: str = "",
    *,
    allow_unmatched_first: bool = False,
) -> tuple[str, str]:
    """Extract `(title, prompt_id)` from `MakerSuiteService/ListPrompts` response array."""
    if not isinstance(raw_list_resp, list) or not raw_list_resp:
        return "", ""
    items = raw_list_resp[0] if isinstance(raw_list_resp[0], list) else []
    target = str(target_prompt_id or "").strip()
    if target and not target.startswith("prompts/"):
        target = f"prompts/{target}"

    if target:
        for item in items:
            if not isinstance(item, list) or not item:
                continue
            pid = str(item[0] or "").strip()
            if pid == target:
                meta = item[4] if len(item) > 4 and isinstance(item[4], list) else []
                title = (
                    str(meta[0] or "").strip()
                    if meta and isinstance(meta[0], str)
                    else ""
                )
                if title and title != "Untitled prompt":
                    return title, pid
        return "", ""

    if not allow_unmatched_first:
        return "", ""

    for item in items:
        if not isinstance(item, list) or not item:
            continue
        pid = str(item[0] or "").strip()
        meta = item[4] if len(item) > 4 and isinstance(item[4], list) else []
        title = str(meta[0] or "").strip() if meta and isinstance(meta[0], str) else ""
        if title and title != "Untitled prompt":
            return title, pid
    return "", ""


async def _ais_resolve_playground_history_title(
    messages: Sequence[Any],
    *,
    wait_seconds: float | None = None,
) -> str:
    """Resolve DSH session title directly from AI Studio Playground History (`ListPrompts`) without sending a user query to `GenerateContent`."""
    title_boot_key, first_human_text = (
        _m_ve_gemini_common_store._dsh_extract_title_request_boot_key(
            messages, principal_id="aistudio"
        )
    )
    query_norm = _m_ve_gemini_common_store._dsh_normalize_title_text(first_human_text)
    budget = (
        float(wait_seconds)
        if wait_seconds is not None
        else float(GEMINI_TITLE_WAIT_SECONDS)
    )
    arrived_at = time.monotonic()
    deadline = arrived_at + max(0.2, budget)

    def _valid_title(cand_title: str) -> str:
        norm = _m_ve_gemini_common_store._dsh_normalize_title_text(cand_title)
        if (
            not norm
            or norm == "Untitled prompt"
            or _m_ve_gemini_common_store._dsh_title_is_provisional(norm, query_norm)
        ):
            return ""
        return norm

    sess_state = _ais_find_session_by_boot_key(
        title_boot_key,
        min_updated_at=arrived_at - GEMINI_TITLE_RECENT_WINDOW_SECONDS,
    )
    if sess_state is None:
        session_wait_deadline = min(
            deadline, time.monotonic() + GEMINI_TITLE_SESSION_WAIT_SECONDS
        )
        while sess_state is None and time.monotonic() < session_wait_deadline:
            await asyncio.sleep(0.05)
            sess_state = _ais_find_session_by_boot_key(
                title_boot_key, min_updated_at=arrived_at - 0.5
            )

    # Wait until Turn 1 completes its `GenerateTitle` / `CreatePrompt` pass before polling ListPrompts
    while (
        sess_state is not None
        and not sess_state.title
        and not sess_state.prompt_id
        and time.monotonic() < deadline
    ):
        wait_ev = sess_state.prompt_ready_event or sess_state.title_ready_event
        if wait_ev is not None and not wait_ev.is_set():
            try:
                await asyncio.wait_for(
                    wait_ev.wait(),
                    timeout=min(1.0, max(0.05, deadline - time.monotonic())),
                )
            except Exception:
                pass
        else:
            await asyncio.sleep(min(0.1, max(0.01, deadline - time.monotonic())))
        latest = _ais_find_session_by_boot_key(
            title_boot_key,
            min_updated_at=arrived_at - GEMINI_TITLE_RECENT_WINDOW_SECONDS,
        )
        if latest is not None:
            sess_state = latest
        if sess_state is not None and (sess_state.title or sess_state.prompt_id):
            break

    poll_interval = 0.25
    next_poll_at = time.monotonic()
    while True:
        latest = _ais_find_session_by_boot_key(
            title_boot_key,
            min_updated_at=arrived_at - GEMINI_TITLE_RECENT_WINDOW_SECONDS,
        )
        if latest is not None:
            sess_state = latest

        target_pid = sess_state.prompt_id if sess_state is not None else ""
        can_query_drive = AIS_BROWSER_RUNTIME.drive_status != "unauthorized" and bool(
            target_pid
        )
        now = time.monotonic()
        if can_query_drive and now >= next_poll_at:
            next_poll_at = now + poll_interval
            poll_interval = min(2.0, poll_interval * 1.6)
            try:
                list_resp = await AIS_BROWSER_RUNTIME.call_rpc(
                    url=_m_ve_gemini_aistudio_common.AISTUDIO_LIST_PROMPTS_URL,
                    body_wire=[100],
                    proof_field=0,
                    timeout_sec=min(8.0, max(0.5, deadline - time.monotonic())),
                )
                hist_title, matched_pid = _ais_extract_title_from_list_prompts(
                    list_resp,
                    target_prompt_id=target_pid,
                    allow_unmatched_first=False,
                )
                ready = _valid_title(hist_title)
                if ready:
                    if sess_state is not None:
                        sess_state.title = ready
                        if matched_pid and not sess_state.prompt_id:
                            sess_state.prompt_id = matched_pid
                        if sess_state.title_ready_event is not None:
                            sess_state.title_ready_event.set()
                    _m_ve_gemini_common_flight_recorder._gemini_debug_log_event(
                        title_boot_key,
                        "title_fetched",
                        {
                            "source": "aistudio_list_prompts",
                            "prompt_id": matched_pid or target_pid,
                            "title": ready,
                        },
                    )
                    return ready
            except Exception as exc:
                _m_ve_gemini_common_flight_recorder._gemini_debug_log_event(
                    title_boot_key,
                    "title_fetch_error",
                    {"error": str(exc)},
                )

        if sess_state is not None:
            ready_mem = _valid_title(sess_state.title)
            if ready_mem:
                _m_ve_gemini_common_flight_recorder._gemini_debug_log_event(
                    title_boot_key,
                    "title_fetched",
                    {
                        "source": "aistudio_session_history",
                        "prompt_id": sess_state.prompt_id,
                        "title": ready_mem,
                    },
                )
                return ready_mem

        remaining = deadline - time.monotonic()
        if remaining <= 0:
            break
        await asyncio.sleep(min(0.1, remaining))

    fallback = (
        _m_ve_gemini_common_store._dsh_normalize_title_text(sess_state.title)
        if sess_state is not None and sess_state.title
        else ""
    )
    if fallback and fallback != "Untitled prompt":
        return fallback
    return query_norm if query_norm else "新会话"


_AIS_PLEASE_RETRY_IN_RE = re.compile(
    r"please\s+retry\s+in\s+([0-9]+(?:\.[0-9]+)?)\s*(ms|s|sec|seconds)?\b",
    flags=re.IGNORECASE,
)

_AIS_RETRY_BACKOFF_BASE_SECONDS: float = 0.35
_AIS_429_MIN_RETRY_DELAY_SECONDS: float = 1.0


def _ais_classify_429_rate_limit(message: str) -> tuple[bool, float]:
    """Distinguish short-term RPM/TPM rate limits (`(True, wait_sec)`) from exhausted daily/plan quotas (`(False, 0.0)`)."""
    raw = str(message or "")
    low = raw.lower()
    is_daily_exhausted = any(
        tok in low
        for tok in (
            "per day",
            "per_day",
            "daily",
            "free_tier_requests_per_day",
            "billing",
            "spending cap",
            "monthly",
        )
    ) and not any(
        tok in low
        for tok in (
            "per minute",
            "per_minute",
            "requests_per_model_per_user",
            "tokens_per_minute",
        )
    )
    if is_daily_exhausted:
        return False, 0.0
    m = _AIS_PLEASE_RETRY_IN_RE.search(raw)
    if m:
        val = float(m.group(1))
        unit = (m.group(2) or "s").lower()
        wait_s = val / 1000.0 if unit == "ms" else val
        if wait_s <= 65.0:
            return True, min(65.0, max(_AIS_429_MIN_RETRY_DELAY_SECONDS, wait_s + 0.5))
        return False, 0.0
    if any(
        tok in low
        for tok in (
            "per minute",
            "per_minute",
            "requests_per_model_per_user",
            "tokens_per_minute",
            "too many requests",
        )
    ):
        return True, 6.0
    return False, 0.0


def _ais_is_transient_retryable_rpc_error(
    http_status: int, message: str, *, had_emitted_content: bool = False
) -> bool:
    """Return True when an upstream AI Studio RPC error is a transient backend routing/gateway or RPM rate-limit fault safe to retry before any content is emitted."""
    if had_emitted_content:
        return False
    low = str(message or "").lower()
    if (
        "ambiguous request for service" in low
        or "streamgeneratecontentperuserquota" in low
    ):
        return True
    if http_status in (502, 503, 504):
        return True
    if http_status == 429:
        is_rpm, _ = _ais_classify_429_rate_limit(message)
        return is_rpm
    if "unavailable" in low or "deadline_exceeded" in low or "internal error" in low:
        return True
    return False


def _ais_compute_transient_retry_delay(
    http_status: int, message: str, retry_attempt: int
) -> float:
    """Return the sleep delay in seconds before retrying a transient AI Studio error."""
    if http_status == 429:
        is_rpm, wait_s = _ais_classify_429_rate_limit(message)
        if is_rpm and wait_s > 0:
            return wait_s
    return _AIS_RETRY_BACKOFF_BASE_SECONDS * (retry_attempt + 1)


def _ais_extract_user_query_and_prompt_context(
    messages: Sequence[Any],
    sess_state: "_AisSessionState | _m_ve_gemini_aistudio_build_store._AisBuildSession | None" = None,
) -> tuple[str, str]:
    """Extract `(query_text, prompt_context)` for AI Studio using AI Studio mid-turn indices."""
    ais_turns, prompt_blocks = _m_ve_gemini_common_store._dsh_partition_messages(
        messages,
        mid_turn_user_indices=_m_ve_gemini_common_store._ais_identify_mid_turn_user_indices(
            messages, sess_state
        ),
    )
    ais_user_only = [t for r, t in ais_turns if r == "user" and t.strip()]
    raw_q = ais_user_only[-1] if ais_user_only else "Continue"
    clean_q, _ = (
        _m_ve_gemini_aistudio_build_store._ais_build_strip_dsh_attachment_handles(raw_q)
    )
    query_txt = clean_q if clean_q else raw_q
    return query_txt, "\n\n".join(prompt_blocks).strip()


_AIS_BUILD_HISTORY_RULE = (
    "The conversation before the first user message of this chat is transcribed at the "
    "end of these instructions between <conversation_history> and </conversation_history>: "
    "user turns between <user_turn> and </user_turn>, and your own earlier replies, "
    "including your function_calls blocks, between <assistant_turn> and </assistant_turn>. "
    "Attachments in it are numbered like [attachment 1] and are attached in the same order "
    "at the start of the first user message of this chat. Continue the conversation from "
    "the latest message and never write these tags yourself."
)

_AIS_BUILD_CONTINUE_HISTORY_PROMPT = "Continue the conversation from the last turn of the conversation history at the end of your instructions."

_AIS_BUILD_EMPTY_REPLY_PROMPT = (
    "Your last turn ended without any visible reply. Continue now and give your reply."
)

_AIS_BUILD_PARTIAL_REPLY_MAX_CHARS = 20000


def _ais_build_workspace_rule(
    *, has_client_functions: bool, has_google_search: bool
) -> str:
    """Build the workspace tool prohibition prompt for `CodeAssistantOffline` field 9 (`wire[8]`)."""
    forbidden = list(_AIS_BUILD_WORKSPACE_TOOLS)
    if has_google_search and "search_web" in forbidden:
        forbidden.remove("search_web")
    if has_client_functions and "ask_question" in forbidden:
        forbidden.remove("ask_question")
    rule = (
        f"The tools listed earlier in your instructions ({', '.join(forbidden)}) "
        "act on an empty remote applet workspace that has nothing to do with this "
        "conversation or the user's machine. You are strictly forbidden to call any "
        "of them: do not create, view, edit or delete workspace files, run workspace "
        "commands, compile, install, deploy or generate images there. Reply to the "
        "user directly in your answer."
    )
    if has_google_search:
        rule += (
            " The only exception is search_web, which you may call to search the web."
        )
    rule += (
        " If a server-injected block starts with Google's server-side compaction "
        "header `# Resuming from a compaction`, do NOT confuse it with DSH client-side "
        "`<compacted-summary>` compaction and do NOT treat historical `function_results` "
        "summarized inside that block as the result of a current-turn tool call."
    )
    return rule


def _ais_build_tool_protocol(declarations_json: str) -> str:
    """Build the client function declaration and fenced `function_calls` protocol prompt."""
    return (
        "You can call the following client functions. They run on the user's machine, "
        "not in this workspace, and are the only way to read or change the user's files, "
        "run the user's commands or reach the user's services.\n"
        f"{declarations_json}\n"
        "To call functions, write one fenced block:\n"
        "```function_calls\n"
        '[{"name": "<function name>", "arguments": {<arguments>}}]\n'
        "```\n"
        f'Right after the block, call your ask_question tool once with the question "{_AIS_BUILD_CALL_QUESTION}" '
        "and write nothing more. The user's machine runs the calls and the results arrive "
        "as the answer in a fenced function_results block. Never write a function_results "
        "block yourself. Answer normally when no function is needed."
    )


def _ais_build_interrupted_prompt(partial_reply: str) -> str:
    tail = str(partial_reply or "")
    if len(tail) > _AIS_BUILD_PARTIAL_REPLY_MAX_CHARS:
        tail = tail[-_AIS_BUILD_PARTIAL_REPLY_MAX_CHARS:]
    return (
        "Your last turn was cut off by an internal error. The user already received "
        "your reply up to the end of this text:\n"
        "<partial_reply>\n"
        f"{tail}\n"
        "</partial_reply>\n"
        "Continue the reply right after it without repeating it."
    )


def _ais_build_tool_retry_prompt(
    *,
    declared_names: Sequence[str],
    invalid_tool_names: Sequence[str] = (),
    allowed_names: Iterable[str] | None = None,
    max_calls: int | None = None,
    require_call: bool = False,
    malformed_block: bool = False,
) -> str:
    """Build an in-Applet corrective prompt when the model calls an invalid/web tool or emits a malformed `function_calls` block."""
    valid_list = (
        sorted(str(n) for n in allowed_names if n)
        if allowed_names is not None
        else [str(n) for n in declared_names if n]
    )
    valid_str = ", ".join(valid_list) if valid_list else "none"
    bad_unique: list[str] = []
    for b_name in invalid_tool_names:
        s_name = str(b_name or "").strip()
        if s_name and s_name not in bad_unique:
            bad_unique.append(s_name)

    parts: list[str] = []
    if bad_unique:
        parts.append(
            f"Your last turn called invalid or undeclared tool(s): {', '.join(bad_unique)}. "
            "Do NOT call remote applet workspace tools (such as ask_question, view_file, "
            "write_to_file, replace_file_content, multi_replace_file_content, list_dir, "
            "delete_file, or run_command in the remote workspace) directly."
        )
        if "ask_question" in bad_unique:
            if "ask_user_question" in valid_list:
                parts.append(
                    'To ask the user a question, you must call the declared client function "ask_user_question" '
                    "inside a fenced function_calls block (or ask directly in plain text), never the workspace "
                    "ask_question tool by itself."
                )
            else:
                parts.append(
                    f'Only call ask_question with the exact question "{_AIS_BUILD_CALL_QUESTION}" '
                    "immediately after a valid fenced function_calls block."
                )
    elif malformed_block:
        parts.append(
            "Your last turn emitted a malformed function_calls block that could not be parsed as valid JSON "
            f'(or called ask_question with "{_AIS_BUILD_CALL_QUESTION}" without a valid fenced function_calls block).'
        )

    if max_calls is not None:
        parts.append(
            f"You may call at most {max_calls} function(s) in this response (parallel_tool_calls is disabled)."
        )
    if require_call:
        parts.append(
            f"You are required to call one of the allowed client functions ({valid_str}) in this response."
        )

    if valid_list:
        parts.append(
            f"Available client functions on the user's machine: {valid_str}.\n"
            "Resend your response now. If calling client functions, write a single valid JSON array inside one fenced block:\n"
            "```function_calls\n"
            '[{"name": "<function name>", "arguments": {<arguments>}}]\n'
            "```\n"
            f'Right after the block, call your ask_question tool once with the question "{_AIS_BUILD_CALL_QUESTION}" '
            "and write nothing more."
        )
    else:
        parts.append(
            "No client functions are available in this turn. Reply directly to the user in plain text now."
        )
    return "\n".join(parts)


_ve_register_port_hook("ais_browser_runtime", lambda: AIS_BROWSER_RUNTIME)

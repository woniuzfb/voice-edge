from __future__ import annotations
from ve.browser.common import DEEPSEEK_UPLOAD_MAX_BYTES
from ve.browser.common import _deepseek_download_attachment

from typing import (
    Any,
    Optional,
    cast,
)
from starlette.responses import JSONResponse, StreamingResponse
from pathlib import Path
import asyncio
import base64
import binascii
import concurrent.futures
from dataclasses import dataclass
import json
import os
import queue
import re
import sys
import threading
import time
import urllib.parse
import uuid

from ve.browser.common import (
    _browser_cookie_header_to_cookies,
    _browser_stored_auth,
)
from ve.browser.common import _is_playwright_target_closed_error
from ve.browser.qwen import _install_playwright_loop_exception_handler
from ve.core.config import (
    DEEPSEEK_BROWSER_MODEL_TYPES,
    VE_DEEPSEEK_LOG_PAGE_CONSOLE,
    VE_DEEPSEEK_LOG_STREAM_CHUNKS,
    _auth_log,
    _deepseek_log,
    _llm_log,
    _shutdown_log,
)
from ve.protocol.attachments import (
    _deepseek_decode_data_uri,
)
from ve.protocol.browser_relay import (
    BROWSER_RELAY,
    BrowserRelay,
    _browser_append_inline_files,
)
from ve.protocol.browser_state_store import (
    VOICE_EDGE_BROWSER_AUTH_ENV_PRIORITY,
    VOICE_EDGE_DISABLE_CONVERSATION_PERSISTENCE,
    VOICE_EDGE_RESTORE_LAST_CONVERSATION,
    _BROWSER_STATE_LOCK,
    _browser_error_is_stale_conversation,
    _browser_nav_landed_on_root,
    _browser_persisted_conversation,
    _browser_state_read_unlocked,
    _browser_state_update,
    _browser_state_write_unlocked,
)
from ve.protocol.client_extract import ClineEnvelope
from ve.protocol.sse import _SSE_DONE_FRAME, _chat_sse_data

DEEPSEEK_WEB_BASE_URL = "https://chat.deepseek.com"

DEEPSEEK_SIGN_IN_URL = DEEPSEEK_WEB_BASE_URL + "/sign_in"

DEEPSEEK_AUTHENTICATED_ROOT_URL = DEEPSEEK_WEB_BASE_URL + "/"

DEEPSEEK_BROWSER_HEADLESS = os.getenv(
    "DEEPSEEK_BROWSER_HEADLESS", "1"
).strip().lower() in {"1", "true", "yes", "on"}

DEEPSEEK_COOKIE_HEADER = os.getenv("DEEPSEEK_COOKIE_HEADER", "").strip()

DEEPSEEK_AUTHORIZATION = os.getenv("DEEPSEEK_AUTHORIZATION", "").strip()

DEEPSEEK_CLIENT_VERSION = (
    os.getenv("DEEPSEEK_CLIENT_VERSION", "2.2.0").strip() or "2.2.0"
)

DEEPSEEK_CLIENT_LOCALE = os.getenv("DEEPSEEK_CLIENT_LOCALE", "zh_CN").strip() or "zh_CN"

DEEPSEEK_CLIENT_TIMEZONE_OFFSET = (
    os.getenv("DEEPSEEK_CLIENT_TIMEZONE_OFFSET", "28800").strip() or "28800"
)

DEEPSEEK_BROWSER_FIRST_EVENT_TIMEOUT = max(
    5.0, float(os.getenv("DEEPSEEK_BROWSER_FIRST_EVENT_TIMEOUT", "60"))
)

DEEPSEEK_BROWSER_IDLE_TIMEOUT = max(
    5.0, float(os.getenv("DEEPSEEK_BROWSER_IDLE_TIMEOUT", "180"))
)

DEEPSEEK_BROWSER_LOGIN_TIMEOUT = max(
    30.0, float(os.getenv("DEEPSEEK_BROWSER_LOGIN_TIMEOUT", "300"))
)


def _deepseek_request_auth() -> dict:
    stored = _browser_stored_auth("deepseek")
    stored_authorization = str(stored.get("authorization") or "").strip()
    authorization = (
        DEEPSEEK_AUTHORIZATION
        if VOICE_EDGE_BROWSER_AUTH_ENV_PRIORITY and DEEPSEEK_AUTHORIZATION
        else stored_authorization or DEEPSEEK_AUTHORIZATION
    )
    return {"authorization": authorization}


_DEEPSEEK_HTTP_LOCK = threading.RLock()

_DEEPSEEK_HTTP_LAST_SESSION_BY_MODEL_TYPE = {
    "default": "",
    "expert": "",
    "vision": "",
}

_DEEPSEEK_RUNTIME_CONVERSATION_MODES: dict[str, str] = {}


def _deepseek_persisted_conversation_modes() -> dict[str, str]:
    raw = _browser_persisted_conversation("deepseek").get("model_types", {})
    if not isinstance(raw, dict):
        return {}
    return {
        str(session_id): str(model_type)
        for session_id, model_type in raw.items()
        if str(session_id) and str(model_type) in {"default", "expert", "vision"}
    }


def _deepseek_conversation_model_type(session_id: str) -> str:
    session_id = str(session_id or "").strip()
    if not session_id:
        return ""
    with _DEEPSEEK_HTTP_LOCK:
        runtime = _DEEPSEEK_RUNTIME_CONVERSATION_MODES.get(session_id, "")
    return runtime or _deepseek_persisted_conversation_modes().get(session_id, "")


def _deepseek_http_get_last_session(model_type: str) -> str:
    model_type = str(model_type or "").strip().lower()
    if model_type not in _DEEPSEEK_HTTP_LAST_SESSION_BY_MODEL_TYPE:
        return ""
    with _DEEPSEEK_HTTP_LOCK:
        current = _DEEPSEEK_HTTP_LAST_SESSION_BY_MODEL_TYPE[model_type]
    if current or not VOICE_EDGE_RESTORE_LAST_CONVERSATION:
        return current
    conversation = _browser_persisted_conversation("deepseek")
    last_ids = conversation.get("last_conversation_ids", {})
    if isinstance(last_ids, dict):
        stored = str(last_ids.get(model_type) or "").strip()
        if stored:
            return stored
    # One-time compatibility with the previous single conversation_id shape.
    legacy = str(conversation.get("conversation_id") or "").strip()
    if legacy and _deepseek_persisted_conversation_modes().get(legacy) == model_type:
        return legacy
    return ""


def _deepseek_http_clear_last_session(session_id: str, model_type: str) -> None:
    session_id = str(session_id or "").strip()
    model_type = str(model_type or "").strip().lower()
    with _DEEPSEEK_HTTP_LOCK:
        if model_type in _DEEPSEEK_HTTP_LAST_SESSION_BY_MODEL_TYPE:
            current = _DEEPSEEK_HTTP_LAST_SESSION_BY_MODEL_TYPE[model_type]
            if not session_id or current in {"", session_id}:
                _DEEPSEEK_HTTP_LAST_SESSION_BY_MODEL_TYPE[model_type] = ""
        if session_id:
            _DEEPSEEK_RUNTIME_CONVERSATION_MODES.pop(session_id, None)
    if VOICE_EDGE_DISABLE_CONVERSATION_PERSISTENCE:
        return
    with _BROWSER_STATE_LOCK:
        state = _browser_state_read_unlocked()
        conv = state["providers"]["deepseek"].setdefault("conversation", {})
        last_ids = conv.get("last_conversation_ids", {})
        if isinstance(last_ids, dict) and (
            not session_id or last_ids.get(model_type) == session_id
        ):
            last_ids.pop(model_type, None)
        modes = conv.get("model_types", {})
        if isinstance(modes, dict) and session_id:
            modes.pop(session_id, None)
        if conv.get("conversation_id") == session_id:
            conv.pop("conversation_id", None)
        _browser_state_write_unlocked(state)


def _deepseek_http_set_last_session(session_id: str, model_type: str) -> None:
    session_id = str(session_id or "").strip()
    model_type = str(model_type or "").strip().lower()
    if not session_id or model_type not in _DEEPSEEK_HTTP_LAST_SESSION_BY_MODEL_TYPE:
        return
    with _DEEPSEEK_HTTP_LOCK:
        _DEEPSEEK_HTTP_LAST_SESSION_BY_MODEL_TYPE[model_type] = session_id
        _DEEPSEEK_RUNTIME_CONVERSATION_MODES[session_id] = model_type
    if VOICE_EDGE_DISABLE_CONVERSATION_PERSISTENCE:
        return
    conversation = _browser_persisted_conversation("deepseek")
    last_ids = conversation.get("last_conversation_ids", {})
    last_ids = dict(last_ids) if isinstance(last_ids, dict) else {}
    last_ids[model_type] = session_id
    modes = conversation.get("model_types", {})
    modes = dict(modes) if isinstance(modes, dict) else {}
    modes[session_id] = model_type
    while len(modes) > 256:
        modes.pop(next(iter(modes)))
    _browser_state_update(
        "deepseek",
        "conversation",
        {"last_conversation_ids": last_ids, "model_types": modes},
    )


DEEPSEEK_FILE_PARSE_TIMEOUT = max(
    5.0, float(os.getenv("DEEPSEEK_FILE_PARSE_TIMEOUT", "30"))
)


def _deepseek_safe_filename(value: str, fallback: str) -> str:
    name = Path(str(value or "")).name.strip()
    name = re.sub(r"[^A-Za-z0-9._ -]+", "_", name)
    return name[:180] or fallback


async def _deepseek_collect_attachments(
    messages: list,
) -> tuple[list[dict], list[dict]]:
    images: list[dict] = []
    files: list[dict] = []
    for message in messages or []:
        if not isinstance(message, dict):
            continue
        content = message.get("content")
        if not isinstance(content, list):
            continue
        for index, part in enumerate(content):
            if not isinstance(part, dict):
                continue
            kind = str(part.get("type") or "").lower()
            source = (
                part.get("image_url")
                if kind in {"image_url", "input_image"}
                else part.get("file")
            )
            if isinstance(source, dict):
                raw = source.get("url") or source.get("data") or source.get("file_data")
                filename = source.get("filename") or source.get("name")
                mime = source.get("mime_type") or source.get("content_type")
            else:
                raw = source or part.get("url") or part.get("file_data")
                filename = part.get("filename") or part.get("name")
                mime = part.get("mime_type") or part.get("content_type")
            if not isinstance(raw, str) or not raw.strip():
                continue
            raw = raw.strip()
            decoded = _deepseek_decode_data_uri(raw)
            if decoded is not None:
                data, detected_mime = decoded
            elif raw.startswith(("https://", "http://")):
                data, detected_mime = await _deepseek_download_attachment(raw)
            else:
                try:
                    data = base64.b64decode(raw, validate=True)
                    detected_mime = "application/octet-stream"
                except (ValueError, binascii.Error):
                    continue
            if len(data) > DEEPSEEK_UPLOAD_MAX_BYTES:
                raise ValueError("DeepSeek attachment exceeds upload limit")
            effective_mime = str(mime or detected_mime)
            is_image = kind in {
                "image_url",
                "input_image",
            } or effective_mime.startswith("image/")
            ext = (
                effective_mime.split("/", 1)[-1].replace("jpeg", "jpg").split("+", 1)[0]
            )
            fallback = (
                f"image-{index}.{ext or 'png'}" if is_image else f"file-{index}.bin"
            )
            item = {
                "data": data,
                "filename": _deepseek_safe_filename(str(filename or ""), fallback),
                "content_type": effective_mime,
            }
            (images if is_image else files).append(item)
    return images, files


@dataclass(slots=True)
class DeepSeekConversationState:
    session_id: str
    parent_message_id: Optional[int] = None


def _notify_deepseek_auth_required(status: int = 401) -> None:
    server = globals().get("AUTH_SYNC_SERVER")
    if server is not None:
        server.notify_deepseek_auth_required(int(status or 401))


class DeepSeekBrowserRuntime:
    """Persistent browser identity + page-context fetch + Python SSE adapter."""

    def __init__(self):
        self._start_lock = threading.Lock()
        self._ready = threading.Event()
        self._thread = None
        self._loop = None
        self._browser_cm = None
        self._browser = None
        self._context = None
        self._page = None
        self._init_lock = None
        self._shutdown = threading.Event()
        self._active_futures = set()
        self._active_lock = threading.Lock()
        self._request_lock = None
        self._emit_binding_name = "__voice_edge_deepseek_emit"
        self._emit_queues: dict[str, queue.Queue] = {}
        self._emit_queues_lock = threading.RLock()
        self._live_x_hif_leim = ""
        self._current_request_id = ""
        self._network_observer_tasks: set[asyncio.Task] = set()
        self._request_started_events: dict[str, asyncio.Event] = {}
        self._request_finished_events: dict[str, asyncio.Event] = {}
        self._request_meta_emitted: set[str] = set()
        # Request IDs for which the init-script Fetch tee has emitted live text.
        # The completed-body Playwright observer must not replay those answers.
        self._page_live_request_ids: set[str] = set()
        self._conversations: dict[str, DeepSeekConversationState] = {}
        self._conversation_lock = threading.RLock()
        # Native-web mode delegates session creation, dynamic signing, PoW,
        # and completion transport to DeepSeek's loaded web application.

    def _ensure_loop(self):
        _shutdown_log.debug(
            "runtime.ensure_loop thread_alive=%s loop=%s shutdown=%s",
            bool(self._thread and self._thread.is_alive()),
            bool(self._loop),
            self._shutdown.is_set(),
        )
        if self._shutdown.is_set():
            raise RuntimeError("DeepSeek browser runtime is shutting down")
        if self._thread and self._thread.is_alive():
            if self._loop:
                return
            if not self._ready.wait(20):
                raise RuntimeError("DeepSeek browser runtime loop is still starting")
            return
        with self._start_lock:
            if self._shutdown.is_set():
                raise RuntimeError("DeepSeek browser runtime is shutting down")
            if self._thread and self._thread.is_alive():
                if not self._ready.wait(20):
                    raise RuntimeError(
                        "DeepSeek browser runtime loop is still starting"
                    )
                return
            self._ready.clear()
            self._thread = threading.Thread(
                target=self._loop_worker, name="deepseek-browser-runtime", daemon=True
            )
            self._thread.start()
            if not self._ready.wait(20):
                raise RuntimeError("DeepSeek browser runtime loop failed to start")

    def _loop_worker(self):
        loop = asyncio.new_event_loop()
        asyncio.set_event_loop(loop)
        _install_playwright_loop_exception_handler(loop, _deepseek_log, "DeepSeek")
        self._loop = loop
        self._ready.set()
        try:
            loop.run_forever()
        finally:
            pending = asyncio.all_tasks(loop)
            for task in pending:
                task.cancel()
            if pending:
                loop.run_until_complete(
                    asyncio.gather(*pending, return_exceptions=True)
                )
            loop.close()

    def _queue_meta_once(
        self,
        request_id: str,
        target: queue.Queue,
        status: int,
    ) -> bool:
        """Queue one meta event per request across live and fallback paths."""
        request_id = str(request_id or "")
        if not request_id:
            return False
        with self._emit_queues_lock:
            if request_id in self._request_meta_emitted:
                return False
            self._request_meta_emitted.add(request_id)
        try:
            target.put_nowait({"type": "meta", "status": int(status)})
        except queue.Full:
            with self._emit_queues_lock:
                self._request_meta_emitted.discard(request_id)
            return False
        return True

    async def _observe_network_completion(self, response, request_id: str) -> None:
        """Fallback SSE observer using Playwright's network Response body.

        Firefox may let the application retain a native fetch reference before
        our page wrapper is used. In that case the network response is visible
        to Playwright but no page binding event is emitted. This observer keeps
        the native page request intact and parses the completed SSE body.
        """
        request_id = str(request_id or "")
        if not request_id:
            return
        with self._emit_queues_lock:
            target = self._emit_queues.get(request_id)
        if target is None:
            return
        # If the in-page XHR wrapper already started emitting live deltas for
        # this request, skip the Playwright fallback entirely - it would block
        # on response.body() until the XHR completes and only duplicate events.
        if request_id in self._page_live_request_ids:
            _llm_log.debug(
                "completion.network_fallback skipped request=%s reason=page_live",
                request_id[:8],
            )
            return
        started_event = self._request_started_events.get(request_id)
        if started_event is not None:
            started_event.set()
        self._queue_meta_once(request_id, target, int(response.status))
        try:
            body = (await response.body()).decode("utf-8", "replace")
            if request_id in self._page_live_request_ids:
                _llm_log.debug(
                    "completion.network_fallback skipped request=%s reason=page_live",
                    request_id[:8],
                )
                return
            if int(response.status) < 200 or int(response.status) >= 300:
                target.put_nowait(
                    {
                        "type": "error",
                        "status": int(response.status),
                        "message": body[:20000],
                    }
                )
                return
            # The Playwright fallback receives the complete SSE body, so rebuild
            # the final fragment state instead of forwarding only the first patch.
            # DeepSeek mixes snapshots and path-based patches in one response.
            fragments_by_index: dict[int, dict[str, str]] = {}
            loose_parts: dict[str, list[str]] = {"content": [], "reasoning": []}
            message_id = None
            packet_count = 0

            def fragment_text(value) -> str:
                if isinstance(value, str):
                    return value
                if isinstance(value, list):
                    return "".join(fragment_text(item) for item in value)
                if isinstance(value, dict):
                    for key in ("content", "text", "value"):
                        if key in value:
                            return fragment_text(value.get(key))
                return ""

            def apply_snapshot(fragments) -> None:
                if not isinstance(fragments, list):
                    return
                for index, fragment in enumerate(fragments):
                    if not isinstance(fragment, dict):
                        continue
                    kind = str(fragment.get("type") or "").upper()
                    phase = "reasoning" if kind == "THINK" else "content"
                    text = fragment_text(fragment.get("content"))
                    state = fragments_by_index.setdefault(
                        index, {"type": phase, "content": ""}
                    )
                    state["type"] = phase
                    # A snapshot is authoritative when it is at least as complete
                    # as the accumulated patch value.
                    if len(text) >= len(state["content"]):
                        state["content"] = text

            # Capture only schema information for unrecognized DeepSeek patches.
            # Never log response text, scalar values, credentials, or request data.
            shape_counts: dict[str, int] = {}
            unknown_shape_counts: dict[str, int] = {}

            def safe_type(value) -> str:
                if value is None:
                    return "null"
                if isinstance(value, bool):
                    return "bool"
                if isinstance(value, str):
                    return "str"
                if isinstance(value, (int, float)):
                    return "number"
                if isinstance(value, list):
                    return "list"
                if isinstance(value, dict):
                    return "dict"
                return type(value).__name__

            def safe_keys(value) -> list[str]:
                if not isinstance(value, dict):
                    return []
                return sorted(str(key)[:80] for key in value.keys())[:24]

            def safe_shape(obj: dict, path_parts: list[str], value) -> str:
                item_types = []
                if isinstance(value, list):
                    item_types = sorted({safe_type(item) for item in value})[:12]
                nested = {}
                if isinstance(value, dict):
                    for key in safe_keys(value)[:12]:
                        child = value.get(key)
                        nested[key] = {
                            "type": safe_type(child),
                            "keys": safe_keys(child)[:12],
                        }
                shape = {
                    "path": path_parts[-8:],
                    "obj_keys": safe_keys(obj),
                    "op": str(obj.get("o") or obj.get("op") or "")[:40],
                    "v_type": safe_type(value),
                    "v_keys": safe_keys(value),
                    "v_item_types": item_types,
                    "v_nested": nested,
                }
                return json.dumps(shape, ensure_ascii=False, sort_keys=True)

            active_path_parts: list[str] = []

            for line in body.replace("\r", "").split("\n"):
                if not line.startswith("data:"):
                    continue
                raw = line[5:].strip()
                if not raw or raw == "[DONE]":
                    continue
                try:
                    obj = json.loads(raw)
                except json.JSONDecodeError:
                    continue
                if not isinstance(obj, dict):
                    continue
                packet_count += 1
                path_value = obj.get("p")
                explicit_path_parts = (
                    [str(part) for part in path_value]
                    if isinstance(path_value, list)
                    else [
                        part
                        for part in re.split(r"[./]", str(path_value or ""))
                        if part
                    ]
                )
                if explicit_path_parts:
                    active_path_parts = explicit_path_parts
                path_parts = explicit_path_parts or active_path_parts
                path = "/".join(path_parts)
                value = obj.get("v")
                packet_shape = safe_shape(obj, explicit_path_parts, value)
                shape_counts[packet_shape] = shape_counts.get(packet_shape, 0) + 1
                recognized = False

                # Snapshot envelopes can appear either under v.response or as a
                # direct response member depending on the web-client revision.
                response_value: dict[str, Any] | None = None
                if isinstance(value, dict) and isinstance(value.get("response"), dict):
                    response_value = value["response"]
                elif isinstance(obj.get("response"), dict):
                    response_value = obj["response"]
                if response_value is not None:
                    recognized = True
                    if isinstance(response_value.get("message_id"), int):
                        message_id = response_value["message_id"]
                    apply_snapshot(response_value.get("fragments"))

                # Some packets carry a fragments list without a response wrapper.
                if isinstance(value, dict) and isinstance(value.get("fragments"), list):
                    recognized = True
                    apply_snapshot(value.get("fragments"))

                if "fragments" in path:
                    recognized = True
                    fragment_index = None
                    try:
                        marker_index = path_parts.index("fragments")
                        if marker_index + 1 < len(path_parts):
                            fragment_index = int(path_parts[marker_index + 1])
                            # DeepSeek uses JSON-Patch-style -1 to mean the
                            # current last fragment. Treating it as a literal
                            # dictionary index creates a second fragment which
                            # is sorted before index 0 at emission time. That
                            # changes "现在是" + "2026..." into
                            # "2026..." + "现在是".
                            if fragment_index == -1:
                                fragment_index = (
                                    max(fragments_by_index) if fragments_by_index else 0
                                )
                    except (ValueError, TypeError):
                        fragment_index = None

                    if fragment_index is not None:
                        state = fragments_by_index.setdefault(
                            fragment_index, {"type": "content", "content": ""}
                        )
                        if (
                            path_parts
                            and path_parts[-1] == "type"
                            and isinstance(value, str)
                        ):
                            state["type"] = (
                                "reasoning" if value.upper() == "THINK" else "content"
                            )
                        elif path_parts and path_parts[-1] == "content":
                            text = fragment_text(value)
                            if text:
                                state["content"] += text
                        elif isinstance(value, dict):
                            kind = str(value.get("type") or "").upper()
                            if kind:
                                state["type"] = (
                                    "reasoning" if kind == "THINK" else "content"
                                )
                            text = fragment_text(value.get("content"))
                            if text:
                                state["content"] += text
                    elif isinstance(value, str) and value:
                        loose_parts["content"].append(value)

                if isinstance(obj.get("message_id"), int):
                    message_id = obj["message_id"]
                if not recognized:
                    unknown_shape_counts[packet_shape] = (
                        unknown_shape_counts.get(packet_shape, 0) + 1
                    )

            # Bounded, content-free protocol diagnostics. Sort by frequency so
            # the dominant unhandled patch schema is visible immediately.
            top_shapes = sorted(
                shape_counts.items(), key=lambda item: (-item[1], item[0])
            )[:20]
            top_unknown = sorted(
                unknown_shape_counts.items(), key=lambda item: (-item[1], item[0])
            )[:20]
            _llm_log.info(
                "completion.patch_shapes request=%s unique=%d unknown_unique=%d top=%s",
                request_id[:8],
                len(shape_counts),
                len(unknown_shape_counts),
                json.dumps(top_shapes, ensure_ascii=False),
            )
            _llm_log.info(
                "completion.unknown_patch_shapes request=%s packets=%d top=%s",
                request_id[:8],
                sum(unknown_shape_counts.values()),
                json.dumps(top_unknown, ensure_ascii=False),
            )

            emitted = 0
            assembled_chars = 0
            for index in sorted(fragments_by_index):
                state = fragments_by_index[index]
                text = state.get("content", "")
                if text:
                    target.put_nowait(
                        {"type": state.get("type", "content"), "content": text}
                    )
                    emitted += 1
                    assembled_chars += len(text)
            for phase in ("reasoning", "content"):
                text = "".join(loose_parts[phase])
                if text:
                    target.put_nowait({"type": phase, "content": text})
                    emitted += 1
                    assembled_chars += len(text)
            page = self._page
            conversation_id = ""
            if page is not None:
                conversation_id = (
                    urllib.parse.urlsplit(str(page.url or ""))
                    .path.rstrip("/")
                    .split("/")[-1]
                )
            target.put_nowait(
                {
                    "type": "done",
                    "message_id": message_id,
                    "conversation_id": conversation_id,
                }
            )
            _llm_log.info(
                "completion.network_fallback done request=%s body_bytes=%d packets=%d events=%d chars=%d",
                request_id[:8],
                len(body.encode("utf-8")),
                packet_count,
                emitted,
                assembled_chars,
            )
        except Exception as exc:
            _deepseek_log.exception(
                "completion.network_fallback failed request=%s", request_id[:8]
            )
            try:
                target.put_nowait(
                    {
                        "type": "error",
                        "status": 0,
                        "message": f"DeepSeek response observer failed: {exc}",
                    }
                )
            except queue.Full:
                pass
        finally:
            finished_event = self._request_finished_events.get(request_id)
            if finished_event is not None:
                finished_event.set()
            page = self._page
            if page is not None:
                try:
                    await page.evaluate(
                        "requestId => { if (window.__voiceEdgeDeepSeekRequestId === requestId) window.__voiceEdgeDeepSeekRequestId = ''; }",
                        request_id,
                    )
                except BaseException:
                    pass

    async def _initialize(self):
        _deepseek_log.debug(
            "runtime.initialize begin page=%s context=%s",
            bool(self._page),
            bool(self._context),
        )
        if self._shutdown.is_set():
            raise RuntimeError("DeepSeek browser runtime is shutting down")
        if self._page is not None:
            return
        if self._init_lock is None:
            self._init_lock = asyncio.Lock()
        async with self._init_lock:
            if self._shutdown.is_set():
                raise RuntimeError("DeepSeek browser runtime is shutting down")
            if self._page is not None:
                return
            try:
                from camoufox.async_api import AsyncCamoufox
            except ImportError as exc:
                raise RuntimeError(
                    "DeepSeek browser backend requires: pip install camoufox && python -m camoufox fetch"
                ) from exc
            cm = AsyncCamoufox(
                headless=DEEPSEEK_BROWSER_HEADLESS,
                humanize=True,
                i_know_what_im_doing=True,
                os="macos" if sys.platform == "darwin" else None,
            )
            browser = context = page = None
            try:
                browser = await cm.__aenter__()
                stored_auth = _browser_stored_auth("deepseek")
                stored_state = stored_auth.get("storage_state")
                env_cookies = _browser_cookie_header_to_cookies(
                    DEEPSEEK_COOKIE_HEADER, "chat.deepseek.com"
                )
                storage_state: dict[str, Any] | None
                if VOICE_EDGE_BROWSER_AUTH_ENV_PRIORITY and env_cookies:
                    storage_state = {"cookies": env_cookies, "origins": []}
                elif isinstance(stored_state, dict) and stored_state:
                    storage_state = stored_state
                elif env_cookies:
                    storage_state = {"cookies": env_cookies, "origins": []}
                else:
                    storage_state = None
                browser = cast(Any, browser)
                context = await browser.new_context(
                    locale="zh-CN",
                    timezone_id="Asia/Shanghai",
                    storage_state=storage_state,
                )
                # Do not create a page yet. The binding and init script must be
                # registered on the BrowserContext first, before any document or
                # DeepSeek bundle can capture the native Fetch function.
                _deepseek_log.debug(
                    "browser.context created storage=%s cookies=%d origins=%d",
                    bool(storage_state),
                    len((storage_state or {}).get("cookies", [])),
                    len((storage_state or {}).get("origins", [])),
                )

                def capture_deepseek_dynamic_headers(request):
                    try:
                        if not str(request.url or "").startswith(
                            DEEPSEEK_WEB_BASE_URL + "/api/v0/"
                        ):
                            return
                        value = str(request.headers.get("x-hif-leim") or "").strip()
                        if value:
                            first_capture = not self._live_x_hif_leim
                            self._live_x_hif_leim = value
                            if first_capture:
                                _deepseek_log.debug(
                                    "captured x-hif-leim length=%d", len(value)
                                )
                    except Exception:
                        _deepseek_log.debug(
                            "Failed capturing live DeepSeek headers", exc_info=True
                        )

                context.on("request", capture_deepseek_dynamic_headers)

                def log_deepseek_response(response):
                    try:
                        url = str(response.url or "")
                        if "/api/v0/chat/completion" in url:
                            request_id = self._current_request_id
                            _deepseek_log.info(
                                "completion.response status=%s url_path=%s request=%s",
                                response.status,
                                urllib.parse.urlsplit(url).path,
                                request_id[:8],
                            )
                            if request_id:
                                task = asyncio.create_task(
                                    self._observe_network_completion(
                                        response, request_id
                                    )
                                )
                                self._network_observer_tasks.add(task)
                                task.add_done_callback(self._on_network_observer_done)
                    except Exception:
                        _deepseek_log.debug(
                            "completion.response logging failed", exc_info=True
                        )

                def log_deepseek_request_failed(request):
                    try:
                        url = str(request.url or "")
                        if "/api/v0/chat/completion" in url:
                            _deepseek_log.error(
                                "completion.request_failed failure=%s url_path=%s",
                                request.failure,
                                urllib.parse.urlsplit(url).path,
                            )
                    except Exception:
                        _deepseek_log.debug(
                            "completion.failure logging failed", exc_info=True
                        )

                context.on("response", log_deepseek_response)
                context.on("requestfailed", log_deepseek_request_failed)

                async def persistent_emit(_source, event):
                    del _source
                    item = dict(event or {})
                    request_id = str(item.pop("request_id", ""))
                    with self._emit_queues_lock:
                        target = self._emit_queues.get(request_id)
                    if target is None:
                        _deepseek_log.debug(
                            "emit dropped unknown request=%s type=%s",
                            request_id[:8],
                            item.get("type"),
                        )
                        return
                    event_type = item.get("type")
                    if event_type in {"content", "reasoning"}:
                        content = str(item.get("content") or "")
                        if VE_DEEPSEEK_LOG_STREAM_CHUNKS:
                            _deepseek_log.info(
                                "stream.rx request=%s type=%s chars=%d at=%.6f",
                                request_id[:8],
                                event_type,
                                len(content),
                                time.monotonic(),
                            )
                        self._page_live_request_ids.add(request_id)
                    if event_type in {"meta", "content", "reasoning"}:
                        started_event = self._request_started_events.get(request_id)
                        if started_event is not None:
                            started_event.set()
                    if event_type in {"done", "error"}:
                        finished_event = self._request_finished_events.get(request_id)
                        if finished_event is not None:
                            finished_event.set()
                    if event_type == "meta":
                        queued = self._queue_meta_once(
                            request_id, target, int(item.get("status") or 0)
                        )
                        _deepseek_log.debug(
                            "stream.meta request=%s status=%s queued=%s",
                            request_id[:8],
                            item.get("status"),
                            queued,
                        )
                        return
                    if item.get("type") in {"done", "error"}:
                        _deepseek_log.debug(
                            "emit terminal request=%s type=%s status=%s conversation=%s",
                            request_id[:8],
                            item.get("type"),
                            item.get("status"),
                            item.get("conversation_id"),
                        )
                    try:
                        target.put_nowait(item)
                    except queue.Full:
                        # Never block Playwright or an executor thread. Preserve a
                        # terminal signal by evicting one stale queued delta.
                        if item.get("type") in {"done", "error"}:
                            try:
                                target.get_nowait()
                            except queue.Empty:
                                pass
                            try:
                                target.put_nowait(item)
                            except queue.Full:
                                pass

                await context.expose_binding(self._emit_binding_name, persistent_emit)
                initial_authorization = _deepseek_request_auth()["authorization"]
                init_script = r"""(() => {
                    console.debug('[voice-edge] DeepSeek init script executing');
                    window.__voiceEdgeDeepSeekInitExecuted = true;
                    window.__voiceEdgeDeepSeekInitExecutedAt = Date.now();
                    const emitName = __VOICE_EDGE_EMIT_BINDING__;
                    window.__voiceEdgeDeepSeekAuthorization = __VOICE_EDGE_AUTHORIZATION__;
                    const authorization = String(
                        window.__voiceEdgeDeepSeekAuthorization || ''
                    );
                    const token = authorization.replace(/^Bearer\s+/i, '');
                    if (token) {
                        // DeepSeek's route guard reads the persisted app state before
                        // its first API request. Firefox supplied the bearer token,
                        // but its localStorage snapshot may still contain userToken=null.
                        // Hydrate the same app-state envelope before the SPA boots.
                        localStorage.setItem('userToken', JSON.stringify({
                            value: token,
                            __version: '0'
                        }));
                    }
                    const nativeMethodsKey = '__voiceEdgeDeepSeekNativeXhrMethods';
                    if (!window[nativeMethodsKey]) {
                        Object.defineProperty(window, nativeMethodsKey, {
                            configurable: false,
                            enumerable: false,
                            writable: false,
                            value: Object.freeze({
                                open: XMLHttpRequest.prototype.open,
                                send: XMLHttpRequest.prototype.send,
                                setRequestHeader:
                                    XMLHttpRequest.prototype.setRequestHeader,
                            }),
                        });
                    }
                    const installFetchWrapper = () => {
                        const currentOpen = XMLHttpRequest.prototype.open;
                        const currentSend = XMLHttpRequest.prototype.send;
                        const currentSetHeader = XMLHttpRequest.prototype.setRequestHeader;
                        if (currentOpen && currentSend && currentSetHeader &&
                            currentOpen.__voiceEdgeDeepSeekWrapper === true &&
                            currentSend.__voiceEdgeDeepSeekWrapper === true &&
                            currentSetHeader.__voiceEdgeDeepSeekWrapper === true) {
                            window.__voiceEdgeDeepSeekXhrWrapped = true;
                            return false;
                        }
                        const nativeMethods = window[nativeMethodsKey];
                        const nativeOpen = nativeMethods.open;
                        const nativeSend = nativeMethods.send;
                        const nativeSetHeader = nativeMethods.setRequestHeader;
                        if (typeof nativeOpen !== 'function' ||
                            typeof nativeSend !== 'function' ||
                            typeof nativeSetHeader !== 'function') {
                            throw new Error('DeepSeek native XHR baseline is unavailable');
                        }
                        const parsePacket = (pending, emit, requestId, state, final = false) => {
                            const textOf = value => {
                                if (typeof value === 'string') return value;
                                if (Array.isArray(value)) return value.map(textOf).join('');
                                if (value && typeof value === 'object') {
                                    for (const key of ['content', 'text', 'value']) {
                                        if (key in value) return textOf(value[key]);
                                    }
                                }
                                return '';
                            };
                            const getFragment = index => {
                                const key = String(index);
                                if (!state.fragments[key]) {
                                    state.fragments[key] = {
                                        phase: 'content',
                                        delivered: '',
                                        snapshot: '',
                                        snapshotPending: false,
                                    };
                                }
                                return state.fragments[key];
                            };
                            const emitText = (fragment, text) => {
                                text = String(text || '');
                                if (!text) return;
                                fragment.delivered += text;
                                state.emittedContent = true;
                                emit({request_id: requestId,
                                    type: fragment.phase, content: text});
                            };
                            const rememberSnapshot = fragments => {
                                if (!Array.isArray(fragments)) return;
                                fragments.forEach((item, index) => {
                                    if (!item || typeof item !== 'object') return;
                                    const fragment = getFragment(index);
                                    fragment.phase = String(item.type || '').toUpperCase() === 'THINK'
                                        ? 'reasoning' : 'content';
                                    fragment.snapshot = textOf(item.content);
                                    fragment.snapshotPending = Boolean(fragment.snapshot);
                                });
                            };
                            const emitAppend = (index, value) => {
                                const fragment = getFragment(index);
                                const incoming = textOf(value);
                                if (!incoming) return;

                                // A cumulative snapshot can carry the model's leading
                                // characters that APPEND packets do NOT replay (e.g. the
                                // first "\u4f60\u597d"). Deliver the still-undelivered snapshot
                                // prefix before treating APPEND as live text; the overlap
                                // dedup below removes it if an APPEND does replay it. Without
                                // this, the first content chunk was dropped on the page-live
                                // path while the network fallback preserved it.
                                if (fragment.snapshotPending) {
                                    const snap = String(fragment.snapshot || '');
                                    if (snap.length > fragment.delivered.length &&
                                        snap.startsWith(fragment.delivered)) {
                                        emitText(fragment,
                                            snap.slice(fragment.delivered.length));
                                    }
                                    fragment.snapshotPending = false;
                                }

                                // APPEND is normally a true delta. Only remove an exact overlap
                                // with the already delivered suffix; this handles retransmitted
                                // packets without deleting legitimate repeated words elsewhere.
                                let delta = incoming;
                                let overlap = Math.min(
                                    fragment.delivered.length, delta.length
                                );
                                while (overlap > 0 &&
                                       fragment.delivered.slice(-overlap) !==
                                           delta.slice(0, overlap)) {
                                    overlap -= 1;
                                }
                                if (overlap > 0) delta = delta.slice(overlap);
                                emitText(fragment, delta);
                            };
                            const flushSnapshots = () => {
                                for (const fragment of Object.values(state.fragments)) {
                                    if (!fragment.snapshotPending) continue;
                                    let delta = fragment.snapshot;
                                    if (delta.startsWith(fragment.delivered)) {
                                        delta = delta.slice(fragment.delivered.length);
                                    } else if (fragment.delivered.startsWith(delta)) {
                                        delta = '';
                                    }
                                    fragment.snapshotPending = false;
                                    emitText(fragment, delta);
                                }
                            };
                            let boundary;
                            while ((boundary = pending.indexOf('\n\n')) >= 0) {
                                const part = pending.slice(0, boundary);
                                pending = pending.slice(boundary + 2);
                                for (const line of part.replaceAll('\r', '').split('\n')) {
                                    if (!line.startsWith('data:')) continue;
                                    const raw = line.slice(5).trim();
                                    if (!raw || raw === '[DONE]') continue;
                                    try {
                                        const obj = JSON.parse(raw);
                                        if (!obj || typeof obj !== 'object') continue;
                                        const op = String(obj.o || obj.op || '').toUpperCase();
                                        const explicitParts = Array.isArray(obj.p)
                                            ? obj.p.map(String)
                                            : String(obj.p || '').split(/[./]/).filter(Boolean);
                                        if (explicitParts.length) {
                                            state.activePathParts = explicitParts;
                                        }
                                        const pathParts = explicitParts.length
                                            ? explicitParts : state.activePathParts;
                                        const value = obj.v;

                                        if (value && typeof value === 'object' &&
                                            value.response && typeof value.response === 'object') {
                                            const result = value.response;
                                            if (Number.isInteger(result.message_id)) {
                                                state.messageId = result.message_id;
                                            }
                                            rememberSnapshot(result.fragments);
                                        } else if (value && typeof value === 'object' &&
                                                   Array.isArray(value.fragments)) {
                                            rememberSnapshot(value.fragments);
                                        }

                                        const marker = pathParts.indexOf('fragments');
                                        if (marker >= 0 && marker + 1 < pathParts.length) {
                                            let fragmentIndex = Number(pathParts[marker + 1]);
                                            if (fragmentIndex === -1) {
                                                const indices = Object.keys(state.fragments)
                                                    .map(Number).filter(Number.isFinite);
                                                fragmentIndex = indices.length
                                                    ? Math.max(...indices) : 0;
                                            }
                                            const fragment = getFragment(fragmentIndex);
                                            if (pathParts.at(-1) === 'type' &&
                                                typeof value === 'string') {
                                                fragment.phase = value.toUpperCase() === 'THINK'
                                                    ? 'reasoning' : 'content';
                                            } else if (pathParts.at(-1) === 'content') {
                                                if (op === 'SET') {
                                                    fragment.snapshot = textOf(value);
                                                    fragment.snapshotPending = true;
                                                } else {
                                                    emitAppend(fragmentIndex, value);
                                                }
                                            } else if (value && typeof value === 'object' &&
                                                       'content' in value) {
                                                const kind = String(value.type || '').toUpperCase();
                                                if (kind) fragment.phase = kind === 'THINK'
                                                    ? 'reasoning' : 'content';
                                                emitAppend(fragmentIndex, value.content);
                                            }
                                        }
                                        if (Number.isInteger(obj.message_id)) {
                                            state.messageId = obj.message_id;
                                        }
                                    } catch (error) {
                                        if (!(error instanceof SyntaxError)) {
                                            console.warn('[voice-edge] SSE parse error', error);
                                        }
                                    }
                                }
                            }
                            if (final) flushSnapshots();
                            return pending;
                        };
                        const wrappedOpen = function(method, url) {
                            this.__voiceEdgeUrl = String(url || '');
                            this.__voiceEdgeMethod = String(method || 'GET');
                            return nativeOpen.apply(this, arguments);
                        };
                        const wrappedSetRequestHeader = function(name, value) {
                            // DeepSeek's XHR sets its own Authorization from localStorage userToken;
                            // if missing (e.g. fresh storage_state), inject ours for /api/v0/ calls.
                            try {
                                if (typeof name === 'string' &&
                                    name.toLowerCase() === 'authorization' &&
                                    String(this.__voiceEdgeUrl || '').startsWith('/api/v0/')) {
                                    const auth = String(window.__voiceEdgeDeepSeekAuthorization || '');
                                    if (auth && !value) {
                                        return nativeSetHeader.call(this, name, auth);
                                    }
                                }
                            } catch (_) {}
                            return nativeSetHeader.apply(this, arguments);
                        };
                        const wrappedSend = function(body) {
                            try {
                                const url = String(this.__voiceEdgeUrl || '');
                                const observerOwner =
                                    this.__voiceEdgeDeepSeekObserved !== true;
                                if (url.indexOf('/api/v0/chat/completion') >= 0 &&
                                    observerOwner) {
                                    this.__voiceEdgeDeepSeekObserved = true;
                                    const requestId = String(
                                        window.__voiceEdgeDeepSeekRequestId || ''
                                    );
                                    if (requestId) {
                                        console.debug('[voice-edge] intercepted completion XHR requestId='
                                            + requestId + ' method=' + this.__voiceEdgeMethod);
                                        const emit = window[emitName];
                                        const state = {
                                            phase: 'content',
                                            messageId: null,
                                            activePathParts: [],
                                            fragments: Object.create(null),
                                            pending: '',
                                            receivedBytes: false,
                                            emittedContent: false,
                                            done: false,
                                        };
                                        const flush = () => {
                                            try {
                                                if (state.done) return;
                                                const full = this.responseText || '';
                                                const delta = full.slice(
                                                    Math.min(full.length, state.consumedLen || 0)
                                                );
                                                state.consumedLen = full.length;
                                                if (delta) {
                                                    state.pending += delta;
                                                    if (!state.receivedBytes) {
                                                        state.receivedBytes = true;
                                                        emit({request_id: requestId,
                                                            type: 'meta', status: this.status});
                                                    }
                                                    state.pending = parsePacket(
                                                        state.pending, emit, requestId, state
                                                    );
                                                }
                                            } catch (error) {
                                                console.warn('[voice-edge] XHR flush error', error);
                                            }
                                        };
                                        this.addEventListener('progress', flush);
                                        this.addEventListener('load', () => {
                                            try {
                                                flush();
                                                if (state.pending.trim()) {
                                                    state.pending = parsePacket(
                                                        state.pending + '\n\n', emit, requestId, state, true
                                                    );
                                                }
                                                state.done = true;
                                                if (state.emittedContent) {
                                                    emit({request_id: requestId, type: 'done',
                                                        message_id: state.messageId,
                                                        conversation_id: location.pathname.split('/').pop() || ''});
                                                    if (window.__voiceEdgeDeepSeekRequestId === requestId) {
                                                        window.__voiceEdgeDeepSeekRequestId = '';
                                                    }
                                                } else {
                                                    console.warn(
                                                        '[voice-edge] XHR completed without parsed model text; preserving fallback',
                                                        {requestId, pendingChars: state.pending.length}
                                                    );
                                                }
                                            } catch (error) {
                                                console.warn('[voice-edge] XHR load error', error);
                                            }
                                        });
                                        this.addEventListener('error', () => {
                                            try {
                                                state.done = true;
                                                emit({request_id: requestId, type: 'error',
                                                    status: 0, message: 'XHR network error'});
                                                if (window.__voiceEdgeDeepSeekRequestId === requestId) {
                                                    window.__voiceEdgeDeepSeekRequestId = '';
                                                }
                                            } catch (_) {}
                                        });
                                        this.addEventListener('abort', () => {
                                            try {
                                                state.done = true;
                                                emit({request_id: requestId, type: 'error',
                                                    status: 0, message: 'XHR aborted'});
                                                if (window.__voiceEdgeDeepSeekRequestId === requestId) {
                                                    window.__voiceEdgeDeepSeekRequestId = '';
                                                }
                                            } catch (_) {}
                                        });
                                    }
                                }
                            } catch (error) {
                                console.warn('[voice-edge] XHR send hook error', error);
                            }
                            return nativeSend.apply(this, arguments);
                        };
                        Object.defineProperty(wrappedOpen, '__voiceEdgeDeepSeekWrapper', {value: true});
                        Object.defineProperty(wrappedSend, '__voiceEdgeDeepSeekWrapper', {value: true});
                        Object.defineProperty(wrappedSetRequestHeader,
                            '__voiceEdgeDeepSeekWrapper', {value: true});
                        XMLHttpRequest.prototype.open = wrappedOpen;
                        XMLHttpRequest.prototype.send = wrappedSend;
                        XMLHttpRequest.prototype.setRequestHeader = wrappedSetRequestHeader;
                        window.__voiceEdgeDeepSeekXhrWrapped = true;
                        console.debug(
                            '[voice-edge] DeepSeek XHR wrapper installed',
                            location.href
                        );
                        return true;
                    };
                    window.__voiceEdgeDeepSeekInstallFetch = installFetchWrapper;
                    installFetchWrapper();
                })()""".replace(
                    "__VOICE_EDGE_EMIT_BINDING__",
                    json.dumps(self._emit_binding_name),
                ).replace(
                    "__VOICE_EDGE_AUTHORIZATION__",
                    json.dumps(initial_authorization),
                )
                await context.add_init_script(script=init_script)
                page = await context.new_page()
                if VE_DEEPSEEK_LOG_PAGE_CONSOLE:
                    page.on(
                        "console",
                        lambda msg: _deepseek_log.debug(
                            "page.console type=%s text=%s", msg.type, msg.text
                        ),
                    )
                page.on(
                    "pageerror",
                    lambda exc: _deepseek_log.warning("page.error %s", exc),
                )
                page.on(
                    "crash",
                    lambda: _deepseek_log.error("page.crash url=%s", page.url),
                )
                await page.goto(
                    DEEPSEEK_WEB_BASE_URL + "/",
                    wait_until="domcontentloaded",
                    timeout=60000,
                )
                fetch_probe = await page.evaluate(
                    """() => ({
                        initExecuted: Boolean(window.__voiceEdgeDeepSeekInitExecuted),
                        xhrWrapped: Boolean(XMLHttpRequest.prototype.open && XMLHttpRequest.prototype.send &&
                            XMLHttpRequest.prototype.setRequestHeader &&
                            XMLHttpRequest.prototype.open.__voiceEdgeDeepSeekWrapper === true &&
                            XMLHttpRequest.prototype.send.__voiceEdgeDeepSeekWrapper === true &&
                            XMLHttpRequest.prototype.setRequestHeader.__voiceEdgeDeepSeekWrapper === true),
                        page: location.href,
                    })"""
                )
                _deepseek_log.debug(
                    "xhr.probe.startup %s",
                    json.dumps(fetch_probe, ensure_ascii=False),
                )
                if not fetch_probe.get("initExecuted"):
                    raise RuntimeError("DeepSeek init script did not execute")
                if not fetch_probe.get("xhrWrapped"):
                    _deepseek_log.debug("xhr wrapper will be repaired before submit")
            except BaseException:
                if context is not None:
                    try:
                        await context.close()
                    except BaseException:
                        pass
                try:
                    await cm.__aexit__(None, None, None)
                except BaseException:
                    pass
                raise
            self._browser_cm = cm
            self._browser = browser
            self._context = context
            self._page = page
            self._request_lock = asyncio.Lock()
            _deepseek_log.info(
                "DeepSeek persistent browser ready: headless=%s storage=%s",
                DEEPSEEK_BROWSER_HEADLESS,
                bool(storage_state),
            )

    async def _page_request(
        self, method: str, path: str, body=None, pow_header: str = ""
    ) -> dict:
        page = self._page
        if page is None:
            raise RuntimeError("DeepSeek browser page is not initialized")
        authorization = _deepseek_request_auth()["authorization"]
        _auth_log.debug(
            "Auth sync page_request begin method=%s path=%s auth=%s hif=%s",
            method,
            path,
            bool(authorization),
            bool(self._live_x_hif_leim),
        )
        await page.evaluate(
            "authorization => { window.__voiceEdgeDeepSeekAuthorization = authorization; }",
            authorization,
        )
        result = await page.evaluate(
            r"""async (args) => {
            try {
                const headers={'Accept':'application/json, text/plain, */*','Content-Type':'application/json','x-client-bundle-id':'com.deepseek.chat','x-client-platform':'web','x-client-version':args.clientVersion,'x-client-locale':args.clientLocale,'x-client-timezone-offset':args.timezoneOffset};
                if(args.authorization) headers['authorization']=args.authorization;
                if(args.xHifLeim) headers['x-hif-leim']=args.xHifLeim;
                if(args.pow) headers['X-DS-PoW-Response']=args.pow;
                const response=await fetch(args.url,{method:args.method,headers,credentials:'include',body:args.body===null?undefined:JSON.stringify(args.body)});
                return {status:response.status,body:await response.text()};
            } catch(error) { return {status:0,body:String(error)}; }
        }""",
            {
                "url": DEEPSEEK_WEB_BASE_URL + path,
                "method": method,
                "body": body,
                "pow": pow_header,
                "authorization": authorization,
                "xHifLeim": self._live_x_hif_leim,
                "clientVersion": DEEPSEEK_CLIENT_VERSION,
                "clientLocale": DEEPSEEK_CLIENT_LOCALE,
                "timezoneOffset": DEEPSEEK_CLIENT_TIMEZONE_OFFSET,
            },
        )
        body_text = str(result.get("body") or "")
        try:
            body_summary = json.loads(body_text)
            if isinstance(body_summary, dict):
                data = body_summary.get("data")
                if isinstance(data, dict) and isinstance(data.get("biz_data"), dict):
                    data["biz_data"] = {"present": True}
            body_preview = json.dumps(body_summary, ensure_ascii=False)[:240]
        except Exception:
            body_preview = "<non-json body length=%d>" % len(body_text)
        _deepseek_log.debug(
            "page_request end method=%s path=%s status=%s body_summary=%s",
            method,
            path,
            result.get("status"),
            body_preview,
        )
        return result

    async def _ensure_logged_in(self):
        """Authenticate first; DeepSeek has no anonymous chat application."""
        deadline = time.monotonic() + DEEPSEEK_BROWSER_LOGIN_TIMEOUT
        attempt = 0
        while True:
            attempt += 1
            page = self._page
            if page is None:
                raise RuntimeError("DeepSeek browser page is not initialized")
            result = await self._page_request("GET", "/api/v0/users/current")
            authenticated = False
            if int(result.get("status", 0)) == 200:
                try:
                    root = json.loads(result["body"])
                except (json.JSONDecodeError, TypeError, KeyError):
                    root = {}
                authenticated = int(root.get("code", -1)) == 0
            _auth_log.debug(
                "Auth sync login.check attempt=%d status=%s authenticated=%s url=%s",
                attempt,
                result.get("status"),
                authenticated,
                page.url,
            )
            if authenticated:
                context = self._context
                if context is None:
                    raise RuntimeError("DeepSeek browser context is unavailable")
                _browser_state_update(
                    "deepseek", "auth", {"storage_state": await context.storage_state()}
                )
                current_path = urllib.parse.urlsplit(str(page.url or "")).path
                if not (
                    current_path.rstrip("/") in {"", "/"}
                    or current_path.startswith("/a/chat/s/")
                ):
                    # DeepSeek's authenticated application lands at the origin
                    # root. There is no /chat/ route. Only navigate to / after
                    # /users/current has positively authenticated the account.
                    await page.goto(
                        DEEPSEEK_AUTHENTICATED_ROOT_URL,
                        wait_until="domcontentloaded",
                        timeout=60000,
                    )
                    final_path = urllib.parse.urlsplit(str(page.url or "")).path.rstrip(
                        "/"
                    )
                    if final_path == "/sign_in":
                        authorization = _deepseek_request_auth()["authorization"]
                        token = re.sub(r"^Bearer\s+", "", authorization, flags=re.I)
                        if token:
                            await page.evaluate(
                                """token => {
                                    window.__voiceEdgeDeepSeekAuthorization = 'Bearer ' + token;
                                    localStorage.setItem('userToken', JSON.stringify({
                                        value: token, __version: '0'
                                    }));
                                }""",
                                token,
                            )
                            _auth_log.warning(
                                "Auth sync login API authenticated but SPA route guard remained on /sign_in; hydrated userToken and retrying"
                            )
                            await page.reload(
                                wait_until="domcontentloaded", timeout=60000
                            )
                            await page.goto(
                                DEEPSEEK_AUTHENTICATED_ROOT_URL,
                                wait_until="domcontentloaded",
                                timeout=60000,
                            )
                            final_path = urllib.parse.urlsplit(
                                str(page.url or "")
                            ).path.rstrip("/")
                        if final_path in {"", "/"} or final_path.startswith(
                            "/a/chat/s/"
                        ):
                            return
                        authenticated = False
                    elif final_path in {"", "/"} or final_path.startswith("/a/chat/s/"):
                        return
                    else:
                        raise RuntimeError(
                            "DeepSeek authenticated landing path is unexpected: "
                            f"{final_path!r}"
                        )
                else:
                    return
            if not authenticated and (
                DEEPSEEK_BROWSER_HEADLESS or time.monotonic() >= deadline
            ):
                _notify_deepseek_auth_required(int(result.get("status", 0)) or 401)
                raise RuntimeError(
                    "DeepSeek login is required; open /sign_in in Firefox, complete login, then retry"
                )
            await asyncio.sleep(1.0)

    async def _set_deepseek_spa_path(self, session_id: str) -> str:
        """Set the visible DeepSeek SPA route so browser fetch derives the real Referer."""
        page = self._page
        if page is None:
            raise RuntimeError("DeepSeek browser page is not initialized")
        value = str(session_id or "").strip()
        if not value:
            raise ValueError("DeepSeek session ID is empty")
        expected_path = "/a/chat/s/" + urllib.parse.quote(value, safe="")
        actual_path = await page.evaluate(
            """(targetPath) => {
                const target = new URL(targetPath, window.location.origin);
                history.replaceState(history.state, '', target.href);
                return window.location.pathname;
            }""",
            expected_path,
        )
        normalized_actual = str(actual_path or "").rstrip("/") or "/"
        normalized_expected = expected_path.rstrip("/") or "/"
        if normalized_actual != normalized_expected:
            raise RuntimeError(
                "DeepSeek SPA path update failed: "
                f"actual={normalized_actual!r} expected={normalized_expected!r}"
            )
        _deepseek_log.debug(
            "[Debug] DeepSeek SPA route updated without navigation path=%s",
            normalized_actual,
        )
        return normalized_actual

    async def _assert_deepseek_session_referer(self, session_id: str) -> None:
        """Verify the document URL that page-context fetch will use as Referer."""
        page = self._page
        if page is None:
            raise RuntimeError("DeepSeek browser page is not initialized")
        expected_path = "/a/chat/s/" + urllib.parse.quote(
            str(session_id or "").strip(), safe=""
        )
        actual = await page.evaluate("() => window.location.pathname")
        if (str(actual or "").rstrip("/") or "/") != expected_path.rstrip("/"):
            raise RuntimeError(
                "DeepSeek completion Referer route is not prepared: "
                f"actual={actual!r} expected={expected_path!r}"
            )

    async def _create_session(self) -> DeepSeekConversationState:
        # Session creation is authenticated but not PoW-protected in the current web flow.
        result = await self._page_request(
            "POST",
            "/api/v0/chat_session/create",
            {},
        )
        if int(result.get("status", 0)) != 200:
            raise RuntimeError(
                f"DeepSeek session create HTTP {result.get('status')}: {str(result.get('body', ''))[:300]}"
            )
        root = json.loads(result["body"])
        biz = root.get("data", {}).get("biz_data", {})
        session_id = str(
            biz.get("id") or (biz.get("chat_session") or {}).get("id") or ""
        ).strip()
        if not session_id:
            raise RuntimeError("DeepSeek session create returned no id")
        state = DeepSeekConversationState(session_id=session_id)
        with self._conversation_lock:
            self._conversations[session_id] = state
        # The real web client stays on /a/chat/s/<id>. Updating history rather
        # than navigating avoids duplicate document/API loading while ensuring
        # subsequent page-context fetch requests derive the correct Referer.
        await self._set_deepseek_spa_path(session_id)
        return state

    async def _select_model_type(self, model_type: str) -> None:
        page = self._page
        if page is None:
            raise RuntimeError("DeepSeek browser page is not initialized")
        value = str(model_type or "default").strip().lower()
        if value not in {"default", "expert", "vision"}:
            raise ValueError(f"Unsupported DeepSeek model type: {value}")
        locator = page.locator(f'[role="radio"][data-model-type="{value}"]').first
        await locator.wait_for(state="visible", timeout=10000)
        if await locator.get_attribute("aria-checked") != "true":
            await locator.click()
            await page.wait_for_function(
                """modelType => document.querySelector(
                    `[role="radio"][data-model-type="${modelType}"]`
                )?.getAttribute('aria-checked') === 'true'""",
                arg=value,
                timeout=5000,
            )

    async def _set_native_toggle(self, label: str, enabled: bool) -> None:
        page = self._page
        if page is None:
            raise RuntimeError("DeepSeek browser page is not initialized")
        # Current DeepSeek markup places the label either directly in the
        # aria-pressed element or in an arbitrary descendant, not necessarily a
        # span. Locate by normalized full text and then choose a visible match.
        candidates = page.locator("[aria-pressed]").filter(has_text=label)
        try:
            await candidates.first.wait_for(state="visible", timeout=10000)
        except Exception:
            # Some modes intentionally omit a capability control. If the caller
            # requests the disabled/default state, absence is already satisfied.
            if not enabled:
                _deepseek_log.debug(
                    "chat.toggle absent label=%s requested=False; treating as disabled",
                    label,
                )
                return
            raise RuntimeError(f"DeepSeek toggle is not visible: {label}") from None
        locator = None
        for index in range(await candidates.count()):
            candidate = candidates.nth(index)
            if await candidate.is_visible():
                text = " ".join((await candidate.inner_text()).split())
                if label in text:
                    locator = candidate
                    break
        if locator is None:
            raise RuntimeError(f"DeepSeek toggle is not visible: {label}")
        current = await locator.get_attribute("aria-pressed") == "true"
        _deepseek_log.debug(
            "chat.toggle label=%s current=%s requested=%s",
            label,
            current,
            bool(enabled),
        )
        if current != bool(enabled):
            expected = "true" if enabled else "false"

            # Playwright's actionability click can occasionally hang after it has
            # already scrolled and issued the click, especially while DeepSeek is
            # re-rendering the toggle. Use a DOM click first, then verify state.
            # If React ignored it, retry once with a short forced Playwright click.
            await locator.evaluate("element => element.click()")
            try:
                await page.wait_for_function(
                    """args => [...document.querySelectorAll('[aria-pressed]')].some(
                        item => String(item.textContent || '').trim().includes(args[0]) &&
                                item.getAttribute('aria-pressed') === args[1]
                    )""",
                    arg=[label, expected],
                    timeout=3000,
                )
            except Exception:
                # Re-resolve because the DOM click may have replaced the node.
                retry = page.locator("[aria-pressed]").filter(has_text=label).first
                await retry.click(force=True, timeout=5000)
                try:
                    await page.wait_for_function(
                        """args => [...document.querySelectorAll('[aria-pressed]')].some(
                            item => String(item.textContent || '').trim().includes(args[0]) &&
                                    item.getAttribute('aria-pressed') === args[1]
                        )""",
                        arg=[label, expected],
                        timeout=5000,
                    )
                except Exception:
                    actual = await retry.get_attribute("aria-pressed")
                    raise RuntimeError(
                        f"DeepSeek toggle did not change: {label} "
                        f"expected={expected} actual={actual}"
                    ) from None

    async def _native_upload_attachments(
        self, images: list[dict], files: list[dict]
    ) -> None:
        page = self._page
        if page is None:
            raise RuntimeError("DeepSeek browser page is not initialized")
        attachments = [*files, *images]
        if not attachments:
            return
        file_input = page.locator('input[type="file"][multiple]').first
        await file_input.wait_for(state="attached", timeout=10000)
        payloads = []
        for item in attachments:
            data = item.get("data")
            if not isinstance(data, bytes):
                raise TypeError("DeepSeek attachment data must be bytes")
            payloads.append(
                {
                    "name": str(item["filename"]),
                    "mimeType": str(
                        item.get("content_type") or "application/octet-stream"
                    ),
                    "buffer": data,
                }
            )
        upload_count = 0
        upload_error: list[str] = []
        uploads_complete = asyncio.Event()

        def observe_upload(response) -> None:
            nonlocal upload_count
            if "/api/v0/file/upload_file" not in str(response.url):
                return
            upload_count += 1
            if int(response.status) != 200:
                upload_error.append(f"HTTP {response.status}")
            if upload_count >= len(attachments):
                uploads_complete.set()

        page.on("response", observe_upload)
        try:
            await file_input.set_input_files(payloads)
            try:
                await asyncio.wait_for(
                    uploads_complete.wait(),
                    timeout=DEEPSEEK_FILE_PARSE_TIMEOUT,
                )
            except TimeoutError as exc:
                raise TimeoutError(
                    "DeepSeek native attachment upload timed out"
                ) from exc
            if upload_error:
                raise RuntimeError(
                    "DeepSeek native attachment upload failed: "
                    + ", ".join(upload_error)
                )
            # Yield once so the web app can commit upload responses and chips.
            await asyncio.sleep(0)
        finally:
            page.remove_listener("response", observe_upload)

    async def _native_submit_prompt(self, prompt: str) -> None:
        page = self._page
        if page is None:
            raise RuntimeError("DeepSeek browser page is not initialized")
        result = await page.evaluate(
            r"""(text) => {
            const visible = element => {
                const style = getComputedStyle(element);
                const box = element.getBoundingClientRect();
                return style.visibility !== 'hidden' && style.display !== 'none' &&
                    box.width > 0 && box.height > 0;
            };
            const candidates = [
                ...document.querySelectorAll('textarea'),
                ...document.querySelectorAll('[contenteditable="true"]'),
                ...document.querySelectorAll('[role="textbox"]'),
            ].filter(visible);
            const input = candidates.find(element =>
                !element.disabled && element.getAttribute('aria-disabled') !== 'true'
            );
            if (!input) return {ok:false, error:'DeepSeek prompt editor was not found'};
            input.focus();
            if (input instanceof HTMLTextAreaElement || input instanceof HTMLInputElement) {
                const setter = Object.getOwnPropertyDescriptor(
                    Object.getPrototypeOf(input), 'value'
                )?.set;
                if (setter) setter.call(input, text); else input.value = text;
                input.dispatchEvent(new Event('input', {bubbles:true}));
                input.dispatchEvent(new Event('change', {bubbles:true}));
            } else {
                input.textContent = text;
                input.dispatchEvent(new InputEvent('input', {
                    bubbles:true, inputType:'insertText', data:text
                }));
            }
            return {ok:true, tag:input.tagName, path:location.pathname};
        }""",
            prompt,
        )
        if not isinstance(result, dict) or not result.get("ok"):
            raise RuntimeError(
                str((result or {}).get("error") or "DeepSeek prompt submission failed")
            )
        await page.keyboard.press("Enter")

    async def _chat_stream(
        self,
        prompt: str,
        session_id: str,
        thinking: bool,
        search: bool,
        model_type: str,
        images: list[dict],
        files: list[dict],
        output_queue,
    ):
        _deepseek_log.info(
            "chat.begin model_type=%s session=%s thinking=%s search=%s images=%d files=%d prompt_chars=%d",
            model_type,
            (session_id or "")[:12],
            thinking,
            search,
            len(images),
            len(files),
            len(prompt),
        )
        await self._initialize()
        if self._request_lock is None:
            self._request_lock = asyncio.Lock()
        async with self._request_lock:
            await self._ensure_logged_in()
            page = self._page
            if page is None:
                raise RuntimeError("DeepSeek browser page is not initialized")
            requested_session = str(session_id or "").strip()
            if requested_session:
                target = (
                    DEEPSEEK_WEB_BASE_URL
                    + "/a/chat/s/"
                    + urllib.parse.quote(requested_session, safe="")
                )
                current_path = urllib.parse.urlsplit(str(page.url or "")).path.rstrip(
                    "/"
                )
                expected_path = "/a/chat/s/" + requested_session
                if current_path != expected_path.rstrip("/"):
                    await page.goto(
                        target, wait_until="domcontentloaded", timeout=60000
                    )
            else:
                current_path = urllib.parse.urlsplit(str(page.url or "")).path
                if current_path.startswith("/a/chat/s/"):
                    await page.goto(
                        DEEPSEEK_AUTHENTICATED_ROOT_URL,
                        wait_until="domcontentloaded",
                        timeout=60000,
                    )
            _deepseek_log.debug(
                "chat.page_ready url=%s requested_session=%s",
                page.url,
                requested_session[:12],
            )
            # domcontentloaded can fire before DeepSeek's lazy route chunk mounts
            # the composer. Do not inspect toggles or submit until a visible
            # textarea exists. A route URL alone is not evidence that the SPA is ready.
            try:
                await page.locator("textarea:visible").first.wait_for(
                    state="visible", timeout=30000
                )
            except Exception:
                readiness = await page.evaluate(
                    """() => ({
                        path: location.pathname,
                        ready: document.readyState,
                        textareas: document.querySelectorAll('textarea').length,
                        scripts: [...document.scripts].map(s => s.src).filter(Boolean).slice(-12),
                        body_chars: String(document.body?.innerText || '').length
                    })"""
                )
                _deepseek_log.warning(
                    "chat.composer not mounted after navigation; reloading once diagnostics=%s",
                    readiness,
                )
                await page.reload(wait_until="domcontentloaded", timeout=60000)
                await page.locator("textarea:visible").first.wait_for(
                    state="visible", timeout=30000
                )
            _deepseek_log.debug(
                "chat.composer_ready path=%s",
                urllib.parse.urlsplit(str(page.url or "")).path,
            )
            if requested_session:
                # A deleted/invalid DeepSeek conversation is bounced to the site
                # root ("/"). That redirect (not any toast such as "该对话不存在")
                # is the reliable, language-independent stale signal. Landing on a
                # different specific route is a real navigation bug, not stale.
                settled_path = urllib.parse.urlsplit(str(page.url or "")).path.rstrip(
                    "/"
                )
                expected_session_path = ("/a/chat/s/" + requested_session).rstrip("/")
                if (
                    settled_path != expected_session_path
                    and _browser_nav_landed_on_root(settled_path)
                ):
                    _deepseek_log.warning(
                        "chat.stale_conversation session=%s settled_path=%s",
                        requested_session[:12],
                        settled_path or "/",
                    )
                    # Emit a deterministic stale signal onto the shared queue so
                    # the HTTP recovery gate clears the id and starts a fresh
                    # conversation exactly once. Return before any submit so the
                    # prompt is never silently sent to a new chat.
                    await asyncio.to_thread(
                        output_queue.put,
                        {
                            "type": "error",
                            "error_type": "deepseek_stale_conversation",
                            "retryable": False,
                            "stale_conversation": True,
                            "message": (
                                "DeepSeek conversation no longer exists; the "
                                "page was redirected to the site root."
                            ),
                        },
                    )
                    return
                # Existing DeepSeek conversations have an immutable model mode and
                # normally do not render the new-chat radio group. The HTTP adapter
                # has already validated the requested session-to-model mapping.
                _deepseek_log.debug(
                    "chat.model_selection skipped for existing session type=%s session=%s",
                    model_type,
                    requested_session[:12],
                )
            else:
                await self._select_model_type(model_type)
                _deepseek_log.debug("chat.model_selected type=%s", model_type)
            try:
                await self._set_native_toggle("深度思考", thinking)
                if model_type == "default":
                    await self._set_native_toggle("智能搜索", search)
            except Exception:
                diagnostics = await page.evaluate(
                    """() => ({
                        path: location.pathname,
                        ready: document.readyState,
                        textareas: document.querySelectorAll('textarea').length,
                        editors: document.querySelectorAll('[contenteditable="true"], [role="textbox"]').length,
                        radios: document.querySelectorAll('[role="radio"][data-model-type]').length,
                        toggles: [...document.querySelectorAll('[aria-pressed]')].map(
                            item => String(item.textContent || '').trim().slice(0, 80)
                        ).slice(0, 20)
                    })"""
                )
                _deepseek_log.exception(
                    "chat.composer_controls_failed diagnostics=%s", diagnostics
                )
                raise
            if model_type != "default" and search:
                raise ValueError(
                    "DeepSeek intelligent search is available only in default mode"
                )
            await self._native_upload_attachments(images, files)
            request_id = uuid.uuid4().hex
            self._current_request_id = request_id
            started_event = asyncio.Event()
            finished_event = asyncio.Event()
            self._request_started_events[request_id] = started_event
            self._request_finished_events[request_id] = finished_event
            with self._emit_queues_lock:
                self._emit_queues[request_id] = output_queue
            self._page_live_request_ids.discard(request_id)
            await page.evaluate(
                "requestId => { window.__voiceEdgeDeepSeekRequestId = requestId; }",
                request_id,
            )
            try:
                fetch_probe = await page.evaluate(
                    """() => {
                        const completeBeforeRepair = Boolean(
                            XMLHttpRequest.prototype.open &&
                            XMLHttpRequest.prototype.send &&
                            XMLHttpRequest.prototype.setRequestHeader &&
                            XMLHttpRequest.prototype.open.__voiceEdgeDeepSeekWrapper === true &&
                            XMLHttpRequest.prototype.send.__voiceEdgeDeepSeekWrapper === true &&
                            XMLHttpRequest.prototype.setRequestHeader.__voiceEdgeDeepSeekWrapper === true
                        );
                        const repaired = typeof window.__voiceEdgeDeepSeekInstallFetch === 'function'
                            ? window.__voiceEdgeDeepSeekInstallFetch()
                            : false;
                        return {
                            initExecuted: Boolean(window.__voiceEdgeDeepSeekInitExecuted),
                            completeBeforeRepair,
                            repaired,
                            completeAfterRepair: Boolean(XMLHttpRequest.prototype.open && XMLHttpRequest.prototype.send &&
                                XMLHttpRequest.prototype.setRequestHeader &&
                                XMLHttpRequest.prototype.open.__voiceEdgeDeepSeekWrapper === true &&
                                XMLHttpRequest.prototype.send.__voiceEdgeDeepSeekWrapper === true &&
                                XMLHttpRequest.prototype.setRequestHeader.__voiceEdgeDeepSeekWrapper === true),
                            requestId: window.__voiceEdgeDeepSeekRequestId || '',
                            page: location.href,
                        };
                    }"""
                )
                _deepseek_log.debug(
                    "xhr.probe.submit %s",
                    json.dumps(fetch_probe, ensure_ascii=False),
                )
                if not fetch_probe.get("completeAfterRepair"):
                    raise RuntimeError(
                        "DeepSeek XHR wrapper repair failed before submit"
                    )
                _deepseek_log.debug("chat.submit request=%s", request_id[:8])
                await self._native_submit_prompt(prompt)
                _deepseek_log.debug("chat.submit_pressed request=%s", request_id[:8])
                try:
                    await asyncio.wait_for(
                        started_event.wait(),
                        timeout=DEEPSEEK_BROWSER_FIRST_EVENT_TIMEOUT,
                    )
                except asyncio.TimeoutError:
                    marker = await page.evaluate(
                        "() => window.__voiceEdgeDeepSeekRequestId || ''"
                    )
                    _deepseek_log.error(
                        "chat.first_event_timeout request=%s marker=%s url=%s",
                        request_id[:8],
                        str(marker)[:8],
                        page.url,
                    )
                    raise TimeoutError(
                        "DeepSeek web application did not issue a completion request"
                    ) from None
                # Never infer lifecycle from Queue.empty(): the HTTP adapter drains
                # that queue concurrently. Wait on a private terminal event instead.
                try:
                    await asyncio.wait_for(
                        finished_event.wait(),
                        timeout=DEEPSEEK_BROWSER_IDLE_TIMEOUT,
                    )
                except asyncio.TimeoutError:
                    _deepseek_log.error(
                        "chat.terminal_timeout request=%s timeout=%.1f",
                        request_id[:8],
                        DEEPSEEK_BROWSER_IDLE_TIMEOUT,
                    )
                    raise TimeoutError(
                        "DeepSeek stream did not emit a terminal event"
                    ) from None
            finally:
                _shutdown_log.debug("chat.cleanup request=%s", request_id[:8])
                try:
                    await page.evaluate(
                        "requestId => { if (window.__voiceEdgeDeepSeekRequestId === requestId) window.__voiceEdgeDeepSeekRequestId = ''; }",
                        request_id,
                    )
                except BaseException:
                    pass
                if self._current_request_id == request_id:
                    self._current_request_id = ""
                self._request_started_events.pop(request_id, None)
                self._request_finished_events.pop(request_id, None)
                with self._emit_queues_lock:
                    self._emit_queues.pop(request_id, None)
                    self._request_meta_emitted.discard(request_id)
                self._page_live_request_ids.discard(request_id)

    async def _apply_auth_cookies(self, cookies: list[dict]) -> bool:
        context = self._context
        if context is None:
            return False
        await context.add_cookies(cookies)
        page = self._page
        if page is None:
            return False
        if self._request_lock is None:
            self._request_lock = asyncio.Lock()
        async with self._request_lock:
            authorization = _deepseek_request_auth()["authorization"]
            await page.evaluate(
                r"""authorization => {
                    window.__voiceEdgeDeepSeekAuthorization = authorization;
                    const token = String(authorization || '').replace(/^Bearer\s+/i, '');
                    if (token) {
                        localStorage.setItem('userToken', JSON.stringify({
                            value: token, __version: '0'
                        }));
                    }
                }""",
                authorization,
            )
            _auth_log.debug(
                "Auth sync apply cookies=%d auth=%s", len(cookies), bool(authorization)
            )
            await page.goto(
                DEEPSEEK_WEB_BASE_URL + "/",
                wait_until="domcontentloaded",
                timeout=60000,
            )
            result = await self._page_request("GET", "/api/v0/users/current")
            if int(result.get("status", 0)) != 200:
                return False
            try:
                root = json.loads(result.get("body") or "{}")
            except (json.JSONDecodeError, TypeError):
                return False
            if int(root.get("code", -1)) != 0:
                return False
            current_state = await context.storage_state()
            _browser_state_update("deepseek", "auth", {"storage_state": current_state})
            return True

    def apply_conversation_snapshot(self, message: dict) -> dict:
        session_id = str(message.get("conversation_id") or "").strip()
        model_type = str(message.get("model_type") or "").strip().lower()
        if not session_id:
            raise ValueError("DeepSeek conversation snapshot requires conversation_id")
        if model_type not in {"default", "expert", "vision"}:
            raise ValueError("DeepSeek conversation snapshot has invalid model_type")
        _deepseek_http_set_last_session(session_id, model_type)
        return {
            "type": "CONVERSATION_APPLIED",
            "provider": "deepseek",
            "success": True,
            "conversation_id": session_id,
            "model_type": model_type,
        }

    def apply_auth_snapshot(self, message: dict) -> dict:
        raw_cookies = message.get("cookies")
        authorization = str(message.get("authorization") or "").strip()
        x_hif_leim = str(message.get("x_hif_leim") or "").strip()
        if x_hif_leim:
            self._live_x_hif_leim = x_hif_leim
        if not isinstance(raw_cookies, list) or not raw_cookies:
            raise ValueError("DeepSeek AUTH_SNAPSHOT requires cookies[]")
        if not authorization.lower().startswith("bearer "):
            raise ValueError(
                "DeepSeek AUTH_SNAPSHOT requires a Bearer authorization header"
            )
        cookies: list[dict] = []
        for raw in raw_cookies:
            if not isinstance(raw, dict):
                continue
            name = str(raw.get("name") or "").strip()
            value = str(raw.get("value") or "")
            domain = str(raw.get("domain") or "").strip().lower()
            if (
                not name
                or not value
                or not (domain == "deepseek.com" or domain.endswith(".deepseek.com"))
            ):
                continue
            item = {
                "name": name,
                "value": value,
                "domain": domain,
                "path": str(raw.get("path") or "/"),
                "secure": bool(raw.get("secure", True)),
                "httpOnly": bool(raw.get("httpOnly", False)),
            }
            same_site = str(raw.get("sameSite") or "").strip().lower()
            if same_site in {"strict", "lax", "none"}:
                item["sameSite"] = same_site.title()
            expires = raw.get("expirationDate")
            if expires is not None and not bool(raw.get("session", False)):
                try:
                    expires = float(expires)
                    if expires > time.time():
                        item["expires"] = expires
                except (TypeError, ValueError):
                    pass
            cookies.append(item)
        if not cookies:
            raise ValueError(
                "DeepSeek AUTH_SNAPSHOT contains no valid deepseek.com cookies"
            )
        state = {"cookies": cookies, "origins": []}
        _browser_state_update(
            "deepseek",
            "auth",
            {
                "storage_state": state,
                "authorization": authorization,
            },
        )
        validated = False
        loop = self._loop
        if loop is not None and loop.is_running() and self._context is not None:
            future = asyncio.run_coroutine_threadsafe(
                self._apply_auth_cookies(cookies), loop
            )
            try:
                validated = bool(future.result(timeout=30))
            except Exception:
                validated = False
        return {
            "type": "AUTH_APPLIED",
            "provider": "deepseek",
            "success": True,
            "validated": validated,
            "cookie_count": len(cookies),
            "restart_required": not validated,
        }

    def submit_chat_stream(
        self,
        prompt: str,
        session_id: str = "",
        *,
        thinking=False,
        search=False,
        model_type="default",
        images=None,
        files=None,
    ):
        self._ensure_loop()
        output_queue = queue.Queue(maxsize=4096)
        loop = self._loop
        if loop is None:
            raise RuntimeError("DeepSeek browser event loop is not initialized")
        future = asyncio.run_coroutine_threadsafe(
            self._chat_stream(
                prompt,
                session_id,
                thinking,
                search,
                model_type,
                list(images or []),
                list(files or []),
                output_queue,
            ),
            loop,
        )
        with self._active_lock:
            self._active_futures.add(future)

        def forget_future(done_future):
            with self._active_lock:
                self._active_futures.discard(done_future)

        future.add_done_callback(forget_future)
        return future, output_queue

    def _on_network_observer_done(self, task: asyncio.Task[Any]) -> None:
        self._network_observer_tasks.discard(task)
        if task.cancelled():
            return
        try:
            exc = task.exception()
        except BaseException:
            return
        if exc is None:
            return
        if _is_playwright_target_closed_error(exc):
            _deepseek_log.debug(
                "DeepSeek network observer stopped on closed target: %s", exc
            )
        else:
            _deepseek_log.warning("DeepSeek network observer task failed: %s", exc)

    async def _close(self):
        context = self._context
        cm = self._browser_cm
        # Detach references first so cancellation or a slow browser cannot leave
        # stale objects published to later callers.
        self._page = None
        self._context = None
        self._browser = None
        self._browser_cm = None
        self._request_lock = None
        with self._emit_queues_lock:
            self._emit_queues.clear()
        self._page_live_request_ids.clear()
        with self._emit_queues_lock:
            self._request_meta_emitted.clear()
        self._request_started_events.clear()
        self._request_finished_events.clear()
        await asyncio.sleep(0)
        observer_tasks = list(self._network_observer_tasks)
        for observer_task in observer_tasks:
            if not observer_task.done():
                observer_task.cancel()
        if observer_tasks:
            try:
                await asyncio.wait_for(
                    asyncio.gather(*observer_tasks, return_exceptions=True),
                    timeout=2.0,
                )
            except BaseException:
                pass
        self._network_observer_tasks.clear()
        if context is not None:
            try:
                current_state = await context.storage_state()
                _browser_state_update(
                    "deepseek", "auth", {"storage_state": current_state}
                )
            except BaseException:
                pass
            try:
                await context.close()
            except BaseException:
                pass
        if cm is not None:
            try:
                await cm.__aexit__(None, None, None)
            except BaseException:
                pass

    def begin_shutdown(self):
        self._shutdown.set()
        with self._active_lock:
            futures = list(self._active_futures)
        for future in futures:
            future.cancel()
        if self._loop is not None and self._loop.is_running():
            try:
                asyncio.run_coroutine_threadsafe(self._close(), self._loop).result(
                    timeout=8
                )
            except Exception:
                pass
            self._loop.call_soon_threadsafe(self._loop.stop)
        if self._thread and self._thread.is_alive():
            self._thread.join(timeout=10)


DEEPSEEK_BROWSER_RUNTIME = DeepSeekBrowserRuntime()


async def _direct_deepseek_chat_response(
    model_name: str,
    body: dict,
    messages: list,
    stream_mode: bool,
):
    # Seam #1: unified injection. deepseek metadata (supports_tools=True,
    # tool_format="json", tool_auto_detect="sentinel", relay_prompt=False)
    # makes prepare() inject the SAME sentinel (auto) / ```tool_json (required)
    # instructions the native parsers below already expect, so all four browser
    # families now build their turn text through one code path. relay_prompt is
    # False to preserve deepseek's current behavior (no IDE system-prompt relay);
    # flip it to True in metadata to relay the system prompt like m365.
    _deepseek_prepared = BROWSER_RELAY.prepare(
        model_name, body, messages, bypass=BrowserRelay.should_bypass(body)
    )
    prompt = _deepseek_prepared.text
    try:
        images, files = await _deepseek_collect_attachments(messages)
    except Exception as exc:
        return JSONResponse(
            {"error": {"message": str(exc), "type": "deepseek_file_error"}},
            status_code=400,
        )
    #  _deepseek_collect_attachments only handles OpenAI content-part
    # attachments; inline Cline <file_content> blocks (stripped by the relay)
    # would be lost, so re-append their text to the prompt.
    # oversize/unreadable inline files raise ValueError -> family 400.
    try:
        prompt = _browser_append_inline_files(prompt, messages)
    except ValueError as exc:
        return JSONResponse(
            {"error": {"message": str(exc), "type": "deepseek_file_error"}},
            status_code=400,
        )
    if not prompt and (images or files):
        prompt = "Please analyze the attached content."
    if not prompt:
        return JSONResponse(
            {"error": f"No text provided for {model_name}"},
            status_code=400,
        )

    requested_model_type = DEEPSEEK_BROWSER_MODEL_TYPES.get(model_name)
    if requested_model_type is None:
        raise ValueError(f"Unsupported DeepSeek browser model: {model_name}")
    explicit_new = bool(body.get("new_conversation", False))
    requested = str(
        body.get("conversation_id") or body.get("deepseek_session_id") or ""
    ).strip()
    # Match the existing Qwen browser-backend session policy: an explicit
    # conversation ID wins, otherwise continue the most recently committed
    # DeepSeek session for this model mode. new_conversation starts a fresh one.
    remembered = _deepseek_http_get_last_session(requested_model_type)
    session_id = "" if explicit_new else (requested or remembered)
    thinking_config = body.get("thinking")
    thinking = bool(
        body.get("enable_thinking")
        or body.get("reasoning_effort")
        or (
            isinstance(thinking_config, dict)
            and thinking_config.get("type") == "enabled"
        )
    )
    search = bool(body.get("web_search") or body.get("search_enabled"))
    if search and requested_model_type != "default":
        return JSONResponse(
            {
                "error": {
                    "message": (
                        "DeepSeek intelligent search is available only in default mode"
                    ),
                    "type": "deepseek_capability_error",
                }
            },
            status_code=400,
        )
    requested_effective_model_type = requested_model_type
    if requested_model_type == "default" and images:
        return JSONResponse(
            {
                "error": {
                    "message": ("Image attachments require LLM:deepseek-vision"),
                    "type": "deepseek_capability_error",
                }
            },
            status_code=400,
        )
    if requested_model_type == "expert" and (images or files):
        return JSONResponse(
            {
                "error": {
                    "message": (
                        "LLM:deepseek-expert does not support image or file attachments"
                    ),
                    "type": "deepseek_capability_error",
                }
            },
            status_code=400,
        )
    stored_model_type = _deepseek_conversation_model_type(session_id)
    effective_model_type = stored_model_type or requested_effective_model_type
    if stored_model_type and stored_model_type != requested_effective_model_type:
        return JSONResponse(
            {
                "error": {
                    "message": (
                        f"DeepSeek conversation {session_id} is locked to "
                        f"{stored_model_type} mode; requested "
                        f"{requested_effective_model_type}"
                    ),
                    "type": "deepseek_conversation_mode_conflict",
                }
            },
            status_code=409,
        )
    if search and effective_model_type != "default":
        return JSONResponse(
            {
                "error": {
                    "message": "DeepSeek intelligent search is available only in default mode",
                    "type": "deepseek_capability_error",
                }
            },
            status_code=400,
        )
    completion_id = f"chatcmpl-deepseek-{uuid.uuid4().hex}"
    created = int(time.time())
    future, event_queue = DEEPSEEK_BROWSER_RUNTIME.submit_chat_stream(
        prompt,
        session_id,
        thinking=thinking,
        search=search,
        model_type=effective_model_type,
        images=images,
        files=files,
    )

    async def next_events():
        nonlocal session_id, future, event_queue
        deadline = time.monotonic() + DEEPSEEK_BROWSER_FIRST_EVENT_TIMEOUT
        visible_output = False
        stale_recovery_allowed = bool(session_id and not requested and not explicit_new)
        stale_recovery_attempted = False
        while True:
            try:
                event = await asyncio.to_thread(event_queue.get, True, 1.0)
            except queue.Empty:
                if future.done():
                    try:
                        future.result()
                    except concurrent.futures.CancelledError:
                        pass
                    except Exception as exc:
                        yield {"type": "error", "message": str(exc)}
                    break
                if time.monotonic() >= deadline:
                    future.cancel()
                    yield {
                        "type": "error",
                        "message": "DeepSeek browser stream timeout",
                    }
                    break
                continue

            event_type = event.get("type")
            if event_type in {"content", "reasoning"}:
                visible_output = True
                deadline = time.monotonic() + DEEPSEEK_BROWSER_IDLE_TIMEOUT
            if event_type == "error":
                message = str(event.get("message") or "")
                status = int(event.get("status") or 0)
                if (
                    stale_recovery_allowed
                    and not stale_recovery_attempted
                    and not visible_output
                    and (
                        event.get("stale_conversation") is True
                        or _browser_error_is_stale_conversation(
                            "deepseek", status, message
                        )
                    )
                ):
                    stale_recovery_attempted = True
                    _deepseek_http_clear_last_session(session_id, effective_model_type)
                    session_id = ""
                    future, event_queue = DEEPSEEK_BROWSER_RUNTIME.submit_chat_stream(
                        prompt,
                        "",
                        thinking=thinking,
                        search=search,
                        model_type=effective_model_type,
                        images=images,
                        files=files,
                    )
                    deadline = time.monotonic() + DEEPSEEK_BROWSER_FIRST_EVENT_TIMEOUT
                    continue
            if event_type in {"conversation", "done"}:
                resolved_session_id = str(event.get("conversation_id") or "").strip()
                if resolved_session_id:
                    session_id = resolved_session_id
                    _deepseek_http_set_last_session(session_id, effective_model_type)
            yield event
            if event.get("type") in {"done", "error"}:
                break

    # Seam #2: unified tool interception. new_transpiler() returns the transpiler
    # matching this model's metadata; for deepseek that is:
    #   * auto (tool_choice auto/None) -> SentinelToolTranspiler (speculative:
    #     plain chat streams live; a reply opening with the sentinel is buffered)
    #   * required                     -> JsonToolCallTranspiler (```tool_json```)
    #   * no tools                     -> None (plain passthrough)
    # so all four browser families now share ONE stream loop and ONE non-stream
    # block. Reasoning is never a tool call and always bypasses the transpiler.
    # A committed-but-unparsable tool call preserves the model's ORIGINAL prose
    # (flush_pending returns it, sentinel stripped) so the client decides what to
    # do — the relay never substitutes a canned message.
    tp = _deepseek_prepared.new_transpiler()
    # Shared Cline attempt_completion envelope (no-op unless client_kind ==
    # "cline"); same helper every browser family uses. reasoning_content is
    # NEVER wrapped — only visible answer content passes through open_prefix.
    _deepseek_env = ClineEnvelope(_deepseek_prepared.client_kind == "cline")

    if stream_mode:

        async def generate():
            role_sent = False

            def content_chunk(field, value):
                nonlocal role_sent
                delta = {}
                if not role_sent:
                    delta["role"] = "assistant"
                    role_sent = True
                delta[field] = value
                return _chat_sse_data(
                    {
                        "id": completion_id,
                        "object": "chat.completion.chunk",
                        "created": created,
                        "model": model_name,
                        "choices": [
                            {"index": 0, "delta": delta, "finish_reason": None}
                        ],
                    }
                )

            def tool_calls_chunk(calls):
                nonlocal role_sent
                tc = [{"index": i, **c} for i, c in enumerate(calls)]
                delta = (
                    {"role": "assistant", "tool_calls": tc}
                    if not role_sent
                    else {"tool_calls": tc}
                )
                role_sent = True
                return _chat_sse_data(
                    {
                        "id": completion_id,
                        "object": "chat.completion.chunk",
                        "created": created,
                        "model": model_name,
                        "choices": [
                            {"index": 0, "delta": delta, "finish_reason": None}
                        ],
                    }
                )

            def final_chunk(reason):
                return _chat_sse_data(
                    {
                        "id": completion_id,
                        "object": "chat.completion.chunk",
                        "created": created,
                        "model": model_name,
                        "choices": [{"index": 0, "delta": {}, "finish_reason": reason}],
                        "conversation_id": session_id,
                    }
                )

            async for event in next_events():
                kind = event.get("type")
                if kind == "conversation":
                    continue
                if kind == "reasoning":
                    yield content_chunk(
                        "reasoning_content", str(event.get("content") or "")
                    )
                    continue
                if kind == "content":
                    content = str(event.get("content") or "")
                    if not content:
                        continue
                    if VE_DEEPSEEK_LOG_STREAM_CHUNKS:
                        _deepseek_log.info(
                            "stream.tx id=%s type=content chars=%d at=%.6f",
                            completion_id[-8:],
                            len(content),
                            time.monotonic(),
                        )
                    # A (defense-in-depth, symmetric with m365): strip any
                    # model-emitted attempt_completion/result tags before the
                    # transport wraps. Byte-exact passthrough when not cline. The
                    # shared _deepseek_env holds back a tag split across pieces/
                    # frames, so tp piece boundaries do not break stripping.
                    if tp is None:
                        stripped = _deepseek_env.strip_envelope_tags(content)
                        if stripped:
                            yield content_chunk(
                                "content", _deepseek_env.open_prefix() + stripped
                            )
                    else:
                        for piece in tp.push(content):
                            if not piece:
                                continue
                            stripped = _deepseek_env.strip_envelope_tags(piece)
                            if stripped:
                                yield content_chunk(
                                    "content", _deepseek_env.open_prefix() + stripped
                                )
                    continue
                if kind == "error":
                    yield _chat_sse_data(
                        {
                            "error": {
                                "message": str(
                                    event.get("message") or "DeepSeek browser error"
                                ),
                                "type": "deepseek_browser_error",
                            }
                        }
                    )
                    return
                if kind == "done":
                    if tp is not None:
                        calls = tp.finish_tool_calls()
                        if calls:
                            # tool_call turn: no Cline envelope.
                            _ds_close = _deepseek_env.suppress()
                            if _ds_close:
                                yield content_chunk("content", _ds_close)
                            yield tool_calls_chunk(calls)
                            yield final_chunk("tool_calls")
                            yield _SSE_DONE_FRAME
                            return
                        # No tool call parsed. flush_pending() returns the
                        # model's ORIGINAL prose on a committed-but-unparsable
                        # attempt (sentinel stripped); the relay preserves it for
                        # the client rather than injecting a canned message. It is
                        # visible content, so it also opens the envelope.
                        resid = tp.flush_pending()
                        if resid:
                            # A: strip model envelope tags from the residual too.
                            resid = _deepseek_env.strip_envelope_tags(resid)
                            if resid:
                                yield content_chunk(
                                    "content", _deepseek_env.open_prefix() + resid
                                )
                    # Cline envelope closing (close tag / empty envelope), unless
                    # suppressed by a tool_call turn or inactive.
                    _deepseek_closing = _deepseek_env.closing()
                    if _deepseek_closing:
                        yield content_chunk("content", _deepseek_closing)
                    yield final_chunk("stop")
                    yield _SSE_DONE_FRAME
                    return

        return StreamingResponse(
            generate(),
            media_type="text/event-stream",
            headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"},
        )

    # Non-stream: accumulate the full reply, then run the SAME transpiler over it.
    content_parts = []
    reasoning_parts = []
    error = None
    async for event in next_events():
        kind = event.get("type")
        if kind == "content":
            content_parts.append(str(event.get("content") or ""))
        elif kind == "reasoning":
            reasoning_parts.append(str(event.get("content") or ""))
        elif kind == "error":
            error = str(event.get("message") or "DeepSeek browser error")

    if error:
        return JSONResponse(
            {"error": {"message": error, "type": "deepseek_browser_error"}},
            status_code=502,
        )

    text = "".join(content_parts)
    reasoning = "".join(reasoning_parts)
    if tp is None:
        tool_calls = []
        clean_text = text
    else:
        clean_text = "".join(tp.push(text))
        tool_calls = tp.finish_tool_calls()
        if not tool_calls:
            # Preserve the model's ORIGINAL prose on a committed-but-unparsable
            # tool attempt; the relay hands it to the client (flush_pending has
            # stripped the internal sentinel) rather than injecting a message.
            clean_text = clean_text + tp.flush_pending()
    finish_reason = "tool_calls" if tool_calls else "stop"

    # Non-stream: wrap the visible answer in the Cline envelope when active.
    # A tool_call turn has content=None and is never wrapped (a call is a
    # request, not the final result); reasoning_content is never wrapped.
    _deepseek_ns_env = ClineEnvelope(_deepseek_prepared.client_kind == "cline")
    message = {
        "role": "assistant",
        "content": None if tool_calls else _deepseek_ns_env.wrap(clean_text),
    }
    if reasoning:
        message["reasoning_content"] = reasoning
    if tool_calls:
        message["tool_calls"] = tool_calls
    return JSONResponse(
        {
            "id": completion_id,
            "object": "chat.completion",
            "created": created,
            "model": model_name,
            "choices": [
                {
                    "index": 0,
                    "message": message,
                    "finish_reason": finish_reason,
                }
            ],
            "usage": {
                "prompt_tokens": 0,
                "completion_tokens": 0,
                "total_tokens": 0,
            },
            "conversation_id": session_id,
            "deepseek_session_id": session_id,
        }
    )

from __future__ import annotations
from ve.core.ports import register_port_hook as _ve_register_port_hook
import aiohttp

from typing import (
    Any,
)
from http.cookies import SimpleCookie
import asyncio
import hashlib
import logging
import os
import time
import uuid

from ve.protocol.browser_state_store import (
    VOICE_EDGE_RESTORE_LAST_CONVERSATION,
    _browser_persisted_conversation,
    _browser_state_read,
)


class BrowserStaleConversationError(RuntimeError):
    """A specific browser conversation URL was redirected to the site root,
    i.e. the conversation no longer exists on the server.

    Detected deterministically at navigation time (not via error-message
    markers). The HTTP layer clears the stored conversation id and starts a
    fresh conversation exactly once, before any visible output. Landing on a
    *different* specific conversation is a real navigation bug, not stale,
    and must not raise this.
    """

    def __init__(
        self,
        provider: str,
        conversation_id: str,
        actual_path: str = "",
        expected_path: str = "",
    ):
        self.provider = str(provider or "")
        self.conversation_id = str(conversation_id or "")
        self.actual_path = str(actual_path or "")
        self.expected_path = str(expected_path or "")
        super().__init__(
            f"{self.provider} conversation is stale: "
            f"path={self.actual_path!r} expected={self.expected_path!r}"
        )


def _browser_stored_auth(provider: str) -> dict:
    state = _browser_state_read()
    value = state["providers"][provider].get("auth", {})
    return dict(value) if isinstance(value, dict) else {}


def _browser_stored_conversation(provider: str) -> dict:
    """Return persisted conversation state only when auto-restore is enabled."""
    if not VOICE_EDGE_RESTORE_LAST_CONVERSATION:
        return {}
    return _browser_persisted_conversation(provider)


def _browser_cookie_header_to_cookies(raw: str, host: str) -> list[dict]:
    raw = str(raw or "").strip()
    if not raw:
        return []
    jar = SimpleCookie()
    jar.load(raw)
    return [
        {
            "name": str(name),
            "value": str(morsel.value),
            "domain": host,
            "path": "/",
            "secure": True,
            "httpOnly": False,
        }
        for name, morsel in jar.items()
        if str(name) and str(morsel.value)
    ]


def _qwen_emit_binding_name(page_key: int) -> str:
    """Stable emit-binding name derived from the pooled page identity.

    Deriving the name from ``id(page)`` (not a per-request uuid) guarantees a
    pooled page exposes exactly one binding for its whole lifetime instead of
    leaking one binding per request.
    """
    return f"__voice_edge_qwen_emit_{page_key}"


def _qwen_is_stream_content_event(kind: str) -> bool:
    """Only visible content may extend the idle deadline.

    The early ``conversation`` event must NOT reset the deadline, otherwise the
    first-token timeout is silently bypassed.
    """
    return kind in {"delta", "reasoning"}


QWEN_BROWSER_BASE_URL = (
    os.getenv("QWEN_BROWSER_BASE_URL", "https://chat.qwen.ai").strip().rstrip("/")
)

QWEN_BROWSER_MODEL = os.getenv("QWEN_BROWSER_MODEL", "qwen3.7-plus").strip()

QWEN_BROWSER_HEADLESS = os.getenv("QWEN_BROWSER_HEADLESS", "1").strip().lower() in {
    "1",
    "true",
    "yes",
    "on",
}

QWEN_BROWSER_POOL_SIZE = max(1, int(os.getenv("QWEN_BROWSER_POOL_SIZE", "1")))

QWEN_BROWSER_FIRST_EVENT_TIMEOUT = max(
    5.0, float(os.getenv("QWEN_BROWSER_FIRST_EVENT_TIMEOUT", "45"))
)

QWEN_BROWSER_IDLE_TIMEOUT = max(
    5.0, float(os.getenv("QWEN_BROWSER_IDLE_TIMEOUT", "180"))
)

# A deleted Qwen conversation loads /c/<id>, then redirects to the site root a
# few seconds later (the SPA toast says "3 秒后..."). On a stream failure for an
# existing conversation, poll the settled path up to this many seconds to catch
# that redirect and convert it into the deterministic stale signal. Only the
# failure path pays this cost; success is unaffected.
QWEN_STALE_REDIRECT_PROBE_SECONDS = max(
    0.0, float(os.getenv("QWEN_STALE_REDIRECT_PROBE_SECONDS", "5"))
)

# Optional cold-start Cookie header for the browser-backed Qwen account.
# A later Firefox AUTH_SNAPSHOT always replaces this environment snapshot.
QWEN_COOKIE_HEADER = os.getenv("QWEN_COOKIE_HEADER", "").strip()

# The current Qwen web client authenticates browser requests with its Cookie
# store (including the cookie named "token"). QWEN_TOKEN/QWEN_TOKENS are kept
# only as local account selectors and are never sent as Authorization headers.
QWEN_BROWSER_AUTH_MODE = "cookie"


def _load_qwen_browser_tokens() -> tuple[str, ...]:
    many = os.getenv("QWEN_TOKENS", "").strip()
    values = many.split(",") if many else [os.getenv("QWEN_TOKEN", "").strip()]
    return tuple(dict.fromkeys(value.strip() for value in values if value.strip()))


def _mask_qwen_token(value: str) -> str:
    value = str(value or "")
    return "***" if len(value) <= 12 else f"{value[:6]}...{value[-4:]}"


def _build_qwen_payload(
    chat_id: str,
    model: str,
    content: str,
    *,
    parent_id: str | None = None,
    user_fid: str | None = None,
    assistant_placeholder_id: str | None = None,
    timestamp: int | None = None,
    enable_thinking: bool = True,
) -> dict:
    """Build the Qwen web completion payload for one message-tree turn."""
    now = int(time.time()) if timestamp is None else int(timestamp)
    effective_parent_id = str(parent_id or "").strip() or None
    user_fid = str(user_fid or uuid.uuid4())
    assistant_placeholder_id = str(assistant_placeholder_id or uuid.uuid4())
    return {
        "stream": True,
        "version": "2.1",
        "incremental_output": True,
        "chat_id": chat_id,
        "chat_mode": "normal",
        "model": model,
        "parent_id": effective_parent_id,
        "messages": [
            {
                "id": None,
                "fid": user_fid,
                "parentId": effective_parent_id,
                "childrenIds": [assistant_placeholder_id],
                "role": "user",
                "content": content,
                "user_action": "chat",
                "files": [],
                "timestamp": now,
                "models": [model],
                "model": "",
                "chat_type": "t2t",
                "feature_config": {
                    "thinking_enabled": bool(enable_thinking),
                    "output_schema": "phase",
                    "research_mode": "normal",
                    "auto_thinking": False,
                    "thinking_mode": "Thinking" if enable_thinking else "Normal",
                    "thinking_format": "summary",
                    "auto_search": True,
                },
                "extra": {"meta": {"subChatType": "t2t"}},
                "sub_chat_type": "t2t",
                "parent_id": effective_parent_id,
            }
        ],
        "timestamp": now,
    }


def _qwen_account_id(token: str) -> str:
    return hashlib.sha256(str(token or "").encode("utf-8")).hexdigest()[:16]


class _PlaywrightLoopExceptionHandler:
    """Chained asyncio loop exception handler suppressing abandoned Playwright TargetClosedError Futures."""

    def __init__(
        self,
        logger: logging.Logger,
        label: str,
        previous_handler: Any,
    ) -> None:
        self._logger = logger
        self._label = label
        self._previous_handler = previous_handler

    def __call__(
        self,
        active_loop: asyncio.AbstractEventLoop,
        context: dict[str, Any],
    ) -> None:
        if context.get("message") == "Future exception was never retrieved":
            fut = context.get("future")
            exc = context.get("exception")
            if (
                isinstance(fut, asyncio.Future)
                and not isinstance(fut, asyncio.Task)
                and _is_playwright_target_closed_error(exc)
            ):
                self._logger.debug(
                    "Suppressed expected %s Playwright TargetClosedError on abandoned Future: %s",
                    self._label,
                    exc,
                )
                return
        if self._previous_handler is not None and self._previous_handler is not self:
            self._previous_handler(active_loop, context)
        else:
            active_loop.default_exception_handler(context)


def _is_playwright_target_closed_error(exc: BaseException | None) -> bool:
    if exc is None:
        return False
    exc_type = type(exc)
    return exc_type.__name__ == "TargetClosedError" and exc_type.__module__.startswith(
        "playwright."
    )


async def _deepseek_download_attachment(url: str) -> tuple[bytes, str]:
    timeout = aiohttp.ClientTimeout(total=45)
    async with aiohttp.ClientSession(timeout=timeout) as session:
        async with session.get(url, allow_redirects=True) as response:
            response.raise_for_status()
            content_length = int(response.headers.get("content-length") or 0)
            if content_length > DEEPSEEK_UPLOAD_MAX_BYTES:
                raise ValueError("DeepSeek attachment exceeds upload limit")
            data = await response.read()
            if len(data) > DEEPSEEK_UPLOAD_MAX_BYTES:
                raise ValueError("DeepSeek attachment exceeds upload limit")
            return data, response.headers.get(
                "content-type", "application/octet-stream"
            ).split(";", 1)[0]


DEEPSEEK_UPLOAD_MAX_BYTES = max(
    1024 * 1024,
    int(os.getenv("DEEPSEEK_UPLOAD_MAX_BYTES", str(50 * 1024 * 1024))),
)

_ve_register_port_hook("deepseek_download_attachment", _deepseek_download_attachment)

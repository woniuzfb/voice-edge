from __future__ import annotations
import os
from ve.core.config import _app_log
from ve.core.config import SERVER_SHUTTING_DOWN
from typing import Optional

from typing import (
    Any,
)
import asyncio


async def _close_aiohttp_session_shielded(session: Any) -> None:
    """Close an aiohttp.ClientSession safely even inside a cancelled anyio/asyncio scope."""
    if session is None or getattr(session, "closed", False):
        return
    try:
        import anyio

        with anyio.CancelScope(shield=True):
            await session.close()
        return
    except ImportError:
        pass
    except BaseException:
        if getattr(session, "closed", False):
            return
    try:
        await asyncio.shield(session.close())
    except BaseException:
        pass


async def _aclose_async_gen_shielded(agen: Any) -> None:
    """Close an async generator safely even inside a cancelled anyio/asyncio scope."""
    if agen is None or not hasattr(agen, "aclose"):
        return
    try:
        import anyio

        with anyio.CancelScope(shield=True):
            await agen.aclose()
        return
    except ImportError:
        pass
    except BaseException:
        return
    try:
        await asyncio.shield(agen.aclose())
    except BaseException:
        pass


def _safe_unlink(
    path: Optional[str],
):
    if not path:
        return

    try:
        os.unlink(path)

        _app_log.debug(
            "Removed temporary file: %s",
            path,
        )

    except FileNotFoundError:
        _app_log.debug(
            "Temporary file already removed: %s",
            path,
        )

    except OSError:
        _app_log.exception(
            "Failed to remove temporary file: %s",
            path,
        )


async def _wait_for_server_shutdown():
    # SERVER_SHUTTING_DOWN is a cross-thread threading.Event.
    # asyncio.to_thread(Event.wait) is intentionally avoided because
    # cancelling the coroutine cannot stop the underlying blocking thread.
    while not SERVER_SHUTTING_DOWN.is_set():  # noqa: ASYNC110
        await asyncio.sleep(0.1)


def _parse_http_error_fields(
    raw: bytes,
    status: int,
    *,
    default_type: str = "upstream_error",
    provider_label: str = "Upstream",
) -> tuple[str, str]:
    """Return `(error_type, message)` from a JSON or plain-text HTTP error body."""
    import json

    text = raw.decode(errors="replace").strip() if raw else ""
    if not text:
        return (
            default_type,
            f"{provider_label} upstream returned HTTP {status}"
            if status
            else f"{provider_label} request failed",
        )
    try:
        payload = json.loads(text)
    except Exception:
        return default_type, text
    if isinstance(payload, dict):
        error = payload.get("error")
        if isinstance(error, dict):
            message = str(error.get("message") or "").strip()
            error_type = str(error.get("type") or "").strip()
            if message:
                return error_type or default_type, message
        message = str(payload.get("message") or "").strip()
        if message:
            return str(payload.get("type") or default_type), message
    return default_type, text

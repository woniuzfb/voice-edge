"""Application runtime container owning shared cross-domain state."""

from __future__ import annotations

import asyncio
from dataclasses import dataclass, field
import threading
from typing import Any

from ve.gateway.orchestrator import ChatOrchestrator
from ve.gemini.common.models import _RobinParkedRegistry
from ve.gemini.common.store import _GeminiDshStore, set_dsh_store


@dataclass
class RelayCoordinator:
    """Owns in-flight Relay HTTP waiter futures."""

    _waiters: dict[str, asyncio.Future[dict[str, Any]]] = field(default_factory=dict)


@dataclass
class StreamRegistry:
    """Owns the Robin parked-stream registry and its re-entrant lock."""

    lock: threading.RLock = field(default_factory=threading.RLock)
    streams: _RobinParkedRegistry = field(default_factory=_RobinParkedRegistry)


@dataclass
class AppRuntime:
    """Central runtime container created explicitly at process or ASGI bootstrap."""

    dsh_store: _GeminiDshStore = field(default_factory=_GeminiDshStore)
    relay_coordinator: RelayCoordinator = field(default_factory=RelayCoordinator)
    stream_registry: StreamRegistry = field(default_factory=StreamRegistry)
    chat_orchestrator: ChatOrchestrator = field(default_factory=ChatOrchestrator)


_DEFAULT_RUNTIME: AppRuntime | None = None


def create_runtime(*, dsh_store: _GeminiDshStore | None = None) -> AppRuntime:
    """Construct a fresh AppRuntime instance without mutating module globals."""
    store = dsh_store if dsh_store is not None else _GeminiDshStore()
    return AppRuntime(
        dsh_store=store,
        relay_coordinator=RelayCoordinator(),
        stream_registry=StreamRegistry(),
    )


def get_default_runtime() -> AppRuntime | None:
    """Return the active process-level AppRuntime, or None if not bootstrapped."""
    return _DEFAULT_RUNTIME


def set_default_runtime(runtime: AppRuntime | None) -> AppRuntime | None:
    """Replace the active process-level AppRuntime and return the previous one."""
    global _DEFAULT_RUNTIME
    prev = _DEFAULT_RUNTIME
    _DEFAULT_RUNTIME = runtime
    if runtime is not None:
        set_dsh_store(runtime.dsh_store)
    return prev

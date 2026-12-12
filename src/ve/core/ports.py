"""L0 dependency-inversion ports and read-only callback protocols."""

from __future__ import annotations

from typing import Any, Callable, Protocol, runtime_checkable


@runtime_checkable
class HTTPTransport(Protocol):
    """Minimal async HTTP transport contract for upstream providers."""

    async def request(
        self,
        method: str,
        url: str,
        *,
        headers: dict[str, str] | None = None,
        json_body: Any = None,
        data: Any = None,
        timeout_seconds: float | None = None,
    ) -> Any: ...


@runtime_checkable
class ReadOnlyStatusProvider(Protocol):
    """Read-only runtime status snapshot provider for health/debug endpoints."""

    def snapshot(self) -> dict[str, Any]: ...


@runtime_checkable
class AudioLifecycleCallback(Protocol):
    """Callback contract invoked by audio state/engine layers without upward imports."""

    def on_playback_event(self, event: str, payload: dict[str, Any]) -> None: ...


@runtime_checkable
class BrowserRuntimeProvider(Protocol):
    """Minimal browser runtime lifecycle contract for cross-domain coordination."""

    def is_running(self) -> bool: ...


@runtime_checkable
class ModelTokenizerProvider(Protocol):
    """Read-only tokenizer lookup contract for protocol parsers."""

    def get_tokenizer(self) -> Any: ...


# Robin core ports + IdGenerator type alias (5 core ports total).
IdGenerator = Callable[[], str]


@runtime_checkable
class Clock(Protocol):
    """Monotonic and wall-clock time source for deterministic testing."""

    def monotonic(self) -> float: ...

    def time(self) -> float: ...


@runtime_checkable
class CredentialProvider(Protocol):
    """OAuth/access-token and identity credential provider for Robin runs."""

    async def get_access_token(self, *, force_refresh: bool = False) -> str: ...


@runtime_checkable
class RobinStreamTransport(Protocol):
    """Streaming RPC transport abstraction for Robin PQ/ERT/Presence channels."""

    async def open_stream(
        self,
        url: str,
        *,
        headers: dict[str, str],
        body: bytes,
        timeout_seconds: float | None = None,
    ) -> Any: ...


@runtime_checkable
class RelayTransport(Protocol):
    """Bidirectional Relay tool-dispatch transport abstraction."""

    async def dispatch_tool(
        self,
        run_id: str,
        call_id: str,
        tool_name: str,
        arguments: dict[str, Any],
    ) -> dict[str, Any]: ...

    async def cancel_pending(self, run_id: str, reason: str = "") -> int: ...


# Zero-coupling runtime callback registry populated by higher layers without static cycles.
_PORT_HOOKS: dict[str, Callable[..., Any]] = {}


def register_port_hook(name: str, fn: Callable[..., Any]) -> None:
    """Register a runtime callback hook by logical port key."""
    _PORT_HOOKS[name] = fn


def get_port_hook(name: str) -> Callable[..., Any] | None:
    """Retrieve a registered runtime callback hook, or None if unset."""
    return _PORT_HOOKS.get(name)


def require_port_hook(name: str) -> Callable[..., Any]:
    """Retrieve a required runtime callback hook, raising RuntimeError if unset."""
    fn = _PORT_HOOKS.get(name)
    if fn is None:
        raise RuntimeError(f"Required port hook not registered: {name}")
    return fn

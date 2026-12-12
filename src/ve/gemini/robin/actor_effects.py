"""Side-effect execution layer for Robin run actors with injectable L0 ports."""

from __future__ import annotations

import time
import uuid
from dataclasses import dataclass
from typing import Any

from ve.core.ports import (
    Clock,
    CredentialProvider,
    IdGenerator,
    RelayTransport,
    RobinStreamTransport,
)


class SystemClock:
    """Default production Clock backed by time.monotonic() and time.time()."""

    def monotonic(self) -> float:
        return time.monotonic()

    def time(self) -> float:
        return time.time()


def default_id_generator() -> str:
    """Default production IdGenerator returning a UUID4 hex string."""
    return uuid.uuid4().hex


@dataclass
class RobinActorEffects:
    """Injectable side-effect boundary for `_RobinRunActor`.

    Host methods on `_RobinRunActor` (`ensure_ert_and_presence`,
    `_ensure_fresh_access_token`, `submit_tool_results`,
    `flush_pending_ert_outbound`) remain the authoritative entrypoints so legacy
    `test/*.py` Monkey-Patches continue to intercept every call cleanly.
    """

    clock: Clock | None = None
    credential_provider: CredentialProvider | None = None
    stream_transport: RobinStreamTransport | None = None
    relay_transport: RelayTransport | None = None
    id_generator: IdGenerator | None = None

    def now_monotonic(self) -> float:
        clk = self.clock
        return clk.monotonic() if clk is not None else time.monotonic()

    def now_wall(self) -> float:
        clk = self.clock
        return clk.time() if clk is not None else time.time()

    def next_id(self) -> str:
        gen = self.id_generator
        return gen() if gen is not None else default_id_generator()

    async def resolve_access_token(
        self,
        *,
        force_refresh: bool = False,
        fallback_token: str = "",
    ) -> str:
        """Obtain an access token via injected CredentialProvider or fallback."""
        if self.credential_provider is not None:
            token = await self.credential_provider.get_access_token(
                force_refresh=force_refresh
            )
            if not token:
                raise RuntimeError("CredentialProvider returned an empty access token")
            return token
        return fallback_token

    async def open_stream(
        self,
        url: str,
        *,
        headers: dict[str, str],
        body: bytes,
        timeout_seconds: float | None = None,
    ) -> Any:
        """Open a Robin RPC stream via injected RobinStreamTransport."""
        if self.stream_transport is None:
            raise RuntimeError("RobinStreamTransport is not configured")
        return await self.stream_transport.open_stream(
            url,
            headers=headers,
            body=body,
            timeout_seconds=timeout_seconds,
        )

    async def dispatch_relay_tool(
        self,
        run_id: str,
        call_id: str,
        tool_name: str,
        arguments: dict[str, Any],
    ) -> dict[str, Any]:
        """Dispatch a tool call through the injected RelayTransport."""
        if self.relay_transport is None:
            raise RuntimeError("RelayTransport is not configured")
        return await self.relay_transport.dispatch_tool(
            run_id,
            call_id,
            tool_name,
            arguments,
        )

    async def cancel_relay_pending(self, run_id: str, reason: str = "") -> int:
        """Cancel pending Relay tool invocations via the injected RelayTransport."""
        if self.relay_transport is None:
            return 0
        return await self.relay_transport.cancel_pending(run_id, reason=reason)

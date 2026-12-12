"""Stream orchestration helpers extracted from `GeminiHTTPClient`.

All stream-open operations delegate through the host `client._open_stream(...)`
method so legacy `test/*.py` Monkey-Patches on `GeminiHTTPClient._open_stream`
remain 100% effective.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

from ve.core.ports import Clock, CredentialProvider, IdGenerator, RobinStreamTransport


@dataclass
class GeminiClientStreamCoordinator:
    """Port-injectable stream coordinator attached to `GeminiHTTPClient`."""

    clock: Clock | None = None
    credential_provider: CredentialProvider | None = None
    stream_transport: RobinStreamTransport | None = None
    id_generator: IdGenerator | None = None

    async def open_stream_via_host(
        self,
        client: Any,
        *args: Any,
        **kwargs: Any,
    ) -> Any:
        """Delegate stream opening through host `client._open_stream` for patch compatibility."""
        return await client._open_stream(*args, **kwargs)

    async def open_injected_stream(
        self,
        url: str,
        *,
        headers: dict[str, str],
        body: bytes,
        timeout_seconds: float | None = None,
    ) -> Any:
        """Open a stream directly through the injected `RobinStreamTransport` port."""
        if self.stream_transport is None:
            raise RuntimeError("No RobinStreamTransport injected on coordinator")
        return await self.stream_transport.open_stream(
            url,
            headers=headers,
            body=body,
            timeout_seconds=timeout_seconds,
        )

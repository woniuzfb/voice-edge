"""Gateway chat orchestration facade attached to AppRuntime."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Callable


@dataclass
class ChatOrchestrator:
    """Coordinates chat/completion dispatch across local, browser, and cloud providers."""

    dispatchers: dict[str, Callable[..., Any]] = field(default_factory=dict)

    def register_dispatcher(self, name: str, fn: Callable[..., Any]) -> None:
        """Register a named provider dispatcher."""
        self.dispatchers[name] = fn

    def get_dispatcher(self, name: str) -> Callable[..., Any] | None:
        """Look up a registered provider dispatcher by name."""
        return self.dispatchers.get(name)

    def list_dispatchers(self) -> tuple[str, ...]:
        """Return sorted names of registered dispatchers."""
        return tuple(sorted(self.dispatchers))

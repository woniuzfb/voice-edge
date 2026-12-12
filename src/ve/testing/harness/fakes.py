from __future__ import annotations

import json
from dataclasses import dataclass, field
from typing import Any


@dataclass
class FakeClock:
    """Deterministic fake clock for race-free tests."""

    now_monotonic: float = 1000.0
    now_wall: float = 1700000000.0

    def monotonic(self) -> float:
        return self.now_monotonic

    def time(self) -> float:
        return self.now_wall

    def advance(self, seconds: float) -> None:
        self.now_monotonic += seconds
        self.now_wall += seconds


@dataclass
class SSECollector:
    """Collects and normalizes SSE payload frames for behavioral assertions."""

    events: list[dict[str, Any]] = field(default_factory=list)
    done: bool = False

    def feed(self, raw_chunk: str | bytes) -> None:
        text = raw_chunk.decode("utf-8") if isinstance(raw_chunk, bytes) else raw_chunk
        for line in text.splitlines():
            if not line.startswith("data:"):
                continue
            payload = line[5:].strip()
            if payload == "[DONE]":
                self.done = True
            elif payload:
                self.events.append(json.loads(payload))

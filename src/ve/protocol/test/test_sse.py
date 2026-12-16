from __future__ import annotations

from collections.abc import AsyncGenerator, Mapping
from typing import cast
import asyncio

from ve.testing.registry import selftest
from ve.protocol.sse import (
    DISABLED_REASONING_EFFORTS,
    VALID_REASONING_EFFORTS,
    _ClosingStreamingResponse,
    _SSE_DONE_FRAME,
    _make_chat_content_chunk,
    _make_chat_finish_chunk,
    map_reasoning_effort_to_gemini_level,
    parse_optional_reasoning_effort,
    resolve_thinking_enabled_from_body,
    safe_normalize_reasoning_effort,
)


@selftest(domain="protocol.sse", inline=True)
def test_sse_done_frame_uses_real_newlines():
    async def _gen() -> AsyncGenerator[str, None]:
        yield _make_chat_content_chunk(
            prompt_id="cmpl-test",
            created=1700000000,
            model_name="LLM:test",
            text="hi",
            include_role=True,
        )
        yield _make_chat_finish_chunk(
            prompt_id="cmpl-test",
            created=1700000000,
            model_name="LLM:test",
            finish_reason="stop",
        )
        yield _SSE_DONE_FRAME

    resp = _ClosingStreamingResponse(_gen(), media_type="text/event-stream")
    sent_bodies: list[bytes] = []

    async def _send(message: dict[str, object]) -> None:
        if message.get("type") == "http.response.body":
            body = message.get("body")
            if isinstance(body, (bytes, bytearray)):
                sent_bodies.append(bytes(body))

    asyncio.run(resp.stream_response(_send))
    wire = b"".join(sent_bodies).decode("utf-8")
    assert wire.endswith("data: [DONE]\n\n"), f"Unexpected SSE tail: {wire!r}"
    assert "\\n" not in _SSE_DONE_FRAME
    frames = [f for f in wire.split("\n\n") if f]
    assert len(frames) == 3 and frames[-1] == "data: [DONE]"


@selftest(domain="protocol.sse", inline=True)
def test_reasoning_effort_parsing_normalization_and_mapping():
    assert VALID_REASONING_EFFORTS == (
        "off",
        "none",
        "minimal",
        "low",
        "medium",
        "high",
        "xhigh",
        "max",
    )
    assert DISABLED_REASONING_EFFORTS == frozenset({"off", "none"})

    # Omitted, null, and whitespace-only map to None
    assert parse_optional_reasoning_effort(None) is None
    assert parse_optional_reasoning_effort("") is None
    assert parse_optional_reasoning_effort("   \t ") is None

    # Valid values normalize case and whitespace
    for raw, expected in (
        ("OFF", "off"),
        (" none ", "none"),
        ("Minimal", "minimal"),
        ("LOW", "low"),
        (" medium", "medium"),
        ("HIGH ", "high"),
        ("xHigh", "xhigh"),
        ("MAX", "max"),
    ):
        assert parse_optional_reasoning_effort(raw) == expected
        assert safe_normalize_reasoning_effort(raw) == expected

    # Invalid types and unknown strings fail closed in parse_*, return None in safe_*
    for bad in (True, False, 0, 1, 3.14, ["high"], {"effort": "high"}, "ultra", "auto"):
        try:
            parse_optional_reasoning_effort(bad)
            raise AssertionError(f"Expected ValueError for {bad!r}")
        except ValueError:
            pass
        assert safe_normalize_reasoning_effort(bad) is None

    # Gemini level mapping
    assert map_reasoning_effort_to_gemini_level("off") == "MINIMAL"
    assert map_reasoning_effort_to_gemini_level("none") == "MINIMAL"
    assert map_reasoning_effort_to_gemini_level("minimal") == "MINIMAL"
    assert map_reasoning_effort_to_gemini_level("low") == "LOW"
    assert map_reasoning_effort_to_gemini_level("medium") == "MEDIUM"
    assert map_reasoning_effort_to_gemini_level("high") == "HIGH"
    assert map_reasoning_effort_to_gemini_level("xhigh") == "HIGH"
    assert map_reasoning_effort_to_gemini_level("max") == "HIGH"
    assert map_reasoning_effort_to_gemini_level(None) is None
    assert map_reasoning_effort_to_gemini_level("unknown") is None


@selftest(domain="protocol.sse", inline=True)
def test_resolve_thinking_enabled_from_body_precedence():
    # Explicit reasoning_effort overrides enable_thinking and thinking dict
    assert (
        resolve_thinking_enabled_from_body(
            {
                "reasoning_effort": "off",
                "enable_thinking": True,
                "thinking": {"type": "enabled"},
            },
            default=True,
        )
        is False
    )
    assert (
        resolve_thinking_enabled_from_body(
            {"reasoning_effort": "NONE", "enable_thinking": True},
            default=True,
        )
        is False
    )
    assert (
        resolve_thinking_enabled_from_body(
            {
                "reasoning_effort": "minimal",
                "enable_thinking": False,
                "thinking": {"type": "disabled"},
            },
            default=False,
        )
        is True
    )

    # When reasoning_effort is omitted/empty, valid enable_thinking wins over thinking dict
    assert (
        resolve_thinking_enabled_from_body(
            {"enable_thinking": False, "thinking": {"type": "enabled"}},
            default=True,
        )
        is False
    )
    assert (
        resolve_thinking_enabled_from_body(
            {"enable_thinking": "false", "thinking": {"type": "enabled"}},
            default=True,
        )
        is False
    )
    assert (
        resolve_thinking_enabled_from_body(
            {"enable_thinking": "true", "thinking": {"type": "disabled"}},
            default=False,
        )
        is True
    )

    # Unparseable enable_thinking does NOT short-circuit thinking dict
    assert (
        resolve_thinking_enabled_from_body(
            {"enable_thinking": "not-a-bool", "thinking": {"type": "enabled"}},
            default=False,
        )
        is True
    )
    assert (
        resolve_thinking_enabled_from_body(
            {"enable_thinking": "not-a-bool", "thinking": {"type": "disabled"}},
            default=True,
        )
        is False
    )

    # Fallback to thinking dict and then default
    assert (
        resolve_thinking_enabled_from_body(
            {"thinking": {"type": "enabled"}}, default=False
        )
        is True
    )
    assert (
        resolve_thinking_enabled_from_body(
            {"thinking": {"type": "disabled"}}, default=True
        )
        is False
    )
    assert resolve_thinking_enabled_from_body({}, default=False) is False
    assert resolve_thinking_enabled_from_body({}, default=True) is True

    # Non-Mapping runtime input safely falls back to default
    bad_body: object = None
    assert (
        resolve_thinking_enabled_from_body(
            cast(Mapping[str, object], bad_body), default=False
        )
        is False
    )
    assert (
        resolve_thinking_enabled_from_body(
            cast(Mapping[str, object], bad_body), default=True
        )
        is True
    )

from __future__ import annotations

from collections.abc import Mapping
from typing import cast

from ve.testing.registry import selftest
from ve.protocol.sse import (
    DISABLED_REASONING_EFFORTS,
    VALID_REASONING_EFFORTS,
    _SSE_DONE_FRAME,
    map_reasoning_effort_to_gemini_level,
    parse_optional_reasoning_effort,
    resolve_thinking_enabled_from_body,
    safe_normalize_reasoning_effort,
)


@selftest(domain="protocol.sse", inline=True)
def test_sse_done_frame_uses_real_newlines():
    assert _SSE_DONE_FRAME == "data: [DONE]\n\n"
    assert _SSE_DONE_FRAME.endswith("\n\n")
    assert "\\n" not in _SSE_DONE_FRAME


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

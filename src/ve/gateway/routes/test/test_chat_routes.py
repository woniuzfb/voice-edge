from __future__ import annotations

from ve.testing.registry import selftest
from ve.protocol.sse import _resolve_chat_completion_max_tokens


@selftest(domain="gateway.routes.chat", inline=True)
def test_chat_max_completion_tokens_precedence_and_validation():
    assert _resolve_chat_completion_max_tokens({}) == 500
    assert _resolve_chat_completion_max_tokens({"max_tokens": 700}) == 700
    assert (
        _resolve_chat_completion_max_tokens(
            {"max_tokens": 700, "max_completion_tokens": 900}
        )
        == 900
    )
    assert (
        _resolve_chat_completion_max_tokens(
            {"max_tokens": 700, "max_completion_tokens": None}
        )
        == 700
    )

    for invalid in (0, -1, "not-an-integer"):
        try:
            _resolve_chat_completion_max_tokens({"max_completion_tokens": invalid})
        except ValueError:
            pass
        else:
            raise AssertionError("invalid max_completion_tokens value was accepted")

    # max_output_tokens belongs to /v1/responses and is not a Chat
    # Completions alias. Until that endpoint exists, it must not affect this
    # route's output budget.
    assert _resolve_chat_completion_max_tokens({"max_output_tokens": 1234}) == 500

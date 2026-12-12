from __future__ import annotations

import asyncio

from ve.testing.registry import selftest
from ve.browser.common import (
    BrowserStaleConversationError,
    _qwen_emit_binding_name,
    _qwen_is_stream_content_event,
)
from ve.browser.qwen import QwenBrowserRuntime


@selftest(domain="browser.qwen", inline=True)
def test_qwen_emit_binding_name_is_stable_per_page():
    # the binding name is derived from the pooled page identity,
    # not a per-request uuid, so a pooled page exposes exactly one binding for
    # its whole lifetime instead of leaking one binding per request.
    first = _qwen_emit_binding_name(1234)
    again = _qwen_emit_binding_name(1234)
    other = _qwen_emit_binding_name(5678)
    assert first == again
    assert first != other
    assert first == "__voice_edge_qwen_emit_1234"


@selftest(domain="browser.qwen", inline=True)
def test_qwen_only_content_events_reset_idle_deadline():
    # only visible content extends the idle deadline. The early
    # `conversation` event must NOT reset it, otherwise the first-token timeout
    # is silently bypassed.
    assert _qwen_is_stream_content_event("delta") is True
    assert _qwen_is_stream_content_event("reasoning") is True
    assert _qwen_is_stream_content_event("conversation") is False
    assert _qwen_is_stream_content_event("done") is False
    assert _qwen_is_stream_content_event("error") is False


@selftest(domain="browser.qwen", inline=True)
def test_qwen_stale_redirect_probe_detects_root_landing():
    # A deleted Qwen conversation loads /c/<id>, its stream ends without a
    # finished answer, and the SPA then redirects to the site root. The probe
    # must poll the settled path, detect the root landing, and return the
    # deterministic stale signal for the exact conversation. Any other landing
    # (still on the conversation route, or a genuine failure with no redirect)
    # must return None so a real error is not misclassified as stale.
    class FakePage:
        def __init__(self, path_sequence):
            # A list of pathnames returned on successive evaluate() calls,
            # simulating the redirect that completes after a short delay.
            self._paths = list(path_sequence)
            self.url = "https://chat.qwen.ai" + self._paths[0]

        async def evaluate(self, script, *args):
            value = self._paths[0]
            if len(self._paths) > 1:
                self._paths.pop(0)
            self.url = "https://chat.qwen.ai" + value
            return value

        async def wait_for_timeout(self, ms):
            return None

    runtime = object.__new__(QwenBrowserRuntime)

    async def scenario():
        # Redirect completes on the 3rd poll: /c/id -> /c/id -> / .
        delayed = FakePage(["/c/b17a965b", "/c/b17a965b", "/"])
        stale = await runtime._qwen_stale_redirect(delayed, "b17a965b", 5.0)
        assert isinstance(stale, BrowserStaleConversationError)
        assert stale.provider == "qwen"
        assert stale.conversation_id == "b17a965b"
        assert stale.expected_path == "/c/b17a965b"

        # Never redirects (stays on the conversation route) -> genuine error.
        stuck = FakePage(["/c/b17a965b"])
        assert await runtime._qwen_stale_redirect(stuck, "b17a965b", 1.0) is None

        # No known conversation id -> cannot be a stale conversation.
        assert await runtime._qwen_stale_redirect(FakePage(["/"]), "", 1.0) is None

    asyncio.run(scenario())

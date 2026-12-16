from __future__ import annotations

import asyncio

from ve.testing.registry import selftest
from ve.core.paths import _ve_patch_global
from ve.browser.common import (
    BrowserStaleConversationError,
    _build_qwen_payload,
    _qwen_emit_binding_name,
    _qwen_is_stream_content_event,
)
import ve.browser.qwen as _m_ve_browser_qwen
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
        assert await runtime._qwen_stale_redirect(stuck, "b17a965b", 0.03) is None

        # No known conversation id -> cannot be a stale conversation.
        assert await runtime._qwen_stale_redirect(FakePage(["/"]), "", 0.03) is None

    asyncio.run(scenario())


@selftest(domain="browser.qwen", inline=True)
def test_qwen_reasoning_effort_payload_and_stale_recovery_propagation():
    import concurrent.futures
    import queue

    default_payload = _build_qwen_payload("chat-1", "qwen3", "hi")
    default_cfg = default_payload["messages"][0]["feature_config"]
    assert default_cfg["thinking_enabled"] is True
    assert default_cfg["thinking_mode"] == "Thinking"

    off_payload = _build_qwen_payload("chat-1", "qwen3", "hi", enable_thinking=False)
    off_cfg = off_payload["messages"][0]["feature_config"]
    assert off_cfg["thinking_enabled"] is False
    assert off_cfg["thinking_mode"] == "Normal"

    # Drive _direct_qwen_chat_response including stale-conversation recovery (both call sites)
    captured_calls: list[tuple[str, bool]] = []

    class _FakeQwenRuntime:
        def __init__(self) -> None:
            self._attempt = 0

        def submit_chat_stream(
            self,
            prompt: str,
            chat_id: str = "",
            *,
            enable_thinking: bool = True,
        ):
            del prompt
            captured_calls.append((chat_id, enable_thinking))
            fut: concurrent.futures.Future[None] = concurrent.futures.Future()
            fut.set_result(None)
            q: queue.Queue[dict[str, object]] = queue.Queue()
            self._attempt += 1
            if self._attempt == 1 and chat_id:
                q.put(
                    {
                        "type": "error",
                        "status": 404,
                        "message": "stale",
                        "stale_conversation": True,
                    }
                )
            else:
                q.put({"type": "delta", "content": "answer"})
                q.put({"type": "done", "conversation_id": "qwen-new"})
            return fut, q

    fake_rt = _FakeQwenRuntime()

    async def scenario() -> None:
        msgs = [{"role": "user", "content": "hello"}]
        resp_off = await _m_ve_browser_qwen._direct_qwen_chat_response(
            {"model": "LLM:qwen", "reasoning_effort": "off"},
            msgs,
            stream_mode=False,
        )
        assert resp_off.status_code == 200
        # Both initial call and stale-recovery retry must carry enable_thinking=False
        assert captured_calls == [("stale-chat-1", False), ("", False)]

        captured_calls.clear()
        resp_default = await _m_ve_browser_qwen._direct_qwen_chat_response(
            {"model": "LLM:qwen", "new_conversation": True},
            msgs,
            stream_mode=False,
        )
        assert resp_default.status_code == 200
        assert captured_calls == [("", True)]

    def _fake_get_chat_id() -> str:
        return "stale-chat-1"

    def _fake_noop_chat_id(cid: str) -> None:
        del cid

    orig_runtime = _m_ve_browser_qwen.QWEN_BROWSER_RUNTIME
    orig_get_chat_id = _m_ve_browser_qwen._qwen_http_get_chat_id
    orig_set_chat_id = _m_ve_browser_qwen._qwen_http_set_chat_id
    orig_clear_chat_id = _m_ve_browser_qwen._qwen_http_clear_chat_id
    _ve_patch_global("QWEN_BROWSER_RUNTIME", fake_rt)
    _ve_patch_global("_qwen_http_get_chat_id", _fake_get_chat_id)
    _ve_patch_global("_qwen_http_set_chat_id", _fake_noop_chat_id)
    _ve_patch_global("_qwen_http_clear_chat_id", _fake_noop_chat_id)
    try:
        asyncio.run(scenario())
    finally:
        _ve_patch_global("QWEN_BROWSER_RUNTIME", orig_runtime)
        _ve_patch_global("_qwen_http_get_chat_id", orig_get_chat_id)
        _ve_patch_global("_qwen_http_set_chat_id", orig_set_chat_id)
        _ve_patch_global("_qwen_http_clear_chat_id", orig_clear_chat_id)

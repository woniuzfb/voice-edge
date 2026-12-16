from __future__ import annotations

import asyncio
import concurrent.futures
import queue

from ve.testing.registry import selftest
from ve.core.paths import _ve_patch_global
import ve.browser.deepseek as _m_ve_browser_deepseek


@selftest(domain="browser.deepseek", inline=True)
def test_deepseek_minus_one_fragment_targets_current_last_fragment():
    rt = _m_ve_browser_deepseek.DeepSeekBrowserRuntime()
    req_id = "selftest-ds-minus-one"
    q: queue.Queue[dict[str, object]] = queue.Queue()
    rt._emit_queues[req_id] = q

    sse_body = (
        'data: {"v": {"response": {"fragments": [{"type": "RESPONSE", "content": "现在是"}]}}}\n\n'
        'data: {"p": "response/fragments/-1/content", "o": "APPEND", "v": "2026年7月25日，星期六，17:04:29（北京时间）。"}\n\n'
    ).encode("utf-8")

    class _FakeResponse:
        status = 200

        async def body(self) -> bytes:
            return sse_body

    asyncio.run(rt._observe_network_completion(_FakeResponse(), req_id))

    events: list[dict[str, object]] = []
    while not q.empty():
        events.append(q.get_nowait())
    deltas = [
        str(ev.get("content") or "")
        for ev in events
        if ev.get("type") in ("content", "delta")
    ]
    assert "".join(deltas) == "现在是2026年7月25日，星期六，17:04:29（北京时间）。", (
        f"Expected -1 fragment append to target last fragment, got events={events!r}"
    )


@selftest(domain="browser.deepseek", inline=True)
def test_deepseek_reasoning_effort_toggle_mapping():
    captured: list[bool] = []

    class _FakeRuntime:
        def submit_chat_stream(
            self,
            prompt: str,
            session_id: str = "",
            *,
            model_type: str = "default",
            thinking: bool = False,
            search: bool = False,
            images: list | None = None,
            files: list | None = None,
        ):
            del prompt, session_id, model_type, search, images, files
            captured.append(thinking)
            fut: concurrent.futures.Future[None] = concurrent.futures.Future()
            fut.set_result(None)
            q: queue.Queue[dict[str, object]] = queue.Queue()
            q.put({"type": "delta", "content": "ok"})
            q.put({"type": "done", "conversation_id": "ds-conv-1"})
            return fut, q

    async def scenario() -> None:
        msgs = [{"role": "user", "content": "hello"}]
        cases = (
            ({"reasoning_effort": "off", "enable_thinking": True}, False),
            ({"reasoning_effort": "none"}, False),
            ({"reasoning_effort": "minimal"}, True),
            ({"reasoning_effort": "high"}, True),
            ({}, False),
            ({"enable_thinking": True}, True),
            ({"thinking": {"type": "enabled"}}, True),
        )
        for extra, expected in cases:
            body = {"model": "LLM:deepseek", "new_conversation": True, **extra}
            resp = await _m_ve_browser_deepseek._direct_deepseek_chat_response(
                "LLM:deepseek", body, msgs, stream_mode=False
            )
            assert resp.status_code == 200
            assert captured[-1] is expected

    orig_runtime = _m_ve_browser_deepseek.DEEPSEEK_BROWSER_RUNTIME
    _ve_patch_global("DEEPSEEK_BROWSER_RUNTIME", _FakeRuntime())
    try:
        asyncio.run(scenario())
    finally:
        _ve_patch_global("DEEPSEEK_BROWSER_RUNTIME", orig_runtime)

from __future__ import annotations

from typing import (
    Any,
    cast,
)
import asyncio
import concurrent.futures
import logging
import queue

from ve.testing.registry import selftest
from ve.core.paths import _ve_patch_global
import ve.browser.doubao.db as _m_ve_browser_doubao_db
import ve.browser.qwen as _m_ve_browser_qwen
from ve.browser.common import BrowserStaleConversationError
from ve.browser.deepseek import DeepSeekBrowserRuntime
from ve.browser.doubao.client import DoubaoRuntime
from ve.browser.doubao.engine import DoubaoBrowserEngine
from ve.browser.qwen import (
    QwenBrowserRuntime,
    _direct_qwen_chat_response,
    _install_playwright_loop_exception_handler,
    _qwen_http_clear_chat_id,
    _qwen_http_get_chat_id,
    _qwen_http_set_chat_id,
)
from ve.core.config import (
    _doubao_log,
    _qwen_log,
)
from ve.protocol.browser_state_store import (
    _browser_error_is_stale_conversation,
    _browser_nav_landed_on_root,
)


@selftest(domain="browser.common", inline=True)
def test_stale_conversation_detector_is_conservative():
    assert _browser_error_is_stale_conversation("qwen", 404, "") is True
    assert _browser_error_is_stale_conversation("deepseek", 410, "") is True
    assert (
        _browser_error_is_stale_conversation("doubao", 400, "conversation not found")
        is True
    )
    assert _browser_error_is_stale_conversation("qwen", 401, "unauthorized") is False
    assert (
        _browser_error_is_stale_conversation("deepseek", 429, "rate limited") is False
    )
    assert _browser_error_is_stale_conversation("doubao", 500, "server error") is False


@selftest(domain="browser.common", inline=True)
def test_stale_recovery_is_limited_to_automatic_restore():
    orig_rt = _m_ve_browser_qwen.QWEN_BROWSER_RUNTIME
    orig_chat_id = _qwen_http_get_chat_id()

    class _ScriptedQwenRuntime:
        def __init__(self, script: list[list[dict[str, object]]]) -> None:
            self._script = script
            self.calls: list[str] = []

        def submit_chat_stream(
            self, prompt: str, chat_id: str = "", *, enable_thinking: bool = False
        ) -> tuple[concurrent.futures.Future[None], queue.Queue[dict[str, object]]]:
            del prompt, enable_thinking
            idx = len(self.calls)
            self.calls.append(chat_id)
            fut: concurrent.futures.Future[None] = concurrent.futures.Future()
            fut.set_result(None)
            q: queue.Queue[dict[str, object]] = queue.Queue()
            for ev in self._script[idx]:
                q.put(ev)
            return fut, q

    stale_err: dict[str, object] = {
        "type": "error",
        "status": 404,
        "message": "conversation not found",
        "stale_conversation": True,
    }
    msgs = [{"role": "user", "content": "hi"}]

    async def _scenario() -> None:
        # 1. Automatic restore recovers once when stale error occurs before visible output
        rt_ok = _ScriptedQwenRuntime(
            [
                [stale_err],
                [
                    {"type": "delta", "content": "recovered"},
                    {"type": "done", "conversation_id": "new-cid"},
                ],
            ]
        )
        _ve_patch_global("QWEN_BROWSER_RUNTIME", rt_ok)
        _qwen_http_set_chat_id("restored-cid")
        resp = await _direct_qwen_chat_response(
            {"model": "LLM:qwen"}, msgs, stream_mode=False
        )
        assert resp.status_code == 200
        assert rt_ok.calls == ["restored-cid", ""]

        # 2. Explicit conversation_id must NOT trigger automatic stale recovery
        rt_explicit = _ScriptedQwenRuntime([[stale_err]])
        _ve_patch_global("QWEN_BROWSER_RUNTIME", rt_explicit)
        _qwen_http_set_chat_id("restored-cid")
        resp2 = await _direct_qwen_chat_response(
            {"model": "LLM:qwen", "conversation_id": "explicit-cid"},
            msgs,
            stream_mode=False,
        )
        assert resp2.status_code != 200
        assert rt_explicit.calls == ["explicit-cid"]

        # 3. Visible output before stale error must NOT retry
        rt_visible = _ScriptedQwenRuntime(
            [[{"type": "delta", "content": "partial"}, stale_err]]
        )
        _ve_patch_global("QWEN_BROWSER_RUNTIME", rt_visible)
        _qwen_http_set_chat_id("restored-cid")
        resp3 = await _direct_qwen_chat_response(
            {"model": "LLM:qwen"}, msgs, stream_mode=False
        )
        assert resp3.status_code != 200
        assert rt_visible.calls == ["restored-cid"]

        # 4. At most one recovery attempt per request
        rt_twice = _ScriptedQwenRuntime([[stale_err], [stale_err]])
        _ve_patch_global("QWEN_BROWSER_RUNTIME", rt_twice)
        _qwen_http_set_chat_id("restored-cid")
        resp4 = await _direct_qwen_chat_response(
            {"model": "LLM:qwen"}, msgs, stream_mode=False
        )
        assert resp4.status_code != 200
        assert rt_twice.calls == ["restored-cid", ""]

    try:
        asyncio.run(_scenario())
    finally:
        _ve_patch_global("QWEN_BROWSER_RUNTIME", orig_rt)
        if orig_chat_id:
            _qwen_http_set_chat_id(orig_chat_id)
        else:
            _qwen_http_clear_chat_id()


@selftest(domain="browser.common", inline=True)
def test_browser_nav_landed_on_root_is_reliable():
    # The reliable, language-independent stale signal is a redirect to the SPA
    # site root, never any toast text.
    for root in ("/", "", " / "):
        assert _browser_nav_landed_on_root(root) is True
    # A real conversation route or an auth route is never "landed on root".
    assert _browser_nav_landed_on_root("/c/abc123") is False
    assert _browser_nav_landed_on_root("/a/chat/s/xyz") is False
    assert _browser_nav_landed_on_root("/sign_in") is False


@selftest(domain="browser.common", inline=True)
def test_browser_stale_conversation_error_carries_context():
    stale = BrowserStaleConversationError("qwen", "cid", "/", "/c/cid")
    assert isinstance(stale, RuntimeError)
    assert stale.provider == "qwen"
    assert stale.conversation_id == "cid"
    assert stale.actual_path == "/"
    assert stale.expected_path == "/c/cid"
    assert "stale" in str(stale)


@selftest(domain="browser.common", inline=True)
def _self_test_playwright_future_exception_guard() -> None:
    """Verify Playwright TargetClosedError Futures are suppressed without swallowing real errors."""
    import gc

    TargetClosedError = type(
        "TargetClosedError",
        (Exception,),
        {"__module__": "playwright._impl._errors"},
    )

    captured_errors: list[logging.LogRecord] = []

    class _CaptureHandler(logging.Handler):
        def emit(self, record: logging.LogRecord) -> None:
            if record.levelno >= logging.ERROR:
                captured_errors.append(record)

    asyncio_logger = logging.getLogger("asyncio")
    cap_handler = _CaptureHandler()
    asyncio_logger.addHandler(cap_handler)

    qwen_rt = QwenBrowserRuntime()
    ds_rt = DeepSeekBrowserRuntime()
    db_rt = DoubaoRuntime()
    runtimes = (qwen_rt, ds_rt, db_rt)

    def _stop_runtime(rt: Any) -> None:
        loop = getattr(rt, "_loop", None)
        thread = getattr(rt, "_thread", None)
        if loop is not None and not loop.is_closed():
            try:
                loop.call_soon_threadsafe(loop.stop)
            except RuntimeError:
                pass
        if thread is not None and thread.is_alive():
            thread.join(timeout=2.0)

    try:
        # 1. All 3 real runtime loops install custom exception handler & suppress pure Future TargetClosedError
        for rt in runtimes:
            rt._ensure_loop()
            loop = rt._loop
            assert loop is not None
            assert loop.get_exception_handler() is not None

            async def _abandon_playwright_future() -> None:
                fut: asyncio.Future[Any] = asyncio.get_running_loop().create_future()
                fut.set_exception(
                    TargetClosedError("Target page, context or browser has been closed")
                )
                del fut
                gc.collect(1)
                await asyncio.sleep(0)

            asyncio.run_coroutine_threadsafe(_abandon_playwright_future(), loop).result(
                timeout=3.0
            )

        assert not captured_errors, (
            f"Unexpected asyncio ERROR logs for abandoned Playwright Future: {captured_errors}"
        )

        # 2. PRESERVATION: ordinary RuntimeError Future and Task TargetClosedError still hit default handler
        test_loop = qwen_rt._loop
        assert test_loop is not None

        async def _abandon_runtime_error_future() -> None:
            fut: asyncio.Future[Any] = asyncio.get_running_loop().create_future()
            fut.set_exception(RuntimeError("real unretrieved error"))
            del fut
            gc.collect(1)
            await asyncio.sleep(0)

        asyncio.run_coroutine_threadsafe(
            _abandon_runtime_error_future(), test_loop
        ).result(timeout=3.0)
        assert len(captured_errors) >= 1, (
            "Ordinary RuntimeError Future must not be suppressed"
        )

        before_task_errs = len(captured_errors)

        async def _abandon_target_closed_task() -> None:
            async def _fail_coro() -> None:
                raise TargetClosedError("task business error")

            t = asyncio.create_task(_fail_coro())
            await asyncio.sleep(0.02)
            del t
            gc.collect(1)
            await asyncio.sleep(0)

        asyncio.run_coroutine_threadsafe(
            _abandon_target_closed_task(), test_loop
        ).result(timeout=3.0)
        assert len(captured_errors) > before_task_errs, (
            "asyncio.Task carrying TargetClosedError must not be suppressed"
        )

        # 3. Source cleanup: DoubaoBrowserEngine.fetch_chat_stream + DeepSeek/Qwen _close
        async def _test_source_cleanups() -> None:
            pass
            orig_live = _m_ve_browser_doubao_db.DOUBAO_LIVE_STREAM_ENABLED
            refresh_calls = 0

            class _FakePage:
                url = "https://example.invalid/chat"

                def on(self, _ev: str, _cb: Any) -> None:
                    return None

                def remove_listener(self, _ev: str, _cb: Any) -> None:
                    return None

                async def evaluate(self, _script: str, _arg: Any = None) -> Any:
                    if not _m_ve_browser_doubao_db.DOUBAO_LIVE_STREAM_ENABLED:
                        return {
                            "status": 200,
                            "body": "ok",
                            "response_meta": {},
                            "page_path": "/chat",
                        }
                    await asyncio.sleep(10.0)
                    return None

            engine = DoubaoBrowserEngine.__new__(DoubaoBrowserEngine)
            engine._ready = asyncio.Event()
            engine._ready.set()
            engine._started = True
            page = _FakePage()
            ctx = object()
            pages_q: asyncio.Queue[tuple[Any, Any]] = asyncio.Queue()
            await pages_q.put((page, ctx))
            engine._pages = pages_q
            engine._stream_queues = {id(page): asyncio.Queue()}
            engine._stream_binding_names = {id(page): "__emit"}

            async def _noop_prepare(*_a: Any, **_kw: Any) -> None:
                return None

            async def _noop_hook(_p: Any) -> tuple[bool, str]:
                return True, ""

            async def _noop_req(
                _p: Any, _c: Any, body: str
            ) -> tuple[str, dict[str, Any]]:
                return body, {}

            async def _noop_ttwid(_c: Any) -> None:
                return None

            async def _noop_endpoint(_p: Any, _fp: Any) -> tuple[str, dict[str, Any]]:
                return "https://example.invalid/api", {}

            async def _fake_refresh(p: Any, c: Any) -> None:
                nonlocal refresh_calls
                refresh_calls += 1
                await pages_q.put((p, c))

            def _run_bg(coro: Any) -> asyncio.Task[Any]:
                return asyncio.create_task(coro)

            engine._prepare_chat_page = cast(Any, _noop_prepare)
            engine._wait_for_fetch_interceptor = cast(Any, _noop_hook)
            engine._prepare_browser_request = cast(Any, _noop_req)
            engine._force_override_ttwid = cast(Any, _noop_ttwid)
            engine._build_completion_endpoint = cast(Any, _noop_endpoint)
            engine._completion_request_shape = cast(Any, lambda _u, _h: None)
            engine._log_completion_request_shape = cast(Any, lambda _t, _s: None)
            engine._refresh_page_and_return = cast(Any, _fake_refresh)
            engine._create_background_task = cast(Any, _run_bg)

            try:
                # 3a: Live path cancelled -> task reaped & page refreshed
                _m_ve_browser_doubao_db.DOUBAO_LIVE_STREAM_ENABLED = True
                gen = engine.fetch_chat_stream("sid", "{}")
                consumer = asyncio.create_task(gen.__anext__())
                await asyncio.sleep(0.05)
                consumer.cancel()
                await asyncio.gather(consumer, return_exceptions=True)
                await gen.aclose()
                await asyncio.sleep(0.05)
                assert refresh_calls == 1, (
                    f"Cancelled live stream must refresh page (got {refresh_calls})"
                )

                # 3b: Buffered normal path -> completed=True, page returned without refresh
                _m_ve_browser_doubao_db.DOUBAO_LIVE_STREAM_ENABLED = False
                items = [item async for item in engine.fetch_chat_stream("sid", "{}")]
                assert any(i.get("type") == "done" for i in items)
                await asyncio.sleep(0.02)
                assert refresh_calls == 1, (
                    "Buffered normal path must not trigger refresh"
                )
                assert not pages_q.empty()
            finally:
                _m_ve_browser_doubao_db.DOUBAO_LIVE_STREAM_ENABLED = orig_live

            # 3c: DeepSeekBrowserRuntime._close cancels & drains observer tasks
            ds_close_rt = DeepSeekBrowserRuntime()
            closed_ctx = {"ds": False, "qwen": False}

            class _FakeCtx:
                def __init__(self, key: str) -> None:
                    self._key = key

                async def storage_state(self) -> dict[str, Any]:
                    return {}

                async def close(self) -> None:
                    closed_ctx[self._key] = True

            ds_close_rt._context = _FakeCtx("ds")

            async def _hanging_observer() -> None:
                await asyncio.sleep(30.0)

            obs_task = asyncio.create_task(_hanging_observer())
            ds_close_rt._network_observer_tasks.add(obs_task)
            obs_task.add_done_callback(ds_close_rt._on_network_observer_done)
            await ds_close_rt._close()
            assert obs_task.done()
            assert not ds_close_rt._network_observer_tasks
            assert closed_ctx["ds"] is True

            # 3d: QwenBrowserRuntime._close cleanly closes pooled context
            qwen_close_rt = QwenBrowserRuntime()
            q_pages: asyncio.Queue[tuple[Any, Any]] = asyncio.Queue()
            await q_pages.put((object(), _FakeCtx("qwen")))
            qwen_close_rt._pages = q_pages
            await qwen_close_rt._close()
            assert closed_ctx["qwen"] is True

            # 3e: DoubaoBrowserEngine._background_task_done downgrades TargetClosedError to debug
            # while still logging ordinary RuntimeError at ERROR level
            doubao_errors: list[logging.LogRecord] = []

            class _DoubaoErrCapture(logging.Handler):
                def emit(self, record: logging.LogRecord) -> None:
                    if record.levelno >= logging.ERROR:
                        doubao_errors.append(record)

            db_cap = _DoubaoErrCapture()
            _doubao_log.addHandler(db_cap)
            try:
                engine._background_tasks = set()

                async def _fail_target_closed() -> None:
                    raise TargetClosedError(
                        "Target page, context or browser has been closed"
                    )

                async def _fail_runtime_err() -> None:
                    raise RuntimeError("real background recovery failure")

                t_closed = asyncio.create_task(_fail_target_closed())
                engine._background_tasks.add(t_closed)
                await asyncio.gather(t_closed, return_exceptions=True)
                engine._background_task_done(t_closed)
                assert not doubao_errors, (
                    f"TargetClosedError in _background_task_done must not log ERROR: {doubao_errors}"
                )

                t_runtime = asyncio.create_task(_fail_runtime_err())
                engine._background_tasks.add(t_runtime)
                await asyncio.gather(t_runtime, return_exceptions=True)
                engine._background_task_done(t_runtime)
                assert len(doubao_errors) == 1, (
                    f"Ordinary RuntimeError in _background_task_done must log ERROR (got {len(doubao_errors)})"
                )
            finally:
                _doubao_log.removeHandler(db_cap)

        asyncio.run(_test_source_cleanups())

        # 4. _install_playwright_loop_exception_handler chains previous_handler and avoids double wrapping
        chain_loop = asyncio.new_event_loop()
        prev_calls: list[dict[str, Any]] = []

        def _prev_handler(
            _active_loop: asyncio.AbstractEventLoop,
            context: dict[str, Any],
        ) -> None:
            prev_calls.append(dict(context))

        try:
            chain_loop.set_exception_handler(_prev_handler)
            _install_playwright_loop_exception_handler(
                chain_loop, _qwen_log, "ChainTest"
            )
            installed_first = chain_loop.get_exception_handler()
            _install_playwright_loop_exception_handler(
                chain_loop, _qwen_log, "ChainTest"
            )
            assert chain_loop.get_exception_handler() is installed_first

            async def _exercise_chain() -> None:
                fut_tc: asyncio.Future[Any] = asyncio.get_running_loop().create_future()
                fut_tc.set_exception(
                    TargetClosedError("Target page, context or browser has been closed")
                )
                del fut_tc
                gc.collect()
                await asyncio.sleep(0)
                assert len(prev_calls) == 0

                fut_err: asyncio.Future[Any] = (
                    asyncio.get_running_loop().create_future()
                )
                fut_err.set_exception(RuntimeError("chained runtime error"))
                del fut_err
                gc.collect()
                await asyncio.sleep(0)
                assert len(prev_calls) == 1

                async def _task_tc() -> None:
                    raise TargetClosedError("task error must chain")

                t_tc = asyncio.create_task(_task_tc())
                await asyncio.sleep(0.02)
                del t_tc
                gc.collect()
                await asyncio.sleep(0)
                assert len(prev_calls) == 2

            chain_loop.run_until_complete(_exercise_chain())
        finally:
            chain_loop.close()
    finally:
        for rt in runtimes:
            _stop_runtime(rt)
        asyncio_logger.removeHandler(cap_handler)
        gc.collect()

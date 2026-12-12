from __future__ import annotations

from typing import (
    Any,
    cast,
)
import aiohttp
import asyncio
import os
import threading
import time

from ve.testing.registry import selftest
import ve.xiaoai.bridge as _m_ve_xiaoai_bridge
from ve.browser.doubao.client import DoubaoRuntime
from ve.xiaoai.audio_server import XiaoAIConfig
from ve.xiaoai.bridge import XiaoAIBridgeThread, XiaoAIConfigError


@selftest(domain="xiaoai.bridge", inline=True)
def test_xiaoai_defaults_to_doubao():
    old = os.environ.pop("XIAOAI_MODEL", None)
    try:
        assert XiaoAIConfig().model == "LLM:doubao"
    finally:
        if old is not None:
            os.environ["XIAOAI_MODEL"] = old


@selftest(domain="xiaoai.bridge", inline=True)
def test_xiaoai_poll_recovery_methods_belong_to_bridge():
    assert hasattr(_m_ve_xiaoai_bridge.XiaoGPTBridge, "_replace_poll_session")
    assert hasattr(_m_ve_xiaoai_bridge.XiaoGPTBridge, "_recover_poll_auth")
    assert not hasattr(DoubaoRuntime, "_replace_poll_session")
    assert not hasattr(DoubaoRuntime, "_recover_poll_auth")


@selftest(domain="xiaoai.bridge", inline=True)
def _self_test_xiaoai_bridge_auto_recovery() -> None:
    """Verify XiaoAIBridgeThread auto-recovers from transient network failures and stops cleanly."""
    pass
    orig_bridge_cls = _m_ve_xiaoai_bridge.XiaoGPTBridge

    dns_err_cls = getattr(
        aiohttp, "ClientConnectorDNSError", aiohttp.ClientConnectorError
    )
    timeout_err_cls = getattr(aiohttp, "ConnectionTimeoutError", TimeoutError)

    def _make_dns_error() -> Exception:
        try:
            conn_key_cls = getattr(
                getattr(aiohttp, "client_reqrep", None), "ConnectionKey", None
            )
            if conn_key_cls is not None:
                conn_key = conn_key_cls(
                    "example.invalid", 443, True, None, None, None, None
                )
                return dns_err_cls(conn_key, OSError("dns failure"))
        except Exception:
            pass
        return OSError("dns failure")

    # 1. BUG_REPRO: fail twice with DNS / timeout errors, recover on 3rd attempt
    attempts = 0
    recovered_evt = threading.Event()
    in_startup_evt = threading.Event()
    mode = {"kind": "recover"}

    class _StubCfg:
        enabled = True
        name = "selftest"

    class _StubXiaoGPTBridge:
        def __init__(self, config: Any) -> None:
            self.config = config
            self.stop_event = asyncio.Event()
            self.device_id = ""
            self.shutdown_called = False

        def request_stop(self) -> None:
            self.stop_event.set()

        async def on_doubao_auth_refreshed(
            self, _conversation_id: str
        ) -> dict[str, Any]:
            return {"replayed": False, "query_chars": 0}

        async def run(self) -> None:
            nonlocal attempts
            attempts += 1
            try:
                if mode["kind"] == "recover":
                    if attempts == 1:
                        raise _make_dns_error()
                    if attempts == 2:
                        raise timeout_err_cls("connect timeout")
                    self.device_id = "dev-recovered"
                    recovered_evt.set()
                    await self.stop_event.wait()
                elif mode["kind"] == "config_error":
                    raise XiaoAIConfigError("missing credentials")
                elif mode["kind"] == "slow_backoff":
                    raise _make_dns_error()
                elif mode["kind"] == "blocking_startup":
                    in_startup_evt.set()
                    await asyncio.sleep(30.0)
                    self.device_id = "dev-late"
                    await self.stop_event.wait()
            finally:
                self.shutdown_called = True

    cfg = _StubCfg()
    try:
        _m_ve_xiaoai_bridge.XiaoGPTBridge = cast(Any, _StubXiaoGPTBridge)

        # Case A: DNS + Timeout -> auto-recover on attempt 3
        bt = XiaoAIBridgeThread(cfg, retry_backoff_base=0.02, retry_backoff_max=0.05)
        bt.start()
        try:
            assert recovered_evt.wait(timeout=3.0), (
                f"bridge did not recover (attempts={attempts})"
            )
            assert attempts == 3, f"expected 3 attempts, got {attempts}"
        finally:
            t0 = time.monotonic()
            bt.stop(timeout=2.0)
            assert time.monotonic() - t0 < 1.0

        # Case B: XiaoAIConfigError -> immediate exit without retry
        attempts = 0
        mode["kind"] = "config_error"
        bt_cfg = XiaoAIBridgeThread(
            cfg, retry_backoff_base=0.02, retry_backoff_max=0.05
        )
        bt_cfg.start()
        assert bt_cfg.thread is not None
        bt_cfg.thread.join(timeout=2.0)
        assert not bt_cfg.thread.is_alive(), (
            "XiaoAIConfigError should exit without retry"
        )
        assert attempts == 1, f"expected 1 attempt on config error, got {attempts}"
        bt_cfg.stop(timeout=1.0)

        # Case C: stop() during long backoff + notify_doubao_auth_refreshed() safe during backoff
        attempts = 0
        mode["kind"] = "slow_backoff"
        bt_bo = XiaoAIBridgeThread(cfg, retry_backoff_base=5.0, retry_backoff_max=10.0)
        bt_bo.start()
        try:
            deadline = time.monotonic() + 2.0
            while attempts < 1 and time.monotonic() < deadline:
                time.sleep(0.01)
            time.sleep(0.05)
            res = bt_bo.notify_doubao_auth_refreshed("conv-1", timeout=1.0)
            assert res.get("notified") is False
            t0 = time.monotonic()
            bt_bo.stop(timeout=2.0)
            elapsed = time.monotonic() - t0
            assert elapsed < 1.0, f"stop() during backoff took too long: {elapsed:.2f}s"
        finally:
            bt_bo.stop(timeout=1.0)

        # Case D: stop() during blocking _startup() + notify_doubao_auth_refreshed() safe before device_id
        attempts = 0
        in_startup_evt.clear()
        mode["kind"] = "blocking_startup"
        bt_st = XiaoAIBridgeThread(cfg, retry_backoff_base=0.02, retry_backoff_max=0.05)
        bt_st.start()
        try:
            assert in_startup_evt.wait(timeout=2.0)
            res2 = bt_st.notify_doubao_auth_refreshed("conv-2", timeout=1.0)
            assert res2.get("notified") is False
            t0 = time.monotonic()
            bt_st.stop(timeout=2.0)
            elapsed = time.monotonic() - t0
            assert elapsed < 1.0, f"stop() during startup took too long: {elapsed:.2f}s"
        finally:
            bt_st.stop(timeout=1.0)
    finally:
        _m_ve_xiaoai_bridge.XiaoGPTBridge = orig_bridge_cls

    # Case E: Real XiaoGPTBridge.run() monitors watcher_task unexpected exception vs clean return / stop
    async def _test_real_bridge_run_watcher_monitoring() -> None:
        def _make_real_bridge(
            watch_fn: Any,
        ) -> tuple[_m_ve_xiaoai_bridge.XiaoGPTBridge, list[int]]:
            bridge = _m_ve_xiaoai_bridge.XiaoGPTBridge.__new__(
                _m_ve_xiaoai_bridge.XiaoGPTBridge
            )
            bridge.stop_event = asyncio.Event()
            bridge.local_miio = None
            bridge.local_status_task = None
            bridge.watcher_task = None
            shutdown_calls: list[int] = []

            async def _fake_startup() -> None:
                return None

            async def _fake_shutdown() -> None:
                shutdown_calls.append(1)

            bridge._startup = cast(Any, _fake_startup)
            bridge._watch_conversations = cast(Any, watch_fn)
            bridge._shutdown = cast(Any, _fake_shutdown)
            return bridge, shutdown_calls

        # E1: watcher_task raises unexpected exception -> propagates out of run()
        async def _watch_boom() -> None:
            raise RuntimeError("watcher crashed unexpectedly")

        b_err, sh_err = _make_real_bridge(_watch_boom)
        raised = False
        try:
            await b_err.run()
        except RuntimeError as exc:
            assert "watcher crashed unexpectedly" in str(exc)
            raised = True
        assert raised, (
            "XiaoGPTBridge.run() must re-raise unexpected watcher_task exception"
        )
        assert len(sh_err) == 1

        # E2: watcher_task returns cleanly (e.g. non-recoverable auth exit) -> clean exit without raising
        async def _watch_clean_return() -> None:
            return None

        b_clean, sh_clean = _make_real_bridge(_watch_clean_return)
        await b_clean.run()
        assert len(sh_clean) == 1

        # E3: stop_event.set() fires while watcher_task is running -> clean exit without raising
        async def _watch_forever() -> None:
            await asyncio.sleep(30.0)

        b_stop, sh_stop = _make_real_bridge(_watch_forever)
        run_task = asyncio.create_task(b_stop.run())
        await asyncio.sleep(0.02)
        b_stop.request_stop()
        await asyncio.wait_for(run_task, timeout=2.0)
        assert len(sh_stop) == 1

    asyncio.run(_test_real_bridge_run_watcher_monitoring())

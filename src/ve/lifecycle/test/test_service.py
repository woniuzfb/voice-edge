from __future__ import annotations

from typing import (
    Any,
    cast,
)
import asyncio
import errno
import ve.ble.remote as _m_ve_ble_remote
import json
import os
import queue
import socket
import subprocess
import tempfile
import threading
import time

from ve.testing.registry import selftest
from ve.core.paths import _ve_patch_global
import ve.audio.route_monitor as _m_ve_audio_route_monitor
import ve.audio.utils as _m_ve_audio_utils
import ve.core.config as _m_ve_core_config
import ve.gemini.robin.relay_client as _m_ve_gemini_robin_relay_client
from ve.audio.route_monitor import _audio_route_monitor_reader
from ve.ble.remote import _ble_remote_scanner_thread
from ve.browser.auth_sync import AuthSyncServer
from ve.core.config import (
    AUDIO_ROUTE_MONITOR_PROCESS_LOCK,
    AUDIO_ROUTE_MONITOR_READY,
    AUDIO_ROUTE_MONITOR_STOP,
    _BLE_REMOTE_STOP,
    _BLE_REMOTE_SUBSCRIBERS,
    _BLE_REMOTE_SUBSCRIBERS_LOCK,
)
from ve.gemini.robin.relay_client import (
    _RelayAuthFailed,
    _VoiceEdgeRelayClient,
)


@selftest(domain="lifecycle.service", inline=True)
def _self_test_background_services_auto_recovery() -> None:
    """Verify BLE scanner, Relay client, AudioRouteMonitor reader, and AuthSyncServer auto-recover."""
    pass
    pass
    pass
    pass
    pass
    pass
    pass
    pass
    pass
    pass
    pass
    pass
    pass
    pass

    # 1. BLE remote scanner thread auto-recovery + zero stop_forwarder thread leak
    orig_bleak = _m_ve_ble_remote.BleakScanner
    ble_attempts = 0
    ble_started = threading.Event()
    ble_sub: queue.Queue[dict[str, Any]] = queue.Queue()

    class _StubBleakScanner:
        def __init__(self, detection_callback: Any = None) -> None:
            self.detection_callback = detection_callback

        async def start(self) -> None:
            nonlocal ble_attempts
            ble_attempts += 1
            if ble_attempts == 1:
                raise RuntimeError("transient ble adapter error")
            ble_started.set()

        async def stop(self) -> None:
            return None

    _BLE_REMOTE_STOP.clear()
    with _BLE_REMOTE_SUBSCRIBERS_LOCK:
        _BLE_REMOTE_SUBSCRIBERS.add(ble_sub)
    try:
        _m_ve_ble_remote.BleakScanner = cast(Any, _StubBleakScanner)
        ble_thread = threading.Thread(
            target=_ble_remote_scanner_thread,
            kwargs={"retry_backoff_base": 0.02, "retry_backoff_max": 0.05},
            daemon=True,
        )
        ble_thread.start()
        assert ble_started.wait(timeout=3.0), (
            "BLE scanner did not recover on 2nd attempt"
        )
        assert ble_attempts == 2
        err_ev = ble_sub.get(timeout=1.0)
        assert err_ev.get("type") == "BLE_REMOTE_ERROR"
        _BLE_REMOTE_STOP.set()
        ble_thread.join(timeout=2.0)
        assert not ble_thread.is_alive()
        leaked = [
            t
            for t in threading.enumerate()
            if t.name == "BleMiBeaconRemoteStop" and t.is_alive()
        ]
        assert not leaked, f"Leaked BleMiBeaconRemoteStop threads: {leaked}"
    finally:
        _BLE_REMOTE_STOP.clear()
        with _BLE_REMOTE_SUBSCRIBERS_LOCK:
            _BLE_REMOTE_SUBSCRIBERS.discard(ble_sub)
        _m_ve_ble_remote.BleakScanner = orig_bleak

    # 2. _VoiceEdgeRelayClient unexpected exception recovery + interruptible stop + auth_failed preservation
    orig_relay_url = _m_ve_gemini_robin_relay_client._relay_url
    orig_relay_token = _m_ve_gemini_robin_relay_client._relay_transport_token
    try:
        _m_ve_gemini_robin_relay_client._relay_url = cast(
            Any, lambda: "wss://relay.invalid/ws"
        )
        _m_ve_gemini_robin_relay_client._relay_transport_token = cast(
            Any, lambda: "tok-selftest"
        )

        # 2a: unexpected RuntimeError -> recover on attempt 2, stop() interrupts quickly
        orig_relay_init = (
            _m_ve_gemini_robin_relay_client._VE_RELAY_RECONNECT_INITIAL_SECONDS
        )
        _ve_patch_global("_VE_RELAY_RECONNECT_INITIAL_SECONDS", 0.02)
        relay_attempts = 0
        relay_recovered = threading.Event()
        client = _VoiceEdgeRelayClient()

        async def _stub_session_recover(_url: str) -> None:
            nonlocal relay_attempts
            relay_attempts += 1
            if relay_attempts == 1:
                raise RuntimeError("unexpected relay error")
            relay_recovered.set()
            await asyncio.sleep(30.0)

        client._session_once = cast(Any, _stub_session_recover)
        relay_thread = threading.Thread(target=client._thread_main, daemon=True)
        client._thread = relay_thread
        relay_thread.start()
        try:
            assert relay_recovered.wait(timeout=3.0), "Relay client did not recover"
            assert relay_attempts == 2
            t0 = time.monotonic()
            client.stop()
            relay_thread.join(timeout=2.0)
            assert not relay_thread.is_alive()
            assert time.monotonic() - t0 < 0.5
        finally:
            client.stop()
            relay_thread.join(timeout=1.0)
            _ve_patch_global("_VE_RELAY_RECONNECT_INITIAL_SECONDS", orig_relay_init)

        # 2b: stop() during backoff exits in < 0.5s
        backoff_entered = threading.Event()
        client_bo = _VoiceEdgeRelayClient()

        async def _stub_session_fail(_url: str) -> None:
            backoff_entered.set()
            raise RuntimeError("fail once for backoff")

        client_bo._session_once = cast(Any, _stub_session_fail)
        bo_thread = threading.Thread(target=client_bo._thread_main, daemon=True)
        client_bo._thread = bo_thread
        bo_thread.start()
        try:
            assert backoff_entered.wait(timeout=2.0)
            time.sleep(0.05)
            t0 = time.monotonic()
            client_bo.stop()
            bo_thread.join(timeout=2.0)
            assert not bo_thread.is_alive()
            assert time.monotonic() - t0 < 0.5
        finally:
            client_bo.stop()
            bo_thread.join(timeout=1.0)

        # 2c: _RelayAuthFailed stops immediately without retry
        auth_attempts = 0
        client_auth = _VoiceEdgeRelayClient()

        async def _stub_session_auth_fail(_url: str) -> None:
            nonlocal auth_attempts
            auth_attempts += 1
            raise _RelayAuthFailed("401")

        client_auth._session_once = cast(Any, _stub_session_auth_fail)
        auth_thread = threading.Thread(target=client_auth._thread_main, daemon=True)
        client_auth._thread = auth_thread
        auth_thread.start()
        auth_thread.join(timeout=2.0)
        assert not auth_thread.is_alive()
        assert client_auth.auth_failed is True
        assert auth_attempts == 1
    finally:
        _m_ve_gemini_robin_relay_client._relay_url = orig_relay_url
        _m_ve_gemini_robin_relay_client._relay_transport_token = orig_relay_token

    # 3. _audio_route_monitor_reader auto-restart + no orphan process on stop
    orig_swift = _m_ve_core_config.AUDIO_ROUTE_MONITOR_SWIFT
    orig_ensure_bin = _m_ve_audio_route_monitor._ensure_audio_route_monitor_binary
    orig_popen = subprocess.Popen
    orig_reap = _m_ve_audio_utils._terminate_and_reap_process
    orig_proc = _m_ve_core_config.AUDIO_ROUTE_MONITOR_PROCESS
    orig_snap = _m_ve_core_config.AUDIO_ROUTE_LAST_SWIFT_SNAPSHOT
    orig_ready = AUDIO_ROUTE_MONITOR_READY.is_set()
    orig_out_id = _m_ve_core_config.AUDIO_ROUTE_LAST_OUTPUT_ID
    orig_out_name = _m_ve_core_config.AUDIO_ROUTE_LAST_OUTPUT_NAME
    orig_in_id = _m_ve_core_config.AUDIO_ROUTE_LAST_INPUT_ID
    orig_in_name = _m_ve_core_config.AUDIO_ROUTE_LAST_INPUT_NAME
    orig_default_in_id = _m_ve_core_config._AUDIO_DEFAULT_INPUT_ID
    orig_input_ids = _m_ve_core_config._AUDIO_INPUT_DEVICE_IDS
    popen_calls = 0
    reaped_pids: list[int] = []
    second_proc_release = threading.Event()
    second_proc_started = threading.Event()

    class _FakeMonitorProc:
        def __init__(self, pid: int, lines: list[str], rc: int, block: bool) -> None:
            self.pid = pid
            self._rc = rc
            self._block = block
            self.stdout = self._iter_lines(lines)

        def _iter_lines(self, lines: list[str]) -> Any:
            for item in lines:
                yield item
            if self._block:
                second_proc_started.set()
                second_proc_release.wait(timeout=3.0)

        def wait(self, timeout: float | None = None) -> int:
            del timeout
            return self._rc

        def poll(self) -> int | None:
            return (
                None if (self._block and not second_proc_release.is_set()) else self._rc
            )

    def _fake_popen(*_args: Any, **_kwargs: Any) -> Any:
        nonlocal popen_calls
        popen_calls += 1
        if popen_calls == 1:
            return _FakeMonitorProc(1001, [], 1, False)
        return _FakeMonitorProc(
            1002,
            [
                json.dumps(
                    {
                        "type": "started",
                        "default_output_id": 77,
                        "default_output_name": "TestSpeaker",
                    }
                )
                + "\n"
            ],
            0,
            True,
        )

    def _fake_reap(proc: Any) -> None:
        reaped_pids.append(int(getattr(proc, "pid", 0)))
        second_proc_release.set()

    with tempfile.TemporaryDirectory() as tmpdir:
        dummy_swift = os.path.join(tmpdir, "monitor.swift")
        with open(dummy_swift, "w", encoding="utf-8") as fh:
            fh.write("// synthetic\n")
        AUDIO_ROUTE_MONITOR_STOP.clear()
        AUDIO_ROUTE_MONITOR_READY.clear()
        _m_ve_core_config.AUDIO_ROUTE_LAST_SWIFT_SNAPSHOT = None
        try:
            _m_ve_core_config.AUDIO_ROUTE_MONITOR_SWIFT = dummy_swift
            _m_ve_audio_route_monitor._ensure_audio_route_monitor_binary = cast(
                Any, lambda _b, _s: True
            )
            subprocess.Popen = cast(Any, _fake_popen)
            _m_ve_audio_utils._terminate_and_reap_process = cast(Any, _fake_reap)

            mon_thread = threading.Thread(
                target=_audio_route_monitor_reader,
                kwargs={"retry_backoff_base": 0.02, "retry_backoff_max": 0.05},
                daemon=True,
            )
            mon_thread.start()
            assert second_proc_started.wait(timeout=3.0), (
                "Audio monitor did not restart"
            )
            assert popen_calls == 2
            assert AUDIO_ROUTE_MONITOR_READY.is_set()
            assert (
                isinstance(_m_ve_core_config.AUDIO_ROUTE_LAST_SWIFT_SNAPSHOT, dict)
                and _m_ve_core_config.AUDIO_ROUTE_LAST_SWIFT_SNAPSHOT.get(
                    "default_output_id"
                )
                == 77
            )
            AUDIO_ROUTE_MONITOR_STOP.set()
            second_proc_release.set()
            mon_thread.join(timeout=2.0)
            assert not mon_thread.is_alive()
            with AUDIO_ROUTE_MONITOR_PROCESS_LOCK:
                assert _m_ve_core_config.AUDIO_ROUTE_MONITOR_PROCESS is None
            assert 1001 in reaped_pids and 1002 in reaped_pids
        finally:
            AUDIO_ROUTE_MONITOR_STOP.clear()
            if orig_ready:
                AUDIO_ROUTE_MONITOR_READY.set()
            else:
                AUDIO_ROUTE_MONITOR_READY.clear()
            _m_ve_core_config.AUDIO_ROUTE_MONITOR_SWIFT = orig_swift
            _m_ve_audio_route_monitor._ensure_audio_route_monitor_binary = (
                orig_ensure_bin
            )
            subprocess.Popen = orig_popen
            _m_ve_audio_utils._terminate_and_reap_process = orig_reap
            with AUDIO_ROUTE_MONITOR_PROCESS_LOCK:
                _m_ve_core_config.AUDIO_ROUTE_MONITOR_PROCESS = orig_proc
            _m_ve_core_config.AUDIO_ROUTE_LAST_SWIFT_SNAPSHOT = orig_snap
            _m_ve_core_config.AUDIO_ROUTE_LAST_OUTPUT_ID = orig_out_id
            _m_ve_core_config.AUDIO_ROUTE_LAST_OUTPUT_NAME = orig_out_name
            _m_ve_core_config.AUDIO_ROUTE_LAST_INPUT_ID = orig_in_id
            _m_ve_core_config.AUDIO_ROUTE_LAST_INPUT_NAME = orig_in_name
            _m_ve_core_config._AUDIO_DEFAULT_INPUT_ID = orig_default_in_id
            _m_ve_core_config._AUDIO_INPUT_DEVICE_IDS = orig_input_ids

    # 4. AuthSyncServer._serve transient OSError retry + EBADF clean exit
    with tempfile.TemporaryDirectory() as tmpdir:
        srv = AuthSyncServer(os.path.join(tmpdir, "auth.sock"))
        accept_calls = 0
        s_client, s_peer = socket.socketpair()
        s_peer.close()

        class _FakeListenSock:
            def accept(self) -> tuple[socket.socket, str]:
                nonlocal accept_calls
                accept_calls += 1
                if accept_calls == 1:
                    raise OSError(errno.EMFILE, "too many open files")
                if accept_calls == 2:
                    return s_client, ""
                raise OSError(errno.EBADF, "bad file descriptor")

        srv._sock = cast(Any, _FakeListenSock())
        try:
            srv._serve()
            assert accept_calls == 3, f"expected 3 accept calls, got {accept_calls}"
        finally:
            srv._stop.set()
            with srv._clients_lock:
                threads = list(srv._client_threads)
            for t in threads:
                t.join(timeout=1.0)
            try:
                s_client.close()
            except OSError:
                pass

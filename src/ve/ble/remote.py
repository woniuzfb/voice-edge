from __future__ import annotations

from cryptography.hazmat.primitives.ciphers.aead import AESCCM
from typing import (
    Any,
)
from bleak import BleakScanner
from cryptography.exceptions import InvalidTag
from starlette.responses import JSONResponse, StreamingResponse
import asyncio
from collections import deque
import json
import queue
import re
import sys
import threading

import ve.core.config as _m_ve_core_config
from ve.core.config import (
    VE_BLE_REMOTE_ENABLED,
    VE_BLE_REMOTE_KEY,
    VE_BLE_REMOTE_MAC,
    _BLE_REMOTE_ACTIONS,
    _BLE_REMOTE_SERVICE_UUID_NORM,
    _BLE_REMOTE_STOP,
    _BLE_REMOTE_SUBSCRIBERS,
    _BLE_REMOTE_SUBSCRIBERS_LOCK,
    _BLE_REMOTE_THREAD_LOCK,
    _app_log,
    _http_log,
)


def _ble_remote_decrypt_frame(frame: bytes) -> tuple[int, bytes] | None:
    """Authenticate one MiBeacon frame and return its counter and plaintext."""

    key_hex = re.sub(r"[^0-9a-fA-F]", "", VE_BLE_REMOTE_KEY)
    mac_hex = re.sub(r"[^0-9a-fA-F]", "", VE_BLE_REMOTE_MAC)
    if len(key_hex) != 32 or len(mac_hex) != 12:
        raise ValueError("VE_BLE_REMOTE_KEY or VE_BLE_REMOTE_MAC is invalid")
    expected_mac = bytes.fromhex(mac_hex)[::-1]
    if len(frame) < 18 or frame[5:11] != expected_mac:
        return None

    counter = frame[4]
    nonce = frame[5:11] + frame[2:5] + frame[-7:-4]
    try:
        plaintext = AESCCM(bytes.fromhex(key_hex), tag_length=4).decrypt(
            nonce, frame[11:-7] + frame[-4:], b"\x11"
        )
    except InvalidTag:
        return None
    return counter, plaintext


def _ble_remote_event(counter: int, plaintext: bytes) -> dict[str, Any] | None:
    """Build a remote event for one recognized authenticated payload."""

    action = _BLE_REMOTE_ACTIONS.get(plaintext)
    if action is None:
        return None
    return {
        "type": "BLE_REMOTE",
        "action": action,
        "counter": counter,
        "plaintext": plaintext.hex(),
    }


def _ble_advertisement_service_data(advertisement: Any) -> dict[str, bytes]:
    return {
        str(uuid).casefold(): bytes(value)
        for uuid, value in advertisement.service_data.items()
    }


def _ble_remote_decrypt_advertisement(
    advertisement: Any,
) -> tuple[bytes, int, bytes] | None:
    """Extract and authenticate the configured MiBeacon remote advertisement."""

    frame = _ble_advertisement_service_data(advertisement).get(
        _BLE_REMOTE_SERVICE_UUID_NORM
    )
    if frame is None:
        return None
    decoded = _ble_remote_decrypt_frame(frame)
    if decoded is None:
        return None
    counter, plaintext = decoded
    return frame, counter, plaintext


def _ble_scan_is_remote_candidate(name: str, advertisement: Any) -> bool:
    """Match the same remote hints used by the standalone scan.py helper."""

    keywords = ("yeelink", "ylyk", "remote", "rc", "miot", "xiaomi")
    lower_name = name.casefold()
    service_data = _ble_advertisement_service_data(advertisement)
    is_named_remote = any(keyword in lower_name for keyword in keywords)
    is_mibeacon = any(
        uuid.startswith("0000fe9f") or uuid.startswith("0000fe95")
        for uuid in service_data
    )
    manufacturer_text = str(advertisement.manufacturer_data).casefold()
    return is_named_remote or is_mibeacon or "yeel" in manufacturer_text


async def _run_ble_scan_cli() -> None:
    """Continuously list each nearby BLE device once, highlighting remotes."""

    print("🔍 开始扫描周围的 BLE 蓝牙设备...", flush=True)
    print("👉 【重要】请现在频繁按压你的遥控器按键，以便发出广播！\n", flush=True)
    print(f"{'MAC 地址 / UUID':<38} | {'信号 RSSI':<9} | {'设备名称':<20}")
    print("-" * 75, flush=True)
    seen_addresses: set[str] = set()

    def detection_callback(device: Any, advertisement: Any) -> None:
        address = str(getattr(device, "address", "") or "unknown")
        if address in seen_addresses:
            return
        seen_addresses.add(address)
        name = str(
            getattr(device, "name", None)
            or getattr(advertisement, "local_name", None)
            or "未知设备"
        )
        rssi = getattr(advertisement, "rssi", None)
        rssi_text = f"{rssi} dBm" if rssi is not None else "未知"
        if _ble_scan_is_remote_candidate(name, advertisement):
            print(
                f"🎯 [找到疑似遥控器!] {address:<25} | {rssi_text:<9} | {name}",
                flush=True,
            )
            service_uuids = sorted(_ble_advertisement_service_data(advertisement))
            print(f"   └── 广播数据 Service Data: {service_uuids}", flush=True)
        else:
            print(
                f"   [普通 BLE 设备]   {address:<25} | {rssi_text:<9} | {name}",
                flush=True,
            )

    scanner = BleakScanner(detection_callback=detection_callback)
    await scanner.start()
    try:
        await asyncio.Event().wait()
    finally:
        await scanner.stop()


async def _run_ble_listen_cli() -> None:
    """Print decrypted button payload hex values for one MiBeacon remote."""

    service_uuid = _BLE_REMOTE_SERVICE_UUID_NORM
    if not VE_BLE_REMOTE_MAC.strip() or not service_uuid:
        raise ValueError(
            "--ble-listen requires VE_BLE_REMOTE_MAC and VE_BLE_REMOTE_SERVICE_UUID"
        )
    key_hex = re.sub(r"[^0-9a-fA-F]", "", VE_BLE_REMOTE_KEY)
    if len(key_hex) != 32:
        raise ValueError(
            "--ble-listen requires a 16-byte VE_BLE_REMOTE_KEY to decrypt "
            "MiBeacon button payloads"
        )

    seen: deque[tuple[int, bytes]] = deque(maxlen=64)

    def on_advertisement(_device: Any, advertisement: Any) -> None:
        decoded = _ble_remote_decrypt_advertisement(advertisement)
        if decoded is None:
            return
        frame, counter, plaintext = decoded
        signature = (counter, frame[-7:])
        if signature in seen:
            return
        seen.append(signature)
        action = _BLE_REMOTE_ACTIONS.get(plaintext)
        suffix = f" action={action}" if action is not None else ""
        print(f"{plaintext.hex()}{suffix}", flush=True)

    print(
        f"BLE listen started for {VE_BLE_REMOTE_MAC} service={service_uuid}",
        file=sys.stderr,
        flush=True,
    )
    scanner = BleakScanner(detection_callback=on_advertisement)
    await scanner.start()
    try:
        await asyncio.Event().wait()
    finally:
        await scanner.stop()


def _run_ble_cli_from_argv(argv: list[str]) -> bool:
    commands = [option for option in ("--ble-scan", "--ble-listen") if option in argv]
    if not commands:
        return False
    if len(commands) != 1 or argv != commands:
        print(
            "Usage: python voice_edge.py (--ble-scan | --ble-listen)",
            file=sys.stderr,
        )
        raise SystemExit(2)
    try:
        asyncio.run(
            _run_ble_scan_cli()
            if commands[0] == "--ble-scan"
            else _run_ble_listen_cli()
        )
    except KeyboardInterrupt:
        print("BLE monitoring stopped", file=sys.stderr)
        raise SystemExit(0) from None
    except Exception as exc:
        print(f"BLE monitoring failed: {exc}", file=sys.stderr)
        raise SystemExit(1) from exc
    raise SystemExit(0)


def _ble_remote_publish(event: dict[str, Any]) -> None:
    with _BLE_REMOTE_SUBSCRIBERS_LOCK:
        subscribers = tuple(_BLE_REMOTE_SUBSCRIBERS)
    for subscriber in subscribers:
        try:
            subscriber.put_nowait(event)
        except queue.Full:
            try:
                subscriber.get_nowait()
            except queue.Empty:
                pass
            try:
                subscriber.put_nowait(event)
            except queue.Full:
                pass


def _ble_remote_scanner_thread(
    retry_backoff_base: float = 1.0,
    retry_backoff_max: float = 30.0,
) -> None:
    consecutive_failures = 0
    base = max(0.01, float(retry_backoff_base))
    max_delay = max(base, float(retry_backoff_max))

    async def run_scanner() -> None:
        nonlocal consecutive_failures
        seen: deque[tuple[int, bytes]] = deque(maxlen=64)

        def on_advertisement(_device: Any, advertisement: Any) -> None:
            decoded = _ble_remote_decrypt_advertisement(advertisement)
            if decoded is None:
                return
            frame, counter, plaintext = decoded
            event = _ble_remote_event(counter, plaintext)
            if event is None:
                return
            signature = (counter, frame[-7:])
            if signature in seen:
                return
            seen.append(signature)
            _ble_remote_publish(event)
            _app_log.debug(
                "BLE remote action=%s counter=%d plaintext=%s",
                event["action"],
                event["counter"],
                event["plaintext"],
            )

        scanner = BleakScanner(detection_callback=on_advertisement)
        stop_event = asyncio.Event()
        event_loop = asyncio.get_running_loop()
        attempt_done = threading.Event()

        def forward_stop_request() -> None:
            while not attempt_done.is_set():
                if _BLE_REMOTE_STOP.wait(timeout=0.2):
                    try:
                        event_loop.call_soon_threadsafe(stop_event.set)
                    except RuntimeError:
                        pass
                    return

        stop_forwarder = threading.Thread(
            target=forward_stop_request,
            name="BleMiBeaconRemoteStop",
            daemon=True,
        )
        stop_forwarder.start()
        started = False
        try:
            await scanner.start()
            started = True
            consecutive_failures = 0
            _app_log.info("BLE remote scanner started for MAC %s", VE_BLE_REMOTE_MAC)
            await stop_event.wait()
        finally:
            attempt_done.set()
            stop_forwarder.join(timeout=1.0)
            if started:
                try:
                    await scanner.stop()
                except Exception as stop_exc:
                    _app_log.debug("BLE remote scanner stop failed: %s", stop_exc)

    while not _BLE_REMOTE_STOP.is_set():
        try:
            asyncio.run(run_scanner())
            if _BLE_REMOTE_STOP.is_set():
                break
        except Exception as exc:
            if _BLE_REMOTE_STOP.is_set():
                break
            consecutive_failures += 1
            delay = min(max_delay, base * (2 ** min(consecutive_failures - 1, 5)))
            if consecutive_failures == 1 or consecutive_failures % 10 == 0:
                _app_log.warning(
                    "BLE remote scanner error (attempt=%d); retrying in %.2fs: %s",
                    consecutive_failures,
                    delay,
                    exc,
                )
            else:
                _app_log.debug(
                    "BLE remote scanner error (attempt=%d); retrying in %.2fs: %s",
                    consecutive_failures,
                    delay,
                    exc,
                )
            _ble_remote_publish({"type": "BLE_REMOTE_ERROR", "message": str(exc)})
            if _BLE_REMOTE_STOP.wait(timeout=delay):
                break


def _ensure_ble_remote_scanner() -> None:
    pass
    if not VE_BLE_REMOTE_ENABLED or _BLE_REMOTE_STOP.is_set():
        return
    key_hex = re.sub(r"[^0-9a-fA-F]", "", VE_BLE_REMOTE_KEY)
    mac_hex = re.sub(r"[^0-9a-fA-F]", "", VE_BLE_REMOTE_MAC)
    if len(key_hex) != 32 or len(mac_hex) != 12:
        _app_log.error(
            "BLE remote scanner disabled: VE_BLE_REMOTE_KEY must be 32 hex "
            "characters and VE_BLE_REMOTE_MAC must be 12 hex characters"
        )
        return
    if not _BLE_REMOTE_SERVICE_UUID_NORM:
        _app_log.error(
            "BLE remote scanner disabled: VE_BLE_REMOTE_SERVICE_UUID is empty"
        )
        return
    with _BLE_REMOTE_THREAD_LOCK:
        if (
            _m_ve_core_config._BLE_REMOTE_THREAD is not None
            and _m_ve_core_config._BLE_REMOTE_THREAD.is_alive()
        ):
            return
        _m_ve_core_config._BLE_REMOTE_THREAD = threading.Thread(
            target=_ble_remote_scanner_thread, name="BleMiBeaconRemote", daemon=True
        )
        _m_ve_core_config._BLE_REMOTE_THREAD.start()


def _stop_ble_remote_scanner() -> None:
    first_stop = not _BLE_REMOTE_STOP.is_set()
    _BLE_REMOTE_STOP.set()
    if first_stop:
        # Wake every long-lived StreamingResponse before Uvicorn begins its
        # graceful shutdown. Otherwise each response can remain blocked in
        # queue.get() until its 15-second keepalive timeout and Uvicorn cancels
        # the ASGI task after timeout_graceful_shutdown.
        _ble_remote_publish({"type": "BLE_REMOTE_SHUTDOWN"})
    thread = _m_ve_core_config._BLE_REMOTE_THREAD
    if thread is not None and thread.is_alive():
        thread.join(timeout=2.0)


async def ble_remote_events_api(request):
    """Stream BLE button events as newline-delimited JSON."""
    client_host = request.client.host if request.client is not None else None
    debug = request.query_params.get("debug") == "1"
    if debug:
        _http_log.info(
            "BLE remote event stream request: client=%s debug=%s enabled=%s",
            client_host,
            debug,
            VE_BLE_REMOTE_ENABLED,
        )
    if client_host not in {"127.0.0.1", "::1"}:
        _http_log.warning("BLE remote event stream rejected: client=%s", client_host)
        return JSONResponse({"error": "local access only"}, status_code=403)
    if not VE_BLE_REMOTE_ENABLED:
        _http_log.warning("BLE remote event stream rejected: BLE remote disabled")
        return JSONResponse({"error": "BLE remote disabled"}, status_code=503)

    subscriber: queue.Queue = queue.Queue(maxsize=32)
    with _BLE_REMOTE_SUBSCRIBERS_LOCK:
        _BLE_REMOTE_SUBSCRIBERS.add(subscriber)
    _ensure_ble_remote_scanner()
    if debug:
        _http_log.info("BLE remote event stream connected: client=%s", client_host)

    async def stream():
        try:
            yield b'{"type":"BLE_REMOTE_READY"}\n'
            # A client can connect *inside* the shutdown window, i.e. after
            # _stop_ble_remote_scanner() has already published its one-shot
            # BLE_REMOTE_SHUTDOWN marker. Such a late subscriber is registered
            # too late to receive that broadcast, so without this guard it would
            # block in queue.get() until Uvicorn force-cancels the ASGI task at
            # timeout_graceful_shutdown, surfacing an uncaught CancelledError
            # ("Exception in ASGI application") in the logs. Detect the already
            # -set stop flag and end the stream immediately instead.
            if _BLE_REMOTE_STOP.is_set():
                if debug:
                    _http_log.info(
                        "BLE remote event stream closing for shutdown: client=%s",
                        client_host,
                    )
                yield b'{"type":"BLE_REMOTE_SHUTDOWN"}\n'
                return
            while True:
                try:
                    event = await asyncio.to_thread(subscriber.get, True, 15.0)
                except queue.Empty:
                    # Fall through to shutdown if the stop flag was raised while
                    # we were parked in queue.get() but the wake-up broadcast
                    # never reached this subscriber (do not rely solely on the
                    # one-shot BLE_REMOTE_SHUTDOWN event to unblock).
                    if _BLE_REMOTE_STOP.is_set():
                        break
                    yield b'{"type":"KEEPALIVE"}\n'
                    continue
                if (
                    event.get("type") == "BLE_REMOTE_SHUTDOWN"
                    or _BLE_REMOTE_STOP.is_set()
                ):
                    if debug:
                        _http_log.info(
                            "BLE remote event stream closing for shutdown: client=%s",
                            client_host,
                        )
                    break
                if debug:
                    _http_log.info(
                        "BLE remote event stream send: client=%s type=%s action=%s counter=%s",
                        client_host,
                        event.get("type"),
                        event.get("action"),
                        event.get("counter"),
                    )
                yield json.dumps(event, separators=(",", ":")).encode() + b"\n"
        finally:
            with _BLE_REMOTE_SUBSCRIBERS_LOCK:
                _BLE_REMOTE_SUBSCRIBERS.discard(subscriber)
            if debug:
                _http_log.info(
                    "BLE remote event stream disconnected: client=%s", client_host
                )

    return StreamingResponse(
        stream(),
        media_type="application/x-ndjson",
        headers={"Cache-Control": "no-store", "X-Accel-Buffering": "no"},
    )

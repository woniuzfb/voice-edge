from __future__ import annotations

from pathlib import Path
import errno
import json
import os
import re
import socket
import subprocess
import sys
import threading
import time

from ve.browser.deepseek import (
    DEEPSEEK_BROWSER_RUNTIME,
    DEEPSEEK_SIGN_IN_URL,
)
from ve.browser.doubao.client import DOUBAO_RUNTIME
from ve.browser.doubao.db import (
    _write_native_host_manifest,
    _write_private_file_if_changed,
)
from ve.browser.qwen import QWEN_BROWSER_RUNTIME
from ve.browser.router import (
    _browser_state_mutate,
    _browser_state_report,
)
from ve.core.config import (
    _auth_log,
    _deepseek_log,
    _doubao_log,
    _qwen_log,
    _ve_env_flag,
)

# Local-only Firefox/Chrome authentication synchronization.  The WebExtension sends
# structured cookies through Native Messaging to a Unix-domain socket;
# raw credential values are never logged.
AUTH_SYNC_ENABLED = _ve_env_flag("AUTH_SYNC_ENABLED", "1")

AUTH_SYNC_NATIVE_HOST_NAME = os.getenv(
    "AUTH_SYNC_NATIVE_HOST_NAME", "com.voice_edge.auth_bridge"
).strip()

AUTH_SYNC_NATIVE_HOST_DIR = Path.home() / ".voice-edge" / "native-host"

AUTH_SYNC_NATIVE_HOST_PATH = AUTH_SYNC_NATIVE_HOST_DIR / "auth_bridge.py"

AUTH_SYNC_BRIDGE_SOURCE = '#!/usr/bin/env python3\nimport json\nimport os\nimport socket\nimport struct\nimport sys\nimport threading\nimport time\n\nSOCKET_PATH = os.path.realpath(os.path.expanduser(\n    os.environ.get("FIREFOX_AUTH_SYNC_SOCKET", "~/.voice-edge/auth-sync.sock")\n))\nMAX_NATIVE_MESSAGE = 4 * 1024 * 1024\n_WRITE_LOCK = threading.Lock()\n_STOP = threading.Event()\n_SOCKET_LOCK = threading.RLock()\n_SOCKET = None\n\n\ndef _read_exact(stream, size):\n    chunks = []\n    remaining = int(size)\n    while remaining:\n        data = stream.read(remaining)\n        if not data:\n            return None\n        chunks.append(data)\n        remaining -= len(data)\n    return b"".join(chunks)\n\n\ndef _read_native_message():\n    header = _read_exact(sys.stdin.buffer, 4)\n    if header is None:\n        return None\n    length = struct.unpack("=I", header)[0]\n    if length <= 0 or length > MAX_NATIVE_MESSAGE:\n        raise ValueError("invalid native message length")\n    payload = _read_exact(sys.stdin.buffer, length)\n    if payload is None:\n        return None\n    value = json.loads(payload.decode("utf-8"))\n    if not isinstance(value, dict):\n        raise ValueError("native message must be a JSON object")\n    return value\n\n\ndef _send_native_message(message):\n    payload = json.dumps(message, ensure_ascii=False, separators=(",", ":")).encode("utf-8")\n    if len(payload) > MAX_NATIVE_MESSAGE:\n        payload = json.dumps({"type": "AUTH_ERROR", "message": "native response is too large"}).encode("utf-8")\n    with _WRITE_LOCK:\n        sys.stdout.buffer.write(struct.pack("=I", len(payload)))\n        sys.stdout.buffer.write(payload)\n        sys.stdout.buffer.flush()\n\n\ndef _set_socket(sock):\n    global _SOCKET\n    with _SOCKET_LOCK:\n        _SOCKET = sock\n\n\ndef _get_socket():\n    with _SOCKET_LOCK:\n        return _SOCKET\n\n\ndef _discard_socket(sock):\n    global _SOCKET\n    with _SOCKET_LOCK:\n        if _SOCKET is sock:\n            _SOCKET = None\n    try:\n        sock.close()\n    except OSError:\n        pass\n\n\ndef _connect_socket():\n    global _SOCKET\n    while not _STOP.is_set():\n        with _SOCKET_LOCK:\n            if _SOCKET is not None:\n                return _SOCKET\n            sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)\n            try:\n                sock.connect(SOCKET_PATH)\n                sock.settimeout(1.0)\n                _SOCKET = sock\n                return sock\n            except OSError:\n                try:\n                    sock.close()\n                except OSError:\n                    pass\n        time.sleep(1.0)\n    return None\n\n\ndef _socket_reader():\n    buffer = b""\n    while not _STOP.is_set():\n        sock = _connect_socket()\n        if sock is None:\n            return\n        try:\n            data = sock.recv(65536)\n            if not data:\n                raise OSError("Voice Edge auth socket closed")\n            buffer += data\n            if len(buffer) > MAX_NATIVE_MESSAGE:\n                raise ValueError("Voice Edge socket response is too large")\n            while b"\\n" in buffer:\n                line, buffer = buffer.split(b"\\n", 1)\n                if not line.strip():\n                    continue\n                _send_native_message(json.loads(line.decode("utf-8")))\n        except socket.timeout:\n            continue\n        except Exception as exc:\n            _discard_socket(sock)\n            buffer = b""\n            if not isinstance(exc, OSError):\n                _send_native_message({"type": "AUTH_ERROR", "message": str(exc).replace("\\n", " ")[:500]})\n\n\ndef _send_to_voice_edge(message):\n    payload = json.dumps(message, ensure_ascii=False, separators=(",", ":")).encode("utf-8") + b"\\n"\n    for _attempt in range(2):\n        sock = _connect_socket()\n        if sock is None:\n            break\n        try:\n            sock.sendall(payload)\n            return True\n        except OSError:\n            _discard_socket(sock)\n    _send_native_message({"type": "AUTH_ERROR", "message": "Voice Edge auth socket is unavailable"})\n    return False\n\n\ndef main():\n    threading.Thread(target=_socket_reader, name="voice-edge-auth-socket-reader", daemon=True).start()\n    try:\n        while True:\n            try:\n                message = _read_native_message()\n            except Exception as exc:\n                _send_native_message({"type": "AUTH_ERROR", "message": str(exc).replace("\\n", " ")[:500]})\n                continue\n            if message is None:\n                break\n            _send_to_voice_edge(message)\n    finally:\n        _STOP.set()\n        sock = _get_socket()\n        if sock is not None:\n            _discard_socket(sock)\n\n\nif __name__ == "__main__":\n    main()\n'

# Firefox Native Messaging bootstrap. Firefox extensions cannot install native
# hosts themselves, so Voice Edge installs/repairs its user-local stdio bridge
# and host manifest during service startup.
FIREFOX_AUTH_SYNC_BOOTSTRAP_ENABLED = _ve_env_flag(
    "FIREFOX_AUTH_SYNC_BOOTSTRAP_ENABLED", "1"
)

FIREFOX_AUTH_SYNC_SOCKET = os.path.realpath(
    os.path.expanduser(
        os.getenv(
            "FIREFOX_AUTH_SYNC_SOCKET",
            "~/.voice-edge/auth-sync.sock",
        )
    )
)

FIREFOX_AUTH_SYNC_MAX_MESSAGE_BYTES = max(
    65536,
    int(os.getenv("FIREFOX_AUTH_SYNC_MAX_MESSAGE_BYTES", "2097152")),
)

FIREFOX_AUTH_SYNC_EXTENSION_ID = os.getenv(
    "FIREFOX_AUTH_SYNC_EXTENSION_ID", "voice-edge-auth-sync@local"
).strip()

FIREFOX_AUTH_SYNC_MANIFEST_PATH = (
    Path.home()
    / "Library"
    / "Application Support"
    / "Mozilla"
    / "NativeMessagingHosts"
    / f"{AUTH_SYNC_NATIVE_HOST_NAME}.json"
)

# Chrome/Chromium Native Messaging bootstrap. The bridge script, Unix socket
# and AuthSyncServer are shared with Firefox verbatim; only the host manifest
# differs (Chrome keys the allow-list by extension ORIGIN via `allowed_origins`
# instead of Firefox's `allowed_extensions`, and installs under a different
# per-user directory). The Chrome extension ID is fixed by the `key` field in
# manifest.chrome.json, so it can be pinned here.
CHROME_AUTH_SYNC_BOOTSTRAP_ENABLED = _ve_env_flag(
    "CHROME_AUTH_SYNC_BOOTSTRAP_ENABLED", "1"
)

CHROME_AUTH_SYNC_EXTENSION_ID = os.getenv(
    "CHROME_AUTH_SYNC_EXTENSION_ID", "lbhjpomjdikihplfkgdmdkgjdjnklmak"
).strip()

# Chrome and Chromium read native-host manifests from parallel per-user dirs.
# Install into every channel present so the bridge works regardless of which
# Chromium-family browser loads the extension.
CHROME_AUTH_SYNC_MANIFEST_DIRS = (
    Path.home()
    / "Library"
    / "Application Support"
    / "Google"
    / "Chrome"
    / "NativeMessagingHosts",
    Path.home()
    / "Library"
    / "Application Support"
    / "Chromium"
    / "NativeMessagingHosts",
)


def ensure_auth_sync_native_host() -> dict:
    """Install or repair the per-user Native Messaging host for Firefox AND
    Chromium-family browsers.

    The stdio bridge script and the Unix socket it talks to are identical
    across browsers, so it is written once. Only the host manifest differs:

      * Firefox keys the allow-list by add-on ID   (`allowed_extensions`) and
        installs under .../Mozilla/NativeMessagingHosts/.
      * Chrome/Chromium key it by extension ORIGIN (`allowed_origins`) and
        install under .../Google/Chrome|Chromium/NativeMessagingHosts/.

    The historical name is kept so the startup call site is unchanged.
    """
    ff_enabled = bool(AUTH_SYNC_ENABLED and FIREFOX_AUTH_SYNC_BOOTSTRAP_ENABLED)
    chrome_enabled = bool(AUTH_SYNC_ENABLED and CHROME_AUTH_SYNC_BOOTSTRAP_ENABLED)
    supported = sys.platform == "darwin"
    result = {
        "enabled": bool(ff_enabled or chrome_enabled),
        "supported": supported,
        "changed": False,
        "host_path": str(AUTH_SYNC_NATIVE_HOST_PATH),
        # Back-compat: this key historically held the single Firefox manifest
        # path. Keep it pointing at Firefox; per-browser detail is in
        # `manifest_paths` below.
        "manifest_path": str(FIREFOX_AUTH_SYNC_MANIFEST_PATH),
        "firefox": {"enabled": ff_enabled, "changed": False},
        "chrome": {"enabled": chrome_enabled, "changed": False, "manifest_paths": []},
    }
    if not (ff_enabled or chrome_enabled):
        _auth_log.info("Auth sync native host bootstrap is disabled")
        return result
    if not supported:
        _auth_log.warning(
            "Auth sync native host auto-install supports macOS only; platform=%s",
            sys.platform,
        )
        return result

    # The bridge script is shared, so write it once for whichever browser(s)
    # are enabled.
    bridge_changed = _write_private_file_if_changed(
        AUTH_SYNC_NATIVE_HOST_PATH,
        AUTH_SYNC_BRIDGE_SOURCE.encode("utf-8"),
        0o700,
    )

    any_changed = bool(bridge_changed)

    # --- Firefox host manifest -------------------------------------------
    if ff_enabled:
        if not FIREFOX_AUTH_SYNC_EXTENSION_ID:
            raise RuntimeError("FIREFOX_AUTH_SYNC_EXTENSION_ID cannot be empty")
        ff_manifest = {
            "name": AUTH_SYNC_NATIVE_HOST_NAME,
            "description": "Local Voice Edge authentication bridge",
            "path": str(AUTH_SYNC_NATIVE_HOST_PATH),
            "type": "stdio",
            "allowed_extensions": [FIREFOX_AUTH_SYNC_EXTENSION_ID],
        }
        ff_changed = _write_native_host_manifest(
            ff_manifest, FIREFOX_AUTH_SYNC_MANIFEST_PATH
        )
        result["firefox"]["changed"] = ff_changed
        any_changed = any_changed or ff_changed
        _auth_log.info(
            "Auth sync Firefox native host ready: changed=%s manifest=%s",
            ff_changed,
            FIREFOX_AUTH_SYNC_MANIFEST_PATH,
        )

    # --- Chrome/Chromium host manifest(s) --------------------------------
    if chrome_enabled:
        if not CHROME_AUTH_SYNC_EXTENSION_ID:
            raise RuntimeError("CHROME_AUTH_SYNC_EXTENSION_ID cannot be empty")
        chrome_manifest = {
            "name": AUTH_SYNC_NATIVE_HOST_NAME,
            "description": "Local Voice Edge authentication bridge",
            "path": str(AUTH_SYNC_NATIVE_HOST_PATH),
            "type": "stdio",
            "allowed_origins": [f"chrome-extension://{CHROME_AUTH_SYNC_EXTENSION_ID}/"],
        }
        for manifest_dir in CHROME_AUTH_SYNC_MANIFEST_DIRS:
            manifest_path = manifest_dir / f"{AUTH_SYNC_NATIVE_HOST_NAME}.json"
            chrome_changed = _write_native_host_manifest(chrome_manifest, manifest_path)
            result["chrome"]["manifest_paths"].append(str(manifest_path))
            result["chrome"]["changed"] = result["chrome"]["changed"] or chrome_changed
            any_changed = any_changed or chrome_changed
            _auth_log.info(
                "Auth sync Chrome native host ready: changed=%s manifest=%s",
                chrome_changed,
                manifest_path,
            )

    result["changed"] = any_changed
    return result


# Routine, high-frequency sync messages are logged at DEBUG so they do not
# flood the log (e.g. STATE_QUERY polling and DeepSeek CONVERSATION_SNAPSHOTs
# emitted while browsing). Credential-bearing messages remain at INFO.
_QUIET_SYNC_TYPES = frozenset(
    {
        "PING",
        "PONG",
        "STATE_QUERY",
        "STATE_REPORT",
        "STATE_MUTATE",
        "CONVERSATION_SNAPSHOT",
        "CONVERSATION_APPLIED",
    }
)


class AuthSyncServer:
    """Local Unix-socket bridge for Firefox Native Messaging."""

    def __init__(self, path: str):
        self.path = path
        self._sock = None
        self._thread = None
        self._stop = threading.Event()
        self._clients_lock = threading.RLock()
        self._clients: set[socket.socket] = set()
        self._client_threads: set[threading.Thread] = set()

    def start(self) -> None:
        if not AUTH_SYNC_ENABLED or self._thread is not None:
            return
        parent = os.path.dirname(self.path)
        os.makedirs(parent, mode=0o700, exist_ok=True)
        try:
            os.chmod(parent, 0o700)
        except OSError:
            pass
        try:
            os.unlink(self.path)
        except FileNotFoundError:
            pass
        sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        sock.bind(self.path)
        os.chmod(self.path, 0o600)
        sock.listen(4)
        sock.settimeout(0.5)
        self._sock = sock
        self._thread = threading.Thread(
            target=self._serve,
            name="voice-edge-auth-sync",
            daemon=True,
        )
        self._thread.start()
        _auth_log.info("Auth sync listening on %s", self.path)

    def _serve(self) -> None:
        sock = self._sock
        if sock is None:
            _auth_log.error("Auth sync socket is not initialized")
            return
        consecutive_accept_errors = 0
        while not self._stop.is_set():
            try:
                client, _ = sock.accept()
            except socket.timeout:
                continue
            except OSError as exc:
                if self._stop.is_set() or exc.errno == errno.EBADF:
                    break
                consecutive_accept_errors += 1
                if (
                    consecutive_accept_errors == 1
                    or consecutive_accept_errors % 10 == 0
                ):
                    _auth_log.warning(
                        "Auth sync accept transient error (attempt=%d): %s",
                        consecutive_accept_errors,
                        exc,
                    )
                else:
                    _auth_log.debug(
                        "Auth sync accept transient error (attempt=%d): %s",
                        consecutive_accept_errors,
                        exc,
                    )
                if self._stop.wait(timeout=0.2):
                    break
                continue
            consecutive_accept_errors = 0
            client.settimeout(1.0)
            with self._clients_lock:
                self._clients.add(client)
                client_count = len(self._clients)
            _auth_log.info("Auth sync client connected clients=%d", client_count)
            client_thread = threading.Thread(
                target=self._handle_client,
                args=(client,),
                name="voice-edge-auth-client",
                daemon=True,
            )
            with self._clients_lock:
                self._client_threads.add(client_thread)
            client_thread.start()

    def _send(self, client: socket.socket, message: dict) -> bool:
        try:
            payload = json.dumps(message, ensure_ascii=False, separators=(",", ":"))
            client.sendall(payload.encode("utf-8") + b"\n")
            return True
        except OSError:
            return False

    def _handle_client(self, client: socket.socket) -> None:
        buffer = b""
        try:
            self._send(
                client,
                {
                    "type": "BRIDGE_READY",
                    "providers": ["doubao", "qwen", "deepseek", "m365"],
                },
            )
            while not self._stop.is_set():
                try:
                    data = client.recv(65536)
                except socket.timeout:
                    continue
                if not data:
                    break
                buffer += data
                if len(buffer) > FIREFOX_AUTH_SYNC_MAX_MESSAGE_BYTES:
                    self._send(
                        client, {"type": "AUTH_ERROR", "message": "message too large"}
                    )
                    break
                while b"\n" in buffer:
                    line, buffer = buffer.split(b"\n", 1)
                    if not line.strip():
                        continue
                    try:
                        message = json.loads(line.decode("utf-8"))
                        _recv_type = str(message.get("type") or "")
                        _recv_log = (
                            _auth_log.debug
                            if _recv_type in _QUIET_SYNC_TYPES
                            else _auth_log.info
                        )
                        _recv_log(
                            "Auth sync recv type=%s provider=%s cookies=%d",
                            message.get("type"),
                            message.get("provider"),
                            len(message.get("cookies") or []),
                        )
                        response = self._dispatch(message)
                        _reply_type = str(response.get("type") or "")
                        _reply_log = (
                            _auth_log.debug
                            if _reply_type in _QUIET_SYNC_TYPES
                            else _auth_log.info
                        )
                        _reply_log(
                            "Auth sync reply type=%s provider=%s success=%s validated=%s",
                            response.get("type"),
                            response.get("provider"),
                            response.get("success"),
                            response.get("validated"),
                        )
                    except Exception as exc:
                        response = {
                            "type": "AUTH_ERROR",
                            "provider": str(message.get("provider") or "doubao"),
                            "message": re.sub(r"\s+", " ", str(exc)).strip()[:500],
                        }
                    self._send(client, response)
        finally:
            with self._clients_lock:
                self._clients.discard(client)
                self._client_threads.discard(threading.current_thread())
            try:
                client.close()
            except OSError:
                pass

    def _dispatch(self, message: dict) -> dict:
        if not isinstance(message, dict):
            raise ValueError("message must be an object")
        kind = str(message.get("type") or "")
        provider = str(message.get("provider") or "").lower()
        if kind == "PING":
            return {"type": "PONG"}
        if kind == "STATE_QUERY":
            return _browser_state_report()
        if kind == "STATE_MUTATE":
            return _browser_state_mutate(message)
        if kind == "CONVERSATION_SNAPSHOT" and provider == "deepseek":
            return DEEPSEEK_BROWSER_RUNTIME.apply_conversation_snapshot(message)
        if kind != "AUTH_SNAPSHOT":
            raise ValueError("unsupported auth sync message")
        if provider == "doubao":
            return DOUBAO_RUNTIME.apply_auth_snapshot(message)
        if provider == "qwen":
            return QWEN_BROWSER_RUNTIME.apply_auth_snapshot(message)
        if provider == "deepseek":
            return DEEPSEEK_BROWSER_RUNTIME.apply_auth_snapshot(message)
        raise ValueError("unsupported auth sync provider")

    def broadcast(self, message: dict) -> None:
        with self._clients_lock:
            clients = list(self._clients)
        _bcast_type = str(message.get("type") or "")
        _bcast_log = (
            _auth_log.debug if _bcast_type in _QUIET_SYNC_TYPES else _auth_log.info
        )
        _bcast_log(
            "Auth sync broadcast type=%s provider=%s clients=%d",
            message.get("type"),
            message.get("provider"),
            len(clients),
        )
        for client in clients:
            if not self._send(client, message):
                with self._clients_lock:
                    self._clients.discard(client)

    def notify_auth_required(self, provider: str, code: int) -> None:
        message = {
            "type": "AUTH_REQUIRED",
            "provider": provider,
            "code": int(code),
            "message": "Open Doubao in Firefox and send one message; the extension will synchronize automatically after the full reply.",
        }
        self.broadcast(message)
        osascript = "/usr/bin/osascript"
        if os.path.isfile(osascript) and os.access(osascript, os.X_OK):
            script = (
                'display notification "请在 Firefox 网页版豆包发送一条消息，'
                '完整回复后扩展会自动同步，无需点击。" '
                'with title "Voice Edge：豆包状态需要刷新" sound name "Basso"'
            )
            try:
                subprocess.run(
                    [osascript, "-e", script],
                    check=False,
                    timeout=5.0,
                    stdin=subprocess.DEVNULL,
                    stdout=subprocess.DEVNULL,
                    stderr=subprocess.DEVNULL,
                )
            except Exception:
                _doubao_log.debug(
                    "Failed sending Doubao auth notification", exc_info=True
                )

    def notify_qwen_auth_required(
        self,
        account_id: str,
        verification_url: str,
        status: int,
    ) -> None:
        message = {
            "type": "AUTH_REQUIRED",
            "provider": "qwen",
            "account_id": str(account_id or ""),
            "verification_url": str(verification_url or ""),
            "code": int(status or 0),
            "message": "Click the Firefox notification, complete Qwen verification, and the updated cookies will synchronize automatically.",
        }
        self.broadcast(message)
        osascript = "/usr/bin/osascript"
        if os.path.isfile(osascript) and os.access(osascript, os.X_OK):
            script = (
                'display notification "请点击 Firefox 通知打开 Qwen 验证页面。'
                '验证完成后 Cookie 将自动同步。" '
                'with title "Voice Edge：Qwen 需要验证" sound name "Basso"'
            )
            try:
                subprocess.run(
                    [osascript, "-e", script],
                    check=False,
                    timeout=5.0,
                    stdin=subprocess.DEVNULL,
                    stdout=subprocess.DEVNULL,
                    stderr=subprocess.DEVNULL,
                )
            except Exception:
                _qwen_log.debug("Failed sending Qwen auth notification", exc_info=True)

    def notify_deepseek_auth_required(self, status: int = 401) -> None:
        self.broadcast(
            {
                "type": "AUTH_REQUIRED",
                "provider": "deepseek",
                "code": int(status or 401),
                "login_url": DEEPSEEK_SIGN_IN_URL,
                "message": "Open DeepSeek in Firefox and complete login; cookies will synchronize automatically.",
            }
        )
        osascript = "/usr/bin/osascript"
        if os.path.isfile(osascript) and os.access(osascript, os.X_OK):
            script = (
                'display notification "请点击 Firefox 扩展通知打开 DeepSeek，完成登录后 Cookie 将自动同步。" '
                'with title "Voice Edge：DeepSeek 需要登录" sound name "Basso"'
            )
            try:
                subprocess.run(
                    [osascript, "-e", script],
                    check=False,
                    timeout=5.0,
                    stdin=subprocess.DEVNULL,
                    stdout=subprocess.DEVNULL,
                    stderr=subprocess.DEVNULL,
                )
            except Exception:
                _deepseek_log.debug(
                    "Failed sending DeepSeek auth notification", exc_info=True
                )

    def request_stop(self) -> None:
        """Non-blocking shutdown signal safe for the main teardown path."""
        self._stop.set()
        sock = self._sock
        self._sock = None
        if sock is not None:
            try:
                sock.close()
            except OSError:
                pass

    def stop(self) -> None:
        self.request_stop()
        with self._clients_lock:
            clients = list(self._clients)
            self._clients.clear()
        for client in clients:
            try:
                client.close()
            except OSError:
                pass
        if self._thread is not None:
            self._thread.join(timeout=2.0)
            self._thread = None
        with self._clients_lock:
            client_threads = list(self._client_threads)
        deadline = time.monotonic() + 2.0
        for client_thread in client_threads:
            remaining = max(0.0, deadline - time.monotonic())
            if client_thread is not threading.current_thread():
                client_thread.join(timeout=remaining)
        with self._clients_lock:
            alive = [thread for thread in self._client_threads if thread.is_alive()]
        if alive:
            _auth_log.warning(
                "Auth sync shutdown left %d client thread(s) alive",
                len(alive),
            )
        try:
            os.unlink(self.path)
        except FileNotFoundError:
            pass


AUTH_SYNC_SERVER = AuthSyncServer(FIREFOX_AUTH_SYNC_SOCKET)

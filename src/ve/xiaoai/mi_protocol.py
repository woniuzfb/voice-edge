from __future__ import annotations

from Crypto.Cipher import AES
from typing import (
    Optional,
)
from pathlib import Path
import asyncio
import base64
import hashlib
import hmac
import json
import os
import re
import secrets
import socket
import struct
import subprocess
import sys
import threading
import time
import urllib.parse

from ve.core.config import (
    _auth_log,
    _embedding_log,
    _xiaoai_log,
)

# ==================== Xiaomi / XiaoAI Streaming Bridge ====================
# Embedded control plane + continuous audio data plane.
#
# Control: EmbeddedMiAccount -> XiaoAIMiNAClient -> player_play_url / stop.
# Audio: LLM SSE -> coalesced speech segments -> Edge-TTS -> segment decoder
#        -> one persistent MP3 encoder -> byte-bounded HTTP stream -> speaker.
XIAOAI_ENABLED = os.getenv("XIAOAI_ENABLED", "0") == "1"

XIAOAI_LATEST_ASK_API = (
    "https://userprofile.mina.mi.com/device_profile/v2/conversation"
    "?source=dialogu&hardware={hardware}&timestamp={timestamp}&limit=2"
)

XIAOAI_WAKEUP_KEYWORD = "小爱同学"

# Hardware actions use two distinct conventions:
# - directive: XiaoGPT-style execute-text action with ["小爱同学", 0]
# - miot: MiGPT-style native wake action with no input arguments
# Environment overrides always take precedence over these profiles.
XIAOAI_HARDWARE_PROFILES = {
    "OH2P": {
        "tts": (7, 3),
        "directive": None,
        "miot": (7, 1),
        "continuous_recommended": True,
    },
    "OH2": {
        "tts": (5, 3),
        "directive": None,
        "miot": (5, 1),
        "playing": (3, 1, 1),
        "continuous_recommended": True,
    },
    "LX06": {
        "tts": (5, 1),
        "directive": (5, 5),
        "miot": (5, 3),
        "continuous_recommended": True,
    },
    "S12": {
        "tts": (5, 1),
        "directive": (5, 5),
        "miot": (5, 3),
        "continuous_recommended": True,
    },
    "S12A": {
        "tts": (5, 1),
        "directive": (5, 5),
        "miot": (5, 3),
        "continuous_recommended": True,
    },
    "L15A": {
        "tts": (7, 3),
        "directive": (7, 4),
        "miot": (7, 1),
        "playing": (3, 1, 1),
        "continuous_recommended": True,
    },
    "LX5A": {
        "tts": (5, 1),
        "directive": (5, 5),
        "miot": (5, 3),
        "continuous_recommended": True,
    },
    "LX05": {
        "tts": (5, 1),
        "directive": (5, 5),
        "miot": (5, 3),
        "playing": (3, 1, 1),
        "continuous_recommended": True,
    },
    "LX05A": {
        "tts": (5, 1),
        "directive": (5, 5),
        "miot": (5, 3),
        "continuous_recommended": True,
    },
    "X10A": {
        "tts": (7, 3),
        "directive": (7, 4),
        "miot": (7, 1),
        "continuous_recommended": True,
    },
    "L17A": {
        "tts": (7, 3),
        "directive": (7, 4),
        "miot": (7, 1),
        "continuous_recommended": True,
    },
    "L06A": {
        "tts": (5, 1),
        "directive": (5, 5),
        "miot": (5, 2),
        "continuous_recommended": False,
    },
    "LX01": {
        "tts": (5, 1),
        "directive": (5, 5),
        "miot": (5, 2),
        "continuous_recommended": False,
    },
    "L05B": {
        "tts": (5, 3),
        "directive": (5, 4),
        "miot": (5, 1),
        "continuous_recommended": False,
    },
    "L05C": {
        "tts": (5, 3),
        "directive": (5, 4),
        "miot": (5, 1),
        "continuous_recommended": False,
    },
    "L09A": {
        "tts": (3, 1),
        "directive": None,
        "miot": (3, 2),
        "continuous_recommended": False,
    },
    "LX04": {
        "tts": (5, 1),
        "directive": (5, 4),
        "miot": (5, 2),
        "continuous_recommended": False,
    },
    "ASX4B": {
        "tts": (5, 3),
        "directive": None,
        "miot": (5, 1),
        "continuous_recommended": False,
    },
    "X6A": {
        "tts": (7, 3),
        "directive": (7, 4),
        "miot": (7, 1),
        "continuous_recommended": False,
    },
    "X08E": {
        "tts": (7, 3),
        "directive": (7, 4),
        "miot": (7, 1),
        "continuous_recommended": False,
    },
    "X8F": {
        "tts": (7, 3),
        "directive": None,
        "miot": (7, 1),
        "continuous_recommended": False,
    },
}

XIAOAI_DEFAULT_PROFILE = {
    "tts": (5, 1),
    "directive": (5, 5),
    "miot": None,
    "continuous_recommended": False,
}


def _parse_xiaoai_command(value: str) -> Optional[tuple[int, int]]:
    value = str(value or "").strip()
    if not value:
        return None
    match = re.fullmatch(r"\s*(\d+)\s*[-,/:]\s*(\d+)\s*", value)
    if not match:
        raise ValueError(f"Invalid XiaoAI MIoT command: {value!r}")
    return int(match.group(1)), int(match.group(2))


def _parse_xiaoai_args(value: str, default: list) -> list:
    value = str(value or "").strip()
    if not value:
        return list(default)
    parsed = json.loads(value)
    if not isinstance(parsed, list):
        raise ValueError("XIAOAI_WAKEUP_ARGS must be a JSON array")
    return parsed


class XiaoAIPollFatalError(RuntimeError):
    def __init__(self, status: int, message: str):
        self.status = int(status)
        super().__init__(message)


def _notify_xiaoai_auth_failure(status: int) -> None:
    if int(status) != 401:
        return
    osascript = "/usr/bin/osascript"
    if not os.path.isfile(osascript) or not os.access(osascript, os.X_OK):
        _auth_log.warning(
            "Cannot send Xiaomi 401 notification: %s unavailable", osascript
        )
        return
    script = (
        "display notification "
        '"小爱轮询认证自动恢复失败，轮询已停止。请检查账号状态或重新登录。" '
        'with title "Voice Edge：小米认证失败" '
        'subtitle "HTTP 401 Unauthorized" '
        'sound name "Basso"'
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
        _auth_log.debug("Failed sending Xiaomi 401 notification", exc_info=True)


def _env_csv(name: str, default: str) -> tuple[str, ...]:
    raw = os.getenv(name, default)
    return tuple(item.strip() for item in re.split(r"[,，;；\n]+", raw) if item.strip())


def _discover_lan_ip() -> str:
    configured = os.getenv("XIAOAI_AUDIO_PUBLIC_HOST", "").strip()
    if configured:
        return configured
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    try:
        sock.connect(("8.8.8.8", 80))
        address = str(sock.getsockname()[0])
    except OSError:
        address = socket.gethostbyname(socket.gethostname())
    finally:
        sock.close()
    if not address or address.startswith("127."):
        raise RuntimeError(
            "Unable to discover a LAN address; set XIAOAI_AUDIO_PUBLIC_HOST"
        )
    return address


XIAOMI_ACCOUNT_BASE = "https://account.xiaomi.com"

XIAOMI_JSON_PREFIX = b"&&&START&&&"

XIAOMI_UA_LOGIN = (
    "APP/com.xiaomi.mihome APPV/11.3.203 iosPassportSDK/4.2.50 "
    "iOS/26.3.1 MK/aVBob25lMTcsMg== DEVT/aVBob25l DEVS/aU9T "
    "BRA/QXBwbGU= L/zh_CN"
)

XIAOMI_UA_OTP = (
    "Mozilla/5.0 (iPhone; CPU iPhone OS 18_7 like Mac OS X) "
    "AppleWebKit/605.1.15 (KHTML, like Gecko) Mobile/15E148 "
    "iOS/26.3.1 MiHome/11.3.203 iPhone/iPhone17,2 "
    "DeviceId/D84D9205859533D504042022029B988E6F7DD180 "
    "UserId/8816080 APP/com.xiaomi.mihome APPV/11.3.203 "
    "Platform/iPhone Region/CN /xiaomi/miuibrowser/4.3/"
    "smartHome/ios/iPhone17,2/11.3.203 APP/com.xiaomi.mihome "
    "APPV/11.3.203 iosPassportSDK/4.2.50 iOS/26.3.1 "
    "MK/aVBob25lMTcsMg== DEVT/aVBob25l DEVS/aU9T "
    "BRA/QXBwbGU= L/zh_CN"
)

XIAOMI_UA_MIIO = (
    "iOS-14.4-6.0.103-iPhone12,3--"
    "D7744744F7AF32F0544445285880DD63E47D9BE9-"
    "8816080-84A3F44E137B71AE-iPhone"
)

XIAOMI_UA_MINA = (
    "MiHome/6.0.103 (com.xiaomi.mihome; build:6.0.103.1; "
    "iOS 14.4.0) Alamofire/6.0.103 MICO/iOSApp/appStore/6.0.103"
)


def _parse_xiaomi_account_response(raw: bytes) -> dict:
    if raw.startswith(XIAOMI_JSON_PREFIX):
        raw = raw[len(XIAOMI_JSON_PREFIX) :]
    if not raw:
        raise RuntimeError("Xiaomi account returned an empty response")
    value = json.loads(raw)
    if not isinstance(value, dict):
        raise RuntimeError(
            f"Xiaomi account returned {type(value).__name__}, expected object"
        )
    return value


def _resolve_xiaoai_otp_path() -> Path:
    raw = os.getenv("XIAOAI_OTP_FILE", "~/.mi.otp").strip() or "~/.mi.otp"
    return Path(raw).expanduser()


def _read_xiaoai_otp_file(path: Path) -> str:
    return path.read_text(encoding="utf-8").strip()


def _unlink_xiaoai_otp_file(path: Path) -> None:
    path.unlink()


async def _xiaoai_otp_input(otp_method: str) -> str:
    """Obtain one Xiaomi OTP from a TTY or a one-shot file.

    Foreground runs keep the interactive prompt. Daemon/launchd runs wait for
    XIAOAI_OTP_FILE, consume its content once, and delete it immediately.
    """
    otp_path = await asyncio.to_thread(_resolve_xiaoai_otp_path)
    try:
        timeout = max(
            1.0,
            float(os.getenv("XIAOAI_OTP_TIMEOUT", "300")),
        )
    except (TypeError, ValueError):
        timeout = 300.0
    try:
        poll_interval = max(
            0.1,
            float(os.getenv("XIAOAI_OTP_POLL_INTERVAL", "0.5")),
        )
    except (TypeError, ValueError):
        poll_interval = 0.5

    if sys.stdin is not None and sys.stdin.isatty():
        code = await asyncio.to_thread(
            input,
            f"Input Xiaomi {otp_method} OTP code: ",
        )
        code = str(code or "").strip()
        if not code:
            raise RuntimeError("No Xiaomi OTP code was provided")
        return code

    _auth_log.warning(
        "Xiaomi %s OTP required; waiting up to %.0fs for %s",
        otp_method,
        timeout,
        otp_path,
    )
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            code = await asyncio.to_thread(_read_xiaoai_otp_file, otp_path)
        except FileNotFoundError:
            code = ""
        except OSError as exc:
            _auth_log.warning("Cannot read Xiaomi OTP file %s: %s", otp_path, exc)
            code = ""

        if code:
            try:
                await asyncio.to_thread(_unlink_xiaoai_otp_file, otp_path)
            except FileNotFoundError:
                pass
            except OSError:
                _auth_log.warning(
                    "Xiaomi OTP was read but file could not be removed: %s",
                    otp_path,
                    exc_info=True,
                )
            return code

        await asyncio.sleep(poll_interval)

    raise RuntimeError(
        f"Timed out waiting for Xiaomi {otp_method} OTP file: {otp_path}"
    )


class EmbeddedMiTokenStore:
    def __init__(self, path: Path):
        self.path = path

    def load(self) -> Optional[dict]:
        try:
            value = json.loads(self.path.read_text(encoding="utf-8"))
            return value if isinstance(value, dict) else None
        except FileNotFoundError:
            return None
        except Exception:
            _embedding_log.exception("Failed reading Xiaomi token store %s", self.path)
            return None

    def save(self, token: Optional[dict]) -> None:
        if token is None:
            try:
                self.path.unlink()
            except FileNotFoundError:
                pass
            return
        self.path.parent.mkdir(parents=True, exist_ok=True)
        temp = self.path.with_suffix(self.path.suffix + ".tmp")
        try:
            temp.write_text(
                json.dumps(token, ensure_ascii=False, indent=2),
                encoding="utf-8",
            )
            os.chmod(temp, 0o600)
            os.replace(temp, self.path)
        finally:
            try:
                temp.unlink()
            except FileNotFoundError:
                pass


# Transient device-side failures (notably the MiNA remote-control timeout,
# device_data code 3012 "远程控制超时", surfaced as a top-level code 101
# "ubus server or device returned invalid result") are recoverable: the phone
# app itself simply retries. Model them as a typed error (a RuntimeError
# subclass, so existing except-clauses are unaffected) so callers can retry.
XIAOAI_TRANSIENT_TOP_CODES = frozenset({101})

XIAOAI_TRANSIENT_DEVICE_CODES = frozenset({3012})

XIAOAI_PLAY_MAX_RETRIES = max(1, int(os.getenv("XIAOAI_PLAY_MAX_RETRIES", "3")))

XIAOAI_PLAY_RETRY_BASE_DELAY = max(
    0.1, float(os.getenv("XIAOAI_PLAY_RETRY_BASE_DELAY", "0.6"))
)

XIAOAI_PLAY_RETRY_MAX_DELAY = max(
    XIAOAI_PLAY_RETRY_BASE_DELAY,
    float(os.getenv("XIAOAI_PLAY_RETRY_MAX_DELAY", "3.0")),
)


class XiaomiTransientError(RuntimeError):
    """A recoverable Xiaomi/MiNA device failure (e.g. remote-control timeout)."""

    def __init__(self, message: str, *, top_code=None, device_code=None):
        super().__init__(message)
        self.top_code = top_code
        self.device_code = device_code


def _xiaomi_transient_device_code(result) -> Optional[int]:
    """Return the nested device_data code if the response is a transient
    remote-control failure, else None. Parses data.device_data (a JSON string)
    and also matches timeout wording so a wording-only variant still recovers.
    """
    if not isinstance(result, dict):
        return None
    top_code = result.get("code")
    data = result.get("data")
    device_code = None
    device_msg = ""
    if isinstance(data, dict):
        raw = data.get("device_data")
        if isinstance(raw, str) and raw.strip():
            try:
                parsed = json.loads(raw)
            except (TypeError, ValueError):
                parsed = None
            if isinstance(parsed, dict):
                device_code = parsed.get("code")
                device_msg = str(parsed.get("msg") or "")
    try:
        device_code_int = int(device_code) if device_code is not None else None
    except (TypeError, ValueError):
        device_code_int = None
    is_transient = (
        top_code in XIAOAI_TRANSIENT_TOP_CODES
        or device_code_int in XIAOAI_TRANSIENT_DEVICE_CODES
        or "超时" in device_msg
        or "timeout" in device_msg.lower()
    )
    if not is_transient:
        return None
    return device_code_int if device_code_int is not None else -1


_XIAOAI_ACCOUNT_LOGIN_LOCK = threading.Lock()


class EmbeddedMiAccount:
    """Minimal MiService 3.0.1-compatible Xiaomi account client."""

    def __init__(
        self,
        session,
        username: str,
        password: str,
        token_path: Path,
        otp_callback=None,
    ):
        self.session = session
        self.username = username
        self._password = password
        self.store = EmbeddedMiTokenStore(token_path)
        self.otp_callback = otp_callback or _xiaoai_otp_input
        self.token: dict = self.store.load() or {}
        self.login_error: Optional[str] = None

    def has_service_token(self, sid: str) -> bool:
        token = self.token
        service = token.get(sid) if isinstance(token, dict) else None
        return bool(
            token
            and token.get("userId")
            and isinstance(service, (list, tuple))
            and len(service) >= 2
            and service[0]
            and service[1]
        )

    def _ensure_token_identity(self) -> None:
        if not isinstance(self.token, dict):
            self.token = {}
        if not self.token.get("deviceId"):
            self.token["deviceId"] = secrets.token_hex(8).upper()

    async def login(
        self,
        sid: str,
        *,
        force: bool = False,
        rejected_service_token: str = "",
    ) -> bool:
        await asyncio.to_thread(_XIAOAI_ACCOUNT_LOGIN_LOCK.acquire)
        try:
            stored = self.store.load() or {}
            if isinstance(stored, dict):
                self.token = stored
            service = self.token.get(sid) if isinstance(self.token, dict) else None
            stored_service_token = (
                str(service[1])
                if isinstance(service, (list, tuple)) and len(service) >= 2
                else ""
            )
            if self.has_service_token(sid) and (
                not force
                or (
                    rejected_service_token
                    and stored_service_token != rejected_service_token
                )
            ):
                return True
            if isinstance(self.token, dict):
                self.token.pop(sid, None)
            return await self._login_impl(sid)
        finally:
            _XIAOAI_ACCOUNT_LOGIN_LOCK.release()

    async def _login_impl(self, sid: str) -> bool:
        saved_token = self.store.load()
        if not isinstance(saved_token, dict):
            saved_token = dict(self.token) if isinstance(self.token, dict) else None
        self._ensure_token_identity()
        self.login_error = None
        try:
            response = await self._service_login(f"serviceLogin?sid={sid}&_json=true")
            if response.get("code") != 0:
                required_auth_fields = ("qs", "sid", "_sign", "callback")
                missing_auth = [
                    key for key in required_auth_fields if not response.get(key)
                ]
                if missing_auth:
                    raise RuntimeError(
                        "Xiaomi pre-login response is missing fields: "
                        + ", ".join(missing_auth)
                    )
                payload = {
                    "_json": "true",
                    "qs": response["qs"],
                    "sid": response["sid"],
                    "_sign": response["_sign"],
                    "callback": response["callback"],
                    "user": self.username,
                    "hash": hashlib.md5(self._password.encode()).hexdigest().upper(),
                }
                response = await self._service_login(
                    "serviceLoginAuth2",
                    payload,
                )
                if response.get("code") != 0:
                    raise RuntimeError(f"Xiaomi login auth failed: {response!r}")
                notification_url = response.get("notificationUrl")
                if notification_url:
                    response = await self._verify_otp(
                        sid,
                        str(notification_url),
                    )

            required = (
                "userId",
                "passToken",
                "location",
                "nonce",
                "ssecurity",
            )
            missing = [key for key in required if not response.get(key)]
            if missing:
                raise RuntimeError(
                    "Xiaomi login response is missing fields: " + ", ".join(missing)
                )

            service_token = await self._security_token_service(
                response["location"],
                response["nonce"],
                response["ssecurity"],
            )

            # Commit the complete identity only after serviceToken succeeds.
            self.token["userId"] = response["userId"]
            self.token["passToken"] = response["passToken"]
            self.token[sid] = (response["ssecurity"], service_token)
            self.store.save(self.token)
            return True
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            self.login_error = str(exc)
            if isinstance(saved_token, dict) and saved_token:
                self.token = saved_token
                self.store.save(saved_token)
            _xiaoai_log.error(
                "Xiaomi login failed for sid=%s: %s",
                sid,
                exc,
            )
            _xiaoai_log.debug("Xiaomi login traceback", exc_info=True)
            return False

    async def _verify_otp(self, sid: str, notification_url: str) -> dict:
        if self.otp_callback is None:
            raise RuntimeError(
                "Xiaomi OTP is required but no otp_callback is configured"
            )
        if not notification_url.startswith(("http://", "https://")):
            notification_url = XIAOMI_ACCOUNT_BASE + notification_url

        headers = {"User-Agent": XIAOMI_UA_OTP}
        cookies = {"deviceId": self.token["deviceId"]}

        _xiaoai_log.info("Xiaomi OTP verification required")
        async with self.session.get(
            notification_url,
            headers=headers,
            cookies=cookies,
        ) as response:
            response.raise_for_status()
            await response.read()

        notification_query = urllib.parse.parse_qs(
            urllib.parse.urlparse(notification_url).query
        )
        context = notification_query.get("context", [""])[0]
        sid_parameter = notification_query.get("sid", [sid])[0]
        list_url = (
            f"{XIAOMI_ACCOUNT_BASE}/identity/list"
            f"?sid={urllib.parse.quote(str(sid_parameter))}"
            "&supportedMask=0&_locale=zh_CN"
            f"&context={urllib.parse.quote(str(context))}"
        )
        async with self.session.get(
            list_url,
            headers=headers,
            cookies=cookies,
        ) as response:
            response.raise_for_status()
            identity_data = _parse_xiaomi_account_response(await response.read())

        flag = int(identity_data.get("flag", 4))
        otp_method = "Email" if flag == 8 else "Phone"
        verify_url = (
            f"{XIAOMI_ACCOUNT_BASE}/identity/auth/verify{otp_method}"
            f"?_flag={flag}&_json=true"
        )
        async with self.session.get(
            verify_url,
            headers=headers,
            cookies=cookies,
        ) as response:
            response.raise_for_status()
            trigger_result = _parse_xiaomi_account_response(await response.read())
        if trigger_result.get("code") not in (0, None):
            raise RuntimeError(
                f"Failed to trigger Xiaomi {otp_method} OTP: {trigger_result!r}"
            )

        if otp_method == "Phone":
            async with self.session.post(
                f"{XIAOMI_ACCOUNT_BASE}/identity/auth/sendPhoneTicket",
                data={"retry": "0", "icode": "", "_json": "true"},
                headers=headers,
                cookies=cookies,
            ) as response:
                response.raise_for_status()
                send_result = _parse_xiaomi_account_response(await response.read())
            if send_result.get("code") not in (0, None):
                raise RuntimeError(f"Failed to send Xiaomi OTP SMS: {send_result!r}")

        code = str(await self.otp_callback(otp_method) or "").strip()
        if not code:
            raise RuntimeError("No Xiaomi OTP code was provided")

        submit_url = (
            f"{XIAOMI_ACCOUNT_BASE}/identity/auth/verify{otp_method}"
            f"?_dc={int(time.time() * 1000)}"
        )
        async with self.session.post(
            submit_url,
            data={
                "_flag": str(flag),
                "ticket": code,
                "trust": "false",
                "_json": "true",
            },
            headers=headers,
            cookies=cookies,
        ) as response:
            response.raise_for_status()
            verify_result = _parse_xiaomi_account_response(await response.read())

        location = verify_result.get("location")
        if not location:
            raise RuntimeError(f"Xiaomi OTP verification failed: {verify_result!r}")

        if not str(location).startswith(("http://", "https://")):
            location = XIAOMI_ACCOUNT_BASE + str(location)

        # Match MiService upstream exactly: follow the OTP completion location
        # to let the shared ClientSession persist auth cookies, but do not treat
        # the HTTP status of this navigation endpoint as the login result. Some
        # Xiaomi deployments return 401 here while still establishing the
        # cookies required by the subsequent serviceLogin request.
        parsed_location = urllib.parse.urlparse(str(location))
        _xiaoai_log.info(
            "Xiaomi OTP accepted; completing auth session: host=%s path=%s",
            parsed_location.hostname or "",
            parsed_location.path or "",
        )
        async with self.session.get(
            str(location),
            headers=headers,
            cookies=cookies,
            allow_redirects=True,
        ) as response:
            location_status = response.status
            await response.read()
        if location_status != 200:
            _xiaoai_log.debug(
                "Xiaomi OTP completion navigation returned HTTP %d; "
                "continuing with serviceLogin as upstream does",
                location_status,
            )

        resumed = await self._service_login(f"serviceLogin?sid={sid}&_json=true")
        if resumed.get("code") != 0 or resumed.get("notificationUrl"):
            safe = {
                key: resumed.get(key)
                for key in ("code", "description", "desc", "securityStatus")
                if key in resumed
            }
            raise RuntimeError(
                f"Xiaomi OTP verification succeeded but login resume failed: {safe!r}"
            )
        return resumed

    async def _service_login(self, uri: str, data=None) -> dict:
        self._ensure_token_identity()
        cookies = {
            "sdkVersion": "3.9",
            "deviceId": self.token["deviceId"],
        }
        if self.token.get("passToken") and self.token.get("userId"):
            cookies["userId"] = self.token["userId"]
            cookies["passToken"] = self.token["passToken"]
        method = "GET" if data is None else "POST"
        async with self.session.request(
            method,
            f"{XIAOMI_ACCOUNT_BASE}/pass/{uri}",
            data=data,
            cookies=cookies,
            headers={"User-Agent": XIAOMI_UA_LOGIN},
        ) as response:
            response.raise_for_status()
            return _parse_xiaomi_account_response(await response.read())

    async def _security_token_service(
        self,
        location,
        nonce,
        ssecurity,
    ) -> str:
        value = f"nonce={nonce}&{ssecurity}"
        client_sign = base64.b64encode(hashlib.sha1(value.encode()).digest()).decode()
        separator = "&" if "?" in str(location) else "?"
        url = (
            str(location) + separator + "clientSign=" + urllib.parse.quote(client_sign)
        )
        async with self.session.get(url) as response:
            response.raise_for_status()
            token = response.cookies.get("serviceToken")
            if token is None or not token.value:
                body = await response.text()
                raise RuntimeError("Xiaomi serviceToken is missing: " + body[:500])
            return token.value

    async def mi_request(
        self,
        sid: str,
        url: str,
        data,
        headers: dict,
        *,
        relogin: bool = True,
    ):
        if not self.has_service_token(sid):
            if not await self.login(sid):
                raise RuntimeError(
                    self.login_error or f"Xiaomi login failed for sid={sid}"
                )

        token = self.token
        if not isinstance(token, dict):
            raise RuntimeError("Xiaomi token state is unavailable after login")
        service = token.get(sid)
        if (
            not token.get("userId")
            or not isinstance(service, (list, tuple))
            or len(service) < 2
        ):
            raise RuntimeError(f"Xiaomi service token is unavailable for sid={sid}")

        cookies = {
            "userId": token["userId"],
            "serviceToken": service[1],
        }
        content = data(token, cookies) if callable(data) else data
        method = "GET" if data is None else "POST"
        async with self.session.request(
            method,
            url,
            data=content,
            cookies=cookies,
            headers=headers,
        ) as response:
            status = response.status
            if status == 200:
                result = await response.json(content_type=None)
                if isinstance(result, dict) and result.get("code") == 0:
                    return result
                message = (
                    str(result.get("message", "")) if isinstance(result, dict) else ""
                )
                if "auth" in message.lower():
                    status = 401
            else:
                result = await response.text()

        if status == 401 and relogin:
            parsed_url = urllib.parse.urlparse(str(url))
            _xiaoai_log.warning(
                "Xiaomi authentication expired: host=%s path=%s; relogin",
                parsed_url.hostname or "",
                parsed_url.path or "",
            )
            if not await self.login(
                sid,
                force=True,
                rejected_service_token=str(service[1]),
            ):
                raise RuntimeError(
                    self.login_error or f"Xiaomi relogin failed for sid={sid}"
                )
            return await self.mi_request(
                sid,
                url,
                data,
                headers,
                relogin=False,
            )
        parsed_url = urllib.parse.urlparse(str(url))
        _transient_code = _xiaomi_transient_device_code(result)
        if _transient_code is not None:
            raise XiaomiTransientError(
                "Xiaomi transient device failure: "
                f"host={parsed_url.hostname!r} path={parsed_url.path!r} "
                f"response={str(result)[:300]!r}",
                top_code=result.get("code") if isinstance(result, dict) else None,
                device_code=_transient_code,
            )
        raise RuntimeError(
            "Xiaomi request failed: "
            f"status={status} host={parsed_url.hostname!r} "
            f"path={parsed_url.path!r} response={str(result)[:300]!r}"
        )

    def service_cookies(self, sid: str) -> dict[str, str]:
        token = self.token
        service = token.get(sid) if isinstance(token, dict) else None
        if (
            not isinstance(token, dict)
            or not token.get("userId")
            or not token.get("deviceId")
            or not isinstance(service, (list, tuple))
            or len(service) < 2
            or not service[1]
        ):
            raise RuntimeError(f"No Xiaomi service token for sid={sid}")
        return {
            "userId": str(token["userId"]),
            "serviceToken": str(service[1]),
            "deviceId": str(token["deviceId"]),
        }


class XiaoAIMiNAClient:
    """Narrow MiService 3.0.1-compatible MiNA control client."""

    API_BASE = "https://api2.mina.mi.com"

    def __init__(self, account: EmbeddedMiAccount):
        self.account = account

    async def mina_request(self, uri: str, data=None):
        request_id = "app_ios_" + secrets.token_urlsafe(24)
        if data is not None:
            data = dict(data)
            data["requestId"] = request_id
        else:
            separator = "&" if "?" in uri else "?"
            uri += separator + "requestId=" + urllib.parse.quote(request_id)
        headers = {"User-Agent": XIAOMI_UA_MINA}
        return await self.account.mi_request(
            "micoapi",
            self.API_BASE + uri,
            data,
            headers,
        )

    async def device_list(self) -> list[dict]:
        result = await self.mina_request("/admin/v2/device_list?master=0")
        devices = result.get("data") if isinstance(result, dict) else None
        if not isinstance(devices, list):
            raise RuntimeError("MiNA device_list returned no device list")
        return devices

    async def _ubus_request(
        self,
        device_id: str,
        method: str,
        path: str,
        message: dict,
    ) -> dict:
        result = await self.mina_request(
            "/remote/ubus",
            {
                "deviceId": device_id,
                "message": json.dumps(message, ensure_ascii=False),
                "method": method,
                "path": path,
            },
        )
        if not isinstance(result, dict):
            raise RuntimeError(f"Invalid MiNA {method} response: {result!r}")
        if result.get("code") != 0:
            raise RuntimeError(f"MiNA {method} failed: code={result.get('code')!r}")
        data = result.get("data")
        if isinstance(data, dict) and data.get("code") not in (None, 0):
            raise RuntimeError(
                f"MiNA {method} device failure: code={data.get('code')!r}"
            )
        return result

    async def play_stream_url(
        self,
        device_id: str,
        url: str,
        *,
        media_type: int = 1,
    ) -> dict:
        device_id = str(device_id or "").strip()
        url = str(url or "").strip()
        parsed = urllib.parse.urlsplit(url)
        if not device_id:
            raise ValueError("device_id must not be empty")
        if parsed.scheme not in {"http", "https"} or not parsed.hostname:
            raise ValueError("Xiaomi stream URL must be an absolute HTTP(S) URL")
        # The MiNA remote-control channel occasionally times out (device_data
        # code 3012). Retry a few times with backoff before giving up so a
        # single transient timeout does not fail the whole XiaoAI turn.
        attempts = XIAOAI_PLAY_MAX_RETRIES
        last_exc: Optional[XiaomiTransientError] = None
        for attempt in range(1, attempts + 1):
            try:
                return await self._ubus_request(
                    device_id,
                    "player_play_url",
                    "mediaplayer",
                    {"url": url, "type": int(media_type), "media": "app_ios"},
                )
            except XiaomiTransientError as exc:
                last_exc = exc
                if attempt >= attempts:
                    break
                delay = min(
                    XIAOAI_PLAY_RETRY_MAX_DELAY,
                    XIAOAI_PLAY_RETRY_BASE_DELAY * (2 ** (attempt - 1)),
                )
                _xiaoai_log.warning(
                    "Xiaomi play remote-control timeout (device_code=%s); "
                    "retry %d/%d in %.1fs",
                    exc.device_code,
                    attempt,
                    attempts,
                    delay,
                )
                await asyncio.sleep(delay)
        raise (
            last_exc
            if last_exc is not None
            else RuntimeError("Xiaomi play_stream_url failed without a captured error")
        )

    async def player_pause(self, device_id: str) -> dict:
        return await self._ubus_request(
            device_id,
            "player_play_operation",
            "mediaplayer",
            {"action": "pause", "media": "app_ios"},
        )

    async def player_stop(self, device_id: str) -> dict:
        return await self._ubus_request(
            device_id,
            "player_play_operation",
            "mediaplayer",
            {"action": "stop", "media": "app_ios"},
        )

    async def player_get_status(self, device_id: str) -> Optional[dict]:
        result = await self._ubus_request(
            device_id,
            "player_get_play_status",
            "mediaplayer",
            {"media": "app_ios"},
        )
        data = result.get("data")
        if not isinstance(data, dict):
            return None
        info = data.get("info")
        if isinstance(info, str):
            try:
                parsed = json.loads(info)
            except (TypeError, ValueError):
                pass
            else:
                return parsed if isinstance(parsed, dict) else data
        return data


class XiaoAIMiIOClient:
    """Minimal MIoT client used only for continuous-conversation wakeup."""

    def __init__(self, account: EmbeddedMiAccount, region: Optional[str] = None):
        self.account = account
        prefix = "" if region in (None, "", "cn") else region + "."
        self.server = f"https://{prefix}api.io.mi.com/app"

    @staticmethod
    def _sign_nonce(ssecurity: str, nonce: str) -> str:
        digest = hashlib.sha256()
        digest.update(base64.b64decode(ssecurity))
        digest.update(base64.b64decode(nonce))
        return base64.b64encode(digest.digest()).decode()

    @classmethod
    def _sign_data(cls, uri: str, data, ssecurity: str) -> dict:
        data_text = data if isinstance(data, str) else json.dumps(data)
        nonce = base64.b64encode(
            os.urandom(8) + int(time.time() / 60).to_bytes(4, "big")
        ).decode()
        signed_nonce = cls._sign_nonce(ssecurity, nonce)
        message = "&".join([uri, signed_nonce, nonce, "data=" + data_text])
        signature = hmac.new(
            base64.b64decode(signed_nonce), message.encode(), hashlib.sha256
        ).digest()
        return {
            "_nonce": nonce,
            "data": data_text,
            "signature": base64.b64encode(signature).decode(),
        }

    async def miio_request(self, uri: str, data):
        def prepare(token, cookies):
            cookies["PassportDeviceId"] = token["deviceId"]
            return self._sign_data(uri, data, token["xiaomiio"][0])

        result = await self.account.mi_request(
            "xiaomiio",
            self.server + uri,
            prepare,
            {
                "User-Agent": XIAOMI_UA_MIIO,
                "x-xiaomi-protocal-flag-cli": "PROTOCAL-HTTP2",
            },
        )
        if "result" not in result:
            raise RuntimeError(f"Invalid XiaomiIO response: {result!r}")
        return result["result"]

    async def beacon_key(self, did: str) -> Optional[str]:
        result = await self.miio_request(
            "/v2/device/blt_get_beaconkey",
            {"did": str(did), "pdid": 1},
        )
        if not isinstance(result, dict):
            return None
        value = result.get("beaconkey")
        return str(value) if value else None

    async def miot_action(self, did: str, siid: int, aiid: int, args: list):
        result = await self.miio_request(
            "/miotspec/action",
            {"params": {"did": did, "siid": siid, "aiid": aiid, "in": args}},
        )
        if not isinstance(result, dict) or result.get("code", -1) != 0:
            raise RuntimeError(f"MIoT action failed: {result!r}")
        return result

    async def device_list(
        self,
        *,
        get_virtual_model: bool = False,
        get_huami_devices: int = 0,
    ) -> list:
        result = await self.miio_request(
            "/home/device_list",
            {
                "getVirtualModel": bool(get_virtual_model),
                "getHuamiDevices": int(get_huami_devices),
            },
        )
        devices = result.get("list", []) if isinstance(result, dict) else result
        if not isinstance(devices, list):
            raise RuntimeError(f"Invalid Xiaomi device list response: {result!r}")
        return devices

    async def miot_get_props(
        self,
        did: str,
        props: list[tuple[int, int]],
    ) -> dict[tuple[int, int], object]:
        params = [
            {"did": did, "siid": int(siid), "piid": int(piid)} for siid, piid in props
        ]
        result = await self.miio_request("/miotspec/prop/get", {"params": params})
        if not isinstance(result, list):
            raise RuntimeError(f"Invalid MIoT get-property response: {result!r}")
        values = {}
        for item in result:
            if not isinstance(item, dict):
                continue
            key = (int(item.get("siid", -1)), int(item.get("piid", -1)))
            if int(item.get("code", -1)) == 0:
                values[key] = item.get("value")
        return values

    async def miot_get_prop(self, did: str, prop: tuple[int, int]):
        values = await self.miot_get_props(did, [prop])
        key = (int(prop[0]), int(prop[1]))
        if key not in values:
            raise RuntimeError(f"MIoT property unavailable: did={did!r} prop={key!r}")
        return values[key]

    async def miot_set_prop(
        self,
        did: str,
        prop: tuple[int, int],
        value,
    ) -> int:
        siid, piid = prop
        result = await self.miio_request(
            "/miotspec/prop/set",
            {
                "params": [
                    {
                        "did": did,
                        "siid": int(siid),
                        "piid": int(piid),
                        "value": value,
                    }
                ]
            },
        )
        if (
            not isinstance(result, list)
            or not result
            or not isinstance(result[0], dict)
        ):
            raise RuntimeError(f"Invalid MIoT set-property response: {result!r}")
        code = int(result[0].get("code", -1))
        if code != 0:
            raise RuntimeError(f"MIoT set-property failed: {result[0]!r}")
        return code


_MIIO_LOCAL_PORT = 54321

_MIIO_LOCAL_HELLO = b"\x21\x31\x00\x20" + b"\xff" * 28


def _miio_local_pad(data: bytes) -> bytes:
    length = 16 - len(data) % 16
    return data + bytes([length]) * length


def _miio_local_unpad(data: bytes) -> bytes:
    if not data:
        return data
    length = data[-1]
    if not 1 <= length <= 16 or data[-length:] != bytes([length]) * length:
        raise ValueError("Invalid local MiIO padding")
    return data[:-length]


class _EmbeddedMiIODatagramProtocol(asyncio.DatagramProtocol):
    def __init__(self):
        self.queue = asyncio.Queue()

    def datagram_received(self, data: bytes, addr) -> None:
        del addr
        self.queue.put_nowait(data)

    def error_received(self, exc: Exception) -> None:
        self.queue.put_nowait(exc)


class EmbeddedMiIOLocalService:
    """Serialized LAN MiIO client; failures are surfaced for cloud fallback."""

    def __init__(self, ip: str, token: str, *, timeout: float, retries: int):
        self.ip = ip
        self.timeout = timeout
        self.retries = max(1, retries)
        try:
            self.token = bytes.fromhex(token)
        except ValueError as exc:
            raise ValueError("XIAOAI_LOCAL_TOKEN must be hexadecimal") from exc
        if len(self.token) != 16:
            raise ValueError("XIAOAI_LOCAL_TOKEN must decode to 16 bytes")
        self.key = hashlib.md5(self.token).digest()
        self.iv = hashlib.md5(self.key + self.token).digest()
        self._device_id = None
        self._stamp = 0
        self._stamp_time = 0.0
        self._id = 0
        self._lock = asyncio.Lock()

    async def _exchange(self, packet: bytes) -> bytes:
        loop = asyncio.get_running_loop()
        transport, protocol = await loop.create_datagram_endpoint(
            _EmbeddedMiIODatagramProtocol,
            remote_addr=(self.ip, _MIIO_LOCAL_PORT),
        )
        try:
            for attempt in range(self.retries):
                transport.sendto(packet)
                try:
                    response = await asyncio.wait_for(
                        protocol.queue.get(), timeout=self.timeout
                    )
                except asyncio.TimeoutError:
                    if attempt + 1 == self.retries:
                        raise
                    continue
                if isinstance(response, Exception):
                    raise response
                if len(response) < 32 or response[:2] != b"\x21\x31":
                    raise ValueError("Invalid local MiIO packet")
                return response
            raise asyncio.TimeoutError
        finally:
            transport.close()

    async def _hello(self) -> None:
        response = await self._exchange(_MIIO_LOCAL_HELLO)
        if len(response) < 16:
            raise ValueError("Truncated local MiIO hello")
        _magic, _length, _unknown, device_id, stamp = struct.unpack(
            ">HHIII", response[:16]
        )
        self._device_id = device_id
        self._stamp = stamp
        self._stamp_time = time.monotonic()

    async def send(self, method: str, params=None):
        async with self._lock:
            try:
                if self._device_id is None:
                    await self._hello()
                self._id += 1
                payload = json.dumps(
                    {"id": self._id, "method": method, "params": params or []},
                    ensure_ascii=False,
                    separators=(",", ":"),
                ).encode()
                encrypted = AES.new(self.key, AES.MODE_CBC, self.iv).encrypt(
                    _miio_local_pad(payload)
                )
                stamp = self._stamp + int(time.monotonic() - self._stamp_time)
                header = struct.pack(
                    ">HHIII",
                    0x2131,
                    32 + len(encrypted),
                    0,
                    self._device_id,
                    stamp,
                )
                checksum = hashlib.md5(header + self.token + encrypted).digest()
                response = await self._exchange(header + checksum + encrypted)
                body = response[32:]
                if not body:
                    return None
                plain = AES.new(self.key, AES.MODE_CBC, self.iv).decrypt(body)
                result = json.loads(_miio_local_unpad(plain).decode())
                if "error" in result:
                    raise RuntimeError(f"Local MiIO {method}: {result['error']}")
                return result.get("result")
            except Exception:
                self._device_id = None
                raise


def _xiaoai_local_endpoint() -> tuple[str, str]:
    ip = os.getenv("XIAOAI_LOCAL_IP", "").strip()
    token = os.getenv("XIAOAI_LOCAL_TOKEN", "").strip()
    combined = os.getenv("MI_LOCAL", "").strip()
    if combined and (not ip or not token):
        candidate_ip, sep, candidate_token = combined.partition(":")
        if sep:
            ip = ip or candidate_ip.strip()
            token = token or candidate_token.strip()
    return ip, token

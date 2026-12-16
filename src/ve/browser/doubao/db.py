from __future__ import annotations

from typing import (
    Optional,
)
from pathlib import Path
from http.cookies import SimpleCookie
import asyncio
from dataclasses import dataclass
import hashlib
import json
import os
import random
import secrets
import threading
import time
import uuid

from ve.browser.common import _browser_stored_auth
from ve.core.config import _doubao_log
from ve.protocol.browser_state_store import (
    VOICE_EDGE_BROWSER_AUTH_ENV_PRIORITY,
    _browser_state_update,
)

DOUBAO_BASE_URL = "https://www.doubao.com"

DOUBAO_BROWSER_ENGINE = os.getenv("DOUBAO_BROWSER_ENGINE", "camoufox").strip().lower()

DOUBAO_BROWSER_HEADLESS = os.getenv("DOUBAO_BROWSER_HEADLESS", "1").strip().lower() in {
    "1",
    "true",
    "yes",
    "on",
}

DOUBAO_DEFAULT_BOT_ID = os.getenv("DOUBAO_BOT_ID", "7338286299411103781").strip()

DOUBAO_DEFAULT_FP = os.getenv("DOUBAO_FP", "doubao_voice_edge").strip()

DOUBAO_BROWSER_POOL_SIZE = 1

DOUBAO_MAX_INFLIGHT = 1

DOUBAO_ACCOUNT_MIN_INTERVAL_MS = 1200

DOUBAO_REQUEST_JITTER_MIN_MS = 120

DOUBAO_REQUEST_JITTER_MAX_MS = 360

DOUBAO_RATE_LIMIT_BASE_COOLDOWN = 600

DOUBAO_RATE_LIMIT_MAX_COOLDOWN = 3600

DOUBAO_REQUEST_TIMEOUT = float(os.getenv("DOUBAO_REQUEST_TIMEOUT", "1800"))

DOUBAO_STREAM_FIRST_EVENT_TIMEOUT = max(
    5.0, float(os.getenv("DOUBAO_STREAM_FIRST_EVENT_TIMEOUT", "45"))
)

DOUBAO_STREAM_IDLE_TIMEOUT = max(
    5.0, float(os.getenv("DOUBAO_STREAM_IDLE_TIMEOUT", "120"))
)

DOUBAO_STREAM_MAX_RETRIES = max(1, int(os.getenv("DOUBAO_STREAM_MAX_RETRIES", "3")))

DOUBAO_STREAM_RETRY_BASE_DELAY = max(
    0.1, float(os.getenv("DOUBAO_STREAM_RETRY_BASE_DELAY", "0.75"))
)

DOUBAO_STREAM_RETRY_MAX_DELAY = max(
    DOUBAO_STREAM_RETRY_BASE_DELAY,
    float(os.getenv("DOUBAO_STREAM_RETRY_MAX_DELAY", "6.0")),
)

DOUBAO_HTTP_MISSING_CONVERSATION_POLICY = (
    os.getenv(
        "DOUBAO_HTTP_MISSING_CONVERSATION_POLICY",
        "reuse",
    )
    .strip()
    .lower()
)

if DOUBAO_HTTP_MISSING_CONVERSATION_POLICY not in {
    "allow",
    "reject",
    "bootstrap_then_reject",
    "reuse",
}:
    raise ValueError(
        "DOUBAO_HTTP_MISSING_CONVERSATION_POLICY must be one of: "
        "allow, reject, bootstrap_then_reject, reuse"
    )

# Keep the verified upstream request behavior by default: Chromium consumes the
# complete SSE response body before Python parses it. The live Playwright
# binding path remains opt-in while its request-signing behavior is diagnosed.
DOUBAO_LIVE_STREAM_ENABLED = os.getenv(
    "DOUBAO_LIVE_STREAM_ENABLED", "1"
).strip().lower() in {"1", "true", "yes", "on"}

DOUBAO_FETCH_HOOK_WAIT_SECONDS = max(
    1.0, float(os.getenv("DOUBAO_FETCH_HOOK_WAIT_SECONDS", "12"))
)

DOUBAO_BROWSER_IDENTITY_WAIT_SECONDS = max(
    2.0, float(os.getenv("DOUBAO_BROWSER_IDENTITY_WAIT_SECONDS", "20"))
)

DOUBAO_WEB_AID = os.getenv("DOUBAO_WEB_AID", "497858").strip()

DOUBAO_WEB_REGION = os.getenv("DOUBAO_WEB_REGION", "CN").strip()

DOUBAO_WEB_LANGUAGE = os.getenv("DOUBAO_WEB_LANGUAGE", "zh").strip()

DOUBAO_WEB_TIMEZONE = os.getenv("DOUBAO_WEB_TIMEZONE", "Asia/Shanghai").strip()

DOUBAO_VERIFICATION_COOLDOWN = max(
    60.0, float(os.getenv("DOUBAO_VERIFICATION_COOLDOWN", "3600"))
)

DOUBAO_OPTIONAL_COOKIE_ENV = {
    "sid_guard": "DOUBAO_SID_GUARD",
    "session_tlb_tag": "DOUBAO_SESSION_TLB_TAG",
    "uid_tt": "DOUBAO_UID_TT",
    "uid_tt_ss": "DOUBAO_UID_TT_SS",
    "x-tt-multi-sids": "DOUBAO_X_TT_MULTI_SIDS",
    "sid_ucp_v1": "DOUBAO_SID_UCP_V1",
    "ssid_ucp_v1": "DOUBAO_SSID_UCP_V1",
    "passport_auth_status": "DOUBAO_PASSPORT_AUTH_STATUS",
    "passport_auth_status_ss": "DOUBAO_PASSPORT_AUTH_STATUS_SS",
    "passport_csrf_token": "DOUBAO_PASSPORT_CSRF_TOKEN",
    "passport_csrf_token_default": "DOUBAO_PASSPORT_CSRF_TOKEN_DEFAULT",
    "passport_mfa_token": "DOUBAO_PASSPORT_MFA_TOKEN",
    "flow_multi_user_sec_info": "DOUBAO_FLOW_MULTI_USER_SEC_INFO",
    "is_staff_user": "DOUBAO_IS_STAFF_USER",
    "has_biz_token": "DOUBAO_HAS_BIZ_TOKEN",
}


def _write_private_file_if_changed(path: Path, content: bytes, mode: int) -> bool:
    """Atomically create/update one user-private bootstrap file."""
    path.parent.mkdir(parents=True, exist_ok=True)
    try:
        os.chmod(path.parent, 0o700)
    except OSError:
        pass
    try:
        current = path.read_bytes()
    except FileNotFoundError:
        current = None
    changed = current != content
    if changed:
        temp_path = path.with_name(
            f".{path.name}.{os.getpid()}.{secrets.token_hex(4)}.tmp"
        )
        try:
            with open(temp_path, "wb") as handle:
                handle.write(content)
                handle.flush()
                os.fsync(handle.fileno())
            os.chmod(temp_path, mode)
            os.replace(temp_path, path)
        finally:
            try:
                temp_path.unlink()
            except FileNotFoundError:
                pass
    try:
        os.chmod(path, mode)
    except OSError:
        pass
    return changed


def _write_native_host_manifest(manifest: dict, manifest_path: Path) -> bool:
    """Serialize and atomically publish one browser's host manifest."""
    return _write_private_file_if_changed(
        manifest_path,
        (
            json.dumps(manifest, ensure_ascii=False, indent=2, sort_keys=True) + "\n"
        ).encode("utf-8"),
        0o600,
    )


_DOUBAO_LIVE_COOKIES_LOCK = threading.RLock()

_DOUBAO_LIVE_COOKIES: list[dict] = []

# Firefox 插件在 AUTH_SNAPSHOT 顶层显式带上 ttwid（cookies API 缺失时
# 会从 document.cookie 兜底）。该值必须强制覆盖回 Camoufox，避免服务端
# 在页面导航后用 Set-Cookie 写入新的 ttwid 与 Firefox 登录态不一致，
# 进而触发豆包风控（shark_admin / 710022004）。
_DOUBAO_FORCED_TTWID_LOCK = threading.Lock()

_DOUBAO_FORCED_TTWID = ""


def _doubao_live_cookie_snapshot() -> list[dict]:
    with _DOUBAO_LIVE_COOKIES_LOCK:
        return [dict(item) for item in _DOUBAO_LIVE_COOKIES]


def _set_doubao_forced_ttwid(value: str) -> None:
    with _DOUBAO_FORCED_TTWID_LOCK:
        global _DOUBAO_FORCED_TTWID
        _DOUBAO_FORCED_TTWID = str(value or "")


def _doubao_forced_ttwid() -> str:
    """Return the ttwid that must be force-overridden into Camoufox, if any.

    Prefer the explicit value sent by the Firefox plugin; fall back to the
    ttwid contained in the live cookie snapshot.
    """
    with _DOUBAO_FORCED_TTWID_LOCK:
        explicit = _DOUBAO_FORCED_TTWID
    if explicit:
        return explicit
    for cookie in _doubao_live_cookie_snapshot():
        if cookie.get("name") == "ttwid":
            value = str(cookie.get("value") or "")
            if value:
                return value
    return ""


def _set_doubao_live_cookie_snapshot(cookies: list[dict]) -> str:
    """Validate and atomically publish a structured Firefox cookie snapshot."""
    normalized = []
    sessionid = ""
    for raw in cookies or []:
        if not isinstance(raw, dict):
            continue
        name = str(raw.get("name") or "").strip()
        value = str(raw.get("value") or "")
        domain = str(raw.get("domain") or "").strip().lower()
        path = str(raw.get("path") or "/").strip() or "/"
        if (
            not name
            or not value
            or not (domain == "doubao.com" or domain.endswith(".doubao.com"))
        ):
            continue
        item = {
            "name": name,
            "value": value,
            "domain": domain,
            "path": path,
            "secure": bool(raw.get("secure", True)),
            "httpOnly": bool(raw.get("httpOnly", False)),
        }
        same_site = str(raw.get("sameSite") or "").strip().lower()
        same_site_map = {
            "strict": "Strict",
            "lax": "Lax",
            "none": "None",
            "no_restriction": "None",
        }
        if same_site in same_site_map:
            item["sameSite"] = same_site_map[same_site]
        expires = raw.get("expirationDate")
        if expires is not None and not bool(raw.get("session", False)):
            try:
                expires = float(expires)
                if expires > time.time():
                    item["expires"] = expires
            except (TypeError, ValueError):
                pass
        normalized.append(item)
        if name == "sessionid" and not sessionid:
            sessionid = value
    if not normalized:
        raise ValueError("No valid doubao.com cookies were supplied")
    if not sessionid:
        raise ValueError("The Firefox snapshot does not contain sessionid")
    with _DOUBAO_LIVE_COOKIES_LOCK:
        _DOUBAO_LIVE_COOKIES[:] = normalized
    _browser_state_update("doubao", "auth", {"cookies": normalized})
    return sessionid


def _notify_doubao_auth_required(code: int = 710022004) -> None:
    server = globals().get("AUTH_SYNC_SERVER")
    if server is not None:
        server.notify_auth_required("doubao", int(code))


def _load_doubao_cookie_header() -> dict[str, str]:
    """Parse DOUBAO_COOKIE_HEADER without logging any cookie values."""
    stored = _browser_stored_auth("doubao").get("cookies")
    stored_values = (
        {
            str(item.get("name") or ""): str(item.get("value") or "")
            for item in stored
            if isinstance(item, dict)
        }
        if isinstance(stored, list)
        else {}
    )
    raw = os.environ.get("DOUBAO_COOKIE_HEADER", "").strip()
    if stored_values and not VOICE_EDGE_BROWSER_AUTH_ENV_PRIORITY:
        return stored_values
    if not raw:
        return stored_values
    jar = SimpleCookie()
    try:
        jar.load(raw)
    except Exception as exc:
        raise RuntimeError("DOUBAO_COOKIE_HEADER is not a valid Cookie header") from exc
    values = {
        str(name).strip(): str(morsel.value)
        for name, morsel in jar.items()
        if str(name).strip()
    }
    if not values:
        raise RuntimeError("DOUBAO_COOKIE_HEADER did not contain any cookies")
    _browser_state_update(
        "doubao",
        "auth",
        {
            "cookies": [
                {
                    "name": name,
                    "value": value,
                    "domain": ".doubao.com",
                    "path": "/",
                    "secure": True,
                    "httpOnly": False,
                }
                for name, value in values.items()
            ]
        },
    )
    return values


def _doubao_cookie_digest(value: str) -> str:
    return hashlib.sha256(str(value or "").encode("utf-8")).hexdigest()[:12]


def _load_doubao_session_ids() -> tuple[str, ...]:
    many = os.environ.get("DOUBAO_SESSION_IDS", "").strip()
    if many:
        values = many.split(",")
    else:
        explicit = os.environ.get("DOUBAO_SESSION_ID", "").strip()
        header_session = _load_doubao_cookie_header().get("sessionid", "")
        values = [explicit or header_session]
    return tuple(dict.fromkeys(value.strip() for value in values if value.strip()))


def _mask_doubao_session_id(value: str) -> str:
    return "***" if len(value) <= 12 else f"{value[:6]}...{value[-4:]}"


class DoubaoMemoryDB:
    """In-process storage adapter used by DoubaoAccountPool only."""

    def __init__(self, initial):
        self._data = initial

    async def load(self):
        return self._data

    async def save(self, data):
        self._data = data

    async def get(self):
        return self._data


def _jitter_seconds() -> float:
    low = max(0, DOUBAO_REQUEST_JITTER_MIN_MS)
    high = max(low, DOUBAO_REQUEST_JITTER_MAX_MS)
    return random.uniform(low, high) / 1000.0


class DoubaoAccount:
    """豆包账号，以 sessionid 为核心标识。"""

    def __init__(
        self,
        sessionid: str = "",
        name: str = "",
        status_code: str = "",
        last_error: str = "",
        **kwargs,
    ):
        self.sessionid = sessionid
        self.name = name or (sessionid[:8] + "..." if sessionid else "unknown")
        self.valid = bool(sessionid)  # 有 sessionid 即视为有效
        self.last_used = 0.0
        self.inflight = 0
        self.rate_limited_until = 0.0
        self.verification_required = False
        self.verification_required_at = 0.0
        self.status_code = status_code or ("valid" if self.valid else "invalid")
        self.last_error = last_error or ""
        self.last_request_started = float(
            kwargs.get("last_request_started", 0.0) or 0.0
        )
        self.last_request_finished = float(
            kwargs.get("last_request_finished", 0.0) or 0.0
        )
        self.consecutive_failures = int(kwargs.get("consecutive_failures", 0) or 0)
        self.rate_limit_strikes = int(kwargs.get("rate_limit_strikes", 0) or 0)

    def is_rate_limited(self) -> bool:
        return self.rate_limited_until > time.time()

    def is_available(self) -> bool:
        return (
            self.valid and not self.verification_required and not self.is_rate_limited()
        )

    def next_available_at(self) -> float:
        min_interval = max(0, DOUBAO_ACCOUNT_MIN_INTERVAL_MS) / 1000.0
        return max(self.rate_limited_until, self.last_request_started + min_interval)

    def get_status_code(self) -> str:
        if self.is_rate_limited():
            return "rate_limited"
        if self.valid:
            return "valid"
        if self.status_code == "banned":
            return "banned"
        if self.status_code == "auth_error":
            return "auth_error"
        return self.status_code or "invalid"

    def get_status_text(self) -> str:
        status_map = {
            "valid": "正常",
            "rate_limited": "限流",
            "banned": "封禁",
            "auth_error": "鉴权失败",
            "invalid": "失效",
            "session_expired": "Session 过期",
            "unknown": "未知",
        }
        return status_map.get(self.get_status_code(), "未知")

    def to_dict(self) -> dict:
        return {
            "sessionid": self.sessionid,
            "name": self.name,
            "status_code": self.status_code,
            "last_error": self.last_error,
            "last_request_started": self.last_request_started,
            "last_request_finished": self.last_request_finished,
            "consecutive_failures": self.consecutive_failures,
            "rate_limit_strikes": self.rate_limit_strikes,
        }


class DoubaoAccountPool:
    """豆包账号池，管理 sessionid 的获取、释放、限流等。"""

    def __init__(self, db: DoubaoMemoryDB, max_inflight: int = DOUBAO_MAX_INFLIGHT):
        self.db = db
        self.max_inflight = max_inflight
        self.accounts: list[DoubaoAccount] = []
        self._lock = asyncio.Lock()
        self._waiters: list[asyncio.Event] = []
        self._sticky_sessionid: Optional[str] = None

    async def load(self):
        data = await self.db.load()
        self.accounts = (
            [DoubaoAccount(**d) for d in data] if isinstance(data, list) else []
        )
        _doubao_log.debug(f"Loaded {len(self.accounts)} upstream account(s)")

    async def save(self):
        await self.db.save([a.to_dict() for a in self.accounts])

    async def add(self, account: DoubaoAccount):
        async with self._lock:
            # 用 sessionid 去重
            self.accounts = [
                a for a in self.accounts if a.sessionid != account.sessionid
            ]
            self.accounts.append(account)
        await self.save()

    async def remove(self, sessionid: str):
        async with self._lock:
            self.accounts = [a for a in self.accounts if a.sessionid != sessionid]
        await self.save()

    def set_max_inflight(self, value: int):
        self.max_inflight = max(1, int(value))

    async def acquire(self, exclude: set | None = None) -> Optional[DoubaoAccount]:
        """获取一个可用账号，优先选择 inflight 最少、最早就绪的。"""
        async with self._lock:
            now = time.time()
            available = [
                a
                for a in self.accounts
                if a.is_available() and (not exclude or a.sessionid not in exclude)
            ]
            if not available:
                return None

            ready = [
                a
                for a in available
                if a.inflight < self.max_inflight and a.next_available_at() <= now
            ]
            if not ready:
                return None

            ready.sort(
                key=lambda a: (
                    a.inflight,
                    a.last_request_started or 0.0,
                    a.last_used or 0.0,
                )
            )
            best = ready[0]
            best.inflight += 1
            best.last_used = now
            best.last_request_started = now
            self._sticky_sessionid = best.sessionid if len(ready) == 1 else None
            return best

    async def acquire_wait(
        self, wait_seconds: float = 60, exclude: set | None = None
    ) -> Optional[DoubaoAccount]:
        """等待获取可用账号，超时返回 None。"""
        deadline = time.time() + wait_seconds
        while True:
            acc = await self.acquire(exclude)
            if acc:
                return acc

            async with self._lock:
                candidates = [
                    a
                    for a in self.accounts
                    if a.valid
                    and not a.verification_required
                    and (not exclude or a.sessionid not in exclude)
                ]
                if not candidates:
                    return None
                next_ready_at = min(
                    (a.next_available_at() for a in candidates),
                    default=time.time(),
                )

            remaining = deadline - time.time()
            if remaining <= 0:
                return None

            evt = asyncio.Event()
            self._waiters.append(evt)
            wait_timeout = min(remaining, max(0.05, next_ready_at - time.time() + 0.05))
            try:
                await asyncio.wait_for(evt.wait(), timeout=wait_timeout)
            except asyncio.TimeoutError:
                pass
            finally:
                if evt in self._waiters:
                    self._waiters.remove(evt)

    async def acquire_wait_for_sessionid(
        self, sessionid: str, wait_seconds: float = 60
    ):
        deadline = time.time() + wait_seconds
        while True:
            async with self._lock:
                now = time.time()
                account = next(
                    (a for a in self.accounts if a.sessionid == sessionid), None
                )
                if account is None or not account.is_available():
                    return None
                if (
                    account.inflight < self.max_inflight
                    and account.next_available_at() <= now
                ):
                    account.inflight += 1
                    account.last_used = now
                    account.last_request_started = now
                    return account
                next_ready_at = account.next_available_at()
            remaining = deadline - time.time()
            if remaining <= 0:
                return None
            await asyncio.sleep(
                min(remaining, max(0.05, next_ready_at - time.time() + 0.05))
            )

    async def pace_request(self, acc: DoubaoAccount) -> float:
        """Apply one request jitter and record the actual send-ready time.

        Account acquisition enforces the minimum inter-request interval. This
        method owns the only randomized delay, so browser and account clocks
        cannot drift because of independent jitter values.
        """
        delay = _request_jitter_seconds()
        if delay > 0:
            await asyncio.sleep(delay)
        async with self._lock:
            acc.last_request_started = time.time()
        return delay

    def release(self, acc: DoubaoAccount):
        """释放账号，减少 inflight 计数。"""
        acc.inflight = max(0, acc.inflight - 1)
        acc.last_request_finished = time.time()
        if self._waiters:
            evt = self._waiters.pop(0)
            evt.set()

    def mark_invalid(
        self, acc: DoubaoAccount, reason: str = "invalid", error_message: str = ""
    ):
        """标记账号为不可用。"""
        acc.valid = False
        acc.status_code = reason or "invalid"
        acc.last_error = error_message or acc.last_error
        acc.consecutive_failures += 1
        if self._sticky_sessionid == acc.sessionid:
            self._sticky_sessionid = None
        _doubao_log.warning(f"[账号] {acc.name} 已标记为不可用，状态={acc.status_code}")

    def mark_verification_required(self, acc: DoubaoAccount, error_message: str = ""):
        acc.verification_required = True
        acc.verification_required_at = time.time()
        acc.rate_limited_until = max(
            acc.rate_limited_until, time.time() + DOUBAO_VERIFICATION_COOLDOWN
        )
        acc.last_error = str(error_message or "verification required")[:500]
        _doubao_log.warning(
            "[账号] %s requires Doubao web verification; automatic requests paused",
            acc.name,
        )
        _notify_doubao_auth_required(710022004)

    def mark_success(self, acc: DoubaoAccount):
        """标记账号请求成功，重置失败计数。"""
        acc.consecutive_failures = 0
        acc.rate_limit_strikes = 0
        acc.last_error = ""
        if acc.status_code == "rate_limited":
            acc.status_code = "valid"
        acc.valid = True

    def mark_rate_limited(
        self, acc: DoubaoAccount, cooldown: int | None = None, error_message: str = ""
    ):
        """标记账号被限流，设置冷却时间。"""
        acc.rate_limit_strikes += 1
        base = cooldown if cooldown is not None else DOUBAO_RATE_LIMIT_BASE_COOLDOWN
        dynamic = min(
            DOUBAO_RATE_LIMIT_MAX_COOLDOWN,
            int(base * (2 ** max(0, acc.rate_limit_strikes - 1))),
        )
        dynamic += int(_jitter_seconds())
        acc.rate_limited_until = time.time() + dynamic
        acc.status_code = "rate_limited"
        acc.last_error = error_message or acc.last_error
        if self._sticky_sessionid == acc.sessionid:
            self._sticky_sessionid = None
        _doubao_log.warning(f"[账号] {acc.name} 已限流冷却 {dynamic} 秒")

    def status(self) -> dict:
        """返回账号池状态概览。"""
        available = [a for a in self.accounts if a.is_available()]
        rate_limited = [
            a for a in self.accounts if a.get_status_code() == "rate_limited"
        ]
        invalid = [
            a
            for a in self.accounts
            if a.get_status_code() not in ("valid", "rate_limited")
        ]
        banned = [a for a in self.accounts if a.get_status_code() == "banned"]
        session_expired = [
            a for a in self.accounts if a.get_status_code() == "session_expired"
        ]
        in_use = sum(a.inflight for a in self.accounts)
        return {
            "total": len(self.accounts),
            "valid": len(available),
            "rate_limited": len(rate_limited),
            "invalid": len(invalid),
            "banned": len(banned),
            "session_expired": len(session_expired),
            "in_use": in_use,
            "max_inflight": self.max_inflight,
            "waiting": len(self._waiters),
            "account_min_interval_ms": DOUBAO_ACCOUNT_MIN_INTERVAL_MS,
        }


def _request_jitter_seconds() -> float:
    low = max(0, DOUBAO_REQUEST_JITTER_MIN_MS)
    high = max(low, DOUBAO_REQUEST_JITTER_MAX_MS)
    return random.uniform(low, high) / 1000.0


def _generate_trace_id() -> str:
    """Return the trace-parent shape used by the Doubao web client."""
    trace_id = uuid.uuid4().hex
    span_id = secrets.token_hex(8)
    return f"04-{trace_id}-{span_id}-01"


JS_STREAM_DOUBAO = (
    "async (args) => {"
    # 检测 fetch 是否被字节 JS 劫持
    "const fetchStr=window.fetch.toString().substring(0,80);"
    # 构造请求 Headers
    "const headers={"
    "'Content-Type':'application/json',"
    "'Agw-Js-Conv':'str, str',"
    "'x-flow-trace':args.trace_id"
    "};"
    # 构造 fetch 选项
    "const opts={"
    "method:'POST',"
    "headers:headers,"
    "body:args.body,"
    "credentials:'include',"
    "signal:AbortSignal.timeout(1800000)"
    "};"
    "try{"
    "const res=await fetch(args.url,opts);"
    "if(!res.ok){"
    "const t=await res.text();"
    "return{status:res.status,body:t.substring(0,2000),fetch_hook:fetchStr};}"
    # 读取完整 SSE body
    "const rdr=res.body.getReader();"
    "const dec=new TextDecoder();"
    "let body='';"
    "while(true){"
    "const{done,value}=await rdr.read();"
    "if(done)break;"
    "body+=dec.decode(value,{stream:true});}"
    "return{status:res.status,body:body,fetch_hook:fetchStr,body_len:body.length,response_meta:{x_ms_token:res.headers.has('x-ms-token'),agw_login:res.headers.get('x-tt-agw-login')||'',content_type:res.headers.get('content-type')||''},page_path:location.pathname};"
    "}catch(e){"
    "return{status:0,body:'JS error: '+e.message,fetch_hook:fetchStr};"
    "}}"
)

JS_STREAM_DOUBAO_LIVE = (
    "async (args) => {"
    "const emit=window[args.emit_name];"
    "const headers={'Content-Type':'application/json','Agw-Js-Conv':'str, str',"
    "'x-flow-trace':args.trace_id};"
    "try{"
    "const res=await fetch(args.url,{method:'POST',headers:headers,body:args.body,"
    "credentials:'include',signal:AbortSignal.timeout(1800000)});"
    "await emit({type:'meta',status:res.status,response_meta:{x_ms_token:res.headers.has('x-ms-token'),agw_login:res.headers.get('x-tt-agw-login')||'',content_type:res.headers.get('content-type')||''},page_path:location.pathname});"
    "if(!res.ok){const text=await res.text();"
    "await emit({type:'error',status:res.status,data:text.substring(0,2000)});return;}"
    "const reader=res.body.getReader();const decoder=new TextDecoder();"
    "while(true){const item=await reader.read();"
    "if(item.done)break;"
    "const text=decoder.decode(item.value,{stream:true});"
    "if(text)await emit({type:'chunk',data:text});}"
    "const tail=decoder.decode();if(tail)await emit({type:'chunk',data:tail});"
    "await emit({type:'done'});"
    "}catch(error){await emit({type:'error',status:0,data:String(error)});}"
    "}"
)


@dataclass(slots=True)
class DoubaoSession:
    """豆包会话状态"""

    session_id: str = ""  # 本地会话标识
    conversation_id: str = ""  # 豆包 conversation_id
    local_conversation_id: str = ""  # 本地会话ID（local_xxx）
    section_id: str = ""  # section_id
    last_message_index: int = 0  # 消息序号
    bot_id: str = ""  # 当前 bot_id
    account_sessionid: str = ""  # 创建远端会话的豆包账号
    turn_count: int = 0  # 当前会话已轮次
    created_at: float = 0.0


class DoubaoConversationStore:
    """会话状态管理器"""

    def __init__(self):
        self._sessions: dict[str, DoubaoSession] = {}  # session_id → DoubaoSession
        self._conversation_index: dict[str, str] = {}  # conversation_id → session_id

    def create_session(self, bot_id: str, conversation_id: str = "") -> DoubaoSession:
        session = DoubaoSession(
            session_id=str(uuid.uuid4()),
            conversation_id=conversation_id,
            local_conversation_id=f"local_{int(time.time() * 1000)}{uuid.uuid4().hex[:6]}",
            bot_id=bot_id,
            created_at=time.time(),
        )
        self._sessions[session.session_id] = session
        if conversation_id:
            self._conversation_index[conversation_id] = session.session_id
        return session

    def get_or_create_session(
        self, bot_id: str, conversation_id: str = ""
    ) -> DoubaoSession:
        if conversation_id:
            runtime_id = self._conversation_index.get(conversation_id, "")
            session = self._sessions.get(runtime_id)
            if session is not None:
                if session.bot_id != bot_id:
                    raise RuntimeError(
                        "Conversation bot_id does not match existing session"
                    )
                return session
        return self.create_session(bot_id, conversation_id)

    def get_session(self, session_id: str) -> Optional[DoubaoSession]:
        return self._sessions.get(session_id)

    def update_from_sse(
        self,
        session_id: str,
        conversation_id: str | None = None,
        section_id: str | None = None,
        message_index: int | None = None,
    ):
        """从 SSE 响应更新会话状态"""
        session = self._sessions.get(session_id)
        if not session:
            return

        if conversation_id:
            old_id = session.conversation_id
            session.conversation_id = conversation_id
            if old_id and old_id != conversation_id:
                self._conversation_index.pop(old_id, None)
            self._conversation_index[conversation_id] = session.session_id
        if section_id:
            session.section_id = section_id
        if message_index is not None:
            try:
                session.last_message_index = max(
                    session.last_message_index, int(message_index)
                )
            except (TypeError, ValueError):
                pass

    def build_client_meta(self, session_id: str) -> dict:
        """构建请求的 client_meta"""
        session = self._sessions.get(session_id)
        if not session:
            return {}

        is_new = not session.conversation_id

        if is_new:
            return {
                "local_conversation_id": session.local_conversation_id,
                "conversation_id": "",
                "bot_id": session.bot_id,
                "last_section_id": "",
                "last_message_index": None,
            }
        else:
            return {
                "conversation_id": session.conversation_id,
                "bot_id": session.bot_id,
                "last_section_id": session.section_id,
                "last_message_index": session.last_message_index,
            }

    def build_option(self, session_id: str, *, enable_thinking: bool = False) -> dict:
        session = self._sessions.get(session_id)
        is_new = not session.conversation_id if session else True
        option = {
            "send_message_scene": "",
            "create_time_ms": int(time.time() * 1000),
            "collect_id": "",
            "is_audio": False,
            "answer_with_suggest": False,
            "agent_mode": 2,
            "tts_switch": False,
            "need_deep_think": 1 if enable_thinking else 0,
            "click_clear_context": False,
            "from_suggest": False,
            "is_regen": False,
            "is_replace": False,
            "is_from_click_option": False,
            "is_from_click_softlink": False,
            "disable_sse_cache": False,
            "select_text_action": "",
            "is_select_text": False,
            "resend_for_regen": False,
            "scene_type": 0,
            "unique_key": str(uuid.uuid4()),
            "start_seq": 0,
            "need_create_conversation": is_new,
            "regen_query_id": [],
            "edit_query_id": [],
            "regen_instruction": "",
            "no_replace_for_regen": False,
            "message_from": 0,
            "shared_app_name": "",
            "shared_app_id": "",
            "sse_recv_event_options": {"support_chunk_delta": True},
            "is_ai_playground": False,
            "is_old_user": True,
            "recovery_option": {
                "is_recovery": False,
                "req_create_time_sec": int(time.time()),
                "append_sse_event_scene": 0,
            },
            "message_storage_type": 0,
        }
        if is_new:
            option["conversation_init_option"] = {"need_ack_conversation": True}
        return option

    def build_message(self, text: str) -> dict:
        """构建消息体"""
        return {
            "local_message_id": str(uuid.uuid4()),
            "content_block": [
                {
                    "block_type": 10000,
                    "content": {
                        "text_block": {
                            "text": text,
                            "icon_url": "",
                            "icon_url_dark": "",
                            "summary": "",
                        },
                        "pc_event_block": "",
                    },
                    "block_id": str(uuid.uuid4()),
                    "parent_id": "",
                    "meta_info": [],
                    "append_fields": [],
                }
            ],
            "message_status": 0,
        }

    def build_ext(self, session_id: str, *, enable_thinking: bool = False) -> dict:
        session = self._sessions.get(session_id)
        is_new = not session.conversation_id if session else True
        ext = {
            "use_deep_think": "1" if enable_thinking else "0",
            "fp": DOUBAO_DEFAULT_FP,
            "collection_id": "",
            "commerce_credit_config_enable": "0",
        }
        if is_new:
            ext["sub_conv_firstmet_type"] = "1"
            ext["conversation_init_option"] = json.dumps(
                {"need_ack_conversation": True}, separators=(",", ":")
            )
        return ext

    def build_full_payload(
        self, session_id: str, text: str, *, enable_thinking: bool = False
    ) -> dict:
        """构建完整的请求 payload"""
        return {
            "client_meta": self.build_client_meta(session_id),
            "messages": [self.build_message(text)],
            "option": self.build_option(session_id, enable_thinking=enable_thinking),
            "user_context": [],
            "ext": self.build_ext(session_id, enable_thinking=enable_thinking),
        }

    def increment_turn(self, session_id: str):
        """增加轮次计数"""
        session = self._sessions.get(session_id)
        if session:
            session.turn_count += 1

    def remove_session(self, session_id: str):
        session = self._sessions.pop(session_id, None)
        if session and session.conversation_id:
            self._conversation_index.pop(session.conversation_id, None)

    def status(self) -> dict:
        return {
            "active_sessions": len(self._sessions),
        }

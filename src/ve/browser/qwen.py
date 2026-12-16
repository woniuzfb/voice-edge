from __future__ import annotations

from starlette.responses import JSONResponse, StreamingResponse
from http.cookies import SimpleCookie
import asyncio
import concurrent.futures
from dataclasses import dataclass, field
import json
import logging
import queue
import re
import sys
import threading
import time
import urllib.parse
import uuid

import ve.browser.common as _m_ve_browser_common
from ve.core.config import _qwen_log
from ve.protocol.browser_relay import (
    BROWSER_RELAY,
    BrowserRelay,
    _browser_append_inline_files,
    _browser_attachments_egress_stub,
)
from ve.protocol.browser_state_store import (
    VOICE_EDGE_BROWSER_AUTH_ENV_PRIORITY,
    _browser_error_is_stale_conversation,
    _browser_nav_landed_on_root,
    _browser_state_remove_conversation_values,
    _browser_state_update,
)
from ve.protocol.client_extract import ClineEnvelope
from ve.protocol.sse import (
    _SSE_DONE_FRAME,
    resolve_thinking_enabled_from_body,
)


@dataclass(slots=True)
class QwenBrowserAccount:
    token: str
    account_id: str
    cookies: list[dict] = field(default_factory=list)
    cookie_source: str = "none"
    cookie_generation: int = 0
    verification_required: bool = False
    verification_url: str = ""
    last_error: str = ""
    updated_at: float = 0.0


def _normalize_qwen_cookie(raw: dict) -> dict | None:
    if not isinstance(raw, dict):
        return None
    name = str(raw.get("name") or "").strip()
    value = str(raw.get("value") or "")
    domain = str(raw.get("domain") or "").strip().lower()
    path = str(raw.get("path") or "/").strip() or "/"
    allowed = (
        domain == "qwen.ai"
        or domain.endswith(".qwen.ai")
        or domain == "aliyun.com"
        or domain.endswith(".aliyun.com")
        or domain == "alibaba.com"
        or domain.endswith(".alibaba.com")
    )
    if not name or not value or not allowed:
        return None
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
    return item


def _load_qwen_cookie_header() -> list[dict]:
    """Parse QWEN_COOKIE_HEADER into a safe structured cold-start snapshot.

    A raw Cookie header does not preserve Domain/Path metadata, so entries are
    scoped to the configured Qwen browser host and '/'. Firefox Auth Sync later
    replaces this snapshot with the full structured Cookie set.
    """
    stored = _m_ve_browser_common._browser_stored_auth("qwen").get("cookies")
    stored_cookies = [dict(item) for item in stored] if isinstance(stored, list) else []
    raw = _m_ve_browser_common.QWEN_COOKIE_HEADER
    if stored_cookies and not VOICE_EDGE_BROWSER_AUTH_ENV_PRIORITY:
        return stored_cookies
    if not raw:
        return stored_cookies

    jar = SimpleCookie()
    try:
        jar.load(raw)
    except Exception as exc:
        raise RuntimeError("QWEN_COOKIE_HEADER is not a valid Cookie header") from exc

    host = (
        str(
            urllib.parse.urlparse(_m_ve_browser_common.QWEN_BROWSER_BASE_URL).hostname
            or ""
        )
        .strip()
        .lower()
    )
    if not host:
        raise RuntimeError("QWEN_BROWSER_BASE_URL does not contain a valid host")

    cookies: list[dict] = []
    for name, morsel in jar.items():
        cookie_name = str(name or "").strip()
        cookie_value = str(morsel.value or "")
        if not cookie_name or not cookie_value:
            continue
        cookies.append(
            {
                "name": cookie_name,
                "value": cookie_value,
                "domain": host,
                "path": "/",
                "secure": _m_ve_browser_common.QWEN_BROWSER_BASE_URL.lower().startswith(
                    "https://"
                ),
                "httpOnly": False,
            }
        )

    if not cookies:
        raise RuntimeError("QWEN_COOKIE_HEADER did not contain any cookies")
    _browser_state_update("qwen", "auth", {"cookies": cookies})
    return cookies


def _extract_qwen_verification_url(status: int, body: str) -> str:
    if int(status or 0) not in {401, 403, 429}:
        return ""
    raw = str(body or "").replace("\\/", "/")
    try:
        root = json.loads(raw)
    except Exception:
        root = raw
    strings: list[str] = []

    def walk(value):
        if isinstance(value, dict):
            for child in value.values():
                walk(child)
        elif isinstance(value, list):
            for child in value:
                walk(child)
        elif isinstance(value, str):
            strings.append(value.replace("\\/", "/"))

    walk(root)
    strings.append(raw)
    candidates: list[str] = []
    for value in strings:
        candidates.extend(re.findall(r"https?://[^\s\"\'<>]+", value))
        try:
            decoded = urllib.parse.unquote(value)
        except Exception:
            decoded = value
        if decoded != value:
            candidates.extend(re.findall(r"https?://[^\s\"\'<>]+", decoded))
    for url in candidates:
        lowered = url.lower()
        if any(
            word in lowered for word in ("captcha", "punish", "verify", "challenge")
        ):
            return url.rstrip(".,;)")
    return ""


def _notify_qwen_auth_required(
    account_id: str, verification_url: str, status: int
) -> None:
    server = globals().get("AUTH_SYNC_SERVER")
    if server is not None:
        server.notify_qwen_auth_required(account_id, verification_url, status)


@dataclass(slots=True)
class QwenConversationState:
    chat_id: str
    parent_id: str = ""
    response_index: int = 0


def _install_playwright_loop_exception_handler(
    loop: asyncio.AbstractEventLoop,
    logger: logging.Logger,
    label: str,
) -> None:
    previous_handler = loop.get_exception_handler()
    if isinstance(
        previous_handler, _m_ve_browser_common._PlaywrightLoopExceptionHandler
    ):
        return
    loop.set_exception_handler(
        _m_ve_browser_common._PlaywrightLoopExceptionHandler(
            logger, label, previous_handler
        )
    )


class QwenBrowserRuntime:
    """Browser-only Qwen web transport with a dedicated asyncio thread."""

    def __init__(self):
        self._start_lock = threading.Lock()
        self._ready = threading.Event()
        self._thread = None
        self._loop = None
        self._browser_cm = None
        self._browser = None
        self._pages = None
        self._init_lock = None
        self._shutdown = threading.Event()
        self._active_futures = set()
        self._active_lock = threading.Lock()
        self._token_index = 0
        self._accounts_lock = threading.RLock()
        self._accounts: dict[str, QwenBrowserAccount] = {}
        self._conversation_lock = threading.RLock()
        self._conversations: dict[str, QwenConversationState] = {}
        # Contexts are pooled. Track which account snapshot generation was
        # injected so page-updated dynamic cookies are not overwritten on
        # every request.
        self._context_cookie_state: dict[int, tuple[str, int]] = {}
        self._page_emit_queues: dict[int, queue.Queue] = {}
        self._page_emit_lock = threading.RLock()
        self._page_emit_bindings: set[int] = set()

    def _refresh_accounts(self) -> None:
        tokens = _m_ve_browser_common._load_qwen_browser_tokens()
        environment_cookies = _load_qwen_cookie_header()
        if environment_cookies and len(tokens) > 1:
            raise RuntimeError(
                "QWEN_COOKIE_HEADER can only be used with one Qwen token; "
                "use Firefox Auth Sync for per-account cookies when "
                "QWEN_TOKENS contains multiple accounts"
            )

        with self._accounts_lock:
            existing = self._accounts
            self._accounts = {
                _m_ve_browser_common._qwen_account_id(token): existing.get(
                    _m_ve_browser_common._qwen_account_id(token),
                    QwenBrowserAccount(
                        token=token,
                        account_id=_m_ve_browser_common._qwen_account_id(token),
                    ),
                )
                for token in tokens
            }
            for token in tokens:
                account = self._accounts[_m_ve_browser_common._qwen_account_id(token)]
                account.token = token
                # Environment Cookies are a cold-start fallback only. Never
                # overwrite an existing snapshot, especially one synchronized
                # from Firefox after browser verification.
                if environment_cookies and not account.cookies:
                    account.cookies = [dict(item) for item in environment_cookies]
                    account.cookie_source = "QWEN_COOKIE_HEADER"
                    account.cookie_generation += 1
                    account.updated_at = time.time()
                    _qwen_log.info(
                        "Loaded Qwen Cookie header: account=%s count=%d names=%s",
                        account.account_id,
                        len(account.cookies),
                        sorted(
                            {str(item.get("name") or "") for item in account.cookies}
                        ),
                    )

    def _account_for_token(self, token: str) -> QwenBrowserAccount:
        self._refresh_accounts()
        account_id = _m_ve_browser_common._qwen_account_id(token)
        with self._accounts_lock:
            account = self._accounts.get(account_id)
            if account is None:
                account = QwenBrowserAccount(token=token, account_id=account_id)
                self._accounts[account_id] = account
            return account

    async def _apply_account_cookies(self, context, account: QwenBrowserAccount) -> int:
        cookies = [dict(item) for item in account.cookies]
        context_key = id(context)
        desired_state = (account.account_id, int(account.cookie_generation))
        if self._context_cookie_state.get(context_key) == desired_state:
            return 0

        # A pooled context may previously belong to another account. Clear it
        # only when the selected account or its Firefox/environment snapshot
        # generation changes. This preserves cookies updated by the Qwen page
        # between ordinary requests.
        await context.clear_cookies()
        if cookies:
            await context.add_cookies(cookies)
        self._context_cookie_state[context_key] = desired_state
        _qwen_log.debug(
            "[Debug] applied Qwen cookie snapshot account=%s source=%s "
            "generation=%d count=%d names=%s",
            account.account_id,
            account.cookie_source,
            account.cookie_generation,
            len(cookies),
            sorted({str(item.get("name") or "") for item in cookies}),
        )
        return len(cookies)

    def _conversation_state(self, chat_id: str) -> QwenConversationState:
        value = str(chat_id or "").strip()
        if not value:
            raise ValueError("Qwen chat_id is empty")
        with self._conversation_lock:
            state = self._conversations.get(value)
            if state is None:
                stored = _m_ve_browser_common._browser_stored_conversation("qwen")
                stored_parent = (
                    str(stored.get("parent_id") or "")
                    if str(stored.get("conversation_id") or "") == value
                    else ""
                )
                state = QwenConversationState(chat_id=value, parent_id=stored_parent)
                self._conversations[value] = state
            return state

    def _commit_qwen_response(
        self,
        chat_id: str,
        request_parent_id: str | None,
        response_id: str,
    ) -> None:
        value = str(response_id or "").strip()
        if not value:
            raise RuntimeError("Qwen answer finished without response_id")
        with self._conversation_lock:
            state = self._conversation_state(chat_id)
            current_parent = str(state.parent_id or "").strip() or None
            if current_parent != (str(request_parent_id or "").strip() or None):
                raise RuntimeError(
                    "Qwen parent state changed while the stream was running"
                )
            state.parent_id = value
            state.response_index += 1
            _browser_state_update(
                "qwen",
                "conversation",
                {"conversation_id": chat_id, "parent_id": value},
            )

    def _mark_verification_required(
        self, token: str, status: int, body: str
    ) -> dict | None:
        verification_url = _extract_qwen_verification_url(status, body)
        if not verification_url:
            return None
        account = self._account_for_token(token)
        with self._accounts_lock:
            account.verification_required = True
            account.verification_url = verification_url
            account.last_error = f"HTTP {int(status or 0)}"
            account.updated_at = time.time()
        _notify_qwen_auth_required(
            account.account_id, verification_url, int(status or 0)
        )
        _qwen_log.warning(
            "Qwen browser verification required: account=%s status=%s url_host=%s",
            account.account_id,
            int(status or 0),
            urllib.parse.urlparse(verification_url).hostname or "unknown",
        )
        return {
            "type": "error",
            "error_type": "qwen_verification_required",
            "message": "Qwen browser verification is required; complete it in Firefox.",
            "verification_url": verification_url,
            "account_id": account.account_id,
            "retryable": False,
        }

    async def _apply_auth_snapshot(self, snapshot: dict) -> dict:
        account_id = str(snapshot.get("account_id") or "").strip()
        cookies_raw = snapshot.get("cookies")
        if not account_id or not isinstance(cookies_raw, list):
            raise ValueError("Qwen AUTH_SNAPSHOT requires account_id and cookies[]")
        self._refresh_accounts()
        with self._accounts_lock:
            account = self._accounts.get(account_id)
        if account is None:
            raise ValueError("Unknown Qwen account_id")
        normalized: list[dict] = []
        seen = set()
        for raw in cookies_raw:
            item = _normalize_qwen_cookie(raw)
            if not item:
                continue
            key = (item["name"], item["domain"], item["path"])
            if key in seen:
                continue
            seen.add(key)
            normalized.append(item)
        if not normalized:
            raise ValueError("No valid Qwen cookies were supplied")
        if not any(item.get("name") == "x5sec" for item in normalized):
            raise ValueError("The Qwen snapshot does not contain x5sec")
        with self._accounts_lock:
            old_keys = {
                (c.get("name"), c.get("domain"), c.get("path")) for c in account.cookies
            }
            new_keys = {
                (c.get("name"), c.get("domain"), c.get("path")) for c in normalized
            }
            changed_names = sorted({str(key[0] or "") for key in old_keys ^ new_keys})
            account.cookies = normalized
            account.cookie_source = "firefox"
            account.cookie_generation += 1
            account.verification_required = False
            account.verification_url = ""
            account.last_error = ""
            account.updated_at = time.time()
        _browser_state_update(
            "qwen",
            "auth",
            {"cookies": [dict(item) for item in normalized], "account_id": account_id},
        )
        await self._initialize()
        applied_contexts = 0
        entries = []
        while self._pages is not None and not self._pages.empty():
            try:
                entry = self._pages.get_nowait()
            except asyncio.QueueEmpty:
                break
            entries.append(entry)
        pages = self._pages
        if pages is None:
            raise RuntimeError("Qwen page pool is not initialized")
        for page, context in entries:
            try:
                await context.clear_cookies()
                await context.add_cookies([dict(item) for item in normalized])
                self._context_cookie_state[id(context)] = (
                    account.account_id,
                    int(account.cookie_generation),
                )
                applied_contexts += 1
            finally:
                await pages.put((page, context))
        _qwen_log.info(
            "Applied Firefox Qwen cookie snapshot: account=%s cookies=%d contexts=%d names=%s",
            account_id,
            len(normalized),
            applied_contexts,
            sorted({str(item.get("name") or "") for item in normalized}),
        )
        return {
            "type": "AUTH_APPLIED",
            "provider": "qwen",
            "success": True,
            "validated": True,
            "account_id": account_id,
            "cookie_count": len(normalized),
            "contexts": applied_contexts,
            "changed_cookie_names": changed_names,
            "x5sec_present": True,
        }

    def apply_auth_snapshot(self, snapshot: dict, timeout: float = 30.0) -> dict:
        self._ensure_loop()
        loop = self._loop
        if loop is None:
            raise RuntimeError("Qwen browser event loop is not initialized")
        future = asyncio.run_coroutine_threadsafe(
            self._apply_auth_snapshot(snapshot), loop
        )
        return future.result(timeout=max(5.0, float(timeout)))

    def _ensure_loop(self):
        if self._thread and self._thread.is_alive() and self._loop:
            return
        with self._start_lock:
            if self._thread and self._thread.is_alive() and self._loop:
                return
            self._ready.clear()
            self._thread = threading.Thread(
                target=self._loop_worker,
                name="qwen-browser-runtime",
                daemon=False,
            )
            self._thread.start()
            if not self._ready.wait(timeout=20):
                raise RuntimeError("Qwen browser runtime loop failed to start")

    def _loop_worker(self):
        loop = asyncio.new_event_loop()
        asyncio.set_event_loop(loop)
        _install_playwright_loop_exception_handler(loop, _qwen_log, "Qwen")
        self._loop = loop
        self._ready.set()
        try:
            loop.run_forever()
        finally:
            pending = asyncio.all_tasks(loop)
            for task in pending:
                task.cancel()
            if pending:
                loop.run_until_complete(
                    asyncio.gather(*pending, return_exceptions=True)
                )
            loop.close()

    async def _initialize(self):
        if self._browser is not None and self._pages is not None:
            return
        if self._init_lock is None:
            self._init_lock = asyncio.Lock()
        async with self._init_lock:
            if self._browser is not None and self._pages is not None:
                return
            tokens = _m_ve_browser_common._load_qwen_browser_tokens()
            if not tokens:
                raise RuntimeError("Set QWEN_TOKEN or QWEN_TOKENS for LLM:qwen")
            try:
                from camoufox.async_api import AsyncCamoufox
            except ImportError as exc:
                raise RuntimeError(
                    "Qwen browser backend requires: pip install camoufox && python -m camoufox fetch"
                ) from exc
            self._browser_cm = AsyncCamoufox(
                headless=_m_ve_browser_common.QWEN_BROWSER_HEADLESS,
                humanize=True,
                i_know_what_im_doing=True,
                os="macos" if sys.platform == "darwin" else None,
            )
            self._browser = await self._browser_cm.__aenter__()
            self._pages = asyncio.Queue(
                maxsize=_m_ve_browser_common.QWEN_BROWSER_POOL_SIZE
            )
            browser = self._browser
            if browser is None:
                raise RuntimeError("Qwen browser failed to initialize")
            for index in range(_m_ve_browser_common.QWEN_BROWSER_POOL_SIZE):
                context = await browser.new_context(  # pyright: ignore[reportAttributeAccessIssue, reportOptionalMemberAccess, reportArgumentType]
                    locale="zh-CN",
                    timezone_id="Asia/Shanghai",
                )
                page = await context.new_page()
                response = await page.goto(
                    _m_ve_browser_common.QWEN_BROWSER_BASE_URL + "/",
                    wait_until="domcontentloaded",
                    timeout=60000,
                )
                _qwen_log.debug(
                    "[Debug] Qwen page %d ready status=%s url=%s",
                    index + 1,
                    response.status if response else None,
                    page.url,
                )
                await self._pages.put((page, context))
            _qwen_log.info(
                "Qwen browser backend ready: engine=camoufox pool_size=%d tokens=%s",
                _m_ve_browser_common.QWEN_BROWSER_POOL_SIZE,
                [_m_ve_browser_common._mask_qwen_token(v) for v in tokens],
            )

    def _next_token(self) -> str:
        tokens = _m_ve_browser_common._load_qwen_browser_tokens()
        if not tokens:
            raise RuntimeError("Set QWEN_TOKEN or QWEN_TOKENS for LLM:qwen")
        token = tokens[self._token_index % len(tokens)]
        self._token_index = (self._token_index + 1) % len(tokens)
        return token

    async def _page_json(self, page, method: str, path: str, token: str, body=None):
        return await page.evaluate(
            """async (args) => {
                try {
                    const response = await fetch(args.url, {
                        method: args.method,
                        headers: {
                            'Accept': 'application/json, text/plain, */*',
                            'Content-Type': 'application/json',
                            'Version': '0.2.76',
                            'source': 'web',
                            'X-Request-Id': crypto.randomUUID(),
                            'Timezone': (() => { const d=new Date(); const days=['Sun','Mon','Tue','Wed','Thu','Fri','Sat']; const months=['Jan','Feb','Mar','Apr','May','Jun','Jul','Aug','Sep','Oct','Nov','Dec']; const pad=n=>String(n).padStart(2,'0'); const offset=-d.getTimezoneOffset(); const sign=offset>=0?'+':'-'; const abs=Math.abs(offset); return `${days[d.getDay()]} ${months[d.getMonth()]} ${pad(d.getDate())} ${d.getFullYear()} ${pad(d.getHours())}:${pad(d.getMinutes())}:${pad(d.getSeconds())} GMT${sign}${pad(Math.floor(abs/60))}${pad(abs%60)}`; })()
                        },
                        body: args.body === null ? undefined : JSON.stringify(args.body),
                        credentials: 'include'
                    });
                    return {status: response.status, body: await response.text()};
                } catch (error) {
                    return {status: 0, body: String(error)};
                }
            }""",
            {
                "url": _m_ve_browser_common.QWEN_BROWSER_BASE_URL + path,
                "method": method,
                "token": token,
                "body": body,
            },
        )

    async def _ensure_qwen_page_path(self, page, path: str) -> None:
        expected_path = "/" + str(path or "").lstrip("/")
        normalized_expected = expected_path.rstrip("/") or "/"

        async def current_pathname() -> str:
            try:
                value = await page.evaluate("() => window.location.pathname")
            except Exception:
                value = urllib.parse.urlparse(str(page.url or "")).path
            return str(value or "").rstrip("/") or "/"

        current_path = await current_pathname()
        if current_path == normalized_expected:
            return

        target_url = _m_ve_browser_common.QWEN_BROWSER_BASE_URL + expected_path
        response = None
        last_abort = None

        # Firefox can abort page.goto() with NS_BINDING_ABORTED when the Qwen
        # SPA performs a competing client-side navigation during startup. The
        # navigation may still have reached the requested path. Treat that
        # specific condition as recoverable, let the page settle, inspect the
        # final path, and retry once only when necessary.
        for attempt in range(2):
            try:
                response = await page.goto(
                    target_url,
                    wait_until="domcontentloaded",
                    timeout=60000,
                )
                last_abort = None
                break
            except Exception as exc:
                if "NS_BINDING_ABORTED" not in str(exc):
                    raise
                last_abort = exc
                _qwen_log.debug(
                    "[Debug] Qwen navigation was aborted by the browser; "
                    "checking settled path attempt=%d target=%s current_url=%s",
                    attempt + 1,
                    normalized_expected,
                    str(page.url or "")[:200],
                )
                try:
                    await page.wait_for_timeout(500)
                    await page.wait_for_load_state(
                        "domcontentloaded",
                        timeout=10000,
                    )
                except Exception:
                    pass

                settled_path = await current_pathname()
                if settled_path == normalized_expected:
                    last_abort = None
                    break
                if attempt == 0:
                    continue

        actual_path = await current_pathname()
        if actual_path != normalized_expected:
            # A deleted/invalid Qwen conversation is bounced to the site root.
            # That redirect (not any toast text) is the reliable stale signal.
            # Only a real conversation route (/c/<id>, not /c/new-chat) can be
            # stale; landing on a different specific route is a genuine bug.
            if (
                normalized_expected.startswith("/c/")
                and normalized_expected != "/c/new-chat"
                and _browser_nav_landed_on_root(actual_path)
            ):
                raise _m_ve_browser_common.BrowserStaleConversationError(
                    "qwen",
                    normalized_expected[len("/c/") :],
                    actual_path,
                    normalized_expected,
                )
            if last_abort is not None:
                raise RuntimeError(
                    "Qwen page navigation was repeatedly aborted: "
                    f"actual={actual_path!r} expected={normalized_expected!r}"
                ) from None
            raise RuntimeError(
                "Qwen page path mismatch: "
                f"actual={actual_path!r} expected={normalized_expected!r}"
            )

        _qwen_log.debug(
            "[Debug] Qwen page prepared path=%s status=%s title=%r",
            actual_path,
            response.status if response else None,
            (await page.title())[:80],
        )

    async def _set_qwen_spa_path(self, page, path: str) -> None:
        """Update Qwen's visible SPA route without issuing a document request."""
        expected_path = "/" + str(path or "").lstrip("/")
        normalized_expected = expected_path.rstrip("/") or "/"
        actual_path = (
            str(
                await page.evaluate(
                    """(targetPath) => {
                    const normalized = targetPath.startsWith('/')
                        ? targetPath
                        : '/' + targetPath;
                    const targetUrl = new URL(normalized, window.location.origin);
                    history.replaceState(history.state, '', targetUrl.href);
                    return window.location.pathname;
                }""",
                    expected_path,
                )
            ).rstrip("/")
            or "/"
        )
        if actual_path != normalized_expected:
            raise RuntimeError(
                "Qwen SPA path update failed: "
                f"actual={actual_path!r} expected={normalized_expected!r}"
            )
        _qwen_log.debug(
            "[Debug] Qwen SPA route updated without navigation path=%s",
            actual_path,
        )

    async def _ensure_qwen_conversation_page(self, page, chat_id: str) -> None:
        value = str(chat_id or "").strip()
        if not value:
            raise ValueError("Qwen conversation ID is empty")
        await self._ensure_qwen_page_path(
            page,
            "/c/" + urllib.parse.quote(value, safe=""),
        )

    async def _create_chat(self, page, token: str, model: str) -> str:
        now_ms = int(time.time() * 1000)
        account = self._account_for_token(token)
        await self._apply_account_cookies(page.context, account)
        # Qwen is a single-page application. Its new-chat URL is normally a
        # history route, not a separately loaded document. Update the visible
        # route so fetch derives Referer=/c/new-chat without issuing GET
        # /c/new-chat or racing the application's own router.
        await self._set_qwen_spa_path(page, "/c/new-chat")
        result = await self._page_json(
            page,
            "POST",
            "/api/v2/chats/new",
            token,
            {
                "chatId": "",
                "models": [model],
                "project_id": "",
                "timestamp": now_ms,
                "chat_type": "t2t",
                "chat_mode": "normal",
            },
        )
        if int(result.get("status", 0)) != 200:
            verification = self._mark_verification_required(
                token,
                int(result.get("status", 0)),
                str(result.get("body", "")),
            )
            if verification:
                raise RuntimeError(json.dumps(verification, ensure_ascii=False))
            raise RuntimeError(
                f"Qwen create_chat HTTP {result.get('status')}: {str(result.get('body', ''))[:300]}"
            )
        try:
            payload = json.loads(result.get("body", ""))
            chat_id = str(payload.get("data", {}).get("id", "")).strip()
        except Exception as exc:
            raise RuntimeError("Qwen create_chat returned invalid JSON") from exc
        if not chat_id:
            raise RuntimeError("Qwen create_chat returned no chat id")
        # Creating a chat also changes only the SPA route in the normal web
        # flow. Keep the already initialized page and update its history URL so
        # chat/completions naturally receives Referer=/c/<chat_id>. Existing
        # conversations supplied by callers still use real page navigation in
        # _ensure_qwen_conversation_page() so their history can be restored.
        await self._set_qwen_spa_path(
            page,
            "/c/" + urllib.parse.quote(chat_id, safe=""),
        )
        self._conversation_state(chat_id)
        return chat_id

    async def _qwen_stale_redirect(self, page, chat_id, max_wait):
        """Return a BrowserStaleConversationError if a deleted Qwen
        conversation redirected the page to the site root, else None.

        A deleted conversation loads /c/<id> normally (the navigation guard
        passes and the completion stream may even start), then shows a
        transient toast and redirects to root a few seconds later. Neither
        the toast text (language-dependent) nor the truncated stream is a
        reliable marker, but the redirect to root is. Poll the settled path
        up to max_wait seconds, breaking as soon as root is observed.
        """
        chat_id = str(chat_id or "").strip()
        if not chat_id:
            return None
        deadline = time.monotonic() + max(0.0, float(max_wait))
        while True:
            try:
                landed = str(
                    await page.evaluate("() => window.location.pathname") or ""
                )
            except Exception:
                landed = urllib.parse.urlparse(str(page.url or "")).path
            if _browser_nav_landed_on_root(landed):
                return _m_ve_browser_common.BrowserStaleConversationError(
                    "qwen", chat_id, landed or "/", "/c/" + chat_id
                )
            if time.monotonic() >= deadline:
                return None
            try:
                await page.wait_for_timeout(400)
            except Exception:
                await asyncio.sleep(0.4)

    async def _chat_stream(
        self,
        prompt: str,
        chat_id: str,
        output_queue,
        *,
        enable_thinking: bool = True,
    ):
        await self._initialize()
        pages = self._pages
        if pages is None:
            raise RuntimeError("Qwen browser page pool was not initialized")
        page, context = await pages.get()
        token = self._next_token()
        account = self._account_for_token(token)
        await self._apply_account_cookies(context, account)
        terminal = False
        page_key = id(page)
        emit_name = _m_ve_browser_common._qwen_emit_binding_name(page_key)
        with self._page_emit_lock:
            self._page_emit_queues[page_key] = output_queue
        try:
            effective_chat_id = str(chat_id or "").strip()
            if not effective_chat_id:
                effective_chat_id = await self._create_chat(
                    page, token, _m_ve_browser_common.QWEN_BROWSER_MODEL
                )
            else:
                await self._ensure_qwen_conversation_page(
                    page,
                    effective_chat_id,
                )
            await asyncio.to_thread(
                output_queue.put,
                {"type": "conversation", "conversation_id": effective_chat_id},
            )

            if page_key not in self._page_emit_bindings:

                async def emit(_source, event, _page_key=page_key):
                    value = dict(event or {})
                    with self._page_emit_lock:
                        target = self._page_emit_queues.get(_page_key)
                    if target is None:
                        return
                    if value.get("type") in {"http_error", "error"}:
                        # The in-page fetch emits terminal failures
                        # redundantly (it also returns them as the evaluate
                        # result). The synchronous result-path below is the
                        # single authority so it can probe for a deleted-
                        # conversation redirect and attach a stale flag. If
                        # this branch forwarded the raw error, the consumer
                        # would see it first, without the stale signal.
                        _qwen_log.debug(
                            "[Debug] Qwen terminal %s seen via binding "
                            "status=%s (handled by result-path)",
                            value.get("type"),
                            value.get("status"),
                        )
                        return
                    await asyncio.to_thread(target.put, value)

                await page.expose_binding(emit_name, emit)
                self._page_emit_bindings.add(page_key)
            conversation_state = self._conversation_state(effective_chat_id)
            with self._conversation_lock:
                request_parent_id = conversation_state.parent_id or None
            payload = _m_ve_browser_common._build_qwen_payload(
                effective_chat_id,
                _m_ve_browser_common.QWEN_BROWSER_MODEL,
                prompt,
                parent_id=request_parent_id,
                enable_thinking=enable_thinking,
            )
            try:
                result = await page.evaluate(
                    r"""async (args) => {
                    const emit = window[args.emitName];
                    try {
                        const response = await fetch(args.url, {
                            method: 'POST',
                            headers: {
                                'Accept': 'application/json',
                                'X-Accel-Buffering': 'no',
                                'Content-Type': 'application/json',
                                'Version': '0.2.76',
                                'source': 'web',
                                'X-Request-Id': crypto.randomUUID(),
                                'Timezone': (() => { const d=new Date(); const days=['Sun','Mon','Tue','Wed','Thu','Fri','Sat']; const months=['Jan','Feb','Mar','Apr','May','Jun','Jul','Aug','Sep','Oct','Nov','Dec']; const pad=n=>String(n).padStart(2,'0'); const offset=-d.getTimezoneOffset(); const sign=offset>=0?'+':'-'; const abs=Math.abs(offset); return `${days[d.getDay()]} ${months[d.getMonth()]} ${pad(d.getDate())} ${d.getFullYear()} ${pad(d.getHours())}:${pad(d.getMinutes())}:${pad(d.getSeconds())} GMT${sign}${pad(Math.floor(abs/60))}${pad(abs%60)}`; })()
                            },
                            body: JSON.stringify(args.payload),
                            credentials: 'include'
                        });
                        if (!response.ok) {
                            const errorBody=(await response.text()).slice(0,20000);
                            await emit({type:'http_error', status:response.status, message:errorBody});
                            return {status:response.status, body:errorBody};
                        }
                        const reader = response.body.getReader();
                        const decoder = new TextDecoder();
                        let pending = '';
                        let pendingResponseId = '';
                        let answerFinished = false;
                        let answerChars = 0;
                        const processObject = async (obj) => {
                            const created = obj && obj['response.created'];
                            if (created && typeof created === 'object') {
                                const createdChatId = String(created.chat_id || '');
                                const responseId = String(created.response_id || '');
                                if (createdChatId && createdChatId !== args.chatId) {
                                    throw new Error('Qwen SSE chat_id mismatch');
                                }
                                if (responseId) {
                                    if (pendingResponseId && pendingResponseId !== responseId) {
                                        throw new Error('Qwen response_id changed during stream');
                                    }
                                    pendingResponseId = responseId;
                                }
                                return;
                            }
                            const responseId = String((obj && obj.response_id) || '');
                            if (responseId) {
                                if (pendingResponseId && pendingResponseId !== responseId) {
                                    throw new Error('Qwen response_id changed during stream');
                                }
                                pendingResponseId = responseId;
                            }
                            const choices = obj && obj.choices;
                            if (!Array.isArray(choices)) return;
                            for (const choice of choices) {
                                const delta = choice && choice.delta;
                                if (!delta || typeof delta !== 'object') continue;
                                const phase = String(delta.phase || '').toLowerCase();
                                const status = String(delta.status || '').toLowerCase();
                                const content = String(delta.content || '');
                                if (phase === 'answer' && content) {
                                    answerChars += content.length;
                                    await emit({type:'delta', content:content});
                                }
                                if (phase === 'answer' && status === 'finished') {
                                    answerFinished = true;
                                }
                            }
                        };
                        const processPacket = async (packet) => {
                            for (const line of packet.replaceAll(String.fromCharCode(13), '').split(String.fromCharCode(10))) {
                                if (!line.startsWith('data:')) continue;
                                const raw = line.slice(5).trim();
                                if (!raw || raw === '[DONE]') continue;
                                try { await processObject(JSON.parse(raw)); } catch (error) {
                                    if (error instanceof SyntaxError) continue;
                                    throw error;
                                }
                            }
                        };
                        const eventSeparator = String.fromCharCode(10) + String.fromCharCode(10);
                        while (true) {
                            const item = await reader.read();
                            if (item.done) break;
                            pending += decoder.decode(item.value, {stream:true});
                            while (pending.includes(eventSeparator)) {
                                const split = pending.indexOf(eventSeparator);
                                const packet = pending.slice(0, split);
                                pending = pending.slice(split + eventSeparator.length);
                                await processPacket(packet);
                            }
                        }
                        pending += decoder.decode();
                        if (pending.trim()) await processPacket(pending);
                        if (!answerFinished) {
                            throw new Error('Qwen stream ended without finished answer event');
                        }
                        if (!pendingResponseId) {
                            throw new Error('Qwen stream finished without response_id');
                        }
                        await emit({
                            type:'qwen_response',
                            response_id:pendingResponseId,
                            answer_chars:answerChars,
                            answer_finished:true
                        });
                        await emit({type:'done'});
                        return {
                            status:200,
                            response_id:pendingResponseId,
                            answer_chars:answerChars,
                            answer_finished:true
                        };
                    } catch (error) {
                        await emit({type:'error', status:0, message:String(error)});
                        return {status:0, body:String(error)};
                    }
                }""",
                    {
                        "url": _m_ve_browser_common.QWEN_BROWSER_BASE_URL
                        + "/api/v2/chat/completions?chat_id="
                        + urllib.parse.quote(effective_chat_id, safe=""),
                        "payload": payload,
                        "emitName": emit_name,
                        "chatId": effective_chat_id,
                    },
                )
            except _m_ve_browser_common.BrowserStaleConversationError:
                raise
            except Exception as exc:
                # A deleted conversation can redirect the page to root while
                # the fetch is running, destroying its JS execution context.
                # Convert only that specific case into the stale signal.
                stale = await self._qwen_stale_redirect(
                    page,
                    effective_chat_id,
                    _m_ve_browser_common.QWEN_STALE_REDIRECT_PROBE_SECONDS,
                )
                if stale is not None:
                    raise stale from exc
                raise
            result_status = int(result.get("status", 0))
            if result_status != 200:
                verification = self._mark_verification_required(
                    token,
                    result_status,
                    str(result.get("body", "")),
                )
                if verification:
                    await asyncio.to_thread(output_queue.put, verification)
                    terminal = True
                else:
                    stale = await self._qwen_stale_redirect(
                        page,
                        effective_chat_id,
                        _m_ve_browser_common.QWEN_STALE_REDIRECT_PROBE_SECONDS,
                    )
                    if stale is not None:
                        raise stale
                    await asyncio.to_thread(
                        output_queue.put,
                        {
                            "type": "error",
                            "status": result_status,
                            "error_type": "qwen_upstream_http_error",
                            "message": str(result.get("body") or "")[:2000]
                            or f"Qwen returned HTTP {result_status}",
                        },
                    )
                    terminal = True
            else:
                if not bool(result.get("answer_finished")):
                    stale = await self._qwen_stale_redirect(
                        page,
                        effective_chat_id,
                        _m_ve_browser_common.QWEN_STALE_REDIRECT_PROBE_SECONDS,
                    )
                    if stale is not None:
                        raise stale
                    raise RuntimeError(
                        "Qwen stream completed without a finished answer"
                    )
                self._commit_qwen_response(
                    effective_chat_id,
                    request_parent_id,
                    str(result.get("response_id") or ""),
                )
                _qwen_log.debug(
                    "[Debug] Qwen response committed chat=%s "
                    "request_parent=%s response_id=%s answer_chars=%s",
                    effective_chat_id,
                    request_parent_id or "new",
                    str(result.get("response_id") or "")[:12],
                    result.get("answer_chars"),
                )
                terminal = True
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            error_event = {"type": "error", "message": str(exc), "retryable": False}
            if isinstance(exc, _m_ve_browser_common.BrowserStaleConversationError):
                # Deterministic signal for the HTTP recovery gate; no reliance
                # on fragile message/marker string matching.
                error_event["stale_conversation"] = True
            await asyncio.to_thread(output_queue.put, error_event)
            terminal = True
        finally:
            if not terminal:
                try:
                    output_queue.put_nowait(
                        {
                            "type": "error",
                            "message": "Qwen browser stream ended unexpectedly",
                        }
                    )
                except queue.Full:
                    pass
            with self._page_emit_lock:
                self._page_emit_queues.pop(page_key, None)
            pages = self._pages
            if pages is None:
                await context.close()
            else:
                await pages.put((page, context))

    def _track(self, future):
        with self._active_lock:
            self._active_futures.add(future)

        def done(value):
            with self._active_lock:
                self._active_futures.discard(value)

        future.add_done_callback(done)
        return future

    def submit_chat_stream(
        self,
        prompt: str,
        chat_id: str = "",
        *,
        enable_thinking: bool = True,
    ):
        self._ensure_loop()
        output_queue = queue.Queue(maxsize=1024)
        loop = self._loop
        if loop is None:
            raise RuntimeError("Qwen browser event loop is not initialized")
        future = asyncio.run_coroutine_threadsafe(
            self._chat_stream(
                prompt,
                chat_id,
                output_queue,
                enable_thinking=enable_thinking,
            ),
            loop,
        )
        return self._track(future), output_queue

    async def _close(self):
        await asyncio.sleep(0)
        if self._pages is not None:
            while not self._pages.empty():
                try:
                    _page, context = self._pages.get_nowait()
                    await context.close()
                except Exception:
                    pass
        self._pages = None
        self._browser = None
        # Pooled pages were closed above, so their exposed emit bindings and
        # any per-request queue references no longer exist. Clear the
        # bookkeeping; otherwise a later _initialize() could see a recycled
        # id(page) that still lives in _page_emit_bindings, skip
        # expose_binding, and leave the new page without its emit binding
        # (window.__voice_edge_qwen_emit_<id> undefined -> Qwen chat breaks).
        with self._page_emit_lock:
            self._page_emit_queues.clear()
            self._page_emit_bindings.clear()
        if self._browser_cm is not None:
            try:
                await self._browser_cm.__aexit__(None, None, None)
            except Exception:
                pass
            self._browser_cm = None

    def begin_shutdown(self):
        self._shutdown.set()
        with self._active_lock:
            futures = list(self._active_futures)
        for future in futures:
            future.cancel()
        if self._loop is not None and self._loop.is_running():
            try:
                closer = asyncio.run_coroutine_threadsafe(self._close(), self._loop)
                closer.result(timeout=8)
            except Exception:
                pass
            self._loop.call_soon_threadsafe(self._loop.stop)
        if self._thread and self._thread.is_alive():
            self._thread.join(timeout=10)


QWEN_BROWSER_RUNTIME = QwenBrowserRuntime()

_QWEN_HTTP_CHAT_LOCK = threading.Lock()

_QWEN_HTTP_LAST_CHAT_ID = ""


def _qwen_http_get_chat_id() -> str:
    with _QWEN_HTTP_CHAT_LOCK:
        current = _QWEN_HTTP_LAST_CHAT_ID
    if current:
        return current
    return str(
        _m_ve_browser_common._browser_stored_conversation("qwen").get("conversation_id")
        or ""
    )


def _qwen_http_clear_chat_id(expected: str = "") -> None:
    global _QWEN_HTTP_LAST_CHAT_ID
    with _QWEN_HTTP_CHAT_LOCK:
        if expected and _QWEN_HTTP_LAST_CHAT_ID not in {"", expected}:
            return
        _QWEN_HTTP_LAST_CHAT_ID = ""
    _browser_state_remove_conversation_values("qwen", ("conversation_id",))


def _qwen_http_set_chat_id(chat_id: str):
    global _QWEN_HTTP_LAST_CHAT_ID
    value = str(chat_id or "").strip()
    with _QWEN_HTTP_CHAT_LOCK:
        _QWEN_HTTP_LAST_CHAT_ID = value
    if value:
        _browser_state_update("qwen", "conversation", {"conversation_id": value})


async def _direct_qwen_chat_response(body: dict, messages: list, stream_mode: bool):
    # Qwen web retains its own history per chat_id. Send only the newest user
    # turn so prior turns and IDE system prompts are not replayed into the
    # visible Qwen conversation (mirrors the DeepSeek browser backend).
    # Seam #1: unified relay. Qwen metadata is relay_prompt=False /
    # supports_tools=False, so this is behavior-preserving (latest user turn
    # only) while making the path XiaoAI-bypass aware and uniform with the other
    # families. Flip the metadata later to relay the system prompt / tools.
    _qwen_prepared = BROWSER_RELAY.prepare(
        "LLM:qwen", body, messages, bypass=BrowserRelay.should_bypass(body)
    )
    prompt = _qwen_prepared.text
    # Attachment egress hook (upload not yet implemented for Qwen). The relay has
    # already parsed + stripped inline files from `prompt`; this makes any drop
    # explicit and marks where the Qwen upload path will slot in.
    _browser_attachments_egress_stub("LLM:qwen", messages)
    # keep inline file text in the prompt.
    # oversize/unreadable inline files raise ValueError; return a
    # family-correct 400 (matching m365's _client_collect_attachments) instead
    # of a 500 whose shared message would mislead a Qwen request.
    try:
        prompt = _browser_append_inline_files(prompt, messages)
    except ValueError as exc:
        return JSONResponse(
            {"error": {"message": str(exc), "type": "qwen_file_error"}},
            status_code=400,
        )
    if not prompt:
        return JSONResponse({"error": "No text provided for LLM:qwen"}, status_code=400)
    explicit_new = bool(body.get("new_conversation", False))
    requested_chat_id = str(
        body.get("conversation_id") or body.get("qwen_chat_id") or ""
    ).strip()
    chat_id = "" if explicit_new else (requested_chat_id or _qwen_http_get_chat_id())
    enable_thinking = resolve_thinking_enabled_from_body(body, default=True)
    completion_id = f"chatcmpl-qwen-{uuid.uuid4().hex}"
    created = int(time.time())
    future, event_queue = QWEN_BROWSER_RUNTIME.submit_chat_stream(
        prompt, chat_id, enable_thinking=enable_thinking
    )

    async def events():
        nonlocal future, event_queue
        effective_chat_id = chat_id
        visible_output = False
        stale_recovery_allowed = bool(
            chat_id and not requested_chat_id and not explicit_new
        )
        stale_recovery_attempted = False
        deadline = (
            time.monotonic() + _m_ve_browser_common.QWEN_BROWSER_FIRST_EVENT_TIMEOUT
        )
        while True:
            try:
                event = await asyncio.to_thread(event_queue.get, True, 1.0)
            except queue.Empty:
                if future.done():
                    try:
                        future.result()
                    except concurrent.futures.CancelledError:
                        pass
                    except Exception as exc:
                        yield {"type": "error", "message": str(exc)}
                    break
                if time.monotonic() >= deadline:
                    yield {"type": "error", "message": "Qwen browser stream timeout"}
                    future.cancel()
                    break
                continue
            kind = event.get("type")
            if _m_ve_browser_common._qwen_is_stream_content_event(kind):
                deadline = (
                    time.monotonic() + _m_ve_browser_common.QWEN_BROWSER_IDLE_TIMEOUT
                )
            if kind == "conversation":
                effective_chat_id = str(event.get("conversation_id") or "")
                if effective_chat_id:
                    _qwen_http_set_chat_id(effective_chat_id)
                yield {"type": "conversation", "conversation_id": effective_chat_id}
            elif kind == "delta":
                visible_output = True
                yield {"type": "delta", "content": str(event.get("content") or "")}
            elif kind == "error":
                message = str(event.get("message") or "Qwen browser error")
                status = int(event.get("status") or 0)
                if (
                    stale_recovery_allowed
                    and not stale_recovery_attempted
                    and not visible_output
                    and (
                        event.get("stale_conversation") is True
                        or _browser_error_is_stale_conversation("qwen", status, message)
                    )
                ):
                    stale_recovery_attempted = True
                    _qwen_http_clear_chat_id(chat_id)
                    future, event_queue = QWEN_BROWSER_RUNTIME.submit_chat_stream(
                        prompt, "", enable_thinking=enable_thinking
                    )
                    effective_chat_id = ""
                    deadline = (
                        time.monotonic()
                        + _m_ve_browser_common.QWEN_BROWSER_FIRST_EVENT_TIMEOUT
                    )
                    continue
                yield {"type": "error", "message": message}
                break
            elif kind == "done":
                yield {"type": "done", "conversation_id": effective_chat_id}
                break
        if not future.done():
            try:
                await asyncio.wait_for(asyncio.wrap_future(future), timeout=2.0)
            except Exception:
                future.cancel()

    if stream_mode:

        async def generate():
            role_sent = False
            # Seam #2 (tool interception). DORMANT while qwen supports_tools is
            # False: new_transpiler() returns None and every `is not None` guard
            # below is skipped, so this path is byte-identical to before. Flip
            # qwen's metadata (supports_tools + tool_format) to activate.
            _qwen_tool_tp = _qwen_prepared.new_transpiler()
            # Shared Cline attempt_completion envelope (no-op unless client_kind
            # == "cline"); same helper every browser family uses.
            _qwen_env = ClineEnvelope(_qwen_prepared.client_kind == "cline")
            async for event in events():
                kind = event.get("type")
                if kind == "conversation":
                    continue
                if kind == "delta":
                    content = str(event.get("content") or "")
                    if _qwen_tool_tp is not None:
                        content = "".join(_qwen_tool_tp.push(content))
                        if not content:
                            continue
                    # A (defense-in-depth, symmetric with m365): even though qwen
                    # is relay_prompt=False (the model is NOT instructed to
                    # self-wrap), a cline request could still make the model echo
                    # <attempt_completion>/<result> tags from history. strip_envelope_tags()
                    # removes only those tags (holding back a tag split across
                    # chunks); it is a byte-exact passthrough when not cline.
                    content = _qwen_env.strip_envelope_tags(content)
                    if not content:
                        continue
                    content = _qwen_env.open_prefix() + content
                    delta = {"content": content}
                    if not role_sent:
                        delta["role"] = "assistant"
                        role_sent = True
                    payload = {
                        "id": completion_id,
                        "object": "chat.completion.chunk",
                        "created": created,
                        "model": "LLM:qwen",
                        "choices": [
                            {"index": 0, "delta": delta, "finish_reason": None}
                        ],
                    }
                    yield "data: " + json.dumps(payload, ensure_ascii=False) + "\n\n"
                elif kind == "error":
                    yield (
                        "data: "
                        + json.dumps(
                            {
                                "error": {
                                    "message": event.get("message"),
                                    "type": "qwen_browser_error",
                                }
                            },
                            ensure_ascii=False,
                        )
                        + "\n\n"
                    )
                elif kind == "done":
                    _qwen_cid = event.get("conversation_id", "")
                    if _qwen_tool_tp is not None:
                        # Seam #2 terminal (dormant while tp is None). A parsed
                        # tool block finishes as OpenAI tool_calls; otherwise any
                        # held-back tail is flushed as a final content delta.
                        _qwen_calls = _qwen_tool_tp.finish_tool_calls()
                        if _qwen_calls:
                            # tool_call turn: no Cline envelope (a call is a
                            # request, not the final result).
                            _qwen_close = _qwen_env.suppress()
                            if _qwen_close:
                                yield (
                                    "data: "
                                    + json.dumps(
                                        {
                                            "id": completion_id,
                                            "object": "chat.completion.chunk",
                                            "created": created,
                                            "model": "LLM:qwen",
                                            "choices": [
                                                {
                                                    "index": 0,
                                                    "delta": (
                                                        {
                                                            "role": "assistant",
                                                            "content": _qwen_close,
                                                        }
                                                        if not role_sent
                                                        else {"content": _qwen_close}
                                                    ),
                                                    "finish_reason": None,
                                                }
                                            ],
                                        },
                                        ensure_ascii=False,
                                    )
                                    + "\n\n"
                                )
                                role_sent = True
                            _tc = [
                                {
                                    "index": _i,
                                    "id": _c["id"],
                                    "type": "function",
                                    "function": _c["function"],
                                }
                                for _i, _c in enumerate(_qwen_calls)
                            ]
                            yield (
                                "data: "
                                + json.dumps(
                                    {
                                        "id": completion_id,
                                        "object": "chat.completion.chunk",
                                        "created": created,
                                        "model": "LLM:qwen",
                                        "choices": [
                                            {
                                                "index": 0,
                                                "delta": (
                                                    {
                                                        "role": "assistant",
                                                        "tool_calls": _tc,
                                                    }
                                                    if not role_sent
                                                    else {"tool_calls": _tc}
                                                ),
                                                "finish_reason": None,
                                            }
                                        ],
                                    },
                                    ensure_ascii=False,
                                )
                                + "\n\n"
                            )
                            yield (
                                "data: "
                                + json.dumps(
                                    {
                                        "id": completion_id,
                                        "object": "chat.completion.chunk",
                                        "created": created,
                                        "model": "LLM:qwen",
                                        "choices": [
                                            {
                                                "index": 0,
                                                "delta": {},
                                                "finish_reason": "tool_calls",
                                            }
                                        ],
                                        "conversation_id": _qwen_cid,
                                    },
                                    ensure_ascii=False,
                                )
                                + "\n\n"
                            )
                            yield _SSE_DONE_FRAME
                            return
                        _resid = _qwen_tool_tp.flush_pending()
                        # strip any model-emitted envelope tags from the
                        # flush_pending residual too (symmetric with deepseek and
                        # with the delta path). Currently unreachable while qwen
                        # supports_tools=False (tp is None), so this is
                        # future-proofing for when tools are enabled.
                        _resid = _qwen_env.strip_envelope_tags(_resid)
                        if _resid:
                            yield (
                                "data: "
                                + json.dumps(
                                    {
                                        "id": completion_id,
                                        "object": "chat.completion.chunk",
                                        "created": created,
                                        "model": "LLM:qwen",
                                        "choices": [
                                            {
                                                "index": 0,
                                                "delta": (
                                                    {
                                                        "role": "assistant",
                                                        "content": _resid,
                                                    }
                                                    if not role_sent
                                                    else {"content": _resid}
                                                ),
                                                "finish_reason": None,
                                            }
                                        ],
                                    },
                                    ensure_ascii=False,
                                )
                                + "\n\n"
                            )
                            role_sent = True
                    # Cline envelope closing (close tag / empty envelope), unless
                    # suppressed by a tool_call turn or inactive.
                    _qwen_closing = _qwen_env.closing()
                    if _qwen_closing:
                        yield (
                            "data: "
                            + json.dumps(
                                {
                                    "id": completion_id,
                                    "object": "chat.completion.chunk",
                                    "created": created,
                                    "model": "LLM:qwen",
                                    "choices": [
                                        {
                                            "index": 0,
                                            "delta": (
                                                {
                                                    "role": "assistant",
                                                    "content": _qwen_closing,
                                                }
                                                if not role_sent
                                                else {"content": _qwen_closing}
                                            ),
                                            "finish_reason": None,
                                        }
                                    ],
                                },
                                ensure_ascii=False,
                            )
                            + "\n\n"
                        )
                        role_sent = True
                    payload = {
                        "id": completion_id,
                        "object": "chat.completion.chunk",
                        "created": created,
                        "model": "LLM:qwen",
                        "choices": [{"index": 0, "delta": {}, "finish_reason": "stop"}],
                        "conversation_id": _qwen_cid,
                    }
                    yield "data: " + json.dumps(payload, ensure_ascii=False) + "\n\n"
                    yield _SSE_DONE_FRAME

        return StreamingResponse(
            generate(),
            media_type="text/event-stream",
            headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"},
        )

    content = []
    effective_chat_id = chat_id
    async for event in events():
        if event.get("type") == "conversation":
            effective_chat_id = event.get("conversation_id", "")
        elif event.get("type") == "delta":
            content.append(event.get("content", ""))
        elif event.get("type") == "error":
            return JSONResponse(
                {
                    "error": {
                        "message": event.get("message"),
                        "type": "qwen_browser_error",
                    }
                },
                status_code=502,
            )
    # Non-stream: wrap the full answer in the Cline envelope when active.
    _qwen_ns_env = ClineEnvelope(_qwen_prepared.client_kind == "cline")
    return JSONResponse(
        {
            "id": completion_id,
            "object": "chat.completion",
            "created": created,
            "model": "LLM:qwen",
            "choices": [
                {
                    "index": 0,
                    "message": {
                        "role": "assistant",
                        "content": _qwen_ns_env.wrap("".join(content)),
                    },
                    "finish_reason": "stop",
                }
            ],
            "usage": {"prompt_tokens": 0, "completion_tokens": 0, "total_tokens": 0},
            "conversation_id": effective_chat_id,
            "qwen_chat_id": effective_chat_id,
        }
    )

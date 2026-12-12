from __future__ import annotations

from typing import (
    Any,
    Optional,
)
import asyncio
import json
import os
import re
import time
import urllib.parse

import ve.browser.doubao.db as _m_ve_browser_doubao_db
from ve.browser.doubao.db import (
    DOUBAO_BASE_URL,
    DOUBAO_BROWSER_ENGINE,
    DOUBAO_BROWSER_HEADLESS,
    DOUBAO_BROWSER_IDENTITY_WAIT_SECONDS,
    DOUBAO_BROWSER_POOL_SIZE,
    DOUBAO_DEFAULT_FP,
    DOUBAO_FETCH_HOOK_WAIT_SECONDS,
    DOUBAO_OPTIONAL_COOKIE_ENV,
    DOUBAO_REQUEST_TIMEOUT,
    DOUBAO_STREAM_FIRST_EVENT_TIMEOUT,
    DOUBAO_STREAM_IDLE_TIMEOUT,
    DOUBAO_WEB_AID,
    DOUBAO_WEB_LANGUAGE,
    DOUBAO_WEB_REGION,
    DOUBAO_WEB_TIMEZONE,
    JS_STREAM_DOUBAO,
    JS_STREAM_DOUBAO_LIVE,
    _doubao_cookie_digest,
    _doubao_forced_ttwid,
    _doubao_live_cookie_snapshot,
    _generate_trace_id,
    _load_doubao_cookie_header,
    _mask_doubao_session_id,
)
from ve.browser.common import _is_playwright_target_closed_error
from ve.core.config import (
    VE_DOUBAO_LOG_DEBUG,
    _doubao_log,
    _llm_log,
)


class DoubaoBrowserEngine:
    """Playwright Chromium 浏览器引擎，管理页面池并执行豆包 SSE 请求。"""

    def __init__(
        self,
        pool_size: int | None = None,
        base_url: str | None = None,
    ):
        self.pool_size = pool_size or DOUBAO_BROWSER_POOL_SIZE
        self.base_url = base_url or DOUBAO_BASE_URL
        self._browser = None
        self._playwright = None
        self._camoufox = None
        self._pages: asyncio.Queue[tuple[Any, Any]] = asyncio.Queue()
        self._started = False
        self._ready = asyncio.Event()
        # 跟踪每个 context 的 sessionid，用于检测 Cookie 变化
        self._context_sessionid: dict[int, str] = {}  # context id → sessionid
        self._injected_cookie_digests = {}
        self._stream_queues: dict[int, asyncio.Queue] = {}
        self._stream_binding_names: dict[int, str] = {}
        # Keep strong references to fire-and-forget page recovery tasks.
        # Tasks remove themselves when complete and surface unexpected errors.
        self._background_tasks: set[asyncio.Task] = set()

    # ── 生命周期 ──────────────────────────────────────────

    async def start(self):
        """Start the configured official Playwright browser engine."""
        if self._started:
            return
        try:
            await self._start_browser_backend()
        except Exception as exc:
            _doubao_log.error(
                "[Browser] backend startup failed: engine=%s error=%s",
                DOUBAO_BROWSER_ENGINE,
                exc,
            )
            if DOUBAO_BROWSER_ENGINE in {"chromium", "firefox"}:
                _doubao_log.error(
                    "[Browser] please install it with: python -m playwright install %s",
                    DOUBAO_BROWSER_ENGINE,
                )
            elif DOUBAO_BROWSER_ENGINE == "camoufox":
                _doubao_log.error(
                    "[Browser] please install it with: "
                    "pip install camoufox[geoip] && python -m camoufox fetch"
                )
            # 清理部分初始化的资源（如 __aenter__ 成功但 _init_pages 失败）
            try:
                await self.stop()
            except Exception:
                pass
        finally:
            self._ready.set()

    async def _start_browser_backend(self):
        engine = DOUBAO_BROWSER_ENGINE
        if engine == "camoufox":
            await self._start_camoufox()
            return
        if engine not in {"chromium", "firefox"}:
            raise ValueError(
                f"Unsupported DOUBAO_BROWSER_ENGINE={engine!r}; "
                "expected chromium, firefox, or camoufox"
            )
        await self._start_playwright(engine)

    async def _start_camoufox(self):
        """启动 Camoufox（反检测 Firefox）作为豆包后端。

        Camoufox 内部管理自己的 Playwright + Firefox 实例并完成指纹补丁，
        因此这里不需要单独持有 Playwright 对象。返回的 browser 是标准
        Playwright Browser，可直接复用 _init_pages 流程。
        """
        try:
            from camoufox.async_api import AsyncCamoufox
        except ImportError as exc:
            raise RuntimeError(
                "Camoufox is not installed; run: "
                "pip install camoufox[geoip] && python -m camoufox fetch"
            ) from exc

        humanize = os.getenv("DOUBAO_CAMOUFOX_HUMANIZE", "1").strip().lower() in {
            "1",
            "true",
            "yes",
            "on",
        }
        # 默认匹配当前宿主系统，避免 macOS 上伪装成 Windows 等明显矛盾
        os_fingerprint = tuple(
            v.strip()
            for v in os.getenv("DOUBAO_CAMOUFOX_OS", "macos").split(",")
            if v.strip()
        ) or ("macos",)

        _doubao_log.debug(
            "Starting browser engine (Camoufox, headless=%s, humanize=%s, os=%s)...",
            DOUBAO_BROWSER_HEADLESS,
            humanize,
            ",".join(os_fingerprint),
        )

        self._camoufox = AsyncCamoufox(
            headless=DOUBAO_BROWSER_HEADLESS,
            humanize=humanize,
            locale=["zh-CN"],
            os=os_fingerprint,
            geoip=False,
            block_images=False,
            block_webrtc=False,
            i_know_what_im_doing=True,
        )
        # AsyncCamoufox 的 __aenter__ 启动 Firefox 并返回 Playwright Browser
        self._browser = await self._camoufox.__aenter__()
        await self._init_pages("camoufox")
        self._started = True
        _doubao_log.debug(
            "Browser engine started: engine=camoufox pool_size=%d",
            self.pool_size,
        )

    async def _start_playwright(self, engine: str):
        from playwright.async_api import async_playwright

        _doubao_log.debug(
            "Starting browser engine (Playwright %s, headless=%s)...",
            engine,
            DOUBAO_BROWSER_HEADLESS,
        )
        self._playwright = await async_playwright().start()
        browser_type = getattr(self._playwright, engine)
        launch_options: dict[str, Any] = {"headless": DOUBAO_BROWSER_HEADLESS}
        if engine == "chromium":
            launch_options["args"] = [
                "--disable-dev-shm-usage",
                "--no-sandbox",
                "--disable-gpu",
                "--lang=zh-CN",
            ]
        self._browser = await browser_type.launch(**launch_options)
        await self._init_pages(engine)
        self._started = True
        _doubao_log.debug(
            "Browser engine started: engine=%s pool_size=%d",
            engine,
            self.pool_size,
        )

    async def _init_pages(self, engine: str):
        """创建页面池：每个 page 绑定独立的 BrowserContext（Cookie 隔离）。

        只创建空的 context+page，不导航。Cookie 注入和页面导航在
        fetch_chat 中按需执行，确保页面以登录态加载。
        """
        _doubao_log.debug(f"[Browser] 正在初始化 {self.pool_size} 个并发页面...")
        browser = self._browser
        if browser is None:
            raise RuntimeError("Doubao browser is not initialized")
        for i in range(self.pool_size):
            context = await self._browser.new_context(  # pyright: ignore[reportAttributeAccessIssue, reportOptionalMemberAccess, reportArgumentType]
                viewport={"width": 1920, "height": 1080},
                locale="zh-CN",
            )
            page = await context.new_page()
            stream_queue = asyncio.Queue(maxsize=256)
            binding_name = f"__voice_edge_doubao_stream_{i}_{id(page)}"

            async def _stream_callback(_source, value, queue=stream_queue):
                await queue.put(value)

            await page.expose_binding(binding_name, _stream_callback)
            self._stream_queues[id(page)] = stream_queue
            self._stream_binding_names[id(page)] = binding_name
            # 队列元素：(page, context) 元组，context 用于 Cookie 注入
            await self._pages.put((page, context))
            _doubao_log.debug(
                f"  [Browser] Page {i + 1}/{self.pool_size} ready (idle, no navigation yet)"
            )

    async def acquire_page(self, wait_seconds: float = 60.0) -> tuple[Any, Any]:
        """Acquire one typed (page, context) pair within a bounded wait."""
        return await asyncio.wait_for(
            self._pages.get(),
            timeout=wait_seconds,
        )

    async def release_page(self, page: Any, context: Any) -> None:
        """Return one typed (page, context) pair to the browser pool."""
        await self._pages.put((page, context))

    async def stop(self):
        """关闭浏览器引擎。"""
        self._started = False

        # Page recovery may still be navigating or returning a page to the
        # pool. Cancel and reap those tasks before closing browser contexts.
        background_tasks = list(self._background_tasks)
        for task in background_tasks:
            task.cancel()
        if background_tasks:
            await asyncio.gather(*background_tasks, return_exceptions=True)
        self._background_tasks.clear()
        # 关闭所有 context 和 page
        while not self._pages.empty():
            try:
                page, context = self._pages.get_nowait()
                await context.close()
            except Exception:
                pass
        # Camoufox 自管理 browser + playwright：通过 __aexit__ 一次性释放，
        # 不能先手动 close browser，否则 __aexit__ 内部清理会异常
        if self._camoufox is not None:
            try:
                await self._camoufox.__aexit__(None, None, None)
            except Exception:
                pass
            self._camoufox = None
            self._browser = None
        else:
            if self._browser:
                try:
                    await self._browser.close()
                except Exception:
                    pass
                self._browser = None
            if self._playwright:
                try:
                    await self._playwright.stop()
                except Exception:
                    pass
                self._playwright = None

    # ── Cookie 注入 ──────────────────────────────────────

    async def inject_session(self, context, sessionid: str):
        """Inject structured Firefox cookies, with environment fallback."""
        live_cookies = _doubao_live_cookie_snapshot()
        if live_cookies:
            await context.add_cookies(live_cookies)
            self._injected_cookie_digests[id(context)] = {
                str(item.get("name") or ""): _doubao_cookie_digest(
                    item.get("value", "")
                )
                for item in live_cookies
                if item.get("name") and item.get("value") != ""
            }
            _doubao_log.debug(
                "[Debug] injected structured Firefox cookies count=%d names=%s",
                len(live_cookies),
                sorted({str(item.get("name") or "") for item in live_cookies}),
            )
            return

        header_values = _load_doubao_cookie_header()
        values = dict(header_values)
        source = "DOUBAO_COOKIE_HEADER" if header_values else "legacy-environment"

        # Backward compatibility: individual optional variables fill only names
        # not already supplied by the complete Cookie header.
        for cookie_name, env_name in DOUBAO_OPTIONAL_COOKIE_ENV.items():
            value = os.getenv(env_name, "").strip()
            if value:
                values.setdefault(cookie_name, value)

        effective_sessionid = values.get("sessionid") or sessionid
        if not effective_sessionid:
            raise RuntimeError(
                "Doubao sessionid is missing: provide DOUBAO_COOKIE_HEADER "
                "or DOUBAO_SESSION_ID"
            )
        values.setdefault("sessionid", effective_sessionid)
        values.setdefault(
            "sessionid_ss",
            os.getenv("DOUBAO_SESSION_ID_SS", "").strip() or effective_sessionid,
        )
        values.setdefault(
            "sid_tt", os.getenv("DOUBAO_SID_TT", "").strip() or effective_sessionid
        )

        cookies = [
            {
                "name": name,
                "value": value,
                "domain": ".doubao.com",
                "path": "/",
                "secure": True,
            }
            for name, value in values.items()
            if name and value != ""
        ]
        await context.add_cookies(cookies)
        self._injected_cookie_digests[id(context)] = {
            name: _doubao_cookie_digest(value)
            for name, value in values.items()
            if value != ""
        }
        _doubao_log.debug(
            "[Debug] injected Doubao cookie names=%s source=%s count=%d",
            sorted(values),
            source,
            len(cookies),
        )

    async def _force_override_ttwid(self, context) -> None:
        """把 Firefox 插件快照中的 ttwid 强制覆盖回 Camoufox 上下文。

        页面导航后服务端可能通过 Set-Cookie 写入新的 ttwid，与 Firefox
        登录态不一致从而触发豆包风控。在导航完成后调用本方法，用 Firefox
        的 ttwid 覆盖 Camoufox 中的同名 Cookie（同 name+domain+path 的
        Cookie 会被 Playwright add_cookies 原子替换）。
        """
        ttwid = _doubao_forced_ttwid()
        if not ttwid:
            return
        await context.add_cookies(
            [
                {
                    "name": "ttwid",
                    "value": ttwid,
                    "domain": ".doubao.com",
                    "path": "/",
                    "secure": True,
                }
            ]
        )
        _doubao_log.debug(
            "[Debug] force-overrode ttwid in Camoufox context=%s digest=%s",
            id(context),
            _doubao_cookie_digest(ttwid),
        )

    # ── SSE 流式请求 ─────────────────────────────────────

    async def _set_doubao_spa_path(
        self,
        page,
        conversation_id: str,
    ) -> str:
        """Update the Doubao SPA URL without loading a new document.

        This is used only when the current page is already an initialized
        /chat document for the same account.  A fresh/restored context still
        performs a real navigation so its application state can be loaded.
        """
        conversation_id = str(conversation_id or "").strip()
        target_path = (
            f"/chat/{urllib.parse.quote(conversation_id, safe='')}"
            if conversation_id
            else "/chat"
        )
        actual_path = str(
            await page.evaluate(
                """(targetPath) => {
                    const target = new URL(targetPath, window.location.origin);
                    if (window.location.pathname !== target.pathname) {
                        window.history.replaceState(
                            window.history.state,
                            '',
                            target.pathname + target.search + target.hash
                        );
                    }
                    return window.location.pathname;
                }""",
                target_path,
            )
            or ""
        ).rstrip("/")
        expected_path = target_path.rstrip("/")
        if actual_path != expected_path:
            raise RuntimeError(
                "Doubao SPA route did not reach the expected path: "
                f"expected={expected_path!r} actual={actual_path!r}"
            )
        _doubao_log.debug(
            "[Debug] Doubao SPA route updated without navigation path=%s",
            actual_path,
        )
        return actual_path

    async def _prepare_chat_page(
        self,
        page,
        context,
        sessionid: str,
        conversation_id: str = "",
    ) -> None:
        ctx_id = id(context)
        conversation_id = str(conversation_id or "").strip()
        chat_root_url = f"{self.base_url.rstrip('/')}/chat/"
        target_url = chat_root_url
        if conversation_id:
            target_url = (
                f"{chat_root_url}{urllib.parse.quote(conversation_id, safe='')}"
            )
        target_path = urllib.parse.urlparse(target_url).path.rstrip("/")
        current_path = urllib.parse.urlparse(str(page.url or "")).path.rstrip("/")
        previous = self._context_sessionid.get(ctx_id, "")

        if previous == sessionid and current_path == target_path:
            _doubao_log.debug(
                "[Debug] reusing prepared page context=%s path=%s",
                ctx_id,
                current_path or "/",
            )
            return

        # Same account + an already initialized Doubao chat document: only
        # update the SPA route.  This preserves the fetch wrapper, page runtime,
        # browser identity, dynamic cookies, and loaded application state.
        if (
            previous == sessionid
            and conversation_id
            and (current_path == "/chat" or current_path.startswith("/chat/"))
        ):
            await self._set_doubao_spa_path(page, conversation_id)
            return

        _doubao_log.debug(
            "[Debug] preparing browser page context=%s cookie=%s "
            "target_path=%s direct_conversation=%s",
            ctx_id,
            _mask_doubao_session_id(sessionid),
            target_path or "/",
            bool(conversation_id),
        )

        if previous != sessionid:
            await self.inject_session(context, sessionid)
            self._context_sessionid[ctx_id] = sessionid

        # A fresh context or a page outside the initialized /chat SPA needs a
        # real document load.  Auth-sync restoration therefore still opens the
        # captured /chat/<conversation_id> directly.
        response = await page.goto(
            target_url,
            wait_until="domcontentloaded",
            timeout=30000,
        )
        identity = await self._wait_for_browser_identity(page, context)
        await self._force_override_ttwid(context)
        if VE_DOUBAO_LOG_DEBUG:
            _doubao_log.debug(
                "[Debug] browser identity ready=%s wait_ms=%d fp=%s "
                "device_keys=%s missing=%s",
                identity["ready"],
                identity["wait_ms"],
                self._mask_browser_identity(identity["fp"]),
                sorted(identity["device_context"]),
                identity["missing"],
            )
            cookies = await context.cookies(self.base_url)
            cookie_names = {cookie.get("name", "") for cookie in cookies}
            important = (
                "sessionid",
                "sessionid_ss",
                "sid_tt",
                "sid_guard",
                "session_tlb_tag",
                "uid_tt",
                "uid_tt_ss",
                "x-tt-multi-sids",
                "sid_ucp_v1",
                "ssid_ucp_v1",
                "passport_auth_status",
                "passport_auth_status_ss",
                "passport_csrf_token",
                "passport_csrf_token_default",
                "passport_mfa_token",
                "flow_multi_user_sec_info",
                "is_staff_user",
                "has_biz_token",
            )
            _doubao_log.debug(
                "[Debug] page prepared url=%s status=%s cookie_names=%s title=%r",
                page.url,
                response.status if response else None,
                sorted(cookie_names),
                await page.title(),
            )
            _doubao_log.debug(
                "[Debug] Doubao auth cookie presence=%s",
                {name: name in cookie_names for name in important},
            )
            injected_digests = self._injected_cookie_digests.get(ctx_id, {})
            current_values = {
                cookie.get("name", ""): str(cookie.get("value") or "")
                for cookie in cookies
            }
            tracked = (
                "sessionid",
                "sid_guard",
                "session_tlb_tag",
                "s_v_web_id",
                "uid_tt",
                "uid_tt_ss",
                "ttwid",
            )
            _doubao_log.debug(
                "[Debug] injected cookie state=%s",
                {
                    name: (
                        "not_injected"
                        if name not in injected_digests
                        else "missing_after_navigation"
                        if name not in current_values
                        else "preserved"
                        if _doubao_cookie_digest(current_values[name])
                        == injected_digests[name]
                        else "replaced"
                    )
                    for name in tracked
                },
            )

    async def _ensure_conversation_page(
        self,
        page,
        conversation_id: str,
    ) -> None:
        """Ensure requests use /chat/<id> without reloading an initialized SPA."""
        conversation_id = str(conversation_id or "").strip()
        if not conversation_id:
            return
        expected_path = f"/chat/{conversation_id}".rstrip("/")
        try:
            current_path = str(
                await page.evaluate("() => window.location.pathname") or ""
            ).rstrip("/")
        except Exception:
            current_path = urllib.parse.urlparse(str(page.url or "")).path.rstrip("/")
        if current_path == expected_path:
            _doubao_log.debug(
                "[Debug] conversation SPA route already active conv=%s path=%s",
                conversation_id[:16],
                current_path,
            )
            return
        if current_path == "/chat" or current_path.startswith("/chat/"):
            await self._set_doubao_spa_path(page, conversation_id)
            return
        # This helper is retained as a defensive recovery path.  Normal live
        # turns reach it only from an initialized /chat document.
        target_url = (
            f"{self.base_url}/chat/{urllib.parse.quote(conversation_id, safe='')}"
        )
        response = await page.goto(
            target_url,
            wait_until="domcontentloaded",
            timeout=30000,
        )
        actual_path = str(
            await page.evaluate("() => window.location.pathname") or ""
        ).rstrip("/")
        if actual_path != expected_path:
            raise RuntimeError(
                "Doubao conversation recovery did not reach expected path: "
                f"expected={expected_path!r} actual={actual_path!r} "
                f"status={response.status if response else None}"
            )

    @staticmethod
    def _mask_browser_identity(value: str) -> str:
        value = str(value or "")
        if len(value) <= 16:
            return "***" if value else ""
        return f"{value[:10]}...{value[-6:]}"

    async def _wait_for_browser_identity(self, page, context) -> dict:
        """Wait for page-generated fingerprint and device identity after DOM load."""
        started = time.monotonic()
        deadline = started + DOUBAO_BROWSER_IDENTITY_WAIT_SECONDS
        fp = ""
        device_context = {}
        required = ("device_id", "tea_uuid", "web_id", "web_tab_id")
        while True:
            fp = await self._browser_fingerprint(page, context)
            device_context = await self._browser_device_context(page)
            missing = [key for key in required if not device_context.get(key)]
            if fp and not missing:
                return {
                    "ready": True,
                    "fp": fp,
                    "device_context": device_context,
                    "missing": [],
                    "wait_ms": int((time.monotonic() - started) * 1000),
                }
            if time.monotonic() >= deadline:
                return {
                    "ready": False,
                    "fp": fp,
                    "device_context": device_context,
                    "missing": missing,
                    "wait_ms": int((time.monotonic() - started) * 1000),
                }
            await asyncio.sleep(0.25)

    async def _browser_fingerprint(self, page, context) -> str:
        """Return the fingerprint generated by the currently loaded Doubao page."""
        cookies = await context.cookies(self.base_url)
        for cookie in cookies:
            if cookie.get("name") == "s_v_web_id":
                value = str(cookie.get("value") or "").strip()
                if value:
                    return value
        try:
            value = await page.evaluate(
                "() => (document.cookie.match(/(?:^|;\\s*)s_v_web_id=([^;]+)/)||[])[1]||''"
            )
            return str(value or "").strip()
        except Exception:
            return ""

    async def _prepare_browser_request(
        self, page, context, request_body: str
    ) -> tuple[str, str]:
        """Synchronize payload.ext.fp with the active browser identity."""
        try:
            payload = json.loads(request_body)
        except json.JSONDecodeError as exc:
            raise RuntimeError(f"Invalid Doubao request JSON: {exc}") from exc
        if not isinstance(payload, dict):
            raise RuntimeError("Doubao request payload must be a JSON object")

        cookie_fp = await self._browser_fingerprint(page, context)
        configured_fp = str(DOUBAO_DEFAULT_FP or "").strip()
        payload_ext = payload.setdefault("ext", {})
        if not isinstance(payload_ext, dict):
            raise RuntimeError("Doubao payload.ext must be an object")
        previous_fp = str(payload_ext.get("fp") or "").strip()

        # The page-generated s_v_web_id is authoritative because the same
        # browser context signs this request. A configured value is only a
        # fallback for pages that have not yielded the cookie.
        effective_fp = cookie_fp or configured_fp
        if not effective_fp:
            raise RuntimeError(
                "Doubao browser identity unavailable: s_v_web_id cookie was not generated "
                "and DOUBAO_FP is empty"
            )
        payload_ext["fp"] = effective_fp

        if VE_DOUBAO_LOG_DEBUG:
            _doubao_log.debug(
                "[Debug] Doubao identity cookie_fp=%s payload_fp=%s configured_fp=%s matched=%s source=%s",
                self._mask_browser_identity(cookie_fp),
                self._mask_browser_identity(effective_fp),
                self._mask_browser_identity(configured_fp),
                bool(cookie_fp and cookie_fp == effective_fp),
                "s_v_web_id" if cookie_fp else "DOUBAO_FP",
            )
            if cookie_fp and previous_fp and previous_fp != cookie_fp:
                _doubao_log.debug(
                    "[Debug] replaced mismatched Doubao payload fp old=%s new=%s",
                    self._mask_browser_identity(previous_fp),
                    self._mask_browser_identity(cookie_fp),
                )

        compact_body = json.dumps(
            payload,
            ensure_ascii=False,
            separators=(",", ":"),
        )
        return compact_body, effective_fp

    async def _wait_for_fetch_interceptor(self, page) -> tuple[bool, str]:
        """Wait briefly for the page-level fetch interceptor used by Doubao."""
        deadline = time.monotonic() + DOUBAO_FETCH_HOOK_WAIT_SECONDS
        last_preview = ""
        while True:
            try:
                last_preview = str(
                    await page.evaluate(
                        "() => window.fetch.toString().substring(0,160)"
                    )
                )
            except Exception as exc:
                last_preview = f"unavailable:{type(exc).__name__}"
            if last_preview and "native code" not in last_preview:
                return True, last_preview
            if time.monotonic() >= deadline:
                return False, last_preview
            await asyncio.sleep(0.25)

    async def _browser_device_context(self, page) -> dict:
        """Recover the current Doubao web-client identity from loaded resources/storage."""
        script = """() => {
          const wanted = new Set([
            'aid','real_aid','device_id','tea_uuid','web_id','web_tab_id',
            'device_platform','doubao_device_platform','web_platform',
            'doubao_pc_version','pc_version','version_code','pkg_type',
            'region','sys_region','language','tz_name','samantha_web',
            'use-olympus-account'
          ]);
          const out = {};
          const consume = (raw) => {
            try {
              const u = new URL(raw, location.href);
              for (const [k, v] of u.searchParams.entries()) {
                if (wanted.has(k) && v && !(k in out)) out[k] = v;
              }
            } catch (_) {}
          };
          consume(location.href);
          for (const entry of performance.getEntriesByType('resource')) consume(entry.name);
          for (let i = 0; i < localStorage.length; i++) {
            const key = localStorage.key(i);
            let value = '';
            try { value = localStorage.getItem(key) || ''; } catch (_) {}
            if (wanted.has(key) && value && !(key in out)) out[key] = value;
            if (value && value.length < 4096) consume(value);
          }
          for (let i = 0; i < sessionStorage.length; i++) {
            const key = sessionStorage.key(i);
            let value = '';
            try { value = sessionStorage.getItem(key) || ''; } catch (_) {}
            if (wanted.has(key) && value && !(key in out)) out[key] = value;
            if (value && value.length < 4096) consume(value);
          }
          return out;
        }"""
        try:
            value = await page.evaluate(script)
        except Exception as exc:
            _doubao_log.warning("Failed reading Doubao browser device context: %s", exc)
            value = {}
        context = dict(value) if isinstance(value, dict) else {}
        # Stable public web-client fields are safe fallbacks. Device-bound values
        # must come from this exact browser page and are never fabricated.
        defaults = {
            "aid": DOUBAO_WEB_AID,
            "real_aid": DOUBAO_WEB_AID,
            "device_platform": "web",
            "doubao_device_platform": "web",
            "web_platform": "browser",
            "region": DOUBAO_WEB_REGION,
            "sys_region": DOUBAO_WEB_REGION,
            "language": DOUBAO_WEB_LANGUAGE,
            "tz_name": DOUBAO_WEB_TIMEZONE,
            "samantha_web": "1",
            "use-olympus-account": "1",
            "pkg_type": "release_version",
        }
        for key, value in defaults.items():
            if value and not context.get(key):
                context[key] = value
        return {str(k): str(v) for k, v in context.items() if str(v)}

    async def _build_completion_endpoint(
        self, page, browser_fp: str
    ) -> tuple[str, dict]:
        params = await self._browser_device_context(page)
        required = ("device_id", "tea_uuid", "web_id", "web_tab_id")
        if not browser_fp or any(not params.get(key) for key in required):
            identity = await self._wait_for_browser_identity(page, page.context)
            browser_fp = identity["fp"] or browser_fp
            params = identity["device_context"] or params
        params["fp"] = browser_fp
        missing = [
            key
            for key in ("fp", "device_id", "tea_uuid", "web_id", "web_tab_id")
            if not params.get(key)
        ]
        if missing:
            raise RuntimeError(
                "Doubao browser device context incomplete after page load; missing="
                + ",".join(missing)
                + ". The frontend did not expose a usable signed web identity."
            )
        endpoint = f"{self.base_url}/chat/completion?" + urllib.parse.urlencode(params)
        return endpoint, params

    @staticmethod
    def _completion_request_shape(
        url: str,
        headers: Optional[dict] = None,
    ) -> Optional[dict]:
        """Return non-sensitive request-shape diagnostics; never include values."""
        try:
            parsed = urllib.parse.urlsplit(str(url or ""))
        except Exception:
            return None
        if not parsed.path.rstrip("/").endswith("/chat/completion"):
            return None
        query = urllib.parse.parse_qs(parsed.query, keep_blank_values=True)
        keys = sorted(query)
        header_map = {str(k).lower(): str(v) for k, v in (headers or {}).items()}
        device_id = (query.get("device_id") or [""])[0]
        tea_uuid = (query.get("tea_uuid") or [""])[0]
        web_id = (query.get("web_id") or [""])[0]
        trace_value = header_map.get("x-flow-trace", "")
        referer = header_map.get("referer", "")
        try:
            referer_path = urllib.parse.urlsplit(referer).path
        except Exception:
            referer_path = ""
        return {
            "host": parsed.hostname or "",
            "path": parsed.path,
            "query_keys": keys,
            "has_a_bogus": "a_bogus" in query,
            "has_ms_token": any(k.lower() == "mstoken" for k in query),
            "device_context": all(
                key in query
                for key in ("device_id", "tea_uuid", "web_id", "web_tab_id")
            ),
            "tea_uuid_eq_web_id": bool(tea_uuid and tea_uuid == web_id),
            "device_id_eq_tea_uuid": bool(device_id and device_id == tea_uuid),
            "agw_js_conv": header_map.get("agw-js-conv", ""),
            "trace_format_web": bool(
                re.fullmatch(r"04-[0-9a-fA-F]{32}-[0-9a-fA-F]{16}-01", trace_value)
            ),
            "referer_local_chat": bool(
                re.fullmatch(r"/chat/local_[^/]+/?", referer_path)
            ),
            "referer_path_kind": (
                "local_chat"
                if re.fullmatch(r"/chat/local_[^/]+/?", referer_path)
                else "conversation_chat"
                if re.fullmatch(r"/chat/[^/]+/?", referer_path)
                else "chat_root"
                if referer_path.rstrip("/") == "/chat"
                else "other"
            ),
        }

    def _log_completion_request_shape(
        self, trace_id: str, shape: Optional[dict]
    ) -> None:
        if shape is None:
            _llm_log.debug(
                "[Debug] no final /chat/completion network request was observed trace=%s",
                trace_id[:12],
            )
            return

        _llm_log.debug(
            "[Debug] actual completion request trace=%s host=%s path=%s "
            "query_keys=%s a_bogus=%s query_msToken=%s device_context=%s "
            "tea_uuid_eq_web_id=%s device_id_eq_tea_uuid=%s agw_js_conv=%r "
            "trace_format_web=%s referer_path_kind=%s",
            trace_id[:12],
            shape.get("host"),
            shape.get("path"),
            shape.get("query_keys"),
            shape.get("has_a_bogus"),
            shape.get("has_ms_token"),
            shape.get("device_context"),
            shape.get("tea_uuid_eq_web_id"),
            shape.get("device_id_eq_tea_uuid"),
            shape.get("agw_js_conv"),
            shape.get("trace_format_web"),
            shape.get("referer_path_kind"),
        )

    async def fetch_chat_stream(
        self, sessionid: str, request_body: str, conversation_id: str = ""
    ):
        """Yield upstream SSE data using the verified buffered path by default."""
        await asyncio.wait_for(self._ready.wait(), timeout=300)
        if not self._started:
            yield {"type": "error", "status": 0, "data": "Browser engine not started"}
            return
        try:
            page, context = await asyncio.wait_for(self._pages.get(), timeout=60)
        except asyncio.TimeoutError:
            yield {"type": "error", "status": 429, "data": "Browser page queue full"}
            return

        refresh = False
        completed = False
        task = None
        request_handler = None
        observed_shape = None
        stream_queue = self._stream_queues[id(page)]
        while not stream_queue.empty():
            try:
                stream_queue.get_nowait()
            except asyncio.QueueEmpty:
                break

        try:
            await self._prepare_chat_page(
                page,
                context,
                sessionid,
                conversation_id=conversation_id,
            )
            if conversation_id:
                expected_path = f"/chat/{conversation_id}".rstrip("/")
                actual_path = str(
                    await page.evaluate("() => window.location.pathname") or ""
                ).rstrip("/")
                if actual_path != expected_path:
                    # The Doubao SPA may still be settling its client-side
                    # route. Give it one short grace period and re-read once
                    # before deciding, so a transient routing race is not
                    # mistaken for a deleted conversation.
                    await asyncio.sleep(0.5)
                    actual_path = str(
                        await page.evaluate("() => window.location.pathname") or ""
                    ).rstrip("/")
                if actual_path != expected_path:
                    # A deleted/invalid conversation is bounced to the bare
                    # /chat root. That specific redirect is the stale signal
                    # and the HTTP layer may start a fresh conversation.
                    # Landing on a *different* specific conversation is a real
                    # navigation bug and must fail closed.
                    if actual_path in {"/chat", "", "/"}:
                        raise DoubaoStaleConversationError(
                            conversation_id, actual_path, expected_path
                        )
                    raise RuntimeError(
                        "Doubao page/payload conversation mismatch: "
                        f"path={actual_path!r} expected={expected_path!r}"
                    )
            hook_ready, hook_preview = await self._wait_for_fetch_interceptor(page)

            if VE_DOUBAO_LOG_DEBUG:
                _doubao_log.debug(
                    "[Debug] fetch interceptor ready=%s preview=%r mode=%s",
                    hook_ready,
                    hook_preview[:120],
                    "live"
                    if _m_ve_browser_doubao_db.DOUBAO_LIVE_STREAM_ENABLED
                    else "buffered-upstream",
                )

                if not hook_ready:
                    _doubao_log.debug(
                        "[Debug] window.fetch still appears native after %.1fs; "
                        "continuing with final network-request inspection",
                        DOUBAO_FETCH_HOOK_WAIT_SECONDS,
                    )

            request_body, browser_fp = await self._prepare_browser_request(
                page, context, request_body
            )
            # 发起 fetch 前的最后防线：无论本次是首次导航还是复用页面，
            # 都用 Firefox 的 ttwid 强制覆盖一次，防止页面后台请求或
            # _prepare_chat_page 之后的 Set-Cookie 让 ttwid 漂移。
            await self._force_override_ttwid(context)
            trace_id = _generate_trace_id()
            endpoint, request_context = await self._build_completion_endpoint(
                page, browser_fp
            )
            _doubao_log.debug(
                "[Debug] browser device context keys=%s",
                sorted(request_context),
            )

            def _observe_request(request):
                nonlocal observed_shape
                shape = self._completion_request_shape(request.url, request.headers)
                if shape is not None:
                    observed_shape = shape

            request_handler = _observe_request
            page.on("request", request_handler)

            _doubao_log.debug(
                "[Debug] starting Doubao fetch trace=%s conv=%s body_bytes=%d "
                "endpoint_path=/chat/completion mode=%s",
                trace_id[:12],
                str(conversation_id or "")[:16] or "new",
                len(request_body.encode("utf-8")),
                "live"
                if _m_ve_browser_doubao_db.DOUBAO_LIVE_STREAM_ENABLED
                else "buffered-upstream",
            )

            if not _m_ve_browser_doubao_db.DOUBAO_LIVE_STREAM_ENABLED:
                # Match doubao2API upstream exactly: let Chromium read the full
                # EventSource body inside page.evaluate, then parse it in Python.
                result = await asyncio.wait_for(
                    page.evaluate(
                        JS_STREAM_DOUBAO,
                        {
                            "url": endpoint,
                            "body": request_body,
                            "trace_id": trace_id,
                        },
                    ),
                    timeout=DOUBAO_REQUEST_TIMEOUT,
                )
                await asyncio.sleep(0)
                self._log_completion_request_shape(trace_id, observed_shape)
                if not isinstance(result, dict):
                    result = {"status": 0, "body": str(result)}
                status = int(result.get("status", 0) or 0)
                body = str(result.get("body", "") or "")
                response_meta = result.get("response_meta", {})
                response_meta = response_meta if isinstance(response_meta, dict) else {}

                _doubao_log.debug(
                    "[Debug] buffered Doubao fetch finished trace=%s status=%s bytes=%d "
                    "response_x_ms_token_present=%s response_agw_login=%r "
                    "response_content_type=%r page_path_kind=%s",
                    trace_id[:12],
                    status,
                    len(body.encode("utf-8")),
                    bool(response_meta.get("x_ms_token")),
                    str(response_meta.get("agw_login", ""))[:16],
                    str(response_meta.get("content_type", ""))[:80],
                    (
                        "local_chat"
                        if re.fullmatch(
                            r"/chat/local_[^/]+/?", str(result.get("page_path", ""))
                        )
                        else "conversation_chat"
                        if re.fullmatch(
                            r"/chat/[^/]+/?", str(result.get("page_path", ""))
                        )
                        else "chat_root"
                        if str(result.get("page_path", "")).rstrip("/") == "/chat"
                        else "other"
                    ),
                )

                yield {"type": "meta", "status": status}
                if status != 200:
                    yield {"type": "error", "status": status, "data": body[:2000]}
                else:
                    if body:
                        yield {"type": "chunk", "data": body}
                    yield {"type": "done"}
                completed = True
                return

            task = asyncio.create_task(
                page.evaluate(
                    JS_STREAM_DOUBAO_LIVE,
                    {
                        "url": endpoint,
                        "body": request_body,
                        "trace_id": trace_id,
                        "emit_name": self._stream_binding_names[id(page)],
                    },
                )
            )
            event_count = 0
            chunk_bytes = 0
            shape_logged = False
            while True:
                timeout = (
                    DOUBAO_STREAM_FIRST_EVENT_TIMEOUT
                    if event_count == 0
                    else DOUBAO_STREAM_IDLE_TIMEOUT
                )
                try:
                    item = await asyncio.wait_for(stream_queue.get(), timeout=timeout)
                except asyncio.TimeoutError as exc:
                    eval_state = "done" if task.done() else "pending"
                    raise TimeoutError(
                        f"Doubao stream timeout after {timeout:.0f}s: "
                        f"first_event={event_count == 0} evaluate={eval_state} "
                        f"trace={trace_id[:12]} page={page.url}"
                    ) from exc
                event_count += 1
                kind = item.get("type")
                if observed_shape is not None and not shape_logged:
                    self._log_completion_request_shape(trace_id, observed_shape)
                    shape_logged = True
                if kind == "chunk":
                    chunk_bytes += len(str(item.get("data", "")).encode("utf-8"))

                _doubao_log.debug(
                    "[Debug] browser event trace=%s n=%d type=%s status=%s "
                    "chunk_bytes=%d total_bytes=%d",
                    trace_id[:12],
                    event_count,
                    kind,
                    item.get("status"),
                    len(str(item.get("data", "")).encode("utf-8"))
                    if kind == "chunk"
                    else 0,
                    chunk_bytes,
                )

                yield item
                if kind in {"done", "error"}:
                    break
            if not shape_logged:
                self._log_completion_request_shape(trace_id, observed_shape)
            await asyncio.wait_for(task, timeout=5)
            completed = True

            _doubao_log.debug(
                "[Debug] Doubao live fetch finished trace=%s events=%d bytes=%d",
                trace_id[:12],
                event_count,
                chunk_bytes,
            )
        except Exception as exc:
            refresh = True
            if task is not None and not task.done():
                task.cancel()
            if isinstance(exc, DoubaoStaleConversationError):
                # A stale conversation is an expected, recoverable control-flow
                # signal, not a fault. Log a single clean line WITHOUT a stack
                # trace; a traceback here is misleading noise.
                _doubao_log.debug(
                    "[Debug] Doubao conversation is stale; triggering recovery: %s",
                    exc,
                )
                # Preserve the typed stale signal end-to-end. Flattening it
                # into a generic error dict here (which raw_chunks then
                # re-raises as a status=0 DoubaoHTTPError) erased the type, so
                # chat_stream never tagged stale_conversation and the HTTP
                # recovery gate could not start a fresh conversation. Re-raise
                # so the typed exception reaches chat_stream's handler; the
                # finally block below still refreshes this stale page.
                raise
            _doubao_log.debug(
                "[Debug] Doubao browser stream failed: %s",
                exc,
                exc_info=True,
            )
            yield {"type": "error", "status": 0, "data": str(exc)}
        finally:
            if not completed:
                refresh = True
            if task is not None:
                try:
                    if not task.done():
                        task.cancel()
                        try:
                            await asyncio.wait_for(
                                asyncio.gather(task, return_exceptions=True),
                                timeout=2.0,
                            )
                        except BaseException:

                            def _drain_doubao_task(
                                done_task: asyncio.Task[Any],
                            ) -> None:
                                if done_task.cancelled():
                                    return
                                try:
                                    done_exc = done_task.exception()
                                except BaseException:
                                    return
                                if done_exc is not None:
                                    if _is_playwright_target_closed_error(done_exc):
                                        _doubao_log.debug(
                                            "Doubao evaluate task ended on closed target: %s",
                                            done_exc,
                                        )
                                    else:
                                        _doubao_log.debug(
                                            "Doubao evaluate task ended with error: %s",
                                            done_exc,
                                        )

                            task.add_done_callback(_drain_doubao_task)
                    elif not task.cancelled():
                        task_exc = task.exception()
                        if task_exc is not None:
                            if _is_playwright_target_closed_error(task_exc):
                                _doubao_log.debug(
                                    "Doubao evaluate task ended on closed target: %s",
                                    task_exc,
                                )
                            else:
                                _doubao_log.debug(
                                    "Doubao evaluate task ended with error: %s",
                                    task_exc,
                                )
                except BaseException:
                    pass
            if request_handler is not None:
                try:
                    page.remove_listener("request", request_handler)
                except Exception:
                    pass
            if refresh:
                self._create_background_task(
                    self._refresh_page_and_return(page, context)
                )
            else:
                await self._pages.put((page, context))

    async def fetch_chat(
        self,
        sessionid: str,
        request_body: str,
        conversation_id: str = "",
    ):
        """执行豆包 SSE 流式请求，异步生成器返回完整 SSE body。

        流程：
        1. 从页面池获取 (page, context)
        2. 检查是否需要重新导航（Cookie 变化或首次请求）
        3. 先注入 Cookie → 再导航页面（确保以登录态加载）
        4. 执行 JS_STREAM_DOUBAO 在浏览器内 fetch
        5. 返回 {status, body} 字典

        Args:
            sessionid: 豆包账号的 sessionid
            request_body: JSON 字符串形式的请求体
            conversation_id: 会话 ID（用于日志）
        """
        await asyncio.wait_for(self._ready.wait(), timeout=300)
        if not self._started:
            yield {
                "status": 0,
                "body": "Browser engine not started. Run: python -m playwright install chromium",
            }
            return

        try:
            page, context = await asyncio.wait_for(self._pages.get(), timeout=60)
        except asyncio.TimeoutError:
            yield {"status": 429, "body": "Too Many Requests (Queue full)"}
            return

        needs_refresh = False
        trace_id = _generate_trace_id()

        try:
            ctx_id = id(context)
            prev_sessionid = self._context_sessionid.get(ctx_id, "")

            # 判断是否需要（重新）导航页面
            # 1. 首次请求（prev_sessionid 为空）
            # 2. Cookie 变化（不同账号）
            need_navigate = prev_sessionid != sessionid

            if need_navigate:
                # 先注入 Cookie，再导航页面
                # 这样页面加载时字节 JS 拦截器在登录态下正确初始化
                await self.inject_session(context, sessionid)
                self._context_sessionid[ctx_id] = sessionid

                _doubao_log.debug(
                    f"[Browser] {'首次' if not prev_sessionid else 'Cookie 变化，'}导航页面 (sessionid={sessionid[:8]}...)"
                )
                try:
                    await page.goto(
                        self.base_url, wait_until="networkidle", timeout=30000
                    )
                    # 额外等待，确保字节 JS 拦截器完全加载
                    await asyncio.sleep(2)
                except Exception:
                    _doubao_log.warning(
                        "[Browser] networkidle 超时，尝试 domcontentloaded"
                    )
                    try:
                        await page.goto(
                            self.base_url, wait_until="domcontentloaded", timeout=15000
                        )
                        await asyncio.sleep(1.5)
                    except Exception:
                        _doubao_log.warning("[Browser] 页面导航超时")

                # 导航完成后强制用 Firefox 的 ttwid 覆盖回 Camoufox，
                # 防止服务端 Set-Cookie 写入的新 ttwid 与登录态不一致。
                await self._force_override_ttwid(context)

                # 验证 fetch 是否被劫持
                try:
                    fetch_str = await page.evaluate(
                        "() => window.fetch.toString().substring(0, 80)"
                    )
                    is_hooked = "native code" not in fetch_str
                    _doubao_log.debug(
                        f"[Browser] fetch hooked={is_hooked}, fetch={fetch_str[:60]}"
                    )
                except Exception:
                    pass
            else:
                # 同一账号，Cookie 已存在，无需重新导航
                _doubao_log.debug(
                    f"[Browser] 复用已有页面 (sessionid={sessionid[:8]}...)"
                )

            request_body, browser_fp = await self._prepare_browser_request(
                page, context, request_body
            )

            # 抖动延迟

            # 发起 fetch 前的最后防线：无论本次是首次导航还是复用页面，
            # 都用 Firefox 的 ttwid 强制覆盖一次，防止页面后台请求或
            # _prepare_chat_page 之后的 Set-Cookie 让 ttwid 漂移。
            await self._force_override_ttwid(context)

            # 在浏览器内执行 fetch（字节 JS 拦截器自动注入 a_bogus / msToken）
            url, request_context = await self._build_completion_endpoint(
                page, browser_fp
            )
            _doubao_log.debug(
                "[Debug] browser device context keys=%s",
                sorted(request_context),
            )
            # 诊断：打印请求体的关键字段
            try:
                import json as _json

                body_obj = _json.loads(request_body)
                cm = body_obj.get("client_meta", {})
                _doubao_log.debug(
                    f"[Browser] 请求体诊断: conversation_id={cm.get('conversation_id', 'N/A')!r}, "
                    f"local_conversation_id={cm.get('local_conversation_id', 'N/A')}, "
                    f"bot_id={cm.get('bot_id', 'N/A')}, "
                    f"need_create_conversation={body_obj.get('option', {}).get('need_create_conversation', 'N/A')}"
                )
            except Exception:
                pass
            res = await asyncio.wait_for(
                page.evaluate(
                    JS_STREAM_DOUBAO,
                    {
                        "url": url,
                        "body": request_body,
                        "trace_id": trace_id,
                    },
                ),
                timeout=1800,
            )

            if isinstance(res, dict) and res.get("status") == 0:
                needs_refresh = True

            # 诊断日志
            if isinstance(res, dict):
                hook = res.get("fetch_hook", "unknown")
                body_len = res.get("body_len", len(res.get("body", "")))
                _doubao_log.debug(
                    f"[Browser] fetch result: status={res.get('status')}, "
                    f"body_len={body_len}, fetch_hook={hook[:60]}"
                )

            yield res if isinstance(res, dict) else {"status": 0, "body": str(res)}

        except asyncio.TimeoutError:
            needs_refresh = True
            yield {"status": 0, "body": "Timeout"}
        except Exception as e:
            needs_refresh = True
            _doubao_log.error(f"[Browser] fetch_chat 异常: {e}")
            yield {"status": 0, "body": str(e)}
        finally:
            if needs_refresh:
                self._create_background_task(
                    self._refresh_page_and_return(page, context)
                )
            else:
                await self._pages.put((page, context))

    # ── 页面刷新与回收 ───────────────────────────────────

    def _create_background_task(self, coroutine) -> asyncio.Task:
        """Create and track a browser-maintenance task until completion."""
        task = asyncio.create_task(coroutine)
        self._background_tasks.add(task)
        task.add_done_callback(self._background_task_done)
        return task

    def _background_task_done(self, task: asyncio.Task) -> None:
        """Release a completed task reference and retrieve its exception."""
        self._background_tasks.discard(task)
        if task.cancelled():
            return
        exc = task.exception()
        if exc is None:
            return
        if _is_playwright_target_closed_error(exc):
            _doubao_log.debug(
                "[Browser] background page recovery stopped on closed target: %s",
                exc,
            )
            return
        try:
            task.result()
        except Exception:
            _doubao_log.exception("[Browser] background page recovery failed")

    async def _refresh_page(self, page, context):
        """刷新页面，恢复字节 JS 拦截器上下文。"""
        try:
            await asyncio.wait_for(
                page.goto(self.base_url, wait_until="domcontentloaded"),
                timeout=20000,
            )
        except Exception:
            _doubao_log.warning("[Browser] 页面刷新超时")

    async def _refresh_page_and_return(self, page, context):
        """刷新页面并放回页面池。"""
        await self._refresh_page(page, context)
        await self._pages.put((page, context))


class DoubaoStaleConversationError(RuntimeError):
    """A specific Doubao conversation URL was redirected to the bare /chat
    root, i.e. the conversation no longer exists on the server.

    This is the client-side stale signal (there is no server SSE error for
    it). The HTTP layer clears the stored conversation id and starts a fresh
    conversation exactly once, before any visible output. Landing on a
    *different* specific conversation is a real navigation bug, not stale,
    and must fail closed instead of raising this.
    """

    def __init__(
        self,
        conversation_id: str,
        actual_path: str = "",
        expected_path: str = "",
    ):
        self.conversation_id = str(conversation_id or "")
        self.actual_path = str(actual_path or "")
        self.expected_path = str(expected_path or "")
        super().__init__(
            "Doubao conversation is stale: "
            f"path={self.actual_path!r} expected={self.expected_path!r}"
        )

from __future__ import annotations
from ve.core.ports import register_port_hook as _ve_register_port_hook

from typing import (
    Any,
    Optional,
)
from starlette.responses import JSONResponse, StreamingResponse
import asyncio
import base64
import concurrent.futures
import hashlib
import json
import queue
import re
import threading
import time
import uuid

import ve.gemini.aistudio.common as _m_ve_gemini_aistudio_common
import ve.gemini.aistudio.runtime as _m_ve_gemini_aistudio_runtime
import ve.gemini.common.models as _m_ve_gemini_common_models
import ve.protocol.client_extract as _m_ve_protocol_client_extract
from ve.core.config import (
    BROWSER_MODEL_METADATA,
    M365_BROWSER_MODEL_TONES,
    SERVER_SHUTTING_DOWN,
    VE_GEMINI_LOG_DEBUG,
    VE_M365_LOG_DEBUG,
    VE_M365_LOG_RELAY_TRACE,
    _m365_log,
)
from ve.protocol.browser_relay import (
    BROWSER_RELAY,
    BrowserRelay,
    _content_to_text,
    build_tool_results_block,
)
from ve.protocol.client_extract import (
    ClineEnvelope,
    M365_BRIDGE_HOST,
    M365_BRIDGE_MAX_MSG_SIZE,
    M365_BRIDGE_PORT,
    M365_CODE_EXECUTION_MAX_SECONDS,
    M365_FIRST_EVENT_TIMEOUT,
    M365_TERMINAL_DRAIN_SECONDS,
    M365_UPLOAD_MAX_BYTES,
    SHAREPOINT_DOWNLOAD_FOLDER,
    SHAREPOINT_HOME_URL,
    SHAREPOINT_UPLOAD_FOLDER,
    VOICE_EDGE_HARNESS_MAX_STEPS,
    _M365_CITE_COMPLETE_RES,
    _M365_CITE_REFID,
    _M365_CONV_BY_KEY,
    _M365_HTTP_CONVERSATION_LOCK,
    _client_collect_attachments,
    _client_latest_user_message,
    _client_safe_filename,
    _harness_begin,
    _harness_client_refusal,
    _harness_execute_tool,
    _harness_finish,
    _harness_mirror_event,
    _harness_ordered_user_content,
    _harness_split_calls,
    _harness_user_message,
    _m365_attachment_debug,
    _m365_conversation_key,
    _m365_has_prior_assistant_turn,
    _m365_ingest_chats_snapshot,
    _m365_remember_conversation,
    _m365_request_idle_seconds,
    _m365_resolve_conversation,
    _m365_trace_digest,
    _m365_trace_inbound_key,
    _validate_m365_entry_url,
    _validate_sharepoint_settings,
)
from ve.protocol.sse import (
    DISABLED_REASONING_EFFORTS,
    _SSE_DONE_FRAME,
    _chat_sse_data,
    _make_chat_finish_chunk,
    _make_chat_reasoning_chunk,
    resolve_thinking_enabled_from_body,
    safe_normalize_reasoning_effort,
)

# —— 结尾“在途”跨度（锚定文末 \Z）：删完整跨度后可能剩半个引用，扣住一帧等下一帧
#    补全，避免先发半个再回收（破坏 relay 前缀单调、触发丢弃）。单条正则、取最左
#    匹配即扣留点；②③ 各分支不跨换行（引用编码恒为单行，换行即证明是字面文本，
#    立即放行，杜绝旧版 “<cite\n\n… 被永久扣留” 的死角）。——
_M365_CITE_TAIL_RE = re.compile(
    r"(?:"
    "\ue200[^\ue201\n]*"  # ① \ue200… 尚未见到 \ue201
    r"|【\d+-?[^】\n]*"  # ② 【N / 【N- / 【N-x 尚未见到 】
    r"|【"  # ② 裸 【 正在成形（仅当它就是最后一个字符；【中文 不匹配）
    r"|<cite\b[^\n>]*(?:>(?:"
    + _M365_CITE_REFID
    + r")?(?:</?[a-z]*)?)?"  # ③ <cite 开标签/REFID/半闭标签各阶段
    r"|<(?:c(?:i(?:t(?:e)?)?)?)?"  # ③ 字面 "<"…"<cit" 正在成形（裸 "<" 也扣：若下一帧补成完整 <cite> 被整体删除，先发出的 "<" 会造成前缀回退）
    r"|!\[[^\]\n]*(?:\](?:\([^)\n]*)?)?"  # ④ ![alt / ![alt] / ![alt](… 扣到 ) 闭合或换行（届时若是 attachment:/sandbox: 被 ④ 删除，普通图片原样补发）
    r"|!"  # ④ 裸 ! 是 ![ 的前缀，扣一帧（否则先发出的 ! 会在图片被删时回退；终态不扣）
    r")\Z",
    re.IGNORECASE,
)

# 终态(final=True)专用:删除文末【带 REFID 的未闭合】引用跨度——
#   <cite …>REFID(</… 半个闭标签，可无)  且锚定 \Z。
# 语义边界:REFID 为【必需】,故裸 <cite>(用户可能字面写的)不被误删,维持既有
# “字面 <cite> 不误伤”承诺;而 <cite>turn69file21</c 这类明确是被切断的坏引用
# (流式永不会再补全,因为已是终态),原样泄漏严格劣于删除,故仅在 final 删它。
# 中间帧(final=False)仍由 _M365_CITE_TAIL_RE 扣住等待补全,不走这里。
_M365_CITE_FINAL_UNCLOSED_RE = re.compile(
    r"<cite\b[^\n>]*>" + _M365_CITE_REFID + r"(?:</?[a-z]*)?\Z",
    re.IGNORECASE,
)


def _m365_code_intervals(text: str) -> list[tuple[int, int]]:
    """Find Markdown backtick spans, including an unterminated final span.

    注意：文末未闭合跨度【必须】始终算代码——这是删除作用域的单调性要求，
    与 JS 稳定器的扣留放行是两层不同职责。若未闭合时按散文删除其中的
    引用/图片形状，闭合符到达那一帧该跨度变成真代码、内容恢复，清洗结果
    会变长回去 = 前缀回退 → relay 丢弃。JS 侧扣留
    放行（孤立反引号不当代码扣留）只是发布时机决策、只增不删，不受影响。
    """
    intervals: list[tuple[int, int]] = []
    opener: Optional[re.Match[str]] = None
    for match in re.finditer(r"`+", text):
        if opener is None:
            opener = match
        elif len(match.group()) == len(opener.group()):
            intervals.append((opener.start(), match.end()))
            opener = None
    if opener is not None:
        intervals.append((opener.start(), len(text)))
    return intervals


def _m365_sub_outside_code(text: str, transform) -> str:
    """Apply a citation transform to prose, preserving code literally."""
    pieces: list[str] = []
    cursor = 0
    for start, end in _m365_code_intervals(text):
        pieces.append(transform(text[cursor:start]))
        pieces.append(text[start:end])
        cursor = end
    pieces.append(transform(text[cursor:]))
    return "".join(pieces)


def _m365_strip_cite(cumulative: str, final: bool = False) -> str:
    """从累积答案快照中一致剥离【三种引用编码 + 宿主协议内联图】，返回“稳定”前缀。

    M365_DELTA/DONE 携带累积全文（delta = text[len(best):]），故本函数必须保持前缀单调：
    清洗结果永远是上次清洗结果的前缀扩展，否则触发 relay 的 non-prefix 丢弃、把正文吞掉。
    关键：流式帧(②)与权威 type2-final(①)必须归一到【同一】结果，才能前缀相容、不丢正文。

    参数 final：
      False（流式中间帧）：
        删除完整引用跨度，并暂存结尾处确定属于引用协议的未完成前缀，等待下一帧补全。
        不暂存普通 Markdown 链接、图片、方括号、圆括号或其他通用文本字符。
      True（权威终态帧 DONE）：
        删除完整引用跨度，并清理结尾处带 REFID 的截断 <cite> 引用。
        不暂存任何可能属于正常正文的尾部字符。

    删除对象：
      ① \ue200…\ue201（私有区已解析）
      ② 【N-xxx】（未解析占位符）
      ③ <cite>REFID</cite>
      ④ ![alt](attachment://…) / ![alt](sandbox:…)（宿主协议内联图；真图走 appendText
         的 data-URI，正文里的 attachment:// 是坏图占位，删掉；普通 http(s)/data:
         图片一律保留）

    普通 Markdown 链接、方括号、代码范围、字面 `<cite>`、中文【重要】和数学表达式均
    不参与清理；反引号代码范围中的引用/图片形状也按原文保留。流式态额外扣住文末
    半个引用/内联图构造（含裸 "<" 与裸 "!"——它们是 <cite / ![ 的前缀，不扣会在
    下一帧整体删除时造成前缀回退）。
    """
    if not cumulative:
        return cumulative

    # Markdown is not a citation protocol.  Normalizing or holding ordinary
    # ``[...](...)`` links here made them look like mutable citations and stalled
    # the relay at the first '['.  Only the four encodings above are stripped, and
    # only outside code spans.
    def strip_complete(prose: str) -> str:
        for rgx in _M365_CITE_COMPLETE_RES:
            prose = rgx.sub("", prose)
        return prose

    text = _m365_sub_outside_code(cumulative, strip_complete)
    code_intervals = _m365_code_intervals(cumulative)
    tail_is_code = bool(code_intervals and code_intervals[-1][1] == len(cumulative))
    if final:
        return _m365_sub_outside_code(
            text, lambda prose: _M365_CITE_FINAL_UNCLOSED_RE.sub("", prose)
        )
    if tail_is_code:
        return text
    # 扣住文末半个引用/内联图构造（单条正则的最左匹配即扣留点）；普通 Markdown
    # 链接 […](…)、方括号、圆括号等字符从不参与扣留（见 tests/ 的逐字符回归）。
    match = _M365_CITE_TAIL_RE.search(text)
    return text[: match.start()] if match is not None else text


def _m365_done_is_authoritative(message: dict) -> bool:
    """Return whether an extension terminal event is backed by Hub completion.

    Weak page signals such as ``isLastUpdate`` and ``ReferencesListComplete``
    are intentionally excluded. Updated extensions should send one of the
    accepted markers only after observing SignalR type=3, or a type=2 item with
    ``turnState=Completed``.
    """
    signal = (
        str(
            message.get("completionSignal")
            or message.get("terminalSignal")
            or message.get("doneReason")
            or ""
        )
        .strip()
        .lower()
    )
    if signal in {
        "signalr_completion",
        "signalr-type-3",
        "type3",
        "hub_completion",
        "turn_completed",
        "type2_completed",
        "type2-completed",
    }:
        return True
    return bool(message.get("authoritative") is True)


class M365BrowserRuntime:
    """Bridge server for M365 ASK/DELTA/DONE/ERROR and passive chat snapshots.

    Python owns conversation selection and persistence; the extension owns the
    browser page, token refresh, frame routing, and page-world Chathub socket.
    """

    def __init__(self):
        self._thread: Optional[threading.Thread] = None
        self._loop: Optional[asyncio.AbstractEventLoop] = None
        self._serve_task: Optional[asyncio.Task] = None
        self._async_shutdown: Optional[asyncio.Event] = None
        self._start_lock = threading.Lock()
        self._ext_ws: Any = None
        self._pending: dict[str, queue.Queue] = {}
        self._pending_lock = threading.Lock()
        self._active_lock = threading.Lock()
        self._active_futures: set = set()
        self._shutdown = threading.Event()
        self._shutdown_lock = threading.Lock()
        self._stopped = threading.Event()
        self._server_started = threading.Event()
        self._ready = threading.Event()
        self._server_error = ""

    def _run_loop(self):
        loop = asyncio.new_event_loop()
        self._loop = loop
        self._ready.set()
        asyncio.set_event_loop(loop)
        self._async_shutdown = asyncio.Event()
        self._serve_task = loop.create_task(self._serve())

        def _serve_done(task):
            if task.cancelled():
                return
            try:
                error = task.exception()
            except asyncio.CancelledError:
                return
            if error is not None:
                self._server_error = str(error)
                _m365_log.exception(
                    "M365 bridge server failed",
                    exc_info=(type(error), error, error.__traceback__),
                )
            self._server_started.set()
            if loop.is_running():
                loop.stop()

        self._serve_task.add_done_callback(_serve_done)
        try:
            loop.run_forever()
        finally:
            task = self._serve_task
            if task is not None and not task.done():
                task.cancel("M365 bridge loop is stopping")
                try:
                    loop.run_until_complete(asyncio.wait({task}, timeout=1.0))
                except Exception:
                    _m365_log.warning(
                        "M365 serve task bounded drain failed", exc_info=True
                    )
            pending = {task for task in asyncio.all_tasks(loop) if not task.done()}
            for pending_task in pending:
                pending_task.cancel("M365 bridge loop is closing")
            if pending:
                try:
                    _done, still_pending = loop.run_until_complete(
                        asyncio.wait(pending, timeout=1.0)
                    )
                    if still_pending:
                        _m365_log.warning(
                            "Detaching %d non-cooperative M365 task(s)",
                            len(still_pending),
                        )
                except Exception:
                    _m365_log.warning("M365 pending-task drain failed", exc_info=True)
            self._serve_task = None
            self._async_shutdown = None
            self._loop = None
            self._ready.clear()
            loop.close()
            self._stopped.set()

    def _ensure_loop(self):
        with self._start_lock:
            if not (self._thread and self._thread.is_alive()):
                self._shutdown.clear()
                self._stopped.clear()
                self._server_started.clear()
                self._ready.clear()
                self._server_error = ""
                self._thread = threading.Thread(
                    target=self._run_loop, name="voice-edge-m365", daemon=True
                )
                self._thread.start()
        if not self._ready.wait(timeout=3.0):
            raise RuntimeError("M365 bridge event loop did not become ready")

    def start(self, timeout: float = 5.0) -> None:
        """Start the local WebSocket bridge during service initialization."""
        pass
        _validate_sharepoint_settings()
        _m_ve_protocol_client_extract.M365_ENTRY_URL = _validate_m365_entry_url(
            _m_ve_protocol_client_extract.M365_ENTRY_URL
        )
        self._ensure_loop()
        if not self._server_started.wait(timeout=max(0.1, float(timeout))):
            raise RuntimeError(
                "M365 bridge did not start within "
                f"{timeout:.1f}s on ws://{M365_BRIDGE_HOST}:{M365_BRIDGE_PORT}/ws"
            )
        if self._server_error:
            raise RuntimeError(
                "M365 bridge failed to start on "
                f"ws://{M365_BRIDGE_HOST}:{M365_BRIDGE_PORT}/ws: "
                f"{self._server_error}"
            )
        if not self._thread or not self._thread.is_alive():
            raise RuntimeError("M365 bridge thread exited during startup")

    async def _serve(self):
        try:
            from aiohttp import WSMsgType, web
        except ImportError:
            _m365_log.error("M365 bridge requires aiohttp")
            self._server_started.set()
            return

        async def ws_handler(request):
            ws: Any = web.WebSocketResponse(
                heartbeat=30, max_msg_size=M365_BRIDGE_MAX_MSG_SIZE
            )
            await ws.prepare(request)
            self._ext_ws = ws
            _m_ve_gemini_aistudio_runtime.AIS_BROWSER_RUNTIME.attach_ws(ws, self._loop)
            _m365_log.info("M365 extension connected to bridge")
            await ws.send_str(
                json.dumps(
                    {
                        "type": "M365_CONFIG",
                        "entryUrl": _m_ve_protocol_client_extract.M365_ENTRY_URL,
                        "sharePointHomeUrl": SHAREPOINT_HOME_URL,
                        "sharePointUploadFolder": SHAREPOINT_UPLOAD_FOLDER,
                        "sharePointDownloadFolder": SHAREPOINT_DOWNLOAD_FOLDER,
                        # Propagate backend verbose tracing so VE_M365_LOG_DEBUG=1 lights
                        # up the extension's dlog end-to-end.
                        "debug": VE_M365_LOG_DEBUG,
                    },
                    ensure_ascii=False,
                )
            )
            await ws.send_str(
                json.dumps(
                    {
                        "type": "AIS_CONFIG",
                        "entryUrl": _m_ve_gemini_aistudio_common.AISTUDIO_DEFAULT_ENTRY_URL,
                        "debug": VE_GEMINI_LOG_DEBUG,
                    },
                    ensure_ascii=False,
                )
            )
            try:
                async for msg in ws:
                    if msg.type == WSMsgType.TEXT:
                        try:
                            parsed_msg = json.loads(msg.data)
                            if isinstance(parsed_msg, dict) and str(
                                parsed_msg.get("type") or ""
                            ).startswith("AIS_"):
                                _m_ve_gemini_aistudio_runtime.AIS_BROWSER_RUNTIME.on_ext_message(
                                    parsed_msg
                                )
                            else:
                                self._on_ext_message(parsed_msg)
                        except Exception:
                            _m365_log.exception("bad M365/AIS extension message")
                    elif msg.type == WSMsgType.ERROR:
                        break
            finally:
                if self._ext_ws is ws:
                    self._ext_ws = None
                _m_ve_gemini_aistudio_runtime.AIS_BROWSER_RUNTIME.detach_ws(ws)
                _m365_log.info("M365 extension disconnected")
            return ws

        app = web.Application()
        app.router.add_get("/ws", ws_handler)
        runner = web.AppRunner(app, shutdown_timeout=0.5)
        site = None
        try:
            await runner.setup()
            site = web.TCPSite(runner, M365_BRIDGE_HOST, M365_BRIDGE_PORT)
            await site.start()
            self._server_started.set()
            _m365_log.info(
                "M365 bridge: extension WS ws://%s:%d/ws",
                M365_BRIDGE_HOST,
                M365_BRIDGE_PORT,
            )
            shutdown = self._async_shutdown
            if shutdown is None:
                raise RuntimeError("M365 async shutdown event was not initialized")
            await shutdown.wait()
        finally:
            # Stop accepting first, then explicitly close the persistent
            # extension WebSocket. aiohttp runner.cleanup() otherwise waits for
            # ws_handler's async-for loop and can keep this thread alive.
            if site is not None:
                try:
                    await asyncio.wait_for(site.stop(), timeout=0.5)
                except Exception:
                    _m365_log.warning("M365 bridge site stop failed", exc_info=True)
            ws = self._ext_ws
            if ws is not None and not ws.closed:
                try:
                    await asyncio.wait_for(
                        ws.close(code=1001, message=b"server shutdown"), timeout=1.0
                    )
                except Exception:
                    _m365_log.warning(
                        "M365 extension WebSocket close failed", exc_info=True
                    )
            self._ext_ws = None
            try:
                await asyncio.wait_for(runner.cleanup(), timeout=1.5)
            except asyncio.TimeoutError:
                _m365_log.warning("M365 aiohttp runner cleanup timed out")
            except Exception:
                _m365_log.warning("M365 aiohttp runner cleanup failed", exc_info=True)

    def _on_ext_message(self, msg: dict) -> None:
        mtype = str(msg.get("type") or "")
        rid = str(msg.get("id") or "")
        if mtype == "M365_READY":
            # M365_READY has two distinct sources that previously shared one
            # misleading log line. The extension sends a bare M365_READY the
            # moment its background page connects to this bridge WebSocket (on
            # extension (re)load, before any M365 tab exists) — a transport
            # handshake, NOT a page hook. It sends a second M365_READY carrying
            # frameOrigin/frameUrl only when a content-script page hook actually
            # becomes ready in an M365 tab. Distinguish them by the presence of
            # frameUrl so "loaded the extension" is no longer reported as
            # "page hook ready", and so a real hook shows which origin it came
            # from (useful when diagnosing duplicate/stale frames).
            frame_url = str(msg.get("frameUrl") or "")
            frame_origin = str(msg.get("frameOrigin") or "")
            if frame_url or frame_origin:
                _m365_log.info(
                    "M365 page hook ready (origin=%s)",
                    frame_origin or "unknown",
                )
            else:
                _m365_log.info("M365 bridge connected")
            return
        if mtype == "M365_CHATS_SNAPSHOT":
            raw_chats = msg.get("chats")
            chats: list = raw_chats if isinstance(raw_chats, list) else []
            _m365_ingest_chats_snapshot(chats)
            return
        with self._pending_lock:
            out = self._pending.get(rid)
            known = set(self._pending.keys())
        if out is not None:
            try:
                out.put_nowait(msg)
            except queue.Full:
                _m365_log.warning("M365 relay full; dropping id=%s type=%s", rid, mtype)
        else:
            # [inbound trace] An answer-bearing frame arrived from the extension
            # but there is NO pending relay queue for its request id, so it is
            # dropped here. This is the definitive signature of an id-routing
            # failure (failure mode "b"): the browser produced output but Python
            # cannot attribute it to a live request. Distinguishes "wrong/unknown
            # id" from "request already finished" so a routing bug is not
            # mistaken for a normal late frame. Observation-only; gated.
            _m365_log.debug(
                "[relay-inbound-drop] no pending queue for id=%s type=%s "
                "text_len=%s known_ids=%s",
                rid or "<empty>",
                mtype or "<empty>",
                len(str(msg.get("text") or "")) if "text" in msg else "n/a",
                sorted(known) if known else "[]",
            )

    async def _send_to_ext(self, obj: dict) -> None:
        ws = self._ext_ws
        if ws is None:
            raise RuntimeError("M365 extension not connected (open the Copilot tab)")
        await ws.send_str(json.dumps(obj, ensure_ascii=False))

    async def _safe_send_to_ext(self, obj: dict) -> None:
        """Best-effort send that never raises.

        Used for the fire-and-forget M365_STOP abort, which runs while a request
        is being torn down (client disconnect / cancellation): a failed or racing
        send there must never surface as an unhandled task exception.
        """
        try:
            await self._send_to_ext(obj)
        except Exception:
            _m365_log.debug(
                "M365 best-effort send failed type=%s id=%s",
                obj.get("type"),
                obj.get("id"),
                exc_info=True,
            )

    def _schedule_ext_stop(self, rid: str, reason: str = "client-abort") -> None:
        """Fire-and-forget: ask the extension to abort the in-flight browser turn.

        When an OpenAI client (e.g. Continue) interrupts a request, the SSE
        consumer's finally sets consumer_stopped and cancels the driver, but
        nothing tells the browser to stop generating. The extension then keeps
        streaming frames for a request id whose relay queue has already been
        removed (surfaced as [relay-inbound-drop] no pending queue for id=...)
        and, worse, the browser silently completes a turn the user never saw — so
        the NEXT message is out of sync with the model. Emitting an M365_STOP lets
        the extension cancel that turn's Chathub/SignalR generation so the browser
        conversation reflects the interruption.

        Safe to call from any thread and from the driver's finally (including while
        the driver task itself is being cancelled): it only schedules work on the
        bridge loop and never awaits, so cancellation of the caller cannot abort
        the send.
        """
        if not rid:
            return
        loop = self._loop
        if loop is None or not loop.is_running():
            return

        def _dispatch() -> None:
            ws = self._ext_ws
            if ws is None or getattr(ws, "closed", True):
                _m365_log.warning(
                    "M365_STOP not sent because extension websocket is unavailable: id=%s reason=%s",
                    rid,
                    reason,
                )
                return
            self._track(
                loop.create_task(
                    self._safe_send_to_ext(
                        {"type": "M365_STOP", "id": rid, "reason": reason}
                    )
                )
            )

        try:
            loop.call_soon_threadsafe(_dispatch)
        except RuntimeError:
            # The loop stopped between the is_running() check and scheduling.
            pass

    def _track(self, future):
        with self._active_lock:
            self._active_futures.add(future)

        def _done(f):
            with self._active_lock:
                self._active_futures.discard(f)

        future.add_done_callback(_done)
        return future

    def submit_chat_stream(
        self,
        prompt: str,
        conversation_id: str = "",
        tone: str = "",
        attachments: Optional[list[dict]] = None,
        agent_config: Optional[dict] = None,
    ):
        if self._shutdown.is_set() or SERVER_SHUTTING_DOWN.is_set():
            raise RuntimeError("M365 bridge is shutting down")
        self._ensure_loop()
        relay_queue: "queue.Queue" = queue.Queue(maxsize=2048)
        output_queue: "queue.Queue" = queue.Queue(maxsize=2048)
        consumer_stopped = threading.Event()
        output_overflowed = threading.Event()

        def emit(item: dict, *, terminal: bool = False) -> bool:
            if consumer_stopped.is_set():
                return False
            try:
                output_queue.put_nowait(item)
                return True
            except queue.Full:
                output_overflowed.set()
                consumer_stopped.set()
                if terminal:
                    try:
                        output_queue.get_nowait()
                        output_queue.put_nowait(item)
                    except queue.Empty:
                        pass
                return False

        rid = "ve-" + uuid.uuid4().hex
        with self._pending_lock:
            self._pending[rid] = relay_queue

        async def driver():
            # Tracks whether the browser reached its OWN terminal for this turn
            # (an authoritative or weak M365_DONE, or an M365_ERROR). When this is
            # still False in the finally below, the turn ended abnormally (client
            # disconnect, first-event/idle timeout, shutdown, or an internal
            # error) and the extension is told to abort the in-flight browser
            # generation. Initialized before the try so the finally can always
            # read it even if the very first M365_ASK send raises.
            browser_terminated = False
            try:
                outbound_attachments = list(attachments or [])
                _m365_attachment_debug(
                    "ask-outbound",
                    request_id=rid,
                    attachment_count=len(outbound_attachments),
                    attachments=[
                        {
                            "name": item.get("name"),
                            "size": item.get("size"),
                            "mimeType": item.get("mimeType"),
                            "base64_chars": len(str(item.get("data") or "")),
                            "decoded_sha256": hashlib.sha256(
                                base64.b64decode(
                                    str(item.get("data") or ""), validate=True
                                )
                            ).hexdigest(),
                        }
                        for item in outbound_attachments
                    ],
                )
                request_idle_seconds = _m365_request_idle_seconds(outbound_attachments)
                await self._send_to_ext(
                    {
                        "type": "M365_ASK",
                        "id": rid,
                        "text": prompt,
                        "tone": tone,
                        "agentConfig": dict(agent_config or {}),
                        "conversationId": conversation_id or "",
                        "entryUrl": _m_ve_protocol_client_extract.M365_ENTRY_URL,
                        "attachments": outbound_attachments,
                        "idleTimeoutMs": round(request_idle_seconds * 1000),
                    }
                )
                best = ""
                best_reasoning = ""
                got_any = False
                # 带外尾块 appendText 只应下发一次（先弱后强可能收到两次 DONE）。
                append_emitted = False
                pending_done: Optional[dict] = None
                pending_done_deadline = 0.0
                first_deadline = time.monotonic() + M365_FIRST_EVENT_TIMEOUT
                idle_deadline = time.monotonic() + request_idle_seconds
                loop = asyncio.get_running_loop()
                # [producer trace] running total of answer characters actually
                # handed to Continue via emit({"type":"delta"}). By construction
                # this must equal len(best) at the end; a mismatch means a delta
                # was computed but its emit() was refused (queue closed/full).
                trace_emitted_chars = 0
                trace_emitted_frames = 0
                # [inbound trace] how many frames this driver actually pulled
                # from its relay_queue (i.e. frames the bridge attributed to THIS
                # request id). inbound==0 means the extension sent nothing to this
                # request (problem is browser/dispatch/socket or id-routing);
                # inbound>0 with emitted==0 means frames arrived but none were
                # answer deltas (all progress, or a non-prefix stall).
                trace_inbound_msgs = 0
                trace_inbound_types: dict = {}
                request_started_at = time.monotonic()
                last_liveness_at = request_started_at
                last_inbound_type = "request-start"
                last_liveness_source = "request-start"
                progress_frames = 0
                code_keepalive_frames = 0
                code_execution_active = False
                code_execution_hard_deadline: Optional[float] = None
                reasoning_frames = 0
                delta_frames = 0
                last_emitted_cid = str(conversation_id or "").strip()

                def _log_producer_summary(signal: str) -> None:
                    if not VE_M365_LOG_RELAY_TRACE:
                        return
                    # best == sum(emitted deltas) proves the relay itself is
                    # lossless; if they differ, loss is INSIDE Python (a delta
                    # was computed but emit() was refused). inbound_* shows
                    # whether the extension delivered anything at all for this id.
                    # The digest lets you diff this exact text against the
                    # consumer-side digest and against what Continue rendered.
                    _m365_log.debug(
                        "[relay-producer] id=%s signal=%s inbound_msgs=%d "
                        "inbound_types=%s best=%d emitted_chars=%d "
                        "emitted_frames=%d lossless_internal=%s best_digest=%s",
                        rid,
                        signal,
                        trace_inbound_msgs,
                        trace_inbound_types,
                        len(best),
                        trace_emitted_chars,
                        trace_emitted_frames,
                        len(best) == trace_emitted_chars,
                        _m365_trace_digest(best),
                    )

                while True:
                    if consumer_stopped.is_set():
                        return
                    if self._shutdown.is_set():
                        _log_producer_summary("shutdown")
                        emit({"type": "error", "message": "shutting down"})
                        return
                    try:
                        msg = await loop.run_in_executor(
                            None, lambda: relay_queue.get(True, 0.5)
                        )
                    except queue.Empty:
                        now = time.monotonic()
                        if pending_done is not None and now >= pending_done_deadline:
                            cid = (
                                str(pending_done.get("conversationId") or "")
                                or conversation_id
                            )
                            _log_producer_summary("weak-terminal-drain")
                            # OBSERVATION-ONLY (see the authoritative-terminal branch
                            # for the full rationale): same artifact/appendText
                            # classification for turns that finish via the WEAK
                            # terminal drain instead of an authoritative type-3 DONE
                            # (the "waited a long time for the download link, then the
                            # turn ended" case). appendText on this pending weak DONE
                            # was already consumed at the M365_DONE branch, so
                            # append_emitted tells whether the link tail went out this
                            # turn; artifact_count is what the extension detected.
                            try:
                                _artifact_count = int(
                                    pending_done.get("artifactCount") or 0
                                )
                            except (TypeError, ValueError):
                                _artifact_count = -1
                            # artScan summary from the weak DONE payload (same
                            # routing as the authoritative branch), so this path
                            # also surfaces the plugin counters in the PYTHON log.
                            _asum = pending_done.get("artScanSummary")
                            if not isinstance(_asum, dict):
                                _asum = {}
                            _m365_log.debug(
                                "[relay-artifact] id=%s signal=weak-terminal-drain "
                                "artifact_count=%s pending_append_len=%d "
                                "append_emitted=%s best_len=%d artscan_frames=%s "
                                "strict_urls=%s loose_asyncgw=%s loose_objects=%s "
                                "missed=%s",
                                rid,
                                _artifact_count,
                                len(str(pending_done.get("appendText") or "")),
                                append_emitted,
                                len(best),
                                _asum.get("frames", "?"),
                                _asum.get("strictUrls", "?"),
                                _asum.get("looseAsyncgw", "?"),
                                _asum.get("looseObjects", "?"),
                                _asum.get("missed", "?"),
                            )
                            _asnips = _asum.get("missedSnippets")
                            if isinstance(_asnips, list) and _asnips:
                                _m365_log.debug(
                                    "[relay-artifact] id=%s signal="
                                    "weak-terminal-drain missed_snippets=%s",
                                    rid,
                                    _asnips[:6],
                                )
                            browser_terminated = True
                            emit(
                                {"type": "done", "conversation_id": cid},
                                terminal=True,
                            )
                            return
                        if not got_any and now > first_deadline:
                            # inbound_msgs=0 here means the extension delivered
                            # nothing for this id (browser/dispatch/socket or
                            # id-routing); inbound>0 means frames arrived but none
                            # were answer content before the deadline.
                            _log_producer_summary("first-event-timeout")
                            emit(
                                {"type": "error", "message": "M365 first-event timeout"}
                            )
                            return
                        if now > idle_deadline:
                            # A confirmed Code Interpreter turn gets its own
                            # absolute ceiling. This prevents the ordinary idle
                            # watchdog from aborting a silent sandbox run, while
                            # still bounding a lost terminal event.
                            if (
                                code_execution_active
                                and code_execution_hard_deadline is not None
                                and now < code_execution_hard_deadline
                            ):
                                idle_deadline = min(
                                    now + request_idle_seconds,
                                    code_execution_hard_deadline,
                                )
                                # Keep the downstream SSE consumer alive too;
                                # otherwise its own idle watchdog can tear down
                                # the request while this producer is deliberately
                                # extending the silent Code Interpreter phase.
                                try:
                                    output_queue.put_nowait({"type": "keepalive"})
                                except queue.Full:
                                    pass
                                continue
                            idle_for = max(0.0, now - last_liveness_at)
                            elapsed = max(0.0, now - request_started_at)
                            deadline_overrun = max(0.0, now - idle_deadline)
                            _m365_log.warning(
                                "M365 idle timeout id=%s elapsed=%.1fs idle_for=%.1fs "
                                "budget=%.1fs deadline_overrun=%.1fs last_inbound=%s "
                                "last_liveness=%s inbound_msgs=%d progress=%d "
                                "code_keepalive=%d reasoning=%d delta=%d "
                                "attachments=%d attachment_bytes=%d queue_size=%d",
                                rid,
                                elapsed,
                                idle_for,
                                request_idle_seconds,
                                deadline_overrun,
                                last_inbound_type,
                                last_liveness_source,
                                trace_inbound_msgs,
                                progress_frames,
                                code_keepalive_frames,
                                reasoning_frames,
                                delta_frames,
                                len(outbound_attachments),
                                sum(
                                    max(0, int(item.get("size") or 0))
                                    for item in outbound_attachments
                                ),
                                relay_queue.qsize(),
                            )
                            _log_producer_summary("idle-timeout")
                            emit({"type": "error", "message": "M365 idle timeout"})
                            return
                        continue
                    mtype = str(msg.get("type") or "")
                    last_inbound_type = mtype or "<empty>"
                    inbound_cid = str(msg.get("conversationId") or "").strip()
                    if inbound_cid and inbound_cid != last_emitted_cid:
                        last_emitted_cid = inbound_cid
                        emit({"type": "conversation", "conversation_id": inbound_cid})
                    if VE_M365_LOG_RELAY_TRACE:
                        trace_inbound_msgs += 1
                        _tk = _m365_trace_inbound_key(mtype, msg)
                        trace_inbound_types[_tk] = trace_inbound_types.get(_tk, 0) + 1
                    discriminator = (
                        str(
                            msg.get("channel")
                            or msg.get("phase")
                            or msg.get("kind")
                            or ""
                        )
                        .strip()
                        .lower()
                    )
                    is_reasoning = mtype == "M365_REASONING" or (
                        mtype == "M365_DELTA"
                        and discriminator
                        in {"analysis", "reasoning", "thinking", "thought"}
                    )
                    if mtype == "M365_PROGRESS":
                        # Progress is a typed M365 protocol event, not answer
                        # content. It refreshes liveness but never changes the
                        # append-only text already delivered to Continue.
                        progress_frames += 1
                        if msg.get("codeExecuting") is True:
                            code_keepalive_frames += 1
                            if not code_execution_active:
                                code_execution_active = True
                                code_execution_hard_deadline = (
                                    time.monotonic() + M365_CODE_EXECUTION_MAX_SECONDS
                                )
                            last_liveness_source = "M365_PROGRESS(code-executing)"
                        else:
                            content_type = str(msg.get("contentType") or "").strip()
                            last_liveness_source = (
                                "M365_PROGRESS(" + content_type + ")"
                                if content_type
                                else "M365_PROGRESS"
                            )
                        last_liveness_at = time.monotonic()
                        got_any = True
                        idle_deadline = last_liveness_at + request_idle_seconds
                        # Forward a liveness ping to the SSE consumer. A reasoning
                        # model can stream progress-only for a long "thinking"
                        # period before the first answer delta.
                        # Without a ping the consumer only refreshes its
                        # deadline on delta/reasoning, so its 60s first-event
                        # deadline fires first, the request is torn down, and the
                        # late answer is dropped as "no pending queue". A dropped
                        # keepalive is harmless, so this must never set the
                        # overflow flag or stop the consumer.
                        if not consumer_stopped.is_set():
                            try:
                                output_queue.put_nowait({"type": "keepalive"})
                            except queue.Full:
                                pass
                    elif mtype == "M365_DELTA" and not is_reasoning:
                        delta_frames += 1
                        # Visible answer output ends the silent sandbox phase;
                        # restore the normal per-request idle policy.
                        code_execution_active = False
                        code_execution_hard_deadline = None
                        last_liveness_at = time.monotonic()
                        last_liveness_source = "M365_DELTA"
                        got_any = True
                        # 归一化三种引用编码（<cite>/\ue200…\ue201/【N-xxx】），流式安全、
                        # 保持前缀单调（详见 _m365_strip_cite）。
                        text = _m365_strip_cite(
                            str(msg.get("text") or msg.get("content") or "")
                        )
                        if len(text) > len(best) and text.startswith(best):
                            _delta = text[len(best) :]
                            if not emit({"type": "delta", "content": _delta}):
                                return
                            best = text
                            if VE_M365_LOG_RELAY_TRACE:
                                trace_emitted_chars += len(_delta)
                                trace_emitted_frames += 1
                            idle_deadline = time.monotonic() + request_idle_seconds
                        elif text and text != best:
                            # A non-prefix cumulative snapshot means the upstream
                            # (content-m365.js) let a provisional writeAtCursor
                            # fragment diverge from the authoritative snapshot
                            # stream. We cannot append it without corrupting the
                            # already-delivered text, so it is dropped here — but
                            # this is a real content-loss signal and must never be
                            # silent, otherwise the "reply keeps losing text" bug
                            # is invisible in production.
                            _m365_log.warning(
                                "Dropping non-prefix M365 cumulative delta "
                                "(possible text loss): current=%d incoming=%d "
                                "source=%s id=%s",
                                len(best),
                                len(text),
                                str(msg.get("deltaSource") or "unknown"),
                                rid,
                            )
                    elif is_reasoning:
                        reasoning_frames += 1
                        last_liveness_at = time.monotonic()
                        last_liveness_source = "M365_REASONING"
                        got_any = True
                        text = str(
                            msg.get("reasoning")
                            or msg.get("text")
                            or msg.get("content")
                            or ""
                        )
                        if len(text) > len(best_reasoning) and text.startswith(
                            best_reasoning
                        ):
                            if not emit(
                                {
                                    "type": "reasoning",
                                    "content": text[len(best_reasoning) :],
                                }
                            ):
                                return
                            best_reasoning = text
                            idle_deadline = time.monotonic() + request_idle_seconds
                        elif text and text != best_reasoning:
                            # A non-prefix cumulative reasoning snapshot means the
                            # upstream CoT accumulator (content-m365's cotTotal())
                            # was not strictly append-only this turn. Slicing
                            # text[len(best_reasoning):] off a non-prefix snapshot
                            # would splice a misaligned fragment into the reasoning
                            # stream Continue renders. Mirror the answer path: drop
                            # it rather than corrupt the delivered reasoning, and
                            # never silently, so a real regression stays visible.
                            # This never touches the answer (best) channel.
                            _m365_log.warning(
                                "Dropping non-prefix M365 reasoning delta "
                                "(possible reasoning loss): current=%d incoming=%d "
                                "id=%s",
                                len(best_reasoning),
                                len(text),
                                rid,
                            )
                    elif mtype == "M365_DONE":
                        # 归一化引用编码 + 剥宿主图（详见 _m365_strip_cite）。终态帧用
                        # final=True：只删完整跨度、不扣在途尾巴，杜绝终态永久丢字。
                        text = _m365_strip_cite(str(msg.get("text") or ""), final=True)
                        if len(text) > len(best) and text.startswith(best):
                            _delta = text[len(best) :]
                            if not emit({"type": "delta", "content": _delta}):
                                return
                            best = text
                            if VE_M365_LOG_RELAY_TRACE:
                                trace_emitted_chars += len(_delta)
                                trace_emitted_frames += 1
                        elif text and text != best:
                            # Terminal authoritative snapshot diverged from what
                            # was already streamed to Continue. Surfacing this is
                            # essential: it is the last chance to notice that the
                            # final answer text was truncated or rewritten.
                            # 诊断安全网：打印首个分歧位置附近的 repr（两侧各 ~40 字），
                            # 若仍分歧即可从日志直接看清是何种编码/改写（repr 会显出
                            # \ue200 等私有区字符），无需再抓 WSS 帧盲猜。
                            _div = next(
                                (
                                    k
                                    for k in range(min(len(best), len(text)))
                                    if best[k] != text[k]
                                ),
                                min(len(best), len(text)),
                            )
                            _m365_log.debug(
                                "Dropping non-prefix M365 terminal snapshot "
                                "(possible tail loss): current=%d incoming=%d "
                                "id=%s diverge@=%d cur=%r inc=%r",
                                len(best),
                                len(text),
                                rid,
                                _div,
                                best[max(0, _div - 40) : _div + 40],
                                text[max(0, _div - 40) : _div + 40],
                            )
                        # 带外尾块：SharePoint 链接 / 内联图片 data-URI。扩展把它
                        # 单独放在 appendText（不拼进 DONE.text），正是为了在 DONE.text
                        # 与已流出正文不一致、被上面按 non-prefix 丢弃时，这段尾巴仍能
                        # 作为一条 final delta 补发。缺了这段，链接/内联图片会被静默丢掉，
                        # 正文就停在 “给你文件：[”。append_emitted 保证先弱后强两次 DONE
                        # 不会重复下发；弱终态 drain 路径只发 done 不带文本，也不会重复。
                        # appendText 走带外 done.appendText 专用字段，从不拼进
                        # done.text，故 best 正常不含它；append_emitted 已保证弱/强两次
                        # DONE 只下发一次。下载链接重复的真正来源是 appendText 内部就有
                        # 两条相同链接（同一产物被 harvest 两次 → 两个 descriptor），已在
                        # 扩展侧 background.js 按内容指纹去重根治。这里不得再按 best 尾部做
                        # overlap 削减：那既解决不了内部重复，又会在正文以换行结尾、
                        # appendText 以 \n\n 开头时吃掉分隔空行（详见 _merge_doubao_text
                        # 的原则：禁止任意 suffix/prefix overlap 移除）。
                        append_text = str(msg.get("appendText") or "")
                        if append_text and not append_emitted:
                            if not emit({"type": "delta", "content": append_text}):
                                return
                            append_emitted = True
                            best += append_text
                            if VE_M365_LOG_RELAY_TRACE:
                                trace_emitted_chars += len(append_text)
                                trace_emitted_frames += 1
                        if _m365_done_is_authoritative(msg):
                            cid = (
                                str(msg.get("conversationId") or "") or conversation_id
                            )
                            _log_producer_summary("authoritative-terminal")
                            # OBSERVATION-ONLY (zero behavior change): classify why a
                            # download/artifact link did or did not reach the client
                            # THIS turn. The out-of-band tail (SharePoint links /
                            # inline-image data-URIs) only arrives via appendText, and
                            # whether it is present is decided upstream (extension
                            # harvest + background hold), not here. Two extension-set
                            # fields survive onto this authoritative DONE:
                            #   * artifactCount — how many asyncgw/objects artifact
                            #     URLs content-m365.js DETECTED in this turn's frames.
                            #   * appendText    — the finalized links/images background
                            #     produced after its bounded artifact-hold, or "".
                            # The three cases this line lets you tell apart next time
                            # the link goes missing (no more guessing timeout vs bug):
                            #   artifact_count>0 & append_len==0
                            #       -> artifacts WERE detected but the hold/upload did
                            #          not settle in time (the "卡超时/harvest 未完成"
                            #          case) — upstream timing, not a relay bug.
                            #   artifact_count==0 & append_len==0
                            #       -> the artifact URL never appeared in any frame this
                            #          turn (upstream M365 did not emit it) — nothing to
                            #          harvest; also not a relay bug.
                            #   append_len>0
                            #       -> link delivered normally (the success case).
                            # append_emitted distinguishes "this DONE carried the tail"
                            # from "a weak DONE already emitted it earlier this turn".
                            try:
                                _artifact_count = int(msg.get("artifactCount") or 0)
                            except (TypeError, ValueError):
                                _artifact_count = -1  # present but non-numeric
                            # artScan summary rides on the M365_DONE payload
                            # (extension → background → here) so the plugin's
                            # per-turn artifact-detection counters land in the
                            # PYTHON log — no page console needed. Absent/old
                            # extension -> {} -> the fields simply read as "?".
                            _asum = msg.get("artScanSummary")
                            if not isinstance(_asum, dict):
                                _asum = {}
                            _m365_log.debug(
                                "[relay-artifact] id=%s signal=authoritative-terminal "
                                "artifact_count=%s append_len=%d append_emitted=%s "
                                "best_len=%d artscan_frames=%s strict_urls=%s "
                                "loose_asyncgw=%s loose_objects=%s missed=%s",
                                rid,
                                _artifact_count,
                                len(append_text),
                                append_emitted,
                                len(best),
                                _asum.get("frames", "?"),
                                _asum.get("strictUrls", "?"),
                                _asum.get("looseAsyncgw", "?"),
                                _asum.get("looseObjects", "?"),
                                _asum.get("missed", "?"),
                            )
                            # When strict detection missed a frame that carried
                            # an AMS marker, log the bounded, redacted URL-shape
                            # snippets the plugin captured so a real regex/
                            # cleanAmsUrl gap is diagnosable from the PYTHON log
                            # alone. Only logged when non-empty (no noise on the
                            # common missed==0 turn).
                            _asnips = _asum.get("missedSnippets")
                            if isinstance(_asnips, list) and _asnips:
                                _m365_log.debug(
                                    "[relay-artifact] id=%s signal="
                                    "authoritative-terminal missed_snippets=%s",
                                    rid,
                                    _asnips[:6],
                                )
                            browser_terminated = True
                            emit(
                                {"type": "done", "conversation_id": cid},
                                terminal=True,
                            )
                            return
                        pending_done = dict(msg)
                        pending_done_deadline = (
                            time.monotonic() + M365_TERMINAL_DRAIN_SECONDS
                        )
                        idle_deadline = max(idle_deadline, pending_done_deadline)
                        _m365_log.debug(
                            "Draining weak M365 terminal signal for %.1fs id=%s",
                            M365_TERMINAL_DRAIN_SECONDS,
                            rid,
                        )
                    elif mtype == "M365_ERROR":
                        # The browser reported its own error and has already
                        # stopped this turn, so no abort signal is needed.
                        browser_terminated = True
                        _log_producer_summary("extension-error")
                        emit(
                            {
                                "type": "error",
                                "message": str(msg.get("error") or "M365 error"),
                            }
                        )
                        return
            except Exception as exc:  # pragma: no cover
                emit({"type": "error", "message": str(exc)}, terminal=True)
            finally:
                with self._pending_lock:
                    self._pending.pop(rid, None)
                # The turn ended without the browser reaching its own terminal
                # (client disconnect, first-event/idle timeout, shutdown, or an
                # internal error): ask the extension to abort the in-flight
                # generation for this id. Without this the browser keeps emitting
                # frames for an id whose relay queue is already gone (logged as
                # [relay-inbound-drop] no pending queue for id=...) and silently
                # finishes an answer the user never saw, desyncing the model from
                # the next message. Fire-and-forget, so it is safe even while this
                # driver task is being cancelled.
                if not browser_terminated:
                    self._schedule_ext_stop(rid, reason="aborted")

        loop = self._loop
        if loop is None:
            with self._pending_lock:
                self._pending.pop(rid, None)
            raise RuntimeError("M365 bridge loop not started")
        future = asyncio.run_coroutine_threadsafe(driver(), loop)
        return (
            self._track(future),
            output_queue,
            consumer_stopped,
            output_overflowed,
        )

    def request_shutdown(self) -> None:
        """Signal M365 closure without waiting; safe in the main quiesce phase."""
        with self._shutdown_lock:
            first_request = not self._shutdown.is_set()
            self._shutdown.set()
            if not first_request:
                return
            with self._active_lock:
                futures = list(self._active_futures)
            for future in futures:
                future.cancel()
            loop = self._loop
            shutdown = self._async_shutdown
            if loop is not None and loop.is_running():

                def signal_shutdown():
                    if shutdown is not None:
                        shutdown.set()
                    ws = self._ext_ws
                    if ws is not None and not ws.closed:
                        loop.create_task(
                            ws.close(code=1001, message=b"server shutdown")
                        )

                loop.call_soon_threadsafe(signal_shutdown)

    def begin_shutdown(self, timeout: float = 5.0) -> bool:
        """Request M365 closure and wait only for the caller's deadline."""
        self.request_shutdown()
        timeout = max(0.1, float(timeout))
        thread = self._thread
        if thread is not None and thread is not threading.current_thread():
            thread.join(timeout=timeout)
        stopped = thread is None or not thread.is_alive()
        if not stopped:
            _m365_log.error("M365 bridge thread did not exit within %.1fs", timeout)
        return stopped


M365_BROWSER_RUNTIME = M365BrowserRuntime()


def _m365_offload_large_tool_results(messages: list) -> tuple[list, list[dict]]:
    """Move oversized client tool results out of the inline prompt.

    A client tool result (the output of an MCP / IDE tool call such as a large
    read_file) is normally inlined verbatim into this turn's prompt via
    compose_turn_text -> build_tool_results_block, so its bytes count against
    M365 Copilot's context window. A couple of big results crowd out the user's
    actual request. When a result's flattened text exceeds
    M365_TOOL_RESULT_INLINE_MAX_BYTES it is OFFLOADED: the body becomes a text
    attachment (uploaded to SharePoint by the browser egress — the same FileUrl
    document-link path inline files use) and the tool message keeps only a short
    pointer telling Copilot to open that attachment for the full result.

    Returns (messages, attachments):
      * messages    — a shallow copy with ONLY the offloaded tool messages
                      rewritten (the caller's list and dicts are never mutated);
                      pass it to BOTH prepare() and _client_collect_attachments
                      so the pointer — not the body — is what gets composed.
      * attachments — kind=="file" attachment dicts (same shape as
                      _client_collect_attachments) for every offloaded result.

    Disabled (returns the input unchanged, empty attachments) when the threshold
    is 0. Results larger than M365_UPLOAD_MAX_BYTES cannot be uploaded, so they
    are left inline rather than silently dropped.
    """
    threshold = _m_ve_protocol_client_extract.M365_TOOL_RESULT_INLINE_MAX_BYTES
    if threshold <= 0 or not messages:
        return messages, []

    # Only results AFTER the last user turn are this turn's pending continuation
    # (mirrors ClientTurn.from_openai); earlier tool messages are history the
    # browser already owns and prepare() discards, so offloading them would
    # upload attachments no prompt ever references.
    last_user_idx = -1
    for i in range(len(messages) - 1, -1, -1):
        m = messages[i]
        if isinstance(m, dict) and str(m.get("role") or "").strip().lower() == "user":
            last_user_idx = i
            break

    # call_id -> function name, so a bare tool message (name omitted) can still
    # be labeled in the pointer / attachment filename.
    name_by_call_id: dict = {}
    for m in messages:
        if (
            isinstance(m, dict)
            and str(m.get("role") or "").strip().lower() == "assistant"
        ):
            for tc in m.get("tool_calls") or []:
                if isinstance(tc, dict):
                    cid = str(tc.get("id") or "").strip()
                    _tcfn = tc.get("function")
                    fn = _tcfn if isinstance(_tcfn, dict) else {}
                    nm = str(fn.get("name") or "").strip()
                    if cid and nm:
                        name_by_call_id[cid] = nm

    out = list(messages)
    attachments: list[dict] = []
    offloaded = 0
    for i in range(last_user_idx + 1, len(out)):
        m = out[i]
        if not isinstance(m, dict):
            continue
        if str(m.get("role") or "").strip().lower() not in ("tool", "function"):
            continue
        body = _content_to_text(m.get("content")).strip()
        if not body:
            continue
        size = len(body.encode("utf-8"))
        if size <= threshold:
            continue
        if size > M365_UPLOAD_MAX_BYTES:
            # Too big for the upload egress; keep it inline rather than drop it.
            _m365_attachment_debug(
                "tool-result-offload-skip",
                reason="exceeds_upload_limit",
                size=size,
            )
            continue
        cid = str(m.get("tool_call_id") or "").strip()
        name = str(m.get("name") or name_by_call_id.get(cid) or "").strip()
        offloaded += 1
        stub_id = (cid or uuid.uuid4().hex)[:12]
        base = _client_safe_filename(
            f"tool-result-{name or 'tool'}-{stub_id}",
            f"tool-result-{offloaded}",
        )
        filename = f"{base}.txt"
        data = body.encode("utf-8")
        attachments.append(
            {
                "kind": "file",
                "name": filename,
                "mimeType": "text/plain; charset=utf-8",
                "size": len(data),
                "data": base64.b64encode(data).decode("ascii"),
            }
        )
        pointer = (
            "[The full result of this tool call "
            + (f"({name}) " if name else "")
            + f"was {size} bytes — over the inline limit — so it was uploaded as "
            + f'the attachment "{filename}". Open that attached file to read the '
            + "complete result.]"
        )
        # Never mutate the caller's dict; rewrite only the copy held in `out`.
        rewritten = dict(m)
        rewritten["content"] = pointer
        out[i] = rewritten

    if not offloaded:
        return messages, []
    _m365_attachment_debug(
        "tool-result-offload",
        offloaded=offloaded,
        threshold=threshold,
        names=[a["name"] for a in attachments],
    )
    return out, attachments


async def _direct_m365_chat_response(
    model_name: str, body: dict, messages: list, stream_mode: bool
):
    if not _m_ve_protocol_client_extract.M365_ENTRY_URL:
        return JSONResponse(
            {
                "error": {
                    "message": "M365 backend is not configured; set M365_ENTRY_URL",
                    "type": "m365_not_configured",
                }
            },
            status_code=503,
        )
    # Seam #1: compose this turn via the unified relay. The relay now performs
    # the client-envelope handling for ALL browser models: prepare() detects the
    # client format and _client_extract_prompt unwraps <task> / strips inline
    # <file_content>/<environment_details>, so `prompt` is already clean here
    # (no more per-handler Cline parsing) and inline files are not duplicated
    # (once as prose, once as the SharePoint egress below). For m365
    # relay_prompt is True, so the client system message rides along as
    # <client_system_prompt> XML each turn; history is still stripped (Copilot
    # owns it). XiaoAI (source=='xiaoai') bypasses entirely (no prompt/tools).
    # supports_tools is True for the tool-capable m365 models,
    # so <tool_use_instructions> ARE injected and Seam #2 (below) is live;
    _m365_bypass = BrowserRelay.should_bypass(body)
    # Seam #3 (Harness bridge): when the model opted in via metadata and the
    # plugin endpoint is configured, bind this conversation to a Harness
    # session and — only while the per-model deepseek_harness_tools switch
    # (default False) is on — merge the agent-scoped Harness tool schemas
    # into the body the relay composes, so tool instructions AND the
    # transpiler's allowed_names cover them. With the switch off the bridge
    # still binds and mirrors, but injects nothing and owns no tool names.
    # Bind is content-free; the user-message mirror taps the FINAL prompt
    # below, after prepare(). Uses the ORIGINAL messages (the conversation
    # identity pre-dates the offload rewrite below).
    # Fail-open: a bridge outage leaves body/messages untouched and the turn
    # runs exactly as it did before the bridge existed.
    _harness: Optional[dict] = None
    if not _m365_bypass and _m_ve_gemini_common_models._harness_enabled(model_name):
        _harness = await _harness_begin(
            model_name, body, messages, M365_BROWSER_MODEL_TONES[model_name]
        )
        if _harness is not None and _harness["openai_tools"]:
            body = {
                **body,
                "tools": [*(body.get("tools") or []), *_harness["openai_tools"]],
            }
    # Offload oversized client tool results (big MCP read_file outputs, etc.) to
    # SharePoint attachments BEFORE composing the prompt, so a couple of large
    # results don't crowd the user's request out of Copilot's context window.
    # Runs on the same `messages` prepare() and _client_collect_attachments read,
    # so the inline prompt carries only a pointer while the body rides the
    # attachment egress. Skipped for bypass (XiaoAI) passthrough, which has no
    # tool results.
    _offloaded_tool_attachments: list[dict] = []
    if not _m365_bypass:
        messages, _offloaded_tool_attachments = _m365_offload_large_tool_results(
            messages
        )
    _m365_prepared = BROWSER_RELAY.prepare(
        model_name, body, messages, bypass=_m365_bypass
    )
    prompt = _m365_prepared.text
    _m365_attachment_debug(
        "prompt",
        source=str(body.get("source") or "unknown"),
        client_kind=_m365_prepared.client_kind,
        chars=len(prompt),
    )
    try:
        attachments = await _client_collect_attachments(messages)
    except Exception as exc:
        return JSONResponse(
            {"error": {"message": str(exc), "type": "m365_file_error"}},
            status_code=400,
        )

    # Image turns must contain only the actual user request plus any tool
    # instructions. Relaying the caller's system/developer prompt as
    # <client_system_prompt> pollutes M365 image-edit intent routing. Re-run the
    # normal relay preparation without those roles so all existing user/tool
    # handling remains unchanged while the client prompt is omitted.
    if any(str(item.get("kind") or "").lower() == "image" for item in attachments):
        image_messages = [
            item
            for item in messages
            if not (
                isinstance(item, dict)
                and str(item.get("role") or "").strip().lower()
                in ("system", "developer")
            )
        ]
        _m365_prepared = BROWSER_RELAY.prepare(
            model_name, body, image_messages, bypass=_m365_bypass
        )
        prompt = _m365_prepared.text
        _m365_attachment_debug(
            "image-client-prompt-suppressed",
            source=str(body.get("source") or "unknown"),
            client_kind=_m365_prepared.client_kind,
            chars=len(prompt),
        )

    # cline_mode comes from the final relay decision after image turns have had
    # their client system/developer prompt suppressed.
    cline_mode = _m365_prepared.client_kind == "cline"
    _m365_env = ClineEnvelope(cline_mode)
    # Snapshot the fresh user turn before offloaded tool-result attachments join
    # this list. Multimodal content is rebuilt from the original content slots,
    # so images remain between the same surrounding text instead of moving to
    # the end of the mirrored message.
    _mirror_user_content = _harness_ordered_user_content(
        _client_latest_user_message(messages), attachments
    )
    # Append the offloaded tool-result attachments (built above from oversized
    # MCP results) so they upload alongside the user's inline files and the
    # longer request-idle allowance below accounts for their bytes too.
    if _offloaded_tool_attachments:
        attachments = attachments + _offloaded_tool_attachments
    if not prompt and attachments:
        prompt = "Please analyze the attached content."
    if not prompt:
        return JSONResponse(
            {"error": f"No text or file provided for {model_name}"}, status_code=400
        )
    # Mirror the user turn NOW: `user_text` is the relay-extracted turn body —
    # the same text `prompt` carries between its transport framing (relayed
    # system prose, <tool_use_instructions> XML). Mirroring the body, not the
    # composed prompt, keeps the user bubble readable while staying
    # extractor-identical to what the model received. The user's inline images
    # ride the m365 attachment egress instead of the text, so they are
    # re-embedded here as markdown data URIs — the mirror records the user's
    # actual turn, the model keeps its native channel. Continuations mirror
    # nothing (stale text and already-mirrored images must not re-appear).
    if _harness is not None and _m365_prepared.fresh_user_turn:
        if _mirror_user_content:
            await _harness_user_message(_harness, model_name, _mirror_user_content)
    tone = M365_BROWSER_MODEL_TONES[model_name]
    m365_agent_config = dict(
        (BROWSER_MODEL_METADATA.get(model_name) or {}).get("m365_agent") or {}
    )
    request_idle_seconds = _m365_request_idle_seconds(attachments)
    # Whether Continue asked for reasoning to be surfaced. Mirrors the request
    # shape already parsed by the DeepSeek/chat_api paths. When enabled, the
    # progress-driven keepalives render one visible "思考中…" reasoning block;
    # when disabled they stay a silent SSE heartbeat (liveness only). Either way
    # the keepalive keeps the SSE deadline fresh through a long thinking period.
    _m365_thinking_config = body.get("thinking")
    reasoning_enabled = resolve_thinking_enabled_from_body(body, default=False)
    suppress_reasoning = (
        safe_normalize_reasoning_effort(body.get("reasoning_effort"))
        in DISABLED_REASONING_EFFORTS
    )
    # DEBUG: surface exactly what the client (Continue) sent for reasoning so it
    # is unambiguous whether the empty thinking block is because Continue never
    # asked for reasoning at all. Logs the raw presence/value of every reasoning
    # flag we honor, the resolved decision, and the full set of top-level body
    # keys (values omitted; only key names, so no prompt/content is leaked).
    # Unconditional INFO so it shows without flipping VE_M365_LOG_DEBUG; remove or gate
    # once the Continue-side reasoning toggle is confirmed working.
    _m365_log.debug(
        "[reasoning-req] model=%s enable_thinking=%r reasoning_effort=%r "
        "thinking=%r resolved_reasoning_enabled=%s body_keys=%s",
        model_name,
        body.get("enable_thinking"),
        body.get("reasoning_effort"),
        _m365_thinking_config,
        reasoning_enabled,
        sorted(body.keys()) if isinstance(body, dict) else type(body).__name__,
    )
    explicit_new = bool(body.get("new_conversation", False))
    requested = str(body.get("conversation_id") or "").strip()
    full_key, boot_key = _m365_conversation_key(tone, messages)
    has_history = _m365_has_prior_assistant_turn(messages)
    if explicit_new:
        # Brand-new client chat: drop any identity this chat's head may map to
        # so it cannot inherit an old ConversationId.
        with _M365_HTTP_CONVERSATION_LOCK:
            for _k in (full_key, boot_key):
                if _k:
                    _M365_CONV_BY_KEY.pop(_k, None)
        conversation_id = ""
    elif requested:
        conversation_id = requested
    elif has_history:
        # Continuation of an existing client chat: reuse the ConversationId
        # bound to this identity earlier (memory, then persisted if enabled).
        conversation_id = _m365_resolve_conversation(full_key, boot_key)
    else:
        # First turn of a client chat: always start a NEW M365 conversation
        # rather than reuse the last-used per-model id — the core fix for the
        # cross-chat reuse bug.
        conversation_id = ""

    resolved_existing = bool(conversation_id)
    if not conversation_id:
        conversation_id = str(uuid.uuid4())
        _m365_remember_conversation(
            conversation_id, full_key, boot_key, tone, has_history
        )

    def _remember_conversation(cid: str) -> None:
        _m365_remember_conversation(cid, full_key, boot_key, tone, has_history)

    _m365_log.debug(
        "[conv-resolve] tone=%s full=%s boot=%s explicit_new=%s requested=%s "
        "has_history=%s resolved=%s",
        tone,
        full_key or "-",
        boot_key,
        explicit_new,
        bool(requested),
        has_history,
        (conversation_id[:16] + "…")
        if resolved_existing
        else f"<new:{conversation_id[:8]}…>",
    )

    completion_id = f"chatcmpl-m365-{uuid.uuid4().hex}"
    created = int(time.time())

    _m365_attachment_debug(
        "dispatch",
        model=model_name,
        tone=tone,
        prompt_length=len(prompt),
        prompt_preview=prompt[:160],
        attachment_count=len(attachments),
        attachments=[
            {
                "name": x.get("name"),
                "size": x.get("size"),
                "mimeType": x.get("mimeType"),
            }
            for x in attachments
        ],
        conversation_reused=resolved_existing,
    )
    (
        future,
        event_queue,
        consumer_stopped,
        output_overflowed,
    ) = M365_BROWSER_RUNTIME.submit_chat_stream(
        prompt, conversation_id, tone, attachments, m365_agent_config
    )

    async def events():
        # Harness tool steps resubmit a follow-up prompt into the SAME M365
        # conversation, replacing the stream resources below; the single
        # consume loop then reads the new queue unchanged. nonlocal because the
        # names live on the enclosing handler (shared with the non-stream path).
        nonlocal future, event_queue, consumer_stopped, output_overflowed
        role_sent = False
        thinking_hint_sent = False
        # Seam #2 (tool interception). ACTIVE for supports_tools=True models:
        # new_transpiler() returns a transpiler, so the `_m365_tool_tp is not None`
        # guards below engage — the transpiler holds back a trailing ```tool```
        # block and surfaces it as OpenAI tool_calls at done. For supports_tools=
        # False models new_transpiler() returns None and every guard is skipped,
        # so that path is byte-identical to a plain chat turn. NOTE: when active
        # alongside cline_mode the Cline result envelope and the tool block
        # interact — the tool_call branch below intentionally emits NO envelope.
        _m365_tool_tp = _m365_prepared.new_transpiler()
        deadline = time.monotonic() + M365_FIRST_EVENT_TIMEOUT
        # Harness bridge per-turn state (all inert when _harness is None):
        # the actual M365 ConversationId for follow-up submits, the internal
        # tool-step counter, and the current step's visible text / reasoning
        # accumulators for the model-event mirror.
        _harness_step = 0
        _stream_cid = conversation_id
        _step_text: list = []
        _step_reasoning: list = []

        async def _harness_mirror_step(
            finish_reason: str, calls: Optional[list] = None
        ) -> None:
            if _harness is None:
                return
            await _harness_mirror_event(
                _harness,
                kind="step",
                text="".join(_step_text),
                reasoning="".join(_step_reasoning),
                tool_calls=calls,
                finish_reason=finish_reason,
            )
            _step_text.clear()
            _step_reasoning.clear()

        async def _harness_close(status: str) -> None:
            if _harness is not None:
                await _harness_finish(_harness, status)

        # [consumer trace] running total of answer characters actually yielded
        # into the SSE response toward Continue. Compare against the producer's
        # emitted_chars/best_digest: if they match, every byte left Python intact
        # and any loss is strictly downstream (SSE transport or Continue's
        # renderer). If the consumer total is short, loss happened between the
        # relay queue and this generator (e.g. output_queue overflow).
        trace_yielded_chars = 0
        trace_yielded_frames = 0
        trace_yielded_text = []

        def _log_consumer_summary(signal: str) -> None:
            if not VE_M365_LOG_RELAY_TRACE:
                return
            joined = "".join(trace_yielded_text)
            _m365_log.debug(
                "[relay-consumer] id=%s signal=%s yielded_chars=%d "
                "yielded_frames=%d yielded_digest=%s",
                completion_id,
                signal,
                trace_yielded_chars,
                trace_yielded_frames,
                _m365_trace_digest(joined),
            )

        try:
            while True:
                try:
                    event = await asyncio.to_thread(event_queue.get, True, 1.0)
                except queue.Empty:
                    if future.done():
                        terminal_error = ""
                        try:
                            future.result()
                        except concurrent.futures.CancelledError:
                            terminal_error = "M365 request was cancelled"
                        except Exception as exc:
                            terminal_error = str(exc)
                        if output_overflowed.is_set():
                            terminal_error = (
                                "M365 output buffer overflowed because the client "
                                "consumed the stream too slowly"
                            )
                        if terminal_error:
                            yield _chat_sse_data(
                                {
                                    "error": {
                                        "message": terminal_error,
                                        "type": "m365_error",
                                    }
                                }
                            )
                        await _harness_mirror_step(
                            "error" if terminal_error else "stop"
                        )
                        await _harness_close("error" if terminal_error else "completed")
                        yield _make_chat_finish_chunk(
                            prompt_id=completion_id,
                            created=created,
                            model_name=model_name,
                            finish_reason="stop",
                        )
                        yield _SSE_DONE_FRAME
                        return
                    if time.monotonic() >= deadline:
                        yield _chat_sse_data(
                            {
                                "error": {
                                    "message": "M365 stream timeout",
                                    "type": "m365_error",
                                }
                            }
                        )
                        future.cancel()
                        await _harness_close("error")
                        break
                    continue
                kind = event.get("type")
                if kind in {"delta", "reasoning", "conversation", "keepalive"}:
                    deadline = time.monotonic() + request_idle_seconds
                if kind == "keepalive":
                    # Liveness ping from a progress-only "thinking" period. The
                    # deadline was just refreshed above. Option A: surface one
                    # visible "思考中…" reasoning block when Continue asked for
                    # reasoning, then stay a silent SSE comment heartbeat; when
                    # reasoning is disabled, always a silent heartbeat. Never
                    # touches the answer (delta.content) channel.
                    if reasoning_enabled and not thinking_hint_sent:
                        thinking_hint_sent = True
                        yield _make_chat_reasoning_chunk(
                            prompt_id=completion_id,
                            created=created,
                            model_name=model_name,
                            text="思考中…",
                            include_role=not role_sent,
                        )
                        role_sent = True
                    else:
                        yield ": keepalive\n\n"
                    continue
                if kind == "conversation":
                    cid = str(event.get("conversation_id") or "")
                    if cid:
                        _stream_cid = cid
                        _remember_conversation(cid)
                    continue
                if kind == "reasoning":
                    if suppress_reasoning:
                        continue
                    content = str(event.get("content") or "")
                    if content:
                        if _harness is not None:
                            _step_reasoning.append(content)
                        yield _make_chat_reasoning_chunk(
                            prompt_id=completion_id,
                            created=created,
                            model_name=model_name,
                            text=content,
                            include_role=not role_sent,
                        )
                        role_sent = True
                    continue
                if kind == "delta":
                    content = str(event.get("content") or "")
                    if not content:
                        continue
                    if _m365_tool_tp is not None:
                        # Seam #2 (dormant unless supports_tools): only the text
                        # BEFORE a ```tool``` fence passes through as content; the
                        # fenced block is buffered and surfaced as tool_calls at
                        # done. No-op path is unreachable while tp is None.
                        content = "".join(_m365_tool_tp.push(content))
                        if not content:
                            continue
                    # defense-in-depth behind B. If the model ignores
                    # the no-wrap contract and emits its own attempt_completion/
                    # result tags, strip_envelope_tags() removes just those tags (holding back
                    # a tag split across chunks) so the transport still adds
                    # exactly one envelope. No-op passthrough when not cline.
                    content = _m365_env.strip_envelope_tags(content)
                    if not content:
                        # whole chunk was model envelope tag(s) or a held-back
                        # partial tag; nothing to yield this frame.
                        continue
                    if _harness is not None:
                        # Mirror accumulates the VISIBLE text only (transpiler
                        # passthrough, model envelope tags stripped) — exactly
                        # what Continue sees, before the transport's own
                        # envelope prefix is prepended below.
                        _step_text.append(content)
                    if VE_M365_LOG_RELAY_TRACE:
                        # Count the answer delta actually yielded (raw answer
                        # text, model envelope tags already stripped; the
                        # transport's own opening tag is added below and is not
                        # counted). Equals the producer's emitted_chars whenever
                        # the model did not self-wrap (the normal case).
                        trace_yielded_chars += len(content)
                        trace_yielded_frames += 1
                        trace_yielded_text.append(content)
                    content = _m365_env.open_prefix() + content
                    delta = {"content": content}
                    if not role_sent:
                        delta = {"role": "assistant", "content": content}
                        role_sent = True
                    yield _chat_sse_data(
                        {
                            "id": completion_id,
                            "object": "chat.completion.chunk",
                            "created": created,
                            "model": model_name,
                            "choices": [
                                {"index": 0, "delta": delta, "finish_reason": None}
                            ],
                        }
                    )
                elif kind == "done":
                    cid = str(event.get("conversation_id") or "")
                    if cid:
                        _stream_cid = cid
                        _remember_conversation(cid)
                    if _m365_tool_tp is not None:
                        # Seam #2 terminal (dormant while tp is None). A parsed
                        # ```tool``` block finishes the turn as OpenAI tool_calls
                        # instead of a normal stop; otherwise any held-back tail
                        # (no tool block) is flushed as a final content delta.
                        _m365_calls = _m365_tool_tp.finish_tool_calls()
                        if _m365_calls and _harness is not None:
                            # Seam #3 terminal: Harness-owned calls are executed
                            # by the plugin and NEVER reach Continue; the results
                            # go back into the same M365 conversation as a
                            # <tool_results> follow-up and the loop continues on
                            # the new stream. Client-owned calls in the same
                            # batch get a synthetic refusal result (the client
                            # executes its own tools on the next OpenAI turn, so
                            # a co-hosted call is asked to retry separately).
                            _h_calls, _c_calls = _harness_split_calls(
                                _m365_calls, _harness["names"]
                            )
                            if _h_calls:
                                await _harness_mirror_step(
                                    "tool_calls", calls=_m365_calls
                                )
                                if _harness_step >= VOICE_EDGE_HARNESS_MAX_STEPS:
                                    _m365_log.warning(
                                        "[harness] tool step limit %d reached; "
                                        "ending turn",
                                        VOICE_EDGE_HARNESS_MAX_STEPS,
                                    )
                                    _limit_note = (
                                        "\n[voice-edge] Harness tool step limit "
                                        f"({VOICE_EDGE_HARNESS_MAX_STEPS}) reached; "
                                        "stopping the internal tool loop."
                                    )
                                    yield _chat_sse_data(
                                        {
                                            "id": completion_id,
                                            "object": "chat.completion.chunk",
                                            "created": created,
                                            "model": model_name,
                                            "choices": [
                                                {
                                                    "index": 0,
                                                    "delta": (
                                                        {
                                                            "role": "assistant",
                                                            "content": _limit_note,
                                                        }
                                                        if not role_sent
                                                        else {"content": _limit_note}
                                                    ),
                                                    "finish_reason": None,
                                                }
                                            ],
                                        }
                                    )
                                    role_sent = True
                                    await _harness_close("max-steps")
                                    yield _chat_sse_data(
                                        {
                                            "id": completion_id,
                                            "object": "chat.completion.chunk",
                                            "created": created,
                                            "model": model_name,
                                            "choices": [
                                                {
                                                    "index": 0,
                                                    "delta": {},
                                                    "finish_reason": "stop",
                                                }
                                            ],
                                            "conversation_id": cid,
                                        }
                                    )
                                    yield _SSE_DONE_FRAME
                                    return
                                _harness_step += 1
                                _results = []
                                # Tool execution can legitimately run for up to
                                # VOICE_EDGE_HARNESS_TOOL_TIMEOUT. Keep the SSE
                                # connection active while preserving the existing
                                # serial execution and result ordering semantics.
                                for _c in _h_calls:
                                    _tool_task = asyncio.create_task(
                                        _harness_execute_tool(_harness, _c)
                                    )
                                    try:
                                        while not _tool_task.done():
                                            _done, _pending = await asyncio.wait(
                                                {_tool_task}, timeout=15.0
                                            )
                                            if not _done:
                                                yield ": keepalive\n\n"
                                        _results.append(await _tool_task)
                                    finally:
                                        if not _tool_task.done():
                                            _tool_task.cancel()
                                _results.extend(
                                    _harness_client_refusal(_c) for _c in _c_calls
                                )
                                _follow = build_tool_results_block(_results)
                                # Release the finished producer BEFORE swapping
                                # stream resources; its done event already
                                # arrived, so this never truncates output.
                                consumer_stopped.set()
                                (
                                    future,
                                    event_queue,
                                    consumer_stopped,
                                    output_overflowed,
                                ) = M365_BROWSER_RUNTIME.submit_chat_stream(
                                    _follow,
                                    _stream_cid or conversation_id,
                                    tone,
                                    [],
                                    m365_agent_config,
                                )
                                _m365_tool_tp = _m365_prepared.new_transpiler()
                                deadline = time.monotonic() + M365_FIRST_EVENT_TIMEOUT
                                continue
                        if _m365_calls:
                            # tool_call turn: no Cline envelope (future-proof for
                            # when m365 supports_tools is enabled).
                            _m365_close = _m365_env.suppress()
                            if _m365_close:
                                yield _chat_sse_data(
                                    {
                                        "id": completion_id,
                                        "object": "chat.completion.chunk",
                                        "created": created,
                                        "model": model_name,
                                        "choices": [
                                            {
                                                "index": 0,
                                                "delta": (
                                                    {
                                                        "role": "assistant",
                                                        "content": _m365_close,
                                                    }
                                                    if not role_sent
                                                    else {"content": _m365_close}
                                                ),
                                                "finish_reason": None,
                                            }
                                        ],
                                    }
                                )
                                role_sent = True
                            _tc = [
                                {
                                    "index": _i,
                                    "id": _c["id"],
                                    "type": "function",
                                    "function": {
                                        "name": _c["function"]["name"],
                                        "arguments": _c["function"]["arguments"],
                                    },
                                }
                                for _i, _c in enumerate(_m365_calls)
                            ]
                            yield _chat_sse_data(
                                {
                                    "id": completion_id,
                                    "object": "chat.completion.chunk",
                                    "created": created,
                                    "model": model_name,
                                    "choices": [
                                        {
                                            "index": 0,
                                            "delta": (
                                                {"role": "assistant", "tool_calls": _tc}
                                                if not role_sent
                                                else {"tool_calls": _tc}
                                            ),
                                            "finish_reason": None,
                                        }
                                    ],
                                }
                            )
                            yield _chat_sse_data(
                                {
                                    "id": completion_id,
                                    "object": "chat.completion.chunk",
                                    "created": created,
                                    "model": model_name,
                                    "choices": [
                                        {
                                            "index": 0,
                                            "delta": {},
                                            "finish_reason": "tool_calls",
                                        }
                                    ],
                                    "conversation_id": cid,
                                }
                            )
                            await _harness_mirror_step("tool_calls", calls=_m365_calls)
                            await _harness_close("tool_calls")
                            yield _SSE_DONE_FRAME
                            return
                        _resid = _m365_tool_tp.flush_pending()
                        # strip model envelope tags from the residual
                        # (symmetric with deepseek/delta path). Reachable now that
                        # supports_tools=True models run the transpiler.
                        _resid = _m365_env.strip_envelope_tags(_resid)
                        if _resid:
                            # The residual is client-visible output and belongs
                            # to the current mirrored model step as well.
                            _step_text.append(_resid)
                            yield _chat_sse_data(
                                {
                                    "id": completion_id,
                                    "object": "chat.completion.chunk",
                                    "created": created,
                                    "model": model_name,
                                    "choices": [
                                        {
                                            "index": 0,
                                            "delta": (
                                                {"role": "assistant", "content": _resid}
                                                if not role_sent
                                                else {"content": _resid}
                                            ),
                                            "finish_reason": None,
                                        }
                                    ],
                                }
                            )
                            role_sent = True
                    closing = _m365_env.closing()
                    if closing:
                        yield _chat_sse_data(
                            {
                                "id": completion_id,
                                "object": "chat.completion.chunk",
                                "created": created,
                                "model": model_name,
                                "choices": [
                                    {
                                        "index": 0,
                                        "delta": {
                                            "role": "assistant",
                                            "content": closing,
                                        }
                                        if not role_sent
                                        else {"content": closing},
                                        "finish_reason": None,
                                    }
                                ],
                            }
                        )
                        role_sent = True
                    await _harness_mirror_step("stop")
                    await _harness_close("completed")
                    yield _chat_sse_data(
                        {
                            "id": completion_id,
                            "object": "chat.completion.chunk",
                            "created": created,
                            "model": model_name,
                            "choices": [
                                {"index": 0, "delta": {}, "finish_reason": "stop"}
                            ],
                            "conversation_id": cid,
                        }
                    )
                    yield _SSE_DONE_FRAME
                    return
                elif kind == "error":
                    await _harness_mirror_step("error")
                    await _harness_close("error")
                    yield _chat_sse_data(
                        {
                            "error": {
                                "message": str(event.get("message") or "M365 error"),
                                "type": "m365_error",
                            }
                        }
                    )
                    return
        finally:
            # Single accounting point covering every exit path (done, error,
            # timeout, client disconnect). Emitting here guarantees the consumer
            # summary is always logged for comparison against the producer.
            _log_consumer_summary("stream-finally")
            consumer_stopped.set()
            if not future.done():
                future.cancel()

    if stream_mode:
        return StreamingResponse(
            events(),
            media_type="text/event-stream",
            headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"},
        )

    best = ""
    reasoning = ""
    conv = conversation_id
    # Harness bridge state for the non-streaming tool loop. The transpiler
    # runs ONLY when the bridge is active: legacy non-stream never parsed
    # tool blocks and returned the raw text (fence included), so when the
    # final step carries client-owned calls the RAW accumulation is returned
    # and that legacy shape survives byte-for-byte.
    _harness_step = 0
    _ns_tp = _m365_prepared.new_transpiler() if _harness is not None else None
    _visible_steps: list = []  # passthrough text of completed harness steps
    _step_visible: list = []  # passthrough text of the current step
    _step_reasoning: list = []  # current-step reasoning for the mirror
    _final_text: Optional[str] = None  # set when the bridge owns the content
    deadline = time.monotonic() + M365_FIRST_EVENT_TIMEOUT
    try:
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
                        await _harness_finish(_harness, "error")
                        return JSONResponse(
                            {"error": {"message": str(exc), "type": "m365_error"}},
                            status_code=502,
                        )
                    await _harness_finish(_harness, "completed")
                    break
                if time.monotonic() >= deadline:
                    future.cancel()
                    await _harness_finish(_harness, "error")
                    return JSONResponse(
                        {
                            "error": {
                                "message": "M365 stream timeout",
                                "type": "m365_error",
                            }
                        },
                        status_code=504,
                    )
                continue
            kind = event.get("type")
            if kind in {"delta", "reasoning", "conversation", "keepalive"}:
                deadline = time.monotonic() + request_idle_seconds
            if kind == "keepalive":
                # Non-streaming accumulates then returns JSON; a keepalive has no
                # text and only refreshes the deadline (handled above) so a long
                # progress-only thinking period does not time out here either.
                continue
            if kind == "conversation":
                cid = str(event.get("conversation_id") or "")
                if cid:
                    conv = cid
                    _remember_conversation(cid)
            elif kind == "reasoning":
                if not suppress_reasoning:
                    _reason_piece = str(event.get("content") or "")
                    reasoning += _reason_piece
                    if _harness is not None:
                        _step_reasoning.append(_reason_piece)
            elif kind == "delta":
                _piece = str(event.get("content") or "")
                best += _piece
                if _ns_tp is not None:
                    _passed = "".join(_ns_tp.push(_piece))
                    if _passed:
                        _step_visible.append(_passed)
            elif kind == "done":
                cid = str(event.get("conversation_id") or "")
                if cid:
                    conv = cid
                    _remember_conversation(cid)
                if _ns_tp is not None and _harness is not None:
                    _ns_calls = _ns_tp.finish_tool_calls()
                    _h_calls, _c_calls = (
                        _harness_split_calls(_ns_calls, _harness["names"])
                        if _ns_calls
                        else ([], [])
                    )
                    if _h_calls:
                        # Same contract as the streaming loop: Harness calls
                        # execute internally, client co-hosted calls get a
                        # synthetic refusal, results re-enter the SAME M365
                        # conversation as a <tool_results> follow-up.
                        await _harness_mirror_event(
                            _harness,
                            kind="step",
                            text="".join(_step_visible),
                            reasoning="".join(_step_reasoning),
                            tool_calls=_ns_calls,
                            finish_reason="tool_calls",
                        )
                        _visible_steps.append("".join(_step_visible))
                        _step_visible.clear()
                        _step_reasoning.clear()
                        if _harness_step >= VOICE_EDGE_HARNESS_MAX_STEPS:
                            _m365_log.warning(
                                "[harness] tool step limit %d reached; ending turn",
                                VOICE_EDGE_HARNESS_MAX_STEPS,
                            )
                            _final_text = "".join(_visible_steps) + (
                                "\n[voice-edge] Harness tool step limit "
                                f"({VOICE_EDGE_HARNESS_MAX_STEPS}) reached; "
                                "stopping the internal tool loop."
                            )
                            await _harness_finish(_harness, "max-steps")
                            break
                        _harness_step += 1
                        _results = [
                            await _harness_execute_tool(_harness, _c) for _c in _h_calls
                        ]
                        _results.extend(_harness_client_refusal(_c) for _c in _c_calls)
                        _follow = build_tool_results_block(_results)
                        consumer_stopped.set()
                        (
                            future,
                            event_queue,
                            consumer_stopped,
                            output_overflowed,
                        ) = M365_BROWSER_RUNTIME.submit_chat_stream(
                            _follow,
                            conv or conversation_id,
                            tone,
                            [],
                            m365_agent_config,
                        )
                        _ns_tp = _m365_prepared.new_transpiler()
                        best = ""
                        deadline = time.monotonic() + M365_FIRST_EVENT_TIMEOUT
                        continue
                    if _c_calls:
                        # Client-owned calls only: keep the LEGACY non-stream
                        # shape — the raw text, tool fence included.
                        _final_text = "".join(_visible_steps) + best
                        await _harness_mirror_event(
                            _harness,
                            kind="step",
                            text=best,
                            reasoning="".join(_step_reasoning),
                            tool_calls=_ns_calls,
                            finish_reason="tool_calls",
                        )
                        await _harness_finish(_harness, "tool_calls")
                        break
                    _resid = _ns_tp.flush_pending()
                    if _resid:
                        _step_visible.append(_resid)
                    _final_text = "".join(_visible_steps) + "".join(_step_visible)
                    await _harness_mirror_event(
                        _harness,
                        kind="step",
                        text="".join(_step_visible),
                        reasoning="".join(_step_reasoning),
                        finish_reason="stop",
                    )
                    await _harness_finish(_harness, "completed")
                break
            elif kind == "error":
                await _harness_finish(_harness, "error")
                return JSONResponse(
                    {
                        "error": {
                            "message": str(event.get("message") or "M365 error"),
                            "type": "m365_error",
                        }
                    },
                    status_code=502,
                )

        return JSONResponse(
            {
                "id": completion_id,
                "object": "chat.completion",
                "created": created,
                "model": model_name,
                "choices": [
                    {
                        "index": 0,
                        "message": {
                            "role": "assistant",
                            "content": _m365_env.wrap(
                                _final_text if _final_text is not None else best
                            ),
                            **({"reasoning_content": reasoning} if reasoning else {}),
                        },
                        "finish_reason": "stop",
                    }
                ],
                "usage": {
                    "prompt_tokens": 0,
                    "completion_tokens": 0,
                    "total_tokens": 0,
                },
                "conversation_id": conv,
            }
        )
    finally:
        consumer_stopped.set()
        if not future.done():
            future.cancel()


_ve_register_port_hook("m365_browser_runtime", lambda: M365_BROWSER_RUNTIME)

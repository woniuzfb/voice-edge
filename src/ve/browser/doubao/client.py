from __future__ import annotations
from ve.browser.doubao.engine import DoubaoStaleConversationError

from typing import (
    Any,
    AsyncGenerator,
    Optional,
    cast,
)
from starlette.responses import JSONResponse, StreamingResponse
import asyncio
import concurrent.futures
from dataclasses import dataclass, field
import hashlib
import json
import os
import queue
import random
import threading
import time
import urllib.parse
import uuid

import ve.browser.doubao.engine as _m_ve_browser_doubao_engine
from ve.browser.common import _browser_stored_conversation
from ve.browser.doubao.db import (
    DOUBAO_BASE_URL,
    DOUBAO_BROWSER_ENGINE,
    DOUBAO_BROWSER_POOL_SIZE,
    DOUBAO_DEFAULT_BOT_ID,
    DOUBAO_HTTP_MISSING_CONVERSATION_POLICY,
    DOUBAO_MAX_INFLIGHT,
    DOUBAO_REQUEST_TIMEOUT,
    DOUBAO_STREAM_FIRST_EVENT_TIMEOUT,
    DOUBAO_STREAM_IDLE_TIMEOUT,
    DOUBAO_STREAM_MAX_RETRIES,
    DOUBAO_STREAM_RETRY_BASE_DELAY,
    DOUBAO_STREAM_RETRY_MAX_DELAY,
    DoubaoAccount,
    DoubaoAccountPool,
    DoubaoConversationStore,
    DoubaoMemoryDB,
    _doubao_live_cookie_snapshot,
    _load_doubao_session_ids,
    _mask_doubao_session_id,
    _set_doubao_forced_ttwid,
    _set_doubao_live_cookie_snapshot,
)
from ve.browser.qwen import _install_playwright_loop_exception_handler
from ve.core.config import (
    SERVER_SHUTTING_DOWN,
    VE_DOUBAO_LOG_DEBUG,
    _doubao_log,
    _http_log,
)
from ve.local_llm.templates import _local_model_residency_snapshot
from ve.protocol.browser_relay import (
    BROWSER_RELAY,
    BrowserRelay,
    _browser_append_inline_files,
    _browser_attachments_egress_stub,
)
from ve.protocol.browser_state_store import (
    _browser_error_is_stale_conversation,
    _browser_state_remove_conversation_values,
    _browser_state_update,
)
from ve.protocol.client_extract import ClineEnvelope
from ve.protocol.sse import (
    _SSE_DONE_FRAME,
    _chat_sse_data,
    resolve_thinking_enabled_from_body,
)


@dataclass(slots=True)
class DoubaoSSEEvent:
    """解析后的 SSE 事件。"""

    event_type: str  # SSE_HEARTBEAT/SSE_ACK/FULL_MSG_NOTIFY/STREAM_MSG_NOTIFY/CHUNK_DELTA/STREAM_CHUNK/SSE_REPLY_END
    id: str = ""
    data: dict = field(default_factory=dict)


@dataclass(slots=True)
class DoubaoSessionMeta:
    """从 SSE 流中提取的会话元数据"""

    conversation_id: str = ""
    local_conversation_id: str = ""
    section_id: str = ""
    message_id: str = ""
    last_message_index: int = 0
    conversation_type: int = 0
    timeout_conf: dict = field(default_factory=dict)


@dataclass(slots=True)
class DoubaoStreamResult:
    """SSE 流解析最终结果"""

    text: str = ""  # 完整文本内容
    session_meta: DoubaoSessionMeta = field(default_factory=DoubaoSessionMeta)
    suggestions: list = field(default_factory=list)  # 推荐问题
    brief: str = ""  # 消息摘要
    error: Optional[str] = None  # 错误信息
    image_urls: list = field(default_factory=list)


def _merge_doubao_text(
    current: str,
    incoming: str,
    *,
    mode: str = "delta",
) -> tuple[str, str]:
    """Merge Doubao text without deleting legitimate repeated characters.

    ``delta`` is append-only and is used for STREAM_MSG_NOTIFY,
    CHUNK_DELTA, and STREAM_CHUNK text patches.  ``snapshot`` is reserved
    for fields explicitly documented as cumulative full-text snapshots.
    Arbitrary suffix/prefix overlap removal is intentionally forbidden:
    a boundary such as ``"2" + "2:54"`` must remain ``"22:54"``.
    """
    current = str(current or "")
    incoming = str(incoming or "")
    if not incoming:
        return current, ""
    if mode == "delta":
        return current + incoming, incoming
    if mode == "snapshot":
        if incoming == current:
            return current, ""
        if incoming.startswith(current):
            delta = incoming[len(current) :]
            return incoming, delta
        return incoming, incoming
    raise ValueError(f"Unknown Doubao text merge mode: {mode!r}")


class DoubaoSSEParser:
    """豆包 SSE 流解析器"""

    def __init__(self):
        self.result = DoubaoStreamResult()
        self._full_text = ""
        self._latest_tts_content = ""
        self._session_meta = DoubaoSessionMeta()
        self._text_sources_seen: set[str] = set()

    def _append_text(self, text: str, source: str):
        """Append one protocol-defined text delta without overlap guessing."""
        if not text:
            return
        self._text_sources_seen.add(str(source or "unknown"))
        self._full_text, _delta = _merge_doubao_text(
            self._full_text, text, mode="delta"
        )

    def parse_raw_sse(self, raw_body: str) -> DoubaoStreamResult:
        """解析完整的 SSE 响应文本"""
        events = self._split_sse_events(raw_body)

        _http_log.info(f"[SSE] Parsed {len(events)} events from {len(raw_body)} chars")
        if not events:
            # 诊断：raw_body 不像 SSE 格式
            if raw_body.strip().startswith("{"):
                _http_log.warning(
                    f"[SSE] raw_body 是 JSON 而非 SSE！preview: {raw_body[:300]}"
                )
            elif raw_body.strip().startswith("<"):
                _http_log.warning(
                    f"[SSE] raw_body 是 HTML 而非 SSE！preview: {raw_body[:300]}"
                )
            elif not raw_body.strip():
                _http_log.warning("[SSE] raw_body 为空！")
            else:
                _http_log.warning(f"[SSE] raw_body 格式异常！preview: {raw_body[:300]}")
        # # 打印事件类型摘要
        # evt_types = [e.event_type for e in events]
        # if evt_types:
        #     _doubao_log.debug(f"[SSE] Event types: {evt_types}")
        for evt in events:
            self._process_event(evt)

        # 兜底：当 content_block 路径只投递了部分文本时，依次尝试
        # SSE_REPLY_END 的 brief 和 patch_object=111 的 tts_content 快照
        best = self._full_text
        if self.result.brief and len(self.result.brief) > len(best):
            best = self.result.brief
        if self._latest_tts_content and len(self._latest_tts_content) > len(best):
            best = self._latest_tts_content
        self.result.text = best
        self.result.session_meta = self._session_meta
        return self.result

    def _split_sse_events(self, raw: str) -> list[DoubaoSSEEvent]:
        """将原始 SSE 文本拆分为事件列表"""
        events = []
        current_id = ""
        current_event = ""
        current_data = ""

        for line in raw.splitlines():
            line = line.strip()
            if not line:
                # 空行表示事件结束
                if current_event and current_data:
                    try:
                        data = (
                            json.loads(current_data)
                            if current_data and current_data != "{}"
                            else {}
                        )
                    except json.JSONDecodeError as exc:
                        data = {
                            "error_msg": "Invalid SSE JSON",
                            "raw_data": current_data[:2000],
                            "json_error": str(exc),
                        }
                        _doubao_log.error(
                            "[SSE] invalid JSON event=%s id=%s error=%s raw=%r",
                            current_event,
                            current_id,
                            exc,
                            current_data[:500],
                        )
                    events.append(
                        DoubaoSSEEvent(
                            event_type=current_event,
                            id=current_id,
                            data=data,
                        )
                    )
                current_id = ""
                current_event = ""
                current_data = ""
                continue

            if line.startswith("id:"):
                current_id = line[3:].strip()
            elif line.startswith("event:"):
                current_event = line[6:].strip()
            elif line.startswith("data:"):
                data_str = line[5:].strip()
                if current_data:
                    current_data += "\n" + data_str
                else:
                    current_data = data_str

        if current_event and current_data:
            try:
                data = json.loads(current_data) if current_data != "{}" else {}
            except json.JSONDecodeError as exc:
                data = {
                    "error_msg": "Invalid SSE JSON",
                    "raw_data": current_data[:2000],
                    "json_error": str(exc),
                }
                _doubao_log.error(
                    "[SSE] invalid trailing JSON event=%s id=%s error=%s raw=%r",
                    current_event,
                    current_id,
                    exc,
                    current_data[:500],
                )
            events.append(
                DoubaoSSEEvent(
                    event_type=current_event,
                    id=current_id,
                    data=data,
                )
            )
        return events

    def _process_event(self, evt: DoubaoSSEEvent):
        """处理单个 SSE 事件"""
        if evt.event_type == "SSE_HEARTBEAT":
            pass  # 心跳，忽略

        elif evt.event_type == "SSE_ACK":
            self._process_ack(evt.data)

        elif evt.event_type == "FULL_MSG_NOTIFY":
            self._process_full_msg(evt.data)

        elif evt.event_type == "STREAM_MSG_NOTIFY":
            self._process_stream_msg(evt.data)

        elif evt.event_type == "CHUNK_DELTA":
            self._process_chunk_delta(evt.data)

        elif evt.event_type == "STREAM_CHUNK":
            self._process_stream_chunk(evt.data)

        elif evt.event_type == "SSE_REPLY_END":
            self._process_reply_end(evt.data)

        elif evt.event_type == "STREAM_ERROR":
            error_msg = evt.data.get("error_msg", "Unknown error")
            self.result.error = error_msg
            _doubao_log.error(f"[SSE] STREAM_ERROR: {error_msg}")

    def _process_full_msg(self, data: dict):
        """Use the echoed user message as a conversation-cursor fallback."""
        message = data.get("message", {}) if isinstance(data, dict) else {}
        conv_id = str(message.get("conversation_id", "") or "")
        section_id = str(message.get("section_id", "") or "")
        if conv_id:
            self._session_meta.conversation_id = conv_id
        if section_id:
            self._session_meta.section_id = section_id
        index = message.get("index_in_conv")
        if index is not None:
            try:
                self._session_meta.last_message_index = max(
                    self._session_meta.last_message_index, int(index)
                )
            except (TypeError, ValueError):
                pass

    def _process_ack(self, data: dict):
        """处理 SSE_ACK 事件 - 提取会话元数据"""
        meta = data.get("ack_client_meta", {})
        conv_id = meta.get("conversation_id", "")
        if conv_id == "0":
            _http_log.warning(
                f"[SSE] ⚠️ conversation_id='0' — 会话创建可能失败！ack_client_meta={json.dumps(meta, ensure_ascii=False)[:500]}"
            )
        if not self._session_meta.conversation_id:
            self._session_meta.conversation_id = conv_id
        if not self._session_meta.section_id:
            self._session_meta.section_id = meta.get("section_id", "")
        self._session_meta.conversation_type = meta.get("conversation_type", 0)
        self._session_meta.local_conversation_id = meta.get("local_conversation_id", "")

        timeout = data.get("timeout_conf", {})
        if timeout:
            self._session_meta.timeout_conf = timeout

        # 提取用户消息 message_index
        query_list = data.get("query_list", [])
        if query_list:
            indexes = [
                q.get("message_index") for q in query_list if isinstance(q, dict)
            ]
            indexes = [
                int(v)
                for v in indexes
                if v is not None and (isinstance(v, int) or str(v).isdigit())
            ]
            if indexes:
                self._session_meta.last_message_index = max(
                    self._session_meta.last_message_index, max(indexes)
                )

    def _process_stream_msg(self, data: dict):
        """处理 STREAM_MSG_NOTIFY 事件 - 首个文本块 + 元数据"""
        meta = data.get("meta", {})
        if not self._session_meta.message_id:
            self._session_meta.message_id = meta.get("message_id", "")
        if not self._session_meta.section_id:
            self._session_meta.section_id = meta.get("section_id", "")

        # 提取机器人回复的 index_in_conv
        idx = meta.get("index_in_conv")
        if idx is not None:
            try:
                self._session_meta.last_message_index = max(
                    self._session_meta.last_message_index, int(idx)
                )
            except (TypeError, ValueError):
                pass

        # 提取首个文本块
        content = data.get("content", {})
        blocks = content.get("content_block", [])

        # 诊断：打印首个 STREAM_MSG_NOTIFY 的完整 content 结构
        if not DoubaoSSEParser._stream_msg_logged:
            DoubaoSSEParser._stream_msg_logged = True
            _http_log.info(
                f"[SSE] 首个 STREAM_MSG_NOTIFY content keys={list(content.keys())}"
            )
            _http_log.info(f"[SSE]   content_block 数量={len(blocks)}")
            for i, block in enumerate(blocks[:3]):
                block_type = block.get("block_type", 0)
                block_content = block.get("content", {})
                block_content_json = json.dumps(block_content, ensure_ascii=False)[:800]
                _http_log.info(
                    f"[SSE]   block[{i}]: block_type={block_type}, content={block_content_json}"
                )

        for block in blocks:
            if block.get("block_type") == 10000:
                text = block.get("content", {}).get("text_block", {}).get("text", "")
                if text:
                    self._full_text, _delta = _merge_doubao_text(
                        self._full_text, text, mode="delta"
                    )
                break

        # 检测文生图 Agent
        ext = content.get("ext", {})
        bot_state = ext.get("bot_state", "")
        if "Agent-Text2Image" in str(bot_state):
            _http_log.info("[SSE] Image generation agent detected")

    def _process_chunk_delta(self, data: dict):
        """处理 CHUNK_DELTA 事件 - 增量文本（最简洁路径）"""
        self._append_text(data.get("text", ""), "chunk_delta")

    _first_stream_chunk_logged = 0  # 类变量，控制诊断打印前N个
    _stream_msg_logged = False

    def _process_stream_chunk(self, data: dict):
        """处理 STREAM_CHUNK 事件 - 补丁更新"""
        patch_ops = data.get("patch_op", [])

        # 诊断：打印前3个 STREAM_CHUNK 的完整结构
        if DoubaoSSEParser._first_stream_chunk_logged < 3:
            DoubaoSSEParser._first_stream_chunk_logged += 1
            _http_log.info(
                f"[SSE] STREAM_CHUNK #{DoubaoSSEParser._first_stream_chunk_logged} data keys={list(data.keys())}"
            )
            for i, op in enumerate(patch_ops):
                po = op.get("patch_object", 0)
                pv = op.get("patch_value", {})
                pv_json = (
                    json.dumps(pv, ensure_ascii=False)
                    if isinstance(pv, dict)
                    else str(pv)[:500]
                )
                _http_log.info(
                    f"[SSE]   patch_op[{i}]: patch_object={po}, patch_value={pv_json[:1000]}"
                )

        for op in patch_ops:
            patch_object = op.get("patch_object", 0)

            if patch_object == 1:
                # content_block 更新（可能包含文本 block_type=10000 或文生图 block_type=2074）
                patches = op.get("patch_value", {}).get("content_block", [])
                for block in patches:
                    block_type = block.get("block_type", 0)
                    if block_type == 2074:
                        # 文生图 creation_block
                        self._extract_image_urls(block)
                    elif block_type == 10000:
                        # 文本块 — 提取增量文本
                        text = (
                            block.get("content", {})
                            .get("text_block", {})
                            .get("text", "")
                        )
                        self._append_text(text, "stream_chunk")
                    elif block_type == 10101:
                        # loading_block — 忽略
                        pass
                    else:
                        # 未知 block_type — 记录一次
                        _http_log.debug(
                            f"[SSE] 未知 block_type={block_type} in STREAM_CHUNK"
                        )

            elif patch_object == 3:
                # 完成标记
                pv = op.get("patch_value", {})
                # 可能包含 msg_finish_attr / answer_finish_attr
                msg_attr = pv.get("msg_finish_attr", {})
                if msg_attr and msg_attr.get("brief") and not self.result.brief:
                    self.result.brief = msg_attr["brief"]
                answer_attr = pv.get("answer_finish_attr", {})
                if answer_attr:
                    pass  # has_suggest 等信息

            elif patch_object == 102:
                # 增量文本（游客模式 / 部分场景的文本路径）
                # content 是 JSON 字符串：{"text": "你好", "text_tags": []}
                pv = op.get("patch_value", {})
                content_str = pv.get("content", "")
                if content_str:
                    try:
                        content_obj = (
                            json.loads(content_str)
                            if isinstance(content_str, str)
                            else content_str
                        )
                        self._append_text(content_obj.get("text", ""), "stream_chunk")
                    except (json.JSONDecodeError, AttributeError):
                        # 非标准 JSON，尝试直接取文本
                        if isinstance(content_str, str) and content_str:
                            self._append_text(content_str, "stream_chunk")

            elif patch_object == 50:
                # ext 元数据更新 - 可能包含建议
                ext = op.get("patch_value", {}).get("ext", {})
                sp_v2 = ext.get("sp_v2", "")
                if sp_v2:
                    try:
                        suggestions = json.loads(sp_v2)
                        if isinstance(suggestions, list):
                            self.result.suggestions = suggestions
                    except json.JSONDecodeError:
                        pass

            elif patch_object == 111:
                # tts_content：TTS 专用文本快照（渐进式替换，非增量）
                # 当 content_block 路径只投递了首字、后续文本走 tts_content 时，
                # 保留最长快照作为兜底文本来源
                tts = op.get("patch_value", {}).get("tts_content", "")
                if tts and len(tts) > len(self._latest_tts_content):
                    self._latest_tts_content = tts

    def _extract_image_urls(self, block: dict):
        """从 creation_block 提取图片 URL"""
        content = block.get("content", {})
        creation_block = content.get("creation_block", {})
        creations = creation_block.get("creations", [])
        for creation in creations:
            image = creation.get("image", {})
            # 优先取无水印原图
            url = image.get("image_ori_raw", {}).get("url", "")
            if not url:
                url = image.get("image_ori", {}).get("url", "")
            if not url:
                url = image.get("image_url", "")
            if url and url not in self.result.image_urls:
                self.result.image_urls.append(url)

    def _process_reply_end(self, data: dict):
        """处理 SSE_REPLY_END 事件"""
        end_type = data.get("end_type", 0)

        if end_type == 1:
            # 消息完成 - 提取 brief
            msg_attr = data.get("msg_finish_attr", {})
            self.result.brief = msg_attr.get("brief", "")

        elif end_type == 2:
            # 回答完成；当前无需额外提取字段。
            pass


class DoubaoHTTPError(RuntimeError):
    def __init__(self, status: int, body: str = ""):
        self.status = int(status or 0)
        self.body = str(body or "")[:2000]
        super().__init__(f"Doubao returned HTTP {self.status}")


class DoubaoClient:
    """豆包聊天客户端，串联引擎+账号池+会话管理+SSE 解析。"""

    def __init__(
        self,
        engine: _m_ve_browser_doubao_engine.DoubaoBrowserEngine,
        account_pool: DoubaoAccountPool,
    ):
        self.engine = engine
        self.account_pool = account_pool
        self.session_store = DoubaoConversationStore()

    async def chat(
        self,
        text: str,
        bot_id: str = "",
        conversation_id: str = "",
        exclude_accounts: set | None = None,
        *,
        enable_thinking: bool = False,
    ) -> tuple[DoubaoStreamResult, Optional[DoubaoAccount], str]:
        """非流式聊天，返回 (DoubaoStreamResult, DoubaoAccount, session_id)。

        内部会自动管理会话状态：新会话创建、SSE 解析后更新。
        """
        bot_id = bot_id or DOUBAO_DEFAULT_BOT_ID
        session = self.session_store.get_or_create_session(bot_id, conversation_id)
        if session.account_sessionid:
            acc = await self.account_pool.acquire_wait_for_sessionid(
                session.account_sessionid, 60
            )
        else:
            acc = await self.account_pool.acquire_wait(
                wait_seconds=60, exclude=exclude_accounts
            )
        if not acc:
            return (
                DoubaoStreamResult(error="No available account for this conversation"),
                None,
                session.session_id,
            )
        if not session.account_sessionid:
            session.account_sessionid = acc.sessionid

        await self.account_pool.pace_request(acc)

        try:
            # 构建请求 payload
            if enable_thinking:
                payload = self.session_store.build_full_payload(
                    session.session_id, text, enable_thinking=True
                )
            else:
                payload = self.session_store.build_full_payload(
                    session.session_id, text
                )
            body_str = json.dumps(payload, ensure_ascii=False)

            _doubao_log.debug(
                f"[Client] chat request: session={session.session_id[:8]}... "
                f"bot_id={bot_id} is_new={not conversation_id} "
                f"account={acc.name}"
            )

            # 通过浏览器引擎执行请求
            result = None
            async for res in self.engine.fetch_chat(
                sessionid=acc.sessionid,
                request_body=body_str,
                conversation_id=conversation_id,
            ):
                result = res
                break  # fetch_chat yield 一次

            if not result:
                self.account_pool.release(acc)
                return (
                    DoubaoStreamResult(error="Empty response from engine"),
                    acc,
                    session.session_id,
                )

            if result.get("status", 0) != 200:
                error_body = result.get("body", "Unknown error")
                # 检测账号失效
                if (
                    "session" in str(error_body).lower()
                    and "expired" in str(error_body).lower()
                ):
                    self.account_pool.mark_invalid(
                        acc, reason="session_expired", error_message=error_body[:200]
                    )
                elif (
                    "rate" in str(error_body).lower()
                    or "limit" in str(error_body).lower()
                ):
                    self.account_pool.mark_rate_limited(
                        acc, error_message=error_body[:200]
                    )
                else:
                    # 非账号问题的上游错误（如浏览器引擎未启动），不标记 invalid
                    _doubao_log.warning(
                        f"[Client] upstream error (not marking invalid): {error_body[:200]}"
                    )
                self.account_pool.release(acc)
                return (
                    DoubaoStreamResult(
                        error=str(
                            DoubaoHTTPError(int(result.get("status") or 0), error_body)
                        )
                    ),
                    acc,
                    session.session_id,
                )

            # 解析 SSE 响应
            raw_body = result.get("body", "")
            _doubao_log.debug(
                f"[Client] raw_body length={len(raw_body)}, preview={raw_body[:300]!r}"
            )
            parser = DoubaoSSEParser()
            stream_result = parser.parse_raw_sse(raw_body)
            _http_log.info(
                f"[Client] SSE parsed: text_len={len(stream_result.text)}, "
                f"error={stream_result.error}, "
                f"conv_id={stream_result.session_meta.conversation_id[:12] if stream_result.session_meta.conversation_id else 'N/A'}"
            )

            if not stream_result.text and not stream_result.error:
                _http_log.warning(
                    f"[Client] ⚠️ SSE 解析成功但文本为空！raw_body 前 500 字符:\n{raw_body[:500]}"
                )

            if stream_result.error:
                # 检测常见错误码
                err = stream_result.error
                if "conversation id is 0" in err:
                    _doubao_log.error(
                        "[Client] conversation id is 0 — 可能缺少 local_conversation_id"
                    )
                elif "invalid param" in err:
                    _doubao_log.error("[Client] invalid param — 请求体格式可能有误")
                # SSE 解析错误可能是请求格式问题，不一定是账号问题
                _http_log.warning(
                    f"[Client] SSE parse error (not marking invalid): {err[:200]}"
                )
                self.account_pool.release(acc)
                return stream_result, acc, session.session_id

            # 更新会话状态
            meta = stream_result.session_meta
            self.session_store.update_from_sse(
                session.session_id,
                conversation_id=meta.conversation_id or None,
                section_id=meta.section_id or None,
                message_index=meta.last_message_index
                if meta.last_message_index
                else None,
            )
            self.session_store.increment_turn(session.session_id)

            # 标记账号成功 + 释放
            self.account_pool.mark_success(acc)
            self.account_pool.release(acc)

            _doubao_log.debug(
                f"[Client] chat complete: conv_id={meta.conversation_id[:12] if meta.conversation_id else 'N/A'}... "
                f"text_len={len(stream_result.text)} session={session.session_id[:8]}..."
            )

            return stream_result, acc, session.session_id

        except Exception as e:
            _doubao_log.error(f"[Client] chat exception: {e}")
            self.account_pool.release(acc)
            return DoubaoStreamResult(error=str(e)), acc, session.session_id

    @staticmethod
    def _classify_stream_exception(exc: Exception) -> tuple[str, bool]:
        message = str(exc).lower()
        if isinstance(exc, (asyncio.TimeoutError, TimeoutError)):
            return "doubao_timeout", True
        if isinstance(exc, DoubaoStaleConversationError):
            # Non-retryable at this layer on purpose: recovery is performed
            # by the HTTP adapter (clear stored id + fresh conversation),
            # not by blindly replaying against the same stale id.
            return "doubao_stale_conversation", False
        if isinstance(exc, DoubaoHTTPError):
            if exc.status in {408, 425, 429}:
                return "doubao_retryable_http", True
            if exc.status in {500, 502, 503, 504}:
                return "doubao_upstream_error", True
            if exc.status in {401, 403}:
                return "doubao_auth_error", False
            return "doubao_http_error", False
        if "sessionid" in message or "cookie" in message:
            return "doubao_configuration_error", False
        if "browser device context incomplete" in message:
            return "doubao_browser_identity_error", False
        if "browser backend" in message or "failed to start" in message:
            return "doubao_browser_startup_error", False
        return "doubao_internal_error", False

    async def chat_stream(
        self,
        text: str,
        bot_id: str = "",
        conversation_id: str = "",
        exclude_accounts: set | None = None,
        *,
        enable_thinking: bool = False,
    ) -> AsyncGenerator[dict, None]:
        bot_id = bot_id or DOUBAO_DEFAULT_BOT_ID
        session = self.session_store.get_or_create_session(bot_id, conversation_id)
        if session.account_sessionid:
            acc = await self.account_pool.acquire_wait_for_sessionid(
                session.account_sessionid, 60
            )
        else:
            acc = await self.account_pool.acquire_wait(
                wait_seconds=60, exclude=exclude_accounts
            )
        if not acc:
            bound_acc = None
            if session.account_sessionid:
                bound_acc = next(
                    (
                        item
                        for item in self.account_pool.accounts
                        if item.sessionid == session.account_sessionid
                    ),
                    None,
                )
            if bound_acc is not None and bound_acc.verification_required:
                yield {
                    "type": "error",
                    "message": (
                        "The account bound to this Doubao conversation requires "
                        "web verification; automatic retries are paused."
                    ),
                    "error_type": "doubao_verification_required",
                    "code": 710022004,
                    "retryable": False,
                }
            else:
                yield {
                    "type": "error",
                    "message": "No available account for this conversation",
                    "error_type": "doubao_account_unavailable",
                    "retryable": True,
                }
            return
        if not session.account_sessionid:
            session.account_sessionid = acc.sessionid
        await self.account_pool.pace_request(acc)

        _doubao_log.debug(
            "[Debug] chat_stream acquired account=%s session=%s "
            "requested_conv=%s effective_conv=%s text_chars=%d",
            _mask_doubao_session_id(acc.sessionid),
            session.session_id[:12],
            str(conversation_id or "")[:16] or "new",
            str(session.conversation_id or "")[:16] or "new",
            len(text),
        )

        yield {"type": "meta", "session_id": session.session_id, "acc": acc}
        if enable_thinking:
            payload = self.session_store.build_full_payload(
                session.session_id, text, enable_thinking=True
            )
        else:
            payload = self.session_store.build_full_payload(session.session_id, text)
        payload_meta = payload.get("client_meta", {})
        payload_index = payload_meta.get("last_message_index")
        if session.conversation_id and payload_index != session.last_message_index:
            raise RuntimeError(
                "Doubao cursor payload invariant failed: "
                f"payload={payload_index!r} stored={session.last_message_index!r}"
            )

        _doubao_log.debug(
            "[Debug] payload keys=%s local_conv=%s section=%s "
            "message_index=%s stored_message_index=%s cursor_match=%s",
            sorted(payload.keys()),
            payload_meta.get("local_conversation_id"),
            payload_meta.get("last_section_id"),
            payload_index,
            session.last_message_index,
            (not session.conversation_id)
            or payload_index == session.last_message_index,
        )

        status = None

        async def raw_chunks():
            nonlocal status
            async for item in self.engine.fetch_chat_stream(
                sessionid=acc.sessionid,
                request_body=json.dumps(payload, ensure_ascii=False),
                conversation_id=session.conversation_id,
            ):
                kind = item.get("type")
                if kind == "meta":
                    status = int(item.get("status", 0))
                elif kind == "chunk":
                    yield str(item.get("data", ""))
                elif kind == "error":
                    raise DoubaoHTTPError(
                        int(item.get("status", status or 0)),
                        str(item.get("data", "Doubao stream error")),
                    )

        try:
            async for event in self._stream_sse(raw_chunks(), session.session_id, acc):
                yield event
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            error_type, retryable = self._classify_stream_exception(exc)
            error_event = {
                "type": "error",
                "message": str(exc),
                "error_type": error_type,
                "retryable": retryable,
            }
            if isinstance(exc, DoubaoStaleConversationError):
                # Deterministic signal for the HTTP recovery gate, so it does
                # not depend on fragile message/marker string matching.
                error_event["stale_conversation"] = True
            yield error_event
        finally:
            # Account inflight ownership lives here and nowhere else in the
            # streaming stack.  This guarantees exactly one release on normal
            # completion, upstream error, consumer cancellation, or generator close.
            self.account_pool.release(acc)

    async def _stream_sse(
        self,
        raw_body: str | AsyncGenerator[str, Any],
        session_id: str,
        acc: DoubaoAccount,
    ):
        """逐事件解析 SSE 并 yield 增量文本。"""
        parser = DoubaoSSEParser()

        async def iter_events():
            if isinstance(raw_body, str):
                for parsed in parser._split_sse_events(raw_body):
                    yield parsed
                return

            pending = ""
            async for raw_chunk in raw_body:
                pending += raw_chunk
                while "\n\n" in pending:
                    packet, pending = pending.split("\n\n", 1)
                    for parsed in parser._split_sse_events(packet + "\n\n"):
                        yield parsed
            if pending.strip():
                for parsed in parser._split_sse_events(pending):
                    yield parsed

        full_text = ""
        final_brief = ""
        latest_tts_content = ""
        saw_terminal_end = False
        stored_session = self.session_store.get_session(session_id)
        cursor_previous = (
            stored_session.last_message_index if stored_session is not None else 0
        )
        cursor_ack_query_max = None
        cursor_full_msg_max = None
        cursor_stream_msg_max = None
        text_sources_seen: set[str] = set()

        def normalized_index(value):
            try:
                return int(value) if value is not None else None
            except (TypeError, ValueError):
                return None

        async def emit_text(text: str, source: str):
            nonlocal full_text
            text = str(text or "")
            if not text:
                return
            text_sources_seen.add(source)
            full_text, delta = _merge_doubao_text(full_text, text, mode="delta")
            if delta:
                yield {"type": "delta", "content": delta}

        # 显式持有 generator 引用，确保 break/return 时能通过 finally 关闭整条链，
        # 否则 fetch_chat_stream 的 finally（归还 page 到池）不会执行。
        events_gen = iter_events()
        try:
            async for evt in events_gen:
                if evt.event_type == "SSE_HEARTBEAT":
                    continue

                if evt.event_type == "SSE_ACK":
                    meta = evt.data.get("ack_client_meta", {})
                    conv_id = meta.get("conversation_id", "")
                    section_id = meta.get("section_id", "")
                    query_list = evt.data.get("query_list", []) or []
                    query_indexes = [
                        q.get("message_index")
                        for q in query_list
                        if isinstance(q, dict)
                    ]
                    query_indexes = [
                        int(v)
                        for v in query_indexes
                        if v is not None and (isinstance(v, int) or str(v).isdigit())
                    ]
                    ack_index = max(query_indexes) if query_indexes else None
                    if ack_index is not None:
                        cursor_ack_query_max = (
                            ack_index
                            if cursor_ack_query_max is None
                            else max(cursor_ack_query_max, ack_index)
                        )
                    self.session_store.update_from_sse(
                        session_id,
                        conversation_id=conv_id or None,
                        section_id=section_id or None,
                        message_index=ack_index,
                    )
                    if conv_id:
                        yield {"type": "conversation", "conversation_id": conv_id}
                    continue

                if evt.event_type == "FULL_MSG_NOTIFY":
                    message = evt.data.get("message", {})
                    full_index = normalized_index(message.get("index_in_conv"))
                    if full_index is not None:
                        cursor_full_msg_max = (
                            full_index
                            if cursor_full_msg_max is None
                            else max(cursor_full_msg_max, full_index)
                        )
                    self.session_store.update_from_sse(
                        session_id,
                        conversation_id=message.get("conversation_id") or None,
                        section_id=message.get("section_id") or None,
                        message_index=full_index,
                    )
                    continue

                if evt.event_type == "STREAM_MSG_NOTIFY":
                    meta = evt.data.get("meta", {})
                    stream_index = normalized_index(meta.get("index_in_conv"))
                    if stream_index is not None:
                        cursor_stream_msg_max = (
                            stream_index
                            if cursor_stream_msg_max is None
                            else max(cursor_stream_msg_max, stream_index)
                        )
                    self.session_store.update_from_sse(
                        session_id,
                        conversation_id=meta.get("conversation_id") or None,
                        section_id=meta.get("section_id") or None,
                        message_index=stream_index,
                    )
                    content = evt.data.get("content", {})
                    for block in content.get("content_block", []):
                        if block.get("block_type") == 10000:
                            text = (
                                block.get("content", {})
                                .get("text_block", {})
                                .get("text", "")
                            )
                            async for output in emit_text(text, "stream_msg_notify"):
                                yield output
                            break
                    continue

                if evt.event_type == "CHUNK_DELTA":
                    async for output in emit_text(
                        evt.data.get("text", ""), "chunk_delta"
                    ):
                        yield output
                    continue

                if evt.event_type == "STREAM_CHUNK":
                    for op in evt.data.get("patch_op", []):
                        patch_object = op.get("patch_object", 0)
                        if patch_object == 1:
                            for block in op.get("patch_value", {}).get(
                                "content_block", []
                            ):
                                block_type = block.get("block_type", 0)
                                if block_type == 2074:
                                    for url in self._extract_image_urls(block):
                                        yield {"type": "image", "url": url}
                                elif block_type == 10000:
                                    text = (
                                        block.get("content", {})
                                        .get("text_block", {})
                                        .get("text", "")
                                    )
                                    async for output in emit_text(
                                        text, "stream_chunk_content"
                                    ):
                                        yield output
                        elif patch_object == 102:
                            content_value = op.get("patch_value", {}).get("content", "")
                            try:
                                obj = (
                                    json.loads(content_value)
                                    if isinstance(content_value, str)
                                    else content_value
                                )
                                text = (
                                    obj.get("text", "") if isinstance(obj, dict) else ""
                                )
                            except json.JSONDecodeError:
                                text = ""
                            async for output in emit_text(text, "stream_chunk_102"):
                                yield output
                        elif patch_object == 50:
                            sp_v2 = (
                                op.get("patch_value", {})
                                .get("ext", {})
                                .get("sp_v2", "")
                            )
                            if sp_v2:
                                try:
                                    items = json.loads(sp_v2)
                                    if isinstance(items, list):
                                        yield {"type": "suggestion", "items": items}
                                except json.JSONDecodeError:
                                    pass
                        elif patch_object == 111:
                            # tts_content：TTS 专用文本快照（渐进式替换）
                            # content_block 路径可能只投递首字，保留最长快照作兜底
                            tts = op.get("patch_value", {}).get("tts_content", "")
                            if tts and len(tts) > len(latest_tts_content):
                                latest_tts_content = tts
                    continue

                if evt.event_type == "SSE_REPLY_END":
                    end_type = int(evt.data.get("end_type", 0) or 0)
                    if end_type == 1:
                        final_brief = str(
                            evt.data.get("msg_finish_attr", {}).get("brief", "") or ""
                        )
                        if (
                            VE_DOUBAO_LOG_DEBUG
                            and final_brief
                            and full_text
                            and final_brief.replace("\n", "")
                            != full_text.replace("\n", "")
                        ):
                            _http_log.debug(
                                "[SSE] streamed text differs from final brief: stream=%r brief=%r",
                                full_text,
                                final_brief,
                            )
                    elif end_type == 3:
                        saw_terminal_end = True
                        cursor_session = self.session_store.get_session(session_id)
                        stored_index = (
                            cursor_session.last_message_index
                            if cursor_session is not None
                            else None
                        )
                        observed_values = [
                            value
                            for value in (
                                cursor_ack_query_max,
                                cursor_full_msg_max,
                                cursor_stream_msg_max,
                            )
                            if value is not None
                        ]
                        observed_max = max(observed_values) if observed_values else None

                        _doubao_log.debug(
                            "[Debug] Doubao cursor update session=%s previous=%s "
                            "ack_query_max=%s full_msg_max=%s stream_msg_max=%s "
                            "observed_max=%s stored=%s text_sources=%s",
                            session_id[:12],
                            cursor_previous,
                            cursor_ack_query_max,
                            cursor_full_msg_max,
                            cursor_stream_msg_max,
                            observed_max,
                            stored_index,
                            sorted(text_sources_seen),
                        )

                        if (
                            observed_max is not None
                            and stored_index is not None
                            and stored_index < observed_max
                        ):
                            raise RuntimeError(
                                "Doubao cursor invariant failed: "
                                f"observed_max={observed_max} stored={stored_index}"
                            )
                        break
                    continue

                if evt.event_type == "STREAM_ERROR":
                    error_msg = str(
                        evt.data.get("error_msg")
                        or evt.data.get("message")
                        or evt.data.get("msg")
                        or "Unknown SSE error"
                    )
                    error_code = evt.data.get("error_code")
                    extra = (
                        evt.data.get("extra", {}) if isinstance(evt.data, dict) else {}
                    )
                    decision_raw = (
                        extra.get("decision", "") if isinstance(extra, dict) else ""
                    )
                    try:
                        decision = (
                            json.loads(decision_raw)
                            if isinstance(decision_raw, str)
                            else decision_raw
                        )
                    except json.JSONDecodeError:
                        decision = {}
                    decision = decision if isinstance(decision, dict) else {}
                    # Never log or return the opaque verification challenge detail.
                    # Keep only bounded, non-secret routing metadata useful for diagnosis.
                    safe_error = {
                        "error_code": error_code,
                        "error_msg": error_msg,
                        "extra": {
                            "ack": extra.get("ack")
                            if isinstance(extra, dict)
                            else None,
                            "decision": {
                                key: decision.get(key)
                                for key in (
                                    "code",
                                    "from",
                                    "type",
                                    "region",
                                    "subtype",
                                    "verify_scene",
                                    "log_id",
                                )
                                if decision.get(key) is not None
                            },
                        },
                    }
                    safe_details = json.dumps(
                        safe_error, ensure_ascii=False, default=str
                    )[:2000]
                    verification_required = bool(
                        int(error_code or 0) == 710022004
                        and isinstance(decision, dict)
                        and decision.get("type") == "verify"
                    )
                    log_method = (
                        _doubao_log.warning
                        if verification_required
                        else _doubao_log.error
                    )
                    log_method(
                        "[SSE] STREAM_ERROR id=%s code=%s message=%s details=%s",
                        evt.id,
                        error_code,
                        error_msg,
                        safe_details,
                    )
                    if verification_required:
                        self.account_pool.mark_verification_required(acc, error_msg)
                        public_message = (
                            "Doubao web verification is required for this automated browser "
                            "session. Automatic retries are paused; use the normal Doubao web "
                            "flow or an official API before retrying."
                        )
                        error_type = "doubao_verification_required"
                    else:
                        acc.last_error = error_msg[:200]
                        acc.consecutive_failures += 1
                        public_message = error_msg
                        error_type = "doubao_error"
                    yield {
                        "type": "error",
                        "message": public_message,
                        "error_type": error_type,
                        "code": error_code,
                        "retryable": False if verification_required else None,
                        "details": safe_details if VE_DOUBAO_LOG_DEBUG else None,
                    }
                    return
        finally:
            # 关闭 iter_events → raw_chunks → fetch_chat_stream 整条链，
            # 确保 fetch_chat_stream 的 finally 块执行（归还 page 到池）。
            # aclose() 对已耗尽的 generator 是 no-op，安全调用。
            # 用嵌套 finally 隔离异常：events_gen.aclose() 失败不能阻止 raw_body.aclose()
            try:
                await events_gen.aclose()
            finally:
                if not isinstance(raw_body, str):
                    await raw_body.aclose()

        # 兜底：content_block 路径可能只投递了部分文本，依次尝试 brief 和 tts_content。
        # 仅当兜底文本以已流式文本为前缀时补发剩余部分，避免内容重复。
        for fallback in (final_brief, latest_tts_content):
            if fallback and len(fallback) > len(full_text):
                if not full_text or fallback.startswith(full_text):
                    delta = fallback[len(full_text) :]
                    full_text = fallback
                    yield {"type": "delta", "content": delta}
                    break
        if not saw_terminal_end:
            error_type = (
                "doubao_partial_stream_end" if full_text else "doubao_truncated_stream"
            )
            yield {
                "type": "error",
                "error_type": error_type,
                "retryable": not bool(full_text),
                "partial": bool(full_text),
                "message": "Doubao stream ended without a terminal provider event",
            }
            return
        self.session_store.increment_turn(session_id)
        self.account_pool.mark_success(acc)
        # Note: account release is handled by chat_stream's finally block (single owner)
        yield {"type": "done"}

    @staticmethod
    def _extract_image_urls(block: dict) -> list[str]:
        """从 creation_block 提取图片 URL"""
        urls = []
        content = block.get("content", {})
        creation_block = content.get("creation_block", {})
        creations = creation_block.get("creations", [])
        for creation in creations:
            image = creation.get("image", {})
            url = image.get("image_ori_raw", {}).get("url", "")
            if not url:
                url = image.get("image_ori", {}).get("url", "")
            if not url:
                url = image.get("image_url", "")
            if url and url not in urls:
                urls.append(url)
        return urls

    async def chat_with_retry(
        self,
        text: str,
        bot_id: str = "",
        conversation_id: str = "",
        max_retries: int | None = None,
        *,
        enable_thinking: bool = False,
    ) -> tuple[DoubaoStreamResult, Optional[DoubaoAccount], str]:
        """带重试的聊天（非流式）。"""
        max_retries = max(1, int(max_retries or DOUBAO_STREAM_MAX_RETRIES))
        exclude = set()

        for attempt in range(max_retries):
            if enable_thinking:
                result, acc, session_id = await self.chat(
                    text=text,
                    bot_id=bot_id,
                    conversation_id=conversation_id,
                    exclude_accounts=exclude,
                    enable_thinking=True,
                )
            else:
                result, acc, session_id = await self.chat(
                    text=text,
                    bot_id=bot_id,
                    conversation_id=conversation_id,
                    exclude_accounts=exclude,
                )

            if not result.error:
                return result, acc, session_id

            if acc:
                exclude.add(acc.sessionid)

            _doubao_log.warning(
                f"[Client] retry {attempt + 1}/{max_retries}: "
                f"error={result.error[:100]}"
            )
            await asyncio.sleep(0.5)

        return result, acc, session_id

    async def stream_with_retry(
        self,
        text: str,
        bot_id: str = "",
        conversation_id: str = "",
        max_retries: int | None = None,
        *,
        enable_thinking: bool = False,
    ) -> AsyncGenerator[dict, None]:
        """Retry only before the server has committed the request.

        Any conversation/delta/image/suggestion event proves that the upstream
        accepted the turn.  Replaying after that point risks duplicate messages.
        Explicit retryable=False always fails closed.
        """
        attempts = max(1, int(max_retries or DOUBAO_STREAM_MAX_RETRIES))
        last_error = None

        for attempt in range(1, attempts + 1):
            request_committed = False
            retry_requested = False
            if enable_thinking:
                stream = self.chat_stream(
                    text=text,
                    bot_id=bot_id,
                    conversation_id=conversation_id,
                    exclude_accounts=None,
                    enable_thinking=True,
                )
            else:
                stream = self.chat_stream(
                    text=text,
                    bot_id=bot_id,
                    conversation_id=conversation_id,
                    exclude_accounts=None,
                )
            try:
                async for event in stream:
                    kind = event.get("type")
                    if kind == "meta":
                        continue
                    if kind in {"conversation", "delta", "image", "suggestion"}:
                        request_committed = True
                        yield event
                        continue
                    if kind == "done":
                        yield event
                        return
                    if kind != "error":
                        continue

                    last_error = dict(event)
                    explicitly_non_retryable = event.get("retryable") is False
                    # INVARIANT (do not weaken): request_committed is the sole
                    # authoritative dedup gate. It is set on the first
                    # conversation/delta/image/suggestion event (the server has
                    # accepted the turn). Never replace this gate with the
                    # per-event `retryable` flag; replaying a committed turn would
                    # duplicate the Doubao message. `retryable` only refines
                    # behavior BEFORE commit.
                    if (
                        request_committed
                        or explicitly_non_retryable
                        or attempt >= attempts
                    ):
                        yield event
                        return

                    retry_requested = True
                    delay = min(
                        DOUBAO_STREAM_RETRY_MAX_DELAY,
                        DOUBAO_STREAM_RETRY_BASE_DELAY * (2 ** (attempt - 1)),
                    )
                    delay += random.uniform(0.0, min(0.25, delay * 0.2))
                    _doubao_log.warning(
                        "[Client] stream retry %d/%d in %.2fs: type=%s code=%s error=%s",
                        attempt,
                        attempts,
                        delay,
                        event.get("error_type", "doubao_error"),
                        event.get("code"),
                        str(event.get("message", ""))[:160],
                    )
                    await asyncio.sleep(delay)
                    break
            finally:
                await stream.aclose()

            if retry_requested:
                continue
            if request_committed:
                yield {
                    "type": "error",
                    "message": "Doubao stream ended after the request was committed",
                    "error_type": "doubao_partial_stream_end",
                    "retryable": False,
                }
                return

        yield last_error or {
            "type": "error",
            "message": "Doubao stream retries exhausted",
            "error_type": "doubao_retries_exhausted",
            "retryable": False,
        }


class DoubaoRuntime:
    """Directly owns the Playwright browser client; no nested HTTP gateway."""

    def __init__(self):
        self._start_lock = threading.Lock()
        self._ready = threading.Event()
        self._thread = None
        self._loop = None
        self._engine: Optional[_m_ve_browser_doubao_engine.DoubaoBrowserEngine] = None
        self._pool = None
        self._client = None
        self._configured_ids = ()
        self._shutdown_requested = threading.Event()
        self._activity_lock = threading.Lock()
        self._active_futures: set[concurrent.futures.Future] = set()
        self._active_queues: set[queue.Queue] = set()
        self._initialize_lock: Optional[asyncio.Lock] = None

    def _loop_worker(self):
        loop = asyncio.new_event_loop()
        asyncio.set_event_loop(loop)
        _install_playwright_loop_exception_handler(loop, _doubao_log, "Doubao")
        self._loop = loop
        self._ready.set()
        try:
            loop.run_forever()
        finally:
            pending = {task for task in asyncio.all_tasks(loop) if not task.done()}
            for task in pending:
                task.cancel("Doubao runtime loop is shutting down")
            if pending:
                try:
                    done, still_pending = loop.run_until_complete(
                        asyncio.wait(pending, timeout=1.5)
                    )
                    for task in done:
                        try:
                            task.result()
                        except (asyncio.CancelledError, Exception):
                            pass
                    if still_pending:
                        _doubao_log.warning(
                            "Detaching %d non-cooperative Doubao task(s) during loop shutdown",
                            len(still_pending),
                        )
                except Exception:
                    _doubao_log.warning(
                        "Bounded Doubao task drain failed", exc_info=True
                    )
            loop.close()

    def _ensure_loop(self):
        if self._shutdown_requested.is_set() or SERVER_SHUTTING_DOWN.is_set():
            raise RuntimeError("Doubao runtime is shutting down")
        with self._start_lock:
            if self._thread and self._thread.is_alive() and self._loop:
                return
            self._ready.clear()
            self._thread = threading.Thread(
                target=self._loop_worker, name="DoubaoBrowserLoop", daemon=True
            )
            self._thread.start()
        if not self._ready.wait(5.0):
            raise RuntimeError("Doubao browser event loop did not start")

    async def _initialize(self):
        if self._shutdown_requested.is_set() or SERVER_SHUTTING_DOWN.is_set():
            raise RuntimeError("Doubao runtime is shutting down")
        if self._initialize_lock is None:
            self._initialize_lock = asyncio.Lock()
        async with self._initialize_lock:
            if self._shutdown_requested.is_set() or SERVER_SHUTTING_DOWN.is_set():
                raise RuntimeError("Doubao runtime is shutting down")
            if (
                self._client is not None
                and self._engine is not None
                and self._engine._started
            ):
                return

            local_models_before = _local_model_residency_snapshot()
            session_ids = _load_doubao_session_ids()
            if not session_ids:
                raise RuntimeError(
                    "Set DOUBAO_SESSION_ID, DOUBAO_SESSION_IDS, or "
                    "DOUBAO_COOKIE_HEADER before using LLM:doubao"
                )
            accounts = [
                DoubaoAccount(sessionid=sid, name=f"env-account-{index}")
                for index, sid in enumerate(session_ids, 1)
            ]
            pool = DoubaoAccountPool(
                DoubaoMemoryDB([account.to_dict() for account in accounts]),
                max_inflight=DOUBAO_MAX_INFLIGHT,
            )
            await pool.load()
            engine = _m_ve_browser_doubao_engine.DoubaoBrowserEngine(
                pool_size=DOUBAO_BROWSER_POOL_SIZE,
                base_url=DOUBAO_BASE_URL,
            )
            try:
                await engine.start()
                if not engine._started:
                    if DOUBAO_BROWSER_ENGINE in {"chromium", "firefox"}:
                        hint = (
                            "pip install playwright && python -m playwright install "
                            f"{DOUBAO_BROWSER_ENGINE}"
                        )
                    else:
                        hint = "install and configure the selected browser backend"
                    raise RuntimeError(
                        f"Doubao browser backend {DOUBAO_BROWSER_ENGINE!r} failed to start; "
                        f"{hint}"
                    )
                local_models_after = _local_model_residency_snapshot()
                if local_models_after != local_models_before:
                    raise RuntimeError(
                        "Browser backend startup unexpectedly changed local MLX model residency"
                    )
            except BaseException:
                try:
                    await engine.stop()
                except Exception:
                    _doubao_log.debug(
                        "Failed to clean up partially initialized Doubao browser",
                        exc_info=True,
                    )
                raise

            self._configured_ids = session_ids
            self._pool = pool
            self._engine = engine
            self._client = DoubaoClient(engine, pool)
            _doubao_log.debug(
                "Doubao browser backend ready alongside local models: "
                "engine=%s accounts=%s local=%s debug=%s "
                "first_event_timeout=%.0fs idle_timeout=%.0fs",
                DOUBAO_BROWSER_ENGINE,
                [_mask_doubao_session_id(v) for v in session_ids],
                local_models_after,
                VE_DOUBAO_LOG_DEBUG,
                DOUBAO_STREAM_FIRST_EVENT_TIMEOUT,
                DOUBAO_STREAM_IDLE_TIMEOUT,
            )

    async def _chat(
        self,
        text: str,
        conversation_id: str,
        *,
        enable_thinking: bool = False,
    ):
        await self._initialize()
        client = self._client
        if client is None:
            raise RuntimeError("Doubao client is not initialized")
        if enable_thinking:
            result, _account, local_session_id = await client.chat(
                text=text,
                bot_id=DOUBAO_DEFAULT_BOT_ID,
                conversation_id=conversation_id,
                enable_thinking=True,
            )
        else:
            result, _account, local_session_id = await client.chat(
                text=text, bot_id=DOUBAO_DEFAULT_BOT_ID, conversation_id=conversation_id
            )
        return result, local_session_id

    def _track_future(self, future: concurrent.futures.Future):
        with self._activity_lock:
            self._active_futures.add(future)

        def _done(done_future):
            with self._activity_lock:
                self._active_futures.discard(done_future)

        future.add_done_callback(_done)
        return future

    @staticmethod
    def _put_terminal_nowait(output_queue, event: dict) -> None:
        try:
            output_queue.put_nowait(event)
            return
        except queue.Full:
            pass
        try:
            output_queue.get_nowait()
        except queue.Empty:
            pass
        try:
            output_queue.put_nowait(event)
        except queue.Full:
            _doubao_log.warning(
                "Unable to publish Doubao terminal event: queue remains full"
            )

    def submit_chat(
        self,
        text: str,
        conversation_id: str = "",
        *,
        enable_thinking: bool = False,
    ):
        self._ensure_loop()
        loop = self._loop
        if loop is None:
            raise RuntimeError("Doubao event loop is not initialized")
        future = asyncio.run_coroutine_threadsafe(
            self._chat(text, conversation_id, enable_thinking=enable_thinking), loop
        )
        return self._track_future(future)

    async def _chat_stream(
        self,
        text: str,
        conversation_id: str,
        output_queue,
        *,
        enable_thinking: bool = False,
    ):
        started = time.monotonic()

        _doubao_log.debug(
            "[Debug] runtime stream entered conv=%s text_chars=%d",
            str(conversation_id or "")[:16] or "new",
            len(text),
        )

        terminal_forwarded = False
        try:
            await self._initialize()

            _doubao_log.debug(
                "[Debug] runtime initialized; entering client.chat_stream"
            )

            client = self._client
            if client is None:
                raise RuntimeError("Doubao client is not initialized")
            if enable_thinking:
                stream = client.stream_with_retry(
                    text=text,
                    bot_id=DOUBAO_DEFAULT_BOT_ID,
                    conversation_id=conversation_id,
                    max_retries=DOUBAO_STREAM_MAX_RETRIES,
                    enable_thinking=True,
                )
            else:
                stream = client.stream_with_retry(
                    text=text,
                    bot_id=DOUBAO_DEFAULT_BOT_ID,
                    conversation_id=conversation_id,
                    max_retries=DOUBAO_STREAM_MAX_RETRIES,
                )
            async for event in stream:
                kind = event.get("type")

                _doubao_log.debug("[Debug] runtime forwarding event type=%s", kind)

                if self._shutdown_requested.is_set() or SERVER_SHUTTING_DOWN.is_set():
                    break
                while True:
                    if (
                        self._shutdown_requested.is_set()
                        or SERVER_SHUTTING_DOWN.is_set()
                    ):
                        break
                    try:
                        await asyncio.to_thread(output_queue.put, event, True, 0.25)
                        break
                    except queue.Full:
                        _doubao_log.debug(
                            "[Debug] runtime output queue backpressure kind=%s size=%d",
                            kind,
                            output_queue.qsize(),
                        )
                        continue
                if self._shutdown_requested.is_set() or SERVER_SHUTTING_DOWN.is_set():
                    break
                if kind in {"done", "error", "shutdown"}:
                    terminal_forwarded = True
        except asyncio.CancelledError:
            _doubao_log.debug(
                "[Debug] runtime stream cancelled after %.2fs",
                time.monotonic() - started,
            )
            raise
        except Exception as exc:
            _doubao_log.debug(
                "[Debug] runtime stream exception after %.2fs: %s",
                time.monotonic() - started,
                exc,
                exc_info=True,
            )
            self._put_terminal_nowait(
                output_queue,
                {"type": "error", "message": str(exc), "source": "runtime"},
            )
            terminal_forwarded = True
        finally:
            if not terminal_forwarded:
                self._put_terminal_nowait(
                    output_queue,
                    {"type": "bridge_done"},
                )
            with self._activity_lock:
                self._active_queues.discard(output_queue)

            _doubao_log.debug(
                "[Debug] runtime stream exited after %.2fs",
                time.monotonic() - started,
            )

    def submit_chat_stream(
        self,
        text: str,
        conversation_id: str = "",
        *,
        enable_thinking: bool = False,
    ):
        self._ensure_loop()
        output_queue = queue.Queue(maxsize=1024)
        with self._activity_lock:
            self._active_queues.add(output_queue)
        try:
            loop = self._loop
            if loop is None:
                raise RuntimeError("Doubao event loop is not initialized")
            future = asyncio.run_coroutine_threadsafe(
                self._chat_stream(
                    text,
                    conversation_id,
                    output_queue,
                    enable_thinking=enable_thinking,
                ),
                loop,
            )
        except Exception:
            with self._activity_lock:
                self._active_queues.discard(output_queue)
            raise
        return self._track_future(future), output_queue

    async def _apply_auth_snapshot(self, snapshot: dict) -> dict:
        cookies = snapshot.get("cookies") if isinstance(snapshot, dict) else None
        sessionid = _set_doubao_live_cookie_snapshot(cookies or [])

        # Firefox 插件在 AUTH_SNAPSHOT 顶层显式带上 ttwid（cookies API
        # 缺失时会从 document.cookie 兜底）。优先使用该字段，缺失时回退到
        # live cookie 快照中的 ttwid。该值会在页面导航后强制覆盖回 Camoufox。
        forced_ttwid = (
            str(snapshot.get("ttwid") or "").strip()
            if isinstance(snapshot, dict)
            else ""
        )
        if not forced_ttwid:
            for cookie in _doubao_live_cookie_snapshot():
                if cookie.get("name") == "ttwid":
                    forced_ttwid = str(cookie.get("value") or "")
                    if forced_ttwid:
                        break
        _set_doubao_forced_ttwid(forced_ttwid)

        conversation = (
            snapshot.get("conversation") if isinstance(snapshot, dict) else None
        )
        if not isinstance(conversation, dict):
            raise ValueError(
                "Firefox did not provide Doubao conversation state. "
                "Open the target conversation, send one successful message, "
                "wait for the answer to finish, then click Sync."
            )
        conversation_id = str(conversation.get("conversation_id") or "").strip()
        section_id = str(conversation.get("section_id") or "").strip()
        try:
            raw_last_message_index = conversation.get("last_message_index")
            if raw_last_message_index is None:
                raise ValueError("last_message_index is missing")
            last_message_index = int(raw_last_message_index)
        except (TypeError, ValueError):
            last_message_index = 0
        if not conversation_id or not section_id or last_message_index <= 0:
            raise ValueError(
                "Incomplete Doubao conversation snapshot: conversation_id, "
                "section_id, and a positive last_message_index are required."
            )

        page_url_from_extension = str(snapshot.get("page_url") or "").strip()
        expected_path = f"/chat/{conversation_id}"
        captured_path = urllib.parse.urlparse(page_url_from_extension).path.rstrip("/")
        if captured_path != expected_path.rstrip("/"):
            raise ValueError(
                "Firefox tab does not match the captured Doubao conversation: "
                f"page={captured_path!r} expected={expected_path!r}"
            )

        # Cancel old requests and rebuild only the Doubao browser runtime.
        with self._activity_lock:
            active = list(self._active_futures)
        for future in active:
            future.cancel()
        await asyncio.sleep(0)

        engine = self._engine
        if engine is not None:
            await asyncio.wait_for(engine.stop(), timeout=10.0)
        self._client = None
        self._pool = None
        self._engine = None
        self._configured_ids = ()

        os.environ["DOUBAO_SESSION_ID"] = sessionid
        os.environ.pop("DOUBAO_SESSION_IDS", None)
        await self._initialize()

        # Restore the exact Firefox conversation cursor before any XiaoAI turn.
        client = self._client
        engine_value = self._engine
        if client is None or engine_value is None:
            raise RuntimeError("Doubao runtime failed to initialize")
        # _initialize() mutates self._engine; cast prevents stale literal-None
        # narrowing across that async method call.
        engine = cast(_m_ve_browser_doubao_engine.DoubaoBrowserEngine, engine_value)
        restored_session = client.session_store.get_or_create_session(
            DOUBAO_DEFAULT_BOT_ID,
            conversation_id,
        )
        restored_session.account_sessionid = sessionid
        client.session_store.update_from_sse(
            restored_session.session_id,
            conversation_id=conversation_id,
            section_id=section_id,
            message_index=last_message_index,
        )

        # Inject cookies, load /chat, then navigate to the captured conversation.
        page = context = None
        try:
            page, context = await engine.acquire_page(wait_seconds=10.0)
            await engine._prepare_chat_page(
                page,
                context,
                sessionid,
                conversation_id=conversation_id,
            )
            title = await page.title()
            actual_path = str(
                await page.evaluate("() => window.location.pathname")
            ).rstrip("/")
            if actual_path != expected_path.rstrip("/"):
                raise RuntimeError(
                    "Restored Doubao page path mismatch: "
                    f"actual={actual_path!r} expected={expected_path!r}"
                )
            actual_cookies = await context.cookies(f"{DOUBAO_BASE_URL}{expected_path}")
            cookie_names = {str(item.get("name") or "") for item in actual_cookies}
            missing = sorted(
                name
                for name in ("sessionid", "sessionid_ss", "sid_tt")
                if name not in cookie_names
            )
            if missing:
                raise RuntimeError(
                    "Restored Doubao page is missing required cookies: "
                    + ",".join(missing)
                )
        finally:
            if page is not None and context is not None:
                await engine.release_page(page, context)

        xiaoai_result = {
            "notified": False,
            "replayed": False,
            "query_chars": 0,
        }
        bridge_thread = globals().get("XIAOAI_BRIDGE_THREAD")
        if bridge_thread is not None:
            xiaoai_result = bridge_thread.notify_doubao_auth_refreshed(
                conversation_id,
            )
        xiaoai_resumed = bool(xiaoai_result.get("notified"))
        question_replayed = bool(xiaoai_result.get("replayed"))

        # HTTP browser callers also resume the same captured conversation.
        _doubao_http_set_last_conversation_id(conversation_id)
        cookie_count = len(_doubao_live_cookie_snapshot())
        _doubao_log.debug(
            "Applied Firefox Doubao snapshot and restored conversation: "
            "cookies=%d session=%s conversation=%s section=%s "
            "last_message_index=%d page=%s title=%r "
            "xiaoai_resumed=%s question_replayed=%s replay_chars=%s",
            cookie_count,
            _mask_doubao_session_id(sessionid),
            conversation_id[:18],
            section_id[:18],
            last_message_index,
            expected_path,
            title[:80],
            xiaoai_resumed,
            question_replayed,
            int(xiaoai_result.get("query_chars") or 0),
        )
        return {
            "type": "AUTH_APPLIED",
            "provider": "doubao",
            "success": True,
            "validated": True,
            "restored": True,
            "cookie_count": cookie_count,
            "conversation_id": conversation_id,
            "last_message_index": last_message_index,
            "xiaoai_resumed": xiaoai_resumed,
            "question_replayed": question_replayed,
            "replay_query_chars": int(xiaoai_result.get("query_chars") or 0),
        }

    def apply_auth_snapshot(self, snapshot: dict, timeout: float = 30.0) -> dict:
        self._ensure_loop()
        loop = self._loop
        if loop is None:
            raise RuntimeError("Doubao event loop is not initialized")
        future = asyncio.run_coroutine_threadsafe(
            self._apply_auth_snapshot(snapshot),
            loop,
        )
        return future.result(timeout=max(5.0, float(timeout)))

    def begin_shutdown(self) -> None:
        first = not self._shutdown_requested.is_set()
        self._shutdown_requested.set()
        with self._activity_lock:
            queues = list(self._active_queues)
            futures = list(self._active_futures)
        if first or queues or futures:
            _doubao_log.debug(
                "Stopping Doubao runtime: active_futures=%d active_streams=%d",
                len(futures),
                len(queues),
            )
        for output_queue in queues:
            self._put_terminal_nowait(
                output_queue, {"type": "shutdown", "message": "Server is shutting down"}
            )
        for future in futures:
            future.cancel()

    async def _shutdown(self):
        # begin_shutdown() already cancels every Future submitted by this
        # runtime. Do not mass-cancel asyncio.all_tasks() here: Playwright owns
        # internal tasks that must remain alive long enough to close contexts
        # and reap Chromium cleanly.
        await asyncio.sleep(0)
        engine = self._engine
        if engine is not None:
            _doubao_log.debug(
                "Closing Doubao browser backend: engine=%s", DOUBAO_BROWSER_ENGINE
            )
            try:
                await asyncio.wait_for(engine.stop(), timeout=1.5)
                _doubao_log.debug("Doubao browser engine stopped")
            except asyncio.TimeoutError:
                _doubao_log.warning("Doubao browser engine shutdown timed out")
            except Exception:
                _doubao_log.warning(
                    "Doubao browser engine shutdown failed", exc_info=True
                )
        self._client = self._pool = self._engine = None

    def stop(self, timeout: float = 10.0) -> bool:
        self.begin_shutdown()
        loop, thread = self._loop, self._thread
        if not loop or not thread:
            _doubao_log.debug("Doubao runtime was not started")
            return True
        if thread is threading.current_thread():
            _doubao_log.warning("Doubao runtime cannot join its own loop thread")
            return False
        if thread.is_alive() and not loop.is_closed():
            shutdown_future = None
            try:
                shutdown_future = asyncio.run_coroutine_threadsafe(
                    self._shutdown(), loop
                )
                shutdown_future.result(timeout=max(1.0, float(timeout) - 1.0))
            except concurrent.futures.TimeoutError:
                _doubao_log.warning("Doubao runtime coroutine shutdown timed out")
                if shutdown_future is not None:
                    shutdown_future.cancel()
            except Exception:
                _doubao_log.warning(
                    "Doubao runtime coroutine shutdown failed", exc_info=True
                )
            try:
                loop.call_soon_threadsafe(loop.stop)
            except Exception:
                _doubao_log.warning("Failed requesting Doubao loop stop", exc_info=True)
            thread.join(timeout=3.0)
        stopped = not thread.is_alive()
        if stopped:
            _doubao_log.debug("Doubao runtime thread stopped")
            self._loop = self._thread = None
            with self._activity_lock:
                self._active_futures.clear()
                self._active_queues.clear()
        else:
            _doubao_log.error(
                "Doubao runtime thread remains alive after shutdown timeout: name=%s ident=%s",
                thread.name,
                thread.ident,
            )
        return stopped


DOUBAO_RUNTIME = DoubaoRuntime()

_DOUBAO_HTTP_CONVERSATION_LOCK = threading.Lock()

_DOUBAO_HTTP_LAST_CONVERSATION_ID = ""


def _doubao_http_get_last_conversation_id() -> str:
    with _DOUBAO_HTTP_CONVERSATION_LOCK:
        current = _DOUBAO_HTTP_LAST_CONVERSATION_ID
    if current:
        return current
    return str(_browser_stored_conversation("doubao").get("conversation_id") or "")


def _doubao_http_clear_last_conversation_id(expected: str = "") -> None:
    global _DOUBAO_HTTP_LAST_CONVERSATION_ID
    with _DOUBAO_HTTP_CONVERSATION_LOCK:
        if expected and _DOUBAO_HTTP_LAST_CONVERSATION_ID not in {"", expected}:
            return
        _DOUBAO_HTTP_LAST_CONVERSATION_ID = ""
    _browser_state_remove_conversation_values("doubao", ("conversation_id",))


def _doubao_http_set_last_conversation_id(conversation_id: str) -> None:
    global _DOUBAO_HTTP_LAST_CONVERSATION_ID
    value = str(conversation_id or "").strip()
    if not value:
        return
    with _DOUBAO_HTTP_CONVERSATION_LOCK:
        _DOUBAO_HTTP_LAST_CONVERSATION_ID = value
    _browser_state_update("doubao", "conversation", {"conversation_id": value})


def _doubao_http_resolve_conversation(body: dict) -> tuple[str, str]:
    """Resolve an HTTP request conversation under the configured guard policy.

    Returns ``(conversation_id, decision)``.  ``decision`` is one of explicit,
    bootstrap, new, reuse, or reject.  XiaoAI does not use this path and keeps
    its own server-side conversation state.
    """
    explicit = str(body.get("conversation_id", "") or "").strip()
    if explicit:
        return explicit, "explicit"

    explicit_new = bool(body.get("new_conversation") is True)
    remembered = _doubao_http_get_last_conversation_id()
    policy = DOUBAO_HTTP_MISSING_CONVERSATION_POLICY

    if explicit_new:
        return "", "new"
    if policy == "allow":
        return "", "new"
    if policy == "reuse":
        # The first request has nothing to reuse yet, so bootstrap one
        # conversation.  Once its SSE ACK supplies a conversation_id,
        # subsequent requests without an explicit ID reuse that value.
        if remembered:
            return remembered, "reuse"
        return "", "bootstrap"
    if policy == "bootstrap_then_reject" and not remembered:
        return "", "bootstrap"
    return "", "reject"


async def _direct_doubao_chat_response(body: dict, messages: list, stream_mode: bool):
    conversation_id, conversation_decision = _doubao_http_resolve_conversation(body)
    # Seam #1: unified relay. Doubao metadata is relay_prompt=False /
    # supports_tools=False, so this preserves the current behavior (latest user
    # turn only). XiaoAI drives this path (source=='xiaoai') and bypasses
    # explicitly here — it must never receive an injected system prompt or
    # tools, matching the smart-speaker's current contract.
    _doubao_prepared = BROWSER_RELAY.prepare(
        "LLM:doubao", body, messages, bypass=BrowserRelay.should_bypass(body)
    )
    text = _doubao_prepared.text
    # Attachment egress hook (upload not yet implemented for Doubao). Relay has
    # already parsed + stripped inline files from `text`; this makes any drop
    # explicit and marks where the Doubao upload path will slot in. XiaoAI sends
    # plain text with no attachments, so the stub stays silent for it.
    _browser_attachments_egress_stub("LLM:doubao", messages)
    # Doubao has no upload egress; keep inline file text in the prompt.
    # (XiaoAI bypass sends plain text -> helper returns "" -> no double-send.)
    # oversize/unreadable inline files raise ValueError -> family 400.
    try:
        text = _browser_append_inline_files(text, messages)
    except ValueError as exc:
        return JSONResponse(
            {"error": {"message": str(exc), "type": "doubao_file_error"}},
            status_code=400,
        )
    if not text:
        return JSONResponse(
            {"error": "No user text provided for LLM:doubao"}, status_code=400
        )

    request_id = f"dbreq-{uuid.uuid4().hex[:12]}"
    text_hash = hashlib.sha256(text.encode("utf-8")).hexdigest()[:12]
    roles = [
        str(message.get("role", ""))
        for message in messages
        if isinstance(message, dict)
    ]

    _doubao_log.debug(
        "[Debug] incoming Doubao HTTP request request_id=%s source=%s "
        "stream=%s conversation=%s decision=%s message_count=%d roles=%s "
        "text_chars=%d text_sha256=%s",
        request_id,
        str(body.get("source", "unknown") or "unknown")[:40],
        stream_mode,
        conversation_id[:16] if conversation_id else "new",
        conversation_decision,
        len(messages),
        roles,
        len(text),
        text_hash,
    )

    if conversation_decision == "reject":
        remembered = _doubao_http_get_last_conversation_id()
        _doubao_log.warning(
            "Rejected Doubao HTTP request without conversation_id: "
            "request_id=%s policy=%s remembered=%s text_chars=%d text_sha256=%s",
            request_id,
            DOUBAO_HTTP_MISSING_CONVERSATION_POLICY,
            bool(remembered),
            len(text),
            text_hash,
        )
        return JSONResponse(
            {
                "error": {
                    "message": (
                        "conversation_id is required for this Doubao HTTP request. "
                        "Pass the conversation_id returned by the first response, "
                        "or set new_conversation=true to explicitly start a new chat."
                    ),
                    "type": "doubao_missing_conversation_id",
                    "code": "missing_conversation_id",
                    "retryable": False,
                }
            },
            status_code=409,
        )

    model_name = "LLM:doubao"
    completion_id = f"chatcmpl-doubao-{time.monotonic_ns()}"
    created = int(time.time())
    enable_thinking = resolve_thinking_enabled_from_body(body, default=False)

    if stream_mode:
        _doubao_log.debug(
            "[Debug] submitting Doubao HTTP stream request_id=%s conversation=%s",
            request_id,
            conversation_id[:16] if conversation_id else "new",
        )

        future, event_queue = DOUBAO_RUNTIME.submit_chat_stream(
            text, conversation_id, enable_thinking=enable_thinking
        )

        async def generate():
            nonlocal future, event_queue, conversation_id
            sent_role = False
            visible_output = False
            # Seam #2 (tool interception). DORMANT while doubao supports_tools is
            # False (its current default, and the format XiaoAI relies on):
            # new_transpiler() returns None and every `is not None` guard below is
            # skipped, so this path is byte-identical to before. Flip doubao's
            # metadata (supports_tools + tool_format) to activate for IDE clients.
            _doubao_tool_tp = _doubao_prepared.new_transpiler()
            # Shared Cline attempt_completion envelope (no-op unless client_kind
            # == "cline"); same helper every browser family uses.
            _doubao_env = ClineEnvelope(_doubao_prepared.client_kind == "cline")
            stale_recovery_allowed = bool(
                conversation_id and conversation_decision == "reuse"
            )
            stale_recovery_attempted = False
            try:
                event_count = 0
                deadline = time.monotonic() + DOUBAO_STREAM_FIRST_EVENT_TIMEOUT
                while True:
                    if SERVER_SHUTTING_DOWN.is_set():
                        break
                    try:
                        event = await asyncio.to_thread(event_queue.get, True, 1.0)
                    except queue.Empty:
                        if future.done():
                            try:
                                future.result()
                            except concurrent.futures.CancelledError:
                                pass
                            except Exception as exc:
                                yield _chat_sse_data(
                                    {
                                        "error": {
                                            "message": str(exc),
                                            "type": "doubao_error",
                                        }
                                    }
                                )
                            break
                        if time.monotonic() >= deadline:
                            timeout = (
                                DOUBAO_STREAM_FIRST_EVENT_TIMEOUT
                                if event_count == 0
                                else DOUBAO_STREAM_IDLE_TIMEOUT
                            )
                            message = f"Doubao HTTP stream timeout after {timeout:.0f}s: first_event={event_count == 0} runtime_future=pending"
                            _doubao_log.error("%s", message)
                            yield _chat_sse_data(
                                {
                                    "error": {
                                        "message": message,
                                        "type": "doubao_timeout",
                                    }
                                }
                            )
                            break
                        continue
                    event_count += 1
                    deadline = time.monotonic() + DOUBAO_STREAM_IDLE_TIMEOUT
                    kind = event.get("type")

                    _http_log.debug(
                        "[Debug] HTTP stream received event n=%d type=%s",
                        event_count,
                        kind,
                    )

                    if kind == "meta":
                        continue
                    if kind == "conversation":
                        returned_conversation_id = str(
                            event.get("conversation_id", "") or ""
                        ).strip()
                        if returned_conversation_id:
                            _doubao_http_set_last_conversation_id(
                                returned_conversation_id
                            )

                            _doubao_log.debug(
                                "[Debug] remembered Doubao HTTP conversation request_id=%s conversation=%s",
                                request_id,
                                returned_conversation_id[:16],
                            )
                        yield _chat_sse_data(
                            {
                                "id": completion_id,
                                "object": "chat.completion.chunk",
                                "created": created,
                                "model": model_name,
                                "choices": [
                                    {"index": 0, "delta": {}, "finish_reason": None}
                                ],
                                "conversation_id": event.get("conversation_id", ""),
                            }
                        )
                        continue
                    if kind == "delta":
                        _content = str(event.get("content") or "")
                        if _doubao_tool_tp is not None:
                            _content = "".join(_doubao_tool_tp.push(_content))
                            if not _content:
                                continue
                        # A (defense-in-depth, symmetric with m365): strip any
                        # model-emitted attempt_completion/result tags before the
                        # transport adds its own envelope. Byte-exact passthrough
                        # when not cline. (The image branch below emits our OWN
                        # generated markdown, which cannot contain these tags, so
                        # it is not stripped.)
                        _content = _doubao_env.strip_envelope_tags(_content)
                        if not _content:
                            continue
                        _content = _doubao_env.open_prefix() + _content
                        visible_output = True
                        delta = {"content": _content}
                        if not sent_role:
                            delta["role"] = "assistant"
                            sent_role = True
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
                    elif kind == "image":
                        visible_output = True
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
                                            # route the image markdown
                                            # through the Cline envelope too, so
                                            # a leading image opens <result> and
                                            # is not emitted outside the envelope.
                                            "content": _doubao_env.open_prefix()
                                            + f"![generated]({event.get('url', '')})"
                                        },
                                        "finish_reason": None,
                                    }
                                ],
                            }
                        )
                    elif kind == "error":
                        message = str(event.get("message", "Doubao error"))
                        status = int(event.get("status") or event.get("code") or 0)
                        if (
                            stale_recovery_allowed
                            and not stale_recovery_attempted
                            and not visible_output
                            and (
                                event.get("stale_conversation") is True
                                or _browser_error_is_stale_conversation(
                                    "doubao", status, message
                                )
                            )
                        ):
                            stale_recovery_attempted = True
                            _doubao_http_clear_last_conversation_id(conversation_id)
                            conversation_id = ""
                            future, event_queue = DOUBAO_RUNTIME.submit_chat_stream(
                                text, "", enable_thinking=enable_thinking
                            )
                            event_count = 0
                            deadline = (
                                time.monotonic() + DOUBAO_STREAM_FIRST_EVENT_TIMEOUT
                            )
                            continue
                        error_payload = {
                            "message": event.get("message", "Doubao error"),
                            "type": event.get("error_type", "doubao_error"),
                        }
                        if event.get("code") is not None:
                            error_payload["code"] = event.get("code")
                        if event.get("retryable") is not None:
                            error_payload["retryable"] = event.get("retryable")
                        if VE_DOUBAO_LOG_DEBUG and event.get("details"):
                            error_payload["details"] = event.get("details")
                        yield _chat_sse_data({"error": error_payload})
                        break
                    elif kind == "shutdown":
                        break
                    elif kind == "bridge_done":
                        yield _chat_sse_data(
                            {
                                "error": {
                                    "message": "Doubao bridge ended without a terminal provider event",
                                    "type": "doubao_bridge_terminated",
                                    "retryable": False,
                                }
                            }
                        )
                        break
                    elif kind == "done":
                        if _doubao_tool_tp is not None:
                            # Seam #2 terminal (dormant while tp is None). Parsed
                            # tool block -> OpenAI tool_calls; else flush any
                            # held-back tail as a final content delta.
                            _db_calls = _doubao_tool_tp.finish_tool_calls()
                            if _db_calls:
                                # tool_call turn: no Cline envelope.
                                _db_close = _doubao_env.suppress()
                                if _db_close:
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
                                                            "content": _db_close,
                                                        }
                                                        if not sent_role
                                                        else {"content": _db_close}
                                                    ),
                                                    "finish_reason": None,
                                                }
                                            ],
                                        }
                                    )
                                    sent_role = True
                                _tc = [
                                    {
                                        "index": _i,
                                        "id": _c["id"],
                                        "type": "function",
                                        "function": _c["function"],
                                    }
                                    for _i, _c in enumerate(_db_calls)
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
                                                    {
                                                        "role": "assistant",
                                                        "tool_calls": _tc,
                                                    }
                                                    if not sent_role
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
                                    }
                                )
                                if not SERVER_SHUTTING_DOWN.is_set():
                                    yield _SSE_DONE_FRAME
                                break
                            _resid = _doubao_tool_tp.flush_pending()
                            # strip model envelope tags from the residual
                            # (symmetric with deepseek/delta path). Unreachable
                            # while doubao supports_tools=False; future-proofing.
                            _resid = _doubao_env.strip_envelope_tags(_resid)
                            if _resid:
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
                                                        "content": _resid,
                                                    }
                                                    if not sent_role
                                                    else {"content": _resid}
                                                ),
                                                "finish_reason": None,
                                            }
                                        ],
                                    }
                                )
                                sent_role = True
                        _doubao_closing = _doubao_env.closing()
                        if _doubao_closing:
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
                                                    "content": _doubao_closing,
                                                }
                                                if not sent_role
                                                else {"content": _doubao_closing}
                                            ),
                                            "finish_reason": None,
                                        }
                                    ],
                                }
                            )
                            sent_role = True
                        yield _chat_sse_data(
                            {
                                "id": completion_id,
                                "object": "chat.completion.chunk",
                                "created": created,
                                "model": model_name,
                                "choices": [
                                    {"index": 0, "delta": {}, "finish_reason": "stop"}
                                ],
                            }
                        )
                        break
                if not SERVER_SHUTTING_DOWN.is_set():
                    yield _SSE_DONE_FRAME
            finally:
                if not future.done():
                    # A terminal queue event can arrive just before the runtime
                    # coroutine finishes its own generator/page/account cleanup.
                    # Give that normal cleanup a short bounded grace period;
                    # cancel immediately only when the HTTP consumer vanished
                    # before receiving a terminal event.
                    terminal_received = "kind" in locals() and kind in {
                        "done",
                        "error",
                        "shutdown",
                        "bridge_done",
                    }
                    if terminal_received:
                        try:
                            await asyncio.wait_for(
                                asyncio.wrap_future(future),
                                timeout=2.0,
                            )
                        except (
                            asyncio.TimeoutError,
                            concurrent.futures.CancelledError,
                        ):
                            future.cancel()
                        except Exception:
                            # The structured queue event is authoritative. The
                            # runtime already reported any request-level error.
                            pass
                    else:
                        future.cancel()

        return StreamingResponse(
            generate(),
            media_type="text/event-stream",
            headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"},
        )

    future = DOUBAO_RUNTIME.submit_chat(
        text, conversation_id, enable_thinking=enable_thinking
    )
    try:
        result, local_session_id = await asyncio.wait_for(
            asyncio.wrap_future(future), timeout=DOUBAO_REQUEST_TIMEOUT
        )
    except Exception as exc:
        future.cancel()
        return JSONResponse(
            {"error": {"message": str(exc), "type": "doubao_error"}}, status_code=502
        )
    if result.error:
        return JSONResponse(
            {"error": {"message": result.error, "type": "doubao_error"}},
            status_code=502,
        )
    effective_id = result.session_meta.conversation_id or conversation_id
    if effective_id:
        _doubao_http_set_last_conversation_id(effective_id)
        _doubao_log.debug(
            "[Debug] remembered Doubao HTTP conversation request_id=%s conversation=%s",
            request_id,
            effective_id[:16],
        )
    content = result.text or ""
    if result.image_urls:
        content += ("\\n" if content else "") + "\\n".join(
            f"![generated]({url})" for url in result.image_urls
        )
    # Non-stream: wrap the full answer in the Cline envelope when active.
    _doubao_ns_env = ClineEnvelope(_doubao_prepared.client_kind == "cline")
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
                        "content": _doubao_ns_env.wrap(content),
                    },
                    "finish_reason": "stop",
                }
            ],
            "usage": {"prompt_tokens": 0, "completion_tokens": 0, "total_tokens": 0},
            "conversation_id": effective_id,
            "doubao_session_id": local_session_id,
            "images": result.image_urls,
        }
    )

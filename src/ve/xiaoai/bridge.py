from __future__ import annotations
from ve.xiaoai.audio_server import XiaoAIConfig

from typing import (
    Any,
    Optional,
    Sequence,
)
from enum import Enum
from pathlib import Path
import aiohttp
import asyncio
import concurrent.futures
from dataclasses import dataclass, field
from collections import deque
import json
import queue
import re
import threading
import time

import ve.xiaoai.audio_server as _m_ve_xiaoai_audio_server
from ve.audio.edge_tts_engine import clean_text_for_tts
from ve.protocol.browser_relay import BrowserRelay, _content_to_text
from ve.audio.utils import (
    SpeechChunkCoalescer,
    parse_tts_speed,
    resolve_voice,
)
from ve.browser.common import (
    QWEN_BROWSER_FIRST_EVENT_TIMEOUT,
    QWEN_BROWSER_IDLE_TIMEOUT,
)
from ve.browser.doubao.client import DOUBAO_RUNTIME
from ve.browser.doubao.db import (
    DOUBAO_STREAM_FIRST_EVENT_TIMEOUT,
    DOUBAO_STREAM_IDLE_TIMEOUT,
)
from ve.browser.qwen import QWEN_BROWSER_RUNTIME
from ve.core.config import (
    BROWSER_MODEL_ALIASES,
    HTTP_PORT,
    SERVER_SHUTTING_DOWN,
    TAVILY_API_KEY,
    _doubao_log,
    _qwen_log,
    _xiaoai_log,
)
from ve.providers.web_search import (
    TAVILY_MAX_RESULTS,
    search_web_sync,
)
from ve.xiaoai.mi_protocol import (
    EmbeddedMiAccount,
    EmbeddedMiIOLocalService,
    XIAOAI_LATEST_ASK_API,
    XIAOAI_WAKEUP_KEYWORD,
    XiaoAIMiIOClient,
    XiaoAIMiNAClient,
    XiaoAIPollFatalError,
    _notify_xiaoai_auth_failure,
    _xiaoai_otp_input,
)


@dataclass(slots=True)
class XiaoAIHandledTurnError(RuntimeError):
    """Expected operational failure already surfaced to the user/extension."""

    def __init__(self, message: str, *, error_type: str = "", code=None):
        super().__init__(message)
        self.error_type = str(error_type or "xiaoai_handled_error")
        self.code = code


class XiaoAITurnPhase(str, Enum):
    STARTING = "starting"
    GENERATING = "generating"
    SPEAKING = "speaking"
    CANCELLING = "cancelling"
    COMPLETED = "completed"
    SUPERSEDED = "superseded"
    CANCELLED = "cancelled"
    FAILED = "failed"


@dataclass(slots=True)
class XiaoAITurn:
    epoch: int
    query: str
    conversation_generation: int = 0
    doubao_conversation_id: str = ""
    doubao_request_committed: bool = False
    auth_replay: bool = False
    # Non-empty when a Xiaomi first_answers TTS answer is replayed directly
    # through Edge-TTS instead of being sent to the model.
    direct_answer: str = ""
    cancel_event: asyncio.Event = field(default_factory=asyncio.Event)
    phase: XiaoAITurnPhase = XiaoAITurnPhase.STARTING
    task: Optional[asyncio.Task] = None
    llm_task: Optional[asyncio.Task] = None
    tts_task: Optional[asyncio.Task] = None
    eof_task: Optional[asyncio.Task] = None
    playback: Optional[_m_ve_xiaoai_audio_server.XiaoAIPlayback] = None
    encoder: Optional[_m_ve_xiaoai_audio_server.XiaoAIContinuousMP3Encoder] = None
    generated_text: str = ""
    delivered_text: str = ""
    # Ordered speakable segments consumed by TTS. Before speaker playback starts,
    # these can be replayed into a fresh TTS/encoder/playback pipeline without
    # resubmitting the LLM/browser request.
    tts_segments: list[str] = field(default_factory=list)
    terminal_reason: Optional[str] = None
    speaker_started_at: float = 0.0


class XiaoAIConfigError(RuntimeError):
    """Non-recoverable XiaoAI bridge configuration error."""


class XiaoGPTBridge:
    def __init__(self, config: XiaoAIConfig):
        self.config = config
        self.audio_server = _m_ve_xiaoai_audio_server.XiaoAIAudioServer(config)
        self.stop_event = asyncio.Event()
        self.turn_lock = asyncio.Lock()
        self.conversation_lock = asyncio.Lock()
        self.conversation_generation = 0
        self.active_turn = None
        self.next_epoch = 0
        # Cloud record timestamps are not on the local wall-clock timeline.
        # Prime the watermark from the first API snapshot of each local trigger.
        self.last_timestamp = 0
        self.seen_utterances = deque(maxlen=64)
        self.history = []
        self.doubao_conversation_id = ""
        self.qwen_conversation_id = ""
        self.token_path = Path.home() / ".mi.token"
        self.mi_session = None
        self.poll_session = None
        self.account_client = None
        self.mina_service = None
        self.miio_service = None
        self.device_id = ""
        self.watcher_task = None
        self.local_status_task = None
        self.local_miio = None
        self.local_play_state = None
        self.local_play_state_at = 0.0
        self.local_play_generation = 0
        self.local_native_pause_generation = 0
        self.local_native_pause_task = None
        self.local_status_errors = 0
        self.local_status_event = asyncio.Event()
        # Cloud latest-ask polling is demand-driven while LAN MiIO is healthy.
        # A generation counter makes a native-play edge durable even when the
        # concurrent local pause changes the level back to idle before the cloud
        # watcher gets CPU time. Startup waits for the first LAN sample.
        self.cloud_poll_event = asyncio.Event()
        self.cloud_poll_generation = 0
        self.cloud_poll_consumed_generation = 0
        self.cloud_poll_trigger_timestamp_ms = 0
        self.poll_count = 0
        self.poll_success_count = 0
        self.poll_error_count = 0
        self.poll_consecutive_errors = 0
        self.poll_auth_recovery_failures = 0
        self.poll_auth_recovery_last_at = 0.0
        self.poll_auth_recovery_lock = asyncio.Lock()
        self.last_poll_status = None
        self.last_poll_record_time = 0
        self.last_accepted_query = ""
        self.last_accepted_query_at = 0.0
        self.suppress_records_until = 0.0
        # A verification failure keeps exactly one latest user question.  Each
        # successful Firefox auth/conversation sync may replay it once.  If the
        # replay is challenged again it remains pending for the next explicit
        # user-driven sync, never an automatic retry loop.
        self.pending_doubao_query = ""
        self.pending_doubao_query_epoch = 0
        self.pending_doubao_replay_count = 0

    async def run(self):
        stop_wait_task: asyncio.Task[bool] | None = None
        try:
            await self._startup()
            if self.local_miio is not None:
                self.local_status_task = asyncio.create_task(
                    self._watch_local_player_status(),
                    name="xiaoai-local-player-status",
                )
            self.watcher_task = asyncio.create_task(self._watch_conversations())
            stop_wait_task = asyncio.create_task(self.stop_event.wait())
            done, _pending = await asyncio.wait(
                {stop_wait_task, self.watcher_task},
                return_when=asyncio.FIRST_COMPLETED,
            )
            if self.watcher_task in done:
                if not stop_wait_task.done():
                    stop_wait_task.cancel()
                await asyncio.gather(stop_wait_task, return_exceptions=True)
                if not self.watcher_task.cancelled():
                    watcher_exc = self.watcher_task.exception()
                    if watcher_exc is not None:
                        raise watcher_exc
        finally:
            if stop_wait_task is not None and not stop_wait_task.done():
                stop_wait_task.cancel()
                await asyncio.gather(stop_wait_task, return_exceptions=True)
            await self._shutdown()

    def request_stop(self):
        self.stop_event.set()

    async def on_doubao_auth_refreshed(self, conversation_id: str):
        """Restore Firefox state and replay the challenged question once."""
        conversation_id = str(conversation_id or "").strip()
        if not conversation_id:
            raise ValueError("Restored Doubao conversation_id is empty")
        await self.cancel_active_turn("doubao_auth_refreshed")
        async with self.conversation_lock:
            self.conversation_generation += 1
            self.doubao_conversation_id = conversation_id
            self.history.clear()

        pending_query = str(self.pending_doubao_query or "").strip()
        pending_epoch = self.pending_doubao_query_epoch
        if pending_query:
            # Consume before scheduling.  If this replay is challenged again,
            # its handled-error branch stores it again for a future manual sync.
            self.pending_doubao_query = ""
            self.pending_doubao_query_epoch = 0
            self.pending_doubao_replay_count += 1
            _doubao_log.debug(
                "XiaoAI Doubao authentication refreshed: conversation=%s; "
                "replaying challenged question epoch=%s replay_count=%s chars=%s",
                conversation_id[:18],
                pending_epoch,
                self.pending_doubao_replay_count,
                len(pending_query),
            )
            await self._stop_xiaomi_player()
            await self.start_turn(
                pending_query,
                player_already_stopped=True,
                auth_replay=True,
            )
            return {
                "replayed": True,
                "query_chars": len(pending_query),
                "source_epoch": pending_epoch,
            }

        _doubao_log.debug(
            "XiaoAI Doubao authentication refreshed: conversation=%s; "
            "no challenged question is pending, opening one listening window",
            conversation_id[:18],
        )
        await self._stop_xiaomi_player()
        await self._start_relisten_cycle(player_idle_confirmed=True)
        return {
            "replayed": False,
            "query_chars": 0,
            "source_epoch": 0,
        }

    async def _startup(self):
        if not self.config.account or not self.config.password:
            raise XiaoAIConfigError("XIAOAI_ENABLED=1 requires MI_USER and MI_PASS")
        await self.audio_server.start()
        timeout = aiohttp.ClientTimeout(total=30, connect=10, sock_read=20)  # pyright: ignore[reportAttributeAccessIssue, reportOptionalMemberAccess, reportArgumentType]
        self.mi_session = aiohttp.ClientSession(timeout=timeout)  # pyright: ignore[reportAttributeAccessIssue, reportOptionalMemberAccess, reportArgumentType]
        self.account_client = EmbeddedMiAccount(
            self.mi_session,
            self.config.account,
            self.config.password,
            self.token_path,
            otp_callback=_xiaoai_otp_input,
        )
        account_client = self.account_client
        if not account_client.has_service_token(
            "micoapi"
        ) and not await account_client.login("micoapi"):
            raise RuntimeError(
                account_client.login_error or "Xiaomi micoapi login failed"
            )
        self.mina_service = XiaoAIMiNAClient(self.account_client)
        self.miio_service = XiaoAIMiIOClient(self.account_client)
        if self.config.local_ip and self.config.local_token:
            self.local_miio = EmbeddedMiIOLocalService(
                self.config.local_ip,
                self.config.local_token,
                timeout=self.config.local_timeout,
                retries=self.config.local_retries,
            )
            _xiaoai_log.info(
                "XiaoAI local MiIO enabled: ip=%s poll=%.2fs timeout=%.2fs retries=%d",
                self.config.local_ip,
                self.config.local_status_poll_interval,
                self.config.local_timeout,
                self.config.local_retries,
            )
        elif self.config.local_ip or self.config.local_token:
            _xiaoai_log.warning(
                "XiaoAI local MiIO disabled: set both XIAOAI_LOCAL_IP and "
                "XIAOAI_LOCAL_TOKEN, or MI_LOCAL=IP:TOKEN"
            )
        await self._initialize_device()
        await self._replace_poll_session()
        _xiaoai_log.debug(
            "XiaoAI ready: name=%s hardware=%s device_id=%s keywords=%r "
            "new_conversation=%r dialog_mode=always relisten=after_every_answer "
            "native_keywords=%r tavily_tool=%s "
            "wakeup_mode=%s wakeup_command=%s wakeup_args=%r",
            self.config.name,
            self.config.hardware,
            self.device_id,
            self.config.keywords,
            self.config.new_conversation,
            self.config.native_keywords,
            self.config.tavily_tool_enabled,
            self.config.wakeup_action[2],
            self.config.wakeup_action[0],
            self.config.wakeup_action[1],
        )

    async def _replace_poll_session(self) -> None:
        """Atomically replace the userprofile polling session and its cookies."""
        account_client = self.account_client
        if account_client is None:
            raise RuntimeError("Xiaomi account client is not initialized")
        timeout = aiohttp.ClientTimeout(total=30, connect=10, sock_read=20)  # pyright: ignore[reportAttributeAccessIssue, reportOptionalMemberAccess, reportArgumentType]
        poll_jar = aiohttp.CookieJar(unsafe=True)  # pyright: ignore[reportAttributeAccessIssue, reportOptionalMemberAccess, reportArgumentType]
        poll_jar.update_cookies(account_client.service_cookies("micoapi"))
        new_session = aiohttp.ClientSession(cookie_jar=poll_jar, timeout=timeout)  # pyright: ignore[reportAttributeAccessIssue, reportOptionalMemberAccess, reportArgumentType]
        old_session = self.poll_session
        self.poll_session = new_session
        if old_session is not None and not old_session.closed:
            await old_session.close()

    async def _recover_poll_auth(self, status: int) -> bool:
        """Refresh micoapi credentials once, preserving a valid token file on failure."""
        if int(status) not in (401, 403):
            return False
        account_client = self.account_client
        if account_client is None:
            raise RuntimeError("Xiaomi account client is not initialized")
        async with self.poll_auth_recovery_lock:
            now = time.monotonic()
            since_last = now - self.poll_auth_recovery_last_at
            if (
                self.poll_auth_recovery_failures > 0
                and since_last < self.config.poll_auth_recovery_cooldown
            ):
                _xiaoai_log.warning(
                    "XiaoAI auth recovery cooling down: status=%d remaining=%.1fs",
                    status,
                    self.config.poll_auth_recovery_cooldown - since_last,
                )
                return False
            if (
                self.poll_auth_recovery_failures
                >= self.config.poll_auth_recovery_max_attempts
            ):
                return False

            self.poll_auth_recovery_last_at = now
            current_service = (
                account_client.token.get("micoapi")
                if isinstance(account_client.token, dict)
                else None
            )
            rejected_service_token = (
                str(current_service[1])
                if isinstance(current_service, (list, tuple))
                and len(current_service) >= 2
                else ""
            )
            saved_token = account_client.store.load()

            _xiaoai_log.warning(
                "XiaoAI polling authentication rejected (HTTP %d); refreshing micoapi credentials",
                status,
            )
            try:
                refreshed = await account_client.login(
                    "micoapi",
                    force=True,
                    rejected_service_token=rejected_service_token,
                )
                if not refreshed:
                    raise RuntimeError(
                        account_client.login_error
                        or "micoapi credential refresh failed"
                    )
                await self._replace_poll_session()
                self.poll_auth_recovery_failures = 0
                self.poll_consecutive_errors = 0
                _xiaoai_log.debug(
                    "XiaoAI polling authentication recovered; watcher will continue"
                )
                return True
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                self.poll_auth_recovery_failures += 1
                # EmbeddedMiAccount.login clears the store on failure. Restore the
                # previously valid file so a transient login endpoint failure does
                # not destroy the user's ~/.mi.token.
                if isinstance(saved_token, dict) and saved_token:
                    account_client.token = saved_token
                    account_client.store.save(saved_token)
                _xiaoai_log.error(
                    "XiaoAI polling authentication recovery failed: attempt=%d/%d error=%s",
                    self.poll_auth_recovery_failures,
                    self.config.poll_auth_recovery_max_attempts,
                    exc,
                )
                return False

    async def _shutdown(self):
        for task_name in (
            "watcher_task",
            "local_status_task",
            "local_native_pause_task",
        ):
            task = getattr(self, task_name)
            if task is not None:
                task.cancel()
                await asyncio.gather(task, return_exceptions=True)
                setattr(self, task_name, None)
        await self.cancel_active_turn("bridge_shutdown")
        await self.audio_server.stop()
        for session in (self.poll_session, self.mi_session):
            if session is not None and not session.closed:
                await session.close()
        _xiaoai_log.debug("XiaoAI embedded bridge stopped")

    async def _initialize_device(self):
        mina_service = self.mina_service
        if mina_service is None:
            raise RuntimeError("Xiaomi MiNA service is not initialized")
        devices = await mina_service.device_list()
        for item in devices:
            if self.config.mi_did:
                if str(item.get("miotDID", "")) != self.config.mi_did:
                    continue
            elif item.get("hardware") != self.config.hardware:
                continue
            self.device_id = str(item.get("deviceID") or "")
            if self.device_id:
                break
        if not self.device_id:
            raise RuntimeError(f"Cannot find Xiaomi hardware {self.config.hardware!r}")

    async def _watch_conversations(self):
        _xiaoai_log.debug("[%s] XiaoAI watcher started", self.config.name)
        transient_types = (
            aiohttp.ClientConnectionError,  # pyright: ignore[reportAttributeAccessIssue, reportOptionalMemberAccess, reportArgumentType]
            aiohttp.ServerTimeoutError,  # pyright: ignore[reportAttributeAccessIssue, reportOptionalMemberAccess, reportArgumentType]
            asyncio.TimeoutError,
            OSError,
        )
        retryable_http = {408, 425, 429, 500, 502, 503, 504}
        retryable_api_codes = {999}

        while not self.stop_event.is_set():
            if not await self._wait_for_cloud_poll_permission():
                return
            started = time.monotonic()
            extra_backoff = 0.0
            try:
                record = await self._get_latest_record()
                self.poll_consecutive_errors = 0
                self.poll_auth_recovery_failures = 0
                if record:
                    _xiaoai_log.debug(
                        "[%s] XiaoAI new record accepted: query=%r answers=%r request_id=%r time=%r",
                        self.config.name,
                        record.get("query"),
                        record.get("answers"),
                        record.get("requestId"),
                        record.get("time"),
                    )
                    try:
                        await self._handle_record(record)
                    finally:
                        # _get_latest_record already committed this identity to
                        # the de-duplication watermark. Consume the generation
                        # even if record handling fails; otherwise the pending
                        # generation polls forever with no retryable record.
                        self.cloud_poll_consumed_generation = max(
                            self.cloud_poll_consumed_generation,
                            self.cloud_poll_generation,
                        )
            except asyncio.CancelledError:
                _xiaoai_log.debug("XiaoAI conversation watcher cancelled")
                raise
            except XiaoAIPollFatalError as exc:
                self.poll_error_count += 1
                self.poll_consecutive_errors += 1
                if exc.status in (401, 403):
                    if await self._recover_poll_auth(exc.status):
                        await asyncio.sleep(self.config.poll_min_interval)
                        continue
                    _xiaoai_log.error(
                        "XiaoAI polling authentication could not be recovered: "
                        "poll=%d status=%d error=%s",
                        self.poll_count,
                        exc.status,
                        exc,
                    )
                    await asyncio.to_thread(_notify_xiaoai_auth_failure, 401)
                    return
                if exc.status in retryable_api_codes:
                    # API code 999 is a transient Xiaomi business-layer failure,
                    # not an authentication rejection. Rebuild only the polling
                    # session/cookie jar, then keep the watcher alive with the
                    # same bounded exponential backoff used for network failures.
                    try:
                        await self._replace_poll_session()
                        session_rebuilt = True
                    except asyncio.CancelledError:
                        raise
                    except Exception as session_exc:
                        session_rebuilt = False
                        _xiaoai_log.warning(
                            "XiaoAI poll session rebuild failed after API error: "
                            "poll=%d status=%d error=%s",
                            self.poll_count,
                            exc.status,
                            str(session_exc).replace("\n", " ")[:500],
                        )

                    extra_backoff = min(
                        self.config.poll_error_backoff_max,
                        float(2 ** min(self.poll_consecutive_errors - 1, 5)),
                    )
                    _xiaoai_log.debug(
                        "XiaoAI poll retryable API error: poll=%d status=%d "
                        "consecutive=%d session_rebuilt=%s retry_in=%.1fs "
                        "error=%s",
                        self.poll_count,
                        exc.status,
                        self.poll_consecutive_errors,
                        session_rebuilt,
                        extra_backoff,
                        str(exc).replace("\n", " ")[:500],
                    )
                elif exc.status in retryable_http:
                    extra_backoff = min(
                        self.config.poll_error_backoff_max,
                        float(2 ** min(self.poll_consecutive_errors - 1, 5)),
                    )
                    _xiaoai_log.warning(
                        "XiaoAI poll retryable HTTP error: poll=%d status=%d "
                        "consecutive=%d retry_in=%.1fs",
                        self.poll_count,
                        exc.status,
                        self.poll_consecutive_errors,
                        extra_backoff,
                    )
                else:
                    _xiaoai_log.error(
                        "XiaoAI conversation polling stopped: poll=%d status=%d error=%s",
                        self.poll_count,
                        exc.status,
                        exc,
                    )
                    return
            except transient_types as exc:
                self.poll_error_count += 1
                self.poll_consecutive_errors += 1
                extra_backoff = min(
                    self.config.poll_error_backoff_max,
                    float(2 ** min(self.poll_consecutive_errors - 1, 5)),
                )
                _xiaoai_log.warning(
                    "XiaoAI poll transient network error: poll=%d errors=%d "
                    "consecutive=%d retry_in=%.1fs error=%s",
                    self.poll_count,
                    self.poll_error_count,
                    self.poll_consecutive_errors,
                    extra_backoff,
                    exc,
                )
            except Exception as exc:
                self.poll_error_count += 1
                self.poll_consecutive_errors += 1
                extra_backoff = min(
                    self.config.poll_error_backoff_max,
                    float(2 ** min(self.poll_consecutive_errors - 1, 5)),
                )
                # Unexpected errors retain a traceback for diagnostics.
                _xiaoai_log.exception(
                    "XiaoAI conversation poll unexpected failure: poll=%d "
                    "errors=%d consecutive=%d retry_in=%.1fs error=%s",
                    self.poll_count,
                    self.poll_error_count,
                    self.poll_consecutive_errors,
                    extra_backoff,
                    exc,
                )

            elapsed = time.monotonic() - started
            delay = max(
                self.config.poll_min_interval,
                self.config.poll_interval - elapsed,
                extra_backoff,
            )
            await asyncio.sleep(delay)

    async def _get_latest_record(self):
        account_client = self.account_client
        poll_session = self.poll_session
        if account_client is None or poll_session is None:
            raise RuntimeError("Xiaomi polling is not initialized")
        self.poll_count += 1
        request_timestamp = int(time.time() * 1000)
        url = XIAOAI_LATEST_ASK_API.format(
            hardware=self.config.hardware,
            timestamp=request_timestamp,
        )
        cookies = account_client.service_cookies("micoapi")
        # userprofile.mina.mi.com expects deviceId to identify the selected
        # XiaoAI speaker.  The account-login deviceId is only a login/session
        # identifier and returns an empty records list here.
        account_device_id = str(cookies.get("deviceId") or "")
        cookies["deviceId"] = self.device_id
        should_heartbeat = self.config.poll_debug and (
            self.poll_count == 1 or self.poll_count % self.config.poll_log_every == 0
        )
        if should_heartbeat:
            _xiaoai_log.debug(
                "[%s] XiaoAI poll request: poll=%d url=%s cookie_names=%s "
                "speaker_device_id=%s account_device_id_matches_speaker=%s "
                "last_timestamp=%s",
                self.config.name,
                self.poll_count,
                url,
                sorted(cookies.keys()),
                self.device_id,
                account_device_id == self.device_id,
                self.last_timestamp,
            )

        # Pass cookies explicitly. This avoids relying on CookieJar domain/path
        # inference for userprofile.mina.mi.com.
        async with poll_session.get(url, cookies=cookies) as response:
            self.last_poll_status = response.status
            raw = await response.read()

        if should_heartbeat:
            _xiaoai_log.debug(
                "XiaoAI poll heartbeat: poll=%d status=%s records_pending bytes=%d",
                self.poll_count,
                self.last_poll_status,
                len(raw),
            )
        elif self.last_poll_status != 200:
            _xiaoai_log.warning(
                "XiaoAI poll HTTP error: status=%s body=%r",
                self.last_poll_status,
                raw[:500].decode("utf-8", errors="replace"),
            )

        if self.last_poll_status != 200:
            body = raw[:500].decode("utf-8", errors="replace")
            raise XiaoAIPollFatalError(
                self.last_poll_status,
                f"latest-ask HTTP {self.last_poll_status}: {body}",
            )

        try:
            payload = json.loads(raw)
        except (TypeError, ValueError, json.JSONDecodeError) as exc:
            raise RuntimeError(
                "latest-ask returned non-JSON content: "
                + raw[:500].decode("utf-8", errors="replace")
            ) from exc
        if not isinstance(payload, dict):
            raise RuntimeError(
                f"latest-ask returned {type(payload).__name__}, expected object"
            )

        api_code = payload.get("code")
        if api_code not in (None, 0):
            message = str(payload.get("message") or "latest-ask API error")
            try:
                status = int(api_code)
            except (TypeError, ValueError):
                status = 500
            raise XiaoAIPollFatalError(
                status,
                f"latest-ask API code={api_code!r}: {message}",
            )
        data = payload.get("data")
        try:
            decoded = json.loads(data) if isinstance(data, str) else data
        except (TypeError, ValueError, json.JSONDecodeError) as exc:
            raise RuntimeError(
                f"latest-ask data is not valid JSON: {str(data)[:500]!r}"
            ) from exc
        records = decoded.get("records", []) if isinstance(decoded, dict) else []
        if not isinstance(records, list):
            raise RuntimeError(
                f"latest-ask records has type {type(records).__name__}, expected list"
            )

        self.poll_success_count += 1
        if should_heartbeat:
            first = records[0] if records and isinstance(records[0], dict) else None
            _xiaoai_log.debug(
                "XiaoAI poll decoded: poll=%d api_code=%r records=%d "
                "first_query=%r first_answers=%r first_time=%r first_request_id=%r",
                self.poll_count,
                api_code,
                len(records),
                first.get("query") if first else None,
                first.get("answers") if first else None,
                first.get("time") if first else None,
                first.get("requestId") if first else None,
            )
        if not records:
            return None

        startup_pending_generation = (
            self.last_timestamp == 0
            and self.cloud_poll_consumed_generation < self.cloud_poll_generation
            and self.cloud_poll_trigger_timestamp_ms > 0
        )
        minimum_candidate_timestamp = 0
        if self.last_timestamp == 0 and not startup_pending_generation:
            # With no local native-play edge, the first non-empty snapshot is
            # historical state and must never be replayed after process startup.
            baseline_timestamp = 0
            for item in records:
                if not isinstance(item, dict):
                    continue
                try:
                    timestamp = int(item.get("time") or 0)
                except (TypeError, ValueError):
                    timestamp = 0
                request_id = str(item.get("requestId") or "")
                baseline_timestamp = max(baseline_timestamp, timestamp)
                self.seen_utterances.append((request_id, timestamp))
            self.last_timestamp = baseline_timestamp
            self.last_poll_record_time = baseline_timestamp
            _xiaoai_log.debug(
                "[%s] XiaoAI poll baseline primed: reason=startup records=%d "
                "last_timestamp=%s; polling continues",
                self.config.name,
                len(records),
                self.last_timestamp,
            )
            return None
        if startup_pending_generation:
            # A local 0->1 edge raced the first cloud snapshot. Do not absorb
            # the whole response: the current utterance may already be present.
            # Mark only records clearly older than the edge as startup history,
            # then let the normal candidate selector accept the current one.
            minimum_candidate_timestamp = max(
                1, self.cloud_poll_trigger_timestamp_ms - 5000
            )
            baseline_timestamp = 0
            for item in records:
                if not isinstance(item, dict):
                    continue
                try:
                    timestamp = int(item.get("time") or 0)
                except (TypeError, ValueError):
                    timestamp = 0
                if timestamp >= minimum_candidate_timestamp:
                    continue
                request_id = str(item.get("requestId") or "")
                baseline_timestamp = max(baseline_timestamp, timestamp)
                self.seen_utterances.append((request_id, timestamp))
            self.last_timestamp = baseline_timestamp
            self.last_poll_record_time = baseline_timestamp
            _xiaoai_log.debug(
                "[%s] XiaoAI startup baseline deferred to pending generation: "
                "generation=%d trigger_time=%d candidate_from=%d baseline=%d",
                self.config.name,
                self.cloud_poll_generation,
                self.cloud_poll_trigger_timestamp_ms,
                minimum_candidate_timestamp,
                baseline_timestamp,
            )

        # The API returns up to two records, but records[0] is not guaranteed to
        # be the newest one. Inspect every returned object and select the newest
        # unseen record newer than our watermark. Otherwise an old first entry
        # can hide the current utterance in records[1].
        candidates = []
        for index, item in enumerate(records):
            if not isinstance(item, dict):
                _xiaoai_log.warning(
                    "XiaoAI record is not an object: index=%d value=%r", index, item
                )
                continue
            try:
                timestamp = int(item.get("time") or 0)
            except (TypeError, ValueError):
                timestamp = 0
            request_id = str(item.get("requestId") or "")
            identity = (request_id, timestamp)
            if minimum_candidate_timestamp and timestamp < minimum_candidate_timestamp:
                continue
            if timestamp <= self.last_timestamp:
                if should_heartbeat:
                    _xiaoai_log.debug(
                        "XiaoAI record skipped as old: index=%d record_time=%s "
                        "last_timestamp=%s query=%r",
                        index,
                        timestamp,
                        self.last_timestamp,
                        item.get("query"),
                    )
                continue
            if identity in self.seen_utterances:
                if should_heartbeat:
                    _xiaoai_log.debug(
                        "XiaoAI record skipped as duplicate: index=%d identity=%r",
                        index,
                        identity,
                    )
                continue
            candidates.append((timestamp, index, identity, item))

        if not candidates:
            return None

        timestamp, index, identity, record = max(
            candidates, key=lambda candidate: (candidate[0], -candidate[1])
        )
        self.last_poll_record_time = timestamp
        self.last_timestamp = timestamp
        self.seen_utterances.append(identity)
        if should_heartbeat:
            _xiaoai_log.debug(
                "XiaoAI record selected: index=%d record_time=%s query=%r eligible=%d",
                index,
                timestamp,
                record.get("query"),
                len(candidates),
            )
        return record

    async def _handle_record(self, record):
        query = str(record.get("query") or "").strip()
        if not query:
            return

        now = time.monotonic()
        if query == XIAOAI_WAKEUP_KEYWORD:
            _xiaoai_log.debug("XiaoAI synthetic wake record ignored")
            return

        explicit_keyword = any(
            keyword and query.casefold().startswith(keyword.casefold())
            for keyword in self.config.keywords
        )

        # The local watcher has already sent play_pause before this cloud record
        # arrives. Join/confirm that same generation once before choosing the
        # only two business paths: direct Edge-TTS or model handling.
        await self._interrupt_native_answer()
        first_answer_text = self._first_answer_tts_text(record)
        folded_query = query.casefold()
        native_keyword = next(
            (
                keyword
                for keyword in self.config.native_keywords
                if keyword and keyword.casefold() in folded_query
            ),
            None,
        )
        _xiaoai_log.debug(
            "[%s] XiaoAI native keyword decision: query=%r answer=%r "
            "keywords=%r matched=%r",
            self.config.name,
            query,
            first_answer_text,
            self.config.native_keywords,
            native_keyword,
        )
        if native_keyword is not None:
            # Replay Xiaomi's short factual answer through the normal Edge-TTS
            # turn pipeline. active_turn is installed before playback starts, so
            # the LAN watcher cannot pause our audio.
            _xiaoai_log.debug(
                "[%s] XiaoAI first answer routed to Edge-TTS: query=%r answer=%r matched=%r",
                self.config.name,
                query,
                first_answer_text,
                native_keyword,
            )
            await self.start_turn(
                query,
                player_already_stopped=True,
                direct_answer=first_answer_text,
            )
            return

        if not explicit_keyword and not self.config.trigger_without_keyword:
            _xiaoai_log.debug(
                "[%s] XiaoAI query ignored without explicit keyword: query=%r keywords=%r",
                self.config.name,
                query,
                self.config.keywords,
            )
            return

        # Any non-synthetic query proves that the microphone captured speech.

        if now < self.suppress_records_until:
            _xiaoai_log.debug("XiaoAI record suppressed after wakeup: %r", query)
            return

        if query.strip() in self.config.new_conversation:
            _xiaoai_log.debug("XiaoAI model conversation reset requested")
            async with self.conversation_lock:
                self.conversation_generation += 1
                reset_generation = self.conversation_generation
                self.doubao_conversation_id = ""
                self.qwen_conversation_id = ""
                self.history.clear()
                self.pending_doubao_query = ""
                self.pending_doubao_query_epoch = 0
                self.pending_doubao_replay_count = 0
            await self.cancel_active_turn("new_conversation")
            self.last_accepted_query = query
            self.last_accepted_query_at = now
            await self._stop_xiaomi_player()
            async with self.conversation_lock:
                still_current = reset_generation == self.conversation_generation
            if still_current:
                await self._start_relisten_cycle(player_idle_confirmed=False)
            return

        # Always-on dialog mode: every non-synthetic, non-native utterance is
        # eligible without start/end conversation commands.

        forwarded = self._strip_keyword(query) if explicit_keyword else query
        normalized = re.sub(r"\s+", "", forwarded).strip("，,。.!！？?")
        previous = re.sub(r"\s+", "", self.last_accepted_query).strip("，,。.!！？?")

        # Xiaomi can publish the same utterance repeatedly with a different
        # requestId/time while its native TTS state changes.  Restarting the
        # turn on each update cancels the audio after the first syllables.
        if (
            normalized
            and normalized == previous
            and now - self.last_accepted_query_at < self.config.query_debounce_seconds
        ):
            _xiaoai_log.debug("XiaoAI duplicate utterance ignored: %r", forwarded)
            return

        if forwarded in self.config.stop_phrases:
            _xiaoai_log.debug("XiaoAI stop command received")
            await self.cancel_active_turn("user_stop_command")
            return

        active = self.active_turn
        if active is not None and not active.cancel_event.is_set():
            # Latest query wins. During model cold start or active playback,
            # a newly received utterance supersedes the current turn instead
            # of being ignored.
            _xiaoai_log.debug(
                "XiaoAI superseding active turn %s with newer query: %r",
                active.epoch,
                forwarded,
            )

        if not forwarded:
            return

        self.last_accepted_query = normalized
        self.last_accepted_query_at = now
        _xiaoai_log.debug("XiaoAI ask: %s", forwarded)

        await self.start_turn(
            forwarded,
            player_already_stopped=True,
        )

    @staticmethod
    def _first_answer_tts_text(record) -> str:
        answers = record.get("answers") if isinstance(record, dict) else None
        if not isinstance(answers, list):
            return ""
        for answer in answers:
            if (
                not isinstance(answer, dict)
                or str(answer.get("type") or "").upper() != "TTS"
            ):
                continue
            tts = answer.get("tts")
            if not isinstance(tts, dict):
                continue
            text = str(tts.get("text") or "").strip()
            if text:
                return text
        return ""

    def _strip_keyword(self, query):
        for keyword in sorted(self.config.keywords, key=len, reverse=True):
            if query.lower().startswith(keyword.lower()):
                return query[len(keyword) :].strip(" ，,。.!！？?")
        return query.strip()

    async def start_turn(
        self,
        query,
        *,
        player_already_stopped=False,
        auth_replay=False,
        direct_answer="",
    ):
        async with self.conversation_lock:
            conversation_generation = self.conversation_generation
            doubao_conversation_id = self.doubao_conversation_id
        async with self.turn_lock:
            old = self.active_turn
            self.next_epoch += 1
            turn = XiaoAITurn(
                self.next_epoch,
                query,
                conversation_generation=conversation_generation,
                doubao_conversation_id=doubao_conversation_id,
                auth_replay=bool(auth_replay),
                direct_answer=str(direct_answer or "").strip(),
            )
            self.active_turn = turn
            if old:
                old.cancel_event.set()
                old.phase = XiaoAITurnPhase.SUPERSEDED
        if old:
            await self._cancel_turn_resources(old)
        if not player_already_stopped:
            await self._stop_xiaomi_player()
        turn.task = asyncio.create_task(self._run_turn(turn))

    async def cancel_active_turn(self, reason):
        async with self.turn_lock:
            turn = self.active_turn
            self.active_turn = None
            if turn is None:
                return
            turn.cancel_event.set()
            turn.phase = XiaoAITurnPhase.CANCELLING
            turn.terminal_reason = reason
        await self._cancel_turn_resources(turn)
        turn.phase = XiaoAITurnPhase.CANCELLED

    async def _cancel_turn_resources(self, turn):
        if turn.doubao_request_committed:
            _doubao_log.warning(
                "XiaoAI cancelling committed Doubao turn: "
                "epoch=%s conv=%s generated_chars=%s phase=%s",
                turn.epoch,
                str(turn.doubao_conversation_id or "")[:16] or "new",
                len(turn.generated_text),
                turn.phase,
            )
        await self._stop_xiaomi_player()
        if turn.encoder:
            await turn.encoder.abort()
        elif turn.playback:
            await turn.playback.abort()
        current = asyncio.current_task()
        tasks = [turn.llm_task, turn.tts_task, turn.eof_task, turn.task]
        for task in tasks:
            if task and task is not current and not task.done():
                task.cancel()
        await asyncio.gather(
            *(t for t in tasks if t and t is not current), return_exceptions=True
        )
        self.audio_server.unregister(turn.playback)

    def _is_current(self, turn):
        return self.active_turn is turn and not turn.cancel_event.is_set()

    @staticmethod
    def _player_status_value(status_info) -> int:
        """Return the normalized MiNA player status, or -1 if unavailable."""
        if not isinstance(status_info, dict):
            return -1
        try:
            return int(status_info.get("status", -1))
        except (TypeError, ValueError):
            return -1

    async def _run_turn(self, turn):
        speech_queue = asyncio.Queue(maxsize=max(1, self.config.speech_queue_size))
        playback, audio_url = self.audio_server.create_playback(turn.epoch)
        encoder = _m_ve_xiaoai_audio_server.XiaoAIContinuousMP3Encoder(
            playback, self.config
        )
        turn.playback = playback
        turn.encoder = encoder
        turn.phase = XiaoAITurnPhase.GENERATING
        try:
            await encoder.start()
            turn.tts_task = asyncio.create_task(
                self._tts_worker(turn, speech_queue, encoder)
            )
            producer = (
                self._publish_direct_answer(turn, speech_queue)
                if turn.direct_answer
                else self._stream_llm_chunks(turn, speech_queue)
            )
            turn.llm_task = asyncio.create_task(
                producer,
                name=(
                    f"xiaoai-direct-answer-{turn.epoch}"
                    if turn.direct_answer
                    else f"xiaoai-model-answer-{turn.epoch}"
                ),
            )

            def publish_speech_eof(future):
                del future
                if turn.cancel_event.is_set():
                    return
                try:
                    speech_queue.put_nowait(None)
                except asyncio.QueueFull:
                    turn.eof_task = asyncio.create_task(
                        speech_queue.put(None),
                        name=f"xiaoai-eof-{turn.epoch}",
                    )

            turn.llm_task.add_done_callback(publish_speech_eof)

            # Wait for audio readiness while also observing producer/consumer
            # failures.  A failed TTS worker must not leave the LLM blocked on a
            # full speech queue until the generic prebuffer timeout expires.
            audio_attempts = self.config.prebuffer_audio_retries + 1
            for audio_attempt in range(1, audio_attempts + 1):
                prebuffer_task = asyncio.create_task(
                    playback.buffer.prebuffer_ready.wait(),
                    name=f"xiaoai-prebuffer-{turn.epoch}-{audio_attempt}",
                )
                timed_out = False
                try:
                    deadline = time.monotonic() + self.config.prebuffer_timeout
                    while not prebuffer_task.done():
                        if turn.cancel_event.is_set() or not self._is_current(turn):
                            raise asyncio.CancelledError

                        workers = (
                            ("llm", turn.llm_task),
                            ("tts", turn.tts_task),
                        )
                        for worker_name, maybe_worker in workers:
                            if maybe_worker is None:
                                raise RuntimeError(
                                    f"XiaoAI {worker_name} worker was not initialized"
                                )
                            worker = maybe_worker
                            if not worker.done():
                                continue
                            if worker.cancelled():
                                raise asyncio.CancelledError
                            worker_error = worker.exception()
                            if worker_error is not None:
                                if isinstance(worker_error, XiaoAIHandledTurnError):
                                    raise worker_error
                                raise RuntimeError(
                                    f"XiaoAI {worker_name} worker failed before audio: "
                                    f"{worker_error}"
                                ) from worker_error

                        # A normally completed TTS worker cannot produce more audio.
                        tts_task = turn.tts_task
                        if tts_task is None:
                            raise RuntimeError("XiaoAI TTS worker was not initialized")
                        if tts_task.done():
                            break

                        remaining = deadline - time.monotonic()
                        if remaining <= 0:
                            timed_out = True
                            break

                        waiters: set[asyncio.Task] = {prebuffer_task}
                        for maybe_worker in (turn.llm_task, turn.tts_task):
                            if maybe_worker is not None and not maybe_worker.done():
                                waiters.add(maybe_worker)
                        done, pending = await asyncio.wait(
                            waiters,
                            timeout=remaining,
                            return_when=asyncio.FIRST_COMPLETED,
                        )
                        del pending
                        if not done:
                            timed_out = True
                            break
                finally:
                    if not prebuffer_task.done():
                        prebuffer_task.cancel()
                    await asyncio.gather(prebuffer_task, return_exceptions=True)

                if playback.buffer.buffered_bytes > 0:
                    break

                if not timed_out or audio_attempt >= audio_attempts:
                    if timed_out:
                        raise TimeoutError(
                            "XiaoAI audio prebuffer timed out after "
                            f"{audio_attempts} audio pipeline attempt(s) x "
                            f"{self.config.prebuffer_timeout:.1f}s"
                        )
                    break

                # The LLM/browser request remains untouched. Rebuild only the
                # TTS decoder, MP3 encoder, playback buffer, and HTTP audio URL.
                replay_segments = tuple(turn.tts_segments)
                if not replay_segments and not turn.generated_text.strip():
                    raise TimeoutError(
                        "XiaoAI LLM produced no text before the audio prebuffer deadline"
                    )

                _xiaoai_log.warning(
                    "XiaoAI audio prebuffer timeout; rebuilding audio pipeline only: "
                    "epoch=%d attempt=%d/%d replay_segments=%d generated_chars=%d",
                    turn.epoch,
                    audio_attempt + 1,
                    audio_attempts,
                    len(replay_segments),
                    len(turn.generated_text),
                )

                old_tts_task = turn.tts_task
                if old_tts_task is None:
                    raise RuntimeError("XiaoAI TTS worker was not initialized")
                if not old_tts_task.done():
                    old_tts_task.cancel()
                await asyncio.gather(old_tts_task, return_exceptions=True)
                await encoder.abort()
                self.audio_server.unregister(playback)

                if self.config.prebuffer_retry_delay > 0:
                    await asyncio.sleep(self.config.prebuffer_retry_delay)
                if turn.cancel_event.is_set() or not self._is_current(turn):
                    raise asyncio.CancelledError

                playback, audio_url = self.audio_server.create_playback(turn.epoch)
                encoder = _m_ve_xiaoai_audio_server.XiaoAIContinuousMP3Encoder(
                    playback, self.config
                )
                turn.playback = playback
                turn.encoder = encoder
                turn.delivered_text = ""
                await encoder.start()
                turn.tts_task = asyncio.create_task(
                    self._tts_worker(
                        turn,
                        speech_queue,
                        encoder,
                        replay_segments=replay_segments,
                    ),
                    name=f"xiaoai-tts-retry-{turn.epoch}-{audio_attempt + 1}",
                )

            if playback.buffer.buffered_bytes == 0:
                worker_results = await asyncio.gather(
                    turn.llm_task,
                    turn.tts_task,
                    return_exceptions=True,
                )
                for worker_name, result in zip(
                    ("llm", "tts"), worker_results, strict=True
                ):
                    if isinstance(result, asyncio.CancelledError):
                        raise result
                    if isinstance(result, XiaoAIHandledTurnError):
                        raise result
                    if isinstance(result, BaseException):
                        raise RuntimeError(
                            f"XiaoAI {worker_name} worker failed before audio: {result}"
                        ) from result
                raise RuntimeError(
                    "LLM completed without producing speakable text/audio"
                )
            mina_service = self.mina_service
            if mina_service is None:
                raise RuntimeError("Xiaomi MiNA service is not initialized")
            await mina_service.play_stream_url(self.device_id, audio_url, media_type=1)
            await asyncio.wait_for(
                playback.consumer_started.wait(), self.config.audio_connect_timeout
            )
            turn.speaker_started_at = time.monotonic()
            turn.phase = XiaoAITurnPhase.SPEAKING

            async def await_generation_pipeline():
                await turn.llm_task
                await turn.tts_task

            pipeline_task = asyncio.create_task(
                await_generation_pipeline(),
                name=f"xiaoai-pipeline-{turn.epoch}",
            )
            consumer_failure_task = asyncio.create_task(
                playback.consumer_failed.wait(),
                name=f"xiaoai-consumer-failure-{turn.epoch}",
            )
            try:
                done, pending = await asyncio.wait(
                    {pipeline_task, consumer_failure_task},
                    return_when=asyncio.FIRST_COMPLETED,
                )
                del pending
                if consumer_failure_task in done and consumer_failure_task.result():
                    raise RuntimeError(
                        playback.consumer_error or "Xiaomi audio consumer disconnected"
                    )
                await pipeline_task
                await asyncio.wait_for(
                    playback.consumer_done.wait(), self.config.playback_timeout
                )
            finally:
                for waiter in (pipeline_task, consumer_failure_task):
                    if not waiter.done():
                        waiter.cancel()
                await asyncio.gather(
                    pipeline_task,
                    consumer_failure_task,
                    return_exceptions=True,
                )

            if not self._is_current(turn):
                return

            # consumer_done means the speaker finished downloading the MP3,
            # not that its speaker finished playing the buffered sound.
            total_audio = encoder.audio_duration_seconds
            audible_elapsed = max(0.0, time.monotonic() - turn.speaker_started_at)
            drain_seconds = min(
                self.config.playback_drain_max,
                max(
                    0.0,
                    total_audio - audible_elapsed + self.config.playback_drain_margin,
                ),
            )
            if drain_seconds > 0:
                _xiaoai_log.debug(
                    "XiaoAI finishing playback: remaining=%.2fs total=%.2fs",
                    drain_seconds,
                    total_audio,
                )
                if not await self._wait_interruptibly(turn, drain_seconds):
                    return

            if not self._is_current(turn):
                return

            # Local MP3 duration is the primary clock. MiNA status only confirms
            # the uncertain decoder/hardware tail, with a strict timeout.
            await self._confirm_model_playback_idle(turn)
            if not self._is_current(turn):
                return
            turn.phase = XiaoAITurnPhase.COMPLETED
            _xiaoai_log.debug(
                "XiaoAI answer completed: chars=%d", len(turn.generated_text)
            )
            self._commit_completed_turn(turn)
            async with self.conversation_lock:
                conversation_generation = self.conversation_generation
            async with self.turn_lock:
                if self.active_turn is turn:
                    self.active_turn = None
            # Every completed model answer opens exactly one new listening
            # window after audible playback has drained.
            await self._stop_xiaomi_player()
            async with self.conversation_lock:
                if conversation_generation != self.conversation_generation:
                    return
            await self._start_relisten_cycle(player_idle_confirmed=True)
        except asyncio.CancelledError:
            turn.cancel_event.set()
            await encoder.abort()
            raise
        except XiaoAIHandledTurnError as exc:
            turn.cancel_event.set()
            turn.phase = XiaoAITurnPhase.FAILED
            turn.terminal_reason = str(exc)
            await encoder.abort()
            await self._stop_xiaomi_player()
            if exc.error_type == "doubao_verification_required":
                if turn.auth_replay:
                    # One Firefox refresh permits exactly one automatic replay.
                    # If that replay is challenged again, stop here instead of
                    # re-arming AUTH_REQUIRED and looping with the same capture.
                    self.pending_doubao_query = ""
                    self.pending_doubao_query_epoch = 0
                    _xiaoai_log.warning(
                        "XiaoAI auth replay was challenged again; automatic "
                        "replay disabled until a new user question: epoch=%d chars=%d",
                        turn.epoch,
                        len(turn.query),
                    )
                else:
                    self.pending_doubao_query = turn.query
                    self.pending_doubao_query_epoch = turn.epoch
                    _doubao_log.debug(
                        "XiaoAI saved challenged Doubao question for one replay "
                        "after the next Firefox sync: epoch=%d chars=%d",
                        turn.epoch,
                        len(turn.query),
                    )
            _xiaoai_log.warning(
                "XiaoAI turn %d paused: type=%s code=%s message=%s",
                turn.epoch,
                exc.error_type,
                exc.code,
                re.sub(r"\s+", " ", str(exc)).strip()[:1000],
            )
            async with self.turn_lock:
                if self.active_turn is turn:
                    self.active_turn = None
        except Exception as exc:
            turn.cancel_event.set()
            turn.phase = XiaoAITurnPhase.FAILED
            turn.terminal_reason = str(exc)
            await encoder.abort()
            await self._stop_xiaomi_player()

            # Expected upstream/runtime failures should be concise operational
            # errors, not multi-level tracebacks.  Walk to the originating
            # exception and collapse whitespace so logs remain one line.
            root_exc = exc
            seen_exc_ids = set()
            while id(root_exc) not in seen_exc_ids:
                cause = root_exc.__cause__
                if cause is None:
                    break
                seen_exc_ids.add(id(root_exc))
                root_exc = cause
            error_message = re.sub(r"\s+", " ", str(root_exc or exc)).strip()
            if not error_message:
                error_message = type(root_exc).__name__
            _xiaoai_log.error(
                "XiaoAI turn %d failed: %s",
                turn.epoch,
                error_message[:1000],
            )
            async with self.turn_lock:
                if self.active_turn is turn:
                    self.active_turn = None
        finally:
            for task in (turn.llm_task, turn.tts_task, turn.eof_task):
                if task and not task.done():
                    task.cancel()
            await asyncio.gather(
                *(t for t in (turn.llm_task, turn.tts_task, turn.eof_task) if t),
                return_exceptions=True,
            )
            self.audio_server.unregister(playback)

    async def _stream_doubao_chunks(self, turn, speech_queue):
        """Generate one XiaoAI answer through DoubaoRuntime with true streaming.

        Consumes the streaming event queue so coalescer + TTS can start as soon
        as the first delta arrives, instead of waiting for the full response.
        """
        coalescer = SpeechChunkCoalescer(
            first_chars=self.config.first_speech_chars,
            target_chars=self.config.speech_target_chars,
            max_chars=self.config.speech_max_chars,
        )
        # Doubao owns conversation history server-side. Each request sends only
        # the current utterance; conversation_id selects the server context.
        # The voice response instruction is prefixed only on the first turn.
        conversation_id = turn.doubao_conversation_id
        # Browser chat backends expose a normal user input box, not a distinct
        # OpenAI-style system role.  Prefixing XIAOAI_SYSTEM_PROMPT here would
        # turn the system instruction into part of the user's first message.
        prompt = turn.query
        _doubao_log.debug(
            "XiaoAI Doubao turn snapshot: epoch=%s generation=%s conv=%s "
            "query_chars=%d prompt_chars=%d system_prompt_injected=%s",
            turn.epoch,
            turn.conversation_generation,
            str(conversation_id or "")[:16] or "new",
            len(turn.query),
            len(prompt),
            prompt != turn.query,
        )
        future, event_queue = DOUBAO_RUNTIME.submit_chat_stream(
            prompt,
            conversation_id,
        )
        saw_image = False
        try:
            event_count = 0
            deadline = time.monotonic() + DOUBAO_STREAM_FIRST_EVENT_TIMEOUT
            while True:
                if not self._is_current(turn) or SERVER_SHUTTING_DOWN.is_set():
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
                            raise RuntimeError(
                                f"Doubao XiaoAI stream failed: {exc}"
                            ) from exc
                        break
                    if time.monotonic() >= deadline:
                        raise RuntimeError(
                            f"Doubao XiaoAI stream timeout: first_event={event_count == 0}"
                        ) from None
                    continue
                event_count += 1
                deadline = time.monotonic() + DOUBAO_STREAM_IDLE_TIMEOUT
                kind = event.get("type")
                if kind in {"meta", "suggestion"}:
                    continue
                if kind == "conversation":
                    conv_id = str(event.get("conversation_id", "") or "").strip()
                    if conv_id:
                        turn.doubao_request_committed = True
                        async with self.conversation_lock:
                            if (
                                self._is_current(turn)
                                and turn.conversation_generation
                                == self.conversation_generation
                            ):
                                self.doubao_conversation_id = conv_id
                                turn.doubao_conversation_id = conv_id
                            else:
                                _doubao_log.warning(
                                    "Ignored stale Doubao conversation update: "
                                    "epoch=%s turn_generation=%s current_generation=%s conv=%s",
                                    turn.epoch,
                                    turn.conversation_generation,
                                    self.conversation_generation,
                                    conv_id[:16],
                                )
                    continue
                if kind == "delta":
                    text = event.get("content", "")
                    if text:
                        turn.doubao_request_committed = True
                        turn.generated_text += text
                        for chunk in coalescer.feed(text):
                            cleaned = clean_text_for_tts(chunk)
                            if cleaned and self._is_current(turn):
                                await speech_queue.put(cleaned)
                    continue
                if kind == "image":
                    turn.doubao_request_committed = True
                    saw_image = True
                    continue
                if kind == "error":
                    msg = event.get("message", "Doubao stream error")
                    error_type = event.get("error_type", "doubao_error")
                    code = event.get("code")
                    retryable = event.get("retryable")
                    formatted_error = (
                        "Doubao XiaoAI request failed: "
                        f"type={error_type} code={code} retryable={retryable} "
                        f"message={msg}"
                    )
                    if error_type == "doubao_verification_required":
                        raise XiaoAIHandledTurnError(
                            formatted_error,
                            error_type=error_type,
                            code=code,
                        )
                    raise RuntimeError(formatted_error)
                if kind == "done":
                    break
                if kind == "bridge_done":
                    if future.done():
                        try:
                            future.result()
                        except concurrent.futures.CancelledError as exc:
                            raise RuntimeError(
                                "Doubao runtime bridge was cancelled"
                            ) from exc
                        except Exception as exc:
                            raise RuntimeError(
                                f"Doubao runtime bridge failed: {exc}"
                            ) from exc
                    raise RuntimeError(
                        "Doubao runtime bridge ended without done/error/shutdown"
                    )
                if kind == "shutdown":
                    raise asyncio.CancelledError
            # XiaoAI is audio-only. If only images were returned, speak a fallback.
            if self._is_current(turn) and not turn.generated_text.strip() and saw_image:
                fallback = "图片已经生成，请在支持图片显示的客户端中查看。"
                turn.generated_text += fallback
                for chunk in coalescer.feed(fallback):
                    cleaned = clean_text_for_tts(chunk)
                    if cleaned and self._is_current(turn):
                        await speech_queue.put(cleaned)
            if self._is_current(turn):
                for chunk in coalescer.finish():
                    cleaned = clean_text_for_tts(chunk)
                    if cleaned:
                        await speech_queue.put(cleaned)
        except asyncio.CancelledError:
            future.cancel()
            coalescer.discard()
            raise
        except Exception:
            future.cancel()
            coalescer.discard()
            raise
        finally:
            if not future.done():
                if "kind" in locals() and kind in {
                    "done",
                    "error",
                    "shutdown",
                    "bridge_done",
                }:
                    try:
                        await asyncio.wait_for(
                            asyncio.wrap_future(future),
                            timeout=2.0,
                        )
                    except (asyncio.TimeoutError, concurrent.futures.CancelledError):
                        future.cancel()
                    except Exception:
                        # The structured queue event is the authoritative result.
                        pass
                else:
                    future.cancel()

    async def _stream_qwen_chunks(self, turn, speech_queue):
        coalescer = SpeechChunkCoalescer(
            first_chars=self.config.first_speech_chars,
            target_chars=self.config.speech_target_chars,
            max_chars=self.config.speech_max_chars,
        )
        conversation_id = self.qwen_conversation_id
        # Keep browser-model input identical to the user's utterance.  Qwen's
        # web chat endpoint likewise has no separate system-message channel.
        prompt = turn.query
        _qwen_log.debug(
            "XiaoAI Qwen browser prompt: conv=%s query_chars=%d "
            "prompt_chars=%d system_prompt_injected=%s",
            str(conversation_id or "")[:16] or "new",
            len(turn.query),
            len(prompt),
            prompt != turn.query,
        )
        future, event_queue = QWEN_BROWSER_RUNTIME.submit_chat_stream(
            prompt, conversation_id
        )
        try:
            deadline = time.monotonic() + QWEN_BROWSER_FIRST_EVENT_TIMEOUT
            while True:
                if not self._is_current(turn) or SERVER_SHUTTING_DOWN.is_set():
                    break
                try:
                    event = await asyncio.to_thread(event_queue.get, True, 1.0)
                except queue.Empty:
                    if future.done():
                        future.result()
                        break
                    if time.monotonic() >= deadline:
                        raise RuntimeError("Qwen XiaoAI stream timeout") from None
                    continue
                deadline = time.monotonic() + QWEN_BROWSER_IDLE_TIMEOUT
                kind = event.get("type")
                if kind == "conversation":
                    chat_id = str(event.get("conversation_id") or "").strip()
                    if chat_id and self._is_current(turn):
                        self.qwen_conversation_id = chat_id
                    continue
                if kind == "delta":
                    text = str(event.get("content") or "")
                    if text:
                        turn.generated_text += text
                        for chunk in coalescer.feed(text):
                            cleaned = clean_text_for_tts(chunk)
                            if cleaned and self._is_current(turn):
                                await speech_queue.put(cleaned)
                    continue
                if kind == "error":
                    raise RuntimeError(
                        "Qwen XiaoAI request failed: "
                        + str(event.get("message") or "browser error")
                    )
                if kind == "done":
                    break
            if self._is_current(turn):
                for chunk in coalescer.finish():
                    cleaned = clean_text_for_tts(chunk)
                    if cleaned:
                        await speech_queue.put(cleaned)
        except asyncio.CancelledError:
            future.cancel()
            coalescer.discard()
            raise
        except Exception:
            future.cancel()
            coalescer.discard()
            raise
        finally:
            if not future.done():
                future.cancel()

    async def _publish_direct_answer(self, turn, speech_queue):
        text = clean_text_for_tts(turn.direct_answer)
        if not text:
            _xiaoai_log.warning(
                "XiaoAI direct answer became empty after TTS cleaning; "
                "falling back to the model"
            )
            turn.direct_answer = ""
            return await self._stream_llm_chunks(turn, speech_queue)
        if not self._is_current(turn):
            return
        turn.generated_text = text
        await speech_queue.put(text)

    async def _stream_llm_chunks(self, turn, speech_queue):
        if self.config.model == "LLM:doubao":
            return await self._stream_doubao_chunks(turn, speech_queue)
        if self.config.model == "LLM:qwen":
            return await self._stream_qwen_chunks(turn, speech_queue)

        coalescer = SpeechChunkCoalescer(
            first_chars=self.config.first_speech_chars,
            target_chars=self.config.speech_target_chars,
            max_chars=self.config.speech_max_chars,
        )
        messages = [
            {"role": "system", "content": self.config.prompt},
            *self.history,
            {"role": "user", "content": turn.query},
        ]
        timeout = aiohttp.ClientTimeout(  # pyright: ignore[reportAttributeAccessIssue, reportOptionalMemberAccess, reportArgumentType]
            total=None,
            sock_connect=10,
            sock_read=None,
        )
        endpoint = f"http://127.0.0.1:{HTTP_PORT}/v1/chat/completions"

        tavily_tool = {
            "type": "function",
            "function": {
                "name": "tavily_search",
                "description": (
                    "Search the live web with Tavily. Use this for current, "
                    "recent, changing, factual, news, product, price, event, "
                    "or other information that may not be in model memory."
                ),
                "parameters": {
                    "type": "object",
                    "properties": {
                        "query": {
                            "type": "string",
                            "description": "A concise web search query.",
                        },
                        "max_results": {
                            "type": "integer",
                            "minimum": 1,
                            "maximum": TAVILY_MAX_RESULTS,
                            "description": "Number of search results.",
                        },
                    },
                    "required": ["query"],
                    "additionalProperties": False,
                },
            },
        }

        async def emit_text(text):
            if not isinstance(text, str) or not text or not self._is_current(turn):
                return
            turn.generated_text += text
            for chunk in coalescer.feed(text):
                cleaned = clean_text_for_tts(chunk)
                if cleaned and self._is_current(turn):
                    await speech_queue.put(cleaned)

        async with aiohttp.ClientSession(timeout=timeout) as session:  # pyright: ignore[reportAttributeAccessIssue, reportOptionalMemberAccess, reportArgumentType]
            # Tool-decision pass is non-streaming so no function JSON or
            # intermediate tool-call text can leak into TTS.
            if self.config.tavily_tool_enabled and TAVILY_API_KEY:
                decision_body = {
                    "model": self.config.model,
                    "messages": messages,
                    "temperature": self.config.temperature,
                    "max_tokens": self.config.max_tokens,
                    "stream": False,
                    "enable_thinking": False,
                    "tools": [tavily_tool],
                    "tool_choice": "auto",
                    "parallel_tool_calls": False,
                    "source": "xiaoai",
                }
                async with session.post(endpoint, json=decision_body) as response:
                    response.raise_for_status()
                    payload = await response.json(content_type=None)
                choices = payload.get("choices") or []
                choice = choices[0] if choices else {}
                assistant_message = choice.get("message") or {}
                tool_calls = assistant_message.get("tool_calls") or []

                if tool_calls:
                    tool_call = tool_calls[0]
                    function = tool_call.get("function") or {}
                    if function.get("name") != "tavily_search":
                        raise RuntimeError(
                            f"Unexpected XiaoAI tool: {function.get('name')!r}"
                        )
                    raw_arguments = function.get("arguments") or "{}"
                    try:
                        arguments = json.loads(raw_arguments)
                    except (TypeError, ValueError, json.JSONDecodeError) as exc:
                        raise RuntimeError(
                            f"Invalid Tavily tool arguments: {raw_arguments!r}"
                        ) from exc
                    query = str(arguments.get("query") or "").strip()
                    if not query:
                        raise RuntimeError("Tavily tool query is empty")
                    try:
                        requested_n = int(
                            arguments.get(
                                "max_results",
                                self.config.tavily_tool_max_results,
                            )
                        )
                    except (TypeError, ValueError):
                        requested_n = self.config.tavily_tool_max_results
                    result_count = max(
                        1,
                        min(
                            self.config.tavily_tool_max_results,
                            requested_n,
                            TAVILY_MAX_RESULTS,
                        ),
                    )
                    _xiaoai_log.debug(
                        "XiaoAI Tavily search: query=%r results=%d",
                        query,
                        result_count,
                    )
                    search_results = await asyncio.wait_for(
                        asyncio.to_thread(search_web_sync, query, result_count),
                        timeout=self.config.tavily_tool_timeout,
                    )
                    tool_content = json.dumps(
                        search_results,
                        ensure_ascii=False,
                    )
                    messages.append(
                        {
                            "role": "assistant",
                            "content": assistant_message.get("content") or "",
                            "tool_calls": tool_calls,
                        }
                    )
                    messages.append(
                        {
                            "role": "tool",
                            "tool_call_id": tool_call.get("id") or "tavily_call",
                            "name": "tavily_search",
                            "content": tool_content,
                        }
                    )
                    # Only the post-tool, final answer is streamed to TTS.
                else:
                    await emit_text(assistant_message.get("content") or "")
                    if self._is_current(turn):
                        for chunk in coalescer.finish():
                            cleaned = clean_text_for_tts(chunk)
                            if cleaned:
                                await speech_queue.put(cleaned)
                    return
            elif self.config.tavily_tool_enabled and not TAVILY_API_KEY:
                _xiaoai_log.warning(
                    "XiaoAI Tavily tool disabled for this turn: "
                    "TAVILY_API_KEY is not configured"
                )

            body = {
                "model": self.config.model,
                "messages": messages,
                "temperature": self.config.temperature,
                "max_tokens": self.config.max_tokens,
                "stream": True,
                "enable_thinking": False,
                "source": "xiaoai",
            }
            async with session.post(endpoint, json=body) as response:
                response.raise_for_status()
                async for raw_line in response.content:
                    if not self._is_current(turn):
                        coalescer.discard()
                        return
                    line = raw_line.decode(errors="replace").strip()
                    if not line.startswith("data:"):
                        continue
                    raw = line[5:].strip()
                    if raw == "[DONE]":
                        break
                    if not raw:
                        continue
                    payload = json.loads(raw)
                    if payload.get("error"):
                        raise RuntimeError(str(payload["error"]))
                    choices = payload.get("choices") or []
                    delta = choices[0].get("delta", {}) if choices else {}
                    content = delta.get("content")
                    if isinstance(content, str) and content:
                        await emit_text(content)

        if self._is_current(turn):
            for chunk in coalescer.finish():
                cleaned = clean_text_for_tts(chunk)
                if cleaned:
                    await speech_queue.put(cleaned)

    async def _tts_worker(
        self,
        turn,
        speech_queue,
        encoder,
        replay_segments: Sequence[str] = (),
    ):
        voice = resolve_voice(self.config.voice)
        speed = parse_tts_speed(self.config.speed)
        rate = (
            f"+{int((speed - 1) * 100)}%"
            if speed >= 1
            else f"-{int((1 - speed) * 100)}%"
        )

        async def synthesize(text: str, *, remember: bool) -> bool:
            if not self._is_current(turn):
                return False
            if remember:
                turn.tts_segments.append(text)
            if await encoder.write_edge_segment(
                text,
                voice=voice,
                rate=rate,
                is_current=lambda: self._is_current(turn),
            ):
                turn.delivered_text += text
                return True
            return False

        for text in replay_segments:
            if not await synthesize(text, remember=False):
                return

        while True:
            text = await speech_queue.get()
            if text is None:
                await encoder.finish()
                return
            if not await synthesize(text, remember=True):
                return

    async def _wait_interruptibly(self, turn, delay: float) -> bool:
        """Wait while the turn remains current; False means cancelled/stale."""
        deadline = time.monotonic() + max(0.0, delay)
        while self._is_current(turn):
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                return True
            try:
                await asyncio.wait_for(
                    turn.cancel_event.wait(),
                    timeout=min(0.25, remaining),
                )
            except asyncio.TimeoutError:
                continue
            return False
        return False

    async def _confirm_model_playback_idle(self, turn) -> None:
        """Confirm the model/Edge-TTS tail locally, with MiNA as fallback."""
        timeout = self.config.playback_status_max_wait
        if timeout <= 0:
            return
        if self.local_miio is not None:
            if await self._wait_local_play_state(0, timeout):
                _xiaoai_log.debug(
                    "XiaoAI model playback idle confirmed over local MiIO"
                )
                if self.config.playback_tail_guard > 0:
                    await self._wait_interruptibly(
                        turn, self.config.playback_tail_guard
                    )
                return
            _xiaoai_log.warning(
                "XiaoAI local model playback idle confirmation unavailable; using MiNA fallback"
            )
        mina_service = self.mina_service
        if mina_service is None or not self.device_id:
            return
        deadline = time.monotonic() + timeout
        idle_count = 0
        poll_count = 0
        while self._is_current(turn) and time.monotonic() < deadline:
            poll_count += 1
            try:
                status_info = await mina_service.player_get_status(self.device_id)
            except Exception:
                _xiaoai_log.debug(
                    "XiaoAI model player status query failed", exc_info=True
                )
                return
            if self.config.player_status_debug:
                _xiaoai_log.debug(
                    "XiaoAI model playback status_info: poll=%d info=%r",
                    poll_count,
                    status_info,
                )
            status = self._player_status_value(status_info)
            if status == 1:
                idle_count = 0
            elif status in (0, 3):
                idle_count += 1
                if idle_count >= self.config.playback_idle_confirmations:
                    _xiaoai_log.debug(
                        "XiaoAI model playback idle confirmed over MiNA: polls=%d confirmations=%d",
                        poll_count,
                        idle_count,
                    )
                    if self.config.playback_tail_guard > 0:
                        await self._wait_interruptibly(
                            turn, self.config.playback_tail_guard
                        )
                    return
            else:
                _xiaoai_log.debug(
                    "XiaoAI model playback status unsupported: %r", status_info
                )
                return
            if not await self._wait_interruptibly(
                turn, self.config.playback_status_poll_interval
            ):
                return
        if self._is_current(turn):
            _xiaoai_log.warning(
                "XiaoAI model playback status confirmation timed out after %.2fs",
                timeout,
            )

    def _local_state_is_fresh(self) -> bool:
        return (
            self.local_play_state in (0, 1)
            and time.monotonic() - self.local_play_state_at
            <= self.config.local_status_stale_after
        )

    async def _wait_for_cloud_poll_permission(self) -> bool:
        """Claim one durable cloud poll request or fall back after LAN failure."""
        while not self.stop_event.is_set():
            if self.local_miio is None:
                return True
            local_fallback_ready = self.local_status_errors >= self.config.local_retries
            if local_fallback_ready:
                return True
            if self.cloud_poll_consumed_generation < self.cloud_poll_generation:
                return True
            self.cloud_poll_event.clear()
            if self.local_status_errors >= self.config.local_retries:
                self.cloud_poll_event.set()
                continue
            if self.cloud_poll_consumed_generation < self.cloud_poll_generation:
                self.cloud_poll_event.set()
                continue
            try:
                await asyncio.wait_for(self.cloud_poll_event.wait(), timeout=0.5)
            except asyncio.TimeoutError:
                pass
        return False

    async def _watch_local_player_status(self):
        local = self.local_miio
        if local is None:
            return
        interval = self.config.local_status_poll_interval
        while not self.stop_event.is_set():
            started = time.monotonic()
            try:
                result = await local.send("get_prop", ["speaker_SpeakerRate"])
                value = result[0] if isinstance(result, list) and result else None
                if value not in (0, 1):
                    raise ValueError(f"unexpected speaker_SpeakerRate: {result!r}")
                previous = self.local_play_state
                self.local_play_state = int(value)
                self.local_play_state_at = time.monotonic()
                self.local_status_errors = 0
                native_play_started = previous != 1 and value == 1
                if native_play_started:
                    self.local_play_generation += 1

                # Start native pause and cloud ask retrieval concurrently.
                # The edge remains the trigger, so persistent status=1 cannot
                # toggle play_pause repeatedly. Voice Edge's own answer has an
                # active turn and must never be interrupted here.
                if native_play_started and self.active_turn is None:
                    self.cloud_poll_generation += 1
                    self.cloud_poll_trigger_timestamp_ms = int(time.time() * 1000)
                    generation = self.local_play_generation
                    previous_pause_task = self.local_native_pause_task
                    if (
                        previous_pause_task is not None
                        and not previous_pause_task.done()
                    ):
                        previous_pause_task.cancel()
                    self.local_native_pause_task = asyncio.create_task(
                        self._pause_native_generation(generation),
                        name=f"xiaoai-local-pause-{generation}",
                    )

                self.local_status_event.set()
                # Wake the cloud watcher. The generation token above survives
                # the concurrent pause changing speaker state back to idle.
                self.cloud_poll_event.set()
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                self.local_status_errors += 1
                self.local_status_event.set()
                # Each local send already performs local_retries UDP attempts.
                # Require that many consecutive failed status samples before
                # enabling cloud fallback, avoiding a remote request for one
                # isolated LAN timeout.
                if self.local_status_errors >= self.config.local_retries:
                    self.cloud_poll_event.set()
                _xiaoai_log.debug(
                    "XiaoAI local status unavailable: consecutive=%d/%d error=%s",
                    self.local_status_errors,
                    self.config.local_retries,
                    f"{type(exc).__name__}: {exc}".replace("\n", " ")[:300],
                )
            delay = max(0.0, interval - (time.monotonic() - started))
            try:
                await asyncio.wait_for(self.stop_event.wait(), timeout=delay)
            except asyncio.TimeoutError:
                pass

    async def _wait_local_play_state(self, target: int, wait_seconds: float) -> bool:
        if self.local_miio is None or wait_seconds <= 0:
            return False
        deadline = time.monotonic() + wait_seconds
        while not self.stop_event.is_set():
            if self._local_state_is_fresh() and self.local_play_state == target:
                return True
            if self.local_status_errors and not self._local_state_is_fresh():
                return False
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                return False
            self.local_status_event.clear()
            if self._local_state_is_fresh() and self.local_play_state == target:
                return True
            try:
                await asyncio.wait_for(
                    self.local_status_event.wait(), timeout=min(remaining, 0.5)
                )
            except asyncio.TimeoutError:
                pass
        return False

    async def _local_send_ok(
        self, method: str, params: list, prop: bool = False
    ) -> bool | Any:
        if self.local_miio is None:
            return False
        try:
            result = await self.local_miio.send(method, params)
            if result:
                if result[0] == "ok":
                    return True
                elif prop:
                    return result[0] if len(result) == 1 else result
            raise RuntimeError(f"unexpected result: {result!r}")
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            _xiaoai_log.debug(
                "XiaoAI local MiIO %s failed; cloud fallback available: %s",
                method,
                f"{type(exc).__name__}: {exc}".replace("\n", " ")[:300],
            )
            return False

    async def _pause_native_generation(self, generation: int) -> bool:
        try:
            paused = bool(await self._local_send_ok("play_pause", []))
            if paused:
                self.local_native_pause_generation = generation
                _xiaoai_log.debug(
                    "[%s] XiaoAI native answer pause sent concurrently: generation=%d",
                    self.config.name,
                    generation,
                )
            else:
                _xiaoai_log.debug(
                    "XiaoAI concurrent local pause failed: generation=%d; "
                    "cloud stop fallback remains available",
                    generation,
                )
            return paused
        except asyncio.CancelledError:
            raise

    async def _interrupt_native_answer(self):
        if self.local_miio is not None:
            generation = self.local_play_generation
            pause_task = self.local_native_pause_task
            if (
                pause_task is not None
                and not pause_task.done()
                and pause_task.get_name() == f"xiaoai-local-pause-{generation}"
            ):
                # Cloud ask retrieval and local pause were started together.
                # Join only this generation here, without having delayed the
                # get_latest_ask request itself.
                await asyncio.gather(pause_task, return_exceptions=True)

            if generation > 0 and self.local_native_pause_generation == generation:
                # The concurrent local pause already handled this generation.
                # Do not toggle play_pause again.
                if await self._wait_local_play_state(
                    0, self.config.local_pause_confirm_timeout
                ):
                    _xiaoai_log.debug(
                        "XiaoAI immediate local pause confirmed: generation=%d",
                        generation,
                    )
                    return
                _xiaoai_log.warning(
                    "XiaoAI immediate local pause not confirmed idle; "
                    "using cloud fallback"
                )
            else:
                # Local polling may have missed the edge or failed. Retain one
                # best-effort local attempt before the original cloud stop.
                observed = await self._wait_local_play_state(
                    1, self.config.native_play_start_timeout
                )
                if observed and await self._local_send_ok("play_pause", []):
                    if await self._wait_local_play_state(
                        0, self.config.local_pause_confirm_timeout
                    ):
                        _xiaoai_log.debug(
                            "XiaoAI native answer paused over local MiIO fallback"
                        )
                        return
                    _xiaoai_log.warning(
                        "XiaoAI local pause not confirmed idle; using cloud fallback"
                    )
                elif not observed:
                    _xiaoai_log.debug(
                        "XiaoAI local playing edge unavailable/missed; "
                        "using cloud fallback"
                    )
        await self._stop_xiaomi_player()

    async def _stop_xiaomi_player(self):
        if not self.mina_service or not self.device_id:
            return
        # Native content intents (music, poems, stories, radio) can remain in
        # the speaker's underlying queue and resume after our URL stream ends.
        # Pause first to halt output quickly, then stop to clear the active item.
        try:
            await self.mina_service.player_pause(self.device_id)
        except Exception:
            _xiaoai_log.debug("Xiaomi player_pause failed", exc_info=True)
        try:
            await self.mina_service.player_stop(self.device_id)
        except Exception:
            _xiaoai_log.debug("Xiaomi player_stop failed", exc_info=True)

    async def _wait_player_idle_before_wakeup(self) -> bool:
        """Prefer local playback state and retain the original MiNA fallback."""
        if self.local_miio is not None:
            if await self._wait_local_play_state(
                0, self.config.playback_status_max_wait
            ):
                if self.config.playback_tail_guard > 0:
                    await asyncio.sleep(self.config.playback_tail_guard)
                return True
            _xiaoai_log.debug(
                "XiaoAI local pre-wakeup state unavailable; using MiNA fallback"
            )
        mina_service = self.mina_service
        if mina_service is None or not self.device_id:
            return True

        timeout = self.config.playback_status_max_wait
        if timeout <= 0:
            return True

        deadline = time.monotonic() + timeout
        idle_count = 0
        poll_count = 0

        while not self.stop_event.is_set() and time.monotonic() < deadline:
            poll_count += 1
            try:
                status_info = await mina_service.player_get_status(self.device_id)
            except Exception:
                _xiaoai_log.debug(
                    "XiaoAI pre-wakeup player status query failed",
                    exc_info=True,
                )
                return True

            if self.config.player_status_debug:
                _xiaoai_log.debug(
                    "XiaoAI pre-wakeup player status_info: poll=%d info=%r",
                    poll_count,
                    status_info,
                )

            status = self._player_status_value(status_info)

            if status == 1:
                idle_count = 0
            elif status in (0, 3):
                idle_count += 1
                if idle_count >= self.config.playback_idle_confirmations:
                    if self.config.playback_tail_guard > 0:
                        await asyncio.sleep(self.config.playback_tail_guard)
                    return True
            else:
                _xiaoai_log.debug(
                    "XiaoAI pre-wakeup player status unsupported: %r",
                    status_info,
                )
                return True

            await asyncio.sleep(self.config.playback_status_poll_interval)

        _xiaoai_log.warning(
            "XiaoAI player remained busy before wakeup timeout; "
            "skipping this relisten window"
        )
        return False

    async def _start_relisten_cycle(
        self,
        *,
        player_idle_confirmed: bool = False,
    ):
        """Open exactly one follow-up listening window.

        Model and direct Edge-TTS answers call this after playback has
        reached idle. Each completed answer opens one listening window; no
        persistent mode flag is required.
        """
        if (
            not self.config.mi_did
            or self.active_turn is not None
            or self.stop_event.is_set()
        ):
            return

        if not player_idle_confirmed:
            if not await self._wait_player_idle_before_wakeup():
                return

        _xiaoai_log.debug("XiaoAI opening one follow-up listening window")
        await self._wakeup_xiaomi()

    async def _wakeup_xiaomi(self):
        if not self.config.mi_did:
            return
        self.suppress_records_until = max(
            self.suppress_records_until,
            time.monotonic() + self.config.wakeup_suppress_seconds,
        )

        # For wake-up sound
        prop_res = await self._local_send_ok(
            "get_prop", ["speaker_SpeakerVolume"], prop=True
        )

        if isinstance(prop_res, int) and not isinstance(prop_res, bool):
            local_wakeup_volume = prop_res
        else:
            local_wakeup_volume = 80

        if self.config.wakeup_mode == "directive":
            if await self._local_send_ok(
                "set_speaker_SpeakerVolume", [local_wakeup_volume]
            ) and await self._local_send_ok("wakeup", []):
                return
        elif await self._local_send_ok("wakeup", []):
            return

        miio_service = self.miio_service
        if miio_service is None:
            _xiaoai_log.warning("Cannot wake XiaoAI: MIoT service is not initialized")
            return
        try:
            (siid, aiid), args, mode = self.config.wakeup_action
            _xiaoai_log.debug(
                "Xiaomi wakeup: hardware=%s mode=%s command=%s-%s args=%r",
                self.config.hardware,
                mode,
                siid,
                aiid,
                args,
            )
            await miio_service.miot_action(
                self.config.mi_did,
                siid,
                aiid,
                args,
            )
            # Do not use MiNA player status to verify microphone/listening
            # state. status describes media playback, so idle values such as
            # 0 or 3 are valid immediately after a successful wake action.
            # A successful MIoT action is therefore considered sufficient.
            _xiaoai_log.debug(
                "Xiaomi MIoT wakeup sent: hardware=%s command=%s-%s",
                self.config.hardware,
                siid,
                aiid,
            )
            return
        except Exception as primary_exc:
            fallback = self.config.directive_fallback_action
            if fallback is None:
                _xiaoai_log.debug("Xiaomi wakeup failed", exc_info=True)
                return
            _xiaoai_log.warning(
                "Xiaomi MIoT wakeup action failed for hardware=%s; "
                "falling back to directive mode: %s",
                self.config.hardware,
                primary_exc,
            )

        try:
            (siid, aiid), args, mode = fallback
            _xiaoai_log.debug(
                "Xiaomi wakeup fallback: hardware=%s mode=%s command=%s-%s args=%r",
                self.config.hardware,
                mode,
                siid,
                aiid,
                args,
            )
            await miio_service.miot_action(
                self.config.mi_did,
                siid,
                aiid,
                args,
            )
            _xiaoai_log.info(
                "Xiaomi directive wakeup fallback sent: hardware=%s command=%s-%s",
                self.config.hardware,
                siid,
                aiid,
            )
        except Exception:
            _xiaoai_log.debug("Xiaomi directive wakeup fallback failed", exc_info=True)

    def _commit_completed_turn(self, turn):
        if turn.direct_answer or self.config.model in BROWSER_MODEL_ALIASES:
            return
        answer = turn.generated_text.strip()
        if not answer:
            return
        self.history.extend(
            [
                {"role": "user", "content": turn.query},
                {"role": "assistant", "content": answer},
            ]
        )
        limit = max(0, self.config.history_turns) * 2
        if limit and len(self.history) > limit:
            self.history = self.history[-limit:]


class XiaoAIBridgeThread:
    def __init__(
        self,
        config,
        retry_backoff_base: float = 2.0,
        retry_backoff_max: float = 60.0,
    ):
        self.config = config
        self.retry_backoff_base = max(0.01, float(retry_backoff_base))
        self.retry_backoff_max = max(self.retry_backoff_base, float(retry_backoff_max))
        self.thread: threading.Thread | None = None
        self.loop: asyncio.AbstractEventLoop | None = None
        self.bridge: XiaoGPTBridge | None = None
        self._run_task: asyncio.Task[Any] | None = None
        self.ready = threading.Event()
        self._stop_requested = threading.Event()
        self._state_lock = threading.Lock()

    def start(self):
        if not self.config.enabled or (self.thread and self.thread.is_alive()):
            return
        self.ready.clear()
        self._stop_requested.clear()
        self.thread = threading.Thread(
            target=self._run,
            name=f"xiaoai-bridge-{self.config.name}",
            daemon=False,
        )
        self.thread.start()
        self.ready.wait(timeout=5)

    def _run(self):
        loop = asyncio.new_event_loop()
        asyncio.set_event_loop(loop)
        with self._state_lock:
            self.loop = loop
        self.ready.set()
        consecutive_failures = 0
        try:
            while not self._stop_requested.is_set():
                bridge = XiaoGPTBridge(self.config)
                with self._state_lock:
                    if self._stop_requested.is_set():
                        break
                    self.bridge = bridge
                retry_delay: float | None = None
                try:
                    task = loop.create_task(bridge.run())
                    with self._state_lock:
                        self._run_task = task
                        if self._stop_requested.is_set():
                            bridge.request_stop()
                            task.cancel()
                    loop.run_until_complete(task)
                    if self._stop_requested.is_set():
                        break
                    break
                except asyncio.CancelledError:
                    if self._stop_requested.is_set():
                        break
                    if bool(getattr(bridge, "device_id", "")):
                        consecutive_failures = 0
                    consecutive_failures += 1
                    retry_delay = min(
                        self.retry_backoff_max,
                        self.retry_backoff_base
                        * (2 ** min(consecutive_failures - 1, 5)),
                    )
                except XiaoAIConfigError:
                    _xiaoai_log.error(
                        "XiaoAI bridge configuration error; stopping without retry",
                        exc_info=True,
                    )
                    break
                except Exception as exc:
                    if self._stop_requested.is_set():
                        break
                    if bool(getattr(bridge, "device_id", "")):
                        consecutive_failures = 0
                    consecutive_failures += 1
                    retry_delay = min(
                        self.retry_backoff_max,
                        self.retry_backoff_base
                        * (2 ** min(consecutive_failures - 1, 5)),
                    )
                    if consecutive_failures == 1 or consecutive_failures % 10 == 0:
                        _xiaoai_log.warning(
                            "XiaoAI bridge failed (attempt=%d); retrying in %.2fs: %s",
                            consecutive_failures,
                            retry_delay,
                            exc,
                        )
                    else:
                        _xiaoai_log.debug(
                            "XiaoAI bridge failed (attempt=%d); retrying in %.2fs: %s",
                            consecutive_failures,
                            retry_delay,
                            exc,
                        )
                finally:
                    with self._state_lock:
                        self._run_task = None
                        self.bridge = None
                    pending = [t for t in asyncio.all_tasks(loop) if not t.done()]
                    for pending_task in pending:
                        pending_task.cancel()
                    if pending:
                        loop.run_until_complete(
                            asyncio.gather(*pending, return_exceptions=True)
                        )
                if self._stop_requested.is_set():
                    break
                if retry_delay is not None:
                    if self._stop_requested.wait(timeout=retry_delay):
                        break
        finally:
            pending = [t for t in asyncio.all_tasks(loop) if not t.done()]
            for pending_task in pending:
                pending_task.cancel()
            if pending:
                loop.run_until_complete(
                    asyncio.gather(*pending, return_exceptions=True)
                )
            loop.close()
            with self._state_lock:
                self.loop = None
                self.bridge = None
                self._run_task = None

    def notify_doubao_auth_refreshed(
        self,
        conversation_id: str,
        timeout: float = 10.0,
    ) -> dict:
        with self._state_lock:
            loop = self.loop
            bridge = self.bridge
            stopping = self._stop_requested.is_set()
        if not (
            loop is not None
            and bridge is not None
            and not stopping
            and loop.is_running()
            and not bridge.stop_event.is_set()
            and bool(getattr(bridge, "device_id", ""))
        ):
            return {
                "notified": False,
                "replayed": False,
                "query_chars": 0,
            }
        try:
            future = asyncio.run_coroutine_threadsafe(
                bridge.on_doubao_auth_refreshed(conversation_id),
                loop,
            )
        except RuntimeError:
            return {
                "notified": False,
                "replayed": False,
                "query_chars": 0,
            }
        try:
            result = future.result(timeout=max(2.0, float(timeout)))
        except concurrent.futures.TimeoutError:
            # start_turn() schedules the actual turn quickly; timeout here means
            # only that post-refresh bookkeeping did not report in time.
            return {
                "notified": True,
                "replayed": False,
                "query_chars": 0,
                "pending": True,
            }
        except Exception as exc:
            _xiaoai_log.warning(
                "XiaoAI post-auth refresh callback failed: %s",
                re.sub(r"\s+", " ", str(exc)).strip()[:500],
                exc_info=False,
            )
            return {
                "notified": False,
                "replayed": False,
                "query_chars": 0,
            }
        result = dict(result or {})
        result["notified"] = True
        return result

    def stop(self, timeout=10.0):
        self._stop_requested.set()
        with self._state_lock:
            loop = self.loop
            bridge = self.bridge
            run_task = self._run_task
        if loop is not None and not loop.is_closed():

            def _signal_stop() -> None:
                if bridge is not None:
                    bridge.request_stop()
                if run_task is not None and not run_task.done():
                    run_task.cancel()

            try:
                loop.call_soon_threadsafe(_signal_stop)
            except RuntimeError:
                pass
        if self.thread:
            self.thread.join(timeout)
            if self.thread.is_alive():
                _xiaoai_log.warning("XiaoAI bridge thread did not stop cleanly")
        self.thread = None


class XiaoAIBridgePool:
    """Lifecycle and auth-refresh fan-out for isolated per-device bridges."""

    def __init__(self, configs: Sequence[XiaoAIConfig]):
        self.threads = tuple(XiaoAIBridgeThread(config) for config in configs)

    def start(self):
        started = []
        try:
            for bridge_thread in self.threads:
                if bridge_thread.config.enabled:
                    bridge_thread.start()
                    started.append(bridge_thread)
        except BaseException:
            for bridge_thread in reversed(started):
                bridge_thread.stop()
            raise

    def stop(self, timeout=10.0):
        for bridge_thread in self.threads:
            bridge_thread.stop(timeout)

    def notify_doubao_auth_refreshed(
        self, conversation_id: str, timeout: float = 10.0
    ) -> dict:
        results = [
            bridge_thread.notify_doubao_auth_refreshed(conversation_id, timeout)
            for bridge_thread in self.threads
        ]
        return {
            "notified": any(bool(result.get("notified")) for result in results),
            "replayed": any(bool(result.get("replayed")) for result in results),
            "query_chars": sum(
                int(result.get("query_chars") or 0) for result in results
            ),
            "devices": results,
        }


XIAOAI_BRIDGE_THREAD = XiaoAIBridgePool(
    _m_ve_xiaoai_audio_server._xiaoai_device_configs()
)


def start_xiaoai_bridge():
    XIAOAI_BRIDGE_THREAD.start()


def stop_xiaoai_bridge():
    XIAOAI_BRIDGE_THREAD.stop()


def _xiaoai_should_bypass(body: dict) -> bool:
    """Skip browser relay prompt/tool injection for XiaoAI smart-speaker requests."""
    return str((body or {}).get("source") or "").strip().lower() == "xiaoai"


def _xianyu_is_passthrough(body: dict) -> bool:
    """Pass full multi-turn messages through for Xianyu customer-service or raw requests."""
    b = body or {}
    if str(b.get("user") or "").strip().lower() == "xianyu":
        return True
    if str(b.get("source") or "").strip().lower() in (
        "xianyu",
        "raw",
        "passthrough",
    ):
        return True
    if b.get("raw_prompt") or b.get("full_prompt") or b.get("passthrough"):
        return True
    return False


def _xianyu_format_full_messages(messages: list) -> str:
    """Format multi-turn customer-service messages into a single coherent prompt."""
    system_chunks: list[str] = []
    turns: list[tuple[str, str]] = []
    for m in messages or []:
        if not isinstance(m, dict):
            continue
        role = str(m.get("role") or "").strip().lower()
        content = _content_to_text(m.get("content")).strip()
        if not content:
            continue
        if role in ("system", "developer"):
            system_chunks.append(content)
        elif role == "user":
            turns.append(("买家", content))
        elif role == "assistant":
            turns.append(("客服", content))

    if not system_chunks and len(turns) == 1:
        return turns[0][1]

    sections: list[str] = []
    if system_chunks:
        sections.append("【商品背景与店铺规则】\n" + "\n\n".join(system_chunks))
    if turns:
        if len(turns) == 1:
            sections.append(f"买家咨询: {turns[0][1]}")
        else:
            history_lines = [f"{r}: {t}" for r, t in turns[:-1]]
            if history_lines:
                sections.append("【历史对话】\n" + "\n".join(history_lines))
            last_role, last_text = turns[-1]
            sections.append(f"【{last_role}最新消息】\n{last_text}")
    return "\n\n".join(sections).strip()


def register_default_browser_relay_policy() -> None:
    """Register upper-layer XiaoAI bypass and Xianyu passthrough policies on BrowserRelay."""
    BrowserRelay.configure_policy(
        should_bypass=_xiaoai_should_bypass,
        is_passthrough=_xianyu_is_passthrough,
        format_full_messages=_xianyu_format_full_messages,
    )

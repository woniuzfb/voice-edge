from __future__ import annotations

from ve.gemini.common.contracts import (
    RobinRunActorProtocol,
    RobinRunStateProtocol,
    _RobinErtByteIteratorProtocol,
    _RobinErtClosableStateProtocol,
    _RobinErtResponseProtocol,
    _RobinGrpcFrameWritableProtocol,
    _RobinReleasableResponseProtocol,
)
import ve.gemini.robin.client_stream as _m_ve_gemini_robin_client_stream
import ve.core.http_utils as _m_ve_core_http_utils
from ve.gemini.common.store import _robin_record_tool_hop_user_count
from ve.gemini.common.models import _VE_CHAINED_TURN_SEP
from ve.gemini.common.models import _RobinSessionState
from ve.gemini.robin.projectors import _RobinRunState, _SteerLease
from ve.gemini.common.models import _robin_strip_action_card_markers
from ve.gemini.robin.actor import _GeminiOpenedStream
from ve.gemini.robin.actor import _gemini_base_payload
from ve.gemini.robin.actor import _gemini_refresh_robin_turn_plan
from ve.gemini.robin.actor import GeminiTurnPlan
from ve.gemini.robin.actor import _robin_extract_chained_ask_user_question_followup
from ve.gemini.robin.pq_recovery import _RobinPqFaultError

from collections.abc import Mapping
from dataclasses import dataclass, replace
from typing import (
    Any,
    AsyncGenerator,
    Awaitable,
    Callable,
    ClassVar,
    Protocol,
    Sequence,
)
from starlette.responses import JSONResponse, Response
from pathlib import Path
import aiohttp
import asyncio
from datetime import datetime
import inspect
import json
import os
import re
import sys
import tempfile
import threading
import time
import urllib.parse
import uuid
import weakref

import ve.core.config as _m_ve_core_config
import ve.gemini.common.models as _m_ve_gemini_common_models
import ve.gemini.common.store as _m_ve_gemini_common_store
import ve.gemini.robin.state as _m_ve_gemini_robin_state
import ve.gemini.robin.tool_ledger as _m_ve_gemini_robin_tool_ledger
from ve.core.config import (
    GEMINI_AICODE_BASE_URL,
    GEMINI_AISTUDIO_ENDPOINT,
    GEMINI_APP_CLIENT_ID,
    GEMINI_APP_CLIENT_SECRET,
    GEMINI_BACKEND_AICODE,
    GEMINI_BACKEND_AUTO,
    GEMINI_BACKEND_CCPA,
    GEMINI_BACKEND_GENAI,
    GEMINI_BACKEND_ROBIN,
    GEMINI_CCPA_DAILY_BASE_URL,
    GEMINI_CCPA_PROD_BASE_URL,
    GEMINI_DEFAULT_MODEL,
    GEMINI_GENAI_BASE_URL,
    GEMINI_MODEL_PREFIX,
    GEMINI_OAUTH_CLIENT_CONFIGS,
    GEMINI_OAUTH_TOKEN_URL,
    GEMINI_USER_AGENT,
    GEMINI_VALID_BACKENDS,
    _ROBIN_STEER_SUPERSEDED_DRAIN_GRACE_S as _ROBIN_STEER_SUPERSEDED_DRAIN_GRACE_S,
    _llm_log,
)
from ve.core.http_utils import (
    _aclose_async_gen_shielded,
    _close_aiohttp_session_shielded,
)
from ve.gemini.aistudio.common import (
    _GEMINI_ATTRIBUTION_BANNER_RE,
    _robin_is_progress_reminder_chunk,
    _robin_make_progress_reminder_chunk,
)
from ve.gemini.aistudio.playground_client import _direct_aistudio_chat_response
from ve.gemini.common.flight_recorder import (
    _emit_tool_call_event,
    _gemini_debug_log_event,
)
from ve.gemini.common.models import (
    GEMINI_ROBIN_GRPC_USER_AGENT,
    GEMINI_ROBIN_MODE_CATEGORY_COMPLEX_TASK,
    GEMINI_ROBIN_PROD_URL,
    GeminiModelSpec,
    GeminiOAuthCredential,
    GeminiStreamError,
    TurnRequestKind,
    _GEMINI_APP_CRED_LOCK,
    _GEMINI_INTERNAL_PAYLOAD_KEYS,
    _GeminiStreamConverter,
    _gemini_aicode_payload,
    _gemini_ccpa_payload,
    _gemini_env_backend,
    _gemini_env_project_id,
    _RobinAttachmentSpec,
    _robin_desktop_identity,
)
from ve.gemini.common.protobuf import (
    _robin_apply_standard_grpc_headers,
    _robin_get_device_id,
    _robin_load_local_remy_settings,
    _robin_pack_grpc_frames,
    _robin_unpack_grpc_frames,
)
from ve.gemini.common.store import (
    _VE_FORK_CALL_ID_PREFIX,
    _VE_FORK_CANCELLED_REPLY,
    _VE_FORK_OPTION_CONTINUE,
    _VE_FORK_OPTION_NEW,
    _VE_FORK_QUESTION_ID,
    _VE_RELAY_VEH_MENTION_SUFFIX,
    _dsh_extract_message_plain_text,
    _dsh_extract_title_request_boot_key,
    _dsh_has_prior_turn,
    _dsh_is_compaction_engine_prompt,
    _dsh_latest_compaction_signature,
    _dsh_messages_has_explicit_policy,
    _dsh_normalize_title_text,
    _dsh_title_is_provisional,
    _robin_estimate_session_usage,
    _robin_estimate_tokens,
    _robin_extract_aligned_user_query,
    _robin_extract_turn_attachments,
    _robin_strip_resolvable_dsh_file_handles,
)
from ve.gemini.robin.actor import _RobinRunActor
from ve.gemini.robin.auth import (
    _GEMINI_RUNTIME_TOKEN_CACHE,
    _GEMINI_RUNTIME_TOKEN_LOCK,
    _gemini_discover_credentials,
    _gemini_read_gemini_app_credentials,
    _robin_account_bard_mode_id,
    _robin_ensure_device_registered,
    _robin_fetch_server_title,
    _robin_migrate_account_caches,
    _robin_post_http2_grpc,
    _robin_resolve_bard_mode_id,
    _robin_upload_and_process_attachments,
)
from ve.gemini.robin.h2_mux import (
    _RobinHTTP2Response,
    _RobinMuxResponse,
    _robin_session_post_is_custom,
    aclose_robin_response,
    close_robin_response_sync,
)
from ve.gemini.robin.harness_mirror import (
    _gemini_prepare_harness_mirror,
    _gemini_wrap_response_with_harness_mirror,
)
from ve.gemini.robin.payload import (
    GeminiTranscriptView,
    _gemini_parse_transcript,
    _robin_build_process_query_frames,
    _robin_extract_concurrent_steer_delta,
    _robin_find_session_by_boot_key,
    _robin_lookup_continuation,
    _robin_parse_usage_info_response,
    _robin_resolve_or_create_session,
    _robin_store_continuation,
)
from ve.gemini.robin.pq_recovery import (
    _robin_classify_pq_fault,
    _robin_plan_pq_recovery,
)
from ve.gemini.robin.projectors import (
    _robin_build_action_card_retry_prompt,
    _robin_format_action_card_exhausted_text,
    _robin_parse_process_query_response,
)
from ve.gemini.robin.relay_client import (
    _relay_bind_active_run,
    _relay_clear_active_run,
    _relay_clear_session_runs,
    _relay_enabled,
    _relay_wait_ready,
)
from ve.gemini.robin.state import (
    _RobinAttemptContext,
    _robin_ensure_attempt_remote_identity,
    _robin_evict_specific_parked_actor,
    _robin_flush_deferred_aborts,
    _robin_is_dead_parked_actor,
    _robin_is_independent_live_tool_actor,
    _robin_mark_session_compacted,
    _robin_park_stream,
    _robin_release_parked_stream_sync,
    _robin_rollback_attempt_continuation,
    _robin_unmark_session_compacted,
)
from ve.gemini.robin.stream_decoder import _RobinStreamDecoder
from ve.gemini.robin.tool_ledger import (
    _robin_normalize_dsh_tools,
    _robin_tools_signature,
)
from ve.gemini.robin.turn_reconcile import (
    _robin_reconcile_via_list_turns,
    _robin_resolve_response_id_via_list_turns,
    _robin_send_abort_generation,
)
from ve.providers.opencode import (
    _opencode_sse_response,
)


from ve.core.config import (
    _GEMINI_TITLE_MIN_WAIT_SECONDS as _GEMINI_TITLE_MIN_WAIT_SECONDS,
)


class _DisconnectCheckable(Protocol):
    async def is_disconnected(self) -> bool: ...


@dataclass(frozen=True)
class _RobinTokenRefreshResult:
    """Immutable snapshot of refreshed OAuth credential fields."""

    access_token: str
    expiry: float
    auth_method: str
    client_id: str
    client_secret: str
    refresh_token: str
    project_id: str
    user_tier: str
    generation: int = 0


@dataclass
class _RobinInflightTokenRefresh:
    """Per-credential singleflight refresh state with active waiter count."""

    task: asyncio.Task[_RobinTokenRefreshResult]
    waiters: int = 0
    force_refresh: bool = False
    generation: int = 0
    budget_s: float = 0.0


def _robin_query_has_active_veh_mention(query_text: str) -> bool:
    """Return True when `query_text` already carries an active (non-code) `@VEH MCP Server` mention."""
    if not query_text:
        return False
    normalized = query_text.replace("\r\n", "\n").replace("\r", "\n")
    fence_char = ""
    fence_len = 0
    non_fence_lines: list[str] = []
    for line in normalized.split("\n"):
        if not fence_char:
            m_open = re.match(r"^[ \t]*(`{3,}|~{3,})(.*)$", line)
            if m_open is not None:
                marker = m_open.group(1)
                info = m_open.group(2)
                if marker[0] == "`" and "`" in info:
                    non_fence_lines.append(line)
                else:
                    fence_char = marker[0]
                    fence_len = len(marker)
                    non_fence_lines.append(" ")
            else:
                non_fence_lines.append(line)
        else:
            m_close = re.match(r"^[ \t]*(`{3,}|~{3,})[ \t]*$", line)
            if (
                m_close is not None
                and m_close.group(1)[0] == fence_char
                and len(m_close.group(1)) >= fence_len
            ):
                fence_char = ""
                fence_len = 0
    text_no_fence = "\n".join(non_fence_lines)
    out_parts: list[str] = []
    i = 0
    n = len(text_no_fence)
    while i < n:
        if text_no_fence[i] != "`":
            next_bt = text_no_fence.find("`", i)
            if next_bt == -1:
                out_parts.append(text_no_fence[i:])
                break
            out_parts.append(text_no_fence[i:next_bt])
            i = next_bt
            continue
        run_start = i
        while i < n and text_no_fence[i] == "`":
            i += 1
        run_len = i - run_start
        j = i
        closed = False
        while j < n:
            if text_no_fence[j] != "`":
                next_j = text_no_fence.find("`", j)
                if next_j == -1:
                    break
                j = next_j
            c_start = j
            while j < n and text_no_fence[j] == "`":
                j += 1
            if (j - c_start) == run_len:
                out_parts.append(" ")
                i = j
                closed = True
                break
        if not closed:
            out_parts.append(text_no_fence[run_start:i])
    non_code = "".join(out_parts)
    return bool(
        re.search(
            r"(?<![A-Za-z0-9_`])@VEH MCP Server(?![A-Za-z0-9_`])",
            non_code,
        )
    )


async def _drain_and_close_superseded_actor(
    superseded_actor: RobinRunActorProtocol,
    steer_done_event: asyncio.Event,
    *,
    grace_seconds: float | None = None,
) -> None:
    """Gracefully drain and release an active actor superseded by concurrent mid-turn steer without AbortGeneration."""
    cancelled = False
    try:
        superseded_actor.run.superseded_by_steer = True
        superseded_actor._relay_cancel_pending(
            "superseded by concurrent mid-turn steer"
        )
        _relay_clear_active_run(superseded_actor.run)
        _m_ve_gemini_robin_state._robin_unregister_active_run(
            superseded_actor.run.run_id, record_ended=True
        )
        superseded_actor.pending_tool_calls.clear()
        superseded_actor.decoder.pending_tool_calls.clear()
        superseded_actor.run.pending_chained_followup_texts.clear()
        superseded_actor.run.pending_chained_followup_attachments.clear()
        superseded_actor.run.pending_chained_pre_user_messages.clear()
        superseded_actor.run.pending_chained_prompt_context = ""

        effective_grace = (
            _m_ve_core_config._ROBIN_STEER_SUPERSEDED_DRAIN_GRACE_S
            if grace_seconds is None
            else grace_seconds
        )
        inactivity_grace = max(
            _m_ve_core_config._ROBIN_STEER_DRAIN_MIN_GRACE_S, float(effective_grace)
        )
        max_drain_seconds = max(
            inactivity_grace,
            float(
                _m_ve_core_config.GEMINI_TOTAL_TIMEOUT_SECONDS
                or _m_ve_core_config._ROBIN_TOTAL_TIMEOUT_FALLBACK_S
            ),
        )
        pq_t = superseded_actor.pq_pump_task
        if pq_t is not None and isinstance(pq_t, asyncio.Task) and not pq_t.done():
            drain_started_mono = time.monotonic()
            last_seen_activity_mono = superseded_actor.get_pq_last_activity_monotonic()
            idle_since_mono = drain_started_mono
            observed_progress_during_drain = False
            done_waiter: asyncio.Task[bool] | None = asyncio.create_task(
                steer_done_event.wait()
            )
            wait_tasks: set[asyncio.Task[object]] = {pq_t, done_waiter}
            try:
                while not pq_t.done():
                    now = time.monotonic()
                    cur_mono = superseded_actor.get_pq_last_activity_monotonic()
                    if cur_mono > last_seen_activity_mono:
                        last_seen_activity_mono = cur_mono
                        idle_since_mono = now
                        observed_progress_during_drain = True
                    idle_elapsed = now - idle_since_mono
                    total_elapsed = now - drain_started_mono
                    if steer_done_event.is_set():
                        if (
                            not observed_progress_during_drain
                            or idle_elapsed >= inactivity_grace
                        ):
                            break
                        if done_waiter is not None and done_waiter in wait_tasks:
                            wait_tasks.discard(done_waiter)
                    elif done_waiter is not None and done_waiter.done():
                        wait_tasks.discard(done_waiter)
                    if (
                        idle_elapsed >= inactivity_grace
                        or total_elapsed >= max_drain_seconds
                    ):
                        break
                    remaining_idle = max(
                        _m_ve_core_config._ROBIN_STEER_DRAIN_POLL_MIN_SLICE_S,
                        inactivity_grace - idle_elapsed,
                    )
                    remaining_total = max(
                        _m_ve_core_config._ROBIN_STEER_DRAIN_POLL_MIN_SLICE_S,
                        max_drain_seconds - total_elapsed,
                    )
                    poll_slice = min(
                        _m_ve_core_config._ROBIN_STEER_DRAIN_POLL_MAX_SLICE_S,
                        remaining_idle,
                        remaining_total,
                    )
                    await asyncio.wait(
                        wait_tasks,
                        timeout=poll_slice,
                        return_when=asyncio.FIRST_COMPLETED,
                    )
            finally:
                if done_waiter is not None and not done_waiter.done():
                    done_waiter.cancel()
                    try:
                        await asyncio.gather(done_waiter, return_exceptions=True)
                    except asyncio.CancelledError:
                        cancelled = True
                    except Exception:
                        pass
    except asyncio.CancelledError:
        cancelled = True
    except Exception:
        pass
    finally:
        superseded_actor.mark_ert_closing()
        recovery_ev = superseded_actor.recovery_event
        if recovery_ev is not None:
            try:
                recovery_ev.set()
            except Exception:
                pass
        cur_t = asyncio.current_task()
        bg_tasks: list[asyncio.Task[object]] = []
        for t in (
            superseded_actor.pq_pump_task,
            superseded_actor.ert_pump_task,
            superseded_actor.presence_task,
            *list(superseded_actor._ert_inflight_tasks),
        ):
            if (
                t is not None
                and isinstance(t, asyncio.Task)
                and not t.done()
                and t is not cur_t
            ):
                t.cancel()
                bg_tasks.append(t)
        if bg_tasks:
            try:
                await asyncio.wait_for(
                    asyncio.gather(*bg_tasks, return_exceptions=True),
                    timeout=_m_ve_core_config._ROBIN_ERT_HANDOVER_PUMP_CANCEL_TIMEOUT_S,
                )
            except asyncio.CancelledError:
                cancelled = True
            except Exception:
                pass
        try:
            await superseded_actor.aclose_ert_resources()
        except asyncio.CancelledError:
            cancelled = True
        except Exception:
            close_robin_response_sync(superseded_actor.ert_response)
        resp_obj = superseded_actor.response
        if resp_obj is not None:
            try:
                await superseded_actor._release_pq_response_async(resp_obj, reset=True)
            except asyncio.CancelledError:
                cancelled = True
            except Exception:
                close_robin_response_sync(resp_obj)
        try:
            await _close_aiohttp_session_shielded(superseded_actor.http_session)
        except asyncio.CancelledError:
            cancelled = True
    if cancelled:
        raise asyncio.CancelledError()


@dataclass
class _SteerHandoverCommitResult:
    """Result of committing a steer handover between superseded and next actors."""

    actor: _RobinRunActor
    steer_done_event: asyncio.Event | None = None
    steer_drain_task: asyncio.Task[None] | None = None
    released_redundant_ert: bool = False


@dataclass
class _RobinTurnPrepContext:
    """Shared turn preparation state passed across chat_stream collaboration helpers."""

    spec: GeminiModelSpec
    base_payload: dict[str, object]
    messages: list[object]
    request: _DisconnectCheckable | None
    session_id: str
    session_key: str
    boot_key: str
    full_key: str
    robin_tools: list[object]
    has_robin_tools: bool
    prompt_context: str
    dsh_sandbox_mode: str
    dsh_approval_policy: str
    active_principal: str
    transcript: GeminiTranscriptView
    plan: GeminiTurnPlan
    req_kind: str
    is_uncompact_req: bool
    is_title_req: bool
    is_compaction_req: bool
    is_auxiliary_req: bool
    actor: _RobinRunActor | None
    superseded_actor: RobinRunActorProtocol | None
    superseded_run: RobinRunStateProtocol | None
    flush_cached_actor_only: bool
    tail_human_user_texts: list[str]
    tail_human_attachments: list[_RobinAttachmentSpec]
    tail_notice_user_count: int
    last_asst_hop_key: str
    last_asst_tc_ids: set[str]
    tail_tool_ids: set[str]
    tail_tool_outputs: list[dict[str, object]]
    tail_spliced_user_texts: list[str]
    usage_acct_key: str
    caller_sig: _m_ve_gemini_robin_state._RobinCallerLineageSig | None = None
    steer_lease: _SteerLease | None = None
    mid_turn_compacted: bool = False
    is_new_stream: bool = False
    turn_opened_mono: float = 0.0
    is_controlled_new_turn: bool = False
    handover_ert_resp: _RobinErtResponseProtocol | None = None
    steer_done_event: asyncio.Event | None = None
    steer_drain_task: asyncio.Task[None] | None = None
    steer_taken_over: bool = False

    def release_unowned_superseded_actor(
        self, *, preserve_if_live: bool = False
    ) -> None:
        sup_run = self.superseded_run
        sup_actor = self.superseded_actor
        if sup_actor is not None and not self.steer_taken_over:
            can_repark = (
                preserve_if_live
                and (sup_run is None or not sup_run.superseded_by_steer)
                and not _robin_is_dead_parked_actor(sup_actor)
            )
            park_sid = str(
                sup_actor.session_id
                or sup_actor.session_key
                or sup_actor.boot_key
                or self.session_id
                or self.session_key
                or ""
            ).strip()
            if can_repark and park_sid:
                _robin_park_stream(park_sid, sup_actor)
            else:
                _robin_release_parked_stream_sync(
                    sup_actor,
                    abort_remote=False,
                    restore_parent_continuation=False,
                )
            self.superseded_actor = None

    async def finalize_steer_exit(self, *, preserve_if_live: bool = False) -> None:
        try:
            if self.steer_lease is not None:
                await self.steer_lease.release()
        finally:
            self.release_unowned_superseded_actor(preserve_if_live=preserve_if_live)


class GeminiHTTPClient:
    """Async relay for Gemini RobinService (gRPC over HTTP/2), CCPA, AICode, and GenAI."""

    RETRYABLE: ClassVar[frozenset[int]] = frozenset({408, 429, 500, 502, 503, 504})
    _ROBIN_INFLIGHT_TOKEN_REFRESHES: ClassVar[
        weakref.WeakKeyDictionary[
            asyncio.AbstractEventLoop,
            dict[str, _RobinInflightTokenRefresh],
        ]
    ] = weakref.WeakKeyDictionary()
    _ROBIN_TOKEN_REFRESH_GEN_SEQ: ClassVar[int] = 0
    _ROBIN_CRED_LATEST_GEN: ClassVar[dict[str, int]] = {}
    _ROBIN_CRED_FILE_IO_LOCK: ClassVar[threading.Lock] = threading.Lock()
    _TOKEN_REFRESH_MIN_BUDGET_S: ClassVar[float] = (
        _m_ve_core_config._ROBIN_TOKEN_REFRESH_MIN_BUDGET_S
    )
    _TOKEN_REFRESH_RETRY_SPLIT_RATIO: ClassVar[float] = (
        _m_ve_core_config._ROBIN_TOKEN_REFRESH_RETRY_SPLIT_RATIO
    )
    _TOKEN_REFRESH_MAX_JOIN_RETRIES: ClassVar[int] = (
        _m_ve_core_config._ROBIN_TOKEN_REFRESH_MAX_JOIN_RETRIES
    )
    _TOKEN_REFRESH_DEFAULT_MIN_BUDGET_S: ClassVar[float] = (
        _m_ve_core_config._ROBIN_TOKEN_REFRESH_DEFAULT_MIN_BUDGET_S
    )

    @staticmethod
    def _collect_superseded_wire_call_ids(
        superseded_run: RobinRunStateProtocol | None,
        superseded_actor: RobinRunActorProtocol | None,
    ) -> set[str]:
        """Collect all pending and seen wire_call_ids from a superseded run/actor before drain."""
        collected: set[str] = set()
        if superseded_run is not None:
            for wid in superseded_run.superseded_wire_call_ids:
                s_wid = str(wid or "").strip()
                if s_wid:
                    collected.add(s_wid)
            for inv in superseded_run.tool_ledger.invocations.values():
                for cand_id in (inv.wire_call_id, inv.carrier_call_id):
                    s_id = str(cand_id or "").strip()
                    if s_id:
                        collected.add(s_id)
        if superseded_actor is not None:
            dec = superseded_actor.decoder
            for wid in dec.ert_seen_wire_call_ids:
                s_wid = str(wid or "").strip()
                if s_wid:
                    collected.add(s_wid)
            for tc in dec.pending_tool_calls:
                for key in ("wire_call_id", "orig_id"):
                    s_id = str(tc.get(key) or "").strip()
                    if s_id:
                        collected.add(s_id)
            for tc in superseded_actor.pending_tool_calls:
                for key in ("wire_call_id", "orig_id"):
                    s_id = str(tc.get(key) or "").strip()
                    if s_id:
                        collected.add(s_id)
        return collected

    @staticmethod
    async def _maybe_handover_ert_channel(
        superseded_actor: RobinRunActorProtocol | None,
        *,
        opened_ert_response: _RobinErtResponseProtocol | None,
        has_robin_tools: bool,
        is_auxiliary_req: bool,
        new_conv: str,
    ) -> tuple[
        _RobinErtResponseProtocol | None,
        _RobinErtByteIteratorProtocol | None,
        bytes,
        float,
        str,
    ]:
        """Detach live ERT channel from a superseded actor when conversation matches."""
        if (
            superseded_actor is None
            or opened_ert_response is not None
            or not has_robin_tools
            or is_auxiliary_req
        ):
            return None, None, b"", 0.0, ""
        old_conv = str(
            superseded_actor.decoder.conversation_id
            or superseded_actor.conversation_id
            or superseded_actor.run.conversation_id
            or ""
        ).strip()
        if old_conv and new_conv and old_conv != new_conv:
            return None, None, b"", 0.0, ""
        handover = await superseded_actor.detach_ert_channel_for_handover()
        if handover is None:
            return None, None, b"", 0.0, ""
        h_resp, h_iter, h_buf, h_mono = handover
        return h_resp, h_iter, h_buf, h_mono, (new_conv or old_conv)

    @staticmethod
    async def _release_handover_ert_resp(
        resp: _RobinErtResponseProtocol | _RobinReleasableResponseProtocol | None,
    ) -> None:
        """Best-effort async release for a detached ERT or PQ response on early exception."""
        await aclose_robin_response(
            resp,
            reset=True,
            timeout_s=_m_ve_core_config._ROBIN_TRANSPORT_CLOSE_TIMEOUT_S,
            log_prefix="Robin handover response",
        )

    async def _commit_steer_handover(
        self,
        *,
        superseded_run: RobinRunStateProtocol | None,
        superseded_actor: RobinRunActorProtocol | None,
        next_run: _RobinRunState,
        next_opened: _GeminiOpenedStream,
        next_decoder: _RobinStreamDecoder,
        session_id: str,
        session_key: str,
        boot_key: str,
        full_key: str,
        has_robin_tools: bool,
        is_auxiliary_req: bool,
        new_conv_id: str,
        steer_lease: _SteerLease | None = None,
        commit_lease_after_post_handover: bool = False,
        unconditional_ert_handover: bool = False,
        prev_steer_done_event: asyncio.Event | None = None,
        detach_even_if_opened_has_ert: bool = False,
        post_handover_before_drain: (
            Callable[[_RobinRunActor], Awaitable[None]] | None
        ) = None,
        on_lease_committed_sync: Callable[[], None] | None = None,
        on_committed_sync: (Callable[[_SteerHandoverCommitResult], None] | None) = None,
        on_ert_detached: (
            Callable[[_RobinErtResponseProtocol | None, bool], None] | None
        ) = None,
        on_actor_built: Callable[[_RobinRunActor], None] | None = None,
    ) -> _SteerHandoverCommitResult:
        """Unified steer handover commit pipeline shared by external and internal steer paths."""
        if unconditional_ert_handover and superseded_actor is not None:
            h_ert_resp: _RobinErtResponseProtocol | None = None
            h_ert_iter: _RobinErtByteIteratorProtocol | None = None
            h_ert_buf = b""
            h_ert_mono = 0.0
            h_ert_conv = ""
            handover = await superseded_actor.detach_ert_channel_for_handover()
            if handover is not None:
                h_ert_resp, h_ert_iter, h_ert_buf, h_ert_mono = handover
                old_conv = str(
                    superseded_actor.decoder.conversation_id
                    or superseded_actor.conversation_id
                    or superseded_actor.run.conversation_id
                    or ""
                ).strip()
                h_ert_conv = new_conv_id or old_conv
        else:
            (
                h_ert_resp,
                h_ert_iter,
                h_ert_buf,
                h_ert_mono,
                h_ert_conv,
            ) = await self._maybe_handover_ert_channel(
                superseded_actor,
                opened_ert_response=(
                    None if detach_even_if_opened_has_ert else next_opened.ert_response
                ),
                has_robin_tools=has_robin_tools,
                is_auxiliary_req=is_auxiliary_req,
                new_conv=new_conv_id,
            )
        released_redundant_ert = False
        if on_ert_detached is not None:
            on_ert_detached(h_ert_resp, False)
        if (
            h_ert_resp is not None
            and next_opened.ert_response is not None
            and next_opened.ert_response is not h_ert_resp
        ):
            redundant_ert = next_opened.ert_response
            next_opened.ert_response = None
            next_opened.ert_iterator = None
            await self._release_handover_ert_resp(redundant_ert)
            released_redundant_ert = True
            if on_ert_detached is not None:
                on_ert_detached(h_ert_resp, released_redundant_ert)

        superseded_ids = self._collect_superseded_wire_call_ids(
            superseded_run, superseded_actor
        )
        if superseded_ids:
            next_run.superseded_wire_call_ids.update(superseded_ids)

        next_actor = _RobinRunActor(
            session_id=session_id,
            session_key=session_key,
            boot_key=boot_key,
            full_key=full_key,
            http_session=next_opened.session,
            response=next_opened.response,
            iterator=next_opened.iterator,
            decoder=next_decoder,
            run=next_run,
            conversation_id=h_ert_conv or next_decoder.conversation_id,
            request_id=next_decoder.request_id,
            response_id=next_decoder.response_id,
            op_id=next_decoder.op_id,
            ert_response=(
                h_ert_resp if h_ert_resp is not None else next_opened.ert_response
            ),
            ert_iterator=(
                h_ert_iter if h_ert_resp is not None else next_opened.ert_iterator
            ),
            mux_queue=next_opened.mux_queue,
            pq_pump_task=next_opened.pq_pump_task,
            ert_pump_task=next_opened.ert_pump_task,
            presence_task=next_opened.presence_task,
            credential_id=next_opened.credential_id,
            access_token=next_opened.access_token,
            server_token=next_opened.server_token,
            device_id=next_opened.device_id,
            bard_mode_id=next_opened.bard_mode_id,
            mode_category=next_opened.mode_category,
            has_robin_tools=has_robin_tools,
            credential=self.credentials[0] if self.credentials else None,
            token_refresher=self.ensure_access_token,
        )
        if h_ert_resp is not None:
            next_actor._attach_ert_write_guard(h_ert_resp)
            next_actor.ert_opened_monotonic = h_ert_mono
            if superseded_actor is not None:
                inherited_gen = max(1, int(superseded_actor._ert_stream_gen or 0))
            else:
                inherited_gen = max(1, int(next_actor._ert_stream_gen or 0))
            next_actor._ert_stream_gen = inherited_gen
            next_decoder.ert_stream_gen = inherited_gen
            next_run.ert_transport_state = "OPEN"
            if h_ert_conv:
                next_actor.conversation_id = h_ert_conv
                next_decoder.conversation_id = h_ert_conv
                next_run.conversation_id = h_ert_conv
            if h_ert_buf:
                next_decoder._ert_buf.extend(h_ert_buf)
                now_h = time.monotonic()
                next_decoder.last_ert_inbound_monotonic = now_h
                next_decoder._ert_partial_since_monotonic = now_h

        if on_actor_built is not None:
            on_actor_built(next_actor)

        if has_robin_tools and next_run.dsh_tools and not is_auxiliary_req:
            _relay_bind_active_run(next_run, next_actor)

        if post_handover_before_drain is not None:
            await post_handover_before_drain(next_actor)

        # Zero-await synchronous commit section:
        if commit_lease_after_post_handover and steer_lease is not None:
            steer_lease.mark_committed()
            if on_lease_committed_sync is not None:
                on_lease_committed_sync()
        if prev_steer_done_event is not None:
            prev_steer_done_event.set()
        steer_done_event: asyncio.Event | None = None
        steer_drain_task: asyncio.Task[None] | None = None
        if superseded_actor is not None:
            steer_done_event = asyncio.Event()
            steer_drain_task = asyncio.create_task(
                _drain_and_close_superseded_actor(superseded_actor, steer_done_event)
            )
            _m_ve_gemini_robin_state._ROBIN_BG_TASKS.add(steer_drain_task)
            steer_drain_task.add_done_callback(
                _m_ve_gemini_robin_state._ROBIN_BG_TASKS.discard
            )

        commit_res = _SteerHandoverCommitResult(
            actor=next_actor,
            steer_done_event=steer_done_event,
            steer_drain_task=steer_drain_task,
            released_redundant_ert=released_redundant_ert,
        )
        if on_committed_sync is not None:
            on_committed_sync(commit_res)
        return commit_res

    @staticmethod
    async def _aclose_opened_stream(
        opened: _GeminiOpenedStream | None,
        *,
        skip_ert_resp: object | None = None,
    ) -> None:
        """Release ERT/PQ responses and close the HTTP session of an opened stream safely."""
        if opened is None:
            return
        ert_r = opened.ert_response
        try:
            if ert_r is not None and ert_r is not skip_ert_resp:
                await GeminiHTTPClient._release_handover_ert_resp(ert_r)
        finally:
            try:
                await GeminiHTTPClient._release_handover_ert_resp(opened.response)
            finally:
                await _close_aiohttp_session_shielded(opened.session)

    @staticmethod
    def _is_superseded_stream_actively_outputting(
        attempt: _RobinAttemptContext, now: float
    ) -> bool:
        """Return True while a superseded old turn is still actively producing PQ frames."""
        drain_grace_s = _m_ve_core_config._ROBIN_STEER_SUPERSEDED_DRAIN_GRACE_S
        sup_actor = attempt.superseded_actor
        if sup_actor is not None:
            if sup_actor.is_pq_pump_active() and not sup_actor.decoder.is_completed:
                last_mono = sup_actor.get_pq_last_activity_monotonic()
                if last_mono > 0.0 and (now - last_mono) < drain_grace_s:
                    return True
        target_conv = str(
            attempt.superseded_conv_id
            or attempt.run.conversation_id
            or attempt.run.parent_conv_id
            or ""
        ).strip()
        if target_conv:
            for other in list(_m_ve_gemini_common_models._ROBIN_ACTIVE_RUNS.values()):
                if (
                    other.run_id == attempt.run.run_id
                    or other.execution_state == "TERMINAL"
                ):
                    continue
                if target_conv in (
                    str(other.conversation_id or "").strip(),
                    str(other.parent_conv_id or "").strip(),
                ):
                    last_pq_mono = float(other.last_pq_data_monotonic or 0.0)
                    if last_pq_mono > 0.0 and (now - last_pq_mono) < drain_grace_s:
                        return True
        return False

    def _remaining_pre_identity_timeout(
        self,
        state: _StreamLoopState,
        attempt: _RobinAttemptContext,
        now: float,
    ) -> float:
        """Compute remaining pre-identity timeout, pausing while a superseded old stream is actively outputting."""
        anchor = (
            state.pre_identity_anchor_monotonic
            if state.pre_identity_anchor_monotonic > 0.0
            else state.attempt_started_monotonic
        )
        if self._is_superseded_stream_actively_outputting(attempt, now):
            state.pre_identity_anchor_monotonic = now
            anchor = now
        total_cap = max(
            state.pre_identity_timeout,
            float(
                _m_ve_core_config.GEMINI_TOTAL_TIMEOUT_SECONDS
                or _m_ve_core_config._ROBIN_TOTAL_TIMEOUT_FALLBACK_S
            ),
        )
        rem_from_anchor = (anchor + state.pre_identity_timeout) - now
        rem_from_total = (state.attempt_started_monotonic + total_cap) - now
        return min(rem_from_anchor, rem_from_total)

    _TOKEN_REFRESH_KEYCHAIN_BUDGET_RATIO: ClassVar[float] = (
        _m_ve_core_config._ROBIN_TOKEN_REFRESH_KEYCHAIN_BUDGET_RATIO
    )

    @classmethod
    def _next_token_refresh_gen(cls) -> int:
        with _GEMINI_RUNTIME_TOKEN_LOCK:
            cls._ROBIN_TOKEN_REFRESH_GEN_SEQ += 1
            return cls._ROBIN_TOKEN_REFRESH_GEN_SEQ

    @dataclass
    class _StreamLoopState:
        spec: GeminiModelSpec
        base_payload: dict[str, object]
        messages: list[object]
        request: _DisconnectCheckable | None
        completion_id: str
        created_ts: int
        session_key: str
        boot_key: str
        full_key: str
        robin_tools: object
        has_robin_tools: bool
        prompt_context: str
        dsh_sandbox_mode: str
        dsh_approval_policy: str
        active_principal: str
        is_auxiliary_req: bool
        is_compaction_req: bool
        mid_turn_compacted: bool
        tail_human_user_texts: list[str]
        tail_human_attachments: list[_m_ve_gemini_common_models._RobinAttachmentSpec]
        idle_reminder_interval: float
        pre_identity_timeout: float
        poll_wait_timeout: float
        stream_emitted_reasoning: bool = False
        attempt_started_monotonic: float = 0.0
        pre_identity_anchor_monotonic: float = 0.0
        last_sse_yield_monotonic: float = 0.0
        last_visible_progress_monotonic: float = 0.0
        attempt_yielded_answer_chars: int = 0
        attempt_yielded_tool_calls: int = 0
        next_attempt: _RobinAttemptContext | None = None
        continue_loop: bool = False
        outcome_break: bool = False
        event_loop_break: bool = False
        polled_kind: str = ""
        polled_item: object = None
        committed_ctx_tokens: int = 1
        run_sys_and_tools_tok: int = 0

    @staticmethod
    def _extract_connected_folders(payload: dict[str, object]) -> list[str]:
        raw = payload.get("_ve_robin_connected_folders")
        if isinstance(raw, list) and raw:
            return [str(x) for x in raw]
        return [os.getcwd()]

    @staticmethod
    async def _build_simple_sse_stream(
        model_id: str,
        delta: dict[str, object],
        *,
        finish_reason: str = "stop",
    ) -> AsyncGenerator[bytes, None]:
        completion_id = f"chatcmpl-{uuid.uuid4().hex[:24]}"
        created = int(time.time())
        chunk_body = {
            "id": completion_id,
            "object": "chat.completion.chunk",
            "created": created,
            "model": model_id,
            "choices": [
                {
                    "index": 0,
                    "delta": delta,
                    "finish_reason": None,
                }
            ],
        }
        chunk_end = {
            "id": completion_id,
            "object": "chat.completion.chunk",
            "created": created,
            "model": model_id,
            "choices": [
                {
                    "index": 0,
                    "delta": {},
                    "finish_reason": finish_reason,
                }
            ],
        }
        yield f"data: {json.dumps(chunk_body, ensure_ascii=False)}\n\n".encode("utf-8")
        yield f"data: {json.dumps(chunk_end, ensure_ascii=False)}\n\n".encode("utf-8")
        yield b"data: [DONE]\n\n"

    @staticmethod
    async def _stream_direct_sse(
        opened: _GeminiOpenedStream,
        completion_id: str,
        created_ts: int,
        model_id: str,
    ) -> AsyncGenerator[bytes, None]:
        converter = _GeminiStreamConverter(completion_id, created_ts, model_id)
        buf = ""
        try:
            async for raw_chunk in opened.iterator:
                buf += raw_chunk.decode("utf-8", errors="replace")
                while "\n" in buf:
                    line, buf = buf.split("\n", 1)
                    line = line.strip()
                    if not line.startswith("data:"):
                        continue
                    data_str = line[5:].strip()
                    if not data_str or data_str == "[DONE]":
                        continue
                    try:
                        obj = json.loads(data_str)
                    except json.JSONDecodeError:
                        continue
                    for out_chunk in converter.feed(obj):
                        yield f"data: {json.dumps(out_chunk, ensure_ascii=False)}\n\n".encode(
                            "utf-8"
                        )
            for final_chunk in converter.finalize():
                yield f"data: {json.dumps(final_chunk, ensure_ascii=False)}\n\n".encode(
                    "utf-8"
                )
            yield b"data: [DONE]\n\n"
        finally:
            try:
                opened.response.release()
            except Exception:
                pass
            await _close_aiohttp_session_shielded(opened.session)

    def __init__(
        self, credentials: list[GeminiOAuthCredential], backend: str = "auto"
    ) -> None:
        self.credentials = list(credentials)
        self.backend = (
            backend if backend in GEMINI_VALID_BACKENDS else GEMINI_BACKEND_AUTO
        )
        self._cursor = 0
        self._lock = asyncio.Lock()
        self.stream_coordinator = (
            _m_ve_gemini_robin_client_stream.GeminiClientStreamCoordinator()
        )

    def _persist_refreshed_token(
        self,
        cred: GeminiOAuthCredential,
        *,
        metadata_only: bool = False,
        expected_generation: int | None = None,
        update_runtime_cache: bool = True,
    ) -> None:
        if update_runtime_cache:
            with _GEMINI_RUNTIME_TOKEN_LOCK:
                if (
                    expected_generation is not None
                    and expected_generation
                    < self._ROBIN_CRED_LATEST_GEN.get(cred.credential_id, 0)
                ):
                    return
                if metadata_only:
                    cached = _GEMINI_RUNTIME_TOKEN_CACHE.get(cred.credential_id)
                    if cached is not None:
                        c_tok, c_exp, c_proj, c_tier = cached
                        _GEMINI_RUNTIME_TOKEN_CACHE[cred.credential_id] = (
                            c_tok,
                            c_exp,
                            cred.project_id or c_proj,
                            cred.user_tier or c_tier,
                        )
                else:
                    existing_cached = _GEMINI_RUNTIME_TOKEN_CACHE.get(
                        cred.credential_id
                    )
                    _GEMINI_RUNTIME_TOKEN_CACHE[cred.credential_id] = (
                        cred.access_token,
                        cred.expiry,
                        cred.project_id
                        or (existing_cached[2] if existing_cached else ""),
                        cred.user_tier
                        or (existing_cached[3] if existing_cached else ""),
                    )
        if not cred.source_path or cred.source_path.startswith(
            ("env:", "keychain:", "gemini_app:")
        ):
            return
        if metadata_only and not cred.project_id and not cred.user_tier:
            return
        target = Path(cred.source_path)
        with self._ROBIN_CRED_FILE_IO_LOCK:
            if expected_generation is not None:
                with _GEMINI_RUNTIME_TOKEN_LOCK:
                    if expected_generation < self._ROBIN_CRED_LATEST_GEN.get(
                        cred.credential_id, 0
                    ):
                        return
            try:
                if target.is_symlink():
                    target = target.resolve()
                if not target.is_file():
                    return
                existing = json.loads(target.read_text(encoding="utf-8"))
            except (OSError, json.JSONDecodeError):
                return
            if not isinstance(existing, dict):
                return
            if metadata_only:
                if cred.project_id:
                    existing["project_id"] = cred.project_id
                if cred.user_tier:
                    existing["user_tier"] = cred.user_tier
            else:
                expiry_iso = (
                    datetime.fromtimestamp(
                        cred.expiry, tz=datetime.now().astimezone().tzinfo
                    ).isoformat()
                    if cred.expiry > 0
                    else ""
                )
                if isinstance(existing.get("token"), dict):
                    existing["token"]["access_token"] = cred.access_token
                    if expiry_iso:
                        existing["token"]["expiry"] = expiry_iso
                    if cred.project_id:
                        existing["project_id"] = cred.project_id
                    if cred.user_tier:
                        existing["user_tier"] = cred.user_tier
                else:
                    existing["access_token"] = cred.access_token
                    if expiry_iso:
                        existing["expiry"] = expiry_iso
            tmp_path: str | None = None
            try:
                fd, tmp_path = tempfile.mkstemp(
                    prefix=f".{target.name}.",
                    suffix=".tmp",
                    dir=str(target.parent),
                )
                with os.fdopen(fd, "w", encoding="utf-8") as tmp_fp:
                    tmp_fp.write(json.dumps(existing, indent=2))
                    tmp_fp.flush()
                    os.fsync(tmp_fp.fileno())
                os.replace(tmp_path, target)
                tmp_path = None
            except OSError:
                pass
            finally:
                if tmp_path is not None:
                    try:
                        os.unlink(tmp_path)
                    except OSError:
                        pass

    @staticmethod
    def _callable_supports_kwarg(fn: object, name: str) -> bool:
        if not callable(fn):
            return False
        try:
            params = inspect.signature(fn).parameters
        except (TypeError, ValueError):
            return False
        return name in params or any(
            p.kind == inspect.Parameter.VAR_KEYWORD for p in params.values()
        )

    def _commit_refreshed_token_if_latest(
        self,
        cred: GeminiOAuthCredential,
        old_token: str,
        device_id: str,
        generation: int,
    ) -> bool:
        with _GEMINI_RUNTIME_TOKEN_LOCK:
            if generation < self._ROBIN_CRED_LATEST_GEN.get(cred.credential_id, 0):
                return False
            self._ROBIN_CRED_LATEST_GEN[cred.credential_id] = generation
            existing_cached = _GEMINI_RUNTIME_TOKEN_CACHE.get(cred.credential_id)
            _GEMINI_RUNTIME_TOKEN_CACHE[cred.credential_id] = (
                cred.access_token,
                cred.expiry,
                cred.project_id or (existing_cached[2] if existing_cached else ""),
                cred.user_tier or (existing_cached[3] if existing_cached else ""),
            )
        _robin_migrate_account_caches(old_token, cred.access_token, device_id=device_id)
        persist_fn = self._persist_refreshed_token
        supports_expected_gen = self._callable_supports_kwarg(
            persist_fn, "expected_generation"
        )
        supports_update_cache = self._callable_supports_kwarg(
            persist_fn, "update_runtime_cache"
        )
        if supports_expected_gen and supports_update_cache:
            persist_fn(
                cred,
                expected_generation=generation,
                update_runtime_cache=False,
            )
        elif supports_expected_gen:
            persist_fn(cred, expected_generation=generation)
        else:
            persist_fn(cred)
        return True

    async def _run_token_refresh_leader(
        self,
        session: aiohttp.ClientSession,
        cred: GeminiOAuthCredential,
        *,
        force_refresh: bool,
        generation: int = 0,
        timeout_s: float | None = None,
    ) -> _RobinTokenRefreshResult:
        if generation <= 0:
            generation = self._next_token_refresh_gen()

        def _snapshot() -> _RobinTokenRefreshResult:
            return _RobinTokenRefreshResult(
                access_token=cred.access_token,
                expiry=cred.expiry,
                auth_method=cred.auth_method,
                client_id=cred.client_id,
                client_secret=cred.client_secret,
                refresh_token=cred.refresh_token,
                project_id=cred.project_id,
                user_tier=cred.user_tier,
                generation=generation,
            )

        explicit_timeout = timeout_s is not None and float(timeout_s) > 0.0
        oauth_budget = (
            max(_m_ve_core_config._ROBIN_TOKEN_REFRESH_MIN_BUDGET_S, float(timeout_s))
            if explicit_timeout and timeout_s is not None
            else max(
                _m_ve_core_config._ROBIN_TOKEN_REFRESH_DEFAULT_MIN_BUDGET_S,
                float(_m_ve_core_config.GEMINI_CONNECT_TIMEOUT_SECONDS),
            )
        )
        oauth_deadline = time.monotonic() + oauth_budget

        if force_refresh:
            with _GEMINI_RUNTIME_TOKEN_LOCK:
                if generation >= self._ROBIN_CRED_LATEST_GEN.get(cred.credential_id, 0):
                    self._ROBIN_CRED_LATEST_GEN[cred.credential_id] = generation
                    _GEMINI_RUNTIME_TOKEN_CACHE.pop(cred.credential_id, None)
            if cred.auth_method == "gemini_app":
                with _GEMINI_APP_CRED_LOCK:
                    _m_ve_gemini_common_models._GEMINI_APP_CRED_CACHE = (0.0, [])
        old_token = str(cred.access_token or "")
        cred_dev_id = _robin_get_device_id(cred.credential_id)
        if cred.auth_method == "gemini_app":
            rem_kc = oauth_deadline - time.monotonic()
            if rem_kc <= 0.0:
                if explicit_timeout:
                    raise asyncio.TimeoutError()
                fresh_list: list[GeminiOAuthCredential] = []
            else:
                kc_timeout = (
                    max(_m_ve_core_config._ROBIN_TOKEN_REFRESH_MIN_BUDGET_S, rem_kc)
                    if explicit_timeout
                    else max(
                        _m_ve_core_config._ROBIN_TOKEN_REFRESH_MIN_BUDGET_S,
                        min(
                            rem_kc,
                            max(
                                _m_ve_core_config._ROBIN_TOKEN_REFRESH_MIN_BUDGET_S,
                                oauth_budget
                                * _m_ve_core_config._ROBIN_TOKEN_REFRESH_KEYCHAIN_BUDGET_RATIO,
                            ),
                        ),
                    )
                )
                try:
                    fresh_list = await asyncio.wait_for(
                        asyncio.to_thread(_gemini_read_gemini_app_credentials),
                        timeout=kc_timeout,
                    )
                except asyncio.TimeoutError:
                    if explicit_timeout:
                        raise
                    fresh_list = []
            matched_fresh = False
            for fresh in fresh_list:
                fresh_email = str(getattr(fresh, "email", "") or "")
                cred_email = str(getattr(cred, "email", "") or "")
                if fresh.credential_id == cred.credential_id or (
                    fresh_email and fresh_email == cred_email
                ):
                    if fresh.refresh_token:
                        cred.refresh_token = fresh.refresh_token
                    if (
                        fresh.access_token
                        and fresh.access_token != cred.access_token
                        and not fresh.needs_refresh()
                    ):
                        cred.access_token = fresh.access_token
                        cred.expiry = fresh.expiry
                        self._commit_refreshed_token_if_latest(
                            cred, old_token, cred_dev_id, generation
                        )
                        return _snapshot()
                    matched_fresh = True
                    break
            if not force_refresh and not matched_fresh:
                cache_expired = False
                with _GEMINI_APP_CRED_LOCK:
                    cached_at, _ = _m_ve_gemini_common_models._GEMINI_APP_CRED_CACHE
                    if (
                        cached_at > 0
                        and (time.monotonic() - cached_at)
                        >= _m_ve_core_config.GEMINI_CREDENTIAL_CACHE_TTL_SECONDS
                    ):
                        _m_ve_gemini_common_models._GEMINI_APP_CRED_CACHE = (0.0, [])
                        cache_expired = True
                if cache_expired:
                    rem_kc2 = oauth_deadline - time.monotonic()
                    if rem_kc2 <= 0.0:
                        if explicit_timeout:
                            raise asyncio.TimeoutError()
                        fresh_list_retry: list[GeminiOAuthCredential] = []
                    else:
                        kc_timeout2 = (
                            max(
                                _m_ve_core_config._ROBIN_TOKEN_REFRESH_MIN_BUDGET_S,
                                rem_kc2,
                            )
                            if explicit_timeout
                            else max(
                                _m_ve_core_config._ROBIN_TOKEN_REFRESH_MIN_BUDGET_S,
                                min(
                                    rem_kc2,
                                    max(
                                        _m_ve_core_config._ROBIN_TOKEN_REFRESH_MIN_BUDGET_S,
                                        oauth_budget
                                        * _m_ve_core_config._ROBIN_TOKEN_REFRESH_KEYCHAIN_BUDGET_RATIO,
                                    ),
                                ),
                            )
                        )
                        try:
                            fresh_list_retry = await asyncio.wait_for(
                                asyncio.to_thread(_gemini_read_gemini_app_credentials),
                                timeout=kc_timeout2,
                            )
                        except asyncio.TimeoutError:
                            if explicit_timeout:
                                raise
                            fresh_list_retry = []
                    for fresh in fresh_list_retry:
                        fresh_email = str(getattr(fresh, "email", "") or "")
                        cred_email = str(getattr(cred, "email", "") or "")
                        if fresh.credential_id == cred.credential_id or (
                            fresh_email and fresh_email == cred_email
                        ):
                            if fresh.refresh_token:
                                cred.refresh_token = fresh.refresh_token
                            if (
                                fresh.access_token
                                and fresh.access_token != cred.access_token
                                and not fresh.needs_refresh()
                            ):
                                cred.access_token = fresh.access_token
                                cred.expiry = fresh.expiry
                                self._commit_refreshed_token_if_latest(
                                    cred, old_token, cred_dev_id, generation
                                )
                                return _snapshot()
                            break
        if not cred.refresh_token:
            if cred.access_token and not force_refresh:
                return _snapshot()
            raise RuntimeError(
                "Gemini OAuth credential has neither access_token nor refresh_token"
            )

        # `gemini_app` refresh tokens are bound to `GEMINI_APP_CLIENT_ID`; falling back to
        # other OAuth client IDs on a transient timeout only produces a misleading
        # `unauthorized_client` error. Retry the matching client configuration instead.
        if cred.auth_method == "gemini_app" or (
            cred.client_id and cred.client_id == GEMINI_APP_CLIENT_ID
        ):
            eff_cid = cred.client_id or GEMINI_APP_CLIENT_ID
            eff_secret = cred.client_secret or GEMINI_APP_CLIENT_SECRET
            candidates: list[tuple[str, str, str]] = [
                ("gemini_app", eff_cid, eff_secret),
                ("gemini_app", eff_cid, eff_secret),
            ]
        else:
            candidates = []
            seen_candidates: set[tuple[str, str, str]] = set()
            raw_candidates: list[tuple[str, str, str]] = [
                (cred.auth_method, cred.client_id, cred.client_secret)
            ]
            for method, cid, csecret in GEMINI_OAUTH_CLIENT_CONFIGS:
                if cid != cred.client_id:
                    raw_candidates.append((method, cid, csecret))
            for method, cid, csecret in raw_candidates:
                dedup_key = (cid, csecret, cred.refresh_token)
                if dedup_key not in seen_candidates:
                    seen_candidates.add(dedup_key)
                    candidates.append((method, cid, csecret))

        own_session: aiohttp.ClientSession | None = None
        use_own_session = getattr(
            session, "post", None
        ) is not None and not _robin_session_post_is_custom(session)
        last_err = "OAuth token refresh failed"
        saw_timeout_or_exhausted = False
        had_non_timeout_error = False
        try:
            # Use a dedicated ClientSession so leader teardown/cancellation is isolated from caller session lifecycle.
            if use_own_session:
                if bool(getattr(session, "trust_env", False)):
                    own_session = aiohttp.ClientSession(trust_env=True)
                else:
                    own_session = aiohttp.ClientSession()
                post_session = own_session
            else:
                post_session = session
            post_fn = post_session.post
            supports_timeout = self._callable_supports_kwarg(post_fn, "timeout")
            for attempt_idx, (method, cid, csecret) in enumerate(candidates):
                rem_budget = oauth_deadline - time.monotonic()
                if rem_budget <= 0.0:
                    saw_timeout_or_exhausted = True
                    break
                form: dict[str, str] = {
                    "client_id": cid,
                    "refresh_token": cred.refresh_token,
                    "grant_type": "refresh_token",
                }
                if csecret:
                    form["client_secret"] = csecret
                try:
                    if supports_timeout:
                        has_more_attempts = attempt_idx + 1 < len(candidates)
                        per_attempt_total = (
                            max(
                                _m_ve_core_config._ROBIN_TOKEN_REFRESH_MIN_BUDGET_S,
                                rem_budget
                                * _m_ve_core_config._ROBIN_TOKEN_REFRESH_RETRY_SPLIT_RATIO,
                            )
                            if has_more_attempts
                            else max(
                                _m_ve_core_config._ROBIN_TOKEN_REFRESH_MIN_BUDGET_S,
                                rem_budget,
                            )
                        )
                        per_attempt_connect = per_attempt_total
                        post_cm = post_fn(
                            GEMINI_OAUTH_TOKEN_URL,
                            data=form,
                            headers={
                                "Content-Type": "application/x-www-form-urlencoded"
                            },
                            timeout=aiohttp.ClientTimeout(
                                total=per_attempt_total,
                                connect=per_attempt_connect,
                            ),
                        )
                    else:
                        post_cm = post_fn(
                            GEMINI_OAUTH_TOKEN_URL,
                            data=form,
                            headers={
                                "Content-Type": "application/x-www-form-urlencoded"
                            },
                        )
                    async with post_cm as resp:
                        raw = await resp.read()
                        if resp.status == 200:
                            data = json.loads(raw.decode("utf-8", errors="replace"))
                            access_token = str(data.get("access_token") or "").strip()
                            if access_token:
                                expires_in = float(data.get("expires_in") or 3600.0)
                                cred.access_token = access_token
                                cred.expiry = time.time() + expires_in
                                cred.auth_method = method
                                cred.client_id = cid
                                cred.client_secret = csecret
                                self._commit_refreshed_token_if_latest(
                                    cred, old_token, cred_dev_id, generation
                                )
                                return _snapshot()
                        had_non_timeout_error = True
                        last_err = _m_ve_core_http_utils._parse_http_error_fields(
                            raw,
                            resp.status,
                            default_type="gemini_upstream_error",
                            provider_label="Gemini",
                        )[1]
                        if (
                            resp.status in (400, 401)
                            and attempt_idx == 0
                            and len(candidates) == 2
                            and candidates[0] == candidates[1]
                        ):
                            break
                except asyncio.TimeoutError as exc:
                    saw_timeout_or_exhausted = True
                    last_err = str(exc) or exc.__class__.__name__
                except (aiohttp.ClientError, ValueError) as exc:
                    had_non_timeout_error = True
                    last_err = str(exc) or exc.__class__.__name__
        finally:
            if own_session is not None:
                await _close_aiohttp_session_shielded(own_session)

        if cred.access_token and not force_refresh and not cred.needs_refresh():
            return _snapshot()
        if explicit_timeout and saw_timeout_or_exhausted and not had_non_timeout_error:
            raise asyncio.TimeoutError(last_err)
        raise RuntimeError(f"Failed to refresh Gemini OAuth token: {last_err}")

    async def ensure_access_token(
        self,
        session: aiohttp.ClientSession,
        cred: GeminiOAuthCredential,
        *,
        force_refresh: bool = False,
        timeout_s: float | None = None,
    ) -> str:
        if cred.is_api_key:
            return ""

        has_explicit_timeout = timeout_s is not None and float(timeout_s) > 0.0
        caller_budget = (
            max(_m_ve_core_config._ROBIN_TOKEN_REFRESH_MIN_BUDGET_S, float(timeout_s))
            if has_explicit_timeout and timeout_s is not None
            else max(
                _m_ve_core_config._ROBIN_TOKEN_REFRESH_DEFAULT_MIN_BUDGET_S,
                float(_m_ve_core_config.GEMINI_CONNECT_TIMEOUT_SECONDS),
            )
        )
        caller_deadline: float | None = (
            time.monotonic() + caller_budget if has_explicit_timeout else None
        )
        chase_deadline = (
            caller_deadline
            if caller_deadline is not None
            else time.monotonic() + caller_budget
        )
        stale_tokens: set[str] = set()
        if force_refresh:
            initial_tok = str(cred.access_token or "").strip()
            if initial_tok:
                stale_tokens.add(initial_tok)
            with _GEMINI_RUNTIME_TOKEN_LOCK:
                cached_init = _GEMINI_RUNTIME_TOKEN_CACHE.get(cred.credential_id)
            if cached_init is not None:
                init_c_tok = str(cached_init[0] or "").strip()
                if init_c_tok:
                    stale_tokens.add(init_c_tok)

        loop = asyncio.get_running_loop()
        bucket = self._ROBIN_INFLIGHT_TOKEN_REFRESHES.get(loop)
        if bucket is None:
            bucket = {}
            self._ROBIN_INFLIGHT_TOKEN_REFRESHES[loop] = bucket
        sf_key = cred.credential_id

        def _remaining() -> float | None:
            if caller_deadline is None:
                return None
            return caller_deadline - time.monotonic()

        def _pop_if_same(target_entry: _RobinInflightTokenRefresh) -> None:
            if bucket.get(sf_key) is target_entry:
                bucket.pop(sf_key, None)

        def _apply_cached(
            cached: tuple[str, float, str, str], *, force_overwrite: bool
        ) -> None:
            c_tok, c_exp, c_proj, c_tier = cached
            if force_overwrite:
                if c_tok:
                    cred.access_token = c_tok
                    cred.expiry = c_exp
                if c_proj:
                    cred.project_id = c_proj
                if c_tier:
                    cred.user_tier = c_tier
            else:
                if (not cred.access_token or c_exp > cred.expiry) and c_tok:
                    cred.access_token = c_tok
                    cred.expiry = c_exp
                if not cred.project_id and c_proj:
                    cred.project_id = c_proj
                if not cred.user_tier and c_tier:
                    cred.user_tier = c_tier

        def _spawn_leader(
            *, lead_force: bool, lead_timeout: float | None, lead_budget: float
        ) -> _RobinInflightTokenRefresh:
            gen = self._next_token_refresh_gen()
            cred_copy = replace(cred)
            task = loop.create_task(
                self._run_token_refresh_leader(
                    session,
                    cred_copy,
                    force_refresh=lead_force,
                    generation=gen,
                    timeout_s=lead_timeout,
                )
            )
            new_entry = _RobinInflightTokenRefresh(
                task=task,
                waiters=0,
                force_refresh=lead_force,
                generation=gen,
                budget_s=lead_budget,
            )
            bucket[sf_key] = new_entry

            def _cleanup_entry(
                done_task: asyncio.Task[_RobinTokenRefreshResult],
                _bucket: dict[str, _RobinInflightTokenRefresh] = bucket,
                _key: str = sf_key,
                _entry: _RobinInflightTokenRefresh = new_entry,
            ) -> None:
                if _bucket.get(_key) is _entry:
                    _bucket.pop(_key, None)
                if not done_task.cancelled():
                    done_task.exception()

            task.add_done_callback(_cleanup_entry)
            return new_entry

        async def _await_entry(
            target_entry: _RobinInflightTokenRefresh,
        ) -> _RobinTokenRefreshResult:
            target_entry.waiters += 1
            try:
                rem_wait = _remaining()
                if rem_wait is not None:
                    if rem_wait <= 0.0:
                        raise asyncio.TimeoutError()
                    return await asyncio.wait_for(
                        asyncio.shield(target_entry.task),
                        timeout=max(0.01, rem_wait),
                    )
                return await asyncio.shield(target_entry.task)
            finally:
                target_entry.waiters -= 1
                if target_entry.waiters <= 0:
                    _pop_if_same(target_entry)
                    if not target_entry.task.done():
                        target_entry.task.cancel()

        def _can_retry_after_short_leader(
            target_entry: _RobinInflightTokenRefresh, exc: Exception
        ) -> bool:
            if not (isinstance(exc, asyncio.TimeoutError) and target_entry.task.done()):
                return False
            rem_after = chase_deadline - time.monotonic()
            return (
                rem_after
                > target_entry.budget_s
                + _m_ve_core_config._ROBIN_TOKEN_REFRESH_MIN_BUDGET_S
                and rem_after > _m_ve_core_config._ROBIN_TOKEN_REFRESH_MIN_BUDGET_S
            )

        joined_normal = False
        join_retries = 0
        while True:
            if not force_refresh:
                with _GEMINI_RUNTIME_TOKEN_LOCK:
                    cached = _GEMINI_RUNTIME_TOKEN_CACHE.get(cred.credential_id)
                if cached is not None:
                    _apply_cached(cached, force_overwrite=False)
                if not cred.needs_refresh() and cred.access_token:
                    return cred.access_token

            entry = bucket.get(sf_key)
            if entry is not None and entry.task.done():
                _pop_if_same(entry)
                entry = None

            round_result: _RobinTokenRefreshResult | None = None
            if entry is not None and (not force_refresh or entry.force_refresh):
                try:
                    round_result = await _await_entry(entry)
                except asyncio.CancelledError:
                    cur_task = asyncio.current_task()
                    if (
                        (cur_task is not None and cur_task.cancelling() > 0)
                        or join_retries
                        >= _m_ve_core_config._ROBIN_TOKEN_REFRESH_MAX_JOIN_RETRIES
                    ):
                        raise
                    join_retries += 1
                    _pop_if_same(entry)
                    continue
                except Exception as exc:
                    if (
                        join_retries
                        < _m_ve_core_config._ROBIN_TOKEN_REFRESH_MAX_JOIN_RETRIES
                        and _can_retry_after_short_leader(entry, exc)
                    ):
                        join_retries += 1
                        _pop_if_same(entry)
                        continue
                    raise
            elif (
                entry is not None
                and force_refresh
                and not entry.force_refresh
                and not joined_normal
            ):
                joined_normal = True
                try:
                    cand_result = await _await_entry(entry)
                    if (
                        cand_result.access_token
                        and cand_result.access_token not in stale_tokens
                        and (
                            cand_result.expiry <= 0.0
                            or cand_result.expiry > time.time() + 60.0
                        )
                    ):
                        round_result = cand_result
                except asyncio.CancelledError:
                    cur_task = asyncio.current_task()
                    if cur_task is not None and cur_task.cancelling() > 0:
                        raise
                except Exception as exc:
                    if isinstance(exc, asyncio.TimeoutError) and not entry.task.done():
                        raise
                if round_result is None:
                    rem_after_normal = _remaining()
                    if rem_after_normal is not None and rem_after_normal <= 0.0:
                        raise asyncio.TimeoutError()
                    if entry.task.done():
                        _pop_if_same(entry)
                    continue
            else:
                rem_lead = _remaining()
                lead_timeout: float | None
                if rem_lead is not None:
                    if rem_lead <= 0.0:
                        raise asyncio.TimeoutError()
                    lead_timeout = max(
                        _m_ve_core_config._ROBIN_TOKEN_REFRESH_MIN_BUDGET_S, rem_lead
                    )
                    lead_budget = lead_timeout
                else:
                    lead_timeout = None
                    lead_budget = caller_budget
                created = _spawn_leader(
                    lead_force=bool(force_refresh),
                    lead_timeout=lead_timeout,
                    lead_budget=lead_budget,
                )
                round_result = await _await_entry(created)

            with _GEMINI_RUNTIME_TOKEN_LOCK:
                latest_gen = self._ROBIN_CRED_LATEST_GEN.get(cred.credential_id, 0)
                latest_cached = _GEMINI_RUNTIME_TOKEN_CACHE.get(cred.credential_id)
            if round_result.generation < latest_gen:
                if latest_cached is not None and latest_cached[0]:
                    _apply_cached(latest_cached, force_overwrite=True)
                    return latest_cached[0]
                if force_refresh:
                    raise RuntimeError(
                        "Robin token refresh superseded by newer generation"
                    )
                return round_result.access_token

            cred.access_token = round_result.access_token
            cred.expiry = round_result.expiry
            cred.auth_method = round_result.auth_method
            cred.client_id = round_result.client_id
            cred.client_secret = round_result.client_secret
            cred.refresh_token = round_result.refresh_token
            cred.project_id = round_result.project_id
            cred.user_tier = round_result.user_tier
            return cred.access_token

    async def ensure_project_id(
        self,
        session: aiohttp.ClientSession,
        cred: GeminiOAuthCredential,
        access_token: str,
    ) -> str:
        env_proj = _gemini_env_project_id()
        if env_proj:
            cred.project_id = env_proj
            return env_proj
        if cred.project_id:
            return cred.project_id
        load_body = {
            "metadata": {
                "ideType": "ANTIGRAVITY",
                "platform": "DARWIN_ARM64",
                "pluginType": "GEMINI",
            }
        }
        headers = {
            "Authorization": f"Bearer {access_token}",
            "Content-Type": "application/json",
            "User-Agent": GEMINI_USER_AGENT,
            "X-Goog-Request-Reason": "antigravity",
        }
        for base_url in (GEMINI_CCPA_DAILY_BASE_URL, GEMINI_CCPA_PROD_BASE_URL):
            url = f"{base_url}/v1internal:loadCodeAssist"
            try:
                async with session.post(url, json=load_body, headers=headers) as resp:
                    if resp.status != 200:
                        continue
                    data = json.loads(
                        (await resp.read()).decode("utf-8", errors="replace")
                    )
                    if not isinstance(data, dict):
                        continue
                    proj = data.get("cloudaicompanionProject")
                    if isinstance(proj, dict):
                        proj = proj.get("name") or proj.get("id") or ""
                    proj_str = str(proj or "").strip()
                    paid_tier = data.get("paidTier")
                    current_tier = data.get("currentTier")
                    tier_obj = (
                        paid_tier
                        if isinstance(paid_tier, dict) and paid_tier.get("id")
                        else current_tier
                        if isinstance(current_tier, dict)
                        else {}
                    )
                    tier_id = str(
                        tier_obj.get("id") or tier_obj.get("name") or ""
                    ).strip()
                    if tier_id and not cred.user_tier:
                        cred.user_tier = tier_id
                    if proj_str:
                        cred.project_id = proj_str
                        self._persist_refreshed_token(cred, metadata_only=True)
                        return proj_str
            except (aiohttp.ClientError, asyncio.TimeoutError, ValueError):
                continue
        return cred.project_id

    def _candidate_targets(
        self,
        spec: GeminiModelSpec,
        base_payload: dict[str, Any],
        cred: GeminiOAuthCredential,
        access_token: str,
        project_id: str,
    ) -> list[tuple[str, str, dict[str, str], dict[str, Any] | bytes]]:
        if cred.is_api_key or self.backend == GEMINI_BACKEND_GENAI:
            api_key = cred.api_key or cred.access_token
            inner_payload = {
                k: v
                for k, v in base_payload.items()
                if k not in _GEMINI_INTERNAL_PAYLOAD_KEYS
            }
            url = (
                f"{GEMINI_GENAI_BASE_URL}/models/{spec.upstream_id}"
                f":streamGenerateContent?alt=sse&key={urllib.parse.quote(api_key)}"
            )
            headers = {
                "Content-Type": "application/json",
                "Accept": "text/event-stream",
            }
            return [(GEMINI_BACKEND_GENAI, url, headers, inner_payload)]

        common_headers = {
            "Authorization": f"Bearer {access_token}",
            "Content-Type": "application/json",
            "Accept": "text/event-stream",
            "User-Agent": GEMINI_USER_AGENT,
            "X-Goog-Request-Reason": "antigravity",
        }
        ccpa_daily_url = (
            f"{GEMINI_CCPA_DAILY_BASE_URL}/v1internal:streamGenerateContent?alt=sse"
        )
        ccpa_prod_url = (
            f"{GEMINI_CCPA_PROD_BASE_URL}/v1internal:streamGenerateContent?alt=sse"
        )
        aicode_url = f"{GEMINI_AICODE_BASE_URL}/v1alpha:streamGenerateContent?alt=sse"

        if self.backend == GEMINI_BACKEND_AICODE:
            aicode_body = _gemini_aicode_payload(spec, base_payload, cred.user_tier)
            return [
                (
                    GEMINI_BACKEND_AICODE,
                    aicode_url,
                    dict(common_headers),
                    aicode_body,
                )
            ]

        remy_cfg = _robin_load_local_remy_settings()
        conv_id = str(base_payload.get("_ve_robin_conv_id") or "").strip()
        parent_req_id = str(base_payload.get("_ve_robin_parent_req_id") or "").strip()
        parent_resp_id = str(base_payload.get("_ve_robin_parent_resp_id") or "").strip()
        steer_active_req_id = str(
            base_payload.get("_ve_robin_steer_active_req_id") or ""
        ).strip()
        robin_attachments = (
            base_payload.get("_ve_robin_uploaded_attachments")
            or base_payload.get("_ve_robin_attachments")
            or []
        )
        raw_q = str(base_payload.get("_ve_query_text") or "").strip()
        query_text = raw_q or (
            robin_attachments[0].file_name
            if isinstance(robin_attachments, list) and robin_attachments
            else "Hello"
        )
        if base_payload.get("_ve_relay_inject_veh_mention"):
            if not _robin_query_has_active_veh_mention(query_text):
                query_text = f"{query_text}{_VE_RELAY_VEH_MENTION_SUFFIX}"
        robin_tools = base_payload.get("_ve_robin_tools")
        has_robin_tools = isinstance(robin_tools, list) and bool(robin_tools)
        connected_folders = base_payload.get("_ve_robin_connected_folders") or [
            os.getcwd()
        ]
        device_id = str(
            base_payload.get("_ve_robin_device_id") or ""
        ).strip() or _robin_get_device_id(cred.credential_id, remy_cfg)
        include_f48 = bool(base_payload.get("_ve_include_thinking_field_48"))
        dsh_sandbox_mode = str(
            base_payload.get("_ve_dsh_sandbox_mode") or "workspace-write"
        )
        mode_cat = int(
            base_payload.get("_ve_robin_mode_category")
            or spec.robin_mode_category
            or GEMINI_ROBIN_MODE_CATEGORY_COMPLEX_TASK
        )
        mode_var = str(
            base_payload.get("_ve_robin_mode_variant_id")
            if "_ve_robin_mode_variant_id" in base_payload
            else spec.robin_mode_variant_id
        ).strip()
        bard_mode_id = str(
            base_payload.get("_ve_robin_bard_mode_id") or ""
        ).strip() or _robin_account_bard_mode_id(access_token, category=mode_cat)

        robin_frames = _robin_build_process_query_frames(
            query_text=query_text,
            conversation_id=conv_id,
            thinking_level=str(
                base_payload.get("_ve_thinking_level") or spec.thinking_level or "HIGH"
            ),
            mode_category=mode_cat,
            mode_variant_id=mode_var,
            remy_settings=remy_cfg,
            parent_request_id=parent_req_id,
            parent_response_id=parent_resp_id,
            device_id=device_id,
            connected_folders=connected_folders,
            tools=robin_tools if has_robin_tools else None,
            include_thinking_field_48=include_f48,
            dsh_sandbox_mode=dsh_sandbox_mode,
            bard_mode_id=bard_mode_id or None,
            attachments=(
                robin_attachments
                if isinstance(robin_attachments, list) and robin_attachments
                else None
            ),
            steer_active_request_id=steer_active_req_id,
        )
        robin_body = _robin_pack_grpc_frames(robin_frames, compress=True)
        robin_headers = _robin_apply_standard_grpc_headers(
            {
                "Authorization": f"Bearer {access_token}",
                "Content-Type": "application/grpc",
                "TE": "trailers",
                "grpc-accept-encoding": "identity,deflate,gzip",
                "accept-encoding": "identity,gzip",
                "User-Agent": GEMINI_ROBIN_GRPC_USER_AGENT,
                "x-ios-bundle-identifier": "com.google.GeminiMacOS",
                "accept-language": "en",
            },
            compressed=True,
        )
        robin_targets: list[tuple[str, str, dict[str, str], dict[str, Any] | bytes]] = [
            (
                GEMINI_BACKEND_ROBIN,
                GEMINI_ROBIN_PROD_URL,
                dict(robin_headers),
                robin_body,
            )
        ]
        if self.backend == GEMINI_BACKEND_ROBIN:
            return robin_targets

        ccpa_body = _gemini_ccpa_payload(spec, base_payload, project_id)
        ccpa_targets: list[tuple[str, str, dict[str, str], dict[str, Any] | bytes]] = [
            (
                GEMINI_BACKEND_CCPA,
                ccpa_daily_url,
                dict(common_headers),
                ccpa_body,
            ),
            (
                GEMINI_BACKEND_CCPA,
                ccpa_prod_url,
                dict(common_headers),
                ccpa_body,
            ),
        ]
        if self.backend == GEMINI_BACKEND_CCPA:
            return ccpa_targets

        if cred.auth_method == "gemini_app":
            return robin_targets
        return ccpa_targets

    async def _open_stream(
        self, spec: GeminiModelSpec, base_payload: dict[str, Any]
    ) -> tuple[_GeminiOpenedStream | None, Response | None]:
        sid_dbg = str(base_payload.get("_ve_session_id") or "default")
        if not self.credentials:
            _gemini_debug_log_event(
                sid_dbg,
                "open_stream_error",
                {
                    "open_stage": "no_credentials",
                    "status_code": 503,
                    "error": "No Gemini credentials configured",
                },
            )
            return (
                None,
                JSONResponse(
                    {
                        "error": {
                            "message": "No Gemini credentials configured",
                            "type": "gemini_auth_error",
                        }
                    },
                    status_code=503,
                ),
            )
        active_cred = self.credentials[0]

        timeout = aiohttp.ClientTimeout(
            total=_m_ve_core_config.GEMINI_TOTAL_TIMEOUT_SECONDS,
            connect=_m_ve_core_config.GEMINI_CONNECT_TIMEOUT_SECONDS,
            sock_connect=_m_ve_core_config.GEMINI_CONNECT_TIMEOUT_SECONDS,
            sock_read=_m_ve_core_config.GEMINI_STREAM_IDLE_TIMEOUT_SECONDS,
        )
        session = aiohttp.ClientSession(timeout=timeout)
        active_resp: aiohttp.ClientResponse | _RobinHTTP2Response | None = None
        open_stage = "init"
        try:
            open_stage = "ensure_access_token"
            access_token = await self.ensure_access_token(session, active_cred)
            is_robin_target = self.backend == GEMINI_BACKEND_ROBIN or (
                self.backend == GEMINI_BACKEND_AUTO
                and active_cred.auth_method == "gemini_app"
            )
            project_id = ""
            mode_cat_req = int(
                base_payload.get("_ve_robin_mode_category")
                or spec.robin_mode_category
                or GEMINI_ROBIN_MODE_CATEGORY_COMPLEX_TASK
            )
            if is_robin_target:
                open_stage = "desktop_identity"
                missing_id_fields = _robin_desktop_identity().missing_fields()
                if missing_id_fields:
                    _gemini_debug_log_event(
                        sid_dbg,
                        "open_stream_error",
                        {
                            "open_stage": open_stage,
                            "status_code": 503,
                            "error": (
                                "Gemini desktop identity is incomplete "
                                f"({', '.join(missing_id_fields)})"
                            ),
                        },
                    )
                    await _close_aiohttp_session_shielded(session)
                    return (
                        None,
                        JSONResponse(
                            {
                                "error": {
                                    "message": (
                                        "Gemini desktop identity is incomplete "
                                        f"({', '.join(missing_id_fields)})"
                                    ),
                                    "type": "gemini_identity_error",
                                }
                            },
                            status_code=503,
                        ),
                    )
                device_id_pre = str(
                    base_payload.get("_ve_robin_device_id") or ""
                ).strip() or _robin_get_device_id(active_cred.credential_id)
                sid_dbg_pre = sid_dbg
                server_tok_pre = str(base_payload.get("_ve_robin_server_token") or "")
                resolved_mode = ""
                if device_id_pre:
                    # Resolve the account's mode id for the requested model category before building
                    # ProcessQuery frames so even the very first request carries `RequestMetadata.bard_mode_id`.
                    open_stage = "resolve_bard_mode_id"
                    resolved_mode = await _robin_resolve_bard_mode_id(
                        session,
                        access_token,
                        device_id_pre,
                        server_token=server_tok_pre,
                        session_id=sid_dbg_pre,
                        category=mode_cat_req,
                    )
                    if resolved_mode:
                        base_payload["_ve_robin_bard_mode_id"] = resolved_mode
                pending_attachments = base_payload.get("_ve_robin_attachments")
                if isinstance(pending_attachments, list) and pending_attachments:
                    mode_for_upload = (
                        resolved_mode
                        or str(base_payload.get("_ve_robin_bard_mode_id") or "").strip()
                        or _robin_account_bard_mode_id(
                            access_token, category=mode_cat_req
                        )
                    )
                    open_stage = "upload_attachments"
                    try:
                        uploaded_attachments = (
                            await _robin_upload_and_process_attachments(
                                session,
                                access_token,
                                pending_attachments,
                                device_id=device_id_pre,
                                bard_mode_id=mode_for_upload or None,
                                server_token=server_tok_pre,
                                session_id=sid_dbg_pre,
                            )
                        )
                    except RuntimeError as up_exc:
                        if "status=401" in str(up_exc) and not active_cred.is_api_key:
                            open_stage = "upload_attachments_refresh_401"
                            refreshed_tok = await self.ensure_access_token(
                                session, active_cred, force_refresh=True
                            )
                            if refreshed_tok:
                                access_token = refreshed_tok
                                open_stage = "upload_attachments_401_retry"
                                uploaded_attachments = (
                                    await _robin_upload_and_process_attachments(
                                        session,
                                        access_token,
                                        pending_attachments,
                                        device_id=device_id_pre,
                                        bard_mode_id=mode_for_upload or None,
                                        server_token=server_tok_pre,
                                        session_id=sid_dbg_pre,
                                    )
                                )
                            else:
                                raise
                        else:
                            raise
                    base_payload["_ve_robin_uploaded_attachments"] = (
                        uploaded_attachments
                    )
            elif not active_cred.is_api_key and self.backend != GEMINI_BACKEND_GENAI:
                open_stage = "ensure_project_id"
                project_id = await self.ensure_project_id(
                    session, active_cred, access_token
                )

            targets = self._candidate_targets(
                spec, base_payload, active_cred, access_token, project_id
            )
            last_status = 502
            last_msg = "Gemini upstream request failed"
            refresh_error = ""

            targets_tried = 0
            last_backend = ""
            for backend_name, url, headers, payload in targets:
                targets_tried += 1
                last_backend = backend_name
                if backend_name == GEMINI_BACKEND_ROBIN:
                    device_id = str(
                        base_payload.get("_ve_robin_device_id") or ""
                    ).strip() or _robin_get_device_id(active_cred.credential_id)
                    folders = base_payload.get("_ve_robin_connected_folders") or [
                        os.getcwd()
                    ]
                    robin_tools = base_payload.get("_ve_robin_tools")
                    dsh_sandbox_mode = str(
                        base_payload.get("_ve_dsh_sandbox_mode") or "workspace-write"
                    )
                    active_bard_mode_id = str(
                        base_payload.get("_ve_robin_bard_mode_id") or ""
                    ).strip() or _robin_account_bard_mode_id(
                        access_token, category=mode_cat_req
                    )
                    if device_id and robin_tools:
                        open_stage = "ensure_device_registered"
                        await _robin_ensure_device_registered(
                            session,
                            access_token,
                            device_id,
                            bard_mode_id=active_bard_mode_id or None,
                            connected_folders=folders,
                            tools=robin_tools,
                            session_id=sid_dbg,
                            dsh_sandbox_mode=dsh_sandbox_mode,
                        )
                    uploaded_att_dbg = (
                        base_payload.get("_ve_robin_uploaded_attachments")
                        or base_payload.get("_ve_robin_attachments")
                        or []
                    )
                    _gemini_debug_log_event(
                        sid_dbg,
                        "process_query_open",
                        {
                            "url": url,
                            "device_id": device_id,
                            "mode_category": mode_cat_req,
                            "mode_variant_id": base_payload.get(
                                "_ve_robin_mode_variant_id", spec.robin_mode_variant_id
                            ),
                            "bard_mode_id": active_bard_mode_id,
                            "conv_id": base_payload.get("_ve_robin_conv_id", ""),
                            "parent_req_id": base_payload.get(
                                "_ve_robin_parent_req_id", ""
                            ),
                            "parent_resp_id": base_payload.get(
                                "_ve_robin_parent_resp_id", ""
                            ),
                            "steer_active_req_id": base_payload.get(
                                "_ve_robin_steer_active_req_id", ""
                            ),
                            "query_text": base_payload.get("_ve_query_text", ""),
                            "attachments_count": len(uploaded_att_dbg)
                            if isinstance(uploaded_att_dbg, list)
                            else 0,
                            "connected_folders": folders,
                            "dsh_sandbox_mode": dsh_sandbox_mode,
                            "tools_count": len(robin_tools)
                            if isinstance(robin_tools, list)
                            else 0,
                        },
                    )
                    open_stage = "post_stream"
                    if _robin_session_post_is_custom(session):
                        resp = await session.post(
                            url,
                            data=payload if isinstance(payload, bytes) else None,
                            json=payload if isinstance(payload, dict) else None,
                            headers=headers,
                        )
                    else:
                        resp = await _robin_post_http2_grpc(
                            url,
                            headers,
                            bytes(payload)
                            if isinstance(payload, (bytes, bytearray))
                            else b"",
                            end_stream=True,
                        )
                else:
                    open_stage = "post_stream"
                    resp = await session.post(
                        url,
                        json=payload if isinstance(payload, dict) else None,
                        data=payload if isinstance(payload, bytes) else None,
                        headers=headers,
                    )
                active_resp = resp

                if (
                    resp.status == 401
                    and not active_cred.is_api_key
                    and isinstance(headers, dict)
                    and "Authorization" in headers
                ):
                    raw_401 = await resp.read()
                    active_resp = None
                    await self._release_handover_ert_resp(resp)
                    open_stage = "refresh_401"
                    try:
                        refreshed_tok = await self.ensure_access_token(
                            session, active_cred, force_refresh=True
                        )
                    except Exception as ref_exc:
                        refresh_error = f"{type(ref_exc).__name__}: {ref_exc}"[:200]
                        refreshed_tok = ""
                    if refreshed_tok:
                        access_token = refreshed_tok
                        headers = dict(headers)
                        headers["Authorization"] = f"Bearer {access_token}"
                        open_stage = "post_stream_401_retry"
                        if backend_name == GEMINI_BACKEND_ROBIN:
                            if _robin_session_post_is_custom(session):
                                resp = await session.post(
                                    url,
                                    data=payload
                                    if isinstance(payload, bytes)
                                    else None,
                                    json=payload if isinstance(payload, dict) else None,
                                    headers=headers,
                                )
                            else:
                                resp = await _robin_post_http2_grpc(
                                    url,
                                    headers,
                                    bytes(payload)
                                    if isinstance(payload, (bytes, bytearray))
                                    else b"",
                                    end_stream=True,
                                )
                        else:
                            resp = await session.post(
                                url,
                                json=payload if isinstance(payload, dict) else None,
                                data=payload if isinstance(payload, bytes) else None,
                                headers=headers,
                            )
                        active_resp = resp
                    else:
                        last_status = 401
                        _, last_msg = _m_ve_core_http_utils._parse_http_error_fields(
                            raw_401,
                            401,
                            default_type="gemini_upstream_error",
                            provider_label="Gemini",
                        )
                        continue

                if resp.status >= 400:
                    raw_err = await resp.read()
                    active_resp = None
                    await self._release_handover_ert_resp(resp)
                    last_status = resp.status
                    _, last_msg = _m_ve_core_http_utils._parse_http_error_fields(
                        raw_err,
                        resp.status,
                        default_type="gemini_upstream_error",
                        provider_label="Gemini",
                    )
                    continue

                opened_stream = _GeminiOpenedStream(
                    session=session,
                    response=resp,
                    backend=backend_name,
                    prefetched_chunks=[],
                    iterator=resp.content.iter_any(),
                    credential_id=active_cred.credential_id,
                    access_token=access_token,
                    device_id=str(base_payload.get("_ve_robin_device_id") or ""),
                    bard_mode_id=str(
                        base_payload.get("_ve_robin_bard_mode_id") or ""
                    ).strip(),
                    mode_category=mode_cat_req,
                )
                active_resp = None
                return opened_stream, None

            err_status = last_status if last_status >= 400 else 502
            err_dbg_payload: dict[str, object] = {
                "open_stage": open_stage,
                "status_code": err_status,
                "backend": last_backend or self.backend,
                "targets_tried": targets_tried,
                "error": str(last_msg or "")[:300],
            }
            if refresh_error:
                err_dbg_payload["refresh_error"] = refresh_error
            _gemini_debug_log_event(
                sid_dbg,
                "open_stream_error",
                err_dbg_payload,
            )
            await _close_aiohttp_session_shielded(session)
            return (
                None,
                JSONResponse(
                    {
                        "error": {
                            "message": last_msg,
                            "type": "gemini_upstream_error",
                        }
                    },
                    status_code=err_status,
                ),
            )
        except BaseException as exc:
            deferred_cancel: asyncio.CancelledError | None = None
            if active_resp is not None:
                resp_to_release = active_resp
                active_resp = None
                try:
                    await self._release_handover_ert_resp(resp_to_release)
                except asyncio.CancelledError as cancel_exc:
                    deferred_cancel = cancel_exc
                except Exception:
                    pass
            try:
                await _close_aiohttp_session_shielded(session)
            except asyncio.CancelledError as cancel_exc:
                if deferred_cancel is None:
                    deferred_cancel = cancel_exc
            _gemini_debug_log_event(
                sid_dbg,
                "open_stream_error",
                {
                    "open_stage": open_stage,
                    "error_type": type(exc).__name__,
                    "error": str(exc)[:300],
                    "cancelled": isinstance(exc, asyncio.CancelledError)
                    or deferred_cancel is not None,
                },
            )
            if deferred_cancel is not None and isinstance(exc, Exception):
                raise deferred_cancel from exc
            if not isinstance(exc, Exception):
                raise
            return (
                None,
                JSONResponse(
                    {
                        "error": {
                            "message": str(exc) or "Gemini stream setup failed",
                            "type": "gemini_upstream_error",
                        }
                    },
                    status_code=502,
                ),
            )

    async def _resolve_server_session_title(
        self,
        messages: Sequence[Any],
        principal_id: str,
    ) -> str:
        """Resolve the Gemini server-generated session title for a DSH title generation request.

        The service first echoes the raw user query as the conversation title and only
        later replaces it with the generated title. DSH must receive the generated one,
        so this waits (bounded by `_m_ve_core_config.GEMINI_TITLE_WAIT_SECONDS`) instead of falling back to
        the prompt after the first empty poll.
        """
        title_boot_key, first_human_text = _dsh_extract_title_request_boot_key(
            messages, principal_id=principal_id
        )
        query_norm = _dsh_normalize_title_text(first_human_text)
        arrived_at = time.time()

        def lookup_session(created_after: float) -> _RobinSessionState | None:
            # The title request carries the same human message as the chat request, so its
            # boot_key is identical by construction. The creation window separates "the
            # turn that just arrived" from an earlier conversation that used the same
            # prompt.
            return _robin_find_session_by_boot_key(
                title_boot_key,
                principal_id=principal_id,
                created_after=created_after,
            )

        sess_state: _RobinSessionState | None = None

        def final_title(raw: str) -> str:
            clean = _dsh_normalize_title_text(raw)
            if not clean:
                return ""
            if _dsh_title_is_provisional(clean, first_human_text):
                return ""
            active_r = sess_state.active_run if sess_state is not None else None
            run_q = str(active_r.query_text if active_r is not None else "").strip()
            if (
                run_q
                and run_q != first_human_text
                and _dsh_title_is_provisional(clean, run_q)
            ):
                return ""
            return clean

        deadline = time.monotonic() + max(
            _m_ve_core_config._GEMINI_TITLE_MIN_WAIT_SECONDS,
            _m_ve_core_config.GEMINI_TITLE_WAIT_SECONDS,
        )

        # Case 1: the chat request already created its session (it may also race a few ms
        # behind the title request). Accept only a session created within the recent
        # window, so a repeated prompt never binds to an older conversation.
        sess_state = lookup_session(
            arrived_at - _m_ve_core_config.GEMINI_TITLE_RECENT_WINDOW_SECONDS
        )

        # Case 2: the chat request has not arrived yet (measured 7ms later at 20:39:52).
        # Wait for it and accept only sessions created after this title request arrived.
        if sess_state is None:
            session_wait_deadline = min(
                deadline,
                time.monotonic() + _m_ve_core_config.GEMINI_TITLE_SESSION_WAIT_SECONDS,
            )
            while sess_state is None and time.monotonic() < session_wait_deadline:
                await asyncio.sleep(_m_ve_core_config._ROBIN_TITLE_POLL_INTERVAL_S)
                sess_state = lookup_session(
                    arrived_at - _m_ve_core_config._ROBIN_TITLE_FALLBACK_POLL_S
                )

        if (
            sess_state is not None
            and not sess_state.conversation_id
            and sess_state.conversation_ready_event is not None
        ):
            try:
                await asyncio.wait_for(
                    sess_state.conversation_ready_event.wait(),
                    timeout=min(
                        _m_ve_core_config._ROBIN_TITLE_FETCH_TIMEOUT_S,
                        max(
                            _m_ve_core_config._ROBIN_TITLE_POLL_INTERVAL_S,
                            deadline - time.monotonic(),
                        ),
                    ),
                )
            except (TimeoutError, asyncio.TimeoutError):
                pass
            except Exception:
                pass

        ready = final_title(sess_state.title) if sess_state is not None else ""
        if ready:
            self._last_title_source = "session_cache"
            return ready

        poll_interval = float(_m_ve_core_config._ROBIN_TITLE_SSE_POLL_INTERVAL_S)
        next_poll_at = time.monotonic()
        fetch_error = ""
        if self.credentials:
            active_cred = self.credentials[0]
            title_fetch_timeout_s = float(
                _m_ve_core_config._ROBIN_TITLE_FETCH_TIMEOUT_S
            )
            timeout = aiohttp.ClientTimeout(
                total=title_fetch_timeout_s,
                connect=max(0.5, title_fetch_timeout_s * 0.5),
            )
            async with aiohttp.ClientSession(timeout=timeout) as t_sess:
                while time.monotonic() < deadline:
                    latest_sess = lookup_session(
                        arrived_at
                        - _m_ve_core_config.GEMINI_TITLE_RECENT_WINDOW_SECONDS
                    )
                    if latest_sess is not None:
                        sess_state = latest_sess
                    ready = (
                        final_title(sess_state.title) if sess_state is not None else ""
                    )
                    if ready:
                        self._last_title_source = "pq_stream"
                        return ready
                    # The turn's own state says nothing about title generation: the
                    # service can publish the title well after the run reports TERMINAL.
                    # Only the total budget bounds this wait.
                    target_conv_id = (
                        sess_state.conversation_id if sess_state is not None else ""
                    )
                    now = time.monotonic()
                    if target_conv_id and now >= next_poll_at:
                        next_poll_at = now + poll_interval
                        poll_interval = min(2.5, poll_interval * 1.7)
                        try:
                            fetch_budget = max(
                                _m_ve_core_config._ROBIN_TITLE_FALLBACK_POLL_S,
                                deadline - time.monotonic(),
                            )
                            access_token = await asyncio.wait_for(
                                self.ensure_access_token(t_sess, active_cred),
                                timeout=fetch_budget,
                            )
                            device_id = _robin_get_device_id(active_cred.credential_id)
                            # Never let one fetch push the request past the client's
                            # timeout: the poll must stay inside the remaining budget.
                            fetch_budget = max(
                                _m_ve_core_config._ROBIN_TITLE_FALLBACK_POLL_S,
                                deadline - time.monotonic(),
                            )
                            fetched, source = await asyncio.wait_for(
                                _robin_fetch_server_title(
                                    t_sess,
                                    access_token,
                                    target_conv_id,
                                    device_id=device_id,
                                ),
                                timeout=min(title_fetch_timeout_s, fetch_budget),
                            )
                            stream_ready = (
                                final_title(sess_state.title)
                                if sess_state is not None
                                else ""
                            )
                            if stream_ready:
                                self._last_title_source = "pq_stream"
                                return stream_ready
                            ready = final_title(fetched)
                            if ready:
                                if sess_state is not None:
                                    sess_state.title = ready
                                    if sess_state.title_ready_event is not None:
                                        sess_state.title_ready_event.set()
                                _gemini_debug_log_event(
                                    title_boot_key,
                                    "title_fetched",
                                    {
                                        "source": source,
                                        "conversation_id": target_conv_id,
                                        "title": ready,
                                    },
                                )
                                self._last_title_source = (
                                    source or "server_list_conversations"
                                )
                                return ready
                        except Exception as exc:
                            fetch_error = str(exc)
                            _llm_log.debug("Server title query error: %s", exc)
                    remaining = deadline - time.monotonic()
                    if remaining <= 0:
                        break
                    title_ev = (
                        sess_state.title_ready_event if sess_state is not None else None
                    )
                    retry_delay_s = float(_m_ve_core_config._ROBIN_TITLE_RETRY_DELAY_S)
                    if title_ev is not None:
                        try:
                            await asyncio.wait_for(
                                title_ev.wait(), timeout=min(retry_delay_s, remaining)
                            )
                        except (TimeoutError, asyncio.TimeoutError):
                            pass
                        except Exception:
                            await asyncio.sleep(min(retry_delay_s, remaining))
                    else:
                        await asyncio.sleep(min(retry_delay_s, remaining))
        if fetch_error:
            _gemini_debug_log_event(
                title_boot_key, "title_fetch_error", {"error": fetch_error}
            )

        # Deadline reached: prefer any server title over the raw prompt.
        fallback = (
            _dsh_normalize_title_text(sess_state.title)
            if sess_state is not None
            else ""
        )
        if fallback:
            self._last_title_source = "fallback_session_title"
            return fallback
        self._last_title_source = "fallback_query"
        return query_norm if query_norm else "新会话"

    def _resolve_usage_auth_tokens(self, account_key: str) -> tuple[str, str]:
        """Resolve cached OAuth `(access_token, server_token)` for `account_key` without network I/O."""
        norm_key = _m_ve_gemini_robin_state._robin_usage_account_key(account_key)
        cand_cred: GeminiOAuthCredential | None = None
        for cred in self.credentials:
            if getattr(cred, "is_api_key", False):
                continue
            c_key = _m_ve_gemini_robin_state._robin_usage_account_key(
                getattr(cred, "credential_id", "")
            )
            if c_key == norm_key:
                cand_cred = cred
                break
        if cand_cred is None and norm_key == "default":
            for cred in self.credentials:
                if getattr(cred, "is_api_key", False):
                    continue
                if self.backend == GEMINI_BACKEND_ROBIN or (
                    self.backend == GEMINI_BACKEND_AUTO
                    and cred.auth_method == "gemini_app"
                ):
                    cand_cred = cred
                    break
        if cand_cred is None:
            return "", ""
        is_robin_target = self.backend == GEMINI_BACKEND_ROBIN or (
            self.backend == GEMINI_BACKEND_AUTO
            and cand_cred.auth_method == "gemini_app"
        )
        if not is_robin_target:
            return "", ""
        access_tok = str(getattr(cand_cred, "access_token", "") or "").strip()
        server_tok = str(
            getattr(cand_cred, "server_token", "")
            or getattr(cand_cred, "_ve_robin_server_token", "")
            or ""
        ).strip()
        with _GEMINI_RUNTIME_TOKEN_LOCK:
            cached = _GEMINI_RUNTIME_TOKEN_CACHE.get(cand_cred.credential_id)
        if cached is not None:
            c_access = str(cached[0] or "").strip()
            if c_access:
                access_tok = c_access
        return access_tok, server_tok

    async def _fetch_usage_info(
        self, account_key: str, *, server_token: str = ""
    ) -> _m_ve_gemini_common_models._RobinUsageSnapshot | None:
        """Send unary `RobinService/GetUsageInfo` gRPC request and parse usage snapshot."""
        access_token, resolved_server_token = self._resolve_usage_auth_tokens(
            account_key
        )
        if not access_token:
            return None
        effective_server_token = str(
            server_token or resolved_server_token or ""
        ).strip()
        headers = _robin_apply_standard_grpc_headers(
            {
                "Authorization": f"Bearer {access_token}",
                "Content-Type": "application/grpc",
                "TE": "trailers",
                "grpc-accept-encoding": "identity,deflate,gzip",
                "User-Agent": _m_ve_gemini_common_models.GEMINI_ROBIN_GRPC_USER_AGENT,
                "x-ios-bundle-identifier": "com.google.GeminiMacOS",
                "Accept-Language": "en",
            },
            compressed=True,
        )
        if effective_server_token:
            headers["X-Server-Token"] = effective_server_token
        payload = _robin_pack_grpc_frames([b""], compress=True)
        timeout_s = _m_ve_core_config._ROBIN_USAGE_QUERY_TIMEOUT_S
        url = _m_ve_gemini_common_models.GEMINI_ROBIN_GET_USAGE_INFO_URL
        resp = await asyncio.wait_for(
            _robin_post_http2_grpc(
                url,
                headers,
                payload,
                end_stream=True,
                timeout_s=timeout_s,
            ),
            timeout=timeout_s + 0.5,
        )
        raw = b""
        http_status = 0
        grpc_status = ""
        try:
            raw = await asyncio.wait_for(resp.read(), timeout=timeout_s)
            http_status = int(getattr(resp, "status", 0) or 0)
            for container_attr in ("headers", "trailers"):
                container = getattr(resp, container_attr, None)
                if isinstance(container, Mapping):
                    for raw_k, raw_v in container.items():
                        if str(
                            raw_k or ""
                        ).strip().lower() == "grpc-status" and raw_v not in (None, ""):
                            grpc_status = str(raw_v).strip()
        finally:
            if hasattr(resp, "release"):
                try:
                    resp.release()
                except Exception:
                    pass
        if http_status != 200 or grpc_status not in ("", "0"):
            return None
        return _robin_parse_usage_info_response(
            raw,
            fetched_mono=time.monotonic(),
            fetched_epoch=time.time(),
        )

    def _maybe_trigger_usage_query(
        self, account_key: str, *, force: bool = False
    ) -> asyncio.Task[None] | None:
        """Schedule background `GetUsageInfo` query only when a valid OAuth token is available."""
        # In production `_open_stream` lives on the class, never on `self.__dict__`.
        # When an offline harness replaces `_open_stream` on an instance without also
        # overriding `_fetch_usage_info`, skip the background HTTP/2 usage probe so it
        # does not issue live network requests or leave pending tasks behind.
        if "_open_stream" in self.__dict__ and "_fetch_usage_info" not in self.__dict__:
            return None
        access_tok, _ = self._resolve_usage_auth_tokens(account_key)
        if not access_tok:
            return None

        async def _do_fetch() -> _m_ve_gemini_common_models._RobinUsageSnapshot | None:
            return await self._fetch_usage_info(account_key)

        return _m_ve_gemini_robin_state._ROBIN_USAGE_GUARD.maybe_trigger_query(
            account_key, _do_fetch, force=force
        )

    def _log_usage_safe_zone_blocked(
        self,
        *,
        session_id: str,
        site: str,
        account_key: str,
        code: str,
        reason: str,
    ) -> None:
        try:
            payload = (
                _m_ve_gemini_robin_state._ROBIN_USAGE_GUARD.build_debug_usage_payload(
                    account_key
                )
            )
            payload["site"] = site
            payload["code"] = code
            payload["reason"] = reason
            _gemini_debug_log_event(
                session_id,
                "robin_usage_safe_zone_blocked",
                payload,
            )
        except Exception:
            pass

    def _reconcile_post_open_usage_guard(
        self,
        run: _RobinRunState,
        *,
        initial_account_key: str,
        final_account_key: str,
        opened_mono: float,
        is_controlled_turn: bool,
    ) -> None:
        """Re-verify usage cutoff and credential fallback bidirectionally after `_open_stream`."""
        if not is_controlled_turn:
            return
        guard = _m_ve_gemini_robin_state._ROBIN_USAGE_GUARD
        run.usage_account_key = final_account_key
        if run.usage_abort_event is None:
            run.usage_abort_event = asyncio.Event()
        should_abort, abort_reason = guard.should_abort_run(
            final_account_key, opened_mono
        )
        if should_abort:
            run.usage_abort_reason = abort_reason
            run.usage_abort_event.set()
            return
        if final_account_key != initial_account_key:
            allowed_b, block_reason_b, needs_refresh_b = guard.check_new_turn_allowed(
                final_account_key, now_epoch=time.time()
            )
            if not allowed_b:
                if needs_refresh_b:
                    self._maybe_trigger_usage_query(final_account_key, force=True)
                run.usage_abort_reason = (
                    block_reason_b
                    or "Robin usage quota reached safe zone; aborting fallback turn."
                )
                run.usage_abort_event.set()
                return
            run.usage_abort_event.clear()
            run.usage_abort_reason = ""
            guard.record_turn_opened(final_account_key)
            self._maybe_trigger_usage_query(final_account_key, force=needs_refresh_b)

    @staticmethod
    def _compute_stream_poll_timeouts() -> tuple[float, float, float]:
        idle_reminder_interval = max(
            _m_ve_core_config._ROBIN_FIRST_EVENT_TIMEOUT_MIN_S,
            float(
                _m_ve_core_config.GEMINI_STREAM_IDLE_REMINDER_SECONDS
                or _m_ve_core_config._ROBIN_STREAM_IDLE_REMINDER_FALLBACK_S
            ),
        )
        pre_identity_timeout = max(
            _m_ve_core_config._ROBIN_FIRST_EVENT_TIMEOUT_MIN_S,
            float(
                _m_ve_core_config.GEMINI_FIRST_EVENT_TIMEOUT_SECONDS
                or _m_ve_core_config._ROBIN_FIRST_EVENT_TIMEOUT_FALLBACK_S
            ),
        )
        poll_wait_timeout = min(
            _m_ve_core_config._ROBIN_FIRST_EVENT_POLL_INTERVAL_S,
            idle_reminder_interval,
            pre_identity_timeout,
        )
        return idle_reminder_interval, pre_identity_timeout, poll_wait_timeout

    async def _prepare_turn_context_and_actor(
        self,
        spec: GeminiModelSpec,
        base_payload: dict[str, object],
        messages: list[object],
        *,
        request: _DisconnectCheckable | None = None,
    ) -> tuple[
        _RobinTurnPrepContext | None,
        tuple[AsyncGenerator[bytes, None] | None, Response | None] | None,
    ]:
        session_id = str(base_payload.get("_ve_session_id") or "default")
        session_key = str(base_payload.get("_ve_session_key") or session_id)
        boot_key = str(base_payload.get("_ve_boot_key") or session_key)
        full_key = str(base_payload.get("_ve_full_key") or "")
        raw_robin_tools = base_payload.get("_ve_robin_tools")
        robin_tools: list[object] = (
            list(raw_robin_tools) if isinstance(raw_robin_tools, list) else []
        )
        has_robin_tools = bool(robin_tools)
        prompt_context = str(base_payload.get("_ve_robin_prompt_context") or "")
        dsh_sandbox_mode = str(
            base_payload.get("_ve_dsh_sandbox_mode") or "workspace-write"
        )
        dsh_approval_policy = str(base_payload.get("_ve_dsh_approval_policy") or "ask")
        active_principal = (
            self.credentials[0].credential_id if self.credentials else "default"
        )

        cached_tv = base_payload.get("_ve_transcript_view")
        transcript = (
            cached_tv
            if isinstance(cached_tv, GeminiTranscriptView)
            and cached_tv.msg_count == len(messages)
            else _gemini_parse_transcript(messages, tools=robin_tools)
        )
        base_payload = dict(base_payload)
        prior_plan = base_payload.get("_ve_turn_plan")
        prior_lookup_keys = (
            list(prior_plan.lookup_actor_keys)
            if isinstance(prior_plan, GeminiTurnPlan)
            else []
        )
        caller_sig = _m_ve_gemini_robin_state._build_robin_caller_lineage_sig(messages)
        plan = _gemini_refresh_robin_turn_plan(
            base_payload,
            transcript,
            session_id=session_id,
            session_key=session_key,
            boot_key=boot_key,
            full_key=full_key,
            messages=messages,
            caller_sig=caller_sig,
        )
        if prior_lookup_keys:
            with _m_ve_gemini_robin_state._ROBIN_PARKED_STREAMS_LOCK:
                dead_prior_actors = (
                    _m_ve_gemini_robin_state._ROBIN_PARKED_STREAMS.purge_dead(
                        _robin_is_dead_parked_actor, keys=prior_lookup_keys
                    )
                )
            for dead_cand in dead_prior_actors:
                _robin_release_parked_stream_sync(dead_cand)
        req_kind = plan.request_kind
        if req_kind == TurnRequestKind.CONCURRENT_MID_TURN_STEER:
            st_actor = plan.matched_actor
            st_run = st_actor.run if st_actor is not None else plan.superseded_run
            if st_run is not None:
                session_id = (
                    (st_actor.session_id if st_actor is not None else "")
                    or st_run.client_session_id
                    or session_id
                )
                session_key = (
                    (st_actor.session_key if st_actor is not None else "")
                    or st_run.session_key
                    or session_key
                )
                boot_key = (
                    (st_actor.boot_key if st_actor is not None else "")
                    or st_run.boot_key
                    or boot_key
                )
                full_key = (
                    (st_actor.full_key if st_actor is not None else "")
                    or st_run.full_key
                    or full_key
                )
                base_payload["_ve_session_id"] = session_id
                base_payload["_ve_session_key"] = session_key
                base_payload["_ve_boot_key"] = boot_key
                base_payload["_ve_full_key"] = full_key
                if not transcript.has_explicit_policy:
                    if st_run.dsh_sandbox_mode:
                        dsh_sandbox_mode = st_run.dsh_sandbox_mode
                        base_payload["_ve_dsh_sandbox_mode"] = dsh_sandbox_mode
                    if st_run.dsh_approval_policy:
                        dsh_approval_policy = st_run.dsh_approval_policy
                        base_payload["_ve_dsh_approval_policy"] = dsh_approval_policy
                st_conv = str(
                    st_run.conversation_id
                    or (
                        st_actor.decoder.conversation_id if st_actor is not None else ""
                    )
                    or (st_actor.conversation_id if st_actor is not None else "")
                    or ""
                ).strip()
                st_req = str(
                    st_run.request_id
                    or (st_actor.decoder.request_id if st_actor is not None else "")
                    or (st_actor.request_id if st_actor is not None else "")
                    or ""
                ).strip()
                if st_conv:
                    base_payload["_ve_robin_conv_id"] = st_conv
                if st_req:
                    base_payload["_ve_robin_steer_active_req_id"] = st_req
                base_payload.pop("_ve_robin_parent_req_id", None)
                base_payload.pop("_ve_robin_parent_resp_id", None)
                base_payload["_ve_conv_base_msg_idx"] = st_run.conv_base_msg_idx
                base_payload["_ve_synced_turn_count"] = st_run.synced_turn_count
                base_payload["_ve_base_context_tokens"] = st_run.base_context_tokens
                if st_run.connected_folders:
                    raw_cf = base_payload.get("_ve_robin_connected_folders")
                    merged_cf: list[str] = (
                        [str(cf) for cf in raw_cf if isinstance(cf, str) and cf]
                        if isinstance(raw_cf, list)
                        else []
                    )
                    for cf in st_run.connected_folders:
                        if cf and cf not in merged_cf:
                            merged_cf.append(cf)
                    base_payload["_ve_robin_connected_folders"] = merged_cf
                steer_query_text, steer_attachments = (
                    _robin_extract_concurrent_steer_delta(messages, transcript, st_run)
                )
                base_payload["_ve_query_text"] = steer_query_text
                plan.query_text = steer_query_text
                base_payload.pop("_ve_robin_uploaded_attachments", None)
                if steer_attachments:
                    base_payload["_ve_robin_attachments"] = list(steer_attachments)
                else:
                    base_payload.pop("_ve_robin_attachments", None)
                plan.has_remote_parent = bool(st_conv and st_req)
        else:
            popped_steer = base_payload.pop("_ve_robin_steer_active_req_id", None)
            if popped_steer and req_kind == TurnRequestKind.NEW_CONVERSATION_TURN:
                restored_st, _, _ = _robin_lookup_continuation(
                    session_id,
                    messages,
                    credential_id=active_principal,
                    transcript=transcript,
                )
                has_restored_parent = bool(
                    restored_st is not None
                    and restored_st.conversation_id
                    and restored_st.parent_request_id
                    and restored_st.parent_response_id
                )
                if restored_st is not None and restored_st.conversation_id:
                    base_payload["_ve_robin_conv_id"] = restored_st.conversation_id
                    if restored_st.parent_request_id:
                        base_payload["_ve_robin_parent_req_id"] = (
                            restored_st.parent_request_id
                        )
                    else:
                        base_payload.pop("_ve_robin_parent_req_id", None)
                    if restored_st.parent_response_id:
                        base_payload["_ve_robin_parent_resp_id"] = (
                            restored_st.parent_response_id
                        )
                    else:
                        base_payload.pop("_ve_robin_parent_resp_id", None)
                    base_payload["_ve_conv_base_msg_idx"] = (
                        restored_st.conv_base_msg_idx
                    )
                    base_payload["_ve_synced_turn_count"] = (
                        restored_st.synced_turn_count
                    )
                    base_payload["_ve_base_context_tokens"] = restored_st.context_tokens
                else:
                    base_payload.pop("_ve_robin_conv_id", None)
                    base_payload.pop("_ve_robin_parent_req_id", None)
                    base_payload.pop("_ve_robin_parent_resp_id", None)
                    base_payload["_ve_conv_base_msg_idx"] = (
                        transcript.trailing_user_start_idx
                    )
                    base_payload["_ve_synced_turn_count"] = 0
                    base_payload["_ve_base_context_tokens"] = 0
                plan.has_remote_parent = has_restored_parent
                raw_restored_query = _robin_extract_aligned_user_query(
                    messages,
                    has_remote_parent=has_restored_parent,
                    synced_turn_count=(
                        restored_st.synced_turn_count
                        if restored_st is not None and restored_st.conversation_id
                        else 0
                    ),
                    empty_on_post_turn_notice=True,
                    transcript=transcript,
                )
                raw_conv_base_idx = base_payload.get("_ve_conv_base_msg_idx")
                conv_base_idx = (
                    raw_conv_base_idx if isinstance(raw_conv_base_idx, int) else 0
                )
                restored_attachments = (
                    []
                    if transcript.is_auxiliary_req
                    else _robin_extract_turn_attachments(
                        messages,
                        has_remote_parent=has_restored_parent,
                        trailing_user_start_idx=transcript.trailing_user_start_idx,
                        conv_base_msg_idx=conv_base_idx,
                    )
                )
                base_payload.pop("_ve_robin_uploaded_attachments", None)
                if restored_attachments:
                    base_payload["_ve_robin_attachments"] = restored_attachments
                    stripped_restored_q = _robin_strip_resolvable_dsh_file_handles(
                        raw_restored_query
                    )
                    recomputed_q = (
                        stripped_restored_q or restored_attachments[0].file_name
                    )
                else:
                    base_payload.pop("_ve_robin_attachments", None)
                    recomputed_q = raw_restored_query
                base_payload["_ve_query_text"] = recomputed_q
                plan.query_text = recomputed_q
        is_uncompact_req = req_kind == TurnRequestKind.AUX_UNCOMPACT
        is_title_req = req_kind == TurnRequestKind.AUX_TITLE
        is_compaction_req = req_kind == TurnRequestKind.AUX_COMPACTION
        is_auxiliary_req = transcript.is_auxiliary_req
        if is_compaction_req:
            had_conv = bool(base_payload.pop("_ve_robin_conv_id", None))
            base_payload.pop("_ve_robin_tools", None)
            base_payload.pop("_ve_robin_parent_req_id", None)
            base_payload.pop("_ve_robin_parent_resp_id", None)
            base_payload.pop("_ve_robin_attachments", None)
            base_payload.pop("_ve_robin_uploaded_attachments", None)
            comp_sys_parts_cs: list[str] = []
            for m_sys_cs in messages:
                if (
                    isinstance(m_sys_cs, dict)
                    and str(m_sys_cs.get("role") or "").strip().lower() == "system"
                ):
                    s_txt_cs = _dsh_extract_message_plain_text(m_sys_cs).strip()
                    if s_txt_cs and _dsh_is_compaction_engine_prompt(s_txt_cs):
                        comp_sys_parts_cs.append(s_txt_cs)
            comp_prompt_ctx = "\n\n".join(comp_sys_parts_cs)
            base_payload["_ve_robin_prompt_context"] = comp_prompt_ctx
            if comp_prompt_ctx:
                base_payload["systemInstruction"] = {
                    "parts": [{"text": comp_prompt_ctx}],
                }
            else:
                base_payload.pop("systemInstruction", None)
            if had_conv or not base_payload.get("_ve_query_text"):
                base_payload["_ve_query_text"] = _robin_extract_aligned_user_query(
                    messages,
                    has_remote_parent=False,
                    synced_turn_count=0,
                    transcript=transcript,
                )
            robin_tools = []
            has_robin_tools = False
        last_role = (
            str(messages[-1].get("role") or "")
            if messages and isinstance(messages[-1], dict)
            else ""
        )
        tail_roles = [
            str(m.get("role") or "") for m in messages[-4:] if isinstance(m, dict)
        ]
        robin_req_attachments = base_payload.get("_ve_robin_attachments") or []
        _gemini_debug_log_event(
            session_id,
            "dsh_request",
            {
                "model": spec.public_id,
                "session_id": session_id,
                "session_key": session_key,
                "boot_key": boot_key,
                "full_key": full_key,
                "client_kind": transcript.client_kind,
                "request_kind": req_kind,
                "transcript_summary": transcript.summary_dict(),
                "is_title_request": is_title_req,
                "is_compaction_request": is_compaction_req,
                "is_uncompact_request": is_uncompact_req,
                "last_role": last_role,
                "tail_roles": tail_roles,
                "dsh_sandbox_mode": dsh_sandbox_mode,
                "dsh_approval_policy": dsh_approval_policy,
                "query_text": base_payload.get("_ve_query_text", ""),
                "attachments_count": len(robin_req_attachments)
                if isinstance(robin_req_attachments, list)
                else 0,
                "prompt_context_len": len(prompt_context),
                "has_tools": has_robin_tools,
                "messages_count": len(messages),
            },
        )
        if req_kind == TurnRequestKind.AUX_UNCOMPACT:
            _robin_unmark_session_compacted(messages, credential_id=active_principal)
            _gemini_debug_log_event(
                session_id,
                "session_uncompacted",
                {"session_key": session_key, "boot_key": boot_key},
            )
            return None, (
                self._build_simple_sse_stream(
                    spec.public_id,
                    {"role": "assistant", "content": ""},
                ),
                None,
            )

        if req_kind == TurnRequestKind.AUX_TITLE:
            server_title = await self._resolve_server_session_title(
                messages, principal_id=active_principal
            )
            title_src = str(
                getattr(self, "_last_title_source", "") or "server_list_conversations"
            )
            _gemini_debug_log_event(
                session_id,
                "title_resolved",
                {"title": server_title, "source": title_src},
            )
            return None, (
                self._build_simple_sse_stream(
                    spec.public_id,
                    {"role": "assistant", "content": server_title},
                ),
                None,
            )

        # Dispatch directly from `plan.request_kind` and `plan.matched_actor`
        actor: _RobinRunActor | None = plan.matched_actor
        superseded_actor: RobinRunActorProtocol | None = None
        superseded_run: RobinRunStateProtocol | None = None
        if req_kind == TurnRequestKind.CONCURRENT_MID_TURN_STEER:
            superseded_actor = actor
            superseded_run = actor.run if actor is not None else plan.superseded_run
            actor = None

        prep = _RobinTurnPrepContext(
            spec=spec,
            base_payload=base_payload,
            messages=messages,
            request=request,
            session_id=session_id,
            session_key=session_key,
            boot_key=boot_key,
            full_key=full_key,
            robin_tools=robin_tools,
            has_robin_tools=has_robin_tools,
            prompt_context=prompt_context,
            dsh_sandbox_mode=dsh_sandbox_mode,
            dsh_approval_policy=dsh_approval_policy,
            active_principal=active_principal,
            transcript=transcript,
            plan=plan,
            req_kind=req_kind,
            is_uncompact_req=is_uncompact_req,
            is_title_req=is_title_req,
            is_compaction_req=is_compaction_req,
            is_auxiliary_req=is_auxiliary_req,
            actor=actor,
            superseded_actor=superseded_actor,
            superseded_run=superseded_run,
            flush_cached_actor_only=(
                req_kind == TurnRequestKind.CRASH_RECOVERY_FLUSH_AND_CHAIN
            ),
            tail_human_user_texts=list(transcript.tail_human_user_texts),
            tail_human_attachments=list(transcript.tail_human_attachments),
            tail_notice_user_count=transcript.tail_notice_user_count,
            last_asst_hop_key=transcript.last_asst_hop_key,
            last_asst_tc_ids=set(transcript.last_asst_tc_ids),
            tail_tool_ids=set(transcript.tail_tool_ids),
            tail_tool_outputs=list(transcript.tail_tool_outputs),
            tail_spliced_user_texts=list(transcript.tail_spliced_user_texts),
            usage_acct_key=_m_ve_gemini_robin_state._robin_usage_account_key(
                active_principal
            ),
            caller_sig=caller_sig,
        )
        if superseded_run is not None:
            if not superseded_run.steer_transition.try_acquire():
                # Conflict-only rejection: never destroy the parked actor owned by the
                # in-flight steer; detach local reference so outer finally does not release it.
                prep.superseded_actor = None
                return None, (
                    None,
                    JSONResponse(
                        {
                            "error": {
                                "message": "Concurrent steer already in progress for this run",
                                "type": "gemini_steer_conflict",
                            }
                        },
                        status_code=409,
                    ),
                )
            prep.steer_lease = _SteerLease(
                superseded_run,
                already_acquired=True,
                run_deferred_even_if_committed=lambda: prep.superseded_actor is None,
            )
        return prep, None

    async def _open_or_attach_robin_stream(
        self,
        prep: _RobinTurnPrepContext,
    ) -> tuple[
        _GeminiOpenedStream | None,
        tuple[AsyncGenerator[bytes, None] | None, Response | None] | None,
    ]:
        actor = prep.actor
        if actor is not None:
            chained_ask_queued = False
            if prep.tail_tool_outputs and (
                prep.flush_cached_actor_only
                or prep.req_kind
                in (
                    TurnRequestKind.IN_FLIGHT_TOOL_CONTINUATION,
                    TurnRequestKind.CRASH_RECOVERY_DEFERRED_CHAIN,
                )
            ):
                active_dec_pending_ids = {
                    str(tc.get("id") or "").strip()
                    for tc in (actor.decoder.pending_tool_calls or [])
                    if isinstance(tc, dict) and str(tc.get("id") or "").strip()
                }
                chained_ask_text, chained_ask_tc_ids = (
                    _robin_extract_chained_ask_user_question_followup(
                        prep.tail_tool_outputs,
                        last_asst_msg_for_hop=prep.transcript.last_asst_msg_for_hop,
                        tool_ledger=getattr(actor.run, "tool_ledger", None),
                        active_decoder_pending_ids=active_dec_pending_ids,
                        already_chained_ids=actor.run.chained_ask_tool_call_ids,
                        retired_only=not prep.flush_cached_actor_only,
                    )
                )
                if chained_ask_text:
                    if (
                        not actor.run.pending_chained_followup_texts
                        or actor.run.pending_chained_followup_texts[-1]
                        != chained_ask_text
                    ):
                        actor.run.pending_chained_followup_texts.append(
                            chained_ask_text
                        )
                    if chained_ask_tc_ids:
                        actor.run.chained_ask_tool_call_ids.update(chained_ask_tc_ids)
                    chained_ask_queued = True
            queued_user_followup = False
            if (
                prep.req_kind
                in (
                    TurnRequestKind.CRASH_RECOVERY_DEFERRED_CHAIN,
                    TurnRequestKind.CRASH_RECOVERY_FLUSH_AND_CHAIN,
                )
                or not prep.transcript.is_tool_continuation
            ) and (prep.tail_human_user_texts or prep.tail_human_attachments):
                queued_user_followup = True
                for t_u in prep.tail_human_user_texts:
                    if t_u and (
                        not actor.run.pending_chained_followup_texts
                        or actor.run.pending_chained_followup_texts[-1] != t_u
                    ):
                        actor.run.pending_chained_followup_texts.append(t_u)
                for att_u in prep.tail_human_attachments:
                    if att_u not in actor.run.pending_chained_followup_attachments:
                        actor.run.pending_chained_followup_attachments.append(att_u)
                if not actor.run.pending_chained_pre_user_messages:
                    pre_u_idx = prep.transcript.trailing_user_start_idx
                    if 0 < pre_u_idx <= len(prep.messages):
                        actor.run.pending_chained_pre_user_messages = list(
                            prep.messages[:pre_u_idx]
                        )
                    else:
                        actor.run.pending_chained_pre_user_messages = list(
                            actor.run.initial_messages or prep.messages
                        )
                if prep.prompt_context and (
                    "<crash_recovery_context>" in prep.prompt_context
                    or not actor.run.pending_chained_prompt_context
                ):
                    actor.run.pending_chained_prompt_context = prep.prompt_context
                if prep.last_asst_hop_key:
                    _robin_record_tool_hop_user_count(
                        prep.last_asst_hop_key, prep.tail_notice_user_count
                    )
            elif chained_ask_queued:
                if not actor.run.pending_chained_pre_user_messages:
                    actor.run.pending_chained_pre_user_messages = list(
                        actor.run.initial_messages or prep.messages
                    )
                if prep.last_asst_hop_key:
                    _robin_record_tool_hop_user_count(
                        prep.last_asst_hop_key, prep.tail_notice_user_count
                    )
            if (
                queued_user_followup or chained_ask_queued
            ) and not prep.flush_cached_actor_only:
                _gemini_debug_log_event(
                    prep.session_id,
                    "deferred_chained_followup_queued",
                    {
                        "run_id": actor.run.run_id,
                        "conversation_id": actor.conversation_id,
                        "followup_count": len(actor.run.pending_chained_followup_texts),
                        "attachment_count": len(
                            actor.run.pending_chained_followup_attachments
                        ),
                        "pending_tool_calls": len(
                            actor.pending_tool_calls
                            or actor.decoder.pending_tool_calls
                            or []
                        ),
                    },
                )
            if prep.flush_cached_actor_only:
                actor.pending_tool_calls.clear()
                actor.decoder.pending_tool_calls.clear()
                if actor.run.execution_state == "WAITING_TOOLS":
                    actor.run.execution_state = "RUNNING"
                    actor.run.attachment_state = "STREAMING"
                if actor.tools_resumed_event is not None:
                    actor.tools_resumed_event.set()
                if prep.last_asst_hop_key:
                    _robin_record_tool_hop_user_count(
                        prep.last_asst_hop_key, prep.tail_notice_user_count
                    )
            else:
                pending_list = list(
                    actor.pending_tool_calls or actor.decoder.pending_tool_calls or []
                )
                pending_ids = {
                    str(tc.get("id") or "").strip()
                    for tc in pending_list
                    if isinstance(tc, dict) and str(tc.get("id") or "").strip()
                }
                if (
                    pending_ids
                    and not prep.tail_tool_outputs
                    and prep.tail_spliced_user_texts
                ):
                    matched_id = next(
                        (
                            str(tc.get("id") or "").strip()
                            for tc in pending_list
                            if isinstance(tc, dict)
                            and str(tc.get("id") or "").strip() in prep.last_asst_tc_ids
                        ),
                        next(iter(pending_ids)),
                    )
                    matched_name = next(
                        (
                            str(tc.get("name") or "")
                            for tc in pending_list
                            if isinstance(tc, dict)
                            and str(tc.get("id") or "").strip() == matched_id
                        ),
                        "",
                    )
                    prep.messages = [
                        *prep.messages,
                        {
                            "role": "tool",
                            "tool_call_id": matched_id,
                            "name": matched_name or "tool_result",
                            "content": "\n\n".join(prep.tail_spliced_user_texts),
                        },
                    ]

            if (
                not prep.flush_cached_actor_only
                and actor.run.usage_abort_event is not None
                and actor.run.usage_abort_event.is_set()
            ):
                abort_msg = (
                    str(getattr(actor.run, "usage_abort_reason", "") or "").strip()
                    or "Robin usage quota exhausted (100%); aborting parked turn."
                )
                abort_code = (
                    "robin_usage_limit_safe_zone"
                    if (
                        "safe zone" in abort_msg.lower()
                        and "100%" not in abort_msg
                        and "exhausted" not in abort_msg.lower()
                    )
                    else "robin_usage_limit_exhausted"
                )
                self._log_usage_safe_zone_blocked(
                    session_id=prep.session_id,
                    site="parked_actor_continuation",
                    account_key=str(
                        getattr(actor.run, "usage_account_key", "")
                        or getattr(actor.run, "principal_id", "")
                        or prep.usage_acct_key
                        or ""
                    ),
                    code=abort_code,
                    reason=abort_msg,
                )
                _robin_release_parked_stream_sync(actor, abort_remote=True)
                return None, (
                    None,
                    JSONResponse(
                        {
                            "error": {
                                "message": abort_msg,
                                "type": "gemini_upstream_error",
                                "code": abort_code,
                            }
                        },
                        status_code=429,
                    ),
                )
            if (
                prep.has_robin_tools
                and actor.run.dsh_tools
                and not prep.is_auxiliary_req
                and not prep.flush_cached_actor_only
                and not actor._is_ert_closing()
            ):
                _relay_bind_active_run(actor.run, actor)
            if not _dsh_messages_has_explicit_policy(prep.messages):
                if actor.run.dsh_sandbox_mode:
                    prep.dsh_sandbox_mode = actor.run.dsh_sandbox_mode
                if actor.run.dsh_approval_policy:
                    prep.dsh_approval_policy = actor.run.dsh_approval_policy
            cur_comp_sig = _dsh_latest_compaction_signature(prep.messages)
            if cur_comp_sig and cur_comp_sig != actor.run.initial_compaction_sig:
                actor.run.mid_turn_compacted = True
            prep.mid_turn_compacted = actor.run.mid_turn_compacted
            if prep.mid_turn_compacted:
                _robin_mark_session_compacted(
                    actor.run.initial_messages or prep.messages,
                    credential_id=actor.credential_id,
                )
            if prep.flush_cached_actor_only:
                submit_status = "ok"
            elif actor._is_ert_closing():
                try:
                    await actor.aclose_ert_resources()
                except asyncio.CancelledError:
                    _robin_release_parked_stream_sync(actor)
                    raise
                except Exception as exc:
                    _llm_log.warning(
                        "Robin aclose_ert_resources raised on closing continuation: %s",
                        exc,
                    )
                submit_status = "send_failed"
            else:
                try:
                    submit_status = await actor.submit_tool_results(
                        prep.messages,
                        dsh_sandbox_mode=prep.dsh_sandbox_mode,
                        dsh_approval_policy=prep.dsh_approval_policy,
                    )
                except Exception as exc:
                    _llm_log.warning("Robin submit_tool_results raised: %s", exc)
                    submit_status = "send_failed"
                except asyncio.CancelledError:
                    _trig, req_disc = await self._attribute_stream_cancellation(
                        stage="submit_tool_results",
                        request=prep.request,
                        session_id=prep.session_id,
                        actor=actor,
                    )
                    should_abort_remote = bool(req_disc is True)
                    _robin_release_parked_stream_sync(
                        actor, abort_remote=should_abort_remote
                    )
                    if not should_abort_remote:
                        self._finalize_local_failed_run(actor)
                    raise
                except BaseException:
                    _robin_release_parked_stream_sync(actor, abort_remote=False)
                    self._finalize_local_failed_run(actor)
                    raise
            if submit_status == "unmatched":
                # Nothing deliverable on the ERT stream. Keep the run parked and fail
                # this hop: silently opening a new ProcessQuery here would fork a
                # brand-new server conversation mid-answer.
                if (
                    not actor.http_session.closed
                    and actor.run.execution_state != "TERMINAL"
                    and not actor._is_ert_closing()
                ):
                    _robin_park_stream(
                        actor.session_id or prep.session_id,
                        actor,
                        is_auxiliary=prep.is_auxiliary_req,
                    )
                else:
                    _robin_release_parked_stream_sync(actor)
                _llm_log.warning(
                    "Robin continuation carried no usable tool output (session=%s conversation=%s run=%s)",
                    prep.session_id,
                    actor.conversation_id,
                    actor.run.run_id,
                )
                return None, (
                    None,
                    JSONResponse(
                        {
                            "error": {
                                "message": "Continuation carried no deliverable tool output on the active ExecuteRemoteTools stream",
                                "type": "gemini_upstream_error",
                                "code": "tool_result_unmatched",
                            }
                        },
                        status_code=409,
                    ),
                )
            elif submit_status == "send_failed":
                if (
                    not actor.http_session.closed
                    and actor.run.execution_state != "TERMINAL"
                    and not actor._is_ert_closing()
                ):
                    _robin_park_stream(
                        actor.session_id or prep.session_id,
                        actor,
                        is_auxiliary=prep.is_auxiliary_req,
                    )
                else:
                    _robin_release_parked_stream_sync(actor)
                return None, (
                    None,
                    JSONResponse(
                        {
                            "error": {
                                "message": "Failed to deliver tool results on active ExecuteRemoteTools stream",
                                "type": "gemini_upstream_error",
                            }
                        },
                        status_code=502,
                    ),
                )
            if not prep.mid_turn_compacted and not prep.flush_cached_actor_only:
                actor.session_id = prep.session_id
                actor.session_key = prep.session_key
                actor.run.client_session_id = prep.session_id
                actor.run.session_key = prep.session_key
                if prep.boot_key:
                    actor.boot_key = prep.boot_key
                    actor.run.boot_key = prep.boot_key
                if prep.full_key:
                    actor.full_key = prep.full_key
                    actor.run.full_key = prep.full_key

            return (
                _GeminiOpenedStream(
                    session=actor.http_session,
                    response=actor.response,
                    backend=GEMINI_BACKEND_ROBIN,
                    prefetched_chunks=[],
                    iterator=actor.iterator,
                    credential_id=actor.credential_id,
                    access_token=actor.access_token,
                    server_token=actor.server_token,
                    device_id=actor.device_id,
                    ert_response=actor.ert_response,
                    ert_iterator=actor.ert_iterator,
                    mux_queue=actor.mux_queue,
                    pq_pump_task=actor.pq_pump_task,
                    ert_pump_task=actor.ert_pump_task,
                    presence_task=actor.presence_task,
                    robin_decoder=actor.decoder,
                    run=actor.run,
                ),
                None,
            )

        if prep.req_kind == TurnRequestKind.SHORT_CIRCUIT_FORK_CANCEL:
            _gemini_debug_log_event(
                prep.session_id,
                "fork_choice_cancelled",
                {"session_key": prep.session_key},
            )
            return None, (
                self._build_simple_sse_stream(
                    prep.spec.public_id,
                    {
                        "role": "assistant",
                        "content": _VE_FORK_CANCELLED_REPLY,
                    },
                ),
                None,
            )

        if prep.req_kind == TurnRequestKind.SHORT_CIRCUIT_POST_NOTICE:
            _gemini_debug_log_event(
                prep.session_id,
                "post_turn_job_notice_ignored",
                {"session_key": prep.session_key},
            )
            return None, (
                self._build_simple_sse_stream(
                    prep.spec.public_id,
                    {"role": "assistant", "content": ""},
                ),
                None,
            )

        if prep.req_kind == TurnRequestKind.SHORT_CIRCUIT_ABORTED_TOOL_STOP:
            await _robin_flush_deferred_aborts()
            _gemini_debug_log_event(
                prep.session_id,
                "aborted_tool_stop_short_circuit",
                {
                    "session_key": prep.session_key,
                    "tail_tool_ids": sorted(prep.tail_tool_ids),
                },
            )
            return None, (
                self._build_simple_sse_stream(
                    prep.spec.public_id,
                    {"role": "assistant", "content": ""},
                ),
                None,
            )

        if prep.req_kind == TurnRequestKind.SHORT_CIRCUIT_FORK_PROMPT:
            fork_call_id = f"{_VE_FORK_CALL_ID_PREFIX}{uuid.uuid4().hex[:12]}"
            cand_conv = str(prep.base_payload.get("_ve_fork_candidate_conv_id") or "")
            cand_list = prep.base_payload.get("_ve_fork_candidates")
            fork_options: list[dict[str, str]] = [
                {
                    "label": _VE_FORK_OPTION_NEW,
                    "description": "将前序历史作为背景开启全新的 Google 远端会话，不影响原会话历史",
                }
            ]
            if isinstance(cand_list, list) and len(cand_list) > 1:
                for idx_c, c_spec in enumerate(cand_list, 1):
                    if not isinstance(c_spec, dict):
                        continue
                    c_sk = str(c_spec.get("session_key") or "")
                    c_cid = str(c_spec.get("conversation_id") or "")
                    c_cnt = int(c_spec.get("synced_turn_count") or 0) // 2
                    c_tag = (
                        c_sk.split("::fork::", 1)[1] if "::fork::" in c_sk else "主分支"
                    )
                    fork_options.append(
                        {
                            "label": f"{_VE_FORK_OPTION_CONTINUE} ({c_tag} · {c_cid[:10]}) [target={c_sk}]",
                            "description": f"挂载到候选远端分支 #{idx_c} ({c_cid}，已同步 {c_cnt} 轮问答)",
                        }
                    )
            else:
                fork_options.append(
                    {
                        "label": _VE_FORK_OPTION_CONTINUE,
                        "description": "直接挂载到原远端会话继续对话，保留原远端会话的完整上下文",
                    }
                )
            fork_payload_dict: dict[str, object] = {
                "questions": [
                    {
                        "id": _VE_FORK_QUESTION_ID,
                        "header": "分支对话 (Fork)",
                        "question": (
                            f"检测到当前请求从压缩前的对话分叉（存在 {len(cand_list)} 个候选远端分支），请选择要继续的分支或新建远端会话："
                            if (isinstance(cand_list, list) and len(cand_list) > 1)
                            else (
                                f"检测到当前请求源自压缩前的对话 ({cand_conv})，请选择远端会话处理方式："
                                if cand_conv
                                else "检测到当前请求从压缩前的历史节点分叉，请选择远端会话处理方式："
                            )
                        ),
                        "options": fork_options,
                    }
                ]
            }
            if prep.base_payload.get("_ve_fork_prompt_use_neg_timeout"):
                fork_payload_dict["timeout"] = -1
            fork_args = json.dumps(fork_payload_dict, ensure_ascii=False)
            _gemini_debug_log_event(
                prep.session_id,
                "fork_choice_prompt",
                {
                    "fork_call_id": fork_call_id,
                    "candidate_conv_id": cand_conv,
                },
            )
            return None, (
                self._build_simple_sse_stream(
                    prep.spec.public_id,
                    {
                        "role": "assistant",
                        "tool_calls": [
                            {
                                "index": 0,
                                "id": fork_call_id,
                                "type": "function",
                                "function": {
                                    "name": "ask_user_question",
                                    "arguments": fork_args,
                                },
                            }
                        ],
                    },
                    finish_reason="tool_calls",
                ),
                None,
            )

        if prep.req_kind == TurnRequestKind.ORPHANED_TOOL_CONTINUATION:
            # The client is handing back tool results but no live parked run owns
            # them. Opening a ProcessQuery here is what turns one model answer into
            # a chain of brand-new conversations, so refuse the hop instead.
            _llm_log.warning(
                "Robin tool continuation has no live parked stream (session=%s tail_tool_ids=%s last_assistant_tool_ids=%s); refusing to open a new ProcessQuery",
                prep.session_id,
                sorted(prep.tail_tool_ids),
                sorted(prep.last_asst_tc_ids),
            )
            return None, (
                None,
                JSONResponse(
                    {
                        "error": {
                            "message": "Tool continuation arrived without an active ExecuteRemoteTools stream; a new ProcessQuery was not opened",
                            "type": "gemini_upstream_error",
                            "code": "continuation_stream_missing",
                        }
                    },
                    status_code=409,
                ),
            )
        await _robin_flush_deferred_aborts()
        prep.turn_opened_mono = time.monotonic()
        prep.is_controlled_new_turn = (
            prep.req_kind == TurnRequestKind.NEW_CONVERSATION_TURN
            and not prep.is_auxiliary_req
        )
        if prep.is_controlled_new_turn:
            (
                usage_allowed,
                usage_block_reason,
                usage_needs_refresh,
            ) = _m_ve_gemini_robin_state._ROBIN_USAGE_GUARD.check_new_turn_allowed(
                prep.usage_acct_key, now_epoch=time.time()
            )
            if not usage_allowed:
                if usage_needs_refresh:
                    self._maybe_trigger_usage_query(prep.usage_acct_key, force=True)
                block_msg = (
                    usage_block_reason
                    or "Robin usage quota reached safe zone; refusing new turn."
                )
                self._log_usage_safe_zone_blocked(
                    session_id=prep.session_id,
                    site="new_turn_entry",
                    account_key=prep.usage_acct_key,
                    code="robin_usage_limit_safe_zone",
                    reason=block_msg,
                )
                return None, (
                    None,
                    JSONResponse(
                        {
                            "error": {
                                "message": block_msg,
                                "type": "gemini_upstream_error",
                                "code": "robin_usage_limit_safe_zone",
                            }
                        },
                        status_code=429,
                    ),
                )
            _m_ve_gemini_robin_state._ROBIN_USAGE_GUARD.record_turn_opened(
                prep.usage_acct_key
            )
            self._maybe_trigger_usage_query(
                prep.usage_acct_key, force=usage_needs_refresh
            )
        init_prov_epoch = 0
        resolved_sess: _RobinSessionState | None = None
        if not prep.is_auxiliary_req:
            # Resolve or pre-register session state (`boot_key` / `full_key`) so concurrent
            # DSH title generation requests can immediately locate and await `conversation_ready_event`.
            resolved_sess = _robin_resolve_or_create_session(
                prep.session_id,
                prep.messages,
                credential_id=prep.active_principal,
                connected_folders=self._extract_connected_folders(prep.base_payload),
            )
            if resolved_sess.binding_state == "provisional":
                init_prov_epoch = resolved_sess.owner_epoch

        pre_run: _RobinRunState | None = None
        opened_local: _GeminiOpenedStream | None = None
        steer_lease = prep.steer_lease or _SteerLease(None)
        try:
            async with steer_lease:
                if (
                    _relay_enabled()
                    and prep.has_robin_tools
                    and not prep.is_auxiliary_req
                ):
                    # Only a new main user turn that carries tools depends on the relay: the
                    # model reaches DSH tools through the public MCP endpoint, so a missing
                    # tunnel would burn a turn that can never call a tool.
                    ready = await asyncio.to_thread(
                        _relay_wait_ready,
                        _m_ve_core_config.VE_RELAY_READY_TIMEOUT_SECONDS,
                    )
                    if not ready:
                        prep.release_unowned_superseded_actor(preserve_if_live=True)
                        _llm_log.warning(
                            "VEH relay is not ready; refusing to start ProcessQuery "
                            "(session=%s)",
                            prep.session_id,
                        )
                        return None, (
                            None,
                            JSONResponse(
                                {
                                    "error": {
                                        "message": "relay unavailable",
                                        "type": "gemini_upstream_error",
                                        "code": "relay_unavailable",
                                    }
                                },
                                status_code=503,
                            ),
                        )
                    cur_conv_id = str(
                        prep.base_payload.get("_ve_robin_conv_id") or ""
                    ).strip()
                    is_new_remote_conversation = not bool(cur_conv_id)
                    cur_tools_hash = _robin_tools_signature(
                        prep.robin_tools, prompt_context=prep.prompt_context
                    )
                    prev_tools_hash = (
                        resolved_sess.veh_mcp_tools_hash
                        if (
                            not is_new_remote_conversation
                            and resolved_sess is not None
                            and resolved_sess.conversation_id == cur_conv_id
                        )
                        else ""
                    )
                    if is_new_remote_conversation or (
                        cur_tools_hash and cur_tools_hash != prev_tools_hash
                    ):
                        prep.base_payload = dict(prep.base_payload)
                        prep.base_payload["_ve_relay_inject_veh_mention"] = True
                        prep.base_payload["_ve_relay_veh_tools_hash"] = cur_tools_hash
                elif not prep.has_robin_tools and not prep.is_auxiliary_req:
                    # When a follow-up request carries no `tools`, drop any lingering Relay
                    # bindings belonging to this session across all active runs so stale
                    # tool calls cannot leak into a tool-less turn.
                    cur_conv_id = str(
                        prep.base_payload.get("_ve_robin_conv_id") or ""
                    ).strip()
                    _relay_clear_session_runs(
                        session_key=prep.session_key,
                        boot_key=prep.boot_key,
                        full_key=prep.full_key,
                        conv_id=cur_conv_id,
                    )

                if prep.request is not None and hasattr(
                    prep.request, "is_disconnected"
                ):
                    try:
                        if await prep.request.is_disconnected():
                            prep.release_unowned_superseded_actor(preserve_if_live=True)
                            _gemini_debug_log_event(
                                prep.session_id,
                                "robin_client_disconnected",
                                {"stage": "pre_open_stream"},
                            )
                            return None, (self._empty_sse_stream(), None)
                    except Exception:
                        pass

                try:
                    if prep.has_robin_tools and not prep.is_auxiliary_req:
                        # Prepare `run.tool_ledger` and publish the MCP tool catalog before
                        # `ProcessQuery` opens so `tools/list` is ready immediately.
                        raw_conv_base = prep.base_payload.get("_ve_conv_base_msg_idx")
                        raw_synced_cnt = prep.base_payload.get("_ve_synced_turn_count")
                        raw_base_ctx = prep.base_payload.get("_ve_base_context_tokens")
                        pre_run = _RobinRunState(
                            run_id=f"run_{uuid.uuid4().hex[:12]}",
                            session_key=prep.session_key,
                            client_session_id=prep.session_id,
                            principal_id=prep.active_principal,
                            boot_key=prep.boot_key,
                            full_key=prep.full_key,
                            parent_conv_id=str(
                                prep.base_payload.get("_ve_robin_conv_id") or ""
                            ),
                            parent_req_id=str(
                                prep.base_payload.get("_ve_robin_parent_req_id") or ""
                            ),
                            parent_resp_id=str(
                                prep.base_payload.get("_ve_robin_parent_resp_id") or ""
                            ),
                            connected_folders=self._extract_connected_folders(
                                prep.base_payload
                            ),
                            dsh_sandbox_mode=prep.dsh_sandbox_mode,
                            dsh_approval_policy=prep.dsh_approval_policy,
                            dsh_tools=(
                                list(prep.robin_tools)
                                if isinstance(prep.robin_tools, list)
                                else []
                            ),
                            prompt_context=prep.prompt_context,
                            query_text=str(
                                prep.base_payload.get("_ve_query_text") or ""
                            ),
                            provisional_owner_epoch=init_prov_epoch,
                            conv_base_msg_idx=(
                                raw_conv_base if isinstance(raw_conv_base, int) else 0
                            ),
                            synced_turn_count=(
                                raw_synced_cnt if isinstance(raw_synced_cnt, int) else 0
                            ),
                            base_context_tokens=(
                                raw_base_ctx if isinstance(raw_base_ctx, int) else 0
                            ),
                            initial_messages=list(prep.messages),
                            veh_mcp_tools_hash=str(
                                prep.base_payload.get("_ve_relay_veh_tools_hash") or ""
                            ),
                            relay_enabled=_relay_enabled(),
                            opened_mono=(
                                prep.turn_opened_mono
                                if prep.is_controlled_new_turn
                                else 0.0
                            ),
                            usage_account_key=prep.usage_acct_key,
                            usage_abort_event=(
                                asyncio.Event() if prep.is_controlled_new_turn else None
                            ),
                            submission_state="PREPARED",
                            execution_state="SUBMITTING",
                            attachment_state="STREAMING",
                            identity_ready_event=asyncio.Event(),
                        )
                        _m_ve_gemini_robin_state._robin_register_active_run(pre_run)
                        if pre_run.dsh_tools:
                            _relay_bind_active_run(pre_run, None)

                    opened_cand, err_resp = await self._open_stream(
                        prep.spec, prep.base_payload
                    )
                    if err_resp is not None or opened_cand is None:
                        prep.release_unowned_superseded_actor(preserve_if_live=True)
                        if pre_run is not None:
                            _m_ve_gemini_robin_state._robin_unregister_active_run(
                                pre_run.run_id, record_ended=False
                            )
                            _relay_clear_active_run(pre_run)
                        return None, (None, err_resp)
                    opened_local = opened_cand
                    if (
                        opened_local.backend == GEMINI_BACKEND_ROBIN
                        and prep.superseded_run is not None
                    ):
                        steer_lease.mark_committed()
                        _relay_clear_active_run(prep.superseded_run)
                    if pre_run is not None:
                        if (
                            opened_local.backend == GEMINI_BACKEND_ROBIN
                            and opened_local.run is None
                        ):
                            final_usage_acct = (
                                _m_ve_gemini_robin_state._robin_usage_account_key(
                                    opened_local.credential_id or prep.active_principal
                                )
                            )
                            pre_run.principal_id = (
                                opened_local.credential_id or prep.active_principal
                            )
                            pre_run.submission_state = "SENT"
                            pre_run.execution_state = "RUNNING"
                            opened_local.run = pre_run
                            self._reconcile_post_open_usage_guard(
                                pre_run,
                                initial_account_key=prep.usage_acct_key,
                                final_account_key=final_usage_acct,
                                opened_mono=prep.turn_opened_mono,
                                is_controlled_turn=prep.is_controlled_new_turn,
                            )
                            _m_ve_gemini_common_store.get_dsh_store().save_run(pre_run)
                        else:
                            _m_ve_gemini_robin_state._robin_unregister_active_run(
                                pre_run.run_id, record_ended=False
                            )
                            _relay_clear_active_run(pre_run)
                except BaseException as open_exc:
                    prep.release_unowned_superseded_actor(
                        preserve_if_live=isinstance(open_exc, Exception)
                    )
                    active_run = (
                        opened_local.run if opened_local is not None else None
                    ) or pre_run
                    if active_run is not None:
                        _m_ve_gemini_robin_state._robin_unregister_active_run(
                            active_run.run_id, record_ended=False
                        )
                        _relay_clear_active_run(active_run)
                    opened_to_close = opened_local
                    opened_local = None
                    await self._aclose_opened_stream(opened_to_close)
                    raise
        except BaseException:
            if opened_local is not None:
                active_run_rel = opened_local.run or pre_run
                if active_run_rel is not None:
                    _m_ve_gemini_robin_state._robin_unregister_active_run(
                        active_run_rel.run_id, record_ended=False
                    )
                    _relay_clear_active_run(active_run_rel)
                opened_to_close = opened_local
                opened_local = None
                await self._aclose_opened_stream(opened_to_close)
            raise
        return opened_local, None

    async def _finalize_actor_and_steer_handover(
        self,
        prep: _RobinTurnPrepContext,
        opened: _GeminiOpenedStream,
        *,
        completion_id: str,
        created_ts: int,
    ) -> tuple[_RobinRunActor, _RobinStreamDecoder, _RobinRunState]:
        if opened.run is not None:
            run = opened.run
        else:
            final_usage_acct_notools = (
                _m_ve_gemini_robin_state._robin_usage_account_key(
                    opened.credential_id or prep.active_principal
                )
            )
            raw_conv_base = prep.base_payload.get("_ve_conv_base_msg_idx")
            raw_synced_cnt = prep.base_payload.get("_ve_synced_turn_count")
            raw_base_ctx = prep.base_payload.get("_ve_base_context_tokens")
            run = _RobinRunState(
                run_id=f"run_{uuid.uuid4().hex[:12]}",
                session_key=prep.session_key,
                client_session_id=prep.session_id,
                principal_id=opened.credential_id or "default",
                boot_key=prep.boot_key,
                full_key=prep.full_key,
                parent_conv_id=str(prep.base_payload.get("_ve_robin_conv_id") or ""),
                parent_req_id=str(
                    prep.base_payload.get("_ve_robin_parent_req_id") or ""
                ),
                parent_resp_id=str(
                    prep.base_payload.get("_ve_robin_parent_resp_id") or ""
                ),
                connected_folders=self._extract_connected_folders(prep.base_payload),
                dsh_sandbox_mode=prep.dsh_sandbox_mode,
                dsh_approval_policy=prep.dsh_approval_policy,
                dsh_tools=(
                    list(prep.robin_tools) if isinstance(prep.robin_tools, list) else []
                ),
                prompt_context=prep.prompt_context,
                query_text=str(prep.base_payload.get("_ve_query_text") or ""),
                conv_base_msg_idx=(
                    raw_conv_base if isinstance(raw_conv_base, int) else 0
                ),
                synced_turn_count=(
                    raw_synced_cnt if isinstance(raw_synced_cnt, int) else 0
                ),
                base_context_tokens=(
                    raw_base_ctx if isinstance(raw_base_ctx, int) else 0
                ),
                initial_messages=list(prep.messages),
                veh_mcp_tools_hash=str(
                    prep.base_payload.get("_ve_relay_veh_tools_hash") or ""
                ),
                relay_enabled=_relay_enabled(),
                opened_mono=(
                    prep.turn_opened_mono if prep.is_controlled_new_turn else 0.0
                ),
                usage_account_key=final_usage_acct_notools,
                usage_abort_event=(
                    asyncio.Event() if prep.is_controlled_new_turn else None
                ),
                submission_state="SENT",
                execution_state="RUNNING",
                attachment_state="STREAMING",
                identity_ready_event=asyncio.Event(),
            )
            opened.run = run
            _m_ve_gemini_robin_state._robin_register_active_run(run)
            self._reconcile_post_open_usage_guard(
                run,
                initial_account_key=prep.usage_acct_key,
                final_account_key=final_usage_acct_notools,
                opened_mono=prep.turn_opened_mono,
                is_controlled_turn=prep.is_controlled_new_turn,
            )
            _m_ve_gemini_common_store.get_dsh_store().save_run(run)

        est_msgs_for_tok = (
            list(run.initial_messages)
            if (prep.flush_cached_actor_only and run.initial_messages)
            else list(prep.messages)
        )
        est_query_for_tok = (
            run.query_text
            if prep.flush_cached_actor_only
            else str(prep.base_payload.get("_ve_query_text") or "")
        )
        est_prompt_tokens, est_cached_tokens = _robin_estimate_session_usage(
            est_msgs_for_tok,
            prep.prompt_context,
            est_query_for_tok,
            has_remote_parent=bool(
                run.parent_conv_id
                or (
                    prep.base_payload.get("_ve_robin_conv_id")
                    and prep.base_payload.get("_ve_robin_parent_req_id")
                )
            ),
            is_tool_continuation=bool(
                prep.actor is not None and not prep.flush_cached_actor_only
            ),
            conv_base_msg_idx=run.conv_base_msg_idx,
            synced_turn_count=run.synced_turn_count,
            base_context_tokens=run.base_context_tokens,
            tools=run.dsh_tools,
            mid_turn_compacted=run.mid_turn_compacted,
        )
        cur_comp_sig_for_tok = _dsh_latest_compaction_signature(est_msgs_for_tok)
        compaction_just_changed = bool(
            cur_comp_sig_for_tok and cur_comp_sig_for_tok != run.last_compaction_sig
        )
        if compaction_just_changed:
            run.last_compaction_sig = cur_comp_sig_for_tok
            run.max_prompt_tokens = est_prompt_tokens
        else:
            if (
                prep.actor is not None
                and not prep.flush_cached_actor_only
                and not run.mid_turn_compacted
                and run.max_prompt_tokens > 0
            ):
                uncached_step_delta = max(1, est_prompt_tokens - est_cached_tokens)
                if est_prompt_tokens < run.max_prompt_tokens + uncached_step_delta:
                    est_prompt_tokens = run.max_prompt_tokens + uncached_step_delta
                    est_cached_tokens = max(0, est_prompt_tokens - uncached_step_delta)
            run.max_prompt_tokens = max(run.max_prompt_tokens, est_prompt_tokens)

        if opened.robin_decoder is None:
            decoder: _RobinStreamDecoder = _RobinStreamDecoder(
                completion_id,
                created_ts,
                prep.spec.public_id,
                run=run,
                dsh_tools=run.dsh_tools,
                prompt_tokens=est_prompt_tokens,
                cached_tokens=est_cached_tokens,
                report_usage=not prep.is_compaction_req,
            )
            opened.robin_decoder = decoder
        else:
            decoder = opened.robin_decoder
            decoder.completion_id = completion_id
            decoder.created = created_ts
            decoder.model_id = prep.spec.public_id
            decoder.prompt_tokens = est_prompt_tokens
            decoder.cached_tokens = est_cached_tokens
            decoder.report_usage = not prep.is_compaction_req

        prep.is_new_stream = prep.actor is None
        if prep.actor is None:
            if not prep.is_auxiliary_req:
                pop_keys = (
                    (prep.session_id, prep.session_key)
                    if "::fork::" in prep.session_key
                    else (
                        prep.session_id,
                        prep.session_key,
                        prep.boot_key,
                        prep.full_key,
                    )
                )
                cur_conv_for_cleanup = str(
                    decoder.conversation_id
                    or run.conversation_id
                    or run.parent_conv_id
                    or ""
                ).strip()
                caller_sig = prep.caller_sig
                stale_actors_to_release: list[RobinRunActorProtocol] = []
                with _m_ve_gemini_robin_state._ROBIN_PARKED_STREAMS_LOCK:
                    for (
                        cand
                    ) in _m_ve_gemini_robin_state._ROBIN_PARKED_STREAMS.find_candidates(
                        pop_keys,
                        expand_keys=_m_ve_gemini_robin_state._robin_anon_multi_boot_keys(
                            prep.boot_key, prep.full_key, prep.session_key
                        ),
                    ):
                        if (
                            cand.run is not prep.superseded_run
                            and cand.run.steer_pending
                        ):
                            continue
                        if _robin_is_independent_live_tool_actor(
                            cand,
                            session_id=prep.session_id,
                            session_key=prep.session_key,
                            boot_key=prep.boot_key,
                            full_key=prep.full_key,
                            conv_id=cur_conv_for_cleanup,
                            exclude_run_id=run.run_id,
                            messages=prep.messages,
                            caller_sig=caller_sig,
                        ):
                            continue
                        stale_actors_to_release.append(cand)
                for stale_actor in stale_actors_to_release:
                    if (
                        stale_actor.run is not prep.superseded_run
                        and stale_actor.run.steer_pending
                    ):
                        continue
                    _robin_evict_specific_parked_actor(stale_actor, *pop_keys)
                    if stale_actor.run is prep.superseded_run:
                        if prep.superseded_actor is None:
                            prep.superseded_actor = stale_actor
                        elif stale_actor is not prep.superseded_actor:
                            _robin_release_parked_stream_sync(
                                stale_actor,
                                abort_remote=False,
                                restore_parent_continuation=False,
                            )
                    elif stale_actor.run.superseded_by_steer:
                        _robin_release_parked_stream_sync(
                            stale_actor,
                            abort_remote=False,
                            restore_parent_continuation=False,
                        )
                    else:
                        _robin_release_parked_stream_sync(
                            stale_actor, abort_remote=True
                        )

            def _on_external_ert_detached(
                detached_resp: _RobinErtResponseProtocol | None,
                _redundant_released: bool,
            ) -> None:
                prep.handover_ert_resp = detached_resp

            def _on_external_actor_built(built_actor: _RobinRunActor) -> None:
                prep.actor = built_actor
                prep.handover_ert_resp = None

            def _on_external_steer_committed(
                commit_res: _SteerHandoverCommitResult,
            ) -> None:
                if commit_res.steer_drain_task is not None:
                    prep.steer_done_event = commit_res.steer_done_event
                    prep.steer_drain_task = commit_res.steer_drain_task
                    prep.steer_taken_over = True

            commit_res = await self._commit_steer_handover(
                superseded_run=prep.superseded_run,
                superseded_actor=prep.superseded_actor,
                next_run=run,
                next_opened=opened,
                next_decoder=decoder,
                session_id=prep.session_id,
                session_key=prep.session_key,
                boot_key=prep.boot_key,
                full_key=prep.full_key,
                has_robin_tools=prep.has_robin_tools,
                is_auxiliary_req=prep.is_auxiliary_req,
                new_conv_id=str(
                    decoder.conversation_id
                    or run.conversation_id
                    or run.parent_conv_id
                    or ""
                ).strip(),
                commit_lease_after_post_handover=False,
                detach_even_if_opened_has_ert=False,
                on_ert_detached=_on_external_ert_detached,
                on_actor_built=_on_external_actor_built,
                on_committed_sync=_on_external_steer_committed,
            )
            actor = commit_res.actor
        else:
            actor = prep.actor
            actor.has_robin_tools = prep.has_robin_tools or actor.has_robin_tools
            if actor.credential is None and self.credentials:
                actor.credential = self.credentials[0]
            if actor.token_refresher is None:
                actor.token_refresher = self.ensure_access_token
            if prep.has_robin_tools and run.dsh_tools and not prep.is_auxiliary_req:
                # The MCP catalog is served from this run's ledger, so publish the owner now.
                _relay_bind_active_run(run, actor)
        return actor, decoder, run

    def _build_initial_attempt_and_loop_state(
        self,
        prep: _RobinTurnPrepContext,
        *,
        actor: _RobinRunActor,
        decoder: _RobinStreamDecoder,
        run: _RobinRunState,
        completion_id: str,
        created_ts: int,
    ) -> tuple[_StreamLoopState, _RobinAttemptContext]:
        (
            idle_reminder_interval,
            pre_identity_timeout,
            poll_wait_timeout,
        ) = self._compute_stream_poll_timeouts()
        loop_state = self._StreamLoopState(
            spec=prep.spec,
            base_payload=prep.base_payload,
            messages=prep.messages,
            request=prep.request,
            completion_id=completion_id,
            created_ts=created_ts,
            session_key=prep.session_key,
            boot_key=prep.boot_key,
            full_key=prep.full_key,
            robin_tools=prep.robin_tools,
            has_robin_tools=prep.has_robin_tools,
            prompt_context=prep.prompt_context,
            dsh_sandbox_mode=prep.dsh_sandbox_mode,
            dsh_approval_policy=prep.dsh_approval_policy,
            active_principal=prep.active_principal,
            is_auxiliary_req=prep.is_auxiliary_req,
            is_compaction_req=prep.is_compaction_req,
            mid_turn_compacted=prep.mid_turn_compacted,
            tail_human_user_texts=prep.tail_human_user_texts,
            tail_human_attachments=prep.tail_human_attachments,
            idle_reminder_interval=idle_reminder_interval,
            pre_identity_timeout=pre_identity_timeout,
            poll_wait_timeout=poll_wait_timeout,
        )
        superseded_conv_id = str(
            (
                prep.superseded_run.conversation_id
                if prep.superseded_run is not None
                else ""
            )
            or (
                prep.superseded_actor.conversation_id
                if prep.superseded_actor is not None
                else ""
            )
            or prep.base_payload.get("_ve_robin_conv_id")
            or ""
        ).strip()
        initial_attempt = _RobinAttemptContext(
            attempt_index=0,
            actor=actor,
            decoder=decoder,
            run=run,
            session_id=prep.session_id,
            session_key=prep.session_key,
            boot_key=prep.boot_key,
            full_key=prep.full_key,
            messages=list(prep.messages),
            prompt_context=prep.prompt_context,
            is_auxiliary_req=prep.is_auxiliary_req,
            is_compaction_req=prep.is_compaction_req,
            flush_cached_actor_only=prep.flush_cached_actor_only,
            provisional_owner_epoch=int(
                getattr(run, "provisional_owner_epoch", 0) or 0
            ),
            steer_done_event=prep.steer_done_event,
            steer_drain_task=prep.steer_drain_task,
            superseded_actor=prep.superseded_actor,
            superseded_conv_id=superseded_conv_id,
        )
        return loop_state, initial_attempt

    async def chat_stream(
        self,
        spec: GeminiModelSpec,
        base_payload: dict[str, Any],
        messages: list[Any],
        *,
        request: Any = None,
    ) -> tuple[AsyncGenerator[bytes, None] | None, Response | None]:
        prep, early_ret = await self._prepare_turn_context_and_actor(
            spec, base_payload, messages, request=request
        )
        if early_ret is not None or prep is None:
            return early_ret if early_ret is not None else (None, None)

        try:
            opened, open_early_ret = await self._open_or_attach_robin_stream(prep)
            if open_early_ret is not None or opened is None:
                return open_early_ret if open_early_ret is not None else (None, None)

            completion_id = f"chatcmpl-{uuid.uuid4().hex[:24]}"
            created_ts = int(time.time())

            if opened.backend != GEMINI_BACKEND_ROBIN:
                prep.release_unowned_superseded_actor()
                return (
                    self._stream_direct_sse(
                        opened, completion_id, created_ts, spec.public_id
                    ),
                    None,
                )

            loop_state: GeminiHTTPClient._StreamLoopState | None = None
            initial_attempt: _RobinAttemptContext | None = None
            try:
                # RobinService native gRPC stream backed by decoupled `_RobinRunActor`
                actor, decoder, run = await self._finalize_actor_and_steer_handover(
                    prep,
                    opened,
                    completion_id=completion_id,
                    created_ts=created_ts,
                )
                loop_state, initial_attempt = (
                    self._build_initial_attempt_and_loop_state(
                        prep,
                        actor=actor,
                        decoder=decoder,
                        run=run,
                        completion_id=completion_id,
                        created_ts=created_ts,
                    )
                )
                if (
                    prep.is_new_stream
                    and prep.request is not None
                    and hasattr(prep.request, "is_disconnected")
                ):
                    try:
                        if await prep.request.is_disconnected():
                            _gemini_debug_log_event(
                                prep.session_id,
                                "robin_client_disconnected",
                                {"stage": "post_open_pre_stream", "run_id": run.run_id},
                            )
                            initial_attempt.client_disconnected = True
                            if not initial_attempt.cancel_trigger:
                                initial_attempt.cancel_trigger = "client_disconnected"
                            await self._cleanup_robin_attempt(
                                loop_state, initial_attempt
                            )
                            return self._empty_sse_stream(), None
                    except Exception:
                        pass
                return (
                    self._RobinManagedStream(
                        self,
                        loop_state,
                        initial_attempt,
                        self._run_robin_stream(loop_state, initial_attempt),
                    ),
                    None,
                )
            except BaseException as exc:
                if initial_attempt is not None and loop_state is not None:
                    if isinstance(exc, asyncio.CancelledError):
                        await self._attribute_stream_cancellation(
                            stage="chat_stream_post_open",
                            request=prep.request,
                            session_id=prep.session_id,
                            actor=prep.actor,
                            attempt=initial_attempt,
                        )
                    elif isinstance(exc, Exception):
                        initial_attempt.unhandled_exc_summary = (
                            f"{type(exc).__name__}: {exc}"[:240]
                        )
                    await self._cleanup_robin_attempt(loop_state, initial_attempt)
                else:
                    should_abort_remote = False
                    if isinstance(exc, asyncio.CancelledError):
                        _trig, req_disc = await self._attribute_stream_cancellation(
                            stage="chat_stream_pre_attempt",
                            request=prep.request,
                            session_id=prep.session_id,
                            actor=prep.actor,
                        )
                        should_abort_remote = bool(req_disc is True)
                    prep.handover_ert_resp = (
                        await self._cleanup_failed_post_open_stream(
                            opened=opened,
                            actor=prep.actor,
                            handover_ert_resp=prep.handover_ert_resp,
                            steer_done_event=prep.steer_done_event,
                            steer_drain_task=prep.steer_drain_task,
                            abort_remote=should_abort_remote,
                        )
                    )
                raise
            finally:
                prep.release_unowned_superseded_actor()
        finally:
            await prep.finalize_steer_exit(
                preserve_if_live=isinstance(sys.exc_info()[1], Exception)
            )

    @staticmethod
    def _is_server_shutting_down() -> bool:
        ev = _m_ve_core_config.SERVER_SHUTTING_DOWN
        return bool(ev.is_set()) if hasattr(ev, "is_set") else bool(ev)

    @staticmethod
    def _sanitize_terminal_sse_error_message(err_raw: str) -> str:
        # Sanitize transient transport/timeout keywords so DSH's `classifyPiAiError`
        # maps this terminal Robin failure to non-retryable `PI_AI_ERROR` instead of
        # spinning through 5 automatic transport/timeout retries.
        sse_msg = re.sub(
            r"\btime(?:d)?\s*out\b|\btimeout\b",
            "stalled",
            err_raw,
            flags=re.IGNORECASE,
        )
        return re.sub(
            r"\b(?:network|connection|socket|fetch|terminated|premature close|unplanned_eof|eof|econnreset|etimedout|reset by peer)\b",
            "channel",
            sse_msg,
            flags=re.IGNORECASE,
        )

    @staticmethod
    def _finalize_local_failed_run(actor: _RobinRunActor | None) -> None:
        if actor is None:
            return
        run = actor.run
        if (
            run.execution_state != "TERMINAL"
            and not actor.decoder.is_completed
            and not run.superseded_by_steer
            and not run.steer_pending
        ):
            run.outcome_state = "FAILED"
            run.execution_state = "TERMINAL"
            run.attachment_state = "CLOSED"
            run.finalization_state = "CLOSED"
            _m_ve_gemini_common_store.get_dsh_store().save_run(run)

    async def _attribute_stream_cancellation(
        self,
        *,
        stage: str,
        request: object | None,
        session_id: str,
        actor: _RobinRunActor | None = None,
        attempt: _RobinAttemptContext | None = None,
        last_event_mono: float = 0.0,
    ) -> tuple[str, bool | None]:
        """Safely attribute stream cancellation with write-once lock and bounded shielded disconnect probe."""
        if attempt is not None and attempt.cancel_trigger:
            return (
                attempt.cancel_trigger,
                True if attempt.client_disconnected else None,
            )
        server_shutting_down = self._is_server_shutting_down()
        trigger = (
            "server_shutdown" if server_shutting_down else "internal_task_cancelled"
        )
        if attempt is not None and not attempt.cancel_trigger:
            attempt.cancel_trigger = trigger
        request_disconnected: bool | None = None
        has_disconnect_hook = bool(
            request is not None and callable(getattr(request, "is_disconnected", None))
        )
        if not server_shutting_down and has_disconnect_hook and request is not None:
            probe_timeout = max(
                0.05,
                float(_m_ve_core_config._ROBIN_CANCEL_DISCONNECT_PROBE_TIMEOUT_SECONDS),
            )
            is_disc_fn = getattr(request, "is_disconnected", None)
            if callable(is_disc_fn):
                try:
                    try:
                        import anyio as _anyio_mod
                    except Exception:
                        _anyio_mod = None
                    probe_res = is_disc_fn()
                    if inspect.isawaitable(probe_res):
                        if _anyio_mod is not None:
                            with _anyio_mod.CancelScope(shield=True):
                                request_disconnected = bool(
                                    await asyncio.wait_for(
                                        probe_res, timeout=probe_timeout
                                    )
                                )
                        else:
                            request_disconnected = bool(
                                await asyncio.wait_for(
                                    asyncio.shield(probe_res), timeout=probe_timeout
                                )
                            )
                    else:
                        request_disconnected = bool(probe_res)
                except (asyncio.TimeoutError, asyncio.CancelledError, Exception):
                    request_disconnected = None
            if request_disconnected is True:
                trigger = "client_disconnected"
                if attempt is not None:
                    attempt.client_disconnected = True
                    attempt.cancel_trigger = "client_disconnected"
        cur_task = asyncio.current_task()
        task_cancelling = (
            cur_task.cancelling()
            if cur_task is not None and hasattr(cur_task, "cancelling")
            else 0
        )
        eff_actor = (
            actor
            if actor is not None
            else (attempt.actor if attempt is not None else None)
        )
        run_obj = (
            eff_actor.run
            if eff_actor is not None
            else (attempt.run if attempt is not None else None)
        )
        dec_obj = (
            eff_actor.decoder
            if eff_actor is not None
            else (attempt.decoder if attempt is not None else None)
        )
        now_mono = time.monotonic()
        last_out_mono = float(
            getattr(eff_actor, "last_ert_outbound_monotonic", 0.0) or 0.0
        )
        elapsed_out_ms = (
            round((now_mono - last_out_mono) * 1000.0, 1)
            if last_out_mono > 0.0
            else None
        )
        elapsed_evt_ms = (
            round((now_mono - last_event_mono) * 1000.0, 1)
            if last_event_mono > 0.0
            else None
        )
        _gemini_debug_log_event(
            session_id,
            "robin_stream_cancelled",
            {
                "stage": stage,
                "trigger": trigger,
                "request_disconnected": request_disconnected,
                "has_request_disconnect_hook": has_disconnect_hook,
                "server_shutting_down": server_shutting_down,
                "task_cancelling": task_cancelling,
                "run_id": getattr(run_obj, "run_id", "") if run_obj is not None else "",
                "conv_id": (
                    (
                        getattr(run_obj, "conversation_id", "")
                        if run_obj is not None
                        else ""
                    )
                    or (
                        getattr(dec_obj, "conversation_id", "")
                        if dec_obj is not None
                        else ""
                    )
                ),
                "req_id": (
                    (getattr(run_obj, "request_id", "") if run_obj is not None else "")
                    or (
                        getattr(dec_obj, "request_id", "")
                        if dec_obj is not None
                        else ""
                    )
                ),
                "wait_owner": (
                    getattr(run_obj, "attachment_state", "")
                    if run_obj is not None
                    else ""
                ),
                "elapsed_since_last_outbound_ms": elapsed_out_ms,
                "elapsed_since_last_event_ms": elapsed_evt_ms,
            },
        )
        return trigger, request_disconnected

    async def _cleanup_failed_post_open_stream(
        self,
        *,
        opened: _GeminiOpenedStream,
        actor: _RobinRunActor | None,
        handover_ert_resp: _RobinErtResponseProtocol
        | _RobinReleasableResponseProtocol
        | None,
        steer_done_event: asyncio.Event | None,
        steer_drain_task: asyncio.Task[None] | None,
        abort_remote: bool = False,
    ) -> None:
        """Cancel-safe cleanup when `chat_stream` aborts after `_open_stream` before attempt handoff."""
        deferred_cancel: asyncio.CancelledError | None = None
        try:
            if handover_ert_resp is not None and not (
                actor is not None and handover_ert_resp is actor.ert_response
            ):
                try:
                    await self._release_handover_ert_resp(handover_ert_resp)
                except asyncio.CancelledError as cancel_exc:
                    deferred_cancel = cancel_exc
            if steer_done_event is not None:
                try:
                    steer_done_event.set()
                except Exception:
                    pass
            if steer_drain_task is not None and not steer_drain_task.done():
                if deferred_cancel is not None:
                    steer_drain_task.cancel()
                else:
                    try:
                        await asyncio.wait_for(
                            asyncio.shield(steer_drain_task),
                            timeout=_m_ve_core_config._ROBIN_STEER_DRAIN_QUICK_CHECK_S,
                        )
                    except asyncio.TimeoutError:
                        steer_drain_task.cancel()
                        try:
                            await asyncio.wait_for(
                                asyncio.shield(steer_drain_task),
                                timeout=max(
                                    _m_ve_core_config._ROBIN_PUMP_CANCEL_TIMEOUT_S,
                                    _m_ve_core_config._ROBIN_ERT_HANDOVER_PUMP_CANCEL_TIMEOUT_S,
                                ),
                            )
                        except asyncio.CancelledError as cancel_exc:
                            if not steer_drain_task.done():
                                deferred_cancel = cancel_exc
                        except (asyncio.TimeoutError, Exception):
                            pass
                    except asyncio.CancelledError as cancel_exc:
                        deferred_cancel = cancel_exc
                        steer_drain_task.cancel()
                    except Exception:
                        pass
        finally:
            if steer_done_event is not None:
                try:
                    steer_done_event.set()
                except Exception:
                    pass
            if actor is not None:
                _robin_release_parked_stream_sync(actor, abort_remote=abort_remote)
                if not abort_remote:
                    self._finalize_local_failed_run(actor)
            else:
                active_run_handoff = opened.run
                if active_run_handoff is not None:
                    _m_ve_gemini_robin_state._robin_unregister_active_run(
                        active_run_handoff.run_id, record_ended=False
                    )
                    _relay_clear_active_run(active_run_handoff)
                try:
                    await self._aclose_opened_stream(opened)
                except asyncio.CancelledError as cancel_exc:
                    if deferred_cancel is None:
                        deferred_cancel = cancel_exc
        if deferred_cancel is not None:
            raise deferred_cancel from None
        return None

    def _record_delivered(
        self,
        state: _StreamLoopState,
        attempt: _RobinAttemptContext,
        chunk_dict: dict[str, object],
    ) -> None:
        choices_raw = chunk_dict.get("choices")
        if not isinstance(choices_raw, list):
            return
        for choice in choices_raw:
            if not isinstance(choice, dict):
                continue
            delta_obj = choice.get("delta")
            if not isinstance(delta_obj, dict):
                continue
            content_str = delta_obj.get("content")
            if isinstance(content_str, str) and content_str:
                state.attempt_yielded_answer_chars += len(content_str)
                attempt.run.last_sse_delivered_answer_len += len(content_str)
            if delta_obj.get("reasoning_content"):
                state.stream_emitted_reasoning = True
            tool_calls_raw = delta_obj.get("tool_calls")
            if not isinstance(tool_calls_raw, list):
                continue
            for tool_call in tool_calls_raw:
                if not isinstance(tool_call, dict):
                    continue
                tc_id_str = str(tool_call.get("id") or "")
                if tc_id_str:
                    state.attempt_yielded_tool_calls += 1
                    if tc_id_str not in attempt.sse_tool_index_by_id:
                        attempt.sse_tool_index_by_id[tc_id_str] = len(
                            attempt.sse_tool_index_by_id
                        )
                    tool_call["index"] = attempt.sse_tool_index_by_id[tc_id_str]
                    attempt.delivered_tool_ids.add(tc_id_str)
                    attempt.decoder.delivered_tool_call_ids.add(tc_id_str)
                    now_deliv = time.monotonic()
                    deliv_source = ""
                    fn_obj = tool_call.get("function")
                    deliv_name = (
                        str(fn_obj.get("name") or "")
                        if isinstance(fn_obj, dict)
                        else ""
                    )
                    for tc_entry in attempt.decoder.pending_tool_calls:
                        if (
                            isinstance(tc_entry, dict)
                            and str(tc_entry.get("id") or "") == tc_id_str
                        ):
                            tc_entry["_delivery_state"] = "DELIVERED_TO_DSH"
                            tc_entry["_delivered_monotonic"] = now_deliv
                            deliv_source = str(tc_entry.get("_source") or deliv_source)
                            if not deliv_name:
                                deliv_name = str(tc_entry.get("name") or "")
                            break
                    inv_deliv = attempt.run.tool_ledger.by_public_id.get(tc_id_str)
                    if inv_deliv is not None:
                        inv_deliv.dispatched_monotonic = now_deliv + 2.5
                        if not deliv_source:
                            deliv_source = inv_deliv.source
                        if not deliv_name:
                            deliv_name = inv_deliv.dsh_tool_name
                    _emit_tool_call_event(
                        attempt.run.client_session_id
                        or attempt.run.session_key
                        or attempt.run.run_id,
                        phase="delivered_to_dsh",
                        run=attempt.run,
                        decoder=attempt.decoder,
                        public_tool_call_id=tc_id_str,
                        wire_call_id=(
                            inv_deliv.wire_call_id if inv_deliv is not None else ""
                        ),
                        command_id=(
                            inv_deliv.bg_command_id if inv_deliv is not None else ""
                        ),
                        tool_name=deliv_name,
                        source=deliv_source,
                        wait_owner="DSH_TOOL_EXECUTION",
                        outcome="delivered",
                        extra={"ert_stream_gen": attempt.decoder.ert_stream_gen},
                    )

    @staticmethod
    def _handoff_ready(attempt: _RobinAttemptContext) -> bool:
        if attempt.actor.pending_internal_veh_steer:
            return False
        pending = attempt.decoder.pending_tool_calls
        if not pending:
            return False
        return all(
            str(call.get("id") or "") in attempt.delivered_tool_ids for call in pending
        )

    def _store_attempt_provisional(
        self,
        state: _StreamLoopState,
        attempt: _RobinAttemptContext,
    ) -> None:
        _dec = attempt.decoder
        _run = attempt.run
        _act = attempt.actor
        if (
            attempt.is_auxiliary_req
            or _run.mid_turn_compacted
            or getattr(_run, "superseded_by_steer", False)
            or attempt.flush_cached_actor_only
            or not _dec.conversation_id
            or not _dec.request_id
        ):
            return
        if attempt.provisional_stored and (
            attempt.provisional_resp_stored or not _dec.response_id
        ):
            return
        attempt.provisional_stored = True
        attempt.provisional_req_id = _dec.request_id
        attempt.provisional_conv_id = _dec.conversation_id
        if _dec.response_id:
            attempt.provisional_resp_stored = True
        prov_msgs: list[object] = (
            list(_run.initial_messages or _run.pending_chained_pre_user_messages)
            if (
                _run.pending_chained_followup_texts
                or _run.pending_chained_followup_attachments
            )
            and (_run.initial_messages or _run.pending_chained_pre_user_messages)
            else state.messages
        )
        prov_st = _robin_store_continuation(
            attempt.session_id,
            prov_msgs,
            _dec.conversation_id,
            _dec.request_id,
            _dec.response_id,
            credential_id=_act.credential_id,
            connected_folders=_run.tool_ledger.connected_folders,
            binding_state="provisional",
            parent_conv_id=_run.parent_conv_id,
            conv_base_msg_idx=_run.conv_base_msg_idx,
        )
        attempt.provisional_owner_epoch = int(getattr(prov_st, "owner_epoch", 0) or 0)
        _run.provisional_owner_epoch = attempt.provisional_owner_epoch

    @staticmethod
    def _attempt_has_remote_id(attempt: _RobinAttemptContext) -> bool:
        cid = (
            attempt.decoder.conversation_id
            or attempt.run.conversation_id
            or attempt.actor.conversation_id
        )
        rid = (
            attempt.decoder.request_id
            or attempt.run.request_id
            or attempt.actor.request_id
        )
        return bool(cid and rid)

    def _pre_scan_pq_bytes(
        self,
        state: _StreamLoopState,
        attempt: _RobinAttemptContext,
        raw_pq: bytes,
    ) -> bool:
        if attempt.decoder._buf:
            return False
        has_err = False
        _dec = attempt.decoder
        _run = attempt.run
        _act = attempt.actor
        try:
            scan_frames = _robin_unpack_grpc_frames(bytearray(raw_pq), strict=False)
        except Exception:
            return False
        for scan_fr in scan_frames:
            p_pre = _robin_parse_process_query_response(scan_fr)
            if (
                p_pre.get("error_code")
                or p_pre.get("error_message")
                or p_pre.get("downgrade_reason")
            ):
                has_err = True
            if p_pre.get("conversation_id"):
                cid_pre = str(p_pre["conversation_id"])
                _dec.conversation_id = cid_pre
                _run.conversation_id = cid_pre
                _act.conversation_id = cid_pre
            if p_pre.get("request_id"):
                rid_pre = str(p_pre["request_id"])
                _dec.request_id = rid_pre
                _run.request_id = rid_pre
                _act.request_id = rid_pre
            if p_pre.get("response_id"):
                rcid_pre = str(p_pre["response_id"])
                _dec.response_id = rcid_pre
                _run.response_id = rcid_pre
                _act.response_id = rcid_pre
        if not has_err and self._attempt_has_remote_id(attempt):
            if _run.identity_ready_event is not None:
                _run.identity_ready_event.set()
            self._store_attempt_provisional(state, attempt)
        return has_err

    @staticmethod
    def _is_relay_tool_call(attempt: _RobinAttemptContext, tc_id: str) -> bool:
        if not tc_id:
            return False
        inv_lookup = attempt.run.tool_ledger.by_public_id.get(tc_id)
        if inv_lookup is not None:
            return inv_lookup.source == "relay"
        for p_tc in attempt.decoder.pending_tool_calls:
            if isinstance(p_tc, dict) and str(p_tc.get("id") or "").strip() == tc_id:
                return str(p_tc.get("_source") or "") == "relay"
        return False

    def _prepare_ert_chunk_list(
        self,
        state: _StreamLoopState,
        attempt: _RobinAttemptContext,
        raw_ert_list: Sequence[object],
    ) -> list[dict[str, object]]:
        out_ert: list[dict[str, object]] = []
        filter_all_tools = bool(attempt.flush_cached_actor_only)
        filter_ert_only = not filter_all_tools and bool(
            attempt.decoder.ert_session_complete
        )
        for chunk_dict in raw_ert_list:
            if not isinstance(chunk_dict, dict):
                continue
            if filter_all_tools or filter_ert_only:
                c_list = chunk_dict.get("choices")
                has_tool_calls = isinstance(c_list, list) and any(
                    isinstance(ch, dict)
                    and isinstance((ch.get("delta") or {}).get("tool_calls"), list)
                    and bool((ch.get("delta") or {}).get("tool_calls"))
                    for ch in c_list
                )
                if has_tool_calls and isinstance(c_list, list):
                    new_choices: list[dict[str, object]] = []
                    for ch in c_list:
                        if not isinstance(ch, dict):
                            continue
                        d0 = ch.get("delta")
                        raw_tcs = d0.get("tool_calls") if isinstance(d0, dict) else None
                        if not isinstance(raw_tcs, list) or not raw_tcs:
                            new_choices.append(ch)
                            continue
                        kept_tcs: list[dict[str, object]] = []
                        dropped_ids: list[str] = []
                        for tc_item in raw_tcs:
                            tc_id = (
                                str(tc_item.get("id") or "").strip()
                                if isinstance(tc_item, dict)
                                else ""
                            )
                            if (
                                filter_ert_only
                                and isinstance(tc_item, dict)
                                and self._is_relay_tool_call(attempt, tc_id)
                            ):
                                kept_tcs.append(tc_item)
                            elif tc_id:
                                dropped_ids.append(tc_id)
                        retire_reason = (
                            "flush_cached_actor_only_filtered"
                            if filter_all_tools
                            else "ert_session_complete_filtered"
                        )
                        for d_tid in dropped_ids:
                            if d_tid not in attempt.delivered_tool_ids:
                                attempt.actor._retire_pending_tool_call(
                                    d_tid,
                                    reason=retire_reason,
                                    terminal_status="ABORTED",
                                    settle_relay=True,
                                )
                        delta_copy: dict[str, object] = (
                            dict(d0) if isinstance(d0, dict) else {}
                        )
                        if kept_tcs:
                            pending_idx_by_id = {
                                str(p_tc.get("id") or "").strip(): p_idx
                                for p_idx, p_tc in enumerate(
                                    attempt.decoder.pending_tool_calls
                                )
                                if isinstance(p_tc, dict)
                                and str(p_tc.get("id") or "").strip()
                            }
                            reindexed_tcs: list[dict[str, object]] = []
                            for k_idx, k_tc in enumerate(kept_tcs):
                                k_copy = dict(k_tc)
                                k_id = str(k_copy.get("id") or "").strip()
                                k_copy["index"] = pending_idx_by_id.get(k_id, k_idx)
                                reindexed_tcs.append(k_copy)
                            delta_copy["tool_calls"] = reindexed_tcs
                            ch_copy = dict(ch)
                            ch_copy["delta"] = delta_copy
                            new_choices.append(ch_copy)
                        else:
                            delta_copy.pop("tool_calls", None)
                            if any(
                                v is not None and v != "" and v != [] and v != {}
                                for v in delta_copy.values()
                            ):
                                ch_copy = dict(ch)
                                ch_copy["delta"] = delta_copy
                                new_choices.append(ch_copy)
                    if not new_choices:
                        continue
                    chunk_out = dict(chunk_dict)
                    chunk_out["choices"] = new_choices
                    chunk_out["id"] = state.completion_id
                    chunk_out["created"] = state.created_ts
                    out_ert.append(chunk_out)
                    continue
            chunk_out = dict(chunk_dict)
            chunk_out["id"] = state.completion_id
            chunk_out["created"] = state.created_ts
            out_ert.append(chunk_out)
        return out_ert

    def _retire_undelivered_pending_on_completed_turn(
        self,
        attempt: _RobinAttemptContext,
        reason: str,
    ) -> int:
        if (
            not attempt.decoder.is_completed
            or attempt.run.cancellation_state != "NONE"
            or attempt.actor.unplanned_no_progress_failed
            or attempt.upstream_failed
            or not attempt.decoder.pending_tool_calls
            or self._handoff_ready(attempt)
        ):
            return 0
        if any(
            str(tc.get("id") or "").strip() in attempt.delivered_tool_ids
            for tc in attempt.decoder.pending_tool_calls
            if isinstance(tc, dict)
        ):
            return 0
        retired_count = 0
        for tc in list(attempt.decoder.pending_tool_calls):
            if not isinstance(tc, dict):
                continue
            tid = str(tc.get("id") or "").strip()
            if not tid or tid in attempt.delivered_tool_ids:
                continue
            if attempt.actor._retire_pending_tool_call(
                tid,
                reason=reason,
                terminal_status="ABORTED",
                settle_relay=True,
            ):
                retired_count += 1
        return retired_count

    def _make_progress_reminder_chunk(
        self,
        state: _StreamLoopState,
        notice_info: dict[str, object] | None = None,
    ) -> dict[str, object]:
        return _robin_make_progress_reminder_chunk(
            notice_info,
            completion_id=state.completion_id,
            created_ts=state.created_ts,
            model=state.spec.public_id,
            fallback_elapsed_s=time.monotonic() - state.last_visible_progress_monotonic,
        )

    @staticmethod
    def _is_progress_reminder_chunk(chunk_obj: dict[str, object]) -> bool:
        return _robin_is_progress_reminder_chunk(chunk_obj)

    @staticmethod
    def _is_attribution_banner_chunk(chunk_obj: dict[str, object]) -> bool:
        choices = chunk_obj.get("choices")
        if (
            not isinstance(choices, list)
            or not choices
            or not isinstance(choices[0], dict)
        ):
            return False
        delta = choices[0].get("delta")
        if not isinstance(delta, dict):
            return False
        r_txt = str(delta.get("reasoning_content") or "")
        if not r_txt:
            return False
        r_check = r_txt.lstrip()
        if r_check.startswith("---"):
            r_check = r_check[3:].lstrip()
        return bool(_GEMINI_ATTRIBUTION_BANNER_RE.match(r_check))

    def _order_attribution_before_reminders(
        self,
        state: _StreamLoopState,
        attempt: _RobinAttemptContext,
        pre_chunks: Sequence[dict[str, object]],
        cur_chunks: Sequence[dict[str, object]],
        *,
        ensure_for_reminder: bool = False,
    ) -> list[dict[str, object]]:
        has_reminder = ensure_for_reminder or any(
            self._is_progress_reminder_chunk(c) for c in pre_chunks
        )
        combined: list[dict[str, object]] = [*pre_chunks, *cur_chunks]
        if (
            has_reminder
            and not state.is_auxiliary_req
            and not attempt.flush_cached_actor_only
        ):
            if (
                not attempt.decoder.model_attribution_emitted
                and attempt.decoder.run.attribution
            ):
                attr_chunks = attempt.decoder._maybe_emit_model_attribution_chunk()
                if attr_chunks:
                    return [*attr_chunks, *combined]
            for idx_c, c_obj in enumerate(combined):
                if self._is_attribution_banner_chunk(c_obj):
                    if idx_c > 0:
                        attr_moved = combined.pop(idx_c)
                        first_choices = combined[0].get("choices")
                        attr_choices = attr_moved.get("choices")
                        if (
                            isinstance(first_choices, list)
                            and isinstance(attr_choices, list)
                            and first_choices
                            and attr_choices
                            and isinstance(first_choices[0], dict)
                            and isinstance(attr_choices[0], dict)
                        ):
                            f_delta = first_choices[0].get("delta")
                            a_delta = attr_choices[0].get("delta")
                            if (
                                isinstance(f_delta, dict)
                                and isinstance(a_delta, dict)
                                and "role" in f_delta
                                and "role" not in a_delta
                            ):
                                a_delta["role"] = f_delta.pop("role")
                        combined.insert(0, attr_moved)
                    break
        return combined

    def _buffer_pre_id_reminder(
        self,
        attempt: _RobinAttemptContext,
        reminder_chunk: dict[str, object],
    ) -> None:
        """Replace any existing buffered pre-identity reminder in-place so at most 1 reminder is queued."""
        for idx_p, existing_c in enumerate(attempt.pending_pre_id_chunks):
            if self._is_progress_reminder_chunk(existing_c):
                attempt.pending_pre_id_chunks[idx_p] = reminder_chunk
                return
        attempt.pending_pre_id_chunks.append(reminder_chunk)

    def _fail_pre_identity_timeout(
        self,
        state: _StreamLoopState,
        attempt: _RobinAttemptContext,
        now_ts: float,
    ) -> None:
        attempt.pre_identity_timed_out = True
        attempt.upstream_failed = True
        attempt.upstream_error_msg = (
            f"Timed out after {round(now_ts - state.attempt_started_monotonic, 1)}s "
            "waiting for upstream Robin request identity"
        )
        attempt.pending_pre_id_chunks.clear()
        attempt.run.execution_state = "TERMINAL"
        attempt.run.outcome_state = "FAILED"
        attempt.run.attachment_state = "CLOSED"
        attempt.run.finalization_state = "CLOSED"
        _m_ve_gemini_common_store.get_dsh_store().save_run(attempt.run)

    @staticmethod
    async def _handle_pq_decode_error(
        attempt: _RobinAttemptContext,
        pq_exc: GeminiStreamError,
    ) -> tuple[str, list[dict[str, object]]]:
        _actor = attempt.actor
        _decoder = attempt.decoder
        _run = attempt.run
        fault_d = _robin_classify_pq_fault(pq_exc)
        ctx_d = _actor._build_pq_run_context(attempt=0, elapsed_recovery_s=0.0)
        plan_d = _robin_plan_pq_recovery(fault_d, ctx_d)
        if plan_d.action in (
            "RESUME_WITH_BACKOFF",
            "RECONCILE_THEN_RESUME",
        ):
            if _actor.request_pq_recovery(fault_d):
                _actor._log_pq_recovery_decision(
                    fault_d,
                    ctx_d,
                    plan_d,
                    outcome="requested_driver_recovery",
                )
                return "continue", []
            t_r0 = time.monotonic()
            rec_d: list[dict[str, object]] = []
            if _decoder.conversation_id and _decoder.request_id:
                await _actor._ensure_fresh_access_token()
                rec_d = list(
                    await _robin_reconcile_via_list_turns(
                        _actor.http_session,
                        _actor.access_token,
                        _decoder.conversation_id,
                        _decoder.request_id,
                        _decoder,
                        device_id=_actor.device_id,
                        server_token=_actor.server_token,
                        timeout_s=plan_d.reconcile_timeout_s,
                    )
                )
            rec_ms = (time.monotonic() - t_r0) * 1000.0
            if _decoder.is_completed:
                _actor._log_pq_recovery_decision(
                    fault_d,
                    ctx_d,
                    plan_d,
                    outcome="inplace_reconciled",
                    reconcile_ms=rec_ms,
                )
                return "completed", rec_d
            _actor._log_pq_recovery_decision(
                fault_d,
                ctx_d,
                plan_d,
                outcome="inplace_failed",
                reconcile_ms=rec_ms,
            )
            attempt.upstream_failed = True
            attempt.upstream_error_msg = str(pq_exc) or "Gemini stream error"
            _run.execution_state = "TERMINAL"
            _run.outcome_state = "FAILED"
            _run.attachment_state = "CLOSED"
            _run.finalization_state = "CLOSED"
            _m_ve_gemini_common_store.get_dsh_store().save_run(_run)
            return "fail", rec_d
        if (
            plan_d.action == "RECONCILE_THEN_FAIL"
            and _decoder.conversation_id
            and _decoder.request_id
        ):
            t_r0 = time.monotonic()
            await _actor._ensure_fresh_access_token()
            rec_d = list(
                await _robin_reconcile_via_list_turns(
                    _actor.http_session,
                    _actor.access_token,
                    _decoder.conversation_id,
                    _decoder.request_id,
                    _decoder,
                    device_id=_actor.device_id,
                    server_token=_actor.server_token,
                    timeout_s=plan_d.reconcile_timeout_s,
                )
            )
            rec_ms = (time.monotonic() - t_r0) * 1000.0
            if _decoder.is_completed:
                _actor._log_pq_recovery_decision(
                    fault_d,
                    ctx_d,
                    plan_d,
                    outcome="finish_from_remote",
                    reconcile_ms=rec_ms,
                )
                return "completed", rec_d
            _actor._log_pq_recovery_decision(
                fault_d,
                ctx_d,
                plan_d,
                outcome="failed_after_reconcile",
                reconcile_ms=rec_ms,
            )
            attempt.upstream_failed = True
            attempt.upstream_error_msg = str(pq_exc) or "Gemini stream error"
            _run.execution_state = "TERMINAL"
            _run.outcome_state = "FAILED"
            _run.attachment_state = "CLOSED"
            _run.finalization_state = "CLOSED"
            _m_ve_gemini_common_store.get_dsh_store().save_run(_run)
            return "fail", rec_d
        _actor._log_pq_recovery_decision(
            fault_d,
            ctx_d,
            plan_d,
            outcome="terminal_fail",
        )
        attempt.upstream_failed = True
        attempt.upstream_error_msg = str(pq_exc) or "Gemini stream error"
        _run.execution_state = "TERMINAL"
        _run.outcome_state = "FAILED"
        _run.attachment_state = "CLOSED"
        _run.finalization_state = "CLOSED"
        _m_ve_gemini_common_store.get_dsh_store().save_run(_run)
        return "fail", []

    async def _poll_robin_mux_event(
        self,
        state: _StreamLoopState,
        attempt: _RobinAttemptContext,
    ) -> AsyncGenerator[bytes, None]:
        actor = attempt.actor
        decoder = attempt.decoder
        flush_cached_actor_only = attempt.flush_cached_actor_only
        mux_q = actor.mux_queue
        usage_abort_ev = getattr(attempt.run, "usage_abort_event", None)
        kind: str = ""
        item: object = None
        while True:
            if usage_abort_ev is not None and usage_abort_ev.is_set():
                abort_msg = (
                    str(getattr(attempt.run, "usage_abort_reason", "") or "").strip()
                    or "Robin usage quota exhausted (100%); aborting newly opened turn."
                )
                abort_code = (
                    "robin_usage_limit_safe_zone"
                    if (
                        "safe zone" in abort_msg.lower()
                        and "100%" not in abort_msg
                        and "exhausted" not in abort_msg.lower()
                    )
                    else "robin_usage_limit_exhausted"
                )
                self._log_usage_safe_zone_blocked(
                    session_id=attempt.session_id,
                    site="sse_poll_entry",
                    account_key=str(
                        getattr(attempt.run, "usage_account_key", "")
                        or getattr(attempt.run, "principal_id", "")
                        or ""
                    ),
                    code=abort_code,
                    reason=abort_msg,
                )
                err_payload: dict[str, dict[str, str]] = {
                    "error": {
                        "message": abort_msg,
                        "type": "gemini_upstream_error",
                        "code": abort_code,
                    }
                }
                yield f"data: {json.dumps(err_payload, ensure_ascii=False)}\n\n".encode(
                    "utf-8"
                )
                yield b"data: [DONE]\n\n"
                state.event_loop_break = True
                return
            if state.request is not None and hasattr(state.request, "is_disconnected"):
                try:
                    if await state.request.is_disconnected():
                        attempt.client_disconnected = True
                        if not attempt.cancel_trigger:
                            attempt.cancel_trigger = "client_disconnected"
                        _gemini_debug_log_event(
                            attempt.session_id,
                            "robin_client_disconnected",
                            {
                                "stage": "poll_mux_event",
                                "run_id": attempt.run.run_id,
                                "conv_id": attempt.run.conversation_id
                                or attempt.decoder.conversation_id,
                                "req_id": attempt.run.request_id
                                or attempt.decoder.request_id,
                            },
                        )
                        break
                except Exception:
                    pass
            now_before_get = time.monotonic()
            cur_get_timeout = state.poll_wait_timeout
            if (
                not state.is_auxiliary_req
                and not flush_cached_actor_only
                and not self._attempt_has_remote_id(attempt)
            ):
                rem_pre_id = self._remaining_pre_identity_timeout(
                    state, attempt, now_before_get
                )
                if rem_pre_id <= 0:
                    self._fail_pre_identity_timeout(state, attempt, now_before_get)
                    break
                cur_get_timeout = min(cur_get_timeout, rem_pre_id)
            try:
                if usage_abort_ev is None:
                    kind, item = await asyncio.wait_for(
                        mux_q.get(), timeout=cur_get_timeout
                    )
                    break
                get_task: asyncio.Task[tuple[str, object]] = asyncio.create_task(
                    mux_q.get()
                )
                abort_task: asyncio.Task[bool] = asyncio.create_task(
                    usage_abort_ev.wait()
                )
                done_tasks: set[
                    asyncio.Task[tuple[str, object]] | asyncio.Task[bool]
                ] = set()
                try:
                    done_tasks, _ = await asyncio.wait(
                        {get_task, abort_task},
                        timeout=cur_get_timeout,
                        return_when=asyncio.FIRST_COMPLETED,
                    )
                finally:
                    for pending_t in (get_task, abort_task):
                        if not pending_t.done():
                            pending_t.cancel()
                    await asyncio.gather(get_task, abort_task, return_exceptions=True)
                if abort_task in done_tasks or usage_abort_ev.is_set():
                    abort_msg = (
                        str(
                            getattr(attempt.run, "usage_abort_reason", "") or ""
                        ).strip()
                        or "Robin usage quota exhausted (100%); aborting newly opened turn."
                    )
                    abort_code = (
                        "robin_usage_limit_safe_zone"
                        if (
                            "safe zone" in abort_msg.lower()
                            and "100%" not in abort_msg
                            and "exhausted" not in abort_msg.lower()
                        )
                        else "robin_usage_limit_exhausted"
                    )
                    self._log_usage_safe_zone_blocked(
                        session_id=attempt.session_id,
                        site="sse_poll_wait",
                        account_key=str(
                            getattr(attempt.run, "usage_account_key", "")
                            or getattr(attempt.run, "principal_id", "")
                            or ""
                        ),
                        code=abort_code,
                        reason=abort_msg,
                    )
                    err_payload = {
                        "error": {
                            "message": abort_msg,
                            "type": "gemini_upstream_error",
                            "code": abort_code,
                        }
                    }
                    yield f"data: {json.dumps(err_payload, ensure_ascii=False)}\n\n".encode(
                        "utf-8"
                    )
                    yield b"data: [DONE]\n\n"
                    state.event_loop_break = True
                    return
                if get_task in done_tasks:
                    kind, item = get_task.result()
                    break
                raise asyncio.TimeoutError()
            except asyncio.TimeoutError:
                now_mono = time.monotonic()
                if (
                    not state.is_auxiliary_req
                    and not flush_cached_actor_only
                    and not self._attempt_has_remote_id(attempt)
                    and self._remaining_pre_identity_timeout(state, attempt, now_mono)
                    <= 0
                ):
                    self._fail_pre_identity_timeout(state, attempt, now_mono)
                    break
                if (
                    state.is_auxiliary_req
                    and not flush_cached_actor_only
                    and not decoder.is_completed
                    and (now_mono - state.last_sse_yield_monotonic)
                    >= state.idle_reminder_interval
                ):
                    state.last_sse_yield_monotonic = now_mono
                    yield b": keepalive\n\n"
                    continue
                if (
                    not state.is_auxiliary_req
                    and not flush_cached_actor_only
                    and not decoder.is_completed
                    and (now_mono - state.last_sse_yield_monotonic)
                    >= state.idle_reminder_interval
                ):
                    reminder_chunk = self._make_progress_reminder_chunk(
                        state,
                        {
                            "reason": "sse_idle_keepalive",
                            "idle_seconds": round(
                                now_mono - state.last_visible_progress_monotonic,
                                1,
                            ),
                        },
                    )
                    state.last_sse_yield_monotonic = now_mono
                    if (
                        attempt.leading_sep_chunk is not None
                        and not self._attempt_has_remote_id(attempt)
                    ):
                        self._buffer_pre_id_reminder(attempt, reminder_chunk)
                        continue
                    if attempt.leading_sep_chunk is not None:
                        sep_to_emit = attempt.leading_sep_chunk
                        attempt.leading_sep_chunk = None
                        yield f"data: {json.dumps(sep_to_emit, ensure_ascii=False)}\n\n".encode(
                            "utf-8"
                        )
                    to_emit_rem = self._order_attribution_before_reminders(
                        state,
                        attempt,
                        attempt.pending_pre_id_chunks,
                        [reminder_chunk],
                        ensure_for_reminder=True,
                    )
                    attempt.pending_pre_id_chunks.clear()
                    for rem_c in to_emit_rem:
                        if not self._is_progress_reminder_chunk(rem_c):
                            self._record_delivered(state, attempt, rem_c)
                        yield f"data: {json.dumps(rem_c, ensure_ascii=False)}\n\n".encode(
                            "utf-8"
                        )
                continue
        if attempt.client_disconnected or attempt.upstream_failed:
            state.event_loop_break = True
            return
        state.polled_kind = kind
        state.polled_item = item

    async def _handle_mux_pq_event(
        self,
        state: _StreamLoopState,
        attempt: _RobinAttemptContext,
        item: object,
    ) -> AsyncGenerator[bytes, None]:
        actor = attempt.actor
        decoder = attempt.decoder
        run = attempt.run
        flush_cached_actor_only = attempt.flush_cached_actor_only
        mux_q = actor.mux_queue
        assert isinstance(item, bytes)
        pre_scan_has_err = self._pre_scan_pq_bytes(state, attempt, item)
        if (
            not pre_scan_has_err
            and self._attempt_has_remote_id(attempt)
            and attempt.leading_sep_chunk is not None
        ):
            sep_to_emit = attempt.leading_sep_chunk
            attempt.leading_sep_chunk = None
            state.last_sse_yield_monotonic = time.monotonic()
            state.last_visible_progress_monotonic = state.last_sse_yield_monotonic
            yield f"data: {json.dumps(sep_to_emit, ensure_ascii=False)}\n\n".encode(
                "utf-8"
            )
        try:
            chunks = decoder.feed_bytes(item)
        except GeminiStreamError as pq_decode_exc:
            (
                dec_action,
                dec_rec_chunks,
            ) = await self._handle_pq_decode_error(attempt, pq_decode_exc)
            for chunk_dict in dec_rec_chunks:
                self._record_delivered(state, attempt, chunk_dict)
                state.last_sse_yield_monotonic = time.monotonic()
                state.last_visible_progress_monotonic = state.last_sse_yield_monotonic
                yield f"data: {json.dumps(chunk_dict, ensure_ascii=False)}\n\n".encode(
                    "utf-8"
                )
            if dec_action == "continue":
                return
            if dec_action == "completed":
                attempt.normal_completion_or_handoff = True
            state.event_loop_break = True
            return
        actor.conversation_id = decoder.conversation_id
        actor.request_id = decoder.request_id
        actor.response_id = decoder.response_id
        actor.op_id = decoder.op_id
        if (
            run.conversation_id
            and run.request_id
            and run.identity_ready_event is not None
        ):
            run.identity_ready_event.set()
        self._store_attempt_provisional(state, attempt)
        if (
            decoder.conversation_id
            and not flush_cached_actor_only
            and not actor._is_ert_closing()
        ):
            await actor.ensure_ert_and_presence(decoder.conversation_id)
        if (
            decoder.pending_ert_outbound_frames
            and not flush_cached_actor_only
            and not actor._is_ert_closing()
        ):
            await actor.flush_pending_ert_outbound()
        if attempt.leading_sep_chunk is not None:
            if self._attempt_has_remote_id(attempt):
                sep_to_emit = attempt.leading_sep_chunk
                attempt.leading_sep_chunk = None
                state.last_sse_yield_monotonic = time.monotonic()
                state.last_visible_progress_monotonic = state.last_sse_yield_monotonic
                yield f"data: {json.dumps(sep_to_emit, ensure_ascii=False)}\n\n".encode(
                    "utf-8"
                )
            else:
                # Hold both `leading_sep_chunk` and any pre-identity `chunks`
                # until `(conversation_id, request_id)` is bound.
                if chunks:
                    attempt.pending_pre_id_chunks.extend(chunks)
                now_after_pq = time.monotonic()
                if (
                    not state.is_auxiliary_req
                    and not flush_cached_actor_only
                    and self._remaining_pre_identity_timeout(
                        state, attempt, now_after_pq
                    )
                    <= 0
                ):
                    self._fail_pre_identity_timeout(state, attempt, now_after_pq)
                    state.event_loop_break = True
                    return
                return
        if attempt.pending_pre_id_chunks:
            chunks = self._order_attribution_before_reminders(
                state,
                attempt,
                attempt.pending_pre_id_chunks,
                chunks,
            )
            attempt.pending_pre_id_chunks.clear()
        for chunk_dict in chunks:
            if not self._is_progress_reminder_chunk(chunk_dict):
                self._record_delivered(state, attempt, chunk_dict)
            state.last_sse_yield_monotonic = time.monotonic()
            state.last_visible_progress_monotonic = state.last_sse_yield_monotonic
            yield f"data: {json.dumps(chunk_dict, ensure_ascii=False)}\n\n".encode(
                "utf-8"
            )
        if self._handoff_ready(attempt):
            attempt.normal_completion_or_handoff = True
            state.event_loop_break = True
            return
        if (
            not flush_cached_actor_only
            and mux_q.empty()
            and attempt.leading_sep_chunk is None
            and decoder.is_completed
            and decoder.eod
            and decoder.pending_tool_calls
            and not self._handoff_ready(attempt)
        ):
            self._retire_undelivered_pending_on_completed_turn(
                attempt, "turn_completed_stale_tool"
            )
        if (
            not flush_cached_actor_only
            and mux_q.empty()
            and attempt.leading_sep_chunk is None
            and decoder.is_completed
            and decoder.eod
            and not decoder.pending_tool_calls
        ):
            attempt.normal_completion_or_handoff = True
            state.event_loop_break = True
            return

    async def _handle_mux_pq_progress_notice(
        self,
        state: _StreamLoopState,
        attempt: _RobinAttemptContext,
        item: object,
    ) -> AsyncGenerator[bytes, None]:
        flush_cached_actor_only = attempt.flush_cached_actor_only
        if not state.is_auxiliary_req and not flush_cached_actor_only:
            notice_dict = item if isinstance(item, dict) else {}
            reminder_chunk = self._make_progress_reminder_chunk(state, notice_dict)
            state.last_sse_yield_monotonic = time.monotonic()
            if (
                attempt.leading_sep_chunk is not None
                and not self._attempt_has_remote_id(attempt)
            ):
                self._buffer_pre_id_reminder(attempt, reminder_chunk)
            else:
                if attempt.leading_sep_chunk is not None:
                    sep_to_emit = attempt.leading_sep_chunk
                    attempt.leading_sep_chunk = None
                    yield f"data: {json.dumps(sep_to_emit, ensure_ascii=False)}\n\n".encode(
                        "utf-8"
                    )
                to_emit_notice = self._order_attribution_before_reminders(
                    state,
                    attempt,
                    attempt.pending_pre_id_chunks,
                    [reminder_chunk],
                    ensure_for_reminder=True,
                )
                attempt.pending_pre_id_chunks.clear()
                for rem_c in to_emit_notice:
                    if not self._is_progress_reminder_chunk(rem_c):
                        self._record_delivered(state, attempt, rem_c)
                    yield f"data: {json.dumps(rem_c, ensure_ascii=False)}\n\n".encode(
                        "utf-8"
                    )

    async def _handle_mux_ert_chunks(
        self,
        state: _StreamLoopState,
        attempt: _RobinAttemptContext,
        item: object,
    ) -> AsyncGenerator[bytes, None]:
        actor = attempt.actor
        decoder = attempt.decoder
        run = attempt.run
        flush_cached_actor_only = attempt.flush_cached_actor_only
        mux_q = actor.mux_queue
        prepared_ert = self._prepare_ert_chunk_list(
            state, attempt, item if isinstance(item, list) else []
        )
        if attempt.leading_sep_chunk is not None:
            if self._attempt_has_remote_id(attempt):
                sep_to_emit = attempt.leading_sep_chunk
                attempt.leading_sep_chunk = None
                state.last_sse_yield_monotonic = time.monotonic()
                state.last_visible_progress_monotonic = state.last_sse_yield_monotonic
                yield f"data: {json.dumps(sep_to_emit, ensure_ascii=False)}\n\n".encode(
                    "utf-8"
                )
            elif prepared_ert:
                attempt.pending_pre_id_chunks.extend(prepared_ert)
                prepared_ert = []
        if attempt.leading_sep_chunk is None:
            if attempt.pending_pre_id_chunks:
                prepared_ert = self._order_attribution_before_reminders(
                    state,
                    attempt,
                    attempt.pending_pre_id_chunks,
                    prepared_ert,
                )
                attempt.pending_pre_id_chunks.clear()
            for chunk_dict in prepared_ert:
                if not self._is_progress_reminder_chunk(chunk_dict):
                    self._record_delivered(state, attempt, chunk_dict)
                state.last_sse_yield_monotonic = time.monotonic()
                state.last_visible_progress_monotonic = state.last_sse_yield_monotonic
                yield f"data: {json.dumps(chunk_dict, ensure_ascii=False)}\n\n".encode(
                    "utf-8"
                )
        if isinstance(
            actor.response, (_RobinHTTP2Response, _RobinMuxResponse)
        ) and not (
            flush_cached_actor_only
            and (actor.pq_pump_task is None or actor.pq_pump_task.done())
        ):
            coalesce_ms = (
                max(_m_ve_core_config.GEMINI_WEB_ERT_COALESCE_WINDOW_MS, 200)
                if (run.relay_mode or bool(decoder._relay_pending_tool_calls()))
                else _m_ve_core_config.GEMINI_WEB_ERT_COALESCE_WINDOW_MS
            )
            coalesce_sec = max(0.0, float(coalesce_ms) / 1000.0)
            coalesce_deadline = time.monotonic() + coalesce_sec
            usage_abort_ev_coal = getattr(attempt.run, "usage_abort_event", None)
            while True:
                now_coal = time.monotonic()
                rem_wait = coalesce_deadline - now_coal
                if (
                    not state.is_auxiliary_req
                    and not flush_cached_actor_only
                    and not self._attempt_has_remote_id(attempt)
                ):
                    rem_pre_id_coal = self._remaining_pre_identity_timeout(
                        state, attempt, now_coal
                    )
                    if rem_pre_id_coal <= 0:
                        self._fail_pre_identity_timeout(state, attempt, now_coal)
                        break
                    rem_wait = min(rem_wait, rem_pre_id_coal)
                if rem_wait <= 0:
                    break
                if usage_abort_ev_coal is not None:
                    if usage_abort_ev_coal.is_set():
                        break
                    get_task = asyncio.create_task(mux_q.get())
                    abort_task = asyncio.create_task(usage_abort_ev_coal.wait())
                    try:
                        done_tasks, _ = await asyncio.wait(
                            {get_task, abort_task},
                            timeout=rem_wait,
                            return_when=asyncio.FIRST_COMPLETED,
                        )
                    finally:
                        for t_pending in (get_task, abort_task):
                            if not t_pending.done():
                                t_pending.cancel()
                        await asyncio.gather(
                            get_task, abort_task, return_exceptions=True
                        )
                    if abort_task in done_tasks or usage_abort_ev_coal.is_set():
                        break
                    if not done_tasks:
                        now_coal_to = time.monotonic()
                        if (
                            not state.is_auxiliary_req
                            and not flush_cached_actor_only
                            and not self._attempt_has_remote_id(attempt)
                            and self._remaining_pre_identity_timeout(
                                state, attempt, now_coal_to
                            )
                            <= 0
                        ):
                            self._fail_pre_identity_timeout(state, attempt, now_coal_to)
                        break
                    nxt_kind, nxt_item = get_task.result()
                else:
                    try:
                        nxt_kind, nxt_item = await asyncio.wait_for(
                            mux_q.get(), timeout=rem_wait
                        )
                    except asyncio.TimeoutError:
                        now_coal_to = time.monotonic()
                        if (
                            not state.is_auxiliary_req
                            and not flush_cached_actor_only
                            and not self._attempt_has_remote_id(attempt)
                            and self._remaining_pre_identity_timeout(
                                state, attempt, now_coal_to
                            )
                            <= 0
                        ):
                            self._fail_pre_identity_timeout(state, attempt, now_coal_to)
                        break
                if nxt_kind == "ert_chunks":
                    nxt_ert_list = self._prepare_ert_chunk_list(
                        state, attempt, nxt_item
                    )
                    if attempt.leading_sep_chunk is not None:
                        if self._attempt_has_remote_id(attempt):
                            sep_to_emit = attempt.leading_sep_chunk
                            attempt.leading_sep_chunk = None
                            state.last_sse_yield_monotonic = time.monotonic()
                            state.last_visible_progress_monotonic = (
                                state.last_sse_yield_monotonic
                            )
                            yield f"data: {json.dumps(sep_to_emit, ensure_ascii=False)}\n\n".encode(
                                "utf-8"
                            )
                        elif nxt_ert_list:
                            attempt.pending_pre_id_chunks.extend(nxt_ert_list)
                            nxt_ert_list = []
                    if attempt.leading_sep_chunk is None:
                        if attempt.pending_pre_id_chunks:
                            nxt_ert_list = self._order_attribution_before_reminders(
                                state,
                                attempt,
                                attempt.pending_pre_id_chunks,
                                nxt_ert_list,
                            )
                            attempt.pending_pre_id_chunks.clear()
                        for chunk_dict in nxt_ert_list:
                            if not self._is_progress_reminder_chunk(chunk_dict):
                                self._record_delivered(state, attempt, chunk_dict)
                            state.last_sse_yield_monotonic = time.monotonic()
                            state.last_visible_progress_monotonic = (
                                state.last_sse_yield_monotonic
                            )
                            yield f"data: {json.dumps(chunk_dict, ensure_ascii=False)}\n\n".encode(
                                "utf-8"
                            )
                    coalesce_deadline = time.monotonic() + coalesce_sec
                elif nxt_kind == "pq":
                    assert isinstance(nxt_item, bytes)
                    nxt_pre_err = self._pre_scan_pq_bytes(state, attempt, nxt_item)
                    if (
                        not nxt_pre_err
                        and self._attempt_has_remote_id(attempt)
                        and attempt.leading_sep_chunk is not None
                    ):
                        sep_to_emit = attempt.leading_sep_chunk
                        attempt.leading_sep_chunk = None
                        state.last_sse_yield_monotonic = time.monotonic()
                        state.last_visible_progress_monotonic = (
                            state.last_sse_yield_monotonic
                        )
                        yield f"data: {json.dumps(sep_to_emit, ensure_ascii=False)}\n\n".encode(
                            "utf-8"
                        )
                    try:
                        nxt_chunks = decoder.feed_bytes(nxt_item)
                    except GeminiStreamError as pq_decode_exc2:
                        (
                            dec_action2,
                            dec_rec_chunks2,
                        ) = await self._handle_pq_decode_error(attempt, pq_decode_exc2)
                        for chunk_dict in dec_rec_chunks2:
                            self._record_delivered(state, attempt, chunk_dict)
                            state.last_sse_yield_monotonic = time.monotonic()
                            state.last_visible_progress_monotonic = (
                                state.last_sse_yield_monotonic
                            )
                            yield f"data: {json.dumps(chunk_dict, ensure_ascii=False)}\n\n".encode(
                                "utf-8"
                            )
                        if dec_action2 == "continue":
                            continue
                        if dec_action2 == "completed":
                            attempt.normal_completion_or_handoff = True
                        break
                    actor.conversation_id = decoder.conversation_id
                    actor.request_id = decoder.request_id
                    actor.response_id = decoder.response_id
                    actor.op_id = decoder.op_id
                    if (
                        run.conversation_id
                        and run.request_id
                        and run.identity_ready_event is not None
                    ):
                        run.identity_ready_event.set()
                    self._store_attempt_provisional(state, attempt)
                    if (
                        decoder.conversation_id
                        and not flush_cached_actor_only
                        and not actor._is_ert_closing()
                    ):
                        await actor.ensure_ert_and_presence(decoder.conversation_id)
                    if (
                        decoder.pending_ert_outbound_frames
                        and not flush_cached_actor_only
                        and not actor._is_ert_closing()
                    ):
                        await actor.flush_pending_ert_outbound()
                    if attempt.leading_sep_chunk is not None:
                        if self._attempt_has_remote_id(attempt):
                            sep_to_emit = attempt.leading_sep_chunk
                            attempt.leading_sep_chunk = None
                            state.last_sse_yield_monotonic = time.monotonic()
                            state.last_visible_progress_monotonic = (
                                state.last_sse_yield_monotonic
                            )
                            yield f"data: {json.dumps(sep_to_emit, ensure_ascii=False)}\n\n".encode(
                                "utf-8"
                            )
                        elif nxt_chunks:
                            attempt.pending_pre_id_chunks.extend(nxt_chunks)
                            nxt_chunks = []
                    if attempt.leading_sep_chunk is None:
                        if attempt.pending_pre_id_chunks:
                            nxt_chunks = self._order_attribution_before_reminders(
                                state,
                                attempt,
                                attempt.pending_pre_id_chunks,
                                nxt_chunks,
                            )
                            attempt.pending_pre_id_chunks.clear()
                        for chunk_dict in nxt_chunks:
                            if not self._is_progress_reminder_chunk(chunk_dict):
                                self._record_delivered(state, attempt, chunk_dict)
                            state.last_sse_yield_monotonic = time.monotonic()
                            state.last_visible_progress_monotonic = (
                                state.last_sse_yield_monotonic
                            )
                            yield f"data: {json.dumps(chunk_dict, ensure_ascii=False)}\n\n".encode(
                                "utf-8"
                            )
                elif nxt_kind == "pq_rollover":
                    decoder.on_pq_stream_rollover()
                elif nxt_kind == "pq_progress_notice":
                    if not state.is_auxiliary_req and not flush_cached_actor_only:
                        notice_dict = nxt_item if isinstance(nxt_item, dict) else {}
                        reminder_chunk = self._make_progress_reminder_chunk(
                            state, notice_dict
                        )
                        state.last_sse_yield_monotonic = time.monotonic()
                        if (
                            attempt.leading_sep_chunk is not None
                            and not self._attempt_has_remote_id(attempt)
                        ):
                            self._buffer_pre_id_reminder(attempt, reminder_chunk)
                        else:
                            if attempt.leading_sep_chunk is not None:
                                sep_to_emit = attempt.leading_sep_chunk
                                attempt.leading_sep_chunk = None
                                yield f"data: {json.dumps(sep_to_emit, ensure_ascii=False)}\n\n".encode(
                                    "utf-8"
                                )
                            to_emit_coal_notice = (
                                self._order_attribution_before_reminders(
                                    state,
                                    attempt,
                                    attempt.pending_pre_id_chunks,
                                    [reminder_chunk],
                                    ensure_for_reminder=True,
                                )
                            )
                            attempt.pending_pre_id_chunks.clear()
                            for rem_c in to_emit_coal_notice:
                                if not self._is_progress_reminder_chunk(rem_c):
                                    self._record_delivered(state, attempt, rem_c)
                                yield f"data: {json.dumps(rem_c, ensure_ascii=False)}\n\n".encode(
                                    "utf-8"
                                )
                else:
                    mux_q.put_nowait((nxt_kind, nxt_item))
                    break
            if usage_abort_ev_coal is not None and usage_abort_ev_coal.is_set():
                attempt.normal_completion_or_handoff = False
                attempt.upstream_failed = False
                return
            if attempt.upstream_failed or attempt.normal_completion_or_handoff:
                state.event_loop_break = True
                return
        if self._handoff_ready(attempt):
            attempt.normal_completion_or_handoff = True
            state.event_loop_break = True
            return
        if (
            not flush_cached_actor_only
            and mux_q.empty()
            and attempt.leading_sep_chunk is None
            and decoder.is_completed
            and decoder.eod
            and decoder.pending_tool_calls
            and not self._handoff_ready(attempt)
        ):
            self._retire_undelivered_pending_on_completed_turn(
                attempt, "turn_completed_stale_tool"
            )
        if (
            not flush_cached_actor_only
            and mux_q.empty()
            and attempt.leading_sep_chunk is None
            and decoder.is_completed
            and decoder.eod
            and not decoder.pending_tool_calls
        ):
            attempt.normal_completion_or_handoff = True
            state.event_loop_break = True
            return

    async def _handle_mux_pq_err(
        self,
        state: _StreamLoopState,
        attempt: _RobinAttemptContext,
        item: object,
    ) -> AsyncGenerator[bytes, None]:
        actor = attempt.actor
        decoder = attempt.decoder
        run = attempt.run
        fault_err = (
            item.fault
            if isinstance(item, _RobinPqFaultError)
            else _robin_classify_pq_fault(item)
        )
        ctx_err = actor._build_pq_run_context(attempt=0, elapsed_recovery_s=0.0)
        plan_err = _robin_plan_pq_recovery(fault_err, ctx_err)
        is_resume_finished_err = fault_err.kind == "TURN_ALREADY_FINISHED" or getattr(
            actor, "resume_turn_already_finished", False
        )
        is_terminal_no_reconcile = plan_err.action == "FAIL"
        skip_pq_err_reconcile = bool(
            is_terminal_no_reconcile
            or actor.pq_recovery_exhausted
            or (
                fault_err.kind == "TRANSPORT_OR_RPC_TRANSIENT"
                and actor._robin_host_cooldown_remaining_s() > 0.0
            )
        )
        rec_err_timeout = (
            plan_err.reconcile_timeout_s
            if plan_err.reconcile_timeout_s > 0.0
            else actor._effective_reconcile_timeout(pre_rollover=False)
        )
        t_rec_err = time.monotonic()
        if (
            not skip_pq_err_reconcile
            and not decoder.is_completed
            and decoder.conversation_id
            and decoder.request_id
        ):
            await actor._ensure_fresh_access_token()
            rec_chunks = await _robin_reconcile_via_list_turns(
                actor.http_session,
                actor.access_token,
                decoder.conversation_id,
                decoder.request_id,
                decoder,
                device_id=actor.device_id,
                server_token=actor.server_token,
                timeout_s=rec_err_timeout,
            )
            for chunk_dict in rec_chunks:
                self._record_delivered(state, attempt, chunk_dict)
                state.last_sse_yield_monotonic = time.monotonic()
                state.last_visible_progress_monotonic = state.last_sse_yield_monotonic
                yield f"data: {json.dumps(chunk_dict, ensure_ascii=False)}\n\n".encode(
                    "utf-8"
                )
            if not decoder.is_completed and is_resume_finished_err:
                await asyncio.sleep(
                    _m_ve_core_config._ROBIN_SECONDARY_RECONCILE_DELAY_S
                )
                rec_chunks2 = await _robin_reconcile_via_list_turns(
                    actor.http_session,
                    actor.access_token,
                    decoder.conversation_id,
                    decoder.request_id,
                    decoder,
                    device_id=actor.device_id,
                    server_token=actor.server_token,
                    timeout_s=rec_err_timeout,
                )
                for chunk_dict in rec_chunks2:
                    self._record_delivered(state, attempt, chunk_dict)
                    state.last_sse_yield_monotonic = time.monotonic()
                    state.last_visible_progress_monotonic = (
                        state.last_sse_yield_monotonic
                    )
                    yield f"data: {json.dumps(chunk_dict, ensure_ascii=False)}\n\n".encode(
                        "utf-8"
                    )
                if (
                    not decoder.is_completed
                    and not decoder.pending_tool_calls
                    and bool((run.answer_projector.committed_text or "").strip())
                ):
                    decoder.is_completed = True
                    decoder.eod = True
                    run.execution_state = "TERMINAL"
                    run.outcome_state = "SUCCEEDED"
                    run.finalization_state = "CLOSED"
            if decoder.is_completed:
                self._retire_undelivered_pending_on_completed_turn(
                    attempt, "pq_err_reconciled_completed_stale_tool"
                )
                actor._log_pq_recovery_decision(
                    fault_err,
                    ctx_err,
                    plan_err,
                    outcome="finish_from_remote",
                    reconcile_ms=(time.monotonic() - t_rec_err) * 1000.0,
                )
                attempt.normal_completion_or_handoff = True
                state.event_loop_break = True
                return
        if (
            not skip_pq_err_reconcile
            and not attempt.upstream_failed
            and run.cancellation_state == "NONE"
            and not actor.unplanned_no_progress_failed
            and decoder.is_completed
        ):
            self._retire_undelivered_pending_on_completed_turn(
                attempt, "pq_err_completed_stale_tool"
            )
            if not decoder.pending_tool_calls:
                actor._log_pq_recovery_decision(
                    fault_err,
                    ctx_err,
                    plan_err,
                    outcome="already_completed_recovered",
                    reconcile_ms=(time.monotonic() - t_rec_err) * 1000.0,
                )
                attempt.normal_completion_or_handoff = True
                state.event_loop_break = True
                return
        actor._log_pq_recovery_decision(
            fault_err,
            ctx_err,
            plan_err,
            outcome="terminal_fail",
            reconcile_ms=(time.monotonic() - t_rec_err) * 1000.0,
        )
        if (
            not is_terminal_no_reconcile
            and not actor.pq_recovery_exhausted
            and fault_err.kind != "TRANSPORT_OR_RPC_TRANSIENT"
            and decoder.pending_tool_calls
            and not self._handoff_ready(attempt)
        ):
            attempt.incomplete_remote_turn = True
            state.event_loop_break = True
            return
        attempt.upstream_failed = True
        attempt.upstream_error_msg = str(item) or "Gemini stream error"
        attempt.upstream_fault_kind = fault_err.kind
        attempt.upstream_error_code = (
            "pq_transport_recovery_exhausted" if actor.pq_recovery_exhausted else ""
        )
        run.execution_state = "TERMINAL"
        run.outcome_state = "FAILED"
        run.attachment_state = "CLOSED"
        run.finalization_state = "CLOSED"
        _m_ve_gemini_common_store.get_dsh_store().save_run(run)
        state.event_loop_break = True
        return

    async def _handle_mux_pq_eof(
        self,
        state: _StreamLoopState,
        attempt: _RobinAttemptContext,
    ) -> AsyncGenerator[bytes, None]:
        actor = attempt.actor
        decoder = attempt.decoder
        run = attempt.run
        flush_cached_actor_only = attempt.flush_cached_actor_only
        pending_eof_fault = actor.pending_recovery_fault
        actor.pending_recovery_fault = None
        rec_eof_timeout = actor._effective_reconcile_timeout(pre_rollover=False)
        if (
            not actor.unplanned_no_progress_failed
            and not actor.pq_recovery_exhausted
            and not decoder.is_completed
            and not decoder.pending_tool_calls
            and decoder.conversation_id
            and decoder.request_id
        ):
            await actor._ensure_fresh_access_token()
            rec_chunks = await _robin_reconcile_via_list_turns(
                actor.http_session,
                actor.access_token,
                decoder.conversation_id,
                decoder.request_id,
                decoder,
                device_id=actor.device_id,
                server_token=actor.server_token,
                timeout_s=rec_eof_timeout,
            )
            for chunk_dict in rec_chunks:
                self._record_delivered(state, attempt, chunk_dict)
                state.last_sse_yield_monotonic = time.monotonic()
                state.last_visible_progress_monotonic = state.last_sse_yield_monotonic
                yield f"data: {json.dumps(chunk_dict, ensure_ascii=False)}\n\n".encode(
                    "utf-8"
                )
            if not decoder.is_completed and (
                getattr(actor, "resume_turn_already_finished", False)
                or flush_cached_actor_only
            ):
                await asyncio.sleep(
                    _m_ve_core_config._ROBIN_SECONDARY_RECONCILE_DELAY_S
                )
                rec_chunks2 = await _robin_reconcile_via_list_turns(
                    actor.http_session,
                    actor.access_token,
                    decoder.conversation_id,
                    decoder.request_id,
                    decoder,
                    device_id=actor.device_id,
                    server_token=actor.server_token,
                    timeout_s=rec_eof_timeout,
                )
                for chunk_dict in rec_chunks2:
                    self._record_delivered(state, attempt, chunk_dict)
                    state.last_sse_yield_monotonic = time.monotonic()
                    state.last_visible_progress_monotonic = (
                        state.last_sse_yield_monotonic
                    )
                    yield f"data: {json.dumps(chunk_dict, ensure_ascii=False)}\n\n".encode(
                        "utf-8"
                    )
                if (
                    not decoder.is_completed
                    and not decoder.pending_tool_calls
                    and (
                        flush_cached_actor_only
                        or bool((run.answer_projector.committed_text or "").strip())
                    )
                ):
                    decoder.is_completed = True
                    decoder.eod = True
                    run.execution_state = "TERMINAL"
                    run.outcome_state = "SUCCEEDED"
                    run.finalization_state = "CLOSED"
        if pending_eof_fault is not None and not decoder.is_completed:
            eof_ctx = actor._build_pq_run_context(attempt=0, elapsed_recovery_s=0.0)
            eof_plan = _robin_plan_pq_recovery(pending_eof_fault, eof_ctx)
            actor._log_pq_recovery_decision(
                pending_eof_fault,
                eof_ctx,
                eof_plan,
                outcome="pq_eof_pending_fault_failed",
            )
            attempt.upstream_failed = True
            attempt.upstream_error_msg = (
                pending_eof_fault.raw_message or "Gemini stream error"
            )
            run.execution_state = "TERMINAL"
            run.outcome_state = "FAILED"
            run.attachment_state = "CLOSED"
            run.finalization_state = "CLOSED"
            _m_ve_gemini_common_store.get_dsh_store().save_run(run)
            state.event_loop_break = True
            return
        if actor.unplanned_no_progress_failed:
            attempt.incomplete_remote_turn = True
            state.event_loop_break = True
            return
        if (
            decoder.is_completed
            and decoder.pending_tool_calls
            and not self._handoff_ready(attempt)
        ):
            self._retire_undelivered_pending_on_completed_turn(
                attempt, "pq_eof_completed_stale_tool"
            )
        if decoder.pending_tool_calls and not self._handoff_ready(attempt):
            attempt.incomplete_remote_turn = True
            state.event_loop_break = True
            return
        if not decoder.is_completed and not decoder.pending_tool_calls:
            attempt.incomplete_remote_turn = True
            state.event_loop_break = True
            return
        if (
            flush_cached_actor_only
            and decoder.is_completed
            and run.cancellation_state == "NONE"
            and not attempt.client_disconnected
            and not state.is_auxiliary_req
            and not decoder.pending_tool_calls
            and not decoder.pure_action_card_only
            and state.attempt_yielded_answer_chars == 0
            and state.attempt_yielded_tool_calls == 0
        ):
            full_committed = (
                decoder.emitted_answer_text
                or _robin_strip_action_card_markers(
                    run.answer_projector.committed_text
                )[0]
                or ""
            )
            delivered_off = max(0, int(run.last_sse_delivered_answer_len or 0))
            undelivered_suffix = full_committed[delivered_off:]
            has_chained_followup = bool(
                run.pending_chained_followup_texts
                or run.pending_chained_followup_attachments
                or state.tail_human_user_texts
                or state.tail_human_attachments
            )
            if undelivered_suffix.strip():
                if attempt.leading_sep_chunk is not None:
                    sep_to_emit = attempt.leading_sep_chunk
                    attempt.leading_sep_chunk = None
                    yield f"data: {json.dumps(sep_to_emit, ensure_ascii=False)}\n\n".encode(
                        "utf-8"
                    )
                for attr_chunk in decoder._maybe_emit_model_attribution_chunk():
                    self._record_delivered(state, attempt, attr_chunk)
                    yield f"data: {json.dumps(attr_chunk, ensure_ascii=False)}\n\n".encode(
                        "utf-8"
                    )
                suffix_chunk = decoder._make_chunk({"content": undelivered_suffix})
                self._record_delivered(state, attempt, suffix_chunk)
                state.last_sse_yield_monotonic = time.monotonic()
                state.last_visible_progress_monotonic = state.last_sse_yield_monotonic
                yield f"data: {json.dumps(suffix_chunk, ensure_ascii=False)}\n\n".encode(
                    "utf-8"
                )
            elif not has_chained_followup:
                fallback_txt = (
                    "远端模型在等待工具结果期间已结束本轮响应，未返回额外正文。"
                )
                if attempt.leading_sep_chunk is not None:
                    sep_to_emit = attempt.leading_sep_chunk
                    attempt.leading_sep_chunk = None
                    yield f"data: {json.dumps(sep_to_emit, ensure_ascii=False)}\n\n".encode(
                        "utf-8"
                    )
                for attr_chunk in decoder._maybe_emit_model_attribution_chunk():
                    self._record_delivered(state, attempt, attr_chunk)
                    yield f"data: {json.dumps(attr_chunk, ensure_ascii=False)}\n\n".encode(
                        "utf-8"
                    )
                decoder.emitted_answer_chars += len(fallback_txt)
                decoder.emitted_answer_text += fallback_txt
                fallback_chunk = decoder._make_chunk({"content": fallback_txt})
                self._record_delivered(state, attempt, fallback_chunk)
                state.last_sse_yield_monotonic = time.monotonic()
                state.last_visible_progress_monotonic = state.last_sse_yield_monotonic
                yield f"data: {json.dumps(fallback_chunk, ensure_ascii=False)}\n\n".encode(
                    "utf-8"
                )
        attempt.normal_completion_or_handoff = True
        state.event_loop_break = True
        return

    async def _consume_robin_attempt_events(
        self,
        state: _StreamLoopState,
        attempt: _RobinAttemptContext,
    ) -> AsyncGenerator[bytes, None]:
        actor = attempt.actor
        decoder = attempt.decoder
        run = attempt.run
        flush_cached_actor_only = attempt.flush_cached_actor_only
        mux_q = actor.mux_queue
        if flush_cached_actor_only and (
            actor.pq_pump_task is None or actor.pq_pump_task.done()
        ):
            mux_q.put_nowait(("pq_eof", None))
        else:
            actor.start_pq_driver()
        if decoder.conversation_id and not flush_cached_actor_only:
            await actor.ensure_ert_and_presence(decoder.conversation_id)
        while True:
            state.event_loop_break = False
            state.polled_kind = ""
            state.polled_item = None
            async for out_bytes in self._poll_robin_mux_event(state, attempt):
                yield out_bytes
            if state.event_loop_break:
                break
            kind = state.polled_kind
            item = state.polled_item
            if kind == "pq":
                async for out_bytes in self._handle_mux_pq_event(state, attempt, item):
                    yield out_bytes
            elif kind == "pq_rollover":
                decoder.on_pq_stream_rollover()
                continue
            elif kind == "pq_progress_notice":
                async for out_bytes in self._handle_mux_pq_progress_notice(
                    state, attempt, item
                ):
                    yield out_bytes
            elif kind == "ert_chunks":
                async for out_bytes in self._handle_mux_ert_chunks(
                    state, attempt, item
                ):
                    yield out_bytes
            elif (
                kind == _m_ve_gemini_common_models.GEMINI_ROBIN_INTERNAL_VEH_STEER_EVENT
            ):
                actor.pending_internal_veh_steer = False
                steer_info = item if isinstance(item, dict) else {}
                raw_fallback_ert = steer_info.get("fallback_ert_chunks")
                fallback_ert_chunks: list[dict[str, object]] = (
                    [c for c in raw_fallback_ert if isinstance(c, dict)]
                    if isinstance(raw_fallback_ert, list)
                    else []
                )
                steer_wire_call_id = str(steer_info.get("wire_call_id") or "").strip()
                steer_wire_call_id_present = bool(
                    steer_info.get("wire_call_id_present", True)
                )
                has_wire_call_meta = ("wire_call_id" in steer_info) or (
                    "wire_call_id_present" in steer_info
                )
                steer_ack_sent = False

                def _rollback_veh_steer_count() -> None:
                    run.veh_mention_steer_count = max(
                        0, run.veh_mention_steer_count - 1
                    )

                async def _send_veh_steer_ack(
                    status: str,
                    message: str,
                    *,
                    target_actor: _RobinRunActor | None = None,
                    ert_resp_override: _RobinErtResponseProtocol
                    | _RobinReleasableResponseProtocol
                    | None = None,
                    _wire_id: str = steer_wire_call_id,
                    _wire_id_present: bool = steer_wire_call_id_present,
                    _has_wire_meta: bool = has_wire_call_meta,
                ) -> None:
                    nonlocal steer_ack_sent
                    if steer_ack_sent or not _has_wire_meta:
                        return
                    ack_actor = target_actor if target_actor is not None else actor
                    if ack_actor.ert_flush_lock is None:
                        ack_actor.ert_flush_lock = asyncio.Lock()
                    ert_lock = ack_actor.ert_flush_lock
                    async with ert_lock:
                        if steer_ack_sent:
                            return
                        ert_resp = (
                            ert_resp_override
                            if ert_resp_override is not None
                            else ack_actor.ert_response
                        )
                        is_ert_closing = (
                            bool(
                                ack_actor._ert_closing
                                or ack_actor.pq_recovery_exhausted
                                or ack_actor.run.execution_state == "TERMINAL"
                                or ack_actor.run.cancellation_state != "NONE"
                            )
                            if ert_resp_override is not None
                            else ack_actor._is_ert_closing()
                        )
                        if (
                            ert_resp is None
                            or is_ert_closing
                            or (
                                isinstance(ert_resp, _RobinErtClosableStateProtocol)
                                and ert_resp.is_closed_or_ended
                            )
                            or not isinstance(ert_resp, _RobinGrpcFrameWritableProtocol)
                        ):
                            return
                        ack_frame = _m_ve_gemini_robin_tool_ledger._RobinToolLedger.build_veh_mcp_steer_response_frame(
                            _wire_id,
                            {"status": status, "message": message},
                            wire_call_id_present=_wire_id_present,
                        )
                        try:
                            await asyncio.wait_for(
                                ert_resp.send_grpc_frames([ack_frame]),
                                timeout=ack_actor._effective_ert_io_timeout(),
                            )
                            steer_ack_sent = True
                        except Exception as ack_exc:
                            _gemini_debug_log_event(
                                attempt.session_id,
                                "robin_internal_veh_steer_ack_failed",
                                {
                                    "run_id": ack_actor.run.run_id,
                                    "wire_call_id": _wire_id,
                                    "status": status,
                                    "error": f"{type(ack_exc).__name__}: {ack_exc}"[
                                        :200
                                    ],
                                },
                            )

                steer_conv_id = str(
                    steer_info.get("conv_id")
                    or decoder.conversation_id
                    or actor.conversation_id
                    or run.conversation_id
                    or ""
                ).strip()
                steer_active_req_id = str(
                    steer_info.get("active_req_id")
                    or decoder.request_id
                    or actor.request_id
                    or run.request_id
                    or ""
                ).strip()
                pre_open_failed = False
                deliver_fallback_on_fail = False
                pre_open_err_msg = ""
                steer_query_text = (
                    _m_ve_gemini_common_models.GEMINI_ROBIN_VEH_STEER_PROMPT
                )
                next_opened = None
                next_err = None
                if not (
                    steer_conv_id
                    and steer_active_req_id
                    and not run.superseded_by_steer
                    and not run.steer_pending
                ):
                    _gemini_debug_log_event(
                        attempt.session_id,
                        "robin_internal_veh_steer_skipped",
                        {
                            "run_id": run.run_id,
                            "conv_id": steer_conv_id,
                            "active_req_id": steer_active_req_id,
                            "superseded_by_steer": bool(run.superseded_by_steer),
                            "steer_pending": bool(run.steer_pending),
                        },
                    )
                    _rollback_veh_steer_count()
                    pre_open_failed = True
                    deliver_fallback_on_fail = not (
                        run.superseded_by_steer or run.steer_pending
                    )
                    pre_open_err_msg = "Steer skipped: missing conversation/request identity or run already steering."
                    if not run.superseded_by_steer:
                        await _send_veh_steer_ack(
                            _m_ve_gemini_common_models.GEMINI_ROBIN_VEH_STEER_STATUS_ERROR,
                            pre_open_err_msg,
                        )
                elif not _robin_query_has_active_veh_mention(steer_query_text):
                    _gemini_debug_log_event(
                        attempt.session_id,
                        "robin_internal_veh_steer_mention_missing",
                        {
                            "run_id": run.run_id,
                            "conv_id": steer_conv_id,
                            "active_req_id": steer_active_req_id,
                        },
                    )
                    _rollback_veh_steer_count()
                    pre_open_failed = True
                    deliver_fallback_on_fail = True
                    pre_open_err_msg = (
                        "@VEH MCP Server mention missing from steer prompt."
                    )
                    if not run.superseded_by_steer:
                        await _send_veh_steer_ack(
                            _m_ve_gemini_common_models.GEMINI_ROBIN_VEH_STEER_STATUS_ERROR,
                            pre_open_err_msg,
                        )
                else:
                    next_payload = dict(state.base_payload)
                    for stale_key in (
                        _m_ve_gemini_common_models.GEMINI_ROBIN_STEER_STALE_PAYLOAD_KEYS
                    ):
                        next_payload.pop(stale_key, None)
                    next_payload["_ve_robin_conv_id"] = steer_conv_id
                    next_payload["_ve_robin_steer_active_req_id"] = steer_active_req_id
                    next_payload["_ve_query_text"] = steer_query_text
                    next_payload["_ve_relay_inject_veh_mention"] = False
                    async with _SteerLease(run) as steer_lease:
                        if not steer_lease.acquired:
                            _rollback_veh_steer_count()
                            pre_open_failed = True
                            deliver_fallback_on_fail = False
                            pre_open_err_msg = "Steer skipped: missing conversation/request identity or run already steering."
                        else:
                            try:
                                next_opened, next_err = await self._open_stream(
                                    state.spec, next_payload
                                )
                            except Exception as open_exc:
                                _gemini_debug_log_event(
                                    attempt.session_id,
                                    "robin_internal_veh_steer_open_failed",
                                    {
                                        "run_id": run.run_id,
                                        "conv_id": steer_conv_id,
                                        "active_req_id": steer_active_req_id,
                                        "error": f"{type(open_exc).__name__}: {open_exc}"[
                                            :200
                                        ],
                                    },
                                )
                                _rollback_veh_steer_count()
                                pre_open_failed = True
                                deliver_fallback_on_fail = True
                                pre_open_err_msg = (
                                    "Failed to open @VEH MCP Server steer stream: "
                                    f"{type(open_exc).__name__}: {open_exc}"[:200]
                                )
                            if not pre_open_failed and (
                                next_err is not None
                                or next_opened is None
                                or next_opened.backend != GEMINI_BACKEND_ROBIN
                            ):
                                _gemini_debug_log_event(
                                    attempt.session_id,
                                    "robin_internal_veh_steer_open_failed",
                                    {
                                        "run_id": run.run_id,
                                        "conv_id": steer_conv_id,
                                        "active_req_id": steer_active_req_id,
                                        "status_code": (
                                            next_err.status_code
                                            if next_err is not None
                                            else None
                                        ),
                                        "backend": (
                                            next_opened.backend
                                            if next_opened is not None
                                            else ""
                                        ),
                                    },
                                )
                                await self._aclose_opened_stream(next_opened)
                                _rollback_veh_steer_count()
                                pre_open_failed = True
                                deliver_fallback_on_fail = True
                                pre_open_err_msg = (
                                    "Failed to open @VEH MCP Server steer stream."
                                )
                        if pre_open_failed:
                            if not run.superseded_by_steer:
                                await _send_veh_steer_ack(
                                    _m_ve_gemini_common_models.GEMINI_ROBIN_VEH_STEER_STATUS_ERROR,
                                    pre_open_err_msg
                                    or "Failed to open @VEH MCP Server steer stream.",
                                )
                        else:
                            assert next_opened is not None
                            h_ert_resp: _RobinErtResponseProtocol | None = None
                            registered_next_run: _RobinRunState | None = None
                            relay_rebound_from_old = False
                            next_steer_done_event: asyncio.Event | None = None
                            next_steer_drain_task: asyncio.Task[None] | None = None
                            released_redundant_ert = False
                            steer_handover_committed = False
                            next_attempt_box: list[_RobinAttemptContext] = []
                            try:
                                next_usage_abort_event = asyncio.Event()
                                if (
                                    run.usage_abort_event is not None
                                    and run.usage_abort_event.is_set()
                                ):
                                    next_usage_abort_event.set()
                                next_run = _RobinRunState(
                                    run_id=f"run_{uuid.uuid4().hex[:12]}",
                                    session_key=state.session_key,
                                    client_session_id=attempt.session_id,
                                    principal_id=(
                                        next_opened.credential_id
                                        or state.active_principal
                                    ),
                                    boot_key=state.boot_key,
                                    full_key=state.full_key,
                                    parent_conv_id=steer_conv_id,
                                    conversation_id=steer_conv_id,
                                    connected_folders=self._extract_connected_folders(
                                        next_payload
                                    ),
                                    dsh_sandbox_mode=state.dsh_sandbox_mode,
                                    dsh_approval_policy=state.dsh_approval_policy,
                                    dsh_tools=(
                                        list(state.robin_tools)
                                        if isinstance(state.robin_tools, list)
                                        else []
                                    ),
                                    prompt_context=attempt.prompt_context,
                                    query_text=steer_query_text,
                                    provisional_owner_epoch=run.provisional_owner_epoch,
                                    conv_base_msg_idx=run.conv_base_msg_idx,
                                    synced_turn_count=run.synced_turn_count,
                                    base_context_tokens=run.base_context_tokens,
                                    initial_messages=list(run.initial_messages),
                                    relay_enabled=run.relay_enabled,
                                    veh_mention_steer_count=run.veh_mention_steer_count,
                                    veh_mcp_tools_hash=run.veh_mcp_tools_hash,
                                    opened_mono=run.opened_mono,
                                    usage_account_key=run.usage_account_key,
                                    usage_abort_event=next_usage_abort_event,
                                    usage_abort_reason=run.usage_abort_reason,
                                    submission_state="SENT",
                                    execution_state="RUNNING",
                                    attachment_state="STREAMING",
                                    identity_ready_event=asyncio.Event(),
                                )
                                _m_ve_gemini_robin_state._robin_register_active_run(
                                    next_run
                                )
                                registered_next_run = next_run
                                if (
                                    state.has_robin_tools
                                    and next_run.dsh_tools
                                    and not state.is_auxiliary_req
                                ):
                                    _relay_clear_active_run(run)
                                    _relay_bind_active_run(next_run, None)
                                    relay_rebound_from_old = True
                                next_decoder = _RobinStreamDecoder(
                                    state.completion_id,
                                    state.created_ts,
                                    state.spec.public_id,
                                    run=next_run,
                                    prompt_tokens=decoder.prompt_tokens,
                                    cached_tokens=decoder.cached_tokens,
                                    report_usage=decoder.report_usage,
                                    prior_stream_reasoning=state.stream_emitted_reasoning,
                                )

                                def _on_internal_ert_detached(
                                    detached_resp: _RobinErtResponseProtocol | None,
                                    redundant_released: bool,
                                ) -> None:
                                    nonlocal h_ert_resp, released_redundant_ert
                                    h_ert_resp = detached_resp
                                    released_redundant_ert = redundant_released

                                def _on_internal_actor_built(
                                    built_actor: _RobinRunActor,
                                    *,
                                    _next_decoder: _RobinStreamDecoder = next_decoder,
                                    _next_run: _RobinRunState = next_run,
                                    _steer_conv_id: str = steer_conv_id,
                                    _next_attempt_box: list[
                                        _RobinAttemptContext
                                    ] = next_attempt_box,
                                    _next_opened: _GeminiOpenedStream = next_opened,
                                ) -> None:
                                    built_attempt = _RobinAttemptContext(
                                        attempt_index=attempt.attempt_index + 1,
                                        actor=built_actor,
                                        decoder=_next_decoder,
                                        run=_next_run,
                                        session_id=attempt.session_id,
                                        session_key=state.session_key,
                                        boot_key=state.boot_key,
                                        full_key=state.full_key,
                                        messages=list(attempt.messages),
                                        prompt_context=attempt.prompt_context,
                                        is_auxiliary_req=state.is_auxiliary_req,
                                        is_compaction_req=state.is_compaction_req,
                                        prior_committed_snapshot=attempt.prior_committed_snapshot,
                                        snapshot_owner_epoch=attempt.snapshot_owner_epoch,
                                        needs_snapshot_restore=attempt.needs_snapshot_restore,
                                        provisional_owner_epoch=attempt.provisional_owner_epoch,
                                        provisional_stored=attempt.provisional_stored,
                                        provisional_req_id=attempt.provisional_req_id,
                                        provisional_conv_id=attempt.provisional_conv_id,
                                        superseded_actor=actor,
                                        superseded_conv_id=_steer_conv_id,
                                    )
                                    _next_attempt_box.append(built_attempt)
                                    final_usage_acct = _m_ve_gemini_robin_state._robin_usage_account_key(
                                        _next_opened.credential_id
                                    )
                                    self._reconcile_post_open_usage_guard(
                                        _next_run,
                                        initial_account_key=(
                                            run.usage_account_key or final_usage_acct
                                        ),
                                        final_account_key=final_usage_acct,
                                        opened_mono=_next_run.opened_mono
                                        or time.monotonic(),
                                        is_controlled_turn=not state.is_auxiliary_req,
                                    )
                                    _m_ve_gemini_common_store.get_dsh_store().save_run(
                                        _next_run
                                    )

                                async def _post_handover_send_ok_ack(
                                    built_actor: _RobinRunActor,
                                ) -> None:
                                    await _send_veh_steer_ack(
                                        _m_ve_gemini_common_models.GEMINI_ROBIN_VEH_STEER_STATUS_OK,
                                        "@VEH MCP Server steer message scheduled.",
                                        target_actor=built_actor,
                                    )

                                def _on_internal_steer_committed(
                                    commit_res: _SteerHandoverCommitResult,
                                    *,
                                    _next_attempt_box: list[
                                        _RobinAttemptContext
                                    ] = next_attempt_box,
                                ) -> None:
                                    nonlocal next_steer_done_event
                                    nonlocal next_steer_drain_task
                                    next_steer_done_event = commit_res.steer_done_event
                                    next_steer_drain_task = commit_res.steer_drain_task
                                    built_attempt = _next_attempt_box[-1]
                                    built_attempt.steer_done_event = (
                                        next_steer_done_event
                                    )
                                    built_attempt.steer_drain_task = (
                                        next_steer_drain_task
                                    )
                                    attempt.needs_snapshot_restore = False
                                    attempt.provisional_stored = False
                                    attempt.incomplete_remote_turn = False
                                    attempt.upstream_failed = False
                                    state.next_attempt = built_attempt
                                    state.continue_loop = True
                                    state.event_loop_break = True
                                    attempt.actor_closed = True

                                def _on_internal_lease_committed() -> None:
                                    nonlocal steer_handover_committed
                                    steer_handover_committed = True

                                await self._commit_steer_handover(
                                    superseded_run=run,
                                    superseded_actor=actor,
                                    next_run=next_run,
                                    next_opened=next_opened,
                                    next_decoder=next_decoder,
                                    session_id=attempt.session_id,
                                    session_key=state.session_key,
                                    boot_key=state.boot_key,
                                    full_key=state.full_key,
                                    has_robin_tools=state.has_robin_tools,
                                    is_auxiliary_req=state.is_auxiliary_req,
                                    new_conv_id=steer_conv_id,
                                    steer_lease=steer_lease,
                                    commit_lease_after_post_handover=True,
                                    unconditional_ert_handover=True,
                                    prev_steer_done_event=attempt.steer_done_event,
                                    detach_even_if_opened_has_ert=True,
                                    post_handover_before_drain=_post_handover_send_ok_ack,
                                    on_lease_committed_sync=_on_internal_lease_committed,
                                    on_committed_sync=_on_internal_steer_committed,
                                    on_ert_detached=_on_internal_ert_detached,
                                    on_actor_built=_on_internal_actor_built,
                                )
                            except BaseException as post_ack_exc:
                                if not steer_handover_committed:
                                    _rollback_veh_steer_count()
                                else:
                                    _gemini_debug_log_event(
                                        attempt.session_id,
                                        "robin_internal_veh_steer_post_commit_failed",
                                        {
                                            "run_id": run.run_id,
                                            "wire_call_id": steer_wire_call_id,
                                            "steer_ack_sent": steer_ack_sent,
                                            "error_type": type(post_ack_exc).__name__,
                                            "error": str(post_ack_exc)[:200],
                                        },
                                    )
                                if (
                                    next_steer_drain_task is not None
                                    and not next_steer_drain_task.done()
                                ):
                                    next_steer_drain_task.cancel()
                                if next_steer_done_event is not None:
                                    try:
                                        next_steer_done_event.set()
                                    except Exception:
                                        pass
                                state.next_attempt = None
                                state.continue_loop = False
                                state.event_loop_break = False
                                attempt.actor_closed = False
                                if registered_next_run is not None:
                                    _m_ve_gemini_robin_state._robin_unregister_active_run(
                                        registered_next_run.run_id, record_ended=False
                                    )
                                    _relay_clear_active_run(registered_next_run)
                                if not steer_handover_committed:
                                    steer_lease.revert_commit_to_opening()
                                    if (
                                        relay_rebound_from_old
                                        and not run.superseded_by_steer
                                        and run.execution_state != "TERMINAL"
                                    ):
                                        _relay_bind_active_run(run, actor)
                                else:
                                    steer_lease.mark_committed()
                                try:
                                    if (
                                        next_steer_drain_task is not None
                                        and not next_steer_drain_task.done()
                                    ):
                                        try:
                                            await asyncio.wait_for(
                                                asyncio.gather(
                                                    next_steer_drain_task,
                                                    return_exceptions=True,
                                                ),
                                                timeout=max(
                                                    _m_ve_core_config._ROBIN_PUMP_CANCEL_TIMEOUT_S,
                                                    _m_ve_core_config._ROBIN_ERT_HANDOVER_PUMP_CANCEL_TIMEOUT_S,
                                                ),
                                            )
                                        except (asyncio.TimeoutError, Exception):
                                            pass
                                    if (
                                        not steer_handover_committed
                                        and not steer_ack_sent
                                        and isinstance(post_ack_exc, Exception)
                                    ):
                                        if h_ert_resp is not None:
                                            try:
                                                h_ert_resp.set_write_guard(None)
                                            except AttributeError:
                                                pass
                                        await _send_veh_steer_ack(
                                            _m_ve_gemini_common_models.GEMINI_ROBIN_VEH_STEER_STATUS_ERROR,
                                            (
                                                "@VEH MCP Server steer handover failed: "
                                                f"{type(post_ack_exc).__name__}: {post_ack_exc}"
                                            )[:200],
                                            ert_resp_override=h_ert_resp,
                                        )
                                finally:
                                    try:
                                        await self._release_handover_ert_resp(
                                            h_ert_resp
                                        )
                                    finally:
                                        await self._aclose_opened_stream(
                                            next_opened,
                                            skip_ert_resp=(
                                                next_opened.ert_response
                                                if (
                                                    released_redundant_ert
                                                    or next_opened.ert_response
                                                    is h_ert_resp
                                                )
                                                else None
                                            ),
                                        )
                                raise

                if pre_open_failed:
                    if attempt.actor_closed:
                        state.event_loop_break = True
                        break
                    if deliver_fallback_on_fail:
                        if fallback_ert_chunks:
                            async for out_bytes in self._handle_mux_ert_chunks(
                                state, attempt, fallback_ert_chunks
                            ):
                                yield out_bytes
                        elif self._handoff_ready(attempt):
                            attempt.normal_completion_or_handoff = True
                            state.event_loop_break = True
                            break
                    if state.event_loop_break:
                        break
                    continue
                break
            elif kind == "pq_err":
                async for out_bytes in self._handle_mux_pq_err(state, attempt, item):
                    yield out_bytes
            elif kind == "pq_eof":
                async for out_bytes in self._handle_mux_pq_eof(state, attempt):
                    yield out_bytes
            if state.event_loop_break:
                break
        if attempt.normal_completion_or_handoff and not decoder.pending_tool_calls:
            if run.cancellation_state != "NONE" or (
                not flush_cached_actor_only
                and not decoder.pure_action_card_only
                and not (run.answer_projector.committed_text or "").strip()
            ):
                attempt.incomplete_remote_turn = True
                attempt.normal_completion_or_handoff = False

    async def _try_action_card_retry_or_exhausted(
        self,
        state: _StreamLoopState,
        attempt: _RobinAttemptContext,
    ) -> AsyncGenerator[bytes, None]:
        actor = attempt.actor
        decoder = attempt.decoder
        run = attempt.run
        session_id = attempt.session_id
        if state.is_auxiliary_req:
            run.attachment_state = "CLOSED"
            run.execution_state = "TERMINAL"
            run.outcome_state = "SUCCEEDED"
            run.finalization_state = "CLOSED"
        else:
            card_conv_id = str(
                decoder.conversation_id
                or actor.conversation_id
                or run.conversation_id
                or ""
            ).strip()
            card_req_id = str(
                decoder.request_id or actor.request_id or run.request_id or ""
            ).strip()
            card_resp_id = str(
                decoder.response_id or actor.response_id or run.response_id or ""
            ).strip()
            can_retry_card = (
                not attempt.client_disconnected
                and bool(card_conv_id and card_req_id and card_resp_id)
                and attempt.action_card_retry_count
                < _m_ve_core_config.GEMINI_ROBIN_ACTION_CARD_MAX_RETRIES
            )
            retried_ok = False
            if can_retry_card:
                next_retry_num = attempt.action_card_retry_count + 1
                _gemini_debug_log_event(
                    session_id,
                    "robin_action_card_internal_retry",
                    {
                        "run_id": run.run_id,
                        "conversation_id": card_conv_id,
                        "request_id": card_req_id,
                        "response_id": card_resp_id,
                        "retry_index": next_retry_num,
                        "max_retries": _m_ve_core_config.GEMINI_ROBIN_ACTION_CARD_MAX_RETRIES,
                        "card_text": decoder.action_card_clean_text[:200],
                    },
                )
                orig_query_text = run.query_text
                saved_chained_texts = list(run.pending_chained_followup_texts)
                saved_chained_attachments = list(
                    run.pending_chained_followup_attachments
                )
                saved_chained_pre_msgs = list(run.pending_chained_pre_user_messages)
                saved_chained_prompt_ctx = run.pending_chained_prompt_context
                retry_tool_names: set[str] = set()
                run_ledger = getattr(run, "tool_ledger", None)
                if run_ledger is not None and getattr(
                    run_ledger, "local_tool_names", None
                ):
                    retry_tool_names = set(run_ledger.local_tool_names)
                elif isinstance(state.robin_tools, list) and state.robin_tools:
                    retry_tool_names = {
                        str(item["name"])
                        for item in _robin_normalize_dsh_tools(state.robin_tools)
                        if item.get("name")
                    }
                retry_prompt = _robin_build_action_card_retry_prompt(
                    decoder.action_card_clean_text,
                    has_tools=bool(state.has_robin_tools),
                    retry_index=next_retry_num,
                    local_tool_names=retry_tool_names or None,
                )
                next_payload = dict(state.base_payload)
                next_payload["_ve_robin_conv_id"] = card_conv_id
                next_payload["_ve_robin_parent_req_id"] = card_req_id
                next_payload["_ve_robin_parent_resp_id"] = card_resp_id
                next_payload["_ve_query_text"] = retry_prompt
                next_payload.pop("_ve_robin_attachments", None)
                next_payload.pop("_ve_robin_uploaded_attachments", None)
                next_payload.pop("_ve_relay_inject_veh_mention", None)
                next_payload.pop("_ve_relay_veh_tools_hash", None)

                initial_card_acct = _m_ve_gemini_robin_state._robin_usage_account_key(
                    run.usage_account_key or state.active_principal
                )
                card_opened_mono = (
                    time.monotonic() if not state.is_auxiliary_req else 0.0
                )
                next_pre_run_card: _RobinRunState | None = None
                if state.has_robin_tools:
                    next_pre_run_card = _RobinRunState(
                        run_id=f"run_{uuid.uuid4().hex[:12]}",
                        session_key=state.session_key,
                        client_session_id=session_id,
                        principal_id=state.active_principal,
                        boot_key=state.boot_key,
                        full_key=state.full_key,
                        parent_conv_id=card_conv_id,
                        parent_req_id=card_req_id,
                        parent_resp_id=card_resp_id,
                        connected_folders=self._extract_connected_folders(next_payload),
                        dsh_sandbox_mode=state.dsh_sandbox_mode,
                        dsh_approval_policy=state.dsh_approval_policy,
                        dsh_tools=(
                            list(state.robin_tools)
                            if isinstance(state.robin_tools, list)
                            else []
                        ),
                        prompt_context=attempt.prompt_context,
                        query_text=orig_query_text,
                        conv_base_msg_idx=run.conv_base_msg_idx,
                        synced_turn_count=run.synced_turn_count,
                        base_context_tokens=run.base_context_tokens,
                        initial_messages=list(run.initial_messages),
                        relay_enabled=run.relay_enabled,
                        opened_mono=card_opened_mono,
                        usage_account_key=initial_card_acct,
                        usage_abort_event=(
                            asyncio.Event() if not state.is_auxiliary_req else None
                        ),
                        usage_abort_reason="",
                        submission_state="PREPARED",
                        execution_state="SUBMITTING",
                        attachment_state="STREAMING",
                        identity_ready_event=asyncio.Event(),
                    )
                    attempt.pending_next_pre_run = next_pre_run_card
                    _m_ve_gemini_robin_state._robin_register_active_run(
                        next_pre_run_card
                    )
                    if next_pre_run_card.dsh_tools:
                        _relay_bind_active_run(next_pre_run_card, None)

                (
                    next_opened_card,
                    next_err_card,
                ) = await self._open_stream(state.spec, next_payload)
                if next_err_card is None and next_opened_card is not None:
                    attempt.pending_next_pre_run = None
                    _robin_evict_specific_parked_actor(
                        actor,
                        session_id,
                        state.session_key,
                        state.boot_key,
                        state.full_key,
                    )
                    _m_ve_gemini_robin_state._robin_unregister_active_run(
                        run.run_id, record_ended=False
                    )
                    _relay_clear_active_run(run)
                    for task_attr in (
                        "pq_pump_task",
                        "ert_pump_task",
                        "presence_task",
                    ):
                        t_old = getattr(actor, task_attr, None)
                        if t_old is not None and not t_old.done():
                            t_old.cancel()
                    if actor.ert_response is not None:
                        try:
                            actor.ert_response.keep_open = False
                            actor.ert_response.release()
                        except Exception:
                            pass
                    try:
                        actor.response.keep_open = False
                        actor.response.release()
                    except Exception:
                        pass
                    await _close_aiohttp_session_shielded(actor.http_session)
                    attempt.actor_closed = True

                    if next_pre_run_card is not None:
                        next_run_card = next_pre_run_card
                        next_run_card.principal_id = (
                            next_opened_card.credential_id or state.active_principal
                        )
                        next_run_card.submission_state = "SENT"
                        next_run_card.execution_state = "RUNNING"
                    else:
                        next_run_card = _RobinRunState(
                            run_id=f"run_{uuid.uuid4().hex[:12]}",
                            session_key=state.session_key,
                            client_session_id=session_id,
                            principal_id=next_opened_card.credential_id
                            or state.active_principal,
                            boot_key=state.boot_key,
                            full_key=state.full_key,
                            parent_conv_id=card_conv_id,
                            parent_req_id=card_req_id,
                            parent_resp_id=card_resp_id,
                            connected_folders=self._extract_connected_folders(
                                next_payload
                            ),
                            dsh_sandbox_mode=state.dsh_sandbox_mode,
                            dsh_approval_policy=state.dsh_approval_policy,
                            dsh_tools=(
                                list(state.robin_tools)
                                if isinstance(state.robin_tools, list)
                                else []
                            ),
                            prompt_context=attempt.prompt_context,
                            query_text=orig_query_text,
                            conv_base_msg_idx=run.conv_base_msg_idx,
                            synced_turn_count=run.synced_turn_count,
                            base_context_tokens=run.base_context_tokens,
                            initial_messages=list(run.initial_messages),
                            relay_enabled=run.relay_enabled,
                            opened_mono=card_opened_mono,
                            usage_account_key=initial_card_acct,
                            usage_abort_event=(
                                asyncio.Event() if not state.is_auxiliary_req else None
                            ),
                            usage_abort_reason="",
                            submission_state="SENT",
                            execution_state="RUNNING",
                            attachment_state="STREAMING",
                            identity_ready_event=asyncio.Event(),
                        )
                    final_card_acct = _m_ve_gemini_robin_state._robin_usage_account_key(
                        next_opened_card.credential_id or state.active_principal
                    )
                    self._reconcile_post_open_usage_guard(
                        next_run_card,
                        initial_account_key=initial_card_acct,
                        final_account_key=final_card_acct,
                        opened_mono=card_opened_mono
                        if not state.is_auxiliary_req
                        else 0.0,
                        is_controlled_turn=not state.is_auxiliary_req,
                    )
                    if (
                        next_run_card.usage_abort_event is not None
                        and next_run_card.usage_abort_event.is_set()
                    ):
                        _m_ve_gemini_robin_state._robin_unregister_active_run(
                            next_run_card.run_id, record_ended=False
                        )
                        _relay_clear_active_run(next_run_card)
                        for task_attr_new in (
                            "pq_pump_task",
                            "ert_pump_task",
                            "presence_task",
                        ):
                            t_new = getattr(next_opened_card, task_attr_new, None)
                            if t_new is not None and not t_new.done():
                                t_new.cancel()
                        if next_opened_card.ert_response is not None:
                            try:
                                next_opened_card.ert_response.keep_open = False
                                next_opened_card.ert_response.release()
                            except Exception:
                                pass
                        try:
                            next_opened_card.response.keep_open = False
                            next_opened_card.response.release()
                        except Exception:
                            pass
                        await _close_aiohttp_session_shielded(next_opened_card.session)
                        attempt.normal_completion_or_handoff = False
                        _robin_rollback_attempt_continuation(
                            attempt,
                            session_id=session_id,
                            session_key=state.session_key,
                            boot_key=state.boot_key,
                            full_key=state.full_key,
                            credential_id=actor.credential_id,
                            messages=state.messages,
                            mid_turn_compacted=state.mid_turn_compacted,
                        )
                        card_abort_msg = (
                            str(next_run_card.usage_abort_reason or "").strip()
                            or "Robin usage quota reached safe zone; aborting fallback turn."
                        )
                        card_abort_code = (
                            "robin_usage_limit_exhausted"
                            if "100%" in card_abort_msg
                            or "exhausted" in card_abort_msg.lower()
                            else "robin_usage_limit_safe_zone"
                        )
                        self._log_usage_safe_zone_blocked(
                            session_id=session_id,
                            site="action_card_fallback",
                            account_key=str(
                                getattr(next_run_card, "usage_account_key", "")
                                or actor.credential_id
                                or state.active_principal
                                or ""
                            ),
                            code=card_abort_code,
                            reason=card_abort_msg,
                        )
                        card_err_payload: dict[str, dict[str, str]] = {
                            "error": {
                                "message": card_abort_msg,
                                "type": "gemini_upstream_error",
                                "code": card_abort_code,
                            }
                        }
                        yield f"data: {json.dumps(card_err_payload, ensure_ascii=False)}\n\n".encode(
                            "utf-8"
                        )
                        yield b"data: [DONE]\n\n"
                        state.outcome_break = True
                        return
                    next_run_card.pending_chained_followup_texts = saved_chained_texts
                    next_run_card.pending_chained_followup_attachments = (
                        saved_chained_attachments
                    )
                    next_run_card.pending_chained_pre_user_messages = (
                        saved_chained_pre_msgs
                    )
                    next_run_card.pending_chained_prompt_context = (
                        saved_chained_prompt_ctx
                    )
                    _m_ve_gemini_robin_state._robin_register_active_run(next_run_card)
                    _m_ve_gemini_common_store.get_dsh_store().save_run(next_run_card)
                    next_decoder_card = _RobinStreamDecoder(
                        state.completion_id,
                        state.created_ts,
                        state.spec.public_id,
                        run=next_run_card,
                        dsh_tools=next_run_card.dsh_tools,
                        prompt_tokens=decoder.prompt_tokens,
                        cached_tokens=decoder.cached_tokens,
                        report_usage=not state.is_compaction_req,
                        prior_stream_reasoning=state.stream_emitted_reasoning,
                    )
                    next_actor_card = _RobinRunActor(
                        session_id=session_id,
                        session_key=state.session_key,
                        boot_key=state.boot_key,
                        full_key=state.full_key,
                        http_session=next_opened_card.session,
                        response=next_opened_card.response,
                        iterator=next_opened_card.iterator,
                        decoder=next_decoder_card,
                        run=next_run_card,
                        conversation_id=next_decoder_card.conversation_id,
                        request_id=next_decoder_card.request_id,
                        response_id=next_decoder_card.response_id,
                        op_id=next_decoder_card.op_id,
                        ert_response=next_opened_card.ert_response,
                        ert_iterator=next_opened_card.ert_iterator,
                        mux_queue=next_opened_card.mux_queue,
                        pq_pump_task=next_opened_card.pq_pump_task,
                        ert_pump_task=next_opened_card.ert_pump_task,
                        presence_task=next_opened_card.presence_task,
                        credential_id=next_opened_card.credential_id,
                        access_token=next_opened_card.access_token,
                        server_token=next_opened_card.server_token,
                        device_id=next_opened_card.device_id,
                        bard_mode_id=next_opened_card.bard_mode_id,
                        mode_category=next_opened_card.mode_category,
                        has_robin_tools=state.has_robin_tools,
                        credential=(self.credentials[0] if self.credentials else None),
                        token_refresher=self.ensure_access_token,
                    )
                    if state.has_robin_tools and next_run_card.dsh_tools:
                        _relay_bind_active_run(next_run_card, next_actor_card)
                    transferred_snapshot = attempt.prior_committed_snapshot
                    transferred_snap_req_id = attempt.snapshot_req_id
                    transferred_snap_epoch = attempt.snapshot_owner_epoch
                    attempt.needs_snapshot_restore = False
                    state.next_attempt = _RobinAttemptContext(
                        attempt_index=attempt.attempt_index + 1,
                        actor=next_actor_card,
                        decoder=next_decoder_card,
                        run=next_run_card,
                        session_id=session_id,
                        session_key=state.session_key,
                        boot_key=state.boot_key,
                        full_key=state.full_key,
                        messages=list(state.messages),
                        prompt_context=attempt.prompt_context,
                        is_auxiliary_req=state.is_auxiliary_req,
                        is_compaction_req=state.is_compaction_req,
                        flush_cached_actor_only=False,
                        leading_sep_chunk=attempt.leading_sep_chunk,
                        prior_flushed_answer=attempt.prior_flushed_answer,
                        prior_committed_snapshot=transferred_snapshot,
                        snapshot_req_id=transferred_snap_req_id,
                        snapshot_owner_epoch=transferred_snap_epoch,
                        needs_snapshot_restore=bool(transferred_snapshot is not None),
                        action_card_retry_count=next_retry_num,
                    )
                    retried_ok = True
                else:
                    attempt.pending_next_pre_run = None
                    if next_pre_run_card is not None:
                        _m_ve_gemini_robin_state._robin_unregister_active_run(
                            next_pre_run_card.run_id, record_ended=False
                        )
                        _relay_clear_active_run(next_pre_run_card)
            if retried_ok:
                state.continue_loop = True
                return
            _gemini_debug_log_event(
                session_id,
                "robin_action_card_retry_exhausted",
                {
                    "run_id": run.run_id,
                    "conversation_id": card_conv_id,
                    "request_id": card_req_id,
                    "response_id": card_resp_id,
                    "retries": attempt.action_card_retry_count,
                    "max_retries": _m_ve_core_config.GEMINI_ROBIN_ACTION_CARD_MAX_RETRIES,
                    "card_text": decoder.action_card_clean_text[:200],
                },
            )
            attempt.normal_completion_or_handoff = False
            _robin_rollback_attempt_continuation(
                attempt,
                session_id=session_id,
                session_key=state.session_key,
                boot_key=state.boot_key,
                full_key=state.full_key,
                credential_id=actor.credential_id,
                messages=state.messages,
                mid_turn_compacted=state.mid_turn_compacted,
            )
            run.attachment_state = "CLOSED"
            run.execution_state = "TERMINAL"
            run.outcome_state = "SUCCEEDED"
            run.finalization_state = "CLOSED"
            exhausted_txt = _robin_format_action_card_exhausted_text(
                decoder.action_card_clean_text,
                retries=attempt.action_card_retry_count,
                max_retries=_m_ve_core_config.GEMINI_ROBIN_ACTION_CARD_MAX_RETRIES,
            )
            if attempt.leading_sep_chunk is not None:
                sep_to_emit = attempt.leading_sep_chunk
                attempt.leading_sep_chunk = None
                yield f"data: {json.dumps(sep_to_emit, ensure_ascii=False)}\n\n".encode(
                    "utf-8"
                )
            for attr_chunk in decoder._maybe_emit_model_attribution_chunk():
                self._record_delivered(state, attempt, attr_chunk)
                yield f"data: {json.dumps(attr_chunk, ensure_ascii=False)}\n\n".encode(
                    "utf-8"
                )
            decoder.emitted_answer_chars += len(exhausted_txt)
            decoder.emitted_answer_text += exhausted_txt
            exhausted_chunk = decoder._make_chunk({"content": exhausted_txt})
            self._record_delivered(state, attempt, exhausted_chunk)
            yield f"data: {json.dumps(exhausted_chunk, ensure_ascii=False)}\n\n".encode(
                "utf-8"
            )
            for final_chunk in decoder.finalize():
                yield f"data: {json.dumps(final_chunk, ensure_ascii=False)}\n\n".encode(
                    "utf-8"
                )
            yield b"data: [DONE]\n\n"
            state.outcome_break = True
            return

    async def _commit_robin_turn_continuation(
        self,
        state: _StreamLoopState,
        attempt: _RobinAttemptContext,
    ) -> None:
        actor = attempt.actor
        decoder = attempt.decoder
        run = attempt.run
        if getattr(run, "superseded_by_steer", False):
            return
        session_id = attempt.session_id
        flush_cached_actor_only = attempt.flush_cached_actor_only
        run.attachment_state = "CLOSED"
        run.execution_state = "TERMINAL"
        run.outcome_state = "SUCCEEDED"
        run.finalization_state = "CLOSED"
        state.committed_ctx_tokens = 1
        if (
            not state.is_auxiliary_req
            and decoder.conversation_id
            and decoder.request_id
            and decoder.response_id
        ):
            delivered_final_answer = (
                decoder.emitted_answer_text.strip()
                or _robin_strip_action_card_markers(
                    run.answer_projector.committed_text
                )[0].strip()
            )
            effective_final_answer = (
                f"{attempt.prior_flushed_answer}{_VE_CHAINED_TURN_SEP}{delivered_final_answer}"
                if (attempt.prior_flushed_answer and not flush_cached_actor_only)
                else delivered_final_answer
            )
            first_a_override = ""
            if not _dsh_has_prior_turn(state.messages):
                first_a_override = re.sub(
                    r"\s+",
                    " ",
                    effective_final_answer,
                ).strip()
            run_tools_tok = 0
            if run.dsh_tools:
                try:
                    run_tools_tok = (
                        len(
                            json.dumps(
                                list(run.dsh_tools),
                                ensure_ascii=False,
                            )
                        )
                        + 3
                    ) // 4 + 4
                except Exception:
                    run_tools_tok = 0
            run_pctx_tok = (
                _robin_estimate_tokens(run.prompt_context)
                if run.prompt_context.strip()
                else 0
            )
            state.run_sys_and_tools_tok = run_pctx_tok + run_tools_tok
            state.committed_ctx_tokens = max(
                1,
                max(0, decoder.prompt_tokens - state.run_sys_and_tools_tok)
                + decoder.estimated_completion_tokens(),
            )
            if (
                not attempt.client_disconnected
                and state.request is not None
                and hasattr(state.request, "is_disconnected")
            ):
                try:
                    if await state.request.is_disconnected():
                        attempt.client_disconnected = True
                        if not attempt.cancel_trigger:
                            attempt.cancel_trigger = "client_disconnected"
                except Exception:
                    pass
            if attempt.client_disconnected and (
                run.pending_chained_followup_texts
                or run.pending_chained_followup_attachments
            ):
                _gemini_debug_log_event(
                    session_id,
                    "deferred_chained_followup_cancelled",
                    {
                        "run_id": run.run_id,
                        "conversation_id": decoder.conversation_id,
                        "reason": "client_disconnected",
                    },
                )
                run.pending_chained_followup_texts.clear()
                run.pending_chained_followup_attachments.clear()
                run.pending_chained_pre_user_messages.clear()
                run.pending_chained_prompt_context = ""

            eff_followup_texts = list(
                run.pending_chained_followup_texts
                or (state.tail_human_user_texts if flush_cached_actor_only else [])
            )
            eff_followup_attachments = list(
                run.pending_chained_followup_attachments
                or (state.tail_human_attachments if flush_cached_actor_only else [])
            )
            has_pending_chained_followup = bool(
                not attempt.client_disconnected
                and not decoder.pending_tool_calls
                and (eff_followup_texts or eff_followup_attachments)
            )
            use_initial_msgs = bool(
                (
                    flush_cached_actor_only
                    or has_pending_chained_followup
                    or run.mid_turn_compacted
                )
                and (run.initial_messages or run.pending_chained_pre_user_messages)
            )
            commit_msgs = (
                list(run.initial_messages or run.pending_chained_pre_user_messages)
                if use_initial_msgs
                else list(state.messages)
            )
            commit_sk = (
                (run.session_key or session_id) if use_initial_msgs else session_id
            )
            commit_ans = (
                delivered_final_answer
                if (flush_cached_actor_only or has_pending_chained_followup)
                else effective_final_answer
            )
            commit_first_a = (
                re.sub(r"\s+", " ", commit_ans).strip()
                if not _dsh_has_prior_turn(commit_msgs)
                else ("" if use_initial_msgs else first_a_override)
            )
            commit_title = (
                ""
                if _dsh_title_is_provisional(
                    decoder.conversation_title,
                    run.query_text,
                )
                else decoder.conversation_title
            )
            commit_ans_for_store = "" if has_pending_chained_followup else commit_ans
            commit_first_a_for_store = (
                "" if has_pending_chained_followup else commit_first_a
            )
            pre_chain_st = _robin_store_continuation(
                commit_sk,
                commit_msgs,
                decoder.conversation_id,
                decoder.request_id,
                decoder.response_id,
                credential_id=actor.credential_id,
                connected_folders=run.tool_ledger.connected_folders,
                title=commit_title,
                first_assistant_override=commit_first_a_for_store,
                binding_state="committed",
                parent_conv_id=run.parent_conv_id,
                committed_answer=commit_ans_for_store,
                conv_base_msg_idx=run.conv_base_msg_idx,
                context_tokens=state.committed_ctx_tokens,
                veh_mcp_tools_hash=run.veh_mcp_tools_hash,
            )
            if flush_cached_actor_only or has_pending_chained_followup:
                attempt.snapshot_req_id = decoder.request_id
                attempt.snapshot_owner_epoch = int(
                    getattr(pre_chain_st, "owner_epoch", 0) or 0
                )
                attempt.prior_committed_snapshot = {
                    "session_id": commit_sk,
                    "messages": commit_msgs,
                    "conversation_id": decoder.conversation_id,
                    "request_id": decoder.request_id,
                    "response_id": decoder.response_id,
                    "credential_id": actor.credential_id,
                    "connected_folders": list(run.tool_ledger.connected_folders),
                    "title": commit_title,
                    "first_assistant_override": commit_first_a,
                    "binding_state": "committed",
                    "parent_conv_id": run.parent_conv_id,
                    "committed_answer": commit_ans,
                    "conv_base_msg_idx": run.conv_base_msg_idx,
                    "context_tokens": state.committed_ctx_tokens,
                }
                attempt.needs_snapshot_restore = bool(has_pending_chained_followup)
            else:
                attempt.needs_snapshot_restore = False

    async def _try_start_chained_followup(
        self,
        state: _StreamLoopState,
        attempt: _RobinAttemptContext,
    ) -> AsyncGenerator[bytes, None]:
        actor = attempt.actor
        decoder = attempt.decoder
        run = attempt.run
        session_id = attempt.session_id
        flush_cached_actor_only = attempt.flush_cached_actor_only
        _m_ve_gemini_common_store.get_dsh_store().save_run(run)
        chain_followup_texts = list(
            run.pending_chained_followup_texts
            or (state.tail_human_user_texts if flush_cached_actor_only else [])
        )
        chain_followup_attachments = list(
            run.pending_chained_followup_attachments
            or (state.tail_human_attachments if flush_cached_actor_only else [])
        )
        chained_prompt_ctx = run.pending_chained_prompt_context or state.prompt_context
        if (
            not attempt.client_disconnected
            and not decoder.pending_tool_calls
            and (chain_followup_texts or chain_followup_attachments)
            and decoder.conversation_id
            and decoder.request_id
            and decoder.response_id
        ):
            run.pending_chained_followup_texts.clear()
            run.pending_chained_followup_attachments.clear()
            run.pending_chained_pre_user_messages.clear()
            run.pending_chained_prompt_context = ""
            raw_followup_q = "\n\n".join(
                t for t in chain_followup_texts if t.strip()
            ).strip()
            if chain_followup_attachments:
                stripped_followup_q = _robin_strip_resolvable_dsh_file_handles(
                    raw_followup_q
                ).strip()
                followup_query = (
                    stripped_followup_q or chain_followup_attachments[0].file_name
                )
            else:
                followup_query = raw_followup_q
            if followup_query:
                flushed_ans_str = (
                    decoder.emitted_answer_text.strip()
                    or _robin_strip_action_card_markers(
                        run.answer_projector.committed_text
                    )[0].strip()
                )
                flushed_conv_id = decoder.conversation_id
                flushed_req_id = decoder.request_id
                flushed_resp_id = decoder.response_id
                flushed_sess_key = run.session_key or state.full_key or state.boot_key
                flushed_client_sid = run.client_session_id or session_id
                flushed_ctx_tokens = state.committed_ctx_tokens
                _gemini_debug_log_event(
                    session_id,
                    "deferred_chained_followup_start",
                    {
                        "run_id": run.run_id,
                        "conversation_id": flushed_conv_id,
                        "parent_request_id": flushed_req_id,
                        "parent_response_id": flushed_resp_id,
                        "query_len": len(followup_query),
                    },
                )
                if (
                    _relay_enabled()
                    and state.has_robin_tools
                    and not state.is_auxiliary_req
                ):
                    ready_chained = await asyncio.to_thread(
                        _relay_wait_ready,
                        _m_ve_core_config.VE_RELAY_READY_TIMEOUT_SECONDS,
                    )
                    if not ready_chained:
                        _llm_log.warning(
                            "VEH relay is not ready; refusing to start chained ProcessQuery (session=%s)",
                            session_id,
                        )
                        _robin_rollback_attempt_continuation(
                            attempt,
                            session_id=session_id,
                            session_key=state.session_key,
                            boot_key=state.boot_key,
                            full_key=state.full_key,
                            credential_id=actor.credential_id,
                            messages=state.messages,
                            mid_turn_compacted=state.mid_turn_compacted,
                        )
                        if flushed_ans_str:
                            warn_relay_chunk = {
                                "id": state.completion_id,
                                "object": "chat.completion.chunk",
                                "created": state.created_ts,
                                "model": state.spec.public_id,
                                "choices": [
                                    {
                                        "index": 0,
                                        "delta": {
                                            "content": (
                                                f"{_VE_CHAINED_TURN_SEP}"
                                                "> ⚠️ 串联追问未完成：relay unavailable"
                                            )
                                        },
                                        "finish_reason": None,
                                    }
                                ],
                            }
                            yield f"data: {json.dumps(warn_relay_chunk, ensure_ascii=False)}\n\n".encode(
                                "utf-8"
                            )
                            for final_chunk in decoder.finalize():
                                yield f"data: {json.dumps(final_chunk, ensure_ascii=False)}\n\n".encode(
                                    "utf-8"
                                )
                        else:
                            for final_chunk in decoder.finalize():
                                yield f"data: {json.dumps(final_chunk, ensure_ascii=False)}\n\n".encode(
                                    "utf-8"
                                )
                            yield (
                                'data: {"error": {"message": "relay unavailable", '
                                '"type": "gemini_upstream_error", "code": "relay_unavailable"}}\n\n'
                            ).encode("utf-8")
                        yield b"data: [DONE]\n\n"
                        state.outcome_break = True
                        return
                followup_q_tok = _robin_estimate_tokens(followup_query)
                followup_prompt_tokens = (
                    flushed_ctx_tokens + followup_q_tok + state.run_sys_and_tools_tok
                )
                _robin_evict_specific_parked_actor(
                    actor,
                    session_id,
                    state.session_key,
                    state.boot_key,
                    state.full_key,
                )
                _m_ve_gemini_robin_state._robin_unregister_active_run(
                    run.run_id, record_ended=True
                )
                _relay_clear_active_run(run)
                for task_attr in (
                    "pq_pump_task",
                    "ert_pump_task",
                    "presence_task",
                ):
                    t_old = getattr(actor, task_attr, None)
                    if t_old is not None and not t_old.done():
                        t_old.cancel()
                if actor.ert_response is not None:
                    try:
                        actor.ert_response.keep_open = False
                        actor.ert_response.release()
                    except Exception:
                        pass
                try:
                    actor.response.keep_open = False
                    actor.response.release()
                except Exception:
                    pass
                await _close_aiohttp_session_shielded(actor.http_session)
                attempt.actor_closed = True

                next_turn_opened_mono = time.monotonic()
                next_usage_acct = _m_ve_gemini_robin_state._robin_usage_account_key(
                    actor.credential_id or state.active_principal
                )
                if not state.is_auxiliary_req:
                    (
                        next_usage_allowed,
                        next_usage_reason,
                        next_usage_needs_refresh,
                    ) = _m_ve_gemini_robin_state._ROBIN_USAGE_GUARD.check_new_turn_allowed(
                        next_usage_acct, now_epoch=time.time()
                    )
                    if not next_usage_allowed:
                        if next_usage_needs_refresh:
                            self._maybe_trigger_usage_query(next_usage_acct, force=True)
                        _robin_rollback_attempt_continuation(
                            attempt,
                            session_id=session_id,
                            session_key=state.session_key,
                            boot_key=state.boot_key,
                            full_key=state.full_key,
                            credential_id=actor.credential_id,
                            messages=state.messages,
                            mid_turn_compacted=state.mid_turn_compacted,
                        )
                        chained_block_msg = (
                            next_usage_reason
                            or "Robin usage quota reached safe zone; refusing chained follow-up turn."
                        )
                        self._log_usage_safe_zone_blocked(
                            session_id=session_id,
                            site="chained_followup",
                            account_key=next_usage_acct,
                            code="robin_usage_limit_safe_zone",
                            reason=chained_block_msg,
                        )
                        err_obj_safe_zone: dict[str, str] = {
                            "message": chained_block_msg,
                            "type": "gemini_upstream_error",
                            "code": "robin_usage_limit_safe_zone",
                        }
                        for final_chunk in decoder.finalize():
                            yield f"data: {json.dumps(final_chunk, ensure_ascii=False)}\n\n".encode(
                                "utf-8"
                            )
                        yield f"data: {json.dumps({'error': err_obj_safe_zone}, ensure_ascii=False)}\n\n".encode(
                            "utf-8"
                        )
                        yield b"data: [DONE]\n\n"
                        state.outcome_break = True
                        return
                    _m_ve_gemini_robin_state._ROBIN_USAGE_GUARD.record_turn_opened(
                        next_usage_acct
                    )
                    self._maybe_trigger_usage_query(
                        next_usage_acct, force=next_usage_needs_refresh
                    )

                next_payload = dict(state.base_payload)
                next_payload["_ve_robin_conv_id"] = flushed_conv_id
                next_payload["_ve_robin_parent_req_id"] = flushed_req_id
                next_payload["_ve_robin_parent_resp_id"] = flushed_resp_id
                next_payload["_ve_query_text"] = followup_query
                if chained_prompt_ctx:
                    next_payload["_ve_robin_prompt_context"] = chained_prompt_ctx
                    next_payload["systemInstruction"] = {
                        "parts": [{"text": chained_prompt_ctx}],
                    }
                if chain_followup_attachments:
                    next_payload["_ve_robin_attachments"] = list(
                        chain_followup_attachments
                    )
                else:
                    next_payload.pop("_ve_robin_attachments", None)
                next_payload.pop("_ve_relay_inject_veh_mention", None)
                next_payload.pop("_ve_relay_veh_tools_hash", None)
                next_payload["_ve_session_key"] = flushed_sess_key
                next_payload["_ve_session_id"] = flushed_client_sid
                next_payload["_ve_base_context_tokens"] = flushed_ctx_tokens

                next_pre_run: _RobinRunState | None = None
                if state.has_robin_tools and not state.is_auxiliary_req:
                    next_pre_run = _RobinRunState(
                        run_id=f"run_{uuid.uuid4().hex[:12]}",
                        session_key=flushed_sess_key,
                        client_session_id=flushed_client_sid,
                        principal_id=state.active_principal,
                        boot_key=state.boot_key,
                        full_key=state.full_key,
                        parent_conv_id=flushed_conv_id,
                        parent_req_id=flushed_req_id,
                        parent_resp_id=flushed_resp_id,
                        connected_folders=self._extract_connected_folders(next_payload),
                        dsh_sandbox_mode=state.dsh_sandbox_mode,
                        dsh_approval_policy=state.dsh_approval_policy,
                        dsh_tools=(
                            list(state.robin_tools)
                            if isinstance(state.robin_tools, list)
                            else []
                        ),
                        prompt_context=chained_prompt_ctx,
                        query_text=followup_query,
                        conv_base_msg_idx=run.conv_base_msg_idx,
                        synced_turn_count=run.synced_turn_count + 2,
                        base_context_tokens=flushed_ctx_tokens,
                        initial_messages=list(state.messages),
                        relay_enabled=run.relay_enabled,
                        opened_mono=(
                            next_turn_opened_mono if not state.is_auxiliary_req else 0.0
                        ),
                        usage_account_key=next_usage_acct,
                        usage_abort_event=(
                            asyncio.Event() if not state.is_auxiliary_req else None
                        ),
                        submission_state="PREPARED",
                        execution_state="SUBMITTING",
                        attachment_state="STREAMING",
                        identity_ready_event=asyncio.Event(),
                    )
                    attempt.pending_next_pre_run = next_pre_run
                    _m_ve_gemini_robin_state._robin_register_active_run(next_pre_run)
                    if next_pre_run.dsh_tools:
                        _relay_bind_active_run(next_pre_run, None)

                next_opened, next_err = await self._open_stream(
                    state.spec, next_payload
                )
                if next_err is not None or next_opened is None:
                    attempt.pending_next_pre_run = None
                    if next_pre_run is not None:
                        _m_ve_gemini_robin_state._robin_unregister_active_run(
                            next_pre_run.run_id, record_ended=False
                        )
                        _relay_clear_active_run(next_pre_run)
                    _robin_rollback_attempt_continuation(
                        attempt,
                        session_id=session_id,
                        session_key=state.session_key,
                        boot_key=state.boot_key,
                        full_key=state.full_key,
                        credential_id=actor.credential_id,
                        messages=state.messages,
                        mid_turn_compacted=state.mid_turn_compacted,
                    )
                    err_obj_chained: dict[str, Any] = {
                        "message": "Failed to open chained follow-up ProcessQuery stream",
                        "type": "gemini_upstream_error",
                        "code": "chained_stream_open_failed",
                    }
                    if next_err is not None:
                        try:
                            raw_err_body = getattr(next_err, "body", b"")
                            if isinstance(raw_err_body, (bytes, bytearray)):
                                parsed_eb = json.loads(
                                    raw_err_body.decode("utf-8", errors="replace")
                                )
                                if isinstance(parsed_eb, dict) and isinstance(
                                    parsed_eb.get("error"), dict
                                ):
                                    err_obj_chained = dict(parsed_eb["error"])
                        except Exception:
                            pass
                    if flushed_ans_str:
                        err_msg_c = str(
                            err_obj_chained.get("message")
                            or "Failed to open chained follow-up ProcessQuery stream"
                        )
                        warn_open_chunk = {
                            "id": state.completion_id,
                            "object": "chat.completion.chunk",
                            "created": state.created_ts,
                            "model": state.spec.public_id,
                            "choices": [
                                {
                                    "index": 0,
                                    "delta": {
                                        "content": (
                                            f"{_VE_CHAINED_TURN_SEP}"
                                            f"> ⚠️ 串联追问未完成：{err_msg_c}"
                                        )
                                    },
                                    "finish_reason": None,
                                }
                            ],
                        }
                        yield f"data: {json.dumps(warn_open_chunk, ensure_ascii=False)}\n\n".encode(
                            "utf-8"
                        )
                        for final_chunk in decoder.finalize():
                            yield f"data: {json.dumps(final_chunk, ensure_ascii=False)}\n\n".encode(
                                "utf-8"
                            )
                    else:
                        for final_chunk in decoder.finalize():
                            yield f"data: {json.dumps(final_chunk, ensure_ascii=False)}\n\n".encode(
                                "utf-8"
                            )
                        yield f"data: {json.dumps({'error': err_obj_chained}, ensure_ascii=False)}\n\n".encode(
                            "utf-8"
                        )
                    yield b"data: [DONE]\n\n"
                    state.outcome_break = True
                    return
                else:
                    attempt.pending_next_pre_run = None
                    final_next_acct = _m_ve_gemini_robin_state._robin_usage_account_key(
                        next_opened.credential_id or state.active_principal
                    )
                    if next_pre_run is not None:
                        next_run = next_pre_run
                        next_run.principal_id = (
                            next_opened.credential_id or state.active_principal
                        )
                        next_run.submission_state = "SENT"
                        next_run.execution_state = "RUNNING"
                    else:
                        next_run = _RobinRunState(
                            run_id=f"run_{uuid.uuid4().hex[:12]}",
                            session_key=flushed_sess_key,
                            client_session_id=flushed_client_sid,
                            principal_id=next_opened.credential_id
                            or state.active_principal,
                            boot_key=state.boot_key,
                            full_key=state.full_key,
                            parent_conv_id=flushed_conv_id,
                            parent_req_id=flushed_req_id,
                            parent_resp_id=flushed_resp_id,
                            connected_folders=self._extract_connected_folders(
                                next_payload
                            ),
                            dsh_sandbox_mode=state.dsh_sandbox_mode,
                            dsh_approval_policy=state.dsh_approval_policy,
                            dsh_tools=(
                                list(state.robin_tools)
                                if isinstance(state.robin_tools, list)
                                else []
                            ),
                            prompt_context=chained_prompt_ctx,
                            query_text=followup_query,
                            conv_base_msg_idx=run.conv_base_msg_idx,
                            synced_turn_count=run.synced_turn_count + 2,
                            base_context_tokens=flushed_ctx_tokens,
                            initial_messages=list(state.messages),
                            relay_enabled=run.relay_enabled,
                            opened_mono=(
                                next_turn_opened_mono
                                if not state.is_auxiliary_req
                                else 0.0
                            ),
                            usage_account_key=final_next_acct,
                            usage_abort_event=(
                                asyncio.Event() if not state.is_auxiliary_req else None
                            ),
                            submission_state="SENT",
                            execution_state="RUNNING",
                            attachment_state="STREAMING",
                            identity_ready_event=asyncio.Event(),
                        )
                    _m_ve_gemini_robin_state._robin_register_active_run(next_run)
                    self._reconcile_post_open_usage_guard(
                        next_run,
                        initial_account_key=next_usage_acct,
                        final_account_key=final_next_acct,
                        opened_mono=next_turn_opened_mono,
                        is_controlled_turn=not state.is_auxiliary_req,
                    )
                    _m_ve_gemini_common_store.get_dsh_store().save_run(next_run)
                    next_decoder = _RobinStreamDecoder(
                        state.completion_id,
                        state.created_ts,
                        state.spec.public_id,
                        run=next_run,
                        dsh_tools=next_run.dsh_tools,
                        prompt_tokens=followup_prompt_tokens,
                        cached_tokens=flushed_ctx_tokens,
                        report_usage=not state.is_compaction_req,
                        prior_stream_reasoning=state.stream_emitted_reasoning,
                    )
                    next_actor = _RobinRunActor(
                        session_id=flushed_client_sid,
                        session_key=flushed_sess_key,
                        boot_key=state.boot_key,
                        full_key=state.full_key,
                        http_session=next_opened.session,
                        response=next_opened.response,
                        iterator=next_opened.iterator,
                        decoder=next_decoder,
                        run=next_run,
                        conversation_id=next_decoder.conversation_id,
                        request_id=next_decoder.request_id,
                        response_id=next_decoder.response_id,
                        op_id=next_decoder.op_id,
                        ert_response=next_opened.ert_response,
                        ert_iterator=next_opened.ert_iterator,
                        mux_queue=next_opened.mux_queue,
                        pq_pump_task=next_opened.pq_pump_task,
                        ert_pump_task=next_opened.ert_pump_task,
                        presence_task=next_opened.presence_task,
                        credential_id=next_opened.credential_id,
                        access_token=next_opened.access_token,
                        server_token=next_opened.server_token,
                        device_id=next_opened.device_id,
                        bard_mode_id=next_opened.bard_mode_id,
                        mode_category=next_opened.mode_category,
                        has_robin_tools=state.has_robin_tools,
                        credential=(self.credentials[0] if self.credentials else None),
                        token_refresher=self.ensure_access_token,
                    )
                    if (
                        state.has_robin_tools
                        and next_run.dsh_tools
                        and not state.is_auxiliary_req
                    ):
                        _relay_bind_active_run(next_run, next_actor)
                    sep_chunk = {
                        "id": state.completion_id,
                        "object": "chat.completion.chunk",
                        "created": state.created_ts,
                        "model": state.spec.public_id,
                        "choices": [
                            {
                                "index": 0,
                                "delta": {"content": _VE_CHAINED_TURN_SEP},
                                "finish_reason": None,
                            }
                        ],
                    }
                    transferred_snapshot = attempt.prior_committed_snapshot
                    transferred_snap_req_id = attempt.snapshot_req_id
                    transferred_snap_epoch = attempt.snapshot_owner_epoch
                    attempt.needs_snapshot_restore = False
                    state.next_attempt = _RobinAttemptContext(
                        attempt_index=attempt.attempt_index + 1,
                        actor=next_actor,
                        decoder=next_decoder,
                        run=next_run,
                        session_id=flushed_client_sid,
                        session_key=flushed_sess_key,
                        boot_key=state.boot_key,
                        full_key=state.full_key,
                        messages=list(state.messages),
                        prompt_context=chained_prompt_ctx,
                        is_auxiliary_req=state.is_auxiliary_req,
                        is_compaction_req=state.is_compaction_req,
                        flush_cached_actor_only=False,
                        leading_sep_chunk=sep_chunk,
                        prior_flushed_answer=flushed_ans_str,
                        prior_committed_snapshot=transferred_snapshot,
                        snapshot_req_id=transferred_snap_req_id,
                        snapshot_owner_epoch=transferred_snap_epoch,
                        needs_snapshot_restore=bool(transferred_snapshot is not None),
                    )
                    state.continue_loop = True
                    return

    async def _finalize_robin_normal_or_handoff(
        self,
        state: _StreamLoopState,
        attempt: _RobinAttemptContext,
    ) -> AsyncGenerator[bytes, None]:
        actor = attempt.actor
        decoder = attempt.decoder
        run = attempt.run
        session_id = attempt.session_id
        if getattr(run, "superseded_by_steer", False):
            attempt.handed_off_to_parked = False
            for final_chunk in decoder.finalize():
                yield f"data: {json.dumps(final_chunk, ensure_ascii=False)}\n\n".encode(
                    "utf-8"
                )
            yield b"data: [DONE]\n\n"
            return
        if decoder.pending_tool_calls and not state.is_auxiliary_req:
            run.attachment_state = "TOOL_HANDOFF"
            run.execution_state = "WAITING_TOOLS"
            run.thought_projector.mark_new_thought_block()
            actor.response.keep_open = True
            if actor.ert_response is not None:
                actor.ert_response.keep_open = True
            actor.conversation_id = decoder.conversation_id
            actor.request_id = decoder.request_id
            actor.response_id = decoder.response_id
            actor.op_id = decoder.op_id
            actor.pending_tool_calls = list(decoder.pending_tool_calls)
            attempt.handed_off_to_parked = True
            _robin_park_stream(session_id, actor, is_auxiliary=state.is_auxiliary_req)
        elif decoder.pure_action_card_only and not decoder.pending_tool_calls:
            async for out_bytes in self._try_action_card_retry_or_exhausted(
                state, attempt
            ):
                yield out_bytes
            if state.continue_loop or state.outcome_break:
                return
        else:
            await self._commit_robin_turn_continuation(state, attempt)
        async for out_bytes in self._try_start_chained_followup(state, attempt):
            yield out_bytes
        if state.continue_loop or state.outcome_break:
            return
        for final_chunk in decoder.finalize():
            yield f"data: {json.dumps(final_chunk, ensure_ascii=False)}\n\n".encode(
                "utf-8"
            )
        yield b"data: [DONE]\n\n"

    async def _finalize_robin_incomplete_turn(
        self,
        state: _StreamLoopState,
        attempt: _RobinAttemptContext,
    ) -> AsyncGenerator[bytes, None]:
        actor = attempt.actor
        decoder = attempt.decoder
        run = attempt.run
        session_id = attempt.session_id
        _robin_rollback_attempt_continuation(
            attempt,
            session_id=session_id,
            session_key=state.session_key,
            boot_key=state.boot_key,
            full_key=state.full_key,
            credential_id=actor.credential_id,
            messages=state.messages,
            mid_turn_compacted=state.mid_turn_compacted,
        )
        stopped_remotely = run.cancellation_state != "NONE"
        stopped_empty = (
            not stopped_remotely
            and run.outcome_state != "FAILED"
            and not actor.unplanned_no_progress_failed
            and not actor.pq_recovery_exhausted
            and not (run.answer_projector.committed_text or "").strip()
        )
        run.execution_state = "TERMINAL"
        run.attachment_state = "CLOSED"
        run.finalization_state = "CLOSED"
        run.outcome_state = (
            "CANCELLED" if (stopped_remotely or stopped_empty) else "FAILED"
        )
        _m_ve_gemini_common_store.get_dsh_store().save_run(run)
        _gemini_debug_log_event(
            session_id,
            "remote_turn_incomplete",
            {
                "conversation_id": decoder.conversation_id,
                "request_id": decoder.request_id,
                "completion_status": decoder.completion_status,
                "cancellation_state": run.cancellation_state,
                "unplanned_no_progress_failed": actor.unplanned_no_progress_failed,
                "answer_chars": len(run.answer_projector.committed_text or ""),
            },
        )
        if stopped_remotely:
            message = (
                "Gemini task was stopped before completion (cancelled in "
                "Gemini.app or upstream); the partial turn was not committed."
            )
            code = "remote_cancelled"
        elif actor.unplanned_no_progress_failed:
            message = (
                "Gemini stream closed repeatedly without forward progress "
                "(consecutive unplanned reconnects with zero new state or answer); "
                "the partial turn was not committed."
            )
            code = "unplanned_eof_no_progress"
        elif stopped_empty:
            message = (
                "Gemini returned no answer for this turn (it was probably "
                "stopped in Gemini.app or blocked upstream); the turn was "
                "not committed."
            )
            code = "remote_empty"
        else:
            message = "Gemini task ended before completion; the turn was not committed."
            code = "remote_incomplete"
        if attempt.prior_flushed_answer and not attempt.delivered_tool_ids:
            if attempt.leading_sep_chunk is not None:
                sep_to_emit = attempt.leading_sep_chunk
                attempt.leading_sep_chunk = None
                yield f"data: {json.dumps(sep_to_emit, ensure_ascii=False)}\n\n".encode(
                    "utf-8"
                )
            warn_inc_chunk = {
                "id": state.completion_id,
                "object": "chat.completion.chunk",
                "created": state.created_ts,
                "model": state.spec.public_id,
                "choices": [
                    {
                        "index": 0,
                        "delta": {
                            "content": f"\n\n> ⚠️ 串联追问未完成：{message}",
                        },
                        "finish_reason": None,
                    }
                ],
            }
            yield f"data: {json.dumps(warn_inc_chunk, ensure_ascii=False)}\n\n".encode(
                "utf-8"
            )
            for final_chunk in decoder.finalize():
                yield f"data: {json.dumps(final_chunk, ensure_ascii=False)}\n\n".encode(
                    "utf-8"
                )
        else:
            yield (
                'data: {"error": {"message": '
                + json.dumps(message, ensure_ascii=False)
                + ', "type": "gemini_task_incomplete", "code": "'
                + code
                + '"}}\n\n'
            ).encode("utf-8")
        yield b"data: [DONE]\n\n"

    async def _finalize_robin_upstream_failed(
        self,
        state: _StreamLoopState,
        attempt: _RobinAttemptContext,
    ) -> AsyncGenerator[bytes, None]:
        actor = attempt.actor
        decoder = attempt.decoder
        run = attempt.run
        session_id = attempt.session_id
        _robin_rollback_attempt_continuation(
            attempt,
            session_id=session_id,
            session_key=state.session_key,
            boot_key=state.boot_key,
            full_key=state.full_key,
            credential_id=actor.credential_id,
            messages=state.messages,
            mid_turn_compacted=state.mid_turn_compacted,
        )
        err_raw = (attempt.upstream_error_msg or "Gemini upstream stream error").strip()
        err_low = err_raw.lower()
        _gemini_debug_log_event(
            session_id,
            "pq_stream_error",
            {
                "conversation_id": decoder.conversation_id or run.parent_conv_id,
                "request_id": decoder.request_id,
                "error": err_raw,
            },
        )
        if (
            "quota" in err_low
            or "resource_exhausted" in err_low
            or "downgraded by server" in err_low
        ):
            err_type = "gemini_quota_exhausted"
            err_code = "quota_exhausted"
            if (
                "quota exhausted" not in err_low
                and "quota exceeded" not in err_low
                and "insufficient quota" not in err_low
            ):
                sse_msg = f"{err_raw} (quota exhausted)"
            else:
                sse_msg = err_raw
        elif attempt.upstream_error_code == "pq_transport_recovery_exhausted" or (
            actor.pq_recovery_exhausted
            and attempt.upstream_fault_kind
            in ("TRANSPORT_OR_RPC_TRANSIENT", "STUB_RETRY_EXHAUSTED_TRANSIENT", "")
        ):
            err_type = "robin_transport_recovery_exhausted"
            err_code = "pq_transport_recovery_exhausted"
            sse_msg = self._sanitize_terminal_sse_error_message(err_raw)
        else:
            err_type = "gemini_stream_error"
            err_code = "stream_error"
            sse_msg = self._sanitize_terminal_sse_error_message(err_raw)
        if attempt.prior_flushed_answer and not attempt.delivered_tool_ids:
            if attempt.leading_sep_chunk is not None:
                sep_to_emit = attempt.leading_sep_chunk
                attempt.leading_sep_chunk = None
                yield f"data: {json.dumps(sep_to_emit, ensure_ascii=False)}\n\n".encode(
                    "utf-8"
                )
            warn_up_chunk = {
                "id": state.completion_id,
                "object": "chat.completion.chunk",
                "created": state.created_ts,
                "model": state.spec.public_id,
                "choices": [
                    {
                        "index": 0,
                        "delta": {
                            "content": f"\n\n> ⚠️ 串联追问未完成：{sse_msg}",
                        },
                        "finish_reason": None,
                    }
                ],
            }
            yield f"data: {json.dumps(warn_up_chunk, ensure_ascii=False)}\n\n".encode(
                "utf-8"
            )
            for final_chunk in decoder.finalize():
                yield f"data: {json.dumps(final_chunk, ensure_ascii=False)}\n\n".encode(
                    "utf-8"
                )
        else:
            yield (
                'data: {"error": {"message": '
                + json.dumps(sse_msg, ensure_ascii=False)
                + ', "type": "'
                + err_type
                + '", "code": "'
                + err_code
                + '"}}\n\n'
            ).encode("utf-8")
        yield b"data: [DONE]\n\n"

    async def _finalize_robin_attempt_outcome(
        self,
        state: _StreamLoopState,
        attempt: _RobinAttemptContext,
    ) -> AsyncGenerator[bytes, None]:
        if attempt.normal_completion_or_handoff:
            async for out_bytes in self._finalize_robin_normal_or_handoff(
                state, attempt
            ):
                yield out_bytes
        elif attempt.incomplete_remote_turn:
            async for out_bytes in self._finalize_robin_incomplete_turn(state, attempt):
                yield out_bytes
        elif attempt.upstream_failed:
            async for out_bytes in self._finalize_robin_upstream_failed(state, attempt):
                yield out_bytes

    async def _empty_sse_stream(self) -> AsyncGenerator[bytes, None]:
        if False:
            yield b""

    class _RobinManagedStream(AsyncGenerator[bytes, None]):
        """AsyncGenerator wrapper ensuring unstarted aclose() runs _cleanup_robin_attempt and closed streams stay closed."""

        def __init__(
            self,
            client: "GeminiHTTPClient",
            state: "GeminiHTTPClient._StreamLoopState",
            initial_attempt: _RobinAttemptContext,
            inner: AsyncGenerator[bytes, None],
        ) -> None:
            self._client = client
            self._state = state
            self._initial_attempt = initial_attempt
            self._inner = inner
            self._started = False
            self._closed = False

        async def asend(self, value: None) -> bytes:
            if self._closed:
                raise StopAsyncIteration
            self._started = True
            return await self._inner.asend(value)

        async def athrow(
            self,
            typ: BaseException | type[BaseException],
            val: object = None,
            tb: object = None,
        ) -> bytes:
            if self._closed:
                raise StopAsyncIteration
            self._started = True
            if isinstance(typ, BaseException):
                exc: BaseException = typ
            elif isinstance(val, BaseException):
                exc = val
            elif val is None:
                exc = typ()
            elif isinstance(val, tuple):
                exc = typ(*val)
            else:
                exc = typ(val)
            if tb is not None:
                import types as _types_mod

                if isinstance(tb, _types_mod.TracebackType):
                    exc = exc.with_traceback(tb)
            return await self._inner.athrow(exc)

        async def aclose(self) -> None:
            if self._closed:
                return
            self._closed = True
            if not self._started:
                if not self._initial_attempt.cancel_trigger:
                    await self._client._attribute_stream_cancellation(
                        stage="managed_stream_aclose_unstarted",
                        request=self._state.request,
                        session_id=self._initial_attempt.session_id,
                        actor=self._initial_attempt.actor,
                        attempt=self._initial_attempt,
                    )
                try:
                    await self._client._cleanup_robin_attempt(
                        self._state, self._initial_attempt
                    )
                finally:
                    try:
                        await self._inner.aclose()
                    except BaseException:
                        pass
            else:
                await self._inner.aclose()

    async def _cleanup_phase1_hemostasis_and_abort(
        self,
        state: _StreamLoopState,
        attempt: _RobinAttemptContext,
        *,
        usage_aborted: bool,
        trigger_reason: str,
    ) -> None:
        actor = attempt.actor
        decoder = attempt.decoder
        run = attempt.run
        session_id = attempt.session_id
        abort_conv_id = ""
        abort_req_id = ""
        abort_attempted = False
        abort_ok: bool | None = None
        rollback_done = False

        if attempt.pending_next_pre_run is not None:
            _m_ve_gemini_robin_state._robin_unregister_active_run(
                attempt.pending_next_pre_run.run_id, record_ended=False
            )
            _relay_clear_active_run(attempt.pending_next_pre_run)
            attempt.pending_next_pre_run = None
        # Per-attempt Exact User Cancellation Rule:
        # Each `_RobinAttemptContext` owns its `(run, decoder, actor)` lifecycle.
        # Whenever an attempt terminates before normal completion or tool handoff
        # (including when the client disconnects immediately on the Turn 2 separator
        # chunk), we ensure remote `(conversation_id, request_id)` is resolved and
        # send `AbortGeneration(conversation_id, request_id)` only for confirmed
        # client disconnect or usage abort.
        if (
            not attempt.normal_completion_or_handoff
            and not decoder.is_completed
            and not run.superseded_by_steer
            and not run.steer_pending
        ):
            if (
                run.pending_chained_followup_texts
                or run.pending_chained_followup_attachments
            ):
                _gemini_debug_log_event(
                    session_id,
                    "deferred_chained_followup_cancelled",
                    {
                        "run_id": run.run_id,
                        "conversation_id": run.conversation_id,
                        "reason": "stream_aborted_before_completion",
                    },
                )
            run.pending_chained_followup_texts.clear()
            run.pending_chained_followup_attachments.clear()
            run.pending_chained_pre_user_messages.clear()
            run.pending_chained_prompt_context = ""
            if usage_aborted:
                relay_cancel_reason = run.usage_abort_reason or "usage_limit_exhausted"
            elif attempt.client_disconnected:
                relay_cancel_reason = "cancelled because the client disconnected"
            elif trigger_reason == "server_shutdown":
                relay_cancel_reason = "cancelled due to server shutdown"
            elif trigger_reason == "internal_task_cancelled":
                relay_cancel_reason = "cancelled due to internal task cancellation"
            else:
                relay_cancel_reason = f"cancelled ({trigger_reason})"
            actor._relay_cancel_pending(relay_cancel_reason)
            _robin_evict_specific_parked_actor(
                actor,
                session_id,
                state.session_key,
                state.boot_key,
                state.full_key,
            )
            need_remote_abort = (
                (attempt.client_disconnected or usage_aborted)
                and not attempt.upstream_failed
                and not attempt.pre_identity_timed_out
                and run.execution_state != "TERMINAL"
                and not run.superseded_by_steer
                and not run.steer_pending
            )
            if need_remote_abort:
                (
                    abort_conv_id,
                    abort_req_id,
                ) = await _robin_ensure_attempt_remote_identity(
                    attempt,
                    wait_seconds=_m_ve_core_config._ROBIN_ABORT_IDENTITY_WAIT_TIMEOUT_S,
                )
            # Re-check after awaiting remote identity: a concurrent steer may have
            # claimed `steer_pending` or `superseded_by_steer` during the await.
            if run.superseded_by_steer or run.steer_pending:
                need_remote_abort = False
            if not (run.steer_pending and not run.superseded_by_steer):
                # Phase 1 local hemostasis: mark ERT closing and cancel active pumps/in-flight
                # tasks immediately after remote identity resolution and before slow abort RPCs.
                cancelled_inflight = actor.mark_ert_closing()
                cur_pre_t = asyncio.current_task()
                for pre_t in (
                    actor.pq_pump_task,
                    actor.ert_pump_task,
                    actor.presence_task,
                    cancelled_inflight,
                    *list(actor._ert_inflight_tasks),
                ):
                    if (
                        pre_t is not None
                        and isinstance(pre_t, asyncio.Task)
                        and not pre_t.done()
                        and pre_t is not cur_pre_t
                    ):
                        pre_t.cancel()
            if need_remote_abort:
                run.cancellation_state = "REQUESTED"
                run.outcome_state = "CANCELLED"
                run.execution_state = "TERMINAL"
                run.attachment_state = "CLOSED"
                if abort_conv_id and abort_req_id:
                    abort_attempted = True
                    abort_ok = await _robin_send_abort_generation(
                        actor.http_session,
                        actor.access_token,
                        abort_conv_id,
                        abort_req_id,
                        device_id=actor.device_id,
                        server_token=actor.server_token,
                        run=run,
                    )
                    if not (
                        run.response_id or decoder.response_id or actor.response_id
                    ):
                        resolved_rc = await _robin_resolve_response_id_via_list_turns(
                            actor.http_session,
                            actor.access_token,
                            abort_conv_id,
                            abort_req_id,
                            device_id=actor.device_id,
                            server_token=actor.server_token,
                        )
                        if resolved_rc:
                            run.response_id = resolved_rc
                            decoder.response_id = resolved_rc
                            actor.response_id = resolved_rc
                _m_ve_gemini_common_store.get_dsh_store().save_run(run)
            elif (
                trigger_reason
                in (
                    "internal_task_cancelled",
                    "server_shutdown",
                    "unhandled_exception",
                    "stream_closed_early",
                )
                and not attempt.upstream_failed
                and not attempt.pre_identity_timed_out
                and run.execution_state != "TERMINAL"
            ):
                run.outcome_state = "FAILED"
                run.execution_state = "TERMINAL"
                run.attachment_state = "CLOSED"
                run.finalization_state = "CLOSED"
                _m_ve_gemini_common_store.get_dsh_store().save_run(run)
        rollback_done = _robin_rollback_attempt_continuation(
            attempt,
            session_id=session_id,
            session_key=state.session_key,
            boot_key=state.boot_key,
            full_key=state.full_key,
            credential_id=actor.credential_id,
            messages=state.messages,
            mid_turn_compacted=state.mid_turn_compacted,
        )
        if (
            not attempt.normal_completion_or_handoff
            and not decoder.is_completed
            and not run.superseded_by_steer
            and not run.steer_pending
        ):
            _gemini_debug_log_event(
                session_id,
                "robin_abort_cleanup",
                {
                    "run_id": run.run_id,
                    "trigger": trigger_reason,
                    "unhandled_exc": attempt.unhandled_exc_summary,
                    "conv_id": abort_conv_id,
                    "req_id": abort_req_id,
                    "abort_attempted": abort_attempted,
                    "abort_ok": abort_ok,
                    "rollback_done": rollback_done,
                    "cancellation_state": run.cancellation_state,
                    "outcome_state": run.outcome_state,
                },
            )

    async def _cleanup_phase2_release_local_resources(
        self,
        state: _StreamLoopState,
        attempt: _RobinAttemptContext,
    ) -> asyncio.CancelledError | None:
        actor = attempt.actor
        decoder = attempt.decoder
        run = attempt.run
        deferred_pq_cancel: asyncio.CancelledError | None = None
        if (
            run.steer_pending
            and not run.superseded_by_steer
            and not attempt.actor_closed
            and not (
                attempt.normal_completion_or_handoff and attempt.handed_off_to_parked
            )
        ):
            # Defer destructive local teardown while an external steer is opening:
            # if steer fails, callback runs full abort/rollback/teardown; if steer
            # succeeds on a non-parked run (superseded_actor is None), callback skips
            # remote abort/rollback while still releasing local resources & active run.
            async def _deferred_cleanup_after_steer() -> None:
                if attempt.actor_closed:
                    return
                attempt.cleanup_done = False
                attempt.cleanup_task = None
                await self._cleanup_robin_attempt(state, attempt)

            run.deferred_cleanup_callback = _deferred_cleanup_after_steer
        elif not attempt.actor_closed and not (
            attempt.normal_completion_or_handoff and attempt.handed_off_to_parked
        ):
            attempt.actor_closed = True
            _m_ve_gemini_robin_state._robin_unregister_active_run(
                run.run_id, record_ended=True
            )
            _relay_clear_active_run(run)
            actor.mark_ert_closing()
            cur_t = asyncio.current_task()
            pq_t = actor.pq_pump_task
            if pq_t is not None and not pq_t.done() and pq_t is not cur_t:
                pq_t.cancel()
            try:
                await actor.aclose_ert_resources()
            except Exception:
                pass
            if pq_t is not None and not pq_t.done() and pq_t is not cur_t:
                try:
                    await asyncio.wait_for(
                        asyncio.gather(pq_t, return_exceptions=True),
                        timeout=_m_ve_core_config._ROBIN_CLEANUP_STEP_TIMEOUT_S,
                    )
                except Exception:
                    pass
            recovery_ev = actor.recovery_event
            if recovery_ev is not None:
                try:
                    recovery_ev.set()
                except Exception:
                    pass
                await asyncio.sleep(0)
            pq_resp: object = actor.response
            if pq_resp is not None:
                try:
                    await aclose_robin_response(
                        pq_resp,
                        reset=True,
                        clean_finish=decoder.is_completed,
                        timeout_s=_m_ve_core_config._ROBIN_CLEANUP_STEP_TIMEOUT_S,
                        finish_timeout_s=_m_ve_core_config._ROBIN_PQ_FINISH_CLEANLY_TIMEOUT_S,
                    )
                except asyncio.CancelledError as pq_cancel_exc:
                    deferred_pq_cancel = pq_cancel_exc
            await _close_aiohttp_session_shielded(actor.http_session)
        return deferred_pq_cancel

    @staticmethod
    async def _cleanup_phase3_reclaim_steer_drain(
        attempt: _RobinAttemptContext,
        deferred_pq_cancel: asyncio.CancelledError | None,
    ) -> None:
        decoder = attempt.decoder
        steer_done_ev = attempt.steer_done_event
        if steer_done_ev is not None:
            try:
                steer_done_ev.set()
            except Exception:
                pass
        steer_drain_t = attempt.steer_drain_task
        if steer_drain_t is not None:
            attempt.steer_drain_task = None
            if not steer_drain_t.done():
                force_cancel_steer_drain = not (
                    attempt.normal_completion_or_handoff or decoder.is_completed
                )
                if deferred_pq_cancel is not None:
                    if force_cancel_steer_drain:
                        steer_drain_t.cancel()
                else:
                    try:
                        await asyncio.wait_for(
                            asyncio.shield(steer_drain_t),
                            timeout=_m_ve_core_config._ROBIN_STEER_DRAIN_QUICK_CHECK_S,
                        )
                    except asyncio.TimeoutError:
                        if force_cancel_steer_drain:
                            steer_drain_t.cancel()
                            try:
                                await asyncio.wait_for(
                                    asyncio.shield(steer_drain_t),
                                    timeout=max(
                                        _m_ve_core_config._ROBIN_PUMP_CANCEL_TIMEOUT_S,
                                        _m_ve_core_config._ROBIN_ERT_HANDOVER_PUMP_CANCEL_TIMEOUT_S,
                                    ),
                                )
                            except asyncio.CancelledError:
                                if not steer_drain_t.done():
                                    raise
                            except (asyncio.TimeoutError, Exception):
                                pass
                    except asyncio.CancelledError:
                        if force_cancel_steer_drain and not steer_drain_t.done():
                            steer_drain_t.cancel()
                        raise
                    except Exception:
                        pass
        if deferred_pq_cancel is not None:
            raise deferred_pq_cancel

    async def _cleanup_robin_attempt(
        self,
        state: _StreamLoopState,
        attempt: _RobinAttemptContext,
    ) -> None:
        if attempt.cleanup_done:
            return
        decoder = attempt.decoder
        run = attempt.run

        async def _run_cleanup_body() -> None:
            usage_aborted = bool(
                run.usage_abort_event is not None and run.usage_abort_event.is_set()
            )
            trigger_reason = (
                "unhandled_exception"
                if attempt.unhandled_exc_summary
                else (
                    "client_disconnected"
                    if attempt.client_disconnected
                    else (
                        attempt.cancel_trigger
                        if attempt.cancel_trigger
                        else (
                            "upstream_failed"
                            if attempt.upstream_failed
                            else (
                                "pre_identity_timed_out"
                                if attempt.pre_identity_timed_out
                                else (
                                    "normal_completion_or_handoff"
                                    if (
                                        attempt.normal_completion_or_handoff
                                        or decoder.is_completed
                                    )
                                    else (
                                        "usage_limit_exhausted"
                                        if usage_aborted
                                        else "stream_closed_early"
                                    )
                                )
                            )
                        )
                    )
                )
            )
            try:
                await self._cleanup_phase1_hemostasis_and_abort(
                    state,
                    attempt,
                    usage_aborted=usage_aborted,
                    trigger_reason=trigger_reason,
                )
            finally:
                try:
                    deferred_pq_cancel: asyncio.CancelledError | None = None
                    try:
                        deferred_pq_cancel = (
                            await self._cleanup_phase2_release_local_resources(
                                state, attempt
                            )
                        )
                    finally:
                        await self._cleanup_phase3_reclaim_steer_drain(
                            attempt, deferred_pq_cancel
                        )
                finally:
                    attempt.cleanup_done = True

        cleanup_task = attempt.cleanup_task
        if cleanup_task is None:
            cleanup_task = asyncio.create_task(_run_cleanup_body())
            attempt.cleanup_task = cleanup_task
            _m_ve_gemini_robin_state._ROBIN_BG_TASKS.add(cleanup_task)
            cleanup_task.add_done_callback(
                _m_ve_gemini_robin_state._ROBIN_BG_TASKS.discard
            )

        cleanup_budget_s = _m_ve_core_config._ROBIN_CLEANUP_TOTAL_BUDGET_S
        deadline = time.monotonic() + cleanup_budget_s
        outer_cancelled = False
        try:
            import anyio as _anyio_mod
        except ImportError:
            _anyio_mod = None

        while not cleanup_task.done():
            rem = deadline - time.monotonic()
            if rem <= 0:
                break
            try:
                if _anyio_mod is not None:
                    with _anyio_mod.CancelScope(shield=True):
                        await asyncio.wait_for(
                            asyncio.shield(cleanup_task), timeout=rem
                        )
                else:
                    await asyncio.wait_for(asyncio.shield(cleanup_task), timeout=rem)
            except asyncio.CancelledError:
                outer_cancelled = True
                continue
            except asyncio.TimeoutError:
                break

        if outer_cancelled:
            raise asyncio.CancelledError()

    async def _run_robin_stream(
        self,
        state: _StreamLoopState,
        initial_attempt: _RobinAttemptContext,
    ) -> AsyncGenerator[bytes, None]:
        state.next_attempt = initial_attempt
        try:
            while state.next_attempt is not None:
                attempt = state.next_attempt
                state.next_attempt = None
                state.continue_loop = False
                state.outcome_break = False
                state.event_loop_break = False
                state.attempt_started_monotonic = time.monotonic()
                state.pre_identity_anchor_monotonic = state.attempt_started_monotonic
                state.last_sse_yield_monotonic = state.attempt_started_monotonic
                state.last_visible_progress_monotonic = state.attempt_started_monotonic
                state.attempt_yielded_answer_chars = 0
                state.attempt_yielded_tool_calls = 0
                state.committed_ctx_tokens = 1
                state.run_sys_and_tools_tok = 0
                try:
                    async for out_bytes in self._consume_robin_attempt_events(
                        state, attempt
                    ):
                        yield out_bytes
                    if not state.continue_loop:
                        async for out_bytes in self._finalize_robin_attempt_outcome(
                            state, attempt
                        ):
                            yield out_bytes
                    if state.continue_loop:
                        continue
                    break
                except GeneratorExit:
                    if (
                        not attempt.normal_completion_or_handoff
                        and not attempt.decoder.is_completed
                    ):
                        server_shutting_down = self._is_server_shutting_down()
                        has_hook = bool(
                            state.request is not None
                            and callable(
                                getattr(state.request, "is_disconnected", None)
                            )
                        )
                        if not attempt.cancel_trigger:
                            if server_shutting_down:
                                attempt.cancel_trigger = "server_shutdown"
                            elif has_hook:
                                await self._attribute_stream_cancellation(
                                    stage="generator_exit",
                                    request=state.request,
                                    session_id=attempt.session_id,
                                    actor=attempt.actor,
                                    attempt=attempt,
                                    last_event_mono=state.last_sse_yield_monotonic,
                                )
                                if attempt.client_disconnected:
                                    _gemini_debug_log_event(
                                        attempt.session_id,
                                        "robin_client_disconnected",
                                        {
                                            "stage": "generator_exit",
                                            "run_id": attempt.run.run_id,
                                        },
                                    )
                            else:
                                attempt.client_disconnected = True
                                attempt.cancel_trigger = "client_disconnected"
                                _gemini_debug_log_event(
                                    attempt.session_id,
                                    "robin_client_disconnected",
                                    {
                                        "stage": "generator_exit",
                                        "run_id": attempt.run.run_id,
                                    },
                                )
                        if not has_hook or server_shutting_down:
                            _gemini_debug_log_event(
                                attempt.session_id,
                                "robin_stream_cancelled",
                                {
                                    "stage": "generator_exit",
                                    "trigger": attempt.cancel_trigger,
                                    "request_disconnected": (
                                        True if attempt.client_disconnected else None
                                    ),
                                    "has_request_disconnect_hook": has_hook,
                                    "server_shutting_down": server_shutting_down,
                                    "run_id": attempt.run.run_id,
                                    "conv_id": attempt.run.conversation_id
                                    or attempt.decoder.conversation_id,
                                    "req_id": attempt.run.request_id
                                    or attempt.decoder.request_id,
                                },
                            )
                    raise
                except asyncio.CancelledError:
                    if (
                        not attempt.normal_completion_or_handoff
                        and not attempt.decoder.is_completed
                    ):
                        await self._attribute_stream_cancellation(
                            stage="run_robin_stream_cancelled",
                            request=state.request,
                            session_id=attempt.session_id,
                            actor=attempt.actor,
                            attempt=attempt,
                            last_event_mono=state.last_sse_yield_monotonic,
                        )
                    raise
                except Exception as exc:
                    attempt.unhandled_exc_summary = f"{type(exc).__name__}: {exc}"[:240]
                    raise
                finally:
                    await self._cleanup_robin_attempt(state, attempt)
        finally:
            leftover = state.next_attempt
            if leftover is not None:
                state.next_attempt = None
                if not leftover.cancel_trigger:
                    await self._attribute_stream_cancellation(
                        stage="run_robin_stream_leftover",
                        request=state.request,
                        session_id=leftover.session_id,
                        actor=leftover.actor,
                        attempt=leftover,
                        last_event_mono=state.last_sse_yield_monotonic,
                    )
                await self._cleanup_robin_attempt(state, leftover)

    async def chat_completion(
        self,
        spec: GeminiModelSpec,
        base_payload: dict[str, Any],
        messages: list[Any],
        *,
        request: Any = None,
    ) -> Response:
        gen, err_resp = await self.chat_stream(
            spec, base_payload, messages, request=request
        )
        if err_resp is not None or gen is None:
            return err_resp or JSONResponse(
                {"error": {"message": "Gemini request failed"}}, status_code=502
            )
        content_parts: list[str] = []
        reasoning_parts: list[str] = []
        tool_calls_out: list[dict[str, Any]] = []
        finish_reason = "stop"
        usage: dict[str, int] = {
            "prompt_tokens": 0,
            "completion_tokens": 0,
            "total_tokens": 0,
        }
        completion_id = f"chatcmpl-{uuid.uuid4().hex[:24]}"
        created_ts = int(time.time())

        try:
            async for raw_line in gen:
                text_line = raw_line.decode("utf-8", errors="replace").strip()
                for subline in text_line.splitlines():
                    subline = subline.strip()
                    if not subline.startswith("data:"):
                        continue
                    payload_str = subline[5:].strip()
                    if not payload_str or payload_str == "[DONE]":
                        continue
                    try:
                        chunk = json.loads(payload_str)
                    except json.JSONDecodeError:
                        continue
                    if isinstance(chunk.get("error"), dict):
                        err_obj = chunk["error"]
                        err_str = str(err_obj.get("message") or "").lower()
                        err_code = str(err_obj.get("code") or "").strip().lower()
                        status_c = (
                            429
                            if (
                                "quota" in err_str
                                or err_code
                                in (
                                    "robin_usage_limit_safe_zone",
                                    "robin_usage_limit_exhausted",
                                )
                            )
                            else 502
                        )
                        return JSONResponse({"error": err_obj}, status_code=status_c)
                    if chunk.get("id"):
                        completion_id = str(chunk["id"])
                    if chunk.get("created"):
                        created_ts = int(chunk["created"])
                    if isinstance(chunk.get("usage"), dict):
                        usage = dict(chunk["usage"])
                    choices = chunk.get("choices")
                    if not isinstance(choices, list) or not choices:
                        continue
                    c0 = choices[0]
                    if c0.get("finish_reason"):
                        finish_reason = str(c0["finish_reason"])
                    delta = c0.get("delta")
                    if not isinstance(delta, dict):
                        continue
                    if delta.get("reasoning_content"):
                        reasoning_parts.append(str(delta["reasoning_content"]))
                    if delta.get("content"):
                        content_parts.append(str(delta["content"]))
                    if isinstance(delta.get("tool_calls"), list):
                        for tc in delta["tool_calls"]:
                            if isinstance(tc, dict):
                                tool_calls_out.append(tc)
        finally:
            await _aclose_async_gen_shielded(gen)

        message_obj: dict[str, Any] = {
            "role": "assistant",
            "content": "".join(content_parts)
            if content_parts or not tool_calls_out
            else None,
        }
        if reasoning_parts:
            message_obj["reasoning_content"] = "".join(reasoning_parts)
        if tool_calls_out:
            message_obj["tool_calls"] = tool_calls_out
            finish_reason = "tool_calls"

        return JSONResponse(
            {
                "id": completion_id,
                "object": "chat.completion",
                "created": created_ts,
                "model": spec.public_id,
                "choices": [
                    {
                        "index": 0,
                        "message": message_obj,
                        "finish_reason": finish_reason,
                    }
                ],
                "usage": usage,
            }
        )


async def _direct_gemini_chat_response(
    body: dict[str, Any],
    messages: list[Any],
    stream_mode: bool,
    *,
    request: Any = None,
) -> Response:
    """Relay an OpenAI `/v1/chat/completions` request to Gemini (`gemini:aistudio/...` or `gemini:app/...`)."""
    public_model = str(
        body.get("model") or f"{GEMINI_MODEL_PREFIX}{GEMINI_DEFAULT_MODEL}"
    )
    spec = GeminiModelSpec.from_public_id(public_model)
    harness_bridge = await _gemini_prepare_harness_mirror(public_model, body, messages)
    if spec.endpoint == GEMINI_AISTUDIO_ENDPOINT:
        ais_resp = await _direct_aistudio_chat_response(
            spec, body, messages, stream_mode, request=request
        )
        return await _gemini_wrap_response_with_harness_mirror(ais_resp, harness_bridge)
    creds = _gemini_discover_credentials(allow_keychain=True)
    if not creds:
        err_no_creds = JSONResponse(
            {
                "error": {
                    "message": (
                        "No Gemini credentials found (checked VE_GEMINI_OAUTH_TOKENS, "
                        "Gemini.app Data/<active_user_alias>/auth, Keychain, and VE_GEMINI_API_KEYS)"
                    ),
                    "type": "gemini_config_error",
                }
            },
            status_code=503,
        )
        return await _gemini_wrap_response_with_harness_mirror(
            err_no_creds, harness_bridge
        )
    backend = _gemini_env_backend()
    client = GeminiHTTPClient(creds, backend=backend)
    base_payload = _gemini_base_payload(
        spec, body, messages, credential_id=creds[0].credential_id
    )
    if not stream_mode:
        comp_resp = await client.chat_completion(
            spec, base_payload, messages, request=request
        )
        return await _gemini_wrap_response_with_harness_mirror(
            comp_resp, harness_bridge
        )
    gen, err_resp = await client.chat_stream(
        spec, base_payload, messages, request=request
    )
    if err_resp is not None or gen is None:
        fail_resp = err_resp or JSONResponse(
            {"error": {"message": "Gemini stream failed"}}, status_code=502
        )
        return await _gemini_wrap_response_with_harness_mirror(
            fail_resp, harness_bridge
        )
    return await _gemini_wrap_response_with_harness_mirror(
        _opencode_sse_response(gen), harness_bridge
    )

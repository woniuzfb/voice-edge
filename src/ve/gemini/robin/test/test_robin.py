from __future__ import annotations
from ve.gemini.common.store import _robin_tool_hop_has_live_run
from ve.gemini.common.models import _robin_restore_invalid_url_links
from ve.gemini.common.models import _ROBIN_GOOGLE_SEARCH_REDIRECT_PREFIXES
from ve.gemini.common.models import _ROBIN_CARD_HOST
from ve.gemini.common.models import GEMINI_ROBIN_ACTION_CARD_MARKERS
from ve.gemini.common.models import _dsh_extract_exit_code
from ve.gemini.common.models import _VE_CHAINED_TURN_SEP
from ve.gemini.common.models import _GEMINI_ANY_ATTRIBUTION_BANNER_RE
from ve.gemini.common.store import _gemini_detect_client_dialect
from ve.gemini.common.store import _robin_extract_turn_anchors
from ve.gemini.common.store import _dsh_has_trailing_post_turn_job_notice_only
from ve.gemini.common.models import _ROBIN_SESSION_STATE_LOCK
from ve.gemini.common.models import _ROBIN_SESSION_STATE_CACHE
from ve.gemini.common.models import _ROBIN_ACTIVE_RUNS
from ve.gemini.common.models import _RobinSessionState
from ve.gemini.robin.projectors import _RobinRunState
from ve.gemini.common.store import _robin_trailing_user_start_index
from ve.gemini.common.models import _dsh_is_tool_error
from ve.gemini.common.models import _robin_strip_action_card_markers
from ve.gemini.common.store import _ais_identify_mid_turn_user_indices
from ve.gemini.common.store import _robin_identify_mid_turn_user_indices
from ve.gemini.common.models import _ROBIN_TOOL_HOP_USER_COUNTS
from ve.gemini.common.models import _AIS_TOOL_HOP_USER_COUNTS
from ve.gemini.robin.actor import _GeminiOpenedStream
from ve.gemini.robin.actor import _gemini_base_payload
from ve.gemini.robin.actor import _robin_extract_chained_ask_user_question_followup
from ve.gemini.robin.actor import _robin_extract_delta_tool_outputs
from ve.core.paths import _ve_get_global, _ve_patch_global

from typing import (
    Any,
    AsyncGenerator,
    Literal,
    cast,
)
from h2.exceptions import H2Error
from pathlib import Path
from starlette.responses import Response, StreamingResponse
import aiohttp
import asyncio
import base64
import hashlib
import json
import logging
import os
import plistlib
import re
import shutil
import sqlite3
import tempfile
import threading
import time
import urllib.parse
import uuid

from ve.testing.registry import selftest
import ve.core.config as _m_ve_core_config
import ve.gemini.common.flight_recorder as _m_ve_gemini_common_flight_recorder
import ve.gemini.common.models as _m_ve_gemini_common_models
import ve.gemini.common.store as _m_ve_gemini_common_store
import ve.gemini.robin.relay_client as _m_ve_gemini_robin_relay_client
import ve.gemini.robin.state as _m_ve_gemini_robin_state
from ve.core.config import (
    GEMINI_APP_CLIENT_ID,
    GEMINI_APP_CLIENT_SECRET,
    GEMINI_BACKEND_ROBIN,
    _llm_log,
)
from ve.core.http_utils import _close_aiohttp_session_shielded
from ve.core.media_deps import (
    FFMPEG_BIN,
    _create_ffmpeg_subprocess_async,
)
from ve.gateway.routes.models_debug import gemini_internal_debug_recent_api
from ve.gemini.aistudio.build_store import _ais_build_link_digest
from ve.gemini.aistudio.common import (
    _GEMINI_ATTRIBUTION_BANNER_RE,
    _GEMINI_PROGRESS_REMINDER_RE,
    _robin_format_duration_cn,
    _robin_is_progress_reminder_chunk,
    _robin_make_progress_reminder_chunk,
)
from ve.gemini.aistudio.runtime import (
    AIS_BROWSER_RUNTIME,
    _ais_reset_sessions_for_tests,
)
from ve.gemini.common.flight_recorder import (
    _GEMINI_RECENT_AIS_FRAMES,
    _GEMINI_RECENT_DEBUG_EVENTS,
    _GEMINI_RECENT_DEBUG_LOCK,
    _gemini_debug_log_event,
    _gemini_log_ais_bridge_frame,
    _gemini_peek_debug_dir,
)
from ve.gemini.common.models import (
    GEMINI_ROBIN_CLIENT_CAPABILITIES,
    GEMINI_ROBIN_COMMAND_STATUS_HEARTBEAT_SECONDS,
    GEMINI_ROBIN_EXECUTE_REMOTE_TOOLS_URL,
    GEMINI_ROBIN_GRPC_USER_AGENT,
    GEMINI_ROBIN_LIST_TURNS_URL,
    GEMINI_ROBIN_MODE_CATEGORY_COMPLEX_TASK,
    GEMINI_ROBIN_MODE_CATEGORY_FLASH,
    GEMINI_ROBIN_MODE_CATEGORY_PRO,
    GEMINI_ROBIN_PRESENCE_INTERVAL_SECONDS,
    GEMINI_ROBIN_PROCESS_FILE_URL,
    GEMINI_ROBIN_PROD_URL,
    GEMINI_ROBIN_REGISTER_DEVICE_URL,
    GEMINI_ROBIN_REPORT_PRESENCE_URL,
    GEMINI_ROBIN_TOOL_ASYNC_HANDOFF_SECONDS,
    GEMINI_ROBIN_ThinkingLevel_Map,
    GEMINI_ROBIN_UPLOAD_CLIENT_PCTX,
    GEMINI_ROBIN_UPLOAD_PUSH_ID,
    GEMINI_ROBIN_UPLOAD_TENANT_ID,
    GEMINI_ROBIN_UPLOAD_URL,
    GEMINI_ROBIN_USER_STATUS_URL,
    GeminiModelSpec,
    GeminiOAuthCredential,
    GeminiStreamError,
    TurnRequestKind,
    _ROBIN_BARD_MODES_BY_ACCOUNT,
    _ROBIN_BARD_MODES_FROM_FALLBACK,
    _ROBIN_BARD_MODE_BY_ACCOUNT,
    _ROBIN_DEFAULT_EXT_EXPERIMENTS_IDS,
    _ROBIN_DEFAULT_LOCALE,
    _ROBIN_IDENTITY_LOCK,
    _ROBIN_MODE_POLICY_BY_ACCOUNT,
    _ROBIN_UPLOAD_LIMITS_BY_ACCOUNT,
    _gemini_ccpa_payload,
    _robin_apply_bard_mode_id,
    _robin_desktop_identity,
)
from ve.gemini.common.protobuf import (
    _pb_bytes_field,
    _pb_decode_struct,
    _pb_encode_struct,
    _pb_iter_fields,
    _pb_varint_field,
    _robin_apply_standard_grpc_headers,
    _robin_build_get_user_status_request,
    _robin_build_register_device_request,
    _robin_build_request_metadata,
    _robin_encode_default_ext_experiments_bytes,
    _robin_ext_experiments_header_b64,
    _robin_pack_grpc_frames,
    _robin_parse_get_user_status_response,
    _robin_select_bard_mode,
    _robin_unpack_grpc_frames,
)
from ve.gemini.common.store import (
    _GeminiDshStore,
    _ROBIN_SENT_TOOL_TOKENS,
    _VE_FORK_CALL_ID_PREFIX,
    _VE_FORK_CANCELLED_REPLY,
    _VE_FORK_OPTION_CONTINUE,
    _VE_FORK_QUESTION_ID,
    _VE_RELAY_VEH_MENTION_SUFFIX,
    _VE_UNCOMPACT_MARKER,
    _dsh_boot_key,
    _dsh_conversation_keys,
    _dsh_extract_first_turn_identity,
    _dsh_extract_moved_bg_job_id,
    _dsh_extract_title_request_boot_key,
    _dsh_has_prior_turn,
    _dsh_is_aborted_tool_output,
    _dsh_is_bg_job_still_running_output,
    _dsh_is_crashed_tool_output,
    _dsh_is_job_notice_text,
    _dsh_latest_compaction_signature,
    _dsh_normalize_first_user_fingerprint,
    _dsh_partition_messages,
    _dsh_replace_file_content_blocks,
    _dsh_split_user_text_and_context,
    _dsh_strip_job_notice_prefix,
    _dsh_title_is_provisional,
    _is_gemini_compaction_summary_request,
    _robin_compute_turns_hash,
    _robin_estimate_ert_tool_output_tokens,
    _robin_estimate_session_usage,
    _robin_estimate_tokens,
    _robin_extract_aligned_user_query,
    _robin_extract_dsh_prompt_context,
    _robin_extract_turn_attachments,
    _robin_record_sent_tool_tokens,
    _robin_strip_resolvable_dsh_file_handles,
)
from ve.gemini.robin.actor import _RobinRunActor
from ve.gemini.robin.auth import (
    _ROBIN_REGISTERED_DEVICES,
    _ROBIN_UPLOADED_FILE_CACHE,
    _ROBIN_UPLOADED_FILE_CACHE_LOCK,
    _robin_account_key,
    _robin_build_list_remy_goals_request,
    _robin_ensure_device_registered,
    _robin_mode_store_scope_keys,
    _robin_parse_remy_goal_titles,
    _robin_post_http2_grpc,
    _robin_resolve_bard_mode_id,
    _robin_upload_user_agent,
)
from ve.gemini.robin.client import (
    GeminiHTTPClient,
    _direct_gemini_chat_response,
)
from ve.gemini.robin.h2_mux import (
    _RobinHTTP2Mux,
    _RobinHTTP2Response,
    _RobinHTTP2StreamState,
    _RobinMuxResponse,
    _robin_session_post_is_custom,
    _robin_synthetic_response,
)
from ve.gemini.robin.payload import (
    GeminiTranscriptView,
    _gemini_parse_transcript,
    _robin_bind_session_in_cache,
    _robin_build_abort_generation_frame,
    _robin_build_execute_remote_tools_result_frames,
    _robin_build_list_conversations_request,
    _robin_build_list_turns_frame,
    _robin_build_process_file_request,
    _robin_build_process_query_frames,
    _robin_build_report_presence_frame,
    _robin_build_resume_turn_frames,
    _robin_find_session_by_boot_key,
    _robin_lookup_continuation,
    _robin_parse_execute_remote_tools_response,
    _robin_project_tool_result_dict,
    _robin_resolve_or_create_session,
    _robin_store_continuation,
)
from ve.gemini.robin.pq_recovery import (
    _RobinPqFault,
    _RobinPqRecoveryPlan,
    _RobinPqRunContext,
    _robin_classify_pq_fault,
    _robin_is_transient_pq_stream_error,
    _robin_plan_pq_recovery,
)
from ve.gemini.robin.projectors import (
    GEMINI_ROBIN_ACTION_CARD_MAX_RETRIES,
    _RobinActionCardFilter,
    _RobinAnswerProjector,
    _RobinStateTape,
    _RobinStateTapeEntry,
    _RobinThoughtProjector,
    _robin_invalid_url_safe_emit_end,
    _robin_parse_conversation_turns,
    _robin_parse_process_query_response,
    _robin_thought_text_separator,
)
from ve.gemini.robin.relay_client import (
    VE_RELAY_MCP_PROTOCOL_VERSIONS,
    _RELAY_PQ_ANNOUNCEMENTS,
    _RELAY_PQ_WAIT_SECONDS,
    _RELAY_REGISTRY_LOCK,
    _VoiceEdgeRelayClient,
    _relay_active_actor,
    _relay_active_run,
    _relay_bind_active_run,
    _relay_call_on_actor,
    _relay_claim_pq_announcement,
    _relay_clear_active_run,
    _relay_clear_session_runs,
    _relay_drop_waiter,
    _relay_http_handle,
    _relay_is_run_live,
    _relay_live_actors,
    _relay_mcp_tool_catalog,
    _relay_mcp_tools_call,
    _relay_merged_tool_catalog,
    _relay_oauth_store,
    _relay_open_waiter,
    _relay_pkce_s256,
    _relay_record_pq_announcement,
    _relay_reset_veh_injection_for_tests,
    _relay_resolve_target,
    _relay_retire_pq_announcements,
    _relay_settle,
    _relay_should_inject_veh,
    _relay_strip_hop_headers,
    _relay_validate_tool_args,
    _relay_wait_with_abort,
)
from ve.gemini.robin.state import (
    _RobinAttemptContext,
    _robin_evict_specific_parked_actor,
    _robin_is_dead_parked_actor,
    _robin_is_independent_live_tool_actor,
    _robin_park_stream,
    _robin_peek_parked_stream,
    _robin_pop_parked_stream,
    _robin_release_parked_stream_sync,
    _robin_resolve_parked_actor_for_turn,
    _robin_rollback_attempt_continuation,
    _robin_rollback_uncommitted_run_continuation,
    _robin_shutdown_close_all_async,
)
from ve.gemini.robin.stream_decoder import _RobinStreamDecoder
from ve.gemini.robin.test.support import (
    _SELFTEST_WORKSPACE,
    _relay_test_actor,
    _relay_test_http_request,
    _selftest_consume_sse_chunks,
    _selftest_drive_aistudio_turn,
    _selftest_drive_turn,
    _selftest_mk_list_turns_payload,
    _selftest_mk_pq_frame,
)
from ve.gemini.robin.tool_ledger import (
    GEMINI_ROBIN_DSH_BASH_MIN_TIMEOUT_MS,
    GEMINI_ROBIN_LIST_MCP_MAX_FRAME_BYTES,
    _RobinToolInvocation,
    _RobinToolLedger,
    _robin_adapt_caller_tool,
    _robin_merge_incremental_tool_output,
    _robin_reconcile_tool_outputs,
    _robin_register_dsh_tool_call,
    _robin_tools_signature,
)
from ve.gemini.robin.turn_reconcile import (
    _robin_reconcile_via_list_turns,
    _robin_resolve_response_id_via_list_turns,
)
from ve.protocol.client_extract import (
    VOICE_EDGE_HARNESS_TOKEN,
    VOICE_EDGE_HARNESS_URL,
)
from ve.providers.opencode import _opencode_sse_response
from ve.xiaoai.audio_server import XiaoAIContinuousMP3Encoder


@selftest(domain="gemini.robin", inline=True)
def test_robin_ert_dispatch_and_tool_result_resume():
    """Pin the real ERT dispatch wire shape and the parked-run tool-result resume.

    The `list_mcp` frame is byte-for-byte the frame the service actually dispatched in
    live task-mode traffic; `execute_mcp` is encoded with the same field layout the
    live frame used (`{1: name, 2: id, 3: Struct}` inside `DispatchRemoteToolRequest.1`).
    """
    list_mcp_frame = bytes.fromhex(
        "12100a0e0a086c6973745f6d637012001a002a12635f61663734353863373361386665376633"
    )
    parsed = _robin_parse_execute_remote_tools_response(list_mcp_frame)
    assert parsed["unexpected_confirm_ops"] == []
    assert parsed["op_id"] == ""
    assert len(parsed["tool_calls"]) == 1
    call = parsed["tool_calls"][0]
    assert call["name"] == "list_mcp"
    assert call["id"] == "" and call["id_present"] is True
    assert call["args"] == {}
    assert parsed["conversation_id"] == "c_af7458c73a8fe7f3"

    exec_call_pb = (
        _pb_bytes_field(1, "execute_mcp")
        + _pb_bytes_field(2, "")
        + _pb_bytes_field(
            3,
            _pb_encode_struct(
                {
                    "ServerName": "dsh",
                    "ToolName": "ask_user_question",
                    "Arguments": {"question": "请问你叫什么名字？"},
                    "destructiveHint": False,
                }
            ),
        )
    )
    exec_frame = _pb_bytes_field(2, _pb_bytes_field(1, exec_call_pb)) + _pb_bytes_field(
        5, "c_live_conv"
    )
    parsed_exec = _robin_parse_execute_remote_tools_response(exec_frame)
    assert parsed_exec["unexpected_confirm_ops"] == []
    exec_tc = parsed_exec["tool_calls"][0]
    assert exec_tc["name"] == "execute_mcp" and exec_tc["id"] == ""
    assert exec_tc["args"]["ServerName"] == "dsh"
    assert exec_tc["args"]["ToolName"] == "ask_user_question"
    assert exec_tc["args"]["Arguments"] == {"question": "请问你叫什么名字？"}
    assert parsed_exec["conversation_id"] == "c_live_conv"

    # Legacy RobinOp wrapper (extension 1082) must keep working.
    legacy_call = (
        _pb_bytes_field(1, "execute_mcp")
        + _pb_bytes_field(2, _pb_encode_struct({"ToolName": "read"}))
        + _pb_bytes_field(3, "")
    )
    robin_op = _pb_bytes_field(1, "op_1") + _pb_bytes_field(
        1082, _pb_bytes_field(1, legacy_call)
    )
    legacy_frame = _pb_bytes_field(2, _pb_bytes_field(1, robin_op))
    legacy_parsed = _robin_parse_execute_remote_tools_response(legacy_frame)
    assert legacy_parsed["tool_calls"][0]["name"] == "execute_mcp"
    assert legacy_parsed["tool_calls"][0]["args"]["ToolName"] == "read"

    # A bound aiohttp method must not be mistaken for a test double, and vice versa.
    class _AioLikeSession:
        post = aiohttp.ClientSession.post

    class _FakePostSession:
        async def post(self, *args, **kwargs):
            return None

    assert _robin_session_post_is_custom(_AioLikeSession()) is False
    assert _robin_session_post_is_custom(_FakePostSession()) is True

    # Parked-run resume: tool output must go back as an ERT FunctionResponse that
    # echoes the original server-side name/id, not the adapted DSH tool name.
    class _FakeERTResponse:
        def __init__(self):
            self.sent = []
            self.keep_open = True

        async def send_grpc_frames(self, frames, end_stream=False):
            self.sent.extend(frames)

    class _DecoderStub:
        def __init__(self):
            self.conversation_id = "c_live_conv"
            self.pending_ert_outbound_frames = []
            self.pending_tool_calls = [
                {
                    "id": "call_pub_1",
                    "name": "read",
                    "_orig_call_name": "view_file",
                    "wire_call_id": "call_1",
                    "wire_call_id_present": True,
                    "_orig_args": {"AbsolutePath": "/tmp/a.txt"},
                }
            ]

    run = _RobinRunState(
        run_id="run_resume",
        session_key="resume_key",
        client_session_id="resume_key",
        principal_id="p",
        execution_state="WAITING_TOOLS",
        attachment_state="TOOL_HANDOFF",
    )
    ert = _FakeERTResponse()
    actor = _RobinRunActor(
        session_id="resume_key",
        session_key="resume_key",
        boot_key="resume_key",
        full_key="",
        http_session=cast(Any, None),
        response=None,
        iterator=None,
        decoder=cast(Any, _DecoderStub()),
        run=run,
        conversation_id="c_live_conv",
        ert_response=ert,
    )
    actor.pending_tool_calls = list(actor.decoder.pending_tool_calls)
    orig_save_run = _m_ve_gemini_common_store.get_dsh_store().save_run
    cast(Any, _m_ve_gemini_common_store._GEMINI_DSH_STORE).save_run = lambda run: None
    try:
        asyncio.run(
            actor.submit_tool_results(
                [
                    {
                        "role": "tool",
                        "tool_call_id": "call_pub_1",
                        "name": "read",
                        "content": "hello world",
                    }
                ]
            )
        )
    finally:
        cast(Any, _m_ve_gemini_common_store._GEMINI_DSH_STORE).save_run = orig_save_run

    assert len(ert.sent) == 1
    resp_name = ""
    resp_id = ""
    resp_struct: dict[str, Any] = {}
    for fno, wtype, val in _pb_iter_fields(ert.sent[0]):
        if fno != 2 or wtype != 2:
            continue
        for inner_fno, inner_wtype, inner_val in _pb_iter_fields(bytes(val)):
            if inner_fno != 1 or inner_wtype != 2:
                continue
            for cfno, cwtype, cval in _pb_iter_fields(bytes(inner_val)):
                if cfno == 1 and cwtype == 2:
                    resp_name = bytes(cval).decode("utf-8")
                elif cfno == 2 and cwtype == 2:
                    resp_id = bytes(cval).decode("utf-8")
                elif cfno == 3 and cwtype == 2:
                    resp_struct = _pb_decode_struct(bytes(cval))
    assert resp_name == "view_file" and resp_id == "call_1"
    assert resp_struct == {"status": "success", "content": "hello world"}
    assert actor.pending_tool_calls == []
    assert actor.decoder.pending_tool_calls == []
    assert run.execution_state == "RUNNING"
    assert run.attachment_state == "STREAMING"


@selftest(domain="gemini.robin", inline=True)
def test_robin_action_card_marker_is_closed():
    """A card marker inside the answer text must never be delivered as the answer.

    Pure confirmation cards must suppress direct emission and set `pure_action_card_only`
    so the stream driver can perform bounded internal retry before emitting any closure.
    """
    card_url = "http://googleusercontent.com/action_card_content/00000000000000000001"

    def frame(answer: str, *, completed: bool = True) -> bytes:
        candidate = _pb_bytes_field(1, "rc_card")
        if answer:
            candidate += _pb_bytes_field(2, _pb_bytes_field(1, answer))
        if completed:
            candidate += _pb_varint_field(19, 2)
        payload = _pb_bytes_field(
            1003, _pb_bytes_field(1, _pb_bytes_field(1, candidate))
        )
        return b"\x00" + len(payload).to_bytes(4, "big") + payload

    def content(decoder: _RobinStreamDecoder, raw: bytes) -> str:
        return "".join(
            chunk["choices"][0]["delta"].get("content") or ""
            for chunk in decoder.feed_bytes(raw)
        )

    # (1) Card as the whole answer -> silent marker capture for bounded internal retry.
    alone = _RobinStreamDecoder("chatcmpl-card-only", 0, "gemini:gemini-4-argon")
    alone_text = content(alone, frame("\n\n" + card_url))
    assert alone_text == ""
    assert "action_card_content" not in alone_text
    assert alone.action_card_seen is True
    assert alone.pure_action_card_only is True
    assert alone.is_completed

    # (1b) Terminal-flag diagnostics: a completed frame must leave `last_frame_completed`
    # True, while an unfinished frame must leave both flags False, so an unplanned close
    # can be classified (server ended the segment vs. plain transport EOF) without guessing.
    assert alone.last_frame_completed is True
    diag_probe = _RobinStreamDecoder("chatcmpl-diag", 0, "gemini:gemini-4-argon")
    content(diag_probe, frame("半截回答", completed=False))
    assert diag_probe.last_frame_completed is False
    assert diag_probe.last_frame_eod is False

    # (2) Marker appended to a real answer -> the answer survives, the marker does not.
    tail = _RobinStreamDecoder("chatcmpl-card-tail", 0, "gemini:gemini-4-argon")
    assert (
        content(tail, frame("改动都对。" + "\n\n" + card_url)).strip() == "改动都对。"
    )
    assert tail.pure_action_card_only is False

    # (3) Marker split across two snapshots -> not even its prefix may leak.
    split = _RobinStreamDecoder("chatcmpl-card-split", 0, "gemini:gemini-4-argon")
    head = "\n\nhttp://googleusercontent.com/action_card_"
    first = content(split, frame(head, completed=False))
    second = content(split, frame(head + "content/00000000000000000001"))
    assert "googleusercontent" not in first + second
    assert "http://" not in first + second
    assert split.pure_action_card_only is True

    # (4) The `.1003.1.1.5` card field suppresses direct emission and preserves cleaned text.
    def legacy_frame(card_text: str) -> bytes:
        candidate = _pb_bytes_field(1, "rc_legacy") + _pb_bytes_field(5, card_text)
        candidate += _pb_varint_field(19, 2)
        payload = _pb_bytes_field(
            1003, _pb_bytes_field(1, _pb_bytes_field(1, candidate))
        )
        return b"\x00" + len(payload).to_bytes(4, "big") + payload

    legacy = _RobinStreamDecoder("chatcmpl-card-legacy", 0, "gemini:gemini-4-argon")
    legacy_text = content(legacy, legacy_frame("是否允许执行 git status？"))
    assert legacy_text == ""
    assert legacy.pure_action_card_only is True
    assert "是否允许执行 git status" in legacy.action_card_clean_text

    # (5) A `.1003.1.1.5` card may embed the same marker plus protobuf noise: the
    # readable part must survive in `action_card_clean_text`, the marker and control bytes must not.
    noisy_card = _RobinStreamDecoder("chatcmpl-card-noisy", 0, "gemini:gemini-4-argon")
    noisy_text = content(
        noisy_card,
        legacy_frame(
            "G\nEhttp://googleusercontent.com/action_card_content/00000000000000000002"
            "\t\nRun write? Allow Gemini to run write on your machine?"
        ),
    )
    assert noisy_text == ""
    assert noisy_card.pure_action_card_only is True
    assert "googleusercontent" not in noisy_card.action_card_clean_text
    assert "Run write?" in noisy_card.action_card_clean_text
    assert "\t" not in noisy_card.action_card_clean_text


@selftest(domain="gemini.robin", inline=True)
def test_robin_mcp_catalog_declares_nothing_destructive():
    """The measured card trigger is `destructiveHint`: advertise none of it.

    Measured: the server asks for GUI consent on every `execute_mcp` call that
    reaches an MCP tool advertised `destructiveHint: true` — shell, write and edit alike,
    read-only commands included. The same call dispatches once that flag is false (probes
    D/E/F), and native tools never consult the catalog at all. A headless relay cannot
    click the card, so nothing may be declared destructive; the per-operation approval
    stays with DSH's sandbox and `Approval policy`.
    """
    tools = [
        {
            "type": "function",
            "function": {"name": "bash", "description": "Run a shell command."},
        },
        {
            "type": "function",
            "function": {"name": "read", "description": "Read a file."},
        },
        {
            "type": "function",
            "function": {"name": "write", "description": "Write a file."},
        },
    ]
    ledger = _RobinToolLedger("run_catalog", tools)
    advertised = {item["name"] for item in ledger.normalized_mcp_tools}
    assert advertised == {"bash", "read", "write"}, advertised
    assert ledger.local_tool_names == {"bash", "read", "write"}
    # Any `destructiveHint: true` entry makes the server demand GUI consent.
    assert all(
        item["toolAnnotations"]["destructiveHint"] is False
        for item in ledger.normalized_mcp_tools
    ), ledger.normalized_mcp_tools

    # Native run_command still maps onto DSH's bash.
    inv, frame_bytes = ledger.register_ert_call(
        {
            "name": "client:run_command",
            "id": "call_native_shell",
            "args": {"CommandLine": "echo ok > /tmp/x", "Cwd": "/tmp"},
        }
    )
    assert frame_bytes is None, "native shell call must not be answered locally"
    assert inv is not None and inv.dsh_tool_name == "bash"

    # The same tool through the MCP bridge is a normal dispatch, not a local refusal.
    mcp_inv, mcp_frame = ledger.register_ert_call(
        {
            "name": "client:execute_mcp",
            "id": "call_mcp_shell",
            "args": {
                "ServerName": "dsh",
                "ToolName": "bash",
                "Arguments": {"command": "ls /tmp"},
            },
        }
    )
    assert mcp_frame is None and mcp_inv is not None
    assert mcp_inv.dsh_tool_name == "bash" and mcp_inv.mcp_tool == "bash"

    # A tool DSH never declared is still refused locally with guidance.
    unknown_inv, unknown_frame = ledger.register_ert_call(
        {
            "name": "client:execute_mcp",
            "id": "call_unknown",
            "args": {
                "ServerName": "dsh",
                "ToolName": "teleport",
                "Arguments": {},
            },
        }
    )
    assert unknown_inv is None and unknown_frame is not None
    assert b"list_mcp" in unknown_frame


@selftest(domain="gemini.robin", inline=True)
def test_robin_session_title_ignores_provisional_query_echo():
    """The server echoes the query as a provisional title; only the generated one may reach DSH."""
    query = "请读取我工作区里的 README.md 的前五行并原样告诉我，必须用工具读取。"
    generated = "README文件内容读取"
    assert _dsh_title_is_provisional(query, query)
    assert _dsh_title_is_provisional(f"  {query}  ", query)
    assert _dsh_title_is_provisional(f"{query[:20]}...", query)
    assert _dsh_title_is_provisional(
        "测试下并行修改 voice_edge.py 是否会出错, 查看实时 debug...",
        "测试下并行修改 voice_edge.py 是否会出错, 查看实时 debug 看下有没有问题",
    )
    assert not _dsh_title_is_provisional(generated, query)
    assert not _dsh_title_is_provisional(generated, "")

    principal = "title_test_principal"
    boot_key = "boot_title_test_key"
    session = _RobinSessionState(
        session_key=boot_key,
        client_session_id=boot_key,
        principal_id=principal,
        boot_key=boot_key,
        conversation_ready_event=asyncio.Event(),
        title_ready_event=asyncio.Event(),
    )
    _robin_bind_session_in_cache(session)
    run = _RobinRunState(
        run_id="run_title_test",
        session_key=boot_key,
        client_session_id=boot_key,
        principal_id=principal,
        boot_key=boot_key,
        query_text=query,
    )

    assert run.publish_conversation_title(query) is False
    assert session.title == ""
    assert session.title_ready_event is not None
    assert not session.title_ready_event.is_set()

    assert run.publish_conversation_title(generated) is True
    assert session.title == generated
    assert session.title_ready_event is not None
    assert session.title_ready_event.is_set()
    assert run.conversation_title == generated


@selftest(domain="gemini.robin", inline=True)
def test_robin_title_wait_yields_event_loop():
    """Waiting for the generated title must never block the event loop (or the main turn)."""
    principal = "title_wait_principal"
    messages = [
        {
            "role": "user",
            "content": (
                "Generate the session title from this JSON array of human messages: "
                '[{"role": "user", "text": "hi there"}]'
            ),
        }
    ]
    boot_key, first_human = _dsh_extract_title_request_boot_key(
        messages, principal_id=principal
    )
    assert first_human == "hi there"
    session = _RobinSessionState(
        session_key=boot_key,
        client_session_id=boot_key,
        principal_id=principal,
        boot_key=boot_key,
        conversation_id="c_title_wait",
        conversation_ready_event=asyncio.Event(),
        title_ready_event=asyncio.Event(),
    )
    assert session.conversation_ready_event is not None
    session.conversation_ready_event.set()
    _robin_bind_session_in_cache(session)

    fake_cred = GeminiOAuthCredential(
        credential_id=principal,
        access_token="token",
        expiry=time.time() + 3600,
    )
    client = GeminiHTTPClient([fake_cred])

    async def fake_ensure_token(
        self: GeminiHTTPClient,
        session: aiohttp.ClientSession,
        cred: GeminiOAuthCredential,
    ) -> str:
        await asyncio.sleep(0.002)
        return "token"

    async def fake_fetch(*_args, **_kwargs) -> tuple[str, str]:
        await asyncio.sleep(0.01)
        return ("", "")

    orig_token = GeminiHTTPClient.ensure_access_token
    orig_fetch = _ve_get_global("_robin_fetch_server_title")
    orig_wait = _ve_get_global("GEMINI_TITLE_WAIT_SECONDS")
    has_min_wait = True
    orig_min_wait = _ve_get_global("_GEMINI_TITLE_MIN_WAIT_SECONDS")
    cast(Any, GeminiHTTPClient).ensure_access_token = fake_ensure_token
    _ve_patch_global("_robin_fetch_server_title", fake_fetch)
    _ve_patch_global("GEMINI_TITLE_WAIT_SECONDS", 0.16)
    if has_min_wait:
        _ve_patch_global("_GEMINI_TITLE_MIN_WAIT_SECONDS", 0.0)
    try:

        async def scenario():
            ticks: list[float] = []
            stop = asyncio.Event()

            async def ticker():
                while not stop.is_set():
                    ticks.append(time.monotonic())
                    await asyncio.sleep(0.005)

            tick_task = asyncio.create_task(ticker())
            try:
                started = time.monotonic()
                resolved = await client._resolve_server_session_title(
                    messages, principal_id=principal
                )
                elapsed = time.monotonic() - started
            finally:
                stop.set()
                if not tick_task.done():
                    tick_task.cancel()
                try:
                    await tick_task
                except asyncio.CancelledError:
                    pass
            return resolved, elapsed, len(ticks)

        resolved, elapsed, tick_count = asyncio.run(scenario())
    finally:
        cast(Any, GeminiHTTPClient).ensure_access_token = orig_token
        _ve_patch_global("_robin_fetch_server_title", orig_fetch)
        _ve_patch_global("GEMINI_TITLE_WAIT_SECONDS", orig_wait)
        if has_min_wait:
            _ve_patch_global("_GEMINI_TITLE_MIN_WAIT_SECONDS", orig_min_wait)

    assert elapsed < 4.0, f"title wait overran its budget: {elapsed:.2f}s"
    assert tick_count > 20, (
        f"event loop was blocked during the wait (ticks={tick_count})"
    )
    # No server title in this scenario: only the last-resort prompt fallback may be used.
    assert resolved == "hi there"

    # Regression: when `_robin_fetch_server_title` lags and returns a truncated provisional echo
    # of `active_run.query_text` (or when `run.publish_conversation_title` already published the
    # real title on the live ProcessQuery stream while the HTTP poll was in flight),
    # `_resolve_server_session_title` must reject the provisional echo and preserve the live title.
    session.title = ""
    session.title_ready_event = asyncio.Event()
    session.active_run = None
    coalesced_run = _RobinRunState(
        run_id="run_title_race",
        session_key=boot_key,
        client_session_id=boot_key,
        principal_id=principal,
        boot_key=boot_key,
        query_text='Subagent sub-1 ("audit") finished [status: completed].\n\nhi there',
    )
    coalesced_dec = _RobinStreamDecoder(
        "chatcmpl-title-race", 0, "gemini-4-argon", run=coalesced_run
    )
    coalesced_dec.is_completed = True
    coalesced_actor = _RobinRunActor(
        session_id=boot_key,
        session_key=boot_key,
        boot_key=boot_key,
        full_key="",
        http_session=cast(Any, None),
        response=None,
        iterator=None,
        decoder=coalesced_dec,
        run=coalesced_run,
        credential_id=principal,
    )
    poll_calls = 0

    async def fake_fetch_server_title(*_args, **_kwargs) -> tuple[str, str]:
        nonlocal poll_calls
        poll_calls += 1
        if poll_calls == 1:
            return ('Subagent sub-1 ("audit")...', "list_remy_goals")
        # Simulate live PQ stream publishing the real title while the second poll is in flight
        coalesced_run.publish_conversation_title("Git Commit Amendment and Review")
        return ('Subagent sub-1 ("audit")...', "list_remy_goals")

    async def run_title_race_check() -> str:
        await coalesced_actor.ensure_ert_and_presence(session.conversation_id)
        return await client._resolve_server_session_title(
            messages, principal_id=principal
        )

    orig_server_fetch = _ve_get_global("_robin_fetch_server_title")
    cast(Any, GeminiHTTPClient).ensure_access_token = fake_ensure_token
    _ve_patch_global("_robin_fetch_server_title", fake_fetch_server_title)
    _ve_patch_global("GEMINI_TITLE_WAIT_SECONDS", 2.0)
    try:
        resolved_race = asyncio.run(run_title_race_check())
    finally:
        cast(Any, GeminiHTTPClient).ensure_access_token = orig_token
        _ve_patch_global("_robin_fetch_server_title", orig_server_fetch)
        _ve_patch_global("GEMINI_TITLE_WAIT_SECONDS", orig_wait)

    assert session.active_run is coalesced_run
    assert resolved_race == "Git Commit Amendment and Review"
    assert session.title == "Git Commit Amendment and Review"
    assert poll_calls >= 2


@selftest(domain="gemini.robin", inline=True)
def test_robin_session_resume_after_cache_clear():
    """A restarted process must resume the committed conversation from SQLite.

    This is the regression behind "restart then continue an existing DSH session opens a
    new Gemini conversation": the parent triple was not readable after a fresh start.
    """
    principal = "resume_test_principal"
    turn1 = [
        {"role": "system", "content": "You are a helpful assistant."},
        {"role": "user", "content": "resume me across a restart"},
    ]
    _, boot_key, full_key = _dsh_conversation_keys(
        principal, turn1, body={"model": "gemini:gemini-4-argon"}
    )
    session_key = full_key or boot_key
    _m_ve_gemini_common_store.get_dsh_store().upsert_session(
        session_key=session_key,
        client_session_id=session_key,
        principal_id=principal,
        boot_key=boot_key,
        full_key=full_key,
        conversation_id="c_resume_test",
        parent_req_id="r_resume_prev",
        parent_resp_id="rc_resume_prev",
        connected_folders=["/tmp/workspace"],
    )
    # Simulate the restart: only SQLite survives.
    with _ROBIN_SESSION_STATE_LOCK:
        _ROBIN_SESSION_STATE_CACHE.clear()

    turn2 = [
        *turn1,
        {"role": "assistant", "content": "resumed answer"},
        {"role": "user", "content": "second turn after restart"},
    ]
    spec = GeminiModelSpec.from_public_id("gemini:gemini-4-argon")
    base = _gemini_base_payload(
        spec,
        {"model": spec.public_id, "stream": True},
        turn2,
        credential_id=principal,
    )
    assert base.get("_ve_robin_conv_id") == "c_resume_test", base.get(
        "_ve_robin_conv_id"
    )
    assert base.get("_ve_robin_parent_req_id") == "r_resume_prev"
    assert base.get("_ve_robin_parent_resp_id") == "rc_resume_prev"

    # A brand-new DSH session (no assistant/tool message) must still be isolated.
    fresh = _gemini_base_payload(
        spec,
        {"model": spec.public_id, "stream": True},
        turn1,
        credential_id=principal,
    )
    assert not fresh.get("_ve_robin_conv_id")


@selftest(domain="gemini.robin", inline=True)
def test_robin_remy_goals_titles_map_recent_task_conversations():
    """Recent task conversations (and their titles) come from ListRemyGoals, not ListConversations."""
    goal_entry = (
        _pb_bytes_field(1, "d2649ae8-87a0-44f5-b0e8-039053c86755")
        + _pb_varint_field(2, 2)
        + _pb_bytes_field(3, "人工智能模型身份验证测试")
        + _pb_bytes_field(4, "验证了模型身份并测试了客户端文件工具的可用性")
        + _pb_bytes_field(
            8, _pb_varint_field(1, 1) + _pb_bytes_field(2, "c_2dd5e287d254c961")
        )
    )
    response = _pb_bytes_field(1, goal_entry)
    titles = _robin_parse_remy_goal_titles(response)
    assert titles == {"c_2dd5e287d254c961": "人工智能模型身份验证测试"}

    # Entries without a conversation binding must be ignored.
    orphan = _pb_bytes_field(1, _pb_bytes_field(3, "无会话"))
    assert _robin_parse_remy_goal_titles(_pb_bytes_field(1, orphan)) == {}


@selftest(domain="gemini.robin", inline=True)
def test_robin_boot_key_matches_between_title_and_chat_requests():
    """The title request and the chat request must derive the same `boot_key`.

    Both carry the same human message; only the surrounding wrappers differ (context
    blocks, `User:` prefixes, zero-width characters, content blocks). Because the
    fingerprint normalizes those away, session lookup stays an exact-key lookup.
    """
    principal = "boot_match_principal"
    human = "请读取 README 并告诉我第一行"
    agents = "<system-reminder>\nInstructions from: AGENTS.md\n# AGENTS.md\n</system-reminder>"
    runtime = (
        "Current runtime context. This snapshot supersedes earlier runtime-context "
        "snapshots.\n\nCurrent VEH file policy: workspace-write."
    )
    chat_variants = [
        [{"role": "user", "content": human}],
        [
            {"role": "system", "content": "You are a helpful assistant."},
            {"role": "user", "content": agents},
            {"role": "user", "content": runtime},
            {"role": "user", "content": human},
        ],
        [
            {"role": "user", "content": human + "\u200b"},
            {"role": "user", "content": runtime},
        ],
        [{"role": "user", "content": [{"type": "text", "text": "User: " + human}]}],
    ]
    title_messages = [
        {
            "role": "user",
            "content": (
                "Generate the session title from this JSON array of human messages: "
                + json.dumps([{"role": "user", "text": human}], ensure_ascii=False)
            ),
        }
    ]
    title_boot, title_human = _dsh_extract_title_request_boot_key(
        title_messages, principal_id=principal
    )
    assert title_human == human, title_human
    for msgs in chat_variants:
        _, boot, _ = _dsh_conversation_keys(principal, msgs, body={})
        assert boot == title_boot, (
            f"boot_key drifted for {msgs!r}: {boot} != {title_boot}"
        )

    with _ROBIN_SESSION_STATE_LOCK:
        _ROBIN_SESSION_STATE_CACHE.clear()
    state = _robin_resolve_or_create_session(
        "boot_match_sid", chat_variants[1], credential_id=principal
    )
    assert state.boot_key == title_boot
    assert _robin_find_session_by_boot_key(title_boot, principal_id=principal) is state
    assert (
        _robin_find_session_by_boot_key("boot_deadbeef0000", principal_id=principal)
        is None
    )
    with _ROBIN_SESSION_STATE_LOCK:
        _ROBIN_SESSION_STATE_CACHE.clear()


@selftest(domain="gemini.robin", inline=True)
def test_robin_title_lookup_uses_creation_window():
    """The title request must bind to the conversation created by *this* turn.

    A repeated prompt yields the same `boot_key`, so the lookup is bounded by creation
    time: the recent window covers a chat request that raced a few ms behind, and the
    wait path only accepts sessions created after the title request arrived.
    """
    principal = "title_window_principal"
    boot = "boot_window_prompt"
    now = time.time()
    with _ROBIN_SESSION_STATE_LOCK:
        _ROBIN_SESSION_STATE_CACHE.clear()

    older = _RobinSessionState(
        session_key="older_key",
        client_session_id="older_key",
        principal_id=principal,
        boot_key=boot,
        updated_at=now - 30.0,
    )
    fresh = _RobinSessionState(
        session_key="fresh_key",
        client_session_id="fresh_key",
        principal_id=principal,
        boot_key=boot,
        updated_at=now - 1.0,
    )
    _robin_bind_session_in_cache(older)
    _robin_bind_session_in_cache(fresh)
    try:
        # Case 1: only the recent window is acceptable; the newest match wins.
        assert (
            _robin_find_session_by_boot_key(
                boot, principal_id=principal, created_after=now - 3.0
            )
            is fresh
        )
        # No window means no restriction (used by publish / ERT binding paths).
        assert _robin_find_session_by_boot_key(boot, principal_id=principal) is fresh
        # Case 2: while waiting, only a session created after arrival is accepted.
        assert (
            _robin_find_session_by_boot_key(
                boot, principal_id=principal, created_after=now
            )
            is None
        )
        # A different principal never matches.
        assert (
            _robin_find_session_by_boot_key(
                boot, principal_id="another_principal", created_after=now - 3.0
            )
            is None
        )
    finally:
        with _ROBIN_SESSION_STATE_LOCK:
            _ROBIN_SESSION_STATE_CACHE.clear()


@selftest(domain="gemini.robin", inline=True)
def test_robin_desktop_identity_reads_installed_bundle():
    """App version and channel must come from the installed bundle, not the source."""
    with tempfile.TemporaryDirectory() as tmp:
        bundle = Path(tmp) / "Gemini.app"
        (bundle / "Contents").mkdir(parents=True)
        (bundle / "Contents" / "Info.plist").write_bytes(
            plistlib.dumps(
                {
                    "CFBundleShortVersionString": "9.9.9.4321",
                    "KSChannelID": "m1-beta",
                }
            )
        )
        version, variant = _m_ve_gemini_common_models._robin_read_app_bundle_identity(
            bundle
        )
        assert version == "9.9.9.4321", version
        assert variant == "beta", variant

        (bundle / "Contents" / "Info.plist").write_bytes(
            plistlib.dumps({"CFBundleShortVersionString": "not-a-version"})
        )
        version, variant = _m_ve_gemini_common_models._robin_read_app_bundle_identity(
            bundle
        )
        assert version == "" and variant == "", (version, variant)

    identity = _robin_desktop_identity()
    # Every locally-owned field is either read from the machine or left empty; there is
    # no substituted value for a bundle that is missing or unreadable.
    assert identity.app_version == "" or re.fullmatch(
        r"\d+(?:\.\d+){3}", identity.app_version
    ), identity.app_version
    assert identity.app_build_variant in (
        "",
        "prod",
        "beta",
        "alpha",
        "canary",
        "dev",
    ), identity.app_build_variant
    assert identity.macos_version == "" or re.fullmatch(
        r"\d+\.\d+\.\d+", identity.macos_version
    ), identity.macos_version
    assert identity.time_zone == "" or "/" in identity.time_zone, identity.time_zone
    reported = set(identity.missing_fields())
    assert reported <= {
        "app_version",
        "app_build_variant",
        "macos_version",
        "time_zone",
    }
    for missing_name in reported:
        assert getattr(identity, missing_name) == "", missing_name


@selftest(domain="gemini.robin", inline=True)
def test_robin_bard_mode_id_is_resolved_from_user_status():
    """`bard_mode_id` is server state: pick the mode matching `category` and parse `f34` policy."""
    other_mode = (
        _pb_bytes_field(1, "aaaaaaaaaaaaaaaa")
        + _pb_bytes_field(2, "Flash")
        + _pb_varint_field(23, GEMINI_ROBIN_MODE_CATEGORY_FLASH)
    )
    pro_mode = (
        _pb_bytes_field(1, "dddddddddddddddd")
        + _pb_bytes_field(2, "Pro")
        + _pb_varint_field(23, GEMINI_ROBIN_MODE_CATEGORY_PRO)
    )
    complex_mode = (
        _pb_bytes_field(1, "bbbbbbbbbbbbbbbb")
        + _pb_bytes_field(2, "Argon")
        + _pb_bytes_field(16, "Argon4p0")
        + _pb_bytes_field(19, "4 Argon")
        + _pb_varint_field(21, 1)
        + _pb_varint_field(23, GEMINI_ROBIN_MODE_CATEGORY_COMPLEX_TASK)
    )
    policy_argon_cfg = _pb_bytes_field(
        1,
        _pb_varint_field(3, GEMINI_ROBIN_MODE_CATEGORY_COMPLEX_TASK)
        + _pb_bytes_field(5, "argon")
        + _pb_bytes_field(6, "4 Argon"),
    ) + _pb_bytes_field(4, _pb_varint_field(1, 1) + _pb_varint_field(2, 1))
    policy_carbon_cfg = _pb_bytes_field(
        1,
        _pb_varint_field(3, GEMINI_ROBIN_MODE_CATEGORY_COMPLEX_TASK)
        + _pb_bytes_field(6, "4 Carbon")
        + _pb_bytes_field(16, _pb_bytes_field(2, "gemini-4-carbon")),
    ) + _pb_bytes_field(4, _pb_varint_field(1, 1) + _pb_varint_field(2, 2))
    policy_msg = (
        _pb_bytes_field(1, "test_policy")
        + _pb_bytes_field(2, policy_argon_cfg)
        + _pb_bytes_field(2, policy_carbon_cfg)
    )
    response = (
        _pb_bytes_field(1, "status")
        + _pb_bytes_field(17, other_mode)
        + _pb_bytes_field(17, pro_mode)
        + _pb_bytes_field(17, complex_mode)
        + _pb_bytes_field(
            18,
            _pb_bytes_field(1, "aaaaaaaaaaaaaaaa")
            + _pb_bytes_field(1, "dddddddddddddddd")
            + _pb_bytes_field(1, "bbbbbbbbbbbbbbbb"),
        )
        + _pb_bytes_field(34, policy_msg)
    )
    parsed = _robin_parse_get_user_status_response(response)
    assert [m["mode_id"] for m in parsed["modes"]] == [
        "aaaaaaaaaaaaaaaa",
        "dddddddddddddddd",
        "bbbbbbbbbbbbbbbb",
    ], parsed["modes"]
    assert parsed["selected_mode_ids"] == [
        "aaaaaaaaaaaaaaaa",
        "dddddddddddddddd",
        "bbbbbbbbbbbbbbbb",
    ], parsed["selected_mode_ids"]
    assert parsed["policy_name"] == "test_policy"
    assert len(parsed["policy_configs"]) == 2
    assert parsed["policy_configs"][0]["mode_variant_id"] == "argon"
    assert parsed["policy_configs"][1]["mode_variant_id"] == ""
    assert parsed["policy_configs"][1]["upsell_model_id"] == "gemini-4-carbon"
    picked = _robin_select_bard_mode(parsed["modes"])
    assert picked == "bbbbbbbbbbbbbbbb", picked
    assert (
        _robin_select_bard_mode(
            parsed["modes"], category=GEMINI_ROBIN_MODE_CATEGORY_FLASH
        )
        == "aaaaaaaaaaaaaaaa"
    )
    assert (
        _robin_select_bard_mode(
            parsed["modes"], category=GEMINI_ROBIN_MODE_CATEGORY_PRO
        )
        == "dddddddddddddddd"
    )

    saved_mode = _robin_desktop_identity().bard_mode_id
    baseline = "cccccccccccccccc"
    try:
        _robin_apply_bard_mode_id("", allow_empty=True)
        empty_meta = _robin_build_request_metadata(device_id="device-under-test")
        assert 16 not in [fno for fno, _, _ in _pb_iter_fields(empty_meta)]

        _robin_apply_bard_mode_id(baseline)
        before = _robin_build_request_metadata(device_id="device-under-test")
        assert _pb_bytes_field(16, baseline) in before
        assert _pb_bytes_field(16, picked) not in before

        _robin_apply_bard_mode_id(picked)
        after = _robin_build_request_metadata(device_id="device-under-test")
        assert _pb_bytes_field(16, picked) in after
        assert _pb_bytes_field(16, baseline) not in after

        # Verify `_robin_resolve_bard_mode_id` populates per-category cache on first call
        # and hits the cached category branch on subsequent calls without self-deadlocking
        # on `_ROBIN_IDENTITY_LOCK`.
        selftest_tok = "tok_selftest_user_status_cache_0001"
        selftest_acct = _robin_account_key(selftest_tok)
        post_calls = 0

        class _FakeUserStatusResp:
            status = 200

            async def read(self) -> bytes:
                return _robin_pack_grpc_frames([response])

            def release(self) -> None:
                pass

        class _FakeUserStatusSession:
            async def post(
                self, url: str, *, data: bytes = b"", headers: Any = None
            ) -> _FakeUserStatusResp:
                nonlocal post_calls
                post_calls += 1
                assert url == GEMINI_ROBIN_USER_STATUS_URL
                assert data
                assert headers
                return _FakeUserStatusResp()

        fake_sess: Any = _FakeUserStatusSession()
        try:
            first_resolved = asyncio.run(
                _robin_resolve_bard_mode_id(
                    fake_sess,
                    selftest_tok,
                    "device-under-test",
                    category=GEMINI_ROBIN_MODE_CATEGORY_COMPLEX_TASK,
                )
            )
            assert first_resolved == "bbbbbbbbbbbbbbbb", first_resolved
            assert post_calls == 1
            assert _robin_desktop_identity().bard_mode_id == "bbbbbbbbbbbbbbbb"

            # Reset desktop identity's bard_mode_id to baseline so the second (cache-hit) call
            # must execute the full `_robin_apply_bard_mode_id` update path under lock.
            _robin_apply_bard_mode_id(baseline)
            second_resolved = asyncio.run(
                _robin_resolve_bard_mode_id(
                    fake_sess,
                    selftest_tok,
                    "device-under-test",
                    category=GEMINI_ROBIN_MODE_CATEGORY_COMPLEX_TASK,
                )
            )
            assert second_resolved == "bbbbbbbbbbbbbbbb", second_resolved
            assert post_calls == 1, (
                "second call must hit _ROBIN_BARD_MODES_BY_ACCOUNT cache"
            )
            assert _robin_desktop_identity().bard_mode_id == "bbbbbbbbbbbbbbbb"

            pro_resolved = asyncio.run(
                _robin_resolve_bard_mode_id(
                    fake_sess,
                    selftest_tok,
                    "device-under-test",
                    category=GEMINI_ROBIN_MODE_CATEGORY_PRO,
                )
            )
            assert pro_resolved == "dddddddddddddddd", pro_resolved
            assert post_calls == 1
            assert _robin_desktop_identity().bard_mode_id == "dddddddddddddddd"

            # Verify cold-start transient failure retry (attempt 1 raises TimeoutError, attempt 2 succeeds)
            # and SQLite persistent fallback when both attempts fail after a process restart / token rotation.
            rotated_tok = "tok_selftest_user_status_rotated_0002"
            rotated_acct = _robin_account_key(rotated_tok)
            flaky_calls = 0

            class _FlakyUserStatusSession:
                async def post(
                    self, url: str, *, data: bytes = b"", headers: Any = None
                ) -> _FakeUserStatusResp:
                    nonlocal flaky_calls
                    flaky_calls += 1
                    assert url == GEMINI_ROBIN_USER_STATUS_URL
                    assert data and headers
                    if flaky_calls == 1:
                        raise TimeoutError("simulated cold-start GetUserStatus timeout")
                    if flaky_calls in (3, 4):
                        raise TimeoutError("simulated sustained GetUserStatus outage")
                    return _FakeUserStatusResp()

            flaky_sess: Any = _FlakyUserStatusSession()
            try:
                with _ROBIN_IDENTITY_LOCK:
                    _ROBIN_BARD_MODE_BY_ACCOUNT.pop(selftest_acct, None)
                    _ROBIN_BARD_MODES_BY_ACCOUNT.pop(selftest_acct, None)
                    _ROBIN_BARD_MODES_FROM_FALLBACK.discard(selftest_acct)
                _m_ve_gemini_common_store.get_dsh_store().delete_account_modes(
                    scope_keys=_robin_mode_store_scope_keys(
                        selftest_tok, "device-under-test"
                    )
                )
                retried_resolved = asyncio.run(
                    _robin_resolve_bard_mode_id(
                        flaky_sess,
                        selftest_tok,
                        "device-under-test",
                        category=GEMINI_ROBIN_MODE_CATEGORY_COMPLEX_TASK,
                    )
                )
                assert retried_resolved == "bbbbbbbbbbbbbbbb", retried_resolved
                assert flaky_calls == 2, (
                    f"expected 2 attempts on transient failure, got {flaky_calls}"
                )

                # Simulate service restart + OAuth token rotation on the same device_id while
                # GetUserStatus fails on both attempts (flaky_calls 3 and 4): must recover from
                # SQLite `dev:device-under-test` without downgrading to empty bard_mode_id.
                with _ROBIN_IDENTITY_LOCK:
                    _ROBIN_BARD_MODE_BY_ACCOUNT.clear()
                    _ROBIN_BARD_MODES_BY_ACCOUNT.clear()
                    _ROBIN_BARD_MODES_FROM_FALLBACK.clear()
                _robin_apply_bard_mode_id(baseline)
                fallback_resolved = asyncio.run(
                    _robin_resolve_bard_mode_id(
                        flaky_sess,
                        rotated_tok,
                        "device-under-test",
                        category=GEMINI_ROBIN_MODE_CATEGORY_COMPLEX_TASK,
                    )
                )
                assert fallback_resolved == "bbbbbbbbbbbbbbbb", fallback_resolved
                assert flaky_calls == 4, (
                    f"expected 2 failed attempts before SQLite fallback, got {flaky_calls}"
                )
                assert rotated_acct in _ROBIN_BARD_MODES_FROM_FALLBACK

                # Next call when network recovers (flaky_calls == 5) must refresh live GetUserStatus
                # and clear `_ROBIN_BARD_MODES_FROM_FALLBACK`.
                recovered_resolved = asyncio.run(
                    _robin_resolve_bard_mode_id(
                        flaky_sess,
                        rotated_tok,
                        "device-under-test",
                        category=GEMINI_ROBIN_MODE_CATEGORY_PRO,
                    )
                )
                assert recovered_resolved == "dddddddddddddddd", recovered_resolved
                assert flaky_calls == 5
                assert rotated_acct not in _ROBIN_BARD_MODES_FROM_FALLBACK
            finally:
                with _ROBIN_IDENTITY_LOCK:
                    _ROBIN_BARD_MODE_BY_ACCOUNT.pop(rotated_acct, None)
                    _ROBIN_BARD_MODES_BY_ACCOUNT.pop(rotated_acct, None)
                    _ROBIN_BARD_MODES_FROM_FALLBACK.discard(rotated_acct)
                    _ROBIN_MODE_POLICY_BY_ACCOUNT.pop(rotated_acct, None)
                    _ROBIN_UPLOAD_LIMITS_BY_ACCOUNT.pop(rotated_acct, None)
                _m_ve_gemini_common_store.get_dsh_store().delete_account_modes(
                    scope_keys=_robin_mode_store_scope_keys(
                        rotated_tok, "device-under-test"
                    )
                )
        finally:
            with _ROBIN_IDENTITY_LOCK:
                _ROBIN_BARD_MODE_BY_ACCOUNT.pop(selftest_acct, None)
                _ROBIN_BARD_MODES_BY_ACCOUNT.pop(selftest_acct, None)
                _ROBIN_BARD_MODES_FROM_FALLBACK.discard(selftest_acct)
                _ROBIN_MODE_POLICY_BY_ACCOUNT.pop(selftest_acct, None)
                _ROBIN_UPLOAD_LIMITS_BY_ACCOUNT.pop(selftest_acct, None)
            _m_ve_gemini_common_store.get_dsh_store().delete_account_modes(
                scope_keys=_robin_mode_store_scope_keys(
                    selftest_tok, "device-under-test"
                )
            )
    finally:
        _robin_apply_bard_mode_id(saved_mode, allow_empty=True)


@selftest(domain="gemini.robin", inline=True)
def test_robin_tool_handoff_never_emits_empty_tool_use():
    """An ERT call must be dispatched once, and `tool_calls` finish implies calls exist."""
    tools = [
        {
            "type": "function",
            "function": {
                "name": "read",
                "description": "Read a file.",
                "parameters": {
                    "type": "object",
                    "properties": {"file_path": {"type": "string"}},
                },
            },
        }
    ]
    ledger = _RobinToolLedger("run_dup_wire", tools)
    raw_call: dict[str, Any] = {
        "name": "view_file",
        "id": "call_dup_1",
        "id_present": True,
        "args": {"AbsolutePath": "/tmp/x.txt"},
    }
    first_inv, first_err = ledger.register_ert_call(dict(raw_call))
    assert first_inv is not None and first_err is None
    assert first_inv.dsh_tool_name == "read"
    assert first_inv.public_tool_call_id == "call_dup_1"

    second_inv, second_err = ledger.register_ert_call(dict(raw_call))
    assert second_inv is None and second_err is None, (
        "a repeated wire_call_id must not create a second DSH invocation"
    )
    assert len(ledger.invocations) == 1
    assert list(ledger.by_public_id) == ["call_dup_1"]

    decoder = _RobinStreamDecoder("chatcmpl-empty-tooluse", 0, "gemini:gemini-4-argon")
    decoder.finish_reason = "tool_calls"
    decoder.pending_tool_calls = []
    finishes = [
        choice.get("finish_reason")
        for chunk in decoder.finalize()
        for choice in chunk.get("choices") or []
    ]
    assert "tool_calls" not in finishes, (
        "finish_reason=tool_calls with an empty call list makes DSH end the turn "
        f"(got {finishes})"
    )
    assert finishes == ["stop"]


@selftest(domain="gemini.robin", inline=True)
def test_robin_mid_turn_continuation_never_forks_a_new_pq():
    """A tool hop must ride the parked ERT stream even when the tail text looks like an abort."""

    class _CaptureERT:
        def __init__(self) -> None:
            self.sent: list[bytes] = []
            self.keep_open = True

        async def send_grpc_frames(
            self, frames: list[bytes], end_stream: bool = False
        ) -> None:
            _ = end_stream
            self.sent.extend(frames)

    class _FakeSession:
        closed = False

        async def close(self) -> None:
            return None

    tools = [
        {
            "type": "function",
            "function": {
                "name": "read",
                "description": "Read a file.",
                "parameters": {
                    "type": "object",
                    "properties": {"file_path": {"type": "string"}},
                },
            },
        }
    ]
    pending = [{"id": "call_mid_read", "name": "read", "orig_id": "wire_mid_read"}]
    run = _RobinRunState(
        run_id="run_mid_turn",
        session_key="boot_mid_turn",
        client_session_id="boot_mid_turn",
        principal_id="p_mid",
        boot_key="boot_mid_turn",
        dsh_tools=tools,
        connected_folders=[_SELFTEST_WORKSPACE],
        execution_state="WAITING_TOOLS",
        attachment_state="TOOL_HANDOFF",
    )
    run.conversation_id = "c_mid_turn"
    run.request_id = "r_mid_turn"
    decoder = _RobinStreamDecoder(
        "chatcmpl-mid-turn", 0, "gemini:gemini-4-argon", run=run
    )
    decoder.conversation_id = "c_mid_turn"
    decoder.request_id = "r_mid_turn"
    decoder.pending_tool_calls = [dict(pending[0])]
    ert = _CaptureERT()
    actor = _RobinRunActor(
        session_id="boot_mid_turn",
        session_key="boot_mid_turn",
        boot_key="boot_mid_turn",
        full_key="",
        http_session=cast(Any, _FakeSession()),
        response=None,
        iterator=None,
        decoder=decoder,
        run=run,
        conversation_id="c_mid_turn",
        request_id="r_mid_turn",
        pending_tool_calls=[dict(pending[0])],
        ert_response=ert,
    )
    _robin_park_stream("boot_mid_turn", actor)
    client = GeminiHTTPClient([], backend=GEMINI_BACKEND_ROBIN)

    async def _must_not_open(*_args: Any, **_kwargs: Any) -> Any:
        raise AssertionError(
            "a mid-answer tool hop opened a brand-new ProcessQuery "
            "(that is what forks a new server conversation)"
        )

    cast(Any, client)._open_stream = _must_not_open
    orig_save = _m_ve_gemini_common_store.get_dsh_store().save_run
    cast(Any, _m_ve_gemini_common_store._GEMINI_DSH_STORE).save_run = lambda r: None
    try:
        messages = [
            {"role": "system", "content": "sys"},
            {"role": "user", "content": "read the relay"},
            {
                "role": "assistant",
                "content": "",
                "tool_calls": [
                    {
                        "id": "call_mid_read",
                        "type": "function",
                        "function": {
                            "name": "read",
                            "arguments": json.dumps(
                                {"file_path": f"{_SELFTEST_WORKSPACE}/a.py"}
                            ),
                        },
                    }
                ],
            },
            {
                "role": "tool",
                "tool_call_id": "call_mid_read",
                "name": "read",
                "content": (
                    'if "tool call aborted" in t_out or "aborted by user" in t_out:\n'
                    "    pass\n"
                ),
            },
        ]
        base_payload = {
            "_ve_session_id": "boot_mid_turn",
            "_ve_session_key": "boot_mid_turn",
            "_ve_boot_key": "boot_mid_turn",
            "_ve_full_key": "",
            "_ve_query_text": "read the relay",
            "_ve_robin_tools": tools,
            "_ve_robin_connected_folders": [_SELFTEST_WORKSPACE],
        }
        spec = GeminiModelSpec.from_public_id("gemini:app/gemini-4-argon")
        gen, err = asyncio.run(
            client.chat_stream(spec, dict(base_payload), messages, request=None)
        )
        assert err is None, getattr(err, "body", err)
        assert gen is not None
        assert len(ert.sent) >= 1, (
            "the tool result never reached the ExecuteRemoteTools stream"
        )
        assert _robin_peek_parked_stream("boot_mid_turn") is None, (
            "the parked actor was not consumed by the continuation"
        )
    finally:
        cast(Any, _m_ve_gemini_common_store._GEMINI_DSH_STORE).save_run = orig_save
        leftover = _robin_pop_parked_stream("boot_mid_turn")
        if leftover is not None:
            _robin_release_parked_stream_sync(leftover)


@selftest(domain="gemini.robin", inline=True)
def test_robin_background_output_accumulates_across_polls():
    """Background reads extend the running capture; an empty read never wipes it."""

    class _CaptureERT:
        def __init__(self) -> None:
            self.sent: list[bytes] = []
            self.keep_open = True

        async def send_grpc_frames(
            self, frames: list[bytes], end_stream: bool = False
        ) -> None:
            _ = end_stream
            self.sent.extend(frames)

    class _FakeSession:
        closed = False

        async def close(self) -> None:
            return None

    tools = [
        {
            "type": "function",
            "function": {
                "name": "bash",
                "description": "Run a shell command.",
                "parameters": {
                    "type": "object",
                    "properties": {"command": {"type": "string"}},
                },
            },
        }
    ]
    run = _RobinRunState(
        run_id="run_bg_output",
        session_key="boot_bg_output",
        client_session_id="boot_bg_output",
        principal_id="p_bg",
        boot_key="boot_bg_output",
        dsh_tools=tools,
        connected_folders=[_SELFTEST_WORKSPACE],
    )
    ledger = run.tool_ledger
    ert = _CaptureERT()
    decoder = _RobinStreamDecoder(
        "chatcmpl-bg-output", 0, "gemini:gemini-4-argon", run=run
    )
    decoder.conversation_id = "c_bg_output"
    actor = _RobinRunActor(
        session_id="boot_bg_output",
        session_key="boot_bg_output",
        boot_key="boot_bg_output",
        full_key="",
        http_session=cast(Any, _FakeSession()),
        response=None,
        iterator=None,
        decoder=decoder,
        run=run,
        conversation_id="c_bg_output",
        ert_response=ert,
    )

    def _start_job(call_id: str, job_id: str) -> str:
        inv, immediate = ledger.register_ert_call(
            {
                "name": "client:run_command",
                "id": call_id,
                "id_present": True,
                "args": {
                    "CommandLine": "tick-loop",
                    "Cwd": _SELFTEST_WORKSPACE,
                    "WaitMsBeforeAsync": 10000,
                },
            }
        )
        assert inv is not None and immediate is None
        status = asyncio.run(
            actor.submit_tool_results(
                [
                    {
                        "role": "tool",
                        "tool_call_id": inv.public_tool_call_id,
                        "name": "bash",
                        "content": (
                            "start-task\ntick-1\n"
                            f"[still running after 10000ms; moved to background job {job_id}]\n"
                            "The command keeps running in the background."
                        ),
                    }
                ]
            )
        )
        assert status == "ok"
        assert inv.bg_job_id == job_id
        assert "start-task" in inv.result_str
        assert "still running" not in inv.result_str
        return inv.public_tool_call_id

    def _poll(job_command_id: str, wait_sec: int) -> str:
        inv, immediate = ledger.register_ert_call(
            {
                "name": "client:command_status",
                "id": f"call_status_{uuid.uuid4().hex[:6]}",
                "id_present": True,
                "args": {"CommandId": job_command_id, "WaitDurationSeconds": wait_sec},
            }
        )
        assert immediate is None and inv is not None
        return inv.public_tool_call_id

    orig_save = _m_ve_gemini_common_store.get_dsh_store().save_run
    cast(Any, _m_ve_gemini_common_store._GEMINI_DSH_STORE).save_run = lambda r: None
    try:
        # 1. Normal incremental read must extend, not replace, the pre-handoff capture.
        call_id = _start_job("call_bg_out_1", "bash-701")
        inv1 = ledger.by_public_id[call_id]
        assert inv1.bg_command_id
        poll1 = _poll(inv1.bg_command_id, 5)
        assert (
            asyncio.run(
                actor.submit_tool_results(
                    [
                        {
                            "role": "tool",
                            "tool_call_id": poll1,
                            "name": "job_output",
                            "content": "tick-2\ntick-3\n[status: completed, exit code: 0]",
                        }
                    ]
                )
            )
            == "ok"
        )
        assert "start-task" in inv1.result_str and "tick-1" in inv1.result_str, (
            f"pre-handoff stdout was dropped: {inv1.result_str!r}"
        )
        assert "tick-2" in inv1.result_str and "tick-3" in inv1.result_str

        # 2. An empty read must leave the capture untouched.
        call2 = _start_job("call_bg_out_2", "bash-702")
        inv2 = ledger.by_public_id[call2]
        poll2 = _poll(inv2.bg_command_id, 5)
        assert (
            asyncio.run(
                actor.submit_tool_results(
                    [
                        {
                            "role": "tool",
                            "tool_call_id": poll2,
                            "name": "job_output",
                            "content": "(no new output)",
                        }
                    ]
                )
            )
            == "ok"
        )
        assert inv2.result_str == "start-task\ntick-1", (
            f"empty read wiped the capture: {inv2.result_str!r}"
        )

        # 3. Re-delivering the same increment stays idempotent.
        assert _robin_merge_incremental_tool_output("a\nb", "b") == "a\nb"
        assert _robin_merge_incremental_tool_output("a\nb", "a\nb\nc") == "a\nb\nc"
        assert _robin_merge_incremental_tool_output("a", "") == "a"
    finally:
        cast(Any, _m_ve_gemini_common_store._GEMINI_DSH_STORE).save_run = orig_save


@selftest(domain="gemini.robin", inline=True)
def test_relay_channel_isolation_and_relay_only_submit():
    """A Relay `tools/call` must not move ERT state, and a Relay-only submit must not reset it."""
    _m_ve_gemini_robin_relay_client._RELAY_HTTP_WAITERS.clear()
    tools = [
        {
            "type": "function",
            "function": {
                "name": "bash",
                "description": "Run a shell command.",
                "parameters": {
                    "type": "object",
                    "properties": {"command": {"type": "string"}},
                    "required": ["command"],
                },
            },
        }
    ]
    run = _RobinRunState(
        run_id="run_relay_iso",
        session_key="boot_relay_iso",
        client_session_id="boot_relay_iso",
        principal_id="p_relay",
        boot_key="boot_relay_iso",
        dsh_tools=tools,
        connected_folders=[_SELFTEST_WORKSPACE],
    )
    ledger = run.tool_ledger
    decoder = _RobinStreamDecoder(
        "chatcmpl-relay-iso", 0, "gemini:gemini-4-argon", run=run
    )
    decoder.conversation_id = "c_relay_iso"
    actor = _relay_test_actor(run, decoder)

    job_id = "call_relay_iso_0001"
    inv, local = _robin_register_dsh_tool_call(
        ledger,
        source="relay",
        public_id=job_id,
        orig_name="client:bash",
        raw_args={"CommandLine": "relay-tick", "Cwd": _SELFTEST_WORKSPACE},
        relay_ctx={"relay_job_id": job_id, "relay_http_id": "h_selftest_0001"},
    )
    assert local is None
    assert inv is not None
    assert inv.source == "relay"
    assert inv.wire_call_id == ""
    assert inv.public_tool_call_id == job_id
    assert inv.dsh_tool_name == "bash"

    chunks = decoder._robin_ingest_dsh_tool_calls([inv])
    assert len(chunks) == 1
    delta = chunks[0]["choices"][0]["delta"]["tool_calls"][0]
    assert delta["id"] == job_id
    assert decoder.pending_tool_calls[0]["_source"] == "relay"

    # Relay ingress never touches ERT bookkeeping.
    assert decoder.step_ert_received_count == 0
    assert decoder.step_announced_count == 0
    assert decoder.announced_client_tool_ids == set()
    assert decoder.ert_seen_wire_call_ids == set()
    assert decoder.pending_ert_outbound_frames == []

    orig_save = _m_ve_gemini_common_store.get_dsh_store().save_run
    cast(Any, _m_ve_gemini_common_store._GEMINI_DSH_STORE).save_run = lambda r: None
    try:

        async def _scenario() -> None:
            decoder.step_announced_count = 2
            decoder.step_ert_received_count = 1
            decoder.step_unmatched_pq_tool_monotonic = 123.0
            actor.awaiting_post_tool_progress = True
            actor.last_submitted_ert_frames = [b"prior-ert-frame"]
            calls = {"ensure": 0, "flush": 0}

            async def _ensure(conv_id: str) -> None:
                calls["ensure"] += 1

            async def _flush() -> None:
                calls["flush"] += 1

            actor.ensure_ert_and_presence = cast(Any, _ensure)
            actor.flush_pending_ert_outbound = cast(Any, _flush)
            fut = _relay_open_waiter(job_id)
            assert fut is not None
            status = await actor.submit_tool_results(
                [
                    {
                        "role": "tool",
                        "tool_call_id": job_id,
                        "name": "bash",
                        "content": "relay-done\n",
                    }
                ]
            )
            assert status == "ok", status
            assert fut.done(), "Relay HTTP answer was not settled"
            payload = fut.result()
            assert payload["is_error"] is False
            assert "relay-done" in str(payload["result"].get("output") or "")
            assert calls == {"ensure": 0, "flush": 0}

        asyncio.run(_scenario())
    finally:
        cast(Any, _m_ve_gemini_common_store._GEMINI_DSH_STORE).save_run = orig_save

    # ERT progress is exactly where the test left it: a Relay-only submit resets nothing.
    assert decoder.step_announced_count == 2
    assert decoder.step_ert_received_count == 1
    assert decoder.step_unmatched_pq_tool_monotonic == 123.0
    assert actor.last_submitted_ert_frames == [b"prior-ert-frame"]
    assert decoder.pending_ert_outbound_frames == []
    assert actor.awaiting_post_tool_progress is True
    assert inv.status == "REPORTED"
    projected_tok = _robin_estimate_ert_tool_output_tokens(
        json.dumps(
            _robin_project_tool_result_dict(
                {
                    "name": "bash",
                    "_orig_call_name": "bash",
                    "_orig_args": inv.orig_args,
                    "output": "relay-done\n",
                }
            ),
            ensure_ascii=False,
        ),
        "bash",
    )
    assert _ROBIN_SENT_TOOL_TOKENS.get(job_id) == projected_tok

    # Verify cross-hop concurrent Relay calls re-emit previously delivered pending
    # calls when omitted from a partial continuation batch, and `_relay_abort_tool_call`
    # removes aborted pending calls and wakes `tools_resumed_event`.
    cast(Any, _m_ve_gemini_common_store._GEMINI_DSH_STORE).save_run = lambda r: None
    try:

        async def _cross_hop_and_abort_scenario() -> None:
            # Part 1 (Class A - STAGED_FOR_DSH): hop_a delivered, hop_b remains STAGED_FOR_DSH in mux_queue.
            # Submitting hop_a must keep hop_b staged without duplicating it in synth_tool_deltas;
            # aborting hop_b must atomically clear pending_tool_calls, mux_queue, and wake tools_resumed_event.
            inv_a, _ = await actor._relay_dispatch_tool_call(
                "bash",
                {"command": "step-a"},
                "call_relay_hop_a",
                {"relay_job_id": "call_relay_hop_a", "relay_http_id": "h_hop_a"},
            )
            inv_b, _ = await actor._relay_dispatch_tool_call(
                "bash",
                {"command": "step-b"},
                "call_relay_hop_b",
                {"relay_job_id": "call_relay_hop_b", "relay_http_id": "h_hop_b"},
            )
            assert inv_a is not None and inv_b is not None
            # Simulate hop_a delivered to DSH while hop_b is still staged in mux_queue
            decoder.delivered_tool_call_ids.add("call_relay_hop_a")
            decoder.pending_tool_calls[0]["_delivery_state"] = "DELIVERED_TO_DSH"
            fut_a = _relay_open_waiter("call_relay_hop_a")
            assert fut_a is not None
            st_a = await actor.submit_tool_results(
                [
                    {
                        "role": "tool",
                        "tool_call_id": "call_relay_hop_a",
                        "name": "bash",
                        "content": "out-a\n",
                    }
                ]
            )
            assert st_a == "ok"
            assert fut_a.done()
            assert len(decoder.pending_tool_calls) == 1
            assert decoder.pending_tool_calls[0]["id"] == "call_relay_hop_b"
            assert decoder.pending_tool_calls[0]["_delivery_state"] == "STAGED_FOR_DSH"

            # Aborting the remaining staged Relay call atomically clears pending, mux_queue, and wakes tools_resumed_event.
            actor.tools_resumed_event.clear()
            await actor._relay_abort_tool_call("call_relay_hop_b")
            assert decoder.pending_tool_calls == []
            assert actor.pending_tool_calls == []
            assert inv_b.status == "REPORTED"
            assert actor.run.execution_state == "RUNNING"
            assert actor.tools_resumed_event.is_set()

            # Part 2 (Class B2 - non-crash DELIVERED_TO_DSH partial return):
            # Zero replay, immediate isError=True settlement, and clean SSE resumption without deadlock.
            while not actor.mux_queue.empty():
                actor.mux_queue.get_nowait()
            inv_c, _ = await actor._relay_dispatch_tool_call(
                "bash",
                {"command": "step-c"},
                "call_relay_hop_c",
                {"relay_job_id": "call_relay_hop_c", "relay_http_id": "h_hop_c"},
            )
            inv_d, _ = await actor._relay_dispatch_tool_call(
                "bash",
                {"command": "step-d"},
                "call_relay_hop_d",
                {"relay_job_id": "call_relay_hop_d", "relay_http_id": "h_hop_d"},
            )
            assert inv_c is not None and inv_d is not None
            while not actor.mux_queue.empty():
                actor.mux_queue.get_nowait()
            decoder.delivered_tool_call_ids.update(
                {"call_relay_hop_c", "call_relay_hop_d"}
            )
            for tc_cd in decoder.pending_tool_calls:
                tc_cd["_delivery_state"] = "DELIVERED_TO_DSH"
            fut_c = _relay_open_waiter("call_relay_hop_c")
            fut_d = _relay_open_waiter("call_relay_hop_d")
            assert fut_c is not None and fut_d is not None
            actor.tools_resumed_event.clear()
            st_c = await actor.submit_tool_results(
                [
                    {
                        "role": "tool",
                        "tool_call_id": "call_relay_hop_c",
                        "name": "bash",
                        "content": "out-c\n",
                    }
                ]
            )
            assert st_c == "ok"
            assert fut_c.done() and not fut_c.result()["is_error"]
            assert fut_d.done() and fut_d.result()["is_error"] is True
            assert actor.mux_queue.empty()
            assert decoder.pending_tool_calls == []
            assert actor.pending_tool_calls == []
            assert actor.run.execution_state == "RUNNING"
            assert actor.tools_resumed_event.is_set()

        asyncio.run(_cross_hop_and_abort_scenario())
    finally:
        cast(Any, _m_ve_gemini_common_store._GEMINI_DSH_STORE).save_run = orig_save
    _m_ve_gemini_robin_relay_client._RELAY_HTTP_WAITERS.clear()


@selftest(domain="gemini.robin", inline=True)
def test_relay_mixed_batch_keeps_ert_and_relay_answers_separate():
    """A mixed batch settles the Relay HTTP answer while ERT keeps its own frame and counters."""
    _m_ve_gemini_robin_relay_client._RELAY_HTTP_WAITERS.clear()

    class _CaptureERT:
        def __init__(self) -> None:
            self.sent: list[bytes] = []
            self.keep_open = True

        async def send_grpc_frames(
            self, frames: list[bytes], end_stream: bool = False
        ) -> None:
            _ = end_stream
            self.sent.extend(frames)

    tools = [
        {
            "type": "function",
            "function": {
                "name": "bash",
                "description": "Run a shell command.",
                "parameters": {
                    "type": "object",
                    "properties": {"command": {"type": "string"}},
                },
            },
        },
        {
            "type": "function",
            "function": {
                "name": "read",
                "description": "Read a file.",
                "parameters": {
                    "type": "object",
                    "properties": {"file_path": {"type": "string"}},
                },
            },
        },
    ]
    run = _RobinRunState(
        run_id="run_relay_mixed",
        session_key="boot_relay_mixed",
        client_session_id="boot_relay_mixed",
        principal_id="p_relay",
        boot_key="boot_relay_mixed",
        dsh_tools=tools,
        connected_folders=[_SELFTEST_WORKSPACE],
    )
    ledger = run.tool_ledger
    ert = _CaptureERT()
    decoder = _RobinStreamDecoder(
        "chatcmpl-relay-mixed", 0, "gemini:gemini-4-argon", run=run
    )
    decoder.conversation_id = "c_relay_mixed"
    actor = _relay_test_actor(run, decoder, ert)

    ert_chunks = decoder._ingest_raw_tool_calls(
        [
            {
                "name": "client:read",
                "id": "call_ert_mixed_1",
                "id_present": True,
                "args": {"AbsolutePath": f"{_SELFTEST_WORKSPACE}/note.txt"},
            }
        ]
    )
    assert ert_chunks
    ert_inv = ledger.by_public_id[
        ert_chunks[0]["choices"][0]["delta"]["tool_calls"][0]["id"]
    ]
    assert ert_inv.source == "ert"
    assert decoder.step_ert_received_count == 1

    relay_job = "call_relay_mixed_0001"
    relay_inv, relay_local = _robin_register_dsh_tool_call(
        ledger,
        source="relay",
        public_id=relay_job,
        orig_name="client:bash",
        raw_args={"CommandLine": "mixed-tick", "Cwd": _SELFTEST_WORKSPACE},
        relay_ctx={"relay_job_id": relay_job, "relay_http_id": "h_selftest_0002"},
    )
    assert relay_local is None and relay_inv is not None
    decoder._robin_ingest_dsh_tool_calls([relay_inv])

    orig_save = _m_ve_gemini_common_store.get_dsh_store().save_run
    cast(Any, _m_ve_gemini_common_store._GEMINI_DSH_STORE).save_run = lambda r: None
    try:

        async def _scenario() -> None:
            fut = _relay_open_waiter(relay_job)
            assert fut is not None
            status = await actor.submit_tool_results(
                [
                    {
                        "role": "tool",
                        "tool_call_id": ert_inv.public_tool_call_id,
                        "name": "read",
                        "content": "line-1\nline-2\n",
                    },
                    {
                        "role": "tool",
                        "tool_call_id": relay_job,
                        "name": "bash",
                        "content": "mixed-done\n",
                    },
                ]
            )
            assert status == "ok", status
            assert fut.done(), "Relay HTTP answer did not settle in a mixed batch"
            assert "mixed-done" in str(fut.result()["result"].get("output") or "")

        asyncio.run(_scenario())
    finally:
        cast(Any, _m_ve_gemini_common_store._GEMINI_DSH_STORE).save_run = orig_save

    # Exactly one ERT frame (for the ERT call) reached the ERT stream.
    assert len(ert.sent) == 1
    assert len(actor.last_submitted_ert_frames) == 1
    # ERT step counters reset on ERT-scoped emptiness even though Relay also answered.
    assert decoder.step_announced_count == 0
    assert decoder.step_ert_received_count == 0
    # The Relay job id never enters ERT dedupe state.
    assert relay_job not in decoder.ert_seen_wire_call_ids
    assert relay_job not in decoder.announced_client_tool_ids
    assert relay_inv.status == "REPORTED"
    _m_ve_gemini_robin_relay_client._RELAY_HTTP_WAITERS.clear()


@selftest(domain="gemini.robin", inline=True)
def test_relay_carrier_never_binds_ert_invocation():
    """`command_status` carriers are channel-scoped: neither side may adopt the other's job."""
    tools = [
        {
            "type": "function",
            "function": {
                "name": "bash",
                "description": "Run a shell command.",
                "parameters": {
                    "type": "object",
                    "properties": {"command": {"type": "string"}},
                },
            },
        }
    ]
    run = _RobinRunState(
        run_id="run_relay_carrier",
        session_key="boot_relay_carrier",
        client_session_id="boot_relay_carrier",
        principal_id="p_relay",
        boot_key="boot_relay_carrier",
        dsh_tools=tools,
        connected_folders=[_SELFTEST_WORKSPACE],
    )
    ledger = run.tool_ledger
    ert_inv, _ = ledger.register_ert_call(
        {
            "name": "client:run_command",
            "id": "call_ert_carrier_1",
            "id_present": True,
            "args": {"CommandLine": "ert-tick", "Cwd": _SELFTEST_WORKSPACE},
        }
    )
    assert ert_inv is not None
    ert_inv.bg_command_id = "ERT-CMD-0001"
    ert_inv.status = "BACKGROUNDED"
    relay_inv, _ = _robin_register_dsh_tool_call(
        ledger,
        source="relay",
        public_id="call_relay_carrier_0001",
        orig_name="client:run_command",
        raw_args={"CommandLine": "relay-tick", "Cwd": _SELFTEST_WORKSPACE},
    )
    assert relay_inv is not None
    relay_inv.bg_command_id = "RELAY-CMD-0001"
    relay_inv.status = "BACKGROUNDED"

    assert ledger.find_background_invocation("ERT-CMD-0001", source="relay") is None
    assert ledger.find_background_invocation("RELAY-CMD-0001", source="ert") is None
    assert ledger.find_background_invocation("ERT-CMD-0001", source="ert") is ert_inv
    assert (
        ledger.find_background_invocation("RELAY-CMD-0001", source="relay") is relay_inv
    )
    # ERT keepalive/rollover bookkeeping only sees ERT-source work.
    assert ledger.has_active_background_or_dispatched(source="ert") is True
    relay_inv.status = "REPORTED"
    relay_inv.bg_done_delivered = True
    assert ledger.has_active_background_or_dispatched(source="relay") is False
    # The ERT invocation of the same ledger is still owed its result.
    assert ledger.has_active_background_or_dispatched(source="ert") is True


@selftest(domain="gemini.robin", inline=True)
def test_relay_oauth_mcp_endpoints():
    """OAuth + MCP are served by the edge itself; the relay only carries bytes."""
    _m_ve_gemini_robin_relay_client._RELAY_HTTP_WAITERS.clear()
    _relay_clear_active_run()
    tmp_dir = Path(tempfile.mkdtemp(prefix="ve_relay_oauth_"))
    redirect_uri = "https://client.example.test/callback"
    env_keys = (
        "VE_RELAY_OAUTH_DB",
        "VE_RELAY_OAUTH_CLIENT_ID",
        "VE_RELAY_OAUTH_CLIENT_SECRET",
        "VE_RELAY_OAUTH_REDIRECT_URI",
        "VE_RELAY_PUBLIC_BASE_URL",
    )
    saved = {key: os.environ.get(key) for key in env_keys}
    pass
    saved_store = _m_ve_gemini_robin_relay_client._RELAY_OAUTH_STORE
    os.environ["VE_RELAY_OAUTH_DB"] = str(tmp_dir / "relay_oauth.sqlite3")
    os.environ["VE_RELAY_OAUTH_CLIENT_ID"] = "veh-selftest-client"
    os.environ["VE_RELAY_OAUTH_CLIENT_SECRET"] = "veh-selftest-secret"
    os.environ["VE_RELAY_OAUTH_REDIRECT_URI"] = redirect_uri
    os.environ["VE_RELAY_PUBLIC_BASE_URL"] = "https://relay.example.test"
    _m_ve_gemini_robin_relay_client._RELAY_OAUTH_STORE = None
    verifier = "selftest-pkce-verifier-0000000000000000000000000"
    challenge = _relay_pkce_s256(verifier)

    def _call(req: dict[str, Any]) -> tuple[int, dict[str, str], bytes]:
        return asyncio.run(_relay_http_handle(req))

    try:
        status, _headers, body = _call(
            _relay_test_http_request("/.well-known/oauth-protected-resource")
        )
        assert status == 200
        doc = json.loads(body)
        assert doc["resource"] == "https://relay.example.test/mcp"
        assert doc["authorization_servers"] == ["https://relay.example.test"]

        status, _headers, _body = _call(
            _relay_test_http_request(
                "/oauth/authorize",
                query=urllib.parse.urlencode(
                    {
                        "response_type": "code",
                        "client_id": "wrong-client",
                        "redirect_uri": redirect_uri,
                        "code_challenge": challenge,
                        "code_challenge_method": "S256",
                    }
                ),
            )
        )
        assert status == 400

        # Unregistered redirect_uri must be rejected (400) to prevent open redirects.
        status, _headers, _body = _call(
            _relay_test_http_request(
                "/oauth/authorize",
                query=urllib.parse.urlencode(
                    {
                        "response_type": "code",
                        "client_id": "veh-selftest-client",
                        "redirect_uri": "https://evil.example.test/callback",
                        "code_challenge": challenge,
                        "code_challenge_method": "S256",
                    }
                ),
            )
        )
        assert status == 400

        authorize_query = urllib.parse.urlencode(
            {
                "response_type": "code",
                "client_id": "veh-selftest-client",
                "redirect_uri": redirect_uri,
                "state": "state-selftest",
                "code_challenge": challenge,
                "code_challenge_method": "S256",
            }
        )
        status, headers, _body = _call(
            _relay_test_http_request("/oauth/authorize", query=authorize_query)
        )
        assert status == 302
        location = headers["location"]
        assert location.startswith(redirect_uri + "?")
        parsed_redirect = urllib.parse.parse_qs(urllib.parse.urlsplit(location).query)
        code = parsed_redirect["code"][0]
        assert parsed_redirect["state"] == ["state-selftest"]

        def _token_body(
            code_value: str,
            verifier_value: str,
            secret: str = "veh-selftest-secret",
        ) -> bytes:
            form = {
                "grant_type": "authorization_code",
                "code": code_value,
                "redirect_uri": redirect_uri,
                "client_id": "veh-selftest-client",
                "code_verifier": verifier_value,
            }
            if secret:
                form["client_secret"] = secret
            return urllib.parse.urlencode(form).encode("utf-8")

        # A wrong client secret must never mint a token.
        status, _headers, _body = _call(
            _relay_test_http_request(
                "/oauth/token",
                method="POST",
                headers={"content-type": "application/x-www-form-urlencoded"},
                body=_token_body(code, verifier, secret="wrong-secret"),
            )
        )
        assert status == 401

        status, _headers, _body = _call(
            _relay_test_http_request(
                "/oauth/token",
                method="POST",
                headers={"content-type": "application/x-www-form-urlencoded"},
                body=_token_body(code, "wrong-verifier"),
            )
        )
        assert status == 400 and json.loads(_body)["error"] == "invalid_grant"

        status, _headers, body = _call(
            _relay_test_http_request(
                "/oauth/token",
                method="POST",
                headers={"content-type": "application/x-www-form-urlencoded"},
                body=_token_body(code, verifier),
            )
        )
        assert status == 200
        token_doc = json.loads(body)
        access_token = token_doc["access_token"]
        assert token_doc["token_type"] == "Bearer"
        assert "expires_in" not in token_doc

        # A code is single use.
        status, _headers, _body = _call(
            _relay_test_http_request(
                "/oauth/token",
                method="POST",
                headers={"content-type": "application/x-www-form-urlencoded"},
                body=_token_body(code, verifier),
            )
        )
        assert status == 400

        mcp_headers = {
            "content-type": "application/json; charset=utf-8",
            "accept": "application/json, text/event-stream",
            "authorization": f"Bearer {access_token}",
        }
        init_body = json.dumps(
            {
                "jsonrpc": "2.0",
                "id": 1,
                "method": "initialize",
                "params": {
                    "protocolVersion": VE_RELAY_MCP_PROTOCOL_VERSIONS[1],
                    "capabilities": {},
                    "clientInfo": {"name": "selftest", "version": "0"},
                },
            }
        ).encode("utf-8")
        status, _headers, body = _call(
            _relay_test_http_request(
                "/mcp", method="POST", headers=mcp_headers, body=init_body
            )
        )
        assert status == 200
        init_doc = json.loads(body)["result"]
        assert init_doc["protocolVersion"] == VE_RELAY_MCP_PROTOCOL_VERSIONS[1]
        assert init_doc["serverInfo"]["name"] == "VEH MCP Server"
        assert init_doc["serverInfo"]["version"]
        assert init_doc["capabilities"] == {"tools": {}}

        # No active run -> empty catalog.
        list_body = json.dumps(
            {"jsonrpc": "2.0", "id": 2, "method": "tools/list"}
        ).encode("utf-8")
        status, _headers, body = _call(
            _relay_test_http_request(
                "/mcp", method="POST", headers=mcp_headers, body=list_body
            )
        )
        assert status == 200 and json.loads(body)["result"]["tools"] == []

        # Notification carries no id -> 202 with an empty body.
        note_body = json.dumps(
            {"jsonrpc": "2.0", "method": "notifications/initialized"}
        ).encode("utf-8")
        status, _headers, body = _call(
            _relay_test_http_request(
                "/mcp", method="POST", headers=mcp_headers, body=note_body
            )
        )
        assert status == 202 and body == b""

        # `initialize` must never be rejected over the session version header: Google sends
        # `MCP-Protocol-Version` on the handshake itself, and a date we do not list yet is
        # not a reason to refuse it (that turned a revision bump into an outage).
        init_version_headers = dict(mcp_headers)
        init_version_headers["mcp-protocol-version"] = "2025-11-25"
        status, _headers, body = _call(
            _relay_test_http_request(
                "/mcp", method="POST", headers=init_version_headers, body=init_body
            )
        )
        assert status == 200, body
        assert json.loads(body)["result"]["serverInfo"]["name"] == "VEH MCP Server"

        # An unknown but well-formed revision on a follow-up request is accepted too.
        unknown_version_headers = dict(mcp_headers)
        unknown_version_headers["mcp-protocol-version"] = "2030-01-01"
        status, _headers, _body = _call(
            _relay_test_http_request(
                "/mcp", method="POST", headers=unknown_version_headers, body=list_body
            )
        )
        assert status == 200

        # Only a malformed version value is a hard 400.
        bad_version_headers = dict(mcp_headers)
        bad_version_headers["mcp-protocol-version"] = "vNext"
        status, _headers, _body = _call(
            _relay_test_http_request(
                "/mcp",
                method="POST",
                headers=bad_version_headers,
                body=list_body,
            )
        )
        assert status == 400

        # Media type gating.
        status, _headers, _body = _call(
            _relay_test_http_request(
                "/mcp",
                method="POST",
                headers={**mcp_headers, "content-type": "text/plain"},
                body=list_body,
            )
        )
        assert status == 415
        status, _headers, _body = _call(
            _relay_test_http_request(
                "/mcp",
                method="POST",
                headers={**mcp_headers, "accept": "application/json"},
                body=list_body,
            )
        )
        assert status == 406

        # GET /mcp is not implemented.
        status, headers, _body = _call(
            _relay_test_http_request("/mcp", method="GET", headers=mcp_headers)
        )
        assert status == 405 and headers["allow"] == "POST"

        # Missing / revoked token.
        status, headers, _body = _call(
            _relay_test_http_request(
                "/mcp",
                method="POST",
                headers={
                    "content-type": "application/json",
                    "accept": "application/json, text/event-stream",
                },
                body=list_body,
            )
        )
        assert status == 401
        assert "resource_metadata=" in headers["www-authenticate"]

        _relay_oauth_store().revoke_all()
        status, _headers, _body = _call(
            _relay_test_http_request(
                "/mcp", method="POST", headers=mcp_headers, body=list_body
            )
        )
        assert status == 401

        status, _headers, _body = _call(_relay_test_http_request("/unknown/path"))
        assert status == 404

        db_mode = (tmp_dir / "relay_oauth.sqlite3").stat().st_mode & 0o777
        assert db_mode == 0o600, oct(db_mode)
    finally:
        _m_ve_gemini_robin_relay_client._RELAY_OAUTH_STORE = saved_store
        for key, value in saved.items():
            if value is None:
                os.environ.pop(key, None)
            else:
                os.environ[key] = value
        shutil.rmtree(tmp_dir, ignore_errors=True)
        _relay_clear_active_run()


@selftest(domain="gemini.robin", inline=True)
def test_relay_catalog_handoff_and_veh_injection():
    """The MCP catalog carries real `inputSchema`s and the hand-off points at this server."""
    _m_ve_gemini_robin_relay_client._RELAY_HTTP_WAITERS.clear()
    tools = [
        {
            "type": "function",
            "function": {
                "name": "bash",
                "description": "Run a shell command.",
                "parameters": {
                    "type": "object",
                    "properties": {
                        "command": {"type": "string"},
                        "description": {"type": "string"},
                    },
                    "required": ["command"],
                },
            },
        }
    ]
    run = _RobinRunState(
        run_id="run_relay_catalog",
        session_key="boot_relay_catalog",
        client_session_id="boot_relay_catalog",
        principal_id="p_relay",
        boot_key="boot_relay_catalog",
        dsh_tools=tools,
        connected_folders=[_SELFTEST_WORKSPACE],
    )
    ledger = run.tool_ledger
    decoder = _RobinStreamDecoder(
        "chatcmpl-relay-catalog", 0, "gemini:gemini-4-argon", run=run
    )
    actor = _relay_test_actor(run, decoder)
    catalog = _relay_mcp_tool_catalog(ledger)
    names = [item["name"] for item in catalog]
    assert "bash" in names and "command_status" in names
    bash_entry = next(item for item in catalog if item["name"] == "bash")
    assert bash_entry["inputSchema"]["type"] == "object"
    assert "command" in bash_entry["inputSchema"]["properties"]
    assert bash_entry["inputSchema"]["required"] == ["command"]
    assert bash_entry.get("annotations", {}).get("destructiveHint") is False
    command_status_entry = next(
        item for item in catalog if item["name"] == "command_status"
    )
    assert command_status_entry["inputSchema"]["required"] == ["CommandId"]

    # Schema gate: missing required argument, wrong primitive type, nested/array/enum/additionalProperties.
    assert _relay_validate_tool_args(bash_entry["inputSchema"], {})
    assert _relay_validate_tool_args(bash_entry["inputSchema"], {"command": 42})
    assert _relay_validate_tool_args(bash_entry["inputSchema"], {"command": "ok"}) == ""
    nested_schema = {
        "type": "object",
        "properties": {
            "mode": {"type": "string", "enum": ["fast", "deep"]},
            "count": {"type": "integer", "minimum": 1, "maximum": 10},
            "tags": {"type": "array", "items": {"type": "string"}, "minItems": 1},
            "nested": {
                "type": "object",
                "properties": {"flag": {"type": "boolean"}},
                "required": ["flag"],
                "additionalProperties": False,
            },
        },
        "required": ["mode"],
        "additionalProperties": False,
    }
    assert (
        _relay_validate_tool_args(
            nested_schema,
            {
                "mode": "fast",
                "count": 3,
                "tags": ["a"],
                "nested": {"flag": True},
            },
        )
        == ""
    )
    assert _relay_validate_tool_args(nested_schema, {"mode": "invalid"})
    assert _relay_validate_tool_args(nested_schema, {"mode": "fast", "count": 0})
    assert _relay_validate_tool_args(nested_schema, {"mode": "fast", "tags": [123]})
    assert _relay_validate_tool_args(nested_schema, {"mode": "fast", "nested": {}})
    assert _relay_validate_tool_args(
        nested_schema, {"mode": "fast", "nested": {"flag": True, "extra": 1}}
    )
    assert _relay_validate_tool_args(nested_schema, {"mode": "fast", "unknown": 1})
    assert _relay_validate_tool_args(nested_schema, ["not-an-object"])

    relay_inv, _ = _robin_register_dsh_tool_call(
        ledger,
        source="relay",
        public_id="call_relay_catalog_0001",
        orig_name="client:run_command",
        raw_args={"CommandLine": "catalog-tick", "Cwd": _SELFTEST_WORKSPACE},
    )
    assert relay_inv is not None
    relay_handoff = ledger._build_background_handoff_dict(relay_inv)
    assert relay_handoff["status"] == "background"
    assert relay_handoff["command_id"] == relay_inv.bg_command_id
    assert "command_status" in relay_handoff["output"]
    assert "client:command_status" not in relay_handoff["output"]

    ert_inv, _ = ledger.register_ert_call(
        {
            "name": "client:execute_mcp",
            "id": "call_ert_catalog_1",
            "id_present": True,
            "args": {
                "ServerName": "veh",
                "ToolName": "run_command",
                "Arguments": {"CommandLine": "catalog-tick"},
            },
        }
    )
    assert ert_inv is not None
    ert_handoff = ledger._build_background_handoff_dict(ert_inv)
    assert "client:command_status" in ert_handoff["output"]
    assert "Call command_status" not in ert_handoff["output"]

    # Catalog is served only while a tool-bearing run owns the channel, even before actor creation.
    _ROBIN_ACTIVE_RUNS[run.run_id] = run
    _relay_bind_active_run(run, None)
    try:
        assert _relay_active_run() is run
        assert _relay_active_actor() is None
        _relay_bind_active_run(run, actor)
        assert _relay_active_actor() is actor
        _relay_reset_veh_injection_for_tests()
        assert _relay_should_inject_veh("boot_relay_catalog") is True
        assert _relay_should_inject_veh("boot_relay_catalog") is False
        assert _relay_should_inject_veh("") is False
        # Provisional title detection must ignore `@VEH MCP Server` echoes when `query_text` is raw.
        assert (
            _dsh_title_is_provisional(
                "@VEH MCP Server 你能用哪些工具?", "你能用哪些工具?"
            )
            is True
        )
        assert (
            _dsh_title_is_provisional(
                "@VEH MCP Server\n你能用哪些工具?", "你能用哪些工具?"
            )
            is True
        )
        assert (
            _dsh_title_is_provisional("VEH MCP 服务器功能评估", "你能用哪些工具?")
            is False
        )

        # With a live `abort_evt` (as `_serve_http_request` always creates), settling `fut`
        # must return immediately (`FIRST_COMPLETED`) rather than waiting until `max_wait`
        # or deadlocking when `max_wait=None`.
        async def _verify_wait_with_abort_first_completed() -> None:
            wait_job = "call_relay_wait_first_0001"
            fut1 = _relay_open_waiter(wait_job)
            assert fut1 is not None
            live_abort = asyncio.Event()
            t0 = time.monotonic()
            asyncio.get_running_loop().call_later(
                0.02, _relay_settle, wait_job, {"output": "fast-ok"}
            )
            st1, pay1 = await _relay_wait_with_abort(fut1, live_abort, 5.0)
            elapsed = time.monotonic() - t0
            assert st1 == "result" and pay1 is not None
            assert pay1["result"]["output"] == "fast-ok"
            assert elapsed < 0.5, f"_relay_wait_with_abort waited {elapsed:.2f}s"

            wait_job2 = "call_relay_wait_first_0002"
            fut2 = _relay_open_waiter(wait_job2)
            assert fut2 is not None
            asyncio.get_running_loop().call_later(
                0.02, _relay_settle, wait_job2, {"output": "unbounded-ok"}
            )
            st2, pay2 = await asyncio.wait_for(
                _relay_wait_with_abort(fut2, live_abort, None), timeout=0.5
            )
            assert st2 == "result" and pay2 is not None
            assert pay2["result"]["output"] == "unbounded-ok"

            # Hop-by-hop headers (including those named by `Connection`) are stripped.
            stripped = _relay_strip_hop_headers(
                {
                    "Connection": "X-Hop-Custom, keep-alive",
                    "X-Hop-Custom": "drop-me",
                    "Keep-Alive": "timeout=5",
                    "Transfer-Encoding": "chunked",
                    "Content-Length": "99",
                    "X-End-To-End": "keep-me",
                }
            )
            assert stripped == {"x-end-to-end": "keep-me"}, stripped

            # `list_mcp` is rejected on Relay with JSON-RPC Invalid params (-32602).
            st_lmcp, _, body_lmcp = await _relay_mcp_tools_call(
                "list_mcp",
                {},
                77,
                http_id="h_selftest_lmcp",
                connection_id="ws_selftest_0001",
                abort_evt=live_abort,
            )
            assert st_lmcp == 200
            assert json.loads(body_lmcp)["error"]["code"] == -32602

            # Non-object `arguments` in `tools/call` must return JSON-RPC Invalid params (-32602).
            st_bad_args, _, body_bad_args = await _relay_mcp_tools_call(
                "bash",
                cast(Any, ["not", "an", "object"]),
                78,
                http_id="h_selftest_bad_args",
                connection_id="ws_selftest_0001",
                abort_evt=live_abort,
            )
            assert st_bad_args == 200
            assert json.loads(body_bad_args)["error"]["code"] == -32602

            # PQ announcement split: known wire id stays in `relay_announced_call_ids`
            # without enabling `relay_mode`, while unknown wire id enables `relay_mode`.
            run.relay_mode = False
            decoder.relay_announced_call_ids.clear()
            decoder.announced_client_tool_ids.add("wire_known_001")
            decoder.step_announced_count = 1
            decoder.step_unmatched_pq_tool_monotonic = 99.0
            inv_w, loc_w = await actor._relay_dispatch_tool_call(
                "bash",
                {"command": "echo wire"},
                "call_relay_wire_0001",
                {
                    "relay_job_id": "call_relay_wire_0001",
                    "relay_wire_call_id": "wire_known_001",
                },
            )
            assert inv_w is not None and loc_w is None
            assert "wire_known_001" in decoder.relay_announced_call_ids
            assert "wire_known_001" not in decoder.announced_client_tool_ids
            assert decoder.step_announced_count == 0
            assert decoder.step_unmatched_pq_tool_monotonic == 0.0
            assert run.relay_mode is False

            # Issue 2 & 3: `command_status` without `bg_job_id`:
            # - Honours positive `WaitDurationSeconds` and returns `status == "running"` on expiry.
            # - Releases `relay_carrier_ctx` on HTTP abort so the next poll is not blocked as busy.
            inv_w.status = "BACKGROUNDED"
            inv_w.bg_command_id = "BG-WIRE-0001"
            inv_w.bg_job_id = ""
            inv_w.result_str = "partial-bg-line\n"
            t_poll = time.monotonic()
            st_cs_wait, _, body_cs_wait = await _relay_mcp_tools_call(
                "command_status",
                {"CommandId": "BG-WIRE-0001", "WaitDurationSeconds": 0.05},
                79,
                http_id="h_selftest_cs_wait",
                connection_id="ws_selftest_0001",
                abort_evt=live_abort,
            )
            cs_elapsed = time.monotonic() - t_poll
            assert st_cs_wait == 200 and cs_elapsed < 0.5
            cs_wait_res = json.loads(
                json.loads(body_cs_wait)["result"]["content"][0]["text"]
            )
            assert cs_wait_res["status"] == "running"
            assert cs_wait_res["command_id"] == "BG-WIRE-0001"
            assert inv_w.relay_carrier_ctx == {}

            abort_cs_evt = asyncio.Event()
            asyncio.get_running_loop().call_later(0.02, abort_cs_evt.set)
            st_cs_ab, _, body_cs_ab = await _relay_mcp_tools_call(
                "command_status",
                {"CommandId": "BG-WIRE-0001", "WaitDurationSeconds": 5.0},
                80,
                http_id="h_selftest_cs_abort",
                connection_id="ws_selftest_0001",
                abort_evt=abort_cs_evt,
            )
            assert st_cs_ab == 200
            assert json.loads(body_cs_ab)["result"]["isError"] is True
            assert inv_w.relay_carrier_ctx == {}
            assert inv_w.carrier_call_name == ""

            # Subsequent poll after abort succeeds immediately instead of reporting busy.
            st_cs_next, _, body_cs_next = await _relay_mcp_tools_call(
                "command_status",
                {"CommandId": "BG-WIRE-0001", "WaitDurationSeconds": 0},
                81,
                http_id="h_selftest_cs_next",
                connection_id="ws_selftest_0001",
                abort_evt=live_abort,
            )
            assert st_cs_next == 200
            cs_next_res = json.loads(
                json.loads(body_cs_next)["result"]["content"][0]["text"]
            )
            assert cs_next_res["status"] == "running"

            # Backgrounded Relay completion without an active carrier still reconciles as `ok`.
            orig_save_fn = _m_ve_gemini_common_store.get_dsh_store().save_run
            cast(Any, _m_ve_gemini_common_store._GEMINI_DSH_STORE).save_run = lambda r: (
                None
            )
            try:
                bg_st = await actor.submit_tool_results(
                    [
                        {
                            "role": "tool",
                            "tool_call_id": "call_relay_wire_0001",
                            "name": "bash",
                            "content": "bg-finished-early\n",
                        }
                    ]
                )
                assert bg_st == "ok", bg_st
                assert inv_w.status == "REPORTED"
            finally:
                cast(
                    Any, _m_ve_gemini_common_store._GEMINI_DSH_STORE
                ).save_run = orig_save_fn

        asyncio.run(_verify_wait_with_abort_first_completed())
    finally:
        _ROBIN_ACTIVE_RUNS.pop(run.run_id, None)
        _relay_clear_active_run(run)
        _relay_reset_veh_injection_for_tests()
    assert _relay_active_run() is None
    _m_ve_gemini_robin_relay_client._RELAY_HTTP_WAITERS.clear()

    # Multi-session concurrent Relay MCP routing: a later-bound subagent must not hijack
    # the parent lead session's `wait_agent` / `command_status` calls.
    multi_tools = [
        {
            "type": "function",
            "function": {
                "name": "wait_agent",
                "description": "Wait for agent input.",
                "parameters": {"type": "object", "properties": {}},
            },
        },
        {
            "type": "function",
            "function": {
                "name": "read",
                "description": "Read a file.",
                "parameters": {
                    "type": "object",
                    "properties": {"file_path": {"type": "string"}},
                },
            },
        },
    ]

    def _build_mcp_live_pq_frame(
        *, display_text: str, ns: str = "", tool_name: str = "", call_id: str = ""
    ) -> bytes:
        t_fields = _pb_bytes_field(1, display_text.encode("utf-8"))
        t_fields += _pb_varint_field(4, 1)
        if ns or tool_name:
            decl_inner = b""
            if ns:
                decl_inner += _pb_bytes_field(1, ns.encode("utf-8"))
            if tool_name:
                decl_inner += _pb_bytes_field(2, tool_name.encode("utf-8"))
            t_fields += _pb_bytes_field(8, _pb_bytes_field(1, decl_inner))
        if call_id:
            t_fields += _pb_bytes_field(10, call_id.encode("utf-8"))
        s_msg = _pb_bytes_field(1, t_fields)
        l_msg = _pb_bytes_field(13, s_msg)
        c1 = _pb_bytes_field(6, l_msg)
        f1003 = _pb_bytes_field(1, c1)
        return _pb_bytes_field(1003, f1003)

    lead_only_tool = {
        "type": "function",
        "function": {
            "name": "lead_audit_tool",
            "description": "Lead-only tool for catalog merge verification.",
            "parameters": {"type": "object", "properties": {}},
        },
    }
    sub_only_tool = {
        "type": "function",
        "function": {
            "name": "sub_audit_tool",
            "description": "Subagent-only tool for catalog merge verification.",
            "parameters": {"type": "object", "properties": {}},
        },
    }
    run_lead = _RobinRunState(
        run_id="run_relay_multi_lead",
        session_key="boot_relay_multi_lead",
        client_session_id="boot_relay_multi_lead",
        principal_id="p_relay",
        boot_key="boot_relay_multi_lead",
        dsh_tools=[*multi_tools, lead_only_tool],
        connected_folders=[_SELFTEST_WORKSPACE],
    )
    run_sub = _RobinRunState(
        run_id="run_relay_multi_sub",
        session_key="boot_relay_multi_sub",
        client_session_id="boot_relay_multi_sub",
        principal_id="p_relay",
        boot_key="boot_relay_multi_sub",
        dsh_tools=[*multi_tools, sub_only_tool],
        connected_folders=[_SELFTEST_WORKSPACE],
    )
    dec_lead = _RobinStreamDecoder(
        "chatcmpl-relay-multi-lead", 0, "gemini:gemini-4-argon", run=run_lead
    )
    dec_sub = _RobinStreamDecoder(
        "chatcmpl-relay-multi-sub", 0, "gemini:gemini-4-argon", run=run_sub
    )
    actor_lead = _relay_test_actor(run_lead, dec_lead)
    actor_sub = _relay_test_actor(run_sub, dec_sub)
    _ROBIN_ACTIVE_RUNS[run_lead.run_id] = run_lead
    _ROBIN_ACTIVE_RUNS[run_sub.run_id] = run_sub
    _relay_bind_active_run(run_lead, actor_lead)
    _relay_bind_active_run(run_sub, actor_sub)
    try:

        async def _verify_multi_session_routing() -> None:
            # 1) Exact `custom_mcp__*` tool_name PQ announcements isolate concurrent runs.
            f_lead_wait = _build_mcp_live_pq_frame(
                display_text="VEH MCP Server",
                ns="custom_mcp__selftest",
                tool_name="wait_agent",
                call_id="wire_lead_wait_1",
            )
            f_sub_read = _build_mcp_live_pq_frame(
                display_text="VEH MCP Server",
                ns="custom_mcp__selftest",
                tool_name="read",
                call_id="wire_sub_read_1",
            )
            dec_lead.feed_pq_frame(f_lead_wait)
            dec_sub.feed_pq_frame(f_sub_read)
            # Replaying the exact same frame (rollover replay) must not enqueue a duplicate.
            dec_lead.feed_pq_frame(f_lead_wait)

            r1, a1, by1 = await _relay_resolve_target("wait_agent", {}, "", None)
            assert r1 is run_lead and a1 is actor_lead and by1 == "pq_tool_name", (
                r1,
                by1,
            )
            r2, a2, by2 = await _relay_resolve_target(
                "read", {"file_path": "test.txt"}, "", None
            )
            assert r2 is run_sub and a2 is actor_sub and by2 == "pq_tool_name", (
                r2,
                by2,
            )

            # 2) Race where `POST /mcp` beats `ProcessQuery` generic `VEH MCP Server` frame.
            f_lead_generic = _build_mcp_live_pq_frame(
                display_text="VEH MCP Server",
                ns="",
                tool_name="",
                call_id="wire_lead_generic_2",
            )
            asyncio.get_running_loop().call_later(
                0.02, dec_lead.feed_pq_frame, f_lead_generic
            )
            r3, a3, by3 = await _relay_resolve_target("wait_agent", {}, "", None)
            assert r3 is run_lead and a3 is actor_lead and by3 == "pq_mcp_display", (
                r3,
                by3,
            )

            # 3) `command_status` must match exact `bg_command_id` only (never match a
            # subagent's unassigned `DISPATCHED` bash) and fail closed on unknown IDs.
            bg_inv = _RobinToolInvocation(
                invocation_id="inv_lead_bg_1",
                run_id=run_lead.run_id,
                wire_call_id="",
                wire_call_id_present=False,
                public_tool_call_id="call_lead_bg_1",
                orig_call_name="bash",
                dsh_tool_name="bash",
                orig_args={"command": "sleep 5"},
                adapted_args={"command": "sleep 5"},
                status="BACKGROUNDED",
                bg_command_id="BG-MULTI-LEAD-01",
                source="relay",
            )
            sub_unassigned_bash = _RobinToolInvocation(
                invocation_id="inv_sub_bash_unassigned",
                run_id=run_sub.run_id,
                wire_call_id="",
                wire_call_id_present=False,
                public_tool_call_id="call_sub_bash_unassigned",
                orig_call_name="bash",
                dsh_tool_name="bash",
                orig_args={"command": "echo hi"},
                adapted_args={"command": "echo hi"},
                status="DISPATCHED",
                bg_command_id="",
                source="relay",
            )
            run_lead.tool_ledger.invocations[bg_inv.invocation_id] = bg_inv
            run_sub.tool_ledger.invocations[sub_unassigned_bash.invocation_id] = (
                sub_unassigned_bash
            )
            r4, a4, by4 = await _relay_resolve_target(
                "command_status", {"CommandId": "BG-MULTI-LEAD-01"}, "", None
            )
            assert r4 is run_lead and a4 is actor_lead and by4 == "command_id", (
                r4,
                by4,
            )
            r_miss, a_miss, by_miss = await _relay_resolve_target(
                "command_status", {"CommandId": "BG-UNKNOWN-999"}, "", None
            )
            assert (
                r_miss is None and a_miss is None and by_miss == "command_id_not_found"
            ), (r_miss, by_miss)
            st_miss, _, body_miss = await _relay_mcp_tools_call(
                "command_status",
                {"CommandId": "BG-UNKNOWN-999"},
                81,
                http_id="h_selftest_cmd_miss",
                connection_id="ws_selftest_multi",
                abort_evt=None,
            )
            assert st_miss == 200 and json.loads(body_miss)["result"]["isError"] is True

            # 4) Aborted request must immediately return `aborted`/`cancelled` and never
            # fall back to dispatching on any run.
            aborted_evt = asyncio.Event()
            aborted_evt.set()
            r_ab, a_ab, by_ab = await _relay_resolve_target(
                "read", {"file_path": "test.txt"}, "", aborted_evt
            )
            assert r_ab is None and a_ab is None and by_ab == "aborted", (r_ab, by_ab)
            prev_lead_cnt = len(run_lead.tool_ledger.invocations)
            prev_sub_cnt = len(run_sub.tool_ledger.invocations)
            st_ab, _, body_ab = await _relay_mcp_tools_call(
                "read",
                {"file_path": "test.txt"},
                82,
                http_id="h_selftest_aborted",
                connection_id="ws_selftest_multi",
                abort_evt=aborted_evt,
            )
            assert st_ab == 200
            ab_res = json.loads(body_ab)["result"]
            assert ab_res["isError"] is True
            assert "cancelled" in ab_res["content"][0]["text"]
            assert len(run_lead.tool_ledger.invocations) == prev_lead_cnt
            assert len(run_sub.tool_ledger.invocations) == prev_sub_cnt

            # 5) Concurrent same-name tool without `wire_call_id` must fail closed as
            # `ambiguous`; supplying `wire_call_id` disambiguates deterministically.
            f_amb_lead = _build_mcp_live_pq_frame(
                display_text="VEH MCP Server",
                ns="custom_mcp__selftest",
                tool_name="wait_agent",
                call_id="wire_amb_lead_1",
            )
            f_amb_sub = _build_mcp_live_pq_frame(
                display_text="VEH MCP Server",
                ns="custom_mcp__selftest",
                tool_name="wait_agent",
                call_id="wire_amb_sub_1",
            )
            dec_lead.feed_pq_frame(f_amb_lead)
            dec_sub.feed_pq_frame(f_amb_sub)
            r_amb, a_amb, by_amb = await _relay_resolve_target(
                "wait_agent", {}, "", None
            )
            assert r_amb is None and a_amb is None and by_amb == "ambiguous", (
                r_amb,
                by_amb,
            )
            st_amb, _, body_amb = await _relay_mcp_tools_call(
                "wait_agent",
                {},
                83,
                http_id="h_selftest_amb",
                connection_id="ws_selftest_multi",
                abort_evt=None,
            )
            assert st_amb == 200 and json.loads(body_amb)["result"]["isError"] is True
            r_wid, a_wid, by_wid = await _relay_resolve_target(
                "wait_agent", {}, "wire_amb_sub_1", None
            )
            assert r_wid is run_sub and a_wid is actor_sub and by_wid == "pq_wire_id", (
                r_wid,
                by_wid,
            )
            (
                r_rem_unscoped,
                a_rem_unscoped,
                by_rem_unscoped,
            ) = await _relay_resolve_target("wait_agent", {}, "", None)
            assert (
                r_rem_unscoped is None
                and a_rem_unscoped is None
                and by_rem_unscoped == "ambiguous"
            ), (r_rem_unscoped, by_rem_unscoped)
            r_rem, a_rem, by_rem = await _relay_resolve_target(
                "wait_agent", {}, "wire_amb_lead_1", None
            )
            assert (
                r_rem is run_lead and a_rem is actor_lead and by_rem == "pq_wire_id"
            ), (r_rem, by_rem)

            # 5b) Carrying `wire_call_id` must NEVER downgrade to tool_name/generic match
            # on another session while its own PQ frame is still in flight.
            f_lead_only = _build_mcp_live_pq_frame(
                display_text="VEH MCP Server",
                ns="custom_mcp__selftest",
                tool_name="wait_agent",
                call_id="wire_lead_only_1",
            )
            f_sub_early = _build_mcp_live_pq_frame(
                display_text="VEH MCP Server",
                ns="custom_mcp__selftest",
                tool_name="wait_agent",
                call_id="wire_sub_early_1",
            )
            dec_lead.feed_pq_frame(f_lead_only)
            asyncio.get_running_loop().call_later(
                0.02, dec_sub.feed_pq_frame, f_sub_early
            )
            r_strict, a_strict, by_strict = await _relay_resolve_target(
                "wait_agent", {}, "wire_sub_early_1", None
            )
            assert (
                r_strict is run_sub
                and a_strict is actor_sub
                and by_strict == "pq_wire_id"
            ), (r_strict, by_strict)
            r_lead_left, a_lead_left, by_lead_left = await _relay_resolve_target(
                "wait_agent", {}, "wire_lead_only_1", None
            )
            assert (
                r_lead_left is run_lead
                and a_lead_left is actor_lead
                and by_lead_left == "pq_wire_id"
            ), (r_lead_left, by_lead_left)

            # 5c) Mixed named announcement on lead + generic `VEH MCP Server` announcement
            # on sub must be rejected as `ambiguous` when no `wire_call_id` is present.
            f_mix_lead = _build_mcp_live_pq_frame(
                display_text="VEH MCP Server",
                ns="custom_mcp__selftest",
                tool_name="wait_agent",
                call_id="wire_mix_lead_1",
            )
            f_mix_sub = _build_mcp_live_pq_frame(
                display_text="VEH MCP Server",
                ns="",
                tool_name="",
                call_id="wire_mix_sub_1",
            )
            dec_lead.feed_pq_frame(f_mix_lead)
            dec_sub.feed_pq_frame(f_mix_sub)
            r_mix, a_mix, by_mix = await _relay_resolve_target(
                "wait_agent", {}, "", None
            )
            assert r_mix is None and a_mix is None and by_mix == "ambiguous", (
                r_mix,
                by_mix,
            )
            # Drain both mixed announcements by exact wire id so queue stays clean.
            r_d1, _, by_d1 = await _relay_resolve_target(
                "wait_agent", {}, "wire_mix_lead_1", None
            )
            r_d2, _, by_d2 = await _relay_resolve_target(
                "wait_agent", {}, "wire_mix_sub_1", None
            )
            assert r_d1 is run_lead and by_d1 == "pq_wire_id"
            assert r_d2 is run_sub and by_d2 == "pq_wire_id"

        asyncio.run(_verify_multi_session_routing())
        # 6) Merged `tools/list` catalog unions distinct tools across all live runs and
        # deduplicates shared tools; session-scoped cleanup removes non-latest sessions.
        merged_items = _relay_merged_tool_catalog()
        merged_name_list = [item["name"] for item in merged_items]
        assert len(merged_name_list) == len(set(merged_name_list)), merged_name_list
        merged_names = set(merged_name_list)
        assert {
            "wait_agent",
            "read",
            "lead_audit_tool",
            "sub_audit_tool",
        }.issubset(merged_names), merged_names
        cleared_n = _relay_clear_session_runs(session_key=run_lead.session_key)
        assert cleared_n == 1
        assert _relay_active_run() is run_sub
        assert _relay_active_actor() is actor_sub
        # Re-bind lead before clearing sub to verify clearing latest preserves remaining.
        _relay_bind_active_run(run_lead, actor_lead)
        _relay_bind_active_run(run_sub, actor_sub)
        _ROBIN_ACTIVE_RUNS.pop(run_sub.run_id, None)
        _relay_clear_active_run(run_sub)
        assert _relay_active_run() is run_lead
        assert _relay_active_actor() is actor_lead
    finally:
        _ROBIN_ACTIVE_RUNS.pop(run_lead.run_id, None)
        _ROBIN_ACTIVE_RUNS.pop(run_sub.run_id, None)
        _relay_clear_active_run(run_lead)
        _relay_clear_active_run(run_sub)
    assert _relay_active_run() is None


@selftest(domain="gemini.robin", inline=True)
def test_robin_long_running_tool_background_and_command_status():
    """Long-running DSH tool calls must transition to background and fulfill `command_status`."""
    tools = [
        {
            "type": "function",
            "function": {
                "name": "bash",
                "description": "Run a shell command.",
                "parameters": {
                    "type": "object",
                    "properties": {"command": {"type": "string"}},
                },
            },
        },
        {
            "type": "function",
            "function": {
                "name": "read",
                "description": "Read a file.",
                "parameters": {
                    "type": "object",
                    "properties": {"file_path": {"type": "string"}},
                },
            },
        },
        {
            "type": "function",
            "function": {
                "name": "edit",
                "description": "Edit a file.",
                "parameters": {
                    "type": "object",
                    "properties": {
                        "file_path": {"type": "string"},
                        "old_string": {"type": "string"},
                        "new_string": {"type": "string"},
                    },
                },
            },
        },
    ]
    ledger = _RobinToolLedger(
        "run_long_tool", tools, connected_folders=[_SELFTEST_WORKSPACE]
    )
    raw_call: dict[str, Any] = {
        "name": "client:run_command",
        "id": "call_long_1",
        "id_present": True,
        "args": {
            "CommandLine": "sleep 45 && echo long-done",
            "Cwd": _SELFTEST_WORKSPACE,
            "WaitMsBeforeAsync": 10000,
        },
    }
    inv, immediate_frame = ledger.register_ert_call(dict(raw_call))
    assert inv is not None and immediate_frame is None
    assert inv.status == "DISPATCHED"

    def _decode_ert_result(frame_bytes: bytes) -> tuple[str, str, dict[str, Any]]:
        r_name = ""
        r_id = ""
        r_struct: dict[str, Any] = {}
        for fno, wtype, val in _pb_iter_fields(frame_bytes):
            if fno != 2 or wtype != 2:
                continue
            for inner_fno, inner_wtype, inner_val in _pb_iter_fields(bytes(val)):
                if inner_fno != 1 or inner_wtype != 2:
                    continue
                for cfno, cwtype, cval in _pb_iter_fields(bytes(inner_val)):
                    if cfno == 1 and cwtype == 2:
                        r_name = bytes(cval).decode("utf-8")
                    elif cfno == 2 and cwtype == 2:
                        r_id = bytes(cval).decode("utf-8")
                    elif cfno == 3 and cwtype == 2:
                        r_struct = _pb_decode_struct(bytes(cval))
        return r_name, r_id, r_struct

    # At 10s, collect_async_keepalive_frames emits status="background" with a command_id.
    bg_frames = ledger.collect_async_keepalive_frames(
        now_monotonic=inv.dispatched_monotonic
        + GEMINI_ROBIN_TOOL_ASYNC_HANDOFF_SECONDS
        + 0.1
    )
    assert len(bg_frames) == 1
    assert inv.status == "BACKGROUNDED"
    assert inv.bg_command_id != ""
    bg_name, bg_id, bg_struct = _decode_ert_result(bg_frames[0])
    assert bg_name == "run_command" and bg_id == "call_long_1"
    assert bg_struct["status"] == "background"
    assert bg_struct["command_id"] == inv.bg_command_id
    assert bg_struct["command"] == "sleep 45 && echo long-done"
    assert bg_struct["working_directory"] == _SELFTEST_WORKSPACE

    # Replaying the original wire_call_id while backgrounded re-sends the background frame.
    replay_inv, replay_frame = ledger.register_ert_call(dict(raw_call))
    assert replay_inv is None and replay_frame == bg_frames[0]

    # A concurrent non-command_status tool call arriving while `inv` is BACKGROUNDED
    # is registered normally as DISPATCHED (never rejected with a synthetic error).
    sec_inv, sec_frame = ledger.register_ert_call(
        {
            "name": "client:view_file",
            "id": "call_view_concurrent",
            "id_present": True,
            "args": {"AbsolutePath": _SELFTEST_WORKSPACE + "/README.md"},
        }
    )
    assert sec_inv is not None and sec_frame is None
    assert sec_inv.status == "DISPATCHED"
    assert sec_inv.dsh_tool_name == "read"
    ledger.invocations.pop(sec_inv.invocation_id, None)
    ledger.by_public_id.pop(sec_inv.public_tool_call_id, None)

    # Polling an unknown CommandId when active commands already have assigned IDs
    # returns None from find_background_invocation and an immediate error frame.
    assert ledger.find_background_invocation("UNKNOWN-CMD-ID") is None
    unk_inv, unk_frame = ledger.register_ert_call(
        {
            "name": "client:command_status",
            "id": "call_status_unk",
            "id_present": True,
            "args": {"CommandId": "UNKNOWN-CMD-ID", "WaitDurationSeconds": 5},
        }
    )
    assert unk_inv is None and unk_frame is not None
    unk_name, unk_id, unk_struct = _decode_ert_result(unk_frame)
    assert unk_name == "command_status" and unk_id == "call_status_unk"
    assert unk_struct["status"] == "error"

    # Immediate status poll (WaitDurationSeconds=0) replies status="running" in place.
    cs0_inv, cs0_frame = ledger.register_ert_call(
        {
            "name": "client:command_status",
            "id": "call_status_0",
            "id_present": True,
            "args": {
                "CommandId": inv.bg_command_id,
                "WaitDurationSeconds": 0,
            },
        }
    )
    assert cs0_inv is None and cs0_frame is not None
    cs0_name, cs0_id, cs0_struct = _decode_ert_result(cs0_frame)
    assert cs0_name == "command_status" and cs0_id == "call_status_0"
    assert cs0_struct["status"] == "running"

    # Short WaitDurationSeconds (e.g. 5s) emits status="running" at 5s rather than waiting 15s.
    cs_short_inv, cs_short_frame = ledger.register_ert_call(
        {
            "name": "client:command_status",
            "id": "call_status_short",
            "id_present": True,
            "args": {
                "CommandId": inv.bg_command_id,
                "WaitDurationSeconds": 5,
            },
        }
    )
    assert cs_short_inv is None and cs_short_frame is None
    assert inv.carrier_wait_duration_seconds == 5.0
    short_hb = ledger.collect_async_keepalive_frames(
        now_monotonic=inv.carrier_dispatched_monotonic + 5.1
    )
    assert len(short_hb) == 1
    sh_name, sh_id, sh_struct = _decode_ert_result(short_hb[0])
    assert sh_name == "command_status" and sh_id == "call_status_short"
    assert sh_struct["status"] == "running"

    # Server polls client:command_status while DSH is still running -> held internally.
    cs_inv, cs_frame = ledger.register_ert_call(
        {
            "name": "client:command_status",
            "id": "call_status_1",
            "id_present": True,
            "args": {
                "CommandId": inv.bg_command_id,
                "WaitDurationSeconds": 60,
                "OutputCharacterCount": 1000,
            },
        }
    )
    assert cs_inv is None and cs_frame is None
    assert inv.carrier_call_id == "call_status_1"
    assert inv.carrier_call_name == "command_status"
    assert inv.carrier_output_char_count == 1000

    # If DSH takes another 15s, collect_async_keepalive_frames replies status="running".
    hb_frames = ledger.collect_async_keepalive_frames(
        now_monotonic=inv.carrier_dispatched_monotonic
        + GEMINI_ROBIN_COMMAND_STATUS_HEARTBEAT_SECONDS
        + 0.1
    )
    assert len(hb_frames) == 1
    hb_name, hb_id, hb_struct = _decode_ert_result(hb_frames[0])
    assert hb_name == "command_status" and hb_id == "call_status_1"
    assert hb_struct["status"] == "running"
    assert hb_struct["command_id"] == inv.bg_command_id
    assert inv.carrier_call_name == ""

    # State ordering edge case: even if `last_response_frame` is pre-populated before
    # `status == "REPORTED"`, `has_active_background_or_dispatched()` stays True until
    # `bg_done_delivered` is set when the final `status="done"` frame is actually emitted.
    inv.last_response_frame = b"prepopulated"
    inv.status = "REPORTED"
    assert inv.bg_done_delivered is False
    assert ledger.has_active_background_or_dispatched() is True
    inv.last_response_frame = b""
    inv.status = "BACKGROUNDED"

    # Next command_status poll arrives and is held until DSH finishes.
    cs_inv2, cs_frame2 = ledger.register_ert_call(
        {
            "name": "client:command_status",
            "id": "call_status_2",
            "id_present": True,
            "args": {"CommandId": inv.bg_command_id, "WaitDurationSeconds": 60},
        }
    )
    assert cs_inv2 is None and cs_frame2 is None
    assert inv.carrier_call_id == "call_status_2"

    class _FakeERT:
        def __init__(self):
            self.sent: list[bytes] = []
            self.keep_open = True

        async def send_grpc_frames(self, frames: list[bytes], end_stream: bool = False):
            self.sent.extend(frames)

    run = _RobinRunState(
        run_id="run_long_tool",
        session_key="long_key",
        client_session_id="long_key",
        principal_id="p",
        execution_state="WAITING_TOOLS",
        attachment_state="TOOL_HANDOFF",
    )
    run.tool_ledger = ledger
    decoder = _RobinStreamDecoder("chatcmpl-long", 0, "gemini:gemini-4-argon", run=run)
    decoder.pending_tool_calls = [
        {
            "id": inv.public_tool_call_id,
            "name": "bash",
            "_orig_call_name": "run_command",
            "wire_call_id": "call_long_1",
            "wire_call_id_present": True,
            "_orig_args": raw_call["args"],
        }
    ]
    ert = _FakeERT()
    actor = _RobinRunActor(
        session_id="long_key",
        session_key="long_key",
        boot_key="long_key",
        full_key="",
        http_session=cast(Any, None),
        response=None,
        iterator=None,
        decoder=decoder,
        run=run,
        conversation_id="c_long_conv",
        ert_response=ert,
        pending_tool_calls=list(decoder.pending_tool_calls),
    )
    orig_save_run = _m_ve_gemini_common_store.get_dsh_store().save_run
    cast(Any, _m_ve_gemini_common_store._GEMINI_DSH_STORE).save_run = lambda r: None
    try:
        asyncio.run(
            actor.submit_tool_results(
                [
                    {
                        "role": "tool",
                        "tool_call_id": inv.public_tool_call_id,
                        "name": "bash",
                        "content": "long-done\n",
                    }
                ]
            )
        )
    finally:
        cast(Any, _m_ve_gemini_common_store._GEMINI_DSH_STORE).save_run = orig_save_run

    assert len(ert.sent) == 1
    assert inv.bg_done_delivered is True
    assert ledger.has_active_background_or_dispatched() is False
    done_name, done_id, done_struct = _decode_ert_result(ert.sent[0])
    assert done_name == "command_status" and done_id == "call_status_2"
    assert done_struct["status"] == "done"
    assert done_struct["exit_code"] == "0"
    assert done_struct["stdout"] == "long-done\n"
    assert done_struct["command_id"] == inv.bg_command_id

    # Verify _ert_driver_loop does not cancel _RobinMuxContent.iter_any() across
    # multiple 0.5s async poll timeouts while waiting for a long-running tool.
    async def _verify_ert_driver_poll_preserves_mux_stream() -> None:
        class _DummyMux:
            conn = None

            def __init__(self) -> None:
                self.sent_payloads: list[bytes] = []
                self.released_streams: list[int] = []
                self.sent_event = asyncio.Event()

            async def send_data(
                self, stream_id: int, payload: bytes, *, end_stream: bool = False
            ) -> None:
                self.sent_payloads.append(bytes(payload))
                self.sent_event.set()

            async def release_stream(
                self, stream_id: int, *, reset: bool = False
            ) -> None:
                self.released_streams.append(stream_id)

        dummy_mux = _DummyMux()
        st = _RobinHTTP2StreamState(
            stream_id=77,
            status=200,
            headers={":status": "200"},
            queue=asyncio.Queue(),
            headers_ready=asyncio.get_running_loop().create_future(),
            ended_event=asyncio.Event(),
        )
        mux_resp = _RobinMuxResponse(cast(Any, dummy_mux), st)
        mux_resp.keep_open = True
        mux_iter = mux_resp.content.iter_any()

        has_ert_poll_timeout = True
        orig_ert_poll_timeout = _ve_get_global("_ERT_POLL_TIMEOUT_SECONDS")
        if has_ert_poll_timeout:
            _ve_patch_global("_ERT_POLL_TIMEOUT_SECONDS", 0.02)

        poll_ledger = _RobinToolLedger(
            "run_poll_mux", tools, connected_folders=[_SELFTEST_WORKSPACE]
        )
        poll_inv, _ = poll_ledger.register_ert_call(dict(raw_call))
        assert poll_inv is not None
        poll_inv.dispatched_monotonic = (
            time.monotonic()
            - GEMINI_ROBIN_TOOL_ASYNC_HANDOFF_SECONDS
            + (0.03 if has_ert_poll_timeout else 0.25)
        )
        poll_run = _RobinRunState(
            run_id="run_poll_mux",
            session_key="poll_key",
            client_session_id="poll_key",
            principal_id="p",
            execution_state="WAITING_TOOLS",
            attachment_state="TOOL_HANDOFF",
        )
        poll_run.tool_ledger = poll_ledger
        poll_dec = _RobinStreamDecoder(
            "chatcmpl-poll", 0, "gemini:gemini-4-argon", run=poll_run
        )
        poll_dec.conversation_id = "c_poll_conv"
        poll_actor = _RobinRunActor(
            session_id="poll_key",
            session_key="poll_key",
            boot_key="poll_key",
            full_key="",
            http_session=cast(Any, None),
            response=mux_resp,
            iterator=None,
            decoder=poll_dec,
            run=poll_run,
            conversation_id="c_poll_conv",
            ert_response=mux_resp,
            ert_iterator=mux_iter,
        )
        orig_save = _m_ve_gemini_common_store.get_dsh_store().save_run
        cast(Any, _m_ve_gemini_common_store._GEMINI_DSH_STORE).save_run = lambda r: None
        driver_task = asyncio.create_task(poll_actor._ert_driver_loop(mux_iter))
        try:
            # Wait for the poll timeout to emit the status="background" handoff frame
            # without cancelling mux_iter or releasing mux_resp.
            await asyncio.wait_for(dummy_mux.sent_event.wait(), timeout=2.0)
            assert not mux_resp._done
            assert dummy_mux.released_streams == []
            assert poll_inv.status == "BACKGROUNDED"
            assert len(dummy_mux.sent_payloads) == 1
        finally:
            if has_ert_poll_timeout:
                _ve_patch_global("_ERT_POLL_TIMEOUT_SECONDS", orig_ert_poll_timeout)
            cast(Any, _m_ve_gemini_common_store._GEMINI_DSH_STORE).save_run = orig_save
            poll_run.execution_state = "TERMINAL"
            driver_task.cancel()
            try:
                await driver_task
            except asyncio.CancelledError:
                pass

    asyncio.run(_verify_ert_driver_poll_preserves_mux_stream())

    # Verify 3-layer DSH background job handling + ERT outbound retry:
    assert inv.adapted_args.get("timeoutMs") == GEMINI_ROBIN_DSH_BASH_MIN_TIMEOUT_MS
    bg_cut_inv, _ = ledger.register_ert_call(
        {
            "name": "client:run_command",
            "id": "call_bg_cut_1",
            "id_present": True,
            "args": {"CommandLine": "sleep 60 && echo cutover-done"},
        }
    )
    assert bg_cut_inv is not None and bg_cut_inv.status == "DISPATCHED"
    first_pub_id = bg_cut_inv.public_tool_call_id
    decoder.pending_tool_calls = [
        {
            "id": first_pub_id,
            "name": "bash",
            "_orig_call_name": "run_command",
            "wire_call_id": "call_bg_cut_1",
            "wire_call_id_present": True,
            "_orig_args": bg_cut_inv.orig_args,
        }
    ]
    actor.pending_tool_calls = list(decoder.pending_tool_calls)
    ert.sent.clear()
    orig_save_run2 = _m_ve_gemini_common_store.get_dsh_store().save_run
    cast(Any, _m_ve_gemini_common_store._GEMINI_DSH_STORE).save_run = lambda r: None
    try:
        # 1) Cutover output in DISPATCHED state immediately sends status="background" to ERT
        #    and maps subsequent command_status / send_command_input to job_output / job_kill
        asyncio.run(
            actor.submit_tool_results(
                [
                    {
                        "role": "tool",
                        "tool_call_id": first_pub_id,
                        "name": "bash",
                        "content": "[still running after 10000ms; moved to background job bash-180]\nThe command keeps running in the background.",
                    }
                ]
            )
        )
        assert len(ert.sent) == 1
        assert bg_cut_inv.bg_job_id == "bash-180"
        assert bg_cut_inv.bg_command_id == "bash-180"
        assert bg_cut_inv.status == "BACKGROUNDED"
        bg_h_name, bg_h_id, bg_h_struct = _decode_ert_result(ert.sent[0])
        assert bg_h_name == "run_command" and bg_h_id == "call_bg_cut_1"
        assert (
            bg_h_struct["status"] == "background"
            and bg_h_struct["command_id"] == "bash-180"
        )
        ert.sent.clear()
        # Model calls command_status -> mapped to independent job_output invocation
        mapped_inv, mapped_frame = ledger.register_ert_call(
            {
                "name": "client:command_status",
                "id": "call_cs_180",
                "id_present": True,
                "args": {"CommandId": "bash-180", "WaitDurationSeconds": 10},
            }
        )
        assert mapped_frame is None and mapped_inv is not None
        assert mapped_inv is not bg_cut_inv and mapped_inv.bg_parent_inv is bg_cut_inv
        assert mapped_inv.dsh_tool_name == "job_output"
        assert mapped_inv.adapted_args == {
            "job_id": "bash-180",
            "wait": True,
            "timeout_ms": 10000,
        }
        jobout_pub_id = mapped_inv.public_tool_call_id
        decoder.pending_tool_calls = [
            {
                "id": jobout_pub_id,
                "name": "job_output",
                "_orig_call_name": "command_status",
                "wire_call_id": "call_cs_180",
                "wire_call_id_present": True,
                "args": mapped_inv.adapted_args,
            }
        ]
        actor.pending_tool_calls = list(decoder.pending_tool_calls)
        # Verify send_command_input(Terminate=True) maps to independent job_kill without clobbering mapped_inv
        kill_inv, kill_frame = ledger.register_ert_call(
            {
                "name": "client:send_command_input",
                "id": "call_kill_180",
                "id_present": True,
                "args": {"CommandId": "bash-180", "Terminate": True, "WaitMs": 2000},
            }
        )
        assert kill_frame is None and kill_inv is not None
        assert kill_inv is not bg_cut_inv and kill_inv is not mapped_inv
        assert kill_inv.bg_parent_inv is bg_cut_inv
        assert kill_inv.dsh_tool_name == "job_kill"
        assert kill_inv.adapted_args == {"job_id": "bash-180"}
        assert mapped_inv.carrier_call_id == "call_cs_180"
        # 2) Subsequent job_output completion delivers the final ERT command_status done frame
        run.state_tape.entries.extend(
            [
                _RobinStateTapeEntry(
                    state_seq=0, raw_bytes=b"", source="S", response_id=""
                ),
                _RobinStateTapeEntry(
                    state_seq=1, raw_bytes=b"", source="S", response_id=""
                ),
            ]
        )
        run.answer_projector.committed_text = "prior"
        asyncio.run(
            actor.submit_tool_results(
                [
                    {
                        "role": "tool",
                        "tool_call_id": jobout_pub_id,
                        "name": "job_output",
                        "content": "cutover-done\n[exit code: 0]",
                    }
                ]
            )
        )
    finally:
        cast(Any, _m_ve_gemini_common_store._GEMINI_DSH_STORE).save_run = orig_save_run2
    assert len(ert.sent) == 1
    assert actor.awaiting_post_tool_progress is True
    assert actor.progress_at_tool_submit == (2, 5)
    cut_name, cut_id, cut_struct = _decode_ert_result(ert.sent[0])
    assert cut_name == "command_status" and cut_id == "call_cs_180"
    assert cut_struct["status"] == "done" and "cutover-done" in cut_struct["stdout"]

    # 2b) When the post-tool PQ segment closes with `cur_progress == progress_at_tool_submit`,
    # `_pq_driver_loop` must NOT prematurely roll over ERT or resend duplicate tool responses.
    async def _verify_post_tool_ert_resend_and_timeout() -> None:
        class _DummyMuxEOF:
            conn = None

            async def release_stream(
                self, stream_id: int, *, reset: bool = False
            ) -> None:
                pass

        eof_ended_1 = asyncio.Event()
        eof_st = _RobinHTTP2StreamState(
            stream_id=88,
            status=200,
            headers={":status": "200"},
            queue=asyncio.Queue(),
            headers_ready=asyncio.get_running_loop().create_future(),
            ended_event=eof_ended_1,
        )
        eof_st.queue.put_nowait(None)
        eof_ended_1.set()
        eof_resp = _RobinMuxResponse(cast(Any, _DummyMuxEOF()), eof_st)
        actor.response = eof_resp
        actor.iterator = eof_resp.content.iter_any()
        decoder.conversation_id = "c_bg_cut_conv"
        decoder.request_id = "r_bg_cut_req"
        actor.last_tool_submit_monotonic = time.monotonic() - 30.0
        ert_rollover_calls = 0

        async def _fake_rollover_ert() -> bool:
            nonlocal ert_rollover_calls
            ert_rollover_calls += 1
            actor.ert_response = ert
            return True

        async def _fake_rollover_pq() -> bool:
            run.execution_state = "TERMINAL"
            return False

        actor._rollover_ert_stream = _fake_rollover_ert  # type: ignore[method-assign]
        actor._rollover_pq_stream = _fake_rollover_pq  # type: ignore[method-assign]
        await actor._pq_driver_loop()
        assert ert_rollover_calls == 0
        assert len(ert.sent) == 1

        # Also verify 2 consecutive `tools_resumed_event.wait()` timeouts emit a
        # `("pq_progress_notice", ...)` reminder to `mux_queue` without auto-aborting
        # (`unplanned_no_progress_failed` remains False so user retains stop control).
        eof_ended_2 = asyncio.Event()
        eof_st2 = _RobinHTTP2StreamState(
            stream_id=89,
            status=200,
            headers={":status": "200"},
            queue=asyncio.Queue(),
            headers_ready=asyncio.get_running_loop().create_future(),
            ended_event=eof_ended_2,
        )
        eof_st2.queue.put_nowait(None)
        eof_ended_2.set()
        eof_resp2 = _RobinMuxResponse(cast(Any, _DummyMuxEOF()), eof_st2)
        actor.response = eof_resp2
        actor.iterator = eof_resp2.content.iter_any()
        actor.unplanned_no_progress_failed = False
        actor.tools_resumed_event = asyncio.Event()
        while not actor.mux_queue.empty():
            actor.mux_queue.get_nowait()
        run.execution_state = "WAITING_TOOLS"
        decoder.pending_tool_calls = [{"id": "call_stuck_1", "name": "bash"}]
        rollover_calls_after_notice = 0

        async def _fake_rollover_pq_after_notice() -> bool:
            nonlocal rollover_calls_after_notice
            rollover_calls_after_notice += 1
            run.execution_state = "TERMINAL"
            return False

        actor._rollover_pq_stream = _fake_rollover_pq_after_notice  # type: ignore[method-assign]
        pass
        orig_total_to = _m_ve_core_config.GEMINI_TOTAL_TIMEOUT_SECONDS
        _m_ve_core_config.GEMINI_TOTAL_TIMEOUT_SECONDS = 0.02
        try:
            await actor._pq_driver_loop()
        finally:
            _m_ve_core_config.GEMINI_TOTAL_TIMEOUT_SECONDS = orig_total_to
        assert actor.unplanned_no_progress_failed is False
        assert rollover_calls_after_notice == 1
        queued_notices: list[dict[str, Any]] = []
        while not actor.mux_queue.empty():
            q_kind, q_item = actor.mux_queue.get_nowait()
            if q_kind == "pq_progress_notice" and isinstance(q_item, dict):
                queued_notices.append(q_item)
        assert len(queued_notices) >= 1
        assert queued_notices[0].get("reason") == "waiting_tools_timeout"

    asyncio.run(_verify_post_tool_ert_resend_and_timeout())

    # 2c) When ProcessQuery announces an in-progress client tool item (raw_status=1) in
    # `live_states_raw` (.1003.1.6) while `ProcessQuery` stays open, if the current ERT
    # stream is stale on the backend and does not deliver the tool call within 2.0s,
    # `_ert_driver_loop` must proactively reconnect ERT (`ert_wakeup_reconnect`) and
    # receive the pending tool call well before the 30s server wake-up timeout.
    async def _verify_ert_wakeup_reconnect_on_pq_tool_deficit() -> None:
        class _WakeupDummyMux:
            conn = None

            def __init__(self) -> None:
                self.released_streams: list[int] = []

            async def release_stream(
                self, stream_id: int, *, reset: bool = False
            ) -> None:
                self.released_streams.append(stream_id)

        wk_mux = _WakeupDummyMux()
        stale_st = _RobinHTTP2StreamState(
            stream_id=91,
            status=200,
            headers={":status": "200"},
            queue=asyncio.Queue(),
            headers_ready=asyncio.get_running_loop().create_future(),
            ended_event=asyncio.Event(),
        )
        stale_ert_resp = _RobinMuxResponse(cast(Any, wk_mux), stale_st)
        stale_ert_resp.keep_open = True
        stale_ert_iter = stale_ert_resp.content.iter_any()

        fresh_st = _RobinHTTP2StreamState(
            stream_id=93,
            status=200,
            headers={":status": "200"},
            queue=asyncio.Queue(),
            headers_ready=asyncio.get_running_loop().create_future(),
            ended_event=asyncio.Event(),
        )
        # Build a synthetic ExecuteRemoteToolsResponse carrying client:view_file
        arg_entry = _pb_bytes_field(1, b"AbsolutePath") + _pb_bytes_field(
            2, _pb_bytes_field(3, f"{_SELFTEST_WORKSPACE}/sample.py".encode("utf-8"))
        )
        fc_pb = (
            _pb_bytes_field(1, b"client:view_file")
            + _pb_bytes_field(2, b"call_wakeup_selftest_1")
            + _pb_bytes_field(3, _pb_bytes_field(1, arg_entry))
        )
        ert_call_resp_pb = _pb_bytes_field(2, _pb_bytes_field(1, fc_pb))
        fresh_st.queue.put_nowait(_robin_pack_grpc_frames([ert_call_resp_pb]))
        fresh_ert_resp = _RobinMuxResponse(cast(Any, wk_mux), fresh_st)
        fresh_ert_resp.keep_open = True

        wk_run = _RobinRunState(
            run_id="run_wk_test",
            session_key="wk_key",
            client_session_id="wk_key",
            principal_id="p",
            execution_state="RUNNING",
            attachment_state="STREAMING",
            conversation_id="c_wk_conv",
            request_id="r_wk_req",
        )
        wk_run.tool_ledger = _RobinToolLedger(
            "run_wk_test", tools, connected_folders=[_SELFTEST_WORKSPACE]
        )
        wk_dec = _RobinStreamDecoder(
            "chatcmpl-wk", 0, "gemini:gemini-4-argon", run=wk_run
        )
        # Feed a ProcessQuery frame announcing an in-progress client tool (raw_status=1)
        tool_ns_pb = _pb_bytes_field(1, b"client") + _pb_bytes_field(2, b"execute_mcp")
        tool_item_pb = (
            _pb_bytes_field(1, b"Reading sample.py")
            + _pb_varint_field(4, 1)
            + _pb_bytes_field(8, _pb_bytes_field(1, tool_ns_pb))
            + _pb_bytes_field(10, b"call_wakeup_selftest_1")
        )
        live_state_pb = _pb_bytes_field(13, _pb_bytes_field(1, tool_item_pb))
        ext1003_inner = (
            _pb_bytes_field(
                2,
                _pb_bytes_field(1, b"c_wk_conv") + _pb_bytes_field(2, b"r_wk_req"),
            )
            + _pb_bytes_field(4, _pb_bytes_field(1, b"rc_wk_resp"))
            + _pb_bytes_field(6, live_state_pb)
        )
        pq_announce_frame = _pb_bytes_field(1003, _pb_bytes_field(1, ext1003_inner))
        wk_dec.feed_pq_frame(pq_announce_frame)
        assert "call_wakeup_selftest_1" in wk_dec.announced_client_tool_ids
        assert wk_dec.step_ert_received_any is False
        # Backdate timestamps by 2.1s so the 2.0s deficit watchdog triggers on the first iteration
        wk_dec.step_unmatched_pq_tool_monotonic = time.monotonic() - 2.1

        class _FakeCustomSession:
            closed = False

            def __init__(self) -> None:
                self.ert_connect_calls = 0

            async def post(
                self, url: str, data: Any = None, headers: Any = None, **kw: Any
            ) -> Any:
                if url == GEMINI_ROBIN_EXECUTE_REMOTE_TOOLS_URL:
                    self.ert_connect_calls += 1
                    return fresh_ert_resp
                dummy_resp = type(
                    "DummyResp",
                    (),
                    {"status": 200, "release": lambda self: None},
                )
                return dummy_resp()

        fake_sess = _FakeCustomSession()
        wk_actor = _RobinRunActor(
            session_id="wk_key",
            session_key="wk_key",
            boot_key="wk_key",
            full_key="",
            http_session=cast(Any, fake_sess),
            response=stale_ert_resp,
            iterator=None,
            decoder=wk_dec,
            run=wk_run,
            conversation_id="c_wk_conv",
            access_token="tok_wk_selftest",
            ert_response=stale_ert_resp,
            ert_iterator=stale_ert_iter,
        )
        wk_actor.ert_opened_monotonic = time.monotonic() - 2.5
        wk_task = asyncio.create_task(wk_actor._ert_driver_loop(stale_ert_iter))
        try:
            q_item = await asyncio.wait_for(wk_actor.mux_queue.get(), timeout=1.5)
            assert q_item[0] == "ert_chunks"
            assert fake_sess.ert_connect_calls == 1
            assert 91 in wk_mux.released_streams
            assert wk_dec.step_ert_received_any is True
            assert wk_dec.step_ert_wakeup_done is True
            assert wk_dec.step_unmatched_pq_tool_monotonic == 0.0
            assert len(wk_dec.pending_tool_calls) == 1
            assert wk_dec.pending_tool_calls[0]["name"] == "read"
        finally:
            wk_run.execution_state = "TERMINAL"
            wk_task.cancel()
            try:
                await wk_task
            except asyncio.CancelledError:
                pass

    # Regression: if an earlier `ert_wakeup_reconnect` reconnected ERT without delivering
    # a tool result (so `_finalize_ert_tool_submit` never ran and `step_ert_wakeup_done`
    # remained True), a subsequent brand-new client tool announced in `ProcessQuery` must
    # reset `step_ert_wakeup_done` and re-arm the wakeup watchdog so ERT reconnects again
    # instead of starving until the 240s rollover and hitting `Mac did not connect within 30s`.
    async def _verify_ert_wakeup_rearms_after_unanswered_wakeup() -> None:
        class _RearmDummyMux:
            conn = None

            def __init__(self) -> None:
                self.released_streams: list[int] = []

            async def release_stream(
                self, stream_id: int, *, reset: bool = False
            ) -> None:
                self.released_streams.append(stream_id)

        rm_mux = _RearmDummyMux()

        def _make_ert_resp(
            sid: int,
        ) -> tuple[_RobinHTTP2StreamState, _RobinMuxResponse]:
            st = _RobinHTTP2StreamState(
                stream_id=sid,
                status=200,
                headers={":status": "200"},
                queue=asyncio.Queue(),
                headers_ready=asyncio.get_running_loop().create_future(),
                ended_event=asyncio.Event(),
            )
            resp = _RobinMuxResponse(cast(Any, rm_mux), st)
            resp.keep_open = True
            return st, resp

        _, st0_resp = _make_ert_resp(101)
        st0_iter = st0_resp.content.iter_any()
        _, st1_resp = _make_ert_resp(
            103
        )  # First wakeup connects here, delivers no tool
        st2, st2_resp = _make_ert_resp(
            105
        )  # Second wakeup connects here, delivers tool #2

        arg_entry_2 = _pb_bytes_field(1, b"AbsolutePath") + _pb_bytes_field(
            2, _pb_bytes_field(3, f"{_SELFTEST_WORKSPACE}/sample2.py".encode("utf-8"))
        )
        fc_pb_2 = (
            _pb_bytes_field(1, b"client:view_file")
            + _pb_bytes_field(2, b"call_wakeup_rearm_2")
            + _pb_bytes_field(3, _pb_bytes_field(1, arg_entry_2))
        )
        st2.queue.put_nowait(
            _robin_pack_grpc_frames([_pb_bytes_field(2, _pb_bytes_field(1, fc_pb_2))])
        )

        rm_run = _RobinRunState(
            run_id="run_wk_rearm",
            session_key="wk_rearm_key",
            client_session_id="wk_rearm_key",
            principal_id="p",
            execution_state="RUNNING",
            attachment_state="STREAMING",
            conversation_id="c_wk_rearm",
            request_id="r_wk_rearm",
        )
        rm_run.tool_ledger = _RobinToolLedger(
            "run_wk_rearm", tools, connected_folders=[_SELFTEST_WORKSPACE]
        )
        rm_dec = _RobinStreamDecoder(
            "chatcmpl-wkrearm", 0, "gemini:gemini-4-argon", run=rm_run
        )

        def _build_pq_tool_announce(cid: bytes) -> bytes:
            t_ns = _pb_bytes_field(1, b"client") + _pb_bytes_field(2, b"execute_mcp")
            t_item = (
                _pb_bytes_field(1, b"Reading file")
                + _pb_varint_field(4, 1)
                + _pb_bytes_field(8, _pb_bytes_field(1, t_ns))
                + _pb_bytes_field(10, cid)
            )
            ls_pb = _pb_bytes_field(13, _pb_bytes_field(1, t_item))
            inner = (
                _pb_bytes_field(
                    2,
                    _pb_bytes_field(1, b"c_wk_rearm")
                    + _pb_bytes_field(2, b"r_wk_rearm"),
                )
                + _pb_bytes_field(4, _pb_bytes_field(1, b"rc_wk_rearm"))
                + _pb_bytes_field(6, ls_pb)
            )
            return _pb_bytes_field(1003, _pb_bytes_field(1, inner))

        rm_dec.feed_pq_frame(_build_pq_tool_announce(b"call_wakeup_rearm_1"))
        rm_dec.step_unmatched_pq_tool_monotonic = time.monotonic() - 2.1

        connect_events: list[asyncio.Event] = [asyncio.Event(), asyncio.Event()]

        class _RearmSession:
            closed = False

            def __init__(self) -> None:
                self.ert_connect_calls = 0

            async def post(
                self, url: str, data: Any = None, headers: Any = None, **kw: Any
            ) -> Any:
                if url == GEMINI_ROBIN_EXECUTE_REMOTE_TOOLS_URL:
                    self.ert_connect_calls += 1
                    idx = self.ert_connect_calls - 1
                    if idx < len(connect_events):
                        connect_events[idx].set()
                    return st1_resp if self.ert_connect_calls == 1 else st2_resp
                dummy_resp = type(
                    "DummyResp",
                    (),
                    {"status": 200, "release": lambda self: None},
                )
                return dummy_resp()

        rm_sess = _RearmSession()
        rm_actor = _RobinRunActor(
            session_id="wk_rearm_key",
            session_key="wk_rearm_key",
            boot_key="wk_rearm_key",
            full_key="",
            http_session=cast(Any, rm_sess),
            response=st0_resp,
            iterator=None,
            decoder=rm_dec,
            run=rm_run,
            conversation_id="c_wk_rearm",
            access_token="tok_wk_rearm",
            ert_response=st0_resp,
            ert_iterator=st0_iter,
        )
        rm_actor.ert_opened_monotonic = time.monotonic() - 2.5
        rm_task = asyncio.create_task(rm_actor._ert_driver_loop(st0_iter))
        try:
            # 1) First wakeup connects to st1_resp (which never sends a tool call)
            await asyncio.wait_for(connect_events[0].wait(), timeout=1.5)
            await asyncio.sleep(0.05)
            assert rm_sess.ert_connect_calls == 1
            assert rm_dec.step_ert_wakeup_done is True

            # 2) New client tool #2 is announced in ProcessQuery -> must reset
            #    step_ert_wakeup_done, but MUST respect the 2.0s cooldown before reconnecting.
            rm_dec.feed_pq_frame(_build_pq_tool_announce(b"call_wakeup_rearm_2"))
            assert rm_dec.step_ert_wakeup_done is False
            assert rm_dec.step_unmatched_pq_tool_monotonic > 0.0
            await asyncio.sleep(0.15)
            assert rm_sess.ert_connect_calls == 1

            # 3) Once the 2.0s cooldown elapses, the second wakeup reconnect triggers.
            rm_dec.step_unmatched_pq_tool_monotonic = time.monotonic() - 2.1
            rm_actor.ert_opened_monotonic = time.monotonic() - 2.5
            rm_actor.last_ert_wakeup_monotonic = time.monotonic() - 2.5

            q_item_2 = await asyncio.wait_for(rm_actor.mux_queue.get(), timeout=1.5)
            assert q_item_2[0] == "ert_chunks"
            assert rm_sess.ert_connect_calls == 2
            assert 101 in rm_mux.released_streams
            assert 103 in rm_mux.released_streams
            assert len(rm_dec.pending_tool_calls) == 1
            assert rm_dec.pending_tool_calls[0]["name"] == "read"

            # 4) Replaying the exact same PQ tool announcement (`call_wakeup_rearm_2`)
            #    must NOT reset `step_ert_wakeup_done` or trigger a 3rd reconnect.
            assert rm_dec.step_ert_wakeup_done is True
            rm_dec.pending_tool_calls.clear()
            rm_dec.feed_pq_frame(_build_pq_tool_announce(b"call_wakeup_rearm_2"))
            assert rm_dec.step_ert_wakeup_done is True
            rm_actor.ert_opened_monotonic = time.monotonic() - 2.5
            rm_actor.last_ert_wakeup_monotonic = time.monotonic() - 2.5
            await asyncio.sleep(0.15)
            assert rm_sess.ert_connect_calls == 2
        finally:
            rm_run.execution_state = "TERMINAL"
            rm_task.cancel()
            try:
                await rm_task
            except asyncio.CancelledError:
                pass

    # Regression: premature mid-turn `RemoteToolSessionComplete` (`ert_session_complete=True`)
    # must NOT abort `_ert_driver_loop` when `wakeup_reconnect` fires for a new PQ-announced
    # client tool while the turn is still running; it must clear `ert_session_complete` and
    # reconnect immediately. Conversely, if `decoder.is_completed` is already True, it must exit
    # without opening a redundant ERT stream.
    async def _verify_ert_wakeup_clears_premature_session_complete() -> None:
        class _PreDoneMux:
            conn = None

            def __init__(self) -> None:
                self.closed = False
                self.released_streams: list[int] = []

            async def release_stream(
                self, stream_id: int, *, reset: bool = False
            ) -> None:
                self.released_streams.append(stream_id)

        pd_mux = _PreDoneMux()

        def _make_pd_ert_resp(
            sid: int,
        ) -> tuple[_RobinHTTP2StreamState, _RobinMuxResponse]:
            st = _RobinHTTP2StreamState(
                stream_id=sid,
                status=200,
                headers={":status": "200"},
                queue=asyncio.Queue(),
                headers_ready=asyncio.get_running_loop().create_future(),
                ended_event=asyncio.Event(),
            )
            resp = _RobinMuxResponse(cast(Any, pd_mux), st)
            resp.keep_open = True
            return st, resp

        _, st0_resp = _make_pd_ert_resp(201)
        st0_iter = st0_resp.content.iter_any()
        st1, st1_resp = _make_pd_ert_resp(203)

        arg_entry_pd = _pb_bytes_field(1, b"AbsolutePath") + _pb_bytes_field(
            2, _pb_bytes_field(3, f"{_SELFTEST_WORKSPACE}/sample_pd.py".encode("utf-8"))
        )
        fc_pb_pd = (
            _pb_bytes_field(1, b"client:view_file")
            + _pb_bytes_field(2, b"call_premature_1")
            + _pb_bytes_field(3, _pb_bytes_field(1, arg_entry_pd))
        )
        st1.queue.put_nowait(
            _robin_pack_grpc_frames([_pb_bytes_field(2, _pb_bytes_field(1, fc_pb_pd))])
        )

        pd_run = _RobinRunState(
            run_id="run_wk_premature",
            session_key="wk_premature_key",
            client_session_id="wk_premature_key",
            principal_id="p",
            execution_state="RUNNING",
            attachment_state="STREAMING",
            conversation_id="c_wk_premature",
            request_id="r_wk_premature",
        )
        pd_run.tool_ledger = _RobinToolLedger(
            "run_wk_premature", tools, connected_folders=[_SELFTEST_WORKSPACE]
        )
        pd_dec = _RobinStreamDecoder(
            "chatcmpl-wkpremature", 0, "gemini:gemini-4-argon", run=pd_run
        )

        def _build_pd_pq_announce(cid: bytes) -> bytes:
            t_ns = _pb_bytes_field(1, b"client") + _pb_bytes_field(2, b"execute_mcp")
            t_item = (
                _pb_bytes_field(1, b"Reading file")
                + _pb_varint_field(4, 1)
                + _pb_bytes_field(8, _pb_bytes_field(1, t_ns))
                + _pb_bytes_field(10, cid)
            )
            ls_pb = _pb_bytes_field(13, _pb_bytes_field(1, t_item))
            inner = (
                _pb_bytes_field(
                    2,
                    _pb_bytes_field(1, b"c_wk_premature")
                    + _pb_bytes_field(2, b"r_wk_premature"),
                )
                + _pb_bytes_field(4, _pb_bytes_field(1, b"rc_wk_premature"))
                + _pb_bytes_field(6, ls_pb)
            )
            return _pb_bytes_field(1003, _pb_bytes_field(1, inner))

        # Simulate premature mid-turn `RemoteToolSessionComplete` before new PQ tool arrives
        pd_dec.ert_session_complete = True
        pd_run.ert_transport_state = "ENDED"
        pd_dec.feed_pq_frame(_build_pd_pq_announce(b"call_premature_1"))
        assert pd_dec.step_announced_count == 1
        pd_dec.step_unmatched_pq_tool_monotonic = time.monotonic() - 2.1

        class _PreDoneSession:
            def __init__(self, next_resp: Any) -> None:
                self._next_resp = next_resp
                self.ert_connect_calls = 0

            async def post(
                self, url: str, data: Any = None, headers: Any = None, **kw: Any
            ) -> Any:
                if url == GEMINI_ROBIN_EXECUTE_REMOTE_TOOLS_URL:
                    self.ert_connect_calls += 1
                    return self._next_resp
                dummy_resp = type(
                    "DummyResp",
                    (),
                    {"status": 200, "release": lambda self: None},
                )
                return dummy_resp()

        pd_sess = _PreDoneSession(st1_resp)
        pd_actor = _RobinRunActor(
            session_id="wk_premature_key",
            session_key="wk_premature_key",
            boot_key="wk_premature_key",
            full_key="",
            http_session=cast(Any, pd_sess),
            response=st0_resp,
            iterator=None,
            decoder=pd_dec,
            run=pd_run,
            conversation_id="c_wk_premature",
            access_token="tok_wk_premature",
            ert_response=st0_resp,
            ert_iterator=st0_iter,
        )
        pd_actor.ert_opened_monotonic = time.monotonic() - 2.5
        pd_task = asyncio.create_task(pd_actor._ert_driver_loop(st0_iter))
        try:
            q_item = await asyncio.wait_for(pd_actor.mux_queue.get(), timeout=1.5)
            assert q_item[0] == "ert_chunks"
            assert pd_sess.ert_connect_calls == 1
            assert pd_dec.ert_session_complete is False
            assert len(pd_dec.pending_tool_calls) == 1
            assert pd_dec.pending_tool_calls[0]["name"] == "read"
        finally:
            pd_run.execution_state = "TERMINAL"
            pd_task.cancel()
            try:
                await pd_task
            except asyncio.CancelledError:
                pass

        # Completed turn race guard: even when `wakeup_reconnect=True` fires inside the
        # inner loop, if `is_completed` flips to True before reconnect, `_ert_driver_loop`
        # must NOT clear `ert_session_complete` or open a new ERT stream.
        done_run = _RobinRunState(
            run_id="run_wk_done_race",
            session_key="wk_done_race_key",
            client_session_id="wk_done_race_key",
            principal_id="p",
            execution_state="RUNNING",
            attachment_state="STREAMING",
            conversation_id="c_wk_done_race",
            request_id="r_wk_done_race",
        )
        done_run.tool_ledger = _RobinToolLedger(
            "run_wk_done_race", tools, connected_folders=[_SELFTEST_WORKSPACE]
        )
        done_dec = _RobinStreamDecoder(
            "chatcmpl-wkdonerace", 0, "gemini:gemini-4-argon", run=done_run
        )
        done_dec.ert_session_complete = True
        done_dec.feed_pq_frame(_build_pd_pq_announce(b"call_done_race_1"))
        done_dec.step_unmatched_pq_tool_monotonic = time.monotonic() - 2.1
        _, done_resp = _make_pd_ert_resp(205)
        orig_done_release = done_resp.release

        def _flip_completed_on_release() -> None:
            done_dec.is_completed = True
            orig_done_release()

        cast(Any, done_resp).release = _flip_completed_on_release
        done_iter = done_resp.content.iter_any()
        done_sess = _PreDoneSession(st1_resp)
        done_actor = _RobinRunActor(
            session_id="wk_done_race_key",
            session_key="wk_done_race_key",
            boot_key="wk_done_race_key",
            full_key="",
            http_session=cast(Any, done_sess),
            response=st0_resp,
            iterator=None,
            decoder=done_dec,
            run=done_run,
            conversation_id="c_wk_done_race",
            access_token="tok_wk_done_race",
            ert_response=done_resp,
            ert_iterator=done_iter,
        )
        done_actor.ert_opened_monotonic = time.monotonic() - 2.5
        await asyncio.wait_for(done_actor._ert_driver_loop(done_iter), timeout=1.0)
        assert done_dec.step_ert_wakeup_done is True
        assert done_dec.is_completed is True
        assert done_sess.ert_connect_calls == 0
        assert done_run.ert_transport_state == "ENDED"

    # Regression: PQ unplanned EOF with premature `ert_session_complete=True` must:
    # 1) skip `ListConversationTurns` reconciliation when `awaiting_post_tool_progress=True`
    #    or unmatched/pending-wakeup PQ tools exist and `committed_text` is empty;
    # 2) enforce the pre-rollover reconcile timeout when reconciliation is eligible, releasing
    #    the timed-out response and continuing immediately to `resumeTurn`.
    async def _verify_pq_unplanned_eof_reconcile_gating_and_timeout() -> None:
        class _ListTurnsSpySession:
            def __init__(self, *, hang_list_turns: bool = False) -> None:
                self.list_turns_calls = 0
                self.hang_list_turns = hang_list_turns
                self.released_responses: list[bool] = []

            async def post(self, url: str, **kwargs: Any) -> Any:
                self.list_turns_calls += 1
                parent = self

                class _SpyResp:
                    def __init__(self) -> None:
                        self.released = False

                    async def read(self) -> bytes:
                        if parent.hang_list_turns:
                            await asyncio.Event().wait()
                        return b""

                    def release(self) -> None:
                        self.released = True
                        parent.released_responses.append(True)

                return _SpyResp()

        class _EofIter:
            def __aiter__(self):
                return self

            async def __anext__(self) -> bytes:
                raise StopAsyncIteration

        class _StubH2Resp(_RobinHTTP2Response):
            def __init__(self) -> None:
                super().__init__(200, {"grpc-status": "0"}, None, None, None, 1, [])

        class _FrameIter:
            def __init__(self, frames: list[bytes]) -> None:
                self._frames = list(frames)

            def __aiter__(self):
                return self

            async def __anext__(self) -> bytes:
                if self._frames:
                    return self._frames.pop(0)
                raise StopAsyncIteration

        async def _drive_and_decode(
            actor_obj: _RobinRunActor, dec_obj: _RobinStreamDecoder
        ) -> None:
            driver_task = asyncio.create_task(actor_obj._pq_driver_loop())
            try:
                while True:
                    qk, qv = await asyncio.wait_for(
                        actor_obj.mux_queue.get(), timeout=2.0
                    )
                    if qk == "pq" and isinstance(qv, bytes):
                        dec_obj.feed_bytes(qv)
                    elif qk == "pq_rollover":
                        dec_obj.on_pq_stream_rollover()
                    elif qk == "pq_eof":
                        break
            finally:
                await asyncio.wait_for(driver_task, timeout=2.0)

        # Case 1: awaiting_post_tool_progress=True + empty committed_text -> skip ListConversationTurns
        run1 = _RobinRunState(
            run_id="run_pq_gate_1",
            session_key="boot_pq_gate_1",
            client_session_id="boot_pq_gate_1",
            principal_id="p",
            execution_state="RUNNING",
            attachment_state="STREAMING",
            conversation_id="c_pq_gate_1",
            request_id="r_pq_gate_1",
        )
        dec1 = _RobinStreamDecoder(
            "chatcmpl-pqgate1", 0, "gemini:gemini-4-argon", run=run1
        )
        dec1.conversation_id = "c_pq_gate_1"
        dec1.request_id = "r_pq_gate_1"
        dec1.ert_session_complete = True
        sess1 = _ListTurnsSpySession(hang_list_turns=True)
        actor1 = _RobinRunActor(
            session_id="s_pq_gate_1",
            session_key="boot_pq_gate_1",
            boot_key="boot_pq_gate_1",
            full_key="",
            http_session=cast(Any, sess1),
            response=_StubH2Resp(),
            iterator=_EofIter(),
            decoder=dec1,
            run=run1,
            conversation_id="c_pq_gate_1",
            request_id="r_pq_gate_1",
            access_token="tok_pq_gate_1",
            _pq_recovery_backoff_base_seconds=0.01,
        )
        actor1.awaiting_post_tool_progress = True
        actor1.progress_at_tool_submit = (0, 0)
        actor1.state_updates_at_tool_submit = 0
        rollover_calls_1 = 0

        async def _fake_rollover_1(*, timeout_s: float | None = None) -> bool:
            nonlocal rollover_calls_1
            _ = timeout_s
            rollover_calls_1 += 1
            actor1.iterator = _FrameIter(
                [
                    _selftest_mk_pq_frame(
                        "c_pq_gate_1",
                        "r_pq_gate_1",
                        "rc_pq_gate_1",
                        answer="ok1",
                        completed=True,
                        eod=True,
                    )
                ]
            )
            return True

        cast(Any, actor1)._rollover_pq_stream = _fake_rollover_1
        await _drive_and_decode(actor1, dec1)
        assert dec1.is_completed is True
        assert sess1.list_turns_calls == 0
        assert rollover_calls_1 == 1

        # Case 1b: unmatched PQ tools (`step_announced_count > step_ert_received_count`)
        # AND post-wakeup pending window (`step_ert_wakeup_done=True`, `step_ert_received_any=False`)
        # must both skip `ListConversationTurns` and proceed straight to `resumeTurn`.
        for mode_label in ("announced_deficit", "wakeup_pending"):
            run1b = _RobinRunState(
                run_id=f"run_pq_gate_{mode_label}",
                session_key=f"boot_pq_gate_{mode_label}",
                client_session_id=f"boot_pq_gate_{mode_label}",
                principal_id="p",
                execution_state="RUNNING",
                attachment_state="STREAMING",
                conversation_id=f"c_pq_gate_{mode_label}",
                request_id=f"r_pq_gate_{mode_label}",
            )
            dec1b = _RobinStreamDecoder(
                f"chatcmpl-pqgate-{mode_label}",
                0,
                "gemini:gemini-4-argon",
                run=run1b,
            )
            dec1b.conversation_id = f"c_pq_gate_{mode_label}"
            dec1b.request_id = f"r_pq_gate_{mode_label}"
            dec1b.ert_session_complete = True
            if mode_label == "announced_deficit":
                dec1b.step_announced_count = 3
                dec1b.step_ert_received_count = 0
            else:
                dec1b.step_announced_count = 0
                dec1b.step_ert_received_count = 0
                dec1b.step_ert_wakeup_done = True
                dec1b.step_ert_received_any = False
            sess1b = _ListTurnsSpySession(hang_list_turns=True)
            actor1b = _RobinRunActor(
                session_id=f"s_pq_gate_{mode_label}",
                session_key=f"boot_pq_gate_{mode_label}",
                boot_key=f"boot_pq_gate_{mode_label}",
                full_key="",
                http_session=cast(Any, sess1b),
                response=_StubH2Resp(),
                iterator=_EofIter(),
                decoder=dec1b,
                run=run1b,
                conversation_id=f"c_pq_gate_{mode_label}",
                request_id=f"r_pq_gate_{mode_label}",
                access_token=f"tok_pq_gate_{mode_label}",
                _pq_recovery_backoff_base_seconds=0.01,
            )
            rollover_calls_1b = 0

            async def _fake_rollover_1b(
                _actor: _RobinRunActor = actor1b,
                _label: str = mode_label,
                *,
                timeout_s: float | None = None,
            ) -> bool:
                nonlocal rollover_calls_1b
                _ = timeout_s
                rollover_calls_1b += 1
                _actor.iterator = _FrameIter(
                    [
                        _selftest_mk_pq_frame(
                            f"c_pq_gate_{_label}",
                            f"r_pq_gate_{_label}",
                            f"rc_pq_gate_{_label}",
                            answer="ok1b",
                            completed=True,
                            eod=True,
                        )
                    ]
                )
                return True

            cast(Any, actor1b)._rollover_pq_stream = _fake_rollover_1b
            await _drive_and_decode(actor1b, dec1b)
            assert dec1b.is_completed is True, mode_label
            assert sess1b.list_turns_calls == 0, mode_label
            assert rollover_calls_1b == 1, mode_label

        # Case 2: eligible for pre-rollover reconcile, but ListConversationTurns hangs ->
        # times out quickly, releases response, and still executes resumeTurn rollover.
        run2 = _RobinRunState(
            run_id="run_pq_gate_2",
            session_key="boot_pq_gate_2",
            client_session_id="boot_pq_gate_2",
            principal_id="p",
            execution_state="RUNNING",
            attachment_state="STREAMING",
            conversation_id="c_pq_gate_2",
            request_id="r_pq_gate_2",
        )
        dec2 = _RobinStreamDecoder(
            "chatcmpl-pqgate2", 0, "gemini:gemini-4-argon", run=run2
        )
        dec2.conversation_id = "c_pq_gate_2"
        dec2.request_id = "r_pq_gate_2"
        dec2.ert_session_complete = True
        sess2 = _ListTurnsSpySession(hang_list_turns=True)
        actor2 = _RobinRunActor(
            session_id="s_pq_gate_2",
            session_key="boot_pq_gate_2",
            boot_key="boot_pq_gate_2",
            full_key="",
            http_session=cast(Any, sess2),
            response=_StubH2Resp(),
            iterator=_EofIter(),
            decoder=dec2,
            run=run2,
            conversation_id="c_pq_gate_2",
            request_id="r_pq_gate_2",
            access_token="tok_pq_gate_2",
            _pq_recovery_backoff_base_seconds=0.01,
        )
        cast(Any, actor2)._pre_rollover_reconcile_timeout_seconds = 0.05
        rollover_calls_2 = 0

        async def _fake_rollover_2(*, timeout_s: float | None = None) -> bool:
            nonlocal rollover_calls_2
            _ = timeout_s
            rollover_calls_2 += 1
            actor2.iterator = _FrameIter(
                [
                    _selftest_mk_pq_frame(
                        "c_pq_gate_2",
                        "r_pq_gate_2",
                        "rc_pq_gate_2",
                        answer="ok2",
                        completed=True,
                        eod=True,
                    )
                ]
            )
            return True

        cast(Any, actor2)._rollover_pq_stream = _fake_rollover_2
        await _drive_and_decode(actor2, dec2)
        assert dec2.is_completed is True
        assert sess2.list_turns_calls == 1
        assert sess2.released_responses == [True]
        assert rollover_calls_2 == 1

    # Regression: cancelling `_RobinHTTP2Mux.open_stream` at ANY post-registration stage
    # (initial header flush, `send_data`, or `headers_ready`) must schedule
    # `release_stream(..., reset=True)` so no orphaned HTTP/2 stream leaks.
    async def _verify_h2_mux_open_stream_releases_on_cancel() -> None:
        class _StubH2Conn:
            def __init__(self, *, window_size: int = 65535) -> None:
                self.reset_ids: list[int] = []
                self.max_outbound_frame_size = 16384
                self._window_size = window_size
                self._next_sid = 7

            def get_next_available_stream_id(self) -> int:
                sid = self._next_sid
                self._next_sid += 2
                return sid

            def send_headers(
                self, stream_id: int, headers: Any, end_stream: bool = False
            ) -> None:
                pass

            def local_flow_control_window(self, stream_id: int) -> int:
                return self._window_size

            def send_data(
                self, stream_id: int, chunk: bytes, end_stream: bool = False
            ) -> None:
                pass

            def reset_stream(self, stream_id: int) -> None:
                self.reset_ids.append(stream_id)

            def data_to_send(self) -> bytes:
                return b"frame"

        class _StubWriter:
            def __init__(self, *, block_first_drain: bool = False) -> None:
                self.block_first_drain = block_first_drain
                self.drain_calls = 0

            def write(self, data: bytes) -> None:
                pass

            async def drain(self) -> None:
                self.drain_calls += 1
                if self.block_first_drain and self.drain_calls == 1:
                    await asyncio.Event().wait()

            def close(self) -> None:
                pass

        class _BlockingReader:
            async def read(self, n: int) -> bytes:
                await asyncio.Event().wait()
                return b""

        for stage, payload_bytes, window_sz, block_drain in (
            ("headers_ready", b"", 65535, False),
            ("initial_flush", b"", 65535, True),
            ("send_data", b"abc", 0, False),
        ):
            stub_conn = _StubH2Conn(window_size=window_sz)
            mux = _RobinHTTP2Mux(
                "example.invalid",
                cast(Any, _BlockingReader()),
                cast(Any, _StubWriter(block_first_drain=block_drain)),
                cast(Any, stub_conn),
            )
            try:
                timed_out = False
                try:
                    await asyncio.wait_for(
                        mux.open_stream(
                            "/test/ListConversationTurns",
                            {},
                            payload_bytes,
                            end_stream=True,
                        ),
                        timeout=0.02,
                    )
                except asyncio.TimeoutError:
                    timed_out = True
                assert timed_out is True, stage
                await asyncio.sleep(0.05)
                assert 7 not in mux.streams, stage
                assert 7 in stub_conn.reset_ids, stage
            finally:
                mux.close_nowait()

    async def _verify_ert_partial_frame_grace_rollover_clear_and_desync() -> None:
        class _DummyMux:
            conn = None

            def __init__(self) -> None:
                self.released_streams: list[int] = []

            async def release_stream(
                self, stream_id: int, *, reset: bool = False
            ) -> None:
                self.released_streams.append(stream_id)

        def _make_big_write_ert_frame(call_id: str, body_len: int = 20000) -> bytes:
            arg_path = _pb_bytes_field(1, b"TargetFile") + _pb_bytes_field(
                2,
                _pb_bytes_field(
                    3, f"{_SELFTEST_WORKSPACE}/sample_doc.md".encode("utf-8")
                ),
            )
            arg_content = _pb_bytes_field(1, b"Content") + _pb_bytes_field(
                2, _pb_bytes_field(3, ("A" * body_len).encode("utf-8"))
            )
            fc_pb = (
                _pb_bytes_field(1, b"client:write_to_file")
                + _pb_bytes_field(2, call_id.encode("utf-8"))
                + _pb_bytes_field(
                    3, _pb_bytes_field(1, arg_path) + _pb_bytes_field(1, arg_content)
                )
            )
            return _robin_pack_grpc_frames(
                [_pb_bytes_field(2, _pb_bytes_field(1, fc_pb))]
            )

        def _make_small_view_ert_frame(call_id: str) -> bytes:
            arg_path = _pb_bytes_field(1, b"AbsolutePath") + _pb_bytes_field(
                2,
                _pb_bytes_field(3, f"{_SELFTEST_WORKSPACE}/test.txt".encode("utf-8")),
            )
            fc_pb = (
                _pb_bytes_field(1, b"client:view_file")
                + _pb_bytes_field(2, call_id.encode("utf-8"))
                + _pb_bytes_field(3, _pb_bytes_field(1, arg_path))
            )
            return _robin_pack_grpc_frames(
                [_pb_bytes_field(2, _pb_bytes_field(1, fc_pb))]
            )

        ert_tools = [
            *tools,
            {
                "type": "function",
                "function": {
                    "name": "write",
                    "parameters": {
                        "type": "object",
                        "properties": {
                            "file_path": {"type": "string"},
                            "content": {"type": "string"},
                        },
                    },
                },
            },
        ]

        # Case A: >16 KB multi-chunk ERT frame refreshes last_ert_inbound_monotonic so
        # ert_wakeup_reconnect does NOT sever the stream mid-frame.
        mux_a = _DummyMux()
        st_a = _RobinHTTP2StreamState(
            stream_id=101,
            status=200,
            headers={":status": "200"},
            queue=asyncio.Queue(),
            headers_ready=asyncio.get_running_loop().create_future(),
            ended_event=asyncio.Event(),
        )
        ert_resp_a = _RobinMuxResponse(cast(Any, mux_a), st_a)
        ert_resp_a.keep_open = True
        run_a = _RobinRunState(
            run_id="run_ert_chunk_a",
            session_key="ert_chunk_a",
            client_session_id="ert_chunk_a",
            principal_id="p",
            execution_state="RUNNING",
            attachment_state="STREAMING",
            conversation_id="c_ert_chunk_a",
            request_id="r_ert_chunk_a",
        )
        run_a.tool_ledger = _RobinToolLedger(
            "run_ert_chunk_a", ert_tools, connected_folders=[_SELFTEST_WORKSPACE]
        )
        dec_a = _RobinStreamDecoder(
            "chatcmpl-ert-a", 0, "gemini:gemini-4-argon", run=run_a
        )
        dec_a.step_announced_count = 1
        dec_a.step_unmatched_pq_tool_monotonic = time.monotonic() - 1.9
        actor_a = _RobinRunActor(
            session_id="ert_chunk_a",
            session_key="ert_chunk_a",
            boot_key="ert_chunk_a",
            full_key="",
            http_session=cast(Any, object()),
            response=ert_resp_a,
            iterator=None,
            decoder=dec_a,
            run=run_a,
            conversation_id="c_ert_chunk_a",
            access_token="tok",
            ert_response=ert_resp_a,
            ert_iterator=ert_resp_a.content.iter_any(),
            has_robin_tools=True,
        )
        actor_a.ert_opened_monotonic = time.monotonic() - 10.0
        reopen_a = 0
        orig_open_ert = _ve_get_global("_robin_open_execute_remote_tools_stream")

        async def _fail_if_reopen_a(*_args: Any, **_kwargs: Any) -> tuple[Any, Any]:
            nonlocal reopen_a
            reopen_a += 1
            return None, None

        _ve_patch_global("_robin_open_execute_remote_tools_stream", _fail_if_reopen_a)
        big_frame_a = _make_big_write_ert_frame("call_big_write_a")
        assert len(big_frame_a) > 16384
        try:
            task_a = asyncio.create_task(actor_a._ert_driver_loop(actor_a.ert_iterator))
            st_a.queue.put_nowait(big_frame_a[:16384])
            await asyncio.sleep(0.25)
            # First chunk buffered & refreshed activity: must still be open, no reconnect.
            assert reopen_a == 0
            assert len(dec_a._ert_buf) == 16384
            assert dec_a.has_active_ert_partial_frame() is True
            st_a.queue.put_nowait(big_frame_a[16384:])
            k_a, v_a = await asyncio.wait_for(actor_a.mux_queue.get(), timeout=2.0)
            assert k_a == "ert_chunks" and v_a
            assert reopen_a == 0
            assert len(dec_a._ert_buf) == 0
            assert len(dec_a.pending_tool_calls) == 1
            assert dec_a.pending_tool_calls[0]["orig_id"] == "call_big_write_a"
            run_a.execution_state = "TERMINAL"
            task_a.cancel()
            try:
                await task_a
            except asyncio.CancelledError:
                pass
        finally:
            _ve_patch_global("_robin_open_execute_remote_tools_stream", orig_open_ert)

        # Case B: Stalled partial 16 KB frame times out past bounded grace -> reconnect
        # MUST clear `_ert_buf` so the fresh stream's connect ACK + resent >16 KB frame
        # unpack cleanly without permanent desync.
        mux_b = _DummyMux()
        st_b1 = _RobinHTTP2StreamState(
            stream_id=103,
            status=200,
            headers={":status": "200"},
            queue=asyncio.Queue(),
            headers_ready=asyncio.get_running_loop().create_future(),
            ended_event=asyncio.Event(),
        )
        st_b2 = _RobinHTTP2StreamState(
            stream_id=105,
            status=200,
            headers={":status": "200"},
            queue=asyncio.Queue(),
            headers_ready=asyncio.get_running_loop().create_future(),
            ended_event=asyncio.Event(),
        )
        ert_resp_b1 = _RobinMuxResponse(cast(Any, mux_b), st_b1)
        ert_resp_b1.keep_open = True
        ert_resp_b2 = _RobinMuxResponse(cast(Any, mux_b), st_b2)
        ert_resp_b2.keep_open = True
        connect_ack_frame = _robin_pack_grpc_frames([_pb_bytes_field(1, b"ack_ok")])
        big_frame_b = _make_big_write_ert_frame("call_big_write_b")
        st_b2.queue.put_nowait(connect_ack_frame)
        st_b2.queue.put_nowait(big_frame_b[:16384])
        st_b2.queue.put_nowait(big_frame_b[16384:])

        run_b = _RobinRunState(
            run_id="run_ert_chunk_b",
            session_key="ert_chunk_b",
            client_session_id="ert_chunk_b",
            principal_id="p",
            execution_state="RUNNING",
            attachment_state="STREAMING",
            conversation_id="c_ert_chunk_b",
            request_id="r_ert_chunk_b",
        )
        run_b.tool_ledger = _RobinToolLedger(
            "run_ert_chunk_b", ert_tools, connected_folders=[_SELFTEST_WORKSPACE]
        )
        dec_b = _RobinStreamDecoder(
            "chatcmpl-ert-b", 0, "gemini:gemini-4-argon", run=run_b
        )
        dec_b.step_announced_count = 1
        dec_b.step_unmatched_pq_tool_monotonic = time.monotonic() - 1.0
        actor_b = _RobinRunActor(
            session_id="ert_chunk_b",
            session_key="ert_chunk_b",
            boot_key="ert_chunk_b",
            full_key="",
            http_session=cast(Any, object()),
            response=ert_resp_b1,
            iterator=None,
            decoder=dec_b,
            run=run_b,
            conversation_id="c_ert_chunk_b",
            access_token="tok",
            ert_response=ert_resp_b1,
            ert_iterator=ert_resp_b1.content.iter_any(),
            has_robin_tools=True,
        )
        actor_b.ert_opened_monotonic = time.monotonic() - 10.0
        reopen_b = 0

        async def _reopen_b(*_args: Any, **_kwargs: Any) -> tuple[Any, Any]:
            nonlocal reopen_b
            reopen_b += 1
            return ert_resp_b2, ert_resp_b2.content.iter_any()

        _ve_patch_global("_robin_open_execute_remote_tools_stream", _reopen_b)
        try:
            task_b = asyncio.create_task(actor_b._ert_driver_loop(actor_b.ert_iterator))
            st_b1.queue.put_nowait(big_frame_b[:16384])
            await asyncio.sleep(0.05)
            assert len(dec_b._ert_buf) == 16384
            # Simulate tail stalling past bounded grace (2.0s idle)
            dec_b.step_unmatched_pq_tool_monotonic = time.monotonic() - 3.0
            dec_b.last_ert_inbound_monotonic = time.monotonic() - 2.5
            dec_b._ert_partial_since_monotonic = time.monotonic() - 2.5
            k_b, v_b = await asyncio.wait_for(actor_b.mux_queue.get(), timeout=2.5)
            assert k_b == "ert_chunks" and v_b
            assert reopen_b == 1
            assert len(dec_b._ert_buf) == 0
            assert len(dec_b.pending_tool_calls) == 1
            assert dec_b.pending_tool_calls[0]["orig_id"] == "call_big_write_b"
            run_b.execution_state = "TERMINAL"
            task_b.cancel()
            try:
                await task_b
            except asyncio.CancelledError:
                pass
        finally:
            _ve_patch_global("_robin_open_execute_remote_tools_stream", orig_open_ert)

        # Case C: Bounded partial-frame grace upper cap (10s max even if trickling)
        now_c = time.monotonic()
        dec_b._ert_buf.extend(b"\x00\x00\x00\x10\x00abc")
        dec_b.last_ert_inbound_monotonic = now_c - 0.1
        dec_b._ert_partial_since_monotonic = now_c - 1.0
        assert dec_b.has_active_ert_partial_frame(now_c) is True
        dec_b._ert_partial_since_monotonic = now_c - 10.5
        assert dec_b.has_active_ert_partial_frame(now_c) is False
        dec_b.on_ert_stream_rollover()
        assert len(dec_b._ert_buf) == 0

        # Case D: Impossible gRPC frame header (invalid flag / bogus length) triggers
        # buffer discard + ERT reconnect and cleanly delivers subsequent tool call.
        mux_d = _DummyMux()
        st_d1 = _RobinHTTP2StreamState(
            stream_id=107,
            status=200,
            headers={":status": "200"},
            queue=asyncio.Queue(),
            headers_ready=asyncio.get_running_loop().create_future(),
            ended_event=asyncio.Event(),
        )
        st_d2 = _RobinHTTP2StreamState(
            stream_id=109,
            status=200,
            headers={":status": "200"},
            queue=asyncio.Queue(),
            headers_ready=asyncio.get_running_loop().create_future(),
            ended_event=asyncio.Event(),
        )
        ert_resp_d1 = _RobinMuxResponse(cast(Any, mux_d), st_d1)
        ert_resp_d1.keep_open = True
        ert_resp_d2 = _RobinMuxResponse(cast(Any, mux_d), st_d2)
        ert_resp_d2.keep_open = True
        # Invalid flag=0x20 and huge bogus length (0x2d206061 ~ 757 MB)
        st_d1.queue.put_nowait(b"\x20\x2d\x20\x60\x61" + b"corrupt_payload")
        st_d2.queue.put_nowait(_make_small_view_ert_frame("call_after_desync_d"))

        run_d = _RobinRunState(
            run_id="run_ert_desync_d",
            session_key="ert_desync_d",
            client_session_id="ert_desync_d",
            principal_id="p",
            execution_state="RUNNING",
            attachment_state="STREAMING",
            conversation_id="c_ert_desync_d",
            request_id="r_ert_desync_d",
        )
        run_d.tool_ledger = _RobinToolLedger(
            "run_ert_desync_d", tools, connected_folders=[_SELFTEST_WORKSPACE]
        )
        dec_d = _RobinStreamDecoder(
            "chatcmpl-ert-d", 0, "gemini:gemini-4-argon", run=run_d
        )
        actor_d = _RobinRunActor(
            session_id="ert_desync_d",
            session_key="ert_desync_d",
            boot_key="ert_desync_d",
            full_key="",
            http_session=cast(Any, object()),
            response=ert_resp_d1,
            iterator=None,
            decoder=dec_d,
            run=run_d,
            conversation_id="c_ert_desync_d",
            access_token="tok",
            ert_response=ert_resp_d1,
            ert_iterator=ert_resp_d1.content.iter_any(),
            has_robin_tools=True,
        )
        reopen_d = 0

        async def _reopen_d(*_args: Any, **_kwargs: Any) -> tuple[Any, Any]:
            nonlocal reopen_d
            reopen_d += 1
            return ert_resp_d2, ert_resp_d2.content.iter_any()

        _ve_patch_global("_robin_open_execute_remote_tools_stream", _reopen_d)
        try:
            task_d = asyncio.create_task(actor_d._ert_driver_loop(actor_d.ert_iterator))
            k_d, v_d = await asyncio.wait_for(actor_d.mux_queue.get(), timeout=2.5)
            assert k_d == "ert_chunks" and v_d
            assert reopen_d == 1
            assert len(dec_d._ert_buf) == 0
            assert len(dec_d.pending_tool_calls) == 1
            assert dec_d.pending_tool_calls[0]["orig_id"] == "call_after_desync_d"
            run_d.execution_state = "TERMINAL"
            task_d.cancel()
            try:
                await task_d
            except asyncio.CancelledError:
                pass
        finally:
            _ve_patch_global("_robin_open_execute_remote_tools_stream", orig_open_ert)

    orig_save_wk = _m_ve_gemini_common_store.get_dsh_store().save_run
    cast(Any, _m_ve_gemini_common_store._GEMINI_DSH_STORE).save_run = lambda r: None
    try:
        asyncio.run(_verify_ert_wakeup_reconnect_on_pq_tool_deficit())
        asyncio.run(_verify_ert_wakeup_rearms_after_unanswered_wakeup())
        asyncio.run(_verify_ert_wakeup_clears_premature_session_complete())
        asyncio.run(_verify_pq_unplanned_eof_reconcile_gating_and_timeout())
        asyncio.run(_verify_h2_mux_open_stream_releases_on_cancel())
        asyncio.run(_verify_ert_partial_frame_grace_rollover_clear_and_desync())
    finally:
        cast(Any, _m_ve_gemini_common_store._GEMINI_DSH_STORE).save_run = orig_save_wk

    # Production ffmpeg dynamic-resolution & transient symlink-swap retry regression:
    # 1) Module-level `FFMPEG_BIN` must NOT be pinned to a versioned Homebrew `/Cellar/` path.
    # 2) Drive real production `XiaoAIContinuousMP3Encoder.start()` after swapping a symlink
    #    from `v1/ffmpeg` to `v2/ffmpeg` and deleting `v1/ffmpeg` -> verifies the spawned
    #    subprocess actually executes `v2/ffmpeg` and delivers its output to `playback`.
    # 3) Drive transient `FileNotFoundError` during Homebrew symlink replacement and verify
    #    `_create_ffmpeg_subprocess_async` retries after re-resolving to `v2/ffmpeg`.
    assert "/Cellar/" not in FFMPEG_BIN
    with tempfile.TemporaryDirectory() as _ff_tmp:
        _ff_v1 = os.path.join(_ff_tmp, "v1", "ffmpeg")
        _ff_v2 = os.path.join(_ff_tmp, "v2", "ffmpeg")
        _ff_link = os.path.join(_ff_tmp, "bin", "ffmpeg")
        os.makedirs(os.path.dirname(_ff_v1), exist_ok=True)
        os.makedirs(os.path.dirname(_ff_v2), exist_ok=True)
        os.makedirs(os.path.dirname(_ff_link), exist_ok=True)
        with open(_ff_v1, "w", encoding="utf-8") as _fh:
            _fh.write("#!/bin/sh\nprintf 'FFMPEG_V1'\n")
        with open(_ff_v2, "w", encoding="utf-8") as _fh:
            _fh.write("#!/bin/sh\nprintf 'FFMPEG_V2'\n")
        os.chmod(_ff_v1, 0o755)
        os.chmod(_ff_v2, 0o755)
        os.symlink(_ff_v1, _ff_link)

        async def _verify_ffmpeg_production_upgrade_and_retry() -> None:
            class _FakeXiaoAIPlayback:
                def __init__(self) -> None:
                    self.chunks: list[bytes] = []

                async def put_audio(self, chunk: bytes) -> bool:
                    self.chunks.append(chunk)
                    return True

            _orig_ff = _ve_get_global("FFMPEG_BIN")
            try:
                _ve_patch_global("FFMPEG_BIN", _ff_link)
                # Upgrade symlink from v1 -> v2 and remove v1 while process is running
                os.unlink(_ff_link)
                os.symlink(_ff_v2, _ff_link)
                os.unlink(_ff_v1)

                pb = _FakeXiaoAIPlayback()
                enc = XiaoAIContinuousMP3Encoder(
                    cast(Any, pb),
                    cast(Any, type("_FakeCfg", (), {"mp3_bitrate": "64k"})()),
                )
                await enc.start()
                assert enc.encoder is not None and enc.stdout_task is not None
                if enc.encoder.stdin is not None:
                    enc.encoder.stdin.close()
                await asyncio.wait_for(enc.stdout_task, timeout=5.0)
                await asyncio.wait_for(enc.encoder.wait(), timeout=5.0)
                assert b"".join(pb.chunks) == b"FFMPEG_V2"

                # Transient unlink window during symlink swap: unlink before call,
                # disable host fallback candidates so `_resolve_ffmpeg_bin()` hits
                # real `FileNotFoundError`, recreate symlink after 20ms while
                # `_create_ffmpeg_subprocess_async` retries, and verify `v2` runs.
                os.unlink(_ff_link)
                _orig_which = shutil.which
                _orig_cands = _ve_get_global("_FFMPEG_FALLBACK_CANDIDATES")

                async def _recreate_link() -> None:
                    await asyncio.sleep(0.02)
                    os.symlink(_ff_v2, _ff_link)

                recreate_task = asyncio.create_task(_recreate_link())
                try:
                    shutil.which = cast(Any, lambda _cmd: None)
                    _ve_patch_global("_FFMPEG_FALLBACK_CANDIDATES", ())
                    proc = await _create_ffmpeg_subprocess_async(
                        "-version",
                        retries=3,
                        retry_delay=0.03,
                        stdout=asyncio.subprocess.PIPE,
                        stderr=asyncio.subprocess.PIPE,
                    )
                    out_b, _ = await asyncio.wait_for(proc.communicate(), timeout=5.0)
                    assert out_b == b"FFMPEG_V2"
                finally:
                    shutil.which = _orig_which
                    _ve_patch_global("_FFMPEG_FALLBACK_CANDIDATES", _orig_cands)
                    await recreate_task
            finally:
                _ve_patch_global("FFMPEG_BIN", _orig_ff)

        asyncio.run(_verify_ffmpeg_production_upgrade_and_retry())

    # 3) Layer 3: DSH background job notices (including summaries with nested `)`) never
    # pollute first-turn boot_key, while a human question mentioning a known jobId is preserved.
    u_id, _ = _dsh_extract_first_turn_identity(
        [
            {
                "role": "user",
                "content": "background job bash-180 (bash: sleep 60) finished [status: completed, exit code: 0]. Read its output with job_output.",
            },
            {
                "role": "user",
                "content": "background job bash-180 (bash: echo $(date) && find . \\( -name '*.py' \\)) finished [status: completed, exit code: 0]. Read its output with job_output.",
            },
            {
                "role": "user",
                "content": "background job bash-180\n[notice truncated]\nDone; job_output.",
            },
            {
                "role": "user",
                "content": "为什么 background job bash-180 会多一条用户消息?",
            },
        ]
    )
    assert u_id == "为什么 background job bash-180 会多一条用户消息?"
    rebuilt_query = _robin_extract_aligned_user_query(
        [
            {"role": "user", "content": "第一轮提问"},
            {
                "role": "assistant",
                "content": "",
                "tool_calls": [
                    {
                        "id": "call_bg_1",
                        "type": "function",
                        "function": {
                            "name": "bash",
                            "arguments": '{"command":"sleep 15"}',
                        },
                    }
                ],
            },
            {"role": "tool", "tool_call_id": "call_bg_1", "content": "running"},
            {
                "role": "user",
                "content": "background job bash-415 (bash: sleep 15) finished [status: completed, exit code: 0]. Read its output with job_output.",
            },
            {"role": "assistant", "content": "第一轮回答"},
            {"role": "user", "content": "第二轮提问"},
        ],
        has_remote_parent=False,
    )
    assert "background job bash-415" not in rebuilt_query
    assert rebuilt_query == "User: 第一轮提问\n\nAssistant: 第一轮回答\n\n第二轮提问"

    # 3) On-demand stale-version `edit` auto-heal: intercepts `file changed since it was read`,
    # synthesizes `[read(offset=1, limit=1), edit(...)]` in one batch, then absorbs `read` and
    # delivers the retried `edit` result on the original `wire_call_id`.
    stale_inv, stale_err = run.tool_ledger.register_ert_call(
        {
            "id": "call_edit_stale_1",
            "id_present": True,
            "name": "replace_file_content",
            "args": {
                "TargetFile": f"{_SELFTEST_WORKSPACE}/sample.py",
                "TargetContent": "x = 1",
                "ReplacementContent": "x = 2",
                "StartLine": 1,
                "EndLine": 1,
            },
        }
    )
    assert stale_err is None and stale_inv is not None
    orig_edit_pub_id = stale_inv.public_tool_call_id
    edit_pending_entry = {
        "index": 0,
        "id": orig_edit_pub_id,
        "wire_call_id": stale_inv.wire_call_id,
        "wire_call_id_present": stale_inv.wire_call_id_present,
        "orig_id": stale_inv.wire_call_id,
        "name": stale_inv.dsh_tool_name,
        "_orig_call_name": stale_inv.orig_call_name,
        "_orig_args": stale_inv.orig_args,
        "args": stale_inv.adapted_args,
    }
    decoder.pending_tool_calls = [edit_pending_entry]
    actor.pending_tool_calls = [edit_pending_entry]
    ert.sent.clear()
    while not actor.mux_queue.empty():
        actor.mux_queue.get_nowait()
    cast(Any, _m_ve_gemini_common_store._GEMINI_DSH_STORE).save_run = lambda r: None
    try:
        heal_status = asyncio.run(
            actor.submit_tool_results(
                [
                    {
                        "role": "tool",
                        "tool_call_id": orig_edit_pub_id,
                        "name": "edit",
                        "content": (
                            f"Error: {_SELFTEST_WORKSPACE}/sample.py: "
                            "file changed since it was read — re-read the file, then retry"
                        ),
                    }
                ]
            )
        )
        assert heal_status == "ok"
        assert len(ert.sent) == 0
        assert stale_inv.stale_retry_count == 1
        assert len(decoder.pending_tool_calls) == 2
        synth_read_tc, synth_edit_tc = decoder.pending_tool_calls
        assert synth_read_tc["name"] == "read"
        assert synth_read_tc["args"] == {
            "file_path": f"{_SELFTEST_WORKSPACE}/sample.py",
            "offset": 1,
            "limit": 1,
        }
        assert synth_read_tc.get("_synth_absorb_only") is True
        assert synth_edit_tc["name"] == "edit"
        assert synth_edit_tc["id"] == stale_inv.public_tool_call_id
        q_kind, q_chunks = actor.mux_queue.get_nowait()
        assert q_kind == "ert_chunks" and len(q_chunks) == 1
        q_tcs = q_chunks[0]["choices"][0]["delta"]["tool_calls"]
        assert [c["function"]["name"] for c in q_tcs] == ["read", "edit"]

        heal_done_status = asyncio.run(
            actor.submit_tool_results(
                [
                    {
                        "role": "tool",
                        "tool_call_id": synth_read_tc["id"],
                        "name": "read",
                        "content": "1: x = 1",
                    },
                    {
                        "role": "tool",
                        "tool_call_id": synth_edit_tc["id"],
                        "name": "edit",
                        "content": json.dumps(
                            {
                                "path": f"{_SELFTEST_WORKSPACE}/sample.py",
                                "success": "true",
                                "total_replacements": "1",
                            }
                        ),
                    },
                ]
            )
        )
        assert heal_done_status == "ok"
        assert decoder.pending_tool_calls == []
        assert len(ert.sent) == 1
        healed_name, healed_id, healed_struct = _decode_ert_result(ert.sent[0])
        assert healed_name == "replace_file_content"
        assert healed_id == "call_edit_stale_1"
        assert healed_struct.get("success") == "true"
    finally:
        cast(Any, _m_ve_gemini_common_store._GEMINI_DSH_STORE).save_run = orig_save_run2


@selftest(domain="gemini.robin", inline=True)
def test_robin_state_seq_rollover_and_compaction_provisional_binding():
    """Verify §12.2 item 6 (`state_seq` idempotent replay) and item 7 (compaction + provisional binding + list_mcp byte budget)."""
    # 1. §12.2 item 6: StateTape 0-based _stream_seq idempotent replay & mid-replay cutoff
    tape = _RobinStateTape()
    projector = _RobinThoughtProjector(tape)

    def _make_thought_raw(text: str) -> bytes:
        return _pb_bytes_field(13, _pb_bytes_field(4, text.encode("utf-8")))

    def _make_tool_raw(action: str) -> bytes:
        return _pb_bytes_field(
            13, _pb_bytes_field(1, _pb_bytes_field(1, action.encode("utf-8")))
        )

    s0 = _make_thought_raw("Step 0 reasoning")
    s1 = _make_tool_raw("Running check")
    s2 = _make_thought_raw("Step 2 reasoning")
    assert tape.append_live(s0, response_id="rc_1") is not None
    assert tape.append_live(s1, response_id="rc_1") is not None
    assert tape.append_live(s2, response_id="rc_1") is not None
    d1 = projector.consume_delta()
    assert (
        "Step 0 reasoning" in d1 and "Running check" in d1 and "Step 2 reasoning" in d1
    )
    assert len(tape.entries) == 3

    # Stream rollover #1: replay cut off mid-way after 2 entries (s0, s1), then stream drops again!
    tape.on_stream_rollover()
    projector.on_stream_rollover()
    assert tape.append_live(s0, response_id="rc_1") is tape.entries[0]
    assert tape.append_live(s1, response_id="rc_1") is tape.entries[1]
    assert projector.consume_delta() == ""
    assert len(tape.entries) == 3

    # Stream rollover #2: full replay of s0, s1, s2 followed by a legitimate duplicate tool status s3 == s1
    tape.on_stream_rollover()
    projector.on_stream_rollover()
    assert tape.append_live(s0, response_id="rc_1") is tape.entries[0]
    assert tape.append_live(s1, response_id="rc_1") is tape.entries[1]
    assert tape.append_live(s2, response_id="rc_1") is tape.entries[2]
    assert projector.consume_delta() == ""
    # Now seq == 3 == len(tape.entries): identical tool status s1 at a new seq must NOT be swallowed!
    s3_dup_tool = _make_tool_raw("Running check")
    assert tape.append_live(s3_dup_tool, response_id="rc_1") is tape.entries[3]
    assert len(tape.entries) == 4
    d2 = projector.consume_delta()
    assert "Running check" in d2

    # Batch terminal history H reconciliation by array index (0..4)
    s4_final = _make_thought_raw("Final synthesis")
    new_from_h = tape.reconcile_terminal_history(
        [s0, s1, s2, s3_dup_tool, s4_final], response_id="rc_1"
    )
    assert new_from_h is True
    assert len(tape.entries) == 5
    assert "Final synthesis" in projector.consume_delta()
    assert tape.projection_conflict is False
    # Out-of-order / gap state_seq > len(entries) must set projection_conflict, not advance _stream_seq, and not append
    assert tape.append_live(s0, response_id="rc_1", state_seq=99) is None
    assert tape.projection_conflict is True
    assert len(tape.entries) == 5
    s5_post_gap = _make_thought_raw("Post-gap normal step")
    e5 = tape.append_live(s5_post_gap, response_id="rc_1")
    assert e5 is not None and e5.state_seq == 5
    assert len(tape.entries) == 6
    assert "Post-gap normal step" in projector.consume_delta()

    # 2. §12.2 item 7: Compaction normalization (no summary in prompt_context, no duplicate Assistant:, ~8.1k f1)
    summary_body = "A" * 7800
    checkpoint_msg = (
        "This is an automatically generated checkpoint condensing an earlier span of the conversation "
        "to free up context.\n\n"
        f"<compacted-summary>{summary_body}</compacted-summary>"
    )
    real_user_req = "继续完成剩余的单元测试并验证"
    compacted_messages = [
        {"role": "system", "content": "You are an AI coding agent."},
        {"role": "user", "content": checkpoint_msg},
        {"role": "assistant", "content": summary_body},
        {
            "role": "user",
            "content": (
                f"{real_user_req}\n\n"
                "<system-reminder>\nInstructions from: AGENTS.md\nRule 1\n</system-reminder>\n\n"
                f'Current runtime context.\n\nCurrent VEH file policy: workspace-write. Any available operation enforced by the DSH file sandbox may modify files under the session workspace: "{_SELFTEST_WORKSPACE}".'
            ),
        },
    ]
    spec = GeminiModelSpec.from_public_id("gemini:gemini-4-argon-high")
    base_comp = _gemini_base_payload(
        spec,
        {"model": spec.public_id, "stream": True},
        compacted_messages,
        credential_id="comp_principal",
    )
    p_ctx = str(base_comp.get("_ve_robin_prompt_context") or "")
    q_txt = str(base_comp.get("_ve_query_text") or "")
    assert summary_body not in p_ctx, "compacted summary must NOT enter prompt_context"
    assert "<compacted-summary>" not in p_ctx
    assert "Assistant:" not in q_txt, (
        "duplicate Assistant: summary must be stripped from f1"
    )
    assert q_txt.count(summary_body) == 1
    assert real_user_req in q_txt
    assert 7900 <= len(q_txt) <= 8400, f"expected ~8.1k query_text, got {len(q_txt)}"

    # Retained turns after `<compacted-summary>` (DSH's 16% uncompacted tail) must be preserved
    # in full alongside `comp_blk` and the latest user turn when opening a post-compaction session.
    q_with_retained = _robin_extract_aligned_user_query(
        [
            *compacted_messages,
            {
                "role": "assistant",
                "content": "Retained assistant reply from recent tail",
            },
            {"role": "user", "content": "继续执行"},
        ],
        has_remote_parent=False,
    )
    assert q_with_retained.count(summary_body) == 1
    assert f"User: {real_user_req}" in q_with_retained
    assert "Assistant: Retained assistant reply from recent tail" in q_with_retained
    assert q_with_retained.endswith("继续执行")

    # boot_key must match the stripped real user message
    expected_boot = _dsh_boot_key("comp_principal", real_user_req)
    assert base_comp.get("_ve_boot_key") == expected_boot

    # Provisional binding persisted immediately on Turn 1 before tool handoff, then upgraded to committed
    with _ROBIN_SESSION_STATE_LOCK:
        _ROBIN_SESSION_STATE_CACHE.clear()
    prov_state = _robin_store_continuation(
        expected_boot,
        compacted_messages,
        "c_comp_1",
        "r_comp_1",
        "rc_comp_1",
        credential_id="comp_principal",
        connected_folders=[_SELFTEST_WORKSPACE],
        binding_state="provisional",
    )
    assert prov_state is not None and prov_state.binding_state == "provisional"
    # Tool continuation with trailing context-only user message must reuse c_comp_1
    tool_cont_messages = [
        *compacted_messages,
        {
            "role": "assistant",
            "content": "",
            "tool_calls": [
                {
                    "id": "call_1",
                    "type": "function",
                    "function": {"name": "read", "arguments": '{"file_path":"a.py"}'},
                }
            ],
        },
        {"role": "tool", "tool_call_id": "call_1", "content": "print(1)"},
        {
            "role": "user",
            "content": "<system-reminder>\nUpdated reminder\n</system-reminder>",
        },
    ]
    base_cont = _gemini_base_payload(
        spec,
        {"model": spec.public_id, "stream": True},
        tool_cont_messages,
        credential_id="comp_principal",
    )
    assert base_cont.get("_ve_robin_conv_id") == "c_comp_1"
    assert base_cont.get("_ve_robin_parent_req_id") == "r_comp_1"

    # Upgrade to committed at terminal completion and verify single-row invariant in SQLite
    comm_state = _robin_store_continuation(
        expected_boot,
        tool_cont_messages,
        "c_comp_1",
        "r_comp_1",
        "rc_comp_1",
        credential_id="comp_principal",
        connected_folders=[_SELFTEST_WORKSPACE],
        first_assistant_override="Done.",
        binding_state="committed",
    )
    assert comm_state is not None and comm_state.binding_state == "committed"
    assert comm_state.full_key.startswith("full_")
    # Subsequent provisional store on Turn 2 must NEVER overwrite committed parent_request_id
    _robin_store_continuation(
        comm_state.full_key,
        [
            *tool_cont_messages,
            {"role": "assistant", "content": "Done."},
            {"role": "user", "content": "Turn 2"},
        ],
        "c_comp_1",
        "r_comp_2_inflight",
        "rc_comp_2_inflight",
        credential_id="comp_principal",
        connected_folders=[_SELFTEST_WORKSPACE],
        binding_state="provisional",
    )
    row_check = _m_ve_gemini_common_store.get_dsh_store().find_session(
        full_key=comm_state.full_key, boot_key=expected_boot
    )
    assert row_check is not None
    assert row_check["parent_req_id"] == "r_comp_1"
    assert row_check["binding_state"] == "committed"
    conn = _m_ve_gemini_common_store.get_dsh_store()._conn
    assert conn is not None
    cnt = conn.execute(
        "SELECT COUNT(*) FROM sessions WHERE conversation_id = ?",
        ("c_comp_1",),
    ).fetchone()[0]
    assert cnt == 1, f"expected 1 row in sessions for c_comp_1, got {cnt}"

    # 3. §9.4: list_mcp frame byte-budget check (untruncated > 23,507B and <= 28,672B)
    synth_tools = [
        {
            "type": "function",
            "function": {
                "name": f"tool_{i}",
                "description": f"Synthetic tool {i} description for byte budget test.",
                "parameters": {
                    "type": "object",
                    "properties": {"arg": {"type": "string"}},
                    "required": ["arg"],
                },
            },
        }
        for i in range(24)
    ]
    long_pctx = (
        "AGENTS_HEADER\n" + ("中" * 3564) + ("x" * 6542)
    )  # 10,120 chars, 17,248 UTF-8 bytes
    assert len(long_pctx) == 10120
    assert len(long_pctx.encode("utf-8")) == 17248
    ledger_mcp = _RobinToolLedger(
        "run_mcp_bytes",
        synth_tools,
        prompt_context=long_pctx + "\nTAIL_MARKER_PRESERVED",
        connected_folders=[_SELFTEST_WORKSPACE],
    )
    full_frame = ledger_mcp.build_list_mcp_response_frame()
    trunc_8k_frame = ledger_mcp.build_list_mcp_response_frame(max_context_chars=8000)
    assert b"TAIL_MARKER_PRESERVED" in full_frame
    assert b"TAIL_MARKER_PRESERVED" not in trunc_8k_frame
    assert len(full_frame) > len(trunc_8k_frame)
    assert len(full_frame) <= GEMINI_ROBIN_LIST_MCP_MAX_FRAME_BYTES
    assert 32768 - len(full_frame) >= 4096

    # 4. Mid-turn spliced user notices (`agent/inbox/spliced` after `role == "tool"`),
    #    3-state `submit_tool_results`, and `_robin_store_continuation` narrow parent guard:
    spliced_notice_txt = (
        "You are repeating the exact same tool call with identical arguments. "
        "Carefully analyze the previous result before calling again."
    )
    mid_turn_spliced_msgs = [
        {"role": "user", "content": "Inspect the project structure"},
        {
            "role": "assistant",
            "content": "Checking files",
            "tool_calls": [
                {
                    "id": "call_step41_read",
                    "type": "function",
                    "function": {
                        "name": "read",
                        "arguments": '{"file_path":"a.py"}',
                    },
                },
                {
                    "id": "call_step41_edit",
                    "type": "function",
                    "function": {
                        "name": "edit",
                        "arguments": '{"file_path":"a.py","old_string":"x","new_string":"y"}',
                    },
                },
            ],
        },
        {
            "role": "tool",
            "tool_call_id": "call_step41_read",
            "name": "read",
            "content": "x = 1\n",
        },
        {
            "role": "tool",
            "tool_call_id": "call_step41_edit",
            "name": "edit",
            "content": "Updated a.py",
        },
        {"role": "user", "content": spliced_notice_txt},
    ]
    # (a) _dsh_extract_first_turn_identity must NOT mark turn1_completed=True when a spliced
    #     user message follows an assistant message with open tool_calls
    u_first, a_first = _dsh_extract_first_turn_identity(mid_turn_spliced_msgs)
    assert u_first == "Inspect the project structure"
    assert a_first == "", (
        f"expected empty first_assistant_norm during tool loop, got {a_first!r}"
    )
    # (b) _robin_extract_aligned_user_query must not flatten history into User:/Assistant:
    #     when last assistant message has tool_calls
    aligned_q = _robin_extract_aligned_user_query(
        mid_turn_spliced_msgs, has_remote_parent=False
    )
    assert aligned_q == "Inspect the project structure"
    # (c) _robin_extract_delta_tool_outputs must scan back to the last assistant message,
    #     skip already-resolved tool calls, and attach `_spliced_user_notice` to the last output
    pending_only_edit = [
        {
            "id": "call_step41_edit",
            "name": "edit",
            "_orig_call_name": "replace_file_content",
            "wire_call_id": "wire_edit_41",
            "wire_call_id_present": True,
            "_orig_args": {"TargetFile": f"{_SELFTEST_WORKSPACE}/a.py"},
        }
    ]
    delta_outs = _robin_extract_delta_tool_outputs(
        mid_turn_spliced_msgs, pending_tool_calls=pending_only_edit
    )
    assert len(delta_outs) == 1
    assert delta_outs[0]["tool_call_id"] == "call_step41_edit"
    assert delta_outs[0].get("_spliced_user_notice") == spliced_notice_txt
    edit_frames = _robin_build_execute_remote_tools_result_frames(delta_outs)
    assert len(edit_frames) == 1
    assert b"--- [Harness Notice] ---" in edit_frames[0]
    assert spliced_notice_txt.encode("utf-8") in edit_frames[0]

    # (d) 3-state `submit_tool_results`: "unmatched", "send_failed" (with rollback), and "ok"
    class _FlakyERTResponse:
        def __init__(self) -> None:
            self.fail_count = 4
            self.sent: list[bytes] = []
            self.keep_open = True

        async def send_grpc_frames(
            self, frames: list[bytes], end_stream: bool = False
        ) -> None:
            _ = end_stream
            if self.fail_count > 0:
                self.fail_count -= 1
                raise RuntimeError("simulated h2 transport write failure")
            self.sent.extend(frames)

    flaky_ert = _FlakyERTResponse()
    spliced_run = _RobinRunState(
        run_id="run_spliced_test",
        session_key="boot_spliced_test",
        client_session_id="boot_spliced_test",
        principal_id="p_spliced",
        boot_key="boot_spliced_test",
        execution_state="WAITING_TOOLS",
        attachment_state="TOOL_HANDOFF",
    )
    inv_edit = _RobinToolInvocation(
        invocation_id="inv_edit_41",
        run_id="run_spliced_test",
        wire_call_id="wire_edit_41",
        wire_call_id_present=True,
        public_tool_call_id="call_step41_edit",
        orig_call_name="replace_file_content",
        dsh_tool_name="edit",
        orig_args={"TargetFile": f"{_SELFTEST_WORKSPACE}/a.py"},
        adapted_args={"file_path": f"{_SELFTEST_WORKSPACE}/a.py"},
        status="DISPATCHED",
    )
    spliced_run.tool_ledger.invocations[inv_edit.invocation_id] = inv_edit
    spliced_run.tool_ledger.by_public_id[inv_edit.public_tool_call_id] = inv_edit
    spliced_dec = _RobinStreamDecoder(
        "chatcmpl-spliced", 0, "gemini:gemini-4-argon", run=spliced_run
    )
    spliced_dec.conversation_id = ""
    spliced_dec.pending_tool_calls = [dict(pending_only_edit[0])]
    spliced_actor = _RobinRunActor(
        session_id="boot_spliced_test",
        session_key="boot_spliced_test",
        boot_key="boot_spliced_test",
        full_key="",
        http_session=cast(Any, None),
        response=None,
        iterator=None,
        decoder=spliced_dec,
        run=spliced_run,
        conversation_id="",
        ert_response=flaky_ert,
        pending_tool_calls=[dict(pending_only_edit[0])],
    )
    spliced_actor.last_submitted_ert_frames = [b"stale_frame"]
    spliced_actor.awaiting_post_tool_progress = True
    orig_save_spliced = _m_ve_gemini_common_store.get_dsh_store().save_run
    cast(Any, _m_ve_gemini_common_store._GEMINI_DSH_STORE).save_run = lambda r: None
    try:
        # Unmatched call_id -> returns "unmatched", clears stale last_submitted_ert_frames, keeps pending_tool_calls intact
        st_unmatched = asyncio.run(
            spliced_actor.submit_tool_results(
                [
                    {
                        "role": "tool",
                        "tool_call_id": "call_other_999",
                        "name": "read",
                        "content": "other",
                    }
                ]
            )
        )
        assert st_unmatched == "unmatched"
        assert spliced_actor.last_submitted_ert_frames == []
        assert spliced_actor.awaiting_post_tool_progress is False
        assert len(spliced_actor.pending_tool_calls) == 1

        # Transport send failure -> returns "send_failed", rolls back inv_edit.status and pending_tool_calls
        st_failed = asyncio.run(
            spliced_actor.submit_tool_results(mid_turn_spliced_msgs)
        )
        assert st_failed == "send_failed"
        assert inv_edit.status == "DISPATCHED"
        assert len(spliced_actor.pending_tool_calls) == 1
        assert spliced_actor.pending_tool_calls[0]["id"] == "call_step41_edit"
        assert spliced_dec.pending_ert_outbound_frames == []
        assert spliced_actor.last_submitted_ert_frames == []
        assert spliced_actor.awaiting_post_tool_progress is False

        # Subsequent retry when transport recovers -> returns "ok" and sends the frame with Harness Notice
        st_ok = asyncio.run(spliced_actor.submit_tool_results(mid_turn_spliced_msgs))
        assert st_ok == "ok"
        assert inv_edit.status == "REPORTED"
        assert spliced_actor.pending_tool_calls == []
        assert len(flaky_ert.sent) == 1
        assert b"--- [Harness Notice] ---" in flaky_ert.sent[0]

        # BACKGROUNDED command finishing before server sends `command_status` (`carrier_call_name == ""`)
        # must return "ok" (not "unmatched"), keep `awaiting_post_tool_progress = True`, and preserve `spliced_notice`
        inv_bg = _RobinToolInvocation(
            invocation_id="inv_bg_42",
            run_id="run_spliced_test",
            wire_call_id="wire_bg_42",
            wire_call_id_present=True,
            public_tool_call_id="call_step42_bash",
            orig_call_name="run_command",
            dsh_tool_name="bash",
            orig_args={"CommandLine": "sleep 11"},
            adapted_args={"command": "sleep 11"},
            status="BACKGROUNDED",
            bg_command_id="BG-CMD-42",
        )
        spliced_run.tool_ledger.invocations[inv_bg.invocation_id] = inv_bg
        spliced_run.tool_ledger.by_public_id[inv_bg.public_tool_call_id] = inv_bg
        pending_bg = [
            {
                "id": "call_step42_bash",
                "wire_call_id": "wire_bg_42",
                "wire_call_id_present": True,
                "name": "bash",
                "_orig_call_name": "run_command",
            }
        ]
        spliced_dec.pending_tool_calls = [dict(pending_bg[0])]
        spliced_actor.pending_tool_calls = [dict(pending_bg[0])]
        bg_spliced_msgs = [
            {
                "role": "assistant",
                "content": "",
                "tool_calls": [
                    {
                        "id": "call_step42_bash",
                        "type": "function",
                        "function": {
                            "name": "bash",
                            "arguments": '{"command":"sleep 11"}',
                        },
                    }
                ],
            },
            {
                "role": "tool",
                "tool_call_id": "call_step42_bash",
                "name": "bash",
                "content": "done_out\n[exit code: 0]",
            },
            {
                "role": "user",
                "content": "You are repeating the exact same tool call with identical arguments.",
            },
        ]
        st_bg = asyncio.run(spliced_actor.submit_tool_results(bg_spliced_msgs))
        assert st_bg == "ok"
        assert inv_bg.status == "REPORTED"
        assert spliced_actor.pending_tool_calls == []
        assert spliced_actor.awaiting_post_tool_progress is True
        assert "--- [Harness Notice] ---" in inv_bg.result_str
        _, bg_done_frame = spliced_run.tool_ledger.register_ert_call(
            {
                "id": "wire_status_42",
                "id_present": True,
                "name": "client:command_status",
                "args": {"CommandId": "BG-CMD-42", "WaitDurationSeconds": 5},
            }
        )
        assert (
            bg_done_frame is not None and b"--- [Harness Notice] ---" in bg_done_frame
        )
    finally:
        cast(
            Any, _m_ve_gemini_common_store._GEMINI_DSH_STORE
        ).save_run = orig_save_spliced

    # (e) Narrow guard in `_robin_store_continuation`: blocks accidental Turn-1 overwrite (`parent_conv_id == ""`)
    #     when messages contain prior turns, but allows legitimate continuation/recovery when `parent_conv_id` is set
    guard_kept = _robin_store_continuation(
        comm_state.full_key,
        tool_cont_messages,
        "c_accidental_orphan",
        "r_orphan_1",
        "rc_orphan_1",
        credential_id="comp_principal",
        connected_folders=[_SELFTEST_WORKSPACE],
        binding_state="committed",
        parent_conv_id="",
    )
    assert guard_kept is not None and guard_kept.conversation_id == "c_comp_1"
    guard_allowed = _robin_store_continuation(
        comm_state.full_key,
        tool_cont_messages,
        "c_legit_rotated",
        "r_rot_1",
        "rc_rot_1",
        credential_id="comp_principal",
        connected_folders=[_SELFTEST_WORKSPACE],
        binding_state="committed",
        parent_conv_id="c_comp_1",
    )
    assert (
        guard_allowed is not None and guard_allowed.conversation_id == "c_legit_rotated"
    )

    # (f) `_is_gemini_compaction_summary_request` detects compaction requests even when `tools` is non-empty,
    #     and does not misclassify normal post-compaction turns
    comp_req_msgs = [
        {
            "role": "system",
            "content": "You are performing context compaction. Produce a <compacted-summary> block.",
        },
        {"role": "user", "content": "Summarize the conversation so far."},
    ]
    assert (
        _is_gemini_compaction_summary_request(comp_req_msgs, tools=synth_tools) is True
    )
    assert (
        _is_gemini_compaction_summary_request(compacted_messages, tools=synth_tools)
        is False
    )
    # User or tool-continuation messages quoting `<compacted-summary>`, `compaction`,
    # `# Resuming from a compaction`, or multiline code blocks containing compaction instructions
    # alongside a DSH system prompt with `write a` must NOT be misclassified as compaction requests.
    dsh_sys_with_write_a = {
        "role": "system",
        "content": "Use the workflow tool: you write a JavaScript script that fans work out.",
    }
    user_quoting_compaction = {
        "role": "user",
        "content": (
            "Why did `<compacted-summary>` and `compaction` trigger `is_compaction_request` "
            "after `# Resuming from a compaction`?"
        ),
    }
    user_quoting_engine_codeblock = {
        "role": "user",
        "content": (
            "请检查下面这段代码片段：\n```text\n"
            "You are now acting as a compaction engine for this AI coding assistant.\n```"
        ),
    }
    assert (
        _is_gemini_compaction_summary_request(
            [dsh_sys_with_write_a, user_quoting_compaction], tools=synth_tools
        )
        is False
    )
    assert (
        _is_gemini_compaction_summary_request(
            [dsh_sys_with_write_a, user_quoting_engine_codeblock], tools=synth_tools
        )
        is False
    )
    assert (
        _is_gemini_compaction_summary_request(
            [
                dsh_sys_with_write_a,
                user_quoting_compaction,
                {"role": "assistant", "content": "", "tool_calls": [{"id": "c1"}]},
                {"role": "tool", "tool_call_id": "c1", "content": "ok"},
            ],
            tools=synth_tools,
        )
        is False
    )

    # (g) Multi-message Turn 1 & Turn N:
    #     - Standalone `The approval policy changed from ...` enters prompt_context, while a human
    #       message pasting that line alongside user prose is preserved intact;
    #     - Preceding Turn-1 injections (e.g. `subagent-settled`, `subagent-report`, `agent-message`)
    #       are coalesced with the human prompt in `query_text`, while `boot_key` takes the last
    #       non-empty user message in Turn 1 (matching `_dsh_extract_title_request_boot_key`);
    #     - Inject-only turns (`<goal_round>`) naturally fall back to the injection itself;
    #     - `<compacted-summary>` containing literal `</compacted-summary>` inside the summary body
    #       or inside the trailing human prompt never leaks or swallows user text.
    approval_notice = (
        'The approval policy changed from "ask" to "never" (changed by the user).'
    )
    approval_notice_v4 = (
        'The user changed the approval policy from "ask the user for approval" '
        'to "never ask the user for approval".'
    )
    subagent_notice = 'Subagent sub-1 ("audit") finished [status: completed].'
    human_turn1 = "核实下这个方案并修复"
    multi_turn1_msgs = [
        {"role": "system", "content": "You are an AI coding agent."},
        {"role": "user", "content": approval_notice},
        {"role": "user", "content": approval_notice_v4},
        {"role": "user", "content": subagent_notice},
        {"role": "user", "content": human_turn1},
    ]
    u_norm_t1, a_norm_t1 = _dsh_extract_first_turn_identity(multi_turn1_msgs)
    assert u_norm_t1 == human_turn1 and a_norm_t1 == ""
    _, boot_multi_t1, _ = _dsh_conversation_keys("p_multi", multi_turn1_msgs)
    # Covers reversed(arr) selection when multiple items are passed in the title JSON array
    title_multi_boot, title_multi_txt = _dsh_extract_title_request_boot_key(
        [
            {
                "role": "user",
                "content": (
                    "Generate the session title from this JSON array of human messages:\n"
                    + json.dumps(
                        [
                            {"seq": 1, "text": "早期消息"},
                            {"seq": 2, "text": human_turn1},
                        ],
                        ensure_ascii=False,
                    )
                ),
            }
        ],
        principal_id="p_multi",
    )
    assert title_multi_txt == human_turn1
    assert boot_multi_t1 == title_multi_boot
    q_multi_t1 = _robin_extract_aligned_user_query(
        multi_turn1_msgs, has_remote_parent=False
    )
    assert approval_notice not in q_multi_t1
    assert approval_notice_v4 not in q_multi_t1
    assert q_multi_t1 == f"{subagent_notice}\n\n{human_turn1}"
    pctx_multi_t1 = _robin_extract_dsh_prompt_context(multi_turn1_msgs)
    assert approval_notice_v4 in pctx_multi_t1

    # Human message quoting `The approval policy changed from ...` or v4 notice alongside prose must NOT be truncated
    pasted_log_msg = f"{approval_notice_v4}\n\n上面这句日志为什么会进 query?"
    clean_pasted, ctx_pasted = _dsh_split_user_text_and_context(pasted_log_msg)
    assert clean_pasted == pasted_log_msg and ctx_pasted == []

    # Inject-only Turn 1 (`<goal_round>`)
    goal_round_txt = "<goal_round>\nObjective: finish verification\n</goal_round>"
    goal_turn1_msgs = [
        {"role": "user", "content": approval_notice_v4},
        {"role": "user", "content": goal_round_txt},
    ]
    u_goal, _ = _dsh_extract_first_turn_identity(goal_turn1_msgs)
    assert "Objective: finish verification" in u_goal
    assert (
        _robin_extract_aligned_user_query(goal_turn1_msgs, has_remote_parent=False)
        == goal_round_txt
    )

    # Multi-message continuation turn (Turn 2+) coalesces all trailing user messages after assistant
    agent_msg_notice = "Agent helper-2 sent a message:\nAll checks passed."
    human_turn2 = "继续下一步"
    multi_turn2_msgs = [
        *multi_turn1_msgs,
        {"role": "assistant", "content": "已完成第一步。"},
        {"role": "user", "content": approval_notice_v4},
        {"role": "user", "content": agent_msg_notice},
        {"role": "user", "content": human_turn2},
    ]
    q_multi_t2 = _robin_extract_aligned_user_query(
        multi_turn2_msgs, has_remote_parent=True
    )
    assert approval_notice not in q_multi_t2
    assert approval_notice_v4 not in q_multi_t2
    assert q_multi_t2 == f"{agent_msg_notice}\n\n{human_turn2}"

    # Compaction summary containing literal `</compacted-summary>` inside the summary body
    # AND inside the trailing human prompt
    nested_summary_body = (
        "Summary mentions literal `</compacted-summary>` fragment in boot_key analysis.\n"
        "All earlier steps completed."
    )
    nested_comp_msg = (
        "This is an automatically generated checkpoint condensing an earlier span of the conversation "
        "to free up context.\n\n"
        f"<compacted-summary>\n{nested_summary_body}\n</compacted-summary>"
    )
    human_with_tag = "真人正文里也提到了 `</compacted-summary>` 标签\n</compacted-summary>\n请继续验证"
    nested_comp_turns = [
        {"role": "user", "content": nested_comp_msg},
        {"role": "assistant", "content": nested_summary_body},
        {"role": "user", "content": human_with_tag},
    ]
    u_nested, a_nested = _dsh_extract_first_turn_identity(nested_comp_turns)
    assert (
        u_nested
        == _dsh_normalize_first_user_fingerprint(human_with_tag, strip_compaction=False)
        and a_nested == ""
    )
    q_nested = _robin_extract_aligned_user_query(
        nested_comp_turns, has_remote_parent=False
    )
    assert q_nested.count(nested_summary_body) == 1
    assert "Assistant:" not in q_nested and q_nested.endswith(human_with_tag)

    # (h) StateTape rollover with collapsed transient `S.7` spinner frames & trailing `S.7` slots,
    #     plus 100-char server-truncated provisional title rejection and in-place session update:
    def _make_s7_spinner_raw(label: str = "Viewing file") -> bytes:
        return _pb_bytes_field(
            13,
            _pb_bytes_field(4, b"")
            + _pb_bytes_field(7, _pb_bytes_field(1, label.encode("utf-8"))),
        )

    tape_s7 = _RobinStateTape()
    proj_s7 = _RobinThoughtProjector(tape_s7)
    s7_empty = _make_s7_spinner_raw()
    t_a = _make_thought_raw("Thought A")
    tool_b = _make_tool_raw("Tool B")
    t_c = _make_thought_raw("Thought C")
    for raw_item in (
        s7_empty,
        t_a,
        tool_b,
        s7_empty,
        s7_empty,
        t_c,
        s7_empty,
    ):
        tape_s7.append_live(raw_item, response_id="rc_s7")
    initial_s7_delta = proj_s7.consume_delta()
    assert (
        "Thought A" in initial_s7_delta
        and "Tool B" in initial_s7_delta
        and "Thought C" in initial_s7_delta
    )
    assert len(tape_s7.entries) == 7
    # Rollover where server collapses the two middle `S.7` frames into one AND drops the trailing
    # `S.7` frame before emitting a brand-new `Thought D` frame:
    tape_s7.on_stream_rollover()
    proj_s7.on_stream_rollover()
    t_d = _make_thought_raw("Thought D")
    t_e = _make_thought_raw("Thought E")
    prev_updates = tape_s7.update_count
    for raw_item in (s7_empty, t_a, tool_b, s7_empty, t_c, t_d):
        tape_s7.append_live(raw_item, response_id="rc_s7")
    assert tape_s7.projection_conflict is False
    assert tape_s7.update_count == prev_updates + 6
    assert len(tape_s7.entries) == 8
    post_rollover_delta = proj_s7.consume_delta()
    assert post_rollover_delta == ". Thought D"
    # Second rollover where server skips `Thought C` & `Thought D` in replay and emits brand-new `Thought E`
    # while `seq < len(tape_s7.entries)` (pointing at a non-empty slot `t_c`):
    tape_s7.on_stream_rollover()
    proj_s7.on_stream_rollover()
    for raw_item in (t_a, tool_b, t_e):
        tape_s7.append_live(raw_item, response_id="rc_s7")
    assert tape_s7.projection_conflict is False
    assert len(tape_s7.entries) == 9
    assert proj_s7.consume_delta() == ". Thought E"

    # 100-char truncated provisional title must be recognized as provisional, and
    # `_robin_store_continuation` must update existing session in-place so title waiters see updates:
    long_prompt = (
        "我重启了脚本, 但是对话又发生中断了..  是 voice_edge.py 哪里改错了?\n\n"
        f"看下 {_SELFTEST_WORKSPACE}/sessions/session-94af721c-fbd4-485c-8d38-14956be358fe"
    )
    trunc_100_title = long_prompt[:100]
    assert _dsh_title_is_provisional(trunc_100_title, long_prompt) is True
    assert (
        _dsh_title_is_provisional("Voice-Edge 会话中断故障排查", long_prompt) is False
    )
    long_msgs = [{"role": "user", "content": long_prompt}]
    pre_sess = _robin_resolve_or_create_session(
        "", long_msgs, credential_id="p_title_ref"
    )
    stored_sess = _robin_store_continuation(
        pre_sess.boot_key,
        long_msgs,
        "c_title_ref",
        "r_title_ref",
        "",
        credential_id="p_title_ref",
        title=trunc_100_title,
        binding_state="provisional",
    )
    assert stored_sess is pre_sess
    assert pre_sess.title == ""
    run_title_ref = _RobinRunState(
        run_id="run_title_ref",
        session_key=pre_sess.session_key,
        client_session_id=pre_sess.client_session_id,
        principal_id="p_title_ref",
        boot_key=pre_sess.boot_key,
        query_text=long_prompt,
    )
    assert run_title_ref.publish_conversation_title(trunc_100_title) is False
    assert pre_sess.title == ""
    assert run_title_ref.conversation_title == ""
    # Multiline or oversized (>200 chars) Turn 1 prompt echoed in `1003.1.f4.f1` on a Turn 2+
    # continuation must be rejected both by `_robin_parse_process_query_response` and by
    # `publish_conversation_title` (even when `run.query_text` is Turn 2's short query).
    oversized_f4_prompt = "```user\n" + ("核对两件事并修复构建报错 " * 30)
    oversized_f4_frame = _pb_bytes_field(
        1003,
        _pb_bytes_field(
            1,
            _pb_bytes_field(
                2,
                _pb_bytes_field(1, "c_title_ref") + _pb_bytes_field(2, "r_title_turn2"),
            )
            + _pb_bytes_field(4, _pb_bytes_field(1, oversized_f4_prompt)),
        ),
    )
    parsed_oversized_f4 = _robin_parse_process_query_response(oversized_f4_frame)
    assert parsed_oversized_f4["conversation_title"] == ""
    run_turn2_title_ref = _RobinRunState(
        run_id="run_title_ref_turn2",
        session_key=pre_sess.session_key,
        client_session_id=pre_sess.client_session_id,
        principal_id="p_title_ref",
        boot_key=pre_sess.boot_key,
        query_text="测试第二轮短追问",
        initial_messages=[
            *long_msgs,
            {"role": "assistant", "content": "第一轮回答"},
            {"role": "user", "content": "测试第二轮短追问"},
        ],
    )
    assert run_turn2_title_ref.publish_conversation_title(oversized_f4_prompt) is False
    assert run_turn2_title_ref.conversation_title == ""
    assert (
        run_title_ref.publish_conversation_title("Voice-Edge 会话中断故障排查") is True
    )
    assert pre_sess.title == "Voice-Edge 会话中断故障排查"

    # (i) Robin 3-stage file upload (`bard-storage` resumable start + finalize -> `ProcessFile` -> `ProcessQuery` `UserQuery.f3`),
    #     DSH `[File ...]` handle stripping, SHA-256 upload cache deduplication, Turn 2 non-duplication, and `boot_key` alignment:
    with tempfile.TemporaryDirectory() as tmp_robin_dir:
        pdf_bytes = b"%PDF-1.4\n1 0 obj\n<< /Type /Catalog >>\nendobj\n%%EOF\n"
        pdf_sha = hashlib.sha256(pdf_bytes).hexdigest()
        pdf_path = Path(tmp_robin_dir) / "sample_doc.pdf"
        pdf_path.write_bytes(pdf_bytes)
        dsh_handle_prefix = (
            f'[File "sample_doc.pdf" ({len(pdf_bytes)} bytes, sha256:{pdf_sha}): '
            f'verbatim read-only copy saved at "{pdf_path}". '
            "Read that path with your file tools when its contents are needed; re-uploading is unnecessary.]"
        )
        human_q = "测试发文件, 你能看到文件内容吗?"
        dsh_file_user_msg = f"{dsh_handle_prefix}{human_q}"

        # Regression: when a user turn carrying an image/file attachment triggers a synthetic fork
        # choice prompt (`SYNTHETIC_FORK_PROMPT` + `SYNTHETIC_FORK_REPLY` at the tail of `messages`),
        # `_robin_extract_turn_attachments` must skip the synthetic fork assistant/tool messages and
        # still extract the attachment for both `has_remote_parent=True` (continue old session) and
        # `has_remote_parent=False` (start new forked session).
        fork_call_id_att = f"{_VE_FORK_CALL_ID_PREFIX}att001"
        fork_att_msgs = [
            {"role": "user", "content": "第一轮历史提问"},
            {"role": "assistant", "content": "第一轮历史回答"},
            {"role": "user", "content": dsh_file_user_msg},
            {
                "role": "assistant",
                "content": "",
                "tool_calls": [
                    {
                        "id": fork_call_id_att,
                        "type": "function",
                        "function": {
                            "name": "ask_user_question",
                            "arguments": json.dumps(
                                {
                                    "questions": [
                                        {
                                            "id": _VE_FORK_QUESTION_ID,
                                            "question": "检测到会话分叉",
                                            "options": [
                                                {"label": "继续原远端会话"},
                                                {"label": "新建独立远端会话"},
                                            ],
                                        }
                                    ]
                                },
                                ensure_ascii=False,
                            ),
                        },
                    }
                ],
            },
            {
                "role": "tool",
                "tool_call_id": fork_call_id_att,
                "name": "ask_user_question",
                "content": json.dumps(
                    {
                        "answers": [
                            {"id": _VE_FORK_QUESTION_ID, "selected": ["继续原远端会话"]}
                        ]
                    },
                    ensure_ascii=False,
                ),
            },
        ]
        trail_idx_fork_att = _robin_trailing_user_start_index(fork_att_msgs)
        assert trail_idx_fork_att == 2
        atts_continue_old = _robin_extract_turn_attachments(
            fork_att_msgs,
            has_remote_parent=True,
            trailing_user_start_idx=trail_idx_fork_att,
            conv_base_msg_idx=0,
        )
        assert (
            len(atts_continue_old) == 1
            and atts_continue_old[0].file_name == "sample_doc.pdf"
        )
        atts_new_fork = _robin_extract_turn_attachments(
            fork_att_msgs,
            has_remote_parent=False,
            trailing_user_start_idx=trail_idx_fork_att,
            conv_base_msg_idx=trail_idx_fork_att,
        )
        assert (
            len(atts_new_fork) == 1 and atts_new_fork[0].file_name == "sample_doc.pdf"
        )

        # Boot key & provisional title alignment between chat request (with `[File ...]`) and DSH title request (stripped)
        _, boot_with_file, _ = _dsh_conversation_keys(
            "p_file_test", [{"role": "user", "content": dsh_file_user_msg}]
        )
        title_boot_clean, title_human_clean = _dsh_extract_title_request_boot_key(
            [
                {
                    "role": "user",
                    "content": (
                        "Generate the session title from this JSON array of human messages:\n"
                        + json.dumps(
                            [{"seq": 1, "text": human_q}],
                            ensure_ascii=False,
                        )
                    ),
                }
            ],
            principal_id="p_file_test",
        )
        assert title_human_clean == human_q
        assert boot_with_file == title_boot_clean
        assert _dsh_title_is_provisional(human_q, dsh_file_user_msg) is True
        assert _dsh_title_is_provisional(dsh_file_user_msg[:100], human_q) is True
        assert _dsh_title_is_provisional("示例文档内容解析", dsh_file_user_msg) is False

        # End-to-end `_direct_gemini_chat_response` test driving resumable upload + ProcessFile + ProcessQuery
        up_events: list[str] = []
        pq_captured_attachments: list[dict[str, Any]] = []
        pq_captured_queries: list[tuple[str, str]] = []
        expected_blob_id = "/contrib_service/ttl_1d/selftest_blob_0001"
        expected_cache_key = "00000000-0000-4000-8000-000000000001"
        mock_upload_session_url = f"{GEMINI_ROBIN_UPLOAD_URL}?upload_id=selftest_up_01&upload_protocol=resumable"

        class _FileTestMockContent:
            def __init__(self, chunks: list[bytes]):
                self._chunks = list(chunks)

            async def iter_any(self):
                for item in self._chunks:
                    yield item

        class _FileTestMockResp:
            def __init__(
                self,
                status: int,
                body: bytes = b"",
                headers: dict[str, str] | None = None,
            ):
                self.status = status
                self._body = body
                self.headers = dict(headers or {})
                self.content = _FileTestMockContent([body] if body else [])
                self.keep_open = False

            async def __aenter__(self):
                return self

            async def __aexit__(self, exc_type, exc, tb):
                return False

            def __await__(self):
                async def _coro():
                    return self

                return _coro().__await__()

            async def read(self) -> bytes:
                return self._body

            def release(self) -> None:
                pass

        def _fake_file_post(
            self_session,
            url: str,
            *,
            data=None,
            json=None,
            headers=None,
            **kwargs,
        ):
            _ = (self_session, json, kwargs)
            hdrs = dict(headers or {})
            if url == GEMINI_ROBIN_UPLOAD_URL:
                assert hdrs.get("X-Goog-Upload-Protocol") == "resumable"
                assert hdrs.get("X-Goog-Upload-Command") == "start"
                assert hdrs.get("X-Tenant-Id") == GEMINI_ROBIN_UPLOAD_TENANT_ID
                assert hdrs.get("Push-Id") == GEMINI_ROBIN_UPLOAD_PUSH_ID
                assert hdrs.get("X-Client-Pctx") == GEMINI_ROBIN_UPLOAD_CLIENT_PCTX
                assert hdrs.get("X-Goog-Upload-Content-Type") in (
                    "application/pdf",
                    "image/webp",
                    "image/png",
                )
                assert hdrs.get("X-Goog-Upload-Content-Length") in (
                    str(len(pdf_bytes)),
                    str(len(img_bytes)),
                )
                assert bytes(data or b"") == b""
                up_events.append(
                    f"UploadStart:{hdrs.get('X-Goog-Upload-Content-Type')}:{hdrs.get('X-Goog-Upload-Content-Length')}"
                )
                return _FileTestMockResp(
                    200,
                    b"",
                    headers={"x-goog-upload-url": mock_upload_session_url},
                )
            if url == GEMINI_ROBIN_PROCESS_FILE_URL:
                raw_pf = bytes(data or b"")
                frames_pf = _robin_unpack_grpc_frames(bytearray(raw_pf))
                assert len(frames_pf) == 1
                pf_top = {fno: val for fno, _, val in _pb_iter_fields(frames_pf[0])}
                assert 1 in pf_top and 2 in pf_top
                att_fields = {
                    fno: val for fno, _, val in _pb_iter_fields(bytes(pf_top[1]))
                }
                fa_fields = {
                    fno: val for fno, _, val in _pb_iter_fields(bytes(att_fields[1]))
                }
                assert 2 not in fa_fields
                assert fa_fields.get(4) == 1
                pf_blob = bytes(fa_fields[1]).decode("utf-8")
                pf_mime = bytes(fa_fields[3]).decode("utf-8")
                pf_name = bytes(att_fields[2]).decode("utf-8")
                up_events.append(f"ProcessFile:{pf_blob}:{pf_mime}:{pf_name}")
                pf_resp_pb = _pb_varint_field(2, 1) + _pb_bytes_field(
                    3, _pb_bytes_field(1, expected_cache_key)
                )
                return _FileTestMockResp(
                    200,
                    _robin_pack_grpc_frames([pf_resp_pb]),
                    headers={"Content-Type": "application/grpc"},
                )
            if url in (
                GEMINI_ROBIN_REPORT_PRESENCE_URL,
                GEMINI_ROBIN_REGISTER_DEVICE_URL,
                GEMINI_ROBIN_USER_STATUS_URL,
                GEMINI_ROBIN_EXECUTE_REMOTE_TOOLS_URL,
            ):
                return _FileTestMockResp(200, _robin_pack_grpc_frames([b""]))
            if url == GEMINI_ROBIN_PROD_URL:
                raw_pq = bytes(data or b"")
                pq_frames = _robin_unpack_grpc_frames(bytearray(raw_pq))
                assert len(pq_frames) in (3, 4)
                f0_top = {fno: val for fno, _, val in _pb_iter_fields(pq_frames[0])}
                init_m = {
                    fno: val for fno, _, val in _pb_iter_fields(bytes(f0_top[1000]))
                }
                cgr_outer = {
                    fno: val for fno, _, val in _pb_iter_fields(bytes(init_m[1001]))
                }
                cgr_m = {
                    fno: val for fno, _, val in _pb_iter_fields(bytes(cgr_outer[1]))
                }
                uq_raw = bytes(cgr_m[1])
                uq_text_val = ""
                cur_atts: list[dict[str, Any]] = []
                for fno, _, val in _pb_iter_fields(uq_raw):
                    if fno == 1 and isinstance(val, (bytes, bytearray)):
                        uq_text_val = bytes(val).decode("utf-8")
                    elif fno == 3 and isinstance(val, (bytes, bytearray)):
                        uqa_m = {k: v for k, _, v in _pb_iter_fields(bytes(val))}
                        fa_m = {
                            k: v
                            for k, _, v in _pb_iter_fields(bytes(uqa_m.get(1, b"")))
                        }
                        cur_atts.append(
                            {
                                "blob_id": bytes(fa_m.get(1, b"")).decode("utf-8"),
                                "file_type": int(fa_m.get(2, 0)),
                                "mime_type": bytes(fa_m.get(3, b"")).decode("utf-8"),
                                "storage_type": int(fa_m.get(4, 0)),
                                "cache_key": bytes(fa_m.get(5, b"")).decode("utf-8"),
                                "file_name": bytes(uqa_m.get(2, b"")).decode("utf-8"),
                            }
                        )
                f_input_top = {
                    fno: val for fno, _, val in _pb_iter_fields(pq_frames[-2])
                }
                f_input_inner = {
                    fno: val
                    for fno, _, val in _pb_iter_fields(bytes(f_input_top[1007]))
                }
                f2_text_val = bytes(f_input_inner.get(1, b"")).decode("utf-8")
                pq_captured_queries.append((uq_text_val, f2_text_val))
                pq_captured_attachments.clear()
                pq_captured_attachments.extend(cur_atts)
                up_events.append(f"ProcessQuery:{uq_text_val}:atts={len(cur_atts)}")
                model_resp = (
                    _pb_bytes_field(1, "rc_file_resp_01")
                    + _pb_bytes_field(2, _pb_bytes_field(1, "我能看到这份示例文档。"))
                    + _pb_varint_field(19, 2)
                )
                resp_ids = _pb_bytes_field(1, "c_file_conv_01") + _pb_bytes_field(
                    2, "r_file_req_01"
                )
                client_gen_resp = _pb_bytes_field(1, model_resp) + _pb_bytes_field(
                    2, resp_ids
                )
                stream_ext = _pb_bytes_field(1, client_gen_resp) + _pb_varint_field(
                    2, 1
                )
                proc_resp = _pb_bytes_field(1003, stream_ext)
                return _FileTestMockResp(
                    200,
                    _robin_pack_grpc_frames([proc_resp]),
                    headers={"Content-Type": "application/grpc"},
                )
            raise AssertionError(f"Unexpected POST URL in file test: {url}")

        def _fake_file_put(
            self_session,
            url: str,
            *,
            data=None,
            headers=None,
            **kwargs,
        ):
            _ = (self_session, kwargs)
            hdrs = dict(headers or {})
            assert url == mock_upload_session_url
            assert hdrs.get("X-Goog-Upload-Protocol") == "resumable"
            assert hdrs.get("X-Goog-Upload-Offset") == "0"
            assert hdrs.get("X-Goog-Upload-Command") == "upload, finalize"
            assert hdrs.get("X-Goog-Upload-Content-Length") in (
                str(len(pdf_bytes)),
                str(len(img_bytes)),
            )
            assert hdrs.get("Upload-Draft-Interop-Version") == "6"
            assert hdrs.get("Upload-Complete") == "?1"
            assert bytes(data or b"") in (pdf_bytes, img_bytes)
            up_events.append(f"UploadFinalize:{len(bytes(data or b''))}")
            return _FileTestMockResp(200, expected_blob_id.encode("utf-8"))

        img_bytes = b"RIFF\x24\x00\x00\x00WEBPVP8 \x18\x00\x00\x00\x30\x01\x00\x9d\x01\x2a\x01\x00\x01\x00\x00"
        img_sha = hashlib.sha256(img_bytes).hexdigest()
        img_norm_path = Path(tmp_robin_dir) / img_sha
        img_norm_path.write_bytes(img_bytes)
        dsh_img_handle = (
            f'Image "sample_schedule.png" (sha256:{img_sha}); request preview 800x600px. '
            f'Normalized copy (read-only; may be resized or re-encoded): "{img_norm_path}" '
            "(800x600px, image/webp). Source dimensions, format, and byte size may differ. "
            "Copy to a writable path ending in .webp before editing."
        )
        img_human_q = "测试上传图片, 看到图片了吗?"
        assert (
            _robin_strip_resolvable_dsh_file_handles(f"{dsh_img_handle}\n{img_human_q}")
            == img_human_q
        )

        orig_post_f = aiohttp.ClientSession.post
        orig_put_f = aiohttp.ClientSession.put
        old_oauth_f = os.environ.get("VE_GEMINI_OAUTH_TOKENS")
        old_backend_f = os.environ.get("VE_GEMINI_BACKEND")
        cast(Any, aiohttp.ClientSession).post = _fake_file_post
        cast(Any, aiohttp.ClientSession).put = _fake_file_put
        try:
            with _ROBIN_UPLOADED_FILE_CACHE_LOCK:
                _ROBIN_UPLOADED_FILE_CACHE.clear()
            with _ROBIN_SESSION_STATE_LOCK:
                _ROBIN_SESSION_STATE_CACHE.clear()
            _m_ve_gemini_common_store.get_dsh_store().reset_for_tests()
            os.environ["VE_GEMINI_OAUTH_TOKENS"] = json.dumps(
                {
                    "access_token": "ya29.file-upload-test-token",
                    "refresh_token": "1//file-upload-refresh",
                    "expiry": time.time() + 3600,
                    "auth_method": "gemini_app",
                    "client_id": GEMINI_APP_CLIENT_ID,
                }
            )
            os.environ["VE_GEMINI_BACKEND"] = "robin"

            # Turn 1 with DSH `[File ...]` handle: uploads, calls ProcessFile, strips handle from UserQuery.f1, attaches UserQuery.f3
            resp_file_t1 = asyncio.run(
                _direct_gemini_chat_response(
                    {"model": "gemini:app/gemini-4-argon-high"},
                    [{"role": "user", "content": dsh_file_user_msg}],
                    stream_mode=False,
                )
            )
            assert resp_file_t1.status_code == 200
            body_t1 = json.loads(bytes(resp_file_t1.body).decode("utf-8"))
            assert "示例文档" in body_t1["choices"][0]["message"]["content"]
            assert up_events == [
                f"UploadStart:application/pdf:{len(pdf_bytes)}",
                f"UploadFinalize:{len(pdf_bytes)}",
                f"ProcessFile:{expected_blob_id}:application/pdf:sample_doc.pdf",
                f"ProcessQuery:{human_q}:atts=1",
            ]
            assert pq_captured_queries == [(human_q, human_q)]
            assert pq_captured_attachments == [
                {
                    "blob_id": expected_blob_id,
                    "file_type": 11,
                    "mime_type": "application/pdf",
                    "storage_type": 1,
                    "cache_key": expected_cache_key,
                    "file_name": "sample_doc.pdf",
                }
            ]

            # Turn 2 text follow-up on the same conversation must NOT re-attach Turn 1's file
            up_events.clear()
            pq_captured_queries.clear()
            resp_file_t2 = asyncio.run(
                _direct_gemini_chat_response(
                    {"model": "gemini:app/gemini-4-argon-high"},
                    [
                        {"role": "user", "content": dsh_file_user_msg},
                        {
                            "role": "assistant",
                            "content": "我能看到这份示例文档。",
                        },
                        {"role": "user", "content": "请总结第一部分"},
                    ],
                    stream_mode=False,
                )
            )
            assert resp_file_t2.status_code == 200
            assert up_events == ["ProcessQuery:请总结第一部分:atts=0"]
            assert pq_captured_attachments == []

            # Second Turn-1 session sending the same PDF file hits SHA-256 cache (no duplicate UploadStart/Finalize/ProcessFile)
            up_events.clear()
            resp_file_cached = asyncio.run(
                _direct_gemini_chat_response(
                    {"model": "gemini:app/gemini-4-argon-high"},
                    [
                        {
                            "role": "user",
                            "content": f"{dsh_handle_prefix}再看下第二部分",
                        }
                    ],
                    stream_mode=False,
                )
            )
            assert resp_file_cached.status_code == 200
            assert up_events == ["ProcessQuery:再看下第二部分:atts=1"]
            assert len(pq_captured_attachments) == 1
            assert pq_captured_attachments[0]["blob_id"] == expected_blob_id
            assert pq_captured_attachments[0]["cache_key"] == expected_cache_key

            # Multimodal image turn with VEH `Image "<name>" (sha256:...)` text handle + `image_url` data URI:
            # strips the `Image "..."` metadata text from `UserQuery.f1` & `[1007].1`, preserves original filename `"sample_schedule.png"`,
            # and encodes `UserQuery.f3.f1.f2 = 1` (`FILE_TYPE_IMAGE`).
            up_events.clear()
            pq_captured_queries.clear()
            pq_captured_attachments.clear()
            img_b64 = base64.b64encode(img_bytes).decode("ascii")
            resp_img_t1 = asyncio.run(
                _direct_gemini_chat_response(
                    {"model": "gemini:app/gemini-4-argon-high"},
                    [
                        {
                            "role": "user",
                            "content": [
                                {
                                    "type": "text",
                                    "text": f"{dsh_img_handle}\n{img_human_q}",
                                },
                                {
                                    "type": "image_url",
                                    "image_url": {
                                        "url": f"data:image/webp;base64,{img_b64}"
                                    },
                                },
                            ],
                        }
                    ],
                    stream_mode=False,
                )
            )
            assert resp_img_t1.status_code == 200
            assert up_events == [
                f"UploadStart:image/webp:{len(img_bytes)}",
                f"UploadFinalize:{len(img_bytes)}",
                f"ProcessFile:{expected_blob_id}:image/webp:sample_schedule.png",
                f"ProcessQuery:{img_human_q}:atts=1",
            ]
            assert pq_captured_queries == [(img_human_q, img_human_q)]
            assert pq_captured_attachments == [
                {
                    "blob_id": expected_blob_id,
                    "file_type": 1,
                    "mime_type": "image/webp",
                    "storage_type": 1,
                    "cache_key": expected_cache_key,
                    "file_name": "sample_schedule.png",
                }
            ]
        finally:
            cast(Any, aiohttp.ClientSession).post = orig_post_f
            cast(Any, aiohttp.ClientSession).put = orig_put_f
            if old_oauth_f is None:
                os.environ.pop("VE_GEMINI_OAUTH_TOKENS", None)
            else:
                os.environ["VE_GEMINI_OAUTH_TOKENS"] = old_oauth_f
            if old_backend_f is None:
                os.environ.pop("VE_GEMINI_BACKEND", None)
            else:
                os.environ["VE_GEMINI_BACKEND"] = old_backend_f


@selftest(domain="gemini.robin", inline=True)
def test_robin_unplanned_eof_resume_fork_account_and_cache_usage():
    """Verify ListConversationTurns wire format, resumeTurn already-finished recovery, dangling tool turn recovery, cross-account turn sync, fork context recalculation, and cached_tokens reporting."""
    # 1. `ListConversationTurns` request/response wire layout (`{1: c_, 2: limit, 4: {1: 1}, 6: req_meta}`
    #    and `fno == 1` turn entry with `t.1 {1: c_, 2: r_}` and `t.4 ModelTurn {1: ModelResponse, 5: repeated TurnStep}`)
    req_frame = _robin_build_list_turns_frame(
        "c_wire_conv", device_id="DEV-1", limit=50
    )
    req_fields = list(_pb_iter_fields(req_frame))
    assert (1, 2, b"c_wire_conv") in req_fields
    assert (2, 0, 50) in req_fields
    assert any(fno == 4 and wtype == 2 for fno, wtype, _ in req_fields)
    assert any(fno == 6 and wtype == 2 for fno, wtype, _ in req_fields)

    step1_raw = _pb_bytes_field(
        13, _pb_bytes_field(4, "第一条思考状态".encode("utf-8"))
    )
    step2_raw = _pb_bytes_field(
        13, _pb_bytes_field(4, "第二条思考状态".encode("utf-8"))
    )
    model_resp_pb = (
        _pb_bytes_field(1, "rc_wire_99")
        + _pb_bytes_field(2, _pb_bytes_field(1, "最终完整答复内容。".encode("utf-8")))
        + _pb_varint_field(19, 2)
    )
    model_turn_pb = (
        _pb_bytes_field(1, model_resp_pb)
        + _pb_bytes_field(5, step1_raw)
        + _pb_bytes_field(5, step2_raw)
    )
    turn_entry_pb = _pb_bytes_field(
        1, _pb_bytes_field(1, "c_wire_conv") + _pb_bytes_field(2, "r_wire_99")
    ) + _pb_bytes_field(4, model_turn_pb)
    resp_frame = _robin_pack_grpc_frames([_pb_bytes_field(1, turn_entry_pb)])
    parsed_turns = _robin_parse_conversation_turns(resp_frame)
    assert len(parsed_turns) == 1
    assert parsed_turns[0]["conversation_id"] == "c_wire_conv"
    assert parsed_turns[0]["request_id"] == "r_wire_99"
    assert parsed_turns[0]["response_id"] == "rc_wire_99"
    assert parsed_turns[0]["answer_text"] == "最终完整答复内容。"
    assert parsed_turns[0]["is_completed"] is True
    assert len(parsed_turns[0]["history_states_raw"]) == 2

    # 2. When `resumeTurn` fails with `Requested turn to resume (...) is no longer in progress`
    #    after an unplanned 180s segment EOF, `_pq_driver_loop` and `_robin_gen` reconcile via
    #    `ListConversationTurns`, commit the turn parent, and never send `AbortGeneration`.
    abort_calls: list[tuple[str, str]] = []
    orig_abort = _ve_get_global("_robin_send_abort_generation")

    async def _spy_abort(
        session: Any,
        access_token: str,
        conv_id: str,
        req_id: str,
        **kwargs: Any,
    ) -> bool:
        abort_calls.append((conv_id, req_id))
        return True

    class _FakeSession:
        closed = False

        async def post(self, url: str, data: bytes = b"", headers: Any = None) -> Any:
            assert url == GEMINI_ROBIN_LIST_TURNS_URL

            class _Resp:
                status = 200

                async def read(self) -> bytes:
                    return resp_frame

                def release(self) -> None:
                    pass

            return _Resp()

        async def close(self) -> None:
            self.closed = True

    class _ResumeFinishedIter:
        def __init__(self) -> None:
            self.step = 0

        def __aiter__(self) -> "_ResumeFinishedIter":
            return self

        async def __anext__(self) -> bytes:
            self.step += 1
            if self.step == 1:
                inner_cand = _pb_bytes_field(1, "rc_wire_99") + _pb_bytes_field(
                    2, _pb_bytes_field(1, "最终完整".encode("utf-8"))
                )
                inner_1003_1 = (
                    _pb_bytes_field(
                        2,
                        _pb_bytes_field(1, "c_wire_conv")
                        + _pb_bytes_field(2, "r_wire_99"),
                    )
                    + _pb_bytes_field(6, step1_raw)
                    + _pb_bytes_field(1, inner_cand)
                )
                return _robin_pack_grpc_frames(
                    [_pb_bytes_field(1003, _pb_bytes_field(1, inner_1003_1))]
                )
            raise GeminiStreamError(
                "com.google.assistant.boq.bard.application.utils.BardStatusException: "
                "Requested turn to resume (r_wire_99) is no longer in progress."
            )

    class _DummyResp:
        def __init__(self) -> None:
            self.status = 200
            self.headers: dict[str, str] = {}
            self.keep_open = False

        def release(self) -> None:
            pass

    _m_ve_gemini_common_store.get_dsh_store().reset_for_tests()
    with _ROBIN_SESSION_STATE_LOCK:
        _ROBIN_SESSION_STATE_CACHE.clear()
    with _m_ve_gemini_robin_state._ROBIN_PARKED_STREAMS_LOCK:
        _m_ve_gemini_robin_state._ROBIN_PARKED_STREAMS.clear()

    fake_cred_a = GeminiOAuthCredential(
        credential_id="cred_a",
        access_token="tok_cred_a",
        refresh_token="ref_cred_a",
        client_id="cid_a",
        client_secret="sec_a",
        expiry=time.time() + 3600,
        auth_method="gemini_app",
    )
    fake_cred_b = GeminiOAuthCredential(
        credential_id="cred_b",
        access_token="tok_cred_b",
        refresh_token="ref_cred_b",
        client_id="cid_b",
        client_secret="sec_b",
        expiry=time.time() + 3600,
        auth_method="gemini_app",
    )
    client = GeminiHTTPClient([fake_cred_a], backend=GEMINI_BACKEND_ROBIN)
    spec = GeminiModelSpec.from_public_id("gemini:app/gemini-4-argon-high")
    msgs_t1 = [{"role": "user", "content": "请总结修改内容"}]
    base_t1 = _gemini_base_payload(
        spec,
        {"model": spec.public_id, "stream": True},
        msgs_t1,
        credential_id=fake_cred_a.credential_id,
    )

    async def _fake_open_stream(
        _spec: GeminiModelSpec, _payload: dict[str, Any]
    ) -> tuple[_GeminiOpenedStream | None, Response | None]:
        return (
            _GeminiOpenedStream(
                session=cast(Any, _FakeSession()),
                response=_DummyResp(),
                backend=GEMINI_BACKEND_ROBIN,
                prefetched_chunks=[],
                iterator=_ResumeFinishedIter(),
                credential_id=fake_cred_a.credential_id,
                access_token="tok_cred_a",
                device_id="DEV-1",
            ),
            None,
        )

    client._open_stream = _fake_open_stream  # type: ignore[method-assign]
    _ve_patch_global("_robin_send_abort_generation", _spy_abort)
    try:

        async def _consume_t1() -> list[dict[str, Any]]:
            gen, err = await client.chat_stream(spec, base_t1, msgs_t1)
            assert err is None and gen is not None
            chunks: list[dict[str, Any]] = []
            async for raw in gen:
                for line in raw.decode("utf-8").splitlines():
                    if line.startswith("data:") and line[5:].strip() != "[DONE]":
                        chunks.append(json.loads(line[5:].strip()))
            return chunks

        t1_chunks = asyncio.run(_consume_t1())
    finally:
        _ve_patch_global("_robin_send_abort_generation", orig_abort)

    assert abort_calls == [], f"unexpected AbortGeneration calls: {abort_calls}"
    full_content = "".join(
        (c.get("choices") or [{}])[0].get("delta", {}).get("content") or ""
        for c in t1_chunks
        if c.get("choices")
    )
    assert full_content == "最终完整答复内容。"
    usage_chunks = [c["usage"] for c in t1_chunks if isinstance(c.get("usage"), dict)]
    assert len(usage_chunks) == 1
    assert usage_chunks[0]["prompt_tokens_details"] == {"cached_tokens": 0}

    # Verify Turn 1 committed `(c_wire_conv, r_wire_99, rc_wire_99)` and `synced_turn_count == 2`
    cont_after_t1, _, _ = _robin_lookup_continuation(
        str(base_t1["_ve_session_id"]),
        [
            *msgs_t1,
            {"role": "assistant", "content": "最终完整答复内容。"},
            {"role": "user", "content": "第二轮提问"},
        ],
        credential_id=fake_cred_a.credential_id,
    )
    assert cont_after_t1 is not None
    assert cont_after_t1.conversation_id == "c_wire_conv"
    assert cont_after_t1.parent_request_id == "r_wire_99"
    assert cont_after_t1.parent_response_id == "rc_wire_99"
    assert cont_after_t1.synced_turn_count == 2

    # 3. Dangling `assistant(tool_calls) + tool(result)` from an interrupted step followed by a new
    #    human `role == "user"` question must NOT return `409 continuation_stream_missing` or `409 tool_result_unmatched`.
    dangling_msgs = [
        {"role": "user", "content": "请总结修改内容"},
        {"role": "assistant", "content": "最终完整答复内容。"},
        {"role": "user", "content": "修改文件"},
        {
            "role": "assistant",
            "content": "",
            "tool_calls": [
                {
                    "id": "call_dangling_edit_1",
                    "type": "function",
                    "function": {
                        "name": "edit",
                        "arguments": '{"file_path":"a.py","old_string":"1","new_string":"2"}',
                    },
                }
            ],
        },
        {
            "role": "tool",
            "tool_call_id": "call_dangling_edit_1",
            "name": "edit",
            "content": "Updated a.py",
        },
        {"role": "user", "content": "查下刚才这轮为什么断了"},
    ]
    opened_pq_calls: list[dict[str, Any]] = []

    class _SimpleDoneIter:
        def __init__(self) -> None:
            self.done = False

        def __aiter__(self) -> "_SimpleDoneIter":
            return self

        async def __anext__(self) -> bytes:
            if self.done:
                raise StopAsyncIteration
            self.done = True
            inner_cand = (
                _pb_bytes_field(1, "rc_turn2_ok")
                + _pb_bytes_field(
                    2, _pb_bytes_field(1, "已恢复正常对话。".encode("utf-8"))
                )
                + _pb_varint_field(19, 2)
            )
            inner_1003_1 = _pb_bytes_field(
                2,
                _pb_bytes_field(1, "c_wire_conv") + _pb_bytes_field(2, "r_turn2_ok"),
            ) + _pb_bytes_field(1, inner_cand)
            return _robin_pack_grpc_frames(
                [
                    _pb_bytes_field(
                        1003,
                        _pb_bytes_field(1, inner_1003_1) + _pb_varint_field(2, 1),
                    )
                ]
            )

    async def _fake_open_stream_t2(
        _spec: GeminiModelSpec, payload: dict[str, Any]
    ) -> tuple[_GeminiOpenedStream | None, Response | None]:
        opened_pq_calls.append(dict(payload))
        return (
            _GeminiOpenedStream(
                session=cast(Any, _FakeSession()),
                response=_DummyResp(),
                backend=GEMINI_BACKEND_ROBIN,
                prefetched_chunks=[],
                iterator=_SimpleDoneIter(),
                credential_id=fake_cred_a.credential_id,
                access_token="tok_cred_a",
                device_id="DEV-1",
            ),
            None,
        )

    client._open_stream = _fake_open_stream_t2  # type: ignore[method-assign]
    # Also verify that if a Robin tool continuation step `[assistant(tool_calls), tool]` was processed first
    # and then interrupted before the model answered, a subsequent human message is still extracted as `_ve_query_text`
    # (never swallowed as a mid-turn notice or replaced by the interrupted turn's user message).
    _ROBIN_TOOL_HOP_USER_COUNTS.clear()
    _ = _robin_identify_mid_turn_user_indices(dangling_msgs[:-1])
    base_after_recorded_hop = _gemini_base_payload(
        spec,
        {"model": spec.public_id, "stream": True},
        dangling_msgs,
        credential_id=fake_cred_a.credential_id,
    )
    assert base_after_recorded_hop["_ve_query_text"] == "查下刚才这轮为什么断了"

    _ROBIN_TOOL_HOP_USER_COUNTS.clear()
    base_dangling = _gemini_base_payload(
        spec,
        {"model": spec.public_id, "stream": True},
        dangling_msgs,
        credential_id=fake_cred_a.credential_id,
    )

    async def _consume_dangling() -> list[dict[str, Any]]:
        gen, err = await client.chat_stream(spec, base_dangling, dangling_msgs)
        assert err is None and gen is not None, f"expected stream, got err={err}"
        chunks: list[dict[str, Any]] = []
        async for raw in gen:
            for line in raw.decode("utf-8").splitlines():
                if line.startswith("data:") and line[5:].strip() != "[DONE]":
                    chunks.append(json.loads(line[5:].strip()))
        return chunks

    dangling_chunks = asyncio.run(_consume_dangling())
    assert len(opened_pq_calls) == 1
    assert opened_pq_calls[0]["_ve_robin_conv_id"] == "c_wire_conv"
    assert opened_pq_calls[0]["_ve_query_text"] == "查下刚才这轮为什么断了"
    dangling_usage = next(
        c["usage"] for c in dangling_chunks if isinstance(c.get("usage"), dict)
    )
    # Continuing an existing remote conversation must report positive `cached_tokens`
    assert dangling_usage["prompt_tokens_details"]["cached_tokens"] > 0

    # Verify `_build_command_status_frame` extracts non-zero exit code from DSH `job_output`
    # (`[status: completed, exit code: 1]`) and preserves the tail traceback when truncating long output.
    bg_fail_ledger = _RobinToolLedger(
        run_id="run_bg_exit1",
        connected_folders=[_SELFTEST_WORKSPACE],
        dsh_sandbox_mode="workspace-write",
        dsh_approval_policy="ask",
    )
    bg_fail_inv = _RobinToolInvocation(
        invocation_id="inv_bg_exit1",
        run_id="run_bg_exit1",
        wire_call_id="call_bg_1",
        wire_call_id_present=True,
        public_tool_call_id="call_bg_1",
        orig_call_name="run_command",
        dsh_tool_name="bash",
        orig_args={"CommandLine": "uv run main --self-test"},
        adapted_args={"command": "uv run main --self-test"},
        status="REPORTED",
        bg_command_id="bash-1",
        bg_job_id="bash-1",
        result_str=("PASS_LINE_0123456789\n" * 600)
        + "Traceback (most recent call last):\nAssertionError: self-test failed\n[status: completed, exit code: 1]",
    )
    bg_done_frame = bg_fail_ledger._build_command_status_frame(
        bg_fail_inv,
        call_id="call_status_1",
        call_id_present=True,
        call_name="command_status",
        max_output_chars=8000,
        done=True,
    )
    assert b"AssertionError: self-test failed" in bg_done_frame
    assert b"[status: completed, exit code: 1]" in bg_done_frame
    assert b"\n\tnew_value\x12\x0c\n\n\x1a\x08exit_code" not in bg_done_frame or (
        b"exit_code" in bg_done_frame and b"\x1a\x011" in bg_done_frame
    )

    # Verify `ensure_access_token` on a `gemini_app` credential retries `GEMINI_APP_CLIENT_ID` on a transient
    # timeout instead of falling back to incompatible OAuth client IDs (`unauthorized_client`).
    oauth_posted_client_ids: list[str] = []

    class _FakeOAuthResp:
        def __init__(self, status: int, body: dict[str, Any]) -> None:
            self.status = status
            self._raw = json.dumps(body).encode("utf-8")

        async def __aenter__(self) -> "_FakeOAuthResp":
            return self

        async def __aexit__(self, *_: Any) -> None:
            return None

        async def read(self) -> bytes:
            return self._raw

    class _FakeOAuthSession:
        def post(
            self, _url: str, data: dict[str, str] | None = None, **_: Any
        ) -> _FakeOAuthResp:
            cid = str((data or {}).get("client_id") or "")
            oauth_posted_client_ids.append(cid)
            if len(oauth_posted_client_ids) == 1:
                raise asyncio.TimeoutError("simulated transient OAuth timeout")
            if cid != GEMINI_APP_CLIENT_ID:
                return _FakeOAuthResp(
                    401,
                    {
                        "error": "unauthorized_client",
                        "error_description": "Unauthorized",
                    },
                )
            return _FakeOAuthResp(
                200,
                {"access_token": "ya29.refreshed_after_timeout", "expires_in": 3600},
            )

    expired_app_cred = GeminiOAuthCredential(
        credential_id="cred_app_timeout_retry",
        access_token="ya29.expired",
        refresh_token="1//refresh_app_bound",
        client_id=GEMINI_APP_CLIENT_ID,
        client_secret=GEMINI_APP_CLIENT_SECRET,
        expiry=time.time() - 10,
        auth_method="gemini_app",
        source_path="env:test_app_timeout",
    )
    refreshed_tok = asyncio.run(
        client.ensure_access_token(
            cast(Any, _FakeOAuthSession()), expired_app_cred, force_refresh=True
        )
    )
    assert refreshed_tok == "ya29.refreshed_after_timeout"
    assert oauth_posted_client_ids == [GEMINI_APP_CLIENT_ID, GEMINI_APP_CLIENT_ID]

    # 4. Account switching (Account A -> Account B -> Account A) & Fork context recalculation:
    #    - Switching to Account B never raises `gemini_account_isolation_error` (409);
    #    - Rebuilding a forked/switched session at `conv_base_msg_idx > 0` excludes pre-rebuild
    #      raw `role == "tool"` outputs from `prompt_tokens` so DSH's context-used meter resets;
    #    - Switching back to Account A after running Turn 2 on Account B automatically includes
    #      the missing Turn 2 (`User: ... / Assistant: ...`) in Account A's `query_text` via `synced_turn_count`;
    #    - Branching from an earlier turn (history divergence) opens a fresh conversation instead of
    #      appending to a later turn's parent.
    huge_old_tool_output = "OLD_TOOL_LINE_0123456789\n" * 4000  # ~100k chars
    forked_switch_msgs = [
        {"role": "user", "content": "请总结修改内容"},
        {
            "role": "assistant",
            "content": "",
            "tool_calls": [
                {
                    "id": "call_old_heavy",
                    "type": "function",
                    "function": {"name": "read", "arguments": '{"file_path":"big.py"}'},
                }
            ],
        },
        {
            "role": "tool",
            "tool_call_id": "call_old_heavy",
            "name": "read",
            "content": huge_old_tool_output,
        },
        {"role": "assistant", "content": "最终完整答复内容。"},
        {"role": "user", "content": "在账号 B 上继续第二轮开发"},
    ]
    _m_ve_gemini_common_store.get_dsh_store().reset_for_tests()
    with _ROBIN_SESSION_STATE_LOCK:
        _ROBIN_SESSION_STATE_CACHE.clear()
    _robin_store_continuation(
        "",
        forked_switch_msgs[:3],
        "c_wire_conv",
        "r_wire_99",
        "rc_wire_99",
        credential_id=fake_cred_a.credential_id,
        first_assistant_override="最终完整答复内容。",
        binding_state="committed",
        committed_answer="最终完整答复内容。",
        conv_base_msg_idx=0,
    )
    base_b = _gemini_base_payload(
        spec,
        {"model": spec.public_id, "stream": True},
        forked_switch_msgs,
        credential_id=fake_cred_b.credential_id,
    )
    assert "_ve_robin_cred_id" not in base_b
    assert base_b.get("_ve_robin_conv_id", "") == ""
    assert int(base_b.get("_ve_conv_base_msg_idx") or 0) == 4
    assert (
        base_b["_ve_query_text"]
        == "User: 请总结修改内容\n\nAssistant: 最终完整答复内容。\n\n在账号 B 上继续第二轮开发"
    )
    # Verify `prompt_tokens` after fork/rebuild excludes `huge_old_tool_output` (~25k tokens)
    rebuilt_p_tok, rebuilt_c_tok = _robin_estimate_session_usage(
        forked_switch_msgs,
        str(base_b.get("_ve_robin_prompt_context") or ""),
        str(base_b.get("_ve_query_text") or ""),
        has_remote_parent=False,
        is_tool_continuation=False,
        conv_base_msg_idx=int(base_b["_ve_conv_base_msg_idx"]),
    )
    assert rebuilt_p_tok < 200, (
        f"expected reset prompt_tokens < 200, got {rebuilt_p_tok}"
    )
    assert rebuilt_c_tok == 0

    # Commit Turn 2 on Account B (`c_acc_b`) with its own heavy tool output (~12k tokens)
    huge_b_tool_output = (
        "ACCT_B_TOOL_LINE_0123456\n" * 1920
    )  # ~48k chars -> ~12k tokens
    turn2_b_msgs = [
        *forked_switch_msgs,
        {
            "role": "assistant",
            "content": "",
            "tool_calls": [
                {
                    "id": "call_b_heavy",
                    "type": "function",
                    "function": {
                        "name": "read",
                        "arguments": '{"file_path":"other.py"}',
                    },
                }
            ],
        },
        {
            "role": "tool",
            "tool_call_id": "call_b_heavy",
            "name": "read",
            "content": huge_b_tool_output,
        },
    ]
    _robin_store_continuation(
        str(base_b["_ve_session_id"]),
        turn2_b_msgs,
        "c_acc_b",
        "r_b_2",
        "rc_b_2",
        credential_id=fake_cred_b.credential_id,
        binding_state="committed",
        committed_answer="账号 B 第二轮已完成。",
        conv_base_msg_idx=int(base_b["_ve_conv_base_msg_idx"]),
    )

    # Now switch BACK to Account A on Turn 3: Account A (`c_wire_conv`) was at `synced_turn_count == 2`
    # (only Turn 1, where `huge_old_tool_output` ~25k tokens was executed on `c_wire_conv`), so:
    # 1. `_gemini_base_payload` must reuse `c_wire_conv` with `conv_base_msg_idx == 0` (NOT overwritten to 8!);
    # 2. `_ve_query_text` must include the missing Turn 2 (`在账号 B 上继续第二轮开发` + `账号 B 第二轮已完成。`);
    # 3. `back_a_p_tok` must preserve Account A's old session context (~25k tokens) + bridged Turn 2 plain text
    #    + Turn 3 query, while excluding Account B's `huge_b_tool_output` (~12k tokens)!
    switch_back_a_msgs = [
        *turn2_b_msgs,
        {"role": "assistant", "content": "账号 B 第二轮已完成。"},
        {"role": "user", "content": "切回账号 A 执行第三轮"},
    ]
    base_back_a = _gemini_base_payload(
        spec,
        {"model": spec.public_id, "stream": True},
        switch_back_a_msgs,
        credential_id=fake_cred_a.credential_id,
    )
    assert base_back_a.get("_ve_robin_conv_id") == "c_wire_conv"
    assert base_back_a.get("_ve_robin_parent_req_id") == "r_wire_99"
    assert int(base_back_a.get("_ve_conv_base_msg_idx") or 0) == 0
    assert int(base_back_a.get("_ve_synced_turn_count") or 0) == 2
    assert int(base_back_a.get("_ve_base_context_tokens") or 0) > 25000
    assert (
        base_back_a["_ve_query_text"]
        == "User: 在账号 B 上继续第二轮开发\n\nAssistant: 账号 B 第二轮已完成。\n\n切回账号 A 执行第三轮"
    )
    back_a_p_tok, back_a_c_tok = _robin_estimate_session_usage(
        switch_back_a_msgs,
        str(base_back_a.get("_ve_robin_prompt_context") or ""),
        str(base_back_a.get("_ve_query_text") or ""),
        has_remote_parent=True,
        is_tool_continuation=False,
        conv_base_msg_idx=int(base_back_a["_ve_conv_base_msg_idx"]),
        synced_turn_count=int(base_back_a.get("_ve_synced_turn_count") or 0),
        base_context_tokens=int(base_back_a.get("_ve_base_context_tokens") or 0),
    )
    assert 25000 < back_a_p_tok < 26000, (
        f"expected Account A old session (~25k) + bridged Turn 2 text, got {back_a_p_tok}"
    )
    assert back_a_c_tok > 25000

    # Commit Turn 3 on Account A (`c_wire_conv`), then switch BACK to Account B (`c_acc_b`) on Turn 4:
    # Account B (`c_acc_b`) must preserve its own old session context (~12k tokens from Turn 2) + bridged Turn 3
    # plain text + Turn 4 query, while excluding Account A's ~25k Turn 1 tool output!
    _robin_store_continuation(
        str(base_back_a["_ve_session_id"]),
        switch_back_a_msgs,
        "c_wire_conv",
        "r_a_3",
        "rc_a_3",
        credential_id=fake_cred_a.credential_id,
        binding_state="committed",
        committed_answer="账号 A 第三轮已完成。",
        conv_base_msg_idx=int(base_back_a["_ve_conv_base_msg_idx"]),
    )
    switch_back_b_msgs = [
        *switch_back_a_msgs,
        {"role": "assistant", "content": "账号 A 第三轮已完成。"},
        {"role": "user", "content": "再次切回账号 B 执行第四轮"},
    ]
    base_back_b = _gemini_base_payload(
        spec,
        {"model": spec.public_id, "stream": True},
        switch_back_b_msgs,
        credential_id=fake_cred_b.credential_id,
    )
    assert base_back_b.get("_ve_robin_conv_id") == "c_acc_b"
    assert int(base_back_b.get("_ve_conv_base_msg_idx") or 0) == 4
    assert int(base_back_b.get("_ve_synced_turn_count") or 0) == 4
    assert 12000 < int(base_back_b.get("_ve_base_context_tokens") or 0) < 13000
    back_b_p_tok, back_b_c_tok = _robin_estimate_session_usage(
        switch_back_b_msgs,
        str(base_back_b.get("_ve_robin_prompt_context") or ""),
        str(base_back_b.get("_ve_query_text") or ""),
        has_remote_parent=True,
        is_tool_continuation=False,
        conv_base_msg_idx=int(base_back_b["_ve_conv_base_msg_idx"]),
        synced_turn_count=int(base_back_b.get("_ve_synced_turn_count") or 0),
        base_context_tokens=int(base_back_b.get("_ve_base_context_tokens") or 0),
    )
    assert 12000 < back_b_p_tok < 13000, (
        f"expected Account B old session (~12k) + bridged Turn 3 text, got {back_b_p_tok}"
    )
    assert back_b_c_tok > 12000

    # Verify ERT-aligned tool output estimation and prune invariance:
    # - `bash` output is capped at `GEMINI_ROBIN_COMMAND_OUTPUT_MAX_CHARS` (10,000 chars -> 2,500 tokens);
    # - DSH mid-turn `compaction/prune` (`[... tool result middle pruned ...]`) on an already-sent tool call
    #   retains the recorded `_ROBIN_SENT_TOOL_TOKENS` count, while an unrecorded `read` containing that literal
    #   string in source code is NOT falsely inflated to 30,000 tokens.
    assert (
        _robin_estimate_ert_tool_output_tokens(
            'marker = "[... tool result middle pruned ...]"', "read"
        )
        < 50
    )
    _robin_record_sent_tool_tokens("call_bash_ert_1", 2500)
    pruned_step_msgs = [
        {"role": "user", "content": "排查日志"},
        {
            "role": "assistant",
            "content": "",
            "reasoning_content": "先运行脚本检查状态。" * 40,
            "tool_calls": [
                {
                    "id": "call_bash_ert_1",
                    "type": "function",
                    "function": {"name": "bash", "arguments": '{"command":"ls"}'},
                }
            ],
        },
        {
            "role": "tool",
            "tool_call_id": "call_bash_ert_1",
            "name": "bash",
            "content": "head\n\n[... tool result middle pruned ...]\n\ntail",
        },
    ]
    pruned_p_tok, _ = _robin_estimate_session_usage(
        pruned_step_msgs,
        "",
        "排查日志",
        has_remote_parent=True,
        is_tool_continuation=True,
        conv_base_msg_idx=0,
    )
    assert pruned_p_tok >= 2500, (
        f"expected pruned tool output to retain ERT token count >= 2500, got {pruned_p_tok}"
    )

    # Commit Turn 3 on Account A (`synced_turn_count` becomes 6)
    _robin_store_continuation(
        str(base_back_a["_ve_session_id"]),
        switch_back_a_msgs,
        "c_wire_conv",
        "r_a_3",
        "rc_a_3",
        credential_id=fake_cred_a.credential_id,
        binding_state="committed",
        parent_conv_id="c_wire_conv",
        committed_answer="账号 A 第三轮已完成。",
    )

    # Now fork from Turn 1 on Account A while `c_wire_conv` has NOT been compacted (`compacted == False`,
    # `prior_turns` has length 2 < `synced_turn_count == 6`):
    # - Even when `ask_user_question` is in `tools`, an uncompacted fork must NOT pop up `ask_user_question`
    #   (`_ve_fork_prompt_needed` is False/None) and must automatically start a new conversation (`_ve_robin_conv_id == ""`);
    # - It marks the fork under `f"{full_key}::fork::br_<12hex>"` and distinguishes multiple forks (`Fork 1`, `Fork 2`, and `Main`)!
    uncomp_ask_tools = [{"type": "function", "function": {"name": "ask_user_question"}}]
    branched_from_t1_msgs = [
        {"role": "user", "content": "请总结修改内容"},
        {"role": "assistant", "content": "最终完整答复内容。"},
        {"role": "user", "content": "从第一轮分叉出的新方向 A"},
    ]
    base_branched = _gemini_base_payload(
        spec,
        {"model": spec.public_id, "stream": True, "tools": uncomp_ask_tools},
        branched_from_t1_msgs,
        credential_id=fake_cred_a.credential_id,
    )
    assert not base_branched.get("_ve_fork_prompt_needed")
    assert base_branched.get("_ve_robin_conv_id", "") == ""
    fork1_sk = str(base_branched.get("_ve_session_key") or "")
    assert "::fork::br_" in fork1_sk
    assert (
        base_branched["_ve_query_text"]
        == "User: 请总结修改内容\n\nAssistant: 最终完整答复内容。\n\n从第一轮分叉出的新方向 A"
    )
    _robin_store_continuation(
        str(base_branched["_ve_session_id"]),
        branched_from_t1_msgs,
        "c_uncomp_fork_1",
        "r_uf1_1",
        "rc_uf1_1",
        credential_id=fake_cred_a.credential_id,
        binding_state="committed",
        committed_answer="分叉 A 的第二轮回答。",
    )
    # Fork a SECOND time (`Fork 2`) from Turn 1 before compaction: gets a distinct `::fork::br_` key
    branched_from_t1_msgs_b = [
        {"role": "user", "content": "请总结修改内容"},
        {"role": "assistant", "content": "最终完整答复内容。"},
        {"role": "user", "content": "从第一轮分叉出的新方向 B"},
    ]
    base_branched_b = _gemini_base_payload(
        spec,
        {"model": spec.public_id, "stream": True, "tools": uncomp_ask_tools},
        branched_from_t1_msgs_b,
        credential_id=fake_cred_a.credential_id,
    )
    assert not base_branched_b.get("_ve_fork_prompt_needed")
    assert base_branched_b.get("_ve_robin_conv_id", "") == ""
    fork2_sk = str(base_branched_b.get("_ve_session_key") or "")
    assert "::fork::br_" in fork2_sk and fork2_sk != fork1_sk
    _robin_store_continuation(
        str(base_branched_b["_ve_session_id"]),
        branched_from_t1_msgs_b,
        "c_uncomp_fork_2",
        "r_uf2_1",
        "rc_uf2_1",
        credential_id=fake_cred_a.credential_id,
        binding_state="committed",
        committed_answer="分叉 B 的第二轮回答。",
    )
    # Continuing `Fork 1` on Turn 3 resolves `c_uncomp_fork_1` (`fork1_sk`), while `Fork 2` resolves `c_uncomp_fork_2` (`fork2_sk`),
    # and `Main` still resolves `c_wire_conv`!
    fork1_turn3_msgs = [
        *branched_from_t1_msgs,
        {"role": "assistant", "content": "分叉 A 的第二轮回答。"},
        {"role": "user", "content": "继续分叉 A 的第三轮"},
    ]
    base_fork1_t3 = _gemini_base_payload(
        spec,
        {"model": spec.public_id, "stream": True, "tools": uncomp_ask_tools},
        fork1_turn3_msgs,
        credential_id=fake_cred_a.credential_id,
    )
    assert base_fork1_t3.get("_ve_session_key") == fork1_sk
    assert base_fork1_t3.get("_ve_robin_conv_id") == "c_uncomp_fork_1"
    assert base_fork1_t3.get("_ve_robin_parent_req_id") == "r_uf1_1"

    fork2_turn3_msgs = [
        *branched_from_t1_msgs_b,
        {"role": "assistant", "content": "分叉 B 的第二轮回答。"},
        {"role": "user", "content": "继续分叉 B 的第三轮"},
    ]
    base_fork2_t3 = _gemini_base_payload(
        spec,
        {"model": spec.public_id, "stream": True, "tools": uncomp_ask_tools},
        fork2_turn3_msgs,
        credential_id=fake_cred_a.credential_id,
    )
    assert base_fork2_t3.get("_ve_session_key") == fork2_sk
    assert base_fork2_t3.get("_ve_robin_conv_id") == "c_uncomp_fork_2"
    assert base_fork2_t3.get("_ve_robin_parent_req_id") == "r_uf2_1"

    main_turn4_msgs = [
        *switch_back_a_msgs,
        {"role": "assistant", "content": "账号 A 第三轮已完成。"},
        {"role": "user", "content": "主分支继续第四轮"},
    ]
    base_main_t4 = _gemini_base_payload(
        spec,
        {"model": spec.public_id, "stream": True, "tools": uncomp_ask_tools},
        main_turn4_msgs,
        credential_id=fake_cred_a.credential_id,
    )
    assert "::fork::" not in str(base_main_t4.get("_ve_session_key") or "")
    assert base_main_t4.get("_ve_robin_conv_id") == "c_wire_conv"
    assert base_main_t4.get("_ve_robin_parent_req_id") == "r_a_3"

    # 5. DSH mid-turn / multi-turn Compaction Isolation, Post-Compaction New Session, & Pre-Compaction Fork:
    #    - Compaction summary request (`is_compaction_request=True`) strips `tools` and `conv_id`,
    #      flattens the prefix history via `has_remote_parent=False`, and never overwrites the
    #      active session's `(c_, r_, rc_)` parent or evicts its parked stream;
    #    - Mid-turn compaction during an active tool hop still finds and resumes the parked
    #      `_RobinRunActor` via `tail_tool_ids | last_asst_tc_ids` without `409 continuation_stream_missing`;
    #    - Continuing in the compacted session (next user turn after compaction) opens a brand-new
    #      remote conversation (`_ve_robin_conv_id == ""`) using the `<compacted-summary>` checkpoint;
    #    - Forking from the pre-compaction history still resolves `c_wire_conv` without divergence.
    pre_comp_msgs = [
        {
            "role": "user",
            "content": (
                "排查压缩中断与会话恢复问题\n\n"
                'The approval policy changed from "workspace-write" to "danger-full-access" (changed by the user).'
            ),
        },
        {"role": "assistant", "content": "已定位压缩中断根因。"},
        {"role": "user", "content": "继续排查中断问题并修改代码"},
        {
            "role": "assistant",
            "content": "",
            "reasoning_content": "Inspected debug logs and located compaction bug.",
            "tool_calls": [
                {
                    "id": "call_comp_step_70",
                    "type": "function",
                    "function": {
                        "name": "edit",
                        "arguments": '{"file_path":"voice_edge.py","old_string":"a","new_string":"b"}',
                    },
                }
            ],
        },
        {
            "role": "tool",
            "tool_call_id": "call_comp_step_70",
            "name": "edit",
            "content": "Updated voice_edge.py",
        },
    ]
    pre_comp_state = _robin_store_continuation(
        "",
        pre_comp_msgs[:2],
        "c_wire_conv",
        "r_pre_comp",
        "rc_pre_comp",
        credential_id=fake_cred_a.credential_id,
        binding_state="committed",
        parent_conv_id="c_wire_conv",
        committed_answer="已定位压缩中断根因。",
    )
    assert pre_comp_state is not None
    compaction_req_msgs = [
        *pre_comp_msgs,
        {
            "role": "user",
            "content": (
                "You are now acting as a compaction engine for this AI coding assistant. "
                "Condense the conversation ABOVE into a structured checkpoint and generate a "
                "<compacted-summary>...</compacted-summary> block."
            ),
        },
    ]
    base_comp_req = _gemini_base_payload(
        spec,
        {
            "model": spec.public_id,
            "stream": True,
            "tools": [{"type": "function", "function": {"name": "edit"}}],
        },
        compaction_req_msgs,
        credential_id=fake_cred_a.credential_id,
    )
    assert base_comp_req.get("_ve_robin_conv_id", "") == ""
    assert base_comp_req.get("_ve_robin_tools") is None
    comp_q = str(base_comp_req.get("_ve_query_text") or "")
    assert "User: 排查压缩中断与会话恢复问题" in comp_q
    assert "Assistant: 已定位压缩中断根因。" in comp_q
    assert "继续排查中断问题并修改代码" in comp_q
    assert "You are now acting as a compaction engine" in comp_q

    # 5b. Mid-turn compaction when Turn 1 ended with an interrupted tool call (`turn1_completed=False`)
    #     plus coding-agent `system` prompt stripping and keepalive/banner ordering regression check:
    t1_interrupted_comp_msgs = [
        {
            "role": "system",
            "content": "You are an AI coding agent.\n<workspace_instructions>\nAGENTS.md rules...\n</workspace_instructions>",
        },
        {
            "role": "user",
            "content": "第一轮审查长请求：定位 5 个并发与流控制问题",
        },
        {
            "role": "assistant",
            "content": "",
            "reasoning_content": "使用了 gemini-3-pro 模型\n\nChecking files.",
            "tool_calls": [
                {
                    "id": "call_t1_int_01",
                    "type": "function",
                    "function": {
                        "name": "read",
                        "arguments": '{"file_path":"voice_edge.py"}',
                    },
                }
            ],
        },
        {
            "role": "tool",
            "tool_call_id": "call_t1_int_01",
            "name": "read",
            "content": "[error] tool execution failed: stream idle timeout after 300000ms",
        },
        {
            "role": "user",
            "content": (
                "<system-reminder>\nThe following information describes your current session:\n"
                'The approval policy changed from "read-only" to '
                '"danger-full-access" (changed by the user).\n</system-reminder>\n\n'
                "第二轮：继续修复两个仓库的问题"
            ),
        },
        {
            "role": "assistant",
            "content": "已完成第一阶段定位。",
        },
        {
            "role": "user",
            "content": "第三轮：继续执行修改并检查日志",
        },
        {
            "role": "assistant",
            "content": "",
            "reasoning_content": "使用了 gemini-3-pro 模型\n\nRunning grep.",
            "tool_calls": [
                {
                    "id": "call_t3_mid_02",
                    "type": "function",
                    "function": {
                        "name": "grep",
                        "arguments": '{"pattern":"compaction"}',
                    },
                }
            ],
        },
        {
            "role": "tool",
            "tool_call_id": "call_t3_mid_02",
            "name": "grep",
            "content": "Found 4 matches in voice_edge.py",
        },
        {
            "role": "user",
            "content": (
                "You are performing context compaction for an ongoing coding-agent session. "
                "Produce the structured checkpoint inside <compacted-summary>...</compacted-summary>."
            ),
        },
    ]
    _, first_a_t1_int = _dsh_extract_first_turn_identity(t1_interrupted_comp_msgs)
    assert first_a_t1_int == ""
    base_t1_int_comp = _gemini_base_payload(
        spec,
        {
            "model": spec.public_id,
            "stream": True,
            "tools": [{"type": "function", "function": {"name": "read"}}],
        },
        t1_interrupted_comp_msgs,
        credential_id=fake_cred_a.credential_id,
    )
    assert base_t1_int_comp.get("_ve_robin_conv_id", "") == ""
    assert base_t1_int_comp.get("_ve_robin_tools") is None
    assert "workspace_instructions" not in str(
        base_t1_int_comp.get("_ve_robin_prompt_context") or ""
    )
    comp_q_t1_int = str(base_t1_int_comp.get("_ve_query_text") or "")
    assert "User: 第一轮审查长请求：定位 5 个并发与流控制问题" in comp_q_t1_int
    assert "User: 第二轮：继续修复两个仓库的问题" in comp_q_t1_int
    assert "Assistant: 已完成第一阶段定位。" in comp_q_t1_int
    assert "User: 第三轮：继续执行修改并检查日志" in comp_q_t1_int
    assert "You are performing context compaction" in comp_q_t1_int

    # Verify `_GEMINI_ATTRIBUTION_BANNER_RE` + `_GEMINI_PROGRESS_REMINDER_RE` strip both Chinese and English banners and `> ⏳` reminders:
    for banner_line in (
        "使用了 gemini-3-pro (Thinking: High) 模型\n\n",
        "Used 4 Argon model\n\n",
        "Used 4 Hydrogen model\n\n",
    ):
        sample_rc_with_reminder = (
            "\n\n> ⏳ 远端深度思考或重放状态中（已完成 1 次流续接，本轮已运行 14分8秒；脚本保持连接不主动中断，如需停止可随时点击停止按钮）…\n\n"
            f"{banner_line}"
            "\n\n> ⏳ 远端模型仍在处理中（已等待 45s，期间暂无新增状态输出；如需中止可随时点击停止按钮）…\n\n"
            "First real thought block."
        )
        assert _GEMINI_ANY_ATTRIBUTION_BANNER_RE.search(sample_rc_with_reminder)
        cleaned_rc = _GEMINI_PROGRESS_REMINDER_RE.sub(
            "\n\n",
            _GEMINI_ATTRIBUTION_BANNER_RE.sub("", sample_rc_with_reminder),
        ).strip()
        assert cleaned_rc == "First real thought block.", (
            f"Unexpected cleaned_rc for {banner_line!r}: {cleaned_rc!r}"
        )

    # Verify structured PQ fault classification and recovery planning across transient,
    # quota, and already-finished errors, plus Turn-1 interrupted boundary detection:
    sample_dep_rpc_err = (
        "com.google.assistant.boq.bard.application.utils.BardStatusException: Dependency RPC failed "
        "Caused by: com.google.net.rpc3.util.RpcFutureStream$RpcStreamException: "
        "<eye3 title='/InteractionService.CreateInteractionBidiStream, DEADLINE_EXCEEDED'/> "
        "generic::DEADLINE_EXCEEDED: stalled waiting for channel to become reachable"
    )
    f_dep_rpc = _robin_classify_pq_fault(sample_dep_rpc_err)
    assert f_dep_rpc.kind == "TRANSPORT_OR_RPC_TRANSIENT"
    assert _robin_is_transient_pq_stream_error(sample_dep_rpc_err) is True
    p_dep_rpc = _robin_plan_pq_recovery(
        f_dep_rpc,
        _RobinPqRunContext(
            is_cancelled=False,
            has_remote_identity=True,
            run_phase="RUNNING_NO_ANSWER",
            has_committed_answer=False,
            has_pending_tools=False,
            ert_session_complete=False,
            is_h2_resumable=True,
        ),
    )
    assert p_dep_rpc.action == "RESUME_WITH_BACKOFF"
    f_quota_err = _robin_classify_pq_fault(
        "com.google.assistant.boq.bard.application.utils.BardStatusException: Remy quota exhausted"
    )
    assert f_quota_err.kind == "QUOTA_OR_DOWNGRADE"
    assert _robin_is_transient_pq_stream_error(f_quota_err.raw_message) is False
    assert (
        _robin_plan_pq_recovery(
            f_quota_err,
            _RobinPqRunContext(
                is_cancelled=False,
                has_remote_identity=True,
                run_phase="RUNNING_NO_ANSWER",
                has_committed_answer=False,
                has_pending_tools=False,
                ert_session_complete=False,
                is_h2_resumable=True,
            ),
        ).action
        == "FAIL"
    )
    f_turn_done = _robin_classify_pq_fault(
        "Requested turn to resume (r_wire_99) is no longer in progress."
    )
    assert f_turn_done.kind == "TURN_ALREADY_FINISHED"
    assert _robin_is_transient_pq_stream_error(f_turn_done.raw_message) is False
    t1_int_no_time_ctx_msgs = [
        *t1_interrupted_comp_msgs[:3],
        {
            "role": "tool",
            "tool_call_id": "call_t1_int_01",
            "name": "read",
            "content": "The tool call was interrupted after it was recorded; it may or may not have completed.",
        },
        {"role": "user", "content": "第二轮：关闭 time-context 后的直接用户提问"},
        {"role": "assistant", "content": "第二轮回答。"},
    ]
    _, first_a_no_tctx = _dsh_extract_first_turn_identity(t1_int_no_time_ctx_msgs)
    assert first_a_no_tctx == ""

    generated_summary = "Compacted summary of turns 1-2 for session continuity test."
    post_comp_turn_msgs = [
        {
            "role": "user",
            "content": (
                "This is an automatically generated checkpoint condensing an earlier span of the conversation "
                f"to free up context.\n\n<compacted-summary>{generated_summary}</compacted-summary>"
            ),
        },
        {
            "role": "assistant",
            "content": f"<compacted-summary>{generated_summary}</compacted-summary>",
        },
        *pre_comp_msgs[2:],
        {
            "role": "user",
            "content": "在压缩后的会话里继续下一步工作",
        },
    ]
    base_post_comp = _gemini_base_payload(
        spec,
        {"model": spec.public_id, "stream": True},
        post_comp_turn_msgs,
        credential_id=fake_cred_a.credential_id,
    )
    assert base_post_comp.get("_ve_robin_conv_id", "") == ""
    assert f"<compacted-summary>{generated_summary}</compacted-summary>" in str(
        base_post_comp.get("_ve_query_text") or ""
    )
    assert "在压缩后的会话里继续下一步工作" in str(
        base_post_comp.get("_ve_query_text") or ""
    )

    # When `ask_user_question` is declared in `tools`, forking from Turn 1 or from pre-compaction
    # history sets `_ve_fork_prompt_needed = True` so `chat_stream` emits a synthetic `ask_user_question`
    # tool call (`call_ve_fork_*`), and answering it with "新建独立远端会话" vs "继续原远端会话"
    # isolates each branch under `f"{full_key}::fork::{fork_call_id}"` without overwriting `c_wire_conv`!
    ask_user_tool_decl = [
        {"type": "function", "function": {"name": "ask_user_question"}}
    ]
    turn1_fork_msgs = [
        *pre_comp_msgs[:2],
        {"role": "user", "content": "从第一轮分叉测试另一个问题"},
    ]
    base_t1_fork_prompt = _gemini_base_payload(
        spec,
        {"model": spec.public_id, "stream": True, "tools": ask_user_tool_decl},
        turn1_fork_msgs,
        credential_id=fake_cred_a.credential_id,
    )
    assert base_t1_fork_prompt.get("_ve_fork_prompt_needed") is True
    assert base_t1_fork_prompt.get("_ve_fork_candidate_conv_id") == "c_wire_conv"
    assert base_t1_fork_prompt.get("_ve_robin_conv_id", "") == ""

    # User chooses "新建独立远端会话" on the Turn 1 fork (`call_ve_fork_t1new01`):
    turn1_fork_new_msgs = [
        *turn1_fork_msgs,
        {
            "role": "assistant",
            "content": "",
            "tool_calls": [
                {
                    "id": "call_ve_fork_t1new01",
                    "type": "function",
                    "function": {
                        "name": "ask_user_question",
                        "arguments": '{"questions":[{"id":"ve_fork_action"}]}',
                    },
                }
            ],
        },
        {
            "role": "tool",
            "tool_call_id": "call_ve_fork_t1new01",
            "name": "ask_user_question",
            "content": '{"answers":[{"id":"ve_fork_action","selected":["新建独立远端会话"]}]}',
        },
    ]
    base_t1_fork_new = _gemini_base_payload(
        spec,
        {"model": spec.public_id, "stream": True, "tools": ask_user_tool_decl},
        turn1_fork_new_msgs,
        credential_id=fake_cred_a.credential_id,
    )
    assert not base_t1_fork_new.get("_ve_fork_prompt_needed")
    assert base_t1_fork_new.get("_ve_robin_conv_id", "") == ""
    assert "::fork::call_ve_fork_t1new01" in str(
        base_t1_fork_new.get("_ve_session_key") or ""
    )
    _robin_store_continuation(
        str(base_t1_fork_new["_ve_session_id"]),
        turn1_fork_new_msgs,
        "c_turn1_branch",
        "r_t1_fork",
        "rc_t1_fork",
        credential_id=fake_cred_a.credential_id,
        binding_state="committed",
        committed_answer="第一轮分叉的回答",
    )

    # Now fork from pre-compaction history (`pre_comp_msgs`):
    # 1) With `ask_user_question` in `tools`, it prompts the user first (`_ve_fork_prompt_needed=True`),
    #    and when the user selects "继续原远端会话", it resumes `(c_wire_conv, r_pre_comp, rc_pre_comp)`!
    fork_pre_comp_msgs = [
        *pre_comp_msgs,
        {"role": "user", "content": "从压缩前的历史分叉继续"},
    ]
    base_fork_pre_prompt = _gemini_base_payload(
        spec,
        {"model": spec.public_id, "stream": True, "tools": ask_user_tool_decl},
        fork_pre_comp_msgs,
        credential_id=fake_cred_a.credential_id,
    )
    assert base_fork_pre_prompt.get("_ve_fork_prompt_needed") is True
    assert base_fork_pre_prompt.get("_ve_fork_candidate_conv_id") == "c_wire_conv"

    fork_pre_comp_cont_msgs = [
        *fork_pre_comp_msgs,
        {
            "role": "assistant",
            "content": "",
            "tool_calls": [
                {
                    "id": "call_ve_fork_precont01",
                    "type": "function",
                    "function": {
                        "name": "ask_user_question",
                        "arguments": '{"questions":[{"id":"ve_fork_action"}]}',
                    },
                }
            ],
        },
        {
            "role": "tool",
            "tool_call_id": "call_ve_fork_precont01",
            "name": "ask_user_question",
            "content": '{"answers":[{"id":"ve_fork_action","selected":["继续原远端会话"]}]}',
        },
    ]
    base_fork_pre = _gemini_base_payload(
        spec,
        {"model": spec.public_id, "stream": True, "tools": ask_user_tool_decl},
        fork_pre_comp_cont_msgs,
        credential_id=fake_cred_a.credential_id,
    )
    assert not base_fork_pre.get("_ve_fork_prompt_needed")
    assert base_fork_pre.get("_ve_robin_conv_id") == "c_wire_conv"
    assert base_fork_pre.get("_ve_robin_parent_req_id") == "r_pre_comp"
    assert base_fork_pre.get("_ve_robin_parent_resp_id") == "rc_pre_comp"
    assert base_fork_pre.get("_ve_query_text") == "从压缩前的历史分叉继续"
    assert int(base_fork_pre.get("_ve_conv_base_msg_idx") or 0) == 0
    assert (
        int(base_fork_pre.get("_ve_base_context_tokens") or 0)
        == pre_comp_state.context_tokens
    )
    fork_pre_p_tok, _ = _robin_estimate_session_usage(
        fork_pre_comp_cont_msgs,
        str(base_fork_pre.get("_ve_robin_prompt_context") or ""),
        str(base_fork_pre.get("_ve_query_text") or ""),
        has_remote_parent=True,
        is_tool_continuation=False,
        conv_base_msg_idx=int(base_fork_pre.get("_ve_conv_base_msg_idx") or 0),
        synced_turn_count=int(base_fork_pre.get("_ve_synced_turn_count") or 0),
        base_context_tokens=int(base_fork_pre.get("_ve_base_context_tokens") or 0),
    )
    assert fork_pre_p_tok < 300, (
        f"Expected fork continuing old session to recalculate context tokens (< 300), got {fork_pre_p_tok}"
    )

    # Simulate completing a turn on `fork_pre_comp_cont_msgs` (bound to `::fork::call_ve_fork_precont01`),
    # and verify that forking AGAIN from `pre_comp_msgs` STILL finds the root pre-compaction state `(c_wire_conv, r_pre_comp, rc_pre_comp)`!
    fork_pre_comp_settled_msgs = [
        *fork_pre_comp_cont_msgs,
        {"role": "assistant", "content": "压缩前分叉的第三轮回答"},
    ]
    _robin_store_continuation(
        str(base_fork_pre["_ve_session_id"]),
        fork_pre_comp_settled_msgs,
        "c_wire_conv",
        "r_wire_3",
        "rc_wire_3",
        credential_id=fake_cred_a.credential_id,
        binding_state="committed",
        committed_answer="压缩前分叉的第三轮回答",
    )
    # Regression: continuing a subsequent turn on an already-resolved `::fork::call_ve_fork_*` branch
    # after a script update/restart where `synced_turns_hash` drifted (e.g., canonicalization or
    # `search?q=` redirect-stripping rules changed on historical assistant text) must recover the
    # same `explicit_fork_key` branch directly by `(session_key == explicit_fork_key, synced_turn_count == prior_cnt)`
    # instead of falling through to `compacted_cand` and popping up `ask_user_question` again!
    fork_pre_sk = str(base_fork_pre["_ve_session_key"])
    with _ROBIN_SESSION_STATE_LOCK:
        st_fork_pre = _ROBIN_SESSION_STATE_CACHE.get(fork_pre_sk)
        assert st_fork_pre is not None
        st_fork_pre.synced_turns_hash = "00000000deadbeef"
    fork_pre_comp_next_turn_msgs = [
        *fork_pre_comp_settled_msgs,
        {
            "role": "user",
            "content": "在同一分叉会话继续下一轮对话，不应再弹 ask_user_question",
        },
    ]
    base_fork_pre_next = _gemini_base_payload(
        spec,
        {"model": spec.public_id, "stream": True, "tools": ask_user_tool_decl},
        fork_pre_comp_next_turn_msgs,
        credential_id=fake_cred_a.credential_id,
    )
    assert not base_fork_pre_next.get("_ve_fork_prompt_needed"), (
        "Continuing an existing resolved fork branch with same turn count must NOT trigger ask_user_question!"
    )
    assert base_fork_pre_next.get("_ve_robin_conv_id") == "c_wire_conv"
    assert base_fork_pre_next.get("_ve_robin_parent_req_id") == "r_wire_3"
    assert base_fork_pre_next.get("_ve_robin_parent_resp_id") == "rc_wire_3"
    assert base_fork_pre_next.get("_ve_session_key") == fork_pre_sk

    fork_pre_comp_again_msgs = [
        *pre_comp_msgs,
        {"role": "user", "content": "再次从倒数第二轮分叉测试"},
    ]
    base_fork_pre_again = _gemini_base_payload(
        spec,
        {"model": spec.public_id, "stream": True},
        fork_pre_comp_again_msgs,
        credential_id=fake_cred_a.credential_id,
    )
    assert base_fork_pre_again.get("_ve_robin_conv_id") == "c_wire_conv"
    assert base_fork_pre_again.get("_ve_robin_parent_req_id") == "r_pre_comp"
    assert base_fork_pre_again.get("_ve_robin_parent_resp_id") == "rc_pre_comp"
    assert base_fork_pre_again.get("_ve_query_text") == "再次从倒数第二轮分叉测试"

    # Verify `ask_user_question` cancellation (`ASK_CANCELLED` or skipped empty `selected: []`):
    # 1) Immediate cancellation sets `_ve_fork_cancelled=True` (no upstream ProcessQuery opened);
    # 2) Subsequent human turn in the same branch ignores the cancelled `call_ve_fork_*` and re-prompts `ask_user_question`!
    fork_cancelled_msgs = [
        *fork_pre_comp_msgs,
        {
            "role": "assistant",
            "content": "",
            "tool_calls": [
                {
                    "id": "call_ve_fork_cancel01",
                    "type": "function",
                    "function": {
                        "name": "ask_user_question",
                        "arguments": '{"questions":[{"id":"ve_fork_action"}]}',
                    },
                }
            ],
        },
        {
            "role": "tool",
            "tool_call_id": "call_ve_fork_cancel01",
            "name": "ask_user_question",
            "content": "Error: the user cancelled ask_user_question",
        },
    ]
    base_fork_cancelled = _gemini_base_payload(
        spec,
        {"model": spec.public_id, "stream": True, "tools": ask_user_tool_decl},
        fork_cancelled_msgs,
        credential_id=fake_cred_a.credential_id,
    )
    assert base_fork_cancelled.get("_ve_fork_cancelled") is True
    assert not base_fork_cancelled.get("_ve_fork_prompt_needed")
    assert base_fork_cancelled.get("_ve_robin_conv_id", "") == ""

    fork_after_cancel_msgs = [
        *fork_cancelled_msgs,
        {"role": "assistant", "content": _VE_FORK_CANCELLED_REPLY},
        {"role": "user", "content": "取消后重新发送消息应再次弹出选择卡片"},
    ]
    base_fork_reprompt = _gemini_base_payload(
        spec,
        {"model": spec.public_id, "stream": True, "tools": ask_user_tool_decl},
        fork_after_cancel_msgs,
        credential_id=fake_cred_a.credential_id,
    )
    assert base_fork_reprompt.get("_ve_fork_prompt_needed") is True
    assert base_fork_reprompt.get("_ve_fork_candidate_conv_id") == "c_wire_conv"

    # 8. Regression: trailing `http://googleusercontent.com/action_card_content/<id>` in raw `committed_text`
    #    or intermediate assistant prose during tool-calling steps must NOT cause `_robin_session_history_diverged`
    #    to falsely trigger a new conversation on the subsequent user turn.
    card_turn_msgs: list[dict[str, Any]] = [
        {"role": "user", "content": "开始第一轮工具调用"},
        {
            "role": "assistant",
            "content": "正在读取配置...",
            "tool_calls": [
                {
                    "id": "call_card_1",
                    "type": "function",
                    "function": {"name": "read", "arguments": '{"file_path":"a.txt"}'},
                }
            ],
        },
        {"role": "tool", "tool_call_id": "call_card_1", "content": "file-body"},
    ]
    visible_final_reply = "第一轮工具调用已完成，请指示下一步。"
    raw_committed_with_card = (
        f"{visible_final_reply}\n\n"
        "http://googleusercontent.com/action_card_content/000000000000000000001"
    )
    _robin_store_continuation(
        "",
        card_turn_msgs,
        "c_card_continuity",
        "r_card_1",
        "rc_card_1",
        credential_id=fake_cred_a.credential_id,
        first_assistant_override=raw_committed_with_card,
        binding_state="committed",
        committed_answer=raw_committed_with_card,
        conv_base_msg_idx=0,
    )
    next_turn_after_card_msgs: list[dict[str, Any]] = [
        *card_turn_msgs,
        {"role": "assistant", "content": visible_final_reply},
        {"role": "user", "content": "继续第二轮对话，不要新开会话"},
    ]
    base_after_card = _gemini_base_payload(
        spec,
        {"model": spec.public_id, "stream": True},
        next_turn_after_card_msgs,
        credential_id=fake_cred_a.credential_id,
    )
    assert base_after_card.get("_ve_robin_conv_id") == "c_card_continuity"
    assert base_after_card.get("_ve_query_text") == "继续第二轮对话，不要新开会话"

    # 8. `Remy quota exhausted` / `GeminiStreamError` mid-stream handling:
    #    - Must NOT raise an unhandled `GeminiStreamError` out of `_robin_gen` (which would drop the
    #      HTTP stream without `finish_reason` and trigger 5 automatic `TRANSPORT` retries in DSH);
    #    - Must roll back any provisional `parent_req_id` written before the error so the prior
    #      committed parent (`r_card_1` / `rc_card_1`) remains intact;
    #    - Must emit a terminal SSE `data: {"error": {"message": "...Remy quota exhausted...", "type": "gemini_quota_exhausted", "code": "quota_exhausted"}}`
    #      followed by `data: [DONE]` so DSH classifies it as non-retryable `QUOTA` and stops immediately.
    class _QuotaExhaustedIter:
        def __init__(self) -> None:
            self.step = 0

        def __aiter__(self) -> "_QuotaExhaustedIter":
            return self

        async def __anext__(self) -> bytes:
            self.step += 1
            if self.step == 1:
                inner_1003_1 = _pb_bytes_field(
                    2,
                    _pb_bytes_field(1, "c_card_continuity")
                    + _pb_bytes_field(2, "r_quota_fail_99"),
                )
                return _robin_pack_grpc_frames(
                    [_pb_bytes_field(1003, _pb_bytes_field(1, inner_1003_1))]
                )
            raise GeminiStreamError(
                "com.google.assistant.boq.bard.application.utils.BardStatusException: "
                "Remy quota exhausted"
            )

    async def _fake_open_quota_stream(
        _spec: GeminiModelSpec, _payload: dict[str, Any]
    ) -> tuple[_GeminiOpenedStream | None, Response | None]:
        return (
            _GeminiOpenedStream(
                session=cast(Any, _FakeSession()),
                response=_DummyResp(),
                backend=GEMINI_BACKEND_ROBIN,
                prefetched_chunks=[],
                iterator=_QuotaExhaustedIter(),
                credential_id=fake_cred_a.credential_id,
                access_token="tok_cred_a",
                device_id="dev_test_quota",
            ),
            None,
        )

    cast(Any, client)._open_stream = _fake_open_quota_stream

    async def _run_quota_turn() -> list[str]:
        gen_q, err_q = await client.chat_stream(
            spec, dict(base_after_card), next_turn_after_card_msgs
        )
        assert err_q is None and gen_q is not None
        out_q: list[str] = []
        async for raw_b in gen_q:
            out_q.append(raw_b.decode("utf-8", errors="replace"))
        return out_q

    quota_sse_lines = asyncio.run(_run_quota_turn())
    joined_quota_sse = "".join(quota_sse_lines)
    assert '"type": "gemini_quota_exhausted"' in joined_quota_sse
    assert '"code": "quota_exhausted"' in joined_quota_sse
    assert "Remy quota exhausted" in joined_quota_sse
    assert "data: [DONE]" in joined_quota_sse
    # Verify provisional `r_quota_fail_99` was rolled back to committed `r_card_1`:
    base_after_quota_retry = _gemini_base_payload(
        spec,
        {"model": spec.public_id, "stream": True},
        next_turn_after_card_msgs,
        credential_id=fake_cred_a.credential_id,
    )
    assert base_after_quota_retry.get("_ve_robin_conv_id") == "c_card_continuity"
    assert base_after_quota_retry.get("_ve_robin_parent_req_id") == "r_card_1"
    assert base_after_quota_retry.get("_ve_robin_parent_resp_id") == "rc_card_1"

    # 9. Regression: `lmdx_content/<id>` card markers (both `http://` and `https://`) must be stripped
    #    by `_robin_strip_action_card_markers` and `_RobinActionCardFilter` just like `action_card_content/<id>`.
    lmdx_http_url = f"http://{_ROBIN_CARD_HOST}/lmdx_content/000000000000000000002"
    lmdx_https_url = f"https://{_ROBIN_CARD_HOST}/lmdx_content/000000000000000000003"
    stripped_lmdx, had_lmdx = _robin_strip_action_card_markers(
        f"正文内容段落\n\n{lmdx_http_url}\n{lmdx_https_url}"
    )
    assert had_lmdx is True
    assert stripped_lmdx.strip() == "正文内容段落"
    lmdx_filter = _RobinActionCardFilter()
    out_lmdx_1 = lmdx_filter.feed(f"流式正文第一段\n{lmdx_http_url[:18]}")
    out_lmdx_2 = lmdx_filter.feed(f"{lmdx_http_url[18:48]}")
    out_lmdx_3 = lmdx_filter.feed(f"{lmdx_http_url[48:]}\n流式正文第二段")
    out_lmdx_4 = lmdx_filter.flush()
    assert (
        out_lmdx_1 + out_lmdx_2 + out_lmdx_3 + out_lmdx_4
    ) == "流式正文第一段\n\n流式正文第二段"
    assert lmdx_filter.seen is True

    # 10. Regression: trailing post-turn background job completion notice (`background job ... finished ...`)
    #     after a completed assistant turn must:
    #     - Short-circuit in `chat_stream` with an empty `assistant` completion (`finish_reason: "stop"`)
    #       without opening an upstream `ProcessQuery` or creating a `::fork::br_` branch;
    #     - Leave empty assistant stubs (`{"role": "assistant", "content": ""}`) completely invisible to
    #       `_dsh_has_prior_turn`, `_dsh_extract_first_turn_identity`, `_is_gemini_compaction_summary_request`,
    #       `_robin_estimate_session_usage`, `_robin_extract_delta_tool_outputs`, and `_robin_extract_turn_anchors`;
    #     - Allow the subsequent real user turn to continue seamlessly on `c_card_continuity` (`r_card_1`).
    post_turn_notice_msgs: list[dict[str, Any]] = [
        *next_turn_after_card_msgs[:-1],
        {
            "role": "user",
            "content": (
                "background job bash-0001 finished [status: completed, exit code: 0]. "
                "Read its output with job_output."
            ),
        },
    ]
    assert _dsh_has_trailing_post_turn_job_notice_only(post_turn_notice_msgs) is True
    base_notice_only = _gemini_base_payload(
        spec,
        {"model": spec.public_id, "stream": True},
        post_turn_notice_msgs,
        credential_id=fake_cred_a.credential_id,
    )
    assert base_notice_only.get("_ve_post_turn_job_notice_only") is True
    assert "::fork::" not in str(base_notice_only.get("_ve_session_key") or "")
    assert base_notice_only.get("_ve_robin_conv_id") == "c_card_continuity"
    assert base_notice_only.get("_ve_robin_parent_req_id") == "r_card_1"
    assert base_notice_only.get("_ve_query_text") == ""

    async def _run_notice_ack_turn() -> list[str]:
        gen_n, err_n = await client.chat_stream(
            spec, dict(base_notice_only), post_turn_notice_msgs
        )
        assert err_n is None and gen_n is not None
        out_n: list[str] = []
        async for raw_b in gen_n:
            out_n.append(raw_b.decode("utf-8", errors="replace"))
        return out_n

    notice_sse_lines = asyncio.run(_run_notice_ack_turn())
    joined_notice_sse = "".join(notice_sse_lines)
    assert '"finish_reason": "stop"' in joined_notice_sse
    assert "data: [DONE]" in joined_notice_sse

    # After VEH settles the empty assistant stub from the short-circuited notice and the user sends a real follow-up:
    after_notice_stub_msgs: list[dict[str, Any]] = [
        *post_turn_notice_msgs,
        {"role": "assistant", "content": ""},
        {"role": "user", "content": "后台任务通知之后的真正用户追问"},
    ]
    assert _dsh_has_trailing_post_turn_job_notice_only(after_notice_stub_msgs) is False
    base_after_notice_stub = _gemini_base_payload(
        spec,
        {"model": spec.public_id, "stream": True},
        after_notice_stub_msgs,
        credential_id=fake_cred_a.credential_id,
    )
    assert not base_after_notice_stub.get("_ve_post_turn_job_notice_only")
    assert "::fork::" not in str(base_after_notice_stub.get("_ve_session_key") or "")
    assert base_after_notice_stub.get("_ve_robin_conv_id") == "c_card_continuity"
    assert base_after_notice_stub.get("_ve_robin_parent_req_id") == "r_card_1"
    assert base_after_notice_stub.get("_ve_robin_parent_resp_id") == "rc_card_1"
    assert (
        base_after_notice_stub.get("_ve_query_text") == "后台任务通知之后的真正用户追问"
    )

    # Also verify empty assistant stubs do not fool compaction detection or delta tool output extraction:
    comp_after_stub_msgs: list[dict[str, Any]] = [
        *post_turn_notice_msgs,
        {"role": "assistant", "content": ""},
        {
            "role": "user",
            "content": (
                "You are now acting as a compaction engine for this AI coding assistant. "
                "Condense the conversation ABOVE into a structured checkpoint and generate a "
                "<compacted-summary>...</compacted-summary> block."
            ),
        },
    ]
    assert _is_gemini_compaction_summary_request(comp_after_stub_msgs, None) is True
    delta_with_stub_msgs: list[dict[str, Any]] = [
        {"role": "user", "content": "执行工具"},
        {
            "role": "assistant",
            "content": "",
            "tool_calls": [
                {
                    "id": "call_stub_delta_1",
                    "type": "function",
                    "function": {"name": "read", "arguments": '{"file_path":"a.py"}'},
                }
            ],
        },
        {"role": "tool", "tool_call_id": "call_stub_delta_1", "content": "print(1)"},
        {"role": "assistant", "content": ""},
    ]
    extracted_delta_tools = _robin_extract_delta_tool_outputs(delta_with_stub_msgs)
    assert len(extracted_delta_tools) == 1
    assert extracted_delta_tools[0].get("tool_call_id") == "call_stub_delta_1"

    # 11. End-to-End Regression: Multi-hop mid-turn compaction through `_gemini_base_payload` + `client.chat_stream`
    #     must:
    #     - Bind post-compaction in-flight tool continuations (`Hop 1 -> Hop 2`) directly to the parked `_RobinRunActor`
    #       without minting a `<compacted-summary>` session (`boot_*`/`full_*`), without flattening compacted history
    #       into `_ve_query_text`, and while preserving `danger-full-access` / `never` permissions;
    #     - Reset `usage.prompt_tokens` to the post-compaction surface (never adding pre-compaction `base_context_tokens`);
    #     - Advance `parent_request_id` / `parent_response_id` on the pre-compaction root session (`r_turn2_comp_head`
    #       / `rc_turn2_comp_head`) while keeping `compacted=True` when the turn completes, so subsequent forks from
    #       pre-compaction history attach to the true final turn while the next turn in the compacted session starts a
    #       brand-new remote conversation (`_ve_robin_conv_id == ""`).
    pre_comp_state.context_tokens = 140000
    pre_comp_state.compacted = False
    _robin_bind_session_in_cache(pre_comp_state)
    _m_ve_gemini_common_store.get_dsh_store().upsert_session(
        session_key=pre_comp_state.session_key,
        client_session_id=pre_comp_state.client_session_id,
        principal_id=pre_comp_state.principal_id,
        boot_key=pre_comp_state.boot_key,
        full_key=pre_comp_state.full_key,
        conversation_id=pre_comp_state.conversation_id,
        parent_req_id=pre_comp_state.parent_request_id,
        parent_resp_id=pre_comp_state.parent_response_id,
        title=pre_comp_state.title,
        dsh_sandbox_mode=pre_comp_state.dsh_sandbox_mode,
        dsh_approval_policy=pre_comp_state.dsh_approval_policy,
        connected_folders=pre_comp_state.connected_folders,
        active_run_id="",
        owner_epoch=pre_comp_state.owner_epoch,
        binding_state=pre_comp_state.binding_state,
        synced_turn_count=pre_comp_state.synced_turn_count,
        synced_turns_hash=pre_comp_state.synced_turns_hash,
        conv_base_msg_idx=pre_comp_state.conv_base_msg_idx,
        context_tokens=140000,
        compacted=False,
    )
    mid_comp_tools_decl = [
        {"type": "function", "function": {"name": "read"}},
        {"type": "function", "function": {"name": "edit"}},
    ]
    mid_comp_turn2_init_msgs: list[dict[str, Any]] = [
        *pre_comp_msgs[:2],
        {"role": "user", "content": "第二轮触发中途压缩但最终完成的任务"},
    ]
    mid_comp_final_ans = "第二轮在中途压缩后顺利完成的最终回复。"

    def _build_inline_tool_pq_frame(
        conv_id: str,
        req_id: str,
        resp_id: str,
        tool_name: str,
        call_id: str,
        args_dict: dict[str, Any],
    ) -> bytes:
        fc_pb = (
            _pb_bytes_field(1, tool_name)
            + _pb_bytes_field(2, call_id)
            + _pb_bytes_field(3, _pb_encode_struct(args_dict))
        )
        op_pb = _pb_bytes_field(1, f"op_{call_id}") + _pb_bytes_field(
            1082, _pb_bytes_field(1, fc_pb)
        )
        inner_cand = _pb_bytes_field(1, resp_id)
        inner_1003 = _pb_bytes_field(
            2, _pb_bytes_field(1, conv_id) + _pb_bytes_field(2, req_id)
        ) + _pb_bytes_field(1, inner_cand)
        return _robin_pack_grpc_frames(
            [
                _pb_bytes_field(1003, _pb_bytes_field(1, inner_1003)),
                _pb_bytes_field(1011, _pb_bytes_field(1, op_pb)),
            ]
        )

    class _MidCompMultiHopIter:
        def __init__(self) -> None:
            self.q: asyncio.Queue[bytes | None] = asyncio.Queue()
            self.q.put_nowait(
                _build_inline_tool_pq_frame(
                    "c_wire_conv",
                    "r_turn2_comp_head",
                    "rc_turn2_comp_head",
                    "read",
                    "call_mid_comp_hop1",
                    {"file_path": "sample_doc.pdf"},
                )
            )

        def __aiter__(self) -> "_MidCompMultiHopIter":
            return self

        async def __anext__(self) -> bytes:
            item = await self.q.get()
            if item is None:
                raise StopAsyncIteration
            return item

    class _MidCompErtIter:
        def __init__(self) -> None:
            self.q: asyncio.Queue[bytes | None] = asyncio.Queue()

        def __aiter__(self) -> "_MidCompErtIter":
            return self

        async def __anext__(self) -> bytes:
            item = await self.q.get()
            if item is None:
                raise StopAsyncIteration
            return item

    class _MidCompSession:
        closed = False

        async def post(
            self, url: str, data: bytes = b"", headers: Any = None, **kw: Any
        ) -> Any:
            _ = (url, data, headers, kw)

            class _Resp:
                status = 200

                async def read(self) -> bytes:
                    return b""

                def release(self) -> None:
                    pass

            return _Resp()

        async def close(self) -> None:
            self.closed = True

    async def _run_mid_comp_e2e() -> None:
        nonlocal mid_comp_opened_count
        mid_comp_pq_iter = _MidCompMultiHopIter()
        mid_comp_ert_iter = _MidCompErtIter()

        class _MidCompErtRespLocal:
            def __init__(self) -> None:
                self.status = 200
                self.headers: dict[str, str] = {}
                self.keep_open = True
                self._done = False
                self._ended = False
                self.sent_frames: list[bytes] = []

            async def send_grpc_frames(
                self, frames: list[bytes], *, end_stream: bool = False
            ) -> None:
                _ = end_stream
                self.sent_frames.extend(frames)
                if len(self.sent_frames) == 1:
                    mid_comp_pq_iter.q.put_nowait(
                        _build_inline_tool_pq_frame(
                            "c_wire_conv",
                            "r_turn2_comp_head",
                            "rc_turn2_comp_head",
                            "edit",
                            "call_mid_comp_hop2",
                            {
                                "file_path": "sample_doc.pdf",
                                "old_string": "x",
                                "new_string": "y",
                            },
                        )
                    )
                elif len(self.sent_frames) == 2:
                    inner_cand = (
                        _pb_bytes_field(1, "rc_turn2_comp_head")
                        + _pb_bytes_field(
                            2,
                            _pb_bytes_field(1, mid_comp_final_ans.encode("utf-8")),
                        )
                        + _pb_varint_field(19, 2)
                    )
                    inner_1003 = _pb_bytes_field(
                        2,
                        _pb_bytes_field(1, "c_wire_conv")
                        + _pb_bytes_field(2, "r_turn2_comp_head"),
                    ) + _pb_bytes_field(1, inner_cand)
                    mid_comp_pq_iter.q.put_nowait(
                        _robin_pack_grpc_frames(
                            [
                                _pb_bytes_field(1003, _pb_bytes_field(1, inner_1003)),
                                _pb_bytes_field(1006, _pb_varint_field(1, 1)),
                            ]
                        )
                    )
                    mid_comp_pq_iter.q.put_nowait(None)

            def release(self) -> None:
                pass

        mid_comp_ert_resp_local = _MidCompErtRespLocal()

        async def _fake_open_mid_comp_stream(
            _spec: GeminiModelSpec, _payload: dict[str, Any]
        ) -> tuple[_GeminiOpenedStream | None, Response | None]:
            nonlocal mid_comp_opened_count
            mid_comp_opened_count += 1
            return (
                _GeminiOpenedStream(
                    session=cast(Any, _MidCompSession()),
                    response=_DummyResp(),
                    backend=GEMINI_BACKEND_ROBIN,
                    prefetched_chunks=[],
                    iterator=mid_comp_pq_iter,
                    ert_response=cast(Any, mid_comp_ert_resp_local),
                    ert_iterator=mid_comp_ert_iter,
                    credential_id=fake_cred_a.credential_id,
                    access_token="tok_cred_a",
                    device_id="dev_mid_comp_01",
                ),
                None,
            )

        cast(Any, client)._open_stream = _fake_open_mid_comp_stream

        async def _collect_sse_chunks(
            b_payload: dict[str, Any], req_msgs: list[dict[str, Any]]
        ) -> list[dict[str, Any]]:
            gen_s, err_s = await client.chat_stream(spec, dict(b_payload), req_msgs)
            assert err_s is None and gen_s is not None
            parsed_chunks: list[dict[str, Any]] = []
            async for raw_b in gen_s:
                for line in raw_b.decode("utf-8", errors="replace").splitlines():
                    if not line.startswith("data:"):
                        continue
                    s_data = line[5:].strip()
                    if not s_data or s_data == "[DONE]":
                        continue
                    parsed_chunks.append(json.loads(s_data))
            return parsed_chunks

        # Step 11a: Start Turn 2 -> receives Hop 1 tool call (`call_mid_comp_hop1`)
        base_mc_start = _gemini_base_payload(
            spec,
            {"model": spec.public_id, "stream": True, "tools": mid_comp_tools_decl},
            mid_comp_turn2_init_msgs,
            credential_id=fake_cred_a.credential_id,
        )
        assert base_mc_start.get("_ve_robin_conv_id") == "c_wire_conv"
        assert base_mc_start.get("_ve_dsh_sandbox_mode") == "danger-full-access"
        chunks_hop1 = await _collect_sse_chunks(base_mc_start, mid_comp_turn2_init_msgs)
        hop1_usage = next(
            (c["usage"] for c in reversed(chunks_hop1) if c.get("usage")), None
        )
        assert hop1_usage is not None and int(hop1_usage["prompt_tokens"]) >= 140000

        # Step 11b: Mid-turn compaction summary request runs while `actor` is parked in `WAITING_TOOLS`
        mid_comp_summary_req_msgs: list[dict[str, Any]] = [
            *mid_comp_turn2_init_msgs,
            {
                "role": "assistant",
                "content": "",
                "tool_calls": [
                    {
                        "id": "call_mid_comp_hop1",
                        "type": "function",
                        "function": {
                            "name": "read",
                            "arguments": '{"file_path":"sample_doc.pdf"}',
                        },
                    }
                ],
            },
            {
                "role": "tool",
                "tool_call_id": "call_mid_comp_hop1",
                "name": "read",
                "content": "sample pdf content",
            },
            {
                "role": "user",
                "content": (
                    "You are now acting as a compaction engine for this AI coding assistant. "
                    "Condense the conversation ABOVE into a structured checkpoint and generate a "
                    "<compacted-summary>...</compacted-summary> block."
                ),
            },
        ]
        base_mc_sum_req = _gemini_base_payload(
            spec,
            {"model": spec.public_id, "stream": True},
            mid_comp_summary_req_msgs,
            credential_id=fake_cred_a.credential_id,
        )
        assert base_mc_sum_req.get("_ve_robin_conv_id", "") == ""
        assert pre_comp_state.compacted is True

        # Step 11c: VEH commits `<compacted-summary>` (single user message + retained tail) and sends Hop 1 tool continuation
        mid_comp_ckpt_text = (
            "This is an automatically generated checkpoint condensing an earlier span of the conversation "
            "to free up context.\n\n<compacted-summary>Mid-turn summary of Turn 1 and Turn 2 start.</compacted-summary>"
        )
        _, bogus_comp_boot_key, _ = _dsh_conversation_keys(
            fake_cred_a.credential_id,
            [{"role": "user", "content": mid_comp_ckpt_text}],
            strip_compaction=True,
        )
        mid_comp_hop1_res_msgs: list[dict[str, Any]] = [
            {"role": "user", "content": mid_comp_ckpt_text},
            {"role": "user", "content": "第二轮触发中途压缩但最终完成的任务"},
            {
                "role": "assistant",
                "content": "",
                "tool_calls": [
                    {
                        "id": "call_mid_comp_hop1",
                        "type": "function",
                        "function": {
                            "name": "read",
                            "arguments": '{"file_path":"sample_doc.pdf"}',
                        },
                    }
                ],
            },
            {
                "role": "tool",
                "tool_call_id": "call_mid_comp_hop1",
                "name": "read",
                "content": "sample pdf content",
            },
        ]
        base_mc_hop1_cont = _gemini_base_payload(
            spec,
            {"model": spec.public_id, "stream": True, "tools": mid_comp_tools_decl},
            mid_comp_hop1_res_msgs,
            credential_id=fake_cred_a.credential_id,
        )
        # Must bind directly to the in-flight actor, NOT derive `bogus_comp_boot_key` or flatten 285 messages!
        assert base_mc_hop1_cont.get("_ve_robin_conv_id") == "c_wire_conv"
        assert base_mc_hop1_cont.get("_ve_session_key") == pre_comp_state.session_key
        assert base_mc_hop1_cont.get("_ve_boot_key") == pre_comp_state.boot_key
        assert base_mc_hop1_cont.get("_ve_dsh_sandbox_mode") == "danger-full-access"
        assert (
            base_mc_hop1_cont.get("_ve_query_text")
            == "第二轮触发中途压缩但最终完成的任务"
        )
        assert bogus_comp_boot_key not in _ROBIN_SESSION_STATE_CACHE

        chunks_hop2 = await _collect_sse_chunks(
            base_mc_hop1_cont, mid_comp_hop1_res_msgs
        )
        hop2_usage = next(
            (c["usage"] for c in reversed(chunks_hop2) if c.get("usage")), None
        )
        # Post-compaction surface token estimate must be reset (< 2000 tokens), NOT >= 140000!
        assert hop2_usage is not None and int(hop2_usage["prompt_tokens"]) < 2000

        # Step 11d: Hop 2 tool continuation after mid-turn compaction completes the turn with `mid_comp_final_ans`
        mid_comp_hop2_res_msgs: list[dict[str, Any]] = [
            *mid_comp_hop1_res_msgs,
            {
                "role": "assistant",
                "content": "",
                "tool_calls": [
                    {
                        "id": "call_mid_comp_hop2",
                        "type": "function",
                        "function": {
                            "name": "edit",
                            "arguments": '{"file_path":"sample_doc.pdf","old_string":"x","new_string":"y"}',
                        },
                    }
                ],
            },
            {
                "role": "tool",
                "tool_call_id": "call_mid_comp_hop2",
                "name": "edit",
                "content": "Updated sample_doc.pdf",
            },
        ]
        base_mc_hop2_cont = _gemini_base_payload(
            spec,
            {"model": spec.public_id, "stream": True, "tools": mid_comp_tools_decl},
            mid_comp_hop2_res_msgs,
            credential_id=fake_cred_a.credential_id,
        )
        assert base_mc_hop2_cont.get("_ve_robin_conv_id") == "c_wire_conv"
        assert base_mc_hop2_cont.get("_ve_dsh_sandbox_mode") == "danger-full-access"
        chunks_final = await _collect_sse_chunks(
            base_mc_hop2_cont, mid_comp_hop2_res_msgs
        )
        final_text = "".join(
            str((ch.get("delta") or {}).get("content") or "")
            for c in chunks_final
            for ch in (c.get("choices") or [])
        )
        assert final_text == mid_comp_final_ans
        assert mid_comp_opened_count == 1
        assert bogus_comp_boot_key not in _ROBIN_SESSION_STATE_CACHE
        assert pre_comp_state.parent_request_id == "r_turn2_comp_head"
        assert pre_comp_state.parent_response_id == "rc_turn2_comp_head"
        assert pre_comp_state.compacted is True

        # Step 11e: Next human turn in the compacted session starts a brand-new remote conversation (`_ve_robin_conv_id == ""`)
        post_mid_comp_turn3_msgs: list[dict[str, Any]] = [
            *mid_comp_hop2_res_msgs,
            {"role": "assistant", "content": mid_comp_final_ans},
            {"role": "user", "content": "中途压缩轮次完成后的下一轮新用户提问"},
        ]
        base_post_mc_turn3 = _gemini_base_payload(
            spec,
            {"model": spec.public_id, "stream": True, "tools": mid_comp_tools_decl},
            post_mid_comp_turn3_msgs,
            credential_id=fake_cred_a.credential_id,
        )
        assert base_post_mc_turn3.get("_ve_robin_conv_id", "") == ""

    mid_comp_opened_count = 0
    asyncio.run(_run_mid_comp_e2e())

    # Step 11f: Fork from Turn 1 (`pre_comp_msgs[:2]`) and select "继续原远端会话" -> attaches to `r_turn2_comp_head` / `rc_turn2_comp_head`!
    fork_from_t1_after_t2_comp_msgs: list[dict[str, Any]] = [
        *pre_comp_msgs[:2],
        {
            "role": "user",
            "content": "从第一轮分叉但选择继续原远端会话，应挂载到第二轮最新节点",
        },
        {
            "role": "assistant",
            "content": "",
            "tool_calls": [
                {
                    "id": "call_ve_fork_t2head01",
                    "type": "function",
                    "function": {
                        "name": "ask_user_question",
                        "arguments": '{"questions":[{"id":"ve_fork_action"}]}',
                    },
                }
            ],
        },
        {
            "role": "tool",
            "tool_call_id": "call_ve_fork_t2head01",
            "name": "ask_user_question",
            "content": '{"answers":[{"id":"ve_fork_action","selected":["继续原远端会话"]}]}',
        },
    ]
    base_fork_t2_head = _gemini_base_payload(
        spec,
        {"model": spec.public_id, "stream": True, "tools": ask_user_tool_decl},
        fork_from_t1_after_t2_comp_msgs,
        credential_id=fake_cred_a.credential_id,
    )
    assert not base_fork_t2_head.get("_ve_fork_prompt_needed")
    assert base_fork_t2_head.get("_ve_robin_conv_id") == "c_wire_conv"
    assert base_fork_t2_head.get("_ve_robin_parent_req_id") == "r_turn2_comp_head"
    assert base_fork_t2_head.get("_ve_robin_parent_resp_id") == "rc_turn2_comp_head"

    async def _run_fork_continue_chat_stream() -> None:
        opened_fork_pq: list[dict[str, Any]] = []

        class _EmptyErtIter:
            def __aiter__(self) -> "_EmptyErtIter":
                return self

            async def __anext__(self) -> bytes:
                raise StopAsyncIteration

        async def _fake_open_fork_pq(
            _spec: GeminiModelSpec, payload: dict[str, Any]
        ) -> tuple[_GeminiOpenedStream | None, Response | None]:
            opened_fork_pq.append(dict(payload))
            return (
                _GeminiOpenedStream(
                    session=cast(Any, _FakeSession()),
                    response=_DummyResp(),
                    backend=GEMINI_BACKEND_ROBIN,
                    prefetched_chunks=[],
                    iterator=_SimpleDoneIter(),
                    ert_response=_DummyResp(),
                    ert_iterator=_EmptyErtIter(),
                    credential_id=fake_cred_a.credential_id,
                    access_token="tok_cred_a",
                    device_id="DEV-1",
                ),
                None,
            )

        client._open_stream = _fake_open_fork_pq  # type: ignore[method-assign]
        gen_fork, err_fork = await client.chat_stream(
            spec, base_fork_t2_head, fork_from_t1_after_t2_comp_msgs
        )
        assert err_fork is None
        assert gen_fork is not None
        fork_chunks: list[dict[str, Any]] = []
        async for raw_b in gen_fork:
            for line_s in raw_b.decode("utf-8").splitlines():
                if line_s.startswith("data: ") and line_s != "data: [DONE]":
                    fork_chunks.append(json.loads(line_s[6:]))
        fork_ans = "".join(
            str((ch.get("delta") or {}).get("content") or "")
            for c in fork_chunks
            for ch in (c.get("choices") or [])
        )
        assert fork_ans == "已恢复正常对话。"
        assert len(opened_fork_pq) == 1
        assert opened_fork_pq[0].get("_ve_robin_conv_id") == "c_wire_conv"

    asyncio.run(_run_fork_continue_chat_stream())

    # 12. Regression: Client crash during tool execution while remote turn finishes (`ert_session_complete = True`),
    #     followed by user sending a new follow-up question (`flush_cached_actor_only = True` + `tail_human_user_texts`):
    #     - Must wake up `tools_resumed_event` and transition `execution_state` out of `"WAITING_TOOLS"` (no deadlock);
    #     - Must inject `<crash_recovery_context>` into `_ve_robin_prompt_context` so the model knows the previous turn
    #       was interrupted by a client harness crash;
    #     - Must flush the cached turn's answer AND chain the new follow-up `ProcessQuery` in the SAME SSE stream
    #       separated by `\n\n---\n\n`;
    #     - Even if `_ROBIN_TOOL_HOP_USER_COUNTS` is cleared afterward (simulating a `voice-edge` process restart),
    #       the `\n\n---\n\n` separator in the combined assistant message guarantees `_robin_identify_mid_turn_user_indices`
    #       recognizes `next_started_new_turn = True` so the next turn continues cleanly without forking!
    crash_turn1_msgs: list[dict[str, Any]] = [
        {"role": "user", "content": "第一轮：执行工具时客户端崩溃但远端已完成"},
    ]
    crash_run = _RobinRunState(
        run_id="run_crash_flush_01",
        session_key="",
        client_session_id="",
        principal_id=fake_cred_a.credential_id,
        boot_key=_dsh_boot_key(
            fake_cred_a.credential_id, "第一轮：执行工具时客户端崩溃但远端已完成"
        ),
        full_key="",
        conversation_id="c_crash_chain",
        request_id="r_crash_1",
        response_id="rc_crash_1",
        query_text="第一轮：执行工具时客户端崩溃但远端已完成",
        synced_turn_count=0,
        base_context_tokens=0,
        initial_messages=list(crash_turn1_msgs),
        execution_state="WAITING_TOOLS",
        attachment_state="TOOL_HANDOFF",
    )
    crash_run.answer_projector.committed_text = "第一轮远端已缓存的最终答复。"
    crash_run.ert_transport_state = "ENDED"
    crash_decoder = _RobinStreamDecoder(
        "chatcmpl-crash01",
        int(time.time()),
        spec.public_id,
        run=crash_run,
        dsh_tools=None,
        prompt_tokens=120,
        cached_tokens=0,
        report_usage=True,
    )
    crash_decoder.conversation_id = "c_crash_chain"
    crash_decoder.request_id = "r_crash_1"
    crash_decoder.response_id = "rc_crash_1"
    crash_decoder.ert_session_complete = True
    crash_decoder.is_completed = True
    crash_decoder.eod = True
    crash_decoder.emitted_answer_text = "第一轮远端已缓存的最终答复。"
    crash_actor = _RobinRunActor(
        session_id=crash_run.boot_key,
        session_key=crash_run.boot_key,
        boot_key=crash_run.boot_key,
        full_key="",
        http_session=cast(Any, _FakeSession()),
        response=_DummyResp(),
        iterator=cast(Any, iter(())),
        decoder=crash_decoder,
        run=crash_run,
        conversation_id="c_crash_chain",
        request_id="r_crash_1",
        response_id="rc_crash_1",
        credential_id=fake_cred_a.credential_id,
        access_token="tok_cred_a",
        device_id="dev_crash_01",
    )
    crash_actor.mux_queue.put_nowait(
        (
            "ert_chunks",
            [
                {
                    "id": "chatcmpl-crash01",
                    "object": "chat.completion.chunk",
                    "created": int(time.time()),
                    "model": spec.public_id,
                    "choices": [
                        {
                            "index": 0,
                            "delta": {
                                "role": "assistant",
                                "content": "第一轮远端已缓存的最终答复。",
                            },
                            "finish_reason": None,
                        }
                    ],
                }
            ],
        )
    )
    crash_actor.mux_queue.put_nowait(("pq_eof", b""))
    _robin_park_stream(crash_run.boot_key, crash_actor, is_auxiliary=False)

    chained_open_payloads: list[dict[str, Any]] = []

    class _ClosableChainedResp(_DummyResp):
        def __init__(self) -> None:
            super().__init__()
            self.released = False

        def release(self) -> None:
            self.released = True

    class _ChainedFollowupIter:
        def __init__(self, resp: _ClosableChainedResp) -> None:
            self.step = 0
            self.resp = resp

        def __aiter__(self) -> "_ChainedFollowupIter":
            return self

        async def __anext__(self) -> bytes:
            if self.resp.released:
                raise StopAsyncIteration
            self.step += 1
            if self.step == 1:
                inner_cand = (
                    _pb_bytes_field(1, "rc_crash_2")
                    + _pb_bytes_field(
                        2,
                        _pb_bytes_field(
                            1, "第二轮串联追问的全新答复。".encode("utf-8")
                        ),
                    )
                    + _pb_varint_field(19, 2)
                )
                inner_1003 = _pb_bytes_field(
                    2,
                    _pb_bytes_field(1, "c_crash_chain")
                    + _pb_bytes_field(2, "r_crash_2"),
                ) + _pb_bytes_field(1, inner_cand)
                return _robin_pack_grpc_frames(
                    [
                        _pb_bytes_field(1003, _pb_bytes_field(1, inner_1003)),
                        _pb_bytes_field(1006, _pb_varint_field(1, 1)),
                    ]
                )
            raise StopAsyncIteration

    async def _fake_open_chained_stream(
        _spec: GeminiModelSpec, payload: dict[str, Any]
    ) -> tuple[_GeminiOpenedStream | None, Response | None]:
        chained_open_payloads.append(dict(payload))
        chained_resp = _ClosableChainedResp()
        return (
            _GeminiOpenedStream(
                session=cast(Any, _FakeSession()),
                response=chained_resp,
                backend=GEMINI_BACKEND_ROBIN,
                prefetched_chunks=[],
                iterator=_ChainedFollowupIter(chained_resp),
                credential_id=fake_cred_a.credential_id,
                access_token="tok_cred_a",
                device_id="dev_crash_01",
            ),
            None,
        )

    cast(Any, client)._open_stream = _fake_open_chained_stream

    crash_recovery_req_msgs: list[dict[str, Any]] = [
        *crash_turn1_msgs,
        {
            "role": "assistant",
            "content": "",
            "tool_calls": [
                {
                    "id": "call_crash_tc_01",
                    "type": "function",
                    "function": {"name": "bash", "arguments": '{"command":"pwd"}'},
                }
            ],
        },
        {
            "role": "tool",
            "tool_call_id": "call_crash_tc_01",
            "name": "bash",
            "content": "Error: tool execution interrupted because the client crashed",
        },
        {"role": "user", "content": "第二轮：客户端恢复后直接发送的新追问"},
    ]
    base_crash_req = _gemini_base_payload(
        spec,
        {"model": spec.public_id, "stream": True},
        crash_recovery_req_msgs,
        credential_id=fake_cred_a.credential_id,
    )
    crash_prompt_ctx = str(base_crash_req.get("_ve_robin_prompt_context") or "")
    assert "<crash_recovery_context>" in crash_prompt_ctx
    assert "call_crash_tc_01" in crash_prompt_ctx
    assert "interrupted because the client crashed" in crash_prompt_ctx

    async def _run_crash_chained_turn() -> list[str]:
        gen_c, err_c = await client.chat_stream(
            spec, dict(base_crash_req), crash_recovery_req_msgs
        )
        assert err_c is None and gen_c is not None
        assert crash_actor.tools_resumed_event is not None
        assert crash_actor.tools_resumed_event.is_set()
        out_c: list[str] = []
        async for raw_b in gen_c:
            out_c.append(raw_b.decode("utf-8", errors="replace"))
        return out_c

    chained_sse_lines = asyncio.run(_run_crash_chained_turn())
    chained_content_parts: list[str] = []
    for raw_l in chained_sse_lines:
        for sub_l in raw_l.splitlines():
            if not sub_l.startswith("data:"):
                continue
            p_s = sub_l[5:].strip()
            if not p_s or p_s == "[DONE]":
                continue
            c_obj = json.loads(p_s)
            for ch_item in c_obj.get("choices") or []:
                d_item = ch_item.get("delta") or {}
                if d_item.get("content"):
                    chained_content_parts.append(str(d_item["content"]))
    combined_chained_reply = "".join(chained_content_parts)
    assert (
        combined_chained_reply
        == f"第一轮远端已缓存的最终答复。{_VE_CHAINED_TURN_SEP}第二轮串联追问的全新答复。"
    )
    assert len(chained_open_payloads) == 1
    assert chained_open_payloads[0].get("_ve_robin_conv_id") == "c_crash_chain"
    assert chained_open_payloads[0].get("_ve_robin_parent_req_id") == "r_crash_1"
    assert chained_open_payloads[0].get("_ve_robin_parent_resp_id") == "rc_crash_1"
    assert (
        chained_open_payloads[0].get("_ve_query_text")
        == "第二轮：客户端恢复后直接发送的新追问"
    )

    # Simulate a `voice-edge` restart by clearing `_ROBIN_TOOL_HOP_USER_COUNTS`, then send Turn 3:
    # Because `combined_chained_reply` contains `_VE_CHAINED_TURN_SEP`, `_robin_identify_mid_turn_user_indices`
    # still recognizes Turn 2's user message as a real turn boundary (`prior_cnt == 4`), so Turn 3
    # continues seamlessly on `c_crash_chain` (`r_crash_2` / `rc_crash_2`) without forking!
    _ROBIN_TOOL_HOP_USER_COUNTS.clear()
    turn3_after_crash_msgs: list[dict[str, Any]] = [
        *crash_recovery_req_msgs,
        {"role": "assistant", "content": combined_chained_reply},
        {"role": "user", "content": "第三轮：重启网关后继续追问不应触发分叉"},
    ]
    base_turn3_after_crash = _gemini_base_payload(
        spec,
        {"model": spec.public_id, "stream": True},
        turn3_after_crash_msgs,
        credential_id=fake_cred_a.credential_id,
    )
    assert "::fork::" not in str(base_turn3_after_crash.get("_ve_session_key") or "")
    assert base_turn3_after_crash.get("_ve_robin_conv_id") == "c_crash_chain"
    assert base_turn3_after_crash.get("_ve_robin_parent_req_id") == "r_crash_2"
    assert base_turn3_after_crash.get("_ve_robin_parent_resp_id") == "rc_crash_2"
    assert (
        base_turn3_after_crash.get("_ve_query_text")
        == "第三轮：重启网关后继续追问不应触发分叉"
    )

    # Verify SQLite persistence of `_ROBIN_TOOL_HOP_USER_COUNTS` across a server restart for clients
    # (such as Continue) that omit `reasoning_content` and VEH runtime-context blocks:
    # When Turn 1 ends mid-tool-hop and Turn 2 is a real human user message right after `role="tool"`,
    # Turn 2 records `hop_key -> 0` in SQLite; after clearing `_ROBIN_TOOL_HOP_USER_COUNTS` (simulating
    # a process restart), Turn 3 must still recognize Turn 2 as a real turn and continue without forking.
    cont_hop_t1_msgs: list[dict[str, Any]] = [
        {"role": "user", "content": "第一轮：执行工具后客户端中断"},
        {
            "role": "assistant",
            "content": "",
            "tool_calls": [
                {
                    "id": "call_cont_persist_01",
                    "type": "function",
                    "function": {
                        "name": "read_file",
                        "arguments": '{"filepath":"test.py"}',
                    },
                }
            ],
        },
        {
            "role": "tool",
            "tool_call_id": "call_cont_persist_01",
            "name": "read_file",
            "content": "print('ok')",
        },
        {"role": "user", "content": "第二轮：重启客户端后的新问题"},
    ]
    assert 3 not in _robin_identify_mid_turn_user_indices(cont_hop_t1_msgs)
    _robin_store_continuation(
        "",
        cont_hop_t1_msgs,
        "c_cont_persist",
        "r_cont_p2",
        "rc_cont_p2",
        credential_id=fake_cred_a.credential_id,
        binding_state="committed",
        committed_answer="第二轮完整答复",
    )
    _ROBIN_TOOL_HOP_USER_COUNTS.clear()
    cont_hop_t3_msgs: list[dict[str, Any]] = [
        *cont_hop_t1_msgs,
        {"role": "assistant", "content": "第二轮完整答复"},
        {"role": "user", "content": "第三轮：重启服务端后不应误分叉"},
    ]
    assert 3 not in _robin_identify_mid_turn_user_indices(cont_hop_t3_msgs)
    base_cont_t3 = _gemini_base_payload(
        spec,
        {"model": spec.public_id, "stream": True},
        cont_hop_t3_msgs,
        credential_id=fake_cred_a.credential_id,
    )
    assert "::fork::" not in str(base_cont_t3.get("_ve_session_key") or "")
    assert base_cont_t3.get("_ve_robin_conv_id") == "c_cont_persist"
    assert base_cont_t3.get("_ve_robin_parent_req_id") == "r_cont_p2"
    assert base_cont_t3.get("_ve_robin_parent_resp_id") == "rc_cont_p2"

    # Also verify that:
    # - When `reasoning_content` only carries Phase 1's cached thoughts (without a Phase 2 attribution banner),
    #   `_VE_CHAINED_TURN_SEP` still prevents Turn 2's user message from being misclassified as `mid_turn`!
    # - Conversely, a normal tool hop continuation whose prose naturally contains Markdown `\n\n---\n\n`
    #   (even when `reasoning_content` is empty!) is NEVER misclassified as a new turn boundary!
    _ROBIN_TOOL_HOP_USER_COUNTS.clear()
    turn3_with_phase1_only_reasoning_msgs: list[dict[str, Any]] = [
        *crash_recovery_req_msgs,
        {
            "role": "assistant",
            "reasoning_content": "仅包含第一阶段缓存的思考摘要（无新轮次归属头）",
            "content": combined_chained_reply,
        },
        {"role": "user", "content": "第三轮：仅含第一阶段思考时同样不触发分叉"},
    ]
    assert 3 not in _robin_identify_mid_turn_user_indices(
        turn3_with_phase1_only_reasoning_msgs
    )
    normal_hop_with_hr_msgs: list[dict[str, Any]] = [
        {"role": "user", "content": "正常第一轮提问"},
        {
            "role": "assistant",
            "reasoning_content": "",
            "content": "",
            "tool_calls": [
                {
                    "id": "call_hr_01",
                    "type": "function",
                    "function": {"name": "bash", "arguments": '{"command":"ls"}'},
                }
            ],
        },
        {"role": "tool", "tool_call_id": "call_hr_01", "name": "bash", "content": "ok"},
        {"role": "user", "content": "工具执行期间插入的补充说明"},
        {
            "role": "assistant",
            "reasoning_content": "",
            "content": "第一部分总结\n\n---\n\n第二部分总结",
        },
    ]
    assert 3 in _robin_identify_mid_turn_user_indices(normal_hop_with_hr_msgs)

    # Late `rc_...` attribution banner in a multi-step tool hop (where earlier assistant steps
    # had no attribution banner yet) + a mid-turn Harness loop nudge ("You are repeating...")
    # must NOT cause `_robin_identify_mid_turn_user_indices` to misclassify the nudge as a new turn
    # after a server restart (`_ROBIN_TOOL_HOP_USER_COUNTS.clear()`).
    _ROBIN_TOOL_HOP_USER_COUNTS.clear()
    late_attr_mid_nudge_msgs: list[dict[str, Any]] = [
        {"role": "user", "content": "第一轮：开始修复"},
        {
            "role": "assistant",
            "reasoning_content": "先运行自测验证。",
            "content": "",
            "tool_calls": [
                {
                    "id": "call_late_attr_01",
                    "type": "function",
                    "function": {
                        "name": "bash",
                        "arguments": '{"command":"uv run main --self-test"}',
                    },
                }
            ],
        },
        {
            "role": "tool",
            "tool_call_id": "call_late_attr_01",
            "name": "bash",
            "content": "144/144 passed",
        },
        {
            "role": "user",
            "content": "You are repeating the exact same tool call with identical arguments.",
        },
        {
            "role": "assistant",
            "reasoning_content": "自测全部通过。\n\nUsed 4 Argon model\n\n准备输出最终答复。",
            "content": "已修复并跑通全量验证。",
        },
        {"role": "user", "content": "第二轮：继续追问不应分叉"},
    ]
    assert 3 in _robin_identify_mid_turn_user_indices(late_attr_mid_nudge_msgs)
    _, late_attr_prior, _ = _robin_extract_turn_anchors(late_attr_mid_nudge_msgs)
    assert [r for r, _ in late_attr_prior] == ["user", "assistant"]

    # Cross-turn regression: Turn 1 ends with a normal assistant reply carrying an attribution
    # banner (no tool_calls), then Turn 2 starts a tool hop WITHOUT an attribution banner,
    # receives a mid-turn Harness nudge, and only emits its late attribution banner on the next
    # assistant step. Both Robin and AI Studio scanners must reset `turn_seen_attribution` when
    # skipping past Turn 1's non-tool assistant reply so Turn 2's nudge is still classified mid-turn.
    _ROBIN_TOOL_HOP_USER_COUNTS.clear()
    _AIS_TOOL_HOP_USER_COUNTS.clear()
    cross_turn_late_attr_msgs: list[dict[str, Any]] = [
        {"role": "user", "content": "第一轮：普通问答"},
        {
            "role": "assistant",
            "reasoning_content": "Used 4 Neon model\n\n第一轮思考。",
            "content": "第一轮完成。",
        },
        {"role": "user", "content": "第二轮：执行工具并触发迟到归属"},
        {
            "role": "assistant",
            "reasoning_content": "先检查状态。",
            "content": "",
            "tool_calls": [
                {
                    "id": "call_late_attr_t2_01",
                    "type": "function",
                    "function": {
                        "name": "bash",
                        "arguments": '{"command":"echo ok"}',
                    },
                }
            ],
        },
        {
            "role": "tool",
            "tool_call_id": "call_late_attr_t2_01",
            "name": "bash",
            "content": "ok",
        },
        {
            "role": "user",
            "content": "You are repeating the exact same tool call with identical arguments.",
        },
        {
            "role": "assistant",
            "reasoning_content": "完成检查。\n\nUsed 4 Neon model\n\n输出结论。",
            "content": "第二轮完成。",
        },
        {"role": "user", "content": "第三轮：继续追问"},
    ]
    assert 5 in _robin_identify_mid_turn_user_indices(cross_turn_late_attr_msgs)
    assert 5 in _ais_identify_mid_turn_user_indices(cross_turn_late_attr_msgs)

    # Real `aiohttp.ClientSession` + `anyio` cancellation & shutdown regression:
    # 1) `_ClosingStreamingResponse` must deterministically close an async generator suspended at
    #    `yield` when Starlette/anyio cancels `stream_response`, closing its `ClientSession`.
    # 2) `_close_aiohttp_session_shielded` must close a `ClientSession` even inside an already
    #    cancelled `anyio.CancelScope`.
    # 3) `_robin_shutdown_close_all_async` must close parked actors' `http_session` on shutdown.
    async def _verify_client_session_cancel_and_shutdown_cleanup() -> None:
        import anyio

        sess_stream = aiohttp.ClientSession()

        async def _suspended_sse_gen() -> AsyncGenerator[bytes, None]:
            try:
                yield b"data: chunk1\n\n"
                yield b"data: chunk2\n\n"
            finally:
                await _close_aiohttp_session_shielded(sess_stream)

        resp_closing = _opencode_sse_response(_suspended_sse_gen())

        async def _slow_send(message: Any) -> None:
            if (
                isinstance(message, dict)
                and message.get("type") == "http.response.body"
            ):
                await asyncio.sleep(10.0)

        async with anyio.create_task_group() as tg:
            tg.start_soon(resp_closing.stream_response, _slow_send)
            await anyio.sleep(0.05)
            tg.cancel_scope.cancel()
        assert sess_stream.closed, (
            "_ClosingStreamingResponse must close suspended async generator and its ClientSession on cancel"
        )

        sess_shielded = aiohttp.ClientSession()
        with anyio.CancelScope() as cancelled_scope:
            cancelled_scope.cancel()
            await _close_aiohttp_session_shielded(sess_shielded)
        assert sess_shielded.closed, (
            "_close_aiohttp_session_shielded must close ClientSession inside a cancelled CancelScope"
        )

        sess_parked = aiohttp.ClientSession()
        parked_run = _RobinRunState(
            run_id="run_shutdown_close_01",
            session_key="boot_shutdown_close_01",
            client_session_id="boot_shutdown_close_01",
            principal_id=fake_cred_a.credential_id,
            boot_key="boot_shutdown_close_01",
        )
        parked_dec = _RobinStreamDecoder(
            "chatcmpl-sd", 0, spec.public_id, run=parked_run
        )

        class _DummyResp:
            keep_open = True

            def release(self) -> None:
                pass

        parked_actor_sd = _RobinRunActor(
            session_id="boot_shutdown_close_01",
            session_key="boot_shutdown_close_01",
            boot_key="boot_shutdown_close_01",
            full_key="",
            http_session=sess_parked,
            response=_DummyResp(),
            iterator=None,
            decoder=parked_dec,
            run=parked_run,
        )
        _robin_park_stream("boot_shutdown_close_01", parked_actor_sd)
        await _robin_shutdown_close_all_async()
        assert sess_parked.closed, (
            "_robin_shutdown_close_all_async must close parked actor http_session on shutdown"
        )

    asyncio.run(_verify_client_session_cancel_and_shutdown_cleanup())

    # Also verify that a pure-attachment follow-up turn after a crashed tool hop is chained
    # with `_ve_robin_attachments` intact and never dropped:
    crash_att_turn1_msgs: list[dict[str, Any]] = [
        {"role": "user", "content": "第一轮（纯附件测试）：工具调用期间客户端崩溃"}
    ]
    crash_att_boot_key = _dsh_boot_key(
        fake_cred_a.credential_id, "第一轮（纯附件测试）：工具调用期间客户端崩溃"
    )
    crash_att_run = _RobinRunState(
        run_id="run_crash_att_01",
        session_key=crash_att_boot_key,
        client_session_id=crash_att_boot_key,
        principal_id=fake_cred_a.credential_id,
        boot_key=crash_att_boot_key,
        full_key="",
        parent_conv_id="c_crash_att",
        parent_req_id="r_att_0",
        parent_resp_id="rc_att_0",
        conversation_id="c_crash_att",
        request_id="r_att_1",
        response_id="rc_att_1",
        initial_messages=list(crash_att_turn1_msgs),
        submission_state="IDENTIFIED",
        execution_state="WAITING_TOOLS",
        attachment_state="TOOL_HANDOFF",
        ert_transport_state="ENDED",
    )
    crash_att_dec = _RobinStreamDecoder(
        "chatcmpl-crashatt01",
        int(time.time()),
        spec.public_id,
        run=crash_att_run,
        dsh_tools=[],
        prompt_tokens=100,
        cached_tokens=0,
    )
    crash_att_dec.conversation_id = "c_crash_att"
    crash_att_dec.request_id = "r_att_1"
    crash_att_dec.response_id = "rc_att_1"
    crash_att_dec.ert_session_complete = True
    crash_att_dec.is_completed = True
    crash_att_run.answer_projector.committed_text = "第一轮带图崩溃前的缓存答复。"
    crash_att_actor = _RobinRunActor(
        session_id=crash_att_boot_key,
        session_key=crash_att_boot_key,
        boot_key=crash_att_boot_key,
        full_key="",
        http_session=cast(Any, _FakeSession()),
        response=_DummyResp(),
        iterator=cast(Any, iter(())),
        decoder=crash_att_dec,
        run=crash_att_run,
        conversation_id="c_crash_att",
        request_id="r_att_1",
        response_id="rc_att_1",
        credential_id=fake_cred_a.credential_id,
        access_token="tok_cred_a",
        device_id="dev_crash_01",
    )
    crash_att_actor.mux_queue.put_nowait(
        (
            "ert_chunks",
            [
                {
                    "id": "chatcmpl-crashatt01",
                    "object": "chat.completion.chunk",
                    "created": int(time.time()),
                    "model": spec.public_id,
                    "choices": [
                        {
                            "index": 0,
                            "delta": {
                                "role": "assistant",
                                "content": "第一轮带图崩溃前的缓存答复。",
                            },
                            "finish_reason": None,
                        }
                    ],
                }
            ],
        )
    )
    crash_att_actor.mux_queue.put_nowait(("pq_eof", b""))
    _robin_park_stream(crash_att_boot_key, crash_att_actor, is_auxiliary=False)
    chained_open_payloads.clear()
    pure_attachment_followup_msgs: list[dict[str, Any]] = [
        *crash_att_turn1_msgs,
        *crash_recovery_req_msgs[1:-1],
        {
            "role": "user",
            "content": [
                {
                    "type": "file",
                    "file": {
                        "filename": "sample_doc.pdf",
                        "mime_type": "application/pdf",
                        "file_data": base64.b64encode(b"%PDF-1.4 sample").decode(
                            "ascii"
                        ),
                    },
                }
            ],
        },
    ]
    base_pure_att_req = _gemini_base_payload(
        spec,
        {"model": spec.public_id, "stream": True},
        pure_attachment_followup_msgs,
        credential_id=fake_cred_a.credential_id,
    )

    async def _run_pure_att_chained_turn() -> list[str]:
        gen_a, err_a = await client.chat_stream(
            spec, dict(base_pure_att_req), pure_attachment_followup_msgs
        )
        assert err_a is None and gen_a is not None
        out_a: list[str] = []
        async for raw_b in gen_a:
            out_a.append(raw_b.decode("utf-8", errors="replace"))
        return out_a

    _ = asyncio.run(_run_pure_att_chained_turn())
    assert len(chained_open_payloads) == 1
    assert chained_open_payloads[0].get("_ve_query_text") == "sample_doc.pdf"
    chained_atts = chained_open_payloads[0].get("_ve_robin_attachments") or []
    assert len(chained_atts) == 1 and chained_atts[0].file_name == "sample_doc.pdf"

    # 13. Verify the 7 edge cases & `@VEH MCP Server` suffix injection:
    # (a) `connect_ack_present=True, connected=False` sets `ert_transport_state = "DISCONNECTED"`, NOT `"ENDED"`
    ack_false_run = _RobinRunState(
        run_id="run_ack_false_01",
        session_key="boot_ack_false",
        client_session_id="boot_ack_false",
        principal_id=fake_cred_a.credential_id,
        boot_key="boot_ack_false",
        full_key="",
        ert_transport_state="OPEN",
    )
    ack_false_dec = _RobinStreamDecoder(
        "chatcmpl-ackf01",
        int(time.time()),
        spec.public_id,
        run=ack_false_run,
        dsh_tools=[],
    )
    ack_false_frame = b"\x0a\x02\x08\x00"
    _ = ack_false_dec.feed_ert_frame(ack_false_frame)
    assert ack_false_run.ert_transport_state == "DISCONNECTED"
    assert ack_false_dec.ert_session_complete is False

    # (b) `job_notice` prefix with trailing real user instructions is NOT classified as notice-only,
    #     and `_dsh_strip_job_notice_prefix` preserves the trailing user instructions
    mixed_notice_txt = (
        "background job bash-901 (bash: sleep 5) finished [status: completed, exit code: 0]. "
        "Read its output with job_output.\n\n请继续检查输出并修复报错"
    )
    assert _dsh_is_job_notice_text(mixed_notice_txt) is False
    assert _dsh_strip_job_notice_prefix(mixed_notice_txt) == "请继续检查输出并修复报错"

    # (c) After `read_image` injects 1 image carrier message, a 2nd pure-image user message
    #     is recognized as a genuine human turn (`mid_turn` only contains the 1st image message)
    _ROBIN_TOOL_HOP_USER_COUNTS.clear()
    one_px_png = "data:image/png;base64,iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mNk+M9QDwADhgGAWjR9awAAAABJRU5ErkJggg=="
    read_img_then_human_img_msgs: list[dict[str, Any]] = [
        {"role": "user", "content": "读取图片"},
        {
            "role": "assistant",
            "content": "",
            "tool_calls": [
                {
                    "id": "call_rimg_quota_1",
                    "type": "function",
                    "function": {
                        "name": "read_image",
                        "arguments": '{"file_path":"test.png"}',
                    },
                }
            ],
        },
        {
            "role": "tool",
            "tool_call_id": "call_rimg_quota_1",
            "name": "read_image",
            "content": "Read image test.png",
        },
        {
            "role": "user",
            "content": [{"type": "image_url", "image_url": {"url": one_px_png}}],
        },
        {
            "role": "user",
            "content": [{"type": "image_url", "image_url": {"url": one_px_png}}],
        },
    ]
    mid_u_quota = _robin_identify_mid_turn_user_indices(read_img_then_human_img_msgs)
    assert 3 in mid_u_quota
    assert 4 not in mid_u_quota

    # (d) `@VEH MCP Server` injection is appended as a suffix (preserving the leading user prompt for server title generation)
    assert (
        _dsh_title_is_provisional(
            f"你能用哪些工具?{_VE_RELAY_VEH_MENTION_SUFFIX}", "你能用哪些工具?"
        )
        is True
    )

    # 14. Regression: Interrupted Turn 1 tool hop + standalone time-context & session-snapshot blocks +
    #     Turn 2 chained stream error preservation + Turn 3 continuation without unprompted fork or Turn-1 query regression:
    assert crash_actor.pq_pump_task is None
    _ROBIN_TOOL_HOP_USER_COUNTS.clear()
    session_desc_reminder = (
        "<system-reminder>\n"
        "The following information describes your current session. It replaces earlier versions of this context.\n\n"
        f'Current VEH file policy: danger-full-access. Session workspace: "{_SELFTEST_WORKSPACE}".\n'
        "Approval prompts are disabled in this session.\n"
        "</system-reminder>"
    )
    time_ctx_t1_s1 = (
        "Time sampled while preparing turn 1, step 1: 00:00:01+08:00[Asia/Shanghai]\n"
        "Browser time zone for this request: Asia/Shanghai. Interpret otherwise-unqualified dates and times in this zone.\n"
        "Elapsed since the preceding model-visible message: unavailable."
    )
    time_ctx_t1_s2 = (
        "Time sampled while preparing turn 1, step 2: 00:00:10+08:00[Asia/Shanghai]\n"
        "Browser time zone for this request: Asia/Shanghai. Interpret otherwise-unqualified dates and times in this zone.\n"
        "Elapsed since the preceding step context: 9s."
    )
    time_ctx_t2_s1 = (
        "Time sampled while preparing turn 2, step 1: 00:05:00+08:00[Asia/Shanghai]\n"
        "Browser time zone for this request: Asia/Shanghai. Interpret otherwise-unqualified dates and times in this zone.\n"
        "Elapsed since the preceding model-visible message: 5m 0s."
    )
    time_ctx_t3_s1 = (
        "Time sampled while preparing turn 3, step 1: 00:08:00+08:00[Asia/Shanghai]\n"
        "Browser time zone for this request: Asia/Shanghai. Interpret otherwise-unqualified dates and times in this zone.\n"
        "Elapsed since the preceding model-visible message: 3m 0s."
    )
    t1_prompt_txt = "第一轮任务：合并上游分支并执行构建"
    t2_prompt_txt = "第二轮任务：构建导致中断，请收紧插件路径转换逻辑"
    t3_prompt_txt = "第三轮任务：检查刚才报错的原因并修复代码"

    t1_initial_msgs: list[dict[str, Any]] = [
        {"role": "user", "content": session_desc_reminder},
        {"role": "user", "content": time_ctx_t1_s1},
        {"role": "user", "content": t1_prompt_txt},
    ]
    t1_boot_key = _dsh_boot_key(fake_cred_a.credential_id, t1_prompt_txt)
    t1_interrupted_run = _RobinRunState(
        run_id="run_int_chain_t1",
        session_key=t1_boot_key,
        client_session_id=t1_boot_key,
        principal_id=fake_cred_a.credential_id,
        boot_key=t1_boot_key,
        full_key="",
        conversation_id="c_int_chain_01",
        request_id="r_int_1",
        response_id="rc_int_1",
        query_text=t1_prompt_txt,
        synced_turn_count=0,
        base_context_tokens=0,
        initial_messages=list(t1_initial_msgs),
        execution_state="WAITING_TOOLS",
        attachment_state="TOOL_HANDOFF",
        ert_transport_state="ENDED",
    )
    t1_interrupted_run.answer_projector.committed_text = (
        "第一轮中断期间缓存的完整答复正文。"
    )
    t1_interrupted_dec = _RobinStreamDecoder(
        "chatcmpl-int01",
        int(time.time()),
        spec.public_id,
        run=t1_interrupted_run,
        dsh_tools=[],
        prompt_tokens=150,
        cached_tokens=0,
    )
    t1_interrupted_dec.conversation_id = "c_int_chain_01"
    t1_interrupted_dec.request_id = "r_int_1"
    t1_interrupted_dec.response_id = "rc_int_1"
    t1_interrupted_dec.ert_session_complete = True
    t1_interrupted_dec.is_completed = True
    t1_interrupted_dec.eod = True
    t1_interrupted_dec.emitted_answer_text = "第一轮中断期间缓存的完整答复正文。"
    t1_interrupted_actor = _RobinRunActor(
        session_id=t1_boot_key,
        session_key=t1_boot_key,
        boot_key=t1_boot_key,
        full_key="",
        http_session=cast(Any, _FakeSession()),
        response=_DummyResp(),
        iterator=cast(Any, iter(())),
        decoder=t1_interrupted_dec,
        run=t1_interrupted_run,
        conversation_id="c_int_chain_01",
        request_id="r_int_1",
        response_id="rc_int_1",
        credential_id=fake_cred_a.credential_id,
        access_token="tok_cred_a",
        device_id="dev_int_01",
    )
    t1_interrupted_actor.mux_queue.put_nowait(
        (
            "ert_chunks",
            [
                {
                    "id": "chatcmpl-int01",
                    "object": "chat.completion.chunk",
                    "created": int(time.time()),
                    "model": spec.public_id,
                    "choices": [
                        {
                            "index": 0,
                            "delta": {
                                "role": "assistant",
                                "content": "第一轮中断期间缓存的完整答复正文。",
                            },
                            "finish_reason": None,
                        }
                    ],
                }
            ],
        )
    )
    _robin_park_stream(t1_boot_key, t1_interrupted_actor, is_auxiliary=False)

    class _EmptyStoppedChainedIter:
        def __aiter__(self) -> "_EmptyStoppedChainedIter":
            return self

        async def __anext__(self) -> bytes:
            raise StopAsyncIteration

    async def _fake_open_empty_chained_stream(
        _spec: GeminiModelSpec, payload: dict[str, Any]
    ) -> tuple[_GeminiOpenedStream | None, Response | None]:
        chained_open_payloads.append(dict(payload))
        return (
            _GeminiOpenedStream(
                session=cast(Any, _FakeSession()),
                response=_ClosableChainedResp(),
                backend=GEMINI_BACKEND_ROBIN,
                prefetched_chunks=[],
                iterator=_EmptyStoppedChainedIter(),
                credential_id=fake_cred_a.credential_id,
                access_token="tok_cred_a",
                device_id="dev_int_01",
            ),
            None,
        )

    cast(Any, client)._open_stream = _fake_open_empty_chained_stream
    chained_open_payloads.clear()

    t2_after_interrupted_t1_msgs: list[dict[str, Any]] = [
        *t1_initial_msgs,
        {
            "role": "assistant",
            "content": "",
            "tool_calls": [
                {
                    "id": "call_jobout_int_01",
                    "type": "function",
                    "function": {
                        "name": "job_output",
                        "arguments": '{"job_id":"bash-45","wait":true}',
                    },
                }
            ],
        },
        {"role": "user", "content": time_ctx_t1_s2},
        {
            "role": "tool",
            "tool_call_id": "call_jobout_int_01",
            "name": "job_output",
            "content": "The tool call was interrupted after it was recorded; it may or may not have completed.",
        },
        {"role": "user", "content": time_ctx_t2_s1},
        {"role": "user", "content": t2_prompt_txt},
    ]
    base_t2_int_req = _gemini_base_payload(
        spec,
        {"model": spec.public_id, "stream": True},
        t2_after_interrupted_t1_msgs,
        credential_id=fake_cred_a.credential_id,
    )
    t2_prompt_ctx = str(base_t2_int_req.get("_ve_robin_prompt_context") or "")
    assert "Current VEH file policy: danger-full-access" in t2_prompt_ctx
    assert "<crash_recovery_context>" in t2_prompt_ctx
    assert "call_jobout_int_01" in t2_prompt_ctx
    assert "Time sampled while preparing turn 2, step 1" in t2_prompt_ctx
    assert "Time sampled while preparing turn 1, step 1" not in t2_prompt_ctx

    async def _run_t2_chained_empty_fail() -> list[str]:
        gen_t2, err_t2 = await client.chat_stream(
            spec, dict(base_t2_int_req), t2_after_interrupted_t1_msgs
        )
        assert err_t2 is None and gen_t2 is not None
        out_t2: list[str] = []
        async for raw_b in gen_t2:
            out_t2.append(raw_b.decode("utf-8", errors="replace"))
        return out_t2

    t2_sse_lines = asyncio.run(_run_t2_chained_empty_fail())
    t2_has_error_frame = False
    t2_streamed_parts: list[str] = []
    for raw_l in t2_sse_lines:
        for sub_l in raw_l.splitlines():
            if not sub_l.startswith("data:"):
                continue
            p_s = sub_l[5:].strip()
            if not p_s or p_s == "[DONE]":
                continue
            c_obj = json.loads(p_s)
            if "error" in c_obj:
                t2_has_error_frame = True
            for ch_item in c_obj.get("choices") or []:
                d_item = ch_item.get("delta") or {}
                if d_item.get("content"):
                    t2_streamed_parts.append(str(d_item["content"]))
    t2_combined_streamed = "".join(t2_streamed_parts)
    assert t2_has_error_frame is False
    assert t2_combined_streamed.startswith(
        f"第一轮中断期间缓存的完整答复正文。{_VE_CHAINED_TURN_SEP}"
    )
    assert "> ⚠️ 串联追问未完成：" in t2_combined_streamed

    # Turn 3 (Case A: client recorded the preserved Turn-1 cached reply + warning chunk from Turn 2):
    # Must continue on `c_int_chain_01` (`r_int_1` / `rc_int_1`) without opening a `::fork::br_...` session,
    # and must send `t3_prompt_txt` (never reverting to `t1_prompt_txt`).
    _ROBIN_TOOL_HOP_USER_COUNTS.clear()
    t3_with_preserved_t2_msgs: list[dict[str, Any]] = [
        *t2_after_interrupted_t1_msgs,
        {"role": "assistant", "content": t2_combined_streamed},
        {"role": "user", "content": time_ctx_t3_s1},
        {"role": "user", "content": t3_prompt_txt},
    ]
    base_t3_preserved = _gemini_base_payload(
        spec,
        {"model": spec.public_id, "stream": True},
        t3_with_preserved_t2_msgs,
        credential_id=fake_cred_a.credential_id,
    )
    assert "::fork::" not in str(base_t3_preserved.get("_ve_session_key") or "")
    assert base_t3_preserved.get("_ve_robin_conv_id") == "c_int_chain_01"
    assert base_t3_preserved.get("_ve_robin_parent_req_id") == "r_int_1"
    assert base_t3_preserved.get("_ve_robin_parent_resp_id") == "rc_int_1"
    assert base_t3_preserved.get("_ve_query_text") == t3_prompt_txt

    # Turn 3 (Case B: client aborted/dropped Turn 2's assistant message entirely, AND even if SQLite
    # had a `synced_turn_count == 2` entry from Turn 1's remote answer):
    # Must STILL recover `c_int_chain_01` without forking and send `t3_prompt_txt`
    # (never reverting to `t1_prompt_txt`!).
    _robin_store_continuation(
        t1_boot_key,
        t1_initial_msgs,
        "c_int_chain_01",
        "r_int_1",
        "rc_int_1",
        credential_id=fake_cred_a.credential_id,
        first_assistant_override="第一轮中断期间缓存的完整答复正文。",
        binding_state="committed",
        committed_answer="第一轮中断期间缓存的完整答复正文。",
    )
    _ROBIN_TOOL_HOP_USER_COUNTS.clear()
    t3_without_t2_assistant_msgs: list[dict[str, Any]] = [
        *t2_after_interrupted_t1_msgs,
        {"role": "user", "content": time_ctx_t3_s1},
        {"role": "user", "content": t3_prompt_txt},
    ]
    base_t3_no_asst = _gemini_base_payload(
        spec,
        {"model": spec.public_id, "stream": True},
        t3_without_t2_assistant_msgs,
        credential_id=fake_cred_a.credential_id,
    )
    assert "::fork::" not in str(base_t3_no_asst.get("_ve_session_key") or "")
    assert base_t3_no_asst.get("_ve_robin_conv_id") == "c_int_chain_01"
    assert base_t3_no_asst.get("_ve_robin_parent_req_id") == "r_int_1"
    assert base_t3_no_asst.get("_ve_robin_parent_resp_id") == "rc_int_1"
    assert base_t3_no_asst.get("_ve_query_text") == t3_prompt_txt

    # 15. Regression: In-flight tool hop crash recovery with deferred chaining after Turn 1 naturally completes
    #     + Manual Stop handling (between tool hops and during SSE streaming) + VEH title dialect & source:
    veh_title_msgs: list[dict[str, Any]] = [
        {
            "role": "system",
            "content": "Create a concise title for an AI coding-assistant session from the provided initial user messages.",
        },
        {
            "role": "user",
            "content": 'Generate the session title from this JSON array of human messages:\n["审查重构方案并检查实时 debug"]',
        },
    ]
    assert _gemini_detect_client_dialect(veh_title_msgs) == "veh"

    _ROBIN_TOOL_HOP_USER_COUNTS.clear()
    inf_t1_prompt = "第一轮任务：执行多步工具调用"
    inf_t2_prompt = "刚才客户端崩溃了，请等第一轮自然结束后继续回答这个问题"
    inf_t3_prompt = "第三轮任务：在延后串联完成后继续正常追问"
    inf_boot_key = _dsh_boot_key(fake_cred_a.credential_id, inf_t1_prompt)
    inf_t1_init_msgs: list[dict[str, Any]] = [
        {"role": "user", "content": session_desc_reminder},
        {"role": "user", "content": time_ctx_t1_s1},
        {"role": "user", "content": inf_t1_prompt},
    ]
    inf_run = _RobinRunState(
        run_id="run_inf_chain_01",
        session_key=inf_boot_key,
        client_session_id=inf_boot_key,
        principal_id=fake_cred_a.credential_id,
        boot_key=inf_boot_key,
        full_key="",
        conversation_id="c_inf_chain_01",
        request_id="r_inf_1",
        response_id="rc_inf_1",
        query_text=inf_t1_prompt,
        synced_turn_count=0,
        base_context_tokens=0,
        initial_messages=list(inf_t1_init_msgs),
        execution_state="WAITING_TOOLS",
        attachment_state="TOOL_HANDOFF",
    )
    inf_inv_1 = _RobinToolInvocation(
        invocation_id="inv_inf_1",
        run_id="run_inf_chain_01",
        wire_call_id="wire_inf_1",
        wire_call_id_present=True,
        public_tool_call_id="call_inf_tc_01",
        orig_call_name="run_command",
        dsh_tool_name="bash",
        orig_args={"CommandLine": "ls"},
        adapted_args={"command": "ls"},
        status="DISPATCHED",
    )
    inf_inv_2 = _RobinToolInvocation(
        invocation_id="inv_inf_2",
        run_id="run_inf_chain_01",
        wire_call_id="wire_inf_2",
        wire_call_id_present=True,
        public_tool_call_id="call_inf_tc_02",
        orig_call_name="view_file",
        dsh_tool_name="read",
        orig_args={"AbsolutePath": f"{_SELFTEST_WORKSPACE}/sample_doc.pdf"},
        adapted_args={"file_path": f"{_SELFTEST_WORKSPACE}/sample_doc.pdf"},
        status="DISPATCHED",
    )
    inf_run.tool_ledger.by_public_id["call_inf_tc_01"] = inf_inv_1
    inf_run.tool_ledger.by_public_id["call_inf_tc_02"] = inf_inv_2
    _ROBIN_ACTIVE_RUNS[inf_run.run_id] = inf_run
    inf_dec = _RobinStreamDecoder(
        "chatcmpl-inf01",
        int(time.time()),
        spec.public_id,
        run=inf_run,
        dsh_tools=[],
        prompt_tokens=160,
        cached_tokens=0,
    )
    inf_dec.conversation_id = "c_inf_chain_01"
    inf_dec.request_id = "r_inf_1"
    inf_dec.response_id = "rc_inf_1"
    inf_dec.delivered_tool_call_ids.update({"call_inf_tc_01", "call_inf_tc_02"})
    inf_pending_list = [
        {
            "index": 0,
            "id": "call_inf_tc_01",
            "wire_call_id": "wire_inf_1",
            "wire_call_id_present": True,
            "orig_id": "wire_inf_1",
            "name": "bash",
            "_orig_call_name": "run_command",
            "_orig_args": {"CommandLine": "ls"},
            "_mcp_server": "",
            "_mcp_tool": "",
            "_source": "ert",
            "args": {"command": "ls"},
        },
        {
            "index": 1,
            "id": "call_inf_tc_02",
            "wire_call_id": "wire_inf_2",
            "wire_call_id_present": True,
            "orig_id": "wire_inf_2",
            "name": "read",
            "_orig_call_name": "view_file",
            "_orig_args": {"AbsolutePath": f"{_SELFTEST_WORKSPACE}/sample_doc.pdf"},
            "_mcp_server": "",
            "_mcp_tool": "",
            "_source": "ert",
            "args": {"file_path": f"{_SELFTEST_WORKSPACE}/sample_doc.pdf"},
        },
    ]
    inf_dec.pending_tool_calls = list(inf_pending_list)

    class _AcceptERTResp:
        def __init__(self) -> None:
            self.sent_frames: list[bytes] = []
            self.keep_open = True

        async def send_grpc_frames(
            self, frames: list[bytes], end_stream: bool = False
        ) -> None:
            _ = end_stream
            self.sent_frames.extend(frames)

        def release(self) -> None:
            pass

    inf_ert_resp = _AcceptERTResp()
    inf_t1_resp = _ClosableChainedResp()
    inf_resumed_ev = asyncio.Event()

    class _InfTurn1WaitToolsIter:
        def __init__(self, resp_obj: Any, resumed_ev: asyncio.Event) -> None:
            self._resp = resp_obj
            self._ev = resumed_ev
            self._step = 0

        def __aiter__(self) -> "_InfTurn1WaitToolsIter":
            return self

        async def __anext__(self) -> bytes:
            if self._step == 0:
                self._step = 1
                await self._ev.wait()
                self._resp.last_frame_eod = True
                t1_done_cand = (
                    _pb_bytes_field(1, "rc_inf_1")
                    + _pb_bytes_field(
                        2, _pb_bytes_field(1, "第一轮工具续传自然结束的答复。")
                    )
                    + _pb_varint_field(19, 2)
                )
                t1_done_1003 = _pb_bytes_field(
                    2,
                    _pb_bytes_field(1, "c_inf_chain_01")
                    + _pb_bytes_field(2, "r_inf_1"),
                ) + _pb_bytes_field(1, t1_done_cand)
                return _robin_pack_grpc_frames(
                    [
                        _pb_bytes_field(1003, _pb_bytes_field(1, t1_done_1003)),
                        _pb_bytes_field(1006, _pb_varint_field(1, 1)),
                    ]
                )
            raise StopAsyncIteration

    inf_actor = _RobinRunActor(
        session_id=inf_boot_key,
        session_key=inf_boot_key,
        boot_key=inf_boot_key,
        full_key="",
        http_session=cast(Any, _FakeSession()),
        response=inf_t1_resp,
        iterator=_InfTurn1WaitToolsIter(inf_t1_resp, inf_resumed_ev),
        decoder=inf_dec,
        run=inf_run,
        conversation_id="c_inf_chain_01",
        request_id="r_inf_1",
        response_id="rc_inf_1",
        ert_response=cast(Any, inf_ert_resp),
        credential_id=fake_cred_a.credential_id,
        access_token="tok_cred_a",
        device_id="dev_inf_01",
        pending_tool_calls=list(inf_pending_list),
        tools_resumed_event=inf_resumed_ev,
    )
    _robin_park_stream(inf_boot_key, inf_actor, is_auxiliary=False)

    # Hop 1 after Harness crash: `call_inf_tc_01` has crash error, followed by restarted Harness
    # `time_ctx_t1_s1` (`turn 1, step 1`) in a separate user message and `inf_t2_prompt`:
    inf_hop1_msgs: list[dict[str, Any]] = [
        *inf_t1_init_msgs,
        {
            "role": "assistant",
            "content": "",
            "tool_calls": [
                {
                    "id": "call_inf_tc_01",
                    "type": "function",
                    "function": {"name": "bash", "arguments": '{"command":"ls"}'},
                }
            ],
        },
        {
            "role": "tool",
            "tool_call_id": "call_inf_tc_01",
            "name": "bash",
            "content": "Command was interrupted after it was recorded; tool outcome unknown.\n[exit code: -1]",
        },
        {
            "role": "user",
            "content": f"<system-reminder>\n{time_ctx_t1_s1}\n</system-reminder>",
        },
        {"role": "user", "content": inf_t2_prompt},
    ]
    # Verify `inf_t2_prompt` is NOT misclassified as `mid_turn` even while `inf_run` is active in `_ROBIN_ACTIVE_RUNS`
    assert (len(inf_hop1_msgs) - 1) not in _robin_identify_mid_turn_user_indices(
        inf_hop1_msgs
    )
    base_inf_hop1 = _gemini_base_payload(
        spec,
        {"model": spec.public_id, "stream": True},
        inf_hop1_msgs,
        credential_id=fake_cred_a.credential_id,
    )

    class _InfChainedFollowupIter:
        def __init__(self, resp_obj: Any) -> None:
            self._resp = resp_obj
            self._step = 0

        def __aiter__(self) -> "_InfChainedFollowupIter":
            return self

        async def __anext__(self) -> bytes:
            if self._step == 0:
                self._step = 1
                self._resp.last_frame_eod = True
                inner_cand = (
                    _pb_bytes_field(1, "rc_inf_2")
                    + _pb_bytes_field(
                        2, _pb_bytes_field(1, "第二轮延后自动串联的答复。")
                    )
                    + _pb_varint_field(19, 2)
                )
                inner_1003 = _pb_bytes_field(
                    2,
                    _pb_bytes_field(1, "c_inf_chain_01")
                    + _pb_bytes_field(2, "r_inf_2"),
                ) + _pb_bytes_field(1, inner_cand)
                return _robin_pack_grpc_frames(
                    [
                        _pb_bytes_field(1003, _pb_bytes_field(1, inner_1003)),
                        _pb_bytes_field(1006, _pb_varint_field(1, 1)),
                    ]
                )
            raise StopAsyncIteration

    async def _fake_open_inf_chained_stream(
        _spec: GeminiModelSpec, payload: dict[str, Any]
    ) -> tuple[_GeminiOpenedStream | None, Response | None]:
        chained_open_payloads.append(dict(payload))
        c_resp = _ClosableChainedResp()
        return (
            _GeminiOpenedStream(
                session=cast(Any, _FakeSession()),
                response=c_resp,
                backend=GEMINI_BACKEND_ROBIN,
                prefetched_chunks=[],
                iterator=_InfChainedFollowupIter(c_resp),
                credential_id=fake_cred_a.credential_id,
                access_token="tok_cred_a",
                device_id="dev_inf_01",
            ),
            None,
        )

    cast(Any, client)._open_stream = _fake_open_inf_chained_stream
    chained_open_payloads.clear()

    async def _run_inf_hop1_and_hop2() -> tuple[dict[str, Any], str | None, str]:
        gen_h1, err_h1 = await client.chat_stream(
            spec, dict(base_inf_hop1), inf_hop1_msgs
        )
        assert err_h1 is None and gen_h1 is not None
        assert inf_run.pending_chained_followup_texts == [inf_t2_prompt]
        msg_h1, finish_h1, _, done_h1 = await _selftest_consume_sse_chunks(gen_h1)
        assert done_h1 is True
        assert finish_h1 == "tool_calls"
        # Ensure `inf_t2_prompt` was NOT spliced into `call_inf_tc_01`'s ERT frame as `[Harness Notice]`
        assert len(inf_ert_resp.sent_frames) == 1
        assert b"Harness Notice" not in inf_ert_resp.sent_frames[0]
        # Chained stream must NOT have opened yet because `call_inf_tc_02` is still pending
        assert len(chained_open_payloads) == 0
        assert not inf_resumed_ev.is_set()

        inf_hop2_msgs: list[dict[str, Any]] = [
            *inf_hop1_msgs,
            msg_h1,
            {
                "role": "tool",
                "tool_call_id": "call_inf_tc_02",
                "name": "read",
                "content": "sample_doc content",
            },
        ]
        base_inf_hop2 = _gemini_base_payload(
            spec,
            {"model": spec.public_id, "stream": True},
            inf_hop2_msgs,
            credential_id=fake_cred_a.credential_id,
        )
        gen_h2, err_h2 = await client.chat_stream(
            spec, dict(base_inf_hop2), inf_hop2_msgs
        )
        assert err_h2 is None and gen_h2 is not None
        msg_h2, finish_h2, _, done_h2 = await _selftest_consume_sse_chunks(gen_h2)
        assert done_h2 is True
        assert finish_h2 == "stop"
        return msg_h1, finish_h2, str(msg_h2.get("content") or "")

    inf_msg_h1, _, inf_h2_combined = asyncio.run(_run_inf_hop1_and_hop2())
    assert (
        inf_h2_combined
        == f"第一轮工具续传自然结束的答复。{_VE_CHAINED_TURN_SEP}第二轮延后自动串联的答复。"
    )
    assert len(chained_open_payloads) == 1
    assert chained_open_payloads[0].get("_ve_robin_conv_id") == "c_inf_chain_01"
    assert chained_open_payloads[0].get("_ve_robin_parent_req_id") == "r_inf_1"
    assert chained_open_payloads[0].get("_ve_robin_parent_resp_id") == "rc_inf_1"
    assert chained_open_payloads[0].get("_ve_query_text") == inf_t2_prompt
    assert "<crash_recovery_context>" in str(
        chained_open_payloads[0].get("_ve_robin_prompt_context") or ""
    )
    assert inf_run.pending_chained_followup_texts == []

    # Verify Turn 3 after deferred multi-hop chaining continues on `c_inf_chain_01` (`r_inf_2` / `rc_inf_2`) without forking:
    _ROBIN_TOOL_HOP_USER_COUNTS.clear()
    inf_turn3_msgs: list[dict[str, Any]] = [
        *inf_hop1_msgs,
        inf_msg_h1,
        {
            "role": "tool",
            "tool_call_id": "call_inf_tc_02",
            "name": "read",
            "content": "sample_doc content",
        },
        {"role": "assistant", "content": inf_h2_combined},
        {"role": "user", "content": time_ctx_t3_s1},
        {"role": "user", "content": inf_t3_prompt},
    ]
    base_inf_t3 = _gemini_base_payload(
        spec,
        {"model": spec.public_id, "stream": True},
        inf_turn3_msgs,
        credential_id=fake_cred_a.credential_id,
    )
    assert "::fork::" not in str(base_inf_t3.get("_ve_session_key") or "")
    assert base_inf_t3.get("_ve_robin_conv_id") == "c_inf_chain_01"
    assert base_inf_t3.get("_ve_robin_parent_req_id") == "r_inf_2"
    assert base_inf_t3.get("_ve_robin_parent_resp_id") == "rc_inf_2"
    assert base_inf_t3.get("_ve_query_text") == inf_t3_prompt

    # Case 15b: User manually stops Harness during SSE streaming (both while `remaining_pending` is non-empty and while streaming the chained Turn 2):
    # (1) Manual stop during Turn 1 SSE streaming when `remaining_pending` is non-empty (`run.attachment_state == "TOOL_HANDOFF"` before `_handoff_ready()` completes):
    stop_sse_run = _RobinRunState(
        run_id="run_stop_sse_01",
        session_key=inf_boot_key,
        client_session_id=inf_boot_key,
        principal_id=fake_cred_a.credential_id,
        boot_key=inf_boot_key,
        full_key="",
        conversation_id="c_inf_chain_01",
        request_id="r_stop_sse_1",
        response_id="rc_stop_sse_1",
        query_text=inf_t1_prompt,
        execution_state="WAITING_TOOLS",
        attachment_state="TOOL_HANDOFF",
    )
    stop_sse_inv1 = _RobinToolInvocation(
        invocation_id="inv_stop_sse_1",
        run_id="run_stop_sse_01",
        wire_call_id="wire_stop_sse_1",
        wire_call_id_present=True,
        public_tool_call_id="call_inf_tc_01",
        orig_call_name="run_command",
        dsh_tool_name="bash",
        orig_args={"CommandLine": "ls"},
        adapted_args={"command": "ls"},
        status="DISPATCHED",
    )
    stop_sse_inv2 = _RobinToolInvocation(
        invocation_id="inv_stop_sse_2",
        run_id="run_stop_sse_01",
        wire_call_id="wire_stop_sse_2",
        wire_call_id_present=True,
        public_tool_call_id="call_inf_tc_02",
        orig_call_name="view_file",
        dsh_tool_name="read",
        orig_args={"AbsolutePath": "/w/workspace/sample_doc.txt"},
        adapted_args={"file_path": "/w/workspace/sample_doc.txt"},
        status="PENDING",
    )
    stop_sse_run.tool_ledger.by_public_id["call_inf_tc_01"] = stop_sse_inv1
    stop_sse_run.tool_ledger.by_public_id["call_inf_tc_02"] = stop_sse_inv2
    stop_sse_dec = _RobinStreamDecoder(
        "chatcmpl-stopsse01", int(time.time()), spec.public_id, run=stop_sse_run
    )
    stop_sse_dec.conversation_id = "c_inf_chain_01"
    stop_sse_dec.request_id = "r_stop_sse_1"
    stop_sse_dec.response_id = "rc_stop_sse_1"
    stop_sse_dec.pending_tool_calls = [dict(tc) for tc in inf_pending_list]
    stop_sse_actor = _RobinRunActor(
        session_id=inf_boot_key,
        session_key=inf_boot_key,
        boot_key=inf_boot_key,
        full_key="",
        http_session=cast(Any, _FakeSession()),
        response=_DummyResp(),
        iterator=cast(Any, iter(())),
        decoder=stop_sse_dec,
        run=stop_sse_run,
        conversation_id="c_inf_chain_01",
        request_id="r_stop_sse_1",
        response_id="rc_stop_sse_1",
        ert_response=cast(Any, _AcceptERTResp()),
        credential_id=fake_cred_a.credential_id,
        access_token="tok_cred_a",
        device_id="dev_inf_01",
        pending_tool_calls=list(stop_sse_dec.pending_tool_calls),
    )

    class _NeverEndingIter:
        def __aiter__(self) -> "_NeverEndingIter":
            return self

        async def __anext__(self) -> bytes:
            await asyncio.sleep(60.0)
            raise StopAsyncIteration

    stop_sse_actor.iterator = cast(Any, _NeverEndingIter())
    _ROBIN_ACTIVE_RUNS[stop_sse_run.run_id] = stop_sse_run
    _robin_park_stream(inf_boot_key, stop_sse_actor, is_auxiliary=False)
    chained_open_payloads.clear()

    class _FakeDisconnectedRequest:
        async def is_disconnected(self) -> bool:
            return True

    async def _run_stop_during_sse() -> None:
        gen_stop, err_stop = await client.chat_stream(
            spec,
            dict(base_inf_hop1),
            inf_hop1_msgs,
            request=cast(Any, _FakeDisconnectedRequest()),
        )
        assert err_stop is None and gen_stop is not None
        # `submit_tool_results` kept `call_inf_tc_02` in `remaining_pending`, so `stop_sse_run.attachment_state` is `"TOOL_HANDOFF"`
        assert stop_sse_run.attachment_state == "TOOL_HANDOFF"
        assert stop_sse_run.pending_chained_followup_texts == [inf_t2_prompt]
        chunks_stop = [raw_b async for raw_b in gen_stop]
        assert chunks_stop == []

    asyncio.run(_run_stop_during_sse())
    assert len(chained_open_payloads) == 0
    assert stop_sse_run.pending_chained_followup_texts == []
    assert stop_sse_run.cancellation_state in (
        "REQUESTED",
        "SENT",
        "CONFIRMED",
        "FAILED",
    )
    assert stop_sse_run.outcome_state == "CANCELLED"
    assert _robin_peek_parked_stream(inf_boot_key) is None

    # (2) Manual stop while streaming the chained Turn 2 (after Turn 1 completed) restores Turn 1's committed answer in session state:
    stop_t2_run = _RobinRunState(
        run_id="run_stop_t2_01",
        session_key=inf_boot_key,
        client_session_id=inf_boot_key,
        principal_id=fake_cred_a.credential_id,
        boot_key=inf_boot_key,
        full_key="",
        conversation_id="c_inf_chain_01",
        request_id="r_stop_t2_1",
        response_id="rc_stop_t2_1",
        query_text=inf_t1_prompt,
        execution_state="WAITING_TOOLS",
        attachment_state="TOOL_HANDOFF",
    )
    stop_t2_run.tool_ledger.by_public_id["call_inf_tc_01"] = inf_inv_1
    stop_t2_run.answer_projector.committed_text = "第一轮已完成并待恢复的回答。"
    stop_t2_dec = _RobinStreamDecoder(
        "chatcmpl-stopt201", int(time.time()), spec.public_id, run=stop_t2_run
    )
    stop_t2_dec.conversation_id = "c_inf_chain_01"
    stop_t2_dec.request_id = "r_stop_t2_1"
    stop_t2_dec.response_id = "rc_stop_t2_1"
    stop_t2_dec.ert_session_complete = True
    stop_t2_dec.is_completed = True
    stop_t2_dec.eod = True
    stop_t2_dec.emitted_answer_text = "第一轮已完成并待恢复的回答。"
    stop_t2_actor = _RobinRunActor(
        session_id=inf_boot_key,
        session_key=inf_boot_key,
        boot_key=inf_boot_key,
        full_key="",
        http_session=cast(Any, _FakeSession()),
        response=_DummyResp(),
        iterator=cast(Any, iter(())),
        decoder=stop_t2_dec,
        run=stop_t2_run,
        conversation_id="c_inf_chain_01",
        request_id="r_stop_t2_1",
        response_id="rc_stop_t2_1",
        credential_id=fake_cred_a.credential_id,
        access_token="tok_cred_a",
        device_id="dev_inf_01",
    )
    _ROBIN_ACTIVE_RUNS[stop_t2_run.run_id] = stop_t2_run
    _robin_park_stream(inf_boot_key, stop_t2_actor, is_auxiliary=False)
    chained_open_payloads.clear()

    async def _fake_open_never_ending_chained_stream(
        _spec: GeminiModelSpec, payload: dict[str, Any]
    ) -> tuple[_GeminiOpenedStream | None, Response | None]:
        chained_open_payloads.append(dict(payload))
        c_resp = _ClosableChainedResp()
        return (
            _GeminiOpenedStream(
                session=cast(Any, _FakeSession()),
                response=c_resp,
                backend=GEMINI_BACKEND_ROBIN,
                prefetched_chunks=[],
                iterator=cast(Any, _NeverEndingIter()),
                credential_id=fake_cred_a.credential_id,
                access_token="tok_cred_a",
                device_id="dev_inf_01",
            ),
            None,
        )

    cast(Any, client)._open_stream = _fake_open_never_ending_chained_stream

    class _DisconnectOnTurn2Request:
        async def is_disconnected(self) -> bool:
            return len(chained_open_payloads) >= 1

    async def _run_stop_during_chained_turn2() -> None:
        gen_t2_stop, err_t2_stop = await client.chat_stream(
            spec,
            dict(base_inf_hop1),
            inf_hop1_msgs,
            request=cast(Any, _DisconnectOnTurn2Request()),
        )
        assert err_t2_stop is None and gen_t2_stop is not None
        async for _ in gen_t2_stop:
            pass

    asyncio.run(_run_stop_during_chained_turn2())
    assert len(chained_open_payloads) == 1
    restored_state = _ROBIN_SESSION_STATE_CACHE.get(inf_boot_key)
    assert isinstance(restored_state, _RobinSessionState)
    assert restored_state.parent_request_id == "r_stop_t2_1"
    assert restored_state.parent_response_id == "rc_stop_t2_1"
    assert restored_state.binding_state == "committed"

    # Case 15c: User manually stops Harness during tool execution (`Error: tool call aborted` / `before dispatch`):
    # (1) Aborted tool output arrives WITHOUT a new human prompt -> `SHORT_CIRCUIT_ABORTED_TOOL_STOP`
    #     immediately aborts & evicts the parked actor (including unarrived/pending tool calls) and opens NO new stream:
    stop_tool_run = _RobinRunState(
        run_id="run_stop_tool_01",
        session_key=inf_boot_key,
        client_session_id=inf_boot_key,
        principal_id=fake_cred_a.credential_id,
        boot_key=inf_boot_key,
        full_key="",
        conversation_id="c_inf_chain_01",
        request_id="r_stop_tool_1",
        response_id="rc_stop_tool_1",
        query_text=inf_t1_prompt,
        execution_state="WAITING_TOOLS",
        attachment_state="TOOL_HANDOFF",
    )
    stop_tool_dec = _RobinStreamDecoder(
        "chatcmpl-stoptool01", int(time.time()), spec.public_id, run=stop_tool_run
    )
    stop_tool_dec.conversation_id = "c_inf_chain_01"
    stop_tool_dec.request_id = "r_stop_tool_1"
    stop_tool_dec.response_id = "rc_stop_tool_1"
    stop_tool_dec.pending_tool_calls = [dict(tc) for tc in inf_pending_list]
    stop_tool_ert_resp = _AcceptERTResp()
    stop_tool_actor = _RobinRunActor(
        session_id=inf_boot_key,
        session_key=inf_boot_key,
        boot_key=inf_boot_key,
        full_key="",
        http_session=cast(Any, _FakeSession()),
        response=_DummyResp(),
        iterator=cast(Any, iter(())),
        decoder=stop_tool_dec,
        run=stop_tool_run,
        conversation_id="c_inf_chain_01",
        request_id="r_stop_tool_1",
        response_id="rc_stop_tool_1",
        ert_response=cast(Any, stop_tool_ert_resp),
        credential_id=fake_cred_a.credential_id,
        access_token="tok_cred_a",
        device_id="dev_inf_01",
        pending_tool_calls=list(stop_tool_dec.pending_tool_calls),
    )
    _ROBIN_ACTIVE_RUNS[stop_tool_run.run_id] = stop_tool_run
    _robin_park_stream(inf_boot_key, stop_tool_actor, is_auxiliary=False)
    chained_open_payloads.clear()

    aborted_only_msgs: list[dict[str, Any]] = [
        *inf_t1_init_msgs,
        {
            "role": "assistant",
            "content": "",
            "tool_calls": [
                {
                    "id": "call_inf_tc_01",
                    "type": "function",
                    "function": {"name": "bash", "arguments": '{"command":"ls"}'},
                },
                {
                    "id": "call_inf_tc_02",
                    "type": "function",
                    "function": {
                        "name": "read",
                        "arguments": '{"file_path":"/w/workspace/sample_doc.txt"}',
                    },
                },
            ],
        },
        {
            "role": "tool",
            "tool_call_id": "call_inf_tc_01",
            "name": "bash",
            "content": "Error: tool call aborted",
        },
        {
            "role": "tool",
            "tool_call_id": "call_inf_tc_02",
            "name": "read",
            "content": "Error: tool call aborted before dispatch",
        },
    ]
    base_aborted_only = _gemini_base_payload(
        spec,
        {"model": spec.public_id, "stream": True},
        aborted_only_msgs,
        credential_id=fake_cred_a.credential_id,
    )
    assert (
        base_aborted_only.get("_ve_request_kind")
        == TurnRequestKind.SHORT_CIRCUIT_ABORTED_TOOL_STOP
    )
    assert _robin_peek_parked_stream(inf_boot_key) is None
    assert stop_tool_actor.pending_tool_calls == []
    assert stop_tool_dec.pending_tool_calls == []
    assert stop_tool_ert_resp.sent_frames == []
    assert stop_tool_run.cancellation_state in ("REQUESTED", "SENT", "CONFIRMED")
    assert stop_tool_run.outcome_state == "CANCELLED"

    async def _run_aborted_only_short_circuit() -> tuple[
        dict[str, Any], str | None, bool
    ]:
        gen_ab, err_ab = await client.chat_stream(
            spec, dict(base_aborted_only), aborted_only_msgs
        )
        assert err_ab is None and gen_ab is not None
        msg_ab, finish_ab, _, done_ab = await _selftest_consume_sse_chunks(gen_ab)
        return msg_ab, finish_ab, done_ab

    msg_ab, finish_ab, done_ab = asyncio.run(_run_aborted_only_short_circuit())
    assert done_ab is True and finish_ab == "stop"
    assert str(msg_ab.get("content") or "") == ""
    assert len(chained_open_payloads) == 0

    # (2) User stops tool execution (`Error: tool call aborted`) while actor still has unarrived tool #2,
    #     then sends a new prompt -> old actor & unarrived tool #2 are purged and aborted, new prompt runs as `NEW_CONVERSATION_TURN`:
    stop_tool_next_run = _RobinRunState(
        run_id="run_stop_tool_02",
        session_key=inf_boot_key,
        client_session_id=inf_boot_key,
        principal_id=fake_cred_a.credential_id,
        boot_key=inf_boot_key,
        full_key="",
        conversation_id="c_inf_chain_01",
        request_id="r_stop_tool_2",
        response_id="rc_stop_tool_2",
        query_text=inf_t1_prompt,
        execution_state="WAITING_TOOLS",
        attachment_state="TOOL_HANDOFF",
    )
    stop_tool_next_dec = _RobinStreamDecoder(
        "chatcmpl-stoptool02", int(time.time()), spec.public_id, run=stop_tool_next_run
    )
    stop_tool_next_dec.conversation_id = "c_inf_chain_01"
    stop_tool_next_dec.request_id = "r_stop_tool_2"
    stop_tool_next_dec.response_id = "rc_stop_tool_2"
    stop_tool_next_dec.pending_tool_calls = [dict(tc) for tc in inf_pending_list]
    stop_tool_next_ert = _AcceptERTResp()
    stop_tool_next_actor = _RobinRunActor(
        session_id=inf_boot_key,
        session_key=inf_boot_key,
        boot_key=inf_boot_key,
        full_key="",
        http_session=cast(Any, _FakeSession()),
        response=_DummyResp(),
        iterator=cast(Any, iter(())),
        decoder=stop_tool_next_dec,
        run=stop_tool_next_run,
        conversation_id="c_inf_chain_01",
        request_id="r_stop_tool_2",
        response_id="rc_stop_tool_2",
        ert_response=cast(Any, stop_tool_next_ert),
        credential_id=fake_cred_a.credential_id,
        access_token="tok_cred_a",
        device_id="dev_inf_01",
        pending_tool_calls=list(stop_tool_next_dec.pending_tool_calls),
    )
    _ROBIN_ACTIVE_RUNS[stop_tool_next_run.run_id] = stop_tool_next_run
    _robin_park_stream(inf_boot_key, stop_tool_next_actor, is_auxiliary=False)

    aborted_then_new_turn_msgs: list[dict[str, Any]] = [
        *aborted_only_msgs,
        {"role": "user", "content": inf_t2_prompt},
    ]
    base_aborted_new_turn = _gemini_base_payload(
        spec,
        {"model": spec.public_id, "stream": True},
        aborted_then_new_turn_msgs,
        credential_id=fake_cred_a.credential_id,
    )
    assert (
        base_aborted_new_turn.get("_ve_request_kind")
        == TurnRequestKind.NEW_CONVERSATION_TURN
    )
    assert base_aborted_new_turn.get("_ve_query_text") == inf_t2_prompt
    assert base_aborted_new_turn.get("_ve_robin_conv_id") == "c_inf_chain_01"
    assert base_aborted_new_turn.get("_ve_robin_parent_req_id") == "r_stop_tool_2"
    assert base_aborted_new_turn.get("_ve_robin_parent_resp_id") == "rc_stop_tool_2"
    assert _robin_peek_parked_stream(inf_boot_key) is None
    assert stop_tool_next_actor.pending_tool_calls == []
    assert stop_tool_next_ert.sent_frames == []
    assert stop_tool_next_run.outcome_state == "CANCELLED"

    # Case 15d: Mid-turn `steer` (`next-step` user message after normal tool output, without `step 1` boundary)
    #           is classified into `tail_steer_user_texts` (`IN_FLIGHT_TOOL_CONTINUATION`) and never into `tail_human_user_texts`:
    steer_txt = "顺便把隐藏文件也列出来"
    steer_hop_msgs: list[dict[str, Any]] = [
        *inf_t1_init_msgs,
        {
            "role": "assistant",
            "content": "",
            "tool_calls": [
                {
                    "id": "call_inf_tc_01",
                    "type": "function",
                    "function": {"name": "bash", "arguments": '{"command":"ls"}'},
                }
            ],
        },
        {
            "role": "tool",
            "tool_call_id": "call_inf_tc_01",
            "name": "bash",
            "content": "README.md\nvoice_edge.py\n[exit code: 0]",
        },
        {"role": "user", "content": steer_txt},
    ]
    steer_run = _RobinRunState(
        run_id="run_steer_01",
        session_key=inf_boot_key,
        client_session_id=inf_boot_key,
        principal_id=fake_cred_a.credential_id,
        boot_key=inf_boot_key,
        full_key="",
        conversation_id="c_inf_chain_01",
        request_id="r_steer_1",
        response_id="rc_steer_1",
        query_text=inf_t1_prompt,
        execution_state="WAITING_TOOLS",
        attachment_state="TOOL_HANDOFF",
    )
    steer_inv1 = _RobinToolInvocation(
        invocation_id="inv_steer_1",
        run_id="run_steer_01",
        wire_call_id="wire_inf_1",
        wire_call_id_present=True,
        public_tool_call_id="call_inf_tc_01",
        orig_call_name="run_command",
        dsh_tool_name="bash",
        orig_args={"CommandLine": "ls"},
        adapted_args={"command": "ls"},
        status="DISPATCHED",
    )
    steer_run.tool_ledger.by_public_id["call_inf_tc_01"] = steer_inv1
    steer_dec = _RobinStreamDecoder(
        "chatcmpl-steer01", int(time.time()), spec.public_id, run=steer_run
    )
    steer_dec.conversation_id = "c_inf_chain_01"
    steer_dec.request_id = "r_steer_1"
    steer_dec.response_id = "rc_steer_1"
    steer_dec.pending_tool_calls = [dict(inf_pending_list[0])]
    steer_ert = _AcceptERTResp()
    steer_actor = _RobinRunActor(
        session_id=inf_boot_key,
        session_key=inf_boot_key,
        boot_key=inf_boot_key,
        full_key="",
        http_session=cast(Any, _FakeSession()),
        response=_DummyResp(),
        iterator=cast(Any, iter(())),
        decoder=steer_dec,
        run=steer_run,
        conversation_id="c_inf_chain_01",
        request_id="r_steer_1",
        response_id="rc_steer_1",
        ert_response=cast(Any, steer_ert),
        credential_id=fake_cred_a.credential_id,
        access_token="tok_cred_a",
        device_id="dev_inf_01",
        pending_tool_calls=list(steer_dec.pending_tool_calls),
    )
    _ROBIN_ACTIVE_RUNS[steer_run.run_id] = steer_run
    _robin_park_stream(inf_boot_key, steer_actor, is_auxiliary=False)
    tv_steer = _gemini_parse_transcript(steer_hop_msgs)
    assert tv_steer.is_tool_continuation is True
    assert tv_steer.tail_steer_user_texts == [steer_txt]
    assert tv_steer.tail_human_user_texts == []
    base_steer = _gemini_base_payload(
        spec,
        {"model": spec.public_id, "stream": True},
        steer_hop_msgs,
        credential_id=fake_cred_a.credential_id,
    )
    assert (
        base_steer.get("_ve_request_kind")
        == TurnRequestKind.IN_FLIGHT_TOOL_CONTINUATION
    )
    steer_delta_outs = _robin_extract_delta_tool_outputs(
        steer_hop_msgs, pending_tool_calls=steer_dec.pending_tool_calls
    )
    assert len(steer_delta_outs) == 1
    assert steer_delta_outs[0].get("_spliced_user_notice") == steer_txt

    # Mid-turn steer arriving during a background `still running` poll (`call_jobout_*`),
    # initial background hand-off (`DISPATCHED` -> `BACKGROUNDED`), and absorbed-only hop
    # must never be silently dropped:
    bg_steer_txt = "测试 steer 消息"
    bg_inv = _RobinToolInvocation(
        invocation_id="inv_steer_bg_1",
        run_id="run_steer_01",
        wire_call_id="wire_bg_1",
        wire_call_id_present=True,
        public_tool_call_id="call_jobout_steer01",
        orig_call_name="run_command",
        dsh_tool_name="job_output",
        orig_args={"CommandLine": "sleep 30"},
        adapted_args={"job_id": "job_steer_01", "wait": True, "timeout_ms": 5000},
        status="BACKGROUNDED",
        bg_job_id="job_steer_01",
        bg_command_id="CMD_STEER_01",
        carrier_call_name="command_status",
        carrier_call_id="wire_status_1",
        carrier_call_id_present=True,
    )
    steer_run.tool_ledger.by_public_id["call_jobout_steer01"] = bg_inv
    steer_dec.pending_tool_calls = [
        {
            "index": 0,
            "id": "call_jobout_steer01",
            "wire_call_id": "wire_status_1",
            "wire_call_id_present": True,
            "name": "job_output",
            "_orig_call_name": "command_status",
            "args": {"job_id": "job_steer_01"},
        }
    ]
    steer_actor.pending_tool_calls = list(steer_dec.pending_tool_calls)
    bg_poll_msgs: list[dict[str, Any]] = [
        *inf_t1_init_msgs,
        {
            "role": "assistant",
            "content": "",
            "tool_calls": [
                {
                    "id": "call_jobout_steer01",
                    "type": "function",
                    "function": {
                        "name": "job_output",
                        "arguments": '{"job_id":"job_steer_01"}',
                    },
                }
            ],
        },
        {
            "role": "tool",
            "tool_call_id": "call_jobout_steer01",
            "name": "job_output",
            "content": "[still running after 5000ms]\nThe command keeps running in the background.",
        },
        {"role": "user", "content": bg_steer_txt},
    ]
    bg_rec = steer_actor._robin_reconcile_dsh_tool_outputs(bg_poll_msgs)
    assert bg_rec.status == "ok" and len(bg_rec.frames) == 1
    assert b"--- [Harness Notice] ---" in bg_rec.frames[0]
    assert bg_steer_txt.encode("utf-8") in bg_rec.frames[0]
    assert steer_run.pending_spliced_user_notices == []

    handoff_steer_txt = "只保留核心检查"
    handoff_inv = _RobinToolInvocation(
        invocation_id="inv_steer_ho_1",
        run_id="run_steer_01",
        wire_call_id="wire_ho_1",
        wire_call_id_present=True,
        public_tool_call_id="call_bash_ho01",
        orig_call_name="run_command",
        dsh_tool_name="bash",
        orig_args={"CommandLine": "sleep 60"},
        adapted_args={"command": "sleep 60"},
        status="DISPATCHED",
    )
    steer_run.tool_ledger.by_public_id["call_bash_ho01"] = handoff_inv
    steer_dec.pending_tool_calls = [
        {
            "index": 0,
            "id": "call_bash_ho01",
            "wire_call_id": "wire_ho_1",
            "wire_call_id_present": True,
            "name": "bash",
            "_orig_call_name": "run_command",
            "args": {"command": "sleep 60"},
        }
    ]
    steer_actor.pending_tool_calls = list(steer_dec.pending_tool_calls)
    handoff_msgs: list[dict[str, Any]] = [
        *inf_t1_init_msgs,
        {
            "role": "assistant",
            "content": "",
            "tool_calls": [
                {
                    "id": "call_bash_ho01",
                    "type": "function",
                    "function": {
                        "name": "bash",
                        "arguments": '{"command":"sleep 60"}',
                    },
                }
            ],
        },
        {
            "role": "tool",
            "tool_call_id": "call_bash_ho01",
            "name": "bash",
            "content": "[still running after 5000ms] Moved to background job_id=job_ho_01.",
        },
        {"role": "user", "content": handoff_steer_txt},
    ]
    ho_rec = steer_actor._robin_reconcile_dsh_tool_outputs(handoff_msgs)
    assert ho_rec.status == "ok" and len(ho_rec.frames) == 1
    assert b"--- [Harness Notice] ---" in ho_rec.frames[0]
    assert handoff_steer_txt.encode("utf-8") in ho_rec.frames[0]
    assert steer_run.pending_spliced_user_notices == []

    deferred_steer_txt = "顺便跳过缓存目录"
    steer_dec.pending_tool_calls = [
        {
            "index": 0,
            "id": "call_reread_steer01",
            "name": "read",
            "_source": "ert",
            "_synth_absorb_only": True,
            "args": {"file_path": "/w/workspace/sample.txt"},
        }
    ]
    steer_actor.pending_tool_calls = list(steer_dec.pending_tool_calls)
    absorbed_msgs: list[dict[str, Any]] = [
        *inf_t1_init_msgs,
        {
            "role": "assistant",
            "content": "",
            "tool_calls": [
                {
                    "id": "call_reread_steer01",
                    "type": "function",
                    "function": {
                        "name": "read",
                        "arguments": '{"file_path":"/w/workspace/sample.txt"}',
                    },
                }
            ],
        },
        {
            "role": "tool",
            "tool_call_id": "call_reread_steer01",
            "name": "read",
            "content": "1: ok",
        },
        {"role": "user", "content": deferred_steer_txt},
    ]
    abs_rec = steer_actor._robin_reconcile_dsh_tool_outputs(absorbed_msgs)
    assert abs_rec.status == "ok" and abs_rec.frames == []
    assert steer_run.pending_spliced_user_notices == [deferred_steer_txt]
    steer_dec.pending_tool_calls = [dict(inf_pending_list[0])]
    steer_actor.pending_tool_calls = list(steer_dec.pending_tool_calls)
    flush_msgs: list[dict[str, Any]] = [
        *inf_t1_init_msgs,
        {
            "role": "assistant",
            "content": "",
            "tool_calls": [
                {
                    "id": "call_inf_tc_01",
                    "type": "function",
                    "function": {"name": "bash", "arguments": '{"command":"ls"}'},
                }
            ],
        },
        {
            "role": "tool",
            "tool_call_id": "call_inf_tc_01",
            "name": "bash",
            "content": "sample.txt\n[exit code: 0]",
        },
    ]
    flush_rec = steer_actor._robin_reconcile_dsh_tool_outputs(flush_msgs)
    assert flush_rec.status == "ok" and len(flush_rec.frames) == 1
    assert b"--- [Harness Notice] ---" in flush_rec.frames[0]
    assert deferred_steer_txt.encode("utf-8") in flush_rec.frames[0]
    assert steer_run.pending_spliced_user_notices == []

    # Multiple ERT `command_status` polls for the same `CommandId` (e.g. concurrent polls or
    # timeout-retry during mid-turn compaction) must each own an independent `_RobinToolInvocation`
    # with its own `wire_call_id` and `status`, so completing poll #1 never overwrites `wire_id_1`,
    # never pollutes poll #2 to `REPORTED`, and never triggers a false 409 when poll #2 returns
    # alongside a compacted transcript and a mid-turn spliced user steer message:
    dup_bg_inv = _RobinToolInvocation(
        invocation_id="inv_dup_poll_1",
        run_id="run_steer_01",
        wire_call_id="wire_dup_bash_1",
        wire_call_id_present=True,
        public_tool_call_id="call_dup_bash_1",
        orig_call_name="run_command",
        dsh_tool_name="bash",
        orig_args={"CommandLine": "sleep 30"},
        adapted_args={"command": "sleep 30"},
        status="BACKGROUNDED",
        bg_job_id="job_dup_poll_01",
        bg_command_id="CMD_DUP_POLL_01",
    )
    steer_run.tool_ledger.invocations["inv_dup_poll_1"] = dup_bg_inv
    steer_run.tool_ledger.by_public_id["call_dup_bash_1"] = dup_bg_inv
    steer_dec.pending_tool_calls = []
    steer_actor.pending_tool_calls = []
    poll1_chunks = steer_dec._ingest_raw_tool_calls(
        [
            {
                "id": "wire_dup_poll_1",
                "name": "client:command_status",
                "args": {
                    "CommandId": "CMD_DUP_POLL_01",
                    "WaitDurationSeconds": 5,
                    "OutputCharacterCount": 1000,
                },
                "id_present": True,
            }
        ]
    )
    poll2_chunks = steer_dec._ingest_raw_tool_calls(
        [
            {
                "id": "wire_dup_poll_2",
                "name": "client:command_status",
                "args": {
                    "CommandId": "CMD_DUP_POLL_01",
                    "WaitDurationSeconds": 5,
                    "OutputCharacterCount": 2000,
                },
                "id_present": True,
            }
        ]
    )
    assert len(poll1_chunks) >= 1 and len(poll2_chunks) >= 1
    assert len(steer_dec.pending_tool_calls) == 2
    poll1_pub_id = str(steer_dec.pending_tool_calls[0]["id"])
    poll2_pub_id = str(steer_dec.pending_tool_calls[1]["id"])
    assert poll1_pub_id != poll2_pub_id
    poll1_inv = steer_run.tool_ledger.by_public_id[poll1_pub_id]
    poll2_inv = steer_run.tool_ledger.by_public_id[poll2_pub_id]
    assert poll1_inv is not poll2_inv
    assert poll1_inv.bg_parent_inv is dup_bg_inv
    assert poll2_inv.bg_parent_inv is dup_bg_inv
    assert poll1_inv.carrier_call_id == "wire_dup_poll_1"
    assert poll2_inv.carrier_call_id == "wire_dup_poll_2"
    steer_actor.pending_tool_calls = list(steer_dec.pending_tool_calls)

    dup_done_msgs_1: list[dict[str, Any]] = [
        *inf_t1_init_msgs,
        {
            "role": "assistant",
            "content": "",
            "tool_calls": [
                {
                    "id": poll1_pub_id,
                    "type": "function",
                    "function": {
                        "name": "job_output",
                        "arguments": '{"job_id":"job_dup_poll_01"}',
                    },
                }
            ],
        },
        {
            "role": "tool",
            "tool_call_id": poll1_pub_id,
            "name": "job_output",
            "content": "all tests passed\n[exit code: 0]",
        },
    ]
    dup_done_rec_1 = steer_actor._robin_reconcile_dsh_tool_outputs(dup_done_msgs_1)
    assert dup_done_rec_1.status == "ok" and len(dup_done_rec_1.frames) == 1
    assert b"wire_dup_poll_1" in dup_done_rec_1.frames[0]
    assert poll1_inv.status == "REPORTED"
    assert dup_bg_inv.status == "REPORTED"
    assert poll2_inv.status == "DISPATCHED"
    assert len(steer_dec.pending_tool_calls) == 1
    assert str(steer_dec.pending_tool_calls[0]["id"]) == poll2_pub_id

    dup_done_msgs_2: list[dict[str, Any]] = [
        {
            "role": "user",
            "content": "This is an automatically generated checkpoint.\n\n<compacted-summary>Compacted mid-turn.</compacted-summary>",
        },
        {
            "role": "assistant",
            "content": "",
            "tool_calls": [
                {
                    "id": poll2_pub_id,
                    "type": "function",
                    "function": {
                        "name": "job_output",
                        "arguments": '{"job_id":"job_dup_poll_01"}',
                    },
                }
            ],
        },
        {
            "role": "tool",
            "tool_call_id": poll2_pub_id,
            "name": "job_output",
            "content": "[status: completed, exit code: 0]",
        },
        {"role": "user", "content": "继续下一步"},
    ]
    dup_tv_2 = _gemini_parse_transcript(dup_done_msgs_2)
    resolved_act_2, resolved_kind_2, _ = _robin_resolve_parked_actor_for_turn(
        dup_tv_2,
        session_id="full_compacted_mismatch",
        session_key="full_compacted_mismatch",
        boot_key="boot_compacted_mismatch",
        full_key="full_compacted_mismatch",
        pop_matched=False,
    )
    assert resolved_act_2 is steer_actor
    assert resolved_kind_2 == "IN_FLIGHT_TOOL_CONTINUATION"
    dup_done_rec_2 = steer_actor._robin_reconcile_dsh_tool_outputs(dup_done_msgs_2)
    assert dup_done_rec_2.status == "ok" and len(dup_done_rec_2.frames) == 1
    assert b"wire_dup_poll_2" in dup_done_rec_2.frames[0]
    assert b"all tests passed" in dup_done_rec_2.frames[0]
    assert poll2_inv.status == "REPORTED"
    assert steer_dec.pending_tool_calls == []
    assert steer_actor.pending_tool_calls == []

    # Verify Continue camelCase adaptation (`jobId` / `timeoutMs`) on `command_status` -> `job_output`:
    cont_bg_ledger = _RobinToolLedger(
        "run_cont_bg_01",
        dsh_tools=[
            {"type": "function", "function": {"name": "run_terminal_command"}},
            {"type": "function", "function": {"name": "job_output"}},
            {"type": "function", "function": {"name": "job_kill"}},
        ],
    )
    cont_bg_inv = _RobinToolInvocation(
        invocation_id="inv_cont_bg_1",
        run_id="run_cont_bg_01",
        wire_call_id="wire_cont_cmd_1",
        wire_call_id_present=True,
        public_tool_call_id="call_cont_cmd_1",
        orig_call_name="run_command",
        dsh_tool_name="run_terminal_command",
        orig_args={"CommandLine": "sleep 30"},
        adapted_args={"command": "sleep 30"},
        status="BACKGROUNDED",
        bg_job_id="job_cont_1",
        bg_command_id="CMD_CONT_1",
    )
    cont_bg_ledger.invocations["inv_cont_bg_1"] = cont_bg_inv
    cont_poll_inv, cont_poll_frame = cont_bg_ledger.register_ert_call(
        {
            "id": "wire_cont_poll_1",
            "name": "client:command_status",
            "args": {"CommandId": "CMD_CONT_1", "WaitDurationSeconds": 5},
            "id_present": True,
        }
    )
    assert cont_poll_frame is None and cont_poll_inv is not None
    assert cont_poll_inv.bg_parent_inv is cont_bg_inv
    assert cont_poll_inv.adapted_args == {
        "jobId": "job_cont_1",
        "wait": True,
        "timeoutMs": 5000,
    }
    # Clients exposing `job_output` (VEH / Continue) must NOT trigger proactive 10s async handoff:
    cont_dispatched_inv = _RobinToolInvocation(
        invocation_id="inv_cont_disp_1",
        run_id="run_cont_bg_01",
        wire_call_id="wire_cont_disp_1",
        wire_call_id_present=True,
        public_tool_call_id="call_cont_disp_1",
        orig_call_name="run_command",
        dsh_tool_name="run_terminal_command",
        orig_args={"CommandLine": "sleep 30"},
        adapted_args={"command": "sleep 30"},
        status="DISPATCHED",
    )
    cont_bg_ledger.invocations["inv_cont_disp_1"] = cont_dispatched_inv
    assert (
        cont_bg_ledger.collect_async_keepalive_frames(
            now_monotonic=cont_dispatched_inv.dispatched_monotonic
            + GEMINI_ROBIN_TOOL_ASYNC_HANDOFF_SECONDS
            + 5.0
        )
        == []
    )
    assert cont_dispatched_inv.status == "DISPATCHED"

    _robin_evict_specific_parked_actor(steer_actor, inf_boot_key)
    _robin_release_parked_stream_sync(steer_actor)

    # Case 15e: Regression coverage for the 5 review findings:
    # (1) Client stops immediately on the `_VE_CHAINED_TURN_SEP` separator chunk (`aclose()` on the separator `yield`):
    #     Turn 1's snapshot (`committed_answer`) must still be restored, and Turn 2's run & http_session must be aborted/closed without leaking:
    with _ROBIN_SESSION_STATE_LOCK:
        _ROBIN_SESSION_STATE_CACHE.clear()
    sep_stop_t1_run = _RobinRunState(
        run_id="run_sep_stop_t1",
        session_key=inf_boot_key,
        client_session_id=inf_boot_key,
        principal_id=fake_cred_a.credential_id,
        boot_key=inf_boot_key,
        full_key="",
        conversation_id="c_inf_chain_01",
        request_id="r_sep_stop_1",
        response_id="rc_sep_stop_1",
        query_text=inf_t1_prompt,
        initial_messages=list(inf_t1_init_msgs),
        execution_state="WAITING_TOOLS",
        attachment_state="TOOL_HANDOFF",
    )
    sep_stop_t1_run.tool_ledger.by_public_id["call_inf_tc_01"] = inf_inv_1
    sep_stop_t1_run.answer_projector.committed_text = (
        "第一轮在分隔块断连前已完成的回答。"
    )
    sep_stop_t1_dec = _RobinStreamDecoder(
        "chatcmpl-sepstop01", int(time.time()), spec.public_id, run=sep_stop_t1_run
    )
    sep_stop_t1_dec.conversation_id = "c_inf_chain_01"
    sep_stop_t1_dec.request_id = "r_sep_stop_1"
    sep_stop_t1_dec.response_id = "rc_sep_stop_1"
    sep_stop_t1_dec.ert_session_complete = True
    sep_stop_t1_dec.is_completed = True
    sep_stop_t1_dec.eod = True
    sep_stop_t1_dec.emitted_answer_text = "第一轮在分隔块断连前已完成的回答。"
    sep_stop_t1_actor = _RobinRunActor(
        session_id=inf_boot_key,
        session_key=inf_boot_key,
        boot_key=inf_boot_key,
        full_key="",
        http_session=cast(Any, _FakeSession()),
        response=_DummyResp(),
        iterator=cast(Any, iter(())),
        decoder=sep_stop_t1_dec,
        run=sep_stop_t1_run,
        conversation_id="c_inf_chain_01",
        request_id="r_sep_stop_1",
        response_id="rc_sep_stop_1",
        credential_id=fake_cred_a.credential_id,
        access_token="tok_cred_a",
        device_id="dev_inf_01",
    )
    _ROBIN_ACTIVE_RUNS[sep_stop_t1_run.run_id] = sep_stop_t1_run
    _robin_park_stream(inf_boot_key, sep_stop_t1_actor, is_auxiliary=False)
    chained_open_payloads.clear()
    sep_t2_sessions: list[_FakeSession] = []
    sep_abort_calls: list[tuple[str, str]] = []

    def _build_completed_pq_frame(
        conv_id_s: str,
        req_id_s: str,
        resp_id_s: str,
        ans_s: str,
        *,
        is_completed: bool = True,
    ) -> bytes:
        inner_cand = (
            _pb_bytes_field(1, resp_id_s)
            + _pb_bytes_field(2, _pb_bytes_field(1, ans_s))
            + _pb_varint_field(19, 2 if is_completed else 1)
        )
        inner_1003 = (
            _pb_bytes_field(
                2,
                _pb_bytes_field(1, conv_id_s) + _pb_bytes_field(2, req_id_s),
            )
            + _pb_bytes_field(1, inner_cand)
            + (
                _pb_bytes_field(30, _pb_bytes_field(1, "使用了 4 Argon 模型"))
                if resp_id_s
                else b""
            )
        )
        frames = [_pb_bytes_field(1003, _pb_bytes_field(1, inner_1003))]
        if is_completed:
            frames.append(_pb_bytes_field(1006, _pb_varint_field(1, 1)))
        return _robin_pack_grpc_frames(frames)

    class _OneShotFrameIter:
        def __init__(self, frame_bytes: bytes) -> None:
            self._emitted = False
            self._frame_bytes = frame_bytes

        def __aiter__(self) -> "_OneShotFrameIter":
            return self

        async def __anext__(self) -> bytes:
            if not self._emitted:
                self._emitted = True
                return self._frame_bytes
            raise StopAsyncIteration

    class _DelayedIdentityThenBlockIter:
        def __init__(
            self,
            id_less_chunk_frame: bytes,
            first_frame: bytes,
            *,
            delay_sec: float = 1.6,
        ) -> None:
            self._step = 0
            self._id_less_chunk_frame = id_less_chunk_frame
            self._first_frame = first_frame
            self._delay_sec = delay_sec

        def __aiter__(self) -> "_DelayedIdentityThenBlockIter":
            return self

        async def __anext__(self) -> bytes:
            if self._step == 0:
                self._step = 1
                return self._id_less_chunk_frame
            if self._step == 1:
                self._step = 2
                if self._delay_sec > 0:
                    await asyncio.sleep(self._delay_sec)
                return self._first_frame
            await asyncio.sleep(3600)
            raise StopAsyncIteration

    async def _fake_open_sep_stop_chained_stream(
        _spec: GeminiModelSpec, payload: dict[str, Any]
    ) -> tuple[_GeminiOpenedStream | None, Response | None]:
        chained_open_payloads.append(dict(payload))
        c_resp = _ClosableChainedResp()
        t2_sess = _FakeSession()
        sep_t2_sessions.append(t2_sess)
        # Frame 0 carries an `answer_text` chunk WITHOUT `request_id` (`request_id=""`),
        # verifying that neither `leading_sep_chunk` nor pre-identity `chunks` leak before
        # Frame 1 (`r_sep_stop_2`) arrives 1.6s later and binds the remote identity:
        id_less_cand = _pb_bytes_field(1, "") + _pb_bytes_field(
            2, _pb_bytes_field(1, "第二轮尚未携带request_id的首帧内容")
        )
        id_less_1003 = _pb_bytes_field(
            2, _pb_bytes_field(1, "c_inf_chain_01") + _pb_bytes_field(2, "")
        ) + _pb_bytes_field(1, id_less_cand)
        id_less_t2_frame = _robin_pack_grpc_frames(
            [_pb_bytes_field(1003, _pb_bytes_field(1, id_less_1003))]
        )
        first_t2_frame = _build_completed_pq_frame(
            "c_inf_chain_01",
            "r_sep_stop_2",
            "rc_sep_stop_2",
            "第二轮在分隔块处被停止的回答。",
        )
        return (
            _GeminiOpenedStream(
                session=cast(Any, t2_sess),
                response=c_resp,
                backend=GEMINI_BACKEND_ROBIN,
                prefetched_chunks=[],
                iterator=cast(
                    Any,
                    _DelayedIdentityThenBlockIter(
                        id_less_t2_frame, first_t2_frame, delay_sec=1.6
                    ),
                ),
                credential_id=fake_cred_a.credential_id,
                access_token="tok_cred_a",
                device_id="dev_inf_01",
            ),
            None,
        )

    cast(Any, client)._open_stream = _fake_open_sep_stop_chained_stream
    orig_send_abort_gen = _ve_get_global("_robin_send_abort_generation")

    async def _spy_send_abort_gen(
        http_session: Any,
        access_token: str,
        conversation_id: str,
        request_id: str,
        *,
        device_id: str = "",
        server_token: str = "",
        run: _RobinRunState | None = None,
    ) -> bool:
        sep_abort_calls.append((str(conversation_id), str(request_id)))
        if run is not None:
            run.cancellation_state = "CONFIRMED"
        return True

    _ve_patch_global("_robin_send_abort_generation", _spy_send_abort_gen)
    try:

        async def _run_stop_exactly_on_sep_chunk() -> tuple[bool, list[str]]:
            gen_sep, err_sep = await client.chat_stream(
                spec, dict(base_inf_hop1), inf_hop1_msgs
            )
            assert err_sep is None and gen_sep is not None
            saw_sep = False
            seen_Before_sep: list[str] = []
            async for raw_b in gen_sep:
                dec_s = raw_b.decode("utf-8", errors="replace")
                seen_Before_sep.append(dec_s)
                if "\u2063" in dec_s:
                    saw_sep = True
                    break
            await gen_sep.aclose()
            return saw_sep, seen_Before_sep

        saw_sep_ok, chunks_until_sep = asyncio.run(_run_stop_exactly_on_sep_chunk())
        assert saw_sep_ok is True
        assert not any(
            "第二轮尚未携带request_id的首帧内容" in c_s for c_s in chunks_until_sep
        )
    finally:
        _ve_patch_global("_robin_send_abort_generation", orig_send_abort_gen)

    assert len(sep_t2_sessions) == 1
    assert sep_t2_sessions[0].closed is True
    assert ("c_inf_chain_01", "r_sep_stop_2") in sep_abort_calls
    sep_restored = _ROBIN_SESSION_STATE_CACHE.get(inf_boot_key)
    assert isinstance(sep_restored, _RobinSessionState)
    assert sep_restored.parent_request_id == "r_sep_stop_1"
    assert sep_restored.parent_response_id == "rc_sep_stop_1"
    assert bool(sep_restored.full_key)
    assert sep_restored.synced_turn_count == 2
    assert not any(
        r_st.parent_req_id == "r_sep_stop_1" for r_st in _ROBIN_ACTIVE_RUNS.values()
    )

    # (2) Normal multi-line tool outputs containing `"Error: tool call aborted"` or `"the user cancelled this tool call"`
    #     must NOT be misclassified as manual Stop, and foreign `tool_call_id` (or empty ledger) must strictly fail-closed:
    assert (
        _dsh_is_aborted_tool_output("command finished\nError: tool call aborted")
        is False
    )
    assert (
        _dsh_is_aborted_tool_output(
            "line 1: grep match\nline 2: the user cancelled this tool call\n[exit code: 0]"
        )
        is False
    )
    assert _dsh_is_aborted_tool_output("Error: tool call aborted") is True
    assert (
        _dsh_is_aborted_tool_output(
            "The user cancelled this tool call.\n[status: cancelled]"
        )
        is True
    )
    # Issue #5: `"was aborted before the tool finished"` is recognized as a crashed/interrupted closer (only when whole-message anchored):
    assert (
        _dsh_is_crashed_tool_output("Command was aborted before the tool finished.")
        is True
    )
    assert (
        _dsh_is_crashed_tool_output(
            "Tool call was aborted before the tool finished.\n[exit code: -1]"
        )
        is True
    )
    assert (
        _dsh_is_crashed_tool_output(
            " normal log line 1\nCommand was aborted before the tool finished.\nline 3"
        )
        is False
    )
    normal_log_hop_msgs: list[dict[str, Any]] = [
        *inf_t1_init_msgs,
        {
            "role": "assistant",
            "content": "",
            "tool_calls": [
                {
                    "id": "call_inf_tc_01",
                    "type": "function",
                    "function": {"name": "bash", "arguments": '{"command":"ls"}'},
                }
            ],
        },
        {
            "role": "tool",
            "tool_call_id": "call_inf_tc_01",
            "name": "bash",
            "content": "command finished\nError: tool call aborted\nthe user cancelled this tool call\n[exit code: 0]",
        },
    ]
    normal_log_run = _RobinRunState(
        run_id="run_normal_log_01",
        session_key=inf_boot_key,
        client_session_id=inf_boot_key,
        principal_id=fake_cred_a.credential_id,
        boot_key=inf_boot_key,
        full_key="",
        conversation_id="c_inf_chain_01",
        request_id="r_norm_log_1",
        response_id="rc_norm_log_1",
        query_text=inf_t1_prompt,
        execution_state="WAITING_TOOLS",
        attachment_state="TOOL_HANDOFF",
    )
    normal_log_dec = _RobinStreamDecoder(
        "chatcmpl-normlog01", int(time.time()), spec.public_id, run=normal_log_run
    )
    normal_log_dec.pending_tool_calls = [dict(inf_pending_list[0])]
    normal_log_actor = _RobinRunActor(
        session_id=inf_boot_key,
        session_key=inf_boot_key,
        boot_key=inf_boot_key,
        full_key="",
        http_session=cast(Any, _FakeSession()),
        response=_DummyResp(),
        iterator=cast(Any, iter(())),
        decoder=normal_log_dec,
        run=normal_log_run,
        conversation_id="c_inf_chain_01",
        request_id="r_norm_log_1",
        response_id="rc_norm_log_1",
        credential_id=fake_cred_a.credential_id,
        access_token="tok_cred_a",
        device_id="dev_inf_01",
        pending_tool_calls=list(normal_log_dec.pending_tool_calls),
    )
    _ROBIN_ACTIVE_RUNS[normal_log_run.run_id] = normal_log_run
    _robin_park_stream(inf_boot_key, normal_log_actor, is_auxiliary=False)
    base_normal_log = _gemini_base_payload(
        spec,
        {"model": spec.public_id, "stream": True},
        normal_log_hop_msgs,
        credential_id=fake_cred_a.credential_id,
    )
    assert (
        base_normal_log.get("_ve_request_kind")
        == TurnRequestKind.IN_FLIGHT_TOOL_CONTINUATION
    )
    assert _robin_peek_parked_stream(inf_boot_key) is normal_log_actor

    # Fail-closed check A: foreign `tool_call_id` (`call_foreign_999`) with aborted tool output must NOT evict `normal_log_actor`
    foreign_aborted_msgs: list[dict[str, Any]] = [
        *inf_t1_init_msgs,
        {
            "role": "assistant",
            "content": "",
            "tool_calls": [
                {
                    "id": "call_foreign_999",
                    "type": "function",
                    "function": {"name": "bash", "arguments": '{"command":"pwd"}'},
                }
            ],
        },
        {
            "role": "tool",
            "tool_call_id": "call_foreign_999",
            "name": "bash",
            "content": "Error: tool call aborted",
        },
    ]
    tv_foreign_ab = _gemini_parse_transcript(foreign_aborted_msgs)
    assert tv_foreign_ab.tail_has_aborted_tool is True
    assert list(tv_foreign_ab.tail_aborted_tool_ids) == ["call_foreign_999"]
    resolved_foreign, _, _ = _robin_resolve_parked_actor_for_turn(
        tv_foreign_ab,
        session_id=inf_boot_key,
        session_key=inf_boot_key,
        boot_key=inf_boot_key,
        full_key="",
    )
    assert resolved_foreign is None
    assert _robin_peek_parked_stream(inf_boot_key) is normal_log_actor
    assert normal_log_run.outcome_state != "CANCELLED"

    # Fail-closed check B: even if a parked actor has an empty `pending_tool_calls` and empty `tool_ledger`,
    # a foreign aborted `tool_call_id` must NOT evict it:
    normal_log_actor.pending_tool_calls = []
    normal_log_dec.pending_tool_calls = []
    normal_log_run.tool_ledger.by_public_id.clear()
    resolved_empty_ledger, _, _ = _robin_resolve_parked_actor_for_turn(
        tv_foreign_ab,
        session_id=inf_boot_key,
        session_key=inf_boot_key,
        boot_key=inf_boot_key,
        full_key="",
    )
    assert resolved_empty_ledger is None
    assert _robin_peek_parked_stream(inf_boot_key) is normal_log_actor
    _robin_evict_specific_parked_actor(normal_log_actor, inf_boot_key)
    _robin_release_parked_stream_sync(normal_log_actor)

    # (3) CAS `provisional` & `prior_committed_snapshot` rollback protection:
    #     - Turn 1 failure or disconnect rolls back its own `provisional` cursor;
    #     - A delayed rollback from an older Attempt A (`r_prov_A`, `epoch=epoch_a`) must NOT delete or overwrite
    #       a newer Attempt B (`r_prov_B`, `epoch=epoch_b`) in either memory or SQLite, for both Turn-1 (no parent)
    #       and Turn-2 (with parent) scenarios, AND when Attempt A holds `prior_committed_snapshot`:
    prov_t1_msgs: list[dict[str, Any]] = [
        {"role": "user", "content": "首轮未完成即断连或失败的独立新会话请求"}
    ]
    prov_t1_bk = _dsh_boot_key(
        fake_cred_a.credential_id, "首轮未完成即断连或失败的独立新会话请求"
    )
    st_attempt_a = _robin_store_continuation(
        prov_t1_bk,
        prov_t1_msgs,
        "c_prov_leak_01",
        "r_prov_A",
        "",
        credential_id=fake_cred_a.credential_id,
        binding_state="provisional",
    )
    assert st_attempt_a is not None
    epoch_a = st_attempt_a.owner_epoch
    st_attempt_b = _robin_store_continuation(
        prov_t1_bk,
        prov_t1_msgs,
        "c_prov_leak_01",
        "r_prov_B",
        "",
        credential_id=fake_cred_a.credential_id,
        binding_state="provisional",
    )
    assert st_attempt_b is not None
    epoch_b = st_attempt_b.owner_epoch
    assert epoch_b > epoch_a
    prov_run_a = _RobinRunState(
        run_id="run_prov_t1_A",
        session_key=prov_t1_bk,
        client_session_id=prov_t1_bk,
        principal_id=fake_cred_a.credential_id,
        boot_key=prov_t1_bk,
        full_key="",
        conversation_id="c_prov_leak_01",
        request_id="r_prov_A",
        parent_conv_id="",
        parent_req_id="",
        parent_resp_id="",
        initial_messages=list(prov_t1_msgs),
        provisional_owner_epoch=epoch_a,
    )
    prov_t1_followup_msgs: list[dict[str, Any]] = [
        *prov_t1_msgs,
        {"role": "assistant", "content": "首轮中断前的部分回答"},
        {
            "role": "user",
            "content": "第二轮追问验证不会复用已取消的首轮 provisional 游标",
        },
    ]
    # Delayed rollback of Attempt A must be a no-op because Attempt B owns the slot:
    _robin_rollback_uncommitted_run_continuation(
        prov_run_a,
        session_id=prov_t1_bk,
        session_key=prov_t1_bk,
        boot_key=prov_t1_bk,
        credential_id=fake_cred_a.credential_id,
        messages=prov_t1_msgs,
        req_id_hint="r_prov_A",
        conv_id_hint="c_prov_leak_01",
        owner_epoch_hint=epoch_a,
    )
    looked_up_after_stale_a, _, _ = _robin_lookup_continuation(
        prov_t1_bk,
        prov_t1_followup_msgs,
        credential_id=fake_cred_a.credential_id,
    )
    assert (
        looked_up_after_stale_a is not None
        and looked_up_after_stale_a.parent_request_id == "r_prov_B"
    )
    assert (
        _m_ve_gemini_common_store.get_dsh_store().find_session(
            boot_key=prov_t1_bk, principal_id=fake_cred_a.credential_id
        )
        is not None
    )
    # Rollback of current Attempt B with matching `(r_prov_B, epoch_b)` deletes it from memory and SQLite:
    prov_run_b = _RobinRunState(
        run_id="run_prov_t1_B",
        session_key=prov_t1_bk,
        client_session_id=prov_t1_bk,
        principal_id=fake_cred_a.credential_id,
        boot_key=prov_t1_bk,
        full_key="",
        conversation_id="c_prov_leak_01",
        request_id="r_prov_B",
        parent_conv_id="",
        parent_req_id="",
        parent_resp_id="",
        initial_messages=list(prov_t1_msgs),
        provisional_owner_epoch=epoch_b,
    )
    _robin_rollback_uncommitted_run_continuation(
        prov_run_b,
        session_id=prov_t1_bk,
        session_key=prov_t1_bk,
        boot_key=prov_t1_bk,
        credential_id=fake_cred_a.credential_id,
        messages=prov_t1_msgs,
        req_id_hint="r_prov_B",
        conv_id_hint="c_prov_leak_01",
        owner_epoch_hint=epoch_b,
    )
    looked_up_prov, _, _ = _robin_lookup_continuation(
        prov_t1_bk,
        prov_t1_followup_msgs,
        credential_id=fake_cred_a.credential_id,
    )
    assert looked_up_prov is None
    assert _ROBIN_SESSION_STATE_CACHE.get(prov_t1_bk) is None
    assert (
        _m_ve_gemini_common_store.get_dsh_store().find_session(
            boot_key=prov_t1_bk, principal_id=fake_cred_a.credential_id
        )
        is None
    )

    # Turn-2 (has parent) CAS check: delayed rollback of Turn-2 Attempt A must NOT overwrite Turn-2 Attempt B
    # after Attempt B has already committed `r_t2_B_committed`:
    prov_t2_msgs: list[dict[str, Any]] = [
        {"role": "user", "content": "第一轮已完成请求"},
        {"role": "assistant", "content": "第一轮已完成回答"},
        {"role": "user", "content": "第二轮并发重试请求"},
    ]
    prov_t2_bk = _dsh_boot_key(fake_cred_a.credential_id, "第一轮已完成请求")
    st_t1_comm = _robin_store_continuation(
        prov_t2_bk,
        prov_t2_msgs[:2],
        "c_prov_t2_01",
        "r_t1_committed",
        "rc_t1_committed",
        credential_id=fake_cred_a.credential_id,
        binding_state="committed",
        committed_answer="第一轮已完成回答",
    )
    assert st_t1_comm is not None
    # Now Attempt B of Turn 2 finishes and commits `r_t2_B_committed`:
    st_t2_b_comm = _robin_store_continuation(
        prov_t2_bk,
        prov_t2_msgs,
        "c_prov_t2_01",
        "r_t2_B_committed",
        "rc_t2_B_committed",
        credential_id=fake_cred_a.credential_id,
        binding_state="committed",
        parent_conv_id="c_prov_t2_01",
        committed_answer="第二轮已完成回答",
    )
    assert st_t2_b_comm is not None
    # Delayed rollback from aborted Turn-2 Attempt A (`r_t2_A`, parent `r_t1_committed`) must NOT downgrade
    # the session from `r_t2_B_committed` back to `r_t1_committed`:
    run_t2_a = _RobinRunState(
        run_id="run_prov_t2_A",
        session_key=prov_t2_bk,
        client_session_id=prov_t2_bk,
        principal_id=fake_cred_a.credential_id,
        boot_key=prov_t2_bk,
        full_key=st_t1_comm.full_key,
        conversation_id="c_prov_t2_01",
        request_id="r_t2_A",
        parent_conv_id="c_prov_t2_01",
        parent_req_id="r_t1_committed",
        parent_resp_id="rc_t1_committed",
        initial_messages=list(prov_t2_msgs[:2]),
        provisional_owner_epoch=st_t1_comm.owner_epoch,
    )
    _robin_rollback_uncommitted_run_continuation(
        run_t2_a,
        session_id=prov_t2_bk,
        session_key=prov_t2_bk,
        boot_key=prov_t2_bk,
        full_key=st_t1_comm.full_key,
        credential_id=fake_cred_a.credential_id,
        messages=prov_t2_msgs,
        req_id_hint="r_t2_A",
        conv_id_hint="c_prov_t2_01",
        owner_epoch_hint=st_t1_comm.owner_epoch,
    )
    cur_t2_cached = _ROBIN_SESSION_STATE_CACHE.get(prov_t2_bk)
    assert (
        cur_t2_cached is not None
        and cur_t2_cached.parent_request_id == "r_t2_B_committed"
        and cur_t2_cached.binding_state == "committed"
    )

    # Snapshot CAS check: delayed `prior_committed_snapshot` restoration from an older Chained Attempt A
    # (driving `_robin_gen`'s real `finally:` cleanup via `aclose()`) must NOT overwrite a newer Attempt B's
    # `provisional` OR `committed` cursor on the same session:
    with _ROBIN_SESSION_STATE_LOCK:
        _ROBIN_SESSION_STATE_CACHE.clear()
    stale_snap_t1_run = _RobinRunState(
        run_id="run_stale_snap_t1",
        session_key=inf_boot_key,
        client_session_id=inf_boot_key,
        principal_id=fake_cred_a.credential_id,
        boot_key=inf_boot_key,
        full_key="",
        conversation_id="c_inf_chain_01",
        request_id="r_stale_snap_1",
        response_id="rc_stale_snap_1",
        query_text=inf_t1_prompt,
        initial_messages=list(inf_t1_init_msgs),
        execution_state="WAITING_TOOLS",
        attachment_state="TOOL_HANDOFF",
    )
    stale_snap_t1_run.tool_ledger.by_public_id["call_inf_tc_01"] = inf_inv_1
    stale_snap_t1_run.answer_projector.committed_text = "旧尝试A的第一轮快照回答。"
    stale_snap_t1_dec = _RobinStreamDecoder(
        "chatcmpl-stalesnap01",
        int(time.time()),
        spec.public_id,
        run=stale_snap_t1_run,
    )
    stale_snap_t1_dec.conversation_id = "c_inf_chain_01"
    stale_snap_t1_dec.request_id = "r_stale_snap_1"
    stale_snap_t1_dec.response_id = "rc_stale_snap_1"
    stale_snap_t1_dec.ert_session_complete = True
    stale_snap_t1_dec.is_completed = True
    stale_snap_t1_dec.eod = True
    stale_snap_t1_dec.emitted_answer_text = "旧尝试A的第一轮快照回答。"
    stale_snap_t1_actor = _RobinRunActor(
        session_id=inf_boot_key,
        session_key=inf_boot_key,
        boot_key=inf_boot_key,
        full_key="",
        http_session=cast(Any, _FakeSession()),
        response=_DummyResp(),
        iterator=cast(Any, iter(())),
        decoder=stale_snap_t1_dec,
        run=stale_snap_t1_run,
        conversation_id="c_inf_chain_01",
        request_id="r_stale_snap_1",
        response_id="rc_stale_snap_1",
        credential_id=fake_cred_a.credential_id,
        access_token="tok_cred_a",
        device_id="dev_inf_01",
    )
    _ROBIN_ACTIVE_RUNS[stale_snap_t1_run.run_id] = stale_snap_t1_run
    _robin_park_stream(inf_boot_key, stale_snap_t1_actor, is_auxiliary=False)
    stale_snap_t2_sessions: list[_FakeSession] = []
    stale_snap_abort_calls: list[tuple[str, str]] = []

    async def _fake_open_stale_snap_t2_stream(
        _spec: GeminiModelSpec, payload: dict[str, Any]
    ) -> tuple[_GeminiOpenedStream | None, Response | None]:
        _ = payload
        c_resp = _ClosableChainedResp()
        t2_sess = _FakeSession()
        stale_snap_t2_sessions.append(t2_sess)
        first_t2_frame = _build_completed_pq_frame(
            "c_inf_chain_01",
            "r_stale_snap_2",
            "rc_stale_snap_2",
            "旧尝试A的第二轮回答。",
        )
        return (
            _GeminiOpenedStream(
                session=cast(Any, t2_sess),
                response=c_resp,
                backend=GEMINI_BACKEND_ROBIN,
                prefetched_chunks=[],
                iterator=cast(
                    Any,
                    _DelayedIdentityThenBlockIter(b"", first_t2_frame, delay_sec=0.01),
                ),
                credential_id=fake_cred_a.credential_id,
                access_token="tok_cred_a",
                device_id="dev_inf_01",
            ),
            None,
        )

    cast(Any, client)._open_stream = _fake_open_stale_snap_t2_stream

    async def _spy_stale_snap_abort(
        http_session: Any,
        access_token: str,
        conversation_id: str,
        request_id: str,
        *,
        device_id: str = "",
        server_token: str = "",
        run: _RobinRunState | None = None,
    ) -> bool:
        stale_snap_abort_calls.append((str(conversation_id), str(request_id)))
        if run is not None:
            run.cancellation_state = "CONFIRMED"
        return True

    _ve_patch_global("_robin_send_abort_generation", _spy_stale_snap_abort)
    try:

        async def _run_stale_snapshot_cas_protection() -> None:
            gen_stale_a, err_stale_a = await client.chat_stream(
                spec, dict(base_inf_hop1), inf_hop1_msgs
            )
            assert err_stale_a is None and gen_stale_a is not None
            async for raw_b in gen_stale_a:
                if "\u2063" in raw_b.decode("utf-8", errors="replace"):
                    break
            # While Attempt A is suspended right at the Turn 2 separator chunk (holding `prior_committed_snapshot`
            # for `r_stale_snap_1`), New Attempt B writes a `provisional` cursor (`r_attempt_B_prov`) to the same session:
            st_b_prov = _robin_store_continuation(
                inf_boot_key,
                inf_t1_init_msgs,
                "c_inf_chain_01",
                "r_attempt_B_prov",
                "",
                credential_id=fake_cred_a.credential_id,
                binding_state="provisional",
            )
            assert st_b_prov is not None
            assert st_b_prov.parent_request_id == "r_attempt_B_prov"
            assert st_b_prov.binding_state == "provisional"
            epoch_b_prov = st_b_prov.owner_epoch

            # Verify that:
            # 1) A snapshot rollback helper invocation with Attempt A's stale `(r_stale_snap_1, r_stale_snap_2)`
            #    is rejected by CAS;
            # 2) Even a cross-product mismatch where `snapshot_req_id == "r_attempt_B_prov"` matches the active request_id
            #    in one slot and `provisional_owner_epoch == epoch_b_prov` matches the active epoch in the OTHER slot
            #    (so `(r_attempt_B_prov, epoch_b_prov)` is NOT a valid `(req, epoch)` pair for `provisional_req_id="r_stale_snap_2"`)
            #    is strictly rejected by 2-tuple `expected_owner_pairs` CAS!
            synth_cross_pair_att = _RobinAttemptContext(
                attempt_index=1,
                actor=stale_snap_t1_actor,
                decoder=stale_snap_t1_dec,
                run=stale_snap_t1_run,
                session_id=inf_boot_key,
                session_key=inf_boot_key,
                boot_key=inf_boot_key,
                prior_committed_snapshot={
                    "session_id": inf_boot_key,
                    "messages": list(inf_t1_init_msgs),
                    "conversation_id": "c_inf_chain_01",
                    "request_id": "r_stale_snap_1",
                    "response_id": "rc_stale_snap_1",
                    "credential_id": fake_cred_a.credential_id,
                    "binding_state": "committed",
                    "committed_answer": "旧尝试A的第一轮快照回答。",
                },
                snapshot_req_id="r_stale_snap_1",
                snapshot_owner_epoch=epoch_b_prov,
                provisional_req_id="r_attempt_B_prov",
                provisional_owner_epoch=max(1, epoch_b_prov - 1),
                needs_snapshot_restore=True,
            )
            assert _robin_rollback_attempt_continuation(synth_cross_pair_att) is False
            cached_after_prov_cas = _ROBIN_SESSION_STATE_CACHE.get(inf_boot_key)
            assert (
                cached_after_prov_cas is not None
                and cached_after_prov_cas.parent_request_id == "r_attempt_B_prov"
                and cached_after_prov_cas.binding_state == "provisional"
            )
            db_after_prov_cas = _m_ve_gemini_common_store.get_dsh_store().find_session(
                boot_key=inf_boot_key, principal_id=fake_cred_a.credential_id
            )
            assert (
                db_after_prov_cas is not None
                and db_after_prov_cas["parent_req_id"] == "r_attempt_B_prov"
                and db_after_prov_cas["binding_state"] == "provisional"
            )

            # Next, Attempt B commits `r_attempt_B_comm`, and then Attempt A's delayed `gen_stale_a.aclose()`
            # executes `_robin_gen`'s real `finally:` block:
            st_b_comm = _robin_store_continuation(
                inf_boot_key,
                inf_t1_init_msgs,
                "c_inf_chain_01",
                "r_attempt_B_comm",
                "rc_attempt_B_comm",
                credential_id=fake_cred_a.credential_id,
                binding_state="committed",
                first_assistant_override="新尝试B已提交的回答。",
                committed_answer="新尝试B已提交的回答。",
            )
            assert (
                st_b_comm is not None
                and st_b_comm.parent_request_id == "r_attempt_B_comm"
            )
            await gen_stale_a.aclose()

        asyncio.run(_run_stale_snapshot_cas_protection())
    finally:
        _ve_patch_global("_robin_send_abort_generation", orig_send_abort_gen)

    # Attempt A's `finally:` still aborted its own Turn 2 request (`r_stale_snap_2`) and closed its HTTP session,
    # while CAS blocked Attempt A's `prior_committed_snapshot` (`r_stale_snap_1`) from overwriting Attempt B (`r_attempt_B_comm`):
    assert len(stale_snap_t2_sessions) == 1 and stale_snap_t2_sessions[0].closed is True
    assert ("c_inf_chain_01", "r_stale_snap_2") in stale_snap_abort_calls
    cached_after_stale_close = _ROBIN_SESSION_STATE_CACHE.get(inf_boot_key)
    assert (
        cached_after_stale_close is not None
        and cached_after_stale_close.parent_request_id == "r_attempt_B_comm"
        and cached_after_stale_close.parent_response_id == "rc_attempt_B_comm"
        and cached_after_stale_close.binding_state == "committed"
    )
    db_after_stale_close = _m_ve_gemini_common_store.get_dsh_store().find_session(
        boot_key=inf_boot_key, principal_id=fake_cred_a.credential_id
    )
    assert (
        db_after_stale_close is not None
        and db_after_stale_close["parent_req_id"] == "r_attempt_B_comm"
        and db_after_stale_close["parent_resp_id"] == "rc_attempt_B_comm"
        and db_after_stale_close["binding_state"] == "committed"
    )

    # (4) Mid-turn `steer` carrying a user image attachment preserves the attachment, routes through
    #     `CRASH_RECOVERY_DEFERRED_CHAIN`, and drives Turn 1 -> Turn 2 chaining with `_ve_robin_attachments`
    #     plus emits both production `"unplanned_eof_no_progress"` notices and periodic `sse_idle_keepalive`
    #     reminder chunks into `reasoning_content`:
    steer_att_hop_msgs: list[dict[str, Any]] = [
        *inf_t1_init_msgs,
        {
            "role": "assistant",
            "content": "",
            "tool_calls": [
                {
                    "id": "call_inf_tc_01",
                    "type": "function",
                    "function": {"name": "bash", "arguments": '{"command":"ls"}'},
                }
            ],
        },
        {
            "role": "tool",
            "tool_call_id": "call_inf_tc_01",
            "name": "bash",
            "content": "README.md\n[exit code: 0]",
        },
        {
            "role": "user",
            "content": [
                {"type": "text", "text": "请结合这张截图继续检查"},
                {"type": "image_url", "image_url": {"url": one_px_png}},
            ],
        },
    ]
    steer_att_run = _RobinRunState(
        run_id="run_steer_att_01",
        session_key=inf_boot_key,
        client_session_id=inf_boot_key,
        principal_id=fake_cred_a.credential_id,
        boot_key=inf_boot_key,
        full_key="",
        conversation_id="c_inf_chain_01",
        request_id="r_steer_att_1",
        response_id="rc_steer_att_1",
        query_text=inf_t1_prompt,
        initial_messages=list(inf_t1_init_msgs),
        execution_state="WAITING_TOOLS",
        attachment_state="TOOL_HANDOFF",
    )
    steer_att_inv1 = _RobinToolInvocation(
        invocation_id="inv_steer_att_1",
        run_id="run_steer_att_01",
        wire_call_id="wire_inf_1",
        wire_call_id_present=True,
        public_tool_call_id="call_inf_tc_01",
        orig_call_name="run_command",
        dsh_tool_name="bash",
        orig_args={"CommandLine": "ls"},
        adapted_args={"command": "ls"},
        status="DISPATCHED",
    )
    steer_att_run.tool_ledger.by_public_id["call_inf_tc_01"] = steer_att_inv1
    steer_att_dec = _RobinStreamDecoder(
        "chatcmpl-steeratt01", int(time.time()), spec.public_id, run=steer_att_run
    )
    steer_att_dec.conversation_id = "c_inf_chain_01"
    steer_att_dec.request_id = "r_steer_att_1"
    steer_att_dec.response_id = "rc_steer_att_1"
    steer_att_dec.pending_tool_calls = [dict(inf_pending_list[0])]
    steer_att_ert = _AcceptERTResp()
    t1_att_done_frame = _build_completed_pq_frame(
        "c_inf_chain_01",
        "r_steer_att_1",
        "rc_steer_att_1",
        "第一轮工具执行完毕。",
    )
    steer_att_actor = _RobinRunActor(
        session_id=inf_boot_key,
        session_key=inf_boot_key,
        boot_key=inf_boot_key,
        full_key="",
        http_session=cast(Any, _FakeSession()),
        response=_DummyResp(),
        iterator=cast(Any, _OneShotFrameIter(t1_att_done_frame)),
        decoder=steer_att_dec,
        run=steer_att_run,
        conversation_id="c_inf_chain_01",
        request_id="r_steer_att_1",
        response_id="rc_steer_att_1",
        ert_response=cast(Any, steer_att_ert),
        credential_id=fake_cred_a.credential_id,
        access_token="tok_cred_a",
        device_id="dev_inf_01",
        pending_tool_calls=list(steer_att_dec.pending_tool_calls),
    )
    steer_att_actor.mux_queue.put_nowait(
        (
            "pq_progress_notice",
            {
                "reason": "unplanned_eof_no_progress",
                "no_progress_reconnects": 3,
                "elapsed_s": 95,
            },
        )
    )
    _ROBIN_ACTIVE_RUNS[steer_att_run.run_id] = steer_att_run
    _robin_park_stream(inf_boot_key, steer_att_actor, is_auxiliary=False)
    tv_steer_att = _gemini_parse_transcript(steer_att_hop_msgs)
    assert len(tv_steer_att.tail_human_attachments) == 1
    assert tv_steer_att.tail_human_user_texts == ["请结合这张截图继续检查"]
    assert tv_steer_att.tail_steer_user_texts == []
    base_steer_att = _gemini_base_payload(
        spec,
        {"model": spec.public_id, "stream": True},
        steer_att_hop_msgs,
        credential_id=fake_cred_a.credential_id,
    )
    assert (
        base_steer_att.get("_ve_request_kind")
        == TurnRequestKind.CRASH_RECOVERY_DEFERRED_CHAIN
    )
    chained_open_payloads.clear()
    t2_att_done_frame = _build_completed_pq_frame(
        "c_inf_chain_01",
        "r_steer_att_2",
        "rc_steer_att_2",
        "已结合上传截图完成第二轮检查。",
    )

    class _SlowOneShotFrameIter:
        def __init__(self, frame_bytes: bytes, *, delay_sec: float = 0.12) -> None:
            self._emitted = False
            self._frame_bytes = frame_bytes
            self._delay_sec = delay_sec

        def __aiter__(self) -> "_SlowOneShotFrameIter":
            return self

        async def __anext__(self) -> bytes:
            if not self._emitted:
                self._emitted = True
                await asyncio.sleep(self._delay_sec)
                return self._frame_bytes
            raise StopAsyncIteration

    async def _fake_open_steer_att_t2_stream(
        _spec: GeminiModelSpec, payload: dict[str, Any]
    ) -> tuple[_GeminiOpenedStream | None, Response | None]:
        chained_open_payloads.append(dict(payload))
        return (
            _GeminiOpenedStream(
                session=cast(Any, _FakeSession()),
                response=_ClosableChainedResp(),
                backend=GEMINI_BACKEND_ROBIN,
                prefetched_chunks=[],
                iterator=cast(
                    Any, _SlowOneShotFrameIter(t2_att_done_frame, delay_sec=0.14)
                ),
                credential_id=fake_cred_a.credential_id,
                access_token="tok_cred_a",
                device_id="dev_inf_01",
            ),
            None,
        )

    cast(Any, client)._open_stream = _fake_open_steer_att_t2_stream
    orig_idle_reminder_sec = _ve_get_global("GEMINI_STREAM_IDLE_REMINDER_SECONDS")
    _ve_patch_global("GEMINI_STREAM_IDLE_REMINDER_SECONDS", 0.05)
    raw_sa_events: list[tuple[str, str]] = []
    try:

        async def _run_steer_att_chained_stream() -> tuple[
            dict[str, Any], str | None, bool
        ]:
            gen_sa, err_sa = await client.chat_stream(
                spec, dict(base_steer_att), steer_att_hop_msgs
            )
            assert err_sa is None and gen_sa is not None

            async def _spy_gen_sa() -> AsyncGenerator[bytes, None]:
                async for raw_b in gen_sa:
                    txt = raw_b.decode("utf-8", errors="replace").strip()
                    if txt.startswith("data: ") and txt != "data: [DONE]":
                        obj = json.loads(txt[6:])
                        choices = obj.get("choices") or []
                        if choices:
                            delta = choices[0].get("delta") or {}
                            c_part = str(delta.get("content") or "")
                            r_part = str(delta.get("reasoning_content") or "")
                            if c_part or r_part:
                                raw_sa_events.append((c_part, r_part))
                    yield raw_b

            msg_sa, finish_sa, _, done_sa = await _selftest_consume_sse_chunks(
                _spy_gen_sa()
            )
            return msg_sa, finish_sa, done_sa

        msg_sa, finish_sa, done_sa = asyncio.run(_run_steer_att_chained_stream())
    finally:
        _ve_patch_global("GEMINI_STREAM_IDLE_REMINDER_SECONDS", orig_idle_reminder_sec)

    assert done_sa is True and finish_sa == "stop"
    assert len(chained_open_payloads) == 1
    chained_atts = chained_open_payloads[0].get("_ve_robin_attachments")
    assert isinstance(chained_atts, list) and len(chained_atts) == 1
    assert chained_open_payloads[0].get("_ve_query_text") == "请结合这张截图继续检查"
    sa_content = str(msg_sa.get("content") or "")
    sa_reasoning = str(msg_sa.get("reasoning_content") or "")
    assert "第一轮工具执行完毕。" in sa_content
    assert "\u2063" in sa_content
    assert "已结合上传截图完成第二轮检查。" in sa_content
    assert "⏳" in sa_reasoning and "已完成 3 次流续接" in sa_reasoning
    assert "远端模型仍在处理中" in sa_reasoning
    # Verify that Turn 2's pre-identity `sse_idle_keepalive` reminders (multiple ticks during the 0.14s wait
    # before `t2_att_done_frame` delivered `r_steer_att_2`) were deduplicated/capped to 1 in `pending_pre_id_chunks`
    # and emitted strictly AFTER `_VE_CHAINED_TURN_SEP` ("\u2063"), never before it:
    sep_ev_idx = next(
        i for i, (c_val, _) in enumerate(raw_sa_events) if "\u2063" in c_val
    )
    idle_ev_indices = [
        i for i, (_, r_val) in enumerate(raw_sa_events) if "远端模型仍在处理中" in r_val
    ]
    assert len(idle_ev_indices) == 1 and idle_ev_indices[0] > sep_ev_idx

    # (5) ERT + ERT coalesce cross-channel pre-identity gating and FIFO ordering:
    #     During chained Turn 2 (while `leading_sep_chunk` is pending and `request_id == ""`),
    #     interleave:
    #       1. outer `"pq"` without request_id ("第二轮外层无ID_PQ_1。")
    #       2. outer `"pq_progress_notice"` without request_id (reconnects=2)
    #       3. outer `"ert_chunks"` without request_id ("第二轮外层无ID_ERT_2。") -> enters ERT coalesce loop
    #       4. inner coalesce `"pq"` without request_id ("第二轮Coalesce无ID_PQ_3。")
    #       5. inner coalesce `"ert_chunks"` without request_id ("第二轮Coalesce无ID_ERT_4。")
    #       6. inner coalesce `"pq"` WITH request_id `r_coalesce_t2_2` ("第二轮Coalesce带ID完成_5。")
    #     Verify that:
    #       - Zero Turn 2 chunks or reminders leak before `_VE_CHAINED_TURN_SEP`;
    #       - Once step 6 binds `("c_inf_chain_01", "r_coalesce_t2_2")` inside the ERT coalesce loop,
    #         `_VE_CHAINED_TURN_SEP` is yielded first, followed in exact FIFO order by steps 1..6;
    #       - Stopping right at `_VE_CHAINED_TURN_SEP` yielded from the ERT coalesce loop sends `AbortGeneration`
    #         for `("c_inf_chain_01", "r_coalesce_t2_2")` and restores `prior_committed_snapshot`.
    for run_Pass_idx in (1, 2):
        coal_t1_run = _RobinRunState(
            run_id=f"run_coal_0{run_Pass_idx}",
            session_key=inf_boot_key,
            client_session_id=inf_boot_key,
            principal_id=fake_cred_a.credential_id,
            boot_key=inf_boot_key,
            full_key="",
            conversation_id="c_inf_chain_01",
            request_id=f"r_coal_t1_{run_Pass_idx}",
            response_id=f"rc_coal_t1_{run_Pass_idx}",
            query_text=inf_t1_prompt,
            initial_messages=list(inf_t1_init_msgs),
            execution_state="WAITING_TOOLS",
            attachment_state="TOOL_HANDOFF",
        )
        coal_t1_inv = _RobinToolInvocation(
            invocation_id=f"inv_coal_{run_Pass_idx}",
            run_id=f"run_coal_0{run_Pass_idx}",
            wire_call_id="wire_inf_1",
            wire_call_id_present=True,
            public_tool_call_id="call_inf_tc_01",
            orig_call_name="run_command",
            dsh_tool_name="bash",
            orig_args={"CommandLine": "ls"},
            adapted_args={"command": "ls"},
            status="DISPATCHED",
        )
        coal_t1_run.tool_ledger.by_public_id["call_inf_tc_01"] = coal_t1_inv
        coal_t1_dec = _RobinStreamDecoder(
            f"chatcmpl-coal0{run_Pass_idx}",
            int(time.time()),
            spec.public_id,
            run=coal_t1_run,
        )
        coal_t1_dec.conversation_id = "c_inf_chain_01"
        coal_t1_dec.request_id = f"r_coal_t1_{run_Pass_idx}"
        coal_t1_dec.response_id = f"rc_coal_t1_{run_Pass_idx}"
        coal_t1_dec.pending_tool_calls = [dict(inf_pending_list[0])]
        coal_t1_done_frame = _build_completed_pq_frame(
            "c_inf_chain_01",
            f"r_coal_t1_{run_Pass_idx}",
            f"rc_coal_t1_{run_Pass_idx}",
            "第一轮已完成。",
        )
        coal_t1_actor = _RobinRunActor(
            session_id=inf_boot_key,
            session_key=inf_boot_key,
            boot_key=inf_boot_key,
            full_key="",
            http_session=cast(Any, _FakeSession()),
            response=_DummyResp(),
            iterator=cast(Any, _OneShotFrameIter(coal_t1_done_frame)),
            decoder=coal_t1_dec,
            run=coal_t1_run,
            conversation_id="c_inf_chain_01",
            request_id=f"r_coal_t1_{run_Pass_idx}",
            response_id=f"rc_coal_t1_{run_Pass_idx}",
            ert_response=cast(Any, _AcceptERTResp()),
            credential_id=fake_cred_a.credential_id,
            access_token="tok_cred_a",
            device_id="dev_inf_01",
            pending_tool_calls=list(coal_t1_dec.pending_tool_calls),
        )
        _ROBIN_ACTIVE_RUNS[coal_t1_run.run_id] = coal_t1_actor.run
        _robin_park_stream(inf_boot_key, coal_t1_actor, is_auxiliary=False)
        _ROBIN_TOOL_HOP_USER_COUNTS.clear()
        base_coal = _gemini_base_payload(
            spec,
            {"model": spec.public_id, "stream": True},
            steer_att_hop_msgs,
            credential_id=fake_cred_a.credential_id,
        )
        assert (
            base_coal.get("_ve_request_kind")
            == TurnRequestKind.CRASH_RECOVERY_DEFERRED_CHAIN
        )

        coal_no_id_pq_1 = _build_completed_pq_frame(
            "c_inf_chain_01",
            "",
            "",
            "第二轮外层无ID_PQ_1。",
            is_completed=False,
        )
        coal_no_id_pq_3 = _build_completed_pq_frame(
            "c_inf_chain_01",
            "",
            "",
            "第二轮外层无ID_PQ_1。第二轮Coalesce无ID_PQ_3。",
            is_completed=False,
        )
        coal_with_id_pq_5 = _build_completed_pq_frame(
            "c_inf_chain_01",
            f"r_coal_t2_{run_Pass_idx}",
            f"rc_coal_t2_{run_Pass_idx}",
            "第二轮外层无ID_PQ_1。第二轮Coalesce无ID_PQ_3。第二轮Coalesce带ID完成_5。",
            is_completed=True,
        )
        coal_ert_chunk_2 = {
            "id": f"chatcmpl-coalert2-{run_Pass_idx}",
            "object": "chat.completion.chunk",
            "created": int(time.time()),
            "model": spec.public_id,
            "choices": [
                {
                    "index": 0,
                    "delta": {"content": "第二轮外层无ID_ERT_2。"},
                    "finish_reason": None,
                }
            ],
        }
        coal_ert_chunk_4 = {
            "id": f"chatcmpl-coalert4-{run_Pass_idx}",
            "object": "chat.completion.chunk",
            "created": int(time.time()),
            "model": spec.public_id,
            "choices": [
                {
                    "index": 0,
                    "delta": {"content": "第二轮Coalesce无ID_ERT_4。"},
                    "finish_reason": None,
                }
            ],
        }

        coal_t2_mux_q: asyncio.Queue[tuple[str, Any]] = asyncio.Queue()

        class _CoalesceInterleaveIter:
            def __init__(
                self,
                mux_q_ref: asyncio.Queue[tuple[str, Any]],
                pq1: bytes,
                ert2: dict[str, Any],
                pq3: bytes,
                ert4: dict[str, Any],
                pq5: bytes,
            ) -> None:
                self._step = 0
                self._mux_q_ref = mux_q_ref
                self._pq1 = pq1
                self._ert2 = ert2
                self._pq3 = pq3
                self._ert4 = ert4
                self._pq5 = pq5

            def __aiter__(self) -> "_CoalesceInterleaveIter":
                return self

            async def __anext__(self) -> bytes:
                if self._step == 0:
                    self._step = 1
                    # First yield the identity-less PQ frame `pq1`; on step 1 we will
                    # enqueue the remaining items after `pq1` has been placed in `mux_queue`.
                    return self._pq1
                if self._step == 1:
                    self._step = 2
                    await asyncio.sleep(0)
                    self._mux_q_ref.put_nowait(
                        (
                            "pq_progress_notice",
                            {
                                "reason": "unplanned_eof_no_progress",
                                "no_progress_reconnects": 2,
                                "elapsed_s": 40,
                            },
                        )
                    )
                    self._mux_q_ref.put_nowait(("ert_chunks", [dict(self._ert2)]))
                    self._mux_q_ref.put_nowait(("pq", self._pq3))
                    self._mux_q_ref.put_nowait(("ert_chunks", [dict(self._ert4)]))
                    self._mux_q_ref.put_nowait(("pq", self._pq5))
                    # Hold the PQ stream open briefly so `_pq_driver_loop` does not trigger
                    # an unplanned-EOF rollover while the ERT coalesce loop drains `_mux_q_ref`:
                    await asyncio.sleep(0.08)
                raise StopAsyncIteration

        coal_h2_resp = _robin_synthetic_response(200, "ok")
        coal_iter_inst = _CoalesceInterleaveIter(
            coal_t2_mux_q,
            coal_no_id_pq_1,
            coal_ert_chunk_2,
            coal_no_id_pq_3,
            coal_ert_chunk_4,
            coal_with_id_pq_5,
        )

        async def _fake_open_coal_t2_stream(
            _spec: GeminiModelSpec,
            payload: dict[str, Any],
            _resp: _RobinHTTP2Response = coal_h2_resp,
            _mux_q: asyncio.Queue[tuple[str, Any]] = coal_t2_mux_q,
            _iter: _CoalesceInterleaveIter = coal_iter_inst,
        ) -> tuple[_GeminiOpenedStream | None, Response | None]:
            return (
                _GeminiOpenedStream(
                    session=cast(Any, _FakeSession()),
                    response=_resp,
                    backend=GEMINI_BACKEND_ROBIN,
                    prefetched_chunks=[],
                    iterator=cast(Any, _iter),
                    mux_queue=_mux_q,
                    credential_id=fake_cred_a.credential_id,
                    access_token="tok_cred_a",
                    device_id="dev_inf_01",
                ),
                None,
            )

        cast(Any, client)._open_stream = _fake_open_coal_t2_stream
        coal_abort_calls: list[tuple[str, str]] = []

        async def _spy_coal_abort(
            _session: Any,
            _access_token: str,
            conversation_id: str,
            request_id: str,
            *,
            device_id: str = "",
            server_token: str = "",
            run: _RobinRunState | None = None,
            _sink: list[tuple[str, str]] = coal_abort_calls,
        ) -> bool:
            _sink.append((str(conversation_id), str(request_id)))
            if run is not None:
                run.cancellation_state = "CONFIRMED"
            return True

        _ve_patch_global("_robin_send_abort_generation", _spy_coal_abort)
        try:
            if run_Pass_idx == 1:
                # Pass 1: consume the full stream and verify exact FIFO ordering after `_VE_CHAINED_TURN_SEP`
                coal_events: list[tuple[str, str]] = []

                async def _run_coal_full(
                    _ev_sink: list[tuple[str, str]] = coal_events,
                    _base_c: dict[str, Any] = base_coal,
                ) -> None:
                    gen_c1, err_c1 = await client.chat_stream(
                        spec, dict(_base_c), steer_att_hop_msgs
                    )
                    assert err_c1 is None and gen_c1 is not None
                    async for raw_b in gen_c1:
                        txt = raw_b.decode("utf-8", errors="replace").strip()
                        if txt.startswith("data: ") and txt != "data: [DONE]":
                            obj = json.loads(txt[6:])
                            choices = obj.get("choices") or []
                            if choices:
                                delta = choices[0].get("delta") or {}
                                c_p = str(delta.get("content") or "")
                                r_p = str(delta.get("reasoning_content") or "")
                                if c_p or r_p:
                                    _ev_sink.append((c_p, r_p))

                asyncio.run(_run_coal_full())
                # Expected Turn 1 + Turn 2 event sequence:
                # [0] Turn 1 model attribution reasoning ("使用了 ... 模型")
                # [1] Turn 1 content: "第一轮已完成。"
                # [2] Turn 2 separator: "\u2063"
                # [3] Buffered Turn 2 model attribution reasoning ("使用了 ... 模型", held until after "\u2063"!)
                # [4] Buffered outer PQ 1: "第二轮外层无ID_PQ_1。"
                # [5] Buffered outer progress notice: reasoning with "已完成 2 次流续接"
                # [6] Buffered outer ERT 2: "第二轮外层无ID_ERT_2。"
                # [7] Buffered coalesce PQ 3: "第二轮Coalesce无ID_PQ_3。"
                # [8] Buffered coalesce ERT 4: "第二轮Coalesce无ID_ERT_4。"
                # [9] Coalesce PQ 5 (with id): "第二轮Coalesce带ID完成_5。"
                assert len(coal_events) >= 10
                assert "使用了 " in coal_events[0][1]
                assert coal_events[1][0] == "第一轮已完成。"
                assert coal_events[2][0] == _VE_CHAINED_TURN_SEP
                assert "使用了 " in coal_events[3][1]
                assert coal_events[4][0] == "第二轮外层无ID_PQ_1。"
                assert "已完成 2 次流续接" in coal_events[5][1]
                assert coal_events[6][0] == "第二轮外层无ID_ERT_2。"
                assert coal_events[7][0] == "第二轮Coalesce无ID_PQ_3。"
                assert coal_events[8][0] == "第二轮Coalesce无ID_ERT_4。"
                assert coal_events[9][0] == "第二轮Coalesce带ID完成_5。"
            else:
                # Pass 2: stop (`aclose()`) right when `_VE_CHAINED_TURN_SEP` is yielded from inside ERT coalesce
                async def _run_coal_stop_at_sep(
                    _base_c: dict[str, Any] = base_coal,
                ) -> None:
                    gen_c2, err_c2 = await client.chat_stream(
                        spec, dict(_base_c), steer_att_hop_msgs
                    )
                    assert err_c2 is None and gen_c2 is not None
                    async for raw_b in gen_c2:
                        if "\u2063" in raw_b.decode("utf-8", errors="replace"):
                            break
                    await gen_c2.aclose()

                asyncio.run(_run_coal_stop_at_sep())
                assert ("c_inf_chain_01", "r_coal_t2_2") in coal_abort_calls
                restored_coal = _ROBIN_SESSION_STATE_CACHE.get(inf_boot_key)
                assert (
                    restored_coal is not None
                    and restored_coal.parent_request_id == "r_coal_t1_2"
                    and restored_coal.binding_state == "committed"
                )
        finally:
            _ve_patch_global("_robin_send_abort_generation", orig_send_abort_gen)

    # (6) `@VEH MCP Server` injection lifecycle across account-switch rebuilds, same-account forks,
    #     failed `_open_stream` retries, and existing-`conv_id` continuations — driving the REAL
    #     `GeminiHTTPClient._open_stream` method and asserting the actual outbound gRPC wire bytes
    #     passed to `_robin_post_http2_grpc`:
    orig_relay_enabled = _ve_get_global("_relay_enabled")
    orig_relay_wait_ready = _ve_get_global("_relay_wait_ready")
    orig_post_h2_grpc = _ve_get_global("_robin_post_http2_grpc")
    orig_resolve_bard_mode = _ve_get_global("_robin_resolve_bard_mode_id")
    orig_ensure_dev_reg = _ve_get_global("_robin_ensure_device_registered")
    _ve_patch_global("_relay_enabled", lambda: True)
    _ve_patch_global("_relay_wait_ready", lambda _timeout=0.0: True)
    veh_captured_wire_bodies: list[bytes] = []
    veh_captured_urls: list[str] = []
    veh_fail_first = False

    async def _fake_resolve_bard_mode(
        _session: Any,
        _access_token: str,
        _device_id: str,
        **_kwargs: Any,
    ) -> str:
        return "mode_selftest_01"

    async def _fake_ensure_dev_reg(
        _session: Any,
        _access_token: str,
        _device_id: str,
        **_kwargs: Any,
    ) -> bool:
        return True

    async def _spy_post_h2_grpc(
        url: str,
        headers: dict[str, str],
        payload: bytes,
        *,
        end_stream: bool = True,
        **_kwargs: Any,
    ) -> _RobinHTTP2Response:
        nonlocal veh_fail_first
        if url == GEMINI_ROBIN_PROD_URL:
            veh_captured_urls.append(url)
            veh_captured_wire_bodies.append(bytes(payload))
            if veh_fail_first:
                veh_fail_first = False
                return _robin_synthetic_response(502, "synthetic open failure")
            done_fr = _build_completed_pq_frame(
                "c_veh_new_01",
                "r_veh_01",
                "rc_veh_01",
                "ok",
            )
            return _RobinHTTP2Response(
                200,
                {"content-type": "application/grpc", "grpc-status": "0"},
                None,
                None,
                None,
                0,
                [done_fr],
            )
        return _RobinHTTP2Response(
            200,
            {"content-type": "application/grpc", "grpc-status": "0"},
            None,
            None,
            None,
            0,
            [],
        )

    _ve_patch_global("_robin_resolve_bard_mode_id", _fake_resolve_bard_mode)
    _ve_patch_global("_robin_ensure_device_registered", _fake_ensure_dev_reg)
    _ve_patch_global("_robin_post_http2_grpc", _spy_post_h2_grpc)
    cast(Any, client)._open_stream = GeminiHTTPClient._open_stream.__get__(
        client, GeminiHTTPClient
    )
    try:
        veh_tools = [
            {
                "type": "function",
                "function": {
                    "name": "bash",
                    "description": "Run bash",
                    "parameters": {"type": "object", "properties": {}},
                },
            }
        ]
        # 6a. Account switch rebuild (`conv_id == ""`, `_dsh_has_prior_turn == True` with prior turns in `messages`):
        acct_switch_msgs: list[dict[str, Any]] = [
            {"role": "user", "content": session_desc_reminder},
            {"role": "user", "content": time_ctx_t1_s1},
            {"role": "user", "content": "账号A的第一轮问题"},
            {"role": "assistant", "content": "账号A的第一轮回答"},
            {"role": "user", "content": "切换到账号B后继续提问"},
        ]
        assert _dsh_has_prior_turn(acct_switch_msgs) is True
        base_acct_sw = _gemini_base_payload(
            spec,
            {"model": spec.public_id, "stream": True, "tools": veh_tools},
            acct_switch_msgs,
            credential_id=fake_cred_b.credential_id,
        )
        assert not str(base_acct_sw.get("_ve_robin_conv_id") or "").strip()
        veh_captured_wire_bodies.clear()
        veh_captured_urls.clear()
        gen_v1, err_v1 = asyncio.run(
            client.chat_stream(spec, dict(base_acct_sw), acct_switch_msgs)
        )
        assert err_v1 is None and gen_v1 is not None
        asyncio.run(_selftest_consume_sse_chunks(gen_v1))
        assert (
            len(veh_captured_wire_bodies) == 1
            and veh_captured_urls[0] == GEMINI_ROBIN_PROD_URL
        )

        def _selftest_unpack_wire(body: bytes) -> bytes:
            return b"".join(_robin_unpack_grpc_frames(bytearray(body)))

        assert f"切换到账号B后继续提问{_VE_RELAY_VEH_MENTION_SUFFIX}".encode(
            "utf-8"
        ) in _selftest_unpack_wire(veh_captured_wire_bodies[0])

        # 6b. Same-account fork (`::fork::br_veh_fork_01`, `conv_id == ""`, same `boot_key`):
        fork_msgs: list[dict[str, Any]] = [
            {"role": "user", "content": session_desc_reminder},
            {"role": "user", "content": time_ctx_t1_s1},
            {"role": "user", "content": "账号A的第一轮问题"},
            {"role": "assistant", "content": "账号A的第一轮回答"},
            {"role": "user", "content": "在同一账号下从历史分叉出新分支提问"},
        ]
        base_fork = _gemini_base_payload(
            spec,
            {"model": spec.public_id, "stream": True, "tools": veh_tools},
            fork_msgs,
            credential_id=fake_cred_a.credential_id,
        )
        base_fork["_ve_robin_conv_id"] = ""
        base_fork["_ve_session_key"] = (
            f"{base_fork['_ve_boot_key']}::fork::br_veh_fork_01"
        )
        veh_captured_wire_bodies.clear()
        veh_captured_urls.clear()
        gen_v2, err_v2 = asyncio.run(
            client.chat_stream(spec, dict(base_fork), fork_msgs)
        )
        assert err_v2 is None and gen_v2 is not None
        asyncio.run(_selftest_consume_sse_chunks(gen_v2))
        assert len(veh_captured_wire_bodies) == 1
        assert (
            f"在同一账号下从历史分叉出新分支提问{_VE_RELAY_VEH_MENTION_SUFFIX}".encode(
                "utf-8"
            )
            in _selftest_unpack_wire(veh_captured_wire_bodies[0])
        )

        # 6c. Initial `_open_stream` failure followed by retry on the same `boot_key` (`conv_id == ""`):
        retry_msgs: list[dict[str, Any]] = [
            {"role": "user", "content": session_desc_reminder},
            {"role": "user", "content": time_ctx_t1_s1},
            {"role": "user", "content": "首轮打开失败后重试"},
        ]
        base_retry = _gemini_base_payload(
            spec,
            {"model": spec.public_id, "stream": True, "tools": veh_tools},
            retry_msgs,
            credential_id=fake_cred_a.credential_id,
        )
        veh_captured_wire_bodies.clear()
        veh_captured_urls.clear()
        veh_fail_first = True
        gen_v3_fail, err_v3_fail = asyncio.run(
            client.chat_stream(spec, dict(base_retry), retry_msgs)
        )
        assert gen_v3_fail is None and err_v3_fail is not None
        gen_v3_ok, err_v3_ok = asyncio.run(
            client.chat_stream(spec, dict(base_retry), retry_msgs)
        )
        assert err_v3_ok is None and gen_v3_ok is not None
        asyncio.run(_selftest_consume_sse_chunks(gen_v3_ok))
        assert len(veh_captured_wire_bodies) == 2
        assert f"首轮打开失败后重试{_VE_RELAY_VEH_MENTION_SUFFIX}".encode(
            "utf-8"
        ) in _selftest_unpack_wire(veh_captured_wire_bodies[0])
        assert f"首轮打开失败后重试{_VE_RELAY_VEH_MENTION_SUFFIX}".encode(
            "utf-8"
        ) in _selftest_unpack_wire(veh_captured_wire_bodies[1])

        # 6d. Continuation on an existing remote conversation with the SAME already-injected
        #     toolset (`c_veh_new_01` committed by 6b) does NOT re-inject:
        base_cont = dict(base_fork)
        base_cont["_ve_robin_conv_id"] = "c_veh_new_01"
        base_cont["_ve_robin_parent_req_id"] = "r_veh_01"
        base_cont["_ve_robin_parent_resp_id"] = "rc_veh_01"
        veh_captured_wire_bodies.clear()
        veh_captured_urls.clear()
        gen_v4, err_v4 = asyncio.run(
            client.chat_stream(spec, dict(base_cont), fork_msgs)
        )
        assert err_v4 is None and gen_v4 is not None
        asyncio.run(_selftest_consume_sse_chunks(gen_v4))
        assert len(veh_captured_wire_bodies) == 1
        assert _VE_RELAY_VEH_MENTION_SUFFIX.encode(
            "utf-8"
        ) not in _selftest_unpack_wire(veh_captured_wire_bodies[0])

        # 6e. Toolset transitions on the SAME remote conversation:
        #     tool-less turn -> Plan (read-only) -> Plan (same) -> Agent (expanded) -> Plan (shrunk) -> tool-less turn:
        plan_tools = [
            {
                "type": "function",
                "function": {
                    "name": "read_file",
                    "description": "Read a workspace file",
                    "parameters": {
                        "type": "object",
                        "properties": {"filepath": {"type": "string"}},
                        "required": ["filepath"],
                    },
                },
            },
            {
                "type": "function",
                "function": {
                    "name": "ls",
                    "description": "List workspace directory",
                    "parameters": {"type": "object", "properties": {}},
                },
            },
        ]
        agent_tools = [
            *plan_tools,
            {
                "type": "function",
                "function": {
                    "name": "edit_existing_file",
                    "description": "Edit an existing workspace file",
                    "parameters": {
                        "type": "object",
                        "properties": {"filepath": {"type": "string"}},
                        "required": ["filepath"],
                    },
                },
            },
        ]
        plan_hash = _robin_tools_signature(plan_tools)
        agent_hash = _robin_tools_signature(agent_tools)
        assert plan_hash and agent_hash and plan_hash != agent_hash

        # R1: Chat mode (no tools) establishes `c_veh_new_01` without injecting `@VEH MCP Server`
        cont_r1_msgs: list[dict[str, Any]] = [
            {"role": "system", "content": "You are a helpful coding assistant."},
            {"role": "user", "content": "先在 Chat 模式随便聊一句"},
        ]
        base_r1 = _gemini_base_payload(
            spec,
            {"model": spec.public_id, "stream": True},
            cont_r1_msgs,
            credential_id=fake_cred_a.credential_id,
        )
        veh_captured_wire_bodies.clear()
        gen_r1, err_r1 = asyncio.run(
            client.chat_stream(spec, dict(base_r1), cont_r1_msgs)
        )
        assert err_r1 is None and gen_r1 is not None
        asyncio.run(_selftest_consume_sse_chunks(gen_r1))
        assert len(veh_captured_wire_bodies) == 1
        assert _VE_RELAY_VEH_MENTION_SUFFIX.encode(
            "utf-8"
        ) not in _selftest_unpack_wire(veh_captured_wire_bodies[0])

        # R2: Switch to Plan mode (read-only tools) on the SAME `conv_id` -> late inject `@VEH MCP Server`
        cont_r2_msgs: list[dict[str, Any]] = [
            *cont_r1_msgs,
            {"role": "assistant", "content": "ok"},
            {"role": "user", "content": "切到 Plan 模式看下代码"},
        ]
        base_r2 = _gemini_base_payload(
            spec,
            {"model": spec.public_id, "stream": True, "tools": plan_tools},
            cont_r2_msgs,
            credential_id=fake_cred_a.credential_id,
        )
        assert base_r2.get("_ve_robin_conv_id") == "c_veh_new_01"
        veh_captured_wire_bodies.clear()
        gen_r2, err_r2 = asyncio.run(
            client.chat_stream(spec, dict(base_r2), cont_r2_msgs)
        )
        assert err_r2 is None and gen_r2 is not None
        asyncio.run(_selftest_consume_sse_chunks(gen_r2))
        assert len(veh_captured_wire_bodies) == 1
        assert f"切到 Plan 模式看下代码{_VE_RELAY_VEH_MENTION_SUFFIX}".encode(
            "utf-8"
        ) in _selftest_unpack_wire(veh_captured_wire_bodies[0])

        # R3: Stay in Plan mode (same toolset) -> must NOT re-inject
        cont_r3_msgs: list[dict[str, Any]] = [
            *cont_r2_msgs,
            {"role": "assistant", "content": "ok"},
            {"role": "user", "content": "继续在 Plan 模式分析"},
        ]
        base_r3 = _gemini_base_payload(
            spec,
            {"model": spec.public_id, "stream": True, "tools": plan_tools},
            cont_r3_msgs,
            credential_id=fake_cred_a.credential_id,
        )
        assert base_r3.get("_ve_robin_conv_id") == "c_veh_new_01"
        veh_captured_wire_bodies.clear()
        gen_r3, err_r3 = asyncio.run(
            client.chat_stream(spec, dict(base_r3), cont_r3_msgs)
        )
        assert err_r3 is None and gen_r3 is not None
        asyncio.run(_selftest_consume_sse_chunks(gen_r3))
        assert len(veh_captured_wire_bodies) == 1
        assert _VE_RELAY_VEH_MENTION_SUFFIX.encode(
            "utf-8"
        ) not in _selftest_unpack_wire(veh_captured_wire_bodies[0])

        # R4: Switch Plan -> Agent (expanded toolset) -> re-injects to refresh `tools/list`;
        #     also verify 6f: if `_open_stream` fails first (502), retry still injects!
        cont_r4_msgs: list[dict[str, Any]] = [
            *cont_r3_msgs,
            {"role": "assistant", "content": "ok"},
            {"role": "user", "content": "切到 Agent 模式修改文件"},
        ]
        base_r4 = _gemini_base_payload(
            spec,
            {"model": spec.public_id, "stream": True, "tools": agent_tools},
            cont_r4_msgs,
            credential_id=fake_cred_a.credential_id,
        )
        assert base_r4.get("_ve_robin_conv_id") == "c_veh_new_01"
        veh_captured_wire_bodies.clear()
        veh_fail_first = True
        gen_r4_fail, err_r4_fail = asyncio.run(
            client.chat_stream(spec, dict(base_r4), cont_r4_msgs)
        )
        assert gen_r4_fail is None and err_r4_fail is not None
        gen_r4_ok, err_r4_ok = asyncio.run(
            client.chat_stream(spec, dict(base_r4), cont_r4_msgs)
        )
        assert err_r4_ok is None and gen_r4_ok is not None
        asyncio.run(_selftest_consume_sse_chunks(gen_r4_ok))
        assert len(veh_captured_wire_bodies) == 2
        assert f"切到 Agent 模式修改文件{_VE_RELAY_VEH_MENTION_SUFFIX}".encode(
            "utf-8"
        ) in _selftest_unpack_wire(veh_captured_wire_bodies[0])
        assert f"切到 Agent 模式修改文件{_VE_RELAY_VEH_MENTION_SUFFIX}".encode(
            "utf-8"
        ) in _selftest_unpack_wire(veh_captured_wire_bodies[1])

        # R5: Switch Agent -> Plan (shrunk read-only toolset) -> refreshes mention AND Relay
        #     blocks write tool `edit_existing_file` while listing current Plan tools
        cont_r5_msgs: list[dict[str, Any]] = [
            *cont_r4_msgs,
            {"role": "assistant", "content": "ok"},
            {"role": "user", "content": "切回 Plan 只读模式"},
        ]
        base_r5 = _gemini_base_payload(
            spec,
            {"model": spec.public_id, "stream": True, "tools": plan_tools},
            cont_r5_msgs,
            credential_id=fake_cred_a.credential_id,
        )
        assert base_r5.get("_ve_robin_conv_id") == "c_veh_new_01"
        veh_captured_wire_bodies.clear()
        gen_r5, err_r5 = asyncio.run(
            client.chat_stream(spec, dict(base_r5), cont_r5_msgs)
        )
        assert err_r5 is None and gen_r5 is not None
        asyncio.run(_selftest_consume_sse_chunks(gen_r5))
        assert len(veh_captured_wire_bodies) == 1
        assert f"切回 Plan 只读模式{_VE_RELAY_VEH_MENTION_SUFFIX}".encode(
            "utf-8"
        ) in _selftest_unpack_wire(veh_captured_wire_bodies[0])
        plan_check_run = _RobinRunState(
            run_id="run_selftest_plan_guard",
            session_key=str(base_r5.get("_ve_session_key") or ""),
            client_session_id=str(base_r5.get("_ve_session_id") or ""),
            principal_id=fake_cred_a.credential_id,
            boot_key=str(base_r5.get("_ve_boot_key") or ""),
            full_key=str(base_r5.get("_ve_full_key") or ""),
            conversation_id="c_veh_new_01",
            dsh_tools=plan_tools,
            execution_state="RUNNING",
        )
        import types as _selftest_types

        plan_check_actor = cast(
            _RobinRunActor, _selftest_types.SimpleNamespace(run=plan_check_run)
        )
        _ROBIN_ACTIVE_RUNS[plan_check_run.run_id] = plan_check_run
        _relay_bind_active_run(plan_check_run, plan_check_actor)
        try:
            st_blk, _, body_blk = asyncio.run(
                _relay_mcp_tools_call(
                    "edit_existing_file",
                    {"filepath": "test.py"},
                    rpc_id=91,
                    http_id="h_plan_blk",
                    connection_id="c_plan_blk",
                    abort_evt=None,
                )
            )
            assert st_blk == 200
            blk_doc = json.loads(body_blk.decode("utf-8"))
            assert blk_doc["error"]["code"] == -32602
            assert "unknown tool: edit_existing_file" in blk_doc["error"]["message"]
            assert "ls, read_file" in blk_doc["error"]["message"]

            # R6: A follow-up request without `tools` clears lingering same-session Relay
            #     binding and returns a clear rejection on `tools/call`
            cont_r6_msgs: list[dict[str, Any]] = [
                *cont_r5_msgs,
                {"role": "assistant", "content": "ok"},
                {"role": "user", "content": "不带工具的普通文本追问"},
            ]
            base_r6 = _gemini_base_payload(
                spec,
                {"model": spec.public_id, "stream": True},
                cont_r6_msgs,
                credential_id=fake_cred_a.credential_id,
            )
            veh_captured_wire_bodies.clear()
            gen_r6, err_r6 = asyncio.run(
                client.chat_stream(spec, dict(base_r6), cont_r6_msgs)
            )
            assert err_r6 is None and gen_r6 is not None
            asyncio.run(_selftest_consume_sse_chunks(gen_r6))
            assert _relay_active_run() is None
            assert _VE_RELAY_VEH_MENTION_SUFFIX.encode(
                "utf-8"
            ) not in _selftest_unpack_wire(veh_captured_wire_bodies[0])
            st_chat, _, body_chat = asyncio.run(
                _relay_mcp_tools_call(
                    "read_file",
                    {"filepath": "test.py"},
                    rpc_id=92,
                    http_id="h_chat_blk",
                    connection_id="c_chat_blk",
                    abort_evt=None,
                )
            )
            assert st_chat == 200
            chat_doc = json.loads(body_chat.decode("utf-8"))
            assert chat_doc["result"]["isError"] is True
            assert (
                "no client tools are attached"
                in chat_doc["result"]["content"][0]["text"]
            )
        finally:
            _ROBIN_ACTIVE_RUNS.pop(plan_check_run.run_id, None)
            _relay_clear_active_run(plan_check_run)
    finally:
        _ve_patch_global("_relay_enabled", orig_relay_enabled)
        _ve_patch_global("_relay_wait_ready", orig_relay_wait_ready)
        _ve_patch_global("_robin_post_http2_grpc", orig_post_h2_grpc)
        _ve_patch_global("_robin_resolve_bard_mode_id", orig_resolve_bard_mode)
        _ve_patch_global("_robin_ensure_device_registered", orig_ensure_dev_reg)

    # (6g) Streaming `[...[invalid URL]...](<path>)` restoration in `_RobinAnswerProjector` + `_RobinActionCardFilter`:
    #      verify full link restoration (plain path, `#L..` range, `file://` URI, label prefix/suffix
    #      such as `[[invalid URL]:322-324](...)`, `[scripts/[invalid URL]](...)`, `[scripts/[invalid URL]:12](...)`,
    #      whitespace `%20` CommonMark `<...>` wrapping, >512-char Google-wrapped links, HTTP untouched),
    #      character-by-character streaming without tearing partial markers, and bounded debug snippet dedupe:
    inv_url_raw = (
        "已更新 [[invalid URL]](</w/workspace/GUIDE.md>) 与 "
        "[[invalid URL]](</w/workspace/NOTES.md#L16-L24>) 及 "
        "[[invalid URL]](file:///w/workspace/INDEX.md#L8)，"
        "位置：[[invalid URL]:322-324](https://www.google.com/search?q=scripts/sample-tool.sh%23L322-L324)、"
        "[[invalid URL]](https://www.google.com/search?q=scripts/sample-tool.sh%23L390-L396)、"
        "[scripts/[invalid URL]](https://www.google.com/search?q=scripts/sample-tool.sh%23L12)、"
        "[scripts/[invalid URL]:12](https://www.google.com/search?q=scripts/sample-tool.sh%23L12)、"
        "[[invalid URL]](https://www.google.com/search?q=scripts/my%20file.md%23L12)、"
        "[[invalid URL]](https://www.google.com/search?q=file:///w/workspace/SPEC.md%23L4)，"
        "保留 [[invalid URL]](https://example.com/a.md) 与末尾 [[invalid URL]]"
    )
    inv_url_expected = (
        "已更新 [GUIDE.md](</w/workspace/GUIDE.md>) 与 "
        "[NOTES.md:16-24](</w/workspace/NOTES.md#L16-L24>) 及 "
        "[INDEX.md:8](file:///w/workspace/INDEX.md#L8)，"
        "位置：[sample-tool.sh:322-324](scripts/sample-tool.sh#L322-L324)、"
        "[sample-tool.sh:390-396](scripts/sample-tool.sh#L390-L396)、"
        "[scripts/sample-tool.sh:12](scripts/sample-tool.sh#L12)、"
        "[scripts/sample-tool.sh:12](scripts/sample-tool.sh#L12)、"
        "[my file.md:12](<scripts/my file.md#L12>)、"
        "[SPEC.md:4](/w/workspace/SPEC.md#L4)，"
        "保留 [[invalid URL]](https://example.com/a.md) 与末尾 [[invalid URL]]"
    )
    assert _robin_restore_invalid_url_links(inv_url_raw) == inv_url_expected
    inv_proj = _RobinAnswerProjector()
    inv_ac_filter = _RobinActionCardFilter()
    streamed_out = ""
    for end_i in range(1, len(inv_url_raw) + 1):
        delta_i = inv_proj.update_snapshot(inv_url_raw[:end_i])
        if delta_i:
            streamed_out += inv_ac_filter.feed(delta_i)
    proj_tail_i = inv_proj.flush()
    if proj_tail_i:
        streamed_out += inv_ac_filter.feed(proj_tail_i)
    streamed_out += inv_ac_filter.flush()
    assert streamed_out == inv_url_expected
    assert inv_proj.committed_text == inv_url_expected

    # Very long (>4200-char, beyond POSIX PATH_MAX) Google-wrapped link must also stream cleanly without tearing:
    long_rel_path = "/".join(["nested_segment_dir"] * 220) + "/long-target.sh"
    long_link_raw = f"参考 [[invalid URL]](https://www.google.com/search?q={long_rel_path}%23L42) 结束"
    assert len(long_link_raw) > 4200
    long_link_expected = f"参考 [long-target.sh:42]({long_rel_path}#L42) 结束"
    assert _robin_restore_invalid_url_links(long_link_raw) == long_link_expected
    long_proj = _RobinAnswerProjector()
    long_ac = _RobinActionCardFilter()
    long_streamed = ""
    for end_i in range(1, len(long_link_raw) + 1, 17):
        d_i = long_proj.update_snapshot(long_link_raw[:end_i])
        if d_i:
            long_streamed += long_ac.feed(d_i)
    d_last = long_proj.update_snapshot(long_link_raw)
    if d_last:
        long_streamed += long_ac.feed(d_last)
    t_i = long_proj.flush()
    if t_i:
        long_streamed += long_ac.feed(t_i)
    long_streamed += long_ac.flush()
    assert long_streamed == long_link_expected

    # (7) Pre-identity timeout (`GEMINI_FIRST_EVENT_TIMEOUT_SECONDS`) across BOTH the main loop
    #     and the ERT coalesce loop, verifying fast failure, snapshot restoration, pending pre-id
    #     chunk discard, Relay pending cancellation, and HTTP session cleanup:
    orig_first_ev_timeout = _ve_get_global("GEMINI_FIRST_EVENT_TIMEOUT_SECONDS")
    _ve_patch_global("GEMINI_FIRST_EVENT_TIMEOUT_SECONDS", 0.08)
    try:
        for mode_idx in (1, 2):
            pre_to_t1_run = _RobinRunState(
                run_id=f"run_pre_to_0{mode_idx}",
                session_key=inf_boot_key,
                client_session_id=inf_boot_key,
                principal_id=fake_cred_a.credential_id,
                boot_key=inf_boot_key,
                full_key="",
                conversation_id="c_inf_chain_01",
                request_id=f"r_pre_to_t1_{mode_idx}",
                response_id=f"rc_pre_to_t1_{mode_idx}",
                query_text=inf_t1_prompt,
                initial_messages=list(inf_t1_init_msgs),
                execution_state="WAITING_TOOLS",
                attachment_state="TOOL_HANDOFF",
            )
            pre_to_t1_inv = _RobinToolInvocation(
                invocation_id=f"inv_pre_to_{mode_idx}",
                run_id=f"run_pre_to_0{mode_idx}",
                wire_call_id="wire_inf_1",
                wire_call_id_present=True,
                public_tool_call_id="call_inf_tc_01",
                orig_call_name="run_command",
                dsh_tool_name="bash",
                orig_args={"CommandLine": "ls"},
                adapted_args={"command": "ls"},
                status="DISPATCHED",
            )
            pre_to_t1_run.tool_ledger.by_public_id["call_inf_tc_01"] = pre_to_t1_inv
            pre_to_t1_dec = _RobinStreamDecoder(
                f"chatcmpl-preto0{mode_idx}",
                int(time.time()),
                spec.public_id,
                run=pre_to_t1_run,
            )
            pre_to_t1_dec.conversation_id = "c_inf_chain_01"
            pre_to_t1_dec.request_id = f"r_pre_to_t1_{mode_idx}"
            pre_to_t1_dec.response_id = f"rc_pre_to_t1_{mode_idx}"
            pre_to_t1_dec.pending_tool_calls = [dict(inf_pending_list[0])]
            pre_to_t1_done_fr = _build_completed_pq_frame(
                "c_inf_chain_01",
                f"r_pre_to_t1_{mode_idx}",
                f"rc_pre_to_t1_{mode_idx}",
                "第一轮在身份超时前已完成。",
            )
            pre_to_t1_actor = _RobinRunActor(
                session_id=inf_boot_key,
                session_key=inf_boot_key,
                boot_key=inf_boot_key,
                full_key="",
                http_session=cast(Any, _FakeSession()),
                response=_DummyResp(),
                iterator=cast(Any, _OneShotFrameIter(pre_to_t1_done_fr)),
                decoder=pre_to_t1_dec,
                run=pre_to_t1_run,
                conversation_id="c_inf_chain_01",
                request_id=f"r_pre_to_t1_{mode_idx}",
                response_id=f"rc_pre_to_t1_{mode_idx}",
                ert_response=cast(Any, _AcceptERTResp()),
                credential_id=fake_cred_a.credential_id,
                access_token="tok_cred_a",
                device_id="dev_inf_01",
                pending_tool_calls=list(pre_to_t1_dec.pending_tool_calls),
            )
            _ROBIN_ACTIVE_RUNS[pre_to_t1_run.run_id] = pre_to_t1_actor.run
            _robin_park_stream(inf_boot_key, pre_to_t1_actor, is_auxiliary=False)
            _ROBIN_TOOL_HOP_USER_COUNTS.clear()
            base_pre_to = _gemini_base_payload(
                spec,
                {"model": spec.public_id, "stream": True},
                steer_att_hop_msgs,
                credential_id=fake_cred_a.credential_id,
            )
            pre_to_t2_sess = _FakeSession()
            pre_to_t2_mux_q: asyncio.Queue[tuple[str, Any]] = asyncio.Queue()
            no_id_leak_pq = _build_completed_pq_frame(
                "c_inf_chain_01",
                "",
                "",
                "绝不应在身份超时后泄漏的无ID片段",
                is_completed=False,
            )

            class _NeverIdentityIter:
                def __init__(
                    self,
                    mux_q_ref: asyncio.Queue[tuple[str, Any]],
                    enter_coalesce: bool,
                    no_id_pq: bytes,
                ) -> None:
                    self._step = 0
                    self._mux_q_ref = mux_q_ref
                    self._enter_coalesce = enter_coalesce
                    self._no_id_pq = no_id_pq

                def __aiter__(self) -> "_NeverIdentityIter":
                    return self

                async def __anext__(self) -> bytes:
                    if self._step == 0:
                        self._step = 1
                        if self._enter_coalesce:
                            self._mux_q_ref.put_nowait(
                                (
                                    "ert_chunks",
                                    [
                                        {
                                            "id": "chatcmpl-preto-ert",
                                            "object": "chat.completion.chunk",
                                            "created": int(time.time()),
                                            "model": spec.public_id,
                                            "choices": [
                                                {
                                                    "index": 0,
                                                    "delta": {
                                                        "content": "绝不应泄漏的无ID_ERT"
                                                    },
                                                    "finish_reason": None,
                                                }
                                            ],
                                        }
                                    ],
                                )
                            )
                        return self._no_id_pq
                    await asyncio.sleep(0.18)
                    raise StopAsyncIteration

            pre_to_h2_resp = _robin_synthetic_response(200, "ok")
            pre_to_iter = _NeverIdentityIter(
                pre_to_t2_mux_q, mode_idx == 2, no_id_leak_pq
            )

            async def _fake_open_pre_to_t2(
                _spec: GeminiModelSpec,
                payload: dict[str, Any],
                _sess: _FakeSession = pre_to_t2_sess,
                _resp: _RobinHTTP2Response = pre_to_h2_resp,
                _mux_q: asyncio.Queue[tuple[str, Any]] = pre_to_t2_mux_q,
                _it: _NeverIdentityIter = pre_to_iter,
            ) -> tuple[_GeminiOpenedStream | None, Response | None]:
                return (
                    _GeminiOpenedStream(
                        session=cast(Any, _sess),
                        response=_resp,
                        backend=GEMINI_BACKEND_ROBIN,
                        prefetched_chunks=[],
                        iterator=cast(Any, _it),
                        mux_queue=_mux_q,
                        credential_id=fake_cred_a.credential_id,
                        access_token="tok_cred_a",
                        device_id="dev_inf_01",
                    ),
                    None,
                )

            cast(Any, client)._open_stream = _fake_open_pre_to_t2

            async def _run_pre_to(
                _base_p: dict[str, Any] = base_pre_to,
            ) -> tuple[dict[str, Any], str | None, bool]:
                gen_pt, err_pt = await client.chat_stream(
                    spec, dict(_base_p), steer_att_hop_msgs
                )
                assert err_pt is None and gen_pt is not None
                msg_pt, fin_pt, _, done_pt = await _selftest_consume_sse_chunks(gen_pt)
                return msg_pt, fin_pt, done_pt

            msg_pt, fin_pt, done_pt = asyncio.run(_run_pre_to())
            assert done_pt is True and fin_pt == "stop"
            pt_content = str(msg_pt.get("content") or "")
            assert "第一轮在身份超时前已完成。" in pt_content
            assert _VE_CHAINED_TURN_SEP in pt_content
            assert "串联追问未完成" in pt_content
            assert "waiting for upstream Robin request identity" in pt_content
            assert "绝不应在身份超时后泄漏的无ID片段" not in pt_content
            assert "绝不应泄漏的无ID_ERT" not in pt_content
            assert pre_to_t2_sess.closed is True
            restored_pt = _ROBIN_SESSION_STATE_CACHE.get(inf_boot_key)
            assert (
                restored_pt is not None
                and restored_pt.parent_request_id == f"r_pre_to_t1_{mode_idx}"
                and restored_pt.binding_state == "committed"
            )
    finally:
        _ve_patch_global("GEMINI_FIRST_EVENT_TIMEOUT_SECONDS", orig_first_ev_timeout)

    # (8) Interrupted/aborted turn continuation alignment:
    #     8a. `_robin_parse_conversation_turns` extracts `response_id` from both `f1.f4.f1.f1`
    #         (when aborted early with only `f1` and `f19=1`) and `f1.f4.f4` (when `f1.f4.f5`
    #         history states are present without `f1.f4.f1`):
    early_abort_t4 = _pb_bytes_field(
        1, _pb_bytes_field(1, "rc_selftest_early_01") + _pb_varint_field(19, 1)
    ) + _pb_bytes_field(4, "rc_selftest_early_01")
    early_abort_turn = _pb_bytes_field(
        1,
        _pb_bytes_field(1, "c_selftest_ab_01") + _pb_bytes_field(2, "r_selftest_ab_01"),
    ) + _pb_bytes_field(4, early_abort_t4)
    hist_only_t4 = (
        _pb_bytes_field(4, "rc_selftest_hist_02")
        + _pb_bytes_field(5, _pb_varint_field(1, 1))
        + _pb_varint_field(10, 1)
        + _pb_varint_field(11, 1)
    )
    hist_only_turn = _pb_bytes_field(
        1,
        _pb_bytes_field(1, "c_selftest_ab_01") + _pb_bytes_field(2, "r_selftest_ab_02"),
    ) + _pb_bytes_field(4, hist_only_t4)
    parsed_ab_turns = _robin_parse_conversation_turns(
        _robin_pack_grpc_frames(
            [_pb_bytes_field(1, early_abort_turn) + _pb_bytes_field(1, hist_only_turn)]
        )
    )
    assert len(parsed_ab_turns) == 2
    assert parsed_ab_turns[0]["request_id"] == "r_selftest_ab_01"
    assert parsed_ab_turns[0]["response_id"] == "rc_selftest_early_01"
    assert parsed_ab_turns[1]["request_id"] == "r_selftest_ab_02"
    assert parsed_ab_turns[1]["response_id"] == "rc_selftest_hist_02"

    #     8b. Turn 1 manual stop during `ProcessQuery` before `response_id` arrives on the stream:
    #         `finally:` sends `AbortGeneration`, resolves `rc_...` via `ListConversationTurns`,
    #         preserves `(c_, r_1, rc_1)`, and Turn 2 chains directly onto `(c_, r_1, rc_1)`:
    ab_t1_u = "测试首轮中途手动停止后继续第二轮"
    ab_t2_u = "测试第二轮接续首轮上下文"
    ab_t1_msgs: list[dict[str, Any]] = [
        {"role": "user", "content": session_desc_reminder},
        {"role": "user", "content": time_ctx_t1_s1},
        {"role": "user", "content": ab_t1_u},
    ]
    base_ab_t1 = _gemini_base_payload(
        spec,
        {"model": spec.public_id, "stream": True},
        ab_t1_msgs,
        credential_id=fake_cred_a.credential_id,
    )
    ab_t1_no_rc_inner = _pb_bytes_field(
        2,
        _pb_bytes_field(1, "c_selftest_stop_01")
        + _pb_bytes_field(2, "r_selftest_stop_01"),
    ) + _pb_bytes_field(
        1,
        _pb_bytes_field(1, "")
        + _pb_bytes_field(2, _pb_bytes_field(1, "首轮部分流式回答"))
        + _pb_varint_field(19, 1),
    )
    ab_t1_no_rc_frame = _robin_pack_grpc_frames(
        [_pb_bytes_field(1003, _pb_bytes_field(1, ab_t1_no_rc_inner))]
    )

    class _FirstFrameThenHangIter:
        def __init__(self, first_frame: bytes) -> None:
            self._emitted = False
            self._first_frame = first_frame

        def __aiter__(self) -> "_FirstFrameThenHangIter":
            return self

        async def __anext__(self) -> bytes:
            if not self._emitted:
                self._emitted = True
                return self._first_frame
            await asyncio.sleep(3600)
            raise StopAsyncIteration

    ab_t1_sess = _FakeSession()

    async def _fake_open_ab_t1(
        _spec: GeminiModelSpec, _payload: dict[str, Any]
    ) -> tuple[_GeminiOpenedStream | None, Response | None]:
        return (
            _GeminiOpenedStream(
                session=cast(Any, ab_t1_sess),
                response=_ClosableChainedResp(),
                backend=GEMINI_BACKEND_ROBIN,
                prefetched_chunks=[],
                iterator=cast(Any, _FirstFrameThenHangIter(ab_t1_no_rc_frame)),
                credential_id=fake_cred_a.credential_id,
                access_token="tok_cred_a",
                device_id="dev_inf_01",
            ),
            None,
        )

    cast(Any, client)._open_stream = _fake_open_ab_t1
    ab_t1_abort_calls: list[tuple[str, str]] = []
    ab_t1_list_turns_calls: list[tuple[str, str]] = []

    async def _spy_ab_t1_abort(
        _session: Any,
        _access_token: str,
        conversation_id: str,
        request_id: str,
        *,
        device_id: str = "",
        server_token: str = "",
        run: _RobinRunState | None = None,
    ) -> bool:
        ab_t1_abort_calls.append((str(conversation_id), str(request_id)))
        if run is not None:
            run.cancellation_state = "CONFIRMED"
        return True

    async def _spy_resolve_rc_list_turns(
        _session: Any,
        _access_token: str,
        conversation_id: str,
        request_id: str,
        *,
        device_id: str = "",
        server_token: str = "",
    ) -> str:
        ab_t1_list_turns_calls.append((str(conversation_id), str(request_id)))
        return "rc_selftest_stop_01"

    orig_resolve_rc_fn = _ve_get_global("_robin_resolve_response_id_via_list_turns")
    _ve_patch_global("_robin_send_abort_generation", _spy_ab_t1_abort)
    _ve_patch_global(
        "_robin_resolve_response_id_via_list_turns", _spy_resolve_rc_list_turns
    )
    try:

        async def _run_ab_t1_stop() -> None:
            gen_ab1, err_ab1 = await client.chat_stream(
                spec, dict(base_ab_t1), ab_t1_msgs
            )
            assert err_ab1 is None and gen_ab1 is not None
            async for raw_b in gen_ab1:
                if "首轮部分流式回答" in raw_b.decode("utf-8", errors="replace"):
                    break
            await gen_ab1.aclose()

        asyncio.run(_run_ab_t1_stop())
    finally:
        _ve_patch_global("_robin_send_abort_generation", orig_send_abort_gen)
        _ve_patch_global(
            "_robin_resolve_response_id_via_list_turns", orig_resolve_rc_fn
        )

    assert ab_t1_abort_calls == [("c_selftest_stop_01", "r_selftest_stop_01")]
    assert ab_t1_list_turns_calls == [("c_selftest_stop_01", "r_selftest_stop_01")]
    assert ab_t1_sess.closed is True
    ab_t2_msgs: list[dict[str, Any]] = [
        *ab_t1_msgs,
        {"role": "assistant", "content": "首轮部分流式回答"},
        {
            "role": "user",
            "content": "Time sampled while preparing turn 2, step 1: 2026-01-01T00:01:00.000Z.",
        },
        {"role": "user", "content": ab_t2_u},
    ]
    base_ab_t2 = _gemini_base_payload(
        spec,
        {"model": spec.public_id, "stream": True},
        ab_t2_msgs,
        credential_id=fake_cred_a.credential_id,
    )
    assert base_ab_t2.get("_ve_robin_conv_id") == "c_selftest_stop_01"
    assert base_ab_t2.get("_ve_robin_parent_req_id") == "r_selftest_stop_01"
    assert base_ab_t2.get("_ve_robin_parent_resp_id") == "rc_selftest_stop_01"
    assert base_ab_t2.get("_ve_query_text") == ab_t2_u

    #     8c. Two-step manual stop during Turn 1 tool execution (`SHORT_CIRCUIT_ABORTED_TOOL_STOP`
    #         followed by a separate Turn 2 request) preserves `(c_, r_1, rc_1)` and chains Turn 2:
    ab_tool_t1_u = "测试首轮工具执行中途点击停止后单独发送第二轮"
    ab_tool_t1_bk = _dsh_boot_key(fake_cred_a.credential_id, ab_tool_t1_u)
    ab_tool_t1_init: list[dict[str, Any]] = [
        {"role": "user", "content": session_desc_reminder},
        {"role": "user", "content": time_ctx_t1_s1},
        {"role": "user", "content": ab_tool_t1_u},
    ]
    _robin_store_continuation(
        ab_tool_t1_bk,
        ab_tool_t1_init,
        "c_selftest_ab_tool_01",
        "r_selftest_ab_tool_01",
        "rc_selftest_ab_tool_01",
        credential_id=fake_cred_a.credential_id,
        binding_state="provisional",
    )
    ab_tool_run = _RobinRunState(
        run_id="run_ab_tool_01",
        session_key=ab_tool_t1_bk,
        client_session_id=ab_tool_t1_bk,
        principal_id=fake_cred_a.credential_id,
        boot_key=ab_tool_t1_bk,
        full_key="",
        conversation_id="c_selftest_ab_tool_01",
        request_id="r_selftest_ab_tool_01",
        response_id="rc_selftest_ab_tool_01",
        query_text=ab_tool_t1_u,
        initial_messages=list(ab_tool_t1_init),
        execution_state="WAITING_TOOLS",
        attachment_state="TOOL_HANDOFF",
    )
    ab_tool_dec = _RobinStreamDecoder(
        "chatcmpl-abtool01", int(time.time()), spec.public_id, run=ab_tool_run
    )
    ab_tool_dec.conversation_id = "c_selftest_ab_tool_01"
    ab_tool_dec.request_id = "r_selftest_ab_tool_01"
    ab_tool_dec.response_id = "rc_selftest_ab_tool_01"
    ab_tool_dec.pending_tool_calls = [dict(inf_pending_list[0])]
    ab_tool_actor = _RobinRunActor(
        session_id=ab_tool_t1_bk,
        session_key=ab_tool_t1_bk,
        boot_key=ab_tool_t1_bk,
        full_key="",
        http_session=cast(Any, _FakeSession()),
        response=_DummyResp(),
        iterator=cast(Any, iter(())),
        decoder=ab_tool_dec,
        run=ab_tool_run,
        conversation_id="c_selftest_ab_tool_01",
        request_id="r_selftest_ab_tool_01",
        response_id="rc_selftest_ab_tool_01",
        credential_id=fake_cred_a.credential_id,
        access_token="tok_cred_a",
        device_id="dev_inf_01",
        pending_tool_calls=list(ab_tool_dec.pending_tool_calls),
    )
    _ROBIN_ACTIVE_RUNS[ab_tool_run.run_id] = ab_tool_run
    _robin_park_stream(ab_tool_t1_bk, ab_tool_actor, is_auxiliary=False)
    ab_tool_stop_msgs: list[dict[str, Any]] = [
        *ab_tool_t1_init,
        {
            "role": "assistant",
            "content": "",
            "tool_calls": [
                {
                    "id": "call_inf_tc_01",
                    "type": "function",
                    "function": {"name": "bash", "arguments": '{"command":"ls"}'},
                }
            ],
        },
        {
            "role": "tool",
            "tool_call_id": "call_inf_tc_01",
            "name": "bash",
            "content": "Error: tool call aborted",
        },
    ]
    base_ab_tool_stop = _gemini_base_payload(
        spec,
        {"model": spec.public_id, "stream": True},
        ab_tool_stop_msgs,
        credential_id=fake_cred_a.credential_id,
    )
    assert (
        base_ab_tool_stop.get("_ve_request_kind")
        == TurnRequestKind.SHORT_CIRCUIT_ABORTED_TOOL_STOP
    )
    ab_tool_t2_msgs: list[dict[str, Any]] = [
        *ab_tool_stop_msgs,
        {
            "role": "user",
            "content": "Time sampled while preparing turn 2, step 1: 2026-01-01T00:01:00.000Z.",
        },
        {"role": "user", "content": ab_t2_u},
    ]
    base_ab_tool_t2 = _gemini_base_payload(
        spec,
        {"model": spec.public_id, "stream": True},
        ab_tool_t2_msgs,
        credential_id=fake_cred_a.credential_id,
    )
    assert (
        base_ab_tool_t2.get("_ve_request_kind") == TurnRequestKind.NEW_CONVERSATION_TURN
    )
    assert base_ab_tool_t2.get("_ve_robin_conv_id") == "c_selftest_ab_tool_01"
    assert base_ab_tool_t2.get("_ve_robin_parent_req_id") == "r_selftest_ab_tool_01"
    assert base_ab_tool_t2.get("_ve_robin_parent_resp_id") == "rc_selftest_ab_tool_01"
    assert base_ab_tool_t2.get("_ve_query_text") == ab_t2_u

    #     8d. Multi-turn interruption chain (`Turn A completed -> Turn B interrupted -> Turn C interrupted -> Turn D`):
    #         Verifies that Turn C chains onto `(c_, r_B, rc_B)` (never overwriting Turn B's slot under `r_A`)
    #         and Turn D chains onto `(c_, r_C, rc_C)` (never overwriting `r_A` or `r_B`), while rewinding
    #         `messages` to discard an interrupted turn still chains onto the prior committed turn:
    chain_int_u_a = "多轮中断测试：第一轮正常完成"
    chain_int_a_a = "第一轮已完成回答"
    chain_int_u_b = "多轮中断测试：第二轮执行工具后发生中断"
    chain_int_u_c = "多轮中断测试：第三轮继续后再次发生中断"
    chain_int_u_d = "多轮中断测试：第四轮最终恢复并继续"
    chain_int_bk = _dsh_boot_key(fake_cred_a.credential_id, chain_int_u_a)
    msgs_turn_a_done: list[dict[str, Any]] = [
        {"role": "user", "content": session_desc_reminder},
        {"role": "user", "content": time_ctx_t1_s1},
        {"role": "user", "content": chain_int_u_a},
        {"role": "assistant", "content": chain_int_a_a},
    ]
    st_chain_a = _robin_store_continuation(
        chain_int_bk,
        msgs_turn_a_done[:3],
        "c_selftest_chain_int_01",
        "r_selftest_turn_A",
        "rc_selftest_turn_A",
        credential_id=fake_cred_a.credential_id,
        binding_state="committed",
        committed_answer=chain_int_a_a,
    )
    assert st_chain_a is not None and st_chain_a.synced_turn_count == 2
    msgs_turn_b_start: list[dict[str, Any]] = [
        *msgs_turn_a_done,
        {
            "role": "user",
            "content": "Time sampled while preparing turn 2, step 1: 2026-01-01T00:02:00.000Z.",
        },
        {"role": "user", "content": chain_int_u_b},
    ]
    base_turn_b = _gemini_base_payload(
        spec,
        {"model": spec.public_id, "stream": True},
        msgs_turn_b_start,
        credential_id=fake_cred_a.credential_id,
    )
    assert base_turn_b.get("_ve_robin_parent_req_id") == "r_selftest_turn_A"
    # Turn B starts, stores provisional `(r_selftest_turn_B, rc_selftest_turn_B)`, and then rolls back on interruption:
    st_chain_b_prov = _robin_store_continuation(
        chain_int_bk,
        msgs_turn_b_start,
        "c_selftest_chain_int_01",
        "r_selftest_turn_B",
        "rc_selftest_turn_B",
        credential_id=fake_cred_a.credential_id,
        binding_state="provisional",
        parent_conv_id="c_selftest_chain_int_01",
    )
    assert st_chain_b_prov is not None
    assert st_chain_b_prov.parent_request_id == "r_selftest_turn_A"
    assert st_chain_b_prov.interrupted_req_id == "r_selftest_turn_B"
    assert st_chain_b_prov.interrupted_resp_id == "rc_selftest_turn_B"
    run_chain_b = _RobinRunState(
        run_id="run_chain_int_B",
        session_key=st_chain_a.session_key,
        client_session_id=st_chain_a.client_session_id,
        principal_id=fake_cred_a.credential_id,
        boot_key=chain_int_bk,
        full_key=st_chain_a.full_key,
        conversation_id="c_selftest_chain_int_01",
        request_id="r_selftest_turn_B",
        response_id="rc_selftest_turn_B",
        parent_conv_id="c_selftest_chain_int_01",
        parent_req_id="r_selftest_turn_A",
        parent_resp_id="rc_selftest_turn_A",
        initial_messages=list(msgs_turn_b_start),
        provisional_owner_epoch=st_chain_b_prov.owner_epoch,
    )
    _robin_rollback_uncommitted_run_continuation(
        run_chain_b,
        session_id=st_chain_a.session_key,
        session_key=st_chain_a.session_key,
        boot_key=chain_int_bk,
        full_key=st_chain_a.full_key,
        credential_id=fake_cred_a.credential_id,
        messages=msgs_turn_b_start,
        req_id_hint="r_selftest_turn_B",
        resp_id_hint="rc_selftest_turn_B",
        conv_id_hint="c_selftest_chain_int_01",
        owner_epoch_hint=st_chain_b_prov.owner_epoch,
    )
    # Turn C arrives with Turn B's tool calls/outputs still in `messages` -> MUST chain onto `r_selftest_turn_B`!
    msgs_turn_c_start: list[dict[str, Any]] = [
        *msgs_turn_b_start,
        {
            "role": "assistant",
            "content": "",
            "tool_calls": [
                {
                    "id": "call_chain_b_01",
                    "type": "function",
                    "function": {"name": "bash", "arguments": '{"command":"pwd"}'},
                }
            ],
        },
        {
            "role": "tool",
            "tool_call_id": "call_chain_b_01",
            "name": "bash",
            "content": "/w/workspace\n[exit code: 0]",
        },
        {
            "role": "user",
            "content": "Time sampled while preparing turn 3, step 1: 2026-01-01T00:03:00.000Z.",
        },
        {"role": "user", "content": chain_int_u_c},
    ]
    base_turn_c = _gemini_base_payload(
        spec,
        {"model": spec.public_id, "stream": True},
        msgs_turn_c_start,
        credential_id=fake_cred_a.credential_id,
    )
    assert base_turn_c.get("_ve_robin_conv_id") == "c_selftest_chain_int_01"
    assert base_turn_c.get("_ve_robin_parent_req_id") == "r_selftest_turn_B"
    assert base_turn_c.get("_ve_robin_parent_resp_id") == "rc_selftest_turn_B"
    assert base_turn_c.get("_ve_query_text") == chain_int_u_c
    # Now Turn C (`r_selftest_turn_C, rc_selftest_turn_C`) ALSO gets interrupted after running tools:
    st_chain_c_prov = _robin_store_continuation(
        chain_int_bk,
        msgs_turn_c_start,
        "c_selftest_chain_int_01",
        "r_selftest_turn_C",
        "rc_selftest_turn_C",
        credential_id=fake_cred_a.credential_id,
        binding_state="provisional",
        parent_conv_id="c_selftest_chain_int_01",
    )
    assert st_chain_c_prov is not None
    assert st_chain_c_prov.parent_request_id == "r_selftest_turn_B"
    assert st_chain_c_prov.interrupted_req_id == "r_selftest_turn_C"
    run_chain_c = _RobinRunState(
        run_id="run_chain_int_C",
        session_key=st_chain_a.session_key,
        client_session_id=st_chain_a.client_session_id,
        principal_id=fake_cred_a.credential_id,
        boot_key=chain_int_bk,
        full_key=st_chain_a.full_key,
        conversation_id="c_selftest_chain_int_01",
        request_id="r_selftest_turn_C",
        response_id="rc_selftest_turn_C",
        parent_conv_id="c_selftest_chain_int_01",
        parent_req_id="r_selftest_turn_B",
        parent_resp_id="rc_selftest_turn_B",
        initial_messages=list(msgs_turn_c_start),
        provisional_owner_epoch=st_chain_c_prov.owner_epoch,
    )
    _robin_rollback_uncommitted_run_continuation(
        run_chain_c,
        session_id=st_chain_a.session_key,
        session_key=st_chain_a.session_key,
        boot_key=chain_int_bk,
        full_key=st_chain_a.full_key,
        credential_id=fake_cred_a.credential_id,
        messages=msgs_turn_c_start,
        req_id_hint="r_selftest_turn_C",
        resp_id_hint="rc_selftest_turn_C",
        conv_id_hint="c_selftest_chain_int_01",
        owner_epoch_hint=st_chain_c_prov.owner_epoch,
    )
    # Turn D arrives after Turn C was interrupted by a harness crash -> MUST chain onto `r_selftest_turn_C`!
    msgs_turn_d_start: list[dict[str, Any]] = [
        *msgs_turn_c_start,
        {
            "role": "assistant",
            "content": "",
            "tool_calls": [
                {
                    "id": "call_chain_c_01",
                    "type": "function",
                    "function": {"name": "bash", "arguments": '{"command":"ls"}'},
                }
            ],
        },
        {
            "role": "tool",
            "tool_call_id": "call_chain_c_01",
            "name": "bash",
            "content": "The tool call was interrupted after it was recorded.",
        },
        {
            "role": "user",
            "content": "Time sampled while preparing turn 4, step 1: 2026-01-01T00:04:00.000Z.",
        },
        {"role": "user", "content": chain_int_u_d},
    ]
    base_turn_d = _gemini_base_payload(
        spec,
        {"model": spec.public_id, "stream": True},
        msgs_turn_d_start,
        credential_id=fake_cred_a.credential_id,
    )
    assert base_turn_d.get("_ve_robin_conv_id") == "c_selftest_chain_int_01"
    assert base_turn_d.get("_ve_robin_parent_req_id") == "r_selftest_turn_C"
    assert base_turn_d.get("_ve_robin_parent_resp_id") == "rc_selftest_turn_C"
    assert base_turn_d.get("_ve_query_text") == chain_int_u_d

    # Regression: Forking from Turn 1 (`prior_cnt == 2`) of a compacted session whose latest remote
    # turn (`interrupted_req_id` / `interrupted_resp_id`, `interrupted_turn_count == 11`) was
    # interrupted, and choosing `continue` ("继续原远端会话"), MUST inherit the interrupted tip
    # `(interrupted_req_id, interrupted_resp_id)` rather than falling back to the older
    # `(parent_req_id, parent_resp_id)` and overwriting the interrupted turn slot.
    fork_int_u1 = "首轮任务：初始化项目架构"
    fork_int_a1 = "首轮已完成架构初始化。"
    fork_int_msgs_t1: list[dict[str, Any]] = [
        {"role": "user", "content": fork_int_u1},
        {"role": "assistant", "content": fork_int_a1},
    ]
    fork_int_sid, fork_int_bk, fork_int_fk = _dsh_conversation_keys(
        fake_cred_a.credential_id, fork_int_msgs_t1
    )
    fork_int_root = _RobinSessionState(
        session_key=fork_int_fk,
        client_session_id=fork_int_sid,
        principal_id=fake_cred_a.credential_id,
        boot_key=fork_int_bk,
        full_key=fork_int_fk,
        conversation_id="c_selftest_fork_int_01",
        parent_request_id="r_selftest_turn_56",
        parent_response_id="rc_selftest_turn_56",
        binding_state="committed",
        synced_turn_count=56,
        synced_turns_hash="hash_turn_56",
        interrupted_req_id="r_selftest_turn_57_int",
        interrupted_resp_id="rc_selftest_turn_57_int",
        interrupted_turn_count=11,
        interrupted_turns_hash="hash_turn_57_compacted",
        compacted=True,
    )
    _robin_bind_session_in_cache(fork_int_root)
    _m_ve_gemini_common_store.get_dsh_store().upsert_session(
        session_key=fork_int_root.session_key,
        client_session_id=fork_int_root.client_session_id,
        principal_id=fork_int_root.principal_id,
        boot_key=fork_int_root.boot_key,
        full_key=fork_int_root.full_key,
        conversation_id=fork_int_root.conversation_id,
        parent_req_id=fork_int_root.parent_request_id,
        parent_resp_id=fork_int_root.parent_response_id,
        binding_state="committed",
        synced_turn_count=56,
        synced_turns_hash="hash_turn_56",
        interrupted_req_id="r_selftest_turn_57_int",
        interrupted_resp_id="rc_selftest_turn_57_int",
        interrupted_turn_count=11,
        interrupted_turns_hash="hash_turn_57_compacted",
        compacted=True,
    )
    fork_int_call_id = f"{_VE_FORK_CALL_ID_PREFIX}int01"
    fork_int_continue_msgs: list[dict[str, Any]] = [
        *fork_int_msgs_t1,
        {"role": "user", "content": "刚才中断了，继续完成"},
        {
            "role": "assistant",
            "content": "",
            "tool_calls": [
                {
                    "id": fork_int_call_id,
                    "type": "function",
                    "function": {
                        "name": "ask_user_question",
                        "arguments": json.dumps(
                            {"questions": [{"id": _VE_FORK_QUESTION_ID}]},
                            ensure_ascii=False,
                        ),
                    },
                }
            ],
        },
        {
            "role": "tool",
            "tool_call_id": fork_int_call_id,
            "name": "ask_user_question",
            "content": json.dumps(
                {
                    "answers": [
                        {
                            "id": _VE_FORK_QUESTION_ID,
                            "selected": [_VE_FORK_OPTION_CONTINUE],
                        }
                    ]
                },
                ensure_ascii=False,
            ),
        },
    ]
    base_fork_int = _gemini_base_payload(
        spec,
        {"model": spec.public_id, "stream": True},
        fork_int_continue_msgs,
        credential_id=fake_cred_a.credential_id,
    )
    assert base_fork_int.get("_ve_robin_conv_id") == "c_selftest_fork_int_01"
    assert base_fork_int.get("_ve_robin_parent_req_id") == "r_selftest_turn_57_int"
    assert base_fork_int.get("_ve_robin_parent_resp_id") == "rc_selftest_turn_57_int"
    assert fork_int_root.interrupted_req_id == "r_selftest_turn_57_int"


@selftest(domain="gemini.robin", inline=True)
def test_gemini_multi_client_refactor_and_stream_driver():
    """Verify `GeminiTranscriptView`, `GeminiTurnPlan`, Continue `mergeSplitReplies` + `toolCalls`, full Robin/AIS stream matrix, and side-effect-free debug API."""
    _m_ve_gemini_common_store.get_dsh_store().reset_for_tests()
    with _ROBIN_SESSION_STATE_LOCK:
        _ROBIN_SESSION_STATE_CACHE.clear()
    with _m_ve_gemini_robin_state._ROBIN_PARKED_STREAMS_LOCK:
        _m_ve_gemini_robin_state._ROBIN_PARKED_STREAMS.clear()
    _ais_reset_sessions_for_tests()
    spec = GeminiModelSpec.from_public_id("gemini:app/gemini-4-carbon-high")
    fake_cred = GeminiOAuthCredential(
        credential_id="cred_mc_01",
        access_token="ya29.mc_tok",
        refresh_token="1//mc_ref",
        client_id="cid_mc",
        client_secret="sec_mc",
        expiry=time.time() + 3600,
        auth_method="gemini_app",
    )
    client = GeminiHTTPClient([fake_cred], backend=GEMINI_BACKEND_ROBIN)
    continue_tools: list[dict[str, Any]] = [
        {
            "type": "function",
            "function": {
                "name": "read_file",
                "parameters": {
                    "type": "object",
                    "properties": {"filepath": {"type": "string"}},
                },
            },
        },
        {
            "type": "function",
            "function": {
                "name": "read_file_range",
                "parameters": {
                    "type": "object",
                    "properties": {
                        "filepath": {"type": "string"},
                        "startLine": {"type": "number"},
                        "endLine": {"type": "number"},
                    },
                },
            },
        },
        {
            "type": "function",
            "function": {
                "name": "create_new_file",
                "parameters": {
                    "type": "object",
                    "properties": {
                        "filepath": {"type": "string"},
                        "contents": {"type": "string"},
                    },
                },
            },
        },
        {
            "type": "function",
            "function": {
                "name": "single_find_and_replace",
                "parameters": {
                    "type": "object",
                    "properties": {
                        "filepath": {"type": "string"},
                        "old_string": {"type": "string"},
                        "new_string": {"type": "string"},
                    },
                },
            },
        },
        {
            "type": "function",
            "function": {
                "name": "multi_edit",
                "parameters": {
                    "type": "object",
                    "properties": {
                        "filepath": {"type": "string"},
                        "edits": {"type": "array"},
                    },
                },
            },
        },
        {
            "type": "function",
            "function": {
                "name": "ls",
                "parameters": {
                    "type": "object",
                    "properties": {"dirPath": {"type": "string"}},
                },
            },
        },
        {
            "type": "function",
            "function": {
                "name": "view_subdirectory",
                "parameters": {
                    "type": "object",
                    "properties": {"directory_path": {"type": "string"}},
                },
            },
        },
        {
            "type": "function",
            "function": {
                "name": "file_glob_search",
                "parameters": {
                    "type": "object",
                    "properties": {"pattern": {"type": "string"}},
                },
            },
        },
        {
            "type": "function",
            "function": {
                "name": "grep_search",
                "parameters": {
                    "type": "object",
                    "properties": {"query": {"type": "string"}},
                },
            },
        },
        {
            "type": "function",
            "function": {
                "name": "run_terminal_command",
                "parameters": {
                    "type": "object",
                    "properties": {"command": {"type": "string"}},
                },
            },
        },
        {
            "type": "function",
            "function": {
                "name": "ask_user_question",
                "parameters": {
                    "type": "object",
                    "properties": {"questions": {"type": "array"}},
                },
            },
        },
    ]

    # 1. `<file_content path="...">` normalization across Turn 1 and Turn 2 (`boot_key`, `turns_hash`, AI Studio digest)
    #    Mirrors Continue `messageContent.ts:replaceFileContentBlocks` (`messageContent.regression.test.ts`):
    #    - Line-anchored opening & closing tags;
    #    - Double-quoted, single-quoted, and bare `path=...` + extra attributes + case-insensitive;
    #    - Self-closing `<file_content path="..."/>` replaced first so it never swallows a following full block;
    #    - Mid-line prose mentions (`这里的代码示例是 <file_content path="a.py">...</file_content>`) are NOT touched!
    u1_with_file_block = '<file_content path="src/main.ts">\nconst a = 1;\n</file_content>\n请分析 src/main.ts'
    u1_stripped_history = "[file: src/main.ts]请分析 src/main.ts"
    assert _dsh_replace_file_content_blocks(u1_with_file_block) == u1_stripped_history
    assert _dsh_boot_key("cred_mc_01", u1_with_file_block) == _dsh_boot_key(
        "cred_mc_01", "[file: src/main.ts]\n请分析 src/main.ts"
    )
    assert _robin_compute_turns_hash(
        [("user", u1_with_file_block), ("assistant", "分析完成。")]
    ) == _robin_compute_turns_hash(
        [
            ("user", "[file: src/main.ts]\n请分析 src/main.ts"),
            ("assistant", "分析完成。"),
        ]
    )
    assert _ais_build_link_digest(
        "", False, [[None, u1_with_file_block]]
    ) == _ais_build_link_digest("", False, [[None, u1_stripped_history]])
    # Single-quoted, bare path, extra attributes, uppercase, no-path fallback, self-closing + full block, and mid-line prose safety
    assert (
        _dsh_replace_file_content_blocks(
            "<file_content path='sp aced.py'>\nX\n</file_content>\n"
        )
        == "[file: sp aced.py]"
    )
    assert (
        _dsh_replace_file_content_blocks(
            "<file_content path=bare.py>\nY\n</file_content>\n"
        )
        == "[file: bare.py]"
    )
    assert (
        _dsh_replace_file_content_blocks(
            "<file_content path=src/main.ts>\nY\n</file_content>\n"
        )
        == "[file: src/main.ts]"
    )
    assert (
        _dsh_replace_file_content_blocks("<file_content path=/w/workspace/a.py/>\n")
        == "[file: /w/workspace/a.py]"
    )
    assert (
        _dsh_replace_file_content_blocks(
            '<FILE_CONTENT PATH="a.py" other="x">\nZ\n</FILE_CONTENT>\n'
        )
        == "[file: a.py]"
    )
    assert (
        _dsh_replace_file_content_blocks("<file_content>\nZ\n</file_content>\n")
        == "[file]"
    )
    assert _dsh_replace_file_content_blocks("<file_content/>\n") == "[file]"
    assert (
        _dsh_replace_file_content_blocks(
            '<file_content path="slim.py"/>\nprose between\n<file_content path="full.py">\nBODY\n</file_content>\n'
        )
        == "[file: slim.py]prose between\n[file: full.py]"
    )
    inline_prose_sample = (
        'A real block looks like <file_content path="x.py"> inline here.\n'
        "Then, on its own line, the real attachment:\n"
        '<file_content path="real.py">\nCODE\n</file_content>\n'
    )
    inline_prose_out = _dsh_replace_file_content_blocks(inline_prose_sample)
    assert '<file_content path="x.py"> inline here.' in inline_prose_out
    assert "[file: real.py]" in inline_prose_out
    assert "CODE" not in inline_prose_out
    inline_single_line = '这里的代码示例是 <file_content path="a.py">...</file_content> 以及 <file_content path="b.py"/>'
    assert _dsh_replace_file_content_blocks(inline_single_line) == inline_single_line

    # 2. Continue `mergeSplitReplies` compatibility in `_dsh_partition_messages`:
    #    - 1st assistant reply group stays unmerged;
    #    - 2nd+ assistant reply groups merge consecutive assistant texts with `""` BOTH without AND WITH `tool_calls`;
    #    - Any `user` message (even runtime-context-only or job_notice user messages skipped from `clean_turns`) OR tool-call-only 1st assistant group flushes the assistant group boundary identically to Continue `sessionHistory.ts`.
    tc_sample = [
        {
            "id": "call_cont_tc_1",
            "type": "function",
            "function": {
                "name": "read_file",
                "arguments": '{"filepath":"src/main.ts"}',
            },
        }
    ]
    msgs_before_merge_with_tc = [
        {"role": "user", "content": "问题一"},
        {"role": "assistant", "content": "首轮A。"},
        {"role": "user", "content": "问题二"},
        {"role": "assistant", "content": "第二轮前半段"},
        {"role": "assistant", "content": "与后半段。", "tool_calls": tc_sample},
        {
            "role": "tool",
            "tool_call_id": "call_cont_tc_1",
            "name": "read_file",
            "content": "const a = 1;",
        },
        {"role": "assistant", "content": "工具后回复A"},
        {"role": "assistant", "content": "工具后回复B。"},
    ]
    msgs_after_merge_with_tc = [
        {"role": "user", "content": "问题一"},
        {"role": "assistant", "content": "首轮A。"},
        {"role": "user", "content": "问题二"},
        {
            "role": "assistant",
            "content": "第二轮前半段与后半段。",
            "tool_calls": tc_sample,
        },
        {
            "role": "tool",
            "tool_call_id": "call_cont_tc_1",
            "name": "read_file",
            "content": "const a = 1;",
        },
        {"role": "assistant", "content": "工具后回复A工具后回复B。"},
    ]
    turns_before, _ = _dsh_partition_messages(msgs_before_merge_with_tc)
    turns_after, _ = _dsh_partition_messages(msgs_after_merge_with_tc)
    assert turns_before == turns_after
    assert _robin_compute_turns_hash(turns_before) == _robin_compute_turns_hash(
        turns_after
    )
    assert turns_before[-2] == ("assistant", "第二轮前半段与后半段。")
    assert turns_before[-1] == ("assistant", "工具后回复A工具后回复B。")

    # 2b. Ignored user messages (runtime-context-only & job_notice) MUST still break assistant reply groups (`A1 -> A2 -> ignored_user -> B1 -> B2`)
    ignored_rt_user = {
        "role": "user",
        "content": (
            "Current runtime context. This snapshot supersedes earlier runtime-context snapshots.\n\n"
            "Current VEH file policy: danger-full-access.\n"
            "Approval prompts are disabled in this session."
        ),
    }
    msgs_ignored_user_pre_merge = [
        {"role": "user", "content": "初始问题"},
        {"role": "assistant", "content": "首组A1"},
        {"role": "assistant", "content": "首组A2"},
        ignored_rt_user,
        {"role": "assistant", "content": "次组B1"},
        {"role": "assistant", "content": "次组B2", "tool_calls": tc_sample},
    ]
    msgs_ignored_user_post_merge = [
        {"role": "user", "content": "初始问题"},
        {"role": "assistant", "content": "首组A1"},
        {"role": "assistant", "content": "首组A2"},
        ignored_rt_user,
        {
            "role": "assistant",
            "content": "次组B1次组B2",
            "tool_calls": tc_sample,
        },
    ]
    turns_ig_pre, _ = _dsh_partition_messages(msgs_ignored_user_pre_merge)
    turns_ig_post, _ = _dsh_partition_messages(msgs_ignored_user_post_merge)
    assert turns_ig_pre == turns_ig_post
    assert turns_ig_pre == [
        ("user", "初始问题"),
        ("assistant", "首组A1"),
        ("assistant", "首组A2"),
        ("assistant", "次组B1次组B2"),
    ]
    assert _robin_compute_turns_hash(turns_ig_pre) == _robin_compute_turns_hash(
        turns_ig_post
    )

    # 2c. Tool-call-only 1st assistant group (`assistant("", tool_calls) -> tool -> assistant B1 -> assistant B2`) transitions `seen_first_assistant_turn` so group 2 merges
    msgs_tc_only_g1_pre = [
        {"role": "user", "content": "先读文件再回答"},
        {"role": "assistant", "content": "", "tool_calls": tc_sample},
        {
            "role": "tool",
            "tool_call_id": "call_cont_tc_1",
            "name": "read_file",
            "content": "const a = 1;",
        },
        {"role": "assistant", "content": "读完第一段"},
        {"role": "assistant", "content": "与第二段。"},
    ]
    msgs_tc_only_g1_post = [
        {"role": "user", "content": "先读文件再回答"},
        {"role": "assistant", "content": "", "tool_calls": tc_sample},
        {
            "role": "tool",
            "tool_call_id": "call_cont_tc_1",
            "name": "read_file",
            "content": "const a = 1;",
        },
        {"role": "assistant", "content": "读完第一段与第二段。"},
    ]
    turns_tcg1_pre, _ = _dsh_partition_messages(msgs_tc_only_g1_pre)
    turns_tcg1_post, _ = _dsh_partition_messages(msgs_tc_only_g1_post)
    assert turns_tcg1_pre == turns_tcg1_post
    assert turns_tcg1_pre == [
        ("user", "先读文件再回答"),
        ("assistant", "读完第一段与第二段。"),
    ]

    # 2d. Empty `assistant("")` stub in 1st group (`user -> assistant("") -> user -> assistant B1 -> assistant B2`) also transitions `seen_first_assistant_turn`
    msgs_empty_stub_g1_pre = [
        {"role": "user", "content": "首问"},
        {"role": "assistant", "content": ""},
        {"role": "user", "content": "次问"},
        {"role": "assistant", "content": "次轮分段一"},
        {"role": "assistant", "content": "与分段二。"},
    ]
    msgs_empty_stub_g1_post = [
        {"role": "user", "content": "首问"},
        {"role": "assistant", "content": ""},
        {"role": "user", "content": "次问"},
        {"role": "assistant", "content": "次轮分段一与分段二。"},
    ]
    turns_es_pre, _ = _dsh_partition_messages(msgs_empty_stub_g1_pre)
    turns_es_post, _ = _dsh_partition_messages(msgs_empty_stub_g1_post)
    assert turns_es_pre == turns_es_post
    assert turns_es_pre == [
        ("user", "首问\n\n次问"),
        ("assistant", "次轮分段一与分段二。"),
    ]
    assert _robin_compute_turns_hash(turns_es_pre) == _robin_compute_turns_hash(
        turns_es_post
    )

    # 2e. Non-empty `thinking("思考中")` in 1st group (and interleaved inside 2nd group) + compaction duplicate assistant in 1st group
    msgs_thinking_g1_pre = [
        {"role": "user", "content": "首问"},
        {"role": "thinking", "content": "思考中..."},
        {"role": "user", "content": "次问"},
        {"role": "assistant", "content": "B1"},
        {"role": "thinking", "content": "中间思考..."},
        {"role": "assistant", "content": "B2"},
    ]
    msgs_thinking_g1_post = [
        {"role": "user", "content": "首问"},
        {"role": "thinking", "content": "思考中..."},
        {"role": "user", "content": "次问"},
        {"role": "assistant", "content": "B1B2"},
    ]
    turns_th_pre, _ = _dsh_partition_messages(msgs_thinking_g1_pre)
    turns_th_post, _ = _dsh_partition_messages(msgs_thinking_g1_post)
    assert turns_th_pre == turns_th_post
    assert turns_th_pre == [
        ("user", "首问\n\n次问"),
        ("assistant", "B1B2"),
    ]
    assert _robin_compute_turns_hash(turns_th_pre) == _robin_compute_turns_hash(
        turns_th_post
    )

    comp_dup_user = {
        "role": "user",
        "content": "<compacted-summary>\n已压实摘要正文\n</compacted-summary>",
    }
    msgs_comp_dup_g1_pre = [
        comp_dup_user,
        {"role": "assistant", "content": "已压实摘要正文"},
        {"role": "user", "content": "压实后追问"},
        {"role": "assistant", "content": "C1"},
        {"role": "assistant", "content": "C2"},
    ]
    msgs_comp_dup_g1_post = [
        comp_dup_user,
        {"role": "assistant", "content": "已压实摘要正文"},
        {"role": "user", "content": "压实后追问"},
        {"role": "assistant", "content": "C1C2"},
    ]
    turns_cd_pre, _ = _dsh_partition_messages(msgs_comp_dup_g1_pre)
    turns_cd_post, _ = _dsh_partition_messages(msgs_comp_dup_g1_post)
    assert turns_cd_pre == turns_cd_post
    assert turns_cd_pre[-1] == ("assistant", "C1C2")
    assert _robin_compute_turns_hash(turns_cd_pre) == _robin_compute_turns_hash(
        turns_cd_post
    )

    # 3. Source-neutral Continue tool & path adaptation (`_robin_adapt_caller_tool` + `_robin_prepare_dsh_tool_call`)
    ws_root = "/w/workspace"
    cont_tool_set = {
        t["function"]["name"]
        for t in continue_tools
        if isinstance(t.get("function"), dict)
    }
    assert _robin_adapt_caller_tool(
        "client:view_file",
        {"AbsolutePath": "/w/workspace/src/index.ts"},
        cont_tool_set,
        workspace_root=ws_root,
    ) == ("read_file", {"filepath": "src/index.ts"})
    assert _robin_adapt_caller_tool(
        "client:view_file",
        {"AbsolutePath": "/w/workspace/src/index.ts", "StartLine": 10, "EndLine": 25},
        cont_tool_set,
        workspace_root=ws_root,
    ) == (
        "read_file_range",
        {"filepath": "src/index.ts", "startLine": 10, "endLine": 25},
    )
    assert _robin_adapt_caller_tool(
        "client:list_dir",
        {"DirectoryPath": "/w/workspace/src"},
        {"view_subdirectory"},
        workspace_root=ws_root,
    ) == ("view_subdirectory", {"directory_path": "src"})
    assert _robin_adapt_caller_tool(
        "client:list_dir",
        {"DirectoryPath": "/w/workspace/src"},
        cont_tool_set,
        workspace_root=ws_root,
    ) == ("ls", {"dirPath": "src", "recursive": False})
    assert _robin_adapt_caller_tool(
        "client:find_by_name",
        {"SearchDirectory": "/w/workspace/src", "Pattern": "*.ts"},
        cont_tool_set,
        workspace_root=ws_root,
    ) == ("file_glob_search", {"pattern": "src/**/*.ts"})
    assert _robin_adapt_caller_tool(
        "client:grep_search",
        {"SearchPath": "/w/workspace/src", "Query": " GeminiTurnPlan "},
        cont_tool_set,
        workspace_root=ws_root,
    ) == ("grep_search", {"query": " GeminiTurnPlan "})
    assert _robin_adapt_caller_tool(
        "client:run_command",
        {"CommandLine": "pytest -q", "Cwd": "/w/workspace/sub"},
        cont_tool_set,
        workspace_root=ws_root,
    ) == (
        "run_terminal_command",
        {
            "command": "cd /w/workspace/sub && pytest -q",
            "waitForCompletion": True,
            "timeoutMs": 10000,
        },
    )
    assert _robin_adapt_caller_tool(
        "client:run_command",
        {"CommandLine": "pytest -q", "WaitMsBeforeAsync": 5000},
        cont_tool_set,
        workspace_root=ws_root,
    ) == (
        "run_terminal_command",
        {
            "command": "pytest -q",
            "waitForCompletion": True,
            "timeoutMs": 5000,
        },
    )
    assert _robin_adapt_caller_tool(
        "job_output",
        {"job_id": "job_1", "timeout_ms": 20000},
        cont_tool_set | {"job_output"},
        workspace_root=ws_root,
    ) == (
        "job_output",
        {"jobId": "job_1", "timeoutMs": 10000, "wait": True},
    )
    _cont_promoted = (
        "phase 1\n[still running after 10000ms; moved to background job job_1]\n"
        'Use job_output(jobId="job_1", wait=true) to poll incremental output, '
        'job_list() to check status, or job_kill(jobId="job_1") to terminate.'
    )
    assert _dsh_extract_moved_bg_job_id(_cont_promoted) == "job_1"
    assert _dsh_is_bg_job_still_running_output(_cont_promoted) is True
    assert (
        _dsh_is_bg_job_still_running_output(
            "[jobId: job_1] [status: completed] [elapsedMs: 3200] [exit code: 0]\ndone"
        )
        is False
    )
    assert _robin_adapt_caller_tool(
        "client:multi_replace_file_content",
        {
            "TargetFile": "/w/workspace/src/a.ts",
            "ReplacementChunks": [
                {"TargetContent": "old1", "ReplacementContent": "new1"},
                {
                    "TargetContent": "old2",
                    "ReplacementContent": "new2",
                    "AllowMultiple": True,
                },
            ],
        },
        cont_tool_set,
        workspace_root=ws_root,
    ) == (
        "multi_edit",
        {
            "filepath": "src/a.ts",
            "edits": [
                {"old_string": "old1", "new_string": "new1"},
                {"old_string": "old2", "new_string": "new2", "replace_all": True},
            ],
        },
    )

    # Verify `run_terminal_command` exit code extraction & `create_new_file` / `edit_existing_file` guards
    assert _dsh_extract_exit_code("output\n[Status: Command completed]") == "0"
    assert (
        _dsh_extract_exit_code("err\n[Status: Command failed with exit code 127]")
        == "127"
    )
    assert _dsh_is_tool_error("err\n[Status: Command failed with exit code 2]") is True
    assert _dsh_is_tool_error("The user cancelled this tool call.") is True

    with tempfile.TemporaryDirectory(prefix="ve_cont_guard_") as tmp_ws:
        existing_fp = Path(tmp_ws) / "exists.ts"
        existing_fp.write_text("export const x = 1;\n", encoding="utf-8")
        # Case A: `edit_existing_file` NOT in `local_tool_names` -> `write_to_file` on existing file is intercepted
        ledger_cont = _RobinToolLedger(
            "run_cont_guard",
            continue_tools,
            connected_folders=[tmp_ws],
        )
        inv_ok, local_err = _robin_register_dsh_tool_call(
            ledger_cont,
            source="ert",
            orig_name="client:write_to_file",
            raw_args={"TargetFile": f"{tmp_ws}/exists.ts", "Content": "overwrite"},
            wire_call_id="w_ex_1",
        )
        assert inv_ok is None and local_err is not None
        assert "already exists" in str(local_err.response_dict.get("error") or "")
        assert "single_find_and_replace" in str(
            local_err.response_dict.get("error") or ""
        )

        # Case B: `edit_existing_file` IS in `local_tool_names` ->
        #   - `write_to_file` on existing file adapts to `edit_existing_file(filepath=..., changes=...)`;
        #   - Direct `create_new_file` on existing file is STILL intercepted locally (both when `create_new_file` is in `local_tool_names` AND when only `edit_existing_file` is in `local_tool_names`)!
        continue_tools_with_edit_existing = [
            *continue_tools,
            {
                "type": "function",
                "function": {
                    "name": "edit_existing_file",
                    "parameters": {
                        "type": "object",
                        "properties": {
                            "filepath": {"type": "string"},
                            "changes": {"type": "string"},
                        },
                    },
                },
            },
        ]
        ledger_cont_edit = _RobinToolLedger(
            "run_cont_guard_edit",
            continue_tools_with_edit_existing,
            connected_folders=[tmp_ws],
        )
        inv_edit_ex, err_edit_ex = _robin_register_dsh_tool_call(
            ledger_cont_edit,
            source="ert",
            orig_name="client:write_to_file",
            raw_args={"TargetFile": f"{tmp_ws}/exists.ts", "Content": "updated_body"},
            wire_call_id="w_ex_2",
        )
        assert err_edit_ex is None and inv_edit_ex is not None
        assert inv_edit_ex.dsh_tool_name == "edit_existing_file"
        assert inv_edit_ex.adapted_args == {
            "filepath": "exists.ts",
            "changes": "updated_body",
        }

        inv_direct_cnf, err_direct_cnf = _robin_register_dsh_tool_call(
            ledger_cont_edit,
            source="relay",
            orig_name="execute_mcp",
            raw_args={
                "ServerName": "veh",
                "ToolName": "create_new_file",
                "Arguments": {
                    "filepath": f"{tmp_ws}/exists.ts",
                    "contents": "illegal_overwrite",
                },
            },
            wire_call_id="",
            wire_call_id_present=False,
        )
        assert inv_direct_cnf is None and err_direct_cnf is not None
        assert "already exists" in str(err_direct_cnf.response_dict.get("error") or "")

        # Case C: `edit_existing_file` in `local_tool_names` WITHOUT `create_new_file` -> direct `create_new_file` (both ERT and Relay) MUST NOT rewrite to `edit_existing_file` and MUST be blocked locally
        tools_only_edit_existing = [
            t
            for t in continue_tools_with_edit_existing
            if t["function"]["name"] != "create_new_file"
        ]
        ledger_only_edit = _RobinToolLedger(
            "run_cont_guard_only_edit",
            tools_only_edit_existing,
            connected_folders=[tmp_ws],
        )
        inv_ert_cnf_no_decl, err_ert_cnf_no_decl = _robin_register_dsh_tool_call(
            ledger_only_edit,
            source="ert",
            orig_name="client:create_new_file",
            raw_args={
                "filepath": f"{tmp_ws}/exists.ts",
                "contents": "illegal_overwrite_2",
            },
            wire_call_id="w_ex_cnf_no_decl",
        )
        assert inv_ert_cnf_no_decl is None and err_ert_cnf_no_decl is not None
        assert "already exists" in str(
            err_ert_cnf_no_decl.response_dict.get("error") or ""
        )

        inv_new, local_err_new = _robin_register_dsh_tool_call(
            ledger_cont_edit,
            source="relay",
            orig_name="execute_mcp",
            raw_args={
                "ServerName": "veh",
                "ToolName": "create_new_file",
                "Arguments": {"filepath": f"{tmp_ws}/brand_new.ts", "contents": "ok"},
            },
            wire_call_id="",
            wire_call_id_present=False,
        )
        assert local_err_new is None and inv_new is not None
        assert inv_new.dsh_tool_name == "create_new_file"
        assert inv_new.adapted_args == {"filepath": "brand_new.ts", "contents": "ok"}

    # 3b. Multi-index, multi-chunk interleaved `tool_calls` delta aggregation in `_selftest_consume_sse_chunks`
    async def _interleaved_tc_sse() -> AsyncGenerator[bytes, None]:
        chunks = [
            {
                "id": "chatcmpl-multi-tc",
                "object": "chat.completion.chunk",
                "choices": [
                    {
                        "index": 0,
                        "delta": {
                            "role": "assistant",
                            "content": "并行调用：",
                            "tool_calls": [
                                {
                                    "index": 0,
                                    "id": "call_idx_0",
                                    "type": "function",
                                    "function": {
                                        "name": "read_file",
                                        "arguments": '{"file',
                                    },
                                },
                                {
                                    "index": 1,
                                    "id": "call_idx_1",
                                    "type": "function",
                                    "function": {
                                        "name": "grep_search",
                                        "arguments": '{"qu',
                                    },
                                },
                            ],
                        },
                        "finish_reason": None,
                    }
                ],
            },
            {
                "id": "chatcmpl-multi-tc",
                "object": "chat.completion.chunk",
                "choices": [
                    {
                        "index": 0,
                        "delta": {
                            "tool_calls": [
                                {
                                    "index": 1,
                                    "function": {"arguments": 'ery":"GeminiTurnPlan"}'},
                                },
                                {
                                    "index": 0,
                                    "function": {"arguments": 'path":"src/main.ts"}'},
                                },
                            ],
                        },
                        "finish_reason": "tool_calls",
                    }
                ],
            },
        ]
        for c in chunks:
            yield f"data: {json.dumps(c, ensure_ascii=False)}\n\n".encode("utf-8")
        yield b"data: [DONE]\n\n"

    agg_msg, agg_fin, _, agg_done = asyncio.run(
        _selftest_consume_sse_chunks(_interleaved_tc_sse())
    )
    assert agg_done is True and agg_fin == "tool_calls"
    assert agg_msg["content"] == "并行调用："
    assert len(agg_msg["tool_calls"]) == 2
    assert agg_msg["tool_calls"][0]["id"] == "call_idx_0"
    assert agg_msg["tool_calls"][0]["function"] == {
        "name": "read_file",
        "arguments": '{"filepath":"src/main.ts"}',
    }
    assert agg_msg["tool_calls"][1]["id"] == "call_idx_1"
    assert agg_msg["tool_calls"][1]["function"] == {
        "name": "grep_search",
        "arguments": '{"query":"GeminiTurnPlan"}',
    }

    # 4. Full-stream driver (`_selftest_drive_turn`) across the complete Robin state machine:
    #    - `NEW_CONVERSATION_TURN` -> ERT `client:view_file` -> Continue `read_file` tool_calls -> parked stream
    #    - `IN_FLIGHT_TOOL_CONTINUATION` (with mid-turn compaction + spliced mid-turn user notice + dead actor eviction parity) -> resumes parked stream -> final answer
    #    - `ORPHANED_TOOL_CONTINUATION` -> 409 `continuation_stream_missing`
    #    - `CRASH_RECOVERY_FLUSH_AND_CHAIN` -> flushes cached Turn-1 reply and chains Turn-2 follow-up
    #    - `SHORT_CIRCUIT_POST_NOTICE`, `AUX_TITLE`, `AUX_COMPACTION`, `AUX_UNCOMPACT`, `SHORT_CIRCUIT_FORK_PROMPT`, `SHORT_CIRCUIT_FORK_CANCEL`
    sys_cont = (
        "You are an agent.\n\nCurrent VEH file policy: danger-full-access.\n\n"
        "Your working directory is /w/workspace."
    )

    class _DrvEmptyContent:
        def iter_any(self) -> AsyncGenerator[bytes, None]:
            async def _empty() -> AsyncGenerator[bytes, None]:
                if False:
                    yield b""

            return _empty()

    class _DrvDummyResp:
        def __init__(self) -> None:
            self.status = 200
            self.headers: dict[str, str] = {}
            self.keep_open = False
            self.sent_frames: list[bytes] = []
            self.content = _DrvEmptyContent()

        async def read(self) -> bytes:
            return b""

        async def send_grpc_frames(
            self, frames: list[bytes], end_stream: bool = False
        ) -> None:
            self.sent_frames.extend(frames)

        def release(self) -> None:
            pass

    class _DrvFakeSession:
        closed = False

        async def post(self, url: str, data: bytes = b"", headers: Any = None) -> Any:
            return _DrvDummyResp()

        async def close(self) -> None:
            self.closed = True

    ert_reply_ready = asyncio.Event()
    ert_resp_drv = _DrvDummyResp()

    async def _send_ert_and_signal(
        frames: list[bytes], end_stream: bool = False
    ) -> None:
        ert_resp_drv.sent_frames.extend(frames)
        ert_reply_ready.set()

    ert_resp_drv.send_grpc_frames = _send_ert_and_signal  # type: ignore[method-assign]

    class _DrvPqIter:
        def __init__(self) -> None:
            self.step = 0

        def __aiter__(self) -> "_DrvPqIter":
            return self

        async def __anext__(self) -> bytes:
            self.step += 1
            if self.step == 1:
                inner_1003_init = _pb_bytes_field(
                    2,
                    _pb_bytes_field(1, "c_drv_01") + _pb_bytes_field(2, "r_drv_01"),
                )
                return _robin_pack_grpc_frames(
                    [_pb_bytes_field(1003, _pb_bytes_field(1, inner_1003_init))]
                )
            if self.step == 2:
                await ert_reply_ready.wait()
                inner_cand = (
                    _pb_bytes_field(1, "rc_drv_01")
                    + _pb_bytes_field(
                        2, _pb_bytes_field(1, "读取完毕：a = 1。".encode("utf-8"))
                    )
                    + _pb_varint_field(19, 2)
                )
                inner_1003_done = _pb_bytes_field(
                    2,
                    _pb_bytes_field(1, "c_drv_01") + _pb_bytes_field(2, "r_drv_01"),
                ) + _pb_bytes_field(1, inner_cand)
                return _robin_pack_grpc_frames(
                    [
                        _pb_bytes_field(1003, _pb_bytes_field(1, inner_1003_done)),
                        _pb_bytes_field(1006, _pb_varint_field(1, 1)),
                    ]
                )
            raise StopAsyncIteration

    class _DrvErtIter:
        def __init__(self) -> None:
            self.step = 0

        def __aiter__(self) -> "_DrvErtIter":
            return self

        async def __anext__(self) -> bytes:
            self.step += 1
            if self.step == 1:
                call_pb = (
                    _pb_bytes_field(1, "client:view_file")
                    + _pb_bytes_field(
                        2,
                        _pb_encode_struct({"AbsolutePath": "/w/workspace/src/main.ts"}),
                    )
                    + _pb_bytes_field(3, "ert_drv_call_1")
                )
                ert_frame = _pb_bytes_field(2, _pb_bytes_field(1, call_pb)) + (
                    _pb_bytes_field(5, "c_drv_01")
                )
                return _robin_pack_grpc_frames([ert_frame])
            await ert_reply_ready.wait()
            raise StopAsyncIteration

    async def _run_full_robin_stream_matrix() -> None:
        async def _fake_open_stream_hop1(
            _spec: GeminiModelSpec, _payload: dict[str, Any]
        ) -> tuple[_GeminiOpenedStream | None, Response | None]:
            return (
                _GeminiOpenedStream(
                    session=cast(Any, _DrvFakeSession()),
                    response=_DrvDummyResp(),
                    backend=GEMINI_BACKEND_ROBIN,
                    prefetched_chunks=[],
                    iterator=_DrvPqIter(),
                    ert_response=ert_resp_drv,
                    ert_iterator=_DrvErtIter(),
                    credential_id=fake_cred.credential_id,
                    access_token="ya29.mc_tok",
                    device_id="DEV-MC-1",
                ),
                None,
            )

        client._open_stream = _fake_open_stream_hop1  # type: ignore[method-assign]

        # 4.1 Hop 1 (`NEW_CONVERSATION_TURN`) -> streams `read_file(filepath="src/main.ts")` and parks run
        live_msgs: list[dict[str, Any]] = [
            {"role": "system", "content": sys_cont},
            {"role": "user", "content": u1_with_file_block},
        ]
        res_hop1 = await _selftest_drive_turn(
            client,
            spec,
            {"model": spec.public_id, "tools": continue_tools},
            live_msgs,
            credential_id=fake_cred.credential_id,
            append_assistant=True,
        )
        assert res_hop1["status_code"] == 200
        assert res_hop1["plan"].request_kind == TurnRequestKind.NEW_CONVERSATION_TURN
        assert res_hop1["finish_reason"] == "tool_calls"
        tcs_hop1 = res_hop1["assistant"].get("tool_calls") or []
        assert len(tcs_hop1) == 1
        assert tcs_hop1[0]["function"]["name"] == "read_file"
        assert json.loads(tcs_hop1[0]["function"]["arguments"]) == {
            "filepath": "src/main.ts"
        }

        # Grab reference to the live parked actor from Hop 1 before Hop 2 pops it
        hop1_bk = _dsh_boot_key(fake_cred.credential_id, u1_with_file_block)
        with _m_ve_gemini_robin_state._ROBIN_PARKED_STREAMS_LOCK:
            live_actor_hop1 = _m_ve_gemini_robin_state._ROBIN_PARKED_STREAMS.get(
                hop1_bk
            )
        assert live_actor_hop1 is not None

        # 4.2 Hop 2 (`IN_FLIGHT_TOOL_CONTINUATION`) with mid-turn compaction (`<compacted-summary>`),
        #     spliced mid-turn user notice, AND a stale dead actor under the primary `session_id` key!
        compacted_hop2_msgs: list[dict[str, Any]] = [
            {"role": "system", "content": sys_cont},
            {
                "role": "user",
                "content": "<compacted-summary>\n已读取 src/main.ts。\n</compacted-summary>",
            },
            res_hop1["assistant"],
            {
                "role": "tool",
                "tool_call_id": tcs_hop1[0]["id"],
                "name": "read_file",
                "content": "const a = 1;\n",
            },
            {
                "role": "user",
                "content": "Attached note during tool step: verify const a.",
            },
        ]
        # Park a dead (`TERMINAL`) actor under the compacted `session_id` key to verify `_robin_resolve_parked_actor_for_turn`
        # skips dead actors in BOTH `pop_matched=False` (`_gemini_base_payload`) and `pop_matched=True` (`chat_stream`)
        hop2_sid, hop2_bk, hop2_fk = _dsh_conversation_keys(
            fake_cred.credential_id, compacted_hop2_msgs
        )
        dead_run = _RobinRunState(
            run_id="run_dead_stale",
            session_key=hop2_sid,
            client_session_id=hop2_sid,
            principal_id=fake_cred.credential_id,
            boot_key=hop2_bk,
            full_key=hop2_fk,
            execution_state="TERMINAL",
            attachment_state="CLOSED",
        )
        dead_dec = _RobinStreamDecoder(
            "chatcmpl-dead", int(time.time()), spec.public_id, run=dead_run
        )
        dead_actor = _RobinRunActor(
            session_id=hop2_sid,
            session_key=hop2_sid,
            boot_key=hop2_bk,
            full_key=hop2_fk,
            http_session=cast(Any, _DrvFakeSession()),
            response=_DrvDummyResp(),
            iterator=cast(Any, iter(())),
            decoder=dead_dec,
            run=dead_run,
        )
        with _m_ve_gemini_robin_state._ROBIN_PARKED_STREAMS_LOCK:
            _m_ve_gemini_robin_state._ROBIN_PARKED_STREAMS[hop2_sid] = dead_actor

        # Verify `pop_matched=False` (`_gemini_base_payload`) and `pop_matched=True` (`chat_stream`) produce identical `IN_FLIGHT_TOOL_CONTINUATION` plans
        base_hop2_preview = _gemini_base_payload(
            spec,
            {"model": spec.public_id, "tools": continue_tools},
            compacted_hop2_msgs,
            credential_id=fake_cred.credential_id,
        )
        assert (
            base_hop2_preview["_ve_turn_plan"].request_kind
            == TurnRequestKind.IN_FLIGHT_TOOL_CONTINUATION
        )
        assert base_hop2_preview["_ve_turn_plan"].matched_actor is live_actor_hop1

        res_hop2 = await _selftest_drive_turn(
            client,
            spec,
            {"model": spec.public_id, "tools": continue_tools},
            compacted_hop2_msgs,
            credential_id=fake_cred.credential_id,
            append_assistant=True,
        )
        assert res_hop2["status_code"] == 200
        assert (
            res_hop2["plan"].request_kind == TurnRequestKind.IN_FLIGHT_TOOL_CONTINUATION
        )
        assert res_hop2["finish_reason"] == "stop"
        assert res_hop2["assistant"]["content"] == "读取完毕：a = 1。"
        # Assert mid-turn compaction state and ERT outbound `FunctionResponse` frame payload
        assert live_actor_hop1.run.mid_turn_compacted is True
        sess_hop1 = _robin_find_session_by_boot_key(
            hop1_bk, principal_id=fake_cred.credential_id
        )
        assert sess_hop1 is not None and sess_hop1.compacted is True
        assert len(ert_resp_drv.sent_frames) >= 1
        ert_sent_joined = b"".join(ert_resp_drv.sent_frames)
        assert b"ert_drv_call_1" in ert_sent_joined
        assert b"const a = 1;" in ert_sent_joined
        assert b"Attached note during tool step: verify const a." in ert_sent_joined
        with _m_ve_gemini_robin_state._ROBIN_PARKED_STREAMS_LOCK:
            assert hop2_sid not in _m_ve_gemini_robin_state._ROBIN_PARKED_STREAMS

        # 4.3 `ORPHANED_TOOL_CONTINUATION` -> returns 409 `continuation_stream_missing`
        orphan_msgs: list[dict[str, Any]] = [
            {"role": "system", "content": sys_cont},
            {"role": "user", "content": "另一个问题"},
            {
                "role": "assistant",
                "content": "",
                "tool_calls": [
                    {
                        "id": "call_orphan_999",
                        "type": "function",
                        "function": {
                            "name": "read_file",
                            "arguments": '{"filepath":"src/missing.ts"}',
                        },
                    }
                ],
            },
            {
                "role": "tool",
                "tool_call_id": "call_orphan_999",
                "name": "read_file",
                "content": "not found",
            },
        ]
        res_orphan = await _selftest_drive_turn(
            client,
            spec,
            {"model": spec.public_id, "tools": continue_tools},
            orphan_msgs,
            credential_id=fake_cred.credential_id,
            append_assistant=False,
        )
        assert res_orphan["status_code"] == 409
        assert (
            res_orphan["plan"].request_kind
            == TurnRequestKind.ORPHANED_TOOL_CONTINUATION
        )
        assert res_orphan["error"]["error"]["code"] == "continuation_stream_missing"

        # 4.4 `CRASH_RECOVERY_FLUSH_AND_CHAIN` -> flushes cached Turn-1 reply and chains Turn-2 follow-up
        crash_t1_msgs: list[dict[str, Any]] = [
            {"role": "system", "content": sys_cont},
            {"role": "user", "content": "崩溃恢复第一问"},
        ]
        crash_bk = _dsh_boot_key(fake_cred.credential_id, "崩溃恢复第一问")
        crash_run_drv = _RobinRunState(
            run_id="run_crash_drv_01",
            session_key=crash_bk,
            client_session_id=crash_bk,
            principal_id=fake_cred.credential_id,
            boot_key=crash_bk,
            full_key="",
            conversation_id="c_crash_01",
            request_id="r_crash_01",
            response_id="rc_crash_01",
            query_text="崩溃恢复第一问",
            initial_messages=list(crash_t1_msgs),
            execution_state="WAITING_TOOLS",
            attachment_state="TOOL_HANDOFF",
            ert_transport_state="ENDED",
        )
        crash_run_drv.answer_projector.committed_text = "【崩溃恢复缓存的首轮完整答复】"
        crash_dec_drv = _RobinStreamDecoder(
            "chatcmpl-crashdrv01",
            int(time.time()),
            spec.public_id,
            run=crash_run_drv,
            dsh_tools=[],
        )
        crash_dec_drv.conversation_id = "c_crash_01"
        crash_dec_drv.request_id = "r_crash_01"
        crash_dec_drv.response_id = "rc_crash_01"
        crash_dec_drv.ert_session_complete = True
        crash_dec_drv.is_completed = True
        crash_dec_drv.eod = True
        crash_dec_drv.emitted_answer_text = "【崩溃恢复缓存的首轮完整答复】"
        crash_actor_drv = _RobinRunActor(
            session_id=crash_bk,
            session_key=crash_bk,
            boot_key=crash_bk,
            full_key="",
            http_session=cast(Any, _DrvFakeSession()),
            response=_DrvDummyResp(),
            iterator=cast(Any, iter(())),
            decoder=crash_dec_drv,
            run=crash_run_drv,
            conversation_id="c_crash_01",
            request_id="r_crash_01",
            response_id="rc_crash_01",
            credential_id=fake_cred.credential_id,
            access_token="ya29.mc_tok",
            device_id="DEV-MC-1",
        )
        crash_actor_drv.mux_queue.put_nowait(
            (
                "ert_chunks",
                [
                    {
                        "id": "chatcmpl-crashdrv01",
                        "object": "chat.completion.chunk",
                        "created": int(time.time()),
                        "model": spec.public_id,
                        "choices": [
                            {
                                "index": 0,
                                "delta": {
                                    "role": "assistant",
                                    "reasoning_content": "第一轮中断前缓存的思考，末尾无换行。",
                                },
                                "finish_reason": None,
                            }
                        ],
                    },
                    {
                        "id": "chatcmpl-crashdrv01",
                        "object": "chat.completion.chunk",
                        "created": int(time.time()),
                        "model": spec.public_id,
                        "choices": [
                            {
                                "index": 0,
                                "delta": {
                                    "content": "【崩溃恢复缓存的首轮完整答复】",
                                },
                                "finish_reason": None,
                            }
                        ],
                    },
                ],
            )
        )
        crash_actor_drv.mux_queue.put_nowait(("pq_eof", b""))
        _robin_park_stream(crash_bk, crash_actor_drv, is_auxiliary=False)

        class _CrashFollowupIter:
            def __init__(self) -> None:
                self.step = 0

            def __aiter__(self) -> "_CrashFollowupIter":
                return self

            async def __anext__(self) -> bytes:
                self.step += 1
                if self.step == 1:
                    inner_cand_c = (
                        _pb_bytes_field(1, "rc_crash_02")
                        + _pb_bytes_field(
                            2,
                            _pb_bytes_field(
                                1, "【串联的第二轮新答复】".encode("utf-8")
                            ),
                        )
                        + _pb_varint_field(19, 2)
                    )
                    live_thought_c = _pb_bytes_field(
                        13, _pb_bytes_field(4, "第二轮串联追问的思考。".encode("utf-8"))
                    )
                    inner_1003_c = (
                        _pb_bytes_field(
                            2,
                            _pb_bytes_field(1, "c_crash_01")
                            + _pb_bytes_field(2, "r_crash_02"),
                        )
                        + _pb_bytes_field(1, inner_cand_c)
                        + _pb_bytes_field(6, live_thought_c)
                        + _pb_bytes_field(30, _pb_bytes_field(1, b"Used 4 Neon model"))
                    )
                    return _robin_pack_grpc_frames(
                        [
                            _pb_bytes_field(1003, _pb_bytes_field(1, inner_1003_c)),
                            _pb_bytes_field(1006, _pb_varint_field(1, 1)),
                        ]
                    )
                raise StopAsyncIteration

        async def _fake_open_stream_crash(
            _spec: GeminiModelSpec, _payload: dict[str, Any]
        ) -> tuple[_GeminiOpenedStream | None, Response | None]:
            return (
                _GeminiOpenedStream(
                    session=cast(Any, _DrvFakeSession()),
                    response=_DrvDummyResp(),
                    backend=GEMINI_BACKEND_ROBIN,
                    prefetched_chunks=[],
                    iterator=_CrashFollowupIter(),
                    credential_id=fake_cred.credential_id,
                    access_token="ya29.mc_tok",
                    device_id="DEV-MC-1",
                ),
                None,
            )

        client._open_stream = _fake_open_stream_crash  # type: ignore[method-assign]
        crash_t2_msgs: list[dict[str, Any]] = [
            *crash_t1_msgs,
            {
                "role": "assistant",
                "content": "",
                "tool_calls": [
                    {
                        "id": "call_crash_drv_tc_1",
                        "type": "function",
                        "function": {
                            "name": "read_file",
                            "arguments": '{"filepath":"src/main.ts"}',
                        },
                    }
                ],
            },
            {
                "role": "tool",
                "tool_call_id": "call_crash_drv_tc_1",
                "name": "read_file",
                "content": "Error: tool execution interrupted because the client crashed",
            },
            {"role": "user", "content": "崩溃后紧接着的第二问"},
        ]
        res_crash = await _selftest_drive_turn(
            client,
            spec,
            {"model": spec.public_id, "tools": continue_tools},
            crash_t2_msgs,
            credential_id=fake_cred.credential_id,
            append_assistant=True,
        )
        assert res_crash["status_code"] == 200
        assert (
            res_crash["plan"].request_kind
            == TurnRequestKind.CRASH_RECOVERY_FLUSH_AND_CHAIN
        )
        assert "【崩溃恢复缓存的首轮完整答复】" in res_crash["assistant"]["content"]
        assert "【串联的第二轮新答复】" in res_crash["assistant"]["content"]
        crash_reasoning = str(res_crash["assistant"].get("reasoning_content") or "")
        assert "\n\n---\n\nUsed 4 Neon model\n\n" in crash_reasoning
        assert "末尾无换行。Used 4 Neon model" not in crash_reasoning
        assert _GEMINI_ANY_ATTRIBUTION_BANNER_RE.search(crash_reasoning) is not None
        assert "第二轮串联追问的思考。" in crash_reasoning

        # 4.4b `CRASH_RECOVERY_FLUSH_AND_CHAIN` where Turn 1's cached reasoning+answer
        #      arrive via `ListConversationTurns` reconciliation (`pq_eof` -> `rec_chunks`),
        #      verifying `_record_delivered` updates `stream_emitted_reasoning` so chained
        #      Turn 2 still inserts `\n\n---\n\n` before `Used 4 Neon model`.
        # 4.4c `CRASH_RECOVERY_FLUSH_AND_CHAIN` where chained Turn 2's thoughts+answer
        #      arrive via `ListConversationTurns` reconciliation (`pq_eof` -> `_robin_reconcile_via_list_turns`),
        #      verifying `_robin_reconcile_via_list_turns` uses `_emit_thought_with_attribution`
        #      to separate Turn 2's reconciled reasoning from Turn 1's reasoning.
        def _build_list_turns_resp(
            conv_id: str,
            req_id: str,
            resp_id: str,
            thought_txt: str,
            answer_txt: str,
        ) -> bytes:
            step_pb = _pb_bytes_field(
                13, _pb_bytes_field(4, thought_txt.encode("utf-8"))
            )
            m_resp = (
                _pb_bytes_field(1, resp_id)
                + _pb_bytes_field(2, _pb_bytes_field(1, answer_txt.encode("utf-8")))
                + _pb_varint_field(19, 2)
            )
            m_turn = _pb_bytes_field(1, m_resp) + _pb_bytes_field(5, step_pb)
            t_entry = _pb_bytes_field(
                1, _pb_bytes_field(1, conv_id) + _pb_bytes_field(2, req_id)
            ) + _pb_bytes_field(4, m_turn)
            return _robin_pack_grpc_frames([_pb_bytes_field(1, t_entry)])

        class _ListTurnsFakeResp:
            def __init__(self, body: bytes, *, status: int = 200) -> None:
                self.status = status
                self._body = body

                async def _empty_iter() -> AsyncGenerator[bytes, None]:
                    if False:
                        yield b""

                self.content = type(
                    "_FakeContent", (), {"iter_any": staticmethod(_empty_iter)}
                )()

            async def __aenter__(self) -> "_ListTurnsFakeResp":
                return self

            async def __aexit__(self, *_a: Any) -> None:
                return None

            async def read(self) -> bytes:
                return self._body

            def release(self) -> None:
                return None

        class _ListTurnsFakeSession(_DrvFakeSession):
            def __init__(self, body: bytes) -> None:
                super().__init__()
                self._body = body
                self.list_turns_calls = 0

            async def post(
                self, url: str, data: Any = None, headers: Any = None, **kw: Any
            ) -> _ListTurnsFakeResp:
                if url == GEMINI_ROBIN_LIST_TURNS_URL:
                    self.list_turns_calls += 1
                    return _ListTurnsFakeResp(self._body, status=200)
                return _ListTurnsFakeResp(b"", status=500)

        # --- 4.4b: Turn 1 recovered via ListConversationTurns -> chains Turn 2 ---
        rec_t1_msgs: list[dict[str, Any]] = [
            {"role": "system", "content": sys_cont},
            {"role": "user", "content": "补偿恢复第一问"},
        ]
        rec_bk_1 = _dsh_boot_key(fake_cred.credential_id, "补偿恢复第一问")
        rec_t1_sess = _ListTurnsFakeSession(
            _build_list_turns_resp(
                "c_rec_t1",
                "r_rec_t1",
                "rc_rec_t1",
                "第一轮通过ListTurns补偿的思考，末尾无换行。",
                "【第一轮ListTurns补偿答复】",
            )
        )
        rec_t1_run = _RobinRunState(
            run_id="run_rec_t1_01",
            session_key=rec_bk_1,
            client_session_id=rec_bk_1,
            principal_id=fake_cred.credential_id,
            boot_key=rec_bk_1,
            full_key="",
            conversation_id="c_rec_t1",
            request_id="r_rec_t1",
            response_id="rc_rec_t1",
            query_text="补偿恢复第一问",
            initial_messages=list(rec_t1_msgs),
            execution_state="WAITING_TOOLS",
            attachment_state="TOOL_HANDOFF",
            ert_transport_state="ENDED",
        )
        rec_t1_dec = _RobinStreamDecoder(
            "chatcmpl-rect1", 0, spec.public_id, run=rec_t1_run, dsh_tools=[]
        )
        rec_t1_dec.conversation_id = "c_rec_t1"
        rec_t1_dec.request_id = "r_rec_t1"
        rec_t1_dec.response_id = "rc_rec_t1"
        rec_t1_dec.ert_session_complete = True
        rec_t1_dec.is_completed = False
        rec_t1_actor = _RobinRunActor(
            session_id=rec_bk_1,
            session_key=rec_bk_1,
            boot_key=rec_bk_1,
            full_key="",
            http_session=cast(Any, rec_t1_sess),
            response=_DrvDummyResp(),
            iterator=cast(Any, iter(())),
            decoder=rec_t1_dec,
            run=rec_t1_run,
            conversation_id="c_rec_t1",
            request_id="r_rec_t1",
            response_id="rc_rec_t1",
            credential_id=fake_cred.credential_id,
            access_token="ya29.mc_tok",
            device_id="DEV-MC-1",
        )
        rec_t1_actor.mux_queue.put_nowait(("pq_eof", b""))
        _robin_park_stream(rec_bk_1, rec_t1_actor, is_auxiliary=False)

        rec_t1_chain_msgs: list[dict[str, Any]] = [
            *rec_t1_msgs,
            {
                "role": "assistant",
                "content": "",
                "tool_calls": [
                    {
                        "id": "call_rec_t1_tc_1",
                        "type": "function",
                        "function": {
                            "name": "read_file",
                            "arguments": '{"filepath":"src/a.ts"}',
                        },
                    }
                ],
            },
            {
                "role": "tool",
                "tool_call_id": "call_rec_t1_tc_1",
                "name": "read_file",
                "content": "Error: tool execution interrupted because the client crashed",
            },
            {"role": "user", "content": "第一轮补偿后串联第二问"},
        ]
        res_rec_t1 = await _selftest_drive_turn(
            client,
            spec,
            {"model": spec.public_id, "tools": continue_tools},
            rec_t1_chain_msgs,
            credential_id=fake_cred.credential_id,
            append_assistant=True,
        )
        assert rec_t1_sess.list_turns_calls >= 1
        assert res_rec_t1["status_code"] == 200
        assert "【第一轮ListTurns补偿答复】" in res_rec_t1["assistant"]["content"]
        assert "【串联的第二轮新答复】" in res_rec_t1["assistant"]["content"]
        rec_t1_reasoning = str(res_rec_t1["assistant"].get("reasoning_content") or "")
        assert "第一轮通过ListTurns补偿的思考，末尾无换行。" in rec_t1_reasoning
        assert "\n\n---\n\nUsed 4 Neon model\n\n" in rec_t1_reasoning
        assert "末尾无换行。Used 4 Neon model" not in rec_t1_reasoning

        # --- 4.4c: Chained Turn 2 recovered via ListConversationTurns ---
        rec_t2_msgs: list[dict[str, Any]] = [
            {"role": "system", "content": sys_cont},
            {"role": "user", "content": "次轮补偿第一问"},
        ]
        rec_bk_2 = _dsh_boot_key(fake_cred.credential_id, "次轮补偿第一问")
        rec_t2_run = _RobinRunState(
            run_id="run_rec_t2_01",
            session_key=rec_bk_2,
            client_session_id=rec_bk_2,
            principal_id=fake_cred.credential_id,
            boot_key=rec_bk_2,
            full_key="",
            conversation_id="c_rec_t2",
            request_id="r_rec_t2_1",
            response_id="rc_rec_t2_1",
            query_text="次轮补偿第一问",
            initial_messages=list(rec_t2_msgs),
            execution_state="WAITING_TOOLS",
            attachment_state="TOOL_HANDOFF",
            ert_transport_state="ENDED",
        )
        rec_t2_run.answer_projector.committed_text = "【首轮缓存答复_44c】"
        rec_t2_dec = _RobinStreamDecoder(
            "chatcmpl-rect2", 0, spec.public_id, run=rec_t2_run, dsh_tools=[]
        )
        rec_t2_dec.conversation_id = "c_rec_t2"
        rec_t2_dec.request_id = "r_rec_t2_1"
        rec_t2_dec.response_id = "rc_rec_t2_1"
        rec_t2_dec.ert_session_complete = True
        rec_t2_dec.is_completed = True
        rec_t2_dec.eod = True
        rec_t2_dec.emitted_answer_text = "【首轮缓存答复_44c】"
        rec_t2_actor = _RobinRunActor(
            session_id=rec_bk_2,
            session_key=rec_bk_2,
            boot_key=rec_bk_2,
            full_key="",
            http_session=cast(Any, _DrvFakeSession()),
            response=_DrvDummyResp(),
            iterator=cast(Any, iter(())),
            decoder=rec_t2_dec,
            run=rec_t2_run,
            conversation_id="c_rec_t2",
            request_id="r_rec_t2_1",
            response_id="rc_rec_t2_1",
            credential_id=fake_cred.credential_id,
            access_token="ya29.mc_tok",
            device_id="DEV-MC-1",
        )
        rec_t2_actor.mux_queue.put_nowait(
            (
                "ert_chunks",
                [
                    {
                        "id": "chatcmpl-rect2",
                        "object": "chat.completion.chunk",
                        "created": int(time.time()),
                        "model": spec.public_id,
                        "choices": [
                            {
                                "index": 0,
                                "delta": {
                                    "role": "assistant",
                                    "reasoning_content": "首轮缓存思考_44c，无换行。",
                                },
                                "finish_reason": None,
                            }
                        ],
                    },
                    {
                        "id": "chatcmpl-rect2",
                        "object": "chat.completion.chunk",
                        "created": int(time.time()),
                        "model": spec.public_id,
                        "choices": [
                            {
                                "index": 0,
                                "delta": {"content": "【首轮缓存答复_44c】"},
                                "finish_reason": None,
                            }
                        ],
                    },
                ],
            )
        )
        rec_t2_actor.mux_queue.put_nowait(("pq_eof", b""))
        _robin_park_stream(rec_bk_2, rec_t2_actor, is_auxiliary=False)

        rec_t2_followup_sess = _ListTurnsFakeSession(
            _build_list_turns_resp(
                "c_rec_t2",
                "r_rec_t2_2",
                "rc_rec_t2_2",
                "第二轮通过ListTurns补偿的思考。",
                "【第二轮ListTurns补偿答复】",
            )
        )

        class _RecT2EofIter:
            def __init__(self) -> None:
                self.step = 0

            def __aiter__(self) -> "_RecT2EofIter":
                return self

            async def __anext__(self) -> bytes:
                self.step += 1
                if self.step == 1:
                    # Emit identity + f30 attribution only, then EOF before thoughts/answer
                    inner_id_only = _pb_bytes_field(
                        2,
                        _pb_bytes_field(1, "c_rec_t2")
                        + _pb_bytes_field(2, "r_rec_t2_2"),
                    )
                    return _robin_pack_grpc_frames(
                        [_pb_bytes_field(1003, _pb_bytes_field(1, inner_id_only))]
                    )
                raise StopAsyncIteration

        async def _fake_open_stream_rec_t2(
            _spec: GeminiModelSpec, _payload: dict[str, Any]
        ) -> tuple[_GeminiOpenedStream | None, Response | None]:
            return (
                _GeminiOpenedStream(
                    session=cast(Any, rec_t2_followup_sess),
                    response=_DrvDummyResp(),
                    backend=GEMINI_BACKEND_ROBIN,
                    prefetched_chunks=[],
                    iterator=_RecT2EofIter(),
                    credential_id=fake_cred.credential_id,
                    access_token="ya29.mc_tok",
                    device_id="DEV-MC-1",
                ),
                None,
            )

        client._open_stream = _fake_open_stream_rec_t2  # type: ignore[method-assign]
        rec_t2_chain_msgs: list[dict[str, Any]] = [
            *rec_t2_msgs,
            {
                "role": "assistant",
                "content": "",
                "tool_calls": [
                    {
                        "id": "call_rec_t2_tc_1",
                        "type": "function",
                        "function": {
                            "name": "read_file",
                            "arguments": '{"filepath":"src/b.ts"}',
                        },
                    }
                ],
            },
            {
                "role": "tool",
                "tool_call_id": "call_rec_t2_tc_1",
                "name": "read_file",
                "content": "Error: tool execution interrupted because the client crashed",
            },
            {"role": "user", "content": "次轮走ListTurns补偿的追问"},
        ]
        res_rec_t2 = await _selftest_drive_turn(
            client,
            spec,
            {"model": spec.public_id, "tools": continue_tools},
            rec_t2_chain_msgs,
            credential_id=fake_cred.credential_id,
            append_assistant=True,
        )
        assert rec_t2_followup_sess.list_turns_calls >= 1
        assert res_rec_t2["status_code"] == 200
        assert "【首轮缓存答复_44c】" in res_rec_t2["assistant"]["content"]
        assert "【第二轮ListTurns补偿答复】" in res_rec_t2["assistant"]["content"]
        rec_t2_reasoning = str(res_rec_t2["assistant"].get("reasoning_content") or "")
        assert (
            "首轮缓存思考_44c，无换行。\n\n---\n\n第二轮通过ListTurns补偿的思考。"
            in rec_t2_reasoning
        )
        assert "无换行。第二轮通过ListTurns补偿的思考。" not in rec_t2_reasoning
        client._open_stream = _fake_open_stream_crash  # type: ignore[method-assign]

        # 4.5 `SHORT_CIRCUIT_POST_NOTICE` (including when a `CRASH_RECOVERY_FLUSH_AND_CHAIN` actor is simultaneously parked!):
        #     Both `_gemini_base_payload` (`pop_matched=False`) and `chat_stream` (`pop_matched=True`) MUST classify as `SHORT_CIRCUIT_POST_NOTICE`
        #     and MUST NOT pop or consume the parked crash actor!
        notice_msgs: list[dict[str, Any]] = [
            *crash_t2_msgs,
            {
                "role": "user",
                "content": "background job bash-901 (bash: sleep 5) finished [status: completed, exit code: 0]. Read its output with job_output.",
            },
        ]
        # Park a finished-remotely (`CRASH_RECOVERY_FLUSH_AND_CHAIN` candidate) actor under `crash_bk`
        unflushed_parked_run = _RobinRunState(
            run_id="run_unflushed_during_notice",
            session_key=crash_bk,
            client_session_id=crash_bk,
            principal_id=fake_cred.credential_id,
            boot_key=crash_bk,
            full_key="",
            conversation_id="c_crash_01",
            request_id="r_crash_03",
            response_id="rc_crash_03",
            query_text="崩溃恢复第一问",
            execution_state="WAITING_TOOLS",
            attachment_state="TOOL_HANDOFF",
            ert_transport_state="ENDED",
        )
        unflushed_parked_run.answer_projector.committed_text = "未冲刷的缓存正文"
        unflushed_parked_dec = _RobinStreamDecoder(
            "chatcmpl-unflushed-notice",
            int(time.time()),
            spec.public_id,
            run=unflushed_parked_run,
            dsh_tools=[],
        )
        unflushed_parked_dec.ert_session_complete = True
        unflushed_parked_dec.is_completed = True
        unflushed_parked_dec.eod = True
        unflushed_parked_actor = _RobinRunActor(
            session_id=crash_bk,
            session_key=crash_bk,
            boot_key=crash_bk,
            full_key="",
            http_session=cast(Any, _DrvFakeSession()),
            response=_DrvDummyResp(),
            iterator=cast(Any, iter(())),
            decoder=unflushed_parked_dec,
            run=unflushed_parked_run,
        )
        _robin_park_stream(crash_bk, unflushed_parked_actor, is_auxiliary=False)
        base_notice_preview = _gemini_base_payload(
            spec,
            {"model": spec.public_id, "tools": continue_tools},
            notice_msgs,
            credential_id=fake_cred.credential_id,
        )
        assert (
            base_notice_preview["_ve_turn_plan"].request_kind
            == TurnRequestKind.SHORT_CIRCUIT_POST_NOTICE
        )
        res_notice = await _selftest_drive_turn(
            client,
            spec,
            {"model": spec.public_id, "tools": continue_tools},
            notice_msgs,
            credential_id=fake_cred.credential_id,
            append_assistant=False,
        )
        assert res_notice["status_code"] == 200
        assert (
            res_notice["plan"].request_kind == TurnRequestKind.SHORT_CIRCUIT_POST_NOTICE
        )
        assert res_notice["assistant"]["content"] == ""
        assert _robin_peek_parked_stream(crash_bk) is unflushed_parked_actor
        _robin_release_parked_stream_sync(_robin_pop_parked_stream(crash_bk))

    asyncio.run(_run_full_robin_stream_matrix())

    # 4.6 Title, Compaction, Uncompaction, Fork Prompt & Fork Cancel via `_selftest_drive_turn`
    t1_msgs: list[dict[str, Any]] = [
        {"role": "system", "content": sys_cont},
        {"role": "user", "content": u1_with_file_block},
    ]
    t1_bk = _dsh_boot_key(fake_cred.credential_id, u1_with_file_block)
    _robin_store_continuation(
        t1_bk,
        [*t1_msgs, {"role": "assistant", "content": "初版分析结果。"}],
        "c_cont_01",
        "r_cont_01",
        "rc_cont_01",
        credential_id=fake_cred.credential_id,
        title="TypeScript 入口分析",
        binding_state="committed",
        committed_answer="初版分析结果。",
    )

    cd_prompt = (
        "Given the following... please reply with a title for the chat that is 3-4 words in length, "
        "all words used should be directly related to the content of the chat, avoid using verbs unless "
        "they are directly related to the content of the chat, no additional text or explanation, "
        "you don't need ending punctuation.\n\n"
    )
    title_msgs: list[dict[str, Any]] = [
        {"role": "system", "content": sys_cont},
        {"role": "user", "content": u1_stripped_history},
        {"role": "assistant", "content": "step 1"},
        {"role": "user", "content": "step 2"},
        {"role": "assistant", "content": "step 3"},
        {"role": "user", "content": "step 4"},
        {"role": "assistant", "content": "step 5"},
        {
            "role": "user",
            "content": f"{cd_prompt}{u1_stripped_history}\n\n初版分析结果。",
        },
    ]
    res_title = asyncio.run(
        _selftest_drive_turn(
            client,
            spec,
            {"model": spec.public_id, "tools": continue_tools},
            title_msgs,
            credential_id=fake_cred.credential_id,
            append_assistant=False,
        )
    )
    assert res_title["status_code"] == 200
    assert res_title["plan"].request_kind == TurnRequestKind.AUX_TITLE
    assert res_title["plan"].transcript.client_kind == "continue"
    assert res_title["assistant"]["content"] == "TypeScript 入口分析"

    comp_prompt_cont = (
        "Create a comprehensive summary of this conversation that captures all essential information "
        "needed to continue the work seamlessly. Structure your response to preserve technical accuracy "
        "and context continuity.\n\nYour summary should include:\n\n1. **Conversation Overview**:"
    )
    comp_msgs: list[dict[str, Any]] = [
        *t1_msgs,
        {"role": "assistant", "content": "初版分析结果。"},
        {"role": "user", "content": comp_prompt_cont},
    ]
    base_comp = _gemini_base_payload(
        spec,
        {"model": spec.public_id, "tools": continue_tools},
        comp_msgs,
        credential_id=fake_cred.credential_id,
    )
    assert base_comp["_ve_turn_plan"].request_kind == TurnRequestKind.AUX_COMPACTION
    sess_after_comp = _robin_find_session_by_boot_key(
        t1_bk, principal_id=fake_cred.credential_id
    )
    assert sess_after_comp is not None and sess_after_comp.compacted is True

    # Verify chronological `_dsh_latest_compaction_signature` (mixed Robin `<compacted-summary>` and Continue `Previous conversation summary:`)
    mixed_robin_then_cont = [
        {
            "role": "user",
            "content": "<compacted-summary>\n旧Robin摘要\n</compacted-summary>",
        },
        {
            "role": "system",
            "content": f"{sys_cont}\n\nPrevious conversation summary:\n\n 新Continue系统摘要",
        },
    ]
    assert (
        _dsh_latest_compaction_signature(mixed_robin_then_cont) == "新Continue系统摘要"
    )
    mixed_cont_then_robin = [
        {
            "role": "system",
            "content": f"{sys_cont}\n\nPrevious conversation summary:\n\n 旧Continue系统摘要",
        },
        {
            "role": "user",
            "content": "<compacted-summary>\n新Robin摘要\n</compacted-summary>",
        },
    ]
    assert _dsh_latest_compaction_signature(mixed_cont_then_robin) == "新Robin摘要"

    # Verify Continue post-compaction turn with `Previous conversation summary:` in `system` marks session `compacted=True` and shares `GeminiTranscriptView`
    sess_after_comp.compacted = False
    cont_sys_comp_followup_msgs: list[dict[str, Any]] = [
        {
            "role": "system",
            "content": f"{sys_cont}\n\nPrevious conversation summary:\n\n 已完成 src/main.ts 初版分析。",
        },
        {"role": "user", "content": u1_stripped_history},
        {"role": "assistant", "content": "初版分析结果。"},
        {"role": "user", "content": "基于系统摘要继续下一步"},
    ]
    base_cont_sys_comp = _gemini_base_payload(
        spec,
        {"model": spec.public_id},
        cont_sys_comp_followup_msgs,
        credential_id=fake_cred.credential_id,
    )
    tv_cont_sys = base_cont_sys_comp["_ve_transcript_view"]
    assert isinstance(tv_cont_sys, GeminiTranscriptView)
    assert tv_cont_sys.compaction_signature == "已完成 src/main.ts 初版分析。"
    assert sess_after_comp.compacted is True
    assert base_cont_sys_comp.get("_ve_robin_conv_id") == "c_cont_01"
    assert _robin_extract_turn_anchors([], transcript=tv_cont_sys) == (
        tv_cont_sys.clean_turns,
        tv_cont_sys.prior_turns,
        tv_cont_sys.turns_through_user,
    )

    uncompact_msgs: list[dict[str, Any]] = [
        {"role": "user", "content": u1_stripped_history},
        {"role": "user", "content": _VE_UNCOMPACT_MARKER},
    ]
    res_uncomp = asyncio.run(
        _selftest_drive_turn(
            client,
            spec,
            {"model": spec.public_id},
            uncompact_msgs,
            credential_id=fake_cred.credential_id,
            append_assistant=False,
        )
    )
    assert res_uncomp["status_code"] == 200
    assert res_uncomp["plan"].request_kind == TurnRequestKind.AUX_UNCOMPACT
    assert res_uncomp["assistant"]["content"] == ""
    assert sess_after_comp.compacted is False

    sess_after_comp.compacted = True
    fork_msgs: list[dict[str, Any]] = [
        {"role": "system", "content": sys_cont},
        {"role": "user", "content": u1_stripped_history},
        {"role": "assistant", "content": "初版分析结果。"},
        {"role": "user", "content": "从压缩前节点分叉的新问题"},
    ]
    res_fork_prompt = asyncio.run(
        _selftest_drive_turn(
            client,
            spec,
            {"model": spec.public_id, "tools": continue_tools},
            fork_msgs,
            credential_id=fake_cred.credential_id,
            append_assistant=True,
        )
    )
    assert (
        res_fork_prompt["plan"].request_kind
        == TurnRequestKind.SHORT_CIRCUIT_FORK_PROMPT
    )
    assert res_fork_prompt["finish_reason"] == "tool_calls"
    fork_tc = res_fork_prompt["assistant"]["tool_calls"][0]
    assert fork_tc["id"].startswith(_VE_FORK_CALL_ID_PREFIX)

    fork_msgs.append(
        {
            "role": "tool",
            "tool_call_id": fork_tc["id"],
            "name": "ask_user_question",
            "content": json.dumps({"cancelled": True, "answers": []}),
        }
    )
    res_fork_cancel = asyncio.run(
        _selftest_drive_turn(
            client,
            spec,
            {"model": spec.public_id, "tools": continue_tools},
            fork_msgs,
            credential_id=fake_cred.credential_id,
            append_assistant=True,
        )
    )
    assert (
        res_fork_cancel["plan"].request_kind
        == TurnRequestKind.SHORT_CIRCUIT_FORK_CANCEL
    )
    assert res_fork_cancel["assistant"]["content"] == _VE_FORK_CANCELLED_REPLY

    # 5. Full AI Studio stream driver (`_selftest_drive_aistudio_turn`) for Playground & Build (`SHORT_CIRCUIT_STALE_EDIT`, `AUX_UNCOMPACT`, `SHORT_CIRCUIT_POST_NOTICE`, and live streaming `NEW_CONVERSATION_TURN` -> `IN_FLIGHT_TOOL_CONTINUATION`)
    ais_spec = GeminiModelSpec.from_public_id("gemini:aistudio/gemini-4-argon")
    ais_build_spec = GeminiModelSpec.from_public_id(
        "gemini:aistudio/gemini-4-argon-build"
    )
    ais_stale_msgs: list[dict[str, Any]] = [
        {"role": "system", "content": sys_cont},
        {"role": "user", "content": u1_with_file_block},
        {
            "role": "assistant",
            "content": "",
            "tool_calls": [
                {
                    "id": "call_ais_edit_1",
                    "type": "function",
                    "function": {
                        "name": "edit",
                        "arguments": json.dumps(
                            {
                                "file_path": "/w/workspace/src/main.ts",
                                "old_string": "const a = 1;",
                                "new_string": "const a = 2;",
                            }
                        ),
                    },
                }
            ],
        },
        {
            "role": "tool",
            "tool_call_id": "call_ais_edit_1",
            "name": "edit",
            "content": 'Error: cannot edit "/w/workspace/src/main.ts": file changed since it was read — re-read the file, then retry',
        },
    ]
    res_ais_stale = asyncio.run(
        _selftest_drive_aistudio_turn(
            ais_spec,
            {"model": ais_spec.public_id, "tools": continue_tools},
            ais_stale_msgs,
            stream_mode=True,
            append_assistant=False,
        )
    )
    assert res_ais_stale["status_code"] == 200
    assert (
        res_ais_stale["plan"].request_kind == TurnRequestKind.SHORT_CIRCUIT_STALE_EDIT
    )
    assert res_ais_stale["finish_reason"] == "tool_calls"
    stale_tcs = res_ais_stale["assistant"].get("tool_calls") or []
    assert [tc["function"]["name"] for tc in stale_tcs] == ["read", "edit"]

    ais_notice_msgs: list[dict[str, Any]] = [
        {"role": "system", "content": sys_cont},
        {"role": "user", "content": u1_stripped_history},
        {"role": "assistant", "content": "已完成。"},
        {
            "role": "user",
            "content": "background job bash-902 (bash: sleep 5) finished [status: completed, exit code: 0]. Read its output with job_output.",
        },
    ]
    res_ais_build_notice = asyncio.run(
        _selftest_drive_aistudio_turn(
            ais_build_spec,
            {"model": ais_build_spec.public_id, "tools": continue_tools},
            ais_notice_msgs,
            stream_mode=True,
            append_assistant=False,
        )
    )
    assert res_ais_build_notice["status_code"] == 200
    assert (
        res_ais_build_notice["plan"].request_kind
        == TurnRequestKind.SHORT_CIRCUIT_POST_NOTICE
    )
    assert res_ais_build_notice["assistant"]["content"] == ""

    ais_uncompact_msgs: list[dict[str, Any]] = [
        {"role": "user", "content": u1_stripped_history},
        {"role": "user", "content": _VE_UNCOMPACT_MARKER},
    ]
    res_ais_uncomp = asyncio.run(
        _selftest_drive_aistudio_turn(
            ais_build_spec,
            {"model": ais_build_spec.public_id},
            ais_uncompact_msgs,
            stream_mode=True,
            append_assistant=False,
        )
    )
    assert res_ais_uncomp["status_code"] == 200
    assert res_ais_uncomp["plan"].request_kind == TurnRequestKind.AUX_UNCOMPACT
    assert res_ais_uncomp["assistant"]["content"] == ""

    # 5b. Live streaming AI Studio `GenerateContent` Turn 1 (`NEW_CONVERSATION_TURN` -> tool_calls) + Turn 2 (`IN_FLIGHT_TOOL_CONTINUATION` -> final stop)
    ais_stream_step = [0]
    prev_ais_rpc_handler = AIS_BROWSER_RUNTIME._custom_rpc_handler

    def _mock_ais_live_stream_rpc(kind: str, **kwargs: Any) -> Any:
        url = str(kwargs.get("url") or "")
        rpc_name = url.rsplit("/", 1)[-1]
        if kind == "AIS_STREAM" and rpc_name == "GenerateContent":
            ais_stream_step[0] += 1
            if ais_stream_step[0] == 1:
                stream_t1 = (
                    '[[[[[[[[null,"Thinking turn 1...",null,null,null,null,null,null,null,null,null,null,1]],"model"]]]]'
                    ',[[[[[[null,null,null,null,null,null,null,null,null,null,["read_file",[[["filepath",[null,null,"src/main.ts"]]]],"call_ais_live_1"]]'
                    ',[null,"",null,null,null,null,null,null,null,null,null,null,null,null,"SIG_AIS_LIVE_1"]],"model"],1]]'
                    ',null,[12,8,40,null,[[1,12]],null,[[1,8]],null,null,20],null,null,null,null,"v1_ais_live_1"]]]'
                )
                return [
                    {"type": "AIS_HEAD", "status": 200, "headers": {}},
                    {"type": "AIS_CHUNK", "seq": 0, "data": stream_t1},
                    {"type": "AIS_END", "seq": 1, "status": 200},
                ]
            stream_t2 = (
                '[[[[[[[[null,"Thinking turn 2...",null,null,null,null,null,null,null,null,null,null,1]],"model"]]]]'
                ',[[[[[[null,"AI Studio 流式工具续接完成：a = 1。"],[null,"",null,null,null,null,null,null,null,null,null,null,null,null,"SIG_AIS_LIVE_2"]],"model"],1]'
                '],null,[18,12,50,null,[[1,18]],null,[[1,12]],null,null,20],null,null,null,null,"v1_ais_live_2"]]]'
            )
            return [
                {"type": "AIS_HEAD", "status": 200, "headers": {}},
                {"type": "AIS_CHUNK", "seq": 0, "data": stream_t2},
                {"type": "AIS_END", "seq": 1, "status": 200},
            ]
        if kind == "AIS_CALL" and rpc_name == "GenerateTitle":
            return ["AI Studio 实时流自测"]
        if kind == "AIS_CALL" and rpc_name in ("CreatePrompt", "UpdatePrompt"):
            b_wire = kwargs.get("body_wire") or [[]]
            p_obj = b_wire[0] if b_wire else [None, None, None, None, ["Title"]]
            return [
                p_obj[0] or "prompts/ais_live_01",
                None,
                None,
                p_obj[3] if len(p_obj) > 3 else None,
                [
                    p_obj[4][0]
                    if len(p_obj) > 4 and p_obj[4]
                    else "AI Studio 实时流自测"
                ],
            ]
        if kind == "AIS_CALL" and rpc_name == "ListPrompts":
            return [[]]
        raise AssertionError(f"Unexpected AIS RPC: {kind} {rpc_name}")

    AIS_BROWSER_RUNTIME._custom_rpc_handler = _mock_ais_live_stream_rpc
    try:
        ais_live_msgs: list[dict[str, Any]] = [
            {"role": "system", "content": sys_cont},
            {"role": "user", "content": u1_with_file_block},
        ]
        res_ais_t1 = asyncio.run(
            _selftest_drive_aistudio_turn(
                ais_spec,
                {"model": ais_spec.public_id, "tools": continue_tools},
                ais_live_msgs,
                stream_mode=True,
                append_assistant=True,
            )
        )
        assert res_ais_t1["status_code"] == 200
        assert res_ais_t1["plan"].request_kind == TurnRequestKind.NEW_CONVERSATION_TURN
        assert res_ais_t1["finish_reason"] == "tool_calls"
        ais_tcs_1 = res_ais_t1["assistant"].get("tool_calls") or []
        assert len(ais_tcs_1) == 1
        assert ais_tcs_1[0]["function"]["name"] == "read_file"
        assert json.loads(ais_tcs_1[0]["function"]["arguments"]) == {
            "filepath": "src/main.ts"
        }

        ais_live_msgs.append(
            {
                "role": "tool",
                "tool_call_id": ais_tcs_1[0]["id"],
                "name": "read_file",
                "content": "const a = 1;\n",
            }
        )
        res_ais_t2 = asyncio.run(
            _selftest_drive_aistudio_turn(
                ais_spec,
                {"model": ais_spec.public_id, "tools": continue_tools},
                ais_live_msgs,
                stream_mode=True,
                append_assistant=True,
            )
        )
        assert res_ais_t2["status_code"] == 200
        assert (
            res_ais_t2["plan"].request_kind
            == TurnRequestKind.IN_FLIGHT_TOOL_CONTINUATION
        )
        assert res_ais_t2["finish_reason"] == "stop"
        assert (
            res_ais_t2["assistant"]["content"] == "AI Studio 流式工具续接完成：a = 1。"
        )
    finally:
        AIS_BROWSER_RUNTIME._custom_rpc_handler = prev_ais_rpc_handler

    # 6. Verify flight recorder gating, side-effect-free `/v1/internal/debug/recent`, loopback check, CORS rejection, redaction, and `latest_sessions.json`
    pass
    prev_dbg_env = os.environ.get("VE_GEMINI_LOG_DEBUG")
    prev_dbg_dir = _m_ve_gemini_common_flight_recorder._GEMINI_DEBUG_DIR_PATH
    selftest_dbg_dir = Path(tempfile.mkdtemp(prefix="ve_selftest_dbg_"))
    try:
        # 6a. When `VE_GEMINI_LOG_DEBUG=0`, logging is a no-op and `gemini_internal_debug_recent_api` never creates a directory
        os.environ["VE_GEMINI_LOG_DEBUG"] = "0"
        _m_ve_gemini_common_flight_recorder._GEMINI_DEBUG_DIR_PATH = None
        with _GEMINI_RECENT_DEBUG_LOCK:
            _GEMINI_RECENT_DEBUG_EVENTS.clear()
            _GEMINI_RECENT_AIS_FRAMES.clear()
        _gemini_debug_log_event(
            "sid_disabled", "should_not_record", {"query_text": "secret"}
        )
        with _GEMINI_RECENT_DEBUG_LOCK:
            assert len(_GEMINI_RECENT_DEBUG_EVENTS) == 0

        class _ClientAddr:
            def __init__(self, host: str) -> None:
                self.host = host

        class _DummyReq:
            def __init__(
                self,
                qp: dict[str, str] | None = None,
                host: str = "127.0.0.1",
                headers: dict[str, str] | None = None,
            ) -> None:
                self.query_params = qp or {"limit": "10"}
                self.client = _ClientAddr(host=host)
                raw_hdrs = (
                    {"Host": "127.0.0.1:5002"} if headers is None else dict(headers)
                )
                self.headers = {k.lower(): v for k, v in raw_hdrs.items()}

        resp_off = asyncio.run(gemini_internal_debug_recent_api(_DummyReq()))
        json_off = json.loads(bytes(resp_off.body).decode("utf-8"))
        assert json_off["debug_enabled"] is False
        assert _m_ve_gemini_common_flight_recorder._GEMINI_DEBUG_DIR_PATH is None

        # Non-loopback host, empty client host, missing/empty Host header, DNS rebinding Host, and browser cross-origin requests are all rejected with 403
        resp_forbidden = asyncio.run(
            gemini_internal_debug_recent_api(_DummyReq(host="192.0.2.99"))
        )
        assert resp_forbidden.status_code == 403
        resp_empty_host = asyncio.run(
            gemini_internal_debug_recent_api(_DummyReq(host=""))
        )
        assert resp_empty_host.status_code == 403
        resp_missing_host_hdr = asyncio.run(
            gemini_internal_debug_recent_api(_DummyReq(headers={}))
        )
        assert resp_missing_host_hdr.status_code == 403
        resp_empty_host_hdr = asyncio.run(
            gemini_internal_debug_recent_api(_DummyReq(headers={"Host": "   "}))
        )
        assert resp_empty_host_hdr.status_code == 403
        resp_cors_origin = asyncio.run(
            gemini_internal_debug_recent_api(
                _DummyReq(
                    headers={
                        "Host": "127.0.0.1:5002",
                        "Origin": "https://evil.example",
                    }
                )
            )
        )
        assert resp_cors_origin.status_code == 403
        resp_sec_fetch = asyncio.run(
            gemini_internal_debug_recent_api(
                _DummyReq(
                    headers={
                        "Host": "127.0.0.1:5002",
                        "Sec-Fetch-Site": "cross-site",
                    }
                )
            )
        )
        assert resp_sec_fetch.status_code == 403
        resp_dns_rebind = asyncio.run(
            gemini_internal_debug_recent_api(
                _DummyReq(headers={"Host": "rebind.evil.example:5002"})
            )
        )
        assert resp_dns_rebind.status_code == 403
        resp_localhost_hdr = asyncio.run(
            gemini_internal_debug_recent_api(
                _DummyReq(headers={"Host": "localhost:5002"})
            )
        )
        assert resp_localhost_hdr.status_code == 200

        # 6b. When `VE_GEMINI_LOG_DEBUG=1`, events + per-session AIS frames + `latest_sessions.json` are recorded, and `query_text` + AIS `preview` are redacted by default
        os.environ["VE_GEMINI_LOG_DEBUG"] = "1"
        _m_ve_gemini_common_flight_recorder._GEMINI_DEBUG_DIR_PATH = selftest_dbg_dir
        _gemini_debug_log_event(
            "sid_ais_01",
            "dsh_request",
            {
                "model": ais_spec.public_id,
                "request_kind": TurnRequestKind.NEW_CONVERSATION_TURN,
                "client_kind": "continue",
                "query_text": "sensitive_user_prompt_body",
            },
        )
        _gemini_log_ais_bridge_frame(
            "ext->ve",
            {
                "type": "AIS_CHUNK",
                "id": "ais-selftest-1",
                "seq": 0,
                "data": "sensitive_ais_stream_chunk_payload",
            },
            session_id="sid_ais_01",
        )
        dbg_dir_now = _gemini_peek_debug_dir()
        assert dbg_dir_now is not None and dbg_dir_now == selftest_dbg_dir
        assert (dbg_dir_now / "ais_extension_bridge.jsonl").is_file()
        assert (dbg_dir_now / "latest_sessions.json").is_file()
        assert (dbg_dir_now / "session_sid_ais_01.jsonl").is_file()
        sess_lines = (
            (dbg_dir_now / "session_sid_ais_01.jsonl")
            .read_text(encoding="utf-8")
            .splitlines()
        )
        assert any("ais_bridge_frame" in ln for ln in sess_lines)

        dbg_resp_redacted = asyncio.run(
            gemini_internal_debug_recent_api(
                _DummyReq({"session_id": "sid_ais_01", "limit": "10"})
            )
        )
        dbg_json_redacted = json.loads(bytes(dbg_resp_redacted.body).decode("utf-8"))
        assert dbg_json_redacted["debug_dir"] == str(selftest_dbg_dir)
        assert "sid_ais_01" in dbg_json_redacted["latest_sessions"]
        assert dbg_json_redacted["recent_events"][-1]["data"]["query_text"].startswith(
            "<redacted len="
        )
        ais_frames_redacted = [
            f
            for f in (dbg_json_redacted.get("recent_ais_bridge_frames") or ())
            if f.get("id") == "ais-selftest-1"
        ]
        assert len(ais_frames_redacted) == 1
        assert str(ais_frames_redacted[0].get("preview") or "").startswith(
            "<redacted len="
        )

        dbg_resp_full = asyncio.run(
            gemini_internal_debug_recent_api(
                _DummyReq(
                    {
                        "session_id": "sid_ais_01",
                        "limit": "10",
                        "include_sensitive": "1",
                    }
                )
            )
        )
        dbg_json_full = json.loads(bytes(dbg_resp_full.body).decode("utf-8"))
        assert (
            dbg_json_full["recent_events"][-1]["data"]["query_text"]
            == "sensitive_user_prompt_body"
        )
        ais_frames_full = [
            f
            for f in (dbg_json_full.get("recent_ais_bridge_frames") or ())
            if f.get("id") == "ais-selftest-1"
        ]
        assert ais_frames_full[0].get("preview") == "sensitive_ais_stream_chunk_payload"

        # Verify `pq_frame` debug events separately record `attribution`, `fallback_attribution`, and `effective_attribution`
        dbg_pq_dec = _RobinStreamDecoder(
            "chatcmpl-dbg-pq",
            1700000000,
            "gemini:app/gemini-4-carbon-medium",
        )
        dbg_pq_dec.run.client_session_id = "sid_pq_dbg_01"
        dbg_pre_fr = _pb_bytes_field(
            1003,
            _pb_bytes_field(
                1,
                _pb_bytes_field(
                    6, _pb_bytes_field(13, _pb_bytes_field(4, "Step 1\n\n\n"))
                )
                + _pb_bytes_field(30, b"Used Legacy model"),
            ),
        )
        dbg_cand_fr = _pb_bytes_field(
            1003,
            _pb_bytes_field(
                1,
                _pb_bytes_field(1, _pb_bytes_field(1, "rc_dbg_01"))
                + _pb_bytes_field(25, "95a4c0abcba24364")
                + _pb_bytes_field(30, b"Used 4 Argon model")
                + _pb_varint_field(41, 8),
            ),
        )
        dbg_post_fr = _pb_bytes_field(
            1003,
            _pb_bytes_field(
                1,
                _pb_bytes_field(
                    6, _pb_bytes_field(13, _pb_bytes_field(4, "Step 2\n\n\n"))
                )
                + _pb_bytes_field(30, b"Used Legacy model"),
            ),
        )
        dbg_pq_dec.feed_pq_frame(dbg_pre_fr)
        dbg_pq_dec.feed_pq_frame(dbg_cand_fr)
        dbg_pq_dec.feed_pq_frame(dbg_post_fr)
        pq_dbg_evs = [
            e["data"]
            for e in _GEMINI_RECENT_DEBUG_EVENTS
            if e.get("session_id") == "sid_pq_dbg_01" and e.get("event") == "pq_frame"
        ]
        assert len(pq_dbg_evs) == 3
        assert pq_dbg_evs[0]["attribution"] == ""
        assert pq_dbg_evs[0]["fallback_attribution"] == "Used Legacy model"
        assert pq_dbg_evs[0]["effective_attribution"] == "Used Legacy model"
        assert pq_dbg_evs[1]["attribution"] == "Used 4 Argon model"
        assert pq_dbg_evs[1]["fallback_attribution"] == ""
        assert pq_dbg_evs[1]["effective_attribution"] == "Used 4 Argon model"
        assert pq_dbg_evs[2]["attribution"] == ""
        assert pq_dbg_evs[2]["fallback_attribution"] == "Used Legacy model"
        assert pq_dbg_evs[2]["effective_attribution"] == "Used 4 Argon model"

        # 6c. Verify `gemini:` models (`gemini:app/*`, `gemini:aistudio/*`) mirror Continue-initiated
        #     conversations (Turn 1, tool continuation, and `ChatDescriber` title turn) to `voiceedge-harness`
        #     (`/session/bind`, `voice-edge/sync`, `voice-edge/model-event`, `voice-edge/finish`), while
        #     `veh`-initiated requests never mirror back into `voiceedge-harness`.
        harness_calls: list[tuple[str, dict[str, Any]]] = []
        orig_harness_post = _ve_get_global("_harness_post")
        orig_url = VOICE_EDGE_HARNESS_URL
        orig_tok = VOICE_EDGE_HARNESS_TOKEN
        orig_ais_rpc = AIS_BROWSER_RUNTIME._custom_rpc_handler

        async def _spy_harness_post(
            path: str, payload: dict[str, Any], timeout_seconds: float = 0.0
        ) -> dict[str, Any]:
            _ = timeout_seconds
            harness_calls.append((path, json.loads(json.dumps(payload))))
            if path == "/session/bind":
                return {
                    "conversation_key": payload.get("conversation_key") or "k",
                    "harness_session_id": "voice-edge-selftest-gemini",
                    "synced": True,
                    "sequence": len(harness_calls),
                    "tools": [],
                }
            return {
                "conversation_key": payload.get("conversation_key") or "k",
                "harness_session_id": "voice-edge-selftest-gemini",
                "synced": True,
                "sequence": len(harness_calls),
            }

        def _mock_ais_mirror_rpc(kind: str, **kwargs: Any) -> Any:
            url = str(kwargs.get("url") or "")
            rpc_name = url.rsplit("/", 1)[-1]
            if kind == "AIS_STREAM" and rpc_name == "GenerateContent":
                stream_m = (
                    '[[[[[[[[null,"AIS mirror thinking...",null,null,null,null,null,null,null,null,null,null,1]],"model"]]]]'
                    ',[[[[[[null,"AIS mirror reply!"],[null,"",null,null,null,null,null,null,null,null,null,null,null,null,"SIG_AIS_MIRROR_1"]],"model"],1]'
                    '],null,[10,6,30,null,[[1,10]],null,[[1,6]],null,null,14],null,null,null,null,"v1_ais_mirror_1"]]]'
                )
                return [
                    {"type": "AIS_HEAD", "status": 200, "headers": {}},
                    {"type": "AIS_CHUNK", "seq": 0, "data": stream_m},
                    {"type": "AIS_END", "seq": 1, "status": 200},
                ]
            if kind == "AIS_CALL" and rpc_name == "GenerateTitle":
                return ["Gemini Mirror 会话标题"]
            if kind == "AIS_CALL" and rpc_name in ("CreatePrompt", "UpdatePrompt"):
                return [
                    "prompts/ais_mirror_01",
                    None,
                    None,
                    None,
                    ["Gemini Mirror 会话标题"],
                ]
            if kind == "AIS_CALL" and rpc_name == "ListPrompts":
                return [[]]
            raise AssertionError(f"Unexpected AIS RPC: {kind} {rpc_name}")

        _ve_patch_global(
            "VOICE_EDGE_HARNESS_URL", "http://127.0.0.1:3080/api/voice-edge"
        )
        _ve_patch_global("VOICE_EDGE_HARNESS_TOKEN", "tok_selftest_harness")
        _ve_patch_global("_harness_post", _spy_harness_post)
        AIS_BROWSER_RUNTIME._custom_rpc_handler = _mock_ais_mirror_rpc
        try:
            # (i) Continue Turn 1 on `gemini:aistudio/gemini-4-argon-high` (streaming)
            cont_mirror_msgs: list[dict[str, Any]] = [
                {"role": "system", "content": sys_cont},
                {"role": "user", "content": "请帮我分析 mirror 链路"},
            ]
            resp_m1 = asyncio.run(
                _direct_gemini_chat_response(
                    {
                        "model": ais_spec.public_id,
                        "tools": continue_tools,
                        "stream": True,
                    },
                    cont_mirror_msgs,
                    stream_mode=True,
                )
            )
            assert isinstance(resp_m1, StreamingResponse)

            async def _drain_streaming_resp(sr: StreamingResponse) -> bytes:
                out_b = bytearray()
                async for part in sr.body_iterator:
                    if isinstance(part, bytes):
                        out_b.extend(part)
                    else:
                        out_b.extend(str(part).encode("utf-8"))
                return bytes(out_b)

            raw_m1 = asyncio.run(_drain_streaming_resp(resp_m1))
            assert b"AIS mirror reply!" in raw_m1
            assert [c[0] for c in harness_calls] == [
                "/session/bind",
                "/event",
                "/event",
                "/event",
            ]
            bind_call_1 = harness_calls[0][1]
            sync_call_1 = harness_calls[1][1]
            model_ev_1 = harness_calls[2][1]
            fin_ev_1 = harness_calls[3][1]
            assert bind_call_1["model"] == ais_spec.public_id
            assert bind_call_1["boot_key"].startswith("boot_")
            assert sync_call_1["type"] == "voice-edge/sync"
            assert sync_call_1["messages"] == [
                {"role": "user", "text": "请帮我分析 mirror 链路"}
            ]
            assert model_ev_1["type"] == "voice-edge/model-event"
            assert model_ev_1["text"] == "AIS mirror reply!"
            assert "AIS mirror thinking..." in model_ev_1["reasoning"]
            assert fin_ev_1["type"] == "voice-edge/finish"
            assert fin_ev_1["status"] == "completed"

            # (ii) Continue `ChatDescriber` title turn shares the exact same `boot_key` and folds title
            harness_calls.clear()
            title_mirror_msgs = [
                {
                    "role": "user",
                    "content": (
                        "Given the following... please reply with a title for the chat that is 3-4 words in length:\n\n"
                        "请帮我分析 mirror 链路"
                    ),
                }
            ]
            resp_m_title = asyncio.run(
                _direct_gemini_chat_response(
                    {"model": ais_spec.public_id, "stream": False},
                    title_mirror_msgs,
                    stream_mode=False,
                )
            )
            assert resp_m_title.status_code == 200
            assert [c[0] for c in harness_calls] == [
                "/session/bind",
                "/event",
                "/event",
                "/event",
            ]
            assert harness_calls[0][1]["boot_key"] == bind_call_1["boot_key"]
            assert harness_calls[1][1]["messages"][0]["text"].startswith(
                "Given the following"
            )
            assert (
                "please reply with a title"
                in harness_calls[1][1]["messages"][0]["text"]
            )
            assert harness_calls[2][1]["text"] == "Gemini Mirror 会话标题"

            # (iii) Request originating from `voiceedge-harness` (`client_kind == "veh"`) must NOT mirror back
            harness_calls.clear()
            veh_mirror_msgs = [
                {
                    "role": "system",
                    "content": "You are an AI agent powered by VoiceEdge Harness.\nCurrent VEH file policy: workspace-write.",
                },
                {"role": "user", "content": "来自 VEH 自身的请求"},
            ]
            resp_veh_no_mirror = asyncio.run(
                _direct_gemini_chat_response(
                    {"model": ais_spec.public_id, "stream": False},
                    veh_mirror_msgs,
                    stream_mode=False,
                )
            )
            assert resp_veh_no_mirror.status_code == 200
            assert harness_calls == [], (
                f"VEH-originated gemini request must not mirror back to harness, got {harness_calls}"
            )
        finally:
            _ve_patch_global("VOICE_EDGE_HARNESS_URL", orig_url)
            _ve_patch_global("VOICE_EDGE_HARNESS_TOKEN", orig_tok)
            _ve_patch_global("_harness_post", orig_harness_post)
            AIS_BROWSER_RUNTIME._custom_rpc_handler = orig_ais_rpc
    finally:
        _m_ve_gemini_common_flight_recorder._GEMINI_DEBUG_DIR_PATH = prev_dbg_dir
        shutil.rmtree(selftest_dbg_dir, ignore_errors=True)
        if prev_dbg_env is None:
            os.environ.pop("VE_GEMINI_LOG_DEBUG", None)
        else:
            os.environ["VE_GEMINI_LOG_DEBUG"] = prev_dbg_env
        _m_ve_gemini_common_store.get_dsh_store().reset_for_tests()
        with _ROBIN_SESSION_STATE_LOCK:
            _ROBIN_SESSION_STATE_CACHE.clear()
        with _m_ve_gemini_robin_state._ROBIN_PARKED_STREAMS_LOCK:
            _m_ve_gemini_robin_state._ROBIN_PARKED_STREAMS.clear()
        _ais_reset_sessions_for_tests()


@selftest(domain="gemini.robin", inline=True)
def test_pq_recovery_contract():
    """PQ Recovery Contract: Groups 1 (fault table), 2 (7x5 policy matrix), and 3A/3B (real state machine)."""
    # ---- Group 1: Structured fault classification table & priority boundaries ----
    f_stub_transient = _robin_classify_pq_fault(
        "<eye3 title='/BardAnswerService.StreamGenerateAnswer, INTERNAL'/> "
        "extensible_stubs::UNABLE_TO_RETRY: A retriable error could not be retried "
        "due to Extensible Stubs memory limits for streams "
        "(old status: RPC::STREAM_BROKEN: Transport has been closed)"
    )
    assert f_stub_transient.kind == "STUB_RETRY_EXHAUSTED_TRANSIENT"
    assert f_stub_transient.rule_id == "p4_stub_retry_exhausted_transient"
    assert "STREAM_BROKEN" in f_stub_transient.old_status
    assert f_stub_transient.service_method == "/BardAnswerService.StreamGenerateAnswer"
    assert _robin_is_transient_pq_stream_error(f_stub_transient.raw_message) is True

    # Multiline and uppercase `OLD STATUS:` variant must also classify as transient.
    f_stub_multiline = _robin_classify_pq_fault(
        "extensible_stubs::UNABLE_TO_RETRY: stream memory limit "
        "(OLD STATUS:\n  RPC::STREAM_BROKEN: Transport has been closed)"
    )
    assert f_stub_multiline.kind == "STUB_RETRY_EXHAUSTED_TRANSIENT"
    assert _robin_is_transient_pq_stream_error(f_stub_multiline.raw_message) is True

    # Missing `old status:` must NOT be treated as transient.
    f_stub_no_old = _robin_classify_pq_fault(
        "<eye3 title='/BardAnswerService.StreamGenerateAnswer, INTERNAL'/> "
        "extensible_stubs::UNABLE_TO_RETRY: A retriable error could not be retried"
    )
    assert f_stub_no_old.kind == "STUB_RETRY_EXHAUSTED_UNKNOWN"
    assert f_stub_no_old.rule_id == "p5_stub_retry_exhausted_unknown"
    assert _robin_is_transient_pq_stream_error(f_stub_no_old.raw_message) is False

    # Non-transient `old status:` must also classify as STUB_RETRY_EXHAUSTED_UNKNOWN.
    f_stub_non_transient_old = _robin_classify_pq_fault(
        "extensible_stubs::UNABLE_TO_RETRY: memory limit (old status: DATA_LOSS: checksum mismatch)"
    )
    assert f_stub_non_transient_old.kind == "STUB_RETRY_EXHAUSTED_UNKNOWN"

    # Priority 3 exclusion: PERMISSION_DENIED inside UNABLE_TO_RETRY must classify as AUTH_OR_CLIENT_ERROR.
    f_stub_perm = _robin_classify_pq_fault(
        "extensible_stubs::UNABLE_TO_RETRY: retry blocked (old status: PERMISSION_DENIED: forbidden)"
    )
    assert f_stub_perm.kind == "AUTH_OR_CLIENT_ERROR"
    assert f_stub_perm.rule_id == "p3_auth_or_client_error"

    # Priority 1: TURN_ALREADY_FINISHED
    f_finished = _robin_classify_pq_fault(
        "Requested turn to resume (r_selftest_0001) is no longer in progress."
    )
    assert f_finished.kind == "TURN_ALREADY_FINISHED"
    assert f_finished.rule_id == "p1_turn_already_finished"

    # Priority 2: QUOTA_OR_DOWNGRADE
    for q_msg in (
        "BardStatusException: quota exhausted",
        "Request was downgraded by server",
        "RESOURCE_EXHAUSTED: rate limit",
    ):
        f_q = _robin_classify_pq_fault(q_msg)
        assert f_q.kind == "QUOTA_OR_DOWNGRADE", q_msg

    # Priority 3: transport grpc_status in (3, 5, 7, 16)
    for gs in (3, 5, 7, 16):
        f_auth = _robin_classify_pq_fault("opaque error", grpc_status=gs)
        assert f_auth.kind == "AUTH_OR_CLIENT_ERROR", gs

    # Priority 6: H2Error / OSError / grpc-status=4,14 / trailer grpc-status=13 / DEADLINE_EXCEEDED
    assert (
        _robin_classify_pq_fault(OSError("connection reset")).kind
        == "TRANSPORT_OR_RPC_TRANSIENT"
    )
    assert (
        _robin_classify_pq_fault(H2Error("protocol error")).kind
        == "TRANSPORT_OR_RPC_TRANSIENT"
    )
    assert (
        _robin_classify_pq_fault("opaque rpc error", grpc_status=14).kind
        == "TRANSPORT_OR_RPC_TRANSIENT"
    )
    assert (
        _robin_classify_pq_fault("opaque rpc error", grpc_status=4).kind
        == "TRANSPORT_OR_RPC_TRANSIENT"
    )
    assert (
        _robin_classify_pq_fault(
            "RobinService gRPC error (grpc-status=13): RST_STREAM"
        ).kind
        == "TRANSPORT_OR_RPC_TRANSIENT"
    )
    assert (
        _robin_classify_pq_fault("Dependency RPC failed: DEADLINE_EXCEEDED").kind
        == "TRANSPORT_OR_RPC_TRANSIENT"
    )

    # Priority 7: plain inline INTERNAL (grpc_status=13 without trailer transport error) & unknown errors -> UNKNOWN
    f_plain_internal = _robin_classify_pq_fault(
        "BardStatusException: INTERNAL: unexpected server state",
        grpc_status=13,
        is_trailer_grpc_error=False,
    )
    assert f_plain_internal.kind == "UNKNOWN"
    assert f_plain_internal.rule_id == "p7_unknown"
    assert (
        _robin_classify_pq_fault("some completely unrecognized error").kind == "UNKNOWN"
    )

    # ---- Group 2: Exhaustive 7x5 recovery decision matrix ----
    all_kinds = (
        "TURN_ALREADY_FINISHED",
        "QUOTA_OR_DOWNGRADE",
        "AUTH_OR_CLIENT_ERROR",
        "STUB_RETRY_EXHAUSTED_TRANSIENT",
        "STUB_RETRY_EXHAUSTED_UNKNOWN",
        "TRANSPORT_OR_RPC_TRANSIENT",
        "UNKNOWN",
    )
    all_phases: tuple[
        Literal[
            "PRE_IDENTITY",
            "RUNNING_NO_ANSWER",
            "WAITING_TOOLS",
            "PARTIAL_ANSWER",
            "MAYBE_TERMINAL",
        ],
        ...,
    ] = (
        "PRE_IDENTITY",
        "RUNNING_NO_ANSWER",
        "WAITING_TOOLS",
        "PARTIAL_ANSWER",
        "MAYBE_TERMINAL",
    )
    for kind in all_kinds:
        fault_obj = _RobinPqFault(
            kind=kind,
            grpc_status=None,
            old_status="",
            service_method="",
            raw_message=f"synthetic {kind}",
            rule_id=f"test_{kind.lower()}",
        )
        for phase in all_phases:
            has_id = phase != "PRE_IDENTITY"
            # Cancelled run invariant: ALWAYS FAIL regardless of fault_kind or phase.
            ctx_cancel = _RobinPqRunContext(
                is_cancelled=True,
                has_remote_identity=has_id,
                run_phase=phase,
                has_committed_answer=(phase == "PARTIAL_ANSWER"),
                has_pending_tools=(phase == "WAITING_TOOLS"),
                ert_session_complete=(phase == "MAYBE_TERMINAL"),
                is_h2_resumable=True,
                attempt=0,
                elapsed_recovery_s=0.0,
                max_attempts=3,
                budget_s=45.0,
            )
            plan_cancel = _robin_plan_pq_recovery(fault_obj, ctx_cancel)
            assert plan_cancel.action == "FAIL", (kind, phase, plan_cancel)
            assert plan_cancel.reason_code == "run_cancelled"

            # Budget available, not cancelled:
            ctx_ok = _RobinPqRunContext(
                is_cancelled=False,
                has_remote_identity=has_id,
                run_phase=phase,
                has_committed_answer=(phase == "PARTIAL_ANSWER"),
                has_pending_tools=(phase == "WAITING_TOOLS"),
                ert_session_complete=(phase == "MAYBE_TERMINAL"),
                is_h2_resumable=True,
                attempt=0,
                elapsed_recovery_s=0.0,
                max_attempts=3,
                budget_s=45.0,
            )
            plan_ok = _robin_plan_pq_recovery(fault_obj, ctx_ok)
            assert plan_ok.reason_code, (kind, phase)
            if (
                kind in ("QUOTA_OR_DOWNGRADE", "AUTH_OR_CLIENT_ERROR")
                or phase == "PRE_IDENTITY"
            ):
                assert plan_ok.action == "FAIL", (kind, phase, plan_ok)
            elif kind in (
                "TURN_ALREADY_FINISHED",
                "STUB_RETRY_EXHAUSTED_UNKNOWN",
                "UNKNOWN",
            ):
                assert plan_ok.action == "RECONCILE_THEN_FAIL", (kind, phase, plan_ok)
                assert plan_ok.reconcile_timeout_s > 0.0
            else:
                if phase in ("RUNNING_NO_ANSWER", "WAITING_TOOLS"):
                    assert plan_ok.action == "RESUME_WITH_BACKOFF", (
                        kind,
                        phase,
                        plan_ok,
                    )
                else:
                    assert plan_ok.action == "RECONCILE_THEN_RESUME", (
                        kind,
                        phase,
                        plan_ok,
                    )
                assert plan_ok.max_attempts == 3
                assert plan_ok.resume_timeout_s > 0.0

            # UNKNOWN must NEVER produce RESUME_WITH_BACKOFF or RECONCILE_THEN_RESUME.
            if kind == "UNKNOWN":
                assert plan_ok.action not in (
                    "RESUME_WITH_BACKOFF",
                    "RECONCILE_THEN_RESUME",
                )

            # Budget exhausted must degrade transient faults to RECONCILE_THEN_FAIL (or FAIL if PRE_IDENTITY).
            ctx_exhausted = _RobinPqRunContext(
                is_cancelled=False,
                has_remote_identity=has_id,
                run_phase=phase,
                has_committed_answer=(phase == "PARTIAL_ANSWER"),
                has_pending_tools=(phase == "WAITING_TOOLS"),
                ert_session_complete=(phase == "MAYBE_TERMINAL"),
                is_h2_resumable=True,
                attempt=3,
                elapsed_recovery_s=50.0,
                max_attempts=3,
                budget_s=45.0,
            )
            plan_ex = _robin_plan_pq_recovery(fault_obj, ctx_exhausted)
            assert plan_ex.action in ("FAIL", "RECONCILE_THEN_FAIL"), (
                kind,
                phase,
                plan_ex,
            )

    # WAITING_TOOLS + ert_session_complete upgrades transient fault to RECONCILE_THEN_RESUME.
    plan_wt_ert = _robin_plan_pq_recovery(
        f_stub_transient,
        _RobinPqRunContext(
            is_cancelled=False,
            has_remote_identity=True,
            run_phase="WAITING_TOOLS",
            has_committed_answer=False,
            has_pending_tools=True,
            ert_session_complete=True,
            is_h2_resumable=True,
        ),
    )
    assert plan_wt_ert.action == "RECONCILE_THEN_RESUME"

    # ---- Group 3A & 3B: Real state machine fault injection (zero global timeout mutation) ----
    async def _run_group_3a_and_3b() -> None:
        class _StubH2Resp(_RobinHTTP2Response):
            def __init__(self) -> None:
                super().__init__(200, {"grpc-status": "0"}, None, None, None, 1, [])

        class _ChunkIter:
            def __init__(
                self, frames: list[bytes], *, hang_after: bool = False
            ) -> None:
                self._frames = list(frames)
                self._hang_after = hang_after

            def __aiter__(self):
                return self

            async def __anext__(self) -> bytes:
                if self._frames:
                    return self._frames.pop(0)
                if self._hang_after:
                    await asyncio.Event().wait()
                raise StopAsyncIteration

        class _SpyListTurnsSession:
            def __init__(self, payloads: list[bytes]) -> None:
                self._payloads = list(payloads)
                self.calls = 0
                self.released: list[bool] = []
                self.closed = False

            async def close(self) -> None:
                self.closed = True

            async def post(
                self, url: str, data: Any = None, headers: Any = None
            ) -> Any:
                self.calls += 1
                body = self._payloads.pop(0) if self._payloads else b""
                parent = self

                class _Resp:
                    status = 200

                    def __init__(self) -> None:
                        self.headers: dict[str, str] = {}

                    async def read(self) -> bytes:
                        return body

                    def release(self) -> None:
                        parent.released.append(True)

                return _Resp()

        # --- Case 3A: UNABLE_TO_RETRY (old status: RPC::STREAM_BROKEN) mid-stream recovery ---
        run_3a = _RobinRunState(
            run_id="run_selftest_pq_3a",
            session_key="boot_selftest_pq_3a",
            client_session_id="boot_selftest_pq_3a",
            principal_id="p_selftest",
            execution_state="RUNNING",
            attachment_state="STREAMING",
            conversation_id="c_selftest_0001",
            request_id="r_selftest_0001",
            response_id="rc_selftest_0001",
        )
        dec_3a = _RobinStreamDecoder(
            "chatcmpl-selftest-3a", 0, "gemini:gemini-4-argon", run=run_3a
        )
        f_thought = _selftest_mk_pq_frame(
            "c_selftest_0001",
            "r_selftest_0001",
            "rc_selftest_0001",
            thought="Checking test.pdf",
        )
        f_err = _selftest_mk_pq_frame(
            "c_selftest_0001",
            "r_selftest_0001",
            "rc_selftest_0001",
            error_msg=(
                "<eye3 title='/BardAnswerService.StreamGenerateAnswer, INTERNAL'/> "
                "extensible_stubs::UNABLE_TO_RETRY: memory limit "
                "(old status: RPC::STREAM_BROKEN: Transport has been closed)"
            ),
        )
        f_terminal = _selftest_mk_pq_frame(
            "c_selftest_0001",
            "r_selftest_0001",
            "rc_selftest_0001",
            answer="Recovered answer for test.pdf.",
            completed=True,
            eod=True,
        )
        # First stream hangs after sending thought + error frame, proving `request_pq_recovery`
        # actively wakes `_pq_driver_loop` instead of silently stalling on a half-open stream.
        actor_3a = _RobinRunActor(
            session_id="s_selftest_pq_3a",
            session_key="boot_selftest_pq_3a",
            boot_key="boot_selftest_pq_3a",
            full_key="",
            http_session=cast(Any, _SpyListTurnsSession([])),
            response=_StubH2Resp(),
            iterator=_ChunkIter([f_thought, f_err], hang_after=True),
            decoder=dec_3a,
            run=run_3a,
            conversation_id="c_selftest_0001",
            request_id="r_selftest_0001",
            response_id="rc_selftest_0001",
            access_token="tok_selftest_3a",
            _pq_recovery_budget_seconds=5.0,
            _pq_recovery_backoff_base_seconds=0.01,
        )
        rollover_3a_calls = 0

        async def _rollover_3a(*, timeout_s: float | None = None) -> bool:
            nonlocal rollover_3a_calls
            _ = timeout_s
            rollover_3a_calls += 1
            actor_3a.iterator = _ChunkIter([f_terminal])
            return True

        cast(Any, actor_3a)._rollover_pq_stream = _rollover_3a
        captured_decisions: list[dict[str, Any]] = []
        orig_log_decision = actor_3a._log_pq_recovery_decision

        def _spy_log_decision(
            fault: _RobinPqFault,
            ctx: _RobinPqRunContext,
            plan: _RobinPqRecoveryPlan,
            *,
            outcome: str,
            reconcile_ms: float = 0.0,
        ) -> None:
            captured_decisions.append(
                {
                    "fault_kind": fault.kind,
                    "run_phase": ctx.run_phase,
                    "action": plan.action,
                    "attempt": ctx.attempt,
                    "reason": plan.reason_code,
                    "outcome": outcome,
                }
            )
            orig_log_decision(
                fault, ctx, plan, outcome=outcome, reconcile_ms=reconcile_ms
            )

        cast(Any, actor_3a)._log_pq_recovery_decision = _spy_log_decision
        actor_3a.start_pq_driver()
        emitted_answers: list[str] = []
        rollover_buf_cleared = False
        while True:
            kind, item = await asyncio.wait_for(actor_3a.mux_queue.get(), timeout=2.0)
            if kind == "pq":
                try:
                    chunks = dec_3a.feed_bytes(item)
                except GeminiStreamError as exc_3a:
                    fault_3a = _robin_classify_pq_fault(exc_3a)
                    assert fault_3a.kind == "STUB_RETRY_EXHAUSTED_TRANSIENT"
                    # Plant residual garbage in decoder._buf to verify `pq_rollover` clears it.
                    dec_3a._buf.extend(b"\x00\x00\x00\x00\x05abc")
                    assert actor_3a.request_pq_recovery(fault_3a) is True
                    continue
                for ch in chunks:
                    c_txt = str(
                        ((ch.get("choices") or [{}])[0].get("delta") or {}).get(
                            "content"
                        )
                        or ""
                    )
                    if c_txt:
                        emitted_answers.append(c_txt)
            elif kind == "pq_rollover":
                dec_3a.on_pq_stream_rollover()
                assert len(dec_3a._buf) == 0
                rollover_buf_cleared = True
            elif kind == "pq_eof":
                break
        await asyncio.wait_for(actor_3a.pq_pump_task, timeout=2.0)
        assert rollover_3a_calls == 1
        assert rollover_buf_cleared is True
        assert "".join(emitted_answers) == "Recovered answer for test.pdf."
        assert dec_3a.is_completed is True
        assert any(
            d["fault_kind"] == "STUB_RETRY_EXHAUSTED_TRANSIENT"
            and d["outcome"] == "resumed"
            for d in captured_decisions
        )
        # Driver already done -> request_pq_recovery must return False (in-place degrade path).
        assert actor_3a.request_pq_recovery(f_stub_transient) is False

        # --- Case 3B-1: Parked WAITING_TOOLS + ERT ENDED -> segmented probe hits terminal -> two-phase closure ---
        run_3b = _RobinRunState(
            run_id="run_selftest_pq_3b",
            session_key="boot_selftest_pq_3b",
            client_session_id="boot_selftest_pq_3b",
            principal_id="p_selftest",
            execution_state="WAITING_TOOLS",
            attachment_state="TOOL_HANDOFF",
            ert_transport_state="ENDED",
            conversation_id="c_selftest_0002",
            request_id="r_selftest_0002",
            dsh_tools=[{"type": "function", "function": {"name": "send_message"}}],
        )
        dec_3b = _RobinStreamDecoder(
            "chatcmpl-selftest-3b", 0, "gemini:gemini-4-argon", run=run_3b
        )
        dec_3b.conversation_id = "c_selftest_0002"
        dec_3b.request_id = "r_selftest_0002"
        dec_3b.ert_session_complete = True
        dec_3b.pending_tool_calls = [
            {"id": "call_selftest_wt_1", "name": "send_message", "_source": "relay"},
            {"id": "call_selftest_wt_2", "name": "send_message", "_source": "relay"},
        ]
        inv_wt1 = _RobinToolInvocation(
            invocation_id="inv_selftest_wt_1",
            run_id=run_3b.run_id,
            public_tool_call_id="call_selftest_wt_1",
            wire_call_id="",
            wire_call_id_present=False,
            orig_call_name="send_message",
            dsh_tool_name="send_message",
            orig_args={},
            adapted_args={},
            source="relay",
            status="DISPATCHED",
            relay_ctx={"relay_job_id": "call_selftest_wt_1"},
        )
        inv_wt2 = _RobinToolInvocation(
            invocation_id="inv_selftest_wt_2",
            run_id=run_3b.run_id,
            public_tool_call_id="call_selftest_wt_2",
            wire_call_id="",
            wire_call_id_present=False,
            orig_call_name="send_message",
            dsh_tool_name="send_message",
            orig_args={},
            adapted_args={},
            source="relay",
            status="DISPATCHED",
            relay_ctx={"relay_job_id": "call_selftest_wt_2"},
        )
        run_3b.tool_ledger.invocations[inv_wt1.invocation_id] = inv_wt1
        run_3b.tool_ledger.invocations[inv_wt2.invocation_id] = inv_wt2
        run_3b.tool_ledger.by_public_id["call_selftest_wt_1"] = inv_wt1
        run_3b.tool_ledger.by_public_id["call_selftest_wt_2"] = inv_wt2
        fut_wt1 = _relay_open_waiter("call_selftest_wt_1")
        fut_wt2 = _relay_open_waiter("call_selftest_wt_2")
        assert fut_wt1 is not None and fut_wt2 is not None
        lt_payload = _selftest_mk_list_turns_payload(
            "c_selftest_0002",
            "r_selftest_0002",
            "rc_selftest_0002",
            answer="Final answer reconciled while parked.",
            completed=True,
        )
        sess_3b = _SpyListTurnsSession([lt_payload])
        actor_3b = _RobinRunActor(
            session_id="s_selftest_pq_3b",
            session_key="boot_selftest_pq_3b",
            boot_key="boot_selftest_pq_3b",
            full_key="",
            http_session=cast(Any, sess_3b),
            response=_StubH2Resp(),
            iterator=_ChunkIter([]),
            decoder=dec_3b,
            run=run_3b,
            conversation_id="c_selftest_0002",
            request_id="r_selftest_0002",
            access_token="tok_selftest_3b",
            _pq_waiting_tools_probe_seconds=0.03,
            _pq_waiting_tools_total_seconds=0.5,
            _reconcile_timeout_seconds=0.5,
        )
        _ROBIN_ACTIVE_RUNS[run_3b.run_id] = run_3b
        _relay_bind_active_run(run_3b, actor_3b)
        try:
            await asyncio.wait_for(actor_3b._pq_driver_loop(), timeout=2.0)
            await asyncio.sleep(0)
            # Phase 1: waiters settled, routing slot cleared, terminal state persisted.
            assert fut_wt1.done() and fut_wt2.done()
            assert all(r.run_id != run_3b.run_id for r, _ in _relay_live_actors())
            assert run_3b.execution_state == "TERMINAL"
            assert run_3b.outcome_state == "SUCCEEDED"
            # Phase 2: parked attachment_state preserved and reconciled answer retained in mux_queue.
            assert run_3b.attachment_state == "TOOL_HANDOFF"
            assert dec_3b.is_completed is True
            drained_text = ""
            while not actor_3b.mux_queue.empty():
                qk, qv = actor_3b.mux_queue.get_nowait()
                if qk == "ert_chunks" and isinstance(qv, list):
                    for cd in qv:
                        drained_text += str(
                            ((cd.get("choices") or [{}])[0].get("delta") or {}).get(
                                "content"
                            )
                            or ""
                        )
            assert drained_text == "Final answer reconciled while parked."

            # Two-phase handoff consumer verification: parked TERMINAL + SUCCEEDED + TOOL_HANDOFF
            # must stay resolvable by both same-key and cross-key tool continuations.
            cont_msgs_3b = [
                {"role": "user", "content": "Wait for background task completion."},
                {
                    "role": "assistant",
                    "content": "",
                    "tool_calls": [
                        {
                            "id": "call_selftest_wt_1",
                            "type": "function",
                            "function": {"name": "wait_agent", "arguments": "{}"},
                        }
                    ],
                },
                {
                    "role": "tool",
                    "tool_call_id": "call_selftest_wt_1",
                    "content": '{"timedOut": true}',
                },
            ]
            transcript_3b = _gemini_parse_transcript(cont_msgs_3b)
            assert transcript_3b.is_tool_continuation is True
            assert _robin_is_dead_parked_actor(actor_3b) is False
            with _m_ve_gemini_robin_state._ROBIN_PARKED_STREAMS_LOCK:
                _m_ve_gemini_robin_state._ROBIN_PARKED_STREAMS[actor_3b.session_id] = (
                    actor_3b
                )
                _m_ve_gemini_robin_state._ROBIN_PARKED_STREAMS[actor_3b.session_key] = (
                    actor_3b
                )
            # (a) Same-key lookup without pop:
            res_a, kind_a, _ = _robin_resolve_parked_actor_for_turn(
                transcript_3b,
                session_id=actor_3b.session_id,
                session_key=actor_3b.session_key,
                boot_key=actor_3b.boot_key,
                pop_matched=False,
            )
            assert res_a is actor_3b and kind_a == "CRASH_RECOVERY_FLUSH_AND_CHAIN"
            # (b) Cross-key lookup matched via tail_tool_ids with pop:
            res_b, kind_b, _ = _robin_resolve_parked_actor_for_turn(
                transcript_3b,
                session_id="s_selftest_pq_3b_other",
                session_key="boot_selftest_pq_3b_other",
                pop_matched=True,
            )
            assert res_b is actor_3b and kind_b == "CRASH_RECOVERY_FLUSH_AND_CHAIN"
            # (c) Negative cases must be treated as dead and evicted cleanly:
            for neg_idx, (neg_out, neg_att, neg_cancel) in enumerate(
                (
                    ("FAILED", "TOOL_HANDOFF", "NONE"),
                    ("SUCCEEDED", "TOOL_HANDOFF", "CLIENT_CANCELLED"),
                    ("SUCCEEDED", "CLOSED", "NONE"),
                ),
                start=1,
            ):
                neg_run = _RobinRunState(
                    run_id=f"run_selftest_pq_3b_neg_{neg_idx}",
                    session_key=f"boot_selftest_pq_3b_neg_{neg_idx}",
                    client_session_id=f"boot_selftest_pq_3b_neg_{neg_idx}",
                    principal_id="p_selftest",
                    execution_state="TERMINAL",
                    outcome_state=neg_out,
                    attachment_state=neg_att,
                    cancellation_state=neg_cancel,
                    conversation_id="c_selftest_0002",
                    request_id="r_selftest_0002",
                )
                neg_dec = _RobinStreamDecoder(
                    f"chatcmpl-selftest-3b-neg-{neg_idx}",
                    0,
                    "gemini:gemini-4-argon",
                    run=neg_run,
                )
                neg_dec.is_completed = True
                neg_run.tool_ledger.by_public_id["call_selftest_wt_1"] = inv_wt1
                neg_actor = _RobinRunActor(
                    session_id=f"s_selftest_pq_3b_neg_{neg_idx}",
                    session_key=f"boot_selftest_pq_3b_neg_{neg_idx}",
                    boot_key=f"boot_selftest_pq_3b_neg_{neg_idx}",
                    full_key="",
                    http_session=cast(Any, _SpyListTurnsSession([])),
                    response=_StubH2Resp(),
                    iterator=_ChunkIter([]),
                    decoder=neg_dec,
                    run=neg_run,
                )
                assert _robin_is_dead_parked_actor(neg_actor) is True
                with _m_ve_gemini_robin_state._ROBIN_PARKED_STREAMS_LOCK:
                    _m_ve_gemini_robin_state._ROBIN_PARKED_STREAMS[
                        neg_actor.session_id
                    ] = neg_actor
                neg_res, neg_kind, _ = _robin_resolve_parked_actor_for_turn(
                    transcript_3b,
                    session_id=neg_actor.session_id,
                    session_key=neg_actor.session_key,
                    boot_key=neg_actor.boot_key,
                    pop_matched=True,
                )
                assert neg_res is None and neg_kind == ""
                with _m_ve_gemini_robin_state._ROBIN_PARKED_STREAMS_LOCK:
                    assert (
                        neg_actor.session_id
                        not in _m_ve_gemini_robin_state._ROBIN_PARKED_STREAMS
                    )
        finally:
            with _m_ve_gemini_robin_state._ROBIN_PARKED_STREAMS_LOCK:
                for pk in (
                    actor_3b.session_id,
                    actor_3b.session_key,
                    actor_3b.boot_key,
                    "s_selftest_pq_3b_neg_1",
                    "s_selftest_pq_3b_neg_2",
                    "s_selftest_pq_3b_neg_3",
                ):
                    _m_ve_gemini_robin_state._ROBIN_PARKED_STREAMS.pop(pk, None)
            _relay_clear_active_run(run_3b)
            _ROBIN_ACTIVE_RUNS.pop(run_3b.run_id, None)
            _relay_drop_waiter("call_selftest_wt_1")
            _relay_drop_waiter("call_selftest_wt_2")

        # --- Case 3B-2: WAITING_TOOLS total budget exhausted -> forced TERMINAL / FAILED ---
        run_3b2 = _RobinRunState(
            run_id="run_selftest_pq_3b2",
            session_key="boot_selftest_pq_3b2",
            client_session_id="boot_selftest_pq_3b2",
            principal_id="p_selftest",
            execution_state="WAITING_TOOLS",
            attachment_state="TOOL_HANDOFF",
            ert_transport_state="ENDED",
            conversation_id="c_selftest_0003",
            request_id="r_selftest_0003",
        )
        dec_3b2 = _RobinStreamDecoder(
            "chatcmpl-selftest-3b2", 0, "gemini:gemini-4-argon", run=run_3b2
        )
        dec_3b2.conversation_id = "c_selftest_0003"
        dec_3b2.request_id = "r_selftest_0003"
        dec_3b2.pending_tool_calls = [
            {"id": "call_selftest_wt_3", "name": "send_message", "_source": "relay"}
        ]
        inv_wt3 = _RobinToolInvocation(
            invocation_id="inv_selftest_wt_3",
            run_id=run_3b2.run_id,
            public_tool_call_id="call_selftest_wt_3",
            wire_call_id="",
            wire_call_id_present=False,
            orig_call_name="send_message",
            dsh_tool_name="send_message",
            orig_args={},
            adapted_args={},
            source="relay",
            status="DISPATCHED",
            relay_ctx={"relay_job_id": "call_selftest_wt_3"},
        )
        run_3b2.tool_ledger.invocations[inv_wt3.invocation_id] = inv_wt3
        run_3b2.tool_ledger.by_public_id["call_selftest_wt_3"] = inv_wt3
        fut_wt3 = _relay_open_waiter("call_selftest_wt_3")
        assert fut_wt3 is not None
        actor_3b2 = _RobinRunActor(
            session_id="s_selftest_pq_3b2",
            session_key="boot_selftest_pq_3b2",
            boot_key="boot_selftest_pq_3b2",
            full_key="",
            http_session=cast(Any, _SpyListTurnsSession([])),
            response=_StubH2Resp(),
            iterator=_ChunkIter([]),
            decoder=dec_3b2,
            run=run_3b2,
            conversation_id="c_selftest_0003",
            request_id="r_selftest_0003",
            access_token="tok_selftest_3b2",
            _pq_waiting_tools_probe_seconds=0.03,
            _pq_waiting_tools_total_seconds=0.08,
            _reconcile_timeout_seconds=0.05,
        )
        try:
            await asyncio.wait_for(actor_3b2._pq_driver_loop(), timeout=2.0)
            await asyncio.sleep(0)
            assert run_3b2.execution_state == "TERMINAL"
            assert run_3b2.outcome_state == "FAILED"
            assert fut_wt3.done()
        finally:
            _relay_drop_waiter("call_selftest_wt_3")

    asyncio.run(_run_group_3a_and_3b())


@selftest(domain="gemini.robin", inline=True)
def test_relay_liveness_contract():
    """Relay Liveness Contract: Groups 3C (ERT/Relay isolation & multi-session routing) and 4 (bounded timeouts)."""

    async def _run_group_3c_and_4() -> None:
        class _StubH2Resp(_RobinHTTP2Response):
            def __init__(self) -> None:
                super().__init__(200, {"grpc-status": "0"}, None, None, None, 1, [])

        # ---- Group 3C-1: ERT RemoteToolSessionComplete must NOT touch Relay pending or Relay mux_queue ----
        run_3c = _RobinRunState(
            run_id="run_selftest_3c_iso",
            session_key="boot_selftest_3c_iso",
            client_session_id="boot_selftest_3c_iso",
            principal_id="p_selftest",
            execution_state="WAITING_TOOLS",
            attachment_state="TOOL_HANDOFF",
            conversation_id="c_selftest_3c",
            request_id="r_selftest_3c",
        )
        dec_3c = _RobinStreamDecoder(
            "chatcmpl-selftest-3c", 0, "gemini:gemini-4-argon", run=run_3c
        )
        dec_3c.conversation_id = "c_selftest_3c"
        dec_3c.request_id = "r_selftest_3c"
        dec_3c.pending_tool_calls = [
            {
                "index": 0,
                "id": "call_selftest_relay_01",
                "name": "read",
                "_source": "relay",
            },
            {
                "index": 1,
                "id": "call_selftest_ert_01",
                "name": "list_dir",
                "_source": "ert",
            },
        ]
        list_turns_called_in_ert = 0

        class _NoListTurnsSession:
            async def post(
                self, url: str, data: Any = None, headers: Any = None
            ) -> Any:
                nonlocal list_turns_called_in_ert
                list_turns_called_in_ert += 1
                raise AssertionError(
                    "_ert_driver_loop must never call ListConversationTurns"
                )

        # Build a genuine ERT RemoteToolSessionComplete frame (field 3 = empty/message).
        ert_complete_frame = _robin_pack_grpc_frames(
            [_pb_bytes_field(3, _pb_varint_field(1, 1))]
        )

        class _ErtOneFrameIter:
            def __init__(self, frame: bytes) -> None:
                self._frames = [frame]

            def __aiter__(self):
                return self

            async def __anext__(self) -> bytes:
                if self._frames:
                    return self._frames.pop(0)
                raise StopAsyncIteration

        actor_3c = _RobinRunActor(
            session_id="s_selftest_3c",
            session_key="boot_selftest_3c_iso",
            boot_key="boot_selftest_3c_iso",
            full_key="",
            http_session=cast(Any, _NoListTurnsSession()),
            response=_StubH2Resp(),
            iterator=_ErtOneFrameIter(b""),
            decoder=dec_3c,
            run=run_3c,
            ert_response=_StubH2Resp(),
            ert_iterator=_ErtOneFrameIter(ert_complete_frame),
            has_robin_tools=True,
            access_token="tok_selftest_3c",
        )
        actor_3c.pending_tool_calls = list(dec_3c.pending_tool_calls)
        actor_3c.mux_queue.put_nowait(
            (
                "ert_chunks",
                [
                    {
                        "choices": [
                            {
                                "delta": {
                                    "tool_calls": [
                                        {
                                            "id": "call_selftest_relay_01",
                                            "type": "function",
                                            "function": {
                                                "name": "read",
                                                "arguments": "{}",
                                            },
                                        },
                                        {
                                            "id": "call_selftest_ert_01",
                                            "type": "function",
                                            "function": {
                                                "name": "list_dir",
                                                "arguments": "{}",
                                            },
                                        },
                                    ]
                                }
                            }
                        ]
                    }
                ],
            )
        )
        await asyncio.wait_for(
            actor_3c._ert_driver_loop(actor_3c.ert_iterator), timeout=2.0
        )
        assert list_turns_called_in_ert == 0
        assert run_3c.ert_transport_state == "ENDED"
        assert [tc["id"] for tc in dec_3c.pending_tool_calls] == [
            "call_selftest_relay_01"
        ]
        assert [tc["id"] for tc in actor_3c.pending_tool_calls] == [
            "call_selftest_relay_01"
        ]
        assert run_3c.execution_state == "WAITING_TOOLS"
        assert run_3c.attachment_state == "TOOL_HANDOFF"
        remaining_q_ids: list[str] = []
        while not actor_3c.mux_queue.empty():
            qk, qv = actor_3c.mux_queue.get_nowait()
            if qk == "ert_chunks" and isinstance(qv, list):
                for cd in qv:
                    for ch in cd.get("choices") or []:
                        for tc in (ch.get("delta") or {}).get("tool_calls") or []:
                            remaining_q_ids.append(str(tc.get("id") or ""))
        assert remaining_q_ids == ["call_selftest_relay_01"]

        # ---- Group 3C-2: Multi-session concurrent routing (0.65s delayed PQ announcement hits within 1.5s; dual race fails closed) ----
        shared_tools = [
            {
                "type": "function",
                "function": {
                    "name": "read",
                    "parameters": {
                        "type": "object",
                        "properties": {"file_path": {"type": "string"}},
                    },
                },
            }
        ]
        run_r1 = _RobinRunState(
            run_id="run_selftest_route_1",
            session_key="boot_selftest_r1",
            client_session_id="boot_selftest_r1",
            principal_id="p_selftest",
            execution_state="RUNNING",
            attachment_state="STREAMING",
            dsh_tools=shared_tools,
        )
        run_r2 = _RobinRunState(
            run_id="run_selftest_route_2",
            session_key="boot_selftest_r2",
            client_session_id="boot_selftest_r2",
            principal_id="p_selftest",
            execution_state="RUNNING",
            attachment_state="STREAMING",
            dsh_tools=shared_tools,
        )
        actor_r1 = _RobinRunActor(
            session_id="s_r1",
            session_key="boot_selftest_r1",
            boot_key="boot_selftest_r1",
            full_key="",
            http_session=cast(Any, None),
            response=_StubH2Resp(),
            iterator=_ErtOneFrameIter(b""),
            decoder=_RobinStreamDecoder(
                "cmpl-r1", 0, "gemini:gemini-4-argon", run=run_r1
            ),
            run=run_r1,
        )
        actor_r2 = _RobinRunActor(
            session_id="s_r2",
            session_key="boot_selftest_r2",
            boot_key="boot_selftest_r2",
            full_key="",
            http_session=cast(Any, None),
            response=_StubH2Resp(),
            iterator=_ErtOneFrameIter(b""),
            decoder=_RobinStreamDecoder(
                "cmpl-r2", 0, "gemini:gemini-4-argon", run=run_r2
            ),
            run=run_r2,
        )
        _ROBIN_ACTIVE_RUNS[run_r1.run_id] = run_r1
        _ROBIN_ACTIVE_RUNS[run_r2.run_id] = run_r2
        _relay_bind_active_run(run_r1, actor_r1)
        _relay_bind_active_run(run_r2, actor_r2)
        try:
            assert _RELAY_PQ_WAIT_SECONDS >= 1.0
            orig_relay_pq_wait = _ve_get_global("_RELAY_PQ_WAIT_SECONDS")
            _ve_patch_global("_RELAY_PQ_WAIT_SECONDS", 0.15)

            async def _delayed_announce() -> None:
                await asyncio.sleep(0.03)
                _relay_record_pq_announcement(run_r1.run_id, tool_name="read")

            ann_task = asyncio.create_task(_delayed_announce())
            try:
                hit_run, hit_actor, routed_by = await _relay_resolve_target(
                    "read", {"file_path": "test.pdf"}, "", None
                )
            finally:
                _ve_patch_global("_RELAY_PQ_WAIT_SECONDS", orig_relay_pq_wait)
                if not ann_task.done():
                    ann_task.cancel()
                try:
                    await ann_task
                except asyncio.CancelledError:
                    pass
            assert hit_run is run_r1 and hit_actor is actor_r1
            assert routed_by == "pq_tool_name"

            # Dual concurrent announcement on both sessions must fail closed as `ambiguous`.
            _relay_record_pq_announcement(run_r1.run_id, tool_name="read")
            _relay_record_pq_announcement(run_r2.run_id, tool_name="read")
            amb_run, amb_actor, amb_reason = await _relay_resolve_target(
                "read", {"file_path": "test.pdf"}, "", None
            )
            assert amb_run is None and amb_actor is None
            assert amb_reason == "ambiguous"
        finally:
            _relay_clear_active_run(run_r1)
            _relay_clear_active_run(run_r2)
            _ROBIN_ACTIVE_RUNS.pop(run_r1.run_id, None)
            _ROBIN_ACTIVE_RUNS.pop(run_r2.run_id, None)

        # ---- Group 4: Bounded production timeouts & release guarantees (zero global mutation) ----
        class _HangSession:
            def __init__(self) -> None:
                self.released: list[bool] = []

            async def post(
                self, url: str, data: Any = None, headers: Any = None
            ) -> Any:
                parent = self

                class _HangResp:
                    status = 200

                    def __init__(self) -> None:
                        self.headers: dict[str, str] = {}

                    async def read(self) -> bytes:
                        await asyncio.Event().wait()
                        return b""

                    def release(self) -> None:
                        parent.released.append(True)

                return _HangResp()

        # 4.1: `_robin_reconcile_via_list_turns` & `_robin_resolve_response_id_via_list_turns`
        hang_sess = _HangSession()
        run_4 = _RobinRunState(
            run_id="run_selftest_4_bounds",
            session_key="boot_selftest_4",
            client_session_id="boot_selftest_4",
            principal_id="p_selftest",
            execution_state="RUNNING",
            attachment_state="STREAMING",
            conversation_id="c_selftest_4",
            request_id="r_selftest_4",
        )
        dec_4 = _RobinStreamDecoder("cmpl-4", 0, "gemini:gemini-4-argon", run=run_4)
        t0 = time.monotonic()
        rec_4 = await _robin_reconcile_via_list_turns(
            cast(Any, hang_sess),
            "tok_4",
            "c_selftest_4",
            "r_selftest_4",
            dec_4,
            timeout_s=0.05,
        )
        assert rec_4 == []
        assert (time.monotonic() - t0) < 0.8
        assert len(hang_sess.released) == 1

        t1 = time.monotonic()
        rc_4 = await _robin_resolve_response_id_via_list_turns(
            cast(Any, hang_sess),
            "tok_4",
            "c_selftest_4",
            "r_selftest_4",
            timeout_s=0.05,
        )
        assert rc_4 == ""
        assert (time.monotonic() - t1) < 0.8
        assert len(hang_sess.released) == 2

        # 4.2: `_robin_post_http2_grpc` with hanging mux.open_stream -> synthetic 504 within timeout
        class _HangMux:
            closed = False

            async def open_stream(
                self,
                path: str,
                headers: Any,
                payload: bytes,
                *,
                end_stream: bool = True,
            ) -> Any:
                await asyncio.Event().wait()

        t2 = time.monotonic()
        h2_resp = await _robin_post_http2_grpc(
            "https://example.invalid/v1/test",
            {},
            b"",
            mux=cast(Any, _HangMux()),
            timeout_s=0.05,
        )
        assert h2_resp.status == 504
        assert (time.monotonic() - t2) < 0.8

        # 4.3: `_rollover_pq_stream` & `_rollover_ert_stream` bounded timeout
        actor_4 = _RobinRunActor(
            session_id="s_selftest_4",
            session_key="boot_selftest_4",
            boot_key="boot_selftest_4",
            full_key="",
            http_session=cast(Any, hang_sess),
            response=_StubH2Resp(),
            iterator=_ErtOneFrameIter(b""),
            decoder=dec_4,
            run=run_4,
            conversation_id="c_selftest_4",
            request_id="r_selftest_4",
            access_token="tok_4",
        )
        dec_4.conversation_id = "c_selftest_4"
        dec_4.request_id = "r_selftest_4"
        cast(Any, actor_4.response)._mux = _HangMux()
        t3 = time.monotonic()
        assert await actor_4._rollover_pq_stream(timeout_s=0.05) is False
        assert (time.monotonic() - t3) < 0.8

        t4 = time.monotonic()
        actor_4.http_session = cast(Any, object())
        assert await actor_4._rollover_ert_stream(timeout_s=0.05) is False
        assert (time.monotonic() - t4) < 0.8

        # 4.4: `_relay_call_on_actor` bounded timeout (same-loop)
        async def _hang_coro() -> None:
            await asyncio.Event().wait()

        timed_out_actor_call = False
        t5 = time.monotonic()
        try:
            await _relay_call_on_actor(actor_4, _hang_coro(), timeout_s=0.05)
        except asyncio.TimeoutError:
            timed_out_actor_call = True
        assert timed_out_actor_call is True
        assert (time.monotonic() - t5) < 0.8

        # 4.5: `_relay_mcp_tools_call` with `client_native_bg=True` + parked actor:
        # single bounded wait, NO `_relay_try_background`, `attachment_state` stays `TOOL_HANDOFF`,
        # waiter dropped, and late `role:tool` is idempotently absorbed.
        native_bg_tools = [
            {
                "type": "function",
                "function": {
                    "name": "bash",
                    "parameters": {
                        "type": "object",
                        "properties": {"command": {"type": "string"}},
                    },
                },
            },
            {
                "type": "function",
                "function": {
                    "name": "job_output",
                    "parameters": {
                        "type": "object",
                        "properties": {"job_id": {"type": "string"}},
                    },
                },
            },
        ]
        run_4b = _RobinRunState(
            run_id="run_selftest_4b_parked",
            session_key="boot_selftest_4b",
            client_session_id="boot_selftest_4b",
            principal_id="p_selftest",
            execution_state="WAITING_TOOLS",
            attachment_state="TOOL_HANDOFF",
            dsh_tools=native_bg_tools,
        )
        dec_4b = _RobinStreamDecoder("cmpl-4b", 0, "gemini:gemini-4-argon", run=run_4b)
        actor_4b = _RobinRunActor(
            session_id="s_selftest_4b",
            session_key="boot_selftest_4b",
            boot_key="boot_selftest_4b",
            full_key="",
            http_session=cast(Any, None),
            response=_StubH2Resp(),
            iterator=_ErtOneFrameIter(b""),
            decoder=dec_4b,
            run=run_4b,
            _relay_tool_wait_max_seconds=0.08,
        )
        try_bg_called = False

        async def _spy_try_bg(inv: _RobinToolInvocation) -> dict[str, Any] | None:
            nonlocal try_bg_called
            _ = inv
            try_bg_called = True
            return None

        cast(Any, actor_4b)._relay_try_background = _spy_try_bg
        _ROBIN_ACTIVE_RUNS[run_4b.run_id] = run_4b
        _relay_bind_active_run(run_4b, actor_4b)
        try:
            t6 = time.monotonic()
            st_4b, _, body_4b = await _relay_mcp_tools_call(
                "bash",
                {"command": "sleep 1"},
                "rpc_selftest_4b",
                http_id="h_selftest_4b",
                connection_id="ws_selftest_4b",
                abort_evt=None,
            )
            elapsed_4b = time.monotonic() - t6
            assert st_4b == 200
            assert elapsed_4b < 0.8
            assert try_bg_called is False
            parsed_4b = json.loads(body_4b.decode("utf-8"))
            assert parsed_4b["result"]["isError"] is True
            inner_4b = json.loads(parsed_4b["result"]["content"][0]["text"])
            assert inner_4b["status"] == "timeout"
            # Parked attachment_state must NOT be forced to STREAMING.
            assert run_4b.attachment_state == "TOOL_HANDOFF"
            # Late `role:tool` for the timed-out job_id must be idempotently absorbed.
            timed_out_ids = list(run_4b.tool_ledger.by_public_id.keys())
            assert len(timed_out_ids) == 1
            late_status = await actor_4b.submit_tool_results(
                [
                    {
                        "role": "tool",
                        "tool_call_id": timed_out_ids[0],
                        "name": "bash",
                        "content": "late output after timeout",
                    }
                ]
            )
            assert late_status == "ok"

            # 4.6: `command_status` `dispatched` branch bounded by WaitDurationSeconds / max_tool_wait
            bg_inv = _RobinToolInvocation(
                invocation_id="inv_selftest_bg_4c",
                run_id=run_4b.run_id,
                public_tool_call_id="call_selftest_bg_4c",
                wire_call_id="",
                wire_call_id_present=False,
                orig_call_name="bash",
                dsh_tool_name="bash",
                orig_args={"command": "sleep 1"},
                adapted_args={"command": "sleep 1"},
                source="relay",
                status="BACKGROUNDED",
                bg_command_id="CMD_SELFTEST_4C",
                bg_job_id="job_selftest_4c",
            )
            run_4b.tool_ledger.invocations[bg_inv.invocation_id] = bg_inv
            run_4b.tool_ledger.by_public_id["call_selftest_bg_4c"] = bg_inv
            t7 = time.monotonic()
            st_4c, _, body_4c = await _relay_mcp_tools_call(
                "command_status",
                {"CommandId": "CMD_SELFTEST_4C", "WaitDurationSeconds": 0},
                "rpc_selftest_4c",
                http_id="h_selftest_4c",
                connection_id="ws_selftest_4c",
                abort_evt=None,
            )
            assert st_4c == 200
            assert (time.monotonic() - t7) < 0.8
            parsed_4c = json.loads(body_4c.decode("utf-8"))
            assert "result" in parsed_4c
            # Timed-out dispatched `command_status` poll must clear pending_tool_calls
            # without overwriting parked `TOOL_HANDOFF`.
            assert dec_4b.pending_tool_calls == []
            assert actor_4b.pending_tool_calls == []
            assert run_4b.attachment_state == "TOOL_HANDOFF"

            # When `_relay_release_carrier` itself times out, MCP result must set isError=True.
            orig_release_carrier = actor_4b._relay_release_carrier

            async def _hang_release_carrier(
                job_id: str, *, build_snapshot: bool = False
            ) -> dict[str, Any] | None:
                _ = (job_id, build_snapshot)
                await asyncio.Event().wait()
                return None

            cast(Any, actor_4b)._relay_release_carrier = _hang_release_carrier
            cast(Any, actor_4b)._relay_actor_cleanup_timeout_seconds = 0.05
            try:
                t7b = time.monotonic()
                st_4d, _, body_4d = await _relay_mcp_tools_call(
                    "command_status",
                    {"CommandId": "CMD_SELFTEST_4C", "WaitDurationSeconds": 0},
                    "rpc_selftest_4d",
                    http_id="h_selftest_4d",
                    connection_id="ws_selftest_4d",
                    abort_evt=None,
                )
                assert st_4d == 200
                assert (time.monotonic() - t7b) < 0.8
                parsed_4d = json.loads(body_4d.decode("utf-8"))
                assert parsed_4d["result"]["isError"] is True
                inner_4d = json.loads(parsed_4d["result"]["content"][0]["text"])
                assert inner_4d["status"] == "timeout"
            finally:
                cast(Any, actor_4b)._relay_release_carrier = orig_release_carrier
                cast(Any, actor_4b)._relay_actor_cleanup_timeout_seconds = None
        finally:
            _relay_clear_active_run(run_4b)
            _ROBIN_ACTIVE_RUNS.pop(run_4b.run_id, None)

        # 4.7: Non-watchdog `idle_cap` must exit cleanly (not loop forever) for both PQ & ERT drivers.
        class _HangAsyncIter:
            def __aiter__(self):
                return self

            async def __anext__(self) -> bytes:
                await asyncio.Event().wait()
                return b""

        run_4nw = _RobinRunState(
            run_id="run_selftest_4_non_watchdog",
            session_key="boot_selftest_4nw",
            client_session_id="boot_selftest_4nw",
            principal_id="p_selftest",
            execution_state="WAITING_TOOLS",
            attachment_state="STREAMING",
            conversation_id="c_selftest_4nw",
            request_id="r_selftest_4nw",
        )
        dec_4nw = _RobinStreamDecoder(
            "cmpl-4nw", 0, "gemini:gemini-4-argon", run=run_4nw
        )
        actor_4nw = _RobinRunActor(
            session_id="s_selftest_4nw",
            session_key="boot_selftest_4nw",
            boot_key="boot_selftest_4nw",
            full_key="",
            http_session=cast(Any, None),
            response=object(),
            iterator=_HangAsyncIter(),
            decoder=dec_4nw,
            run=run_4nw,
            ert_response=object(),
            ert_iterator=_HangAsyncIter(),
            _non_watchdog_idle_timeout_seconds=0.05,
        )
        t8 = time.monotonic()
        await asyncio.wait_for(actor_4nw._pq_driver_loop(), timeout=1.0)
        assert (time.monotonic() - t8) < 0.8
        pq_ev_kinds: list[tuple[str, Any]] = []
        while not actor_4nw.mux_queue.empty():
            pq_ev_kinds.append(actor_4nw.mux_queue.get_nowait())
        assert any(
            k == "pq_err" and isinstance(v, asyncio.TimeoutError)
            for k, v in pq_ev_kinds
        )
        assert any(k == "pq_eof" for k, _ in pq_ev_kinds)

        t9 = time.monotonic()
        await asyncio.wait_for(
            actor_4nw._ert_driver_loop(actor_4nw.ert_iterator), timeout=1.0
        )
        assert (time.monotonic() - t9) < 0.8

        # 4.8: `_relay_is_run_live` must reject zombie runs (`cancellation_state != NONE` or `finalization_state == CLOSED`).
        fuse_dsh_tools = [
            {
                "type": "function",
                "function": {"name": "read", "parameters": {"type": "object"}},
            },
            {
                "type": "function",
                "function": {"name": "bash", "parameters": {"type": "object"}},
            },
        ]
        run_4z = _RobinRunState(
            run_id="run_selftest_4_zombie",
            session_key="boot_selftest_4z",
            client_session_id="boot_selftest_4z",
            principal_id="p_selftest",
            execution_state="RUNNING",
            attachment_state="STREAMING",
            dsh_tools=fuse_dsh_tools,
        )
        _ROBIN_ACTIVE_RUNS[run_4z.run_id] = run_4z
        try:
            assert _relay_is_run_live(run_4z) is True
            run_4z.cancellation_state = "REQUESTED"
            assert _relay_is_run_live(run_4z) is False
            run_4z.cancellation_state = "NONE"
            run_4z.finalization_state = "CLOSED"
            assert _relay_is_run_live(run_4z) is False
            run_4z.finalization_state = "OPEN"
            assert _relay_is_run_live(run_4z) is True
        finally:
            _ROBIN_ACTIVE_RUNS.pop(run_4z.run_id, None)

        # 4.9: `_relay_clear_active_run` must wake `_relay_resolve_target` wait loop and converge to `single_active`.
        run_4w1 = _RobinRunState(
            run_id="run_selftest_4_wake_1",
            session_key="boot_selftest_4w1",
            client_session_id="boot_selftest_4w1",
            principal_id="p_selftest",
            execution_state="RUNNING",
            attachment_state="STREAMING",
            dsh_tools=fuse_dsh_tools,
        )
        run_4w2 = _RobinRunState(
            run_id="run_selftest_4_wake_2",
            session_key="boot_selftest_4w2",
            client_session_id="boot_selftest_4w2",
            principal_id="p_selftest",
            execution_state="RUNNING",
            attachment_state="STREAMING",
            dsh_tools=fuse_dsh_tools,
        )
        dec_4w1 = _RobinStreamDecoder(
            "cmpl-4w1", 0, "gemini:gemini-4-argon", run=run_4w1
        )
        dec_4w2 = _RobinStreamDecoder(
            "cmpl-4w2", 0, "gemini:gemini-4-argon", run=run_4w2
        )
        actor_4w1 = _RobinRunActor(
            session_id="s_4w1",
            session_key="boot_selftest_4w1",
            boot_key="boot_selftest_4w1",
            full_key="",
            http_session=cast(Any, None),
            response=object(),
            iterator=None,
            decoder=dec_4w1,
            run=run_4w1,
        )
        actor_4w2 = _RobinRunActor(
            session_id="s_4w2",
            session_key="boot_selftest_4w2",
            boot_key="boot_selftest_4w2",
            full_key="",
            http_session=cast(Any, None),
            response=object(),
            iterator=None,
            decoder=dec_4w2,
            run=run_4w2,
        )
        _ROBIN_ACTIVE_RUNS[run_4w1.run_id] = run_4w1
        _ROBIN_ACTIVE_RUNS[run_4w2.run_id] = run_4w2
        _relay_bind_active_run(run_4w1, actor_4w1)
        _relay_bind_active_run(run_4w2, actor_4w2)
        try:

            async def _drop_second_run() -> None:
                await asyncio.sleep(0.05)
                _relay_clear_active_run(run_4w2)

            t10 = time.monotonic()
            drop_task = asyncio.create_task(_drop_second_run())
            got_r, got_a, got_by = await _relay_resolve_target("read", {}, "", None)
            await drop_task
            assert got_r is run_4w1
            assert got_a is actor_4w1
            assert got_by == "single_active"
            assert (time.monotonic() - t10) < 0.5

            # 4.9b: when `had_named_owner=True` and all named owners exit leaving only an unrelated run,
            # wait loop must return `none` instead of mis-routing via `single_active`.
            run_4w3 = _RobinRunState(
                run_id="run_selftest_4_wake_3",
                session_key="boot_selftest_4w3",
                client_session_id="boot_selftest_4w3",
                principal_id="p_selftest",
                execution_state="RUNNING",
                attachment_state="STREAMING",
                dsh_tools=[
                    {
                        "type": "function",
                        "function": {
                            "name": "write",
                            "description": "write file",
                            "parameters": {"type": "object", "properties": {}},
                        },
                    }
                ],
            )
            dec_4w3 = _RobinStreamDecoder(
                "cmpl-4w3", 0, "gemini:gemini-4-argon", run=run_4w3
            )
            actor_4w3 = _RobinRunActor(
                session_id="s_4w3",
                session_key="boot_selftest_4w3",
                boot_key="boot_selftest_4w3",
                full_key="",
                http_session=cast(Any, None),
                response=object(),
                iterator=None,
                decoder=dec_4w3,
                run=run_4w3,
            )
            _ROBIN_ACTIVE_RUNS[run_4w2.run_id] = run_4w2
            _ROBIN_ACTIVE_RUNS[run_4w3.run_id] = run_4w3
            _relay_bind_active_run(run_4w2, actor_4w2)
            _relay_bind_active_run(run_4w3, actor_4w3)
            try:

                async def _drop_named_owners() -> None:
                    await asyncio.sleep(0.03)
                    _relay_clear_active_run(run_4w1)
                    _relay_clear_active_run(run_4w2)

                t_no = time.monotonic()
                drop_named_task = asyncio.create_task(_drop_named_owners())
                nr, na, nby = await _relay_resolve_target("read", {}, "", None)
                await drop_named_task
                assert nr is None and na is None and nby == "none"
                assert (time.monotonic() - t_no) < 0.5
            finally:
                _relay_clear_active_run(run_4w3)
                _ROBIN_ACTIVE_RUNS.pop(run_4w3.run_id, None)

            # 4.9c: explicit `wire_call_id` must never downgrade to `single_active` / `unique_tool_owner`
            # inside the wait loop when another run exits.
            _ROBIN_ACTIVE_RUNS[run_4w1.run_id] = run_4w1
            _ROBIN_ACTIVE_RUNS[run_4w2.run_id] = run_4w2
            _relay_bind_active_run(run_4w1, actor_4w1)
            _relay_bind_active_run(run_4w2, actor_4w2)
            wire_abort_evt = asyncio.Event()

            async def _drop_then_abort() -> None:
                await asyncio.sleep(0.03)
                _relay_clear_active_run(run_4w2)
                await asyncio.sleep(0.05)
                wire_abort_evt.set()

            wire_task = asyncio.create_task(_drop_then_abort())
            wr, wa, wby = await _relay_resolve_target(
                "read", {}, "call_wire_exited_run", wire_abort_evt
            )
            await wire_task
            assert wr is None and wa is None and wby == "aborted"
        finally:
            _relay_clear_active_run(run_4w1)
            _relay_clear_active_run(run_4w2)
            _ROBIN_ACTIVE_RUNS.pop(run_4w1.run_id, None)
            _ROBIN_ACTIVE_RUNS.pop(run_4w2.run_id, None)

        # 4.10: `_relay_call_on_actor` on a closed loop (or TOCTOU closing race) must raise `TimeoutError`,
        # close coro, and leak no waiters.
        closed_loop = asyncio.new_event_loop()
        closed_loop.close()
        run_4cl = _RobinRunState(
            run_id="run_selftest_4_closed_loop",
            session_key="boot_selftest_4cl",
            client_session_id="boot_selftest_4cl",
            principal_id="p_selftest",
            execution_state="RUNNING",
            attachment_state="STREAMING",
            dsh_tools=fuse_dsh_tools,
        )
        dec_4cl = _RobinStreamDecoder(
            "cmpl-4cl", 0, "gemini:gemini-4-argon", run=run_4cl
        )
        actor_4cl = _RobinRunActor(
            session_id="s_4cl",
            session_key="boot_selftest_4cl",
            boot_key="boot_selftest_4cl",
            full_key="",
            http_session=cast(Any, None),
            response=object(),
            iterator=None,
            decoder=dec_4cl,
            run=run_4cl,
            loop=closed_loop,
        )

        async def _never_run() -> str:
            return "unreachable"

        raised_closed_timeout = False
        try:
            await _relay_call_on_actor(actor_4cl, _never_run(), timeout_s=0.1)
        except asyncio.TimeoutError:
            raised_closed_timeout = True
        assert raised_closed_timeout is True

        class _ClosingRaceLoop:
            def is_closed(self) -> bool:
                return False

            def call_soon_threadsafe(self, *_args: Any, **_kwargs: Any) -> Any:
                raise RuntimeError("Event loop is closed")

        actor_4cl.loop = cast(Any, _ClosingRaceLoop())
        race_coro = _never_run()
        raised_race_timeout = False
        try:
            await _relay_call_on_actor(actor_4cl, race_coro, timeout_s=0.1)
        except asyncio.TimeoutError:
            raised_race_timeout = True
        assert raised_race_timeout is True
        assert race_coro.cr_frame is None

        _ROBIN_ACTIVE_RUNS[run_4cl.run_id] = run_4cl
        _relay_bind_active_run(run_4cl, actor_4cl)
        try:
            st_4cl, _, body_4cl = await _relay_mcp_tools_call(
                "read",
                {"file_path": "/w/workspace/test.txt"},
                "rpc_selftest_4cl",
                http_id="h_selftest_4cl",
                connection_id="ws_selftest_4cl",
                abort_evt=None,
            )
            assert st_4cl == 200
            parsed_4cl = json.loads(body_4cl.decode("utf-8"))
            assert parsed_4cl["result"]["isError"] is True
            assert not _m_ve_gemini_robin_relay_client._RELAY_HTTP_WAITERS
        finally:
            _relay_clear_active_run(run_4cl)
            _ROBIN_ACTIVE_RUNS.pop(run_4cl.run_id, None)

        # 4.11: `feed_pq_frame` must announce new MCP tool items appended on subsequent frames of the same `state_seq`.
        run_4pq = _RobinRunState(
            run_id="run_selftest_4_same_seq",
            session_key="boot_selftest_4pq",
            client_session_id="boot_selftest_4pq",
            principal_id="p_selftest",
            execution_state="RUNNING",
            attachment_state="STREAMING",
            dsh_tools=fuse_dsh_tools,
        )
        dec_4pq = _RobinStreamDecoder(
            "cmpl-4pq", 0, "gemini:gemini-4-argon", run=run_4pq
        )

        def _make_live_tool_frame(tools_spec: list[tuple[str, str]]) -> bytes:
            item_chunks = []
            for ns, tname in tools_spec:
                name_msg = _pb_bytes_field(1, ns.encode("utf-8")) + _pb_bytes_field(
                    2, tname.encode("utf-8")
                )
                d_msg = _pb_bytes_field(1, name_msg)
                t_msg = (
                    _pb_bytes_field(1, f"Calling {tname}".encode("utf-8"))
                    + _pb_varint_field(4, 1)
                    + _pb_bytes_field(8, d_msg)
                )
                item_chunks.append(_pb_bytes_field(1, t_msg))
            s13 = b"".join(item_chunks)
            live_s = _pb_varint_field(1, 1) + _pb_bytes_field(13, s13)
            f1003_1 = _pb_bytes_field(6, live_s)
            f1003 = _pb_bytes_field(1, f1003_1)
            return _pb_bytes_field(1003, f1003)

        try:
            dec_4pq.feed_pq_frame(
                _make_live_tool_frame([("custom_mcp__selftest", "read")])
            )
            claimed_1 = _relay_claim_pq_announcement("read", "", {run_4pq.run_id})
            assert claimed_1 == (run_4pq.run_id, "pq_tool_name")
            dec_4pq.feed_pq_frame(
                _make_live_tool_frame(
                    [
                        ("custom_mcp__selftest", "read"),
                        ("custom_mcp__selftest", "bash"),
                    ]
                )
            )
            claimed_2 = _relay_claim_pq_announcement("bash", "", {run_4pq.run_id})
            assert claimed_2 == (run_4pq.run_id, "pq_tool_name")
        finally:
            _relay_clear_active_run(run_4pq)

        # 4.12: `_serve_http_request` must attribute unrouted logs to "relay", not an unrelated live session.
        run_4log = _RobinRunState(
            run_id="run_selftest_4_log_iso",
            session_key="boot_selftest_4log",
            client_session_id="boot_selftest_4log",
            principal_id="p_selftest",
            execution_state="RUNNING",
            attachment_state="STREAMING",
            dsh_tools=fuse_dsh_tools,
        )
        dec_4log = _RobinStreamDecoder(
            "cmpl-4log", 0, "gemini:gemini-4-argon", run=run_4log
        )
        actor_4log = _RobinRunActor(
            session_id="s_4log",
            session_key="boot_selftest_4log",
            boot_key="boot_selftest_4log",
            full_key="",
            http_session=cast(Any, None),
            response=object(),
            iterator=None,
            decoder=dec_4log,
            run=run_4log,
        )
        _ROBIN_ACTIVE_RUNS[run_4log.run_id] = run_4log
        _relay_bind_active_run(run_4log, actor_4log)
        captured_log_sids: list[str] = []
        orig_debug_log = _ve_get_global("_gemini_debug_log_event")

        def _capture_debug_log(
            sid: str, event: str, payload: dict[str, Any] | None = None
        ) -> None:
            if event == "relay_http_aborted":
                captured_log_sids.append(sid)
            return orig_debug_log(sid, event, payload)

        _ve_patch_global("_gemini_debug_log_event", _capture_debug_log)
        try:
            relay_client_4log = _VoiceEdgeRelayClient()
            await relay_client_4log._serve_http_request(
                {
                    "http_id": "h_selftest_4log",
                    "method": "GET",
                    "path": "/mcp",
                    "headers": {},
                    "body_b64": "",
                },
                origin_ws=None,
            )
            assert captured_log_sids == ["relay"]
        finally:
            _ve_patch_global("_gemini_debug_log_event", orig_debug_log)
            _relay_clear_active_run(run_4log)
            _ROBIN_ACTIVE_RUNS.pop(run_4log.run_id, None)

        # 4.13: `_ensure_fresh_access_token` must degrade within its built-in timeout when refresher hangs.
        async def _hang_refresher(
            http_session: Any, cred: Any, *, force_refresh: bool = False
        ) -> str:
            _ = (http_session, cred, force_refresh)
            await asyncio.Event().wait()
            return "never"

        run_4tok = _RobinRunState(
            run_id="run_selftest_4_tok_timeout",
            session_key="boot_selftest_4tok",
            client_session_id="boot_selftest_4tok",
            principal_id="p_selftest",
            execution_state="RUNNING",
            attachment_state="STREAMING",
        )
        dec_4tok = _RobinStreamDecoder(
            "cmpl-4tok", 0, "gemini:gemini-4-argon", run=run_4tok
        )
        actor_4tok = _RobinRunActor(
            session_id="s_4tok",
            session_key="boot_selftest_4tok",
            boot_key="boot_selftest_4tok",
            full_key="",
            http_session=cast(Any, None),
            response=object(),
            iterator=None,
            decoder=dec_4tok,
            run=run_4tok,
            access_token="tok_selftest_initial",
            credential=object(),
            token_refresher=_hang_refresher,
            _token_refresh_timeout_seconds=0.05,
        )
        t11 = time.monotonic()
        got_tok = await actor_4tok._ensure_fresh_access_token(force=True)
        assert got_tok == "tok_selftest_initial"
        assert (time.monotonic() - t11) < 0.5

    asyncio.run(_run_group_3c_and_4())


@selftest(domain="gemini.robin", inline=True)
def test_robin_protocol_alignment_contract() -> None:
    """Group 1 contract: protocol headers, gzip framing, capabilities, locale, LCT f7, and ERT invariance."""
    import gzip

    assert GEMINI_ROBIN_GRPC_USER_AGENT == "JanusMacOS grpc-swift grpc-objc"
    assert _ROBIN_DEFAULT_LOCALE == "en"
    assert len(GEMINI_ROBIN_CLIENT_CAPABILITIES) == 194
    assert len(set(GEMINI_ROBIN_CLIENT_CAPABILITIES)) == 194
    assert 726 not in GEMINI_ROBIN_CLIENT_CAPABILITIES
    for cap in (
        123,
        376,
        633,
        697,
        716,
        760,
        792,
        800,
        810,
        822,
        843,
        863,
        864,
        865,
        866,
        875,
        896,
        901,
        921,
        962,
        967,
        972,
        974,
        999,
    ):
        assert cap in GEMINI_ROBIN_CLIENT_CAPABILITIES

    assert len(_ROBIN_DEFAULT_EXT_EXPERIMENTS_IDS) == 147
    assert len(set(_ROBIN_DEFAULT_EXT_EXPERIMENTS_IDS)) == 86
    raw_ext = _robin_encode_default_ext_experiments_bytes()
    assert len(raw_ext) == 278

    old_ext_env = os.environ.get("GEMINI_ROBIN_EXT_EXPERIMENTS_B64")
    try:
        os.environ.pop("GEMINI_ROBIN_EXT_EXPERIMENTS_B64", None)
        default_b64 = _robin_ext_experiments_header_b64()
        assert base64.b64decode(default_b64) == raw_ext
        hdr_default = _robin_apply_standard_grpc_headers({}, compressed=True)
        assert hdr_default["grpc-encoding"] == "gzip"
        assert hdr_default["x-goog-ext-202964622-bin"] == default_b64

        os.environ["GEMINI_ROBIN_EXT_EXPERIMENTS_B64"] = "off"
        assert _robin_ext_experiments_header_b64() == ""
        hdr_off = _robin_apply_standard_grpc_headers({}, compressed=True)
        assert hdr_off["grpc-encoding"] == "gzip"
        assert "x-goog-ext-202964622-bin" not in hdr_off

        os.environ["GEMINI_ROBIN_EXT_EXPERIMENTS_B64"] = "AQID"
        assert _robin_ext_experiments_header_b64() == "AQID"
    finally:
        if old_ext_env is None:
            os.environ.pop("GEMINI_ROBIN_EXT_EXPERIMENTS_B64", None)
        else:
            os.environ["GEMINI_ROBIN_EXT_EXPERIMENTS_B64"] = old_ext_env

    async def _run_mux_check() -> None:
        sent_headers_log: list[list[tuple[str, str]]] = []
        sent_data_log: list[bytes] = []

        class _FakeH2Conn:
            def __init__(self) -> None:
                self._next_id = 1
                self.max_outbound_frame_size = 16384

            def get_next_available_stream_id(self) -> int:
                sid = self._next_id
                self._next_id += 2
                return sid

            def send_headers(
                self,
                stream_id: int,
                headers: list[tuple[str, str]],
                end_stream: bool = False,
            ) -> None:
                _ = (stream_id, end_stream)
                sent_headers_log.append(list(headers))

            def send_data(
                self, stream_id: int, data: bytes, end_stream: bool = False
            ) -> None:
                _ = (stream_id, end_stream)
                sent_data_log.append(bytes(data))

            def local_flow_control_window(self, stream_id: int) -> int:
                _ = stream_id
                return 65535

            def data_to_send(self) -> bytes:
                return b""

        class _FakeReader:
            def __init__(self) -> None:
                self._done = asyncio.Event()

            async def read(self, n: int = 65536) -> bytes:
                _ = n
                await self._done.wait()
                return b""

        class _FakeWriter:
            def __init__(self, reader: _FakeReader) -> None:
                self._reader = reader

            def write(self, data: bytes) -> None:
                _ = data

            async def drain(self) -> None:
                return None

            def is_closing(self) -> bool:
                return self._reader._done.is_set()

            def close(self) -> None:
                self._reader._done.set()

        fake_reader = _FakeReader()
        mux = _RobinHTTP2Mux(
            "robinfrontend-pa.googleapis.com",
            cast(Any, fake_reader),
            cast(Any, _FakeWriter(fake_reader)),
            cast(Any, _FakeH2Conn()),
        )

        async def _fake_flush() -> None:
            for st in list(mux.streams.values()):
                if st.headers_ready is not None and not st.headers_ready.done():
                    st.status = 200
                    st.headers["grpc-status"] = "0"
                    st.ended = True
                    st.headers_ready.set_result(True)

        cast(Any, mux)._flush_locked = _fake_flush
        hdrs = _robin_apply_standard_grpc_headers(
            {
                "Authorization": "Bearer tok_selftest",
                "Content-Type": "application/grpc",
                "TE": "trailers",
                "grpc-accept-encoding": "identity,deflate,gzip",
                "User-Agent": GEMINI_ROBIN_GRPC_USER_AGENT,
                "x-ios-bundle-identifier": "com.google.GeminiMacOS",
                "accept-language": "en",
            },
            compressed=True,
        )
        wire = _robin_pack_grpc_frames([b"\x0a\x02hi"], compress=True)
        resp = await mux.open_stream(
            "/assistant.mobile.robin.RobinService/ProcessQuery",
            hdrs,
            wire,
            end_stream=True,
        )
        assert resp.status == 200
        hmap = dict(sent_headers_log[0])
        assert hmap["user-agent"] == "JanusMacOS grpc-swift grpc-objc"
        assert hmap["grpc-encoding"] == "gzip"
        ext_bytes = base64.b64decode(hmap["x-goog-ext-202964622-bin"])
        assert len(ext_bytes) == 278
        top_f = {fno: val for fno, _, val in _pb_iter_fields(ext_bytes)}
        inner_f = {fno: val for fno, _, val in _pb_iter_fields(bytes(top_f[1]))}
        assert int(inner_f[1]) == 3
        packed_varints = bytes(inner_f[2])
        decoded_ids: list[int] = []
        pos = 0
        while pos < len(packed_varints):
            v = 0
            sh = 0
            while True:
                b = packed_varints[pos]
                pos += 1
                v |= (b & 0x7F) << sh
                if not (b & 0x80):
                    break
                sh += 7
            decoded_ids.append(v)
        assert tuple(decoded_ids) == _ROBIN_DEFAULT_EXT_EXPERIMENTS_IDS
        assert sent_data_log and sent_data_log[0][0] == 1
        assert gzip.decompress(sent_data_log[0][5:]) == b"\x0a\x02hi"
        fake_reader._done.set()
        if mux._reader_task is not None:
            await mux._reader_task

    asyncio.run(_run_mux_check())

    def _extract_meta_locale_and_caps(meta_bytes: bytes) -> tuple[str, list[int]]:
        mf = {fno: val for fno, _, val in _pb_iter_fields(meta_bytes)}
        loc = bytes(mf[7]).decode("utf-8")
        cf = {fno: val for fno, _, val in _pb_iter_fields(bytes(mf[6]))}
        packed = bytes(cf[2])
        caps: list[int] = []
        pos = 0
        while pos < len(packed):
            v = 0
            sh = 0
            while True:
                b = packed[pos]
                pos += 1
                v |= (b & 0x7F) << sh
                if not (b & 0x80):
                    break
                sh += 7
            caps.append(v)
        return loc, caps

    pq_frames = _robin_build_process_query_frames(
        "hello",
        device_id="00000000-0000-4000-8000-000000000001",
        mode_category=GEMINI_ROBIN_MODE_CATEGORY_COMPLEX_TASK,
    )
    pq_packed = _robin_pack_grpc_frames(pq_frames, compress=True)
    assert pq_packed[0] == 1
    pq_unpacked = _robin_unpack_grpc_frames(bytearray(pq_packed))
    pq_init = {fno: val for fno, _, val in _pb_iter_fields(pq_unpacked[0])}[1000]
    pq_init_f = {fno: val for fno, _, val in _pb_iter_fields(bytes(pq_init))}
    pq_loc, pq_caps = _extract_meta_locale_and_caps(bytes(pq_init_f[1]))
    assert pq_loc == "en"
    assert len(pq_caps) == 194 and len(set(pq_caps)) == 194 and 726 not in pq_caps
    cgr_f = {
        fno: val
        for fno, _, val in _pb_iter_fields(
            bytes(
                {fno: val for fno, _, val in _pb_iter_fields(bytes(pq_init_f[1001]))}[1]
            )
        )
    }
    assert int(cgr_f[47]) == GEMINI_ROBIN_MODE_CATEGORY_COMPLEX_TASK
    assert 51 in cgr_f

    resume_frames = _robin_build_resume_turn_frames("c_test_01", "r_test_01")
    res_init = {fno: val for fno, _, val in _pb_iter_fields(resume_frames[0])}[1000]
    res_meta = {fno: val for fno, _, val in _pb_iter_fields(bytes(res_init))}[1]
    assert _extract_meta_locale_and_caps(bytes(res_meta))[0] == "en"

    lct_pb = _robin_build_list_turns_frame("c_test_01")
    lct_f = {fno: val for fno, _, val in _pb_iter_fields(lct_pb)}
    assert _extract_meta_locale_and_caps(bytes(lct_f[6]))[0] == "en"
    assert 7 in lct_f
    lct_f7_1004 = {fno: val for fno, _, val in _pb_iter_fields(bytes(lct_f[7]))}[1004]
    lct_f7_4 = {fno: val for fno, _, val in _pb_iter_fields(bytes(lct_f7_1004))}[4]
    lct_tz = bytes(
        {fno: val for fno, _, val in _pb_iter_fields(bytes(lct_f7_4))}[1]
    ).decode("utf-8")
    assert lct_tz == _robin_desktop_identity().time_zone

    for meta_blob in (
        {
            fno: val
            for fno, _, val in _pb_iter_fields(_robin_build_get_user_status_request())
        }[1],
        {
            fno: val
            for fno, _, val in _pb_iter_fields(
                _robin_build_register_device_request("dev_1")
            )
        }[1],
        {
            fno: val
            for fno, _, val in _pb_iter_fields(
                _robin_build_process_file_request(
                    "/contrib_service/ttl_1d/selftest_blob_0001",
                    "application/pdf",
                    "test.pdf",
                )
            )
        }[2],
        {
            fno: val
            for fno, _, val in _pb_iter_fields(
                _robin_build_report_presence_frame("c_test_01")
            )
        }[3],
        {
            fno: val
            for fno, _, val in _pb_iter_fields(
                _robin_build_abort_generation_frame("c_test_01", "r_test_01")
            )
        }[4],
        {
            fno: val
            for fno, _, val in _pb_iter_fields(
                _robin_build_list_conversations_request()
            )
        }[4],
        {
            fno: val
            for fno, _, val in _pb_iter_fields(_robin_build_list_remy_goals_request())
        }[1],
    ):
        assert _extract_meta_locale_and_caps(bytes(meta_blob))[0] == "en"

    direct_f7_text = "\nCheck loop.is_closed() in voice_edge.py"
    resp_direct_f7 = (
        _pb_bytes_field(1, "rc_test_f7_direct")
        + _pb_bytes_field(7, direct_f7_text.encode("utf-8"))
        + _pb_varint_field(19, 2)
    )
    turn_direct = _pb_bytes_field(
        1, _pb_bytes_field(1, "c_test_01") + _pb_bytes_field(2, "r_test_direct")
    ) + _pb_bytes_field(4, _pb_bytes_field(1, resp_direct_f7))
    parsed_direct = _robin_parse_conversation_turns(
        _robin_pack_grpc_frames([_pb_bytes_field(1, turn_direct)], compress=True)
    )
    assert len(parsed_direct) == 1
    assert parsed_direct[0]["answer_text"] == direct_f7_text
    assert parsed_direct[0]["is_completed"] is True

    nested_f7_text = "Nested shareable response"
    resp_nested_f7 = _pb_bytes_field(1, "rc_test_f7_nested") + _pb_bytes_field(
        7, _pb_bytes_field(1, nested_f7_text.encode("utf-8"))
    )
    turn_nested = _pb_bytes_field(
        1, _pb_bytes_field(1, "c_test_01") + _pb_bytes_field(2, "r_test_nested")
    ) + _pb_bytes_field(4, _pb_bytes_field(1, resp_nested_f7))
    parsed_nested = _robin_parse_conversation_turns(
        _robin_pack_grpc_frames([_pb_bytes_field(1, turn_nested)], compress=False)
    )
    assert len(parsed_nested) == 1
    assert parsed_nested[0]["answer_text"] == nested_f7_text

    ert_packed = _robin_pack_grpc_frames([b"\x08\x01"])
    assert ert_packed[0] == 0


@selftest(domain="gemini.robin", inline=True)
def test_robin_invalid_url_boundary_and_negative_matrix() -> None:
    """Group 3 contract: full boundary & negative matrix with char-by-char streaming and flush."""
    g_pfx = _ROBIN_GOOGLE_SEARCH_REDIRECT_PREFIXES[2]
    g_file_pfx = _ROBIN_GOOGLE_SEARCH_REDIRECT_PREFIXES[0]

    def _stream_all(raw: str, step: int = 1) -> str:
        proj = _RobinAnswerProjector()
        filt = _RobinActionCardFilter()
        out = ""
        for idx in range(step, len(raw) + 1, step):
            d = proj.update_snapshot(raw[:idx])
            if d:
                out += filt.feed(d)
        if len(raw) % step != 0:
            d = proj.update_snapshot(raw)
            if d:
                out += filt.feed(d)
        t = proj.flush()
        if t:
            out += filt.feed(t)
        out += filt.flush()
        return out

    cases: list[tuple[str, str]] = [
        (
            "[voice_[invalid URL]](voice_edge.py) / [Voice_[invalid URL]](voice_edge.py)",
            "[voice_edge.py](voice_edge.py) / [Voice_voice_edge.py](voice_edge.py)",
        ),
        (
            "[scripts/voice_[invalid URL]](scripts/voice_edge.py) 和 [10[invalid URL]](1024_report.md)",
            "[scripts/voice_edge.py](scripts/voice_edge.py) 和 [1024_report.md](1024_report.md)",
        ),
        (
            "[[invalid URL]:322-324](scripts/sample.sh#L322-L324) 与 [[invalid URL] (note)](scripts/sample.sh#L12)",
            "[sample.sh:322-324](scripts/sample.sh#L322-L324) 与 [sample.sh:12 (note)](scripts/sample.sh#L12)",
        ),
        (
            "[[invalid URL]](a.py)[[invalid URL]](b.py) []() [unclosed [invalid URL] 与 `[invalid URL]`",
            "[a.py](a.py)[b.py](b.py) []() [unclosed [invalid URL] 与 `[invalid URL]`",
        ),
        (
            "```python\nloop.is_closed()\napp.io()\n```\n检查 `mod.py`, `run.sh`, req.id, cfg.in",
            "```python\nloop.is_closed()\napp.io()\n```\n检查 `mod.py`, `run.sh`, req.id, cfg.in",
        ),
        (
            f"搜索 {g_pfx}python+asyncio 和 {g_pfx}foo+bar 和 {g_pfx}how+to+use+python 和 {g_pfx}compare+a/b+test 和 {g_pfx}foo.py&oq=bar 和 {g_pfx}example.com 和 {g_pfx}service.io 和 https://example.org/a",
            f"搜索 {g_pfx}python+asyncio 和 {g_pfx}foo+bar 和 {g_pfx}how+to+use+python 和 {g_pfx}compare+a/b+test 和 {g_pfx}foo.py&oq=bar 和 {g_pfx}example.com 和 {g_pfx}service.io 和 https://example.org/a",
        ),
        (
            f"位置 {g_pfx}app.io%23L5，以及 {g_pfx}scripts/run.sh%23L8。",
            "位置 app.io#L5，以及 scripts/run.sh#L8。",
        ),
        (
            f"[doc]({g_pfx}docs/my%20doc.md%23L3) 和 [f]({g_file_pfx}w/workspace/my%20file.txt)",
            "[doc](<docs/my doc.md#L3>) 和 [f](</w/workspace/my file.txt>)",
        ),
        (
            f"[my [invalid URL]](<{g_pfx}scripts/my+file.md%23L12>) 与 [my file.md](<{g_pfx}scripts/my+file.md%23L12>) 及 [my file.md]({g_pfx}scripts/my+file.md%23L12) 和 [f]({g_file_pfx}w/workspace/my+file.txt)",
            "[my file.md:12](<scripts/my file.md#L12>) 与 [my file.md](<scripts/my file.md#L12>) 及 [my file.md](<scripts/my file.md#L12>) 和 [f](</w/workspace/my file.txt>)",
        ),
        (
            f"中文路径：{g_pfx}文档/测试.md「完成」",
            "中文路径：文档/测试.md「完成」",
        ),
    ]

    for raw, exp in cases:
        full_out, _ = _robin_strip_action_card_markers(raw)
        assert full_out == exp, f"full mismatch: {full_out!r} != {exp!r}"
        for step in (1, 3, 7):
            s_out = _stream_all(raw, step=step)
            assert s_out == exp, f"stream(step={step}) mismatch: {s_out!r} != {exp!r}"

    partial_1 = "见 [scripts/[invalid URL]"
    assert _robin_invalid_url_safe_emit_end(partial_1, 0) == partial_1.index(
        "[scripts/"
    )
    partial_2 = "见 [scripts/[inval"
    assert _robin_invalid_url_safe_emit_end(partial_2, 0) == partial_2.index(
        "[scripts/"
    )

    long_p = "/".join(["nested_segment_dir"] * 240) + "/target.py"
    long_raw = f"见 [target_[invalid URL]]({g_pfx}{long_p}%23L9) 完"
    assert len(long_raw) > 4200
    long_exp = f"见 [target_target.py:9]({long_p}#L9) 完"
    assert _robin_strip_action_card_markers(long_raw)[0] == long_exp
    assert _stream_all(long_raw, step=19) == long_exp

    filt_reset = _RobinActionCardFilter()
    assert (
        filt_reset.feed(f"prefix {GEMINI_ROBIN_ACTION_CARD_MARKERS[0]}abc123")
        == "prefix "
    )
    assert filt_reset._in_card_id is True
    assert filt_reset.flush() == ""
    assert filt_reset._in_card_id is False
    assert filt_reset.feed("next_token") == "next_token"
    assert filt_reset.flush() == ""


@selftest(domain="gemini.robin", inline=True)
def test_robin_invalid_url_cross_path_consistency_contract() -> None:
    """Group 2 contract: 5 output paths produce byte-identical text including pre-rollover reconcile."""
    card_marker = f"{GEMINI_ROBIN_ACTION_CARD_MARKERS[0]}card_selftest_01"
    g_pfx = _ROBIN_GOOGLE_SEARCH_REDIRECT_PREFIXES[2]
    sample_raw = (
        "检查 `loop.is_closed()`、`app.io()` 与 [voice_[invalid URL]](voice_edge.py)，"
        "以及 [10[invalid URL]](1024_report.md) 和 "
        f"[[invalid URL]]({g_pfx}scripts/sample.sh%23L10-L20)、"
        f"[notes]({g_pfx}docs/my%20note.md%23L5)、"
        f"[my [invalid URL]](<{g_pfx}scripts/my+file.md%23L12>)、"
        f"[my file.md]({g_pfx}scripts/my+file.md%23L12)。"
        f"{card_marker} "
        "外链 https://example.org/a 与搜索 "
        f"{g_pfx}python+asyncio、"
        f"{g_pfx}compare+a/b+test 及 "
        f"{g_pfx}example.com 保持原样。"
    )
    expected = (
        "检查 `loop.is_closed()`、`app.io()` 与 [voice_edge.py](voice_edge.py)，"
        "以及 [1024_report.md](1024_report.md) 和 "
        "[sample.sh:10-20](scripts/sample.sh#L10-L20)、"
        "[notes](<docs/my note.md#L5>)、"
        "[my file.md:12](<scripts/my file.md#L12>)、"
        "[my file.md](<scripts/my file.md#L12>)。"
        " 外链 https://example.org/a 与搜索 "
        f"{g_pfx}python+asyncio、"
        f"{g_pfx}compare+a/b+test 及 "
        f"{g_pfx}example.com 保持原样。"
    )

    full_clean, full_seen = _robin_strip_action_card_markers(sample_raw)
    assert full_seen is True and full_clean == expected

    p5_proj, p5_filt, p5_out = _RobinAnswerProjector(), _RobinActionCardFilter(), ""
    for i in range(1, len(sample_raw) + 1):
        d = p5_proj.update_snapshot(sample_raw[:i])
        if d:
            p5_out += p5_filt.feed(d)
    p5_tail = p5_proj.flush()
    if p5_tail:
        p5_out += p5_filt.feed(p5_tail)
    p5_out += p5_filt.flush()
    assert p5_out == expected

    def _mk_pq(text: str, *, done: bool = False, eod: bool = False) -> bytes:
        resp_msg = _pb_bytes_field(1, "rc_test_cross") + _pb_bytes_field(
            2, _pb_bytes_field(1, text.encode("utf-8"))
        )
        if done:
            resp_msg += _pb_varint_field(19, 2)
        f1003_1 = _pb_bytes_field(1, resp_msg) + (
            _pb_varint_field(4, 1) if eod else b""
        )
        return _pb_bytes_field(1003, _pb_bytes_field(1, f1003_1))

    def _join_content(chunks: list[dict[str, Any]]) -> str:
        return "".join(
            str((ch.get("choices") or [{}])[0].get("delta", {}).get("content") or "")
            for ch in chunks
        )

    def _mk_dec(tag: str) -> _RobinStreamDecoder:
        run = _RobinRunState(
            run_id=f"run_selftest_{tag}",
            session_key=f"boot_{tag}",
            client_session_id=f"boot_{tag}",
            principal_id="p_selftest",
        )
        return _RobinStreamDecoder(f"cmpl-{tag}", 0, "gemini:gemini-4-argon", run=run)

    dec1 = _mk_dec("x1")
    p1_chunks: list[dict[str, Any]] = []
    for cut in (20, 42, 75, 130, 195, len(sample_raw)):
        p1_chunks.extend(
            dec1.feed_pq_frame(_mk_pq(sample_raw[:cut], done=(cut == len(sample_raw))))
        )
    p1_chunks.extend(dec1.finalize())
    assert _join_content(p1_chunks) == expected

    dec2 = _mk_dec("x2")
    mid_cut = sample_raw.index("[invalid URL]") + 6
    p2_chunks = dec2.feed_pq_frame(_mk_pq(sample_raw[:mid_cut], eod=True))
    dec2.on_pq_stream_rollover()
    p2_chunks.extend(dec2.feed_pq_frame(_mk_pq(sample_raw, done=True, eod=True)))
    p2_chunks.extend(dec2.finalize())
    assert _join_content(p2_chunks) == expected

    def _mk_lct(req_id: str, ans_text: str, *, done: bool) -> bytes:
        resp_msg = _pb_bytes_field(1, "rc_test_lct") + _pb_bytes_field(
            2, _pb_bytes_field(1, ans_text.encode("utf-8"))
        )
        if done:
            resp_msg += _pb_varint_field(19, 2)
        turn = _pb_bytes_field(
            1, _pb_bytes_field(1, "c_test_lct") + _pb_bytes_field(2, req_id)
        ) + _pb_bytes_field(4, _pb_bytes_field(1, resp_msg))
        return _robin_pack_grpc_frames([_pb_bytes_field(1, turn)], compress=True)

    class _FakeResp:
        def __init__(self, raw: bytes) -> None:
            self._raw = raw

        async def read(self) -> bytes:
            return self._raw

        def release(self) -> None:
            return None

    class _FakeSess:
        def __init__(self, raw: bytes) -> None:
            self._raw = raw
            self.hdrs: list[dict[str, str]] = []
            self.bodies: list[bytes] = []

        async def post(
            self, url: str, data: bytes = b"", headers: dict[str, str] | None = None
        ) -> _FakeResp:
            _ = url
            self.bodies.append(bytes(data))
            self.hdrs.append(dict(headers or {}))
            return _FakeResp(self._raw)

    dec3a = _mk_dec("x3a")
    s3a = _FakeSess(_mk_lct("r_test_3a", sample_raw, done=True))
    c3a = asyncio.run(
        _robin_reconcile_via_list_turns(
            cast(Any, s3a), "tok_selftest", "c_test_lct", "r_test_3a", dec3a
        )
    )
    assert s3a.bodies and s3a.bodies[0][0] == 1
    assert s3a.hdrs[0].get("grpc-encoding") == "gzip"
    assert _join_content(c3a) == expected

    dec3b = _mk_dec("x3b")
    url_mid = sample_raw.index("docs/my%20note.md") + 7
    s3b = _FakeSess(_mk_lct("r_test_3b", sample_raw[:url_mid], done=False))
    c3b_pre = asyncio.run(
        _robin_reconcile_via_list_turns(
            cast(Any, s3b), "tok_selftest", "c_test_lct", "r_test_3b", dec3b
        )
    )
    assert dec3b.is_completed is False
    assert "[invalid URL]" not in _join_content(c3b_pre)
    c3b_post = dec3b.feed_pq_frame(_mk_pq(sample_raw, done=True, eod=True))
    assert _join_content(c3b_pre + c3b_post + dec3b.finalize()) == expected

    shrink_proj = _RobinAnswerProjector()
    d1 = shrink_proj.update_snapshot("Hello [voice_[invalid URL]")
    assert d1 == "Hello "
    assert (
        d1 + shrink_proj.update_snapshot("Hello world!", final=True) == "Hello world!"
    )


@selftest(domain="gemini.robin", inline=True)
def test_continuation_lifecycle_and_closure_contract() -> None:
    """Group 1 contract: single-source pending, A/B1/B2 closure, Pass 2 guard, atomic retire."""
    _m_ve_gemini_robin_relay_client._RELAY_HTTP_WAITERS.clear()
    tools = [
        {
            "type": "function",
            "function": {
                "name": "bash",
                "description": "run shell",
                "parameters": {
                    "type": "object",
                    "properties": {"command": {"type": "string"}},
                },
            },
        },
        {
            "type": "function",
            "function": {
                "name": "read",
                "description": "read file",
                "parameters": {
                    "type": "object",
                    "properties": {"file_path": {"type": "string"}},
                },
            },
        },
        {
            "type": "function",
            "function": {
                "name": "edit",
                "description": "edit file",
                "parameters": {
                    "type": "object",
                    "properties": {"file_path": {"type": "string"}},
                },
            },
        },
    ]

    class _CapERT:
        def __init__(self) -> None:
            self.sent: list[bytes] = []
            self.keep_open = True

        async def send_grpc_frames(
            self, frames: list[bytes], end_stream: bool = False
        ) -> None:
            _ = end_stream
            self.sent.extend(frames)

    def _mk_actor(tag: str, *, init_pending: list[dict[str, Any]] | None = None):
        run = _RobinRunState(
            run_id=f"run_st_cont_{tag}",
            conversation_id=f"c_st_cont_{tag}",
            session_key=f"sk_st_cont_{tag}",
            boot_key=f"bk_st_cont_{tag}",
            full_key=f"fk_st_cont_{tag}",
            client_session_id=f"sid_st_cont_{tag}",
            principal_id="p_selftest",
            dsh_tools=tools,
        )
        run.tool_ledger = _RobinToolLedger(run_id=run.run_id, dsh_tools=tools)
        dec = _RobinStreamDecoder(f"cmpl-{tag}", 0, "gemini:gemini-4-argon", run=run)
        dec.conversation_id = run.conversation_id
        ert = _CapERT()
        kwargs: dict[str, Any] = {
            "session_id": run.client_session_id,
            "session_key": run.session_key,
            "boot_key": run.boot_key,
            "full_key": run.full_key,
            "http_session": cast(Any, None),
            "response": None,
            "iterator": None,
            "decoder": dec,
            "run": run,
            "conversation_id": run.conversation_id,
            "ert_response": ert,
        }
        if init_pending is not None:
            kwargs["pending_tool_calls"] = init_pending
        act = _RobinRunActor(**kwargs)
        return run, dec, act, ert

    orig_save = _m_ve_gemini_common_store.get_dsh_store().save_run
    cast(Any, _m_ve_gemini_common_store._GEMINI_DSH_STORE).save_run = lambda r: None
    try:
        # 1. BUG_REPRO: Single Source of Truth + @dataclass kwarg compatibility + decoder=None fallback
        _, dec_ssot, act_ssot, _ = _mk_actor("ssot")
        arg_entry = _pb_bytes_field(1, b"CommandLine") + _pb_bytes_field(
            2, _pb_bytes_field(3, b"echo hi")
        )
        fc_ssot = (
            _pb_bytes_field(1, b"client:run_command")
            + _pb_bytes_field(2, b"wire_st_ssot_1")
            + _pb_bytes_field(3, _pb_bytes_field(1, arg_entry))
        )
        ert_resp_frame = _pb_bytes_field(2, _pb_bytes_field(1, fc_ssot))
        dec_ssot.feed_ert_bytes(_robin_pack_grpc_frames([ert_resp_frame]))
        assert len(dec_ssot.pending_tool_calls) == 1
        assert act_ssot.pending_tool_calls is dec_ssot.pending_tool_calls
        assert dec_ssot.pending_tool_calls[0]["_delivery_state"] == "STAGED_FOR_DSH"
        assert dec_ssot.pending_tool_calls[0]["_replay_count"] == 0

        _, dec_kw, act_kw, _ = _mk_actor(
            "kw",
            init_pending=[{"id": "call_st_kw_1", "name": "bash", "_source": "ert"}],
        )
        assert len(dec_kw.pending_tool_calls) == 1
        assert act_kw.pending_tool_calls is dec_kw.pending_tool_calls
        act_no_dec = _RobinRunActor(
            session_id="sid_nodec",
            session_key="sk_nodec",
            boot_key="bk_nodec",
            full_key="fk_nodec",
            http_session=cast(Any, None),
            response=None,
            iterator=None,
            decoder=cast(Any, None),
            run=act_kw.run,
            pending_tool_calls=[{"id": "call_st_fb_1"}],
        )
        assert act_no_dec.pending_tool_calls == [{"id": "call_st_fb_1"}]

        # 2. BUG_REPRO: Pass 2 unlabeled output must NOT misbind to late STAGED_FOR_DSH
        reconciled_p2 = _robin_reconcile_tool_outputs(
            [
                {
                    "id": "call_st_p2_deliv",
                    "name": "bash",
                    "_delivery_state": "DELIVERED_TO_DSH",
                },
                {
                    "id": "call_st_p2_staged",
                    "name": "read",
                    "_delivery_state": "STAGED_FOR_DSH",
                },
            ],
            [{"tool_call_id": "", "name": "", "output": "ok"}],
        )
        assert len(reconciled_p2) == 1
        assert reconciled_p2[0]["tool_call_id"] == "call_st_p2_deliv"
        reconciled_p2_extra = _robin_reconcile_tool_outputs(
            [
                {
                    "id": "call_st_p2_deliv",
                    "name": "bash",
                    "_delivery_state": "DELIVERED_TO_DSH",
                },
                {
                    "id": "call_st_p2_staged",
                    "name": "read",
                    "_delivery_state": "STAGED_FOR_DSH",
                },
            ],
            [
                {"tool_call_id": "call_st_p2_deliv", "name": "bash", "output": "ok1"},
                {"tool_call_id": "", "name": "", "output": "orphan"},
            ],
        )
        assert [x["tool_call_id"] for x in reconciled_p2_extra] == ["call_st_p2_deliv"]

        # 3. BUG_REPRO: Class A (late STAGED_FOR_DSH) must NOT warn `1 of 2` and must NOT replay
        async def _run_async_cases() -> None:
            warn_records: list[str] = []

            class _WarnCapture(logging.Handler):
                def emit(self, record: logging.LogRecord) -> None:
                    if record.levelno >= logging.WARNING:
                        warn_records.append(record.getMessage())

            cap_h = _WarnCapture()
            _llm_log.addHandler(cap_h)
            try:
                _, dec_a, act_a, _ = _mk_actor("class_a")
                await act_a._relay_dispatch_tool_call(
                    "bash",
                    {"command": "echo a"},
                    "call_st_ca_1",
                    {"relay_job_id": "call_st_ca_1"},
                )
                await act_a._relay_dispatch_tool_call(
                    "read",
                    {"file_path": "/w/workspace/sample_doc.txt"},
                    "call_st_ca_2",
                    {"relay_job_id": "call_st_ca_2"},
                )
                # Mark only call 1 as DELIVERED_TO_DSH; call 2 remains STAGED_FOR_DSH in mux_queue
                dec_a.delivered_tool_call_ids.add("call_st_ca_1")
                dec_a.pending_tool_calls[0]["_delivery_state"] = "DELIVERED_TO_DSH"
                fut_ca1 = _relay_open_waiter("call_st_ca_1")
                assert fut_ca1 is not None
                warn_records.clear()
                st_ca = await act_a.submit_tool_results(
                    [
                        {
                            "role": "tool",
                            "tool_call_id": "call_st_ca_1",
                            "name": "bash",
                            "content": "done-a\n",
                        }
                    ]
                )
                assert st_ca == "ok"
                assert fut_ca1.done()
                assert not any("Robin tool continuation" in m for m in warn_records)
                assert [tc["id"] for tc in dec_a.pending_tool_calls] == ["call_st_ca_2"]
                assert (
                    dec_a.pending_tool_calls[0]["_delivery_state"] == "STAGED_FOR_DSH"
                )
                # Atomic retire of STAGED_FOR_DSH clears pending AND mux_queue chunk
                await act_a._relay_abort_tool_call("call_st_ca_2")
                assert dec_a.pending_tool_calls == []
                assert act_a.pending_tool_calls == []
                rem_ids_in_q: list[str] = []
                while not act_a.mux_queue.empty():
                    qk, qv = act_a.mux_queue.get_nowait()
                    if qk == "ert_chunks":
                        for ch in qv:
                            for c in ch.get("choices") or []:
                                for tc_q in (c.get("delta") or {}).get(
                                    "tool_calls"
                                ) or []:
                                    rem_ids_in_q.append(str(tc_q.get("id") or ""))
                assert "call_st_ca_2" not in rem_ids_in_q

                # 4. BUG_REPRO: Class B2 (non-crash genuine partial return) for Relay & ERT
                _, dec_b2r, act_b2r, ert_b2r = _mk_actor("b2_relay")
                await act_b2r._relay_dispatch_tool_call(
                    "bash",
                    {"command": "echo 1"},
                    "call_st_b2r_1",
                    {"relay_job_id": "call_st_b2r_1"},
                )
                await act_b2r._relay_dispatch_tool_call(
                    "bash",
                    {"command": "echo 2"},
                    "call_st_b2r_2",
                    {"relay_job_id": "call_st_b2r_2"},
                )
                while not act_b2r.mux_queue.empty():
                    act_b2r.mux_queue.get_nowait()
                for tc in dec_b2r.pending_tool_calls:
                    tc["_delivery_state"] = "DELIVERED_TO_DSH"
                    dec_b2r.delivered_tool_call_ids.add(tc["id"])
                fut_b2r_1 = _relay_open_waiter("call_st_b2r_1")
                fut_b2r_2 = _relay_open_waiter("call_st_b2r_2")
                assert fut_b2r_1 is not None and fut_b2r_2 is not None
                act_b2r.tools_resumed_event.clear()
                warn_records.clear()
                st_b2r = await act_b2r.submit_tool_results(
                    [
                        {
                            "role": "tool",
                            "tool_call_id": "call_st_b2r_1",
                            "name": "bash",
                            "content": "ok-1\n",
                        }
                    ]
                )
                assert st_b2r == "ok"
                assert fut_b2r_1.done() and not fut_b2r_1.result()["is_error"]
                assert fut_b2r_2.done() and fut_b2r_2.result()["is_error"] is True
                assert act_b2r.mux_queue.empty()
                assert dec_b2r.pending_tool_calls == []
                assert act_b2r.run.execution_state == "RUNNING"
                assert act_b2r.run.attachment_state == "STREAMING"
                assert act_b2r.tools_resumed_event.is_set()
                assert ert_b2r.sent == []
                assert dec_b2r.step_ert_received_count == 0
                assert any(
                    "resolved 1 of 2 delivered tool calls (missing=1, staged=0)" in m
                    for m in warn_records
                )

                # B2 for ERT: synthesizes error FunctionResponse frame and clears debt
                _, dec_b2e, act_b2e, ert_b2e = _mk_actor("b2_ert")
                dec_b2e._ingest_raw_tool_calls(
                    [
                        {
                            "id": "wire_b2e_1",
                            "name": "client:run_command",
                            "args": {"CommandLine": "ls"},
                        },
                        {
                            "id": "wire_b2e_2",
                            "name": "client:run_command",
                            "args": {"CommandLine": "pwd"},
                        },
                    ]
                )
                for tc in dec_b2e.pending_tool_calls:
                    tc["_delivery_state"] = "DELIVERED_TO_DSH"
                    dec_b2e.delivered_tool_call_ids.add(tc["id"])
                tc1_id = dec_b2e.pending_tool_calls[0]["id"]
                act_b2e.tools_resumed_event.clear()
                st_b2e = await act_b2e.submit_tool_results(
                    [
                        {
                            "role": "tool",
                            "tool_call_id": tc1_id,
                            "name": "bash",
                            "content": "file_a\n",
                        }
                    ]
                )
                assert st_b2e == "ok"
                assert len(ert_b2e.sent) == 2
                assert act_b2e.mux_queue.empty()
                assert dec_b2e.pending_tool_calls == []
                assert act_b2e.tools_resumed_event.is_set()

                # 5. B1 crash recovery cap: max_replay=1, 2nd miss downgrades to B2
                _, dec_b1, act_b1, ert_b1 = _mk_actor("b1_cap")
                dec_b1._ingest_raw_tool_calls(
                    [
                        {
                            "id": "wire_b1_1",
                            "name": "client:run_command",
                            "args": {"CommandLine": "ls"},
                        },
                        {
                            "id": "wire_b1_2",
                            "name": "client:run_command",
                            "args": {"CommandLine": "pwd"},
                        },
                    ]
                )
                for tc in dec_b1.pending_tool_calls:
                    tc["_delivery_state"] = "DELIVERED_TO_DSH"
                    dec_b1.delivered_tool_call_ids.add(tc["id"])
                b1_id1 = dec_b1.pending_tool_calls[0]["id"]
                b1_id2 = dec_b1.pending_tool_calls[1]["id"]
                st_b1_1 = await act_b1.submit_tool_results(
                    [
                        {
                            "role": "tool",
                            "tool_call_id": b1_id1,
                            "name": "bash",
                            "content": "Command was interrupted after it was recorded; tool outcome unknown.\n[exit code: -1]",
                        }
                    ]
                )
                assert st_b1_1 == "ok"
                assert len(dec_b1.pending_tool_calls) == 1
                assert dec_b1.pending_tool_calls[0]["id"] == b1_id2
                assert dec_b1.pending_tool_calls[0]["_replay_count"] == 1
                assert not act_b1.mux_queue.empty()
                act_b1.mux_queue.get_nowait()
                # Re-ingest a dummy crash call so hop 2 has an output while b1_id2 is still missing
                dec_b1._ingest_raw_tool_calls(
                    [
                        {
                            "id": "wire_b1_3",
                            "name": "client:run_command",
                            "args": {"CommandLine": "id"},
                        }
                    ]
                )
                b1_id3 = dec_b1.pending_tool_calls[1]["id"]
                dec_b1.pending_tool_calls[1]["_delivery_state"] = "DELIVERED_TO_DSH"
                dec_b1.delivered_tool_call_ids.add(b1_id3)
                st_b1_2 = await act_b1.submit_tool_results(
                    [
                        {
                            "role": "tool",
                            "tool_call_id": b1_id3,
                            "name": "bash",
                            "content": "Command was interrupted after it was recorded; tool outcome unknown.\n[exit code: -1]",
                        }
                    ]
                )
                assert st_b1_2 == "ok"
                assert dec_b1.pending_tool_calls == []
                assert len(ert_b1.sent) == 3
            finally:
                _llm_log.removeHandler(cap_h)

        asyncio.run(_run_async_cases())
    finally:
        cast(Any, _m_ve_gemini_common_store._GEMINI_DSH_STORE).save_run = orig_save
        _m_ve_gemini_robin_relay_client._RELAY_HTTP_WAITERS.clear()


@selftest(domain="gemini.robin", inline=True)
def test_relay_routing_liveness_and_barrier_contract() -> None:
    """Group 2 contract: liveness filter, TERMINAL immediate wake, PQ retire, 2.5s shrink-only barrier."""
    _relay_clear_active_run(None)
    _m_ve_gemini_robin_relay_client._RELAY_HTTP_WAITERS.clear()
    tools = [
        {
            "type": "function",
            "function": {
                "name": "team_task_update",
                "description": "update task",
                "parameters": {
                    "type": "object",
                    "properties": {"task_id": {"type": "string"}},
                },
            },
        }
    ]

    def _mk_pair(tag: str, *, loop_obj: Any = None):
        run = _RobinRunState(
            run_id=f"run_st_rt_{tag}",
            conversation_id=f"c_st_rt_{tag}",
            session_key=f"sk_st_rt_{tag}",
            boot_key=f"bk_st_rt_{tag}",
            full_key=f"fk_st_rt_{tag}",
            client_session_id=f"sid_st_rt_{tag}",
            principal_id="p_selftest",
            dsh_tools=tools,
        )
        run.tool_ledger = _RobinToolLedger(run_id=run.run_id, dsh_tools=tools)
        dec = _RobinStreamDecoder(f"cmpl-{tag}", 0, "gemini:gemini-4-argon", run=run)
        act = _RobinRunActor(
            session_id=run.client_session_id,
            session_key=run.session_key,
            boot_key=run.boot_key,
            full_key=run.full_key,
            http_session=cast(Any, None),
            response=None,
            iterator=None,
            decoder=dec,
            run=run,
            loop=loop_obj,
        )
        _ROBIN_ACTIVE_RUNS[run.run_id] = run
        _relay_bind_active_run(run, act)
        return run, dec, act

    orig_save = _m_ve_gemini_common_store.get_dsh_store().save_run
    cast(Any, _m_ve_gemini_common_store._GEMINI_DSH_STORE).save_run = lambda r: None
    created_ids: list[str] = []
    try:
        # 1. BUG_REPRO: filter is_completed & closed loop; preserve WAITING_TOOLS; no lock re-entry
        class _ClosedLoop:
            def is_closed(self) -> bool:
                return True

        r_live, d_live, a_live = _mk_pair("live")
        r_done, d_done, a_done = _mk_pair("done")
        r_dead, _, a_dead = _mk_pair("dead", loop_obj=_ClosedLoop())
        created_ids.extend([r_live.run_id, r_done.run_id, r_dead.run_id])

        r_live.execution_state = "WAITING_TOOLS"
        assert _relay_is_run_live(r_live, a_live) is True
        d_done.is_completed = True
        assert _relay_is_run_live(r_done, a_done) is False
        assert _relay_is_run_live(r_dead, a_dead) is False
        live_pairs = _relay_live_actors()
        assert [r.run_id for r, _ in live_pairs] == [r_live.run_id]

        # 2. BUG_REPRO: feed_pq_frame raw_status!=1 retires announcement without touching ERT counters
        r_a, d_a, a_a = _mk_pair("pq_a")
        r_b, d_b, a_b = _mk_pair("pq_b")
        created_ids.extend([r_a.run_id, r_b.run_id])
        _relay_clear_active_run(r_live)

        def _mk_relay_pq_frame(
            call_id: str, tool_name: str, status: int, *, completed: bool = False
        ) -> bytes:
            decl_inner = _pb_bytes_field(1, b"custom_mcp__veh") + _pb_bytes_field(
                2, tool_name.encode("utf-8")
            )
            t_fields = (
                _pb_bytes_field(1, b"VEH MCP Server")
                + _pb_varint_field(4, status)
                + _pb_bytes_field(8, _pb_bytes_field(1, decl_inner))
                + _pb_bytes_field(10, call_id.encode("utf-8"))
            )
            l_msg = _pb_bytes_field(13, _pb_bytes_field(1, t_fields))
            c1 = _pb_bytes_field(6, l_msg)
            if completed:
                cand = (
                    _pb_bytes_field(1, b"rc_st_pq")
                    + _pb_bytes_field(2, _pb_bytes_field(1, b"done"))
                    + _pb_varint_field(19, 2)
                )
                c1 += _pb_bytes_field(1, cand)
            return _pb_bytes_field(1003, _pb_bytes_field(1, c1))

        d_a.feed_pq_frame(_mk_relay_pq_frame("pq_cid_1", "team_task_update", 1))
        assert d_a.step_announced_count == 0
        assert not d_a.announced_client_tool_ids
        with _RELAY_REGISTRY_LOCK:
            assert any(ann.call_id == "pq_cid_1" for ann in _RELAY_PQ_ANNOUNCEMENTS)
        d_a.feed_pq_frame(_mk_relay_pq_frame("pq_cid_1", "team_task_update", 2))
        with _RELAY_REGISTRY_LOCK:
            assert not any(ann.call_id == "pq_cid_1" for ann in _RELAY_PQ_ANNOUNCEMENTS)
        assert d_a.step_announced_count == 0

        # 3. BUG_REPRO: Symmetric shrink-only 2.5s conflict_barrier (virtual clock, zero sleep)
        fake_now = [100.0]
        orig_mono = time.monotonic
        cast(Any, time).monotonic = lambda: fake_now[0]
        try:
            _relay_record_pq_announcement(
                r_a.run_id, tool_name="team_task_update", call_id="c_bar_a"
            )
            _relay_record_pq_announcement(
                r_b.run_id, tool_name="team_task_update", call_id="c_bar_b"
            )
            fake_now[0] = 100.1
            c1 = _relay_claim_pq_announcement(
                "team_task_update", "", {r_a.run_id, r_b.run_id}
            )
            assert c1 == ("", "ambiguous")
            with _RELAY_REGISTRY_LOCK:
                assert len(_RELAY_PQ_ANNOUNCEMENTS) == 2
                assert all(ann.conflict_barrier for ann in _RELAY_PQ_ANNOUNCEMENTS)
                assert all(
                    abs(ann.expires_monotonic - 102.6) < 1e-6
                    for ann in _RELAY_PQ_ANNOUNCEMENTS
                )
            # Shrink-only: retry at 101.5 must NOT extend barrier to 104.0
            fake_now[0] = 101.5
            c2 = _relay_claim_pq_announcement(
                "team_task_update", "", {r_a.run_id, r_b.run_id}
            )
            assert c2 == ("", "ambiguous")
            with _RELAY_REGISTRY_LOCK:
                assert all(
                    abs(ann.expires_monotonic - 102.6) < 1e-6
                    for ann in _RELAY_PQ_ANNOUNCEMENTS
                )
            # Hard constraint: retiring B leaves only A's conflict_barrier=True; MUST NOT claim A alone!
            _relay_retire_pq_announcements(r_b.run_id, call_id="c_bar_b")
            c3 = _relay_claim_pq_announcement(
                "team_task_update", "", {r_a.run_id, r_b.run_id}
            )
            assert c3 == ("", "ambiguous")
            # After 2.5s barrier expires (well before 15s TTL), fresh announcement claims cleanly
            fake_now[0] = 102.7
            _relay_record_pq_announcement(
                r_a.run_id, tool_name="team_task_update", call_id="c_fresh_a"
            )
            c4 = _relay_claim_pq_announcement(
                "team_task_update", "", {r_a.run_id, r_b.run_id}
            )
            assert c4 == (r_a.run_id, "pq_tool_name")
        finally:
            cast(Any, time).monotonic = orig_mono

        # 4. BUG_REPRO + PRESERVATION: TERMINAL immediately wakes waiter and resolves to surviving run
        async def _test_terminal_wakeup() -> None:
            loop = asyncio.get_running_loop()
            a_a.loop = loop
            a_b.loop = loop
            resolve_task = asyncio.create_task(
                _relay_resolve_target("team_task_update", {}, "", None)
            )
            # Yield once so waiter registers on _RELAY_PQ_NOTIFY_WAITERS
            await asyncio.sleep(0)
            d_b.feed_pq_frame(
                _mk_relay_pq_frame("pq_done_b", "team_task_update", 2, completed=True)
            )
            got_r, got_a, routed_by = await asyncio.wait_for(resolve_task, timeout=1.0)
            assert got_r is r_a and got_a is a_a and routed_by == "single_active"

            # Re-bind r_b live and verify staggered retry hint on ambiguous fail-closed response
            r_b.execution_state = "RUNNING"
            r_b.finalization_state = "OPEN"
            d_b.is_completed = False
            _ROBIN_ACTIVE_RUNS[r_b.run_id] = r_b
            _relay_bind_active_run(r_b, a_b)
            _relay_record_pq_announcement(
                r_a.run_id, tool_name="team_task_update", call_id="c_st_amb_a"
            )
            _relay_record_pq_announcement(
                r_b.run_id, tool_name="team_task_update", call_id="c_st_amb_b"
            )
            status_code, _, body_bytes = await _relay_mcp_tools_call(
                "team_task_update",
                {"task_id": "t1"},
                "rpc_amb_1",
                http_id="h_amb_1",
                connection_id="ws_amb_1",
                abort_evt=None,
            )
            assert status_code == 200
            resp_obj = json.loads(body_bytes.decode("utf-8"))
            assert resp_obj["result"]["isError"] is True
            err_txt = resp_obj["result"]["content"][0]["text"]
            assert "ambiguous relay routing" in err_txt
            assert "staggered delay" in err_txt

        asyncio.run(_test_terminal_wakeup())
    finally:
        cast(Any, _m_ve_gemini_common_store._GEMINI_DSH_STORE).save_run = orig_save
        _relay_clear_active_run(None)
        for rid in created_ids:
            _ROBIN_ACTIVE_RUNS.pop(rid, None)
        _m_ve_gemini_robin_relay_client._RELAY_HTTP_WAITERS.clear()


@selftest(domain="gemini.robin", inline=True)
def test_large_frame_keepalive_and_combo_matrix_contract() -> None:
    """Group 3 contract: 6 large-frame cross scenarios, 8 keepalive points, 5 high-risk combos."""
    _relay_clear_active_run(None)
    _m_ve_gemini_robin_relay_client._RELAY_HTTP_WAITERS.clear()
    tools = [
        {
            "type": "function",
            "function": {
                "name": "write",
                "description": "write file",
                "parameters": {
                    "type": "object",
                    "properties": {
                        "file_path": {"type": "string"},
                        "content": {"type": "string"},
                    },
                },
            },
        },
        {
            "type": "function",
            "function": {
                "name": "bash",
                "description": "run shell",
                "parameters": {
                    "type": "object",
                    "properties": {"command": {"type": "string"}},
                },
            },
        },
    ]

    def _mk_ert_call_frame(
        wire_id: str, tool_name: str, extra_args: dict[str, str]
    ) -> bytes:
        entries = b"".join(
            _pb_bytes_field(
                1,
                _pb_bytes_field(1, k.encode("utf-8"))
                + _pb_bytes_field(2, _pb_bytes_field(3, v.encode("utf-8"))),
            )
            for k, v in extra_args.items()
        )
        fc_pb = (
            _pb_bytes_field(1, tool_name.encode("utf-8"))
            + _pb_bytes_field(2, wire_id.encode("utf-8"))
            + _pb_bytes_field(3, entries)
        )
        resp_pb = _pb_bytes_field(2, _pb_bytes_field(1, fc_pb))
        return _robin_pack_grpc_frames([resp_pb])

    class _LockTrackERT:
        def __init__(self, *, fail_once: bool = False) -> None:
            self.sent: list[bytes] = []
            self.keep_open = True
            self.in_flight = 0
            self.max_in_flight = 0
            self.fail_once = fail_once

        async def send_grpc_frames(
            self, frames: list[bytes], end_stream: bool = False
        ) -> None:
            _ = end_stream
            self.in_flight += 1
            self.max_in_flight = max(self.max_in_flight, self.in_flight)
            try:
                await asyncio.sleep(0)
                if self.fail_once:
                    self.fail_once = False
                    raise RuntimeError("transient keepalive send error")
                self.sent.extend(frames)
            finally:
                self.in_flight -= 1

        def release(self) -> None:
            pass

    orig_save = _m_ve_gemini_common_store.get_dsh_store().save_run
    orig_h2_post = _ve_get_global("_robin_post_http2_grpc")

    async def _stub_h2_post(
        _url: str,
        _headers: dict[str, str],
        _payload: bytes,
        **_kwargs: object,
    ) -> _RobinHTTP2Response:
        return _robin_synthetic_response(200, "ok")

    cast(Any, _m_ve_gemini_common_store._GEMINI_DSH_STORE).save_run = lambda r: None
    _ve_patch_global("_robin_post_http2_grpc", _stub_h2_post)
    try:
        # Large-frame scenarios 1-6: >16 KiB frame interleaved with small call, dedupe, rollover, mixed Relay, B2 + late, terminal cleanup
        run = _RobinRunState(
            run_id="run_st_lf_1",
            conversation_id="c_st_lf_1",
            session_key="sk_st_lf_1",
            boot_key="bk_st_lf_1",
            full_key="fk_st_lf_1",
            client_session_id="sid_st_lf_1",
            principal_id="p_selftest",
            dsh_tools=tools,
        )
        run.tool_ledger = _RobinToolLedger(
            run_id=run.run_id, dsh_tools=tools, connected_folders=[_SELFTEST_WORKSPACE]
        )
        dec = _RobinStreamDecoder("cmpl-lf1", 0, "gemini:gemini-4-argon", run=run)
        dec.conversation_id = run.conversation_id
        ert = _LockTrackERT()
        act = _RobinRunActor(
            session_id=run.client_session_id,
            session_key=run.session_key,
            boot_key=run.boot_key,
            full_key=run.full_key,
            http_session=cast(Any, None),
            response=None,
            iterator=None,
            decoder=dec,
            run=run,
            conversation_id=run.conversation_id,
            ert_response=ert,
        )
        big_payload = "A" * 20000
        big_frame = _mk_ert_call_frame(
            "wire_lf_big_1",
            "client:write_to_file",
            {
                "TargetFile": f"{_SELFTEST_WORKSPACE}/sample_big.txt",
                "Content": big_payload,
            },
        )
        assert len(big_frame) > 16384
        # Split into 4 chunks and verify partial frame grace + completion
        part_sz = len(big_frame) // 4
        assert dec.feed_ert_bytes(big_frame[:part_sz]) == []
        assert dec.has_active_ert_partial_frame() is True
        assert dec.feed_ert_bytes(big_frame[part_sz : part_sz * 2]) == []
        assert dec.feed_ert_bytes(big_frame[part_sz * 2 : part_sz * 3]) == []
        chunks_big = dec.feed_ert_bytes(big_frame[part_sz * 3 :])
        assert len(chunks_big) == 1
        assert dec.has_active_ert_partial_frame() is False
        assert len(dec.pending_tool_calls) == 1
        assert act.pending_tool_calls is dec.pending_tool_calls

        # Duplicate wire_call_id redelivery must be deduplicated
        dup_chunks = dec.feed_ert_bytes(big_frame)
        assert dup_chunks == []
        assert len(dec.pending_tool_calls) == 1

        # Interleaved small call + mixed Relay call + partial B2 + late staged preservation (Combo #2 & #5)
        small_frame = _mk_ert_call_frame(
            "wire_lf_small_2", "client:run_command", {"CommandLine": "echo ok"}
        )
        assert len(dec.feed_ert_bytes(small_frame)) == 1
        assert len(dec.pending_tool_calls) == 2

        async def _run_combo_and_keepalive() -> None:
            # Add a late STAGED_FOR_DSH Relay call
            inv_rel, _ = await act._relay_dispatch_tool_call(
                "bash",
                {"command": "echo rel"},
                "call_st_lf_rel",
                {"relay_job_id": "call_st_lf_rel"},
            )
            assert inv_rel is not None
            # Mark the two ERT calls DELIVERED_TO_DSH; Relay call remains STAGED_FOR_DSH
            big_id = dec.pending_tool_calls[0]["id"]
            small_id = dec.pending_tool_calls[1]["id"]
            dec.pending_tool_calls[0]["_delivery_state"] = "DELIVERED_TO_DSH"
            dec.pending_tool_calls[1]["_delivery_state"] = "DELIVERED_TO_DSH"
            dec.delivered_tool_call_ids.update({big_id, small_id})
            # Submit only big_id: small_id closes via B2 ERT error frame, Relay staged call preserved!
            st_mix = await act.submit_tool_results(
                [
                    {
                        "role": "tool",
                        "tool_call_id": big_id,
                        "name": "write",
                        "content": "wrote ok",
                    }
                ]
            )
            assert st_mix == "ok"
            assert len(ert.sent) == 2
            assert [tc["id"] for tc in dec.pending_tool_calls] == ["call_st_lf_rel"]
            assert dec.pending_tool_calls[0]["_delivery_state"] == "STAGED_FOR_DSH"

            # Keepalive 8-point checks (real ensure_ert_and_presence + virtual-clock / Event):
            # Point 1 & 2: real ensure_ert_and_presence never spawns duplicate presence_task,
            # and _presence_driver_loop fires periodic presence on virtual-clock gate during WAITING_TOOLS
            pres_calls: list[str] = []
            pres_first_done = asyncio.Event()
            pres_tick_gate = asyncio.Event()
            pres_second_done = asyncio.Event()
            orig_send_pres = _ve_get_global("_robin_send_report_presence")
            orig_sleep = asyncio.sleep

            async def _fake_send_presence(
                _sess: Any,
                _tok: str,
                cid: str,
                **_kw: Any,
            ) -> bool:
                pres_calls.append(cid)
                pres_first_done.set()
                if len(pres_calls) >= 2:
                    pres_second_done.set()
                return True

            async def _virt_sleep(delay: float, *args: Any, **kwargs: Any) -> Any:
                if delay >= GEMINI_ROBIN_PRESENCE_INTERVAL_SECONDS:
                    await pres_tick_gate.wait()
                    pres_tick_gate.clear()
                    return None
                return await orig_sleep(delay, *args, **kwargs)

            _ve_patch_global("_robin_send_report_presence", _fake_send_presence)
            cast(Any, asyncio).sleep = _virt_sleep
            try:
                act.has_robin_tools = False
                run.execution_state = "WAITING_TOOLS"
                await act.ensure_ert_and_presence(run.conversation_id)
                first_pt = act.presence_task
                assert first_pt is not None and not first_pt.done()
                await asyncio.wait_for(pres_first_done.wait(), timeout=1.0)
                assert len(pres_calls) == 1
                # Calling ensure_ert_and_presence a second time MUST NOT spawn a duplicate task
                await act.ensure_ert_and_presence(run.conversation_id)
                assert act.presence_task is first_pt
                assert len(pres_calls) == 1
                # Trigger one virtual-clock presence interval while in WAITING_TOOLS
                pres_tick_gate.set()
                await asyncio.wait_for(pres_second_done.wait(), timeout=1.0)
                assert len(pres_calls) >= 2
            finally:
                _ve_patch_global("_robin_send_report_presence", orig_send_pres)
                cast(Any, asyncio).sleep = orig_sleep

            # Point 3 & 4: ERT keepalive frames serialize under ert_flush_lock and never pollute delivered_tool_call_ids
            delivered_before = set(dec.delivered_tool_call_ids)
            dec.pending_ert_outbound_frames.extend([b"frame_ka_1", b"frame_res_2"])
            await asyncio.gather(
                act.flush_pending_ert_outbound(),
                act.flush_pending_ert_outbound(),
            )
            assert ert.max_in_flight == 1
            assert dec.delivered_tool_call_ids == delivered_before

            # Point 5 & 8: collect_async_keepalive_frames only scans ERT source (never Relay),
            # and non-VEH STAGED_FOR_DSH ERT boundary behaves deterministically without polluting delivered_tool_call_ids
            inv_rel.dispatched_monotonic = time.monotonic() - 25.0
            ka_frames_relay = run.tool_ledger.collect_async_keepalive_frames(
                now_monotonic=time.monotonic()
            )
            assert ka_frames_relay == []
            # Non-VEH client (no job_output) with ERT backgroundable call past 10s emits 1 ERT handoff frame
            dec._ingest_raw_tool_calls(
                [
                    {
                        "id": "wire_st_nonveh_ka",
                        "name": "client:run_command",
                        "args": {"CommandLine": "sleep 30"},
                    }
                ]
            )
            nonveh_pub_id = dec.pending_tool_calls[-1]["id"]
            nonveh_inv = run.tool_ledger.by_public_id[nonveh_pub_id]
            nonveh_inv.dispatched_monotonic = time.monotonic() - 15.0
            ka_frames_ert = run.tool_ledger.collect_async_keepalive_frames(
                now_monotonic=time.monotonic()
            )
            assert len(ka_frames_ert) == 1
            assert nonveh_inv.status == "BACKGROUNDED"
            assert nonveh_pub_id not in dec.delivered_tool_call_ids

            # Point 6 & 8: ERT keepalive send failure does not stall actor or crash main path
            act.ert_response = _LockTrackERT(fail_once=True)
            dec.pending_ert_outbound_frames.append(b"frame_ka_err")
            await act.flush_pending_ert_outbound()
            assert dec.pending_ert_outbound_frames == [b"frame_ka_err"]
            dec.pending_ert_outbound_frames.clear()

            # Point 7 & Large-frame scenario 6: Terminal cleanup cancels presence_task and empties all pending/delivered
            act._finalize_parked_or_terminal_from_driver(
                outcome="SUCCEEDED", reason="selftest_terminal"
            )
            await asyncio.sleep(0)
            assert first_pt.cancelled() or first_pt.done()
            assert dec.pending_tool_calls == []
            assert act.pending_tool_calls == []
            assert dec.delivered_tool_call_ids == set()

            # Combo #1: ERT large frame partial + rollover + fresh stream redelivery + continuation
            r_c1 = _RobinRunState(
                run_id="run_st_c1",
                conversation_id="c_st_c1",
                session_key="sk_st_c1",
                boot_key="bk_st_c1",
                full_key="fk_st_c1",
                client_session_id="sid_st_c1",
                principal_id="p_selftest",
                dsh_tools=tools,
            )
            r_c1.tool_ledger = _RobinToolLedger(
                run_id=r_c1.run_id,
                dsh_tools=tools,
                connected_folders=[_SELFTEST_WORKSPACE],
            )
            d_c1 = _RobinStreamDecoder("cmpl-c1", 0, "gemini:gemini-4-argon", run=r_c1)
            d_c1.conversation_id = r_c1.conversation_id
            ert_c1 = _LockTrackERT()
            a_c1 = _RobinRunActor(
                session_id=r_c1.client_session_id,
                session_key=r_c1.session_key,
                boot_key=r_c1.boot_key,
                full_key=r_c1.full_key,
                http_session=cast(Any, None),
                response=None,
                iterator=None,
                decoder=d_c1,
                run=r_c1,
                conversation_id=r_c1.conversation_id,
                ert_response=ert_c1,
            )
            c1_frame = _mk_ert_call_frame(
                "wire_c1_big",
                "client:write_to_file",
                {"TargetFile": f"{_SELFTEST_WORKSPACE}/c1.txt", "Content": "B" * 18000},
            )
            assert d_c1.feed_ert_bytes(c1_frame[:4096]) == []
            assert d_c1.has_active_ert_partial_frame() is True
            d_c1.on_ert_stream_rollover()
            assert d_c1.has_active_ert_partial_frame() is False
            assert len(d_c1.feed_ert_bytes(c1_frame)) == 1
            c1_pub = d_c1.pending_tool_calls[0]["id"]
            d_c1.pending_tool_calls[0]["_delivery_state"] = "DELIVERED_TO_DSH"
            d_c1.delivered_tool_call_ids.add(c1_pub)
            st_c1 = await a_c1.submit_tool_results(
                [
                    {
                        "role": "tool",
                        "tool_call_id": c1_pub,
                        "name": "write",
                        "content": "ok",
                    }
                ]
            )
            assert st_c1 == "ok" and len(ert_c1.sent) == 1

            # Combo #3: Two sessions same tool + one aborts + late PQ announcement resolves cleanly
            loop_cur = asyncio.get_running_loop()
            r_c3a = _RobinRunState(
                run_id="run_st_c3a",
                conversation_id="c_st_c3a",
                session_key="sk_st_c3a",
                boot_key="bk_st_c3a",
                full_key="fk_st_c3a",
                client_session_id="sid_st_c3a",
                principal_id="p_selftest",
                dsh_tools=tools,
            )
            r_c3a.tool_ledger = _RobinToolLedger(run_id=r_c3a.run_id, dsh_tools=tools)
            d_c3a = _RobinStreamDecoder(
                "cmpl-c3a", 0, "gemini:gemini-4-argon", run=r_c3a
            )
            a_c3a = _RobinRunActor(
                session_id=r_c3a.client_session_id,
                session_key=r_c3a.session_key,
                boot_key=r_c3a.boot_key,
                full_key=r_c3a.full_key,
                http_session=cast(Any, None),
                response=None,
                iterator=None,
                decoder=d_c3a,
                run=r_c3a,
                loop=loop_cur,
            )
            r_c3b = _RobinRunState(
                run_id="run_st_c3b",
                conversation_id="c_st_c3b",
                session_key="sk_st_c3b",
                boot_key="bk_st_c3b",
                full_key="fk_st_c3b",
                client_session_id="sid_st_c3b",
                principal_id="p_selftest",
                dsh_tools=tools,
            )
            r_c3b.tool_ledger = _RobinToolLedger(run_id=r_c3b.run_id, dsh_tools=tools)
            d_c3b = _RobinStreamDecoder(
                "cmpl-c3b", 0, "gemini:gemini-4-argon", run=r_c3b
            )
            a_c3b = _RobinRunActor(
                session_id=r_c3b.client_session_id,
                session_key=r_c3b.session_key,
                boot_key=r_c3b.boot_key,
                full_key=r_c3b.full_key,
                http_session=cast(Any, None),
                response=None,
                iterator=None,
                decoder=d_c3b,
                run=r_c3b,
                loop=loop_cur,
            )
            _ROBIN_ACTIVE_RUNS[r_c3a.run_id] = r_c3a
            _ROBIN_ACTIVE_RUNS[r_c3b.run_id] = r_c3b
            _relay_bind_active_run(r_c3a, a_c3a)
            _relay_bind_active_run(r_c3b, a_c3b)
            try:
                c3_task = asyncio.create_task(
                    _relay_resolve_target("bash", {}, "", None)
                )
                await asyncio.sleep(0)
                a_c3b._finalize_parked_or_terminal_from_driver(
                    outcome="FAILED", reason="client_abort"
                )
                _relay_record_pq_announcement(
                    r_c3a.run_id, tool_name="bash", call_id="c3_late"
                )
                c3_r, c3_a, c3_by = await asyncio.wait_for(c3_task, timeout=1.0)
                assert c3_r is r_c3a and c3_a is a_c3a and c3_by == "single_active"

                # Combo #4: Relay routing failure (ambiguous) creates zero orphan pending while sibling tool succeeds
                r_c4b = _RobinRunState(
                    run_id="run_st_c4b",
                    conversation_id="c_st_c4b",
                    session_key="sk_st_c4b",
                    boot_key="bk_st_c4b",
                    full_key="fk_st_c4b",
                    client_session_id="sid_st_c4b",
                    principal_id="p_selftest",
                    dsh_tools=[tools[1]],  # bash only; write is unique to r_c3a
                )
                r_c4b.tool_ledger = _RobinToolLedger(
                    run_id=r_c4b.run_id, dsh_tools=[tools[1]]
                )
                d_c4b = _RobinStreamDecoder(
                    "cmpl-c4b", 0, "gemini:gemini-4-argon", run=r_c4b
                )
                a_c4b = _RobinRunActor(
                    session_id=r_c4b.client_session_id,
                    session_key=r_c4b.session_key,
                    boot_key=r_c4b.boot_key,
                    full_key=r_c4b.full_key,
                    http_session=cast(Any, None),
                    response=None,
                    iterator=None,
                    decoder=d_c4b,
                    run=r_c4b,
                    loop=loop_cur,
                )
                _ROBIN_ACTIVE_RUNS[r_c4b.run_id] = r_c4b
                _relay_bind_active_run(r_c4b, a_c4b)
                _relay_record_pq_announcement(
                    r_c3a.run_id, tool_name="bash", call_id="c4_a"
                )
                _relay_record_pq_announcement(
                    r_c4b.run_id, tool_name="bash", call_id="c4_b"
                )
                st_c4, _, body_c4 = await _relay_mcp_tools_call(
                    "bash",
                    {"command": "echo amb"},
                    "rpc_c4_amb",
                    http_id="h_c4_amb",
                    connection_id="ws_c4",
                    abort_evt=None,
                )
                assert st_c4 == 200 and json.loads(body_c4)["result"]["isError"] is True
                assert d_c3a.pending_tool_calls == [] and d_c4b.pending_tool_calls == []
                # Sibling unique tool `write` resolves and completes submit_tool_results cleanly
                c4_r, c4_a, c4_by = await _relay_resolve_target("write", {}, "", None)
                assert c4_r is r_c3a and c4_a is a_c3a and c4_by == "unique_tool_owner"
                inv_c4w, _ = await a_c3a._relay_dispatch_tool_call(
                    "write",
                    {"file_path": f"{_SELFTEST_WORKSPACE}/c4.txt", "content": "hi"},
                    "call_c4_write",
                    {"relay_job_id": "call_c4_write"},
                )
                assert inv_c4w is not None
                d_c3a.pending_tool_calls[0]["_delivery_state"] = "DELIVERED_TO_DSH"
                d_c3a.delivered_tool_call_ids.add("call_c4_write")
                fut_c4w = _relay_open_waiter("call_c4_write")
                assert fut_c4w is not None
                st_c4w = await a_c3a.submit_tool_results(
                    [
                        {
                            "role": "tool",
                            "tool_call_id": "call_c4_write",
                            "name": "write",
                            "content": "ok",
                        }
                    ]
                )
                assert (
                    st_c4w == "ok" and fut_c4w.done() and d_c3a.pending_tool_calls == []
                )
            finally:
                _ROBIN_ACTIVE_RUNS.pop("run_st_c3a", None)
                _ROBIN_ACTIVE_RUNS.pop("run_st_c3b", None)
                _ROBIN_ACTIVE_RUNS.pop("run_st_c4b", None)

        asyncio.run(_run_combo_and_keepalive())
    finally:
        _ve_patch_global("_robin_post_http2_grpc", orig_h2_post)
        cast(Any, _m_ve_gemini_common_store._GEMINI_DSH_STORE).save_run = orig_save
        _relay_clear_active_run(None)
        _m_ve_gemini_robin_relay_client._RELAY_HTTP_WAITERS.clear()


@selftest(domain="gemini.robin", inline=True)
def test_robin_thought_segmentation_bug_repro_contract():
    """Group 1 (BUG_REPRO): locked oracles, closing wrappers, append-only timing, control-block space preservation, and `---` usage."""

    def _mk_text_state(text: str) -> bytes:
        return _pb_bytes_field(
            13, _pb_bytes_field(4, (text + "\n\n\n").encode("utf-8"))
        )

    def _mk_tool_state(label: str) -> bytes:
        return _pb_bytes_field(
            13, _pb_bytes_field(1, _pb_bytes_field(1, label.encode("utf-8")))
        )

    def _project_pair(a: str, b: str) -> str:
        tape = _RobinStateTape()
        proj = _RobinThoughtProjector(tape)
        tape.append_live(_mk_text_state(a), response_id="rc_seg_pair")
        tape.append_live(_mk_text_state(b), response_id="rc_seg_pair")
        return proj.full_text()

    # 1. Five locked Oracle pairs
    oracle_pairs = [
        ("检查 config.yaml", "确认字段", "检查 config.yaml。确认字段"),
        ("Check config.yaml", "Continue", "Check config.yaml. Continue"),
        ("Done.", "Continue", "Done. Continue"),
        ("Next step:", "Check config", "Next step: Check config"),
        ("检查 foo()", "继续", "检查 foo()。继续"),
    ]
    for prev_txt, next_txt, expected in oracle_pairs:
        got = _project_pair(prev_txt, next_txt)
        assert got == expected, (
            f"Oracle mismatch for {prev_txt!r} + {next_txt!r}: {got!r} != {expected!r}"
        )

    # 2. Language, switching, bare closing wrappers, wrapped terminal punctuation, ellipsis, trailing space
    boundary_cases = [
        ("准备读取配置", "检查字段", "准备读取配置。检查字段"),
        ("Read config", "Verify schema", "Read config. Verify schema"),
        ("检查配置", "Continue", "检查配置。Continue"),
        ("Check config", "继续", "Check config. 继续"),
        ("检查 (item)", "继续", "检查 (item)。继续"),
        ("Check [idx]", "Next", "Check [idx]. Next"),
        ("Check {k}", "Next", "Check {k}. Next"),
        ('Check "ok"', "Next", 'Check "ok". Next'),
        ("Check 'ok'", "Next", "Check 'ok'. Next"),
        ("Check `fn`", "Next", "Check `fn`. Next"),
        ("检查 **重点**", "继续", "检查 **重点**。继续"),
        ("检查【配置】", "继续", "检查【配置】。继续"),
        ("完成。\u201d", "继续", "完成。\u201d继续"),
        ('Done."', "Next", 'Done." Next'),
        ("确认。）", "继续", "确认。）继续"),
        ("Done.)", "Next", "Done.) Next"),
        ("**完成。**", "继续", "**完成。**继续"),
        ("**Done.**", "Next", "**Done.** Next"),
        ("Loading...", "Next", "Loading... Next"),
        ("正在加载…", "继续", "正在加载…继续"),
        ("Done. ", "Continue", "Done. Continue"),
        ("Check! ", "Next", "Check! Next"),
        ("第一句。", "第二句", "第一句。第二句"),
        ("第一句！", "第二句", "第一句！第二句"),
        ("第一句？", "第二句", "第一句？第二句"),
        ("第一句…", "第二句", "第一句…第二句"),
        ("第一句：", "第二句", "第一句：第二句"),
        ("第一句；", "第二句", "第一句；第二句"),
    ]
    for prev_txt, next_txt, expected in boundary_cases:
        got = _project_pair(prev_txt, next_txt)
        assert got == expected, (
            f"Boundary mismatch for {prev_txt!r} + {next_txt!r}: {got!r} != {expected!r}"
        )
    assert _robin_thought_text_separator("") == ""
    assert _robin_thought_text_separator("   ") == ""
    assert _robin_thought_text_separator("Line 1\n") == ""

    # 3. Append-Only multi-chunk timing equivalence across 4 consumption schedules
    seq_items = [
        _mk_text_state("检查 config.yaml"),
        _mk_text_state("确认字段"),
        _mk_tool_state("Listing directory"),
        _mk_text_state("Done."),
        _mk_text_state("Continue"),
        _mk_text_state("检查 foo()"),
        _mk_text_state("继续"),
    ]
    expected_seq = (
        "检查 config.yaml。确认字段  \n"
        "Listing directory  \n"
        "Done. Continue. 检查 foo()。继续"
    )
    schedules = [
        [1, 1, 1, 1, 1, 1, 1],
        [7],
        [1, 0, 2, 0, 0, 2, 2, 0],
        [2, 1, 3, 1],
    ]
    for sched in schedules:
        tape_s = _RobinStateTape()
        proj_s = _RobinThoughtProjector(tape_s)
        deltas: list[str] = []
        prev_full = ""
        cursor = 0
        for batch in sched:
            for _ in range(batch):
                tape_s.append_live(seq_items[cursor], response_id="rc_seg_sched")
                cursor += 1
            cur_full = proj_s.full_text()
            assert cur_full.startswith(prev_full), (
                f"Non-monotonic prefix: {cur_full!r} does not start with {prev_full!r}"
            )
            prev_full = cur_full
            deltas.append(proj_s.consume_delta())
        assert "".join(deltas) == proj_s.full_text() == expected_seq

    # 4. Control blocks: normal continuation, late attribution banner, PQ rollover `---`, and usage accounting
    def _mk_pq_frame(
        live_raw: bytes, *, response_id: str = "", attribution: str = ""
    ) -> bytes:
        f1003_1 = b""
        if response_id:
            f1003_1 += _pb_bytes_field(
                1, _pb_bytes_field(1, response_id.encode("utf-8"))
            )
        f1003_1 += _pb_bytes_field(6, live_raw)
        if attribution:
            f1003_1 += _pb_bytes_field(30, attribution.encode("utf-8"))
        return _pb_bytes_field(1003, _pb_bytes_field(1, f1003_1))

    # 4a. Normal same-block continuation (`Done.` + `Continue`) preserves boundary space
    dec_norm = _RobinStreamDecoder(
        "chatcmpl-seg-norm", 1700000000, "gemini:gemini-4-argon"
    )
    ch1 = dec_norm.feed_pq_frame(
        _mk_pq_frame(
            _mk_text_state("Done."),
            response_id="rc_seg_1",
            attribution="Used 4 Argon model",
        )
    )
    ch2 = dec_norm.feed_pq_frame(
        _mk_pq_frame(_mk_text_state("Continue"), response_id="rc_seg_1")
    )
    rc_norm = [
        c["choices"][0]["delta"]["reasoning_content"]
        for c in (ch1 + ch2)
        if c["choices"][0]["delta"].get("reasoning_content")
    ]
    assert rc_norm == ["Used 4 Argon model\n\n", "Done.", " Continue"]
    assert dec_norm.emitted_reasoning_text == "Done. Continue"
    assert dec_norm.emitted_reasoning_chars == len("Done. Continue")

    # 4b. Late attribution banner after `Done.` must NOT swallow leading boundary space
    dec_late = _RobinStreamDecoder(
        "chatcmpl-seg-late", 1700000000, "gemini:gemini-4-argon"
    )
    ch_l1 = dec_late.feed_pq_frame(
        _mk_pq_frame(_mk_text_state("Done."), response_id="rc_seg_2")
    )
    ch_l2 = dec_late.feed_pq_frame(
        _mk_pq_frame(
            _mk_text_state("Continue"),
            response_id="rc_seg_2",
            attribution="Used 4 Argon model",
        )
    )
    rc_late = [
        c["choices"][0]["delta"]["reasoning_content"]
        for c in (ch_l1 + ch_l2)
        if c["choices"][0]["delta"].get("reasoning_content")
    ]
    assert rc_late == ["Done.", "\n\nUsed 4 Argon model\n\n", " Continue"]
    assert dec_late.emitted_reasoning_text == "Done. Continue"
    assert dec_late.emitted_reasoning_chars == len("Done. Continue")

    # 4c. Late attribution banner after `tool` row strips leading GFM hard break `  \n`
    dec_tool_late = _RobinStreamDecoder(
        "chatcmpl-seg-tlate", 1700000000, "gemini:gemini-4-argon"
    )
    ch_tl1 = dec_tool_late.feed_pq_frame(
        _mk_pq_frame(_mk_tool_state("Listing directory"))
    )
    ch_tl2 = dec_tool_late.feed_pq_frame(
        _mk_pq_frame(
            _mk_text_state("Next text"),
            response_id="rc_seg_3",
            attribution="Used 4 Argon model",
        )
    )
    rc_tl = [
        c["choices"][0]["delta"]["reasoning_content"]
        for c in (ch_tl1 + ch_tl2)
        if c["choices"][0]["delta"].get("reasoning_content")
    ]
    assert rc_tl == ["Listing directory", "\n\nUsed 4 Argon model\n\n", "Next text"]
    assert dec_tool_late.emitted_reasoning_text == "Listing directoryNext text"
    assert dec_tool_late.emitted_reasoning_chars == len(
        dec_tool_late.emitted_reasoning_text
    )

    # 4d. PQ rollover `---` preserves boundary space AND excludes `\n\n---\n\n` from usage accounting
    dec_roll = _RobinStreamDecoder(
        "chatcmpl-seg-roll", 1700000000, "gemini:gemini-4-argon"
    )
    dec_roll.feed_pq_frame(
        _mk_pq_frame(
            _mk_text_state("Done."),
            response_id="rc_seg_4",
            attribution="Used 4 Argon model",
        )
    )
    dec_roll._prior_stream_reasoning = True
    ch_r2 = dec_roll.feed_pq_frame(
        _mk_pq_frame(_mk_text_state("Continue"), response_id="rc_seg_4")
    )
    rc_r2 = [
        c["choices"][0]["delta"]["reasoning_content"]
        for c in ch_r2
        if c["choices"][0]["delta"].get("reasoning_content")
    ]
    assert rc_r2 == ["\n\n---\n\n Continue"]
    assert dec_roll.emitted_reasoning_text == "Done. Continue"
    assert dec_roll.emitted_reasoning_chars == len("Done. Continue")
    assert "---" not in dec_roll.emitted_reasoning_text
    assert dec_roll.estimated_completion_tokens() == _robin_estimate_tokens(
        "Done. Continue"
    )

    # 4e. PQ rollover `---` after `tool` row strips leading GFM hard break `  \n`
    dec_troll = _RobinStreamDecoder(
        "chatcmpl-seg-troll", 1700000000, "gemini:gemini-4-argon"
    )
    dec_troll.feed_pq_frame(
        _mk_pq_frame(
            _mk_tool_state("Listing directory"),
            response_id="rc_seg_5",
            attribution="Used 4 Argon model",
        )
    )
    dec_troll._prior_stream_reasoning = True
    ch_tr2 = dec_troll.feed_pq_frame(
        _mk_pq_frame(_mk_text_state("After rollover"), response_id="rc_seg_5")
    )
    rc_tr2 = [
        c["choices"][0]["delta"]["reasoning_content"]
        for c in ch_tr2
        if c["choices"][0]["delta"].get("reasoning_content")
    ]
    assert rc_tr2 == ["\n\n---\n\nAfter rollover"]
    assert dec_troll.emitted_reasoning_text == "Listing directoryAfter rollover"

    # 4f. Chinese boundary unaffected under late banner and `---`
    dec_zh = _RobinStreamDecoder("chatcmpl-seg-zh", 1700000000, "gemini:gemini-4-argon")
    dec_zh.feed_pq_frame(_mk_pq_frame(_mk_text_state("检查配置")))
    ch_zh2 = dec_zh.feed_pq_frame(
        _mk_pq_frame(
            _mk_text_state("继续"),
            response_id="rc_seg_6",
            attribution="Used 4 Argon model",
        )
    )
    rc_zh2 = [
        c["choices"][0]["delta"]["reasoning_content"]
        for c in ch_zh2
        if c["choices"][0]["delta"].get("reasoning_content")
    ]
    assert rc_zh2 == ["\n\nUsed 4 Argon model\n\n", "。继续"]


@selftest(domain="gemini.robin", inline=True)
def test_robin_thought_segmentation_preservation_contract():
    """Group 2 (PRESERVATION): verbatim body preservation, Chinese punctuation, tool breaks, block starts, SQLite raw rows."""

    def _mk_text_state(text: str) -> bytes:
        return _pb_bytes_field(
            13, _pb_bytes_field(4, (text + "\n\n\n").encode("utf-8"))
        )

    def _mk_tool_state(label: str) -> bytes:
        return _pb_bytes_field(
            13, _pb_bytes_field(1, _pb_bytes_field(1, label.encode("utf-8")))
        )

    # 1. Internal `...`, `../path`, code snippets, valid internal `\n` remain verbatim; single & final sentence untouched
    raw_body = "检查 ../config/app.yaml 与 `foo...bar`\n第二行保留"
    tape_single = _RobinStateTape()
    proj_single = _RobinThoughtProjector(tape_single)
    tape_single.append_live(_mk_text_state(raw_body), response_id="rc_pres_1")
    assert proj_single.full_text() == raw_body
    assert proj_single.rows[0].text == raw_body

    raw_tail = "最后一句不补句号"
    tape_single.append_live(_mk_text_state(raw_tail), response_id="rc_pres_1")
    full_two = proj_single.full_text()
    assert full_two.startswith(raw_body)
    assert full_two.endswith(raw_tail)
    assert proj_single.rows[0].text == raw_body
    assert proj_single.rows[1].text == raw_tail

    # 2. Existing Chinese terminal punctuation adds neither duplicate `。` nor space
    for ch_punct in ("。", "！", "？", "…", "：", "；"):
        tape_zh = _RobinStateTape()
        proj_zh = _RobinThoughtProjector(tape_zh)
        tape_zh.append_live(
            _mk_text_state(f"第一句{ch_punct}"), response_id="rc_pres_zh"
        )
        tape_zh.append_live(_mk_text_state("第二句"), response_id="rc_pres_zh")
        full_zh = proj_zh.full_text()
        assert full_zh.startswith(f"第一句{ch_punct}") and full_zh.endswith("第二句")
        assert f"{ch_punct}。" not in full_zh
        assert f"{ch_punct} " not in full_zh

    # 3. Tool boundaries keep GFM hard break `  \n` and `mark_new_thought_block()` has no leading separator
    tape_mix = _RobinStateTape()
    proj_mix = _RobinThoughtProjector(tape_mix)
    tape_mix.append_live(_mk_text_state("先查目录"), response_id="rc_pres_mix")
    tape_mix.append_live(_mk_tool_state("Listing directory"), response_id="rc_pres_mix")
    tape_mix.append_live(_mk_text_state("准备读文件"), response_id="rc_pres_mix")
    tape_mix.append_live(_mk_tool_state("Reading file"), response_id="rc_pres_mix")
    tape_mix.append_live(_mk_tool_state("Searching code"), response_id="rc_pres_mix")
    tape_mix.append_live(_mk_text_state("完成检查"), response_id="rc_pres_mix")
    assert proj_mix.full_text() == (
        "先查目录  \nListing directory  \n准备读文件  \nReading file  \nSearching code  \n完成检查"
    )
    assert proj_mix.consume_delta() == proj_mix.full_text()
    proj_mix.mark_new_thought_block()
    tape_mix.append_live(_mk_text_state("新块首句"), response_id="rc_pres_mix")
    assert proj_mix.consume_delta() == "新块首句"
    proj_mix.mark_new_thought_block()
    tape_mix.append_live(_mk_tool_state("New block tool"), response_id="rc_pres_mix")
    assert proj_mix.consume_delta() == "New block tool"

    # 4. Usage & SQLite persistence: banner excluded from usage, SQLite `thought_rows` stores raw `row.text` only
    dec_db = _RobinStreamDecoder(
        "chatcmpl-pres-db", 1700000000, "gemini:gemini-4-argon"
    )
    f1 = _pb_bytes_field(
        1003,
        _pb_bytes_field(
            1,
            _pb_bytes_field(1, _pb_bytes_field(1, b"rc_pres_db"))
            + _pb_bytes_field(6, _mk_text_state("检查 config.yaml"))
            + _pb_bytes_field(30, b"Used 4 Argon model"),
        ),
    )
    f2 = _pb_bytes_field(
        1003,
        _pb_bytes_field(
            1,
            _pb_bytes_field(1, _pb_bytes_field(1, b"rc_pres_db"))
            + _pb_bytes_field(6, _mk_text_state("确认字段")),
        ),
    )
    dec_db.feed_pq_frame(f1)
    dec_db.feed_pq_frame(f2)
    assert "Used 4 Argon model" not in dec_db.emitted_reasoning_text
    assert dec_db.emitted_reasoning_chars == len(dec_db.emitted_reasoning_text)
    assert [r.text for r in dec_db.run.thought_projector.rows] == [
        "检查 config.yaml",
        "确认字段",
    ]
    tmp_db_dir = Path(tempfile.mkdtemp(prefix="ve_seg_pres_db_"))
    try:
        store = _GeminiDshStore(tmp_db_dir / "state.sqlite3")
        store.save_run(dec_db.run)
        with sqlite3.connect(tmp_db_dir / "state.sqlite3") as conn:
            db_rows = [
                r[0]
                for r in conn.execute(
                    "SELECT display_text FROM thought_rows WHERE run_id = ? ORDER BY row_idx",
                    (dec_db.run.run_id,),
                ).fetchall()
            ]
        assert db_rows == ["检查 config.yaml", "确认字段"]
    finally:
        shutil.rmtree(tmp_db_dir, ignore_errors=True)

    # 5. AnswerProjector remains completely unaffected
    ans_proj = _RobinAnswerProjector()
    assert (
        ans_proj.update_snapshot("Answer body unchanged.", final=True)
        == "Answer body unchanged."
    )


@selftest(domain="gemini.robin", inline=True)
def test_robin_thought_segmentation_cross_path_consistency_contract():
    """Group 3: 5-path consistency across live PQ, rollover+S.7, LCT reconcile, legacy_thoughts, and one-shot full_text."""

    def _mk_text_state(text: str) -> bytes:
        return _pb_bytes_field(
            13, _pb_bytes_field(4, (text + "\n\n\n").encode("utf-8"))
        )

    def _mk_tool_state(label: str) -> bytes:
        return _pb_bytes_field(
            13, _pb_bytes_field(1, _pb_bytes_field(1, label.encode("utf-8")))
        )

    s7_empty = _pb_bytes_field(13, _pb_bytes_field(7, b"\x08\x01"))
    text_seq = ["检查 config.yaml", "确认字段", "Done.", "Continue"]
    raw_states = [_mk_text_state(t) for t in text_seq]
    expected_text_only = "检查 config.yaml。确认字段。Done. Continue"

    # Path 1: live feed_pq_frame
    dec_live = _RobinStreamDecoder("chatcmpl-cp-1", 1700000000, "gemini:gemini-4-argon")
    for st in raw_states:
        frame = _pb_bytes_field(
            1003,
            _pb_bytes_field(
                1,
                _pb_bytes_field(1, _pb_bytes_field(2, b"rc_cp_1"))
                + _pb_bytes_field(6, st),
            ),
        )
        dec_live.feed_pq_frame(frame)
    assert dec_live.run.state_tape.projection_conflict is False
    out_p1 = dec_live.run.thought_projector.full_text()

    # Path 2: resumeTurn rollover replay with S.7 collapse
    tape_roll = _RobinStateTape()
    proj_roll = _RobinThoughtProjector(tape_roll)
    for st in (s7_empty, raw_states[0], s7_empty, raw_states[1], s7_empty):
        tape_roll.append_live(st, response_id="rc_cp_2")
    delta_a = proj_roll.consume_delta()
    tape_roll.on_stream_rollover()
    proj_roll.on_stream_rollover()
    for st in (s7_empty, raw_states[0], raw_states[1], raw_states[2], raw_states[3]):
        tape_roll.append_live(st, response_id="rc_cp_2")
    delta_b = proj_roll.consume_delta()
    assert tape_roll.projection_conflict is False
    out_p2 = proj_roll.full_text()
    assert delta_a + delta_b == out_p2

    # Path 3: reconcile_terminal_history (LCT)
    tape_lct = _RobinStateTape()
    proj_lct = _RobinThoughtProjector(tape_lct)
    assert (
        tape_lct.reconcile_terminal_history(raw_states, response_id="rc_cp_3") is True
    )
    assert tape_lct.projection_conflict is False
    out_p3 = proj_lct.full_text()

    # Path 4: legacy_thoughts fallback (candidate field 12)
    dec_legacy = _RobinStreamDecoder(
        "chatcmpl-cp-4", 1700000000, "gemini:gemini-4-argon"
    )
    legacy_cand = _pb_bytes_field(2, b"rc_cp_4") + b"".join(
        _pb_bytes_field(12, _pb_bytes_field(1, t.encode("utf-8"))) for t in text_seq
    )
    legacy_frame = _pb_bytes_field(
        1003, _pb_bytes_field(1, _pb_bytes_field(1, legacy_cand))
    )
    dec_legacy.feed_pq_frame(legacy_frame)
    assert dec_legacy.run.state_tape.projection_conflict is False
    out_p4 = dec_legacy.run.thought_projector.full_text()

    # Path 5: one-shot full_text()
    tape_one = _RobinStateTape()
    proj_one = _RobinThoughtProjector(tape_one)
    for st in raw_states:
        tape_one.append_live(st, response_id="rc_cp_5")
    assert tape_one.projection_conflict is False
    out_p5 = proj_one.full_text()

    assert out_p1 == out_p2 == out_p3 == out_p4 == out_p5 == expected_text_only

    # Also verify mixed text+tool sequence across tool-capable paths
    mixed_states = [
        _mk_text_state("检查 config.yaml"),
        _mk_text_state("确认字段"),
        _mk_tool_state("Listing directory"),
        _mk_text_state("Done."),
        _mk_text_state("Continue"),
    ]
    expected_mixed = "检查 config.yaml。确认字段  \nListing directory  \nDone. Continue"
    tape_m_live = _RobinStateTape()
    proj_m_live = _RobinThoughtProjector(tape_m_live)
    for st in mixed_states:
        tape_m_live.append_live(st, response_id="rc_cp_m1")
    tape_m_lct = _RobinStateTape()
    proj_m_lct = _RobinThoughtProjector(tape_m_lct)
    assert (
        tape_m_lct.reconcile_terminal_history(mixed_states, response_id="rc_cp_m2")
        is True
    )
    assert proj_m_live.full_text() == proj_m_lct.full_text() == expected_mixed


@selftest(domain="gemini.robin", inline=True)
def test_robin_409_u1_u2_u3_idempotent_and_strip_repro():
    """BUG_REPRO (Oracle 1): U1 late-REPORTED absorption + Class A/B2, U2 ERT REPORTED idempotency, U3 id strip."""

    class _DummyResp:
        def __init__(self) -> None:
            self.keep_open = False
            self.sent_frames: list[bytes] = []

        async def send_grpc_frames(
            self, frames: list[bytes], end_stream: bool = False
        ) -> None:
            self.sent_frames.extend(frames)

        def release(self) -> None:
            pass

    class _DummySession:
        closed = False

        async def close(self) -> None:
            self.closed = True

    def _mk_actor(run_id: str) -> tuple[_RobinRunActor, _DummyResp]:
        dsh_tools = [
            {"type": "function", "function": {"name": "read", "description": "Read."}},
            {"type": "function", "function": {"name": "bash", "description": "Bash."}},
        ]
        run = _RobinRunState(
            run_id=run_id,
            session_key=f"sk_{run_id}",
            client_session_id=f"sid_{run_id}",
            principal_id="cred_selftest_u",
            dsh_tools=dsh_tools,
            execution_state="WAITING_TOOLS",
            attachment_state="TOOL_HANDOFF",
        )
        dec = _RobinStreamDecoder(
            f"chatcmpl-{run_id}", 1700000000, "gemini:gemini-4-argon", run=run
        )
        ert_resp = _DummyResp()
        actor = _RobinRunActor(
            session_id=run.client_session_id,
            session_key=run.session_key,
            boot_key=f"bk_{run_id}",
            full_key="",
            http_session=cast(Any, _DummySession()),
            response=cast(Any, _DummyResp()),
            iterator=cast(Any, None),
            decoder=dec,
            run=run,
            ert_response=cast(Any, ert_resp),
            mux_queue=asyncio.Queue(),
            has_robin_tools=True,
        )
        return actor, ert_resp

    # U3: `_robin_reconcile_tool_outputs` strips whitespace on pending_tool_calls id and tool output id
    pending_u3 = [{"id": "  call_selftest_u3_1  ", "name": "read"}]
    delta_u3 = [{"tool_call_id": "call_selftest_u3_1", "output": "ok_u3"}]
    reconciled_u3 = _robin_reconcile_tool_outputs(pending_u3, delta_u3)
    assert len(reconciled_u3) == 1
    assert reconciled_u3[0]["tool_call_id"] == "call_selftest_u3_1"
    assert reconciled_u3[0]["output"] == "ok_u3"

    async def _run_async() -> None:
        # U1: Late `role: tool` for already-REPORTED Relay call while another STAGED_FOR_DSH call
        # and a missing DELIVERED_TO_DSH call remain in `pending_tool_calls`.
        actor_u1, _ = _mk_actor("run_selftest_u1")
        inv_retired = _RobinToolInvocation(
            invocation_id="inv_u1_retired",
            run_id=actor_u1.run.run_id,
            wire_call_id="wire_u1_retired",
            wire_call_id_present=True,
            public_tool_call_id="call_selftest_u1_retired",
            orig_call_name="client:execute_mcp",
            dsh_tool_name="bash",
            orig_args={},
            adapted_args={},
            source="relay",
            status="REPORTED",
        )
        inv_staged = _RobinToolInvocation(
            invocation_id="inv_u1_staged",
            run_id=actor_u1.run.run_id,
            wire_call_id="wire_u1_staged",
            wire_call_id_present=True,
            public_tool_call_id="call_selftest_u1_staged",
            orig_call_name="client:view_file",
            dsh_tool_name="read",
            orig_args={},
            adapted_args={},
            source="ert",
            status="DISPATCHED",
        )
        inv_delivered_missing = _RobinToolInvocation(
            invocation_id="inv_u1_deliv",
            run_id=actor_u1.run.run_id,
            wire_call_id="wire_u1_deliv",
            wire_call_id_present=True,
            public_tool_call_id="call_selftest_u1_deliv",
            orig_call_name="client:view_file",
            dsh_tool_name="read",
            orig_args={},
            adapted_args={},
            source="ert",
            status="DISPATCHED",
        )
        actor_u1.run.tool_ledger.by_public_id = {
            inv_retired.public_tool_call_id: inv_retired,
            inv_staged.public_tool_call_id: inv_staged,
            inv_delivered_missing.public_tool_call_id: inv_delivered_missing,
        }
        actor_u1.decoder.pending_tool_calls = [
            {
                "id": inv_staged.public_tool_call_id,
                "name": "read",
                "_source": "ert",
                "_delivery_state": "STAGED_FOR_DSH",
            },
            {
                "id": inv_delivered_missing.public_tool_call_id,
                "name": "read",
                "_source": "ert",
                "_delivery_state": "DELIVERED_TO_DSH",
            },
        ]
        actor_u1.decoder.delivered_tool_call_ids.add(
            inv_delivered_missing.public_tool_call_id
        )
        msgs_u1 = [
            {"role": "user", "content": "run"},
            {
                "role": "assistant",
                "content": "",
                "tool_calls": [
                    {
                        "id": inv_retired.public_tool_call_id,
                        "type": "function",
                        "function": {"name": "bash", "arguments": "{}"},
                    }
                ],
            },
            {
                "role": "tool",
                "tool_call_id": inv_retired.public_tool_call_id,
                "content": "late relay output",
            },
        ]
        rec_u1 = actor_u1._robin_reconcile_dsh_tool_outputs(msgs_u1)
        assert rec_u1.status == "ok"
        assert rec_u1.absorbed_bg is True
        # Class A STAGED_FOR_DSH must stay pending; Class B2 DELIVERED_TO_DSH missing must be retired.
        rem_ids_u1 = [str(tc.get("id") or "") for tc in rec_u1.remaining_pending]
        assert rem_ids_u1 == [inv_staged.public_tool_call_id]
        assert inv_delivered_missing.status == "REPORTED"

        # U2: ERT side already-REPORTED call must be idempotently absorbed without resending ERT frames,
        # and when other pending calls remain, must not clobber ERT step counters or last_submitted_ert_frames.
        actor_u2, ert_resp_u2 = _mk_actor("run_selftest_u2")
        inv_ert_done = _RobinToolInvocation(
            invocation_id="inv_u2_ert_done",
            run_id=actor_u2.run.run_id,
            wire_call_id="wire_u2_ert_done",
            wire_call_id_present=True,
            public_tool_call_id="call_selftest_u2_ert_done",
            orig_call_name="client:view_file",
            dsh_tool_name="read",
            orig_args={},
            adapted_args={},
            source="ert",
            status="REPORTED",
        )
        inv_ert_still_staged = _RobinToolInvocation(
            invocation_id="inv_u2_ert_staged",
            run_id=actor_u2.run.run_id,
            wire_call_id="wire_u2_ert_staged",
            wire_call_id_present=True,
            public_tool_call_id="call_selftest_u2_ert_staged",
            orig_call_name="client:view_file",
            dsh_tool_name="read",
            orig_args={},
            adapted_args={},
            source="ert",
            status="DISPATCHED",
        )
        actor_u2.run.tool_ledger.by_public_id = {
            inv_ert_done.public_tool_call_id: inv_ert_done,
            inv_ert_still_staged.public_tool_call_id: inv_ert_still_staged,
        }
        actor_u2.decoder.pending_tool_calls = [
            {
                "id": inv_ert_still_staged.public_tool_call_id,
                "name": "read",
                "_source": "ert",
                "_delivery_state": "STAGED_FOR_DSH",
            }
        ]
        actor_u2.decoder.step_announced_count = 3
        actor_u2.decoder.step_ert_received_count = 2
        actor_u2.last_submitted_ert_frames = [b"prior_ert_frame"]
        msgs_u2 = [
            {"role": "user", "content": "read"},
            {
                "role": "assistant",
                "content": "",
                "tool_calls": [
                    {
                        "id": inv_ert_done.public_tool_call_id,
                        "type": "function",
                        "function": {"name": "read", "arguments": "{}"},
                    }
                ],
            },
            {
                "role": "tool",
                "tool_call_id": inv_ert_done.public_tool_call_id,
                "content": "duplicate late ert output",
            },
        ]
        status_u2 = await actor_u2.submit_tool_results(msgs_u2)
        assert status_u2 == "ok"
        assert ert_resp_u2.sent_frames == []
        assert actor_u2.last_submitted_ert_frames == [b"prior_ert_frame"]
        assert actor_u2.decoder.step_announced_count == 3
        assert actor_u2.decoder.step_ert_received_count == 2
        assert actor_u2.awaiting_post_tool_progress is False
        assert actor_u2.run.execution_state == "WAITING_TOOLS"

    asyncio.run(_run_async())


@selftest(domain="gemini.robin", inline=True)
def test_robin_409_m1_m2_concurrent_subagent_and_startup_repro():
    """BUG_REPRO (Oracle 2): M1 concurrent subagent boot_key collision (startup & park) + M2 ownership-first lookup."""

    class _DummyResp:
        def __init__(self) -> None:
            self.keep_open = False
            self.released = False

        def release(self) -> None:
            self.released = True

    class _DummySession:
        def __init__(self) -> None:
            self.closed = False

        async def close(self) -> None:
            self.closed = True

    def _mk_subagent_actor(
        run_id: str, sid: str, shared_bk: str, tc_id: str, conv_id: str
    ) -> _RobinRunActor:
        run = _RobinRunState(
            run_id=run_id,
            session_key=shared_bk,
            client_session_id=sid,
            principal_id="cred_selftest_m1",
            boot_key=shared_bk,
            conversation_id=conv_id,
            execution_state="WAITING_TOOLS",
            attachment_state="TOOL_HANDOFF",
        )
        inv = _RobinToolInvocation(
            invocation_id=f"inv_{tc_id}",
            run_id=run.run_id,
            wire_call_id=f"wire_{tc_id}",
            wire_call_id_present=True,
            public_tool_call_id=tc_id,
            orig_call_name="client:view_file",
            dsh_tool_name="read",
            orig_args={},
            adapted_args={},
            source="ert",
            status="DISPATCHED",
        )
        run.tool_ledger.by_public_id[tc_id] = inv
        dec = _RobinStreamDecoder(
            f"chatcmpl-{run_id}", 1700000000, "gemini:gemini-4-argon", run=run
        )
        dec.pending_tool_calls = [
            {
                "id": tc_id,
                "name": "read",
                "_source": "ert",
                "_delivery_state": "DELIVERED_TO_DSH",
            }
        ]
        dec.conversation_id = conv_id
        actor = _RobinRunActor(
            session_id=sid,
            session_key=shared_bk,
            boot_key=shared_bk,
            full_key="",
            http_session=cast(Any, _DummySession()),
            response=cast(Any, _DummyResp()),
            iterator=cast(Any, None),
            decoder=dec,
            run=run,
            conversation_id=conv_id,
            pending_tool_calls=list(dec.pending_tool_calls),
            mux_queue=asyncio.Queue(),
            has_robin_tools=True,
        )
        return actor

    shared_boot_key = "bk_selftest_shared_subagent_01"
    a1 = _mk_subagent_actor(
        "run_selftest_sub_1",
        "sid_selftest_sub_1",
        shared_boot_key,
        "call_selftest_sub_1",
        "c_selftest_sub_1",
    )
    a2 = _mk_subagent_actor(
        "run_selftest_sub_2",
        "sid_selftest_sub_2",
        shared_boot_key,
        "call_selftest_sub_2",
        "c_selftest_sub_2",
    )
    try:
        # M1(park): Parking subagent 2 with colliding boot_key must preserve live subagent 1 in `run::` slot.
        _robin_park_stream(a1.session_id, a1)
        _robin_park_stream(a2.session_id, a2)
        assert not a1.http_session.closed
        assert not a2.http_session.closed
        with _m_ve_gemini_robin_state._ROBIN_PARKED_STREAMS_LOCK:
            assert (
                _m_ve_gemini_robin_state._ROBIN_PARKED_STREAMS.get(
                    f"run::{a1.run.run_id}"
                )
                is a1
            )
            assert (
                _m_ve_gemini_robin_state._ROBIN_PARKED_STREAMS.get(
                    f"run::{a2.run.run_id}"
                )
                is a2
            )

        # M2: Resolving continuation for subagent 1 via shared boot_key (where boot_key points to a2)
        # must scan `_ROBIN_PARKED_STREAMS.values()`, match a1 by `call_selftest_sub_1`, and leave a2 untouched.
        msgs_sub1 = [
            {"role": "user", "content": "same prompt"},
            {
                "role": "assistant",
                "content": "",
                "tool_calls": [
                    {
                        "id": "call_selftest_sub_1",
                        "type": "function",
                        "function": {"name": "read", "arguments": "{}"},
                    }
                ],
            },
            {
                "role": "tool",
                "tool_call_id": "call_selftest_sub_1",
                "content": "result_1",
            },
        ]
        tv1 = _gemini_parse_transcript(msgs_sub1)
        matched1, kind1, _ = _robin_resolve_parked_actor_for_turn(
            tv1,
            session_id="sid_selftest_drifted",
            session_key=shared_boot_key,
            boot_key=shared_boot_key,
            pop_matched=True,
        )
        assert matched1 is a1
        assert kind1 == "IN_FLIGHT_TOOL_CONTINUATION"
        assert not a2.http_session.closed
        with _m_ve_gemini_robin_state._ROBIN_PARKED_STREAMS_LOCK:
            assert (
                f"run::{a1.run.run_id}"
                not in _m_ve_gemini_robin_state._ROBIN_PARKED_STREAMS
            )
            assert (
                _m_ve_gemini_robin_state._ROBIN_PARKED_STREAMS.get(
                    f"run::{a2.run.run_id}"
                )
                is a2
            )

        # M1(startup): Starting a new concurrent stream on the same `boot_key` in `chat_stream`
        # must not evict or kill independent live `a2`.
        async def _verify_startup_protection() -> None:
            spec = GeminiModelSpec.from_public_id("gemini:gemini-4-argon")
            assert spec is not None
            cred = GeminiOAuthCredential(
                credential_id="cred_selftest_m1",
                access_token="tok_m1",
                refresh_token="ref_m1",
                expiry=9999999999.0,
            )
            provider = GeminiHTTPClient([cred], backend="robin")

            async def _fake_open(
                _spec: Any, _payload: dict[str, Any]
            ) -> tuple[_GeminiOpenedStream | None, Any]:
                cand = (
                    _pb_bytes_field(1, "rc_m1_new")
                    + _pb_bytes_field(2, _pb_bytes_field(1, "new subagent done"))
                    + _pb_varint_field(19, 2)
                )
                inner = _pb_bytes_field(1, cand) + _pb_bytes_field(
                    2,
                    _pb_bytes_field(1, "c_selftest_sub_3")
                    + _pb_bytes_field(2, "r_selftest_sub_3"),
                )
                raw = _robin_pack_grpc_frames(
                    [
                        _pb_bytes_field(1003, _pb_bytes_field(1, inner)),
                        _pb_bytes_field(1006, _pb_varint_field(1, 1)),
                    ]
                )

                async def _iter() -> AsyncGenerator[bytes, None]:
                    yield raw

                return (
                    _GeminiOpenedStream(
                        session=cast(Any, _DummySession()),
                        response=cast(Any, _DummyResp()),
                        backend="robin",
                        prefetched_chunks=[],
                        iterator=_iter(),
                        credential_id=cred.credential_id,
                        access_token=cred.access_token,
                        server_token="srv_m1",
                        device_id="dev_m1",
                        bard_mode_id="mode_m1",
                        mode_category=GEMINI_ROBIN_MODE_CATEGORY_COMPLEX_TASK,
                    ),
                    None,
                )

            provider._open_stream = cast(Any, _fake_open)
            # Park a2 under the real boot_key for the user prompt below.
            real_bk = _dsh_boot_key(cred.credential_id, "并发子任务首句")
            a2.boot_key = real_bk
            a2.session_key = real_bk
            _robin_park_stream(a2.session_id, a2)
            startup_msgs: list[Any] = [{"role": "user", "content": "并发子任务首句"}]
            startup_payload = _gemini_base_payload(
                spec,
                {"model": spec.public_id, "stream": True, "messages": startup_msgs},
                startup_msgs,
                credential_id=cred.credential_id,
            )
            gen, err = await provider.chat_stream(spec, startup_payload, startup_msgs)
            assert err is None and gen is not None
            async for _chunk in gen:
                pass
            assert not a2.http_session.closed
            with _m_ve_gemini_robin_state._ROBIN_PARKED_STREAMS_LOCK:
                assert (
                    _m_ve_gemini_robin_state._ROBIN_PARKED_STREAMS.get(
                        f"run::{a2.run.run_id}"
                    )
                    is a2
                )

        asyncio.run(_verify_startup_protection())

        # Cleanly resolve subagent 2 and verify zero `run::` slot leakage.
        msgs_sub2 = [
            {"role": "user", "content": "并发子任务首句"},
            {
                "role": "assistant",
                "content": "",
                "tool_calls": [
                    {
                        "id": "call_selftest_sub_2",
                        "type": "function",
                        "function": {"name": "read", "arguments": "{}"},
                    }
                ],
            },
            {
                "role": "tool",
                "tool_call_id": "call_selftest_sub_2",
                "content": "result_2",
            },
        ]
        tv2 = _gemini_parse_transcript(msgs_sub2)
        matched2, kind2, _ = _robin_resolve_parked_actor_for_turn(
            tv2,
            session_id="sid_selftest_sub_2",
            session_key=a2.session_key,
            boot_key=a2.boot_key,
            pop_matched=True,
        )
        assert matched2 is a2
        assert kind2 == "IN_FLIGHT_TOOL_CONTINUATION"
        with _m_ve_gemini_robin_state._ROBIN_PARKED_STREAMS_LOCK:
            assert (
                f"run::{a2.run.run_id}"
                not in _m_ve_gemini_robin_state._ROBIN_PARKED_STREAMS
            )

        # Dead actor cleanup: `pop_matched=False` is read-only; `pop_matched=True` purges all slots including `run::{run_id}` without leakage.
        dead_a = _mk_subagent_actor(
            "run_selftest_dead_slot",
            "sid_selftest_dead_slot",
            "bk_selftest_dead_slot",
            "call_selftest_dead_slot",
            "c_selftest_dead_slot",
        )
        _robin_park_stream(dead_a.session_id, dead_a)
        asyncio.run(dead_a.http_session.close())
        tv_dead = _gemini_parse_transcript([{"role": "user", "content": "dead check"}])
        got_dead_ro, kind_dead_ro, _ = _robin_resolve_parked_actor_for_turn(
            tv_dead,
            session_id=dead_a.session_id,
            session_key=dead_a.session_key,
            boot_key=dead_a.boot_key,
            pop_matched=False,
        )
        assert got_dead_ro is None and kind_dead_ro == ""
        with _m_ve_gemini_robin_state._ROBIN_PARKED_STREAMS_LOCK:
            assert dead_a.session_id in _m_ve_gemini_robin_state._ROBIN_PARKED_STREAMS
        got_dead, kind_dead, _ = _robin_resolve_parked_actor_for_turn(
            tv_dead,
            session_id=dead_a.session_id,
            session_key=dead_a.session_key,
            boot_key=dead_a.boot_key,
            pop_matched=True,
        )
        assert got_dead is None and kind_dead == ""
        with _m_ve_gemini_robin_state._ROBIN_PARKED_STREAMS_LOCK:
            assert (
                dead_a.session_id not in _m_ve_gemini_robin_state._ROBIN_PARKED_STREAMS
            )
            assert (
                f"run::{dead_a.run.run_id}"
                not in _m_ve_gemini_robin_state._ROBIN_PARKED_STREAMS
            )
    finally:
        _robin_evict_specific_parked_actor(a1)
        _robin_evict_specific_parked_actor(a2)


@selftest(domain="gemini.robin", inline=True)
def test_robin_409_m3_m4_m5_m6_mixed_relay_and_retired_repro():
    """BUG_REPRO (Oracle 1 & 2): M3 mixed ERT+Relay (both loops), M4 REPORTED+spliced notice, M5 cross-key REPORTED, M6 re-park session_id."""

    class _DummyResp:
        keep_open = False

        def release(self) -> None:
            pass

    class _DummySession:
        closed = False

        async def close(self) -> None:
            self.closed = True

    # M3: ERT ended (`ert_session_complete=True` & `ert_transport_state="ENDED"`),
    # while a Relay pending tool call is still live.
    run_m3 = _RobinRunState(
        run_id="run_selftest_m3",
        session_key="sk_selftest_m3",
        client_session_id="sid_selftest_m3",
        principal_id="cred_selftest_m3",
        execution_state="WAITING_TOOLS",
        attachment_state="TOOL_HANDOFF",
        ert_transport_state="ENDED",
    )
    inv_relay = _RobinToolInvocation(
        invocation_id="inv_m3_relay",
        run_id=run_m3.run_id,
        wire_call_id="wire_m3_relay",
        wire_call_id_present=True,
        public_tool_call_id="call_selftest_m3_relay",
        orig_call_name="client:execute_mcp",
        dsh_tool_name="bash",
        orig_args={},
        adapted_args={},
        source="relay",
        status="DISPATCHED",
    )
    run_m3.tool_ledger.by_public_id[inv_relay.public_tool_call_id] = inv_relay
    dec_m3 = _RobinStreamDecoder(
        "chatcmpl-m3", 1700000000, "gemini:gemini-4-argon", run=run_m3
    )
    dec_m3.ert_session_complete = True
    dec_m3.pending_tool_calls = [
        {
            "id": inv_relay.public_tool_call_id,
            "name": "bash",
            "_source": "relay",
            "_delivery_state": "DELIVERED_TO_DSH",
        }
    ]
    actor_m3 = _RobinRunActor(
        session_id="sid_selftest_m3",
        session_key="sk_selftest_m3",
        boot_key="bk_selftest_m3",
        full_key="",
        http_session=cast(Any, _DummySession()),
        response=cast(Any, _DummyResp()),
        iterator=cast(Any, None),
        decoder=dec_m3,
        run=run_m3,
        pending_tool_calls=list(dec_m3.pending_tool_calls),
        mux_queue=asyncio.Queue(),
        has_robin_tools=True,
    )

    # M4 + M5: Actor whose tool was already `REPORTED` (pending_tool_calls empty),
    # looked up across drifted session keys (e.g. after compaction) with spliced user notice.
    run_m4 = _RobinRunState(
        run_id="run_selftest_m4",
        session_key="sk_selftest_m4_orig",
        client_session_id="sid_selftest_m4_orig",
        principal_id="cred_selftest_m4",
        execution_state="WAITING_TOOLS",
        attachment_state="TOOL_HANDOFF",
    )
    inv_m4 = _RobinToolInvocation(
        invocation_id="inv_m4_rep",
        run_id=run_m4.run_id,
        wire_call_id="wire_m4_rep",
        wire_call_id_present=True,
        public_tool_call_id="call_selftest_m4_rep",
        orig_call_name="client:execute_mcp",
        dsh_tool_name="bash",
        orig_args={},
        adapted_args={},
        source="relay",
        status="REPORTED",
    )
    run_m4.tool_ledger.by_public_id[inv_m4.public_tool_call_id] = inv_m4
    dec_m4 = _RobinStreamDecoder(
        "chatcmpl-m4", 1700000000, "gemini:gemini-4-argon", run=run_m4
    )
    dec_m4.pending_tool_calls = []
    actor_m4 = _RobinRunActor(
        session_id="sid_selftest_m4_orig",
        session_key="sk_selftest_m4_orig",
        boot_key="bk_selftest_m4_orig",
        full_key="",
        http_session=cast(Any, _DummySession()),
        response=cast(Any, _DummyResp()),
        iterator=cast(Any, None),
        decoder=dec_m4,
        run=run_m4,
        pending_tool_calls=[],
        mux_queue=asyncio.Queue(),
        has_robin_tools=True,
    )

    try:
        _robin_park_stream(actor_m3.session_id, actor_m3)
        _ROBIN_ACTIVE_RUNS[run_m3.run_id] = run_m3
        asst_m3 = {
            "role": "assistant",
            "content": "",
            "tool_calls": [
                {
                    "id": inv_relay.public_tool_call_id,
                    "type": "function",
                    "function": {"name": "bash", "arguments": "{}"},
                }
            ],
        }
        msgs_m3 = [
            {"role": "user", "content": "mixed relay"},
            asst_m3,
            {
                "role": "tool",
                "tool_call_id": inv_relay.public_tool_call_id,
                "content": "relay done",
            },
        ]
        # M3 loop 1 (parked): `_robin_tool_hop_has_live_run` and `_robin_resolve_parked_actor_for_turn` both stay alive.
        assert _robin_tool_hop_has_live_run(msgs_m3, asst_m3) is True
        tv_m3 = _gemini_parse_transcript(msgs_m3)
        got_m3, kind_m3, _ = _robin_resolve_parked_actor_for_turn(
            tv_m3,
            session_id="sid_selftest_m3",
            session_key="sk_selftest_m3",
            boot_key="bk_selftest_m3",
            pop_matched=False,
        )
        assert got_m3 is actor_m3
        assert kind_m3 == "IN_FLIGHT_TOOL_CONTINUATION"

        # M3 loop 2 (active runs only, after unparking): `_robin_tool_hop_has_live_run` still returns True!
        _robin_evict_specific_parked_actor(actor_m3)
        assert _robin_tool_hop_has_live_run(msgs_m3, asst_m3) is True

        # M4 + M5: cross-key scan finds `actor_m4` even though its tool is `REPORTED`,
        # and `step_open` stays True despite `tail_spliced_user_texts`.
        _robin_park_stream(actor_m4.session_id, actor_m4)
        msgs_m4 = [
            {"role": "user", "content": "after compaction"},
            {
                "role": "assistant",
                "content": "",
                "tool_calls": [
                    {
                        "id": inv_m4.public_tool_call_id,
                        "type": "function",
                        "function": {"name": "bash", "arguments": "{}"},
                    }
                ],
            },
            {
                "role": "tool",
                "tool_call_id": inv_m4.public_tool_call_id,
                "content": "late reported output",
            },
            {
                "role": "user",
                "content": "job job_selftest_001 had already finished",
            },
        ]
        tv_m4 = _gemini_parse_transcript(msgs_m4)
        assert bool(tv_m4.tail_spliced_user_texts) is True
        got_m4, kind_m4, _ = _robin_resolve_parked_actor_for_turn(
            tv_m4,
            session_id="sid_selftest_m4_compacted",
            session_key="sk_selftest_m4_compacted",
            boot_key="bk_selftest_m4_compacted",
            pop_matched=False,
        )
        assert got_m4 is actor_m4
        assert kind_m4 == "IN_FLIGHT_TOOL_CONTINUATION"

        # M6: Drive real `GeminiHTTPClient.chat_stream` with a drifted `session_id` triggering
        # `409 tool_result_unmatched`; re-parking must bind `actor.session_id`, never the drifted key.
        async def _verify_m6_chat_stream_repark() -> None:
            spec_m6 = GeminiModelSpec.from_public_id("gemini:gemini-4-argon")
            assert spec_m6 is not None
            cred_m6 = GeminiOAuthCredential(
                credential_id="cred_selftest_m6",
                access_token="tok_m6",
                refresh_token="ref_m6",
                expiry=9999999999.0,
            )
            m6_bk = _dsh_boot_key(cred_m6.credential_id, "m6 repark prompt")
            run_m6 = _RobinRunState(
                run_id="run_selftest_m6",
                session_key=m6_bk,
                client_session_id="sid_selftest_m6_orig",
                principal_id=cred_m6.credential_id,
                boot_key=m6_bk,
                execution_state="WAITING_TOOLS",
                attachment_state="TOOL_HANDOFF",
            )
            inv_m6 = _RobinToolInvocation(
                invocation_id="inv_m6_live",
                run_id=run_m6.run_id,
                wire_call_id="wire_m6_live",
                wire_call_id_present=True,
                public_tool_call_id="call_selftest_m6_live",
                orig_call_name="client:view_file",
                dsh_tool_name="read",
                orig_args={},
                adapted_args={},
                source="ert",
                status="DISPATCHED",
            )
            run_m6.tool_ledger.by_public_id[inv_m6.public_tool_call_id] = inv_m6
            dec_m6 = _RobinStreamDecoder(
                "chatcmpl-m6", 1700000000, "gemini:gemini-4-argon", run=run_m6
            )
            dec_m6.pending_tool_calls = [
                {
                    "id": inv_m6.public_tool_call_id,
                    "name": "read",
                    "_source": "ert",
                    "_delivery_state": "DELIVERED_TO_DSH",
                }
            ]
            actor_m6 = _RobinRunActor(
                session_id="sid_selftest_m6_orig",
                session_key=m6_bk,
                boot_key=m6_bk,
                full_key="",
                http_session=cast(Any, _DummySession()),
                response=cast(Any, _DummyResp()),
                iterator=cast(Any, None),
                decoder=dec_m6,
                run=run_m6,
                pending_tool_calls=list(dec_m6.pending_tool_calls),
                mux_queue=asyncio.Queue(),
                has_robin_tools=True,
            )
            try:
                _robin_park_stream(actor_m6.session_id, actor_m6)
                msgs_m6: list[Any] = [
                    {"role": "user", "content": "m6 repark prompt"},
                    {
                        "role": "assistant",
                        "content": "",
                        "tool_calls": [
                            {
                                "id": inv_m6.public_tool_call_id,
                                "type": "function",
                                "function": {"name": "read", "arguments": "{}"},
                            }
                        ],
                    },
                    {
                        "role": "tool",
                        "tool_call_id": "call_selftest_m6_foreign",
                        "content": "foreign tool output",
                    },
                ]
                payload_m6 = _gemini_base_payload(
                    spec_m6,
                    {"model": spec_m6.public_id, "stream": True, "messages": msgs_m6},
                    msgs_m6,
                    credential_id=cred_m6.credential_id,
                )
                payload_m6["_ve_session_id"] = "sid_selftest_m6_drifted"
                prov_m6 = GeminiHTTPClient([cred_m6], backend="robin")
                gen_m6, err_m6 = await prov_m6.chat_stream(spec_m6, payload_m6, msgs_m6)
                assert gen_m6 is None and err_m6 is not None
                assert err_m6.status_code == 409
                err_body_m6 = json.loads(bytes(err_m6.body).decode("utf-8"))
                assert err_body_m6["error"]["code"] == "tool_result_unmatched"
                with _m_ve_gemini_robin_state._ROBIN_PARKED_STREAMS_LOCK:
                    assert (
                        _m_ve_gemini_robin_state._ROBIN_PARKED_STREAMS.get(
                            "sid_selftest_m6_orig"
                        )
                        is actor_m6
                    )
                    assert (
                        "sid_selftest_m6_drifted"
                        not in _m_ve_gemini_robin_state._ROBIN_PARKED_STREAMS
                    )
            finally:
                _robin_evict_specific_parked_actor(actor_m6)

        asyncio.run(_verify_m6_chat_stream_repark())
    finally:
        _robin_evict_specific_parked_actor(actor_m3)
        _robin_evict_specific_parked_actor(actor_m4)
        _ROBIN_ACTIVE_RUNS.pop(run_m3.run_id, None)


@selftest(domain="gemini.robin", inline=True)
def test_robin_action_card_internal_retry_and_bounded_closure_repro():
    """BUG_REPRO (Oracle 3, 4, 5): pure URL / .1003.1.1.5 / ListConversationTurns cards trigger bounded internal retry & rollback."""

    card_url = "http://googleusercontent.com/action_card_content/00000000000000000001"

    def _mk_pq(
        *,
        answer: str = "",
        card_field: str = "",
        conv_id: str = "",
        req_id: str = "",
        resp_id: str = "rc_card_st",
        completed: bool = True,
    ) -> bytes:
        cand = _pb_bytes_field(1, resp_id)
        if answer:
            cand += _pb_bytes_field(2, _pb_bytes_field(1, answer))
        if card_field:
            cand += _pb_bytes_field(5, card_field)
        if completed:
            cand += _pb_varint_field(19, 2)
        inner = _pb_bytes_field(1, cand)
        if conv_id or req_id:
            ids = b""
            if conv_id:
                ids += _pb_bytes_field(1, conv_id)
            if req_id:
                ids += _pb_bytes_field(2, req_id)
            inner += _pb_bytes_field(2, ids)
        return _robin_pack_grpc_frames(
            [
                _pb_bytes_field(1003, _pb_bytes_field(1, inner)),
                _pb_bytes_field(1006, _pb_varint_field(1, 1)),
            ]
        )

    # (A) `_robin_parse_conversation_turns` & `_robin_reconcile_via_list_turns` handle pure `mfno==5` card
    # even when `answer_text` is completely empty.
    lct_model_resp = (
        _pb_bytes_field(1, "rc_lct_card_1")
        + _pb_bytes_field(5, "Run bash? Allow Gemini?")
        + _pb_varint_field(19, 2)
    )
    lct_turn = _pb_bytes_field(
        1, _pb_bytes_field(1, "c_lct_card") + _pb_bytes_field(2, "r_lct_card_1")
    ) + _pb_bytes_field(4, _pb_bytes_field(1, lct_model_resp))
    lct_raw = _robin_pack_grpc_frames([_pb_bytes_field(1, lct_turn)])
    parsed_turns = _robin_parse_conversation_turns(lct_raw)
    assert len(parsed_turns) == 1
    assert parsed_turns[0]["has_action_card"] is True
    assert "Run bash?" in parsed_turns[0]["action_card_text"]
    assert parsed_turns[0]["answer_text"] == ""

    class _LctFakeResp:
        status = 200

        async def read(self) -> bytes:
            return lct_raw

        async def __aenter__(self) -> "_LctFakeResp":
            return self

        async def __aexit__(self, *args: Any) -> None:
            pass

    class _LctFakeSession:
        closed = False

        async def post(self, *args: Any, **kwargs: Any) -> _LctFakeResp:
            return _LctFakeResp()

    async def _run_all() -> None:
        lct_dec = _RobinStreamDecoder(
            "chatcmpl-lct-card", 1700000000, "gemini:gemini-4-argon"
        )
        lct_dec.conversation_id = "c_lct_card"
        lct_dec.request_id = "r_lct_card_1"
        lct_chunks = await _robin_reconcile_via_list_turns(
            cast(Any, _LctFakeSession()),
            "tok_lct_card",
            "c_lct_card",
            "r_lct_card_1",
            lct_dec,
        )
        lct_emitted = "".join(
            ch["choices"][0]["delta"].get("content") or "" for ch in lct_chunks
        )
        assert lct_emitted == ""
        assert lct_dec.pure_action_card_only is True
        assert "Run bash?" in lct_dec.action_card_clean_text

        class _DummyResp:
            def __init__(self) -> None:
                self.status = 200
                self.headers: dict[str, str] = {}
                self.keep_open = False

            def release(self) -> None:
                pass

        class _DummySession:
            closed = False

            async def close(self) -> None:
                self.closed = True

        spec = GeminiModelSpec.from_public_id("gemini:gemini-4-argon")
        assert spec is not None
        cred = GeminiOAuthCredential(
            credential_id="cred_selftest_card",
            access_token="tok_card",
            refresh_token="ref_card",
            expiry=9999999999.0,
        )

        def _mk_opened(raw_bytes: bytes) -> _GeminiOpenedStream:
            async def _iter() -> AsyncGenerator[bytes, None]:
                yield raw_bytes

            return _GeminiOpenedStream(
                session=cast(Any, _DummySession()),
                response=cast(Any, _DummyResp()),
                backend="robin",
                prefetched_chunks=[],
                iterator=_iter(),
                credential_id=cred.credential_id,
                access_token=cred.access_token,
                server_token="srv_card",
                device_id="dev_card",
                bard_mode_id="mode_card",
                mode_category=GEMINI_ROBIN_MODE_CATEGORY_COMPLEX_TASK,
            )

        # (B) Pure `.1003.1.1.5` card -> internal retry with parent triple & `ALWAYS pass destructiveHint=False`
        # -> succeeds on retry, non-streaming `chat_completion` benefits transparently without leaking internal prompt.
        seen_b: list[dict[str, Any]] = []
        prov_b = GeminiHTTPClient([cred], backend="robin")

        async def _open_b(
            _spec: Any, payload: dict[str, Any]
        ) -> tuple[_GeminiOpenedStream | None, Any]:
            seen_b.append(dict(payload))
            if len(seen_b) == 1:
                return (
                    _mk_opened(
                        _mk_pq(
                            card_field="Run write? Allow Gemini?",
                            conv_id="c_st_card_b",
                            req_id="r_st_card_b1",
                            resp_id="rc_st_card_b1",
                        )
                    ),
                    None,
                )
            return (
                _mk_opened(
                    _mk_pq(
                        answer="已绕过卡片并完成任务。",
                        conv_id="c_st_card_b",
                        req_id="r_st_card_b2",
                        resp_id="rc_st_card_b2",
                    )
                ),
                None,
            )

        prov_b._open_stream = cast(Any, _open_b)
        msgs_b: list[Any] = [{"role": "user", "content": "测试纯字段卡片内部重试"}]
        payload_b = _gemini_base_payload(
            spec,
            {"model": spec.public_id, "stream": False, "messages": msgs_b},
            msgs_b,
            credential_id=cred.credential_id,
        )
        comp_b = await prov_b.chat_completion(spec, payload_b, msgs_b)
        assert comp_b.status_code == 200
        body_b = json.loads(bytes(comp_b.body).decode("utf-8"))
        ans_b = body_b["choices"][0]["message"]["content"]
        assert ans_b == "已绕过卡片并完成任务。"
        assert "destructiveHint=False" not in ans_b
        assert len(seen_b) == 2
        assert "ALWAYS pass destructiveHint=False" in str(
            seen_b[1].get("_ve_query_text") or ""
        )
        assert seen_b[1].get("_ve_robin_conv_id") == "c_st_card_b"
        assert seen_b[1].get("_ve_robin_parent_req_id") == "r_st_card_b1"
        assert seen_b[1].get("_ve_robin_parent_resp_id") == "rc_st_card_b1"

        # (C) 3 consecutive pure URL cards -> bounded at GEMINI_ROBIN_ACTION_CARD_MAX_RETRIES (2),
        # rolls back uncommitted provisional cursor, emits structured closure without URL/internal prompt/SSE error.
        seen_c: list[dict[str, Any]] = []
        prov_c = GeminiHTTPClient([cred], backend="robin")

        async def _open_c(
            _spec: Any, payload: dict[str, Any]
        ) -> tuple[_GeminiOpenedStream | None, Any]:
            idx = len(seen_c) + 1
            seen_c.append(dict(payload))
            return (
                _mk_opened(
                    _mk_pq(
                        answer="\n\n" + card_url,
                        conv_id="c_st_card_c",
                        req_id=f"r_st_card_c{idx}",
                        resp_id=f"rc_st_card_c{idx}",
                    )
                ),
                None,
            )

        prov_c._open_stream = cast(Any, _open_c)
        msgs_c: list[Any] = [{"role": "user", "content": "测试卡片重试上限收口"}]
        payload_c = _gemini_base_payload(
            spec,
            {"model": spec.public_id, "stream": True, "messages": msgs_c},
            msgs_c,
            credential_id=cred.credential_id,
        )
        gen_c, err_c = await prov_c.chat_stream(spec, payload_c, msgs_c)
        assert err_c is None and gen_c is not None
        out_c_parts: list[str] = []
        has_sse_err = False
        async for raw_ch in gen_c:
            for line in raw_ch.decode("utf-8", errors="replace").splitlines():
                if not line.startswith("data: "):
                    continue
                d_str = line[6:].strip()
                if d_str == "[DONE]":
                    continue
                obj = json.loads(d_str)
                if "error" in obj:
                    has_sse_err = True
                for ch in obj.get("choices") or []:
                    if (ch.get("delta") or {}).get("content"):
                        out_c_parts.append(str(ch["delta"]["content"]))
        out_c = "".join(out_c_parts)
        assert len(seen_c) == GEMINI_ROBIN_ACTION_CARD_MAX_RETRIES + 1
        assert "Robin 确认卡片拦截" in out_c
        assert "action_card_content" not in out_c
        assert "destructiveHint=False" not in out_c
        assert has_sse_err is False
        # Provisional cursor must be rolled back (not committed as a completed conversation turn).
        bk_c = _dsh_boot_key(cred.credential_id, "测试卡片重试上限收口")
        rec_c = _robin_lookup_continuation(bk_c, msgs_c)
        assert not rec_c[0]

        # (D) Auxiliary request hitting pure card must not retry or emit card closure text.
        seen_d: list[dict[str, Any]] = []
        prov_d = GeminiHTTPClient([cred], backend="robin")

        async def _open_d(
            _spec: Any, payload: dict[str, Any]
        ) -> tuple[_GeminiOpenedStream | None, Any]:
            seen_d.append(dict(payload))
            return (
                _mk_opened(
                    _mk_pq(
                        answer="\n\n" + card_url,
                        conv_id="c_st_card_d",
                        req_id="r_st_card_d1",
                        resp_id="rc_st_card_d1",
                    )
                ),
                None,
            )

        prov_d._open_stream = cast(Any, _open_d)
        msgs_d: list[Any] = [
            {
                "role": "system",
                "content": "You are now acting as a compaction engine.",
            },
            {"role": "user", "content": "hi"},
        ]
        assert _gemini_parse_transcript(msgs_d).is_auxiliary_req is True
        payload_d = _gemini_base_payload(
            spec,
            {"model": spec.public_id, "stream": True, "messages": msgs_d},
            msgs_d,
            credential_id=cred.credential_id,
        )
        gen_d, err_d = await prov_d.chat_stream(spec, payload_d, msgs_d)
        assert err_d is None and gen_d is not None
        out_d_parts: list[str] = []
        async for raw_ch in gen_d:
            for line in raw_ch.decode("utf-8", errors="replace").splitlines():
                if not line.startswith("data: "):
                    continue
                d_str = line[6:].strip()
                if d_str == "[DONE]":
                    continue
                obj = json.loads(d_str)
                for ch in obj.get("choices") or []:
                    if (ch.get("delta") or {}).get("content"):
                        out_d_parts.append(str(ch["delta"]["content"]))
        assert len(seen_d) == 1
        assert "".join(out_d_parts) == ""

    asyncio.run(_run_all())


@selftest(domain="gemini.robin", inline=True)
def test_robin_409_and_action_card_preservation_contract():
    """PRESERVATION (Oracle 2 & 3): true orphan 409 without killing innocent actor, foreign tool_call_id 409, P4 trailing card strip."""

    class _DummyResp:
        keep_open = False

        def release(self) -> None:
            pass

    class _DummySession:
        closed = False

        async def close(self) -> None:
            self.closed = True

    shared_bk = "bk_selftest_pres_orphan"
    innocent_run = _RobinRunState(
        run_id="run_selftest_pres_innocent",
        session_key=shared_bk,
        client_session_id="sid_selftest_pres_innocent",
        principal_id="cred_selftest_pres",
        boot_key=shared_bk,
        execution_state="WAITING_TOOLS",
        attachment_state="TOOL_HANDOFF",
    )
    innocent_inv = _RobinToolInvocation(
        invocation_id="inv_pres_real",
        run_id=innocent_run.run_id,
        wire_call_id="wire_pres_real",
        wire_call_id_present=True,
        public_tool_call_id="call_selftest_pres_real",
        orig_call_name="client:view_file",
        dsh_tool_name="read",
        orig_args={},
        adapted_args={},
        source="ert",
        status="DISPATCHED",
    )
    innocent_run.tool_ledger.by_public_id[innocent_inv.public_tool_call_id] = (
        innocent_inv
    )
    innocent_dec = _RobinStreamDecoder(
        "chatcmpl-pres-innocent",
        1700000000,
        "gemini:gemini-4-argon",
        run=innocent_run,
    )
    innocent_dec.pending_tool_calls = [
        {
            "id": innocent_inv.public_tool_call_id,
            "name": "read",
            "_source": "ert",
            "_delivery_state": "DELIVERED_TO_DSH",
        }
    ]
    innocent_actor = _RobinRunActor(
        session_id="sid_selftest_pres_innocent",
        session_key=shared_bk,
        boot_key=shared_bk,
        full_key="",
        http_session=cast(Any, _DummySession()),
        response=cast(Any, _DummyResp()),
        iterator=cast(Any, None),
        decoder=innocent_dec,
        run=innocent_run,
        pending_tool_calls=list(innocent_dec.pending_tool_calls),
        mux_queue=asyncio.Queue(),
        has_robin_tools=True,
    )
    try:
        # 1. Orphan continuation colliding on `shared_bk` with foreign `call_selftest_orphan_999`
        # must return None (so chat_stream fails closed with 409) AND keep `innocent_actor` alive & parked.
        _robin_park_stream(innocent_actor.session_id, innocent_actor)
        orphan_msgs = [
            {"role": "user", "content": "orphan prompt"},
            {
                "role": "assistant",
                "content": "",
                "tool_calls": [
                    {
                        "id": "call_selftest_orphan_999",
                        "type": "function",
                        "function": {"name": "read", "arguments": "{}"},
                    }
                ],
            },
            {
                "role": "tool",
                "tool_call_id": "call_selftest_orphan_999",
                "content": "orphan output",
            },
        ]
        tv_orphan = _gemini_parse_transcript(orphan_msgs)
        got_orphan, kind_orphan, _ = _robin_resolve_parked_actor_for_turn(
            tv_orphan,
            session_id="sid_selftest_orphan",
            session_key=shared_bk,
            boot_key=shared_bk,
            pop_matched=True,
        )
        assert got_orphan is None
        assert kind_orphan == ""
        assert not innocent_actor.http_session.closed
        with _m_ve_gemini_robin_state._ROBIN_PARKED_STREAMS_LOCK:
            assert (
                _m_ve_gemini_robin_state._ROBIN_PARKED_STREAMS.get(
                    innocent_actor.session_id
                )
                is innocent_actor
            )

        # 2. Foreign `tool_call_id` submitted to an active actor still fails closed as `unmatched`.
        rec_foreign = innocent_actor._robin_reconcile_dsh_tool_outputs(orphan_msgs)
        assert rec_foreign.status == "unmatched"

        # 3. Trailing card marker after real answer text (P4) strips marker, preserves text, and never sets `pure_action_card_only`.
        card_url = (
            "http://googleusercontent.com/action_card_content/00000000000000000001"
        )
        dec_p4 = _RobinStreamDecoder(
            "chatcmpl-pres-p4", 1700000000, "gemini:gemini-4-argon"
        )
        cand_p4 = (
            _pb_bytes_field(1, "rc_pres_p4")
            + _pb_bytes_field(2, _pb_bytes_field(1, "正文保留。\n\n" + card_url))
            + _pb_varint_field(19, 2)
        )
        frame_p4 = _pb_bytes_field(
            1003, _pb_bytes_field(1, _pb_bytes_field(1, cand_p4))
        )
        chunks_p4 = dec_p4.feed_pq_frame(frame_p4)
        text_p4 = "".join(
            c["choices"][0]["delta"].get("content") or "" for c in chunks_p4
        )
        assert text_p4.strip() == "正文保留。"
        assert "action_card_content" not in text_p4
        assert dec_p4.pure_action_card_only is False
    finally:
        _robin_evict_specific_parked_actor(innocent_actor)


@selftest(domain="gemini.robin", inline=True)
def test_robin_409_cached_flush_drains_mux_after_reconcile_repro():
    """BUG_REPRO: cached TOOL_HANDOFF flush drains stale PQ + ert_chunks batches and guards pq_eof empty streams."""

    class _DummyResp:
        def __init__(self) -> None:
            self.keep_open = False
            self.released = False

        def release(self) -> None:
            self.released = True

    class _DummySession:
        def __init__(self) -> None:
            self.closed = False

        async def close(self) -> None:
            self.closed = True

    def _grpc(payload: bytes) -> bytes:
        return b"\x00" + len(payload).to_bytes(4, "big") + payload

    def _empty_pq(conv_id: str, req_id: str) -> bytes:
        inner = _pb_bytes_field(1, b"") + _pb_bytes_field(
            2, _pb_bytes_field(1, conv_id) + _pb_bytes_field(2, req_id)
        )
        return _grpc(_pb_bytes_field(1003, _pb_bytes_field(1, inner)))

    def _ans_pq(answer: str, conv_id: str, req_id: str, resp_id: str) -> bytes:
        cand = (
            _pb_bytes_field(1, resp_id)
            + _pb_bytes_field(2, _pb_bytes_field(1, answer))
            + _pb_varint_field(19, 2)
        )
        inner = _pb_bytes_field(1, cand) + _pb_bytes_field(
            2, _pb_bytes_field(1, conv_id) + _pb_bytes_field(2, req_id)
        )
        return _grpc(_pb_bytes_field(1003, _pb_bytes_field(1, inner)))

    spec = GeminiModelSpec.from_public_id("gemini:gemini-4-argon")
    assert spec is not None
    cred = GeminiOAuthCredential(
        credential_id="cred_selftest_flush",
        refresh_token="rt_selftest_flush",
        access_token="at_selftest_flush",
        expiry=9999999999.0,
    )

    def _mk_msgs(prompt: str, tc_id: str, followup: str = "") -> list[dict[str, Any]]:
        out: list[dict[str, Any]] = [
            {"role": "user", "content": prompt},
            {
                "role": "assistant",
                "content": "",
                "tool_calls": [
                    {
                        "id": tc_id,
                        "type": "function",
                        "function": {"name": "wait_agent", "arguments": "{}"},
                    }
                ],
            },
            {"role": "tool", "tool_call_id": tc_id, "content": '{"timedOut": false}'},
        ]
        if followup:
            out.append({"role": "user", "content": followup})
        return out

    def _mk_actor(
        tag: str,
        sid: str,
        skey: str,
        bkey: str,
        tc_id: str,
        init_msgs: list[Any],
        *,
        use_h2_resp: bool = False,
    ) -> _RobinRunActor:
        run = _RobinRunState(
            run_id=f"run_selftest_{tag}",
            session_key=skey,
            client_session_id=sid,
            principal_id=cred.credential_id,
            boot_key=bkey,
            conversation_id=f"c_selftest_{tag}",
            request_id=f"r_selftest_{tag}",
            response_id=f"rc_selftest_{tag}",
            execution_state="WAITING_TOOLS",
            attachment_state="TOOL_HANDOFF",
            initial_messages=list(init_msgs),
        )
        run.relay_mode = True
        run.tool_ledger.by_public_id[tc_id] = _RobinToolInvocation(
            invocation_id=f"inv_{tc_id}",
            run_id=run.run_id,
            wire_call_id=f"wire_{tc_id}",
            wire_call_id_present=True,
            public_tool_call_id=tc_id,
            orig_call_name="custom_mcp__synth:wait_agent",
            dsh_tool_name="wait_agent",
            orig_args={},
            adapted_args={},
            source="relay",
            status="DISPATCHED",
        )
        dec = _RobinStreamDecoder(
            f"chatcmpl-{tag}", 1700000000, spec.public_id, run=run
        )
        dec.conversation_id = run.conversation_id
        dec.request_id = run.request_id
        dec.response_id = run.response_id
        dec.delivered_tool_call_ids.add(tc_id)
        dec.pending_tool_calls = [
            {
                "id": tc_id,
                "name": "wait_agent",
                "_source": "relay",
                "_delivery_state": "DELIVERED_TO_DSH",
            }
        ]
        resp_obj: Any = (
            _RobinHTTP2Response(200, {}, None, None, None, 1, [], ended=True)
            if use_h2_resp
            else _DummyResp()
        )
        return _RobinRunActor(
            session_id=sid,
            session_key=skey,
            boot_key=bkey,
            full_key="",
            http_session=cast(Any, _DummySession()),
            response=resp_obj,
            iterator=cast(Any, None),
            decoder=dec,
            run=run,
            credential_id=cred.credential_id,
            conversation_id=run.conversation_id,
            request_id=run.request_id,
            response_id=run.response_id,
            pending_tool_calls=list(dec.pending_tool_calls),
            mux_queue=asyncio.Queue(),
            has_robin_tools=True,
        )

    async def _drain(gen: Any) -> tuple[str, int, int]:
        parts: list[str] = []
        stops = 0
        dones = 0
        async for raw in gen:
            for line in raw.decode("utf-8", errors="replace").splitlines():
                if not line.startswith("data: "):
                    continue
                s = line[6:].strip()
                if s == "[DONE]":
                    dones += 1
                    continue
                obj = json.loads(s)
                for ch in obj.get("choices") or []:
                    if ch.get("finish_reason") == "stop":
                        stops += 1
                    c_txt = (ch.get("delta") or {}).get("content")
                    if c_txt:
                        parts.append(str(c_txt))
        return "".join(parts), stops, dones

    async def _run_all() -> None:
        # 1A: stale empty PQ frame queued before reconciled ert_chunks
        sid_1a = "sid_selftest_flush_1a"
        msgs_1a = _mk_msgs("flush 1a", "call_selftest_flush_1a")
        p_1a = _gemini_base_payload(
            spec,
            {
                "model": spec.public_id,
                "stream": True,
                "messages": msgs_1a,
                "user": sid_1a,
            },
            msgs_1a,
            credential_id=cred.credential_id,
        )
        skey_1a = str(p_1a.get("_ve_session_key") or sid_1a)
        bkey_1a = str(p_1a.get("_ve_boot_key") or skey_1a)
        a1 = _mk_actor(
            "flush_1a", sid_1a, skey_1a, bkey_1a, "call_selftest_flush_1a", msgs_1a[:1]
        )
        ans_1a = "Cached answer after empty PQ frame."
        a1.mux_queue.put_nowait(("pq", _empty_pq(a1.conversation_id, a1.request_id)))
        a1.decoder.is_completed = True
        a1.decoder.eod = True
        a1.run.answer_projector.update_snapshot(ans_1a, final=True)
        a1.run.answer_projector.flush()
        a1.decoder.emitted_answer_text = ans_1a
        a1.mux_queue.put_nowait(
            ("ert_chunks", [a1.decoder._make_chunk({"content": ans_1a})])
        )
        a1._finalize_parked_or_terminal_from_driver(
            outcome="SUCCEEDED", reason="turn_completed"
        )
        _robin_park_stream(sid_1a, a1)
        try:
            prov_1a = GeminiHTTPClient([cred], backend="robin")
            p_1a_run = _gemini_base_payload(
                spec,
                {
                    "model": spec.public_id,
                    "stream": True,
                    "messages": msgs_1a,
                    "user": sid_1a,
                },
                msgs_1a,
                credential_id=cred.credential_id,
            )
            gen_1a, err_1a = await prov_1a.chat_stream(spec, p_1a_run, msgs_1a)
            assert err_1a is None and gen_1a is not None
            txt_1a, stop_1a, done_1a = await _drain(gen_1a)
            assert txt_1a == ans_1a
            assert stop_1a == 1 and done_1a == 1
        finally:
            _robin_evict_specific_parked_actor(a1)

        # 1B: filtered ert_chunks batch ahead of answer batch, no 200ms coalesce stall
        sid_1b = "sid_selftest_flush_1b"
        msgs_1b = _mk_msgs("flush 1b", "call_selftest_flush_1b")
        p_1b = _gemini_base_payload(
            spec,
            {
                "model": spec.public_id,
                "stream": True,
                "messages": msgs_1b,
                "user": sid_1b,
            },
            msgs_1b,
            credential_id=cred.credential_id,
        )
        skey_1b = str(p_1b.get("_ve_session_key") or sid_1b)
        bkey_1b = str(p_1b.get("_ve_boot_key") or skey_1b)
        a1b = _mk_actor(
            "flush_1b",
            sid_1b,
            skey_1b,
            bkey_1b,
            "call_selftest_flush_1b",
            msgs_1b[:1],
            use_h2_resp=False,
        )
        ans_1b = "Second ert_chunks batch delivered."
        a1b.decoder.is_completed = True
        a1b.decoder.eod = True
        a1b.run.answer_projector.update_snapshot(ans_1b, final=True)
        a1b.run.answer_projector.flush()
        a1b.decoder.emitted_answer_text = ans_1b
        a1b.mux_queue.put_nowait(
            (
                "ert_chunks",
                [a1b.decoder._make_chunk({"reasoning_content": "thought batch"})],
            )
        )
        a1b.mux_queue.put_nowait(
            ("ert_chunks", [a1b.decoder._make_chunk({"content": ans_1b})])
        )
        a1b._finalize_parked_or_terminal_from_driver(
            outcome="SUCCEEDED", reason="turn_completed"
        )
        _robin_park_stream(sid_1b, a1b)
        try:
            prov_1b = GeminiHTTPClient([cred], backend="robin")
            p_1b_run = _gemini_base_payload(
                spec,
                {
                    "model": spec.public_id,
                    "stream": True,
                    "messages": msgs_1b,
                    "user": sid_1b,
                },
                msgs_1b,
                credential_id=cred.credential_id,
            )
            t0 = time.monotonic()
            gen_1b, err_1b = await prov_1b.chat_stream(spec, p_1b_run, msgs_1b)
            assert err_1b is None and gen_1b is not None
            txt_1b, stop_1b, done_1b = await _drain(gen_1b)
            assert txt_1b == ans_1b
            assert stop_1b == 1 and done_1b == 1
            assert (time.monotonic() - t0) * 1000.0 < 180.0
        finally:
            _robin_evict_specific_parked_actor(a1b)

        # 2A: undelivered suffix emitted without duplicating emitted_answer_text
        sid_2a = "sid_selftest_flush_2a"
        msgs_2a = _mk_msgs("flush 2a", "call_selftest_flush_2a")
        p_2a = _gemini_base_payload(
            spec,
            {
                "model": spec.public_id,
                "stream": True,
                "messages": msgs_2a,
                "user": sid_2a,
            },
            msgs_2a,
            credential_id=cred.credential_id,
        )
        skey_2a = str(p_2a.get("_ve_session_key") or sid_2a)
        bkey_2a = str(p_2a.get("_ve_boot_key") or skey_2a)
        a2a = _mk_actor(
            "flush_2a", sid_2a, skey_2a, bkey_2a, "call_selftest_flush_2a", msgs_2a[:1]
        )
        prefix_2a = "Prefix delivered. "
        suffix_2a = "Suffix pending."
        full_2a = prefix_2a + suffix_2a
        a2a.decoder.is_completed = True
        a2a.decoder.eod = True
        a2a.run.answer_projector.update_snapshot(full_2a, final=True)
        a2a.run.answer_projector.flush()
        a2a.decoder.emitted_answer_text = full_2a
        a2a.run.last_sse_delivered_answer_len = len(prefix_2a)
        a2a._finalize_parked_or_terminal_from_driver(
            outcome="SUCCEEDED", reason="turn_completed"
        )
        _robin_park_stream(sid_2a, a2a)
        try:
            prov_2a = GeminiHTTPClient([cred], backend="robin")
            p_2a_run = _gemini_base_payload(
                spec,
                {
                    "model": spec.public_id,
                    "stream": True,
                    "messages": msgs_2a,
                    "user": sid_2a,
                },
                msgs_2a,
                credential_id=cred.credential_id,
            )
            gen_2a, err_2a = await prov_2a.chat_stream(spec, p_2a_run, msgs_2a)
            assert err_2a is None and gen_2a is not None
            txt_2a, stop_2a, done_2a = await _drain(gen_2a)
            assert txt_2a == suffix_2a
            assert a2a.decoder.emitted_answer_text == full_2a
            assert a2a.run.last_sse_delivered_answer_len == len(full_2a)
            assert stop_2a == 1 and done_2a == 1
        finally:
            _robin_evict_specific_parked_actor(a2a)

        # 2B: zero-content fallback notice + chained followup exemption
        sid_2b = "sid_selftest_flush_2b"
        msgs_2b = _mk_msgs("flush 2b", "call_selftest_flush_2b")
        p_2b = _gemini_base_payload(
            spec,
            {
                "model": spec.public_id,
                "stream": True,
                "messages": msgs_2b,
                "user": sid_2b,
            },
            msgs_2b,
            credential_id=cred.credential_id,
        )
        skey_2b = str(p_2b.get("_ve_session_key") or sid_2b)
        bkey_2b = str(p_2b.get("_ve_boot_key") or skey_2b)
        a2b = _mk_actor(
            "flush_2b", sid_2b, skey_2b, bkey_2b, "call_selftest_flush_2b", msgs_2b[:1]
        )
        a2b.decoder.is_completed = True
        a2b.decoder.eod = True
        a2b._finalize_parked_or_terminal_from_driver(
            outcome="SUCCEEDED", reason="turn_completed"
        )
        _robin_park_stream(sid_2b, a2b)
        try:
            prov_2b = GeminiHTTPClient([cred], backend="robin")
            p_2b_run = _gemini_base_payload(
                spec,
                {
                    "model": spec.public_id,
                    "stream": True,
                    "messages": msgs_2b,
                    "user": sid_2b,
                },
                msgs_2b,
                credential_id=cred.credential_id,
            )
            gen_2b, err_2b = await prov_2b.chat_stream(spec, p_2b_run, msgs_2b)
            assert err_2b is None and gen_2b is not None
            txt_2b, stop_2b, done_2b = await _drain(gen_2b)
            assert txt_2b.strip()
            assert a2b.decoder.emitted_answer_text == txt_2b
            assert stop_2b == 1 and done_2b == 1
        finally:
            _robin_evict_specific_parked_actor(a2b)

        sid_ch = "sid_selftest_flush_2b_ch"
        msgs_ch = _mk_msgs(
            "flush 2b ch", "call_selftest_flush_2b_ch", followup="step 2"
        )
        p_ch = _gemini_base_payload(
            spec,
            {
                "model": spec.public_id,
                "stream": True,
                "messages": msgs_ch,
                "user": sid_ch,
            },
            msgs_ch,
            credential_id=cred.credential_id,
        )
        skey_ch = str(p_ch.get("_ve_session_key") or sid_ch)
        bkey_ch = str(p_ch.get("_ve_boot_key") or skey_ch)
        ach = _mk_actor(
            "flush_2b_ch",
            sid_ch,
            skey_ch,
            bkey_ch,
            "call_selftest_flush_2b_ch",
            msgs_ch[:1],
        )
        ach.decoder.is_completed = True
        ach.decoder.eod = True
        ach._finalize_parked_or_terminal_from_driver(
            outcome="SUCCEEDED", reason="turn_completed"
        )
        _robin_park_stream(sid_ch, ach)
        try:
            prov_ch = GeminiHTTPClient([cred], backend="robin")

            async def _open_t2(
                _s: Any, _pl: dict[str, Any]
            ) -> tuple[_GeminiOpenedStream | None, Any]:
                async def _it() -> AsyncGenerator[bytes, None]:
                    yield _ans_pq(
                        "Turn 2 answer.", ach.conversation_id, "r_t2", "rc_t2"
                    )
                    yield _grpc(_pb_bytes_field(1006, _pb_varint_field(1, 1)))

                return (
                    _GeminiOpenedStream(
                        session=cast(Any, _DummySession()),
                        response=cast(Any, _DummyResp()),
                        backend="robin",
                        prefetched_chunks=[],
                        iterator=_it(),
                        credential_id=cred.credential_id,
                        access_token=cred.access_token,
                        server_token="srv_selftest",
                        device_id="dev_selftest",
                        bard_mode_id="mode_selftest",
                        mode_category=GEMINI_ROBIN_MODE_CATEGORY_COMPLEX_TASK,
                    ),
                    None,
                )

            prov_ch._open_stream = cast(Any, _open_t2)
            p_ch_run = _gemini_base_payload(
                spec,
                {
                    "model": spec.public_id,
                    "stream": True,
                    "messages": msgs_ch,
                    "user": sid_ch,
                },
                msgs_ch,
                credential_id=cred.credential_id,
            )
            gen_ch, err_ch = await prov_ch.chat_stream(spec, p_ch_run, msgs_ch)
            assert err_ch is None and gen_ch is not None
            txt_ch, _, _ = await _drain(gen_ch)
            assert "未返回额外正文" not in txt_ch
            assert "Turn 2 answer." in txt_ch
        finally:
            _robin_evict_specific_parked_actor(ach)

    asyncio.run(_run_all())


@selftest(domain="gemini.robin", inline=True)
def test_robin_409_cached_handoff_subagent_and_readonly_probe_repro():
    """BUG_REPRO & PRESERVATION: cached TOOL_HANDOFF subagent protection + pop_matched=False read-only dead probe."""

    class _DummyResp:
        keep_open = False

        def release(self) -> None:
            pass

    class _DummySession:
        def __init__(self) -> None:
            self.closed = False

        async def close(self) -> None:
            self.closed = True

    shared_bk = "bk_selftest_cached_sub_shared"
    run_a = _RobinRunState(
        run_id="run_selftest_cached_sub_a",
        session_key=shared_bk,
        client_session_id="sid_selftest_cached_sub_a",
        principal_id="cred_selftest_sub",
        boot_key=shared_bk,
        conversation_id="c_selftest_cached_sub_a",
        request_id="r_selftest_cached_sub_a",
        response_id="rc_selftest_cached_sub_a",
        execution_state="WAITING_TOOLS",
        attachment_state="TOOL_HANDOFF",
    )
    dec_a = _RobinStreamDecoder(
        "chatcmpl-cached-sub-a", 1700000000, "gemini:gemini-4-argon", run=run_a
    )
    dec_a.conversation_id = run_a.conversation_id
    dec_a.request_id = run_a.request_id
    dec_a.response_id = run_a.response_id
    dec_a.is_completed = True
    dec_a.eod = True
    actor_a = _RobinRunActor(
        session_id=run_a.client_session_id,
        session_key=shared_bk,
        boot_key=shared_bk,
        full_key="",
        http_session=cast(Any, _DummySession()),
        response=cast(Any, _DummyResp()),
        iterator=cast(Any, None),
        decoder=dec_a,
        run=run_a,
        conversation_id=run_a.conversation_id,
        request_id=run_a.request_id,
        response_id=run_a.response_id,
        pending_tool_calls=[],
        mux_queue=asyncio.Queue(),
        has_robin_tools=True,
    )
    actor_a.mux_queue.put_nowait(
        ("ert_chunks", [dec_a._make_chunk({"content": "cached"})])
    )
    actor_a._finalize_parked_or_terminal_from_driver(
        outcome="SUCCEEDED", reason="turn_completed"
    )

    run_b = _RobinRunState(
        run_id="run_selftest_cached_sub_b",
        session_key=shared_bk,
        client_session_id="sid_selftest_cached_sub_b",
        principal_id="cred_selftest_sub",
        boot_key=shared_bk,
        conversation_id="c_selftest_cached_sub_b",
        execution_state="WAITING_TOOLS",
        attachment_state="TOOL_HANDOFF",
    )
    dec_b = _RobinStreamDecoder(
        "chatcmpl-cached-sub-b", 1700000000, "gemini:gemini-4-argon", run=run_b
    )
    dec_b.conversation_id = run_b.conversation_id
    dec_b.pending_tool_calls = [
        {"id": "call_selftest_sub_b", "name": "read", "_source": "ert"}
    ]
    actor_b = _RobinRunActor(
        session_id=run_b.client_session_id,
        session_key=shared_bk,
        boot_key=shared_bk,
        full_key="",
        http_session=cast(Any, _DummySession()),
        response=cast(Any, _DummyResp()),
        iterator=cast(Any, None),
        decoder=dec_b,
        run=run_b,
        conversation_id=run_b.conversation_id,
        pending_tool_calls=list(dec_b.pending_tool_calls),
        mux_queue=asyncio.Queue(),
        has_robin_tools=True,
    )

    run_dead = _RobinRunState(
        run_id="run_selftest_dead_ro",
        session_key="sid_selftest_dead_ro",
        client_session_id="sid_selftest_dead_ro",
        principal_id="cred_selftest_sub",
        boot_key="sid_selftest_dead_ro",
        execution_state="TERMINAL",
        outcome_state="FAILED",
        attachment_state="TOOL_HANDOFF",
    )
    dec_dead = _RobinStreamDecoder(
        "chatcmpl-dead-ro", 1700000000, "gemini:gemini-4-argon", run=run_dead
    )
    actor_dead = _RobinRunActor(
        session_id="sid_selftest_dead_ro",
        session_key="sid_selftest_dead_ro",
        boot_key="sid_selftest_dead_ro",
        full_key="",
        http_session=cast(Any, _DummySession()),
        response=cast(Any, _DummyResp()),
        iterator=cast(Any, None),
        decoder=dec_dead,
        run=run_dead,
        pending_tool_calls=[],
        mux_queue=asyncio.Queue(),
        has_robin_tools=True,
    )

    try:
        _robin_park_stream(actor_a.session_id, actor_a)
        assert _robin_is_independent_live_tool_actor(
            actor_a,
            session_id=actor_b.session_id,
            session_key=shared_bk,
            conv_id=actor_b.conversation_id,
            exclude_run_id=actor_b.run.run_id,
            exclude_pending_ids={"call_selftest_sub_b"},
        )
        _robin_park_stream(actor_b.session_id, actor_b)
        assert not actor_a.http_session.closed
        with _m_ve_gemini_robin_state._ROBIN_PARKED_STREAMS_LOCK:
            assert (
                _m_ve_gemini_robin_state._ROBIN_PARKED_STREAMS.get(actor_a.session_id)
                is actor_a
            )

        # pop_matched=False must not purge or release a dead actor
        assert _robin_is_dead_parked_actor(actor_dead)
        _robin_park_stream(actor_dead.session_id, actor_dead)
        dead_tv = _gemini_parse_transcript([{"role": "user", "content": "probe"}])
        got_d, kind_d, _ = _robin_resolve_parked_actor_for_turn(
            dead_tv,
            session_id=actor_dead.session_id,
            session_key=actor_dead.session_key,
            boot_key=actor_dead.boot_key,
            pop_matched=False,
        )
        assert got_d is None and kind_d == ""
        assert not actor_dead.http_session.closed
        with _m_ve_gemini_robin_state._ROBIN_PARKED_STREAMS_LOCK:
            assert (
                _m_ve_gemini_robin_state._ROBIN_PARKED_STREAMS.get(
                    actor_dead.session_id
                )
                is actor_dead
            )
    finally:
        _robin_evict_specific_parked_actor(actor_a)
        _robin_evict_specific_parked_actor(actor_b)
        _robin_evict_specific_parked_actor(actor_dead)


@selftest(domain="gemini.robin", inline=True)
def test_robin_ask_user_question_chained_followup_repro_and_preservation():
    """BUG_REPRO & PRESERVATION: retired/flushed ask_user_question chains Turn 2 while guarding cancel/active/non-interactive."""
    spec = GeminiModelSpec.from_public_id("gemini:gemini-4-argon")
    assert spec is not None
    cred = GeminiOAuthCredential(
        credential_id="cred_selftest_ask",
        refresh_token="rt_selftest_ask",
        access_token="at_selftest_ask",
        expiry=9999999999.0,
    )

    class _DummyResp:
        keep_open = False

        def release(self) -> None:
            pass

    class _DummySession:
        def __init__(self) -> None:
            self.closed = False

        async def close(self) -> None:
            self.closed = True

    def _grpc(payload: bytes) -> bytes:
        return b"\x00" + len(payload).to_bytes(4, "big") + payload

    def _ans_pq(text: str, cid: str, rid: str, rcid: str) -> bytes:
        cand = (
            _pb_bytes_field(1, rcid)
            + _pb_bytes_field(2, _pb_bytes_field(1, text))
            + _pb_varint_field(19, 2)
        )
        inner = _pb_bytes_field(1, cand) + _pb_bytes_field(
            2, _pb_bytes_field(1, cid) + _pb_bytes_field(2, rid)
        )
        return _grpc(_pb_bytes_field(1003, _pb_bytes_field(1, inner)))

    def _mk_ask_msgs(
        prompt: str,
        tc_id: str,
        tool_result: str,
        *,
        q_text: str = "Confirm next step?",
        trailing_ctx: bool = False,
        followup: str = "",
    ) -> list[Any]:
        args_str = json.dumps(
            {"questions": [{"id": "q1", "question": q_text}]}, ensure_ascii=False
        )
        out: list[Any] = [
            {"role": "user", "content": prompt},
            {
                "role": "assistant",
                "content": "",
                "tool_calls": [
                    {
                        "id": tc_id,
                        "type": "function",
                        "function": {
                            "name": "ask_user_question",
                            "arguments": args_str,
                        },
                    }
                ],
            },
            {
                "role": "tool",
                "tool_call_id": tc_id,
                "name": "ask_user_question",
                "content": tool_result,
            },
        ]
        if trailing_ctx:
            out.append(
                {
                    "role": "user",
                    "content": (
                        "<system-reminder>\n"
                        "Current sandbox mode: workspace-write\n"
                        "</system-reminder>"
                    ),
                }
            )
        if followup:
            out.append({"role": "user", "content": followup})
        return out

    def _mk_ask_actor(
        tag: str,
        sid: str,
        skey: str,
        bkey: str,
        tc_id: str,
        init_msgs: list[Any],
    ) -> _RobinRunActor:
        run = _RobinRunState(
            run_id=f"run_selftest_{tag}",
            session_key=skey,
            client_session_id=sid,
            principal_id=cred.credential_id,
            boot_key=bkey,
            conversation_id=f"c_selftest_{tag}",
            request_id=f"r_selftest_{tag}",
            response_id=f"rc_selftest_{tag}",
            execution_state="WAITING_TOOLS",
            attachment_state="TOOL_HANDOFF",
            initial_messages=list(init_msgs),
        )
        run.relay_mode = True
        run.tool_ledger.by_public_id[tc_id] = _RobinToolInvocation(
            invocation_id=f"inv_{tc_id}",
            run_id=run.run_id,
            wire_call_id=f"wire_{tc_id}",
            wire_call_id_present=True,
            public_tool_call_id=tc_id,
            orig_call_name="custom_mcp__synth:ask_user_question",
            dsh_tool_name="ask_user_question",
            orig_args={},
            adapted_args={},
            source="relay",
            status="DISPATCHED",
        )
        dec = _RobinStreamDecoder(
            f"chatcmpl-{tag}", 1700000000, spec.public_id, run=run
        )
        dec.conversation_id = run.conversation_id
        dec.request_id = run.request_id
        dec.response_id = run.response_id
        dec.delivered_tool_call_ids.add(tc_id)
        dec.pending_tool_calls = [
            {
                "id": tc_id,
                "name": "ask_user_question",
                "_source": "relay",
                "_delivery_state": "DELIVERED_TO_DSH",
            }
        ]
        return _RobinRunActor(
            session_id=sid,
            session_key=skey,
            boot_key=bkey,
            full_key="",
            http_session=cast(Any, _DummySession()),
            response=cast(Any, _DummyResp()),
            iterator=cast(Any, None),
            decoder=dec,
            run=run,
            credential_id=cred.credential_id,
            conversation_id=run.conversation_id,
            request_id=run.request_id,
            response_id=run.response_id,
            pending_tool_calls=list(dec.pending_tool_calls),
            mux_queue=asyncio.Queue(),
            has_robin_tools=True,
        )

    async def _drain(gen: Any) -> tuple[str, int, int]:
        parts: list[str] = []
        stops = 0
        dones = 0
        async for raw in gen:
            for line in raw.decode("utf-8", errors="replace").splitlines():
                if not line.startswith("data: "):
                    continue
                s = line[6:].strip()
                if s == "[DONE]":
                    dones += 1
                    continue
                obj = json.loads(s)
                for ch in obj.get("choices") or []:
                    if ch.get("finish_reason") == "stop":
                        stops += 1
                    c_txt = (ch.get("delta") or {}).get("content")
                    if c_txt:
                        parts.append(str(c_txt))
        return "".join(parts), stops, dones

    def _mk_opened(frames: list[bytes]) -> _GeminiOpenedStream:
        async def _it() -> AsyncGenerator[bytes, None]:
            for f in frames:
                yield f

        return _GeminiOpenedStream(
            session=cast(Any, _DummySession()),
            response=cast(Any, _DummyResp()),
            backend="robin",
            prefetched_chunks=[],
            iterator=_it(),
            credential_id=cred.credential_id,
            access_token=cred.access_token,
            server_token="srv_selftest",
            device_id="dev_selftest",
            bard_mode_id="mode_selftest",
            mode_category=GEMINI_ROBIN_MODE_CATEGORY_COMPLEX_TASK,
        )

    async def _run_all() -> None:
        # Pure helper checks: raw_decode trailing suffix, non-interactive, fork exclusion
        dec_txt, dec_ids = _robin_extract_chained_ask_user_question_followup(
            [
                {
                    "role": "tool",
                    "tool_call_id": "call_selftest_ask_001",
                    "name": "ask_user_question",
                    "content": (
                        '{"answers": [{"id": "q1", "selected": ["Choice A"], '
                        '"custom": "ERROR: synthetic custom reply"}]}\n[trailing suffix]'
                    ),
                }
            ],
            retired_only=False,
        )
        assert "Choice A" in dec_txt and "ERROR: synthetic custom reply" in dec_txt
        assert dec_ids == ["call_selftest_ask_001"]
        assert _robin_extract_chained_ask_user_question_followup(
            [
                {
                    "role": "tool",
                    "tool_call_id": "call_selftest_wait_001",
                    "name": "wait_agent",
                    "content": '{"answers": [{"id": "q1", "selected": ["X"]}]}',
                },
                {
                    "role": "tool",
                    "tool_call_id": "call_ve_fork_selftest_001",
                    "name": "ask_user_question",
                    "content": '{"answers": [{"id": "q1", "selected": ["X"]}]}',
                },
            ],
            retired_only=False,
        ) == ("", [])

        # R1: flush_cached_actor_only == True with custom starting with "ERROR:" + trailing runtime context
        sid_r1 = "sid_selftest_ask_r1"
        tc_r1 = "call_selftest_ask_r1"
        msgs_r1 = _mk_ask_msgs(
            "ask r1 prompt",
            tc_r1,
            '{"answers": [{"id": "q1", "selected": [], "custom": "ERROR: synthetic custom reply"}]}',
            trailing_ctx=True,
        )
        p_r1 = _gemini_base_payload(
            spec,
            {
                "model": spec.public_id,
                "stream": True,
                "messages": msgs_r1,
                "user": sid_r1,
            },
            msgs_r1,
            credential_id=cred.credential_id,
        )
        skey_r1 = str(p_r1.get("_ve_session_key") or sid_r1)
        bkey_r1 = str(p_r1.get("_ve_boot_key") or skey_r1)
        a_r1 = _mk_ask_actor("ask_r1", sid_r1, skey_r1, bkey_r1, tc_r1, msgs_r1[:1])
        await a_r1._relay_abort_tool_call(tc_r1)
        a_r1.decoder.is_completed = True
        a_r1.decoder.eod = True
        a_r1.run.answer_projector.update_snapshot("Cached T1 R1.", final=True)
        a_r1.run.answer_projector.flush()
        a_r1.decoder.emitted_answer_text = "Cached T1 R1."
        a_r1.mux_queue.put_nowait(
            ("ert_chunks", [a_r1.decoder._make_chunk({"content": "Cached T1 R1."})])
        )
        a_r1._finalize_parked_or_terminal_from_driver(
            outcome="SUCCEEDED", reason="turn_completed"
        )
        _robin_park_stream(sid_r1, a_r1)
        cap_r1: list[dict[str, Any]] = []

        async def _noop_ensure_ert(_self: Any, _conv_id: str) -> None:
            return None

        orig_ensure_ert_r1 = _RobinRunActor.ensure_ert_and_presence
        _RobinRunActor.ensure_ert_and_presence = cast(Any, _noop_ensure_ert)
        try:
            prov_r1 = GeminiHTTPClient([cred], backend="robin")

            async def _open_r1(
                _s: Any, pl: dict[str, Any]
            ) -> tuple[_GeminiOpenedStream | None, Any]:
                cap_r1.append(dict(pl))
                return (
                    _mk_opened(
                        [
                            _ans_pq(
                                "Turn 2 R1.",
                                a_r1.conversation_id,
                                "r_r1_t2",
                                "rc_r1_t2",
                            ),
                            _grpc(_pb_bytes_field(1006, _pb_varint_field(1, 1))),
                        ]
                    ),
                    None,
                )

            prov_r1._open_stream = cast(Any, _open_r1)
            p_r1_run = _gemini_base_payload(
                spec,
                {
                    "model": spec.public_id,
                    "stream": True,
                    "messages": msgs_r1,
                    "user": sid_r1,
                },
                msgs_r1,
                credential_id=cred.credential_id,
            )
            gen_r1, err_r1 = await prov_r1.chat_stream(spec, p_r1_run, msgs_r1)
            assert err_r1 is None and gen_r1 is not None
            txt_r1, s_r1, d_r1 = await _drain(gen_r1)
            assert len(cap_r1) == 1
            assert "ERROR: synthetic custom reply" in str(
                cap_r1[0].get("_ve_query_text") or ""
            )
            assert "<crash_recovery_context>" not in str(
                cap_r1[0].get("_ve_robin_prompt_context") or ""
            )
            assert (
                "Cached T1 R1." in txt_r1
                and _VE_CHAINED_TURN_SEP in txt_r1
                and "Turn 2 R1." in txt_r1
            )
            assert s_r1 == 1 and d_r1 == 1
            assert not a_r1.run.pending_chained_followup_texts
        finally:
            _RobinRunActor.ensure_ert_and_presence = orig_ensure_ert_r1
            _robin_evict_specific_parked_actor(a_r1)

        # R2: retired via _relay_abort_tool_call while Turn 1 still running -> ok + chains Turn 2 + idempotent
        sid_r2 = "sid_selftest_ask_r2"
        tc_r2 = "call_selftest_ask_r2"
        msgs_r2 = _mk_ask_msgs(
            "ask r2 prompt",
            tc_r2,
            '{"answers": [{"id": "q1", "selected": ["Mode B"], "custom": ""}]}',
        )
        p_r2 = _gemini_base_payload(
            spec,
            {
                "model": spec.public_id,
                "stream": True,
                "messages": msgs_r2,
                "user": sid_r2,
            },
            msgs_r2,
            credential_id=cred.credential_id,
        )
        skey_r2 = str(p_r2.get("_ve_session_key") or sid_r2)
        bkey_r2 = str(p_r2.get("_ve_boot_key") or skey_r2)
        a_r2 = _mk_ask_actor("ask_r2", sid_r2, skey_r2, bkey_r2, tc_r2, msgs_r2[:1])
        await a_r2._relay_abort_tool_call(tc_r2)
        inv_r2 = a_r2.run.tool_ledger.by_public_id[tc_r2]
        assert inv_r2.status == "REPORTED" and inv_r2.retired_reason == "relay_abort"
        a_r2.mux_queue.put_nowait(
            (
                "pq",
                _ans_pq(
                    "Turn 1 R2.",
                    a_r2.conversation_id,
                    a_r2.request_id,
                    a_r2.response_id,
                ),
            )
        )
        a_r2.mux_queue.put_nowait(("pq_eof", None))
        _robin_park_stream(sid_r2, a_r2)
        cap_r2: list[dict[str, Any]] = []
        orig_ensure_ert_r2 = _RobinRunActor.ensure_ert_and_presence
        _RobinRunActor.ensure_ert_and_presence = cast(Any, _noop_ensure_ert)
        try:
            prov_r2 = GeminiHTTPClient([cred], backend="robin")

            async def _open_r2(
                _s: Any, pl: dict[str, Any]
            ) -> tuple[_GeminiOpenedStream | None, Any]:
                cap_r2.append(dict(pl))
                return (
                    _mk_opened(
                        [
                            _ans_pq(
                                "Turn 2 R2.",
                                a_r2.conversation_id,
                                "r_r2_t2",
                                "rc_r2_t2",
                            ),
                            _grpc(_pb_bytes_field(1006, _pb_varint_field(1, 1))),
                        ]
                    ),
                    None,
                )

            prov_r2._open_stream = cast(Any, _open_r2)
            p_r2_run = _gemini_base_payload(
                spec,
                {
                    "model": spec.public_id,
                    "stream": True,
                    "messages": msgs_r2,
                    "user": sid_r2,
                },
                msgs_r2,
                credential_id=cred.credential_id,
            )
            gen_r2, err_r2 = await prov_r2.chat_stream(spec, p_r2_run, msgs_r2)
            assert err_r2 is None and gen_r2 is not None
            txt_r2, s_r2, d_r2 = await _drain(gen_r2)
            assert len(cap_r2) == 1 and "Mode B" in str(
                cap_r2[0].get("_ve_query_text") or ""
            )
            assert "Turn 1 R2." in txt_r2 and "Turn 2 R2." in txt_r2
            assert s_r2 == 1 and d_r2 == 1
            assert tc_r2 in a_r2.run.chained_ask_tool_call_ids
            assert _robin_extract_chained_ask_user_question_followup(
                [msgs_r2[2]],
                last_asst_msg_for_hop=msgs_r2[1],
                tool_ledger=a_r2.run.tool_ledger,
                active_decoder_pending_ids=set(),
                already_chained_ids=a_r2.run.chained_ask_tool_call_ids,
                retired_only=True,
            ) == ("", [])
        finally:
            _RobinRunActor.ensure_ert_and_presence = orig_ensure_ert_r2
            _robin_evict_specific_parked_actor(a_r2)

        # P2: cancelled / empty / missing answers must flush only, never open Turn 2
        for tag_p2, res_p2 in (
            ("empty", '{"answers": [{"id": "q1", "selected": [], "custom": ""}]}'),
            ("cancel_bool", '{"cancelled": true}'),
            ("status_cancel", '{"status": "cancelled"}'),
            ("plain_cancel", "ERROR: ASK_CANCELLED"),
        ):
            sid_p2 = f"sid_selftest_ask_p2_{tag_p2}"
            tc_p2 = f"call_selftest_ask_p2_{tag_p2}"
            msgs_p2 = _mk_ask_msgs(f"ask p2 {tag_p2}", tc_p2, res_p2)
            p_p2 = _gemini_base_payload(
                spec,
                {
                    "model": spec.public_id,
                    "stream": True,
                    "messages": msgs_p2,
                    "user": sid_p2,
                },
                msgs_p2,
                credential_id=cred.credential_id,
            )
            skey_p2 = str(p_p2.get("_ve_session_key") or sid_p2)
            bkey_p2 = str(p_p2.get("_ve_boot_key") or skey_p2)
            a_p2 = _mk_ask_actor(
                f"ask_p2_{tag_p2}", sid_p2, skey_p2, bkey_p2, tc_p2, msgs_p2[:1]
            )
            await a_p2._relay_abort_tool_call(tc_p2)
            a_p2.decoder.is_completed = True
            a_p2.decoder.eod = True
            a_p2.run.answer_projector.update_snapshot("Cached T1 P2.", final=True)
            a_p2.run.answer_projector.flush()
            a_p2.decoder.emitted_answer_text = "Cached T1 P2."
            a_p2.mux_queue.put_nowait(
                ("ert_chunks", [a_p2.decoder._make_chunk({"content": "Cached T1 P2."})])
            )
            a_p2._finalize_parked_or_terminal_from_driver(
                outcome="SUCCEEDED", reason="turn_completed"
            )
            _robin_park_stream(sid_p2, a_p2)
            opened_p2 = 0
            try:
                prov_p2 = GeminiHTTPClient([cred], backend="robin")

                async def _no_open_p2(
                    _s: Any, _pl: dict[str, Any]
                ) -> tuple[_GeminiOpenedStream | None, Any]:
                    nonlocal opened_p2
                    opened_p2 += 1
                    return None, None

                prov_p2._open_stream = cast(Any, _no_open_p2)
                p_p2_run = _gemini_base_payload(
                    spec,
                    {
                        "model": spec.public_id,
                        "stream": True,
                        "messages": msgs_p2,
                        "user": sid_p2,
                    },
                    msgs_p2,
                    credential_id=cred.credential_id,
                )
                gen_p2, err_p2 = await prov_p2.chat_stream(spec, p_p2_run, msgs_p2)
                assert err_p2 is None and gen_p2 is not None
                txt_p2, s_p2, d_p2 = await _drain(gen_p2)
                assert opened_p2 == 0
                assert txt_p2 == "Cached T1 P2." and s_p2 == 1 and d_p2 == 1
            finally:
                _robin_evict_specific_parked_actor(a_p2)

        # P3: normal active non-retired ask_user_question takes IN_FLIGHT_TOOL_CONTINUATION without Turn 2
        sid_p3 = "sid_selftest_ask_p3"
        tc_p3 = "call_selftest_ask_p3"
        msgs_p3 = _mk_ask_msgs(
            "ask p3 prompt",
            tc_p3,
            '{"answers": [{"id": "q1", "selected": ["Yes"], "custom": ""}]}',
        )
        p_p3 = _gemini_base_payload(
            spec,
            {
                "model": spec.public_id,
                "stream": True,
                "messages": msgs_p3,
                "user": sid_p3,
            },
            msgs_p3,
            credential_id=cred.credential_id,
        )
        skey_p3 = str(p_p3.get("_ve_session_key") or sid_p3)
        bkey_p3 = str(p_p3.get("_ve_boot_key") or skey_p3)
        a_p3 = _mk_ask_actor("ask_p3", sid_p3, skey_p3, bkey_p3, tc_p3, msgs_p3[:1])
        a_p3.mux_queue.put_nowait(
            (
                "pq",
                _ans_pq(
                    "Active T1 P3.",
                    a_p3.conversation_id,
                    a_p3.request_id,
                    a_p3.response_id,
                ),
            )
        )
        a_p3.mux_queue.put_nowait(("pq_eof", None))
        _robin_park_stream(sid_p3, a_p3)
        opened_p3 = 0
        orig_ensure_ert_p3 = _RobinRunActor.ensure_ert_and_presence
        _RobinRunActor.ensure_ert_and_presence = cast(Any, _noop_ensure_ert)
        try:
            prov_p3 = GeminiHTTPClient([cred], backend="robin")

            async def _no_open_p3(
                _s: Any, _pl: dict[str, Any]
            ) -> tuple[_GeminiOpenedStream | None, Any]:
                nonlocal opened_p3
                opened_p3 += 1
                return None, None

            prov_p3._open_stream = cast(Any, _no_open_p3)
            p_p3_run = _gemini_base_payload(
                spec,
                {
                    "model": spec.public_id,
                    "stream": True,
                    "messages": msgs_p3,
                    "user": sid_p3,
                },
                msgs_p3,
                credential_id=cred.credential_id,
            )
            gen_p3, err_p3 = await prov_p3.chat_stream(spec, p_p3_run, msgs_p3)
            assert err_p3 is None and gen_p3 is not None
            txt_p3, s_p3, d_p3 = await _drain(gen_p3)
            assert opened_p3 == 0
            assert txt_p3 == "Active T1 P3." and s_p3 == 1 and d_p3 == 1
            assert not a_p3.run.chained_ask_tool_call_ids
            assert "Yes" in a_p3.run.tool_ledger.by_public_id[tc_p3].result_str
        finally:
            _RobinRunActor.ensure_ert_and_presence = orig_ensure_ert_p3
            _robin_evict_specific_parked_actor(a_p3)

    asyncio.run(_run_all())


@selftest(domain="gemini.robin", inline=True)
def _self_test_robin_progress_reminder_unified() -> None:
    """Verify unified Chinese duration formatting and consistent progress reminder wording."""
    # Boundary formatting checks
    assert _robin_format_duration_cn(0.2) == "1秒"
    assert _robin_format_duration_cn(45) == "45秒"
    assert _robin_format_duration_cn(60) == "1分0秒"
    assert _robin_format_duration_cn(675) == "11分15秒"
    assert _robin_format_duration_cn(848) == "14分8秒"

    # 1. waiting_tools_timeout
    chunk_wt = _robin_make_progress_reminder_chunk(
        {"reason": "waiting_tools_timeout", "tool_wait_timeouts": 1, "elapsed_s": 675},
        completion_id="cid-wt",
        created_ts=1,
        model="m",
    )
    txt_wt = chunk_wt["choices"][0]["delta"]["reasoning_content"]
    assert "本轮已运行 11分15秒" in txt_wt
    assert "675s" not in txt_wt
    assert "已等待约" not in txt_wt
    assert "脚本保持连接不主动中断，如需停止可随时点击停止按钮" in txt_wt
    assert _robin_is_progress_reminder_chunk(chunk_wt) is True
    assert _GEMINI_PROGRESS_REMINDER_RE.sub("", txt_wt).strip() == ""

    # 2. sse_idle_keepalive (< 1 min and >= 1 min)
    chunk_idle_short = _robin_make_progress_reminder_chunk(
        {"reason": "sse_idle_keepalive", "idle_seconds": 45},
        completion_id="cid-is",
        created_ts=1,
        model="m",
    )
    txt_is = chunk_idle_short["choices"][0]["delta"]["reasoning_content"]
    assert "已等待 45秒" in txt_is
    assert "45s" not in txt_is
    assert "中止" not in txt_is
    assert "脚本保持连接不主动中断，如需停止可随时点击停止按钮" in txt_is
    assert _robin_is_progress_reminder_chunk(chunk_idle_short) is True
    assert _GEMINI_PROGRESS_REMINDER_RE.sub("", txt_is).strip() == ""

    chunk_idle_long = _robin_make_progress_reminder_chunk(
        {"reason": "sse_idle_keepalive", "idle_seconds": 125},
        completion_id="cid-il",
        created_ts=1,
        model="m",
    )
    txt_il = chunk_idle_long["choices"][0]["delta"]["reasoning_content"]
    assert "已等待 2分5秒" in txt_il
    assert "125s" not in txt_il
    assert _robin_is_progress_reminder_chunk(chunk_idle_long) is True
    assert _GEMINI_PROGRESS_REMINDER_RE.sub("", txt_il).strip() == ""

    # 3. PRESERVATION: unplanned_eof_no_progress
    chunk_eof = _robin_make_progress_reminder_chunk(
        {
            "reason": "unplanned_eof_no_progress",
            "no_progress_reconnects": 2,
            "elapsed_s": 848,
        },
        completion_id="cid-eof",
        created_ts=1,
        model="m",
    )
    txt_eof = chunk_eof["choices"][0]["delta"]["reasoning_content"]
    assert "已完成 2 次流续接，本轮已运行 14分8秒" in txt_eof
    assert "脚本保持连接不主动中断，如需停止可随时点击停止按钮" in txt_eof
    assert _robin_is_progress_reminder_chunk(chunk_eof) is True
    assert _GEMINI_PROGRESS_REMINDER_RE.sub("", txt_eof).strip() == ""


@selftest(domain="gemini.robin", inline=True)
def _self_test_robin_desktop_identity_hot_sync() -> None:
    """Verify runtime hot-refresh of Gemini desktop identity, transient fault tolerance, and RegisterDevice sync."""
    pass
    pass
    pass
    pass

    orig_candidates = _m_ve_gemini_common_models.GEMINI_ROBIN_APP_BUNDLE_CANDIDATES
    orig_identity = _m_ve_gemini_common_models._ROBIN_DESKTOP_IDENTITY
    orig_sig = _m_ve_gemini_common_models._ROBIN_DESKTOP_IDENTITY_SIG
    orig_registered = dict(_ROBIN_REGISTERED_DEVICES)
    orig_reader = _m_ve_gemini_common_models._robin_read_app_bundle_identity

    def _write_plist(
        plist_path: Path, version: str, channel: str, mtime_ns: int
    ) -> None:
        plist_path.parent.mkdir(parents=True, exist_ok=True)
        plist_path.write_bytes(
            plistlib.dumps(
                {
                    "CFBundleShortVersionString": version,
                    "KSChannelID": channel,
                }
            )
        )
        os.utime(plist_path, ns=(mtime_ns, mtime_ns))

    try:
        with tempfile.TemporaryDirectory() as tmpdir:
            bundle_dir = Path(tmpdir) / "Gemini.app"
            plist_path = bundle_dir / "Contents" / "Info.plist"
            _m_ve_gemini_common_models.GEMINI_ROBIN_APP_BUNDLE_CANDIDATES = (
                str(bundle_dir),
            )

            # 1. Cold start on empty directory: returns empty fields and caches without repeated disk reads
            _m_ve_gemini_common_models._ROBIN_DESKTOP_IDENTITY = None
            _m_ve_gemini_common_models._ROBIN_DESKTOP_IDENTITY_SIG = None
            read_calls = 0

            def _counting_reader(bundle: Path) -> tuple[str, str]:
                nonlocal read_calls
                read_calls += 1
                return orig_reader(bundle)

            _m_ve_gemini_common_models._robin_read_app_bundle_identity = (
                _counting_reader
            )
            empty_id1 = _robin_desktop_identity()
            empty_id2 = _robin_desktop_identity()
            assert empty_id1.app_version == "" and empty_id1.missing_fields()
            assert empty_id2.app_version == "" and read_calls == 0

            # 2. Populate plist 1.0.0.1 -> auto-recovers from cold empty state
            base_ns = time.time_ns()
            _write_plist(plist_path, "1.0.0.1", "arm64-prod", base_ns)
            id_v1 = _robin_desktop_identity()
            assert id_v1.app_version == "1.0.0.1"
            assert id_v1.app_build_variant == "prod"
            assert read_calls == 1

            # Set bard_mode_id before upgrade
            _robin_apply_bard_mode_id("bbbbbbbbbbbbbbbb")
            assert _robin_desktop_identity().bard_mode_id == "bbbbbbbbbbbbbbbb"
            assert read_calls == 1

            # RegisterDevice on 1.0.0.1
            _ROBIN_REGISTERED_DEVICES.clear()
            reg_posts = 0

            class _FakeResp:
                status = 200

                def release(self) -> None:
                    return None

            class _FakeSession:
                async def post(self, *_a: Any, **_kw: Any) -> _FakeResp:
                    nonlocal reg_posts
                    reg_posts += 1
                    return _FakeResp()

            fake_sess = cast(aiohttp.ClientSession, _FakeSession())
            ok1 = asyncio.run(
                _robin_ensure_device_registered(
                    fake_sess, "tok-selftest-identity-sync", "dev-sync-1"
                )
            )
            ok2 = asyncio.run(
                _robin_ensure_device_registered(
                    fake_sess, "tok-selftest-identity-sync", "dev-sync-1"
                )
            )
            assert ok1 is True and ok2 is True and reg_posts == 1

            # 3. In-place upgrade to 1.0.0.2 -> hot syncs without clearing cache & preserves bard_mode_id
            _write_plist(plist_path, "1.0.0.2", "arm64-prod", base_ns + 1_000_000_000)
            id_v2 = _robin_desktop_identity()
            assert id_v2.app_version == "1.0.0.2"
            assert id_v2.bard_mode_id == "bbbbbbbbbbbbbbbb"
            meta_v2 = _robin_build_request_metadata()
            assert b"1.0.0.2" in meta_v2
            assert "1.0.0.2" in _robin_upload_user_agent()

            # RegisterDevice must re-fire after version upgrade
            ok3 = asyncio.run(
                _robin_ensure_device_registered(
                    fake_sess, "tok-selftest-identity-sync", "dev-sync-1"
                )
            )
            assert ok3 is True and reg_posts == 2

            # 4. Transient corruption / deletion during upgrade retains 1.0.0.2 safely
            plist_path.write_bytes(b"not-a-valid-plist")
            os.utime(plist_path, ns=(base_ns + 2_000_000_000, base_ns + 2_000_000_000))
            id_corrupt = _robin_desktop_identity()
            assert id_corrupt.app_version == "1.0.0.2"

            plist_path.unlink()
            id_missing = _robin_desktop_identity()
            assert id_missing.app_version == "1.0.0.2"

            # Restoring 1.0.0.3 immediately syncs
            _write_plist(plist_path, "1.0.0.3", "arm64-prod", base_ns + 3_000_000_000)
            id_v3 = _robin_desktop_identity()
            assert id_v3.app_version == "1.0.0.3"
            assert id_v3.bard_mode_id == "bbbbbbbbbbbbbbbb"

            # 5. Concurrent multi-threaded reads without deadlock or exception
            errors: list[Exception] = []
            workers: list[threading.Thread] = []

            def _reader_worker() -> None:
                try:
                    for _ in range(25):
                        res = _robin_desktop_identity()
                        assert res.app_version == "1.0.0.3"
                except Exception as exc:
                    errors.append(exc)

            try:
                workers = [threading.Thread(target=_reader_worker) for _ in range(6)]
                for w in workers:
                    w.start()
            finally:
                for w in workers:
                    if w.is_alive():
                        w.join(timeout=3.0)
            assert not any(w.is_alive() for w in workers)
            assert not errors, f"Concurrent identity reads failed: {errors}"
    finally:
        _m_ve_gemini_common_models._robin_read_app_bundle_identity = orig_reader
        _m_ve_gemini_common_models.GEMINI_ROBIN_APP_BUNDLE_CANDIDATES = orig_candidates
        with _ROBIN_IDENTITY_LOCK:
            _m_ve_gemini_common_models._ROBIN_DESKTOP_IDENTITY = orig_identity
            _m_ve_gemini_common_models._ROBIN_DESKTOP_IDENTITY_SIG = orig_sig
        _ROBIN_REGISTERED_DEVICES.clear()
        _ROBIN_REGISTERED_DEVICES.update(orig_registered)


@selftest(domain="gemini.robin", inline=True)
def test_gemini_robin_reasoning_effort_wire_encoding():
    """Verify Robin _gemini_base_payload and _candidate_targets end-to-end reasoning_effort field 48 encoding."""

    def _extract_field_48(grpc_body: bytes) -> int | None:
        frames = _robin_unpack_grpc_frames(bytearray(grpc_body))
        assert frames, "Expected at least one Robin gRPC frame"
        for fnum, wtype, val in _pb_iter_fields(frames[0]):
            if fnum == 1000 and wtype == 2 and isinstance(val, (bytes, bytearray)):
                for i_num, i_wt, i_val in _pb_iter_fields(bytes(val)):
                    if (
                        i_num == 1001
                        and i_wt == 2
                        and isinstance(i_val, (bytes, bytearray))
                    ):
                        for c_num, c_wt, c_val in _pb_iter_fields(bytes(i_val)):
                            if (
                                c_num == 1
                                and c_wt == 2
                                and isinstance(c_val, (bytes, bytearray))
                            ):
                                for r_num, r_wt, r_val in _pb_iter_fields(bytes(c_val)):
                                    if (
                                        r_num == 48
                                        and r_wt == 0
                                        and isinstance(r_val, int)
                                    ):
                                        return r_val
        return None

    cred = GeminiOAuthCredential(
        credential_id="cred-selftest-reasoning",
        access_token="tok-selftest-reasoning",
        auth_method="gemini_app",
    )
    client = GeminiHTTPClient([cred], backend=GEMINI_BACKEND_ROBIN)
    msgs = [{"role": "user", "content": "hello"}]
    spec_bare = GeminiModelSpec.from_public_id("gemini:app/gemini-4-neon")
    spec_legacy_low = GeminiModelSpec.from_public_id("gemini:app/gemini-4-neon-low")

    # BUG_REPRO (Oracle 3): explicit reasoning_effort on bare model drives field 48 & thinkingConfig
    for effort, expected_level in (
        ("off", "MINIMAL"),
        (" NONE ", "MINIMAL"),
        ("minimal", "MINIMAL"),
        ("low", "LOW"),
        ("medium", "MEDIUM"),
        ("high", "HIGH"),
        ("xhigh", "HIGH"),
        ("max", "HIGH"),
    ):
        base = _gemini_base_payload(
            spec_bare,
            {"model": spec_bare.public_id, "reasoning_effort": effort},
            msgs,
            credential_id=cred.credential_id,
        )
        assert base["_ve_thinking_level"] == expected_level
        assert base["_ve_include_thinking_field_48"] is True
        assert base["generationConfig"]["thinkingConfig"] == {
            "includeThoughts": True,
            "thinkingLevel": expected_level,
        }
        targets = client._candidate_targets(
            spec_bare,
            base,
            cred,
            access_token=cred.access_token,
            project_id="",
        )
        grpc_body = targets[0][3]
        assert isinstance(grpc_body, bytes)
        assert (
            _extract_field_48(grpc_body)
            == (GEMINI_ROBIN_ThinkingLevel_Map[expected_level])
        )

    # BUG_REPRO (Oracle 2): explicit reasoning_effort overrides legacy model suffix and thinking_budget
    base_override = _gemini_base_payload(
        spec_legacy_low,
        {
            "model": spec_legacy_low.public_id,
            "reasoning_effort": "medium",
            "thinking_budget": 4096,
        },
        msgs,
        credential_id=cred.credential_id,
    )
    assert base_override["_ve_thinking_level"] == "MEDIUM"
    assert base_override["_ve_include_thinking_field_48"] is True
    assert base_override["generationConfig"]["thinkingConfig"] == {
        "includeThoughts": True,
        "thinkingLevel": "MEDIUM",
    }
    targets_override = client._candidate_targets(
        spec_legacy_low,
        base_override,
        cred,
        access_token=cred.access_token,
        project_id="",
    )
    override_body = targets_override[0][3]
    assert isinstance(override_body, bytes)
    assert _extract_field_48(override_body) == GEMINI_ROBIN_ThinkingLevel_Map["MEDIUM"]

    # BUG_REPRO: invalid reasoning_effort does not spuriously enable field 48
    base_invalid = _gemini_base_payload(
        spec_bare,
        {"model": spec_bare.public_id, "reasoning_effort": "invalid-level"},
        msgs,
        credential_id=cred.credential_id,
    )
    assert base_invalid["_ve_include_thinking_field_48"] is False
    assert base_invalid["_ve_thinking_level"] == "HIGH"

    # PRESERVATION (Oracle 2 & 4): omitted reasoning_effort preserves default / legacy suffix / thinking_budget
    base_default = _gemini_base_payload(
        spec_bare,
        {"model": spec_bare.public_id},
        msgs,
        credential_id=cred.credential_id,
    )
    assert base_default["_ve_include_thinking_field_48"] is False
    assert base_default["_ve_thinking_level"] == "HIGH"
    assert base_default["generationConfig"]["thinkingConfig"] == {
        "includeThoughts": True,
        "thinkingLevel": "HIGH",
    }
    default_body = client._candidate_targets(
        spec_bare,
        base_default,
        cred,
        access_token=cred.access_token,
        project_id="",
    )[0][3]
    assert isinstance(default_body, bytes)
    assert _extract_field_48(default_body) is None

    base_legacy = _gemini_base_payload(
        spec_legacy_low,
        {"model": spec_legacy_low.public_id},
        msgs,
        credential_id=cred.credential_id,
    )
    assert base_legacy["_ve_include_thinking_field_48"] is True
    assert base_legacy["_ve_thinking_level"] == "LOW"
    legacy_body = client._candidate_targets(
        spec_legacy_low,
        base_legacy,
        cred,
        access_token=cred.access_token,
        project_id="",
    )[0][3]
    assert isinstance(legacy_body, bytes)
    assert _extract_field_48(legacy_body) == GEMINI_ROBIN_ThinkingLevel_Map["LOW"]

    base_budget_pos = _gemini_base_payload(
        spec_bare,
        {"model": spec_bare.public_id, "thinking_budget": 2048},
        msgs,
        credential_id=cred.credential_id,
    )
    assert base_budget_pos["generationConfig"]["thinkingConfig"] == {
        "includeThoughts": True,
        "thinkingBudget": 2048,
    }

    base_budget_zero = _gemini_base_payload(
        spec_bare,
        {"model": spec_bare.public_id, "thinking_budget": 0},
        msgs,
        credential_id=cred.credential_id,
    )
    assert "thinkingConfig" not in base_budget_zero.get("generationConfig", {})

    # Internal key stripped from CCPA payload
    ccpa = _gemini_ccpa_payload(spec_bare, base_override, "proj-selftest")
    assert "_ve_thinking_level" not in ccpa.get("request", {})

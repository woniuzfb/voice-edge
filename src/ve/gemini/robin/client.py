from __future__ import annotations

from ve.gemini.common.contracts import RobinRunActorProtocol
import ve.gemini.robin.client_stream as _m_ve_gemini_robin_client_stream
import ve.core.http_utils as _m_ve_core_http_utils
from ve.gemini.common.store import _robin_record_tool_hop_user_count
from ve.gemini.common.models import _VE_CHAINED_TURN_SEP
from ve.gemini.common.models import _ROBIN_ACTIVE_RUNS
from ve.gemini.common.models import _RobinSessionState
from ve.gemini.robin.projectors import _RobinRunState
from ve.gemini.common.models import _robin_strip_action_card_markers
from ve.gemini.robin.actor import _GeminiOpenedStream
from ve.gemini.robin.actor import _gemini_base_payload
from ve.gemini.robin.actor import _gemini_refresh_robin_turn_plan
from ve.gemini.robin.actor import GeminiTurnPlan
from ve.gemini.robin.actor import _robin_extract_chained_ask_user_question_followup
from ve.gemini.robin.pq_recovery import _RobinPqFaultError

from typing import (
    Any,
    AsyncGenerator,
    ClassVar,
    Sequence,
)
from starlette.responses import JSONResponse, Response
from pathlib import Path
import aiohttp
import asyncio
from datetime import datetime
import json
import os
import re
import time
import urllib.parse
import uuid

import ve.core.config as _m_ve_core_config
import ve.gemini.common.models as _m_ve_gemini_common_models
import ve.gemini.common.store as _m_ve_gemini_common_store
import ve.gemini.robin.state as _m_ve_gemini_robin_state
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
    GEMINI_CONNECT_TIMEOUT_SECONDS,
    GEMINI_DEFAULT_MODEL,
    GEMINI_FIRST_EVENT_TIMEOUT_SECONDS,
    GEMINI_GENAI_BASE_URL,
    GEMINI_MODEL_PREFIX,
    GEMINI_OAUTH_CLIENT_CONFIGS,
    GEMINI_OAUTH_TOKEN_URL,
    GEMINI_STREAM_IDLE_REMINDER_SECONDS,
    GEMINI_STREAM_IDLE_TIMEOUT_SECONDS,
    GEMINI_TITLE_RECENT_WINDOW_SECONDS,
    GEMINI_TITLE_SESSION_WAIT_SECONDS,
    GEMINI_TITLE_WAIT_SECONDS,
    GEMINI_USER_AGENT,
    GEMINI_VALID_BACKENDS,
    GEMINI_WEB_ERT_COALESCE_WINDOW_MS,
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
)
from ve.gemini.robin.harness_mirror import (
    _gemini_prepare_harness_mirror,
    _gemini_wrap_response_with_harness_mirror,
)
from ve.gemini.robin.payload import (
    GeminiTranscriptView,
    _gemini_parse_transcript,
    _robin_build_process_query_frames,
    _robin_find_session_by_boot_key,
    _robin_resolve_or_create_session,
    _robin_store_continuation,
)
from ve.gemini.robin.pq_recovery import (
    _robin_classify_pq_fault,
    _robin_plan_pq_recovery,
)
from ve.gemini.robin.projectors import (
    GEMINI_ROBIN_ACTION_CARD_MAX_RETRIES,
    _robin_build_action_card_retry_prompt,
    _robin_format_action_card_exhausted_text,
    _robin_parse_process_query_response,
)
from ve.gemini.robin.relay_client import (
    VE_RELAY_READY_TIMEOUT_SECONDS,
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
    _robin_peek_parked_stream,
    _robin_purge_dead_actor_slots_locked,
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


class GeminiHTTPClient:
    """Async relay for Gemini RobinService (gRPC over HTTP/2), CCPA, AICode, and GenAI."""

    RETRYABLE: ClassVar[frozenset[int]] = frozenset({408, 429, 500, 502, 503, 504})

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

    def _persist_refreshed_token(self, cred: GeminiOAuthCredential) -> None:
        with _GEMINI_RUNTIME_TOKEN_LOCK:
            _GEMINI_RUNTIME_TOKEN_CACHE[cred.credential_id] = (
                cred.access_token,
                cred.expiry,
                cred.project_id,
                cred.user_tier,
            )
        if not cred.source_path or cred.source_path.startswith(
            ("env:", "keychain:", "gemini_app:")
        ):
            return
        target = Path(cred.source_path)
        try:
            if not target.is_file():
                return
            existing = json.loads(target.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError):
            return
        if not isinstance(existing, dict):
            return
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
        try:
            target.write_text(json.dumps(existing, indent=2), encoding="utf-8")
        except OSError:
            pass

    async def ensure_access_token(
        self,
        session: aiohttp.ClientSession,
        cred: GeminiOAuthCredential,
        *,
        force_refresh: bool = False,
    ) -> str:
        pass
        if cred.is_api_key:
            return ""
        if force_refresh:
            with _GEMINI_RUNTIME_TOKEN_LOCK:
                _GEMINI_RUNTIME_TOKEN_CACHE.pop(cred.credential_id, None)
            if cred.auth_method == "gemini_app":
                with _GEMINI_APP_CRED_LOCK:
                    _m_ve_gemini_common_models._GEMINI_APP_CRED_CACHE = (0.0, [])
        else:
            with _GEMINI_RUNTIME_TOKEN_LOCK:
                cached = _GEMINI_RUNTIME_TOKEN_CACHE.get(cred.credential_id)
            if cached is not None:
                c_tok, c_exp, c_proj, c_tier = cached
                if (not cred.access_token or c_exp > cred.expiry) and c_tok:
                    cred.access_token = c_tok
                    cred.expiry = c_exp
                if not cred.project_id and c_proj:
                    cred.project_id = c_proj
                if not cred.user_tier and c_tier:
                    cred.user_tier = c_tier
        if not force_refresh and not cred.needs_refresh() and cred.access_token:
            return cred.access_token
        old_token = str(cred.access_token or "")
        cred_dev_id = _robin_get_device_id(cred.credential_id)
        if cred.auth_method == "gemini_app":
            with _GEMINI_APP_CRED_LOCK:
                _m_ve_gemini_common_models._GEMINI_APP_CRED_CACHE = (0.0, [])
            for fresh in await asyncio.to_thread(_gemini_read_gemini_app_credentials):
                # `email` is not part of the credential model; the fresh capture may
                # carry one in the future, so read it defensively instead of assuming
                # the attribute exists on either side.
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
                        _robin_migrate_account_caches(
                            old_token, cred.access_token, device_id=cred_dev_id
                        )
                        self._persist_refreshed_token(cred)
                        return cred.access_token
                    break
        if not cred.refresh_token:
            if cred.access_token and not force_refresh:
                return cred.access_token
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
            candidates = [(cred.auth_method, cred.client_id, cred.client_secret)]
            for method, cid, csecret in GEMINI_OAUTH_CLIENT_CONFIGS:
                if cid != cred.client_id:
                    candidates.append((method, cid, csecret))

        last_err = "OAuth token refresh failed"
        for attempt_idx, (method, cid, csecret) in enumerate(candidates):
            form: dict[str, str] = {
                "client_id": cid,
                "refresh_token": cred.refresh_token,
                "grant_type": "refresh_token",
            }
            if csecret:
                form["client_secret"] = csecret
            try:
                async with session.post(
                    GEMINI_OAUTH_TOKEN_URL,
                    data=form,
                    headers={"Content-Type": "application/x-www-form-urlencoded"},
                ) as resp:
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
                            _robin_migrate_account_caches(
                                old_token, access_token, device_id=cred_dev_id
                            )
                            self._persist_refreshed_token(cred)
                            return access_token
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
            except (aiohttp.ClientError, asyncio.TimeoutError, ValueError) as exc:
                last_err = str(exc) or exc.__class__.__name__

        if cred.access_token and not force_refresh and not cred.needs_refresh():
            return cred.access_token
        raise RuntimeError(f"Failed to refresh Gemini OAuth token: {last_err}")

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
                        self._persist_refreshed_token(cred)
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
            if "@VEH MCP Server" not in query_text:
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
        if not self.credentials:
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
            connect=GEMINI_CONNECT_TIMEOUT_SECONDS,
            sock_read=GEMINI_STREAM_IDLE_TIMEOUT_SECONDS,
        )
        session = aiohttp.ClientSession(timeout=timeout)
        try:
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
                missing_id_fields = _robin_desktop_identity().missing_fields()
                if missing_id_fields:
                    await session.close()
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
                sid_dbg_pre = str(base_payload.get("_ve_session_id") or "default")
                server_tok_pre = str(base_payload.get("_ve_robin_server_token") or "")
                resolved_mode = ""
                if device_id_pre:
                    # Resolve the account's mode id for the requested model category before building
                    # ProcessQuery frames so even the very first request carries `RequestMetadata.bard_mode_id`.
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
                            refreshed_tok = await self.ensure_access_token(
                                session, active_cred, force_refresh=True
                            )
                            if refreshed_tok:
                                access_token = refreshed_tok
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
                project_id = await self.ensure_project_id(
                    session, active_cred, access_token
                )

            targets = self._candidate_targets(
                spec, base_payload, active_cred, access_token, project_id
            )
            last_status = 502
            last_msg = "Gemini upstream request failed"

            for backend_name, url, headers, payload in targets:
                if backend_name == GEMINI_BACKEND_ROBIN:
                    device_id = str(
                        base_payload.get("_ve_robin_device_id") or ""
                    ).strip() or _robin_get_device_id(active_cred.credential_id)
                    folders = base_payload.get("_ve_robin_connected_folders") or [
                        os.getcwd()
                    ]
                    robin_tools = base_payload.get("_ve_robin_tools")
                    sid_dbg = str(base_payload.get("_ve_session_id") or "default")
                    dsh_sandbox_mode = str(
                        base_payload.get("_ve_dsh_sandbox_mode") or "workspace-write"
                    )
                    active_bard_mode_id = str(
                        base_payload.get("_ve_robin_bard_mode_id") or ""
                    ).strip() or _robin_account_bard_mode_id(
                        access_token, category=mode_cat_req
                    )
                    if device_id and robin_tools:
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
                    resp = await session.post(
                        url,
                        json=payload if isinstance(payload, dict) else None,
                        data=payload if isinstance(payload, bytes) else None,
                        headers=headers,
                    )

                if (
                    resp.status == 401
                    and not active_cred.is_api_key
                    and isinstance(headers, dict)
                    and "Authorization" in headers
                ):
                    raw_401 = await resp.read()
                    resp.release()
                    try:
                        refreshed_tok = await self.ensure_access_token(
                            session, active_cred, force_refresh=True
                        )
                    except Exception:
                        refreshed_tok = ""
                    if refreshed_tok:
                        access_token = refreshed_tok
                        headers = dict(headers)
                        headers["Authorization"] = f"Bearer {access_token}"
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
                    resp.release()
                    last_status = resp.status
                    _, last_msg = _m_ve_core_http_utils._parse_http_error_fields(
                        raw_err,
                        resp.status,
                        default_type="gemini_upstream_error",
                        provider_label="Gemini",
                    )
                    continue

                return (
                    _GeminiOpenedStream(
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
                    ),
                    None,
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
                    status_code=last_status if last_status >= 400 else 502,
                ),
            )
        except BaseException as exc:
            await _close_aiohttp_session_shielded(session)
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
        so this waits (bounded by `GEMINI_TITLE_WAIT_SECONDS`) instead of falling back to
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

        deadline = time.monotonic() + max(1.0, GEMINI_TITLE_WAIT_SECONDS)

        # Case 1: the chat request already created its session (it may also race a few ms
        # behind the title request). Accept only a session created within the recent
        # window, so a repeated prompt never binds to an older conversation.
        sess_state = lookup_session(arrived_at - GEMINI_TITLE_RECENT_WINDOW_SECONDS)

        # Case 2: the chat request has not arrived yet (measured 7ms later at 20:39:52).
        # Wait for it and accept only sessions created after this title request arrived.
        if sess_state is None:
            session_wait_deadline = min(
                deadline, time.monotonic() + GEMINI_TITLE_SESSION_WAIT_SECONDS
            )
            while sess_state is None and time.monotonic() < session_wait_deadline:
                await asyncio.sleep(0.1)
                sess_state = lookup_session(arrived_at - 0.5)

        if (
            sess_state is not None
            and not sess_state.conversation_id
            and sess_state.conversation_ready_event is not None
        ):
            try:
                await asyncio.wait_for(
                    sess_state.conversation_ready_event.wait(),
                    timeout=min(8.0, max(0.1, deadline - time.monotonic())),
                )
            except (TimeoutError, asyncio.TimeoutError):
                pass
            except Exception:
                pass

        ready = final_title(sess_state.title) if sess_state is not None else ""
        if ready:
            self._last_title_source = "session_cache"
            return ready

        poll_interval = 0.4
        next_poll_at = time.monotonic()
        fetch_error = ""
        if self.credentials:
            active_cred = self.credentials[0]
            timeout = aiohttp.ClientTimeout(total=8.0, connect=4.0)
            async with aiohttp.ClientSession(timeout=timeout) as t_sess:
                while time.monotonic() < deadline:
                    latest_sess = lookup_session(
                        arrived_at - GEMINI_TITLE_RECENT_WINDOW_SECONDS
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
                            fetch_budget = max(0.5, deadline - time.monotonic())
                            access_token = await asyncio.wait_for(
                                self.ensure_access_token(t_sess, active_cred),
                                timeout=fetch_budget,
                            )
                            device_id = _robin_get_device_id(active_cred.credential_id)
                            # Never let one fetch push the request past the client's
                            # timeout: the poll must stay inside the remaining budget.
                            fetch_budget = max(0.5, deadline - time.monotonic())
                            fetched, source = await asyncio.wait_for(
                                _robin_fetch_server_title(
                                    t_sess,
                                    access_token,
                                    target_conv_id,
                                    device_id=device_id,
                                ),
                                timeout=min(8.0, fetch_budget),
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
                    if title_ev is not None:
                        try:
                            await asyncio.wait_for(
                                title_ev.wait(), timeout=min(0.25, remaining)
                            )
                        except (TimeoutError, asyncio.TimeoutError):
                            pass
                        except Exception:
                            await asyncio.sleep(min(0.25, remaining))
                    else:
                        await asyncio.sleep(min(0.25, remaining))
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

    async def chat_stream(
        self,
        spec: GeminiModelSpec,
        base_payload: dict[str, Any],
        messages: list[Any],
        *,
        request: Any = None,
    ) -> tuple[AsyncGenerator[bytes, None] | None, Response | None]:
        session_id = str(base_payload.get("_ve_session_id") or "default")
        session_key = str(base_payload.get("_ve_session_key") or session_id)
        boot_key = str(base_payload.get("_ve_boot_key") or session_key)
        full_key = str(base_payload.get("_ve_full_key") or "")
        robin_tools = base_payload.get("_ve_robin_tools")
        has_robin_tools = isinstance(robin_tools, list) and bool(robin_tools)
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
        plan = _gemini_refresh_robin_turn_plan(
            base_payload,
            transcript,
            session_id=session_id,
            session_key=session_key,
            boot_key=boot_key,
            full_key=full_key,
        )
        if prior_lookup_keys:
            dead_prior_actors: list[RobinRunActorProtocol] = []
            for pk in prior_lookup_keys:
                cand_dead = _robin_peek_parked_stream(pk)
                if cand_dead is not None and _robin_is_dead_parked_actor(cand_dead):
                    with _m_ve_gemini_robin_state._ROBIN_PARKED_STREAMS_LOCK:
                        _robin_purge_dead_actor_slots_locked(cand_dead, pk)
                    if all(cand_dead is not d for d in dead_prior_actors):
                        dead_prior_actors.append(cand_dead)
            for dead_cand in dead_prior_actors:
                _robin_release_parked_stream_sync(dead_cand)
        req_kind = plan.request_kind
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
            robin_tools = None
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
            completion_id_u = f"chatcmpl-{uuid.uuid4().hex[:24]}"
            created_u = int(time.time())

            async def _uncompact_ack_sse() -> AsyncGenerator[bytes, None]:
                chunk_body = {
                    "id": completion_id_u,
                    "object": "chat.completion.chunk",
                    "created": created_u,
                    "model": spec.public_id,
                    "choices": [
                        {
                            "index": 0,
                            "delta": {"role": "assistant", "content": ""},
                            "finish_reason": None,
                        }
                    ],
                }
                chunk_end = {
                    "id": completion_id_u,
                    "object": "chat.completion.chunk",
                    "created": created_u,
                    "model": spec.public_id,
                    "choices": [
                        {
                            "index": 0,
                            "delta": {},
                            "finish_reason": "stop",
                        }
                    ],
                }
                yield f"data: {json.dumps(chunk_body, ensure_ascii=False)}\n\n".encode(
                    "utf-8"
                )
                yield f"data: {json.dumps(chunk_end, ensure_ascii=False)}\n\n".encode(
                    "utf-8"
                )
                yield b"data: [DONE]\n\n"

            return _uncompact_ack_sse(), None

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
            completion_id_t = f"chatcmpl-{uuid.uuid4().hex[:24]}"
            created_t = int(time.time())

            async def _server_title_sse() -> AsyncGenerator[bytes, None]:
                chunk_body = {
                    "id": completion_id_t,
                    "object": "chat.completion.chunk",
                    "created": created_t,
                    "model": spec.public_id,
                    "choices": [
                        {
                            "index": 0,
                            "delta": {"role": "assistant", "content": server_title},
                            "finish_reason": None,
                        }
                    ],
                }
                chunk_end = {
                    "id": completion_id_t,
                    "object": "chat.completion.chunk",
                    "created": created_t,
                    "model": spec.public_id,
                    "choices": [
                        {
                            "index": 0,
                            "delta": {},
                            "finish_reason": "stop",
                        }
                    ],
                }
                yield f"data: {json.dumps(chunk_body, ensure_ascii=False)}\n\n".encode(
                    "utf-8"
                )
                yield f"data: {json.dumps(chunk_end, ensure_ascii=False)}\n\n".encode(
                    "utf-8"
                )
                yield b"data: [DONE]\n\n"

            return _server_title_sse(), None

        # Dispatch directly from `plan.request_kind` and `plan.matched_actor`
        actor: _RobinRunActor | None = plan.matched_actor
        mid_turn_compacted = False
        flush_cached_actor_only = (
            req_kind == TurnRequestKind.CRASH_RECOVERY_FLUSH_AND_CHAIN
        )
        tail_human_user_texts = list(transcript.tail_human_user_texts)
        tail_human_attachments = list(transcript.tail_human_attachments)
        tail_notice_user_count = transcript.tail_notice_user_count
        last_asst_hop_key = transcript.last_asst_hop_key
        last_asst_tc_ids = set(transcript.last_asst_tc_ids)
        tail_tool_ids = set(transcript.tail_tool_ids)
        tail_tool_outputs = list(transcript.tail_tool_outputs)
        tail_spliced_user_texts = list(transcript.tail_spliced_user_texts)

        if actor is not None:
            chained_ask_queued = False
            if tail_tool_outputs and (
                flush_cached_actor_only
                or req_kind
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
                        tail_tool_outputs,
                        last_asst_msg_for_hop=transcript.last_asst_msg_for_hop,
                        tool_ledger=getattr(actor.run, "tool_ledger", None),
                        active_decoder_pending_ids=active_dec_pending_ids,
                        already_chained_ids=actor.run.chained_ask_tool_call_ids,
                        retired_only=not flush_cached_actor_only,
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
                req_kind
                in (
                    TurnRequestKind.CRASH_RECOVERY_DEFERRED_CHAIN,
                    TurnRequestKind.CRASH_RECOVERY_FLUSH_AND_CHAIN,
                )
                or not transcript.is_tool_continuation
            ) and (tail_human_user_texts or tail_human_attachments):
                queued_user_followup = True
                for t_u in tail_human_user_texts:
                    if t_u and (
                        not actor.run.pending_chained_followup_texts
                        or actor.run.pending_chained_followup_texts[-1] != t_u
                    ):
                        actor.run.pending_chained_followup_texts.append(t_u)
                for att_u in tail_human_attachments:
                    if att_u not in actor.run.pending_chained_followup_attachments:
                        actor.run.pending_chained_followup_attachments.append(att_u)
                if not actor.run.pending_chained_pre_user_messages:
                    pre_u_idx = transcript.trailing_user_start_idx
                    if 0 < pre_u_idx <= len(messages):
                        actor.run.pending_chained_pre_user_messages = list(
                            messages[:pre_u_idx]
                        )
                    else:
                        actor.run.pending_chained_pre_user_messages = list(
                            actor.run.initial_messages or messages
                        )
                if prompt_context and (
                    "<crash_recovery_context>" in prompt_context
                    or not actor.run.pending_chained_prompt_context
                ):
                    actor.run.pending_chained_prompt_context = prompt_context
                if last_asst_hop_key:
                    _robin_record_tool_hop_user_count(
                        last_asst_hop_key, tail_notice_user_count
                    )
            elif chained_ask_queued:
                if not actor.run.pending_chained_pre_user_messages:
                    actor.run.pending_chained_pre_user_messages = list(
                        actor.run.initial_messages or messages
                    )
                if last_asst_hop_key:
                    _robin_record_tool_hop_user_count(
                        last_asst_hop_key, tail_notice_user_count
                    )
            if (
                queued_user_followup or chained_ask_queued
            ) and not flush_cached_actor_only:
                _gemini_debug_log_event(
                    session_id,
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
            if flush_cached_actor_only:
                actor.pending_tool_calls.clear()
                actor.decoder.pending_tool_calls.clear()
                if actor.run.execution_state == "WAITING_TOOLS":
                    actor.run.execution_state = "RUNNING"
                    actor.run.attachment_state = "STREAMING"
                if actor.tools_resumed_event is not None:
                    actor.tools_resumed_event.set()
                if last_asst_hop_key:
                    _robin_record_tool_hop_user_count(
                        last_asst_hop_key, tail_notice_user_count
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
                if pending_ids and not tail_tool_outputs and tail_spliced_user_texts:
                    matched_id = next(
                        (
                            str(tc.get("id") or "").strip()
                            for tc in pending_list
                            if isinstance(tc, dict)
                            and str(tc.get("id") or "").strip() in last_asst_tc_ids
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
                    messages = [
                        *messages,
                        {
                            "role": "tool",
                            "tool_call_id": matched_id,
                            "name": matched_name or "tool_result",
                            "content": "\n\n".join(tail_spliced_user_texts),
                        },
                    ]

        if actor is not None:
            if (
                has_robin_tools
                and actor.run.dsh_tools
                and not is_auxiliary_req
                and not flush_cached_actor_only
                and not actor._is_ert_closing()
            ):
                _relay_bind_active_run(actor.run, actor)
            if not _dsh_messages_has_explicit_policy(messages):
                if actor.run.dsh_sandbox_mode:
                    dsh_sandbox_mode = actor.run.dsh_sandbox_mode
                if actor.run.dsh_approval_policy:
                    dsh_approval_policy = actor.run.dsh_approval_policy
            cur_comp_sig = _dsh_latest_compaction_signature(messages)
            if cur_comp_sig and cur_comp_sig != actor.run.initial_compaction_sig:
                actor.run.mid_turn_compacted = True
            mid_turn_compacted = actor.run.mid_turn_compacted
            if mid_turn_compacted:
                _robin_mark_session_compacted(
                    actor.run.initial_messages or messages,
                    credential_id=actor.credential_id,
                )
            if flush_cached_actor_only:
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
                        messages,
                        dsh_sandbox_mode=dsh_sandbox_mode,
                        dsh_approval_policy=dsh_approval_policy,
                    )
                except Exception as exc:
                    _llm_log.warning("Robin submit_tool_results raised: %s", exc)
                    submit_status = "send_failed"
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
                        actor.session_id or session_id,
                        actor,
                        is_auxiliary=is_auxiliary_req,
                    )
                else:
                    _robin_release_parked_stream_sync(actor)
                _llm_log.warning(
                    "Robin continuation carried no usable tool output (session=%s conversation=%s run=%s)",
                    session_id,
                    actor.conversation_id,
                    actor.run.run_id,
                )
                return (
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
                        actor.session_id or session_id,
                        actor,
                        is_auxiliary=is_auxiliary_req,
                    )
                else:
                    _robin_release_parked_stream_sync(actor)
                return (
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
            if not mid_turn_compacted and not flush_cached_actor_only:
                actor.session_id = session_id
                actor.session_key = session_key
                if boot_key:
                    actor.boot_key = boot_key
                if full_key:
                    actor.full_key = full_key

        if actor is not None:
            opened = _GeminiOpenedStream(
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
            )
        else:
            if req_kind == TurnRequestKind.SHORT_CIRCUIT_FORK_CANCEL:
                _gemini_debug_log_event(
                    session_id,
                    "fork_choice_cancelled",
                    {"session_key": session_key},
                )
                completion_id_c = f"chatcmpl-{uuid.uuid4().hex[:24]}"
                created_c = int(time.time())

                async def _fork_cancelled_sse() -> AsyncGenerator[bytes, None]:
                    chunk_body = {
                        "id": completion_id_c,
                        "object": "chat.completion.chunk",
                        "created": created_c,
                        "model": spec.public_id,
                        "choices": [
                            {
                                "index": 0,
                                "delta": {
                                    "role": "assistant",
                                    "content": _VE_FORK_CANCELLED_REPLY,
                                },
                                "finish_reason": None,
                            }
                        ],
                    }
                    chunk_end = {
                        "id": completion_id_c,
                        "object": "chat.completion.chunk",
                        "created": created_c,
                        "model": spec.public_id,
                        "choices": [
                            {
                                "index": 0,
                                "delta": {},
                                "finish_reason": "stop",
                            }
                        ],
                    }
                    yield f"data: {json.dumps(chunk_body, ensure_ascii=False)}\n\n".encode(
                        "utf-8"
                    )
                    yield f"data: {json.dumps(chunk_end, ensure_ascii=False)}\n\n".encode(
                        "utf-8"
                    )
                    yield b"data: [DONE]\n\n"

                return _fork_cancelled_sse(), None

            if req_kind == TurnRequestKind.SHORT_CIRCUIT_POST_NOTICE:
                _gemini_debug_log_event(
                    session_id,
                    "post_turn_job_notice_ignored",
                    {"session_key": session_key},
                )
                completion_id_n = f"chatcmpl-{uuid.uuid4().hex[:24]}"
                created_n = int(time.time())

                async def _post_turn_notice_ack_sse() -> AsyncGenerator[bytes, None]:
                    chunk_body = {
                        "id": completion_id_n,
                        "object": "chat.completion.chunk",
                        "created": created_n,
                        "model": spec.public_id,
                        "choices": [
                            {
                                "index": 0,
                                "delta": {
                                    "role": "assistant",
                                    "content": "",
                                },
                                "finish_reason": None,
                            }
                        ],
                    }
                    chunk_end = {
                        "id": completion_id_n,
                        "object": "chat.completion.chunk",
                        "created": created_n,
                        "model": spec.public_id,
                        "choices": [
                            {
                                "index": 0,
                                "delta": {},
                                "finish_reason": "stop",
                            }
                        ],
                    }
                    yield f"data: {json.dumps(chunk_body, ensure_ascii=False)}\n\n".encode(
                        "utf-8"
                    )
                    yield f"data: {json.dumps(chunk_end, ensure_ascii=False)}\n\n".encode(
                        "utf-8"
                    )
                    yield b"data: [DONE]\n\n"

                return _post_turn_notice_ack_sse(), None

            if req_kind == TurnRequestKind.SHORT_CIRCUIT_ABORTED_TOOL_STOP:
                await _robin_flush_deferred_aborts()
                _gemini_debug_log_event(
                    session_id,
                    "aborted_tool_stop_short_circuit",
                    {
                        "session_key": session_key,
                        "tail_tool_ids": sorted(tail_tool_ids),
                    },
                )
                completion_id_s = f"chatcmpl-{uuid.uuid4().hex[:24]}"
                created_s = int(time.time())

                async def _aborted_tool_stop_ack_sse() -> AsyncGenerator[bytes, None]:
                    chunk_body = {
                        "id": completion_id_s,
                        "object": "chat.completion.chunk",
                        "created": created_s,
                        "model": spec.public_id,
                        "choices": [
                            {
                                "index": 0,
                                "delta": {"role": "assistant", "content": ""},
                                "finish_reason": None,
                            }
                        ],
                    }
                    chunk_end = {
                        "id": completion_id_s,
                        "object": "chat.completion.chunk",
                        "created": created_s,
                        "model": spec.public_id,
                        "choices": [
                            {
                                "index": 0,
                                "delta": {},
                                "finish_reason": "stop",
                            }
                        ],
                    }
                    yield f"data: {json.dumps(chunk_body, ensure_ascii=False)}\n\n".encode(
                        "utf-8"
                    )
                    yield f"data: {json.dumps(chunk_end, ensure_ascii=False)}\n\n".encode(
                        "utf-8"
                    )
                    yield b"data: [DONE]\n\n"

                return _aborted_tool_stop_ack_sse(), None

            if req_kind == TurnRequestKind.SHORT_CIRCUIT_FORK_PROMPT:
                fork_call_id = f"{_VE_FORK_CALL_ID_PREFIX}{uuid.uuid4().hex[:12]}"
                cand_conv = str(base_payload.get("_ve_fork_candidate_conv_id") or "")
                cand_list = base_payload.get("_ve_fork_candidates")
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
                            c_sk.split("::fork::", 1)[1]
                            if "::fork::" in c_sk
                            else "主分支"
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
                fork_payload_dict: dict[str, Any] = {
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
                if base_payload.get("_ve_fork_prompt_use_neg_timeout"):
                    fork_payload_dict["timeout"] = -1
                fork_args = json.dumps(fork_payload_dict, ensure_ascii=False)
                _gemini_debug_log_event(
                    session_id,
                    "fork_choice_prompt",
                    {
                        "fork_call_id": fork_call_id,
                        "candidate_conv_id": cand_conv,
                    },
                )
                completion_id_f = f"chatcmpl-{uuid.uuid4().hex[:24]}"
                created_f = int(time.time())

                async def _fork_prompt_sse() -> AsyncGenerator[bytes, None]:
                    chunk_tc = {
                        "id": completion_id_f,
                        "object": "chat.completion.chunk",
                        "created": created_f,
                        "model": spec.public_id,
                        "choices": [
                            {
                                "index": 0,
                                "delta": {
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
                                "finish_reason": None,
                            }
                        ],
                    }
                    chunk_end = {
                        "id": completion_id_f,
                        "object": "chat.completion.chunk",
                        "created": created_f,
                        "model": spec.public_id,
                        "choices": [
                            {
                                "index": 0,
                                "delta": {},
                                "finish_reason": "tool_calls",
                            }
                        ],
                    }
                    yield f"data: {json.dumps(chunk_tc, ensure_ascii=False)}\n\n".encode(
                        "utf-8"
                    )
                    yield f"data: {json.dumps(chunk_end, ensure_ascii=False)}\n\n".encode(
                        "utf-8"
                    )
                    yield b"data: [DONE]\n\n"

                return _fork_prompt_sse(), None

            if req_kind == TurnRequestKind.ORPHANED_TOOL_CONTINUATION:
                # The client is handing back tool results but no live parked run owns
                # them. Opening a ProcessQuery here is what turns one model answer into
                # a chain of brand-new conversations, so refuse the hop instead.
                _llm_log.warning(
                    "Robin tool continuation has no live parked stream (session=%s tail_tool_ids=%s last_assistant_tool_ids=%s); refusing to open a new ProcessQuery",
                    session_id,
                    sorted(tail_tool_ids),
                    sorted(last_asst_tc_ids),
                )
                return (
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
            init_prov_epoch = 0
            resolved_sess: _RobinSessionState | None = None
            if not is_auxiliary_req:
                # Resolve or pre-register session state (`boot_key` / `full_key`) so concurrent
                # DSH title generation requests can immediately locate and await `conversation_ready_event`.
                resolved_sess = _robin_resolve_or_create_session(
                    session_id,
                    messages,
                    credential_id=active_principal,
                    connected_folders=list(
                        base_payload.get("_ve_robin_connected_folders") or [os.getcwd()]
                    ),
                )
                if resolved_sess.binding_state == "provisional":
                    init_prov_epoch = resolved_sess.owner_epoch

            if _relay_enabled() and has_robin_tools and not is_auxiliary_req:
                # Only a new main user turn that carries tools depends on the relay: the
                # model reaches DSH tools through the public MCP endpoint, so a missing
                # tunnel would burn a turn that can never call a tool.
                ready = await asyncio.to_thread(
                    _relay_wait_ready, VE_RELAY_READY_TIMEOUT_SECONDS
                )
                if not ready:
                    _llm_log.warning(
                        "VEH relay is not ready; refusing to start ProcessQuery "
                        "(session=%s)",
                        session_id,
                    )
                    return (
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
                cur_conv_id = str(base_payload.get("_ve_robin_conv_id") or "").strip()
                is_new_remote_conversation = not bool(cur_conv_id)
                cur_tools_hash = _robin_tools_signature(
                    robin_tools, prompt_context=prompt_context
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
                    base_payload = dict(base_payload)
                    base_payload["_ve_relay_inject_veh_mention"] = True
                    base_payload["_ve_relay_veh_tools_hash"] = cur_tools_hash
            elif not has_robin_tools and not is_auxiliary_req:
                # When a follow-up request carries no `tools`, drop any lingering Relay
                # bindings belonging to this session across all active runs so stale
                # tool calls cannot leak into a tool-less turn.
                cur_conv_id = str(base_payload.get("_ve_robin_conv_id") or "").strip()
                _relay_clear_session_runs(
                    session_key=session_key,
                    boot_key=boot_key,
                    full_key=full_key,
                    conv_id=cur_conv_id,
                )

            pre_run: _RobinRunState | None = None
            if has_robin_tools and not is_auxiliary_req:
                # Prepare `run.tool_ledger` and publish the MCP tool catalog before
                # `ProcessQuery` opens so `tools/list` is ready immediately.
                pre_run = _RobinRunState(
                    run_id=f"run_{uuid.uuid4().hex[:12]}",
                    session_key=session_key,
                    client_session_id=session_id,
                    principal_id=active_principal,
                    boot_key=boot_key,
                    full_key=full_key,
                    parent_conv_id=str(base_payload.get("_ve_robin_conv_id") or ""),
                    parent_req_id=str(
                        base_payload.get("_ve_robin_parent_req_id") or ""
                    ),
                    parent_resp_id=str(
                        base_payload.get("_ve_robin_parent_resp_id") or ""
                    ),
                    connected_folders=list(
                        base_payload.get("_ve_robin_connected_folders") or [os.getcwd()]
                    ),
                    dsh_sandbox_mode=dsh_sandbox_mode,
                    dsh_approval_policy=dsh_approval_policy,
                    dsh_tools=(
                        list(robin_tools) if isinstance(robin_tools, list) else []
                    ),
                    prompt_context=prompt_context,
                    query_text=str(base_payload.get("_ve_query_text") or ""),
                    provisional_owner_epoch=init_prov_epoch,
                    conv_base_msg_idx=int(
                        base_payload.get("_ve_conv_base_msg_idx") or 0
                    ),
                    synced_turn_count=int(
                        base_payload.get("_ve_synced_turn_count") or 0
                    ),
                    base_context_tokens=int(
                        base_payload.get("_ve_base_context_tokens") or 0
                    ),
                    initial_messages=list(messages),
                    veh_mcp_tools_hash=str(
                        base_payload.get("_ve_relay_veh_tools_hash") or ""
                    ),
                    submission_state="PREPARED",
                    execution_state="SUBMITTING",
                    attachment_state="STREAMING",
                    identity_ready_event=asyncio.Event(),
                )
                _ROBIN_ACTIVE_RUNS[pre_run.run_id] = pre_run
                if pre_run.dsh_tools:
                    _relay_bind_active_run(pre_run, None)

            opened_cand, err_resp = await self._open_stream(spec, base_payload)
            if err_resp is not None or opened_cand is None:
                if pre_run is not None:
                    _ROBIN_ACTIVE_RUNS.pop(pre_run.run_id, None)
                    _relay_clear_active_run(pre_run)
                return None, err_resp
            opened = opened_cand
            if pre_run is not None:
                if opened.backend == GEMINI_BACKEND_ROBIN and opened.run is None:
                    pre_run.principal_id = opened.credential_id or active_principal
                    pre_run.submission_state = "SENT"
                    pre_run.execution_state = "RUNNING"
                    opened.run = pre_run
                    _m_ve_gemini_common_store.get_dsh_store().save_run(pre_run)
                else:
                    _ROBIN_ACTIVE_RUNS.pop(pre_run.run_id, None)
                    _relay_clear_active_run(pre_run)

        completion_id = f"chatcmpl-{uuid.uuid4().hex[:24]}"
        created_ts = int(time.time())

        if opened.backend != GEMINI_BACKEND_ROBIN:

            async def _sse_gen() -> AsyncGenerator[bytes, None]:
                converter = _GeminiStreamConverter(
                    completion_id, created_ts, spec.public_id
                )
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

            return _sse_gen(), None

        # RobinService native gRPC stream backed by decoupled `_RobinRunActor`
        if opened.run is not None:
            run = opened.run
        else:
            run = _RobinRunState(
                run_id=f"run_{uuid.uuid4().hex[:12]}",
                session_key=session_key,
                client_session_id=session_id,
                principal_id=opened.credential_id or "default",
                boot_key=boot_key,
                full_key=full_key,
                parent_conv_id=str(base_payload.get("_ve_robin_conv_id") or ""),
                parent_req_id=str(base_payload.get("_ve_robin_parent_req_id") or ""),
                parent_resp_id=str(base_payload.get("_ve_robin_parent_resp_id") or ""),
                connected_folders=list(
                    base_payload.get("_ve_robin_connected_folders") or [os.getcwd()]
                ),
                dsh_sandbox_mode=dsh_sandbox_mode,
                dsh_approval_policy=dsh_approval_policy,
                dsh_tools=list(robin_tools) if isinstance(robin_tools, list) else [],
                prompt_context=prompt_context,
                query_text=str(base_payload.get("_ve_query_text") or ""),
                conv_base_msg_idx=int(base_payload.get("_ve_conv_base_msg_idx") or 0),
                synced_turn_count=int(base_payload.get("_ve_synced_turn_count") or 0),
                base_context_tokens=int(
                    base_payload.get("_ve_base_context_tokens") or 0
                ),
                initial_messages=list(messages),
                veh_mcp_tools_hash=str(
                    base_payload.get("_ve_relay_veh_tools_hash") or ""
                ),
                submission_state="SENT",
                execution_state="RUNNING",
                attachment_state="STREAMING",
                identity_ready_event=asyncio.Event(),
            )
            opened.run = run
            _ROBIN_ACTIVE_RUNS[run.run_id] = run
            _m_ve_gemini_common_store.get_dsh_store().save_run(run)

        est_msgs_for_tok = (
            list(run.initial_messages)
            if (flush_cached_actor_only and run.initial_messages)
            else list(messages)
        )
        est_query_for_tok = (
            run.query_text
            if flush_cached_actor_only
            else str(base_payload.get("_ve_query_text") or "")
        )
        est_prompt_tokens, est_cached_tokens = _robin_estimate_session_usage(
            est_msgs_for_tok,
            prompt_context,
            est_query_for_tok,
            has_remote_parent=bool(
                run.parent_conv_id
                or (
                    base_payload.get("_ve_robin_conv_id")
                    and base_payload.get("_ve_robin_parent_req_id")
                )
            ),
            is_tool_continuation=bool(
                actor is not None and not flush_cached_actor_only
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
                actor is not None
                and not flush_cached_actor_only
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
                spec.public_id,
                run=run,
                dsh_tools=run.dsh_tools,
                prompt_tokens=est_prompt_tokens,
                cached_tokens=est_cached_tokens,
                report_usage=not is_compaction_req,
            )
            opened.robin_decoder = decoder
        else:
            decoder = opened.robin_decoder
            decoder.completion_id = completion_id
            decoder.created = created_ts
            decoder.model_id = spec.public_id
            decoder.prompt_tokens = est_prompt_tokens
            decoder.cached_tokens = est_cached_tokens
            decoder.report_usage = not is_compaction_req

        if actor is None:
            if not is_auxiliary_req:
                pop_keys = (
                    (session_id, session_key)
                    if "::fork::" in session_key
                    else (session_id, session_key, boot_key, full_key)
                )
                cur_conv_for_cleanup = str(
                    decoder.conversation_id
                    or run.conversation_id
                    or run.parent_conv_id
                    or ""
                ).strip()
                stale_actors_to_release: list[RobinRunActorProtocol] = []
                with _m_ve_gemini_robin_state._ROBIN_PARKED_STREAMS_LOCK:
                    seen_cleanup_ids: set[int] = set()
                    for k in pop_keys:
                        if not k:
                            continue
                        cand = _m_ve_gemini_robin_state._ROBIN_PARKED_STREAMS.get(k)
                        if cand is None or id(cand) in seen_cleanup_ids:
                            continue
                        seen_cleanup_ids.add(id(cand))
                        if _robin_is_independent_live_tool_actor(
                            cand,
                            session_id=session_id,
                            session_key=session_key,
                            conv_id=cur_conv_for_cleanup,
                            exclude_run_id=run.run_id,
                        ):
                            cand_run_slot = (
                                f"run::{cand.run.run_id}" if cand.run.run_id else ""
                            )
                            if cand_run_slot:
                                _m_ve_gemini_robin_state._ROBIN_PARKED_STREAMS[
                                    cand_run_slot
                                ] = cand
                            continue
                        stale_actors_to_release.append(cand)
                for stale_actor in stale_actors_to_release:
                    _robin_evict_specific_parked_actor(stale_actor, *pop_keys)
                    _robin_release_parked_stream_sync(stale_actor, abort_remote=True)
            actor = _RobinRunActor(
                session_id=session_id,
                session_key=session_key,
                boot_key=boot_key,
                full_key=full_key,
                http_session=opened.session,
                response=opened.response,
                iterator=opened.iterator,
                decoder=decoder,
                run=run,
                conversation_id=decoder.conversation_id,
                request_id=decoder.request_id,
                response_id=decoder.response_id,
                op_id=decoder.op_id,
                ert_response=opened.ert_response,
                ert_iterator=opened.ert_iterator,
                mux_queue=opened.mux_queue,
                pq_pump_task=opened.pq_pump_task,
                ert_pump_task=opened.ert_pump_task,
                presence_task=opened.presence_task,
                credential_id=opened.credential_id,
                access_token=opened.access_token,
                server_token=opened.server_token,
                device_id=opened.device_id,
                bard_mode_id=opened.bard_mode_id,
                mode_category=opened.mode_category,
                has_robin_tools=has_robin_tools,
                credential=self.credentials[0] if self.credentials else None,
                token_refresher=self.ensure_access_token,
            )
        else:
            actor.has_robin_tools = has_robin_tools or actor.has_robin_tools
            if actor.credential is None and self.credentials:
                actor.credential = self.credentials[0]
            if actor.token_refresher is None:
                actor.token_refresher = self.ensure_access_token

        if has_robin_tools and run.dsh_tools and not is_auxiliary_req:
            # The MCP catalog is served from this run's ledger, so publish the owner now.
            _relay_bind_active_run(run, actor)

        async def _robin_gen() -> AsyncGenerator[bytes, None]:
            nonlocal actor, decoder, run, session_id, flush_cached_actor_only
            assert actor is not None
            assert decoder is not None
            cur_attempt: _RobinAttemptContext | None = _RobinAttemptContext(
                attempt_index=0,
                actor=actor,
                decoder=decoder,
                run=run,
                session_id=session_id,
                session_key=session_key,
                boot_key=boot_key,
                full_key=full_key,
                messages=list(messages),
                prompt_context=prompt_context,
                is_auxiliary_req=is_auxiliary_req,
                is_compaction_req=is_compaction_req,
                flush_cached_actor_only=flush_cached_actor_only,
                provisional_owner_epoch=int(
                    getattr(run, "provisional_owner_epoch", 0) or 0
                ),
            )
            idle_reminder_interval = max(
                0.05, float(GEMINI_STREAM_IDLE_REMINDER_SECONDS or 60.0)
            )
            pre_identity_timeout = max(
                0.05, float(GEMINI_FIRST_EVENT_TIMEOUT_SECONDS or 120.0)
            )
            poll_wait_timeout = min(1.0, idle_reminder_interval, pre_identity_timeout)
            stream_emitted_reasoning = False
            while cur_attempt is not None:
                attempt = cur_attempt
                cur_attempt = None
                actor = attempt.actor
                assert actor is not None
                decoder = attempt.decoder
                run = attempt.run
                session_id = attempt.session_id
                flush_cached_actor_only = attempt.flush_cached_actor_only
                mux_q = actor.mux_queue

                attempt_started_monotonic = time.monotonic()
                last_sse_yield_monotonic = attempt_started_monotonic
                last_visible_progress_monotonic = attempt_started_monotonic
                attempt_yielded_answer_chars = 0
                attempt_yielded_tool_calls = 0

                def _record_delivered(
                    chunk_dict: dict[str, Any],
                    _att: _RobinAttemptContext = attempt,
                ) -> None:
                    nonlocal stream_emitted_reasoning
                    nonlocal attempt_yielded_answer_chars
                    nonlocal attempt_yielded_tool_calls
                    for choice in chunk_dict.get("choices") or []:
                        delta_obj = choice.get("delta") or {}
                        content_str = delta_obj.get("content")
                        if isinstance(content_str, str) and content_str:
                            attempt_yielded_answer_chars += len(content_str)
                            _att.run.last_sse_delivered_answer_len += len(content_str)
                        if delta_obj.get("reasoning_content"):
                            stream_emitted_reasoning = True
                        for tool_call in delta_obj.get("tool_calls") or []:
                            tc_id_str = str(tool_call.get("id") or "")
                            if tc_id_str:
                                attempt_yielded_tool_calls += 1
                                if tc_id_str not in _att.sse_tool_index_by_id:
                                    _att.sse_tool_index_by_id[tc_id_str] = len(
                                        _att.sse_tool_index_by_id
                                    )
                                tool_call["index"] = _att.sse_tool_index_by_id[
                                    tc_id_str
                                ]
                                _att.delivered_tool_ids.add(tc_id_str)
                                _att.decoder.delivered_tool_call_ids.add(tc_id_str)
                                now_deliv = time.monotonic()
                                deliv_source = ""
                                deliv_name = str(
                                    (tool_call.get("function") or {}).get("name") or ""
                                )
                                for tc_entry in _att.decoder.pending_tool_calls:
                                    if (
                                        isinstance(tc_entry, dict)
                                        and str(tc_entry.get("id") or "") == tc_id_str
                                    ):
                                        tc_entry["_delivery_state"] = "DELIVERED_TO_DSH"
                                        tc_entry["_delivered_monotonic"] = now_deliv
                                        deliv_source = str(
                                            tc_entry.get("_source") or deliv_source
                                        )
                                        if not deliv_name:
                                            deliv_name = str(tc_entry.get("name") or "")
                                        break
                                inv_deliv = _att.run.tool_ledger.by_public_id.get(
                                    tc_id_str
                                )
                                if inv_deliv is not None:
                                    inv_deliv.dispatched_monotonic = now_deliv + 2.5
                                    if not deliv_source:
                                        deliv_source = inv_deliv.source
                                    if not deliv_name:
                                        deliv_name = inv_deliv.dsh_tool_name
                                _emit_tool_call_event(
                                    _att.run.client_session_id
                                    or _att.run.session_key
                                    or _att.run.run_id,
                                    phase="delivered_to_dsh",
                                    run=_att.run,
                                    decoder=_att.decoder,
                                    public_tool_call_id=tc_id_str,
                                    wire_call_id=(
                                        inv_deliv.wire_call_id
                                        if inv_deliv is not None
                                        else ""
                                    ),
                                    command_id=(
                                        inv_deliv.bg_command_id
                                        if inv_deliv is not None
                                        else ""
                                    ),
                                    tool_name=deliv_name,
                                    source=deliv_source,
                                    wait_owner="DSH_TOOL_EXECUTION",
                                    outcome="delivered",
                                )

                def _handoff_ready(
                    _att: _RobinAttemptContext = attempt,
                ) -> bool:
                    pending = _att.decoder.pending_tool_calls
                    if not pending:
                        return False
                    return all(
                        str(call.get("id") or "") in _att.delivered_tool_ids
                        for call in pending
                    )

                def _store_attempt_provisional(
                    _att: _RobinAttemptContext = attempt,
                ) -> None:
                    _dec = _att.decoder
                    _run = _att.run
                    _act = _att.actor
                    if (
                        _att.is_auxiliary_req
                        or _run.mid_turn_compacted
                        or _att.flush_cached_actor_only
                        or not _dec.conversation_id
                        or not _dec.request_id
                    ):
                        return
                    if _att.provisional_stored and (
                        _att.provisional_resp_stored or not _dec.response_id
                    ):
                        return
                    _att.provisional_stored = True
                    _att.provisional_req_id = _dec.request_id
                    _att.provisional_conv_id = _dec.conversation_id
                    if _dec.response_id:
                        _att.provisional_resp_stored = True
                    prov_msgs = (
                        list(
                            _run.initial_messages
                            or _run.pending_chained_pre_user_messages
                        )
                        if (
                            _run.pending_chained_followup_texts
                            or _run.pending_chained_followup_attachments
                        )
                        and (
                            _run.initial_messages
                            or _run.pending_chained_pre_user_messages
                        )
                        else messages
                    )
                    prov_st = _robin_store_continuation(
                        _att.session_id,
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
                    _att.provisional_owner_epoch = int(
                        getattr(prov_st, "owner_epoch", 0) or 0
                    )
                    _run.provisional_owner_epoch = _att.provisional_owner_epoch

                def _attempt_has_remote_id(
                    _att: _RobinAttemptContext = attempt,
                ) -> bool:
                    cid = (
                        _att.decoder.conversation_id
                        or _att.run.conversation_id
                        or _att.actor.conversation_id
                    )
                    rid = (
                        _att.decoder.request_id
                        or _att.run.request_id
                        or _att.actor.request_id
                    )
                    return bool(cid and rid)

                def _pre_scan_pq_bytes(
                    raw_pq: bytes,
                    _att: _RobinAttemptContext = attempt,
                ) -> bool:
                    has_err = False
                    _dec = _att.decoder
                    _run = _att.run
                    _act = _att.actor
                    for scan_fr in _robin_unpack_grpc_frames(bytearray(raw_pq)):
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
                    if not has_err and _attempt_has_remote_id(_att):
                        if _run.identity_ready_event is not None:
                            _run.identity_ready_event.set()
                        _store_attempt_provisional(_att)
                    return has_err

                def _prepare_ert_chunk_list(
                    raw_ert_list: Sequence[Any],
                    _att: _RobinAttemptContext = attempt,
                ) -> list[dict[str, Any]]:
                    def _is_relay_tool_call(tc_id: str) -> bool:
                        if not tc_id:
                            return False
                        inv_lookup = _att.run.tool_ledger.by_public_id.get(tc_id)
                        if inv_lookup is not None:
                            return inv_lookup.source == "relay"
                        for p_tc in _att.decoder.pending_tool_calls:
                            if (
                                isinstance(p_tc, dict)
                                and str(p_tc.get("id") or "").strip() == tc_id
                            ):
                                return str(p_tc.get("_source") or "") == "relay"
                        return False

                    out_ert: list[dict[str, Any]] = []
                    filter_all_tools = bool(_att.flush_cached_actor_only)
                    filter_ert_only = not filter_all_tools and bool(
                        _att.decoder.ert_session_complete
                    )
                    for chunk_dict in raw_ert_list:
                        if not isinstance(chunk_dict, dict):
                            continue
                        if filter_all_tools or filter_ert_only:
                            c_list = chunk_dict.get("choices")
                            has_tool_calls = isinstance(c_list, list) and any(
                                isinstance(ch, dict)
                                and isinstance(
                                    (ch.get("delta") or {}).get("tool_calls"), list
                                )
                                and bool((ch.get("delta") or {}).get("tool_calls"))
                                for ch in c_list
                            )
                            if has_tool_calls and isinstance(c_list, list):
                                new_choices: list[dict[str, Any]] = []
                                for ch in c_list:
                                    if not isinstance(ch, dict):
                                        continue
                                    d0 = ch.get("delta")
                                    raw_tcs = (
                                        d0.get("tool_calls")
                                        if isinstance(d0, dict)
                                        else None
                                    )
                                    if not isinstance(raw_tcs, list) or not raw_tcs:
                                        new_choices.append(ch)
                                        continue
                                    kept_tcs: list[dict[str, Any]] = []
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
                                            and _is_relay_tool_call(tc_id)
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
                                        if d_tid not in _att.delivered_tool_ids:
                                            _att.actor._retire_pending_tool_call(
                                                d_tid,
                                                reason=retire_reason,
                                                terminal_status="ABORTED",
                                                settle_relay=True,
                                            )
                                    delta_copy = (
                                        dict(d0) if isinstance(d0, dict) else {}
                                    )
                                    if kept_tcs:
                                        pending_idx_by_id = {
                                            str(p_tc.get("id") or "").strip(): p_idx
                                            for p_idx, p_tc in enumerate(
                                                _att.decoder.pending_tool_calls
                                            )
                                            if isinstance(p_tc, dict)
                                            and str(p_tc.get("id") or "").strip()
                                        }
                                        reindexed_tcs: list[dict[str, Any]] = []
                                        for k_idx, k_tc in enumerate(kept_tcs):
                                            k_copy = dict(k_tc)
                                            k_id = str(k_copy.get("id") or "").strip()
                                            k_copy["index"] = pending_idx_by_id.get(
                                                k_id, k_idx
                                            )
                                            reindexed_tcs.append(k_copy)
                                        delta_copy["tool_calls"] = reindexed_tcs
                                        ch_copy = dict(ch)
                                        ch_copy["delta"] = delta_copy
                                        new_choices.append(ch_copy)
                                    else:
                                        delta_copy.pop("tool_calls", None)
                                        if any(
                                            v is not None
                                            and v != ""
                                            and v != []
                                            and v != {}
                                            for v in delta_copy.values()
                                        ):
                                            ch_copy = dict(ch)
                                            ch_copy["delta"] = delta_copy
                                            new_choices.append(ch_copy)
                                if not new_choices:
                                    continue
                                chunk_out = dict(chunk_dict)
                                chunk_out["choices"] = new_choices
                                chunk_out["id"] = completion_id
                                chunk_out["created"] = created_ts
                                out_ert.append(chunk_out)
                                continue
                        chunk_out = dict(chunk_dict)
                        chunk_out["id"] = completion_id
                        chunk_out["created"] = created_ts
                        out_ert.append(chunk_out)
                    return out_ert

                def _retire_undelivered_pending_on_completed_turn(
                    reason: str,
                    _att: _RobinAttemptContext = attempt,
                ) -> int:
                    if (
                        not _att.decoder.is_completed
                        or _att.run.cancellation_state != "NONE"
                        or _att.actor.unplanned_no_progress_failed
                        or _att.upstream_failed
                        or not _att.decoder.pending_tool_calls
                        or _handoff_ready(_att)
                    ):
                        return 0
                    # Never partially retire when any pending tool was already delivered
                    # to DSH, otherwise _handoff_ready() would flip to True on a finished turn.
                    if any(
                        str(tc.get("id") or "").strip() in _att.delivered_tool_ids
                        for tc in _att.decoder.pending_tool_calls
                        if isinstance(tc, dict)
                    ):
                        return 0
                    retired_count = 0
                    for tc in list(_att.decoder.pending_tool_calls):
                        if not isinstance(tc, dict):
                            continue
                        tid = str(tc.get("id") or "").strip()
                        if not tid or tid in _att.delivered_tool_ids:
                            continue
                        if _att.actor._retire_pending_tool_call(
                            tid,
                            reason=reason,
                            terminal_status="ABORTED",
                            settle_relay=True,
                        ):
                            retired_count += 1
                    return retired_count

                def _make_progress_reminder_chunk(
                    notice_info: dict[str, Any] | None = None,
                    *,
                    _att: _RobinAttemptContext = attempt,
                    _vis_ts: float = last_visible_progress_monotonic,
                ) -> dict[str, Any]:
                    del _att
                    return _robin_make_progress_reminder_chunk(
                        notice_info,
                        completion_id=completion_id,
                        created_ts=created_ts,
                        model=spec.public_id,
                        fallback_elapsed_s=time.monotonic() - _vis_ts,
                    )

                def _is_progress_reminder_chunk(
                    chunk_obj: dict[str, Any],
                ) -> bool:
                    return _robin_is_progress_reminder_chunk(chunk_obj)

                def _is_attribution_banner_chunk(
                    chunk_obj: dict[str, Any],
                ) -> bool:
                    choices = chunk_obj.get("choices") or []
                    if not choices or not isinstance(choices[0], dict):
                        return False
                    delta = choices[0].get("delta") or {}
                    r_txt = str(delta.get("reasoning_content") or "")
                    if not r_txt:
                        return False
                    r_check = r_txt.lstrip()
                    if r_check.startswith("---"):
                        r_check = r_check[3:].lstrip()
                    return bool(_GEMINI_ATTRIBUTION_BANNER_RE.match(r_check))

                def _order_attribution_before_reminders(
                    pre_chunks: list[dict[str, Any]],
                    cur_chunks: list[dict[str, Any]],
                    *,
                    ensure_for_reminder: bool = False,
                    _att: _RobinAttemptContext = attempt,
                ) -> list[dict[str, Any]]:
                    has_reminder = ensure_for_reminder or any(
                        _is_progress_reminder_chunk(c) for c in pre_chunks
                    )
                    combined = [*pre_chunks, *cur_chunks]
                    if (
                        has_reminder
                        and not is_auxiliary_req
                        and not _att.flush_cached_actor_only
                    ):
                        if (
                            not _att.decoder.model_attribution_emitted
                            and _att.decoder.run.attribution
                        ):
                            attr_chunks = (
                                _att.decoder._maybe_emit_model_attribution_chunk()
                            )
                            if attr_chunks:
                                return [*attr_chunks, *combined]
                        for idx_c, c_obj in enumerate(combined):
                            if _is_attribution_banner_chunk(c_obj):
                                if idx_c > 0:
                                    attr_moved = combined.pop(idx_c)
                                    first_choices = combined[0].get("choices") or []
                                    attr_choices = attr_moved.get("choices") or []
                                    if (
                                        first_choices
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
                    reminder_chunk: dict[str, Any],
                    _att: _RobinAttemptContext = attempt,
                ) -> None:
                    """Replace any existing buffered pre-identity reminder in-place so at most 1 reminder is queued."""
                    for idx_p, existing_c in enumerate(_att.pending_pre_id_chunks):
                        if _is_progress_reminder_chunk(existing_c):
                            _att.pending_pre_id_chunks[idx_p] = reminder_chunk
                            return
                    _att.pending_pre_id_chunks.append(reminder_chunk)

                def _fail_pre_identity_timeout(
                    now_ts: float,
                    _att: _RobinAttemptContext = attempt,
                    _run: _RobinRunState = run,
                    _start_mono: float = attempt_started_monotonic,
                ) -> None:
                    _att.pre_identity_timed_out = True
                    _att.upstream_failed = True
                    _att.upstream_error_msg = (
                        f"Timed out after {round(now_ts - _start_mono, 1)}s "
                        "waiting for upstream Robin request identity"
                    )
                    _att.pending_pre_id_chunks.clear()
                    _run.execution_state = "TERMINAL"
                    _run.outcome_state = "FAILED"
                    _run.attachment_state = "CLOSED"
                    _run.finalization_state = "CLOSED"
                    _m_ve_gemini_common_store.get_dsh_store().save_run(_run)

                async def _handle_pq_decode_error(
                    pq_exc: GeminiStreamError,
                    _actor: _RobinRunActor = actor,
                    _decoder: _RobinStreamDecoder = decoder,
                    _run: _RobinRunState = run,
                    _att: Any = attempt,
                ) -> tuple[str, list[dict[str, Any]]]:
                    fault_d = _robin_classify_pq_fault(pq_exc)
                    ctx_d = _actor._build_pq_run_context(
                        attempt=0, elapsed_recovery_s=0.0
                    )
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
                        # Driver already done: degrade in-place to bounded reconcile-then-fail.
                        t_r0 = time.monotonic()
                        rec_d: list[dict[str, Any]] = []
                        if _decoder.conversation_id and _decoder.request_id:
                            await _actor._ensure_fresh_access_token()
                            rec_d = await _robin_reconcile_via_list_turns(
                                _actor.http_session,
                                _actor.access_token,
                                _decoder.conversation_id,
                                _decoder.request_id,
                                _decoder,
                                device_id=_actor.device_id,
                                server_token=_actor.server_token,
                                timeout_s=plan_d.reconcile_timeout_s,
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
                        _att.upstream_failed = True
                        _att.upstream_error_msg = str(pq_exc) or "Gemini stream error"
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
                        rec_d = await _robin_reconcile_via_list_turns(
                            _actor.http_session,
                            _actor.access_token,
                            _decoder.conversation_id,
                            _decoder.request_id,
                            _decoder,
                            device_id=_actor.device_id,
                            server_token=_actor.server_token,
                            timeout_s=plan_d.reconcile_timeout_s,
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
                        _att.upstream_failed = True
                        _att.upstream_error_msg = str(pq_exc) or "Gemini stream error"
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
                    _att.upstream_failed = True
                    _att.upstream_error_msg = str(pq_exc) or "Gemini stream error"
                    _run.execution_state = "TERMINAL"
                    _run.outcome_state = "FAILED"
                    _run.attachment_state = "CLOSED"
                    _run.finalization_state = "CLOSED"
                    _m_ve_gemini_common_store.get_dsh_store().save_run(_run)
                    return "fail", []

                try:
                    if flush_cached_actor_only and (
                        actor.pq_pump_task is None or actor.pq_pump_task.done()
                    ):
                        mux_q.put_nowait(("pq_eof", None))
                    else:
                        actor.start_pq_driver()
                    if decoder.conversation_id and not flush_cached_actor_only:
                        await actor.ensure_ert_and_presence(decoder.conversation_id)
                    while True:
                        kind: str = ""
                        item: Any = None
                        while True:
                            if request is not None and hasattr(
                                request, "is_disconnected"
                            ):
                                try:
                                    if await request.is_disconnected():
                                        attempt.client_disconnected = True
                                        break
                                except Exception:
                                    pass
                            now_before_get = time.monotonic()
                            cur_get_timeout = poll_wait_timeout
                            if (
                                not is_auxiliary_req
                                and not flush_cached_actor_only
                                and not _attempt_has_remote_id()
                            ):
                                rem_pre_id = (
                                    attempt_started_monotonic + pre_identity_timeout
                                ) - now_before_get
                                if rem_pre_id <= 0:
                                    _fail_pre_identity_timeout(now_before_get)
                                    break
                                cur_get_timeout = min(cur_get_timeout, rem_pre_id)
                            try:
                                kind, item = await asyncio.wait_for(
                                    mux_q.get(), timeout=cur_get_timeout
                                )
                                break
                            except asyncio.TimeoutError:
                                now_mono = time.monotonic()
                                if (
                                    not is_auxiliary_req
                                    and not flush_cached_actor_only
                                    and not _attempt_has_remote_id()
                                    and (now_mono - attempt_started_monotonic)
                                    >= pre_identity_timeout
                                ):
                                    _fail_pre_identity_timeout(now_mono)
                                    break
                                if (
                                    is_auxiliary_req
                                    and not flush_cached_actor_only
                                    and not decoder.is_completed
                                    and (now_mono - last_sse_yield_monotonic)
                                    >= idle_reminder_interval
                                ):
                                    last_sse_yield_monotonic = now_mono
                                    yield b": keepalive\n\n"
                                    continue
                                if (
                                    not is_auxiliary_req
                                    and not flush_cached_actor_only
                                    and not decoder.is_completed
                                    and (now_mono - last_sse_yield_monotonic)
                                    >= idle_reminder_interval
                                ):
                                    reminder_chunk = _make_progress_reminder_chunk(
                                        {
                                            "reason": "sse_idle_keepalive",
                                            "idle_seconds": round(
                                                now_mono
                                                - last_visible_progress_monotonic,
                                                1,
                                            ),
                                        }
                                    )
                                    last_sse_yield_monotonic = now_mono
                                    if (
                                        attempt.leading_sep_chunk is not None
                                        and not _attempt_has_remote_id()
                                    ):
                                        _buffer_pre_id_reminder(reminder_chunk)
                                        continue
                                    if attempt.leading_sep_chunk is not None:
                                        sep_to_emit = attempt.leading_sep_chunk
                                        attempt.leading_sep_chunk = None
                                        yield f"data: {json.dumps(sep_to_emit, ensure_ascii=False)}\n\n".encode(
                                            "utf-8"
                                        )
                                    to_emit_rem = _order_attribution_before_reminders(
                                        attempt.pending_pre_id_chunks,
                                        [reminder_chunk],
                                        ensure_for_reminder=True,
                                    )
                                    attempt.pending_pre_id_chunks.clear()
                                    for rem_c in to_emit_rem:
                                        if not _is_progress_reminder_chunk(rem_c):
                                            _record_delivered(rem_c)
                                        yield f"data: {json.dumps(rem_c, ensure_ascii=False)}\n\n".encode(
                                            "utf-8"
                                        )
                                continue
                        if attempt.client_disconnected or attempt.upstream_failed:
                            break
                        if kind == "pq":
                            assert isinstance(item, bytes)
                            pre_scan_has_err = _pre_scan_pq_bytes(item)
                            if (
                                not pre_scan_has_err
                                and _attempt_has_remote_id()
                                and attempt.leading_sep_chunk is not None
                            ):
                                sep_to_emit = attempt.leading_sep_chunk
                                attempt.leading_sep_chunk = None
                                last_sse_yield_monotonic = time.monotonic()
                                last_visible_progress_monotonic = (
                                    last_sse_yield_monotonic
                                )
                                yield f"data: {json.dumps(sep_to_emit, ensure_ascii=False)}\n\n".encode(
                                    "utf-8"
                                )
                            try:
                                chunks = decoder.feed_bytes(item)
                            except GeminiStreamError as pq_decode_exc:
                                (
                                    dec_action,
                                    dec_rec_chunks,
                                ) = await _handle_pq_decode_error(pq_decode_exc)
                                for chunk_dict in dec_rec_chunks:
                                    _record_delivered(chunk_dict)
                                    last_sse_yield_monotonic = time.monotonic()
                                    last_visible_progress_monotonic = (
                                        last_sse_yield_monotonic
                                    )
                                    yield f"data: {json.dumps(chunk_dict, ensure_ascii=False)}\n\n".encode(
                                        "utf-8"
                                    )
                                if dec_action == "continue":
                                    continue
                                if dec_action == "completed":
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
                            _store_attempt_provisional()
                            if (
                                decoder.conversation_id
                                and not flush_cached_actor_only
                                and not actor._is_ert_closing()
                            ):
                                await actor.ensure_ert_and_presence(
                                    decoder.conversation_id
                                )
                            if (
                                decoder.pending_ert_outbound_frames
                                and not flush_cached_actor_only
                                and not actor._is_ert_closing()
                            ):
                                await actor.flush_pending_ert_outbound()
                            if attempt.leading_sep_chunk is not None:
                                if _attempt_has_remote_id():
                                    sep_to_emit = attempt.leading_sep_chunk
                                    attempt.leading_sep_chunk = None
                                    last_sse_yield_monotonic = time.monotonic()
                                    last_visible_progress_monotonic = (
                                        last_sse_yield_monotonic
                                    )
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
                                        not is_auxiliary_req
                                        and not flush_cached_actor_only
                                        and (now_after_pq - attempt_started_monotonic)
                                        >= pre_identity_timeout
                                    ):
                                        _fail_pre_identity_timeout(now_after_pq)
                                        break
                                    continue
                            if attempt.pending_pre_id_chunks:
                                chunks = _order_attribution_before_reminders(
                                    attempt.pending_pre_id_chunks,
                                    chunks,
                                )
                                attempt.pending_pre_id_chunks.clear()
                            for chunk_dict in chunks:
                                if not _is_progress_reminder_chunk(chunk_dict):
                                    _record_delivered(chunk_dict)
                                last_sse_yield_monotonic = time.monotonic()
                                last_visible_progress_monotonic = (
                                    last_sse_yield_monotonic
                                )
                                yield f"data: {json.dumps(chunk_dict, ensure_ascii=False)}\n\n".encode(
                                    "utf-8"
                                )
                            if _handoff_ready():
                                attempt.normal_completion_or_handoff = True
                                break
                            if (
                                not flush_cached_actor_only
                                and mux_q.empty()
                                and attempt.leading_sep_chunk is None
                                and decoder.is_completed
                                and decoder.eod
                                and decoder.pending_tool_calls
                                and not _handoff_ready()
                            ):
                                _retire_undelivered_pending_on_completed_turn(
                                    "turn_completed_stale_tool"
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
                                break
                        elif kind == "pq_rollover":
                            decoder.on_pq_stream_rollover()
                        elif kind == "pq_progress_notice":
                            if not is_auxiliary_req and not flush_cached_actor_only:
                                notice_dict = item if isinstance(item, dict) else {}
                                reminder_chunk = _make_progress_reminder_chunk(
                                    notice_dict
                                )
                                last_sse_yield_monotonic = time.monotonic()
                                if (
                                    attempt.leading_sep_chunk is not None
                                    and not _attempt_has_remote_id()
                                ):
                                    _buffer_pre_id_reminder(reminder_chunk)
                                else:
                                    if attempt.leading_sep_chunk is not None:
                                        sep_to_emit = attempt.leading_sep_chunk
                                        attempt.leading_sep_chunk = None
                                        yield f"data: {json.dumps(sep_to_emit, ensure_ascii=False)}\n\n".encode(
                                            "utf-8"
                                        )
                                    to_emit_notice = (
                                        _order_attribution_before_reminders(
                                            attempt.pending_pre_id_chunks,
                                            [reminder_chunk],
                                            ensure_for_reminder=True,
                                        )
                                    )
                                    attempt.pending_pre_id_chunks.clear()
                                    for rem_c in to_emit_notice:
                                        if not _is_progress_reminder_chunk(rem_c):
                                            _record_delivered(rem_c)
                                        yield f"data: {json.dumps(rem_c, ensure_ascii=False)}\n\n".encode(
                                            "utf-8"
                                        )
                        elif kind == "ert_chunks":
                            prepared_ert = _prepare_ert_chunk_list(item)
                            if attempt.leading_sep_chunk is not None:
                                if _attempt_has_remote_id():
                                    sep_to_emit = attempt.leading_sep_chunk
                                    attempt.leading_sep_chunk = None
                                    last_sse_yield_monotonic = time.monotonic()
                                    last_visible_progress_monotonic = (
                                        last_sse_yield_monotonic
                                    )
                                    yield f"data: {json.dumps(sep_to_emit, ensure_ascii=False)}\n\n".encode(
                                        "utf-8"
                                    )
                                elif prepared_ert:
                                    attempt.pending_pre_id_chunks.extend(prepared_ert)
                                    prepared_ert = []
                            if attempt.leading_sep_chunk is None:
                                if attempt.pending_pre_id_chunks:
                                    prepared_ert = _order_attribution_before_reminders(
                                        attempt.pending_pre_id_chunks,
                                        prepared_ert,
                                    )
                                    attempt.pending_pre_id_chunks.clear()
                                for chunk_dict in prepared_ert:
                                    if not _is_progress_reminder_chunk(chunk_dict):
                                        _record_delivered(chunk_dict)
                                    last_sse_yield_monotonic = time.monotonic()
                                    last_visible_progress_monotonic = (
                                        last_sse_yield_monotonic
                                    )
                                    yield f"data: {json.dumps(chunk_dict, ensure_ascii=False)}\n\n".encode(
                                        "utf-8"
                                    )
                            if isinstance(
                                actor.response, (_RobinHTTP2Response, _RobinMuxResponse)
                            ) and not (
                                flush_cached_actor_only
                                and (
                                    actor.pq_pump_task is None
                                    or actor.pq_pump_task.done()
                                )
                            ):
                                coalesce_ms = (
                                    max(GEMINI_WEB_ERT_COALESCE_WINDOW_MS, 200)
                                    if (
                                        run.relay_mode
                                        or bool(decoder._relay_pending_tool_calls())
                                    )
                                    else GEMINI_WEB_ERT_COALESCE_WINDOW_MS
                                )
                                coalesce_sec = max(0.0, float(coalesce_ms) / 1000.0)
                                coalesce_deadline = time.monotonic() + coalesce_sec
                                while True:
                                    now_coal = time.monotonic()
                                    rem_wait = coalesce_deadline - now_coal
                                    if (
                                        not is_auxiliary_req
                                        and not flush_cached_actor_only
                                        and not _attempt_has_remote_id()
                                    ):
                                        rem_pre_id_coal = (
                                            attempt_started_monotonic
                                            + pre_identity_timeout
                                        ) - now_coal
                                        if rem_pre_id_coal <= 0:
                                            _fail_pre_identity_timeout(now_coal)
                                            break
                                        rem_wait = min(rem_wait, rem_pre_id_coal)
                                    if rem_wait <= 0:
                                        break
                                    try:
                                        nxt_kind, nxt_item = await asyncio.wait_for(
                                            mux_q.get(), timeout=rem_wait
                                        )
                                    except asyncio.TimeoutError:
                                        now_coal_to = time.monotonic()
                                        if (
                                            not is_auxiliary_req
                                            and not flush_cached_actor_only
                                            and not _attempt_has_remote_id()
                                            and (
                                                now_coal_to - attempt_started_monotonic
                                            )
                                            >= pre_identity_timeout
                                        ):
                                            _fail_pre_identity_timeout(now_coal_to)
                                        break
                                    if nxt_kind == "ert_chunks":
                                        nxt_ert_list = _prepare_ert_chunk_list(nxt_item)
                                        if attempt.leading_sep_chunk is not None:
                                            if _attempt_has_remote_id():
                                                sep_to_emit = attempt.leading_sep_chunk
                                                attempt.leading_sep_chunk = None
                                                last_sse_yield_monotonic = (
                                                    time.monotonic()
                                                )
                                                last_visible_progress_monotonic = (
                                                    last_sse_yield_monotonic
                                                )
                                                yield f"data: {json.dumps(sep_to_emit, ensure_ascii=False)}\n\n".encode(
                                                    "utf-8"
                                                )
                                            elif nxt_ert_list:
                                                attempt.pending_pre_id_chunks.extend(
                                                    nxt_ert_list
                                                )
                                                nxt_ert_list = []
                                        if attempt.leading_sep_chunk is None:
                                            if attempt.pending_pre_id_chunks:
                                                nxt_ert_list = (
                                                    _order_attribution_before_reminders(
                                                        attempt.pending_pre_id_chunks,
                                                        nxt_ert_list,
                                                    )
                                                )
                                                attempt.pending_pre_id_chunks.clear()
                                            for chunk_dict in nxt_ert_list:
                                                if not _is_progress_reminder_chunk(
                                                    chunk_dict
                                                ):
                                                    _record_delivered(chunk_dict)
                                                last_sse_yield_monotonic = (
                                                    time.monotonic()
                                                )
                                                last_visible_progress_monotonic = (
                                                    last_sse_yield_monotonic
                                                )
                                                yield f"data: {json.dumps(chunk_dict, ensure_ascii=False)}\n\n".encode(
                                                    "utf-8"
                                                )
                                        coalesce_deadline = (
                                            time.monotonic() + coalesce_sec
                                        )
                                    elif nxt_kind == "pq":
                                        assert isinstance(nxt_item, bytes)
                                        nxt_pre_err = _pre_scan_pq_bytes(nxt_item)
                                        if (
                                            not nxt_pre_err
                                            and _attempt_has_remote_id()
                                            and attempt.leading_sep_chunk is not None
                                        ):
                                            sep_to_emit = attempt.leading_sep_chunk
                                            attempt.leading_sep_chunk = None
                                            last_sse_yield_monotonic = time.monotonic()
                                            last_visible_progress_monotonic = (
                                                last_sse_yield_monotonic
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
                                            ) = await _handle_pq_decode_error(
                                                pq_decode_exc2
                                            )
                                            for chunk_dict in dec_rec_chunks2:
                                                _record_delivered(chunk_dict)
                                                last_sse_yield_monotonic = (
                                                    time.monotonic()
                                                )
                                                last_visible_progress_monotonic = (
                                                    last_sse_yield_monotonic
                                                )
                                                yield f"data: {json.dumps(chunk_dict, ensure_ascii=False)}\n\n".encode(
                                                    "utf-8"
                                                )
                                            if dec_action2 == "continue":
                                                continue
                                            if dec_action2 == "completed":
                                                attempt.normal_completion_or_handoff = (
                                                    True
                                                )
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
                                        _store_attempt_provisional()
                                        if (
                                            decoder.conversation_id
                                            and not flush_cached_actor_only
                                            and not actor._is_ert_closing()
                                        ):
                                            await actor.ensure_ert_and_presence(
                                                decoder.conversation_id
                                            )
                                        if (
                                            decoder.pending_ert_outbound_frames
                                            and not flush_cached_actor_only
                                            and not actor._is_ert_closing()
                                        ):
                                            await actor.flush_pending_ert_outbound()
                                        if attempt.leading_sep_chunk is not None:
                                            if _attempt_has_remote_id():
                                                sep_to_emit = attempt.leading_sep_chunk
                                                attempt.leading_sep_chunk = None
                                                last_sse_yield_monotonic = (
                                                    time.monotonic()
                                                )
                                                last_visible_progress_monotonic = (
                                                    last_sse_yield_monotonic
                                                )
                                                yield f"data: {json.dumps(sep_to_emit, ensure_ascii=False)}\n\n".encode(
                                                    "utf-8"
                                                )
                                            elif nxt_chunks:
                                                attempt.pending_pre_id_chunks.extend(
                                                    nxt_chunks
                                                )
                                                nxt_chunks = []
                                        if attempt.leading_sep_chunk is None:
                                            if attempt.pending_pre_id_chunks:
                                                nxt_chunks = (
                                                    _order_attribution_before_reminders(
                                                        attempt.pending_pre_id_chunks,
                                                        nxt_chunks,
                                                    )
                                                )
                                                attempt.pending_pre_id_chunks.clear()
                                            for chunk_dict in nxt_chunks:
                                                if not _is_progress_reminder_chunk(
                                                    chunk_dict
                                                ):
                                                    _record_delivered(chunk_dict)
                                                last_sse_yield_monotonic = (
                                                    time.monotonic()
                                                )
                                                last_visible_progress_monotonic = (
                                                    last_sse_yield_monotonic
                                                )
                                                yield f"data: {json.dumps(chunk_dict, ensure_ascii=False)}\n\n".encode(
                                                    "utf-8"
                                                )
                                    elif nxt_kind == "pq_rollover":
                                        decoder.on_pq_stream_rollover()
                                    elif nxt_kind == "pq_progress_notice":
                                        if (
                                            not is_auxiliary_req
                                            and not flush_cached_actor_only
                                        ):
                                            notice_dict = (
                                                nxt_item
                                                if isinstance(nxt_item, dict)
                                                else {}
                                            )
                                            reminder_chunk = (
                                                _make_progress_reminder_chunk(
                                                    notice_dict
                                                )
                                            )
                                            last_sse_yield_monotonic = time.monotonic()
                                            if (
                                                attempt.leading_sep_chunk is not None
                                                and not _attempt_has_remote_id()
                                            ):
                                                _buffer_pre_id_reminder(reminder_chunk)
                                            else:
                                                if (
                                                    attempt.leading_sep_chunk
                                                    is not None
                                                ):
                                                    sep_to_emit = (
                                                        attempt.leading_sep_chunk
                                                    )
                                                    attempt.leading_sep_chunk = None
                                                    yield f"data: {json.dumps(sep_to_emit, ensure_ascii=False)}\n\n".encode(
                                                        "utf-8"
                                                    )
                                                to_emit_coal_notice = (
                                                    _order_attribution_before_reminders(
                                                        attempt.pending_pre_id_chunks,
                                                        [reminder_chunk],
                                                        ensure_for_reminder=True,
                                                    )
                                                )
                                                attempt.pending_pre_id_chunks.clear()
                                                for rem_c in to_emit_coal_notice:
                                                    if not _is_progress_reminder_chunk(
                                                        rem_c
                                                    ):
                                                        _record_delivered(rem_c)
                                                    yield f"data: {json.dumps(rem_c, ensure_ascii=False)}\n\n".encode(
                                                        "utf-8"
                                                    )
                                    else:
                                        mux_q.put_nowait((nxt_kind, nxt_item))
                                        break
                                if (
                                    attempt.upstream_failed
                                    or attempt.normal_completion_or_handoff
                                ):
                                    break
                            if _handoff_ready():
                                attempt.normal_completion_or_handoff = True
                                break
                            if (
                                not flush_cached_actor_only
                                and mux_q.empty()
                                and attempt.leading_sep_chunk is None
                                and decoder.is_completed
                                and decoder.eod
                                and decoder.pending_tool_calls
                                and not _handoff_ready()
                            ):
                                _retire_undelivered_pending_on_completed_turn(
                                    "turn_completed_stale_tool"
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
                                break
                        elif kind == "pq_err":
                            fault_err = (
                                item.fault
                                if isinstance(item, _RobinPqFaultError)
                                else _robin_classify_pq_fault(item)
                            )
                            ctx_err = actor._build_pq_run_context(
                                attempt=0, elapsed_recovery_s=0.0
                            )
                            plan_err = _robin_plan_pq_recovery(fault_err, ctx_err)
                            is_resume_finished_err = (
                                fault_err.kind == "TURN_ALREADY_FINISHED"
                                or getattr(actor, "resume_turn_already_finished", False)
                            )
                            is_terminal_no_reconcile = plan_err.action == "FAIL"
                            rec_err_timeout = (
                                plan_err.reconcile_timeout_s
                                if plan_err.reconcile_timeout_s > 0.0
                                else actor._effective_reconcile_timeout(
                                    pre_rollover=False
                                )
                            )
                            t_rec_err = time.monotonic()
                            if (
                                not is_terminal_no_reconcile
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
                                    _record_delivered(chunk_dict)
                                    last_sse_yield_monotonic = time.monotonic()
                                    last_visible_progress_monotonic = (
                                        last_sse_yield_monotonic
                                    )
                                    yield f"data: {json.dumps(chunk_dict, ensure_ascii=False)}\n\n".encode(
                                        "utf-8"
                                    )
                                if not decoder.is_completed and is_resume_finished_err:
                                    await asyncio.sleep(0.3)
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
                                        _record_delivered(chunk_dict)
                                        last_sse_yield_monotonic = time.monotonic()
                                        last_visible_progress_monotonic = (
                                            last_sse_yield_monotonic
                                        )
                                        yield f"data: {json.dumps(chunk_dict, ensure_ascii=False)}\n\n".encode(
                                            "utf-8"
                                        )
                                    if (
                                        not decoder.is_completed
                                        and not decoder.pending_tool_calls
                                        and bool(
                                            (
                                                run.answer_projector.committed_text
                                                or ""
                                            ).strip()
                                        )
                                    ):
                                        decoder.is_completed = True
                                        decoder.eod = True
                                        run.execution_state = "TERMINAL"
                                        run.outcome_state = "SUCCEEDED"
                                        run.finalization_state = "CLOSED"
                                if decoder.is_completed:
                                    _retire_undelivered_pending_on_completed_turn(
                                        "pq_err_reconciled_completed_stale_tool"
                                    )
                                    actor._log_pq_recovery_decision(
                                        fault_err,
                                        ctx_err,
                                        plan_err,
                                        outcome="finish_from_remote",
                                        reconcile_ms=(time.monotonic() - t_rec_err)
                                        * 1000.0,
                                    )
                                    attempt.normal_completion_or_handoff = True
                                    break
                            if (
                                not is_terminal_no_reconcile
                                and not attempt.upstream_failed
                                and run.cancellation_state == "NONE"
                                and not actor.unplanned_no_progress_failed
                                and decoder.is_completed
                            ):
                                _retire_undelivered_pending_on_completed_turn(
                                    "pq_err_completed_stale_tool"
                                )
                                if not decoder.pending_tool_calls:
                                    actor._log_pq_recovery_decision(
                                        fault_err,
                                        ctx_err,
                                        plan_err,
                                        outcome="already_completed_recovered",
                                        reconcile_ms=(time.monotonic() - t_rec_err)
                                        * 1000.0,
                                    )
                                    attempt.normal_completion_or_handoff = True
                                    break
                            actor._log_pq_recovery_decision(
                                fault_err,
                                ctx_err,
                                plan_err,
                                outcome="terminal_fail",
                                reconcile_ms=(time.monotonic() - t_rec_err) * 1000.0,
                            )
                            if (
                                not is_terminal_no_reconcile
                                and decoder.pending_tool_calls
                                and not _handoff_ready()
                            ):
                                attempt.incomplete_remote_turn = True
                                break
                            attempt.upstream_failed = True
                            attempt.upstream_error_msg = (
                                str(item) or "Gemini stream error"
                            )
                            run.execution_state = "TERMINAL"
                            run.outcome_state = "FAILED"
                            run.attachment_state = "CLOSED"
                            run.finalization_state = "CLOSED"
                            _m_ve_gemini_common_store.get_dsh_store().save_run(run)
                            break
                        elif kind == "pq_eof":
                            pending_eof_fault = actor.pending_recovery_fault
                            actor.pending_recovery_fault = None
                            rec_eof_timeout = actor._effective_reconcile_timeout(
                                pre_rollover=False
                            )
                            if (
                                not actor.unplanned_no_progress_failed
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
                                    _record_delivered(chunk_dict)
                                    last_sse_yield_monotonic = time.monotonic()
                                    last_visible_progress_monotonic = (
                                        last_sse_yield_monotonic
                                    )
                                    yield f"data: {json.dumps(chunk_dict, ensure_ascii=False)}\n\n".encode(
                                        "utf-8"
                                    )
                                if not decoder.is_completed and (
                                    getattr(
                                        actor, "resume_turn_already_finished", False
                                    )
                                    or flush_cached_actor_only
                                ):
                                    await asyncio.sleep(0.3)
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
                                        _record_delivered(chunk_dict)
                                        last_sse_yield_monotonic = time.monotonic()
                                        last_visible_progress_monotonic = (
                                            last_sse_yield_monotonic
                                        )
                                        yield f"data: {json.dumps(chunk_dict, ensure_ascii=False)}\n\n".encode(
                                            "utf-8"
                                        )
                                    if (
                                        not decoder.is_completed
                                        and not decoder.pending_tool_calls
                                        and (
                                            flush_cached_actor_only
                                            or bool(
                                                (
                                                    run.answer_projector.committed_text
                                                    or ""
                                                ).strip()
                                            )
                                        )
                                    ):
                                        decoder.is_completed = True
                                        decoder.eod = True
                                        run.execution_state = "TERMINAL"
                                        run.outcome_state = "SUCCEEDED"
                                        run.finalization_state = "CLOSED"
                            if (
                                pending_eof_fault is not None
                                and not decoder.is_completed
                            ):
                                eof_ctx = actor._build_pq_run_context(
                                    attempt=0, elapsed_recovery_s=0.0
                                )
                                eof_plan = _robin_plan_pq_recovery(
                                    pending_eof_fault, eof_ctx
                                )
                                actor._log_pq_recovery_decision(
                                    pending_eof_fault,
                                    eof_ctx,
                                    eof_plan,
                                    outcome="pq_eof_pending_fault_failed",
                                )
                                attempt.upstream_failed = True
                                attempt.upstream_error_msg = (
                                    pending_eof_fault.raw_message
                                    or "Gemini stream error"
                                )
                                run.execution_state = "TERMINAL"
                                run.outcome_state = "FAILED"
                                run.attachment_state = "CLOSED"
                                run.finalization_state = "CLOSED"
                                _m_ve_gemini_common_store.get_dsh_store().save_run(run)
                                break
                            if actor.unplanned_no_progress_failed:
                                attempt.incomplete_remote_turn = True
                                break
                            if (
                                decoder.is_completed
                                and decoder.pending_tool_calls
                                and not _handoff_ready()
                            ):
                                _retire_undelivered_pending_on_completed_turn(
                                    "pq_eof_completed_stale_tool"
                                )
                            if decoder.pending_tool_calls and not _handoff_ready():
                                attempt.incomplete_remote_turn = True
                                break
                            if (
                                not decoder.is_completed
                                and not decoder.pending_tool_calls
                            ):
                                attempt.incomplete_remote_turn = True
                                break
                            if (
                                flush_cached_actor_only
                                and decoder.is_completed
                                and run.cancellation_state == "NONE"
                                and not attempt.client_disconnected
                                and not is_auxiliary_req
                                and not decoder.pending_tool_calls
                                and not decoder.pure_action_card_only
                                and attempt_yielded_answer_chars == 0
                                and attempt_yielded_tool_calls == 0
                            ):
                                full_committed = (
                                    decoder.emitted_answer_text
                                    or _robin_strip_action_card_markers(
                                        run.answer_projector.committed_text
                                    )[0]
                                    or ""
                                )
                                delivered_off = max(
                                    0, int(run.last_sse_delivered_answer_len or 0)
                                )
                                undelivered_suffix = full_committed[delivered_off:]
                                has_chained_followup = bool(
                                    run.pending_chained_followup_texts
                                    or run.pending_chained_followup_attachments
                                    or tail_human_user_texts
                                    or tail_human_attachments
                                )
                                if undelivered_suffix.strip():
                                    if attempt.leading_sep_chunk is not None:
                                        sep_to_emit = attempt.leading_sep_chunk
                                        attempt.leading_sep_chunk = None
                                        yield f"data: {json.dumps(sep_to_emit, ensure_ascii=False)}\n\n".encode(
                                            "utf-8"
                                        )
                                    for (
                                        attr_chunk
                                    ) in decoder._maybe_emit_model_attribution_chunk():
                                        _record_delivered(attr_chunk)
                                        yield f"data: {json.dumps(attr_chunk, ensure_ascii=False)}\n\n".encode(
                                            "utf-8"
                                        )
                                    suffix_chunk = decoder._make_chunk(
                                        {"content": undelivered_suffix}
                                    )
                                    _record_delivered(suffix_chunk)
                                    last_sse_yield_monotonic = time.monotonic()
                                    last_visible_progress_monotonic = (
                                        last_sse_yield_monotonic
                                    )
                                    yield f"data: {json.dumps(suffix_chunk, ensure_ascii=False)}\n\n".encode(
                                        "utf-8"
                                    )
                                elif not has_chained_followup:
                                    fallback_txt = "远端模型在等待工具结果期间已结束本轮响应，未返回额外正文。"
                                    if attempt.leading_sep_chunk is not None:
                                        sep_to_emit = attempt.leading_sep_chunk
                                        attempt.leading_sep_chunk = None
                                        yield f"data: {json.dumps(sep_to_emit, ensure_ascii=False)}\n\n".encode(
                                            "utf-8"
                                        )
                                    for (
                                        attr_chunk
                                    ) in decoder._maybe_emit_model_attribution_chunk():
                                        _record_delivered(attr_chunk)
                                        yield f"data: {json.dumps(attr_chunk, ensure_ascii=False)}\n\n".encode(
                                            "utf-8"
                                        )
                                    decoder.emitted_answer_chars += len(fallback_txt)
                                    decoder.emitted_answer_text += fallback_txt
                                    fallback_chunk = decoder._make_chunk(
                                        {"content": fallback_txt}
                                    )
                                    _record_delivered(fallback_chunk)
                                    last_sse_yield_monotonic = time.monotonic()
                                    last_visible_progress_monotonic = (
                                        last_sse_yield_monotonic
                                    )
                                    yield f"data: {json.dumps(fallback_chunk, ensure_ascii=False)}\n\n".encode(
                                        "utf-8"
                                    )
                            attempt.normal_completion_or_handoff = True
                            break

                    if (
                        attempt.normal_completion_or_handoff
                        and not decoder.pending_tool_calls
                    ):
                        if run.cancellation_state != "NONE" or (
                            not flush_cached_actor_only
                            and not decoder.pure_action_card_only
                            and not (run.answer_projector.committed_text or "").strip()
                        ):
                            attempt.incomplete_remote_turn = True
                            attempt.normal_completion_or_handoff = False

                    if attempt.normal_completion_or_handoff:
                        if decoder.pending_tool_calls and not is_auxiliary_req:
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
                            _robin_park_stream(
                                session_id, actor, is_auxiliary=is_auxiliary_req
                            )
                        elif (
                            decoder.pure_action_card_only
                            and not decoder.pending_tool_calls
                        ):
                            if is_auxiliary_req:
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
                                    decoder.request_id
                                    or actor.request_id
                                    or run.request_id
                                    or ""
                                ).strip()
                                card_resp_id = str(
                                    decoder.response_id
                                    or actor.response_id
                                    or run.response_id
                                    or ""
                                ).strip()
                                can_retry_card = (
                                    not attempt.client_disconnected
                                    and bool(
                                        card_conv_id and card_req_id and card_resp_id
                                    )
                                    and attempt.action_card_retry_count
                                    < GEMINI_ROBIN_ACTION_CARD_MAX_RETRIES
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
                                            "max_retries": GEMINI_ROBIN_ACTION_CARD_MAX_RETRIES,
                                            "card_text": decoder.action_card_clean_text[
                                                :200
                                            ],
                                        },
                                    )
                                    orig_query_text = run.query_text
                                    saved_chained_texts = list(
                                        run.pending_chained_followup_texts
                                    )
                                    saved_chained_attachments = list(
                                        run.pending_chained_followup_attachments
                                    )
                                    saved_chained_pre_msgs = list(
                                        run.pending_chained_pre_user_messages
                                    )
                                    saved_chained_prompt_ctx = (
                                        run.pending_chained_prompt_context
                                    )
                                    retry_tool_names: set[str] = set()
                                    run_ledger = getattr(run, "tool_ledger", None)
                                    if run_ledger is not None and getattr(
                                        run_ledger, "local_tool_names", None
                                    ):
                                        retry_tool_names = set(
                                            run_ledger.local_tool_names
                                        )
                                    elif isinstance(robin_tools, list) and robin_tools:
                                        retry_tool_names = {
                                            str(item["name"])
                                            for item in _robin_normalize_dsh_tools(
                                                robin_tools
                                            )
                                            if item.get("name")
                                        }
                                    retry_prompt = (
                                        _robin_build_action_card_retry_prompt(
                                            decoder.action_card_clean_text,
                                            has_tools=bool(has_robin_tools),
                                            retry_index=next_retry_num,
                                            local_tool_names=retry_tool_names or None,
                                        )
                                    )
                                    next_payload = dict(base_payload)
                                    next_payload["_ve_robin_conv_id"] = card_conv_id
                                    next_payload["_ve_robin_parent_req_id"] = (
                                        card_req_id
                                    )
                                    next_payload["_ve_robin_parent_resp_id"] = (
                                        card_resp_id
                                    )
                                    next_payload["_ve_query_text"] = retry_prompt
                                    next_payload.pop("_ve_robin_attachments", None)
                                    next_payload.pop(
                                        "_ve_robin_uploaded_attachments", None
                                    )
                                    next_payload.pop(
                                        "_ve_relay_inject_veh_mention", None
                                    )
                                    next_payload.pop("_ve_relay_veh_tools_hash", None)

                                    next_pre_run_card: _RobinRunState | None = None
                                    if has_robin_tools:
                                        next_pre_run_card = _RobinRunState(
                                            run_id=f"run_{uuid.uuid4().hex[:12]}",
                                            session_key=session_key,
                                            client_session_id=session_id,
                                            principal_id=active_principal,
                                            boot_key=boot_key,
                                            full_key=full_key,
                                            parent_conv_id=card_conv_id,
                                            parent_req_id=card_req_id,
                                            parent_resp_id=card_resp_id,
                                            connected_folders=list(
                                                next_payload.get(
                                                    "_ve_robin_connected_folders"
                                                )
                                                or [os.getcwd()]
                                            ),
                                            dsh_sandbox_mode=dsh_sandbox_mode,
                                            dsh_approval_policy=dsh_approval_policy,
                                            dsh_tools=(
                                                list(robin_tools)
                                                if isinstance(robin_tools, list)
                                                else []
                                            ),
                                            prompt_context=attempt.prompt_context,
                                            query_text=orig_query_text,
                                            conv_base_msg_idx=run.conv_base_msg_idx,
                                            synced_turn_count=run.synced_turn_count,
                                            base_context_tokens=run.base_context_tokens,
                                            initial_messages=list(run.initial_messages),
                                            submission_state="PREPARED",
                                            execution_state="SUBMITTING",
                                            attachment_state="STREAMING",
                                            identity_ready_event=asyncio.Event(),
                                        )
                                        attempt.pending_next_pre_run = next_pre_run_card
                                        _ROBIN_ACTIVE_RUNS[next_pre_run_card.run_id] = (
                                            next_pre_run_card
                                        )
                                        if next_pre_run_card.dsh_tools:
                                            _relay_bind_active_run(
                                                next_pre_run_card, None
                                            )

                                    (
                                        next_opened_card,
                                        next_err_card,
                                    ) = await self._open_stream(spec, next_payload)
                                    if (
                                        next_err_card is None
                                        and next_opened_card is not None
                                    ):
                                        attempt.pending_next_pre_run = None
                                        _robin_evict_specific_parked_actor(
                                            actor,
                                            session_id,
                                            session_key,
                                            boot_key,
                                            full_key,
                                        )
                                        _ROBIN_ACTIVE_RUNS.pop(run.run_id, None)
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
                                        await _close_aiohttp_session_shielded(
                                            actor.http_session
                                        )
                                        attempt.actor_closed = True

                                        if next_pre_run_card is not None:
                                            next_run_card = next_pre_run_card
                                            next_run_card.principal_id = (
                                                next_opened_card.credential_id
                                                or active_principal
                                            )
                                            next_run_card.submission_state = "SENT"
                                            next_run_card.execution_state = "RUNNING"
                                        else:
                                            next_run_card = _RobinRunState(
                                                run_id=f"run_{uuid.uuid4().hex[:12]}",
                                                session_key=session_key,
                                                client_session_id=session_id,
                                                principal_id=next_opened_card.credential_id
                                                or active_principal,
                                                boot_key=boot_key,
                                                full_key=full_key,
                                                parent_conv_id=card_conv_id,
                                                parent_req_id=card_req_id,
                                                parent_resp_id=card_resp_id,
                                                connected_folders=list(
                                                    next_payload.get(
                                                        "_ve_robin_connected_folders"
                                                    )
                                                    or [os.getcwd()]
                                                ),
                                                dsh_sandbox_mode=dsh_sandbox_mode,
                                                dsh_approval_policy=dsh_approval_policy,
                                                dsh_tools=(
                                                    list(robin_tools)
                                                    if isinstance(robin_tools, list)
                                                    else []
                                                ),
                                                prompt_context=attempt.prompt_context,
                                                query_text=orig_query_text,
                                                conv_base_msg_idx=run.conv_base_msg_idx,
                                                synced_turn_count=run.synced_turn_count,
                                                base_context_tokens=run.base_context_tokens,
                                                initial_messages=list(
                                                    run.initial_messages
                                                ),
                                                submission_state="SENT",
                                                execution_state="RUNNING",
                                                attachment_state="STREAMING",
                                                identity_ready_event=asyncio.Event(),
                                            )
                                        next_run_card.pending_chained_followup_texts = (
                                            saved_chained_texts
                                        )
                                        next_run_card.pending_chained_followup_attachments = saved_chained_attachments
                                        next_run_card.pending_chained_pre_user_messages = saved_chained_pre_msgs
                                        next_run_card.pending_chained_prompt_context = (
                                            saved_chained_prompt_ctx
                                        )
                                        _ROBIN_ACTIVE_RUNS[next_run_card.run_id] = (
                                            next_run_card
                                        )
                                        _m_ve_gemini_common_store.get_dsh_store().save_run(
                                            next_run_card
                                        )
                                        next_decoder_card = _RobinStreamDecoder(
                                            completion_id,
                                            created_ts,
                                            spec.public_id,
                                            run=next_run_card,
                                            dsh_tools=next_run_card.dsh_tools,
                                            prompt_tokens=decoder.prompt_tokens,
                                            cached_tokens=decoder.cached_tokens,
                                            report_usage=not is_compaction_req,
                                            prior_stream_reasoning=stream_emitted_reasoning,
                                        )
                                        next_actor_card = _RobinRunActor(
                                            session_id=session_id,
                                            session_key=session_key,
                                            boot_key=boot_key,
                                            full_key=full_key,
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
                                            has_robin_tools=has_robin_tools,
                                            credential=(
                                                self.credentials[0]
                                                if self.credentials
                                                else None
                                            ),
                                            token_refresher=self.ensure_access_token,
                                        )
                                        if has_robin_tools and next_run_card.dsh_tools:
                                            _relay_bind_active_run(
                                                next_run_card, next_actor_card
                                            )
                                        transferred_snapshot = (
                                            attempt.prior_committed_snapshot
                                        )
                                        transferred_snap_req_id = (
                                            attempt.snapshot_req_id
                                        )
                                        transferred_snap_epoch = (
                                            attempt.snapshot_owner_epoch
                                        )
                                        attempt.needs_snapshot_restore = False
                                        cur_attempt = _RobinAttemptContext(
                                            attempt_index=attempt.attempt_index + 1,
                                            actor=next_actor_card,
                                            decoder=next_decoder_card,
                                            run=next_run_card,
                                            session_id=session_id,
                                            session_key=session_key,
                                            boot_key=boot_key,
                                            full_key=full_key,
                                            messages=list(messages),
                                            prompt_context=attempt.prompt_context,
                                            is_auxiliary_req=is_auxiliary_req,
                                            is_compaction_req=is_compaction_req,
                                            flush_cached_actor_only=False,
                                            leading_sep_chunk=attempt.leading_sep_chunk,
                                            prior_flushed_answer=attempt.prior_flushed_answer,
                                            prior_committed_snapshot=transferred_snapshot,
                                            snapshot_req_id=transferred_snap_req_id,
                                            snapshot_owner_epoch=transferred_snap_epoch,
                                            needs_snapshot_restore=bool(
                                                transferred_snapshot is not None
                                            ),
                                            action_card_retry_count=next_retry_num,
                                        )
                                        retried_ok = True
                                    else:
                                        attempt.pending_next_pre_run = None
                                        if next_pre_run_card is not None:
                                            _ROBIN_ACTIVE_RUNS.pop(
                                                next_pre_run_card.run_id, None
                                            )
                                            _relay_clear_active_run(next_pre_run_card)
                                if retried_ok:
                                    continue
                                _gemini_debug_log_event(
                                    session_id,
                                    "robin_action_card_retry_exhausted",
                                    {
                                        "run_id": run.run_id,
                                        "conversation_id": card_conv_id,
                                        "request_id": card_req_id,
                                        "response_id": card_resp_id,
                                        "retries": attempt.action_card_retry_count,
                                        "max_retries": GEMINI_ROBIN_ACTION_CARD_MAX_RETRIES,
                                        "card_text": decoder.action_card_clean_text[
                                            :200
                                        ],
                                    },
                                )
                                attempt.normal_completion_or_handoff = False
                                _robin_rollback_attempt_continuation(
                                    attempt,
                                    session_id=session_id,
                                    session_key=session_key,
                                    boot_key=boot_key,
                                    full_key=full_key,
                                    credential_id=actor.credential_id,
                                    messages=messages,
                                    mid_turn_compacted=mid_turn_compacted,
                                )
                                run.attachment_state = "CLOSED"
                                run.execution_state = "TERMINAL"
                                run.outcome_state = "SUCCEEDED"
                                run.finalization_state = "CLOSED"
                                exhausted_txt = _robin_format_action_card_exhausted_text(
                                    decoder.action_card_clean_text,
                                    retries=attempt.action_card_retry_count,
                                    max_retries=GEMINI_ROBIN_ACTION_CARD_MAX_RETRIES,
                                )
                                if attempt.leading_sep_chunk is not None:
                                    sep_to_emit = attempt.leading_sep_chunk
                                    attempt.leading_sep_chunk = None
                                    yield f"data: {json.dumps(sep_to_emit, ensure_ascii=False)}\n\n".encode(
                                        "utf-8"
                                    )
                                for (
                                    attr_chunk
                                ) in decoder._maybe_emit_model_attribution_chunk():
                                    _record_delivered(attr_chunk)
                                    yield f"data: {json.dumps(attr_chunk, ensure_ascii=False)}\n\n".encode(
                                        "utf-8"
                                    )
                                decoder.emitted_answer_chars += len(exhausted_txt)
                                decoder.emitted_answer_text += exhausted_txt
                                exhausted_chunk = decoder._make_chunk(
                                    {"content": exhausted_txt}
                                )
                                _record_delivered(exhausted_chunk)
                                yield f"data: {json.dumps(exhausted_chunk, ensure_ascii=False)}\n\n".encode(
                                    "utf-8"
                                )
                                for final_chunk in decoder.finalize():
                                    yield f"data: {json.dumps(final_chunk, ensure_ascii=False)}\n\n".encode(
                                        "utf-8"
                                    )
                                yield b"data: [DONE]\n\n"
                                break
                        else:
                            run.attachment_state = "CLOSED"
                            run.execution_state = "TERMINAL"
                            run.outcome_state = "SUCCEEDED"
                            run.finalization_state = "CLOSED"
                            committed_ctx_tokens = 1
                            if (
                                not is_auxiliary_req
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
                                    if (
                                        attempt.prior_flushed_answer
                                        and not flush_cached_actor_only
                                    )
                                    else delivered_final_answer
                                )
                                first_a_override = ""
                                if not _dsh_has_prior_turn(messages):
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
                                run_sys_and_tools_tok = run_pctx_tok + run_tools_tok
                                committed_ctx_tokens = max(
                                    1,
                                    max(
                                        0, decoder.prompt_tokens - run_sys_and_tools_tok
                                    )
                                    + decoder.estimated_completion_tokens(),
                                )
                                if (
                                    not attempt.client_disconnected
                                    and request is not None
                                    and hasattr(request, "is_disconnected")
                                ):
                                    try:
                                        if await request.is_disconnected():
                                            attempt.client_disconnected = True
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
                                    or (
                                        tail_human_user_texts
                                        if flush_cached_actor_only
                                        else []
                                    )
                                )
                                eff_followup_attachments = list(
                                    run.pending_chained_followup_attachments
                                    or (
                                        tail_human_attachments
                                        if flush_cached_actor_only
                                        else []
                                    )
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
                                    and (
                                        run.initial_messages
                                        or run.pending_chained_pre_user_messages
                                    )
                                )
                                commit_msgs = (
                                    list(
                                        run.initial_messages
                                        or run.pending_chained_pre_user_messages
                                    )
                                    if use_initial_msgs
                                    else list(messages)
                                )
                                commit_sk = (
                                    (run.session_key or session_id)
                                    if use_initial_msgs
                                    else session_id
                                )
                                commit_ans = (
                                    delivered_final_answer
                                    if (
                                        flush_cached_actor_only
                                        or has_pending_chained_followup
                                    )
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
                                commit_ans_for_store = (
                                    "" if has_pending_chained_followup else commit_ans
                                )
                                commit_first_a_for_store = (
                                    ""
                                    if has_pending_chained_followup
                                    else commit_first_a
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
                                    context_tokens=committed_ctx_tokens,
                                    veh_mcp_tools_hash=run.veh_mcp_tools_hash,
                                )
                                if (
                                    flush_cached_actor_only
                                    or has_pending_chained_followup
                                ):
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
                                        "connected_folders": list(
                                            run.tool_ledger.connected_folders
                                        ),
                                        "title": commit_title,
                                        "first_assistant_override": commit_first_a,
                                        "binding_state": "committed",
                                        "parent_conv_id": run.parent_conv_id,
                                        "committed_answer": commit_ans,
                                        "conv_base_msg_idx": run.conv_base_msg_idx,
                                        "context_tokens": committed_ctx_tokens,
                                    }
                                    attempt.needs_snapshot_restore = bool(
                                        has_pending_chained_followup
                                    )
                                else:
                                    attempt.needs_snapshot_restore = False
                        _m_ve_gemini_common_store.get_dsh_store().save_run(run)
                        chain_followup_texts = list(
                            run.pending_chained_followup_texts
                            or (
                                tail_human_user_texts if flush_cached_actor_only else []
                            )
                        )
                        chain_followup_attachments = list(
                            run.pending_chained_followup_attachments
                            or (
                                tail_human_attachments
                                if flush_cached_actor_only
                                else []
                            )
                        )
                        chained_prompt_ctx = (
                            run.pending_chained_prompt_context or prompt_context
                        )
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
                                stripped_followup_q = (
                                    _robin_strip_resolvable_dsh_file_handles(
                                        raw_followup_q
                                    ).strip()
                                )
                                followup_query = (
                                    stripped_followup_q
                                    or chain_followup_attachments[0].file_name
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
                                flushed_sess_key = (
                                    run.session_key or full_key or boot_key
                                )
                                flushed_client_sid = run.client_session_id or session_id
                                flushed_ctx_tokens = committed_ctx_tokens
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
                                    and has_robin_tools
                                    and not is_auxiliary_req
                                ):
                                    ready_chained = await asyncio.to_thread(
                                        _relay_wait_ready,
                                        VE_RELAY_READY_TIMEOUT_SECONDS,
                                    )
                                    if not ready_chained:
                                        _llm_log.warning(
                                            "VEH relay is not ready; refusing to start chained ProcessQuery (session=%s)",
                                            session_id,
                                        )
                                        _robin_rollback_attempt_continuation(
                                            attempt,
                                            session_id=session_id,
                                            session_key=session_key,
                                            boot_key=boot_key,
                                            full_key=full_key,
                                            credential_id=actor.credential_id,
                                            messages=messages,
                                            mid_turn_compacted=mid_turn_compacted,
                                        )
                                        if flushed_ans_str:
                                            warn_relay_chunk = {
                                                "id": completion_id,
                                                "object": "chat.completion.chunk",
                                                "created": created_ts,
                                                "model": spec.public_id,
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
                                        break
                                followup_q_tok = _robin_estimate_tokens(followup_query)
                                followup_prompt_tokens = (
                                    flushed_ctx_tokens
                                    + followup_q_tok
                                    + run_sys_and_tools_tok
                                )
                                _robin_evict_specific_parked_actor(
                                    actor,
                                    session_id,
                                    session_key,
                                    boot_key,
                                    full_key,
                                )
                                _ROBIN_ACTIVE_RUNS.pop(run.run_id, None)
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
                                await _close_aiohttp_session_shielded(
                                    actor.http_session
                                )
                                attempt.actor_closed = True

                                next_payload = dict(base_payload)
                                next_payload["_ve_robin_conv_id"] = flushed_conv_id
                                next_payload["_ve_robin_parent_req_id"] = flushed_req_id
                                next_payload["_ve_robin_parent_resp_id"] = (
                                    flushed_resp_id
                                )
                                next_payload["_ve_query_text"] = followup_query
                                if chained_prompt_ctx:
                                    next_payload["_ve_robin_prompt_context"] = (
                                        chained_prompt_ctx
                                    )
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
                                next_payload["_ve_base_context_tokens"] = (
                                    flushed_ctx_tokens
                                )

                                next_pre_run: _RobinRunState | None = None
                                if has_robin_tools and not is_auxiliary_req:
                                    next_pre_run = _RobinRunState(
                                        run_id=f"run_{uuid.uuid4().hex[:12]}",
                                        session_key=flushed_sess_key,
                                        client_session_id=flushed_client_sid,
                                        principal_id=active_principal,
                                        boot_key=boot_key,
                                        full_key=full_key,
                                        parent_conv_id=flushed_conv_id,
                                        parent_req_id=flushed_req_id,
                                        parent_resp_id=flushed_resp_id,
                                        connected_folders=list(
                                            next_payload.get(
                                                "_ve_robin_connected_folders"
                                            )
                                            or [os.getcwd()]
                                        ),
                                        dsh_sandbox_mode=dsh_sandbox_mode,
                                        dsh_approval_policy=dsh_approval_policy,
                                        dsh_tools=(
                                            list(robin_tools)
                                            if isinstance(robin_tools, list)
                                            else []
                                        ),
                                        prompt_context=chained_prompt_ctx,
                                        query_text=followup_query,
                                        conv_base_msg_idx=run.conv_base_msg_idx,
                                        synced_turn_count=run.synced_turn_count + 2,
                                        base_context_tokens=flushed_ctx_tokens,
                                        initial_messages=list(messages),
                                        submission_state="PREPARED",
                                        execution_state="SUBMITTING",
                                        attachment_state="STREAMING",
                                        identity_ready_event=asyncio.Event(),
                                    )
                                    attempt.pending_next_pre_run = next_pre_run
                                    _ROBIN_ACTIVE_RUNS[next_pre_run.run_id] = (
                                        next_pre_run
                                    )
                                    if next_pre_run.dsh_tools:
                                        _relay_bind_active_run(next_pre_run, None)

                                next_opened, next_err = await self._open_stream(
                                    spec, next_payload
                                )
                                if next_err is not None or next_opened is None:
                                    attempt.pending_next_pre_run = None
                                    if next_pre_run is not None:
                                        _ROBIN_ACTIVE_RUNS.pop(
                                            next_pre_run.run_id, None
                                        )
                                        _relay_clear_active_run(next_pre_run)
                                    _robin_rollback_attempt_continuation(
                                        attempt,
                                        session_id=session_id,
                                        session_key=session_key,
                                        boot_key=boot_key,
                                        full_key=full_key,
                                        credential_id=actor.credential_id,
                                        messages=messages,
                                        mid_turn_compacted=mid_turn_compacted,
                                    )
                                    err_obj_chained: dict[str, Any] = {
                                        "message": "Failed to open chained follow-up ProcessQuery stream",
                                        "type": "gemini_upstream_error",
                                        "code": "chained_stream_open_failed",
                                    }
                                    if next_err is not None:
                                        try:
                                            raw_err_body = getattr(
                                                next_err, "body", b""
                                            )
                                            if isinstance(
                                                raw_err_body, (bytes, bytearray)
                                            ):
                                                parsed_eb = json.loads(
                                                    raw_err_body.decode(
                                                        "utf-8", errors="replace"
                                                    )
                                                )
                                                if isinstance(
                                                    parsed_eb, dict
                                                ) and isinstance(
                                                    parsed_eb.get("error"), dict
                                                ):
                                                    err_obj_chained = dict(
                                                        parsed_eb["error"]
                                                    )
                                        except Exception:
                                            pass
                                    if flushed_ans_str:
                                        err_msg_c = str(
                                            err_obj_chained.get("message")
                                            or "Failed to open chained follow-up ProcessQuery stream"
                                        )
                                        warn_open_chunk = {
                                            "id": completion_id,
                                            "object": "chat.completion.chunk",
                                            "created": created_ts,
                                            "model": spec.public_id,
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
                                    break
                                else:
                                    attempt.pending_next_pre_run = None
                                    if next_pre_run is not None:
                                        next_run = next_pre_run
                                        next_run.principal_id = (
                                            next_opened.credential_id
                                            or active_principal
                                        )
                                        next_run.submission_state = "SENT"
                                        next_run.execution_state = "RUNNING"
                                    else:
                                        next_run = _RobinRunState(
                                            run_id=f"run_{uuid.uuid4().hex[:12]}",
                                            session_key=flushed_sess_key,
                                            client_session_id=flushed_client_sid,
                                            principal_id=next_opened.credential_id
                                            or active_principal,
                                            boot_key=boot_key,
                                            full_key=full_key,
                                            parent_conv_id=flushed_conv_id,
                                            parent_req_id=flushed_req_id,
                                            parent_resp_id=flushed_resp_id,
                                            connected_folders=list(
                                                next_payload.get(
                                                    "_ve_robin_connected_folders"
                                                )
                                                or [os.getcwd()]
                                            ),
                                            dsh_sandbox_mode=dsh_sandbox_mode,
                                            dsh_approval_policy=dsh_approval_policy,
                                            dsh_tools=(
                                                list(robin_tools)
                                                if isinstance(robin_tools, list)
                                                else []
                                            ),
                                            prompt_context=chained_prompt_ctx,
                                            query_text=followup_query,
                                            conv_base_msg_idx=run.conv_base_msg_idx,
                                            synced_turn_count=run.synced_turn_count + 2,
                                            base_context_tokens=flushed_ctx_tokens,
                                            initial_messages=list(messages),
                                            submission_state="SENT",
                                            execution_state="RUNNING",
                                            attachment_state="STREAMING",
                                            identity_ready_event=asyncio.Event(),
                                        )
                                    _ROBIN_ACTIVE_RUNS[next_run.run_id] = next_run
                                    _m_ve_gemini_common_store.get_dsh_store().save_run(
                                        next_run
                                    )
                                    next_decoder = _RobinStreamDecoder(
                                        completion_id,
                                        created_ts,
                                        spec.public_id,
                                        run=next_run,
                                        dsh_tools=next_run.dsh_tools,
                                        prompt_tokens=followup_prompt_tokens,
                                        cached_tokens=flushed_ctx_tokens,
                                        report_usage=not is_compaction_req,
                                        prior_stream_reasoning=stream_emitted_reasoning,
                                    )
                                    next_actor = _RobinRunActor(
                                        session_id=flushed_client_sid,
                                        session_key=flushed_sess_key,
                                        boot_key=boot_key,
                                        full_key=full_key,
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
                                        has_robin_tools=has_robin_tools,
                                        credential=(
                                            self.credentials[0]
                                            if self.credentials
                                            else None
                                        ),
                                        token_refresher=self.ensure_access_token,
                                    )
                                    if (
                                        has_robin_tools
                                        and next_run.dsh_tools
                                        and not is_auxiliary_req
                                    ):
                                        _relay_bind_active_run(next_run, next_actor)
                                    sep_chunk = {
                                        "id": completion_id,
                                        "object": "chat.completion.chunk",
                                        "created": created_ts,
                                        "model": spec.public_id,
                                        "choices": [
                                            {
                                                "index": 0,
                                                "delta": {
                                                    "content": _VE_CHAINED_TURN_SEP
                                                },
                                                "finish_reason": None,
                                            }
                                        ],
                                    }
                                    transferred_snapshot = (
                                        attempt.prior_committed_snapshot
                                    )
                                    transferred_snap_req_id = attempt.snapshot_req_id
                                    transferred_snap_epoch = (
                                        attempt.snapshot_owner_epoch
                                    )
                                    attempt.needs_snapshot_restore = False
                                    cur_attempt = _RobinAttemptContext(
                                        attempt_index=attempt.attempt_index + 1,
                                        actor=next_actor,
                                        decoder=next_decoder,
                                        run=next_run,
                                        session_id=flushed_client_sid,
                                        session_key=flushed_sess_key,
                                        boot_key=boot_key,
                                        full_key=full_key,
                                        messages=list(messages),
                                        prompt_context=chained_prompt_ctx,
                                        is_auxiliary_req=is_auxiliary_req,
                                        is_compaction_req=is_compaction_req,
                                        flush_cached_actor_only=False,
                                        leading_sep_chunk=sep_chunk,
                                        prior_flushed_answer=flushed_ans_str,
                                        prior_committed_snapshot=transferred_snapshot,
                                        snapshot_req_id=transferred_snap_req_id,
                                        snapshot_owner_epoch=transferred_snap_epoch,
                                        needs_snapshot_restore=bool(
                                            transferred_snapshot is not None
                                        ),
                                    )
                                    continue

                        for final_chunk in decoder.finalize():
                            yield f"data: {json.dumps(final_chunk, ensure_ascii=False)}\n\n".encode(
                                "utf-8"
                            )
                        yield b"data: [DONE]\n\n"
                    elif attempt.incomplete_remote_turn:
                        _robin_rollback_attempt_continuation(
                            attempt,
                            session_id=session_id,
                            session_key=session_key,
                            boot_key=boot_key,
                            full_key=full_key,
                            credential_id=actor.credential_id,
                            messages=messages,
                            mid_turn_compacted=mid_turn_compacted,
                        )
                        stopped_remotely = run.cancellation_state != "NONE"
                        stopped_empty = (
                            not stopped_remotely
                            and not actor.unplanned_no_progress_failed
                            and not (run.answer_projector.committed_text or "").strip()
                        )
                        run.execution_state = "TERMINAL"
                        run.attachment_state = "CLOSED"
                        run.finalization_state = "CLOSED"
                        run.outcome_state = (
                            "CANCELLED"
                            if (stopped_remotely or stopped_empty)
                            else "FAILED"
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
                                "answer_chars": len(
                                    run.answer_projector.committed_text or ""
                                ),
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
                                "(2 consecutive unplanned reconnects with zero new state or answer); "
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
                        if (
                            attempt.prior_flushed_answer
                            and not attempt.delivered_tool_ids
                        ):
                            if attempt.leading_sep_chunk is not None:
                                sep_to_emit = attempt.leading_sep_chunk
                                attempt.leading_sep_chunk = None
                                yield f"data: {json.dumps(sep_to_emit, ensure_ascii=False)}\n\n".encode(
                                    "utf-8"
                                )
                            warn_inc_chunk = {
                                "id": completion_id,
                                "object": "chat.completion.chunk",
                                "created": created_ts,
                                "model": spec.public_id,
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
                    elif attempt.upstream_failed:
                        _robin_rollback_attempt_continuation(
                            attempt,
                            session_id=session_id,
                            session_key=session_key,
                            boot_key=boot_key,
                            full_key=full_key,
                            credential_id=actor.credential_id,
                            messages=messages,
                            mid_turn_compacted=mid_turn_compacted,
                        )
                        err_raw = (
                            attempt.upstream_error_msg or "Gemini upstream stream error"
                        ).strip()
                        err_low = err_raw.lower()
                        _gemini_debug_log_event(
                            session_id,
                            "pq_stream_error",
                            {
                                "conversation_id": decoder.conversation_id
                                or run.parent_conv_id,
                                "request_id": decoder.request_id,
                                "error": err_raw,
                            },
                        )
                        if (
                            "quota" in err_low
                            or "exhausted" in err_low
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
                        else:
                            err_type = "gemini_stream_error"
                            err_code = "stream_error"
                            # Sanitize transient transport/timeout keywords so DSH's `classifyPiAiError`
                            # maps this terminal Robin failure to non-retryable `PI_AI_ERROR` instead of
                            # spinning through 5 automatic transport/timeout retries.
                            sse_msg = re.sub(
                                r"\btime(?:d)?\s*out\b|\btimeout\b",
                                "stalled",
                                err_raw,
                                flags=re.IGNORECASE,
                            )
                            sse_msg = re.sub(
                                r"\b(?:network|connection|socket|fetch|terminated|premature close)\b",
                                "channel",
                                sse_msg,
                                flags=re.IGNORECASE,
                            )
                        if (
                            attempt.prior_flushed_answer
                            and not attempt.delivered_tool_ids
                        ):
                            if attempt.leading_sep_chunk is not None:
                                sep_to_emit = attempt.leading_sep_chunk
                                attempt.leading_sep_chunk = None
                                yield f"data: {json.dumps(sep_to_emit, ensure_ascii=False)}\n\n".encode(
                                    "utf-8"
                                )
                            warn_up_chunk = {
                                "id": completion_id,
                                "object": "chat.completion.chunk",
                                "created": created_ts,
                                "model": spec.public_id,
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
                    break
                finally:
                    try:
                        if attempt.pending_next_pre_run is not None:
                            _ROBIN_ACTIVE_RUNS.pop(
                                attempt.pending_next_pre_run.run_id, None
                            )
                            _relay_clear_active_run(attempt.pending_next_pre_run)
                            attempt.pending_next_pre_run = None
                        # Per-attempt Exact User Cancellation Rule:
                        # Each `_RobinAttemptContext` owns its `(run, decoder, actor)` lifecycle.
                        # Whenever an attempt terminates before normal completion or tool handoff
                        # (including when the client disconnects immediately on the Turn 2 separator
                        # chunk), we ensure remote `(conversation_id, request_id)` is resolved and
                        # send `AbortGeneration(conversation_id, request_id)` for this attempt.
                        if (
                            not attempt.normal_completion_or_handoff
                            and not decoder.is_completed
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
                            actor._relay_cancel_pending(
                                "cancelled because the client disconnected"
                            )
                            _robin_evict_specific_parked_actor(
                                actor, session_id, session_key, boot_key, full_key
                            )
                            if (
                                not attempt.upstream_failed
                                and not attempt.pre_identity_timed_out
                                and run.execution_state != "TERMINAL"
                            ):
                                (
                                    abort_conv_id,
                                    abort_req_id,
                                ) = await _robin_ensure_attempt_remote_identity(
                                    attempt, wait_seconds=1.5
                                )
                                run.cancellation_state = "REQUESTED"
                                run.outcome_state = "CANCELLED"
                                run.execution_state = "TERMINAL"
                                run.attachment_state = "CLOSED"
                                if abort_conv_id and abort_req_id:
                                    await _robin_send_abort_generation(
                                        actor.http_session,
                                        actor.access_token,
                                        abort_conv_id,
                                        abort_req_id,
                                        device_id=actor.device_id,
                                        server_token=actor.server_token,
                                        run=run,
                                    )
                                    if not (
                                        run.response_id
                                        or decoder.response_id
                                        or actor.response_id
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
                        _robin_rollback_attempt_continuation(
                            attempt,
                            session_id=session_id,
                            session_key=session_key,
                            boot_key=boot_key,
                            full_key=full_key,
                            credential_id=actor.credential_id,
                            messages=messages,
                            mid_turn_compacted=mid_turn_compacted,
                        )
                    finally:
                        if not attempt.actor_closed and not (
                            attempt.normal_completion_or_handoff
                            and attempt.handed_off_to_parked
                        ):
                            attempt.actor_closed = True
                            _ROBIN_ACTIVE_RUNS.pop(run.run_id, None)
                            _relay_clear_active_run(run)
                            for task_attr in (
                                "pq_pump_task",
                                "ert_pump_task",
                                "presence_task",
                            ):
                                t = getattr(actor, task_attr, None)
                                if t is not None and not t.done():
                                    t.cancel()
                            if actor.ert_response is not None:
                                try:
                                    actor.ert_response.keep_open = False
                                    actor.ert_response.release()
                                except Exception:
                                    pass
                            try:
                                actor.response.keep_open = False
                                if decoder.is_completed and hasattr(
                                    actor.response, "finish_cleanly"
                                ):
                                    await actor.response.finish_cleanly(
                                        timeout_seconds=1.0
                                    )
                                else:
                                    actor.response.release()
                            except BaseException:
                                try:
                                    actor.response.release()
                                except Exception:
                                    pass
                            await _close_aiohttp_session_shielded(actor.http_session)

        return _robin_gen(), None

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
                        status_c = 429 if "quota" in err_str else 502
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

from __future__ import annotations

import ve.gemini.robin.actor_effects as _m_ve_gemini_robin_actor_effects
import ve.gemini.robin.actor_state_machine as _m_ve_gemini_robin_actor_state_machine
from ve.providers.opencode import _opencode_google_payload
from ve.providers.opencode import OpenCodeModelSpec
from ve.gemini.common.contracts import (
    RobinRunStateProtocol,
    _RobinErtByteIteratorProtocol,
    _RobinErtResponseProtocol,
    _RobinReleasableResponseProtocol,
)
from ve.gemini.common.models import TurnRequestKind
from ve.gemini.common.models import GeminiModelSpec
from ve.gemini.common.models import GEMINI_ROBIN_MODE_CATEGORY_COMPLEX_TASK
from ve.core.config import OPENCODE_ZEN_ENDPOINT
from ve.core.config import OPENCODE_PROTOCOL_GOOGLE
from ve.protocol.sse import (
    map_reasoning_effort_to_gemini_level,
    safe_normalize_reasoning_effort,
)

from typing import (
    Any,
    Awaitable,
    Callable,
    ClassVar,
    Literal,
    Sequence,
    cast,
)
from h2.exceptions import H2Error
import aiohttp
import asyncio
import base64
from dataclasses import dataclass, field
import inspect
import json
import os
import random
import re
import time
import urllib.parse
import uuid

import ve.core.config as _m_ve_core_config
import ve.gemini.common.flight_recorder as _m_ve_gemini_common_flight_recorder
import ve.gemini.common.models as _m_ve_gemini_common_models
import ve.gemini.common.protobuf as _m_ve_gemini_common_protobuf
import ve.gemini.common.store as _m_ve_gemini_common_store
import ve.gemini.robin.auth as _m_ve_gemini_robin_auth
import ve.gemini.robin.h2_mux as _m_ve_gemini_robin_h2_mux
import ve.gemini.robin.payload as _m_ve_gemini_robin_payload
import ve.gemini.robin.pq_recovery as _m_ve_gemini_robin_pq_recovery
import ve.gemini.robin.projectors as _m_ve_gemini_robin_projectors
import ve.gemini.robin.relay_client as _m_ve_gemini_robin_relay_client
import ve.gemini.robin.state as _m_ve_gemini_robin_state
import ve.gemini.robin.stream_decoder as _m_ve_gemini_robin_stream_decoder
import ve.gemini.robin.tool_ledger as _m_ve_gemini_robin_tool_ledger
import ve.gemini.robin.turn_reconcile as _m_ve_gemini_robin_turn_reconcile
from ve.core.config import (
    _ERT_POLL_TIMEOUT_SECONDS as _ERT_POLL_TIMEOUT_SECONDS,
    _llm_log,
)
from ve.core.diagnostics import logger


@dataclass
class _RobinRunActor:
    """Decoupled remote Gemini Task runtime actor holding upstream HTTP/2 streams and driver tasks across `TOOL_HANDOFF`."""

    @dataclass
    class _ReconcileDshState:
        rec: _m_ve_gemini_robin_tool_ledger._RobinToolOutputReconcile
        pending: list[dict[str, object]]
        ledger: _m_ve_gemini_robin_tool_ledger._RobinToolLedger | None
        reconciled_ids: set[str] = field(default_factory=set)
        has_crash_or_abort_output: bool = False
        regular_targets: list[
            tuple[
                str,
                int,
                _m_ve_gemini_robin_tool_ledger._RobinToolInvocation | None,
                dict[str, object],
                bool,
            ]
        ] = field(default_factory=list)
        batch_had_wait_agent: bool = False
        batch_wait_agent_timed_out: bool = False
        batch_had_other_tool: bool = False
        relay_had_wait_agent: bool = False
        relay_wait_agent_timed_out: bool = False
        relay_had_other_tool: bool = False

    session_id: str
    session_key: str
    boot_key: str
    full_key: str
    http_session: aiohttp.ClientSession
    response: Any
    iterator: Any
    decoder: "_m_ve_gemini_robin_stream_decoder._RobinStreamDecoder"
    run: _m_ve_gemini_robin_projectors._RobinRunState
    conversation_id: str = ""
    request_id: str = ""
    response_id: str = ""
    op_id: str = ""
    pending_tool_calls: list[dict[str, Any]] = field(default_factory=list)
    ert_response: Any = None
    ert_iterator: Any = None
    mux_queue: Any = None
    pq_pump_task: Any = None
    ert_pump_task: Any = None
    presence_task: Any = None
    credential_id: str = ""
    access_token: str = ""
    server_token: str = ""
    device_id: str = ""
    bard_mode_id: str = ""
    mode_category: int = (
        _m_ve_gemini_common_models.GEMINI_ROBIN_MODE_CATEGORY_COMPLEX_TASK
    )
    has_robin_tools: bool = False
    credential: Any = None
    token_refresher: Any = None
    pq_opened_monotonic: float = field(default_factory=time.monotonic)
    ert_opened_monotonic: float = field(default_factory=time.monotonic)
    ert_rollover_deferred: bool = False
    tools_resumed_event: Any = None
    unplanned_no_progress_failed: bool = False
    resume_turn_already_finished: bool = False
    last_pq_close_diag: dict[str, Any] = field(default_factory=dict)
    awaiting_post_tool_progress: bool = False
    progress_at_tool_submit: tuple[int, int] = (0, 0)
    last_tool_submit_monotonic: float = 0.0
    last_ert_wakeup_monotonic: float = 0.0
    _ert_last_ping_alive_monotonic: float = 0.0
    last_ert_outbound_monotonic: float = 0.0
    state_updates_at_tool_submit: int = 0
    last_submitted_ert_frames: list[bytes] = field(default_factory=list)
    ert_flush_lock: Any = None
    created_at: float = field(default_factory=time.monotonic)
    # Loop that owns `mux_queue` and the driver tasks; Relay ingress hops onto it.
    loop: Any = None
    recovery_epoch: int = 0
    pending_recovery_fault: _m_ve_gemini_robin_pq_recovery._RobinPqFault | None = None
    pending_recovery_epoch: int = -1
    recovery_event: Any = None
    _pq_recovery_budget_seconds: float | None = None
    _pq_waiting_tools_probe_seconds: float | None = None
    _pq_waiting_tools_total_seconds: float | None = None
    _pq_resume_timeout_seconds: float | None = None
    _reconcile_timeout_seconds: float | None = None
    _ert_io_timeout_seconds: float | None = None
    _pq_recovery_backoff_base_seconds: float | None = None
    _pq_rollover_retry_backoff_base_seconds: float | None = None
    _relay_tool_wait_max_seconds: float | None = None
    _non_watchdog_idle_timeout_seconds: float | None = None
    _token_refresh_timeout_seconds: float | None = None
    _LIVE_ERT_CLEANUP_TASKS: ClassVar[set[asyncio.Task[None]]] = set()
    _TOKEN_REFRESH_INNER_GRACE_MAX_S: ClassVar[float] = (
        _m_ve_core_config._ROBIN_TOKEN_REFRESH_INNER_GRACE_MAX_S
    )
    _TOKEN_REFRESH_INNER_GRACE_RATIO: ClassVar[float] = (
        _m_ve_core_config._ROBIN_TOKEN_REFRESH_INNER_GRACE_RATIO
    )
    _TOKEN_REFRESH_OUTER_GRACE_MAX_S: ClassVar[float] = (
        _m_ve_core_config._ROBIN_TOKEN_REFRESH_OUTER_GRACE_MAX_S
    )
    _TOKEN_REFRESH_OUTER_GRACE_RATIO: ClassVar[float] = (
        _m_ve_core_config._ROBIN_TOKEN_REFRESH_OUTER_GRACE_RATIO
    )
    _IO_WAIT_OUTER_GRACE_S: ClassVar[float] = (
        _m_ve_core_config._ROBIN_IO_WAIT_OUTER_GRACE_S
    )
    _ROLLOVER_MIN_BUDGET_S: ClassVar[float] = (
        _m_ve_core_config._ROBIN_ROLLOVER_MIN_BUDGET_S
    )
    _ROLLOVER_DEGRADABLE_REFRESH_RATIO: ClassVar[float] = (
        _m_ve_core_config._ROBIN_ROLLOVER_DEGRADABLE_REFRESH_RATIO
    )
    _ROLLOVER_OPEN_RESERVE_RATIO: ClassVar[float] = (
        _m_ve_core_config._ROBIN_ROLLOVER_OPEN_RESERVE_RATIO
    )
    _ROLLOVER_OPEN_STARVED_RATIO: ClassVar[float] = (
        _m_ve_core_config._ROBIN_ROLLOVER_OPEN_STARVED_RATIO
    )

    pq_recovery_exhausted: bool = False
    pq_recovery_exhausted_reason: str = ""
    pending_internal_veh_steer: bool = False
    _ert_closing: bool = False
    _ert_cleanup_done: bool = False
    _ert_cleanup_task: asyncio.Task[None] | None = None
    _ert_open_lock: asyncio.Lock | None = None
    _ert_connect_inflight: object | None = None
    _ert_stream_gen: int = 0
    _ert_handing_over: bool = False
    _ert_last_401_force_refresh_mono: float = 0.0
    _ert_inflight_tasks: set[object] = field(default_factory=set)
    _ert_frame_notice_meta: dict[int, tuple[int, str]] = field(default_factory=dict)
    _ert_frame_wire_call_ids: dict[int, list[str]] = field(default_factory=dict)
    _last_pq_rollover_failed_mux: object | None = None
    _last_pq_rollover_error_kind: str = ""
    _token_refresh_fail_seq: int = 0
    budget_policy: _m_ve_gemini_robin_actor_state_machine.RobinActorBudgetPolicy = field(
        default_factory=_m_ve_gemini_robin_actor_state_machine.RobinActorBudgetPolicy
    )
    effects: _m_ve_gemini_robin_actor_effects.RobinActorEffects = field(
        default_factory=_m_ve_gemini_robin_actor_effects.RobinActorEffects
    )

    def _get_ert_open_lock(self) -> asyncio.Lock:
        lock = self._ert_open_lock
        if lock is None:
            lock = asyncio.Lock()
            self._ert_open_lock = lock
        return lock

    def _robin_host_cooldown_remaining_s(self) -> float:
        host = (
            urllib.parse.urlsplit(
                _m_ve_gemini_common_models.GEMINI_ROBIN_GRPC_URL
            ).hostname
            or ""
        )
        if not host:
            return 0.0
        headers = (
            {"Authorization": f"Bearer {self.access_token}"}
            if self.access_token
            else {}
        )
        return _m_ve_gemini_robin_auth._robin_h2_mux_cooldown_remaining_s(host, headers)

    @staticmethod
    def _is_ert_response_alive(resp: object | None) -> bool:
        if resp is None:
            return False
        if (
            bool(getattr(resp, "closed", False))
            or bool(getattr(resp, "_done", False))
            or bool(getattr(resp, "_ended", False))
        ):
            return False
        st = getattr(resp, "_state", None)
        if st is not None and (
            bool(getattr(st, "closed", False))
            or bool(getattr(st, "ended", False))
            or bool(getattr(st, "client_ended", False))
        ):
            return False
        return True

    @dataclass
    class _ErtConnectInflight:
        task: asyncio.Task[tuple[object | None, object | None, dict[str, object]]]
        avoid_mux: object | None
        force_token_refresh: bool
        waiter_count: int = 0
        err_out: dict[str, object] = field(default_factory=dict)

    def _schedule_ert_response_release(
        self, resp: object | None, *, reset: bool = True
    ) -> None:
        if resp is None:
            return
        try:
            asyncio.get_running_loop()
        except RuntimeError:
            try:
                rel_fn = getattr(resp, "release", None)
                if callable(rel_fn):
                    rel_fn()
            except Exception:
                pass
            return

        async def _rel_task_coro() -> None:
            try:
                await self._release_ert_response_async(
                    cast(_RobinErtResponseProtocol, resp), reset=reset
                )
            except Exception:
                pass

        rel_task = asyncio.create_task(_rel_task_coro())
        self._LIVE_ERT_CLEANUP_TASKS.add(rel_task)
        rel_task.add_done_callback(self._LIVE_ERT_CLEANUP_TASKS.discard)
        _m_ve_gemini_robin_state._ROBIN_BG_TASKS.add(rel_task)
        rel_task.add_done_callback(_m_ve_gemini_robin_state._ROBIN_BG_TASKS.discard)

    async def _ensure_ert_stream_connected(
        self,
        *,
        timeout_s: float,
        force_reconnect: bool = False,
        avoid_mux: object | None = None,
        force_token_refresh: bool = False,
    ) -> tuple[object | None, object | None, dict[str, object]]:
        """Singleflight ERT stream opener/reconnector with short-locked registration/commit and off-lock await."""
        conv_id = self.decoder.conversation_id or self.conversation_id
        if not conv_id or self._is_ert_closing() or self._ert_handing_over:
            return None, None, {"error_kind": "ert_closing"}
        eff_timeout = max(0.05, float(timeout_s))
        deadline = time.monotonic() + eff_timeout
        shared_budget = max(eff_timeout, self._effective_pq_resume_timeout())

        while True:
            if self._is_ert_closing() or self._ert_handing_over:
                return None, None, {"error_kind": "ert_closing"}
            wait_existing_incompatible: (
                asyncio.Task[tuple[object | None, object | None, dict[str, object]]]
                | None
            ) = None
            inflight_rec: _RobinRunActor._ErtConnectInflight | None = None

            async with self._get_ert_open_lock():
                if self._is_ert_closing() or self._ert_handing_over:
                    return None, None, {"error_kind": "ert_closing"}
                if (
                    not force_reconnect
                    and not force_token_refresh
                    and self._is_ert_response_alive(self.ert_response)
                    and self.ert_iterator is not None
                    and (
                        avoid_mux is None
                        or getattr(self.ert_response, "_mux", None) is not avoid_mux
                    )
                ):
                    return self.ert_response, self.ert_iterator, {}

                existing = self._ert_connect_inflight
                if (
                    isinstance(existing, self._ErtConnectInflight)
                    and not existing.task.done()
                ):
                    compatible = (
                        not force_reconnect
                        or (
                            existing.avoid_mux is avoid_mux
                            and existing.force_token_refresh == force_token_refresh
                        )
                    ) and (avoid_mux is None or existing.avoid_mux is avoid_mux)
                    if compatible:
                        existing.waiter_count += 1
                        inflight_rec = existing
                    else:
                        wait_existing_incompatible = existing.task
                else:
                    shared_err_out: dict[str, object] = {}

                    async def _do_ert_open(
                        _req_avoid: object | None = avoid_mux,
                        _req_force_refresh: bool = force_token_refresh,
                        _open_err_out: dict[str, object] = shared_err_out,
                    ) -> tuple[object | None, object | None, dict[str, object]]:
                        open_err_out = _open_err_out
                        ert_resp: object | None = None
                        ert_iter: object | None = None
                        committed = False
                        open_deadline = time.monotonic() + shared_budget
                        try:
                            rem = max(0.05, open_deadline - time.monotonic())
                            has_fallback_tok = (
                                bool(self.access_token) and not _req_force_refresh
                            )
                            refresh_budget = self._compute_rollover_refresh_budget(
                                shared_budget, rem, has_fallback_token=has_fallback_tok
                            )
                            ensure_fn = self._ensure_fresh_access_token
                            supports_ensure_timeout = self._callable_supports_kwarg(
                                ensure_fn, "timeout_s"
                            )
                            if _req_force_refresh:
                                ensure_coro = (
                                    ensure_fn(force=True, timeout_s=refresh_budget)
                                    if supports_ensure_timeout
                                    else ensure_fn(force=True)
                                )
                            else:
                                ensure_coro = (
                                    ensure_fn(timeout_s=refresh_budget)
                                    if supports_ensure_timeout
                                    else ensure_fn()
                                )
                            ensure_wait_timeout = (
                                self._token_refresh_wait_timeout(
                                    refresh_budget, outer=True
                                )
                                if supports_ensure_timeout
                                else refresh_budget
                            )
                            try:
                                await asyncio.wait_for(
                                    ensure_coro, timeout=ensure_wait_timeout
                                )
                            except asyncio.TimeoutError:
                                if not has_fallback_tok:
                                    open_err_out["error_kind"] = "token_refresh_timeout"
                                    open_err_out["timed_out"] = True
                                    return None, None, open_err_out
                                _llm_log.debug(
                                    "Robin ERT open token refresh timed out; degrading to existing token (run=%s budget=%.2fs)",
                                    self.run.run_id,
                                    refresh_budget,
                                )
                            if self._is_ert_closing() or self._ert_handing_over:
                                open_err_out["error_kind"] = "ert_closing"
                                return None, None, open_err_out
                            if (
                                not self.access_token
                                and self.credential is not None
                                and self.token_refresher is not None
                            ):
                                open_err_out["error_kind"] = "token_refresh_failed"
                                return None, None, open_err_out
                            shared_mux = (
                                None
                                if _req_avoid is not None
                                else getattr(self.response, "_mux", None)
                            )
                            if shared_mux is not None:
                                pk = getattr(shared_mux, "pool_key", None)
                                expected_auth = f"Bearer {self.access_token}"
                                if (
                                    isinstance(pk, tuple)
                                    and len(pk) >= 2
                                    and pk[1]
                                    and pk[1] != expected_auth
                                ):
                                    shared_mux = None
                            open_rem = max(0.02, open_deadline - time.monotonic())
                            open_coro = (
                                _m_ve_gemini_robin_turn_reconcile._robin_open_execute_remote_tools_stream(
                                    self.http_session,
                                    self.access_token,
                                    conv_id,
                                    server_token=self.server_token,
                                    mux=shared_mux,
                                    avoid_mux=_req_avoid,
                                    timeout_s=open_rem,
                                    err_out=open_err_out,
                                )
                                if _req_avoid is not None
                                else _m_ve_gemini_robin_turn_reconcile._robin_open_execute_remote_tools_stream(
                                    self.http_session,
                                    self.access_token,
                                    conv_id,
                                    server_token=self.server_token,
                                    mux=shared_mux,
                                    timeout_s=open_rem,
                                    err_out=open_err_out,
                                )
                            )
                            try:
                                ert_resp, ert_iter = await asyncio.wait_for(
                                    open_coro,
                                    timeout=open_rem
                                    + float(
                                        _m_ve_core_config._ROBIN_IO_WAIT_OUTER_GRACE_S
                                    ),
                                )
                            except asyncio.CancelledError:
                                raise
                            except asyncio.TimeoutError:
                                open_err_out.setdefault("error_kind", "open_timeout")
                                open_err_out["timed_out"] = True
                                return None, None, open_err_out
                            except Exception as exc:
                                open_err_out.setdefault("error_kind", "transport_error")
                                open_err_out.setdefault("detail", str(exc))
                                return None, None, open_err_out

                            if ert_resp is None or ert_iter is None:
                                return None, None, open_err_out

                            old_resp: object | None = None
                            async with self._get_ert_open_lock():
                                if self._is_ert_closing() or self._ert_handing_over:
                                    open_err_out["error_kind"] = "ert_closing"
                                    return None, None, open_err_out
                                old_resp = self.ert_response
                                self._attach_ert_write_guard(
                                    cast(_RobinErtResponseProtocol, ert_resp)
                                )
                                self.ert_response = ert_resp
                                self.ert_iterator = ert_iter
                                self._ert_stream_gen += 1
                                self.decoder.ert_stream_gen = self._ert_stream_gen
                                self.ert_opened_monotonic = time.monotonic()
                                self._ert_last_ping_alive_monotonic = 0.0
                                self.ert_rollover_deferred = False
                                self.run.ert_transport_state = "OPEN"
                                committed = True
                                committed_gen = self._ert_stream_gen
                                if (
                                    isinstance(
                                        self._ert_connect_inflight,
                                        self._ErtConnectInflight,
                                    )
                                    and self._ert_connect_inflight.task
                                    is asyncio.current_task()
                                ):
                                    self._ert_connect_inflight = None
                            _llm_log.debug(
                                "Robin ERT stream opened (run=%s ert_stream_gen=%d)",
                                self.run.run_id,
                                committed_gen,
                            )
                            _m_ve_gemini_common_flight_recorder._gemini_debug_log_event(
                                self.session_id,
                                "ert_stream_opened",
                                {
                                    "run_id": self.run.run_id,
                                    "ert_stream_gen": committed_gen,
                                },
                            )
                            if old_resp is not None and old_resp is not ert_resp:
                                self._schedule_ert_response_release(
                                    old_resp, reset=True
                                )
                            return ert_resp, ert_iter, open_err_out
                        finally:
                            if ert_resp is not None and not committed:
                                self._schedule_ert_response_release(
                                    ert_resp, reset=True
                                )

                    open_task = asyncio.create_task(_do_ert_open())
                    self._ert_inflight_tasks.add(open_task)
                    open_task.add_done_callback(self._ert_inflight_tasks.discard)
                    rec = self._ErtConnectInflight(
                        task=open_task,
                        avoid_mux=avoid_mux,
                        force_token_refresh=force_token_refresh,
                        waiter_count=1,
                        err_out=shared_err_out,
                    )

                    def _consume_ert_open(
                        done_task: asyncio.Task[
                            tuple[object | None, object | None, dict[str, object]]
                        ],
                        _rec: _RobinRunActor._ErtConnectInflight = rec,
                    ) -> None:
                        if self._ert_connect_inflight is _rec:
                            self._ert_connect_inflight = None
                        if done_task.cancelled():
                            return
                        try:
                            exc = done_task.exception()
                        except asyncio.CancelledError:
                            return
                        if exc is not None:
                            return
                        res_resp, _res_iter, _res_err = done_task.result()
                        if res_resp is not None and self.ert_response is not res_resp:
                            self._schedule_ert_response_release(res_resp, reset=True)

                    open_task.add_done_callback(_consume_ert_open)
                    self._ert_connect_inflight = rec
                    inflight_rec = rec

            if wait_existing_incompatible is not None:
                rem_incompat = deadline - time.monotonic()
                if rem_incompat <= 0.0:
                    return (
                        None,
                        None,
                        {"error_kind": "open_timeout", "timed_out": True},
                    )
                try:
                    await asyncio.wait_for(
                        asyncio.shield(wait_existing_incompatible),
                        timeout=rem_incompat,
                    )
                except asyncio.TimeoutError:
                    return (
                        None,
                        None,
                        {"error_kind": "open_timeout", "timed_out": True},
                    )
                except asyncio.CancelledError:
                    cur_t = asyncio.current_task()
                    if cur_t is not None and cur_t.cancelling() > 0:
                        raise
                except Exception:
                    pass
                continue

            assert inflight_rec is not None
            try:
                rem_wait = deadline - time.monotonic()
                if rem_wait <= 0.0:
                    return (
                        None,
                        None,
                        {"error_kind": "open_timeout", "timed_out": True},
                    )
                return await asyncio.wait_for(
                    asyncio.shield(inflight_rec.task),
                    timeout=rem_wait
                    + float(_m_ve_core_config._ROBIN_IO_WAIT_OUTER_GRACE_S),
                )
            except asyncio.TimeoutError:
                out_err = dict(inflight_rec.err_out)
                if (
                    out_err.get("phase") == "get_mux"
                    and out_err.get("attempted_mux") is None
                ):
                    out_err["error_kind"] = "get_mux_timeout"
                else:
                    out_err.setdefault("error_kind", "open_timeout")
                out_err["timed_out"] = True
                return None, None, out_err
            finally:
                inflight_rec.waiter_count = max(0, inflight_rec.waiter_count - 1)
                if inflight_rec.waiter_count == 0:
                    if (
                        self._ert_connect_inflight is inflight_rec
                        and not inflight_rec.task.done()
                    ):
                        self._ert_connect_inflight = None
                        inflight_rec.task.cancel()

    def mark_ert_closing(self) -> asyncio.Task[object] | None:
        self._ert_closing = True
        rec = self._ert_connect_inflight
        self._ert_connect_inflight = None
        if rec is not None:
            task = getattr(rec, "task", None)
            try:
                cur_task = asyncio.current_task()
            except RuntimeError:
                cur_task = None
            return _m_ve_gemini_robin_state._robin_cancel_task_safely(
                task,
                cur_task=cur_task,
                track_set=self._ert_inflight_tasks,
            )
        return None

    def is_pq_pump_active(self) -> bool:
        t = self.pq_pump_task
        return bool(t is not None and isinstance(t, asyncio.Task) and not t.done())

    def get_pq_last_activity_monotonic(self) -> float:
        resp_mono = 0.0
        resp = self.response
        if resp is not None:
            try:
                raw_resp_mono = resp.last_data_monotonic
                if isinstance(raw_resp_mono, (int, float)):
                    resp_mono = float(raw_resp_mono)
            except AttributeError:
                pass
        dec_mono = float(self.decoder.last_pq_activity_monotonic or 0.0)
        run_mono = float(self.run.last_pq_data_monotonic or 0.0)
        return max(resp_mono, dec_mono, run_mono)

    async def detach_ert_channel_for_handover(
        self,
    ) -> (
        tuple[_RobinErtResponseProtocol, _RobinErtByteIteratorProtocol, bytes, float]
        | None
    ):
        """Detach and transfer ownership of the live ERT stream to a superseding steer actor."""
        async with self._get_ert_open_lock():
            handover_succeeded = False
            self._ert_handing_over = True
            try:
                ert_resp: _RobinErtResponseProtocol | None = self.ert_response
                if ert_resp is None:
                    return None
                if ert_resp.is_closed_or_ended:
                    return None
                opened_mono = float(self.ert_opened_monotonic or time.monotonic())
                ert_resp.preserve_for_handover(True)
                old_iter = self.ert_iterator
                self.ert_response = None
                self.ert_iterator = None
                ert_pump = self.ert_pump_task
                self.ert_pump_task = None
                if (
                    ert_pump is not None
                    and isinstance(ert_pump, asyncio.Task)
                    and not ert_pump.done()
                    and ert_pump is not asyncio.current_task()
                ):
                    ert_pump.cancel()
                    try:
                        await asyncio.wait_for(
                            asyncio.gather(ert_pump, return_exceptions=True),
                            timeout=_m_ve_core_config._ROBIN_ERT_HANDOVER_PUMP_CANCEL_TIMEOUT_S,
                        )
                    except asyncio.CancelledError:
                        if not ert_pump.done():
                            _m_ve_gemini_robin_state._ROBIN_BG_TASKS.add(ert_pump)
                            ert_pump.add_done_callback(
                                _m_ve_gemini_robin_state._ROBIN_BG_TASKS.discard
                            )
                        _m_ve_gemini_common_flight_recorder._gemini_debug_log_event(
                            self.session_id,
                            "robin_ert_handover_cancelled",
                            {"run_id": self.run.run_id},
                        )
                        try:
                            ert_resp.preserve_for_handover(False)
                            await self._release_ert_response_async(ert_resp, reset=True)
                        except Exception:
                            pass
                        raise
                    except asyncio.TimeoutError:
                        pass
                    if not ert_pump.done():
                        _m_ve_gemini_robin_state._ROBIN_BG_TASKS.add(ert_pump)
                        ert_pump.add_done_callback(
                            _m_ve_gemini_robin_state._ROBIN_BG_TASKS.discard
                        )
                        _m_ve_gemini_common_flight_recorder._gemini_debug_log_event(
                            self.session_id,
                            "robin_ert_handover_pump_cancel_timeout",
                            {"run_id": self.run.run_id},
                        )
                        try:
                            ert_resp.preserve_for_handover(False)
                            await self._release_ert_response_async(ert_resp, reset=True)
                        except Exception:
                            pass
                        return None
                if ert_resp.is_closed_or_ended:
                    try:
                        ert_resp.preserve_for_handover(False)
                        await self._release_ert_response_async(ert_resp, reset=True)
                    except Exception:
                        pass
                    return None
                if old_iter is not None:
                    aclose_fn = getattr(old_iter, "aclose", None)
                    if callable(aclose_fn):
                        try:
                            res = aclose_fn()
                            if inspect.isawaitable(res):
                                await res
                        except asyncio.CancelledError:
                            try:
                                ert_resp.preserve_for_handover(False)
                                await self._release_ert_response_async(
                                    ert_resp, reset=True
                                )
                            except Exception:
                                pass
                            raise
                        except Exception:
                            pass
                ert_buf = bytes(self.decoder._ert_buf)
                self.decoder._ert_buf.clear()
                try:
                    new_iter = ert_resp.content.iter_any()
                except Exception:
                    try:
                        ert_resp.preserve_for_handover(False)
                        await self._release_ert_response_async(ert_resp, reset=True)
                    except Exception:
                        pass
                    return None
                handover_succeeded = True
                return (ert_resp, new_iter, ert_buf, opened_mono)
            finally:
                if not handover_succeeded:
                    self._ert_handing_over = False

    def _is_ert_closing(self) -> bool:
        return bool(
            self._ert_closing
            or self._ert_handing_over
            or self.pq_recovery_exhausted
            or self.run.execution_state == "TERMINAL"
            or self.run.cancellation_state != "NONE"
        )

    def _attach_ert_write_guard(
        self, ert_resp: _RobinErtResponseProtocol | None
    ) -> None:
        if ert_resp is None:
            return
        try:
            ert_resp.set_write_guard(lambda: not self._is_ert_closing())
        except AttributeError:
            pass

    async def _release_ert_response_async(
        self,
        resp: _RobinErtResponseProtocol | None,
        *,
        reset: bool = True,
    ) -> None:
        await _m_ve_gemini_robin_h2_mux.aclose_robin_response(
            resp,
            reset=reset,
            timeout_s=_m_ve_core_config._ROBIN_TRANSPORT_CLOSE_TIMEOUT_S,
        )

    async def _run_ert_cleanup(self, *, exclude_task: object | None = None) -> None:
        self.mark_ert_closing()
        cur_task = asyncio.current_task()
        skip_ids = {
            id(t)
            for t in (cur_task, exclude_task, self._ert_cleanup_task)
            if t is not None
        }
        to_cancel: list[asyncio.Task[object]] = []
        seen_ids: set[int] = set()
        for t in (
            *list(self._ert_inflight_tasks),
            self.ert_pump_task,
            self.presence_task,
        ):
            if (
                isinstance(t, asyncio.Task)
                and not t.done()
                and id(t) not in skip_ids
                and id(t) not in seen_ids
            ):
                seen_ids.add(id(t))
                to_cancel.append(t)
        for t in to_cancel:
            try:
                t.cancel()
            except Exception:
                pass
        if to_cancel:
            try:
                await asyncio.wait_for(
                    asyncio.gather(*to_cancel, return_exceptions=True),
                    timeout=_m_ve_core_config._ROBIN_ERT_CLEANUP_TASK_WAIT_SECONDS,
                )
            except Exception:
                pass
        resp = self.ert_response
        self.ert_response = None
        self.ert_iterator = None
        if resp is not None:
            closed_gen = self._ert_stream_gen
            try:
                await self._release_ert_response_async(resp, reset=True)
            except Exception:
                pass
            _m_ve_gemini_common_flight_recorder._gemini_debug_log_event(
                self.session_id,
                "ert_stream_closed",
                {
                    "run_id": self.run.run_id,
                    "ert_stream_gen": closed_gen,
                    "reason": "cleanup",
                },
            )
        self._ert_frame_notice_meta.clear()
        self._ert_frame_wire_call_ids.clear()
        self._ert_cleanup_done = True

    async def aclose_ert_resources(self, *, timeout_s: float | None = None) -> bool:
        """Idempotently cancel in-flight ERT/presence tasks and release ERT response."""
        eff_timeout = (
            _m_ve_core_config._ROBIN_ERT_ACLOSE_TIMEOUT_SECONDS
            if timeout_s is None
            else float(timeout_s)
        )
        self.mark_ert_closing()
        caller_task = asyncio.current_task()
        if caller_task is not None and caller_task in (
            self.ert_pump_task,
            self.presence_task,
        ):
            await self._run_ert_cleanup(exclude_task=caller_task)
            return True
        if self._ert_cleanup_task is None:
            task = asyncio.create_task(self._run_ert_cleanup())
            self._ert_cleanup_task = task
            self._LIVE_ERT_CLEANUP_TASKS.add(task)
            task.add_done_callback(self._LIVE_ERT_CLEANUP_TASKS.discard)
            _m_ve_gemini_robin_state._ROBIN_BG_TASKS.add(task)
            task.add_done_callback(_m_ve_gemini_robin_state._ROBIN_BG_TASKS.discard)
        try:
            await asyncio.wait_for(
                asyncio.shield(self._ert_cleanup_task),
                timeout=max(0.01, eff_timeout),
            )
            return True
        except asyncio.TimeoutError:
            _llm_log.warning(
                "Robin ERT cleanup timed out after %.2fs (run=%s, cleanup_timed_out=True)",
                eff_timeout,
                self.run.run_id,
            )
            return False

    async def _mark_pq_recovery_exhausted_and_cleanup(
        self,
        reason: str,
        exc: BaseException,
        *,
        await_timeout_s: float | None = None,
    ) -> None:
        """Single idempotent writer for PQ exhaustion: finalize, clean up ERT, and enqueue pq_err once."""
        if await_timeout_s is None:
            await_timeout_s = _m_ve_core_config._ROBIN_ERT_ACLOSE_TIMEOUT_SECONDS
        if self.pq_recovery_exhausted:
            return
        reason_lc = str(reason or "").lower()
        norm_reason = str(reason or "pq_recovery_exhausted_error")
        if not any(
            k in reason_lc
            for k in (
                "timeout",
                "silence",
                "idle",
                "stalled",
                "error",
                "grpc",
                "rst",
                "eof",
                "desync",
                "fail",
                "exception",
                "500",
                "502",
                "503",
            )
        ):
            norm_reason = f"{norm_reason}_error"
        self.pq_recovery_exhausted = True
        self.pq_recovery_exhausted_reason = norm_reason
        self.mark_ert_closing()
        if self.run.execution_state != "TERMINAL":
            self._finalize_parked_or_terminal_from_driver(
                outcome="FAILED", reason=norm_reason
            )
        try:
            cleanup_ok = await self.aclose_ert_resources(timeout_s=await_timeout_s)
            if not cleanup_ok:
                _llm_log.warning(
                    "Robin PQ exhaustion ERT cleanup timed out (run=%s, cleanup_timed_out=True)",
                    self.run.run_id,
                )
        finally:
            await self.mux_queue.put(("pq_err", exc))

    async def _release_pq_response_async(
        self,
        resp: _RobinErtResponseProtocol | _RobinReleasableResponseProtocol | None,
        *,
        reset: bool = True,
    ) -> None:
        """Release a PQ HTTP/2 response asynchronously via bounded `arelease`, with sync fallback."""
        await _m_ve_gemini_robin_h2_mux.aclose_robin_response(
            resp,
            reset=reset,
            timeout_s=_m_ve_core_config._ROBIN_PQ_ARELEASE_TIMEOUT_S,
        )

    async def _cancel_and_cleanup_rollover_task(
        self,
        task: asyncio.Task[_m_ve_gemini_robin_h2_mux._RobinHTTP2Response | None]
        | asyncio.Task[bool],
    ) -> None:
        """Cancel an in-flight rollover task and release any uncommitted response returned on race."""
        if not task.done():
            task.cancel()
            try:
                await task
            except asyncio.CancelledError:
                cur = asyncio.current_task()
                if (cur is not None and cur.cancelling() > 0) or not task.done():
                    raise
                return
            except Exception:
                return
            else:
                res = task.result()
                if res is not None and not isinstance(res, bool):
                    await self._release_pq_response_async(res, reset=True)
                return
        try:
            res = task.result()
        except (asyncio.CancelledError, Exception):
            return
        if res is not None and not isinstance(res, bool):
            await self._release_pq_response_async(res, reset=True)

    async def _call_rollover_pq_stream(
        self,
        *,
        avoid_mux: object | None = None,
        reason: str = "",
        timeout_s: float | None = None,
    ) -> bool:
        """Invoke `_rollover_pq_stream` while staying compatible with zero-arg and partial-kwarg test stubs."""
        if avoid_mux is None and not reason and timeout_s is None:
            return await self._rollover_pq_stream()
        fn = self._rollover_pq_stream
        accepts_avoid = False
        accepts_reason = False
        accepts_timeout = False
        try:
            sig = inspect.signature(fn)
            has_varkw = any(
                p.kind == inspect.Parameter.VAR_KEYWORD for p in sig.parameters.values()
            )
            if "avoid_mux" in sig.parameters or has_varkw:
                accepts_avoid = True
            if "reason" in sig.parameters or has_varkw:
                accepts_reason = True
            if "timeout_s" in sig.parameters or has_varkw:
                accepts_timeout = True
        except (TypeError, ValueError):
            accepts_avoid = False
            accepts_reason = False
            accepts_timeout = False
        kwargs: dict[str, object] = {}
        if accepts_avoid and avoid_mux is not None:
            kwargs["avoid_mux"] = avoid_mux
        if accepts_reason and reason:
            kwargs["reason"] = reason
        if accepts_timeout and timeout_s is not None:
            kwargs["timeout_s"] = timeout_s
        if kwargs:
            dyn_fn = cast(Callable[..., Awaitable[bool]], fn)
            return await dyn_fn(**kwargs)
        return await fn()

    def __getattribute__(self, name: str) -> Any:
        if name == "pending_tool_calls":
            inst_dict = object.__getattribute__(self, "__dict__")
            if inst_dict.get("_pending_delegate_ready"):
                dec = inst_dict.get("decoder")
                if dec is not None:
                    return dec.pending_tool_calls
            fb = inst_dict.get("_pending_tool_calls_fallback")
            if fb is None:
                fb = []
                inst_dict["_pending_tool_calls_fallback"] = fb
            return fb
        return object.__getattribute__(self, name)

    def __setattr__(self, name: str, value: Any) -> None:
        if name == "pending_tool_calls":
            inst_dict = object.__getattribute__(self, "__dict__")
            if inst_dict.get("_pending_delegate_ready"):
                dec = inst_dict.get("decoder")
                if dec is not None:
                    dec.pending_tool_calls = value
                    return
            inst_dict["_pending_tool_calls_fallback"] = value
            return
        object.__setattr__(self, name, value)

    def __post_init__(self) -> None:
        inst_dict = object.__getattribute__(self, "__dict__")
        init_pending = inst_dict.get("_pending_tool_calls_fallback")
        if self.decoder is not None and init_pending:
            self.decoder.pending_tool_calls = [
                dict(tc) if isinstance(tc, dict) else tc for tc in init_pending
            ]
        inst_dict["_pending_delegate_ready"] = True
        if self.mux_queue is None:
            self.mux_queue = asyncio.Queue()
        if self.loop is None:
            try:
                self.loop = asyncio.get_running_loop()
            except RuntimeError:
                self.loop = None
        if self.ert_flush_lock is None:
            self.ert_flush_lock = asyncio.Lock()
        if self.tools_resumed_event is None:
            try:
                self.tools_resumed_event = asyncio.Event()
                self.tools_resumed_event.set()
            except RuntimeError:
                pass
        if self.recovery_event is None:
            try:
                self.recovery_event = asyncio.Event()
            except RuntimeError:
                pass
        if self.ert_response is not None and self._ert_stream_gen <= 0:
            self._ert_stream_gen = 1
        if self.decoder is not None:
            self.decoder.ert_stream_gen = self._ert_stream_gen

    def _retire_pending_tool_call(
        self,
        tc_id: str,
        *,
        reason: str,
        terminal_status: str = "REPORTED",
        settle_relay: bool = False,
    ) -> bool:
        """Atomically retire one pending tool call from decoder pending list, delivered set, mux_queue, and ledger."""
        tid = str(tc_id or "").strip()
        if not tid:
            return False
        changed = False
        dec = self.decoder
        tool_name = ""
        tc_source = ""
        wire_id = ""
        if dec is not None:
            before_len = len(dec.pending_tool_calls)
            remaining: list[dict[str, Any]] = []
            for tc in dec.pending_tool_calls:
                if isinstance(tc, dict) and str(tc.get("id") or "").strip() == tid:
                    tool_name = str(tc.get("name") or tool_name)
                    tc_source = str(tc.get("_source") or tc_source)
                    wire_id = str(tc.get("wire_call_id") or wire_id)
                    continue
                remaining.append(tc)
            if len(remaining) != before_len:
                changed = True
                for idx_r, tc_r in enumerate(remaining):
                    if isinstance(tc_r, dict):
                        tc_r["index"] = idx_r
                dec.pending_tool_calls = remaining
            delivered_ids = getattr(dec, "delivered_tool_call_ids", None)
            if isinstance(delivered_ids, set) and tid in delivered_ids:
                delivered_ids.discard(tid)
                changed = True
        if self.mux_queue is not None:
            retained_q: list[tuple[str, Any]] = []
            while not self.mux_queue.empty():
                try:
                    q_k, q_v = self.mux_queue.get_nowait()
                except asyncio.QueueEmpty:
                    break
                if q_k == "ert_chunks" and isinstance(q_v, list):
                    filtered_chunks: list[dict[str, Any]] = []
                    for c_d in q_v:
                        if not isinstance(c_d, dict):
                            filtered_chunks.append(c_d)
                            continue
                        choices = c_d.get("choices") or []
                        has_tc = any(
                            (ch.get("delta") or {}).get("tool_calls")
                            for ch in choices
                            if isinstance(ch, dict)
                        )
                        if not has_tc:
                            filtered_chunks.append(c_d)
                            continue
                        new_choices: list[dict[str, Any]] = []
                        kept_any_tc = False
                        for ch in choices:
                            if not isinstance(ch, dict):
                                continue
                            delta = ch.get("delta") or {}
                            tcs = delta.get("tool_calls")
                            if not isinstance(tcs, list):
                                new_choices.append(ch)
                                continue
                            kept_tcs = [
                                tc_item
                                for tc_item in tcs
                                if str(
                                    (
                                        tc_item.get("id")
                                        if isinstance(tc_item, dict)
                                        else ""
                                    )
                                    or ""
                                ).strip()
                                != tid
                            ]
                            if len(kept_tcs) != len(tcs):
                                changed = True
                            if kept_tcs:
                                kept_any_tc = True
                                ch_copy = dict(ch)
                                delta_copy = dict(delta)
                                delta_copy["tool_calls"] = kept_tcs
                                ch_copy["delta"] = delta_copy
                                new_choices.append(ch_copy)
                        if kept_any_tc and new_choices:
                            cd_copy = dict(c_d)
                            cd_copy["choices"] = new_choices
                            filtered_chunks.append(cd_copy)
                    q_v = filtered_chunks
                    if not q_v:
                        continue
                retained_q.append((q_k, q_v))
            for r_item in retained_q:
                self.mux_queue.put_nowait(r_item)
        ledger = getattr(self.run, "tool_ledger", None)
        inv = ledger.by_public_id.get(tid) if ledger is not None else None
        if inv is not None:
            if not tool_name:
                tool_name = inv.dsh_tool_name
            if not tc_source:
                tc_source = inv.source
            if not wire_id:
                wire_id = inv.wire_call_id
            if inv.status in ("DISPATCHED", "BACKGROUNDED"):
                inv.status = terminal_status
                inv.retired_reason = str(reason or "").strip()
        if settle_relay and (
            tc_source == "relay" or (inv is not None and inv.source == "relay")
        ):
            relay_job_id = ""
            if inv is not None:
                if isinstance(inv.relay_carrier_ctx, dict):
                    relay_job_id = str(
                        inv.relay_carrier_ctx.get("job_id") or ""
                    ).strip()
                if not relay_job_id and isinstance(inv.relay_ctx, dict):
                    relay_job_id = str(inv.relay_ctx.get("job_id") or "").strip()
                inv.relay_carrier_ctx = {}
            if not relay_job_id:
                relay_job_id = tid
            _m_ve_gemini_robin_relay_client._relay_settle(
                relay_job_id,
                {
                    "status": "error",
                    "error": f"Tool call was {reason} before it produced a result.",
                },
                is_error=True,
            )
        if changed or inv is not None:
            _m_ve_gemini_common_flight_recorder._emit_tool_call_event(
                self.session_id,
                phase="retired",
                run=self.run,
                decoder=dec,
                public_tool_call_id=tid,
                wire_call_id=wire_id,
                command_id=inv.bg_command_id if inv is not None else "",
                tool_name=tool_name,
                source=tc_source,
                wait_owner=(
                    "CLIENT_ABORT_OR_DISCONNECT"
                    if "abort" in reason or "cancel" in reason
                    else "LOCAL_CONTINUATION_RECONCILE"
                ),
                outcome=reason,
            )
        return changed

    def _effective_pq_recovery_budget(self) -> float:
        return self.budget_policy.effective_pq_recovery_budget(
            self._pq_recovery_budget_seconds,
            fallback=_m_ve_core_config.GEMINI_PQ_RECOVERY_BUDGET_SECONDS,
        )

    def _effective_waiting_tools_probe_interval(self) -> float:
        return self.budget_policy.effective_waiting_tools_probe_interval(
            self._pq_waiting_tools_probe_seconds,
            fallback=_m_ve_core_config.GEMINI_PQ_WAITING_TOOLS_PROBE_SECONDS,
        )

    def _effective_waiting_tools_total_budget(self) -> float:
        return self.budget_policy.effective_waiting_tools_total_budget(
            self._pq_waiting_tools_total_seconds,
            fallback=_m_ve_core_config.GEMINI_PQ_WAITING_TOOLS_TOTAL_SECONDS,
        )

    def _effective_non_watchdog_idle_cap(self) -> float:
        if self._non_watchdog_idle_timeout_seconds is not None:
            return self.budget_policy.effective_non_watchdog_idle_cap(
                self._non_watchdog_idle_timeout_seconds,
                fallback=_m_ve_core_config.GEMINI_TOTAL_TIMEOUT_SECONDS,
            )
        return max(
            1.0,
            self.budget_policy.effective_non_watchdog_idle_cap(
                None,
                fallback=_m_ve_core_config.GEMINI_TOTAL_TIMEOUT_SECONDS,
            ),
        )

    def _effective_reconcile_timeout(self, *, pre_rollover: bool = False) -> float:
        if pre_rollover:
            override = getattr(self, "_pre_rollover_reconcile_timeout_seconds", None)
            if override is not None:
                return self.budget_policy.effective_reconcile_timeout(
                    override,
                    fallback=_m_ve_core_config._ROBIN_PRE_ROLLOVER_RECONCILE_TIMEOUT_SECONDS,
                )
            return self.budget_policy.effective_reconcile_timeout(
                self._reconcile_timeout_seconds,
                fallback=_m_ve_core_config._ROBIN_PRE_ROLLOVER_RECONCILE_TIMEOUT_SECONDS,
            )
        return self.budget_policy.effective_reconcile_timeout(
            self._reconcile_timeout_seconds,
            fallback=_m_ve_core_config._ROBIN_RECONCILE_TIMEOUT_SECONDS,
        )

    def _effective_pq_resume_timeout(self) -> float:
        return self.budget_policy.effective_pq_resume_timeout(
            self._pq_resume_timeout_seconds,
            fallback=_m_ve_core_config._ROBIN_PQ_RESUME_TIMEOUT_SECONDS,
        )

    def _effective_ert_io_timeout(self) -> float:
        return self.budget_policy.effective_ert_io_timeout(
            self._ert_io_timeout_seconds,
            fallback=_m_ve_core_config._ROBIN_ERT_IO_TIMEOUT_SECONDS,
        )

    def _build_pq_run_context(
        self,
        *,
        attempt: int = 0,
        elapsed_recovery_s: float = 0.0,
        max_attempts: int | None = None,
    ) -> _m_ve_gemini_robin_pq_recovery._RobinPqRunContext:
        eff_max_attempts = (
            _m_ve_core_config.GEMINI_PQ_RECOVERY_MAX_ATTEMPTS
            if max_attempts is None
            else int(max_attempts)
        )
        has_remote_id = bool(
            (self.decoder.conversation_id or self.run.conversation_id)
            and (self.decoder.request_id or self.run.request_id)
        )
        has_committed_answer = bool(
            (self.run.answer_projector.committed_text or "").strip()
        )
        has_pending_tools = bool(
            self.run.execution_state == "WAITING_TOOLS"
            or self.decoder.pending_tool_calls
            or self.pending_tool_calls
        )
        ert_complete = bool(
            getattr(self.decoder, "ert_session_complete", False)
            or self.run.ert_transport_state == "ENDED"
        )
        if not has_remote_id:
            phase: Literal[
                "PRE_IDENTITY",
                "RUNNING_NO_ANSWER",
                "WAITING_TOOLS",
                "PARTIAL_ANSWER",
                "MAYBE_TERMINAL",
            ] = "PRE_IDENTITY"
        elif has_pending_tools:
            phase = "WAITING_TOOLS"
        elif self.resume_turn_already_finished or (
            ert_complete and not self.awaiting_post_tool_progress
        ):
            phase = "MAYBE_TERMINAL"
        elif has_committed_answer:
            phase = "PARTIAL_ANSWER"
        else:
            phase = "RUNNING_NO_ANSWER"
        return _m_ve_gemini_robin_pq_recovery._RobinPqRunContext(
            is_cancelled=(self.run.cancellation_state != "NONE"),
            has_remote_identity=has_remote_id,
            run_phase=phase,
            has_committed_answer=has_committed_answer,
            has_pending_tools=has_pending_tools,
            ert_session_complete=ert_complete,
            is_h2_resumable=isinstance(
                self.response,
                (
                    _m_ve_gemini_robin_h2_mux._RobinHTTP2Response,
                    _m_ve_gemini_robin_h2_mux._RobinMuxResponse,
                ),
            ),
            attempt=attempt,
            elapsed_recovery_s=elapsed_recovery_s,
            max_attempts=eff_max_attempts,
            budget_s=self._effective_pq_recovery_budget(),
            reconcile_timeout_s=self._effective_reconcile_timeout(pre_rollover=True),
            terminal_reconcile_timeout_s=self._effective_reconcile_timeout(
                pre_rollover=False
            ),
            resume_timeout_s=self._effective_pq_resume_timeout(),
            backoff_base_s=max(
                0.0,
                float(
                    self._pq_recovery_backoff_base_seconds
                    if self._pq_recovery_backoff_base_seconds is not None
                    else _m_ve_core_config._ROBIN_PQ_RECOVERY_BACKOFF_BASE_SECONDS
                ),
            ),
        )

    def _log_pq_recovery_decision(
        self,
        fault: _m_ve_gemini_robin_pq_recovery._RobinPqFault,
        ctx: _m_ve_gemini_robin_pq_recovery._RobinPqRunContext,
        plan: _m_ve_gemini_robin_pq_recovery._RobinPqRecoveryPlan,
        *,
        outcome: str,
        reconcile_ms: float = 0.0,
    ) -> None:
        eff_budget_s = (
            ctx.budget_s
            if ctx.budget_s is not None
            else self._effective_pq_recovery_budget()
        )
        budget_rem = max(0.0, float(eff_budget_s) - float(ctx.elapsed_recovery_s))
        _m_ve_gemini_common_flight_recorder._gemini_debug_log_event(
            self.session_id,
            "pq_recovery_decision",
            {
                "run_id": self.run.run_id,
                "conversation_id": self.decoder.conversation_id
                or self.run.conversation_id,
                "request_id": self.decoder.request_id or self.run.request_id,
                "fault_kind": fault.kind,
                "rule_id": fault.rule_id,
                "run_phase": ctx.run_phase,
                "action": plan.action,
                "attempt": ctx.attempt,
                "reason": plan.reason_code,
                "budget_remaining_s": round(budget_rem, 3),
                "reconcile_ms": round(float(reconcile_ms), 1),
                "outcome": outcome,
            },
        )

    def request_pq_recovery(
        self, fault: _m_ve_gemini_robin_pq_recovery._RobinPqFault
    ) -> bool:
        """Signal `_pq_driver_loop` to execute bounded recovery; return False if driver is already done."""
        if self.pq_pump_task is None or self.pq_pump_task.done():
            self.pending_recovery_fault = fault
            self.pending_recovery_epoch = self.recovery_epoch
            return False
        self.pending_recovery_fault = fault
        self.pending_recovery_epoch = self.recovery_epoch
        if self.recovery_event is None:
            self.recovery_event = asyncio.Event()
        self.recovery_event.set()
        return True

    def _finalize_parked_or_terminal_from_driver(
        self, *, outcome: Literal["SUCCEEDED", "FAILED"], reason: str
    ) -> None:
        """Two-phase terminal closure from driver: release blockers now, keep parked buffer if TOOL_HANDOFF."""
        self._relay_cancel_pending(reason=reason)
        _m_ve_gemini_robin_relay_client._relay_clear_active_run(self.run)
        rem_ids = [
            str(tc.get("id") or "").strip()
            for tc in list(self.decoder.pending_tool_calls)
            if isinstance(tc, dict) and str(tc.get("id") or "").strip()
        ]
        for rem_id in rem_ids:
            self._retire_pending_tool_call(
                rem_id, reason=reason, terminal_status="REPORTED"
            )
        self.decoder.pending_tool_calls.clear()
        self.decoder.delivered_tool_call_ids.clear()
        self.decoder.finish_reason = None
        if outcome == "SUCCEEDED":
            self.decoder.is_completed = True
            self.decoder.eod = True
        self.run.execution_state = "TERMINAL"
        self.run.outcome_state = outcome
        self.run.finalization_state = "CLOSED"
        if self.run.attachment_state != "TOOL_HANDOFF":
            self.run.attachment_state = "CLOSED"
        reason_lc = str(reason or "").lower()
        if outcome != "FAILED":
            term_owner = "ROBIN_AFTER_TOOL_RESULT_OR_TRANSPORT"
        elif any(k in reason_lc for k in ("cancel", "abort", "disconnect", "client")):
            term_owner = "CLIENT_ABORT_OR_DISCONNECT"
        elif any(k in reason_lc for k in ("timeout", "silence", "idle", "stalled")):
            term_owner = "ROBIN_AFTER_TOOL_RESULT_OR_TRANSPORT"
        elif any(
            k in reason_lc
            for k in (
                "error",
                "grpc",
                "rst",
                "eof",
                "desync",
                "fail",
                "exception",
                "500",
                "502",
                "503",
            )
        ):
            term_owner = "ROBIN_EXPLICIT_ERROR"
        else:
            term_owner = "UNKNOWN"
        _m_ve_gemini_common_flight_recorder._emit_tool_call_event(
            self.session_id,
            phase="terminal_cleanup",
            run=self.run,
            decoder=self.decoder,
            wait_owner=term_owner,
            outcome=f"{outcome}:{reason}",
        )
        _m_ve_gemini_common_store.get_dsh_store().save_run(self.run)
        cur_task = None
        try:
            cur_task = asyncio.current_task()
        except RuntimeError:
            cur_task = None
        for bg_task in (self.ert_pump_task, self.presence_task):
            if bg_task is not None and not bg_task.done() and bg_task is not cur_task:
                bg_task.cancel()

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

    async def _ensure_fresh_access_token(
        self,
        *,
        force: bool = False,
        timeout_s: float | None = None,
        err_out: dict[str, object] | None = None,
    ) -> str:
        """Refresh `self.access_token` when expired, near expiry, or forced after an upstream 401."""
        cred = self.credential
        refresher = self.token_refresher
        if cred is None or refresher is None:
            return self.access_token
        needs_refresh = force
        if not needs_refresh and hasattr(cred, "needs_refresh"):
            try:
                needs_refresh = bool(cred.needs_refresh())
            except Exception:
                needs_refresh = False
        if not needs_refresh and self.access_token:
            return self.access_token
        old_token = self.access_token
        explicit_timeout = timeout_s is not None and float(timeout_s) > 0.0
        if explicit_timeout:
            assert timeout_s is not None
            refresh_timeout = max(0.05, float(timeout_s))
        elif (
            self._token_refresh_timeout_seconds is not None
            and float(self._token_refresh_timeout_seconds) > 0.0
        ):
            refresh_timeout = max(0.05, float(self._token_refresh_timeout_seconds))
        else:
            refresh_timeout = max(
                1.0, float(_m_ve_core_config.GEMINI_CONNECT_TIMEOUT_SECONDS)
            )
        supports_timeout_s = self._callable_supports_kwarg(refresher, "timeout_s")
        wait_timeout = (
            self._token_refresh_wait_timeout(refresh_timeout, outer=False)
            if (explicit_timeout and supports_timeout_s)
            else refresh_timeout
        )
        try:
            if supports_timeout_s:
                coro = refresher(
                    self.http_session,
                    cred,
                    force_refresh=force,
                    timeout_s=refresh_timeout,
                )
            else:
                coro = refresher(self.http_session, cred, force_refresh=force)
            refreshed = await asyncio.wait_for(coro, timeout=wait_timeout)
            if refreshed:
                self.access_token = str(refreshed)
                _m_ve_gemini_robin_auth._robin_migrate_account_caches(
                    old_token, self.access_token, device_id=self.device_id
                )
            elif force:
                self._token_refresh_fail_seq += 1
                if err_out is not None:
                    err_out["failed"] = True
        except asyncio.TimeoutError:
            self._token_refresh_fail_seq += 1
            if err_out is not None:
                err_out["failed"] = True
            if explicit_timeout:
                _llm_log.debug(
                    "Robin actor access_token refresh timed out (run=%s force=%s budget=%.2fs)",
                    self.run.run_id,
                    force,
                    refresh_timeout,
                )
                raise
            _llm_log.warning(
                "Robin actor access_token refresh failed (run=%s force=%s): timed out after %.2fs",
                self.run.run_id,
                force,
                refresh_timeout,
            )
        except Exception as exc:
            self._token_refresh_fail_seq += 1
            if err_out is not None:
                err_out["failed"] = True
            if explicit_timeout:
                _llm_log.debug(
                    "Robin actor access_token refresh failed (run=%s force=%s): %s",
                    self.run.run_id,
                    force,
                    exc,
                )
            else:
                _llm_log.warning(
                    "Robin actor access_token refresh failed (run=%s force=%s): %s",
                    self.run.run_id,
                    force,
                    exc,
                )
        return self.access_token

    @classmethod
    def _token_refresh_wait_timeout(cls, budget_s: float, *, outer: bool) -> float:
        if outer:
            grace = min(
                float(_m_ve_core_config._ROBIN_TOKEN_REFRESH_OUTER_GRACE_MAX_S),
                budget_s
                * float(_m_ve_core_config._ROBIN_TOKEN_REFRESH_OUTER_GRACE_RATIO),
            )
        else:
            grace = min(
                float(_m_ve_core_config._ROBIN_TOKEN_REFRESH_INNER_GRACE_MAX_S),
                budget_s
                * float(_m_ve_core_config._ROBIN_TOKEN_REFRESH_INNER_GRACE_RATIO),
            )
        return budget_s + grace

    def _compute_rollover_refresh_budget(
        self, eff_timeout: float, rem: float, *, has_fallback_token: bool
    ) -> float:
        connect_cap = float(_m_ve_core_config.GEMINI_CONNECT_TIMEOUT_SECONDS)
        min_budget = float(_m_ve_core_config._ROBIN_ROLLOVER_MIN_BUDGET_S)
        if has_fallback_token:
            return min(
                rem,
                max(
                    min_budget,
                    min(
                        eff_timeout
                        * float(
                            _m_ve_core_config._ROBIN_ROLLOVER_DEGRADABLE_REFRESH_RATIO
                        ),
                        connect_cap,
                    ),
                ),
            )
        open_reserve = min(
            rem * float(_m_ve_core_config._ROBIN_ROLLOVER_OPEN_RESERVE_RATIO),
            connect_cap,
        )
        return max(min_budget, rem - open_reserve)

    def _is_open_budget_starved(
        self, eff_timeout: float, open_timeout_s: float
    ) -> bool:
        connect_cap = float(_m_ve_core_config.GEMINI_CONNECT_TIMEOUT_SECONDS)
        return open_timeout_s < min(
            eff_timeout * float(_m_ve_core_config._ROBIN_ROLLOVER_OPEN_STARVED_RATIO),
            connect_cap,
        )

    def _record_pq_close_diagnostics(
        self, reason: str, *, seg_start_states: int | None = None
    ) -> dict[str, Any]:
        """Record gRPC trailers, RST_STREAM error code, and data-frame idle interval before PQ rollover/reconnect."""
        headers = getattr(self.response, "headers", None) or {}
        grpc_status = str(headers.get("grpc-status") or "")
        grpc_message = urllib.parse.unquote(str(headers.get("grpc-message") or ""))
        reset_error_code = getattr(self.response, "reset_error_code", None)
        last_data = float(getattr(self.response, "last_data_monotonic", 0.0) or 0.0)
        now_mono = time.monotonic()
        since_last_data_ms = (
            round((now_mono - last_data) * 1000.0, 1) if last_data > 0.0 else None
        )
        stream_elapsed_ms = round((now_mono - self.pq_opened_monotonic) * 1000.0, 1)
        cur_states = len(self.run.state_tape.entries)
        seg_new_states = (
            max(0, cur_states - int(seg_start_states))
            if seg_start_states is not None
            else cur_states
        )
        owed_tool_responses = len(
            getattr(self.decoder, "pending_ert_outbound_frames", None) or []
        ) + (1 if self.awaiting_post_tool_progress else 0)
        diag = {
            "reason": reason,
            "grpc_status": grpc_status,
            "grpc_message": grpc_message,
            "reset_error_code": reset_error_code,
            "since_last_data_ms": since_last_data_ms,
            "stream_elapsed_ms": stream_elapsed_ms,
            "seg_new_states": seg_new_states,
            "owed_tool_responses": owed_tool_responses,
            # Classifies an unplanned close: `eod` without completion means the server
            # ended the segment itself (e.g. an unanswered tool call), while no eod at
            # all means a plain transport-level EOF.
            "last_frame_eod": bool(getattr(self.decoder, "last_frame_eod", False)),
            "last_frame_completed": bool(
                getattr(self.decoder, "last_frame_completed", False)
            ),
            "pending_tool_calls": len(self.decoder._ert_pending_tool_calls()),
            "relay_pending_tool_calls": len(self.decoder._relay_pending_tool_calls()),
        }
        self.last_pq_close_diag = diag
        _m_ve_gemini_common_flight_recorder._gemini_debug_log_event(
            self.session_id,
            "pq_stream_closed",
            {
                "run_id": self.run.run_id,
                "conversation_id": self.decoder.conversation_id,
                "request_id": self.decoder.request_id,
                **diag,
            },
        )
        return diag

    async def flush_pending_ert_outbound(self) -> None:
        """Send any queued ERT responses on the ERT stream with lock serialization, retry, and `ert_outbound` logging."""
        if self.ert_flush_lock is None:
            self.ert_flush_lock = asyncio.Lock()
        async with self.ert_flush_lock:
            while (
                self.decoder.pending_ert_outbound_frames and not self._is_ert_closing()
            ):
                frame_to_send = self.decoder.pending_ert_outbound_frames[0]
                sent_ok = False
                timed_out = False
                last_err = ""
                avoid_mux: object | None = None
                t0 = time.monotonic()
                for attempt in range(2):
                    if self._is_ert_closing():
                        sent_ok = False
                        last_err = last_err or "ert_closing_cancelled"
                        break
                    ert_unusable = not self._is_ert_response_alive(self.ert_response)
                    if (ert_unusable or attempt > 0) and self.decoder.conversation_id:
                        ert_io_timeout = self._effective_ert_io_timeout()
                        try:
                            (
                                ert_resp,
                                ert_iter,
                                open_err_out,
                            ) = await self._ensure_ert_stream_connected(
                                timeout_s=ert_io_timeout,
                                force_reconnect=(attempt > 0),
                                avoid_mux=avoid_mux,
                            )
                        except asyncio.CancelledError:
                            cur_task = asyncio.current_task()
                            if self._is_ert_closing() and (
                                cur_task is None or cur_task.cancelling() == 0
                            ):
                                sent_ok = False
                                last_err = "ert_closing_cancelled"
                                break
                            raise
                        if self._is_ert_closing():
                            sent_ok = False
                            last_err = "ert_closing_cancelled"
                            break
                        if ert_resp is None or ert_iter is None:
                            err_kind = str(open_err_out.get("error_kind") or "")
                            timed_out = bool(open_err_out.get("timed_out")) or (
                                err_kind in ("open_timeout", "get_mux_timeout")
                            )
                            last_err = str(
                                open_err_out.get("detail") or ""
                            ).strip() or (
                                f"ert stream open timed out after {ert_io_timeout:.1f}s"
                                if timed_out
                                else "ert stream open failed"
                            )
                            is_get_mux_timeout = err_kind == "get_mux_timeout" or (
                                open_err_out.get("phase") == "get_mux"
                                and open_err_out.get("attempted_mux") is None
                            )
                            if not is_get_mux_timeout and err_kind in (
                                "open_timeout",
                                "transport_error",
                            ):
                                shared_mux_cur = getattr(self.response, "_mux", None)
                                avoid_mux = (
                                    open_err_out.get("mux")
                                    or open_err_out.get("attempted_mux")
                                    or (
                                        None
                                        if avoid_mux is not None
                                        else shared_mux_cur
                                    )
                                )
                            else:
                                avoid_mux = None
                            continue
                        async with self._get_ert_open_lock():
                            if (
                                self.has_robin_tools
                                and not self._is_ert_closing()
                                and self.ert_iterator is not None
                                and (
                                    self.ert_pump_task is None
                                    or self.ert_pump_task.done()
                                )
                            ):
                                self.ert_pump_task = asyncio.create_task(
                                    self._ert_driver_loop(self.ert_iterator)
                                )
                    if self._is_ert_closing():
                        sent_ok = False
                        last_err = last_err or "ert_closing_cancelled"
                        break
                    if self.ert_response is not None and hasattr(
                        self.ert_response, "send_grpc_frames"
                    ):
                        self._attach_ert_write_guard(self.ert_response)
                        ert_send_timeout = self._effective_ert_io_timeout()
                        _m_ve_gemini_common_flight_recorder._emit_tool_call_event(
                            self.session_id,
                            phase="ert_outbound_start",
                            run=self.run,
                            decoder=self.decoder,
                            source="ert",
                            wait_owner="LOCAL_ERT_TRANSPORT_WRITE",
                            timeout_budget_ms=ert_send_timeout * 1000.0,
                            payload_len=len(frame_to_send),
                        )
                        send_task = asyncio.create_task(
                            self.ert_response.send_grpc_frames(
                                [frame_to_send], end_stream=False
                            )
                        )
                        self._ert_inflight_tasks.add(send_task)
                        send_task.add_done_callback(self._ert_inflight_tasks.discard)
                        try:
                            await asyncio.wait_for(
                                send_task,
                                timeout=ert_send_timeout,
                            )
                            if self._is_ert_closing():
                                sent_ok = False
                                last_err = "ert_closing_cancelled"
                                break
                            sent_ok = True
                            timed_out = False
                            break
                        except asyncio.CancelledError:
                            cur_task = asyncio.current_task()
                            if self._is_ert_closing() and (
                                cur_task is None or cur_task.cancelling() == 0
                            ):
                                sent_ok = False
                                last_err = "ert_closing_cancelled"
                                break
                            raise
                        except asyncio.TimeoutError:
                            timed_out = True
                            last_err = f"ert send_grpc_frames timed out after {ert_send_timeout:.1f}s"
                            avoid_mux = getattr(self.ert_response, "_mux", None)
                        except Exception as exc:
                            timed_out = False
                            last_err = str(exc)
                            avoid_mux = getattr(self.ert_response, "_mux", None)
                        if self._is_ert_closing():
                            sent_ok = False
                            last_err = last_err or "ert_closing_cancelled"
                            break
                    elif self.ert_response is not None:
                        timed_out = False
                        last_err = f"transport {type(self.ert_response).__name__} cannot push frames after connect"
                        break
                    else:
                        if not last_err:
                            timed_out = False
                            last_err = "ert_response is None"
                elapsed_ms = round((time.monotonic() - t0) * 1000.0, 1)
                notice_meta = self._ert_frame_notice_meta.get(id(frame_to_send))
                frame_wire_call_ids = list(
                    self._ert_frame_wire_call_ids.get(id(frame_to_send), ())
                )
                ert_out_payload: dict[str, object] = {
                    "run_id": self.run.run_id,
                    "conversation_id": self.decoder.conversation_id,
                    "ert_stream_gen": self._ert_stream_gen,
                    "len": len(frame_to_send),
                    "ok": sent_ok,
                    "ms": elapsed_ms,
                    "error": last_err if not sent_ok else "",
                }
                if frame_wire_call_ids:
                    ert_out_payload["wire_call_ids"] = frame_wire_call_ids
                if notice_meta is not None:
                    ert_out_payload["spliced_notice_len"] = notice_meta[0]
                    ert_out_payload["spliced_notice_preview"] = notice_meta[1]
                _m_ve_gemini_common_flight_recorder._gemini_debug_log_event(
                    self.session_id,
                    "ert_outbound",
                    ert_out_payload,
                )
                _m_ve_gemini_common_flight_recorder._emit_tool_call_event(
                    self.session_id,
                    phase="ert_outbound_done",
                    run=self.run,
                    decoder=self.decoder,
                    source="ert",
                    wait_owner=(
                        "ROBIN_AFTER_TOOL_RESULT_OR_TRANSPORT"
                        if sent_ok
                        else (
                            "LOCAL_ERT_TRANSPORT_WRITE"
                            if timed_out
                            else "ROBIN_EXPLICIT_ERROR"
                        )
                    ),
                    elapsed_ms=elapsed_ms,
                    outcome="ok" if sent_ok else "send_failed",
                    error_class=(
                        ""
                        if sent_ok
                        else (
                            "ert_outbound_timeout"
                            if timed_out
                            else "ert_outbound_error"
                        )
                    ),
                    payload_len=len(frame_to_send),
                    extra={
                        "ert_stream_gen": self._ert_stream_gen,
                        "wire_call_ids": frame_wire_call_ids,
                    },
                )
                if sent_ok:
                    self.last_ert_outbound_monotonic = time.monotonic()
                    if (
                        self.decoder.pending_ert_outbound_frames
                        and self.decoder.pending_ert_outbound_frames[0] is frame_to_send
                    ):
                        self.decoder.pending_ert_outbound_frames.pop(0)
                        self._ert_frame_notice_meta.pop(id(frame_to_send), None)
                        self._ert_frame_wire_call_ids.pop(id(frame_to_send), None)
                else:
                    _llm_log.warning(
                        "ERT outbound frame send failed (re-queued, len=%d): %s",
                        len(frame_to_send),
                        last_err,
                    )
                    break

    def _queue_spliced_notice(self, notice: str) -> None:
        n_s = notice.strip()
        if n_s and n_s not in self.run.pending_spliced_user_notices:
            self.run.pending_spliced_user_notices.append(n_s)

    def _take_spliced_notice(self, notice: str) -> tuple[str, list[str]]:
        consumed_pending = list(self.run.pending_spliced_user_notices)
        parts: list[str] = []
        for p in (*consumed_pending, notice):
            p_s = p.strip()
            if p_s and p_s not in parts:
                parts.append(p_s)
        self.run.pending_spliced_user_notices.clear()
        return "\n\n".join(parts), consumed_pending

    @staticmethod
    def _record_frame_notice_meta(
        rec: _m_ve_gemini_robin_tool_ledger._RobinToolOutputReconcile,
        frame_idx: int,
        notice_text: str,
    ) -> None:
        if notice_text:
            collapsed = " ".join(notice_text.split())
            rec.frame_notice_meta_by_idx[frame_idx] = (
                len(notice_text),
                collapsed[:80],
            )

    @staticmethod
    def _is_delivered_tc(tc_obj: dict[str, object], delivered_ids: set[str]) -> bool:
        tid_chk = str(tc_obj.get("id") or "").strip()
        state_chk = str(tc_obj.get("_delivery_state") or "")
        if state_chk == "DELIVERED_TO_DSH":
            return True
        if state_chk == "STAGED_FOR_DSH":
            return bool(tid_chk and tid_chk in delivered_ids)
        return bool(tid_chk and tid_chk in delivered_ids)

    def _reconcile_stale_edit_retry(
        self,
        state: _RobinRunActor._ReconcileDshState,
        tc_id: str,
        spliced_notice: str,
        inv: _m_ve_gemini_robin_tool_ledger._RobinToolInvocation,
        is_relay: bool,
    ) -> bool:
        ledger = state.ledger
        if ledger is None:
            return False
        target_file_path = str(
            inv.adapted_args.get("file_path") or inv.adapted_args.get("path") or ""
        ).strip()
        can_reread = bool(target_file_path) and (
            not ledger.local_tool_names or "read" in ledger.local_tool_names
        )
        if not can_reread:
            return False
        rec = state.rec
        self._queue_spliced_notice(spliced_notice)
        if tc_id:
            state.reconciled_ids.add(tc_id)
        inv.stale_retry_count += 1
        inv.dispatched_monotonic = time.monotonic()
        synth_read_id = f"call_reread_{uuid.uuid4().hex[:12]}"
        read_args = {
            "file_path": target_file_path,
            "offset": 1,
            "limit": 1,
        }
        read_idx = len(rec.synth_pending_calls)
        rec.synth_pending_calls.append(
            {
                "index": read_idx,
                "id": synth_read_id,
                "name": "read",
                "_source": inv.source,
                "_delivery_state": "STAGED_FOR_DSH",
                "_delivered_monotonic": 0.0,
                "_replay_count": 0,
                "args": read_args,
                "_synth_absorb_only": True,
            }
        )
        rec.synth_tool_deltas.append(
            {
                "index": read_idx,
                "id": synth_read_id,
                "type": "function",
                "function": {
                    "name": "read",
                    "arguments": json.dumps(read_args, ensure_ascii=False),
                },
            }
        )
        synth_edit_id = f"call_reedit_{uuid.uuid4().hex[:12]}"
        ledger.by_public_id[synth_edit_id] = inv
        inv.public_tool_call_id = synth_edit_id
        edit_args = dict(inv.adapted_args)
        edit_idx = len(rec.synth_pending_calls)
        rec.synth_pending_calls.append(
            {
                "index": edit_idx,
                "id": synth_edit_id,
                "wire_call_id": inv.wire_call_id,
                "wire_call_id_present": inv.wire_call_id_present,
                "orig_id": inv.wire_call_id,
                "name": inv.dsh_tool_name,
                "_orig_call_name": inv.orig_call_name,
                "_orig_args": inv.orig_args,
                "_mcp_server": inv.mcp_server,
                "_mcp_tool": inv.mcp_tool,
                "_source": inv.source,
                "_delivery_state": "STAGED_FOR_DSH",
                "_delivered_monotonic": 0.0,
                "_replay_count": 0,
                "args": edit_args,
            }
        )
        rec.synth_tool_deltas.append(
            {
                "index": edit_idx,
                "id": synth_edit_id,
                "type": "function",
                "function": {
                    "name": inv.dsh_tool_name,
                    "arguments": json.dumps(edit_args, ensure_ascii=False),
                },
            }
        )
        if is_relay:
            rec.relay_touched = True
        else:
            rec.ert_touched = True
        return True

    def _reconcile_bg_still_running_output(
        self,
        state: _RobinRunActor._ReconcileDshState,
        tc_id: str,
        spliced_notice: str,
        out_str: str,
        inv: _m_ve_gemini_robin_tool_ledger._RobinToolInvocation,
        bg_state_inv: _m_ve_gemini_robin_tool_ledger._RobinToolInvocation,
        is_relay: bool,
    ) -> None:
        ledger = state.ledger
        assert ledger is not None
        rec = state.rec
        if tc_id:
            state.reconciled_ids.add(tc_id)
        prev_status = inv.status
        prev_result_str = bg_state_inv.result_str
        cleaned_out = re.sub(
            r"\n?\[still running after\b[^\n]*\]\n?(?:The command keeps running in the background\.?)?",
            "",
            out_str,
            flags=re.IGNORECASE,
        ).strip()
        bg_state_inv.result_str = (
            _m_ve_gemini_robin_tool_ledger._robin_merge_incremental_tool_output(
                prev_result_str, cleaned_out
            )
            or out_str
        )
        if inv.carrier_call_name:
            effective_notice, consumed_pending = self._take_spliced_notice(
                spliced_notice
            )
            running_extra = (
                (
                    "Command is still running in the background. Use command_status with this "
                    "command_id to check progress.\n\n--- [Harness Notice] ---\n"
                    f"{effective_notice}"
                )
                if effective_notice
                else ""
            )
            if is_relay:
                running_dict = ledger._build_command_status_result_dict(
                    bg_state_inv,
                    call_name=inv.carrier_call_name,
                    mcp_tool_name=inv.carrier_mcp_tool,
                    max_output_chars=inv.carrier_output_char_count,
                    extra_message=running_extra,
                    done=False,
                )
                if tc_id:
                    _m_ve_gemini_common_store._robin_record_sent_tool_tokens(
                        tc_id,
                        _m_ve_gemini_common_store._robin_estimate_ert_tool_output_tokens(
                            json.dumps(running_dict, ensure_ascii=False),
                            inv.dsh_tool_name,
                        ),
                    )
                rec.relay_deliveries.append(
                    _m_ve_gemini_robin_tool_ledger._RobinRelayDelivery(
                        inv=inv,
                        result_dict=running_dict,
                        carrier=True,
                    )
                )
                inv.carrier_call_name = ""
                inv.carrier_mcp_tool = ""
                inv.carrier_call_id = ""
                inv.carrier_dispatched_monotonic = 0.0
                inv.carrier_wait_duration_seconds = 0.0
                if inv.bg_parent_inv is not None:
                    inv.status = "REPORTED"
                    inv.bg_done_delivered = True
                rec.relay_touched = True
            else:
                running_frame = ledger._build_command_status_frame(
                    bg_state_inv,
                    call_id=inv.carrier_call_id,
                    call_id_present=inv.carrier_call_id_present,
                    call_name=inv.carrier_call_name,
                    mcp_tool_name=inv.carrier_mcp_tool,
                    max_output_chars=inv.carrier_output_char_count,
                    extra_message=running_extra,
                    done=False,
                )
                inv.carrier_call_name = ""
                inv.carrier_mcp_tool = ""
                inv.carrier_call_id = ""
                inv.carrier_dispatched_monotonic = 0.0
                inv.carrier_wait_duration_seconds = 0.0
                if inv.bg_parent_inv is not None:
                    inv.status = "REPORTED"
                    inv.bg_done_delivered = True
                rec.frames.append(running_frame)
                rec.frame_records.append(
                    (
                        tc_id,
                        inv,
                        prev_status,
                        prev_result_str,
                        running_frame,
                    )
                )
                self._record_frame_notice_meta(
                    rec, len(rec.frame_records) - 1, effective_notice
                )
                if consumed_pending:
                    rec.consumed_spliced_notices_by_frame_idx[
                        len(rec.frame_records) - 1
                    ] = consumed_pending
                rec.ert_touched = True
        elif inv.status == "DISPATCHED":
            inv.status = "BACKGROUNDED"
            effective_notice, consumed_pending = self._take_spliced_notice(
                spliced_notice
            )
            handoff_extra = (
                f"--- [Harness Notice] ---\n{effective_notice}"
                if effective_notice
                else ""
            )
            if is_relay:
                handoff_dict = ledger._build_background_handoff_dict(
                    inv, extra_message=handoff_extra
                )
                if tc_id:
                    _m_ve_gemini_common_store._robin_record_sent_tool_tokens(
                        tc_id,
                        _m_ve_gemini_common_store._robin_estimate_ert_tool_output_tokens(
                            json.dumps(handoff_dict, ensure_ascii=False),
                            inv.dsh_tool_name,
                        ),
                    )
                rec.relay_deliveries.append(
                    _m_ve_gemini_robin_tool_ledger._RobinRelayDelivery(
                        inv=inv,
                        result_dict=handoff_dict,
                    )
                )
                rec.relay_touched = True
            else:
                bg_frame = ledger._build_background_handoff_frame(
                    inv, extra_message=handoff_extra
                )
                inv.background_response_frame = bg_frame
                rec.frames.append(bg_frame)
                rec.frame_records.append(
                    (tc_id, inv, prev_status, prev_result_str, bg_frame)
                )
                self._record_frame_notice_meta(
                    rec, len(rec.frame_records) - 1, effective_notice
                )
                if consumed_pending:
                    rec.consumed_spliced_notices_by_frame_idx[
                        len(rec.frame_records) - 1
                    ] = consumed_pending
                rec.ert_touched = True
        else:
            self._queue_spliced_notice(spliced_notice)
            rec.absorbed_bg = True
            if is_relay:
                rec.relay_touched = True
            else:
                rec.ert_absorbed_bg = True
                rec.ert_touched = True

    def _reconcile_bg_completed_output(
        self,
        state: _RobinRunActor._ReconcileDshState,
        tc_id: str,
        spliced_notice: str,
        out_str: str,
        inv: _m_ve_gemini_robin_tool_ledger._RobinToolInvocation,
        is_relay: bool,
    ) -> None:
        rec = state.rec
        ledger = state.ledger
        if tc_id:
            state.reconciled_ids.add(tc_id)
        rec.absorbed_bg = True
        if is_relay:
            rec.relay_touched = True
        else:
            rec.ert_absorbed_bg = True
            rec.ert_touched = True
        bg_state_inv = inv.bg_parent_inv if inv.bg_parent_inv is not None else inv
        prev_status = inv.status
        prev_result_str = bg_state_inv.result_str
        merged_out = (
            _m_ve_gemini_robin_tool_ledger._robin_merge_incremental_tool_output(
                prev_result_str, out_str
            )
        )
        effective_notice, consumed_pending = self._take_spliced_notice(spliced_notice)
        if effective_notice:
            notice_block = f"--- [Harness Notice] ---\n{effective_notice}"
            merged_out = (
                f"{merged_out}\n\n{notice_block}" if merged_out else notice_block
            )
        bg_state_inv.result_str = merged_out
        if inv is not bg_state_inv:
            inv.result_str = merged_out
        if inv.carrier_call_name and ledger is not None:
            if is_relay:
                done_dict = ledger._build_command_status_result_dict(
                    bg_state_inv,
                    call_name=inv.carrier_call_name,
                    mcp_tool_name=inv.carrier_mcp_tool,
                    max_output_chars=inv.carrier_output_char_count,
                    done=True,
                )
                if tc_id:
                    _m_ve_gemini_common_store._robin_record_sent_tool_tokens(
                        tc_id,
                        _m_ve_gemini_common_store._robin_estimate_ert_tool_output_tokens(
                            json.dumps(done_dict, ensure_ascii=False),
                            inv.dsh_tool_name,
                        ),
                    )
                rec.relay_deliveries.append(
                    _m_ve_gemini_robin_tool_ledger._RobinRelayDelivery(
                        inv=inv,
                        result_dict=done_dict,
                        is_error=_m_ve_gemini_common_models._dsh_is_tool_error(
                            bg_state_inv.result_str
                        ),
                        carrier=True,
                    )
                )
                bg_state_inv.bg_done_delivered = True
                inv.bg_done_delivered = True
                inv.carrier_call_name = ""
                inv.carrier_mcp_tool = ""
                inv.carrier_call_id = ""
                inv.carrier_dispatched_monotonic = 0.0
                inv.carrier_wait_duration_seconds = 0.0
            else:
                done_frame = ledger._build_command_status_frame(
                    bg_state_inv,
                    call_id=inv.carrier_call_id,
                    call_id_present=inv.carrier_call_id_present,
                    call_name=inv.carrier_call_name,
                    mcp_tool_name=inv.carrier_mcp_tool,
                    max_output_chars=inv.carrier_output_char_count,
                    done=True,
                )
                bg_state_inv.last_response_frame = done_frame
                inv.last_response_frame = done_frame
                bg_state_inv.bg_done_delivered = True
                inv.bg_done_delivered = True
                inv.carrier_call_name = ""
                inv.carrier_mcp_tool = ""
                inv.carrier_call_id = ""
                inv.carrier_dispatched_monotonic = 0.0
                inv.carrier_wait_duration_seconds = 0.0
                rec.frames.append(done_frame)
                rec.frame_records.append(
                    (tc_id, inv, prev_status, prev_result_str, done_frame)
                )
                self._record_frame_notice_meta(
                    rec, len(rec.frame_records) - 1, effective_notice
                )
                if consumed_pending:
                    rec.consumed_spliced_notices_by_frame_idx[
                        len(rec.frame_records) - 1
                    ] = consumed_pending
        inv.status = "REPORTED"
        bg_state_inv.status = "REPORTED"

    def _reconcile_regular_tool_output(
        self,
        state: _RobinRunActor._ReconcileDshState,
        tc_id: str,
        spliced_notice: str,
        out_str: str,
        out_item: dict[str, object],
        inv: _m_ve_gemini_robin_tool_ledger._RobinToolInvocation | None,
        is_relay: bool,
    ) -> None:
        rec = state.rec
        prev_status = inv.status if inv is not None else ""
        prev_result_str = inv.result_str if inv is not None else ""
        effective_notice, consumed_pending = self._take_spliced_notice(spliced_notice)
        if effective_notice != spliced_notice:
            out_item = dict(out_item)
            if effective_notice:
                out_item["_spliced_user_notice"] = effective_notice
            else:
                out_item.pop("_spliced_user_notice", None)
        item_tool_name = (
            inv.dsh_tool_name
            if inv is not None
            else _m_ve_gemini_robin_tool_ledger._robin_strip_tool_prefix(
                out_item.get("_mcp_tool") or out_item.get("name")
            )
        )
        is_wait_item = item_tool_name == "wait_agent"
        wait_item_timed_out = (
            _m_ve_gemini_robin_payload._robin_is_wait_agent_timed_out(
                out_item.get("output")
            )
            if is_wait_item
            else False
        )
        if is_relay:
            assert inv is not None
            projected_dict = _m_ve_gemini_robin_payload._robin_project_tool_result_dict(
                out_item
            )
            if tc_id:
                state.reconciled_ids.add(tc_id)
                _m_ve_gemini_common_store._robin_record_sent_tool_tokens(
                    tc_id,
                    _m_ve_gemini_common_store._robin_estimate_ert_tool_output_tokens(
                        json.dumps(projected_dict, ensure_ascii=False),
                        inv.dsh_tool_name,
                    ),
                )
            inv.result_str = out_str
            if inv.bg_command_id:
                inv.bg_done_delivered = True
            inv.carrier_call_name = ""
            inv.carrier_mcp_tool = ""
            inv.carrier_call_id = ""
            inv.carrier_dispatched_monotonic = 0.0
            inv.carrier_wait_duration_seconds = 0.0
            inv.status = "REPORTED"
            raw_mcp_images = out_item.get("_ve_mcp_images")
            relay_images: list[dict[str, str]] = (
                [
                    {
                        "mime_type": str(img["mime_type"]),
                        "data_b64": str(img["data_b64"]),
                    }
                    for img in raw_mcp_images
                    if isinstance(img, dict)
                    and isinstance(img.get("mime_type"), str)
                    and isinstance(img.get("data_b64"), str)
                ]
                if isinstance(raw_mcp_images, list)
                else []
            )
            rec.relay_deliveries.append(
                _m_ve_gemini_robin_tool_ledger._RobinRelayDelivery(
                    inv=inv,
                    result_dict=projected_dict,
                    is_error=_m_ve_gemini_common_models._dsh_is_tool_error(out_str),
                    images=relay_images,
                )
            )
            state.regular_targets.append(
                (
                    "relay",
                    len(rec.relay_deliveries) - 1,
                    inv,
                    out_item,
                    is_wait_item,
                )
            )
            if is_wait_item:
                state.batch_had_wait_agent = True
                state.relay_had_wait_agent = True
                if wait_item_timed_out:
                    state.batch_wait_agent_timed_out = True
                    state.relay_wait_agent_timed_out = True
            else:
                state.batch_had_other_tool = True
                state.relay_had_other_tool = True
            rec.relay_touched = True
        else:
            item_frames = _m_ve_gemini_robin_payload._robin_build_execute_remote_tools_result_frames(
                [out_item]
            )
            if item_frames:
                if tc_id:
                    state.reconciled_ids.add(tc_id)
                    t_name_est = (
                        inv.dsh_tool_name
                        if inv is not None
                        else str(out_item.get("name") or "")
                    )
                    _m_ve_gemini_common_store._robin_record_sent_tool_tokens(
                        tc_id,
                        _m_ve_gemini_common_store._robin_estimate_ert_tool_output_tokens(
                            out_str, t_name_est
                        ),
                    )
                if inv is not None:
                    inv.result_str = out_str
                    inv.last_response_frame = item_frames[0]
                    if inv.bg_command_id:
                        inv.bg_done_delivered = True
                    inv.carrier_call_name = ""
                    inv.carrier_mcp_tool = ""
                    inv.carrier_call_id = ""
                    inv.carrier_dispatched_monotonic = 0.0
                    inv.carrier_wait_duration_seconds = 0.0
                    inv.status = "REPORTED"
                first_frame_idx = len(rec.frame_records)
                for f_bytes in item_frames:
                    rec.frames.append(f_bytes)
                    rec.frame_records.append(
                        (tc_id, inv, prev_status, prev_result_str, f_bytes)
                    )
                if len(rec.frame_records) > first_frame_idx:
                    self._record_frame_notice_meta(
                        rec, first_frame_idx, effective_notice
                    )
                    if consumed_pending:
                        rec.consumed_spliced_notices_by_frame_idx[first_frame_idx] = (
                            consumed_pending
                        )
                    raw_ert_images = out_item.get("_ve_mcp_images")
                    ert_images: list[dict[str, str]] = (
                        [
                            {
                                "mime_type": str(img["mime_type"]),
                                "data_b64": str(img["data_b64"]),
                            }
                            for img in raw_ert_images
                            if isinstance(img, dict)
                            and isinstance(img.get("mime_type"), str)
                            and isinstance(img.get("data_b64"), str)
                        ]
                        if isinstance(raw_ert_images, list)
                        else []
                    )
                    if ert_images:
                        rec.ert_image_frame_items.append(
                            (first_frame_idx, out_item, ert_images)
                        )
                state.regular_targets.append(
                    (
                        "ert",
                        len(rec.frames) - 1,
                        inv,
                        out_item,
                        is_wait_item,
                    )
                )
                if is_wait_item:
                    state.batch_had_wait_agent = True
                    if wait_item_timed_out:
                        state.batch_wait_agent_timed_out = True
                else:
                    state.batch_had_other_tool = True
                rec.ert_touched = True
            else:
                for n_prev in consumed_pending:
                    self._queue_spliced_notice(n_prev)
                if spliced_notice:
                    self._queue_spliced_notice(spliced_notice)

    def _reconcile_single_dsh_output(
        self,
        state: _RobinRunActor._ReconcileDshState,
        out_item: dict[str, object],
    ) -> None:
        rec = state.rec
        ledger = state.ledger
        tc_id = str(out_item.get("tool_call_id") or out_item.get("id") or "").strip()
        spliced_notice = str(out_item.get("_spliced_user_notice") or "").strip()
        if spliced_notice and (
            self.run.pending_chained_followup_texts
            or self.run.pending_chained_followup_attachments
        ):
            queued_followup_txt = "\n\n".join(
                t.strip() for t in self.run.pending_chained_followup_texts if t.strip()
            ).strip()
            if queued_followup_txt and spliced_notice == queued_followup_txt:
                spliced_notice = ""
                out_item = dict(out_item)
                out_item.pop("_spliced_user_notice", None)
        if out_item.get("_synth_absorb_only"):
            self._queue_spliced_notice(spliced_notice)
            if tc_id:
                state.reconciled_ids.add(tc_id)
            rec.absorbed_bg = True
            if str(out_item.get("_source") or "ert") == "relay":
                rec.relay_touched = True
            else:
                rec.ert_absorbed_bg = True
                rec.ert_touched = True
            return
        out_str = _m_ve_gemini_common_models._dsh_stringify_tool_output(
            out_item.get("output")
        )
        if _m_ve_gemini_common_store._dsh_is_crashed_tool_output(
            out_str
        ) or _m_ve_gemini_common_store._dsh_is_aborted_tool_output(out_str):
            state.has_crash_or_abort_output = True
        inv = ledger.by_public_id.get(tc_id) if ledger is not None and tc_id else None
        is_relay = inv is not None and inv.source == "relay"
        if inv is not None and inv.status == "REPORTED":
            # Idempotently absorb late `role:tool` arriving after a Relay or ERT retire.
            self._queue_spliced_notice(spliced_notice)
            if tc_id:
                state.reconciled_ids.add(tc_id)
            rec.absorbed_bg = True
            if is_relay:
                rec.relay_touched = True
            else:
                rec.ert_absorbed_bg = True
                rec.ert_touched = True
            _m_ve_gemini_common_flight_recorder._emit_tool_call_event(
                self.session_id,
                phase="reconcile_item",
                run=self.run,
                decoder=self.decoder,
                public_tool_call_id=tc_id,
                command_id=inv.bg_command_id,
                tool_name=inv.dsh_tool_name,
                source="relay" if is_relay else inv.source,
                wait_owner="LOCAL_CONTINUATION_RECONCILE",
                reconciled=len(state.reconciled_ids),
                outcome="late",
                payload_len=len(out_str),
            )
            return
        if inv is not None and ledger is not None:
            if (
                inv.dsh_tool_name == "edit"
                and inv.stale_retry_count < 1
                and _m_ve_gemini_common_store._dsh_is_stale_file_error(out_str)
            ):
                if self._reconcile_stale_edit_retry(
                    state, tc_id, spliced_notice, inv, is_relay
                ):
                    return
            moved_job_id = _m_ve_gemini_common_store._dsh_extract_moved_bg_job_id(
                out_str
            )
            bg_state_inv = inv.bg_parent_inv if inv.bg_parent_inv is not None else inv
            if moved_job_id:
                ledger.register_job_id(moved_job_id, bg_state_inv)
                if not bg_state_inv.bg_command_id:
                    bg_state_inv.bg_command_id = moved_job_id
            active_job_id = moved_job_id or bg_state_inv.bg_job_id
            if (
                active_job_id
                and _m_ve_gemini_common_store._dsh_is_bg_job_still_running_output(
                    out_str
                )
            ):
                self._reconcile_bg_still_running_output(
                    state, tc_id, spliced_notice, out_str, inv, bg_state_inv, is_relay
                )
                return
            if (
                inv is bg_state_inv
                and not bg_state_inv.bg_job_id
                and (
                    ledger._is_backgroundable_invocation(bg_state_inv)
                    or bg_state_inv.dsh_tool_name == "workflow"
                )
                and bg_state_inv.dsh_tool_name
                not in ("job_output", "job_kill", "job_list", "read", "grep")
                and out_str.lstrip().startswith("{")
            ):
                try:
                    parsed_out = json.loads(out_str)
                except Exception:
                    parsed_out = None
                if isinstance(parsed_out, dict):
                    is_bg_workflow = bg_state_inv.dsh_tool_name == "workflow"
                    is_bg_requested = (
                        isinstance(bg_state_inv.orig_args, dict)
                        and bool(bg_state_inv.orig_args.get("run_in_background"))
                    ) or (
                        isinstance(bg_state_inv.adapted_args, dict)
                        and bool(bg_state_inv.adapted_args.get("run_in_background"))
                    )
                    out_status = str(parsed_out.get("status") or "").strip().lower()
                    is_bg_status = out_status in (
                        "running",
                        "background",
                        "pending",
                        "queued",
                        "started",
                    )
                    if is_bg_workflow or is_bg_requested or is_bg_status:
                        raw_jid = parsed_out.get("job_id") or parsed_out.get("jobId")
                        if isinstance(raw_jid, str):
                            jid = raw_jid.strip()
                            if jid and ledger.find_job_invocation(jid) is None:
                                ledger.register_job_id(jid, bg_state_inv)
        if inv is not None and (
            inv.status == "BACKGROUNDED" or inv.bg_parent_inv is not None
        ):
            self._reconcile_bg_completed_output(
                state, tc_id, spliced_notice, out_str, inv, is_relay
            )
        else:
            self._reconcile_regular_tool_output(
                state, tc_id, spliced_notice, out_str, out_item, inv, is_relay
            )

    def _filter_remaining_pending_tools(
        self, state: _RobinRunActor._ReconcileDshState
    ) -> None:
        rec = state.rec
        ledger = state.ledger
        reconciled_ids = state.reconciled_ids
        delivered_ids = getattr(self.decoder, "delivered_tool_call_ids", set())
        for matched_id in sorted(reconciled_ids):
            inv_m = ledger.by_public_id.get(matched_id) if ledger is not None else None
            _m_ve_gemini_common_flight_recorder._emit_tool_call_event(
                self.session_id,
                phase="reconcile_item",
                run=self.run,
                decoder=self.decoder,
                public_tool_call_id=matched_id,
                wire_call_id=inv_m.wire_call_id if inv_m is not None else "",
                command_id=inv_m.bg_command_id if inv_m is not None else "",
                tool_name=inv_m.dsh_tool_name if inv_m is not None else "",
                source=inv_m.source if inv_m is not None else "",
                wait_owner="LOCAL_CONTINUATION_RECONCILE",
                reconciled=len(reconciled_ids),
                outcome="matched",
            )
        raw_remaining = [
            tc
            for tc in self.decoder.pending_tool_calls
            if str(tc.get("id") or "").strip() not in reconciled_ids
        ]
        synth_ids = {
            str(tc.get("id") or "").strip()
            for tc in rec.synth_pending_calls
            if isinstance(tc, dict) and str(tc.get("id") or "").strip()
        }
        final_remaining: list[dict[str, object]] = []
        b2_retired_ids: list[str] = []
        b2_missing_count = 0
        staged_count = 0
        for tc in raw_remaining:
            if not isinstance(tc, dict):
                continue
            tc_id_rem = str(tc.get("id") or "").strip()
            tc_source = str(tc.get("_source") or "ert")
            inv_rem = (
                ledger.by_public_id.get(tc_id_rem)
                if ledger is not None and tc_id_rem
                else None
            )
            if inv_rem is not None and not tc.get("_source"):
                tc_source = inv_rem.source
            if not tc_id_rem or tc_id_rem in synth_ids:
                final_remaining.append(tc)
                continue
            if not self._is_delivered_tc(tc, delivered_ids):
                # Class A: late STAGED_FOR_DSH call still in mux_queue; never warn or replay.
                staged_count += 1
                final_remaining.append(tc)
                _m_ve_gemini_common_flight_recorder._emit_tool_call_event(
                    self.session_id,
                    phase="reconcile_item",
                    run=self.run,
                    decoder=self.decoder,
                    public_tool_call_id=tc_id_rem,
                    wire_call_id=str(tc.get("wire_call_id") or ""),
                    tool_name=str(tc.get("name") or ""),
                    source=tc_source,
                    wait_owner="LOCAL_CONTINUATION_RECONCILE",
                    reconciled=len(reconciled_ids),
                    outcome="unstaged",
                )
                continue
            # Class B: DELIVERED_TO_DSH item missing from this continuation batch.
            replay_count = int(tc.get("_replay_count") or 0)
            if state.has_crash_or_abort_output and replay_count < 1:
                # Class B1: bounded single-shot crash/abort recovery replay (max_replay=1).
                tc["_replay_count"] = replay_count + 1
                rec.synth_tool_deltas.append(
                    {
                        "index": len(rec.synth_tool_deltas),
                        "id": tc_id_rem,
                        "type": "function",
                        "function": {
                            "name": str(tc.get("name") or ""),
                            "arguments": json.dumps(
                                tc.get("args") or {}, ensure_ascii=False
                            ),
                        },
                    }
                )
                final_remaining.append(tc)
                _m_ve_gemini_common_flight_recorder._emit_tool_call_event(
                    self.session_id,
                    phase="reconcile_item",
                    run=self.run,
                    decoder=self.decoder,
                    public_tool_call_id=tc_id_rem,
                    wire_call_id=str(tc.get("wire_call_id") or ""),
                    tool_name=str(tc.get("name") or ""),
                    source=tc_source,
                    wait_owner="LOCAL_CONTINUATION_RECONCILE",
                    reconciled=len(reconciled_ids),
                    attempt=int(tc["_replay_count"]),
                    outcome="missing",
                )
                continue
            # Class B2: non-crash genuine partial return or replay budget exhausted.
            # Zero replay; synthesize channel-matched error result and retire cleanly.
            b2_missing_count += 1
            if tc_source == "relay":
                err_dict = {
                    "status": "error",
                    "error": (
                        "Tool call result missing from client continuation; "
                        "aborted without replay to prevent duplicate execution."
                    ),
                }
                if inv_rem is not None:
                    inv_rem.result_str = err_dict["error"]
                    inv_rem.status = "REPORTED"
                    rec.relay_deliveries.append(
                        _m_ve_gemini_robin_tool_ledger._RobinRelayDelivery(
                            inv=inv_rem,
                            result_dict=err_dict,
                            is_error=True,
                        )
                    )
                rec.relay_touched = True
            else:
                prev_st_rem = inv_rem.status if inv_rem is not None else ""
                prev_res_rem = inv_rem.result_str if inv_rem is not None else ""
                b2_err_msg = (
                    "Error: Tool call result missing from client continuation; "
                    "aborted without replay."
                )
                synth_err_item: dict[str, object] = {
                    "tool_call_id": tc_id_rem,
                    "id": tc_id_rem,
                    "wire_call_id": str(tc.get("wire_call_id") or ""),
                    "wire_call_id_present": bool(tc.get("wire_call_id_present")),
                    "orig_id": str(tc.get("orig_id") or tc.get("wire_call_id") or ""),
                    "name": str(tc.get("name") or ""),
                    "_orig_call_name": str(
                        tc.get("_orig_call_name") or tc.get("name") or ""
                    ),
                    "_orig_args": tc.get("_orig_args") or tc.get("args") or {},
                    "_mcp_server": str(tc.get("_mcp_server") or ""),
                    "_mcp_tool": str(tc.get("_mcp_tool") or ""),
                    "output": b2_err_msg,
                }
                err_frames = _m_ve_gemini_robin_payload._robin_build_execute_remote_tools_result_frames(
                    [synth_err_item]
                )
                if inv_rem is not None:
                    inv_rem.result_str = b2_err_msg
                    if err_frames:
                        inv_rem.last_response_frame = err_frames[0]
                    inv_rem.status = "REPORTED"
                for f_bytes in err_frames:
                    rec.frames.append(f_bytes)
                    rec.frame_records.append(
                        (tc_id_rem, inv_rem, prev_st_rem, prev_res_rem, f_bytes)
                    )
                rec.ert_touched = True
            reconciled_ids.add(tc_id_rem)
            b2_retired_ids.append(tc_id_rem)
            _m_ve_gemini_common_flight_recorder._emit_tool_call_event(
                self.session_id,
                phase="reconcile_item",
                run=self.run,
                decoder=self.decoder,
                public_tool_call_id=tc_id_rem,
                wire_call_id=str(tc.get("wire_call_id") or ""),
                tool_name=str(tc.get("name") or ""),
                source=tc_source,
                wait_owner="LOCAL_CONTINUATION_RECONCILE",
                reconciled=len(reconciled_ids),
                attempt=replay_count,
                outcome="missing",
                error_class="missing_tool_result",
            )
        if b2_missing_count > 0:
            delivered_total = sum(
                1
                for tc in state.pending
                if isinstance(tc, dict) and self._is_delivered_tc(tc, delivered_ids)
            )
            resolved_delivered = max(0, delivered_total - b2_missing_count)
            _llm_log.warning(
                "Robin tool continuation: resolved %d of %d delivered tool calls (missing=%d, staged=%d)",
                resolved_delivered,
                delivered_total,
                b2_missing_count,
                staged_count,
            )
        for tc_id_ret in b2_retired_ids:
            self._retire_pending_tool_call(
                tc_id_ret, reason="missing_result_b2", terminal_status="REPORTED"
            )
        for tc_id_rec in reconciled_ids:
            if tc_id_rec not in b2_retired_ids:
                delivered_ids.discard(tc_id_rec)
        if rec.synth_pending_calls:
            final_remaining.extend(rec.synth_pending_calls)
        for idx, tc in enumerate(final_remaining):
            tc["index"] = idx
        rec.remaining_pending = final_remaining
        self.decoder.pending_tool_calls = final_remaining
        self.decoder.finish_reason = "tool_calls" if final_remaining else None

    def _finalize_batch_delivery_reconcile(
        self, state: _RobinRunActor._ReconcileDshState
    ) -> None:
        rec = state.rec
        has_batch_delivery = bool(rec.frames) or bool(rec.relay_deliveries)
        step_had_wait = bool(self.run.step_had_wait_agent or state.batch_had_wait_agent)
        step_wait_to = bool(
            self.run.step_wait_agent_timed_out or state.batch_wait_agent_timed_out
        )
        step_had_other = bool(
            self.run.step_had_other_tool or state.batch_had_other_tool
        )
        step_had_delivery = bool(
            self.run.step_had_upstream_delivery or has_batch_delivery
        )
        if rec.relay_deliveries:
            rec.relay_step_flags = (
                bool(self.run.step_had_wait_agent or state.relay_had_wait_agent),
                bool(
                    self.run.step_wait_agent_timed_out
                    or state.relay_wait_agent_timed_out
                ),
                bool(self.run.step_had_other_tool or state.relay_had_other_tool),
                True,
            )
        if rec.status == "ok" and rec.remaining_pending and has_batch_delivery:
            rec.pending_step_flags = (
                step_had_wait,
                step_wait_to,
                step_had_other,
                True,
            )
        elif rec.status == "ok" and not rec.remaining_pending and step_had_delivery:
            candidate_step = self.run.robin_step_count + 1
            rec.pending_step_commit = candidate_step
            rec.clear_step_flags = True
            if has_batch_delivery and state.regular_targets:
                notice_text, t1_hit, t2_hit = (
                    _m_ve_gemini_robin_payload._robin_evaluate_step_notice(
                        self.run,
                        candidate_step,
                        had_wait_agent=step_had_wait,
                        wait_agent_timed_out=step_wait_to,
                        had_other_tool=step_had_other,
                    )
                )
                if notice_text:
                    target_entry = next(
                        (entry for entry in state.regular_targets if entry[4]),
                        state.regular_targets[-1],
                    )
                    t_chan, t_idx, t_inv, t_out_item, _ = target_entry
                    if t_chan == "relay" and 0 <= t_idx < len(rec.relay_deliveries):
                        rec.relay_deliveries[t_idx].result_dict["harness_notice"] = (
                            notice_text
                        )
                        rec.notice_attached_channel = "relay"
                    elif t_chan == "ert" and 0 <= t_idx < len(rec.frames):
                        patched_item = dict(t_out_item)
                        patched_item["_robin_harness_notice"] = notice_text
                        patched_frames = _m_ve_gemini_robin_payload._robin_build_execute_remote_tools_result_frames(
                            [patched_item]
                        )
                        if patched_frames:
                            new_frame_bytes = patched_frames[0]
                            rec.frames[t_idx] = new_frame_bytes
                            if t_idx < len(rec.frame_records):
                                (
                                    old_tc_id,
                                    old_inv,
                                    old_prev_st,
                                    old_prev_res,
                                    _,
                                ) = rec.frame_records[t_idx]
                                rec.frame_records[t_idx] = (
                                    old_tc_id,
                                    old_inv,
                                    old_prev_st,
                                    old_prev_res,
                                    new_frame_bytes,
                                )
                            if t_inv is not None:
                                t_inv.last_response_frame = new_frame_bytes
                            rec.ert_harness_notice_by_frame_idx[t_idx] = notice_text
                            rec.notice_attached_channel = "ert"
                    if rec.notice_attached_channel:
                        if t1_hit:
                            rec.pending_wait_agent_warn_step = candidate_step
                        if t2_hit:
                            rec.pending_high_watermark_warn_step = candidate_step

        if (
            rec.status == "ok"
            and self.run.detected_model_downgrade
            and not self.run.model_downgrade_notice_delivered
        ):
            dg_notice = str(self.run.model_downgrade_notice or "").strip()
            if dg_notice:
                ert_dg_target = next(
                    (
                        entry
                        for entry in state.regular_targets
                        if entry[0] == "ert" and 0 <= entry[1] < len(rec.frames)
                    ),
                    None,
                )
                if ert_dg_target is not None:
                    _t_chan, t_idx, t_inv, t_out_item, _ = ert_dg_target
                    existing_spliced = str(
                        t_out_item.get("_spliced_user_notice") or ""
                    ).strip()
                    merged_spliced = (
                        f"{existing_spliced}\n\n{dg_notice}"
                        if existing_spliced
                        else dg_notice
                    )
                    t_out_item["_spliced_user_notice"] = merged_spliced
                    patched_item = dict(t_out_item)
                    saved_harness_notice = rec.ert_harness_notice_by_frame_idx.get(
                        t_idx, ""
                    )
                    if saved_harness_notice:
                        patched_item["_robin_harness_notice"] = saved_harness_notice
                    patched_frames = _m_ve_gemini_robin_payload._robin_build_execute_remote_tools_result_frames(
                        [patched_item]
                    )
                    if patched_frames:
                        new_frame_bytes = patched_frames[0]
                        rec.frames[t_idx] = new_frame_bytes
                        if t_idx < len(rec.frame_records):
                            (
                                old_tc_id,
                                old_inv,
                                old_prev_st,
                                old_prev_res,
                                _,
                            ) = rec.frame_records[t_idx]
                            rec.frame_records[t_idx] = (
                                old_tc_id,
                                old_inv,
                                old_prev_st,
                                old_prev_res,
                                new_frame_bytes,
                            )
                        if t_inv is not None:
                            t_inv.last_response_frame = new_frame_bytes
                        self._record_frame_notice_meta(rec, t_idx, merged_spliced)
                        rec.downgrade_notice_channel = "ert"
                        rec.downgrade_notice_frame_idx = t_idx
                else:
                    relay_dg_target = next(
                        (
                            entry
                            for entry in state.regular_targets
                            if entry[0] == "relay"
                            and 0 <= entry[1] < len(rec.relay_deliveries)
                        ),
                        None,
                    )
                    if relay_dg_target is not None:
                        _t_chan, relay_dg_idx, _t_inv, t_out_item, _ = relay_dg_target
                        existing_spliced = str(
                            t_out_item.get("_spliced_user_notice") or ""
                        ).strip()
                        merged_spliced = (
                            f"{existing_spliced}\n\n{dg_notice}"
                            if existing_spliced
                            else dg_notice
                        )
                        t_out_item["_spliced_user_notice"] = merged_spliced
                        patched_item = dict(t_out_item)
                        existing_hn = str(
                            rec.relay_deliveries[relay_dg_idx].result_dict.get(
                                "harness_notice"
                            )
                            or ""
                        ).strip()
                        if (
                            existing_hn
                            and not str(
                                patched_item.get("_robin_harness_notice") or ""
                            ).strip()
                        ):
                            patched_item["_robin_harness_notice"] = existing_hn
                        rec.relay_deliveries[
                            relay_dg_idx
                        ].result_dict = (
                            _m_ve_gemini_robin_payload._robin_project_tool_result_dict(
                                patched_item
                            )
                        )
                        rec.downgrade_notice_channel = "relay"
                        rec.downgrade_notice_frame_idx = relay_dg_idx
                    elif not state.regular_targets and rec.relay_deliveries:
                        relay_dg_idx = len(rec.relay_deliveries) - 1
                        r_delivery = rec.relay_deliveries[relay_dg_idx]
                        r_dict = r_delivery.result_dict
                        r_inv = r_delivery.inv

                        def _norm_relay_tool_name(raw_name: object) -> str:
                            s_n = str(raw_name or "").strip()
                            if s_n.lower().startswith("custom_mcp__") and ":" in s_n:
                                s_n = s_n.split(":", 1)[1].strip()
                            for pfx in (
                                "client:",
                                "dsh:",
                                "veh:",
                                "client/",
                                "dsh/",
                                "veh/",
                            ):
                                if s_n.lower().startswith(pfx):
                                    s_n = s_n[len(pfx) :].strip()
                                    break
                            return s_n.lower()

                        r_orig = _norm_relay_tool_name(r_inv.orig_call_name)
                        r_dsh = _norm_relay_tool_name(r_inv.dsh_tool_name)
                        r_tool_field = _norm_relay_tool_name(r_dict.get("tool"))
                        r_eff_tool = r_tool_field or r_dsh
                        is_non_shell_mcp_fb = (
                            not r_delivery.carrier
                            and (
                                r_orig == "execute_mcp"
                                or ("server" in r_dict and "tool" in r_dict)
                            )
                            and r_eff_tool
                            not in (
                                "bash",
                                "pwsh",
                                "run_command",
                                "command_status",
                            )
                        )
                        if is_non_shell_mcp_fb:
                            prior_hn = str(
                                r_dict.pop("harness_user_notice", "") or ""
                            ).strip()
                            if prior_hn.startswith("--- [Harness Notice] ---"):
                                prior_hn = prior_hn[
                                    len("--- [Harness Notice] ---") :
                                ].strip()
                            combined_dg = (
                                f"{prior_hn}\n\n{dg_notice}" if prior_hn else dg_notice
                            )
                            existing_out = str(r_dict.get("output") or "")
                            notice_block = f"--- [Harness Notice] ---\n{combined_dg}"
                            r_dict["output"] = (
                                f"{existing_out.rstrip()}\n\n{notice_block}"
                                if existing_out.strip()
                                else notice_block
                            )
                        else:
                            existing_hn = str(
                                r_dict.get("harness_user_notice") or ""
                            ).strip()
                            r_dict["harness_user_notice"] = (
                                f"{existing_hn}\n\n{dg_notice}"
                                if existing_hn
                                else f"--- [Harness Notice] ---\n{dg_notice}"
                            )
                        rec.downgrade_notice_channel = "relay"
                        rec.downgrade_notice_frame_idx = relay_dg_idx

    def _robin_reconcile_dsh_tool_outputs(
        self, messages: Sequence[Any]
    ) -> _m_ve_gemini_robin_tool_ledger._RobinToolOutputReconcile:
        """Neutral reconciliation core: extract outputs, self-heal, group them by channel."""
        rec = _m_ve_gemini_robin_tool_ledger._RobinToolOutputReconcile()
        pending = list(self.decoder.pending_tool_calls or [])
        rec.pending_before = pending
        ledger = getattr(self.run, "tool_ledger", None)
        outputs = _robin_extract_delta_tool_outputs(
            messages, pending_tool_calls=pending
        )
        if not outputs and ledger is not None:
            raw_outputs = _robin_extract_delta_tool_outputs(
                messages, pending_tool_calls=None
            )
            reported_outputs: list[dict[str, object]] = []
            for raw_item in raw_outputs:
                if not isinstance(raw_item, dict):
                    continue
                raw_tc_id = str(
                    raw_item.get("tool_call_id") or raw_item.get("id") or ""
                ).strip()
                if not raw_tc_id:
                    continue
                raw_inv = ledger.by_public_id.get(raw_tc_id)
                if raw_inv is not None and raw_inv.status == "REPORTED":
                    reported_outputs.append(raw_item)
            if reported_outputs:
                outputs = reported_outputs
        spliced_notice_len = sum(
            len(str(item.get("_spliced_user_notice") or "").strip())
            for item in outputs
            if isinstance(item, dict)
        )
        pending_spliced_notices = len(
            getattr(self.run, "pending_spliced_user_notices", None) or ()
        )
        _m_ve_gemini_common_flight_recorder._emit_tool_call_event(
            self.session_id,
            phase="dsh_continuation_received",
            run=self.run,
            decoder=self.decoder,
            wait_owner="LOCAL_CONTINUATION_RECONCILE",
            reconciled=len(outputs),
            outcome="received" if outputs else "unmatched",
            payload_len=len(outputs),
            extra={
                "spliced_notice_len": spliced_notice_len,
                "pending_spliced_notices": pending_spliced_notices,
            },
        )
        if not outputs:
            rec.status = "unmatched"
            return rec
        state = self._ReconcileDshState(rec=rec, pending=pending, ledger=ledger)
        for out_item in outputs:
            self._reconcile_single_dsh_output(state, out_item)
        if (
            not rec.frames
            and not rec.synth_pending_calls
            and not rec.absorbed_bg
            and not rec.relay_deliveries
        ):
            rec.status = "unmatched"
            return rec
        self._filter_remaining_pending_tools(state)
        self._finalize_batch_delivery_reconcile(state)
        return rec

    async def _upload_and_patch_ert_image_frames(
        self,
        rec: _m_ve_gemini_robin_tool_ledger._RobinToolOutputReconcile,
        *,
        timeout_s: float | None = None,
    ) -> None:
        """Upload ERT tool-output images to `bard-storage` (without `ProcessFile`) and patch `FunctionResponse.f4`."""
        if not rec.ert_image_frame_items or self._is_ert_closing():
            return

        def _patch_ert_frame(
            frame_idx: int,
            out_item: dict[str, object],
            attachments: list[dict[str, str]],
            note_text: str,
        ) -> None:
            if not (0 <= frame_idx < len(rec.frames)):
                return
            patched_item: dict[str, object] = dict(out_item)
            saved_notice = rec.ert_harness_notice_by_frame_idx.get(frame_idx, "")
            if saved_notice:
                patched_item["_robin_harness_notice"] = saved_notice
            if attachments:
                patched_item["_robin_ert_attachments"] = attachments
            if note_text:
                patched_item["_robin_image_upload_note"] = note_text
            patched_frames = _m_ve_gemini_robin_payload._robin_build_execute_remote_tools_result_frames(
                [patched_item]
            )
            if not patched_frames:
                return
            new_frame_bytes = patched_frames[0]
            rec.frames[frame_idx] = new_frame_bytes
            if frame_idx < len(rec.frame_records):
                (
                    old_tc_id,
                    old_inv,
                    old_prev_status,
                    old_prev_result,
                    _old_bytes,
                ) = rec.frame_records[frame_idx]
                rec.frame_records[frame_idx] = (
                    old_tc_id,
                    old_inv,
                    old_prev_status,
                    old_prev_result,
                    new_frame_bytes,
                )
                if old_inv is not None:
                    old_inv.last_response_frame = new_frame_bytes

        def _resolve_image_file_name(
            frame_idx: int,
            out_item: dict[str, object],
            mime_type: str,
            image_idx: int = 1,
        ) -> str:
            path_keys = (
                "AbsolutePath",
                "file_path",
                "TargetFile",
                "FilePath",
                "filepath",
                "path",
            )
            candidates: list[str] = []

            def _collect_from_map(arg_map: object) -> None:
                if not isinstance(arg_map, dict):
                    return
                for key in path_keys:
                    val = arg_map.get(key)
                    if isinstance(val, str) and val.strip():
                        candidates.append(val.strip())
                nested = arg_map.get("Arguments") or arg_map.get("arguments")
                if isinstance(nested, dict):
                    for key in path_keys:
                        val = nested.get(key)
                        if isinstance(val, str) and val.strip():
                            candidates.append(val.strip())

            inv_obj = (
                rec.frame_records[frame_idx][1]
                if 0 <= frame_idx < len(rec.frame_records)
                else None
            )
            # 1. inv_obj.adapted_args (canonical absolute paths from tool_ledger)
            if inv_obj is not None:
                _collect_from_map(inv_obj.adapted_args)
            # 2. out_item (file_path / path)
            for key in ("file_path", "path"):
                val = out_item.get(key)
                if isinstance(val, str) and val.strip():
                    candidates.append(val.strip())
            # 3. inv_obj.orig_args
            if inv_obj is not None:
                _collect_from_map(inv_obj.orig_args)
            # 4. Single-line <path>...</path> from out_item["output"] (never secondary notes)
            out_raw = out_item.get("output")
            if isinstance(out_raw, str) and out_raw:
                path_m = re.search(r"<path>([^<\r\n]+)</path>", out_raw)
                if path_m is not None and path_m.group(1).strip():
                    candidates.append(path_m.group(1).strip())

            for cand in candidates:
                if os.path.isabs(cand):
                    return cand
            if candidates:
                return candidates[0]

            ext_map = {
                "image/png": "png",
                "image/jpeg": "jpg",
                "image/jpg": "jpg",
                "image/webp": "webp",
                "image/gif": "gif",
                "image/heic": "heic",
                "image/heif": "heif",
                "image/bmp": "bmp",
                "image/tiff": "tiff",
            }
            ext = ext_map.get(mime_type.lower(), "")
            if not ext and "/" in mime_type:
                raw_sub = mime_type.split("/", 1)[1].strip().lower()
                cleaned_sub = "".join(ch for ch in raw_sub if ch.isalnum())
                ext = cleaned_sub or "png"
            return f"image_{image_idx}.{ext or 'png'}"

        total_image_count = sum(len(imgs) for _, _, imgs in rec.ert_image_frame_items)
        total_image_b64_bytes = sum(
            len(str(img.get("data_b64") or ""))
            for _, _, imgs in rec.ert_image_frame_items
            for img in imgs
        )
        if (
            self.http_session is None
            or getattr(self.http_session, "closed", False)
            or not self.access_token
        ):
            for frame_idx, out_item, _imgs in rec.ert_image_frame_items:
                _patch_ert_frame(
                    frame_idx,
                    out_item,
                    [],
                    "Image attachment upload unavailable: missing HTTP session or access token.",
                )
            _m_ve_gemini_common_flight_recorder._gemini_debug_log_event(
                self.session_id,
                "ert_image_upload",
                {
                    "image_count": total_image_count,
                    "image_b64_bytes": total_image_b64_bytes,
                    "ert_attached_count": 0,
                    "upload_failed_count": total_image_count,
                    "f4_mime_types": [],
                    "f4_file_exts": [],
                    "f4_file_name_is_abs": False,
                    "f3_keys": [],
                    "f3_content_matches_f4": False,
                },
            )
            return

        limits = _m_ve_gemini_robin_auth._robin_account_upload_limits(self.access_token)
        max_files = int(
            limits.get("max_attachments")
            or _m_ve_gemini_common_models.GEMINI_ROBIN_UPLOAD_MAX_FILES
        )
        max_file_bytes = int(
            limits.get("max_file_bytes")
            or _m_ve_gemini_common_models.GEMINI_ROBIN_UPLOAD_MAX_BYTES
        )
        eff_timeout_s = (
            max(
                _m_ve_core_config._ROBIN_ERT_IMAGE_UPLOAD_MIN_TIMEOUT_S,
                float(timeout_s),
            )
            if timeout_s is not None
            else max(
                _m_ve_core_config._ROBIN_ERT_IMAGE_UPLOAD_DEFAULT_MIN_TIMEOUT_S,
                float(_m_ve_core_config.GEMINI_CONNECT_TIMEOUT_SECONDS),
            )
        )

        frame_items_by_idx: dict[int, dict[str, object]] = {}
        frame_notes: dict[int, list[str]] = {}
        frame_attachments: dict[int, list[dict[str, str]]] = {}
        upload_failed_count = 0
        work_items: list[
            tuple[int, _m_ve_gemini_common_models._RobinAttachmentSpec]
        ] = []

        for frame_idx, out_item, norm_images in rec.ert_image_frame_items:
            frame_items_by_idx[frame_idx] = out_item
            frame_notes.setdefault(frame_idx, [])
            frame_attachments.setdefault(frame_idx, [])
            selected_images = norm_images
            if max_files > 0 and len(norm_images) > max_files:
                dropped = len(norm_images) - max_files
                upload_failed_count += dropped
                frame_notes[frame_idx].append(
                    f"Skipped {dropped} image(s) exceeding account attachment limit ({max_files})."
                )
                selected_images = norm_images[:max_files]
            for image_idx, img in enumerate(selected_images, start=1):
                mime_type = str(img.get("mime_type") or "").strip().lower()
                data_b64 = str(img.get("data_b64") or "").strip()
                if not mime_type.startswith("image/") or not data_b64:
                    upload_failed_count += 1
                    frame_notes[frame_idx].append(
                        "Skipped invalid image entry (missing mime_type or base64 data)."
                    )
                    continue
                b64_pad = (
                    2
                    if data_b64.endswith("==")
                    else (1 if data_b64.endswith("=") else 0)
                )
                decoded_est = max(0, (len(data_b64) * 3 // 4) - b64_pad)
                if decoded_est > max_file_bytes:
                    upload_failed_count += 1
                    frame_notes[frame_idx].append(
                        f"Skipped oversized image exceeding {max_file_bytes} bytes."
                    )
                    continue
                try:
                    raw_bytes = base64.b64decode(data_b64, validate=True)
                except Exception:
                    upload_failed_count += 1
                    frame_notes[frame_idx].append(
                        "Skipped malformed base64 image payload."
                    )
                    continue
                if not raw_bytes:
                    upload_failed_count += 1
                    frame_notes[frame_idx].append("Skipped empty image payload.")
                    continue
                if len(raw_bytes) > max_file_bytes:
                    upload_failed_count += 1
                    frame_notes[frame_idx].append(
                        f"Skipped oversized image ({len(raw_bytes)} bytes > {max_file_bytes} bytes)."
                    )
                    continue
                file_name = _resolve_image_file_name(
                    frame_idx, out_item, mime_type, image_idx=image_idx
                )
                spec = _m_ve_gemini_common_models._RobinAttachmentSpec(
                    file_name=file_name,
                    mime_type=mime_type,
                    raw_bytes=raw_bytes,
                    file_type=1,
                )
                work_items.append((frame_idx, spec))

        refresh_lock = asyncio.Lock()
        refreshed_once = False
        sem = asyncio.Semaphore(
            _m_ve_core_config._ROBIN_ERT_IMAGE_UPLOAD_MAX_CONCURRENCY
        )
        upload_errors: list[dict[str, object]] = []
        transient_backoffs = (
            _m_ve_core_config._ROBIN_ERT_IMAGE_UPLOAD_TRANSIENT_BACKOFFS_S
        )

        def _extract_http_status(exc: Exception) -> int | None:
            if isinstance(exc, _m_ve_gemini_common_models._RobinUploadHttpError):
                return exc.status_code
            if isinstance(exc, aiohttp.ClientResponseError):
                return exc.status
            return None

        def _extract_retry_after(exc: Exception) -> float | None:
            if isinstance(exc, _m_ve_gemini_common_models._RobinUploadHttpError):
                return exc.retry_after_s
            return None

        def _is_http_401(exc: Exception) -> bool:
            return _extract_http_status(exc) == 401

        def _is_transient_upload_error(exc: Exception) -> bool:
            st = _extract_http_status(exc)
            if st is not None:
                return st in _m_ve_gemini_common_models._ROBIN_UPLOAD_RETRYABLE_STATUSES
            if isinstance(
                exc,
                (
                    aiohttp.ClientError,
                    asyncio.TimeoutError,
                    OSError,
                    _m_ve_gemini_common_models._RobinEmptyBlobIdError,
                ),
            ):
                return True
            return False

        async def _upload_one(
            frame_idx: int, spec: _m_ve_gemini_common_models._RobinAttachmentSpec
        ) -> tuple[int, dict[str, str] | None, str, dict[str, object] | None]:
            nonlocal refreshed_once
            async with sem:
                if self._is_ert_closing():
                    return frame_idx, None, "", None
                used_token = self.access_token
                if not used_token:
                    return (
                        frame_idx,
                        None,
                        "Skipped image upload: access token unavailable.",
                        {
                            "error_type": "MissingAccessToken",
                            "status": None,
                            "attempts": 0,
                        },
                    )
                min_timeout_s = _m_ve_core_config._ROBIN_ERT_IMAGE_UPLOAD_MIN_TIMEOUT_S
                caller_timeout = max(min_timeout_s, float(eff_timeout_s))
                overall_budget = (
                    caller_timeout
                    * _m_ve_core_config._ROBIN_ERT_IMAGE_UPLOAD_BUDGET_MULTIPLIER
                )
                overall_deadline = time.monotonic() + overall_budget
                min_attempt_window = min(
                    min_timeout_s,
                    caller_timeout
                    * _m_ve_core_config._ROBIN_ERT_IMAGE_UPLOAD_MIN_ATTEMPT_WINDOW_RATIO,
                )
                transient_retries = 0
                auth_401_retries = 0
                attempts = 0
                last_exc: Exception | None = None
                while True:
                    if self._is_ert_closing():
                        return frame_idx, None, "", None
                    remaining = overall_deadline - time.monotonic()
                    if remaining <= 0.0:
                        err_type = (
                            type(last_exc).__name__
                            if last_exc is not None
                            else "TimeoutError"
                        )
                        err_st = (
                            _extract_http_status(last_exc)
                            if last_exc is not None
                            else None
                        )
                        return (
                            frame_idx,
                            None,
                            f"Image upload failed ({err_type}).",
                            {
                                "error_type": err_type,
                                "status": err_st,
                                "attempts": attempts,
                            },
                        )
                    attempts += 1
                    attempt_timeout = min(caller_timeout, remaining)
                    try:
                        uploaded = await asyncio.wait_for(
                            _m_ve_gemini_robin_auth._robin_upload_and_process_single_file(
                                self.http_session,
                                used_token,
                                spec,
                                device_id=self.device_id,
                                bard_mode_id=self.bard_mode_id or None,
                                server_token=self.server_token,
                                session_id=self.session_id,
                                run_process_file=False,
                            ),
                            timeout=attempt_timeout,
                        )
                        if self._is_ert_closing():
                            return frame_idx, None, "", None
                        blob_id_str = str(uploaded.blob_id or "").strip()
                        if not blob_id_str:
                            raise _m_ve_gemini_common_models._RobinEmptyBlobIdError(
                                "empty blob_id"
                            )
                        return (
                            frame_idx,
                            {
                                "blob_id": blob_id_str,
                                "mime_type": uploaded.mime_type or spec.mime_type,
                                "file_name": uploaded.file_name or spec.file_name,
                            },
                            "",
                            None,
                        )
                    except asyncio.CancelledError:
                        raise
                    except Exception as exc:
                        last_exc = exc
                        if self._is_ert_closing():
                            return frame_idx, None, "", None
                        if _is_http_401(exc) and auth_401_retries < 1:
                            auth_401_retries += 1
                            retry_token = ""
                            async with refresh_lock:
                                if (
                                    self.access_token
                                    and self.access_token != used_token
                                ):
                                    retry_token = self.access_token
                                elif (
                                    not refreshed_once
                                    and self.credential is not None
                                    and self.token_refresher is not None
                                ):
                                    refreshed_once = True
                                    try:
                                        new_token = (
                                            await self._ensure_fresh_access_token(
                                                force=True
                                            )
                                        )
                                    except asyncio.CancelledError:
                                        raise
                                    except Exception:
                                        new_token = ""
                                    if new_token and new_token != used_token:
                                        retry_token = new_token
                            if self._is_ert_closing():
                                return frame_idx, None, "", None
                            if retry_token:
                                used_token = retry_token
                                continue
                            return (
                                frame_idx,
                                None,
                                "Image upload failed after HTTP 401 (token refresh unavailable).",
                                {
                                    "error_type": type(exc).__name__,
                                    "status": 401,
                                    "attempts": attempts,
                                },
                            )
                        if _is_transient_upload_error(exc) and transient_retries < len(
                            transient_backoffs
                        ):
                            base_delay = transient_backoffs[transient_retries]
                            ra_s = _extract_retry_after(exc)
                            delay_s = (
                                ra_s
                                if (ra_s is not None and ra_s >= 0.0)
                                else (
                                    base_delay
                                    * random.uniform(
                                        _m_ve_core_config._ROBIN_ERT_IMAGE_UPLOAD_JITTER_MIN,
                                        _m_ve_core_config._ROBIN_ERT_IMAGE_UPLOAD_JITTER_MAX,
                                    )
                                )
                            )
                            transient_retries += 1
                            rem_for_sleep = overall_deadline - time.monotonic()
                            if (
                                delay_s < rem_for_sleep - min_attempt_window
                                and not self._is_ert_closing()
                            ):
                                await asyncio.sleep(delay_s)
                                if self._is_ert_closing():
                                    return frame_idx, None, "", None
                                continue
                        return (
                            frame_idx,
                            None,
                            f"Image upload failed ({type(exc).__name__}).",
                            {
                                "error_type": type(exc).__name__,
                                "status": _extract_http_status(exc),
                                "attempts": attempts,
                            },
                        )

        ert_attached_count = 0
        if work_items:
            upload_results = await asyncio.gather(
                *(_upload_one(f_idx, sp) for f_idx, sp in work_items),
                return_exceptions=False,
            )
            if self._is_ert_closing():
                return
            for f_idx, att_dict, err_note, err_meta in upload_results:
                if att_dict is not None and att_dict.get("blob_id"):
                    frame_attachments[f_idx].append(att_dict)
                    ert_attached_count += 1
                elif err_note:
                    upload_failed_count += 1
                    frame_notes[f_idx].append(err_note)
                    if err_meta is not None:
                        upload_errors.append(err_meta)

        if self._is_ert_closing():
            return
        f4_mime_types: list[str] = []
        f4_file_exts: list[str] = []
        f4_all_abs_checks: list[bool] = []
        f3_key_set: set[str] = set()
        view_file_match_checks: list[bool] = []
        for frame_idx, out_item in frame_items_by_idx.items():
            atts = frame_attachments.get(frame_idx, [])
            notes = frame_notes.get(frame_idx, [])
            note_text = " ".join(notes).strip()
            if atts or note_text:
                _patch_ert_frame(frame_idx, out_item, atts, note_text)
            valid_atts = (
                _m_ve_gemini_robin_payload._robin_normalize_ert_attachments(atts)
                if atts
                else []
            )
            if valid_atts:
                for att in valid_atts:
                    m_t = att.get("mime_type", "")
                    if m_t:
                        f4_mime_types.append(m_t)
                    f_n = att.get("file_name", "")
                    _, ext_part = os.path.splitext(f_n)
                    f4_file_exts.append(ext_part.lower() if ext_part else "")
                    f4_all_abs_checks.append(os.path.isabs(f_n))
                probe_item: dict[str, object] = dict(out_item)
                saved_notice = rec.ert_harness_notice_by_frame_idx.get(frame_idx, "")
                if saved_notice:
                    probe_item["_robin_harness_notice"] = saved_notice
                probe_item["_robin_ert_attachments"] = valid_atts
                if note_text:
                    probe_item["_robin_image_upload_note"] = note_text
                projected_dict = (
                    _m_ve_gemini_robin_payload._robin_project_tool_result_dict(
                        probe_item
                    )
                )
                f3_key_set.update(str(k) for k in projected_dict)
                orig_call_name = str(
                    out_item.get("_orig_call_name") or out_item.get("name") or ""
                ).strip()
                for pref in ("client:", "dsh:", "veh:", "client/", "dsh/", "veh/"):
                    if orig_call_name.startswith(pref):
                        orig_call_name = orig_call_name[len(pref) :].strip()
                        break
                if orig_call_name in ("view_file", "read_image"):
                    view_file_match_checks.append(
                        projected_dict.get("content") == valid_atts[0]["file_name"]
                    )

        _m_ve_gemini_common_flight_recorder._gemini_debug_log_event(
            self.session_id,
            "ert_image_upload",
            {
                "image_count": total_image_count,
                "image_b64_bytes": total_image_b64_bytes,
                "ert_attached_count": ert_attached_count,
                "upload_failed_count": upload_failed_count,
                "upload_errors": upload_errors,
                "f4_mime_types": f4_mime_types,
                "f4_file_exts": f4_file_exts,
                "f4_file_name_is_abs": bool(f4_all_abs_checks)
                and all(f4_all_abs_checks),
                "f3_keys": sorted(f3_key_set),
                "f3_content_matches_f4": bool(view_file_match_checks)
                and all(view_file_match_checks),
            },
        )

    async def submit_tool_results(
        self,
        messages: Sequence[Any],
        *,
        dsh_sandbox_mode: str = "",
        dsh_approval_policy: str = "",
    ) -> str:
        """Resume a parked run with the DSH tool outputs carried by `role == "tool"` messages."""
        if (
            self._ert_closing
            or self.pq_recovery_exhausted
            or self._ert_cleanup_task is not None
            or self.run.cancellation_state != "NONE"
            or (
                self.run.execution_state == "TERMINAL"
                and self.run.outcome_state not in ("", "NONE", "UNKNOWN")
            )
        ):
            return "send_failed"
        rec = self._robin_reconcile_dsh_tool_outputs(messages)
        remaining_pending = rec.remaining_pending
        pure_ert_absorb_with_remaining = bool(
            rec.status == "ok"
            and rec.ert_touched
            and not rec.frames
            and remaining_pending
        )
        if rec.status != "ok" or (
            rec.ert_touched and not pure_ert_absorb_with_remaining
        ):
            self.last_submitted_ert_frames = []
            self.awaiting_post_tool_progress = False
        if rec.status != "ok":
            return "unmatched"
        self.decoder.role_sent = False
        self.decoder.emitted_reasoning_chars = 0
        self.decoder.emitted_reasoning_text = ""
        self.decoder.emitted_answer_chars = 0
        self.decoder.emitted_answer_text = ""
        self.decoder._pending_leading_ws = ""
        if (
            rec.ert_touched
            and not pure_ert_absorb_with_remaining
            and (rec.frames or rec.ert_absorbed_bg)
        ):
            self.awaiting_post_tool_progress = True
            self.last_tool_submit_monotonic = time.monotonic()
            self.state_updates_at_tool_submit = self.run.state_tape.update_count
            self.progress_at_tool_submit = (
                len(self.run.state_tape.entries),
                len(self.run.answer_projector.committed_text),
            )
        if dsh_sandbox_mode:
            self.run.dsh_sandbox_mode = dsh_sandbox_mode
            if hasattr(self.run.tool_ledger, "dsh_sandbox_mode"):
                self.run.tool_ledger.dsh_sandbox_mode = dsh_sandbox_mode
        if dsh_approval_policy:
            self.run.dsh_approval_policy = dsh_approval_policy
            if hasattr(self.run.tool_ledger, "dsh_approval_policy"):
                self.run.tool_ledger.dsh_approval_policy = dsh_approval_policy
        self.run.execution_state = "WAITING_TOOLS" if remaining_pending else "RUNNING"
        self.run.attachment_state = "TOOL_HANDOFF" if remaining_pending else "STREAMING"
        self.run.finalization_state = "OPEN"
        self.run.thought_projector.mark_new_thought_block()
        # Relay answers settle first: their HTTP waiters must never queue behind the ERT
        # async tail (open stream, flush, retry, rollback).
        if rec.relay_touched:
            self._relay_finalize_tool_submit(rec)
        ert_status = "ok"
        if rec.ert_touched and not pure_ert_absorb_with_remaining:
            if rec.ert_image_frame_items:
                await self._upload_and_patch_ert_image_frames(rec)
                self.last_tool_submit_monotonic = time.monotonic()
            ert_status = await self._finalize_ert_tool_submit(rec)
            if ert_status == "send_failed":
                if rec.relay_deliveries:
                    if rec.relay_step_flags is not None:
                        r_wait, r_to, r_other, r_deliv = rec.relay_step_flags
                        self.run.step_had_wait_agent = bool(
                            self.run.step_had_wait_agent or r_wait
                        )
                        self.run.step_wait_agent_timed_out = bool(
                            self.run.step_wait_agent_timed_out or r_to
                        )
                        self.run.step_had_other_tool = bool(
                            self.run.step_had_other_tool or r_other
                        )
                        self.run.step_had_upstream_delivery = bool(
                            self.run.step_had_upstream_delivery or r_deliv
                        )
                    if rec.notice_attached_channel == "relay":
                        if rec.pending_wait_agent_warn_step > 0:
                            self.run.last_wait_agent_warn_step = (
                                rec.pending_wait_agent_warn_step
                            )
                        if rec.pending_high_watermark_warn_step > 0:
                            self.run.last_high_watermark_warn_step = (
                                rec.pending_high_watermark_warn_step
                            )
                        self.run.step_had_wait_agent = False
                        self.run.step_wait_agent_timed_out = False
                return ert_status
        if rec.pending_step_commit > 0:
            self.run.robin_step_count = rec.pending_step_commit
            if rec.pending_wait_agent_warn_step > 0:
                self.run.last_wait_agent_warn_step = rec.pending_wait_agent_warn_step
            if rec.pending_high_watermark_warn_step > 0:
                self.run.last_high_watermark_warn_step = (
                    rec.pending_high_watermark_warn_step
                )
            if rec.clear_step_flags:
                self.run.step_had_wait_agent = False
                self.run.step_wait_agent_timed_out = False
                self.run.step_had_other_tool = False
                self.run.step_had_upstream_delivery = False
        elif rec.pending_step_flags is not None:
            p_wait, p_to, p_other, p_deliv = rec.pending_step_flags
            self.run.step_had_wait_agent = p_wait
            self.run.step_wait_agent_timed_out = p_to
            self.run.step_had_other_tool = p_other
            self.run.step_had_upstream_delivery = p_deliv
        if rec.synth_tool_deltas:
            for idx, d_item in enumerate(rec.synth_tool_deltas):
                d_item["index"] = idx
            synth_chunk = self.decoder._make_chunk(
                {"tool_calls": rec.synth_tool_deltas}
            )
            await self.mux_queue.put(("ert_chunks", [synth_chunk]))
        if not remaining_pending and self.tools_resumed_event is not None:
            self.tools_resumed_event.set()
        _m_ve_gemini_common_store.get_dsh_store().save_run(self.run)
        return "ok"

    async def _finalize_ert_tool_submit(
        self, rec: _m_ve_gemini_robin_tool_ledger._RobinToolOutputReconcile
    ) -> str:
        """ERT finalizer: step bookkeeping, frame delivery and `send_failed` rollback.

        Only runs when the batch carried ERT output, so a Relay-only submission can never
        reset ERT step counters, post-tool snapshots or the outbound ERT frame queue.
        """

        def _restore_consumed_notices(notices_to_restore: list[str]) -> None:
            if not notices_to_restore:
                return
            merged: list[str] = []
            for n in (*notices_to_restore, *self.run.pending_spliced_user_notices):
                n_s = n.strip()
                if n_s and n_s not in merged:
                    merged.append(n_s)
            self.run.pending_spliced_user_notices = merged

        if self._is_ert_closing():
            self.last_submitted_ert_frames = []
            self.awaiting_post_tool_progress = False
            for _rec_tc_id, rec_inv, prev_st, prev_res, _ in rec.frame_records:
                if rec_inv is not None and prev_st:
                    rec_inv.status = prev_st
                    rec_inv.result_str = prev_res
                    if rec_inv.bg_parent_inv is not None:
                        rec_inv.bg_parent_inv.result_str = prev_res
            all_consumed: list[str] = []
            for f_idx in sorted(rec.consumed_spliced_notices_by_frame_idx):
                all_consumed.extend(rec.consumed_spliced_notices_by_frame_idx[f_idx])
            _restore_consumed_notices(all_consumed)
            return "send_failed"
        step_state_snapshot: (
            tuple[int, int, int, bool, bool, int, float, int, bool] | None
        ) = None
        if not rec.remaining_ert:
            step_state_snapshot = (
                int(getattr(self.decoder, "step_announced_count", 0) or 0),
                int(getattr(self.decoder, "step_wakeup_announced_count", 0) or 0),
                int(getattr(self.decoder, "step_ert_received_count", 0) or 0),
                bool(getattr(self.decoder, "step_ert_received_any", False)),
                bool(getattr(self.decoder, "step_ert_wakeup_done", False)),
                int(getattr(self.decoder, "step_ert_wakeup_attempts", 0) or 0),
                float(
                    getattr(self.decoder, "step_unmatched_pq_tool_monotonic", 0.0)
                    or 0.0
                ),
                int(getattr(self.decoder, "step_announced_ert_gen", 0) or 0),
                bool(getattr(self.decoder, "step_cross_gen_unmatched_logged", False)),
            )
            step_ann = step_state_snapshot[0]
            step_wakeup_ann = step_state_snapshot[1]
            step_rec = step_state_snapshot[2]
            step_ert_wakeup_done = step_state_snapshot[4]
            wakeup_attempts = step_state_snapshot[5]
            was_wakeup_cycle = step_ert_wakeup_done or (step_wakeup_ann > 0)
            effective_step_ann = max(step_ann, step_wakeup_ann)
            if (
                not self.run.relay_mode
                and effective_step_ann > step_rec
                and ((not was_wakeup_cycle) or (step_rec > 0 and wakeup_attempts < 2))
            ):
                # Only a subset of the concurrent tools announced in this ProcessQuery step
                # arrived on ERT before DSH returned the first tool batch; scope the remaining
                # deficit to this step and allow bounded wakeup recovery.
                self.decoder.step_announced_count = effective_step_ann - step_rec
                self.decoder.step_wakeup_announced_count = 0
                self.decoder.step_ert_received_count = 0
                self.decoder.step_ert_wakeup_done = False
                self.decoder.step_unmatched_pq_tool_monotonic = time.monotonic()
                self._ert_last_ping_alive_monotonic = 0.0
                if not was_wakeup_cycle:
                    self.decoder.step_ert_wakeup_attempts = 0
            else:
                self.decoder.step_announced_count = 0
                self.decoder.step_wakeup_announced_count = 0
                self.decoder.step_ert_received_count = 0
                self.decoder.step_ert_received_any = False
                self.decoder.step_ert_wakeup_done = False
                self.decoder.step_ert_wakeup_attempts = 0
                self.decoder.step_unmatched_pq_tool_monotonic = 0.0
                self.decoder.step_announced_ert_gen = 0
                self.decoder.step_cross_gen_unmatched_logged = False
                self._ert_last_ping_alive_monotonic = 0.0
        frames = rec.frames
        if frames:
            self.last_submitted_ert_frames = list(frames)
            self.decoder.pending_ert_outbound_frames.extend(frames)
            for f_idx, f_bytes in enumerate(frames):
                notice_meta = rec.frame_notice_meta_by_idx.get(f_idx)
                if notice_meta is not None:
                    self._ert_frame_notice_meta[id(f_bytes)] = notice_meta
                if f_idx < len(rec.frame_records):
                    f_tc_id, f_inv, _, _, _ = rec.frame_records[f_idx]
                    w_id = (
                        str(f_inv.wire_call_id).strip()
                        if f_inv is not None and f_inv.wire_call_id
                        else str(f_tc_id or "").strip()
                    )
                    if w_id:
                        self._ert_frame_wire_call_ids[id(f_bytes)] = [w_id]
        conv_id = self.conversation_id or self.decoder.conversation_id
        if (
            self.ert_response is None
            and conv_id
            and frames
            and not self._is_ert_closing()
        ):
            await self.ensure_ert_and_presence(conv_id)
        if self.decoder.pending_ert_outbound_frames and not self._is_ert_closing():
            await self.flush_pending_ert_outbound()
        if frames:
            unsent_records = [
                rec_item
                for rec_item in rec.frame_records
                if any(
                    q is rec_item[4] for q in self.decoder.pending_ert_outbound_frames
                )
            ]
            if unsent_records and not self._is_ert_closing():
                await self.flush_pending_ert_outbound()
                unsent_records = [
                    rec_item
                    for rec_item in rec.frame_records
                    if any(
                        q is rec_item[4]
                        for q in self.decoder.pending_ert_outbound_frames
                    )
                ]
            unsent_frame_ids = {id(rec_item[4]) for rec_item in unsent_records}
            if (
                rec.downgrade_notice_channel == "ert"
                and 0 <= rec.downgrade_notice_frame_idx < len(rec.frame_records)
                and id(rec.frame_records[rec.downgrade_notice_frame_idx][4])
                not in unsent_frame_ids
            ):
                self.run.model_downgrade_notice_delivered = True
            if unsent_records:
                for fid in unsent_frame_ids:
                    self._ert_frame_notice_meta.pop(fid, None)
                    self._ert_frame_wire_call_ids.pop(fid, None)
                self.decoder.pending_ert_outbound_frames = [
                    q
                    for q in self.decoder.pending_ert_outbound_frames
                    if id(q) not in unsent_frame_ids
                ]
                if step_state_snapshot is not None and len(unsent_records) == len(
                    rec.frame_records
                ):
                    (
                        self.decoder.step_announced_count,
                        self.decoder.step_wakeup_announced_count,
                        self.decoder.step_ert_received_count,
                        self.decoder.step_ert_received_any,
                        self.decoder.step_ert_wakeup_done,
                        self.decoder.step_ert_wakeup_attempts,
                        self.decoder.step_unmatched_pq_tool_monotonic,
                        self.decoder.step_announced_ert_gen,
                        self.decoder.step_cross_gen_unmatched_logged,
                    ) = step_state_snapshot
                self.last_submitted_ert_frames = []
                self.awaiting_post_tool_progress = False
                unsent_tc_ids: set[str] = set()
                for rec_tc_id, rec_inv, prev_st, prev_res, _ in unsent_records:
                    if rec_tc_id:
                        unsent_tc_ids.add(rec_tc_id)
                    if rec_inv is not None and prev_st:
                        rec_inv.status = prev_st
                        rec_inv.result_str = prev_res
                        if rec_inv.bg_parent_inv is not None:
                            rec_inv.bg_parent_inv.result_str = prev_res
                unsent_consumed: list[str] = []
                for f_idx in sorted(rec.consumed_spliced_notices_by_frame_idx):
                    if (
                        0 <= f_idx < len(rec.frame_records)
                        and id(rec.frame_records[f_idx][4]) in unsent_frame_ids
                    ):
                        unsent_consumed.extend(
                            rec.consumed_spliced_notices_by_frame_idx[f_idx]
                        )
                _restore_consumed_notices(unsent_consumed)
                if not self._is_ert_closing():
                    restored_pending = [
                        tc
                        for tc in rec.pending_before
                        if str(tc.get("id") or "").strip() in unsent_tc_ids
                    ] + list(rec.remaining_pending)
                    for idx, tc in enumerate(restored_pending):
                        tc["index"] = idx
                    self.decoder.pending_tool_calls = restored_pending
                    self.pending_tool_calls = list(restored_pending)
                    self.decoder.finish_reason = (
                        "tool_calls" if restored_pending else None
                    )
                    self.run.execution_state = (
                        "WAITING_TOOLS" if restored_pending else "RUNNING"
                    )
                    self.run.attachment_state = (
                        "TOOL_HANDOFF" if restored_pending else "STREAMING"
                    )
                    _m_ve_gemini_common_store.get_dsh_store().save_run(self.run)
                return "send_failed"
        return "ok"

    def _relay_finalize_tool_submit(
        self, rec: _m_ve_gemini_robin_tool_ledger._RobinToolOutputReconcile
    ) -> None:
        """Relay finalizer: write each MCP result back to its waiting HTTP request."""
        dg_carrier_settled = False
        for idx_r, delivery in enumerate(rec.relay_deliveries):
            inv = delivery.inv
            ctx = inv.relay_carrier_ctx if delivery.carrier else inv.relay_ctx
            job_id = str((ctx or {}).get("relay_job_id") or "")
            if delivery.carrier:
                inv.relay_carrier_ctx = {}
            settled = _m_ve_gemini_robin_relay_client._relay_settle(
                job_id,
                delivery.result_dict,
                is_error=delivery.is_error,
                images=delivery.images or None,
            )
            if (
                rec.downgrade_notice_channel == "relay"
                and idx_r == rec.downgrade_notice_frame_idx
                and bool(settled)
            ):
                dg_carrier_settled = True
        if dg_carrier_settled:
            self.run.model_downgrade_notice_delivered = True

    # ------------------------------------------------------------------
    # Relay adapter (public MCP HTTP channel)
    # ------------------------------------------------------------------

    async def _relay_dispatch_tool_call(
        self,
        tool_name: str,
        tool_args: dict[str, Any],
        job_id: str,
        ctx: dict[str, str],
    ) -> tuple[
        _m_ve_gemini_robin_tool_ledger._RobinToolInvocation | None,
        _m_ve_gemini_robin_tool_ledger._RobinLocalToolResult | None,
    ]:
        """Register one Relay `tools/call` and push its DSH delta into the live SSE queue.

        Runs on the actor's own loop: `pending_tool_calls` and `mux_queue` belong to it.
        Never touches ERT counters, ERT dedupe sets or `pending_ert_outbound_frames`.
        """
        ledger = self.run.tool_ledger
        wire_id = str(ctx.get("relay_wire_call_id") or "").strip()

        def _sync_relay_wire_accounting() -> None:
            if wire_id:
                self.decoder.relay_announced_call_ids.add(wire_id)
                if (
                    wire_id in self.decoder.announced_client_tool_ids
                    and wire_id not in self.decoder.ert_seen_wire_call_ids
                ):
                    self.decoder.announced_client_tool_ids.discard(wire_id)
                    self.decoder.step_announced_count = max(
                        0, self.decoder.step_announced_count - 1
                    )
                    if (
                        int(
                            getattr(self.decoder, "step_wakeup_announced_count", 0) or 0
                        )
                        > 0
                    ):
                        self.decoder.step_wakeup_announced_count = max(
                            0,
                            int(
                                getattr(
                                    self.decoder,
                                    "step_wakeup_announced_count",
                                    0,
                                )
                                or 0
                            )
                            - 1,
                        )
                    if (
                        max(
                            self.decoder.step_announced_count,
                            int(
                                getattr(
                                    self.decoder,
                                    "step_wakeup_announced_count",
                                    0,
                                )
                                or 0
                            ),
                        )
                        <= self.decoder.step_ert_received_count
                    ):
                        self.decoder.step_unmatched_pq_tool_monotonic = 0.0
                        self.decoder.step_announced_ert_gen = 0
                        self.decoder.step_cross_gen_unmatched_logged = False
                        self._ert_last_ping_alive_monotonic = 0.0
            else:
                self.run.relay_mode = True

        if ledger.has_active_delivered_wait_agent(
            self.decoder.pending_tool_calls,
            self.decoder.delivered_tool_call_ids,
            run_execution_state=self.run.execution_state,
            run_attachment_state=self.run.attachment_state,
        ):
            _sync_relay_wire_accounting()
            return (
                None,
                _m_ve_gemini_robin_tool_ledger._RobinLocalToolResult(
                    name=tool_name,
                    response_dict=_m_ve_gemini_robin_payload._robin_build_wait_agent_blocking_dict(
                        orig_name=tool_name
                    ),
                ),
            )

        inv, local = _m_ve_gemini_robin_tool_ledger._robin_register_dsh_tool_call(
            ledger,
            source="relay",
            public_id=job_id,
            orig_name=tool_name,
            raw_args=tool_args,
            relay_ctx=ctx,
        )
        if local is not None or inv is None:
            if (
                local is not None
                and str(local.response_dict.get("status") or "")
                != "wait_agent_blocking"
                and not self.decoder.pending_tool_calls
            ):
                self.run.robin_step_count += 1
            return None, local
        _sync_relay_wire_accounting()
        chunks = self.decoder._robin_ingest_dsh_tool_calls([inv])
        self.pending_tool_calls = list(self.decoder.pending_tool_calls)
        if chunks:
            await self.mux_queue.put(("ert_chunks", chunks))
        _m_ve_gemini_common_flight_recorder._gemini_debug_log_event(
            self.session_id,
            "relay_tool_dispatch",
            {
                "run_id": self.run.run_id,
                "job_id": job_id,
                "tool": inv.dsh_tool_name,
                "source": inv.source,
                "wire_call_id_present": bool(wire_id),
                "routed_by": str(ctx.get("relay_routed_by") or ""),
            },
        )
        return inv, None

    async def _relay_dispatch_command_status(
        self, tool_args: dict[str, Any], job_id: str, ctx: dict[str, str]
    ) -> tuple[dict[str, Any] | None, str]:
        """Handle a Relay `command_status` carrier without creating a new invocation.

        Returns `(immediate_result_dict, state)`; `state` is one of `done`, `running`,
        `dispatched`, `carrier` or `error`. `dispatched` / `carrier` mean the answer will
        arrive later through the wait table for this request.
        """
        ledger = self.run.tool_ledger
        cmd_id = str(
            tool_args.get("CommandId") or tool_args.get("command_id") or ""
        ).strip()
        raw_chars = (
            tool_args.get("OutputCharacterCount")
            if "OutputCharacterCount" in tool_args
            else tool_args.get("output_character_count")
        )
        out_chars = 0
        if raw_chars is not None:
            try:
                out_chars = max(
                    0,
                    min(
                        int(raw_chars),
                        _m_ve_gemini_common_models.GEMINI_ROBIN_COMMAND_OUTPUT_MAX_CHARS,
                    ),
                )
            except (TypeError, ValueError):
                out_chars = 0
        raw_wait = (
            tool_args.get("WaitDurationSeconds")
            if "WaitDurationSeconds" in tool_args
            else tool_args.get("wait_duration_seconds")
        )
        try:
            wait_sec = float(raw_wait) if raw_wait is not None else 10.0
        except (TypeError, ValueError):
            wait_sec = 10.0
        bg_inv = ledger.find_background_invocation(cmd_id, source="relay")
        if bg_inv is None:
            not_found = (
                f"No background command found for CommandId={cmd_id!r}."
                if cmd_id
                else "No active background command found."
            )
            if not self.decoder.pending_tool_calls:
                self.run.robin_step_count += 1
            return (
                {"command_id": cmd_id, "status": "error", "error": not_found},
                "error",
            )
        if not bg_inv.bg_command_id:
            bg_inv.bg_command_id = cmd_id or str(uuid.uuid4()).upper()
        if out_chars > 0:
            bg_inv.carrier_output_char_count = out_chars
        if bg_inv.status == "REPORTED":
            done_dict = ledger._build_command_status_result_dict(
                bg_inv,
                call_name="command_status",
                mcp_tool_name="command_status",
                max_output_chars=out_chars or bg_inv.carrier_output_char_count,
                done=True,
            )
            _m_ve_gemini_common_store._robin_record_sent_tool_tokens(
                job_id,
                _m_ve_gemini_common_store._robin_estimate_ert_tool_output_tokens(
                    json.dumps(done_dict, ensure_ascii=False),
                    bg_inv.dsh_tool_name,
                ),
            )
            bg_inv.bg_done_delivered = True
            if not self.decoder.pending_tool_calls:
                self.run.robin_step_count += 1
            return done_dict, "done"
        if bg_inv.bg_job_id:
            bg_inv.status = "BACKGROUNDED"
            wait_ms = (
                min(
                    max(500, int(wait_sec * 1000.0)),
                    _m_ve_core_config.GEMINI_ROBIN_DSH_BASH_MAX_TIMEOUT_MS,
                )
                if wait_sec > 0.0
                else 500
            )
            pub_id = f"call_jobout_{uuid.uuid4().hex[:12]}"
            poll_inv = _m_ve_gemini_robin_tool_ledger._RobinToolInvocation(
                invocation_id=f"inv_{uuid.uuid4().hex[:12]}",
                run_id=ledger.run_id,
                wire_call_id="",
                wire_call_id_present=True,
                public_tool_call_id=pub_id,
                orig_call_name="command_status",
                dsh_tool_name="job_output",
                orig_args=dict(tool_args),
                adapted_args=ledger._adapt_bg_job_call_args(
                    "job_output",
                    bg_inv.bg_job_id,
                    wait=bool(wait_sec > 0.0),
                    timeout_ms=wait_ms,
                ),
                mcp_server=bg_inv.mcp_server,
                mcp_tool="command_status",
                status="DISPATCHED",
                bg_command_id=bg_inv.bg_command_id,
                bg_job_id=bg_inv.bg_job_id,
                carrier_call_id="",
                carrier_call_id_present=True,
                carrier_call_name="command_status",
                carrier_mcp_tool="command_status",
                carrier_output_char_count=out_chars or bg_inv.carrier_output_char_count,
                carrier_dispatched_monotonic=time.monotonic(),
                carrier_wait_duration_seconds=wait_sec,
                bg_parent_inv=bg_inv,
                source="relay",
                relay_carrier_ctx=dict(ctx),
            )
            ledger.invocations[poll_inv.invocation_id] = poll_inv
            ledger.by_public_id[pub_id] = poll_inv
            if not str(bg_inv.relay_ctx.get("relay_wire_call_id") or "").strip():
                self.run.relay_mode = True
            chunks = self.decoder._robin_ingest_dsh_tool_calls([poll_inv])
            self.pending_tool_calls = list(self.decoder.pending_tool_calls)
            if chunks:
                await self.mux_queue.put(("ert_chunks", chunks))
            return None, "dispatched"
        if bg_inv.relay_carrier_ctx:
            if not self.decoder.pending_tool_calls:
                self.run.robin_step_count += 1
            return (
                {
                    "command_id": bg_inv.bg_command_id,
                    "status": "error",
                    "error": (
                        "Another command_status request for this command is still in "
                        "flight; wait for it to return before polling again."
                    ),
                },
                "error",
            )
        bg_inv.status = "BACKGROUNDED"
        bg_inv.relay_carrier_ctx = dict(ctx)
        bg_inv.carrier_call_name = "command_status"
        bg_inv.carrier_mcp_tool = "command_status"
        bg_inv.carrier_call_id = ""
        bg_inv.carrier_call_id_present = True
        bg_inv.carrier_wait_duration_seconds = wait_sec
        bg_inv.carrier_dispatched_monotonic = time.monotonic()
        if out_chars > 0:
            bg_inv.carrier_output_char_count = out_chars
        if wait_sec <= 0.0 and not bg_inv.bg_job_id:
            running_dict = ledger._build_command_status_result_dict(
                bg_inv,
                call_name="command_status",
                mcp_tool_name="command_status",
                max_output_chars=bg_inv.carrier_output_char_count,
                done=False,
            )
            _m_ve_gemini_common_store._robin_record_sent_tool_tokens(
                job_id,
                _m_ve_gemini_common_store._robin_estimate_ert_tool_output_tokens(
                    json.dumps(running_dict, ensure_ascii=False),
                    bg_inv.dsh_tool_name,
                ),
            )
            bg_inv.relay_carrier_ctx = {}
            bg_inv.carrier_call_name = ""
            bg_inv.carrier_mcp_tool = ""
            if not self.decoder.pending_tool_calls:
                self.run.robin_step_count += 1
            return running_dict, "running"
        # No background job id yet: wait up to `wait_sec` for the original call's `role:tool`.
        return None, "carrier"

    async def _relay_release_carrier(
        self, job_id: str, *, build_snapshot: bool = False
    ) -> dict[str, Any] | None:
        """Release a Relay `command_status` carrier on abort or `WaitDurationSeconds` expiry."""
        ledger = getattr(self.run, "tool_ledger", None)
        if ledger is None or not job_id:
            return None
        for inv in ledger._source_candidates("relay"):
            if str((inv.relay_carrier_ctx or {}).get("relay_job_id") or "") != job_id:
                continue
            max_chars = inv.carrier_output_char_count
            inv.relay_carrier_ctx = {}
            inv.carrier_call_name = ""
            inv.carrier_mcp_tool = ""
            inv.carrier_call_id = ""
            inv.carrier_dispatched_monotonic = 0.0
            inv.carrier_wait_duration_seconds = 0.0
            if inv.bg_parent_inv is not None:
                inv.status = "REPORTED"
                inv.bg_done_delivered = True
                poll_pub_id = str(inv.public_tool_call_id or "").strip()
                if poll_pub_id:
                    removed_poll = self._retire_pending_tool_call(
                        poll_pub_id,
                        reason="relay_release_carrier",
                        terminal_status="REPORTED",
                    )
                    if removed_poll:
                        remaining_dec = self.decoder.pending_tool_calls
                        self.decoder.finish_reason = (
                            "tool_calls" if remaining_dec else None
                        )
                        if not remaining_dec:
                            self._commit_step_on_pending_drained()
                            if self.run.execution_state != "TERMINAL":
                                self.run.execution_state = "RUNNING"
                            if self.run.attachment_state not in (
                                "TOOL_HANDOFF",
                                "CLOSED",
                            ):
                                self.run.attachment_state = "STREAMING"
                            if self.tools_resumed_event is not None:
                                self.tools_resumed_event.set()
                        _m_ve_gemini_common_store.get_dsh_store().save_run(self.run)
            if not build_snapshot:
                return None
            snap_inv = inv.bg_parent_inv or inv
            done = snap_inv.status == "REPORTED"
            result_dict = ledger._build_command_status_result_dict(
                snap_inv,
                call_name="command_status",
                mcp_tool_name="command_status",
                max_output_chars=max_chars,
                done=done,
            )
            if done:
                snap_inv.bg_done_delivered = True
            _m_ve_gemini_common_store._robin_record_sent_tool_tokens(
                job_id,
                _m_ve_gemini_common_store._robin_estimate_ert_tool_output_tokens(
                    json.dumps(result_dict, ensure_ascii=False),
                    inv.dsh_tool_name,
                ),
            )
            return result_dict
        return None

    async def _relay_try_background(
        self, inv: _m_ve_gemini_robin_tool_ledger._RobinToolInvocation
    ) -> dict[str, Any] | None:
        """Promote a still-running Relay call to a background job (same rule as ERT)."""
        if inv.status != "DISPATCHED":
            return None
        if not _m_ve_gemini_robin_tool_ledger._RobinToolLedger._is_backgroundable_invocation(
            inv
        ):
            return None
        inv.status = "BACKGROUNDED"
        if not inv.bg_command_id:
            inv.bg_command_id = str(uuid.uuid4()).upper()
        _m_ve_gemini_common_store.get_dsh_store().save_run(self.run)
        handoff_dict = self.run.tool_ledger._build_background_handoff_dict(inv)
        if inv.public_tool_call_id:
            _m_ve_gemini_common_store._robin_record_sent_tool_tokens(
                inv.public_tool_call_id,
                _m_ve_gemini_common_store._robin_estimate_ert_tool_output_tokens(
                    json.dumps(handoff_dict, ensure_ascii=False),
                    inv.dsh_tool_name,
                ),
            )
        return handoff_dict

    def _commit_step_on_pending_drained(self) -> None:
        """Finalize any partial step when the last pending tool leaves via abort or carrier release."""
        if self.run.step_had_upstream_delivery:
            self.run.robin_step_count += 1
        self.run.step_had_wait_agent = False
        self.run.step_wait_agent_timed_out = False
        self.run.step_had_other_tool = False
        self.run.step_had_upstream_delivery = False

    async def _relay_abort_tool_call(self, job_id: str) -> None:
        """Remove an aborted Relay `tools/call` from pending state so it cannot deadlock the run."""
        if not job_id:
            return
        removed = self._retire_pending_tool_call(
            job_id, reason="relay_abort", terminal_status="REPORTED"
        )
        if removed:
            remaining = self.decoder.pending_tool_calls
            self.decoder.finish_reason = "tool_calls" if remaining else None
            if not remaining:
                self._commit_step_on_pending_drained()
                if self.run.execution_state != "TERMINAL":
                    self.run.execution_state = "RUNNING"
                if self.run.attachment_state not in ("TOOL_HANDOFF", "CLOSED"):
                    self.run.attachment_state = "STREAMING"
                if self.tools_resumed_event is not None:
                    self.tools_resumed_event.set()
            else:
                await self.mux_queue.put(("ert_chunks", []))
            _m_ve_gemini_common_store.get_dsh_store().save_run(self.run)

    def _relay_cancel_pending(self, reason: str = "cancelled") -> None:
        """Cancel Relay invocations of this actor and answer their waiting HTTP requests."""
        ledger = getattr(self.run, "tool_ledger", None)
        if ledger is None:
            return
        for inv in ledger._source_candidates("relay"):
            if inv.status not in ("DISPATCHED", "BACKGROUNDED"):
                continue
            ctx = inv.relay_carrier_ctx or inv.relay_ctx
            job_id = str((ctx or {}).get("relay_job_id") or "")
            inv.relay_carrier_ctx = {}
            retire_id = str(inv.public_tool_call_id or job_id or "").strip()
            if retire_id:
                self._retire_pending_tool_call(
                    retire_id, reason=reason, terminal_status="REPORTED"
                )
            else:
                inv.status = "REPORTED"
            _m_ve_gemini_robin_relay_client._relay_settle(
                job_id,
                {
                    "status": "error",
                    "error": f"Tool call was {reason} before it produced a result.",
                },
                is_error=True,
            )

    async def _rollover_ert_stream(self, *, timeout_s: float | None = None) -> bool:
        """Close the current ERT stream and immediately open a fresh ERT stream on the shared HTTP/2 connection."""
        if not self.decoder.conversation_id or self._is_ert_closing():
            return False
        old_pump = self.ert_pump_task
        if (
            old_pump is not None
            and not old_pump.done()
            and old_pump is not asyncio.current_task()
        ):
            old_pump.cancel()
            try:
                await old_pump
            except (asyncio.CancelledError, Exception):
                pass
            self.ert_pump_task = None
        if self._is_ert_closing():
            return False
        self.decoder.on_ert_stream_rollover()
        self.run.ert_transport_state = "ROLLING_OVER"
        eff_timeout = (
            max(0.05, float(timeout_s))
            if timeout_s is not None
            else self._effective_pq_resume_timeout()
        )
        try:
            ert_resp, ert_iter, open_err_out = await self._ensure_ert_stream_connected(
                timeout_s=eff_timeout,
                force_reconnect=True,
            )
        except asyncio.CancelledError:
            cur_task = asyncio.current_task()
            if self._is_ert_closing() and (
                cur_task is None or cur_task.cancelling() == 0
            ):
                return False
            raise
        if self._is_ert_closing() or ert_resp is None or ert_iter is None:
            if open_err_out.get("timed_out"):
                _llm_log.warning(
                    "Robin ERT rollover stream open timed out after %.1fs (run=%s)",
                    eff_timeout,
                    self.run.run_id,
                )
            return False
        async with self._get_ert_open_lock():
            if self._is_ert_closing():
                return False
            if (
                self.has_robin_tools
                and self.ert_iterator is not None
                and (self.ert_pump_task is None or self.ert_pump_task.done())
            ):
                self.ert_pump_task = asyncio.create_task(
                    self._ert_driver_loop(self.ert_iterator)
                )
        return True

    def _pq_handle_stream_exception(
        self, pq_exc: Exception
    ) -> _m_ve_gemini_robin_pq_recovery._RobinPqFault | None:
        """Classify PQ stream exception. Returns None for TURN_ALREADY_FINISHED, fault for recovery, or raises."""
        resp_hdrs = getattr(self.response, "headers", None) or {}
        raw_gs = resp_hdrs.get("grpc-status")
        resp_gs: int | None = None
        if raw_gs is not None and str(raw_gs).strip():
            try:
                resp_gs = int(str(raw_gs).strip())
            except (TypeError, ValueError):
                resp_gs = None
        fault = _m_ve_gemini_robin_pq_recovery._robin_classify_pq_fault(
            pq_exc, grpc_status=resp_gs
        )
        ctx = self._build_pq_run_context(attempt=0, elapsed_recovery_s=0.0)
        plan = _m_ve_gemini_robin_pq_recovery._robin_plan_pq_recovery(fault, ctx)
        if fault.kind == "TURN_ALREADY_FINISHED":
            self.resume_turn_already_finished = True
            self._log_pq_recovery_decision(
                fault, ctx, plan, outcome="turn_already_finished"
            )
            _m_ve_gemini_common_flight_recorder._gemini_debug_log_event(
                self.session_id,
                "pq_resume_turn_already_finished",
                {
                    "run_id": self.run.run_id,
                    "conversation_id": self.decoder.conversation_id,
                    "request_id": self.decoder.request_id,
                    "error": str(pq_exc),
                },
            )
            return None
        if (
            plan.action in ("RESUME_WITH_BACKOFF", "RECONCILE_THEN_RESUME")
            and not self.decoder.is_completed
            and self.run.execution_state != "TERMINAL"
        ):
            self._log_pq_recovery_decision(
                fault, ctx, plan, outcome="entering_recovery"
            )
            _m_ve_gemini_common_flight_recorder._gemini_debug_log_event(
                self.session_id,
                "pq_transient_stream_error",
                {
                    "run_id": self.run.run_id,
                    "conversation_id": self.decoder.conversation_id
                    or self.run.conversation_id,
                    "request_id": self.decoder.request_id or self.run.request_id,
                    "fault_kind": fault.kind,
                    "rule_id": fault.rule_id,
                    "error": str(pq_exc),
                },
            )
            return fault
        self._log_pq_recovery_decision(fault, ctx, plan, outcome="propagated_to_pq_err")
        raise _m_ve_gemini_robin_pq_recovery._RobinPqFaultError(
            str(pq_exc), fault=fault
        ) from pq_exc

    def _pq_scan_initial_identities(
        self, raw_bytes: bytes, id_scan_buf: bytearray
    ) -> None:
        if self.run.conversation_id and self.run.request_id:
            return
        import zlib as _zlib_mod

        id_scan_buf.extend(raw_bytes)
        try:
            scan_frames = _m_ve_gemini_common_protobuf._robin_unpack_grpc_frames(
                id_scan_buf
            )
        except (_zlib_mod.error, EOFError, OSError):
            id_scan_buf.clear()
            return
        for scan_fr in scan_frames:
            p_id = _m_ve_gemini_robin_projectors._robin_parse_process_query_response(
                scan_fr
            )
            if p_id.get("conversation_id"):
                cid_s = str(p_id["conversation_id"])
                self.conversation_id = cid_s
                self.decoder.conversation_id = cid_s
                self.run.conversation_id = cid_s
            if p_id.get("request_id"):
                rid_s = str(p_id["request_id"])
                self.request_id = rid_s
                self.decoder.request_id = rid_s
                self.run.request_id = rid_s
            if p_id.get("response_id"):
                rcid_s = str(p_id["response_id"])
                self.response_id = rcid_s
                self.decoder.response_id = rcid_s
                self.run.response_id = rcid_s
        if (
            self.run.conversation_id
            and self.run.request_id
            and self.run.identity_ready_event is not None
        ):
            if self.run.submission_state in ("PREPARED", "SENT"):
                self.run.submission_state = "IDENTIFIED"
            self.run.identity_ready_event.set()

    async def _pq_pump_single_stream_iteration(
        self,
        *,
        cur_iter: object,
        use_rollover_watchdog: bool,
        next_rollover_deadline: float,
        in_unplanned_reconnect: bool,
        id_scan_buf: bytearray,
        progress_at_stream_open: tuple[int, int],
        live_max_at_stream_open: int,
        recovery_wait_task: asyncio.Task[bool] | None,
    ) -> tuple[
        str,
        object,
        float,
        bool,
        tuple[int, int],
        int,
        asyncio.Task[bool] | None,
        _m_ve_gemini_robin_pq_recovery._RobinPqFault | None,
    ]:
        """Pump one ProcessQuery stream segment until finished or EOF/fault."""
        caller_recovery_wait_task = recovery_wait_task
        abnormal_exit = False
        next_pq_task: asyncio.Task[bytes] | None = None
        prepare_rollover_task: (
            asyncio.Task[_m_ve_gemini_robin_h2_mux._RobinHTTP2Response | None] | None
        ) = None
        stub_rollover_task: asyncio.Task[bool] | None = None
        stub_old_resp: object | None = None
        stub_old_opened: float | None = None
        rollover_mode = ""
        rollover_planned_reason = ""
        rollover_deadline: float | None = None
        rollover_failures = 0
        pending_new_resp: _m_ve_gemini_robin_h2_mux._RobinHTTP2Response | None = None
        active_recovery_fault: _m_ve_gemini_robin_pq_recovery._RobinPqFault | None = (
            None
        )

        def _can_rollover() -> bool:
            return (
                self.run.execution_state != "TERMINAL"
                and self.run.cancellation_state == "NONE"
                and not self.decoder.is_completed
                and not self.resume_turn_already_finished
                and not self.run.superseded_by_steer
                and not self.run.steer_pending
            )

        try:
            while True:
                active_rollover_task: (
                    asyncio.Task[_m_ve_gemini_robin_h2_mux._RobinHTTP2Response | None]
                    | asyncio.Task[bool]
                    | None
                ) = (
                    prepare_rollover_task
                    if prepare_rollover_task is not None
                    else stub_rollover_task
                )
                if (
                    use_rollover_watchdog
                    and active_rollover_task is None
                    and _can_rollover()
                    and time.monotonic() >= next_rollover_deadline
                ):
                    if self.decoder.conversation_id and self.decoder.request_id:
                        rollover_planned_reason = f"planned_{int(round(_m_ve_core_config.GEMINI_PQ_ROLLOVER_SECONDS))}s"
                        use_prepare = (
                            type(self)._rollover_pq_stream
                            is _RobinRunActor._rollover_pq_stream
                            and "_rollover_pq_stream" not in self.__dict__
                        )
                        if use_prepare:
                            rollover_mode = "prepare"
                            eff_timeout = self._effective_pq_resume_timeout()
                            rollover_deadline = time.monotonic() + eff_timeout
                            prepare_rollover_task = asyncio.create_task(
                                self._prepare_pq_rollover_stream(
                                    timeout_s=eff_timeout,
                                    avoid_mux=self._last_pq_rollover_failed_mux,
                                    reason=rollover_planned_reason,
                                )
                            )
                            active_rollover_task = prepare_rollover_task
                        else:
                            rollover_mode = "legacy_stub"
                            rollover_deadline = None
                            stub_old_resp = self.response
                            stub_old_opened = self.pq_opened_monotonic
                            stub_rollover_task = asyncio.create_task(
                                self._call_rollover_pq_stream(
                                    avoid_mux=self._last_pq_rollover_failed_mux,
                                    reason=rollover_planned_reason,
                                )
                            )
                            active_rollover_task = stub_rollover_task
                    else:
                        next_rollover_deadline = time.monotonic() + float(
                            _m_ve_core_config._ROBIN_PQ_ROLLOVER_DEFER_POLL_SECONDS
                        )

                if next_pq_task is None:
                    next_pq_task = _m_ve_gemini_robin_payload._robin_start_anext_future(
                        cur_iter
                    )
                if recovery_wait_task is None and self.recovery_event is not None:
                    recovery_wait_task = asyncio.create_task(self.recovery_event.wait())
                pq_task: asyncio.Task[bytes] = next_pq_task
                wait_set: set[
                    asyncio.Task[bytes]
                    | asyncio.Task[bool]
                    | asyncio.Task[_m_ve_gemini_robin_h2_mux._RobinHTTP2Response | None]
                ] = {pq_task}
                if recovery_wait_task is not None:
                    wait_set.add(recovery_wait_task)
                if prepare_rollover_task is not None:
                    wait_set.add(prepare_rollover_task)
                elif stub_rollover_task is not None:
                    wait_set.add(stub_rollover_task)

                idle_cap = 0.0
                if use_rollover_watchdog:
                    if active_rollover_task is not None or not _can_rollover():
                        wait_timeout: float | None = None
                    else:
                        wait_timeout = max(
                            0.0, next_rollover_deadline - time.monotonic()
                        )
                else:
                    idle_cap = self._effective_non_watchdog_idle_cap()
                    wait_timeout = idle_cap

                done, _ = await asyncio.wait(
                    wait_set,
                    timeout=wait_timeout,
                    return_when=asyncio.FIRST_COMPLETED,
                )

                # Step 1: recovery_wait_task has highest priority
                if recovery_wait_task is not None and recovery_wait_task in done:
                    recovery_wait_task = None
                    if self.recovery_event is not None:
                        self.recovery_event.clear()
                    req_fault = self.pending_recovery_fault
                    req_epoch = self.pending_recovery_epoch
                    self.pending_recovery_fault = None
                    if req_fault is not None and req_epoch == self.recovery_epoch:
                        active_recovery_fault = req_fault
                        return (
                            "eof",
                            cur_iter,
                            next_rollover_deadline,
                            in_unplanned_reconnect,
                            progress_at_stream_open,
                            live_max_at_stream_open,
                            recovery_wait_task,
                            active_recovery_fault,
                        )
                    continue

                # Step 2: harvest rollover task completion if it completed in this turn
                rollover_done_this_turn = False
                stub_ok = False
                if prepare_rollover_task is not None and prepare_rollover_task in done:
                    done_prep = prepare_rollover_task
                    prepare_rollover_task = None
                    rollover_done_this_turn = True
                    try:
                        pending_new_resp = done_prep.result()
                    except asyncio.CancelledError:
                        pending_new_resp = None
                    except Exception as roll_exc:
                        _llm_log.debug(
                            "Robin PQ prepare rollover raised (run=%s): %s",
                            self.run.run_id,
                            roll_exc,
                        )
                        pending_new_resp = None
                elif stub_rollover_task is not None and stub_rollover_task in done:
                    done_stub = stub_rollover_task
                    stub_rollover_task = None
                    rollover_done_this_turn = True
                    try:
                        stub_ok = bool(done_stub.result())
                    except asyncio.CancelledError:
                        stub_ok = False
                    except Exception as roll_exc:
                        _llm_log.debug(
                            "Robin PQ legacy rollover raised (run=%s): %s",
                            self.run.run_id,
                            roll_exc,
                        )
                        stub_ok = False

                if not done:
                    if use_rollover_watchdog:
                        continue
                    raise asyncio.TimeoutError(
                        f"ProcessQuery idle timeout after {idle_cap:.1f}s"
                    )

                # Step 3: process old stream task if it completed in this turn
                if pq_task in done:
                    next_pq_task = None
                    try:
                        raw_bytes = pq_task.result()
                    except StopAsyncIteration:
                        if (
                            rollover_done_this_turn
                            and (pending_new_resp is not None or stub_ok)
                            and _can_rollover()
                        ):
                            pass
                        else:
                            return (
                                "eof",
                                cur_iter,
                                next_rollover_deadline,
                                in_unplanned_reconnect,
                                progress_at_stream_open,
                                live_max_at_stream_open,
                                recovery_wait_task,
                                active_recovery_fault,
                            )
                    except (
                        _m_ve_gemini_common_models.GeminiStreamError,
                        H2Error,
                        OSError,
                        asyncio.TimeoutError,
                    ) as pq_exc:
                        seamless_handoff = False
                        if (
                            rollover_done_this_turn
                            and (pending_new_resp is not None or stub_ok)
                            and _can_rollover()
                        ):
                            hdr_resp = (
                                stub_old_resp
                                if rollover_mode == "legacy_stub"
                                and stub_old_resp is not None
                                else self.response
                            )
                            resp_hdrs = getattr(hdr_resp, "headers", None) or {}
                            raw_gs = resp_hdrs.get("grpc-status")
                            resp_gs: int | None = None
                            if raw_gs is not None and str(raw_gs).strip():
                                try:
                                    resp_gs = int(str(raw_gs).strip())
                                except (TypeError, ValueError):
                                    resp_gs = None
                            ro_fault = (
                                _m_ve_gemini_robin_pq_recovery._robin_classify_pq_fault(
                                    pq_exc, grpc_status=resp_gs
                                )
                            )
                            ro_plan = (
                                _m_ve_gemini_robin_pq_recovery._robin_plan_pq_recovery(
                                    ro_fault,
                                    self._build_pq_run_context(
                                        attempt=0, elapsed_recovery_s=0.0
                                    ),
                                )
                            )
                            if ro_plan.action in (
                                "RESUME_WITH_BACKOFF",
                                "RECONCILE_THEN_RESUME",
                            ):
                                seamless_handoff = True
                        if not seamless_handoff:
                            fault = self._pq_handle_stream_exception(pq_exc)
                            if fault is None:
                                break
                            active_recovery_fault = fault
                            return (
                                "eof",
                                cur_iter,
                                next_rollover_deadline,
                                in_unplanned_reconnect,
                                progress_at_stream_open,
                                live_max_at_stream_open,
                                recovery_wait_task,
                                active_recovery_fault,
                            )
                    else:
                        if raw_bytes:
                            self.run.last_pq_data_monotonic = time.monotonic()
                            self._pq_scan_initial_identities(raw_bytes, id_scan_buf)
                            await self.mux_queue.put(("pq", bytes(raw_bytes)))
                        if not rollover_done_this_turn:
                            continue

                # Step 4: finalize rollover completion (success or backoff on failure)
                if rollover_done_this_turn:
                    commit_deadline = rollover_deadline
                    rollover_deadline = None
                    if pending_new_resp is None and not stub_ok:
                        stub_old_resp = None
                        stub_old_opened = None
                        rollover_failures += 1
                        base_s = (
                            self._pq_rollover_retry_backoff_base_seconds
                            if self._pq_rollover_retry_backoff_base_seconds is not None
                            else _m_ve_core_config._ROBIN_PQ_ROLLOVER_BACKOFF_BASE_SECONDS
                        )
                        backoff_s = min(
                            float(
                                _m_ve_core_config._ROBIN_PQ_ROLLOVER_BACKOFF_MAX_SECONDS
                            ),
                            max(0.0, float(base_s))
                            * (
                                2
                                ** min(
                                    rollover_failures - 1,
                                    int(
                                        _m_ve_core_config._ROBIN_PQ_ROLLOVER_BACKOFF_MAX_EXPONENT
                                    ),
                                )
                            ),
                        )
                        next_rollover_deadline = time.monotonic() + backoff_s
                        continue

                    if rollover_mode == "prepare" and not _can_rollover():
                        if pending_new_resp is not None:
                            discard_resp = pending_new_resp
                            pending_new_resp = None
                            await self._release_pq_response_async(
                                discard_resp, reset=True
                            )
                        stub_old_resp = None
                        stub_old_opened = None
                        continue

                    if next_pq_task is not None:
                        pq_to_clean = next_pq_task
                        next_pq_task = None
                        await _m_ve_gemini_robin_payload._robin_cleanup_anext_future(
                            pq_to_clean
                        )

                    if not _can_rollover():
                        if pending_new_resp is not None:
                            drop_resp = pending_new_resp
                            pending_new_resp = None
                            await self._release_pq_response_async(drop_resp, reset=True)
                        elif rollover_mode == "legacy_stub" and stub_ok:
                            cur_iter = self.iterator
                        stub_old_resp = None
                        stub_old_opened = None
                        continue

                    if rollover_mode == "prepare":
                        commit_resp = pending_new_resp
                        pending_new_resp = None
                        if commit_resp is not None:
                            await self._commit_pq_rollover_stream(
                                commit_resp,
                                reason=rollover_planned_reason,
                                seg_start_states=progress_at_stream_open[0],
                                deadline=commit_deadline,
                            )
                    else:
                        stub_new_resp = self.response
                        stub_new_opened = self.pq_opened_monotonic
                        try:
                            if stub_old_resp is not None:
                                self.response = stub_old_resp
                            if stub_old_opened is not None:
                                self.pq_opened_monotonic = stub_old_opened
                            self._record_pq_close_diagnostics(
                                rollover_planned_reason,
                                seg_start_states=progress_at_stream_open[0],
                            )
                        finally:
                            self.response = stub_new_resp
                            self.pq_opened_monotonic = max(
                                stub_new_opened, time.monotonic()
                            )
                            stub_old_resp = None
                            stub_old_opened = None

                    rollover_failures = 0
                    in_unplanned_reconnect = False
                    progress_at_stream_open = (
                        len(self.run.state_tape.entries),
                        len(self.run.answer_projector.committed_text),
                    )
                    live_max_at_stream_open = self.run.state_tape.max_stream_live_states
                    next_rollover_deadline = (
                        max(self.pq_opened_monotonic, time.monotonic())
                        + _m_ve_core_config.GEMINI_PQ_ROLLOVER_SECONDS
                    )
                    _m_ve_gemini_common_flight_recorder._gemini_debug_log_event(
                        self.session_id,
                        "pq_rollover",
                        {
                            "run_id": self.run.run_id,
                            "conversation_id": self.decoder.conversation_id,
                            "request_id": self.decoder.request_id,
                            "reason": rollover_planned_reason,
                        },
                    )
                    await self.mux_queue.put(("pq_rollover", None))
                    cur_iter = self.iterator
                    continue
            return (
                "done",
                cur_iter,
                next_rollover_deadline,
                in_unplanned_reconnect,
                progress_at_stream_open,
                live_max_at_stream_open,
                recovery_wait_task,
                None,
            )
        except BaseException:
            abnormal_exit = True
            raise
        finally:
            try:
                if next_pq_task is not None:
                    pq_fin = next_pq_task
                    next_pq_task = None
                    await _m_ve_gemini_robin_payload._robin_cleanup_anext_future(pq_fin)
            finally:
                try:
                    fin_rollover_task: (
                        asyncio.Task[
                            _m_ve_gemini_robin_h2_mux._RobinHTTP2Response | None
                        ]
                        | asyncio.Task[bool]
                        | None
                    ) = (
                        prepare_rollover_task
                        if prepare_rollover_task is not None
                        else stub_rollover_task
                    )
                    prepare_rollover_task = None
                    stub_rollover_task = None
                    rollover_deadline = None
                    if fin_rollover_task is not None:
                        await self._cancel_and_cleanup_rollover_task(fin_rollover_task)
                finally:
                    try:
                        if pending_new_resp is not None:
                            drop_fin = pending_new_resp
                            pending_new_resp = None
                            await self._release_pq_response_async(drop_fin, reset=True)
                    finally:
                        if (
                            abnormal_exit
                            and recovery_wait_task is not None
                            and recovery_wait_task is not caller_recovery_wait_task
                        ):
                            rec_fin = recovery_wait_task
                            recovery_wait_task = None
                            if not rec_fin.done():
                                rec_fin.cancel()
                                try:
                                    await rec_fin
                                except asyncio.CancelledError:
                                    cur_task = asyncio.current_task()
                                    if (
                                        cur_task is not None
                                        and cur_task.cancelling() > 0
                                    ) or not rec_fin.done():
                                        raise
                                except Exception:
                                    pass

    async def _pq_handle_unplanned_eof(
        self,
        *,
        use_rollover_watchdog: bool,
        active_recovery_fault: _m_ve_gemini_robin_pq_recovery._RobinPqFault | None,
        next_rollover_deadline: float,
        no_progress_reconnects: int,
        tool_wait_timeouts: int,
        in_unplanned_reconnect: bool,
        progress_at_stream_open: tuple[int, int],
        live_max_at_stream_open: int,
    ) -> tuple[bool, object, float, int, int, bool, tuple[int, int], int]:
        """Handle PQ EOF or recoverable fault. Returns (should_continue, cur_iter, ...)."""
        if self.run.superseded_by_steer:
            return (
                False,
                self.iterator,
                next_rollover_deadline,
                no_progress_reconnects,
                tool_wait_timeouts,
                in_unplanned_reconnect,
                progress_at_stream_open,
                live_max_at_stream_open,
            )
        self.recovery_epoch += 1
        if active_recovery_fault is None and self.pending_recovery_fault is not None:
            active_recovery_fault = self.pending_recovery_fault
            self.pending_recovery_fault = None
            if self.recovery_event is not None:
                self.recovery_event.clear()
        self._record_pq_close_diagnostics(
            (
                f"recovery_{active_recovery_fault.kind.lower()}"
                if active_recovery_fault is not None
                else "unplanned_eof"
            ),
            seg_start_states=progress_at_stream_open[0],
        )
        # Allow the consumer loop to drain any queued PQ frames before checking progress
        for _ in range(int(_m_ve_core_config._ROBIN_PQ_DRAIN_MAX_POLLS)):
            if self.mux_queue.empty() or self.run.execution_state in (
                "TERMINAL",
                "WAITING_TOOLS",
            ):
                break
            await asyncio.sleep(_m_ve_core_config._ROBIN_PQ_DRAIN_POLL_INTERVAL_SECONDS)
        waited_on_tools = False
        if (
            use_rollover_watchdog
            and (
                self.run.execution_state == "WAITING_TOOLS"
                or bool(self.decoder.pending_tool_calls)
            )
            and not self.decoder.is_completed
            and self.run.execution_state != "TERMINAL"
            and self.run.cancellation_state == "NONE"
            and self.tools_resumed_event is not None
        ):
            waited_on_tools = True
            tool_wait_timeouts = await self._pq_wait_for_tools_or_probe(
                tool_wait_timeouts
            )
        if self.run.execution_state == "TERMINAL" or self.decoder.is_completed:
            return (
                False,
                self.iterator,
                next_rollover_deadline,
                no_progress_reconnects,
                tool_wait_timeouts,
                in_unplanned_reconnect,
                progress_at_stream_open,
                live_max_at_stream_open,
            )
        tools_active = (
            waited_on_tools
            or self.run.execution_state == "WAITING_TOOLS"
            or bool(self.decoder.pending_tool_calls)
            or self.run.tool_ledger.has_active_background_or_dispatched()
        )
        cur_progress = (
            len(self.run.state_tape.entries),
            len(self.run.answer_projector.committed_text),
        )
        cur_live_max = self.run.state_tape.max_stream_live_states
        if self.awaiting_post_tool_progress and (
            cur_progress != self.progress_at_tool_submit
            or self.run.state_tape.update_count
            != getattr(self, "state_updates_at_tool_submit", 0)
            or bool(self.decoder.pending_tool_calls)
        ):
            self.awaiting_post_tool_progress = False
        if tools_active:
            no_progress_reconnects = 0
        elif (
            cur_progress != progress_at_stream_open
            or cur_live_max > live_max_at_stream_open
        ):
            no_progress_reconnects = 0
        elif in_unplanned_reconnect:
            no_progress_reconnects += 1
        if (
            use_rollover_watchdog
            and not self.decoder.is_completed
            and self.run.execution_state != "TERMINAL"
            and self.run.cancellation_state == "NONE"
            and self.decoder.conversation_id
            and self.decoder.request_id
        ):
            has_unmatched_pq_tools = not self.run.relay_mode and (
                max(
                    self.decoder.step_announced_count,
                    int(
                        getattr(
                            self.decoder,
                            "step_wakeup_announced_count",
                            0,
                        )
                        or 0
                    ),
                )
                > self.decoder.step_ert_received_count
                or (
                    self.decoder.step_ert_wakeup_done
                    and not self.decoder.step_ert_received_any
                )
            )
            has_committed_answer = bool(
                (self.run.answer_projector.committed_text or "").strip()
            )
            can_reconcile_on_ert_complete = (
                getattr(self.decoder, "ert_session_complete", False)
                and not self.awaiting_post_tool_progress
                and not has_unmatched_pq_tools
            )
            policy_wants_pre_reconcile = False
            if active_recovery_fault is not None:
                pre_ctx = self._build_pq_run_context(attempt=0, elapsed_recovery_s=0.0)
                pre_plan = _m_ve_gemini_robin_pq_recovery._robin_plan_pq_recovery(
                    active_recovery_fault, pre_ctx
                )
                policy_wants_pre_reconcile = pre_plan.action == "RECONCILE_THEN_RESUME"
            if (
                not tools_active
                and (has_committed_answer or can_reconcile_on_ert_complete)
            ) or policy_wants_pre_reconcile:
                cool_rem_pre = self._robin_host_cooldown_remaining_s()
                if cool_rem_pre > 0.0:
                    _m_ve_gemini_common_flight_recorder._gemini_debug_log_event(
                        self.session_id,
                        "pq_recovery_reconcile_skipped",
                        {
                            "run_id": self.run.run_id,
                            "conversation_id": self.decoder.conversation_id,
                            "request_id": self.decoder.request_id,
                            "stage": "pre_rollover",
                            "reason": "mux_cooldown",
                            "cooldown_remaining_s": round(cool_rem_pre, 3),
                        },
                    )
                else:
                    reconcile_timeout = self._effective_reconcile_timeout(
                        pre_rollover=True
                    )
                    ensure_pre_fn = self._ensure_fresh_access_token
                    supports_pre_timeout = self._callable_supports_kwarg(
                        ensure_pre_fn, "timeout_s"
                    )
                    pre_refresh_cap = self._compute_rollover_refresh_budget(
                        reconcile_timeout,
                        reconcile_timeout,
                        has_fallback_token=bool(self.access_token),
                    )
                    try:
                        if supports_pre_timeout:
                            await asyncio.wait_for(
                                ensure_pre_fn(timeout_s=pre_refresh_cap),
                                timeout=self._token_refresh_wait_timeout(
                                    pre_refresh_cap, outer=True
                                ),
                            )
                        else:
                            await asyncio.wait_for(
                                ensure_pre_fn(), timeout=pre_refresh_cap
                            )
                    except asyncio.TimeoutError:
                        _llm_log.debug(
                            "Robin pre-rollover reconcile token refresh timed out; continuing with existing token (run=%s budget=%.2fs)",
                            self.run.run_id,
                            pre_refresh_cap,
                        )
                    t_rec0 = time.monotonic()
                    try:
                        rec_chunks = await asyncio.wait_for(
                            _m_ve_gemini_robin_turn_reconcile._robin_reconcile_via_list_turns(
                                self.http_session,
                                self.access_token,
                                self.decoder.conversation_id,
                                self.decoder.request_id,
                                self.decoder,
                                device_id=self.device_id,
                                server_token=self.server_token,
                                timeout_s=reconcile_timeout,
                            ),
                            timeout=reconcile_timeout,
                        )
                    except asyncio.TimeoutError:
                        rec_chunks = []
                        _m_ve_gemini_common_flight_recorder._gemini_debug_log_event(
                            self.session_id,
                            "pq_reconcile_timeout_on_unplanned_eof",
                            {
                                "run_id": self.run.run_id,
                                "conversation_id": self.decoder.conversation_id,
                                "request_id": self.decoder.request_id,
                                "timeout_s": reconcile_timeout,
                            },
                        )
                    rec_elapsed_ms = (time.monotonic() - t_rec0) * 1000.0
                    if rec_chunks:
                        await self.mux_queue.put(("ert_chunks", rec_chunks))
                    if self.decoder.is_completed:
                        if active_recovery_fault is not None:
                            fin_ctx = self._build_pq_run_context(
                                attempt=0, elapsed_recovery_s=0.0
                            )
                            fin_plan = (
                                _m_ve_gemini_robin_pq_recovery._robin_plan_pq_recovery(
                                    active_recovery_fault, fin_ctx
                                )
                            )
                            self._log_pq_recovery_decision(
                                active_recovery_fault,
                                fin_ctx,
                                fin_plan,
                                outcome="finish_from_remote",
                                reconcile_ms=rec_elapsed_ms,
                            )
                        _m_ve_gemini_common_flight_recorder._gemini_debug_log_event(
                            self.session_id,
                            "pq_reconciled_on_unplanned_eof",
                            {
                                "run_id": self.run.run_id,
                                "conversation_id": self.decoder.conversation_id,
                                "request_id": self.decoder.request_id,
                            },
                        )
                        return (
                            False,
                            self.iterator,
                            next_rollover_deadline,
                            no_progress_reconnects,
                            tool_wait_timeouts,
                            in_unplanned_reconnect,
                            progress_at_stream_open,
                            live_max_at_stream_open,
                        )
            remind_threshold = max(
                1, int(_m_ve_core_config.GEMINI_PQ_NO_PROGRESS_REMIND_INTERVAL)
            )
            if (
                no_progress_reconnects >= remind_threshold
                and no_progress_reconnects % remind_threshold == 0
            ):
                _m_ve_gemini_common_flight_recorder._gemini_debug_log_event(
                    self.session_id,
                    "pq_no_progress_user_reminder",
                    {
                        "run_id": self.run.run_id,
                        "conversation_id": self.decoder.conversation_id,
                        "request_id": self.decoder.request_id,
                        "no_progress_reconnects": no_progress_reconnects,
                        "state_entries": cur_progress[0],
                        "committed_answer_chars": cur_progress[1],
                    },
                )
                await self.mux_queue.put(
                    (
                        "pq_progress_notice",
                        {
                            "reason": "unplanned_eof_no_progress",
                            "no_progress_reconnects": no_progress_reconnects,
                            "state_entries": cur_progress[0],
                            "committed_answer_chars": cur_progress[1],
                            "elapsed_s": max(
                                1,
                                int(round(time.monotonic() - self.created_at)),
                            ),
                        },
                    )
                )
            (
                rolled_ok,
                recovery_elapsed_s,
            ) = await self._pq_run_recovery_rollover_loop(active_recovery_fault)
            if rolled_ok:
                next_rollover_deadline = (
                    self.pq_opened_monotonic
                    + _m_ve_core_config.GEMINI_PQ_ROLLOVER_SECONDS
                )
                in_unplanned_reconnect = True
                progress_at_stream_open = (
                    len(self.run.state_tape.entries),
                    len(self.run.answer_projector.committed_text),
                )
                live_max_at_stream_open = self.run.state_tape.max_stream_live_states
                _m_ve_gemini_common_flight_recorder._gemini_debug_log_event(
                    self.session_id,
                    "pq_rollover",
                    {
                        "run_id": self.run.run_id,
                        "conversation_id": self.decoder.conversation_id,
                        "request_id": self.decoder.request_id,
                        "reason": "unplanned_eof",
                    },
                )
                await self.mux_queue.put(("pq_rollover", None))
                return (
                    True,
                    self.iterator,
                    next_rollover_deadline,
                    no_progress_reconnects,
                    tool_wait_timeouts,
                    in_unplanned_reconnect,
                    progress_at_stream_open,
                    live_max_at_stream_open,
                )
            if (
                not self.decoder.is_completed
                and not self.resume_turn_already_finished
                and self.run.execution_state != "TERMINAL"
                and self.run.cancellation_state == "NONE"
                and not self._is_ert_closing()
            ):
                eff_fault = active_recovery_fault
                if eff_fault is None:
                    eff_fault = _m_ve_gemini_robin_pq_recovery._RobinPqFault(
                        kind="TRANSPORT_OR_RPC_TRANSIENT",
                        grpc_status=None,
                        old_status="",
                        service_method="ProcessQuery",
                        raw_message=(
                            f"RobinService HTTP/2 stream recovery failed after {recovery_elapsed_s:.1f}s"
                        ),
                        rule_id="p6_unplanned_eof_recovery_exhausted",
                    )
                max_att_cfg = max(
                    1, int(_m_ve_core_config.GEMINI_PQ_RECOVERY_MAX_ATTEMPTS)
                )
                budget_cfg = self._effective_pq_recovery_budget()
                ex_ctx = self._build_pq_run_context(
                    attempt=max_att_cfg,
                    elapsed_recovery_s=max(recovery_elapsed_s, budget_cfg),
                    max_attempts=max_att_cfg,
                )
                ex_plan = _m_ve_gemini_robin_pq_recovery._robin_plan_pq_recovery(
                    eff_fault, ex_ctx
                )
                self._log_pq_recovery_decision(
                    eff_fault,
                    ex_ctx,
                    ex_plan,
                    outcome="recovery_exhausted",
                )
                fault_exc = _m_ve_gemini_robin_pq_recovery._RobinPqFaultError(
                    eff_fault.raw_message or "PQ recovery failed",
                    fault=eff_fault,
                )
                await self._mark_pq_recovery_exhausted_and_cleanup(
                    "pq_recovery_exhausted_timeout",
                    fault_exc,
                )
        return (
            False,
            self.iterator,
            next_rollover_deadline,
            no_progress_reconnects,
            tool_wait_timeouts,
            in_unplanned_reconnect,
            progress_at_stream_open,
            live_max_at_stream_open,
        )

    async def _pq_driver_loop(self) -> None:
        """Background ProcessQuery stream driver with policy-driven recovery and segmented WAITING_TOOLS probing."""
        cur_iter: object = self.iterator
        self.pq_opened_monotonic = time.monotonic()
        next_rollover_deadline = (
            self.pq_opened_monotonic + _m_ve_core_config.GEMINI_PQ_ROLLOVER_SECONDS
        )
        no_progress_reconnects = 0
        tool_wait_timeouts = 0
        in_unplanned_reconnect = False
        id_scan_buf = bytearray()
        progress_at_stream_open: tuple[int, int] = (
            len(self.run.state_tape.entries),
            len(self.run.answer_projector.committed_text),
        )
        live_max_at_stream_open: int = self.run.state_tape.max_stream_live_states
        recovery_wait_task: asyncio.Task[bool] | None = None
        if self.recovery_event is None:
            self.recovery_event = asyncio.Event()
        try:
            while (
                self.run.execution_state != "TERMINAL"
                and self.run.cancellation_state == "NONE"
            ):
                use_rollover_watchdog = (
                    _m_ve_core_config.GEMINI_PQ_ROLLOVER_SECONDS > 0
                    and isinstance(
                        self.response,
                        (
                            _m_ve_gemini_robin_h2_mux._RobinHTTP2Response,
                            _m_ve_gemini_robin_h2_mux._RobinMuxResponse,
                        ),
                    )
                )
                (
                    outcome,
                    cur_iter,
                    next_rollover_deadline,
                    in_unplanned_reconnect,
                    progress_at_stream_open,
                    live_max_at_stream_open,
                    recovery_wait_task,
                    active_recovery_fault,
                ) = await self._pq_pump_single_stream_iteration(
                    cur_iter=cur_iter,
                    use_rollover_watchdog=use_rollover_watchdog,
                    next_rollover_deadline=next_rollover_deadline,
                    in_unplanned_reconnect=in_unplanned_reconnect,
                    id_scan_buf=id_scan_buf,
                    progress_at_stream_open=progress_at_stream_open,
                    live_max_at_stream_open=live_max_at_stream_open,
                    recovery_wait_task=recovery_wait_task,
                )
                if outcome == "done":
                    if self.resume_turn_already_finished:
                        break
                    continue
                (
                    should_continue,
                    cur_iter,
                    next_rollover_deadline,
                    no_progress_reconnects,
                    tool_wait_timeouts,
                    in_unplanned_reconnect,
                    progress_at_stream_open,
                    live_max_at_stream_open,
                ) = await self._pq_handle_unplanned_eof(
                    use_rollover_watchdog=use_rollover_watchdog,
                    active_recovery_fault=active_recovery_fault,
                    next_rollover_deadline=next_rollover_deadline,
                    no_progress_reconnects=no_progress_reconnects,
                    tool_wait_timeouts=tool_wait_timeouts,
                    in_unplanned_reconnect=in_unplanned_reconnect,
                    progress_at_stream_open=progress_at_stream_open,
                    live_max_at_stream_open=live_max_at_stream_open,
                )
                if not should_continue:
                    break
        except BaseException as exc:
            if not self.pq_recovery_exhausted:
                await self.mux_queue.put(("pq_err", exc))
        finally:
            if recovery_wait_task is not None:
                if not recovery_wait_task.done():
                    recovery_wait_task.cancel()
                try:
                    await recovery_wait_task
                except (asyncio.CancelledError, Exception):
                    pass
                recovery_wait_task = None
            await self.mux_queue.put(("pq_eof", None))

    async def _pq_wait_for_tools_or_probe(self, tool_wait_timeouts: int) -> int:
        """Wait for tool resumption in bounded probe slices, reconciling or failing on budget expiry."""
        probe_interval = self._effective_waiting_tools_probe_interval()
        total_wait_budget = self._effective_waiting_tools_total_budget()
        wait_started = time.monotonic()
        while (
            (
                self.run.execution_state == "WAITING_TOOLS"
                or bool(self.decoder.pending_tool_calls)
            )
            and not self.decoder.is_completed
            and self.run.execution_state != "TERMINAL"
            and self.run.cancellation_state == "NONE"
            and self.tools_resumed_event is not None
        ):
            self.tools_resumed_event.clear()
            if not (
                self.run.execution_state == "WAITING_TOOLS"
                or bool(self.decoder.pending_tool_calls)
            ):
                return 0
            if total_wait_budget > 0.0:
                rem_total = total_wait_budget - (time.monotonic() - wait_started)
                if rem_total <= 0.0:
                    _m_ve_gemini_common_flight_recorder._gemini_debug_log_event(
                        self.session_id,
                        "pq_waiting_tools_budget_exhausted",
                        {
                            "run_id": self.run.run_id,
                            "conversation_id": self.decoder.conversation_id,
                            "request_id": self.decoder.request_id,
                            "tool_wait_timeouts": tool_wait_timeouts,
                            "budget_s": total_wait_budget,
                        },
                    )
                    self._finalize_parked_or_terminal_from_driver(
                        outcome="FAILED",
                        reason="waiting_tools_timeout",
                    )
                    return tool_wait_timeouts
                step_wait = min(probe_interval, rem_total)
            else:
                step_wait = probe_interval
            try:
                await asyncio.wait_for(
                    self.tools_resumed_event.wait(),
                    timeout=step_wait,
                )
                return 0
            except asyncio.TimeoutError:
                tool_wait_timeouts += 1
                _m_ve_gemini_common_flight_recorder._gemini_debug_log_event(
                    self.session_id,
                    "pq_waiting_tools_timeout",
                    {
                        "run_id": self.run.run_id,
                        "conversation_id": self.decoder.conversation_id,
                        "request_id": self.decoder.request_id,
                        "tool_wait_timeouts": tool_wait_timeouts,
                    },
                )
                await self.mux_queue.put(
                    (
                        "pq_progress_notice",
                        {
                            "reason": "waiting_tools_timeout",
                            "tool_wait_timeouts": tool_wait_timeouts,
                            "elapsed_s": max(
                                1,
                                int(round(time.monotonic() - self.created_at)),
                            ),
                        },
                    )
                )
                if self.decoder.conversation_id and self.decoder.request_id:
                    cool_rem_probe = self._robin_host_cooldown_remaining_s()
                    if cool_rem_probe > 0.0:
                        _m_ve_gemini_common_flight_recorder._gemini_debug_log_event(
                            self.session_id,
                            "pq_waiting_tools_probe_skipped",
                            {
                                "run_id": self.run.run_id,
                                "conversation_id": self.decoder.conversation_id,
                                "request_id": self.decoder.request_id,
                                "reason": "mux_cooldown",
                                "cooldown_remaining_s": round(cool_rem_probe, 3),
                            },
                        )
                    else:
                        probe_rec_timeout = self._effective_reconcile_timeout(
                            pre_rollover=True
                        )
                        try:
                            ensure_fn = self._ensure_fresh_access_token
                            supports_ensure_timeout = self._callable_supports_kwarg(
                                ensure_fn, "timeout_s"
                            )
                            refresh_cap = self._compute_rollover_refresh_budget(
                                probe_rec_timeout,
                                probe_rec_timeout,
                                has_fallback_token=bool(self.access_token),
                            )
                            try:
                                if supports_ensure_timeout:
                                    await asyncio.wait_for(
                                        ensure_fn(timeout_s=refresh_cap),
                                        timeout=self._token_refresh_wait_timeout(
                                            refresh_cap, outer=True
                                        ),
                                    )
                                else:
                                    await asyncio.wait_for(
                                        ensure_fn(), timeout=refresh_cap
                                    )
                            except asyncio.TimeoutError:
                                _llm_log.debug(
                                    "Robin waiting-tools probe token refresh timed out (run=%s)",
                                    self.run.run_id,
                                )
                            rec_probe = await asyncio.wait_for(
                                _m_ve_gemini_robin_turn_reconcile._robin_reconcile_via_list_turns(
                                    self.http_session,
                                    self.access_token,
                                    self.decoder.conversation_id,
                                    self.decoder.request_id,
                                    self.decoder,
                                    device_id=self.device_id,
                                    server_token=self.server_token,
                                    timeout_s=probe_rec_timeout,
                                ),
                                timeout=probe_rec_timeout,
                            )
                        except asyncio.CancelledError:
                            raise
                        except Exception as probe_exc:
                            _llm_log.debug(
                                "Robin waiting-tools probe reconcile failed (run=%s): %s",
                                self.run.run_id,
                                probe_exc,
                            )
                            rec_probe = []
                        if rec_probe:
                            await self.mux_queue.put(("ert_chunks", rec_probe))
                        if self.decoder.is_completed:
                            _m_ve_gemini_common_flight_recorder._gemini_debug_log_event(
                                self.session_id,
                                "pq_reconciled_during_waiting_tools",
                                {
                                    "run_id": self.run.run_id,
                                    "conversation_id": self.decoder.conversation_id,
                                    "request_id": self.decoder.request_id,
                                    "tool_wait_timeouts": tool_wait_timeouts,
                                },
                            )
                            self._finalize_parked_or_terminal_from_driver(
                                outcome="SUCCEEDED",
                                reason="turn_completed",
                            )
                            return tool_wait_timeouts
                if (
                    total_wait_budget > 0.0
                    and (time.monotonic() - wait_started) >= total_wait_budget
                ):
                    _m_ve_gemini_common_flight_recorder._gemini_debug_log_event(
                        self.session_id,
                        "pq_waiting_tools_budget_exhausted",
                        {
                            "run_id": self.run.run_id,
                            "conversation_id": self.decoder.conversation_id,
                            "request_id": self.decoder.request_id,
                            "tool_wait_timeouts": tool_wait_timeouts,
                            "budget_s": total_wait_budget,
                        },
                    )
                    if (
                        self.run.attachment_state == "TOOL_HANDOFF"
                        or self.run.ert_transport_state == "ENDED"
                        or bool(self.decoder._relay_pending_tool_calls())
                    ):
                        self._finalize_parked_or_terminal_from_driver(
                            outcome="FAILED",
                            reason="waiting_tools_timeout",
                        )
                    return tool_wait_timeouts
        return tool_wait_timeouts

    async def _pq_run_recovery_rollover_loop(
        self, active_recovery_fault: _m_ve_gemini_robin_pq_recovery._RobinPqFault | None
    ) -> tuple[bool, float]:
        """Run bounded PQ rollover + conditional post-failure reconcile within total recovery budget."""
        recovery_started = time.monotonic()
        budget_s = self._effective_pq_recovery_budget()
        resume_timeout = self._effective_pq_resume_timeout()
        rec_timeout = self._effective_reconcile_timeout(pre_rollover=False)
        max_attempts = max(1, int(_m_ve_core_config.GEMINI_PQ_RECOVERY_MAX_ATTEMPTS))
        backoff_base = max(
            0.0,
            float(
                self._pq_recovery_backoff_base_seconds
                if self._pq_recovery_backoff_base_seconds is not None
                else _m_ve_core_config._ROBIN_PQ_RECOVERY_BACKOFF_BASE_SECONDS
            ),
        )
        backoff_max = max(
            0.0, float(_m_ve_core_config._ROBIN_PQ_RECOVERY_BACKOFF_MAX_SECONDS)
        )
        jitter_ratio = max(
            0.0,
            min(0.95, float(_m_ve_core_config._ROBIN_PQ_RECOVERY_BACKOFF_JITTER_RATIO)),
        )
        min_exec_window = max(
            0.05, float(_m_ve_core_config._ROBIN_PQ_RECOVERY_MIN_EXEC_WINDOW_SECONDS)
        )
        unreachable_err_kinds = frozenset(
            {
                "get_mux_timeout",
                "transport_error",
                "token_refresh_failed",
                "token_refresh_timeout",
                "auth_401_refresh_failed",
                "auth_401_budget_exhausted",
                "mux_capacity_exhausted",
            }
        )
        for roll_attempt in range(max_attempts):
            rem_budget = budget_s - (time.monotonic() - recovery_started)
            if rem_budget <= 0.0:
                break
            raw_backoff = backoff_base * (2**roll_attempt)
            if backoff_max > 0.0:
                raw_backoff = min(backoff_max, raw_backoff)
            if jitter_ratio > 0.0 and raw_backoff > 0.0:
                raw_backoff *= 1.0 + random.uniform(-jitter_ratio, jitter_ratio)
                if backoff_max > 0.0:
                    raw_backoff = min(backoff_max, raw_backoff)
            cool_rem = self._robin_host_cooldown_remaining_s()
            wait_s = max(max(0.0, raw_backoff), cool_rem)
            # Reserve minimum execution window so sleep never starves the final attempt.
            reserve_exec = min(min_exec_window, rem_budget * 0.5)
            max_sleep_allowed = max(0.0, rem_budget - reserve_exec)
            sleep_s = min(wait_s, max_sleep_allowed)
            if sleep_s > 0.0:
                await asyncio.sleep(sleep_s)
            if (
                self.run.execution_state == "TERMINAL"
                or self.run.cancellation_state != "NONE"
                or self.resume_turn_already_finished
                or self.decoder.is_completed
            ):
                break
            rem_budget = budget_s - (time.monotonic() - recovery_started)
            if rem_budget <= 0.0:
                break
            step_resume_t = min(resume_timeout, max(0.05, rem_budget))
            self._last_pq_rollover_error_kind = ""
            rolled_step = await self._call_rollover_pq_stream(
                avoid_mux=self._last_pq_rollover_failed_mux,
                reason="recovery_retry",
                timeout_s=step_resume_t,
            )
            if rolled_step:
                if active_recovery_fault is not None:
                    ok_ctx = self._build_pq_run_context(
                        attempt=roll_attempt,
                        elapsed_recovery_s=time.monotonic() - recovery_started,
                        max_attempts=max_attempts,
                    )
                    ok_plan = _m_ve_gemini_robin_pq_recovery._robin_plan_pq_recovery(
                        active_recovery_fault, ok_ctx
                    )
                    self._log_pq_recovery_decision(
                        active_recovery_fault,
                        ok_ctx,
                        ok_plan,
                        outcome="resumed",
                    )
                return True, time.monotonic() - recovery_started
            if self.resume_turn_already_finished:
                break
            rem_budget = budget_s - (time.monotonic() - recovery_started)
            if rem_budget <= float(_m_ve_core_config._ROBIN_ROLLOVER_MIN_BUDGET_S):
                break
            last_err_kind = str(self._last_pq_rollover_error_kind or "").strip()
            cool_rem_post = self._robin_host_cooldown_remaining_s()
            if last_err_kind in unreachable_err_kinds or cool_rem_post > 0.0:
                _m_ve_gemini_common_flight_recorder._gemini_debug_log_event(
                    self.session_id,
                    "pq_recovery_reconcile_skipped",
                    {
                        "run_id": self.run.run_id,
                        "conversation_id": self.decoder.conversation_id,
                        "request_id": self.decoder.request_id,
                        "stage": "post_rollover",
                        "attempt": roll_attempt + 1,
                        "error_kind": last_err_kind,
                        "cooldown_remaining_s": round(cool_rem_post, 3),
                    },
                )
                continue
            ensure_fn = self._ensure_fresh_access_token
            supports_ensure_timeout = self._callable_supports_kwarg(
                ensure_fn, "timeout_s"
            )
            refresh_cap = self._compute_rollover_refresh_budget(
                rem_budget, rem_budget, has_fallback_token=True
            )
            try:
                if supports_ensure_timeout:
                    await asyncio.wait_for(
                        ensure_fn(timeout_s=refresh_cap),
                        timeout=self._token_refresh_wait_timeout(
                            refresh_cap, outer=True
                        ),
                    )
                else:
                    await asyncio.wait_for(ensure_fn(), timeout=refresh_cap)
            except asyncio.TimeoutError:
                _llm_log.debug(
                    "Robin PQ recovery reconcile token refresh timed out; continuing with existing token (run=%s budget=%.2fs)",
                    self.run.run_id,
                    refresh_cap,
                )
            rem_budget = budget_s - (time.monotonic() - recovery_started)
            if rem_budget <= float(_m_ve_core_config._ROBIN_ROLLOVER_MIN_BUDGET_S):
                break
            step_rec_t = min(rec_timeout, rem_budget)
            t_rec_fail = time.monotonic()
            rec_after_fail = (
                await _m_ve_gemini_robin_turn_reconcile._robin_reconcile_via_list_turns(
                    self.http_session,
                    self.access_token,
                    self.decoder.conversation_id,
                    self.decoder.request_id,
                    self.decoder,
                    device_id=self.device_id,
                    server_token=self.server_token,
                    timeout_s=step_rec_t,
                )
            )
            rec_fail_ms = (time.monotonic() - t_rec_fail) * 1000.0
            if rec_after_fail:
                await self.mux_queue.put(("ert_chunks", rec_after_fail))
            if self.decoder.is_completed:
                if active_recovery_fault is not None:
                    ok_ctx = self._build_pq_run_context(
                        attempt=roll_attempt,
                        elapsed_recovery_s=time.monotonic() - recovery_started,
                    )
                    ok_plan = _m_ve_gemini_robin_pq_recovery._robin_plan_pq_recovery(
                        active_recovery_fault, ok_ctx
                    )
                    self._log_pq_recovery_decision(
                        active_recovery_fault,
                        ok_ctx,
                        ok_plan,
                        outcome="finish_from_remote",
                        reconcile_ms=rec_fail_ms,
                    )
                break
        return False, time.monotonic() - recovery_started

    async def _prepare_pq_rollover_stream(
        self,
        *,
        timeout_s: float | None = None,
        avoid_mux: object | None = None,
        reason: str = "",
    ) -> _m_ve_gemini_robin_h2_mux._RobinHTTP2Response | None:
        """Prepare a new `resumeTurn` ProcessQuery stream without mutating active stream state."""
        self._last_pq_rollover_error_kind = ""
        conv_id = self.decoder.conversation_id
        req_id = self.decoder.request_id
        if not (conv_id and req_id):
            return None
        eff_timeout = (
            max(0.02, float(timeout_s))
            if timeout_s is not None
            else self._effective_pq_resume_timeout()
        )
        deadline = time.monotonic() + eff_timeout
        new_resp: _m_ve_gemini_robin_h2_mux._RobinHTTP2Response | None = None
        shared_mux: _m_ve_gemini_robin_h2_mux._RobinHTTP2Mux | None = None
        post_err_out: dict[str, object] = {}
        cur_phase = "token_refresh"
        in_h2_post_phase = False
        rollover_reason = reason or "manual"
        avoid_mux_used = avoid_mux is not None
        token_refresh_failed = False
        token_refresh_timed_out = False
        token_refresh_elapsed_s = 0.0
        open_timeout_s = eff_timeout
        try:
            rem = max(0.05, deadline - time.monotonic())
            refresh_budget = self._compute_rollover_refresh_budget(
                eff_timeout, rem, has_fallback_token=bool(self.access_token)
            )
            fail_seq_before = self._token_refresh_fail_seq
            refresh_started = time.monotonic()
            ensure_fn = self._ensure_fresh_access_token
            supports_ensure_timeout = self._callable_supports_kwarg(
                ensure_fn, "timeout_s"
            )
            supports_ensure_err_out = self._callable_supports_kwarg(
                ensure_fn, "err_out"
            )
            refresh_err: dict[str, object] = {}
            try:
                if supports_ensure_timeout and supports_ensure_err_out:
                    ensure_coro = ensure_fn(
                        timeout_s=refresh_budget, err_out=refresh_err
                    )
                elif supports_ensure_timeout:
                    ensure_coro = ensure_fn(timeout_s=refresh_budget)
                elif supports_ensure_err_out:
                    ensure_coro = ensure_fn(err_out=refresh_err)
                else:
                    ensure_coro = ensure_fn()
                ensure_wait_timeout = (
                    self._token_refresh_wait_timeout(refresh_budget, outer=True)
                    if supports_ensure_timeout
                    else refresh_budget
                )
                await asyncio.wait_for(ensure_coro, timeout=ensure_wait_timeout)
            except asyncio.TimeoutError:
                token_refresh_elapsed_s += max(0.0, time.monotonic() - refresh_started)
                token_refresh_failed = True
                token_refresh_timed_out = True
                _llm_log.debug(
                    "Robin PQ rollover token refresh timed out (run=%s budget=%.2fs elapsed=%.2fs)",
                    self.run.run_id,
                    refresh_budget,
                    token_refresh_elapsed_s,
                )
                if not self.access_token:
                    raise
            else:
                token_refresh_elapsed_s += max(0.0, time.monotonic() - refresh_started)
                if (
                    bool(refresh_err.get("failed"))
                    if supports_ensure_err_out
                    else (self._token_refresh_fail_seq != fail_seq_before)
                ):
                    token_refresh_failed = True
                if (
                    not self.access_token
                    and self.credential is not None
                    and self.token_refresher is not None
                ):
                    open_timeout_s = max(0.0, deadline - time.monotonic())
                    budget_starved = self._is_open_budget_starved(
                        eff_timeout, open_timeout_s
                    )
                    self._last_pq_rollover_error_kind = "token_refresh_failed"
                    _m_ve_gemini_common_flight_recorder._gemini_debug_log_event(
                        self.session_id,
                        "pq_rollover_failed",
                        {
                            "run_id": self.run.run_id,
                            "conversation_id": conv_id,
                            "request_id": req_id,
                            "rollover_reason": rollover_reason,
                            "http_status": 0,
                            "grpc_status": "",
                            "grpc_message": "",
                            "error_kind": "token_refresh_failed",
                            "phase": "token_refresh",
                            "avoid_mux_used": avoid_mux_used,
                            "triggered_avoid_mux": False,
                            "timeout_seconds": float(eff_timeout),
                            "open_timeout_s": float(open_timeout_s),
                            "token_refresh_elapsed_s": float(token_refresh_elapsed_s),
                            "token_refresh_failed": True,
                            "token_refresh_timed_out": bool(token_refresh_timed_out),
                            "budget_starved": bool(budget_starved),
                            "resume_turn_already_finished": bool(
                                self.resume_turn_already_finished
                            ),
                        },
                    )
                    return None
            shared_mux = getattr(self.response, "_mux", None)
            if avoid_mux is not None and shared_mux is avoid_mux:
                shared_mux = None
            account_mode_id = (
                self.bard_mode_id
                or _m_ve_gemini_robin_auth._robin_account_bard_mode_id(
                    self.access_token, category=self.mode_category
                )
            )
            if not account_mode_id and self.device_id:
                cur_phase = "resolve_mode"
                raw_rem = deadline - time.monotonic()
                if raw_rem <= 0.0:
                    raise asyncio.TimeoutError()
                account_mode_id = await asyncio.wait_for(
                    _m_ve_gemini_robin_auth._robin_resolve_bard_mode_id(
                        self.http_session,
                        self.access_token,
                        self.device_id,
                        server_token=self.server_token,
                        session_id=self.session_id,
                        category=self.mode_category,
                    ),
                    timeout=raw_rem,
                )
            resume_frames = _m_ve_gemini_robin_payload._robin_build_resume_turn_frames(
                conversation_id=conv_id,
                request_id=req_id,
                device_id=self.device_id,
                bard_mode_id=account_mode_id,
            )
            payload = _m_ve_gemini_common_protobuf._robin_pack_grpc_frames(
                resume_frames, compress=True
            )
            headers = _m_ve_gemini_common_protobuf._robin_apply_standard_grpc_headers(
                {
                    "Authorization": f"Bearer {self.access_token}",
                    "Content-Type": "application/grpc",
                    "TE": "trailers",
                    "grpc-accept-encoding": "identity,deflate,gzip",
                    "accept-encoding": "identity,gzip",
                    "User-Agent": _m_ve_gemini_common_models.GEMINI_ROBIN_GRPC_USER_AGENT,
                    "x-ios-bundle-identifier": "com.google.GeminiMacOS",
                    "accept-language": "en",
                },
                compressed=True,
            )
            if self.server_token:
                headers["X-Server-Token"] = self.server_token
            raw_rem = deadline - time.monotonic()
            if raw_rem <= 0.0:
                cur_phase = "h2_post"
                in_h2_post_phase = False
                raise asyncio.TimeoutError()
            rem = max(0.02, raw_rem)
            open_timeout_s = rem
            post_err_out.clear()
            cur_phase = "h2_post"
            in_h2_post_phase = True
            new_resp = await asyncio.wait_for(
                _m_ve_gemini_robin_auth._robin_post_http2_grpc(
                    _m_ve_gemini_common_models.GEMINI_ROBIN_PROD_URL,
                    headers,
                    payload,
                    end_stream=True,
                    mux=shared_mux,
                    avoid_mux=avoid_mux,
                    err_out=post_err_out,
                    timeout_s=rem,
                ),
                timeout=rem + _m_ve_core_config._ROBIN_IO_WAIT_OUTER_GRACE_S,
            )
            in_h2_post_phase = False
            if (
                new_resp.status == 401
                and self.credential is not None
                and self.token_refresher is not None
            ):
                first_401_gs = str(new_resp.headers.get("grpc-status") or "")
                first_401_gm = urllib.parse.unquote(
                    str(new_resp.headers.get("grpc-message") or "")
                )
                self._last_pq_rollover_failed_mux = None
                resp_401 = new_resp
                new_resp = None
                await self._release_pq_response_async(resp_401, reset=True)
                post_err_out.clear()
                in_h2_post_phase = False
                cur_phase = "auth_401_token_refresh"
                raw_rem = deadline - time.monotonic()
                if raw_rem <= 0.05:
                    open_timeout_s = max(0.0, raw_rem)
                    budget_starved = self._is_open_budget_starved(
                        eff_timeout, open_timeout_s
                    )
                    self._last_pq_rollover_error_kind = "auth_401_budget_exhausted"
                    _m_ve_gemini_common_flight_recorder._gemini_debug_log_event(
                        self.session_id,
                        "pq_rollover_failed",
                        {
                            "run_id": self.run.run_id,
                            "conversation_id": conv_id,
                            "request_id": req_id,
                            "rollover_reason": rollover_reason,
                            "http_status": 401,
                            "grpc_status": first_401_gs,
                            "grpc_message": first_401_gm,
                            "error_kind": "auth_401_budget_exhausted",
                            "phase": "auth_401_token_refresh",
                            "avoid_mux_used": avoid_mux_used,
                            "triggered_avoid_mux": False,
                            "timeout_seconds": float(eff_timeout),
                            "open_timeout_s": float(open_timeout_s),
                            "token_refresh_elapsed_s": float(token_refresh_elapsed_s),
                            "token_refresh_failed": bool(token_refresh_failed),
                            "token_refresh_timed_out": bool(token_refresh_timed_out),
                            "budget_starved": bool(budget_starved),
                            "resume_turn_already_finished": bool(
                                self.resume_turn_already_finished
                            ),
                        },
                    )
                    return None
                rem = raw_rem
                force_refresh_budget = self._compute_rollover_refresh_budget(
                    eff_timeout, rem, has_fallback_token=False
                )
                force_fail_seq_before = self._token_refresh_fail_seq
                force_refresh_started = time.monotonic()
                force_refresh_err: dict[str, object] = {}
                try:
                    if supports_ensure_timeout and supports_ensure_err_out:
                        force_coro = ensure_fn(
                            force=True,
                            timeout_s=force_refresh_budget,
                            err_out=force_refresh_err,
                        )
                    elif supports_ensure_timeout:
                        force_coro = ensure_fn(
                            force=True, timeout_s=force_refresh_budget
                        )
                    elif supports_ensure_err_out:
                        force_coro = ensure_fn(force=True, err_out=force_refresh_err)
                    else:
                        force_coro = ensure_fn(force=True)
                    force_wait_timeout = (
                        self._token_refresh_wait_timeout(
                            force_refresh_budget, outer=True
                        )
                        if supports_ensure_timeout
                        else force_refresh_budget
                    )
                    refreshed = await asyncio.wait_for(
                        force_coro,
                        timeout=force_wait_timeout,
                    )
                except asyncio.TimeoutError:
                    token_refresh_elapsed_s += max(
                        0.0, time.monotonic() - force_refresh_started
                    )
                    token_refresh_failed = True
                    token_refresh_timed_out = True
                    _llm_log.debug(
                        "Robin PQ rollover 401 force token refresh timed out (run=%s budget=%.2fs)",
                        self.run.run_id,
                        force_refresh_budget,
                    )
                    refreshed = ""
                else:
                    token_refresh_elapsed_s += max(
                        0.0, time.monotonic() - force_refresh_started
                    )
                    if (
                        bool(force_refresh_err.get("failed"))
                        if supports_ensure_err_out
                        else (self._token_refresh_fail_seq != force_fail_seq_before)
                    ):
                        token_refresh_failed = True
                force_failed_this_call = (
                    bool(force_refresh_err.get("failed"))
                    if supports_ensure_err_out
                    else (self._token_refresh_fail_seq != force_fail_seq_before)
                )
                if not refreshed or force_failed_this_call:
                    open_timeout_s = max(0.0, deadline - time.monotonic())
                    budget_starved = self._is_open_budget_starved(
                        eff_timeout, open_timeout_s
                    )
                    self._last_pq_rollover_error_kind = "auth_401_refresh_failed"
                    _m_ve_gemini_common_flight_recorder._gemini_debug_log_event(
                        self.session_id,
                        "pq_rollover_failed",
                        {
                            "run_id": self.run.run_id,
                            "conversation_id": conv_id,
                            "request_id": req_id,
                            "rollover_reason": rollover_reason,
                            "http_status": 401,
                            "grpc_status": first_401_gs,
                            "grpc_message": first_401_gm,
                            "error_kind": "auth_401_refresh_failed",
                            "phase": "auth_401_token_refresh",
                            "avoid_mux_used": avoid_mux_used,
                            "triggered_avoid_mux": False,
                            "timeout_seconds": float(eff_timeout),
                            "open_timeout_s": float(open_timeout_s),
                            "token_refresh_elapsed_s": float(token_refresh_elapsed_s),
                            "token_refresh_failed": bool(token_refresh_failed),
                            "token_refresh_timed_out": bool(token_refresh_timed_out),
                            "budget_starved": bool(budget_starved),
                            "resume_turn_already_finished": bool(
                                self.resume_turn_already_finished
                            ),
                        },
                    )
                    return None
                headers = dict(headers)
                headers["Authorization"] = f"Bearer {self.access_token}"
                raw_rem = deadline - time.monotonic()
                if raw_rem <= 0.0:
                    cur_phase = "h2_post"
                    in_h2_post_phase = False
                    raise asyncio.TimeoutError()
                rem = max(0.02, raw_rem)
                open_timeout_s = rem
                post_err_out.clear()
                cur_phase = "h2_post"
                in_h2_post_phase = True
                new_resp = await asyncio.wait_for(
                    _m_ve_gemini_robin_auth._robin_post_http2_grpc(
                        _m_ve_gemini_common_models.GEMINI_ROBIN_PROD_URL,
                        headers,
                        payload,
                        end_stream=True,
                        mux=shared_mux,
                        avoid_mux=avoid_mux,
                        err_out=post_err_out,
                        timeout_s=rem,
                    ),
                    timeout=rem + _m_ve_core_config._ROBIN_IO_WAIT_OUTER_GRACE_S,
                )
                in_h2_post_phase = False
            if new_resp is None:
                return None
            if new_resp.status >= 400:
                synth_kind = str(getattr(new_resp, "_synthetic_error_kind", "") or "")
                err_kind = (
                    synth_kind
                    or str(post_err_out.get("error_kind") or "")
                    or f"http_{new_resp.status}"
                )
                budget_starved = self._is_open_budget_starved(
                    eff_timeout, open_timeout_s
                )
                suppress_avoid_mux = budget_starved
                is_timeout_error = new_resp.status == 504 or err_kind == "open_timeout"
                triggered_avoid_mux = False
                if (
                    synth_kind not in ("get_mux_timeout", "mux_capacity_exhausted")
                    and not (is_timeout_error and suppress_avoid_mux)
                    and (
                        new_resp.status in (502, 504)
                        or synth_kind in ("open_timeout", "transport_error")
                    )
                ):
                    failed_mux = (
                        getattr(new_resp, "_mux", None)
                        or post_err_out.get("attempted_mux")
                        or shared_mux
                    )
                    if failed_mux is not None:
                        self._last_pq_rollover_failed_mux = failed_mux
                        triggered_avoid_mux = True
                elif avoid_mux is None:
                    self._last_pq_rollover_failed_mux = None
                err_detail = urllib.parse.unquote(
                    str(new_resp.headers.get("grpc-message") or "")
                )
                if not err_detail and getattr(new_resp, "_pending", None):
                    try:
                        err_detail = b"".join(new_resp._pending).decode(
                            "utf-8", "replace"
                        )
                    except Exception:
                        err_detail = ""
                err_detail_low = err_detail.lower()
                if (
                    "no longer in progress" in err_detail_low
                    or "requested turn to resume" in err_detail_low
                ):
                    self.resume_turn_already_finished = True
                self._last_pq_rollover_error_kind = str(err_kind or "")
                _m_ve_gemini_common_flight_recorder._gemini_debug_log_event(
                    self.session_id,
                    "pq_rollover_failed",
                    {
                        "run_id": self.run.run_id,
                        "conversation_id": conv_id,
                        "request_id": req_id,
                        "rollover_reason": rollover_reason,
                        "http_status": int(new_resp.status),
                        "grpc_status": str(new_resp.headers.get("grpc-status") or ""),
                        "grpc_message": err_detail,
                        "error_kind": err_kind,
                        "phase": str(post_err_out.get("phase") or cur_phase),
                        "avoid_mux_used": avoid_mux_used,
                        "triggered_avoid_mux": triggered_avoid_mux,
                        "timeout_seconds": float(eff_timeout),
                        "open_timeout_s": float(open_timeout_s),
                        "token_refresh_elapsed_s": float(token_refresh_elapsed_s),
                        "token_refresh_failed": bool(token_refresh_failed),
                        "token_refresh_timed_out": bool(token_refresh_timed_out),
                        "budget_starved": bool(budget_starved),
                        "resume_turn_already_finished": bool(
                            self.resume_turn_already_finished
                        ),
                    },
                )
                resp_failed = new_resp
                new_resp = None
                await self._release_pq_response_async(resp_failed, reset=True)
                return None
            return new_resp
        except asyncio.TimeoutError:
            if not in_h2_post_phase:
                open_timeout_s = max(0.0, deadline - time.monotonic())
            budget_starved = self._is_open_budget_starved(eff_timeout, open_timeout_s)
            suppress_avoid_mux = budget_starved
            triggered_avoid_mux = False
            is_get_mux_timeout = False
            if in_h2_post_phase:
                is_get_mux_timeout = post_err_out.get(
                    "error_kind"
                ) == "get_mux_timeout" or (
                    post_err_out.get("phase") == "get_mux"
                    and post_err_out.get("attempted_mux") is None
                )
                if not is_get_mux_timeout and not suppress_avoid_mux:
                    failed_mux = post_err_out.get("attempted_mux") or (
                        None if avoid_mux is not None else shared_mux
                    )
                    if failed_mux is not None:
                        self._last_pq_rollover_failed_mux = failed_mux
                        triggered_avoid_mux = True
                elif avoid_mux is None:
                    self._last_pq_rollover_failed_mux = None
            phase_val = (
                str(post_err_out.get("phase") or cur_phase)
                if in_h2_post_phase
                else cur_phase
            )
            if in_h2_post_phase and is_get_mux_timeout:
                err_kind_val = "get_mux_timeout"
            elif cur_phase in ("token_refresh", "auth_401_token_refresh"):
                err_kind_val = "token_refresh_timeout"
            else:
                err_kind_val = (
                    str(post_err_out.get("error_kind") or "")
                    if in_h2_post_phase
                    else ""
                ) or "timeout"
            self._last_pq_rollover_error_kind = err_kind_val
            _m_ve_gemini_common_flight_recorder._gemini_debug_log_event(
                self.session_id,
                "pq_rollover_failed",
                {
                    "run_id": self.run.run_id,
                    "conversation_id": conv_id,
                    "request_id": req_id,
                    "rollover_reason": rollover_reason,
                    "http_status": 0,
                    "grpc_status": "",
                    "grpc_message": "",
                    "error_kind": err_kind_val,
                    "phase": phase_val,
                    "avoid_mux_used": avoid_mux_used,
                    "triggered_avoid_mux": triggered_avoid_mux,
                    "timeout_seconds": float(eff_timeout),
                    "open_timeout_s": float(open_timeout_s),
                    "token_refresh_elapsed_s": float(token_refresh_elapsed_s),
                    "token_refresh_failed": bool(token_refresh_failed),
                    "token_refresh_timed_out": bool(token_refresh_timed_out),
                    "budget_starved": bool(budget_starved),
                    "resume_turn_already_finished": bool(
                        self.resume_turn_already_finished
                    ),
                },
            )
            if new_resp is not None:
                resp_to_drop = new_resp
                new_resp = None
                await self._release_pq_response_async(resp_to_drop, reset=True)
            return None
        except BaseException:
            if new_resp is not None:
                resp_to_drop = new_resp
                new_resp = None
                await self._release_pq_response_async(resp_to_drop, reset=True)
            raise

    async def _commit_pq_rollover_stream(
        self,
        new_resp: _m_ve_gemini_robin_h2_mux._RobinHTTP2Response,
        *,
        reason: str = "",
        seg_start_states: int | None = None,
        deadline: float | None = None,
    ) -> None:
        """Atomically switch active PQ stream to `new_resp`, then release old stream and optionally rollover ERT."""
        try:
            new_iter = new_resp.content.iter_any()
            if reason and reason != "recovery_retry":
                self._record_pq_close_diagnostics(
                    reason, seg_start_states=seg_start_states
                )
            old_resp = self.response
            try:
                new_resp.keep_open = True
            except Exception:
                pass
            self.response = new_resp
            self.iterator = new_iter
            self.pq_opened_monotonic = time.monotonic()
            self.run.pq_transport_state = "OPEN"
            self._last_pq_rollover_failed_mux = None
        except BaseException:
            await self._release_pq_response_async(new_resp, reset=True)
            raise
        await self._release_pq_response_async(old_resp, reset=True)
        conv_id = self.decoder.conversation_id
        if (
            self.has_robin_tools
            and conv_id
            and not self._is_ert_closing()
            and self.ert_response is None
            and not self.decoder._ert_pending_tool_calls()
            and not self.run.tool_ledger.has_active_background_or_dispatched(
                source="ert"
            )
        ):
            ert_timeout = (
                max(0.02, deadline - time.monotonic()) if deadline is not None else None
            )
            await self._rollover_ert_stream(timeout_s=ert_timeout)

    async def _rollover_pq_stream(
        self,
        *,
        timeout_s: float | None = None,
        avoid_mux: object | None = None,
        reason: str = "",
    ) -> bool:
        """Execute bounded `resumeTurn` ProcessQuery rollover on the shared HTTP/2 connection."""
        eff_timeout = (
            max(0.02, float(timeout_s))
            if timeout_s is not None
            else self._effective_pq_resume_timeout()
        )
        deadline = time.monotonic() + eff_timeout
        new_resp = await self._prepare_pq_rollover_stream(
            timeout_s=eff_timeout,
            avoid_mux=avoid_mux,
            reason=reason,
        )
        if new_resp is None:
            return False
        await self._commit_pq_rollover_stream(
            new_resp,
            reason=reason,
            deadline=deadline,
        )
        return True

    def _handle_ert_session_complete_wakeup(self) -> None:
        """Clear only ERT-sourced pending calls and chunks on RemoteToolSessionComplete."""
        all_pending = list(self.decoder.pending_tool_calls or [])
        dropped_ert_tc_ids = {
            str(tc.get("id") or "").strip()
            for tc in all_pending
            if isinstance(tc, dict)
            and tc.get("id")
            and str(tc.get("_source") or "ert") == "ert"
        }
        for tc_id in sorted(dropped_ert_tc_ids):
            self._retire_pending_tool_call(
                tc_id, reason="ert_session_complete", terminal_status="REPORTED"
            )
        self.run.ert_transport_state = "ENDED"
        if not self.decoder.pending_tool_calls:
            self.decoder.finish_reason = None
            if self.run.execution_state == "WAITING_TOOLS":
                self.run.execution_state = "RUNNING"
                if self.run.attachment_state != "TOOL_HANDOFF":
                    self.run.attachment_state = "STREAMING"
            if self.tools_resumed_event is not None:
                self.tools_resumed_event.set()
        _m_ve_gemini_common_flight_recorder._gemini_debug_log_event(
            self.session_id,
            "ert_session_complete_wakeup",
            {
                "run_id": self.run.run_id,
                "conversation_id": self.decoder.conversation_id,
                "request_id": self.decoder.request_id,
                "dropped_tool_calls": sorted(dropped_ert_tc_ids),
                "retained_relay_pending": len(self.decoder._relay_pending_tool_calls()),
            },
        )

    async def _ert_open_or_reconnect_stream(
        self,
        *,
        ert_connect_failures: int,
        ert_avoid_mux: object | None,
        ert_force_token_refresh: bool,
    ) -> tuple[object | None, int, object | None, bool, str]:
        """Attempt to open or reconnect the ERT stream. Returns (cur_iter, failures, avoid_mux, force_refresh, action)."""
        if (
            self._ert_handing_over
            or self._is_ert_closing()
            or self.run.execution_state == "TERMINAL"
            or self.decoder.is_completed
            or self.pq_recovery_exhausted
            or self.run.cancellation_state != "NONE"
        ):
            return (
                None,
                ert_connect_failures,
                ert_avoid_mux,
                ert_force_token_refresh,
                "break",
            )
        if not self.decoder.conversation_id:
            await asyncio.sleep(
                _m_ve_core_config._ROBIN_ERT_CONVERSATION_WAIT_INTERVAL_SECONDS
            )
            return (
                None,
                ert_connect_failures,
                ert_avoid_mux,
                ert_force_token_refresh,
                "continue",
            )
        ert_open_timeout = self._effective_pq_resume_timeout()
        ert_resp, ert_iter, open_err_out = await self._ensure_ert_stream_connected(
            timeout_s=ert_open_timeout,
            force_reconnect=bool(ert_avoid_mux is not None or ert_force_token_refresh),
            avoid_mux=ert_avoid_mux,
            force_token_refresh=ert_force_token_refresh,
        )
        ert_force_token_refresh = False
        if (
            self._ert_handing_over
            or self._is_ert_closing()
            or self.run.execution_state == "TERMINAL"
            or self.decoder.is_completed
            or self.pq_recovery_exhausted
            or self.run.cancellation_state != "NONE"
        ):
            return (
                None,
                ert_connect_failures,
                ert_avoid_mux,
                ert_force_token_refresh,
                "break",
            )
        if ert_resp is None or ert_iter is None:
            open_timed_out = bool(open_err_out.get("timed_out"))
            err_kind = str(open_err_out.get("error_kind") or "")
            if open_timed_out:
                _llm_log.warning(
                    "Robin ERT driver stream open timed out after %.1fs (run=%s)",
                    ert_open_timeout,
                    self.run.run_id,
                )
            if err_kind == "auth_401":
                ert_force_token_refresh = True
            is_get_mux_timeout = err_kind == "get_mux_timeout" or (
                open_err_out.get("phase") == "get_mux"
                and open_err_out.get("attempted_mux") is None
            )
            if not is_get_mux_timeout and err_kind in (
                "open_timeout",
                "transport_error",
            ):
                ert_avoid_mux = open_err_out.get("mux") or open_err_out.get(
                    "attempted_mux"
                )
            else:
                ert_avoid_mux = None
            ert_connect_failures += 1
            base_s = max(
                0.05,
                float(_m_ve_core_config._ROBIN_ERT_CONNECT_BACKOFF_BASE_SECONDS),
            )
            max_s = max(
                base_s,
                float(_m_ve_core_config._ROBIN_ERT_CONNECT_BACKOFF_MAX_SECONDS),
            )
            jitter = max(
                0.0,
                min(
                    0.95,
                    float(_m_ve_core_config._ROBIN_ERT_CONNECT_BACKOFF_JITTER_RATIO),
                ),
            )
            sleep_s = min(max_s, base_s * (2 ** min(10, ert_connect_failures - 1)))
            if jitter > 0.0 and sleep_s > 0.0:
                sleep_s *= 1.0 + random.uniform(-jitter, jitter)
                sleep_s = max(0.05, min(max_s, sleep_s))
            await asyncio.sleep(sleep_s)
            return (
                None,
                ert_connect_failures,
                ert_avoid_mux,
                ert_force_token_refresh,
                "continue",
            )
        return ert_iter, 0, None, False, "ok"

    def _commit_ert_wakeup_reconnect(self, now_mono: float, reason: str) -> None:
        self.last_ert_wakeup_monotonic = now_mono
        prev_step_ann = self.decoder.step_announced_count
        prev_step_rec = self.decoder.step_ert_received_count
        self.decoder.step_unmatched_pq_tool_monotonic = 0.0
        self.decoder.step_announced_ert_gen = 0
        self.decoder.step_cross_gen_unmatched_logged = False
        self._ert_last_ping_alive_monotonic = 0.0
        self.decoder.step_ert_wakeup_done = True
        self.decoder.step_announced_count = prev_step_rec
        self.decoder.step_wakeup_announced_count = max(
            int(getattr(self.decoder, "step_wakeup_announced_count", 0) or 0),
            prev_step_ann,
        )
        self.decoder.step_ert_wakeup_attempts = (
            int(getattr(self.decoder, "step_ert_wakeup_attempts", 0) or 0) + 1
        )
        _m_ve_gemini_common_flight_recorder._gemini_debug_log_event(
            self.session_id,
            "ert_wakeup_reconnect",
            {
                "run_id": self.run.run_id,
                "conversation_id": self.decoder.conversation_id,
                "ert_stream_gen": self._ert_stream_gen,
                "reason": reason,
                "announced_client_tools": len(self.decoder.announced_client_tool_ids),
                "ert_seen_tools": len(self.decoder.ert_seen_wire_call_ids),
                "step_announced": prev_step_ann,
                "step_received": prev_step_rec,
                "ert_buf_len": len(self.decoder._ert_buf),
            },
        )

    async def _ert_maybe_trigger_wakeup_reconnect(
        self,
        now_mono: float,
        has_unmatched_pq_tools: bool,
        ert_pending_tools: Sequence[object],
        *,
        next_ert_task: asyncio.Task[bytes] | None = None,
    ) -> tuple[bool, object | None]:
        if self.run.relay_mode or ert_pending_tools or self.decoder.is_completed:
            return False, None
        # Branch 1: decoupled partial-frame protection (before unmatched-PQ-tools check).
        if bool(self.decoder._ert_buf):
            if not self.decoder.has_active_ert_partial_frame(now_mono):
                self._commit_ert_wakeup_reconnect(now_mono, "ert_partial_frame_timeout")
                return True, None
            return False, None
        if not has_unmatched_pq_tools:
            return False, None
        # Branch 2a: deterministic closed transport check.
        ert_resp = self.ert_response
        ert_mux = getattr(ert_resp, "_mux", None)
        ert_state = getattr(ert_resp, "_state", None)
        mux_dead = ert_mux is not None and bool(getattr(ert_mux, "closed", False))
        stream_dead = (
            ert_resp is None
            or bool(getattr(ert_resp, "closed", False))
            or bool(getattr(ert_resp, "_done", False))
            or bool(getattr(ert_state, "closed", False))
            or bool(getattr(ert_state, "ended", False))
        )
        if mux_dead:
            self._commit_ert_wakeup_reconnect(now_mono, "ert_transport_unhealthy")
            return True, ert_mux
        if stream_dead:
            self._commit_ert_wakeup_reconnect(now_mono, "ert_transport_unhealthy")
            return True, None
        # Branch 2b: deterministic HTTP/2 PING liveness probe racing with inbound ERT frame.
        if next_ert_task is not None and next_ert_task.done():
            return False, None
        ping_reprobe_interval_s = max(
            0.05,
            float(_m_ve_core_config._ROBIN_ERT_PING_REPROBE_INTERVAL_SECONDS),
        )
        if (
            self._ert_last_ping_alive_monotonic > 0.0
            and (now_mono - self._ert_last_ping_alive_monotonic)
            < ping_reprobe_interval_s
        ):
            return False, None
        ping_status_fn = getattr(ert_resp, "ping_status", None)
        ping_fn = getattr(ert_resp, "ping", None)
        can_ping = (callable(ping_status_fn) or callable(ping_fn)) and (
            ert_mux is None
            or callable(getattr(ert_mux, "ping_status", None))
            or callable(getattr(ert_mux, "ping", None))
        )
        if can_ping:
            use_status_fn = ping_status_fn if callable(ping_status_fn) else None
            use_bool_fn = ping_fn if callable(ping_fn) else None

            async def _run_ping_status() -> Literal[
                "alive", "transient_timeout", "dead"
            ]:
                if use_status_fn is not None:
                    res = use_status_fn()
                    val = await res if inspect.isawaitable(res) else res
                    if val in ("alive", "transient_timeout", "dead"):
                        return val
                    return "alive" if bool(val) else "dead"
                assert use_bool_fn is not None
                res = use_bool_fn()
                val = await res if inspect.isawaitable(res) else res
                return "alive" if bool(val) else "dead"

            ping_task: asyncio.Task[Literal["alive", "transient_timeout", "dead"]] = (
                asyncio.create_task(_run_ping_status())
            )
            try:
                if next_ert_task is not None:
                    done, _ = await asyncio.wait(
                        {next_ert_task, ping_task},
                        return_when=asyncio.FIRST_COMPLETED,
                    )
                else:
                    done, _ = await asyncio.wait(
                        {ping_task},
                        return_when=asyncio.FIRST_COMPLETED,
                    )
            finally:
                if not ping_task.done():
                    ping_task.cancel()
                await asyncio.gather(ping_task, return_exceptions=True)
            if next_ert_task is not None and next_ert_task in done:
                return False, None
            try:
                status_val = ping_task.result()
            except asyncio.CancelledError:
                cur_t = asyncio.current_task()
                if cur_t is not None and cur_t.cancelling() > 0:
                    raise
                status_val = "dead"
            except Exception:
                status_val = "dead"
            if (
                self._is_ert_closing()
                or self.decoder.is_completed
                or self.ert_response is not ert_resp
            ):
                return False, None
            if status_val == "alive":
                self._ert_last_ping_alive_monotonic = time.monotonic()
                ann_gen = int(self.decoder.step_announced_ert_gen or 0)
                crossed_ert_gen = bool(ann_gen > 0 and self._ert_stream_gen > ann_gen)
                _m_ve_gemini_common_flight_recorder._gemini_debug_log_event(
                    self.session_id,
                    "ert_ping_alive",
                    {
                        "run_id": self.run.run_id,
                        "conversation_id": self.decoder.conversation_id,
                        "ert_stream_gen": self._ert_stream_gen,
                        "step_announced_ert_gen": ann_gen,
                        "crossed_ert_gen": crossed_ert_gen,
                        "step_announced": self.decoder.step_announced_count,
                        "step_received": self.decoder.step_ert_received_count,
                    },
                )
                if crossed_ert_gen and not self.decoder.step_cross_gen_unmatched_logged:
                    self.decoder.step_cross_gen_unmatched_logged = True
                    _m_ve_gemini_common_flight_recorder._gemini_debug_log_event(
                        self.session_id,
                        "ert_cross_gen_unmatched_tools",
                        {
                            "run_id": self.run.run_id,
                            "conversation_id": self.decoder.conversation_id,
                            "ert_stream_gen": self._ert_stream_gen,
                            "step_announced_ert_gen": ann_gen,
                            "step_announced": self.decoder.step_announced_count,
                            "step_received": self.decoder.step_ert_received_count,
                        },
                    )
                return False, None
            if status_val == "transient_timeout":
                self._ert_last_ping_alive_monotonic = time.monotonic()
                _m_ve_gemini_common_flight_recorder._gemini_debug_log_event(
                    self.session_id,
                    "ert_ping_timeout_transient",
                    {
                        "run_id": self.run.run_id,
                        "conversation_id": self.decoder.conversation_id,
                        "ert_stream_gen": self._ert_stream_gen,
                        "step_announced": self.decoder.step_announced_count,
                        "step_received": self.decoder.step_ert_received_count,
                    },
                )
                return False, None
            self._commit_ert_wakeup_reconnect(time.monotonic(), "ert_ping_failed")
            return True, ert_mux
        # Branch 2c: open stream without real PING capability — do not blind-disconnect.
        self.decoder.step_unmatched_pq_tool_monotonic = 0.0
        self.decoder.step_announced_ert_gen = 0
        self.decoder.step_cross_gen_unmatched_logged = False
        self._ert_last_ping_alive_monotonic = 0.0
        return False, None

    async def _ert_process_inbound_frame(self, raw_bytes: bytes) -> bool:
        """Decode and dispatch one ERT inbound chunk. Returns True if desync requires wakeup reconnect."""
        try:
            ert_chunks = self.decoder.feed_ert_bytes(bytes(raw_bytes))
        except _m_ve_gemini_common_protobuf._RobinGrpcFrameDesyncError as desync_exc:
            logger.warning(
                "ERT gRPC frame desync detected (run=%s conv=%s flag=%s length=%s buf_len=%s); discarding buffer and reconnecting",
                self.run.run_id,
                self.decoder.conversation_id,
                desync_exc.flag,
                desync_exc.length,
                desync_exc.buf_len,
            )
            _m_ve_gemini_common_flight_recorder._gemini_debug_log_event(
                self.session_id,
                "ert_frame_desync",
                {
                    "run_id": self.run.run_id,
                    "conversation_id": self.decoder.conversation_id,
                    "ert_stream_gen": self._ert_stream_gen,
                    "flag": desync_exc.flag,
                    "declared_length": desync_exc.length,
                    "buf_len": desync_exc.buf_len,
                },
            )
            self.decoder.on_ert_stream_rollover()
            return True
        await self._ert_dispatch_decoded_chunks(
            cast(list[dict[str, object]], ert_chunks),
            raw_len=len(raw_bytes),
            flush_outbound=True,
        )
        return False

    async def _ert_dispatch_decoded_chunks(
        self,
        ert_chunks: Sequence[dict[str, object]],
        *,
        raw_len: int,
        flush_outbound: bool = True,
    ) -> None:
        chunks_list: list[dict[str, object]] = list(ert_chunks)
        if self.decoder.ert_session_complete and (
            self.run.execution_state == "WAITING_TOOLS"
            or bool(self.decoder.pending_tool_calls)
            or bool(self.pending_tool_calls)
        ):
            chunks_list = []
            self._handle_ert_session_complete_wakeup()
        _m_ve_gemini_common_flight_recorder._gemini_debug_log_event(
            self.session_id,
            "ert_inbound",
            {
                "ert_stream_gen": self._ert_stream_gen,
                "raw_len": raw_len,
                "pending_tool_calls": len(self.decoder.pending_tool_calls),
                "pending_ert_outbound": len(self.decoder.pending_ert_outbound_frames),
            },
        )
        if flush_outbound and self.decoder.pending_ert_outbound_frames:
            self.awaiting_post_tool_progress = True
            self.progress_at_tool_submit = (
                len(self.run.state_tape.entries),
                len(self.run.answer_projector.committed_text),
            )
            self.last_submitted_ert_frames = list(
                self.decoder.pending_ert_outbound_frames
            )
            await self.flush_pending_ert_outbound()
        if self.decoder.pending_veh_mention_steer:
            self.decoder.pending_veh_mention_steer = False
            steer_call_meta = self.decoder.pending_veh_mention_steer_call
            self.decoder.pending_veh_mention_steer_call = None
            steer_wire_call_id = (
                steer_call_meta[0] if steer_call_meta is not None else ""
            )
            steer_wire_call_id_present = (
                steer_call_meta[1] if steer_call_meta is not None else True
            )
            self.pending_internal_veh_steer = True
            steer_conv_id = str(
                self.decoder.conversation_id
                or self.conversation_id
                or self.run.conversation_id
                or ""
            ).strip()
            steer_req_id = str(
                self.decoder.request_id or self.request_id or self.run.request_id or ""
            ).strip()
            await self.mux_queue.put(
                (
                    _m_ve_gemini_common_models.GEMINI_ROBIN_INTERNAL_VEH_STEER_EVENT,
                    {
                        "conv_id": steer_conv_id,
                        "active_req_id": steer_req_id,
                        "fallback_ert_chunks": chunks_list,
                        "wire_call_id": steer_wire_call_id,
                        "wire_call_id_present": steer_wire_call_id_present,
                    },
                )
            )
            return
        if chunks_list:
            await self.mux_queue.put(("ert_chunks", chunks_list))

    @staticmethod
    def _has_buffered_ert_data(resp: object | None) -> bool:
        if resp is None:
            return False
        st = getattr(resp, "_state", None)
        q_state = getattr(st, "queue", None)
        if q_state is not None:
            empty_fn = getattr(q_state, "empty", None)
            if callable(empty_fn):
                return not bool(empty_fn())
        q_resp = getattr(resp, "queue", None)
        if q_resp is not None:
            empty_fn = getattr(q_resp, "empty", None)
            if callable(empty_fn):
                return not bool(empty_fn())
        if isinstance(resp, _m_ve_gemini_robin_h2_mux._RobinHTTP2Response):
            if bool(getattr(resp, "_done", False)):
                return False
            pending = getattr(resp, "_pending", None)
            ended = bool(getattr(resp, "_ended", False))
            if not pending and not ended:
                return False
            return True
        return True

    async def _drain_uncommitted_ert_stream_before_release(
        self,
        resp: object | None,
        stream_iter: object | None,
        *,
        reason: str,
    ) -> int:
        if (
            resp is None
            or stream_iter is None
            or not callable(getattr(stream_iter, "__anext__", None))
            or resp is self.ert_response
            or stream_iter is self.ert_iterator
            or self._is_ert_closing()
            or self.decoder.is_completed
        ):
            return 0
        total_budget_s = max(
            0.01,
            float(_m_ve_core_config._ROBIN_MUX_FAST_RELEASE_TIMEOUT_SECONDS),
        )
        deadline = time.monotonic() + total_budget_s
        max_steps = 64
        has_queue = (
            getattr(getattr(resp, "_state", None), "queue", None) is not None
            or getattr(resp, "queue", None) is not None
        )
        if (
            not has_queue
            and isinstance(resp, _m_ve_gemini_robin_h2_mux._RobinHTTP2Response)
            and not bool(getattr(resp, "_ended", False))
        ):
            pending_init = getattr(resp, "_pending", None)
            max_steps = min(
                max_steps,
                len(pending_init)
                if isinstance(pending_init, (list, tuple, bytes, bytearray))
                else 0,
            )
        local_buf = bytearray()
        started_anext = False
        iter_exhausted = False
        try:
            for _ in range(max_steps):
                if not self._has_buffered_ert_data(resp):
                    break
                remaining = deadline - time.monotonic()
                if remaining <= 0.0:
                    break
                step_timeout = min(0.01, remaining)
                t = _m_ve_gemini_robin_payload._robin_start_anext_future(stream_iter)
                started_anext = True
                try:
                    done, _ = await asyncio.wait({t}, timeout=step_timeout)
                    if not done:
                        break
                    try:
                        chunk = t.result()
                    except StopAsyncIteration:
                        iter_exhausted = True
                        break
                    except asyncio.CancelledError:
                        raise
                    except Exception:
                        iter_exhausted = True
                        break
                    if isinstance(chunk, (bytes, bytearray)) and chunk:
                        local_buf.extend(chunk)
                finally:
                    await _m_ve_gemini_robin_payload._robin_cleanup_anext_future(t)
        finally:
            if started_anext and not iter_exhausted:
                aclose_fn = getattr(stream_iter, "aclose", None)
                if callable(aclose_fn):
                    try:
                        close_coro = cast(Callable[[], Awaitable[object]], aclose_fn)()
                        await asyncio.wait_for(close_coro, timeout=0.01)
                    except Exception:
                        pass
        if not local_buf:
            return 0
        if self._is_ert_closing() or self.decoder.is_completed:
            return 0
        total_raw_len = len(local_buf)
        frames: list[bytes] = []
        max_frame_bytes = int(_m_ve_gemini_common_protobuf._ROBIN_GRPC_MAX_FRAME_BYTES)
        while len(local_buf) >= 5:
            flag = local_buf[0]
            length = int.from_bytes(local_buf[1:5], "big")
            if (
                flag not in (0, 1)
                or length > max_frame_bytes
                or len(local_buf) < 5 + length
            ):
                break
            one_frame = bytearray(local_buf[: 5 + length])
            del local_buf[: 5 + length]
            try:
                unpacked = _m_ve_gemini_common_protobuf._robin_unpack_grpc_frames(
                    one_frame, strict=True
                )
            except Exception:
                break
            frames.extend(unpacked)
        if not frames:
            return 0
        all_chunks: list[dict[str, object]] = []
        rescued_frames = 0
        prev_last_ert_inbound_mono = self.decoder.last_ert_inbound_monotonic
        prev_session_complete = self.decoder.ert_session_complete
        for frame_bytes in frames:
            prev_transport_state = self.run.ert_transport_state
            try:
                frame_chunks = self.decoder.feed_ert_frame(frame_bytes)
            except Exception:
                continue
            rescued_frames += 1
            if (
                self.ert_response is not None
                and self.ert_response is not resp
                and self._is_ert_response_and_mux_alive(self.ert_response)
                and not self.decoder.ert_session_complete
                and prev_transport_state != "DISCONNECTED"
                and self.run.ert_transport_state == "DISCONNECTED"
            ):
                self.run.ert_transport_state = prev_transport_state
            if frame_chunks:
                all_chunks.extend(cast(list[dict[str, object]], frame_chunks))
        if (
            self.ert_response is not None
            and self.ert_response is not resp
            and bool(self.decoder._ert_buf)
        ):
            self.decoder.last_ert_inbound_monotonic = prev_last_ert_inbound_mono
        if (
            all_chunks
            or self.decoder.pending_veh_mention_steer
            or (self.decoder.ert_session_complete and not prev_session_complete)
        ):
            await self._ert_dispatch_decoded_chunks(
                all_chunks,
                raw_len=total_raw_len,
                flush_outbound=False,
            )
        if rescued_frames > 0:
            _m_ve_gemini_common_flight_recorder._gemini_debug_log_event(
                self.session_id,
                "ert_rollover_uncommitted_frames_salvaged",
                {
                    "run_id": self.run.run_id,
                    "ert_stream_gen": self._ert_stream_gen,
                    "reason": reason,
                    "rescued_frames": rescued_frames,
                    "rescued_chunks": len(all_chunks),
                },
            )
        return rescued_frames

    async def _ert_handle_disconnect_or_rollover(
        self, cur_iter: object, wakeup_reconnect: bool
    ) -> tuple[object | None, bool]:
        """Handle ERT stream teardown after inner pump exit. Returns (next_cur_iter, should_break)."""
        self.decoder.on_ert_stream_rollover()
        if (
            self.ert_iterator is not None
            and self.ert_iterator is not cur_iter
            and self._is_ert_response_alive(self.ert_response)
        ):
            _llm_log.debug(
                "Robin ERT driver switched to newer stream generation (run=%s ert_stream_gen=%d)",
                self.run.run_id,
                self._ert_stream_gen,
            )
            _m_ve_gemini_common_flight_recorder._gemini_debug_log_event(
                self.session_id,
                "ert_stream_gen_switched",
                {
                    "run_id": self.run.run_id,
                    "ert_stream_gen": self._ert_stream_gen,
                },
            )
            return self.ert_iterator, False
        if self.ert_response is not None:
            closed_gen = self._ert_stream_gen
            old_ert_resp = self.ert_response
            self.ert_response = None
            self.ert_iterator = None
            cleanup_cap = min(
                float(
                    _m_ve_core_config._ROBIN_ERT_DISCONNECT_ROLLOVER_CLEANUP_CAP_SECONDS
                ),
                self._effective_pq_resume_timeout(),
            )
            try:
                old_ert_resp.keep_open = False
                await asyncio.wait_for(
                    self._release_ert_response_async(old_ert_resp, reset=True),
                    timeout=cleanup_cap,
                )
            except asyncio.TimeoutError:
                _llm_log.debug(
                    "Robin ERT old stream async release timed out after %.1fs (run=%s)",
                    cleanup_cap,
                    self.run.run_id,
                )
            except Exception as rel_exc:
                _llm_log.debug(
                    "Robin ERT old stream async release failed (run=%s): %s",
                    self.run.run_id,
                    rel_exc,
                )
            finally:
                try:
                    old_ert_resp.release()
                except Exception:
                    pass
            _m_ve_gemini_common_flight_recorder._gemini_debug_log_event(
                self.session_id,
                "ert_stream_closed",
                {
                    "run_id": self.run.run_id,
                    "ert_stream_gen": closed_gen,
                    "reason": (
                        "wakeup_reconnect"
                        if wakeup_reconnect
                        else "disconnect_or_rollover"
                    ),
                },
            )
        premature_session_complete = bool(
            getattr(self.decoder, "ert_session_complete", False)
        )
        if (
            self._is_ert_closing()
            or self.decoder.is_completed
            or (premature_session_complete and not wakeup_reconnect)
            or not (
                wakeup_reconnect
                or isinstance(
                    self.response,
                    (
                        _m_ve_gemini_robin_h2_mux._RobinHTTP2Response,
                        _m_ve_gemini_robin_h2_mux._RobinMuxResponse,
                    ),
                )
            )
        ):
            if premature_session_complete:
                self.run.ert_transport_state = "ENDED"
            return None, True
        if wakeup_reconnect and premature_session_complete:
            self.decoder.ert_session_complete = False
        self.run.ert_transport_state = "ROLLING_OVER"
        if not wakeup_reconnect:
            await asyncio.sleep(
                _m_ve_core_config._ROBIN_ERT_ROLLOVER_RECONNECT_DELAY_SECONDS
            )
        return None, False

    async def _prepare_ert_rollover_stream(
        self,
        *,
        timeout_s: float,
        avoid_mux: object | None = None,
        force_token_refresh: bool = False,
    ) -> tuple[object | None, object | None, dict[str, object]]:
        """Open a replacement ERT stream off-lock for planned Make-Before-Break rollover."""
        err_out: dict[str, object] = {}
        conv_id = self.decoder.conversation_id or self.conversation_id
        if not conv_id or self._is_terminal_for_planned_rollover(False):
            err_out["error_kind"] = "ert_closing"
            return None, None, err_out
        eff_timeout = max(0.05, float(timeout_s))
        open_deadline = time.monotonic() + eff_timeout
        ert_resp: object | None = None
        ert_iter: object | None = None
        returned = False
        try:
            rem = max(0.05, open_deadline - time.monotonic())
            has_fallback_tok = bool(self.access_token) and not force_token_refresh
            refresh_budget = self._compute_rollover_refresh_budget(
                eff_timeout, rem, has_fallback_token=has_fallback_tok
            )
            ensure_fn = self._ensure_fresh_access_token
            supports_ensure_timeout = self._callable_supports_kwarg(
                ensure_fn, "timeout_s"
            )
            supports_ensure_force = self._callable_supports_kwarg(ensure_fn, "force")
            if force_token_refresh and supports_ensure_force:
                ensure_coro = (
                    ensure_fn(force=True, timeout_s=refresh_budget)
                    if supports_ensure_timeout
                    else ensure_fn(force=True)
                )
            else:
                ensure_coro = (
                    ensure_fn(timeout_s=refresh_budget)
                    if supports_ensure_timeout
                    else ensure_fn()
                )
            ensure_wait_timeout = (
                self._token_refresh_wait_timeout(refresh_budget, outer=True)
                if supports_ensure_timeout
                else refresh_budget
            )
            try:
                await asyncio.wait_for(ensure_coro, timeout=ensure_wait_timeout)
            except asyncio.TimeoutError:
                if not has_fallback_tok:
                    err_out["error_kind"] = "token_refresh_timeout"
                    err_out["timed_out"] = True
                    return None, None, err_out
            if self._is_terminal_for_planned_rollover(False):
                err_out["error_kind"] = "ert_closing"
                return None, None, err_out
            if (
                not self.access_token
                and self.credential is not None
                and self.token_refresher is not None
            ):
                err_out["error_kind"] = "token_refresh_failed"
                return None, None, err_out
            shared_mux = getattr(self.response, "_mux", None)
            if (
                shared_mux is not None
                and avoid_mux is not None
                and shared_mux is avoid_mux
            ):
                shared_mux = None
            if shared_mux is not None:
                pk = getattr(shared_mux, "pool_key", None)
                expected_auth = f"Bearer {self.access_token}"
                if (
                    isinstance(pk, tuple)
                    and len(pk) >= 2
                    and pk[1]
                    and pk[1] != expected_auth
                ):
                    shared_mux = None
            open_rem = max(0.02, open_deadline - time.monotonic())
            try:
                ert_resp, ert_iter = await asyncio.wait_for(
                    _m_ve_gemini_robin_turn_reconcile._robin_open_execute_remote_tools_stream(
                        self.http_session,
                        self.access_token,
                        conv_id,
                        server_token=self.server_token,
                        mux=shared_mux,
                        avoid_mux=avoid_mux,
                        timeout_s=open_rem,
                        err_out=err_out,
                    ),
                    timeout=open_rem
                    + float(_m_ve_core_config._ROBIN_IO_WAIT_OUTER_GRACE_S),
                )
            except asyncio.CancelledError:
                raise
            except asyncio.TimeoutError:
                err_out.setdefault("error_kind", "open_timeout")
                err_out["timed_out"] = True
                return None, None, err_out
            except Exception as exc:
                err_out.setdefault("error_kind", "transport_error")
                err_out.setdefault("detail", str(exc))
                return None, None, err_out
            if ert_resp is None or ert_iter is None:
                err_out.setdefault("error_kind", "open_failed")
                return None, None, err_out
            err_out["opened_mono"] = time.monotonic()
            returned = True
            return ert_resp, ert_iter, err_out
        finally:
            if ert_resp is not None and not returned:
                self._schedule_ert_response_release(ert_resp, reset=True)

    async def _release_uncommitted_ert_resp(self, resp: object | None) -> None:
        """Boundedly release an uncommitted replacement ERT response off-lock."""
        if resp is None or resp is self.ert_response:
            return
        cleanup_cap = min(
            float(_m_ve_core_config._ROBIN_ERT_DISCONNECT_ROLLOVER_CLEANUP_CAP_SECONDS),
            self._effective_pq_resume_timeout(),
        )
        try:
            cast(_RobinErtResponseProtocol, resp).keep_open = False
        except Exception:
            pass
        try:
            await asyncio.wait_for(
                self._release_ert_response_async(
                    cast(_RobinErtResponseProtocol, resp), reset=True
                ),
                timeout=cleanup_cap,
            )
        except Exception:
            pass
        finally:
            try:
                rel_fn = getattr(resp, "release", None)
                if callable(rel_fn):
                    rel_fn()
            except Exception:
                pass

    def _is_terminal_for_planned_rollover(self, wakeup_flag: bool) -> bool:
        return bool(
            self._is_ert_closing()
            or self._ert_handing_over
            or self.pending_internal_veh_steer
            or self.decoder.is_completed
            or (self.decoder.ert_session_complete and not wakeup_flag)
        )

    def _is_ert_response_and_mux_alive(self, resp: object | None) -> bool:
        if not self._is_ert_response_alive(resp):
            return False
        mux = getattr(resp, "_mux", None)
        return not (
            mux is not None
            and (
                bool(getattr(mux, "closed", False))
                or bool(getattr(mux, "draining", False))
            )
        )

    async def _commit_planned_ert_rollover(
        self,
        *,
        pr_resp: object,
        pr_iter: object,
        cur_iter: object,
        next_ert_task: asyncio.Task[bytes] | None,
        old_stream_invalid: bool,
        old_invalid_is_desync: bool,
        wakeup_reconnect: bool,
        planned_rollover_started_mono: float,
        uncommitted_holder: list[object | None],
        loop_st: _RobinRunActor._ErtLoopState | None = None,
        pr_opened_mono: float = 0.0,
        old_stream_invalid_mono: float = 0.0,
        expected_from_gen: int = 0,
    ) -> tuple[str, object, asyncio.Task[bytes] | None, bool, float]:
        """Run bounded serial drain, Pre-Commit Guard, non-blocking lock check, dual-lock CAS, and off-lock old-stream release.

        Returns `(action, new_cur_iter, new_next_ert_task, new_wakeup_reconnect, next_retry_mono)` where `action` is `"committed"`, `"deferred"`, `"continue"`, or `"break"`.
        """
        uncommitted_holder[0] = pr_resp
        if loop_st is not None:
            loop_st.uncommitted_iter = pr_iter
        expected_old_resp = self.ert_response
        started_from_gen = (
            expected_from_gen
            if expected_from_gen > 0
            else (
                (loop_st.parked_rollover_from_gen or loop_st.planned_rollover_from_gen)
                if loop_st is not None
                else 0
            )
        )
        expected_old_gen = (
            started_from_gen if started_from_gen > 0 else self._ert_stream_gen
        )
        old_drained_frames = 0
        drain_timed_out = False

        async def _park_or_release_transient(
            reason: str,
        ) -> tuple[str, object, asyncio.Task[bytes] | None, bool, float]:
            if loop_st is not None:
                now_p = time.monotonic()
                uncommitted_holder[0] = None
                loop_st.uncommitted_iter = None
                if (
                    loop_st.parked_rollover_resp is not pr_resp
                    or loop_st.parked_rollover_mono <= 0.0
                ):
                    loop_st.parked_rollover_mono = now_p
                loop_st.parked_rollover_resp = pr_resp
                loop_st.parked_rollover_iter = pr_iter
                loop_st.parked_rollover_opened_mono = pr_opened_mono
                loop_st.parked_rollover_started_mono = planned_rollover_started_mono
                loop_st.parked_rollover_from_gen = started_from_gen or expected_old_gen
                loop_st.parked_rollover_old_stream_invalid = bool(old_stream_invalid)
                loop_st.parked_rollover_old_invalid_is_desync = bool(
                    old_invalid_is_desync
                )
                loop_st.parked_rollover_old_stream_invalid_mono = float(
                    old_stream_invalid_mono
                )
                prev_reason = loop_st.parked_rollover_reason
                loop_st.parked_rollover_reason = reason
                next_retry = now_p + 0.05
                loop_st.parked_rollover_next_retry_mono = next_retry
                if reason != prev_reason:
                    _m_ve_gemini_common_flight_recorder._gemini_debug_log_event(
                        self.session_id,
                        "ert_rollover_deferred_parked",
                        {
                            "run_id": self.run.run_id,
                            "from_gen": expected_old_gen,
                            "reason": reason,
                            "old_stream_invalid": bool(old_stream_invalid),
                        },
                    )
                return "deferred", cur_iter, next_ert_task, wakeup_reconnect, next_retry
            held = uncommitted_holder[0]
            uncommitted_holder[0] = None
            if held is not None:
                try:
                    await self._drain_uncommitted_ert_stream_before_release(
                        held, pr_iter, reason=reason
                    )
                finally:
                    await self._release_uncommitted_ert_resp(held)
            _m_ve_gemini_common_flight_recorder._gemini_debug_log_event(
                self.session_id,
                "ert_rollover_aborted",
                {
                    "run_id": self.run.run_id,
                    "from_gen": expected_old_gen,
                    "reason": reason,
                },
            )
            if old_stream_invalid:
                await _m_ve_gemini_robin_payload._robin_cleanup_anext_future(
                    next_ert_task
                )
                if old_invalid_is_desync:
                    return "break", cur_iter, None, True, 0.0
                return "break", cur_iter, None, wakeup_reconnect, 0.0
            self.ert_rollover_deferred = True
            next_retry = time.monotonic() + max(
                0.05,
                float(_m_ve_core_config._ROBIN_ERT_CONNECT_BACKOFF_BASE_SECONDS),
            )
            return "continue", cur_iter, next_ert_task, wakeup_reconnect, next_retry

        # Step 1: Bounded serial drain of old stream reusing existing `next_ert_task`.
        if not old_stream_invalid:
            idle_window_s = max(
                0.01,
                float(_m_ve_core_config._ROBIN_MUX_FAST_RELEASE_TIMEOUT_SECONDS),
            )
            drain_cap_s = max(
                idle_window_s,
                float(_m_ve_core_config._ERT_POLL_TIMEOUT_SECONDS),
            )
            drain_deadline = time.monotonic() + drain_cap_s
            while True:
                rem_drain = drain_deadline - time.monotonic()
                if rem_drain <= 0.0:
                    drain_timed_out = True
                    break
                if next_ert_task is None:
                    next_ert_task = (
                        _m_ve_gemini_robin_payload._robin_start_anext_future(cur_iter)
                    )
                    if loop_st is not None:
                        loop_st.next_ert_task = next_ert_task
                drain_task = next_ert_task
                done_d, _ = await asyncio.wait(
                    {drain_task},
                    timeout=min(idle_window_s, rem_drain),
                )
                if not done_d:
                    break
                next_ert_task = None
                if loop_st is not None:
                    loop_st.next_ert_task = None
                try:
                    raw_d = drain_task.result()
                except StopAsyncIteration:
                    old_stream_invalid = True
                    if old_stream_invalid_mono <= 0.0:
                        old_stream_invalid_mono = time.monotonic()
                    break
                except asyncio.CancelledError:
                    raise
                except Exception:
                    old_stream_invalid = True
                    if old_stream_invalid_mono <= 0.0:
                        old_stream_invalid_mono = time.monotonic()
                    break
                if raw_d:
                    old_drained_frames += 1
                    if await self._ert_process_inbound_frame(raw_d):
                        old_stream_invalid = True
                        if old_stream_invalid_mono <= 0.0:
                            old_stream_invalid_mono = time.monotonic()
                        old_invalid_is_desync = True
                        break

        # Step 2: Pre-Commit Guard (terminal & internal steer & structural frame invariants).
        if self._is_terminal_for_planned_rollover(wakeup_reconnect):
            if loop_st is not None:
                loop_st.uncommitted_iter = None
                loop_st.clear_parked_rollover()
            held = uncommitted_holder[0]
            uncommitted_holder[0] = None
            if held is not None:
                try:
                    await self._drain_uncommitted_ert_stream_before_release(
                        held, pr_iter, reason="terminal_or_handover"
                    )
                finally:
                    await self._release_uncommitted_ert_resp(held)
            _m_ve_gemini_common_flight_recorder._gemini_debug_log_event(
                self.session_id,
                "ert_rollover_aborted",
                {
                    "run_id": self.run.run_id,
                    "from_gen": expected_old_gen,
                    "reason": "terminal_or_handover",
                },
            )
            if old_stream_invalid:
                if old_invalid_is_desync:
                    wakeup_reconnect = True
                return "break", cur_iter, next_ert_task, wakeup_reconnect, 0.0
            return "continue", cur_iter, next_ert_task, wakeup_reconnect, 0.0

        pre_abort_reason = ""
        if not old_stream_invalid:
            if drain_timed_out:
                pre_abort_reason = "drain_timeout"
            elif bool(self.decoder._ert_buf):
                pre_abort_reason = "ert_buf_nonempty"
        if pre_abort_reason:
            return await _park_or_release_transient(pre_abort_reason)

        # Step 3: Non-blocking lock check + dual-lock zero-await CAS commit.
        if self.ert_flush_lock is None:
            self.ert_flush_lock = asyncio.Lock()
        open_lock = self._get_ert_open_lock()
        if self.ert_flush_lock.locked() or open_lock.locked():
            return await _park_or_release_transient("lock_busy")

        def _is_eof_only_task(task: asyncio.Task[bytes]) -> bool:
            if not task.done() or task.cancelled():
                return False
            try:
                exc = task.exception()
            except asyncio.CancelledError:
                return False
            return isinstance(exc, StopAsyncIteration)

        cas_abort_reason = ""
        committed_to_gen = expected_old_gen
        async with self.ert_flush_lock:
            async with open_lock:
                if self._is_terminal_for_planned_rollover(wakeup_reconnect):
                    cas_abort_reason = "terminal_or_handover"
                elif (
                    self.ert_response is not expected_old_resp
                    or self._ert_stream_gen != expected_old_gen
                    or (
                        started_from_gen > 0
                        and self._ert_stream_gen != started_from_gen
                    )
                ):
                    cas_abort_reason = "cas_gen_mismatch"
                elif not self._is_ert_response_and_mux_alive(pr_resp):
                    cas_abort_reason = "new_stream_dead"
                elif (
                    not old_stream_invalid
                    and next_ert_task is not None
                    and next_ert_task.done()
                    and not _is_eof_only_task(next_ert_task)
                ):
                    cas_abort_reason = "ert_task_ready_in_cas"
                elif not old_stream_invalid and bool(self.decoder._ert_buf):
                    cas_abort_reason = "ert_buf_nonempty"

                if not cas_abort_reason:
                    if expected_old_resp is not None:
                        try:
                            expected_old_resp.set_write_guard(lambda: False)
                        except AttributeError:
                            pass
                    self._attach_ert_write_guard(
                        cast(_RobinErtResponseProtocol, pr_resp)
                    )
                    self.ert_response = pr_resp
                    self.ert_iterator = pr_iter
                    self.run.ert_transport_state = "OPEN"
                    self._ert_stream_gen += 1
                    self.decoder.ert_stream_gen = self._ert_stream_gen
                    committed_to_gen = self._ert_stream_gen
                    self.decoder.on_ert_stream_rollover()
                    self.ert_opened_monotonic = time.monotonic()
                    self._ert_last_ping_alive_monotonic = 0.0
                    self.ert_rollover_deferred = False
                    uncommitted_holder[0] = None
                    if loop_st is not None:
                        loop_st.uncommitted_iter = None
                        loop_st.clear_parked_rollover()

        if cas_abort_reason in ("ert_task_ready_in_cas", "ert_buf_nonempty"):
            return await _park_or_release_transient(cas_abort_reason)

        if cas_abort_reason:
            if loop_st is not None:
                loop_st.uncommitted_iter = None
                loop_st.clear_parked_rollover()
            held = uncommitted_holder[0]
            uncommitted_holder[0] = None
            if held is not None:
                try:
                    await self._drain_uncommitted_ert_stream_before_release(
                        held, pr_iter, reason=cas_abort_reason
                    )
                finally:
                    await self._release_uncommitted_ert_resp(held)
            _m_ve_gemini_common_flight_recorder._gemini_debug_log_event(
                self.session_id,
                "ert_rollover_aborted",
                {
                    "run_id": self.run.run_id,
                    "from_gen": expected_old_gen,
                    "reason": cas_abort_reason,
                },
            )
            if old_stream_invalid:
                await _m_ve_gemini_robin_payload._robin_cleanup_anext_future(
                    next_ert_task
                )
                next_ert_task = None
                if loop_st is not None:
                    loop_st.next_ert_task = None
                if old_invalid_is_desync:
                    wakeup_reconnect = True
                return "break", cur_iter, next_ert_task, wakeup_reconnect, 0.0
            return "continue", cur_iter, next_ert_task, wakeup_reconnect, 0.0

        # Step 4: Off-lock cursor swap, release old stream, consume late frame, cleanup old task.
        old_ert_task = next_ert_task
        next_ert_task = None
        if loop_st is not None:
            loop_st.next_ert_task = None
        pre_release_mono = time.monotonic()
        try:
            if expected_old_resp is not None:
                cleanup_cap = min(
                    float(
                        _m_ve_core_config._ROBIN_ERT_DISCONNECT_ROLLOVER_CLEANUP_CAP_SECONDS
                    ),
                    self._effective_pq_resume_timeout(),
                )
                try:
                    cast(_RobinErtResponseProtocol, expected_old_resp).keep_open = False
                except Exception:
                    pass
                try:
                    await asyncio.wait_for(
                        self._release_ert_response_async(
                            cast(_RobinErtResponseProtocol, expected_old_resp),
                            reset=True,
                        ),
                        timeout=cleanup_cap,
                    )
                except Exception:
                    pass
            await asyncio.sleep(0)
            if (
                not old_stream_invalid
                and old_ert_task is not None
                and old_ert_task.done()
                and not old_ert_task.cancelled()
                and old_ert_task.exception() is None
                and not self._is_ert_closing()
            ):
                late_raw = old_ert_task.result()
                if isinstance(late_raw, (bytes, bytearray)) and late_raw:
                    old_drained_frames += 1
                    await self._ert_process_inbound_frame(bytes(late_raw))
                    if bool(self.decoder._ert_buf):
                        self.decoder.on_ert_stream_rollover()
        finally:
            if expected_old_resp is not None:
                try:
                    rel_old = getattr(expected_old_resp, "release", None)
                    if callable(rel_old):
                        rel_old()
                except Exception:
                    pass
            await _m_ve_gemini_robin_payload._robin_cleanup_anext_future(old_ert_task)

        rollover_reason = (
            "old_stream_invalid_takeover" if old_stream_invalid else "planned_rollover"
        )
        opened_m = (
            pr_opened_mono if pr_opened_mono > 0.0 else planned_rollover_started_mono
        )
        if old_stream_invalid and old_stream_invalid_mono > 0.0:
            if opened_m > old_stream_invalid_mono:
                gap_ms = round((opened_m - old_stream_invalid_mono) * 1000.0, 1)
                overlap_ms = 0.0
            else:
                gap_ms = 0.0
                overlap_ms = round((old_stream_invalid_mono - opened_m) * 1000.0, 1)
        else:
            gap_ms = 0.0
            overlap_ms = round(max(0.0, (pre_release_mono - opened_m) * 1000.0), 1)
        _m_ve_gemini_common_flight_recorder._gemini_debug_log_event(
            self.session_id,
            "ert_stream_opened",
            {
                "run_id": self.run.run_id,
                "ert_stream_gen": committed_to_gen,
                "prev_gen": expected_old_gen,
                "reason": rollover_reason,
            },
        )
        _m_ve_gemini_common_flight_recorder._gemini_debug_log_event(
            self.session_id,
            "ert_stream_closed",
            {
                "run_id": self.run.run_id,
                "ert_stream_gen": expected_old_gen,
                "reason": rollover_reason,
            },
        )
        _m_ve_gemini_common_flight_recorder._gemini_debug_log_event(
            self.session_id,
            "ert_rollover_completed",
            {
                "run_id": self.run.run_id,
                "from_gen": expected_old_gen,
                "to_gen": committed_to_gen,
                "reason": rollover_reason,
                "gap_ms": gap_ms,
                "overlap_ms": overlap_ms,
                "old_drained_frames": old_drained_frames,
            },
        )
        if self.decoder.pending_ert_outbound_frames and not self._is_ert_closing():
            flush_t: asyncio.Task[None] = asyncio.create_task(
                self.flush_pending_ert_outbound()
            )
            self._ert_inflight_tasks.add(flush_t)

            def _on_post_rollover_flush_done(done_t: asyncio.Task[None]) -> None:
                self._ert_inflight_tasks.discard(done_t)
                if not done_t.cancelled():
                    try:
                        _ = done_t.exception()
                    except Exception:
                        pass

            flush_t.add_done_callback(_on_post_rollover_flush_done)
        return "committed", pr_iter, None, wakeup_reconnect, 0.0

    def _start_planned_ert_rollover_task(
        self,
        *,
        rollover_ownership: dict[str, bool],
        avoid_mux: object | None = None,
        force_token_refresh: bool = False,
    ) -> tuple[
        asyncio.Task[tuple[object | None, object | None, dict[str, object]]],
        float,
        dict[str, bool],
        int,
    ]:
        from_gen = self._ert_stream_gen
        _m_ve_gemini_common_flight_recorder._gemini_debug_log_event(
            self.session_id,
            "ert_rollover_started",
            {
                "run_id": self.run.run_id,
                "from_gen": from_gen,
            },
        )
        task_ownership: dict[str, bool] = {
            "claimed": False,
            "abandoned": False,
        }
        started_mono = time.monotonic()
        pr_task: asyncio.Task[
            tuple[object | None, object | None, dict[str, object]]
        ] = asyncio.create_task(
            self._prepare_ert_rollover_stream(
                timeout_s=self._effective_pq_resume_timeout(),
                avoid_mux=avoid_mux,
                force_token_refresh=force_token_refresh,
            )
        )
        self._ert_inflight_tasks.add(pr_task)

        def _on_planned_rollover_done(
            done_t: asyncio.Task[
                tuple[object | None, object | None, dict[str, object]]
            ],
        ) -> None:
            self._ert_inflight_tasks.discard(done_t)
            if (
                not rollover_ownership["driver_exited"]
                and not task_ownership["abandoned"]
            ) or task_ownership["claimed"]:
                return
            if done_t.cancelled():
                return
            try:
                if done_t.exception() is not None:
                    return
                res_resp, _r_iter, _r_err = done_t.result()
            except Exception:
                return
            if res_resp is not None and res_resp is not self.ert_response:
                task_ownership["claimed"] = True
                self._schedule_ert_response_release(res_resp, reset=True)

        pr_task.add_done_callback(_on_planned_rollover_done)
        return pr_task, started_mono, task_ownership, from_gen

    async def _await_planned_ert_rollover_result(
        self,
        pr_wait_task: asyncio.Task[
            tuple[object | None, object | None, dict[str, object]]
        ],
        *,
        task_ownership: dict[str, bool] | None,
    ) -> tuple[object | None, object | None, dict[str, object]]:
        pr_resp: object | None = None
        pr_iter: object | None = None
        pr_err: dict[str, object] = {}
        if not pr_wait_task.done():
            try:
                pr_resp, pr_iter, pr_err = await asyncio.wait_for(
                    pr_wait_task,
                    timeout=self._effective_pq_resume_timeout(),
                )
            except asyncio.CancelledError:
                cur_t = asyncio.current_task()
                if cur_t is not None and cur_t.cancelling() > 0:
                    raise
                pr_err = {"error_kind": "rollover_cancelled"}
            except asyncio.TimeoutError:
                try:
                    pr_wait_task.cancel()
                    await asyncio.gather(pr_wait_task, return_exceptions=True)
                    if (
                        pr_wait_task.done()
                        and not pr_wait_task.cancelled()
                        and pr_wait_task.exception() is None
                    ):
                        try:
                            res_resp, res_iter, _res_err = pr_wait_task.result()
                        except Exception:
                            res_resp = None
                            res_iter = None
                        if task_ownership is not None:
                            task_ownership["claimed"] = True
                        if res_resp is not None:
                            try:
                                await self._drain_uncommitted_ert_stream_before_release(
                                    res_resp,
                                    res_iter,
                                    reason="open_timeout_race",
                                )
                            finally:
                                await self._release_uncommitted_ert_resp(res_resp)
                finally:
                    if (
                        pr_wait_task.done()
                        and not pr_wait_task.cancelled()
                        and (task_ownership is None or not task_ownership["claimed"])
                        and pr_wait_task.exception() is None
                    ):
                        try:
                            fin_resp, _fin_iter, _fin_err = pr_wait_task.result()
                        except Exception:
                            fin_resp = None
                        if task_ownership is not None:
                            task_ownership["claimed"] = True
                        if fin_resp is not None and fin_resp is not self.ert_response:
                            self._schedule_ert_response_release(fin_resp, reset=True)
                    if task_ownership is not None and not task_ownership["claimed"]:
                        task_ownership["abandoned"] = True
                pr_err = {
                    "error_kind": "open_timeout",
                    "timed_out": True,
                }
            except Exception as pr_exc:
                pr_err = {
                    "error_kind": "transport_error",
                    "detail": str(pr_exc),
                }
        else:
            try:
                pr_resp, pr_iter, pr_err = pr_wait_task.result()
            except asyncio.CancelledError:
                cur_t = asyncio.current_task()
                if cur_t is not None and cur_t.cancelling() > 0:
                    raise
                pr_err = {"error_kind": "rollover_cancelled"}
            except Exception as pr_exc:
                pr_err = {
                    "error_kind": "transport_error",
                    "detail": str(pr_exc),
                }
        if task_ownership is not None:
            task_ownership["claimed"] = True
        return pr_resp, pr_iter, pr_err

    def _compute_planned_rollover_backoff(self, failures: int) -> float:
        base_s = max(
            0.05,
            float(_m_ve_core_config._ROBIN_ERT_CONNECT_BACKOFF_BASE_SECONDS),
        )
        max_s = max(
            base_s,
            float(_m_ve_core_config._ROBIN_ERT_CONNECT_BACKOFF_MAX_SECONDS),
        )
        return min(max_s, base_s * (2 ** min(10, max(0, failures - 1))))

    class _ErtLoopState:
        __slots__ = (
            "cur_iter",
            "ert_avoid_mux",
            "handover_drained",
            "last_defer_reason",
            "next_ert_task",
            "parked_rollover_from_gen",
            "parked_rollover_iter",
            "parked_rollover_mono",
            "parked_rollover_next_retry_mono",
            "parked_rollover_old_invalid_is_desync",
            "parked_rollover_old_stream_invalid",
            "parked_rollover_old_stream_invalid_mono",
            "parked_rollover_opened_mono",
            "parked_rollover_reason",
            "parked_rollover_resp",
            "parked_rollover_started_mono",
            "planned_rollover_avoid_mux",
            "planned_rollover_failures",
            "planned_rollover_force_refresh",
            "planned_rollover_from_gen",
            "planned_rollover_next_retry_mono",
            "planned_rollover_started_mono",
            "planned_rollover_task",
            "planned_rollover_task_ownership",
            "rollover_ownership",
            "uncommitted_holder",
            "uncommitted_iter",
            "use_ert_watchdog",
            "wakeup_reconnect",
        )

        def __init__(self, cur_iter: object | None) -> None:
            self.cur_iter: object | None = cur_iter
            self.ert_avoid_mux: object | None = None
            self.handover_drained: bool = False
            self.use_ert_watchdog: bool = False
            self.next_ert_task: asyncio.Task[bytes] | None = None
            self.wakeup_reconnect: bool = False
            self.planned_rollover_task: (
                asyncio.Task[tuple[object | None, object | None, dict[str, object]]]
                | None
            ) = None
            self.planned_rollover_task_ownership: dict[str, bool] | None = None
            self.planned_rollover_from_gen: int = 0
            self.planned_rollover_started_mono: float = 0.0
            self.planned_rollover_failures: int = 0
            self.planned_rollover_next_retry_mono: float = 0.0
            self.planned_rollover_avoid_mux: object | None = None
            self.planned_rollover_force_refresh: bool = False
            self.parked_rollover_resp: object | None = None
            self.parked_rollover_iter: object | None = None
            self.parked_rollover_opened_mono: float = 0.0
            self.parked_rollover_started_mono: float = 0.0
            self.parked_rollover_from_gen: int = 0
            self.parked_rollover_mono: float = 0.0
            self.parked_rollover_next_retry_mono: float = 0.0
            self.parked_rollover_reason: str = ""
            self.parked_rollover_old_stream_invalid: bool = False
            self.parked_rollover_old_invalid_is_desync: bool = False
            self.parked_rollover_old_stream_invalid_mono: float = 0.0
            self.last_defer_reason: str = ""
            self.rollover_ownership: dict[str, bool] = {
                "driver_exited": False,
            }
            self.uncommitted_holder: list[object | None] = [None]
            self.uncommitted_iter: object | None = None

        def clear_parked_rollover(self) -> object | None:
            resp = self.parked_rollover_resp
            self.parked_rollover_resp = None
            self.parked_rollover_iter = None
            self.parked_rollover_opened_mono = 0.0
            self.parked_rollover_started_mono = 0.0
            self.parked_rollover_from_gen = 0
            self.parked_rollover_mono = 0.0
            self.parked_rollover_next_retry_mono = 0.0
            self.parked_rollover_reason = ""
            self.parked_rollover_old_stream_invalid = False
            self.parked_rollover_old_invalid_is_desync = False
            self.parked_rollover_old_stream_invalid_mono = 0.0
            return resp

    def _ert_use_watchdog(self) -> bool:
        return _m_ve_core_config.GEMINI_ERT_ROLLOVER_SECONDS > 0 and isinstance(
            self.ert_response,
            (
                _m_ve_gemini_robin_h2_mux._RobinHTTP2Response,
                _m_ve_gemini_robin_h2_mux._RobinMuxResponse,
            ),
        )

    async def _cleanup_planned_rollover_state(
        self,
        loop_st: _RobinRunActor._ErtLoopState,
        *,
        salvage_buffered: bool = False,
    ) -> None:
        t = loop_st.planned_rollover_task
        loop_st.planned_rollover_task = None
        task_own = loop_st.planned_rollover_task_ownership
        loop_st.planned_rollover_task_ownership = None
        loop_st.planned_rollover_from_gen = 0
        loop_st.planned_rollover_avoid_mux = None
        loop_st.planned_rollover_force_refresh = False
        extra_resp: object | None = None
        extra_iter: object | None = None
        try:
            if t is not None:
                if not t.done():
                    t.cancel()
                    try:
                        await asyncio.wait_for(
                            asyncio.gather(t, return_exceptions=True),
                            timeout=_m_ve_core_config._ROBIN_ERT_CLEANUP_TASK_WAIT_SECONDS,
                        )
                    except Exception:
                        pass
                if (
                    (task_own is None or not task_own["claimed"])
                    and t.done()
                    and not t.cancelled()
                    and t.exception() is None
                ):
                    try:
                        res_resp, res_iter, _res_err = t.result()
                        if res_resp is not None:
                            extra_resp = res_resp
                            extra_iter = res_iter
                    except Exception:
                        pass
                    if task_own is not None:
                        task_own["claimed"] = True
        finally:
            if (
                t is not None
                and t.done()
                and not t.cancelled()
                and extra_resp is None
                and (task_own is None or not task_own["claimed"])
                and t.exception() is None
            ):
                try:
                    fin_resp, _fin_iter, _fin_err = t.result()
                except Exception:
                    fin_resp = None
                if task_own is not None:
                    task_own["claimed"] = True
                if fin_resp is not None and fin_resp is not self.ert_response:
                    self._schedule_ert_response_release(fin_resp, reset=True)
            if task_own is not None and not task_own["claimed"]:
                task_own["abandoned"] = True
        held_resp = loop_st.uncommitted_holder[0]
        held_iter = loop_st.uncommitted_iter
        loop_st.uncommitted_holder[0] = None
        loop_st.uncommitted_iter = None
        parked_iter = loop_st.parked_rollover_iter
        parked_resp = loop_st.clear_parked_rollover()
        to_release: list[tuple[object, object | None]] = []
        for cand_resp, cand_iter in (
            (held_resp, held_iter),
            (extra_resp, extra_iter),
            (parked_resp, parked_iter),
        ):
            if cand_resp is None or cand_resp is self.ert_response:
                continue
            merged = False
            for idx_seen, (seen_resp, seen_iter) in enumerate(to_release):
                if cand_resp is seen_resp:
                    if seen_iter is None and cand_iter is not None:
                        to_release[idx_seen] = (seen_resp, cand_iter)
                    merged = True
                    break
            if not merged:
                to_release.append((cand_resp, cand_iter))
        released_idx = 0
        try:
            for idx_rel, (cand_resp, cand_iter) in enumerate(to_release):
                released_idx = idx_rel + 1
                try:
                    if salvage_buffered:
                        await self._drain_uncommitted_ert_stream_before_release(
                            cand_resp, cand_iter, reason="cleanup_recoverable"
                        )
                finally:
                    await self._release_uncommitted_ert_resp(cand_resp)
        finally:
            for rem_resp, _rem_iter in to_release[released_idx:]:
                rel_fn = getattr(rem_resp, "release", None)
                if callable(rel_fn):
                    try:
                        rel_fn()
                    except Exception:
                        pass

    def _ert_prepare_wait_and_rollover(
        self,
        loop_st: _RobinRunActor._ErtLoopState,
        *,
        now_mono: float,
        has_unmatched_pq_tools: bool,
        ert_pending_tools: list[object],
        ledger: object | None,
    ) -> float | None:
        # ERT rollover is decided by ERT-source work only: a Relay
        # invocation in flight must never defer the ERT window.
        busy_with_tools = bool(ert_pending_tools) or (
            ledger is not None
            and hasattr(ledger, "has_active_background_or_dispatched")
            and bool(
                cast(
                    _m_ve_gemini_robin_tool_ledger._RobinToolLedger,
                    ledger,
                ).has_active_background_or_dispatched(source="ert")
            )
        )
        active_ert_partial = self.decoder.has_active_ert_partial_frame(now_mono)
        defer_reasons: list[str] = []
        if busy_with_tools:
            defer_reasons.append("busy_with_tools")
        if active_ert_partial:
            defer_reasons.append("active_ert_partial")
        if has_unmatched_pq_tools:
            defer_reasons.append("has_unmatched_pq_tools")
        if bool(self.decoder._ert_buf):
            defer_reasons.append("ert_buf_nonempty")
        if bool(self.decoder.pending_ert_outbound_frames):
            defer_reasons.append("pending_ert_outbound")
        if loop_st.next_ert_task is not None and loop_st.next_ert_task.done():
            defer_reasons.append("ert_task_ready")
        should_defer_rollover = bool(defer_reasons)

        needs_async_poll = (
            busy_with_tools
            or has_unmatched_pq_tools
            or bool(self.decoder._ert_buf)
            or bool(self.decoder.pending_ert_outbound_frames)
            or (self.run.execution_state == "RUNNING" and not self.decoder.is_completed)
        )
        wait_timeout: float | None = None
        if loop_st.use_ert_watchdog:
            elapsed = time.monotonic() - self.ert_opened_monotonic
            remaining = _m_ve_core_config.GEMINI_ERT_ROLLOVER_SECONDS - elapsed
            if remaining <= 0 or self.ert_rollover_deferred:
                if (
                    loop_st.parked_rollover_resp is not None
                    or self._is_terminal_for_planned_rollover(loop_st.wakeup_reconnect)
                ):
                    remaining = _m_ve_core_config._ERT_POLL_TIMEOUT_SECONDS
                elif should_defer_rollover:
                    self.ert_rollover_deferred = True
                    defer_reason_str = ",".join(defer_reasons)
                    if defer_reason_str != loop_st.last_defer_reason:
                        loop_st.last_defer_reason = defer_reason_str
                        _m_ve_gemini_common_flight_recorder._gemini_debug_log_event(
                            self.session_id,
                            "ert_rollover_deferred",
                            {
                                "run_id": self.run.run_id,
                                "ert_stream_gen": self._ert_stream_gen,
                                "defer_reason": defer_reason_str,
                            },
                        )
                    remaining = _m_ve_core_config._ERT_POLL_TIMEOUT_SECONDS
                else:
                    if loop_st.last_defer_reason:
                        loop_st.last_defer_reason = ""
                    if loop_st.planned_rollover_task is None:
                        if now_mono >= loop_st.planned_rollover_next_retry_mono:
                            req_avoid_mux = loop_st.planned_rollover_avoid_mux
                            req_force_refresh = loop_st.planned_rollover_force_refresh
                            loop_st.planned_rollover_force_refresh = False
                            (
                                loop_st.planned_rollover_task,
                                loop_st.planned_rollover_started_mono,
                                loop_st.planned_rollover_task_ownership,
                                loop_st.planned_rollover_from_gen,
                            ) = self._start_planned_ert_rollover_task(
                                rollover_ownership=loop_st.rollover_ownership,
                                avoid_mux=req_avoid_mux,
                                force_token_refresh=req_force_refresh,
                            )
                            remaining = _m_ve_core_config._ERT_POLL_TIMEOUT_SECONDS
                        else:
                            remaining = min(
                                _m_ve_core_config._ERT_POLL_TIMEOUT_SECONDS,
                                max(
                                    0.05,
                                    loop_st.planned_rollover_next_retry_mono - now_mono,
                                ),
                            )
                    else:
                        remaining = _m_ve_core_config._ERT_POLL_TIMEOUT_SECONDS
            wait_timeout = (
                min(
                    max(0.1, remaining),
                    _m_ve_core_config._ERT_POLL_TIMEOUT_SECONDS,
                )
                if needs_async_poll
                else max(0.1, remaining)
            )
        elif needs_async_poll:
            wait_timeout = _m_ve_core_config._ERT_POLL_TIMEOUT_SECONDS
        if loop_st.parked_rollover_resp is not None:
            retry_rem = max(0.01, loop_st.parked_rollover_next_retry_mono - now_mono)
            wait_timeout = (
                retry_rem if wait_timeout is None else min(wait_timeout, retry_rem)
            )
        if has_unmatched_pq_tools and self._ert_last_ping_alive_monotonic > 0.0:
            reprobe_rem = max(
                0.02,
                float(_m_ve_core_config._ROBIN_ERT_PING_REPROBE_INTERVAL_SECONDS)
                - (time.monotonic() - self._ert_last_ping_alive_monotonic),
            )
            wait_timeout = (
                reprobe_rem if wait_timeout is None else min(wait_timeout, reprobe_rem)
            )
        return wait_timeout

    async def _ert_handle_planned_rollover_completion(
        self,
        loop_st: _RobinRunActor._ErtLoopState,
        *,
        old_stream_invalid: bool,
        old_invalid_is_desync: bool,
        old_stream_invalid_mono: float = 0.0,
        dead_ert_mux: object | None = None,
    ) -> str:
        pr_wait_task = loop_st.planned_rollover_task
        task_own = loop_st.planned_rollover_task_ownership
        if pr_wait_task is None:
            return "continue"
        pr_resp, pr_iter, pr_err = await self._await_planned_ert_rollover_result(
            pr_wait_task,
            task_ownership=task_own,
        )
        if pr_resp is not None:
            loop_st.uncommitted_holder[0] = pr_resp
            loop_st.uncommitted_iter = pr_iter
        loop_st.planned_rollover_task = None
        loop_st.planned_rollover_task_ownership = None
        if pr_resp is None or pr_iter is None:
            loop_st.planned_rollover_from_gen = 0
            if pr_resp is not None:
                loop_st.uncommitted_holder[0] = None
                loop_st.uncommitted_iter = None
                await self._release_uncommitted_ert_resp(pr_resp)
            err_kind = str(pr_err.get("error_kind") or "open_failed")
            is_get_mux_timeout = err_kind == "get_mux_timeout"
            if err_kind in (
                "auth_401",
                "token_refresh_timeout",
                "token_refresh_failed",
            ):
                loop_st.planned_rollover_force_refresh = True
                loop_st.planned_rollover_avoid_mux = None
            elif not is_get_mux_timeout and err_kind in (
                "open_timeout",
                "transport_error",
            ):
                loop_st.planned_rollover_avoid_mux = pr_err.get("mux") or pr_err.get(
                    "attempted_mux"
                )
            else:
                loop_st.planned_rollover_avoid_mux = None
            loop_st.planned_rollover_failures += 1
            backoff_s = self._compute_planned_rollover_backoff(
                loop_st.planned_rollover_failures
            )
            loop_st.planned_rollover_next_retry_mono = time.monotonic() + backoff_s
            _m_ve_gemini_common_flight_recorder._gemini_debug_log_event(
                self.session_id,
                "ert_rollover_failed",
                {
                    "run_id": self.run.run_id,
                    "from_gen": self._ert_stream_gen,
                    "error_kind": err_kind,
                    "failures": loop_st.planned_rollover_failures,
                    "next_retry_s": round(backoff_s, 3),
                },
            )
            if old_stream_invalid:
                if old_invalid_is_desync:
                    loop_st.wakeup_reconnect = True
                return "break"
            return "continue"

        pr_on_dead_mux = (
            dead_ert_mux is not None and getattr(pr_resp, "_mux", None) is dead_ert_mux
        )
        if pr_on_dead_mux or not self._is_ert_response_and_mux_alive(pr_resp):
            from_gen_reject = loop_st.planned_rollover_from_gen or self._ert_stream_gen
            reject_reason = (
                "dead_ert_mux_wakeup" if pr_on_dead_mux else "new_stream_dead"
            )
            loop_st.planned_rollover_from_gen = 0
            loop_st.uncommitted_holder[0] = None
            loop_st.uncommitted_iter = None
            try:
                await self._drain_uncommitted_ert_stream_before_release(
                    pr_resp, pr_iter, reason=reject_reason
                )
            finally:
                await self._release_uncommitted_ert_resp(pr_resp)
            _m_ve_gemini_common_flight_recorder._gemini_debug_log_event(
                self.session_id,
                "ert_rollover_aborted",
                {
                    "run_id": self.run.run_id,
                    "from_gen": from_gen_reject,
                    "reason": reject_reason,
                },
            )
            if old_stream_invalid:
                if old_invalid_is_desync:
                    loop_st.wakeup_reconnect = True
                return "break"
            return "continue"

        raw_opened_mono = pr_err.get("opened_mono")
        pr_opened_mono = (
            float(raw_opened_mono) if isinstance(raw_opened_mono, (int, float)) else 0.0
        )
        (
            commit_action,
            new_cur_iter,
            new_next_task,
            new_wakeup_reconnect,
            retry_mono,
        ) = await self._commit_planned_ert_rollover(
            pr_resp=pr_resp,
            pr_iter=pr_iter,
            cur_iter=loop_st.cur_iter,
            next_ert_task=loop_st.next_ert_task,
            old_stream_invalid=old_stream_invalid,
            old_invalid_is_desync=old_invalid_is_desync,
            wakeup_reconnect=loop_st.wakeup_reconnect,
            planned_rollover_started_mono=loop_st.planned_rollover_started_mono,
            uncommitted_holder=loop_st.uncommitted_holder,
            loop_st=loop_st,
            pr_opened_mono=pr_opened_mono,
            old_stream_invalid_mono=old_stream_invalid_mono,
            expected_from_gen=loop_st.planned_rollover_from_gen,
        )
        loop_st.planned_rollover_from_gen = 0
        loop_st.cur_iter = new_cur_iter
        loop_st.next_ert_task = new_next_task
        loop_st.wakeup_reconnect = new_wakeup_reconnect
        if commit_action == "committed":
            loop_st.last_defer_reason = ""
            loop_st.planned_rollover_failures = 0
            loop_st.planned_rollover_next_retry_mono = 0.0
            loop_st.planned_rollover_avoid_mux = None
            loop_st.planned_rollover_force_refresh = False
            loop_st.use_ert_watchdog = self._ert_use_watchdog()
            return "continue"
        if commit_action == "deferred":
            return "continue"
        if retry_mono > 0.0:
            loop_st.planned_rollover_next_retry_mono = retry_mono
        if commit_action == "break":
            return "break"
        return "continue"

    async def _release_parked_rollover_with_reason(
        self,
        loop_st: _RobinRunActor._ErtLoopState,
        reason: str,
        *,
        expired: bool = False,
    ) -> None:
        from_gen = loop_st.parked_rollover_from_gen or self._ert_stream_gen
        parked_iter = loop_st.parked_rollover_iter
        parked_resp = loop_st.clear_parked_rollover()
        if parked_resp is not None and parked_resp is not self.ert_response:
            try:
                await self._drain_uncommitted_ert_stream_before_release(
                    parked_resp, parked_iter, reason=reason
                )
            finally:
                await self._release_uncommitted_ert_resp(parked_resp)
        if expired:
            loop_st.planned_rollover_failures += 1
            backoff_s = self._compute_planned_rollover_backoff(
                loop_st.planned_rollover_failures
            )
            loop_st.planned_rollover_next_retry_mono = time.monotonic() + backoff_s
            self.ert_rollover_deferred = True
            _m_ve_gemini_common_flight_recorder._gemini_debug_log_event(
                self.session_id,
                "ert_rollover_parked_expired",
                {
                    "run_id": self.run.run_id,
                    "from_gen": from_gen,
                    "reason": reason,
                    "failures": loop_st.planned_rollover_failures,
                    "next_retry_s": round(backoff_s, 3),
                },
            )
        else:
            _m_ve_gemini_common_flight_recorder._gemini_debug_log_event(
                self.session_id,
                "ert_rollover_aborted",
                {
                    "run_id": self.run.run_id,
                    "from_gen": from_gen,
                    "reason": reason,
                },
            )

    async def _retry_parked_ert_rollover_commit(
        self, loop_st: _RobinRunActor._ErtLoopState
    ) -> str:
        pr_resp = loop_st.parked_rollover_resp
        pr_iter = loop_st.parked_rollover_iter
        if pr_resp is None or pr_iter is None:
            loop_st.clear_parked_rollover()
            return "continue"
        (
            commit_action,
            new_cur_iter,
            new_next_task,
            new_wakeup_reconnect,
            retry_mono,
        ) = await self._commit_planned_ert_rollover(
            pr_resp=pr_resp,
            pr_iter=pr_iter,
            cur_iter=loop_st.cur_iter,
            next_ert_task=loop_st.next_ert_task,
            old_stream_invalid=loop_st.parked_rollover_old_stream_invalid,
            old_invalid_is_desync=loop_st.parked_rollover_old_invalid_is_desync,
            wakeup_reconnect=loop_st.wakeup_reconnect,
            planned_rollover_started_mono=loop_st.parked_rollover_started_mono,
            uncommitted_holder=loop_st.uncommitted_holder,
            loop_st=loop_st,
            pr_opened_mono=loop_st.parked_rollover_opened_mono,
            old_stream_invalid_mono=loop_st.parked_rollover_old_stream_invalid_mono,
            expected_from_gen=loop_st.parked_rollover_from_gen,
        )
        loop_st.cur_iter = new_cur_iter
        loop_st.next_ert_task = new_next_task
        loop_st.wakeup_reconnect = new_wakeup_reconnect
        if commit_action == "committed":
            loop_st.last_defer_reason = ""
            loop_st.planned_rollover_failures = 0
            loop_st.planned_rollover_next_retry_mono = 0.0
            loop_st.planned_rollover_avoid_mux = None
            loop_st.planned_rollover_force_refresh = False
            loop_st.use_ert_watchdog = self._ert_use_watchdog()
            return "committed"
        if commit_action == "deferred":
            return "deferred"
        if retry_mono > 0.0:
            loop_st.planned_rollover_next_retry_mono = retry_mono
        if commit_action == "break":
            return "break"
        return "continue"

    async def _ert_drive_active_stream(
        self, loop_st: _RobinRunActor._ErtLoopState
    ) -> None:
        while True:
            if self._is_ert_closing():
                break
            if not loop_st.handover_drained:
                loop_st.handover_drained = True
                if self.decoder._ert_buf:
                    if await self._ert_process_inbound_frame(b""):
                        loop_st.wakeup_reconnect = True
                        break
                    if self._is_ert_closing():
                        break
            flushed_in_tick = False
            ledger = getattr(self.run, "tool_ledger", None)
            if ledger is not None:
                async_frames = ledger.collect_async_keepalive_frames()
                if async_frames:
                    _m_ve_gemini_common_flight_recorder._gemini_debug_log_event(
                        self.session_id,
                        "ert_keepalive",
                        {"frames_count": len(async_frames)},
                    )
                    self.decoder.pending_ert_outbound_frames.extend(async_frames)
                    await self.flush_pending_ert_outbound()
                    flushed_in_tick = True
            if (
                not flushed_in_tick
                and self.decoder.pending_ert_outbound_frames
                and not self._is_ert_closing()
                and (self.ert_flush_lock is None or not self.ert_flush_lock.locked())
            ):
                await self.flush_pending_ert_outbound()

            if (
                self.ert_iterator is not None
                and self.ert_iterator is not loop_st.cur_iter
            ):
                await self._cleanup_planned_rollover_state(
                    loop_st, salvage_buffered=True
                )
                await _m_ve_gemini_robin_payload._robin_cleanup_anext_future(
                    loop_st.next_ert_task
                )
                loop_st.next_ert_task = None
                loop_st.last_defer_reason = ""
                loop_st.planned_rollover_failures = 0
                loop_st.planned_rollover_next_retry_mono = 0.0
                self.decoder.on_ert_stream_rollover()
                loop_st.cur_iter = self.ert_iterator
                loop_st.use_ert_watchdog = self._ert_use_watchdog()

            if loop_st.parked_rollover_resp is not None:
                now_pk = time.monotonic()
                drop_reason = ""
                if self._is_terminal_for_planned_rollover(loop_st.wakeup_reconnect):
                    drop_reason = "terminal_or_handover"
                elif (
                    loop_st.parked_rollover_from_gen > 0
                    and self._ert_stream_gen != loop_st.parked_rollover_from_gen
                ):
                    drop_reason = "cas_gen_mismatch"
                elif not self._is_ert_response_and_mux_alive(
                    loop_st.parked_rollover_resp
                ):
                    drop_reason = "new_stream_dead"
                elif (
                    loop_st.parked_rollover_mono > 0.0
                    and now_pk - loop_st.parked_rollover_mono
                    >= float(_m_ve_core_config._ROBIN_ERT_CONNECT_BACKOFF_MAX_SECONDS)
                ):
                    drop_reason = "parked_ttl_expired"
                if drop_reason:
                    was_old_invalid = loop_st.parked_rollover_old_stream_invalid
                    was_desync = loop_st.parked_rollover_old_invalid_is_desync
                    await self._release_parked_rollover_with_reason(
                        loop_st,
                        drop_reason,
                        expired=(drop_reason == "parked_ttl_expired"),
                    )
                    if was_old_invalid:
                        await _m_ve_gemini_robin_payload._robin_cleanup_anext_future(
                            loop_st.next_ert_task
                        )
                        loop_st.next_ert_task = None
                        if was_desync:
                            loop_st.wakeup_reconnect = True
                        break
                elif loop_st.parked_rollover_old_stream_invalid:
                    # Branch A: old stream already invalid + new stream parked -> skip wakeup & old __anext__.
                    retry_rem = loop_st.parked_rollover_next_retry_mono - now_pk
                    if retry_rem > 0.0:
                        await asyncio.sleep(max(0.01, retry_rem))
                        continue
                    pk_action = await self._retry_parked_ert_rollover_commit(loop_st)
                    if pk_action == "break":
                        break
                    continue
                else:
                    # Branch B: old stream healthy + new stream parked -> drain old stream first if buffered/ready.
                    old_has_pending_read = bool(self.decoder._ert_buf) or (
                        loop_st.next_ert_task is not None
                        and loop_st.next_ert_task.done()
                    )
                    if (
                        not old_has_pending_read
                        and now_pk >= loop_st.parked_rollover_next_retry_mono
                    ):
                        pk_action = await self._retry_parked_ert_rollover_commit(
                            loop_st
                        )
                        if pk_action == "break":
                            break
                        if pk_action == "committed":
                            continue

            now_mono = time.monotonic()
            has_unmatched_pq_tools = (
                not self.run.relay_mode
                and self.decoder.step_announced_count
                > self.decoder.step_ert_received_count
                and self.decoder.step_unmatched_pq_tool_monotonic > 0.0
                and not self.decoder.step_ert_wakeup_done
            )
            ert_pending_tools = self.decoder._ert_pending_tool_calls()
            if (
                has_unmatched_pq_tools
                and not ert_pending_tools
                and not self.decoder.is_completed
                and not self.decoder._ert_buf
                and loop_st.next_ert_task is None
            ):
                loop_st.next_ert_task = (
                    _m_ve_gemini_robin_payload._robin_start_anext_future(
                        loop_st.cur_iter
                    )
                )
            (
                should_wakeup,
                dead_ert_mux,
            ) = await self._ert_maybe_trigger_wakeup_reconnect(
                now_mono,
                has_unmatched_pq_tools,
                ert_pending_tools,
                next_ert_task=loop_st.next_ert_task,
            )
            if should_wakeup:
                if dead_ert_mux is not None:
                    loop_st.ert_avoid_mux = dead_ert_mux
                has_rollover_candidate_wu = (
                    loop_st.planned_rollover_task is not None
                    or loop_st.parked_rollover_resp is not None
                )
                if (
                    has_rollover_candidate_wu
                    and not self._is_terminal_for_planned_rollover(
                        loop_st.wakeup_reconnect
                    )
                ):
                    wu_mono = time.monotonic()
                    if loop_st.parked_rollover_resp is not None:
                        parked_on_dead_mux = (
                            dead_ert_mux is not None
                            and getattr(loop_st.parked_rollover_resp, "_mux", None)
                            is dead_ert_mux
                        )
                        if (
                            parked_on_dead_mux
                            or not self._is_ert_response_and_mux_alive(
                                loop_st.parked_rollover_resp
                            )
                        ):
                            await self._release_parked_rollover_with_reason(
                                loop_st,
                                "dead_ert_mux_wakeup"
                                if parked_on_dead_mux
                                else "new_stream_dead",
                            )
                            loop_st.wakeup_reconnect = True
                            break
                        loop_st.parked_rollover_old_stream_invalid = True
                        loop_st.parked_rollover_old_invalid_is_desync = True
                        if loop_st.parked_rollover_old_stream_invalid_mono <= 0.0:
                            loop_st.parked_rollover_old_stream_invalid_mono = wu_mono
                        loop_st.parked_rollover_next_retry_mono = 0.0
                        continue
                    action_wu = await self._ert_handle_planned_rollover_completion(
                        loop_st,
                        old_stream_invalid=True,
                        old_invalid_is_desync=True,
                        old_stream_invalid_mono=wu_mono,
                        dead_ert_mux=dead_ert_mux,
                    )
                    if action_wu == "break":
                        break
                    continue
                loop_st.wakeup_reconnect = True
                break
            if (
                self.ert_iterator is not None
                and self.ert_iterator is not loop_st.cur_iter
            ):
                continue

            wait_timeout = self._ert_prepare_wait_and_rollover(
                loop_st,
                now_mono=now_mono,
                has_unmatched_pq_tools=has_unmatched_pq_tools,
                ert_pending_tools=cast(list[object], ert_pending_tools),
                ledger=ledger,
            )

            if loop_st.next_ert_task is None:
                loop_st.next_ert_task = (
                    _m_ve_gemini_robin_payload._robin_start_anext_future(
                        loop_st.cur_iter
                    )
                )
            ert_task: asyncio.Task[bytes] = loop_st.next_ert_task
            wait_tasks: set[asyncio.Task[object]] = {
                cast(asyncio.Task[object], ert_task)
            }
            if loop_st.planned_rollover_task is not None:
                wait_tasks.add(
                    cast(asyncio.Task[object], loop_st.planned_rollover_task)
                )

            if wait_timeout is not None:
                done, _ = await asyncio.wait(
                    wait_tasks,
                    timeout=wait_timeout,
                    return_when=asyncio.FIRST_COMPLETED,
                )
                if not done:
                    continue
            else:
                idle_cap = self._effective_non_watchdog_idle_cap()
                done, _ = await asyncio.wait(
                    wait_tasks,
                    timeout=idle_cap,
                    return_when=asyncio.FIRST_COMPLETED,
                )
                if not done:
                    await _m_ve_gemini_robin_payload._robin_cleanup_anext_future(
                        ert_task
                    )
                    loop_st.next_ert_task = None
                    break

            old_stream_invalid = False
            old_invalid_is_desync = False
            old_stream_invalid_mono = 0.0
            has_rollover_candidate = (
                loop_st.planned_rollover_task is not None
                or loop_st.parked_rollover_resp is not None
            )
            if ert_task in done:
                loop_st.next_ert_task = None
                try:
                    raw_bytes = ert_task.result()
                except StopAsyncIteration:
                    if (
                        has_rollover_candidate
                        and not self._is_terminal_for_planned_rollover(
                            loop_st.wakeup_reconnect
                        )
                    ):
                        old_stream_invalid = True
                        if old_stream_invalid_mono <= 0.0:
                            old_stream_invalid_mono = time.monotonic()
                    else:
                        raise
                except Exception:
                    if (
                        has_rollover_candidate
                        and not self._is_terminal_for_planned_rollover(
                            loop_st.wakeup_reconnect
                        )
                    ):
                        old_stream_invalid = True
                        if old_stream_invalid_mono <= 0.0:
                            old_stream_invalid_mono = time.monotonic()
                    else:
                        raise
                else:
                    if raw_bytes:
                        if await self._ert_process_inbound_frame(raw_bytes):
                            if (
                                has_rollover_candidate
                                and not self._is_terminal_for_planned_rollover(
                                    loop_st.wakeup_reconnect
                                )
                            ):
                                old_stream_invalid = True
                                if old_stream_invalid_mono <= 0.0:
                                    old_stream_invalid_mono = time.monotonic()
                                old_invalid_is_desync = True
                            else:
                                loop_st.wakeup_reconnect = True
                                break
                    if not old_stream_invalid and (
                        loop_st.planned_rollover_task is None
                        or not loop_st.planned_rollover_task.done()
                    ):
                        continue

            if old_stream_invalid and loop_st.parked_rollover_resp is not None:
                loop_st.parked_rollover_old_stream_invalid = True
                loop_st.parked_rollover_old_invalid_is_desync = old_invalid_is_desync
                if loop_st.parked_rollover_old_stream_invalid_mono <= 0.0:
                    loop_st.parked_rollover_old_stream_invalid_mono = (
                        old_stream_invalid_mono
                    )
                loop_st.parked_rollover_next_retry_mono = 0.0
                continue

            if loop_st.planned_rollover_task is not None and (
                loop_st.planned_rollover_task.done() or old_stream_invalid
            ):
                action = await self._ert_handle_planned_rollover_completion(
                    loop_st,
                    old_stream_invalid=old_stream_invalid,
                    old_invalid_is_desync=old_invalid_is_desync,
                    old_stream_invalid_mono=old_stream_invalid_mono,
                )
                if action == "break":
                    break
                continue

    async def _ert_driver_loop(self, initial_iter: Any = None) -> None:
        """Background ERT bidirectional stream driver with in-place `list_mcp`, wake-up watchdog, and Make-Before-Break 240s rollover."""
        if self.ert_opened_monotonic <= 0.0:
            self.ert_opened_monotonic = time.monotonic()
        loop_st = _RobinRunActor._ErtLoopState(cur_iter=initial_iter)
        ert_connect_failures: int = 0
        ert_force_token_refresh: bool = False

        try:
            while not self._is_ert_closing():
                if loop_st.cur_iter is None:
                    (
                        loop_st.cur_iter,
                        ert_connect_failures,
                        loop_st.ert_avoid_mux,
                        ert_force_token_refresh,
                        open_action,
                    ) = await self._ert_open_or_reconnect_stream(
                        ert_connect_failures=ert_connect_failures,
                        ert_avoid_mux=loop_st.ert_avoid_mux,
                        ert_force_token_refresh=ert_force_token_refresh,
                    )
                    if open_action == "break":
                        break
                    if open_action == "continue":
                        continue

                loop_st.use_ert_watchdog = self._ert_use_watchdog()
                loop_st.next_ert_task = None
                loop_st.wakeup_reconnect = False
                drive_cancelled = False
                try:
                    await self._ert_drive_active_stream(loop_st)
                except StopAsyncIteration:
                    pass
                except asyncio.CancelledError:
                    drive_cancelled = True
                    if (
                        self._ert_handing_over
                        and loop_st.next_ert_task is not None
                        and loop_st.next_ert_task.done()
                        and not loop_st.next_ert_task.cancelled()
                        and loop_st.next_ert_task.exception() is None
                    ):
                        raw_chunk = loop_st.next_ert_task.result()
                        if isinstance(raw_chunk, (bytes, bytearray)) and raw_chunk:
                            self.decoder._ert_buf.extend(raw_chunk)
                    await _m_ve_gemini_robin_payload._robin_cleanup_anext_future(
                        loop_st.next_ert_task
                    )
                    loop_st.next_ert_task = None
                    raise
                except BaseException:
                    pass
                finally:
                    await self._cleanup_planned_rollover_state(
                        loop_st, salvage_buffered=not drive_cancelled
                    )
                await _m_ve_gemini_robin_payload._robin_cleanup_anext_future(
                    loop_st.next_ert_task
                )
                loop_st.next_ert_task = None
                (
                    loop_st.cur_iter,
                    should_break,
                ) = await self._ert_handle_disconnect_or_rollover(
                    loop_st.cur_iter, loop_st.wakeup_reconnect
                )
                if should_break:
                    break
        except asyncio.CancelledError:
            pass
        finally:
            loop_st.rollover_ownership["driver_exited"] = True
            await self._cleanup_planned_rollover_state(loop_st)

    async def _presence_driver_loop(
        self, conv_id: str, *, send_initial: bool = False
    ) -> None:
        """Background `ReportClientPresence` heartbeat loop (every 30s while Run is active)."""
        presence_avoid_mux: object | None = None

        def _presence_should_stop() -> bool:
            return bool(
                self._is_ert_closing()
                or self.decoder.is_completed
                or getattr(self, "resume_turn_already_finished", False)
            )

        async def _send_one_presence(*, is_initial: bool) -> None:
            nonlocal presence_avoid_mux
            if _presence_should_stop():
                return
            cool_rem_pres = self._robin_host_cooldown_remaining_s()
            if cool_rem_pres > 0.0:
                _m_ve_gemini_common_flight_recorder._gemini_debug_log_event(
                    self.session_id,
                    "presence_skipped_mux_cooldown",
                    {
                        "run_id": self.run.run_id,
                        "conversation_id": conv_id,
                        "is_initial": is_initial,
                        "cooldown_remaining_s": round(cool_rem_pres, 3),
                    },
                )
                return
            pres_timeout = self._effective_ert_io_timeout()
            io_grace_s = float(_m_ve_core_config._ROBIN_IO_WAIT_OUTER_GRACE_S)
            try:
                ensure_fn = self._ensure_fresh_access_token
                supports_ensure_timeout = self._callable_supports_kwarg(
                    ensure_fn, "timeout_s"
                )
                refresh_cap = self._compute_rollover_refresh_budget(
                    pres_timeout,
                    pres_timeout,
                    has_fallback_token=bool(self.access_token),
                )
                try:
                    if supports_ensure_timeout:
                        await asyncio.wait_for(
                            ensure_fn(timeout_s=refresh_cap),
                            timeout=self._token_refresh_wait_timeout(
                                refresh_cap, outer=True
                            ),
                        )
                    else:
                        await asyncio.wait_for(ensure_fn(), timeout=refresh_cap)
                except asyncio.TimeoutError:
                    if not self.access_token:
                        raise
                    _m_ve_gemini_common_flight_recorder._gemini_debug_log_event(
                        self.session_id,
                        "presence_timeout",
                        {
                            "run_id": self.run.run_id,
                            "kind": "initial" if is_initial else "periodic",
                            "conv_id": conv_id,
                            "first_phase": "token_refresh",
                            "first_error_kind": "token_refresh_timeout",
                            "retry_phase": "",
                            "retry_error_kind": "",
                            "avoid_mux_retried": False,
                            "timeout_seconds": float(refresh_cap),
                        },
                    )
                    _llm_log.debug(
                        "Robin Presence token refresh timed out; continuing with existing token (run=%s budget=%.2fs)",
                        self.run.run_id,
                        refresh_cap,
                    )
                if _presence_should_stop():
                    return
                if presence_avoid_mux is not None and (
                    bool(getattr(presence_avoid_mux, "closed", False))
                    or bool(getattr(presence_avoid_mux, "draining", False))
                ):
                    presence_avoid_mux = None
                expected_auth = f"Bearer {self.access_token}"
                chosen_mux: _m_ve_gemini_robin_h2_mux._RobinHTTP2Mux | None = None
                for cand_resp in (self.ert_response, self.response):
                    cand_mux = getattr(cand_resp, "_mux", None)
                    if cand_mux is None or cand_mux is presence_avoid_mux:
                        continue
                    if bool(getattr(cand_mux, "closed", False)) or bool(
                        getattr(cand_mux, "draining", False)
                    ):
                        continue
                    pk = getattr(cand_mux, "pool_key", None)
                    if (
                        isinstance(pk, tuple)
                        and len(pk) >= 2
                        and pk[1]
                        and pk[1] != expected_auth
                    ):
                        continue
                    chosen_mux = cand_mux
                    break
                pres_err_out: dict[str, object] = {}
                try:
                    await asyncio.wait_for(
                        _m_ve_gemini_robin_turn_reconcile._robin_send_report_presence(
                            self.http_session,
                            self.access_token,
                            conv_id,
                            device_id=self.device_id,
                            bard_mode_id=self.bard_mode_id or None,
                            server_token=self.server_token,
                            mux=chosen_mux,
                            is_active=True,
                            timeout_s=pres_timeout,
                            avoid_mux=presence_avoid_mux,
                            err_out=pres_err_out,
                        ),
                        timeout=pres_timeout + io_grace_s,
                    )
                    presence_avoid_mux = None
                    return
                except asyncio.CancelledError:
                    raise
                except asyncio.TimeoutError:
                    first_err_kind = str(pres_err_out.get("error_kind") or "")
                    first_phase = str(pres_err_out.get("phase") or "")
                    retry_phase = ""
                    retry_err_kind = ""
                    failed_mux = pres_err_out.get("attempted_mux") or chosen_mux
                    avoid_mux_retried = False
                    if (
                        first_err_kind in ("open_timeout", "read_timeout")
                        and failed_mux is not None
                        and not _presence_should_stop()
                    ):
                        presence_avoid_mux = failed_mux
                        avoid_mux_retried = True
                        retry_err_out: dict[str, object] = {}
                        try:
                            await asyncio.wait_for(
                                _m_ve_gemini_robin_turn_reconcile._robin_send_report_presence(
                                    self.http_session,
                                    self.access_token,
                                    conv_id,
                                    device_id=self.device_id,
                                    bard_mode_id=self.bard_mode_id or None,
                                    server_token=self.server_token,
                                    mux=None,
                                    is_active=True,
                                    timeout_s=pres_timeout,
                                    avoid_mux=failed_mux,
                                    err_out=retry_err_out,
                                ),
                                timeout=pres_timeout + io_grace_s,
                            )
                            presence_avoid_mux = None
                            return
                        except asyncio.CancelledError:
                            raise
                        except asyncio.TimeoutError:
                            retry_phase = str(retry_err_out.get("phase") or "unknown")
                            retry_err_kind = str(
                                retry_err_out.get("error_kind") or "timeout"
                            )
                            failed_mux_2 = retry_err_out.get("attempted_mux")
                            if failed_mux_2 is not None:
                                presence_avoid_mux = failed_mux_2
                        except Exception as retry_exc:
                            _m_ve_gemini_common_flight_recorder._gemini_debug_log_event(
                                self.session_id,
                                "presence_timeout",
                                {
                                    "run_id": self.run.run_id,
                                    "kind": "initial" if is_initial else "periodic",
                                    "conv_id": conv_id,
                                    "first_phase": first_phase or "unknown",
                                    "first_error_kind": first_err_kind or "unknown",
                                    "retry_phase": str(
                                        retry_err_out.get("phase") or ""
                                    ),
                                    "retry_error_kind": type(retry_exc).__name__,
                                    "avoid_mux_retried": True,
                                    "timeout_seconds": float(pres_timeout),
                                },
                            )
                            _llm_log.debug(
                                "Robin %s presence avoid_mux retry failed (run=%s): %s",
                                "initial" if is_initial else "periodic",
                                self.run.run_id,
                                retry_exc,
                            )
                            return
                    _m_ve_gemini_common_flight_recorder._gemini_debug_log_event(
                        self.session_id,
                        "presence_timeout",
                        {
                            "run_id": self.run.run_id,
                            "kind": "initial" if is_initial else "periodic",
                            "conv_id": conv_id,
                            "first_phase": first_phase or "unknown",
                            "first_error_kind": first_err_kind or "unknown",
                            "retry_phase": retry_phase,
                            "retry_error_kind": retry_err_kind,
                            "avoid_mux_retried": avoid_mux_retried,
                            "timeout_seconds": float(pres_timeout),
                        },
                    )
            except asyncio.CancelledError:
                raise
            except asyncio.TimeoutError:
                _m_ve_gemini_common_flight_recorder._gemini_debug_log_event(
                    self.session_id,
                    "presence_timeout",
                    {
                        "run_id": self.run.run_id,
                        "kind": "initial" if is_initial else "periodic",
                        "conv_id": conv_id,
                        "first_phase": "token_refresh",
                        "first_error_kind": "token_refresh_timeout",
                        "retry_phase": "",
                        "retry_error_kind": "",
                        "avoid_mux_retried": False,
                        "timeout_seconds": float(pres_timeout),
                    },
                )
            except Exception as pres_exc:
                _llm_log.debug(
                    "Robin %s presence failed (run=%s): %s",
                    "initial" if is_initial else "periodic",
                    self.run.run_id,
                    pres_exc,
                )

        try:
            if send_initial and not _presence_should_stop():
                await _send_one_presence(is_initial=True)
            while not _presence_should_stop():
                await asyncio.sleep(
                    _m_ve_core_config.GEMINI_ROBIN_PRESENCE_INTERVAL_SECONDS
                )
                if _presence_should_stop():
                    break
                await _send_one_presence(is_initial=False)
        except asyncio.CancelledError:
            pass

    async def ensure_ert_and_presence(self, conv_id: str) -> None:
        """Ensure ERT bidirectional stream and Presence heartbeat tasks are running once `conv_id` is known."""
        if not conv_id:
            return
        self.conversation_id = conv_id
        sess_st = _m_ve_gemini_robin_payload._robin_find_session_by_boot_key(
            self.boot_key, principal_id=self.credential_id or "default"
        )
        if sess_st is not None:
            sess_st.active_run = self.run
            sess_st.active_run_id = self.run.run_id
            if not sess_st.conversation_id:
                sess_st.conversation_id = conv_id
            if sess_st.conversation_ready_event is not None:
                sess_st.conversation_ready_event.set()
            if self.decoder.conversation_title:
                self.run.publish_conversation_title(self.decoder.conversation_title)

        def _is_turn_remotely_ended() -> bool:
            return bool(
                self.decoder.ert_session_complete
                or self.decoder.is_completed
                or getattr(self, "resume_turn_already_finished", False)
                or self.run.ert_transport_state == "ENDED"
            )

        ert_io_timeout = self._effective_ert_io_timeout()
        if (
            self.has_robin_tools
            and not _is_turn_remotely_ended()
            and not self._is_ert_closing()
            and not self._ert_handing_over
            and (self.ert_pump_task is None or self.ert_pump_task.done())
        ):
            if not self._is_ert_response_alive(self.ert_response):
                force_refresh_next = False
                for open_attempt in range(2):
                    try:
                        (
                            ert_resp,
                            ert_iter,
                            open_err_out,
                        ) = await self._ensure_ert_stream_connected(
                            timeout_s=ert_io_timeout,
                            force_reconnect=(open_attempt > 0),
                            force_token_refresh=force_refresh_next,
                        )
                    except asyncio.CancelledError:
                        cur_task = asyncio.current_task()
                        if self._is_ert_closing() and (
                            cur_task is None or cur_task.cancelling() == 0
                        ):
                            return
                        raise
                    if self._is_ert_closing() or _is_turn_remotely_ended():
                        return
                    if ert_resp is not None and ert_iter is not None:
                        break
                    open_timed_out = bool(open_err_out.get("timed_out"))
                    if open_timed_out:
                        _llm_log.warning(
                            "Robin ERT stream open timed out after %.1fs (run=%s)",
                            ert_io_timeout,
                            self.run.run_id,
                        )
                    if (
                        open_attempt == 0
                        and not open_timed_out
                        and str(open_err_out.get("error_kind") or "") == "auth_401"
                    ):
                        now_401 = time.monotonic()
                        last_401 = float(
                            getattr(self, "_ert_last_401_force_refresh_mono", 0.0)
                            or 0.0
                        )
                        auth_401_cool = float(
                            _m_ve_core_config._ROBIN_ERT_AUTH_401_COOLDOWN_SECONDS
                        )
                        if last_401 == 0.0 or (now_401 - last_401) >= auth_401_cool:
                            self._ert_last_401_force_refresh_mono = now_401
                            force_refresh_next = True
                            continue
                    break
            async with self._get_ert_open_lock():
                if (
                    self.ert_iterator is not None
                    and not self._is_ert_closing()
                    and not self._ert_handing_over
                    and not _is_turn_remotely_ended()
                    and (self.ert_pump_task is None or self.ert_pump_task.done())
                ):
                    self.ert_pump_task = asyncio.create_task(
                        self._ert_driver_loop(self.ert_iterator)
                    )

        if (
            self.presence_task is None
            and not _is_turn_remotely_ended()
            and not self._is_ert_closing()
        ):
            self.presence_task = asyncio.create_task(
                self._presence_driver_loop(conv_id, send_initial=True)
            )

    def start_pq_driver(self) -> None:
        """Start the background `_pq_driver_loop` task if not already running."""
        if self.pq_pump_task is None or self.pq_pump_task.done():
            self.pq_pump_task = asyncio.create_task(self._pq_driver_loop())

    def _apply_in_flight_payload_continuation(
        self,
        *,
        base: dict[str, object],
        messages: Sequence[object],
        body: dict[str, object],
        client_sid: str,
        session_key: str,
        boot_key: str,
        full_key: str,
    ) -> tuple[str, str, str, str, bool]:
        act_run = self.run
        act_sid = self.session_id or act_run.client_session_id or client_sid
        act_sk = self.session_key or act_run.session_key or session_key
        act_bk = self.boot_key or act_run.boot_key or boot_key
        act_fk = self.full_key or act_run.full_key or full_key
        base["_ve_session_id"] = act_sid
        base["_ve_session_key"] = act_sk
        base["_ve_boot_key"] = act_bk
        base["_ve_full_key"] = act_fk
        act_conv_id = (
            self.conversation_id
            or self.decoder.conversation_id
            or act_run.conversation_id
            or act_run.parent_conv_id
        )
        if act_conv_id:
            base["_ve_robin_conv_id"] = act_conv_id
        if act_run.parent_req_id:
            base["_ve_robin_parent_req_id"] = act_run.parent_req_id
        if act_run.parent_resp_id:
            base["_ve_robin_parent_resp_id"] = act_run.parent_resp_id
        has_remote_parent = bool(
            act_conv_id and act_run.parent_req_id and act_run.parent_resp_id
        )
        base["_ve_conv_base_msg_idx"] = act_run.conv_base_msg_idx
        base["_ve_synced_turn_count"] = act_run.synced_turn_count
        base["_ve_base_context_tokens"] = act_run.base_context_tokens
        extracted_folders = _m_ve_gemini_common_store._robin_extract_connected_folders(
            messages, body
        )
        if act_run.connected_folders:
            folders = list(extracted_folders)
            for cf in act_run.connected_folders:
                if cf not in folders:
                    folders.append(cf)
        else:
            folders = extracted_folders
        base["_ve_robin_connected_folders"] = folders
        base["_ve_query_text"] = act_run.query_text
        return act_sid, act_sk, act_bk, act_fk, has_remote_parent

    @staticmethod
    def _apply_stateless_payload_continuation(
        *,
        base: dict[str, object],
        messages: Sequence[object],
        body: dict[str, object],
        raw_tools: object,
        transcript: _m_ve_gemini_robin_payload.GeminiTranscriptView,
        credential_id: str,
        principal: str,
        client_sid: str,
        base_key: str,
        session_key: str,
        boot_key: str,
        full_key: str,
        is_title_req: bool,
        is_auxiliary_req: bool,
        is_immediate_fork_answer: bool,
        is_valid_fork_choice: bool,
        title_query_txt: str,
        dsh_policy: dict[str, str],
    ) -> tuple[str, str, bool]:
        cont_state, trailing_user_start_idx, needs_fork_prompt = (
            (None, 0, False)
            if (is_auxiliary_req or base.get("_ve_fork_cancelled"))
            else _m_ve_gemini_robin_payload._robin_lookup_continuation(
                client_sid,
                messages,
                credential_id=credential_id,
                body=body,
                transcript=transcript,
            )
        )
        has_ask_user_tool = False
        has_ask_user_timeout_param = False
        if isinstance(raw_tools, list):
            for t_item in raw_tools:
                if not isinstance(t_item, dict):
                    continue
                fn_obj = t_item.get("function")
                t_name = str(
                    (fn_obj.get("name") if isinstance(fn_obj, dict) else None)
                    or t_item.get("name")
                    or ""
                ).strip()
                if t_name == "ask_user_question":
                    has_ask_user_tool = True
                    params_obj = (
                        fn_obj.get("parameters")
                        if isinstance(fn_obj, dict)
                        else t_item.get("parameters")
                    )
                    props_obj = (
                        params_obj.get("properties")
                        if isinstance(params_obj, dict)
                        else None
                    )
                    if isinstance(props_obj, dict) and "timeout" in props_obj:
                        has_ask_user_timeout_param = True
                    break
        if needs_fork_prompt and cont_state is not None and cont_state.conversation_id:
            if has_ask_user_tool and not is_immediate_fork_answer:
                base["_ve_fork_prompt_needed"] = True
                base["_ve_fork_prompt_use_neg_timeout"] = has_ask_user_timeout_param
                base["_ve_fork_candidate_conv_id"] = cont_state.conversation_id
                with _m_ve_gemini_common_models._ROBIN_SESSION_STATE_LOCK:
                    prior_turns_cand = transcript.prior_turns
                    prior_cnt_cand = len(prior_turns_cand)
                    prior_hash_cand = (
                        _m_ve_gemini_common_store._robin_compute_turns_hash(
                            prior_turns_cand
                        )
                        if prior_turns_cand
                        else ""
                    )
                    all_cands = _m_ve_gemini_robin_payload._robin_load_lineage_sessions(
                        full_key=full_key,
                        boot_key=boot_key,
                        client_sid=client_sid,
                        principal=principal,
                        credential_id=credential_id,
                        effective_body=body if isinstance(body, dict) else {},
                        messages=messages,
                    )
                    exact_comp_cands = [
                        c
                        for c in all_cands
                        if c.conversation_id
                        and c.synced_turn_count == prior_cnt_cand
                        and c.synced_turns_hash == prior_hash_cand
                    ]
                    prompt_cands = (
                        exact_comp_cands
                        if len(exact_comp_cands) == 1
                        else [c for c in all_cands if c.conversation_id]
                    )
                    seen_conv_req: set[tuple[str, str]] = set()
                    cand_specs: list[dict[str, object]] = []
                    for c_item in prompt_cands:
                        dedup_k = (c_item.conversation_id, c_item.parent_request_id)
                        if dedup_k in seen_conv_req:
                            continue
                        seen_conv_req.add(dedup_k)
                        cand_specs.append(
                            {
                                "session_key": c_item.session_key,
                                "conversation_id": c_item.conversation_id,
                                "parent_req_id": c_item.parent_request_id,
                                "synced_turn_count": c_item.synced_turn_count,
                                "title": c_item.title,
                                "compacted": c_item.compacted,
                            }
                        )
                    base["_ve_fork_candidates"] = cand_specs
                cont_state = None
            elif not cont_state.compacted:
                cont_state = None

        is_post_turn_notice_only = transcript.is_post_turn_notice_only
        if is_post_turn_notice_only:
            base["_ve_post_turn_job_notice_only"] = True

        if cont_state is not None and cont_state.session_key:
            session_key = (
                cont_state.session_key
                if "::fork::" in cont_state.session_key
                else base_key
            )
        elif (
            not is_auxiliary_req
            and not is_post_turn_notice_only
            and not base.get("_ve_fork_cancelled")
            and not base.get("_ve_fork_prompt_needed")
            and not is_valid_fork_choice
            and transcript.has_prior_turn
        ):
            with _m_ve_gemini_common_models._ROBIN_SESSION_STATE_LOCK:
                prior_turns_payload_chk = transcript.prior_turns
                lineage_cands = (
                    _m_ve_gemini_robin_payload._robin_load_lineage_sessions(
                        full_key=full_key,
                        boot_key=boot_key,
                        client_sid=client_sid,
                        principal=principal,
                        credential_id=credential_id,
                        effective_body=body if isinstance(body, dict) else {},
                        messages=messages,
                    )
                    if prior_turns_payload_chk
                    else []
                )
                if any(
                    c.conversation_id and c.binding_state == "committed"
                    for c in lineage_cands
                ):
                    session_key = _m_ve_gemini_robin_payload._robin_derive_unprompted_fork_session_key(
                        base_key,
                        messages,
                        lineage_cands,
                        transcript=transcript,
                    )
        if "::fork::" in session_key:
            client_sid = session_key
        base["_ve_session_id"] = client_sid
        base["_ve_session_key"] = session_key

        has_remote_parent = bool(
            cont_state is not None
            and cont_state.conversation_id
            and cont_state.parent_request_id
            and cont_state.parent_response_id
        )
        if cont_state is not None and cont_state.conversation_id:
            base["_ve_robin_conv_id"] = cont_state.conversation_id
            if cont_state.parent_request_id:
                base["_ve_robin_parent_req_id"] = cont_state.parent_request_id
            if cont_state.parent_response_id:
                base["_ve_robin_parent_resp_id"] = cont_state.parent_response_id
            base["_ve_conv_base_msg_idx"] = cont_state.conv_base_msg_idx
            base["_ve_synced_turn_count"] = cont_state.synced_turn_count
            base["_ve_base_context_tokens"] = cont_state.context_tokens
            extracted_folders = (
                _m_ve_gemini_common_store._robin_extract_connected_folders(
                    messages, body
                )
            )
            if (
                dsh_policy["sandbox_mode"] == "danger-full-access"
                and cont_state.connected_folders
            ):
                folders = list(extracted_folders)
                for cf in cont_state.connected_folders:
                    if cf not in folders:
                        folders.append(cf)
            else:
                folders = extracted_folders or list(cont_state.connected_folders)
        else:
            base["_ve_conv_base_msg_idx"] = trailing_user_start_idx
            base["_ve_synced_turn_count"] = 0
            base["_ve_base_context_tokens"] = 0
            folders = _m_ve_gemini_common_store._robin_extract_connected_folders(
                messages, body
            )
        base["_ve_robin_connected_folders"] = folders
        raw_query_text = (
            title_query_txt
            if is_title_req and title_query_txt
            else _m_ve_gemini_common_store._robin_extract_aligned_user_query(
                messages,
                has_remote_parent=has_remote_parent,
                synced_turn_count=(
                    cont_state.synced_turn_count if cont_state is not None else 0
                ),
                empty_on_post_turn_notice=True,
                transcript=transcript,
            )
        )
        raw_conv_base_idx = base.get("_ve_conv_base_msg_idx")
        conv_base_idx = raw_conv_base_idx if isinstance(raw_conv_base_idx, int) else 0
        robin_attachments = (
            []
            if is_auxiliary_req
            else _m_ve_gemini_common_store._robin_extract_turn_attachments(
                messages,
                has_remote_parent=has_remote_parent,
                trailing_user_start_idx=trailing_user_start_idx,
                conv_base_msg_idx=conv_base_idx,
            )
        )
        if robin_attachments:
            base["_ve_robin_attachments"] = robin_attachments
            stripped_q = (
                _m_ve_gemini_common_store._robin_strip_resolvable_dsh_file_handles(
                    raw_query_text
                )
            )
            base["_ve_query_text"] = stripped_q or robin_attachments[0].file_name
        else:
            base["_ve_query_text"] = raw_query_text
        return client_sid, session_key, has_remote_parent


def _robin_extract_delta_tool_outputs(
    messages: Sequence[Any],
    *,
    pending_tool_calls: Sequence[dict[str, Any]] | None = None,
) -> list[dict[str, Any]]:
    """Extract `role == "tool"` messages and any spliced `role == "user"` notices after the last `assistant` message."""
    trailing: list[dict[str, Any]] = []
    raw_tool_msgs: list[dict[str, object]] = []
    tail_user_msgs_after_asst: list[dict[str, Any]] = []
    last_asst_msg: dict[str, object] | None = None
    for msg in reversed(list(messages)):
        if not isinstance(msg, dict):
            continue
        role = str(msg.get("role") or "")
        if role == "assistant":
            if _m_ve_gemini_common_store._dsh_is_ve_fork_assistant_msg(
                msg
            ) or _m_ve_gemini_common_store._dsh_is_empty_assistant_stub(msg):
                continue
            last_asst_msg = msg
            break
        if role == "tool":
            if _m_ve_gemini_common_store._dsh_extract_ve_fork_choice_from_tool_msg(msg)[
                0
            ]:
                continue
            raw_tool_msgs.append(msg)
            trailing.append(
                {
                    "tool_call_id": str(
                        msg.get("tool_call_id") or msg.get("id") or ""
                    ).strip(),
                    "id": str(msg.get("tool_call_id") or msg.get("id") or "").strip(),
                    "name": str(msg.get("name") or "").strip(),
                    "output": _m_ve_gemini_common_models._dsh_stringify_tool_output(
                        msg.get("content")
                    ),
                }
            )
        elif role == "user":
            tail_user_msgs_after_asst.append(msg)
    trailing.reverse()
    raw_tool_msgs.reverse()
    tail_user_msgs_after_asst.reverse()
    has_crashed_or_aborted_tool = any(
        _m_ve_gemini_common_store._dsh_is_crashed_tool_output(
            str(t.get("output") or "")
        )
        or _m_ve_gemini_common_store._dsh_is_aborted_tool_output(
            str(t.get("output") or "")
        )
        for t in trailing
    )
    seen_turn_boundary = False
    injected_media_rem = (
        _m_ve_gemini_common_models._dsh_count_tool_injected_media_quota(
            last_asst_msg, raw_tool_msgs
        )
    )
    injected_image_batches: list[list[dict[str, str]]] = []
    notice_order: list[str] = []
    notice_counts: dict[str, int] = {}
    silent_dedup_notices: set[str] = set()
    for u_msg in tail_user_msgs_after_asst:
        raw_u = _m_ve_gemini_common_store._dsh_extract_message_plain_text(u_msg)
        clean_u, u_ctx = _m_ve_gemini_common_store._dsh_split_user_text_and_context(
            raw_u, preserve_dynamic_reminders=True
        )
        if any(
            _m_ve_gemini_common_store._dsh_is_turn_boundary_context_block(
                c, allow_turn1_step1=True
            )
            for c in u_ctx
        ):
            seen_turn_boundary = True
        if (
            injected_media_rem > 0
            and not seen_turn_boundary
            and _m_ve_gemini_common_store._dsh_is_tool_injected_media_user_msg(
                u_msg, last_asst_msg
            )
        ):
            injected_media_rem -= 1
            imgs = _m_ve_gemini_robin_payload._dsh_extract_message_data_url_images(
                u_msg
            )
            if imgs:
                injected_image_batches.append(imgs)
            continue
        if seen_turn_boundary or has_crashed_or_aborted_tool:
            plain_u_s = _m_ve_gemini_common_store._dsh_split_user_text_and_context(
                raw_u
            )[0].strip()
            cands_u, _ = (
                _m_ve_gemini_common_store._dsh_scan_boundary_system_reminder_blocks(
                    plain_u_s
                )
            )
            if cands_u:
                parts_u: list[str] = []
                cur_u = 0
                for cs_u, ce_u, _ in cands_u:
                    parts_u.append(plain_u_s[cur_u:cs_u])
                    cur_u = ce_u
                parts_u.append(plain_u_s[cur_u:])
                u_no_rem = "\n\n".join(parts_u).strip()
            else:
                u_no_rem = plain_u_s
            if u_no_rem and _m_ve_gemini_common_store._dsh_is_job_notice_text(u_no_rem):
                if u_no_rem not in notice_counts:
                    notice_order.append(u_no_rem)
                    notice_counts[u_no_rem] = 1
                silent_dedup_notices.add(u_no_rem)
            continue
        clean_u_s = clean_u.strip()
        if clean_u_s:
            if clean_u_s not in notice_counts:
                notice_order.append(clean_u_s)
                notice_counts[clean_u_s] = 1
            else:
                notice_counts[clean_u_s] += 1
    sys_block_re = re.compile(
        r"<(?:system-reminder|subagent-settled)\b[^>]*>.*?</(?:system-reminder|subagent-settled)>",
        flags=re.DOTALL | re.IGNORECASE,
    )
    spliced_user_notices: list[str] = []
    for text in notice_order:
        count = notice_counts.get(text, 1)
        if count > 1 and text not in silent_dedup_notices:
            is_system_only = (
                _m_ve_gemini_common_store._dsh_is_job_notice_text(text)
                or not sys_block_re.sub("", text).strip()
            )
            if not is_system_only:
                spliced_user_notices.append(f"{text} (user repeated {count}x)")
                continue
        spliced_user_notices.append(text)
    reconciled = (
        _m_ve_gemini_robin_tool_ledger._robin_reconcile_tool_outputs(
            pending_tool_calls, trailing
        )
        if pending_tool_calls
        else trailing
    )
    if (spliced_user_notices or injected_image_batches) and reconciled:
        pending_name_by_id: dict[str, str] = {}
        call_name_by_id: dict[str, str] = {}
        call_args_by_id: dict[str, dict[str, object]] = {}
        mcp_tool_by_id: dict[str, str] = {}
        if isinstance(last_asst_msg, dict):
            raw_last_tcs = last_asst_msg.get("tool_calls")
            for tc in raw_last_tcs if isinstance(raw_last_tcs, list) else ():
                if not isinstance(tc, dict):
                    continue
                tc_id = str(tc.get("id") or tc.get("tool_call_id") or "").strip()
                fn_obj = tc.get("function")
                tc_name = str(
                    (fn_obj.get("name") if isinstance(fn_obj, dict) else None)
                    or tc.get("name")
                    or ""
                ).strip()
                if tc_id and tc_name:
                    call_name_by_id[tc_id] = tc_name
                raw_tc_args = (
                    fn_obj.get("arguments")
                    if isinstance(fn_obj, dict)
                    else tc.get("arguments")
                )
                parsed_tc_args: dict[str, object] | None = None
                if isinstance(raw_tc_args, dict):
                    parsed_tc_args = raw_tc_args
                elif isinstance(raw_tc_args, str) and raw_tc_args.strip().startswith(
                    "{"
                ):
                    try:
                        loaded_tc_args = json.loads(raw_tc_args)
                        if isinstance(loaded_tc_args, dict):
                            parsed_tc_args = loaded_tc_args
                    except Exception:
                        parsed_tc_args = None
                if tc_id and parsed_tc_args is not None:
                    call_args_by_id[tc_id] = parsed_tc_args
        for ptc in pending_tool_calls or ():
            if not isinstance(ptc, dict):
                continue
            pid = str(ptc.get("id") or ptc.get("tool_call_id") or "").strip()
            pname = str(ptc.get("_orig_call_name") or ptc.get("name") or "").strip()
            if not pname and isinstance(ptc.get("function"), dict):
                pname = str(ptc["function"].get("name") or "").strip()
            if pid and pname:
                pending_name_by_id[pid] = pname
                call_name_by_id[pid] = pname
            mcp_t = str(ptc.get("_mcp_tool") or "").strip()
            if pid and mcp_t:
                mcp_tool_by_id[pid] = mcp_t
            ptc_args = ptc.get("_orig_args")
            if not isinstance(ptc_args, dict):
                ptc_args = ptc.get("args")
            if pid and isinstance(ptc_args, dict):
                call_args_by_id[pid] = ptc_args
        is_error_by_id: dict[str, bool] = {}
        for rtm in raw_tool_msgs:
            if not isinstance(rtm, dict):
                continue
            rtm_id = str(rtm.get("tool_call_id") or rtm.get("id") or "").strip()
            if rtm_id:
                is_error_by_id[rtm_id] = bool(rtm.get("is_error"))
        if injected_image_batches:
            image_tool_names = frozenset(
                {"read_image", "view_file", "office_render", "run_code"}
            )
            image_target_indices: list[int] = []
            for idx, rec_item in enumerate(reconciled):
                rid = str(
                    rec_item.get("tool_call_id") or rec_item.get("id") or ""
                ).strip()
                rname = str(rec_item.get("name") or "").strip() or call_name_by_id.get(
                    rid, ""
                )
                rargs = call_args_by_id.get(rid)
                # Unwrap ERT `execute_mcp` envelopes (e.g., `client:execute_mcp(ToolName="read_image")`)
                # so the underlying image-producing tool is matched consistently with media quota accounting.
                effective_name = (
                    _m_ve_gemini_common_models._dsh_resolve_effective_tool_name(
                        rname, rargs
                    )
                )
                if effective_name == "execute_mcp" and rid in mcp_tool_by_id:
                    effective_name = (
                        _m_ve_gemini_common_models._dsh_resolve_effective_tool_name(
                            mcp_tool_by_id[rid], None
                        )
                    )
                if effective_name not in image_tool_names:
                    continue
                if effective_name == "view_file" and isinstance(rargs, dict):
                    nested_args = rargs.get("Arguments") or rargs.get("arguments")
                    path_src = nested_args if isinstance(nested_args, dict) else rargs
                    path_val = str(
                        path_src.get("AbsolutePath")
                        or path_src.get("file_path")
                        or path_src.get("path")
                        or ""
                    ).strip()
                    if (
                        path_val
                        and not _m_ve_gemini_common_models._IMAGE_PATH_EXT_RE.search(
                            path_val
                        )
                    ):
                        continue
                if _m_ve_gemini_common_models._dsh_is_failed_tool_output(
                    str(rec_item.get("output") or ""),
                    is_error=is_error_by_id.get(rid, False),
                ):
                    continue
                image_target_indices.append(idx)
            for batch_idx, img_batch in enumerate(injected_image_batches):
                if image_target_indices:
                    t_idx = (
                        image_target_indices[batch_idx]
                        if batch_idx < len(image_target_indices)
                        else image_target_indices[-1]
                    )
                else:
                    t_idx = len(reconciled) - 1
                item_copy = dict(reconciled[t_idx])
                existing_imgs = item_copy.get("_ve_mcp_images")
                merged_imgs: list[dict[str, str]] = (
                    list(existing_imgs) if isinstance(existing_imgs, list) else []
                )
                merged_imgs.extend(img_batch)
                item_copy["_ve_mcp_images"] = merged_imgs
                reconciled[t_idx] = item_copy
        if spliced_user_notices:
            target_idx = len(reconciled) - 1
            for idx in range(len(reconciled) - 1, -1, -1):
                rec_item = reconciled[idx]
                rid = str(
                    rec_item.get("tool_call_id") or rec_item.get("id") or ""
                ).strip()
                rname = str(
                    rec_item.get("name") or ""
                ).strip() or pending_name_by_id.get(rid, "")
                if (
                    _m_ve_gemini_robin_tool_ledger._robin_strip_tool_prefix(rname)
                    != "list_mcp"
                ):
                    target_idx = idx
                    break
            reconciled[target_idx] = dict(reconciled[target_idx])
            reconciled[target_idx]["_spliced_user_notice"] = "\n\n".join(
                spliced_user_notices
            )
    return reconciled


def _robin_extract_chained_ask_user_question_followup(
    tail_tool_outputs: list[dict[str, Any]],
    *,
    last_asst_msg_for_hop: dict[str, Any] | None = None,
    tool_ledger: _m_ve_gemini_robin_tool_ledger._RobinToolLedger | None = None,
    active_decoder_pending_ids: set[str] | None = None,
    already_chained_ids: set[str] | None = None,
    retired_only: bool = False,
) -> tuple[str, list[str]]:
    """Extract valid human replies from retired/flushed non-fork `ask_user_question` tool outputs."""
    if not tail_tool_outputs:
        return "", []

    tc_name_by_id: dict[str, str] = {}
    tc_args_by_id: dict[str, Any] = {}
    if isinstance(last_asst_msg_for_hop, dict):
        for tc in last_asst_msg_for_hop.get("tool_calls") or []:
            if not isinstance(tc, dict):
                continue
            tid_asst = str(tc.get("id") or "").strip()
            if not tid_asst:
                continue
            fn_raw = tc.get("function")
            fn_obj: dict[str, Any] = fn_raw if isinstance(fn_raw, dict) else {}
            raw_tc_name = str(fn_obj.get("name") or tc.get("name") or "").strip()
            if raw_tc_name:
                tc_name_by_id[tid_asst] = raw_tc_name
            if "arguments" in fn_obj:
                tc_args_by_id[tid_asst] = fn_obj.get("arguments")
            elif "arguments" in tc:
                tc_args_by_id[tid_asst] = tc.get("arguments")

    def _extract_questions(raw_args: Any) -> tuple[dict[str, str], list[str]]:
        args_obj: Any = raw_args
        if isinstance(args_obj, str):
            try:
                args_obj = json.loads(args_obj)
            except (TypeError, ValueError):
                args_obj = None
        if not isinstance(args_obj, dict):
            return {}, []
        q_raw = args_obj.get("questions")
        if not isinstance(q_raw, list):
            return {}, []
        q_by_id: dict[str, str] = {}
        q_list: list[str] = []
        for q_item in q_raw:
            if not isinstance(q_item, dict):
                continue
            q_text = str(
                q_item.get("question")
                or q_item.get("prompt")
                or q_item.get("header")
                or ""
            ).strip()
            q_id = str(q_item.get("id") or "").strip()
            if q_id and q_text:
                q_by_id[q_id] = q_text
            q_list.append(q_text)
        return q_by_id, q_list

    collected_blocks: list[str] = []
    matched_tc_ids: list[str] = []
    matched_ids_set: set[str] = set()
    json_decoder = json.JSONDecoder()

    for msg in tail_tool_outputs:
        if not isinstance(msg, dict):
            continue
        tc_id = str(msg.get("tool_call_id") or msg.get("id") or "").strip()
        if tc_id.startswith(_m_ve_gemini_common_store._VE_FORK_CALL_ID_PREFIX):
            continue
        if tc_id and already_chained_ids and tc_id in already_chained_ids:
            continue
        if tc_id and tc_id in matched_ids_set:
            continue

        inv = (
            tool_ledger.by_public_id.get(tc_id)
            if tool_ledger is not None and tc_id
            else None
        )
        raw_tool_name = (
            str(msg.get("name") or "").strip()
            or tc_name_by_id.get(tc_id, "")
            or (
                str(inv.dsh_tool_name or inv.orig_call_name or "").strip()
                if inv is not None
                else ""
            )
        )
        norm_tool_name = (
            _m_ve_gemini_robin_tool_ledger._robin_strip_tool_prefix(raw_tool_name)
            .rsplit(":", 1)[-1]
            .strip()
            .lower()
        )
        if norm_tool_name != "ask_user_question":
            continue

        if retired_only:
            if (
                not tc_id
                or inv is None
                or inv.status != "REPORTED"
                or not bool(inv.retired_reason)
                or bool(inv.result_str)
                or (
                    active_decoder_pending_ids is not None
                    and tc_id in active_decoder_pending_ids
                )
            ):
                continue

        raw = _m_ve_gemini_common_models._dsh_stringify_tool_output(
            msg.get("content")
        ).strip()
        if not raw:
            continue

        q_by_id, q_list = _extract_questions(tc_args_by_id.get(tc_id))
        answer_block = ""

        if raw.startswith("{"):
            parsed: Any = None
            try:
                parsed, _ = json_decoder.raw_decode(raw)
            except (TypeError, ValueError):
                parsed = None
            if not isinstance(parsed, dict):
                continue
            if (
                parsed.get("pending") is True
                or parsed.get("cancelled") is True
                or parsed.get("canceled") is True
                or parsed.get("isError") is True
            ):
                continue
            err_val = parsed.get("error")
            if isinstance(err_val, dict) or (
                err_val is not None and bool(str(err_val).strip())
            ):
                continue
            answers = parsed.get("answers")
            if not isinstance(answers, list) or not answers:
                continue
            formatted_lines: list[str] = []
            for a_idx, ans_item in enumerate(answers):
                if not isinstance(ans_item, dict):
                    continue
                sel_raw = ans_item.get("selected")
                sel_items: list[str] = []
                if isinstance(sel_raw, list):
                    sel_items = [str(s).strip() for s in sel_raw if str(s).strip()]
                elif isinstance(sel_raw, str) and sel_raw.strip():
                    sel_items = [sel_raw.strip()]
                custom_str = str(ans_item.get("custom") or "").strip()
                if not sel_items and not custom_str:
                    continue
                ans_parts: list[str] = []
                if sel_items:
                    ans_parts.append(", ".join(sel_items))
                if custom_str:
                    ans_parts.append(custom_str)
                ans_body = "\n".join(ans_parts)
                a_qid = str(ans_item.get("id") or "").strip()
                q_label = q_by_id.get(a_qid, "") or (
                    q_list[a_idx] if a_idx < len(q_list) else ""
                )
                if q_label:
                    formatted_lines.append(f"- {q_label}: {ans_body}")
                else:
                    formatted_lines.append(ans_body)
            if not formatted_lines:
                continue
            answer_block = "\n".join(formatted_lines)
        else:
            low = raw.lower()
            if (
                low.startswith("error:")
                or "ask_cancelled" in low
                or "ask_aborted" in low
                or "cancelled ask_user_question" in low
                or "canceled ask_user_question" in low
                or "cancelled this tool call" in low
                or "canceled this tool call" in low
                or "cancelled or skipped" in low
                or "canceled or skipped" in low
                or "was aborted before the user answered" in low
                or "tool outcome unknown" in low
                or bool(
                    _m_ve_gemini_common_store._DSH_CRASHED_TOOL_OUTPUT_RE.search(raw)
                )
                or _m_ve_gemini_common_store._dsh_is_aborted_tool_output(raw)
            ):
                continue
            if len(q_list) == 1 and q_list[0]:
                answer_block = f"- {q_list[0]}: {raw}"
            else:
                answer_block = raw

        if answer_block:
            collected_blocks.append(answer_block)
            if tc_id:
                matched_tc_ids.append(tc_id)
                matched_ids_set.add(tc_id)

    if not collected_blocks:
        return "", []
    return "\n\n".join(collected_blocks).strip(), matched_tc_ids


@dataclass
class GeminiTurnPlan:
    """Unified turn resolution plan shared between `_gemini_base_payload`, `chat_stream`, and AI Studio."""

    request_kind: str
    transcript: _m_ve_gemini_robin_payload.GeminiTranscriptView
    session_id: str
    session_key: str
    boot_key: str
    full_key: str
    has_remote_parent: bool
    query_text: str
    prompt_context: str
    dsh_sandbox_mode: str
    dsh_approval_policy: str
    connected_folders: list[str]
    matched_actor: _RobinRunActor | None = None
    lookup_actor_keys: list[str] = field(default_factory=list)
    superseded_run: RobinRunStateProtocol | None = None


def _gemini_classify_robin_turn_kind(
    transcript: _m_ve_gemini_robin_payload.GeminiTranscriptView,
    *,
    matched_actor: _RobinRunActor | None,
    actor_kind: str,
    fork_cancelled: bool = False,
    fork_prompt_needed: bool = False,
    post_notice_only: bool = False,
    uncompact_flag: bool = False,
) -> str:
    """Single authoritative priority order for classifying a Robin turn into `TurnRequestKind`."""

    if transcript.is_uncompact_req or uncompact_flag:
        return TurnRequestKind.AUX_UNCOMPACT
    if transcript.is_title_req:
        return TurnRequestKind.AUX_TITLE
    if transcript.is_compaction_req:
        return TurnRequestKind.AUX_COMPACTION
    if fork_cancelled:
        return TurnRequestKind.SHORT_CIRCUIT_FORK_CANCEL
    if fork_prompt_needed:
        return TurnRequestKind.SHORT_CIRCUIT_FORK_PROMPT
    if post_notice_only or transcript.is_post_turn_notice_only:
        return TurnRequestKind.SHORT_CIRCUIT_POST_NOTICE
    if (
        transcript.tail_has_aborted_tool
        and matched_actor is None
        and not transcript.tail_human_user_texts
        and not transcript.tail_human_attachments
    ):
        return TurnRequestKind.SHORT_CIRCUIT_ABORTED_TOOL_STOP
    if actor_kind and (
        matched_actor is not None
        or actor_kind == TurnRequestKind.CONCURRENT_MID_TURN_STEER
    ):
        return actor_kind
    if transcript.is_tool_continuation:
        return TurnRequestKind.ORPHANED_TOOL_CONTINUATION
    return TurnRequestKind.NEW_CONVERSATION_TURN


def _gemini_resolve_turn_steer_match(
    transcript: _m_ve_gemini_robin_payload.GeminiTranscriptView,
    *,
    matched_actor: _RobinRunActor | None,
    actor_kind: str,
    lookup_keys: Sequence[str],
    boot_key: str,
    full_key: str,
    fork_prompt_needed: bool,
    fork_cancelled: bool,
    post_notice_only: bool,
    messages: Sequence[object] | None = None,
    caller_sig: _m_ve_gemini_robin_state._RobinCallerLineageSig | None = None,
) -> tuple[_RobinRunActor | None, str, RobinRunStateProtocol | None]:
    """Resolve concurrent mid-turn steer target/conflict consistently across build and refresh."""
    superseded_run: RobinRunStateProtocol | None = None
    if (
        matched_actor is not None
        and actor_kind == TurnRequestKind.CONCURRENT_MID_TURN_STEER
    ):
        superseded_run = matched_actor.run
        if matched_actor.run.steer_pending:
            # Conflict-only match: do not transfer parked actor ownership to the
            # rejected 409 request; leave the actor intact for the in-flight steer.
            matched_actor = None
    elif (
        matched_actor is None
        and not actor_kind
        and not (
            transcript.is_auxiliary_req
            or transcript.is_ve_fork_tool_reply
            or transcript.is_post_turn_notice_only
            or post_notice_only
            or fork_prompt_needed
            or fork_cancelled
            or transcript.tail_has_crashed_tool
            or transcript.tail_seen_turn_boundary
            or transcript.tail_has_aborted_tool
        )
        and (
            bool(transcript.tail_human_attachments)
            or bool(transcript.tail_steer_user_texts)
            or bool(transcript.tail_human_user_texts)
        )
    ):
        distinct_caller_full_key = (
            full_key if (full_key and full_key != boot_key) else ""
        )
        superseded_run = _m_ve_gemini_robin_state._robin_find_active_steer_run_for_keys(
            lookup_keys,
            messages=messages,
            caller_boot_key=boot_key,
            caller_full_key=distinct_caller_full_key,
            caller_sig=caller_sig,
        )
        if superseded_run is not None:
            actor_kind = TurnRequestKind.CONCURRENT_MID_TURN_STEER
    return matched_actor, actor_kind, superseded_run


def _gemini_refresh_robin_turn_plan(
    base_payload: dict[str, Any],
    transcript: _m_ve_gemini_robin_payload.GeminiTranscriptView,
    *,
    session_id: str,
    session_key: str,
    boot_key: str,
    full_key: str,
    messages: Sequence[object] | None = None,
    caller_sig: _m_ve_gemini_robin_state._RobinCallerLineageSig | None = None,
) -> GeminiTurnPlan:
    """Resolve and bind the authoritative `GeminiTurnPlan` (including popping any active parked actor) for `chat_stream`."""
    fork_cancelled = bool(base_payload.get("_ve_fork_cancelled"))
    fork_prompt_needed = bool(base_payload.get("_ve_fork_prompt_needed"))
    post_notice_only = bool(
        base_payload.get("_ve_post_turn_job_notice_only")
        or transcript.is_post_turn_notice_only
    )
    resolved_caller_sig = (
        caller_sig
        if caller_sig is not None
        else (
            _m_ve_gemini_robin_state._build_robin_caller_lineage_sig(messages)
            if messages is not None
            else None
        )
    )
    _matched_proto, actor_kind, lookup_keys = (
        _m_ve_gemini_robin_state._robin_resolve_parked_actor_for_turn(
            transcript,
            session_id=session_id,
            session_key=session_key,
            boot_key=boot_key,
            full_key=full_key,
            fork_prompt_needed=fork_prompt_needed,
            fork_cancelled=fork_cancelled,
            post_notice_only=post_notice_only,
            pop_matched=True,
            messages=messages,
            caller_sig=resolved_caller_sig,
        )
    )
    matched_actor, actor_kind, superseded_run = _gemini_resolve_turn_steer_match(
        transcript,
        matched_actor=(
            _matched_proto if isinstance(_matched_proto, _RobinRunActor) else None
        ),
        actor_kind=actor_kind,
        lookup_keys=lookup_keys,
        boot_key=boot_key,
        full_key=full_key,
        fork_prompt_needed=fork_prompt_needed,
        fork_cancelled=fork_cancelled,
        post_notice_only=post_notice_only,
        messages=messages,
        caller_sig=resolved_caller_sig,
    )
    req_kind = _gemini_classify_robin_turn_kind(
        transcript,
        matched_actor=matched_actor,
        actor_kind=actor_kind,
        fork_cancelled=fork_cancelled,
        fork_prompt_needed=fork_prompt_needed,
        post_notice_only=post_notice_only,
        uncompact_flag=bool(base_payload.get("_ve_uncompact_session")),
    )

    existing = base_payload.get("_ve_turn_plan")
    if isinstance(existing, GeminiTurnPlan):
        existing.request_kind = req_kind
        existing.transcript = transcript
        existing.matched_actor = matched_actor
        existing.lookup_actor_keys = lookup_keys
        existing.superseded_run = superseded_run
        base_payload["_ve_request_kind"] = req_kind
        return existing

    plan = GeminiTurnPlan(
        request_kind=req_kind,
        transcript=transcript,
        session_id=session_id,
        session_key=session_key,
        boot_key=boot_key,
        full_key=full_key,
        has_remote_parent=bool(
            base_payload.get("_ve_robin_conv_id")
            and base_payload.get("_ve_robin_parent_req_id")
            and base_payload.get("_ve_robin_parent_resp_id")
        ),
        query_text=str(base_payload.get("_ve_query_text") or ""),
        prompt_context=str(base_payload.get("_ve_robin_prompt_context") or ""),
        dsh_sandbox_mode=str(
            base_payload.get("_ve_dsh_sandbox_mode") or "workspace-write"
        ),
        dsh_approval_policy=str(base_payload.get("_ve_dsh_approval_policy") or "ask"),
        connected_folders=list(base_payload.get("_ve_robin_connected_folders") or []),
        matched_actor=matched_actor,
        lookup_actor_keys=lookup_keys,
        superseded_run=superseded_run,
    )
    base_payload["_ve_turn_plan"] = plan
    base_payload["_ve_request_kind"] = req_kind
    return plan


def _gemini_base_payload(
    spec: GeminiModelSpec,
    body: dict[str, Any],
    messages: list[Any],
    *,
    credential_id: str = "",
) -> dict[str, Any]:
    """Build the normalized Gemini payload plus Robin/DSH session metadata and `GeminiTurnPlan`."""
    opencode_spec = OpenCodeModelSpec(
        public_id=spec.public_id,
        endpoint=OPENCODE_ZEN_ENDPOINT,
        upstream_id=spec.upstream_id,
        protocol=OPENCODE_PROTOCOL_GOOGLE,
        capabilities=spec.capabilities,
    )
    base = _opencode_google_payload(opencode_spec, body, messages, True)
    gen_cfg = dict(base.get("generationConfig") or {})

    explicit_effort = safe_normalize_reasoning_effort(body.get("reasoning_effort"))
    explicit_level = map_reasoning_effort_to_gemini_level(explicit_effort)
    thinking_budget = body.get("thinking_budget")
    include_f48 = bool(spec.explicit_thinking_suffix or explicit_level)
    effective_level = explicit_level or spec.thinking_level

    if explicit_level:
        gen_cfg["thinkingConfig"] = {
            "includeThoughts": True,
            "thinkingLevel": effective_level,
        }
    elif thinking_budget is not None:
        try:
            b_val = int(thinking_budget)
            if b_val > 0:
                gen_cfg["thinkingConfig"] = {
                    "includeThoughts": True,
                    "thinkingBudget": b_val,
                }
        except (TypeError, ValueError):
            pass
    elif effective_level:
        gen_cfg["thinkingConfig"] = {
            "includeThoughts": True,
            "thinkingLevel": effective_level,
        }
    if gen_cfg:
        base["generationConfig"] = gen_cfg

    principal = credential_id or "default"
    raw_tools = body.get("tools")
    transcript = _m_ve_gemini_robin_payload._gemini_parse_transcript(
        messages, body=body, tools=raw_tools
    )
    is_title_req = transcript.is_title_req
    is_compaction_req = transcript.is_compaction_req
    is_uncompact_req = transcript.is_uncompact_req
    is_auxiliary_req = transcript.is_auxiliary_req
    title_query_txt = ""
    if is_title_req:
        title_boot_key, title_query_txt = (
            _m_ve_gemini_common_store._dsh_extract_title_request_boot_key(
                messages, principal_id=principal
            )
        )
        client_sid = title_boot_key or "default"
        boot_key = title_boot_key
        full_key = ""
    else:
        client_sid, boot_key, full_key = (
            _m_ve_gemini_common_store._dsh_conversation_keys(
                principal, messages, body=body, transcript=transcript
            )
        )
    fork_id = transcript.fork_id
    fork_choice = transcript.fork_choice
    is_immediate_fork_answer = transcript.is_immediate_fork_answer
    is_valid_fork_choice = bool(
        fork_id and (fork_choice == "new" or fork_choice.startswith("continue"))
    )
    base_key = full_key or boot_key
    session_key = (
        f"{base_key}::fork::{fork_id}"
        if (is_valid_fork_choice and base_key)
        else base_key
    )
    if "::fork::" in session_key:
        client_sid = session_key
    base["_ve_session_id"] = client_sid
    base["_ve_session_key"] = session_key
    base["_ve_boot_key"] = boot_key
    base["_ve_full_key"] = full_key
    base["_ve_client_kind"] = transcript.client_kind
    base["_ve_include_thinking_field_48"] = include_f48
    base["_ve_thinking_level"] = effective_level
    base["_ve_robin_mode_category"] = spec.robin_mode_category
    base["_ve_robin_mode_variant_id"] = spec.robin_mode_variant_id
    if fork_id and fork_choice == "cancelled" and is_immediate_fork_answer:
        base["_ve_fork_cancelled"] = True

    dsh_policy = dict(transcript.policy)
    if is_uncompact_req:
        base["_ve_uncompact_session"] = True
        _m_ve_gemini_robin_state._robin_unmark_session_compacted(
            messages, credential_id=credential_id, body=body
        )
    elif is_compaction_req or bool(
        _m_ve_gemini_common_store._dsh_extract_continue_system_compaction_summary(
            messages
        )
    ):
        _m_ve_gemini_robin_state._robin_mark_session_compacted(
            messages, credential_id=credential_id, body=body
        )

    caller_sig = _m_ve_gemini_robin_state._build_robin_caller_lineage_sig(messages)
    _matched_proto, actor_kind, lookup_actor_keys = (
        _m_ve_gemini_robin_state._robin_resolve_parked_actor_for_turn(
            transcript,
            session_id=client_sid,
            session_key=session_key,
            boot_key=boot_key,
            full_key=full_key,
            fork_prompt_needed=False,
            fork_cancelled=bool(base.get("_ve_fork_cancelled")),
            post_notice_only=transcript.is_post_turn_notice_only,
            pop_matched=False,
            messages=messages,
            caller_sig=caller_sig,
        )
    )
    matched_actor, actor_kind, superseded_run = _gemini_resolve_turn_steer_match(
        transcript,
        matched_actor=(
            _matched_proto if isinstance(_matched_proto, _RobinRunActor) else None
        ),
        actor_kind=actor_kind,
        lookup_keys=lookup_actor_keys,
        boot_key=boot_key,
        full_key=full_key,
        fork_prompt_needed=bool(base.get("_ve_fork_prompt_needed")),
        fork_cancelled=bool(base.get("_ve_fork_cancelled")),
        post_notice_only=bool(
            base.get("_ve_post_turn_job_notice_only")
            or transcript.is_post_turn_notice_only
        ),
        messages=messages,
        caller_sig=caller_sig,
    )
    in_flight_actor = (
        matched_actor
        if actor_kind
        in (
            TurnRequestKind.IN_FLIGHT_TOOL_CONTINUATION,
            TurnRequestKind.CRASH_RECOVERY_DEFERRED_CHAIN,
        )
        else None
    )
    steer_src_run = (
        matched_actor.run
        if matched_actor is not None
        and actor_kind == TurnRequestKind.CONCURRENT_MID_TURN_STEER
        else superseded_run
    )
    if in_flight_actor is not None and not transcript.has_explicit_policy:
        if in_flight_actor.run.dsh_sandbox_mode:
            dsh_policy["sandbox_mode"] = in_flight_actor.run.dsh_sandbox_mode
        if in_flight_actor.run.dsh_approval_policy:
            dsh_policy["approval_policy"] = in_flight_actor.run.dsh_approval_policy
    elif steer_src_run is not None and not transcript.has_explicit_policy:
        if steer_src_run.dsh_sandbox_mode:
            dsh_policy["sandbox_mode"] = steer_src_run.dsh_sandbox_mode
        if steer_src_run.dsh_approval_policy:
            dsh_policy["approval_policy"] = steer_src_run.dsh_approval_policy
    base["_ve_dsh_sandbox_mode"] = dsh_policy["sandbox_mode"]
    base["_ve_dsh_approval_policy"] = dsh_policy["approval_policy"]

    if is_compaction_req:
        comp_sys_parts: list[str] = []
        for m_sys in messages:
            if (
                isinstance(m_sys, dict)
                and str(m_sys.get("role") or "").strip().lower() == "system"
            ):
                s_txt = _m_ve_gemini_common_store._dsh_extract_message_plain_text(
                    m_sys
                ).strip()
                if s_txt and _m_ve_gemini_common_store._dsh_is_compaction_engine_prompt(
                    s_txt
                ):
                    comp_sys_parts.append(s_txt)
        prompt_ctx = "\n\n".join(comp_sys_parts)
    else:
        prompt_ctx = transcript.prompt_context
    base["_ve_robin_prompt_context"] = prompt_ctx
    if prompt_ctx:
        base["systemInstruction"] = {
            "parts": [{"text": prompt_ctx}],
        }

    has_remote_parent = False
    if (
        actor_kind == TurnRequestKind.CONCURRENT_MID_TURN_STEER
        and steer_src_run is not None
    ):
        st_sid = (
            (matched_actor.session_id if matched_actor is not None else "")
            or steer_src_run.client_session_id
            or client_sid
        )
        st_sk = (
            (matched_actor.session_key if matched_actor is not None else "")
            or steer_src_run.session_key
            or session_key
        )
        st_bk = (
            (matched_actor.boot_key if matched_actor is not None else "")
            or steer_src_run.boot_key
            or boot_key
        )
        st_fk = (
            (matched_actor.full_key if matched_actor is not None else "")
            or steer_src_run.full_key
            or (full_key if full_key != boot_key else "")
        )
        client_sid, session_key, boot_key, full_key = st_sid, st_sk, st_bk, st_fk
        base["_ve_session_id"] = client_sid
        base["_ve_session_key"] = session_key
        base["_ve_boot_key"] = boot_key
        base["_ve_full_key"] = full_key
        st_conv_id = str(
            steer_src_run.conversation_id
            or (
                matched_actor.decoder.conversation_id
                if matched_actor is not None
                else ""
            )
            or (matched_actor.conversation_id if matched_actor is not None else "")
            or ""
        ).strip()
        st_active_req_id = str(
            steer_src_run.request_id
            or (matched_actor.decoder.request_id if matched_actor is not None else "")
            or (matched_actor.request_id if matched_actor is not None else "")
            or ""
        ).strip()
        if st_conv_id:
            base["_ve_robin_conv_id"] = st_conv_id
        if st_active_req_id:
            base["_ve_robin_steer_active_req_id"] = st_active_req_id
        base.pop("_ve_robin_parent_req_id", None)
        base.pop("_ve_robin_parent_resp_id", None)
        base["_ve_conv_base_msg_idx"] = steer_src_run.conv_base_msg_idx
        base["_ve_synced_turn_count"] = steer_src_run.synced_turn_count
        base["_ve_base_context_tokens"] = steer_src_run.base_context_tokens
        extracted_folders = _m_ve_gemini_common_store._robin_extract_connected_folders(
            messages, body
        )
        if steer_src_run.connected_folders:
            folders = list(extracted_folders)
            for cf in steer_src_run.connected_folders:
                if cf not in folders:
                    folders.append(cf)
        else:
            folders = extracted_folders
        base["_ve_robin_connected_folders"] = folders
        steer_query_text, steer_attachments = (
            _m_ve_gemini_robin_payload._robin_extract_concurrent_steer_delta(
                messages, transcript, steer_src_run
            )
        )
        base["_ve_query_text"] = steer_query_text
        if steer_attachments:
            base["_ve_robin_attachments"] = list(steer_attachments)
        else:
            base.pop("_ve_robin_attachments", None)
        has_remote_parent = bool(st_conv_id and st_active_req_id)
    elif in_flight_actor is not None:
        (
            client_sid,
            session_key,
            boot_key,
            full_key,
            has_remote_parent,
        ) = in_flight_actor._apply_in_flight_payload_continuation(
            base=base,
            messages=messages,
            body=body,
            client_sid=client_sid,
            session_key=session_key,
            boot_key=boot_key,
            full_key=full_key,
        )
    else:
        (
            client_sid,
            session_key,
            has_remote_parent,
        ) = _RobinRunActor._apply_stateless_payload_continuation(
            base=base,
            messages=messages,
            body=body,
            raw_tools=raw_tools,
            transcript=transcript,
            credential_id=credential_id,
            principal=principal,
            client_sid=client_sid,
            base_key=base_key,
            session_key=session_key,
            boot_key=boot_key,
            full_key=full_key,
            is_title_req=is_title_req,
            is_auxiliary_req=is_auxiliary_req,
            is_immediate_fork_answer=is_immediate_fork_answer,
            is_valid_fork_choice=is_valid_fork_choice,
            title_query_txt=title_query_txt,
            dsh_policy=dsh_policy,
        )
    if not is_auxiliary_req and isinstance(raw_tools, list) and raw_tools:
        base["_ve_robin_tools"] = raw_tools
    base["_ve_robin_device_id"] = _m_ve_gemini_common_protobuf._robin_get_device_id(
        credential_id
    )

    req_kind = _gemini_classify_robin_turn_kind(
        transcript,
        matched_actor=matched_actor,
        actor_kind=actor_kind,
        fork_cancelled=bool(base.get("_ve_fork_cancelled")),
        fork_prompt_needed=bool(base.get("_ve_fork_prompt_needed")),
        post_notice_only=bool(base.get("_ve_post_turn_job_notice_only")),
        uncompact_flag=bool(base.get("_ve_uncompact_session")),
    )

    turn_plan = GeminiTurnPlan(
        request_kind=req_kind,
        transcript=transcript,
        session_id=str(base.get("_ve_session_id") or client_sid),
        session_key=str(base.get("_ve_session_key") or session_key),
        boot_key=str(base.get("_ve_boot_key") or boot_key),
        full_key=str(base.get("_ve_full_key") or full_key),
        has_remote_parent=has_remote_parent,
        query_text=str(base.get("_ve_query_text") or ""),
        prompt_context=prompt_ctx,
        dsh_sandbox_mode=dsh_policy["sandbox_mode"],
        dsh_approval_policy=dsh_policy["approval_policy"],
        connected_folders=list(base.get("_ve_robin_connected_folders") or []),
        matched_actor=matched_actor,
        lookup_actor_keys=lookup_actor_keys,
        superseded_run=superseded_run,
    )
    base["_ve_transcript_view"] = transcript
    base["_ve_turn_plan"] = turn_plan
    base["_ve_request_kind"] = req_kind
    return base


@dataclass
class _GeminiOpenedStream:
    session: aiohttp.ClientSession
    response: Any
    backend: str
    prefetched_chunks: list[bytes]
    iterator: Any
    credential_id: str = ""
    access_token: str = ""
    server_token: str = ""
    device_id: str = ""
    bard_mode_id: str = ""
    mode_category: int = GEMINI_ROBIN_MODE_CATEGORY_COMPLEX_TASK
    ert_response: Any = None
    ert_iterator: Any = None
    mux_queue: Any = None
    pq_pump_task: Any = None
    ert_pump_task: Any = None
    presence_task: Any = None
    robin_decoder: _m_ve_gemini_robin_stream_decoder._RobinStreamDecoder | None = None
    run: _m_ve_gemini_robin_projectors._RobinRunState | None = None


_RobinParkedStream = _RobinRunActor

from __future__ import annotations
from ve.gemini.common.contracts import (
    RobinRunActorProtocol,
    RobinRunStateProtocol,
    _RobinActorT,
)
from ve.core.ports import register_port_hook as _ve_register_port_hook
from ve.gemini.robin.payload import _robin_load_lineage_sessions
from ve.gemini.common.store import _robin_extract_turn_anchors
from ve.gemini.common.models import _RobinParkedRegistry, _RobinSessionState
from ve.gemini.robin.projectors import (
    _RobinRunState,
    _SteerLease as _SteerLease,
    _SteerTransition as _SteerTransition,
)
from ve.gemini.common.models import _ROBIN_SESSION_STATE_LOCK
from ve.gemini.common.models import _ROBIN_SESSION_STATE_CACHE
from ve.gemini.common.models import _ROBIN_ACTIVE_RUNS
import ve.core.config as _m_ve_core_config
import ve.gemini.common.models as _m_ve_gemini_common_models

from collections.abc import Awaitable, Callable, Mapping
from typing import (
    Any,
    Generic,
    Sequence,
)
import asyncio
from dataclasses import dataclass, field
import threading
import time

import ve.gemini.common.flight_recorder as _m_ve_gemini_common_flight_recorder
import ve.gemini.common.protobuf as _m_ve_gemini_common_protobuf
import ve.gemini.common.store as _m_ve_gemini_common_store
import ve.gemini.robin.h2_mux as _m_ve_gemini_robin_h2_mux
import ve.gemini.robin.payload as _m_ve_gemini_robin_payload
import ve.gemini.robin.projectors as _m_ve_gemini_robin_projectors
import ve.gemini.robin.relay_client as _m_ve_gemini_robin_relay_client
import ve.gemini.robin.stream_decoder as _m_ve_gemini_robin_stream_decoder
import ve.gemini.robin.turn_reconcile as _m_ve_gemini_robin_turn_reconcile
from ve.core.config import _llm_log
from ve.core.http_utils import _close_aiohttp_session_shielded


_RobinSession = _RobinSessionState

_ROBIN_BG_TASKS: set[asyncio.Task[Any]] = set()


def _robin_usage_account_key(credential_id: str | None) -> str:
    """Normalize a Robin credential identifier into a stable usage-guard account key."""
    cleaned = str(credential_id or "").strip()
    return cleaned if cleaned else "default"


@dataclass
class _RobinUsageAccountState:
    """Per-account usage limits state for event/turn-driven admission and abort guarding."""

    opened_turn_seq: int = 0
    last_query_anchor_turn_seq: int = 0
    snapshot: _m_ve_gemini_common_models._RobinUsageSnapshot | None = None
    inflight_task: asyncio.Task[None] | None = None
    last_exhausted_cutoff_mono: float | None = None
    ended_run_monos: list[float] = field(default_factory=list)


class _RobinUsageGuard:
    """Asynchronous, non-blocking, turn-driven usage limits guard for Robin accounts."""

    def __init__(self) -> None:
        self._accounts: dict[str, _RobinUsageAccountState] = {}

    def _get_state(self, account_key: str) -> _RobinUsageAccountState:
        norm = _robin_usage_account_key(account_key)
        st = self._accounts.get(norm)
        if st is None:
            st = _RobinUsageAccountState()
            self._accounts[norm] = st
        return st

    def reset(self) -> None:
        """Synchronously cancel any in-flight usage tasks and clear all account states."""
        cur_task: asyncio.Task[object] | None = None
        try:
            cur_task = asyncio.current_task()
        except RuntimeError:
            cur_task = None
        for st in list(self._accounts.values()):
            t = st.inflight_task
            if t is not None and not t.done() and t is not cur_task:
                t.cancel()
            st.inflight_task = None
        self._accounts.clear()

    async def aclose(self) -> None:
        """Cancel and await all in-flight usage tasks, then clear all account states."""
        cur_task = asyncio.current_task()
        tasks: list[asyncio.Task[None]] = []
        for st in list(self._accounts.values()):
            t = st.inflight_task
            if t is not None and not t.done() and t is not cur_task:
                t.cancel()
                tasks.append(t)
            st.inflight_task = None
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)
        self._accounts.clear()

    def record_run_ended(
        self, account_key: str, *, ended_mono: float | None = None
    ) -> None:
        """Record a terminal remote run settlement timestamp for conservative cutoff math."""
        st = self._get_state(account_key)
        t_end = time.monotonic() if ended_mono is None else float(ended_mono)
        st.ended_run_monos.append(t_end)
        max_len = _m_ve_core_config._ROBIN_USAGE_RUN_END_HISTORY_MAX
        if len(st.ended_run_monos) > max_len:
            del st.ended_run_monos[: len(st.ended_run_monos) - max_len]

    def record_turn_opened(self, account_key: str) -> int:
        """Increment and return the monotonic opened-turn sequence for an account."""
        st = self._get_state(account_key)
        st.opened_turn_seq += 1
        return st.opened_turn_seq

    def required_gap_turns(self, account_key: str) -> int:
        """Return how many new turns may open before the next async usage query."""
        st = self._get_state(account_key)
        if st.snapshot is None:
            return 1
        u = st.snapshot.max_ratio
        ratio_5h = _m_ve_core_config._robin_usage_5h_safe_zone_ratio()
        ratio_wk = _m_ve_core_config._robin_usage_weekly_safe_zone_ratio()
        has_5h = any(w.bucket_id == 1 for w in st.snapshot.windows)
        has_wk = any(w.bucket_id == 2 for w in st.snapshot.windows)
        if has_5h and has_wk:
            effective_safe_zone = min(ratio_5h, ratio_wk)
        elif has_wk:
            effective_safe_zone = ratio_wk
        else:
            effective_safe_zone = ratio_5h
        high_freq = min(
            _m_ve_core_config._ROBIN_USAGE_HIGH_FREQ_RATIO, effective_safe_zone
        )
        eps = _m_ve_core_config._ROBIN_USAGE_RATIO_EPS
        if u >= high_freq - eps:
            return 1
        step = _m_ve_core_config._ROBIN_USAGE_MAX_TURN_DELTA_RATIO
        return max(1, int((high_freq - u + eps) // step))

    def build_debug_usage_payload(
        self,
        account_key: str,
        *,
        snapshot: _m_ve_gemini_common_models._RobinUsageSnapshot | None = None,
    ) -> dict[str, object]:
        """Build a structured telemetry payload describing usage windows and effective thresholds."""
        norm = _robin_usage_account_key(account_key)
        snap = snapshot if snapshot is not None else self._get_state(norm).snapshot

        def _win_dict(
            w: _m_ve_gemini_common_models._RobinUsageWindow | None,
        ) -> dict[str, object] | None:
            if w is None:
                return None
            return {
                "bucket_id": w.bucket_id,
                "ratio": round(float(w.ratio), 6),
                "remaining": w.remaining,
                "total": w.total,
                "reset_at_epoch": float(w.reset_at_epoch),
                "is_safe_zone": bool(w.is_safe_zone),
                "is_exhausted": bool(w.is_exhausted),
            }

        return {
            "account_key": norm,
            "current_usage": _win_dict(
                snap.current_usage if snap is not None else None
            ),
            "weekly_limit": _win_dict(snap.weekly_limit if snap is not None else None),
            "safe_zone_5h_ratio": _m_ve_core_config._robin_usage_5h_safe_zone_ratio(),
            "safe_zone_weekly_ratio": _m_ve_core_config._robin_usage_weekly_safe_zone_ratio(),
            "snapshot_in_safe_zone": bool(snap.is_safe_zone)
            if snap is not None
            else False,
            "snapshot_exhausted": bool(snap.is_exhausted)
            if snap is not None
            else False,
        }

    def check_new_turn_allowed(
        self, account_key: str, *, now_epoch: float | None = None
    ) -> tuple[bool, str, bool]:
        """O(1) synchronous safe-zone admission check.

        Returns `(allowed, reason, needs_refresh)`.
        """
        st = self._get_state(account_key)
        snap = st.snapshot
        if snap is None or not snap.is_safe_zone:
            return True, "", False
        blocked_wins = list(snap.blocking_safe_zone_windows)
        if not blocked_wins:
            return True, "", False
        now_ts = time.time() if now_epoch is None else float(now_epoch)
        if all(
            w.reset_at_epoch > 0.0 and now_ts >= w.reset_at_epoch for w in blocked_wins
        ):
            st.snapshot = None
            st.last_exhausted_cutoff_mono = None
            return True, "", True
        win_parts: list[str] = []
        for win in snap.windows:
            w_pct = min(100.0, max(0.0, win.ratio * 100.0))
            w_label = win.label or (
                "current_usage"
                if win.bucket_id == 1
                else (
                    "weekly_limit" if win.bucket_id == 2 else f"bucket_{win.bucket_id}"
                )
            )
            win_parts.append(f"{w_label}: {w_pct:.1f}%")
        wins_summary = ", ".join(win_parts)
        pending_resets = [
            w
            for w in blocked_wins
            if w.reset_at_epoch > 0.0 and now_ts < w.reset_at_epoch
        ]
        if pending_resets:
            latest_win = max(pending_resets, key=lambda w: w.reset_at_epoch)
            reset_str = time.strftime(
                "%Y-%m-%dT%H:%M:%SZ", time.gmtime(latest_win.reset_at_epoch)
            )
            return (
                False,
                f"Robin usage quota reached safe zone ({wins_summary}; resets at {reset_str}); "
                f"refusing new turn until reset.",
                False,
            )
        return (
            False,
            f"Robin usage quota reached safe zone ({wins_summary}); "
            f"awaiting usage refresh.",
            True,
        )

    def should_abort_run(
        self, account_key: str, opened_mono: float
    ) -> tuple[bool, str]:
        """Return `(True, reason)` iff `opened_mono` strictly exceeds the active 100% cutoff."""
        st = self._get_state(account_key)
        cutoff = st.last_exhausted_cutoff_mono
        if cutoff is not None and opened_mono > cutoff:
            return (
                True,
                "Robin usage quota exhausted (100%); aborting newly opened turn.",
            )
        return False, ""

    def _apply_snapshot(
        self,
        account_key: str,
        snap: _m_ve_gemini_common_models._RobinUsageSnapshot,
        *,
        query_anchor_mono: float,
        query_anchor_turn_seq: int,
        done_mono: float,
    ) -> None:
        norm = _robin_usage_account_key(account_key)
        st = self._get_state(norm)
        st.snapshot = snap
        if query_anchor_turn_seq > st.last_query_anchor_turn_seq:
            st.last_query_anchor_turn_seq = query_anchor_turn_seq
        try:
            _m_ve_gemini_common_flight_recorder._gemini_debug_log_event(
                f"usage_{norm}",
                "robin_usage_snapshot_applied",
                self.build_debug_usage_payload(norm, snapshot=snap),
            )
        except Exception:
            pass
        if not snap.is_exhausted:
            st.last_exhausted_cutoff_mono = None
            return
        grace = _m_ve_core_config._ROBIN_USAGE_SETTLE_GRACE_S
        t_cutoff = query_anchor_mono
        win_lo = query_anchor_mono - grace
        for t_end in st.ended_run_monos:
            if win_lo <= t_end <= done_mono:
                cand = t_end + grace
                if cand > t_cutoff:
                    t_cutoff = cand
        st.last_exhausted_cutoff_mono = t_cutoff
        abort_reason = "Robin usage quota exhausted (100%); aborting newly opened turn."
        for run_obj in list(_ROBIN_ACTIVE_RUNS.values()):
            run_acct = _robin_usage_account_key(
                getattr(run_obj, "usage_account_key", "")
                or getattr(run_obj, "principal_id", "")
            )
            if run_acct != norm:
                continue
            run_opened = float(getattr(run_obj, "opened_mono", 0.0) or 0.0)
            if run_opened > t_cutoff:
                run_obj.usage_abort_reason = abort_reason
                ev = getattr(run_obj, "usage_abort_event", None)
                if ev is not None:
                    ev.set()

    def maybe_trigger_query(
        self,
        account_key: str,
        fetch_fn: Callable[
            [], Awaitable[_m_ve_gemini_common_models._RobinUsageSnapshot | None]
        ],
        *,
        force: bool = False,
    ) -> asyncio.Task[None] | None:
        """Schedule a single-flight background usage query when due or forced."""
        norm = _robin_usage_account_key(account_key)
        st = self._get_state(norm)
        if st.inflight_task is not None and not st.inflight_task.done():
            return None
        pending_turns = st.opened_turn_seq - st.last_query_anchor_turn_seq
        if not force and pending_turns < self.required_gap_turns(norm):
            return None
        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:
            return None
        query_anchor_mono = time.monotonic()
        query_anchor_turn_seq = st.opened_turn_seq

        async def _runner() -> None:
            max_retries = _m_ve_core_config._ROBIN_USAGE_QUERY_MAX_RETRIES
            base_delay = _m_ve_core_config._ROBIN_USAGE_RETRY_BASE_DELAY_S
            try:
                snap: _m_ve_gemini_common_models._RobinUsageSnapshot | None = None
                for attempt in range(max_retries + 1):
                    if (
                        self._accounts.get(norm) is not st
                        or st.inflight_task is not asyncio.current_task()
                    ):
                        return
                    try:
                        snap = await fetch_fn()
                    except asyncio.CancelledError:
                        raise
                    except Exception as exc:
                        _llm_log.debug(
                            "Robin GetUsageInfo attempt %d/%d failed (account=%s): %s",
                            attempt + 1,
                            max_retries + 1,
                            norm,
                            exc,
                        )
                        snap = None
                    if snap is not None:
                        if (
                            self._accounts.get(norm) is not st
                            or st.inflight_task is not asyncio.current_task()
                        ):
                            return
                        self._apply_snapshot(
                            norm,
                            snap,
                            query_anchor_mono=query_anchor_mono,
                            query_anchor_turn_seq=query_anchor_turn_seq,
                            done_mono=time.monotonic(),
                        )
                        return
                    if attempt < max_retries:
                        if (
                            self._accounts.get(norm) is not st
                            or st.inflight_task is not asyncio.current_task()
                        ):
                            return
                        await asyncio.sleep(base_delay * (2**attempt))
                if (
                    self._accounts.get(norm) is not st
                    or st.inflight_task is not asyncio.current_task()
                ):
                    return
                _llm_log.warning(
                    "Robin GetUsageInfo failed after %d attempts (account=%s); "
                    "preserving existing state",
                    max_retries + 1,
                    norm,
                )
            finally:
                if st.inflight_task is asyncio.current_task():
                    st.inflight_task = None

        task: asyncio.Task[None] = loop.create_task(_runner())
        st.inflight_task = task
        _ROBIN_BG_TASKS.add(task)
        task.add_done_callback(_ROBIN_BG_TASKS.discard)
        return task


_ROBIN_USAGE_GUARD = _RobinUsageGuard()


def _robin_register_active_run(run: RobinRunStateProtocol) -> None:
    """Register an active Robin run in `_ROBIN_ACTIVE_RUNS`."""
    _ROBIN_ACTIVE_RUNS[run.run_id] = run


def _robin_unregister_active_run(
    run_id: str, *, record_ended: bool
) -> RobinRunStateProtocol | None:
    """Unregister a Robin run, optionally recording terminal end time for usage guard."""
    removed = _ROBIN_ACTIVE_RUNS.pop(run_id, None)
    if record_ended and removed is not None:
        acct = _robin_usage_account_key(
            getattr(removed, "usage_account_key", "")
            or getattr(removed, "principal_id", "")
        )
        _ROBIN_USAGE_GUARD.record_run_ended(acct)
    return removed


def _robin_is_anon_boot_only_identity(
    boot_key: str,
    full_key: str,
    session_id: str,
    session_key: str,
) -> bool:
    """Return True when identity keys represent an anonymous boot-key-only session without `full_key`."""
    bk = str(boot_key or "").strip()
    fk = str(full_key or "").strip()
    sid = str(session_id or "").strip()
    skey = str(session_key or "").strip()
    return bool(bk and not fk and sid == bk and (not skey or skey == bk))


def _robin_effective_assistant_msgs(
    msg_seq: Sequence[object],
) -> list[dict[str, object]]:
    out: list[dict[str, object]] = []
    for raw_m in msg_seq:
        if not isinstance(raw_m, Mapping):
            continue
        m = raw_m if isinstance(raw_m, dict) else dict(raw_m)
        if str(m.get("role") or "") != "assistant":
            continue
        if _m_ve_gemini_common_store._dsh_is_ve_fork_assistant_msg(m):
            continue
        out.append(m)
    return out


def _robin_format_assistant_lineage_sig(msg: Mapping[str, object]) -> str:
    content = msg.get("content")
    tool_calls = msg.get("tool_calls")
    if not content and not tool_calls:
        reasoning = str(msg.get("reasoning_content") or "").strip()
        if reasoning:
            return f"{content!r}|{tool_calls!r}|r:{reasoning!r}"
        return "__empty_assistant_stub__|None"
    return f"{content!r}|{tool_calls!r}"


def _robin_effective_assistant_sigs(msg_seq: Sequence[object]) -> tuple[str, ...]:
    return tuple(
        _robin_format_assistant_lineage_sig(m)
        for m in _robin_effective_assistant_msgs(msg_seq)
    )


@dataclass(frozen=True)
class _RobinCallerLineageSig:
    """Precomputed caller lineage signature for anonymous boot-key and steer disambiguation."""

    has_messages: bool
    human_user_count: int
    assistant_sigs: tuple[str, ...] = ()
    assistant_tool_call_id_groups: tuple[tuple[str, ...], ...] = ()


def _build_robin_caller_lineage_sig(
    messages: Sequence[object] | None,
) -> _RobinCallerLineageSig:
    """Compute `_RobinCallerLineageSig` once per turn with full `tool_injected_media` accounting."""
    if messages is None:
        return _RobinCallerLineageSig(has_messages=False, human_user_count=0)
    human_indices = _m_ve_gemini_robin_payload._robin_effective_human_user_indices(
        messages
    )
    asst_msgs = _robin_effective_assistant_msgs(messages)
    asst_sigs = tuple(_robin_format_assistant_lineage_sig(m) for m in asst_msgs)
    asst_tc_groups: list[tuple[str, ...]] = []
    for asst_m in asst_msgs:
        raw_tcs = asst_m.get("tool_calls")
        if not isinstance(raw_tcs, list) or not raw_tcs:
            asst_tc_groups.append(())
            continue
        asst_tc_groups.append(
            tuple(
                str(tc.get("id") or "").strip()
                for tc in raw_tcs
                if isinstance(tc, Mapping) and str(tc.get("id") or "").strip()
            )
        )
    return _RobinCallerLineageSig(
        has_messages=True,
        human_user_count=len(human_indices),
        assistant_sigs=asst_sigs,
        assistant_tool_call_id_groups=tuple(asst_tc_groups),
    )


def _robin_caller_matches_run_assistant_lineage(
    run_obj: RobinRunStateProtocol,
    caller_sig: _RobinCallerLineageSig | None,
    *,
    caller_full_key: str = "",
) -> bool:
    """Verify that the caller's assistant history and tool calls belong to `run_obj`'s lineage."""
    caller_full_key_clean = str(caller_full_key or "").strip()
    run_fk = str(run_obj.full_key or "").strip()
    if run_fk and caller_full_key_clean and caller_full_key_clean != run_fk:
        return False
    caller_has_distinct_full_key = bool(
        caller_full_key_clean
        and caller_full_key_clean != str(run_fk or run_obj.boot_key or "").strip()
    )
    has_caller_msgs = bool(caller_sig is not None and caller_sig.has_messages)
    src_asst_sigs = _robin_effective_assistant_sigs(run_obj.initial_messages)
    caller_asst_sigs = caller_sig.assistant_sigs if caller_sig is not None else ()
    caller_asst_tc_groups = (
        caller_sig.assistant_tool_call_id_groups if caller_sig is not None else ()
    )
    if not src_asst_sigs:
        if not has_caller_msgs:
            return not caller_has_distinct_full_key
        if caller_has_distinct_full_key:
            return False
        if caller_asst_sigs:
            ledger_public_ids = run_obj.tool_ledger.by_public_id
            for tc_ids in caller_asst_tc_groups:
                if not tc_ids or any(
                    tc_id not in ledger_public_ids for tc_id in tc_ids
                ):
                    return False
        return True
    if not has_caller_msgs:
        return bool(run_fk and caller_full_key_clean == run_fk)
    if (
        not caller_asst_sigs
        or len(caller_asst_sigs) < len(src_asst_sigs)
        or caller_asst_sigs[: len(src_asst_sigs)] != src_asst_sigs
    ):
        return False
    ledger_public_ids = run_obj.tool_ledger.by_public_id
    for tc_ids in caller_asst_tc_groups[len(src_asst_sigs) :]:
        if not tc_ids or any(tc_id not in ledger_public_ids for tc_id in tc_ids):
            return False
    return True


def _is_same_anon_boot_lineage(
    cand_run: RobinRunStateProtocol,
    *,
    caller_boot_key: str = "",
    caller_full_key: str = "",
    caller_session_id: str = "",
    caller_session_key: str = "",
    caller_sig: _RobinCallerLineageSig | None = None,
    require_both_anon: bool = True,
    default_same_when_unverifiable: bool = True,
    cand_boot_key: str = "",
    cand_full_key: str = "",
    cand_session_id: str = "",
    cand_session_key: str = "",
) -> bool:
    """Disambiguate whether an anonymous boot-key candidate shares the caller's lineage."""
    cand_bk = str(cand_boot_key or cand_run.boot_key or "").strip()
    cand_fk = str(cand_full_key or cand_run.full_key or "").strip()
    cand_sid = str(cand_session_id or cand_run.client_session_id or "").strip()
    cand_skey = str(cand_session_key or cand_run.session_key or "").strip()
    if not _robin_is_anon_boot_only_identity(cand_bk, cand_fk, cand_sid, cand_skey):
        return True
    if require_both_anon:
        caller_bk = str(caller_boot_key or "").strip()
        if not (
            caller_bk
            and cand_bk == caller_bk
            and _robin_is_anon_boot_only_identity(
                caller_bk,
                caller_full_key,
                caller_session_id,
                caller_session_key,
            )
        ):
            return True
    if caller_sig is None or not caller_sig.has_messages:
        return default_same_when_unverifiable
    cand_human_indices = _m_ve_gemini_robin_payload._robin_effective_human_user_indices(
        cand_run.initial_messages
    )
    if not cand_human_indices:
        return default_same_when_unverifiable
    if caller_sig.human_user_count <= len(cand_human_indices):
        return False
    return _robin_caller_matches_run_assistant_lineage(
        cand_run,
        caller_sig,
        caller_full_key=caller_full_key,
    )


def _robin_find_active_steer_run_for_keys(
    lookup_keys: Sequence[str],
    *,
    messages: Sequence[object] | None = None,
    caller_boot_key: str = "",
    caller_full_key: str = "",
    caller_sig: _RobinCallerLineageSig | None = None,
) -> RobinRunStateProtocol | None:
    """Find the newest non-terminal, non-superseded active run with `(conversation_id, request_id)` matching `lookup_keys`."""
    key_set = {str(k).strip() for k in lookup_keys if str(k).strip()}
    if not key_set:
        return None
    caller_full_key_clean = str(caller_full_key or "").strip()
    resolved_caller_sig: _RobinCallerLineageSig | None = caller_sig
    pending_conflict_run: RobinRunStateProtocol | None = None
    for run_obj in reversed(list(_ROBIN_ACTIVE_RUNS.values())):
        if run_obj.execution_state == "TERMINAL" or run_obj.superseded_by_steer:
            continue
        conv_id = str(run_obj.conversation_id or "").strip()
        req_id = str(run_obj.request_id or "").strip()
        if not (conv_id and req_id):
            continue
        is_fork = "::fork::" in str(run_obj.session_key or "")
        run_keys = {
            str(k).strip()
            for k in (
                (run_obj.client_session_id, run_obj.session_key)
                if is_fork
                else (
                    run_obj.client_session_id,
                    run_obj.session_key,
                    run_obj.boot_key,
                    run_obj.full_key,
                )
            )
            if str(k).strip()
        }
        matched_keys = run_keys & key_set
        if not matched_keys:
            continue
        if bool(run_obj.boot_key) and matched_keys == {run_obj.boot_key}:
            if resolved_caller_sig is None and messages is not None:
                resolved_caller_sig = _build_robin_caller_lineage_sig(messages)
            if not _robin_caller_matches_run_assistant_lineage(
                run_obj,
                resolved_caller_sig,
                caller_full_key=caller_full_key_clean,
            ):
                continue
            if not _is_same_anon_boot_lineage(
                run_obj,
                caller_boot_key=str(caller_boot_key or "").strip(),
                caller_full_key=caller_full_key_clean,
                caller_sig=resolved_caller_sig,
                require_both_anon=False,
                default_same_when_unverifiable=True,
            ):
                continue
        if run_obj.steer_pending:
            if pending_conflict_run is None:
                pending_conflict_run = run_obj
            continue
        return run_obj
    return pending_conflict_run


def _robin_extract_completed_turns_before_compaction(
    messages: Sequence[Any],
) -> list[tuple[str, str]]:
    """Extract only completed `(user, assistant)` pairs before compaction (handling both pre-turn and mid-turn compaction).

    - Between-turn compaction (`[U_1, A_1, ..., U_K, A_K, user(compaction_prompt)]`): returns `[(U_1, A_1), ..., (U_K, A_K)]` (`2K` items).
    - Mid-turn compaction (`[U_1, A_1, ..., U_K, A_K, U_{K+1}, asst(tc_1), tool(out_1), ..., user(compaction_prompt)]` or `initial_messages` `[U_1..A_K, U_{K+1}]`):
      strips the trailing compaction prompt AND the uncompleted in-flight turn `U_{K+1}...`, returning `[(U_1, A_1), ..., (U_K, A_K)]` (`2K` items).
    """
    msg_list = list(messages or [])
    if (
        msg_list
        and isinstance(msg_list[-1], dict)
        and _m_ve_gemini_common_store._is_gemini_compaction_summary_request(
            msg_list, None
        )
    ):
        msg_list = msg_list[:-1]
    # Walk backwards to find the last completed terminal assistant message (`role == 'assistant'` without `tool_calls`)
    last_completed_asst_idx = -1
    for idx in range(len(msg_list) - 1, -1, -1):
        m = msg_list[idx]
        if not isinstance(m, dict):
            continue
        r = str(m.get("role") or "")
        if r in ("system", "developer"):
            continue
        if (
            _m_ve_gemini_common_store._dsh_is_ve_fork_assistant_msg(m)
            or _m_ve_gemini_common_store._dsh_extract_ve_fork_choice_from_tool_msg(m)[0]
        ):
            continue
        if r == "assistant" and not m.get("tool_calls"):
            txt = _m_ve_gemini_common_models._robin_strip_action_card_markers(
                _m_ve_gemini_common_store._dsh_extract_message_plain_text(m)
            )[0].strip()
            if txt:
                last_completed_asst_idx = idx
                break
    if last_completed_asst_idx < 0:
        return []
    completed_slice = msg_list[: last_completed_asst_idx + 1]
    completed_turns, _ = _m_ve_gemini_common_store._robin_partition_dsh_messages(
        completed_slice
    )
    return list(completed_turns)


def _robin_mark_session_compacted(
    messages: Sequence[Any],
    *,
    credential_id: str = "",
    body: dict[str, Any] | None = None,
) -> None:
    """Mark the pre-compaction branch session as `compacted=True` while preserving its last committed parent."""
    principal = credential_id or "default"
    effective_body = body if isinstance(body, dict) else {}
    client_sid, boot_key, full_key = _m_ve_gemini_common_store._dsh_conversation_keys(
        principal, messages, body=effective_body
    )
    fork_id, _, _ = _m_ve_gemini_common_store._dsh_extract_latest_fork_decision(
        messages
    )
    base_key = full_key or boot_key
    explicit_fork_key = f"{base_key}::fork::{fork_id}" if (fork_id and base_key) else ""
    completed_turns = _robin_extract_completed_turns_before_compaction(messages)
    comp_cnt = len(completed_turns)
    comp_hash = (
        _m_ve_gemini_common_store._robin_compute_turns_hash(completed_turns)
        if completed_turns
        else ""
    )

    with _ROBIN_SESSION_STATE_LOCK:
        candidates = _robin_load_lineage_sessions(
            full_key=full_key,
            boot_key=boot_key,
            client_sid=client_sid,
            principal=principal,
            credential_id=credential_id,
            effective_body=effective_body,
            messages=messages,
        )
        state: _RobinSessionState | None = None
        if explicit_fork_key:
            state = next(
                (c for c in candidates if c.session_key == explicit_fork_key), None
            )
        if state is None and comp_cnt > 0:
            state = next(
                (
                    c
                    for c in candidates
                    if c.synced_turn_count == comp_cnt
                    and c.synced_turns_hash == comp_hash
                ),
                None,
            )
        if state is None:
            state = next(
                (c for c in candidates if "::fork::" not in c.session_key),
                candidates[0] if candidates else None,
            )
        if state is None:
            return
        state.compacted = True
        if comp_cnt > 0 and state.synced_turn_count <= 0:
            state.synced_turn_count = comp_cnt
            state.synced_turns_hash = comp_hash
        _m_ve_gemini_robin_payload._robin_bind_session_in_cache(state)
        _m_ve_gemini_common_store.get_dsh_store().upsert_session(
            session_key=state.session_key,
            client_session_id=state.client_session_id,
            principal_id=state.principal_id,
            boot_key=state.boot_key,
            full_key=state.full_key,
            conversation_id=state.conversation_id,
            parent_req_id=state.parent_request_id,
            parent_resp_id=state.parent_response_id,
            title=state.title,
            dsh_sandbox_mode=state.dsh_sandbox_mode,
            dsh_approval_policy=state.dsh_approval_policy,
            connected_folders=state.connected_folders,
            active_run_id=state.active_run_id,
            owner_epoch=state.owner_epoch,
            binding_state=state.binding_state,
            synced_turn_count=state.synced_turn_count,
            synced_turns_hash=state.synced_turns_hash,
            conv_base_msg_idx=state.conv_base_msg_idx,
            context_tokens=state.context_tokens,
            compacted=True,
        )


def _robin_unmark_session_compacted(
    messages: Sequence[Any],
    *,
    credential_id: str = "",
    body: dict[str, Any] | None = None,
) -> bool:
    """Clear `compacted=False` on matching lineage sessions when the client deletes its compaction summary."""
    principal = credential_id or "default"
    effective_body = body if isinstance(body, dict) else {}
    stripped_msgs = [
        m
        for m in (messages or ())
        if not (
            isinstance(m, dict)
            and str(m.get("role") or "") == "user"
            and _m_ve_gemini_common_store._dsh_extract_message_plain_text(m).strip()
            == _m_ve_gemini_common_store._VE_UNCOMPACT_MARKER
        )
    ]
    target_msgs = stripped_msgs or list(messages or ())
    client_sid, boot_key, full_key = _m_ve_gemini_common_store._dsh_conversation_keys(
        principal, target_msgs, body=effective_body
    )
    updated_any = False
    with _ROBIN_SESSION_STATE_LOCK:
        candidates = _robin_load_lineage_sessions(
            full_key=full_key,
            boot_key=boot_key,
            client_sid=client_sid,
            principal=principal,
            credential_id=credential_id,
            effective_body=effective_body,
            messages=target_msgs,
        )
        for state in candidates:
            if not state.compacted:
                continue
            state.compacted = False
            updated_any = True
            _m_ve_gemini_robin_payload._robin_bind_session_in_cache(state)
            _m_ve_gemini_common_store.get_dsh_store().upsert_session(
                session_key=state.session_key,
                client_session_id=state.client_session_id,
                principal_id=state.principal_id,
                boot_key=state.boot_key,
                full_key=state.full_key,
                conversation_id=state.conversation_id,
                parent_req_id=state.parent_request_id,
                parent_resp_id=state.parent_response_id,
                title=state.title,
                dsh_sandbox_mode=state.dsh_sandbox_mode,
                dsh_approval_policy=state.dsh_approval_policy,
                connected_folders=state.connected_folders,
                active_run_id=state.active_run_id,
                owner_epoch=state.owner_epoch,
                binding_state=state.binding_state,
                synced_turn_count=state.synced_turn_count,
                synced_turns_hash=state.synced_turns_hash,
                conv_base_msg_idx=state.conv_base_msg_idx,
                context_tokens=state.context_tokens,
                compacted=False,
            )
    return updated_any


_ROBIN_PARKED_STREAMS_LOCK = threading.RLock()

_ROBIN_PARKED_STREAMS: _RobinParkedRegistry = _RobinParkedRegistry()


def _robin_is_independent_live_tool_actor(
    cand: RobinRunActorProtocol,
    *,
    session_id: str = "",
    session_key: str = "",
    boot_key: str = "",
    full_key: str = "",
    conv_id: str = "",
    exclude_run_id: str = "",
    exclude_pending_ids: set[str] | None = None,
    messages: Sequence[object] | None = None,
    caller_sig: _RobinCallerLineageSig | None = None,
) -> bool:
    """Return True when `cand` is a live concurrent tool-waiting actor independent from the caller."""
    if _robin_is_dead_parked_actor(cand):
        return False
    cand_run_id = str(cand.run.run_id or "").strip()
    if exclude_run_id and cand_run_id == exclude_run_id:
        return False
    cand_pending_ids = {
        str(tc.get("id") or "").strip()
        for tc in (cand.pending_tool_calls or cand.decoder.pending_tool_calls or [])
        if isinstance(tc, dict) and str(tc.get("id") or "").strip()
    }
    has_unflushed_cached_handoff = (
        cand.run.execution_state == "TERMINAL"
        and cand.run.outcome_state == "SUCCEEDED"
        and cand.run.cancellation_state == "NONE"
        and cand.run.attachment_state == "TOOL_HANDOFF"
        and (
            not cand.mux_queue.empty()
            or bool((cand.run.answer_projector.committed_text or "").strip())
            or bool(cand.decoder.conversation_id and cand.decoder.request_id)
        )
    )
    if not cand_pending_ids and not has_unflushed_cached_handoff:
        return False
    if exclude_pending_ids:
        if cand_pending_ids and (cand_pending_ids & exclude_pending_ids):
            return False
        if has_unflushed_cached_handoff and (
            set(cand.run.tool_ledger.by_public_id.keys()) & exclude_pending_ids
        ):
            return False
    cand_conv = str(
        cand.conversation_id
        or cand.decoder.conversation_id
        or cand.run.conversation_id
        or ""
    ).strip()
    if conv_id and cand_conv and cand_conv == conv_id:
        return False
    cand_sid = str(cand.session_id or "").strip()
    if session_id and cand_sid and cand_sid == session_id:
        cand_boot_key = str(cand.boot_key or cand.run.boot_key or "").strip()
        cand_full_key = str(cand.full_key or cand.run.full_key or "").strip()
        cand_skey = str(cand.session_key or cand.run.session_key or "").strip()
        resolved_sig = (
            caller_sig
            if caller_sig is not None
            else (
                _build_robin_caller_lineage_sig(messages)
                if messages is not None
                else None
            )
        )
        is_anon_boot_degenerate = not _is_same_anon_boot_lineage(
            cand.run,
            caller_boot_key=boot_key,
            caller_full_key=full_key,
            caller_session_id=session_id,
            caller_session_key=session_key,
            caller_sig=resolved_sig,
            require_both_anon=True,
            default_same_when_unverifiable=False,
            cand_boot_key=cand_boot_key,
            cand_full_key=cand_full_key,
            cand_session_id=cand_sid,
            cand_session_key=cand_skey,
        )
        has_caller_identity = bool(exclude_run_id or conv_id or exclude_pending_ids)
        if not (is_anon_boot_degenerate and has_caller_identity):
            return False
    return True


def _robin_anon_multi_boot_keys(
    boot_key: str,
    full_key: str,
    session_key: str,
) -> tuple[str, ...]:
    bk = str(boot_key or "").strip()
    fk = str(full_key or "").strip()
    sk = str(session_key or "").strip()
    if bk and "::fork::" not in sk and bk != fk:
        return (bk,)
    return ()


def _robin_park_stream(
    session_id: str,
    parked: RobinRunActorProtocol,
    *,
    is_auxiliary: bool = False,
) -> None:
    if parked.run.superseded_by_steer:
        return
    is_fork_actor = "::fork::" in str(parked.session_key or session_id or "")
    keys = [
        k
        for k in (
            (session_id, parked.session_key)
            if is_fork_actor
            else (
                session_id,
                parked.session_key,
                parked.boot_key,
                parked.full_key,
            )
        )
        if k
    ]
    multi_boot_keys = _robin_anon_multi_boot_keys(
        parked.boot_key,
        parked.full_key,
        parked.session_key or session_id,
    )
    parked_pending_ids = {
        str(tc.get("id") or "").strip()
        for tc in (parked.pending_tool_calls or parked.decoder.pending_tool_calls or [])
        if isinstance(tc, dict) and str(tc.get("id") or "").strip()
    }
    parked_conv_id = str(
        parked.conversation_id
        or parked.decoder.conversation_id
        or parked.run.conversation_id
        or ""
    ).strip()
    parked_caller_sig: _RobinCallerLineageSig | None = None
    old_to_release: list[RobinRunActorProtocol] = []
    with _ROBIN_PARKED_STREAMS_LOCK:
        for cand in _ROBIN_PARKED_STREAMS.find_candidates(
            keys,
            expand_keys=multi_boot_keys,
        ):
            if cand is parked:
                continue
            if not is_auxiliary:
                if cand.run.steer_pending:
                    continue
                if parked_caller_sig is None:
                    parked_caller_sig = _build_robin_caller_lineage_sig(
                        parked.run.initial_messages
                    )
                if _robin_is_independent_live_tool_actor(
                    cand,
                    session_id=session_id,
                    session_key=parked.session_key,
                    boot_key=parked.boot_key,
                    full_key=parked.full_key,
                    conv_id=parked_conv_id,
                    exclude_run_id=parked.run.run_id,
                    exclude_pending_ids=parked_pending_ids,
                    messages=parked.run.initial_messages,
                    caller_sig=parked_caller_sig,
                ):
                    continue
            old_to_release.append(cand)
        if is_auxiliary:
            live_main = any(
                cand.run.execution_state != "TERMINAL" for cand in old_to_release
            )
            if live_main:
                _llm_log.warning(
                    "Auxiliary run attempted to park on active session %s; releasing auxiliary actor without evicting main actor",
                    session_id,
                )
                _robin_release_parked_stream_sync(parked)
                return
        for old in old_to_release:
            _ROBIN_PARKED_STREAMS.evict(old, extra_keys=keys)
        _ROBIN_PARKED_STREAMS.park(parked, keys, multi_keys=multi_boot_keys)
    for old in old_to_release:
        _robin_release_parked_stream_sync(old, abort_remote=True)


def _robin_pop_parked_stream(
    *keys: str,
) -> RobinRunActorProtocol | None:
    with _ROBIN_PARKED_STREAMS_LOCK:
        parked: RobinRunActorProtocol | None = None
        for k in keys:
            if k:
                cand = _ROBIN_PARKED_STREAMS.get(k)
                if cand is not None:
                    parked = cand
                    break
        if parked is not None:
            _ROBIN_PARKED_STREAMS.evict(parked, extra_keys=keys)
        return parked


def _robin_is_dead_parked_actor(cand: RobinRunActorProtocol) -> bool:
    """Return True if a parked actor cannot be resumed or flushed by a follow-up turn."""
    if cand.http_session.closed or cand.unplanned_no_progress_failed:
        return True
    if cand.run.execution_state != "TERMINAL":
        return False
    # Preserve two-phase finalized TOOL_HANDOFF runs awaiting client flush handoff.
    return not (
        cand.run.outcome_state == "SUCCEEDED"
        and cand.run.attachment_state == "TOOL_HANDOFF"
        and cand.run.cancellation_state == "NONE"
    )


def _robin_purge_dead_actor_slots_locked(
    dead: RobinRunActorProtocol, hit_key: str = ""
) -> None:
    """Remove every `_ROBIN_PARKED_STREAMS` slot pointing to `dead` (caller holds lock)."""
    _ROBIN_PARKED_STREAMS.evict(dead, extra_keys=(hit_key,) if hit_key else ())


def _robin_evict_specific_parked_actor(
    target: _RobinActorT, *extra_keys: str
) -> _RobinActorT:
    """Remove `target` (and any closed/terminal/failed stale entries under `extra_keys`) from `_ROBIN_PARKED_STREAMS`."""
    with _ROBIN_PARKED_STREAMS_LOCK:
        target_is_fork = "::fork::" in str(
            target.session_key or target.session_id or ""
        )
        cleanup_keys = (
            (target.session_id, target.session_key, *extra_keys)
            if target_is_fork
            else (
                target.session_id,
                target.session_key,
                target.boot_key,
                target.full_key,
                *extra_keys,
            )
        )
        _ROBIN_PARKED_STREAMS.evict(target, extra_keys=extra_keys)
        dead_to_release = _ROBIN_PARKED_STREAMS.purge_dead(
            _robin_is_dead_parked_actor, keys=cleanup_keys
        )
    for dead_actor in dead_to_release:
        _robin_release_parked_stream_sync(dead_actor)
    return target


def _robin_peek_parked_stream(
    session_id: str,
) -> RobinRunActorProtocol | None:
    with _ROBIN_PARKED_STREAMS_LOCK:
        return _ROBIN_PARKED_STREAMS.get(session_id)


def _robin_resolve_parked_actor_for_turn(
    transcript: _m_ve_gemini_robin_payload.GeminiTranscriptView,
    *,
    session_id: str = "",
    session_key: str = "",
    boot_key: str = "",
    full_key: str = "",
    fork_prompt_needed: bool = False,
    fork_cancelled: bool = False,
    post_notice_only: bool = False,
    pop_matched: bool = False,
    messages: Sequence[object] | None = None,
    caller_sig: _RobinCallerLineageSig | None = None,
) -> tuple[RobinRunActorProtocol | None, str, list[str]]:
    """Locate and validate a parked `_RobinRunActor` for `transcript`.

    Returns `(actor, actor_request_kind, lookup_actor_keys)` where `actor_request_kind` is:
    - `'IN_FLIGHT_TOOL_CONTINUATION'` when an active actor is waiting on tool results,
    - `'CRASH_RECOVERY_FLUSH_AND_CHAIN'` when a finished remote turn has unflushed cached output,
    - `''` when no valid parked actor applies.
    """
    lookup_actor_keys: list[str] = [
        k
        for k in (
            (session_id, session_key)
            if "::fork::" in session_key
            else (session_id, session_key, boot_key, full_key)
        )
        if k
    ]
    if (
        transcript.is_auxiliary_req
        or transcript.is_ve_fork_tool_reply
        or transcript.is_post_turn_notice_only
        or post_notice_only
        or fork_prompt_needed
        or fork_cancelled
    ):
        return None, "", lookup_actor_keys

    tail_tool_ids = set(transcript.tail_tool_ids)
    last_asst_tc_ids = set(transcript.last_asst_tc_ids)
    probe_tc_ids = tail_tool_ids | last_asst_tc_ids
    tail_tool_outputs = transcript.tail_tool_outputs
    tail_spliced_user_texts = transcript.tail_spliced_user_texts

    def _actor_tc_sets(
        cand_a: RobinRunActorProtocol,
    ) -> tuple[set[str], set[str], set[str]]:
        p_ids = {
            str(tc.get("id") or "").strip()
            for tc in (
                cand_a.pending_tool_calls or cand_a.decoder.pending_tool_calls or []
            )
            if isinstance(tc, dict) and str(tc.get("id") or "").strip()
        }
        by_pub = getattr(getattr(cand_a.run, "tool_ledger", None), "by_public_id", None)
        active_l_ids: set[str] = set()
        reported_l_ids: set[str] = set()
        if isinstance(by_pub, dict):
            for k_id, inv_obj in by_pub.items():
                ks = str(k_id).strip()
                if not ks:
                    continue
                if getattr(inv_obj, "status", "") == "REPORTED":
                    reported_l_ids.add(ks)
                else:
                    active_l_ids.add(ks)
        return p_ids, active_l_ids, reported_l_ids

    def _actor_has_live_relay_pending(
        cand_a: RobinRunActorProtocol,
    ) -> bool:
        return bool(
            cand_a.decoder._relay_pending_tool_calls()
            and not cand_a.decoder.is_completed
            and not getattr(cand_a, "resume_turn_already_finished", False)
            and cand_a.run.execution_state != "TERMINAL"
        )

    def _actor_finished_remotely(
        cand_a: RobinRunActorProtocol,
    ) -> bool:
        if _actor_has_live_relay_pending(cand_a):
            return False
        return bool(
            cand_a.decoder.ert_session_complete
            or cand_a.decoder.is_completed
            or getattr(cand_a, "resume_turn_already_finished", False)
            or cand_a.run.ert_transport_state == "ENDED"
        )

    def _actor_has_unflushed_cached_turn(
        cand_a: RobinRunActorProtocol,
    ) -> bool:
        return _actor_finished_remotely(cand_a) and (
            not cand_a.mux_queue.empty()
            or bool((cand_a.run.answer_projector.committed_text or "").strip())
            or bool(cand_a.decoder.conversation_id and cand_a.decoder.request_id)
        )

    dead_lookup_actors: list[RobinRunActorProtocol] = []
    with _ROBIN_PARKED_STREAMS_LOCK:
        if pop_matched:
            dead_lookup_actors = _ROBIN_PARKED_STREAMS.purge_dead(
                _robin_is_dead_parked_actor, keys=lookup_actor_keys
            )
        raw_cands = _ROBIN_PARKED_STREAMS.find_candidates(
            lookup_actor_keys,
            probe_tc_ids=probe_tc_ids or None,
            session_key=session_key,
            expand_keys=_robin_anon_multi_boot_keys(boot_key, full_key, session_key),
        )
        cand_actors = [
            cand for cand in raw_cands if not _robin_is_dead_parked_actor(cand)
        ]
        if probe_tc_ids:
            for cand in cand_actors:
                p_ids, active_l_ids, reported_l_ids = _actor_tc_sets(cand)
                if probe_tc_ids & (p_ids | active_l_ids | reported_l_ids):
                    for ak in (
                        cand.session_id,
                        cand.session_key,
                        cand.boot_key,
                        cand.full_key,
                    ):
                        if ak and ak not in lookup_actor_keys:
                            lookup_actor_keys.append(ak)
    for dead_cand in dead_lookup_actors:
        _robin_release_parked_stream_sync(dead_cand)

    if not cand_actors:
        return None, "", lookup_actor_keys

    aborted_turn_anchors = (
        list(transcript.prior_turns)
        if (transcript.tail_human_user_texts or transcript.tail_human_attachments)
        else list(transcript.turns_through_user)
    )
    if transcript.tail_has_aborted_tool:
        # Strict fail-closed ownership verification: only evict and abort a parked actor
        # when `transcript.tail_aborted_tool_ids` is non-empty AND the candidate actor's
        # `pending_tool_calls | tool_ledger.by_public_id` explicitly contains at least one
        # of those aborted tool_call_ids.
        target_aborted_ids = set(transcript.tail_aborted_tool_ids)
        for aborted_cand in cand_actors:
            if aborted_cand.run.steer_pending:
                continue
            cand_p_ids, cand_active_l_ids, cand_reported_l_ids = _actor_tc_sets(
                aborted_cand
            )
            cand_all_tc_ids = cand_p_ids | cand_active_l_ids | cand_reported_l_ids
            if not (
                target_aborted_ids
                and cand_all_tc_ids
                and (target_aborted_ids & cand_all_tc_ids)
            ):
                continue
            evicted = _robin_evict_specific_parked_actor(
                aborted_cand, *lookup_actor_keys
            )
            _m_ve_gemini_common_flight_recorder._gemini_debug_log_event(
                session_id or evicted.session_id,
                "manual_stop_aborted_tool_cleanup",
                {
                    "run_id": evicted.run.run_id,
                    "conversation_id": evicted.conversation_id,
                    "aborted_tool_ids": sorted(target_aborted_ids),
                    "discarded_pending_tool_calls": len(
                        evicted.pending_tool_calls
                        or evicted.decoder.pending_tool_calls
                        or []
                    ),
                },
            )
            _robin_release_parked_stream_sync(
                evicted,
                abort_remote=True,
                restore_parent_continuation=True,
                interrupted_turn_anchors=aborted_turn_anchors,
            )
        return None, "", lookup_actor_keys

    resolved_caller_sig: _RobinCallerLineageSig | None = caller_sig
    if resolved_caller_sig is None and messages is not None:
        resolved_caller_sig = _build_robin_caller_lineage_sig(messages)

    def _is_concurrent_anon_boot_subagent(cand_a: RobinRunActorProtocol) -> bool:
        if _actor_has_unflushed_cached_turn(cand_a):
            return False
        cand_bk = str(cand_a.boot_key or cand_a.run.boot_key or "").strip()
        cand_fk = str(cand_a.full_key or cand_a.run.full_key or "").strip()
        cand_sid = str(cand_a.session_id or "").strip()
        cand_skey = str(cand_a.session_key or cand_a.run.session_key or "").strip()
        caller_fk_clean = str(full_key or "").strip()
        if (
            bool(caller_fk_clean)
            and not cand_fk
            and caller_fk_clean != cand_bk
            and (
                resolved_caller_sig is None
                or bool(resolved_caller_sig.assistant_sigs)
                or bool(resolved_caller_sig.assistant_tool_call_id_groups)
            )
            and (
                bool(cand_a.pending_tool_calls or cand_a.decoder.pending_tool_calls)
                or bool(cand_a.run.initial_messages)
            )
        ):
            return True
        if (
            bool(cand_fk)
            and bool(cand_bk)
            and cand_bk == str(boot_key or "").strip()
            and caller_fk_clean != cand_fk
            and not (
                bool(session_id) and session_id != cand_bk and session_id == cand_sid
            )
            and not _robin_caller_matches_run_assistant_lineage(
                cand_a.run,
                resolved_caller_sig,
                caller_full_key=caller_fk_clean,
            )
        ):
            return True
        return not _is_same_anon_boot_lineage(
            cand_a.run,
            caller_boot_key=boot_key,
            caller_full_key=full_key,
            caller_session_id=session_id,
            caller_session_key=session_key,
            caller_sig=resolved_caller_sig,
            require_both_anon=True,
            default_same_when_unverifiable=True,
            cand_boot_key=cand_bk,
            cand_full_key=cand_fk,
            cand_session_id=cand_sid,
            cand_session_key=cand_skey,
        )

    selected_actor: RobinRunActorProtocol | None = None

    def _select_same_session_candidate() -> tuple[RobinRunActorProtocol | None, bool]:
        eligible = [
            cand
            for cand in cand_actors
            if not _robin_is_independent_live_tool_actor(
                cand,
                session_id=session_id,
                session_key=session_key,
                boot_key=boot_key,
                full_key=full_key,
                messages=messages,
                caller_sig=resolved_caller_sig,
            )
            and not _is_concurrent_anon_boot_subagent(cand)
        ]
        for cand in eligible:
            if not cand.run.steer_pending:
                return cand, False
        for cand in eligible:
            if cand.run.steer_pending:
                return cand, True
        return None, False

    if probe_tc_ids:
        best_rank = 0
        for cand in cand_actors:
            p_ids, active_l_ids, reported_l_ids = _actor_tc_sets(cand)
            rank = 0
            if probe_tc_ids & p_ids:
                rank = 3
            elif probe_tc_ids & active_l_ids:
                rank = 2
            elif probe_tc_ids & reported_l_ids:
                rank = 1
            if rank > best_rank:
                best_rank = rank
                selected_actor = cand
        if selected_actor is not None and selected_actor.run.steer_pending:
            return selected_actor, "CONCURRENT_MID_TURN_STEER", lookup_actor_keys
        if selected_actor is None:
            for cand in cand_actors:
                if cand.run.steer_pending:
                    continue
                if _actor_has_unflushed_cached_turn(cand):
                    selected_actor = cand
                    break
        if selected_actor is None:
            if transcript.is_tool_continuation:
                return None, "", lookup_actor_keys
            cand_same, is_pending_conflict = _select_same_session_candidate()
            if cand_same is None:
                return None, "", lookup_actor_keys
            if is_pending_conflict:
                return cand_same, "CONCURRENT_MID_TURN_STEER", lookup_actor_keys
            selected_actor = cand_same
    else:
        cand_same, is_pending_conflict = _select_same_session_candidate()
        if cand_same is None:
            return None, "", lookup_actor_keys
        if is_pending_conflict:
            return cand_same, "CONCURRENT_MID_TURN_STEER", lookup_actor_keys
        selected_actor = cand_same

    actor = selected_actor
    if actor.run.steer_pending:
        return actor, "CONCURRENT_MID_TURN_STEER", lookup_actor_keys
    actor_finished_remotely = _actor_finished_remotely(actor)
    pending_list = (
        []
        if actor_finished_remotely
        else list(actor.pending_tool_calls or actor.decoder.pending_tool_calls or [])
    )
    pending_ids = {
        str(tc.get("id") or "").strip()
        for tc in pending_list
        if isinstance(tc, dict) and str(tc.get("id") or "").strip()
    }
    ledger_chk = getattr(actor.run, "tool_ledger", None)
    has_deliverable_tail = False
    has_owned_reported_tail = False
    if not actor_finished_remotely:
        for out_m in tail_tool_outputs:
            if not isinstance(out_m, dict):
                continue
            tid = str(out_m.get("tool_call_id") or out_m.get("id") or "").strip()
            if not tid and bool(pending_ids):
                has_deliverable_tail = True
                break
            inv_chk = (
                ledger_chk.by_public_id.get(tid)
                if ledger_chk is not None and tid
                else None
            )
            if tid and tid in pending_ids:
                if inv_chk is None or inv_chk.status != "REPORTED":
                    has_deliverable_tail = True
                    break
            if inv_chk is not None and inv_chk.status == "REPORTED":
                has_owned_reported_tail = True

    has_unflushed_cached_turn = _actor_has_unflushed_cached_turn(actor)
    if has_unflushed_cached_turn:
        if pop_matched:
            actor = _robin_evict_specific_parked_actor(actor, *lookup_actor_keys)
        return actor, "CRASH_RECOVERY_FLUSH_AND_CHAIN", lookup_actor_keys

    if bool(tail_spliced_user_texts) and bool(tail_tool_outputs):
        step_open = (
            bool(pending_ids) and has_deliverable_tail
        ) or has_owned_reported_tail
    elif bool(tail_spliced_user_texts):
        step_open = bool(pending_ids and (pending_ids & last_asst_tc_ids))
    else:
        step_open = (
            bool(pending_ids)
            or has_deliverable_tail
            or has_owned_reported_tail
            or (
                not bool(tail_spliced_user_texts)
                and (bool(tail_tool_outputs) or bool(last_asst_tc_ids))
            )
        )

    is_crash_or_chained_recovery = bool(
        transcript.tail_has_crashed_tool
        or transcript.tail_seen_turn_boundary
        or actor.run.pending_chained_followup_texts
        or actor.run.pending_chained_followup_attachments
    )
    has_img_steer = bool(transcript.tail_human_attachments)
    has_text_steer = bool(
        transcript.tail_steer_user_texts or transcript.tail_human_user_texts
    )
    if (
        not actor_finished_remotely
        and not is_crash_or_chained_recovery
        and (has_img_steer or has_text_steer)
    ):
        is_case15d_spliced_text = (
            not has_img_steer
            and step_open
            and (has_deliverable_tail or has_owned_reported_tail)
            and not bool(transcript.tail_human_user_texts)
        )
        if not is_case15d_spliced_text:
            active_conv_id = str(
                actor.run.conversation_id
                or actor.decoder.conversation_id
                or actor.conversation_id
                or ""
            ).strip()
            active_req_id = str(
                actor.run.request_id
                or actor.decoder.request_id
                or actor.request_id
                or ""
            ).strip()
            if active_conv_id and active_req_id and not actor.run.superseded_by_steer:
                caller_after_terminal_asst = bool(
                    resolved_caller_sig is not None
                    and resolved_caller_sig.assistant_tool_call_id_groups
                    and not resolved_caller_sig.assistant_tool_call_id_groups[-1]
                )
                if (
                    bool(pending_ids)
                    and caller_after_terminal_asst
                    and not _robin_caller_matches_run_assistant_lineage(
                        actor.run,
                        resolved_caller_sig,
                        caller_full_key=full_key,
                    )
                ):
                    return None, "", lookup_actor_keys
                if pop_matched:
                    actor = _robin_evict_specific_parked_actor(
                        actor, *lookup_actor_keys
                    )
                return actor, "CONCURRENT_MID_TURN_STEER", lookup_actor_keys

    if not step_open:
        if pop_matched:
            actor = _robin_evict_specific_parked_actor(actor, *lookup_actor_keys)
            _robin_release_parked_stream_sync(
                actor,
                abort_remote=True,
                restore_parent_continuation=True,
                interrupted_turn_anchors=aborted_turn_anchors,
            )
        return None, "", lookup_actor_keys

    if pop_matched:
        actor = _robin_evict_specific_parked_actor(actor, *lookup_actor_keys)

    if bool(
        transcript.tail_human_user_texts or transcript.tail_human_attachments
    ) or bool(
        actor.run.pending_chained_followup_texts
        or actor.run.pending_chained_followup_attachments
    ):
        return actor, "CRASH_RECOVERY_DEFERRED_CHAIN", lookup_actor_keys

    return actor, "IN_FLIGHT_TOOL_CONTINUATION", lookup_actor_keys


def _robin_peek_in_flight_actor_for_messages(
    messages: Sequence[Any],
    *,
    session_id: str = "",
    session_key: str = "",
    boot_key: str = "",
    full_key: str = "",
    transcript: _m_ve_gemini_robin_payload.GeminiTranscriptView | None = None,
) -> RobinRunActorProtocol | None:
    """Return the live parked `_RobinRunActor` when `messages` is an in-flight tool continuation."""
    if not messages:
        return None
    tv = transcript or _m_ve_gemini_robin_payload._gemini_parse_transcript(messages)
    actor, kind, _ = _robin_resolve_parked_actor_for_turn(
        tv,
        session_id=session_id,
        session_key=session_key,
        boot_key=boot_key,
        full_key=full_key,
        pop_matched=False,
        messages=messages,
    )
    return (
        actor
        if kind
        in (
            "IN_FLIGHT_TOOL_CONTINUATION",
            "CRASH_RECOVERY_DEFERRED_CHAIN",
            "CONCURRENT_MID_TURN_STEER",
        )
        else None
    )


def _robin_rollback_uncommitted_run_continuation(
    run: RobinRunStateProtocol | None,
    *,
    session_id: str = "",
    session_key: str = "",
    boot_key: str = "",
    full_key: str = "",
    credential_id: str = "",
    messages: Sequence[Any] = (),
    req_id_hint: str = "",
    resp_id_hint: str = "",
    conv_id_hint: str = "",
    owner_epoch_hint: int = 0,
    interrupted_turn_anchors: Sequence[tuple[str, str]] | None = None,
) -> None:
    """CAS-rollback any uncommitted `provisional` continuation owned by `(run, req_id, owner_epoch)`."""
    if run is not None and (run.superseded_by_steer or run.steer_pending):
        return
    eff_msgs = list(messages or (run.initial_messages if run is not None else ()))
    eff_cred = (
        credential_id or (run.principal_id if run is not None else "") or "default"
    )
    eff_req_id = str(
        req_id_hint or (run.request_id if run is not None else "") or ""
    ).strip()
    eff_resp_id = str(
        resp_id_hint or (run.response_id if run is not None else "") or ""
    ).strip()
    eff_conv_id = str(
        conv_id_hint or (run.conversation_id if run is not None else "") or ""
    ).strip()
    eff_epoch = int(
        owner_epoch_hint or (run.provisional_owner_epoch if run is not None else 0) or 0
    )
    if interrupted_turn_anchors:
        turns_through_u = list(interrupted_turn_anchors)
    elif eff_msgs:
        _, _, turns_through_u = _robin_extract_turn_anchors(eff_msgs)
    else:
        turns_through_u = []
    int_cnt = len(turns_through_u)
    int_hash = (
        _m_ve_gemini_common_store._robin_compute_turns_hash(turns_through_u)
        if turns_through_u
        else ""
    )
    cand_keys: list[str] = []
    for raw_k in (
        session_id,
        session_key,
        boot_key,
        full_key,
        run.session_key if run is not None else "",
        run.client_session_id if run is not None else "",
        run.boot_key if run is not None else "",
        run.full_key if run is not None else "",
    ):
        k_s = str(raw_k or "").strip()
        if k_s and k_s not in cand_keys:
            cand_keys.append(k_s)
    if eff_msgs:
        c_sid, b_key, f_key = _m_ve_gemini_common_store._dsh_conversation_keys(
            eff_cred, eff_msgs
        )
        for k_s in (c_sid, b_key, f_key):
            if k_s and k_s not in cand_keys:
                cand_keys.append(k_s)

    def _cas_owns_provisional(cached_s: _RobinSessionState) -> bool:
        if cached_s.binding_state != "provisional":
            return False
        if eff_req_id:
            if cached_s.parent_request_id:
                if cached_s.parent_request_id != eff_req_id:
                    return False
                if eff_epoch > 0 and cached_s.owner_epoch > 0:
                    return cached_s.owner_epoch == eff_epoch
                return True
            return bool(eff_epoch > 0 and cached_s.owner_epoch == eff_epoch)
        if cached_s.parent_request_id:
            return False
        if eff_epoch > 0 and cached_s.owner_epoch > 0:
            if cached_s.owner_epoch != eff_epoch:
                return False
        if eff_conv_id and cached_s.conversation_id:
            if cached_s.conversation_id != eff_conv_id:
                return False
        return True

    if (
        run is not None
        and run.parent_conv_id
        and run.parent_req_id
        and run.parent_resp_id
    ):
        with _ROBIN_SESSION_STATE_LOCK:
            matched_cached: list[_RobinSessionState] = []
            for sk_cand in cand_keys:
                cached_s = _ROBIN_SESSION_STATE_CACHE.get(sk_cand)
                if cached_s is not None and all(
                    cached_s is not m for m in matched_cached
                ):
                    matched_cached.append(cached_s)
            for cached_s in matched_cached:
                if cached_s.binding_state == "provisional":
                    if not _cas_owns_provisional(cached_s):
                        return
                elif cached_s.binding_state == "committed":
                    if cached_s.parent_request_id not in (
                        "",
                        run.parent_req_id,
                        eff_req_id,
                    ):
                        return
                    if (
                        eff_epoch > 0
                        and cached_s.owner_epoch > 0
                        and cached_s.owner_epoch != eff_epoch
                    ):
                        return
            for sk_cand in cand_keys:
                row_chk = _m_ve_gemini_common_store.get_dsh_store().find_session(
                    session_key=sk_cand, principal_id=eff_cred
                )
                if row_chk is not None:
                    r_bind = str(row_chk.get("binding_state") or "")
                    r_req = str(row_chk.get("parent_req_id") or "")
                    r_ep = int(row_chk.get("owner_epoch") or 0)
                    if r_bind == "provisional":
                        if eff_req_id and r_req and r_req != eff_req_id:
                            return
                        if not eff_req_id and r_req:
                            return
                        if eff_epoch > 0 and r_ep > 0 and r_ep != eff_epoch:
                            return
                    elif r_bind == "committed":
                        if r_req not in (
                            "",
                            run.parent_req_id,
                            eff_req_id,
                        ):
                            return
                        if eff_epoch > 0 and r_ep > 0 and r_ep != eff_epoch:
                            return
            if not eff_resp_id and eff_req_id:
                for cached_s in matched_cached:
                    if (
                        cached_s.interrupted_req_id == eff_req_id
                        and cached_s.interrupted_resp_id
                    ):
                        eff_resp_id = cached_s.interrupted_resp_id
                        break
                    if (
                        cached_s.parent_request_id == eff_req_id
                        and cached_s.parent_response_id
                    ):
                        eff_resp_id = cached_s.parent_response_id
                        break
            if int_cnt <= 0 and eff_req_id:
                for cached_s in matched_cached:
                    if (
                        cached_s.interrupted_req_id == eff_req_id
                        and cached_s.interrupted_turn_count > 0
                        and cached_s.interrupted_turns_hash
                    ):
                        int_cnt = cached_s.interrupted_turn_count
                        int_hash = cached_s.interrupted_turns_hash
                        break
            has_int_cursor = bool(
                eff_req_id
                and eff_resp_id
                and eff_req_id != run.parent_req_id
                and int_cnt > 0
                and int_hash
            )
            if eff_msgs:
                t_idx = _m_ve_gemini_common_store._robin_trailing_user_start_index(
                    eff_msgs
                )
                prior_msgs = eff_msgs[:t_idx] if t_idx > 0 else eff_msgs
                allowed_reqs = [
                    r for r in (run.parent_req_id, eff_req_id) if str(r or "").strip()
                ]
                allowed_epochs = [eff_epoch] if eff_epoch > 0 else []
                _m_ve_gemini_robin_payload._robin_store_continuation(
                    session_id or run.client_session_id or run.session_key,
                    prior_msgs,
                    run.parent_conv_id,
                    run.parent_req_id,
                    run.parent_resp_id,
                    credential_id=credential_id or run.principal_id,
                    connected_folders=run.tool_ledger.connected_folders,
                    binding_state="committed",
                    parent_conv_id=run.parent_conv_id,
                    conv_base_msg_idx=run.conv_base_msg_idx,
                    context_tokens=run.base_context_tokens,
                    expected_request_ids=allowed_reqs,
                    expected_owner_epochs=allowed_epochs,
                    interrupted_req_id=eff_req_id if has_int_cursor else "",
                    interrupted_resp_id=eff_resp_id if has_int_cursor else "",
                    interrupted_turn_count=int_cnt if has_int_cursor else 0,
                    interrupted_turns_hash=int_hash if has_int_cursor else "",
                )
            for sk_cand in cand_keys:
                cached_s = _ROBIN_SESSION_STATE_CACHE.get(sk_cand)
                if cached_s is not None and (
                    _cas_owns_provisional(cached_s)
                    or cached_s.parent_request_id == run.parent_req_id
                ):
                    cached_s.conversation_id = run.parent_conv_id
                    cached_s.parent_request_id = run.parent_req_id
                    cached_s.parent_response_id = run.parent_resp_id
                    cached_s.binding_state = "committed"
                    if has_int_cursor:
                        cached_s.interrupted_req_id = eff_req_id
                        cached_s.interrupted_resp_id = eff_resp_id
                        cached_s.interrupted_turn_count = int_cnt
                        cached_s.interrupted_turns_hash = int_hash
        return

    with _ROBIN_SESSION_STATE_LOCK:
        if not eff_resp_id and eff_req_id:
            for sk_cand in cand_keys:
                cached_s = _ROBIN_SESSION_STATE_CACHE.get(sk_cand)
                if cached_s is None:
                    continue
                if (
                    cached_s.parent_request_id == eff_req_id
                    and cached_s.parent_response_id
                    and (
                        eff_epoch <= 0
                        or cached_s.owner_epoch <= 0
                        or cached_s.owner_epoch == eff_epoch
                    )
                ):
                    eff_resp_id = cached_s.parent_response_id
                    break
        if eff_conv_id and eff_req_id and eff_resp_id and int_cnt > 0 and int_hash:
            # Turn 1 already created a complete `(c_1, r_1, rc_1)` turn on the Robin server
            # before being interrupted/aborted: preserve `(c_1, r_1, rc_1)` so Turn 2 can
            # chain directly onto Turn 1 instead of losing Turn 1's context.
            for sk_cand in cand_keys:
                cached_s = _ROBIN_SESSION_STATE_CACHE.get(sk_cand)
                if cached_s is not None and eff_epoch > 0 and cached_s.owner_epoch > 0:
                    if cached_s.owner_epoch != eff_epoch:
                        return
                row_chk1 = _m_ve_gemini_common_store.get_dsh_store().find_session(
                    session_key=sk_cand, principal_id=eff_cred
                )
                if row_chk1 is not None:
                    r_ep1 = int(row_chk1.get("owner_epoch") or 0)
                    if eff_epoch > 0 and r_ep1 > 0 and r_ep1 != eff_epoch:
                        return
            prim_sk = (
                session_key
                or boot_key
                or session_id
                or (
                    (run.session_key or run.boot_key or run.client_session_id)
                    if run is not None
                    else ""
                )
            )
            if eff_msgs:
                allowed_reqs1 = [eff_req_id]
                allowed_epochs1 = [eff_epoch] if eff_epoch > 0 else None
                _m_ve_gemini_robin_payload._robin_store_continuation(
                    prim_sk,
                    eff_msgs,
                    eff_conv_id,
                    eff_req_id,
                    eff_resp_id,
                    credential_id=eff_cred,
                    connected_folders=(
                        run.tool_ledger.connected_folders if run is not None else None
                    ),
                    binding_state="committed",
                    conv_base_msg_idx=run.conv_base_msg_idx if run is not None else 0,
                    context_tokens=run.base_context_tokens if run is not None else 0,
                    expected_request_ids=(
                        allowed_reqs1 if allowed_epochs1 is not None else None
                    ),
                    expected_owner_epochs=allowed_epochs1,
                    interrupted_req_id=eff_req_id,
                    interrupted_resp_id=eff_resp_id,
                    interrupted_turn_count=int_cnt,
                    interrupted_turns_hash=int_hash,
                )
                return
            if prim_sk:
                t1_state = _ROBIN_SESSION_STATE_CACHE.get(prim_sk)
                if t1_state is None:
                    t1_state = _RobinSessionState(
                        session_key=prim_sk,
                        client_session_id=session_id or prim_sk,
                        principal_id=eff_cred,
                        boot_key=boot_key
                        or (prim_sk if prim_sk.startswith("boot_") else ""),
                        full_key=full_key,
                        conversation_id=eff_conv_id,
                        parent_request_id=eff_req_id,
                        parent_response_id=eff_resp_id,
                        binding_state="committed",
                        synced_turn_count=int_cnt,
                        synced_turns_hash=int_hash,
                        interrupted_req_id=eff_req_id,
                        interrupted_resp_id=eff_resp_id,
                        interrupted_turn_count=int_cnt,
                        interrupted_turns_hash=int_hash,
                    )
                else:
                    t1_state.conversation_id = eff_conv_id
                    t1_state.parent_request_id = eff_req_id
                    t1_state.parent_response_id = eff_resp_id
                    t1_state.binding_state = "committed"
                    t1_state.synced_turn_count = int_cnt
                    t1_state.synced_turns_hash = int_hash
                    t1_state.interrupted_req_id = eff_req_id
                    t1_state.interrupted_resp_id = eff_resp_id
                    t1_state.interrupted_turn_count = int_cnt
                    t1_state.interrupted_turns_hash = int_hash
                    t1_state.updated_at = time.time()
                _m_ve_gemini_robin_payload._robin_bind_session_in_cache(t1_state)
                _m_ve_gemini_common_store.get_dsh_store().upsert_session(
                    session_key=t1_state.session_key,
                    client_session_id=t1_state.client_session_id,
                    principal_id=t1_state.principal_id,
                    boot_key=t1_state.boot_key,
                    full_key=t1_state.full_key,
                    conversation_id=t1_state.conversation_id,
                    parent_req_id=t1_state.parent_request_id,
                    parent_resp_id=t1_state.parent_response_id,
                    title=t1_state.title,
                    dsh_sandbox_mode=t1_state.dsh_sandbox_mode,
                    dsh_approval_policy=t1_state.dsh_approval_policy,
                    connected_folders=t1_state.connected_folders,
                    active_run_id=t1_state.active_run_id,
                    owner_epoch=t1_state.owner_epoch,
                    binding_state=t1_state.binding_state,
                    synced_turn_count=t1_state.synced_turn_count,
                    synced_turns_hash=t1_state.synced_turns_hash,
                    interrupted_req_id=t1_state.interrupted_req_id,
                    interrupted_resp_id=t1_state.interrupted_resp_id,
                    interrupted_turn_count=t1_state.interrupted_turn_count,
                    interrupted_turns_hash=t1_state.interrupted_turns_hash,
                    conv_base_msg_idx=t1_state.conv_base_msg_idx,
                    context_tokens=t1_state.context_tokens,
                    compacted=t1_state.compacted,
                )
                return
        for cache_k, cached_s in list(_ROBIN_SESSION_STATE_CACHE.items()):
            if cached_s is None:
                continue
            is_key_or_id_match = (
                cache_k in cand_keys
                or cached_s.session_key in cand_keys
                or cached_s.boot_key in cand_keys
                or cached_s.full_key in cand_keys
                or cached_s.client_session_id in cand_keys
                or bool(eff_req_id and cached_s.parent_request_id == eff_req_id)
                or bool(
                    eff_conv_id
                    and not eff_req_id
                    and cached_s.conversation_id == eff_conv_id
                )
            )
            if not is_key_or_id_match:
                continue
            if _cas_owns_provisional(cached_s):
                _ROBIN_SESSION_STATE_CACHE.pop(cache_k, None)
                for sk_extra in (
                    cached_s.session_key,
                    cached_s.boot_key,
                    cached_s.full_key,
                    cached_s.client_session_id,
                ):
                    if sk_extra and sk_extra not in cand_keys:
                        cand_keys.append(sk_extra)
        _m_ve_gemini_common_store.get_dsh_store().delete_provisional_session(
            *cand_keys,
            request_id=eff_req_id,
            conversation_id=eff_conv_id,
            owner_epoch=eff_epoch,
        )


_ROBIN_DEFERRED_ABORT_CALLBACKS: list[Any] = []


async def _robin_flush_deferred_aborts() -> None:
    """Execute any deferred `_abort_and_close` callbacks queued from synchronous callers."""
    while _ROBIN_DEFERRED_ABORT_CALLBACKS:
        cb = _ROBIN_DEFERRED_ABORT_CALLBACKS.pop(0)
        try:
            await cb()
        except Exception:
            pass


def _robin_snapshot_inflight_tasks(tasks: set[object]) -> list[object]:
    """Take an atomic snapshot of `_ert_inflight_tasks` safe against cross-thread mutation."""
    return list(tasks.copy())


def _robin_cancel_task_safely(
    task: object,
    *,
    cur_task: asyncio.Task[object] | None = None,
    track_set: set[object] | None = None,
) -> asyncio.Task[object] | None:
    """Cancel an asyncio.Task safely across threads and closed/closing loops."""
    if not isinstance(task, asyncio.Task) or task.done():
        return None
    try:
        task_loop = task.get_loop()
    except RuntimeError:
        return None
    if task_loop.is_closed():
        return None
    try:
        running_loop: asyncio.AbstractEventLoop | None = asyncio.get_running_loop()
    except RuntimeError:
        running_loop = None
    if running_loop is task_loop or not task_loop.is_running():
        try:
            if task is not cur_task:
                task.cancel()
            if track_set is not None:
                task.add_done_callback(track_set.discard)
                track_set.add(task)
        except RuntimeError:
            if track_set is not None:
                track_set.discard(task)
            return None
        return task

    def _cancel_on_loop() -> None:
        if not task.done():
            task.cancel()
        if track_set is not None and not task.done():
            task.add_done_callback(track_set.discard)
            track_set.add(task)

    try:
        task_loop.call_soon_threadsafe(_cancel_on_loop)
    except RuntimeError:
        return None
    return task


def _robin_release_parked_stream_sync(
    item: RobinRunActorProtocol | None,
    *,
    abort_remote: bool = False,
    restore_parent_continuation: bool = False,
    interrupted_turn_anchors: Sequence[tuple[str, str]] | None = None,
) -> None:
    if item is None:
        return
    # A released actor can no longer answer public MCP requests for its Relay calls.
    item._relay_cancel_pending("cancelled because the run was released")
    _m_ve_gemini_robin_relay_client._relay_clear_active_run(item.run)
    _robin_unregister_active_run(item.run.run_id, record_ended=True)
    item.pending_tool_calls.clear()
    item.decoder.pending_tool_calls.clear()
    item.run.pending_chained_followup_texts.clear()
    item.run.pending_chained_followup_attachments.clear()
    item.run.pending_chained_pre_user_messages.clear()
    item.run.pending_chained_prompt_context = ""
    conv_id_abort = (
        item.run.conversation_id
        or item.decoder.conversation_id
        or item.conversation_id
        or item.run.parent_conv_id
    )
    req_id_abort = item.run.request_id or item.decoder.request_id or item.request_id
    resp_id_abort = item.run.response_id or item.decoder.response_id or item.response_id
    if restore_parent_continuation:
        _robin_rollback_uncommitted_run_continuation(
            item.run,
            session_id=item.session_id,
            session_key=item.session_key,
            boot_key=item.boot_key,
            full_key=item.full_key,
            credential_id=item.credential_id,
            messages=item.run.initial_messages,
            req_id_hint=req_id_abort,
            resp_id_hint=resp_id_abort,
            conv_id_hint=conv_id_abort,
            owner_epoch_hint=item.run.provisional_owner_epoch,
            interrupted_turn_anchors=interrupted_turn_anchors,
        )
    should_abort_remote = bool(
        abort_remote
        and item.run.execution_state != "TERMINAL"
        and not item.decoder.is_completed
        and not getattr(item.decoder, "ert_session_complete", False)
        and not item.run.superseded_by_steer
        and not item.run.steer_pending
    )
    if should_abort_remote:
        item.run.cancellation_state = "REQUESTED"
        item.run.outcome_state = "CANCELLED"
        item.run.execution_state = "TERMINAL"
        item.run.attachment_state = "CLOSED"
        _m_ve_gemini_common_store.get_dsh_store().save_run(item.run)
    cancelled_inflight = item.mark_ert_closing()
    recovery_ev = item.recovery_event
    if recovery_ev is not None:
        try:
            recovery_ev.set()
        except Exception:
            pass
    inflight_tasks: list[object] = _robin_snapshot_inflight_tasks(
        item._ert_inflight_tasks
    )
    if cancelled_inflight is not None and all(
        cancelled_inflight is not t for t in inflight_tasks
    ):
        inflight_tasks.append(cancelled_inflight)
    try:
        cur_t = asyncio.current_task()
    except RuntimeError:
        cur_t = None
    for inf_t in inflight_tasks:
        if inf_t is cancelled_inflight:
            continue
        _robin_cancel_task_safely(inf_t, cur_task=cur_t)
    for t in (item.pq_pump_task, item.ert_pump_task, item.presence_task):
        _robin_cancel_task_safely(t, cur_task=cur_t)
    for r in (item.ert_response, item.response):
        if r is not None:
            _m_ve_gemini_robin_h2_mux.close_robin_response_sync(r)
    can_abort_remote = bool(
        should_abort_remote and conv_id_abort and req_id_abort and item.access_token
    )
    need_close_session = bool(
        item.http_session is not None and not item.http_session.closed
    )
    has_pending_async_cleanup = bool(
        cancelled_inflight is not None
        or any(
            t is not None and isinstance(t, asyncio.Task) and not t.done()
            for t in (
                item.pq_pump_task,
                item.ert_pump_task,
                item.presence_task,
                *inflight_tasks,
            )
        )
        or item.ert_response is not None
    )
    if can_abort_remote or need_close_session or has_pending_async_cleanup:

        async def _abort_and_close(
            _actor: RobinRunActorProtocol = item,
        ) -> None:
            try:
                if can_abort_remote:
                    abort_session = (
                        _actor.http_session
                        if (
                            _actor.http_session is not None
                            and not _actor.http_session.closed
                        )
                        else None
                    )
                    await (
                        _m_ve_gemini_robin_turn_reconcile._robin_send_abort_generation(
                            abort_session,
                            _actor.access_token,
                            conv_id_abort,
                            req_id_abort,
                            device_id=_actor.device_id,
                            server_token=_actor.server_token,
                            run=_actor.run,
                        )
                    )
                    _m_ve_gemini_common_store.get_dsh_store().save_run(_actor.run)
            except Exception:
                pass
            finally:
                cur_t = asyncio.current_task()
                aclose_fn = getattr(_actor, "aclose_ert_resources", None)
                if callable(aclose_fn):
                    try:
                        import inspect as _inspect_mod

                        res = aclose_fn()
                        if _inspect_mod.isawaitable(res):
                            await res
                    except Exception:
                        pass
                else:
                    pending_ert: list[asyncio.Task[object]] = []
                    seen_ert_ids: set[int] = set()
                    for t in (
                        cancelled_inflight,
                        *_robin_snapshot_inflight_tasks(_actor._ert_inflight_tasks),
                        _actor.ert_pump_task,
                        _actor.presence_task,
                    ):
                        if (
                            t is not None
                            and isinstance(t, asyncio.Task)
                            and not t.done()
                            and t is not cur_t
                            and id(t) not in seen_ert_ids
                        ):
                            seen_ert_ids.add(id(t))
                            pending_ert.append(t)
                    for pt in pending_ert:
                        _robin_cancel_task_safely(pt, cur_task=cur_t)
                    if pending_ert:
                        try:
                            await asyncio.wait_for(
                                asyncio.gather(*pending_ert, return_exceptions=True),
                                timeout=_m_ve_core_config._ROBIN_CLEANUP_STEP_TIMEOUT_S,
                            )
                        except Exception:
                            pass
                if (
                    cancelled_inflight is not None
                    and not cancelled_inflight.done()
                    and cancelled_inflight is not cur_t
                ):
                    _robin_cancel_task_safely(cancelled_inflight, cur_task=cur_t)
                    try:
                        await asyncio.wait_for(
                            asyncio.gather(cancelled_inflight, return_exceptions=True),
                            timeout=_m_ve_core_config._ROBIN_CLEANUP_STEP_TIMEOUT_S,
                        )
                    except Exception:
                        pass
                pq_t = _actor.pq_pump_task
                if (
                    pq_t is not None
                    and isinstance(pq_t, asyncio.Task)
                    and not pq_t.done()
                    and pq_t is not cur_t
                ):
                    _robin_cancel_task_safely(pq_t, cur_task=cur_t)
                    try:
                        await asyncio.wait_for(
                            asyncio.gather(pq_t, return_exceptions=True),
                            timeout=_m_ve_core_config._ROBIN_CLEANUP_STEP_TIMEOUT_S,
                        )
                    except Exception:
                        pass
                recovery_ev_post = _actor.recovery_event
                if recovery_ev_post is not None:
                    try:
                        recovery_ev_post.set()
                    except Exception:
                        pass
                    await asyncio.sleep(0)
                if _actor.http_session is not None and not _actor.http_session.closed:
                    await _close_aiohttp_session_shielded(_actor.http_session)

        try:
            loop = asyncio.get_running_loop()
            close_task = loop.create_task(_abort_and_close())
            _ROBIN_BG_TASKS.add(close_task)
            close_task.add_done_callback(_ROBIN_BG_TASKS.discard)
        except RuntimeError:
            _ROBIN_DEFERRED_ABORT_CALLBACKS.append(_abort_and_close)


async def _robin_shutdown_close_all_async() -> None:
    """Close all parked Robin actors, deferred aborts, background tasks, and HTTP/2 muxes on server shutdown."""
    cur_task = asyncio.current_task()
    with _ROBIN_PARKED_STREAMS_LOCK:
        parked_actors = _ROBIN_PARKED_STREAMS.unique_actors()
        _ROBIN_PARKED_STREAMS.clear()
    cancelled = False
    for actor in parked_actors:
        try:
            actor._relay_cancel_pending("cancelled because the server is shutting down")
        except Exception:
            pass
        _m_ve_gemini_robin_relay_client._relay_clear_active_run(actor.run)
        _robin_unregister_active_run(actor.run.run_id, record_ended=True)
        cancelled_inflight: asyncio.Task[object] | None = None
        try:
            cancelled_inflight = actor.mark_ert_closing()
        except Exception:
            pass
        cancelled_tasks: list[asyncio.Task[object]] = []
        seen_task_ids_actor: set[int] = set()
        for t in (
            actor.pq_pump_task,
            actor.ert_pump_task,
            actor.presence_task,
            cancelled_inflight,
            *list(actor._ert_inflight_tasks),
        ):
            if (
                t is not None
                and isinstance(t, asyncio.Task)
                and not t.done()
                and t is not cur_task
                and id(t) not in seen_task_ids_actor
            ):
                seen_task_ids_actor.add(id(t))
                t.cancel()
                cancelled_tasks.append(t)
        if cancelled_tasks:
            try:
                await asyncio.wait_for(
                    asyncio.gather(*cancelled_tasks, return_exceptions=True),
                    timeout=_m_ve_core_config._ROBIN_PUMP_CANCEL_TIMEOUT_S,
                )
            except asyncio.CancelledError:
                cancelled = True
            except Exception:
                pass
        for r in (actor.ert_response, actor.response):
            if r is not None:
                try:
                    await _m_ve_gemini_robin_h2_mux.aclose_robin_response(
                        r,
                        reset=True,
                        timeout_s=_m_ve_core_config._ROBIN_TRANSPORT_CLOSE_TIMEOUT_S,
                    )
                except asyncio.CancelledError:
                    cancelled = True
        try:
            await _close_aiohttp_session_shielded(actor.http_session)
        except asyncio.CancelledError:
            cancelled = True
    try:
        await _ROBIN_USAGE_GUARD.aclose()
    except asyncio.CancelledError:
        cancelled = True
    try:
        await _robin_flush_deferred_aborts()
    except asyncio.CancelledError:
        cancelled = True

    # Stage 1: bounded graceful wait for in-flight cleanup, release, and abort tasks
    stage1_tasks: list[asyncio.Task[None]] = []
    seen_task_ids: set[int] = set()
    for t in (
        *list(_ROBIN_BG_TASKS),
        *list(_m_ve_gemini_robin_h2_mux._RobinHTTP2Mux._LIVE_RELEASE_TASKS),
    ):
        if not t.done() and t is not cur_task and id(t) not in seen_task_ids:
            seen_task_ids.add(id(t))
            stage1_tasks.append(t)
    if stage1_tasks:
        try:
            await asyncio.wait_for(
                asyncio.gather(*stage1_tasks, return_exceptions=True),
                timeout=_m_ve_core_config._ROBIN_SHUTDOWN_STAGE1_TIMEOUT_S,
            )
        except asyncio.CancelledError:
            cancelled = True
        except Exception:
            pass

    # Stage 2: close all live (ACTIVE & DRAINING) muxes asynchronously, then resample & cancel remaining tasks
    try:
        await _m_ve_gemini_robin_h2_mux._RobinHTTP2Mux.aclose_all_live()
    except asyncio.CancelledError:
        cancelled = True
    stage2_tasks: list[asyncio.Task[None]] = []
    seen_task_ids.clear()
    for t in (
        *list(_ROBIN_BG_TASKS),
        *list(_m_ve_gemini_robin_h2_mux._ROBIN_HTTP2_READER_TASKS),
        *list(_m_ve_gemini_robin_h2_mux._RobinHTTP2Mux._LIVE_RELEASE_TASKS),
    ):
        if not t.done() and t is not cur_task and id(t) not in seen_task_ids:
            seen_task_ids.add(id(t))
            stage2_tasks.append(t)
    for t in stage2_tasks:
        t.cancel()
    if stage2_tasks:
        try:
            await asyncio.wait_for(
                asyncio.gather(*stage2_tasks, return_exceptions=True),
                timeout=_m_ve_core_config._ROBIN_PUMP_CANCEL_TIMEOUT_S,
            )
        except asyncio.CancelledError:
            cancelled = True
        except Exception:
            pass

    # Stage 3: final sweep for any mux created during stages 1-2 and clear tracking sets
    try:
        await _m_ve_gemini_robin_h2_mux._RobinHTTP2Mux.aclose_all_live()
    except asyncio.CancelledError:
        cancelled = True
    try:
        await asyncio.sleep(0)
    except asyncio.CancelledError:
        cancelled = True
    _ROBIN_BG_TASKS.clear()
    _m_ve_gemini_robin_h2_mux._ROBIN_HTTP2_READER_TASKS.clear()
    _m_ve_gemini_robin_h2_mux._RobinHTTP2Mux._LIVE_RELEASE_TASKS.clear()
    if cancelled:
        raise asyncio.CancelledError()


@dataclass
class _RobinAttemptContext(Generic[_RobinActorT]):
    """Explicit per-turn attempt context owning actor, decoder, run, identity, provisional cursor, and cleanup state."""

    attempt_index: int
    actor: _RobinActorT
    decoder: "_m_ve_gemini_robin_stream_decoder._RobinStreamDecoder"
    run: _RobinRunState
    session_id: str
    session_key: str = ""
    boot_key: str = ""
    full_key: str = ""
    messages: list[Any] = field(default_factory=list)
    prompt_context: str = ""
    is_auxiliary_req: bool = False
    is_compaction_req: bool = False
    flush_cached_actor_only: bool = False
    leading_sep_chunk: dict[str, Any] | None = None
    prior_flushed_answer: str = ""
    prior_committed_snapshot: dict[str, Any] | None = None
    snapshot_req_id: str = ""
    snapshot_owner_epoch: int = 0
    needs_snapshot_restore: bool = False
    pending_next_pre_run: _RobinRunState | None = None
    provisional_stored: bool = False
    provisional_resp_stored: bool = False
    provisional_req_id: str = ""
    provisional_conv_id: str = ""
    provisional_owner_epoch: int = 0
    normal_completion_or_handoff: bool = False
    handed_off_to_parked: bool = False
    incomplete_remote_turn: bool = False
    upstream_failed: bool = False
    upstream_error_msg: str = ""
    upstream_fault_kind: str = ""
    upstream_error_code: str = ""
    pre_identity_timed_out: bool = False
    client_disconnected: bool = False
    cancel_trigger: str = ""
    actor_closed: bool = False
    delivered_tool_ids: set[str] = field(default_factory=set)
    sse_tool_index_by_id: dict[str, int] = field(default_factory=dict)
    pending_pre_id_chunks: list[dict[str, Any]] = field(default_factory=list)
    action_card_retry_count: int = 0
    cleanup_done: bool = False
    cleanup_task: asyncio.Task[None] | None = None
    unhandled_exc_summary: str = ""
    steer_done_event: asyncio.Event | None = None
    steer_drain_task: asyncio.Task[None] | None = None
    superseded_actor: RobinRunActorProtocol | None = None
    superseded_conv_id: str = ""


def _robin_rollback_attempt_continuation(
    attempt: _RobinAttemptContext,
    *,
    session_id: str = "",
    session_key: str = "",
    boot_key: str = "",
    full_key: str = "",
    credential_id: str = "",
    messages: Sequence[Any] | None = None,
    mid_turn_compacted: bool = False,
) -> bool:
    """Atomically CAS-restore `attempt.prior_committed_snapshot` or CAS-rollback `attempt`'s uncommitted `provisional` cursor."""
    if (
        attempt.is_auxiliary_req
        or mid_turn_compacted
        or attempt.run.mid_turn_compacted
        or attempt.run.superseded_by_steer
        or attempt.run.steer_pending
    ):
        return False
    if attempt.prior_committed_snapshot is not None:
        if not attempt.needs_snapshot_restore:
            return False
        attempt.needs_snapshot_restore = False
        snap_dict = dict(attempt.prior_committed_snapshot)
        snap_req = str(
            attempt.snapshot_req_id or snap_dict.get("request_id") or ""
        ).strip()
        att_req = str(
            attempt.provisional_req_id
            or attempt.run.request_id
            or attempt.decoder.request_id
            or attempt.actor.request_id
            or ""
        ).strip()
        att_resp = str(
            attempt.run.response_id
            or attempt.decoder.response_id
            or attempt.actor.response_id
            or ""
        ).strip()
        eff_att_msgs = list(
            messages if messages is not None else (attempt.messages or ())
        )
        _, _, att_through_u = (
            _robin_extract_turn_anchors(eff_att_msgs) if eff_att_msgs else ([], [], [])
        )
        att_int_cnt = len(att_through_u)
        att_int_hash = (
            _m_ve_gemini_common_store._robin_compute_turns_hash(att_through_u)
            if att_through_u
            else ""
        )
        has_att_int_cursor = bool(
            att_req
            and att_resp
            and att_req != snap_req
            and att_int_cnt > 0
            and att_int_hash
        )
        allowed_reqs: list[str] = []
        for r_cand in (snap_req, att_req):
            if r_cand and r_cand not in allowed_reqs:
                allowed_reqs.append(r_cand)
        snap_ep = int(attempt.snapshot_owner_epoch or 0)
        prov_ep = int(
            attempt.provisional_owner_epoch or attempt.run.provisional_owner_epoch or 0
        )
        allowed_epochs: list[int] = []
        for ep_cand in (snap_ep, prov_ep):
            if ep_cand > 0 and ep_cand not in allowed_epochs:
                allowed_epochs.append(ep_cand)
        allowed_pairs: list[tuple[str, int]] = []
        if snap_req and snap_ep > 0:
            allowed_pairs.append((snap_req, snap_ep))
        if snap_req and prov_ep > 0 and (snap_req, prov_ep) not in allowed_pairs:
            allowed_pairs.append((snap_req, prov_ep))
        if att_req and prov_ep > 0 and (att_req, prov_ep) not in allowed_pairs:
            allowed_pairs.append((att_req, prov_ep))
        restored = _m_ve_gemini_robin_payload._robin_store_continuation(
            **snap_dict,
            expected_request_ids=allowed_reqs,
            expected_owner_epochs=allowed_epochs,
            expected_owner_pairs=allowed_pairs if allowed_pairs else None,
            interrupted_req_id=att_req if has_att_int_cursor else "",
            interrupted_resp_id=att_resp if has_att_int_cursor else "",
            interrupted_turn_count=att_int_cnt if has_att_int_cursor else 0,
            interrupted_turns_hash=att_int_hash if has_att_int_cursor else "",
        )
        return restored is not None
    if not attempt.normal_completion_or_handoff and (
        attempt.provisional_stored
        or bool(
            (
                attempt.provisional_req_id
                or attempt.run.request_id
                or attempt.decoder.request_id
                or attempt.actor.request_id
            )
            and (
                attempt.run.response_id
                or attempt.decoder.response_id
                or attempt.actor.response_id
            )
        )
    ):
        attempt.provisional_stored = False
        _robin_rollback_uncommitted_run_continuation(
            attempt.run,
            session_id=session_id or attempt.session_id,
            session_key=session_key or attempt.session_key,
            boot_key=boot_key or attempt.boot_key,
            full_key=full_key or attempt.full_key,
            credential_id=credential_id or attempt.actor.credential_id,
            messages=messages if messages is not None else attempt.messages,
            req_id_hint=(
                attempt.provisional_req_id
                or attempt.decoder.request_id
                or attempt.actor.request_id
            ),
            resp_id_hint=(
                attempt.run.response_id
                or attempt.decoder.response_id
                or attempt.actor.response_id
            ),
            conv_id_hint=(
                attempt.provisional_conv_id
                or attempt.decoder.conversation_id
                or attempt.actor.conversation_id
            ),
            owner_epoch_hint=attempt.provisional_owner_epoch,
        )
        return True
    return False


async def _robin_ensure_attempt_remote_identity(
    attempt: _RobinAttemptContext, *, wait_seconds: float | None = None
) -> tuple[str, str]:
    """Ensure `(conversation_id, request_id)` are resolved for `attempt` before sending `AbortGeneration`."""
    if wait_seconds is None:
        wait_seconds = _m_ve_core_config._ROBIN_ABORT_IDENTITY_WAIT_TIMEOUT_S
    att_run = attempt.run
    att_dec = attempt.decoder
    att_actor = attempt.actor
    if not att_run.conversation_id and att_run.parent_conv_id:
        att_run.conversation_id = att_run.parent_conv_id
    if not att_dec.conversation_id and att_run.conversation_id:
        att_dec.conversation_id = att_run.conversation_id
    if not att_actor.conversation_id and att_run.conversation_id:
        att_actor.conversation_id = att_run.conversation_id

    def _sync_ids() -> tuple[str, str]:
        cid = (
            att_run.conversation_id
            or att_dec.conversation_id
            or att_actor.conversation_id
            or att_run.parent_conv_id
        )
        rid = att_run.request_id or att_dec.request_id or att_actor.request_id
        if cid:
            att_run.conversation_id = cid
            att_dec.conversation_id = cid
            att_actor.conversation_id = cid
        if rid:
            att_run.request_id = rid
            att_dec.request_id = rid
            att_actor.request_id = rid
        return cid, rid

    conv_id, req_id = _sync_ids()
    if conv_id and req_id:
        return conv_id, req_id

    # 1. Scan any `("pq", raw_bytes)` already queued in `mux_queue`
    import zlib as _zlib_mod

    scan_buf = bytearray()
    retained_items: list[tuple[str, object]] = []
    try:
        while not att_actor.mux_queue.empty():
            try:
                q_k, q_v = att_actor.mux_queue.get_nowait()
            except asyncio.QueueEmpty:
                break
            retained_items.append((q_k, q_v))
            if q_k == "pq_rollover":
                scan_buf.clear()
            elif q_k == "pq" and isinstance(q_v, (bytes, bytearray)):
                scan_buf.extend(q_v)
                try:
                    scan_frames = (
                        _m_ve_gemini_common_protobuf._robin_unpack_grpc_frames(scan_buf)
                    )
                except (_zlib_mod.error, EOFError, OSError):
                    scan_buf.clear()
                    continue
                for fr in scan_frames:
                    parsed = _m_ve_gemini_robin_projectors._robin_parse_process_query_response(
                        fr
                    )
                    if parsed.get("conversation_id"):
                        att_run.conversation_id = str(parsed["conversation_id"])
                    if parsed.get("request_id"):
                        att_run.request_id = str(parsed["request_id"])
                    if parsed.get("response_id"):
                        att_run.response_id = str(parsed["response_id"])
    finally:
        for r_it in retained_items:
            att_actor.mux_queue.put_nowait(r_it)

    conv_id, req_id = _sync_ids()
    if conv_id and req_id:
        if att_run.identity_ready_event is not None:
            att_run.identity_ready_event.set()
        return conv_id, req_id

    # 2. Ensure `_pq_driver_loop` is running and wait for it to read the initial identity frame
    if not attempt.flush_cached_actor_only:
        att_actor.start_pq_driver()
    if att_run.identity_ready_event is not None:
        iter_cls_name = type(att_actor.iterator).__name__
        eff_wait = 0.02 if iter_cls_name == "_NeverEndingIter" else wait_seconds
        try:
            await asyncio.wait_for(
                att_run.identity_ready_event.wait(), timeout=eff_wait
            )
        except Exception:
            pass
    return _sync_ids()


_ve_register_port_hook(
    "robin_parked_streams_snapshot", lambda: list(_ROBIN_PARKED_STREAMS.values())
)

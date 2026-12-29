"""Pure state machine for Robin run actor transitions, budgets, and step commits.

This module is strictly side-effect free: its transitive import closure MUST NOT
contain any network, Relay, or SQLite Store I/O modules.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

from ve.core.ports import Clock, IdGenerator


@dataclass(frozen=True)
class RobinActorBudgetPolicy:
    """Pure timeout and budget derivation parameters for a Robin run actor."""

    pq_recovery_budget_default: float | None = None
    waiting_tools_probe_interval_default: float | None = None
    waiting_tools_total_budget_default: float | None = None
    non_watchdog_idle_cap_default: float | None = None
    reconcile_timeout_default: float | None = None
    pq_resume_timeout_default: float | None = None
    ert_io_timeout_default: float | None = None

    @staticmethod
    def _resolve_budget_value(
        name: str,
        override: float | None,
        instance_default: float | None,
        fallback: float | None,
    ) -> float:
        if override is not None:
            return float(override)
        if instance_default is not None:
            return float(instance_default)
        if fallback is not None:
            return float(fallback)
        raise ValueError(f"RobinActorBudgetPolicy.{name} requires a configured value")

    def effective_pq_recovery_budget(
        self, override: float | None = None, *, fallback: float | None = None
    ) -> float:
        val = self._resolve_budget_value(
            "pq_recovery_budget_default",
            override,
            self.pq_recovery_budget_default,
            fallback,
        )
        return max(0.05, val)

    def effective_waiting_tools_probe_interval(
        self, override: float | None = None, *, fallback: float | None = None
    ) -> float:
        val = self._resolve_budget_value(
            "waiting_tools_probe_interval_default",
            override,
            self.waiting_tools_probe_interval_default,
            fallback,
        )
        return max(0.01, val)

    def effective_waiting_tools_total_budget(
        self, override: float | None = None, *, fallback: float | None = None
    ) -> float:
        val = self._resolve_budget_value(
            "waiting_tools_total_budget_default",
            override,
            self.waiting_tools_total_budget_default,
            fallback,
        )
        if val <= 0.0:
            return 0.0
        return max(0.02, val)

    def effective_non_watchdog_idle_cap(
        self, override: float | None = None, *, fallback: float | None = None
    ) -> float:
        val = self._resolve_budget_value(
            "non_watchdog_idle_cap_default",
            override,
            self.non_watchdog_idle_cap_default,
            fallback,
        )
        return max(0.02, val)

    def effective_reconcile_timeout(
        self, override: float | None = None, *, fallback: float | None = None
    ) -> float:
        val = self._resolve_budget_value(
            "reconcile_timeout_default",
            override,
            self.reconcile_timeout_default,
            fallback,
        )
        return max(0.02, val)

    def effective_pq_resume_timeout(
        self, override: float | None = None, *, fallback: float | None = None
    ) -> float:
        val = self._resolve_budget_value(
            "pq_resume_timeout_default",
            override,
            self.pq_resume_timeout_default,
            fallback,
        )
        return max(0.02, val)

    def effective_ert_io_timeout(
        self, override: float | None = None, *, fallback: float | None = None
    ) -> float:
        val = self._resolve_budget_value(
            "ert_io_timeout_default",
            override,
            self.ert_io_timeout_default,
            fallback,
        )
        return max(0.02, val)


@dataclass
class RobinActorStepState:
    """Pure in-memory state snapshot for deterministic Robin actor transitions."""

    run_id: str
    execution_state: str = "SUBMITTING"
    cancellation_state: str = "NONE"
    pq_transport_state: str = "OPEN"
    ert_transport_state: str = "OPEN"
    robin_step_count: int = 0
    pending_tool_calls: set[str] = field(default_factory=set)
    retired_tool_calls: set[str] = field(default_factory=set)
    recovery_attempts: int = 0
    max_recovery_attempts: int = 0
    started_at_monotonic: float = 0.0
    last_progress_monotonic: float = 0.0
    step_events: list[str] = field(default_factory=list)


@dataclass(frozen=True)
class RobinActorTransition:
    """Pure decision result produced by state-machine transitions."""

    action: str
    accepted: bool
    reason: str = ""
    next_execution_state: str = ""
    step_committed: bool = False
    event_id: str = ""


def robin_sm_begin_run(
    run_id: str,
    *,
    clock: Clock | None = None,
    now_monotonic: float | None = None,
    max_recovery_attempts: int = 0,
) -> RobinActorStepState:
    """Create an initial pure state snapshot for a Robin run."""
    now = (
        float(now_monotonic)
        if now_monotonic is not None
        else (clock.monotonic() if clock is not None else 0.0)
    )
    return RobinActorStepState(
        run_id=run_id,
        execution_state="RUNNING",
        started_at_monotonic=now,
        last_progress_monotonic=now,
        max_recovery_attempts=max(0, int(max_recovery_attempts)),
    )


def robin_sm_register_pending_tool(
    state: RobinActorStepState,
    call_id: str,
    *,
    clock: Clock | None = None,
    now_monotonic: float | None = None,
) -> RobinActorTransition:
    """Register a newly dispatched tool call and move execution_state to WAITING_TOOLS."""
    cid = str(call_id or "").strip()
    if not cid:
        return RobinActorTransition(
            action="reject_empty_call_id",
            accepted=False,
            reason="empty_call_id",
            next_execution_state=state.execution_state,
        )
    if state.execution_state == "TERMINAL":
        return RobinActorTransition(
            action="reject_terminal_state",
            accepted=False,
            reason="run_already_terminal",
            next_execution_state="TERMINAL",
        )
    if cid in state.retired_tool_calls:
        return RobinActorTransition(
            action="ignore_retired_call_id",
            accepted=False,
            reason="call_already_retired",
            next_execution_state=state.execution_state,
        )
    state.pending_tool_calls.add(cid)
    state.execution_state = "WAITING_TOOLS"
    now = (
        float(now_monotonic)
        if now_monotonic is not None
        else (clock.monotonic() if clock is not None else state.last_progress_monotonic)
    )
    state.last_progress_monotonic = now
    state.step_events.append(f"dispatch:{cid}")
    return RobinActorTransition(
        action="tool_registered",
        accepted=True,
        next_execution_state=state.execution_state,
    )


def robin_sm_retire_tool_and_commit_step(
    state: RobinActorStepState,
    call_id: str,
    *,
    clock: Clock | None = None,
    now_monotonic: float | None = None,
    id_generator: IdGenerator | None = None,
) -> RobinActorTransition:
    """Retire a completed tool call and atomically commit the step if pending set drains."""
    cid = str(call_id or "").strip()
    if not cid or cid not in state.pending_tool_calls:
        return RobinActorTransition(
            action="ignore_unknown_or_duplicate_retire",
            accepted=False,
            reason="not_pending",
            next_execution_state=state.execution_state,
        )
    state.pending_tool_calls.discard(cid)
    state.retired_tool_calls.add(cid)
    now = (
        float(now_monotonic)
        if now_monotonic is not None
        else (clock.monotonic() if clock is not None else state.last_progress_monotonic)
    )
    state.last_progress_monotonic = now
    drained = len(state.pending_tool_calls) == 0
    if drained:
        state.robin_step_count += 1
        if state.execution_state == "WAITING_TOOLS":
            state.execution_state = "RUNNING"
        state.step_events.append(f"commit_step:{state.robin_step_count}:{cid}")
    else:
        state.step_events.append(f"retire:{cid}")
    ev_id = id_generator() if id_generator is not None else ""
    return RobinActorTransition(
        action="step_committed" if drained else "tool_retired",
        accepted=True,
        next_execution_state=state.execution_state,
        step_committed=drained,
        event_id=ev_id,
    )


def robin_sm_request_pq_recovery(
    state: RobinActorStepState,
    *,
    reason: str = "",
    policy: RobinActorBudgetPolicy | None = None,
    budget_fallback: float | None = None,
    clock: Clock | None = None,
    now_monotonic: float | None = None,
) -> RobinActorTransition:
    """Decide whether PQ stream recovery is allowed under budget, attempts, and state invariants."""
    pol = policy or RobinActorBudgetPolicy()
    now = (
        float(now_monotonic)
        if now_monotonic is not None
        else (clock.monotonic() if clock is not None else state.last_progress_monotonic)
    )
    if state.execution_state == "TERMINAL" or state.cancellation_state in {
        "REQUESTED",
        "SENT",
        "CONFIRMED",
    }:
        return RobinActorTransition(
            action="deny_recovery",
            accepted=False,
            reason="terminal_or_cancelled",
            next_execution_state=state.execution_state,
        )
    elapsed = max(0.0, now - state.last_progress_monotonic)
    if elapsed > pol.effective_pq_recovery_budget(fallback=budget_fallback):
        state.execution_state = "TERMINAL"
        state.pq_transport_state = "FAILED"
        state.step_events.append("recovery_budget_exhausted")
        return RobinActorTransition(
            action="fail_budget_exhausted",
            accepted=False,
            reason="recovery_budget_exhausted",
            next_execution_state="TERMINAL",
        )
    if state.recovery_attempts >= state.max_recovery_attempts:
        state.execution_state = "TERMINAL"
        state.pq_transport_state = "FAILED"
        state.step_events.append("recovery_attempts_exhausted")
        return RobinActorTransition(
            action="fail_attempts_exhausted",
            accepted=False,
            reason="recovery_attempts_exhausted",
            next_execution_state="TERMINAL",
        )
    state.recovery_attempts += 1
    state.execution_state = "RECOVERING"
    state.pq_transport_state = "ROLLING_OVER"
    state.step_events.append(f"recover:{state.recovery_attempts}:{reason or 'fault'}")
    return RobinActorTransition(
        action="start_recovery",
        accepted=True,
        reason=reason,
        next_execution_state="RECOVERING",
    )


def robin_sm_request_cancel(
    state: RobinActorStepState,
    *,
    reason: str = "",
) -> RobinActorTransition:
    """Transition the actor state machine into a terminal cancellation state."""
    if state.execution_state == "TERMINAL":
        return RobinActorTransition(
            action="already_terminal",
            accepted=False,
            reason="already_terminal",
            next_execution_state="TERMINAL",
        )
    state.cancellation_state = "REQUESTED"
    state.execution_state = "TERMINAL"
    state.pending_tool_calls.clear()
    state.step_events.append(f"cancel:{reason or 'user'}")
    return RobinActorTransition(
        action="cancelled",
        accepted=True,
        reason=reason,
        next_execution_state="TERMINAL",
    )


def robin_sm_validate_invariants(state: RobinActorStepState) -> list[str]:
    """Check core state-machine invariants; return list of violation codes (empty = valid)."""
    violations: list[str] = []
    if state.execution_state == "TERMINAL" and state.pending_tool_calls:
        violations.append("terminal_with_pending_tools")
    if state.pending_tool_calls & state.retired_tool_calls:
        violations.append("pending_and_retired_overlap")
    if state.recovery_attempts > state.max_recovery_attempts:
        violations.append("recovery_attempts_exceeded_max")
    if state.robin_step_count < 0:
        violations.append("negative_step_count")
    return violations


def robin_sm_snapshot(state: RobinActorStepState) -> dict[str, Any]:
    """Return a JSON-serializable snapshot of pure state-machine fields."""
    return {
        "run_id": state.run_id,
        "execution_state": state.execution_state,
        "cancellation_state": state.cancellation_state,
        "pq_transport_state": state.pq_transport_state,
        "ert_transport_state": state.ert_transport_state,
        "robin_step_count": state.robin_step_count,
        "pending_tool_calls": sorted(state.pending_tool_calls),
        "retired_tool_calls": sorted(state.retired_tool_calls),
        "recovery_attempts": state.recovery_attempts,
    }

from __future__ import annotations
from ve.gemini.common.models import GeminiStreamError

from typing import (
    Any,
    Literal,
)
from h2.exceptions import H2Error
import asyncio
from dataclasses import dataclass
import re


import ve.core.config as _m_ve_core_config


@dataclass(frozen=True)
class _RobinPqFault:
    """Structured ProcessQuery stream fault emitted by the classification layer."""

    kind: str
    grpc_status: int | None
    old_status: str
    service_method: str
    raw_message: str
    rule_id: str


@dataclass(frozen=True)
class _RobinPqFaultFacts:
    """Normalized transport and text facts extracted before priority-table classification."""

    exc_type_name: str
    is_transport_exc: bool
    is_trailer_grpc_error: bool
    grpc_status: int | None
    http_status: int | None
    service_method: str
    old_status: str
    raw_message: str


@dataclass(frozen=True)
class _RobinPqRunContext:
    """Immutable run-phase and budget context consumed by the pure PQ recovery policy."""

    is_cancelled: bool
    has_remote_identity: bool
    run_phase: Literal[
        "PRE_IDENTITY",
        "RUNNING_NO_ANSWER",
        "WAITING_TOOLS",
        "PARTIAL_ANSWER",
        "MAYBE_TERMINAL",
    ]
    has_committed_answer: bool
    has_pending_tools: bool
    ert_session_complete: bool
    is_h2_resumable: bool
    attempt: int = 0
    elapsed_recovery_s: float = 0.0
    max_attempts: int | None = None
    budget_s: float | None = None
    reconcile_timeout_s: float | None = None
    terminal_reconcile_timeout_s: float | None = None
    resume_timeout_s: float | None = None
    backoff_base_s: float | None = None


@dataclass(frozen=True)
class _RobinPqRecoveryPlan:
    """Pure policy decision describing the bounded recovery action for a PQ fault."""

    action: Literal[
        "FAIL",
        "RECONCILE_THEN_FAIL",
        "RESUME_WITH_BACKOFF",
        "RECONCILE_THEN_RESUME",
        "FINISH_FROM_REMOTE",
    ]
    reconcile_timeout_s: float
    resume_timeout_s: float
    backoff_s: float
    max_attempts: int
    reason_code: str


_ROBIN_PQ_GRPC_STATUS_RE = re.compile(r"grpc-status\s*=\s*(\d+)", re.IGNORECASE)

_ROBIN_PQ_EYE3_METHOD_RE = re.compile(r"<eye3\s+title=['\"]([^,'\"]+)", re.IGNORECASE)

_ROBIN_PQ_OLD_STATUS_RE = re.compile(r"old\s+status\s*:\s*([^)\r\n]+)", re.IGNORECASE)

_ROBIN_PQ_TRANSIENT_OLD_STATUS_KEYWORDS: tuple[str, ...] = (
    "rpc::stream_broken",
    "transport has been closed",
    "unavailable",
    "deadline_exceeded",
    "deadline expired",
    "deadline exceeded",
    "cancelled",
)

_ROBIN_PQ_TRANSIENT_RPC_KEYWORDS: tuple[str, ...] = (
    "dependency rpc failed",
    "createinteractionbidistream",
    "interactionservice",
    "deadline_exceeded",
    "deadline expired",
    "deadline exceeded",
    "stalled waiting for channel",
    "rpcstreamexception",
    "rpcclientflowexception",
    "robinservice stream timed out",
    "robinservice http/2",
    "robinservice grpc error (grpc-status=14)",
    "robinservice grpc error (grpc-status=4)",
    "robinservice grpc error (grpc-status=13)",
    "rpc::stream_broken",
    "transport has been closed",
    "unavailable",
)


def _robin_extract_pq_fault_facts(
    exc_or_msg: Any,
    *,
    grpc_status: int | None = None,
    http_status: int | None = None,
    is_trailer_grpc_error: bool = False,
) -> _RobinPqFaultFacts:
    """Extract transport metadata and structured text markers from a PQ exception or message."""
    if isinstance(exc_or_msg, _RobinPqFault):
        return _RobinPqFaultFacts(
            exc_type_name="_RobinPqFault",
            is_transport_exc=False,
            is_trailer_grpc_error=is_trailer_grpc_error
            or "robinservice grpc error (grpc-status="
            in exc_or_msg.raw_message.lower(),
            grpc_status=grpc_status
            if grpc_status is not None
            else exc_or_msg.grpc_status,
            http_status=http_status,
            service_method=exc_or_msg.service_method,
            old_status=exc_or_msg.old_status,
            raw_message=exc_or_msg.raw_message,
        )
    exc_type_name = (
        type(exc_or_msg).__name__ if isinstance(exc_or_msg, BaseException) else "str"
    )
    is_transport_exc = isinstance(exc_or_msg, (H2Error, OSError, asyncio.TimeoutError))
    raw_message = str(exc_or_msg or "")
    msg_low = raw_message.lower()

    resolved_grpc = grpc_status
    if resolved_grpc is None and isinstance(exc_or_msg, BaseException):
        attr_grpc = getattr(exc_or_msg, "grpc_status", None)
        if attr_grpc is not None:
            try:
                resolved_grpc = int(attr_grpc)
            except (TypeError, ValueError):
                resolved_grpc = None
    if resolved_grpc is None:
        m_grpc = _ROBIN_PQ_GRPC_STATUS_RE.search(raw_message)
        if m_grpc is not None:
            try:
                resolved_grpc = int(m_grpc.group(1))
            except (TypeError, ValueError):
                resolved_grpc = None

    resolved_http = http_status
    if resolved_http is None and isinstance(exc_or_msg, BaseException):
        attr_http = getattr(exc_or_msg, "http_status", None) or getattr(
            exc_or_msg, "status", None
        )
        if attr_http is not None:
            try:
                resolved_http = int(attr_http)
            except (TypeError, ValueError):
                resolved_http = None

    m_method = _ROBIN_PQ_EYE3_METHOD_RE.search(raw_message)
    service_method = m_method.group(1).strip() if m_method is not None else ""
    m_old = _ROBIN_PQ_OLD_STATUS_RE.search(raw_message)
    old_status = m_old.group(1).strip() if m_old is not None else ""
    trailer_err = bool(
        is_trailer_grpc_error or "robinservice grpc error (grpc-status=" in msg_low
    )
    return _RobinPqFaultFacts(
        exc_type_name=exc_type_name,
        is_transport_exc=is_transport_exc,
        is_trailer_grpc_error=trailer_err,
        grpc_status=resolved_grpc,
        http_status=resolved_http,
        service_method=service_method,
        old_status=old_status,
        raw_message=raw_message,
    )


def _robin_classify_pq_fault(
    exc_or_msg: Any,
    *,
    grpc_status: int | None = None,
    http_status: int | None = None,
    is_trailer_grpc_error: bool = False,
) -> _RobinPqFault:
    """Classify a ProcessQuery stream error using an explicit priority-ordered rule table."""
    if isinstance(exc_or_msg, _RobinPqFaultError):
        return exc_or_msg.fault
    if isinstance(exc_or_msg, _RobinPqFault):
        return exc_or_msg
    facts = _robin_extract_pq_fault_facts(
        exc_or_msg,
        grpc_status=grpc_status,
        http_status=http_status,
        is_trailer_grpc_error=is_trailer_grpc_error,
    )
    msg_low = facts.raw_message.lower()
    old_low = facts.old_status.lower()

    def _emit(kind: str, rule_id: str) -> _RobinPqFault:
        return _RobinPqFault(
            kind=kind,
            grpc_status=facts.grpc_status,
            old_status=facts.old_status,
            service_method=facts.service_method,
            raw_message=facts.raw_message,
            rule_id=rule_id,
        )

    # Priority 1: remote turn is already finished and must not be resumed.
    if "no longer in progress" in msg_low or "requested turn to resume" in msg_low:
        return _emit("TURN_ALREADY_FINISHED", "p1_turn_already_finished")

    # Priority 2: quota exhaustion or server-side model downgrade.
    if (
        "quota" in msg_low
        or "downgraded by server" in msg_low
        or "resource_exhausted" in msg_low
    ):
        return _emit("QUOTA_OR_DOWNGRADE", "p2_quota_or_downgrade")

    # Priority 3: authentication, authorization, or invalid client request.
    if (
        facts.grpc_status in (3, 5, 7, 16)
        or facts.http_status in (400, 401, 403)
        or "unauthenticated" in msg_low
        or "permission_denied" in msg_low
        or "invalid_argument" in msg_low
    ):
        return _emit("AUTH_OR_CLIENT_ERROR", "p3_auth_or_client_error")

    # Priority 4: Extensible Stubs retry exhaustion caused by a confirmed transient old status.
    if "extensible_stubs::unable_to_retry" in msg_low:
        if old_low and any(
            kw in old_low for kw in _ROBIN_PQ_TRANSIENT_OLD_STATUS_KEYWORDS
        ):
            return _emit(
                "STUB_RETRY_EXHAUSTED_TRANSIENT",
                "p4_stub_retry_exhausted_transient",
            )
        # Priority 5: Extensible Stubs retry exhaustion without a transient old status.
        return _emit(
            "STUB_RETRY_EXHAUSTED_UNKNOWN",
            "p5_stub_retry_exhausted_unknown",
        )

    # Priority 6: confirmed transport or transient RPC failure.
    # Plain inline INTERNAL (grpc_status=13 without trailer transport error) is excluded
    # and falls through to Priority 7 UNKNOWN.
    if (
        facts.is_transport_exc
        or facts.grpc_status in (4, 14)
        or (facts.is_trailer_grpc_error and facts.grpc_status == 13)
        or any(kw in msg_low for kw in _ROBIN_PQ_TRANSIENT_RPC_KEYWORDS)
    ):
        return _emit("TRANSPORT_OR_RPC_TRANSIENT", "p6_transport_or_rpc_transient")

    # Priority 7: unknown / unclassified error (never optimistically retried).
    return _emit("UNKNOWN", "p7_unknown")


def _robin_plan_pq_recovery(
    fault: _RobinPqFault, ctx: _RobinPqRunContext
) -> _RobinPqRecoveryPlan:
    """Compute a pure, bounded recovery plan from the classified PQ fault and run context."""
    rec_raw = (
        _m_ve_core_config._ROBIN_PRE_ROLLOVER_RECONCILE_TIMEOUT_SECONDS
        if ctx.reconcile_timeout_s is None
        else ctx.reconcile_timeout_s
    )
    term_rec_raw = (
        _m_ve_core_config._ROBIN_RECONCILE_TIMEOUT_SECONDS
        if ctx.terminal_reconcile_timeout_s is None
        else ctx.terminal_reconcile_timeout_s
    )
    res_raw = (
        _m_ve_core_config._ROBIN_PQ_RESUME_TIMEOUT_SECONDS
        if ctx.resume_timeout_s is None
        else ctx.resume_timeout_s
    )
    max_att_raw = (
        _m_ve_core_config.GEMINI_PQ_RECOVERY_MAX_ATTEMPTS
        if ctx.max_attempts is None
        else ctx.max_attempts
    )
    backoff_base_raw = (
        _m_ve_core_config._ROBIN_PQ_RECOVERY_BACKOFF_BASE_SECONDS
        if ctx.backoff_base_s is None
        else ctx.backoff_base_s
    )
    budget_raw = (
        _m_ve_core_config.GEMINI_PQ_RECOVERY_BUDGET_SECONDS
        if ctx.budget_s is None
        else ctx.budget_s
    )
    rec_t = max(0.05, float(rec_raw))
    term_rec_t = max(0.05, float(term_rec_raw))
    res_t = max(0.05, float(res_raw))
    max_att = max(0, int(max_att_raw))
    backoff_max = max(
        0.0, float(_m_ve_core_config._ROBIN_PQ_RECOVERY_BACKOFF_MAX_SECONDS)
    )
    raw_backoff = max(0.0, float(backoff_base_raw)) * (2 ** max(0, int(ctx.attempt)))
    backoff = min(backoff_max, raw_backoff) if backoff_max > 0.0 else raw_backoff

    # Highest-priority invariant: never recover a locally cancelled run.
    if ctx.is_cancelled:
        return _RobinPqRecoveryPlan(
            action="FAIL",
            reconcile_timeout_s=0.0,
            resume_timeout_s=0.0,
            backoff_s=0.0,
            max_attempts=0,
            reason_code="run_cancelled",
        )

    if fault.kind == "QUOTA_OR_DOWNGRADE":
        return _RobinPqRecoveryPlan(
            action="FAIL",
            reconcile_timeout_s=0.0,
            resume_timeout_s=0.0,
            backoff_s=0.0,
            max_attempts=0,
            reason_code="quota_or_downgrade",
        )

    if fault.kind == "AUTH_OR_CLIENT_ERROR":
        return _RobinPqRecoveryPlan(
            action="FAIL",
            reconcile_timeout_s=0.0,
            resume_timeout_s=0.0,
            backoff_s=0.0,
            max_attempts=0,
            reason_code="auth_or_client_error",
        )

    if ctx.run_phase == "PRE_IDENTITY" or not ctx.has_remote_identity:
        reason = (
            "unknown_pre_identity" if fault.kind == "UNKNOWN" else "no_remote_identity"
        )
        return _RobinPqRecoveryPlan(
            action="FAIL",
            reconcile_timeout_s=0.0,
            resume_timeout_s=0.0,
            backoff_s=0.0,
            max_attempts=0,
            reason_code=reason,
        )

    if fault.kind == "TURN_ALREADY_FINISHED":
        return _RobinPqRecoveryPlan(
            action="RECONCILE_THEN_FAIL",
            reconcile_timeout_s=term_rec_t,
            resume_timeout_s=0.0,
            backoff_s=0.0,
            max_attempts=0,
            reason_code="turn_already_finished",
        )

    if fault.kind == "STUB_RETRY_EXHAUSTED_UNKNOWN":
        return _RobinPqRecoveryPlan(
            action="RECONCILE_THEN_FAIL",
            reconcile_timeout_s=term_rec_t,
            resume_timeout_s=0.0,
            backoff_s=0.0,
            max_attempts=0,
            reason_code="stub_retry_exhausted_unknown",
        )

    if fault.kind == "UNKNOWN":
        return _RobinPqRecoveryPlan(
            action="RECONCILE_THEN_FAIL",
            reconcile_timeout_s=term_rec_t,
            resume_timeout_s=0.0,
            backoff_s=0.0,
            max_attempts=0,
            reason_code="unknown_fault",
        )

    # Transient faults: STUB_RETRY_EXHAUSTED_TRANSIENT / TRANSPORT_OR_RPC_TRANSIENT.
    if (
        not ctx.is_h2_resumable
        or ctx.attempt >= max_att
        or ctx.elapsed_recovery_s >= float(budget_raw)
    ):
        degrade_reason = (
            "not_h2_resumable"
            if not ctx.is_h2_resumable
            else "recovery_budget_exhausted"
        )
        return _RobinPqRecoveryPlan(
            action="RECONCILE_THEN_FAIL",
            reconcile_timeout_s=term_rec_t,
            resume_timeout_s=0.0,
            backoff_s=0.0,
            max_attempts=0,
            reason_code=degrade_reason,
        )

    if ctx.run_phase == "RUNNING_NO_ANSWER":
        return _RobinPqRecoveryPlan(
            action="RESUME_WITH_BACKOFF",
            reconcile_timeout_s=term_rec_t,
            resume_timeout_s=res_t,
            backoff_s=backoff,
            max_attempts=max_att,
            reason_code=f"{fault.kind.lower()}_running_no_answer",
        )

    if ctx.run_phase == "WAITING_TOOLS":
        if ctx.ert_session_complete:
            return _RobinPqRecoveryPlan(
                action="RECONCILE_THEN_RESUME",
                reconcile_timeout_s=rec_t,
                resume_timeout_s=res_t,
                backoff_s=backoff,
                max_attempts=max_att,
                reason_code=f"{fault.kind.lower()}_waiting_tools_ert_ended",
            )
        return _RobinPqRecoveryPlan(
            action="RESUME_WITH_BACKOFF",
            reconcile_timeout_s=rec_t,
            resume_timeout_s=res_t,
            backoff_s=backoff,
            max_attempts=max_att,
            reason_code=f"{fault.kind.lower()}_waiting_tools",
        )

    # PARTIAL_ANSWER or MAYBE_TERMINAL: reconcile first, then resume if still in progress.
    return _RobinPqRecoveryPlan(
        action="RECONCILE_THEN_RESUME",
        reconcile_timeout_s=rec_t,
        resume_timeout_s=res_t,
        backoff_s=backoff,
        max_attempts=max_att,
        reason_code=f"{fault.kind.lower()}_{ctx.run_phase.lower()}",
    )


def _robin_is_transient_pq_stream_error(err_text: str) -> bool:
    """Compatibility wrapper: True when `_robin_classify_pq_fault` marks the error as transient."""
    fault = _robin_classify_pq_fault(err_text)
    return fault.kind in (
        "STUB_RETRY_EXHAUSTED_TRANSIENT",
        "TRANSPORT_OR_RPC_TRANSIENT",
    )


class _RobinPqFaultError(GeminiStreamError):
    """Stream error carrying a pre-classified `_RobinPqFault` across queue boundaries."""

    def __init__(self, message: str, *, fault: _RobinPqFault) -> None:
        super().__init__(message, grpc_status=fault.grpc_status)
        self.fault = fault

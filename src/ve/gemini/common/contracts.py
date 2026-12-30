"""Zero-dependency structural contracts for Gemini Robin & AI Studio modules.

This module intentionally has zero ``ve.*`` imports so lower-layer modules
(``ve.gemini.common.*``, ``ve.gemini.robin.{payload,state,relay_client}``,
``ve.gemini.aistudio.common``) can type-check against concrete higher-layer
implementations without introducing strongly connected components (0-SCC).
"""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable, Mapping, Sequence
from typing import Any, Literal, Protocol, TypeVar, runtime_checkable

import aiohttp


class AisToolHopSessionProtocol(Protocol):
    """Minimal structural contract shared by AI Studio Playground & Build sessions."""

    active_pending_hop_key: str
    tool_hop_user_counts: dict[str, int]
    stale_retried_call_ids: set[str]


class ClearableSequenceProtocol(Protocol):
    """Minimal structural view of a mutable list supporting truthiness and clear()."""

    def clear(self) -> None: ...

    def __len__(self) -> int: ...


class RobinTapeEntryProtocol(Protocol):
    """Read-only structural view of a single Robin state tape entry."""

    state_seq: int
    source: str
    response_id: str
    raw_bytes: bytes


class RobinStateTapeProtocol(Protocol):
    """Structural contract for ``_RobinStateTape``."""

    projection_conflict: bool

    @property
    def entries(self) -> Sequence[RobinTapeEntryProtocol]: ...


class RobinThoughtRowProtocol(Protocol):
    """Read-only structural view of a single projected Robin thought row."""

    row_idx: int
    state_seq: int
    kind: str
    call_id: str
    text: str
    raw_status: int
    revision: int


class RobinThoughtProjectorProtocol(Protocol):
    """Structural contract for ``_RobinThoughtProjector``."""

    delivered_char_offset: int
    revision: int

    @property
    def rows(self) -> Sequence[RobinThoughtRowProtocol]: ...


class RobinAnswerProjectorProtocol(Protocol):
    """Structural contract for ``_RobinAnswerProjector``."""

    delivered_char_offset: int
    committed_text: str


class RobinToolInvocationProtocol(Protocol):
    """Structural contract for ``_RobinToolInvocation``."""

    invocation_id: str
    wire_call_id: str
    wire_call_id_present: bool
    public_tool_call_id: str
    orig_call_name: str
    dsh_tool_name: str
    mcp_server: str
    mcp_tool: str
    carrier_call_id: str
    status: str
    result_str: str

    @property
    def orig_args(self) -> object: ...

    @property
    def adapted_args(self) -> object: ...


class RobinToolLedgerProtocol(Protocol):
    """Structural contract for ``_RobinToolLedger``."""

    connected_folders: list[str]

    @property
    def invocations(self) -> Mapping[str, RobinToolInvocationProtocol]: ...

    @property
    def by_public_id(self) -> Mapping[str, RobinToolInvocationProtocol]: ...

    @property
    def dsh_tools(self) -> Sequence[object]: ...

    @property
    def normalized_mcp_tools(self) -> Sequence[Mapping[str, object]]: ...

    def has_exact_job_id(self, job_id: str) -> bool: ...


@runtime_checkable
class _RobinManagedResponseProtocol(Protocol):
    """Structural contract for a managed Robin HTTP/2 or mux response."""

    keep_open: bool

    def preserve_for_handover(self, preserve: bool, /) -> None: ...

    def release(self) -> None: ...

    async def arelease(self, *, reset: bool = True) -> None: ...

    async def finish_cleanly(self, timeout_seconds: float | None = None) -> None: ...


class RobinSteerTransitionProtocol(Protocol):
    """Structural contract for a run's explicit steer transition state machine."""

    state: Literal["IDLE", "OPENING", "COMMITTED"]
    deferred_cleanup_callback: Callable[[], Awaitable[None]] | None

    def is_pending(self) -> bool: ...

    def is_committed(self) -> bool: ...

    def try_acquire(self) -> bool: ...

    def commit(self) -> None: ...

    def revert_commit_to_opening(self) -> None: ...

    def register_deferred_cleanup(
        self, cb: Callable[[], Awaitable[None]] | None
    ) -> None: ...

    async def release_opening_and_run_deferred(
        self,
        *,
        run_id: str = ...,
        run_deferred_even_if_committed: bool = ...,
    ) -> None: ...


class RobinRunStateProtocol(Protocol):
    """Structural contract for ``_RobinRunState``."""

    run_id: str
    session_key: str
    client_session_id: str
    principal_id: str
    boot_key: str
    full_key: str
    conversation_id: str
    query_text: str
    submission_attempt: int
    parent_conv_id: str
    parent_req_id: str
    parent_resp_id: str
    request_id: str
    response_id: str
    dsh_sandbox_mode: str
    dsh_approval_policy: str
    conv_base_msg_idx: int
    synced_turn_count: int
    base_context_tokens: int
    mid_turn_compacted: bool
    provisional_owner_epoch: int
    submission_state: str
    execution_state: str
    outcome_state: str
    cancellation_state: str
    finalization_state: str
    attachment_state: str
    pq_transport_state: str
    ert_transport_state: str
    connected_folders: list[str]
    pending_chained_followup_texts: list[str]
    pending_chained_prompt_context: str
    last_high_watermark_warn_step: int
    last_wait_agent_warn_step: int
    opened_mono: float
    usage_account_key: str
    usage_abort_event: asyncio.Event | None
    usage_abort_reason: str
    relay_enabled: bool
    veh_mention_steer_count: int
    superseded_wire_call_ids: set[str]
    veh_mcp_tools_hash: str
    last_pq_data_monotonic: float
    detected_model_downgrade: bool
    model_downgrade_notice: str
    model_downgrade_notice_delivered: bool

    @property
    def dsh_tools(self) -> Sequence[object]: ...

    @property
    def initial_messages(self) -> Sequence[object]: ...

    @property
    def pending_chained_followup_attachments(self) -> ClearableSequenceProtocol: ...

    @property
    def pending_chained_pre_user_messages(self) -> ClearableSequenceProtocol: ...

    @property
    def state_tape(self) -> RobinStateTapeProtocol: ...

    @property
    def thought_projector(self) -> RobinThoughtProjectorProtocol: ...

    @property
    def answer_projector(self) -> RobinAnswerProjectorProtocol: ...

    @property
    def tool_ledger(self) -> RobinToolLedgerProtocol: ...

    @property
    def steer_transition(self) -> RobinSteerTransitionProtocol: ...

    @property
    def steer_pending(self) -> bool: ...

    @steer_pending.setter
    def steer_pending(self, value: bool) -> None: ...

    @property
    def superseded_by_steer(self) -> bool: ...

    @superseded_by_steer.setter
    def superseded_by_steer(self, value: bool) -> None: ...

    @property
    def deferred_cleanup_callback(
        self,
    ) -> Callable[[], Awaitable[None]] | None: ...

    @deferred_cleanup_callback.setter
    def deferred_cleanup_callback(
        self, value: Callable[[], Awaitable[None]] | None
    ) -> None: ...


class RobinStreamDecoderProtocol(Protocol):
    """Structural contract for ``_RobinStreamDecoder`` accessed via an actor."""

    conversation_id: str
    request_id: str
    response_id: str
    is_completed: bool
    ert_session_complete: bool
    ert_stream_gen: int
    announced_client_tool_ids: set[str]
    ert_seen_wire_call_ids: set[str]
    pending_tool_calls: list[dict[str, object]]

    def _relay_pending_tool_calls(self) -> list[dict[str, object]]: ...


class RobinMuxQueueProtocol(Protocol):
    """Structural contract for an actor's in-memory PQ/ERT mux queue."""

    def empty(self) -> bool: ...

    def get_nowait(self) -> tuple[str, object]: ...

    def put_nowait(self, item: tuple[str, object]) -> None: ...


class _RobinErtByteIteratorProtocol(Protocol):
    """Structural contract for an ERT response byte-chunk async iterator."""

    def __aiter__(self) -> _RobinErtByteIteratorProtocol: ...

    async def __anext__(self) -> bytes: ...


class _RobinErtContentProtocol(Protocol):
    """Structural contract for an ERT response `.content` provider."""

    def iter_any(self) -> _RobinErtByteIteratorProtocol: ...


@runtime_checkable
class _RobinReleasableResponseProtocol(Protocol):
    """Structural contract for a response supporting synchronous `release()`."""

    def release(self) -> object: ...


@runtime_checkable
class _RobinAsyncReleasableResponseProtocol(Protocol):
    """Structural contract for a response supporting async `arelease()`."""

    async def arelease(self, *, reset: bool | None = ...) -> None: ...


@runtime_checkable
class _RobinGrpcFrameWritableProtocol(Protocol):
    """Structural contract for an ERT response capable of writing outbound gRPC frames."""

    async def send_grpc_frames(
        self, frames: list[bytes], *, end_stream: bool = ...
    ) -> None: ...


@runtime_checkable
class _RobinErtClosableStateProtocol(Protocol):
    """Structural contract for a response exposing an `is_closed_or_ended` property."""

    @property
    def is_closed_or_ended(self) -> bool: ...


class _RobinErtResponseProtocol(Protocol):
    """Structural contract for an active Robin ERT HTTP/2 or mux response."""

    keep_open: bool

    @property
    def content(self) -> _RobinErtContentProtocol: ...

    @property
    def is_closed_or_ended(self) -> bool: ...

    @property
    def last_data_monotonic(self) -> float: ...

    def set_write_guard(self, guard: Callable[[], bool] | None) -> None: ...

    def preserve_for_handover(self, enable: bool = ...) -> None: ...

    async def arelease(self, *, reset: bool | None = ...) -> None: ...

    def release(self) -> None: ...


class RobinRunActorProtocol(Protocol):
    """Structural contract for ``_RobinRunActor``."""

    session_id: str
    session_key: str
    boot_key: str
    full_key: str
    conversation_id: str
    request_id: str
    response_id: str
    credential_id: str
    access_token: str
    server_token: str
    device_id: str
    unplanned_no_progress_failed: bool
    resume_turn_already_finished: bool
    pq_recovery_exhausted: bool
    pending_internal_veh_steer: bool
    _relay_tool_wait_max_seconds: float | None
    pending_tool_calls: list[dict[str, object]]
    response: _RobinErtResponseProtocol | _RobinReleasableResponseProtocol | None
    ert_response: _RobinErtResponseProtocol | _RobinReleasableResponseProtocol | None
    pq_pump_task: object | None
    ert_pump_task: object | None
    presence_task: object | None
    recovery_event: asyncio.Event | None
    _ert_connect_inflight: object | None
    _ert_stream_gen: int
    _ert_inflight_tasks: set[object]
    ert_flush_lock: asyncio.Lock | None

    def _is_ert_closing(self) -> bool: ...

    def _effective_ert_io_timeout(self) -> float: ...

    def mark_ert_closing(self) -> asyncio.Task[object] | None: ...

    def is_pq_pump_active(self) -> bool: ...

    def get_pq_last_activity_monotonic(self) -> float: ...

    @property
    def run(self) -> RobinRunStateProtocol: ...

    @property
    def http_session(self) -> aiohttp.ClientSession: ...

    @property
    def decoder(self) -> RobinStreamDecoderProtocol: ...

    @property
    def mux_queue(self) -> RobinMuxQueueProtocol: ...

    @property
    def loop(self) -> object: ...

    def _retire_pending_tool_call(
        self,
        tc_id: str,
        *,
        reason: str,
        terminal_status: str = ...,
        settle_relay: bool = ...,
    ) -> bool: ...

    async def _relay_abort_tool_call(self, job_id: str) -> None: ...

    def _relay_cancel_pending(self, reason: str = ...) -> None: ...

    async def _relay_dispatch_command_status(
        self,
        tool_args: dict[str, object],
        job_id: str,
        ctx: dict[str, str],
    ) -> tuple[dict[str, object] | None, str]: ...

    async def _relay_dispatch_tool_call(
        self,
        tool_name: str,
        tool_args: dict[str, object],
        job_id: str,
        ctx: dict[str, str],
    ) -> tuple[object, object]: ...

    async def _relay_release_carrier(
        self,
        job_id: str,
        *,
        build_snapshot: bool = ...,
    ) -> dict[str, object] | None: ...

    async def _relay_try_background(self, inv: Any) -> dict[str, object] | None: ...

    async def detach_ert_channel_for_handover(
        self,
    ) -> (
        tuple[_RobinErtResponseProtocol, _RobinErtByteIteratorProtocol, bytes, float]
        | None
    ): ...

    async def aclose_ert_resources(self, *, timeout_s: float = ...) -> bool: ...

    async def _release_pq_response_async(
        self,
        resp: _RobinErtResponseProtocol | _RobinReleasableResponseProtocol | None,
        *,
        reset: bool = ...,
    ) -> None: ...


_RobinActorT = TypeVar("_RobinActorT", bound=RobinRunActorProtocol)

__all__ = [
    "AisToolHopSessionProtocol",
    "ClearableSequenceProtocol",
    "RobinAnswerProjectorProtocol",
    "RobinMuxQueueProtocol",
    "RobinRunActorProtocol",
    "RobinRunStateProtocol",
    "RobinStateTapeProtocol",
    "RobinSteerTransitionProtocol",
    "RobinStreamDecoderProtocol",
    "RobinTapeEntryProtocol",
    "RobinThoughtProjectorProtocol",
    "RobinThoughtRowProtocol",
    "RobinToolInvocationProtocol",
    "RobinToolLedgerProtocol",
    "_RobinActorT",
    "_RobinAsyncReleasableResponseProtocol",
    "_RobinErtByteIteratorProtocol",
    "_RobinErtClosableStateProtocol",
    "_RobinErtContentProtocol",
    "_RobinErtResponseProtocol",
    "_RobinGrpcFrameWritableProtocol",
    "_RobinManagedResponseProtocol",
    "_RobinReleasableResponseProtocol",
]

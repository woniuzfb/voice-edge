from __future__ import annotations

from typing import (
    Any,
    ClassVar,
    Dict,
    List,
    Optional,
)
from enum import Enum
from itertools import count
from dataclasses import dataclass, field
from collections import deque
import queue
import subprocess
import threading
import time

import ve.audio.utils as _m_ve_audio_utils
import ve.core.config as _m_ve_core_config
from ve.core.config import (
    AUDIO_FAULT_HISTORY_SIZE,
    AUDIO_RECOVERY_BASE_BACKOFF,
    AUDIO_RECOVERY_MAX_BACKOFF,
    AUDIO_RECOVERY_MAX_FAILURES,
    MAX_CHUNK_LENGTH,
    QUESTION_RECORDING_CANCEL_ALL,
    QUESTION_RECORDING_LOCK,
    QUESTION_RECORDING_SKIP,
    QUESTION_RECORDING_STOP,
    SERVER_SHUTTING_DOWN,
    TTS_MERGE_MAX_SIZE,
    TTS_MERGE_WINDOW,
    TTS_TEXT_QUEUE,
    _audio_log,
    _tts_log,
)


class AudioRuntimePhase(str, Enum):
    STOPPED = "stopped"
    STARTING = "starting"
    READY = "ready"
    RECOVERING = "recovering"
    PROBATION = "probation"
    DEGRADED = "degraded"
    FAILED = "failed"
    STOPPING = "stopping"


class AudioFaultCode(str, Enum):
    NONE = "none"

    ROUTE_CHANGED = "route_changed"
    CALLBACK_STALE = "callback_stale"
    CALLBACK_STATUS = "callback_status"

    INVALID_ITEM = "invalid_item"
    INVALID_AUDIO_ITEM = "invalid_audio_item"
    INVALID_PCM = "invalid_pcm"
    QUEUE_TIMEOUT = "queue_timeout"

    STREAM_START_FAILED = "stream_start_failed"
    STREAM_RESTART_FAILED = "stream_restart_failed"
    PORTAUDIO_REFRESH_FAILED = "portaudio_refresh_failed"
    PROBATION_FAILED = "probation_failed"

    PLAYBACK_TIMEOUT = "playback_timeout"
    SHUTTING_DOWN = "shutting_down"
    STREAM_EPOCH_INVARIANT = "stream_epoch_invariant"


class AudioItemKind(str, Enum):
    AUDIO = "audio"
    END = "end"


class TTSPlaybackStatus(str, Enum):
    PENDING = "pending"
    COMPLETED = "completed"
    CANCELLED = "cancelled"
    UNAVAILABLE = "unavailable"
    FAILED = "failed"
    PARTIAL = "partial"


@dataclass(slots=True)
class AudioPlaybackFence:
    """
    Terminal marker for one local playback operation.

    The callback or queue-drain owner publishes exactly one outcome.
    """

    event: threading.Event = field(default_factory=threading.Event)

    status: TTSPlaybackStatus = TTSPlaybackStatus.PENDING

    reason: Optional[str] = None

    _publish_lock: threading.Lock = field(
        default_factory=threading.Lock,
        repr=False,
    )

    def publish(
        self,
        status: TTSPlaybackStatus,
        reason: Optional[str] = None,
    ) -> bool:
        with self._publish_lock:
            # First terminal outcome wins.
            if self.event.is_set():
                return False

            self.status = status
            self.reason = reason
            self.event.set()
            return True


@dataclass(slots=True)
class AudioItem:
    """
    One object entering GLOBAL_AUDIO_QUEUE.

    Ownership:
    - before queue.put() succeeds: PCM producer;
    - after queue.put() succeeds: queue/callback/drain path;
    - after callback stores it as remainder: callback only.

    Exactly one terminal outcome must be published.
    """

    kind: AudioItemKind
    playback_epoch: int
    payload: Any

    created_at: float = field(default_factory=time.monotonic)

    terminal: bool = False
    consumed: bool = False
    discarded: bool = False
    discard_reason: Optional[str] = None

    def finish_consumed(self) -> bool:
        if self.terminal:
            return False

        self.terminal = True
        self.consumed = True

        if self.kind is AudioItemKind.END and isinstance(
            self.payload,
            AudioPlaybackFence,
        ):
            self.payload.publish(TTSPlaybackStatus.COMPLETED)

        return True

    def finish_discarded(
        self,
        reason: str,
        *,
        status: TTSPlaybackStatus = (TTSPlaybackStatus.CANCELLED),
    ) -> bool:
        if self.terminal:
            return False

        self.terminal = True
        self.discarded = True
        self.discard_reason = str(reason)

        if self.kind is AudioItemKind.END and isinstance(
            self.payload,
            AudioPlaybackFence,
        ):
            self.payload.publish(
                status,
                str(reason),
            )

        return True


@dataclass(
    frozen=True,
    slots=True,
)
class AudioCallbackFault:
    """
    Immutable event published by one concrete OutputStream callback.

    A control decision must remain bound to this exact snapshot.
    """

    sequence: int
    source_stream_epoch: int
    code: AudioFaultCode
    reason: str
    observed_at: float


_AUDIO_CALLBACK_FAULT_SEQUENCE = count(1)


@dataclass(slots=True)
class AudioCallbackContext:
    """
    Mutable state owned by exactly one OutputStream callback closure.
    """

    stream_epoch: int

    current_item: Optional[AudioItem] = None
    current_offset: int = 0

    callback_count: int = 0
    last_callback_at: float = 0.0

    consumed_items: int = 0
    discarded_items: int = 0
    consumed_frames: int = 0
    discarded_frames: int = 0

    # Event source for this stream only.
    latest_fault: Optional[AudioCallbackFault] = None

    callback_inactive: threading.Event = field(default_factory=threading.Event)


@dataclass(slots=True)
class AudioCallbackTelemetry:
    """
    Process-wide diagnostic counters.

    This object is not the recovery event source.
    """

    total_callback_count: int = 0

    consumed_items: int = 0
    discarded_items: int = 0

    consumed_frames: int = 0
    discarded_frames: int = 0


AUDIO_CALLBACK_TELEMETRY = AudioCallbackTelemetry()

OUTPUT_CALLBACK_CONTEXT: Optional[AudioCallbackContext] = None


class CallbackFaultDecision(str, Enum):
    NONE = "none"
    STALE = "stale"
    ACCEPTED = "accepted"
    ABSORBED = "absorbed"
    INVARIANT = "invariant"


class AudioRuntime:
    _ALLOWED_TRANSITIONS: ClassVar[
        dict[AudioRuntimePhase, frozenset[AudioRuntimePhase]]
    ] = {
        AudioRuntimePhase.STOPPED: frozenset(
            {
                AudioRuntimePhase.STARTING,
            }
        ),
        AudioRuntimePhase.STARTING: frozenset(
            {
                AudioRuntimePhase.PROBATION,
                AudioRuntimePhase.DEGRADED,
                AudioRuntimePhase.FAILED,
                AudioRuntimePhase.STOPPING,
            }
        ),
        AudioRuntimePhase.READY: frozenset(
            {
                AudioRuntimePhase.RECOVERING,
                AudioRuntimePhase.DEGRADED,
                AudioRuntimePhase.FAILED,
                AudioRuntimePhase.STOPPING,
            }
        ),
        AudioRuntimePhase.RECOVERING: frozenset(
            {
                AudioRuntimePhase.PROBATION,
                AudioRuntimePhase.DEGRADED,
                AudioRuntimePhase.FAILED,
                AudioRuntimePhase.STOPPING,
            }
        ),
        AudioRuntimePhase.PROBATION: frozenset(
            {
                AudioRuntimePhase.READY,
                AudioRuntimePhase.RECOVERING,
                AudioRuntimePhase.DEGRADED,
                AudioRuntimePhase.FAILED,
                AudioRuntimePhase.STOPPING,
            }
        ),
        AudioRuntimePhase.DEGRADED: frozenset(
            {
                AudioRuntimePhase.RECOVERING,
                AudioRuntimePhase.FAILED,
                AudioRuntimePhase.STOPPING,
            }
        ),
        AudioRuntimePhase.FAILED: frozenset(
            {
                AudioRuntimePhase.RECOVERING,
                AudioRuntimePhase.STOPPING,
            }
        ),
        AudioRuntimePhase.STOPPING: frozenset(
            {
                AudioRuntimePhase.STOPPED,
            }
        ),
    }

    def __init__(self):
        self._lock = threading.RLock()

        self.phase = AudioRuntimePhase.STOPPED
        self.state_sequence = 0

        # PCM / playback cancellation lifecycle.
        self.playback_epoch = 0

        # Concrete OutputStream/callback lifecycle.
        self.stream_epoch = 0

        self.consecutive_recovery_failures = 0
        self.total_recovery_attempts = 0
        self.next_recovery_at = 0.0

        self.last_transition_at = time.monotonic()
        self.last_transition_reason = "initial"

        # Highest callback fault inspected, including stale faults.
        self.last_seen_callback_fault_sequence = 0

        # Highest callback fault accepted into control state.
        self.last_accepted_callback_fault_sequence = 0

        # Immutable identity bound to the current recovery decision.
        self.accepted_fault: Optional[AudioCallbackFault] = None

        self.fault_history = deque(maxlen=AUDIO_FAULT_HISTORY_SIZE)

    def _transition_locked(
        self,
        target: AudioRuntimePhase,
        reason: str,
        *,
        allow_same: bool = False,
    ) -> int:
        current = self.phase

        if current is target:
            if allow_same:
                return self.state_sequence

            raise RuntimeError(
                "Duplicate audio transition: "
                f"{current.value} -> "
                f"{target.value}; "
                f"reason={reason!r}"
            )

        allowed = self._ALLOWED_TRANSITIONS.get(
            current,
            set(),
        )

        if target not in allowed:
            raise RuntimeError(
                "Invalid audio transition: "
                f"{current.value} -> "
                f"{target.value}; "
                f"reason={reason!r}"
            )

        self.phase = target
        self.state_sequence += 1
        self.last_transition_at = time.monotonic()
        self.last_transition_reason = str(reason)

        _audio_log.debug(
            "[AUDIO STATE] %s -> %s "
            "sequence=%d playback_epoch=%d "
            "stream_epoch=%d reason=%s",
            current.value,
            target.value,
            self.state_sequence,
            self.playback_epoch,
            self.stream_epoch,
            reason,
        )

        return self.state_sequence

    def transition(
        self,
        target: AudioRuntimePhase,
        reason: str,
        *,
        allow_same: bool = False,
    ) -> int:
        with self._lock:
            return self._transition_locked(
                target,
                reason,
                allow_same=allow_same,
            )

    def current_playback_epoch(self) -> int:
        with self._lock:
            return self.playback_epoch

    def advance_playback_epoch(
        self,
        reason: str,
    ) -> int:
        with self._lock:
            self.playback_epoch += 1
            epoch = self.playback_epoch

        _audio_log.debug(
            "[AUDIO PLAYBACK EPOCH] %d: %s",
            epoch,
            reason,
        )
        return epoch

    def reserve_stream_epoch(
        self,
        reason: str,
    ) -> int:
        """
        Reserve identity before constructing a candidate stream.
        """
        with self._lock:
            self.stream_epoch += 1
            epoch = self.stream_epoch

        _audio_log.debug(
            "[AUDIO STREAM EPOCH] %d: %s",
            epoch,
            reason,
        )
        return epoch

    def claim_callback_fault(
        self,
        observed_fault: Optional[AudioCallbackFault],
        *,
        accepted_target: AudioRuntimePhase,
        reason: str,
    ) -> CallbackFaultDecision:
        """
        Inspect and optionally accept one immutable fault snapshot.

        - last_seen advances for stale faults;
        - last_accepted advances only for current-stream faults;
        - claim and state decision happen under one runtime lock;
        - no later telemetry read may change accepted_fault identity.
        """
        if observed_fault is None:
            return CallbackFaultDecision.NONE

        with self._lock:
            if observed_fault.sequence <= self.last_seen_callback_fault_sequence:
                return CallbackFaultDecision.NONE

            # This exact snapshot has now been inspected once.
            self.last_seen_callback_fault_sequence = observed_fault.sequence

            if observed_fault.source_stream_epoch < self.stream_epoch:
                self.fault_history.append(observed_fault)
                return CallbackFaultDecision.STALE

            if observed_fault.source_stream_epoch > self.stream_epoch:
                self.fault_history.append(observed_fault)
                return CallbackFaultDecision.INVARIANT

            # Freeze accepted identity.
            accepted_fault = observed_fault

            self.accepted_fault = accepted_fault
            self.last_accepted_callback_fault_sequence = accepted_fault.sequence
            self.fault_history.append(accepted_fault)

            if self.phase in {
                AudioRuntimePhase.RECOVERING,
                AudioRuntimePhase.PROBATION,
            }:
                # Current single-flight recovery absorbs the event.
                # PROBATION caller must still reject its candidate.
                return CallbackFaultDecision.ABSORBED

            self._transition_locked(
                accepted_target,
                reason,
                allow_same=True,
            )

            return CallbackFaultDecision.ACCEPTED

    def can_attempt_recovery(self) -> bool:
        with self._lock:
            return (
                not SERVER_SHUTTING_DOWN.is_set()
                and time.monotonic() >= self.next_recovery_at
            )

    def seconds_until_recovery(self) -> float:
        with self._lock:
            return max(
                0.0,
                self.next_recovery_at - time.monotonic(),
            )

    def begin_recovery(
        self,
        reason: str,
    ) -> int:
        with self._lock:
            if self.phase is not AudioRuntimePhase.RECOVERING:
                self._transition_locked(
                    AudioRuntimePhase.RECOVERING,
                    reason,
                )

            self.total_recovery_attempts += 1
            return self.total_recovery_attempts

    def candidate_started(
        self,
        reason: str,
    ) -> None:
        self.transition(
            AudioRuntimePhase.PROBATION,
            reason,
        )

    def probation_succeeded(
        self,
        reason: str,
    ) -> bool:
        with self._lock:
            if self.phase in {
                AudioRuntimePhase.STOPPING,
                AudioRuntimePhase.STOPPED,
            }:
                return False

            self.consecutive_recovery_failures = 0
            self.next_recovery_at = 0.0
            self.accepted_fault = None

            self._transition_locked(
                AudioRuntimePhase.READY,
                reason,
            )

            return True

    def recovery_failed(
        self,
        reason: str,
    ) -> AudioRuntimePhase:
        with self._lock:
            if self.phase in {
                AudioRuntimePhase.STOPPING,
                AudioRuntimePhase.STOPPED,
            }:
                _audio_log.warning(
                    "Ignoring recovery failure during "
                    "audio shutdown: phase=%s reason=%s",
                    self.phase.value,
                    reason,
                )
                return self.phase

            self.consecutive_recovery_failures += 1

            failures = self.consecutive_recovery_failures

            backoff = min(
                AUDIO_RECOVERY_MAX_BACKOFF,
                AUDIO_RECOVERY_BASE_BACKOFF * (2 ** max(0, failures - 1)),
            )

            self.next_recovery_at = time.monotonic() + backoff

            target = (
                AudioRuntimePhase.FAILED
                if failures >= AUDIO_RECOVERY_MAX_FAILURES
                else AudioRuntimePhase.DEGRADED
            )

            if self.phase is not target:
                self._transition_locked(
                    target,
                    reason,
                )

            return target

    def snapshot(self) -> dict:
        with self._lock:
            accepted = self.accepted_fault

            return {
                "phase": self.phase.value,
                "state_sequence": self.state_sequence,
                "playback_epoch": self.playback_epoch,
                "stream_epoch": self.stream_epoch,
                "consecutive_recovery_failures": (self.consecutive_recovery_failures),
                "total_recovery_attempts": (self.total_recovery_attempts),
                "retry_after_seconds": max(
                    0.0,
                    self.next_recovery_at - time.monotonic(),
                ),
                "last_transition_reason": (self.last_transition_reason),
                "last_seen_callback_fault_sequence": (
                    self.last_seen_callback_fault_sequence
                ),
                "last_accepted_callback_fault_sequence": (
                    self.last_accepted_callback_fault_sequence
                ),
                "accepted_fault": (
                    {
                        "sequence": accepted.sequence,
                        "source_stream_epoch": (accepted.source_stream_epoch),
                        "code": accepted.code.value,
                        "reason": accepted.reason,
                        "observed_at": accepted.observed_at,
                    }
                    if accepted is not None
                    else None
                ),
            }


audio_runtime = AudioRuntime()


def _publish_callback_fault(
    context: AudioCallbackContext,
    code: AudioFaultCode,
    reason: str,
) -> None:
    """
    Callback-safe fault publication.

    No logging, no runtime lock, no stream operation and no recovery.
    """
    context.latest_fault = AudioCallbackFault(
        sequence=next(_AUDIO_CALLBACK_FAULT_SEQUENCE),
        source_stream_epoch=(context.stream_epoch),
        code=code,
        reason=str(reason),
        observed_at=time.monotonic(),
    )


def _callback_finish_consumed(
    context: AudioCallbackContext,
    item: AudioItem,
) -> None:
    if not item.finish_consumed():
        return

    context.consumed_items += 1
    AUDIO_CALLBACK_TELEMETRY.consumed_items += 1


def _callback_finish_discarded(
    context: AudioCallbackContext,
    item: AudioItem,
    reason: str,
    *,
    remaining_frames: int = 0,
    status: TTSPlaybackStatus = (TTSPlaybackStatus.CANCELLED),
) -> None:
    if not item.finish_discarded(
        reason,
        status=status,
    ):
        return

    discarded_frames = max(
        0,
        int(remaining_frames),
    )

    context.discarded_items += 1
    context.discarded_frames += discarded_frames

    AUDIO_CALLBACK_TELEMETRY.discarded_items += 1
    AUDIO_CALLBACK_TELEMETRY.discarded_frames += discarded_frames


@dataclass
class TTSCompletionResult:
    """
    Terminal result propagated to synchronous TTS callers.

    event is set exactly once. The first terminal publication wins.
    """

    event: threading.Event = field(default_factory=threading.Event)

    success: bool = False
    cancelled: bool = False

    status: str = TTSPlaybackStatus.PENDING.value

    error_code: Optional[str] = None
    error: Optional[str] = None

    details: dict = field(default_factory=dict)

    _publish_lock: threading.Lock = field(
        default_factory=threading.Lock,
        repr=False,
    )

    def publish(
        self,
        *,
        success: bool,
        cancelled: bool,
        status: str,
        error_code: Optional[str],
        error: Optional[str],
        details: Optional[dict],
    ) -> bool:
        with self._publish_lock:
            if self.event.is_set():
                return False

            self.success = bool(success)
            self.cancelled = bool(cancelled)
            self.status = str(status)
            self.error_code = error_code
            self.error = error
            self.details = dict(details or {})

            self.event.set()
            return True


@dataclass(slots=True)
class LocalPlaybackResult:
    """
    Result returned by speak_edge_tts_stream() to the serial consumer.
    """

    status: TTSPlaybackStatus

    error_code: Optional[str] = None
    error: Optional[str] = None

    details: dict = field(default_factory=dict)

    @property
    def success(self) -> bool:
        return self.status is TTSPlaybackStatus.COMPLETED

    @property
    def cancelled(self) -> bool:
        return self.status is TTSPlaybackStatus.CANCELLED


def make_local_playback_result(
    status: TTSPlaybackStatus,
    *,
    error_code: Optional[str] = None,
    error: Optional[str] = None,
    details: Optional[dict] = None,
) -> LocalPlaybackResult:
    merged_details = {
        "audio": audio_runtime.snapshot(),
    }

    if details:
        merged_details.update(details)

    return LocalPlaybackResult(
        status=status,
        error_code=error_code,
        error=error,
        details=merged_details,
    )


def complete_tts_results(
    results,
    *,
    success: bool,
    cancelled: bool = False,
    status: Optional[str] = None,
    error_code: Optional[str] = None,
    error: Optional[str] = None,
    details: Optional[dict] = None,
):
    """
    Publish one terminal result to every synchronous waiter.

    The first terminal publication for each waiter wins.
    """
    if not results:
        return

    if not isinstance(
        results,
        (list, tuple),
    ):
        results = [results]

    if status is None:
        if success:
            status = TTSPlaybackStatus.COMPLETED.value
        elif cancelled:
            status = TTSPlaybackStatus.CANCELLED.value
        else:
            status = TTSPlaybackStatus.FAILED.value

    normalized_status = str(status)

    if success and normalized_status != (TTSPlaybackStatus.COMPLETED.value):
        raise ValueError("success=True requires status='completed'")

    if cancelled and normalized_status != (TTSPlaybackStatus.CANCELLED.value):
        raise ValueError("cancelled=True requires status='cancelled'")

    for result in results:
        if isinstance(
            result,
            TTSCompletionResult,
        ):
            result.publish(
                success=success,
                cancelled=cancelled,
                status=normalized_status,
                error_code=error_code,
                error=error,
                details=details,
            )


@dataclass
class TTSMergeRequest:
    text: str
    voice: str
    speed: float

    done_results: List[TTSCompletionResult] = field(default_factory=list)

    arrival_time: float = field(default_factory=time.monotonic)


class TTSMergeBuffer:
    """
    智能合并缓冲区：
    - 在合并窗口内的请求自动拼接
    - 超出窗口或大小限制时立即刷新
    - 自动选择最佳断句点
    """

    def __init__(self, merge_window: float = 0.5, max_size: int = 3000):
        self._lock = threading.Lock()
        self._buffer: List[TTSMergeRequest] = []
        self._timer: Optional[threading.Timer] = None
        self._merge_window = merge_window
        self._max_size = max_size
        self._output_queue: queue.Queue = TTS_TEXT_QUEUE

    def add(
        self,
        text: str,
        voice: str,
        speed: float,
        done_result: Optional[TTSCompletionResult] = None,
    ):
        normalized_text = str(text or "").strip()

        if not normalized_text:
            if done_result is not None:
                complete_tts_results(
                    done_result,
                    success=True,
                    cancelled=False,
                    status=(TTSPlaybackStatus.COMPLETED.value),
                    details={
                        "empty_input": True,
                    },
                )
            return
        with self._lock:
            req = TTSMergeRequest(
                text=normalized_text,
                voice=voice,
                speed=speed,
                arrival_time=time.monotonic(),
            )

            if done_result is not None:
                req.done_results.append(done_result)

            self._buffer.append(req)

            # 检查是否需要立即刷新
            total_size = sum(len(r.text) for r in self._buffer)
            should_flush = total_size >= self._max_size

            if should_flush:
                _tts_log.debug(
                    f"TTS merge buffer reached size limit ({total_size} chars), flushing"
                )
                self._flush_locked()
            else:
                # 重置定时器
                self._reset_timer_locked()

    def _reset_timer_locked(self):
        """在锁内重置定时器"""
        if self._timer:
            self._timer.cancel()

        self._timer = threading.Timer(self._merge_window, self._on_timer_expired)
        self._timer.daemon = True
        self._timer.start()

    def _on_timer_expired(self):
        """定时器到期，刷新缓冲区"""
        with self._lock:
            if self._buffer:
                _tts_log.debug(
                    f"TTS merge timer expired, flushing {len(self._buffer)} items"
                )
                self._flush_locked()

    def _flush_locked(self):
        """在锁内刷新缓冲区到输出队列"""
        if not self._buffer:
            return

        # 取消定时器
        if self._timer:
            self._timer.cancel()
            self._timer = None

        # 按 voice 和 speed 分组
        groups: Dict[tuple, List[TTSMergeRequest]] = {}
        for req in self._buffer:
            key = (req.voice, req.speed)
            if key not in groups:
                groups[key] = []
            groups[key].append(req)

        # 处理每个分组
        for (voice, speed), requests in groups.items():
            # 合并文本
            combined_text = " ".join(r.text for r in requests)

            # 收集所有 done_results
            done_results = []

            for req in requests:
                done_results.extend(req.done_results)

            # 智能断句
            chunks = _m_ve_audio_utils.chunk_text(combined_text, MAX_CHUNK_LENGTH)

            if not chunks:
                complete_tts_results(
                    done_results,
                    success=True,
                    cancelled=False,
                    status=(TTSPlaybackStatus.COMPLETED.value),
                    details={
                        "empty_input": True,
                    },
                )
                continue

            # Move chunks into the serial TTS queue.
            #
            # done_results are carried only by the final chunk. If an
            # intermediate chunk is dropped, do not release synchronous
            # waiters here: the final queued item remains the terminal
            # carrier and will publish PARTIAL only after its own playback
            # reaches a terminal state.
            dropped_chunk_count = 0
            enqueued_chunk_count = 0

            for i, chunk in enumerate(chunks):
                is_final_chunk = i == len(chunks) - 1

                if is_final_chunk and done_results:
                    final_item = {
                        "text": chunk,
                        "voice": voice,
                        "speed": speed,
                        "done_results": done_results,
                    }

                    if dropped_chunk_count > 0:
                        final_item["prequeue_partial"] = {
                            "error_code": ("tts_intermediate_chunk_dropped"),
                            "error": (
                                "One or more intermediate TTS chunks were dropped"
                            ),
                            "dropped_chunks": (dropped_chunk_count),
                            # Include the final chunk that is about
                            # to be queued successfully.
                            "enqueued_chunks": (enqueued_chunk_count + 1),
                        }

                    try:
                        self._output_queue.put_nowait(final_item)

                    except queue.Full:
                        _tts_log.warning(
                            "TTS output queue full, dropping final chunk: %s...",
                            chunk[:50],
                        )

                        terminal_status = (
                            TTSPlaybackStatus.PARTIAL
                            if enqueued_chunk_count > 0
                            else TTSPlaybackStatus.UNAVAILABLE
                        )

                        complete_tts_results(
                            done_results,
                            success=False,
                            cancelled=False,
                            status=(terminal_status.value),
                            error_code=("tts_final_chunk_dropped"),
                            error=(
                                "TTS output queue was full; the final chunk was dropped"
                            ),
                            details={
                                "enqueued_chunks": (enqueued_chunk_count),
                                "dropped_chunks": (dropped_chunk_count + 1),
                                "final_chunk_dropped": True,
                            },
                        )

                    else:
                        enqueued_chunk_count += 1

                    continue

                # Intermediate chunk, or an asynchronous group that
                # has no synchronous done_results terminal carrier.
                try:
                    self._output_queue.put_nowait(
                        {
                            "text": chunk,
                            "voice": voice,
                            "speed": speed,
                        }
                    )

                except queue.Full:
                    dropped_chunk_count += 1

                    _tts_log.warning(
                        "TTS output queue full, dropping chunk: %s...",
                        chunk[:50],
                    )

                else:
                    enqueued_chunk_count += 1

        self._buffer = []

    def flush_immediate(self) -> int:
        """
        Immediately move all buffered requests into the output queue.

        Returns the number of buffered requests that were processed.
        """
        with self._lock:
            if self._timer:
                self._timer.cancel()
                self._timer = None

            buffered_count = len(self._buffer)

            _tts_log.debug(
                "Immediate TTS merge flush requested: buffered_requests=%d",
                buffered_count,
            )

            self._flush_locked()

            return buffered_count

    def clear(self) -> int:
        """清空尚未刷入播放队列的合并缓冲区，并释放等待者"""
        with self._lock:
            if self._timer:
                self._timer.cancel()
                self._timer = None

            cleared = 0
            for req in self._buffer:
                complete_tts_results(
                    req.done_results,
                    success=False,
                    cancelled=True,
                    status=(TTSPlaybackStatus.CANCELLED.value),
                    error_code=("tts_cleared_before_playback_queue"),
                    error=(
                        "TTS request was cleared before entering the playback queue"
                    ),
                )

                cleared += 1

            self._buffer = []
            return cleared


# 全局合并缓冲区
tts_merge_buffer = TTSMergeBuffer(
    merge_window=TTS_MERGE_WINDOW, max_size=TTS_MERGE_MAX_SIZE
)


@dataclass(slots=True)
class TTSFetchOutcome:
    _lock: threading.Lock = field(
        default_factory=threading.Lock,
        repr=False,
    )

    completed: bool = False
    cancelled: bool = False
    error_code: Optional[str] = None
    error: Optional[str] = None

    def publish_failure(
        self,
        *,
        error_code: str,
        error: str,
    ) -> None:
        with self._lock:
            if self.completed or self.cancelled or self.error_code is not None:
                return

            self.error_code = error_code
            self.error = error

    def publish_completed(self) -> None:
        with self._lock:
            if self.cancelled or self.error_code is not None:
                return
            self.completed = True

    def snapshot(self):
        with self._lock:
            return (
                self.completed,
                self.cancelled,
                self.error_code,
                self.error,
            )

    def publish_cancelled(self) -> None:
        with self._lock:
            if self.completed or self.error_code is not None:
                return

            self.cancelled = True


@dataclass(slots=True)
class PendingOutputClose:
    stream: Any
    context: Optional[AudioCallbackContext]

    attempts: int = 0
    last_error: Optional[str] = None
    first_failed_at: float = field(default_factory=time.monotonic)


OUTPUT_STREAM_PENDING_CLOSE: Optional[PendingOutputClose] = None


class CancellationToken:
    """统一的取消令牌，用于跨组件取消操作"""

    def __init__(self, name: str = "unnamed"):
        self.name = name
        self._cancelled = threading.Event()
        self._created_at = time.monotonic()

    def cancel(self):
        """设置取消标志"""
        if not self._cancelled.is_set():
            _tts_log.debug(f"🛑 CancellationToken '{self.name}' cancelled")
            self._cancelled.set()

    def is_cancelled(self) -> bool:
        """检查是否已取消"""
        return self._cancelled.is_set()

    def wait(self, timeout: Optional[float] = None) -> bool:
        """等待取消，返回 True 表示已取消"""
        return self._cancelled.wait(timeout)

    def reset(self):
        """重置取消标志"""
        self._cancelled.clear()


class GlobalCancelManager:
    """全局取消管理器"""

    def __init__(self):
        self._lock = threading.RLock()
        self._global_token: Optional[CancellationToken] = None
        self._double_press_detected = False
        self._last_press_time = 0.0
        self._cancel_pending = False
        self._active_ffmpeg_processes: List[
            subprocess.Popen
        ] = []  # 🔧 跟踪活跃的 ffmpeg 进程

    def _kill_all_ffmpeg(self):
        """立即终止所有活跃的 ffmpeg 进程。

        Copy the process list while holding the lock, then kill outside the lock.
        This avoids holding the global cancel lock while doing external process IO.
        """
        with self._lock:
            procs = self._active_ffmpeg_processes[:]
            self._active_ffmpeg_processes.clear()

        for proc in procs:
            try:
                if proc.poll() is None:
                    _audio_log.debug(f"强制终止 ffmpeg 进程 (PID: {proc.pid})")
                    proc.kill()
            except Exception:
                pass

    def kill_all_ffmpeg(self):
        """Public wrapper for terminating all tracked ffmpeg processes."""
        self._kill_all_ffmpeg()

    def register_ffmpeg(self, process: subprocess.Popen):
        """注册 ffmpeg 进程"""
        with self._lock:
            self._active_ffmpeg_processes.append(process)

    def unregister_ffmpeg(self, process: subprocess.Popen):
        """取消注册 ffmpeg 进程"""
        with self._lock:
            if process in self._active_ffmpeg_processes:
                self._active_ffmpeg_processes.remove(process)

    def is_cancel_requested(self) -> bool:
        with self._lock:
            return self._cancel_pending

    def consume_cancel(self) -> CancellationToken:
        """
        原子地消费当前取消请求。

        旧 token 保持 cancelled，确保仍持有旧 token 的线程
        不会因为后续播放开始而重新变成未取消状态。
        """
        with self._lock:
            old_token = self._global_token

            if old_token is not None:
                old_token.cancel()

            self._cancel_pending = False
            self._double_press_detected = False
            self._last_press_time = 0.0

            self._global_token = CancellationToken("global_cancel")
            return self._global_token

    def get_token(self) -> CancellationToken:
        with self._lock:
            if not self._global_token:
                self._global_token = CancellationToken("global_cancel")
            return self._global_token

    def start_tts_operation(self) -> CancellationToken:
        """为一次新的 TTS 播放创建干净的取消令牌。"""
        with self._lock:
            if self._cancel_pending:
                if not self._global_token:
                    self._global_token = CancellationToken("tts_cancelled")
                self._global_token.cancel()
            else:
                self._global_token = CancellationToken("tts_playback")
            return self._global_token

    def clear_queue(self, queue_obj: queue.Queue) -> int:
        cleared = 0
        while not queue_obj.empty():
            try:
                item = queue_obj.get_nowait()
                if isinstance(item, dict):
                    complete_tts_results(
                        item.get(
                            "done_results",
                            [],
                        ),
                        success=False,
                        cancelled=True,
                        status=(TTSPlaybackStatus.CANCELLED.value),
                        error_code=("tts_cleared_before_playback_queue"),
                        error=("TTS item was cleared before playback"),
                    )
                try:
                    queue_obj.task_done()
                except ValueError:
                    pass
                cleared += 1
            except queue.Empty:
                break
        return cleared

    def finish_tts_operation(
        self,
        token: CancellationToken,
    ) -> bool:
        """
        Finish one TTS operation only if it still owns the
        manager's current token.

        Never clear the old token's Event. Threads retaining
        the old token must continue observing cancellation.
        """
        with self._lock:
            if self._global_token is not token:
                _tts_log.debug("finish_tts_operation skipped: token identity mismatch")
                return False

            self._double_press_detected = False
            self._last_press_time = 0.0
            self._cancel_pending = False

            self._global_token = CancellationToken("tts_idle")
            return True

    def reset(self):
        with self._lock:
            self._double_press_detected = False
            self._last_press_time = 0
            self._cancel_pending = False
            if self._global_token:
                self._global_token.reset()


# 全局取消管理器实例
cancel_manager = GlobalCancelManager()


def reset_question_recording_state():
    pass
    pass
    pass
    pass

    timer = None

    with QUESTION_RECORDING_LOCK:
        _m_ve_core_config.QUESTION_RECORDING_GENERATION += 1
        _m_ve_core_config.QUESTION_RECORDING_ACTIVE = False
        _m_ve_core_config.QUESTION_RECORDING_LAST_ESC_AT = 0.0

        timer = _m_ve_core_config.QUESTION_RECORDING_ESC_TIMER
        _m_ve_core_config.QUESTION_RECORDING_ESC_TIMER = None

        QUESTION_RECORDING_STOP.clear()
        QUESTION_RECORDING_SKIP.clear()
        QUESTION_RECORDING_CANCEL_ALL.clear()

    if timer is not None:
        try:
            timer.cancel()
        except Exception:
            pass


def _audio_shutdown_closed(
    *,
    consumer_stopped: bool,
    async_loop_stopped: bool,
    route_monitor_stopped: bool,
    stream_closed: bool,
) -> bool:
    """
    Return whether all AudioRuntime-owned shutdown
    resources have reached terminal closure.
    """
    return (
        consumer_stopped
        and async_loop_stopped
        and route_monitor_stopped
        and stream_closed
    )

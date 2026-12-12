from __future__ import annotations

import numpy as np
import queue
import threading
import time

from ve.testing.registry import selftest
from ve.audio.state_machine import (
    AudioCallbackContext,
    AudioCallbackFault,
    AudioFaultCode,
    AudioItem,
    AudioItemKind,
    AudioPlaybackFence,
    AudioRuntime,
    AudioRuntimePhase,
    CallbackFaultDecision,
    GlobalCancelManager,
    TTSPlaybackStatus,
    _callback_finish_consumed,
    _callback_finish_discarded,
    _audio_shutdown_closed,
    _publish_callback_fault,
)
from ve.audio.route_monitor import (
    _get_audio_generation,
    _put_global_audio_item,
    clear_global_audio_queue,
)
from ve.core.config import GLOBAL_AUDIO_QUEUE


@selftest(domain="audio.state_machine", inline=True)
def test_old_operation_cleanup_cannot_clear_new_cancel():
    manager = GlobalCancelManager()

    t1 = manager.start_tts_operation()
    t1.cancel()

    t2 = manager.start_tts_operation()
    t2.cancel()

    assert t2.is_cancelled()

    assert manager.finish_tts_operation(t1) is False

    assert manager.get_token() is t2
    assert t2.is_cancelled()


@selftest(domain="audio.state_machine", inline=True)
def test_current_operation_finish_rotates_token():
    manager = GlobalCancelManager()

    t1 = manager.start_tts_operation()
    t1.cancel()

    assert manager.finish_tts_operation(t1) is True

    t2 = manager.get_token()

    assert t2 is not t1
    assert not t2.is_cancelled()

    # 持有旧引用的线程仍然必须看到取消
    assert t1.is_cancelled()


@selftest(domain="audio.state_machine", inline=True)
def test_callback_fault_is_accepted_once():
    runtime = _make_audio_runtime_for_test(
        phase=AudioRuntimePhase.READY,
        stream_epoch=5,
    )

    fault = AudioCallbackFault(
        sequence=10,
        source_stream_epoch=5,
        code=AudioFaultCode.CALLBACK_STATUS,
        reason="xrun",
        observed_at=time.monotonic(),
    )

    first = runtime.claim_callback_fault(
        fault,
        accepted_target=(AudioRuntimePhase.RECOVERING),
        reason="self-test fault",
    )

    second = runtime.claim_callback_fault(
        fault,
        accepted_target=(AudioRuntimePhase.RECOVERING),
        reason="duplicate self-test fault",
    )

    assert first is (CallbackFaultDecision.ACCEPTED)
    assert second is CallbackFaultDecision.NONE
    assert runtime.phase is (AudioRuntimePhase.RECOVERING)
    assert runtime.last_seen_callback_fault_sequence == 10
    assert runtime.last_accepted_callback_fault_sequence == 10
    assert runtime.accepted_fault is fault


@selftest(domain="audio.state_machine", inline=True)
def test_old_stream_fault_is_seen_not_accepted():
    runtime = _make_audio_runtime_for_test(
        phase=AudioRuntimePhase.READY,
        stream_epoch=5,
    )

    late = AudioCallbackFault(
        sequence=11,
        source_stream_epoch=4,
        code=AudioFaultCode.CALLBACK_STATUS,
        reason="late old callback",
        observed_at=time.monotonic(),
    )

    decision = runtime.claim_callback_fault(
        late,
        accepted_target=(AudioRuntimePhase.RECOVERING),
        reason="self-test stale fault",
    )

    assert decision is CallbackFaultDecision.STALE
    assert runtime.phase is AudioRuntimePhase.READY
    assert runtime.last_seen_callback_fault_sequence == 11
    assert runtime.last_accepted_callback_fault_sequence == 0
    assert runtime.accepted_fault is None


@selftest(domain="audio.state_machine", inline=True)
def test_future_stream_fault_is_invariant():
    runtime = _make_audio_runtime_for_test(
        phase=AudioRuntimePhase.READY,
        stream_epoch=5,
    )

    future = AudioCallbackFault(
        sequence=12,
        source_stream_epoch=6,
        code=(AudioFaultCode.STREAM_EPOCH_INVARIANT),
        reason="future callback epoch",
        observed_at=time.monotonic(),
    )

    decision = runtime.claim_callback_fault(
        future,
        accepted_target=(AudioRuntimePhase.RECOVERING),
        reason="self-test future fault",
    )

    assert decision is (CallbackFaultDecision.INVARIANT)
    assert runtime.phase is AudioRuntimePhase.READY
    assert runtime.last_seen_callback_fault_sequence == 12
    assert runtime.last_accepted_callback_fault_sequence == 0


@selftest(domain="audio.state_machine", inline=True)
def test_recovering_absorbs_new_fault():
    runtime = _make_audio_runtime_for_test(
        phase=AudioRuntimePhase.RECOVERING,
        stream_epoch=7,
    )

    state_sequence_before = runtime.state_sequence

    fault = AudioCallbackFault(
        sequence=20,
        source_stream_epoch=7,
        code=AudioFaultCode.CALLBACK_STATUS,
        reason="fault during recovery",
        observed_at=time.monotonic(),
    )

    decision = runtime.claim_callback_fault(
        fault,
        accepted_target=(AudioRuntimePhase.RECOVERING),
        reason="self-test absorbed fault",
    )

    assert decision is (CallbackFaultDecision.ABSORBED)
    assert runtime.phase is (AudioRuntimePhase.RECOVERING)
    assert runtime.state_sequence == (state_sequence_before)
    assert runtime.accepted_fault is fault


@selftest(domain="audio.state_machine", inline=True)
def test_audio_item_terminal_is_idempotent():
    fence = AudioPlaybackFence()

    item = AudioItem(
        kind=AudioItemKind.END,
        playback_epoch=3,
        payload=fence,
    )

    assert (
        item.finish_discarded(
            "self-test discard",
            status=TTSPlaybackStatus.CANCELLED,
        )
        is True
    )

    assert item.finish_consumed() is False

    assert item.terminal
    assert item.discarded
    assert not item.consumed
    assert fence.event.is_set()
    assert fence.status is (TTSPlaybackStatus.CANCELLED)


@selftest(domain="audio.state_machine", inline=True)
def test_audio_item_telemetry_counts_first_finish_only():
    context = AudioCallbackContext(stream_epoch=1)

    item = AudioItem(
        kind=AudioItemKind.AUDIO,
        playback_epoch=1,
        payload=np.zeros(
            8,
            dtype=np.float32,
        ),
    )

    before = context.discarded_items

    _callback_finish_discarded(
        context,
        item,
        "first discard",
        remaining_frames=8,
    )

    _callback_finish_discarded(
        context,
        item,
        "duplicate discard",
        remaining_frames=8,
    )

    assert context.discarded_items == before + 1
    assert context.discarded_frames == 8


@selftest(domain="audio.state_machine", inline=True)
def test_plain_cancel_changes_only_playback_epoch():
    runtime = _make_audio_runtime_for_test(
        phase=AudioRuntimePhase.READY,
        playback_epoch=4,
        stream_epoch=9,
    )

    new_playback_epoch = runtime.advance_playback_epoch("self-test cancel")

    assert new_playback_epoch == 5
    assert runtime.playback_epoch == 5
    assert runtime.stream_epoch == 9


@selftest(domain="audio.state_machine", inline=True)
def test_stream_recreate_changes_stream_epoch():
    runtime = _make_audio_runtime_for_test(
        phase=AudioRuntimePhase.RECOVERING,
        playback_epoch=4,
        stream_epoch=9,
    )

    new_stream_epoch = runtime.reserve_stream_epoch("self-test candidate")

    assert new_stream_epoch == 10
    assert runtime.stream_epoch == 10
    assert runtime.playback_epoch == 4


@selftest(domain="audio.state_machine", inline=True)
def test_queue_clear_releases_end_fence():
    while True:
        try:
            GLOBAL_AUDIO_QUEUE.get_nowait()
        except queue.Empty:
            break

    epoch = _get_audio_generation()
    fence = AudioPlaybackFence()
    item = AudioItem(
        kind=AudioItemKind.END,
        playback_epoch=epoch,
        payload=fence,
    )

    GLOBAL_AUDIO_QUEUE.put_nowait(item)

    clear_global_audio_queue(
        "self-test queue clear",
        fence_status=(TTSPlaybackStatus.CANCELLED),
    )

    assert fence.event.is_set()
    assert fence.status is (TTSPlaybackStatus.CANCELLED)
    assert item.terminal
    assert item.discarded


@selftest(domain="audio.state_machine", inline=True)
def test_end_item_releases_playback_fence():
    fence = AudioPlaybackFence()

    item = AudioItem(
        kind=AudioItemKind.END,
        playback_epoch=1,
        payload=fence,
    )

    context = AudioCallbackContext(
        stream_epoch=1,
    )

    _callback_finish_consumed(
        context,
        item,
    )

    assert item.terminal
    assert item.consumed
    assert fence.event.is_set()
    assert fence.status is (TTSPlaybackStatus.COMPLETED)


@selftest(domain="audio.state_machine", inline=True)
def test_old_callback_context_cannot_replace_current_fault():
    old_context = AudioCallbackContext(stream_epoch=4)
    new_context = AudioCallbackContext(stream_epoch=5)

    _publish_callback_fault(
        new_context,
        AudioFaultCode.CALLBACK_STATUS,
        "new stream fault",
    )

    current_fault = new_context.latest_fault
    assert current_fault is not None

    _publish_callback_fault(
        old_context,
        AudioFaultCode.CALLBACK_STATUS,
        "late old stream fault",
    )

    assert new_context.latest_fault is current_fault
    old_fault = old_context.latest_fault
    assert old_fault is not None
    assert old_fault is not current_fault
    assert old_fault.source_stream_epoch == 4
    assert current_fault.source_stream_epoch == 5


@selftest(domain="audio.state_machine", inline=True)
def test_pcm_queue_rejects_legacy_tuple():
    epoch = _get_audio_generation()

    legacy_item = (
        "audio",
        epoch,
        np.zeros(
            8,
            dtype=np.float32,
        ),
    )

    try:
        _put_global_audio_item(
            legacy_item,  # pyright: ignore[reportArgumentType]
            generation=epoch,
            is_cancelled=lambda: False,
        )
    except TypeError as exc:
        assert "must submit an AudioItem" in str(exc)
    else:
        raise AssertionError("Legacy PCM tuple was accepted")


@selftest(domain="audio.state_machine", inline=True)
def test_end_item_requires_playback_fence():
    epoch = _get_audio_generation()

    invalid_end = AudioItem(
        kind=AudioItemKind.END,
        playback_epoch=epoch,
        payload=threading.Event(),
    )

    try:
        _put_global_audio_item(
            invalid_end,
            generation=epoch,
            is_cancelled=lambda: False,
        )
    except TypeError as exc:
        assert "AudioPlaybackFence" in str(exc)
    else:
        raise AssertionError("END item accepted a legacy Event")


def _make_audio_runtime_for_test(
    *,
    phase: AudioRuntimePhase = (AudioRuntimePhase.READY),
    playback_epoch: int = 0,
    stream_epoch: int = 1,
) -> AudioRuntime:
    runtime = AudioRuntime()
    runtime.phase = phase
    runtime.playback_epoch = playback_epoch
    runtime.stream_epoch = stream_epoch
    return runtime


@selftest(domain="audio.state_machine", inline=True)
def test_audio_shutdown_requires_all_resources_closed():
    assert _audio_shutdown_closed(
        consumer_stopped=True,
        async_loop_stopped=True,
        route_monitor_stopped=True,
        stream_closed=True,
    )

    assert not _audio_shutdown_closed(
        consumer_stopped=False,
        async_loop_stopped=True,
        route_monitor_stopped=True,
        stream_closed=True,
    )

    assert not _audio_shutdown_closed(
        consumer_stopped=True,
        async_loop_stopped=False,
        route_monitor_stopped=True,
        stream_closed=True,
    )

    assert not _audio_shutdown_closed(
        consumer_stopped=True,
        async_loop_stopped=True,
        route_monitor_stopped=False,
        stream_closed=True,
    )

    assert not _audio_shutdown_closed(
        consumer_stopped=True,
        async_loop_stopped=True,
        route_monitor_stopped=True,
        stream_closed=False,
    )

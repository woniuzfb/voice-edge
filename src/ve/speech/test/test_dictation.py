from __future__ import annotations

import queue
import subprocess
import threading
import time

from ve.testing.registry import selftest
from ve.core.paths import _ve_patch_global
import ve.audio.edge_tts_engine as _m_ve_audio_edge_tts_engine
from ve.audio.state_machine import TTSMergeRequest
import ve.core.config as _m_ve_core_config
from ve.core.config import (
    QUESTION_RECORDING_CANCEL_ALL,
    QUESTION_RECORDING_SKIP,
    QUESTION_RECORDING_STOP,
)
from ve.speech.dictation import (
    _begin_question_recording_session,
    _end_question_recording_session,
    _handle_enter_during_question_recording,
    _handle_escape_during_question_recording,
)
from ve.speech.hotkeys import (
    _handle_escape_keydown_global,
    _has_active_global_esc_target,
)
from ve.speech.hud import hud
import ve.voice_chat.subsystem as _m_ve_voice_chat_subsystem


@selftest(domain="speech.dictation", inline=True)
def test_question_recording_single_escape_skips():
    orig_window = _m_ve_core_config.ESC_DOUBLE_TAP_WINDOW
    _ve_patch_global("ESC_DOUBLE_TAP_WINDOW", 0.08)
    generation = _begin_question_recording_session()

    try:
        assert _handle_escape_during_question_recording()

        assert QUESTION_RECORDING_SKIP.wait(timeout=0.5)
        assert not QUESTION_RECORDING_CANCEL_ALL.is_set()

    finally:
        _end_question_recording_session(generation)
        _ve_patch_global("ESC_DOUBLE_TAP_WINDOW", orig_window)


@selftest(domain="speech.dictation", inline=True)
def test_question_recording_double_escape_cancels_all():
    orig_window = _m_ve_core_config.ESC_DOUBLE_TAP_WINDOW
    _ve_patch_global("ESC_DOUBLE_TAP_WINDOW", 0.08)
    generation = _begin_question_recording_session()

    try:
        assert _handle_escape_during_question_recording()

        time.sleep(0.01)

        assert _handle_escape_during_question_recording()

        assert QUESTION_RECORDING_CANCEL_ALL.is_set()
        assert not QUESTION_RECORDING_SKIP.is_set()

        time.sleep(0.08 + 0.04)

        # Pending single-ESC timer must remain cancelled.
        assert not QUESTION_RECORDING_SKIP.is_set()

    finally:
        _end_question_recording_session(generation)
        _ve_patch_global("ESC_DOUBLE_TAP_WINDOW", orig_window)


@selftest(domain="speech.dictation", inline=True)
def test_question_recording_enter_stops():
    generation = _begin_question_recording_session()

    try:
        assert _handle_enter_during_question_recording()

        assert QUESTION_RECORDING_STOP.is_set()
        assert not QUESTION_RECORDING_SKIP.is_set()
        assert not QUESTION_RECORDING_CANCEL_ALL.is_set()

    finally:
        _end_question_recording_session(generation)


@selftest(domain="speech.dictation", inline=True)
def test_global_double_escape_idle_no_side_effects():
    orig_window = _m_ve_core_config.ESC_DOUBLE_TAP_WINDOW
    orig_last_tap = _m_ve_core_config._last_esc_tap_at
    orig_suppress = _m_ve_core_config._suppress_esc_until
    orig_is_speaking = _m_ve_core_config.IS_SPEAKING
    orig_cancel_event = _m_ve_core_config.CURRENT_CANCEL_EVENT
    orig_question_active = _m_ve_core_config.QUESTION_RECORDING_ACTIVE
    orig_dictation_state = _m_ve_core_config._dictation_state
    orig_preempt_was_set = _m_ve_core_config._TTS_PREEMPT_KWS.is_set()
    orig_voice_chat = _m_ve_voice_chat_subsystem._voice_chat_subsystem
    orig_stop_tts = _m_ve_audio_edge_tts_engine.stop_tts_immediately
    orig_hud_hide = hud.hide_visual_only
    orig_thread_cls = threading.Thread

    stop_reasons: list[str] = []
    stop_called = threading.Event()
    hud_hide_calls: list[int] = []
    started_thread_names: list[str] = []

    def _fake_stop_tts(reason: str = "unknown") -> None:
        stop_reasons.append(reason)
        stop_called.set()

    def _fake_hud_hide() -> None:
        hud_hide_calls.append(1)

    class _RecordingThread(orig_thread_cls):
        def start(self) -> None:
            started_thread_names.append(self.name)
            super().start()

    merge_buf = _m_ve_audio_edge_tts_engine.tts_merge_buffer
    cancel_mgr = _m_ve_audio_edge_tts_engine.cancel_manager
    with merge_buf._lock:
        saved_merge_items = list(merge_buf._buffer)
        merge_buf._buffer.clear()
    with cancel_mgr._lock:
        saved_ffmpeg_procs = list(cancel_mgr._active_ffmpeg_processes)
        cancel_mgr._active_ffmpeg_processes.clear()

    _ve_patch_global("ESC_DOUBLE_TAP_WINDOW", 0.45)
    _ve_patch_global("stop_tts_immediately", _fake_stop_tts)
    _ve_patch_global("_voice_chat_subsystem", None)
    hud.hide_visual_only = _fake_hud_hide
    threading.Thread = _RecordingThread

    try:
        with _m_ve_core_config.QUESTION_RECORDING_LOCK:
            _m_ve_core_config.QUESTION_RECORDING_ACTIVE = False
        with _m_ve_core_config._dictation_state_lock:
            _m_ve_core_config._dictation_state = "idle"
        with _m_ve_core_config.CURRENT_CANCEL_LOCK:
            _m_ve_core_config.IS_SPEAKING = False
            _m_ve_core_config.CURRENT_CANCEL_EVENT = None
        _m_ve_core_config._TTS_PREEMPT_KWS.clear()
        _m_ve_core_config._last_esc_tap_at = 0.0
        _m_ve_core_config._suppress_esc_until = 0.0

        assert not _has_active_global_esc_target()

        # Idle double-tap Esc: both presses pass through with zero side effects.
        assert _handle_escape_keydown_global() is False
        assert _m_ve_core_config._last_esc_tap_at == 0.0
        assert _m_ve_core_config._suppress_esc_until == 0.0

        time.sleep(0.01)

        assert _handle_escape_keydown_global() is False
        assert _m_ve_core_config._last_esc_tap_at == 0.0
        assert _m_ve_core_config._suppress_esc_until == 0.0
        assert "EscDoubleTapCancel" not in started_thread_names
        assert stop_reasons == []
        assert hud_hide_calls == []

        # Idle single Esc followed by switching to active state within window
        # must NOT combine with the idle tap into a false double-tap.
        assert _handle_escape_keydown_global() is False
        assert _m_ve_core_config._last_esc_tap_at == 0.0

        with _m_ve_core_config.CURRENT_CANCEL_LOCK:
            _m_ve_core_config.IS_SPEAKING = True

        time.sleep(0.01)

        assert _handle_escape_keydown_global() is False
        assert _m_ve_core_config._last_esc_tap_at > 0.0
        assert _m_ve_core_config._suppress_esc_until == 0.0
        assert "EscDoubleTapCancel" not in started_thread_names
        assert stop_reasons == []

        # Second Esc while active within window now triggers cancellation.
        time.sleep(0.01)
        assert _handle_escape_keydown_global() is True
        assert _m_ve_core_config._suppress_esc_until > 0.0
        assert stop_called.wait(timeout=1.0)
        assert stop_reasons == ["double_esc"]
        assert "EscDoubleTapCancel" in started_thread_names
    finally:
        threading.Thread = orig_thread_cls
        hud.hide_visual_only = orig_hud_hide
        _ve_patch_global("stop_tts_immediately", orig_stop_tts)
        _ve_patch_global("_voice_chat_subsystem", orig_voice_chat)
        _ve_patch_global("ESC_DOUBLE_TAP_WINDOW", orig_window)
        with _m_ve_core_config.QUESTION_RECORDING_LOCK:
            _m_ve_core_config.QUESTION_RECORDING_ACTIVE = orig_question_active
        with _m_ve_core_config._dictation_state_lock:
            _m_ve_core_config._dictation_state = orig_dictation_state
        with _m_ve_core_config.CURRENT_CANCEL_LOCK:
            _m_ve_core_config.IS_SPEAKING = orig_is_speaking
            _m_ve_core_config.CURRENT_CANCEL_EVENT = orig_cancel_event
        if orig_preempt_was_set:
            _m_ve_core_config._TTS_PREEMPT_KWS.set()
        else:
            _m_ve_core_config._TTS_PREEMPT_KWS.clear()
        with merge_buf._lock:
            merge_buf._buffer[:] = saved_merge_items
        with cancel_mgr._lock:
            cancel_mgr._active_ffmpeg_processes[:] = saved_ffmpeg_procs
        _m_ve_core_config._last_esc_tap_at = orig_last_tap
        _m_ve_core_config._suppress_esc_until = orig_suppress


@selftest(domain="speech.dictation", inline=True)
def test_global_double_escape_idle_and_active_states():
    orig_window = _m_ve_core_config.ESC_DOUBLE_TAP_WINDOW
    orig_last_tap = _m_ve_core_config._last_esc_tap_at
    orig_suppress = _m_ve_core_config._suppress_esc_until
    orig_is_speaking = _m_ve_core_config.IS_SPEAKING
    orig_cancel_event = _m_ve_core_config.CURRENT_CANCEL_EVENT
    orig_question_active = _m_ve_core_config.QUESTION_RECORDING_ACTIVE
    orig_question_cancel_was_set = QUESTION_RECORDING_CANCEL_ALL.is_set()
    orig_dictation_state = _m_ve_core_config._dictation_state
    orig_dictation_cancel = _m_ve_core_config._dictation_cancel
    orig_dictation_stop = _m_ve_core_config._dictation_stop
    orig_dictation_submit = _m_ve_core_config._dictation_submit_after_insert
    orig_dictation_block = _m_ve_core_config._dictation_shortcut_block_until
    orig_preempt_was_set = _m_ve_core_config._TTS_PREEMPT_KWS.is_set()
    orig_voice_chat = _m_ve_voice_chat_subsystem._voice_chat_subsystem
    orig_stop_tts = _m_ve_audio_edge_tts_engine.stop_tts_immediately

    stop_reasons: list[str] = []
    stop_called = threading.Event()

    def _fake_stop_tts(reason: str = "unknown") -> None:
        stop_reasons.append(reason)
        stop_called.set()

    class _FakeVoiceChatSubsystem:
        def __init__(self) -> None:
            self._wake_dictation_active = threading.Event()
            self._wake_speaking_active = threading.Event()

    class _DummyPopen(subprocess.Popen[bytes]):
        def __init__(self) -> None:
            pass

    merge_buf = _m_ve_audio_edge_tts_engine.tts_merge_buffer
    cancel_mgr = _m_ve_audio_edge_tts_engine.cancel_manager
    with merge_buf._lock:
        saved_merge_items = list(merge_buf._buffer)
        merge_buf._buffer.clear()
    with cancel_mgr._lock:
        saved_ffmpeg_procs = list(cancel_mgr._active_ffmpeg_processes)
        cancel_mgr._active_ffmpeg_processes.clear()

    def _reset_esc_window() -> None:
        stop_reasons.clear()
        stop_called.clear()
        _m_ve_core_config._last_esc_tap_at = 0.0
        _m_ve_core_config._suppress_esc_until = 0.0

    def _assert_double_esc_triggers() -> None:
        _reset_esc_window()
        assert _has_active_global_esc_target() is True
        assert _handle_escape_keydown_global() is False
        time.sleep(0.01)
        assert _handle_escape_keydown_global() is True
        assert _m_ve_core_config._suppress_esc_until > 0.0
        assert stop_called.wait(timeout=1.0)
        assert stop_reasons == ["double_esc"]

    def _drain_queue(q: queue.Queue[object]) -> None:
        while True:
            try:
                q.get_nowait()
            except queue.Empty:
                break

    _ve_patch_global("ESC_DOUBLE_TAP_WINDOW", 0.45)
    _ve_patch_global("stop_tts_immediately", _fake_stop_tts)
    _ve_patch_global("_voice_chat_subsystem", None)

    try:
        with _m_ve_core_config.QUESTION_RECORDING_LOCK:
            _m_ve_core_config.QUESTION_RECORDING_ACTIVE = False
        QUESTION_RECORDING_CANCEL_ALL.clear()
        with _m_ve_core_config._dictation_state_lock:
            _m_ve_core_config._dictation_state = "idle"
        with _m_ve_core_config.CURRENT_CANCEL_LOCK:
            _m_ve_core_config.IS_SPEAKING = False
            _m_ve_core_config.CURRENT_CANCEL_EVENT = None
        _m_ve_core_config._TTS_PREEMPT_KWS.clear()

        assert _has_active_global_esc_target() is False

        # 1. IS_SPEAKING
        with _m_ve_core_config.CURRENT_CANCEL_LOCK:
            _m_ve_core_config.IS_SPEAKING = True
        try:
            _assert_double_esc_triggers()
        finally:
            with _m_ve_core_config.CURRENT_CANCEL_LOCK:
                _m_ve_core_config.IS_SPEAKING = False

        # 2. CURRENT_CANCEL_EVENT
        with _m_ve_core_config.CURRENT_CANCEL_LOCK:
            _m_ve_core_config.CURRENT_CANCEL_EVENT = threading.Event()
        try:
            _assert_double_esc_triggers()
        finally:
            with _m_ve_core_config.CURRENT_CANCEL_LOCK:
                _m_ve_core_config.CURRENT_CANCEL_EVENT = None

        # 3. _TTS_PREEMPT_KWS
        _m_ve_core_config._TTS_PREEMPT_KWS.set()
        try:
            _assert_double_esc_triggers()
        finally:
            _m_ve_core_config._TTS_PREEMPT_KWS.clear()

        # 4. TTS_TEXT_QUEUE non-empty
        _m_ve_core_config.TTS_TEXT_QUEUE.put_nowait(("selftest_text",))
        try:
            _assert_double_esc_triggers()
        finally:
            _drain_queue(_m_ve_core_config.TTS_TEXT_QUEUE)

        # 5. GLOBAL_AUDIO_QUEUE non-empty
        _m_ve_core_config.GLOBAL_AUDIO_QUEUE.put_nowait(("selftest_audio",))
        try:
            _assert_double_esc_triggers()
        finally:
            _drain_queue(_m_ve_core_config.GLOBAL_AUDIO_QUEUE)

        # 6. tts_merge_buffer non-empty
        with merge_buf._lock:
            merge_buf._buffer.append(
                TTSMergeRequest(text="selftest", voice="selftest_voice", speed=1.0)
            )
        try:
            _assert_double_esc_triggers()
        finally:
            with merge_buf._lock:
                merge_buf._buffer.clear()

        # 7. cancel_manager._active_ffmpeg_processes non-empty
        with cancel_mgr._lock:
            cancel_mgr._active_ffmpeg_processes.append(_DummyPopen())
        try:
            _assert_double_esc_triggers()
        finally:
            with cancel_mgr._lock:
                cancel_mgr._active_ffmpeg_processes.clear()

        # 8. voice_chat (_wake_dictation_active / _wake_speaking_active)
        fake_vc = _FakeVoiceChatSubsystem()
        _ve_patch_global("_voice_chat_subsystem", fake_vc)
        try:
            assert _has_active_global_esc_target() is False

            fake_vc._wake_dictation_active.set()
            _assert_double_esc_triggers()
            fake_vc._wake_dictation_active.clear()

            fake_vc._wake_speaking_active.set()
            _assert_double_esc_triggers()
            fake_vc._wake_speaking_active.clear()

            assert _has_active_global_esc_target() is False
        finally:
            _ve_patch_global("_voice_chat_subsystem", None)

        # 9. QUESTION_RECORDING_ACTIVE
        QUESTION_RECORDING_CANCEL_ALL.clear()
        with _m_ve_core_config.QUESTION_RECORDING_LOCK:
            _m_ve_core_config.QUESTION_RECORDING_ACTIVE = True
        try:
            _assert_double_esc_triggers()
            assert QUESTION_RECORDING_CANCEL_ALL.is_set()
        finally:
            with _m_ve_core_config.QUESTION_RECORDING_LOCK:
                _m_ve_core_config.QUESTION_RECORDING_ACTIVE = False
            QUESTION_RECORDING_CANCEL_ALL.clear()

        # 10. Dictation active: single Esc cancels immediately and is swallowed.
        _reset_esc_window()
        with _m_ve_core_config._dictation_state_lock:
            _m_ve_core_config._dictation_state = "recording"
            _m_ve_core_config._dictation_cancel = False
        try:
            assert _has_active_global_esc_target() is True
            assert _handle_escape_keydown_global() is True
            assert _m_ve_core_config._suppress_esc_until > 0.0

            deadline = time.monotonic() + 1.0
            while time.monotonic() < deadline:
                with _m_ve_core_config._dictation_state_lock:
                    if _m_ve_core_config._dictation_cancel:
                        break
                time.sleep(0.01)
            with _m_ve_core_config._dictation_state_lock:
                assert _m_ve_core_config._dictation_cancel is True
        finally:
            with _m_ve_core_config._dictation_state_lock:
                _m_ve_core_config._dictation_state = "idle"
                _m_ve_core_config._dictation_cancel = False
                _m_ve_core_config._dictation_stop = False
                _m_ve_core_config._dictation_submit_after_insert = False
    finally:
        _ve_patch_global("stop_tts_immediately", orig_stop_tts)
        _ve_patch_global("_voice_chat_subsystem", orig_voice_chat)
        _ve_patch_global("ESC_DOUBLE_TAP_WINDOW", orig_window)
        with _m_ve_core_config.QUESTION_RECORDING_LOCK:
            _m_ve_core_config.QUESTION_RECORDING_ACTIVE = orig_question_active
        if orig_question_cancel_was_set:
            QUESTION_RECORDING_CANCEL_ALL.set()
        else:
            QUESTION_RECORDING_CANCEL_ALL.clear()
        with _m_ve_core_config._dictation_state_lock:
            _m_ve_core_config._dictation_state = orig_dictation_state
            _m_ve_core_config._dictation_cancel = orig_dictation_cancel
            _m_ve_core_config._dictation_stop = orig_dictation_stop
            _m_ve_core_config._dictation_submit_after_insert = orig_dictation_submit
            _m_ve_core_config._dictation_shortcut_block_until = orig_dictation_block
        with _m_ve_core_config.CURRENT_CANCEL_LOCK:
            _m_ve_core_config.IS_SPEAKING = orig_is_speaking
            _m_ve_core_config.CURRENT_CANCEL_EVENT = orig_cancel_event
        if orig_preempt_was_set:
            _m_ve_core_config._TTS_PREEMPT_KWS.set()
        else:
            _m_ve_core_config._TTS_PREEMPT_KWS.clear()
        with merge_buf._lock:
            merge_buf._buffer[:] = saved_merge_items
        with cancel_mgr._lock:
            cancel_mgr._active_ffmpeg_processes[:] = saved_ffmpeg_procs
        _m_ve_core_config._last_esc_tap_at = orig_last_tap
        _m_ve_core_config._suppress_esc_until = orig_suppress

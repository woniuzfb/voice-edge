from __future__ import annotations
import subprocess
import numpy as np
from ve.speech.dictation import _run_apple_speech_dictation
from ve.speech.dictation import _press_enter_after_insert
from ve.speech.dictation import _insert_text_at_cursor
from ve.speech.dictation import _compute_hud_stream_delta
from ve.protocol.model_parser import strip_llm_artifacts
from ve.local_llm.worker import correct_text_sync
from ve.core.config import _hud_log
from ve.core.config import _audio_log
from ve.core.config import _app_log
from ve.core.config import WHISPER_SAMPLE_RATE
from ve.core.config import QUESTION_RECORDING_LOCK
from ve.core.config import QUESTION_RECORDING_CANCEL_ALL
from ve.core.config import MAX_RECORDING_SECONDS
from ve.core.config import MAX_LIVE_HUD_TEXT_CHARS
from ve.core.config import MAX_AUDIO_BUFFER_SIZE
from ve.core.config import GLOBAL_DICTATION_USE_APPLE_SPEECH
from ve.core.config import GLOBAL_DICTATION_SKIP_PORTAUDIO_PRECHECK_FOR_APPLE
from ve.core.config import GLOBAL_DICTATION_SILENT_FINALIZE
from ve.core.config import GLOBAL_DICTATION_SHOW_DONE
from ve.core.config import GLOBAL_DICTATION_PARTIAL_WINDOW_SECONDS
from ve.core.config import GLOBAL_DICTATION_PARTIAL_MIN_SECONDS
from ve.core.config import GLOBAL_DICTATION_PARTIAL_INTERVAL
from ve.core.config import GLOBAL_DICTATION_LIVE_HUD
from ve.core.config import GLOBAL_DICTATION_HUD_HEARTBEAT
from ve.core.config import GLOBAL_DICTATION_FIRST_PARTIAL_DELAY
from ve.core.config import GLOBAL_DICTATION_FINAL_CORRECT
from ve.core.config import GLOBAL_DICTATION_CORRECTION_MIN_CHARS
from ve.core.config import ESC_DOUBLE_TAP_WINDOW
from ve.core.config import DICTATION_LOCK
from ve.core.config import DICTATION_LOCALE_DEFAULT
from ve.core.config import AUDIO_INPUT_SAMPLE_RATE
from ve.audio.whisper import transcribe_audio_sync_live
from ve.audio.whisper import transcribe_audio_sync
from ve.audio.utils import resample_audio
from ve.audio.utils import check_audio_input_device
from ve.audio.utils import _open_audio_input_stream
import ve.audio.edge_tts_engine as _m_ve_audio_edge_tts_engine

from typing import (
    Optional,
)
import threading
import time

import ve.core.config as _m_ve_core_config
import ve.speech.dictation as _m_ve_speech_dictation
import ve.voice_chat.subsystem as _m_ve_voice_chat_subsystem
from ve.core.compat import (
    HAS_APPKIT,
    HAS_QUARTZ,
    NSEvent,
    NSSystemDefined,
    Quartz,
)
from ve.core.config import (
    CURRENT_APPLE_SPEECH_PROCESS_LOCK,
    DOUBLE_TAP_WINDOW,
    MAX_MODIFIER_TAP_DURATION,
    MEDIA_KEY_SUBTYPE,
    NX_KEYTYPE_MUTE,
    NX_KEYTYPE_NEXT,
    NX_KEYTYPE_PLAY,
    NX_KEYTYPE_PREVIOUS,
    NX_KEYTYPE_SOUND_DOWN,
    NX_KEYTYPE_SOUND_UP,
    SYNTHETIC_ENTER_EVENT_TAG,
    _MODIFIER_STATE_LOCK,
    _dictation_log,
    _dictation_state_lock,
    _keyboard_log,
)
from ve.speech.hud import hud


def _physical_key_down(keycode: int) -> bool:
    try:
        return bool(
            Quartz.CGEventSourceKeyState(  # pyright: ignore[reportAttributeAccessIssue, reportOptionalMemberAccess, reportArgumentType]
                Quartz.kCGEventSourceStateHIDSystemState,  # pyright: ignore[reportAttributeAccessIssue, reportOptionalMemberAccess, reportArgumentType]
                keycode,
            )
        )
    except Exception:
        return False


def _physical_ctrl_down() -> bool:
    return _physical_key_down(59) or _physical_key_down(62)  # left/right Ctrl


def _physical_option_down() -> bool:
    return _physical_key_down(58) or _physical_key_down(61)  # left/right Option


def _set_dictation_state(state: str):
    pass

    now = time.monotonic()
    _m_ve_core_config._dictation_state = state
    _m_ve_core_config._dictation_state_changed_at = now

    if state == "recording":
        _m_ve_core_config._dictation_started_at = now


def _is_current_dictation_generation(
    generation: Optional[int],
) -> bool:
    """
    Return whether a dictation worker still owns the active session.
    """
    if generation is None:
        return False

    with _dictation_state_lock:
        return generation == _m_ve_core_config._dictation_generation


def _force_reset_timed_out_dictation_locked(
    *,
    cooldown: float = 0.8,
) -> int:
    """
    Invalidate a timed-out dictation session.

    IMPORTANT:
    The caller must already hold _dictation_state_lock.

    Returns:
        The invalidated generation.
    """
    pass
    pass
    pass
    pass
    pass
    pass
    pass

    invalidated_generation = _m_ve_core_config._dictation_generation

    # Let an old non-Apple recording loop observe cancellation.
    _m_ve_core_config._dictation_cancel = True
    _m_ve_core_config._dictation_stop = False
    _m_ve_core_config._dictation_submit_after_insert = False

    # The old worker can no longer pass generation checks.
    _m_ve_core_config._dictation_generation += 1

    now = time.monotonic()

    _m_ve_core_config._dictation_state = "idle"
    _m_ve_core_config._dictation_state_changed_at = now

    _m_ve_core_config._dictation_shortcut_block_until = now + max(
        0.0,
        float(cooldown),
    )

    _dictation_log.warning(
        "Invalidated timed-out dictation: "
        "old_generation=%d "
        "new_generation=%d "
        "cooldown=%.2fs",
        invalidated_generation,
        _m_ve_core_config._dictation_generation,
        cooldown,
    )

    return invalidated_generation


def _reset_dictation_state(cooldown: float = 0.8, generation: Optional[int] = None):
    pass
    pass
    pass
    pass

    # Important:
    # An old dictation thread must not reset a newer dictation session.
    if generation is not None and generation != _m_ve_core_config._dictation_generation:
        _dictation_log.debug(
            f"Skip reset from stale dictation generation={generation}, current={_m_ve_core_config._dictation_generation}"
        )
        return

    _m_ve_core_config._dictation_state = "idle"
    _m_ve_core_config._dictation_cancel = False
    _m_ve_core_config._dictation_stop = False
    _m_ve_core_config._dictation_submit_after_insert = False
    _m_ve_core_config._dictation_state_changed_at = time.monotonic()
    _m_ve_core_config._dictation_shortcut_block_until = time.monotonic() + cooldown


def _dictation_processing_timed_out(timeout: float = 12.0) -> bool:
    with _dictation_state_lock:
        return (
            _m_ve_core_config._dictation_state == "processing"
            and time.monotonic() - _m_ve_core_config._dictation_state_changed_at
            > timeout
        )


def reset_tap_state():
    pass
    pass
    pass
    pass

    with _MODIFIER_STATE_LOCK:
        _m_ve_core_config._last_ctrl_tap_at = 0.0
        _m_ve_core_config._last_ctrl_opt_tap_at = 0.0
        _m_ve_core_config._modifier_down_since.clear()
        _m_ve_core_config._ctrl_tap_had_option.clear()
        _m_ve_core_config._suppress_plain_ctrl_until = (
            time.monotonic() + DOUBLE_TAP_WINDOW
        )
        _m_ve_core_config._last_esc_tap_at = 0.0
        _m_ve_core_config._suppress_esc_until = 0.0


def _toggle_dictation_from_hotkey(locale: str, label: str):
    """
    Start/stop dictation from keyboard hotkey.

    locale:
      - "en"
      - "zh"
    """
    pass
    pass
    pass

    now = time.monotonic()

    with _dictation_state_lock:
        # Ignore shortcut residue immediately after stop/cancel/reset.
        if now < _m_ve_core_config._dictation_shortcut_block_until:
            _keyboard_log.warning(
                f"{label} ignored because shortcut cooldown active "
                f"({_m_ve_core_config._dictation_shortcut_block_until - now:.2f}s left)"
            )
            return

        # Safety recovery: processing should not last forever.
        if _m_ve_core_config._dictation_state == "processing":
            elapsed = now - _m_ve_core_config._dictation_state_changed_at

            if elapsed > 12.0:
                _keyboard_log.warning(
                    "Dictation stuck in processing "
                    "for %.1fs; invalidating the "
                    "old session",
                    elapsed,
                )

                _force_reset_timed_out_dictation_locked(cooldown=0.8)

                # Do not start a new session in this same hotkey call.
                #
                # This gives the old recording/helper thread time to observe
                # cancellation or generation invalidation. The user may start
                # a new session after the short cooldown.
                return

            _keyboard_log.warning(
                "%s ignored because dictation state=processing",
                label,
            )

            return

        if _m_ve_core_config._dictation_state == "idle":
            if _m_ve_speech_dictation._apple_speech_process_is_running():
                with CURRENT_APPLE_SPEECH_PROCESS_LOCK:
                    previous_proc = _m_ve_core_config.CURRENT_APPLE_SPEECH_PROCESS

                _keyboard_log.warning(
                    "Cannot start dictation because previous Apple Speech helper "
                    "is still running: pid=%s",
                    previous_proc.pid if previous_proc else "unknown",
                )

                hud.show(
                    "dictation_error",
                    "Dictation",
                    "Previous speech session is still stopping",
                )

                threading.Timer(
                    1.0,
                    hud.hide_visual_only,
                ).start()

                _m_ve_core_config._dictation_shortcut_block_until = (
                    time.monotonic() + 1.5
                )
                return

            _keyboard_log.debug(f"{label} dictation shortcut detected: locale={locale}")

            _m_ve_core_config._dictation_generation += 1
            generation = _m_ve_core_config._dictation_generation

            _set_dictation_state("recording")
            _m_ve_core_config._dictation_cancel = False
            _m_ve_core_config._dictation_stop = False
            _m_ve_core_config._dictation_submit_after_insert = False

            # Prevent leftover modifier events from immediately starting/stopping again.
            _m_ve_core_config._dictation_shortcut_block_until = time.monotonic() + 0.35

            threading.Thread(
                target=_global_dictation_flow,
                args=(locale, generation),
                daemon=True,
            ).start()

            return

        if _m_ve_core_config._dictation_state == "recording":
            elapsed_since_start = now - _m_ve_core_config._dictation_started_at

            # Critical guard:
            # Ignore stop shortcuts that arrive immediately after startup.
            # These are usually leftover Ctrl/Ctrl+Opt release events from the start shortcut.
            if elapsed_since_start < 1.3:
                _keyboard_log.warning(
                    f"{label} stop ignored because dictation just started "
                    f"({elapsed_since_start:.2f}s ago)"
                )

                _m_ve_core_config._dictation_shortcut_block_until = now + 0.9
                reset_tap_state()
                return

            _keyboard_log.debug(
                f"{label} shortcut detected while recording: stop dictation"
            )

            _m_ve_core_config._dictation_stop = True
            _m_ve_core_config._dictation_cancel = False
            _m_ve_core_config._dictation_submit_after_insert = False
            _set_dictation_state("processing")

            # Absorb repeated key release/press events after stop.
            _m_ve_core_config._dictation_shortcut_block_until = time.monotonic() + 1.0
            reset_tap_state()

            return

        _keyboard_log.debug(
            f"{label} ignored because dictation state={_m_ve_core_config._dictation_state}"
        )
    pass


def cancel_active_dictation():
    pass
    pass
    pass

    with _dictation_state_lock:
        if _m_ve_core_config._dictation_state in ("recording", "processing"):
            _dictation_log.debug("ESC pressed during dictation: cancel dictation")

            _m_ve_core_config._dictation_cancel = True
            _m_ve_core_config._dictation_stop = False
            _m_ve_core_config._dictation_submit_after_insert = False
            _set_dictation_state("processing")

            # Absorb leftover key events after ESC.
            _m_ve_core_config._dictation_shortcut_block_until = time.monotonic() + 1.0

            return True

    return False


def _handle_enter_during_dictation():
    pass
    pass

    with _dictation_state_lock:
        if _m_ve_core_config._dictation_state == "recording":
            _dictation_log.debug(
                "Enter swallowed during dictation: stop and submit after insert"
            )

            _m_ve_core_config._dictation_submit_after_insert = True
            _m_ve_core_config._dictation_stop = True
            _m_ve_core_config._dictation_cancel = False
            _set_dictation_state("processing")
            _m_ve_core_config._dictation_shortcut_block_until = time.monotonic() + 1.0

            return True  # swallow

        if _m_ve_core_config._dictation_state == "processing":
            _dictation_log.debug("Enter swallowed because dictation is processing")
            return True

    return False


def _handle_escape_during_dictation():
    with _dictation_state_lock:
        active = _m_ve_core_config._dictation_state in ("recording", "processing")

    if not active:
        return False

    _dictation_log.debug("Esc swallowed during dictation: cancel")
    threading.Thread(
        target=cancel_active_dictation,
        daemon=True,
    ).start()

    return True


def _handle_modifier_flags_changed(event):
    # Right-cmd double-tap toggles the local wake-word voice chat. It uses its
    # own state (not _MODIFIER_STATE_LOCK) and ignores non-keycode-54 events, so
    # run it first, outside the lock, without disturbing Ctrl/Opt dictation.
    _m_ve_voice_chat_subsystem._voice_chat_on_flags_changed(event)
    with _MODIFIER_STATE_LOCK:
        return _handle_modifier_flags_changed_locked(event)


def _handle_modifier_flags_changed_locked(event):
    """
    Quartz flagsChanged handler. Caller holds _MODIFIER_STATE_LOCK.

    Detect:
    - Ctrl double tap -> English dictation
    - Ctrl+Opt double tap -> Chinese dictation

    Fixes:
    - Ctrl+Opt tap will not fall through to plain Ctrl.
    - Media/system key events recently seen by AppKit suppress plain Ctrl.
    """
    pass
    pass

    now = time.monotonic()

    keycode = Quartz.CGEventGetIntegerValueField(  # pyright: ignore[reportAttributeAccessIssue, reportOptionalMemberAccess, reportArgumentType]
        event,
        Quartz.kCGKeyboardEventKeycode,  # pyright: ignore[reportAttributeAccessIssue, reportOptionalMemberAccess, reportArgumentType]
    )

    flags = Quartz.CGEventGetFlags(event)  # pyright: ignore[reportAttributeAccessIssue, reportOptionalMemberAccess, reportArgumentType]

    ctrl_down = bool(flags & Quartz.kCGEventFlagMaskControl)  # pyright: ignore[reportAttributeAccessIssue, reportOptionalMemberAccess, reportArgumentType]
    opt_down = bool(flags & Quartz.kCGEventFlagMaskAlternate)  # pyright: ignore[reportAttributeAccessIssue, reportOptionalMemberAccess, reportArgumentType]

    CTRL_KEYCODES = {59, 62}  # left ctrl, right ctrl
    OPT_KEYCODES = {58, 61}  # left option, right option

    _keyboard_log.debug(
        "Quartz flagsChanged: keycode=%s ctrl_down=%s opt_down=%s flags=%s",
        keycode,
        ctrl_down,
        opt_down,
        flags,
    )

    # Ignore non Ctrl/Option flagsChanged events.
    if keycode not in CTRL_KEYCODES and keycode not in OPT_KEYCODES:
        return

    # If AppKit just saw a media/system key, suppress plain Ctrl interpretation.
    # This protects against Launchpad/media keys causing weird modifier residue.
    if now - _m_ve_core_config._last_appkit_media_event_at < 0.35:
        _keyboard_log.debug(
            "Suppress modifier event after media/system key: keycode=%s",
            keycode,
        )
        reset_tap_state()
        return

    # ------------------------------------------------------------
    # Option changed:
    # If Option becomes down while any Ctrl key is down, mark active Ctrl taps
    # as Ctrl+Opt chord.
    # ------------------------------------------------------------
    if keycode in OPT_KEYCODES:
        if opt_down:
            for ctrl_key in CTRL_KEYCODES:
                if ctrl_key in _m_ve_core_config._modifier_down_since:
                    _m_ve_core_config._ctrl_tap_had_option[ctrl_key] = True
        return

    # ------------------------------------------------------------
    # Ctrl key down
    # ------------------------------------------------------------
    if keycode in CTRL_KEYCODES and ctrl_down:
        previous_down = _m_ve_core_config._modifier_down_since.get(keycode)
        if previous_down is not None:
            age = now - previous_down
            if age <= MAX_MODIFIER_TAP_DURATION:
                _keyboard_log.debug(
                    "Ignoring duplicate Ctrl down: keycode=%d age=%.3f",
                    keycode,
                    age,
                )
                return
            _m_ve_core_config._modifier_down_since.pop(keycode, None)
            _m_ve_core_config._ctrl_tap_had_option.pop(keycode, None)
            _keyboard_log.debug(
                "Discarded stale Ctrl down: keycode=%d age=%.3f",
                keycode,
                age,
            )

        _m_ve_core_config._modifier_down_since[keycode] = now

        # If Option is already held when Ctrl goes down, this is a chord tap.
        _m_ve_core_config._ctrl_tap_had_option[keycode] = bool(opt_down)

        _keyboard_log.debug(
            "Ctrl down tracked: keycode=%s opt_down=%s", keycode, opt_down
        )

        return

    # ------------------------------------------------------------
    # Ctrl key release
    # ------------------------------------------------------------
    if keycode in CTRL_KEYCODES and not ctrl_down:
        down_at = _m_ve_core_config._modifier_down_since.pop(
            keycode,
            None,
        )

        if down_at is None:
            #
            # Ignore an unmatched release. It may be a synchronization
            # event received after startup, wake, reconnect, or event-tap
            # recovery, but it is not a complete key tap observed by us.
            #
            _m_ve_core_config._ctrl_tap_had_option.pop(
                keycode,
                None,
            )

            _keyboard_log.debug(
                "Ignoring unmatched Ctrl release: keycode=%d flags=0x%x",
                keycode,
                flags,
            )

            return

        duration = now - down_at

        had_option = bool(
            _m_ve_core_config._ctrl_tap_had_option.pop(keycode, False)
        ) or bool(opt_down)

        _keyboard_log.debug(
            "Ctrl release tracked: keycode=%s duration=%.3f had_option=%s",
            keycode,
            duration,
            had_option,
        )

        if duration > MAX_MODIFIER_TAP_DURATION:
            return

        # -----------------------------
        # Ctrl+Opt tap path
        # -----------------------------
        if had_option:
            _m_ve_core_config._suppress_plain_ctrl_until = now + DOUBLE_TAP_WINDOW
            _m_ve_core_config._last_ctrl_tap_at = 0.0

            if now - _m_ve_core_config._last_ctrl_opt_tap_at <= DOUBLE_TAP_WINDOW:
                _m_ve_core_config._last_ctrl_opt_tap_at = 0.0

                _keyboard_log.debug("Detected Ctrl+Opt double tap via Quartz")

                threading.Thread(
                    target=_toggle_dictation_from_hotkey,
                    args=("zh", "Ctrl+Opt double-tap"),
                    daemon=True,
                ).start()
            else:
                _m_ve_core_config._last_ctrl_opt_tap_at = now

            return

        # -----------------------------
        # Plain Ctrl tap path
        # -----------------------------
        if now < _m_ve_core_config._suppress_plain_ctrl_until:
            _keyboard_log.debug("Plain Ctrl tap suppressed")
            return

        if now - _m_ve_core_config._last_ctrl_tap_at <= DOUBLE_TAP_WINDOW:
            _m_ve_core_config._last_ctrl_tap_at = 0.0

            _keyboard_log.debug("Detected Ctrl double tap via Quartz")

            threading.Thread(
                target=_toggle_dictation_from_hotkey,
                args=("en", "Ctrl double-tap"),
                daemon=True,
            ).start()
        else:
            _m_ve_core_config._last_ctrl_tap_at = now


def _debug_flags_event(event):
    try:
        keycode = Quartz.CGEventGetIntegerValueField(  # pyright: ignore[reportAttributeAccessIssue, reportOptionalMemberAccess, reportArgumentType]
            event,
            Quartz.kCGKeyboardEventKeycode,  # pyright: ignore[reportAttributeAccessIssue, reportOptionalMemberAccess, reportArgumentType]
        )
        flags = Quartz.CGEventGetFlags(event)  # pyright: ignore[reportAttributeAccessIssue, reportOptionalMemberAccess, reportArgumentType]

        _keyboard_log.debug(
            "flagsChanged raw keycode=%s flags=%s physical_ctrl=%s physical_opt=%s",
            keycode,
            flags,
            _physical_ctrl_down(),
            _physical_option_down(),
        )
    except Exception:
        pass


def _start_quartz_keyboard_event_tap():
    """
    Start Quartz keyboard event tap.

    Handles:
    - Enter swallow during dictation
    - Esc cancel during dictation
    - Ctrl double tap
    - Ctrl+Opt double tap

    This replaces pynput.Listener.
    """
    pass
    pass
    pass

    if _m_ve_core_config._keyboard_event_tap_started:
        return True

    if not HAS_QUARTZ:
        _keyboard_log.warning("Quartz not available; keyboard event tap disabled")
        return False

    started = threading.Event()

    ENTER_KEYCODES = {36, 76}  # Return, keypad Enter
    ESC_KEYCODE = 53

    def callback(proxy, event_type, event, refcon):
        try:
            # Re-enable if macOS disables the tap after timeout/user input lag.
            if event_type in (
                Quartz.kCGEventTapDisabledByTimeout,  # pyright: ignore[reportAttributeAccessIssue, reportOptionalMemberAccess, reportArgumentType]
                Quartz.kCGEventTapDisabledByUserInput,  # pyright: ignore[reportAttributeAccessIssue, reportOptionalMemberAccess, reportArgumentType]
            ):
                reset_tap_state()

                if _m_ve_core_config._keyboard_event_tap_port is not None:
                    Quartz.CGEventTapEnable(  # pyright: ignore[reportAttributeAccessIssue, reportOptionalMemberAccess, reportArgumentType]
                        _m_ve_core_config._keyboard_event_tap_port,
                        True,
                    )

                _keyboard_log.warning(
                    "Keyboard event tap was re-enabled; modifier tap state was reset"
                )

                return event

            if event_type == Quartz.kCGEventFlagsChanged:  # pyright: ignore[reportAttributeAccessIssue, reportOptionalMemberAccess, reportArgumentType]
                _debug_flags_event(event)
                _handle_modifier_flags_changed(event)
                return event

            if event_type != Quartz.kCGEventKeyDown:  # pyright: ignore[reportAttributeAccessIssue, reportOptionalMemberAccess, reportArgumentType]
                return event

            keycode = Quartz.CGEventGetIntegerValueField(  # pyright: ignore[reportAttributeAccessIssue, reportOptionalMemberAccess, reportArgumentType]
                event,
                Quartz.kCGKeyboardEventKeycode,  # pyright: ignore[reportAttributeAccessIssue, reportOptionalMemberAccess, reportArgumentType]
            )

            if keycode in ENTER_KEYCODES:
                try:
                    event_tag = int(
                        Quartz.CGEventGetIntegerValueField(  # pyright: ignore[reportAttributeAccessIssue, reportOptionalMemberAccess, reportArgumentType]
                            event,
                            Quartz.kCGEventSourceUserData,  # pyright: ignore[reportAttributeAccessIssue, reportOptionalMemberAccess, reportArgumentType]
                        )
                    )
                except Exception:
                    event_tag = 0

                if event_tag == SYNTHETIC_ENTER_EVENT_TAG:
                    return event

                # Interactive MCP question recording has priority.
                if _m_ve_speech_dictation._handle_enter_during_question_recording():
                    return None

                # Global Ctrl/Ctrl+Opt dictation.
                if _handle_enter_during_dictation():
                    return None

                return event

            if keycode == ESC_KEYCODE:
                try:
                    is_repeat = bool(
                        Quartz.CGEventGetIntegerValueField(  # pyright: ignore[reportAttributeAccessIssue, reportOptionalMemberAccess, reportArgumentType]
                            event,
                            Quartz.kCGKeyboardEventAutorepeat,  # pyright: ignore[reportAttributeAccessIssue, reportOptionalMemberAccess, reportArgumentType]
                        )
                    )

                except Exception:
                    is_repeat = False

                if is_repeat:
                    return event

                # Interactive MCP question recording has priority.
                #
                # In this mode:
                # - one ESC skips the current question after the double-tap
                #   window expires;
                # - two ESC presses cancel all remaining questions.
                if _m_ve_speech_dictation._handle_escape_during_question_recording():
                    return None

                # Global dictation / ordinary global TTS behavior.
                if _handle_escape_keydown_global():
                    return None

                return event

            return event

        except Exception as e:
            _keyboard_log.error(f"Quartz keyboard event tap callback error: {e}")
            return event

    def event_tap_thread():
        pass
        pass
        pass

        try:
            event_mask = (
                (1 << Quartz.kCGEventKeyDown)  # pyright: ignore[reportAttributeAccessIssue, reportOptionalMemberAccess, reportArgumentType]
                | (1 << Quartz.kCGEventKeyUp)  # pyright: ignore[reportAttributeAccessIssue, reportOptionalMemberAccess, reportArgumentType]
                | (1 << Quartz.kCGEventFlagsChanged)  # pyright: ignore[reportAttributeAccessIssue, reportOptionalMemberAccess, reportArgumentType]
            )

            tap = Quartz.CGEventTapCreate(  # pyright: ignore[reportAttributeAccessIssue, reportOptionalMemberAccess, reportArgumentType]
                Quartz.kCGHIDEventTap,  # pyright: ignore[reportAttributeAccessIssue, reportOptionalMemberAccess, reportArgumentType]
                Quartz.kCGHeadInsertEventTap,  # pyright: ignore[reportAttributeAccessIssue, reportOptionalMemberAccess, reportArgumentType]
                Quartz.kCGEventTapOptionDefault,  # pyright: ignore[reportAttributeAccessIssue, reportOptionalMemberAccess, reportArgumentType]
                event_mask,
                callback,
                None,
            )

            if tap is None:
                _keyboard_log.warning(
                    "Failed to create Quartz keyboard event tap. "
                    "Grant Accessibility/Input Monitoring permission to Terminal/Python."
                )
                started.set()
                return

            source = Quartz.CFMachPortCreateRunLoopSource(None, tap, 0)  # pyright: ignore[reportAttributeAccessIssue, reportOptionalMemberAccess, reportArgumentType]
            runloop = Quartz.CFRunLoopGetCurrent()  # pyright: ignore[reportAttributeAccessIssue, reportOptionalMemberAccess, reportArgumentType]

            Quartz.CFRunLoopAddSource(  # pyright: ignore[reportAttributeAccessIssue, reportOptionalMemberAccess, reportArgumentType]
                runloop,
                source,
                Quartz.kCFRunLoopCommonModes,  # pyright: ignore[reportAttributeAccessIssue, reportOptionalMemberAccess, reportArgumentType]
            )

            Quartz.CGEventTapEnable(tap, True)  # pyright: ignore[reportAttributeAccessIssue, reportOptionalMemberAccess, reportArgumentType]

            _m_ve_core_config._keyboard_event_tap_port = tap
            _m_ve_core_config._keyboard_event_tap_runloop = runloop
            _m_ve_core_config._keyboard_event_tap_started = True

            reset_tap_state()

            _keyboard_log.debug("Quartz keyboard event tap started")
            started.set()

            Quartz.CFRunLoopRun()  # pyright: ignore[reportAttributeAccessIssue, reportOptionalMemberAccess, reportArgumentType]

        except Exception as e:
            _keyboard_log.error(f"Quartz keyboard event tap thread failed: {e}")
            started.set()

    threading.Thread(
        target=event_tap_thread,
        daemon=True,
        name="QuartzKeyboardEventTap",
    ).start()

    started.wait(timeout=3.0)

    return _m_ve_core_config._keyboard_event_tap_started


def _stop_quartz_keyboard_event_tap():
    pass
    pass
    pass

    try:
        if _m_ve_core_config._keyboard_event_tap_port is not None:
            Quartz.CGEventTapEnable(_m_ve_core_config._keyboard_event_tap_port, False)  # pyright: ignore[reportAttributeAccessIssue, reportOptionalMemberAccess, reportArgumentType]

        if _m_ve_core_config._keyboard_event_tap_runloop is not None:
            Quartz.CFRunLoopStop(_m_ve_core_config._keyboard_event_tap_runloop)  # pyright: ignore[reportAttributeAccessIssue, reportOptionalMemberAccess, reportArgumentType]

    except Exception as e:
        _keyboard_log.debug(f"Failed to stop Quartz keyboard event tap cleanly: {e}")

    _m_ve_core_config._keyboard_event_tap_started = False
    _m_ve_core_config._keyboard_event_tap_port = None
    _m_ve_core_config._keyboard_event_tap_runloop = None


def _decode_system_defined_media_key(event):
    subtype = int(event.subtype())

    if subtype != MEDIA_KEY_SUBTYPE:
        return None

    data1 = int(event.data1())

    key_code = (data1 >> 16) & 0xFFFF
    key_state = (data1 >> 8) & 0xFF
    repeat = data1 & 0xFF

    return key_code, key_state, repeat


def _handle_appkit_media_event(event):
    pass

    decoded = _decode_system_defined_media_key(event)

    if decoded is None:
        return

    _m_ve_core_config._last_appkit_media_event_at = time.monotonic()

    key_code, key_state, repeat = decoded

    if key_state != 0x0A:
        return

    if key_code == NX_KEYTYPE_PLAY:
        _keyboard_log.debug("Media key: Play/Pause")
    elif key_code == NX_KEYTYPE_NEXT:
        _keyboard_log.debug("Media key: Next")
    elif key_code == NX_KEYTYPE_PREVIOUS:
        _keyboard_log.debug("Media key: Previous")
    elif key_code == NX_KEYTYPE_MUTE:
        _keyboard_log.debug("Media key: Mute")
    elif key_code == NX_KEYTYPE_SOUND_UP:
        _keyboard_log.debug("Media key: Volume Up")
    elif key_code == NX_KEYTYPE_SOUND_DOWN:
        _keyboard_log.debug("Media key: Volume Down")
    else:
        _keyboard_log.debug(
            "Media/system key ignored: code=%s state=%s", key_code, key_state
        )


def _start_appkit_media_monitor():
    pass

    if not HAS_APPKIT:
        _keyboard_log.warning("AppKit not available; media key monitor disabled")
        return False

    if _m_ve_core_config._appkit_media_monitor is not None:
        return True

    try:
        mask = 1 << int(NSSystemDefined)  # pyright: ignore[reportArgumentType]

        _m_ve_core_config._appkit_media_monitor = (
            NSEvent.addGlobalMonitorForEventsMatchingMask_handler_(  # pyright: ignore[reportAttributeAccessIssue, reportOptionalMemberAccess]
                mask,
                _handle_appkit_media_event,
            )
        )

        _keyboard_log.debug("AppKit systemDefined media monitor started")
        return True

    except Exception as e:
        _keyboard_log.warning(f"Failed to start AppKit media monitor: {e}")
        return False


# ==================== Global Dictation (Ctrl+Opt Double-Tap) ====================
def _has_active_global_esc_target() -> bool:
    """Return True if any active speech/TTS/recording session can be cancelled by global Esc.

    Each lock is acquired and released independently (never nested) to prevent
    lock-order inversions.
    """
    with _m_ve_core_config.QUESTION_RECORDING_LOCK:
        if _m_ve_core_config.QUESTION_RECORDING_ACTIVE:
            return True

    with _m_ve_core_config._dictation_state_lock:
        if _m_ve_core_config._dictation_state in ("recording", "processing"):
            return True

    vc = _m_ve_voice_chat_subsystem._voice_chat_subsystem
    if vc is not None and (
        vc._wake_dictation_active.is_set() or vc._wake_speaking_active.is_set()
    ):
        return True

    with _m_ve_core_config.CURRENT_CANCEL_LOCK:
        if (
            _m_ve_core_config.IS_SPEAKING
            or _m_ve_core_config.CURRENT_CANCEL_EVENT is not None
        ):
            return True

    if (
        _m_ve_core_config._TTS_PREEMPT_KWS.is_set()
        or not _m_ve_core_config.TTS_TEXT_QUEUE.empty()
        or not _m_ve_core_config.GLOBAL_AUDIO_QUEUE.empty()
    ):
        return True

    merge_buf = _m_ve_audio_edge_tts_engine.tts_merge_buffer
    with merge_buf._lock:
        if bool(merge_buf._buffer):
            return True

    cancel_mgr = _m_ve_audio_edge_tts_engine.cancel_manager
    with cancel_mgr._lock:
        if bool(cancel_mgr._active_ffmpeg_processes):
            return True

    return False


def _cancel_question_or_stop_speaking_from_esc():
    with QUESTION_RECORDING_LOCK:
        question_active = _m_ve_core_config.QUESTION_RECORDING_ACTIVE

        if question_active:
            QUESTION_RECORDING_CANCEL_ALL.set()

    cancel_active_dictation()

    _m_ve_audio_edge_tts_engine.stop_tts_immediately(reason="double_esc")

    return True


def _handle_escape_keydown_global():
    """
    Handle Escape keydown.

    Behavior:
    - During dictation: single ESC cancels dictation and is swallowed.
    - When another cancellable session (question recording, TTS, voice chat) is active:
      double-tap ESC cancels it. First ESC passes through; second ESC is swallowed.
    - When idle (no active target): ESC passes through with no side effects.
    """
    pass

    now = time.monotonic()

    # Avoid duplicated ESC events after cancellation.
    if now < _m_ve_core_config._suppress_esc_until:
        return True

    # Dictation active: single ESC cancels and should be swallowed.
    if _handle_escape_during_dictation():
        _m_ve_core_config._last_esc_tap_at = 0.0
        _m_ve_core_config._suppress_esc_until = now + 0.35
        return True

    # Idle: no cancellable target is active, so ignore Esc completely without
    # arming double-tap detection or triggering cancellation side effects.
    if not _has_active_global_esc_target():
        _m_ve_core_config._last_esc_tap_at = 0.0
        return False

    # Not dictating, with an active cancellable target: double-tap ESC.
    if now - _m_ve_core_config._last_esc_tap_at <= ESC_DOUBLE_TAP_WINDOW:
        _m_ve_core_config._last_esc_tap_at = 0.0
        _m_ve_core_config._suppress_esc_until = now + 0.35

        _app_log.debug("Detected ESC double-tap via Quartz")

        threading.Thread(
            target=_cancel_question_or_stop_speaking_from_esc,
            daemon=True,
            name="EscDoubleTapCancel",
        ).start()

        # Swallow second ESC so it does not also hit foreground app.
        return True

    _m_ve_core_config._last_esc_tap_at = now

    # First ESC should usually pass through when no dictation is active.
    return False


def show_dictation_hud_if_current(
    generation: Optional[int],
    status: str,
    title: str,
    question: str = "",
) -> bool:
    """Update the global-dictation HUD only for the active generation."""
    if not _is_current_dictation_generation(generation):
        _hud_log.debug(
            "Stale dictation session skipped HUD update: generation=%r status=%s",
            generation,
            status,
        )
        return False

    hud.show(status, title, question)
    return True


def hide_dictation_hud_if_current(
    generation: Optional[int],
):
    if not _is_current_dictation_generation(generation):
        _hud_log.debug(
            "Stale dictation session skipped HUD hide: generation=%r",
            generation,
        )

        return

    try:
        hud.hide_visual_only()
    except Exception:
        _hud_log.debug(
            "Failed to hide dictation HUD",
            exc_info=True,
        )


def _global_dictation_flow(
    locale: Optional[str] = None, generation: Optional[int] = None
):
    """Global dictation flow triggered by double-tap Ctrl+Opt.

    Live HUD mode:
    - While recording, periodically transcribes accumulated audio.
    - Shows partial transcription in HUD only.
    - Does NOT insert partial text at cursor.
    - On Enter/stop, performs final transcription + optional correction.
    - Inserts final text once at cursor.
    """
    pass
    pass

    _dictation_log.debug("🎤 Global dictation starting")

    dictation_locale = locale or DICTATION_LOCALE_DEFAULT

    _dictation_log.debug(f"🎤 Dictation locale: {dictation_locale}")

    with _dictation_state_lock:
        if generation is None:
            generation = _m_ve_core_config._dictation_generation

        # If this is already stale, exit immediately.
        if generation != _m_ve_core_config._dictation_generation:
            _dictation_log.debug(
                f"Stale dictation flow ignored: generation={generation}, current={_m_ve_core_config._dictation_generation}"
            )
            return

        # Clear stale flags at the start of a confirmed new session.
        _m_ve_core_config._dictation_cancel = False
        _m_ve_core_config._dictation_stop = False

    with DICTATION_LOCK:
        _m_ve_core_config.IS_DICTATION_ACTIVE = True

    should_check_audio_input = not (
        GLOBAL_DICTATION_USE_APPLE_SPEECH
        and GLOBAL_DICTATION_SKIP_PORTAUDIO_PRECHECK_FOR_APPLE
    )

    if should_check_audio_input and not check_audio_input_device():
        _dictation_log.error("No audio input device available for global dictation")
        show_dictation_hud_if_current(
            generation, "dictation_error", "Dictation", "No microphone detected"
        )
        time.sleep(2.0)
        hide_dictation_hud_if_current(generation)

        with _dictation_state_lock:
            _reset_dictation_state(cooldown=0.8, generation=generation)

        with DICTATION_LOCK:
            _m_ve_core_config.IS_DICTATION_ACTIVE = False
        return

    if GLOBAL_DICTATION_USE_APPLE_SPEECH:
        try:
            final_text = _run_apple_speech_dictation(dictation_locale, generation)

            with _dictation_state_lock:
                is_stale = generation != _m_ve_core_config._dictation_generation
                cancelled = _m_ve_core_config._dictation_cancel

            if is_stale:
                _dictation_log.debug(
                    f"Apple dictation flow stale after helper returned: "
                    f"generation={generation}, current={_m_ve_core_config._dictation_generation}"
                )
                return

            if cancelled:
                _dictation_log.debug("Dictation cancelled, no text inserted")
                show_dictation_hud_if_current(
                    generation, "dictation_cancelled", "Dictation", "Cancelled"
                )
                time.sleep(0.4)
                hide_dictation_hud_if_current(generation)
                return

            if not final_text or not final_text.strip():
                show_dictation_hud_if_current(
                    generation,
                    "dictation_nospeech",
                    "Dictation",
                    "No speech recognized",
                )
                time.sleep(0.8)
                hide_dictation_hud_if_current(generation)
                return

            final_text = strip_llm_artifacts(final_text, remove_reasoning=True).strip()

            should_correct = (
                GLOBAL_DICTATION_FINAL_CORRECT
                and len(final_text.strip()) >= GLOBAL_DICTATION_CORRECTION_MIN_CHARS
            )

            if should_correct:
                if not GLOBAL_DICTATION_SILENT_FINALIZE:
                    show_dictation_hud_if_current(
                        generation, "dictation_processing", "Dictation", "Correcting..."
                    )

                try:
                    corrected = correct_text_sync(final_text)
                    corrected = strip_llm_artifacts(
                        corrected, remove_reasoning=True
                    ).strip()
                    if corrected:
                        final_text = corrected
                except Exception as e:
                    _dictation_log.warning(
                        f"Apple dictation correction failed, using raw: {e}"
                    )

            with _dictation_state_lock:
                if generation != _m_ve_core_config._dictation_generation:
                    _dictation_log.debug(
                        "Discarding stale Apple "
                        "dictation result before insert: "
                        "generation=%r current=%r",
                        generation,
                        _m_ve_core_config._dictation_generation,
                    )

                    return

                submit_after_insert = _m_ve_core_config._dictation_submit_after_insert

            success = _insert_text_at_cursor(final_text)

            if success:
                _dictation_log.debug("Apple dictation final text inserted")

                if submit_after_insert:
                    _dictation_log.debug(
                        "Replaying Enter after dictation text insertion"
                    )
                    _press_enter_after_insert()

                if GLOBAL_DICTATION_SHOW_DONE:
                    if not _is_current_dictation_generation(generation):
                        _hud_log.info(
                            "Apple dictation became stale "
                            "after text insertion; skipping "
                            "HUD updates"
                        )

                        return
                    show_dictation_hud_if_current(
                        generation, "dictation_done", "Dictation", final_text[:500]
                    )
                    time.sleep(0.6)

                hide_dictation_hud_if_current(generation)
            else:
                show_dictation_hud_if_current(
                    generation, "dictation_error", "Dictation", "Failed to insert text"
                )
                time.sleep(0.8)
                hide_dictation_hud_if_current(generation)

        finally:
            with _dictation_state_lock:
                is_current_generation = (
                    generation == _m_ve_core_config._dictation_generation
                )
                was_cancelled = _m_ve_core_config._dictation_cancel

            if is_current_generation:
                try:
                    hud.hide_visual_only()
                except Exception:
                    _hud_log.debug(
                        "Failed hiding Apple dictation HUD during final cleanup",
                        exc_info=True,
                    )

            with _dictation_state_lock:
                _reset_dictation_state(
                    cooldown=1.8 if was_cancelled else 1.0,
                    generation=generation,
                )

            if is_current_generation:
                with DICTATION_LOCK:
                    _m_ve_core_config.IS_DICTATION_ACTIVE = False

        return

    audio_chunks = []
    total_frames = 0

    audio_lock = threading.Lock()
    state_lock = threading.Lock()
    live_stop_event = threading.Event()

    is_recording = True
    is_cancelled = False

    live_state = {
        "last_partial_text": "",
        "hud_text": "",
        "partial_updated_at": 0.0,
    }

    def audio_callback(indata, frames, time_info, status):
        nonlocal total_frames

        if not is_recording:
            return

        with audio_lock:
            if total_frames >= MAX_AUDIO_BUFFER_SIZE:
                return

            remaining = MAX_AUDIO_BUFFER_SIZE - total_frames
            chunk = indata[: min(frames, remaining), 0].copy()
            audio_chunks.append(chunk)
            total_frames += len(chunk)

    def take_audio_snapshot() -> Optional[np.ndarray]:
        with audio_lock:
            if not audio_chunks:
                return None

            detached_chunks = list(audio_chunks)

            audio_chunks.clear()

        try:
            return np.concatenate(detached_chunks)

        except Exception as exc:
            _audio_log.error(
                "Failed to concatenate final audio chunks: %s",
                exc,
            )

            return None

        finally:
            detached_chunks.clear()

    def get_recent_audio_snapshot(
        chunks: list[np.ndarray],
        max_frames: int,
    ) -> Optional[np.ndarray]:
        if not chunks:
            return None

        selected = []
        selected_frames = 0

        for chunk in reversed(chunks):
            selected.append(chunk)
            selected_frames += len(chunk)

            if selected_frames >= max_frames:
                break

        selected.reverse()

        snapshot = np.concatenate(selected)

        if len(snapshot) > max_frames:
            snapshot = snapshot[-max_frames:]

        return snapshot

    def live_partial_worker():
        """Background worker that periodically transcribes and updates HUD only."""
        _hud_log.info("🎙️ Live HUD dictation partial worker ENTERED")

        min_frames = int(AUDIO_INPUT_SAMPLE_RATE * GLOBAL_DICTATION_PARTIAL_MIN_SECONDS)
        partial_window_frames = int(
            AUDIO_INPUT_SAMPLE_RATE * GLOBAL_DICTATION_PARTIAL_WINDOW_SECONDS
        )

        last_hud_heartbeat = 0.0
        next_transcribe_at = time.monotonic() + GLOBAL_DICTATION_FIRST_PARTIAL_DELAY

        try:
            show_dictation_hud_if_current(
                generation,
                "dictation_recording",
                "Dictation Live Preview",
                "Listening... waiting for audio",
            )
        except Exception as e:
            _hud_log.error(f"Live HUD initial show failed: {e}")

        while not live_stop_event.is_set():
            time.sleep(0.05)

            with state_lock:
                if is_cancelled:
                    _hud_log.info("Live HUD worker sees cancellation")
                    break

            with audio_lock:
                frames_now = total_frames
                chunks_now = len(audio_chunks)

            audio_seconds = (
                frames_now / AUDIO_INPUT_SAMPLE_RATE if AUDIO_INPUT_SAMPLE_RATE else 0.0
            )
            now = time.monotonic()

            if GLOBAL_DICTATION_HUD_HEARTBEAT and now - last_hud_heartbeat >= 0.5:
                last_hud_heartbeat = now

                if live_state["hud_text"]:
                    display_text = live_state["hud_text"][-500:]
                else:
                    display_text = (
                        f"Listening... {audio_seconds:.1f}s audio ({chunks_now} chunks)"
                    )

                try:
                    show_dictation_hud_if_current(
                        generation,
                        "dictation_recording",
                        "Dictation Live Preview",
                        display_text,
                    )
                except Exception as e:
                    _hud_log.error(f"Live HUD heartbeat show failed: {e}")

            if frames_now < min_frames:
                continue

            if now < next_transcribe_at:
                continue

            next_transcribe_at = now + GLOBAL_DICTATION_PARTIAL_INTERVAL

            with audio_lock:
                chunk_refs = list(audio_chunks)

            audio_snapshot = get_recent_audio_snapshot(
                chunk_refs,
                partial_window_frames,
            )

            if audio_snapshot is None or len(audio_snapshot) == 0:
                continue

            _hud_log.info(
                f"Live HUD transcribing snapshot: {len(audio_snapshot) / AUDIO_INPUT_SAMPLE_RATE:.2f}s"
            )

            try:
                audio_16k = resample_audio(
                    audio_snapshot,
                    AUDIO_INPUT_SAMPLE_RATE,
                    WHISPER_SAMPLE_RATE,
                )

                raw = transcribe_audio_sync_live(audio_16k, language=None)
                partial_text = strip_llm_artifacts(raw, remove_reasoning=True).strip()

            except Exception as e:
                _hud_log.warning(f"Live HUD partial transcription failed: {e}")
                try:
                    show_dictation_hud_if_current(
                        generation,
                        "dictation_recording",
                        "Dictation Live Preview",
                        f"Listening... {audio_seconds:.1f}s audio\nPartial error: {e}",
                    )
                except Exception:
                    pass
                continue

            if not partial_text:
                _hud_log.info("Live HUD partial empty")
                continue

            last_partial = live_state["last_partial_text"]
            hud_text = live_state["hud_text"]

            delta = _compute_hud_stream_delta(
                last_partial=last_partial,
                current_partial=partial_text,
                hud_text=hud_text,
            )

            # Always update last partial for next alignment.
            live_state["last_partial_text"] = partial_text
            live_state["partial_updated_at"] = time.monotonic()

            if not delta.strip():
                _hud_log.info("Live HUD delta empty")
                continue

            # Avoid duplicated exact phrase if already visible.
            if delta.strip() in live_state["hud_text"]:
                _hud_log.info("Live HUD delta already exists in hud_text")
                continue

            # English/number spacing guard. Chinese unaffected.
            if hud_text and delta:
                if (
                    hud_text[-1].isascii()
                    and hud_text[-1].isalnum()
                    and delta[0].isascii()
                    and delta[0].isalnum()
                ):
                    delta = " " + delta

            live_state["hud_text"] = (hud_text + delta)[-MAX_LIVE_HUD_TEXT_CHARS:]

            _hud_log.info(
                f"Live HUD delta: {delta[:80]!r}, hud_text={live_state['hud_text'][-160:]!r}"
            )

            try:
                show_dictation_hud_if_current(
                    generation,
                    "dictation_recording",
                    "Dictation Live Preview",
                    live_state["hud_text"][-500:],
                )
            except Exception as e:
                _hud_log.error(f"Live HUD partial show failed: {e}")

        _hud_log.info("🎙️ Live HUD dictation partial worker EXITED")

    show_dictation_hud_if_current(
        generation,
        "dictation_recording",
        "Dictation Live Preview" if GLOBAL_DICTATION_LIVE_HUD else "Dictation",
        "Listening...",
    )

    _dictation_log.debug("Global dictation: recording started")

    partial_thread = None

    _dictation_log.debug(f"GLOBAL_DICTATION_LIVE_HUD={GLOBAL_DICTATION_LIVE_HUD}")

    if GLOBAL_DICTATION_LIVE_HUD:
        partial_thread = threading.Thread(target=live_partial_worker, daemon=True)
        partial_thread.start()
        _hud_log.info("Live HUD partial thread started")
    else:
        _hud_log.info("Live HUD disabled")

    try:
        stream = _open_audio_input_stream(audio_callback)
    except Exception as e:
        _dictation_log.error(f"Failed to open audio input stream for dictation: {e}")

        live_stop_event.set()
        if partial_thread and partial_thread.is_alive():
            partial_thread.join(timeout=1.0)

        show_dictation_hud_if_current(
            generation, "dictation_error", "Dictation", "No microphone available"
        )
        time.sleep(2.0)
        hide_dictation_hud_if_current(generation)

        with _dictation_state_lock:
            _reset_dictation_state(cooldown=0.8, generation=generation)

        with DICTATION_LOCK:
            _m_ve_core_config.IS_DICTATION_ACTIVE = False
        return

    try:
        with stream:
            while True:
                with _dictation_state_lock:
                    stale_requested = (
                        generation != _m_ve_core_config._dictation_generation
                    )

                    cancel_requested = _m_ve_core_config._dictation_cancel

                    stop_requested = _m_ve_core_config._dictation_stop

                if stale_requested:
                    with state_lock:
                        is_cancelled = True

                    _dictation_log.debug(
                        "Global dictation became stale: generation=%r current=%r",
                        generation,
                        _m_ve_core_config._dictation_generation,
                    )

                    break

                if cancel_requested:
                    with state_lock:
                        is_cancelled = True

                    _dictation_log.debug("Global dictation: cancel signal received")

                    break

                if stop_requested:
                    _dictation_log.debug("Global dictation: stop signal received")

                    break

                time.sleep(0.02)

    finally:
        is_recording = False
        live_stop_event.set()

        if partial_thread is not None and partial_thread.is_alive():
            partial_thread.join(timeout=2.0)

            if partial_thread.is_alive():
                _dictation_log.warning(
                    "Live partial transcription thread "
                    "is still finishing its current "
                    "transcription"
                )

        with DICTATION_LOCK:
            _m_ve_core_config.IS_DICTATION_ACTIVE = False

    if is_cancelled:
        _dictation_log.debug("Global dictation: cancelled")
        show_dictation_hud_if_current(
            generation, "dictation_cancelled", "Dictation", "Cancelled"
        )
        time.sleep(1.0)
        hide_dictation_hud_if_current(generation)

        with _dictation_state_lock:
            _reset_dictation_state(cooldown=0.8, generation=generation)
        return

    with audio_lock:
        frames_final = total_frames

    if frames_final >= MAX_AUDIO_BUFFER_SIZE:
        _dictation_log.warning(
            f"Global dictation reached maximum length ({MAX_RECORDING_SECONDS}s), truncating"
        )

    audio = take_audio_snapshot()

    if audio is None or len(audio) == 0:
        _dictation_log.debug("Global dictation: no audio captured")
        show_dictation_hud_if_current(
            generation, "dictation_nospeech", "Dictation", "No speech detected"
        )
        time.sleep(1.5)
        hide_dictation_hud_if_current(generation)

        with _dictation_state_lock:
            _reset_dictation_state(cooldown=0.8, generation=generation)
        return

    with _dictation_state_lock:
        _m_ve_core_config._dictation_state = "processing"

    if not GLOBAL_DICTATION_SILENT_FINALIZE:
        show_dictation_hud_if_current(
            generation, "dictation_processing", "Dictation", "Final transcription..."
        )

    _dictation_log.debug("Global dictation: final transcription...")

    try:
        audio_16k = resample_audio(audio, AUDIO_INPUT_SAMPLE_RATE, WHISPER_SAMPLE_RATE)
        raw = transcribe_audio_sync(audio_16k, language=None)
        raw = strip_llm_artifacts(raw, remove_reasoning=True).strip()

    except Exception as e:
        _dictation_log.error(f"Global dictation transcription failed: {e}")
        show_dictation_hud_if_current(
            generation, "dictation_error", "Dictation", "Transcription failed"
        )
        time.sleep(1.5)
        hide_dictation_hud_if_current(generation)

        with _dictation_state_lock:
            _reset_dictation_state(cooldown=0.8, generation=generation)
        return

    if not raw.strip():
        _dictation_log.debug("Global dictation: no speech recognized")
        show_dictation_hud_if_current(
            generation, "dictation_nospeech", "Dictation", "No speech recognized"
        )
        time.sleep(1.5)
        hide_dictation_hud_if_current(generation)

        with _dictation_state_lock:
            _reset_dictation_state(cooldown=0.8, generation=generation)
        return

    final_text = raw

    if GLOBAL_DICTATION_FINAL_CORRECT:
        if not GLOBAL_DICTATION_SILENT_FINALIZE:
            show_dictation_hud_if_current(
                generation, "dictation_processing", "Dictation", "Correcting..."
            )

        _dictation_log.debug(f"Global dictation: raw text = '{raw[:100]}...'")

        try:
            corrected = correct_text_sync(raw)
            corrected = strip_llm_artifacts(corrected, remove_reasoning=True).strip()

            if corrected:
                final_text = corrected
            else:
                _dictation_log.warning(
                    "Global dictation correction empty, using raw text"
                )

        except Exception as e:
            _dictation_log.warning(
                f"Global dictation correction failed, using raw text: {e}"
            )

    if not final_text.strip():
        _dictation_log.warning("Global dictation: final text is empty")
        show_dictation_hud_if_current(
            generation, "dictation_nospeech", "Dictation", "No usable text recognized"
        )
        time.sleep(1.5)
        hide_dictation_hud_if_current(generation)

        with _dictation_state_lock:
            _reset_dictation_state(cooldown=0.8, generation=generation)
        return

    _dictation_log.debug(
        "Global dictation final text = %r",
        final_text[:120],
    )

    with _dictation_state_lock:
        if generation != _m_ve_core_config._dictation_generation:
            _dictation_log.debug(
                "Discarding stale Whisper "
                "dictation result before insert: "
                "generation=%r current=%r",
                generation,
                _m_ve_core_config._dictation_generation,
            )

            return

        submit_after_insert = _m_ve_core_config._dictation_submit_after_insert

    success = _insert_text_at_cursor(final_text)

    if success:
        _dictation_log.debug("Global dictation: final text inserted at cursor")

        if submit_after_insert:
            _dictation_log.debug("Replaying Enter after dictation text insertion")

            _press_enter_after_insert()

        if GLOBAL_DICTATION_SHOW_DONE:
            show_dictation_hud_if_current(
                generation,
                "dictation_done",
                "Dictation",
                final_text[:500],
            )

        try:
            preview = final_text[:80] + "..." if len(final_text) > 80 else final_text
            preview = (
                preview.replace("\\", "\\\\")
                .replace('"', '\\"')
                .replace("\n", " ")
                .replace("\r", " ")
            )

            subprocess.run(
                [
                    "/usr/bin/osascript",
                    "-e",
                    f'display notification "{preview}" with title "Dictation" subtitle "Text inserted"',
                ],
                capture_output=True,
            )
        except Exception:
            pass

    else:
        show_dictation_hud_if_current(
            generation, "dictation_error", "Dictation", "Failed to insert text"
        )
        _dictation_log.error("Global dictation: failed to insert final text")

    if GLOBAL_DICTATION_SHOW_DONE:
        time.sleep(1)

    hide_dictation_hud_if_current(generation)

    with _dictation_state_lock:
        _reset_dictation_state(cooldown=0.8, generation=generation)

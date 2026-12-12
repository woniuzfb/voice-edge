from __future__ import annotations
from ve.core.ports import register_port_hook as _ve_register_port_hook

from typing import (
    Optional,
)
import json
import numpy as np
import os
import queue
import signal
import subprocess
import threading
import time

import ve.audio.edge_tts_engine as _m_ve_audio_edge_tts_engine
import ve.core.config as _m_ve_core_config
from ve.audio.route_monitor import (
    log_persistent_audio_output_state,
    wait_for_audio_route_stability,
)
from ve.audio.utils import (
    _open_audio_input_stream,
)
from ve.core.compat import (
    HAS_APPKIT,
    HAS_QUARTZ,
    NSPasteboard,
    NSPasteboardTypeString,
    Quartz,
)
from ve.core.config import (
    APPLE_SPEECH_FINAL_EXIT_TIMEOUT,
    APPLE_SPEECH_REAPER_LOG_INTERVAL,
    APPLE_SPEECH_RELEASE_COOLDOWN,
    APPLE_SPEECH_RELEASE_COOLDOWN_AFTER_CANCEL,
    APPLE_SPEECH_RESTART_GAP,
    APPLE_SPEECH_SILENCE_STOP_SECONDS,
    APPLE_SPEECH_START_LOCK,
    CURRENT_APPLE_SPEECH_PROCESS_LOCK,
    DICTATION_LOCALE_DEFAULT,
    DICTATION_LOCK,
    ESC_DOUBLE_TAP_WINDOW,
    MAX_AUDIO_BUFFER_SIZE,
    QUESTION_RECORDING_CANCEL_ALL,
    QUESTION_RECORDING_LOCK,
    QUESTION_RECORDING_SKIP,
    QUESTION_RECORDING_STOP,
    SERVER_SHUTTING_DOWN,
    SYNTHETIC_ENTER_EVENT_TAG,
    TTS_OUTPUT_RECOVERY_REQUIRED,
    _APPLE_SPEECH_REAPER_KEYS,
    _APPLE_SPEECH_REAPER_LOCK,
    _app_log,
    _audio_log,
    _dictation_log,
    _dictation_state_lock,
    _shutdown_log,
)
from ve.core.paths import project_root
from ve.speech.hud import hud


def _begin_question_recording_session() -> int:
    """
    Start a new interactive question-recording session.

    Returns:
        The generation assigned to this session.
    """
    pass
    pass
    pass
    pass

    with QUESTION_RECORDING_LOCK:
        old_timer = _m_ve_core_config.QUESTION_RECORDING_ESC_TIMER

        _m_ve_core_config.QUESTION_RECORDING_ESC_TIMER = None
        _m_ve_core_config.QUESTION_RECORDING_LAST_ESC_AT = 0.0

        _m_ve_core_config.QUESTION_RECORDING_GENERATION += 1

        generation = _m_ve_core_config.QUESTION_RECORDING_GENERATION

        QUESTION_RECORDING_STOP.clear()
        QUESTION_RECORDING_SKIP.clear()
        QUESTION_RECORDING_CANCEL_ALL.clear()

        _m_ve_core_config.QUESTION_RECORDING_ACTIVE = True

    if old_timer is not None:
        try:
            old_timer.cancel()
        except Exception:
            pass

    _dictation_log.debug(
        "Interactive question recording session started: generation=%d",
        generation,
    )

    return generation


def _end_question_recording_session(
    generation: int,
):
    """
    End one interactive question-recording session.

    A stale session is not allowed to clear the state of a newer
    question.
    """
    pass
    pass
    pass

    timer = None

    with QUESTION_RECORDING_LOCK:
        if generation != _m_ve_core_config.QUESTION_RECORDING_GENERATION:
            _dictation_log.debug(
                "Ignoring stale question-recording cleanup: generation=%d current=%d",
                generation,
                _m_ve_core_config.QUESTION_RECORDING_GENERATION,
            )

            return

        _m_ve_core_config.QUESTION_RECORDING_ACTIVE = False
        _m_ve_core_config.QUESTION_RECORDING_LAST_ESC_AT = 0.0

        timer = _m_ve_core_config.QUESTION_RECORDING_ESC_TIMER

        _m_ve_core_config.QUESTION_RECORDING_ESC_TIMER = None

    if timer is not None:
        try:
            timer.cancel()
        except Exception:
            pass

    _dictation_log.debug(
        "Interactive question recording session ended: generation=%d",
        generation,
    )


def record_audio_interactive(
    question: str,
    num: int,
    total: int,
    cancel_flag: dict,
) -> Optional[np.ndarray]:
    """
    Record one answer for ask_user_dictation().

    Keyboard behavior:
    - Enter:
        Stop and keep the current recording.
    - Single ESC:
        Skip the current question.
    - Double ESC:
        Cancel the current and all remaining questions.
    """
    pass

    audio_chunks = []
    total_frames = 0
    recording = True

    was_skipped = False
    was_cancelled_all = False

    question_generation = _begin_question_recording_session()

    with DICTATION_LOCK:
        _m_ve_core_config.IS_DICTATION_ACTIVE = True

    def audio_callback(
        indata,
        frames,
        time_info,
        status,
    ):
        nonlocal total_frames

        if not recording:
            return

        if total_frames >= MAX_AUDIO_BUFFER_SIZE:
            return

        remaining = MAX_AUDIO_BUFFER_SIZE - total_frames

        chunk = indata[
            : min(
                frames,
                remaining,
            ),
            0,
        ].copy()

        audio_chunks.append(chunk)

        total_frames += len(chunk)

    hud.show(
        "recording",
        f"Question {num}/{total}",
        question,
    )

    _dictation_log.debug(
        "Dictation Q%d/%d: %s...",
        num,
        total,
        question[:60],
    )

    stream = None

    try:
        try:
            stream = _open_audio_input_stream(audio_callback)

        except Exception as exc:
            _audio_log.error(
                "Failed to open audio input stream: %s",
                exc,
            )

            hud.show(
                "dictation_error",
                f"Question {num}/{total}",
                question,
            )

            time.sleep(2.0)

            return None

        with stream:
            while True:
                if SERVER_SHUTTING_DOWN.is_set():
                    cancel_flag["cancel_all"] = True

                    break

                if QUESTION_RECORDING_CANCEL_ALL.is_set():
                    was_cancelled_all = True
                    cancel_flag["cancel_all"] = True

                    _dictation_log.debug(
                        "Interactive question recording cancelled all: generation=%d",
                        question_generation,
                    )

                    break

                if QUESTION_RECORDING_SKIP.is_set():
                    was_skipped = True
                    _dictation_log.debug(
                        "Interactive question recording skipped: generation=%d",
                        question_generation,
                    )

                    break

                if QUESTION_RECORDING_STOP.is_set():
                    _dictation_log.debug(
                        "Interactive question "
                        "recording stopped: "
                        "generation=%d "
                        "frames=%d",
                        question_generation,
                        total_frames,
                    )

                    break

                if total_frames >= MAX_AUDIO_BUFFER_SIZE:
                    _audio_log.warning("Interactive recording reached maximum length")

                    break

                time.sleep(0.02)

    finally:
        recording = False

        # `with stream` has already stopped/closed the stream before
        # IS_DICTATION_ACTIVE is cleared.
        with DICTATION_LOCK:
            _m_ve_core_config.IS_DICTATION_ACTIVE = False

        _end_question_recording_session(question_generation)

    if was_cancelled_all:
        hud.show(
            "cancelled_all",
            f"Question {num}/{total}",
            question,
        )

        time.sleep(1.0)

        return None

    if was_skipped:
        hud.show(
            "skipped",
            f"Question {num}/{total}",
            question,
        )

        time.sleep(0.8)

        return None

    if total_frames >= MAX_AUDIO_BUFFER_SIZE:
        _audio_log.warning("Recording reached maximum length, truncating")

    if not audio_chunks:
        return None

    try:
        return np.concatenate(audio_chunks)

    except Exception as exc:
        _audio_log.error(
            "Failed to concatenate interactive recording: %s",
            exc,
        )

        return None


def transcribe_question_with_apple_speech() -> tuple[str, Optional[str]]:
    """Return (status, text) for one ask_user_dictation recording.

    Status is one of: ok, skipped, cancelled, or no_speech. This function does
    not display or hide the HUD; ask_user_dictation retains the original HUD
    lifecycle unchanged.
    """
    pass

    question_generation = _begin_question_recording_session()
    with DICTATION_LOCK:
        _m_ve_core_config.IS_DICTATION_ACTIVE = True
    try:
        text = _run_apple_speech_dictation(
            DICTATION_LOCALE_DEFAULT,
            generation=None,
            question_generation=question_generation,
        )
        with QUESTION_RECORDING_LOCK:
            cancelled = QUESTION_RECORDING_CANCEL_ALL.is_set()
            skipped = QUESTION_RECORDING_SKIP.is_set()
    finally:
        with DICTATION_LOCK:
            _m_ve_core_config.IS_DICTATION_ACTIVE = False
        _end_question_recording_session(question_generation)

    if cancelled:
        return "cancelled", None
    if skipped:
        return "skipped", None
    text = str(text or "").strip()
    if not text:
        return "no_speech", None
    return "ok", text


def _handle_enter_during_question_recording() -> bool:
    """
    Route Enter to the active interactive-question recorder.

    Returns:
        True when Enter was consumed by question recording.
        False when no question recording is active.
    """
    with QUESTION_RECORDING_LOCK:
        if not _m_ve_core_config.QUESTION_RECORDING_ACTIVE:
            return False

        generation = _m_ve_core_config.QUESTION_RECORDING_GENERATION

        if QUESTION_RECORDING_CANCEL_ALL.is_set():
            return True

        if QUESTION_RECORDING_SKIP.is_set():
            return True

        QUESTION_RECORDING_STOP.set()

    _dictation_log.debug(
        "Enter swallowed during question "
        "recording: stop current answer "
        "(generation=%d)",
        generation,
    )

    return True


def _commit_question_single_escape(
    generation: int,
):
    """
    Commit a single ESC as 'skip current question'.

    This runs after ESC_DOUBLE_TAP_WINDOW has elapsed without a
    second ESC.
    """
    pass
    pass

    with QUESTION_RECORDING_LOCK:
        if (
            not _m_ve_core_config.QUESTION_RECORDING_ACTIVE
            or generation != _m_ve_core_config.QUESTION_RECORDING_GENERATION
        ):
            return

        _m_ve_core_config.QUESTION_RECORDING_ESC_TIMER = None
        _m_ve_core_config.QUESTION_RECORDING_LAST_ESC_AT = 0.0

        if QUESTION_RECORDING_CANCEL_ALL.is_set():
            return

        QUESTION_RECORDING_SKIP.set()

    _dictation_log.debug(
        "Single ESC committed during question "
        "recording: skip current question "
        "(generation=%d)",
        generation,
    )


def _handle_escape_during_question_recording() -> bool:
    """
    Handle ESC while interactive question recording is active.

    Behavior:
    - First ESC:
        Wait ESC_DOUBLE_TAP_WINDOW before committing a skip.
    - Second ESC within the window:
        Cancel the pending skip and cancel all questions.

    Returns:
        True when ESC belongs to question recording and should be
        swallowed.
        False when no interactive question recording is active.
    """
    pass
    pass

    now = time.monotonic()

    old_timer = None
    start_timer = None
    cancel_all = False
    generation = None

    with QUESTION_RECORDING_LOCK:
        if not _m_ve_core_config.QUESTION_RECORDING_ACTIVE:
            return False

        generation = _m_ve_core_config.QUESTION_RECORDING_GENERATION

        if (
            now - _m_ve_core_config.QUESTION_RECORDING_LAST_ESC_AT
            <= ESC_DOUBLE_TAP_WINDOW
            and _m_ve_core_config.QUESTION_RECORDING_LAST_ESC_AT > 0
        ):
            # Second ESC:
            # cancel the pending single-ESC skip and cancel all.
            old_timer = _m_ve_core_config.QUESTION_RECORDING_ESC_TIMER

            _m_ve_core_config.QUESTION_RECORDING_ESC_TIMER = None
            _m_ve_core_config.QUESTION_RECORDING_LAST_ESC_AT = 0.0

            QUESTION_RECORDING_CANCEL_ALL.set()

            cancel_all = True

        else:
            # First ESC:
            # do not skip immediately because a second ESC may arrive.
            old_timer = _m_ve_core_config.QUESTION_RECORDING_ESC_TIMER

            _m_ve_core_config.QUESTION_RECORDING_LAST_ESC_AT = now

            timer = threading.Timer(
                ESC_DOUBLE_TAP_WINDOW,
                _commit_question_single_escape,
                args=(generation,),
            )

            timer.daemon = True

            _m_ve_core_config.QUESTION_RECORDING_ESC_TIMER = timer
            start_timer = timer

    # Timer operations are performed outside the state lock.
    if old_timer is not None:
        try:
            old_timer.cancel()
        except Exception:
            pass

    if cancel_all:
        _dictation_log.debug(
            "Double ESC detected during question "
            "recording: cancel all questions "
            "(generation=%d)",
            generation,
        )

        # Stop any question TTS or leftover ffmpeg process as well.
        threading.Thread(
            target=_m_ve_audio_edge_tts_engine.stop_tts_immediately,
            kwargs={
                "reason": "question_double_esc",
            },
            daemon=True,
            name="QuestionDoubleEscCancelTTS",
        ).start()

    elif start_timer is not None:
        _dictation_log.debug(
            "First ESC detected during question "
            "recording; waiting %.2fs for "
            "possible second ESC "
            "(generation=%d)",
            ESC_DOUBLE_TAP_WINDOW,
            generation,
        )

        start_timer.start()

    # Always swallow ESC while question recording is active.
    return True


def _insert_text_at_cursor(text: str):
    """Insert text with NSPasteboard and guarded best-effort restoration."""
    if not HAS_APPKIT or NSPasteboard is None:
        _app_log.error("AppKit NSPasteboard unavailable; cannot insert text")
        return False

    pasteboard = NSPasteboard.generalPasteboard()
    try:
        original = pasteboard.stringForType_(NSPasteboardTypeString)
        inserted_text = str(text)

        pasteboard.clearContents()
        if not pasteboard.setString_forType_(
            inserted_text,
            NSPasteboardTypeString,
        ):
            raise RuntimeError("Failed setting NSPasteboard text")
        owned_change_count = int(pasteboard.changeCount())

        time.sleep(0.05)
        _press_cmd_v()

        # Give Electron/WebKit applications more time to consume the paste.
        time.sleep(0.8)
        if int(pasteboard.changeCount()) != owned_change_count:
            _dictation_log.debug(
                "Clipboard changed after dictation paste; skipping restore"
            )
            return True

        current = pasteboard.stringForType_(NSPasteboardTypeString)
        if current != inserted_text:
            _dictation_log.debug(
                "Clipboard contents changed after dictation paste; skipping restore"
            )
            return True

        pasteboard.clearContents()
        if original is not None:
            pasteboard.setString_forType_(
                str(original),
                NSPasteboardTypeString,
            )
        return True

    except Exception as exc:
        _app_log.error("Failed to insert text at cursor: %s", exc)
        return False


def _post_key_event(
    keycode: int,
    down: bool,
    flags: int = 0,
    *,
    user_data: int = 0,
):
    if not HAS_QUARTZ:
        return False

    event = Quartz.CGEventCreateKeyboardEvent(None, keycode, down)  # pyright: ignore[reportAttributeAccessIssue, reportOptionalMemberAccess, reportArgumentType]

    if flags:
        Quartz.CGEventSetFlags(event, flags)  # pyright: ignore[reportAttributeAccessIssue, reportOptionalMemberAccess, reportArgumentType]
    if user_data:
        Quartz.CGEventSetIntegerValueField(  # pyright: ignore[reportAttributeAccessIssue, reportOptionalMemberAccess, reportArgumentType]
            event,
            Quartz.kCGEventSourceUserData,  # pyright: ignore[reportAttributeAccessIssue, reportOptionalMemberAccess, reportArgumentType]
            int(user_data),
        )

    Quartz.CGEventPost(Quartz.kCGHIDEventTap, event)  # pyright: ignore[reportAttributeAccessIssue, reportOptionalMemberAccess, reportArgumentType]
    return True


def _tap_key(keycode: int, delay: float = 0.03, flags: int = 0):
    _post_key_event(keycode, True, flags=flags)
    time.sleep(delay)
    _post_key_event(keycode, False, flags=flags)


def _press_cmd_v():
    V_KEYCODE = 9
    cmd_flag = Quartz.kCGEventFlagMaskCommand  # pyright: ignore[reportAttributeAccessIssue, reportOptionalMemberAccess, reportArgumentType]

    # Send Cmd+V directly by setting command flag on V key events.
    _tap_key(V_KEYCODE, delay=0.03, flags=cmd_flag)


def _press_enter_after_insert():
    """
    Re-send Enter after dictation text has been inserted.

    The synthetic event is tagged with kCGEventSourceUserData so the Quartz
    event tap can distinguish it from a physical Enter.
    """
    try:
        time.sleep(0.12)

        # Return key. Tag both events so the Quartz tap can distinguish the
        # synthetic replay from a physical Enter pressed at the same time.
        _post_key_event(
            36,
            True,
            user_data=SYNTHETIC_ENTER_EVENT_TAG,
        )
        time.sleep(0.03)
        _post_key_event(
            36,
            False,
            user_data=SYNTHETIC_ENTER_EVENT_TAG,
        )

        time.sleep(0.05)
        return True

    except Exception as e:
        _dictation_log.error(f"Failed to replay Enter after dictation insert: {e}")
        return False


def _compute_hud_stream_delta(
    last_partial: str, current_partial: str, hud_text: str
) -> str:
    """
    Compute append-only delta for live HUD preview.

    This compares the previous partial window with the current partial window,
    NOT hud_text with current_partial.

    Why:
    - current_partial may be only the latest rolling window
    - hud_text is accumulated full preview
    - comparing current_partial against hud_text often produces empty delta forever
    """
    last_partial = (last_partial or "").strip()
    current_partial = (current_partial or "").strip()
    hud_text = hud_text or ""

    if not current_partial:
        return ""

    if not last_partial:
        if current_partial in hud_text:
            return ""
        return current_partial

    if current_partial == last_partial:
        return ""

    # If current expands previous:
    # last:    今天下午
    # current: 今天下午三点开会
    # delta:       三点开会
    if current_partial.startswith(last_partial):
        return current_partial[len(last_partial) :]

    # If current is already visible in HUD, do nothing.
    if current_partial in hud_text:
        return ""

    # If previous partial appears inside current partial:
    idx = current_partial.find(last_partial)
    if idx != -1:
        return current_partial[idx + len(last_partial) :]

    # Suffix-prefix overlap:
    # last:    今天下午三点
    # current:       三点开会
    # delta:            开会
    max_overlap = min(len(last_partial), len(current_partial))
    best = 0

    for n in range(max_overlap, 0, -1):
        if last_partial[-n:] == current_partial[:n]:
            best = n
            break

    if best >= 2:
        return current_partial[best:]

    # If no overlap, this is probably a new rolling-window phrase.
    # For HUD preview, append it instead of replacing old text.
    return current_partial


def _register_apple_speech_process(proc: subprocess.Popen):
    pass

    with CURRENT_APPLE_SPEECH_PROCESS_LOCK:
        previous = _m_ve_core_config.CURRENT_APPLE_SPEECH_PROCESS

        if previous is not None and previous is not proc and previous.poll() is None:
            raise RuntimeError(
                f"Another Apple Speech helper is still running: pid={previous.pid}"
            )

        _m_ve_core_config.CURRENT_APPLE_SPEECH_PROCESS = proc


def _clear_apple_speech_process_if_exited(
    proc: subprocess.Popen,
) -> bool:
    pass
    pass

    if proc.poll() is None:
        return False

    with CURRENT_APPLE_SPEECH_PROCESS_LOCK:
        if _m_ve_core_config.CURRENT_APPLE_SPEECH_PROCESS is proc:
            _m_ve_core_config.CURRENT_APPLE_SPEECH_PROCESS = None
            _m_ve_core_config._LAST_APPLE_SPEECH_EXIT_AT = time.monotonic()

            _app_log.info(
                "Cleared exited Apple Speech helper reference: pid=%s, returncode=%s",
                proc.pid,
                proc.returncode,
            )

    return True


def _apple_speech_process_is_running() -> bool:
    with CURRENT_APPLE_SPEECH_PROCESS_LOCK:
        proc = _m_ve_core_config.CURRENT_APPLE_SPEECH_PROCESS

    return proc is not None and proc.poll() is None


def _start_apple_speech_reaper(
    proc: subprocess.Popen,
):
    """
    Observe an Apple Speech helper until it actually exits.

    Important:
    - Never SIGKILL a helper that may still own AVAudioEngine/CoreAudio.
    - Never clear CURRENT_APPLE_SPEECH_PROCESS while the process is alive.
    - The process reference is released only after proc.poll() confirms exit.
    """
    reaper_key = (
        proc.pid,
        id(proc),
    )

    with _APPLE_SPEECH_REAPER_LOCK:
        if reaper_key in _APPLE_SPEECH_REAPER_KEYS:
            return

        _APPLE_SPEECH_REAPER_KEYS.add(reaper_key)

    def reaper():
        try:
            _audio_log.warning(
                "Apple Speech helper is still completing CoreAudio teardown; "
                "retaining process ownership until actual exit: pid=%s",
                proc.pid,
            )

            while proc.poll() is None:
                try:
                    returncode = proc.wait(
                        timeout=APPLE_SPEECH_REAPER_LOG_INTERVAL,
                    )
                except subprocess.TimeoutExpired:
                    _audio_log.warning(
                        "Apple Speech helper is still alive; "
                        "not sending SIGKILL because it may still own "
                        "AVAudioEngine/CoreAudio: pid=%s",
                        proc.pid,
                    )
                    continue

                _shutdown_log.debug(
                    "Apple Speech helper exited after delayed cleanup: "
                    "pid=%s, returncode=%s",
                    proc.pid,
                    returncode,
                )
                break

            if proc.poll() is not None:
                _clear_apple_speech_process_if_exited(proc)

        except Exception:
            _dictation_log.exception(
                "Apple Speech helper reaper failed: pid=%s",
                proc.pid,
            )

        finally:
            with _APPLE_SPEECH_REAPER_LOCK:
                _APPLE_SPEECH_REAPER_KEYS.discard(reaper_key)

    threading.Thread(
        target=reaper,
        daemon=True,
        name=f"AppleSpeechReaper-{proc.pid}",
    ).start()


def _ensure_apple_speech_helper_binary(
    helper_bin: str,
    helper_swift: str,
    helper_plist: str,
) -> bool:
    try:
        source_mtime = os.path.getmtime(helper_swift)
        plist_mtime = os.path.getmtime(helper_plist)

        binary_mtime = os.path.getmtime(helper_bin) if os.path.exists(helper_bin) else 0

        needs_build = (
            not os.path.exists(helper_bin)
            or not os.access(helper_bin, os.X_OK)
            or source_mtime > binary_mtime
            or plist_mtime > binary_mtime
        )

        if not needs_build:
            return True

        _app_log.info("Compiling Apple Speech helper because source is newer")

        result = subprocess.run(
            [
                "/usr/bin/swiftc",
                "-O",
                helper_swift,
                "-o",
                helper_bin,
                "-Xlinker",
                "-sectcreate",
                "-Xlinker",
                "__TEXT",
                "-Xlinker",
                "__info_plist",
                "-Xlinker",
                helper_plist,
            ],
            capture_output=True,
            text=True,
            timeout=60,
        )

        if result.returncode != 0:
            _dictation_log.error(
                "Failed to compile Apple Speech helper:\n%s",
                result.stderr.strip(),
            )
            return False

        os.chmod(helper_bin, 0o755)

        _app_log.info(
            "Apple Speech helper compiled successfully: %s",
            helper_bin,
        )
        return True

    except Exception as e:
        _dictation_log.exception(
            "Apple Speech helper compilation failed: %s",
            e,
        )
        return False


def _handoff_apple_speech_to_dictation() -> bool:
    """Acquire the single Apple Speech/CoreAudio owner before starting Dictation."""
    pass
    with CURRENT_APPLE_SPEECH_PROCESS_LOCK:
        previous = _m_ve_core_config.CURRENT_APPLE_SPEECH_PROCESS
    if previous is not None and previous.poll() is None:
        _dictation_log.debug(
            "Dictation requesting Apple KWS helper handoff: pid=%s", previous.pid
        )
        try:
            previous.terminate()
            previous.wait(timeout=5.0)
        except subprocess.TimeoutExpired:
            _dictation_log.error(
                "Dictation handoff failed: Apple Speech helper still alive after SIGTERM: pid=%s",
                previous.pid,
            )
            return False
        except ProcessLookupError:
            pass
        except Exception:
            _dictation_log.exception(
                "Dictation handoff failed while stopping Apple Speech helper"
            )
            return False
        _clear_apple_speech_process_if_exited(previous)
    if _apple_speech_process_is_running():
        return False
    last_exit = _m_ve_core_config._LAST_APPLE_SPEECH_EXIT_AT
    gap = APPLE_SPEECH_RESTART_GAP - (time.monotonic() - last_exit)
    if last_exit > 0 and gap > 0:
        time.sleep(gap)
    stable = wait_for_audio_route_stability(
        timeout=_m_ve_core_config.VE_VOICE_CHAT_ROUTE_SETTLE_TIMEOUT
    )
    _dictation_log.debug(
        "Dictation Apple Speech handoff route stability: stable=%s", stable
    )
    return bool(stable)


def _run_apple_speech_dictation(
    locale: str = "zh-CN",
    generation: Optional[int] = None,
    *,
    question_generation: Optional[int] = None,
    show_hud: bool = True,
) -> Optional[str]:
    """
    Run Apple Speech helper.

    - partial updates HUD
    - final returns final text
    - _dictation_stop gracefully stops helper and may use last partial as fallback
    - _dictation_cancel gracefully stops helper but discards text
    - generation prevents stale sessions from affecting new dictation sessions
    """
    pass
    pass

    base_dir = str(project_root())
    tools_dir = os.path.join(base_dir, "tools")
    helper_path = os.path.join(tools_dir, "apple_speech_helper.swift")

    if not os.path.exists(helper_path):
        _dictation_log.error(f"Apple speech helper not found: {helper_path}")
        if show_hud:
            hud.show(
                "dictation_error",
                "Apple Dictation",
                "apple_speech_helper.swift not found",
            )
        time.sleep(1.0)
        return None

    helper_bin = os.path.join(tools_dir, "apple_speech_helper")
    helper_swift = os.path.join(tools_dir, "apple_speech_helper.swift")
    helper_plist = os.path.join(tools_dir, "Info.plist")

    if _ensure_apple_speech_helper_binary(helper_bin, helper_swift, helper_plist):
        cmd = [helper_bin, locale]
    else:
        _dictation_log.warning(
            "Using Swift interpreter because helper compilation failed"
        )
        cmd = ["/usr/bin/swift", helper_swift, locale]

    if not _handoff_apple_speech_to_dictation():
        _dictation_log.error("Apple Dictation could not acquire microphone ownership")
        if show_hud:
            hud.show(
                "dictation_error", "Apple Dictation", "Microphone route is still busy"
            )
        return None

    with CURRENT_APPLE_SPEECH_PROCESS_LOCK:
        last_exit_at = _m_ve_core_config._LAST_APPLE_SPEECH_EXIT_AT

    elapsed_since_exit = time.monotonic() - last_exit_at

    if last_exit_at > 0 and elapsed_since_exit < APPLE_SPEECH_RESTART_GAP:
        wait_time = APPLE_SPEECH_RESTART_GAP - elapsed_since_exit

        _dictation_log.debug(
            "Waiting %.2fs before restarting Apple Speech helper "
            "to allow CoreAudio teardown",
            wait_time,
        )

        time.sleep(wait_time)

    _dictation_log.debug(f"Starting Apple Speech helper: {' '.join(cmd)}")

    with APPLE_SPEECH_START_LOCK:
        if _apple_speech_process_is_running():
            _dictation_log.error(
                "Apple Dictation ownership invariant failed: helper still running after handoff"
            )
            return None
        try:
            proc = subprocess.Popen(
                cmd,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                text=True,
                encoding="utf-8",
                bufsize=1,
                env=dict(
                    os.environ,
                    SPEECH_HELPER_ON_DEVICE=(
                        "1" if _m_ve_core_config.VE_VOICE_CHAT_APPLE_ON_DEVICE else "0"
                    ),
                ),
            )
        except OSError as e:
            _dictation_log.exception("Failed to start Apple Speech helper: %s", e)
            if show_hud:
                hud.show(
                    "dictation_error",
                    "Apple Dictation",
                    f"Could not start speech helper: {e}",
                )
            time.sleep(1.0)
            return None
        try:
            _register_apple_speech_process(proc)
        except Exception:
            try:
                proc.terminate()
                proc.wait(timeout=3.0)
            except Exception:
                pass
            raise

    stdout_queue = queue.Queue()
    stderr_queue = queue.Queue()
    stdout_eof = threading.Event()
    stderr_eof = threading.Event()

    def stdout_reader():
        try:
            if proc.stdout:
                for line in proc.stdout:
                    stdout_queue.put(line)
        except Exception as e:
            _app_log.debug(f"Apple Speech stdout reader ended with error: {e}")
        finally:
            stdout_eof.set()

    def stderr_reader():
        try:
            if proc.stderr:
                for line in proc.stderr:
                    stderr_queue.put(line)
        except Exception as e:
            _app_log.debug(f"Apple Speech stderr reader ended with error: {e}")
        finally:
            stderr_eof.set()

    stdout_thread = threading.Thread(
        target=stdout_reader,
        daemon=True,
        name=f"AppleSpeechStdout-{proc.pid}",
    )

    stderr_thread = threading.Thread(
        target=stderr_reader,
        daemon=True,
        name=f"AppleSpeechStderr-{proc.pid}",
    )

    stdout_thread.start()
    stderr_thread.start()

    def stop_helper_gracefully(
        reason: str,
        timeout: float = 5.0,
    ) -> bool:
        """
        Request graceful Apple Speech helper shutdown.

        SIGKILL is disabled by default because killing AVAudioEngine during CoreAudio
        teardown can leave the macOS audio service in a bad state.

        Returns:
            True if the helper exited, otherwise False.
        """
        try:
            if proc.poll() is not None:
                return True

            _shutdown_log.debug(
                "Stopping Apple Speech helper gracefully: %s, pid=%s",
                reason,
                proc.pid,
            )

            proc.terminate()

            try:
                proc.wait(timeout=timeout)
                _shutdown_log.debug(
                    "Apple Speech helper exited gracefully: pid=%s, returncode=%s",
                    proc.pid,
                    proc.returncode,
                )
                return True

            except subprocess.TimeoutExpired:
                _dictation_log.error(
                    "Apple Speech helper did not exit within %.1fs after SIGTERM: "
                    "reason=%s, pid=%s. Refusing immediate SIGKILL to protect CoreAudio.",
                    timeout,
                    reason,
                    proc.pid,
                )

                return False

        except Exception as e:
            _dictation_log.exception(
                "Failed to stop Apple Speech helper cleanly: %s",
                e,
            )
            return proc.poll() is not None

    final_text = None
    last_partial = ""
    last_partial_at = 0.0

    cancel_requested = False
    stop_requested = False
    stale_requested = False

    helper_reported_stopped = False
    helper_exited = False

    shutdown_requested = False
    graceful_finish_requested = False
    graceful_finish_requested_at = 0.0

    final_received = False
    final_received_at = 0.0

    try:
        if question_generation is None and show_hud:
            hud.show(
                "dictation_recording",
                f"Apple Dictation [{locale}]",
                "Listening...",
            )

        while True:
            if question_generation is None:
                with _dictation_state_lock:
                    is_stale = (
                        generation is not None
                        and generation != _m_ve_core_config._dictation_generation
                    )
                    should_cancel = _m_ve_core_config._dictation_cancel
                    should_stop = _m_ve_core_config._dictation_stop
            else:
                with QUESTION_RECORDING_LOCK:
                    is_stale = (
                        question_generation
                        != _m_ve_core_config.QUESTION_RECORDING_GENERATION
                        or QUESTION_RECORDING_SKIP.is_set()
                    )
                    should_cancel = QUESTION_RECORDING_CANCEL_ALL.is_set()
                    should_stop = QUESTION_RECORDING_STOP.is_set()

            if is_stale:
                _dictation_log.debug(
                    f"Apple Speech helper stale session detected: "
                    f"generation={generation}, current={_m_ve_core_config._dictation_generation}"
                )
                stale_requested = True
                final_text = None

                # Stale session should also stop gracefully to release mic.
                helper_exited = stop_helper_gracefully(
                    "stale session",
                    timeout=3.0,
                )
                break

            if should_cancel:
                _dictation_log.debug("Cancelling Apple Speech helper")
                cancel_requested = True
                shutdown_requested = True
                final_text = None

                # Allow SIGKILL after a short grace period.
                # A stuck helper holding the mic is worse than a potential
                # CoreAudio glitch that will recover on next session.
                helper_exited = stop_helper_gracefully(
                    "cancel requested",
                    timeout=3.0,
                )
                break

            # 静音自停(仅 wake 单句听写): 有内容后连续 N 秒无新 partial => 说完了,
            # 复用优雅收尾链路(SIGUSR1 -> helper 出 final + stopped), 不再干等硬墙钟。
            if (
                generation is None
                and question_generation is None
                and last_partial
                and not graceful_finish_requested
                and last_partial_at > 0.0
                and (time.monotonic() - last_partial_at)
                >= APPLE_SPEECH_SILENCE_STOP_SECONDS
            ):
                _dictation_log.debug(
                    "Apple Speech silence stop: no new partial for %.1fs "
                    "(last_partial=%r)",
                    APPLE_SPEECH_SILENCE_STOP_SECONDS,
                    last_partial[-60:],
                )
                should_stop = True

            if should_stop and not graceful_finish_requested:
                _dictation_log.debug(
                    "Requesting graceful Apple Speech finalization: pid=%s",
                    proc.pid,
                )

                stop_requested = True
                shutdown_requested = True
                graceful_finish_requested = True
                graceful_finish_requested_at = time.monotonic()

                try:
                    proc.send_signal(signal.SIGUSR1)
                except Exception as e:
                    _dictation_log.error(
                        "Failed sending SIGUSR1 to Apple Speech helper: %s",
                        e,
                    )

                # Do not break.
                # Continue reading stdout for the final result.

            if proc.poll() is not None and stdout_eof.is_set() and stdout_queue.empty():
                helper_exited = True
                returncode = proc.returncode

                expected_exit = (
                    cancel_requested
                    or stop_requested
                    or stale_requested
                    or final_received
                    or helper_reported_stopped
                )

                if returncode not in (0, None) and not expected_exit:
                    _dictation_log.error(
                        "Apple Speech helper exited abnormally: pid=%s, returncode=%s",
                        proc.pid,
                        returncode,
                    )

                    TTS_OUTPUT_RECOVERY_REQUIRED.set()

                    _dictation_log.warning(
                        "Marked persistent TTS output "
                        "for recovery after abnormal "
                        "Apple Speech helper exit"
                    )

                    log_persistent_audio_output_state(
                        "after Apple Speech helper abnormal exit"
                    )
                else:
                    _dictation_log.debug(
                        "Apple Speech helper exited: "
                        "pid=%s, returncode=%s, "
                        "expected=%s, final_received=%s, "
                        "stopped_event=%s",
                        proc.pid,
                        returncode,
                        expected_exit,
                        final_received,
                        helper_reported_stopped,
                    )

                if not final_received:
                    final_text = None

                break

            if (
                graceful_finish_requested
                and not final_received
                and (time.monotonic() - graceful_finish_requested_at)
                > APPLE_SPEECH_FINAL_EXIT_TIMEOUT
            ):
                _dictation_log.warning(
                    "Apple Speech graceful finalization timed out; "
                    "leaving the helper registered until it actually exits: "
                    "pid=%s",
                    proc.pid,
                )
                break

            if (
                final_received
                and not helper_reported_stopped
                and (time.monotonic() - final_received_at)
                > APPLE_SPEECH_FINAL_EXIT_TIMEOUT
            ):
                _dictation_log.warning(
                    "Apple Speech final result was received, but helper "
                    "did not report stopped within %.1fs; "
                    "returning the final text while retaining helper "
                    "ownership until actual process exit: pid=%s",
                    APPLE_SPEECH_FINAL_EXIT_TIMEOUT,
                    proc.pid,
                )
                break

            try:
                line = stdout_queue.get(timeout=0.05)
            except queue.Empty:
                continue

            line = line.strip()
            if not line:
                continue

            try:
                event = json.loads(line)
            except Exception:
                _dictation_log.debug(f"Apple Speech non-json line: {line}")
                continue

            typ = event.get("type")

            if typ == "started":
                _dictation_log.debug(f"Apple Speech started: {event}")
                continue

            if typ == "partial":
                text = (event.get("text") or "").strip()
                if text and text != last_partial:
                    last_partial = text
                    last_partial_at = time.monotonic()
                    if question_generation is None and show_hud:
                        hud.show(
                            "dictation_recording",
                            f"Apple Dictation [{locale}]",
                            text[-500:],
                        )
                continue

            if typ == "final":
                text = (event.get("text") or "").strip()

                if text:
                    final_text = text

                if not final_received:
                    final_received_at = time.monotonic()

                final_received = True

                _dictation_log.debug(
                    "Apple Speech final result received; "
                    "waiting for helper CoreAudio teardown: "
                    "pid=%s, text=%r",
                    proc.pid,
                    final_text,
                )

                # Do not break here.
                # The helper still needs time to stop AVAudioEngine,
                # remove the input tap, emit "stopped", and exit.
                continue

            if typ == "error":
                err = str(event.get("error", ""))
                _dictation_log.debug(f"Apple Speech error: {err}")
                if show_hud:
                    hud.show("dictation_error", "Apple Dictation", err[:300])
                time.sleep(1.0)
                final_text = None
                break

            if typ == "stopped":
                helper_reported_stopped = True

                _dictation_log.debug(
                    "Apple Speech helper reported CoreAudio teardown complete: pid=%s",
                    proc.pid,
                )

                try:
                    proc.wait(
                        timeout=APPLE_SPEECH_FINAL_EXIT_TIMEOUT,
                    )
                except subprocess.TimeoutExpired:
                    _dictation_log.warning(
                        "Apple Speech helper reported stopped but has not "
                        "exited yet; handing ownership to reaper: pid=%s",
                        proc.pid,
                    )
                else:
                    helper_exited = True
                    _clear_apple_speech_process_if_exited(proc)

                break

        # Fallback behavior:
        # - ESC card text
        # - stale session: discard text
        # - normal stop: use final; if no final, use last partial
        if cancel_requested or stale_requested:
            final_text = None
        elif not final_text and last_partial:
            final_text = last_partial

    finally:
        if proc.poll() is not None:
            helper_exited = True
            stdout_eof.wait(timeout=0.5)
            stderr_eof.wait(timeout=0.5)

        stdout_thread.join(timeout=0.2)
        stderr_thread.join(timeout=0.2)

        if proc.poll() is None and not shutdown_requested and not final_received:
            helper_exited = stop_helper_gracefully(
                "finally cleanup before final result",
                timeout=3.0,
            )

        if proc.poll() is None and final_received:
            _dictation_log.warning(
                "Apple Speech helper produced a final result but "
                "is still completing teardown; refusing SIGTERM/SIGKILL "
                "and retaining process ownership: pid=%s",
                proc.pid,
            )
            _start_apple_speech_reaper(proc)

        # If the helper is still alive, retain the process reference.
        # This deliberately blocks a new Apple Speech session until the
        # old helper has actually released its process lifetime.
        if proc.poll() is None and not helper_exited:
            _dictation_log.warning(
                "Apple Speech helper has not exited; "
                "the process reference will remain registered "
                "until actual exit: pid=%s",
                proc.pid,
            )
            _start_apple_speech_reaper(proc)

        # Drain stderr for diagnostics.
        stderr_lines = []

        try:
            while not stderr_queue.empty():
                err_line = stderr_queue.get_nowait().strip()
                if err_line:
                    stderr_lines.append(err_line)
        except Exception:
            pass

        if stderr_lines:
            _dictation_log.debug(
                "Apple Speech stderr:\n%s",
                "\n".join(stderr_lines[-20:]),
            )

        if cancel_requested or stale_requested:
            time.sleep(APPLE_SPEECH_RELEASE_COOLDOWN_AFTER_CANCEL)
        elif stop_requested:
            time.sleep(APPLE_SPEECH_RELEASE_COOLDOWN)

        # Only clear the global process reference after actual process exit.
        if helper_exited:
            _clear_apple_speech_process_if_exited(proc)
        else:
            _dictation_log.warning(
                "Apple Speech helper is still cleaning up: "
                "pid=%s, stopped_event=%s, shutdown_requested=%s",
                proc.pid,
                helper_reported_stopped,
                shutdown_requested,
            )
            _start_apple_speech_reaper(proc)

    return final_text


_ve_register_port_hook(
    "apple_speech_process_is_running", _apple_speech_process_is_running
)

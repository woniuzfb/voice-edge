from __future__ import annotations
from ve.core.config import GLOBAL_AUDIO_QUEUE_PUT_TIMEOUT
from ve.audio.utils import _normalize_sample_rate
from ve.audio.utils import _device_value

from typing import (
    Awaitable,
    Optional,
    cast,
)
import asyncio
import concurrent.futures
import json
import logging
import numpy as np
import os
import queue
import subprocess
import threading
import time

import ve.audio.state_machine as _m_ve_audio_state_machine
import ve.audio.utils as _m_ve_audio_utils
import ve.core.config as _m_ve_core_config
import ve.core.media_deps as _m_ve_core_media_deps
from ve.core.config import (
    AUDIO_CALLBACK_MAX_AGE,
    AUDIO_INPUT_DEVICE_CHANGED,
    AUDIO_OUTPUT_CLOSE_MAX_ATTEMPTS,
    AUDIO_PROBATION_POLL_INTERVAL,
    AUDIO_PROBATION_SECONDS,
    AUDIO_ROUTE_CHANGE_DEBOUNCE_SECONDS,
    AUDIO_ROUTE_CHANGE_LOCK,
    AUDIO_ROUTE_CHANGE_PENDING,
    AUDIO_ROUTE_MIN_STABLE_SECONDS,
    AUDIO_ROUTE_MONITOR_BIN,
    AUDIO_ROUTE_MONITOR_PROCESS_LOCK,
    AUDIO_ROUTE_MONITOR_READY,
    AUDIO_ROUTE_MONITOR_STOP,
    BLOCK_SIZE,
    DEFAULT_OUTPUT_SAMPLE_RATE,
    DICTATION_LOCK,
    GLOBAL_AUDIO_QUEUE,
    OUTPUT_STREAM_LOCK,
    SERVER_SHUTTING_DOWN,
    TTS_ASYNC_FUTURES,
    TTS_ASYNC_FUTURES_LOCK,
    TTS_ASYNC_LOOP_READY,
    TTS_ASYNC_LOOP_START_LOCK,
    TTS_ASYNC_LOOP_STOPPED,
    TTS_OUTPUT_RECOVERY_REQUIRED,
    VE_AUDIO_LOG_DEBUG,
    _app_log,
    _audio_log,
    _dictation_log,
    _tts_log,
)
from ve.core.media_deps import (
    PORTAUDIO_LIFECYCLE_LOCK,
    _PA_CLOSE_TIMEOUT,
    _pa_call_with_timeout,
    _ve_note_input_device_removed,
    _ve_update_input_device_ids,
)


def _tts_async_loop_worker() -> None:
    """
    Own the process-wide Edge-TTS asyncio event loop.

    Only this thread may:
    - create the loop;
    - call asyncio.set_event_loop();
    - run the loop;
    - close the loop.

    Other threads submit coroutines through
    asyncio.run_coroutine_threadsafe().
    """
    pass

    loop: Optional[asyncio.AbstractEventLoop] = None

    try:
        loop = asyncio.new_event_loop()
        asyncio.set_event_loop(loop)

        _m_ve_core_config.TTS_ASYNC_LOOP = loop
        TTS_ASYNC_LOOP_STOPPED.clear()

        _tts_log.debug(
            "Edge-TTS asyncio loop started: thread=%s loop=%r",
            threading.current_thread().name,
            loop,
        )

        loop.call_soon(TTS_ASYNC_LOOP_READY.set)

        loop.run_forever()

    except Exception:
        _tts_log.exception("Edge-TTS asyncio loop worker failed")
        TTS_ASYNC_LOOP_READY.set()

    finally:
        # Make startup waiters return even when loop creation failed.
        TTS_ASYNC_LOOP_READY.set()

        if loop is not None and not loop.is_closed():
            try:
                pending_tasks = asyncio.all_tasks(loop)
            except Exception:
                pending_tasks = set()

            for task in pending_tasks:
                try:
                    task.cancel()
                except Exception:
                    pass

            if pending_tasks:
                try:
                    loop.run_until_complete(
                        asyncio.gather(
                            *pending_tasks,
                            return_exceptions=True,
                        )
                    )
                except Exception:
                    _tts_log.debug(
                        "Failed while draining cancelled Edge-TTS asyncio tasks",
                        exc_info=True,
                    )

            try:
                loop.run_until_complete(loop.shutdown_asyncgens())
            except Exception:
                _tts_log.debug(
                    "Edge-TTS shutdown_asyncgens failed",
                    exc_info=True,
                )

            shutdown_default_executor = getattr(
                loop,
                "shutdown_default_executor",
                None,
            )

            if callable(shutdown_default_executor):
                try:
                    loop.run_until_complete(
                        cast(Awaitable[object], shutdown_default_executor())
                    )
                except Exception:
                    _tts_log.debug(
                        "Edge-TTS default executor shutdown failed",
                        exc_info=True,
                    )

            try:
                loop.close()
            except Exception:
                _tts_log.debug(
                    "Edge-TTS event loop close failed",
                    exc_info=True,
                )

        _m_ve_core_config.TTS_ASYNC_LOOP = None
        TTS_ASYNC_LOOP_STOPPED.set()

        _tts_log.debug("Edge-TTS asyncio loop stopped")


def start_tts_async_loop() -> bool:
    """
    Start the process-wide Edge-TTS event loop exactly once.

    This function is thread-safe and may be called repeatedly.
    """
    pass

    if SERVER_SHUTTING_DOWN.is_set():
        return False

    loop = _m_ve_core_config.TTS_ASYNC_LOOP
    thread = _m_ve_core_config.TTS_ASYNC_LOOP_THREAD

    if (
        loop is not None
        and not loop.is_closed()
        and loop.is_running()
        and thread is not None
        and thread.is_alive()
    ):
        return True

    with TTS_ASYNC_LOOP_START_LOCK:
        if SERVER_SHUTTING_DOWN.is_set():
            return False

        loop = _m_ve_core_config.TTS_ASYNC_LOOP
        thread = _m_ve_core_config.TTS_ASYNC_LOOP_THREAD

        if (
            loop is not None
            and not loop.is_closed()
            and loop.is_running()
            and thread is not None
            and thread.is_alive()
        ):
            return True

        TTS_ASYNC_LOOP_READY.clear()
        TTS_ASYNC_LOOP_STOPPED.clear()

        thread = threading.Thread(
            target=_tts_async_loop_worker,
            daemon=True,
            name="EdgeTTSAsyncLoop",
        )

        _m_ve_core_config.TTS_ASYNC_LOOP_THREAD = thread
        thread.start()

    ready = TTS_ASYNC_LOOP_READY.wait(timeout=5.0)

    loop = _m_ve_core_config.TTS_ASYNC_LOOP
    thread = _m_ve_core_config.TTS_ASYNC_LOOP_THREAD

    running = (
        ready
        and loop is not None
        and not loop.is_closed()
        and loop.is_running()
        and thread is not None
        and thread.is_alive()
    )

    if not running:
        _tts_log.error(
            "Edge-TTS asyncio loop failed to start: ready=%s loop=%r thread_alive=%s",
            ready,
            loop,
            (thread.is_alive() if thread is not None else False),
        )

    return running


def _remove_tts_async_future(
    future: concurrent.futures.Future,
) -> Optional[int]:
    """
    Remove one completed Future from the tracked set.

    Returns the generation formerly associated with it.
    """
    with TTS_ASYNC_FUTURES_LOCK:
        return TTS_ASYNC_FUTURES.pop(
            future,
            None,
        )


def _on_tts_async_future_done(
    future: concurrent.futures.Future,
) -> None:
    """
    Completion callback executed for an Edge-TTS coroutine.

    Important:
    - this callback is lifecycle-only;
    - it does not play audio;
    - it does not touch PortAudio;
    - it does not enqueue PCM;
    - Future.result() is deliberately not used.
    """
    generation = _remove_tts_async_future(future)

    if future.cancelled():
        _tts_log.debug(
            "Edge-TTS coroutine cancelled: generation=%r",
            generation,
        )
        return

    try:
        error = future.exception()
    except concurrent.futures.CancelledError:
        return
    except Exception:
        _tts_log.exception(
            "Unable to inspect completed Edge-TTS Future: generation=%r",
            generation,
        )
        return

    if error is not None:
        _tts_log.error(
            "Edge-TTS coroutine failed: generation=%r error=%s",
            generation,
            error,
            exc_info=(
                type(error),
                error,
                error.__traceback__,
            ),
        )
        return

    if generation != _get_audio_generation():
        _tts_log.debug(
            "Edge-TTS coroutine completed after its "
            "generation was invalidated: "
            "future_generation=%r current_generation=%r",
            generation,
            _get_audio_generation(),
        )
        return

    _tts_log.debug(
        "Edge-TTS coroutine completed: generation=%r",
        generation,
    )


def submit_tts_coroutine(
    coroutine,
    *,
    generation: int,
) -> Optional[concurrent.futures.Future]:
    """
    Submit an Edge-TTS coroutine to the process-wide loop.

    The returned Future must never be synchronously waited on by
    the TTS playback/control thread.
    """
    if coroutine is None:
        raise ValueError("coroutine must not be None")

    if SERVER_SHUTTING_DOWN.is_set():
        try:
            coroutine.close()
        except Exception:
            pass
        return None

    if not start_tts_async_loop():
        try:
            coroutine.close()
        except Exception:
            pass
        return None

    loop = _m_ve_core_config.TTS_ASYNC_LOOP

    if loop is None or loop.is_closed() or not loop.is_running():
        try:
            coroutine.close()
        except Exception:
            pass

        _tts_log.error(
            "Cannot submit Edge-TTS coroutine because the dedicated loop is not running"
        )
        return None

    # Do a generation check before scheduling.
    if generation != _get_audio_generation():
        try:
            coroutine.close()
        except Exception:
            pass
        return None

    try:
        future = asyncio.run_coroutine_threadsafe(
            coroutine,
            loop,
        )
    except Exception:
        try:
            coroutine.close()
        except Exception:
            pass

        _tts_log.exception(
            "Failed to submit Edge-TTS coroutine: generation=%d",
            generation,
        )
        return None

    with TTS_ASYNC_FUTURES_LOCK:
        # A generation change may have happened between the earlier
        # check and run_coroutine_threadsafe().
        if generation != _get_audio_generation():
            future.cancel()
            return None

        TTS_ASYNC_FUTURES[future] = generation

    future.add_done_callback(_on_tts_async_future_done)

    return future


def cancel_tts_async_futures_before_generation(
    generation: int,
) -> int:
    """
    Cancel all Edge-TTS coroutines from older audio generations.

    Future.cancel() is thread-safe for the Future returned by
    run_coroutine_threadsafe(); cancellation is propagated to the
    asyncio Task running inside TTS_ASYNC_LOOP.
    """
    futures_to_cancel: list[concurrent.futures.Future] = []

    with TTS_ASYNC_FUTURES_LOCK:
        for future, future_generation in list(TTS_ASYNC_FUTURES.items()):
            if future_generation < generation and not future.done():
                futures_to_cancel.append(future)

    cancelled = 0

    for future in futures_to_cancel:
        try:
            if future.cancel():
                cancelled += 1
        except Exception:
            _tts_log.debug(
                "Failed to cancel stale Edge-TTS Future",
                exc_info=True,
            )

    if cancelled:
        _tts_log.debug(
            "Cancelled %d stale Edge-TTS coroutine(s): current_generation=%d",
            cancelled,
            generation,
        )

    return cancelled


def cancel_all_tts_async_futures() -> int:
    """
    Cancel every tracked Edge-TTS coroutine.
    Used only by process shutdown.
    """
    with TTS_ASYNC_FUTURES_LOCK:
        futures = list(TTS_ASYNC_FUTURES.keys())

    cancelled = 0

    for future in futures:
        try:
            if not future.done() and future.cancel():
                cancelled += 1
        except Exception:
            _tts_log.debug(
                "Failed to cancel Edge-TTS Future during shutdown",
                exc_info=True,
            )

    return cancelled


def stop_tts_async_loop() -> bool:
    """
    Stop the process-wide Edge-TTS event loop.

    This is a shutdown-only function. Do not call it for ordinary
    TTS cancellation or generation changes.
    """
    pass

    cancelled = cancel_all_tts_async_futures()

    if cancelled:
        _tts_log.debug(
            "Cancelled %d Edge-TTS coroutine(s) during shutdown",
            cancelled,
        )

    loop = _m_ve_core_config.TTS_ASYNC_LOOP

    if loop is not None and not loop.is_closed() and loop.is_running():
        try:
            loop.call_soon_threadsafe(loop.stop)
        except Exception:
            _tts_log.debug(
                "Failed to request Edge-TTS loop stop",
                exc_info=True,
            )

    thread = _m_ve_core_config.TTS_ASYNC_LOOP_THREAD

    if (
        thread is not None
        and thread.is_alive()
        and thread is not threading.current_thread()
    ):
        thread.join(timeout=5.0)

    stopped = thread is None or not thread.is_alive()

    if stopped:
        if _m_ve_core_config.TTS_ASYNC_LOOP_THREAD is thread:
            _m_ve_core_config.TTS_ASYNC_LOOP_THREAD = None
    else:
        assert thread is not None
        _tts_log.error(
            "Edge-TTS asyncio loop thread remains "
            "alive after shutdown timeout: "
            "thread=%s ident=%s",
            thread.name,
            thread.ident,
        )

    return stopped


def _find_portaudio_output_device_by_name(
    target_name: Optional[str],
) -> Optional[int]:
    """
    Find an output-capable PortAudio device matching the native
    CoreAudio default-output name.
    """
    target_name = str(target_name or "").strip()

    if not target_name:
        return None

    try:
        devices = _m_ve_core_media_deps.sd.query_devices()

    except Exception:
        _audio_log.exception(
            "Failed to enumerate PortAudio devices while matching output route"
        )

        return None

    exact_matches = []
    partial_matches = []

    target_lower = target_name.lower()

    for index, device in enumerate(devices):
        try:
            output_channels = int(
                _m_ve_audio_utils._device_value(
                    device,
                    "max_output_channels",
                    0,
                )
                or 0
            )

            if output_channels <= 0:
                continue

            device_name = str(
                _m_ve_audio_utils._device_value(
                    device,
                    "name",
                    "",
                )
                or ""
            ).strip()

            if not device_name:
                continue

            device_lower = device_name.lower()

            if device_lower == target_lower:
                exact_matches.append(index)

            elif target_lower in device_lower or device_lower in target_lower:
                partial_matches.append(index)

        except Exception:
            continue

    matches = exact_matches or partial_matches

    if not matches:
        _audio_log.warning(
            "No PortAudio output device matches CoreAudio target: %r",
            target_name,
        )

        return None

    selected = matches[0]

    if len(matches) > 1:
        _audio_log.warning(
            "Multiple PortAudio output devices "
            "match CoreAudio target %r: %r; "
            "selecting index=%d",
            target_name,
            matches,
            selected,
        )

    return selected


def refresh_portaudio_after_route_change(
    *,
    target_output_name: Optional[str],
) -> Optional[int]:
    """
    Reinitialize PortAudio after a native CoreAudio route change.

    Returns:
        The refreshed PortAudio output-device index on success.
        None on failure or when it is unsafe to refresh.
    """
    with DICTATION_LOCK:
        dictation_active = _m_ve_core_config.IS_DICTATION_ACTIVE

    if dictation_active:
        _dictation_log.warning(
            "Deferring PortAudio refresh because dictation/input capture is active"
        )

        return None

    with PORTAUDIO_LIFECYCLE_LOCK:
        _audio_log.warning(
            "Refreshing PortAudio device snapshot: CoreAudio target=%r",
            target_output_name,
        )

        # The persistent output stream must already be closed before
        # terminating PortAudio.
        if _m_ve_core_config.OUTPUT_STREAM is not None:
            _audio_log.error(
                "Refusing to terminate PortAudio while OUTPUT_STREAM still exists"
            )

            return None

        before_default = None
        before_devices = None

        try:
            before_default = repr(_m_ve_core_media_deps.sd.default.device)

            if VE_AUDIO_LOG_DEBUG:
                before_devices = repr(_m_ve_core_media_deps.sd.query_devices())

        except Exception:
            pass

        try:
            _m_ve_core_media_deps.sd._terminate()
        except Exception:
            _audio_log.exception(
                "PortAudio termination failed; attempting one recovery initialization"
            )

            try:
                _m_ve_core_media_deps.sd._initialize()
            except Exception:
                _audio_log.exception("PortAudio recovery initialization failed")

            return None

        time.sleep(0.25)

        try:
            _m_ve_core_media_deps.sd._initialize()
        except Exception:
            _audio_log.exception("PortAudio initialization failed after route change")
            return None

        try:
            reset_sounddevice_defaults = getattr(
                _m_ve_core_media_deps.sd.default, "reset", None
            )
            if callable(reset_sounddevice_defaults):
                reset_sounddevice_defaults()

        except Exception:
            _audio_log.debug(
                "sounddevice default reset failed",
                exc_info=True,
            )

        try:
            refreshed_default = _m_ve_core_media_deps.sd.default.device

            refreshed_devices = _m_ve_core_media_deps.sd.query_devices()

            _audio_log.debug(
                "PortAudio refreshed: "
                "before_default=%s "
                "after_default=%r "
                "device_count=%d",
                before_default,
                refreshed_default,
                len(refreshed_devices),
            )

            _audio_log.debug(
                "PortAudio devices before refresh: %s",
                before_devices,
            )

            _audio_log.debug(
                "PortAudio devices after refresh: %r",
                refreshed_devices,
            )

        except Exception:
            _audio_log.exception("Failed to query PortAudio after refresh")

            return None

        matched_index = _find_portaudio_output_device_by_name(target_output_name)

        if matched_index is not None:
            try:
                matched_info = _m_ve_core_media_deps.sd.query_devices(matched_index)

                _audio_log.debug(
                    "Matched CoreAudio output to "
                    "PortAudio device: "
                    "target=%r index=%d name=%r "
                    "sample_rate=%r",
                    target_output_name,
                    matched_index,
                    _m_ve_audio_utils._device_value(
                        matched_info,
                        "name",
                        None,
                    ),
                    _m_ve_audio_utils._device_value(
                        matched_info,
                        "default_samplerate",
                        None,
                    ),
                )

            except Exception:
                pass

            return matched_index

        # Fallback only if the refreshed PortAudio default itself is
        # valid and now matches the native route.
        fallback_index = _get_default_output_device_index()

        if fallback_index is None:
            _audio_log.error(
                "PortAudio refresh completed, but no output device is available"
            )

            return None

        try:
            fallback_info = _m_ve_core_media_deps.sd.query_devices(fallback_index)

            fallback_name = str(
                _m_ve_audio_utils._device_value(
                    fallback_info,
                    "name",
                    "",
                )
                or ""
            )

        except Exception:
            fallback_name = ""

        if (
            target_output_name
            and fallback_name.casefold() != str(target_output_name).casefold()
        ):
            _audio_log.error(
                "PortAudio is still stale after "
                "terminate/initialize: "
                "CoreAudio target=%r "
                "PortAudio default=%r index=%r",
                target_output_name,
                fallback_name,
                fallback_index,
            )

            return None

        return fallback_index


def wait_for_audio_route_stability(
    *,
    timeout: float = 5.0,
) -> bool:
    """
    Wait until no new CoreAudio route notification has arrived for
    AUDIO_ROUTE_MIN_STABLE_SECONDS.
    """
    deadline = time.monotonic() + timeout

    while time.monotonic() < deadline:
        last_change_at = _m_ve_core_config.AUDIO_ROUTE_LAST_CHANGE_AT

        if last_change_at <= 0:
            return True

        stable_for = time.monotonic() - last_change_at

        if stable_for >= AUDIO_ROUTE_MIN_STABLE_SECONDS:
            _audio_log.debug(
                "CoreAudio route stable for %.2fs: output_id=%r output_name=%r",
                stable_for,
                _m_ve_core_config.AUDIO_ROUTE_LAST_OUTPUT_ID,
                _m_ve_core_config.AUDIO_ROUTE_LAST_OUTPUT_NAME,
            )

            return True

        time.sleep(0.1)

    _audio_log.warning(
        "CoreAudio route did not remain stable within %.1fs",
        timeout,
    )

    return False


def _schedule_coreaudio_route_change(
    event: dict,
):
    pass
    pass
    pass
    pass
    pass
    pass
    pass
    pass

    event = dict(event)
    selector = event.get("selector")

    output_id = event.get("default_output_id")
    output_name = event.get("default_output_name")
    input_id = event.get("default_input_id")
    input_name = event.get("default_input_name")

    with AUDIO_ROUTE_CHANGE_LOCK:
        old_output_id = _m_ve_core_config.AUDIO_ROUTE_LAST_OUTPUT_ID

        if output_id is not None:
            _m_ve_core_config.AUDIO_ROUTE_LAST_OUTPUT_ID = output_id
        if output_name:
            _m_ve_core_config.AUDIO_ROUTE_LAST_OUTPUT_NAME = str(output_name)

        if input_id is not None:
            _m_ve_core_config.AUDIO_ROUTE_LAST_INPUT_ID = input_id
        if input_name:
            _m_ve_core_config.AUDIO_ROUTE_LAST_INPUT_NAME = str(input_name)

        _m_ve_core_config.AUDIO_ROUTE_LAST_SWIFT_SNAPSHOT = event

        output_changed = (
            old_output_id is not None
            and output_id is not None
            and output_id != old_output_id
        )

        # helper 启动后的第一次完整 snapshot 仅用于建立初始状态
        initial_snapshot = old_output_id is None

        if initial_snapshot:
            _audio_log.debug(
                "CoreAudio initial output snapshot: output_id=%r output_name=%r",
                output_id,
                output_name,
            )
            return

        if not output_changed:
            _tts_log.debug(
                "[AUDIO ROUTE CHANGE] output unchanged; "
                "no TTS recovery required: "
                "selector=%r output_id=%r output_name=%r",
                selector,
                output_id,
                output_name,
            )
            return

        _m_ve_core_config.AUDIO_ROUTE_LAST_CHANGE_AT = time.monotonic()
        _m_ve_core_config.AUDIO_ROUTE_CHANGE_SEQUENCE += 1
        sequence = _m_ve_core_config.AUDIO_ROUTE_CHANGE_SEQUENCE

        old_timer = _m_ve_core_config.AUDIO_ROUTE_CHANGE_TIMER
        if old_timer is not None:
            old_timer.cancel()

        timer = threading.Timer(
            AUDIO_ROUTE_CHANGE_DEBOUNCE_SECONDS,
            _finalize_coreaudio_route_change,
            args=(sequence,),
        )
        timer.daemon = True
        _m_ve_core_config.AUDIO_ROUTE_CHANGE_TIMER = timer
        timer.start()

    _audio_log.debug(
        "[AUDIO ROUTE CHANGE] "
        "selector=%s "
        "output_id=%r "
        "output_name=%r "
        "input_id=%r "
        "input_name=%r "
        "sequence=%d "
        "debounce=%.2fs",
        selector,
        output_id,
        output_name,
        input_id,
        input_name,
        sequence,
        AUDIO_ROUTE_CHANGE_DEBOUNCE_SECONDS,
    )


def _finalize_coreaudio_route_change(
    sequence: int,
):
    pass

    with AUDIO_ROUTE_CHANGE_LOCK:
        # 如果这是被后续通知取代的旧 Timer，直接忽略。
        if sequence != _m_ve_core_config.AUDIO_ROUTE_CHANGE_SEQUENCE:
            _audio_log.debug(
                "Ignoring stale CoreAudio "
                "route-change timer: "
                "timer_sequence=%d "
                "current_sequence=%d",
                sequence,
                _m_ve_core_config.AUDIO_ROUTE_CHANGE_SEQUENCE,
            )

            return

        _m_ve_core_config.AUDIO_ROUTE_CHANGE_TIMER = None

    AUDIO_ROUTE_CHANGE_PENDING.set()
    TTS_OUTPUT_RECOVERY_REQUIRED.set()

    _tts_log.debug(
        "[AUDIO ROUTE CHANGE] "
        "notifications settled; "
        "output_id=%r "
        "output_name=%r "
        "input_id=%r "
        "input_name=%r; "
        "TTS output marked for recovery",
        _m_ve_core_config.AUDIO_ROUTE_LAST_OUTPUT_ID,
        _m_ve_core_config.AUDIO_ROUTE_LAST_OUTPUT_NAME,
        _m_ve_core_config.AUDIO_ROUTE_LAST_INPUT_ID,
        _m_ve_core_config.AUDIO_ROUTE_LAST_INPUT_NAME,
    )


def _ensure_audio_route_monitor_binary(
    helper_bin: str,
    helper_swift: str,
) -> bool:
    try:
        source_mtime = os.path.getmtime(helper_swift)

        binary_mtime = (
            os.path.getmtime(helper_bin) if os.path.exists(helper_bin) else 0.0
        )

        needs_build = (
            not os.path.exists(helper_bin)
            or not os.access(
                helper_bin,
                os.X_OK,
            )
            or source_mtime > binary_mtime
        )

        if not needs_build:
            return True

        _audio_log.debug("Compiling CoreAudio route monitor")

        result = subprocess.run(
            [
                "/usr/bin/swiftc",
                "-O",
                helper_swift,
                "-o",
                helper_bin,
            ],
            capture_output=True,
            text=True,
            timeout=60,
        )

        if result.returncode != 0:
            _audio_log.error(
                "Failed to compile CoreAudio route monitor:\n%s",
                result.stderr.strip(),
            )

            return False

        os.chmod(
            helper_bin,
            0o755,
        )

        _audio_log.debug(
            "CoreAudio route monitor compiled: %s",
            helper_bin,
        )

        return True

    except Exception:
        _audio_log.exception("CoreAudio route monitor compilation failed")

        return False


def _audio_route_monitor_reader(
    retry_backoff_base: float = 1.0,
    retry_backoff_max: float = 30.0,
):
    pass
    pass
    pass
    pass
    pass
    pass
    pass

    helper_swift = _m_ve_core_config.AUDIO_ROUTE_MONITOR_SWIFT
    helper_bin = AUDIO_ROUTE_MONITOR_BIN

    if not os.path.exists(helper_swift):
        _audio_log.warning(
            "CoreAudio route monitor source disappeared before reader startup: %s",
            helper_swift,
        )

        AUDIO_ROUTE_MONITOR_READY.set()
        return

    if not _ensure_audio_route_monitor_binary(
        helper_bin,
        helper_swift,
    ):
        AUDIO_ROUTE_MONITOR_READY.set()
        return

    consecutive_failures = 0
    base = max(0.01, float(retry_backoff_base))
    max_delay = max(base, float(retry_backoff_max))

    try:
        while not AUDIO_ROUTE_MONITOR_STOP.is_set():
            process = None
            started_received = False
            fatal_error_received = False

            try:
                process = subprocess.Popen(
                    [
                        helper_bin,
                    ],
                    stdout=subprocess.PIPE,
                    # helper 正常情况下只向 stdout 写 JSON。
                    # 合并 stderr 可以避免 stderr pipe 未被持续消费时堵塞。
                    stderr=subprocess.STDOUT,
                    text=True,
                    encoding="utf-8",
                    bufsize=1,
                )

                with AUDIO_ROUTE_MONITOR_PROCESS_LOCK:
                    _m_ve_core_config.AUDIO_ROUTE_MONITOR_PROCESS = process
                if AUDIO_ROUTE_MONITOR_STOP.is_set():
                    break

                _audio_log.debug(
                    "CoreAudio route monitor started: pid=%s",
                    process.pid,
                )

                if process.stdout is None:
                    raise RuntimeError("CoreAudio route monitor has no stdout pipe")

                for line in process.stdout:
                    if AUDIO_ROUTE_MONITOR_STOP.is_set():
                        break

                    line = line.strip()

                    if not line:
                        continue

                    try:
                        event = json.loads(line)

                    except json.JSONDecodeError:
                        _audio_log.warning(
                            "CoreAudio route monitor non-JSON output: %r",
                            line,
                        )

                        continue

                    if not isinstance(
                        event,
                        dict,
                    ):
                        _audio_log.warning(
                            "CoreAudio route monitor returned non-object JSON: %r",
                            event,
                        )

                        continue

                    event_type = event.get("type")

                    if event_type == "started":
                        _m_ve_core_config.AUDIO_ROUTE_LAST_SWIFT_SNAPSHOT = dict(event)

                        _m_ve_core_config.AUDIO_ROUTE_LAST_OUTPUT_ID = event.get(
                            "default_output_id"
                        )

                        _m_ve_core_config.AUDIO_ROUTE_LAST_OUTPUT_NAME = event.get(
                            "default_output_name"
                        )

                        _m_ve_core_config.AUDIO_ROUTE_LAST_INPUT_ID = event.get(
                            "default_input_id"
                        )

                        _m_ve_core_config.AUDIO_ROUTE_LAST_INPUT_NAME = event.get(
                            "default_input_name"
                        )

                        # 忠实镜像当前默认输入 id(缺失即 None), 供无麦闸门判据 (b)。started 快照
                        # 无默认输入时字段缺失 -> None, 与 helper code=10 条件一致。
                        _m_ve_core_config._AUDIO_DEFAULT_INPUT_ID = event.get(
                            "default_input_id"
                        )

                        # 用 started 快照初始化已知输入设备集合(旧二进制无此字段则
                        # 不动作, 见 helper)。
                        _ve_update_input_device_ids(event)

                        started_received = True
                        consecutive_failures = 0

                        _audio_log.debug(
                            "CoreAudio route monitor ready: "
                            "output_id=%r "
                            "output_name=%r "
                            "input_id=%r "
                            "input_name=%r",
                            _m_ve_core_config.AUDIO_ROUTE_LAST_OUTPUT_ID,
                            _m_ve_core_config.AUDIO_ROUTE_LAST_OUTPUT_NAME,
                            _m_ve_core_config.AUDIO_ROUTE_LAST_INPUT_ID,
                            _m_ve_core_config.AUDIO_ROUTE_LAST_INPUT_NAME,
                        )

                        AUDIO_ROUTE_MONITOR_READY.set()
                        continue

                    if event_type == "audio_route_changed":
                        selector = event.get("selector")

                        # 忠实镜像当前默认输入 id(供无麦闸门判据 (b)), 在 selector 分派【之前】统一刷新:
                        # emitEvent 每个事件都并入 outputSnapshot(), 无默认输入时 default_input_id 字段
                        # 缺失 -> None。关键: 这样"关耳机"的 default_input 移除事件(input_id 缺失)会把镜像
                        # 归零, 而不像 AUDIO_ROUTE_LAST_INPUT_ID 那样被"保留旧值"守卫钉在 165 上。
                        _m_ve_core_config._AUDIO_DEFAULT_INPUT_ID = event.get(
                            "default_input_id"
                        )

                        if selector in (
                            "devices",
                            "default_output",
                            # numberAddresses==0 时 Swift 回退到 *_changed 变体; 一并纳入,
                            # 堵住既有匹配对该退化路径的盲区(不只本子系统, route-change 也受益)。
                            "devices_changed",
                            "default_output_changed",
                        ):
                            # 设备表变化时刷新已知输入设备集合; 若上次刷新过的输入
                            # 设备已不在表中, helper 内部会失效去重标记(精确, 不误伤纯输出设备增删)。
                            # 时序: PENDING 由下面 _schedule 的 debounce 定时器异步置位, 必在本轮事件
                            # burst 处理完之后, 故 consumer 读到的标记必然已是更新后的 -> 无竞态。
                            _ve_update_input_device_ids(event)
                            # 设备列表变化(含麦克风增删)通知等待输入设备的消费者即时唤醒。
                            AUDIO_INPUT_DEVICE_CHANGED.set()
                            _schedule_coreaudio_route_change(event)

                        elif selector in ("default_input", "default_input_changed"):
                            input_id = event.get("default_input_id")

                            input_name = event.get("default_input_name")

                            if input_id is not None:
                                _m_ve_core_config.AUDIO_ROUTE_LAST_INPUT_ID = input_id
                            else:
                                # 输入设备移除: 失效语音助手的刷新去重标记, 保证重连必刷新一次
                                # (否则残留旧 input_id 会让重连被误判为"同设备抖动"而不恢复 KWS)。
                                _ve_note_input_device_removed()

                            if input_name:
                                _m_ve_core_config.AUDIO_ROUTE_LAST_INPUT_NAME = str(
                                    input_name
                                )

                            # 默认输入切换(如插入/移除麦克风)通知等待输入设备的消费者即时唤醒。
                            AUDIO_INPUT_DEVICE_CHANGED.set()

                            _tts_log.debug(
                                "[AUDIO ROUTE CHANGE] "
                                "input-only change observed; "
                                "input_id=%r input_name=%r; "
                                "TTS output recovery not requested",
                                input_id,
                                input_name,
                            )

                        else:
                            _audio_log.debug(
                                "Ignoring unknown CoreAudio route selector: %r",
                                selector,
                            )

                        continue

                    if event_type == "error":
                        _audio_log.error(
                            "CoreAudio route monitor reported an error: %r",
                            event,
                        )

                        continue

                    if event_type == "fatal_error":
                        _audio_log.error(
                            "CoreAudio route monitor reported a fatal error: %r",
                            event,
                        )

                        fatal_error_received = True
                        AUDIO_ROUTE_MONITOR_READY.set()
                        break

                    if event_type == "stopped":
                        _audio_log.warning("CoreAudio route monitor reported stopped")

                        continue

                    _audio_log.debug(
                        "Ignoring unknown CoreAudio monitor event: %r",
                        event,
                    )

                returncode = process.wait()

                if not started_received:
                    AUDIO_ROUTE_MONITOR_READY.set()

                if (
                    not AUDIO_ROUTE_MONITOR_STOP.is_set()
                    and not fatal_error_received
                    and returncode != 0
                ):
                    _audio_log.error(
                        "CoreAudio route monitor exited unexpectedly: returncode=%s",
                        returncode,
                    )

                elif not AUDIO_ROUTE_MONITOR_STOP.is_set() and not fatal_error_received:
                    _audio_log.warning(
                        "CoreAudio route monitor exited without a stop request: returncode=%s",
                        returncode,
                    )

            except Exception:
                _audio_log.exception("CoreAudio route monitor reader failed")

                AUDIO_ROUTE_MONITOR_READY.set()

            finally:
                with AUDIO_ROUTE_MONITOR_PROCESS_LOCK:
                    if _m_ve_core_config.AUDIO_ROUTE_MONITOR_PROCESS is process:
                        _m_ve_core_config.AUDIO_ROUTE_MONITOR_PROCESS = None

                if process is not None:
                    _m_ve_audio_utils._terminate_and_reap_process(process)

            if AUDIO_ROUTE_MONITOR_STOP.is_set() or fatal_error_received:
                break

            # 首次启动失败进入退避前立即置位，避免 start_audio_route_monitor() 卡满超时。
            AUDIO_ROUTE_MONITOR_READY.set()
            consecutive_failures += 1
            delay = min(max_delay, base * (2 ** min(consecutive_failures - 1, 5)))
            if consecutive_failures == 1 or consecutive_failures % 10 == 0:
                _audio_log.warning(
                    "CoreAudio route monitor restarting in %.2fs (attempt=%d)",
                    delay,
                    consecutive_failures,
                )
            else:
                _audio_log.debug(
                    "CoreAudio route monitor restarting in %.2fs (attempt=%d)",
                    delay,
                    consecutive_failures,
                )
            if AUDIO_ROUTE_MONITOR_STOP.wait(timeout=delay):
                break
    finally:
        # 确保 start_audio_route_monitor() 不会一直等到超时。
        AUDIO_ROUTE_MONITOR_READY.set()

        _audio_log.debug("CoreAudio route monitor reader exited")


def start_audio_route_monitor() -> bool:
    pass
    pass
    pass
    pass
    pass
    pass
    pass
    pass

    if not os.path.isfile(_m_ve_core_config.AUDIO_ROUTE_MONITOR_SWIFT):
        AUDIO_ROUTE_MONITOR_READY.set()
        _m_ve_core_config.AUDIO_ROUTE_MONITOR_THREAD = None
        _audio_log.debug(
            "CoreAudio route monitor disabled: optional Swift source is absent: %s",
            _m_ve_core_config.AUDIO_ROUTE_MONITOR_SWIFT,
        )
        return False

    thread = _m_ve_core_config.AUDIO_ROUTE_MONITOR_THREAD

    if thread is not None and thread.is_alive():
        with AUDIO_ROUTE_MONITOR_PROCESS_LOCK:
            process = _m_ve_core_config.AUDIO_ROUTE_MONITOR_PROCESS

        return process is not None and process.poll() is None

    AUDIO_ROUTE_MONITOR_STOP.clear()
    AUDIO_ROUTE_MONITOR_READY.clear()

    # Clear state from a previous helper process. Otherwise a failed
    # restart may be mistaken for a successful startup.
    _m_ve_core_config.AUDIO_ROUTE_LAST_SWIFT_SNAPSHOT = None
    _m_ve_core_config.AUDIO_ROUTE_LAST_OUTPUT_ID = None
    _m_ve_core_config.AUDIO_ROUTE_LAST_OUTPUT_NAME = None
    _m_ve_core_config.AUDIO_ROUTE_LAST_INPUT_ID = None
    _m_ve_core_config.AUDIO_ROUTE_LAST_INPUT_NAME = None
    # 一并清空已知输入设备集合, 待新 helper 的 started 事件重新填充。
    _m_ve_core_config._AUDIO_INPUT_DEVICE_IDS = frozenset()
    # 清空默认输入镜像, 待新 helper 的 started 事件重新填充(SNAPSHOT 守卫保证在此之前
    # 无麦闸门判据 (b) 不会误触发)。
    _m_ve_core_config._AUDIO_DEFAULT_INPUT_ID = None

    thread = threading.Thread(
        target=_audio_route_monitor_reader,
        daemon=True,
        name="CoreAudioRouteMonitor",
    )

    _m_ve_core_config.AUDIO_ROUTE_MONITOR_THREAD = thread

    thread.start()

    ready = AUDIO_ROUTE_MONITOR_READY.wait(timeout=5.0)

    with AUDIO_ROUTE_MONITOR_PROCESS_LOCK:
        process = _m_ve_core_config.AUDIO_ROUTE_MONITOR_PROCESS

    running = (
        ready
        and thread.is_alive()
        and process is not None
        and process.poll() is None
        and _m_ve_core_config.AUDIO_ROUTE_LAST_SWIFT_SNAPSHOT is not None
    )

    _audio_log.debug(
        "CoreAudio route monitor startup: ready=%s running=%s thread_alive=%s pid=%r",
        ready,
        running,
        thread.is_alive(),
        (process.pid if process is not None else None),
    )

    return running


def stop_audio_route_monitor(
    *,
    clear_pending: bool = False,
):
    pass
    pass
    pass

    AUDIO_ROUTE_MONITOR_STOP.set()

    with AUDIO_ROUTE_CHANGE_LOCK:
        _m_ve_core_config.AUDIO_ROUTE_CHANGE_SEQUENCE += 1

        timer = _m_ve_core_config.AUDIO_ROUTE_CHANGE_TIMER
        _m_ve_core_config.AUDIO_ROUTE_CHANGE_TIMER = None

    if timer is not None:
        try:
            timer.cancel()
        except Exception:
            pass

    with AUDIO_ROUTE_MONITOR_PROCESS_LOCK:
        process = _m_ve_core_config.AUDIO_ROUTE_MONITOR_PROCESS

    if process is not None and process.poll() is None:
        try:
            process.terminate()
        except Exception:
            _audio_log.debug(
                "Failed to terminate CoreAudio route monitor",
                exc_info=True,
            )

    thread = _m_ve_core_config.AUDIO_ROUTE_MONITOR_THREAD

    if (
        thread is not None
        and thread.is_alive()
        and thread is not threading.current_thread()
    ):
        thread.join(timeout=1.0)

    stopped = thread is None or not thread.is_alive()

    if stopped:
        if _m_ve_core_config.AUDIO_ROUTE_MONITOR_THREAD is thread:
            _m_ve_core_config.AUDIO_ROUTE_MONITOR_THREAD = None
    else:
        assert thread is not None
        _audio_log.error(
            "CoreAudio route monitor reader "
            "remains alive after shutdown timeout: "
            "thread=%s ident=%s",
            thread.name,
            thread.ident,
        )

    if clear_pending:
        AUDIO_ROUTE_CHANGE_PENDING.clear()
        TTS_OUTPUT_RECOVERY_REQUIRED.clear()

    if stopped:
        _audio_log.debug("CoreAudio route monitor stopped")

    return stopped


def _get_default_output_device_index() -> Optional[int]:
    """
    Return PortAudio's current default output-device index.

    sounddevice may expose sd.default.device as a custom pair-like
    object rather than a built-in list or tuple, so access index 1
    directly instead of relying on isinstance(..., (list, tuple)).
    """
    try:
        default_device = _m_ve_core_media_deps.sd.default.device

        _audio_log.debug(
            "Raw sd.default.device: value=%r type=%s",
            default_device,
            type(default_device).__name__,
        )

        try:
            output_index = default_device[1]
        except (
            TypeError,
            IndexError,
            KeyError,
        ):
            # Defensive fallback for an implementation returning a
            # scalar output index.
            output_index = default_device

        normalized = _m_ve_audio_utils._normalize_device_index(output_index)

        if normalized is not None:
            return normalized

        _audio_log.debug(
            "No valid default output index in sd.default.device=%r",
            default_device,
        )

    except Exception as exc:
        _audio_log.debug(
            "Failed to read sd.default.device: %s",
            exc,
        )

    # Fallback: inspect host APIs for a valid default output.
    try:
        hostapis = _m_ve_core_media_deps.sd.query_hostapis()

        for hostapi in hostapis:
            if isinstance(hostapi, dict):
                candidate = hostapi.get("default_output_device")
            else:
                candidate = getattr(
                    hostapi,
                    "default_output_device",
                    None,
                )

            normalized = _m_ve_audio_utils._normalize_device_index(candidate)

            if normalized is not None:
                _audio_log.debug(
                    "Using host API default output: index=%d",
                    normalized,
                )

                return normalized

    except Exception as exc:
        _audio_log.debug(
            "Failed to query host API default output devices: %s",
            exc,
        )

    return None


def _get_output_device_signature():
    """
    Return a signature describing the current default output device.

    A signature change means the persistent OutputStream should be
    recreated so it follows the new macOS audio route.
    """
    device_index = _get_default_output_device_index()

    if device_index is None:
        return (
            None,
            None,
            None,
            None,
        )

    try:
        device_info = _m_ve_core_media_deps.sd.query_devices(device_index)

        return (
            device_index,
            str(
                _m_ve_audio_utils._device_value(
                    device_info,
                    "name",
                    "",
                )
            ),
            _m_ve_audio_utils._device_value(
                device_info,
                "hostapi",
                None,
            ),
            float(
                _m_ve_audio_utils._device_value(
                    device_info,
                    "default_samplerate",
                    0.0,
                )
                or 0.0
            ),
        )

    except Exception as exc:
        _audio_log.debug(
            "Failed to query output device signature for index=%r: %s",
            device_index,
            exc,
        )

        return (
            device_index,
            None,
            None,
            None,
        )


def _get_audio_output_route_snapshot() -> dict:
    """
    Capture PortAudio's current view of the default output route.

    Note:
    This is diagnostic state. PortAudio may temporarily expose a stale
    device list after a macOS hot-plug event.
    """
    try:
        raw_default = _m_ve_core_media_deps.sd.default.device
    except Exception:
        raw_default = None

    try:
        output_index = _get_default_output_device_index()
    except Exception:
        output_index = None

    try:
        signature = _get_output_device_signature()
    except Exception:
        signature = (
            None,
            None,
            None,
            None,
        )

    return {
        "raw_default": raw_default,
        "output_index": output_index,
        "signature": signature,
    }


def log_audio_output_route(
    context: str,
    *,
    level: int = logging.INFO,
):
    """
    Log both views of the output route:

    - PortAudio/sounddevice's current view;
    - Swift/CoreAudio helper's authoritative native view.
    """
    snapshot = _get_audio_output_route_snapshot()

    _audio_log.log(
        level,
        "[AUDIO ROUTE] "
        "context=%s "
        "pa_raw_default=%r "
        "pa_output_index=%r "
        "pa_signature=%r "
        "stream_signature=%r "
        "coreaudio_output_id=%r "
        "coreaudio_output_name=%r "
        "recovery_required=%s "
        "change_pending=%s",
        context,
        snapshot["raw_default"],
        snapshot["output_index"],
        snapshot["signature"],
        _m_ve_core_config.OUTPUT_STREAM_DEVICE_SIGNATURE,
        _m_ve_core_config.AUDIO_ROUTE_LAST_OUTPUT_ID,
        _m_ve_core_config.AUDIO_ROUTE_LAST_OUTPUT_NAME,
        TTS_OUTPUT_RECOVERY_REQUIRED.is_set(),
        AUDIO_ROUTE_CHANGE_PENDING.is_set(),
    )

    return snapshot


def log_persistent_audio_output_state(
    context: str,
    *,
    level: int = logging.DEBUG,
):
    stream = _m_ve_core_config.OUTPUT_STREAM

    try:
        _audio_log.log(
            level,
            "Audio output state: "
            "context=%s stream_exists=%s "
            "active=%s stopped=%s "
            "callback_count=%d "
            "callback_age=%s "
            "queue_size=%d "
            "generation=%d",
            context,
            stream is not None,
            (
                getattr(
                    stream,
                    "active",
                    None,
                )
                if stream is not None
                else None
            ),
            (
                getattr(
                    stream,
                    "stopped",
                    None,
                )
                if stream is not None
                else None
            ),
            _m_ve_core_config.OUTPUT_CALLBACK_COUNT,
            (
                round(
                    time.monotonic() - _m_ve_core_config.OUTPUT_CALLBACK_LAST_AT,
                    3,
                )
                if _m_ve_core_config.OUTPUT_CALLBACK_LAST_AT > 0
                else None
            ),
            GLOBAL_AUDIO_QUEUE.qsize(),
            _get_audio_generation(),
        )

    except Exception:
        _audio_log.exception("Failed to log persistent audio output state")


def _get_persistent_output_snapshot():
    """
    Return one coherent control-plane view of the current persistent
    output stream and its callback context.

    Never call this helper from the PortAudio callback.
    """
    with OUTPUT_STREAM_LOCK:
        return (
            _m_ve_core_config.OUTPUT_STREAM,
            _m_ve_audio_state_machine.OUTPUT_CALLBACK_CONTEXT,
            _m_ve_core_config.OUTPUT_STREAM_DEVICE_SIGNATURE,
            _m_ve_core_config.CURRENT_OUTPUT_SAMPLE_RATE,
        )


def is_persistent_audio_output_healthy(
    *,
    require_recent_callback: bool = False,
    callback_max_age: float = (AUDIO_CALLBACK_MAX_AGE),
    expected_context: Optional[_m_ve_audio_state_machine.AudioCallbackContext] = None,
) -> bool:
    """
    Control-plane health check for the currently published stream.

    This function does not perform recovery and is never called from
    the PortAudio callback.
    """
    (
        stream,
        context,
        _signature,
        _sample_rate,
    ) = _get_persistent_output_snapshot()

    if stream is None or context is None:
        return False

    if expected_context is not None and context is not expected_context:
        return False

    if context.stream_epoch != _m_ve_audio_state_machine.audio_runtime.stream_epoch:
        return False

    try:
        if not stream.active or stream.stopped:
            return False
    except Exception:
        return False

    if require_recent_callback:
        callback_at = context.last_callback_at

        if callback_at <= 0:
            return False

        callback_age = time.monotonic() - callback_at

        if callback_age > callback_max_age:
            _audio_log.warning(
                "Persistent output callback is stale: stream_epoch=%d age=%.3fs",
                context.stream_epoch,
                callback_age,
            )
            return False

    return True


def wait_for_audio_output_probation(
    context: _m_ve_audio_state_machine.AudioCallbackContext,
    *,
    expected_route_sequence: Optional[int] = None,
    duration: float = (AUDIO_PROBATION_SECONDS),
) -> tuple[bool, Optional[str]]:
    """
    Accept a candidate only after it remains healthy for the complete
    probation window.

    The candidate context itself is the fault event source. Faults
    from detached old contexts cannot fail this candidate.
    """
    deadline = time.monotonic() + max(0.0, float(duration))

    initial_callback_count = context.callback_count
    observed_callback_progress = False

    while time.monotonic() < deadline:
        if SERVER_SHUTTING_DOWN.is_set():
            return (
                False,
                "server is shutting down",
            )

        (
            stream,
            current_context,
            _signature,
            _sample_rate,
        ) = _get_persistent_output_snapshot()

        if current_context is not context:
            return (
                False,
                ("candidate callback context was replaced"),
            )

        if context.stream_epoch != _m_ve_audio_state_machine.audio_runtime.stream_epoch:
            return (
                False,
                ("candidate stream epoch became stale"),
            )

        if expected_route_sequence is not None:
            with AUDIO_ROUTE_CHANGE_LOCK:
                if (
                    _m_ve_core_config.AUDIO_ROUTE_CHANGE_SEQUENCE
                    != expected_route_sequence
                ):
                    return (
                        False,
                        ("route changed during audio probation"),
                    )

        if stream is None:
            return (
                False,
                "candidate output stream disappeared",
            )

        try:
            if not stream.active or stream.stopped:
                return (
                    False,
                    ("candidate output stream became inactive"),
                )
        except Exception as exc:
            return (
                False,
                (f"candidate stream inspection failed: {exc}"),
            )

        if context.callback_count > initial_callback_count:
            observed_callback_progress = True

        callback_at = context.last_callback_at

        if callback_at <= 0:
            # Allow start scheduling a short opportunity to invoke the
            # callback; do not fail immediately on the first poll.
            time.sleep(AUDIO_PROBATION_POLL_INTERVAL)
            continue

        callback_age = time.monotonic() - callback_at

        if callback_age > AUDIO_CALLBACK_MAX_AGE:
            return (
                False,
                (
                    "candidate callback became "
                    "stale during probation: "
                    f"age={callback_age:.3f}s"
                ),
            )

        # One immutable snapshot for this iteration.
        observed_fault = context.latest_fault

        if observed_fault is not None:
            decision = _m_ve_audio_state_machine.audio_runtime.claim_callback_fault(
                observed_fault,
                accepted_target=(
                    _m_ve_audio_state_machine.AudioRuntimePhase.RECOVERING
                ),
                reason=(
                    "callback fault during "
                    "audio probation: "
                    f"{observed_fault.code.value}"
                ),
            )

            if decision in {
                _m_ve_audio_state_machine.CallbackFaultDecision.ACCEPTED,
                _m_ve_audio_state_machine.CallbackFaultDecision.ABSORBED,
            }:
                # During PROBATION, even ABSORBED means the candidate
                # produced a new current-stream fault and must fail.
                return (
                    False,
                    (
                        "candidate callback fault: "
                        f"sequence="
                        f"{observed_fault.sequence} "
                        f"code="
                        f"{observed_fault.code.value} "
                        f"reason="
                        f"{observed_fault.reason}"
                    ),
                )

            if decision is _m_ve_audio_state_machine.CallbackFaultDecision.INVARIANT:
                return (
                    False,
                    ("callback stream epoch invariant failed"),
                )

            # NONE means duplicate; STALE means an old context event.
            # Neither can fail the current candidate.

        time.sleep(AUDIO_PROBATION_POLL_INTERVAL)

    if not observed_callback_progress:
        return (
            False,
            ("candidate callback count did not advance during probation"),
        )

    return True, None


def make_persistent_output_callback(
    context: _m_ve_audio_state_machine.AudioCallbackContext,
):
    def callback(
        outdata,
        frames,
        time_info,
        status,
    ):
        pass
        pass

        now = time.monotonic()

        context.last_callback_at = now
        context.callback_count += 1

        # Compatibility diagnostics during migration.
        _m_ve_core_config.OUTPUT_CALLBACK_LAST_AT = now
        _m_ve_core_config.OUTPUT_CALLBACK_COUNT += 1

        _m_ve_audio_state_machine.AUDIO_CALLBACK_TELEMETRY.total_callback_count += 1

        if status:
            _m_ve_audio_state_machine._publish_callback_fault(
                context,
                _m_ve_audio_state_machine.AudioFaultCode.CALLBACK_STATUS,
                str(status),
            )

        outdata.fill(0)
        written = 0

        while written < frames:
            current_playback_epoch = _get_audio_generation_realtime()

            item = context.current_item
            offset = int(context.current_offset)

            # -------------------------------------------------
            # Callback-owned remainder
            # -------------------------------------------------
            if item is not None:
                if (
                    item.kind is not _m_ve_audio_state_machine.AudioItemKind.AUDIO
                    or item.playback_epoch != current_playback_epoch
                ):
                    remaining = 0

                    if isinstance(
                        item.payload,
                        np.ndarray,
                    ) and 0 <= offset < len(item.payload):
                        remaining = len(item.payload) - offset

                    _m_ve_audio_state_machine._callback_finish_discarded(
                        context,
                        item,
                        ("callback remainder became stale"),
                        remaining_frames=remaining,
                    )

                    context.current_item = None
                    context.current_offset = 0
                    continue

                pcm = item.payload

                if (
                    not isinstance(
                        pcm,
                        np.ndarray,
                    )
                    or pcm.dtype != np.float32
                    or pcm.ndim != 1
                    or len(pcm) == 0
                    or offset < 0
                    or offset >= len(pcm)
                ):
                    _m_ve_audio_state_machine._publish_callback_fault(
                        context,
                        _m_ve_audio_state_machine.AudioFaultCode.INVALID_PCM,
                        "invalid callback remainder",
                    )

                    _m_ve_audio_state_machine._callback_finish_discarded(
                        context,
                        item,
                        "invalid callback remainder",
                        status=(_m_ve_audio_state_machine.TTSPlaybackStatus.FAILED),
                    )

                    context.current_item = None
                    context.current_offset = 0
                    continue

                # Final check immediately before touching outdata.
                if item.playback_epoch != _get_audio_generation_realtime():
                    _m_ve_audio_state_machine._callback_finish_discarded(
                        context,
                        item,
                        ("playback epoch changed before remainder copy"),
                        remaining_frames=(len(pcm) - offset),
                    )

                    context.current_item = None
                    context.current_offset = 0
                    continue

                take = min(
                    frames - written,
                    len(pcm) - offset,
                )

                outdata[
                    written : written + take,
                    0,
                ] = pcm[offset : offset + take]

                written += take
                offset += take

                context.consumed_frames += take
                _m_ve_audio_state_machine.AUDIO_CALLBACK_TELEMETRY.consumed_frames += (
                    take
                )

                if offset >= len(pcm):
                    _m_ve_audio_state_machine._callback_finish_consumed(
                        context,
                        item,
                    )
                    context.current_item = None
                    context.current_offset = 0
                else:
                    context.current_offset = offset

                continue

            # -------------------------------------------------
            # Acquire one queue-owned item
            # -------------------------------------------------
            try:
                item = GLOBAL_AUDIO_QUEUE.get_nowait()
            except queue.Empty:
                break

            if not isinstance(
                item,
                _m_ve_audio_state_machine.AudioItem,
            ):
                _m_ve_audio_state_machine._publish_callback_fault(
                    context,
                    _m_ve_audio_state_machine.AudioFaultCode.INVALID_AUDIO_ITEM,
                    (f"PCM queue contained non-AudioItem: {type(item).__name__}"),
                )
                continue

            current_playback_epoch = _get_audio_generation_realtime()

            if item.playback_epoch != current_playback_epoch:
                remaining_frames = 0

                if (
                    item.kind is _m_ve_audio_state_machine.AudioItemKind.AUDIO
                    and isinstance(
                        item.payload,
                        np.ndarray,
                    )
                ):
                    remaining_frames = len(item.payload)

                _m_ve_audio_state_machine._callback_finish_discarded(
                    context,
                    item,
                    "queued AudioItem is stale",
                    remaining_frames=(remaining_frames),
                )
                continue

            if item.kind is _m_ve_audio_state_machine.AudioItemKind.END:
                _m_ve_audio_state_machine._callback_finish_consumed(
                    context,
                    item,
                )
                continue

            if item.kind is not _m_ve_audio_state_machine.AudioItemKind.AUDIO:
                _m_ve_audio_state_machine._publish_callback_fault(
                    context,
                    _m_ve_audio_state_machine.AudioFaultCode.INVALID_ITEM,
                    "unsupported AudioItem kind",
                )

                _m_ve_audio_state_machine._callback_finish_discarded(
                    context,
                    item,
                    "unsupported AudioItem kind",
                    status=(_m_ve_audio_state_machine.TTSPlaybackStatus.FAILED),
                )
                continue

            pcm = item.payload

            if (
                not isinstance(
                    pcm,
                    np.ndarray,
                )
                or pcm.dtype != np.float32
                or pcm.ndim != 1
                or len(pcm) == 0
            ):
                _m_ve_audio_state_machine._publish_callback_fault(
                    context,
                    _m_ve_audio_state_machine.AudioFaultCode.INVALID_PCM,
                    "invalid PCM payload",
                )

                _m_ve_audio_state_machine._callback_finish_discarded(
                    context,
                    item,
                    "invalid PCM payload",
                    status=(_m_ve_audio_state_machine.TTSPlaybackStatus.FAILED),
                )
                continue

            # Final check immediately before touching outdata.
            if item.playback_epoch != _get_audio_generation_realtime():
                _m_ve_audio_state_machine._callback_finish_discarded(
                    context,
                    item,
                    ("playback epoch changed before PCM copy"),
                    remaining_frames=len(pcm),
                )
                continue

            take = min(
                frames - written,
                len(pcm),
            )

            outdata[
                written : written + take,
                0,
            ] = pcm[:take]

            written += take

            context.consumed_frames += take
            _m_ve_audio_state_machine.AUDIO_CALLBACK_TELEMETRY.consumed_frames += take

            if take == len(pcm):
                _m_ve_audio_state_machine._callback_finish_consumed(
                    context,
                    item,
                )
            else:
                # Ownership now belongs exclusively to this callback.
                context.current_item = item
                context.current_offset = take

    return callback


def _retain_pending_output_close(
    stream,
    context: Optional[_m_ve_audio_state_machine.AudioCallbackContext],
    *,
    close_error: Optional[str],
    attempts: int = 1,
) -> None:
    pass

    if stream is None:
        return

    pending = _m_ve_audio_state_machine.PendingOutputClose(
        stream=stream,
        context=context,
        attempts=attempts,
        last_error=close_error,
    )

    with OUTPUT_STREAM_LOCK:
        if _m_ve_audio_state_machine.OUTPUT_STREAM_PENDING_CLOSE is None:
            _m_ve_audio_state_machine.OUTPUT_STREAM_PENDING_CLOSE = pending
            return

        if _m_ve_audio_state_machine.OUTPUT_STREAM_PENDING_CLOSE.stream is stream:
            return

    _app_log.critical(
        "A second OutputStream failed closure "
        "while another stream is already "
        "pending close"
    )


def start_persistent_audio_output(
    *,
    override_device_index: Optional[int] = None,
    force_recreate: bool = False,
    recoverable_context: bool = False,
) -> bool:
    """
    Create and start a persistent PortAudio OutputStream using the
    selected output device's reported default sample rate.

    recoverable_context: True 表示【本次建流失败还有后续 fallback 兜底】(由恢复阶梯的
    非最后一级传入)。此时 candidate 创建失败只记 WARNING(下一级会救), 避免设备热插拔期间
    第一级 recreate 的瞬时 PaError(如 -9986)刷 ERROR 误导。默认 False: 无 fallback 的直接
    建流(startup / 阶梯最后一级)失败仍记 ERROR。仅影响日志级别, 不改任何控制流。
    """
    pass
    pass
    pass
    pass

    current_signature = _get_output_device_signature()

    if override_device_index is not None:
        current_device_index = int(override_device_index)
    else:
        current_device_index = current_signature[0]

    if current_device_index is None:
        _audio_log.error(
            "No valid output device index: signature=%r CoreAudio target=%r",
            current_signature,
            _m_ve_core_config.AUDIO_ROUTE_LAST_OUTPUT_NAME,
        )
        return False

    # Determine the output format before opening the stream.
    selected_info = None
    selected_device_name = None

    try:
        selected_info = _m_ve_core_media_deps.sd.query_devices(current_device_index)

        selected_device_name = str(
            _m_ve_audio_utils._device_value(
                selected_info,
                "name",
                "",
            )
            or ""
        )

    except Exception:
        _audio_log.debug(
            "Unable to query selected output device before stream creation: device=%r",
            current_device_index,
            exc_info=True,
        )

    selected_sample_rate = _get_output_device_sample_rate(current_device_index)

    selected_signature = (
        current_device_index,
        selected_device_name,
        (
            _m_ve_audio_utils._device_value(
                selected_info,
                "hostapi",
                None,
            )
            if selected_info is not None
            else None
        ),
        float(selected_sample_rate),
    )

    with OUTPUT_STREAM_LOCK:
        if _m_ve_audio_state_machine.OUTPUT_STREAM_PENDING_CLOSE is not None:
            _audio_log.error(
                "Refusing to create persistent "
                "OutputStream while a previous "
                "stream remains pending close: "
                "attempts=%d/%d last_error=%r",
                (_m_ve_audio_state_machine.OUTPUT_STREAM_PENDING_CLOSE.attempts),
                AUDIO_OUTPUT_CLOSE_MAX_ATTEMPTS,
                (_m_ve_audio_state_machine.OUTPUT_STREAM_PENDING_CLOSE.last_error),
            )
            return False

        stream = _m_ve_core_config.OUTPUT_STREAM

        current_context = _m_ve_audio_state_machine.OUTPUT_CALLBACK_CONTEXT

        if stream is not None:
            route_changed = (
                force_recreate
                or current_context is None
                or current_context.stream_epoch
                != _m_ve_audio_state_machine.audio_runtime.stream_epoch
                or _m_ve_core_config.OUTPUT_STREAM_DEVICE_SIGNATURE
                != selected_signature
                or _m_ve_core_config.CURRENT_OUTPUT_SAMPLE_RATE != selected_sample_rate
            )

            if route_changed:
                _audio_log.warning(
                    "Recreating persistent "
                    "OutputStream: "
                    "override_device_index=%r "
                    "old_signature=%r "
                    "new_signature=%r "
                    "old_sample_rate=%r "
                    "new_sample_rate=%r",
                    override_device_index,
                    _m_ve_core_config.OUTPUT_STREAM_DEVICE_SIGNATURE,
                    selected_signature,
                    _m_ve_core_config.CURRENT_OUTPUT_SAMPLE_RATE,
                    selected_sample_rate,
                )

                _m_ve_core_config.OUTPUT_STREAM = None
                _m_ve_audio_state_machine.OUTPUT_CALLBACK_CONTEXT = None
                _m_ve_core_config.OUTPUT_STREAM_DEVICE_SIGNATURE = None

                try:
                    if stream.active:
                        stream.stop()

                except Exception as exc:
                    _audio_log.debug(
                        "Failed to stop old output stream after route change: %s",
                        exc,
                    )

                    try:
                        stream.abort()
                    except Exception:
                        pass

                try:
                    stream.close()

                except Exception as exc:
                    _audio_log.debug(
                        "Failed to close old output stream after route change: %s",
                        exc,
                    )

                stream = None

            else:
                try:
                    if stream.active and not stream.stopped:
                        _audio_log.debug(
                            "Reusing persistent "
                            "OutputStream: "
                            "signature=%r "
                            "sample_rate=%d "
                            "callback_age=%.3fs",
                            _m_ve_core_config.OUTPUT_STREAM_DEVICE_SIGNATURE,
                            _m_ve_core_config.CURRENT_OUTPUT_SAMPLE_RATE,
                            (
                                time.monotonic()
                                - _m_ve_core_config.OUTPUT_CALLBACK_LAST_AT
                                if _m_ve_core_config.OUTPUT_CALLBACK_LAST_AT > 0
                                else -1.0
                            ),
                        )

                        return True

                    if not stream.closed:
                        try:
                            stream.start()

                            _audio_log.debug(
                                "Existing persistent output stream restarted"
                            )

                            return True

                        except Exception as exc:
                            _audio_log.warning(
                                "Failed to restart "
                                "existing persistent "
                                "output stream: %s",
                                exc,
                            )

                except Exception as exc:
                    _audio_log.debug(
                        "Failed to inspect existing output stream: %s",
                        exc,
                    )

                try:
                    stream.close()
                except Exception:
                    pass

                _m_ve_core_config.OUTPUT_STREAM = None
                _m_ve_audio_state_machine.OUTPUT_CALLBACK_CONTEXT = None
                _m_ve_core_config.OUTPUT_STREAM_DEVICE_SIGNATURE = None

        _audio_log.debug(
            "🔊 Initializing persistent audio "
            "output: "
            "requested_device=%r "
            "device_name=%r "
            "override_device=%r "
            "selected_sample_rate=%d "
            "device_default_sample_rate=%r "
            "coreaudio_output_id=%r "
            "coreaudio_output_name=%r",
            current_device_index,
            selected_device_name,
            override_device_index,
            selected_sample_rate,
            (
                _m_ve_audio_utils._device_value(
                    selected_info,
                    "default_samplerate",
                    None,
                )
                if selected_info is not None
                else None
            ),
            _m_ve_core_config.AUDIO_ROUTE_LAST_OUTPUT_ID,
            _m_ve_core_config.AUDIO_ROUTE_LAST_OUTPUT_NAME,
        )

        try:
            candidate_stream = None
            candidate_context = None

            stream_epoch = _m_ve_audio_state_machine.audio_runtime.reserve_stream_epoch(
                "creating persistent OutputStream"
            )

            candidate_context = _m_ve_audio_state_machine.AudioCallbackContext(
                stream_epoch=stream_epoch
            )

            try:
                candidate_stream = _m_ve_core_media_deps.sd.OutputStream(
                    device=current_device_index,
                    samplerate=selected_sample_rate,
                    blocksize=BLOCK_SIZE,
                    channels=1,
                    dtype="float32",
                    callback=(make_persistent_output_callback(candidate_context)),
                    finished_callback=(candidate_context.callback_inactive.set),
                )

                # The closure already owns candidate_context, so a callback that
                # runs during start() cannot accidentally use an old global state.
                candidate_stream.start()

                try:
                    actual_stream_device = candidate_stream.device
                except Exception:
                    actual_stream_device = current_device_index

                try:
                    actual_sample_rate = _m_ve_audio_utils._normalize_sample_rate(
                        candidate_stream.samplerate,
                        fallback=(selected_sample_rate),
                    )
                except Exception:
                    actual_sample_rate = selected_sample_rate

                # Publish the accepted stream and all matching
                # control-plane metadata together.
                _m_ve_core_config.OUTPUT_STREAM = candidate_stream
                _m_ve_audio_state_machine.OUTPUT_CALLBACK_CONTEXT = candidate_context
                _m_ve_core_config.OUTPUT_STREAM_DEVICE_SIGNATURE = selected_signature
                _m_ve_core_config.CURRENT_OUTPUT_SAMPLE_RATE = actual_sample_rate

            except Exception as exc:
                # Do not leave a half-published candidate.
                if _m_ve_core_config.OUTPUT_STREAM is candidate_stream:
                    _m_ve_core_config.OUTPUT_STREAM = None

                if (
                    _m_ve_audio_state_machine.OUTPUT_CALLBACK_CONTEXT
                    is candidate_context
                ):
                    _m_ve_audio_state_machine.OUTPUT_CALLBACK_CONTEXT = None

                _m_ve_core_config.OUTPUT_STREAM_DEVICE_SIGNATURE = None

                if candidate_stream is not None:
                    candidate_closed, close_error = _try_close_output_stream(
                        candidate_stream,
                        candidate_context,
                        reason=("candidate creation failed"),
                    )

                    if not candidate_closed:
                        _retain_pending_output_close(
                            candidate_stream,
                            candidate_context,
                            close_error=close_error,
                        )

                # 分级: 有 fallback 兜底(recoverable_context)时降为 WARNING(下一级会救,
                # 典型: 热插拔期第一级 recreate 的瞬时 PaError -9986); 否则保持 ERROR(真失败)。
                _cand_fail_log = (
                    _audio_log.warning if recoverable_context else _audio_log.error
                )
                _cand_fail_log(
                    "Failed to create persistent audio output candidate "
                    "(recoverable=%s): stream_epoch=%d device=%r sample_rate=%d "
                    "error_type=%s error=%s",
                    recoverable_context,
                    stream_epoch,
                    current_device_index,
                    selected_sample_rate,
                    type(exc).__name__,
                    str(exc).replace("\n", " ")[:1000],
                )

                return False

            _audio_log.debug(
                "✅ Persistent OutputStream started: "
                "requested_device=%r "
                "actual_stream_device=%r "
                "selected_signature=%r "
                "coreaudio_output_name=%r "
                "requested_sample_rate=%d "
                "actual_sample_rate=%d "
                "block=%s",
                current_device_index,
                actual_stream_device,
                selected_signature,
                _m_ve_core_config.AUDIO_ROUTE_LAST_OUTPUT_NAME,
                selected_sample_rate,
                actual_sample_rate,
                BLOCK_SIZE,
            )

            return True

        except Exception:
            _audio_log.exception(
                "Persistent audio output failed "
                "to initialize: "
                "device=%r "
                "device_name=%r "
                "sample_rate=%r "
                "signature=%r",
                current_device_index,
                selected_device_name,
                selected_sample_rate,
                selected_signature,
            )

            failed_stream = _m_ve_core_config.OUTPUT_STREAM
            failed_context = _m_ve_audio_state_machine.OUTPUT_CALLBACK_CONTEXT

            _m_ve_core_config.OUTPUT_STREAM = None
            _m_ve_audio_state_machine.OUTPUT_CALLBACK_CONTEXT = None
            _m_ve_core_config.OUTPUT_STREAM_DEVICE_SIGNATURE = None

            if failed_stream is not None:
                failed_closed, close_error = _try_close_output_stream(
                    failed_stream,
                    failed_context,
                    reason=("persistent output initialization failed"),
                )

                if not failed_closed:
                    _retain_pending_output_close(
                        failed_stream,
                        failed_context,
                        close_error=close_error,
                    )

            _m_ve_core_config.CURRENT_OUTPUT_SAMPLE_RATE = DEFAULT_OUTPUT_SAMPLE_RATE

            return False


def _try_close_output_stream(
    stream,
    context: Optional[_m_ve_audio_state_machine.AudioCallbackContext],
    *,
    reason: str,
) -> tuple[bool, Optional[str]]:
    """
    Attempt one immediate PortAudio stream teardown.

    Closure is confirmed only when:
      1. the callback reports inactive; and
      2. sounddevice reports stream.closed.
    """
    errors = []

    # PortAudio abort()/close() 在蓝牙设备切换/移除瞬间可能永久阻塞(Pa_AbortStream/
    # Pa_CloseStream 底层死锁), 冷热流皆可能(热流 attempt=2 仍卡在 abort, 说明早先
    # 的 callback_count==0 冷流判据不够)。统一用带超时的 daemon 线程执行, 超时即放弃并
    # 泄漏该流, 绝不焊死 owner 线程。abort 超时后不再对同一流 close(否则同样挂)。
    stream_epoch_repr = context.stream_epoch if context is not None else None
    abort_done = _pa_call_with_timeout(
        lambda: stream.abort(ignore_errors=True),
        timeout=_PA_CLOSE_TIMEOUT,
        label=f"OutputStream.abort(stream_epoch={stream_epoch_repr})",
    )
    if not abort_done:
        errors.append("abort timed out (stream leaked)")
        _audio_log.error(
            "Persistent output stream abort() timed out; leaking stream to avoid "
            "hanging owner thread: stream_epoch=%r reason=%s",
            stream_epoch_repr,
            reason,
        )

    if context is None:
        callback_inactive = False

        _app_log.warning(
            "OutputStream has no callback context; "
            "callback inactivity cannot be observed"
        )
    else:
        callback_inactive = context.callback_inactive.wait(timeout=1.0)

        if not callback_inactive:
            _app_log.warning(
                "OutputStream callback did not report "
                "inactive before close verification: "
                "stream_epoch=%r reason=%s",
                context.stream_epoch,
                reason,
            )

    if not abort_done:
        # abort 已超时泄漏该流, 不能再 close(同样会挂)。视为未确认关闭, 交由上层判定。
        pass
    else:
        close_done = _pa_call_with_timeout(
            lambda: stream.close(ignore_errors=True),
            timeout=_PA_CLOSE_TIMEOUT,
            label=f"OutputStream.close(stream_epoch={stream_epoch_repr})",
        )
        if not close_done:
            errors.append("close timed out (stream leaked)")
            _audio_log.error(
                "Persistent output stream close() timed out; leaking stream: "
                "stream_epoch=%r reason=%s",
                stream_epoch_repr,
                reason,
            )

    try:
        stream_reports_closed = bool(stream.closed)
    except Exception as exc:
        stream_reports_closed = False

        errors.append((f"closed property failed: {type(exc).__name__}: {exc}"))

        _audio_log.exception(
            "Unable to query persistent output stream.closed: stream_epoch=%r",
            (context.stream_epoch if context is not None else None),
        )

    if not stream_reports_closed:
        errors.append("stream.closed is false")

    stream_closed = stream_reports_closed

    if stream_closed:
        _audio_log.debug(
            "Persistent audio output reached "
            "confirmed closure: "
            "stream_epoch=%r "
            "callback_inactive=%s "
            "reason=%s",
            (context.stream_epoch if context is not None else None),
            callback_inactive,
            reason,
        )

        return True, None

    error = "; ".join(errors)

    _audio_log.error(
        "Persistent audio output closure was "
        "not confirmed: stream_epoch=%r "
        "callback_inactive=%s "
        "stream_reports_closed=%s "
        "reason=%s error=%s",
        (context.stream_epoch if context is not None else None),
        callback_inactive,
        stream_reports_closed,
        reason,
        error,
    )

    return False, error


def stop_persistent_audio_output(
    *,
    reason: str = ("persistent audio output stopped"),
    fence_status: _m_ve_audio_state_machine.TTSPlaybackStatus | None = None,
    invalidate_playback: bool = True,
) -> bool:
    """
    Detach the published stream/context, invalidate PCM ownership,
    release queued fences, then close the detached stream.

    Returns True only when sounddevice confirms terminal stream
    closure through stream.closed.

    When invalidate_playback=False, the caller must already
    have terminally drained GLOBAL_AUDIO_QUEUE and released
    all queued playback fences. This mode is reserved for
    process shutdown after clear_global_audio_queue().

    A callback already in flight still owns its private context and
    will discard its remainder after observing the new playback epoch.
    """
    if fence_status is None:
        fence_status = _m_ve_audio_state_machine.TTSPlaybackStatus.UNAVAILABLE
    pass
    pass
    pass
    pass
    pass

    # shutdown/route churn 时，旧 PortAudio worker 可能永久持有此锁。锁获取本身也必须
    # 有边界，否则外层 _run_shutdown_call_bounded 超时后留下 daemon，而真正 cleanup
    # 仍可能在下一次调用再次卡死。拿不到锁就放弃本轮 close，让进程退出回收 native 资源。
    lock_timeout = min(0.5, max(0.05, _PA_CLOSE_TIMEOUT))
    if not OUTPUT_STREAM_LOCK.acquire(timeout=lock_timeout):
        _audio_log.error(
            "Timed out acquiring OUTPUT_STREAM_LOCK before persistent output detach; "
            "skipping native close to preserve shutdown progress"
        )
        return False
    try:
        if _m_ve_audio_state_machine.OUTPUT_STREAM_PENDING_CLOSE is not None:
            _audio_log.error(
                "Cannot stop a newly published stream while another OutputStream "
                "remains pending close"
            )
            return False

        stream = _m_ve_core_config.OUTPUT_STREAM
        context = _m_ve_audio_state_machine.OUTPUT_CALLBACK_CONTEXT
        _m_ve_core_config.OUTPUT_STREAM = None
        _m_ve_audio_state_machine.OUTPUT_CALLBACK_CONTEXT = None
        _m_ve_core_config.OUTPUT_STREAM_DEVICE_SIGNATURE = None
        pending = (
            _m_ve_audio_state_machine.PendingOutputClose(stream=stream, context=context)
            if stream is not None
            else None
        )
        _m_ve_audio_state_machine.OUTPUT_STREAM_PENDING_CLOSE = pending
    finally:
        OUTPUT_STREAM_LOCK.release()

    if invalidate_playback:
        clear_global_audio_queue(
            reason,
            fence_status=fence_status,
        )

    if stream is None:
        return True

    stream_closed, close_error = _try_close_output_stream(
        stream,
        context,
        reason=reason,
    )

    if stream_closed:
        if OUTPUT_STREAM_LOCK.acquire(timeout=min(0.5, max(0.05, _PA_CLOSE_TIMEOUT))):
            try:
                if _m_ve_audio_state_machine.OUTPUT_STREAM_PENDING_CLOSE is pending:
                    _m_ve_audio_state_machine.OUTPUT_STREAM_PENDING_CLOSE = None
            finally:
                OUTPUT_STREAM_LOCK.release()
        else:
            _audio_log.error(
                "Timed out acquiring OUTPUT_STREAM_LOCK after confirmed stream close; "
                "leaving pending-close marker for process teardown"
            )

        _m_ve_core_config.CURRENT_OUTPUT_SAMPLE_RATE = DEFAULT_OUTPUT_SAMPLE_RATE

        return True

    assert pending is not None
    pending.attempts = 1
    pending.last_error = close_error

    _audio_log.error(
        "Persistent OutputStream closure was "
        "not confirmed; retained for bounded "
        "retry: stream_epoch=%r "
        "attempt=1/%d error=%s",
        (context.stream_epoch if context is not None else None),
        AUDIO_OUTPUT_CLOSE_MAX_ATTEMPTS,
        close_error,
    )

    return False


def retry_pending_output_close() -> bool:
    pass

    with OUTPUT_STREAM_LOCK:
        pending = _m_ve_audio_state_machine.OUTPUT_STREAM_PENDING_CLOSE

    if pending is None:
        return True

    if pending.attempts >= AUDIO_OUTPUT_CLOSE_MAX_ATTEMPTS:
        _app_log.error(
            "Pending OutputStream exhausted close "
            "attempts: stream_epoch=%r "
            "attempts=%d error=%s",
            (pending.context.stream_epoch if pending.context is not None else None),
            pending.attempts,
            pending.last_error,
        )
        return False

    stream_closed, close_error = _try_close_output_stream(
        pending.stream,
        pending.context,
        reason=("retry pending OutputStream close"),
    )

    pending.attempts += 1
    pending.last_error = close_error

    if stream_closed:
        with OUTPUT_STREAM_LOCK:
            if _m_ve_audio_state_machine.OUTPUT_STREAM_PENDING_CLOSE is pending:
                _m_ve_audio_state_machine.OUTPUT_STREAM_PENDING_CLOSE = None

        _tts_log.debug(
            "Pending OutputStream closed on retry: stream_epoch=%r attempt=%d",
            (pending.context.stream_epoch if pending.context is not None else None),
            pending.attempts,
        )

        return True

    _app_log.error(
        "Pending OutputStream close retry failed: "
        "stream_epoch=%r attempt=%d/%d error=%s",
        (pending.context.stream_epoch if pending.context is not None else None),
        pending.attempts,
        AUDIO_OUTPUT_CLOSE_MAX_ATTEMPTS,
        close_error,
    )

    return False


def restart_persistent_audio_output(
    reason: str,
    *,
    refresh_portaudio: bool = False,
    target_output_name: Optional[str] = None,
    recoverable_context: bool = False,
) -> bool:
    _audio_log.warning(
        "Restarting persistent audio output: "
        "reason=%s refresh_portaudio=%s "
        "target_output=%r",
        reason,
        refresh_portaudio,
        target_output_name,
    )

    # Resolve an old unconfirmed close before
    # touching any currently published stream.
    if not retry_pending_output_close():
        _audio_log.error(
            "Refusing to create a new OutputStream "
            "while the previous stream remains "
            "pending close"
        )
        return False

    try:
        old_stream_closed = stop_persistent_audio_output(
            reason=(f"{reason}; old stream detached"),
            fence_status=(_m_ve_audio_state_machine.TTSPlaybackStatus.UNAVAILABLE),
        )
    except Exception as exc:
        old_stream_closed = False
        _audio_log.error(
            "Failed to stop old persistent audio output: error_type=%s error=%s",
            type(exc).__name__,
            str(exc).replace("\n", " ")[:1000],
        )

    if not old_stream_closed:
        _audio_log.error(
            "Refusing to create a new persistent "
            "OutputStream because closure of the "
            "previous stream was not confirmed"
        )
        return False

    if SERVER_SHUTTING_DOWN.is_set():
        return False

    output_device_index = None

    if refresh_portaudio:
        route_stable = wait_for_audio_route_stability(timeout=5.0)

        if not route_stable:
            _audio_log.warning(
                "Proceeding with PortAudio refresh "
                "although route stability was not "
                "confirmed"
            )

        output_device_index = refresh_portaudio_after_route_change(
            target_output_name=(target_output_name),
        )

        if output_device_index is None:
            _audio_log.error(
                "Unable to refresh PortAudio for CoreAudio target=%r",
                target_output_name,
            )
            return False

    time.sleep(0.15)

    if SERVER_SHUTTING_DOWN.is_set():
        return False

    started = start_persistent_audio_output(
        override_device_index=(output_device_index),
        force_recreate=True,
        recoverable_context=recoverable_context,
    )

    if not started:
        _audio_log.warning(
            "Failed to create persistent output "
            "candidate: refresh_portaudio=%s "
            "target=%r",
            refresh_portaudio,
            target_output_name,
        )
        return False

    # Candidate acceptance is decided only by probation.
    return True


def ensure_tts_output_ready(
    reason: str,
    *,
    route_change_detected: bool = False,
    force_portaudio_refresh: bool = False,
) -> bool:
    """
    Single bounded recovery entry.

    Stages:
    0. Reuse a genuinely healthy READY stream.
    1. Recreate OutputStream without PortAudio refresh.
    2. Refresh PortAudio and recreate OutputStream.
    3. Require full candidate probation.
    4. Enter DEGRADED / FAILED after one complete attempt fails.

    force_portaudio_refresh: opt-in, default False keeps the deliberate
    recreate-first escalation ladder unchanged for all normal TTS. When True
    (only the voice-chat silent-recovery marker passes it, on a real route
    change), the refresh_portaudio stage runs FIRST with recreate as fallback.
    Rationale: recreate_stream alone recovers OUTPUT and returns, so PortAudio
    is never terminated/reinit'd and its device table stays stale -> a freshly
    connected Bluetooth *microphone* never appears, so KWS input can't open.
    Only sd._terminate()/_initialize() (the refresh_portaudio stage) refreshes
    the device table for BOTH input and output. This does not reorder the
    default ladder; it adds a caller-scoped override.
    """
    if SERVER_SHUTTING_DOWN.is_set():
        return False

    consumer_thread = _m_ve_core_config.TTS_CONSUMER_THREAD

    if consumer_thread is None or threading.current_thread() is not consumer_thread:
        _tts_log.critical(
            "Rejected audio recovery from "
            "non-owner thread: "
            "caller=%s caller_ident=%s "
            "consumer=%s consumer_ident=%s "
            "reason=%s",
            threading.current_thread().name,
            threading.get_ident(),
            (consumer_thread.name if consumer_thread is not None else None),
            (consumer_thread.ident if consumer_thread is not None else None),
            reason,
        )

        TTS_OUTPUT_RECOVERY_REQUIRED.set()
        return False

    # ---------------------------------------------------------
    # Inspect exactly one immutable current-context fault.
    # ---------------------------------------------------------
    (
        current_stream,
        current_context,
        _signature,
        _sample_rate,
    ) = _get_persistent_output_snapshot()

    observed_fault = (
        current_context.latest_fault if current_context is not None else None
    )

    fault_decision = _m_ve_audio_state_machine.audio_runtime.claim_callback_fault(
        observed_fault,
        accepted_target=(_m_ve_audio_state_machine.AudioRuntimePhase.RECOVERING),
        reason=(
            f"accepted callback fault: {observed_fault.code.value}"
            if observed_fault is not None
            else "no callback fault"
        ),
    )

    if fault_decision is _m_ve_audio_state_machine.CallbackFaultDecision.INVARIANT:
        _tts_log.error(
            "Callback stream epoch invariant violation: fault=%r runtime=%r",
            observed_fault,
            _m_ve_audio_state_machine.audio_runtime.snapshot(),
        )

        if (
            _m_ve_audio_state_machine.audio_runtime.phase
            is not _m_ve_audio_state_machine.AudioRuntimePhase.FAILED
        ):
            _m_ve_audio_state_machine.audio_runtime.transition(
                _m_ve_audio_state_machine.AudioRuntimePhase.FAILED,
                ("callback reported a future stream epoch"),
            )
        return False

    # ---------------------------------------------------------
    # Fast healthy reuse path.
    # ---------------------------------------------------------
    healthy = (
        _m_ve_audio_state_machine.audio_runtime.phase
        is _m_ve_audio_state_machine.AudioRuntimePhase.READY
        and not route_change_detected
        and not TTS_OUTPUT_RECOVERY_REQUIRED.is_set()
        and fault_decision
        not in {
            _m_ve_audio_state_machine.CallbackFaultDecision.ACCEPTED,
            _m_ve_audio_state_machine.CallbackFaultDecision.ABSORBED,
        }
        and is_persistent_audio_output_healthy(
            require_recent_callback=True,
            callback_max_age=(AUDIO_CALLBACK_MAX_AGE),
            expected_context=(current_context),
        )
    )

    if healthy:
        return True

    if not _m_ve_audio_state_machine.audio_runtime.can_attempt_recovery():
        _tts_log.warning(
            "Audio recovery is in backoff: phase=%s retry_after=%.3fs",
            _m_ve_audio_state_machine.audio_runtime.phase.value,
            _m_ve_audio_state_machine.audio_runtime.seconds_until_recovery(),
        )
        return False

    try:
        recovery_attempt = _m_ve_audio_state_machine.audio_runtime.begin_recovery(
            reason
        )
    except RuntimeError:
        _tts_log.exception("Unable to enter audio recovery state")
        return False

    with AUDIO_ROUTE_CHANGE_LOCK:
        recovery_route_sequence = _m_ve_core_config.AUDIO_ROUTE_CHANGE_SEQUENCE

        recovery_target_output_name = (
            _m_ve_core_config.AUDIO_ROUTE_LAST_OUTPUT_NAME
            if route_change_detected
            else None
        )

    _tts_log.warning(
        "[AUDIO RECOVERY] attempt=%d route_sequence=%d reason=%s",
        recovery_attempt,
        recovery_route_sequence,
        reason,
    )

    if force_portaudio_refresh:
        # opt-in override: run PortAudio refresh first so a newly connected
        # input device (e.g. Bluetooth mic) becomes visible; keep recreate as
        # fallback. Only reached via the voice-chat silent-recovery marker.
        stages = (
            (
                "refresh_portaudio",
                True,
            ),
            (
                "recreate_stream",
                False,
            ),
        )
    else:
        # default deliberate escalation ladder (unchanged): try the cheap
        # output recreate first, only escalate to the global PortAudio
        # terminate/reinit when recreate fails.
        stages = (
            (
                "recreate_stream",
                False,
            ),
            (
                "refresh_portaudio",
                True,
            ),
        )

    stage_errors = []
    _stage_count = len(stages)

    try:
        for (
            _stage_index,
            (
                stage_name,
                refresh_portaudio,
            ),
        ) in enumerate(stages):
            if SERVER_SHUTTING_DOWN.is_set():
                stage_errors.append("server shutdown during recovery")
                break

            # 非最后一级 = 建流失败后还有下一级兜底 -> recoverable_context=True, 让底层把
            # candidate 失败日志降为 WARNING(热插拔期第一级 recreate 的瞬时 PaError 不再刷
            # ERROR)。最后一级失败才是"恢复彻底失败", 保持 ERROR。
            _is_last_stage = _stage_index == (_stage_count - 1)
            try:
                candidate_started = restart_persistent_audio_output(
                    reason=(f"{reason}; stage={stage_name}"),
                    refresh_portaudio=(refresh_portaudio),
                    target_output_name=(
                        recovery_target_output_name if refresh_portaudio else None
                    ),
                    recoverable_context=(not _is_last_stage),
                )
            except Exception as exc:
                candidate_started = False
                stage_errors.append(f"{stage_name}: {exc}")
                _tts_log.exception(
                    "Audio recovery stage raised: %s",
                    stage_name,
                )

            if not candidate_started:
                stage_errors.append(
                    (f"{stage_name}: candidate creation returned false")
                )
                continue

            if SERVER_SHUTTING_DOWN.is_set():
                _tts_log.debug(
                    "Audio recovery candidate was created "
                    "while shutdown was starting; "
                    "leaving teardown to cleanup_service"
                )
                return False

            (
                candidate_stream,
                candidate_context,
                _signature,
                _sample_rate,
            ) = _get_persistent_output_snapshot()

            if candidate_stream is None or candidate_context is None:
                stage_errors.append(
                    (f"{stage_name}: candidate stream/context was not published")
                )
                continue

            _m_ve_audio_state_machine.audio_runtime.candidate_started(
                (f"{stage_name} created candidate stream")
            )

            probation_ok, probation_error = wait_for_audio_output_probation(
                candidate_context,
                expected_route_sequence=(recovery_route_sequence),
            )

            if probation_ok:
                with AUDIO_ROUTE_CHANGE_LOCK:
                    route_unchanged = (
                        _m_ve_core_config.AUDIO_ROUTE_CHANGE_SEQUENCE
                        == recovery_route_sequence
                    )

                    if route_unchanged:
                        AUDIO_ROUTE_CHANGE_PENDING.clear()
                        TTS_OUTPUT_RECOVERY_REQUIRED.clear()
                    else:
                        # Adopt the newer observed route epoch for the
                        # next bounded recovery stage.
                        recovery_route_sequence = (
                            _m_ve_core_config.AUDIO_ROUTE_CHANGE_SEQUENCE
                        )

                        recovery_target_output_name = (
                            _m_ve_core_config.AUDIO_ROUTE_LAST_OUTPUT_NAME
                        )

                        AUDIO_ROUTE_CHANGE_PENDING.set()
                        TTS_OUTPUT_RECOVERY_REQUIRED.set()

                if not route_unchanged:
                    _m_ve_audio_state_machine.audio_runtime.transition(
                        _m_ve_audio_state_machine.AudioRuntimePhase.RECOVERING,
                        (
                            "route changed at probation "
                            "commit boundary; retrying with "
                            f"route_sequence="
                            f"{recovery_route_sequence}"
                        ),
                    )

                    continue

                probation_committed = (
                    _m_ve_audio_state_machine.audio_runtime.probation_succeeded(
                        (
                            f"{stage_name} passed "
                            "audio probation and "
                            "commit-boundary validation"
                        )
                    )
                )

                if not probation_committed:
                    _tts_log.debug(
                        "Audio probation succeeded but was "
                        "not committed because shutdown "
                        "had already started: stage=%s",
                        stage_name,
                    )
                    return False

                _tts_log.debug(
                    "[AUDIO RECOVERY] succeeded: "
                    "attempt=%d stage=%s "
                    "route_sequence=%d "
                    "playback_epoch=%d "
                    "stream_epoch=%d",
                    recovery_attempt,
                    stage_name,
                    recovery_route_sequence,
                    _m_ve_audio_state_machine.audio_runtime.playback_epoch,
                    _m_ve_audio_state_machine.audio_runtime.stream_epoch,
                )

                return True

            stage_errors.append((f"{stage_name}: probation failed: {probation_error}"))

            if (
                _m_ve_audio_state_machine.audio_runtime.phase
                is _m_ve_audio_state_machine.AudioRuntimePhase.PROBATION
            ):
                _m_ve_audio_state_machine.audio_runtime.transition(
                    _m_ve_audio_state_machine.AudioRuntimePhase.RECOVERING,
                    (f"{stage_name} probation failed; trying next stage"),
                )

            try:
                rejected_candidate_closed = stop_persistent_audio_output(
                    reason=(f"{stage_name} candidate rejected by probation"),
                    fence_status=(
                        _m_ve_audio_state_machine.TTSPlaybackStatus.UNAVAILABLE
                    ),
                )
            except Exception as exc:
                rejected_candidate_closed = False

                stage_errors.append(
                    (f"{stage_name}: rejected candidate close raised: {exc}")
                )

                _tts_log.exception("Failed to close rejected audio candidate")

            if not rejected_candidate_closed:
                stage_errors.append(
                    (
                        f"{stage_name}: rejected "
                        "candidate terminal closure "
                        "was not confirmed"
                    )
                )

                _tts_log.error(
                    "Aborting remaining audio recovery "
                    "stages because the rejected candidate "
                    "did not reach confirmed closure: "
                    "stage=%s",
                    stage_name,
                )

                # Do not create another candidate after an
                # unconfirmed stream closure.
                break

    except Exception as exc:
        stage_errors.append(
            f"recovery raised unexpectedly: {type(exc).__name__}: {exc}"
        )

        _tts_log.exception("Audio recovery raised unexpectedly")

    if (
        SERVER_SHUTTING_DOWN.is_set()
        or _m_ve_audio_state_machine.audio_runtime.phase
        in {
            _m_ve_audio_state_machine.AudioRuntimePhase.STOPPING,
            _m_ve_audio_state_machine.AudioRuntimePhase.STOPPED,
        }
    ):
        _tts_log.debug("Audio recovery ended during shutdown")
        return False

    # Count one failure only after the entire bounded two-stage
    # recovery attempt has failed.
    final_reason = "; ".join(stage_errors) or "all recovery stages failed"

    TTS_OUTPUT_RECOVERY_REQUIRED.set()

    target_phase = _m_ve_audio_state_machine.audio_runtime.recovery_failed(final_reason)

    _tts_log.error(
        "[AUDIO RECOVERY] attempt failed: "
        "phase=%s failures=%d "
        "retry_after=%.3fs reason=%s",
        target_phase.value,
        _m_ve_audio_state_machine.audio_runtime.consecutive_recovery_failures,
        _m_ve_audio_state_machine.audio_runtime.seconds_until_recovery(),
        final_reason,
    )

    return False


def _get_audio_generation() -> int:
    """
    Compatibility name for the authoritative playback epoch.

    This value identifies PCM / AudioItem ownership. It does not
    identify the concrete PortAudio OutputStream instance.
    """
    return _m_ve_audio_state_machine.audio_runtime.current_playback_epoch()


def _get_audio_generation_realtime() -> int:
    """
    Lock-free callback view of the published playback epoch.

    The callback must not acquire AudioRuntime._lock.
    """
    return _m_ve_audio_state_machine.audio_runtime.playback_epoch


def _advance_audio_generation(
    reason: str = "playback invalidated",
) -> int:
    """
    Advance PCM ownership, then cancel Edge-TTS futures belonging to
    older playback epochs.

    Future cancellation remains outside AudioRuntime._lock.
    """
    new_epoch = _m_ve_audio_state_machine.audio_runtime.advance_playback_epoch(reason)

    cancel_tts_async_futures_before_generation(new_epoch)

    return new_epoch


def clear_global_audio_queue(
    reason: str = "PCM queue cleared",
    *,
    fence_status: _m_ve_audio_state_machine.TTSPlaybackStatus | None = None,
) -> int:
    """
    Start a new playback epoch and terminally discard all
    queued AudioItems.

    A callback-owned remainder is not touched here.
    The callback observes the new playback epoch and
    terminally discards that remainder itself.
    """
    if fence_status is None:
        fence_status = _m_ve_audio_state_machine.TTSPlaybackStatus.CANCELLED
    new_epoch = _advance_audio_generation(reason)

    cleared = 0

    while True:
        try:
            item = GLOBAL_AUDIO_QUEUE.get_nowait()
        except queue.Empty:
            break

        cleared += 1

        if not isinstance(
            item,
            _m_ve_audio_state_machine.AudioItem,
        ):
            _audio_log.error(
                "PCM queue invariant violation: expected AudioItem, got %s: %r",
                type(item).__name__,
                item,
            )
            continue

        item.finish_discarded(
            reason,
            status=fence_status,
        )

    _audio_log.debug(
        "Cleared %d PCM item(s); new_playback_epoch=%d reason=%s",
        cleared,
        new_epoch,
        reason,
    )

    return cleared


def _put_global_audio_item(
    item: _m_ve_audio_state_machine.AudioItem,
    *,
    generation: int,
    is_cancelled,
) -> bool:
    """
    Transfer one AudioItem from producer ownership to the
    persistent callback queue.

    Ownership remains with the producer until queue.put()
    succeeds. After successful put(), queue/callback/drain
    owns the item irrevocably.
    """
    if not isinstance(item, _m_ve_audio_state_machine.AudioItem):
        raise TypeError("PCM producer must submit an AudioItem")

    if item.playback_epoch != generation:
        raise ValueError("AudioItem playback_epoch does not match producer epoch")

    if item.terminal:
        raise ValueError("Cannot enqueue an already-terminal AudioItem")

    if item.kind is _m_ve_audio_state_machine.AudioItemKind.AUDIO:
        payload = item.payload

        if (
            not isinstance(payload, np.ndarray)
            or payload.dtype != np.float32
            or payload.ndim != 1
            or len(payload) == 0
        ):
            raise TypeError(
                "AUDIO item payload must be a non-empty 1-D float32 numpy.ndarray"
            )

    if item.kind is _m_ve_audio_state_machine.AudioItemKind.END and not isinstance(
        item.payload,
        _m_ve_audio_state_machine.AudioPlaybackFence,
    ):
        raise TypeError("END item payload must be an AudioPlaybackFence")

    deadline = time.monotonic() + GLOBAL_AUDIO_QUEUE_PUT_TIMEOUT

    while True:
        if is_cancelled():
            item.finish_discarded(
                "producer cancelled before enqueue",
                status=(_m_ve_audio_state_machine.TTSPlaybackStatus.CANCELLED),
            )
            return False

        if generation != _get_audio_generation():
            item.finish_discarded(
                ("producer playback epoch became stale"),
                status=(_m_ve_audio_state_machine.TTSPlaybackStatus.CANCELLED),
            )
            return False

        remaining = deadline - time.monotonic()

        if remaining <= 0:
            item.finish_discarded(
                "PCM queue enqueue timed out",
                status=(_m_ve_audio_state_machine.TTSPlaybackStatus.UNAVAILABLE),
            )

            _audio_log.error(
                "Timed out waiting for persistent "
                "audio queue: playback_epoch=%d "
                "queue_size=%d",
                generation,
                GLOBAL_AUDIO_QUEUE.qsize(),
            )

            TTS_OUTPUT_RECOVERY_REQUIRED.set()
            return False

        try:
            GLOBAL_AUDIO_QUEUE.put(
                item,
                timeout=min(
                    0.25,
                    remaining,
                ),
            )
        except queue.Full:
            continue

        # Ownership has transferred irrevocably.
        # Producer must not inspect or terminally settle
        # this item after successful queue insertion.
        return True


def _get_output_device_sample_rate(
    device_index: Optional[int],
) -> int:
    """
    Return the selected PortAudio output device's reported default
    sample rate.

    If the device cannot be queried, use the configured fallback.
    """
    if device_index is None:
        device_index = _get_default_output_device_index()

    if device_index is None:
        _audio_log.warning(
            "No PortAudio output device index "
            "is available; using fallback "
            "sample rate=%d",
            DEFAULT_OUTPUT_SAMPLE_RATE,
        )

        return DEFAULT_OUTPUT_SAMPLE_RATE

    try:
        device_info = _m_ve_core_media_deps.sd.query_devices(device_index)

        device_name = str(
            _device_value(
                device_info,
                "name",
                "",
            )
            or ""
        )

        reported_sample_rate = _device_value(
            device_info,
            "default_samplerate",
            DEFAULT_OUTPUT_SAMPLE_RATE,
        )

        sample_rate = _normalize_sample_rate(reported_sample_rate)

        _audio_log.debug(
            "Selected output-device sample rate: "
            "device=%r "
            "name=%r "
            "reported=%r "
            "selected=%d",
            device_index,
            device_name,
            reported_sample_rate,
            sample_rate,
        )

        return sample_rate

    except Exception:
        _audio_log.exception(
            "Failed to query output-device sample rate: device=%r; using fallback=%d",
            device_index,
            DEFAULT_OUTPUT_SAMPLE_RATE,
        )

        return DEFAULT_OUTPUT_SAMPLE_RATE

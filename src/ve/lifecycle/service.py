from __future__ import annotations

from typing import (
    Any,
)
from starlette.middleware.cors import CORSMiddleware
from starlette.middleware import Middleware
from starlette.routing import Route
from starlette.applications import Starlette
import asyncio
import concurrent.futures
import logging
import queue
import signal
import subprocess
import sys
import threading
import time

from ve.core.paths import is_singlefile_mode
from ve.lifecycle.runtime import (
    AppRuntime,
    create_runtime,
    get_default_runtime,
    set_default_runtime,
)
from ve.xiaoai.bridge import register_default_browser_relay_policy

import ve.audio.state_machine as _m_ve_audio_state_machine
import ve.browser.auth_sync as _m_ve_browser_auth_sync
import ve.core.config as _m_ve_core_config
import ve.core.media_deps as _m_ve_core_media_deps
import ve.gateway.routes.audio as _m_ve_gateway_routes_audio
import ve.gateway.routes.chat as _m_ve_gateway_routes_chat
import ve.gateway.routes.models_debug as _m_ve_gateway_routes_models_debug
from ve.audio.edge_tts_engine import (
    _cancel_tts_hud_hide,
    abort_tts_response,
)
from ve.audio.route_monitor import (
    retry_pending_output_close,
    stop_audio_route_monitor,
    stop_persistent_audio_output,
    stop_tts_async_loop,
)
from ve.audio.state_machine import (
    _audio_shutdown_closed,
    AudioRuntimePhase,
    TTSPlaybackStatus,
    audio_runtime,
    cancel_manager,
    complete_tts_results,
    reset_question_recording_state,
)
from ve.audio.route_monitor import clear_global_audio_queue
from ve.audio.whisper import preload_whisper_model_if_requested
from ve.ble.remote import (
    _stop_ble_remote_scanner,
    ble_remote_events_api,
)
from ve.browser.doubao.client import DOUBAO_RUNTIME
from ve.browser.m365 import M365_BROWSER_RUNTIME
from ve.core.config import (
    APPLE_SPEECH_FINAL_EXIT_TIMEOUT,
    AUDIO_OUTPUT_CLOSE_MAX_ATTEMPTS,
    AUDIO_SHUTDOWN_CALL_TIMEOUT,
    CURRENT_APPLE_SPEECH_PROCESS_LOCK,
    CURRENT_CANCEL_LOCK,
    DICTATION_LOCK,
    LLM_MODEL_ID,
    OUTPUT_STREAM_LOCK,
    QUESTION_RECORDING_CANCEL_ALL,
    QUESTION_RECORDING_STOP,
    SERVER_SHUTTING_DOWN,
    TTS_TEXT_QUEUE,
    WHISPER_PRELOAD,
    _app_log,
    _audio_log,
    _cleanup_started,
    _http_log,
    _llm_log,
    _shutdown_complete,
    _shutdown_log,
    _transcription_log,
)
from ve.core.media_deps import (
    _PA_CLOSE_TIMEOUT,
    _configure_functional_log_levels,
)
from ve.gemini.robin.state import _robin_shutdown_close_all_async
from ve.local_llm.worker import (
    cleanup_async_resources,
)
from ve.speech.dictation import _clear_apple_speech_process_if_exited
from ve.speech.hud import hud


def _initialize_logging_and_preloads() -> None:
    _configure_functional_log_levels()
    logging.getLogger("mcp.server.lowlevel.server").setLevel(logging.WARNING)
    logging.getLogger("mcp.server.streamable_http_manager").setLevel(logging.WARNING)
    preload_whisper_model_if_requested()
    _transcription_log.info(
        "Live microphone transcription: Apple Speech; "
        "file/HTTP transcription: faster-whisper (lazy=%s)",
        not WHISPER_PRELOAD,
    )
    _llm_log.info(
        "MLX LLM model will be loaded in dedicated LLM worker: %s",
        LLM_MODEL_ID,
    )


def _run_shutdown_call_bounded(label: str, func, timeout: float | None = None):
    """Run a potentially blocking native teardown call on a daemon thread."""
    timeout = (
        AUDIO_SHUTDOWN_CALL_TIMEOUT if timeout is None else max(0.1, float(timeout))
    )
    done = threading.Event()
    result: dict[str, Any] = {"value": None, "error": None}

    def runner():
        try:
            result["value"] = func()
        except BaseException as exc:
            result["error"] = exc
        finally:
            done.set()

    thread = threading.Thread(
        target=runner,
        name=f"ShutdownCall-{label}",
        daemon=True,
    )
    thread.start()
    if not done.wait(timeout):
        _shutdown_log.error(
            "Shutdown call timed out after %.1fs and was detached: %s",
            timeout,
            label,
        )
        return False, None
    if result["error"] is not None:
        _shutdown_log.error(
            "Shutdown call failed: %s: %s",
            label,
            result["error"],
            exc_info=(
                type(result["error"]),
                result["error"],
                result["error"].__traceback__,
            ),
        )
        return True, None
    return True, result["value"]


def _snapshot_pending_output_close_bounded(*, timeout: float = 0.25):
    """Best-effort shutdown snapshot without allowing OUTPUT_STREAM_LOCK to hang exit."""
    acquired = OUTPUT_STREAM_LOCK.acquire(timeout=max(0.05, float(timeout)))
    if not acquired:
        _audio_log.error(
            "Timed out acquiring OUTPUT_STREAM_LOCK during shutdown snapshot; "
            "treating persistent output as unresolved"
        )
        return None
    try:
        return _m_ve_audio_state_machine.OUTPUT_STREAM_PENDING_CLOSE is not None
    finally:
        OUTPUT_STREAM_LOCK.release()


def _log_shutdown_thread_snapshot(label: str):
    threads = [
        f"{thread.name}(daemon={thread.daemon},alive={thread.is_alive()})"
        for thread in threading.enumerate()
    ]
    _shutdown_log.debug(
        "Shutdown debug thread snapshot [%s]: count=%d threads=%s",
        label,
        len(threads),
        ", ".join(threads),
    )


def cleanup_service():
    """彻底关闭所有硬件占用和常驻线程"""
    if _cleanup_started.is_set():
        return

    _cleanup_started.set()
    _stop_ble_remote_scanner()
    cleanup_started_at = time.monotonic()
    _shutdown_log.debug("Shutdown debug: cleanup_service begin")
    _log_shutdown_thread_snapshot("cleanup-start")

    # Signal the listening socket synchronously, then detach all lock acquisition and joins.
    # Auth client threads may own the logging or clients lock during interpreter shutdown;
    # neither may delay the main teardown transaction.
    _shutdown_log.debug("Shutdown debug stage begin: auth-sync-stop-request")
    try:
        _m_ve_browser_auth_sync.AUTH_SYNC_SERVER.request_stop()
    except BaseException:
        pass

    def finish_auth_sync_stop_detached() -> None:
        try:
            _m_ve_browser_auth_sync.AUTH_SYNC_SERVER.stop()
        except BaseException:
            pass

    try:
        threading.Thread(
            target=finish_auth_sync_stop_detached,
            name="ShutdownAuthSyncStop",
            daemon=True,
        ).start()
        _shutdown_log.debug(
            "Shutdown debug stage end: auth-sync-stop-request dispatched=True"
        )
    except BaseException:
        # Do not enter logging.exception here; a logging handler may be held by the auth thread.
        pass

    _shutdown_log.debug("Shutdown stage: stopping M365 browser bridge")

    def stop_m365_browser_for_shutdown():
        return M365_BROWSER_RUNTIME.begin_shutdown(timeout=3.0)

    m365_call_completed, m365_result = _run_shutdown_call_bounded(
        "m365-browser-stop",
        stop_m365_browser_for_shutdown,
        timeout=4.0,
    )
    if not (m365_call_completed and m365_result):
        _shutdown_log.error(
            "M365 browser bridge did not reach full shutdown; continuing final cleanup"
        )
    else:
        _shutdown_log.debug("Shutdown stage complete: M365 browser bridge stopped")

    _shutdown_log.debug("Shutdown stage: stopping Doubao browser backend")

    def stop_doubao_runtime_for_shutdown():
        return DOUBAO_RUNTIME.stop(timeout=4.0)

    doubao_call_completed, doubao_result = _run_shutdown_call_bounded(
        "doubao-runtime-stop",
        stop_doubao_runtime_for_shutdown,
        timeout=5.0,
    )
    doubao_stopped = bool(doubao_call_completed and doubao_result)
    if not doubao_stopped:
        _shutdown_log.error(
            "Doubao browser backend did not reach full shutdown; continuing final cleanup"
        )
    else:
        _shutdown_log.debug("Shutdown stage complete: Doubao browser backend stopped")

    try:
        if audio_runtime.phase not in {
            AudioRuntimePhase.STOPPED,
            AudioRuntimePhase.STOPPING,
        }:
            audio_runtime.transition(
                AudioRuntimePhase.STOPPING,
                "service cleanup started",
            )
    except Exception:
        _audio_log.exception("Failed to enter audio STOPPING state")

    _app_log.info("👋 正在关闭服务，清理硬件资源...")

    # Prevent a delayed TTS callback from touching the HUD while or after the
    # HUD helper is being closed.
    try:
        _cancel_tts_hud_hide()
    except Exception:
        _shutdown_log.debug(
            "Failed cancelling delayed HUD hide during cleanup",
            exc_info=True,
        )

    try:
        QUESTION_RECORDING_CANCEL_ALL.set()
        QUESTION_RECORDING_STOP.set()
    except Exception:
        pass

    pass
    _m_ve_core_config.IS_SPEAKING = False

    with DICTATION_LOCK:
        _m_ve_core_config.IS_DICTATION_ACTIVE = False

    # Do not flush pending TTS during shutdown.
    # Release waiters and drop pending speech instead.
    try:
        abort_tts_response()
    except Exception:
        _shutdown_log.exception("Failed to abort pending TTS response during shutdown")

    # Cancel the active TTS producer.
    try:
        token = cancel_manager.get_token()
        token.cancel()
    except Exception:
        pass

    try:
        cancel_manager.kill_all_ffmpeg()
    except Exception:
        pass

    # Invalidate and clear queued PCM while keeping the persistent
    # stream active until the consumer exits.
    try:
        pcm_cleared = clear_global_audio_queue(
            "service is shutting down",
            fence_status=(TTSPlaybackStatus.CANCELLED),
        )

        if pcm_cleared:
            _shutdown_log.debug(
                "清除了 %d 个待播放 PCM 项目",
                pcm_cleared,
            )

    except Exception as exc:
        _shutdown_log.debug(
            "Failed to clear persistent PCM queue: %s",
            exc,
        )

    # Clear pending TTS text items and unblock synchronous waiters.
    cleared_count = 0

    while True:
        try:
            item = TTS_TEXT_QUEUE.get_nowait()

        except queue.Empty:
            break

        try:
            if isinstance(item, dict):
                complete_tts_results(
                    item.get(
                        "done_results",
                        [],
                    ),
                    success=False,
                    cancelled=True,
                    status=(TTSPlaybackStatus.CANCELLED.value),
                    error_code="server_shutting_down",
                    error="Server is shutting down",
                    details={
                        "audio": audio_runtime.snapshot(),
                    },
                )

            cleared_count += 1

        finally:
            try:
                TTS_TEXT_QUEUE.task_done()
            except ValueError:
                pass

    if cleared_count:
        _shutdown_log.debug(
            "清除了 %d 个待播放项目",
            cleared_count,
        )

    # Stop the queue consumer.
    try:
        TTS_TEXT_QUEUE.put(
            "__SHUTDOWN__",
            timeout=1.0,
        )
    except queue.Full:
        _shutdown_log.warning("Unable to enqueue TTS shutdown marker")

    thread = _m_ve_core_config.TTS_CONSUMER_THREAD

    if (
        thread is not None
        and thread.is_alive()
        and thread is not threading.current_thread()
    ):
        thread.join(timeout=2.0)

    consumer_stopped = thread is None or not thread.is_alive()

    if not consumer_stopped:
        _shutdown_log.error(
            "TTS consumer remains alive after shutdown "
            "join timeout; AudioRuntime must remain STOPPING: "
            "thread=%s ident=%s",
            thread.name if thread is not None else None,
            thread.ident if thread is not None else None,
        )

    _shutdown_log.debug("Audio shutdown stage: stopping route monitor")
    try:
        route_monitor_stopped = stop_audio_route_monitor(clear_pending=True)
    except Exception:
        route_monitor_stopped = False
        _shutdown_log.exception("Failed to stop audio route monitor")

    _shutdown_log.debug("Audio shutdown stage: closing persistent output")

    # Only application shutdown closes the persistent PortAudio stream.
    completed, close_result = _run_shutdown_call_bounded(
        "persistent-audio-output",
        lambda: stop_persistent_audio_output(
            reason="service cleanup stopped output",
            fence_status=TTSPlaybackStatus.CANCELLED,
            invalidate_playback=False,
        ),
    )
    current_stream_closed = bool(completed and close_result)

    # The detached close worker may have timed out while owning OUTPUT_STREAM_LOCK.
    # Never reacquire that lock without a deadline on the main cleanup thread.
    pending_snapshot = _snapshot_pending_output_close_bounded()
    had_pending_close = pending_snapshot is True
    if pending_snapshot is None:
        _shutdown_log.warning(
            "Persistent output pending-close state is unknown; closure cannot be confirmed"
        )

    if completed and had_pending_close:
        for attempt in range(AUDIO_OUTPUT_CLOSE_MAX_ATTEMPTS):
            retry_completed, retry_result = _run_shutdown_call_bounded(
                f"pending-output-close-{attempt + 1}",
                retry_pending_output_close,
                timeout=min(_PA_CLOSE_TIMEOUT * 2.0 + 1.5, AUDIO_SHUTDOWN_CALL_TIMEOUT),
            )
            if retry_completed and retry_result:
                break
            if not retry_completed:
                break
            time.sleep(0.1)

    resolved_snapshot = _snapshot_pending_output_close_bounded()
    pending_close_resolved = resolved_snapshot is False
    if resolved_snapshot is None:
        _shutdown_log.warning(
            "Persistent output close resolution is unknown; treating stream as unresolved"
        )

    # Closure is confirmed in either of two ways:
    #
    # 1. The initial close succeeded; or
    # 2. The initial close produced/preserved a pending-close owner,
    #    and that owner was subsequently resolved by bounded retry.
    stream_closed = current_stream_closed or (
        had_pending_close and pending_close_resolved
    )

    _shutdown_log.debug(
        "Persistent output shutdown closure: "
        "initial_closed=%s "
        "had_pending_close=%s "
        "pending_close_resolved=%s "
        "snapshot_available=%s "
        "stream_closed=%s",
        current_stream_closed,
        had_pending_close,
        pending_close_resolved,
        resolved_snapshot is not None,
        stream_closed,
    )

    _shutdown_log.debug("Audio shutdown stage: stopping Edge-TTS event loop")
    try:
        async_loop_stopped = stop_tts_async_loop()
    except Exception:
        async_loop_stopped = False
        _shutdown_log.exception("Failed to stop Edge-TTS asyncio loop")

    stream_references_detached = (
        _m_ve_core_config.OUTPUT_STREAM is None
        and _m_ve_audio_state_machine.OUTPUT_CALLBACK_CONTEXT is None
    )

    if not stream_references_detached:
        _shutdown_log.error(
            "Persistent output global references remain published after shutdown"
        )

    stream_closed = stream_closed and stream_references_detached

    shutdown_closed = _audio_shutdown_closed(
        consumer_stopped=consumer_stopped,
        async_loop_stopped=async_loop_stopped,
        route_monitor_stopped=route_monitor_stopped,
        stream_closed=stream_closed,
    )

    if audio_runtime.phase is AudioRuntimePhase.STOPPING:
        if shutdown_closed:
            audio_runtime.transition(
                AudioRuntimePhase.STOPPED,
                "service audio cleanup completed",
            )
        else:
            _shutdown_log.error(
                "Audio shutdown did not reach closure; "
                "remaining in STOPPING: "
                "consumer_stopped=%s "
                "async_loop_stopped=%s "
                "route_monitor_stopped=%s "
                "stream_closed=%s",
                consumer_stopped,
                async_loop_stopped,
                route_monitor_stopped,
                stream_closed,
            )

    _shutdown_log.debug(
        "Shutdown debug: audio subsystem closure evaluated closed=%s", shutdown_closed
    )
    _log_shutdown_thread_snapshot("after-audio-runtime-stop")

    with CURRENT_CANCEL_LOCK:
        if (
            _m_ve_core_config.CURRENT_CANCEL_EVENT
            and not _m_ve_core_config.CURRENT_CANCEL_EVENT.is_set()
        ):
            _m_ve_core_config.CURRENT_CANCEL_EVENT.set()

    # Application shutdown may stop all remaining PortAudio
    # streams globally after the dedicated TTS consumer and
    # persistent output stream have already been stopped.
    _shutdown_log.debug("Shutdown debug stage begin: sounddevice-stop")
    stage_started_at = time.monotonic()
    sd_completed, _ = _run_shutdown_call_bounded(
        "sounddevice-stop",
        _m_ve_core_media_deps.sd.stop,
        timeout=min(2.0, AUDIO_SHUTDOWN_CALL_TIMEOUT),
    )
    _shutdown_log.debug(
        "Shutdown debug stage end: sounddevice-stop completed=%s elapsed=%.3fs",
        sd_completed,
        time.monotonic() - stage_started_at,
    )

    # AppKit/Quartz teardown can block inside NativeHUD._lock or process IPC. HUD is
    # non-essential during shutdown, so request close on a detached daemon and never wait.
    # Avoid logging from the worker: logging handlers may also be tearing down.
    _shutdown_log.debug("Shutdown debug stage begin: hud-close-request")

    def close_hud_detached() -> None:
        try:
            hud.close()
        except BaseException:
            pass

    try:
        threading.Thread(
            target=close_hud_detached,
            name="ShutdownHUDClose",
            daemon=True,
        ).start()
        _shutdown_log.debug(
            "Shutdown debug stage end: hud-close-request dispatched=True"
        )
    except Exception:
        _shutdown_log.exception("Failed dispatching detached HUD close during shutdown")

    _shutdown_log.debug("Shutdown debug stage begin: reset-question-recording")
    stage_started_at = time.monotonic()
    try:
        reset_question_recording_state()
        _shutdown_log.debug(
            "Shutdown debug stage end: reset-question-recording elapsed=%.3fs",
            time.monotonic() - stage_started_at,
        )
    except Exception:
        _shutdown_log.exception(
            "Failed to reset question recording state during shutdown"
        )

    async_cleanup_future = None

    _shutdown_log.debug("Shutdown debug stage begin: async-resource-cleanup")
    async_stage_started_at = time.monotonic()
    loop = _m_ve_core_config._main_event_loop

    if loop is None:
        _shutdown_log.debug("未记录主事件循环，跳过额外的协程资源清理")

    elif loop.is_closed():
        _shutdown_log.debug("主事件循环已经关闭，跳过额外的协程资源清理")

    elif not loop.is_running():
        _shutdown_log.debug("主事件循环已经停止，跳过额外的协程资源清理")

    else:
        cleanup_coro = cleanup_async_resources(
            wait_seconds=4.0,
        )

        try:
            async_cleanup_future = asyncio.run_coroutine_threadsafe(
                cleanup_coro,
                loop,
            )
        except Exception:
            # coroutine 没有成功交给事件循环，
            # 必须手动 close，避免
            # “coroutine was never awaited”。
            cleanup_coro.close()

            _shutdown_log.exception("提交异步资源清理协程失败")

    if async_cleanup_future is not None:
        try:
            # 内部最多等待约 4 秒；
            # 外部多留一点调度和日志开销。
            async_cleanup_future.result(
                timeout=5.0,
            )
        except concurrent.futures.TimeoutError:
            _shutdown_log.warning(
                "等待异步资源清理超时，取消清理 future 并继续同步兜底清理"
            )

            try:
                async_cleanup_future.cancel()
            except Exception:
                pass
        except Exception:
            _shutdown_log.exception("异步资源清理执行失败")

    _shutdown_log.debug(
        "Shutdown debug stage end: async-resource-cleanup elapsed=%.3fs future=%s",
        time.monotonic() - async_stage_started_at,
        async_cleanup_future is not None,
    )
    _log_shutdown_thread_snapshot("before-apple-helper-stop")

    with CURRENT_APPLE_SPEECH_PROCESS_LOCK:
        apple_proc = _m_ve_core_config.CURRENT_APPLE_SPEECH_PROCESS

    if apple_proc is not None and apple_proc.poll() is None:
        helper_exited = False

        # -------------------------------------------------
        # Stage 1: graceful recognition finalization
        # -------------------------------------------------
        try:
            _shutdown_log.debug(
                "Requesting Apple Speech helper graceful "
                "finalization during service shutdown: "
                "pid=%s",
                apple_proc.pid,
            )

            apple_proc.send_signal(signal.SIGUSR1)

            apple_proc.wait(timeout=(APPLE_SPEECH_FINAL_EXIT_TIMEOUT))

            helper_exited = True

        except subprocess.TimeoutExpired:
            _shutdown_log.warning(
                "Apple Speech helper did not exit after "
                "SIGUSR1 during service shutdown: pid=%s",
                apple_proc.pid,
            )

        except ProcessLookupError:
            helper_exited = True

        except Exception:
            _shutdown_log.exception(
                "Failed requesting Apple Speech graceful finalization: pid=%s",
                apple_proc.pid,
            )

        # -------------------------------------------------
        # Stage 2: request cancellation
        #
        # Swift's SIGTERM handler:
        # - stops AVAudioEngine
        # - removes tap
        # - resets engine
        # - ends audio
        # - cancels recognition
        # - schedules its own _exit(1) after 4 seconds
        # -------------------------------------------------
        if not helper_exited and apple_proc.poll() is None:
            try:
                _shutdown_log.warning(
                    "Sending SIGTERM to Apple Speech "
                    "helper during final service shutdown: "
                    "pid=%s",
                    apple_proc.pid,
                )

                apple_proc.terminate()

                apple_proc.wait(timeout=6.0)
                helper_exited = True

            except subprocess.TimeoutExpired:
                _shutdown_log.error(
                    "Apple Speech helper remained alive "
                    "after its SIGTERM hard-exit window: "
                    "pid=%s",
                    apple_proc.pid,
                )

            except ProcessLookupError:
                helper_exited = True

            except Exception:
                _shutdown_log.exception(
                    "Apple Speech SIGTERM stage failed: pid=%s",
                    apple_proc.pid,
                )

        # -------------------------------------------------
        # Stage 3: final parent-process shutdown boundary
        #
        # This is the only place where SIGKILL is allowed.
        # -------------------------------------------------
        if not helper_exited and apple_proc.poll() is None:
            try:
                _shutdown_log.critical(
                    "Apple Speech helper is still alive "
                    "after SIGUSR1 and SIGTERM; sending "
                    "last-resort SIGKILL to prevent an "
                    "orphan microphone process: pid=%s",
                    apple_proc.pid,
                )

                apple_proc.kill()
                apple_proc.wait(timeout=2.0)

                helper_exited = apple_proc.poll() is not None

            except ProcessLookupError:
                helper_exited = True

            except subprocess.TimeoutExpired:
                _shutdown_log.critical(
                    "Apple Speech helper did not report "
                    "exit even after SIGKILL: pid=%s",
                    apple_proc.pid,
                )

            except Exception:
                _shutdown_log.exception(
                    "Last-resort Apple Speech SIGKILL failed: pid=%s",
                    apple_proc.pid,
                )

    # Never clear a live-process reference.
    if apple_proc is not None and apple_proc.poll() is not None:
        _clear_apple_speech_process_if_exited(apple_proc)
    elif apple_proc is not None:
        _shutdown_log.critical(
            "Apple Speech helper remains alive while "
            "the parent service is exiting: pid=%s",
            apple_proc.pid,
        )

    _log_shutdown_thread_snapshot("cleanup-end")
    _shutdown_log.debug(
        "Shutdown debug: cleanup_service end elapsed=%.3fs "
        "doubao_stopped=%s audio_closed=%s",
        time.monotonic() - cleanup_started_at,
        doubao_stopped,
        shutdown_closed,
    )


def signal_handler(signum, frame):
    _shutdown_log.debug(
        "Received signal %s; requesting shutdown",
        signum,
    )

    SERVER_SHUTTING_DOWN.set()
    _shutdown_complete.set()

    raise KeyboardInterrupt


def _install_process_signal_handlers() -> None:
    signal.signal(signal.SIGINT, signal_handler)
    signal.signal(signal.SIGTERM, signal_handler)


def _force_close_uvicorn_connections(server, *, cancel_tasks: bool = False):
    """
    Best-effort force close active Uvicorn HTTP connections.

    Important:
    - Closing transports/connections is okay during shutdown.
    - Cancelling Uvicorn ASGI tasks is noisy and often causes:
      "Exception in ASGI application" / "ASGI callable returned without completing response"
      especially for SSE / StreamingResponse / MCP Streamable HTTP.
    """
    try:
        state = getattr(server, "server_state", None)
        if state is None:
            _http_log.debug("Uvicorn server_state not available")
            return

        connections = list(getattr(state, "connections", []) or [])
        tasks = list(getattr(state, "tasks", []) or [])

        if connections:
            _http_log.info(
                f"Force closing {len(connections)} active Uvicorn connection(s)"
            )

        for conn in connections:
            try:
                shutdown = getattr(conn, "shutdown", None)
                if callable(shutdown):
                    shutdown()
                    continue

                transport = getattr(conn, "transport", None)
                if transport is not None:
                    transport.close()
                    continue

                _http_log.debug(f"Unknown Uvicorn connection object: {conn!r}")

            except Exception as e:
                _http_log.debug(f"Failed closing uvicorn connection: {e}")

        # Do NOT cancel tasks by default.
        # Cancelling these tasks is what produced your traceback.
        if cancel_tasks and tasks:
            _http_log.warning(
                f"Last-resort cancelling {len(tasks)} active Uvicorn task(s). "
                f"This may produce shutdown noise."
            )

            for task in tasks:
                try:
                    task.cancel()
                except Exception:
                    pass

    except Exception as e:
        _http_log.debug(f"_force_close_uvicorn_connections ignored error: {e}")


class _VoiceEdgeAppLifespan:
    def __init__(self, _app: Any) -> None:
        self._app = _app

    async def __aenter__(self) -> None:
        return None

    async def __aexit__(self, *_exc: Any) -> None:
        await _robin_shutdown_close_all_async()


def bootstrap_singlefile_compat(*, force_new: bool = False) -> AppRuntime:
    """Initialize the process-level AppRuntime and bind shared compatibility references."""
    rt = None if force_new else get_default_runtime()
    if rt is None:
        rt = create_runtime()
    set_default_runtime(rt)
    if not is_singlefile_mode():
        rc_mod = sys.modules.get("ve.gemini.robin.relay_client")
        if rc_mod is not None:
            rc_mod.__dict__["_RELAY_HTTP_WAITERS"] = rt.relay_coordinator._waiters
        rs_mod = sys.modules.get("ve.gemini.robin.state")
        if rs_mod is not None:
            rs_mod.__dict__["_ROBIN_PARKED_STREAMS_LOCK"] = rt.stream_registry.lock
            rs_mod.__dict__["_ROBIN_PARKED_STREAMS"] = rt.stream_registry.streams
    register_default_browser_relay_policy()
    return rt


app = Starlette(
    routes=[
        Route("/", endpoint=_m_ve_gateway_routes_models_debug.home, methods=["GET"]),
        Route("/health", endpoint=_m_ve_gateway_routes_audio.health, methods=["GET"]),
        Route("/ble-remote/events", endpoint=ble_remote_events_api, methods=["GET"]),
        Route(
            "/internal/audio/runtime",
            endpoint=_m_ve_gateway_routes_audio.audio_runtime_status_api,
            methods=["GET"],
        ),
        Route(
            "/v1/internal/debug/recent",
            endpoint=_m_ve_gateway_routes_models_debug.gemini_internal_debug_recent_api,
            methods=["GET"],
        ),
        Route(
            "/v1/models",
            endpoint=_m_ve_gateway_routes_models_debug.models_list,
            methods=["GET"],
        ),
        Route(
            "/v1/models/{model_id:path}",
            endpoint=_m_ve_gateway_routes_models_debug.models_retrieve,
            methods=["GET"],
        ),
        Route(
            "/v1/audio/speech",
            endpoint=_m_ve_gateway_routes_audio.speech_api,
            methods=["POST"],
        ),
        Route(
            "/v1/audio/transcriptions",
            endpoint=_m_ve_gateway_routes_audio.transcribe_api,
            methods=["POST"],
        ),
        Route(
            "/v1/chat/completions",
            endpoint=_m_ve_gateway_routes_chat.chat_api,
            methods=["POST"],
        ),
        Route(
            "/v1/systemone",
            endpoint=_m_ve_gateway_routes_chat.systemone_api,
            methods=["POST"],
        ),
        Route(
            "/v1/embeddings",
            endpoint=_m_ve_gateway_routes_chat.embeddings_api,
            methods=["POST"],
        ),
        Route(
            "/v1/rerank",
            endpoint=_m_ve_gateway_routes_chat.rerank_api,
            methods=["POST"],
        ),
        Route(
            "/v1/completions",
            endpoint=_m_ve_gateway_routes_chat.completions_api,
            methods=["POST"],
        ),
        Route(
            "/v1/fim/completions",
            endpoint=_m_ve_gateway_routes_chat.completions_api,
            methods=["POST"],
        ),
        Route(
            "/web",
            endpoint=_m_ve_gateway_routes_models_debug.web_search_api,
            methods=["POST"],
        ),
    ],
    middleware=[
        Middleware(
            CORSMiddleware,
            allow_origins=["*"],
            allow_credentials=False,
            allow_methods=["*"],
            allow_headers=["*"],
        ),
    ],
    lifespan=_VoiceEdgeAppLifespan,
)

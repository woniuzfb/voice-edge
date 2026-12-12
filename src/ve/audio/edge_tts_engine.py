from __future__ import annotations
from ve.core.ports import get_port_hook

from typing import (
    Optional,
)
import asyncio
import concurrent.futures
import edge_tts
import inspect
import logging
import numpy as np
import queue
import re
import subprocess
import threading
import time
import unicodedata

import ve.core.config as _m_ve_core_config
from ve.audio.route_monitor import (
    _get_persistent_output_snapshot,
    ensure_tts_output_ready,
    is_persistent_audio_output_healthy,
    log_audio_output_route,
    log_persistent_audio_output_state,
    start_persistent_audio_output,
    stop_persistent_audio_output,
    submit_tts_coroutine,
    wait_for_audio_output_probation,
    wait_for_audio_route_stability,
)
from ve.audio.state_machine import (
    AudioItem,
    AudioItemKind,
    AudioPlaybackFence,
    AudioRuntimePhase,
    CancellationToken,
    LocalPlaybackResult,
    TTSCompletionResult,
    TTSFetchOutcome,
    TTSPlaybackStatus,
    audio_runtime,
    cancel_manager,
    complete_tts_results,
    make_local_playback_result,
    tts_merge_buffer,
)
from ve.audio.route_monitor import (
    _get_audio_generation,
    _put_global_audio_item,
    clear_global_audio_queue,
)
from ve.audio.utils import (
    chunk_text,
    get_current_output_sample_rate,
    parse_tts_speed,
    resolve_voice,
)
from ve.core.config import (
    AUDIO_CALLBACK_MAX_AGE,
    AUDIO_ROUTE_CHANGE_LOCK,
    AUDIO_ROUTE_CHANGE_PENDING,
    BLOCK_SIZE,
    CURRENT_CANCEL_LOCK,
    EDGE_TTS_CANCEL_POLL_INTERVAL,
    EDGE_TTS_STREAM_IDLE_TIMEOUT,
    LOCAL_PLAYBACK_FENCE_TIMEOUT,
    MAX_CHUNK_LENGTH,
    SERVER_SHUTTING_DOWN,
    TTS_CONSUMER_LOCK,
    TTS_FFMPEG_WRITE_BUFFER_BYTES,
    TTS_OUTPUT_RECOVERY_REQUIRED,
    TTS_TEXT_QUEUE,
    VE_TTS_DUMP_FIRST_PCM,
    VE_TTS_LOG_DEBUG,
    VE_TTS_OUTPUT_PRIME_AMPLITUDE,
    VE_TTS_OUTPUT_PRIME_MS,
    VE_TTS_OUTPUT_PRIME_TIMEOUT,
    VE_TTS_PREBUFFER_MS,
    _APPLE_KWS_RESUME_LOCK,
    _TTS_HUD_HIDE_LOCK,
    _TTS_OUTPUT_PREPARE_LOCK,
    _TTS_PREEMPT_KWS,
    _TTS_REASONING_LOCK,
    _TTS_THINK_CLOSE_RE,
    _TTS_THINK_OPEN_RE,
    _app_log,
    _audio_log,
    _hud_log,
    _kws_log,
    _tts_log,
)
from ve.core.media_deps import _popen_ffmpeg_sync
from ve.protocol.model_parser import strip_llm_artifacts
from ve.speech.hud import hud


def stop_tts_immediately(
    reason: str = "double_esc",
) -> int:
    """
    立即取消当前 TTS，清空待播放文本与 PCM，
    并解除当前播放会话的全局状态。
    """
    pass
    pass
    pass

    _tts_log.debug(
        "🛑 立即停止 TTS: %s",
        reason,
    )

    # 获取当前 token。speak_edge_tts_stream 已经持有同一个对象。
    token = cancel_manager.get_token()
    token.cancel()

    # 原子解除全局播放状态。
    with CURRENT_CANCEL_LOCK:
        was_speaking = _m_ve_core_config.IS_SPEAKING

        current_cancel_event = _m_ve_core_config.CURRENT_CANCEL_EVENT

        _m_ve_core_config.CURRENT_CANCEL_EVENT = None
        _m_ve_core_config.IS_SPEAKING = False

    # 事件触发放在锁外，缩短锁持有时间。
    if current_cancel_event is not None and not current_cancel_event.is_set():
        current_cancel_event.set()

    # 以下都是可能较慢的清理操作，必须留在锁外。
    cancel_manager.kill_all_ffmpeg()

    cleared = tts_merge_buffer.clear()

    cleared += cancel_manager.clear_queue(TTS_TEXT_QUEUE)

    pcm_cleared = clear_global_audio_queue(
        reason,
        fence_status=(TTSPlaybackStatus.CANCELLED),
    )

    _tts_log.debug(
        "Cleared %d queued TTS item(s) and %d queued PCM item(s)",
        cleared,
        pcm_cleared,
    )

    if reason in {"double_esc", "TTS playback cancelled"}:
        _speech_running_fn = get_port_hook("apple_speech_process_is_running")
        if _speech_running_fn is not None and _speech_running_fn():
            _kws_log.debug(
                "Apple KWS remains on persistent AVAudioEngine after TTS cancellation: "
                "reason=%s; recognition events stay suppressed until soft reset",
                reason,
            )
        else:
            with _APPLE_KWS_RESUME_LOCK:
                _m_ve_core_config._APPLE_KWS_RESUME_NOT_BEFORE = max(
                    _m_ve_core_config._APPLE_KWS_RESUME_NOT_BEFORE,
                    time.monotonic() + 3.0,
                )
            _kws_log.debug(
                "Apple KWS cold-start deferred after TTS cancellation: "
                "reason=%s delay=3.0s",
                reason,
            )

    reset_tts_reasoning_state()

    try:
        hud.hide_visual_only()
    except Exception:
        _hud_log.debug(
            "Failed to hide TTS HUD",
            exc_info=True,
        )

    # 没有活动播放时，不存在旧 speak_edge_tts_stream
    # 持有当前 token，因此才可以清除 cancellation 状态。
    if not was_speaking:
        cancel_manager.finish_tts_operation(token)

    return cleared


def _patch_edge_tts_endpoint() -> None:
    """Ensure Edge-TTS synthesis uses the Sec-MS-GEC v2 token specification.

    Aligns websocket synthesis with the canonical service endpoint, ensures
    the v2 digest format is produced, propagates the v2 version prefix across
    consuming module bindings, and provides locale-resilient date parsing for
    clock skew adjustment.
    """
    import email.utils
    from datetime import timezone as dt_timezone

    import edge_tts.communicate
    import edge_tts.constants
    import edge_tts.drm
    import edge_tts.voices

    # Ensure canonical synthesis endpoint and synchronize bindings
    canonical_wss_url = (
        "wss://speech.platform.bing.com/consumer/speech/synthesize/readaloud/edge/v1"
        f"?TrustedClientToken={edge_tts.constants.TRUSTED_CLIENT_TOKEN}"
    )
    edge_tts.constants.WSS_URL = canonical_wss_url
    edge_tts.communicate.WSS_URL = canonical_wss_url  # pyright: ignore[reportPrivateImportUsage, reportAttributeAccessIssue]

    # Propagate v2 version prefix across all modules importing the binding by value
    current_ver = str(getattr(edge_tts.constants, "SEC_MS_GEC_VERSION", ""))
    if not current_ver.startswith("2-"):
        chromium_full = getattr(
            edge_tts.constants, "CHROMIUM_FULL_VERSION", "143.0.3650.75"
        )
        v2_version = f"2-{chromium_full}"
        edge_tts.constants.SEC_MS_GEC_VERSION = v2_version
        edge_tts.communicate.SEC_MS_GEC_VERSION = v2_version  # pyright: ignore[reportPrivateImportUsage, reportAttributeAccessIssue]
        edge_tts.voices.SEC_MS_GEC_VERSION = v2_version  # pyright: ignore[reportPrivateImportUsage, reportAttributeAccessIssue]

    def _safe_parse_rfc2616_date(date: str) -> float | None:
        try:
            parsed = email.utils.parsedate_to_datetime(date)
        except (TypeError, ValueError, IndexError, OverflowError):
            return None
        if parsed.tzinfo is None:
            parsed = parsed.replace(tzinfo=dt_timezone.utc)
        return parsed.timestamp()

    edge_tts.drm.DRM.parse_rfc2616_date = staticmethod(_safe_parse_rfc2616_date)


_patch_edge_tts_endpoint()


def speak_edge_tts_stream(
    text: str,
    voice: str,
    speed: float,
    cancel_event: Optional[threading.Event] = None,
    global_token: Optional[CancellationToken] = None,
) -> LocalPlaybackResult:
    """
    Generate Edge-TTS audio, decode it to float32 PCM through ffmpeg,
    and feed the process-wide persistent audio output queue.

    This function does not create, start, stop, abort, or close a
    PortAudio stream.
    """
    # 模块级诊断去重标志: 在函数内被赋值, 且【在函数前部被读取】(dump_active 初始化读
    # _VE_FIRST_PCM_DUMPED)。Python 要求 global 声明【先于任何读取】出现, 否则
    # SyntaxError(name used prior to global declaration) —— 该错误只在 compile 期暴露,
    # ast.parse 抓不到。故提到函数顶部。
    pass

    if global_token is None:
        global_token = cancel_manager.get_token()

    if not text or not text.strip():
        return make_local_playback_result(
            TTSPlaybackStatus.COMPLETED,
            details={
                "empty_input": True,
            },
        )

    if VE_TTS_LOG_DEBUG:
        log_audio_output_route(
            "before TTS utterance",
            level=logging.DEBUG,
        )

        log_persistent_audio_output_state("before TTS utterance")

    (
        _stream,
        callback_context,
        _signature,
        _sample_rate,
    ) = _get_persistent_output_snapshot()

    if (
        audio_runtime.phase is not AudioRuntimePhase.READY
        or callback_context is None
        or callback_context.stream_epoch != audio_runtime.stream_epoch
        or not is_persistent_audio_output_healthy(
            require_recent_callback=True,
            callback_max_age=(AUDIO_CALLBACK_MAX_AGE),
            expected_context=(callback_context),
        )
    ):
        return make_local_playback_result(
            TTSPlaybackStatus.UNAVAILABLE,
            error_code=("audio_output_unavailable"),
            error=("Persistent audio output is not READY"),
        )

    log_text = text[:50].replace("\n", " ").replace("\r", " ")

    _tts_log.debug(
        "🎵 TTS: %s...",
        log_text,
    )

    utterance_sample_rate = get_current_output_sample_rate()

    _tts_log.debug(
        "TTS PCM format selected: sample_rate=%d output_device=%r",
        utterance_sample_rate,
        _m_ve_core_config.AUDIO_ROUTE_LAST_OUTPUT_NAME,
    )

    generation = _get_audio_generation()
    playback_fence = AudioPlaybackFence()
    stopped = threading.Event()

    def is_cancelled() -> bool:
        return (
            stopped.is_set()
            or global_token.is_cancelled()
            or generation != _get_audio_generation()
            or (cancel_event is not None and cancel_event.is_set())
        )

    state = {
        "visible_chars": 0,
    }

    def typewriter_worker():
        try:
            char_delay = 0.03 / speed if speed > 0 else 0.03

            max_display = min(
                len(text),
                500,
            )

            while (
                not playback_fence.event.is_set()
                and not is_cancelled()
                and state["visible_chars"] < max_display
            ):
                time.sleep(char_delay)

                if is_cancelled():
                    break

                state["visible_chars"] += 1

                streamed_text = text[: state["visible_chars"]]

                hud.show(
                    "speaking",
                    "TTS",
                    streamed_text + " ▌",
                )

        except Exception:
            pass

    tw_thread = threading.Thread(
        target=typewriter_worker,
        daemon=True,
        name="TTSTypewriter",
    )

    tw_thread.start()

    process = None

    # concurrent.futures.Future returned by
    # asyncio.run_coroutine_threadsafe().
    fetch_future: Optional[concurrent.futures.Future] = None

    ffmpeg_cancel_thread = None

    first_audio_received = False

    pcm_items_enqueued = 0
    pcm_frames_enqueued = 0

    playback_start_time = time.monotonic()

    try:
        chunks = chunk_text(
            text,
            MAX_CHUNK_LENGTH,
        )

        try:
            process = _popen_ffmpeg_sync(
                [
                    "-loglevel",
                    "quiet",
                    "-i",
                    "pipe:0",
                    "-f",
                    "f32le",
                    "-ar",
                    str(utterance_sample_rate),
                    "-ac",
                    "1",
                    "pipe:1",
                ],
                stdin=subprocess.PIPE,
                stdout=subprocess.PIPE,
                stderr=subprocess.DEVNULL,
                bufsize=10**6,
            )

            cancel_manager.register_ffmpeg(process)

            def ffmpeg_cancel_watcher():
                while not stopped.wait(timeout=0.05):
                    cancelled = (
                        global_token.is_cancelled()
                        or generation != _get_audio_generation()
                        or (cancel_event is not None and cancel_event.is_set())
                    )

                    if not cancelled:
                        continue

                    _audio_log.debug("🛑 TTS取消，立即终止 ffmpeg")

                    local_process = process

                    try:
                        if local_process is not None and local_process.poll() is None:
                            local_process.kill()

                    except Exception as exc:
                        _tts_log.debug(
                            "Failed to kill cancelled TTS ffmpeg process: %s",
                            exc,
                        )

                    break

            ffmpeg_cancel_thread = threading.Thread(
                target=ffmpeg_cancel_watcher,
                daemon=True,
                name="TTSFfmpegCancelWatcher",
            )

            ffmpeg_cancel_thread.start()

        except FileNotFoundError:
            _tts_log.error("ffmpeg not found")

            return make_local_playback_result(
                TTSPlaybackStatus.FAILED,
                error_code="ffmpeg_not_found",
                error="ffmpeg executable was not found",
            )

        fetch_outcome = TTSFetchOutcome()

        async def fetch_tts():
            write_buffer = bytearray()
            edge_tts_cancelled_marker = object()

            async def wait_for_next_edge_tts_item(
                stream_iterator,
            ):
                """
                Wait for one item from edge-tts while retaining control over:

                1. local/global TTS cancellation;
                2. audio-generation invalidation;
                3. an Edge TTS stream that stops producing events.

                Returning edge_tts_cancelled_marker means cancellation was
                requested. StopAsyncIteration means the stream completed
                normally. TimeoutError means the network stream was idle for
                too long.
                """
                next_item_task = asyncio.create_task(stream_iterator.__anext__())

                loop = asyncio.get_running_loop()
                deadline = loop.time() + EDGE_TTS_STREAM_IDLE_TIMEOUT

                try:
                    while True:
                        if is_cancelled():
                            return edge_tts_cancelled_marker

                        remaining = deadline - loop.time()

                        if remaining <= 0:
                            raise TimeoutError(
                                "Edge-TTS stream produced no event for "
                                f"{EDGE_TTS_STREAM_IDLE_TIMEOUT:.1f}s"
                            )

                        done, _pending = await asyncio.wait(
                            {next_item_task},
                            timeout=min(
                                EDGE_TTS_CANCEL_POLL_INTERVAL,
                                remaining,
                            ),
                        )

                        if next_item_task in done:
                            # May return a stream item, raise StopAsyncIteration,
                            # or propagate an edge-tts/aiohttp exception.
                            return next_item_task.result()

                finally:
                    if not next_item_task.done():
                        next_item_task.cancel()

                        # aiohttp socket reads are normally cancellation-aware.
                        # Gathering here lets cancellation run its cleanup path
                        # instead of leaving a pending task in asyncio.run().
                        await asyncio.gather(
                            next_item_task,
                            return_exceptions=True,
                        )

            try:
                rate_percentage = int(round((speed - 1.0) * 100))

                rate_str = f"{rate_percentage:+d}%"

                for chunk in chunks:
                    if is_cancelled():
                        break

                    communicate = edge_tts.Communicate(
                        chunk,
                        voice=voice,
                        rate=rate_str,
                    )

                    tts_stream = communicate.stream()
                    stream_iterator = tts_stream.__aiter__()

                    try:
                        while True:
                            try:
                                tts_chunk = await wait_for_next_edge_tts_item(
                                    stream_iterator
                                )

                            except StopAsyncIteration:
                                # Edge TTS completed normally.
                                break

                            except TimeoutError as exc:
                                fetch_outcome.publish_failure(
                                    error_code="edge_tts_idle_timeout",
                                    error=str(exc),
                                )
                                return

                            if tts_chunk is edge_tts_cancelled_marker:
                                _tts_log.debug(
                                    "Edge-TTS fetch interrupted by TTS cancellation"
                                )
                                break

                            if is_cancelled():
                                break

                            if not isinstance(tts_chunk, dict):
                                continue
                            if tts_chunk.get("type") != "audio":
                                continue

                            audio_data = tts_chunk.get("data")

                            if not audio_data:
                                continue

                            write_buffer.extend(audio_data)

                            if len(write_buffer) < TTS_FFMPEG_WRITE_BUFFER_BYTES:
                                continue

                            local_stdin = process.stdin

                            if local_stdin is None or local_stdin.closed:
                                fetch_outcome.publish_failure(
                                    error_code=("ffmpeg_stdin_closed"),
                                    error=(
                                        "ffmpeg stdin closed before "
                                        "Edge-TTS streaming completed"
                                    ),
                                )
                                return

                            try:
                                local_stdin.write(write_buffer)

                            except (
                                BrokenPipeError,
                                OSError,
                            ) as exc:
                                fetch_outcome.publish_failure(
                                    error_code=("ffmpeg_stdin_write_failed"),
                                    error=(str(exc) or type(exc).__name__),
                                )
                                return

                            write_buffer.clear()

                    finally:
                        aclose = getattr(
                            stream_iterator,
                            "aclose",
                            None,
                        )

                        if callable(aclose):
                            try:
                                close_result = aclose()
                                if inspect.isawaitable(close_result):
                                    await close_result
                            except Exception as exc:
                                _tts_log.debug(
                                    "Failed to close Edge-TTS stream iterator: %s",
                                    exc,
                                )

                    if is_cancelled():
                        break

                # Flush the final partial batch.
                if write_buffer and not is_cancelled():
                    local_stdin = process.stdin

                    if local_stdin is None or local_stdin.closed:
                        fetch_outcome.publish_failure(
                            error_code=("ffmpeg_stdin_closed"),
                            error=(
                                "ffmpeg stdin closed before "
                                "the final Edge-TTS batch "
                                "could be written"
                            ),
                        )
                        return

                    try:
                        local_stdin.write(write_buffer)

                    except (
                        BrokenPipeError,
                        OSError,
                    ) as exc:
                        fetch_outcome.publish_failure(
                            error_code=("ffmpeg_stdin_flush_failed"),
                            error=(str(exc) or type(exc).__name__),
                        )
                        return

                write_buffer.clear()

            except asyncio.CancelledError:
                fetch_outcome.publish_cancelled()

                _tts_log.debug(
                    "Edge-TTS coroutine received cancellation: generation=%d",
                    generation,
                )

                # Cancellation must remain cancellation.
                # Do not convert it into a successful return.
                raise

            except Exception as exc:
                if not is_cancelled():
                    fetch_outcome.publish_failure(
                        error_code="edge_tts_fetch_failed",
                        error=(str(exc) or type(exc).__name__),
                    )
                return
            else:
                fetch_outcome.publish_completed()

            finally:
                write_buffer.clear()

                # Closing ffmpeg stdin causes ffmpeg to flush remaining decoded
                # PCM and eventually close stdout. If the process has already
                # been killed, all errors here are expected.
                try:
                    local_stdin = process.stdin if process is not None else None

                    if local_stdin is not None and not local_stdin.closed:
                        local_stdin.close()

                except Exception:
                    _tts_log.debug(
                        "Failed to close TTS ffmpeg stdin",
                        exc_info=True,
                    )

        fetch_future = submit_tts_coroutine(
            fetch_tts(),
            generation=generation,
        )

        if fetch_future is None:
            _tts_log.error(
                "Unable to submit Edge-TTS coroutine: generation=%d",
                generation,
            )

            stopped.set()

            if process is not None and process.poll() is None:
                try:
                    process.kill()
                except Exception:
                    pass

            return make_local_playback_result(
                TTSPlaybackStatus.FAILED,
                error_code=("edge_tts_submission_failed"),
                error=("Unable to submit Edge-TTS coroutine"),
            )

        remainder = bytearray()

        # 新增状态变量
        fade_applied = False
        is_prebuffering = True
        eof_reached = False

        # 【诊断】首句 PCM dump: 仅当配置了路径且本进程尚未 dump 过时激活。累积【入队的】
        # audio_np(20ms 淡入后的真实音频), EOF 时写 WAV 一次。dump_active 为局部快照, 避免竞争。
        dump_active = (
            bool(VE_TTS_DUMP_FIRST_PCM) and not _m_ve_core_config._VE_FIRST_PCM_DUMPED
        )
        dump_buf = bytearray() if dump_active else None

        # 🎛️ 预缓冲开关(由 env VE_TTS_PREBUFFER_MS 驱动, 见模块配置区):
        # >0 = 开启预缓冲(先攒 N ms 真实音频再入队, 防网络抖动/欠载导致开头断续) + 20ms 淡入
        #  0 = 关闭预缓冲(追求极限低延迟), 只保留 20ms 淡入防爆音。默认 0, 与旧行为一致。
        ENABLE_PREBUFFER = VE_TTS_PREBUFFER_MS > 0

        # 阈值 = N ms 的 float32 字节数(每样本 4 字节)。关闭时为 0(立即入队)。
        PREBUFFER_THRESHOLD = (
            int(utterance_sample_rate * (VE_TTS_PREBUFFER_MS / 1000.0)) * 4
            if ENABLE_PREBUFFER
            else 0
        )

        if process is None or process.stdout is None:
            raise RuntimeError("ffmpeg subprocess did not expose stdout")

        while True:
            if is_cancelled():
                try:
                    if process is not None and process.poll() is None:
                        process.kill()
                except Exception:
                    pass
                break

            # 1. 安全读取数据，直到触及文件尾 (EOF)
            if not eof_reached:
                try:
                    raw_audio = process.stdout.read(BLOCK_SIZE * 4)
                except Exception as exc:
                    if not is_cancelled():
                        _tts_log.debug(
                            "ffmpeg stdout read ended: %s",
                            exc,
                        )
                    raw_audio = b""

                if not raw_audio:
                    eof_reached = True
                else:
                    remainder.extend(raw_audio)

            # 2. 核心防御：强制预缓冲阶段 (如果 ENABLE_PREBUFFER 为 False，这里会直接跳过)
            if (
                is_prebuffering
                and not eof_reached
                and len(remainder) < PREBUFFER_THRESHOLD
            ):
                continue

            is_prebuffering = False

            valid_len = len(remainder) - len(remainder) % 4

            # 如果剩余数据不足一个浮点数，且已经结束，直接退出
            if valid_len <= 0:
                if eof_reached:
                    break
                continue

            audio_np = np.frombuffer(
                remainder[:valid_len],
                dtype=np.float32,
            ).copy()
            del remainder[:valid_len]

            if len(audio_np) == 0:
                if eof_reached:
                    break
                continue

            # 3. 核心防御：首次包的 20 毫秒波形淡入 (Fade-in)
            # 作用：将突然的高振幅平滑抹齐，彻底根除开头的“啪”声
            if not fade_applied:
                fade_applied = True
                fade_len = min(
                    len(audio_np),
                    int(utterance_sample_rate * 0.02),
                )
                if fade_len > 0:
                    fade_curve = np.linspace(0.0, 1.0, fade_len, dtype=np.float32)
                    audio_np[:fade_len] *= fade_curve

            first_audio_received = True
            producer_enqueue_failed = False

            # 【诊断】累积本次入队的 audio_np(与下方切块入队逐字节一致)。
            # 用 `dump_buf is not None` 而非 `dump_active` 作守卫: 二者逻辑等价(dump_buf 仅在
            # dump_active 时被建为 bytearray, 否则为 None), 但显式 None 检查能让静态类型检查器
            # 收窄 dump_buf 的类型 bytearray|None -> bytearray, 消除 "extend 不是 None 属性" 告警。
            if dump_buf is not None and len(audio_np) > 0:
                dump_buf.extend(audio_np.tobytes())

            # 4. 切块投递至全局队列
            for start in range(
                0,
                len(audio_np),
                BLOCK_SIZE,
            ):
                if is_cancelled():
                    break

                block = audio_np[start : start + BLOCK_SIZE]

                if len(block) == 0:
                    continue

                block = np.asarray(
                    block,
                    dtype=np.float32,
                ).copy()

                queued = _put_global_audio_item(
                    AudioItem(
                        kind=AudioItemKind.AUDIO,
                        playback_epoch=generation,
                        payload=block,
                    ),
                    generation=generation,
                    is_cancelled=is_cancelled,
                )

                if not queued:
                    producer_enqueue_failed = True
                    break

                pcm_items_enqueued += 1
                pcm_frames_enqueued += len(block)

            if producer_enqueue_failed:
                status = (
                    TTSPlaybackStatus.PARTIAL
                    if pcm_items_enqueued > 0
                    else TTSPlaybackStatus.UNAVAILABLE
                )

                return make_local_playback_result(
                    status,
                    error_code=("pcm_queue_enqueue_failed"),
                    error=("Unable to enqueue all PCM blocks"),
                    details={
                        "decoded_audio_received": (first_audio_received),
                        "pcm_items_enqueued": (pcm_items_enqueued),
                        "pcm_frames_enqueued": (pcm_frames_enqueued),
                    },
                )

            # 5. 优雅退出检查
            if eof_reached and len(remainder) < 4:
                break

            if len(remainder) > BLOCK_SIZE * 8:
                _tts_log.warning(
                    "Unexpectedly large PCM remainder: %d bytes",
                    len(remainder),
                )

        # 【诊断】首句 PCM dump: 放在 while 循环【之后】—— 上面有多个 break 出口(EOF 在
        # valid_len<=0 分支就 break、优雅退出 break 等), 挂在单一 break 上会漏。循环结束后
        # 所有正常完成路径都汇聚到这里, 保证首句一定被 dump。仅在本进程首条 utterance 且配置
        # 了路径时执行一次; 累积的 dump_buf 逐字节 = 实际入队(回调会播)的 PCM。
        if dump_active and dump_buf is not None and len(dump_buf) >= 4:
            try:
                import wave

                samples = np.frombuffer(bytes(dump_buf), dtype=np.float32)
                clipped = np.clip(samples, -1.0, 1.0)
                pcm16 = (clipped * 32767.0).astype("<i2")
                with wave.open(VE_TTS_DUMP_FIRST_PCM, "wb") as wf:
                    wf.setnchannels(1)
                    wf.setsampwidth(2)
                    wf.setframerate(int(utterance_sample_rate))
                    wf.writeframes(pcm16.tobytes())
                _m_ve_core_config._VE_FIRST_PCM_DUMPED = True
                _tts_log.debug(
                    "TTS first-utterance PCM dumped: path=%r frames=%d "
                    "sample_rate=%d (open it: head present => BT ramp; "
                    "head missing => upstream data loss)",
                    VE_TTS_DUMP_FIRST_PCM,
                    len(pcm16),
                    int(utterance_sample_rate),
                )
            except Exception as exc:
                _tts_log.warning("TTS first-utterance PCM dump failed: %s", exc)
            finally:
                dump_active = False

        if fetch_future is not None and not is_cancelled():
            try:
                fetch_future.result(timeout=1.0)
            except concurrent.futures.TimeoutError:
                fetch_outcome.publish_failure(
                    error_code=("edge_tts_completion_timeout"),
                    error=("Edge-TTS coroutine did not reach terminal completion"),
                )
            except Exception as exc:
                fetch_outcome.publish_failure(
                    error_code=("edge_tts_fetch_failed"),
                    error=(str(exc) or type(exc).__name__),
                )

        (
            fetch_completed,
            fetch_cancelled,
            fetch_error_code,
            fetch_error,
        ) = fetch_outcome.snapshot()

        if fetch_cancelled or is_cancelled():
            elapsed = time.monotonic() - playback_start_time

            _tts_log.debug(
                "🛑 TTS 已取消 (运行了 %.1fs)",
                elapsed,
            )

            return make_local_playback_result(
                TTSPlaybackStatus.CANCELLED,
                error_code="tts_cancelled",
                error="TTS playback was cancelled",
                details={
                    "decoded_audio_received": (first_audio_received),
                    "pcm_items_enqueued": (pcm_items_enqueued),
                    "pcm_frames_enqueued": (pcm_frames_enqueued),
                },
            )

        if fetch_error_code is not None:
            return make_local_playback_result(
                (
                    TTSPlaybackStatus.PARTIAL
                    if pcm_items_enqueued > 0
                    else TTSPlaybackStatus.FAILED
                ),
                error_code=fetch_error_code,
                error=fetch_error,
                details={
                    "decoded_audio_received": (first_audio_received),
                    "pcm_items_enqueued": (pcm_items_enqueued),
                    "pcm_frames_enqueued": (pcm_frames_enqueued),
                },
            )

        if not fetch_completed:
            return make_local_playback_result(
                (
                    TTSPlaybackStatus.PARTIAL
                    if pcm_items_enqueued > 0
                    else TTSPlaybackStatus.FAILED
                ),
                error_code=("edge_tts_incomplete"),
                error=("Edge-TTS fetch ended without publishing a terminal outcome"),
                details={
                    "decoded_audio_received": (first_audio_received),
                    "pcm_items_enqueued": (pcm_items_enqueued),
                    "pcm_frames_enqueued": (pcm_frames_enqueued),
                },
            )

        queued_end = _put_global_audio_item(
            AudioItem(
                kind=AudioItemKind.END,
                playback_epoch=generation,
                payload=playback_fence,
            ),
            generation=generation,
            is_cancelled=is_cancelled,
        )

        if not queued_end:
            if fetch_cancelled or is_cancelled():
                return make_local_playback_result(
                    TTSPlaybackStatus.CANCELLED,
                    error_code="tts_cancelled",
                    error=(
                        "Playback fence was not queued because playback was cancelled"
                    ),
                )

            return make_local_playback_result(
                (
                    TTSPlaybackStatus.PARTIAL
                    if pcm_items_enqueued > 0
                    else TTSPlaybackStatus.UNAVAILABLE
                ),
                error_code=("audio_fence_enqueue_failed"),
                error=("Unable to enqueue playback fence"),
                details={
                    "pcm_items_enqueued": (pcm_items_enqueued),
                    "pcm_frames_enqueued": (pcm_frames_enqueued),
                },
            )

        fence_deadline = time.monotonic() + LOCAL_PLAYBACK_FENCE_TIMEOUT

        while not playback_fence.event.wait(timeout=0.05):
            if fetch_cancelled or is_cancelled():
                return make_local_playback_result(
                    TTSPlaybackStatus.CANCELLED,
                    error_code="tts_cancelled",
                    error="TTS playback was cancelled",
                    details={
                        "pcm_items_enqueued": (pcm_items_enqueued),
                        "pcm_frames_enqueued": (pcm_frames_enqueued),
                    },
                )

            if time.monotonic() >= fence_deadline:
                TTS_OUTPUT_RECOVERY_REQUIRED.set()

                return make_local_playback_result(
                    (
                        TTSPlaybackStatus.PARTIAL
                        if pcm_items_enqueued > 0
                        else TTSPlaybackStatus.UNAVAILABLE
                    ),
                    error_code="playback_fence_timeout",
                    error=(
                        "Persistent callback did not reach "
                        "the playback fence before timeout"
                    ),
                    details={
                        "timeout_seconds": (LOCAL_PLAYBACK_FENCE_TIMEOUT),
                        "pcm_items_enqueued": (pcm_items_enqueued),
                        "pcm_frames_enqueued": (pcm_frames_enqueued),
                    },
                )

        elapsed = time.monotonic() - playback_start_time

        if fetch_cancelled or is_cancelled():
            _tts_log.debug(
                "🛑 TTS 已取消 (运行了 %.1fs)",
                elapsed,
            )

            return make_local_playback_result(
                TTSPlaybackStatus.CANCELLED,
                error_code="tts_cancelled",
                error="TTS playback was cancelled",
                details={
                    "decoded_audio_received": (first_audio_received),
                    "pcm_items_enqueued": (pcm_items_enqueued),
                    "pcm_frames_enqueued": (pcm_frames_enqueued),
                },
            )

        elif playback_fence.status is not TTSPlaybackStatus.COMPLETED:
            return make_local_playback_result(
                playback_fence.status,
                error_code=("audio_item_discarded"),
                error=(playback_fence.reason or "Playback fence was discarded"),
                details={
                    "pcm_items_enqueued": (pcm_items_enqueued),
                    "pcm_frames_enqueued": (pcm_frames_enqueued),
                },
            )

        elif first_audio_received:
            _tts_log.debug(
                "✅ TTS 完成 (耗时 %.1fs)",
                elapsed,
            )

            return make_local_playback_result(
                TTSPlaybackStatus.COMPLETED,
                details={
                    "pcm_items_enqueued": (pcm_items_enqueued),
                    "pcm_frames_enqueued": (pcm_frames_enqueued),
                },
            )

        else:
            _tts_log.warning("TTS completed without receiving any decoded audio")

            return make_local_playback_result(
                TTSPlaybackStatus.FAILED,
                error_code="no_audio_generated",
                error=("TTS completed without receiving decoded audio"),
            )

    except Exception as exc:
        _tts_log.error(
            "TTS PCM producer error: %s",
            exc,
        )

        return make_local_playback_result(
            (
                TTSPlaybackStatus.PARTIAL
                if pcm_items_enqueued > 0
                else TTSPlaybackStatus.FAILED
            ),
            error_code="tts_pcm_producer_failed",
            error=str(exc) or type(exc).__name__,
            details={
                "decoded_audio_received": (first_audio_received),
                "pcm_items_enqueued": (pcm_items_enqueued),
                "pcm_frames_enqueued": (pcm_frames_enqueued),
            },
        )

    finally:
        # Stop local helper threads first.
        stopped.set()

        # Cancellation is non-blocking. Do not call future.result().
        if fetch_future is not None and not fetch_future.done():
            try:
                fetch_future.cancel()
            except Exception:
                _tts_log.debug(
                    "Failed to cancel Edge-TTS Future during utterance cleanup",
                    exc_info=True,
                )

        # Closing/killing ffmpeg releases:
        # - stdin;
        # - stdout;
        # - any playback thread blocked in stdout.read().
        if process is not None:
            try:
                local_stdin = process.stdin
                if local_stdin is not None and not local_stdin.closed:
                    local_stdin.close()
            except Exception:
                pass

            try:
                if process.poll() is None:
                    process.kill()
            except Exception:
                pass

            try:
                process.wait(timeout=1.0)
            except subprocess.TimeoutExpired:
                _tts_log.warning(
                    "TTS ffmpeg did not exit after kill: pid=%s",
                    process.pid,
                )
            except Exception:
                pass

            try:
                cancel_manager.unregister_ffmpeg(process)
            except Exception:
                pass

        if (
            ffmpeg_cancel_thread is not None
            and ffmpeg_cancel_thread.is_alive()
            and ffmpeg_cancel_thread is not threading.current_thread()
        ):
            ffmpeg_cancel_thread.join(timeout=0.5)

        if (
            tw_thread is not None
            and tw_thread.is_alive()
            and tw_thread is not threading.current_thread()
        ):
            tw_thread.join(timeout=0.5)


def _schedule_tts_hud_hide(delay=1.2):
    pass
    pass

    with _TTS_HUD_HIDE_LOCK:
        _m_ve_core_config._TTS_HUD_HIDE_GENERATION += 1
        generation = _m_ve_core_config._TTS_HUD_HIDE_GENERATION
        previous = _m_ve_core_config._TTS_HUD_HIDE_TIMER
        _m_ve_core_config._TTS_HUD_HIDE_TIMER = None
        if previous is not None:
            previous.cancel()

        def _delayed_hide():
            pass
            with _TTS_HUD_HIDE_LOCK:
                if generation != _m_ve_core_config._TTS_HUD_HIDE_GENERATION:
                    return
                if (
                    threading.current_thread()
                    is not _m_ve_core_config._TTS_HUD_HIDE_TIMER
                ):
                    return

            with CURRENT_CANCEL_LOCK:
                should_hide = (
                    not _m_ve_core_config.IS_SPEAKING
                    and _m_ve_core_config.CURRENT_CANCEL_EVENT is None
                )

            # Recheck ownership immediately before touching the HUD. A new
            # recording may have cancelled this timer after its callback began.
            with _TTS_HUD_HIDE_LOCK:
                if generation != _m_ve_core_config._TTS_HUD_HIDE_GENERATION:
                    return
                if (
                    threading.current_thread()
                    is not _m_ve_core_config._TTS_HUD_HIDE_TIMER
                ):
                    return
                _m_ve_core_config._TTS_HUD_HIDE_TIMER = None

            if should_hide and TTS_TEXT_QUEUE.empty():
                try:
                    hud.hide_visual_only()
                except Exception:
                    pass

        timer = threading.Timer(delay, _delayed_hide)
        timer.daemon = True
        _m_ve_core_config._TTS_HUD_HIDE_TIMER = timer
        timer.start()


def _cancel_tts_hud_hide() -> None:
    """Invalidate and cancel any delayed TTS-owned HUD hide."""
    pass
    pass
    with _TTS_HUD_HIDE_LOCK:
        _m_ve_core_config._TTS_HUD_HIDE_GENERATION += 1
        timer = _m_ve_core_config._TTS_HUD_HIDE_TIMER
        _m_ve_core_config._TTS_HUD_HIDE_TIMER = None
        if timer is not None:
            timer.cancel()


def tts_queue_consumer_worker():
    """
    Sequential TTS queue consumer for the persistent OutputStream
    architecture.

    Responsibilities:
    - Consume text items sequentially.
    - Maintain IS_SPEAKING and CURRENT_CANCEL_EVENT atomically.
    - Call speak_edge_tts_stream(), which produces PCM and waits for
      the persistent callback to process the utterance end marker.
    - Clear pending text and PCM on cancellation.
    - Always release done_results.
    - Call task_done() exactly once for every queue.get().
    """
    pass
    pass

    _tts_log.debug(
        "🚀 TTS 队列消费线程已启动: ident=%s",
        threading.get_ident(),
    )

    def clear_pending_text_items() -> int:
        """
        Clear pending TTS text items.

        For every removed item:
        - release its done_results;
        - call task_done() exactly once.

        If a shutdown marker is encountered, preserve it by putting
        one shutdown marker back into the queue.
        """
        cleared = 0
        shutdown_seen = False

        while True:
            try:
                pending_item = TTS_TEXT_QUEUE.get_nowait()

            except queue.Empty:
                break

            try:
                if pending_item == "__SHUTDOWN__":
                    shutdown_seen = True

                elif isinstance(
                    pending_item,
                    dict,
                ):
                    complete_tts_results(
                        pending_item.get(
                            "done_results",
                            [],
                        ),
                        success=False,
                        cancelled=True,
                        status=(TTSPlaybackStatus.CANCELLED.value),
                        error_code=("tts_removed_from_pending_queue"),
                        error=("TTS item was removed from the pending playback queue"),
                    )

                    cleared += 1

                else:
                    cleared += 1

            finally:
                try:
                    TTS_TEXT_QUEUE.task_done()
                except ValueError:
                    pass

        if shutdown_seen:
            try:
                TTS_TEXT_QUEUE.put_nowait("__SHUTDOWN__")

            except queue.Full:
                _tts_log.warning("无法恢复 TTS shutdown marker")

        return cleared

    while True:
        item = TTS_TEXT_QUEUE.get()

        #
        # Every normal queue item gets its own done_results collection.
        #
        done_results = []
        prequeue_partial = None

        cancel_event = None
        operation_token = None

        item_success = False
        item_cancelled = False

        item_status = TTSPlaybackStatus.FAILED.value
        item_error_code = None
        item_error = None
        item_details = {}

        try:
            #
            # Shutdown marker.
            #
            if item == "__SHUTDOWN__":
                _tts_log.debug("TTS consumer received shutdown marker")
                break

            #
            # Silent audio-recovery marker. Voice chat KWS injects this after a
            # CoreAudio route change (e.g. Bluetooth connect/disconnect) left
            # AUDIO_ROUTE_CHANGE_PENDING set with no TTS flowing to clear it.
            # Runs ONE owner-thread recovery pass here (this IS the owner thread,
            # so ensure_tts_output_ready's owner guard is satisfied) to clear
            # PENDING / refresh output, playing NO audio. Releases any sync
            # waiter via done_results, then continue -> finally -> task_done().
            #
            if isinstance(item, dict) and item.get("__ve_audio_recovery__"):
                done_results = item.get("done_results", []) or []
                marker_route_pending = AUDIO_ROUTE_CHANGE_PENDING.is_set()
                cold_started = bool(item.get("cold_started"))
                try:
                    # 冷启动短路: 本标记由一次【冷启动 consumer】的 nudge 触发(见
                    # _nudge_audio_recovery)。冷启动已在稳定后的【当前路由】上建好健康流, 此时
                    # 再 recreate 只会白建第二条流 = "关耳机刷新 2 次"。故严格在【冷启动 + 输出确
                    # 已健康(READY + 近期回调)】时, 只在 owner 线程清 PENDING、跳过 recreate。
                    # 【不触碰"已运行时 recovery"路径】: 已运行的 consumer 其输出流可能仍绑在旧设备
                    # 上(输出切换场景), 必须走下面的 recreate 切到新路由; 那条路 cold_started=False,
                    # 本分支不会命中, 行为与改动前逐字一致。
                    if (
                        cold_started
                        and audio_runtime.phase is AudioRuntimePhase.READY
                        and is_persistent_audio_output_healthy(
                            require_recent_callback=True,
                            callback_max_age=(AUDIO_CALLBACK_MAX_AGE),
                        )
                    ):
                        with AUDIO_ROUTE_CHANGE_LOCK:
                            AUDIO_ROUTE_CHANGE_PENDING.clear()
                            TTS_OUTPUT_RECOVERY_REQUIRED.clear()
                        _audio_log.debug(
                            "Silent audio-recovery marker: consumer cold-started with a "
                            "fresh healthy output on the current route; cleared PENDING "
                            "without a redundant recreate (route_pending=%s)",
                            marker_route_pending,
                        )
                        item_success = True
                        item_status = TTSPlaybackStatus.COMPLETED.value
                    elif (
                        marker_route_pending
                        or TTS_OUTPUT_RECOVERY_REQUIRED.is_set()
                        or audio_runtime.phase is not AudioRuntimePhase.READY
                        or not is_persistent_audio_output_healthy(
                            require_recent_callback=True,
                            callback_max_age=(AUDIO_CALLBACK_MAX_AGE),
                        )
                    ):
                        # 是否强制 PortAudio 刷新(重手术: terminate/reinit), 判据 = CoreAudio
                        # 当前默认输入 id 与"上次已为它刷新过的 id"是否不同:
                        #  - 新输入设备接入(蓝牙刚连, 输入 id 从 built-in/None -> 165): id 变了
                        #    -> 强制刷新, 让新麦进 PortAudio 设备表(连接场景修复)。
                        #  - A2DP<->HFP profile 抖动(翻的是*输出*profile, *输入*
                        #    id 不变): id 相同 -> 不强制, 走普通 recreate 恢复; 绝不重复
                        #    terminate/reinit, 否则扰动拓扑再触发 route change, 与 KWS 反复
                        #    对撞 = "TTS 播放后 KWS 停止监听"。
                        # 为何不用 check_audio_input_device: 内置麦恒可用 -> 恒 True,
                        # 区分不了 "麦已进表"与"没进表但内置麦兜底"。
                        pass
                        cur_input_id = (
                            _m_ve_core_config._AUDIO_DEFAULT_INPUT_ID
                        )  # 忠实镜像: 断开即 None
                        force_refresh = (
                            bool(marker_route_pending)
                            and cur_input_id is not None  # 无麦不强刷(断开路径)
                            and cur_input_id
                            != _m_ve_core_config._VE_LAST_REFRESHED_INPUT_ID
                        )
                        _tts_log.debug(
                            "TTS consumer: silent audio recovery "
                            "(route_pending=%s input_id=%r last_refreshed=%r "
                            "force_refresh=%s)",
                            marker_route_pending,
                            cur_input_id,
                            _m_ve_core_config._VE_LAST_REFRESHED_INPUT_ID,
                            force_refresh,
                        )
                        recovered = ensure_tts_output_ready(
                            "voice chat silent audio-recovery marker",
                            route_change_detected=marker_route_pending,
                            force_portaudio_refresh=force_refresh,
                        )
                        if force_refresh and recovered:
                            # 只在刷新真正成功时记录已为该输入设备刷新过, 避免同一设备的
                            # 后续 profile 抖动再次强制刷新(打断 KWS)。新设备接入(id 再变)
                            # 才会再刷。
                            # 关键: 若本次恢复失败(蓝牙未连稳 / probation 不过等)就落盘标记,
                            # 之后同一 input id 的 nudge 会算出 force_refresh=False -> 只走
                            # recreate 阶梯(仅恢复输出, 不刷设备表)-> 新麦永不进 PortAudio
                            # 表, KWS 卡死直到 input id 变化(本机 Mac mini 无内置麦兜底)。
                            _m_ve_core_config._VE_LAST_REFRESHED_INPUT_ID = cur_input_id
                        item_success = bool(recovered)
                        item_status = (
                            TTSPlaybackStatus.COMPLETED.value
                            if recovered
                            else TTSPlaybackStatus.UNAVAILABLE.value
                        )
                    else:
                        _audio_log.debug(
                            "Silent audio-recovery marker: output already healthy"
                        )
                        item_success = True
                        item_status = TTSPlaybackStatus.COMPLETED.value
                except Exception:
                    _audio_log.debug(
                        "Silent audio-recovery marker failed",
                        exc_info=True,
                    )
                continue

            #
            # Capture done_results before parsing the rest of the item.
            # This ensures synchronous callers are released even if
            # parsing or playback later raises an exception.
            #
            if isinstance(item, dict):
                done_results = item.get(
                    "done_results",
                    [],
                )

                prequeue_partial = item.get("prequeue_partial")

                if not isinstance(
                    prequeue_partial,
                    dict,
                ):
                    prequeue_partial = None

            #
            # Handle a cancellation request that existed before the
            # current queue item started.
            #
            if cancel_manager.is_cancel_requested():
                item_cancelled = True

                item_error = (
                    "TTS item skipped because a cancellation request was pending"
                )
                item_status = TTSPlaybackStatus.CANCELLED.value
                item_error_code = "tts_cancelled_before_start"
                item_details = {
                    "audio": audio_runtime.snapshot(),
                }

                _tts_log.debug("🛑 检测到预先存在的取消请求，跳过当前项目并清空队列")

                try:
                    cancel_manager.consume_cancel()
                except Exception as exc:
                    _app_log.debug(
                        "consume_cancel failed: %s",
                        exc,
                    )

                #
                # This is a global cancel-all path, so abort the
                # current logical TTS response instead of flushing it.
                #
                cleared_merged = abort_tts_response()

                cleared_text = clear_pending_text_items()

                try:
                    cleared_pcm = clear_global_audio_queue(
                        "double ESC cancelled playback",
                        fence_status=(TTSPlaybackStatus.CANCELLED),
                    )
                except Exception as exc:
                    _app_log.debug(
                        "Failed to clear global PCM queue: %s",
                        exc,
                    )
                    cleared_pcm = 0

                _tts_log.debug(
                    "取消时清空 merge=%d text=%d PCM=%d",
                    cleared_merged,
                    cleared_text,
                    cleared_pcm,
                )

                with CURRENT_CANCEL_LOCK:
                    if _m_ve_core_config.CURRENT_CANCEL_EVENT is not None:
                        _m_ve_core_config.CURRENT_CANCEL_EVENT.set()

                    _m_ve_core_config.CURRENT_CANCEL_EVENT = None
                    _m_ve_core_config.IS_SPEAKING = False

                try:
                    hud.hide_visual_only()
                except Exception:
                    pass

                #
                # finally below will release this item's done_results
                # and call task_done().
                #
                continue

            #
            # Parse the current queue item.
            #
            if isinstance(item, dict):
                text = str(item.get("text") or "")

                voice = resolve_voice(
                    item.get(
                        "voice",
                        "zh",
                    )
                )

                speed = parse_tts_speed(
                    item.get(
                        "speed",
                        1.0,
                    )
                )

            else:
                text = str(item or "")

                voice = resolve_voice("zh")

                speed = 1.0

            if not text.strip():
                item_success = True
                item_cancelled = False
                item_status = TTSPlaybackStatus.COMPLETED.value
                item_error_code = None
                item_error = None
                item_details = {
                    "empty_input": True,
                    "audio": audio_runtime.snapshot(),
                }

                _tts_log.debug("Skipping empty TTS queue item")
                continue

            cancel_event = threading.Event()

            operation_token = cancel_manager.start_tts_operation()

            #
            # These two variables describe the same playback state.
            # Always update them under the same lock.
            #
            with CURRENT_CANCEL_LOCK:
                if (
                    _m_ve_core_config.CURRENT_CANCEL_EVENT is not None
                    and not _m_ve_core_config.CURRENT_CANCEL_EVENT.is_set()
                ):
                    _m_ve_core_config.CURRENT_CANCEL_EVENT.set()

                _m_ve_core_config.CURRENT_CANCEL_EVENT = cancel_event

                _m_ve_core_config.IS_SPEAKING = True

            log_text = text[:50].replace("\n", " ").replace("\r", " ")

            _tts_log.debug(
                "🗣️ 播放: %s...",
                log_text,
            )

            try:
                hud.show(
                    "speaking",
                    "TTS",
                    text,
                )
            except Exception as exc:
                _hud_log.debug(
                    "Unable to show TTS HUD: %s",
                    exc,
                )

            runtime_phase = audio_runtime.phase

            route_change_pending = AUDIO_ROUTE_CHANGE_PENDING.is_set()

            legacy_recovery_marked = TTS_OUTPUT_RECOVERY_REQUIRED.is_set()

            output_healthy = is_persistent_audio_output_healthy(
                require_recent_callback=True,
                callback_max_age=(AUDIO_CALLBACK_MAX_AGE),
            )

            needs_recovery = (
                route_change_pending
                or legacy_recovery_marked
                or runtime_phase is not AudioRuntimePhase.READY
                or not output_healthy
            )

            if needs_recovery:
                if route_change_pending:
                    recovery_reason = (
                        "native CoreAudio route change: "
                        f"{_m_ve_core_config.AUDIO_ROUTE_LAST_OUTPUT_NAME!r}"
                    )
                elif not output_healthy:
                    recovery_reason = "persistent output callback is unhealthy"
                else:
                    recovery_reason = (
                        f"audio runtime requested recovery: phase={runtime_phase.value}"
                    )

                recovered = ensure_tts_output_ready(
                    recovery_reason,
                    route_change_detected=(route_change_pending),
                )

                if not recovered:
                    snapshot = audio_runtime.snapshot()

                    item_status = TTSPlaybackStatus.UNAVAILABLE.value
                    item_error_code = "audio_output_unavailable"
                    item_error = (
                        "TTS output is currently unavailable; "
                        f"phase={snapshot['phase']}; "
                        "retry_after="
                        f"{snapshot['retry_after_seconds']:.3f}s"
                    )
                    item_details = {
                        "audio": snapshot,
                    }

                    # Let finally publish this item outcome.
                    continue

                _tts_log.debug(
                    "TTS output readiness confirmed: target_output=%r",
                    _m_ve_core_config.AUDIO_ROUTE_LAST_OUTPUT_NAME,
                )

            # log_persistent_audio_output_state(
            #     "before TTS utterance"
            # )

            #
            # Persistent OutputStream architecture:
            #
            # This call produces PCM and waits until the persistent
            # callback reaches the utterance end marker.
            #
            playback_result = speak_edge_tts_stream(
                text,
                voice,
                speed,
                cancel_event=cancel_event,
                global_token=operation_token,
            )

            item_success = playback_result.success
            item_cancelled = playback_result.cancelled
            item_status = playback_result.status.value
            item_error_code = playback_result.error_code
            item_error = playback_result.error
            item_details = dict(playback_result.details)

            # One or more earlier merge chunks may have failed to
            # enter TTS_TEXT_QUEUE. The final chunk still owns the
            # synchronous done_results, so wait until this final
            # playback has actually reached a terminal result before
            # publishing the group-level PARTIAL outcome.
            #
            # Only downgrade a clean COMPLETED result. A real
            # CANCELLED / FAILED / UNAVAILABLE / PARTIAL result from
            # playback is stronger and must remain authoritative.
            if (
                prequeue_partial is not None
                and playback_result.status is TTSPlaybackStatus.COMPLETED
            ):
                item_success = False
                item_cancelled = False
                item_status = TTSPlaybackStatus.PARTIAL.value

                item_error_code = prequeue_partial.get("error_code") or (
                    "tts_intermediate_chunk_dropped"
                )

                item_error = prequeue_partial.get("error") or (
                    "One or more intermediate TTS chunks were dropped"
                )

                item_details.update(
                    {
                        "prequeue_partial": True,
                        "dropped_chunks": int(
                            prequeue_partial.get(
                                "dropped_chunks",
                                0,
                            )
                            or 0
                        ),
                        "enqueued_chunks": int(
                            prequeue_partial.get(
                                "enqueued_chunks",
                                0,
                            )
                            or 0
                        ),
                    }
                )

            if playback_result.cancelled:
                _tts_log.debug(
                    "TTS playback was cancelled; clearing remaining response"
                )

                try:
                    cancel_manager.consume_cancel()
                except Exception as exc:
                    _app_log.debug(
                        "consume_cancel failed: %s",
                        exc,
                    )

                cleared_merged = abort_tts_response()
                cleared_text = clear_pending_text_items()

                try:
                    cleared_pcm = clear_global_audio_queue(
                        "TTS playback cancelled",
                        fence_status=(TTSPlaybackStatus.CANCELLED),
                    )
                except Exception as exc:
                    _app_log.debug(
                        "Failed to clear cancelled PCM: %s",
                        exc,
                    )
                    cleared_pcm = 0

                _tts_log.debug(
                    "Cancellation cleared merge=%d text=%d PCM=%d",
                    cleared_merged,
                    cleared_text,
                    cleared_pcm,
                )

            elif playback_result.status in {
                TTSPlaybackStatus.PARTIAL,
                TTSPlaybackStatus.FAILED,
                TTSPlaybackStatus.UNAVAILABLE,
            }:
                _tts_log.warning(
                    "TTS playback did not complete: status=%s code=%s error=%r",
                    playback_result.status.value,
                    playback_result.error_code,
                    playback_result.error,
                )

                try:
                    clear_global_audio_queue(
                        ("TTS operation ended without clean completion"),
                        fence_status=(
                            playback_result.status
                            if playback_result.status
                            in {
                                TTSPlaybackStatus.PARTIAL,
                                TTSPlaybackStatus.UNAVAILABLE,
                            }
                            else TTSPlaybackStatus.FAILED
                        ),
                    )
                except Exception:
                    _tts_log.debug(
                        "Failed to clear PCM after non-clean TTS outcome",
                        exc_info=True,
                    )

            #
            # If another utterance is already queued, keep the logical
            # speaking state active between consecutive items.
            #
            queue_is_empty = TTS_TEXT_QUEUE.empty()

            with CURRENT_CANCEL_LOCK:
                if _m_ve_core_config.CURRENT_CANCEL_EVENT is cancel_event:
                    _m_ve_core_config.CURRENT_CANCEL_EVENT = None

                _m_ve_core_config.IS_SPEAKING = not queue_is_empty

            if queue_is_empty:
                # 播放全部结束(队列空 -> IS_SPEAKING 落 False): 一并清 KWS 抢占信号, 让 apple
                # KWS 恢复监听。与 IS_SPEAKING 生命周期对齐: 抢占覆盖"请求->首次 IS_SPEAKING"空窗,
                # 播放期由 IS_SPEAKING 让麦, 播放结束两者同落 -> 无 KWS 抢回 HFP 的空窗。clear 幂等,
                # 开关关时 preempt 从未置位, 此处无副作用。
                _TTS_PREEMPT_KWS.clear()
                _schedule_tts_hud_hide(1.2)

        except Exception as exc:
            item_success = False

            item_error = str(exc) or type(exc).__name__
            item_status = TTSPlaybackStatus.FAILED.value
            item_error_code = "tts_consumer_item_failed"
            item_details = {
                "audio": audio_runtime.snapshot(),
            }

            _tts_log.exception(
                "TTS consumer item failed: %s",
                exc,
            )

            #
            # Invalidate any partial PCM belonging to the failed item.
            #
            try:
                clear_global_audio_queue(
                    "TTS consumer item raised an exception",
                    fence_status=(TTSPlaybackStatus.FAILED),
                )
            except Exception:
                pass

            with CURRENT_CANCEL_LOCK:
                if (
                    cancel_event is not None
                    and _m_ve_core_config.CURRENT_CANCEL_EVENT is cancel_event
                ):
                    _m_ve_core_config.CURRENT_CANCEL_EVENT = None

                _m_ve_core_config.IS_SPEAKING = False

            try:
                hud.hide_visual_only()
            except Exception:
                pass

        finally:
            #
            # Always release synchronous callers, regardless of
            # success, cancellation, failure, or shutdown.
            #
            try:
                complete_tts_results(
                    done_results,
                    success=item_success,
                    cancelled=item_cancelled,
                    status=item_status,
                    error_code=item_error_code,
                    error=item_error,
                    details=item_details,
                )

                if operation_token is not None:
                    try:
                        cancel_manager.finish_tts_operation(operation_token)
                    except Exception as exc:
                        _app_log.exception(
                            "finish_tts_operation failed: %s",
                            exc,
                        )

            finally:
                #
                # Every queue.get() in this worker has exactly one matching
                # task_done().
                #
                try:
                    TTS_TEXT_QUEUE.task_done()
                except ValueError:
                    _tts_log.warning("TTS queue task_done called too many times")

    #
    # Consumer termination cleanup.
    #
    with CURRENT_CANCEL_LOCK:
        if _m_ve_core_config.CURRENT_CANCEL_EVENT is not None:
            _m_ve_core_config.CURRENT_CANCEL_EVENT.set()

        _m_ve_core_config.CURRENT_CANCEL_EVENT = None
        _m_ve_core_config.IS_SPEAKING = False

    try:
        hud.hide_visual_only()
    except Exception:
        pass

    _tts_log.debug("TTS 队列消费线程已停止")


def speak_local_sync_and_wait(
    text: str,
    voice: str = "zh",
    speed: float = 1.0,
) -> bool:
    result = speak_local_sync_and_wait_result(
        text,
        voice,
        speed,
    )

    if not result.success:
        _tts_log.warning(
            "TTS playback failed: status=%s code=%s cancelled=%s error=%r text=%s...",
            result.status,
            result.error_code,
            result.cancelled,
            result.error,
            text[:50],
        )

    return result.success


def _ensure_tts_consumer_started() -> bool:
    """幂等启动 TTS consumer；返回本次调用是否执行了冷启动。"""
    thread = _m_ve_core_config.TTS_CONSUMER_THREAD
    if thread is not None and thread.is_alive():
        return False
    start_tts_consumer_worker()
    thread = _m_ve_core_config.TTS_CONSUMER_THREAD
    if thread is None or not thread.is_alive():
        raise RuntimeError("TTS consumer did not start")
    return True


def _prime_tts_output(*, route_sequence: int, allow_route_retry: bool = True) -> bool:
    """发送可牺牲的非语音载荷并等待 callback 消费，之后才允许真实首句入队。"""
    if VE_TTS_OUTPUT_PRIME_MS <= 0 or VE_TTS_OUTPUT_PRIME_AMPLITUDE <= 0:
        return True
    sample_rate = get_current_output_sample_rate()
    frame_count = max(1, int(sample_rate * VE_TTS_OUTPUT_PRIME_MS / 1000.0))
    t = np.arange(frame_count, dtype=np.float32) / np.float32(sample_rate)
    # 双音比直流/全零更可靠地唤醒蓝牙功放；两端 25ms 包络避免 click。
    pcm = (
        np.sin(2.0 * np.pi * 220.0 * t) + 0.5 * np.sin(2.0 * np.pi * 330.0 * t)
    ).astype(np.float32)
    pcm *= np.float32(VE_TTS_OUTPUT_PRIME_AMPLITUDE / 1.5)
    fade_frames = min(frame_count // 2, max(1, int(sample_rate * 0.025)))
    envelope = np.ones(frame_count, dtype=np.float32)
    ramp = np.linspace(0.0, 1.0, fade_frames, endpoint=False, dtype=np.float32)
    envelope[:fade_frames] = ramp
    envelope[-fade_frames:] = ramp[::-1]
    pcm *= envelope

    generation = _get_audio_generation()
    fence = AudioPlaybackFence()

    def cancelled() -> bool:
        return SERVER_SHUTTING_DOWN.is_set()

    if not _put_global_audio_item(
        AudioItem(AudioItemKind.AUDIO, generation, pcm),
        generation=generation,
        is_cancelled=cancelled,
    ):
        return False
    if not _put_global_audio_item(
        AudioItem(AudioItemKind.END, generation, fence),
        generation=generation,
        is_cancelled=cancelled,
    ):
        return False
    if not fence.event.wait(VE_TTS_OUTPUT_PRIME_TIMEOUT):
        _tts_log.warning("TTS output prime timed out before callback fence")
        # 使超时 prime 的 queued/callback remainder 全部因 epoch 失效，不能晚到真实首句前。
        cleared = clear_global_audio_queue(
            "TTS output prime timed out",
            fence_status=TTSPlaybackStatus.FAILED,
        )
        _tts_log.warning(
            "TTS output prime timeout invalidated generation=%d cleared_items=%d",
            generation,
            cleared,
        )
        TTS_OUTPUT_RECOVERY_REQUIRED.set()
        return False
    with AUDIO_ROUTE_CHANGE_LOCK:
        route_unchanged = (
            _m_ve_core_config.AUDIO_ROUTE_CHANGE_SEQUENCE == route_sequence
        )
    ready = fence.status is TTSPlaybackStatus.COMPLETED and route_unchanged
    if ready:
        return True
    _tts_log.warning(
        "TTS output prime invalidated: status=%s route_unchanged=%s",
        fence.status.value,
        route_unchanged,
    )
    TTS_OUTPUT_RECOVERY_REQUIRED.set()
    if (
        allow_route_retry
        and fence.status is TTSPlaybackStatus.COMPLETED
        and not route_unchanged
        and not SERVER_SHUTTING_DOWN.is_set()
    ):
        wait_for_audio_route_stability(
            timeout=_m_ve_core_config.VE_VOICE_CHAT_ROUTE_SETTLE_TIMEOUT
        )
        with AUDIO_ROUTE_CHANGE_LOCK:
            retry_route_sequence = _m_ve_core_config.AUDIO_ROUTE_CHANGE_SEQUENCE
        _tts_log.warning(
            "TTS output route changed during prime; retrying once on route_sequence=%d",
            retry_route_sequence,
        )
        return _prime_tts_output(
            route_sequence=retry_route_sequence,
            allow_route_retry=False,
        )
    if not route_unchanged:
        _tts_log.warning(
            "TTS output prime route remained unstable after retry; first speech may be attenuated"
        )
    return False


def _prepare_tts_output(*, preempt_kws: bool) -> bool:
    """唯一的 TTS 冷启动入口：让麦 -> 路由稳定 -> 建流 -> 非语音 prime -> READY。"""
    should_preempt = (
        preempt_kws
        and _m_ve_core_config.VE_TTS_KWS_PREEMPT_PREWARM
        and _m_ve_core_config.VE_VOICE_CHAT_ENABLED
    )
    with _TTS_OUTPUT_PREPARE_LOCK:
        committed = False
        thread = _m_ve_core_config.TTS_CONSUMER_THREAD
        if thread is not None and thread.is_alive():
            # 已有 consumer 代表输出链路已就绪；不得撤销上游持有的 KWS preempt lease。
            committed = True
            return True
        if should_preempt:
            _TTS_PREEMPT_KWS.set()
            _kws_log.debug("TTS prepare: requesting apple KWS to yield microphone")
        try:
            wait_for_audio_route_stability(
                timeout=_m_ve_core_config.VE_VOICE_CHAT_ROUTE_SETTLE_TIMEOUT
            )
            with AUDIO_ROUTE_CHANGE_LOCK:
                route_sequence = _m_ve_core_config.AUDIO_ROUTE_CHANGE_SEQUENCE
            cold_started = _ensure_tts_consumer_started()
            if not cold_started:
                # 可能由并发调用完成启动；语义仍是“已就绪”，保留 preempt lease。
                committed = True
                return True
            ready = _prime_tts_output(route_sequence=route_sequence)
            if ready:
                with AUDIO_ROUTE_CHANGE_LOCK:
                    if _m_ve_core_config.AUDIO_ROUTE_CHANGE_SEQUENCE == route_sequence:
                        AUDIO_ROUTE_CHANGE_PENDING.clear()
                        TTS_OUTPUT_RECOVERY_REQUIRED.clear()
                committed = True
                _tts_log.debug(
                    "TTS prepare committed: route_sequence=%d prime_ms=%.0f",
                    route_sequence,
                    VE_TTS_OUTPUT_PRIME_MS,
                )
            return ready
        except Exception:
            _tts_log.exception("TTS output preparation failed")
            TTS_OUTPUT_RECOVERY_REQUIRED.set()
            return False
        finally:
            # 成功后由 consumer 在整批 TTS 播完时清除，覆盖返回到 IS_SPEAKING 置位的空窗。
            # 仅失败时立即释放，避免 KWS 永久让麦。
            if should_preempt and not committed:
                _TTS_PREEMPT_KWS.clear()


def _prewarm_output_via_kws_preempt():
    """兼容旧调用点；实际工作统一交给 _prepare_tts_output。"""
    _prepare_tts_output(preempt_kws=True)


def speak_local_async(text: str, voice: str = "zh", speed: float = 1.0):
    """异步推入 TTS 合并缓冲区"""
    if not text or not text.strip():
        return

    # 唯一准备入口同步完成 KWS 让麦、route settle、建流和 callback-confirmed prime。
    # 即使准备失败仍入队，consumer/recovery 会保留既有降级路径。
    _prepare_tts_output(preempt_kws=True)
    tts_merge_buffer.add(text, voice, speed)


def speak_local_sync_and_wait_result(
    text: str,
    voice: str = "zh",
    speed: float = 1.0,
) -> TTSCompletionResult:
    if not text or not text.strip():
        result = TTSCompletionResult()

        complete_tts_results(
            result,
            success=True,
            status=(TTSPlaybackStatus.COMPLETED.value),
            details={
                "empty_input": True,
            },
        )
        return result

    # 懒启动 TTS consumer(幂等, 已运行则零开销返回)。同步等待路径必须先有
    # consumer 消费队列, 否则 done_result.event 永远等不到完成回调而超时。
    _ensure_tts_consumer_started()

    tts_merge_buffer.flush_immediate()

    done_result = TTSCompletionResult()

    item = {
        "text": text,
        "voice": voice,
        "speed": parse_tts_speed(speed),
        "done_results": [done_result],
    }

    try:
        TTS_TEXT_QUEUE.put(
            item,
            timeout=5.0,
        )
    except queue.Full:
        complete_tts_results(
            done_result,
            success=False,
            status=(TTSPlaybackStatus.UNAVAILABLE.value),
            error_code="tts_text_queue_full",
            error=("TTS text queue is full"),
            details={
                "audio": audio_runtime.snapshot(),
            },
        )
        return done_result

    # This timeout must be longer than the internal playback fence
    # timeout so the producer/consumer can publish the real cause first.
    wait_timeout = LOCAL_PLAYBACK_FENCE_TIMEOUT + 15.0

    completed = done_result.event.wait(timeout=wait_timeout)

    if not completed:
        complete_tts_results(
            done_result,
            success=False,
            status=(TTSPlaybackStatus.UNAVAILABLE.value),
            error_code="tts_sync_wait_timeout",
            error=(
                "Synchronous TTS waiter timed out "
                "before the consumer published a result"
            ),
            details={
                "wait_timeout_seconds": wait_timeout,
                "audio": audio_runtime.snapshot(),
            },
        )

    return done_result


def start_tts_consumer_worker():
    """
    Start the serial TTS consumer independently from current output
    availability.

    A candidate OutputStream is READY only after full probation.
    Startup failure enters DEGRADED but must not kill the consumer.
    """
    if SERVER_SHUTTING_DOWN.is_set():
        _tts_log.debug(
            "TTS consumer startup was abandoned because service shutdown has started"
        )
        return

    pass

    with TTS_CONSUMER_LOCK:
        if (
            _m_ve_core_config.TTS_CONSUMER_THREAD is not None
            and _m_ve_core_config.TTS_CONSUMER_THREAD.is_alive()
        ):
            _tts_log.debug(
                "TTS consumer already running: thread=%s",
                _m_ve_core_config.TTS_CONSUMER_THREAD.name,
            )
            return

        if SERVER_SHUTTING_DOWN.is_set():
            _tts_log.warning("Refusing to start TTS consumer during shutdown")
            return

        if audio_runtime.phase is AudioRuntimePhase.STOPPED:
            audio_runtime.transition(
                AudioRuntimePhase.STARTING,
                "TTS service startup",
            )

        output_ready = False
        candidate_created = False
        probation_ok = False
        probation_error = None

        try:
            candidate_created = start_persistent_audio_output()
        except Exception as exc:
            _tts_log.exception(
                "Unexpected error while creating startup output candidate: %s",
                exc,
            )

        if candidate_created:
            (
                _stream,
                context,
                _signature,
                _sample_rate,
            ) = _get_persistent_output_snapshot()

            if context is None:
                probation_error = "startup candidate context missing"
            else:
                try:
                    audio_runtime.transition(
                        AudioRuntimePhase.PROBATION,
                        "startup candidate created",
                    )

                    (
                        probation_ok,
                        probation_error,
                    ) = wait_for_audio_output_probation(context)
                except Exception as exc:
                    probation_ok = False
                    probation_error = str(exc) or type(exc).__name__
                    _tts_log.exception("Startup audio probation raised")

                if probation_ok:
                    if SERVER_SHUTTING_DOWN.is_set():
                        probation_error = "server is shutting down"
                    else:
                        probation_committed = audio_runtime.probation_succeeded(
                            ("startup persistent output passed probation")
                        )

                        if probation_committed:
                            output_ready = True
                        else:
                            probation_error = (
                                "startup probation completed while "
                                "audio runtime was shutting down"
                            )

                            _tts_log.debug(
                                "Startup audio probation result was "
                                "not committed because shutdown "
                                "had already started"
                            )

        if not output_ready:
            startup_candidate_closed = False

            try:
                startup_candidate_closed = stop_persistent_audio_output(
                    reason=("startup output was not accepted"),
                    fence_status=(TTSPlaybackStatus.UNAVAILABLE),
                )
            except Exception as exc:
                probation_error = probation_error or (
                    f"startup candidate close raised: {exc}"
                )

                _tts_log.exception("Failed to close unaccepted startup output")

            if not startup_candidate_closed:
                closure_error = "startup candidate terminal closure was not confirmed"

                probation_error = (
                    f"{probation_error}; {closure_error}"
                    if probation_error
                    else closure_error
                )

                _tts_log.error(
                    "Startup audio candidate did not "
                    "reach confirmed terminal closure; "
                    "automatic stream recreation must "
                    "not assume the old stream is gone"
                )

            # Count startup as one complete failed attempt.
            if audio_runtime.phase in {
                AudioRuntimePhase.STARTING,
                AudioRuntimePhase.PROBATION,
                AudioRuntimePhase.RECOVERING,
            }:
                audio_runtime.recovery_failed(
                    probation_error or ("persistent output unavailable at startup")
                )

            TTS_OUTPUT_RECOVERY_REQUIRED.set()

            _tts_log.warning(
                "Persistent output is unavailable "
                "at startup; consumer will still "
                "start and retry before an utterance: "
                "phase=%s reason=%r "
                "candidate_closed=%s",
                audio_runtime.phase.value,
                probation_error,
                startup_candidate_closed,
            )

        if SERVER_SHUTTING_DOWN.is_set():
            _tts_log.debug(
                "TTS consumer thread creation was "
                "abandoned because service shutdown "
                "started during audio initialization"
            )
            return

        _m_ve_core_config.TTS_CONSUMER_THREAD = threading.Thread(
            target=tts_queue_consumer_worker,
            daemon=True,
            name="TTSQueueConsumer",
        )
        _m_ve_core_config.TTS_CONSUMER_THREAD.start()

        _tts_log.debug(
            "TTS consumer started: ident=%s "
            "output_ready=%s phase=%s "
            "playback_epoch=%d stream_epoch=%d",
            _m_ve_core_config.TTS_CONSUMER_THREAD.ident,
            output_ready,
            audio_runtime.phase.value,
            audio_runtime.playback_epoch,
            audio_runtime.stream_epoch,
        )


def clean_text_for_tts(text: str) -> str:
    """
    Remove model reasoning and formatting artifacts before TTS.

    This function is intended for already-merged text. For streaming chunks,
    the caller must avoid flushing while a <think> block is still open.
    """
    if not text:
        return ""

    text = str(text)

    # Use the existing general artifact cleaner first.
    text = strip_llm_artifacts(
        text,
        remove_reasoning=True,
    )

    # Defensive removal of complete reasoning blocks.
    text = re.sub(
        r"<\s*think\s*>.*?<\s*/\s*think\s*>",
        "",
        text,
        flags=re.IGNORECASE | re.DOTALL,
    )

    # Remove common reasoning-channel formats.
    text = re.sub(
        r"<\|channel\|>\s*(?:analysis|reasoning).*?"
        r"(?=<\|channel\|>|$)",
        "",
        text,
        flags=re.IGNORECASE | re.DOTALL,
    )

    text = re.sub(
        r"<\|(?:analysis|reasoning)\|>.*?"
        r"(?:<\|end\|>|<\|final\|>|$)",
        "",
        text,
        flags=re.IGNORECASE | re.DOTALL,
    )

    # Remove leaked tool-call blocks from speech.
    text = re.sub(
        r"<\|?tool_call\|?>.*?"
        r"(?:</tool_call\s*>|<\|/tool_call\|>|$)",
        "",
        text,
        flags=re.IGNORECASE | re.DOTALL,
    )

    # Remove remaining model-control tags.
    text = re.sub(
        r"</?\s*(?:think|analysis|reasoning|tool_call)\s*>",
        "",
        text,
        flags=re.IGNORECASE,
    )

    text = re.sub(
        r"<\|[^>]+\|>",
        "",
        text,
    )

    # Basic Markdown cleanup for spoken text.
    text = re.sub(r"```.*?```", "", text, flags=re.DOTALL)
    text = re.sub(r"`([^`]*)`", r"\1", text)
    text = re.sub(r"!\[[^\]]*\]\([^)]*\)", "", text)
    text = re.sub(r"\[([^\]]+)\]\([^)]+\)", r"\1", text)
    text = re.sub(r"[*_#~]+", "", text)

    # Remove emoji and non-spoken decorative symbols via Unicode general categories.
    text = "".join(
        ch
        for ch in text
        if unicodedata.category(ch) not in {"So", "Sk", "Cf", "Me"}
        and not (0xFE00 <= ord(ch) <= 0xFE0F or 0xE0100 <= ord(ch) <= 0xE01EF)
    )

    # Normalize whitespace.
    text = re.sub(r"[ \t]+", " ", text)
    text = re.sub(r" *\n *", "\n", text)
    text = re.sub(r"\n{3,}", "\n\n", text)

    return text.strip()


def filter_streaming_tts_reasoning(text: str) -> str:
    """
    Incrementally suppress <think>...</think> across multiple MCP speak calls.

    Assumes one primary TTS stream. If multiple clients speak concurrently,
    this should be changed to maintain state per stream/session id.
    """
    pass

    if not text:
        return ""

    remaining = str(text)
    visible_parts = []

    with _TTS_REASONING_LOCK:
        while remaining:
            if _m_ve_core_config._TTS_REASONING_ACTIVE:
                close_match = _TTS_THINK_CLOSE_RE.search(remaining)

                if close_match is None:
                    # The whole chunk is reasoning.
                    return ""

                # Discard everything through </think>.
                remaining = remaining[close_match.end() :]
                _m_ve_core_config._TTS_REASONING_ACTIVE = False
                continue

            open_match = _TTS_THINK_OPEN_RE.search(remaining)

            if open_match is None:
                visible_parts.append(remaining)
                break

            # Preserve normal content before <think>.
            visible_parts.append(remaining[: open_match.start()])

            remaining = remaining[open_match.end() :]
            _m_ve_core_config._TTS_REASONING_ACTIVE = True

    visible = "".join(visible_parts)

    return clean_text_for_tts(visible)


def reset_tts_reasoning_state():
    """
    Reset cross-chunk TTS reasoning-filter state.

    Call this whenever the current logical TTS response is cancelled,
    discarded, or terminated before all model-control tags arrive.
    """
    pass

    with _TTS_REASONING_LOCK:
        _m_ve_core_config._TTS_REASONING_ACTIVE = False


def finish_tts_response() -> None:
    """
    正常结束一次完整的模型逻辑响应。

    将 merge buffer 中最后不足自动 flush 阈值的可见文本
    提交给 TTS 队列，然后重置跨 chunk reasoning 状态。

    只能由模型响应生产端调用，不应由单个 TTS queue item
    的播放 consumer 调用。
    """
    try:
        tts_merge_buffer.flush_immediate()

    except Exception as exc:
        _tts_log.exception(
            "Failed to flush TTS merge buffer at logical response completion: %s",
            exc,
        )

    finally:
        reset_tts_reasoning_state()


def abort_tts_response() -> int:
    """
    取消或丢弃当前完整的模型逻辑响应。

    不播放 merge buffer 中残留的文字，只清空 buffer，
    并重置跨 chunk reasoning 状态。

    Returns:
        从 merge buffer 中清除的项目数量。
    """
    cleared = 0

    try:
        result = tts_merge_buffer.clear()

        if result is not None:
            cleared = int(result)

    except Exception as exc:
        _tts_log.exception(
            "Failed to clear TTS merge buffer while aborting logical response: %s",
            exc,
        )

    finally:
        reset_tts_reasoning_state()

    return cleared

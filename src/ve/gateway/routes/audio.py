from __future__ import annotations
import ve.core.http_utils as _m_ve_core_http_utils

from starlette.background import BackgroundTask
from starlette.requests import ClientDisconnect
from starlette.responses import JSONResponse, Response, StreamingResponse
import asyncio
import base64
import binascii
import edge_tts
import json
import os
import tempfile
import time

import ve.audio.state_machine as _m_ve_audio_state_machine
import ve.core.config as _m_ve_core_config
from ve.audio.route_monitor import _get_persistent_output_snapshot
from ve.audio.state_machine import (
    AUDIO_CALLBACK_TELEMETRY,
    audio_runtime,
)
from ve.audio.utils import (
    parse_tts_speed,
    resolve_voice,
)
from ve.audio.whisper import (
    get_whisper_model,
    transcribe_file_sync,
)
from ve.protocol.sse import _SSE_DONE_FRAME
from ve.core.config import (
    AUDIO_OUTPUT_CLOSE_MAX_ATTEMPTS,
    AUDIO_ROUTE_CHANGE_PENDING,
    GLOBAL_AUDIO_QUEUE,
    LLM_MODEL_ID,
    MAX_HTTP_AUDIO_UPLOAD_BYTES,
    MAX_HTTP_TTS_BYTES,
    OUTPUT_STREAM_LOCK,
    SERVER_SHUTTING_DOWN,
    TTS_OUTPUT_RECOVERY_REQUIRED,
    TTS_TEXT_QUEUE,
    WHISPER_LOCK,
    WHISPER_MODEL_SIZE,
    _http_log,
    _transcription_log,
    _tts_log,
)


async def health(request):
    """Health check endpoint."""
    return JSONResponse(
        {
            "status": "ok",
            "engine": "edge-tts",
            "models": {
                "stt": f"faster-whisper-{WHISPER_MODEL_SIZE}",
                "llm": LLM_MODEL_ID,
                "tts": "edge-tts",
            },
        }
    )


async def audio_runtime_status_api(
    request,
):
    (
        stream,
        context,
        signature,
        sample_rate,
    ) = _get_persistent_output_snapshot()

    with OUTPUT_STREAM_LOCK:
        pending_close = _m_ve_audio_state_machine.OUTPUT_STREAM_PENDING_CLOSE

    latest_fault = context.latest_fault if context is not None else None

    callback_age = None
    if context is not None and context.last_callback_at > 0:
        callback_age = max(
            0.0,
            time.monotonic() - context.last_callback_at,
        )

    stream_active = None
    stream_stopped = None

    if stream is not None:
        try:
            stream_active = bool(stream.active)
        except Exception:
            pass

        try:
            stream_stopped = bool(stream.stopped)
        except Exception:
            pass

    return JSONResponse(
        {
            "object": "audio.runtime",
            "runtime": audio_runtime.snapshot(),
            "stream": {
                "exists": stream is not None,
                "active": stream_active,
                "stopped": stream_stopped,
                "signature": signature,
                "sample_rate": sample_rate,
                "closure_unconfirmed": (pending_close is not None),
                "pending_close": (
                    {
                        "stream_epoch": (
                            pending_close.context.stream_epoch
                            if (pending_close.context is not None)
                            else None
                        ),
                        "attempts": (pending_close.attempts),
                        "max_attempts": (AUDIO_OUTPUT_CLOSE_MAX_ATTEMPTS),
                        "last_error": (pending_close.last_error),
                        "restart_required": (
                            pending_close.attempts >= AUDIO_OUTPUT_CLOSE_MAX_ATTEMPTS
                        ),
                    }
                    if pending_close is not None
                    else None
                ),
            },
            "callback": {
                "stream_epoch": (context.stream_epoch if context is not None else None),
                "count": (context.callback_count if context is not None else 0),
                "last_callback_age": callback_age,
                "consumed_items": (
                    context.consumed_items if context is not None else 0
                ),
                "discarded_items": (
                    context.discarded_items if context is not None else 0
                ),
                "consumed_frames": (
                    context.consumed_frames if context is not None else 0
                ),
                "discarded_frames": (
                    context.discarded_frames if context is not None else 0
                ),
                "latest_fault": (
                    {
                        "sequence": (latest_fault.sequence),
                        "source_stream_epoch": (latest_fault.source_stream_epoch),
                        "code": (latest_fault.code.value),
                        "reason": (latest_fault.reason),
                        "observed_at": (latest_fault.observed_at),
                    }
                    if latest_fault is not None
                    else None
                ),
            },
            "aggregate_callback": {
                "total_count": (AUDIO_CALLBACK_TELEMETRY.total_callback_count),
                "consumed_items": (AUDIO_CALLBACK_TELEMETRY.consumed_items),
                "discarded_items": (AUDIO_CALLBACK_TELEMETRY.discarded_items),
                "consumed_frames": (AUDIO_CALLBACK_TELEMETRY.consumed_frames),
                "discarded_frames": (AUDIO_CALLBACK_TELEMETRY.discarded_frames),
            },
            "queue": {
                "text_size": (TTS_TEXT_QUEUE.qsize()),
                "pcm_size": (GLOBAL_AUDIO_QUEUE.qsize()),
            },
            "route": {
                "coreaudio_output_id": (_m_ve_core_config.AUDIO_ROUTE_LAST_OUTPUT_ID),
                "coreaudio_output_name": (
                    _m_ve_core_config.AUDIO_ROUTE_LAST_OUTPUT_NAME
                ),
                "change_sequence": (_m_ve_core_config.AUDIO_ROUTE_CHANGE_SEQUENCE),
                "change_pending": (AUDIO_ROUTE_CHANGE_PENDING.is_set()),
            },
            "compatibility_signals": {
                "output_recovery_required": (TTS_OUTPUT_RECOVERY_REQUIRED.is_set()),
            },
        }
    )


def _open_upload_destination(destination: str):
    return open(destination, "wb")


def _write_upload_chunk(output_file, chunk: bytes) -> None:
    output_file.write(chunk)


def _close_upload_destination(output_file) -> None:
    output_file.close()


async def _save_upload_file(
    upload_file,
    destination: str,
    *,
    max_bytes: int,
    chunk_size: int = 1024 * 1024,
) -> int:
    total_bytes = 0
    output_file = await asyncio.to_thread(_open_upload_destination, destination)
    try:
        while True:
            chunk = await upload_file.read(chunk_size)

            if not chunk:
                break

            total_bytes += len(chunk)

            if total_bytes > max_bytes:
                raise ValueError("Audio file is too large")

            await asyncio.to_thread(_write_upload_chunk, output_file, chunk)
    finally:
        await asyncio.to_thread(_close_upload_destination, output_file)

    return total_bytes


async def transcribe_api(request):
    """
    OpenAI-compatible /v1/audio/transcriptions endpoint with SSE streaming.
    Supports:
      - multipart/form-data: file + model + language + response_format + stream
      - stream=true → SSE streams segments as they are produced after the uploaded file is received.
    """

    temp_path = None
    stream_mode = False
    try:
        content_type = request.headers.get("content-type", "")
        content_length = request.headers.get("content-length")
        if content_length:
            try:
                if int(content_length) > MAX_HTTP_AUDIO_UPLOAD_BYTES:
                    return JSONResponse(
                        {"error": "Audio file is too large"}, status_code=413
                    )
            except ValueError:
                return JSONResponse(
                    {"error": "Invalid Content-Length"}, status_code=400
                )

        language = "zh"
        response_format = "json"

        if "multipart/form-data" in content_type:
            form = await request.form()
            file = form.get("file")
            if not file:
                return JSONResponse({"error": "No file provided"}, status_code=400)

            filename = (
                getattr(
                    file,
                    "filename",
                    "",
                )
                or ""
            )

            suffix = os.path.splitext(filename)[1] or ".audio"

            fd, temp_path = tempfile.mkstemp(suffix=suffix)

            os.close(fd)

            try:
                bytes_written = await _save_upload_file(
                    file,
                    temp_path,
                    max_bytes=MAX_HTTP_AUDIO_UPLOAD_BYTES,
                )

            except ValueError as exc:
                _m_ve_core_http_utils._safe_unlink(temp_path)
                temp_path = None

                return JSONResponse(
                    {"error": str(exc)},
                    status_code=413,
                )

            if bytes_written == 0:
                return JSONResponse(
                    {"error": "Empty file"},
                    status_code=400,
                )

            language = form.get("language", "zh")
            response_format = form.get("response_format", "json")
            stream_mode = form.get("stream", "false") in ("true", "True", "1")

        elif "application/json" in content_type:
            body = await request.json()
            if not isinstance(body, dict):
                return JSONResponse(
                    {"error": "JSON body must be an object"}, status_code=400
                )

            file_b64 = body.get("file", "")
            if not file_b64:
                return JSONResponse({"error": "No file provided"}, status_code=400)

            if not isinstance(file_b64, str):
                return JSONResponse(
                    {"error": "file must be base64 text"}, status_code=400
                )

            MAX_BASE64_AUDIO_CHARS = (MAX_HTTP_AUDIO_UPLOAD_BYTES + 2) // 3 * 4

            if len(file_b64) > MAX_BASE64_AUDIO_CHARS:
                return JSONResponse(
                    {"error": "Audio file is too large"},
                    status_code=413,
                )

            try:
                audio_bytes = base64.b64decode(file_b64, validate=True)
            except (ValueError, binascii.Error):
                return JSONResponse(
                    {"error": "Invalid base64 audio data"}, status_code=400
                )

            if not audio_bytes:
                return JSONResponse({"error": "Empty file"}, status_code=400)
            if len(audio_bytes) > MAX_HTTP_AUDIO_UPLOAD_BYTES:
                return JSONResponse(
                    {"error": "Audio file is too large"}, status_code=413
                )

            fd, temp_path = tempfile.mkstemp(suffix=".audio")
            with os.fdopen(fd, "wb") as f:
                f.write(audio_bytes)

            language = body.get("language", "zh")
            response_format = body.get("response_format", "json")
            stream_mode = body.get("stream", False) in (True, "true", "True", "1")
        else:
            return JSONResponse(
                {"error": f"Unsupported content-type: {content_type}"}, status_code=400
            )

        # Streaming mode: SSE with real-time segments
        if stream_mode:

            async def stream_transcription_segments():
                """Generator that yields SSE events as transcription segments arrive."""

                END = object()

                segments_generator = None
                info = None

                def start_transcription():
                    # transcribe() returns a generator + info. Loading is also
                    # performed in this worker thread on the first STT request.
                    whisper_model = get_whisper_model()
                    with WHISPER_LOCK:
                        return whisper_model.transcribe(
                            temp_path,
                            beam_size=5,
                            language=language,
                            vad_filter=True,
                            vad_parameters=dict(min_silence_duration_ms=500),
                        )

                def get_next_segment():
                    try:
                        with WHISPER_LOCK:
                            return next(segments_generator)  # pyright: ignore[reportArgumentType]
                    except StopIteration:
                        return END

                try:
                    segments, info = await asyncio.to_thread(start_transcription)
                    segments_generator = iter(segments)

                    meta = {
                        "language": info.language,
                        "language_probability": info.language_probability,
                        "duration": info.duration,
                    }

                    yield (
                        f"data: "
                        f"{json.dumps({'type': 'metadata', **meta}, ensure_ascii=False)}"
                        f"\n\n"
                    )

                    all_texts = []

                    while True:
                        if SERVER_SHUTTING_DOWN.is_set():
                            _transcription_log.info(
                                "HTTP transcription stream ending because server is shutting down"
                            )
                            return

                        if await request.is_disconnected():
                            _transcription_log.info(
                                "HTTP transcription client disconnected"
                            )
                            return

                        seg = await asyncio.to_thread(get_next_segment)

                        if seg is END:
                            break

                        text = seg.text.strip()  # pyright: ignore[reportAttributeAccessIssue]

                        seg_data = {
                            "type": "segment",
                            "start": round(seg.start, 2),  # pyright: ignore[reportAttributeAccessIssue]
                            "end": round(seg.end, 2),  # pyright: ignore[reportAttributeAccessIssue]
                            "text": text,
                        }

                        if text:
                            all_texts.append(text)

                        yield f"data: {json.dumps(seg_data, ensure_ascii=False)}\n\n"

                    yield (
                        f"data: "
                        f"{json.dumps({'type': 'done', 'text': ' '.join(all_texts)}, ensure_ascii=False)}"
                        f"\n\n"
                    )
                    yield _SSE_DONE_FRAME

                except asyncio.CancelledError:
                    _transcription_log.info("HTTP transcription stream cancelled")
                    return

                except Exception as e:
                    _transcription_log.error(f"Stream transcription error: {e}")
                    yield (
                        f"data: "
                        f"{json.dumps({'type': 'error', 'error': str(e)}, ensure_ascii=False)}"
                        f"\n\n"
                    )
                    yield _SSE_DONE_FRAME

                finally:
                    if segments_generator is not None:
                        close_method = getattr(
                            segments_generator,
                            "close",
                            None,
                        )

                        if callable(close_method):
                            try:
                                await asyncio.to_thread(close_method)
                            except Exception:
                                _transcription_log.debug(
                                    "Failed to close Whisper segment generator",
                                    exc_info=True,
                                )

                    _m_ve_core_http_utils._safe_unlink(temp_path)

            return StreamingResponse(
                stream_transcription_segments(),
                media_type="text/event-stream",
                headers={
                    "Cache-Control": "no-cache",
                    "Connection": "keep-alive",
                    "X-Accel-Buffering": "no",
                    "Access-Control-Allow-Origin": "*",
                },
                background=BackgroundTask(
                    _m_ve_core_http_utils._safe_unlink,
                    temp_path,
                ),
            )

        # Non-streaming mode: return full result
        result = await asyncio.to_thread(transcribe_file_sync, temp_path, language)

        if response_format == "verbose_json":
            return JSONResponse(result)
        elif response_format == "text":
            return Response(
                content=result["text"],
                media_type="text/plain; charset=utf-8",
                headers={"Access-Control-Allow-Origin": "*"},
            )
        elif response_format == "srt":
            lines = []
            for i, seg in enumerate(result.get("segments", []), 1):
                s, e = seg["start"], seg["end"]
                lines.append(
                    f"{i}\n"
                    f"{int(s // 3600):02d}:{int((s % 3600) // 60):02d}:{int(s % 60):02d},{int((s % 1) * 1000):03d} --> "
                    f"{int(e // 3600):02d}:{int((e % 3600) // 60):02d}:{int(e % 60):02d},{int((e % 1) * 1000):03d}\n"
                    f"{seg['text']}\n"
                )
            return Response(
                content="\n".join(lines),
                media_type="text/plain; charset=utf-8",
                headers={"Access-Control-Allow-Origin": "*"},
            )
        elif response_format == "vtt":
            lines = ["WEBVTT\n"]
            for i, seg in enumerate(result.get("segments", []), 1):
                s, e = seg["start"], seg["end"]
                lines.append(
                    f"\n{i}\n"
                    f"{int(s // 3600):02d}:{int((s % 3600) // 60):02d}:{int(s % 60):02d}.{int((s % 1) * 1000):03d} --> "
                    f"{int(e // 3600):02d}:{int((e % 3600) // 60):02d}:{int(e % 60):02d}.{int((e % 1) * 1000):03d}\n"
                    f"{seg['text']}"
                )
            return Response(
                content="\n".join(lines) + "\n",
                media_type="text/vtt; charset=utf-8",
                headers={"Access-Control-Allow-Origin": "*"},
            )
        else:
            return JSONResponse(
                {
                    "text": result["text"],
                    "language": result.get("language"),
                }
            )

    except ClientDisconnect:
        _transcription_log.info("Transcription API client disconnected")
        return Response(status_code=499)
    except asyncio.CancelledError:
        _transcription_log.info("Transcription API cancelled during shutdown")
        raise
    except Exception as e:
        _transcription_log.error(f"Transcription API error: {e}")
        return JSONResponse({"error": str(e)}, status_code=500)
    finally:
        if not stream_mode:
            _m_ve_core_http_utils._safe_unlink(temp_path)


async def speech_api(request):
    """
    OpenAI-compatible /v1/audio/speech endpoint.
    Supports SSE streaming: when stream=true, streams audio chunks as SSE events.
    When stream=false, returns full audio/mpeg binary.
    Accepts JSON: { model, input, voice, response_format, speed, stream }
    """
    try:
        body = await request.json()
        if not isinstance(body, dict):
            return JSONResponse(
                {"error": "JSON body must be an object"}, status_code=400
            )

        raw_text = body.get("input", "")
        if not isinstance(raw_text, str):
            return JSONResponse({"error": "input must be text"}, status_code=400)

        text = raw_text.strip()
        if not text:
            return JSONResponse({"error": "Empty input text"}, status_code=400)

        voice = resolve_voice(str(body.get("voice", "en")))
        try:
            speed = parse_tts_speed(body.get("speed", 1.0))
        except ValueError as exc:
            return JSONResponse({"error": str(exc)}, status_code=400)
        stream_mode = body.get("stream", False) in (True, "true", "True", "1")

        _tts_log.debug(
            "HTTP TTS: voice=%s  speed=%.2f  chars=%d  stream=%s",
            voice,
            speed,
            len(text),
            stream_mode,
        )

        if speed >= 1.0:
            rate_str = f"+{int((speed - 1) * 100)}%"
        else:
            rate_str = f"-{int((1 - speed) * 100)}%"

        if stream_mode:

            async def stream_tts_audio():
                try:
                    communicate = edge_tts.Communicate(
                        text,
                        voice=voice,
                        rate=rate_str,
                    )

                    total_bytes = 0

                    async for chunk in communicate.stream():
                        if SERVER_SHUTTING_DOWN.is_set():
                            _tts_log.debug(
                                "HTTP TTS stream ending because server is shutting down"
                            )
                            return

                        if await request.is_disconnected():
                            _tts_log.debug("HTTP TTS client disconnected")
                            return

                        if chunk.get("type") == "audio":
                            data = chunk.get("data")
                            if not data:
                                continue

                            encoded = base64.b64encode(data).decode("ascii")
                            total_bytes += len(data)

                            yield (
                                "data: "
                                + json.dumps(
                                    {
                                        "type": "audio",
                                        "data": encoded,
                                    }
                                )
                                + "\n\n"
                            )

                            await asyncio.sleep(0)

                        elif chunk["type"] == "WordBoundary":
                            yield (
                                "data: "
                                + json.dumps(
                                    {
                                        "type": "word_boundary",
                                        **chunk,
                                    }
                                )
                                + "\n\n"
                            )

                    yield (
                        "data: "
                        + json.dumps(
                            {
                                "type": "done",
                                "total_bytes": total_bytes,
                            }
                        )
                        + "\n\n"
                    )

                    yield _SSE_DONE_FRAME

                except asyncio.CancelledError:
                    _tts_log.debug("HTTP TTS stream cancelled")
                    raise

                except Exception as exc:
                    _tts_log.exception("HTTP TTS stream failed")

                    yield (
                        "data: "
                        + json.dumps(
                            {
                                "type": "error",
                                "error": str(exc),
                            }
                        )
                        + "\n\n"
                    )

                    yield _SSE_DONE_FRAME

            return StreamingResponse(
                stream_tts_audio(),
                media_type="text/event-stream",
                headers={
                    "Cache-Control": "no-cache",
                    "Connection": "keep-alive",
                    "X-Accel-Buffering": "no",
                    "Access-Control-Allow-Origin": "*",
                },
            )

        # Non-streaming mode
        communicate = edge_tts.Communicate(text, voice=voice, rate=rate_str)

        from io import BytesIO

        buffer = BytesIO()
        total_bytes = 0

        async for chunk in communicate.stream():
            if SERVER_SHUTTING_DOWN.is_set():
                return JSONResponse(
                    {"error": "Server is shutting down"},
                    status_code=503,
                )

            if await request.is_disconnected():
                raise ClientDisconnect()

            if chunk.get("type") != "audio":
                continue

            audio_chunk = chunk.get("data")

            if not audio_chunk:
                continue

            total_bytes += len(audio_chunk)

            if total_bytes > MAX_HTTP_TTS_BYTES:
                return JSONResponse(
                    {"error": "Generated audio is too large"},
                    status_code=413,
                )

            buffer.write(audio_chunk)

        audio_data = buffer.getvalue()

        if not audio_data:
            return JSONResponse({"error": "No audio generated"}, status_code=500)

        _tts_log.debug("HTTP TTS done: %d bytes generated", len(audio_data))
        return Response(
            content=audio_data,
            media_type="audio/mpeg",
            headers={
                "X-Voice": voice,
                "X-Chars": str(len(text)),
                "Access-Control-Allow-Origin": "*",
            },
        )

    except ClientDisconnect:
        _http_log.info("Speech API client disconnected")
        return Response(status_code=499)
    except asyncio.CancelledError:
        _http_log.info("Speech API cancelled during shutdown")
        raise
    except Exception as e:
        _tts_log.error("Speech API error: %s", e)
        return JSONResponse({"error": str(e)}, status_code=500)

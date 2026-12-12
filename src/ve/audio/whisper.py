from __future__ import annotations

from typing import (
    Dict,
    Optional,
)
import numpy as np
import os
import subprocess
import tempfile
import time

import ve.core.config as _m_ve_core_config
from ve.core.config import (
    SERVER_SHUTTING_DOWN,
    WHISPER_COMPUTE_TYPE,
    WHISPER_DEVICE,
    WHISPER_LOCK,
    WHISPER_MODEL_LOAD_LOCK,
    WHISPER_MODEL_SIZE,
    WHISPER_PRELOAD,
    WHISPER_SAMPLE_RATE,
    _app_log,
    _audio_log,
)
from ve.core.media_deps import _run_ffmpeg_sync


def get_whisper_model():
    """Load faster-whisper on first transcription request.

    The default startup path does not import faster_whisper or allocate the
    Whisper model. Change WHISPER_PRELOAD in the configuration section to
    enable eager preload.
    """
    pass
    model = _m_ve_core_config.WHISPER_MODEL
    if model is not None:
        return model

    with WHISPER_MODEL_LOAD_LOCK:
        model = _m_ve_core_config.WHISPER_MODEL
        if model is not None:
            return model

        if SERVER_SHUTTING_DOWN.is_set():
            raise RuntimeError("Server is shutting down")

        started = time.monotonic()
        _audio_log.debug(
            "Lazy-loading faster-whisper: model=%s device=%s compute_type=%s",
            WHISPER_MODEL_SIZE,
            WHISPER_DEVICE,
            WHISPER_COMPUTE_TYPE,
        )
        try:
            from faster_whisper import WhisperModel

            model = WhisperModel(
                WHISPER_MODEL_SIZE,
                device=WHISPER_DEVICE,
                compute_type=WHISPER_COMPUTE_TYPE,
            )
        except Exception:
            _app_log.exception("Failed loading faster-whisper")
            raise

        _m_ve_core_config.WHISPER_MODEL = model
        _audio_log.debug(
            "faster-whisper loaded lazily in %.2fs",
            time.monotonic() - started,
        )
        return model


def preload_whisper_model_if_requested() -> None:
    if not WHISPER_PRELOAD:
        _audio_log.debug(
            "faster-whisper lazy loading enabled; model will load on first transcription"
        )
        return
    get_whisper_model()


def transcribe_audio_sync(audio: np.ndarray, language: Optional[str] = "zh") -> str:
    """Transcribe audio numpy array. Audio should be at WHISPER_SAMPLE_RATE (16kHz)."""
    whisper_model = get_whisper_model()
    with WHISPER_LOCK:
        segments, _ = whisper_model.transcribe(
            audio,
            beam_size=5,
            language=language,
            vad_filter=True,
            vad_parameters=dict(min_silence_duration_ms=500),
        )
        return " ".join(s.text for s in segments).strip()


def transcribe_audio_sync_live(
    audio: np.ndarray, language: Optional[str] = None
) -> str:
    """
    Fast partial transcription for live HUD preview.

    Differences from final transcription:
    - beam_size=1 for speed
    - vad_filter=False because VAD often waits for silence and delays first words
    - intended for short rolling/cumulative previews, not final text
    """
    if audio is None or len(audio) == 0:
        return ""

    whisper_model = get_whisper_model()
    with WHISPER_LOCK:
        segments, _ = whisper_model.transcribe(
            audio,
            beam_size=1,
            language=language,
            vad_filter=False,
            condition_on_previous_text=False,
        )
        return " ".join(s.text for s in segments).strip()


def transcribe_file_sync(file_path: str, language: Optional[str] = "zh") -> Dict:
    """Transcribe an audio or video file."""
    audio_path = file_path
    temp_file = None

    # 🔧 修复：使用 mkstemp 替代已废弃的 mktemp
    if file_path.lower().endswith((".mp4", ".avi", ".mov", ".mkv", ".webm", ".flv")):
        fd, temp_file = tempfile.mkstemp(suffix=".wav")
        os.close(fd)  # 关闭文件描述符，让 ffmpeg 使用路径写入
        try:
            _run_ffmpeg_sync(
                [
                    "-i",
                    file_path,
                    "-acodec",
                    "pcm_s16le",
                    "-ar",
                    str(WHISPER_SAMPLE_RATE),
                    "-ac",
                    "1",
                    "-y",
                    temp_file,
                ],
                check=True,
                capture_output=True,
            )
            audio_path = temp_file
        except subprocess.CalledProcessError as exc:
            raise RuntimeError(
                f"Failed to extract audio from video: {exc.stderr.decode()}"
            ) from exc
        except FileNotFoundError as exc:
            raise RuntimeError(
                "ffmpeg not found. Please install ffmpeg to process video files."
            ) from exc

    try:
        whisper_model = get_whisper_model()
        with WHISPER_LOCK:
            segments, info = whisper_model.transcribe(
                audio_path,
                beam_size=5,
                language=language,
                vad_filter=True,
                vad_parameters=dict(min_silence_duration_ms=500),
            )
            result = {
                "language": info.language,
                "language_probability": info.language_probability,
                "duration": info.duration,
                "segments": [],
                "text": "",
            }
            texts = []
            for seg in segments:
                result["segments"].append(
                    {
                        "start": round(seg.start, 2),
                        "end": round(seg.end, 2),
                        "text": seg.text.strip(),
                    }
                )
                texts.append(seg.text.strip())
            result["text"] = " ".join(texts)
            return result
    finally:
        if temp_file and os.path.exists(temp_file):
            try:
                os.remove(temp_file)
            except OSError:
                pass

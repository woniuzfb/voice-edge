from __future__ import annotations

from typing import (
    TYPE_CHECKING,
    Any,
    List,
    Optional,
)
import math
import numpy as np
import re
import subprocess
import time

import ve.core.config as _m_ve_core_config
import ve.core.media_deps as _m_ve_core_media_deps
from ve.core.compat import (
    HAS_SCIPY,
    resample_poly,
)
from ve.core.config import (
    AUDIO_INPUT_SAMPLE_RATE,
    DEFAULT_OUTPUT_SAMPLE_RATE,
    DEFAULT_VOICE,
    EMPTY_AUDIO_F32,
    MAX_CHUNK_LENGTH,
    OUTPUT_STREAM_LOCK,
    SERVER_SHUTTING_DOWN,
    _app_log,
    _audio_log,
)
from ve.core.media_deps import (
    PORTAUDIO_LIFECYCLE_LOCK,
    VOICE_ALIASES,
    _PA_CLOSE_TIMEOUT,
    _pa_call_with_timeout,
)


if TYPE_CHECKING:
    import sounddevice as _sd_typing


def resolve_voice(name: str) -> str:
    """Resolve short alias → full voice name, fallback to default."""
    name_clean = name.strip()
    if name_clean in VOICE_ALIASES:
        return VOICE_ALIASES[name_clean]
    name_lower = name_clean.lower()
    if name_lower in VOICE_ALIASES:
        return VOICE_ALIASES[name_lower]
    if "Neural" in name_clean or "neural" in name_lower:
        return name_clean
    return DEFAULT_VOICE


def parse_tts_speed(value: Any) -> float:
    """Parse a TTS speed value without allowing NaN or infinite rates."""
    try:
        speed = float(value)
    except (TypeError, ValueError) as exc:
        raise ValueError("speed must be a number") from exc

    if not math.isfinite(speed) or speed <= 0:
        raise ValueError("speed must be a finite number greater than 0")

    return speed


def chunk_text(
    text: str,
    max_length: int = MAX_CHUNK_LENGTH,
) -> List[str]:
    """
    智能切分文本，尽量按中英文标点和换行断句。

    保证：
    - 返回结果不包含空白块；
    - 每个 chunk 不超过 max_length；
    - 长句优先在逗号、分号、空格等位置切分；
    - 英文句子拼接时保留必要空格。
    """
    text = str(text or "").strip()

    if not text:
        return []

    try:
        max_length = int(max_length)
    except (TypeError, ValueError) as exc:
        raise ValueError("max_length must be an integer") from exc

    if max_length <= 0:
        raise ValueError("max_length must be greater than zero")

    if len(text) <= max_length:
        return [text]

    chunks: List[str] = []
    current_parts: List[str] = []
    current_length = 0

    def flush_current():
        """
        Flush the currently accumulated parts into chunks.
        """
        nonlocal current_parts
        nonlocal current_length

        if not current_parts:
            return

        combined = "".join(current_parts).strip()

        if combined:
            chunks.append(combined)

        current_parts = []
        current_length = 0

    def add_part(part: str):
        """
        Add one part while preserving spacing for Latin text.
        """
        nonlocal current_length

        part = part.strip()

        if not part:
            return

        separator = ""

        if current_parts:
            previous = current_parts[-1]

            if (
                previous
                and previous[-1].isascii()
                and previous[-1].isalnum()
                and part[0].isascii()
                and part[0].isalnum()
            ):
                separator = " "

        required_length = len(separator) + len(part)

        if current_parts and current_length + required_length > max_length:
            flush_current()
            separator = ""
            required_length = len(part)

        if separator:
            current_parts.append(separator)

        current_parts.append(part)

        current_length += required_length

    def split_long_part(
        part: str,
    ) -> List:
        """
        Split a single oversized sentence into chunks no longer than
        max_length, preferring natural separator positions.
        """
        remaining = part.strip()
        pieces: List[str] = []

        preferred_separators = [
            "\n",
            "。",
            "！",
            "？",
            "；",
            "，",
            ".",
            "!",
            "?",
            ";",
            ",",
            "、",
            " ",
        ]

        while len(remaining) > max_length:
            break_point = max_length

            for separator in preferred_separators:
                index = remaining.rfind(
                    separator,
                    0,
                    max_length + 1,
                )

                if index >= int(max_length * 0.5):
                    break_point = index + len(separator)
                    break

            piece = remaining[:break_point].strip()

            if not piece:
                # 防止异常输入令循环无法前进。
                piece = remaining[:max_length]

                break_point = max_length

            pieces.append(piece)

            remaining = remaining[break_point:].strip()

        if remaining:
            pieces.append(remaining)

        return pieces

    # 保留断句标点，并支持换行。
    sentences = re.split(
        r"(?<=[。！？；!?;.\u2026\u2025\n])",
        text,
    )

    for sentence in sentences:
        sentence = sentence.strip()

        if not sentence:
            continue

        if len(sentence) <= max_length:
            add_part(sentence)
            continue

        # 当前已有内容时先提交，避免长句片段与之前的内容
        # 拼接后超过 max_length。
        flush_current()

        long_pieces = split_long_part(sentence)

        for piece in long_pieces:
            # split_long_part 已保证每段不超过上限。
            add_part(piece)

            # 长句切出来的完整块立即提交，避免多个片段
            # 再次合成长块。
            if current_length >= max_length:
                flush_current()

    flush_current()

    return [chunk for chunk in chunks if chunk.strip()]


def resample_audio(
    audio: np.ndarray,
    orig_sr: int,
    target_sr: int,
) -> np.ndarray:
    """
    Resample audio from orig_sr to target_sr.

    Uses polyphase resampling when SciPy is available. Otherwise,
    falls back to linear interpolation. The fallback preserves the
    correct duration but does not provide the same anti-aliasing
    quality as scipy.signal.resample_poly().
    """
    if audio is None:
        return EMPTY_AUDIO_F32

    audio = np.asarray(audio)

    if len(audio) == 0:
        return audio

    try:
        orig_sr = int(orig_sr)
        target_sr = int(target_sr)

    except (TypeError, ValueError) as exc:
        raise ValueError("Sample rates must be integers") from exc

    if orig_sr <= 0 or target_sr <= 0:
        raise ValueError("Sample rates must be greater than zero")

    if orig_sr == target_sr:
        return audio

    original_dtype = audio.dtype

    if HAS_SCIPY:
        from math import gcd

        common_divisor = gcd(
            orig_sr,
            target_sr,
        )

        resampled = resample_poly(
            audio,
            up=target_sr // common_divisor,
            down=orig_sr // common_divisor,
        )

    else:
        # Linear interpolation fallback.
        #
        # This preserves the correct duration for arbitrary sample-rate
        # ratios, unlike integer-stride slicing. It is not equivalent to
        # proper anti-aliased polyphase resampling.
        target_len = max(
            1,
            int(round(len(audio) * target_sr / orig_sr)),
        )

        if len(audio) == 1:
            resampled = np.full(
                target_len,
                audio[0],
                dtype=np.float64,
            )

        else:
            source_positions = np.linspace(
                0.0,
                len(audio) - 1,
                num=target_len,
                dtype=np.float64,
            )

            lower_indices = np.floor(source_positions).astype(np.int64)

            upper_indices = np.minimum(
                lower_indices + 1,
                len(audio) - 1,
            )

            fractions = source_positions - lower_indices

            resampled = (1.0 - fractions) * audio[lower_indices] + fractions * audio[
                upper_indices
            ]

    # TTS/STT audio pipelines generally expect float32. Preserve other
    # floating-point types only when that is explicitly required.
    if np.issubdtype(
        original_dtype,
        np.floating,
    ):
        return np.asarray(
            resampled,
            dtype=original_dtype,
        )

    return np.asarray(
        resampled,
        dtype=np.float32,
    )


def _device_value(device, key: str, default=None):
    """Read a sounddevice device field from dict-like or object-like results."""
    if isinstance(device, dict):
        return device.get(key, default)
    return getattr(device, key, default)


def _normalize_sample_rate(
    value,
    *,
    fallback: int = (DEFAULT_OUTPUT_SAMPLE_RATE),
) -> int:
    """
    Normalize a device-reported sample rate to a reasonable positive
    integer value.
    """
    try:
        sample_rate = float(value)

    except (
        TypeError,
        ValueError,
    ):
        return int(fallback)

    if not math.isfinite(sample_rate) or sample_rate < 8000 or sample_rate > 384000:
        return int(fallback)

    return int(round(sample_rate))


def get_current_output_sample_rate() -> int:
    """
    Return the sample rate used by the current persistent output
    stream.
    """
    with OUTPUT_STREAM_LOCK:
        return int(
            _m_ve_core_config.CURRENT_OUTPUT_SAMPLE_RATE or DEFAULT_OUTPUT_SAMPLE_RATE
        )


def _normalize_device_index(index) -> Optional[int]:
    try:
        index = int(index)
        return index if index >= 0 else None
    except (TypeError, ValueError):
        return None


def _get_default_input_device_index() -> Optional[int]:
    """
    Return PortAudio's current default input-device index.
    """
    try:
        default_device = _m_ve_core_media_deps.sd.default.device

        try:
            input_index = default_device[0]
        except (
            TypeError,
            IndexError,
            KeyError,
        ):
            input_index = default_device

        normalized = _normalize_device_index(input_index)

        if normalized is not None:
            return normalized

    except Exception as exc:
        _audio_log.debug(
            "Failed to read default input device index: %s",
            exc,
        )

    try:
        hostapis = _m_ve_core_media_deps.sd.query_hostapis()

        for hostapi in hostapis:
            if isinstance(hostapi, dict):
                candidate = hostapi.get("default_input_device")
            else:
                candidate = getattr(
                    hostapi,
                    "default_input_device",
                    None,
                )

            normalized = _normalize_device_index(candidate)

            if normalized is not None:
                return normalized

    except Exception as exc:
        _audio_log.debug(
            "Failed to query host API default input devices: %s",
            exc,
        )

    return None


def _device_supports_input(
    index: Optional[int],
    device_info=None,
) -> bool:
    """
    Return whether a PortAudio device supports the actual input
    format used by the recording pipeline.
    """
    try:
        if device_info is None and index is not None:
            device_info = _m_ve_core_media_deps.sd.query_devices(index)

        channels = int(
            _device_value(
                device_info,
                "max_input_channels",
                0,
            )
            or 0
        )

        if channels <= 0:
            return False

        # Test exactly the format that _open_audio_input_stream()
        # will use. Do not accept a device merely because some other
        # sample rate happens to work.
        _m_ve_core_media_deps.sd.check_input_settings(
            device=index,
            channels=1,
            dtype="float32",
            samplerate=AUDIO_INPUT_SAMPLE_RATE,
        )

        return True

    except Exception as exc:
        _audio_log.debug(
            "Input device does not support "
            "the required recording format: "
            "index=%r sample_rate=%d "
            "error=%s",
            index,
            AUDIO_INPUT_SAMPLE_RATE,
            exc,
        )

        return False


def _find_usable_input_device() -> Optional[int]:
    """Return a currently usable input device index, preferring system defaults."""
    devices = _m_ve_core_media_deps.sd.query_devices()

    candidates = []
    default_input = _get_default_input_device_index()
    if default_input is not None:
        candidates.append(default_input)

    try:
        hostapis = _m_ve_core_media_deps.sd.query_hostapis()
        for api in hostapis:
            api_default = _normalize_device_index(
                api.get("default_input_device")
                if isinstance(api, dict)
                else getattr(api, "default_input_device", None)
            )
            if api_default is not None:
                candidates.append(api_default)
    except Exception as e:
        _audio_log.debug(f"query_hostapis input fallback failed: {e}")

    candidates.extend(range(len(devices)))

    seen = set()
    for idx in candidates:
        if idx in seen:
            continue
        seen.add(idx)
        device_info = devices[idx] if 0 <= idx < len(devices) else None
        if _device_supports_input(idx, device_info):
            name = (
                _device_value(device_info, "name", "unknown")
                if device_info
                else "unknown"
            )
            _audio_log.debug(f"usable input device: index={idx}, name={name}")
            return idx

    return None


def _open_audio_input_stream(
    callback,
    *,
    retries: int = 3,
    retry_delay: float = 0.35,
) -> _sd_typing.InputStream:
    """
    Open a PortAudio input stream.

    Retry behavior:
    - Re-query devices before each attempt.
    - Prefer the selected usable device.
    - Fall back to PortAudio's current default device.
    - Wait briefly between attempts so macOS Bluetooth/CoreAudio
      has time to finish switching profiles.

    The returned stream has not yet entered its context manager;
    the caller remains responsible for starting and closing it.
    """
    try:
        retries = max(
            1,
            int(retries),
        )
    except (TypeError, ValueError):
        retries = 3

    last_error: Optional[Exception] = None

    for attempt in range(retries):
        if SERVER_SHUTTING_DOWN.is_set():
            raise RuntimeError("Server is shutting down")

        device_index = None

        try:
            device_index = _find_usable_input_device()
        except Exception as exc:
            _audio_log.debug(
                "Input device lookup failed on attempt %d/%d: %s",
                attempt + 1,
                retries,
                exc,
            )

        # First try the explicitly selected device.
        #
        # If no usable index was found, device=None asks PortAudio
        # to use its current default input device.
        candidates = [device_index]

        # An explicitly selected device may become stale between
        # query_devices() and InputStream(). Try the current default
        # as a fallback.
        if device_index is not None:
            candidates.append(None)

        attempted_candidates = set()

        for candidate in candidates:
            candidate_key = "default" if candidate is None else candidate

            if candidate_key in attempted_candidates:
                continue

            attempted_candidates.add(candidate_key)

            try:
                with PORTAUDIO_LIFECYCLE_LOCK:
                    stream = _m_ve_core_media_deps.sd.InputStream(
                        device=candidate,
                        samplerate=AUDIO_INPUT_SAMPLE_RATE,
                        channels=1,
                        dtype=np.float32,
                        callback=callback,
                        blocksize=max(
                            1,
                            int(AUDIO_INPUT_SAMPLE_RATE * 0.03),
                        ),
                    )

                _audio_log.debug(
                    "Opened audio input stream: attempt=%d/%d device=%r samplerate=%d",
                    attempt + 1,
                    retries,
                    candidate,
                    AUDIO_INPUT_SAMPLE_RATE,
                )

                return stream

            except Exception as exc:
                last_error = exc

                _audio_log.warning(
                    "Failed to open audio input "
                    "stream: attempt=%d/%d "
                    "device=%r error=%s",
                    attempt + 1,
                    retries,
                    candidate,
                    exc,
                )

        if attempt + 1 < retries:
            time.sleep(
                max(
                    0.0,
                    retry_delay,
                )
            )

    raise RuntimeError(
        f"Failed to open an audio input stream after {retries} attempt(s): {last_error}"
    ) from last_error


def check_audio_input_device() -> bool:
    try:
        device_index = _find_usable_input_device()

        # 用设备原生采样率探测: 蓝牙 HFP 输入原生 16k, 硬开 48k 会 -9986 失败,
        # 导致 KWS 在 HFP 模式翻动后永远等不到设备(48k 只是老麦克风时代的假设)。
        try:
            probe_info = _m_ve_core_media_deps.sd.query_devices(device_index)
            probe_rate = int(_device_value(probe_info, "default_samplerate", 0) or 0)
        except Exception:
            probe_rate = 0
        if probe_rate <= 0:
            probe_rate = AUDIO_INPUT_SAMPLE_RATE

        with PORTAUDIO_LIFECYCLE_LOCK:
            stream = _m_ve_core_media_deps.sd.InputStream(
                device=device_index,
                samplerate=probe_rate,
                channels=1,
                dtype=np.float32,
                blocksize=max(
                    1,
                    int(probe_rate * 0.03),
                ),
            )

            try:
                stream.start()
                return True

            finally:
                # stop()/close() 在蓝牙设备刚变化时可能永久阻塞(KWS 卡在
                # Pa_StopStream)。带超时执行, 超时即泄漏该探测流, 不焊死 KWS 线程。
                _pa_call_with_timeout(
                    lambda: stream.stop(ignore_errors=True),
                    timeout=_PA_CLOSE_TIMEOUT,
                    label="probe InputStream.stop()",
                )
                _pa_call_with_timeout(
                    lambda: stream.close(ignore_errors=True),
                    timeout=_PA_CLOSE_TIMEOUT,
                    label="probe InputStream.close()",
                )

    except Exception as exc:
        _audio_log.debug(
            "Input device probe failed: %s",
            exc,
        )
        return False


def _terminate_and_reap_process(
    process,
    *,
    terminate_timeout: float = 0.5,
    kill_timeout: float = 1.0,
):
    """
    Terminate and reap a subprocess.

    Calling this function more than once is safe.
    """
    if process is None:
        return

    try:
        if process.poll() is not None:
            # poll() already reaps an exited child through waitpid.
            return
    except Exception:
        pass

    try:
        process.terminate()
    except Exception:
        pass

    try:
        process.wait(timeout=terminate_timeout)
        return

    except subprocess.TimeoutExpired:
        pass

    except Exception:
        return

    try:
        process.kill()
    except Exception:
        pass

    try:
        process.wait(timeout=kill_timeout)

    except subprocess.TimeoutExpired:
        _app_log.warning(
            "Subprocess did not exit after kill: pid=%s",
            getattr(
                process,
                "pid",
                None,
            ),
        )

    except Exception:
        pass


class SpeechChunkCoalescer:
    STRONG = frozenset("。！？.!?\n")
    WEAK = frozenset("，；：,;:")

    def __init__(self, *, first_chars: int, target_chars: int, max_chars: int):
        self.first_chars = max(1, first_chars)
        self.target_chars = max(self.first_chars, target_chars)
        self.max_chars = max(self.target_chars, max_chars)
        self.buffer = ""
        self.emitted = False

    def feed(self, text: str) -> list[str]:
        if text:
            self.buffer += text
        return self._drain(final=False)

    def finish(self) -> list[str]:
        return self._drain(final=True)

    def discard(self) -> None:
        self.buffer = ""

    def _drain(self, *, final: bool) -> list[str]:
        output = []
        while self.buffer:
            target = self.target_chars if self.emitted else self.first_chars
            cut = None
            if len(self.buffer) >= target:
                for index, char in enumerate(self.buffer):
                    end = index + 1
                    if end < target:
                        continue
                    if char in self.STRONG or char in self.WEAK:
                        cut = end
                        break
            if cut is None and len(self.buffer) >= self.max_chars:
                cut = self.max_chars
                window = self.buffer[:cut]
                for index in range(len(window) - 1, target - 1, -1):
                    if (
                        window[index].isspace()
                        or window[index] in self.STRONG | self.WEAK
                    ):
                        cut = index + 1
                        break
            if cut is None and final:
                cut = len(self.buffer)
            if cut is None:
                break
            value = self.buffer[:cut].strip()
            self.buffer = self.buffer[cut:].lstrip()
            if value:
                output.append(value)
                self.emitted = True
        return output

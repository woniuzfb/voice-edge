from __future__ import annotations
from ve.xiaoai.mi_protocol import _xiaoai_local_endpoint
from ve.xiaoai.mi_protocol import _parse_xiaoai_command
from ve.xiaoai.mi_protocol import _parse_xiaoai_args
from ve.xiaoai.mi_protocol import _env_csv
from ve.xiaoai.mi_protocol import XIAOAI_WAKEUP_KEYWORD
from ve.xiaoai.mi_protocol import XIAOAI_HARDWARE_PROFILES
from ve.xiaoai.mi_protocol import XIAOAI_ENABLED
from ve.xiaoai.mi_protocol import XIAOAI_DEFAULT_PROFILE
from ve.providers.web_search import TAVILY_MAX_RESULTS
from ve.core.config import VE_XIAOAI_LOG_DEBUG

from typing import (
    Optional,
)
import aiohttp
from aiohttp import web as aiohttp_web
import asyncio
from dataclasses import dataclass, field, replace
from collections import deque
import edge_tts
import json
import os
import secrets

from typing import TYPE_CHECKING

if TYPE_CHECKING:
    pass
from ve.core.config import _audio_log
from ve.core.media_deps import _create_ffmpeg_subprocess_async
from ve.xiaoai.mi_protocol import _discover_lan_ip


def _xiaoai_device_configs() -> tuple[XiaoAIConfig, ...]:
    """Build independent bridge configs from XIAOAI_LOCAL_DEVICES JSON."""
    base = XiaoAIConfig()
    raw = os.getenv("XIAOAI_LOCAL_DEVICES", "").strip()
    if not raw:
        return (base,)
    try:
        payload = json.loads(raw)
    except json.JSONDecodeError as exc:
        raise RuntimeError("XIAOAI_LOCAL_DEVICES must be valid JSON") from exc
    if not isinstance(payload, list) or not payload:
        raise RuntimeError("XIAOAI_LOCAL_DEVICES must be a non-empty JSON array")
    configs = []
    names = set()
    endpoints = set()
    ports = set()
    allowed = {"name", "ip", "token", "hardware", "mi_did", "audio_port"}
    for index, item in enumerate(payload):
        if not isinstance(item, dict):
            raise RuntimeError(f"XIAOAI_LOCAL_DEVICES[{index}] must be an object")
        unknown = sorted(set(item) - allowed)
        if unknown:
            raise RuntimeError(
                f"XIAOAI_LOCAL_DEVICES[{index}] has unknown fields: "
                + ", ".join(unknown)
            )
        name = str(item.get("name") or f"device-{index + 1}").strip()
        ip = str(item.get("ip") or "").strip()
        token = str(item.get("token") or "").strip()
        hardware = str(item.get("hardware") or base.hardware).strip()
        mi_did = str(item.get("mi_did") or "").strip()
        if not name or not ip or not token:
            raise RuntimeError(
                f"XIAOAI_LOCAL_DEVICES[{index}] requires name, ip, and token"
            )
        try:
            port = int(item.get("audio_port", base.audio_port + index))
        except (TypeError, ValueError) as exc:
            raise RuntimeError(
                f"XIAOAI_LOCAL_DEVICES[{index}].audio_port must be an integer"
            ) from exc
        if not 1 <= port <= 65535:
            raise RuntimeError(
                f"XIAOAI_LOCAL_DEVICES[{index}].audio_port is out of range"
            )
        if name in names:
            raise RuntimeError(f"Duplicate XiaoAI device name: {name!r}")
        if (ip, token) in endpoints:
            raise RuntimeError(f"Duplicate XiaoAI local endpoint: {ip}")
        if port in ports:
            raise RuntimeError(f"Duplicate XiaoAI audio port: {port}")
        names.add(name)
        endpoints.add((ip, token))
        ports.add(port)
        configs.append(
            replace(
                base,
                enabled=base.enabled,
                name=name,
                local_ip=ip,
                local_token=token,
                hardware=hardware,
                mi_did=mi_did,
                audio_port=port,
            )
        )
    hardware_counts = {}
    for config in configs:
        hardware_counts[config.hardware] = hardware_counts.get(config.hardware, 0) + 1
    ambiguous = sorted(
        config.name
        for config in configs
        if hardware_counts.get(config.hardware, 0) > 1 and not config.mi_did
    )
    if ambiguous:
        raise RuntimeError(
            "XIAOAI_LOCAL_DEVICES requires mi_did when hardware is repeated: "
            + ", ".join(ambiguous)
        )
    return tuple(configs)


class XiaoAIByteBuffer:
    """Byte-accounted, bounded single-consumer buffer."""

    def __init__(self, *, max_bytes: int, prebuffer_bytes: int):
        self.max_bytes = max(4096, int(max_bytes))
        self.prebuffer_bytes = min(self.max_bytes, max(1, int(prebuffer_bytes)))
        self.buffered_bytes = 0
        self.items = deque()
        self.condition = asyncio.Condition()
        self.prebuffer_ready = asyncio.Event()
        self.closed = False
        self.aborted = False

    async def put(self, data: bytes) -> bool:
        value = bytes(data)
        if not value:
            return True
        async with self.condition:
            while (
                not self.closed
                and not self.aborted
                and self.buffered_bytes + len(value) > self.max_bytes
            ):
                await self.condition.wait()
            if self.closed or self.aborted:
                return False
            self.items.append(value)
            self.buffered_bytes += len(value)
            if self.buffered_bytes >= self.prebuffer_bytes:
                self.prebuffer_ready.set()
            self.condition.notify_all()
            return True

    async def get(self) -> Optional[bytes]:
        async with self.condition:
            while not self.items and not self.closed and not self.aborted:
                await self.condition.wait()
            if self.aborted:
                return None
            if self.items:
                value = self.items.popleft()
                self.buffered_bytes -= len(value)
                self.condition.notify_all()
                return value
            return None

    async def finish(self) -> None:
        async with self.condition:
            self.closed = True
            self.prebuffer_ready.set()
            self.condition.notify_all()

    async def abort(self) -> None:
        async with self.condition:
            self.aborted = True
            self.closed = True
            self.items.clear()
            self.buffered_bytes = 0
            self.prebuffer_ready.set()
            self.condition.notify_all()


@dataclass(slots=True)
class XiaoAIPlayback:
    playback_id: str
    epoch: int
    buffer: XiaoAIByteBuffer
    claimed: bool = False
    consumer_started: asyncio.Event = field(default_factory=asyncio.Event)
    consumer_done: asyncio.Event = field(default_factory=asyncio.Event)
    consumer_failed: asyncio.Event = field(default_factory=asyncio.Event)
    consumer_error: Optional[str] = None

    async def put_audio(self, data: bytes) -> bool:
        return await self.buffer.put(data)

    async def finish(self) -> None:
        await self.buffer.finish()

    async def abort(self) -> None:
        await self.buffer.abort()


class XiaoAIAudioServer:
    def __init__(self, config: XiaoAIConfig):
        self.config = config
        self.public_host = ""
        self.playbacks: dict[str, XiaoAIPlayback] = {}
        self.runner = None
        self.site = None

    async def start(self):
        self.public_host = _discover_lan_ip()
        app = aiohttp_web.Application()  # pyright: ignore[reportAttributeAccessIssue, reportOptionalMemberAccess, reportArgumentType]
        app.router.add_get("/xiaoai/audio/{playback_id}", self._handle_audio)
        self.runner = aiohttp_web.AppRunner(app, access_log=None)  # pyright: ignore[reportAttributeAccessIssue, reportOptionalMemberAccess, reportArgumentType]
        await self.runner.setup()
        self.site = aiohttp_web.TCPSite(  # pyright: ignore[reportAttributeAccessIssue, reportOptionalMemberAccess, reportArgumentType]
            self.runner, self.config.audio_bind_host, self.config.audio_port
        )
        await self.site.start()

    async def stop(self):
        for playback in list(self.playbacks.values()):
            await playback.abort()
        self.playbacks.clear()
        if self.runner is not None:
            await self.runner.cleanup()
            self.runner = self.site = None

    def create_playback(self, epoch: int) -> tuple[XiaoAIPlayback, str]:
        playback_id = secrets.token_urlsafe(24)
        playback = XiaoAIPlayback(
            playback_id,
            epoch,
            XiaoAIByteBuffer(
                max_bytes=self.config.audio_max_buffer_bytes,
                prebuffer_bytes=self.config.audio_prebuffer_bytes,
            ),
        )
        self.playbacks[playback_id] = playback
        url = f"http://{self.public_host}:{self.config.audio_port}/xiaoai/audio/{playback_id}"
        return playback, url

    def unregister(self, playback: Optional[XiaoAIPlayback]):
        if playback and self.playbacks.get(playback.playback_id) is playback:
            self.playbacks.pop(playback.playback_id, None)

    async def _handle_audio(self, request):
        playback = self.playbacks.get(request.match_info.get("playback_id", ""))
        if playback is None or playback.claimed:
            raise aiohttp_web.HTTPNotFound()  # pyright: ignore[reportAttributeAccessIssue, reportOptionalMemberAccess, reportArgumentType]
        playback.claimed = True
        playback.consumer_started.set()
        response = aiohttp_web.StreamResponse(  # pyright: ignore[reportAttributeAccessIssue, reportOptionalMemberAccess, reportArgumentType]
            headers={
                "Content-Type": "audio/mpeg",
                "Cache-Control": "no-store",
                "Pragma": "no-cache",
                "Connection": "close",
                "X-Content-Type-Options": "nosniff",
            }
        )
        await response.prepare(request)
        try:
            while True:
                chunk = await playback.buffer.get()
                if chunk is None:
                    break
                await response.write(chunk)
            try:
                await response.write_eof()
            except (ConnectionError, RuntimeError):
                # ``write_eof`` may surface a low-level BrokenPipeError as the
                # built-in ConnectionError("Connection lost") after the
                # Xiaomi client has already closed the audio stream.
                pass
            return response
        except (ConnectionResetError, aiohttp.ClientConnectionResetError) as exc:  # pyright: ignore[reportAttributeAccessIssue, reportOptionalMemberAccess, reportArgumentType]
            # The Xiaomi speaker may close the HTTP stream as soon as it has
            # enough audio or when playback is replaced. This is an expected
            # client disconnect, so consume it here instead of letting aiohttp
            # emit an "Error handling request" traceback.
            playback.consumer_error = str(exc) or "Xiaomi audio HTTP connection reset"
            playback.consumer_failed.set()
            await playback.abort()
            _audio_log.debug(
                "Xiaomi audio client disconnected: playback_id=%s epoch=%d error=%s",
                playback.playback_id,
                playback.epoch,
                playback.consumer_error,
            )
            return response
        except asyncio.CancelledError:
            if not playback.buffer.closed:
                playback.consumer_error = "Xiaomi audio HTTP handler cancelled"
                playback.consumer_failed.set()
                await playback.abort()
            raise
        except Exception as exc:
            playback.consumer_error = str(exc)
            playback.consumer_failed.set()
            await playback.abort()
            raise
        finally:
            playback.consumer_done.set()


class XiaoAIContinuousMP3Encoder:
    """Many Edge-TTS segments -> one continuous MP3 bitstream."""

    def __init__(self, playback: XiaoAIPlayback, config: XiaoAIConfig):
        self.playback = playback
        self.config = config
        self.encoder = None
        self.stdout_task = None
        self.active_decoder = None
        self.aborted = False
        self.pcm_bytes_written = 0

    @property
    def audio_duration_seconds(self) -> float:
        # s16le, 24 kHz, mono = 48,000 bytes per second.
        return self.pcm_bytes_written / 48000.0

    async def start(self):
        self.encoder = await _create_ffmpeg_subprocess_async(
            "-hide_banner",
            "-loglevel",
            "error",
            "-f",
            "s16le",
            "-ar",
            "24000",
            "-ac",
            "1",
            "-i",
            "pipe:0",
            "-c:a",
            "libmp3lame",
            "-b:a",
            self.config.mp3_bitrate,
            "-write_xing",
            "0",
            "-id3v2_version",
            "0",
            "-flush_packets",
            "1",
            "-f",
            "mp3",
            "pipe:1",
            stdin=asyncio.subprocess.PIPE,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )
        if (
            self.encoder.stdin is None
            or self.encoder.stdout is None
            or self.encoder.stderr is None
        ):
            self.encoder.kill()
            await self.encoder.wait()
            self.encoder = None
            raise RuntimeError("ffmpeg encoder did not expose stdin/stdout/stderr")
        self.stdout_task = asyncio.create_task(self._pump_encoder_stdout())

    async def _pump_encoder_stdout(self):
        encoder = self.encoder
        if encoder is None or encoder.stdout is None:
            raise RuntimeError("ffmpeg encoder stdout is unavailable")
        while True:
            chunk = await encoder.stdout.read(16384)
            if not chunk:
                return
            if not await self.playback.put_audio(chunk):
                return

    async def write_edge_segment(self, text: str, *, voice: str, rate: str, is_current):
        if self.aborted or not is_current():
            return False
        decoder = await _create_ffmpeg_subprocess_async(
            "-hide_banner",
            "-loglevel",
            "error",
            "-i",
            "pipe:0",
            "-f",
            "s16le",
            "-ar",
            "24000",
            "-ac",
            "1",
            "pipe:1",
            stdin=asyncio.subprocess.PIPE,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )
        if decoder.stdin is None or decoder.stdout is None or decoder.stderr is None:
            decoder.kill()
            await decoder.wait()
            raise RuntimeError("ffmpeg decoder did not expose stdin/stdout/stderr")
        encoder = self.encoder
        if encoder is None or encoder.stdin is None:
            decoder.kill()
            await decoder.wait()
            raise RuntimeError("ffmpeg encoder stdin is unavailable")
        decoder_stdin = decoder.stdin
        decoder_stdout = decoder.stdout
        decoder_stderr = decoder.stderr
        encoder_stdin = encoder.stdin
        self.active_decoder = decoder

        async def feed_decoder():
            communicate = edge_tts.Communicate(text, voice=voice, rate=rate)
            async for event in communicate.stream():
                if self.aborted or not is_current():
                    raise asyncio.CancelledError
                if event.get("type") == "audio" and event.get("data"):
                    data = event.get("data")
                    if data is None:
                        continue
                    decoder_stdin.write(data)
                    await decoder_stdin.drain()
            decoder_stdin.close()

        async def pump_pcm():
            while True:
                pcm = await decoder_stdout.read(32768)
                if not pcm:
                    return
                if self.aborted or not is_current():
                    raise asyncio.CancelledError
                encoder_stdin.write(pcm)
                await encoder_stdin.drain()
                self.pcm_bytes_written += len(pcm)

        try:
            await asyncio.gather(feed_decoder(), pump_pcm())
            return_code = await decoder.wait()
            if return_code != 0:
                error = (await decoder_stderr.read()).decode(errors="replace")
                raise RuntimeError(f"Edge-TTS segment decoder failed: {error.strip()}")
            return True
        finally:
            self.active_decoder = None
            if decoder.returncode is None:
                decoder.terminate()
                try:
                    await asyncio.wait_for(decoder.wait(), timeout=1.0)
                except asyncio.TimeoutError:
                    decoder.kill()
                    await decoder.wait()

    async def finish(self):
        if self.aborted:
            return
        if self.encoder is None:
            await self.playback.finish()
            return
        if self.encoder.stdin is not None and not self.encoder.stdin.is_closing():
            self.encoder.stdin.close()
            try:
                await self.encoder.stdin.wait_closed()
            except (BrokenPipeError, ConnectionResetError):
                pass
        return_code = await self.encoder.wait()
        if self.stdout_task is not None:
            await self.stdout_task
        if return_code != 0:
            encoder_stderr = self.encoder.stderr
            if encoder_stderr is None:
                raise RuntimeError("Continuous MP3 encoder failed without stderr")
            error = (await encoder_stderr.read()).decode(errors="replace")
            raise RuntimeError(f"Continuous MP3 encoder failed: {error.strip()}")
        await self.playback.finish()

    async def abort(self):
        self.aborted = True
        for process in (self.active_decoder, self.encoder):
            if process is not None and process.returncode is None:
                process.terminate()
        for process in (self.active_decoder, self.encoder):
            if process is not None and process.returncode is None:
                try:
                    await asyncio.wait_for(process.wait(), timeout=1.0)
                except asyncio.TimeoutError:
                    process.kill()
                    await process.wait()
        if self.stdout_task is not None and not self.stdout_task.done():
            self.stdout_task.cancel()
            await asyncio.gather(self.stdout_task, return_exceptions=True)
        await self.playback.abort()


@dataclass(slots=True)
class XiaoAIConfig:
    enabled: bool = XIAOAI_ENABLED
    name: str = "default"
    account: str = field(default_factory=lambda: os.getenv("MI_USER", "").strip())
    local_ip: str = field(default_factory=lambda: _xiaoai_local_endpoint()[0])
    local_token: str = field(default_factory=lambda: _xiaoai_local_endpoint()[1])
    local_timeout: float = field(
        default_factory=lambda: max(
            0.1, float(os.getenv("XIAOAI_LOCAL_TIMEOUT", "0.8"))
        )
    )
    local_retries: int = field(
        default_factory=lambda: max(1, int(os.getenv("XIAOAI_LOCAL_RETRIES", "2")))
    )
    local_status_poll_interval: float = field(
        default_factory=lambda: max(
            0.1, float(os.getenv("XIAOAI_LOCAL_STATUS_POLL_INTERVAL", "0.25"))
        )
    )
    local_status_stale_after: float = field(
        default_factory=lambda: max(
            0.5, float(os.getenv("XIAOAI_LOCAL_STATUS_STALE_AFTER", "1.5"))
        )
    )
    local_pause_confirm_timeout: float = field(
        default_factory=lambda: max(
            0.5, float(os.getenv("XIAOAI_LOCAL_PAUSE_CONFIRM_TIMEOUT", "3.0"))
        )
    )
    password: str = field(default_factory=lambda: os.getenv("MI_PASS", "").strip())
    hardware: str = field(
        default_factory=lambda: os.getenv("XIAOAI_HARDWARE", "LX06").strip()
    )
    mi_did: str = field(default_factory=lambda: os.getenv("MI_DID", "").strip())
    wakeup_mode: str = field(
        default_factory=lambda: (
            os.getenv("XIAOAI_WAKEUP_MODE", "directive").strip().lower()
        )
    )
    wakeup_command_override: str = field(
        default_factory=lambda: os.getenv("XIAOAI_WAKEUP_COMMAND", "").strip()
    )
    wakeup_args_override: str = field(
        default_factory=lambda: os.getenv("XIAOAI_WAKEUP_ARGS", "").strip()
    )
    keywords: tuple[str, ...] = field(
        default_factory=lambda: _env_csv("XIAOAI_KEYWORDS", "帮我,请")
    )
    trigger_without_keyword: bool = field(
        default_factory=lambda: os.getenv("XIAOAI_TRIGGER_WITHOUT_KEYWORD", "1") == "1"
    )
    native_keywords: tuple[str, ...] = field(
        default_factory=lambda: _env_csv(
            "XIAOAI_NATIVE_KEYWORDS",
            "天气,时间,几点,现在,星期几,前天,昨天,今天,明天,后天",
        )
    )
    native_play_start_timeout: float = field(
        default_factory=lambda: max(
            0.0, float(os.getenv("XIAOAI_NATIVE_PLAY_START_TIMEOUT", "3.0"))
        )
    )
    stop_phrases: tuple[str, ...] = field(
        default_factory=lambda: _env_csv(
            "XIAOAI_STOP_PHRASES", "停止回答,停止,停下,停一下"
        )
    )
    new_conversation: tuple[str, ...] = field(
        default_factory=lambda: _env_csv(
            "XIAOAI_NEW_CONVERSATION",
            "新建对话,新对话,新会话,清空上下文,换个话题,重新开始",
        )
    )
    prompt: str = field(
        default_factory=lambda: os.getenv(
            "XIAOAI_SYSTEM_PROMPT", "请简洁回答，只输出适合语音朗读的文字。"
        ).strip()
    )
    model: str = field(
        default_factory=lambda: os.getenv("XIAOAI_MODEL", "LLM:doubao").strip()
    )
    voice: str = field(default_factory=lambda: os.getenv("XIAOAI_VOICE", "zh").strip())
    speed: float = field(
        default_factory=lambda: float(os.getenv("XIAOAI_TTS_SPEED", "1.0"))
    )
    max_tokens: int = field(
        default_factory=lambda: int(os.getenv("XIAOAI_MAX_TOKENS", "500"))
    )
    temperature: float = field(
        default_factory=lambda: float(os.getenv("XIAOAI_TEMPERATURE", "0.3"))
    )
    poll_interval: float = field(
        default_factory=lambda: float(os.getenv("XIAOAI_POLL_INTERVAL", "1.0"))
    )
    poll_debug: bool = field(default_factory=lambda: VE_XIAOAI_LOG_DEBUG)
    poll_log_every: int = field(
        default_factory=lambda: max(1, int(os.getenv("XIAOAI_POLL_LOG_EVERY", "60")))
    )
    poll_min_interval: float = field(
        default_factory=lambda: max(
            0.08, float(os.getenv("XIAOAI_POLL_MIN_INTERVAL", "0.10"))
        )
    )
    poll_error_backoff_max: float = field(
        default_factory=lambda: max(
            1.0, float(os.getenv("XIAOAI_POLL_ERROR_BACKOFF_MAX", "30"))
        )
    )
    poll_auth_recovery_cooldown: float = field(
        default_factory=lambda: max(
            5.0, float(os.getenv("XIAOAI_POLL_AUTH_RECOVERY_COOLDOWN", "60"))
        )
    )
    poll_auth_recovery_max_attempts: int = field(
        default_factory=lambda: max(
            1, int(os.getenv("XIAOAI_POLL_AUTH_RECOVERY_MAX_ATTEMPTS", "2"))
        )
    )
    query_debounce_seconds: float = field(
        default_factory=lambda: max(
            0.5, float(os.getenv("XIAOAI_QUERY_DEBOUNCE_SECONDS", "4.0"))
        )
    )
    wakeup_suppress_seconds: float = field(
        default_factory=lambda: max(
            0.0, float(os.getenv("XIAOAI_WAKEUP_SUPPRESS_SECONDS", "0"))
        )
    )
    # Model answers: local duration is primary; MiNA status is a bounded
    # tail confirmation before player_stop/wakeup. Native answers retain their
    # separate XIAOAI_NATIVE_* start/end detection path.
    playback_drain_margin: float = field(
        default_factory=lambda: max(
            0.0, float(os.getenv("XIAOAI_PLAYBACK_DRAIN_MARGIN", "0.25"))
        )
    )
    playback_drain_max: float = field(
        default_factory=lambda: max(
            5.0, float(os.getenv("XIAOAI_PLAYBACK_DRAIN_MAX", "180"))
        )
    )
    playback_status_poll_interval: float = field(
        default_factory=lambda: max(
            0.1, float(os.getenv("XIAOAI_PLAYBACK_STATUS_POLL_INTERVAL", "0.15"))
        )
    )
    playback_status_max_wait: float = field(
        default_factory=lambda: max(
            0.0, float(os.getenv("XIAOAI_PLAYBACK_STATUS_MAX_WAIT", "4.0"))
        )
    )
    playback_idle_confirmations: int = field(
        default_factory=lambda: max(
            1, int(os.getenv("XIAOAI_PLAYBACK_IDLE_CONFIRMATIONS", "1"))
        )
    )
    playback_tail_guard: float = field(
        default_factory=lambda: max(
            0.0, float(os.getenv("XIAOAI_PLAYBACK_TAIL_GUARD", "1"))
        )
    )
    player_status_debug: bool = field(default_factory=lambda: VE_XIAOAI_LOG_DEBUG)
    audio_bind_host: str = field(
        default_factory=lambda: os.getenv("XIAOAI_AUDIO_BIND_HOST", "0.0.0.0").strip()
    )
    audio_port: int = field(
        default_factory=lambda: int(os.getenv("XIAOAI_AUDIO_PORT", "8050"))
    )
    audio_max_buffer_bytes: int = field(
        default_factory=lambda: int(
            os.getenv("XIAOAI_AUDIO_MAX_BUFFER_BYTES", "524288")
        )
    )
    audio_prebuffer_bytes: int = field(
        default_factory=lambda: int(os.getenv("XIAOAI_AUDIO_PREBUFFER_BYTES", "12288"))
    )
    prebuffer_timeout: float = field(
        default_factory=lambda: max(
            0.1, float(os.getenv("XIAOAI_PREBUFFER_TIMEOUT", "20"))
        )
    )
    prebuffer_audio_retries: int = field(
        default_factory=lambda: max(
            0, int(os.getenv("XIAOAI_PREBUFFER_AUDIO_RETRIES", "1"))
        )
    )
    prebuffer_retry_delay: float = field(
        default_factory=lambda: max(
            0.0, float(os.getenv("XIAOAI_PREBUFFER_RETRY_DELAY", "0.5"))
        )
    )
    audio_connect_timeout: float = field(
        default_factory=lambda: float(os.getenv("XIAOAI_AUDIO_CONNECT_TIMEOUT", "10"))
    )
    playback_timeout: float = field(
        default_factory=lambda: float(os.getenv("XIAOAI_PLAYBACK_TIMEOUT", "300"))
    )
    speech_queue_size: int = field(
        default_factory=lambda: int(os.getenv("XIAOAI_SPEECH_QUEUE_SIZE", "6"))
    )
    first_speech_chars: int = field(
        default_factory=lambda: int(os.getenv("XIAOAI_FIRST_SPEECH_CHARS", "18"))
    )
    speech_target_chars: int = field(
        default_factory=lambda: int(os.getenv("XIAOAI_SPEECH_TARGET_CHARS", "42"))
    )
    speech_max_chars: int = field(
        default_factory=lambda: int(os.getenv("XIAOAI_SPEECH_MAX_CHARS", "96"))
    )
    history_turns: int = field(
        default_factory=lambda: int(os.getenv("XIAOAI_HISTORY_TURNS", "6"))
    )
    tavily_tool_enabled: bool = field(
        default_factory=lambda: os.getenv("XIAOAI_TAVILY_TOOL_ENABLED", "1") == "1"
    )
    tavily_tool_max_results: int = field(
        default_factory=lambda: max(
            1,
            min(
                TAVILY_MAX_RESULTS,
                int(os.getenv("XIAOAI_TAVILY_TOOL_MAX_RESULTS", "3")),
            ),
        )
    )
    tavily_tool_timeout: float = field(
        default_factory=lambda: max(
            1.0, float(os.getenv("XIAOAI_TAVILY_TOOL_TIMEOUT", "30"))
        )
    )
    mp3_bitrate: str = field(
        default_factory=lambda: os.getenv("XIAOAI_MP3_BITRATE", "64k").strip()
    )

    @property
    def hardware_profile(self) -> dict:
        return XIAOAI_HARDWARE_PROFILES.get(
            self.hardware.upper(),
            XIAOAI_DEFAULT_PROFILE,
        )

    @property
    def wakeup_action(self) -> tuple[tuple[int, int], list, str]:
        mode = self.wakeup_mode
        if mode not in ("directive", "miot"):
            raise ValueError("XIAOAI_WAKEUP_MODE must be 'directive' or 'miot'")
        command = _parse_xiaoai_command(self.wakeup_command_override)
        if command is None:
            command = self.hardware_profile.get(mode)
        if command is None:
            raise RuntimeError(
                f"No {mode} wakeup command for hardware {self.hardware!r}; "
                "set XIAOAI_WAKEUP_COMMAND explicitly"
            )
        default_args = [XIAOAI_WAKEUP_KEYWORD, 0] if mode == "directive" else []
        args = _parse_xiaoai_args(self.wakeup_args_override, default_args)
        return command, args, mode

    @property
    def directive_fallback_action(self) -> Optional[tuple[tuple[int, int], list, str]]:
        # An explicit wakeup-command override describes one exact action and
        # therefore disables implicit profile fallback.
        if self.wakeup_command_override or self.wakeup_mode != "miot":
            return None
        command = self.hardware_profile.get("directive")
        if command is None:
            return None
        args = [XIAOAI_WAKEUP_KEYWORD, 0]
        return command, args, "directive"

    @property
    def continuous_conversation_recommended(self) -> bool:
        return bool(self.hardware_profile.get("continuous_recommended", False))

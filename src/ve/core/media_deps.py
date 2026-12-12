from __future__ import annotations

from typing import (
    TYPE_CHECKING,
    Any,
    Sequence,
)
import asyncio
import logging
import os
import shutil
import subprocess
import threading
import time

import ve.core.config as _m_ve_core_config
from ve.core.config import (
    _FUNCTIONAL_LOG_LEVELS,
    _audio_log,
)

FFMPEG_BIN = os.path.expanduser("/opt/homebrew/bin/ffmpeg")

_FFMPEG_FALLBACK_CANDIDATES: tuple[str, ...] = (
    "/opt/homebrew/bin/ffmpeg",
    "/usr/local/bin/ffmpeg",
    "/usr/bin/ffmpeg",
)


def _resolve_ffmpeg_bin() -> str:
    """Resolve the live executable ffmpeg path dynamically at call time.

    Avoids pinning a versioned Homebrew Cellar path via `os.path.realpath` at
    startup so upgrading ffmpeg while Voice Edge is running does not break
    subsequent invocations with ENOENT.
    """
    configured = os.path.expanduser(FFMPEG_BIN)
    if configured and os.path.isfile(configured) and os.access(configured, os.X_OK):
        return configured
    which_path = shutil.which("ffmpeg")
    if which_path and os.path.isfile(which_path) and os.access(which_path, os.X_OK):
        return which_path
    for candidate in _FFMPEG_FALLBACK_CANDIDATES:
        if os.path.isfile(candidate) and os.access(candidate, os.X_OK):
            return candidate
    return configured


def _run_ffmpeg_sync(
    args: Sequence[str],
    *,
    retries: int = 2,
    retry_delay: float = 0.05,
    **kwargs: Any,
) -> subprocess.CompletedProcess[Any]:
    """Run ffmpeg synchronously, re-resolving on transient FileNotFoundError (e.g. Homebrew symlink swap)."""
    for attempt in range(retries + 1):
        try:
            return subprocess.run([_resolve_ffmpeg_bin(), *args], **kwargs)
        except FileNotFoundError:
            if attempt >= retries:
                raise
            time.sleep(retry_delay)
    raise FileNotFoundError(_resolve_ffmpeg_bin())  # pragma: no cover


def _popen_ffmpeg_sync(
    args: Sequence[str],
    *,
    retries: int = 2,
    retry_delay: float = 0.05,
    **kwargs: Any,
) -> subprocess.Popen[Any]:
    """Spawn ffmpeg via Popen, re-resolving on transient FileNotFoundError."""
    for attempt in range(retries + 1):
        try:
            return subprocess.Popen([_resolve_ffmpeg_bin(), *args], **kwargs)
        except FileNotFoundError:
            if attempt >= retries:
                raise
            time.sleep(retry_delay)
    raise FileNotFoundError(_resolve_ffmpeg_bin())  # pragma: no cover


async def _create_ffmpeg_subprocess_async(
    *args: str,
    retries: int = 2,
    retry_delay: float = 0.05,
    **kwargs: Any,
) -> asyncio.subprocess.Process:
    """Spawn ffmpeg asynchronously, re-resolving on transient FileNotFoundError."""
    for attempt in range(retries + 1):
        try:
            return await asyncio.create_subprocess_exec(
                _resolve_ffmpeg_bin(), *args, **kwargs
            )
        except FileNotFoundError:
            if attempt >= retries:
                raise
            await asyncio.sleep(retry_delay)
    raise FileNotFoundError(_resolve_ffmpeg_bin())  # pragma: no cover


# 🌟 Voice Aliases Mapping
VOICE_ALIASES = {
    # English
    "en": "en-US-AriaNeural",
    "en-f": "en-US-AriaNeural",
    "en_m": "en-US-GuyNeural",
    "en-m": "en-US-GuyNeural",
    "alloy": "en-US-AriaNeural",
    "echo": "en-US-GuyNeural",
    "fable": "en-GB-SoniaNeural",
    "onyx": "en-US-ChristopherNeural",
    "nova": "en-US-JennyNeural",
    "shimmer": "en-US-AvaNeural",
    # Chinese
    "zh": "zh-CN-XiaoxiaoNeural",
    "zh-f": "zh-CN-XiaoxiaoNeural",
    "zh_m": "zh-CN-YunxiNeural",
    "zh-m": "zh-CN-YunxiNeural",
    # Japanese
    "ja": "ja-JP-NanamiNeural",
    "ja-f": "ja-JP-NanamiNeural",
    "ja_m": "ja-JP-KeitaNeural",
    "ja-m": "ja-JP-KeitaNeural",
}

VLM_NO_TOOL_SYSTEM_GUARD = """
You are running in plain chat mode only.

Critical rules:
- You do not have access to tools.
- Never call tools.
- Never output tool calls.
- Never output special protocol tokens such as <|tool_call>, <tool_call|>, <|channel>, <channel|>.
- Never output internal channels such as thought, analysis, or tool.
- If asked to edit code, explain the change and show the relevant code snippet directly.
- Do not simulate reading files. If file contents are needed, ask the user to provide them.
- Output only the final answer visible to the user.
""".strip()

logging.basicConfig(
    level=logging.INFO,
    format="%(levelname)s:%(name)s:%(message)s [line %(lineno)d] %(asctime)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)

# sounddevice 是在下面的看门狗线程里运行时导入并赋值给模块级变量 `sd` 的，静态类型
# 检查器因此把 `sd` 看成普通变量，`-> sd.InputStream` 之类注解会报
# reportInvalidTypeForm。给类型检查器一个【独立、绝不在运行时被重新赋值】的模块别名
# `_sd_typing`(不能复用 `sd`，否则与下面的运行时 `sd = ...` 赋值同名冲突，静态检查器仍
# 把它判成变量)。因文件顶部有 `from __future__ import annotations`，注解是惰性字符串，
# 运行时永不求值，故 `-> _sd_typing.InputStream` 在运行时零副作用、也不需要真正导入。
if TYPE_CHECKING:
    pass

# sounddevice 导入时会立即调用 Pa_Initialize(触碰 CoreAudio)。若 HAL 因异常退出残留
# 而卡死(典型: 旧实例在清理中途被杀), 该导入会无限挂起且没有任何日志 —— 表现为
# “应用启动后无输出、0% CPU、杀不掉也查不到原因”。
# 用看门狗线程限时: 超时则向 stderr 打出明确修复指引并退出, launchd KeepAlive 会
# 自动重试; HAL 恢复(如 sudo killall coreaudiod)后即正常启动。
_VE_SOUNDDEVICE_IMPORT_TIMEOUT = float(
    os.environ.get("VE_SOUNDDEVICE_IMPORT_TIMEOUT", "25")
)

_sd_import_result: dict = {}


def _ve_sd_import_worker() -> None:
    try:
        import sounddevice as _sd

        _sd_import_result["sd"] = _sd
    except BaseException as exc:  # 导入失败要原样上抛
        _sd_import_result["error"] = exc


# Runtime lazy import: use Any because the module is populated dynamically by the
# watchdog thread; Optional would incorrectly flag every post-initialization access.
sd: Any = None


def _initialize_sounddevice() -> None:
    """Import sounddevice only after main() has selected the runtime command."""
    global sd
    if sd is not None:
        return
    _sd_import_result.clear()
    import_thread = threading.Thread(
        target=_ve_sd_import_worker,
        name="sounddevice-import",
        daemon=True,
    )
    import_thread.start()
    import_thread.join(timeout=_VE_SOUNDDEVICE_IMPORT_TIMEOUT)
    if "sd" in _sd_import_result:
        sd = _sd_import_result["sd"]
        return
    if "error" in _sd_import_result:
        raise _sd_import_result["error"]
    raise RuntimeError(
        "sounddevice import exceeded %.0fs; CoreAudio HAL may be stuck. "
        "Run 'sudo killall coreaudiod' and restart Voice Edge."
        % _VE_SOUNDDEVICE_IMPORT_TIMEOUT
    )


def _validate_ffmpeg_runtime() -> None:
    ffmpeg_bin = _resolve_ffmpeg_bin()
    if not (os.path.isfile(ffmpeg_bin) and os.access(ffmpeg_bin, os.X_OK)):
        raise RuntimeError(
            "ffmpeg was not found or is not executable: "
            f"{ffmpeg_bin}. Update FFMPEG_BIN in the configuration section "
            "to the correct executable path."
        )


def _configure_functional_log_levels() -> None:
    for functional_log, debug_enabled in _FUNCTIONAL_LOG_LEVELS:
        functional_log.setLevel(logging.DEBUG if debug_enabled else logging.INFO)


def _ve_update_input_device_ids(event):
    """用 route-monitor 事件里的 input_device_ids 刷新已知输入设备集合, 并在"上次刷新过的
    输入设备已不在表中"时失效去重标记。

    向后兼容: 仅当事件确实带 input_device_ids(list)时才动作。旧版 Swift 二进制不带该字段
    -> Python 不更新集合、不做移除判定, 退回既有 default_input=None 兜底路径。
    (若字段缺失就把集合当空, 会让 `标记 not in 空集` 恒真 -> 每个 devices 事件都重置,
    过度失效反而更糟, 故必须以字段存在为前提。)
    """
    pass
    pass
    raw = event.get("input_device_ids")
    if not isinstance(raw, list):
        return
    try:
        ids = frozenset(int(x) for x in raw)
    except (TypeError, ValueError):
        _audio_log.debug("route-monitor input_device_ids not all ints: %r", raw)
        return
    _m_ve_core_config._AUDIO_INPUT_DEVICE_IDS = ids
    # 二进制确实在发该字段 -> 允许把"空集"当权威"无麦"信号(sticky, 进程内不回退)。
    _m_ve_core_config._AUDIO_INPUT_DEVICE_IDS_SEEN = True
    if (
        _m_ve_core_config._VE_LAST_REFRESHED_INPUT_ID is not None
        and _m_ve_core_config._VE_LAST_REFRESHED_INPUT_ID not in ids
    ):
        # 标记的输入设备已不在设备表 -> 它真的被移除了(不是同设备 profile 抖动)。失效
        # 去重标记, 使其重连必强制刷新一次露出新麦。这条比 default_input=None 兜底更可靠:
        # CoreAudio 属性监听回调会合并, 快速断开重连时中间的 None 中间态可能根本不回调,
        # 而 devices 事件是更可靠的移除信号。
        _ve_note_input_device_removed()


def _ve_note_input_device_removed():
    """输入设备移除(CoreAudio 报告 default input 为 None)时, 让"上次已为哪个输入 id
    刷新过"的去重标记失效。

    Bug: 关耳机时 default_input 事件带 input_id=None, 而 _schedule/route 分支的
    `if input_id is not None` 守卫使 AUDIO_ROUTE_LAST_INPUT_ID 残留上次的旧值(如 165)。
    重连中间态若 nudge 读到该残留值, 又恰等于 _VE_LAST_REFRESHED_INPUT_ID(165), 就被
    误判为"同一设备 profile 抖动"而不刷新 -> 新麦进不了 PortAudio 表 -> KWS 不恢复。
    "移除即忘记": 设备一旦移除就清掉去重标记, 使任何重连都会强制刷新一次露出新麦。
    profile 抖动不会触发本函数(抖动的 input_id 非 None), 故不影响抖动不打断 KWS。
    """
    pass
    if _m_ve_core_config._VE_LAST_REFRESHED_INPUT_ID is not None:
        _audio_log.warning(
            "Voice chat: input device removed; reset refresh dedup marker (was id=%r)",
            _m_ve_core_config._VE_LAST_REFRESHED_INPUT_ID,
        )
        _m_ve_core_config._VE_LAST_REFRESHED_INPUT_ID = None


PORTAUDIO_LIFECYCLE_LOCK = threading.RLock()

# PortAudio abort/stop/close 的超时上限(秒)。蓝牙耳机连接/移除/profile 切换瞬间, 这些
# 调用可能在 PortAudio C 层永久阻塞; 超时即放弃并泄漏该流, 避免焊死调用线程。正常关闭
# 远快于此值。
_PA_CLOSE_TIMEOUT = max(0.5, float(os.getenv("VE_PA_CLOSE_TIMEOUT", "2.0")))


def _pa_call_with_timeout(fn, *, timeout, label):
    """在带超时的 daemon 线程里执行一个可能阻塞的 PortAudio 调用(abort/stop/close)。

    蓝牙设备连接/移除/profile 切换瞬间, 对相关设备流调
    Pa_AbortStream / Pa_StopStream / Pa_CloseStream 可能在 PortAudio C 层永久阻塞, 而
    Python 无法中断已进入的 C 调用。若在 owner(TTS 消费者)或 KWS 线程里直接调, 会把整个
    线程焊死 -> 恢复停摆、KWS 不监听、连退出都不干净。

    这里把该调用丢到一次性 daemon 线程执行, 调用方 join(timeout):
      - 正常: 及时完成, 返回 True。
      - 超时: 放弃等待, 返回 False; 该流对象被"泄漏"(不再触碰, 留待进程退出或下次
        PortAudio terminate/reinit 统一清理)。代价是短暂多占一个句柄, 但换来绝不焊死
        调用线程 —— 恢复与 KWS 得以继续推进。
    """
    done = threading.Event()

    def _runner():
        try:
            fn()
        except Exception as exc:
            _audio_log.debug("PortAudio call %s raised: %r", label, exc)
        finally:
            done.set()

    threading.Thread(target=_runner, name="PaBlockingCall", daemon=True).start()
    if done.wait(timeout=timeout):
        return True
    _audio_log.error(
        "PortAudio call %s did not return within %.1fs; abandoning (stream leaked)",
        label,
        timeout,
    )
    return False

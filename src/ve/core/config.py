from __future__ import annotations

from typing import (
    Any,
    Optional,
)
from pathlib import Path
import asyncio
import concurrent.futures
import json
import logging
import math
import mmap
import numpy as np
import os
import queue
import re
import shutil
import threading
import time

from ve.core.paths import project_root


# 日志开关(提前解析为模块级常量, 供下方 logging 配置区引用; 只依赖已导入的 os)。
# 详细分组说明见上方登记表与 logging 配置区。
def _ve_env_flag(name: str, default: str = "0") -> bool:
    return os.getenv(name, default).strip().lower() in {"1", "true", "yes", "on"}


VE_APP_LOG_DEBUG = _ve_env_flag("VE_APP_LOG_DEBUG")

VE_AUTH_LOG_DEBUG = _ve_env_flag("VE_AUTH_LOG_DEBUG")

VE_AUDIO_LOG_DEBUG = _ve_env_flag("VE_AUDIO_LOG_DEBUG")

VE_DEEPSEEK_LOG_DEBUG = _ve_env_flag("VE_DEEPSEEK_LOG_DEBUG")

VE_DEEPSEEK_LOG_STREAM_CHUNKS = _ve_env_flag(
    "VE_DEEPSEEK_LOG_STREAM_CHUNKS",
    "1" if VE_DEEPSEEK_LOG_DEBUG else "0",
)

VE_DEEPSEEK_LOG_PAGE_CONSOLE = _ve_env_flag(
    "VE_DEEPSEEK_LOG_PAGE_CONSOLE",
    "1" if VE_DEEPSEEK_LOG_DEBUG else "0",
)

VE_DICTATION_LOG_DEBUG = _ve_env_flag("VE_DICTATION_LOG_DEBUG")

VE_DOUBAO_LOG_DEBUG = _ve_env_flag("VE_DOUBAO_LOG_DEBUG")

VE_EMBEDDING_LOG_DEBUG = _ve_env_flag("VE_EMBEDDING_LOG_DEBUG")

VE_GEMINI_LOG_DEBUG = _ve_env_flag("VE_GEMINI_LOG_DEBUG")

VE_HTTP_LOG_DEBUG = _ve_env_flag("VE_HTTP_LOG_DEBUG")

VE_HUD_LOG_DEBUG = _ve_env_flag("VE_HUD_LOG_DEBUG")

VE_KEYBOARD_LOG_DEBUG = _ve_env_flag("VE_KEYBOARD_LOG_DEBUG")

VE_KWS_LOG_DEBUG = _ve_env_flag("VE_KWS_LOG_DEBUG")

VE_LLM_LOG_DEBUG = _ve_env_flag("VE_LLM_LOG_DEBUG")

VE_M365_LOG_DEBUG = _ve_env_flag("VE_M365_LOG_DEBUG")

VE_M365_LOG_RELAY_TRACE = _ve_env_flag(
    "VE_M365_LOG_RELAY_TRACE",
    "1" if VE_M365_LOG_DEBUG else "0",
)

VE_M365_LOG_ATTACHMENT = _ve_env_flag(
    "VE_M365_LOG_ATTACHMENT",
    "1" if VE_M365_LOG_DEBUG else "0",
)

VE_MEMORY_LOG_DEBUG = _ve_env_flag("VE_MEMORY_LOG_DEBUG")

VE_QWEN_LOG_DEBUG = _ve_env_flag("VE_QWEN_LOG_DEBUG")

VE_RERANK_LOG_DEBUG = _ve_env_flag("VE_RERANK_LOG_DEBUG")

VE_SHUTDOWN_LOG_DEBUG = _ve_env_flag("VE_SHUTDOWN_LOG_DEBUG")

VE_TRANSCRIPTION_LOG_DEBUG = _ve_env_flag("VE_TRANSCRIPTION_LOG_DEBUG")

VE_TTS_LOG_DEBUG = _ve_env_flag("VE_TTS_LOG_DEBUG")

VE_VLM_LOG_DEBUG = _ve_env_flag("VE_VLM_LOG_DEBUG")

VE_XIAOAI_LOG_DEBUG = _ve_env_flag("VE_XIAOAI_LOG_DEBUG")

# Functional logger namespaces are initialized before any function/class body can
# reference them. Each namespace is independently controlled by _ve_env_flag.
_app_log = logging.getLogger("voice.app")

_auth_log = logging.getLogger("voice.auth")

_audio_log = logging.getLogger("voice.audio")

_deepseek_log = logging.getLogger("voice.deepseek")

_dictation_log = logging.getLogger("voice.dictation")

_doubao_log = logging.getLogger("voice.doubao")

_embedding_log = logging.getLogger("voice.embedding")

_http_log = logging.getLogger("voice.http")

_hud_log = logging.getLogger("voice.hud")

_keyboard_log = logging.getLogger("voice.keyboard")

_kws_log = logging.getLogger("voice.kws")

_llm_log = logging.getLogger("voice.llm")

_m365_log = logging.getLogger("voice.m365")

_memory_log = logging.getLogger("voice.memory")

_qwen_log = logging.getLogger("voice.qwen")

_rerank_log = logging.getLogger("voice.rerank")

_shutdown_log = logging.getLogger("voice.shutdown")

_transcription_log = logging.getLogger("voice.transcription")

_tts_log = logging.getLogger("voice.tts")

_vlm_log = logging.getLogger("voice.vlm")

_xiaoai_log = logging.getLogger("voice.xiaoai")

_FUNCTIONAL_LOG_LEVELS = (
    (_app_log, VE_APP_LOG_DEBUG),
    (_auth_log, VE_AUTH_LOG_DEBUG),
    (_audio_log, VE_AUDIO_LOG_DEBUG),
    (_deepseek_log, VE_DEEPSEEK_LOG_DEBUG),
    (_dictation_log, VE_DICTATION_LOG_DEBUG),
    (_doubao_log, VE_DOUBAO_LOG_DEBUG),
    (_embedding_log, VE_EMBEDDING_LOG_DEBUG),
    (_http_log, VE_HTTP_LOG_DEBUG),
    (_hud_log, VE_HUD_LOG_DEBUG),
    (_keyboard_log, VE_KEYBOARD_LOG_DEBUG),
    (_kws_log, VE_KWS_LOG_DEBUG),
    (_llm_log, VE_LLM_LOG_DEBUG),
    (_m365_log, VE_M365_LOG_DEBUG),
    (_memory_log, VE_MEMORY_LOG_DEBUG),
    (_qwen_log, VE_QWEN_LOG_DEBUG),
    (_rerank_log, VE_RERANK_LOG_DEBUG),
    (_shutdown_log, VE_SHUTDOWN_LOG_DEBUG),
    (_transcription_log, VE_TRANSCRIPTION_LOG_DEBUG),
    (_tts_log, VE_TTS_LOG_DEBUG),
    (_vlm_log, VE_VLM_LOG_DEBUG),
    (_xiaoai_log, VE_XIAOAI_LOG_DEBUG),
)

VLM_APC_ENABLED = True

VLM_APC_NUM_BLOCKS = 2048

VLM_APC_BLOCK_SIZE = 16

VLM_APC_DISK_PATH = os.path.expanduser("~/.cache/mlx-vlm/caching")

VLM_APC_DISK_MAX_GB = 1


def _parse_vlm_kv_pair_env(name: str, default, *, cast):
    """Parse one KV value or a per-(key,value) pair from an environment variable."""
    raw = os.getenv(name)
    if raw is None or not raw.strip():
        return default
    parts = [part.strip() for part in raw.split(",")]
    if len(parts) not in {1, 2} or any(not part for part in parts):
        raise ValueError(f"{name} must be one value or 'key,value', got {raw!r}")
    values = tuple(cast(part) for part in parts)
    return values[0] if len(values) == 1 else values


# mlx-vlm #1807 accepts KV quantization settings per tensor. A scalar keeps the
# legacy behavior; "key,value" configures K and V independently on compatible builds.
VLM_KV_BITS = _parse_vlm_kv_pair_env(
    "VE_VLM_KV_BITS",
    3.5,
    cast=float,
)

VLM_KV_GROUP_SIZE = _parse_vlm_kv_pair_env(
    "VE_VLM_KV_GROUP_SIZE",
    None,
    cast=int,
)

VLM_QUANTIZED_KV_START = int(os.getenv("VE_VLM_QUANTIZED_KV_START", "0"))

VLM_KV_QUANT_SCHEME = os.getenv("VE_VLM_KV_QUANT_SCHEME", "turboquant").strip()

VLM_MTP_ENABLED = True

VLM_MTP_DRAFTER_BY_MODEL = {
    "mlx-community/unsloth-gemma-4-E4B-it-qat-oQ4": "mlx-community/gemma-4-E4B-it-qat-assistant-bf16",
}

VLM_MTP_DRAFT_BLOCK_SIZE = 4

AGGRESSIVE_RELEASE_AUX_ON_VLM_LOAD = True

LLM_MODEL_ID = "mlx-community/unsloth-gemma-4-E4B-it-qat-oQ4"

EMBED_MODEL_ID = "jinaai/jina-embeddings-v5-text-small-retrieval-mlx"

RERANK_MODEL_ID = "jinaai/jina-reranker-v3-mlx"

FIM_MODEL_ID = "mlx-community/Qwen2.5-Coder-7B-4bit"

DEFAULT_LLM_ALIAS = "LLM:default"

DEFAULT_EMBED_ALIAS = "embed:default"

DEFAULT_RERANK_ALIAS = "rerank:default"

DEFAULT_FIM_ALIAS = "FIM:default"

# -----------------------------------------------------------------------------
# OpenRouter relay/provider configuration
# -----------------------------------------------------------------------------
# The only OpenRouter setting read from the environment is VE_OPENROUTER_API_KEYS.
# It accepts a JSON string array, a comma-separated list, or newline-separated keys.
# All other OpenRouter behavior is configured by the constants below.
OPENROUTER_BASE_URL = "https://openrouter.ai/api/v1"

OPENROUTER_MODEL_PREFIX = "openrouter:"

OPENROUTER_ALTERNATE_MODEL_PREFIX = "openrouter/"

OPENROUTER_DEFAULT_MODEL = "z-ai/glm-5.2:free"

OPENROUTER_MODEL_CAPABILITIES: dict[str, frozenset[str]] = {
    "z-ai/glm-5.2:free": frozenset(
        {"chat", "completions", "stream", "tools", "reasoning"}
    ),
    "nvidia/nemotron-3-ultra-550b-a55b:free": frozenset(
        {"chat", "completions", "stream", "tools", "reasoning"}
    ),
    "minimax/minimax-m3:free": frozenset(
        {"chat", "completions", "stream", "tools", "reasoning"}
    ),
    "poolside/laguna-s-2.1:free": frozenset(
        {"chat", "completions", "stream", "tools", "reasoning"}
    ),
}

OPENROUTER_EXPOSED_MODELS = tuple(OPENROUTER_MODEL_CAPABILITIES)

OPENROUTER_APP_NAME = "Voice Edge"

OPENROUTER_CONNECT_TIMEOUT_SECONDS = 15.0

OPENROUTER_FIRST_EVENT_TIMEOUT_SECONDS = 45.0

OPENROUTER_STREAM_IDLE_TIMEOUT_SECONDS = 90.0

OPENROUTER_TOTAL_TIMEOUT_SECONDS = 600.0

OPENROUTER_MAX_ATTEMPTS = 3

OPENROUTER_RETRY_BASE_SECONDS = 0.35

OPENROUTER_KEY_COOLDOWN_SECONDS = 300.0

OPENROUTER_MAX_INFLIGHT_PER_KEY = 8

OPENROUTER_KEY_SELECTION_STRATEGY = "round-robin"

OPENROUTER_KEY_SELECTION_OPTS: tuple[str, ...] = ()

OPENROUTER_MODEL_ALIASES = {
    f"{OPENROUTER_MODEL_PREFIX}{model}": model for model in OPENROUTER_EXPOSED_MODELS
}

OPENROUTER_HTTP_REFERER = "http://localhost"

OPENROUTER_GLOBAL_RATE_DELAY_SECONDS = 0.0

# -----------------------------------------------------------------------------
# OpenCode Zen / OpenCode Go relay/provider configuration
# -----------------------------------------------------------------------------
# Only three OpenCode settings are read from the environment:
#   VE_OPENCODE_API_KEYS - API keys, JSON array or comma/newline separated.
#                          Without keys no OpenCode model is published at all.
#   VE_OPENCODE_FREE     - default 1: publish only Zen models whose id ends in
#                          "-free". Set to 0 to publish every Zen model.
#   VE_OPENCODE_GO       - default 0: set to 1 to also publish OpenCode Go models.
# The three names are spelled out literally at every read site (and in the
# messages that mention them) so the ENV REGISTRY at the top of this file can
# index them, exactly like the VE_*_LOG_DEBUG flags.
# Everything else (the two endpoints, the model catalogue and the upstream
# protocol of every model) is configured by the constants below.
OPENCODE_MODEL_PREFIX = "opencode:"

OPENCODE_ALTERNATE_MODEL_PREFIX = "opencode/"

OPENCODE_ZEN_ENDPOINT = "zen"

OPENCODE_GO_ENDPOINT = "go"

OPENCODE_ENDPOINT_BASE_URLS = {
    OPENCODE_ZEN_ENDPOINT: "https://opencode.ai/zen/v1",
    OPENCODE_GO_ENDPOINT: "https://opencode.ai/zen/go/v1",
}

# No hard-coded default model: a client asking for the bare "opencode:" prefix
# gets the first model published for the current environment, see
# _opencode_default_public_id(), so the default can never point at a model this
# configuration hides.
OPENCODE_FREE_MODEL_SUFFIX = "-free"

# Upstream wire protocol of every model (see https://opencode.ai/docs/zh-cn/zen/
# and https://opencode.ai/docs/zh-cn/go/). The same model id can exist on both
# endpoints and the two endpoints do not always agree on the protocol: for
# example `minimax-m3` is Chat Completions on Zen but Anthropic Messages on Go.
# That is why every OPENCODE_MODELS entry maps one protocol per endpoint.
OPENCODE_PROTOCOL_CHAT = "chat"  # POST {base}/chat/completions (OpenAI compatible)

OPENCODE_PROTOCOL_RESPONSES = "responses"  # POST {base}/responses (OpenAI Responses)

OPENCODE_PROTOCOL_MESSAGES = "messages"  # POST {base}/messages (Anthropic Messages)

OPENCODE_PROTOCOL_GOOGLE = "google"  # POST {base}/models/<id>:streamGenerateContent

OPENCODE_PROTOCOL_SYSTEMONE = "systemone"  # POST {base}/systemone (TypeSafe AI Jev)

# 人工补充 (EXTRA)：即使远端 /models 列表尚未收录，也强制注册到本地目录。
# 必须指定 protocol；可选指定 publish=True/False、text_only=True 等。
OPENCODE_EXTRA_MODELS: dict[str, dict[str, Any]] = {
    # 示例:
    # "zen/union-alpha": {"protocol": OPENCODE_PROTOCOL_MESSAGES, "publish": True},
}

# 人工覆盖 (OVERRIDES)：逐字段覆盖已发现或额外添加的模型属性（不整行替换）。
# 字段说明:
#   publish: True   - 强制发布（绕过 VE_OPENCODE_FREE / VE_OPENCODE_GO 过滤）
#   publish: False  - 强制隐藏
#   text_only: True - 拍平数组为文本
#   protocol: ...   - 显式覆盖推断协议
OPENCODE_MODEL_OVERRIDES: dict[str, dict[str, Any]] = {
    # 示例:
    # "zen/space-bunny-free": {"publish": True},
    # "zen/glm-5.1": {"text_only": True},
    # "go/glm-5.1": {"text_only": True},
    # "zen/<model-id>": {"publish": False},
}


OPENCODE_PROTOCOL_CAPABILITIES: dict[str, frozenset[str]] = {
    OPENCODE_PROTOCOL_CHAT: frozenset({"chat", "completions", "stream", "tools"}),
    OPENCODE_PROTOCOL_RESPONSES: frozenset(
        {"chat", "completions", "stream", "tools", "reasoning"}
    ),
    OPENCODE_PROTOCOL_MESSAGES: frozenset(
        {"chat", "completions", "stream", "tools", "reasoning"}
    ),
    OPENCODE_PROTOCOL_GOOGLE: frozenset(
        {"chat", "completions", "stream", "tools", "reasoning"}
    ),
    OPENCODE_PROTOCOL_SYSTEMONE: frozenset({"systemone", "classification"}),
}


def _infer_opencode_protocol(
    model_id: str, endpoint: str = OPENCODE_ZEN_ENDPOINT
) -> str | None:
    """Infer the wire protocol for an OpenCode model from its identifier and endpoint."""
    if not isinstance(model_id, str):
        return None
    mid = model_id.strip().lower()
    if not mid or mid == "test":
        return None
    if mid.startswith("claude-"):
        return OPENCODE_PROTOCOL_MESSAGES
    if mid.startswith("gemini-"):
        return OPENCODE_PROTOCOL_GOOGLE
    if mid.startswith(("gpt-", "grok-", "muse-spark-", "muse-wonder-")):
        return OPENCODE_PROTOCOL_RESPONSES
    if mid.startswith("jev-"):
        return OPENCODE_PROTOCOL_SYSTEMONE
    if mid.startswith("qwen"):
        if endpoint == OPENCODE_GO_ENDPOINT or mid.endswith(("-plus", "-flash")):
            return OPENCODE_PROTOCOL_MESSAGES
        return OPENCODE_PROTOCOL_CHAT
    if endpoint == OPENCODE_GO_ENDPOINT and mid.startswith("minimax-"):
        if mid.endswith("-flash") or "-flash-" in mid:
            return OPENCODE_PROTOCOL_CHAT
        return OPENCODE_PROTOCOL_MESSAGES
    return OPENCODE_PROTOCOL_CHAT


def _parse_opencode_doc_protocols(html: str) -> dict[str, str]:
    """Parse table rows in OpenCode documentation into {model_id: protocol}."""
    import html as html_lib

    mapping: dict[str, str] = {}
    tables = re.findall(r"<table\b[^>]*>(.*?)</table>", html, re.DOTALL | re.IGNORECASE)
    for table in tables:
        rows = re.findall(r"<tr\b[^>]*>(.*?)</tr>", table, re.DOTALL | re.IGNORECASE)
        if not rows:
            continue
        headers = [
            html_lib.unescape(re.sub(r"<[^>]+>", "", c)).strip().lower()
            for c in re.findall(
                r"<t[dh]\b[^>]*>(.*?)</t[dh]>", rows[0], re.DOTALL | re.IGNORECASE
            )
        ]
        id_idx: int | None = None
        ep_idx: int | None = None
        sdk_idx: int | None = None
        for i, h in enumerate(headers):
            if h in ("模型 id", "模型id", "model id", "model_id", "modelid"):
                id_idx = i
            elif h in ("端点", "endpoint", "endpoints"):
                ep_idx = i
            elif h in ("ai sdk package", "sdk package", "package", "sdk"):
                sdk_idx = i

        if id_idx is not None and (ep_idx is not None or sdk_idx is not None):
            for r in rows[1:]:
                cols = [
                    html_lib.unescape(re.sub(r"<[^>]+>", "", c)).strip()
                    for c in re.findall(
                        r"<t[dh]\b[^>]*>(.*?)</t[dh]>",
                        r,
                        re.DOTALL | re.IGNORECASE,
                    )
                ]
                if len(cols) > id_idx:
                    model_id = cols[id_idx].strip()
                    if not model_id:
                        continue
                    ep_url = (
                        cols[ep_idx].strip().lower()
                        if ep_idx is not None and len(cols) > ep_idx
                        else ""
                    )
                    sdk_pkg = (
                        cols[sdk_idx].strip().lower()
                        if sdk_idx is not None and len(cols) > sdk_idx
                        else ""
                    )
                    if ep_url.endswith("/systemone"):
                        mapping[model_id] = OPENCODE_PROTOCOL_SYSTEMONE
                    elif ep_url.endswith("/responses") or sdk_pkg == "@ai-sdk/openai":
                        mapping[model_id] = OPENCODE_PROTOCOL_RESPONSES
                    elif ep_url.endswith("/messages") or sdk_pkg == "@ai-sdk/anthropic":
                        mapping[model_id] = OPENCODE_PROTOCOL_MESSAGES
                    elif ep_url.endswith("/chat/completions") or sdk_pkg in (
                        "@ai-sdk/openai-compatible",
                        "@ai-sdk/mistral",
                    ):
                        mapping[model_id] = OPENCODE_PROTOCOL_CHAT
                    elif (
                        "/models/" in ep_url
                        or "streamgeneratecontent" in ep_url
                        or sdk_pkg == "@ai-sdk/google"
                    ):
                        mapping[model_id] = OPENCODE_PROTOCOL_GOOGLE
    return mapping


def _parse_strict_bool(val: Any) -> bool | None:
    """Strictly parse boolean values, rejecting arbitrary truthiness."""
    if isinstance(val, bool):
        return val
    if isinstance(val, (int, float)) and not isinstance(val, bool):
        if val == 1:
            return True
        if val == 0:
            return False
        return None
    if isinstance(val, str):
        s = val.strip().lower()
        if s in ("true", "1", "yes", "on"):
            return True
        if s in ("false", "0", "no", "off"):
            return False
    return None


def _clean_opencode_remote_entry(key: str, entry: Any) -> dict[str, Any] | None:
    """Validate and sanitize a remote/cache catalog entry (excludes manual fields like publish)."""
    if not isinstance(key, str) or "/" not in key:
        return None
    endpoint, _, mid = key.partition("/")
    if endpoint not in (OPENCODE_ZEN_ENDPOINT, OPENCODE_GO_ENDPOINT) or not mid.strip():
        return None
    if not isinstance(entry, dict):
        return None
    protocol = entry.get("protocol")
    if not isinstance(protocol, str) or protocol not in OPENCODE_PROTOCOL_CAPABILITIES:
        return None
    cleaned: dict[str, Any] = {"protocol": protocol}
    if entry.get("inferred") is True:
        cleaned["inferred"] = True
    if "text_only" in entry and entry["text_only"] is not None:
        parsed_to = _parse_strict_bool(entry["text_only"])
        if parsed_to is True:
            cleaned["text_only"] = True
        elif parsed_to is None:
            return None
    return cleaned


def _clean_opencode_catalog_entry(key: str, entry: Any) -> dict[str, Any] | None:
    """Validate and sanitize a single OpenCode catalog key and entry."""
    if not isinstance(key, str) or "/" not in key:
        return None
    endpoint, _, mid = key.partition("/")
    if endpoint not in (OPENCODE_ZEN_ENDPOINT, OPENCODE_GO_ENDPOINT) or not mid.strip():
        return None
    if not isinstance(entry, dict):
        return None
    protocol = entry.get("protocol")
    if not isinstance(protocol, str) or protocol not in OPENCODE_PROTOCOL_CAPABILITIES:
        return None
    cleaned: dict[str, Any] = {"protocol": protocol}
    if "publish" in entry and entry["publish"] is not None:
        parsed_pub = _parse_strict_bool(entry["publish"])
        if parsed_pub is None:
            return None
        cleaned["publish"] = parsed_pub
    if "text_only" in entry and entry["text_only"] is not None:
        parsed_to = _parse_strict_bool(entry["text_only"])
        if parsed_to is None:
            return None
        cleaned["text_only"] = parsed_to
    return cleaned


# Local voice_edge request fields that must never leak upstream.
OPENCODE_LOCAL_REQUEST_FIELDS = frozenset(
    {"conversation_id", "new_conversation", "source"}
)

# The Go endpoint requires third-party clients to identify themselves and to
# send a stable per-conversation session id (routing + prompt caching).
OPENCODE_USER_AGENT = "voice-edge/1.0"

OPENCODE_ANTHROPIC_VERSION = "2023-06-01"

# Zen free-tier gate. Measured against real OpenCode CLI traffic: the gateway
# only serves "-free" models to requests that look like the CLI, so a relay has
# to satisfy all of these or it gets 403 FreeTierError:
#   * User-Agent contains "opencode/<version>" (minimum 1.18.0)
#   * x-opencode-session is present as ses_ + 12 lowercase hex + 14 base62
#   * the request streams (stream: true)
#   * the tools array declares functions named exactly "bash" and "read"
# Free models additionally need no Authorization header at all.
OPENCODE_FREE_TIER_USER_AGENT = "opencode/1.18.31 voice-edge/1.0"

OPENCODE_SESSION_ID_PREFIX = "ses_"

OPENCODE_FREE_TIER_REQUIRED_TOOLS = ("bash", "read")

OPENCODE_BASE62_ALPHABET = (
    "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789"
)

OPENCODE_DEFAULT_MAX_TOKENS = 4096

OPENCODE_SCHEMA_KEYS_UNSUPPORTED_BY_GOOGLE = frozenset(
    {
        "$schema",
        "$defs",
        "definitions",
        "additionalProperties",
        "unevaluatedProperties",
        "strict",
        "title",
        "examples",
        "default",
    }
)

OPENCODE_CONNECT_TIMEOUT_SECONDS = 15.0

OPENCODE_FIRST_EVENT_TIMEOUT_SECONDS = 45.0

OPENCODE_STREAM_IDLE_TIMEOUT_SECONDS = 90.0

OPENCODE_TOTAL_TIMEOUT_SECONDS = 600.0

OPENCODE_MAX_ATTEMPTS = 3

OPENCODE_RETRY_BASE_SECONDS = 0.35

OPENCODE_KEY_COOLDOWN_SECONDS = 300.0

OPENCODE_MAX_INFLIGHT_PER_KEY = 8

OPENCODE_KEY_SELECTION_STRATEGY = "round-robin"

OPENCODE_KEY_SELECTION_OPTS: tuple[str, ...] = ()

OPENCODE_GLOBAL_RATE_DELAY_SECONDS = 0.0

# -----------------------------------------------------------------------------
# Gemini relay configuration (RobinService gRPC + CCPA / AICode / GenAI SSE)
# -----------------------------------------------------------------------------
GEMINI_MODEL_PREFIX = "gemini:"

GEMINI_ALTERNATE_MODEL_PREFIX = "gemini/"

GEMINI_BACKEND_AUTO = "auto"

GEMINI_BACKEND_ROBIN = "robin"

GEMINI_BACKEND_CCPA = "ccpa"

GEMINI_BACKEND_AICODE = "aicode"

GEMINI_BACKEND_GENAI = "genai"

GEMINI_VALID_BACKENDS = frozenset(
    {
        GEMINI_BACKEND_AUTO,
        GEMINI_BACKEND_ROBIN,
        GEMINI_BACKEND_CCPA,
        GEMINI_BACKEND_AICODE,
        GEMINI_BACKEND_GENAI,
    }
)

GEMINI_CCPA_DAILY_BASE_URL = "https://daily-cloudcode-pa.googleapis.com"

GEMINI_CCPA_PROD_BASE_URL = "https://cloudcode-pa.googleapis.com"

GEMINI_AICODE_BASE_URL = "https://aicode.googleapis.com"

GEMINI_GENAI_BASE_URL = "https://generativelanguage.googleapis.com/v1beta"

GEMINI_OAUTH_TOKEN_URL = "https://oauth2.googleapis.com/token"

GEMINI_USER_AGENT = (
    "antigravity/1.3.5 (os_type=darwin; arch=arm64; aidev_client=voice-edge)"
)

GEMINI_APP_KEYCHAIN_SERVICE = "Gemini Safe Storage"

GEMINI_APP_KEYCHAIN_ACCOUNT = "Gemini Keys"

GEMINI_APP_DIR = "~/Library/Application Support/com.google.GeminiMacOS"

GEMINI_APP_DATA_DIR = "~/Library/Application Support/com.google.GeminiMacOS/Data"

GEMINI_ARGO_KEYSTORE_MAGIC = 0xDEADBEEE

GEMINI_ARGO_CONTAINER_MAGIC = b"\x2e\xba\xfe\xca\x2e\xba\xfe\xca"


def _gemini_extract_desktop_app_credentials(binary_path: Path) -> tuple[str, str]:
    """Extract desktop app client identifier and secret from local binary."""
    if not binary_path.is_file():
        return "", ""
    try:
        with binary_path.open("rb") as f:
            with mmap.mmap(f.fileno(), 0, access=mmap.ACCESS_READ) as mm:
                m = re.search(
                    rb"(839509190550-[a-z0-9_]{20,40}\.apps\.googleusercontent\.com)",
                    mm,
                )
                client_id = bytes(m.group(1)).decode("utf-8") if m else ""
                obf_prefix = bytes([b ^ 0x5A for b in b"GOCSPX-"])
                pos = mm.find(obf_prefix)
                client_secret = ""
                if pos != -1:
                    candidate = bytes([b ^ 0x5A for b in mm[pos : pos + 35]]).decode(
                        "utf-8", errors="replace"
                    )
                    if re.match(r"^GOCSPX-[A-Za-z0-9_-]{28}$", candidate):
                        client_secret = candidate
                return client_id, client_secret
    except Exception:
        return "", ""


def _gemini_extract_agent_cli_credentials(
    binary_path: Path,
) -> tuple[str, str, str, str]:
    """Extract agent CLI and Hub client identifiers and secrets from local binary."""
    if not binary_path.is_file():
        return "", "", "", ""
    try:
        with binary_path.open("rb") as f:
            with mmap.mmap(f.fileno(), 0, access=mmap.ACCESS_READ) as mm:
                m_hub = re.search(
                    rb"(884354919052-[a-z0-9_]{20,40}\.apps\.googleusercontent\.com)",
                    mm,
                )
                m_cli = re.search(
                    rb"(1071006060591-[a-z0-9_]{20,40}\.apps\.googleusercontent\.com)",
                    mm,
                )
                hub_id = bytes(m_hub.group(1)).decode("utf-8") if m_hub else ""
                cli_id = bytes(m_cli.group(1)).decode("utf-8") if m_cli else ""

                all_secrets = [
                    bytes(s).decode("utf-8", errors="replace")
                    for s in re.findall(rb"GOCSPX-[A-Za-z0-9_-]{28}", mm)
                ]
                hub_secret = ""
                cli_secret = ""
                for sec in all_secrets:
                    if "9YQW" in sec:
                        hub_secret = sec
                    elif "K58F" in sec:
                        cli_secret = sec
                if not hub_secret and all_secrets:
                    if len(all_secrets) >= 2:
                        cli_secret = all_secrets[0]
                        hub_secret = all_secrets[1]
                    else:
                        hub_secret = all_secrets[0]
                return hub_id, hub_secret, cli_id, cli_secret
    except Exception:
        return "", "", "", ""


def _gemini_load_cached_client_credentials(
    cache_path: Path, app_binary: Path | None, agy_binary: Path | None
) -> dict[str, str] | None:
    """Load cached OAuth client credentials if source binaries have not changed."""
    if not cache_path.is_file():
        return None
    try:
        with cache_path.open("r", encoding="utf-8") as f:
            data = json.load(f)
        if not isinstance(data, dict):
            return None
        sources = data.get("sources")
        if not isinstance(sources, dict):
            return None
        if app_binary and app_binary.is_file():
            stat = app_binary.stat()
            src_info = sources.get(str(app_binary.resolve()))
            if (
                not src_info
                or src_info.get("mtime") != stat.st_mtime
                or src_info.get("size") != stat.st_size
            ):
                return None
        if agy_binary and agy_binary.is_file():
            stat = agy_binary.stat()
            src_info = sources.get(str(agy_binary.resolve()))
            if (
                not src_info
                or src_info.get("mtime") != stat.st_mtime
                or src_info.get("size") != stat.st_size
            ):
                return None
        creds = data.get("credentials")
        if isinstance(creds, dict) and all(
            k in creds
            for k in (
                "app_client_id",
                "app_client_secret",
                "agy_hub_client_id",
                "agy_hub_client_secret",
                "agy_cli_client_id",
                "agy_cli_client_secret",
            )
        ):
            return creds
    except Exception:
        return None
    return None


def _gemini_save_cached_client_credentials(
    cache_path: Path,
    app_binary: Path | None,
    agy_binary: Path | None,
    creds: dict[str, str],
) -> None:
    """Persist extracted OAuth client credentials with source binary metadata."""
    try:
        cache_path.parent.mkdir(parents=True, exist_ok=True)
        sources: dict[str, dict[str, Any]] = {}
        if app_binary and app_binary.is_file():
            st = app_binary.stat()
            sources[str(app_binary.resolve())] = {
                "mtime": st.st_mtime,
                "size": st.st_size,
            }
        if agy_binary and agy_binary.is_file():
            st = agy_binary.stat()
            sources[str(agy_binary.resolve())] = {
                "mtime": st.st_mtime,
                "size": st.st_size,
            }
        payload = {"sources": sources, "credentials": creds}
        tmp_path = cache_path.with_suffix(".tmp")
        with tmp_path.open("w", encoding="utf-8") as f:
            json.dump(payload, f, indent=2)
        tmp_path.replace(cache_path)
    except Exception:
        pass


def _gemini_resolve_oauth_clients() -> tuple[str, str, str, str, str, str]:
    """Resolve OAuth client configurations across environment, cache, and local binaries."""
    env_app_id = os.getenv("VE_GEMINI_APP_CLIENT_ID", "").strip()
    env_app_sec = os.getenv("VE_GEMINI_APP_CLIENT_SECRET", "").strip()
    env_hub_id = os.getenv("VE_GEMINI_AGY_HUB_CLIENT_ID", "").strip()
    env_hub_sec = os.getenv("VE_GEMINI_AGY_HUB_CLIENT_SECRET", "").strip()
    env_cli_id = os.getenv("VE_GEMINI_AGY_CLI_CLIENT_ID", "").strip()
    env_cli_sec = os.getenv("VE_GEMINI_AGY_CLI_CLIENT_SECRET", "").strip()

    if (
        env_app_id
        and env_app_sec
        and env_hub_id
        and env_hub_sec
        and env_cli_id
        and env_cli_sec
    ):
        return (
            env_app_id,
            env_app_sec,
            env_hub_id,
            env_hub_sec,
            env_cli_id,
            env_cli_sec,
        )

    app_binary: Path | None = None
    custom_app_bin = os.getenv("VE_GEMINI_APP_BINARY", "").strip()
    candidate_app_bins = (
        [Path(custom_app_bin).expanduser()]
        if custom_app_bin
        else [
            Path("/Applications/Gemini.app/Contents/MacOS/Gemini"),
            Path("~/Applications/Gemini.app/Contents/MacOS/Gemini").expanduser(),
        ]
    )
    for cand in candidate_app_bins:
        if cand.is_file():
            app_binary = cand
            break

    agy_binary: Path | None = None
    custom_agy_bin = os.getenv("VE_GEMINI_AGY_BINARY", "").strip()
    candidate_agy_bins = (
        [Path(custom_agy_bin).expanduser()]
        if custom_agy_bin
        else [
            Path("/Applications/Gemini.app/Contents/Helpers/agy"),
            Path("~/Applications/Gemini.app/Contents/Helpers/agy").expanduser(),
        ]
    )
    for cand in candidate_agy_bins:
        if cand.is_file():
            agy_binary = cand
            break
    if agy_binary is None and not custom_agy_bin:
        path_agy = shutil.which("agy")
        if path_agy:
            agy_binary = Path(path_agy)

    cache_path_raw = os.getenv(
        "VE_GEMINI_CLIENT_CACHE_PATH",
        "~/.voice-edge/gemini_oauth_clients.json",
    ).strip()
    cache_path = Path(
        cache_path_raw or "~/.voice-edge/gemini_oauth_clients.json"
    ).expanduser()

    cached = _gemini_load_cached_client_credentials(cache_path, app_binary, agy_binary)

    app_id = env_app_id or (cached.get("app_client_id") if cached else "")
    app_sec = env_app_sec or (cached.get("app_client_secret") if cached else "")
    hub_id = env_hub_id or (cached.get("agy_hub_client_id") if cached else "")
    hub_sec = env_hub_sec or (cached.get("agy_hub_client_secret") if cached else "")
    cli_id = env_cli_id or (cached.get("agy_cli_client_id") if cached else "")
    cli_sec = env_cli_sec or (cached.get("agy_cli_client_secret") if cached else "")

    extracted_new = False
    if (not app_id or not app_sec) and app_binary:
        ext_app_id, ext_app_sec = _gemini_extract_desktop_app_credentials(app_binary)
        if ext_app_id:
            app_id = ext_app_id
        if ext_app_sec:
            app_sec = ext_app_sec
        extracted_new = True

    if (not hub_id or not hub_sec or not cli_id or not cli_sec) and agy_binary:
        ext_hub_id, ext_hub_sec, ext_cli_id, ext_cli_sec = (
            _gemini_extract_agent_cli_credentials(agy_binary)
        )
        if ext_hub_id:
            hub_id = ext_hub_id
        if ext_hub_sec:
            hub_sec = ext_hub_sec
        if ext_cli_id:
            cli_id = ext_cli_id
        if ext_cli_sec:
            cli_sec = ext_cli_sec
        extracted_new = True

    app_id = app_id or ""
    app_sec = app_sec or ""
    hub_id = hub_id or ""
    hub_sec = hub_sec or ""
    cli_id = cli_id or ""
    cli_sec = cli_sec or ""

    if extracted_new and (app_id or hub_id or cli_id):
        _gemini_save_cached_client_credentials(
            cache_path,
            app_binary,
            agy_binary,
            {
                "app_client_id": app_id,
                "app_client_secret": app_sec,
                "agy_hub_client_id": hub_id,
                "agy_hub_client_secret": hub_sec,
                "agy_cli_client_id": cli_id,
                "agy_cli_client_secret": cli_sec,
            },
        )

    return app_id, app_sec, hub_id, hub_sec, cli_id, cli_sec


(
    GEMINI_APP_CLIENT_ID,
    GEMINI_APP_CLIENT_SECRET,
    GEMINI_AGY_HUB_CLIENT_ID,
    GEMINI_AGY_HUB_CLIENT_SECRET,
    GEMINI_AGY_CLI_CLIENT_ID,
    GEMINI_AGY_CLI_CLIENT_SECRET,
) = _gemini_resolve_oauth_clients()

GEMINI_OAUTH_CLIENT_CONFIGS: tuple[tuple[str, str, str], ...] = (
    ("gemini_app", GEMINI_APP_CLIENT_ID, GEMINI_APP_CLIENT_SECRET),
    ("gcp", GEMINI_AGY_HUB_CLIENT_ID, GEMINI_AGY_HUB_CLIENT_SECRET),
    ("consumer", GEMINI_AGY_CLI_CLIENT_ID, GEMINI_AGY_CLI_CLIENT_SECRET),
)

GEMINI_KEYRING_SERVICES: tuple[str, ...] = (
    "antigravity-oauth-token",
    "jetski-standalone-oauth-token",
)

GEMINI_KEYRING_ACCOUNTS: tuple[str, ...] = ("gemini", "default", "")

GEMINI_HUB_TOKEN_FILE_PATHS: tuple[str, ...] = (
    "~/.gemini/antigravity-cli/cache/antigravity-oauth-token",
    "~/.gemini/antigravity/cache/antigravity-oauth-token",
)

GEMINI_CLI_TOKEN_FILE_PATHS: tuple[str, ...] = (
    "~/.gemini/jetski-standalone-oauth-token",
    "~/.gemini/oauth_creds.json",
)

GEMINI_TOKEN_FILE_PATHS: tuple[str, ...] = (
    *GEMINI_HUB_TOKEN_FILE_PATHS,
    *GEMINI_CLI_TOKEN_FILE_PATHS,
)

GEMINI_APP_ENDPOINT = "app"

GEMINI_AISTUDIO_ENDPOINT = "aistudio"

GEMINI_VALID_ENDPOINTS: frozenset[str] = frozenset(
    {GEMINI_APP_ENDPOINT, GEMINI_AISTUDIO_ENDPOINT}
)

GEMINI_DEFAULT_ENDPOINT = GEMINI_APP_ENDPOINT

GEMINI_DEFAULT_MODEL = "gemini-4-neon"

GEMINI_APP_EXPOSED_MODELS: tuple[str, ...] = (
    "gemini-4-carbon",
    "gemini-4-neon",
    "gemini-4-helium",
)

GEMINI_AISTUDIO_EXPOSED_MODELS: tuple[str, ...] = (
    "gemini-4-carbon",
    "gemini-4-carbon-build",
    "gemini-4-helium",
    "gemini-4-helium-build",
    "gemini-4-neon",
    "gemini-4-neon-build",
)

GEMINI_EXPOSED_MODELS: tuple[str, ...] = (
    *(f"{GEMINI_APP_ENDPOINT}/{slug}" for slug in GEMINI_APP_EXPOSED_MODELS),
    *(f"{GEMINI_AISTUDIO_ENDPOINT}/{slug}" for slug in GEMINI_AISTUDIO_EXPOSED_MODELS),
)

GEMINI_THINKING_SUFFIXES: dict[str, str] = {
    "-high": "HIGH",
    "-medium": "MEDIUM",
    "-low": "LOW",
    "-minimal": "MINIMAL",
}

GEMINI_DEFAULT_CAPABILITIES: frozenset[str] = frozenset(
    {"chat", "completions", "stream", "tools", "reasoning"}
)

GEMINI_CONNECT_TIMEOUT_SECONDS = 15.0

GEMINI_FIRST_EVENT_TIMEOUT_SECONDS = 120.0

GEMINI_STREAM_IDLE_TIMEOUT_SECONDS = 180.0

GEMINI_TOTAL_TIMEOUT_SECONDS = 600.0

GEMINI_MAX_ATTEMPTS = 3

GEMINI_RETRY_BASE_SECONDS = 0.35

GEMINI_CREDENTIAL_CACHE_TTL_SECONDS = 30.0

GEMINI_ERT_ROLLOVER_SECONDS = 240.0

GEMINI_PQ_ROLLOVER_SECONDS = 270.0

GEMINI_PQ_RECOVERY_BUDGET_SECONDS = max(
    1.0, float(os.getenv("GEMINI_PQ_RECOVERY_BUDGET_SECONDS", "90.0"))
)

GEMINI_PQ_RECOVERY_MAX_ATTEMPTS = max(
    1, int(os.getenv("GEMINI_PQ_RECOVERY_MAX_ATTEMPTS", "8"))
)

GEMINI_PQ_WAITING_TOOLS_PROBE_SECONDS = max(
    1.0, float(os.getenv("GEMINI_PQ_WAITING_TOOLS_PROBE_SECONDS", "30.0"))
)

GEMINI_PQ_WAITING_TOOLS_TOTAL_SECONDS = max(
    0.0, float(os.getenv("GEMINI_PQ_WAITING_TOOLS_TOTAL_SECONDS", "0.0"))
)

GEMINI_PQ_NO_PROGRESS_REMIND_INTERVAL = max(
    1, int(os.getenv("GEMINI_PQ_NO_PROGRESS_REMIND_INTERVAL", "3"))
)

_ROBIN_ERT_PING_TIMEOUT_SECONDS: float = 5.0

_ROBIN_ERT_PING_MAX_CONSECUTIVE_FAILURES: int = 2

_ROBIN_ERT_PING_REPROBE_INTERVAL_SECONDS: float = 5.0

_ROBIN_MUX_BACKOFF_BASE_SECONDS: float = 1.0

_ROBIN_MUX_BACKOFF_MAX_SECONDS: float = 8.0

_ROBIN_MUX_BACKOFF_JITTER_RATIO: float = 0.25

_ROBIN_MUX_LOCK_WAIT_MIN_SECONDS: float = 0.02

_ROBIN_MUX_OVERFLOW_MAX_TRIES: int = 2

_ROBIN_MUX_FINISH_CLEANLY_TIMEOUT_SECONDS: float = 2.0

_ROBIN_MUX_COLLECT_BODY_TIMEOUT_SECONDS: float = 2.0

_ROBIN_MUX_GRPC_TIMEOUT_MS: int = 300000

_ROBIN_MUX_GRPC_STREAM_TIMEOUT_US: int = 59999998

_ERT_POLL_TIMEOUT_SECONDS: float = 0.5

_ROBIN_ERT_CONNECT_BACKOFF_BASE_SECONDS: float = 0.5

_ROBIN_ERT_CONNECT_BACKOFF_MAX_SECONDS: float = 15.0

_ROBIN_ERT_CONNECT_BACKOFF_JITTER_RATIO: float = 0.25

_ROBIN_ERT_CLEANUP_TASK_WAIT_SECONDS: float = 1.5

_ROBIN_ERT_ACLOSE_TIMEOUT_SECONDS: float = 2.0

_ROBIN_ERT_DISCONNECT_ROLLOVER_CLEANUP_CAP_SECONDS: float = 2.0

_ROBIN_ERT_PARTIAL_FRAME_IDLE_GRACE_SECONDS: float = 2.0

_ROBIN_ERT_PARTIAL_FRAME_MAX_SECONDS: float = 10.0

_ROBIN_PQ_ROLLOVER_BACKOFF_BASE_SECONDS: float = 5.0

_ROBIN_PQ_ROLLOVER_BACKOFF_MAX_SECONDS: float = 60.0

_ROBIN_PQ_ROLLOVER_BACKOFF_MAX_EXPONENT: int = 4

_ROBIN_ERT_AUTH_401_COOLDOWN_SECONDS: float = 5.0

_ROBIN_PQ_RECOVERY_BACKOFF_BASE_SECONDS: float = 0.5

_ROBIN_PQ_RECOVERY_BACKOFF_MAX_SECONDS: float = 15.0

_ROBIN_PQ_RECOVERY_BACKOFF_JITTER_RATIO: float = 0.25

_ROBIN_PQ_RECOVERY_MIN_EXEC_WINDOW_SECONDS: float = 0.5

_ROBIN_CANCEL_DISCONNECT_PROBE_TIMEOUT_SECONDS: float = 0.5

_ROBIN_OAUTH_REFRESH_LEAD_SECONDS: float = 60.0

_ROBIN_DEFAULT_MACOS_VERSION: str = "15.0"

_ROBIN_KEYCHAIN_SUBPROCESS_TIMEOUT_SECONDS: float = 10.0

_ROBIN_KEYCHAIN_CRED_SUBPROCESS_TIMEOUT_SECONDS: float = 1.5

_ROBIN_AUTH_PROCESS_FILE_MAX_RETRIES: int = 4

_ROBIN_AUTH_PROCESS_FILE_BACKOFF_STEP_SECONDS: float = 0.3

_ROBIN_AUTH_USER_STATUS_MAX_ATTEMPTS: int = 2

_ROBIN_AUTH_USER_STATUS_BACKOFF_SECONDS: float = 0.25

_ROBIN_FIRST_EVENT_TIMEOUT_FALLBACK_S: float = 120.0

_ROBIN_FIRST_EVENT_TIMEOUT_MIN_S: float = 0.05

_ROBIN_FIRST_EVENT_POLL_INTERVAL_S: float = 1.0

_ROBIN_STREAM_IDLE_REMINDER_FALLBACK_S: float = 60.0

_ROBIN_ABORT_REQUEST_MIN_TIMEOUT_S: float = 12.0

_ROBIN_SECONDARY_RECONCILE_DELAY_S: float = 0.3

_ROBIN_TITLE_POLL_INTERVAL_S: float = 0.1

_ROBIN_TITLE_FETCH_TIMEOUT_S: float = 8.0

_ROBIN_TITLE_RETRY_DELAY_S: float = 0.25

_ROBIN_TITLE_FALLBACK_POLL_S: float = 0.5

_ROBIN_SQLITE_CONNECT_TIMEOUT_SECONDS: float = 10.0

_ROBIN_MUX_WRITE_TIMEOUT_SECONDS: float = 5.0

_ROBIN_MUX_STREAM_CAPACITY_MAX_HEADROOM: int = 4

_ROBIN_MUX_FAST_RELEASE_TIMEOUT_SECONDS: float = 0.05

_ROBIN_PQ_DRAIN_POLL_INTERVAL_SECONDS: float = 0.005

_ROBIN_ERT_CONVERSATION_WAIT_INTERVAL_SECONDS: float = 0.1

_ROBIN_ERT_ROLLOVER_RECONNECT_DELAY_SECONDS: float = 0.2

_ROBIN_RECONCILE_STREAM_RELEASE_TIMEOUT_SECONDS: float = 0.15

_ROBIN_RELAY_CLOSE_WAIT_TIMEOUT_SECONDS: float = 0.5

_ROBIN_TOKEN_REFRESH_INNER_GRACE_MAX_S: float = 0.25

_ROBIN_TOKEN_REFRESH_OUTER_GRACE_MAX_S: float = 0.35

_ROBIN_ROLLOVER_MIN_BUDGET_S: float = 0.05

_GEMINI_TITLE_MIN_WAIT_SECONDS: float = 1.0

_ROBIN_TOKEN_REFRESH_MIN_BUDGET_S: float = 0.05

_ROBIN_TOKEN_REFRESH_MAX_JOIN_RETRIES: int = 2

_ROBIN_TOKEN_REFRESH_DEFAULT_MIN_BUDGET_S: float = 1.0

_ROBIN_TOKEN_REFRESH_KEYCHAIN_BUDGET_RATIO: float = 0.5

GEMINI_ROBIN_BG_JOB_MAX_POLLS: int = 2

_ROBIN_TITLE_SSE_POLL_INTERVAL_S: float = 0.4

_ROBIN_TOKEN_REFRESH_INNER_GRACE_RATIO: float = 0.15

_ROBIN_TOKEN_REFRESH_OUTER_GRACE_RATIO: float = 0.2

_ROBIN_IO_WAIT_OUTER_GRACE_S: float = 0.25

_ROBIN_ROLLOVER_DEGRADABLE_REFRESH_RATIO: float = 0.4

_ROBIN_ROLLOVER_OPEN_RESERVE_RATIO: float = 0.25

_ROBIN_ROLLOVER_OPEN_STARVED_RATIO: float = 0.5

_ROBIN_PQ_ROLLOVER_DEFER_POLL_SECONDS: float = 0.5

_ROBIN_PQ_DRAIN_MAX_POLLS: int = 50

_ROBIN_TOKEN_REFRESH_RETRY_SPLIT_RATIO: float = 0.65

_ROBIN_MUX_STREAM_CAPACITY_HEADROOM_DIVISOR: int = 5

_ROBIN_MUX_OPEN_STREAM_INNER_RESERVE_S: float = 0.15

_ROBIN_MUX_OPEN_STREAM_INNER_RESERVE_RATIO: float = 0.15

_ROBIN_USAGE_RATIO_EPS: float = 1e-6

_ROBIN_USAGE_QUERY_TIMEOUT_S: float = 10.0

_ROBIN_USAGE_QUERY_MAX_RETRIES: int = 2

_ROBIN_USAGE_RETRY_BASE_DELAY_S: float = 0.5

_ROBIN_USAGE_SAFE_ZONE_RATIO: float = 0.90


def _robin_usage_5h_safe_zone_ratio() -> float:
    raw = os.getenv("GEMINI_ROBIN_USAGE_5H_SAFE_ZONE_RATIO", "").strip()
    if raw:
        try:
            val = float(raw)
            if math.isfinite(val):
                return max(0.0, min(1.0, val))
        except ValueError:
            pass
    return _ROBIN_USAGE_SAFE_ZONE_RATIO


def _robin_usage_weekly_safe_zone_ratio() -> float:
    raw = os.getenv("GEMINI_ROBIN_USAGE_WEEKLY_SAFE_ZONE_RATIO", "").strip()
    if raw:
        try:
            val = float(raw)
            if math.isfinite(val):
                return max(0.0, min(1.0, val))
        except ValueError:
            pass
    return _ROBIN_USAGE_SAFE_ZONE_RATIO


_ROBIN_USAGE_HIGH_FREQ_RATIO: float = 0.70

_ROBIN_USAGE_MAX_TURN_DELTA_RATIO: float = 0.24

_ROBIN_USAGE_SETTLE_GRACE_S: float = 2.0

_ROBIN_USAGE_RUN_END_HISTORY_MAX: int = 64

GEMINI_ROBIN_PRESENCE_INTERVAL_SECONDS: float = 30.0

GEMINI_ROBIN_TOOL_ASYNC_HANDOFF_SECONDS: float = 10.0

GEMINI_ROBIN_COMMAND_STATUS_HEARTBEAT_SECONDS: float = 15.0

GEMINI_ROBIN_TASK_POLL_INTERVAL_SECONDS: float = 2.0

GEMINI_ROBIN_TASK_POLL_TIMEOUT_SECONDS: float = 600.0

GEMINI_ROBIN_COMMAND_OUTPUT_MAX_CHARS: int = 10000

GEMINI_ROBIN_DSH_BASH_MIN_TIMEOUT_MS: int = 10000

GEMINI_ROBIN_DSH_BASH_DEFAULT_TIMEOUT_MS: int = 10000

GEMINI_ROBIN_DSH_BASH_MAX_TIMEOUT_MS: int = 10000

# 0 disables artificial default client-side byte truncation (live Robin ERT verified >= 1 MiB untruncated);
# callers may still pass an explicit positive `max_frame_bytes` to enforce a custom frame budget.
GEMINI_ROBIN_LIST_MCP_MAX_FRAME_BYTES: int = 0

GEMINI_ROBIN_ACTION_CARD_MAX_RETRIES: int = 2

_ROBIN_BG_JOB_DEFAULT_WAIT_TIMEOUT_MS: int = 500

_ROBIN_TOOL_OUTPUT_MAX_CHARS: int = 120000

_ROBIN_LIST_TURNS_DEFAULT_LIMIT: int = 100

_ROBIN_LIST_CONVERSATIONS_DEFAULT_LIMIT: int = 20

_ROBIN_STEP_LIMIT_DEFAULT: int = 120

_ROBIN_STEP_WAIT_AGENT_WARN_DEFAULT: int = 95

_ROBIN_STEP_HIGH_WATERMARK_WARN_DEFAULT: int = 105

_ROBIN_STEP_WARN_INTERVAL_DEFAULT: int = 5

VE_RELAY_READY_TIMEOUT_SECONDS: float = 10.0

_VE_RELAY_RECONNECT_INITIAL_SECONDS: float = 1.0

VE_RELAY_RECONNECT_MAX_SECONDS: float = 30.0

VE_RELAY_PING_INTERVAL_SECONDS: float = 20.0

VE_RELAY_DEAD_AFTER_SECONDS: float = 60.0

_RELAY_PQ_ANNOUNCE_TTL_SECONDS: float = 15.0

_RELAY_PQ_CONFLICT_BARRIER_SECONDS: float = 2.5

_RELAY_PQ_WAIT_SECONDS: float = max(
    0.05, float(os.getenv("VE_RELAY_PQ_WAIT_SECONDS", "1.5"))
)

VE_RELAY_TOOL_WAIT_MAX_SECONDS: float = max(
    1.0, float(os.getenv("VE_RELAY_TOOL_WAIT_MAX_SECONDS", "180.0"))
)

_RELAY_ACTOR_CALL_TIMEOUT_SECONDS: float = 15.0

_RELAY_ACTOR_CLEANUP_TIMEOUT_SECONDS: float = 5.0

_RELAY_PEER_WRITE_TIMEOUT_SECONDS: float = 5.0

_RELAY_PEER_DEFAULT_MAX_LINE_BYTES: int = 16 * 1024 * 1024

_RELAY_PEER_ACK_TIMEOUT_SECONDS: float = 10.0

_ROBIN_PRE_ROLLOVER_RECONCILE_TIMEOUT_SECONDS = 5.0

_ROBIN_RECONCILE_TIMEOUT_SECONDS = 8.0

_ROBIN_PQ_RESUME_TIMEOUT_SECONDS = 15.0

_ROBIN_HTTP2_OPEN_TIMEOUT_SECONDS = 15.0

_ROBIN_ERT_IO_TIMEOUT_SECONDS = 10.0

_ROBIN_TRANSPORT_CLOSE_TIMEOUT_S: float = 1.0

_ROBIN_PUMP_CANCEL_TIMEOUT_S: float = 1.0

_ROBIN_ERT_HANDOVER_PUMP_CANCEL_TIMEOUT_S: float = 1.5

_ROBIN_STEER_DRAIN_QUICK_CHECK_S: float = 0.2

_ROBIN_STEER_SUPERSEDED_DRAIN_GRACE_S: float = 25.0

_ROBIN_STEER_DRAIN_MIN_GRACE_S: float = 0.05

_ROBIN_STEER_DRAIN_POLL_MIN_SLICE_S: float = 0.01

_ROBIN_STEER_DRAIN_POLL_MAX_SLICE_S: float = 1.0

_ROBIN_TOTAL_TIMEOUT_FALLBACK_S: float = 600.0

_ROBIN_ABORT_IDENTITY_WAIT_TIMEOUT_S: float = 1.5

_ROBIN_CLEANUP_STEP_TIMEOUT_S: float = 1.5

_ROBIN_PQ_FINISH_CLEANLY_TIMEOUT_S: float = 1.0

_ROBIN_CLEANUP_TOTAL_BUDGET_S: float = 30.0

_ROBIN_PQ_ARELEASE_TIMEOUT_S: float = 0.15

_ROBIN_ERT_IMAGE_UPLOAD_MIN_TIMEOUT_S: float = 0.5

_ROBIN_ERT_IMAGE_UPLOAD_DEFAULT_MIN_TIMEOUT_S: float = 30.0

_ROBIN_ERT_IMAGE_UPLOAD_MAX_CONCURRENCY: int = 4

_ROBIN_ERT_IMAGE_UPLOAD_TRANSIENT_BACKOFFS_S: tuple[float, ...] = (0.3, 0.8)

_ROBIN_ERT_IMAGE_UPLOAD_BUDGET_MULTIPLIER: float = 1.5

_ROBIN_ERT_IMAGE_UPLOAD_MIN_ATTEMPT_WINDOW_RATIO: float = 0.25

_ROBIN_ERT_IMAGE_UPLOAD_JITTER_MIN: float = 0.8

_ROBIN_ERT_IMAGE_UPLOAD_JITTER_MAX: float = 1.2

_ROBIN_SHUTDOWN_STAGE1_TIMEOUT_S: float = 2.0

GEMINI_WEB_ERT_COALESCE_WINDOW_MS = int(
    os.environ.get("GEMINI_WEB_ERT_COALESCE_WINDOW_MS", "60")
)

GEMINI_STREAM_IDLE_REMINDER_SECONDS = float(
    os.environ.get("VE_GEMINI_STREAM_IDLE_REMINDER_SECONDS", "60.0")
)

# The service publishes the generated session title around the end of the bound turn
# (measured 1-55s after conversation creation, and it can land after the turn reaches
# TERMINAL). The DSH title request waits up to this budget and returns as soon as the
# title arrives; the turn's own state is irrelevant to title generation.
# Keep it below the DSH client timeout (60s): a longer wait could never be delivered.
GEMINI_TITLE_WAIT_SECONDS = 50.0

# DSH may send the title request a few ms BEFORE or AFTER the chat request. The chat side
# creates its session synchronously, so a match created within this window is "the turn
# that just arrived"; anything older is a repeated prompt from an earlier conversation.
GEMINI_TITLE_RECENT_WINDOW_SECONDS = 3.0

# When the chat request has not created its session yet, poll this long for it to appear.
# Only sessions created after the title request arrived are accepted, so a stale one can
# never be picked up while waiting.
GEMINI_TITLE_SESSION_WAIT_SECONDS = 5.0

GEMINI_LOG_DEBUG = VE_GEMINI_LOG_DEBUG

DICTATION_CORRECTION_MODEL = "LLM:gemma-4-unsloth"

LLM_MODEL_BACKENDS = {
    "LLM:default": "mlx_vlm",
    "LLM:gemma-4": "mlx_vlm",
    "LLM:gemma-4-unsloth": "mlx_vlm",
    "LLM:gemma-4-draft": "mlx_vlm",
    "LLM:gemma-4-coder-3bits": "mlx_vlm",
    "LLM:gemma-4-coder-4bits": "mlx_vlm",
    "LLM:gemma-4-coder-4.5bits": "mlx_vlm",
    "LLM:gemma-4-agent-3bit": "mlx_vlm",
    "LLM:gemma-4-agent-4bit": "mlx_vlm",
    "LLM:gemma-4-agent-OptiQ-4bit": "mlx_vlm",
    "LLM:VibeThinker-3B-4bit": "mlx_lm",
    "LLM:VibeThinker-3B-5bpw": "mlx_lm",
    "LLM:VibeThinker-3B-8bit": "mlx_lm",
    "LLM:qwen-3.5-4B": "mlx_lm",
    "LLM:qwen-3.5-9B-Fable5": "mlx_lm",
    "LLM:qwen-3.5-9B-DeepSeek": "mlx_lm",
    "LLM:qwen-3.5-9B": "mlx_lm",
    "LLM:qwen-3.5-coder-9B": "mlx_lm",
}

# Local model checkouts sit next to the repository rather than inside it, so the layout is
# expressed as a relative path: no developer's home directory is baked into the source and
# the same tree works after cloning elsewhere. Override with VE_MODELS_DIR when the models
# live somewhere else; an empty/unset value keeps the repository-relative default.
_PROJECT_ROOT = project_root()

_MODELS_DIR = os.path.normpath(
    str(
        Path(
            os.getenv("VE_MODELS_DIR") or (_PROJECT_ROOT / ".." / ".." / "models")
        ).resolve()
    )
)

LLM_MODEL_ALIASES = {
    "LLM:default": LLM_MODEL_ID,
    "LLM:gemma-4": "mlx-community/gemma-4-e4b-it-qat-OptiQ-4bit",
    "LLM:gemma-4-unsloth": "mlx-community/unsloth-gemma-4-E4B-it-qat-oQ4",
    "LLM:gemma-4-draft": "mlx-community/gemma-4-E4B-it-qat-assistant-bf16",
    "LLM:gemma-4-coder-3bits": f"{_MODELS_DIR}/gemma-4-12B-coder-3bit",
    "LLM:gemma-4-coder-4bits": "mlx-community/gemma-4-12b-coder-fable5-composer2.5-4bit",
    "LLM:gemma-4-coder-4.5bits": "mlx-community/gemma-4-12B-coder-fable5-composer2.5-v1-4bit-msq",
    "LLM:gemma-4-agent-3bit": f"{_MODELS_DIR}/gemma-4-12B-tau2-dynamic-3bit",
    "LLM:gemma-4-agent-4bit": f"{_MODELS_DIR}/gemma-4-12B-tau2-dynamic-4bit",
    "LLM:gemma-4-agent-OptiQ-4bit": "code-and-canvas/gemma-4-12B-agentic-fable5-composer2.5-v2-3.5x-MLX-OptiQ-4bit",
    "LLM:VibeThinker-3B-4bit": "mlx-community/VibeThinker-3B-OptiQ-4bit",
    "LLM:VibeThinker-3B-5bpw": "sahilchachra/vibethinker-3b-optiq-5bpw-mlx",
    "LLM:VibeThinker-3B-8bit": "mlx-community/VibeThinker-3B-8bit",
    "LLM:qwen-3.5-4B": "mlx-community/Qwen3.5-4B-OptiQ-4bit",
    "LLM:qwen-3.5-9B-Fable5": "mlx-community/Qwen3.5-9B-Fable-5-v1-oQ4",
    "LLM:qwen-3.5-9B-DeepSeek": "Jackrong/MLX-Qwen3.5-9B-DeepSeek-V4-Flash-4bit",
    "LLM:qwen-3.5-9B": "mlx-community/Qwen3.5-9B-OptiQ-4bit",
    "LLM:qwen-3.5-coder-9B": "nightmedia/Qwen3.5-9B-TNG-PKD-Qwopus-Coder-Fable-Polaris-mxfp4-mlx",
}

# Browser-backed chat aliases are intentionally separate from local MLX model
# registries. This prevents local cache validation, MLX loading, worker model
# switching, and the LLM control FIFO from treating Doubao as a local model.
DEEPSEEK_BROWSER_MODEL_TYPES = {
    "LLM:deepseek": "default",
    "LLM:deepseek-expert": "expert",
    "LLM:deepseek-vision": "vision",
}

M365_BROWSER_MODEL_TONES = {
    "LLM:m365-claude-opus": "Claude_Opus",
    "LLM:m365-claude-sonnet": "Claude_Sonnet",
    "LLM:m365-chatgpt-6.1": "Gpt_61_Sol_Reasoning",
    "LLM:m365-chatgpt-6": "Gpt_6_Sol_Chat",
    "LLM:m365-chatgpt-5.6": "Gpt_5_6_Reasoning",
    "LLM:m365-chatgpt-5.6-quick": "Gpt_5_6_Chat",
    "LLM:m365-research-learn": "EducationLearnAgent",
    "LLM:m365-repo-prompt-coach": "RepoPromptCoachAgent",
}

BROWSER_MODEL_ALIASES = frozenset(
    {"LLM:doubao", "LLM:qwen", *DEEPSEEK_BROWSER_MODEL_TYPES, *M365_BROWSER_MODEL_TONES}
)

# DeepSeek auto-mode sentinel, honoring the SAME environment override the
# pre-unification native parser used, the DEEPSEEK_TOOLCALL_SENTINEL env var, so
# the unified relay's injected sentinel stays configurable through the exact env
# var that governed the pre-unification path. (There is no fallback-message env
# var here: on a parse failure the relay preserves the model's original prose
# and lets the client decide — it never substitutes a canned message.)
_DEEPSEEK_ENV_SENTINEL = (
    os.getenv("DEEPSEEK_TOOLCALL_SENTINEL", "\u27e6TOOLCALL\u27e7").strip()
    or "\u27e6TOOLCALL\u27e7"
)

M365_BROWSER_AGENT_A_ID = os.getenv("M365_BROWSER_AGENT_A_ID", "")

M365_BROWSER_AGENT_B_ID = os.getenv("M365_BROWSER_AGENT_B_ID", "")

BROWSER_MODEL_METADATA = {
    "LLM:m365-research-learn": {
        "owned_by": "m365-copilot-browser",
        "root": M365_BROWSER_AGENT_A_ID + "@MOS3",
        "m365_agent": {
            "id": M365_BROWSER_AGENT_A_ID,
            "source": "MOS3",
            "tone": "Magic",
            "agent": "Agent",
            "source_scenario": "owahub",
            "product": "OwaHub",
            "agent_host": "Bizchat.FullScreen",
            "license_type": "Starter",
            "is_edu": True,
        },
        "capabilities": ["chat", "reasoning", "web", "work"],
        "supports_tools": True,
        "relay_prompt": True,
        "deepseek_harness": True,
        "deepseek_harness_tools": False,
    },
    "LLM:m365-repo-prompt-coach": {
        "owned_by": "m365-copilot-browser",
        "root": M365_BROWSER_AGENT_B_ID + "@MOS3",
        "m365_agent": {
            "id": M365_BROWSER_AGENT_B_ID,
            "source": "MOS3",
            "tone": "Reasoning",
            "agent": "Agent",
            "source_scenario": "owahub",
            "product": "OwaHub",
            "agent_host": "Bizchat.FullScreen",
            "license_type": "Starter",
            "is_edu": True,
        },
        "capabilities": ["chat", "reasoning", "web", "work"],
        "supports_tools": True,
        "relay_prompt": True,
        "deepseek_harness": True,
        "deepseek_harness_tools": False,
    },
    "LLM:m365-claude-opus": {
        "owned_by": "m365-copilot-browser",
        "root": "Claude_Opus",
        "capabilities": ["chat", "reasoning", "web", "work"],
        "supports_tools": True,
        "relay_prompt": True,
        "deepseek_harness": True,
        "deepseek_harness_tools": False,
    },
    "LLM:m365-claude-sonnet": {
        "owned_by": "m365-copilot-browser",
        "root": "Claude_Sonnet",
        "capabilities": ["chat", "reasoning", "web", "work"],
        "supports_tools": True,
        "relay_prompt": True,
        "deepseek_harness": True,
        "deepseek_harness_tools": False,
    },
    "LLM:m365-chatgpt-6.1": {
        "owned_by": "m365-copilot-browser",
        "root": "Gpt_61_Sol_Reasoning",
        "capabilities": ["chat", "reasoning", "web", "work"],
        "supports_tools": True,
        "relay_prompt": True,
        "deepseek_harness": True,
        "deepseek_harness_tools": False,
    },
    "LLM:m365-chatgpt-6": {
        "owned_by": "m365-copilot-browser",
        "root": "Gpt_6_Sol_Chat",
        "capabilities": ["chat", "web", "work"],
        "supports_tools": True,
        "relay_prompt": True,
        "deepseek_harness": True,
        "deepseek_harness_tools": False,
    },
    "LLM:m365-chatgpt-5.6": {
        "owned_by": "m365-copilot-browser",
        "root": "Gpt_5_6_Reasoning",
        "capabilities": ["chat", "reasoning", "web", "work"],
        "supports_tools": True,
        "relay_prompt": True,
        "deepseek_harness": True,
        "deepseek_harness_tools": False,
    },
    "LLM:m365-chatgpt-5.6-quick": {
        "owned_by": "m365-copilot-browser",
        "root": "Gpt_5_6_Chat",
        "capabilities": ["chat", "web", "work"],
        "supports_tools": True,
        "relay_prompt": True,
        "deepseek_harness": True,
        "deepseek_harness_tools": False,
    },
    "LLM:doubao": {
        "owned_by": "doubao-browser",
        "root": "doubao-web",
        "capabilities": ["chat"],
        "supports_tools": False,
        "relay_prompt": False,
    },
    "LLM:qwen": {
        "owned_by": "qwen-browser",
        "root": "qwen3.6-plus-web",
        "capabilities": ["chat"],
        "supports_tools": False,
        "relay_prompt": False,
    },
    "LLM:deepseek": {
        "owned_by": "deepseek-browser",
        "root": "deepseek-web-default",
        "capabilities": ["chat", "reasoning", "search", "files"],
        "supports_tools": True,
        "relay_prompt": False,
        "tool_format": "json",
        "tool_auto_detect": "sentinel",
        "tool_sentinel": _DEEPSEEK_ENV_SENTINEL,
    },
    "LLM:deepseek-expert": {
        "owned_by": "deepseek-browser",
        "root": "deepseek-web-expert",
        "capabilities": ["chat", "reasoning"],
        "supports_tools": True,
        "relay_prompt": False,
        "tool_format": "json",
        "tool_auto_detect": "sentinel",
        "tool_sentinel": _DEEPSEEK_ENV_SENTINEL,
    },
    "LLM:deepseek-vision": {
        "owned_by": "deepseek-browser",
        "root": "deepseek-web-vision",
        "capabilities": ["chat", "reasoning", "vision", "files"],
        "supports_tools": True,
        "relay_prompt": False,
        "tool_format": "json",
        "tool_auto_detect": "sentinel",
        "tool_sentinel": _DEEPSEEK_ENV_SENTINEL,
    },
}

FIM_MODEL_BACKENDS = {
    "FIM:default": "mlx_lm",
    "FIM:qwen-2.5-coder-1.5B": "mlx_lm",
    "FIM:qwen-2.5-coder-7B": "mlx_lm",
}

FIM_MODEL_ALIASES = {
    "FIM:default": FIM_MODEL_ID,
    "FIM:qwen-2.5-coder-1.5B": "mlx-community/Qwen2.5-Coder-1.5B-bf16",
    "FIM:qwen-2.5-coder-7B": "mlx-community/Qwen2.5-Coder-7B-4bit",
}

EMBED_MODEL_ALIASES = {
    "embed:default": EMBED_MODEL_ID,
    "embed:jina-v5": "jinaai/jina-embeddings-v5-text-small-retrieval-mlx",
    "embed:voyage-4": f"{_MODELS_DIR}/voyage-4-nano-bf16",
    "embed:nomic": "mlx-community/nomicai-modernbert-embed-base-4bit",
}

RERANK_MODEL_ALIASES = {
    "rerank:default": RERANK_MODEL_ID,
    "rerank:jina-v3": "jinaai/jina-reranker-v3-mlx",
    "rerank:qwen3-0.6B": "mlx-community/Qwen3-Reranker-0.6B-mxfp8",
    "rerank:qwen3-vl-2B": f"{_MODELS_DIR}/Qwen3-VL-Reranker-2B-mlx",
}

MODEL_REVISIONS = {}

DEFAULT_EMBED_MAX_LENGTH = 512

DEFAULT_EMBED_BATCH_SIZE = 16

DEFAULT_RERANK_BATCH_SIZE = 8

DEFAULT_RERANK_INSTRUCTION = "Retrieve documents relevant to the user's query."

LOAD_EMBED_MODEL_ON_START = True

LOAD_RERANK_MODEL_ON_START = True

EMBEDDING_TRUNCATE_NORMALIZE_DEFAULT = True

VE_LLM_LOG_DEBUG_MAX_CHARS = 1200

FIM_PREFIX_TOKEN = "<|fim_prefix|>"

FIM_SUFFIX_TOKEN = "<|fim_suffix|>"

FIM_MIDDLE_TOKEN = "<|fim_middle|>"

FIM_PAD_TOKEN = "<|fim_pad|>"

FILE_SEP_TOKEN = "<|file_sep|>"

FIM_PROFILES = {
    "qwen": {
        "prefix": "<|fim_prefix|>",
        "suffix": "<|fim_suffix|>",
        "middle": "<|fim_middle|>",
        "pad": "<|fim_pad|>",
        "file_sep": "<|file_sep|>",
        "canonicalize_continue": True,
    },
    "continue": {
        "prefix": "<fim_prefix>",
        "suffix": "<fim_suffix>",
        "middle": "<fim_middle>",
        "pad": "<fim_pad>",
        "file_sep": "<file_sep>",
        "canonicalize_continue": False,
    },
    "none": {
        "prefix": "",
        "suffix": "",
        "middle": "",
        "pad": "",
        "file_sep": "",
        "canonicalize_continue": False,
    },
}

MODEL_FIM_PROFILE = {
    "FIM:qwen-2.5-coder-7B": "qwen",
    "FIM:qwen-2.5-coder-1.5B": "qwen",
    "FIM:default": "qwen",
    "LLM:default": "none",
    # 如果以后有非 Qwen FIM 模型：
    # "FIM:starcoder": "continue",
    # "FIM:deepseek-coder": "continue",
}

VLM_STOP_SEQUENCES = [
    "<tool_call>",
    "<|tool_call|>",
    "<tool_call|>",
    "<|tool_response|>",
    "<tool_response|>",
    "<|channel|>",
    "<channel|>",
    "<|channel|>thought",
    "<|channel|>analysis",
    "<|channel|>tool",
    "<|turn|>user",
    "<|turn|>model",
]

_TTS_THINK_OPEN_RE = re.compile(
    r"<\s*think\s*>",
    re.IGNORECASE,
)

_TTS_THINK_CLOSE_RE = re.compile(
    r"<\s*/\s*think\s*>",
    re.IGNORECASE,
)

LLM_JOB_QUEUE = queue.Queue(maxsize=32)

LLM_WORKER_START_LOCK = threading.Lock()

LLM_WORKER_READY = threading.Event()

LLM_WORKER_STOPPED = threading.Event()

LLM_WORKER_THREAD = None

LLM_WORKER_THREAD_ID = None

LLM_CURRENT_MODEL_ID = None

LLM_MODEL_LOCK = threading.Lock()

LLM_CONTROL_FIFO = "/tmp/llm_control.fifo"

LLM_FORCED_MODEL = None

LLM_FORCED_MODEL_LOCK = threading.Lock()

LLM_CONTROL_THREAD = None

mlx_vlm_model = None

mlx_vlm_processor = None

MLX_VLM_CURRENT_MODEL_ID = None

mlx_vlm_apc_manager = None

MLX_VLM_APC_MODEL_ID = None

MLX_VLM_DRAFT_MODEL = None

MLX_VLM_DRAFT_KIND = None

MLX_VLM_DRAFTER_ID = None

MLX_VLM_DRAFTER_TARGET_ID = None

embed_model = None

embed_processor = None

embed_model_id_loaded = None

rerank_model = None

rerank_processor = None

rerank_model_id_loaded = None

# Strong references retained only during process shutdown. Moving MLX-backed objects here
# lets the worker clear its business-visible model state without synchronously triggering
# native destructors, gc.collect(), or Metal cache cleanup on the shutdown path.
_LLM_PROCESS_EXIT_MODEL_RETENTION = []

DEFAULT_VOICE = "zh-CN-XiaoxiaoNeural"

MAX_CHUNK_LENGTH = 200

WHISPER_MODEL_SIZE = "turbo"

WHISPER_DEVICE = "cpu"

WHISPER_COMPUTE_TYPE = "int8"

EXPOSE_AUX_MODELS_IN_MODELS_API = True

MCP_PORT = 5001

HTTP_PORT = 5002

VE_BLE_REMOTE_ENABLED = os.getenv("VE_BLE_REMOTE_ENABLED", "0") == "1"

VE_BLE_REMOTE_MAC = os.getenv("VE_BLE_REMOTE_MAC", "")

VE_BLE_REMOTE_KEY = os.getenv("VE_BLE_REMOTE_KEY", "")

VE_BLE_REMOTE_SERVICE_UUID = os.getenv(
    "VE_BLE_REMOTE_SERVICE_UUID", "0000fe95-0000-1000-8000-00805f9b34fb"
)

_BLE_REMOTE_SERVICE_UUID_NORM = VE_BLE_REMOTE_SERVICE_UUID.strip().casefold()

_BLE_REMOTE_ACTIONS = {
    bytes.fromhex(os.getenv("VE_BLE_REMOTE_BACKWARD", "0c4e0101")): "seek_backward",
    bytes.fromhex(os.getenv("VE_BLE_REMOTE_FORWARD", "0c4e0102")): "seek_forward",
    bytes.fromhex(os.getenv("VE_BLE_REMOTE_PAUSE", "0e4e0101")): "pause",
    bytes.fromhex(os.getenv("VE_BLE_REMOTE_PLAY", "0e4e0102")): "play",
}

_BLE_REMOTE_SUBSCRIBERS: set[queue.Queue] = set()

_BLE_REMOTE_SUBSCRIBERS_LOCK = threading.Lock()

_BLE_REMOTE_THREAD: threading.Thread | None = None

_BLE_REMOTE_THREAD_LOCK = threading.Lock()

_BLE_REMOTE_STOP = threading.Event()

EMPTY_AUDIO_F32 = np.empty(0, dtype=np.float32)

# 麦克风输入保持原来的 48 kHz。
AUDIO_INPUT_SAMPLE_RATE = 48000

# Whisper 最终输入。
WHISPER_SAMPLE_RATE = 16000

# 尚未创建输出流时的安全回退值。
DEFAULT_OUTPUT_SAMPLE_RATE = 44100

# 当前实际 OutputStream 使用的采样率。
CURRENT_OUTPUT_SAMPLE_RATE = DEFAULT_OUTPUT_SAMPLE_RATE

BLOCK_SIZE = 1024

# Maximum audio buffer length (seconds) to prevent memory issues
MAX_RECORDING_SECONDS = 300

MAX_AUDIO_BUFFER_SIZE = AUDIO_INPUT_SAMPLE_RATE * MAX_RECORDING_SECONDS

# HTTP uploads are read into memory before faster-whisper decodes them.  Keep a
# hard limit so a malformed or accidental large request cannot exhaust memory.
MAX_HTTP_AUDIO_UPLOAD_BYTES = 100 * 1024 * 1024

MAX_HTTP_TTS_BYTES = 100 * 1024 * 1024

# TTS 合并配置
TTS_MERGE_WINDOW = 0.5  # 合并窗口（秒）

TTS_MERGE_MAX_SIZE = 3000  # 合并最大字符数

_TTS_REASONING_LOCK = threading.Lock()

_TTS_REASONING_ACTIVE = False

_TTS_HUD_HIDE_TIMER = None

_TTS_HUD_HIDE_LOCK = threading.Lock()

_TTS_HUD_HIDE_GENERATION = 0

TTS_CONSUMER_THREAD = None

TTS_CONSUMER_LOCK = threading.Lock()

TTS_FFMPEG_WRITE_BUFFER_BYTES = 32 * 1024

GLOBAL_AUDIO_QUEUE_PUT_TIMEOUT = 5.0

AUDIO_RECOVERY_MAX_FAILURES = 3

AUDIO_RECOVERY_BASE_BACKOFF = 0.5

AUDIO_RECOVERY_MAX_BACKOFF = 30.0

AUDIO_PROBATION_SECONDS = 0.75

AUDIO_PROBATION_POLL_INTERVAL = 0.025

AUDIO_CALLBACK_MAX_AGE = 1.5

# TTS 首句预缓冲(毫秒): 在开始【入队/播放】前, 先攒够这么多【真实解码音频】再放。
# 这是脚本原生机制(旧代码硬编码 ENABLE_PREBUFFER, 此处提升为 env 开关, 便于免改代码 A/B)。
# 与已移除的 "fresh-stream lead-in" 的本质区别:
#   - lead-in(已删): 在真实音频【前面塞】一段极低电平 dither/静音 —— 实测把"连续弱信号窗口"
#     从 ~190ms(TTS 前导)拉长到 ~310ms, 反而更易让蓝牙 A2DP 掉电、首句被 ramp 削头 = 负优化。
#   - prebuffer(本项): 【不前置任何弱信号】, 只是先攒 N ms 真实音频再一次性喂出, 防网络抖动/
#     欠载导致的开头断续。默认 0 = 关闭(与旧 ENABLE_PREBUFFER=False 行为一致), 追求极限低延迟。
# 冷启动首句吞字若源于蓝牙功放 ramp, prebuffer 不保证根治(内容开头仍是 TTS 前导静音), 但它是
# 更干净的原生手段, 且绝不制造额外弱信号窗口。可先试 150 观察。
VE_TTS_PREBUFFER_MS = max(0.0, float(os.getenv("VE_TTS_PREBUFFER_MS", "0")))

# 冷启动输出 prime: 空闲 callback 写零并不能证明蓝牙功放已经打开。首次真实语音前发送一段
# 有淡入淡出的低电平双音并等待 callback 确认消费，作为可牺牲的硬件 ramp 载荷。只在冷启动
# consumer 时执行；热流不重复。幅度 0 可禁用，便于 A/B。
VE_TTS_OUTPUT_PRIME_MS = max(0.0, float(os.getenv("VE_TTS_OUTPUT_PRIME_MS", "280")))

VE_TTS_OUTPUT_PRIME_AMPLITUDE = min(
    0.05,
    max(0.0, float(os.getenv("VE_TTS_OUTPUT_PRIME_AMPLITUDE", "0.012"))),
)

VE_TTS_OUTPUT_PRIME_TIMEOUT = max(
    0.5,
    float(os.getenv("VE_TTS_OUTPUT_PRIME_TIMEOUT", "3.0")),
)

# 【诊断】首句 PCM dump: 设为文件路径时, 把本进程【第一条】utterance【实际入队的 PCM】
# (即 20ms 淡入后的真实音频, 逐字节 = 回调会播的内容)一次性写成 WAV。
# 用途: 一刀切分"丢字"病因 —— 打开 WAV 听/看波形:
#   开头"收到了"在   -> 数据完整, 吞字是蓝牙硬件 ramp 削的(内容层无法根治, 只能 warmup);
#   开头就缺        -> 数据丢失(上游 Edge-TTS/ffmpeg 启动丢帧或淡入吃多), 可精确定位修。
# 默认空 = 关闭, 零热路径开销; 每进程只 dump 一次。
VE_TTS_DUMP_FIRST_PCM = os.getenv("VE_TTS_DUMP_FIRST_PCM", "").strip()

_VE_FIRST_PCM_DUMPED = False

AUDIO_FAULT_HISTORY_SIZE = 32

LOCAL_PLAYBACK_FENCE_TIMEOUT = 180.0

AUDIO_OUTPUT_CLOSE_MAX_ATTEMPTS = 3

AUDIO_SHUTDOWN_CALL_TIMEOUT = max(
    0.5, float(os.getenv("AUDIO_SHUTDOWN_CALL_TIMEOUT", "3.0"))
)

AUDIO_ROUTE_MONITOR_SWIFT = os.path.realpath(
    os.path.expanduser(
        os.getenv(
            "AUDIO_ROUTE_MONITOR_SWIFT",
            os.path.join(
                str(project_root()),
                "tools",
                "audio_route_monitor.swift",
            ),
        )
    )
)

AUDIO_ROUTE_MONITOR_BIN = os.path.realpath(
    os.path.expanduser(
        os.getenv(
            "AUDIO_ROUTE_MONITOR_BIN",
            os.path.join(
                str(project_root()),
                "tools",
                "audio_route_monitor",
            ),
        )
    )
)

# Edge TTS 在连续这么长时间没有返回任何流事件时，
# 认为当前网络流已经失去响应。
EDGE_TTS_STREAM_IDLE_TIMEOUT = 20.0

# 等待 Edge TTS 下一条流事件时，检查取消状态的频率。
EDGE_TTS_CANCEL_POLL_INTERVAL = 0.10

OUTPUT_CALLBACK_LAST_AT = 0.0

OUTPUT_CALLBACK_COUNT = 0

# DICTATION
GLOBAL_DICTATION_USE_APPLE_SPEECH = True

GLOBAL_DICTATION_CORRECTION_MIN_CHARS = 12

CURRENT_APPLE_SPEECH_PROCESS = None

CURRENT_APPLE_SPEECH_PROCESS_LOCK = threading.Lock()

APPLE_SPEECH_START_LOCK = threading.Lock()

_APPLE_SPEECH_REAPER_LOCK = threading.Lock()

_APPLE_SPEECH_REAPER_KEYS = set()

_LAST_APPLE_SPEECH_EXIT_AT = 0.0

_APPLE_KWS_RESUME_NOT_BEFORE = 0.0

_APPLE_KWS_RESUME_LOCK = threading.Lock()

APPLE_SPEECH_RESTART_GAP = 1.2

APPLE_SPEECH_FINAL_EXIT_TIMEOUT = 8.0

# 听写静音自停: 收到过识别内容后, 连续多久没有新 partial 即视为"说完了", 走优雅收尾
# (SIGUSR1 -> helper 出 final)。仅用于 wake 单句听写(generation 与 question_generation
# 均为 None); Ctrl 听写/问答录音保持原行为, 不因停顿被截断。没说过话时仍由硬墙钟兜底。
APPLE_SPEECH_SILENCE_STOP_SECONDS = max(
    1.0, float(os.getenv("APPLE_SPEECH_SILENCE_STOP_SECONDS", "2.5"))
)

APPLE_SPEECH_REAPER_LOG_INTERVAL = 15.0

DICTATION_LOCALE_EN = "en-US"

DICTATION_LOCALE_ZH = "zh-CN"

DICTATION_LOCALE_DEFAULT = DICTATION_LOCALE_ZH

GLOBAL_DICTATION_FINAL_CORRECT = True

GLOBAL_DICTATION_SILENT_FINALIZE = False

GLOBAL_DICTATION_SHOW_DONE = True

GLOBAL_DICTATION_LIVE_HUD = True

GLOBAL_DICTATION_SKIP_PORTAUDIO_PRECHECK_FOR_APPLE = True

APPLE_SPEECH_RELEASE_COOLDOWN = 0.8

APPLE_SPEECH_RELEASE_COOLDOWN_AFTER_CANCEL = 1.0

# 更快启动 live preview
GLOBAL_DICTATION_FIRST_PARTIAL_DELAY = 0.08

# 后续刷新间隔
GLOBAL_DICTATION_PARTIAL_INTERVAL = 0.45

# 至少录这么久才尝试识别；太短 Whisper 也没东西可识别
GLOBAL_DICTATION_PARTIAL_MIN_SECONDS = 0.35

# HUD live 阶段最多拿最近这么多秒的累计音频做 preview
GLOBAL_DICTATION_PARTIAL_WINDOW_SECONDS = 4

GLOBAL_DICTATION_HUD_HEARTBEAT = False

MAX_LIVE_HUD_TEXT_CHARS = 4096

CURRENT_CANCEL_EVENT = None

CURRENT_CANCEL_LOCK = threading.Lock()

WHISPER_LOCK = threading.Lock()

WHISPER_MODEL_LOAD_LOCK = threading.Lock()

WHISPER_MODEL = None

WHISPER_PRELOAD = False

SERVER_SHUTTING_DOWN = threading.Event()

# 🌟 全局双按 ESC 检测上下文
ESC_CANCEL_CONTEXT = "tts_global"

# 🌟 全局 FIFO 文本队列 (存放字典) - 限制队列大小防止无限增长
TTS_TEXT_QUEUE = queue.Queue(maxsize=200)

IS_SPEAKING = False

# 【KWS 抢占预热】TTS 即将播放时, 请 apple KWS 提前让麦(terminate helper -> 释放 HFP)的信号。
# 目的: MCP speak / 任意 TTS 入口触发时, apple KWS 的 helper 可能仍占着 HFP 麦。若此
# 刻建 A2DP 输出流, 会先建在 HFP、之后 helper 释麦切 A2DP 再 recreate = 两次建流。置此信号让 KWS
# 先让麦, 等切到 A2DP 稳定后【一次】把输出流建在 A2DP 上, 消除第二次 recreate。
# 生命周期: 由 speak 入口在建流前置位, 由 TTS consumer 在播放全部结束(队列空、IS_SPEAKING 落
# False)时清除 —— 与 IS_SPEAKING 无缝衔接, 覆盖"请求->首次 IS_SPEAKING"空窗, 无竞态。
# 仅在 VE_TTS_KWS_PREEMPT_PREWARM 开启且 voice chat 模式下才会被置位; 否则恒 clear, 让麦门不受影响。
_TTS_PREEMPT_KWS = threading.Event()

# 串行化 KWS 让麦、route settle、建流和 prime。所有 TTS 入口共用同一提交边界，避免两套
# prewarm 同时建流或其中一套只看 consumer thread 存活就误判“已热”。
_TTS_OUTPUT_PREPARE_LOCK = threading.Lock()

GLOBAL_AUDIO_QUEUE = queue.Queue(maxsize=256)

OUTPUT_STREAM = None

OUTPUT_STREAM_DEVICE_SIGNATURE = None

OUTPUT_STREAM_LOCK = threading.RLock()

TTS_OUTPUT_RECOVERY_REQUIRED = threading.Event()

AUDIO_ROUTE_MONITOR_PROCESS = None

AUDIO_ROUTE_MONITOR_PROCESS_LOCK = threading.Lock()

AUDIO_ROUTE_MONITOR_THREAD = None

AUDIO_ROUTE_MONITOR_STOP = threading.Event()

AUDIO_ROUTE_MONITOR_READY = threading.Event()

AUDIO_ROUTE_CHANGE_PENDING = threading.Event()

# 输入设备可能发生变化(增/删/默认切换)的通知。由 CoreAudio route monitor 在
# devices / default_input 事件时置位, 供等待麦克风的消费者(如 voice chat)即时唤醒,
# 取代固定间隔轮询。持久 set; 消费者在等待前 clear、被唤醒后重新探测真实可用性。
AUDIO_INPUT_DEVICE_CHANGED = threading.Event()

AUDIO_ROUTE_CHANGE_LOCK = threading.Lock()

AUDIO_ROUTE_CHANGE_TIMER = None

AUDIO_ROUTE_CHANGE_SEQUENCE = 0

AUDIO_ROUTE_CHANGE_DEBOUNCE_SECONDS = 1.0

AUDIO_ROUTE_LAST_CHANGE_AT = 0.0

AUDIO_ROUTE_MIN_STABLE_SECONDS = 2.0

AUDIO_ROUTE_LAST_SWIFT_SNAPSHOT = None

AUDIO_ROUTE_LAST_OUTPUT_ID = None

AUDIO_ROUTE_LAST_OUTPUT_NAME = None

AUDIO_ROUTE_LAST_INPUT_ID = None

AUDIO_ROUTE_LAST_INPUT_NAME = None

# 语音助手静音恢复: 上次为哪个 CoreAudio 输入设备 id 做过强制 PortAudio 刷新。用于区分
# "新输入设备接入(需强制刷新露出新麦)"与"同一设备 A2DP<->HFP profile 抖动(输入 id 不变,
# 绝不能重复 terminate/reinit, 否则与 KWS 反复对撞)"。
# 名字判据不可靠, check_audio_input_device 也不行
# (内置麦恒可用 -> 恒 True)。
_VE_LAST_REFRESHED_INPUT_ID = None

# 当前 CoreAudio 设备表里"带输入流"的设备 id 集合, 由 route-monitor 的
# started / devices 事件携带的 input_device_ids 字段刷新。用于精确判断"上次刷新过的输入
# 设备是否还在表中": 不在 -> 它真被移除了(而非同设备 A2DP<->HFP profile 抖动, 那种抖动
# input id 不变、设备仍在表), 于是失效去重标记让重连必刷新一次露出新麦。相比在 devices
# 事件里"盲目重置", 这里不会因拔一个纯输出设备(如 USB 音箱)而误刷、无谓打断 KWS/播报。
_AUDIO_INPUT_DEVICE_IDS = frozenset()

# route monitor 是否至少上报过一次 input_device_ids 字段。只有确认新版 Swift 二进制在
# 发这个字段时, 才可用"空集 = 无麦"当权威闸门; 旧二进制不发该字段(集合恒空), 若据此拦截
# 会把有麦也误判为无麦而永不启动 helper。此标志置真前, apple 路径回退到"让 helper 去探"。
_AUDIO_INPUT_DEVICE_IDS_SEEN = False

# 忠实镜像 CoreAudio【当前默认输入设备 id】: 每个 route 事件(started + 所有 audio_route_
# changed)都按 event["default_input_id"] 刷新, 字段缺失即 None。emitEvent 每个事件都并入
# outputSnapshot(), 无默认输入时该字段直接不出现 -> 本变量严格反映"当下有无默认输入"。
# 【与 AUDIO_ROUTE_LAST_INPUT_ID 的关键区别】: 后者在移除(input_id=None)时【故意保留旧值】
# (如关耳机后仍为 165), 供静音恢复的 force_refresh 去重复用(见 _ve_note_input_device_
# removed), 因此【不能】用来判"当前无麦"—— 正是"连了再关"仍 loop 的根因。本变量无此包袱,
# None 严格等价于 helper 打开默认输入报 code=10 的条件, 专供无麦闸门判据 (b)。
_AUDIO_DEFAULT_INPUT_ID = None

# ==================== Interactive Question Recording ====================
# 🔧 新增：全局状态标记，防止多个 listener 冲突
IS_DICTATION_ACTIVE = False

DICTATION_LOCK = threading.Lock()

QUESTION_RECORDING_LOCK = threading.RLock()

QUESTION_RECORDING_ACTIVE = False

# 每开启一个新问题就递增。
# 防止上一题遗留的 ESC Timer 跳过下一题。
QUESTION_RECORDING_GENERATION = 0

QUESTION_RECORDING_STOP = threading.Event()

QUESTION_RECORDING_SKIP = threading.Event()

QUESTION_RECORDING_CANCEL_ALL = threading.Event()

QUESTION_RECORDING_ESC_TIMER = None

QUESTION_RECORDING_LAST_ESC_AT = 0.0

_dictation_state = "idle"

_dictation_cancel = False

_dictation_stop = False

_dictation_state_lock = threading.Lock()

_dictation_generation = 0

_dictation_state_changed_at = time.monotonic()

_dictation_shortcut_block_until = 0.0

_dictation_started_at = 0.0

# Quartz keyboard event tap
_keyboard_event_tap_started = False

_keyboard_event_tap_port = None

_keyboard_event_tap_runloop = None

# Dictation Enter behavior
_dictation_submit_after_insert = False

# Modifier double-tap detection
_last_ctrl_tap_at = 0.0

_last_ctrl_opt_tap_at = 0.0

_modifier_down_since = {}

_ctrl_tap_had_option = {}

_MODIFIER_STATE_LOCK = threading.RLock()

SYNTHETIC_ENTER_EVENT_TAG = 0x564F494345454E54

_suppress_plain_ctrl_until = 0.0

_last_appkit_media_event_at = 0.0

_last_esc_tap_at = 0.0

_suppress_esc_until = 0.0

DOUBLE_TAP_WINDOW = 0.45

ESC_DOUBLE_TAP_WINDOW = 0.45

MAX_MODIFIER_TAP_DURATION = 0.35

_appkit_media_monitor = None

MEDIA_KEY_SUBTYPE = 8

NX_KEYTYPE_MUTE = 7

NX_KEYTYPE_PLAY = 16

NX_KEYTYPE_NEXT = 17

NX_KEYTYPE_PREVIOUS = 18

NX_KEYTYPE_FAST = 19

NX_KEYTYPE_REWIND = 20

NX_KEYTYPE_SOUND_UP = 0

NX_KEYTYPE_SOUND_DOWN = 1

# 全局事件循环引用，用于清理异步资源
_main_event_loop = None

_shutdown_complete = threading.Event()

# Cleanup should be idempotent because it can be called from atexit,
# signal handlers, and the main finally block.
_cleanup_started = threading.Event()

# ---------------------------------------------------------------------
# Process-wide asyncio loop dedicated to Edge-TTS network streaming.
#
# This loop:
# - is created exactly once;
# - runs in one dedicated daemon thread;
# - remains alive for the process lifetime;
# - receives Edge-TTS coroutines through run_coroutine_threadsafe();
# - never performs PortAudio operations.
# ---------------------------------------------------------------------
TTS_ASYNC_LOOP: Optional[asyncio.AbstractEventLoop] = None

TTS_ASYNC_LOOP_THREAD: Optional[threading.Thread] = None

TTS_ASYNC_LOOP_READY = threading.Event()

TTS_ASYNC_LOOP_STOPPED = threading.Event()

TTS_ASYNC_LOOP_START_LOCK = threading.Lock()

# concurrent.futures.Future returned by run_coroutine_threadsafe()
#
# Mapping:
#     future -> audio_generation
#
# The generation value lets the control side cancel every coroutine
# belonging to an invalidated playback generation.
TTS_ASYNC_FUTURES: dict[
    concurrent.futures.Future,
    int,
] = {}

TTS_ASYNC_FUTURES_LOCK = threading.Lock()

TAVILY_API_KEY = os.environ.get(
    "TAVILY_API_KEY",
    "",
).strip()

TAVILY_SEARCH_DEPTH = "basic"

TAVILY_TOPIC = "general"

# ==================== Local Voice Chat (Wake-Word) Subsystem ====================
# grep anchor: VE_VOICE_CHAT
#
# 纯新增本机语音助手闭环:
#   sherpa-onnx zero-shot KWS(常驻监听) -> 唤醒词 -> Apple Speech 采集一句 ->
#   本机 /v1/chat/completions 流式(source=xiaoai 旁路) -> SpeechChunkCoalescer
#   断句 -> Edge-TTS 朗读 -> 等播报结束 -> 恢复监听。
# 双击右⌘(keycode 54)切换监听开/关,独立于听写。
# 复用(不重造): SpeechChunkCoalescer / _run_apple_speech_dictation /
#              speak_local_async / HTTP_PORT chat endpoint / clean_text_for_tts / hud。
VE_VOICE_CHAT_ENABLED = os.getenv("VE_VOICE_CHAT_ENABLED", "0").strip() == "1"

# Apple Speech 是否用设备端(离线)识别。默认在线(与既有听写路径一致,
# 已验证稳定); 置 1 走 on-device, 但该路径未充分验证, 需另行确认。
VE_VOICE_CHAT_APPLE_ON_DEVICE = os.getenv("SPEECH_HELPER_ON_DEVICE", "0").strip() == "1"

# 发恢复提示前等 CoreAudio route 稳定的上限(秒)。用 wait_for_audio_route_stability
# 等拓扑 AUDIO_ROUTE_MIN_STABLE_SECONDS(2s) 无新变化才返回, 自适应不同蓝牙耳机的连接
# 耗时(而非固定延迟), 避免设备还没连稳就发 TTS。须 > MIN_STABLE + 典型连接耗时。
VE_VOICE_CHAT_ROUTE_SETTLE_TIMEOUT = max(
    2.0, float(os.getenv("VE_VOICE_CHAT_ROUTE_SETTLE_TIMEOUT", "8.0"))
)

# 【KWS 抢占预热】开关(【默认开】: 默认值 "1"; 设 0 关闭退回旧行为)。
# 覆盖 _run_apple_session.finally 覆盖不到的路径(典型: M365 -> MCP speak 工具 -> speak_local_async,
# 不经唤醒->回答, apple KWS 只是被动让麦)。开启后: 任意 TTS 入口(speak_local_async)在建输出流前,
# 先置 _TTS_PREEMPT_KWS 让 apple KWS 主动让麦释放 HFP、等切 A2DP 稳定, 再把流一次建在 A2DP,
# 消除"HFP 建流 + 释麦切 A2DP recreate"的两次建流。已实测: MCP speak 触发仅 1 次建流、
# 内容零丢失、播完 KWS 正常恢复监听(session listening), 故转为默认开。
# 代价: 首次 TTS(冷启动)会多等 KWS 让麦 + route 稳(~<1s); 且此期间 KWS 让麦短暂不监听唤醒词。热流
# (consumer 已运行)零开销。动到 KWS 让麦体系, 若发现唤醒被吞/恢复慢, 设 VE_TTS_KWS_PREEMPT_PREWARM=0
# 关闭退回。
VE_TTS_KWS_PREEMPT_PREWARM = os.getenv("VE_TTS_KWS_PREEMPT_PREWARM", "1").strip() == "1"

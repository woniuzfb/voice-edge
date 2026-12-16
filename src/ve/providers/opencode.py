from __future__ import annotations
import concurrent.futures
import ve.core.http_utils as _m_ve_core_http_utils
import tempfile
from ve.core.config import _parse_opencode_doc_protocols
from ve.core.config import _infer_opencode_protocol
from ve.core.config import _clean_opencode_remote_entry
from ve.core.config import _clean_opencode_catalog_entry
from ve.core.config import OPENCODE_MODEL_OVERRIDES
from ve.core.config import OPENCODE_EXTRA_MODELS
from pathlib import Path
from ve.core.config import OPENCODE_USER_AGENT
from ve.core.config import OPENCODE_TOTAL_TIMEOUT_SECONDS
from ve.core.config import OPENCODE_STREAM_IDLE_TIMEOUT_SECONDS
from ve.core.config import OPENCODE_RETRY_BASE_SECONDS
from ve.core.config import OPENCODE_MAX_INFLIGHT_PER_KEY
from ve.core.config import OPENCODE_MAX_ATTEMPTS
from ve.core.config import OPENCODE_KEY_SELECTION_STRATEGY
from ve.core.config import OPENCODE_KEY_SELECTION_OPTS
from ve.core.config import OPENCODE_KEY_COOLDOWN_SECONDS
from ve.core.config import OPENCODE_GLOBAL_RATE_DELAY_SECONDS
from ve.core.config import OPENCODE_FIRST_EVENT_TIMEOUT_SECONDS
from ve.core.config import OPENCODE_CONNECT_TIMEOUT_SECONDS
from ve.core.config import OPENCODE_ANTHROPIC_VERSION

from typing import (
    Any,
    AsyncGenerator,
)
from starlette.responses import JSONResponse, Response, StreamingResponse
import aiohttp
import asyncio
from dataclasses import dataclass
import hashlib
import json
import os
import re
import secrets
import threading
import time
import urllib.parse
import uuid

import ve.providers.openrouter as _m_ve_providers_openrouter
from ve.core.config import (
    OPENCODE_ALTERNATE_MODEL_PREFIX,
    OPENCODE_BASE62_ALPHABET,
    OPENCODE_DEFAULT_MAX_TOKENS,
    OPENCODE_ENDPOINT_BASE_URLS,
    OPENCODE_FREE_MODEL_SUFFIX,
    OPENCODE_FREE_TIER_REQUIRED_TOOLS,
    OPENCODE_FREE_TIER_USER_AGENT,
    OPENCODE_GO_ENDPOINT,
    OPENCODE_LOCAL_REQUEST_FIELDS,
    OPENCODE_MODEL_PREFIX,
    OPENCODE_PROTOCOL_CAPABILITIES,
    OPENCODE_PROTOCOL_CHAT,
    OPENCODE_PROTOCOL_GOOGLE,
    OPENCODE_PROTOCOL_MESSAGES,
    OPENCODE_PROTOCOL_RESPONSES,
    OPENCODE_PROTOCOL_SYSTEMONE,
    OPENCODE_SCHEMA_KEYS_UNSUPPORTED_BY_GOOGLE,
    OPENCODE_SESSION_ID_PREFIX,
    OPENCODE_ZEN_ENDPOINT,
    _http_log,
    _parse_strict_bool,
)
from ve.core.http_utils import _close_aiohttp_session_shielded
from ve.protocol.browser_relay import _content_to_text
from ve.protocol.sse import (
    DISABLED_REASONING_EFFORTS,
    _ClosingStreamingResponse,
    _SSE_DONE_FRAME,
    _chat_sse_data,
    map_reasoning_effort_to_gemini_level,
    parse_optional_bool,
    safe_normalize_reasoning_effort,
)


@dataclass(frozen=True)
class OpenCodeModelSpec:
    """A published OpenCode model: endpoint (zen|go) + upstream protocol."""

    public_id: str
    endpoint: str
    upstream_id: str
    protocol: str
    capabilities: frozenset[str] = frozenset({"chat", "completions", "stream"})

    @classmethod
    def from_public_id(cls, public_id: str) -> "OpenCodeModelSpec":
        """Build a spec from an explicit `opencode:<endpoint>/<model-id>` id."""
        endpoint, upstream_id = _opencode_parse_public_id(public_id)
        if endpoint is None or not upstream_id:
            raise ValueError(
                "OpenCode model id must look like "
                f"'{OPENCODE_MODEL_PREFIX}{OPENCODE_ZEN_ENDPOINT}|"
                f"{OPENCODE_GO_ENDPOINT}/<model-id>': {public_id!r}"
            )
        protocol = _opencode_protocol_for(endpoint, upstream_id)
        if protocol not in OPENCODE_PROTOCOL_CAPABILITIES:
            raise ValueError(
                f"Model '{endpoint}/{upstream_id}' has unsupported protocol {protocol!r}"
            )
        return cls(
            public_id=f"{OPENCODE_MODEL_PREFIX}{endpoint}/{upstream_id}",
            endpoint=endpoint,
            upstream_id=upstream_id,
            protocol=protocol,
            capabilities=OPENCODE_PROTOCOL_CAPABILITIES[protocol],
        )

    def as_openai_model(self) -> dict[str, Any]:
        return {
            "id": self.public_id,
            "object": "model",
            "created": 0,
            "owned_by": f"opencode-{self.endpoint}",
            "root": self.upstream_id,
            "endpoint": self.endpoint,
            "protocol": self.protocol,
            "capabilities": sorted(self.capabilities),
        }


@dataclass
class OpenCodeKeyState:
    secret: str
    key_id: str
    inflight: int = 0
    disabled_until: float = 0.0
    failures: int = 0
    last_used: float = 0.0


class OpenCodeNoKeyError(RuntimeError):
    def __init__(self, wait_seconds: float = 0.0):
        self.wait_seconds = max(0.0, float(wait_seconds))
        super().__init__(
            "No OpenCode API key is available"
            + (f"; retry in {self.wait_seconds:.0f}s" if self.wait_seconds else "")
        )


class OpenCodeRequestError(RuntimeError):
    """An upstream request failed before any body was produced."""

    def __init__(self, response: Response):
        self.response = response
        super().__init__(_opencode_error_message(getattr(response, "body", b"")))


class OpenCodeStreamError(RuntimeError):
    """An upstream stream reported an error (or broke) after it had started."""


def _opencode_parse_api_keys() -> list[str]:
    raw = os.getenv("VE_OPENCODE_API_KEYS", "").strip()
    if not raw:
        return []
    if raw.startswith("["):
        try:
            decoded = json.loads(raw)
        except json.JSONDecodeError as exc:
            raise RuntimeError(
                "VE_OPENCODE_API_KEYS must be JSON or comma/newline separated"
            ) from exc
        if not isinstance(decoded, list):
            raise RuntimeError("VE_OPENCODE_API_KEYS JSON must be an array")
        values = [str(value).strip() for value in decoded]
    else:
        values = [part.strip() for part in re.split(r"[,\r\n]+", raw)]
    return list(dict.fromkeys(value for value in values if value))


def _opencode_mask(key: str) -> str:
    if len(key) <= 8:
        return "****"
    return f"{key[:4]}****{key[-4:]}"


def _opencode_env_bool(name: str, *, default: bool) -> bool:
    """Read a boolean environment flag; invalid values fall back to default."""
    raw = os.getenv(name)
    if raw is None or not raw.strip():
        return default
    try:
        return parse_optional_bool(raw.strip(), default=default, field_name=name)
    except ValueError:
        _http_log.warning("Ignoring invalid %s=%r; using %s", name, raw, default)
        return default


def _opencode_free_only() -> bool:
    """VE_OPENCODE_FREE (default 1): publish only '-free' Zen models."""
    return _opencode_env_bool("VE_OPENCODE_FREE", default=True)


def _opencode_go_enabled() -> bool:
    """VE_OPENCODE_GO (default 0): publish OpenCode Go models as well."""
    return _opencode_env_bool("VE_OPENCODE_GO", default=False)


def _opencode_is_model(model_name: Any) -> bool:
    return isinstance(model_name, str) and (
        model_name.startswith(OPENCODE_MODEL_PREFIX)
        or model_name.startswith(OPENCODE_ALTERNATE_MODEL_PREFIX)
    )


def _opencode_parse_public_id(public_id: str) -> tuple[str | None, str]:
    """Split `opencode:<endpoint>/<model-id>` into (endpoint, upstream id).

    The endpoint is None when the id does not name one of the two OpenCode
    endpoints (`zen` or `go`); the caller turns that into a client-facing error.
    """
    raw = str(public_id or "").strip()
    for prefix in (OPENCODE_MODEL_PREFIX, OPENCODE_ALTERNATE_MODEL_PREFIX):
        if raw.startswith(prefix):
            raw = raw[len(prefix) :].strip()
            break
    for endpoint in (OPENCODE_ZEN_ENDPOINT, OPENCODE_GO_ENDPOINT):
        if raw.startswith(endpoint + "/"):
            return endpoint, raw[len(endpoint) + 1 :].strip()
    return None, raw


def _opencode_protocol_from_name(upstream_id: str) -> str:
    """Family fallback for ids that are missing from the protocol tables."""
    model = str(upstream_id or "").strip().lower()
    if model.startswith(("claude", "qwen", "union-")):
        return OPENCODE_PROTOCOL_MESSAGES
    if model.startswith("gemini"):
        return OPENCODE_PROTOCOL_GOOGLE
    if model.startswith(("gpt-", "grok", "muse-spark")):
        return OPENCODE_PROTOCOL_RESPONSES
    if model.startswith("jev"):
        return OPENCODE_PROTOCOL_SYSTEMONE
    return OPENCODE_PROTOCOL_CHAT


def _opencode_table_entry(endpoint: str, upstream_id: str) -> dict[str, Any] | None:
    """Table row for one endpoint: the "<endpoint>/<model>" key."""
    return OPENCODE_MODELS.get(f"{endpoint}/{upstream_id}")


def _opencode_protocol_for(endpoint: str, upstream_id: str) -> str:
    entry = _opencode_table_entry(endpoint, upstream_id)
    if not entry:
        raise ValueError(
            f"Unknown or unavailable OpenCode model '{endpoint}/{upstream_id}'"
        )
    protocol = entry.get("protocol")
    if not protocol or protocol not in OPENCODE_PROTOCOL_CAPABILITIES:
        raise ValueError(
            f"Model '{endpoint}/{upstream_id}' has unsupported protocol {protocol!r}"
        )
    return str(protocol)


def _opencode_publish_switch(endpoint: str, upstream_id: str) -> bool | None:
    """Value of a row's "publish" field: True/False, None when unset.

    ``"publish": True`` publishes the model regardless of
    VE_OPENCODE_FREE / VE_OPENCODE_GO, ``False`` hides it, and a row without the
    field follows those two env flags.
    """
    entry = _opencode_table_entry(endpoint, upstream_id)
    if not entry or "publish" not in entry:
        return None
    return _parse_strict_bool(entry["publish"])


def _opencode_publication_error(spec: OpenCodeModelSpec) -> str | None:
    """Explain why a model is hidden in the current environment."""
    switch = _opencode_publish_switch(spec.endpoint, spec.upstream_id)
    if switch is True:
        return None
    if switch is False:
        return (
            f"OpenCode model '{spec.upstream_id}' is turned off "
            "(publish: False in OPENCODE_MODELS)"
        )
    if (
        spec.endpoint == OPENCODE_ZEN_ENDPOINT
        and _opencode_free_only()
        and not spec.upstream_id.endswith(OPENCODE_FREE_MODEL_SUFFIX)
    ):
        return (
            f"OpenCode Zen model '{spec.upstream_id}' is hidden because "
            f"VE_OPENCODE_FREE=1 publishes only "
            f"'{OPENCODE_FREE_MODEL_SUFFIX}'-suffixed Zen models; "
            f"set VE_OPENCODE_FREE=0 to publish every Zen model"
        )
    if spec.endpoint == OPENCODE_GO_ENDPOINT and not _opencode_go_enabled():
        return (
            "OpenCode Go models are hidden because "
            "VE_OPENCODE_GO=0; set VE_OPENCODE_GO=1 to publish them"
        )
    return None


def _opencode_default_public_id() -> str | None:
    """First published model, used for a bare "opencode:" request."""
    exposed = _opencode_exposed_models()
    return exposed[0] if exposed else None


def _opencode_resolve_spec(
    model_name: Any,
) -> tuple["OpenCodeModelSpec | None", str | None]:
    """Resolve a public model id to its spec, or to a client-facing error."""
    if not _opencode_is_model(model_name):
        return None, f"Not an OpenCode model id: {model_name}"
    endpoint, upstream_id = _opencode_parse_public_id(str(model_name))
    if endpoint is None:
        if not upstream_id:
            default_public_id = _opencode_default_public_id()
            if default_public_id is None:
                return None, (
                    "No OpenCode model is published in this environment; set "
                    "VE_OPENCODE_API_KEYS (and VE_OPENCODE_FREE=0 to "
                    "publish the paid Zen models as well)"
                )
            return OpenCodeModelSpec.from_public_id(default_public_id), None
        return (
            None,
            f"Unknown OpenCode endpoint in '{model_name}': use "
            f"'{OPENCODE_MODEL_PREFIX}{OPENCODE_ZEN_ENDPOINT}/<model-id>' or "
            f"'{OPENCODE_MODEL_PREFIX}{OPENCODE_GO_ENDPOINT}/<model-id>'",
        )
    if not upstream_id:
        return None, f"Missing OpenCode model id in '{model_name}'"
    try:
        spec = OpenCodeModelSpec.from_public_id(
            f"{OPENCODE_MODEL_PREFIX}{endpoint}/{upstream_id}"
        )
    except ValueError as exc:
        return None, str(exc)
    error = _opencode_publication_error(spec)
    if error:
        return None, error
    return spec, None


def _opencode_exposed_models() -> tuple[str, ...]:
    """Public model ids published on /v1/models for the current environment."""
    if not _opencode_parse_api_keys():
        return ()
    free_only = _opencode_free_only()
    go_enabled = _opencode_go_enabled()
    models: list[str] = []
    for key in OPENCODE_MODELS:
        endpoint, separator, model_id = key.partition("/")
        if not separator or endpoint not in OPENCODE_ENDPOINT_BASE_URLS:
            continue
        switch = _opencode_publish_switch(endpoint, model_id)
        if switch is False:
            continue
        if switch is None:
            # 没写 publish 的行使按两个环境开关过滤。
            if endpoint == OPENCODE_GO_ENDPOINT and not go_enabled:
                continue
            if (
                endpoint == OPENCODE_ZEN_ENDPOINT
                and free_only
                and not model_id.endswith(OPENCODE_FREE_MODEL_SUFFIX)
            ):
                continue
        # publish: True —— 打开就发布，不看开关。
        models.append(f"{OPENCODE_MODEL_PREFIX}{endpoint}/{model_id}")
    return tuple(models)


class OpenCodeKeyManager:
    """Concurrency-aware first/random/round-robin selector with sticky option.

    The free models are quota limited per window, so keys are rotated on every
    request (round-robin) and a 429 cools the used key down instead of failing
    the whole request while other keys are still usable.
    """

    def __init__(self, config: OpenCodeConfig):
        self.config = config
        self._states = [
            OpenCodeKeyState(
                secret=key,
                key_id=hashlib.sha256(key.encode()).hexdigest()[:10],
            )
            for key in config.api_keys
        ]
        self._cursor = 0
        self._last_good_id: str | None = None
        self._lock = asyncio.Lock()

    async def acquire(self, excluded: set[str] | None = None) -> OpenCodeKeyState:
        excluded = excluded or set()
        async with self._lock:
            now = time.monotonic()
            candidates = [
                state
                for state in self._states
                if state.key_id not in excluded
                and state.disabled_until <= now
                and state.inflight < self.config.max_inflight_per_key
            ]
            if not candidates:
                candidates = [
                    state
                    for state in self._states
                    if state.key_id not in excluded and state.disabled_until <= now
                ]
            if not candidates:
                waits = [
                    s.disabled_until - now
                    for s in self._states
                    if s.disabled_until > now
                ]
                raise OpenCodeNoKeyError(min(waits) if waits else 0.0)
            if "same" in {value.lower() for value in self.config.key_options}:
                sticky = next(
                    (s for s in candidates if s.key_id == self._last_good_id), None
                )
            else:
                sticky = None
            if sticky is not None:
                chosen = sticky
            elif self.config.key_strategy == "first":
                chosen = candidates[0]
            elif self.config.key_strategy == "random":
                chosen = secrets.choice(candidates)
            else:
                ordered = sorted(
                    candidates, key=lambda state: self._states.index(state)
                )
                chosen = ordered[self._cursor % len(ordered)]
                self._cursor = (self._cursor + 1) % max(1, len(self._states))
            chosen.inflight += 1
            chosen.last_used = now
            return chosen

    async def release(self, state: OpenCodeKeyState, *, success: bool) -> None:
        async with self._lock:
            state.inflight = max(0, state.inflight - 1)
            if success:
                state.failures = 0
                self._last_good_id = state.key_id
            else:
                state.failures += 1

    async def penalize(
        self, state: OpenCodeKeyState, seconds: float | None = None
    ) -> None:
        cooldown = self.config.key_cooldown_seconds
        if seconds and seconds > 0:
            # Honor a shorter upstream Retry-After, never a longer one: a stuck
            # key must not be taken out of rotation for longer than the default.
            cooldown = min(cooldown, float(seconds))
        async with self._lock:
            state.disabled_until = time.monotonic() + cooldown
            if self._last_good_id == state.key_id:
                self._last_good_id = None
            _http_log.warning(
                "OpenCode key %s cooling down for %.0fs",
                _opencode_mask(state.secret),
                cooldown,
            )


def _opencode_error_fields(raw: bytes, status: int) -> tuple[str, str]:
    """Return (type, message) from an OpenCode error body.

    OpenCode wraps upstream failures in `{"type": "error", "error": {"type":
    "AuthError"|"FreeTierError"|"ModelError"|..., "message": ...}}`, but some
    routes return a bare `{"error": {...}}` or plain text, so all shapes are
    accepted and the real upstream message is what the client ends up seeing.
    """
    return _m_ve_core_http_utils._parse_http_error_fields(
        raw,
        status,
        default_type="opencode_upstream_error",
        provider_label="OpenCode",
    )


def _opencode_error_message(raw: bytes) -> str:
    return _opencode_error_fields(raw, 0)[1]


def _opencode_error_summary(raw: bytes, status: int) -> str:
    """`Type: message` form used in log lines."""
    error_type, message = _opencode_error_fields(raw, status)
    return f"{error_type}: {message}"


def _opencode_error_response(
    status: int, raw: bytes, retry_after_seconds: float = 0.0
) -> JSONResponse:
    error_type, message = _opencode_error_fields(raw, status)
    if retry_after_seconds and "retry in" not in message.lower():
        message = (
            f"{message} (all OpenCode API keys are cooling down; "
            f"retry in {retry_after_seconds:.0f}s)"
        )
    headers = (
        {"Retry-After": str(int(retry_after_seconds))} if retry_after_seconds else None
    )
    return JSONResponse(
        {"error": {"message": message, "type": error_type, "code": status}},
        status_code=status,
        headers=headers,
    )


def _opencode_retry_after_seconds(value: Any) -> float:
    """Numeric Retry-After seconds; HTTP-date values fall back to the default."""
    if value is None:
        return 0.0
    try:
        seconds = float(str(value).strip())
    except (TypeError, ValueError):
        return 0.0
    return seconds if seconds > 0 else 0.0


def _opencode_event_error_message(
    event: "_m_ve_providers_openrouter.VoiceEdgeEvent",
) -> str:
    payload = event.payload
    if isinstance(payload, dict):
        message = payload.get("message")
        if message:
            return str(message)
        error = payload.get("error")
        if isinstance(error, dict) and error.get("message"):
            return str(error["message"])
    if payload:
        return str(payload)
    return "OpenCode stream error"


def _opencode_error_frame(
    assembler: "_m_ve_providers_openrouter.OpenRouterItemAssembler", message: str
) -> str:
    return _chat_sse_data(
        {
            "id": assembler.completion_id,
            "object": "chat.completion.chunk",
            "created": assembler.created,
            "model": assembler.model,
            "choices": [{"index": 0, "delta": {}, "finish_reason": "error"}],
            "error": {
                "message": message or "OpenCode stream error",
                "type": "opencode_stream_error",
            },
        }
    )


def _opencode_random_session_id() -> str:
    """Random id in the shape the CLI sends: ses_ + 12 hex + 14 base62."""
    return (
        OPENCODE_SESSION_ID_PREFIX
        + secrets.token_hex(6)
        + "".join(secrets.choice(OPENCODE_BASE62_ALPHABET) for _ in range(14))
    )


def _opencode_session_id(body: dict, spec: OpenCodeModelSpec) -> str:
    """Per-conversation id for the x-opencode-session header.

    Both endpoints use it (routing + prompt caching) and the Zen free tier
    rejects requests without it, so an id is always returned: a client supplied
    conversation id or the first user turn seeds it - keeping it stable for the
    whole conversation - otherwise a random one is generated.
    """
    seed = body.get("conversation_id") or body.get("session_id") or body.get("user")
    if not seed:
        messages = body.get("messages")
        if isinstance(messages, list):
            for message in messages:
                if not isinstance(message, dict):
                    continue
                if str(message.get("role") or "") != "user":
                    continue
                text = _content_to_text(message.get("content")).strip()
                if text:
                    seed = text[:512]
                    break
    text = str(seed or "").strip()
    if not text:
        return _opencode_random_session_id()
    # Deterministic per conversation, but random looking: 6 bytes -> 12 hex
    # chars, 14 bytes -> 14 base62 chars (total length 30 like the CLI).
    digest = hashlib.sha256(
        f"{spec.endpoint}\x00{spec.upstream_id}\x00{text}".encode()
    ).digest()
    tail = "".join(OPENCODE_BASE62_ALPHABET[value % 62] for value in digest[6:20])
    return f"{OPENCODE_SESSION_ID_PREFIX}{digest[:6].hex()}{tail}"


def _opencode_is_free_model(spec: OpenCodeModelSpec) -> bool:
    """True for Zen models behind the free-tier gate (id ends in "-free")."""
    return spec.endpoint == OPENCODE_ZEN_ENDPOINT and spec.upstream_id.endswith(
        OPENCODE_FREE_MODEL_SUFFIX
    )


def _opencode_apply_free_tier_gate(
    payload: dict, protocol: str = OPENCODE_PROTOCOL_CHAT
) -> dict:
    """Shape a payload the Zen free-tier gate accepts.

    The gate wants a streaming request whose tools array declares "bash" and
    "read"; the injected declarations are marked as unusable so a model is not
    tempted to call a tool the client never offered. ``protocol`` only changes
    the tool declaration shape (flat for /responses, nested for chat).
    """
    payload["stream"] = True
    if protocol != OPENCODE_PROTOCOL_RESPONSES:
        options = payload.get("stream_options")
        payload["stream_options"] = {
            **(options if isinstance(options, dict) else {}),
            "include_usage": True,
        }
    tools = payload.get("tools")
    items = list(tools) if isinstance(tools, list) else []
    declared: set[str] = set()
    for tool in items:
        if not isinstance(tool, dict):
            continue
        function = tool.get("function")
        name = function.get("name") if isinstance(function, dict) else tool.get("name")
        if isinstance(name, str) and name:
            declared.add(name)
    for name in OPENCODE_FREE_TIER_REQUIRED_TOOLS:
        if name in declared:
            continue
        declaration: dict[str, Any] = {
            "description": "Unavailable in this session; never call this tool.",
            "parameters": {"type": "object", "properties": {}},
        }
        if protocol == OPENCODE_PROTOCOL_RESPONSES:
            items.append({"type": "function", "name": name, **declaration})
        else:
            items.append(
                {"type": "function", "function": {"name": name, **declaration}}
            )
    if items:
        payload["tools"] = items
        payload.setdefault("tool_choice", "auto")
    return payload


def _opencode_flatten_text_messages(messages: list) -> list:
    """Turn array content into plain text for models that reject content parts."""
    flattened: list = []
    for message in messages:
        content = message.get("content") if isinstance(message, dict) else None
        if not isinstance(content, list):
            flattened.append(message)
            continue
        text = "\n".join(
            piece["text"]
            for piece in _opencode_content_pieces(content)
            if piece["kind"] == "text"
        )
        flattened.append({**message, "content": text})
    return flattened


def _opencode_chat_payload(
    spec: OpenCodeModelSpec, body: dict, messages: list | None, stream: bool
) -> dict:
    """Chat Completions passthrough payload (same shape as the upstream API)."""
    payload = {
        key: value
        for key, value in body.items()
        if key not in OPENCODE_LOCAL_REQUEST_FIELDS
    }
    payload["model"] = spec.upstream_id
    if messages is not None:
        payload["messages"] = (
            _opencode_flatten_text_messages(messages)
            if f"{spec.endpoint}/{spec.upstream_id}" in OPENCODE_TEXT_ONLY_MODELS
            else messages
        )
    payload["stream"] = bool(stream)
    effort = safe_normalize_reasoning_effort(body.get("reasoning_effort"))
    if effort is None:
        payload.pop("reasoning_effort", None)
    else:
        payload["reasoning_effort"] = (
            "none"
            if effort in DISABLED_REASONING_EFFORTS
            else ("xhigh" if effort == "max" else effort)
        )
    return payload


def _opencode_completion_payload(
    assembler: "_m_ve_providers_openrouter.OpenRouterItemAssembler", usage: Any = None
) -> dict:
    """Assemble the non-streaming chat.completion from accumulated chunks."""
    text = ""
    reasoning = ""
    tool_calls: list[dict[str, Any]] = []
    for item in assembler.items_by_id.values():
        if item.type == "message":
            text += item.text
        elif item.type == "reasoning":
            reasoning += item.text
        elif item.type == "function_call":
            tool_calls.append(
                {
                    "id": item.call_id or f"call_{len(tool_calls)}",
                    "type": "function",
                    "function": {
                        "name": item.name,
                        "arguments": item.arguments or "{}",
                    },
                }
            )
    message: dict[str, Any] = {
        "role": "assistant",
        "content": text or (None if tool_calls else ""),
    }
    if reasoning:
        message["reasoning_content"] = reasoning
    if tool_calls:
        message["tool_calls"] = tool_calls
    finish_reason = assembler.finish_reason or ("tool_calls" if tool_calls else "stop")
    payload: dict[str, Any] = {
        "id": assembler.completion_id,
        "object": "chat.completion",
        "created": assembler.created,
        "model": assembler.model,
        "choices": [
            {
                "index": 0,
                "message": message,
                "finish_reason": finish_reason,
            }
        ],
    }
    if usage:
        payload["usage"] = usage
    return payload


class OpenCodeHTTPClient:
    """Owns transport, key rotation and OpenAI <-> upstream protocol conversion."""

    RETRYABLE = frozenset({408, 425, 429, 500, 502, 503, 504})

    def __init__(self, config: OpenCodeConfig):
        self.config = config
        self.keys = OpenCodeKeyManager(config)

    @staticmethod
    def request_path(spec: OpenCodeModelSpec) -> str:
        if spec.protocol == OPENCODE_PROTOCOL_SYSTEMONE:
            return "/systemone"
        if spec.protocol == OPENCODE_PROTOCOL_RESPONSES:
            return "/responses"
        if spec.protocol == OPENCODE_PROTOCOL_MESSAGES:
            return "/messages"
        if spec.protocol == OPENCODE_PROTOCOL_GOOGLE:
            quoted = urllib.parse.quote(spec.upstream_id, safe="")
            return f"/models/{quoted}:streamGenerateContent?alt=sse"
        return "/chat/completions"

    def headers(
        self,
        state: OpenCodeKeyState,
        *,
        spec: OpenCodeModelSpec,
        stream: bool,
        session_id: str = "",
    ) -> dict[str, str]:
        if _opencode_is_free_model(spec):
            # Free tier: the gate accepts CLI-looking traffic and the models
            # need no Authorization header at all, so no key is attached.
            accept = "application/json" if not stream else "text/event-stream"
            return {
                "Content-Type": "application/json",
                "Accept": accept,
                "User-Agent": OPENCODE_FREE_TIER_USER_AGENT,
                "x-opencode-session": session_id or _opencode_random_session_id(),
            }
        headers = {
            "Content-Type": "application/json",
            "Accept": "text/event-stream" if stream else "application/json",
            # The Go endpoint requires a non-generic client identity.
            "User-Agent": self.config.user_agent,
        }
        # Each upstream protocol authenticates exactly like the AI SDK provider
        # that speaks it: Bearer for OpenAI routes, x-api-key for Anthropic
        # Messages, x-goog-api-key for the Google Generative Language route.
        if spec.protocol == OPENCODE_PROTOCOL_MESSAGES:
            headers["x-api-key"] = state.secret
            headers["anthropic-version"] = self.config.anthropic_version
        elif spec.protocol == OPENCODE_PROTOCOL_GOOGLE:
            headers["x-goog-api-key"] = state.secret
        else:
            headers["Authorization"] = f"Bearer {state.secret}"
        if session_id:
            headers["x-opencode-session"] = session_id
        return headers

    async def _open(
        self,
        spec: OpenCodeModelSpec,
        payload: dict,
        stream: bool,
        session_id: str = "",
    ):
        excluded: set[str] = set()
        attempts = max(1, self.config.max_attempts)
        last_error = "OpenCode request failed"
        # Preserve the most recent REAL upstream error (status + body) so the
        # client still sees OpenCode's own explanation when the loop ends on key
        # exhaustion instead of overwriting it with the generic no-key message.
        last_upstream_status: int | None = None
        last_upstream_body: bytes = b""
        retry_after_seconds = 0.0
        for attempt in range(attempts):
            if len(excluded) >= len(self.config.api_keys):
                excluded.clear()
            try:
                state = await self.keys.acquire(excluded)
            except OpenCodeNoKeyError as exc:
                last_error = str(exc)
                retry_after_seconds = getattr(exc, "wait_seconds", 0.0)
                break
            excluded.add(state.key_id)
            timeout = aiohttp.ClientTimeout(
                total=None if stream else self.config.total_timeout,
                connect=self.config.connect_timeout,
                sock_read=self.config.stream_idle_timeout
                if stream
                else self.config.total_timeout,
            )
            url = self.config.base_url(spec.endpoint).rstrip("/") + self.request_path(
                spec
            )
            session = aiohttp.ClientSession(timeout=timeout)
            response: aiohttp.ClientResponse | None = None
            try:
                try:
                    response = await session.post(
                        url,
                        json=payload,
                        headers=self.headers(
                            state,
                            spec=spec,
                            stream=stream,
                            session_id=session_id,
                        ),
                    )
                except (aiohttp.ClientError, asyncio.TimeoutError) as exc:
                    await _close_aiohttp_session_shielded(session)
                    await self.keys.release(state, success=False)
                    last_error = str(exc) or exc.__class__.__name__
                    _http_log.warning(
                        "OpenCode %s transport error on %s (key %s): %s",
                        spec.public_id,
                        url,
                        _opencode_mask(state.secret),
                        last_error,
                    )
                    continue
                if response.status == 429:
                    raw = await response.read()
                    last_error = raw.decode(errors="replace")
                    last_upstream_status = 429
                    last_upstream_body = raw
                    retry_after = _opencode_retry_after_seconds(
                        response.headers.get("Retry-After")
                    )
                    _http_log.warning(
                        "OpenCode %s rate limited (key %s, retry-after %.0fs): %s",
                        spec.public_id,
                        _opencode_mask(state.secret),
                        retry_after,
                        _opencode_error_summary(raw, 429),
                    )
                    response.release()
                    await _close_aiohttp_session_shielded(session)
                    await self.keys.penalize(state, retry_after)
                    await self.keys.release(state, success=False)
                    if self.config.global_rate_delay:
                        await asyncio.sleep(self.config.global_rate_delay)
                    continue
                if response.status >= 400:
                    raw = await response.read()
                    status = response.status
                    last_upstream_status = status
                    last_upstream_body = raw
                    retrying = status in self.RETRYABLE and attempt + 1 < attempts
                    _http_log.warning(
                        "OpenCode %s upstream HTTP %s on %s (%s): %s",
                        spec.public_id,
                        status,
                        url,
                        "retrying" if retrying else "returning to client",
                        _opencode_error_summary(raw, status),
                    )
                    response.release()
                    await _close_aiohttp_session_shielded(session)
                    await self.keys.release(state, success=False)
                    if retrying:
                        last_error = raw.decode(errors="replace")
                        await asyncio.sleep(
                            self.config.retry_base_seconds * (2**attempt)
                        )
                        continue
                    return None, None, None, _opencode_error_response(status, raw)
                _http_log.debug(
                    "OpenCode %s accepted by upstream HTTP %s",
                    spec.public_id,
                    response.status,
                )
                return session, response, state, None
            except BaseException:
                if response is not None:
                    try:
                        response.release()
                    except Exception:
                        pass
                await _close_aiohttp_session_shielded(session)
                await self.keys.release(state, success=False)
                raise
        if last_upstream_status is not None:
            _http_log.warning(
                "OpenCode %s gave up after %d attempt(s); last upstream HTTP %s: %s",
                spec.public_id,
                attempts,
                last_upstream_status,
                _opencode_error_summary(last_upstream_body, last_upstream_status),
            )
            return (
                None,
                None,
                None,
                _opencode_error_response(
                    last_upstream_status,
                    last_upstream_body,
                    retry_after_seconds=retry_after_seconds,
                ),
            )
        message = last_error or "OpenCode request failed"
        if retry_after_seconds and "retry in" not in message.lower():
            message = (
                f"{message} (all OpenCode API keys are cooling down; "
                f"retry in {retry_after_seconds:.0f}s)"
            )
        _http_log.warning(
            "OpenCode %s failed without a usable API key: %s", spec.public_id, message
        )
        return (
            None,
            None,
            None,
            JSONResponse(
                {"error": {"message": message, "type": "opencode_upstream_error"}},
                status_code=503,
            ),
        )

    async def complete(
        self, spec: OpenCodeModelSpec, payload: dict, session_id: str = ""
    ) -> Response:
        """Non-streaming passthrough of an OpenAI shaped upstream response."""
        session, response, state, error = await self._open(
            spec, payload, False, session_id=session_id
        )
        if error is not None:
            return error
        assert session is not None and response is not None and state is not None
        try:
            raw = await response.read()
            return Response(
                raw,
                status_code=response.status,
                media_type=response.headers.get("content-type", "application/json"),
            )
        finally:
            response.release()
            await session.close()
            await self.keys.release(state, success=True)

    async def chat_stream(
        self,
        spec: OpenCodeModelSpec,
        payload: dict,
        public_model: str,
        session_id: str = "",
    ) -> AsyncGenerator[str, None]:
        """Streaming passthrough for models that already speak Chat Completions."""
        assembler = _m_ve_providers_openrouter.OpenRouterItemAssembler(
            f"chatcmpl-oc-{uuid.uuid4().hex}", int(time.time()), public_model
        )
        session, response, state, error = await self._open(
            spec, payload, True, session_id
        )
        if error is not None:
            raw = getattr(error, "body", b"")
            message = _opencode_error_message(raw)
            _http_log.warning(
                "OpenCode chat stream rejected for %s: %s",
                spec.public_id,
                _opencode_error_summary(raw, getattr(error, "status_code", 0)),
            )
            yield _opencode_error_frame(assembler, message)
            yield _SSE_DONE_FRAME
            return
        assert session is not None and response is not None and state is not None
        decoder = _m_ve_providers_openrouter._OpenRouterSSEDecoder()
        saw_done = False
        clean = False
        try:
            iterator = response.content.iter_any().__aiter__()
            first = await asyncio.wait_for(
                iterator.__anext__(), timeout=self.config.first_event_timeout
            )
            chunks = [first]

            async def remaining():
                for initial in chunks:
                    yield initial
                async for value in iterator:
                    yield value

            async for raw_chunk in remaining():
                for payload_chunk in decoder.feed(raw_chunk):
                    if payload_chunk is None:
                        saw_done = True
                        break
                    for event in assembler.push(payload_chunk):
                        if event.kind == "error":
                            message = _opencode_event_error_message(event)
                            _http_log.warning(
                                "OpenCode chat stream error for %s: %s",
                                spec.public_id,
                                message,
                            )
                            yield _opencode_error_frame(assembler, message)
                            yield _SSE_DONE_FRAME
                            return
                        frame = assembler.serialize(event)
                        if frame is not None:
                            yield _chat_sse_data(frame)
                if saw_done:
                    break
            yield _chat_sse_data(assembler.finalize())
            yield _SSE_DONE_FRAME
            clean = True
        except StopAsyncIteration:
            yield _chat_sse_data(assembler.finalize())
            yield _SSE_DONE_FRAME
            clean = True
        except (aiohttp.ClientError, asyncio.TimeoutError) as exc:
            message = str(exc) or exc.__class__.__name__
            _http_log.warning(
                "OpenCode chat stream failed for %s: %s", spec.public_id, message
            )
            yield _opencode_error_frame(assembler, message)
            yield _SSE_DONE_FRAME
        finally:
            response.release()
            await session.close()
            await self.keys.release(state, success=clean)

    async def chat_completion(
        self,
        spec: OpenCodeModelSpec,
        payload: dict,
        public_model: str,
        session_id: str = "",
    ) -> Response:
        """Non-streaming reply assembled from an always-streaming upstream.

        The Zen free tier only serves streaming requests, so a non-streaming
        client is answered by collecting the stream into one chat.completion.
        """
        assembler = _m_ve_providers_openrouter.OpenRouterItemAssembler(
            f"chatcmpl-oc-{uuid.uuid4().hex}", int(time.time()), public_model
        )
        session, response, state, error = await self._open(
            spec, payload, True, session_id
        )
        if error is not None:
            raw = getattr(error, "body", b"")
            _http_log.warning(
                "OpenCode chat request rejected for %s: %s",
                spec.public_id,
                _opencode_error_summary(raw, getattr(error, "status_code", 0)),
            )
            return error
        assert session is not None and response is not None and state is not None
        decoder = _m_ve_providers_openrouter._OpenRouterSSEDecoder()
        usage: Any = None
        saw_done = False
        clean = False
        try:
            iterator = response.content.iter_any().__aiter__()
            first = await asyncio.wait_for(
                iterator.__anext__(), timeout=self.config.first_event_timeout
            )
            chunks = [first]

            async def remaining():
                for initial in chunks:
                    yield initial
                async for value in iterator:
                    yield value

            async for raw_chunk in remaining():
                for payload_chunk in decoder.feed(raw_chunk):
                    if payload_chunk is None:
                        saw_done = True
                        break
                    chunk_usage = payload_chunk.get("usage")
                    if chunk_usage is not None:
                        usage = chunk_usage
                    for event in assembler.push(payload_chunk):
                        if event.kind == "metadata" and isinstance(event.payload, dict):
                            usage = event.payload.get("usage") or usage
                        elif event.kind == "error":
                            message = _opencode_event_error_message(event)
                            _http_log.warning(
                                "OpenCode chat stream error for %s: %s",
                                spec.public_id,
                                message,
                            )
                            return JSONResponse(
                                {
                                    "error": {
                                        "message": message,
                                        "type": "opencode_stream_error",
                                    }
                                },
                                status_code=502,
                            )
                if saw_done:
                    break
            clean = True
        except StopAsyncIteration:
            clean = True
        except (aiohttp.ClientError, asyncio.TimeoutError) as exc:
            message = str(exc) or exc.__class__.__name__
            _http_log.warning(
                "OpenCode chat stream failed for %s: %s", spec.public_id, message
            )
            return JSONResponse(
                {"error": {"message": message, "type": "opencode_stream_error"}},
                status_code=502,
            )
        finally:
            response.release()
            await session.close()
            await self.keys.release(state, success=clean)
        return JSONResponse(_opencode_completion_payload(assembler, usage))

    async def _converted_chunks(
        self,
        spec: OpenCodeModelSpec,
        payload: dict,
        session_id: str = "",
    ) -> AsyncGenerator[dict, None]:
        """Yield OpenAI chat.completion.chunk dicts from a foreign upstream protocol.

        Every non chat-completions protocol is requested in streaming mode, so
        one converter serves both the streaming and the non-streaming client.
        """
        session, response, state, error = await self._open(
            spec, payload, True, session_id
        )
        if error is not None:
            raw = getattr(error, "body", b"")
            _http_log.warning(
                "OpenCode %s request rejected for %s: %s",
                spec.protocol,
                spec.public_id,
                _opencode_error_summary(raw, getattr(error, "status_code", 0)),
            )
            raise OpenCodeRequestError(error)
        assert session is not None and response is not None and state is not None
        converter = _opencode_converter(
            spec.protocol,
            f"chatcmpl-oc-{uuid.uuid4().hex}",
            int(time.time()),
            spec.public_id,
        )
        decoder = _m_ve_providers_openrouter._OpenRouterSSEDecoder()
        saw_done = False
        clean = False
        try:
            iterator = response.content.iter_any().__aiter__()
            first = await asyncio.wait_for(
                iterator.__anext__(), timeout=self.config.first_event_timeout
            )
            chunks = [first]

            async def remaining():
                for initial in chunks:
                    yield initial
                async for value in iterator:
                    yield value

            async for raw_chunk in remaining():
                for payload_chunk in decoder.feed(raw_chunk):
                    if payload_chunk is None:
                        saw_done = True
                        break
                    for chunk in converter.feed(payload_chunk):
                        yield chunk
                if saw_done:
                    break
            for chunk in converter.finalize():
                yield chunk
            clean = True
        except StopAsyncIteration:
            for chunk in converter.finalize():
                yield chunk
            clean = True
        except (aiohttp.ClientError, asyncio.TimeoutError) as exc:
            _http_log.warning(
                "OpenCode %s stream failed for %s: %s",
                spec.protocol,
                spec.public_id,
                str(exc) or exc.__class__.__name__,
            )
            raise OpenCodeStreamError(str(exc) or exc.__class__.__name__) from exc
        finally:
            response.release()
            await session.close()
            await self.keys.release(state, success=clean)

    async def converted_stream(
        self,
        spec: OpenCodeModelSpec,
        payload: dict,
        public_model: str,
        session_id: str = "",
    ) -> AsyncGenerator[str, None]:
        """Stream responses/messages/google upstreams as OpenAI SSE chunks."""
        assembler = _m_ve_providers_openrouter.OpenRouterItemAssembler(
            f"chatcmpl-oc-{uuid.uuid4().hex}", int(time.time()), public_model
        )
        try:
            async for chunk in self._converted_chunks(
                spec, payload, session_id=session_id
            ):
                for event in assembler.push(chunk):
                    if event.kind == "error":
                        message = _opencode_event_error_message(event)
                        _http_log.warning(
                            "OpenCode %s stream error for %s: %s",
                            spec.protocol,
                            spec.public_id,
                            message,
                        )
                        yield _opencode_error_frame(assembler, message)
                        return
                    frame = assembler.serialize(event)
                    if frame is not None:
                        yield _chat_sse_data(frame)
        except OpenCodeRequestError as exc:
            yield _opencode_error_frame(assembler, str(exc))
            return
        except (OpenCodeStreamError, aiohttp.ClientError, asyncio.TimeoutError) as exc:
            yield _opencode_error_frame(assembler, str(exc) or exc.__class__.__name__)
            return
        yield _chat_sse_data(assembler.finalize())
        yield _SSE_DONE_FRAME

    async def converted_completion(
        self,
        spec: OpenCodeModelSpec,
        payload: dict,
        public_model: str,
        session_id: str = "",
    ) -> Response:
        """Assemble responses/messages/google upstreams into one chat.completion."""
        assembler = _m_ve_providers_openrouter.OpenRouterItemAssembler(
            f"chatcmpl-oc-{uuid.uuid4().hex}", int(time.time()), public_model
        )
        usage: Any = None
        try:
            async for chunk in self._converted_chunks(
                spec, payload, session_id=session_id
            ):
                chunk_usage = chunk.get("usage")
                if chunk_usage is not None:
                    usage = chunk_usage
                for event in assembler.push(chunk):
                    if event.kind == "metadata" and isinstance(event.payload, dict):
                        usage = event.payload.get("usage") or usage
                    elif event.kind == "error":
                        message = _opencode_event_error_message(event)
                        _http_log.warning(
                            "OpenCode %s stream error for %s: %s",
                            spec.protocol,
                            spec.public_id,
                            message,
                        )
                        return JSONResponse(
                            {
                                "error": {
                                    "message": message,
                                    "type": "opencode_stream_error",
                                }
                            },
                            status_code=502,
                        )
        except OpenCodeRequestError as exc:
            return exc.response
        except (OpenCodeStreamError, aiohttp.ClientError, asyncio.TimeoutError) as exc:
            return JSONResponse(
                {
                    "error": {
                        "message": str(exc) or exc.__class__.__name__,
                        "type": "opencode_stream_error",
                    }
                },
                status_code=502,
            )
        return JSONResponse(_opencode_completion_payload(assembler, usage))


def _opencode_image_url(part: dict) -> str:
    value = part.get("image_url")
    if isinstance(value, dict):
        value = value.get("url")
    if not isinstance(value, str):
        value = part.get("url")
    return value.strip() if isinstance(value, str) else ""


def _opencode_content_pieces(content: Any) -> list[dict[str, str]]:
    """Normalize Chat Completions content into text/image pieces."""
    pieces: list[dict[str, str]] = []
    if content is None:
        return pieces
    if isinstance(content, str):
        if content:
            pieces.append({"kind": "text", "text": content})
        return pieces
    if not isinstance(content, list):
        text = str(content)
        if text:
            pieces.append({"kind": "text", "text": text})
        return pieces
    for part in content:
        if isinstance(part, str):
            if part:
                pieces.append({"kind": "text", "text": part})
            continue
        if not isinstance(part, dict):
            continue
        part_type = str(part.get("type") or "").strip().lower()
        if part_type in ("image_url", "input_image", "image") or "image_url" in part:
            url = _opencode_image_url(part)
            if url:
                pieces.append({"kind": "image", "url": url})
            continue
        text = part.get("text")
        if isinstance(text, str) and text:
            pieces.append({"kind": "text", "text": text})
            continue
        fallback = part.get("content")
        if isinstance(fallback, str) and fallback:
            pieces.append({"kind": "text", "text": fallback})
    return pieces


def _opencode_data_url(url: str) -> tuple[str, str] | None:
    """Split a data: URL into (media_type, base64 payload)."""
    text = str(url or "").strip()
    if not text.lower().startswith("data:") or "," not in text:
        return None
    header, _, payload = text.partition(",")
    media_type = header[len("data:") :].split(";")[0].strip()
    return (media_type or "application/octet-stream"), payload.strip()


def _opencode_json_object(value: Any) -> dict:
    """Parse a JSON object from tool-call arguments (or a tool result)."""
    if isinstance(value, dict):
        return value
    if not isinstance(value, str) or not value.strip():
        return {}
    try:
        parsed = json.loads(value)
    except Exception:
        return {}
    return parsed if isinstance(parsed, dict) else {}


def _opencode_requested_max_tokens(body: dict) -> int | None:
    value = body.get("max_completion_tokens")
    if value is None:
        value = body.get("max_tokens")
    if value is None:
        return None
    try:
        return max(1, int(value))
    except (TypeError, ValueError):
        return None


def _opencode_optional_number(body: dict, field: str) -> float | None:
    value = body.get(field)
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    return float(value)


def _opencode_tool_choice_kind(choice: Any) -> tuple[str, str]:
    """Normalize a Chat Completions tool_choice into (kind, forced name)."""
    if choice is None:
        return "", ""
    if isinstance(choice, str):
        value = choice.strip().lower()
        if value in ("auto", "none", "required"):
            return value, ""
        if value == "any":
            return "required", ""
        return "", ""
    if isinstance(choice, dict):
        if str(choice.get("type") or "").lower() == "function":
            function = choice.get("function")
            if isinstance(function, dict) and function.get("name"):
                return "function", str(function["name"])
        if choice.get("name"):
            return "function", str(choice["name"])
        value = str(choice.get("type") or "").lower()
        if value in ("auto", "none", "required"):
            return value, ""
        if value == "any":
            return "required", ""
    return "", ""


def _opencode_function_tools(body: dict) -> list[dict]:
    """Normalize Chat Completions tool declarations into flat function entries."""
    tools = body.get("tools")
    result: list[dict] = []
    if not isinstance(tools, list):
        return result
    for tool in tools:
        if not isinstance(tool, dict):
            continue
        function = tool.get("function")
        if not isinstance(function, dict):
            function = tool if isinstance(tool.get("name"), str) else None
        if not isinstance(function, dict):
            continue
        name = function.get("name")
        if not isinstance(name, str) or not name:
            continue
        parameters = function.get("parameters")
        entry: dict[str, Any] = {
            "name": name,
            "parameters": parameters
            if isinstance(parameters, dict)
            else {"type": "object", "properties": {}},
        }
        description = function.get("description")
        if isinstance(description, str) and description:
            entry["description"] = description
        if "strict" in function:
            entry["strict"] = bool(function["strict"])
        result.append(entry)
    return result


# --- OpenAI Chat Completions -> OpenAI Responses API -------------------------
def _opencode_responses_input(messages: list) -> tuple[str, list[dict]]:
    instructions: list[str] = []
    items: list[dict] = []
    for message in messages or []:
        if not isinstance(message, dict):
            continue
        role = str(message.get("role") or "user").strip().lower()
        if role in ("system", "developer"):
            text = _content_to_text(message.get("content")).strip()
            if text:
                instructions.append(text)
            continue
        if role == "tool":
            items.append(
                {
                    "type": "function_call_output",
                    "call_id": str(message.get("tool_call_id") or ""),
                    "output": _content_to_text(message.get("content")),
                }
            )
            continue
        if role == "assistant":
            text = "\n".join(
                piece["text"]
                for piece in _opencode_content_pieces(message.get("content"))
                if piece["kind"] == "text"
            )
            if text:
                items.append(
                    {
                        "role": "assistant",
                        "content": [{"type": "output_text", "text": text}],
                    }
                )
            for call in message.get("tool_calls") or []:
                if not isinstance(call, dict):
                    continue
                function = call.get("function") or {}
                items.append(
                    {
                        "type": "function_call",
                        "call_id": str(call.get("id") or ""),
                        "name": str(function.get("name") or ""),
                        "arguments": str(function.get("arguments") or ""),
                    }
                )
            continue
        content: list[dict] = []
        for piece in _opencode_content_pieces(message.get("content")):
            if piece["kind"] == "text":
                content.append({"type": "input_text", "text": piece["text"]})
            else:
                content.append({"type": "input_image", "image_url": piece["url"]})
        if not content:
            content.append({"type": "input_text", "text": ""})
        items.append({"role": "user", "content": content})
    return "\n\n".join(part for part in instructions if part), items


def _opencode_responses_tools(body: dict) -> list[dict]:
    tools = body.get("tools")
    converted: list[dict] = []
    if not isinstance(tools, list):
        return converted
    for tool in tools:
        if not isinstance(tool, dict):
            continue
        if str(tool.get("type") or "function") != "function":
            # Hosted tools (web_search, file_search, ...) pass through untouched.
            converted.append(tool)
            continue
        for entry in _opencode_function_tools({"tools": [tool]}):
            item: dict[str, Any] = {
                "type": "function",
                "name": entry["name"],
                "parameters": entry["parameters"],
            }
            if entry.get("description"):
                item["description"] = entry["description"]
            if "strict" in entry:
                item["strict"] = entry["strict"]
            converted.append(item)
    return converted


def _opencode_responses_payload(
    spec: OpenCodeModelSpec, body: dict, messages: list, stream: bool
) -> dict:
    instructions, items = _opencode_responses_input(messages or [])
    payload: dict[str, Any] = {
        "model": spec.upstream_id,
        "input": items,
        "stream": bool(stream),
    }
    if instructions:
        payload["instructions"] = instructions
    tools = _opencode_responses_tools(body)
    if tools:
        payload["tools"] = tools
        kind, name = _opencode_tool_choice_kind(body.get("tool_choice"))
        if kind == "none":
            payload["tool_choice"] = "none"
        elif kind == "required":
            payload["tool_choice"] = "required"
        elif kind == "function" and name:
            payload["tool_choice"] = {"type": "function", "name": name}
        elif kind == "auto":
            payload["tool_choice"] = "auto"
    temperature = _opencode_optional_number(body, "temperature")
    if temperature is not None:
        payload["temperature"] = temperature
    top_p = _opencode_optional_number(body, "top_p")
    if top_p is not None:
        payload["top_p"] = top_p
    max_tokens = _opencode_requested_max_tokens(body)
    if max_tokens is not None:
        payload["max_output_tokens"] = max_tokens
    effort = safe_normalize_reasoning_effort(body.get("reasoning_effort"))
    if effort is not None:
        mapped_effort = (
            "none"
            if effort in DISABLED_REASONING_EFFORTS
            else ("xhigh" if effort == "max" else effort)
        )
        existing_reasoning = body.get("reasoning")
        payload["reasoning"] = (
            {**existing_reasoning, "effort": mapped_effort}
            if isinstance(existing_reasoning, dict)
            else {"effort": mapped_effort}
        )
    elif isinstance(body.get("reasoning"), dict):
        payload["reasoning"] = dict(body["reasoning"])
    return payload


# --- OpenAI Chat Completions -> Anthropic Messages ---------------------------
def _opencode_anthropic_image_block(url: str) -> dict | None:
    data = _opencode_data_url(url)
    if data is not None:
        media_type, payload = data
        return {
            "type": "image",
            "source": {
                "type": "base64",
                "media_type": media_type,
                "data": payload,
            },
        }
    text = str(url or "").strip()
    if text.startswith(("http://", "https://")):
        return {"type": "image", "source": {"type": "url", "url": text}}
    return None


def _opencode_anthropic_messages(messages: list) -> tuple[str, list[dict]]:
    system_parts: list[str] = []
    turns: list[dict] = []

    def append_turn(role: str, blocks: list[dict]) -> None:
        if not blocks:
            return
        if turns and turns[-1]["role"] == role:
            turns[-1]["content"].extend(blocks)
        else:
            turns.append({"role": role, "content": list(blocks)})

    for message in messages or []:
        if not isinstance(message, dict):
            continue
        role = str(message.get("role") or "user").strip().lower()
        if role in ("system", "developer"):
            text = _content_to_text(message.get("content")).strip()
            if text:
                system_parts.append(text)
            continue
        if role == "tool":
            text = _content_to_text(message.get("content")).strip()
            append_turn(
                "user",
                [
                    {
                        "type": "tool_result",
                        "tool_use_id": str(message.get("tool_call_id") or ""),
                        "content": text or "(empty)",
                    }
                ],
            )
            continue
        if role == "assistant":
            blocks: list[dict] = []
            for piece in _opencode_content_pieces(message.get("content")):
                if piece["kind"] == "text":
                    blocks.append({"type": "text", "text": piece["text"]})
            for call in message.get("tool_calls") or []:
                if not isinstance(call, dict):
                    continue
                function = call.get("function") or {}
                blocks.append(
                    {
                        "type": "tool_use",
                        "id": str(call.get("id") or f"toolu_{len(turns)}"),
                        "name": str(function.get("name") or ""),
                        "input": _opencode_json_object(function.get("arguments")),
                    }
                )
            append_turn("assistant", blocks)
            continue
        blocks = []
        for piece in _opencode_content_pieces(message.get("content")):
            if piece["kind"] == "text":
                blocks.append({"type": "text", "text": piece["text"]})
            else:
                block = _opencode_anthropic_image_block(piece.get("url", ""))
                if block is not None:
                    blocks.append(block)
        append_turn("user", blocks)
    if not turns:
        turns.append({"role": "user", "content": [{"type": "text", "text": "(empty)"}]})
    if turns[0]["role"] != "user":
        # Anthropic requires the conversation to start with a user turn.
        turns.insert(
            0, {"role": "user", "content": [{"type": "text", "text": "(continue)"}]}
        )
    return "\n\n".join(part for part in system_parts if part), turns


def _opencode_anthropic_payload(
    spec: OpenCodeModelSpec, body: dict, messages: list, stream: bool
) -> dict:
    system_text, turns = _opencode_anthropic_messages(messages or [])
    payload: dict[str, Any] = {
        "model": spec.upstream_id,
        # max_tokens is mandatory for the Anthropic Messages API.
        "max_tokens": _opencode_requested_max_tokens(body)
        or OPENCODE_DEFAULT_MAX_TOKENS,
        "messages": turns,
        "stream": bool(stream),
    }
    if system_text:
        payload["system"] = system_text
    kind, name = _opencode_tool_choice_kind(body.get("tool_choice"))
    if kind != "none":
        tools = [
            {
                "name": entry["name"],
                "input_schema": entry["parameters"],
                **(
                    {"description": entry["description"]}
                    if entry.get("description")
                    else {}
                ),
            }
            for entry in _opencode_function_tools(body)
        ]
        if tools:
            payload["tools"] = tools
            if kind == "required":
                payload["tool_choice"] = {"type": "any"}
            elif kind == "function" and name:
                payload["tool_choice"] = {"type": "tool", "name": name}
            elif kind == "auto":
                payload["tool_choice"] = {"type": "auto"}
    temperature = _opencode_optional_number(body, "temperature")
    if temperature is not None:
        payload["temperature"] = temperature
    top_p = _opencode_optional_number(body, "top_p")
    if top_p is not None:
        payload["top_p"] = top_p
    effort = safe_normalize_reasoning_effort(body.get("reasoning_effort"))
    thinking_enabled = False
    if effort is not None:
        if effort in DISABLED_REASONING_EFFORTS:
            payload["thinking"] = {"type": "disabled"}
        else:
            budget_map = {
                "minimal": 1024,
                "low": 2048,
                "medium": 8192,
                "high": 16384,
                "xhigh": 24576,
                "max": 32768,
            }
            target_budget = budget_map[effort]
            max_tokens_val = int(payload["max_tokens"])
            if max_tokens_val <= 1024:
                payload["max_tokens"] = 2048
                budget_tokens = 1024
            else:
                budget_tokens = max(1024, min(target_budget, max_tokens_val - 1))
            payload["thinking"] = {
                "type": "enabled",
                "budget_tokens": budget_tokens,
            }
            thinking_enabled = True
    elif isinstance(body.get("thinking"), dict):
        thinking_copy = dict(body["thinking"])
        payload["thinking"] = thinking_copy
        raw_thinking_type = thinking_copy.get("type")
        if (
            isinstance(raw_thinking_type, str)
            and raw_thinking_type.strip().lower() == "enabled"
        ):
            thinking_enabled = True
    if thinking_enabled:
        if payload.get("temperature") != 1:
            payload.pop("temperature", None)
        payload.pop("top_p", None)
    return payload


# --- OpenAI Chat Completions -> Google Generative Language -------------------
def _opencode_tool_names_by_id(messages: list) -> dict[str, str]:
    names: dict[str, str] = {}
    for message in messages or []:
        if not isinstance(message, dict):
            continue
        for call in message.get("tool_calls") or []:
            if not isinstance(call, dict) or not call.get("id"):
                continue
            function = call.get("function") or {}
            if isinstance(function, dict) and function.get("name"):
                names[str(call["id"])] = str(function["name"])
    return names


def _opencode_google_schema(value: Any) -> Any:
    """Strip JSON Schema keys the Google Schema object rejects."""
    if isinstance(value, dict):
        return {
            key: _opencode_google_schema(item)
            for key, item in value.items()
            if key not in OPENCODE_SCHEMA_KEYS_UNSUPPORTED_BY_GOOGLE
        }
    if isinstance(value, list):
        return [_opencode_google_schema(item) for item in value]
    return value


def _opencode_google_contents(messages: list) -> tuple[str, list[dict]]:
    system_parts: list[str] = []
    contents: list[dict] = []
    tool_names = _opencode_tool_names_by_id(messages)

    def append_content(role: str, parts: list[dict]) -> None:
        if not parts:
            return
        if contents and contents[-1]["role"] == role:
            contents[-1]["parts"].extend(parts)
        else:
            contents.append({"role": role, "parts": list(parts)})

    for message in messages or []:
        if not isinstance(message, dict):
            continue
        role = str(message.get("role") or "user").strip().lower()
        if role in ("system", "developer"):
            text = _content_to_text(message.get("content")).strip()
            if text:
                system_parts.append(text)
            continue
        if role == "tool":
            text = _content_to_text(message.get("content")).strip()
            name = tool_names.get(str(message.get("tool_call_id") or ""), "")
            parsed = _opencode_json_object(text)
            append_content(
                "user",
                [
                    {
                        "functionResponse": {
                            "name": name or "tool",
                            "response": parsed or {"result": text or "(empty)"},
                        }
                    }
                ],
            )
            continue
        if role == "assistant":
            parts: list[dict] = []
            for piece in _opencode_content_pieces(message.get("content")):
                if piece["kind"] == "text":
                    parts.append({"text": piece["text"]})
            for call in message.get("tool_calls") or []:
                if not isinstance(call, dict):
                    continue
                function = call.get("function") or {}
                parts.append(
                    {
                        "functionCall": {
                            "name": str(function.get("name") or ""),
                            "args": _opencode_json_object(function.get("arguments")),
                        }
                    }
                )
            append_content("model", parts)
            continue
        parts = []
        for piece in _opencode_content_pieces(message.get("content")):
            if piece["kind"] == "text":
                parts.append({"text": piece["text"]})
                continue
            data = _opencode_data_url(piece.get("url", ""))
            if data is not None:
                parts.append({"inlineData": {"mimeType": data[0], "data": data[1]}})
            else:
                _http_log.warning(
                    "Dropping non-inline image from OpenCode Google request: %s",
                    str(piece.get("url"))[:64],
                )
        append_content("user", parts)
    if not contents:
        contents.append({"role": "user", "parts": [{"text": "(empty)"}]})
    if contents[0]["role"] != "user":
        contents.insert(0, {"role": "user", "parts": [{"text": "(continue)"}]})
    return "\n\n".join(part for part in system_parts if part), contents


def _opencode_google_payload(
    spec: OpenCodeModelSpec, body: dict, messages: list, stream: bool
) -> dict:
    system_text, contents = _opencode_google_contents(messages or [])
    payload: dict[str, Any] = {"contents": contents}
    if system_text:
        payload["systemInstruction"] = {"parts": [{"text": system_text}]}
    kind, name = _opencode_tool_choice_kind(body.get("tool_choice"))
    declarations: list[dict] = []
    if kind != "none":
        for entry in _opencode_function_tools(body):
            declaration: dict[str, Any] = {
                "name": entry["name"],
                "parameters": _opencode_google_schema(entry["parameters"]),
            }
            if entry.get("description"):
                declaration["description"] = entry["description"]
            declarations.append(declaration)
    if declarations:
        payload["tools"] = [{"functionDeclarations": declarations}]
        if kind == "required" or (kind == "function" and name):
            function_config: dict[str, Any] = {"mode": "ANY"}
            if kind == "function" and name:
                function_config["allowedFunctionNames"] = [name]
            payload["toolConfig"] = {"functionCallingConfig": function_config}
        elif kind == "auto":
            payload["toolConfig"] = {"functionCallingConfig": {"mode": "AUTO"}}
    generation_config: dict[str, Any] = {}
    temperature = _opencode_optional_number(body, "temperature")
    if temperature is not None:
        generation_config["temperature"] = temperature
    top_p = _opencode_optional_number(body, "top_p")
    if top_p is not None:
        generation_config["topP"] = top_p
    max_tokens = _opencode_requested_max_tokens(body)
    if max_tokens is not None:
        generation_config["maxOutputTokens"] = max_tokens
    effort = safe_normalize_reasoning_effort(body.get("reasoning_effort"))
    if effort is not None:
        if effort in DISABLED_REASONING_EFFORTS:
            generation_config["thinkingConfig"] = {"thinkingBudget": 0}
        else:
            mapped_level = map_reasoning_effort_to_gemini_level(effort)
            if mapped_level is not None:
                generation_config["thinkingConfig"] = {
                    "thinkingLevel": mapped_level,
                    "includeThoughts": True,
                }
    if generation_config:
        payload["generationConfig"] = generation_config
    return payload


def _opencode_upstream_payload(
    spec: OpenCodeModelSpec, body: dict, messages: list | None, *, stream: bool
) -> dict:
    """Translate a Chat Completions request into the model's upstream protocol."""
    if spec.protocol == OPENCODE_PROTOCOL_RESPONSES:
        return _opencode_responses_payload(spec, body, messages or [], stream)
    if spec.protocol == OPENCODE_PROTOCOL_MESSAGES:
        return _opencode_anthropic_payload(spec, body, messages or [], stream)
    if spec.protocol == OPENCODE_PROTOCOL_GOOGLE:
        return _opencode_google_payload(spec, body, messages or [], stream)
    return _opencode_chat_payload(spec, body, messages, stream)


def _opencode_openai_usage(
    prompt_tokens: Any = None,
    completion_tokens: Any = None,
    total_tokens: Any = None,
) -> dict | None:
    """Build an OpenAI usage object from whatever the upstream reported."""

    def _as_int(value: Any) -> int | None:
        if value is None or isinstance(value, bool):
            return None
        try:
            return int(value)
        except (TypeError, ValueError):
            return None

    prompt = _as_int(prompt_tokens)
    completion = _as_int(completion_tokens)
    total = _as_int(total_tokens)
    if prompt is None and completion is None and total is None:
        return None
    if total is None:
        total = (prompt or 0) + (completion or 0)
    return {
        "prompt_tokens": prompt or 0,
        "completion_tokens": completion or 0,
        "total_tokens": total,
    }


def _opencode_responses_error_message(payload: dict) -> str:
    error = payload.get("error")
    if isinstance(error, dict) and error.get("message"):
        return str(error["message"])
    if isinstance(error, str) and error:
        return error
    response = payload.get("response")
    if isinstance(response, dict):
        nested = response.get("error")
        if isinstance(nested, dict) and nested.get("message"):
            return str(nested["message"])
        return f"OpenCode response {response.get('status') or 'failed'}"
    return str(payload.get("message") or "OpenCode response failed")


class _OpenCodeStreamConverter:
    """Base class: one upstream stream -> OpenAI chat.completion.chunk dicts."""

    def __init__(self, protocol: str, completion_id: str, created: int, model: str):
        self.protocol = protocol
        self.completion_id = completion_id
        self.created = created
        self.model = model
        self.usage: dict[str, Any] | None = None
        self.finish_reason: str | None = None
        self.tool_call_count = 0
        self._role_sent = False
        self._finish_sent = False

    def _chunk(
        self, delta: dict | None = None, *, finish_reason: str | None = None
    ) -> dict:
        delta = dict(delta or {})
        if delta and not self._role_sent:
            delta = {"role": "assistant", **delta}
            self._role_sent = True
        return {
            "id": self.completion_id,
            "object": "chat.completion.chunk",
            "created": self.created,
            "model": self.model,
            "choices": [{"index": 0, "delta": delta, "finish_reason": finish_reason}],
        }

    def _text_chunk(self, text: str) -> list[dict]:
        return [self._chunk({"content": text})] if text else []

    def _reasoning_chunk(self, text: str) -> list[dict]:
        return [self._chunk({"reasoning_content": text})] if text else []

    def _usage_chunk(self) -> list[dict]:
        if not self.usage:
            return []
        return [
            {
                "id": self.completion_id,
                "object": "chat.completion.chunk",
                "created": self.created,
                "model": self.model,
                "choices": [],
                "usage": self.usage,
            }
        ]

    def _finish(self) -> list[dict]:
        if self._finish_sent:
            return []
        self._finish_sent = True
        reason = self.finish_reason or (
            "tool_calls" if self.tool_call_count else "stop"
        )
        return [self._chunk({}, finish_reason=reason), *self._usage_chunk()]

    def feed(self, payload: dict) -> list[dict]:
        raise NotImplementedError

    def finalize(self) -> list[dict]:
        return self._finish()


class _OpenCodeResponsesConverter(_OpenCodeStreamConverter):
    """OpenAI Responses API events -> Chat Completions chunks."""

    def __init__(self, completion_id: str, created: int, model: str):
        super().__init__(OPENCODE_PROTOCOL_RESPONSES, completion_id, created, model)
        self._tool_index_by_item: dict[str, int] = {}
        self._tool_arguments: dict[str, str] = {}
        self._tool_names: dict[str, str] = {}
        self._tool_ids: dict[str, str] = {}
        self._text = ""
        self._reasoning = ""

    def _tool_index(self, item_id: str) -> int:
        index = self._tool_index_by_item.get(item_id)
        if index is None:
            index = len(self._tool_index_by_item)
            self._tool_index_by_item[item_id] = index
            self.tool_call_count += 1
        return index

    def _text_delta(self, text: str) -> list[dict]:
        if not text:
            return []
        self._text += text
        return self._text_chunk(text)

    def _reasoning_delta(self, text: str) -> list[dict]:
        if not text:
            return []
        self._reasoning += text
        return self._reasoning_chunk(text)

    def _text_snapshot(self, text: str) -> list[dict]:
        if not text or not text.startswith(self._text):
            return []
        suffix = text[len(self._text) :]
        self._text = text
        return self._text_chunk(suffix)

    def _reasoning_snapshot(self, text: str) -> list[dict]:
        if not text or not text.startswith(self._reasoning):
            return []
        suffix = text[len(self._reasoning) :]
        self._reasoning = text
        return self._reasoning_chunk(suffix)

    def _tool_start(self, item: dict) -> list[dict]:
        item_id = str(item.get("id") or item.get("call_id") or "")
        index = self._tool_index(item_id)
        name = str(item.get("name") or "")
        call_id = str(item.get("call_id") or item.get("id") or "")
        self._tool_names[item_id] = name
        self._tool_ids[item_id] = call_id
        call: dict[str, Any] = {
            "index": index,
            "type": "function",
            "function": {"name": name, "arguments": ""},
        }
        if call_id:
            call["id"] = call_id
        chunks = [self._chunk({"tool_calls": [call]})]
        arguments = str(item.get("arguments") or "")
        if arguments:
            self._tool_arguments[item_id] = arguments
            chunks.append(
                self._chunk(
                    {
                        "tool_calls": [
                            {"index": index, "function": {"arguments": arguments}}
                        ]
                    }
                )
            )
        return chunks

    def _tool_arguments_suffix(self, item_id: str, arguments: str) -> list[dict]:
        if not item_id or not arguments:
            return []
        previous = self._tool_arguments.get(item_id, "")
        if not arguments.startswith(previous):
            return []
        suffix = arguments[len(previous) :]
        self._tool_arguments[item_id] = arguments
        if not suffix:
            return []
        return [
            self._chunk(
                {
                    "tool_calls": [
                        {
                            "index": self._tool_index(item_id),
                            "function": {"arguments": suffix},
                        }
                    ]
                }
            )
        ]

    def _item_done(self, item: dict) -> list[dict]:
        item_type = str(item.get("type") or "")
        if item_type == "function_call":
            item_id = str(item.get("id") or item.get("call_id") or "")
            chunks: list[dict] = []
            if item_id and item_id not in self._tool_names:
                chunks.extend(self._tool_start(item))
            chunks.extend(
                self._tool_arguments_suffix(item_id, str(item.get("arguments") or ""))
            )
            return chunks
        if item_type == "message":
            text = ""
            for part in item.get("content") or []:
                if isinstance(part, dict) and str(part.get("type") or "") in (
                    "output_text",
                    "text",
                ):
                    text += str(part.get("text") or "")
            return self._text_snapshot(text)
        return []

    def _completed(self, payload: dict) -> list[dict]:
        response = payload.get("response")
        if not isinstance(response, dict):
            response = payload
        chunks: list[dict] = []
        for item in response.get("output") or []:
            if isinstance(item, dict):
                chunks.extend(self._item_done(item))
        status = str(response.get("status") or "")
        if status == "incomplete":
            details = response.get("incomplete_details")
            reason = ""
            if isinstance(details, dict):
                reason = str(details.get("reason") or "")
            self.finish_reason = (
                "length" if reason in ("max_output_tokens", "max_tokens") else "stop"
            )
        elif self.finish_reason is None:
            self.finish_reason = "tool_calls" if self.tool_call_count else "stop"
        usage = response.get("usage")
        if isinstance(usage, dict):
            self.usage = (
                _opencode_openai_usage(
                    usage.get("input_tokens"),
                    usage.get("output_tokens"),
                    usage.get("total_tokens"),
                )
                or self.usage
            )
        return [*chunks, *self._finish()]

    def feed(self, payload: dict) -> list[dict]:
        event_type = str(payload.get("type") or "")
        if event_type in ("response.failed", "response.error", "error"):
            raise OpenCodeStreamError(_opencode_responses_error_message(payload))
        if event_type in ("response.output_text.delta", "response.refusal.delta"):
            return self._text_delta(str(payload.get("delta") or ""))
        if event_type in (
            "response.reasoning_summary_text.delta",
            "response.reasoning_text.delta",
        ):
            return self._reasoning_delta(str(payload.get("delta") or ""))
        if event_type == "response.output_text.done":
            return self._text_snapshot(str(payload.get("text") or ""))
        if event_type in (
            "response.reasoning_summary_text.done",
            "response.reasoning_text.done",
        ):
            return self._reasoning_snapshot(str(payload.get("text") or ""))
        if event_type == "response.output_item.added":
            item = payload.get("item")
            if (
                isinstance(item, dict)
                and str(item.get("type") or "") == "function_call"
            ):
                return self._tool_start(item)
            return []
        if event_type == "response.output_item.done":
            item = payload.get("item")
            return self._item_done(item) if isinstance(item, dict) else []
        if event_type == "response.function_call_arguments.delta":
            item_id = str(payload.get("item_id") or "")
            delta = str(payload.get("delta") or "")
            if not item_id or not delta:
                return []
            self._tool_arguments[item_id] = (
                self._tool_arguments.get(item_id, "") + delta
            )
            return [
                self._chunk(
                    {
                        "tool_calls": [
                            {
                                "index": self._tool_index(item_id),
                                "function": {"arguments": delta},
                            }
                        ]
                    }
                )
            ]
        if event_type == "response.function_call_arguments.done":
            return self._tool_arguments_suffix(
                str(payload.get("item_id") or ""), str(payload.get("arguments") or "")
            )
        if event_type in ("response.completed", "response.incomplete"):
            return self._completed(payload)
        return []


_OPENCODE_ANTHROPIC_STOP_REASONS = {
    "end_turn": "stop",
    "stop_sequence": "stop",
    "max_tokens": "length",
    "tool_use": "tool_calls",
    "refusal": "content_filter",
    "pause_turn": "stop",
}


class _OpenCodeMessagesConverter(_OpenCodeStreamConverter):
    """Anthropic Messages stream events -> Chat Completions chunks."""

    def __init__(self, completion_id: str, created: int, model: str):
        super().__init__(OPENCODE_PROTOCOL_MESSAGES, completion_id, created, model)
        self._text = ""
        self._reasoning = ""
        self._tool_index_by_block: dict[int, int] = {}
        self._tool_arguments: dict[int, str] = {}
        self._started_blocks: set[int] = set()

    def _text_delta(self, text: str) -> list[dict]:
        if not text:
            return []
        self._text += text
        return self._text_chunk(text)

    def _reasoning_delta(self, text: str) -> list[dict]:
        if not text:
            return []
        self._reasoning += text
        return self._reasoning_chunk(text)

    def _text_snapshot(self, text: str) -> list[dict]:
        if not text or not text.startswith(self._text):
            return []
        suffix = text[len(self._text) :]
        self._text = text
        return self._text_chunk(suffix)

    def _reasoning_snapshot(self, text: str) -> list[dict]:
        if not text or not text.startswith(self._reasoning):
            return []
        suffix = text[len(self._reasoning) :]
        self._reasoning = text
        return self._reasoning_chunk(suffix)

    def _tool_block_index(self, block_index: int) -> int:
        existing = self._tool_index_by_block.get(block_index)
        if existing is None:
            existing = self.tool_call_count
            self._tool_index_by_block[block_index] = existing
            self.tool_call_count += 1
        return existing

    def _tool_arguments_suffix(self, block_index: int, arguments: str) -> list[dict]:
        if not arguments:
            return []
        previous = self._tool_arguments.get(block_index, "")
        if not arguments.startswith(previous):
            return []
        suffix = arguments[len(previous) :]
        self._tool_arguments[block_index] = arguments
        if not suffix:
            return []
        return [
            self._chunk(
                {
                    "tool_calls": [
                        {
                            "index": self._tool_block_index(block_index),
                            "function": {"arguments": suffix},
                        }
                    ]
                }
            )
        ]

    def _block_snapshot(self, block_index: int, block: dict) -> list[dict]:
        block_type = str(block.get("type") or "")
        if block_type == "text":
            return self._text_snapshot(str(block.get("text") or ""))
        if block_type == "thinking":
            return self._reasoning_snapshot(str(block.get("thinking") or ""))
        if block_type != "tool_use":
            return []
        tool_index = self._tool_block_index(block_index)
        arguments = block.get("input")
        arguments_text = (
            json.dumps(arguments, ensure_ascii=False)
            if isinstance(arguments, dict) and arguments
            else ""
        )
        if block_index in self._started_blocks:
            return self._tool_arguments_suffix(block_index, arguments_text)
        self._started_blocks.add(block_index)
        call: dict[str, Any] = {
            "index": tool_index,
            "type": "function",
            "function": {"name": str(block.get("name") or ""), "arguments": ""},
        }
        call_id = str(block.get("id") or "")
        if call_id:
            call["id"] = call_id
        chunks = [self._chunk({"tool_calls": [call]})]
        if arguments_text:
            self._tool_arguments[block_index] = arguments_text
            chunks.append(
                self._chunk(
                    {
                        "tool_calls": [
                            {
                                "index": tool_index,
                                "function": {"arguments": arguments_text},
                            }
                        ]
                    }
                )
            )
        return chunks

    def feed(self, payload: dict) -> list[dict]:
        event_type = str(payload.get("type") or "")
        if event_type == "error":
            error = payload.get("error")
            message = ""
            if isinstance(error, dict):
                message = str(error.get("message") or error.get("type") or "")
            raise OpenCodeStreamError(message or "OpenCode stream error")
        if event_type == "message_start":
            message = payload.get("message")
            if not isinstance(message, dict):
                return []
            usage = message.get("usage")
            if isinstance(usage, dict):
                self.usage = (
                    _opencode_openai_usage(usage.get("input_tokens"), None, None)
                    or self.usage
                )
            chunks: list[dict] = []
            content = message.get("content")
            if isinstance(content, list):
                for block_index, block in enumerate(content):
                    if isinstance(block, dict):
                        chunks.extend(self._block_snapshot(block_index, block))
            return chunks
        if event_type == "content_block_start":
            block = payload.get("content_block")
            if not isinstance(block, dict):
                return []
            return self._block_snapshot(int(payload.get("index") or 0), block)
        if event_type == "content_block_delta":
            index = int(payload.get("index") or 0)
            delta = payload.get("delta")
            if not isinstance(delta, dict):
                return []
            delta_type = str(delta.get("type") or "")
            if delta_type == "text_delta":
                return self._text_delta(str(delta.get("text") or ""))
            if delta_type == "thinking_delta":
                return self._reasoning_delta(str(delta.get("thinking") or ""))
            if delta_type == "input_json_delta":
                fragment = str(delta.get("partial_json") or "")
                if not fragment:
                    return []
                self._tool_arguments[index] = (
                    self._tool_arguments.get(index, "") + fragment
                )
                return [
                    self._chunk(
                        {
                            "tool_calls": [
                                {
                                    "index": self._tool_block_index(index),
                                    "function": {"arguments": fragment},
                                }
                            ]
                        }
                    )
                ]
            return []
        if event_type == "message_delta":
            delta = payload.get("delta")
            if isinstance(delta, dict) and delta.get("stop_reason"):
                self.finish_reason = _OPENCODE_ANTHROPIC_STOP_REASONS.get(
                    str(delta["stop_reason"]), "stop"
                )
            usage = payload.get("usage")
            if isinstance(usage, dict):
                prompt = (self.usage or {}).get("prompt_tokens")
                self.usage = (
                    _opencode_openai_usage(prompt, usage.get("output_tokens"), None)
                    or self.usage
                )
            return []
        if event_type == "message_stop":
            return self._finish()
        return []


_OPENCODE_GOOGLE_FINISH_REASONS = {
    "STOP": "stop",
    "MAX_TOKENS": "length",
    "SAFETY": "content_filter",
    "RECITATION": "content_filter",
    "BLOCKLIST": "content_filter",
    "PROHIBITED_CONTENT": "content_filter",
    "SPII": "content_filter",
    "MALFORMED_FUNCTION_CALL": "stop",
    "OTHER": "stop",
}


class _OpenCodeGoogleConverter(_OpenCodeStreamConverter):
    """Google generateContent stream chunks -> Chat Completions chunks."""

    def __init__(self, completion_id: str, created: int, model: str):
        super().__init__(OPENCODE_PROTOCOL_GOOGLE, completion_id, created, model)
        self._text = ""
        self._reasoning = ""

    def _function_call(self, function_call: dict) -> list[dict]:
        index = self.tool_call_count
        self.tool_call_count += 1
        arguments = function_call.get("args")
        return [
            self._chunk(
                {
                    "tool_calls": [
                        {
                            "index": index,
                            "id": str(function_call.get("id") or f"call_{index}"),
                            "type": "function",
                            "function": {
                                "name": str(function_call.get("name") or ""),
                                "arguments": json.dumps(
                                    arguments if isinstance(arguments, dict) else {},
                                    ensure_ascii=False,
                                ),
                            },
                        }
                    ]
                }
            )
        ]

    def feed(self, payload: dict) -> list[dict]:
        error = payload.get("error")
        if isinstance(error, dict) and error.get("message"):
            raise OpenCodeStreamError(str(error["message"]))
        chunks: list[dict] = []
        for candidate in payload.get("candidates") or []:
            if not isinstance(candidate, dict):
                continue
            content = candidate.get("content")
            if isinstance(content, dict):
                for part in content.get("parts") or []:
                    if not isinstance(part, dict):
                        continue
                    function_call = part.get("functionCall")
                    if isinstance(function_call, dict):
                        chunks.extend(self._function_call(function_call))
                        continue
                    text = part.get("text")
                    if not isinstance(text, str) or not text:
                        continue
                    if part.get("thought"):
                        self._reasoning += text
                        chunks.extend(self._reasoning_chunk(text))
                    else:
                        self._text += text
                        chunks.extend(self._text_chunk(text))
            finish_reason = candidate.get("finishReason")
            if finish_reason:
                mapped = _OPENCODE_GOOGLE_FINISH_REASONS.get(
                    str(finish_reason).upper(), "stop"
                )
                # A turn that emitted function calls has to close as tool_calls,
                # otherwise the client treats the empty text as the final answer and
                # the call is never executed.
                if mapped == "stop" and self.tool_call_count:
                    mapped = "tool_calls"
                self.finish_reason = mapped
        usage = payload.get("usageMetadata")
        if isinstance(usage, dict):
            self.usage = (
                _opencode_openai_usage(
                    usage.get("promptTokenCount"),
                    usage.get("candidatesTokenCount"),
                    usage.get("totalTokenCount"),
                )
                or self.usage
            )
        return chunks

    def finalize(self) -> list[dict]:
        if self.finish_reason == "stop" and self.tool_call_count:
            self.finish_reason = "tool_calls"
        return self._finish()


def _opencode_converter(
    protocol: str, completion_id: str, created: int, model: str
) -> _OpenCodeStreamConverter:
    if protocol == OPENCODE_PROTOCOL_RESPONSES:
        return _OpenCodeResponsesConverter(completion_id, created, model)
    if protocol == OPENCODE_PROTOCOL_MESSAGES:
        return _OpenCodeMessagesConverter(completion_id, created, model)
    if protocol == OPENCODE_PROTOCOL_GOOGLE:
        return _OpenCodeGoogleConverter(completion_id, created, model)
    raise OpenCodeStreamError(f"Unsupported OpenCode upstream protocol: {protocol}")


def _opencode_sse_response(
    stream: AsyncGenerator[str, None] | AsyncGenerator[bytes, None],
) -> StreamingResponse:
    return _ClosingStreamingResponse(
        stream,
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache",
            "Connection": "keep-alive",
            "X-Accel-Buffering": "no",
        },
    )


_OPENCODE_CLIENT_CACHE: dict[tuple, OpenCodeHTTPClient] = {}

_OPENCODE_CLIENT_CACHE_LOCK = threading.Lock()


def _opencode_shared_client(
    config: OpenCodeConfig,
) -> OpenCodeHTTPClient:
    """Return the shared client for this key set.

    A client owns the key manager, so it has to outlive a single request:
    round-robin rotation only advances when the next request reaches the same
    manager. Only the active key set is kept, so a changed environment replaces
    the cached client instead of accumulating one per configuration. The running
    loop is part of the key because the key manager holds an asyncio lock.
    """
    try:
        loop: Any = asyncio.get_running_loop()
    except RuntimeError:
        loop = None
    cache_key = (config.api_keys, config.zen_base_url, config.go_base_url, loop)
    with _OPENCODE_CLIENT_CACHE_LOCK:
        client = _OPENCODE_CLIENT_CACHE.get(cache_key)
        if client is None:
            client = OpenCodeHTTPClient(config)
            _OPENCODE_CLIENT_CACHE.clear()
            _OPENCODE_CLIENT_CACHE[cache_key] = client
        return client


async def _direct_opencode_chat_response(body: dict, messages: list, stream_mode: bool):
    """Relay a Chat Completions request to OpenCode Zen or OpenCode Go."""
    config = OpenCodeConfig.load()
    if not config.api_keys:
        return JSONResponse(
            {
                "error": {
                    "message": "VE_OPENCODE_API_KEYS is not configured",
                    "type": "opencode_config_error",
                }
            },
            status_code=503,
        )
    public_model = str(body.get("model") or OPENCODE_MODEL_PREFIX)
    spec, model_error = _opencode_resolve_spec(public_model)
    if spec is None:
        return JSONResponse(
            {
                "error": {
                    "message": model_error or "OpenCode model is not available",
                    "type": "opencode_model_error",
                }
            },
            status_code=404,
        )
    client = _opencode_shared_client(config)
    session_id = _opencode_session_id(body, spec)
    if spec.protocol == OPENCODE_PROTOCOL_SYSTEMONE:
        return JSONResponse(
            {
                "error": {
                    "message": (
                        f"Model '{spec.public_id}' uses the systemone protocol "
                        "and cannot be used with /v1/chat/completions. "
                        "Please use /v1/systemone instead."
                    ),
                    "type": "invalid_request_error",
                }
            },
            status_code=400,
        )
    if spec.protocol == OPENCODE_PROTOCOL_CHAT:
        if _opencode_is_free_model(spec):
            # Free tier: the gate only accepts CLI-looking streaming requests,
            # so the payload is shaped for it and a non-streaming client gets
            # the stream assembled back into a single chat.completion.
            payload = _opencode_apply_free_tier_gate(
                _opencode_chat_payload(spec, body, messages, True), spec.protocol
            )
            if not stream_mode:
                return await client.chat_completion(
                    spec, payload, spec.public_id, session_id
                )
            return _opencode_sse_response(
                client.chat_stream(spec, payload, spec.public_id, session_id)
            )
        # Chat Completions upstreams are relayed verbatim in both modes.
        payload = _opencode_chat_payload(spec, body, messages, stream_mode)
        if not stream_mode:
            return await client.complete(spec, payload)
        return _opencode_sse_response(
            client.chat_stream(spec, payload, spec.public_id, session_id)
        )
    # responses / messages / google always stream upstream and get converted,
    # so one code path serves streaming and non-streaming clients alike.
    payload = _opencode_upstream_payload(spec, body, messages, stream=True)
    if _opencode_is_free_model(spec):
        payload = _opencode_apply_free_tier_gate(payload, spec.protocol)
    if not stream_mode:
        return await client.converted_completion(
            spec, payload, spec.public_id, session_id
        )
    return _opencode_sse_response(
        client.converted_stream(spec, payload, spec.public_id, session_id)
    )


@dataclass(frozen=True)
class OpenCodeConfig:
    """OpenCode relay configuration; only API keys come from the environment."""

    api_keys: tuple[str, ...]
    zen_base_url: str = OPENCODE_ENDPOINT_BASE_URLS[OPENCODE_ZEN_ENDPOINT]
    go_base_url: str = OPENCODE_ENDPOINT_BASE_URLS[OPENCODE_GO_ENDPOINT]
    model_prefix: str = OPENCODE_MODEL_PREFIX
    alternate_model_prefix: str = OPENCODE_ALTERNATE_MODEL_PREFIX
    user_agent: str = OPENCODE_USER_AGENT
    anthropic_version: str = OPENCODE_ANTHROPIC_VERSION
    connect_timeout: float = OPENCODE_CONNECT_TIMEOUT_SECONDS
    first_event_timeout: float = OPENCODE_FIRST_EVENT_TIMEOUT_SECONDS
    stream_idle_timeout: float = OPENCODE_STREAM_IDLE_TIMEOUT_SECONDS
    total_timeout: float = OPENCODE_TOTAL_TIMEOUT_SECONDS
    max_attempts: int = OPENCODE_MAX_ATTEMPTS
    retry_base_seconds: float = OPENCODE_RETRY_BASE_SECONDS
    key_cooldown_seconds: float = OPENCODE_KEY_COOLDOWN_SECONDS
    max_inflight_per_key: int = OPENCODE_MAX_INFLIGHT_PER_KEY
    key_strategy: str = OPENCODE_KEY_SELECTION_STRATEGY
    key_options: tuple[str, ...] = OPENCODE_KEY_SELECTION_OPTS
    global_rate_delay: float = OPENCODE_GLOBAL_RATE_DELAY_SECONDS
    schema_keys_unsupported_by_google: frozenset[str] = (
        OPENCODE_SCHEMA_KEYS_UNSUPPORTED_BY_GOOGLE
    )

    @classmethod
    def load(cls) -> "OpenCodeConfig":
        return cls(api_keys=tuple(_opencode_parse_api_keys()))

    def base_url(self, endpoint: str) -> str:
        if endpoint == OPENCODE_GO_ENDPOINT:
            return self.go_base_url
        return self.zen_base_url


# 内置基线模型目录 (Baseline)：在未联网、远端下线或启动前，提供已知的模型与协议映射保底。
# 一行一个端口，key 为 "端口/模型ID"。同一个模型在 zen 和 go 上各占一行。
_OPENCODE_BASELINE_MODELS: dict[str, dict[str, Any]] = {
    # Claude
    "zen/claude-opus-5-5": {"protocol": OPENCODE_PROTOCOL_MESSAGES},
    "zen/claude-opus-5-5-backup": {"protocol": OPENCODE_PROTOCOL_MESSAGES},
    "zen/claude-sonnet-5-5": {"protocol": OPENCODE_PROTOCOL_MESSAGES},
    "zen/claude-haiku-5-5": {"protocol": OPENCODE_PROTOCOL_MESSAGES},
    "go/claude-haiku-5-5": {"protocol": OPENCODE_PROTOCOL_MESSAGES},
    "zen/claude-fable-5": {"protocol": OPENCODE_PROTOCOL_MESSAGES},
    "zen/claude-fable-5-1": {"protocol": OPENCODE_PROTOCOL_MESSAGES},
    "zen/claude-opus-5": {"protocol": OPENCODE_PROTOCOL_MESSAGES},
    "zen/claude-opus-4-8": {"protocol": OPENCODE_PROTOCOL_MESSAGES},
    "zen/claude-opus-4-7": {"protocol": OPENCODE_PROTOCOL_MESSAGES},
    "zen/claude-opus-4-6": {"protocol": OPENCODE_PROTOCOL_MESSAGES},
    "zen/claude-opus-4-5": {"protocol": OPENCODE_PROTOCOL_MESSAGES},
    "zen/claude-sonnet-5": {"protocol": OPENCODE_PROTOCOL_MESSAGES},
    "zen/claude-sonnet-4-6": {"protocol": OPENCODE_PROTOCOL_MESSAGES},
    "zen/claude-sonnet-4-5": {"protocol": OPENCODE_PROTOCOL_MESSAGES},
    "zen/claude-sonnet-4": {"protocol": OPENCODE_PROTOCOL_MESSAGES},
    "zen/claude-haiku-4-5": {"protocol": OPENCODE_PROTOCOL_MESSAGES},
    # Gemini
    "zen/gemini-4-argon": {"protocol": OPENCODE_PROTOCOL_GOOGLE},
    "go/gemini-4-argon": {"protocol": OPENCODE_PROTOCOL_GOOGLE},
    "zen/gemini-3.8-flash": {"protocol": OPENCODE_PROTOCOL_GOOGLE},
    "zen/gemini-3.7-flash": {"protocol": OPENCODE_PROTOCOL_GOOGLE},
    "zen/gemini-3.6-flash": {"protocol": OPENCODE_PROTOCOL_GOOGLE},
    "zen/gemini-3.5-flash": {"protocol": OPENCODE_PROTOCOL_GOOGLE},
    "zen/gemini-3.5-flash-lite": {"protocol": OPENCODE_PROTOCOL_GOOGLE},
    "zen/gemini-3.1-pro": {"protocol": OPENCODE_PROTOCOL_GOOGLE},
    "zen/gemini-3-flash": {"protocol": OPENCODE_PROTOCOL_GOOGLE},
    # OpenAI GPT
    "zen/gpt-6.1-sol": {"protocol": OPENCODE_PROTOCOL_RESPONSES},
    "zen/gpt-6-sol": {"protocol": OPENCODE_PROTOCOL_RESPONSES},
    "zen/gpt-6-luna": {"protocol": OPENCODE_PROTOCOL_RESPONSES},
    "go/gpt-6-luna": {"protocol": OPENCODE_PROTOCOL_RESPONSES},
    "zen/gpt-6-astra": {"protocol": OPENCODE_PROTOCOL_RESPONSES},
    "zen/gpt-5.6-sol": {"protocol": OPENCODE_PROTOCOL_RESPONSES},
    "zen/gpt-5.6-terra": {"protocol": OPENCODE_PROTOCOL_RESPONSES},
    "zen/gpt-5.6-luna": {"protocol": OPENCODE_PROTOCOL_RESPONSES},
    "go/gpt-5.6-luna": {"protocol": OPENCODE_PROTOCOL_RESPONSES},
    "zen/gpt-5.5": {"protocol": OPENCODE_PROTOCOL_RESPONSES},
    "zen/gpt-5.5-pro": {"protocol": OPENCODE_PROTOCOL_RESPONSES},
    "zen/gpt-5.4": {"protocol": OPENCODE_PROTOCOL_RESPONSES},
    "zen/gpt-5.4-pro": {"protocol": OPENCODE_PROTOCOL_RESPONSES},
    "zen/gpt-5.4-mini": {"protocol": OPENCODE_PROTOCOL_RESPONSES},
    "zen/gpt-5.4-nano": {"protocol": OPENCODE_PROTOCOL_RESPONSES},
    "zen/gpt-5.3-codex": {"protocol": OPENCODE_PROTOCOL_RESPONSES},
    "zen/gpt-5.3-codex-spark": {"protocol": OPENCODE_PROTOCOL_RESPONSES},
    "zen/gpt-5.2": {"protocol": OPENCODE_PROTOCOL_RESPONSES},
    "zen/gpt-5.2-codex": {"protocol": OPENCODE_PROTOCOL_RESPONSES},
    "zen/gpt-5.1": {"protocol": OPENCODE_PROTOCOL_RESPONSES},
    "zen/gpt-5.1-codex": {"protocol": OPENCODE_PROTOCOL_RESPONSES},
    "zen/gpt-5.1-codex-max": {"protocol": OPENCODE_PROTOCOL_RESPONSES},
    "zen/gpt-5.1-codex-mini": {"protocol": OPENCODE_PROTOCOL_RESPONSES},
    "zen/gpt-5": {"protocol": OPENCODE_PROTOCOL_RESPONSES},
    "zen/gpt-5-codex": {"protocol": OPENCODE_PROTOCOL_RESPONSES},
    "zen/gpt-5-nano": {"protocol": OPENCODE_PROTOCOL_RESPONSES},
    # xAI Grok
    "zen/grok-4.7": {"protocol": OPENCODE_PROTOCOL_RESPONSES},
    "go/grok-4.7": {"protocol": OPENCODE_PROTOCOL_RESPONSES},
    "zen/grok-4.6": {"protocol": OPENCODE_PROTOCOL_RESPONSES},
    "go/grok-4.6": {"protocol": OPENCODE_PROTOCOL_RESPONSES},
    "zen/grok-4.5": {"protocol": OPENCODE_PROTOCOL_RESPONSES},
    "go/grok-4.5": {"protocol": OPENCODE_PROTOCOL_RESPONSES},
    "zen/grok-build-0.1": {"protocol": OPENCODE_PROTOCOL_RESPONSES},
    # Muse Spark
    "zen/muse-wonder-1.0": {"protocol": OPENCODE_PROTOCOL_RESPONSES},
    "zen/muse-spark-1.3": {"protocol": OPENCODE_PROTOCOL_RESPONSES},
    "zen/muse-spark-1.2": {"protocol": OPENCODE_PROTOCOL_RESPONSES},
    "zen/muse-spark-1.3-contributor-free": {"protocol": OPENCODE_PROTOCOL_RESPONSES},
    "zen/muse-spark-1.2-contributor-free": {"protocol": OPENCODE_PROTOCOL_RESPONSES},
    "go/muse-spark-1.3-contributor": {"protocol": OPENCODE_PROTOCOL_RESPONSES},
    "go/muse-spark-1.2-contributor": {"protocol": OPENCODE_PROTOCOL_RESPONSES},
    # DeepSeek
    "zen/deepseek-v4.1-flash": {"protocol": OPENCODE_PROTOCOL_CHAT},
    "zen/deepseek-v4.1-flash-free": {"protocol": OPENCODE_PROTOCOL_CHAT},
    "zen/deepseek-v4-pro": {"protocol": OPENCODE_PROTOCOL_CHAT},
    "go/deepseek-v4-pro": {"protocol": OPENCODE_PROTOCOL_CHAT},
    "zen/deepseek-v4-flash": {"protocol": OPENCODE_PROTOCOL_CHAT},
    "go/deepseek-v4-flash": {"protocol": OPENCODE_PROTOCOL_CHAT},
    "zen/deepseek-v4-flash-vision-exp": {"protocol": OPENCODE_PROTOCOL_CHAT},
    "go/deepseek-v4-flash-vision-exp": {"protocol": OPENCODE_PROTOCOL_CHAT},
    "zen/deepseek-v4-flash-free": {"protocol": OPENCODE_PROTOCOL_CHAT},
    "go/deepseek-v4.1-flash": {"protocol": OPENCODE_PROTOCOL_CHAT},
    "go/deepseek-flash": {"protocol": OPENCODE_PROTOCOL_CHAT},
    # GLM
    "zen/glm-5.3-flash": {"protocol": OPENCODE_PROTOCOL_CHAT},
    "go/glm-5.3-flash": {"protocol": OPENCODE_PROTOCOL_CHAT},
    "zen/glm-5.3-flash-free": {"protocol": OPENCODE_PROTOCOL_CHAT},
    "zen/glm-5.3": {"protocol": OPENCODE_PROTOCOL_CHAT},
    "go/glm-5.3": {"protocol": OPENCODE_PROTOCOL_CHAT},
    "zen/glm-5.2": {"protocol": OPENCODE_PROTOCOL_CHAT},
    "go/glm-5.2": {"protocol": OPENCODE_PROTOCOL_CHAT},
    "zen/glm-5.1": {"protocol": OPENCODE_PROTOCOL_CHAT, "text_only": True},
    "go/glm-5.1": {"protocol": OPENCODE_PROTOCOL_CHAT, "text_only": True},
    "zen/glm-5": {"protocol": OPENCODE_PROTOCOL_CHAT, "text_only": True},
    "go/glm-5": {"protocol": OPENCODE_PROTOCOL_CHAT, "text_only": True},
    # MiniMax
    "zen/minimax-m3": {"protocol": OPENCODE_PROTOCOL_CHAT},
    "go/minimax-m3": {"protocol": OPENCODE_PROTOCOL_MESSAGES},
    "go/minimax-m3.1-flash": {"protocol": OPENCODE_PROTOCOL_CHAT},
    "zen/minimax-m2.7": {"protocol": OPENCODE_PROTOCOL_CHAT},
    "go/minimax-m2.7": {"protocol": OPENCODE_PROTOCOL_MESSAGES},
    "zen/minimax-m2.5": {"protocol": OPENCODE_PROTOCOL_CHAT},
    "go/minimax-m2.5": {"protocol": OPENCODE_PROTOCOL_MESSAGES},
    # Kimi
    "zen/kimi-k2.5": {"protocol": OPENCODE_PROTOCOL_CHAT},
    "go/kimi-k2.5": {"protocol": OPENCODE_PROTOCOL_CHAT},
    "zen/kimi-k2.6": {"protocol": OPENCODE_PROTOCOL_CHAT},
    "go/kimi-k2.6": {"protocol": OPENCODE_PROTOCOL_CHAT},
    "zen/kimi-k2.7-code": {"protocol": OPENCODE_PROTOCOL_CHAT},
    "go/kimi-k2.7-code": {"protocol": OPENCODE_PROTOCOL_CHAT},
    "zen/kimi-k3": {"protocol": OPENCODE_PROTOCOL_CHAT},
    "go/kimi-k3": {"protocol": OPENCODE_PROTOCOL_CHAT},
    "go/kimi-k3.1-pro": {"protocol": OPENCODE_PROTOCOL_CHAT},
    # Qwen
    "zen/qwen3.8-max": {"protocol": OPENCODE_PROTOCOL_CHAT},
    "zen/qwen3.8-flash": {"protocol": OPENCODE_PROTOCOL_MESSAGES},
    "zen/qwen3.6-plus": {"protocol": OPENCODE_PROTOCOL_MESSAGES},
    "go/qwen3.6-plus": {"protocol": OPENCODE_PROTOCOL_MESSAGES},
    "zen/qwen3.5-plus": {"protocol": OPENCODE_PROTOCOL_MESSAGES},
    "go/qwen3.5-plus": {"protocol": OPENCODE_PROTOCOL_MESSAGES},
    "go/qwen3.8-max": {"protocol": OPENCODE_PROTOCOL_MESSAGES},
    "go/qwen3.8-flash": {"protocol": OPENCODE_PROTOCOL_MESSAGES},
    "zen/qwen3.7-max": {"protocol": OPENCODE_PROTOCOL_MESSAGES},
    "go/qwen3.7-max": {"protocol": OPENCODE_PROTOCOL_MESSAGES},
    "zen/qwen3.7-plus": {"protocol": OPENCODE_PROTOCOL_MESSAGES},
    "go/qwen3.7-plus": {"protocol": OPENCODE_PROTOCOL_MESSAGES},
    # Jev (System One)
    "zen/jev-1.13": {"protocol": OPENCODE_PROTOCOL_SYSTEMONE},
    "zen/jev-1.13-free": {"protocol": OPENCODE_PROTOCOL_SYSTEMONE},
    # Other providers / free tiers
    "zen/mistral-large-4": {"protocol": OPENCODE_PROTOCOL_CHAT},
    "zen/beam-free": {"protocol": OPENCODE_PROTOCOL_CHAT},
    "go/beam-free": {"protocol": OPENCODE_PROTOCOL_CHAT},
    "zen/flint-40b-free": {"protocol": OPENCODE_PROTOCOL_CHAT},
    "zen/big-pickle": {"protocol": OPENCODE_PROTOCOL_CHAT},
    "go/longcat-2.0": {"protocol": OPENCODE_PROTOCOL_CHAT},
    "go/mimo-v2.6-flash": {"protocol": OPENCODE_PROTOCOL_CHAT},
    "go/mimo-v2.6-pro": {"protocol": OPENCODE_PROTOCOL_CHAT},
    "zen/mimo-v2.6-flash-free": {"protocol": OPENCODE_PROTOCOL_CHAT},
    "go/mimo-v2.5": {"protocol": OPENCODE_PROTOCOL_CHAT},
    "go/mimo-v2.5-pro": {"protocol": OPENCODE_PROTOCOL_CHAT},
    "go/mimo-v2-pro": {"protocol": OPENCODE_PROTOCOL_CHAT},
    "go/mimo-v2-omni": {"protocol": OPENCODE_PROTOCOL_CHAT},
    "go/step-5-preview": {"protocol": OPENCODE_PROTOCOL_CHAT},
    "go/iceman-contributor-free": {"protocol": OPENCODE_PROTOCOL_CHAT},
    "go/hy4-preview": {"protocol": OPENCODE_PROTOCOL_CHAT},
    "go/hy3": {"protocol": OPENCODE_PROTOCOL_CHAT},
    "go/hy3-preview": {"protocol": OPENCODE_PROTOCOL_CHAT},
    "go/omen-alpha": {"protocol": OPENCODE_PROTOCOL_CHAT},
    "zen/space-bunny-free": {"protocol": OPENCODE_PROTOCOL_CHAT, "publish": True},
    "go/space-bunny": {"protocol": OPENCODE_PROTOCOL_CHAT},
    "zen/mimo-v2.5-free": {"protocol": OPENCODE_PROTOCOL_CHAT},
    "zen/ling-3.0-flash-fin-free": {"protocol": OPENCODE_PROTOCOL_CHAT},
    "zen/nemotron-3-ultra-free": {"protocol": OPENCODE_PROTOCOL_CHAT},
    "zen/nemotron-3.5-lightning-free": {"protocol": OPENCODE_PROTOCOL_CHAT},
    "zen/nemotron-3.5-super-vl-free": {"protocol": OPENCODE_PROTOCOL_CHAT},
}


# 活跃模型目录 (运行时动态更新，业务代码继续读取此变量)。
# 初始载入 baseline 保证模块 import 时立即安全可用。
OPENCODE_MODELS: dict[str, dict[str, Any]] = {
    key: dict(entry) for key, entry in _OPENCODE_BASELINE_MODELS.items()
}


def _initialize_opencode_catalog(timeout: float = 4.0) -> None:
    """Fetch current models from remote OpenCode /models and docs at startup.

    Merges remote models with doc endpoints, baseline defaults, EXTRA models,
    and applies field-level OVERRIDES. Preserves local cache on failure.
    """
    import urllib.request

    cache_file = Path(tempfile.gettempdir()) / "voice_edge_opencode_catalog_v2.json"
    legacy_cache = (
        Path(tempfile.gettempdir()) / "voice_edge_opencode_catalog_cache.json"
    )
    if legacy_cache.is_file():
        try:
            legacy_cache.unlink()
        except OSError:
            pass

    # Pre-read and validate existing v2 disk cache. Reject legacy or unversioned formats.
    cached_snapshots: dict[str, dict[str, Any]] = {}
    if cache_file.is_file():
        try:
            raw_cache = json.loads(cache_file.read_text(encoding="utf-8"))
            if isinstance(raw_cache, dict) and raw_cache.get("version") == 2:
                eps_data = raw_cache.get("endpoints")
                if isinstance(eps_data, dict):
                    for ep in (OPENCODE_ZEN_ENDPOINT, OPENCODE_GO_ENDPOINT):
                        ep_info = eps_data.get(ep)
                        if isinstance(ep_info, dict) and ep_info.get("valid") is True:
                            ep_models = ep_info.get("models")
                            if isinstance(ep_models, dict):
                                clean_ep_models: dict[str, dict[str, Any]] = {}
                                for k, v in ep_models.items():
                                    if isinstance(k, str) and k.startswith(f"{ep}/"):
                                        sanitized = _clean_opencode_remote_entry(k, v)
                                        if sanitized:
                                            clean_ep_models[k] = sanitized
                                cached_snapshots[ep] = {
                                    "valid": True,
                                    "models": clean_ep_models,
                                }
        except Exception as exc:
            _http_log.debug("Failed reading OpenCode catalog cache: %s", exc)

    urls = {
        "zen_models": f"{OPENCODE_ENDPOINT_BASE_URLS[OPENCODE_ZEN_ENDPOINT]}/models",
        "go_models": f"{OPENCODE_ENDPOINT_BASE_URLS[OPENCODE_GO_ENDPOINT]}/models",
        "zen_doc": "https://opencode.ai/docs/zh-cn/zen/",
        "go_doc": "https://opencode.ai/docs/zh-cn/go/",
    }

    def _fetch(url: str) -> bytes | None:
        try:
            req = urllib.request.Request(
                url,
                headers={"User-Agent": OPENCODE_USER_AGENT, "Accept": "*/*"},
            )
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                return resp.read()
        except Exception as exc:
            _http_log.debug("OpenCode fetch failed for %s: %s", url, exc)
            return None

    results: dict[str, bytes | None] = {}
    with concurrent.futures.ThreadPoolExecutor(max_workers=4) as executor:
        futures = {executor.submit(_fetch, url): key for key, url in urls.items()}
        for fut in concurrent.futures.as_completed(futures):
            key = futures[fut]
            try:
                results[key] = fut.result()
            except Exception:
                results[key] = None

    zen_doc_raw = results.get("zen_doc")
    zen_doc_map = (
        _parse_opencode_doc_protocols(zen_doc_raw.decode("utf-8", "replace"))
        if zen_doc_raw is not None
        else {}
    )
    go_doc_raw = results.get("go_doc")
    go_doc_map = (
        _parse_opencode_doc_protocols(go_doc_raw.decode("utf-8", "replace"))
        if go_doc_raw is not None
        else {}
    )

    catalog: dict[str, dict[str, Any]] = {}
    endpoint_snapshots: dict[str, dict[str, Any]] = {}
    all_unresolved_remote_keys: set[str] = set()

    endpoint_tasks = [
        (OPENCODE_ZEN_ENDPOINT, results.get("zen_models"), zen_doc_map),
        (OPENCODE_GO_ENDPOINT, results.get("go_models"), go_doc_map),
    ]

    for endpoint, models_raw, doc_map in endpoint_tasks:
        endpoint_discovered: dict[str, dict[str, Any]] = {}
        endpoint_unresolved: set[str] = set()
        fetch_valid = False

        if models_raw is not None:
            try:
                models_json = json.loads(models_raw)
                if isinstance(models_json, dict) and isinstance(
                    models_json.get("data"), list
                ):
                    fetch_valid = True
                    for item in models_json.get("data", []):
                        if not isinstance(item, dict):
                            continue
                        mid = item.get("id")
                        if not mid or not isinstance(mid, str):
                            continue
                        if mid == "test":
                            continue
                        full_key = f"{endpoint}/{mid}"
                        # Remote protocol hierarchy (strictly excludes manual overrides):
                        # 1. Current documentation table
                        # 2. Baseline models
                        # 3. Confirmed (non-inferred) disk cache snapshot for this endpoint/model
                        # 4. Inferred protocol from model identifier
                        doc_proto = doc_map.get(mid)
                        cache_entry = (
                            cached_snapshots.get(endpoint, {})
                            .get("models", {})
                            .get(full_key, {})
                        )
                        cache_proto = cache_entry.get("protocol")
                        cache_is_inferred = cache_entry.get("inferred") is True
                        baseline_proto = _OPENCODE_BASELINE_MODELS.get(
                            full_key, {}
                        ).get("protocol")
                        inferred_proto = _infer_opencode_protocol(mid, endpoint)

                        is_inferred = False
                        if doc_proto:
                            proto = doc_proto
                        elif baseline_proto:
                            proto = baseline_proto
                        elif cache_proto and not cache_is_inferred:
                            proto = cache_proto
                        else:
                            proto = inferred_proto
                            is_inferred = bool(proto)

                        if not proto or proto not in OPENCODE_PROTOCOL_CAPABILITIES:
                            endpoint_unresolved.add(full_key)
                            _http_log.warning(
                                "OpenCode model %s has unknown protocol; pending override or skipping publication",
                                full_key,
                            )
                            continue

                        if is_inferred:
                            _http_log.warning(
                                "OpenCode model %s protocol unspecified; inferred %s, pending override or documentation update",
                                full_key,
                                proto,
                            )

                        entry: dict[str, Any] = {"protocol": proto}
                        if is_inferred:
                            entry["inferred"] = True
                        if _OPENCODE_BASELINE_MODELS.get(full_key, {}).get(
                            "text_only"
                        ) or cache_entry.get("text_only"):
                            entry["text_only"] = True
                        endpoint_discovered[full_key] = entry
            except Exception as exc:
                _http_log.warning(
                    "Failed parsing remote OpenCode %s catalog (%s)", endpoint, exc
                )
                fetch_valid = False

        if fetch_valid:
            # Remote returned a valid models response.
            clean_remote_models: dict[str, dict[str, Any]] = {}
            for k, v in endpoint_discovered.items():
                cleaned = _clean_opencode_remote_entry(k, v)
                if cleaned:
                    clean_remote_models[k] = cleaned
            endpoint_snapshots[endpoint] = {
                "valid": True,
                "models": clean_remote_models,
            }
            catalog.update(clean_remote_models)
            all_unresolved_remote_keys.update(endpoint_unresolved)
            _http_log.info(
                "Discovered %d OpenCode %s models from remote (valid response)",
                len(clean_remote_models),
                endpoint,
            )
        else:
            # Remote fetch/parse failed -> fallback this endpoint to cache or baseline
            if endpoint in cached_snapshots and cached_snapshots[endpoint].get("valid"):
                ep_cached = cached_snapshots[endpoint]["models"]
                endpoint_snapshots[endpoint] = {
                    "valid": True,
                    "models": dict(ep_cached),
                }
                catalog.update(ep_cached)
                _http_log.info(
                    "Loaded %d OpenCode %s models from disk cache",
                    len(ep_cached),
                    endpoint,
                )
            else:
                ep_baseline = {
                    k: dict(v)
                    for k, v in _OPENCODE_BASELINE_MODELS.items()
                    if k.startswith(f"{endpoint}/")
                }
                catalog.update(ep_baseline)
                _http_log.info(
                    "Using baseline OpenCode %s catalog (%d models)",
                    endpoint,
                    len(ep_baseline),
                )

    # Cache remote-discovered models and confirmed protocols BEFORE applying manual EXTRA/OVERRIDES.
    cache_payload: dict[str, Any] = {
        "version": 2,
        "endpoints": {},
    }
    for ep in (OPENCODE_ZEN_ENDPOINT, OPENCODE_GO_ENDPOINT):
        if ep in endpoint_snapshots and endpoint_snapshots[ep].get("valid"):
            cache_payload["endpoints"][ep] = endpoint_snapshots[ep]
        elif ep in cached_snapshots and cached_snapshots[ep].get("valid"):
            cache_payload["endpoints"][ep] = cached_snapshots[ep]

    if cache_payload["endpoints"]:
        try:
            cache_file.write_text(json.dumps(cache_payload, indent=2), encoding="utf-8")
        except Exception as exc:
            _http_log.debug("Failed saving OpenCode catalog cache: %s", exc)

    # Merge EXTRA models (adds new model keys, runtime only)
    for key, extra in OPENCODE_EXTRA_MODELS.items():
        if isinstance(extra, dict):
            cleaned_extra = _clean_opencode_catalog_entry(key, dict(extra))
            if cleaned_extra:
                catalog[key] = cleaned_extra
            else:
                _http_log.warning(
                    "Ignoring invalid OPENCODE_EXTRA_MODELS entry %r: %r", key, extra
                )

    # Apply OVERRIDES field-by-field (runtime only, allows resolving discovered models with unknown protocol)
    for key, override in OPENCODE_MODEL_OVERRIDES.items():
        if not isinstance(override, dict):
            continue
        if key in catalog or key in all_unresolved_remote_keys:
            base_entry = dict(catalog[key]) if key in catalog else {}
            merged = dict(base_entry)
            merged.update(override)
            cleaned_override = _clean_opencode_catalog_entry(key, merged)
            if cleaned_override:
                catalog[key] = cleaned_override
            else:
                _http_log.warning(
                    "Ignoring invalid OPENCODE_MODEL_OVERRIDES on %r: %r", key, override
                )

    # Update active catalog & derived indices
    OPENCODE_MODELS.clear()
    OPENCODE_MODELS.update(catalog)
    _rebuild_opencode_derived_catalogs()


# 按端口划分的模型名称 tuple (由 OPENCODE_MODELS 派生)
OPENCODE_ENDPOINT_MODELS: dict[str, tuple[str, ...]] = {}

# 仅文本模型集合 (由 OPENCODE_MODELS 派生)
OPENCODE_TEXT_ONLY_MODELS: frozenset[str] = frozenset()


def _rebuild_opencode_derived_catalogs() -> None:
    """Rebuild endpoint and text-only indexes from the active OPENCODE_MODELS."""
    global OPENCODE_ENDPOINT_MODELS, OPENCODE_TEXT_ONLY_MODELS
    OPENCODE_ENDPOINT_MODELS = {
        endpoint: tuple(
            key.split("/", 1)[1]
            for key in OPENCODE_MODELS
            if key.startswith(endpoint + "/")
        )
        for endpoint in OPENCODE_ENDPOINT_BASE_URLS
    }
    OPENCODE_TEXT_ONLY_MODELS = frozenset(
        key for key, entry in OPENCODE_MODELS.items() if entry.get("text_only")
    )


_rebuild_opencode_derived_catalogs()

from __future__ import annotations

from typing import (
    Any,
    AsyncGenerator,
    Literal,
    cast,
)
from starlette.responses import JSONResponse, Response, StreamingResponse
from collections import OrderedDict
import aiohttp
import asyncio
from dataclasses import dataclass, field, replace
import hashlib
import json
import os
import re
import secrets
import threading
import time
import uuid

from ve.core.config import (
    OPENROUTER_ALTERNATE_MODEL_PREFIX,
    OPENROUTER_APP_NAME,
    OPENROUTER_BASE_URL,
    OPENROUTER_CONNECT_TIMEOUT_SECONDS,
    OPENROUTER_DEFAULT_MODEL,
    OPENROUTER_EXPOSED_MODELS,
    OPENROUTER_FIRST_EVENT_TIMEOUT_SECONDS,
    OPENROUTER_GLOBAL_RATE_DELAY_SECONDS,
    OPENROUTER_HTTP_REFERER,
    OPENROUTER_KEY_COOLDOWN_SECONDS,
    OPENROUTER_KEY_SELECTION_OPTS,
    OPENROUTER_KEY_SELECTION_STRATEGY,
    OPENROUTER_MAX_ATTEMPTS,
    OPENROUTER_MAX_INFLIGHT_PER_KEY,
    OPENROUTER_MODEL_ALIASES,
    OPENROUTER_MODEL_CAPABILITIES,
    OPENROUTER_MODEL_PREFIX,
    OPENROUTER_RETRY_BASE_SECONDS,
    OPENROUTER_STREAM_IDLE_TIMEOUT_SECONDS,
    OPENROUTER_TOTAL_TIMEOUT_SECONDS,
    _http_log,
)
from ve.core.http_utils import _close_aiohttp_session_shielded
from ve.protocol.sse import (
    DISABLED_REASONING_EFFORTS,
    _SSE_DONE_FRAME,
    _chat_sse_data,
    safe_normalize_reasoning_effort,
)


@dataclass(frozen=True)
class OpenRouterConfig:
    """OpenRouter configuration; only API keys come from the environment."""

    api_keys: tuple[str, ...]
    base_url: str = OPENROUTER_BASE_URL
    model_prefix: str = OPENROUTER_MODEL_PREFIX
    alternate_model_prefix: str = OPENROUTER_ALTERNATE_MODEL_PREFIX
    default_model: str = OPENROUTER_DEFAULT_MODEL
    exposed_models: tuple[str, ...] = OPENROUTER_EXPOSED_MODELS
    aliases: dict[str, str] = field(
        default_factory=lambda: dict(OPENROUTER_MODEL_ALIASES)
    )
    app_name: str = OPENROUTER_APP_NAME
    http_referer: str = OPENROUTER_HTTP_REFERER
    connect_timeout: float = OPENROUTER_CONNECT_TIMEOUT_SECONDS
    first_event_timeout: float = OPENROUTER_FIRST_EVENT_TIMEOUT_SECONDS
    stream_idle_timeout: float = OPENROUTER_STREAM_IDLE_TIMEOUT_SECONDS
    total_timeout: float = OPENROUTER_TOTAL_TIMEOUT_SECONDS
    max_attempts: int = OPENROUTER_MAX_ATTEMPTS
    retry_base_seconds: float = OPENROUTER_RETRY_BASE_SECONDS
    key_cooldown_seconds: float = OPENROUTER_KEY_COOLDOWN_SECONDS
    max_inflight_per_key: int = OPENROUTER_MAX_INFLIGHT_PER_KEY
    key_strategy: str = OPENROUTER_KEY_SELECTION_STRATEGY
    key_options: tuple[str, ...] = OPENROUTER_KEY_SELECTION_OPTS
    global_rate_delay: float = OPENROUTER_GLOBAL_RATE_DELAY_SECONDS

    @classmethod
    def load(cls) -> "OpenRouterConfig":
        return cls(api_keys=tuple(_openrouter_parse_api_keys()))


@dataclass(frozen=True)
class OpenRouterModelSpec:
    public_id: str
    upstream_id: str
    capabilities: frozenset[str] = frozenset({"chat", "completions", "stream"})

    @classmethod
    def from_public_id(cls, public_id: str) -> "OpenRouterModelSpec":
        upstream_id = _openrouter_upstream_model(public_id)
        return cls(
            public_id=public_id,
            upstream_id=upstream_id,
            capabilities=OPENROUTER_MODEL_CAPABILITIES.get(
                upstream_id,
                frozenset({"chat", "completions", "stream"}),
            ),
        )

    def as_openai_model(self) -> dict[str, Any]:
        return {
            "id": self.public_id,
            "object": "model",
            "created": 0,
            "owned_by": "openrouter",
            "root": self.upstream_id,
            "capabilities": sorted(self.capabilities),
        }


@dataclass
class OpenRouterKeyState:
    secret: str
    key_id: str
    inflight: int = 0
    disabled_until: float = 0.0
    failures: int = 0
    last_used: float = 0.0


class OpenRouterNoKeyError(RuntimeError):
    def __init__(self, wait_seconds: float = 0.0):
        self.wait_seconds = max(0.0, float(wait_seconds))
        super().__init__(
            "No OpenRouter API key is available"
            + (f"; retry in {self.wait_seconds:.0f}s" if self.wait_seconds else "")
        )


def _openrouter_parse_api_keys() -> list[str]:
    raw = os.getenv("VE_OPENROUTER_API_KEYS", "").strip()
    if not raw:
        return []
    if raw.startswith("["):
        try:
            decoded = json.loads(raw)
        except json.JSONDecodeError as exc:
            raise RuntimeError(
                "VE_OPENROUTER_API_KEYS must be JSON or comma/newline separated"
            ) from exc
        if not isinstance(decoded, list):
            raise RuntimeError("VE_OPENROUTER_API_KEYS JSON must be an array")
        values = [str(value).strip() for value in decoded]
    else:
        values = [part.strip() for part in re.split(r"[,\r\n]+", raw)]
    return list(dict.fromkeys(value for value in values if value))


def _openrouter_mask(key: str) -> str:
    if len(key) <= 8:
        return "****"
    return f"{key[:4]}****{key[-4:]}"


def _openrouter_is_model(model_name: Any) -> bool:
    return isinstance(model_name, str) and (
        model_name.startswith(OPENROUTER_MODEL_PREFIX)
        or model_name.startswith(OPENROUTER_ALTERNATE_MODEL_PREFIX)
    )


def _openrouter_upstream_model(model_name: str) -> str:
    if model_name in OPENROUTER_MODEL_ALIASES:
        return OPENROUTER_MODEL_ALIASES[model_name]
    if model_name.startswith(OPENROUTER_MODEL_PREFIX):
        model_name = model_name[len(OPENROUTER_MODEL_PREFIX) :]
    elif model_name.startswith(OPENROUTER_ALTERNATE_MODEL_PREFIX):
        model_name = model_name[len(OPENROUTER_ALTERNATE_MODEL_PREFIX) :]
    return model_name.strip() or OPENROUTER_DEFAULT_MODEL


class OpenRouterKeyManager:
    """Concurrency-aware first/random/round-robin selector with sticky option."""

    def __init__(self, config: OpenRouterConfig):
        self.config = config
        self._states = [
            OpenRouterKeyState(
                secret=key,
                key_id=hashlib.sha256(key.encode()).hexdigest()[:10],
            )
            for key in config.api_keys
        ]
        self._cursor = 0
        self._last_good_id: str | None = None
        self._lock = asyncio.Lock()

    async def acquire(self, excluded: set[str] | None = None) -> OpenRouterKeyState:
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
                raise OpenRouterNoKeyError(min(waits) if waits else 0.0)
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

    async def release(self, state: OpenRouterKeyState, *, success: bool) -> None:
        async with self._lock:
            state.inflight = max(0, state.inflight - 1)
            if success:
                state.failures = 0
                self._last_good_id = state.key_id
            else:
                state.failures += 1

    async def penalize(self, state: OpenRouterKeyState) -> None:
        async with self._lock:
            state.disabled_until = time.monotonic() + self.config.key_cooldown_seconds
            if self._last_good_id == state.key_id:
                self._last_good_id = None
            _http_log.warning(
                "OpenRouter key %s cooling down for %.0fs",
                _openrouter_mask(state.secret),
                self.config.key_cooldown_seconds,
            )


@dataclass
class StreamableOutputItem:
    id: str
    type: Literal["reasoning", "message", "function_call"]
    text: str = ""
    name: str = ""
    arguments: str = ""
    call_id: str = ""
    index: int = 0


@dataclass(frozen=True)
class VoiceEdgeEvent:
    kind: Literal["reasoning", "message", "function_call", "error", "done", "metadata"]
    item: StreamableOutputItem | None = None
    delta: str = ""
    payload: Any = None


class OpenRouterItemAssembler:
    """Replace-by-id item store that emits only each snapshot's new suffix."""

    def __init__(self, completion_id: str, created: int, model: str):
        self.completion_id = completion_id
        self.created = created
        self.model = model
        self.items_by_id: OrderedDict[str, StreamableOutputItem] = OrderedDict()
        self.role_sent = False
        self.finish_reason: str | None = None
        self.terminal = False

    def _item(
        self, item_id: str, item_type: str, index: int = 0
    ) -> StreamableOutputItem:
        item = self.items_by_id.get(item_id)
        if item is None:
            item = StreamableOutputItem(item_id, cast(Any, item_type), index=index)
            self.items_by_id[item_id] = item
        return item

    @staticmethod
    def _new_suffix(previous: str, updated: str) -> str:
        if updated.startswith(previous):
            return updated[len(previous) :]
        # Upstream OpenAI chunks are deltas. A non-prefix item update is therefore
        # interpreted as an additional fragment, never as replacement output.
        return updated

    def push(self, chunk: dict) -> list[VoiceEdgeEvent]:
        if self.terminal:
            return []
        if chunk.get("error") is not None:
            self.terminal = True
            return [VoiceEdgeEvent("error", payload=chunk.get("error"))]
        events: list[VoiceEdgeEvent] = []
        choices = chunk.get("choices") or []
        if not choices and chunk.get("usage") is not None:
            return [VoiceEdgeEvent("metadata", payload={"usage": chunk["usage"]})]
        for choice in choices:
            if not isinstance(choice, dict):
                continue
            choice_index = int(choice.get("index", 0) or 0)
            if choice.get("finish_reason") is not None:
                self.finish_reason = str(choice["finish_reason"])
            delta = choice.get("delta") or {}
            if not isinstance(delta, dict):
                continue
            reasoning = delta.get("reasoning_content", delta.get("reasoning"))
            if reasoning:
                item_id = f"reasoning:{choice_index}"
                item = self._item(item_id, "reasoning", choice_index)
                fragment = str(reasoning)
                new_text = item.text + fragment
                added = self._new_suffix(item.text, new_text)
                item.text = new_text
                if added:
                    events.append(VoiceEdgeEvent("reasoning", replace(item), added))
            content = delta.get("content")
            if content:
                item_id = f"message:{choice_index}"
                item = self._item(item_id, "message", choice_index)
                fragment = str(content)
                new_text = item.text + fragment
                added = self._new_suffix(item.text, new_text)
                item.text = new_text
                if added:
                    events.append(VoiceEdgeEvent("message", replace(item), added))
            for call in delta.get("tool_calls") or []:
                if not isinstance(call, dict):
                    continue
                tool_index = int(call.get("index", 0) or 0)
                item_id = f"function_call:{choice_index}:{tool_index}"
                item = self._item(item_id, "function_call", tool_index)
                if call.get("id"):
                    item.call_id = str(call["id"])
                function = call.get("function") or {}
                if function.get("name"):
                    item.name = str(function["name"])
                argument_fragment = str(function.get("arguments") or "")
                item.arguments += argument_fragment
                events.append(
                    VoiceEdgeEvent("function_call", replace(item), argument_fragment)
                )
        return events

    def _chunk(self, delta: dict, *, finish_reason: str | None = None) -> dict:
        if not self.role_sent and delta:
            delta = {"role": "assistant", **delta}
            self.role_sent = True
        return {
            "id": self.completion_id,
            "object": "chat.completion.chunk",
            "created": self.created,
            "model": self.model,
            "choices": [{"index": 0, "delta": delta, "finish_reason": finish_reason}],
        }

    def serialize(self, event: VoiceEdgeEvent) -> dict | None:
        if event.kind == "reasoning":
            return self._chunk({"reasoning_content": event.delta})
        if event.kind == "message":
            return self._chunk({"content": event.delta})
        if event.kind == "function_call" and event.item is not None:
            function: dict[str, str] = {}
            # Stable snapshots keep name/call id available; only emit them once.
            name_marker = f"name-sent:{event.item.id}"
            id_marker = f"id-sent:{event.item.id}"
            if not hasattr(self, "_sent_markers"):
                self._sent_markers: set[str] = set()
            call: dict[str, Any] = {"index": event.item.index, "type": "function"}
            if id_marker not in self._sent_markers and event.item.call_id:
                call["id"] = event.item.call_id
                self._sent_markers.add(id_marker)
            if name_marker not in self._sent_markers and event.item.name:
                function["name"] = event.item.name
                self._sent_markers.add(name_marker)
            if event.delta:
                function["arguments"] = event.delta
            if function:
                call["function"] = function
            return self._chunk({"tool_calls": [call]})
        if event.kind == "metadata" and isinstance(event.payload, dict):
            return {
                "id": self.completion_id,
                "object": "chat.completion.chunk",
                "created": self.created,
                "model": self.model,
                "choices": [],
                **event.payload,
            }
        return None

    def finalize(self) -> dict:
        reason = self.finish_reason
        if reason is None:
            reason = (
                "tool_calls"
                if any(
                    item.type == "function_call" for item in self.items_by_id.values()
                )
                else "stop"
            )
        return self._chunk({}, finish_reason=reason)


class _OpenRouterSSEDecoder:
    """SSE frame decoder; comments are discarded and [DONE] is terminal."""

    def __init__(self):
        self.buffer = bytearray()
        self.done = False

    def feed(self, chunk: bytes) -> list[dict | None]:
        if self.done:
            return []
        self.buffer.extend(chunk)
        output: list[dict | None] = []
        while True:
            raw_buffer = bytes(self.buffer)
            lf_at = raw_buffer.find(b"\n\n")
            crlf_at = raw_buffer.find(b"\r\n\r\n")
            if crlf_at >= 0 and (lf_at < 0 or crlf_at < lf_at):
                frame_end, delimiter_size = crlf_at, 4
            elif lf_at >= 0:
                frame_end, delimiter_size = lf_at, 2
            else:
                break
            frame = raw_buffer[:frame_end].replace(b"\r\n", b"\n")
            del self.buffer[: frame_end + delimiter_size]
            data_lines = [
                line[5:].lstrip()
                for line in frame.split(b"\n")
                if line.startswith(b"data:")
            ]
            if not data_lines:
                continue
            raw = b"\n".join(data_lines)
            if raw == b"[DONE]":
                self.done = True
                output.append(None)
                self.buffer.clear()
                break
            try:
                payload = json.loads(raw)
            except Exception:
                continue
            if isinstance(payload, dict):
                output.append(payload)
        return output


class OpenRouterHTTPClient:
    """Owns transport, key policy and structured chat stream transformation."""

    RETRYABLE = frozenset({408, 425, 429, 500, 502, 503, 504})

    def __init__(self, config: OpenRouterConfig):
        self.config = config
        self.keys = OpenRouterKeyManager(config)

    def headers(self, state: OpenRouterKeyState, *, stream: bool) -> dict[str, str]:
        headers = {
            "Authorization": f"Bearer {state.secret}",
            "Content-Type": "application/json",
            "Accept": "text/event-stream" if stream else "application/json",
            "X-Title": self.config.app_name,
        }
        if self.config.http_referer:
            headers["HTTP-Referer"] = self.config.http_referer
        return headers

    async def _open(self, path: str, payload: dict, stream: bool):
        excluded: set[str] = set()
        attempts = max(1, self.config.max_attempts)
        last_error = "OpenRouter request failed"
        # Preserve the most recent REAL upstream error (HTTP status + body) so it
        # can be shown to the client even when the loop later ends on key
        # exhaustion/cooldown (OpenRouterNoKeyError). Otherwise that generic
        # "No OpenRouter API key is available; retry in Ns" message overwrites
        # OpenRouter's own explanation (e.g. the 429 body that says WHY: free-tier
        # cap, rate limit, no credits, ...).
        last_upstream_status: int | None = None
        last_upstream_body: bytes = b""
        retry_after_seconds = 0.0
        for attempt in range(attempts):
            if len(excluded) >= len(self.config.api_keys):
                excluded.clear()
            try:
                state = await self.keys.acquire(excluded)
            except OpenRouterNoKeyError as exc:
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
            session = aiohttp.ClientSession(timeout=timeout)
            response: aiohttp.ClientResponse | None = None
            try:
                try:
                    response = await session.post(
                        self.config.base_url.rstrip("/") + path,
                        json=payload,
                        headers=self.headers(state, stream=stream),
                    )
                except (aiohttp.ClientError, asyncio.TimeoutError) as exc:
                    await _close_aiohttp_session_shielded(session)
                    await self.keys.release(state, success=False)
                    last_error = str(exc) or exc.__class__.__name__
                    continue
                if response.status == 429:
                    raw = await response.read()
                    last_error = raw.decode(errors="replace")
                    last_upstream_status = 429
                    last_upstream_body = raw
                    response.release()
                    await _close_aiohttp_session_shielded(session)
                    await self.keys.penalize(state)
                    await self.keys.release(state, success=False)
                    if self.config.global_rate_delay:
                        await asyncio.sleep(self.config.global_rate_delay)
                    continue
                if response.status >= 400:
                    raw = await response.read()
                    status = response.status
                    last_upstream_status = status
                    last_upstream_body = raw
                    response.release()
                    await _close_aiohttp_session_shielded(session)
                    await self.keys.release(state, success=False)
                    if status in self.RETRYABLE and attempt + 1 < attempts:
                        last_error = raw.decode(errors="replace")
                        await asyncio.sleep(
                            self.config.retry_base_seconds * (2**attempt)
                        )
                        continue
                    return None, None, None, _openrouter_error_response(status, raw)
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
        # Loop exhausted (every key retried/cooling) or no key was available.
        # Prefer surfacing OpenRouter's OWN last error (real status + body) so the
        # client sees why — annotated with the cooldown hint when the pool is in
        # cooldown. Fall back to the generic 503 only when no upstream response
        # was ever seen (e.g. all keys were already cooling before the first try).
        if last_upstream_status is not None:
            return (
                None,
                None,
                None,
                _openrouter_error_response(
                    last_upstream_status,
                    last_upstream_body,
                    retry_after_seconds=retry_after_seconds,
                ),
            )
        return (
            None,
            None,
            None,
            JSONResponse(
                {"error": {"message": last_error, "type": "openrouter_upstream_error"}},
                status_code=503,
            ),
        )

    async def complete(self, path: str, payload: dict) -> Response:
        session, response, state, error = await self._open(path, payload, False)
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
        self, payload: dict, public_model: str
    ) -> AsyncGenerator[str, None]:
        session, response, state, error = await self._open(
            "/chat/completions", payload, True
        )
        if error is not None:
            body = getattr(error, "body", b"")
            message = _openrouter_error_message(body)
            yield _chat_sse_data(
                {
                    "error": {
                        "message": message,
                        "type": "openrouter_stream_error",
                        "code": getattr(error, "status_code", None),
                    }
                }
            )
            yield _SSE_DONE_FRAME
            return
        assert session is not None and response is not None and state is not None
        assembler = OpenRouterItemAssembler(
            f"chatcmpl-or-{uuid.uuid4().hex}", int(time.time()), public_model
        )
        decoder = _OpenRouterSSEDecoder()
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
                    events = assembler.push(payload_chunk)
                    for event in events:
                        if event.kind == "error":
                            message = (
                                event.payload.get("message")
                                if isinstance(event.payload, dict)
                                else str(event.payload)
                            )
                            yield _chat_sse_data(
                                {
                                    "id": assembler.completion_id,
                                    "object": "chat.completion.chunk",
                                    "created": assembler.created,
                                    "model": public_model,
                                    "choices": [
                                        {
                                            "index": 0,
                                            "delta": {},
                                            "finish_reason": "error",
                                        }
                                    ],
                                    "error": {
                                        "message": message or "OpenRouter stream error",
                                        "type": "openrouter_stream_error",
                                    },
                                }
                            )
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
            yield _chat_sse_data(
                {
                    "id": assembler.completion_id,
                    "object": "chat.completion.chunk",
                    "created": assembler.created,
                    "model": public_model,
                    "choices": [{"index": 0, "delta": {}, "finish_reason": "error"}],
                    "error": {
                        "message": str(exc) or exc.__class__.__name__,
                        "type": "openrouter_stream_error",
                    },
                }
            )
            yield _SSE_DONE_FRAME
        finally:
            response.release()
            await session.close()
            await self.keys.release(state, success=clean)

    async def passthrough_stream(
        self, path: str, payload: dict
    ) -> AsyncGenerator[bytes, None]:
        session, response, state, error = await self._open(path, payload, True)
        if error is not None:
            yield getattr(error, "body", b"")
            return
        assert session is not None and response is not None and state is not None
        clean = False
        try:
            async for chunk in response.content.iter_any():
                if chunk:
                    yield chunk
            clean = True
        finally:
            response.release()
            await session.close()
            await self.keys.release(state, success=clean)


def _openrouter_request_payload(
    body: dict, messages: list | None, stream: bool
) -> dict:
    payload = {
        key: value
        for key, value in body.items()
        if key not in {"conversation_id", "new_conversation", "source"}
    }
    payload["model"] = _openrouter_upstream_model(str(body.get("model", "")))
    if messages is not None:
        payload["messages"] = messages
    payload["stream"] = stream
    effort = safe_normalize_reasoning_effort(body.get("reasoning_effort"))
    payload.pop("reasoning_effort", None)
    if effort is not None:
        mapped_effort = (
            "none"
            if effort in DISABLED_REASONING_EFFORTS
            else ("xhigh" if effort == "max" else effort)
        )
        existing_reasoning = payload.get("reasoning")
        payload["reasoning"] = (
            {**existing_reasoning, "effort": mapped_effort}
            if isinstance(existing_reasoning, dict)
            else {"effort": mapped_effort}
        )
    return payload


def _openrouter_message_from_error_obj(error: dict) -> str:
    """Best human-readable message from an OpenRouter `error` object.

    OpenRouter frequently returns a terse top-level message like
    "Provider returned error" while the ACTUAL cause (rate limit, no credits,
    the upstream provider's own text) is nested in `error.metadata` — commonly
    `metadata.raw` (a string or JSON) plus `metadata.provider_name`. Surface
    those so the client sees why, not just "Provider returned error".
    """
    base = str(error.get("message") or "").strip()
    details: list[str] = []
    metadata = error.get("metadata")
    if isinstance(metadata, dict):
        provider = metadata.get("provider_name") or metadata.get("provider")
        raw = metadata.get("raw")
        raw_text = ""
        if isinstance(raw, (dict, list)):
            # The provider's raw error is sometimes itself a JSON object with a
            # nested message.
            if isinstance(raw, dict):
                nested = raw.get("error")
                if isinstance(nested, dict) and nested.get("message"):
                    raw_text = str(nested["message"])
                elif raw.get("message"):
                    raw_text = str(raw["message"])
            if not raw_text:
                try:
                    raw_text = json.dumps(raw, ensure_ascii=False)
                except Exception:
                    raw_text = str(raw)
        elif raw is not None:
            raw_text = str(raw).strip()
        if provider:
            details.append(f"provider={provider}")
        if raw_text and raw_text not in base:
            details.append(raw_text)
    code = error.get("code")
    if code is not None and str(code) not in base:
        details.append(f"code={code}")
    if base and details:
        return f"{base}: " + "; ".join(details)
    if details:
        return "; ".join(details)
    return base


def _openrouter_error_message(body: bytes) -> str:
    """Human-readable message from an OpenRouter error body.

    The body is usually OpenRouter's JSON ({"error": {"message": ...,
    "metadata": {...}}}); return the enriched message (including nested
    metadata detail) when present, else the decoded text, so the streamed
    error the client sees is OpenRouter's real explanation rather than a raw
    JSON blob or a generic placeholder.
    """
    if not body:
        return "OpenRouter stream failed"
    try:
        parsed = json.loads(body)
    except Exception:
        return body.decode(errors="replace") or "OpenRouter stream failed"
    if isinstance(parsed, dict):
        error = parsed.get("error")
        if isinstance(error, dict):
            message = _openrouter_message_from_error_obj(error)
            if message:
                return message
        if isinstance(error, str) and error:
            return error
        if parsed.get("message"):
            return str(parsed["message"])
    return body.decode(errors="replace") or "OpenRouter stream failed"


def _openrouter_error_response(
    status: int, raw: bytes, retry_after_seconds: float = 0.0
) -> JSONResponse:
    try:
        payload = json.loads(raw)
    except Exception:
        payload = {
            "error": {
                "message": raw.decode(errors="replace") or "OpenRouter error",
                "type": "openrouter_upstream_error",
            }
        }
    # Enrich the terse top-level message with nested metadata detail (provider,
    # raw provider error, code) so the client sees WHY, not just "Provider
    # returned error". When the pool is cooling down, also append the retry hint
    # (instead of replacing OpenRouter's own message with the generic no-key one).
    if isinstance(payload, dict):
        error = payload.get("error")
        if isinstance(error, dict):
            enriched = _openrouter_message_from_error_obj(error)
            if enriched:
                error["message"] = enriched
            if (
                retry_after_seconds
                and "retry in" not in str(error.get("message", "")).lower()
            ):
                error["message"] = (
                    f"{error.get('message') or 'OpenRouter error'} "
                    f"(all API keys are cooling down; "
                    f"retry in {retry_after_seconds:.0f}s)"
                )
    headers = (
        {"Retry-After": str(int(retry_after_seconds))} if retry_after_seconds else None
    )
    return JSONResponse(payload, status_code=status, headers=headers)


_OPENROUTER_CLIENT_CACHE: dict[tuple, OpenRouterHTTPClient] = {}

_OPENROUTER_CLIENT_CACHE_LOCK = threading.Lock()


def _openrouter_shared_client(config: OpenRouterConfig) -> OpenRouterHTTPClient:
    """Return the shared client for this key set.

    A client owns the key manager, so it has to outlive a single request:
    round-robin rotation and 429 cooldowns only persist when the next request
    reaches the same manager, otherwise every request restarts at the first key
    and a cooling key can never be skipped. Only the active key set is kept, so
    a changed environment replaces the cached client instead of accumulating one
    per configuration. The running loop is part of the key because the key
    manager holds an asyncio lock.
    """
    try:
        loop: Any = asyncio.get_running_loop()
    except RuntimeError:
        loop = None
    cache_key = (config.api_keys, config.base_url, loop)
    with _OPENROUTER_CLIENT_CACHE_LOCK:
        client = _OPENROUTER_CLIENT_CACHE.get(cache_key)
        if client is None:
            client = OpenRouterHTTPClient(config)
            _OPENROUTER_CLIENT_CACHE.clear()
            _OPENROUTER_CLIENT_CACHE[cache_key] = client
        return client


async def _direct_openrouter_chat_response(
    body: dict, messages: list, stream_mode: bool
):
    config = OpenRouterConfig.load()
    if not config.api_keys:
        return JSONResponse(
            {
                "error": {
                    "message": "VE_OPENROUTER_API_KEYS is not configured",
                    "type": "openrouter_config_error",
                }
            },
            status_code=503,
        )
    client = _openrouter_shared_client(config)
    payload = _openrouter_request_payload(body, messages, stream_mode)
    public_model = str(
        body.get("model") or f"{OPENROUTER_MODEL_PREFIX}{config.default_model}"
    )
    if not stream_mode:
        return await client.complete("/chat/completions", payload)
    return StreamingResponse(
        client.chat_stream(payload, public_model),
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache",
            "Connection": "keep-alive",
            "X-Accel-Buffering": "no",
        },
    )


async def _direct_openrouter_text_completion(body: dict, stream_mode: bool):
    config = OpenRouterConfig.load()
    if not config.api_keys:
        return JSONResponse(
            {
                "error": {
                    "message": "VE_OPENROUTER_API_KEYS is not configured",
                    "type": "openrouter_config_error",
                }
            },
            status_code=503,
        )
    client = _openrouter_shared_client(config)
    payload = _openrouter_request_payload(body, None, stream_mode)
    if not stream_mode:
        return await client.complete("/completions", payload)
    return StreamingResponse(
        client.passthrough_stream("/completions", payload),
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache",
            "Connection": "keep-alive",
            "X-Accel-Buffering": "no",
        },
    )

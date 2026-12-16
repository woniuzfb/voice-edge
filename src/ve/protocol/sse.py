from __future__ import annotations

from collections.abc import Mapping
from typing import (
    Any,
    Optional,
)
from starlette.responses import JSONResponse, StreamingResponse
import json

from ve.core.config import (
    _http_log,
    _llm_log,
)
from ve.core.http_utils import _aclose_async_gen_shielded

_SSE_DONE_FRAME = "data: [DONE]\n\n"

VALID_REASONING_EFFORTS: tuple[str, ...] = (
    "off",
    "none",
    "minimal",
    "low",
    "medium",
    "high",
    "xhigh",
    "max",
)

DISABLED_REASONING_EFFORTS: frozenset[str] = frozenset({"off", "none"})


def _normalize_max_tokens(
    value,
    *,
    default: int,
) -> int:
    """
    Validate max_tokens without imposing a server-side cap.

    The caller-provided positive value is passed through unchanged.
    """
    if value is None:
        return default

    try:
        result = int(value)
    except (TypeError, ValueError) as exc:
        raise ValueError("max_tokens must be a positive integer") from exc

    if result <= 0:
        raise ValueError("max_tokens must be greater than 0")

    return result


def apply_parallel_tool_call_policy(
    tool_calls: list, parallel_tool_calls: bool
) -> list:
    if not tool_calls:
        return tool_calls

    if parallel_tool_calls:
        return tool_calls

    if len(tool_calls) > 1:
        _llm_log.warning(
            "Model emitted %d tool calls while parallel_tool_calls=false; keeping only the first",
            len(tool_calls),
        )

    return tool_calls[:1]


def parse_optional_bool(
    value,
    *,
    default: bool,
    field_name: str,
) -> bool:
    if value is None:
        return default

    if isinstance(value, bool):
        return value

    if value in (1, "1", "true", "True", "TRUE"):
        return True

    if value in (0, "0", "false", "False", "FALSE"):
        return False

    raise ValueError(f"{field_name} must be a boolean")


def parse_optional_reasoning_effort(
    value: object,
    *,
    field_name: str = "reasoning_effort",
) -> str | None:
    if value is None:
        return None

    if not isinstance(value, str):
        raise ValueError(f"{field_name} must be a string")

    cleaned = value.strip().lower()
    if not cleaned:
        return None

    if cleaned not in VALID_REASONING_EFFORTS:
        allowed = ", ".join(VALID_REASONING_EFFORTS)
        raise ValueError(f"{field_name} must be one of: {allowed}")

    return cleaned


def safe_normalize_reasoning_effort(value: object) -> str | None:
    if not isinstance(value, str):
        return None

    cleaned = value.strip().lower()
    if cleaned in VALID_REASONING_EFFORTS:
        return cleaned

    return None


def resolve_thinking_enabled_from_body(
    body: Mapping[str, object],
    *,
    default: bool = False,
) -> bool:
    if not isinstance(body, Mapping):
        return default

    effort = safe_normalize_reasoning_effort(body.get("reasoning_effort"))
    if effort is not None:
        return effort not in DISABLED_REASONING_EFFORTS

    raw_enable = body.get("enable_thinking")
    if raw_enable is not None:
        try:
            return parse_optional_bool(
                raw_enable,
                default=default,
                field_name="enable_thinking",
            )
        except ValueError:
            pass

    thinking = body.get("thinking")
    if isinstance(thinking, Mapping):
        raw_type = thinking.get("type")
        if isinstance(raw_type, str):
            normalized_type = raw_type.strip().lower()
            if normalized_type == "disabled":
                return False
            if normalized_type == "enabled":
                return True

    return default


def map_reasoning_effort_to_gemini_level(effort: str | None) -> str | None:
    normalized = safe_normalize_reasoning_effort(effort)
    if normalized is None:
        return None
    if normalized in ("off", "none", "minimal"):
        return "MINIMAL"
    if normalized == "low":
        return "LOW"
    if normalized == "medium":
        return "MEDIUM"
    if normalized in ("high", "xhigh", "max"):
        return "HIGH"
    return None


def parse_bool_field(
    body: dict,
    field_name: str,
    *,
    default: bool,
):
    """Parse an OpenAI-compatible optional boolean request field.

    This intentionally does not use bool(value): bool("false") is True.
    Returns (value, error_response), so endpoint code stays explicit.
    """
    try:
        return (
            parse_optional_bool(
                body.get(field_name),
                default=default,
                field_name=field_name,
            ),
            None,
        )
    except ValueError as exc:
        return (
            default,
            JSONResponse(
                {"error": str(exc)},
                status_code=400,
            ),
        )


def _chat_sse_data(
    payload: dict,
) -> str:
    encoded = json.dumps(
        payload,
        ensure_ascii=False,
    )

    _http_log.debug(
        "[CHAT SSE OUT] %s",
        encoded,
    )

    return "data: " + encoded + "\n\n"


def _make_chat_content_chunk(
    *,
    prompt_id: str,
    created: int,
    model_name: str,
    text: str,
    include_role: bool = False,
) -> str:
    delta = {}

    if include_role:
        delta["role"] = "assistant"

    if text:
        delta["content"] = text

    payload = {
        "id": prompt_id,
        "object": "chat.completion.chunk",
        "created": created,
        "model": model_name,
        "choices": [
            {
                "index": 0,
                "delta": delta,
                "finish_reason": None,
            }
        ],
    }

    return _chat_sse_data(payload)


def _make_chat_reasoning_chunk(
    *,
    prompt_id: str,
    created: int,
    model_name: str,
    text: str,
    include_role: bool = False,
) -> str:
    delta = {}

    if include_role:
        delta["role"] = "assistant"

    if text:
        delta["reasoning_content"] = text

    payload = {
        "id": prompt_id,
        "object": "chat.completion.chunk",
        "created": created,
        "model": model_name,
        "choices": [
            {
                "index": 0,
                "delta": delta,
                "finish_reason": None,
            }
        ],
    }

    return _chat_sse_data(payload)


def _make_chat_tool_chunk(
    *,
    prompt_id: str,
    created: int,
    model_name: str,
    call_index: int,
    call_id: Optional[str] = None,
    function_name: Optional[str] = None,
    arguments_delta: Optional[str] = None,
    include_role: bool = False,
) -> str:
    delta = {}

    if include_role:
        delta["role"] = "assistant"

    function_delta = {}

    if function_name is not None:
        function_delta["name"] = function_name

    if arguments_delta is not None:
        function_delta["arguments"] = arguments_delta

    tool_call_delta = {
        "index": call_index,
        "function": function_delta,
    }

    if call_id is not None:
        tool_call_delta["id"] = call_id

    if function_name is not None:
        tool_call_delta["type"] = "function"

    delta["tool_calls"] = [tool_call_delta]

    payload = {
        "id": prompt_id,
        "object": "chat.completion.chunk",
        "created": created,
        "model": model_name,
        "choices": [
            {
                "index": 0,
                "delta": delta,
                "finish_reason": None,
            }
        ],
    }

    return _chat_sse_data(payload)


def _make_chat_finish_chunk(
    *,
    prompt_id: str,
    created: int,
    model_name: str,
    finish_reason: str,
) -> str:
    payload = {
        "id": prompt_id,
        "object": "chat.completion.chunk",
        "created": created,
        "model": model_name,
        "choices": [
            {
                "index": 0,
                "delta": {},
                "finish_reason": finish_reason,
            }
        ],
    }

    return _chat_sse_data(payload)


def _resolve_chat_completion_max_tokens(body: dict, *, default: int = 500) -> int:
    """Resolve Chat Completions output budget with OpenAI-compatible precedence.

    ``max_completion_tokens`` is the current Chat Completions parameter.
    ``max_tokens`` remains supported as a legacy compatibility alias.
    Responses API's ``max_output_tokens`` is intentionally not accepted here.
    """
    requested = body.get("max_completion_tokens")
    if requested is None:
        requested = body.get("max_tokens")
    return _normalize_max_tokens(requested, default=default)


class _ClosingStreamingResponse(StreamingResponse):
    """StreamingResponse that deterministically closes its async iterator on disconnect/cancel."""

    async def stream_response(self, send: Any) -> None:
        try:
            await super().stream_response(send)
        finally:
            await _aclose_async_gen_shielded(self.body_iterator)

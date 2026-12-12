from __future__ import annotations

from typing import (
    Optional,
)
import json

from ve.core.config import (
    FIM_PROFILES,
    MODEL_FIM_PROFILE,
    VE_LLM_LOG_DEBUG,
    VE_LLM_LOG_DEBUG_MAX_CHARS,
    _llm_log,
)


def get_fim_profile_for_model(model_name: Optional[str]) -> dict:
    model_name = str(model_name or "").strip()

    profile_name = MODEL_FIM_PROFILE.get(model_name)

    if not profile_name:
        # fallback: 根据模型名猜
        lower = model_name.lower()

        if "qwen" in lower or "coder" in lower:
            profile_name = "qwen"
        else:
            profile_name = "continue"

    return FIM_PROFILES.get(profile_name, FIM_PROFILES["continue"])


def canonicalize_fim_special_tokens(
    text: str, fim_profile: Optional[dict] = None
) -> str:
    if text is None:
        return ""

    text = str(text)

    profile = fim_profile or FIM_PROFILES["qwen"]

    if not profile.get("canonicalize_continue", False):
        return text

    replacements = {
        "<fim_prefix>": profile["prefix"],
        "<fim_suffix>": profile["suffix"],
        "<fim_middle>": profile["middle"],
        "<fim_pad>": profile.get("pad", ""),
        "<file_sep>": profile.get("file_sep", ""),
    }

    for old, new in replacements.items():
        if new:
            text = text.replace(old, new)

    return text


def extract_fim_from_prompt(prompt: str, fim_profile: Optional[dict] = None):
    """
    Detect and extract FIM prompt.

    Supports:
    - Continue style:
      <fim_prefix>prefix<fim_suffix>suffix<fim_middle>

    - Qwen style:
      <|fim_prefix|>prefix<|fim_suffix|>suffix<|fim_middle|>

    Returns:
        (is_fim, prefix, suffix)
    """
    if not prompt:
        return False, "", ""

    profile = fim_profile or FIM_PROFILES["qwen"]

    prompt = canonicalize_fim_special_tokens(prompt, profile)

    p_tok = profile["prefix"]
    s_tok = profile["suffix"]
    m_tok = profile["middle"]

    if not p_tok or not s_tok or not m_tok:
        return False, prompt, ""

    p_idx = prompt.find(p_tok)
    s_idx = prompt.find(s_tok)
    m_idx = prompt.find(m_tok)

    if p_idx == -1 or s_idx == -1 or m_idx == -1:
        return False, prompt, ""

    if not (p_idx < s_idx < m_idx):
        return False, prompt, ""

    prefix = prompt[p_idx + len(p_tok) : s_idx]
    suffix = prompt[s_idx + len(s_tok) : m_idx]

    return True, prefix, suffix


def build_completion_prompt(
    prompt: str,
    suffix: Optional[str] = None,
    fim_profile: Optional[dict] = None,
) -> str:
    """Build a completion prompt using the selected FIM token profile."""
    prompt = "" if prompt is None else str(prompt)
    profile = fim_profile or FIM_PROFILES["qwen"]

    p_tok = profile["prefix"]
    s_tok = profile["suffix"]
    m_tok = profile["middle"]

    if suffix is not None and p_tok and s_tok and m_tok:
        suffix = "" if suffix is None else str(suffix)
        return f"{p_tok}{prompt}{s_tok}{suffix}{m_tok}"

    is_fim, prefix, extracted_suffix = extract_fim_from_prompt(prompt, profile)

    if is_fim and p_tok and s_tok and m_tok:
        return f"{p_tok}{prefix}{s_tok}{extracted_suffix}{m_tok}"

    return canonicalize_fim_special_tokens(prompt, profile)


def convert_legacy_functions(body: dict) -> dict:
    if body.get("tools"):
        return body

    functions = body.get("functions")
    if isinstance(functions, list) and functions:
        body = dict(body)
        body["tools"] = [
            {"type": "function", "function": fn}
            for fn in functions
            if isinstance(fn, dict)
        ]

        fc = body.get("function_call")
        if fc == "none":
            body["tool_choice"] = "none"
        elif fc in (None, "auto"):
            body["tool_choice"] = "auto"
        elif isinstance(fc, dict) and fc.get("name"):
            body["tool_choice"] = {
                "type": "function",
                "function": {"name": fc["name"]},
            }

    return body


def prepare_response_format_messages(messages, response_format):
    if not response_format:
        return messages, None

    rtype = response_format.get("type")

    if rtype == "json_object":
        instruction = (
            "You must respond with a valid JSON object only. "
            "Do not include markdown, code fences, or explanations."
        )
    elif rtype == "json_schema":
        schema = response_format.get("json_schema", {}).get("schema")
        instruction = (
            "You must respond with valid JSON that matches this JSON Schema. "
            "Do not include markdown, code fences, or explanations.\n"
            f"JSON Schema: {json.dumps(schema, ensure_ascii=False)}"
        )
    else:
        return messages, f"Unsupported response_format type: {rtype}"

    return [{"role": "system", "content": instruction}, *list(messages)], None


def _dbg_trunc(value, max_chars: int | None = None) -> str:
    max_chars = max_chars or VE_LLM_LOG_DEBUG_MAX_CHARS

    try:
        if value is None:
            return "None"

        if not isinstance(value, str):
            value = json.dumps(value, ensure_ascii=False, default=str)

        value = value.replace("\r", "\\r").replace("\n", "\\n")

        if len(value) > max_chars:
            return value[:max_chars] + f"... <truncated {len(value) - max_chars} chars>"

        return value

    except Exception:
        return repr(value)


def _debug_completion_log(label: str, **kwargs):
    if not VE_LLM_LOG_DEBUG:
        return

    parts = []
    for k, v in kwargs.items():
        parts.append(f"{k}={_dbg_trunc(v)}")

    _llm_log.info("[COMPLETIONS DEBUG] %s | %s", label, " | ".join(parts))

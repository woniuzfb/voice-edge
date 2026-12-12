from __future__ import annotations

from typing import (
    Optional,
)
import atexit
import json

import ve.core.config as _m_ve_core_config
from ve.core.config import (
    CURRENT_APPLE_SPEECH_PROCESS_LOCK,
    SERVER_SHUTTING_DOWN,
    _llm_log,
)
from ve.core.ports import register_port_hook
from ve.speech.hud import hud


def _local_model_residency_snapshot() -> dict:
    """Return local MLX model object identities without loading or releasing anything."""
    return {
        "mlx_lm_model": id(mlx_llm_model) if mlx_llm_model is not None else None,
        "mlx_lm_tokenizer": id(mlx_llm_tokenizer)
        if mlx_llm_tokenizer is not None
        else None,
        "mlx_lm_model_id": _m_ve_core_config.LLM_CURRENT_MODEL_ID,
        "mlx_vlm_model": id(_m_ve_core_config.mlx_vlm_model)
        if _m_ve_core_config.mlx_vlm_model is not None
        else None,
        "mlx_vlm_processor": id(_m_ve_core_config.mlx_vlm_processor)
        if _m_ve_core_config.mlx_vlm_processor is not None
        else None,
        "mlx_vlm_model_id": _m_ve_core_config.MLX_VLM_CURRENT_MODEL_ID,
    }


def _atexit_minimal_cleanup() -> None:
    """Non-blocking last resort only; normal shutdown owns the full cleanup transaction."""
    try:
        SERVER_SHUTTING_DOWN.set()
    except BaseException:
        pass
    try:
        with CURRENT_APPLE_SPEECH_PROCESS_LOCK:
            apple_proc = _m_ve_core_config.CURRENT_APPLE_SPEECH_PROCESS
        if apple_proc is not None and apple_proc.poll() is None:
            apple_proc.terminate()
    except BaseException:
        pass
    try:
        process = getattr(hud, "process", None)
        if process is not None and process.poll() is None:
            process.terminate()
    except BaseException:
        pass


def _register_process_cleanup() -> None:
    atexit.register(_atexit_minimal_cleanup)


def normalize_chat_messages_for_template(messages: list) -> list:
    """
    Normalize messages for strict local chat templates.

    - Merge all system/developer messages.
    - Keep non-system messages in order.
    - Preserve tool calls and tool outputs as explicit structured text.
    """
    if not messages:
        return []

    system_parts = []
    normal_messages = []
    tool_call_name_by_id = {}

    for msg in messages:
        if not isinstance(msg, dict):
            continue

        role = str(msg.get("role") or "").strip()
        content = msg.get("content", "")

        if content is None:
            content = ""

        if not role:
            continue

        if role == "assistant" and msg.get("tool_calls"):
            tool_calls = msg.get("tool_calls") or []

            for tool_call in tool_calls:
                if not isinstance(tool_call, dict):
                    continue

                call_id = str(tool_call.get("id") or "").strip()

                function = tool_call.get("function")

                if not isinstance(function, dict):
                    continue

                function_name = str(function.get("name") or "").strip()

                if call_id and function_name:
                    tool_call_name_by_id[call_id] = function_name

            tool_call_text = (
                "<assistant_tool_calls>\n"
                + json.dumps(
                    tool_calls,
                    ensure_ascii=False,
                    separators=(",", ":"),
                )
                + "\n</assistant_tool_calls>"
            )

            if content:
                if not isinstance(content, str):
                    try:
                        content = json.dumps(
                            content,
                            ensure_ascii=False,
                        )
                    except Exception:
                        content = str(content)

                content = f"{content}\n\n{tool_call_text}"
            else:
                content = tool_call_text

        elif role == "tool":
            tool_call_id = str(msg.get("tool_call_id") or "").strip()

            tool_name = str(
                msg.get("name") or tool_call_name_by_id.get(tool_call_id) or ""
            ).strip()

            if not isinstance(content, str):
                try:
                    content = json.dumps(
                        content,
                        ensure_ascii=False,
                        separators=(",", ":"),
                    )
                except Exception:
                    content = str(content)

            content = (
                "<tool_output>\n"
                f"name={json.dumps(tool_name, ensure_ascii=False)}\n"
                f"call_id={json.dumps(tool_call_id, ensure_ascii=False)}\n"
                f"{content}\n"
                "</tool_output>"
            )

        if not isinstance(content, str):
            try:
                content = json.dumps(
                    content,
                    ensure_ascii=False,
                )
            except Exception:
                content = str(content)

        content = content.strip()

        if role in ("system", "developer"):
            if content:
                system_parts.append(content)
            continue

        if role not in ("user", "assistant", "tool"):
            role = "user"

        normal_messages.append(
            {
                "role": role,
                "content": content,
            }
        )

    normalized = []

    if system_parts:
        normalized.append(
            {
                "role": "system",
                "content": "\n\n".join(system_parts).strip(),
            }
        )

    normalized.extend(normal_messages)

    return normalized


def _parse_tool_choice_mode(
    tool_choice,
    tool_names: list[str],
) -> tuple[str, Optional[str], Optional[str]]:
    """
    Normalize OpenAI-compatible tool_choice.

    Internal modes:
    - auto:
        Tools are optional. The model may answer normally.

    - disabled:
        Tool calls are disabled.

    - required:
        The model must call at least one supplied tool.

    - forced:
        The model must call one specified tool.

    Returns:
        mode, forced_tool_name, error
    """
    normalized_names = {str(name).strip() for name in tool_names if str(name).strip()}

    if not normalized_names:
        return "disabled", None, None

    if tool_choice is None or tool_choice == "auto":
        return "auto", None, None

    if tool_choice == "none":
        return "disabled", None, None

    if tool_choice == "required":
        return "required", None, None

    if isinstance(tool_choice, dict):
        if tool_choice.get("type") != "function":
            return (
                "disabled",
                None,
                "tool_choice.type must be 'function'",
            )

        function = tool_choice.get("function")

        if not isinstance(function, dict):
            return (
                "disabled",
                None,
                "tool_choice.function must be an object",
            )

        forced_name = str(function.get("name") or "").strip()

        if not forced_name:
            return (
                "disabled",
                None,
                "tool_choice.function.name must not be empty",
            )

        if forced_name not in normalized_names:
            return (
                "disabled",
                None,
                f"Unknown forced tool: {forced_name}",
            )

        return "forced", forced_name, None

    return (
        "disabled",
        None,
        ("tool_choice must be 'auto', 'required', 'none', or a function choice"),
    )


def _build_tool_instruction(
    mode: str,
    tool_spec: str,
    *,
    forced_tool_name: Optional[str] = None,
    parallel_tool_calls: bool = True,
) -> str:
    """
    Build a short tool instruction suitable for small local models.
    """
    if mode == "auto":
        behavior = (
            "The following tools are available capabilities only. "
            "Their presence does not mean that the user selected, invoked, "
            "or used any tool. "
            "Do not claim that the user used a tool unless the conversation "
            "contains an actual message with role='tool'. "
            "Use a tool only when it is necessary to complete the current request. "
            "If the request can be answered directly, answer normally without "
            "calling a tool. "
            "Greetings and ordinary questions do not require a tool. "
            "Never invent a tool. "
            "If you call a tool, output only the structured tool call. "
            "Otherwise, output only a normal assistant response."
        )

    elif mode == "required":
        behavior = (
            "You must call at least one supplied tool for this response. "
            "Begin immediately with <tool_call>. "
            "Do not output an ordinary assistant answer."
        )

    elif mode == "forced":
        behavior = (
            f"You must call the supplied tool named {forced_tool_name}. "
            "Begin immediately with <tool_call>. "
            "Do not call another tool and do not output ordinary prose."
        )

    else:
        return ""

    if parallel_tool_calls:
        count_instruction = "You may output one or more tool calls when needed."
    else:
        count_instruction = "Output at most one tool call."

    format_instruction = (
        "If calling a tool, begin the response immediately with "
        "<tool_call>. "
        "Do not output reasoning, analysis, or prose before the tool call. "
        "Use exactly this format: "
        '<tool_call>{"name":"function_name","arguments":{}}</tool_call>. '
        "Use only supplied tool names and valid JSON arguments. "
        "Do not write prose inside or after a tool call. "
        "If no tool is called, output only the normal assistant response."
    )

    return (
        f"{behavior}\n"
        f"{count_instruction}\n"
        f"{format_instruction}\n"
        "The definitions below describe optional functions that may be called. "
        "They are not user messages and they are not records of completed calls.\n"
        f"Tool definitions for optional future calls: {tool_spec}"
    )


def _merge_instruction_into_system(
    messages: list,
    instruction: str,
) -> list:
    """
    Merge an instruction into the leading system message.

    The returned list has at most one system message, always at index 0.
    """
    prepared = [
        dict(message) for message in (messages or []) if isinstance(message, dict)
    ]

    if not instruction:
        return prepared

    if prepared and prepared[0].get("role") == "system":
        existing = str(prepared[0].get("content") or "").strip()

        if existing:
            merged_content = f"{existing}\n\n{instruction}"
        else:
            merged_content = instruction

        prepared[0] = {
            **prepared[0],
            "content": merged_content,
        }

        return prepared

    return [
        {
            "role": "system",
            "content": instruction,
        },
        *prepared,
    ]


def prepare_tool_call_messages(
    messages: list,
    tools,
    tool_choice,
    parallel_tool_calls: bool = True,
) -> tuple[
    bool,
    str,
    Optional[str],
    list,
    list[str],
    Optional[str],
]:
    """
    Validate tool input and add a concise model-agnostic instruction.

    Internal tool-choice modes:
    - auto
    - disabled
    - required
    - forced

    Returns:
        tool_mode:
            True when model output may contain tool calls and therefore
            needs post-generation parsing.

        prepared_messages:
            Messages with the tool instruction merged into the leading
            system message.

        allowed_tool_names:
            Names allowed in generated tool calls.

        error:
            Validation error, or None.
    """
    original_messages = list(messages or [])

    # Neither tools nor tool_choice was supplied.
    if tools is None and tool_choice is None:
        return (
            False,
            "disabled",
            None,
            original_messages,
            [],
            None,
        )

    # Validate tools.
    if tools is None:
        tools = []

    if not isinstance(tools, list):
        return (
            False,
            "disabled",
            None,
            original_messages,
            [],
            "tools must be an array",
        )

    normalized_tools = []
    names = []

    for tool in tools:
        if not isinstance(tool, dict):
            return (
                False,
                "disabled",
                None,
                original_messages,
                [],
                "Each tool must be an object",
            )

        if tool.get("type") != "function":
            return (
                False,
                "disabled",
                None,
                original_messages,
                [],
                "Each tool must have type='function'",
            )

        function = tool.get("function")

        if not isinstance(function, dict):
            return (
                False,
                "disabled",
                None,
                original_messages,
                [],
                "Each tool.function must be an object",
            )

        name = str(function.get("name") or "").strip()

        if not name:
            return (
                False,
                "disabled",
                None,
                original_messages,
                [],
                "Each tool must have a non-empty function name",
            )

        if name in names:
            return (
                False,
                "disabled",
                None,
                original_messages,
                [],
                f"Duplicate tool name: {name}",
            )

        description = str(function.get("description") or "").strip()

        parameters = function.get("parameters")

        if not isinstance(parameters, dict):
            parameters = {
                "type": "object",
                "properties": {},
            }

        names.append(name)

        normalized_tools.append(
            {
                "type": "function",
                "function": {
                    "name": name,
                    "description": description,
                    "parameters": parameters,
                },
            }
        )

    mode, forced_tool_name, mode_error = _parse_tool_choice_mode(
        tool_choice,
        names,
    )

    if mode_error:
        return (
            False,
            "disabled",
            None,
            original_messages,
            [],
            mode_error,
        )

    # tool_choice="none", or no usable tools.
    if mode == "disabled":
        return (
            False,
            "disabled",
            None,
            original_messages,
            [],
            None,
        )

    if not normalized_tools:
        return (
            False,
            "disabled",
            None,
            original_messages,
            [],
            ("tools must be a non-empty array when tool calling is enabled"),
        )

    # In forced mode, expose only the forced tool to the model.
    # This reduces confusion for small local models.
    if mode == "forced":
        prompt_tools = [
            tool
            for tool in normalized_tools
            if tool["function"]["name"] == forced_tool_name
        ]
    else:
        prompt_tools = normalized_tools

    tool_spec = json.dumps(
        prompt_tools,
        ensure_ascii=False,
        separators=(",", ":"),
    )

    instruction = _build_tool_instruction(
        mode=mode,
        tool_spec=tool_spec,
        forced_tool_name=forced_tool_name,
        parallel_tool_calls=parallel_tool_calls,
    )

    prepared = _merge_instruction_into_system(
        original_messages,
        instruction,
    )

    _llm_log.info(
        "Prepared tool-call messages: mode=%s "
        "tool_choice=%r tool_count=%d forced_tool=%r",
        mode,
        tool_choice,
        len(normalized_tools),
        forced_tool_name,
    )

    return (
        True,
        mode,
        forced_tool_name,
        prepared,
        names,
        None,
    )


def _resolve_generated_tool_name(
    generated_name: str,
    allowed_names: list[str],
) -> Optional[str]:
    """
    Resolve exact or namespaced tool names.

    Examples:
        search_web
        functions.search_web
        default_api.search_web
        functions::search_web
    """
    generated_name = str(generated_name or "").strip()

    if not generated_name:
        return None

    if generated_name in allowed_names:
        return generated_name

    for separator in ("::", "."):
        if separator not in generated_name:
            continue

        bare_name = generated_name.rsplit(
            separator,
            1,
        )[-1].strip()

        if bare_name in allowed_names:
            return bare_name

    return None


mlx_llm_model = None

mlx_llm_tokenizer = None

register_port_hook(
    "local_llm_eos_token",
    lambda: getattr(mlx_llm_tokenizer, "eos_token", None),
)

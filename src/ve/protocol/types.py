from __future__ import annotations

from typing import (
    Iterable,
    Optional,
)
from dataclasses import dataclass


@dataclass(frozen=True)
class NormalizedTool:
    name: str
    description: str
    parameters: dict
    # Continue ships an optional natural-language example for some builtin
    # tools (systemMessageDescription: {prefix, exampleArgs}). When present the
    # tool renders as a ```tool``` example; otherwise as a ```tool_definition```.
    usage_prefix: str = ""
    usage_example_args: tuple = ()  # tuple[tuple[name, value], ...]

    def arg_types(self) -> dict:
        """{arg_name: json_type_string} for coercion / string-protection."""
        return {a.name: a.json_type for a in _schema_args(self.parameters)}


@dataclass(frozen=True)
class _SchemaArg:
    name: str
    json_type: str
    required: bool
    description: str


def _schema_args(parameters: dict) -> list[_SchemaArg]:
    props = parameters.get("properties") if isinstance(parameters, dict) else None
    required = (
        set(parameters.get("required") or []) if isinstance(parameters, dict) else set()
    )
    out: list[_SchemaArg] = []
    if isinstance(props, dict):
        for name, spec in props.items():
            spec = spec if isinstance(spec, dict) else {}
            out.append(
                _SchemaArg(
                    name=str(name),
                    json_type=str(spec.get("type") or "string"),
                    required=name in required,
                    description=str(spec.get("description") or "").strip(),
                )
            )
    return out


def _normalize_tool(tool: dict) -> Optional[NormalizedTool]:
    """Accept OpenAI wrapped ({"function": {...}}) or flat tool dicts.

    Also lifts Continue's `systemMessageDescription: {prefix, exampleArgs}` when
    present (its builtin tools carry curated examples).
    """
    if not isinstance(tool, dict):
        return None
    _fn = tool.get("function")
    fn: dict = _fn if isinstance(_fn, dict) else tool
    name = str(fn.get("name") or "").strip()
    if not name:
        return None
    smd = tool.get("systemMessageDescription") or fn.get("systemMessageDescription")
    usage_prefix = ""
    example_args: tuple = ()
    if isinstance(smd, dict):
        usage_prefix = str(smd.get("prefix") or "").strip()
        raw_args = smd.get("exampleArgs") or []
        if isinstance(raw_args, list):
            example_args = tuple(
                (str(a[0]), a[1])
                for a in raw_args
                if isinstance(a, (list, tuple)) and len(a) == 2
            )
    _params = fn.get("parameters")
    return NormalizedTool(
        name=name,
        description=str(fn.get("description") or "").strip(),
        parameters=_params if isinstance(_params, dict) else {},
        usage_prefix=usage_prefix,
        usage_example_args=example_args,
    )


def _normalize_tools(tools: Iterable[dict]) -> list[NormalizedTool]:
    out = []
    for t in tools or []:
        n = _normalize_tool(t)
        if n:
            out.append(n)
    return out


# ===========================================================================
# 3) CLIENT TURN  — normalized request (system / tools / current turn body)
# ===========================================================================
@dataclass(frozen=True)
class ToolResult:
    name: str
    call_id: str
    content: str

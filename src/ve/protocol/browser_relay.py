from __future__ import annotations
from ve.protocol.types import _normalize_tools
from ve.protocol.types import ToolResult

from typing import (
    Any,
    Callable,
    Optional,
    Sequence,
)
import base64
from dataclasses import dataclass, field
import json
import re
import uuid

import ve.protocol.client_extract as _m_ve_protocol_client_extract
import ve.protocol.types as _m_ve_protocol_types
from ve.core.config import (
    BROWSER_MODEL_METADATA,
    _app_log,
)
from ve.core.ports import get_port_hook
from ve.protocol.model_parser import _complete_missing_json_closers


# ###########################################################################
# BROWSER CLIENT RELAY
# Model-agnostic client-adaptation layer for the browser relay. Driven by
# BROWSER_MODEL_METADATA: relay_prompt / supports_tools / tool_format.
# Two seams per family:
#   #1 request : prepared = BROWSER_RELAY.prepare(model, body, messages,
#                              bypass=BrowserRelay.should_bypass(body))
#                send prepared.text as the single user turn.
#   #2 stream  : tp = prepared.new_transpiler(); feed model deltas via
#                tp.push(delta); at end tp.finish_tool_calls() -> tool_calls.
# Plain-text bypass callers (via injected bypass policy) bypass entirely: no prompt, no tools.
# ###########################################################################
# ===========================================================================
# 0) POLICY  — derived from BROWSER_MODEL_METADATA (single source of truth)
# ===========================================================================
@dataclass(frozen=True)
class RelayPolicy:
    """Per-model switches that drive the whole relay. Built from metadata."""

    relay_prompt: bool = False
    supports_tools: bool = False
    # --- TWO INDEPENDENT tool axes, both metadata-selectable per model ------
    # 1) tool_format: how a tool call's BODY is written AND parsed back:
    #      "codeblock" -> Continue's ```tool``` (TOOL_NAME/BEGIN_ARG/END_ARG)
    #      "json"      -> DeepSeek-style ```tool_json {"calls":[...]}```
    # 2) tool_auto_detect: in AUTO mode (tool_choice auto/None) how we decide,
    #    with near-zero latency, whether a reply is a tool call or plain chat:
    #      "fence"    -> stream until a ```tool / ```tool_json fence appears
    #                    (the tool block is the LAST thing; plain chat streams).
    #      "sentinel" -> the reply MUST begin with `tool_sentinel` to be a call;
    #                    classify the head (tool/pending/plain) and stream plain
    #                    immediately. Faithful to DeepSeek's _deepseek_auto_*.
    # In REQUIRED mode (tool_choice required/explicit) the whole reply is always
    # buffered and parsed as one tool block, regardless of tool_auto_detect.
    # A model can therefore mix strategies exactly like DeepSeek does today
    # (required=fence body, auto=sentinel) purely from metadata.
    tool_format: str = "codeblock"
    tool_auto_detect: str = "fence"
    tool_sentinel: str = "\u27e6TOOLCALL\u27e7"  # ⟦TOOLCALL⟧
    # NOTE: there is intentionally no "fallback message" policy. When a tool call
    # commits (fence/sentinel) but the body fails to parse, the relay preserves
    # the model's ORIGINAL prose and hands it to the client (see the transpilers'
    # flush_pending). Substituting a canned message is a product decision that
    # belongs to the client, not the relay.

    @classmethod
    def from_metadata(cls, model_id: str, registry: dict) -> "RelayPolicy":
        """Build the policy for `model_id` from its metadata entry.

        Missing keys default to the historical behavior: no prompt relay, no
        tools, codeblock body, fence-based auto detection.
        """
        meta = (registry or {}).get(model_id) or {}
        fmt = str(meta.get("tool_format") or "codeblock").strip().lower()
        if fmt not in ("codeblock", "json"):
            fmt = "codeblock"
        detect = str(meta.get("tool_auto_detect") or "fence").strip().lower()
        if detect not in ("fence", "sentinel"):
            detect = "fence"
        sentinel = str(meta.get("tool_sentinel") or "\u27e6TOOLCALL\u27e7")
        return cls(
            relay_prompt=bool(meta.get("relay_prompt", False)),
            supports_tools=bool(meta.get("supports_tools", False)),
            tool_format=fmt,
            tool_auto_detect=detect,
            tool_sentinel=sentinel,
        )


# ===========================================================================
# 1) CONTENT NORMALIZATION  (OpenAI str | content-parts -> flat text)
# ===========================================================================
def _content_to_text(content: Any) -> str:
    """Flatten OpenAI content (str | list[part]) into a single text string."""
    if isinstance(content, str):
        return content
    if isinstance(content, list):
        parts: list[str] = []
        for part in content:
            if isinstance(part, dict):
                t = str(part.get("type") or "").strip().lower()
                if t in ("text", "input_text", "output_text"):
                    parts.append(str(part.get("text") or ""))
            elif isinstance(part, str):
                parts.append(part)
        # Join multi-part content with newlines: the pre-unification per-family
        # extractors all used "\n".join, so "".join would glue adjacent text
        # parts together and silently drop the paragraph boundaries a client
        # encodes as separate parts.
        return "\n".join(parts)
    if content is None:
        return ""
    return str(content)


# --- unified client-format layer (ONE decision for ALL browser models) -----
# The Cline/Continue envelope (<task>…</task>, inline <file_content>,
# <environment_details>) is a CLIENT format, not a per-model concern. Detection
# and envelope-aware text extraction therefore live here, in the relay, and are
# applied uniformly to every browser family (m365 / deepseek / qwen / doubao)
# instead of being re-implemented (or forgotten) in each handler. This is what
# makes the relay "unified": one place decides client_kind and one place turns
# the raw IDE envelope into a clean prompt.
#
# Naming convention (职责三分):
#   * _client_  — logic shared by ALL OpenAI-style clients, including the inline
#                 <file_content> attachment format that BOTH Cline and Continue
#                 reuse (spans/collect/text_outside), latest-user-message helpers,
#                 kind detection, and the unified prompt extractor
#                 (_client_extract_prompt -> _client_prompt_from_message).
#   * _cline_   — the Cline-SPECIFIC response protocol only: the
#                 <attempt_completion>/<result> envelope, <task>/<environment_
#                 details>/task_progress control structure, and its detector
#                 (_cline_is_request). Continue never triggers these.
#   * _continue_ — Continue-SPECIFIC quirks only: the "Files attached by the
#                 user:" notice line Continue injects before attachments
#                 (_continue_strip_attachment_notice), deleted outright since
#                 m365 owns file context via ConversationId.
# The <file_content> parsers live physically further down, next to the m365
# conversation-identity code that shares their primitives (_client_user_text /
# _client_inline_file_spans); Python resolves names at call time so forward-
# referencing them from here is valid.
def _client_detect_kind(messages: list) -> str:
    """Return the client format: "cline" when the request carries the Cline
    response protocol (needs the attempt_completion envelope), else "plain".
    Continue is deliberately NOT classified as cline (it reuses <file_content>
    only for attachments)."""
    return (
        "cline"
        if _m_ve_protocol_client_extract._cline_is_request(messages)
        else "plain"
    )


def _client_count_attachments(messages: list) -> int:
    """Cheap attachment presence count for the latest user turn — inline
    <file_content> blocks (the shared client attachment format) plus OpenAI
    content-part file/image parts. Does NOT
    download URLs or read local files; it only detects that attachments WERE
    sent, so a family without an upload egress can log the gap instead of
    dropping them silently. The definitions it calls live in the m365 section
    and resolve at call time."""
    message = _m_ve_protocol_client_extract._client_latest_user_message(messages)
    if not message:
        return 0
    count = 0
    # Inline Cline <file_content> spans (path-bearing blocks).
    try:
        logical = "".join(
            _m_ve_protocol_client_extract._client_user_text_parts(message)
        )
        count += len(_m_ve_protocol_client_extract._client_inline_file_spans(logical))
    except Exception:
        pass
    # OpenAI content-part file/image attachments.
    content = message.get("content")
    if isinstance(content, list):
        file_kinds = {"file", "input_file"}
        image_kinds = {"image_url", "input_image", "imageurl", "image"}
        for part in content:
            if isinstance(part, dict):
                if (
                    str(part.get("type") or "").strip().lower()
                    in file_kinds | image_kinds
                ):
                    count += 1
    return count


def _browser_inline_files_as_text(messages: list) -> str:
    """Re-append inline Cline <file_content> attachments as prompt text for
    browser families WITHOUT an upload egress (qwen / doubao / deepseek).

    The unified relay parses and STRIPS inline <file_content> blocks from the
    prompt so the raw IDE envelope is never sent. m365 then UPLOADS those files
    to SharePoint — but qwen/doubao/deepseek have no upload transport, so the
    stripped file CONTENT would be silently lost (a Cline/Continue client that
    sends <file_content path="foo.py">code</file_content> would leave the model
    reasoning with no file). This returns the stripped files re-wrapped as
    standalone, parseable <file_content> blocks so the model still sees the file
    text, matching the pre-unification behavior where these families sent the
    XML-wrapped file inline. Empty string when there are no inline files (e.g.
    plain-text bypass callers)."""
    message = _m_ve_protocol_client_extract._client_latest_user_message(messages)
    if not message:
        return ""
    # Let collection errors PROPAGATE (oversize / unreadable local file), exactly
    # as m365 does via _client_collect_attachments. Swallowing them here would
    # silently DROP the file — the very data-loss class this fix prevents.
    files = _m_ve_protocol_client_extract._client_collect_inline_files(message)
    blocks: list[str] = []
    for item in files:
        # item["data"] is our own base64 of UTF-8 bytes; decode is total.
        body = base64.b64decode(item["data"]).decode("utf-8", "replace")
        blocks.append(f'<file_content path="{item["name"]}">\n{body}\n</file_content>')
    return "\n\n".join(blocks)


def _browser_append_inline_files(prompt: str, messages: list) -> str:
    """Append _browser_inline_files_as_text(messages) to prompt (no-egress
    families). Single call point so qwen/doubao/deepseek stay identical."""
    inline = _browser_inline_files_as_text(messages)
    if not inline:
        return prompt
    return f"{prompt}\n\n{inline}" if prompt else inline


def _browser_attachments_egress_stub(model: str, messages: list) -> None:
    """Warn about attachments a browser family still cannot forward. Inline
    Cline <file_content> blocks are now re-appended to the prompt as text by
    _browser_append_inline_files (their content is NOT lost), so this counts
    ONLY OpenAI content-part file/image attachments — the remaining kind
    qwen/doubao have no upload transport for. Handlers that DO upload
    (m365 → SharePoint, deepseek → its own path) never call this."""
    message = _m_ve_protocol_client_extract._client_latest_user_message(messages)
    content = message.get("content") if message else None
    if not isinstance(content, list):
        return
    file_kinds = {"file", "input_file"}
    image_kinds = {"image_url", "input_image", "imageurl", "image"}
    n = sum(
        1
        for part in content
        if isinstance(part, dict)
        and str(part.get("type") or "").strip().lower() in file_kinds | image_kinds
    )
    if n:
        _app_log.warning(
            "%s: %d content-part attachment(s) were not forwarded (no upload "
            "transport for this model yet); inline <file_content> text is "
            "preserved in the prompt.",
            model,
            n,
        )


def _xml_escape(text: str) -> str:
    return (
        str(text or "")
        .replace("&", "&amp;")
        .replace("<", "&lt;")
        .replace(">", "&gt;")
        .replace('"', "&quot;")
    )


# ===========================================================================
# 4) PROMPT COMPOSITION  (Continue-faithful wire format)
# ===========================================================================
# --- 4a. client system prompt -> XML --------------------------------------
def build_system_xml(system_text: str) -> str:
    text = (system_text or "").strip()
    if not text:
        return ""
    return f"<client_system_prompt>\n{text}\n</client_system_prompt>"


# only families that RELAY the client system prompt (relay_prompt=True
# — m365 today) carry the classic-Cline instruction that commands the model to
# answer inside <attempt_completion><result>…</result></attempt_completion>. The
# transport already adds that envelope, so we tell the model NOT to emit it;
# otherwise the reply is double-wrapped and the streaming path cannot retract an
# already-sent open tag. Appended (by compose_turn_text) ONLY when client_kind
# == "cline" and a system prompt was actually relayed.
_CLINE_NO_WRAP_INSTRUCTION = (
    "<transport_output_contract>\n"
    "Output ONLY the final answer text. Do NOT wrap your answer in "
    "<attempt_completion>, <result>, or any other tool/XML envelope tags — the "
    "client transport adds the required response envelope automatically. "
    "Emitting those tags yourself produces a broken, double-wrapped response.\n"
    "</transport_output_contract>"
)

# --- 4b. client tools -> <tool_use_instructions> --------------------------
# Text below is copied verbatim from Continue's
# core/tools/systemMessageTools/toolCodeblocks/index.ts so the browser model
# sees byte-identical instructions to what Continue itself would send.
_TOOL_INSTRUCTIONS_TAG = "<tool_use_instructions>"

_SYSTEM_MESSAGE_PREFIX = (
    "You have access to tools. To call a tool, you MUST respond with EXACTLY "
    "the tool code block format shown below.\n\n"
    "CRITICAL: Follow the exact syntax. Do not use XML tags, JSON objects, or "
    "any other format for tool calls."
)

_SYSTEM_MESSAGE_SUFFIX = (
    "RULES FOR TOOL USE:\n"
    "1. To call a tool, output a tool code block using EXACTLY the format shown above.\n"
    "2. Always start the code block on a new line.\n"
    "3. You can only call ONE tool at a time.\n"
    "4. The tool code block MUST be the last thing in your response. Stop immediately after the closing fence.\n"
    "5. Do NOT wrap tool calls in XML tags like <tool_call> or <function=...>.\n"
    "6. Do NOT use JSON format for tool calls.\n"
    "7. Do NOT invent tools that are not listed above.\n"
    "8. If the user's request can be addressed with a listed tool, use it rather than guessing.\n"
    "9. Do not perform actions with hypothetical files. Use tools to find relevant files."
)

_EXAMPLE_DYNAMIC_TOOL_DEFINITION = (
    "```tool_definition\n"
    "TOOL_NAME: example_tool\n"
    "TOOL_ARG: arg_1 (string, required)\n"
    "Description of the first argument\n"
    "END_ARG\n"
    "TOOL_ARG: arg_2 (number, optional)\n"
    "END_ARG\n"
    "```"
)

_EXAMPLE_DYNAMIC_TOOL_CALL = (
    "```tool\n"
    "TOOL_NAME: example_tool\n"
    "BEGIN_ARG: arg_1\n"
    "The value\n"
    "of arg 1\n"
    "END_ARG\n"
    "BEGIN_ARG: arg_2\n"
    "3\n"
    "END_ARG\n"
    "```"
)


def _close_tag(open_tag: str) -> str:
    # mirrors Continue's closeTag: "<tool_use_instructions>" -> "</tool_use_instructions>"
    # this bare "</" + open_tag[1:] is only correct for an attribute-less
    # tag like "<tool_use_instructions>"; a tag carrying attributes would yield
    # "</tag attr=...>". Assert the precondition so a future caller that passes
    # an attributed tag fails loudly instead of emitting a malformed closer.
    assert (
        open_tag.startswith("<") and open_tag.endswith(">") and " " not in open_tag
    ), f"_close_tag expects a bare attribute-less tag, got {open_tag!r}"
    return "</" + open_tag[1:]


def _render_tool_definition(tool: _m_ve_protocol_types.NormalizedTool) -> str:
    lines = ["```tool_definition", f"TOOL_NAME: {tool.name}"]
    if tool.description:
        lines.append("TOOL_DESCRIPTION:")
        lines.append(tool.description)
    for a in _m_ve_protocol_types._schema_args(tool.parameters):
        req = "required" if a.required else "optional"
        lines.append(f"TOOL_ARG: {a.name} ({a.json_type}, {req})")
        if a.description:
            lines.append(a.description)
        lines.append("END_ARG")
    lines.append("```")
    return "\n".join(lines)


def _render_example_call(tool: _m_ve_protocol_types.NormalizedTool) -> str:
    # Continue's createSystemMessageExampleCall
    call = "```tool\n" + f"TOOL_NAME: {tool.name}"
    for arg_name, arg_value in tool.usage_example_args:
        call += f"\nBEGIN_ARG: {arg_name}\n{arg_value}\nEND_ARG"
    call += "\n```"
    prefix = tool.usage_prefix.strip()
    return (prefix + "\n" + call) if prefix else call


def build_tool_use_instructions(
    tools: Sequence[_m_ve_protocol_types.NormalizedTool],
) -> str:
    """Full <tool_use_instructions> block; "" when there are no tools."""
    if not tools:
        return ""
    with_example = [t for t in tools if t.usage_prefix or t.usage_example_args]
    without_example = [t for t in tools if not (t.usage_prefix or t.usage_example_args)]

    out: list[str] = [_TOOL_INSTRUCTIONS_TAG, _SYSTEM_MESSAGE_PREFIX]

    if with_example:
        out.append("\nThe following tools are available to you:")
        for t in with_example:
            out.append("\n" + _render_example_call(t))

    if without_example:
        out.append(
            "\nAlso, these additional tool definitions show other tools you "
            "can call with the same syntax:"
        )
        for t in without_example:
            out.append("\n" + _render_tool_definition(t))
        out.append("\nFor example, this tool definition:\n")
        out.append(_EXAMPLE_DYNAMIC_TOOL_DEFINITION)
        out.append("\nCan be called like this:\n")
        out.append(_EXAMPLE_DYNAMIC_TOOL_CALL)

    out.append("\n" + _SYSTEM_MESSAGE_SUFFIX)
    out.append(_close_tag(_TOOL_INSTRUCTIONS_TAG))
    return "\n".join(out)


# --- 4b-json. client tools -> JSON tool instructions ----------------------
# The DeepSeek-style alternative: the model emits a single fenced ```tool_json
# block whose body is {"calls":[{"id","name","input":{...}}]}. This mirrors
# the same dialect DeepSeek's web tool calls use, so a model tuned for that path
# speaks it natively. JSON is more robust for
# tools with nested/array/object arguments (no line-oriented BEGIN_ARG/END_ARG),
# at the cost of the model having to emit valid JSON.
_JSON_TOOL_FENCE_TAG = "tool_json"

_JSON_SYSTEM_MESSAGE_PREFIX = (
    "You have access to tools. To call one or more tools, respond with EXACTLY "
    "one fenced ```tool_json code block and nothing after it.\n\n"
    "The block body MUST be a single JSON object of the form:\n"
    '{"calls": [{"id": "call_1", "name": "TOOL_NAME", "input": { ...args... }}]}\n\n'
    "CRITICAL: `input` is a JSON object of the tool's arguments. Use correct JSON "
    "types (numbers unquoted, booleans as true/false, arrays/objects as JSON). "
    "Do not wrap the call in XML tags or prose."
)

_JSON_SYSTEM_MESSAGE_SUFFIX = (
    "RULES FOR TOOL USE:\n"
    "1. To call tools, output ONE ```tool_json block using EXACTLY the JSON shape above.\n"
    "2. Always start the code block on a new line.\n"
    "3. The ```tool_json block MUST be the last thing in your response. Stop after the closing fence.\n"
    "4. Do NOT invent tools that are not listed above.\n"
    "5. If the request can be answered directly, answer normally with NO tool block.\n"
    "6. Do not perform actions with hypothetical files. Use tools to find relevant files."
)

_JSON_EXAMPLE = (
    "For example, to call a tool named example_tool:\n\n"
    "```tool_json\n"
    '{"calls": [{"id": "call_1", "name": "example_tool", '
    '"input": {"arg_1": "the value", "arg_2": 3}}]}\n'
    "```"
)


def build_json_tool_instructions(
    tools: Sequence[_m_ve_protocol_types.NormalizedTool],
) -> str:
    """Full <tool_use_instructions> block for the JSON (```tool_json```) dialect.

    Tools are declared as a compact JSON manifest (name/description/parameters),
    which the model reads to know each tool's argument schema.
    """
    if not tools:
        return ""
    manifest = [
        {
            "name": t.name,
            "description": t.description,
            "parameters": t.parameters or {"type": "object", "properties": {}},
        }
        for t in tools
    ]
    out: list[str] = [
        _TOOL_INSTRUCTIONS_TAG,
        _JSON_SYSTEM_MESSAGE_PREFIX,
        "\nThe following tools are available to you (JSON Schema):",
        "```json\n" + json.dumps(manifest, ensure_ascii=False, indent=2) + "\n```",
        "\n" + _JSON_EXAMPLE,
        "\n" + _JSON_SYSTEM_MESSAGE_SUFFIX,
        _close_tag(_TOOL_INSTRUCTIONS_TAG),
    ]
    return "\n".join(out)


def build_sentinel_tool_instructions(
    tools: Sequence[_m_ve_protocol_types.NormalizedTool], sentinel: str
) -> str:
    """AUTO-mode speculative instructions: the model answers normally unless it
    opens with `sentinel` immediately followed by one JSON call object. Faithful
    the DeepSeek auto-mode convention (no code fence, so a
    normal answer that starts with ```python never false-triggers)."""
    if not tools:
        return ""
    manifest = [
        {
            "name": t.name,
            "description": t.description,
            "parameters": t.parameters or {"type": "object", "properties": {}},
        }
        for t in tools
    ]
    return (
        # use the shared _TOOL_INSTRUCTIONS_TAG constant (+ its closer)
        # like the other two builders, so the tag string stays defined once.
        _TOOL_INSTRUCTIONS_TAG + "\n"
        "You can use these tools (JSON manifest):\n"
        + json.dumps(manifest, ensure_ascii=False)
        + "\n\nAnswer normally in natural language whenever you can handle the "
        "request yourself. ONLY when calling a tool is genuinely required, make "
        "the VERY FIRST characters of your reply the exact marker "
        f"{sentinel} immediately followed by one JSON object, with no text, "
        "whitespace, or code fence before it:\n"
        f'{sentinel}{{"calls":[{{"id":"call_1","name":"tool_name","input":{{}}}}]}}\n'
        "If you are not calling a tool, reply normally and NEVER output "
        f"{sentinel} anywhere in your answer.\n" + _close_tag(_TOOL_INSTRUCTIONS_TAG)
    )


def build_tool_instructions(
    policy: "RelayPolicy",
    tools: Sequence[_m_ve_protocol_types.NormalizedTool],
    mode: str = "auto",
) -> str:
    """Produce tool instructions that MATCH the parser the transpiler will use.

    Selection mirrors PreparedTurn.new_transpiler():
      * AUTO + tool_auto_detect=="sentinel" -> sentinel speculative instructions
      * otherwise (required, or auto+fence)  -> fenced ```tool``` / ```tool_json```
    Keeping this in lockstep with the factory guarantees a model is never told
    one call syntax and parsed with another.
    """
    if mode == "auto" and policy.tool_auto_detect == "sentinel":
        return build_sentinel_tool_instructions(tools, policy.tool_sentinel)
    if policy.tool_format == "json":
        return build_json_tool_instructions(tools)
    return build_tool_use_instructions(tools)


# --- 4c. tool results -> <tool_result> ------------------------------------
def build_tool_results_block(results: Sequence[_m_ve_protocol_types.ToolResult]) -> str:
    if not results:
        return ""
    blocks: list[str] = []
    for r in results:
        attrs = ""
        if r.name:
            attrs += f' name="{_xml_escape(r.name)}"'
        if r.call_id:
            attrs += f' call_id="{_xml_escape(r.call_id)}"'
        blocks.append(f"<tool_result{attrs}>\n{r.content}\n</tool_result>")
    body = "\n".join(blocks)
    return f"<tool_results>\n{body}\n</tool_results>"


# --- 4d. compose the final per-turn text ----------------------------------
def compose_turn_text(policy: RelayPolicy, turn: ClientTurn, mode: str = "auto") -> str:
    """Assemble the single string handed to the browser model this turn.

    `mode` is the resolved tool_choice mode ("required"|"auto"|"none"); it
    selects instructions that MATCH the parser (sentinel vs fence), see
    build_tool_instructions.

    Layout (any empty section omitted so a relay-less/tool-less turn degrades
    cleanly to just the user's text):

        <client_system_prompt> ...            (if relay_prompt and system)
        <tool_use_instructions> ...           (if supports_tools and tools)

        <turn body>                           (tool results, else user text)
    """
    # relay_prompt and supports_tools are INDEPENDENT switches:
    #   * relay_prompt  -> relay the client's system prose (as XML)
    #   * supports_tools -> relay the client's tools (as instructions)
    # so a model may take tools without the IDE's system prose, or vice-versa.
    framing: list[str] = []
    if policy.relay_prompt:
        sys_xml = build_system_xml(turn.system_text)
        if sys_xml:
            framing.append(sys_xml)
            # the relayed Cline system prompt tells the model to wrap
            # its answer in attempt_completion/result; the transport adds that
            # envelope itself, so instruct the model not to (prevents the
            # double-wrap the streaming path cannot undo). Cline clients only.
            if turn.client_kind == "cline":
                framing.append(_CLINE_NO_WRAP_INSTRUCTION)
    if policy.supports_tools:
        tools_xml = build_tool_instructions(policy, turn.tools, mode)
        if tools_xml:
            framing.append(tools_xml)

    # Turn body. Two mutually-exclusive cases:
    #   * tool-result continuation: the browser model already saw the user turn
    #     and answered it WITH the tool call that produced these results, so the
    #     user text is stale history (browser owns it) — send ONLY the results.
    #   * fresh user turn: send the user text.
    if policy.supports_tools and turn.is_tool_continuation:
        body = build_tool_results_block(turn.pending_results)
    else:
        body = turn.user_text

    header = "\n\n".join(framing)
    if header and body:
        return f"{header}\n\n{body}"
    return header or body


# ===========================================================================
# 5) STREAMING ```tool``` TRANSPILER  ->  OpenAI tool_call
# ===========================================================================
# Continue accepts TWO call starts (acceptedToolCallStarts): a fenced ```tool
# and a bare `tool_name:` line (poor models skip the fence). We honor both.
_FENCE_OPEN_RE = re.compile(r"(?:^|\n)[ \t]*```tool[ \t]*(?:\r?\n)", re.IGNORECASE)

_BARE_OPEN_RE = re.compile(r"(?:^|\n)[ \t]*TOOL_?NAME[ \t]*:", re.IGNORECASE)

# The longest opener prefix we must hold back across a chunk boundary.
_HOLDBACK = "\n```tool\n"

_HOLDBACK_MAX = len(_HOLDBACK)


def _coerce_value(raw: str, declared_type: Optional[str]) -> Any:
    """Coerce an arg value the way Continue's parser does, with one guard.

    Continue is schema-FREE: it json.loads the whole trimmed value; on success
    it uses the parsed value (so `3`->int, `true`->bool, `[1,2]`->list,
    `"x"`->str), otherwise it keeps the raw string. We mirror that EXCEPT we
    never numeric/bool-coerce an arg the schema declares as `string` (protects
    ids/zips/versions like "007" or "1.0.0" from lossy parsing).
    """
    s = raw.strip()
    if declared_type == "string":
        return raw  # keep author's exact bytes for a declared string
    try:
        return json.loads(s)
    except (ValueError, TypeError):
        return raw


def parse_tool_block(
    block_text: str, arg_types: Optional[dict] = None
) -> Optional[dict]:
    """Parse the body between the fences into an OpenAI tool_call dict.

    Grammar (Continue codeblocks framework):
        TOOL_NAME: <name>
        BEGIN_ARG: <arg>
        <value, possibly multi-line>
        END_ARG
        ...
    Returns None when no TOOL_NAME is found.
    """
    lines = block_text.splitlines()
    arg_types = arg_types or {}
    name = ""
    i, n = 0, len(lines)

    while i < n:
        stripped = lines[i].strip()
        if not stripped:
            i += 1
            continue
        m = re.match(r"TOOL_?NAME:\s*(?P<name>.+)$", stripped, re.IGNORECASE)
        if m:
            name = m.group("name").strip()
            i += 1
            break
        return None  # first directive wasn't TOOL_NAME
    if not name:
        return None

    args: dict[str, Any] = {}
    while i < n:
        m = re.match(r"BEGIN_?ARG:\s*(?P<arg>.+)$", lines[i].strip(), re.IGNORECASE)
        if not m:
            i += 1
            continue
        arg_name = m.group("arg").strip()
        i += 1
        value_lines: list[str] = []
        while i < n and not re.match(r"END_?ARG\b", lines[i].strip(), re.IGNORECASE):
            value_lines.append(lines[i])
            i += 1
        i += 1  # skip END_ARG
        raw_value = "\n".join(value_lines).strip("\n")
        args[arg_name] = _coerce_value(raw_value, arg_types.get(arg_name))

    return {
        "id": f"call_{uuid.uuid4().hex[:24]}",
        "type": "function",
        "function": {"name": name, "arguments": json.dumps(args, ensure_ascii=False)},
    }


def _split_safe_tail(buffer: str) -> tuple[str, str]:
    """Split into (emit_now, hold_back) so a fence opener spanning two chunks is
    never leaked as content. hold_back = longest suffix that could begin
    "\\n```tool\\n"."""
    lo = buffer.lower()
    for h in range(min(len(buffer), _HOLDBACK_MAX), 0, -1):
        if _HOLDBACK[:h].lower() == lo[-h:]:
            return buffer[:-h], buffer[-h:]
    return buffer, ""


class ToolCallTranspiler:
    """Split a model stream into passthrough content and a trailing tool call.

    Contract (rule #4): the tool block is the LAST thing in the response.
      push(delta) -> list[str]   passthrough content pieces (never block text)
      finish()    -> dict|None   the parsed OpenAI tool_call, if any
      flush_pending() -> str     residual held-back text (only if NO tool block)

    Detects both a fenced ```tool opener and a bare `TOOL_NAME:` opener.
    """

    def __init__(self, arg_types: Optional[dict] = None) -> None:
        self.arg_types = arg_types or {}
        self._buf = ""
        self._in_block = False
        self._body = ""
        self._closed = False
        # for a bare (fence-less) opener we must keep the TOOL_NAME: line
        self._bare = False
        # Verbatim text from the opener onward (fence marker + body + closing),
        # so that on a PARSE FAILURE we can hand the model's original prose back
        # to the client instead of dropping it or substituting a canned message.
        self._held = ""
        self._consumed_as_tool = False

    def push(self, chunk: str) -> list[str]:
        if not chunk:
            return []
        if self._in_block:
            self._consume(chunk)
            return []

        self._buf += chunk
        out: list[str] = []

        fence = _FENCE_OPEN_RE.search(self._buf)
        bare = _BARE_OPEN_RE.search(self._buf)
        # choose the earliest opener present
        opener = None
        if fence and bare:
            opener = (
                ("fence", fence) if fence.start() <= bare.start() else ("bare", bare)
            )
        elif fence:
            opener = ("fence", fence)
        elif bare:
            opener = ("bare", bare)

        if opener:
            kind, m = opener
            pre = self._buf[: m.start()]
            if pre:
                out.append(pre)
            self._in_block = True
            if kind == "fence":
                # Preserve the opening fence verbatim for prose-on-failure.
                self._held = self._buf[m.start() : m.end()]
                remainder = self._buf[m.end() :]
            else:
                # keep the TOOL_NAME: line inside the block body
                self._bare = True
                self._held = ""
                remainder = self._buf[m.start() :].lstrip("\n")
            self._buf = ""
            if remainder:
                self._consume(remainder)
            return out

        # no opener yet: hold back only a possible partial fence opener
        safe, hold = _split_safe_tail(self._buf)
        if safe:
            out.append(safe)
        self._buf = hold
        return out

    def _consume(self, text: str) -> None:
        if self._closed:
            return
        # Accumulate verbatim so a parse failure can hand back original prose.
        self._held += text
        self._body += text
        m = re.search(r"(?:^|\n)[ \t]*```[ \t]*(?:\r?\n|$)", self._body)
        if m:
            self._body = self._body[: m.start()]
            self._closed = True

    def finish(self) -> Optional[dict]:
        if self._in_block:
            return parse_tool_block(self._body, self.arg_types)
        return None

    def finish_tool_calls(self) -> list[dict]:
        """Unified interface shared with the JSON transpiler: 0 or 1 call."""
        call = self.finish()
        self._consumed_as_tool = bool(call)
        return [call] if call else []

    def flush_pending(self) -> str:
        # A block that opened but did NOT become a tool call is preserved
        # verbatim (fence + body): the relay hands the model's original prose
        # back to the client rather than dropping it or injecting a message —
        # the client decides what to do with an unparsable tool attempt.
        if self._in_block:
            pending = "" if self._consumed_as_tool else self._held
            self._held = ""
            return pending
        pending = self._buf
        self._buf = ""
        return pending


# ===========================================================================
# 5-json) STREAMING ```tool_json``` TRANSPILER  ->  OpenAI tool_calls
# ===========================================================================
# DeepSeek-style JSON dialect. The model emits, as the last thing in its reply,
# one fenced ```tool_json block whose body is {"calls":[{id,name,input}]}.
# Parsing does brace-balanced JSON
# extraction, light repair (smart quotes, unquoted keys, trailing commas), and
# a hard cap of 8 calls. Supports MULTIPLE calls (unlike the single-call
# codeblock dialect). An optional sentinel (mirrors the DEEPSEEK_TOOLCALL_SENTINEL env var)
# may precede the block; text before the opener streams through as content.
_JSON_FENCE_OPEN_RE = re.compile(
    r"(?:^|\n)[ \t]*```tool_json[ \t]*(?:\r?\n)", re.IGNORECASE
)

_JSON_HOLDBACK = "\n```tool_json\n"

_JSON_HOLDBACK_MAX = len(_JSON_HOLDBACK)

_JSON_MAX_CALLS = 8


def _json_split_safe_tail(buffer: str) -> tuple[str, str]:
    lo = buffer.lower()
    for h in range(min(len(buffer), _JSON_HOLDBACK_MAX), 0, -1):
        if _JSON_HOLDBACK[:h].lower() == lo[-h:]:
            return buffer[:-h], buffer[-h:]
    return buffer, ""


def _extract_balanced_json(text: str) -> str:
    """First brace-balanced {...} object (string-aware), or ""."""
    start = text.find("{")
    if start < 0:
        return ""
    depth = 0
    in_str = False
    esc = False
    for i in range(start, len(text)):
        ch = text[i]
        if in_str:
            if esc:
                esc = False
            elif ch == "\\":
                esc = True
            elif ch == '"':
                in_str = False
        else:
            if ch == '"':
                in_str = True
            elif ch == "{":
                depth += 1
            elif ch == "}":
                depth -= 1
                if depth == 0:
                    return text[start : i + 1]
    return ""


def _repair_json(raw: str) -> str:
    """Light, lossless-intent JSON repairs (smart quotes, unquoted keys,
    trailing commas)."""
    repaired = raw.replace("\u201c", '"').replace("\u201d", '"').replace("\u2019", "'")
    # quote unquoted object keys: {key: -> {"key":
    repaired = re.sub(r"(?<=[{,])\s*([A-Za-z_][A-Za-z0-9_-]*)\s*:", r'"\1":', repaired)
    # drop trailing commas before } or ]
    repaired = re.sub(r",\s*([}\]])", r"\1", repaired)
    return repaired


def parse_json_tool_block(
    block_text: str, allowed_names: Optional[set] = None
) -> list[dict]:
    """Parse a ```tool_json body ({"calls":[...]}) into OpenAI tool_calls.

    Tolerant JSON, dedup by id, cap at 8, and (when provided) filter to allowed
    tool names. Returns [] on any failure so a malformed block never crashes the
    stream.
    """
    balanced = _extract_balanced_json(block_text)
    if balanced:
        candidates = [balanced, _repair_json(balanced)]
    else:
        # the body may be TRUNCATED. Local models routinely emit a
        # tool_json call that is only missing a trailing "}" or "]}", so
        # _extract_balanced_json (which needs a COMPLETE brace-balanced object)
        # returns "" and the call would be lost. Recover it by completing the
        # missing trailing object/array closers from the first "{" onward.
        # SAFETY: _complete_missing_json_closers appends ONLY "}"/"]" and RAISES
        # on an unterminated string or mismatched brackets — so a call whose
        # string argument was cut mid-value (e.g. a half-written path) fails to
        # complete and is NEVER forged into a valid call; only a payload whose
        # strings are all closed and merely lacks structural closers is
        # recovered. If completion still is not valid JSON, the caller keeps the
        # model's ORIGINAL prose for the client (flush_pending), exactly as
        # before — "complete it if we safely can, otherwise return it verbatim".
        start = block_text.find("{")
        candidates = []
        if start >= 0:
            raw = block_text[start:]
            for base in (raw, _repair_json(raw)):
                try:
                    candidates.append(_complete_missing_json_closers(base))
                except ValueError:
                    continue  # unterminated string / mismatched / too many
    if not candidates:
        return []
    payload: Any = None
    for candidate in candidates:
        try:
            payload = json.loads(candidate)
            break
        except (json.JSONDecodeError, TypeError):
            continue
    if not isinstance(payload, dict) or not isinstance(payload.get("calls"), list):
        return []

    out: list[dict] = []
    seen: set = set()
    for idx, call in enumerate(payload["calls"]):
        if len(out) >= _JSON_MAX_CALLS:
            break
        if not isinstance(call, dict):
            continue
        name = str(call.get("name") or "").strip()
        args = call.get("input", {})
        call_id = str(call.get("id") or f"call_{idx + 1}").strip()
        if not name or not isinstance(args, dict):
            continue
        if allowed_names is not None and name not in allowed_names:
            continue
        if call_id in seen:
            continue
        seen.add(call_id)
        out.append(
            {
                "id": call_id,
                "type": "function",
                "function": {
                    "name": name,
                    "arguments": json.dumps(args, ensure_ascii=False),
                },
            }
        )
    return out


class JsonToolCallTranspiler:
    """```tool_json``` counterpart of ToolCallTranspiler.

    Same interface (push / finish_tool_calls / flush_pending) so the handler
    code is identical regardless of format; only the factory differs. Unlike
    the codeblock dialect this can yield MULTIPLE tool_calls.
    """

    def __init__(self, allowed_names: Optional[set] = None) -> None:
        self.allowed_names = set(allowed_names) if allowed_names else None
        self._buf = ""
        self._in_block = False
        self._body = ""
        self._closed = False
        # Verbatim held text (fence + body) for prose-on-parse-failure.
        self._held = ""
        self._consumed_as_tool = False

    def push(self, chunk: str) -> list[str]:
        if not chunk:
            return []
        if self._in_block:
            self._consume(chunk)
            return []

        self._buf += chunk
        out: list[str] = []
        m = _JSON_FENCE_OPEN_RE.search(self._buf)
        if m:
            pre = self._buf[: m.start()]
            if pre:
                out.append(pre)
            self._in_block = True
            # Preserve the opening fence verbatim for prose-on-failure.
            self._held = self._buf[m.start() : m.end()]
            remainder = self._buf[m.end() :]
            self._buf = ""
            if remainder:
                self._consume(remainder)
            return out

        safe, hold = _json_split_safe_tail(self._buf)
        if safe:
            out.append(safe)
        self._buf = hold
        return out

    def _consume(self, text: str) -> None:
        if self._closed:
            return
        self._held += text
        self._body += text
        m = re.search(r"(?:^|\n)[ \t]*```[ \t]*(?:\r?\n|$)", self._body)
        if m:
            self._body = self._body[: m.start()]
            self._closed = True

    def finish_tool_calls(self) -> list[dict]:
        if self._in_block:
            calls = parse_json_tool_block(self._body, self.allowed_names)
            self._consumed_as_tool = bool(calls)
            return calls
        return []

    def flush_pending(self) -> str:
        # Preserve original prose verbatim when a fence opened but produced no
        # tool call (client decides what to do with the unparsable attempt).
        if self._in_block:
            pending = "" if self._consumed_as_tool else self._held
            self._held = ""
            return pending
        pending = self._buf
        self._buf = ""
        return pending


# ===========================================================================
# 5-sentinel) AUTO-MODE SPECULATIVE TRANSPILER  (sentinel-triggered)
# ===========================================================================
# DeepSeek-style auto-mode speculative streaming: in AUTO tool mode a reply is a
# tool call ONLY if its very first non-space characters are the sentinel; any
# other reply streams live with near-zero added latency. The buffered call body
# is parsed with the model's tool_format parser. If the sentinel was emitted but
# no valid call parses, the model's original prose is preserved (with the
# internal sentinel marker stripped, since that token is ours, not model output)
# so the client can decide what to do — the relay never substitutes a canned
# message. Same push / finish_tool_calls / flush_pending interface as the fence
# transpilers.
class SentinelToolTranspiler:
    def __init__(
        self,
        sentinel: str,
        allowed_names: Optional[set] = None,
        tool_format: str = "json",
        arg_types: Optional[dict] = None,
    ) -> None:
        self.sentinel = str(sentinel or "")
        self.allowed_names = set(allowed_names) if allowed_names else None
        self.tool_format = tool_format
        self.arg_types = arg_types or {}
        self._decided = None  # None | "plain" | "tool"
        self._head = ""  # buffered while undecided
        self._tool_buf = ""  # buffered once decided == "tool"
        self._consumed_as_tool = False

    @staticmethod
    def _classify(head_text: str, sentinel: str) -> str:
        stripped = str(head_text or "").lstrip()
        if not stripped:
            return "pending"
        if stripped.startswith(sentinel):
            return "tool"
        if sentinel.startswith(stripped):
            return "pending"
        return "plain"

    def push(self, chunk: str) -> list[str]:
        if not chunk:
            return []
        if self._decided == "plain":
            return [chunk]
        if self._decided == "tool":
            self._tool_buf += chunk
            return []
        # undecided: accumulate head and classify from its start
        self._head += chunk
        verdict = self._classify(self._head, self.sentinel)
        if verdict == "pending":
            return []
        if verdict == "tool":
            self._decided = "tool"
            self._tool_buf = self._head
            self._head = ""
            return []
        # plain: flush the buffered head, then stream live from here on
        self._decided = "plain"
        out = [self._head] if self._head else []
        self._head = ""
        return out

    def _parse(self, buffered: str) -> list[dict]:
        body = buffered.lstrip()
        if body.startswith(self.sentinel):
            body = body[len(self.sentinel) :]
        if self.tool_format == "codeblock":
            call = parse_tool_block(body, self.arg_types)
            return [call] if call else []
        return parse_json_tool_block(body, self.allowed_names)

    def finish_tool_calls(self) -> list[dict]:
        buffered = self._tool_buf if self._decided == "tool" else self._head
        looks_tool = self._decided == "tool" or (
            self._decided is None
            and buffered.lstrip().startswith(self.sentinel)
            and bool(self.sentinel)
        )
        if not looks_tool:
            return []
        calls = self._parse(buffered)
        self._consumed_as_tool = bool(calls)
        return calls

    def flush_pending(self) -> str:
        # Committed to a tool call (sentinel seen) but the body did not parse:
        # preserve the model's original prose, stripping only the internal
        # sentinel marker (our injected token, never model output) so it is not
        # leaked. The client decides what to do with the unparsable attempt; the
        # relay never substitutes a canned message.
        if self._decided == "tool":
            if self._consumed_as_tool:
                return ""
            body = self._tool_buf.lstrip()
            if body.startswith(self.sentinel):
                body = body[len(self.sentinel) :]
            self._tool_buf = ""
            return body
        # NOT a tool call: a short undecided head that never matched the
        # sentinel is ordinary content and must be flushed as-is.
        pending = self._head
        self._head = ""
        return pending


# ===========================================================================
# 6) FACADE  — the single high-level entry voice_edge.py calls
# ===========================================================================
@dataclass
class PreparedTurn:
    """Everything a `_direct_*` handler needs after one `RELAY.prepare(...)`."""

    text: str
    policy: RelayPolicy
    tools_active: bool
    arg_types: dict = field(default_factory=dict)
    allowed_names: set = field(default_factory=set)
    tool_choice_mode: str = "none"  # "required" | "auto" | "none"
    # Unified client format ("cline" | "plain") decided by the relay. Handlers
    # read this instead of re-detecting (e.g. m365 gates its attempt_completion
    # envelope on client_kind == "cline").
    client_kind: str = "plain"
    # The user's fresh turn text (relay-extracted, envelope-stripped) — the
    # exact body compose_turn_text sends for a fresh turn. "" when this
    # submission is a tool-result continuation (the stale user text must not
    # be re-mirrored) or when the turn carries attachments only.
    user_text: str = ""
    # True when this submission opens a fresh user turn (no pending tool
    # results). user_text=="" alone cannot distinguish an attachment-only
    # fresh turn from a continuation, and the mirror must re-embed inline
    # images only on fresh turns.
    fresh_user_turn: bool = False

    def new_transpiler(self):
        """A fresh stream transpiler for this model's tool config, or None when
        tools are inactive (then the handler streams model text unchanged).

        Selection (all metadata-driven, so any model can mix strategies):
          * REQUIRED mode        -> fence/json body transpiler (whole reply is
                                    the tool block).
          * AUTO + tool_auto_detect=="sentinel" -> SentinelToolTranspiler
                                    (speculative: plain chat streams live).
          * AUTO + tool_auto_detect=="fence"    -> fence/json body transpiler
                                    (streams until a fence appears).

        Uniform interface for the handler regardless of choice:
            tp = prepared.new_transpiler()
            for piece in tp.push(delta): emit_content(piece)
            calls = tp.finish_tool_calls()          # list[dict] (0..N)
            if calls:      emit tool_calls -> finish_reason "tool_calls"
            else:          emit_content(tp.flush_pending()) -> "stop"
        On a parse FAILURE, flush_pending() returns the model's original prose
        (the relay preserves it for the client instead of injecting a message).
        """
        if not self.tools_active:
            return None
        p = self.policy
        if self.tool_choice_mode == "auto" and p.tool_auto_detect == "sentinel":
            return SentinelToolTranspiler(
                sentinel=p.tool_sentinel,
                allowed_names=self.allowed_names,
                tool_format=p.tool_format,
                arg_types=self.arg_types,
            )
        if p.tool_format == "json":
            return JsonToolCallTranspiler(self.allowed_names)
        return ToolCallTranspiler(self.arg_types)


class BrowserRelay:
    """Model-agnostic facade. Construct once with the metadata registry."""

    def __init__(self, metadata_registry: dict) -> None:
        self._registry = metadata_registry or {}

    def policy_for(self, model_id: str) -> RelayPolicy:
        return RelayPolicy.from_metadata(model_id, self._registry)

    _bypass_detector: Callable[[dict], bool] | None = None
    _passthrough_detector: Callable[[dict], bool] | None = None
    _full_messages_formatter: Callable[[list], str] | None = None

    @classmethod
    def configure_policy(
        cls,
        *,
        should_bypass: Callable[[dict], bool] | None = None,
        is_passthrough: Callable[[dict], bool] | None = None,
        format_full_messages: Callable[[list], str] | None = None,
    ) -> None:
        """Inject upper-layer request routing and passthrough formatting callbacks."""
        if should_bypass is not None:
            cls._bypass_detector = should_bypass
        if is_passthrough is not None:
            cls._passthrough_detector = is_passthrough
        if format_full_messages is not None:
            cls._full_messages_formatter = format_full_messages

    def prepare(
        self, model_id: str, body: dict, messages: list, *, bypass: bool = False
    ) -> PreparedTurn:
        """Seam #1 (request time). Returns the composed per-turn text plus the
        stream-side config. `text` is the single user turn to send to the
        browser model; history is stripped (browser owns it).

        bypass=True forces plain passthrough regardless of the model's metadata:
        NO system prompt relay, NO tool instructions, NO tool interception —
        just the latest user turn. The caller decides when to bypass; a
        convenience detector is provided as `should_bypass(body)`.
        """
        if BrowserRelay.is_passthrough(body):
            full_text = BrowserRelay.format_full_messages(messages)
            return PreparedTurn(
                text=full_text,
                policy=RelayPolicy(),
                tools_active=False,
                client_kind="plain",
                user_text=full_text,
                fresh_user_turn=True,
            )

        if bypass:
            # Pure passthrough: no system relay, no tools, and NO client-envelope
            # parsing for plain-text callers.
            turn = ClientTurn.from_openai(body, messages, parse_client_envelope=False)
            return PreparedTurn(
                text=turn.user_text,
                policy=RelayPolicy(),  # all-False: pure passthrough
                tools_active=False,
                client_kind=turn.client_kind,
                user_text=turn.user_text,
                fresh_user_turn=not turn.is_tool_continuation,
            )

        policy = self.policy_for(model_id)
        turn = ClientTurn.from_openai(body, messages)

        tools_active = bool(policy.supports_tools and turn.tools)
        arg_types: dict = {}
        allowed_names: set = set()
        if tools_active:
            for t in turn.tools:
                arg_types[t.name] = t.arg_types()
                allowed_names.add(t.name)

        # Resolve tool_choice into the 3-state mode the transpiler factory needs.
        # required  -> "required" (must call; whole reply is one tool block)
        # auto/None -> "auto"     (optional; fence or sentinel speculative)
        # none      -> "none"     (no tools; also implied when tools inactive)
        _tc = body.get("tool_choice")
        if not tools_active or _tc == "none":
            tool_choice_mode = "none"
        elif _tc == "required" or isinstance(_tc, dict):
            tool_choice_mode = "required"
        else:  # None or "auto"
            tool_choice_mode = "auto"

        # Compose AFTER mode is known so injected instructions match the parser
        # (sentinel speculative vs fenced block) that new_transpiler() will use.
        text = compose_turn_text(policy, turn, tool_choice_mode)

        return PreparedTurn(
            text=text,
            policy=policy,
            tools_active=tools_active,
            arg_types=arg_types,
            allowed_names=allowed_names,
            tool_choice_mode=tool_choice_mode,
            client_kind=turn.client_kind,
            user_text=turn.user_text if not turn.is_tool_continuation else "",
            fresh_user_turn=not turn.is_tool_continuation,
        )

    @staticmethod
    def should_bypass(body: dict) -> bool:
        """Whether this request must skip the relay entirely via injected policy or flag."""
        detector = BrowserRelay._bypass_detector or get_port_hook(
            "browser_relay_should_bypass"
        )
        if callable(detector):
            return bool(detector(body))
        return bool((body or {}).get("bypass"))

    @staticmethod
    def is_passthrough(body: dict) -> bool:
        """Whether this request wants full messages passed through without stripping prompts."""
        detector = BrowserRelay._passthrough_detector or get_port_hook(
            "browser_relay_is_passthrough"
        )
        if callable(detector):
            return bool(detector(body))
        b = body or {}
        if str(b.get("source") or "").strip().lower() in ("raw", "passthrough"):
            return True
        if b.get("raw_prompt") or b.get("full_prompt") or b.get("passthrough"):
            return True
        return False

    @staticmethod
    def format_full_messages(messages: list) -> str:
        """Format OpenAI multi-turn messages into a single prompt via injected formatter or generic default."""
        formatter = BrowserRelay._full_messages_formatter or get_port_hook(
            "browser_relay_format_full_messages"
        )
        if callable(formatter):
            return str(formatter(messages))
        system_chunks: list[str] = []
        turns: list[tuple[str, str]] = []
        for m in messages or []:
            if not isinstance(m, dict):
                continue
            role = str(m.get("role") or "").strip().lower()
            content = _content_to_text(m.get("content")).strip()
            if not content:
                continue
            if role in ("system", "developer"):
                system_chunks.append(content)
            elif role in ("user", "assistant"):
                turns.append((role, content))

        # 如果只有一条消息且无系统提示，原样直通（如连接测试）
        if not system_chunks and len(turns) == 1:
            return turns[0][1]

        sections: list[str] = []
        if system_chunks:
            sections.append("\n\n".join(system_chunks))
        if turns:
            sections.append("\n".join(f"{r}: {t}" for r, t in turns))
        return "\n\n".join(sections).strip()


# --- 6a. optional OpenAI stream helpers (handlers may reuse) ---------------
def tool_call_stream_chunks(
    tool_call: dict, completion_id: str, created: int, model: str
) -> list[dict]:
    """The two OpenAI chunk payloads for a parsed tool call: the tool_calls
    delta, then the finish_reason=tool_calls stop. Handlers that already build
    their own chunks can ignore this."""
    fn = tool_call.get("function") or {}
    return [
        {
            "id": completion_id,
            "object": "chat.completion.chunk",
            "created": created,
            "model": model,
            "choices": [
                {
                    "index": 0,
                    "delta": {
                        "tool_calls": [
                            {
                                "index": 0,
                                "id": tool_call.get("id"),
                                "type": "function",
                                "function": {
                                    "name": fn.get("name"),
                                    "arguments": fn.get("arguments", ""),
                                },
                            }
                        ]
                    },
                    "finish_reason": None,
                }
            ],
        },
        {
            "id": completion_id,
            "object": "chat.completion.chunk",
            "created": created,
            "model": model,
            "choices": [{"index": 0, "delta": {}, "finish_reason": "tool_calls"}],
        },
    ]


def tool_call_message(tool_call: dict) -> dict:
    """The non-streaming assistant message shape for a parsed tool call."""
    return {"role": "assistant", "content": None, "tool_calls": [tool_call]}


# Single relay instance bound to the live model registry.
BROWSER_RELAY = BrowserRelay(BROWSER_MODEL_METADATA)


@dataclass
class ClientTurn:
    """A model-agnostic, history-stripped view of one OpenAI-style request.

    Only what the browser model needs THIS turn is retained:
      * system_text        : concatenated system/developer messages (verbatim)
      * user_text          : the latest user message's flattened text
      * tools              : normalized client tools (may be empty)
      * pending_results    : tool results that arrived AFTER the last user turn
                             (an agent-loop continuation the browser hasn't seen)
    History is intentionally discarded; the browser owns it.
    """

    system_text: str = ""
    user_text: str = ""
    tools: list = field(default_factory=list)
    pending_results: list = field(default_factory=list)
    # Unified client format ("cline" | "plain"): decided ONCE here so every
    # handler reads the same value (e.g. m365's attempt_completion envelope)
    # instead of re-detecting it.
    client_kind: str = "plain"

    @property
    def is_tool_continuation(self) -> bool:
        return bool(self.pending_results)

    @classmethod
    def from_openai(
        cls, body: dict, messages: list, *, parse_client_envelope: bool = True
    ) -> "ClientTurn":
        body = body or {}
        messages = messages or []

        # ---- system / developer (concatenated, verbatim) ------------------
        system_chunks: list[str] = []
        for m in messages:
            if not isinstance(m, dict):
                continue
            if str(m.get("role") or "").strip().lower() in ("system", "developer"):
                txt = _content_to_text(m.get("content")).strip()
                if txt:
                    system_chunks.append(txt)

        # ---- latest user turn index (bounds the tool-result region below) -
        last_user_idx = -1
        for i in range(len(messages) - 1, -1, -1):
            m = messages[i]
            if (
                isinstance(m, dict)
                and str(m.get("role") or "").strip().lower() == "user"
            ):
                last_user_idx = i
                break

        # ---- unified client-format detection + user-text extraction -------
        # ONE decision for ALL browser models. When parse_client_envelope is on
        # (every non-bypass request), the Cline/Continue envelope is stripped and
        # <task> is unwrapped via the shared _client_extract_prompt, so the raw
        # IDE wrapper never becomes the prompt and inline files are not
        # duplicated (prose here + attachment egress per family). bypass callers
        # (plain-text bypass callers) pass parse_client_envelope=False for a pure passthrough.
        client_kind = "plain"
        if parse_client_envelope:
            client_kind = _client_detect_kind(messages)
            user_text = _m_ve_protocol_client_extract._client_extract_prompt(messages)
        elif last_user_idx >= 0:
            user_text = _content_to_text(messages[last_user_idx].get("content")).strip()
        else:
            user_text = ""

        # ---- tool results AFTER the last user turn (agent continuation) ---
        # Map call_id -> function name from any assistant tool_calls so a bare
        # tool message (name omitted) can still be labeled.
        name_by_call_id: dict = {}
        for m in messages:
            if not isinstance(m, dict):
                continue
            if str(m.get("role") or "").strip().lower() == "assistant":
                for tc in m.get("tool_calls") or []:
                    if isinstance(tc, dict):
                        cid = str(tc.get("id") or "").strip()
                        _tcfn = tc.get("function")
                        fn = _tcfn if isinstance(_tcfn, dict) else {}
                        nm = str(fn.get("name") or "").strip()
                        if cid and nm:
                            name_by_call_id[cid] = nm

        pending: list[ToolResult] = []
        for i in range(last_user_idx + 1, len(messages)):
            m = messages[i]
            if not isinstance(m, dict):
                continue
            if str(m.get("role") or "").strip().lower() in ("tool", "function"):
                cid = str(m.get("tool_call_id") or "").strip()
                nm = str(m.get("name") or name_by_call_id.get(cid) or "").strip()
                pending.append(
                    ToolResult(
                        name=nm,
                        call_id=cid,
                        content=_content_to_text(m.get("content")).strip(),
                    )
                )

        # ---- tools (respect tool_choice="none") --------------------------
        raw_tools = body.get("tools")
        tools = (
            _normalize_tools(raw_tools)
            if isinstance(raw_tools, list) and body.get("tool_choice") != "none"
            else []
        )

        return cls(
            system_text="\n\n".join(system_chunks).strip(),
            user_text=user_text,
            tools=tools,
            pending_results=pending,
            client_kind=client_kind,
        )

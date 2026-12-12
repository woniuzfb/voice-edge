from __future__ import annotations

from typing import (
    List,
    Literal,
    Optional,
    Sequence,
    TypedDict,
)
from dataclasses import dataclass
import json
import re
import time

from ve.core.config import (
    VLM_STOP_SEQUENCES,
    _http_log,
    _llm_log,
)
from ve.core.ports import get_port_hook
from ve.protocol.sse import (
    _make_chat_content_chunk,
    _make_chat_reasoning_chunk,
    _make_chat_tool_chunk,
)

EventKind = Literal[
    "content",
    "reasoning",
    "tool_start",
    "arguments_delta",
    "tool_end",
    "warning",
]


@dataclass(slots=True)
class ParserEvent:
    """
    One semantic event emitted by ModelProtocolParser.

    Fields:

    kind:
        content
        reasoning
        tool_start
        arguments_delta
        tool_end
        warning

    text:
        Visible content, reasoning content, argument delta,
        or warning message.

    index:
        OpenAI tool-call index.

    call_id:
        OpenAI tool-call id.

    name:
        Resolved tool/function name.
    """

    kind: EventKind
    text: str = ""
    index: Optional[int] = None
    call_id: Optional[str] = None
    name: Optional[str] = None


# ============================================================
# Protocol markers
# ============================================================
# These markers are interpreted as opening markers only when
# the parser is currently outside a tool call.
TOOL_CALL_OPEN_MARKERS = (
    "<tool_call>",
    "<|tool_call>",
    "<|tool_call|>",
)

# These markers are interpreted as closing markers only when
# the parser is currently inside a tool call.
TOOL_CALL_CLOSE_MARKERS = (
    "</tool_call>",
    "<|/tool_call|>",
    "<|/tool_call>",
    "<tool_call|>",
)

# Aliases used internally by the parser.
OPEN_MARKERS = TOOL_CALL_OPEN_MARKERS

CLOSE_MARKERS = TOOL_CALL_CLOSE_MARKERS

CHANNEL_OPEN_MARKERS = (
    "<|channel>",
    "<|channel|>",
)

CHANNEL_CLOSE_MARKERS = (
    "<channel|>",
    "</channel>",
    "<|/channel>",
    "<|/channel|>",
)

CHANNEL_NAMES = (
    "thought",
    "analysis",
    "reasoning",
    "tool",
    "final",
)

THINK_OPEN_RE = re.compile(
    r"<\s*think\s*>",
    re.IGNORECASE,
)

THINK_CLOSE_RE = re.compile(
    r"<\s*/\s*think\s*>",
    re.IGNORECASE,
)

# Gemma native tool-call payload:
#
#   call:search_web{query:"hello"}
#
# The "args" group points to the opening object brace.
#
NATIVE_TOOL_HEAD_RE = re.compile(
    r"^\s*"
    r"call:"
    r"(?P<name>[^\s{]+)"
    r"\s*"
    r"(?P<args>\{)",
    re.IGNORECASE | re.DOTALL,
)

# Convert:
#
#   {query:"hello",count:5}
#
# into:
#
#   {"query":"hello","count":5}
#
# This intentionally supports only identifier-like keys.
#
UNQUOTED_OBJECT_KEY_RE = re.compile(
    r"(?P<prefix>[{,]\s*)"
    r"(?P<key>[A-Za-z_][A-Za-z0-9_-]*)"
    r"\s*:"
)

CHAT_EOS_MARKERS = (
    "<|im_end|>",
    "<|endoftext|>",
    "<|eot_id|>",
    "<|end|>",
    "</s>",
)


def _find_first_marker(
    text: str,
    markers: Sequence[str],
) -> Optional[tuple[int, int, str]]:
    if not text or not markers:
        return None

    lowered_text = text.lower()

    found_start: Optional[int] = None
    found_marker: Optional[str] = None

    for marker in markers:
        if not marker:
            continue

        position = lowered_text.find(marker.lower())

        if position == -1:
            continue

        if (
            found_start is None
            or position < found_start
            or (position == found_start and len(marker) > len(found_marker or ""))
        ):
            found_start = position
            found_marker = marker

    if found_start is None or found_marker is None:
        return None

    return (
        found_start,
        found_start + len(found_marker),
        found_marker,
    )


def _longest_marker_prefix_suffix(
    text: str,
    markers: Sequence[str],
) -> int:
    """
    Return the longest suffix of text that may be the beginning
    of one of the supplied markers.

    Example:

        text:
            "hello <|tool_"

        marker:
            "<|tool_call>"

        result:
            len("<|tool_")

    This is the key function that prevents partial protocol markers
    from leaking into delta.content when markers are split across
    model-output chunks.
    """
    if not text or not markers:
        return 0

    lowered_text = text.lower()
    maximum = 0

    for marker in markers:
        if not marker:
            continue

        lowered_marker = marker.lower()

        # Do not check the complete marker here. Complete markers are
        # handled by _find_first_marker().
        max_check = min(
            len(lowered_text),
            len(lowered_marker) - 1,
        )

        for length in range(
            max_check,
            0,
            -1,
        ):
            if lowered_text.endswith(lowered_marker[:length]):
                maximum = max(
                    maximum,
                    length,
                )
                break

    return maximum


def _find_complete_json_value_end(
    text: str,
    start: int = 0,
) -> Optional[int]:
    """
    Return the exclusive end offset of the first complete JSON-like
    object, array, or quoted string.

    This scanner understands:

    - nested objects
    - nested arrays
    - double-quoted strings
    - single-quoted strings in native model syntax
    - escaped quote characters
    - brackets inside quoted strings

    It works with native objects whose keys are not quoted because
    it only needs to determine bracket/string boundaries.

    Examples:

        '{"query":"x"} trailing'
         ^-------------^
         returns the exclusive offset after the closing brace.

        '{query:<|">x<|">}'
         should first be passed through
         _canonicalize_native_tool_tokens().
    """
    text = str(text or "")

    while start < len(text) and text[start].isspace():
        start += 1

    if start >= len(text):
        return None

    first = text[start]

    # --------------------------------------------------------
    # Quoted scalar string
    # --------------------------------------------------------
    if first in ('"', "'"):
        quote_char = first
        escaped = False

        for index in range(
            start + 1,
            len(text),
        ):
            char = text[index]

            if escaped:
                escaped = False
                continue

            if char == "\\":
                escaped = True
                continue

            if char == quote_char:
                return index + 1

        return None

    # --------------------------------------------------------
    # Object or array
    # --------------------------------------------------------
    if first not in ("{", "["):
        # Strict JSON scalar fallback, such as:
        #
        #   true
        #   false
        #   null
        #   123
        #
        decoder = json.JSONDecoder()

        try:
            _, decoded_end = decoder.raw_decode(text[start:])
        except json.JSONDecodeError:
            return None

        return start + decoded_end

    stack: list[str] = []
    quote_char: Optional[str] = None
    escaped = False

    for index in range(
        start,
        len(text),
    ):
        char = text[index]

        # We are currently inside a quoted string.
        if quote_char is not None:
            if escaped:
                escaped = False
                continue

            if char == "\\":
                escaped = True
                continue

            if char == quote_char:
                quote_char = None

            continue

        # Enter a quoted string.
        if char in ('"', "'"):
            quote_char = char
            continue

        # Enter a nested object or array.
        if char in ("{", "["):
            stack.append(char)
            continue

        # Close an object or array.
        if char in ("}", "]"):
            if not stack:
                raise ValueError("Unexpected closing bracket in tool arguments")

            opening = stack.pop()

            valid_pair = (opening == "{" and char == "}") or (
                opening == "[" and char == "]"
            )

            if not valid_pair:
                raise ValueError("Mismatched brackets in tool arguments")

            if not stack:
                return index + 1

    # The outer object/array has not closed yet.
    return None


def _canonicalize_native_tool_tokens(
    text: str,
) -> str:
    """
    Convert model-private quotation tokens to normal quote
    characters.

    Supported observed variants:

        <|">value<|">
        <|"|>value<|"|>

        <|'>value<|'>
        <|'|>value<|'|>

    Example:

        {query:<|">latest algorithms<|">}

    becomes:

        {query:"latest algorithms"}
    """
    normalized = str(text or "")

    replacements = {
        '<|">': '"',
        '<|"|>': '"',
        "<|'>": "'",
        "<|'|>": "'",
    }

    for old, new in replacements.items():
        normalized = normalized.replace(
            old,
            new,
        )

    return normalized


def _normalize_native_tool_arguments(
    arguments_text: str,
) -> str:
    """
    Convert Gemma native JSON-like arguments to strict compact JSON.

    Example:

        {query:"hello",count:5}

    becomes:

        {"query":"hello","count":5}

    Returns a JSON string because OpenAI-compatible tool-call
    arguments are represented as a string.
    """
    arguments_text = _canonicalize_native_tool_tokens(arguments_text).strip()

    if not arguments_text:
        return "{}"

    normalized = UNQUOTED_OBJECT_KEY_RE.sub(
        lambda match: f'{match.group("prefix")}"{match.group("key")}":',
        arguments_text,
    )

    try:
        parsed = json.loads(normalized)
    except json.JSONDecodeError as exc:
        raise ValueError(
            "Invalid native tool arguments after "
            f"normalization: {exc}; "
            f"arguments={arguments_text!r}"
        ) from exc

    if not isinstance(parsed, dict):
        raise ValueError("Tool arguments must be a JSON object")

    return json.dumps(
        parsed,
        ensure_ascii=False,
        separators=(",", ":"),
    )


def resolve_generated_tool_name(
    generated_name: str,
    allowed_names: Sequence[str],
) -> Optional[str]:
    """
    Resolve exact or namespaced tool names.

    Supported examples:

        search_web
        functions.search_web
        default_api.search_web
        functions::search_web
    """
    generated_name = str(generated_name or "").strip()

    if not generated_name:
        return None

    normalized_allowed = {
        str(name).strip() for name in allowed_names if str(name).strip()
    }

    if generated_name in normalized_allowed:
        return generated_name

    for separator in ("::", "."):
        if separator not in generated_name:
            continue

        bare_name = generated_name.rsplit(
            separator,
            1,
        )[-1].strip()

        if bare_name in normalized_allowed:
            return bare_name

    return None


class ModelProtocolParser:
    """
    Incrementally parse raw local-model output.

    This single state machine handles:

    - ordinary visible assistant content
    - <think>...</think> reasoning
    - Gemma-style channel markers
    - standard JSON tool calls
    - Gemma native tool calls
    - protocol markers split across arbitrary chunks

    tool_policy:

        disabled
            Tool calls are disabled.

            If the model accidentally emits a tool-call block,
            suppress it completely. Never expose the marker or
            payload as ordinary assistant content.

        auto
            Normal assistant content and valid tool calls are
            both allowed.

        required
            At least one valid tool call must be emitted.

            Ordinary text is still parsed, but the caller can
            reject the response if no complete tool call exists.

        forced
            At least one valid call to forced_tool must be emitted.

    Events:

        ParserEvent(
            kind="content",
            text="visible text",
        )

        ParserEvent(
            kind="reasoning",
            text="reasoning text",
        )

        ParserEvent(
            kind="tool_start",
            index=0,
            call_id="call_...",
            name="search_web",
        )

        ParserEvent(
            kind="arguments_delta",
            text='{"query":"hello"}',
            index=0,
            call_id="call_...",
        )

        ParserEvent(
            kind="tool_end",
            index=0,
            call_id="call_...",
        )

        ParserEvent(
            kind="warning",
            text="warning description",
        )

    Safety rules:

    1. A possible partial control marker remains buffered until
       it is proven to be ordinary text.

    2. Tool-call markers and payloads are never emitted as
       content.

    3. Invalid or incomplete tool calls are never converted back
       into visible content.

    4. Unterminated reasoning blocks are never converted into
       visible content.

    5. Text in an explicit tool channel is treated as protocol
       material rather than visible assistant content.
    """

    def __init__(
        self,
        allowed_tools: Sequence[str] = (),
        *,
        tool_policy: str = "disabled",
        forced_tool: Optional[str] = None,
        parallel_tool_calls: bool = True,
        expose_reasoning: bool = False,
    ):
        valid_tool_policies = {
            "disabled",
            "auto",
            "required",
            "forced",
        }

        if tool_policy not in valid_tool_policies:
            raise ValueError(
                "Invalid tool_policy: "
                f"{tool_policy!r}. "
                "Expected one of: "
                "disabled, auto, required, forced"
            )

        self.allowed_tools = tuple(
            str(name).strip() for name in allowed_tools if str(name).strip()
        )

        self.tool_policy = tool_policy

        self.forced_tool = str(forced_tool or "").strip() or None

        self.parallel_tool_calls = bool(parallel_tool_calls)

        self.expose_reasoning = bool(expose_reasoning)

        if self.tool_policy == "forced" and not self.forced_tool:
            raise ValueError("forced_tool must be supplied when tool_policy='forced'")

        if self.forced_tool and self.forced_tool not in self.allowed_tools:
            raise ValueError(
                f"forced_tool is not present in allowed_tools: {self.forced_tool!r}"
            )

        # Raw text that has not yet been safely classified.
        self.buffer = ""

        # Current channel:
        #
        # None
        # thought
        # analysis
        # reasoning
        # tool
        # final
        self.current_channel: Optional[str] = None

        # True after receiving <|channel> or <|channel|>,
        # while waiting for the channel name. The name itself may be
        # split across multiple model-output chunks.
        self.awaiting_channel_name = False

        # Whether the parser is currently inside:
        #
        #   <think> ... </think>
        self.inside_thinking = False

        # Whether the parser is currently inside:
        #
        #   <tool_call> ... </tool_call>
        #
        # or:
        #
        #   <|tool_call> ... <tool_call|>
        self.inside_tool_call = False

        # Current tool-call payload without opening/closing markers.
        self.tool_payload = ""

        # Number of complete and valid calls emitted.
        self.completed_calls = 0

        # First fatal parser error.
        self.error: Optional[str] = None

    # ========================================================
    # Public incremental interface
    # ========================================================

    def feed(
        self,
        chunk: str,
    ) -> list:
        """
        Feed one raw model-output chunk.

        The returned events are safe to convert to OpenAI streaming
        deltas immediately.

        This method may return no events when the chunk ends with a
        possible partial protocol marker.

        Example:

            chunk 1:
                "hello <|tool_"

            result:
                content event for "hello "
                while "<|tool_" remains buffered

            chunk 2:
                "call>call:search_web{...}<tool_call|>"

            result:
                tool events
        """
        if self.error:
            return []

        if not chunk:
            return []

        self.buffer += str(chunk)

        events: list[ParserEvent] = []

        while self.buffer and not self.error:
            # ====================================================
            # State 0: channel opening marker was received, but the
            # channel name may still be incomplete.
            # ====================================================
            if self.awaiting_channel_name:
                made_progress, warning_event = self._consume_channel_name()

                if warning_event is not None:
                    events.append(warning_event)

                if self.awaiting_channel_name:
                    # The current buffer is only a partial channel name.
                    # Wait for the next model-output chunk.
                    break

                if made_progress:
                    continue

            # ====================================================
            # State 1: currently inside a tool-call payload
            # ====================================================
            if self.inside_tool_call:
                close_marker = _find_first_marker(
                    self.buffer,
                    CLOSE_MARKERS,
                )

                if close_marker is None:
                    # No complete closing marker is available yet.
                    #
                    # Preserve a suffix that may be the beginning of
                    # a closing marker split across model chunks.
                    keep_length = _longest_marker_prefix_suffix(
                        self.buffer,
                        CLOSE_MARKERS,
                    )

                    safe_length = len(self.buffer) - keep_length

                    if safe_length > 0:
                        self.tool_payload += self.buffer[:safe_length]

                    self.buffer = self.buffer[safe_length:]

                    break

                close_start, close_end = close_marker[:2]

                # Everything before the close marker belongs to the
                # current tool-call payload.
                self.tool_payload += self.buffer[:close_start]

                # Remove the payload and closing marker.
                self.buffer = self.buffer[close_end:]

                events.extend(self._finish_tool_call())

                continue

            # ====================================================
            # State 2: currently inside a reasoning block
            # ====================================================
            if self.inside_thinking:
                close_match = THINK_CLOSE_RE.search(self.buffer)

                if close_match is None:
                    # The closing marker might be split across chunks.
                    keep_length = _longest_marker_prefix_suffix(
                        self.buffer,
                        ("</think>",),
                    )

                    safe_length = len(self.buffer) - keep_length

                    reasoning_text = self.buffer[:safe_length]

                    self.buffer = self.buffer[safe_length:]

                    if reasoning_text and self.expose_reasoning:
                        events.append(
                            ParserEvent(
                                kind="reasoning",
                                text=reasoning_text,
                            )
                        )

                    break

                reasoning_text = self.buffer[: close_match.start()]

                if reasoning_text and self.expose_reasoning:
                    events.append(
                        ParserEvent(
                            kind="reasoning",
                            text=reasoning_text,
                        )
                    )

                # Remove reasoning text and </think>.
                self.buffer = self.buffer[close_match.end() :]

                self.inside_thinking = False
                continue

            # ====================================================
            # State 3: ordinary protocol scanning
            # ====================================================

            candidates: list[
                tuple[
                    int,
                    int,
                    str,
                    Optional[str],
                ]
            ] = []

            # ----------------------------------------------------
            # Channel opening marker
            #
            # Examples:
            #   <|channel>
            #   <|channel|>
            # ----------------------------------------------------
            channel_open_marker = _find_first_marker(
                self.buffer,
                CHANNEL_OPEN_MARKERS,
            )

            if channel_open_marker is not None:
                candidates.append(
                    (
                        channel_open_marker[0],
                        channel_open_marker[1],
                        "channel_open",
                        None,
                    )
                )

            # ----------------------------------------------------
            # Channel closing marker
            #
            # Examples:
            #   <channel|>
            #   </channel>
            #   <|/channel|>
            # ----------------------------------------------------
            channel_close_marker = _find_first_marker(
                self.buffer,
                CHANNEL_CLOSE_MARKERS,
            )

            if channel_close_marker is not None:
                candidates.append(
                    (
                        channel_close_marker[0],
                        channel_close_marker[1],
                        "channel_close",
                        None,
                    )
                )

            # ----------------------------------------------------
            # Think opening marker
            # ----------------------------------------------------
            think_match = THINK_OPEN_RE.search(self.buffer)

            if think_match is not None:
                candidates.append(
                    (
                        think_match.start(),
                        think_match.end(),
                        "think",
                        None,
                    )
                )

            # ----------------------------------------------------
            # Tool-call opening marker
            # ----------------------------------------------------
            tool_marker = _find_first_marker(
                self.buffer,
                OPEN_MARKERS,
            )

            if tool_marker is not None:
                candidates.append(
                    (
                        tool_marker[0],
                        tool_marker[1],
                        "tool",
                        None,
                    )
                )

            # ----------------------------------------------------
            # Process the earliest complete protocol marker.
            # ----------------------------------------------------
            if candidates:
                marker = min(
                    candidates,
                    key=lambda item: item[0],
                )
                marker_start, marker_end, marker_kind = marker[:3]

                # Text before the marker has been proven safe.
                safe_text = self.buffer[:marker_start]

                events.extend(self._emit_plain_text(safe_text))

                # Remove safe text and the complete protocol marker.
                self.buffer = self.buffer[marker_end:]

                if marker_kind == "channel_open":
                    # The channel name may arrive in a later chunk.
                    self.awaiting_channel_name = True

                elif marker_kind == "channel_close":
                    self.current_channel = None
                    self.awaiting_channel_name = False

                elif marker_kind == "think":
                    self.inside_thinking = True

                elif marker_kind == "tool":
                    self.inside_tool_call = True
                    self.tool_payload = ""

                continue

            # ====================================================
            # No complete marker is currently available.
            # ====================================================

            possible_protocol_markers = (
                tuple(OPEN_MARKERS)
                + tuple(CHANNEL_OPEN_MARKERS)
                + tuple(CHANNEL_CLOSE_MARKERS)
                + ("<think>",)
            )

            keep_length = _longest_marker_prefix_suffix(
                self.buffer,
                possible_protocol_markers,
            )

            safe_length = len(self.buffer) - keep_length

            safe_text = self.buffer[:safe_length]

            self.buffer = self.buffer[safe_length:]

            events.extend(self._emit_plain_text(safe_text))

            # We have emitted all currently safe text. Any remaining
            # suffix must wait for the next chunk.
            break

        return events

    def finish(
        self,
    ) -> list:
        """
        Finish the logical model response.

        Call this exactly once after the model worker reports completion.

        Safety behavior:

        - Incomplete tool calls are discarded and reported as errors.
        - Unterminated reasoning blocks are discarded.
        - Partial protocol markers remaining at EOF are discarded.
        - required/forced mode reports an error if no valid call
          completed.
        """
        events: list[ParserEvent] = []

        if self.awaiting_channel_name:
            self.awaiting_channel_name = False
            self.current_channel = None
            self.buffer = ""

            events.append(
                ParserEvent(
                    kind="warning",
                    text=("Stream ended while waiting for a channel name"),
                )
            )

        if self.error:
            return events

        # --------------------------------------------------------
        # An incomplete tool call must never become visible text.
        # --------------------------------------------------------
        if self.inside_tool_call:
            self.error = "Stream ended inside a tool call"

            self.inside_tool_call = False
            self.tool_payload = ""
            self.buffer = ""

            events.append(
                ParserEvent(
                    kind="warning",
                    text=self.error,
                )
            )

            return events

        # --------------------------------------------------------
        # An incomplete reasoning block must never become visible.
        # --------------------------------------------------------
        if self.inside_thinking:
            self.inside_thinking = False
            self.buffer = ""

        # --------------------------------------------------------
        # Flush ordinary remaining text, but not partial protocol
        # markers.
        # --------------------------------------------------------
        elif self.buffer:
            possible_markers = (
                tuple(OPEN_MARKERS)
                + tuple(CHANNEL_OPEN_MARKERS)
                + tuple(CHANNEL_CLOSE_MARKERS)
                + ("<think>",)
            )

            lowered_buffer = self.buffer.lower()

            is_partial_protocol_marker = any(
                marker.lower().startswith(lowered_buffer) for marker in possible_markers
            )

            if not is_partial_protocol_marker:
                events.extend(self._emit_plain_text(self.buffer))

            self.buffer = ""

        # --------------------------------------------------------
        # Enforce required/forced tool policy.
        # --------------------------------------------------------
        if (
            self.tool_policy
            in {
                "required",
                "forced",
            }
            and self.completed_calls == 0
        ):
            self.error = "Model did not emit a valid required tool call"

            events.append(
                ParserEvent(
                    kind="warning",
                    text=self.error,
                )
            )

        return events

    # ========================================================
    # Plain text/channel routing
    # ========================================================

    def _emit_plain_text(
        self,
        text: str,
    ) -> list:
        """
        Route non-protocol text according to the current channel.

        thought / analysis / reasoning:
            Emit reasoning only when expose_reasoning=True.

        tool:
            Suppress. Tool channel text is protocol material and
            must never enter delta.content.

        final / no channel:
            Emit visible assistant content.
        """
        if not text:
            return []

        if self.current_channel in {
            "thought",
            "analysis",
            "reasoning",
        }:
            if not self.expose_reasoning:
                return []

            return [
                ParserEvent(
                    kind="reasoning",
                    text=text,
                )
            ]

        if self.current_channel == "tool":
            return []

        return [
            ParserEvent(
                kind="content",
                text=text,
            )
        ]

    # ========================================================
    # Tool-name validation
    # ========================================================

    def _resolve_tool_name(
        self,
        generated_name: str,
    ) -> str:
        """
        Resolve and validate an exact or namespaced tool name.
        """
        resolved_name = resolve_generated_tool_name(
            generated_name,
            self.allowed_tools,
        )

        if resolved_name is None:
            raise ValueError(f"Unknown or invalid tool: {generated_name!r}")

        if self.forced_tool and resolved_name != self.forced_tool:
            raise ValueError(
                "Model emitted a different tool "
                "from the forced tool: "
                f"{resolved_name!r} != "
                f"{self.forced_tool!r}"
            )

        return resolved_name

    # ========================================================
    # Tool payload decoding
    # ========================================================

    def _repair_tool_payload_closers(
        self,
        payload: str,
    ) -> tuple[str, str]:
        """
        Attempt a conservative trailing-bracket repair.

        Returns:

            repaired_payload,
            appended_closers

        If no repair is required:

            appended_closers == ""

        This method only adds missing trailing '}' and ']'.
        """
        original_payload = str(payload or "").strip()

        if not original_payload:
            raise ValueError("Cannot repair empty tool-call payload")

        # Convert private quote tokens first, otherwise the bracket
        # scanner may not recognize that braces inside strings are
        # actually quoted.
        canonical_payload = _canonicalize_native_tool_tokens(original_payload)

        repaired_payload = _complete_missing_json_closers(
            canonical_payload,
            max_missing_closers=8,
        )

        appended_closers = repaired_payload[len(canonical_payload) :]

        return (
            repaired_payload,
            appended_closers,
        )

    def _decode_tool_payload(
        self,
        payload: str,
    ) -> tuple[str, str]:
        """
        Parse one complete tool-call payload.

        Returns:

            (
                resolved_tool_name,
                strict_arguments_json,
            )

        Supports:

            call:search_web{query:"hello"}

            call:search_web{
                query:<|">hello<|">
            }

            {
                "name": "search_web",
                "arguments": {
                    "query": "hello"
                }
            }

            {
                "function": {
                    "name": "search_web",
                    "arguments": {
                        "query": "hello"
                    }
                }
            }
        """
        raw_payload = str(payload or "").strip()

        if not raw_payload:
            raise ValueError("Empty tool-call payload")

        # --------------------------------------------------------
        # Gemma native dialect
        # --------------------------------------------------------
        native_match = NATIVE_TOOL_HEAD_RE.match(raw_payload)

        if native_match is not None:
            generated_name = native_match.group("name")

            resolved_name = self._resolve_tool_name(generated_name)

            arguments_text = raw_payload[native_match.start("args") :]

            arguments_text = _canonicalize_native_tool_tokens(arguments_text)

            complete_end = _find_complete_json_value_end(arguments_text)

            if complete_end is None:
                raise ValueError("Native tool arguments are incomplete")

            trailing_text = arguments_text[complete_end:].strip()

            if trailing_text:
                raise ValueError(
                    f"Unexpected text after native tool arguments: {trailing_text!r}"
                )

            arguments_json = _normalize_native_tool_arguments(
                arguments_text[:complete_end]
            )

            return (
                resolved_name,
                arguments_json,
            )

        # --------------------------------------------------------
        # Standard JSON dialect
        # --------------------------------------------------------
        normalized_payload = _canonicalize_native_tool_tokens(raw_payload)

        decoder = json.JSONDecoder()

        try:
            payload_object, decoded_end = decoder.raw_decode(normalized_payload)
        except json.JSONDecodeError as exc:
            raise ValueError(f"Invalid JSON tool-call payload: {exc}") from exc

        trailing_text = normalized_payload[decoded_end:].strip()

        if trailing_text:
            raise ValueError(
                f"Unexpected text after JSON tool-call payload: {trailing_text!r}"
            )

        if not isinstance(
            payload_object,
            dict,
        ):
            raise ValueError("Tool-call payload must be an object")

        nested_function = payload_object.get("function")

        source = (
            nested_function
            if isinstance(
                nested_function,
                dict,
            )
            else payload_object
        )

        if not isinstance(source, dict):
            raise ValueError("Tool-call function must be an object")

        generated_name = str(source.get("name") or "")

        resolved_name = self._resolve_tool_name(generated_name)

        arguments = source.get(
            "arguments",
            {},
        )

        if arguments is None:
            arguments = {}

        if isinstance(arguments, str):
            try:
                parsed_arguments = json.loads(arguments)
            except json.JSONDecodeError as exc:
                raise ValueError(
                    f"Tool arguments string contains invalid JSON: {exc}"
                ) from exc

            if not isinstance(
                parsed_arguments,
                dict,
            ):
                raise ValueError("Tool arguments string must contain a JSON object")

            arguments_json = json.dumps(
                parsed_arguments,
                ensure_ascii=False,
                separators=(",", ":"),
            )

        else:
            if not isinstance(
                arguments,
                dict,
            ):
                raise ValueError("Tool arguments must be an object")

            arguments_json = json.dumps(
                arguments,
                ensure_ascii=False,
                separators=(",", ":"),
            )

        return (
            resolved_name,
            arguments_json,
        )

    # ========================================================
    # Tool-call completion
    # ========================================================

    def _finish_tool_call(
        self,
    ) -> list[ParserEvent]:
        """
        Validate and emit the current complete tool call.

        Parsing strategy:

        1. Try the original payload without modification.
        2. If parsing fails, conservatively append only missing trailing
        object/array closers.
        3. Retry parsing the repaired payload.
        4. If repair fails, suppress the malformed payload and set
        self.error.

        The malformed payload is never emitted as assistant content.
        """
        self.inside_tool_call = False

        original_payload = self.tool_payload
        self.tool_payload = ""

        # --------------------------------------------------------
        # Tool calling is disabled
        # --------------------------------------------------------
        #
        # The model produced a tool call even though this request had
        # no enabled tools. Suppress the entire block.
        #
        if self.tool_policy == "disabled":
            _llm_log.warning(
                "Suppressed model tool call because "
                "tool calling is disabled: payload=%r",
                original_payload[:500],
            )

            return [
                ParserEvent(
                    kind="warning",
                    text=(
                        "Suppressed model tool call because tool calling is disabled"
                    ),
                )
            ]

        # --------------------------------------------------------
        # Enforce parallel_tool_calls=False
        # --------------------------------------------------------
        if not self.parallel_tool_calls and self.completed_calls >= 1:
            self.error = (
                "Model emitted multiple tool calls while parallel_tool_calls=false"
            )

            return [
                ParserEvent(
                    kind="warning",
                    text=self.error,
                )
            ]

        # --------------------------------------------------------
        # First attempt: parse the original payload exactly as emitted
        # --------------------------------------------------------
        repaired = False
        appended_closers = ""

        try:
            (
                resolved_name,
                arguments_json,
            ) = self._decode_tool_payload(original_payload)

        except Exception as original_error:
            # ----------------------------------------------------
            # Second attempt: append only missing trailing } or ]
            # ----------------------------------------------------
            try:
                (
                    repaired_payload,
                    appended_closers,
                ) = self._repair_tool_payload_closers(original_payload)

                # If no characters were appended, the original failure
                # was not caused by missing trailing brackets.
                if not appended_closers:
                    raise ValueError(
                        "Payload does not have missing trailing object/array closers"
                    )

                (
                    resolved_name,
                    arguments_json,
                ) = self._decode_tool_payload(repaired_payload)

                repaired = True

                _llm_log.warning(
                    "Accepted model tool call after appending "
                    "missing trailing closers: "
                    "appended=%r original_error=%s "
                    "original_payload=%r repaired_payload=%r",
                    appended_closers,
                    original_error,
                    original_payload[:500],
                    repaired_payload[:500],
                )

            except Exception as repair_error:
                self.error = (
                    "Invalid model tool call. "
                    f"Original parse error: {original_error}. "
                    f"Trailing-closer repair failed: {repair_error}"
                )

                _llm_log.warning(
                    "Suppressing invalid model tool call: error=%s payload=%r",
                    self.error,
                    original_payload[:500],
                )

                return [
                    ParserEvent(
                        kind="warning",
                        text=self.error,
                    )
                ]

        # --------------------------------------------------------
        # Create OpenAI-compatible tool-call metadata
        # --------------------------------------------------------
        call_index = self.completed_calls

        call_id = f"call_{time.monotonic_ns()}_{call_index}"

        self.completed_calls += 1
        events = []

        if repaired:
            events.append(
                ParserEvent(
                    kind="warning",
                    text=(
                        "Accepted model tool call after "
                        "appending missing trailing closers: "
                        f"{appended_closers!r}"
                    ),
                )
            )
        events.extend(
            [
                ParserEvent(
                    kind="tool_start",
                    index=call_index,
                    call_id=call_id,
                    name=resolved_name,
                ),
                ParserEvent(
                    kind="arguments_delta",
                    text=arguments_json,
                    index=call_index,
                    call_id=call_id,
                ),
                ParserEvent(
                    kind="tool_end",
                    index=call_index,
                    call_id=call_id,
                ),
            ]
        )

        # Optional diagnostic event.
        #
        # This is logged server-side by serialize_parser_events().
        # It is not emitted into delta.content.
        # if warning_text:
        #     events.append(
        #         ParserEvent(
        #             kind="warning",
        #             text=warning_text,
        #         )
        #     )

        return events

    def _consume_channel_name(
        self,
    ) -> tuple[bool, Optional[ParserEvent]]:
        """
        Consume a channel name after a channel opening marker.

        Returns:
            consumed:
                True if parsing made progress or needs more data.

            warning:
                Optional warning event for an invalid channel name.

        Supported:

            <|channel>thought
            <|channel|>analysis
            <|channel>tool
            <|channel>final

        The channel name may be split across chunks:

            chunk 1: <|channel>tho
            chunk 2: ught
        """
        if not self.awaiting_channel_name:
            return False, None

        # Whitespace between the marker and name is protocol syntax.
        self.buffer = self.buffer.lstrip()

        if not self.buffer:
            return True, None

        lowered_buffer = self.buffer.lower()

        # Complete channel name.
        for channel_name in CHANNEL_NAMES:
            if lowered_buffer.startswith(channel_name):
                self.current_channel = channel_name

                self.buffer = self.buffer[len(channel_name) :]

                self.awaiting_channel_name = False

                return True, None

        # Partial channel name split across chunks.
        for channel_name in CHANNEL_NAMES:
            if channel_name.startswith(lowered_buffer):
                return True, None

        # We have enough text to determine that this is not a valid
        # channel name. Suppress the malformed protocol prefix rather
        # than leaking it to visible content.
        preview = self.buffer[:80]

        self.awaiting_channel_name = False
        self.current_channel = None
        self.buffer = ""

        return (
            True,
            ParserEvent(
                kind="warning",
                text=(
                    "Invalid or unsupported channel name "
                    f"after channel marker: {preview!r}"
                ),
            ),
        )


def parse_complete_response(
    text: str,
    *,
    allowed_tools: Sequence[str] = (),
    tool_policy: str = "disabled",
    forced_tool: Optional[str] = None,
    parallel_tool_calls: bool = True,
    expose_reasoning: bool = False,
) -> tuple[
    list[dict],
    Optional[str],
    Optional[str],
    Optional[str],
]:
    """
    Parse one complete model response using the same incremental
    parser used by streaming responses.

    Returns:

        (
            tool_calls,
            visible_content,
            reasoning_content,
            parse_error,
        )

    tool_calls uses OpenAI-compatible structure:

        [
            {
                "id": "call_...",
                "type": "function",
                "function": {
                    "name": "search_web",
                    "arguments": "{\"query\":\"hello\"}",
                },
            }
        ]

    This function deliberately feeds the complete response through
    ModelProtocolParser rather than maintaining a separate non-streaming
    parser implementation.
    """
    parser = ModelProtocolParser(
        allowed_tools=allowed_tools,
        tool_policy=tool_policy,
        forced_tool=forced_tool,
        parallel_tool_calls=parallel_tool_calls,
        expose_reasoning=expose_reasoning,
    )

    events: list[ParserEvent] = []

    if text:
        events.extend(parser.feed(str(text)))

    events.extend(parser.finish())

    visible_parts: list[str] = []
    reasoning_parts: list[str] = []

    tool_calls_by_index: dict[
        int,
        dict,
    ] = {}

    completed_tool_indices: set[int] = set()

    for event in events:
        if event.kind == "content":
            visible_parts.append(event.text)
            continue

        if event.kind == "reasoning":
            reasoning_parts.append(event.text)
            continue

        if event.kind == "tool_start":
            if event.index is None or not event.call_id or not event.name:
                continue

            tool_calls_by_index[event.index] = {
                "id": event.call_id,
                "type": "function",
                "function": {
                    "name": event.name,
                    "arguments": "",
                },
            }

            continue

        if event.kind == "arguments_delta":
            if event.index is None:
                continue

            tool_call = tool_calls_by_index.get(event.index)

            if tool_call is None:
                continue

            tool_call["function"]["arguments"] += event.text

            continue

        if event.kind == "tool_end":
            if event.index is not None:
                completed_tool_indices.add(event.index)

            continue

    tool_calls = [
        tool_calls_by_index[index]
        for index in sorted(completed_tool_indices)
        if index in tool_calls_by_index
    ]

    visible_content = "".join(visible_parts)

    reasoning_content = "".join(reasoning_parts)

    return (
        tool_calls,
        visible_content or None,
        reasoning_content or None,
        parser.error,
    )


class StreamingStopFilter:
    """
    Incrementally remove actual EOS markers from model output.

    This filter intentionally does not contain:

        <tool_call>
        <|tool_call>
        <|channel>
        <think>

    Those are protocol markers and must go through
    ModelProtocolParser.

    The filter retains a possible partial EOS marker at the end of
    each chunk so that this does not leak:

        chunk 1:
            hello<|im_

        chunk 2:
            end|>

    Output:

        hello
    """

    def __init__(
        self,
        stop_markers: Sequence[str] = CHAT_EOS_MARKERS,
    ):
        self.stop_markers = tuple(str(marker) for marker in stop_markers if str(marker))

        self.buffer = ""
        self.stopped = False

    def feed(
        self,
        text: str,
    ) -> tuple[str, bool]:
        """
        Feed one raw model-output chunk.

        Returns:

            (
                text_safe_for_protocol_parser,
                hit_stop_marker,
            )
        """
        if self.stopped:
            return "", True

        if not text:
            return "", False

        self.buffer += str(text)

        marker_match = _find_first_marker(
            self.buffer,
            self.stop_markers,
        )

        if marker_match is not None:
            marker_start = marker_match[0]

            safe_text = self.buffer[:marker_start]

            self.buffer = ""
            self.stopped = True

            return safe_text, True

        keep_length = _longest_marker_prefix_suffix(
            self.buffer,
            self.stop_markers,
        )

        safe_length = len(self.buffer) - keep_length

        safe_text = self.buffer[:safe_length]

        self.buffer = self.buffer[safe_length:]

        return safe_text, False

    def finish(
        self,
    ) -> str:
        """
        Flush remaining non-EOS text at the end of generation.

        A dangling partial EOS marker is discarded.
        """
        if self.stopped:
            self.buffer = ""
            return ""

        remaining = self.buffer
        self.buffer = ""

        if not remaining:
            return ""

        lowered_remaining = remaining.lower()

        is_partial_stop_marker = any(
            marker.lower().startswith(lowered_remaining) for marker in self.stop_markers
        )

        if is_partial_stop_marker:
            return ""

        return remaining


def parser_events_to_chat_sse(
    parser_events: Sequence[ParserEvent],
    *,
    prompt_id: str,
    created: int,
    model_name: str,
    enable_thinking: bool,
    role_already_sent: bool,
) -> tuple[list[str], bool]:
    """
    Convert parser events into OpenAI-compatible SSE strings.

    This helper expects the server to provide:

        _make_chat_content_chunk(...)
        _make_chat_reasoning_chunk(...)
        _make_chat_tool_chunk(...)

    Returns:

        (
            sse_events,
            role_sent,
        )

    The returned role_sent value must be carried forward by the
    caller for subsequent chunks.
    """
    sse_events: list[str] = []

    role_sent = bool(role_already_sent)

    for event in parser_events:
        if event.kind == "content":
            if not event.text:
                continue

            sse_events.append(
                _make_chat_content_chunk(
                    prompt_id=prompt_id,
                    created=created,
                    model_name=model_name,
                    text=event.text,
                    include_role=not role_sent,
                )
            )

            role_sent = True
            continue

        if event.kind == "reasoning":
            if not enable_thinking or not event.text:
                continue

            sse_events.append(
                _make_chat_reasoning_chunk(
                    prompt_id=prompt_id,
                    created=created,
                    model_name=model_name,
                    text=event.text,
                    include_role=not role_sent,
                )
            )

            role_sent = True
            continue

        if event.kind == "tool_start":
            if event.index is None or not event.call_id or not event.name:
                continue

            sse_events.append(
                _make_chat_tool_chunk(
                    prompt_id=prompt_id,
                    created=created,
                    model_name=model_name,
                    call_index=event.index,
                    call_id=event.call_id,
                    function_name=event.name,
                    arguments_delta="",
                    include_role=not role_sent,
                )
            )

            role_sent = True
            continue

        if event.kind == "arguments_delta":
            if event.index is None:
                continue

            sse_events.append(
                _make_chat_tool_chunk(
                    prompt_id=prompt_id,
                    created=created,
                    model_name=model_name,
                    call_index=event.index,
                    arguments_delta=event.text,
                )
            )

            continue

        if event.kind == "tool_end":
            # No separate OpenAI SSE event is required.
            #
            # The response finishes later with:
            #
            #   finish_reason="tool_calls"
            continue

        if event.kind == "warning":
            # Keep warnings server-side.
            #
            # Do not send malformed protocol payloads to delta.content.
            _http_log.warning(
                "Model protocol parser warning: %s",
                event.text,
            )

    return (
        sse_events,
        role_sent,
    )


class RerankPayload(TypedDict):
    scores: list[float]
    score_method: str


def _llm_stop_markers() -> List[str]:
    """Return text markers that should terminate visible model output."""
    markers = [
        # Tool markers are visible only in /v1/chat/completions tool mode.
        # Plain chat and both completion endpoints must never expose them.
        "<tool_call>",
        "<|tool_call|>",
        "<|fim_prefix|>",
        "<|fim_suffix|>",
        "<|fim_middle|>",
        "<|fim_pad|>",
        "<|im_end|>",
        "<|endoftext|>",
        "<|eot_id|>",
        "<|end|>",
        "</s>",
    ]

    try:
        eos_hook = get_port_hook("local_llm_eos_token")
        eos = eos_hook() if callable(eos_hook) else None
        if eos:
            markers.insert(0, eos)
    except Exception:
        pass

    # de-duplicate while preserving order
    seen = set()
    out = []
    for m in markers:
        if m and m not in seen:
            seen.add(m)
            out.append(m)
    return out


def cut_at_llm_stop_marker(text: str) -> tuple[str, bool]:
    """
    Cut text at the earliest visible stop marker.
    Returns: (cleaned_text, hit_stop_marker)
    """
    if not text:
        return "", False

    earliest = None

    for marker in _llm_stop_markers():
        idx = text.find(marker)
        if idx != -1 and (earliest is None or idx < earliest):
            earliest = idx

    if earliest is None:
        return text, False

    return text[:earliest], True


def cut_at_stop_sequences(text: str, stop_sequences: list[str]) -> tuple[str, bool]:
    if not text or not stop_sequences:
        return text or "", False

    earliest = None

    for s in stop_sequences:
        if not s:
            continue

        idx = text.find(s)

        if idx != -1 and (earliest is None or idx < earliest):
            earliest = idx

    if earliest is None:
        return text, False

    return text[:earliest], True


def strip_llm_artifacts(text: str, remove_reasoning: bool = True) -> str:
    """
    Remove model-side artifacts from raw mlx_lm output.

    Handles:
    - reasoning traces:
      - <think>...</think>
      - reasoning...</think>answer
      - <think>reasoning...
    - chat / EOS special markers:
      - <|im_end|>
      - <|endoftext|>
      - <|eot_id|>
      - <|end|>
      - </s>
    - HTML-escaped variants
    - echoed labels
    """
    if not text:
        return ""

    text = text.strip()

    # Normalize common escaped markers.
    text = text.replace("&lt;", "<").replace("&gt;", ">").replace("&amp;", "&")

    if remove_reasoning:
        # If there is any closing think tag, keep only content after the LAST one.
        # This handles: reasoning...</think>final answer
        close_matches = list(re.finditer(r"</think\s*>", text, flags=re.IGNORECASE))
        if close_matches:
            text = text[close_matches[-1].end() :].strip()

        # Remove complete think blocks that still remain.
        text = re.sub(
            r"<think\b[^>]*>.*?</think\s*>",
            "",
            text,
            flags=re.IGNORECASE | re.DOTALL,
        ).strip()

        # Remove dangling opening think block.
        text = re.sub(
            r"<think\b[^>]*>.*",
            "",
            text,
            flags=re.IGNORECASE | re.DOTALL,
        ).strip()

    # Cut at EOS/chat markers like <|im_end|>.
    text, _ = cut_at_llm_stop_marker(text)
    text = text.strip()

    # Remove common answer labels.
    text = re.sub(
        r"^\s*(Corrected text|Correction|Output|Answer|Final|Final answer|"
        r"结果|修正后|修正文本|最终答案)\s*[:：]\s*",
        "",
        text,
        flags=re.IGNORECASE,
    ).strip()

    # Remove wrapping quotes if the whole answer is quoted.
    if len(text) >= 2:
        quote_pairs = [
            ('"', '"'),
            ("'", "'"),
            ("“", "”"),
            ("「", "」"),
            ("『", "』"),
        ]
        for left, right in quote_pairs:
            if text.startswith(left) and text.endswith(right):
                text = text[1:-1].strip()
                break

    return text


def strip_vlm_artifacts(text: str) -> str:
    if not text:
        return ""

    text, _ = cut_at_stop_sequences(text, VLM_STOP_SEQUENCES)

    # 清理已经泄漏出来的工具调用块
    text = re.sub(
        r"<\|tool_call\|>.*?(<tool_call\|>|$)",
        "",
        text,
        flags=re.DOTALL,
    )

    text = re.sub(
        r"<\|channel\>.*?(<channel\|>|$)",
        "",
        text,
        flags=re.DOTALL,
    )

    # 防止 GoalGoalGoal 这种退化尾巴
    text = re.sub(r"(Goal){5,}.*$", "", text, flags=re.DOTALL)

    return text.strip()


def _complete_missing_json_closers(
    text: str,
    *,
    max_missing_closers: int = 8,
) -> str:
    """
    Append only missing trailing JSON object/array closers.

    This function does not repair:

    - missing commas
    - invalid object keys
    - unescaped quotes
    - unterminated strings
    - mismatched brackets
    - unexpected closing brackets
    - malformed content in the middle

    Examples:

        {"name":"search_web","arguments":{"query":"x"}

    becomes:

        {"name":"search_web","arguments":{"query":"x"}}


        call:search_web{query:"x"

    becomes:

        call:search_web{query:"x"}


        {"name":"x","arguments":{"items":[1,2,3]}

    becomes:

        {"name":"x","arguments":{"items":[1,2,3]}}

    Args:
        text:
            Raw tool-call payload.

        max_missing_closers:
            Maximum number of trailing braces/brackets that may be
            appended. This prevents accepting severely truncated output.

    Returns:
        Original text plus any required trailing '}' or ']'.

    Raises:
        ValueError:
            If strings are unterminated, brackets are mismatched,
            an unexpected closing bracket is found, or too many
            closers would be required.
    """
    text = str(text or "")

    stack: list[str] = []

    quote_char: Optional[str] = None
    escaped = False

    for index, char in enumerate(text):
        # ----------------------------------------------------
        # Inside a quoted string
        # ----------------------------------------------------
        if quote_char is not None:
            if escaped:
                escaped = False
                continue

            if char == "\\":
                escaped = True
                continue

            if char == quote_char:
                quote_char = None

            continue

        # ----------------------------------------------------
        # Enter a quoted string
        # ----------------------------------------------------
        if char in ('"', "'"):
            quote_char = char
            continue

        # ----------------------------------------------------
        # Opening object/array
        # ----------------------------------------------------
        if char in ("{", "["):
            stack.append(char)
            continue

        # ----------------------------------------------------
        # Closing object/array
        # ----------------------------------------------------
        if char in ("}", "]"):
            if not stack:
                raise ValueError(
                    f"Unexpected closing bracket {char!r} at offset {index}"
                )

            opening = stack.pop()

            expected_closing = "}" if opening == "{" else "]"

            if char != expected_closing:
                raise ValueError(
                    "Mismatched brackets at offset "
                    f"{index}: opening={opening!r}, "
                    f"closing={char!r}, "
                    f"expected={expected_closing!r}"
                )

    # An incomplete quoted string is not safe to repair by merely
    # appending braces.
    if quote_char is not None:
        raise ValueError(
            f"Cannot repair tool payload because {quote_char!r} string is unterminated"
        )

    if len(stack) > max_missing_closers:
        raise ValueError(
            "Tool payload requires too many trailing "
            f"closers: required={len(stack)}, "
            f"maximum={max_missing_closers}"
        )

    closers: list[str] = []

    while stack:
        opening = stack.pop()

        closers.append("}" if opening == "{" else "]")

    return text + "".join(closers)

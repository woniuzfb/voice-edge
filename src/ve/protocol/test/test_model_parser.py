from __future__ import annotations

import json

from ve.testing.registry import selftest
from ve.protocol.model_parser import (
    ModelProtocolParser,
    ParserEvent,
    parse_complete_response,
)
from ve.protocol.sse import parse_bool_field


@selftest(domain="protocol.model_parser", inline=True)
def test_reasoning_and_channel_do_not_leak():
    raw = (
        "<|channel>analysis"
        "secret reasoning"
        "<|channel>final"
        "<think>"
        "hidden thinking"
        "</think>"
        "visible answer"
    )

    (
        tool_calls,
        content,
        reasoning,
        error,
    ) = parse_complete_response(
        raw,
        tool_policy="disabled",
        expose_reasoning=False,
    )

    assert tool_calls == []
    assert content == "visible answer"
    assert reasoning is None
    assert error is None


@selftest(domain="protocol.model_parser", inline=True)
def test_channel_name_split_across_chunks_does_not_leak():
    parser = ModelProtocolParser(
        allowed_tools=[
            "search_web",
        ],
        tool_policy="auto",
        expose_reasoning=False,
    )

    chunks = [
        "<|chan",
        "nel>tho",
        "ught The user is asking to search ",
        "the web for currently popular ",
        "compression algorithms.",
        "<chan",
        "nel|>",
        "Final visible answer.",
    ]

    events = []

    for chunk in chunks:
        events.extend(parser.feed(chunk))

    events.extend(parser.finish())

    visible_content = "".join(event.text for event in events if event.kind == "content")

    reasoning_content = "".join(
        event.text for event in events if event.kind == "reasoning"
    )

    assert visible_content == ("Final visible answer.")

    assert reasoning_content == ""
    assert parser.error is None


@selftest(domain="protocol.model_parser", inline=True)
def test_channel_name_split_emits_reasoning_when_enabled():
    parser = ModelProtocolParser(
        tool_policy="disabled",
        expose_reasoning=True,
    )

    chunks = [
        "<|channel>ana",
        "lysis hidden reasoning",
        "<channel|>",
        "visible answer",
    ]

    events = []

    for chunk in chunks:
        events.extend(parser.feed(chunk))

    events.extend(parser.finish())

    visible_content = "".join(event.text for event in events if event.kind == "content")

    reasoning_content = "".join(
        event.text for event in events if event.kind == "reasoning"
    )

    assert visible_content == ("visible answer")

    assert reasoning_content == (" hidden reasoning")


@selftest(domain="protocol.model_parser", inline=True)
def test_standard_json_tool_call_split_by_character():
    raw = (
        "<tool_call>"
        '{"name":"search_web",'
        '"arguments":{"query":"prime algorithms"}}'
        "</tool_call>"
    )

    parser = ModelProtocolParser(
        allowed_tools=[
            "search_web",
        ],
        tool_policy="auto",
    )

    events: list[ParserEvent] = []

    # 最严格的跨 chunk 测试：每个字符一个 chunk。
    for character in raw:
        events.extend(parser.feed(character))

    events.extend(parser.finish())

    assert parser.error is None
    assert parser.completed_calls == 1

    assert not any(event.kind == "content" for event in events)

    arguments_text = "".join(
        event.text for event in events if event.kind == "arguments_delta"
    )

    assert json.loads(arguments_text) == {"query": "prime algorithms"}


@selftest(domain="protocol.model_parser", inline=True)
def test_native_tool_call_with_private_quote_tokens():
    parser = ModelProtocolParser(
        allowed_tools=[
            "search_web",
        ],
        tool_policy="auto",
    )

    chunks = [
        "<|tool_",
        "call>call:search_web{query:<|",
        '">current popular or latest ',
        "prime number finding algorithms",
        '<|">}<tool_',
        "call|>",
    ]

    events: list[ParserEvent] = []

    for chunk in chunks:
        events.extend(parser.feed(chunk))

    events.extend(parser.finish())

    assert parser.error is None
    assert parser.completed_calls == 1

    # Tool-call protocol must not leak into assistant content.
    content = "".join(event.text for event in events if event.kind == "content")

    assert content == ""

    tool_start_events = [event for event in events if event.kind == "tool_start"]

    assert len(tool_start_events) == 1

    assert tool_start_events[0].name == "search_web"

    argument_events = [event for event in events if event.kind == "arguments_delta"]

    assert len(argument_events) == 1

    parsed_arguments = json.loads(argument_events[0].text)

    assert parsed_arguments == {
        "query": ("current popular or latest prime number finding algorithms")
    }


@selftest(domain="protocol.model_parser", inline=True)
def test_disabled_mode_suppresses_tool_call():
    raw = 'Hello.<|tool_call>call:search_web{query:"x"}<tool_call|>Done.'

    (
        tool_calls,
        content,
        reasoning,
        error,
    ) = parse_complete_response(
        raw,
        allowed_tools=[
            "search_web",
        ],
        tool_policy="disabled",
    )

    assert tool_calls == []
    assert content == "Hello.Done."
    assert reasoning is None
    assert error is None


@selftest(domain="protocol.model_parser", inline=True)
def test_repair_missing_outer_json_brace():
    parser = ModelProtocolParser(
        allowed_tools=[
            "search_web",
        ],
        tool_policy="auto",
    )

    raw = (
        "<tool_call>"
        '{"name":"search_web",'
        '"arguments":{"query":"prime algorithms"}'
        "</tool_call>"
    )

    events = parser.feed(raw)
    events += parser.finish()

    assert parser.error is None
    assert parser.completed_calls == 1

    arguments_events = [event for event in events if event.kind == "arguments_delta"]

    assert len(arguments_events) == 1

    assert json.loads(arguments_events[0].text) == {"query": "prime algorithms"}

    warning_events = [event for event in events if event.kind == "warning"]

    assert any("missing trailing closers" in event.text for event in warning_events)


@selftest(domain="protocol.model_parser", inline=True)
def test_parse_bool_field_rejects_false_string_truthiness():
    value, error = parse_bool_field(
        {"normalize_after_truncate": "false"},
        "normalize_after_truncate",
        default=True,
    )
    assert error is None
    assert value is False


@selftest(domain="protocol.model_parser", inline=True)
def test_parse_bool_field_rejects_unknown_value():
    _value, error = parse_bool_field(
        {"normalize_after_truncate": "not-a-bool"},
        "normalize_after_truncate",
        default=True,
    )
    assert error is not None


@selftest(domain="protocol.model_parser", inline=True)
def test_repair_missing_native_argument_brace():
    parser = ModelProtocolParser(
        allowed_tools=[
            "search_web",
        ],
        tool_policy="auto",
    )

    raw = '<|tool_call>call:search_web{query:<|">latest algorithms<|"><tool_call|>'

    events = parser.feed(raw)
    events += parser.finish()

    assert parser.error is None
    assert parser.completed_calls == 1

    arguments_text = "".join(
        event.text for event in events if event.kind == "arguments_delta"
    )

    assert json.loads(arguments_text) == {"query": "latest algorithms"}


@selftest(domain="protocol.model_parser", inline=True)
def test_repair_multiple_missing_closers():
    parser = ModelProtocolParser(
        allowed_tools=[
            "search_web",
        ],
        tool_policy="auto",
    )

    raw = (
        "<tool_call>"
        '{"name":"search_web",'
        '"arguments":{'
        '"filters":{'
        '"years":[2025,2026]'
        "</tool_call>"
    )

    events = parser.feed(raw)
    events += parser.finish()

    assert parser.error is None
    assert parser.completed_calls == 1

    arguments_text = "".join(
        event.text for event in events if event.kind == "arguments_delta"
    )

    assert json.loads(arguments_text) == {
        "filters": {
            "years": [
                2025,
                2026,
            ]
        }
    }


@selftest(domain="protocol.model_parser", inline=True)
def test_does_not_repair_unterminated_string():
    parser = ModelProtocolParser(
        allowed_tools=[
            "search_web",
        ],
        tool_policy="auto",
    )

    raw = (
        "<tool_call>"
        '{"name":"search_web",'
        '"arguments":{"query":"unterminated}'
        "</tool_call>"
    )

    events = parser.feed(raw)
    events += parser.finish()

    assert parser.error is not None
    assert parser.completed_calls == 0

    assert not any(event.kind == "content" for event in events)

from __future__ import annotations

import base64

from ve.testing.registry import selftest
from ve.core.config import (
    BROWSER_MODEL_ALIASES,
    DEEPSEEK_BROWSER_MODEL_TYPES,
    LLM_MODEL_ALIASES,
    LLM_MODEL_BACKENDS,
)
from ve.local_llm.embedding_rerank import resolve_llm_model_name
from ve.protocol.browser_relay import (
    BrowserRelay,
    RelayPolicy,
    _CLINE_NO_WRAP_INSTRUCTION,
    _browser_append_inline_files,
    _browser_inline_files_as_text,
    build_tool_results_block,
    compose_turn_text,
)
from ve.protocol.client_extract import (
    ClineEnvelope,
    _client_collect_inline_files,
    _client_prompt_from_message,
    _cline_result_close,
    _cline_result_open,
    _harness_client_refusal,
)
from ve.protocol.browser_relay import ClientTurn
from ve.protocol.types import ToolResult


@selftest(domain="protocol.client_extract", inline=True)
def test_browser_model_is_not_a_local_mlx_alias():
    assert not (BROWSER_MODEL_ALIASES & set(LLM_MODEL_ALIASES))
    assert not (BROWSER_MODEL_ALIASES & set(LLM_MODEL_BACKENDS))
    assert {
        "LLM:doubao",
        "LLM:qwen",
        *DEEPSEEK_BROWSER_MODEL_TYPES,
    } <= BROWSER_MODEL_ALIASES


@selftest(domain="protocol.client_extract", inline=True)
def test_browser_alias_fails_closed_in_local_resolver():
    try:
        resolve_llm_model_name("LLM:doubao")
    except ValueError as exc:
        assert "direct browser route" in str(exc)
    else:
        raise AssertionError("Browser alias leaked into local model resolver")


@selftest(domain="protocol.client_extract", inline=True)
def test_continue_attachment_notice_deleted_when_glued():
    # 回归：Continue 把 "Files attached by the user:" 作为【独立 text part】
    # 发送，_client_user_text 空串合并后它紧贴用户正文末尾且不换行。旧行锚定正则
    # 漏剥 → 泄漏进 prompt。修复后应【干净删除】、不留占位符（m365 靠 ConversationId
    # 承载文件上下文，无需 prompt 内锚点）。
    message = {
        "content": [
            {"type": "text", "text": "帮我审查下代码, 脚本也给你了"},
            {
                "type": "input_text",
                "text": (
                    "Files attached by the user:\n\n"
                    '<file_content path="a.py">\nprint(1)\n</file_content>\n'
                ),
            },
        ]
    }
    result = _client_prompt_from_message(message)
    assert result == "帮我审查下代码, 脚本也给你了", result
    assert "Files attached by the user:" not in result, result
    # 干净删除：不留 [file:] 之类占位符
    assert "[file:" not in result, result


@selftest(domain="protocol.client_extract", inline=True)
def test_continue_attachment_notice_deleted_with_leading_newline():
    message = {
        "content": (
            "问题\n"
            "Files attached by the user:\n\n"
            '<file_content path="b.py">\nX\n</file_content>\n'
        )
    }
    assert _client_prompt_from_message(message) == "问题", _client_prompt_from_message(
        message
    )


@selftest(domain="protocol.client_extract", inline=True)
def test_continue_attachment_notice_literal_mention_not_overstripped():
    # 不误删：用户正文里句中随口提到（marker 后不是换行/结尾）应保留。
    text = "我把 Files attached by the user: 这句留着"
    assert _client_prompt_from_message({"content": text}) == text


@selftest(domain="protocol.client_extract", inline=True)
def test_continue_attachment_notice_deleted_multi_files():
    message = {
        "content": [
            {"type": "text", "text": "改这两个文件"},
            {
                "type": "input_text",
                "text": (
                    "Files attached by the user:\n\n"
                    '<file_content path="a.py">\nA\n</file_content>\n\n'
                    '<file_content path="b.py">\nB\n</file_content>\n'
                ),
            },
        ]
    }
    result = _client_prompt_from_message(message)
    assert result == "改这两个文件", result
    assert "Files attached by the user:" not in result, result


@selftest(domain="protocol.client_extract", inline=True)
def test_cline_envelope_strips_model_emitted_envelope_stream_and_nonstream():
    # if the model self-wraps its answer in
    # <attempt_completion><result>…</result></attempt_completion> (because the
    # relayed classic-Cline system prompt told it to), the transport must strip
    # those tags and add exactly ONE envelope — never double-wrap, never drop.
    opening = _cline_result_open()
    closing = _cline_result_close()
    # streaming: the self-wrap arrives split across chunks (holdback across the
    # boundary); strip() removes only the tags, open_prefix() adds ours once.
    env = ClineEnvelope(True)
    out = []
    for chunk in [
        "<attempt",
        "_completion><result>",
        "ANS",
        "WER</result></attempt_completion>",
    ]:
        safe = env.strip_envelope_tags(chunk)
        if safe:
            out.append(env.open_prefix() + safe)
    assert "".join(out) + env.closing() == opening + "ANSWER" + closing
    # a truncated closing tag at stream end is protocol noise -> dropped, not
    # leaked into the answer.
    env = ClineEnvelope(True)
    first = env.open_prefix() + env.strip_envelope_tags("done")
    assert env.strip_envelope_tags("</resu") == ""  # held partial tag
    assert first == opening + "done"
    assert env.closing() == closing  # residual dropped, close emitted
    # inactive (non-cline) streaming is a byte-exact passthrough.
    assert (
        ClineEnvelope(False).strip_envelope_tags("<result>x</result>")
        == "<result>x</result>"
    )
    # non-stream wrap removes the model envelope by TAG removal (keeps prose the
    # model placed OUTSIDE its own envelope; never drops, never nests).
    env = ClineEnvelope(True)
    assert (
        env.wrap("<attempt_completion><result>A</result></attempt_completion>")
        == opening + "A" + closing
    )
    assert (
        ClineEnvelope(True).wrap(
            "pre <attempt_completion><result>A</result></attempt_completion> post"
        )
        == opening + "pre A post" + closing
    )
    # a plain answer with no model tags round-trips byte-exact through strip.
    answer = "Sure. x = 1\ndone"
    for cut in range(1, len(answer)):
        env = ClineEnvelope(True)
        assert (
            env.strip_envelope_tags(answer[:cut])
            + env.strip_envelope_tags(answer[cut:])
            == answer
        ), cut


@selftest(domain="protocol.client_extract", inline=True)
def test_compose_turn_text_no_wrap_instruction_only_for_relayed_cline():
    # the no-wrap counter-instruction is appended ONLY when
    # we actually relay a Cline system prompt (relay_prompt True + a non-empty
    # system message + client_kind == "cline"). It must never leak to Continue /
    # plain clients, and never appear without a relayed prompt.
    relay = RelayPolicy(relay_prompt=True, supports_tools=False)
    no_relay = RelayPolicy(relay_prompt=False, supports_tools=False)
    marker = _CLINE_NO_WRAP_INSTRUCTION

    def turn(system="SYS", user="hi", kind="plain"):
        return ClientTurn(system_text=system, user_text=user, client_kind=kind)

    # plain client -> no counter-instruction
    plain = compose_turn_text(relay, turn(kind="plain"))
    assert marker not in plain
    assert plain.startswith("<client_system_prompt>") and plain.rstrip().endswith("hi")
    # cline client -> counter-instruction, ordered sys < instruction < body
    cline = compose_turn_text(relay, turn(kind="cline"))
    assert marker in cline
    assert (
        cline.index("<client_system_prompt>") < cline.index(marker) < cline.index("hi")
    )
    # cline but relay_prompt False -> not added (no system prompt relayed)
    assert marker not in compose_turn_text(no_relay, turn(kind="cline"))
    # cline + relay_prompt but EMPTY system -> not added (nothing relayed)
    assert marker not in compose_turn_text(relay, turn(system="", kind="cline"))


@selftest(domain="protocol.client_extract", inline=True)
def test_cline_envelope_suppress_returns_close_when_opened():
    # in REQUIRED / AUTO+fence tool modes the transpiler
    # streams pre-fence content, which opens the Cline envelope BEFORE the tool
    # block is seen. suppress() must then return the closing tag so the handler
    # emits it before tool_calls; otherwise the client gets an unclosed
    # <result> followed by tool_calls.
    opening = _cline_result_open()
    closing = _cline_result_close()
    # opened by content -> suppress returns the close tag exactly once
    env = ClineEnvelope(True)
    assert env.open_prefix() == opening
    assert env.open_prefix() == ""
    assert env.suppress() == closing
    assert env.closing() == ""  # already closed by suppress
    assert env.suppress() == ""  # idempotent
    # tool-only turn (nothing ever streamed) -> suppress emits nothing
    assert ClineEnvelope(True).suppress() == ""
    # inactive envelope -> suppress emits nothing even after a (no-op) open
    env = ClineEnvelope(False)
    env.open_prefix()
    assert env.suppress() == ""
    # plain streaming (no tool) still closes normally at stream end
    env = ClineEnvelope(True)
    assert env.open_prefix() == opening
    assert env.closing() == closing


@selftest(domain="protocol.client_extract", inline=True)
def test_browser_inline_files_reappended_for_no_egress_families():
    # the relay strips inline <file_content> from the prompt,
    # but qwen/doubao/deepseek have no upload egress, so the file content would
    # be lost. _browser_inline_files_as_text / _browser_append_inline_files must
    # re-append the stripped file text (byte-exact) so the model still sees it.
    message_text = (
        "\u8bf7\u6539\u8fdb\u811a\u672c\n"
        '<file_content path="foo.py">\n'
        'print("hi")\nx = 1\n'
        "</file_content>\n"
        "\u8c22\u8c22"
    )
    messages = [{"role": "user", "content": message_text}]
    inline = _browser_inline_files_as_text(messages)
    assert '<file_content path="foo.py">' in inline
    assert 'print("hi")\nx = 1' in inline
    # the re-appended body is byte-exact (relies on the fixed content regex)
    files = _client_collect_inline_files({"content": message_text})
    assert base64.b64decode(files[0]["data"]).decode("utf-8") == 'print("hi")\nx = 1\n'
    # append helper: prompt then a blank line then the file block
    appended = _browser_append_inline_files("PROMPT", messages)
    assert appended.startswith("PROMPT\n\n")
    assert 'print("hi")' in appended
    # no inline files (e.g. XiaoAI plain text) -> nothing re-appended, no double
    assert _browser_inline_files_as_text([{"role": "user", "content": "hi"}]) == ""
    assert (
        _browser_append_inline_files("PROMPT", [{"role": "user", "content": "hi"}])
        == "PROMPT"
    )
    # empty prompt + files -> just the file block
    assert _browser_append_inline_files("", messages).startswith("<file_content")


@selftest(domain="protocol.client_extract", inline=True)
def test_prepared_user_text_excludes_framing_and_continuations():
    reg = {"LLM:m365-x": {"relay_prompt": True, "supports_tools": True}}
    relay = BrowserRelay(reg)
    tool_body = {
        "tools": [
            {
                "type": "function",
                "function": {
                    "name": "read_file",
                    "parameters": {"type": "object", "properties": {}},
                },
            }
        ]
    }
    msgs = [
        {"role": "system", "content": "SECRET IDE PROMPT"},
        {"role": "user", "content": "read the config"},
        {
            "role": "assistant",
            "content": "",
            "tool_calls": [
                {
                    "id": "c1",
                    "type": "function",
                    "function": {"name": "read_file", "arguments": "{}"},
                }
            ],
        },
        {"role": "tool", "tool_call_id": "c1", "content": "DATA"},
    ]
    # Fresh turn: user_text is the relay-extracted body — the composed prompt
    # carries the framing, the mirror field must not.
    fresh = relay.prepare("LLM:m365-x", tool_body, msgs[:2])
    assert fresh.user_text == "read the config"
    assert fresh.fresh_user_turn is True
    assert "<client_system_prompt>" in fresh.text
    assert "<tool_use_instructions>" in fresh.text
    assert "<" not in fresh.user_text
    # Tool-result continuation: the stale user text must not re-surface, and
    # the fresh-turn gate (which lets attachment-only turns mirror their
    # images) must be closed.
    cont = relay.prepare("LLM:m365-x", tool_body, msgs)
    assert cont.user_text == ""
    assert cont.fresh_user_turn is False


@selftest(domain="protocol.client_extract", inline=True)
def test_harness_tool_results_block_matches_relay_wire_format():
    # The follow-up prompt for the internal tool loop must be byte-identical
    # to what compose_turn_text sends for client tool continuations — the
    # model was instructed against exactly this format.
    results = [
        ToolResult(name="bash", call_id="c1", content="ok"),
        _harness_client_refusal(
            {"id": "c2", "function": {"name": "read_file", "arguments": "{}"}}
        ),
    ]
    block = build_tool_results_block(results)
    assert block.startswith("<tool_results>\n<tool_result")
    assert 'name="bash" call_id="c1"' in block
    assert 'name="read_file" call_id="c2"' in block
    assert block.endswith("</tool_results>")

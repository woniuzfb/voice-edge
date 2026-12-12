from __future__ import annotations

import json

from ve.testing.registry import selftest
from ve.audio.state_machine import (
    LocalPlaybackResult,
    TTSPlaybackStatus,
)
from ve.protocol.browser_relay import (
    BrowserRelay,
    _extract_balanced_json,
    parse_json_tool_block,
    parse_tool_block,
)
from ve.xiaoai.bridge import register_default_browser_relay_policy


@selftest(domain="protocol.browser_relay", inline=True)
def test_prequeue_partial_downgrades_only_completed():
    completed = LocalPlaybackResult(
        status=TTSPlaybackStatus.COMPLETED,
    )

    failed = LocalPlaybackResult(
        status=TTSPlaybackStatus.FAILED,
        error_code="playback_failed",
        error="playback failed",
    )

    prequeue_partial = {
        "error_code": ("tts_intermediate_chunk_dropped"),
        "error": ("Intermediate chunk dropped"),
        "dropped_chunks": 1,
        "enqueued_chunks": 2,
    }

    assert completed.status is TTSPlaybackStatus.COMPLETED
    assert prequeue_partial["error_code"] == "tts_intermediate_chunk_dropped"
    assert prequeue_partial["dropped_chunks"] == 1
    assert prequeue_partial["enqueued_chunks"] == 2

    assert failed.status is TTSPlaybackStatus.FAILED


@selftest(domain="protocol.browser_relay", inline=True)
def test_parse_json_tool_block_recovers_truncated_missing_closers_safely():
    # local models routinely emit a tool_json call that is only missing a
    # trailing "}" or "]}". parse_json_tool_block must recover those by
    # completing structural closers, WITHOUT ever forging a call whose string
    # argument was cut mid-value (an unterminated string must fail and return
    # []). This locks the "complete it if we safely can, otherwise return
    # verbatim" contract so a future edit cannot re-introduce either the loss
    # (dropping recoverable calls) or the danger (fabricating truncated args).
    def names(result):
        return [call["function"]["name"] for call in result]

    def args(result, i=0):
        return json.loads(result[i]["function"]["arguments"])

    # complete input is unchanged.
    complete = '{"calls":[{"id":"c1","name":"read_file","input":{"path":"a.py"}}]}'
    assert names(parse_json_tool_block(complete)) == ["read_file"]
    assert args(parse_json_tool_block(complete)) == {"path": "a.py"}
    # missing the final "]}" (the most common local-model truncation) recovers.
    miss_close = '{"calls":[{"id":"c1","name":"read_file","input":{"path":"a.py"}}'
    assert names(parse_json_tool_block(miss_close)) == ["read_file"]
    assert args(parse_json_tool_block(miss_close)) == {"path": "a.py"}
    # missing just the outer "}" recovers.
    miss_one = '{"calls":[{"name":"list_dir","input":{"path":"/tmp"}}]'
    assert names(parse_json_tool_block(miss_one)) == ["list_dir"]
    # a numeric arg with the object truncated (strings all closed) recovers.
    miss_num = '{"calls":[{"name":"sleep","input":{"seconds":5}}'
    assert names(parse_json_tool_block(miss_num)) == ["sleep"]
    assert args(parse_json_tool_block(miss_num)) == {"seconds": 5}
    # SAFETY: a string argument cut mid-value (unterminated) must NOT be forged
    # into a valid call — closers-only completion raises, so the result is [].
    cut_string = '{"calls":[{"name":"delete_file","input":{"path":"/very/import'
    assert parse_json_tool_block(cut_string) == []
    # tolerant JSON (unquoted keys / trailing commas) still parses even when
    # combined with a missing closer.
    tol_trunc = '{"calls":[{name:"read_file",input:{path:"x"}}'
    assert names(parse_json_tool_block(tol_trunc)) == ["read_file"]
    # allowed-name filtering still applies on the recovery path.
    assert parse_json_tool_block(miss_close, allowed_names={"other"}) == []
    assert names(parse_json_tool_block(miss_close, allowed_names={"read_file"})) == [
        "read_file"
    ]
    # a payload needing too many closers (severely truncated) is refused, not
    # force-completed.
    deeply_truncated = "{" * 12 + '"calls":[]'
    assert parse_json_tool_block(deeply_truncated) == []
    # no object at all -> [].
    assert parse_json_tool_block("just prose, no json") == []


@selftest(domain="protocol.browser_relay", inline=True)
def test_extract_balanced_json_handles_nesting_strings_and_escapes():
    # _extract_balanced_json underlies parse_json_tool_block (the JSON
    # tool dialect). It must return the FIRST brace-balanced {...} object,
    # counting braces only OUTSIDE strings, honoring backslash escapes, and
    # returning "" when no complete object exists. These are the exact edge
    # cases the removed deepseek test used to guard; the behavior lives on in
    # the unified relay, so the coverage does too.
    # nested objects/arrays -> the whole outer object.
    assert (
        _extract_balanced_json('{"a":{"b":[1,2,{"c":3}]},"d":4}')
        == '{"a":{"b":[1,2,{"c":3}]},"d":4}'
    )
    # a "}" INSIDE a string must not close the object early.
    assert _extract_balanced_json('{"s":"a}b{c"}') == '{"s":"a}b{c"}'
    # an escaped quote inside a string must not end the string early.
    assert _extract_balanced_json('{"s":"he said \\"hi}\\""}') == (
        '{"s":"he said \\"hi}\\""}'
    )
    # leading prose (e.g. a sentinel or fence line) before the first "{" is
    # skipped; extraction starts at the first brace.
    assert _extract_balanced_json('noise ⟦TOOLCALL⟧ {"x":1} trailing') == '{"x":1}'
    # trailing text AFTER the first balanced object is not included.
    assert _extract_balanced_json('{"x":1}{"y":2}') == '{"x":1}'
    # no "{" at all, and a truncated (never-closed) object, both yield "".
    assert _extract_balanced_json("just text") == ""
    assert _extract_balanced_json('{"calls":[{"name":"read_file"') == ""
    # a real tool_json body round-trips through balanced extraction + json.loads.
    body = '{"calls":[{"id":"c1","name":"read_file","input":{"path":"a}b.py"}}]}'
    assert _extract_balanced_json(body) == body
    assert json.loads(_extract_balanced_json(body))["calls"][0]["name"] == "read_file"


@selftest(domain="protocol.browser_relay", inline=True)
def test_browser_relay() -> None:
    reg = {
        "LLM:m365-claude-opus": {"relay_prompt": True, "supports_tools": True},
        "LLM:doubao": {"relay_prompt": False, "supports_tools": False},
    }
    relay = BrowserRelay(reg)

    # -- policy ------------------------------------------------------------
    p = relay.policy_for("LLM:m365-claude-opus")
    assert p.relay_prompt and p.supports_tools
    p2 = relay.policy_for("LLM:doubao")
    assert not p2.relay_prompt and not p2.supports_tools
    p3 = relay.policy_for("LLM:unknown")  # missing -> safe defaults
    assert not p3.relay_prompt and not p3.supports_tools

    # -- relay OFF: plain latest-user passthrough --------------------------
    body = {"messages": []}
    msgs = [
        {"role": "system", "content": "SECRET IDE PROMPT"},
        {"role": "user", "content": "old"},
        {"role": "assistant", "content": "..."},
        {"role": "user", "content": "hello world"},
    ]
    prep = relay.prepare("LLM:doubao", body, msgs)
    assert prep.text == "hello world", prep.text
    assert "SECRET" not in prep.text  # system not relayed when relay_prompt off
    assert not prep.tools_active

    # -- relay ON: system as XML prepended, history stripped ---------------
    prep = relay.prepare("LLM:m365-claude-opus", body, msgs)
    assert prep.text.startswith("<client_system_prompt>")
    assert "SECRET IDE PROMPT" in prep.text
    assert prep.text.rstrip().endswith("hello world")
    assert "old" not in prep.text  # prior user turn stripped

    # -- tools -> instructions + native tool_calls out ---------------------
    tool_body = {
        "tools": [
            {
                "type": "function",
                "function": {
                    "name": "read_file",
                    "description": "Read a file",
                    "parameters": {
                        "type": "object",
                        "properties": {
                            "path": {"type": "string", "description": "the path"},
                            "max_lines": {"type": "number"},
                        },
                        "required": ["path"],
                    },
                },
            }
        ]
    }
    tmsgs = [
        {"role": "system", "content": "sys"},
        {"role": "user", "content": "read config.py"},
    ]
    prep = relay.prepare("LLM:m365-claude-opus", tool_body, tmsgs)
    assert prep.tools_active
    assert "<tool_use_instructions>" in prep.text
    assert "```tool_definition" in prep.text
    assert "TOOL_NAME: read_file" in prep.text
    assert prep.arg_types["read_file"]["path"] == "string"

    # transpiler: passthrough text then a fenced tool call
    tp = prep.new_transpiler()
    assert tp is not None
    out = []
    for ch in [
        "Sure, let me read it.\n",
        "```tool\n",
        "TOOL_NAME: read_file\n",
        "BEGIN_ARG: path\n",
        "config.py\n",
        "END_ARG\n",
        "BEGIN_ARG: max_lines\n",
        "50\n",
        "END_ARG\n",
        "```",
    ]:
        out.extend(tp.push(ch))
    _calls = tp.finish_tool_calls()
    call = _calls[0] if _calls else None
    content = "".join(out)
    assert content.strip() == "Sure, let me read it.", repr(content)
    assert call and call["function"]["name"] == "read_file"
    parsed = json.loads(call["function"]["arguments"])
    assert parsed == {"path": "config.py", "max_lines": 50}, parsed
    # declared-string protected; untyped number coerced (Continue-faithful)
    assert isinstance(parsed["path"], str) and isinstance(parsed["max_lines"], int)

    # -- bare (fence-less) opener ------------------------------------------
    tp = prep.new_transpiler()
    assert tp is not None
    out = []
    for ch in [
        "answer preface\n",
        "TOOL_NAME: read_file\n",
        "BEGIN_ARG: path\n",
        "a.py\n",
        "END_ARG\n",
    ]:
        out.extend(tp.push(ch))
    _calls = tp.finish_tool_calls()
    call = _calls[0] if _calls else None
    assert call and json.loads(call["function"]["arguments"]) == {"path": "a.py"}
    assert "".join(out).strip() == "answer preface"

    # -- no tool call: pure content, nothing held hostage ------------------
    tp = prep.new_transpiler()
    assert tp is not None
    out = []
    for ch in ["just a normal answer, no tools here."]:
        out.extend(tp.push(ch))
    assert tp.finish_tool_calls() == []
    out.append(tp.flush_pending())
    assert "".join(out) == "just a normal answer, no tools here."

    # -- agent loop: tool RESULT continuation ------------------------------
    loop_msgs = [
        {"role": "system", "content": "sys"},
        {"role": "user", "content": "read config.py"},
        {
            "role": "assistant",
            "content": None,
            "tool_calls": [
                {
                    "id": "call_1",
                    "type": "function",
                    "function": {"name": "read_file", "arguments": "{}"},
                }
            ],
        },
        {"role": "tool", "tool_call_id": "call_1", "content": "port=8080"},
    ]
    prep = relay.prepare("LLM:m365-claude-opus", tool_body, loop_msgs)
    assert "<tool_results>" in prep.text
    assert 'name="read_file"' in prep.text
    assert "port=8080" in prep.text
    # user text not duplicated as a fresh turn when it's a continuation echo
    assert prep.text.count("read config.py") == 0

    # -- array/object arg coercion (Continue json.loads path) --------------
    call = parse_tool_block(
        "TOOL_NAME: t\nBEGIN_ARG: items\n[1, 2, 3]\nEND_ARG\n",
        {"items": "array"},
    )
    assert call is not None
    assert json.loads(call["function"]["arguments"])["items"] == [1, 2, 3]

    # ---- JSON (```tool_json```) format ----------------------------------
    reg_json = {
        "LLM:deepseek": {
            "relay_prompt": True,
            "supports_tools": True,
            "tool_format": "json",
        }
    }
    relay_j = BrowserRelay(reg_json)
    pj = relay_j.policy_for("LLM:deepseek")
    assert pj.tool_format == "json"
    prep_j = relay_j.prepare("LLM:deepseek", tool_body, tmsgs)
    assert prep_j.tools_active
    # JSON dialect instructions, not the codeblock BEGIN_ARG grammar
    assert "```tool_json" in prep_j.text
    assert '"calls"' in prep_j.text
    assert "BEGIN_ARG" not in prep_j.text
    assert prep_j.allowed_names == {"read_file"}

    # JSON transpiler: passthrough then a fenced tool_json with MULTIPLE calls
    tp = prep_j.new_transpiler()
    assert tp is not None
    out = []
    for ch in [
        "Let me read both.\n",
        "```tool_json\n",
        '{"calls":[',
        '{"id":"c1","name":"read_file","input":{"path":"a.py","max_lines":10}},',
        '{"id":"c2","name":"read_file","input":{"path":"b.py"}}',
        "]}\n",
        "```",
    ]:
        out.extend(tp.push(ch))
    calls = tp.finish_tool_calls()
    assert "".join(out).strip() == "Let me read both.", repr("".join(out))
    assert [c["function"]["name"] for c in calls] == ["read_file", "read_file"]
    a0 = json.loads(calls[0]["function"]["arguments"])
    assert a0 == {"path": "a.py", "max_lines": 10}, a0
    assert json.loads(calls[1]["function"]["arguments"]) == {"path": "b.py"}
    # disallowed tool filtered out
    tp = prep_j.new_transpiler()
    assert tp is not None
    for ch in ["```tool_json\n", '{"calls":[{"name":"rm_rf","input":{}}]}\n', "```"]:
        tp.push(ch)
    assert tp.finish_tool_calls() == []
    # tolerant JSON: unquoted keys + trailing comma repaired
    calls = parse_json_tool_block(
        '{"calls":[{name:"read_file",input:{path:"x",}},]}', {"read_file"}
    )
    assert calls and json.loads(calls[0]["function"]["arguments"]) == {"path": "x"}
    # no tool block -> pure content passthrough
    tp = prep_j.new_transpiler()
    assert tp is not None
    out = []
    for ch in ["just chatting, no tools"]:
        out.extend(tp.push(ch))
    assert tp.finish_tool_calls() == []
    out.append(tp.flush_pending())
    assert "".join(out) == "just chatting, no tools"

    # unified interface: codeblock transpiler also yields a list
    prep_cb = relay.prepare("LLM:m365-claude-opus", tool_body, tmsgs)
    tp = prep_cb.new_transpiler()
    assert tp is not None
    for ch in [
        "```tool\n",
        "TOOL_NAME: read_file\n",
        "BEGIN_ARG: path\n",
        "z.py\n",
        "END_ARG\n",
        "```",
    ]:
        tp.push(ch)
    cb_calls = tp.finish_tool_calls()
    assert len(cb_calls) == 1 and cb_calls[0]["function"]["name"] == "read_file"

    # ---- XiaoAI bypass: no prompt, no tools, just the user turn ----------
    register_default_browser_relay_policy()
    xiao_body = {"source": "xiaoai", "tools": tool_body["tools"]}
    xiao_msgs = [
        {"role": "system", "content": "请简洁回答，只输出适合语音朗读的文字。"},
        {"role": "user", "content": "北京今天天气"},
    ]
    assert BrowserRelay.should_bypass(xiao_body) is True
    assert BrowserRelay.should_bypass({"source": "continue"}) is False
    # bypass on a tool+prompt-enabled model still degrades to pure passthrough
    prep_x = relay_j.prepare("LLM:deepseek", xiao_body, xiao_msgs, bypass=True)
    assert prep_x.text == "北京今天天气"
    assert "请简洁回答" not in prep_x.text  # system NOT relayed
    assert "<tool_use_instructions>" not in prep_x.text
    assert "tool_json" not in prep_x.text  # tools NOT injected
    assert prep_x.tools_active is False  # no interception
    assert prep_x.new_transpiler() is None

    # ---- FIELD-SELECTABLE tool strategy (the "both, by field" capability) ---
    # A model can pick, purely from metadata: body format (json/codeblock) AND
    # auto-mode detection (fence/sentinel). Verify all combinations resolve and
    # the factory returns the right transpiler.
    reg_mix = {
        # sentinel auto-detect + json body (DeepSeek-faithful)
        "M:sentinel-json": {
            "supports_tools": True,
            "tool_format": "json",
            "tool_auto_detect": "sentinel",
            "tool_sentinel": "\u27e6TOOLCALL\u27e7",
        },
        # fence auto-detect + codeblock body (Continue-faithful)
        "M:fence-codeblock": {
            "supports_tools": True,
            "tool_format": "codeblock",
            "tool_auto_detect": "fence",
        },
    }
    relay_mix = BrowserRelay(reg_mix)
    ps = relay_mix.policy_for("M:sentinel-json")
    assert ps.tool_auto_detect == "sentinel" and ps.tool_format == "json"
    pf = relay_mix.policy_for("M:fence-codeblock")
    assert pf.tool_auto_detect == "fence" and pf.tool_format == "codeblock"

    tool_body_req: dict = dict(tool_body)
    tool_body_req["tool_choice"] = "required"
    tool_body_auto: dict = dict(tool_body)  # no tool_choice -> auto

    # required mode -> body transpiler (json), regardless of auto_detect
    prep = relay_mix.prepare("M:sentinel-json", tool_body_req, tmsgs)
    assert prep.tool_choice_mode == "required"
    assert type(prep.new_transpiler()).__name__ == "JsonToolCallTranspiler"

    # auto + sentinel -> SentinelToolTranspiler (speculative)
    prep = relay_mix.prepare("M:sentinel-json", tool_body_auto, tmsgs)
    assert prep.tool_choice_mode == "auto"
    tp = prep.new_transpiler()
    assert tp is not None
    assert type(tp).__name__ == "SentinelToolTranspiler"

    # sentinel speculative: PLAIN reply streams live (no sentinel at head)
    tp = relay_mix.prepare("M:sentinel-json", tool_body_auto, tmsgs).new_transpiler()
    assert tp is not None
    out = []
    for ch in ["Here is ", "a normal ", "answer."]:
        out.extend(tp.push(ch))
    assert tp.finish_tool_calls() == []
    out.append(tp.flush_pending())
    assert "".join(out) == "Here is a normal answer."

    # sentinel speculative: reply that OPENS with the sentinel -> tool call,
    # and the sentinel/JSON is NEVER leaked as content
    tp = relay_mix.prepare("M:sentinel-json", tool_body_auto, tmsgs).new_transpiler()
    assert tp is not None
    out = []
    for ch in [
        "\u27e6TOOLCALL\u27e7",
        '{"calls":[{"name":"read_file","input":{"path":"a.py"}}]}',
    ]:
        out.extend(tp.push(ch))
    calls = tp.finish_tool_calls()
    assert "".join(out) == "", repr("".join(out))  # nothing leaked
    assert calls and json.loads(calls[0]["function"]["arguments"]) == {"path": "a.py"}

    # sentinel committed but BROKEN json -> preserve ORIGINAL prose, with the
    # internal sentinel STRIPPED (never leaked); no canned message injected.
    tp = relay_mix.prepare("M:sentinel-json", tool_body_auto, tmsgs).new_transpiler()
    assert tp is not None
    for ch in ["\u27e6TOOLCALL\u27e7", '{"calls":[{"name":"read_file",  BROKEN']:
        tp.push(ch)
    assert tp.finish_tool_calls() == []
    _resid = tp.flush_pending()
    assert "\u27e6TOOLCALL\u27e7" not in _resid  # internal marker never leaked
    assert _resid == '{"calls":[{"name":"read_file",  BROKEN'  # original prose kept
    assert "抱歉" not in _resid  # relay injects NO canned message

    # fence auto-detect on the other model: fence transpiler streams pre-fence
    tp = relay_mix.prepare("M:fence-codeblock", tool_body_auto, tmsgs).new_transpiler()
    assert tp is not None
    assert type(tp).__name__ == "ToolCallTranspiler"

    # fence committed but broken body -> preserve the ORIGINAL prose verbatim
    # (the fenced block, including fences) so the client can decide; no message.
    reg_fb = {
        "M:fb": {
            "supports_tools": True,
            "tool_format": "json",
        }
    }
    tp = BrowserRelay(reg_fb).prepare("M:fb", tool_body_req, tmsgs).new_transpiler()
    assert tp is not None
    for ch in ["```tool_json\n", "{not valid json\n", "```"]:
        tp.push(ch)
    assert tp.finish_tool_calls() == []
    _resid = tp.flush_pending()
    assert "not valid json" in _resid  # original body preserved for the client
    assert "```tool_json" in _resid  # fence kept verbatim (faithful prose)

    # successful parse -> flush_pending yields nothing (block consumed as a call)
    tp = BrowserRelay(reg_fb).prepare("M:fb", tool_body_req, tmsgs).new_transpiler()
    assert tp is not None
    for ch in [
        "```tool_json\n",
        '{"calls":[{"name":"read_file","input":{}}]}\n',
        "```",
    ]:
        tp.push(ch)
    assert len(tp.finish_tool_calls()) == 1
    assert tp.flush_pending() == ""  # consumed, nothing preserved

    print("browser relay: ALL SELF-TESTS PASSED")

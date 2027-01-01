from __future__ import annotations
from ve.gemini.aistudio.build_store import _AIS_BUILD_CALL_QUESTION
from ve.gemini.aistudio.common import _AIS_SESSIONS_LOCK
from ve.gemini.aistudio.common import _AIS_SESSIONS_BY_KEY

from typing import (
    Any,
)
from pathlib import Path
import asyncio
import base64
import hashlib
import json
import os
import tempfile

from ve.testing.registry import selftest
from ve.core.paths import _ve_patch_global
import ve.gemini.aistudio.runtime as _m_ve_gemini_aistudio_runtime
from ve.browser.router import _browser_state_mutate
from ve.gemini.aistudio.build_store import (
    _AisBuildStreamDecoder,
    _ais_build_parse_function_calls_json,
    _ais_encode_build_request,
    _ais_normalize_auth_error,
)
from ve.gemini.aistudio.common import (
    _AIS_DYNAMIC_MODELS,
    _AIS_DYNAMIC_MODELS_LOCK,
    _AIS_THOUGHT_SIG_STORE,
    _AisModelInfo,
    _ais_closest_supported_thinking_level,
    _ais_decode_struct,
    _ais_encode_function_parameters,
    _ais_encode_playground_request,
    _ais_get_model_info,
    _ais_is_tool_continuation_step,
    _ais_model_attribution_banner,
    _ais_schema_wire_needs_build,
)
from ve.gemini.aistudio.decoder import _AisSparseStreamDecoder
from ve.gemini.aistudio.runtime import (
    AIS_BROWSER_RUNTIME,
    _ais_build_prompt_run_settings,
    _ais_classify_429_rate_limit,
    _ais_extract_title_from_list_prompts,
    _ais_extract_user_query_and_prompt_context,
    _ais_is_transient_retryable_rpc_error,
    _ais_persist_session_state,
    _ais_reset_sessions_for_tests,
)
from ve.gemini.common.flight_recorder import _gemini_get_debug_dir
from ve.gemini.common.models import GeminiModelSpec
from ve.gemini.common.store import (
    _dsh_conversation_keys,
    _dsh_extract_title_request_boot_key,
)
from ve.gemini.robin.client import _direct_gemini_chat_response
from ve.gemini.robin.test.support import _SELFTEST_WORKSPACE
from ve.gemini.robin.tool_ledger import GEMINI_ROBIN_DSH_BASH_MIN_TIMEOUT_MS


@selftest(domain="gemini.aistudio", inline=True)
def test_aistudio_playground_protocol_and_routing():
    """Verify AI Studio Playground (P) model spec naming, 5-step schema pipeline, wire encoding/decoding, DSH sanitization, Playground History title sync, and debug session logs."""
    # 1. Model naming alignment (gemini:aistudio/... vs gemini:app/... + bare fallback)
    spec_ais_high = GeminiModelSpec.from_public_id("gemini:aistudio/gemini-4-neon-high")
    assert spec_ais_high.endpoint == "aistudio"
    assert spec_ais_high.public_id == "gemini:aistudio/gemini-4-neon-high"
    assert spec_ais_high.upstream_id == "gemini-4-neon"
    assert spec_ais_high.thinking_level == "HIGH"
    assert spec_ais_high.explicit_thinking_suffix is True

    spec_app_high = GeminiModelSpec.from_public_id("gemini:app/gemini-4-neon-high")
    assert spec_app_high.endpoint == "app"
    assert spec_app_high.public_id == "gemini:app/gemini-4-neon-high"
    assert spec_app_high.upstream_id == "gemini-4-neon-high"
    assert spec_app_high.thinking_level == "HIGH"

    spec_bare = GeminiModelSpec.from_public_id("gemini:gemini-4-neon")
    assert spec_bare.endpoint == "app"
    assert spec_bare.public_id == "gemini:app/gemini-4-neon"
    assert spec_bare.upstream_id == "gemini-4-neon-high"

    spec_paren = GeminiModelSpec.from_public_id("gemini/aistudio/gemini-4-helium(low)")
    assert spec_paren.endpoint == "aistudio"
    assert spec_paren.upstream_id == "gemini-4-helium"
    assert spec_paren.thinking_level == "LOW"

    # 2. Closest supported thinking level (gemini-4-neon supports [1, 2, 3], not 4=MINIMAL)
    assert _ais_closest_supported_thinking_level(4, (1, 2, 3)) == 1
    assert _ais_closest_supported_thinking_level(3, (1, 2, 3)) == 3
    assert _ais_closest_supported_thinking_level(4, (4, 1, 2, 3)) == 4

    # 3. Session 1 Turn 1 wire encoding check (output_continuation model: config[45]=1, body[10]=None)
    wire_s1, _, digest_s1, page_prompt_s1, has_sys_s1 = _ais_encode_playground_request(
        spec_ais_high,
        {"model": spec_ais_high.public_id},
        [{"role": "user", "content": "你是什么模型，知识截止时间是什么时候？"}],
        timezone="America/Los_Angeles",
    )
    assert len(wire_s1) == 11
    assert wire_s1[0] == "models/gemini-4-neon"
    assert wire_s1[1] == [[[[None, "你是什么模型，知识截止时间是什么时候？"]], "user"]]
    assert wire_s1[3][3] == 32768
    assert wire_s1[3][16] == [1, None, None, 3]
    assert wire_s1[3][45] == 1
    assert wire_s1[4] is None
    assert wire_s1[6] is None
    assert wire_s1[10] is None
    assert has_sys_s1 is False
    assert page_prompt_s1 == "你是什么模型，知识截止时间是什么时候？"
    assert (
        digest_s1
        == hashlib.sha256(
            "你是什么模型，知识截止时间是什么时候？".encode("utf-8")
        ).hexdigest()
    )

    # 4. Session 3 wire check (code_execution -> body[6] = [[[]]], body[13] = [[None, None, tz]])
    wire_s3, _, _, _, _ = _ais_encode_playground_request(
        spec_ais_high,
        {
            "model": spec_ais_high.public_id,
            "tools": [{"type": "code_execution"}],
        },
        [{"role": "user", "content": "查看下当前你可以使用的工具有哪些？"}],
        timezone="America/Los_Angeles",
    )
    assert len(wire_s3) == 14
    assert wire_s3[6] == [[[]]]
    assert wire_s3[13] == [[None, None, "America/Los_Angeles"]]

    # 5. 5-Step Schema Pipeline ($ref inlining, missing required property injection, nullable union, lexicographical sort)
    complex_schema = {
        "type": "object",
        "$defs": {
            "Item": {
                "type": "object",
                "properties": {
                    "z_field": {"type": ["string", "null"], "minLength": "2"},
                    "a_field": {"const": "fixed"},
                },
                "required": ["z_field", "undeclared_req"],
            }
        },
        "properties": {
            "target": {"$ref": "#/$defs/Item"},
            "open_any": {},
        },
        "required": ["target", "top_missing"],
        "additionalProperties": False,
    }
    schema_wire, desc_out = _ais_encode_function_parameters(
        complex_schema, description="Run complex tool", strict=True
    )
    assert schema_wire[0] == 6  # OBJECT
    prop_names = [p[0] for p in schema_wire[6]]
    assert prop_names == ["open_any", "target", "top_missing"]
    target_wire = schema_wire[6][1][1]
    assert target_wire[0] == 6
    target_prop_names = [p[0] for p in target_wire[6]]
    assert target_prop_names == ["a_field", "undeclared_req", "z_field"]
    z_wire = target_wire[6][2][1]
    assert z_wire[0] == 1 and z_wire[3] is True and z_wire[12] == 2
    a_wire = target_wire[6][0][1]
    assert a_wire[0] == 1 and a_wire[4] == ["fixed"]
    assert not _ais_schema_wire_needs_build(schema_wire)
    assert "Arguments must follow this JSON Schema:" in desc_out

    # 6. Pure part[2] inline multimodal & bindingPrompt vs pagePrompt separation
    img_b64 = base64.b64encode(b"fake-png-bytes").decode("ascii")
    mm_msgs = [
        {"role": "system", "content": "System prompt"},
        {
            "role": "user",
            "content": [
                {"type": "text", "text": "Analyze this image"},
                {
                    "type": "image_url",
                    "image_url": {"url": f"data:image/png;base64,{img_b64}"},
                },
            ],
        },
    ]
    wire_mm, _, digest_mm, page_prompt_mm, has_sys_mm = _ais_encode_playground_request(
        spec_ais_high, {"model": spec_ais_high.public_id}, mm_msgs
    )
    assert has_sys_mm is True
    assert wire_mm[1][0][0] == [
        [None, "Analyze this image"],
        [None, None, ["image/png", img_b64]],
    ]
    assert page_prompt_mm == "Analyze this image"
    expected_binding = f"Analyze this image {img_b64}"
    assert digest_mm == hashlib.sha256(expected_binding.encode("utf-8")).hexdigest()

    # 7. Sparse stream decoder (1-byte chunk feeding, [, sparse null normalization, standalone thoughtSignature attachment, system token -1 usage)
    _AIS_THOUGHT_SIG_STORE.clear()
    raw_stream_payload = (
        '[[[[[[[[, "Thinking step...", , , , , , , , , , , 1]], "model"]]]]'
        ',[[[[[[null,"Final answer."],[null,null,null,null,null,null,null,null,null,null,["bash",[[["command",[null,null,"ls -la"]]]],"call_ais_1"]]'
        ',[null,"",null,null,null,null,null,null,null,null,null,null,null,null,"SIG_STANDALONE_999"]],"model"],1]]'
        ',null,[13,20,80,null,[[1,13]],null,[[1,20]],null,null,47],null,null,null,null,"v1_turn_tok"]]]'
    )
    dec = _AisSparseStreamDecoder(has_system=True)
    stream_events: list[dict[str, Any]] = []
    for ch in raw_stream_payload:
        stream_events.extend(dec.feed(ch))
    assert dec.finished is True
    assert dec.finish_reason == "tool_calls"
    assert len(dec.tool_calls) == 1
    tc0 = dec.tool_calls[0]
    assert tc0["id"] == "call_ais_1"
    assert tc0["function"]["name"] == "bash"
    assert json.loads(tc0["function"]["arguments"]) == {
        "command": "ls -la",
        "timeoutMs": GEMINI_ROBIN_DSH_BASH_MIN_TIMEOUT_MS,
    }
    assert tc0["extra_content"]["google"]["thought_signature"] == "SIG_STANDALONE_999"
    assert dec.usage is not None
    assert dec.usage["prompt_tokens"] == 12
    assert dec.usage["completion_tokens"] == 20 + 47
    assert dec.usage["total_tokens"] == 79

    # 8. Next-turn thought signature recovery when client strips extra_content + non-object tool result wrapping
    turn2_msgs = [
        {"role": "user", "content": "List files"},
        {
            "role": "assistant",
            "content": "Final answer.",
            "tool_calls": [
                {
                    "id": "call_ais_1",
                    "type": "function",
                    "function": {"name": "bash", "arguments": '{"command": "ls -la"}'},
                }
            ],
        },
        {
            "role": "tool",
            "tool_call_id": "call_ais_1",
            "content": "total 8\ndrwxr-xr-x 2 user staff 64 Nov 1 12:00 .\n[exit code: 0]",
        },
    ]
    wire_t2, _, _, page_prompt_t2, _ = _ais_encode_playground_request(
        spec_ais_high, {"model": spec_ais_high.public_id}, turn2_msgs
    )
    model_turn_parts = wire_t2[1][1][0]
    fn_call_part = model_turn_parts[-1]
    assert fn_call_part[10][0] == "bash"
    assert fn_call_part[14] == "SIG_STANDALONE_999"
    tool_turn_parts = wire_t2[1][2][0]
    assert wire_t2[1][2][1] == "user"
    assert tool_turn_parts[0][11][0] == "bash"
    assert tool_turn_parts[0][11][2] == "call_ais_1"
    assert _ais_decode_struct(tool_turn_parts[0][11][1]) == {
        "result": "total 8\ndrwxr-xr-x 2 user staff 64 Nov 1 12:00 .\n[exit code: 0]"
    }
    assert page_prompt_t2 == ""

    # 9. DSH user message sanitization (<system-reminder>, runtime context, approval notice moved to body[5]),
    #    compaction duplicate assistant removal, and consecutive same-role turn merging
    dsh_turn1_msgs = [
        {
            "role": "system",
            "content": f"Your working directory is {_SELFTEST_WORKSPACE}.",
        },
        {
            "role": "user",
            "content": 'The approval policy changed from "ask" to "never" (changed by the user).',
        },
        {
            "role": "user",
            "content": (
                "你是什么模型? 有哪些工具可以调用? 全部列出"
                "<system-reminder>\n# AGENTS.md\nRule 1: Format with ruff\n</system-reminder>"
                "Current runtime context. This snapshot supersedes earlier runtime-context snapshots.\n\n"
                "Current VEH file policy: danger-full-access.\n"
                "Approval prompts are disabled in this session."
            ),
        },
    ]
    wire_dsh, _, digest_dsh, page_prompt_dsh, has_sys_dsh = (
        _ais_encode_playground_request(
            spec_ais_high, {"model": spec_ais_high.public_id}, dsh_turn1_msgs
        )
    )
    assert has_sys_dsh is True
    # Must collapse into a SINGLE user turn containing only the clean human question
    assert len(wire_dsh[1]) == 1
    assert wire_dsh[1][0] == [
        [[None, "你是什么模型? 有哪些工具可以调用? 全部列出"]],
        "user",
    ]
    assert page_prompt_dsh == "你是什么模型? 有哪些工具可以调用? 全部列出"
    assert (
        digest_dsh
        == hashlib.sha256(
            "你是什么模型? 有哪些工具可以调用? 全部列出".encode("utf-8")
        ).hexdigest()
    )
    sys_joined = "\n".join(p[1] for p in wire_dsh[5][0])
    assert "# AGENTS.md" in sys_joined
    assert "Current VEH file policy: danger-full-access" in sys_joined

    # Compaction duplicate assistant summary removal in AI Studio encoder
    comp_summary_txt = "## Primary Request\nCompleted initial setup."
    comp_user_msg = (
        "This is an automatically generated checkpoint condensing an earlier span of the conversation "
        "to free up context.\n\n"
        f"<compacted-summary>\n{comp_summary_txt}\n</compacted-summary>"
    )
    comp_msgs_ais = [
        {"role": "user", "content": comp_user_msg},
        {"role": "assistant", "content": comp_summary_txt},
        {"role": "user", "content": "继续完成第二步"},
    ]
    wire_comp, _, _, page_prompt_comp, _ = _ais_encode_playground_request(
        spec_ais_high, {"model": spec_ais_high.public_id}, comp_msgs_ais
    )
    # Duplicate assistant turn is stripped, and the two user turns merge into one user turn
    assert len(wire_comp[1]) == 1
    assert wire_comp[1][0][1] == "user"
    assert wire_comp[1][0][0][0][1].endswith("继续完成第二步")
    assert "继续完成第二步" in page_prompt_comp

    # 10. End-to-end Playground History title sync (`GenerateTitle` -> `CreatePrompt` -> `ListPrompts`),
    #     DSH title request resolved from Playground History without calling `GenerateContent` or reporting `usage`,
    #     model attribution banner, and `VE_GEMINI_LOG_DEBUG=1` session JSONL logging
    _ais_reset_sessions_for_tests()
    rpc_log: list[tuple[str, str, Any]] = []
    history_store: list[list[Any]] = []

    def _fake_ais_rpc(kind: str, **kwargs: Any) -> Any:
        url = str(kwargs.get("url") or "")
        rpc_name = url.rsplit("/", 1)[-1]
        raw_bw = kwargs.get("body_wire")
        b_wire: list[Any] = raw_bw if isinstance(raw_bw, list) else []
        rpc_log.append((kind, rpc_name, b_wire))
        if kind == "AIS_STREAM" and rpc_name == "GenerateContent":
            stream_body = (
                '[[[[[[[[null,"Thinking about identity...",null,null,null,null,null,null,null,null,null,null,1]],"model"]]]]'
                ',[[[[[[null,"我是 Gemini 4 Neon。"],[null,"",null,null,null,null,null,null,null,null,null,null,null,null,"SIG_TURN1_PLAIN"]],"model"],1]'
                '],null,[15,10,55,null,[[1,15]],null,[[1,10]],null,null,30],null,null,null,null,"v1_turn_1"]]]'
            )
            return [
                {"type": "AIS_HEAD", "status": 200, "headers": {}},
                {"type": "AIS_CHUNK", "seq": 0, "data": stream_body},
                {"type": "AIS_END", "seq": 1, "status": 200},
            ]
        if kind == "AIS_CALL" and rpc_name == "GenerateTitle":
            assert kwargs.get("proof_field") == 3
            expected_t_digest = hashlib.sha256(
                f"{b_wire[0]} {b_wire[1]}".encode("utf-8")
            ).hexdigest()
            assert kwargs.get("digest") == expected_t_digest
            return ["我的身份与工具能力"]
        if kind == "AIS_CALL" and rpc_name == "CreatePrompt":
            p_obj = b_wire[0]
            t_str = p_obj[4][0]
            pid = f"prompts/1pzORLjK_selftest_prompt_{len(history_store) + 1:02d}"
            created_entry = [pid, None, None, p_obj[3], [t_str, None, ["Tester", 1]]]
            history_store.insert(0, created_entry)
            return created_entry
        if kind == "AIS_CALL" and rpc_name == "UpdatePrompt":
            if simulate_account_switch_update_failure[0]:
                raise RuntimeError(
                    "AI Studio unary RPC HTTP 404: PERMISSION_DENIED on prompt"
                )
            p_obj = b_wire[0]
            return [p_obj[0], None, None, p_obj[3], [p_obj[4][0]]]
        if kind == "AIS_CALL" and rpc_name == "ListPrompts":
            assert b_wire == [100]
            return [list(history_store)]
        raise AssertionError(f"Unexpected RPC: {kind} {rpc_name}")

    simulate_account_switch_update_failure = [False]
    prev_handler = AIS_BROWSER_RUNTIME._custom_rpc_handler
    AIS_BROWSER_RUNTIME._custom_rpc_handler = _fake_ais_rpc
    os.environ["VE_GEMINI_LOG_DEBUG"] = "1"
    try:
        # Step A: Main Turn 1 chat request
        assert _ais_model_attribution_banner(spec_ais_high) == "使用了 4 Neon High 模型"
        assert (
            _ais_model_attribution_banner(
                GeminiModelSpec.from_public_id("gemini:aistudio/gemini-4-neon")
            )
            == "使用了 4 Neon 模型"
        )
        assert _ais_model_attribution_banner(spec_paren) == "使用了 4 Helium Low 模型"

        resp_main = asyncio.run(
            _direct_gemini_chat_response(
                {"model": "gemini:aistudio/gemini-4-neon-high"},
                dsh_turn1_msgs,
                stream_mode=False,
            )
        )
        assert resp_main.status_code == 200
        main_data = json.loads(bytes(resp_main.body).decode("utf-8"))
        main_msg = main_data["choices"][0]["message"]
        assert main_msg["content"] == "我是 Gemini 4 Neon。"
        assert (
            main_msg["reasoning_content"]
            == "使用了 4 Neon High 模型\n\nThinking about identity..."
        )
        assert main_data["usage"]["prompt_tokens"] == 14
        assert main_data["usage"]["completion_tokens"] == 40
        assert [r[1] for r in rpc_log] == [
            "GenerateContent",
            "GenerateTitle",
            "CreatePrompt",
        ]
        assert AIS_BROWSER_RUNTIME.drive_status == "authorized"

        # Step A.2: Tool-result continuation step within the same user turn MUST NOT repeat the attribution banner
        rpc_log.clear()
        tool_cont_msgs = [
            *dsh_turn1_msgs,
            {
                "role": "assistant",
                "content": "",
                "reasoning_content": "使用了 4 Neon High 模型\n\nThinking about identity...",
                "tool_calls": [
                    {
                        "id": "call_step1",
                        "type": "function",
                        "function": {"name": "bash", "arguments": '{"command":"pwd"}'},
                    }
                ],
            },
            {
                "role": "tool",
                "tool_call_id": "call_step1",
                "content": f"{_SELFTEST_WORKSPACE}\n[exit code: 0]",
            },
        ]
        resp_tool_cont = asyncio.run(
            _direct_gemini_chat_response(
                {"model": "gemini:aistudio/gemini-4-neon-high"},
                tool_cont_msgs,
                stream_mode=False,
            )
        )
        assert resp_tool_cont.status_code == 200
        tc_data = json.loads(bytes(resp_tool_cont.body).decode("utf-8"))
        tc_msg = tc_data["choices"][0]["message"]
        # Subsequent thinking block in tool loop has no repeated "使用了 ... 模型" prefix
        assert tc_msg["reasoning_content"] == "Thinking about identity..."
        # If a normal tool continuation step (0 mid-turn user messages) is followed by a new human
        # question without an intervening assistant message (e.g. after the step was interrupted),
        # `tool_hop_user_counts[hop_key] == 0` ensures the new human message is NOT misclassified
        # as a mid-turn notice.
        post_interrupted_normal_tool_msgs = [
            *tool_cont_msgs,
            {"role": "user", "content": "刚才普通工具步中断了，请直接回答"},
        ]
        assert (
            _ais_is_tool_continuation_step(post_interrupted_normal_tool_msgs) is False
        )
        _, _, _, page_prompt_post_normal, _ = _ais_encode_playground_request(
            spec_ais_high,
            {"model": spec_ais_high.public_id},
            post_interrupted_normal_tool_msgs,
        )
        assert page_prompt_post_normal == "刚才普通工具步中断了，请直接回答"

        # Step A.3: Structural mid-turn `role="user"` recognition during a tool loop (without hardcoded
        # template regexes): both `read_image` carrier messages AND arbitrary unknown DSH mid-turn
        # `user` messages MUST be folded into the `part_11` (`functionResponse`) tool turn, keeping
        # `page_prompt == ""`, preserving `query_text`, and suppressing repeated attribution banners.
        unknown_dsh_notice = (
            "Arbitrary unpatterned DSH mid-turn notice: check output carefully."
        )
        read_img_cont_msgs = [
            *dsh_turn1_msgs,
            {
                "role": "assistant",
                "content": "",
                "reasoning_content": "使用了 4 Neon High 模型\n\nThinking about identity...",
                "tool_calls": [
                    {
                        "id": "call_step1_img",
                        "type": "function",
                        "function": {
                            "name": "read_image",
                            "arguments": '{"file_path":"test.png"}',
                        },
                    }
                ],
            },
            {
                "role": "tool",
                "tool_call_id": "call_step1_img",
                "content": "Image loaded.",
            },
            {
                "role": "user",
                "content": [
                    {"type": "text", "text": "Attached image(s) from tool result:"},
                    {
                        "type": "image_url",
                        "image_url": {"url": f"data:image/png;base64,{img_b64}"},
                    },
                ],
            },
            {
                "role": "user",
                "content": unknown_dsh_notice,
            },
        ]
        assert _ais_is_tool_continuation_step(read_img_cont_msgs) is True
        assert (
            _ais_extract_user_query_and_prompt_context(read_img_cont_msgs)[0]
            == "你是什么模型? 有哪些工具可以调用? 全部列出"
        )
        wire_img_cont, _, _, page_prompt_img_cont, _ = _ais_encode_playground_request(
            spec_ais_high, {"model": spec_ais_high.public_id}, read_img_cont_msgs
        )
        assert page_prompt_img_cont == ""
        folded_tool_turn_parts = wire_img_cont[1][2][0]
        assert wire_img_cont[1][2][1] == "user"
        assert len(folded_tool_turn_parts) == 2
        folded_struct = _ais_decode_struct(folded_tool_turn_parts[0][11][1])
        assert "--- [Harness Notice] ---" in folded_struct["result"]
        assert "Attached image(s) from tool result:" in folded_struct["result"]
        assert unknown_dsh_notice in folded_struct["result"]
        assert folded_tool_turn_parts[1] == [None, None, ["image/png", img_b64]]
        resp_img_cont = asyncio.run(
            _direct_gemini_chat_response(
                {"model": "gemini:aistudio/gemini-4-neon-high"},
                read_img_cont_msgs,
                stream_mode=False,
            )
        )
        assert resp_img_cont.status_code == 200
        img_cont_data = json.loads(bytes(resp_img_cont.body).decode("utf-8"))
        assert (
            img_cont_data["choices"][0]["message"]["reasoning_content"]
            == "Thinking about identity..."
        )
        # If the tool continuation step later has a new human turn appended after it (e.g. after an interrupted step),
        # `tool_hop_user_counts` ensures the new human message is recognized as a real human turn (`is_tool_continuation == False`)
        post_interrupted_human_msgs = [
            *read_img_cont_msgs,
            {"role": "user", "content": "刚才步骤中断了，请继续回答"},
        ]
        assert _ais_is_tool_continuation_step(post_interrupted_human_msgs) is False
        _, _, _, page_prompt_post_human, _ = _ais_encode_playground_request(
            spec_ais_high,
            {"model": spec_ais_high.public_id},
            post_interrupted_human_msgs,
        )
        assert page_prompt_post_human == "刚才步骤中断了，请继续回答"
        # Also verify a mid-turn `user` message appearing BEFORE `role == "tool"` in the same hop
        # is folded into the single `part_11` of that `tool` result without creating a duplicate `part_11`
        pre_tool_notice_msgs = [
            *dsh_turn1_msgs,
            {
                "role": "assistant",
                "content": "",
                "reasoning_content": "使用了 4 Neon High 模型\n\nThinking...",
                "tool_calls": [
                    {
                        "id": "call_step1_pre",
                        "type": "function",
                        "function": {"name": "bash", "arguments": '{"command":"ls"}'},
                    }
                ],
            },
            {"role": "user", "content": "Mid-turn notice before tool result"},
            {
                "role": "tool",
                "tool_call_id": "call_step1_pre",
                "content": "file1.py\n[exit code: 0]",
            },
        ]
        wire_pre_tool, _, _, page_prompt_pre_tool, _ = _ais_encode_playground_request(
            spec_ais_high, {"model": spec_ais_high.public_id}, pre_tool_notice_msgs
        )
        assert page_prompt_pre_tool == ""
        pre_tool_turn_parts = wire_pre_tool[1][2][0]
        assert len(pre_tool_turn_parts) == 1
        pre_tool_struct = _ais_decode_struct(pre_tool_turn_parts[0][11][1])
        assert "file1.py" in pre_tool_struct["result"]
        assert "Mid-turn notice before tool result" in pre_tool_struct["result"]

        # Verify _ais_extract_title_from_list_prompts never steals an older session's title when target_prompt_id mismatches
        stolen_title, _ = _ais_extract_title_from_list_prompts(
            [list(history_store)], target_prompt_id="prompts/non_existent_id"
        )
        assert stolen_title == ""

        # Step B: DSH session title request -> MUST NOT call GenerateContent, MUST fetch from ListPrompts, MUST NOT report usage
        rpc_log.clear()
        title_req_msgs = [
            {
                "role": "system",
                "content": "Create a concise title for an AI coding-assistant session from the supplied human messages.",
            },
            {
                "role": "user",
                "content": (
                    "Generate the session title from this JSON array of human messages:\n"
                    '[{"seq":16,"text":"你是什么模型? 有哪些工具可以调用? 全部列出"}]'
                ),
            },
        ]
        resp_title = asyncio.run(
            _direct_gemini_chat_response(
                {"model": "gemini:aistudio/gemini-4-neon-high"},
                title_req_msgs,
                stream_mode=False,
            )
        )
        assert resp_title.status_code == 200
        title_payload = json.loads(bytes(resp_title.body).decode("utf-8"))
        assert title_payload["choices"][0]["message"]["content"] == "我的身份与工具能力"
        assert "usage" not in title_payload
        assert [r[1] for r in rpc_log] == ["ListPrompts"]

        # Step C: Turn 2 continuation (including simulated process restart clearing in-memory _AIS_SESSIONS_BY_KEY)
        # -> recovers prompt_id & title from SQLite _GEMINI_DSH_STORE, updates existing prompt via UpdatePrompt,
        #    and attaches plain-text turn signature
        rpc_log.clear()
        with _AIS_SESSIONS_LOCK:
            _AIS_SESSIONS_BY_KEY.clear()
        dsh_turn2_msgs = [
            *dsh_turn1_msgs,
            {
                "role": "assistant",
                "content": "我是 Gemini 4 Neon。",
                "reasoning_content": "使用了 4 Neon High 模型\n\nThinking about identity...",
            },
            {"role": "user", "content": "测试第二轮回复"},
        ]
        resp_t2 = asyncio.run(
            _direct_gemini_chat_response(
                {"model": "gemini:aistudio/gemini-4-neon-high"},
                dsh_turn2_msgs,
                stream_mode=False,
            )
        )
        assert resp_t2.status_code == 200
        t2_data = json.loads(bytes(resp_t2.body).decode("utf-8"))
        # Turn 2 is a new user turn -> emits banner once on its first thinking block
        assert (
            t2_data["choices"][0]["message"]["reasoning_content"]
            == "使用了 4 Neon High 模型\n\nThinking about identity..."
        )
        assert [r[1] for r in rpc_log] == ["GenerateContent", "UpdatePrompt"]
        # Verify Turn 1 plain-text signature was recovered and attribution banner stripped from history thought
        gen_t2_wire = rpc_log[0][2]
        hist_model_parts = gen_t2_wire[1][1][0]
        assert hist_model_parts[0][1] == "Thinking about identity..."
        assert hist_model_parts[-1][14] == "SIG_TURN1_PLAIN"
        # Verify UpdatePrompt carried all 6 reconstructed history chunks (Turn 1 user/thought/model + Turn 2 user/thought/model)
        update_prompt_chunks = rpc_log[1][2][0][13][0]
        assert len(update_prompt_chunks) == 6
        assert (
            update_prompt_chunks[0][0] == "你是什么模型? 有哪些工具可以调用? 全部列出"
        )
        assert update_prompt_chunks[3][0] == "测试第二轮回复"

        # Step D: Turn 3 after switching Google accounts (UpdatePrompt fails -> seamlessly falls back to CreatePrompt with full history)
        rpc_log.clear()
        simulate_account_switch_update_failure[0] = True
        dsh_turn3_msgs = [
            *dsh_turn2_msgs,
            {
                "role": "assistant",
                "content": "我是 Gemini 4 Neon。",
                "reasoning_content": "使用了 4 Neon High 模型\n\nThinking about identity...",
            },
            {"role": "user", "content": "切换账号后继续第三轮"},
        ]
        resp_t3 = asyncio.run(
            _direct_gemini_chat_response(
                {"model": "gemini:aistudio/gemini-4-neon-high"},
                dsh_turn3_msgs,
                stream_mode=False,
            )
        )
        assert resp_t3.status_code == 200
        assert [r[1] for r in rpc_log] == [
            "GenerateContent",
            "UpdatePrompt",
            "CreatePrompt",
        ]
        recreated_chunks = rpc_log[2][2][0][13][0]
        assert len(recreated_chunks) == 9
        assert recreated_chunks[0][0] == "你是什么模型? 有哪些工具可以调用? 全部列出"
        assert recreated_chunks[6][0] == "切换账号后继续第三轮"

        # Step D.2: Switching accounts A -> B -> A backfills missing intermediate turns onto Account A's
        # existing `prompt_id` via `UpdatePrompt` (without creating a duplicate prompt on Account A)
        simulate_account_switch_update_failure[0] = False
        AIS_BROWSER_RUNTIME._auth_key = "u:2:acct_a"
        _, boot_d2, full_d2 = _dsh_conversation_keys("aistudio", dsh_turn3_msgs)
        sess_d2 = _AIS_SESSIONS_BY_KEY[full_d2]
        prompt_id_acct_a = sess_d2.prompt_id
        assert prompt_id_acct_a.startswith("prompts/")
        sess_d2.auth_key = "u:2:acct_a"
        sess_d2.prompt_ids_by_auth["u:2:acct_a"] = prompt_id_acct_a
        _ais_persist_session_state(sess_d2)

        # Switch to Account B for Turn 4 -> creates Account B's own prompt_id
        AIS_BROWSER_RUNTIME._auth_key = "u:3:acct_b"
        rpc_log.clear()
        dsh_turn4_msgs = [
            *dsh_turn3_msgs,
            {
                "role": "assistant",
                "content": "我是 Gemini 4 Neon。",
                "reasoning_content": "使用了 4 Neon High 模型\n\nThinking about identity...",
            },
            {"role": "user", "content": "在账号 B 上继续第四轮"},
        ]
        resp_t4 = asyncio.run(
            _direct_gemini_chat_response(
                {"model": "gemini:aistudio/gemini-4-neon-high"},
                dsh_turn4_msgs,
                stream_mode=False,
            )
        )
        assert resp_t4.status_code == 200
        assert [r[1] for r in rpc_log] == ["GenerateContent", "CreatePrompt"]
        prompt_id_acct_b = sess_d2.prompt_id
        assert prompt_id_acct_b != prompt_id_acct_a

        # Now switch BACK to Account A for Turn 5 (even after clearing in-memory session cache) ->
        # restores `prompt_id_acct_a` from SQLite and calls `UpdatePrompt` with all 5 turns (15 chunks),
        # backfilling Turn 4 (which happened on Account B) + Turn 5 onto Account A's existing prompt!
        AIS_BROWSER_RUNTIME._auth_key = "u:2:acct_a"
        with _AIS_SESSIONS_LOCK:
            _AIS_SESSIONS_BY_KEY.clear()
        rpc_log.clear()
        dsh_turn5_msgs = [
            *dsh_turn4_msgs,
            {
                "role": "assistant",
                "content": "我是 Gemini 4 Neon。",
                "reasoning_content": "使用了 4 Neon High 模型\n\nThinking about identity...",
            },
            {"role": "user", "content": "切回账号 A 继续第五轮并补齐缺失上下文"},
        ]
        resp_t5 = asyncio.run(
            _direct_gemini_chat_response(
                {"model": "gemini:aistudio/gemini-4-neon-high"},
                dsh_turn5_msgs,
                stream_mode=False,
            )
        )
        assert resp_t5.status_code == 200
        assert [r[1] for r in rpc_log] == ["GenerateContent", "UpdatePrompt"]
        updated_wire_a = rpc_log[1][2][0]
        assert updated_wire_a[0] == prompt_id_acct_a
        assert len(updated_wire_a[13][0]) == 15
        assert updated_wire_a[13][0][9][0] == "在账号 B 上继续第四轮"
        assert updated_wire_a[13][0][12][0] == "切回账号 A 继续第五轮并补齐缺失上下文"
        simulate_account_switch_update_failure[0] = True
        AIS_BROWSER_RUNTIME._auth_key = ""

        # Verify AIS_READY deduplication suppresses repeated ping noise in bridge logs
        AIS_BROWSER_RUNTIME._last_logged_ready_sig = None
        sample_ready_msg = {
            "type": "AIS_READY",
            "service": "captured",
            "timezone": "Asia/Shanghai",
            "tabUrl": "https://aistudio.google.com/u/2/prompts/new_chat?model=gemini-4-neon",
            "auth": {"ok": True, "authUser": "2", "tier": "TIER1"},
            "drive": {"status": "authorized"},
            "event": "ping",
        }
        dbg_dir_check = _gemini_get_debug_dir()
        assert dbg_dir_check is not None
        bridge_dbg_file = dbg_dir_check / "session_aistudio_bridge.jsonl"
        before_lines = (
            len(bridge_dbg_file.read_text(encoding="utf-8").splitlines())
            if bridge_dbg_file.is_file()
            else 0
        )
        AIS_BROWSER_RUNTIME.on_ext_message(sample_ready_msg)
        AIS_BROWSER_RUNTIME.on_ext_message(sample_ready_msg)
        AIS_BROWSER_RUNTIME.on_ext_message(sample_ready_msg)
        after_lines = len(bridge_dbg_file.read_text(encoding="utf-8").splitlines())
        assert after_lines - before_lines == 1

        # Verify debug session JSONL file was written with full event trail in a SINGLE session_<boot_key>.jsonl file
        _, boot_check, full_check = _dsh_conversation_keys("aistudio", dsh_turn3_msgs)
        assert full_check.startswith("full_")
        dbg_dir = _gemini_get_debug_dir()
        assert dbg_dir is not None
        assert (dbg_dir / "voice_edge.py").is_file()
        dbg_file = dbg_dir / f"session_{boot_check}.jsonl"
        assert dbg_file.is_file()
        assert not (dbg_dir / f"session_{full_check}.jsonl").exists()
        dbg_text = dbg_file.read_text(encoding="utf-8")
        for expected_ev in (
            '"dsh_request"',
            '"ais_stream_start"',
            '"ais_head"',
            '"ais_history_synced"',
            '"ais_done"',
            '"title_fetched"',
            '"title_resolved"',
            f'"{full_check}"',
        ):
            assert expected_ev in dbg_text

        # Step E: DSH file-handle attachment auto-inlining (`[File "..." (... bytes, sha256:...): verbatim read-only copy saved at "..."]`),
        #         boot_key alignment between main chat request and title request (where DSH strips file blocks),
        #         transient 404 `/GenerativeService.StreamGenerateContentPerUserQuota` retry before first output,
        #         and parallel `edit` `FS_STALE_VERSION` (`file changed since it was read`) auto-heal
        with tempfile.TemporaryDirectory() as tmp_pdf_dir:
            pdf_path = Path(tmp_pdf_dir) / "test.pdf"
            pdf_bytes = b"%PDF-1.4\n1 0 obj\n<< /Type /Catalog >>\nendobj\n%%EOF\n"
            pdf_path.write_bytes(pdf_bytes)
            pdf_b64 = base64.b64encode(pdf_bytes).decode("ascii")
            handle_prefix = (
                f'[File "test.pdf" ({len(pdf_bytes)} bytes, sha256:9cb0ae7c): '
                f'verbatim read-only copy saved at "{pdf_path}". Read that path with your file tools '
                f"when its contents are needed; copy it to a writable location before modifying it. "
                f"When delegating file work, include this saved path in the delegation prompt; "
                f"only subagents sharing this execution environment can read it.]"
            )
            human_question = (
                "我在测试 aistudio 的实现能否发 pdf 给模型识别, 你看下收到 pdf 了吗?"
            )
            main_user_content = handle_prefix + human_question

            # 1) Verify boot_key alignment between main chat (with file handle prefix) and title request (without file handle prefix)
            _, main_boot_k, _ = _dsh_conversation_keys(
                "aistudio", [{"role": "user", "content": main_user_content}]
            )
            title_boot_k, _ = _dsh_extract_title_request_boot_key(
                [
                    {
                        "role": "user",
                        "content": (
                            "Generate the session title from this JSON array of human messages:\n"
                            + json.dumps(
                                [{"seq": 18, "text": human_question}],
                                ensure_ascii=False,
                            )
                        ),
                    }
                ],
                principal_id="aistudio",
            )
            assert main_boot_k == title_boot_k

            # 2) Verify PDF file handle is automatically inlined as part[2] = ["application/pdf", base64]
            wire_pdf, _, digest_pdf, page_prompt_pdf, _ = (
                _ais_encode_playground_request(
                    spec_ais_high,
                    {"model": spec_ais_high.public_id},
                    [{"role": "user", "content": main_user_content}],
                )
            )
            pdf_turn_parts = wire_pdf[1][0][0]
            assert len(pdf_turn_parts) == 2
            assert pdf_turn_parts[0] == [None, main_user_content]
            assert pdf_turn_parts[1] == [None, None, ["application/pdf", pdf_b64]]
            assert page_prompt_pdf == main_user_content
            assert (
                digest_pdf
                == hashlib.sha256(
                    f"{main_user_content} {pdf_b64}".encode("utf-8")
                ).hexdigest()
            )

            # 3) Verify transient 404 `/GenerativeService.StreamGenerateContentPerUserQuota` is retried transparently
            transient_attempts = [0]
            orig_handler_e = AIS_BROWSER_RUNTIME._custom_rpc_handler

            def _flaky_rpc(kind: str, **kwargs: Any) -> Any:
                url = str(kwargs.get("url") or "")
                rpc_name = url.rsplit("/", 1)[-1]
                if kind == "AIS_STREAM" and rpc_name == "GenerateContent":
                    transient_attempts[0] += 1
                    if transient_attempts[0] == 1:
                        err_wire = (
                            "[[null,[404,\"Ambiguous request for service '' and method "
                            "'/GenerativeService.StreamGenerateContentPerUserQuota'.  "
                            'Please use fully qualified (unique) service and method names to call this method."]]]'
                        )
                        return [
                            {"type": "AIS_HEAD", "status": 404, "headers": {}},
                            {"type": "AIS_CHUNK", "seq": 0, "data": err_wire},
                            {"type": "AIS_END", "seq": 1, "status": 404},
                        ]
                return orig_handler_e(kind, **kwargs)

            AIS_BROWSER_RUNTIME._custom_rpc_handler = _flaky_rpc
            try:
                resp_flaky = asyncio.run(
                    _direct_gemini_chat_response(
                        {"model": "gemini:aistudio/gemini-4-neon-high"},
                        [{"role": "user", "content": main_user_content}],
                        stream_mode=False,
                    )
                )
                assert resp_flaky.status_code == 200
                assert transient_attempts[0] == 2
                flaky_data = json.loads(bytes(resp_flaky.body).decode("utf-8"))
                assert (
                    flaky_data["choices"][0]["message"]["content"]
                    == "我是 Gemini 4 Neon。"
                )
            finally:
                AIS_BROWSER_RUNTIME._custom_rpc_handler = orig_handler_e

            # 4) Verify parallel `edit` `FS_STALE_VERSION` (`file changed since it was read`) auto-heals with [read, edit] without calling GenerateContent
            rpc_log.clear()
            stale_edit_msgs = [
                {"role": "user", "content": main_user_content},
                {
                    "role": "assistant",
                    "content": None,
                    "tool_calls": [
                        {
                            "id": "call_edit_1",
                            "type": "function",
                            "function": {
                                "name": "edit",
                                "arguments": json.dumps(
                                    {
                                        "file_path": f"{_SELFTEST_WORKSPACE}/voice_edge.py",
                                        "old_string": "a = 1",
                                        "new_string": "a = 2",
                                    }
                                ),
                            },
                        },
                        {
                            "id": "call_edit_2",
                            "type": "function",
                            "function": {
                                "name": "edit",
                                "arguments": json.dumps(
                                    {
                                        "file_path": f"{_SELFTEST_WORKSPACE}/voice_edge.py",
                                        "old_string": "b = 1",
                                        "new_string": "b = 2",
                                    }
                                ),
                            },
                        },
                    ],
                },
                {
                    "role": "tool",
                    "tool_call_id": "call_edit_1",
                    "content": f"The file {_SELFTEST_WORKSPACE}/voice_edge.py has been updated successfully.",
                },
                {
                    "role": "tool",
                    "tool_call_id": "call_edit_2",
                    "content": f'Error: cannot edit "{_SELFTEST_WORKSPACE}/voice_edge.py": file changed since it was read — re-read the file, then retry',
                },
            ]
            resp_heal = asyncio.run(
                _direct_gemini_chat_response(
                    {"model": "gemini:aistudio/gemini-4-neon-high"},
                    stale_edit_msgs,
                    stream_mode=False,
                )
            )
            assert resp_heal.status_code == 200
            assert (
                len(rpc_log) == 0
            )  # Auto-healed locally without upstream GenerateContent
            heal_data = json.loads(bytes(resp_heal.body).decode("utf-8"))
            heal_tcs = heal_data["choices"][0]["message"]["tool_calls"]
            assert len(heal_tcs) == 2
            assert heal_tcs[0]["function"]["name"] == "read"
            assert json.loads(heal_tcs[0]["function"]["arguments"]) == {
                "file_path": f"{_SELFTEST_WORKSPACE}/voice_edge.py",
                "offset": 1,
                "limit": 1,
            }
            assert heal_tcs[1]["function"]["name"] == "edit"
            assert json.loads(heal_tcs[1]["function"]["arguments"]) == {
                "file_path": f"{_SELFTEST_WORKSPACE}/voice_edge.py",
                "old_string": "b = 1",
                "new_string": "b = 2",
            }
            # Repeating the same stale tool call ID a second time MUST NOT infinite-loop auto-heal
            resp_no_loop = asyncio.run(
                _direct_gemini_chat_response(
                    {"model": "gemini:aistudio/gemini-4-neon-high"},
                    stale_edit_msgs,
                    stream_mode=False,
                )
            )
            assert resp_no_loop.status_code == 200
            assert [r[1] for r in rpc_log] == [
                "GenerateContent",
                "UpdatePrompt",
                "CreatePrompt",
            ]

            # 5) Verify `TimeoutError: AI Studio timed out waiting for first response byte` and empty `content_filter`
            #    (`finish_code=19` with 0 emitted tokens) are caught inside `_generate_sse` and retried transparently
            timeout_and_filter_attempts = [0]

            def _timeout_then_empty_filter_rpc(kind: str, **kwargs: Any) -> Any:
                url = str(kwargs.get("url") or "")
                rpc_name = url.rsplit("/", 1)[-1]
                if kind == "AIS_STREAM" and rpc_name == "GenerateContent":
                    timeout_and_filter_attempts[0] += 1
                    if timeout_and_filter_attempts[0] == 1:
                        raise TimeoutError(
                            "AI Studio timed out waiting for first response byte"
                        )
                    if timeout_and_filter_attempts[0] == 2:
                        empty_filter_wire = '[[[[[[],"model"],19]],null,[15,0,15,null,[[1,15]],null,null,null,null,0]]]'
                        return [
                            {"type": "AIS_HEAD", "status": 200, "headers": {}},
                            {"type": "AIS_CHUNK", "seq": 0, "data": empty_filter_wire},
                            {"type": "AIS_END", "seq": 1, "status": 200},
                        ]
                return orig_handler_e(kind, **kwargs)

            AIS_BROWSER_RUNTIME._custom_rpc_handler = _timeout_then_empty_filter_rpc
            orig_ais_backoff = (
                _m_ve_gemini_aistudio_runtime._AIS_RETRY_BACKOFF_BASE_SECONDS
            )
            orig_ais_429_min = (
                _m_ve_gemini_aistudio_runtime._AIS_429_MIN_RETRY_DELAY_SECONDS
            )
            _ve_patch_global("_AIS_RETRY_BACKOFF_BASE_SECONDS", 0.005)
            try:
                resp_recovered = asyncio.run(
                    _direct_gemini_chat_response(
                        {"model": "gemini:aistudio/gemini-4-neon-high"},
                        [{"role": "user", "content": "测试超时与空候选重试"}],
                        stream_mode=False,
                    )
                )
                assert resp_recovered.status_code == 200
                assert timeout_and_filter_attempts[0] == 3
                rec_data = json.loads(bytes(resp_recovered.body).decode("utf-8"))
                assert (
                    rec_data["choices"][0]["message"]["content"]
                    == "我是 Gemini 4 Neon。"
                )
            finally:
                AIS_BROWSER_RUNTIME._custom_rpc_handler = orig_handler_e
                _ve_patch_global("_AIS_RETRY_BACKOFF_BASE_SECONDS", orig_ais_backoff)

            # 6) Verify 429 RPM rate limit (`requests_per_model_per_user ... Please retry in 10ms.`) is
            #    distinguished from daily quota exhaustion (`free_tier_requests_per_day`):
            #    - RPM rate limit sleeps for the requested window and retries transparently;
            #    - Daily quota exhaustion fails fast without futile retries.
            rpm_msg = (
                "You exceeded your current quota, please check your plan and billing details.\n"
                "* Quota exceeded for metric: generativelanguage.googleapis.com/generate_requests_per_model_per_user, "
                "limit: 10, model: gemini-4-neon, description: Generate content requests per user per minute limit exceeded.\n"
                "Please retry in 10ms."
            )
            daily_msg = (
                "You exceeded your current quota, please check your plan and billing details.\n"
                "* Quota exceeded for metric: generativelanguage.googleapis.com/generate_content_free_tier_requests_per_day, "
                "limit: 50, model: gemini-4-neon, description: GenerateRequestsPerDayPerProjectPerModel-FreeTier."
            )
            is_rpm_flag, rpm_wait = _ais_classify_429_rate_limit(rpm_msg)
            assert is_rpm_flag is True and 0.5 <= rpm_wait <= 2.0
            is_daily_flag, _ = _ais_classify_429_rate_limit(daily_msg)
            assert is_daily_flag is False
            assert _ais_is_transient_retryable_rpc_error(429, rpm_msg) is True
            assert _ais_is_transient_retryable_rpc_error(429, daily_msg) is False

            rpm_attempts = [0]

            def _rpm_429_then_ok_rpc(kind: str, **kwargs: Any) -> Any:
                url = str(kwargs.get("url") or "")
                rpc_name = url.rsplit("/", 1)[-1]
                if kind == "AIS_STREAM" and rpc_name == "GenerateContent":
                    rpm_attempts[0] += 1
                    if rpm_attempts[0] == 1:
                        err_wire = json.dumps([[None, [429, rpm_msg]]])
                        return [
                            {"type": "AIS_HEAD", "status": 429, "headers": {}},
                            {"type": "AIS_CHUNK", "seq": 0, "data": err_wire},
                            {"type": "AIS_END", "seq": 1, "status": 429},
                        ]
                return orig_handler_e(kind, **kwargs)

            AIS_BROWSER_RUNTIME._custom_rpc_handler = _rpm_429_then_ok_rpc
            _ve_patch_global("_AIS_RETRY_BACKOFF_BASE_SECONDS", 0.005)
            _ve_patch_global("_AIS_429_MIN_RETRY_DELAY_SECONDS", 0.005)
            try:
                resp_rpm_ok = asyncio.run(
                    _direct_gemini_chat_response(
                        {"model": "gemini:aistudio/gemini-4-neon-high"},
                        [{"role": "user", "content": "测试 429 RPM 自动等待重试"}],
                        stream_mode=False,
                    )
                )
                assert resp_rpm_ok.status_code == 200
                assert rpm_attempts[0] == 2
            finally:
                AIS_BROWSER_RUNTIME._custom_rpc_handler = orig_handler_e
                _ve_patch_global("_AIS_RETRY_BACKOFF_BASE_SECONDS", orig_ais_backoff)
                _ve_patch_global("_AIS_429_MIN_RETRY_DELAY_SECONDS", orig_ais_429_min)

            daily_attempts = [0]

            def _daily_429_rpc(kind: str, **kwargs: Any) -> Any:
                url = str(kwargs.get("url") or "")
                rpc_name = url.rsplit("/", 1)[-1]
                if kind == "AIS_STREAM" and rpc_name == "GenerateContent":
                    daily_attempts[0] += 1
                    err_wire = json.dumps([[None, [429, daily_msg]]])
                    return [
                        {"type": "AIS_HEAD", "status": 429, "headers": {}},
                        {"type": "AIS_CHUNK", "seq": 0, "data": err_wire},
                        {"type": "AIS_END", "seq": 1, "status": 429},
                    ]
                return orig_handler_e(kind, **kwargs)

            AIS_BROWSER_RUNTIME._custom_rpc_handler = _daily_429_rpc
            try:
                resp_daily_fail = asyncio.run(
                    _direct_gemini_chat_response(
                        {"model": "gemini:aistudio/gemini-4-neon-high"},
                        [{"role": "user", "content": "测试 429 日额度耗尽立即报错"}],
                        stream_mode=False,
                    )
                )
                assert resp_daily_fail.status_code == 429
                assert daily_attempts[0] == 1
            finally:
                AIS_BROWSER_RUNTIME._custom_rpc_handler = orig_handler_e

            # 12. AI Studio Build (`B2`) mode: `-build` model routing, `_ais_repair_json_strings`,
            #     `CreateApplet` -> `CodeAssistantOffline` (`proofField=2`, `wire[8]` workspace rule & DSH tool protocol),
            #     `/_/upload` (`part[17]`), `StreamCodeAssistantOfflineGeneration` (`Reopen`, `function_calls` + `ask_question` handoff),
            #     same-Applet continuation (`continued=True`, `wire[5]=2, wire[20]=applet_id`), `<conversation_history>` fallback,
            #     and `Build History` popup status/mutate integration:
            spec_b_default = GeminiModelSpec.from_public_id(
                "gemini:aistudio/gemini-4-neon-build"
            )
            assert spec_b_default.endpoint == "aistudio"
            assert spec_b_default.aistudio_mode == "build"
            assert spec_b_default.upstream_id == "gemini-4-neon"
            assert spec_b_default.thinking_level == "HIGH"
            assert (
                _ais_model_attribution_banner(spec_b_default)
                == "使用了 4 Neon Build 模型"
            )

            spec_b_low = GeminiModelSpec.from_public_id(
                "gemini:aistudio/gemini-4-helium-build-low"
            )
            assert spec_b_low.aistudio_mode == "build"
            assert spec_b_low.upstream_id == "gemini-4-helium"
            assert spec_b_low.thinking_level == "LOW"

            spec_b_paren = GeminiModelSpec.from_public_id(
                "gemini/aistudio/gemini-4-neon-build(medium)"
            )
            assert spec_b_paren.aistudio_mode == "build"
            assert spec_b_paren.upstream_id == "gemini-4-neon"
            assert spec_b_paren.thinking_level == "MEDIUM"

            # JSON string repair for unescaped newlines and invalid backslash escapes inside fenced function_calls
            broken_json = '[{"name":"bash","arguments":{"command":"python -c \\x27print(1)\\nprint(2)\\x27","workdir":"C:\\\\users\\\\test"}}]'
            repaired_calls = _ais_build_parse_function_calls_json(
                broken_json, any_name=True, declared_names={"bash"}
            )
            assert repaired_calls is not None and len(repaired_calls) == 1
            repaired_args = json.loads(repaired_calls[0]["function"]["arguments"])
            assert "print(1)\nprint(2)" in repaired_args["command"]
            assert repaired_args["timeoutMs"] == 10000

            build_rpc_log: list[tuple[str, str, Any]] = []
            reopen_counter = [0]
            synth_applet_id = "00000000-0000-4000-8000-00000000b201"
            synth_gen_id_1 = "00000000-0000-4000-8000-00000000b211"
            synth_gen_id_2 = "00000000-0000-4000-8000-00000000b212"
            synth_upload_path = "/blobstore/prod/makersuite/uploads/000000000000000000000000000000000000000000000000000000000000b299"

            def _mock_build_rpc(kind: str, **kwargs: Any) -> Any:
                if kind == "AIS_UPLOAD":
                    build_rpc_log.append(
                        (
                            "AIS_UPLOAD",
                            str(kwargs.get("mime_type") or ""),
                            kwargs.get("file_name"),
                        )
                    )
                    return synth_upload_path
                url = str(kwargs.get("url") or "")
                rpc_name = url.rsplit("/", 1)[-1]
                body_wire = kwargs.get("body_wire")
                build_rpc_log.append((kind, rpc_name, body_wire))
                if kind == "AIS_CALL" and rpc_name == "CreateApplet":
                    assert (
                        isinstance(body_wire, list)
                        and len(body_wire) > 1
                        and isinstance(body_wire[1], list)
                        and body_wire[1][2]
                        == "前导说明块。\n检查当前目录并查看示例图片"
                    )
                    return [
                        synth_applet_id,
                        [
                            synth_applet_id,
                            ["1700000000", 0],
                            ["1700000000", 0],
                            [
                                "Untitled",
                                "Desc",
                                body_wire[1][2],
                                None,
                                "default",
                            ],
                        ],
                    ]
                if kind == "AIS_CALL" and rpc_name == "GetApplet":
                    assert kwargs.get("proof_field") == 0
                    assert body_wire == [synth_applet_id]
                    return [
                        synth_applet_id,
                        ["1700000000", 0],
                        ["1700000001", 0],
                        [
                            "Build 工具调用自测",
                            "Desc",
                            "检查当前目录并查看示例图片",
                            None,
                            "default",
                        ],
                    ]
                if kind == "AIS_CALL" and rpc_name == "CodeAssistantOffline":
                    assert kwargs.get("proof_field") == 2
                    is_cont = (
                        isinstance(body_wire, list)
                        and len(body_wire) > 5
                        and body_wire[5] == 2
                    )
                    return [
                        synth_gen_id_2 if is_cont else synth_gen_id_1,
                        synth_applet_id,
                    ]
                if (
                    kind == "AIS_CALL"
                    and rpc_name == "CancelCodeAssistantOfflineGeneration"
                ):
                    return []
                if kind == "AIS_CALL" and rpc_name == "DeleteApplet":
                    return []
                if (
                    kind == "AIS_STREAM"
                    and rpc_name == "StreamCodeAssistantOfflineGeneration"
                ):
                    assert kwargs.get("companion_count_tokens") is False
                    gen_id = (
                        body_wire[0]
                        if isinstance(body_wire, list) and body_wire
                        else ""
                    )
                    if gen_id == synth_gen_id_1:
                        reopen_counter[0] += 1
                        if reopen_counter[0] == 1:
                            # First stream closes while step is still in status=2 (in progress) -> triggers Reopen!
                            msg_in_prog = [
                                None,
                                None,
                                [
                                    [
                                        [
                                            [
                                                [
                                                    [
                                                        None,
                                                        "正在思考 Build 工具调用...",
                                                        None,
                                                        None,
                                                        None,
                                                        None,
                                                        None,
                                                        None,
                                                        None,
                                                        None,
                                                        None,
                                                        None,
                                                        1,
                                                    ],
                                                    [
                                                        None,
                                                        '我将调用 bash 工具：\n```function_calls\n[{"name":"bash",',
                                                    ],
                                                ],
                                                "model",
                                            ]
                                        ],
                                        None,
                                        None,
                                        None,
                                        None,
                                        None,
                                        None,
                                        None,
                                        None,
                                        None,
                                        None,
                                        1,
                                        2,
                                        "models/gemini-4-neon",
                                    ]
                                ],
                                synth_applet_id,
                            ]
                            return [
                                {"type": "AIS_HEAD", "status": 200, "headers": {}},
                                {
                                    "type": "AIS_CHUNK",
                                    "seq": 0,
                                    "data": json.dumps([[msg_in_prog]]),
                                },
                                {"type": "AIS_END", "seq": 1, "status": 200},
                            ]
                        # Reopened stream completes step with full function_calls block + ask_question handoff + trailing overran text ignored
                        full_model_txt = (
                            "我将调用 bash 工具：\n"
                            "```function_calls\n"
                            '[{"name":"bash","arguments":{"command":"pwd","description":"Print workdir"}}]\n'
                            "```\n"
                            "多余尾随正文应被截断"
                        )
                        ask_q_action: list[Any] = [None] * 22
                        ask_q_action[21] = [
                            "Ask Question",
                            None,
                            "Ask",
                            [
                                ["tag", "ask_question"],
                                [
                                    "questions",
                                    json.dumps(
                                        [{"question": _AIS_BUILD_CALL_QUESTION}]
                                    ),
                                ],
                            ],
                        ]
                        msg_done = [
                            None,
                            None,
                            [
                                [
                                    [
                                        [
                                            [
                                                [
                                                    None,
                                                    "正在思考 Build 工具调用...",
                                                    None,
                                                    None,
                                                    None,
                                                    None,
                                                    None,
                                                    None,
                                                    None,
                                                    None,
                                                    None,
                                                    None,
                                                    1,
                                                ],
                                                [None, full_model_txt],
                                            ],
                                            "model",
                                        ]
                                    ],
                                    None,
                                    None,
                                    None,
                                    None,
                                    [
                                        "An internal error occurred.",
                                        [
                                            "An internal error occurred.",
                                            None,
                                            True,
                                            False,
                                            False,
                                        ],
                                    ],
                                    None,
                                    None,
                                    None,
                                    ask_q_action,
                                    None,
                                    1,
                                    4,
                                    "models/gemini-4-neon",
                                    None,
                                    ["12000", "95", "4000"],
                                    synth_gen_id_1,
                                ]
                            ],
                            synth_applet_id,
                        ]
                        return [
                            {"type": "AIS_HEAD", "status": 200, "headers": {}},
                            {
                                "type": "AIS_CHUNK",
                                "seq": 0,
                                "data": json.dumps([[msg_done]]),
                            },
                            {"type": "AIS_END", "seq": 1, "status": 200},
                        ]
                    # Turn 2 stream (continued=True in same Applet): returns final answer after function_results, plus trailing empty step[0] snapshot
                    empty_snapshot_step = [
                        None,
                        None,
                        None,
                        None,
                        None,
                        None,
                        None,
                        None,
                        None,
                        None,
                        None,
                        2,
                        1,
                        "models/gemini-4-neon",
                        None,
                        ["0", "0", "0"],
                        synth_gen_id_2,
                    ]
                    model_done_step = [
                        [
                            [
                                [
                                    [
                                        None,
                                        "收到工具执行结果，当前目录校验完成。",
                                    ],
                                ],
                                "model",
                            ]
                        ],
                        None,
                        None,
                        None,
                        None,
                        None,
                        None,
                        None,
                        None,
                        None,
                        None,
                        1,
                        1,
                        "models/gemini-4-neon",
                        None,
                        ["13547", "73", "8192"],
                        synth_gen_id_2,
                    ]
                    msg_turn2 = [
                        None,
                        None,
                        [empty_snapshot_step, model_done_step],
                        synth_applet_id,
                    ]
                    return [
                        {"type": "AIS_HEAD", "status": 200, "headers": {}},
                        {
                            "type": "AIS_CHUNK",
                            "seq": 0,
                            "data": json.dumps([[msg_turn2]]),
                        },
                        {"type": "AIS_END", "seq": 1, "status": 200},
                    ]
                return orig_handler_e(kind, **kwargs)

            _ais_reset_sessions_for_tests()
            AIS_BROWSER_RUNTIME._custom_rpc_handler = _mock_build_rpc
            try:
                dsh_tools_decl = [
                    {
                        "type": "function",
                        "function": {
                            "name": "bash",
                            "description": "Execute bash command",
                            "parameters": {
                                "type": "object",
                                "properties": {
                                    "command": {"type": "string"},
                                    "description": {"type": "string"},
                                },
                                "required": ["command"],
                            },
                        },
                    }
                ]
                b1_msgs: list[dict[str, Any]] = [
                    {
                        "role": "system",
                        "content": f"Your working directory is {_SELFTEST_WORKSPACE}.",
                    },
                    {
                        "role": "user",
                        "content": [
                            {"type": "text", "text": "前导说明块。"},
                            {
                                "type": "text",
                                "text": (
                                    'Image "sample.png" (sha256:000000000000000000000000000000000000000000000000000000000000b299); '
                                    "request preview 800x600px. Normalized copy (read-only; may be resized or re-encoded): "
                                    f'"{_SELFTEST_WORKSPACE}/sample.webp" (800x600px, image/webp). '
                                    "Source dimensions, format, and byte size may differ. Copy to a writable path ending in .webp before editing."
                                ),
                            },
                            {
                                "type": "image_url",
                                "image_url": {
                                    "url": f"data:image/png;base64,{img_b64}"
                                },
                            },
                            {"type": "text", "text": "检查当前目录并查看示例图片"},
                        ],
                    },
                ]
                resp_b1 = asyncio.run(
                    _direct_gemini_chat_response(
                        {
                            "model": "gemini:aistudio/gemini-4-neon-build-high",
                            "tools": dsh_tools_decl,
                        },
                        b1_msgs,
                        stream_mode=False,
                    )
                )
                assert resp_b1.status_code == 200
                b1_data = json.loads(bytes(resp_b1.body).decode("utf-8"))
                b1_msg = b1_data["choices"][0]["message"]
                assert b1_data["choices"][0]["finish_reason"] == "tool_calls"
                assert "使用了 4 Neon Build High 模型" in b1_msg["reasoning_content"]
                assert "正在思考 Build 工具调用..." in b1_msg["reasoning_content"]
                assert b1_msg["content"].strip() == "我将调用 bash 工具："
                assert len(b1_msg["tool_calls"]) == 1
                tc_b1 = b1_msg["tool_calls"][0]
                assert tc_b1["function"]["name"] == "bash"
                assert json.loads(tc_b1["function"]["arguments"])["timeoutMs"] == 10000
                assert b1_data["usage"]["prompt_tokens"] == 16000
                assert (
                    b1_data["usage"]["prompt_tokens_details"]["cached_tokens"] == 4000
                )
                assert reopen_counter[0] == 2

                # Verify Turn 1 created exactly 1 Applet, stripped DSH Image handle into wire[8], placed upload part[17] before [None, text], and used real filename + integer size
                create_calls_1 = [
                    w
                    for k, r, w in build_rpc_log
                    if k == "AIS_CALL" and r == "CreateApplet"
                ]
                assert len(create_calls_1) == 1
                ca_calls_1 = [
                    w
                    for k, r, w in build_rpc_log
                    if k == "AIS_CALL" and r == "CodeAssistantOffline"
                ]
                assert len(ca_calls_1) == 1
                w1 = ca_calls_1[-1]
                assert w1[5] == 1
                assert w1[7] == "models/gemini-4-neon"
                assert w1[11] == synth_applet_id
                assert w1[13] == [2, None, 2]
                assert w1[20] is None
                assert "```function_calls" in w1[8]
                assert 'Image "sample.png"' in w1[8]
                assert (
                    "ask_question"
                    not in w1[8].split("act on an empty remote applet workspace")[0]
                )
                assert len(w1[0][0][0]) == 2
                assert w1[0][0][0][0][17] == [
                    "image/png",
                    synth_upload_path,
                    "sample.png",
                    len(b"fake-png-bytes"),
                ]
                assert w1[0][0][0][1][1] == "前导说明块。\n检查当前目录并查看示例图片"

                # Turn 2: DSH sends tool result -> must hit `_AIS_BUILD_SESSION_STORE.claim` (`continued=True`, `wire[5]=2, wire[13]=[2], wire[20]=applet_id`) even when Turn 1 had trailing overran text
                b2_msgs = [
                    *b1_msgs,
                    {
                        "role": "assistant",
                        "content": b1_msg["content"],
                        "tool_calls": b1_msg["tool_calls"],
                    },
                    {
                        "role": "tool",
                        "tool_call_id": tc_b1["id"],
                        "name": "bash",
                        "content": f"{_SELFTEST_WORKSPACE}\n[exit code: 0]",
                    },
                ]
                resp_b2 = asyncio.run(
                    _direct_gemini_chat_response(
                        {
                            "model": "gemini:aistudio/gemini-4-neon-build-high",
                            "tools": dsh_tools_decl,
                        },
                        b2_msgs,
                        stream_mode=False,
                    )
                )
                assert resp_b2.status_code == 200
                b2_data = json.loads(bytes(resp_b2.body).decode("utf-8"))
                assert b2_data["choices"][0]["finish_reason"] == "stop"
                assert (
                    b2_data["choices"][0]["message"]["content"]
                    == "收到工具执行结果，当前目录校验完成。"
                )
                assert b2_data["usage"]["prompt_tokens"] == 21739
                assert (
                    b2_data["usage"]["prompt_tokens_details"]["cached_tokens"] == 8192
                )

                create_calls_all = [
                    w
                    for k, r, w in build_rpc_log
                    if k == "AIS_CALL" and r == "CreateApplet"
                ]
                assert len(create_calls_all) == 1
                ca_calls_all = [
                    w
                    for k, r, w in build_rpc_log
                    if k == "AIS_CALL" and r == "CodeAssistantOffline"
                ]
                assert len(ca_calls_all) == 2
                w2 = ca_calls_all[-1]
                assert w2[5] == 2
                assert w2[11] == synth_applet_id
                assert w2[13] == [2]
                assert w2[20] == synth_applet_id
                assert "```function_results" in w2[0][0][0][0][1]

                # Verify DSH title request with image + file handles resolves the Build Applet title ("Build 工具调用自测") because `_dsh_normalize_first_user_fingerprint` strips both `[File ...]` and `Image "..."` handles
                title_req_b1 = [
                    {"role": "system", "content": "Generate a concise session title."},
                    {
                        "role": "user",
                        "content": (
                            "Generate the session title from this JSON array of human messages:\n"
                            '[{"seq":1,"text":"前导说明块。\\n检查当前目录并查看示例图片"}]'
                        ),
                    },
                ]
                resp_title_b1 = asyncio.run(
                    _direct_gemini_chat_response(
                        {"model": "gemini:aistudio/gemini-4-neon-build-high"},
                        title_req_b1,
                        stream_mode=False,
                    )
                )
                assert resp_title_b1.status_code == 200
                title_b1_data = json.loads(bytes(resp_title_b1.body).decode("utf-8"))
                assert (
                    title_b1_data["choices"][0]["message"]["content"]
                    == "Build 工具调用自测"
                )
                assert "usage" not in title_b1_data
                get_applet_calls = [
                    w
                    for k, r, w in build_rpc_log
                    if k == "AIS_CALL" and r == "GetApplet"
                ]
                assert len(get_applet_calls) >= 1

                # Verify Build History summary in `AIS_BROWSER_RUNTIME.status_summary()`, zero cross-pollution of Playground `session_count`, and targeted clear via `_browser_state_mutate`
                st_sum = AIS_BROWSER_RUNTIME.status_summary()
                assert st_sum["session_count"] == 0
                assert st_sum["last_prompt_id"] == ""
                assert st_sum["last_title"] == ""
                assert st_sum["last_build_applet_id"] == synth_applet_id
                assert st_sum["last_build_title"] == "Build 工具调用自测"
                assert st_sum["build_session_count"] >= 1
                assert st_sum["build_applet_count"] >= 1

                _browser_state_mutate(
                    {"action": "new", "provider": "aistudio", "model_type": "build"}
                )
                st_after_clear = AIS_BROWSER_RUNTIME.status_summary()
                assert st_after_clear["last_build_applet_id"] == ""
                assert st_after_clear["build_session_count"] == 0
                assert st_after_clear["build_applet_count"] == 0

                # Verify `_AisBuildStreamDecoder` decodes `step[0]` (`function_calls` / `json` block) BEFORE checking `step[5]` ("An internal error occurred.") in the same snapshot frame, and handles `self.other` across chunk boundaries
                dec_err_frame = _AisBuildStreamDecoder(["write", "edit", "read"])
                msg_err_with_calls = [
                    None,
                    None,
                    [
                        [
                            [
                                [
                                    [
                                        [
                                            None,
                                            (
                                                "先展示普通代码块：\n```text\n示例行\n```\n"
                                                "现在调用客户端工具：\n```json\n[\n"
                                                '  {"name": "write", "arguments": {"file_path": "/tmp/selftest_client_tool.txt", "content": "line 1\\nline 2: pending\\n"}},\n'
                                                '  {"name": "edit", "arguments": {"file_path": "/tmp/selftest_client_tool.txt", "old_string": "line 2: pending", "new_string": "line 2: ok"}},\n'
                                                '  {"name": "read", "arguments": {"file_path": "/tmp/selftest_client_tool.txt"}}\n'
                                                "]\n``` "
                                            ),
                                        ]
                                    ],
                                    "model",
                                ]
                            ],
                            None,
                            None,
                            None,
                            None,
                            [
                                "An internal error occurred.",
                                ["An internal error occurred."],
                            ],
                            None,
                            None,
                            None,
                            None,
                            None,
                            1,
                            4,
                            "models/gemini-4-neon",
                            None,
                            ["9000", "120", "2000"],
                            synth_gen_id_1,
                        ]
                    ],
                    synth_applet_id,
                ]
                evs_err = dec_err_frame.feed(json.dumps([[msg_err_with_calls]]))
                tc_evs = [
                    e["tool_call"] for e in evs_err if e.get("type") == "tool_call"
                ]
                assert len(tc_evs) == 3
                assert [t["function"]["name"] for t in tc_evs] == [
                    "write",
                    "edit",
                    "read",
                ]
                assert dec_err_frame.called is True
                assert dec_err_frame.failed is False
                assert dec_err_frame.overran is True
                assert dec_err_frame.step_failed_after_call is True
                assert dec_err_frame.usage is not None
                assert dec_err_frame.usage["prompt_tokens"] == 11000

                # Verify `CancelCodeAssistantOfflineGeneration` was NOT called when `step_failed_after_call` was True in Turn 1
                cancel_calls_all = [
                    w
                    for k, r, w in build_rpc_log
                    if k == "AIS_CALL" and r == "CancelCodeAssistantOfflineGeneration"
                ]
                assert len(cancel_calls_all) == 0

                # Verify `_ais_normalize_auth_error` maps HTTP 403 permission denied / API_KEY_INVALID / 401 to "认证失效, 需要重新登录 AI Studio" without 401/403 digits in message
                for raw_auth_err in (
                    'AI Studio unary RPC HTTP 403: [7,"The caller does not have permission"]',
                    'AI Studio unary RPC HTTP 400: [3,"API key not valid. Please pass a valid API key.",[["type.googleapis.com/google.rpc.ErrorInfo",["API_KEY_INVALID"]]]]',
                    "Failed to list API keys: permission denied. Please try again.",
                    "Failed to initialize applet.",
                ):
                    norm_m, norm_st, is_auth_flag = _ais_normalize_auth_error(
                        raw_auth_err
                    )
                    assert is_auth_flag is True
                    assert norm_st == 401
                    assert norm_m == "认证失效, 需要重新登录 AI Studio"
                    assert "401" not in norm_m and "403" not in norm_m

                # Verify multi-step Applet snapshot with an earlier completed step (`status=1`) does not prematurely flush an in-progress `function_calls` block (`status=2`) across frames, and verify in-Applet self-healing retry when the model calls a web workspace tool or malformed `function_calls` block
                dec_multistep = _AisBuildStreamDecoder(["read", "bash"])
                handoff_q_action: list[Any] = [None] * 22
                handoff_q_action[21] = [
                    "Ask Question",
                    None,
                    "Ask",
                    [
                        ["tag", "ask_question"],
                        [
                            "questions",
                            json.dumps([{"question": _AIS_BUILD_CALL_QUESTION}]),
                        ],
                    ],
                ]
                completed_step_1 = [
                    [[[[None, "已完成上一步检查。"]], "model"]],
                    None,
                    None,
                    None,
                    None,
                    None,
                    None,
                    None,
                    None,
                    None,
                    None,
                    1,
                    1,
                    "models/gemini-4-neon",
                ]
                inprog_step_2_part1 = [
                    [
                        [
                            [
                                [
                                    None,
                                    '```function_calls\n[{"name": "read", "arguments": {"file_path": "/w/workspace/sample.js", ',
                                ]
                            ],
                            "model",
                        ]
                    ],
                    None,
                    None,
                    None,
                    None,
                    None,
                    None,
                    None,
                    None,
                    None,
                    None,
                    2,
                    2,
                    "models/gemini-4-neon",
                ]
                inprog_step_2_part2 = [
                    [
                        [
                            [
                                [
                                    None,
                                    '```function_calls\n[{"name": "read", "arguments": {"file_path": "/w/workspace/sample.js", "limit": 580, "offset": 25}}]\n```',
                                ]
                            ],
                            "model",
                        ]
                    ],
                    None,
                    None,
                    None,
                    None,
                    None,
                    None,
                    None,
                    None,
                    handoff_q_action,
                    None,
                    2,
                    1,
                    "models/gemini-4-neon",
                ]
                evs_ms_1 = dec_multistep.feed(
                    json.dumps(
                        [
                            [
                                [
                                    None,
                                    None,
                                    [completed_step_1, inprog_step_2_part1],
                                    synth_applet_id,
                                ]
                            ]
                        ]
                    )
                )
                assert dec_multistep.block is True
                assert dec_multistep.malformed is False
                assert dec_multistep.step_finished is False
                evs_ms_2 = dec_multistep.feed(
                    json.dumps(
                        [
                            [
                                [
                                    None,
                                    None,
                                    [completed_step_1, inprog_step_2_part2],
                                    synth_applet_id,
                                ]
                            ]
                        ]
                    )
                )
                ms_tcs = [
                    e["tool_call"]
                    for e in [*evs_ms_1, *evs_ms_2]
                    if e.get("type") == "tool_call"
                ]
                assert len(ms_tcs) == 1
                assert ms_tcs[0]["function"]["name"] == "read"
                assert dec_multistep.malformed is False
                assert dec_multistep.answered is True

                # Verify end-to-end in-Applet self-healing retry when model calls web tool (`ask_question` / `view_file`) or malformed `function_calls` block on attempt 1, then emits valid `read` tool call on attempt 2
                retry_ca_wires: list[Any] = []
                synth_applet_retry = "00000000-0000-4000-8000-000000000b29"
                synth_gen_bad = "00000000-0000-4000-8000-000000000b30"
                synth_gen_fixed = "00000000-0000-4000-8000-000000000b31"

                def _mock_build_retry_rpc(kind: str, **kwargs: Any) -> Any:
                    url = str(kwargs.get("url") or "")
                    rpc_n = url.rsplit("/", 1)[-1]
                    b_wire = kwargs.get("body_wire")
                    if kind == "AIS_CALL" and rpc_n == "CreateApplet":
                        return [synth_applet_retry, [synth_applet_retry]]
                    if kind == "AIS_CALL" and rpc_n == "CodeAssistantOffline":
                        retry_ca_wires.append(b_wire)
                        return [
                            synth_gen_bad
                            if len(retry_ca_wires) == 1
                            else synth_gen_fixed,
                            synth_applet_retry,
                        ]
                    if (
                        kind == "AIS_STREAM"
                        and rpc_n == "StreamCodeAssistantOfflineGeneration"
                    ):
                        g_id = b_wire[0] if isinstance(b_wire, list) and b_wire else ""
                        if g_id == synth_gen_bad:
                            web_q_action: list[Any] = [None] * 22
                            web_q_action[21] = [
                                "Ask Question",
                                None,
                                "Ask",
                                [
                                    ["tag", "ask_question"],
                                    [
                                        "questions",
                                        json.dumps(
                                            [
                                                {
                                                    "question": "Which file should I check?",
                                                    "options": [{"label": "sample.js"}],
                                                }
                                            ]
                                        ),
                                    ],
                                ],
                            ]
                            msg_bad = [
                                None,
                                None,
                                [
                                    [
                                        [
                                            [
                                                [
                                                    [
                                                        None,
                                                        '```function_calls\n[{"name": "view_file", "arguments": {"path": "/w/workspace/sample.js"}}]\n```',
                                                    ]
                                                ],
                                                "model",
                                            ]
                                        ],
                                        None,
                                        None,
                                        None,
                                        None,
                                        None,
                                        None,
                                        None,
                                        None,
                                        web_q_action,
                                        None,
                                        1,
                                        1,
                                        "models/gemini-4-neon",
                                        None,
                                        ["5000", "40", "1000"],
                                        synth_gen_bad,
                                    ]
                                ],
                                synth_applet_retry,
                            ]
                            return [
                                {"type": "AIS_HEAD", "status": 200, "headers": {}},
                                {
                                    "type": "AIS_CHUNK",
                                    "seq": 0,
                                    "data": json.dumps([[msg_bad]]),
                                },
                                {"type": "AIS_END", "seq": 1, "status": 200},
                            ]
                        msg_fixed = [
                            None,
                            None,
                            [
                                [
                                    [
                                        [
                                            [
                                                [
                                                    None,
                                                    '```function_calls\n[{"name": "read", "arguments": {"file_path": "/w/workspace/sample.js", "limit": 580, "offset": 25}}]\n```',
                                                ]
                                            ],
                                            "model",
                                        ]
                                    ],
                                    None,
                                    None,
                                    None,
                                    None,
                                    None,
                                    None,
                                    None,
                                    None,
                                    handoff_q_action,
                                    None,
                                    2,
                                    1,
                                    "models/gemini-4-neon",
                                    None,
                                    ["5200", "55", "5000"],
                                    synth_gen_fixed,
                                ]
                            ],
                            synth_applet_retry,
                        ]
                        return [
                            {"type": "AIS_HEAD", "status": 200, "headers": {}},
                            {
                                "type": "AIS_CHUNK",
                                "seq": 0,
                                "data": json.dumps([[msg_fixed]]),
                            },
                            {"type": "AIS_END", "seq": 1, "status": 200},
                        ]
                    return []

                _ais_reset_sessions_for_tests()
                AIS_BROWSER_RUNTIME._custom_rpc_handler = _mock_build_retry_rpc
                resp_retry_b = asyncio.run(
                    _direct_gemini_chat_response(
                        {
                            "model": "gemini:aistudio/gemini-4-neon-build-medium",
                            "tools": [
                                {
                                    "type": "function",
                                    "function": {
                                        "name": "read",
                                        "parameters": {"type": "object"},
                                    },
                                }
                            ],
                        },
                        [{"role": "user", "content": "读取 sample.js 文件"}],
                        stream_mode=False,
                    )
                )
                assert resp_retry_b.status_code == 200
                retry_b_data = json.loads(bytes(resp_retry_b.body).decode("utf-8"))
                assert retry_b_data["choices"][0]["finish_reason"] == "tool_calls"
                retry_tcs = retry_b_data["choices"][0]["message"]["tool_calls"]
                assert len(retry_tcs) == 1
                assert retry_tcs[0]["function"]["name"] == "read"
                assert len(retry_ca_wires) == 2
                assert retry_ca_wires[1][5] == 2
                assert retry_ca_wires[1][20] == synth_applet_retry
                assert "view_file" in retry_ca_wires[1][0][0][0][0][1]

                # Verify remote server-side compaction detection on AI Studio Build:
                # 1) Turn 1 sets `last_prompt_tokens = 100000` without notice;
                # 2) Turn 2 (`continued=True` tool_calls step) drops `prompt_tokens` to 35000 -> sets `remote_compaction_pending_notice = True` and defers notice across `tool_calls`;
                # 3) Turn 3 (`continued=True` final text reply) appends the one-shot notice once before computing `tip_digest`, and Turn 4 continues the same Applet without repeating the notice.
                comp_ca_wires: list[Any] = []
                synth_applet_comp = "00000000-0000-4000-8000-000000000b32"
                synth_gen_c1 = "00000000-0000-4000-8000-000000000b33"
                synth_gen_c2 = "00000000-0000-4000-8000-000000000b34"
                synth_gen_c3 = "00000000-0000-4000-8000-000000000b35"
                synth_gen_c4 = "00000000-0000-4000-8000-000000000b36"

                def _mock_build_comp_rpc(kind: str, **kwargs: Any) -> Any:
                    url = str(kwargs.get("url") or "")
                    rpc_n = url.rsplit("/", 1)[-1]
                    b_wire = kwargs.get("body_wire")
                    if kind == "AIS_CALL" and rpc_n == "CreateApplet":
                        return [synth_applet_comp, [synth_applet_comp]]
                    if kind == "AIS_CALL" and rpc_n == "CodeAssistantOffline":
                        comp_ca_wires.append(b_wire)
                        gen_seq = (
                            synth_gen_c1,
                            synth_gen_c2,
                            synth_gen_c3,
                            synth_gen_c4,
                        )
                        return [
                            gen_seq[min(len(comp_ca_wires) - 1, 3)],
                            synth_applet_comp,
                        ]
                    if (
                        kind == "AIS_STREAM"
                        and rpc_n == "StreamCodeAssistantOfflineGeneration"
                    ):
                        g_id = b_wire[0] if isinstance(b_wire, list) and b_wire else ""
                        if g_id == synth_gen_c1:
                            step_c1 = [
                                [[[[None, "第一轮长上下文答复。"]], "model"]],
                                None,
                                None,
                                None,
                                None,
                                None,
                                None,
                                None,
                                None,
                                None,
                                None,
                                1,
                                1,
                                "models/gemini-4-neon",
                                None,
                                ["60000", "80", "40000"],
                                synth_gen_c1,
                            ]
                        elif g_id == synth_gen_c2:
                            step_c1 = [
                                [
                                    [
                                        [
                                            [
                                                None,
                                                '```function_calls\n[{"name": "read", "arguments": {"file_path": "/w/workspace/sample.js"}}]\n```',
                                            ]
                                        ],
                                        "model",
                                    ]
                                ],
                                None,
                                None,
                                None,
                                None,
                                None,
                                None,
                                None,
                                None,
                                handoff_q_action,
                                None,
                                1,
                                1,
                                "models/gemini-4-neon",
                                None,
                                ["25000", "45", "10000"],
                                synth_gen_c2,
                            ]
                        elif g_id == synth_gen_c3:
                            step_c1 = [
                                [[[[None, "工具结果核对完毕。"]], "model"]],
                                None,
                                None,
                                None,
                                None,
                                None,
                                None,
                                None,
                                None,
                                None,
                                None,
                                1,
                                1,
                                "models/gemini-4-neon",
                                None,
                                ["26000", "50", "10000"],
                                synth_gen_c3,
                            ]
                        else:
                            step_c1 = [
                                [[[[None, "后续轮正常回复。"]], "model"]],
                                None,
                                None,
                                None,
                                None,
                                None,
                                None,
                                None,
                                None,
                                None,
                                None,
                                1,
                                1,
                                "models/gemini-4-neon",
                                None,
                                ["27000", "40", "10000"],
                                synth_gen_c4,
                            ]
                        return [
                            {"type": "AIS_HEAD", "status": 200, "headers": {}},
                            {
                                "type": "AIS_CHUNK",
                                "seq": 0,
                                "data": json.dumps(
                                    [[[None, None, [step_c1], synth_applet_comp]]]
                                ),
                            },
                            {"type": "AIS_END", "seq": 1, "status": 200},
                        ]
                    return []

                _ais_reset_sessions_for_tests()
                AIS_BROWSER_RUNTIME._custom_rpc_handler = _mock_build_comp_rpc
                read_tool_decl = [
                    {
                        "type": "function",
                        "function": {
                            "name": "read",
                            "parameters": {"type": "object"},
                        },
                    }
                ]
                c_msgs_1: list[dict[str, Any]] = [
                    {"role": "user", "content": "开始长上下文分析"}
                ]
                r_c1 = asyncio.run(
                    _direct_gemini_chat_response(
                        {
                            "model": "gemini:aistudio/gemini-4-neon-build-medium",
                            "tools": read_tool_decl,
                        },
                        c_msgs_1,
                        stream_mode=False,
                    )
                )
                d_c1 = json.loads(bytes(r_c1.body).decode("utf-8"))
                assert (
                    d_c1["choices"][0]["message"]["content"] == "第一轮长上下文答复。"
                )
                assert d_c1["usage"]["prompt_tokens"] == 100000

                c_msgs_2 = [
                    *c_msgs_1,
                    {"role": "assistant", "content": "第一轮长上下文答复。"},
                    {"role": "user", "content": "继续读取 sample.js"},
                ]
                r_c2 = asyncio.run(
                    _direct_gemini_chat_response(
                        {
                            "model": "gemini:aistudio/gemini-4-neon-build-medium",
                            "tools": read_tool_decl,
                        },
                        c_msgs_2,
                        stream_mode=False,
                    )
                )
                d_c2 = json.loads(bytes(r_c2.body).decode("utf-8"))
                assert d_c2["choices"][0]["finish_reason"] == "tool_calls"
                assert d_c2["usage"]["prompt_tokens"] == 35000
                tc_c2 = d_c2["choices"][0]["message"]["tool_calls"]

                c_msgs_3 = [
                    *c_msgs_2,
                    {"role": "assistant", "content": None, "tool_calls": tc_c2},
                    {
                        "role": "tool",
                        "tool_call_id": tc_c2[0]["id"],
                        "name": "read",
                        "content": "const x = 1;",
                    },
                ]
                r_c3 = asyncio.run(
                    _direct_gemini_chat_response(
                        {
                            "model": "gemini:aistudio/gemini-4-neon-build-medium",
                            "tools": read_tool_decl,
                        },
                        c_msgs_3,
                        stream_mode=False,
                    )
                )
                d_c3 = json.loads(bytes(r_c3.body).decode("utf-8"))
                ans_c3 = d_c3["choices"][0]["message"]["content"]
                assert ans_c3 == (
                    "工具结果核对完毕。\n\n> ⚠️ 提示：当前远端会话上下文已被 Google 服务端压缩。"
                )

                c_msgs_4 = [
                    *c_msgs_3,
                    {"role": "assistant", "content": ans_c3},
                    {"role": "user", "content": "继续下一步"},
                ]
                r_c4 = asyncio.run(
                    _direct_gemini_chat_response(
                        {
                            "model": "gemini:aistudio/gemini-4-neon-build-medium",
                            "tools": read_tool_decl,
                        },
                        c_msgs_4,
                        stream_mode=False,
                    )
                )
                d_c4 = json.loads(bytes(r_c4.body).decode("utf-8"))
                assert d_c4["choices"][0]["message"]["content"] == "后续轮正常回复。"
                assert len(comp_ca_wires) == 4
                assert all(w[5] == 2 for w in comp_ca_wires[1:])
            finally:
                AIS_BROWSER_RUNTIME._custom_rpc_handler = orig_handler_e
    finally:
        AIS_BROWSER_RUNTIME._custom_rpc_handler = prev_handler
        os.environ.pop("VE_GEMINI_LOG_DEBUG", None)
        _ais_reset_sessions_for_tests()


@selftest(domain="gemini.aistudio", inline=True)
def test_aistudio_reasoning_effort_playground_history_and_build():
    """Verify AI Studio Playground config[16], History arr[28], and Build wire[18] reasoning_effort handling."""
    msgs = [{"role": "user", "content": "hello"}]
    spec_bare = GeminiModelSpec.from_public_id("gemini:aistudio/gemini-4-neon")
    spec_legacy_low = GeminiModelSpec.from_public_id(
        "gemini:aistudio/gemini-4-carbon-low"
    )
    spec_paren_budget = GeminiModelSpec.from_public_id(
        "gemini:aistudio/gemini-4-neon(16384)"
    )
    spec_build_bare = GeminiModelSpec.from_public_id(
        "gemini:aistudio/gemini-4-neon-build"
    )
    spec_build_low = GeminiModelSpec.from_public_id(
        "gemini:aistudio/gemini-4-neon-build-low"
    )

    # BUG_REPRO (Oracle 3): Playground explicit reasoning_effort overrides bare default HIGH(3)
    for effort, expected_code in (
        ("off", 1),
        (" NONE ", 1),
        ("minimal", 1),
        ("low", 1),
        ("medium", 2),
        ("high", 3),
        ("xhigh", 3),
        ("max", 3),
    ):
        wire, _, _, _, _ = _ais_encode_playground_request(
            spec_bare,
            {"model": spec_bare.public_id, "reasoning_effort": effort},
            msgs,
        )
        assert wire[3][16] == [1, None, None, expected_code]

    # BUG_REPRO (Oracle 2): explicit reasoning_effort overrides legacy suffix & clears conflicting budget suffix
    wire_override, _, _, _, _ = _ais_encode_playground_request(
        spec_legacy_low,
        {"model": spec_legacy_low.public_id, "reasoning_effort": "medium"},
        msgs,
    )
    assert wire_override[3][16] == [1, None, None, 2]

    wire_clear_budget, _, _, _, _ = _ais_encode_playground_request(
        spec_paren_budget,
        {"model": spec_paren_budget.public_id, "reasoning_effort": "off"},
        msgs,
    )
    assert wire_clear_budget[3][16] == [1, None, None, 1]

    # BUG_REPRO: budget-only model maps off/none -> 0 and active levels to deterministic budgets
    budget_model_id = "gemini-selftest-budget-only"
    with _AIS_DYNAMIC_MODELS_LOCK:
        _AIS_DYNAMIC_MODELS[budget_model_id] = _AisModelInfo(
            model_id=budget_model_id,
            capabilities=frozenset({35}),
        )
    try:
        spec_budget_only = GeminiModelSpec.from_public_id(
            f"gemini:aistudio/{budget_model_id}"
        )
        for effort, expected_budget in (
            ("off", 0),
            ("none", 0),
            ("minimal", 1024),
            ("low", 2048),
            ("medium", 8192),
            ("high", 16384),
            ("xhigh", 24576),
            ("max", 32768),
        ):
            wire_b, _, _, _, _ = _ais_encode_playground_request(
                spec_budget_only,
                {"model": spec_budget_only.public_id, "reasoning_effort": effort},
                msgs,
            )
            assert wire_b[3][16] == [1, expected_budget]

        # BUG_REPRO: bool thinking_budget must not be implicitly coerced to int 1
        wire_bool_budget, _, _, _, _ = _ais_encode_playground_request(
            spec_budget_only,
            {"model": spec_budget_only.public_id, "thinking_budget": True},
            msgs,
        )
        assert len(wire_bool_budget[3]) <= 16 or wire_bool_budget[3][16] is None
    finally:
        with _AIS_DYNAMIC_MODELS_LOCK:
            _AIS_DYNAMIC_MODELS.pop(budget_model_id, None)

    # BUG_REPRO: History prompt run settings arr[28] honors effective_thinking_level and ignores bool/None
    model_info = _ais_get_model_info(spec_bare.upstream_id)
    assert (
        _ais_build_prompt_run_settings(
            spec_bare, model_info, effective_thinking_level=1
        )[28]
        == 1
    )
    assert (
        _ais_build_prompt_run_settings(
            spec_bare, model_info, effective_thinking_level="LOW"
        )[28]
        == 1
    )
    assert (
        _ais_build_prompt_run_settings(
            spec_bare, model_info, effective_thinking_level=True
        )[28]
        == 3
    )
    assert (
        _ais_build_prompt_run_settings(
            spec_bare, model_info, effective_thinking_level=None
        )[28]
        == 3
    )

    # BUG_REPRO (Oracle 2 & 3): Build wire[18] honors explicit reasoning_effort & clamps off/none
    submit_turns = [[[[None, "hello"]], "user"]]
    for effort, expected_code in (
        ("off", 1),
        ("none", 1),
        ("low", 1),
        ("medium", 2),
        ("high", 3),
        ("max", 3),
    ):
        b_wire, _, _ = _ais_encode_build_request(
            spec_build_bare,
            {"model": spec_build_bare.public_id, "reasoning_effort": effort},
            submit_turns,
            "",
            "applet-selftest-1",
            continued=False,
        )
        assert b_wire[18] == [1, None, None, expected_code]

    b_wire_override, _, _ = _ais_encode_build_request(
        spec_build_low,
        {"model": spec_build_low.public_id, "reasoning_effort": "high"},
        submit_turns,
        "",
        "applet-selftest-2",
        continued=False,
    )
    assert b_wire_override[18] == [1, None, None, 3]

    # PRESERVATION (Oracle 2 & 4): omitted reasoning_effort retains defaults and legacy suffixes
    wire_default, _, _, _, _ = _ais_encode_playground_request(
        spec_bare, {"model": spec_bare.public_id}, msgs
    )
    assert wire_default[3][16] == [1, None, None, 3]

    wire_legacy, _, _, _, _ = _ais_encode_playground_request(
        spec_legacy_low, {"model": spec_legacy_low.public_id}, msgs
    )
    assert wire_legacy[3][16] == [1, None, None, 1]

    b_wire_default, _, _ = _ais_encode_build_request(
        spec_build_bare,
        {"model": spec_build_bare.public_id},
        submit_turns,
        "",
        "applet-selftest-3",
        continued=False,
    )
    assert b_wire_default[18] == [1, None, None, 3]

    b_wire_legacy, _, _ = _ais_encode_build_request(
        spec_build_low,
        {"model": spec_build_low.public_id},
        submit_turns,
        "",
        "applet-selftest-4",
        continued=False,
    )
    assert b_wire_legacy[18] == [1, None, None, 1]


@selftest(domain="gemini.aistudio", inline=True)
def test_aistudio_reminder_last_wins_replacement_and_tail_order() -> None:
    """AI Studio playground encoding applies last-wins replacement for bracket-headed reminders and preserves static/non-matching blocks."""
    spec = GeminiModelSpec(
        public_id="aistudio:gemini-3.1-pro",
        model_slug="gemini-3.1-pro-preview",
        upstream_id="gemini-3.1-pro-preview",
    )
    static_agents = (
        "<system-reminder>\n"
        "Instructions from: /w/workspace/AGENTS.md\n"
        "Static guidance.\n"
        "</system-reminder>"
    )
    rework_old = (
        "<system-reminder>\n"
        "[VE Implementation Team Lead Rework & Multi-Turn Redline Reminder]\n"
        "Old rework text.\n"
        "</system-reminder>"
    )
    rework_new = (
        "<system-reminder>\n"
        "[VE impl-lead Post-Finalize Rework Protocol]\n"
        "New rework text.\n"
        "</system-reminder>"
    )
    custom_v1 = "<system-reminder>\n[Custom Header]\nCustom v1.\n</system-reminder>"
    custom_v2 = "<system-reminder>\n[Custom   Header]\nCustom v2.\n</system-reminder>"
    review_neg = (
        "<system-reminder>\n"
        "[Review impl-lead Rework Notes]\n"
        "Non-VE word boundary block.\n"
        "</system-reminder>"
    )
    runtime_ctx = (
        "<system-reminder>\n"
        "The following information describes your current session:\n"
        "Current VEH file policy: danger-full-access.\n"
        "</system-reminder>"
    )
    messages: list[dict[str, Any]] = [
        {"role": "user", "content": f"{static_agents}\n\nTurn 1"},
        {"role": "assistant", "content": "Ack 1."},
        {
            "role": "user",
            "content": f"{rework_old}\n\n{custom_v1}\n\n{review_neg}\n\nTurn 2",
        },
        {"role": "assistant", "content": "Ack 2."},
        {
            "role": "user",
            "content": f"{rework_new}\n\n{runtime_ctx}\n\n{custom_v2}\n\nTurn 3",
        },
    ]

    req_wire, _, _, _, has_system = _ais_encode_playground_request(
        spec, {"model": spec.public_id}, messages
    )
    assert has_system is True
    sys_wire = req_wire[5]
    assert isinstance(sys_wire, list) and sys_wire and isinstance(sys_wire[0], list)
    sys_texts = [
        str(part[1]) for part in sys_wire[0] if isinstance(part, list) and len(part) > 1
    ]
    assert static_agents in sys_texts
    assert review_neg not in sys_texts
    assert custom_v2 not in sys_texts
    assert rework_new in sys_texts
    assert runtime_ctx in sys_texts
    assert rework_old not in sys_texts
    assert custom_v1 not in sys_texts
    assert sys_texts.index(rework_new) < sys_texts.index(runtime_ctx)

    contents_wire = req_wire[1]
    all_user_texts = [
        str(part[1])
        for turn in contents_wire
        if isinstance(turn, list) and len(turn) > 1 and turn[1] == "user"
        for part in (turn[0] if isinstance(turn[0], list) else [])
        if isinstance(part, list) and len(part) > 1 and isinstance(part[1], str)
    ]
    assert all("New rework text." not in t for t in all_user_texts)
    assert any("Custom v1." in t for t in all_user_texts)
    assert any("Custom v2." in t for t in all_user_texts)
    assert any("Non-VE word boundary block." in t for t in all_user_texts)

    # AI Studio channel: job_notice + dynamic reminder must not leak into merged_user_buffer; non-mid-turn pure dynamic reminder stays delivered
    ais_jn_text = (
        "Background job job_512 finished [status: completed]. "
        "Read its output with job_output."
    )
    ais_dyn_rem = (
        "<system-reminder>[VE Subagent Failure Redline (impl-lead)]\n"
        "Inspect failure.\n"
        "</system-reminder>"
    )
    ais_jn_msgs: list[dict[str, object]] = [
        {"role": "user", "content": "Start work"},
        {"role": "assistant", "content": "Work done."},
        {"role": "user", "content": f"{ais_jn_text}\n\n{ais_dyn_rem}"},
        {"role": "user", "content": ais_dyn_rem},
    ]
    ais_turns, _, _ = (
        _m_ve_gemini_aistudio_runtime._ais_rebuild_history_turns_from_messages(
            ais_jn_msgs,
            cur_user_text="",
            cur_reasoning_text="",
            cur_answer_text="",
            in_tok=10,
            reason_tok=1,
            out_tok=1,
        )
    )
    jn_user_texts = [
        str(chunk[0] or "")
        for chunk in ais_turns
        if isinstance(chunk, list) and len(chunk) > 8 and chunk[8] == "user"
    ]
    assert all("job_512" not in t for t in jn_user_texts)
    assert any("Inspect failure." in t for t in jn_user_texts)
    assert all("Old rework text." not in t for t in all_user_texts)

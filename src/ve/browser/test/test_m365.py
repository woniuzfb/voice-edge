from __future__ import annotations

import base64
from itertools import pairwise

from ve.testing.registry import selftest
import ve.browser.m365 as _m_ve_browser_m365
import ve.protocol.client_extract as _m_ve_protocol_client_extract
from ve.browser.m365 import (
    _m365_done_is_authoritative,
    _m365_offload_large_tool_results,
    _m365_strip_cite,
)
from ve.core.config import (
    BROWSER_MODEL_METADATA,
    M365_BROWSER_MODEL_TONES,
)
from ve.core.paths import _ve_patch_global, project_root
from ve.gemini.common.models import _harness_enabled
from ve.protocol.client_extract import (
    ClineEnvelope,
    VOICE_EDGE_HARNESS_TOKEN,
    VOICE_EDGE_HARNESS_URL,
    _client_collect_inline_files,
    _client_prompt_from_message,
    _client_text_outside_inline_files,
    _cline_result_close,
    _cline_result_open,
    _harness_client_refusal,
    _harness_inline_image_markdown,
    _harness_ordered_user_content,
    _harness_split_calls,
    _harness_tools_to_openai,
    _harness_user_message,
    _m365_conversation_key,
    _m365_identity_normalize,
)


@selftest(domain="browser.m365", inline=True)
def test_m365_strip_cite_final_strips_truncated_refid_cite_only():
    # REGRESSION: a truncated citation tag on the AUTHORITATIVE terminal frame
    # (final=True) — e.g. "<cite>turn69file21</c" (open complete, REFID present,
    # partial close) — used to leak verbatim into the visible answer, because
    # final mode deliberately does not hold back tails. The narrow fix strips a
    # trailing UNCLOSED cite ONLY when a REFID is present (unambiguously a broken
    # citation the stream can never complete post-terminal), while still
    # preserving a bare literal "<cite>" (no REFID) and ambiguous single tail
    # chars like "!"/"<" so no real answer text is ever eaten.
    s = _m365_strip_cite
    # (a) truncated REFID-bearing cite is stripped at terminal, at several
    # partial-close stages.
    assert s("正文<cite>turn69file21</c", final=True) == "正文"
    assert s("正文<cite>turn1file1", final=True) == "正文"
    assert s("正文<cite>abc</", final=True) == "正文"
    # (b) a bare literal <cite> (no REFID after) is preserved — the deliberate
    # "literal <cite> not mis-deleted" guarantee.
    assert s("看 <cite> 标签", final=True) == "看 <cite> 标签"
    assert s("这是 <cite>", final=True) == "这是 <cite>"
    # (c) ambiguous trailing chars that final mode must NOT eat.
    assert s("完成!", final=True) == "完成!"
    assert s("a<", final=True) == "a<"
    # (d) no regression on the three complete citation encodings.
    assert s("a\ue200x\ue201b", final=True) == "ab"
    assert s("a<cite>turn1file1</cite>b", final=True) == "ab"
    assert s("a【1-turn1file1】b", final=True) == "ab"
    assert s("【重要】提示", final=True) == "【重要】提示"
    # (e) streaming mode already held back partial cites; unchanged.
    assert s("正文<cite>turn1</c", final=False) == "正文"
    assert s("正文<cite>", final=False) == "正文"


@selftest(domain="browser.m365", inline=True)
def test_m365_strip_cite_keeps_markdown_links_and_code_literal():
    # Markdown is display text, not a citation transport. A URL may take many
    # snapshots to complete; therefore no stage may hold or delete it.
    def emulate(cumulative_frames, final_text):
        # Mirror the relay's append-only prefix rule over cumulative snapshots.
        best = ""
        dropped = 0
        for frame in cumulative_frames:
            norm = _m365_strip_cite(frame, final=False)
            if len(norm) > len(best) and norm.startswith(best):
                best = norm
            elif norm and norm != best and not best.startswith(norm):
                dropped += 1
        final_norm = _m365_strip_cite(final_text, final=True)
        if len(final_norm) > len(best) and final_norm.startswith(best):
            best = final_norm
        elif (
            final_norm
            and final_norm != best
            and not final_norm.startswith(best)
            and not best.startswith(final_norm)
        ):
            dropped += 1
        return best, dropped

    def cumulative(text):
        return [text[:i] for i in range(1, len(text) + 1)]

    # Download/citation-shaped links are also visible text and stream normally.
    sp_link = "[voice_edge.py](https://x.sharepoint.com/a/voice_edge.py?csf=1&web=1)"
    assert _m365_strip_cite(sp_link, final=True) == sp_link
    ams_link = (
        "[voice_edge.py](https://us-prod.asyncgw.teams.microsoft.com/v1/objects/"
        "0-eus-d6-x/views/original/voice_edge.py)"
    )
    assert _m365_strip_cite(ams_link, final=True) == ams_link
    # Normal links, images, and code brackets are preserved.
    normal = "见 [示例](https://example.com/page) 说明"
    assert _m365_strip_cite(normal, final=True) == normal
    sp_plain = "[site](https://x.sharepoint.com/sites/foo)"
    assert _m365_strip_cite(sp_plain, final=True) == sp_plain
    # Every character of two links and the subsequent heading is streamable.
    stream_full = (
        "文件在这:[voice_edge.py](https://x.sharepoint.com/a.py?csf=1&web=1) 和 "
        "[content-m365.js](https://x.sharepoint.com/b.js?csf=1&web=1)。\n\n## 尾巴正文"
    )
    final = stream_full
    best, dropped = emulate(cumulative(stream_full), final)
    assert dropped == 0, dropped
    assert "## 尾巴正文" in best
    # char-by-char: a normal link and code brackets stream losslessly.
    best_n, dropped_n = emulate(cumulative(normal), normal)
    assert best_n == normal and dropped_n == 0
    code = "取 messages[0] 与 arr[i]，列表 [1,2,3]\n结束"
    best_c, dropped_c = emulate(cumulative(code), code)
    assert best_c == code and dropped_c == 0
    # no regression: the existing three citation encodings still delete, and a
    # literal <cite> / Chinese 【重要】 are never mis-deleted.
    assert _m365_strip_cite("a\ue200x\ue201b", final=True) == "ab"
    assert _m365_strip_cite("a<cite>turn1file1</cite>b", final=True) == "ab"
    assert _m365_strip_cite("a【1-turn1file1】b", final=True) == "ab"
    assert (
        _m365_strip_cite("看 <cite> 和 【重要】提示", final=True)
        == "看 <cite> 和 【重要】提示"
    )


@selftest(domain="browser.m365", inline=True)
def test_m365_markdown_fixture_snapshots_are_monotonic():
    """The regression fixtures must never make the relay reject a snapshot."""
    fixture_dir = project_root() / "tests"
    for fixture in sorted(fixture_dir.glob("*.md")):
        source = fixture.read_text(encoding="utf-8")
        best = ""
        for offset in range(1, len(source) + 1):
            current = _m365_strip_cite(source[:offset], final=False)
            assert current.startswith(best), (
                fixture.name,
                offset,
                best[-80:],
                current[-80:],
            )
            best = current
        final = _m365_strip_cite(source, final=True)
        assert final.startswith(best), fixture.name
        assert "##" in final, fixture.name

    literal = "`<cite>sample-file</cite> 【1-sample-file】 [x](https://x.invalid)`"
    assert _m365_strip_cite(literal, final=True) == literal


@selftest(domain="browser.m365", inline=True)
def test_m365_stream_pinned_rewrite_frames_stay_monotonic():
    """JS 稳定器钉版后的发出流，经 _m365_strip_cite 必须前缀单调、零丢弃。

    回归场景（tests/test-m365-stream.js 的 Python 侧镜像）：M365 把下载链接的
    临时 URL 原地改写成正式 URL、把【N-x】占位符原地解析为私有区形态；JS 钉版
    保留首发字节，Python 只见前缀一致的累计快照。任何一帧 non-prefix 都会触发
    relay 丢弃 = 正文被吞（"卡在第一个下载链接"的生产 bug）。
    """
    temp = (
        "正文开始\n\n## 下载\n\n"
        "- [下载 报告](https://h.asyncgw.test/v1/objects/temp-a)\n"
        "- [下载 数据](https://h.asyncgw.test/v1/objects/temp-b)\n\n"
        "## xxx\n\n下载后的正文。【1-turn1file1】继续。\n"
    )
    # 钉版后的发出流 = temp 的逐字符前缀（URL 改写被 JS 钉版吸收，保持首发形态）
    best = ""
    stall = 0
    for i in range(1, len(temp) + 1):
        cur = _m365_strip_cite(temp[:i], final=False)
        assert cur.startswith(best), (i, best[-40:], cur[-40:])
        stall = stall + 1 if len(cur) == len(best) else 0
        assert stall <= 40, ("hold window too large", i, stall)
        best = cur
    final = _m365_strip_cite(temp, final=True)
    assert final.startswith(best)
    best = final
    # 占位符被删除；AMS 链接原样保留；## xxx 与尾部正文全量送达
    assert "【1-turn1file1】" not in best
    assert best.endswith("继续。\n")
    assert "## xxx" in best and "temp-a" in best and "temp-b" in best
    # 巨型跨度回归：散文里孤零零的 "【1-" 不得与跨行后真正的 【N-x】 拼成
    # 巨型占位符被整体删除（引用编码恒为单行）。
    assert _m365_strip_cite("【1-\n\n正文【1-x】尾", final=False) == "【1-\n\n正文尾"


@selftest(domain="browser.m365", inline=True)
def test_m365_done_requires_authoritative_completion_signal():
    assert _m365_done_is_authoritative({"type": "M365_DONE"}) is False
    assert (
        _m365_done_is_authoritative(
            {"type": "M365_DONE", "completionSignal": "isLastUpdate"}
        )
        is False
    )
    assert (
        _m365_done_is_authoritative(
            {"type": "M365_DONE", "completionSignal": "signalr-type-3"}
        )
        is True
    )
    assert (
        _m365_done_is_authoritative(
            {"type": "M365_DONE", "completionSignal": "type2-completed"}
        )
        is True
    )
    assert _m365_done_is_authoritative({"authoritative": True}) is True


@selftest(domain="browser.m365", inline=True)
def test_m365_inline_files_match_standalone_literal_markers():
    payload = (
        'print("</file_content>")\nliteral = "<file_content path=\\"fake.py\\">"\n'
    )
    message_text = (
        "正文之前\n"
        '<file_content path="voice_edge.py">\n' + payload + "</file_content>\n"
        "正文之后"
    )
    files = _client_collect_inline_files({"content": message_text})
    assert len(files) == 1
    assert files[0]["name"] == "voice_edge.py"
    assert base64.b64decode(files[0]["data"]).decode("utf-8") == payload
    assert _client_text_outside_inline_files(message_text) == "正文之前\n正文之后"


@selftest(domain="browser.m365", inline=True)
def test_m365_inline_files_match_consecutive_attachments():
    message_text = (
        '<file_content path="a.py">\n'
        "A body\n"
        "</file_content>\n"
        '<file_content path="b.txt">\n'
        "B body\n"
        "</file_content>\n"
        '<file_content path="c.json">\n'
        '{"ok": true}\n'
        "</file_content>\n"
        "正文"
    )
    files = _client_collect_inline_files({"content": message_text})
    assert [item["name"] for item in files] == ["a.py", "b.txt", "c.json"]
    assert [base64.b64decode(item["data"]).decode("utf-8") for item in files] == [
        "A body\n",
        "B body\n",
        '{"ok": true}\n',
    ]
    assert _client_text_outside_inline_files(message_text) == "正文"


@selftest(domain="browser.m365", inline=True)
def test_m365_inline_files_ignore_non_standalone_and_html_entity_markers():
    text = (
        'print("<file_content path=\\"fake.py\\">")\n'
        'print("</file_content>")\n'
        '&lt;file_content path="entity.py"&gt;\n'
        "entity body\n"
        "&lt;/file_content&gt;\n"
    )
    assert _client_collect_inline_files({"content": text}) == []
    assert _client_text_outside_inline_files(text) == text


@selftest(domain="browser.m365", inline=True)
def test_m365_inline_file_without_standalone_closing_marker_fails_closed():
    text = '正文\n<file_content path="broken.py">\nprint("</file_content>")\n'
    assert _client_collect_inline_files({"content": text}) == []
    assert _client_text_outside_inline_files(text) == text


def _m365_harness_message_from_cuts(text: str, cuts: list[int]) -> dict:
    boundaries = [0, *sorted(set(cuts)), len(text)]
    parts = [
        {"type": "text" if index % 2 == 0 else "input_text", "text": text[a:b]}
        for index, (a, b) in enumerate(pairwise(boundaries))
    ]
    return {"content": parts}


@selftest(domain="browser.m365", inline=True)
def test_m365_inline_file_survives_every_single_split_boundary():
    payload = (
        "#!/usr/bin/env python3\n"
        "print('alpha')\n"
        "literal = '<file_content path=\"fake.py\">'\n"
        "literal_close = '</file_content>'\n"
        "print('omega')\n"
    )
    wire = (
        'before\n<file_content path="large.py">\n' + payload + "</file_content>\nafter"
    )
    expected = payload.encode("utf-8")
    for cut in range(1, len(wire)):
        message = _m365_harness_message_from_cuts(wire, [cut])
        files = _client_collect_inline_files(message)
        assert len(files) == 1, (cut, files)
        assert files[0]["name"] == "large.py", cut
        assert base64.b64decode(files[0]["data"]) == expected, cut
        assert _client_prompt_from_message(message) == "before\nafter", cut


@selftest(domain="browser.m365", inline=True)
def test_m365_inline_files_survive_all_line_boundary_splits():
    payload_a = "A0\nA1\nA2\n"
    payload_b = "B0\nB1\nB2"
    wire = (
        'lead\n<file_content path="a.txt">\n'
        + payload_a
        + "</file_content>\n"
        + "<file_content path='b.txt'>\n"
        + payload_b
        + "\n</file_content>\ntail"
    )
    cuts = [i + 1 for i, char in enumerate(wire) if char == "\n"]
    message = _m365_harness_message_from_cuts(wire, cuts)
    files = _client_collect_inline_files(message)
    assert [item["name"] for item in files] == ["a.txt", "b.txt"]
    assert [base64.b64decode(item["data"]) for item in files] == [
        payload_a.encode(),
        payload_b.encode() + b"\n",
    ]
    assert _client_prompt_from_message(message) == "lead\ntail"


@selftest(domain="browser.m365", inline=True)
def test_m365_offload_large_tool_result_replaces_body_with_pointer():
    pass
    saved = _m_ve_protocol_client_extract.M365_TOOL_RESULT_INLINE_MAX_BYTES
    _m_ve_protocol_client_extract.M365_TOOL_RESULT_INLINE_MAX_BYTES = 1024
    try:
        big = "X" * 20000
        messages = [
            {"role": "user", "content": "read both files"},
            {
                "role": "assistant",
                "tool_calls": [
                    {
                        "id": "call_a",
                        "type": "function",
                        "function": {"name": "read_file", "arguments": "{}"},
                    }
                ],
            },
            {"role": "tool", "tool_call_id": "call_a", "content": big},
            {
                "role": "tool",
                "tool_call_id": "call_b",
                "name": "status",
                "content": "ok",
            },
        ]
        new_messages, attachments = _m365_offload_large_tool_results(messages)
        # Exactly the oversized result is offloaded to a text attachment whose
        # bytes are the verbatim body; the small result is never touched.
        assert len(attachments) == 1
        att = attachments[0]
        assert att["kind"] == "file"
        assert att["name"].endswith(".txt")
        assert "read_file" in att["name"]
        assert base64.b64decode(att["data"]).decode("utf-8") == big
        # The big tool message now carries ONLY a short pointer that names the
        # attachment — the body no longer counts against the context window.
        pointer = new_messages[2]["content"]
        assert att["name"] in pointer
        assert big not in pointer
        assert len(pointer.encode("utf-8")) < 512
        # The under-threshold result stays inline verbatim.
        assert new_messages[3]["content"] == "ok"
        # The caller's list and dicts are never mutated (a fresh copy is made).
        assert new_messages is not messages
        assert messages[2]["content"] == big
    finally:
        _m_ve_protocol_client_extract.M365_TOOL_RESULT_INLINE_MAX_BYTES = saved


@selftest(domain="browser.m365", inline=True)
def test_m365_offload_disabled_and_scoped_to_pending_results():
    pass
    saved = _m_ve_protocol_client_extract.M365_TOOL_RESULT_INLINE_MAX_BYTES
    big = "Y" * 20000
    try:
        # A large tool result BEFORE the last user turn is history the browser
        # already owns; prepare() discards it, so it must NOT be offloaded (no
        # composed prompt would ever reference the attachment).
        history = [
            {"role": "tool", "tool_call_id": "old", "content": big},
            {"role": "user", "content": "hello"},
        ]
        _m_ve_protocol_client_extract.M365_TOOL_RESULT_INLINE_MAX_BYTES = 1024
        new_history, history_att = _m365_offload_large_tool_results(history)
        assert history_att == []
        assert new_history is history  # untouched -> same object returned

        # Threshold 0 disables offloading even for a genuine pending result.
        pending = [
            {"role": "user", "content": "go"},
            {"role": "tool", "tool_call_id": "c", "content": big},
        ]
        _m_ve_protocol_client_extract.M365_TOOL_RESULT_INLINE_MAX_BYTES = 0
        new_pending, pending_att = _m365_offload_large_tool_results(pending)
        assert pending_att == []
        assert new_pending is pending
    finally:
        _m_ve_protocol_client_extract.M365_TOOL_RESULT_INLINE_MAX_BYTES = saved


@selftest(domain="browser.m365", inline=True)
def test_m365_inline_large_payload_random_fragment_harness():
    import random

    large_payload = "row-0123456789 abcdefghijklmnopqrstuvwxyz\n" * 32768
    large_wire = '<file_content path="large.txt">\n' + large_payload + "</file_content>"
    large_expected = large_payload.encode()
    medium_payload = "row-0123456789 abcdefghijklmnopqrstuvwxyz\n" * 768
    medium_wire = (
        '<file_content path="large.txt">\n' + medium_payload + "</file_content>"
    )
    medium_expected = medium_payload.encode()
    rng = random.Random(365)
    for case_idx in range(100):
        wire = large_wire if case_idx < 10 else medium_wire
        expected = large_expected if case_idx < 10 else medium_expected
        cut_count = rng.randint(1, 80)
        cuts = sorted(rng.sample(range(1, len(wire)), cut_count))
        files = _client_collect_inline_files(
            _m365_harness_message_from_cuts(wire, cuts)
        )
        assert len(files) == 1
        assert files[0]["size"] == len(expected)
        assert base64.b64decode(files[0]["data"]) == expected


@selftest(domain="browser.m365", inline=True)
def test_m365_inline_final_attachment_without_trailing_newline_fragmented():
    payload = "final body without wrapper newline"
    wire = '<file_content path="final.txt">\n' + payload + "\n</file_content>"
    cuts = [1, 7, 19, 31, len(wire) - 1]
    files = _client_collect_inline_files(_m365_harness_message_from_cuts(wire, cuts))
    assert len(files) == 1
    assert base64.b64decode(files[0]["data"]).decode() == payload + "\n"


@selftest(domain="browser.m365", inline=True)
def test_m365_stream_classic_cline_self_wrap_yields_single_envelope():
    # END-TO-END (streaming) regression. Scenario: a CLASSIC Cline VSCode
    # client (client_kind == "cline") makes m365 relay a system prompt that
    # tells the model to answer inside
    # <attempt_completion><result>…</result></attempt_completion>. m365 is
    # relay_prompt=True, so the model sees that instruction and STREAMS its own
    # envelope. Before the A fix the m365 streaming path did only
    # `content = env.open_prefix() + content` (no strip), so the client received
    # the model's envelope nested inside the transport's envelope (double-wrap /
    # unclosed <result>). This test reproduces the EXACT per-delta wiring the
    # m365 handler now uses (mirrors _direct_m365_chat_response's stream loop):
    #   for each content delta:  piece = env.strip_envelope_tags(delta)
    #                            if piece: emit(env.open_prefix() + piece)
    #   at done:                 emit(env.closing())
    # and asserts the client always receives exactly ONE clean envelope wrapping
    # the answer text — never nested, never unclosed — no matter how the model's
    # tags are split across streamed chunks.
    opening = _cline_result_open()
    closing = _cline_result_close()

    def run_stream(chunks):
        env = ClineEnvelope(True)  # cline active == classic extension
        out = []
        for delta in chunks:
            piece = env.strip_envelope_tags(delta)
            if piece:
                out.append(env.open_prefix() + piece)
        out.append(env.closing())
        return "".join(out)

    # model self-wraps its answer; the transport must emit ONE clean envelope.
    wire = (
        "<attempt_completion><result>Here is the fix:\n"
        "x = 1\n"
        "</result></attempt_completion>"
    )
    answer = "Here is the fix:\nx = 1\n"
    assert run_stream([wire]) == opening + answer + closing
    # split at EVERY boundary: the strip() tag-holdback must keep it correct and
    # never leak a half tag as content nor drop answer text.
    for cut in range(1, len(wire)):
        assert run_stream([wire[:cut], wire[cut:]]) == opening + answer + closing, cut
    # char-by-char streaming (worst-case fragmentation).
    assert run_stream(list(wire)) == opening + answer + closing
    # a model that IGNORES the wrap instruction (plain answer) still gets exactly
    # one transport envelope — the strip path is a no-op on tag-free text.
    plain = "just the answer, no tags"
    assert run_stream([plain]) == opening + plain + closing
    # a model that DOUBLE-wraps (nested envelope) collapses to a single clean
    # envelope: strip removes every tag occurrence, wrap adds exactly one.
    nested = (
        "<attempt_completion><result>"
        "<attempt_completion><result>A</result></attempt_completion>"
        "</result></attempt_completion>"
    )
    assert run_stream([nested]) == opening + "A" + closing
    # answer prose placed OUTSIDE the model's own envelope is preserved (never
    # dropped) and still ends up inside the single transport envelope.
    around = "pre <attempt_completion><result>mid</result></attempt_completion> post"
    assert run_stream([around]) == opening + "pre mid post" + closing


@selftest(domain="browser.m365", inline=True)
def test_m365_conversation_key_ignores_file_body_and_whitespace():
    # Regression guard for per-client-chat identity with uploaded files: the
    # frozen-head key must survive (a) a changed/re-read file body and (b)
    # cosmetic whitespace differences across turns, yet still (c) distinguish
    # chats that attach a DIFFERENT file. Otherwise turn 2 silently starts a
    # fresh M365 conversation instead of continuing turn 1.
    tone = "Claude_Opus"
    turn1 = [
        {
            "role": "user",
            "content": (
                "\u8bf7\u6539\u8fdb\u811a\u672c\n"
                '<file_content path="/voice_edge.py">\n'
                "line one\nline two\n"
                "</file_content>\n"
            ),
        }
    ]
    # Turn 2 replays the first user turn with a re-read file body AND different
    # surrounding whitespace, then adds the assistant reply and a new user turn.
    turn2 = [
        {
            "role": "user",
            "content": (
                "\u8bf7\u6539\u8fdb\u811a\u672c  \n\n"
                '<file_content path="/voice_edge.py">\n'
                "line one CHANGED\nline two\nextra appended line\n"
                "</file_content>\n"
            ),
        },
        {"role": "assistant", "content": "\u597d\u7684"},
        {"role": "user", "content": "\u7ee7\u7eed"},
    ]
    full1, boot1 = _m365_conversation_key(tone, turn1)
    full2, boot2 = _m365_conversation_key(tone, turn2)
    assert boot1 and boot1 == boot2
    assert full1 == "" and full2  # full_key exists only after an assistant reply
    # A different attached file path is a different chat identity.
    turn_other = [
        {
            "role": "user",
            "content": (
                "\u8bf7\u6539\u8fdb\u811a\u672c\n"
                '<file_content path="/other.py">\n'
                "line one\nline two\n"
                "</file_content>\n"
            ),
        }
    ]
    _, boot_other = _m365_conversation_key(tone, turn_other)
    assert boot_other != boot1
    # A prompt with no attachment at all must not collide with an attached one.
    _, boot_plain = _m365_conversation_key(
        tone, [{"role": "user", "content": "\u8bf7\u6539\u8fdb\u811a\u672c"}]
    )
    assert boot_plain != boot1
    # A client that replays the same attachment as a short "[file: /path]"
    # placeholder (instead of the full block) must map to the SAME identity as
    # the original full-block turn, provided the path string matches.
    turn_bracket = [
        {
            "role": "user",
            "content": ("\u8bf7\u6539\u8fdb\u811a\u672c\n[file: /voice_edge.py]\n"),
        }
    ]
    _, boot_bracket = _m365_conversation_key(tone, turn_bracket)
    assert boot_bracket == boot1
    # A bracket placeholder for a DIFFERENT path stays a distinct chat.
    turn_bracket_other = [
        {
            "role": "user",
            "content": "\u8bf7\u6539\u8fdb\u811a\u672c\n[file: /other.py]\n",
        }
    ]
    _, boot_bracket_other = _m365_conversation_key(tone, turn_bracket_other)
    assert boot_bracket_other != boot1
    assert boot_bracket_other == boot_other

    # --- multiple <file_content> blocks in one turn -----------------------
    # Two uploads. Later turns must collapse to the same identity regardless of
    # (a) changed bodies, (b) the number of blank lines BETWEEN blocks, and
    # (c) whether the client replays each as a full block or a "[file:]"
    # placeholder. Yet file ORDER and COUNT must remain part of the identity.
    multi1 = [
        {
            "role": "user",
            "content": (
                "\u5904\u7406\u8fd9\u4e9b\u6587\u4ef6\n"
                '<file_content path="/a.js">\nAAA\n</file_content>\n\n'
                '<file_content path="/b.py">\nBBB\n</file_content>\n'
            ),
        }
    ]
    # bodies changed, extra blank lines between blocks, trailing whitespace
    multi2 = [
        {
            "role": "user",
            "content": (
                "\u5904\u7406\u8fd9\u4e9b\u6587\u4ef6   \n"
                '<file_content path="/a.js">\nAAA changed\nmore\n</file_content>\n\n\n\n'
                '<file_content path="/b.py">\nBBB changed\n</file_content>\n\n'
            ),
        }
    ]
    # both replayed as bracket placeholders
    multi3 = [
        {
            "role": "user",
            "content": "\u5904\u7406\u8fd9\u4e9b\u6587\u4ef6\n[file: /a.js]\n[file: /b.py]\n",
        }
    ]
    _, m1 = _m365_conversation_key(tone, multi1)
    _, m2 = _m365_conversation_key(tone, multi2)
    _, m3 = _m365_conversation_key(tone, multi3)
    assert m1 and m1 == m2 == m3
    # Swapping the two files is a different chat (order matters).
    multi_swap = [
        {
            "role": "user",
            "content": (
                "\u5904\u7406\u8fd9\u4e9b\u6587\u4ef6\n"
                '<file_content path="/b.py">\nBBB\n</file_content>\n'
                '<file_content path="/a.js">\nAAA\n</file_content>\n'
            ),
        }
    ]
    _, m_swap = _m365_conversation_key(tone, multi_swap)
    assert m_swap != m1
    # Only one of the two files is a different chat (count matters).
    multi_subset = [
        {
            "role": "user",
            "content": (
                "\u5904\u7406\u8fd9\u4e9b\u6587\u4ef6\n"
                '<file_content path="/a.js">\nAAA\n</file_content>\n'
            ),
        }
    ]
    _, m_subset = _m365_conversation_key(tone, multi_subset)
    assert m_subset != m1


@selftest(domain="browser.m365", inline=True)
def test_m365_conversation_key_strips_inline_data_images():
    # Regression guard for the client's stripInlineImageBase64 history
    # normalization (continue messageContent.ts): from turn 2 onward the client
    # replays the first assistant reply with every inline-image data-URI
    # collapsed to a bare "![alt]" marker. The conversation identity must be
    # computed on the same normalized text, or the turn that GENERATED the
    # image (full base64 in history) and every later turn (stripped marker)
    # hash to different keys and the M365 conversation silently forks.
    tone = "precise"
    image = "![\u622a\u56fe](data:image/png;base64,iVBORw0KGgoAAAANSUhEUgAAAAE=)"
    turn_generated = [
        {"role": "user", "content": "\u753b\u4e00\u5f20\u56fe"},
        {"role": "assistant", "content": "\u597d\u4e86\n" + image},
    ]
    turn_replayed = [
        {"role": "user", "content": "\u753b\u4e00\u5f20\u56fe"},
        {"role": "assistant", "content": "\u597d\u4e86\n![\u622a\u56fe]"},
        {"role": "user", "content": "\u7ee7\u7eed"},
    ]
    full_generated, _ = _m365_conversation_key(tone, turn_generated)
    full_replayed, _ = _m365_conversation_key(tone, turn_replayed)
    assert full_generated and full_generated == full_replayed

    # Same rule for the FIRST USER turn (the client stripped user-message
    # inline images even before this change): a replayed "![alt]" must map to
    # the chat whose turn 1 carried the full base64.
    _, boot_full = _m365_conversation_key(
        tone, [{"role": "user", "content": "\u770b\u8fd9\u4e2a\n" + image}]
    )
    _, boot_marker = _m365_conversation_key(
        tone, [{"role": "user", "content": "\u770b\u8fd9\u4e2a\n![\u622a\u56fe]"}]
    )
    assert boot_full == boot_marker

    # Only data: URLs are stripped; ordinary link images stay identity-bearing
    # (a chat about a different linked image is a different chat).
    _, boot_linked = _m365_conversation_key(
        tone,
        [
            {
                "role": "user",
                "content": "\u770b\u56fe\n![\u67b6\u6784\u56fe](https://example.com/a.png)",
            }
        ],
    )
    _, boot_linked_b = _m365_conversation_key(
        tone,
        [
            {
                "role": "user",
                "content": "\u770b\u56fe\n![\u67b6\u6784\u56fe](https://example.com/b.png)",
            }
        ],
    )
    _, boot_bare = _m365_conversation_key(
        tone, [{"role": "user", "content": "\u770b\u56fe\n![\u67b6\u6784\u56fe]"}]
    )
    assert boot_linked != boot_linked_b
    assert boot_linked != boot_bare

    # The payload may itself contain parentheses (non-base64 data URIs); the
    # closing paren is found by bracket-depth tracking, not by the first ")".
    nested = "![s](data:image/svg+xml;utf8,<svg>(icon)</svg>)"
    turn_a = [
        {"role": "user", "content": "u"},
        {"role": "assistant", "content": "a\n" + nested + "\ntail"},
    ]
    turn_b = [
        {"role": "user", "content": "u"},
        {"role": "assistant", "content": "a\n![s]\ntail"},
    ]
    key_a, _ = _m365_conversation_key(tone, turn_a)
    key_b, _ = _m365_conversation_key(tone, turn_b)
    assert key_a and key_a == key_b

    # An unterminated image marker is left as literal text (never swallowed).
    dangling = "![x](data:image/png;base64,AAAA"
    normalized = _m365_identity_normalize("pre\n" + dangling)
    assert "data:image/png;base64,AAAA" in normalized


@selftest(domain="browser.m365", inline=True)
def test_harness_metadata_opt_in_is_m365_only():
    for model in M365_BROWSER_MODEL_TONES:
        assert BROWSER_MODEL_METADATA[model]["deepseek_harness"] is True
    for model, meta in BROWSER_MODEL_METADATA.items():
        if model not in M365_BROWSER_MODEL_TONES:
            assert "deepseek_harness" not in meta


@selftest(domain="browser.m365", inline=True)
def test_harness_enabled_requires_flag_and_endpoint():
    # Endpoint unconfigured -> always off, even for opted-in models.
    assert _harness_enabled("LLM:m365-claude-opus") is False
    assert _harness_enabled("gemini:app/gemini-4-carbon-medium") is False
    assert _harness_enabled("gemini:aistudio/gemini-4-argon-high") is False
    assert _harness_enabled("LLM:doubao") is False
    old_url = VOICE_EDGE_HARNESS_URL
    old_token = VOICE_EDGE_HARNESS_TOKEN
    try:
        _ve_patch_global(
            "VOICE_EDGE_HARNESS_URL", "http://127.0.0.1:3080/api/voice-edge"
        )
        _ve_patch_global("VOICE_EDGE_HARNESS_TOKEN", "t")
        assert _harness_enabled("LLM:m365-claude-opus") is True
        assert _harness_enabled("LLM:m365-chatgpt-6.1") is True
        assert _harness_enabled("gemini:app/gemini-4-carbon-medium") is True
        assert _harness_enabled("gemini:aistudio/gemini-4-argon-high") is True
        assert _harness_enabled("gemini:gemini-4-argon") is True
        # Non-opted-in browser models stay on the direct path.
        assert _harness_enabled("LLM:doubao") is False
        assert _harness_enabled("LLM:deepseek") is False
        # Token missing -> off even with a URL.
        _ve_patch_global("VOICE_EDGE_HARNESS_TOKEN", "")
        assert _harness_enabled("LLM:m365-claude-opus") is False
        assert _harness_enabled("gemini:app/gemini-4-carbon-medium") is False
    finally:
        _ve_patch_global("VOICE_EDGE_HARNESS_URL", old_url)
        _ve_patch_global("VOICE_EDGE_HARNESS_TOKEN", old_token)


@selftest(domain="browser.m365", inline=True)
def test_harness_tools_to_openai_conversion_and_collision():
    tools = [
        {
            "name": "bash",
            "description": "run a command",
            "parameters": {
                "type": "object",
                "properties": {"cmd": {"type": "string"}},
            },
        },
        {"name": "read_file", "description": "client-owned collision"},
        {"name": ""},
        "junk",
        {"name": "no_params"},
    ]
    converted, names = _harness_tools_to_openai(tools, {"read_file"})
    # the colliding client tool, the empty name, and the non-dict are dropped
    assert [t["function"]["name"] for t in converted] == ["bash", "no_params"]
    assert names == {"bash", "no_params"}
    assert converted[0]["function"]["description"] == "run a command"
    assert converted[0]["function"]["parameters"]["properties"]["cmd"] == {
        "type": "string"
    }
    # missing parameters -> object schema stub so the relay never sees null
    assert converted[1]["function"]["parameters"] == {
        "type": "object",
        "properties": {},
    }


@selftest(domain="browser.m365", inline=True)
def test_harness_split_calls_partitions_by_name():
    calls = [
        {"id": "1", "function": {"name": "bash", "arguments": "{}"}},
        {"id": "2", "function": {"name": "read_file", "arguments": "{}"}},
        {"id": "3", "function": {}},
    ]
    harness, client = _harness_split_calls(calls, {"bash"})
    assert [c["id"] for c in harness] == ["1"]
    assert [c["id"] for c in client] == ["2", "3"]
    assert _harness_split_calls([], {"bash"}) == ([], [])


@selftest(domain="browser.m365", inline=True)
def test_harness_user_message_mirrors_user_turn_text_verbatim():
    import asyncio

    captured: list = []

    async def fake_post(path: str, payload: dict, timeout_seconds: float = 0.0) -> dict:
        captured.append((path, payload))
        return {"synced": True}

    pass
    original = _m_ve_protocol_client_extract._harness_post
    _m_ve_protocol_client_extract._harness_post = fake_post
    try:
        bridge = {
            "key": "full-1",
            "sequence": 0,
            "boot_key": "boot-1",
            "full_key": "full-1",
        }
        asyncio.run(_harness_user_message(bridge, "LLM:m365-x", "final prompt"))
    finally:
        _m_ve_protocol_client_extract._harness_post = original
    path, payload = captured[0]
    assert path == "/event"
    assert payload["type"] == "voice-edge/sync"
    assert payload["messages"] == [{"role": "user", "text": "final prompt"}]
    assert payload["boot_key"] == "boot-1"
    assert payload["full_key"] == "full-1"
    assert bridge["sequence"] == 1


@selftest(domain="browser.m365", inline=True)
def test_harness_inline_image_markdown_rebuilds_user_images():
    attachments = [
        {
            "kind": "image",
            "name": "image-1.png",
            "mimeType": "image/png",
            "size": 9,
            "data": "iVBORw0K",
        },
        {
            "kind": "file",
            "name": "doc.pdf",
            "mimeType": "application/pdf",
            "size": 4,
            "data": "AAAA",
        },
    ]
    assert (
        _harness_inline_image_markdown(attachments)
        == "\n\n![image-1.png](data:image/png;base64,iVBORw0K)"
    )
    assert _harness_inline_image_markdown([]) == ""
    assert _harness_inline_image_markdown([{"kind": "file"}]) == ""


@selftest(domain="browser.m365", inline=True)
def test_harness_ordered_user_content_preserves_image_positions():
    message = {
        "role": "user",
        "content": [
            {"type": "text", "text": "before"},
            {"type": "image_url", "image_url": {"url": "data:image/png;base64,AA=="}},
            {"type": "text", "text": "middle"},
            {"type": "input_image", "image_url": "data:image/jpeg;base64,/9g="},
            {"type": "text", "text": "after"},
        ],
    }
    attachments = [
        {
            "kind": "image",
            "name": "first.png",
            "mimeType": "image/png",
            "data": "AA==",
            "content_index": 1,
        },
        {
            "kind": "image",
            "name": "second.jpg",
            "mimeType": "image/jpeg",
            "data": "/9g=",
            "content_index": 3,
        },
    ]
    mirrored = _harness_ordered_user_content(message, attachments)
    first = "![first.png](data:image/png;base64,AA==)"
    second = "![second.jpg](data:image/jpeg;base64,/9g=)"
    assert mirrored.index("before") < mirrored.index(first)
    assert mirrored.index(first) < mirrored.index("middle")
    assert mirrored.index("middle") < mirrored.index(second)
    assert mirrored.index(second) < mirrored.index("after")


@selftest(domain="browser.m365", inline=True)
def test_harness_client_refusal_marks_the_call():
    refusal = _harness_client_refusal(
        {"id": "c9", "function": {"name": "read_file", "arguments": "{}"}}
    )
    assert refusal.name == "read_file"
    assert refusal.call_id == "c9"
    assert "separate step" in refusal.content


@selftest(domain="browser.m365", inline=True)
def test_m365_reasoning_effort_gating_streaming_and_non_streaming():
    import asyncio
    import concurrent.futures
    import json
    import queue
    import threading
    from starlette.responses import StreamingResponse

    class _FakeM365Runtime:
        def submit_chat_stream(
            self,
            prompt: str,
            conversation_id: str = "",
            tone: str = "",
            attachments: list | None = None,
            m365_agent: dict | None = None,
            request_idle_seconds: float | None = None,
            new_chat_when_empty: bool = False,
        ):
            del (
                prompt,
                conversation_id,
                tone,
                attachments,
                m365_agent,
                request_idle_seconds,
                new_chat_when_empty,
            )
            fut: concurrent.futures.Future[None] = concurrent.futures.Future()
            fut.set_result(None)
            q: queue.Queue[dict[str, object]] = queue.Queue()
            q.put({"type": "keepalive"})
            q.put({"type": "reasoning", "content": "secret thought"})
            q.put({"type": "delta", "content": "final answer"})
            q.put({"type": "done", "conversation_id": "m365-conv-1"})
            return fut, q, threading.Event(), threading.Event()

    model_name = next(iter(_m_ve_browser_m365.M365_BROWSER_MODEL_TONES))

    async def _collect_stream(body: dict[str, object]) -> list[str]:
        resp = await _m_ve_browser_m365._direct_m365_chat_response(
            model_name, body, [{"role": "user", "content": "hello"}], stream_mode=True
        )
        assert isinstance(resp, StreamingResponse)
        chunks: list[str] = []
        async for chunk in resp.body_iterator:
            chunks.append(
                chunk.decode("utf-8") if isinstance(chunk, bytes) else str(chunk)
            )
        return chunks

    async def scenario() -> None:
        # Streaming: reasoning_effort="off" suppresses both keepalive hint and reasoning chunks
        off_chunks = await _collect_stream(
            {
                "model": model_name,
                "new_conversation": True,
                "reasoning_effort": "off",
                "enable_thinking": True,
            }
        )
        off_joined = "".join(off_chunks)
        assert ": keepalive\n\n" in off_joined
        assert "思考中…" not in off_joined
        assert "secret thought" not in off_joined
        assert "final answer" in off_joined

        # Streaming: reasoning_effort="high" enables keepalive hint and emits reasoning
        high_chunks = await _collect_stream(
            {
                "model": model_name,
                "new_conversation": True,
                "reasoning_effort": "high",
            }
        )
        high_joined = "".join(high_chunks)
        assert "思考中…" in high_joined
        assert "secret thought" in high_joined
        assert "final answer" in high_joined

        # Streaming: omitted reasoning_effort keeps keepalive silent but preserves reasoning
        omitted_chunks = await _collect_stream(
            {"model": model_name, "new_conversation": True}
        )
        omitted_joined = "".join(omitted_chunks)
        assert ": keepalive\n\n" in omitted_joined
        assert "思考中…" not in omitted_joined
        assert "secret thought" in omitted_joined

        # Non-streaming: reasoning_effort="none" suppresses reasoning_content
        ns_off = await _m_ve_browser_m365._direct_m365_chat_response(
            model_name,
            {
                "model": model_name,
                "new_conversation": True,
                "reasoning_effort": "none",
            },
            [{"role": "user", "content": "hello"}],
            stream_mode=False,
        )
        assert ns_off.status_code == 200
        ns_off_data = json.loads(bytes(ns_off.body).decode("utf-8"))
        ns_off_msg = ns_off_data["choices"][0]["message"]
        assert ns_off_msg["content"] == "final answer"
        assert not ns_off_msg.get("reasoning_content")

        # Non-streaming: omitted reasoning_effort preserves reasoning_content
        ns_omitted = await _m_ve_browser_m365._direct_m365_chat_response(
            model_name,
            {"model": model_name, "new_conversation": True},
            [{"role": "user", "content": "hello"}],
            stream_mode=False,
        )
        assert ns_omitted.status_code == 200
        ns_omitted_data = json.loads(bytes(ns_omitted.body).decode("utf-8"))
        assert (
            ns_omitted_data["choices"][0]["message"].get("reasoning_content")
            == "secret thought"
        )

    orig_runtime = _m_ve_browser_m365.M365_BROWSER_RUNTIME
    orig_entry_url = _m_ve_protocol_client_extract.M365_ENTRY_URL
    _ve_patch_global("M365_BROWSER_RUNTIME", _FakeM365Runtime())
    _ve_patch_global("M365_ENTRY_URL", "https://m365.example.test/chat")
    try:
        asyncio.run(scenario())
    finally:
        _ve_patch_global("M365_BROWSER_RUNTIME", orig_runtime)
        _ve_patch_global("M365_ENTRY_URL", orig_entry_url)

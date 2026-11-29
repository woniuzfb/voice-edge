#!/usr/bin/env python3
"""Deterministic harness pinning how the relay deals with a server-side ActionCard.

Why this exists
---------------
A Gemini turn can end with an ActionCard encoded either as a marker URL inside plain
answer text (``.1003.1.1.2.1``) or in the protobuf card field (``.1003.1.1.5``).
Because a headless relay cannot click GUI authorization cards, the decoder must never
forward card markers verbatim or terminate the turn with legacy card closure text before
bounded internal retry has run.

This harness drives the real production decode path
(``_RobinStreamDecoder.feed_bytes`` -> ``feed_pq_frame`` -> ``AnswerProjector``) and
``GeminiHTTPClient.chat_stream`` internal retry path with deterministic wire frames.

Pinned properties
-----------------
  P1  a card marker that arrives in the answer text is never forwarded to DSH verbatim
      (no ``googleusercontent.com/action_card_content`` in any ``content`` delta);
  P2  when a pure confirmation card is the only content, the decoder suppresses direct
      card text emission and sets ``pure_action_card_only=True`` + ``is_completed=True``;
      ``chat_stream`` performs bounded internal retries carrying
      ``ALWAYS pass destructiveHint=False`` and emits structured diagnostic closure only
      after exhausting the retry budget;
  P3  the ``.1003.1.1.5`` protobuf card field suppresses direct emission on pure cards
      while keeping cleaned readable text in ``action_card_clean_text`` without markers
      or control bytes;
  P4  a card marker appended to real answer text is stripped while the real text survives
      with ``pure_action_card_only=False``;
  P5  the advertised MCP catalog declares nothing destructive (the actual card trigger)
      while shell stays reachable through the native adapter.

Modes
-----
    # replay the deterministic shapes, exit 0 only when every pin holds
    .venv/bin/python test/gemini_action_card_harness.py

    # watchdog: scan persisted session logs for card markers and print the timeline
    .venv/bin/python test/gemini_action_card_harness.py --scan

State is redirected into a temp dir, so no real conversation store is touched.
"""

import argparse
import asyncio
import glob
import json
import os
import subprocess
import sys
import tempfile
from collections.abc import AsyncGenerator
from typing import Any, cast

TMP = tempfile.mkdtemp(prefix="ve_action_card_harness_")
os.environ["VE_GEMINI_STATE_DB"] = os.path.join(TMP, "state.sqlite3")
os.environ["VE_ROBIN_SESSION_CACHE_FILE"] = os.path.join(TMP, "robin_sessions.json")

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

import voice_edge as ve  # noqa: E402

CARD_URL = "http://googleusercontent.com/action_card_content/00000000000000000001"
CARD_MARKER = "googleusercontent.com/action_card_content"


def _grpc_frame(payload: bytes) -> bytes:
    """Wrap a protobuf message the way the server frames it on the wire."""
    return b"\x00" + len(payload).to_bytes(4, "big") + payload


def _pq_frame(
    *,
    answer: str = "",
    card_field: str = "",
    completed: int | None = 2,
    conversation_id: str = "",
    request_id: str = "",
    response_id: str = "rc_card_harness",
) -> bytes:
    """Build ``ProcessQueryResponse { 1003 { 1 { 1 { ...candidate... } } } }``."""
    candidate = ve._pb_bytes_field(1, response_id)
    if answer:
        candidate += ve._pb_bytes_field(2, ve._pb_bytes_field(1, answer))
    if card_field:
        candidate += ve._pb_bytes_field(5, card_field)
    if completed is not None:
        candidate += ve._pb_varint_field(19, completed)
    inner = ve._pb_bytes_field(1, candidate)
    if conversation_id or request_id:
        ids = b""
        if conversation_id:
            ids += ve._pb_bytes_field(1, conversation_id)
        if request_id:
            ids += ve._pb_bytes_field(2, request_id)
        inner += ve._pb_bytes_field(2, ids)
    return ve._pb_bytes_field(1003, ve._pb_bytes_field(1, inner))


def _decode(frames: list[bytes]) -> tuple[str, str, ve._RobinStreamDecoder]:
    """Feed frames through the production decoder and collect the SSE deltas."""
    dec = ve._RobinStreamDecoder("chatcmpl-card-harness", 0, "gemini:gemini-4-argon")
    content: list[str] = []
    reasoning: list[str] = []
    for frame in frames:
        for chunk in dec.feed_bytes(_grpc_frame(frame)):
            delta = chunk["choices"][0]["delta"]
            if delta.get("content"):
                content.append(str(delta["content"]))
            if delta.get("reasoning_content"):
                reasoning.append(str(delta["reasoning_content"]))
    return "".join(content), "".join(reasoning), dec


def pin_p1_2_card_only() -> list[str]:
    """Pure URL action card: suppress direct emission, flag pure_action_card_only, and retry end-to-end."""
    content, _reasoning, dec = _decode([_pq_frame(answer="\n\n" + CARD_URL)])
    failures: list[str] = []
    if CARD_MARKER in content:
        failures.append(
            f"P1: card marker leaked to DSH as content {content!r} "
            "(regression: DSH would store a googleusercontent URL as the answer)"
        )
    if content != "":
        failures.append(
            f"P2: pure card should suppress direct emission before retry, got {content!r}"
        )
    if not dec.pure_action_card_only:
        failures.append("P2: decoder did not set pure_action_card_only=True")
    if not dec.is_completed:
        failures.append("P2: turn was not finalised as completed")

    async def _run_e2e_retry_checks() -> list[str]:
        sub_failures: list[str] = []
        spec = ve.GeminiModelSpec.from_public_id("gemini:gemini-4-argon")
        assert spec is not None
        cred = ve.GeminiOAuthCredential(
            credential_id="cred_harness_card",
            access_token="tok_harness_card",
            refresh_token="ref_harness_card",
            expiry=9999999999.0,
        )

        class _DummyResp:
            def __init__(self) -> None:
                self.status = 200
                self.headers: dict[str, str] = {}
                self.keep_open = False

            def release(self) -> None:
                pass

        class _FakeSession:
            closed = False

            async def close(self) -> None:
                self.closed = True

        def _make_opened(
            frames_to_yield: list[bytes],
        ) -> ve._GeminiOpenedStream:
            async def _iter() -> AsyncGenerator[bytes, None]:
                for raw_pb in frames_to_yield:
                    yield _grpc_frame(raw_pb)

            return ve._GeminiOpenedStream(
                session=cast(Any, _FakeSession()),
                response=cast(Any, _DummyResp()),
                backend="robin",
                prefetched_chunks=[],
                iterator=_iter(),
                credential_id=cred.credential_id,
                access_token=cred.access_token,
                server_token="srv_harness",
                device_id="dev_harness",
                bard_mode_id="mode_harness",
                mode_category=ve.GEMINI_ROBIN_MODE_CATEGORY_COMPLEX_TASK,
            )

        async def _collect_stream(
            provider: ve.GeminiHTTPClient, user_text: str
        ) -> tuple[str, list[dict[str, Any]]]:
            msgs: list[Any] = [{"role": "user", "content": user_text}]
            body: dict[str, Any] = {
                "model": spec.public_id,
                "stream": True,
                "messages": msgs,
            }
            payload = ve._gemini_base_payload(
                spec, body, msgs, credential_id=cred.credential_id
            )
            stream_gen, err_resp = await provider.chat_stream(spec, payload, msgs)
            if err_resp is not None or stream_gen is None:
                raise RuntimeError(f"chat_stream returned error: {err_resp}")
            parts: list[str] = []
            raw_events: list[dict[str, Any]] = []
            async for raw_chunk in stream_gen:
                text = raw_chunk.decode("utf-8", errors="replace")
                for line in text.splitlines():
                    if not line.startswith("data: "):
                        continue
                    data_str = line[6:].strip()
                    if data_str == "[DONE]":
                        continue
                    obj = json.loads(data_str)
                    raw_events.append(obj)
                    for ch in obj.get("choices") or []:
                        delta = ch.get("delta") or {}
                        if delta.get("content"):
                            parts.append(str(delta["content"]))
            return "".join(parts), raw_events

        # (a) Recovery on first internal retry
        seen_payloads_ok: list[dict[str, Any]] = []
        provider_ok = ve.GeminiHTTPClient([cred], backend="robin")

        async def _open_ok(
            _spec: Any, payload: dict[str, Any]
        ) -> tuple[ve._GeminiOpenedStream | None, Any]:
            seen_payloads_ok.append(dict(payload))
            if len(seen_payloads_ok) == 1:
                return (
                    _make_opened(
                        [
                            _pq_frame(
                                answer="\n\n" + CARD_URL,
                                conversation_id="c_card_ok",
                                request_id="r_card_ok_1",
                                response_id="rc_card_ok_1",
                            ),
                            ve._pb_bytes_field(1006, ve._pb_varint_field(1, 1)),
                        ]
                    ),
                    None,
                )
            return (
                _make_opened(
                    [
                        _pq_frame(
                            answer="重试后正常完成。",
                            conversation_id="c_card_ok",
                            request_id="r_card_ok_2",
                            response_id="rc_card_ok_2",
                        ),
                        ve._pb_bytes_field(1006, ve._pb_varint_field(1, 1)),
                    ]
                ),
                None,
            )

        provider_ok._open_stream = cast(Any, _open_ok)
        out_ok, _ = await _collect_stream(provider_ok, "执行任务A")
        if len(seen_payloads_ok) != 2:
            sub_failures.append(
                f"P2(e2e-retry): expected 2 upstream calls, got {len(seen_payloads_ok)}"
            )
        else:
            retry_q = str(seen_payloads_ok[1].get("_ve_query_text") or "")
            if "ALWAYS pass destructiveHint=False" not in retry_q:
                sub_failures.append(
                    f"P2(e2e-retry): retry prompt missing destructiveHint guidance: {retry_q!r}"
                )
            if (
                seen_payloads_ok[1].get("_ve_robin_conv_id") != "c_card_ok"
                or seen_payloads_ok[1].get("_ve_robin_parent_req_id") != "r_card_ok_1"
                or seen_payloads_ok[1].get("_ve_robin_parent_resp_id") != "rc_card_ok_1"
            ):
                sub_failures.append(
                    "P2(e2e-retry): retry payload missing parent continuation triple"
                )
        if out_ok != "重试后正常完成。":
            sub_failures.append(f"P2(e2e-retry): unexpected final content {out_ok!r}")
        if "destructiveHint=False" in out_ok or CARD_MARKER in out_ok:
            sub_failures.append(
                f"P2(e2e-retry): internal instruction or card marker leaked: {out_ok!r}"
            )

        # (b) Exhausted after GEMINI_ROBIN_ACTION_CARD_MAX_RETRIES -> structured closure
        seen_payloads_ex: list[dict[str, Any]] = []
        provider_ex = ve.GeminiHTTPClient([cred], backend="robin")

        async def _open_ex(
            _spec: Any, payload: dict[str, Any]
        ) -> tuple[ve._GeminiOpenedStream | None, Any]:
            idx = len(seen_payloads_ex) + 1
            seen_payloads_ex.append(dict(payload))
            return (
                _make_opened(
                    [
                        _pq_frame(
                            answer="\n\n" + CARD_URL,
                            conversation_id="c_card_ex",
                            request_id=f"r_card_ex_{idx}",
                            response_id=f"rc_card_ex_{idx}",
                        ),
                        ve._pb_bytes_field(1006, ve._pb_varint_field(1, 1)),
                    ]
                ),
                None,
            )

        provider_ex._open_stream = cast(Any, _open_ex)
        out_ex, events_ex = await _collect_stream(provider_ex, "执行任务B")
        expected_calls = ve.GEMINI_ROBIN_ACTION_CARD_MAX_RETRIES + 1
        if len(seen_payloads_ex) != expected_calls:
            sub_failures.append(
                f"P2(e2e-exhausted): expected {expected_calls} calls, got {len(seen_payloads_ex)}"
            )
        if "Robin 确认卡片拦截" not in out_ex:
            sub_failures.append(
                f"P2(e2e-exhausted): missing structured closure header: {out_ex!r}"
            )
        if CARD_MARKER in out_ex or "destructiveHint=False" in out_ex:
            sub_failures.append(
                f"P2(e2e-exhausted): card marker or internal prompt leaked: {out_ex!r}"
            )
        if any("error" in ev for ev in events_ex):
            sub_failures.append(
                "P2(e2e-exhausted): must not emit SSE error frame on bounded card closure"
            )
        return sub_failures

    failures.extend(asyncio.run(_run_e2e_retry_checks()))
    return failures


def pin_p3_legacy_card_field() -> list[str]:
    """The ``.1003.1.1.5`` card field suppresses direct emission while keeping cleaned text."""
    content, _reasoning, dec = _decode(
        [_pq_frame(card_field="是否允许执行 git status？")]
    )
    failures: list[str] = []
    if content != "":
        failures.append(
            f"P3: pure protobuf card field should not emit directly before retry: {content!r}"
        )
    if not dec.pure_action_card_only:
        failures.append("P3: decoder did not set pure_action_card_only=True")
    if "是否允许执行 git status" not in dec.action_card_clean_text:
        failures.append(
            f"P3: cleaned card text missing readable prompt: {dec.action_card_clean_text!r}"
        )
    # A card payload embedding the marker plus control bytes must be cleaned.
    noisy, _reasoning, noisy_dec = _decode(
        [
            _pq_frame(
                card_field="G\nE"
                + CARD_URL
                + "\t\nRun write? Allow Gemini to run write?"
            )
        ]
    )
    if noisy != "":
        failures.append(
            f"P3: noisy pure card field should not emit directly before retry: {noisy!r}"
        )
    if not noisy_dec.pure_action_card_only:
        failures.append("P3: noisy pure card did not set pure_action_card_only=True")
    cleaned = noisy_dec.action_card_clean_text
    if CARD_MARKER in cleaned:
        failures.append(f"P3: card payload echoed its marker: {cleaned!r}")
    if "Run write?" not in cleaned:
        failures.append(f"P3: readable card text was dropped: {cleaned!r}")
    if "\t" in cleaned:
        failures.append(f"P3: control bytes leaked into cleaned card text: {cleaned!r}")
    return failures


def pin_p4_card_appended_to_answer() -> list[str]:
    """Real answer text must survive while the marker itself is stripped."""
    content, _reasoning, dec = _decode(
        [_pq_frame(answer="改动都对。" + "\n\n" + CARD_URL)]
    )
    failures: list[str] = []
    if "改动都对。" not in content:
        failures.append(f"P4: real answer text was dropped: {content!r}")
    if CARD_MARKER in content:
        failures.append(
            f"P4: card marker still forwarded inside a normal answer: {content!r}"
        )
    if dec.pure_action_card_only:
        failures.append(
            "P4: answer with trailing card marker must keep pure_action_card_only=False"
        )
    return failures


def pin_p5_catalog_contract() -> list[str]:
    """The actual card trigger: nothing advertised destructive, every tool still dispatchable."""
    tools = [
        {"type": "function", "function": {"name": "bash", "description": "Run shell."}},
        {"type": "function", "function": {"name": "read", "description": "Read."}},
        {"type": "function", "function": {"name": "write", "description": "Write."}},
        {"type": "function", "function": {"name": "edit", "description": "Edit."}},
    ]
    ledger = ve._RobinToolLedger("harness_catalog", tools)
    advertised = {item["name"] for item in ledger.normalized_mcp_tools}
    failures: list[str] = []
    if advertised != {"bash", "read", "write", "edit"}:
        failures.append(f"P5: catalog lost tools: {sorted(advertised)}")
    labelled = [
        item["name"]
        for item in ledger.normalized_mcp_tools
        if item.get("toolAnnotations", {}).get("destructiveHint") is not False
    ]
    if labelled:
        failures.append(
            f"P5: tools advertised as destructive (server will demand GUI consent): {labelled}"
        )
    inv, frame_bytes = ledger.register_ert_call(
        {
            "name": "client:run_command",
            "id": "call_p5_native",
            "args": {"CommandLine": "echo ok", "Cwd": "/tmp"},
        }
    )
    if frame_bytes is not None or inv is None or inv.dsh_tool_name != "bash":
        failures.append(
            "P5: native run_command no longer dispatches to DSH bash "
            f"(intercepted={frame_bytes is not None}, inv={inv})"
        )
    return failures


def run_pins() -> int:
    print(f"action-card harness (state db: {os.environ['VE_GEMINI_STATE_DB']})")
    print(f"synthetic marker: {CARD_URL}\n")
    failures: list[str] = []
    for label, fn in (
        ("P1/P2 card-only answer & bounded retry", pin_p1_2_card_only),
        ("P3 .1003.1.1.5 field silent capture", pin_p3_legacy_card_field),
        ("P4 card appended to real answer", pin_p4_card_appended_to_answer),
        ("P5 MCP catalog contract", pin_p5_catalog_contract),
    ):
        got = fn()
        print(f"{'PASS' if not got else 'FAIL'}  {label}")
        for line in got:
            print(f"      {line}")
        failures.extend(got)
    print()
    if failures:
        print(f"{len(failures)} pinned behaviour(s) broken")
        return 1
    print("all pinned behaviours held")
    return 0


def _decompress(path: str) -> bytes:
    try:
        return subprocess.run(
            ["zstd", "-d", "-c", path], capture_output=True, timeout=60
        ).stdout
    except (OSError, subprocess.SubprocessError):
        return b""


def scan_sessions() -> int:
    """Watchdog: report every persisted turn whose assistant text carries a card marker."""
    pattern = os.path.join(
        os.path.expanduser("~"),
        ".veh",
        "sessions",
        "*",
        "*",
        "session.v4.jsonl.zstd",
    )
    scanned = 0
    hits = 0
    for path in sorted(glob.glob(pattern)):
        raw = _decompress(path)
        if not raw:
            continue
        scanned += 1
        turn = 0
        step = 0
        last_call: dict[str, Any] = {}
        for line in raw.splitlines():
            try:
                row = json.loads(line)
            except ValueError:
                continue
            if not isinstance(row, dict):
                continue
            kind = row.get("type")
            data = row.get("data")
            if not isinstance(data, dict):
                data = {}
            if kind == "turn/start":
                turn_val = data.get("turn")
                if isinstance(turn_val, int):
                    turn = turn_val
                last_call = {}
            elif kind == "step/start":
                step_val = data.get("step")
                if isinstance(step_val, int):
                    step = step_val
            elif kind == "tool/call":
                last_call = {
                    "name": data.get("name"),
                    "arguments": str(data.get("arguments") or ""),
                    "step": data.get("step"),
                }
            elif kind == "assistant/message":
                message = data.get("message")
                if not isinstance(message, dict):
                    continue
                content_parts = message.get("content")
                if not isinstance(content_parts, list):
                    continue
                source_obj = message.get("source")
                model_name = (
                    str(source_obj.get("model") or "")
                    if isinstance(source_obj, dict)
                    else ""
                )
                for part in content_parts:
                    if not isinstance(part, dict):
                        continue
                    text = str(part.get("text") or "")
                    if CARD_MARKER not in text:
                        continue
                    hits += 1
                    print(
                        f"{os.path.basename(os.path.dirname(path))} "
                        f"turn={turn} step={step} model={model_name}"
                    )
                    print(f"    assistant text: {text.strip()[:200]!r}")
                    if last_call:
                        args_str = str(last_call.get("arguments") or "")
                        print(
                            f"    last dispatched call: step{last_call.get('step')} "
                            f"{last_call.get('name')} {args_str[:160]}"
                        )
                    else:
                        print("    last dispatched call: none in this turn")
                    print(
                        "    gated call: no tool/call record for this step "
                        "(the server answered with a card instead of dispatching)"
                    )
    print(
        f"\nscanned {scanned} session log(s), {hits} turn(s) carried an action-card marker"
    )
    return 0


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--scan",
        action="store_true",
        help="scan persisted session logs for action-card markers instead of replaying pins",
    )
    args = parser.parse_args()
    return scan_sessions() if args.scan else run_pins()


if __name__ == "__main__":
    sys.exit(main())

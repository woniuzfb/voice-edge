#!/usr/bin/env python3
"""Three-state offline regression suite for Robin step governance and wait_agent blocking notices.

Modes:
  --mode bug_repro     Must FAIL on Stage-0 baseline, PASS after fix, FAIL on rollback mutations.
  --mode preservation  Must PASS on Stage-0 baseline, PASS after fix, FAIL on guardrail mutations.
  --mode suite         Full edge-case coverage (env boundaries, Relay tail commit, compliance).
  --mode all           Run all three groups sequentially.
"""

import argparse
import asyncio
import atexit
import json
import os
import re
import shutil
import sys
import tempfile
from pathlib import Path
from typing import Any, cast

TMP = tempfile.mkdtemp(prefix="ve_robin_step_wait_test_")
atexit.register(shutil.rmtree, TMP, ignore_errors=True)
os.environ["VE_GEMINI_STATE_DB"] = os.path.join(TMP, "state.sqlite3")
os.environ["VE_ROBIN_SESSION_CACHE_FILE"] = os.path.join(TMP, "robin_sessions.json")

ROOT = str(Path(__file__).resolve().parents[1])
if ROOT not in sys.path:
    sys.path.append(ROOT)

import voice_edge as ve  # noqa: E402


class _DummyResp:
    def __init__(self) -> None:
        self.keep_open = False
        self.released = False

    def release(self) -> None:
        self.released = True


class _DummySession:
    def __init__(self) -> None:
        self.closed = False

    async def close(self) -> None:
        self.closed = True


def _make_spec() -> ve.GeminiModelSpec:
    spec = ve.GeminiModelSpec.from_public_id("gemini:gemini-4-neon")
    assert spec is not None
    return spec


def _sample_tools(*, include_wait_agent: bool = True) -> list[dict[str, Any]]:
    tools: list[dict[str, Any]] = [
        {
            "type": "function",
            "function": {
                "name": "read",
                "description": "Read a UTF-8 text file and return line-numbered content.",
                "parameters": {
                    "type": "object",
                    "properties": {"file_path": {"type": "string"}},
                    "required": ["file_path"],
                },
            },
        },
        {
            "type": "function",
            "function": {
                "name": "list_agents",
                "description": "List all collaborator agents in the current subagent tree.",
                "parameters": {"type": "object", "properties": {}},
            },
        },
    ]
    if include_wait_agent:
        long_desc = (
            "Wait for input at your next step, including agent messages, completion "
            "notifications, and user steering. Returns immediately if new input is pending. "
            "Pending input is delivered to the model as soon as it arrives, otherwise it "
            "blocks until timeout_ms elapses and returns timedOut true."
        )
        tools.append(
            {
                "type": "function",
                "function": {
                    "name": "wait_agent",
                    "description": long_desc,
                    "parameters": {
                        "type": "object",
                        "properties": {"timeout_ms": {"type": "integer"}},
                    },
                },
            }
        )
    return tools


def _make_actor(
    *,
    run_id: str,
    tools: list[dict[str, Any]] | None = None,
    execution_state: str = "WAITING_TOOLS",
    attachment_state: str = "TOOL_HANDOFF",
    ert_flush_succeeds: bool = True,
) -> tuple[ve._RobinRunActor, list[bytes]]:
    spec = _make_spec()
    dsh_tools = _sample_tools() if tools is None else tools
    run = ve._RobinRunState(
        run_id=run_id,
        session_key=f"sk_{run_id}",
        client_session_id=f"sid_{run_id}",
        principal_id="cred_synth_step_wait",
        boot_key=f"bk_{run_id}",
        conversation_id=f"c_{run_id}",
        request_id=f"r_{run_id}",
        response_id=f"rc_{run_id}",
        dsh_tools=dsh_tools,
        execution_state=execution_state,
        attachment_state=attachment_state,
        connected_folders=["/w/workspace"],
    )
    dec = ve._RobinStreamDecoder(
        f"chatcmpl-{run_id}", 1700000000, spec.public_id, run=run
    )
    dec.conversation_id = run.conversation_id
    dec.request_id = run.request_id
    dec.response_id = run.response_id
    actor = ve._RobinRunActor(
        session_id=run.client_session_id,
        session_key=run.session_key,
        boot_key=run.boot_key,
        full_key="",
        http_session=cast(Any, _DummySession()),
        response=cast(Any, _DummyResp()),
        iterator=cast(Any, None),
        decoder=dec,
        run=run,
        credential_id="cred_synth_step_wait",
        conversation_id=run.conversation_id,
        request_id=run.request_id,
        response_id=run.response_id,
        pending_tool_calls=[],
        mux_queue=asyncio.Queue(),
        has_robin_tools=True,
    )
    sent_frames: list[bytes] = []

    async def _fake_flush() -> None:
        if ert_flush_succeeds and actor.decoder.pending_ert_outbound_frames:
            sent_frames.extend(actor.decoder.pending_ert_outbound_frames)
            actor.decoder.pending_ert_outbound_frames.clear()

    async def _fake_ensure(conv_id: str) -> None:
        return None

    actor.flush_pending_ert_outbound = _fake_flush  # type: ignore[method-assign]
    actor.ensure_ert_and_presence = _fake_ensure  # type: ignore[method-assign]
    return actor, sent_frames


def _pb_fields_map(raw: bytes) -> dict[int, list[Any]]:
    out: dict[int, list[Any]] = {}
    for fnum, _wt, val in ve._pb_iter_fields(raw):
        out.setdefault(int(fnum), []).append(val)
    return out


def _decode_ert_response_struct(frame: bytes) -> tuple[str, str, dict[str, Any]]:
    """Decode an ERT FunctionResponse frame built by `_robin_build_execute_remote_tools_result_frame`."""
    top = _pb_fields_map(frame)
    outer = top.get(2, [b""])[0]
    assert isinstance(outer, bytes) and outer
    mid = _pb_fields_map(outer)
    fn_resp_raw = mid.get(1, [b""])[0]
    assert isinstance(fn_resp_raw, bytes) and fn_resp_raw
    fn_fields = _pb_fields_map(fn_resp_raw)
    name = (
        fn_fields.get(1, [b""])[0].decode("utf-8", errors="replace")
        if fn_fields.get(1)
        else ""
    )
    call_id = (
        fn_fields.get(2, [b""])[0].decode("utf-8", errors="replace")
        if fn_fields.get(2)
        else ""
    )
    struct_raw = fn_fields.get(3, [b""])[0]
    struct_dict = (
        ve._pb_decode_struct(struct_raw) if isinstance(struct_raw, bytes) else {}
    )
    return name, call_id, struct_dict


def _add_pending_ert_call(
    actor: ve._RobinRunActor,
    *,
    raw_name: str,
    args: dict[str, Any],
    wire_id: str,
    delivered: bool = True,
) -> tuple[ve._RobinToolInvocation, dict[str, Any]]:
    inv, immediate = actor.run.tool_ledger.register_ert_call(
        {"name": raw_name, "args": args, "id": wire_id, "id_present": True}
    )
    assert immediate is None and inv is not None
    actor.decoder._robin_ingest_dsh_tool_calls([inv])
    tc = actor.decoder.pending_tool_calls[-1]
    if delivered:
        tc["_delivery_state"] = "DELIVERED_TO_DSH"
        actor.decoder.delivered_tool_call_ids.add(str(tc["id"]))
    actor.pending_tool_calls = list(actor.decoder.pending_tool_calls)
    return inv, tc


def _add_pending_relay_call(
    actor: ve._RobinRunActor,
    *,
    tool_name: str,
    args: dict[str, Any],
    job_id: str,
    wire_id: str = "",
    delivered: bool = True,
) -> tuple[ve._RobinToolInvocation, dict[str, Any], asyncio.Future[dict[str, Any]]]:
    fut = ve._relay_open_waiter(job_id)
    assert fut is not None
    ctx = {"relay_job_id": job_id, "relay_wire_call_id": wire_id}
    inv, local = ve._robin_register_dsh_tool_call(
        actor.run.tool_ledger,
        source="relay",
        public_id=job_id,
        orig_name=tool_name,
        raw_args=args,
        relay_ctx=ctx,
    )
    assert local is None and inv is not None
    actor.decoder._robin_ingest_dsh_tool_calls([inv])
    tc = actor.decoder.pending_tool_calls[-1]
    if delivered:
        tc["_delivery_state"] = "DELIVERED_TO_DSH"
        actor.decoder.delivered_tool_call_ids.add(str(tc["id"]))
    actor.pending_tool_calls = list(actor.decoder.pending_tool_calls)
    return inv, tc, fut


def _tool_msg(tc_id: str, content: str) -> dict[str, Any]:
    return {"role": "tool", "tool_call_id": tc_id, "content": content}


def _with_env(overrides: dict[str, str | None]):
    class _EnvCtx:
        def __init__(self) -> None:
            self._saved: dict[str, str | None] = {}

        def __enter__(self) -> None:
            for k, v in overrides.items():
                self._saved[k] = os.environ.get(k)
                if v is None:
                    os.environ.pop(k, None)
                else:
                    os.environ[k] = v

        def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
            for k, v in self._saved.items():
                if v is None:
                    os.environ.pop(k, None)
                else:
                    os.environ[k] = v

    return _EnvCtx()


# =============================================================================
# BUG_REPRO (baseline MUST FAIL, post-fix MUST PASS, rollback mutation MUST FAIL)
# =============================================================================


async def bug_repro_1_step_counting_and_concurrency() -> None:
    actor, sent_frames = _make_actor(run_id="br1")
    assert hasattr(actor.run, "robin_step_count"), (
        "missing robin_step_count on _RobinRunState"
    )
    assert actor.run.robin_step_count == 0

    # Step 1: parallel ERT native tool + Relay MCP tool -> single step (+1, not +2)
    inv_ert, tc_ert = _add_pending_ert_call(
        actor,
        raw_name="client:view_file",
        args={"AbsolutePath": "/w/workspace/test.py"},
        wire_id="w_br1_1",
        delivered=True,
    )
    inv_rel, tc_rel, fut_rel = _add_pending_relay_call(
        actor,
        tool_name="list_agents",
        args={},
        job_id="job_br1_rel1",
        delivered=True,
    )
    st = await actor.submit_tool_results(
        [
            _tool_msg(str(tc_ert["id"]), "1: print('ok')"),
            _tool_msg(str(tc_rel["id"]), '{"agents": []}'),
        ]
    )
    assert st == "ok", f"expected ok, got {st}"
    assert actor.run.robin_step_count == 1, (
        f"parallel ERT+Relay batch should count 1 step, got {actor.run.robin_step_count}"
    )
    assert fut_rel.done()
    assert len(sent_frames) == 1
    assert inv_ert.status == "REPORTED" and inv_rel.status == "REPORTED"

    # Step 2: Class-A split submit (1 delivered, 1 STAGED_FOR_DSH) -> commit only on final batch
    _, tc_a1 = _add_pending_ert_call(
        actor,
        raw_name="client:view_file",
        args={"AbsolutePath": "/w/workspace/a.py"},
        wire_id="w_br1_a1",
        delivered=True,
    )
    _, tc_a2 = _add_pending_ert_call(
        actor,
        raw_name="client:view_file",
        args={"AbsolutePath": "/w/workspace/b.py"},
        wire_id="w_br1_a2",
        delivered=False,
    )
    st_part1 = await actor.submit_tool_results([_tool_msg(str(tc_a1["id"]), "a")])
    assert st_part1 == "ok"
    assert actor.run.robin_step_count == 1, (
        f"split Class-A partial batch must not increment step early, got {actor.run.robin_step_count}"
    )
    tc_a2["_delivery_state"] = "DELIVERED_TO_DSH"
    actor.decoder.delivered_tool_call_ids.add(str(tc_a2["id"]))
    st_part2 = await actor.submit_tool_results([_tool_msg(str(tc_a2["id"]), "b")])
    assert st_part2 == "ok"
    assert actor.run.robin_step_count == 2, (
        f"split Class-A final batch should commit step 2, got {actor.run.robin_step_count}"
    )

    # Step 3: ERT local immediate response (non-list_mcp, non-replay) when pending is empty
    actor.decoder._ingest_raw_tool_calls(
        [
            {
                "name": "client:command_status",
                "args": {"CommandId": "NONEXISTENT_CMD"},
                "id": "w_br1_local",
                "id_present": True,
            }
        ]
    )
    assert actor.run.robin_step_count == 3, (
        f"ERT local immediate response should increment step to 3, got {actor.run.robin_step_count}"
    )

    # New turn (_RobinRunState) resets counter to 0
    fresh_actor, _ = _make_actor(run_id="br1_fresh")
    assert fresh_actor.run.robin_step_count == 0


async def bug_repro_2_tier1_wait_agent_window_and_lossless_json() -> None:
    # Test both ERT and Relay paths at default Tier 1 threshold (step 95; step 94 silent)
    raw_wait_json = '{"timedOut": true, "pending": 1}'

    # ERT channel: step 94 does NOT trigger Tier 1
    actor_ert, sent_frames = _make_actor(run_id="br2_ert")
    assert hasattr(actor_ert.run, "robin_step_count")
    actor_ert.run.robin_step_count = 93
    _, tc_w94 = _add_pending_ert_call(
        actor_ert,
        raw_name="client:execute_mcp",
        args={"ServerName": "veh", "ToolName": "wait_agent", "Arguments": {}},
        wire_id="w_br2_ert_94",
        delivered=True,
    )
    assert (
        await actor_ert.submit_tool_results(
            [_tool_msg(str(tc_w94["id"]), raw_wait_json)]
        )
        == "ok"
    )
    assert actor_ert.run.robin_step_count == 94
    assert actor_ert.run.last_wait_agent_warn_step == 0
    _, _, s94 = _decode_ert_response_struct(sent_frames[-1])
    assert "harness_notice" not in s94, (
        f"step 94 (< default 95) should not trigger Tier 1 notice: {s94!r}"
    )

    # Step 95 triggers Tier 1 while keeping output byte-exact JSON
    sent_frames.clear()
    _, tc_w = _add_pending_ert_call(
        actor_ert,
        raw_name="client:execute_mcp",
        args={"ServerName": "veh", "ToolName": "wait_agent", "Arguments": {}},
        wire_id="w_br2_ert_95",
        delivered=True,
    )
    st = await actor_ert.submit_tool_results(
        [_tool_msg(str(tc_w["id"]), raw_wait_json)]
    )
    assert st == "ok"
    assert actor_ert.run.robin_step_count == 95
    assert actor_ert.run.last_wait_agent_warn_step == 95
    assert len(sent_frames) == 1
    _, _, struct_dict = _decode_ert_response_struct(sent_frames[0])
    assert struct_dict.get("output") == raw_wait_json, (
        f"ERT output must remain byte-exact JSON, got {struct_dict.get('output')!r}"
    )
    assert json.loads(str(struct_dict["output"])) == {"timedOut": True, "pending": 1}
    notice = str(struct_dict.get("harness_notice") or "")
    assert "95/120" in notice and "25" in notice, f"missing Tier 1 notice: {notice!r}"

    # Accelerated interval (min(10, 5) == 5) when custom interval=10 and wait_agent timedOut is true
    with _with_env({"GEMINI_ROBIN_STEP_WARN_INTERVAL": "10"}):
        sent_frames.clear()
        actor_ert.run.robin_step_count = 98
        _, tc_w99 = _add_pending_ert_call(
            actor_ert,
            raw_name="client:execute_mcp",
            args={"ServerName": "veh", "ToolName": "wait_agent", "Arguments": {}},
            wire_id="w_br2_ert_99",
            delivered=True,
        )
        assert (
            await actor_ert.submit_tool_results(
                [_tool_msg(str(tc_w99["id"]), raw_wait_json)]
            )
            == "ok"
        )
        _, _, s99 = _decode_ert_response_struct(sent_frames[-1])
        assert "harness_notice" not in s99, (
            f"step 99 (delta=4 < 5) should not re-warn: {s99!r}"
        )

        _, tc_w100 = _add_pending_ert_call(
            actor_ert,
            raw_name="client:execute_mcp",
            args={"ServerName": "veh", "ToolName": "wait_agent", "Arguments": {}},
            wire_id="w_br2_ert_100",
            delivered=True,
        )
        assert (
            await actor_ert.submit_tool_results(
                [_tool_msg(str(tc_w100["id"]), raw_wait_json)]
            )
            == "ok"
        )
        _, _, s100 = _decode_ert_response_struct(sent_frames[-1])
        assert "100/120" in str(s100.get("harness_notice") or ""), (
            f"step 100 (delta=5) should re-warn on timedOut wait_agent: {s100!r}"
        )
        assert actor_ert.run.last_wait_agent_warn_step == 100

    # Relay channel
    actor_rel, _ = _make_actor(run_id="br2_rel")
    actor_rel.run.robin_step_count = 94
    _, tc_rw, fut_rw = _add_pending_relay_call(
        actor_rel,
        tool_name="wait_agent",
        args={},
        job_id="job_br2_rel_95",
        delivered=True,
    )
    assert (
        await actor_rel.submit_tool_results(
            [_tool_msg(str(tc_rw["id"]), raw_wait_json)]
        )
        == "ok"
    )
    payload = fut_rw.result()
    rel_res = payload["result"]
    assert rel_res.get("output") == raw_wait_json
    assert json.loads(str(rel_res["output"])) == {"timedOut": True, "pending": 1}
    assert "95/120" in str(rel_res.get("harness_notice") or "")


async def bug_repro_3_tier2_high_watermark_no_wait_agent() -> None:
    actor, sent_frames = _make_actor(run_id="br3")
    assert hasattr(actor.run, "robin_step_count")
    actor.run.robin_step_count = 104
    _, tc_r = _add_pending_ert_call(
        actor,
        raw_name="client:view_file",
        args={"AbsolutePath": "/w/workspace/main.py"},
        wire_id="w_br3_105",
        delivered=True,
    )
    st = await actor.submit_tool_results([_tool_msg(str(tc_r["id"]), "line 1")])
    assert st == "ok"
    assert actor.run.robin_step_count == 105
    assert actor.run.last_high_watermark_warn_step == 105
    _, _, struct_dict = _decode_ert_response_struct(sent_frames[-1])
    assert struct_dict.get("content") == "line 1"
    notice = str(struct_dict.get("harness_notice") or "")
    assert "105/120" in notice and "15" in notice, (
        f"missing Tier 2 high-watermark notice: {notice!r}"
    )


async def bug_repro_4_wait_agent_blocking_three_layers() -> None:
    # Layer 1: tool declaration augmentation after 240-char truncation for wait_agent only
    norm = ve._robin_normalize_dsh_tools(_sample_tools(include_wait_agent=True))
    by_name = {item["name"]: item for item in norm}
    wait_desc = str(by_name["wait_agent"]["description"])
    read_desc = str(by_name["read"]["description"])
    assert "blocking" in wait_desc.lower() or "blocks" in wait_desc.lower()
    assert "patiently" in wait_desc.lower() and "unresponsive" in wait_desc.lower(), (
        f"Layer 1 wait_agent description lacks blocking guidance: {wait_desc!r}"
    )
    assert "wait_agent" not in read_desc

    # Layer 2: MCP server description & Relay instructions
    mcp_desc = ve._robin_build_dsh_mcp_description(
        local_tool_names=["read", "wait_agent"]
    )
    assert "wait_agent" in mcp_desc, "Layer 2 MCP description missing wait_agent rule"
    assert "wait_agent" in ve.VE_RELAY_MCP_INSTRUCTIONS, (
        "Layer 2 VE_RELAY_MCP_INSTRUCTIONS missing wait_agent rule"
    )

    # Layer 3A (ERT): active delivered wait_agent in WAITING_TOOLS + TOOL_HANDOFF
    actor_ert, sent_frames = _make_actor(
        run_id="br4_ert",
        execution_state="WAITING_TOOLS",
        attachment_state="TOOL_HANDOFF",
    )
    inv_w, tc_w = _add_pending_ert_call(
        actor_ert,
        raw_name="client:execute_mcp",
        args={"ServerName": "veh", "ToolName": "wait_agent", "Arguments": {}},
        wire_id="w_br4_wait",
        delivered=True,
    )
    pending_before = len(actor_ert.decoder.pending_tool_calls)
    inv_before = len(actor_ert.run.tool_ledger.invocations)
    step_before = getattr(actor_ert.run, "robin_step_count", 0)
    chunks = actor_ert.decoder._ingest_raw_tool_calls(
        [
            {
                "name": "client:view_file",
                "args": {"AbsolutePath": "/w/workspace/other.py"},
                "id": "w_br4_other",
                "id_present": True,
            }
        ]
    )
    assert chunks == []
    assert len(actor_ert.decoder.pending_tool_calls) == pending_before
    assert len(actor_ert.run.tool_ledger.invocations) == inv_before
    assert getattr(actor_ert.run, "robin_step_count", 0) == step_before
    assert len(actor_ert.decoder.pending_ert_outbound_frames) == 1
    _, call_id_3a, s3a = _decode_ert_response_struct(
        actor_ert.decoder.pending_ert_outbound_frames[0]
    )
    assert call_id_3a == "w_br4_other"
    assert s3a.get("status") == "wait_agent_blocking", f"expected 3A frame: {s3a!r}"
    assert "wait_agent" in str(s3a.get("harness_notice") or s3a.get("output") or "")
    actor_ert.decoder.pending_ert_outbound_frames.clear()
    # Original wait_agent still resolves cleanly
    assert (
        await actor_ert.submit_tool_results(
            [_tool_msg(str(tc_w["id"]), '{"timedOut": false}')]
        )
        == "ok"
    )
    assert inv_w.status == "REPORTED"

    # Layer 3A (Relay): active delivered wait_agent + wire_id deficit cleanup
    actor_rel, _ = _make_actor(
        run_id="br4_rel",
        execution_state="WAITING_TOOLS",
        attachment_state="TOOL_HANDOFF",
    )
    inv_rw, tc_rw, fut_rw = _add_pending_relay_call(
        actor_rel,
        tool_name="wait_agent",
        args={},
        job_id="job_br4_rel_wait",
        delivered=True,
    )
    actor_rel.decoder.announced_client_tool_ids.add("w_rel_extra")
    actor_rel.decoder.step_announced_count = 1
    step_rel_before = getattr(actor_rel.run, "robin_step_count", 0)
    inv_extra, local_extra = await actor_rel._relay_dispatch_tool_call(
        "read",
        {"file_path": "/w/workspace/other.py"},
        "job_br4_rel_extra",
        {"relay_job_id": "job_br4_rel_extra", "relay_wire_call_id": "w_rel_extra"},
    )
    assert inv_extra is None and local_extra is not None
    assert local_extra.response_dict.get("status") == "wait_agent_blocking"
    assert "error" not in local_extra.response_dict
    assert "w_rel_extra" not in actor_rel.decoder.announced_client_tool_ids
    assert actor_rel.decoder.step_announced_count == 0
    assert len(actor_rel.decoder.pending_tool_calls) == 1
    assert getattr(actor_rel.run, "robin_step_count", 0) == step_rel_before
    # Original Relay wait_agent completes normally
    assert (
        await actor_rel.submit_tool_results(
            [_tool_msg(str(tc_rw["id"]), '{"timedOut": false}')]
        )
        == "ok"
    )
    assert inv_rw.status == "REPORTED" and fut_rw.done()

    # Layer 3B (same-batch parallel wait_agent + other tool -> single harness_notice on wait_agent)
    actor_3b, sent_3b = _make_actor(run_id="br4_3b")
    _, tc_3b_w = _add_pending_ert_call(
        actor_3b,
        raw_name="client:execute_mcp",
        args={"ServerName": "veh", "ToolName": "wait_agent", "Arguments": {}},
        wire_id="w_3b_w",
        delivered=True,
    )
    _, tc_3b_r = _add_pending_ert_call(
        actor_3b,
        raw_name="client:view_file",
        args={"AbsolutePath": "/w/workspace/a.py"},
        wire_id="w_3b_r",
        delivered=True,
    )
    assert (
        await actor_3b.submit_tool_results(
            [
                _tool_msg(str(tc_3b_w["id"]), '{"timedOut": false}'),
                _tool_msg(str(tc_3b_r["id"]), "hello"),
            ]
        )
        == "ok"
    )
    assert len(sent_3b) == 2
    _, cid0, d0 = _decode_ert_response_struct(sent_3b[0])
    _, cid1, d1 = _decode_ert_response_struct(sent_3b[1])
    by_cid = {cid0: d0, cid1: d1}
    assert "harness_notice" in by_cid["w_3b_w"], (
        f"3B parallel wait_agent should carry notice: {by_cid['w_3b_w']!r}"
    )
    assert "harness_notice" not in by_cid["w_3b_r"], (
        f"only 1 item per batch may carry harness_notice: {by_cid['w_3b_r']!r}"
    )

    # Layer 3B (Relay wait_agent timeout wording preserves status=timeout, isError=True)
    actor_to, _ = _make_actor(
        run_id="br4_to",
        execution_state="RUNNING",
        attachment_state="STREAMING",
    )
    actor_to.loop = asyncio.get_running_loop()
    actor_to._relay_tool_wait_max_seconds = 0.05  # type: ignore[attr-defined]
    orig_resolve = ve._relay_resolve_target

    async def _fake_resolve(*_a: Any, **_kw: Any) -> tuple[Any, Any, str]:
        return actor_to.run, actor_to, "test"

    try:
        ve._relay_resolve_target = _fake_resolve  # type: ignore[assignment]
        http_status, _hdrs, body_bytes = await ve._relay_mcp_tools_call(
            "wait_agent",
            {"timeout_ms": 5000},
            1,
            http_id="http_to_1",
            connection_id="conn_to_1",
            abort_evt=asyncio.Event(),
        )
    finally:
        ve._relay_resolve_target = orig_resolve  # type: ignore[assignment]
    assert http_status == 200
    resp = json.loads(body_bytes.decode("utf-8"))
    res_obj = resp.get("result") or {}
    assert res_obj.get("isError") is True
    content_text = str((res_obj.get("content") or [{}])[0].get("text") or "")
    parsed_to = json.loads(content_text)
    assert parsed_to.get("status") == "timeout"
    err_txt = str(parsed_to.get("error") or "")
    assert (
        "wait_agent" in err_txt
        and "blocking" in err_txt.lower()
        and "patiently" in err_txt.lower()
    ), f"Relay wait_agent timeout error missing guidance: {err_txt!r}"


# =============================================================================
# PRESERVATION (baseline MUST PASS, post-fix MUST PASS, guardrail mutation MUST FAIL)
# =============================================================================


async def preservation_1_low_step_zero_notice_and_lossless_projection() -> None:
    actor, sent_frames = _make_actor(run_id="pr1")
    _, tc_v = _add_pending_ert_call(
        actor,
        raw_name="client:view_file",
        args={"AbsolutePath": "/w/workspace/sample.py"},
        wire_id="w_pr1_1",
        delivered=True,
    )
    st = await actor.submit_tool_results([_tool_msg(str(tc_v["id"]), "1: ok")])
    assert st == "ok"
    assert len(sent_frames) == 1
    _, _, s_dict = _decode_ert_response_struct(sent_frames[0])
    assert s_dict.get("content") == "1: ok"
    assert "harness_notice" not in s_dict

    # Direct projection without _robin_harness_notice stays identical
    proj = ve._robin_project_tool_result_dict(
        {
            "_orig_call_name": "execute_mcp",
            "_mcp_server": "veh",
            "_mcp_tool": "read",
            "output": "plain output",
        }
    )
    assert proj == {"server": "veh", "tool": "read", "output": "plain output"}
    assert "harness_notice" not in proj


async def preservation_2_staged_parallel_wait_agent_not_blocked() -> None:
    # (A) wait_agent still STAGED_FOR_DSH: parallel ERT & Relay calls must pass through
    actor, _ = _make_actor(
        run_id="pr2_staged",
        execution_state="WAITING_TOOLS",
        attachment_state="TOOL_HANDOFF",
    )
    _add_pending_ert_call(
        actor,
        raw_name="client:execute_mcp",
        args={"ServerName": "veh", "ToolName": "wait_agent", "Arguments": {}},
        wire_id="w_pr2_wait",
        delivered=False,
    )
    chunks = actor.decoder._ingest_raw_tool_calls(
        [
            {
                "name": "client:execute_mcp",
                "args": {
                    "ServerName": "veh",
                    "ToolName": "list_agents",
                    "Arguments": {},
                },
                "id": "w_pr2_list",
                "id_present": True,
            }
        ]
    )
    assert chunks, (
        "parallel list_agents with STAGED_FOR_DSH wait_agent must emit DSH tool_call chunk"
    )
    assert len(actor.decoder.pending_tool_calls) == 2
    assert not actor.decoder.pending_ert_outbound_frames

    inv_rel, local_rel = await actor._relay_dispatch_tool_call(
        "read",
        {"file_path": "/w/workspace/a.py"},
        "job_pr2_rel",
        {"relay_job_id": "job_pr2_rel"},
    )
    assert local_rel is None and inv_rel is not None
    assert len(actor.decoder.pending_tool_calls) == 3

    # (B) Delivered wait_agent while run is still RUNNING + STREAMING (pre-handoff gate)
    actor_pre, _ = _make_actor(
        run_id="pr2_pre_handoff",
        execution_state="RUNNING",
        attachment_state="STREAMING",
    )
    _add_pending_ert_call(
        actor_pre,
        raw_name="client:execute_mcp",
        args={"ServerName": "veh", "ToolName": "wait_agent", "Arguments": {}},
        wire_id="w_pr2_pre_wait",
        delivered=True,
    )
    actor_pre.run.execution_state = "RUNNING"
    actor_pre.run.attachment_state = "STREAMING"
    chunks_pre = actor_pre.decoder._ingest_raw_tool_calls(
        [
            {
                "name": "client:execute_mcp",
                "args": {
                    "ServerName": "veh",
                    "ToolName": "list_agents",
                    "Arguments": {},
                },
                "id": "w_pr2_pre_list",
                "id_present": True,
            }
        ]
    )
    assert chunks_pre, (
        "parallel list_agents before WAITING_TOOLS/TOOL_HANDOFF must not be blocked"
    )
    assert len(actor_pre.decoder.pending_tool_calls) == 2
    assert not actor_pre.decoder.pending_ert_outbound_frames


async def preservation_3_ert_replay_and_list_mcp_no_intercept() -> None:
    actor, _ = _make_actor(
        run_id="pr3",
        execution_state="WAITING_TOOLS",
        attachment_state="TOOL_HANDOFF",
    )
    _add_pending_ert_call(
        actor,
        raw_name="client:execute_mcp",
        args={"ServerName": "veh", "ToolName": "wait_agent", "Arguments": {}},
        wire_id="w_pr3_wait",
        delivered=True,
    )
    step_before = getattr(actor.run, "robin_step_count", 0)
    # Replay of same wire_id for in-flight wait_agent must be silently absorbed
    chunks_rep = actor.decoder._ingest_raw_tool_calls(
        [
            {
                "name": "client:execute_mcp",
                "args": {
                    "ServerName": "veh",
                    "ToolName": "wait_agent",
                    "Arguments": {},
                },
                "id": "w_pr3_wait",
                "id_present": True,
            }
        ]
    )
    assert chunks_rep == []
    assert not actor.decoder.pending_ert_outbound_frames
    assert len(actor.decoder.pending_tool_calls) == 1
    assert getattr(actor.run, "robin_step_count", 0) == step_before

    # list_mcp handshake must always return normal list_mcp frame and never increment step
    actor.decoder._ingest_raw_tool_calls(
        [{"name": "client:list_mcp", "args": {}, "id": "w_pr3_lm", "id_present": True}]
    )
    assert len(actor.decoder.pending_ert_outbound_frames) == 1
    fn_name, _, lm_struct = _decode_ert_response_struct(
        actor.decoder.pending_ert_outbound_frames[0]
    )
    assert fn_name == "list_mcp" and "servers" in lm_struct
    assert getattr(actor.run, "robin_step_count", 0) == step_before


async def preservation_4_send_failed_rollback_and_rollover() -> None:
    # send_failed must roll back pending_tool_calls, inv.status, and NOT commit step count
    actor, _ = _make_actor(run_id="pr4", ert_flush_succeeds=False)
    inv, tc = _add_pending_ert_call(
        actor,
        raw_name="client:view_file",
        args={"AbsolutePath": "/w/workspace/x.py"},
        wire_id="w_pr4_1",
        delivered=True,
    )
    step_before = getattr(actor.run, "robin_step_count", 0)
    st = await actor.submit_tool_results([_tool_msg(str(tc["id"]), "content x")])
    assert st == "send_failed"
    assert inv.status == "DISPATCHED"
    assert len(actor.decoder.pending_tool_calls) == 1
    assert getattr(actor.run, "robin_step_count", 0) == step_before

    # Rollover reuses the same run state without losing or double-counting steps
    actor.decoder.on_pq_stream_rollover()
    actor.decoder.on_ert_stream_rollover()
    assert getattr(actor.run, "robin_step_count", 0) == step_before


async def preservation_5_spliced_notice_signature_and_budget() -> None:
    # _spliced_user_notice preserved
    proj = ve._robin_project_tool_result_dict(
        {
            "_orig_call_name": "execute_mcp",
            "_mcp_server": "veh",
            "_mcp_tool": "read",
            "output": "file body",
            "_spliced_user_notice": "User follow-up instruction",
        }
    )
    assert "--- [Harness Notice] ---" in str(proj.get("harness_user_notice") or "")
    assert "User follow-up instruction" in str(proj.get("harness_user_notice") or "")
    assert "--- [Harness Notice] ---" not in str(proj.get("output") or "")

    # _robin_tools_signature ignores tool description changes
    t1 = _sample_tools(include_wait_agent=True)
    t2 = _sample_tools(include_wait_agent=True)
    t2[-1]["function"]["description"] = "Completely different description text."
    assert ve._robin_tools_signature(t1) == ve._robin_tools_signature(t2)

    # build_list_mcp_response_frame strictly obeys max_frame_bytes=28672
    huge_ctx = "Workspace instruction line.\n" * 3000
    ledger = ve._RobinToolLedger(
        "run_budget",
        _sample_tools(include_wait_agent=True),
        prompt_context=huge_ctx,
    )
    frame = ledger.build_list_mcp_response_frame(
        wire_call_id="w_budget", max_frame_bytes=28672
    )
    assert len(frame) <= 28672, f"list_mcp frame exceeded budget: {len(frame)}"

    # Minimal preset without wait_agent must NOT inject wait_agent guidance
    min_desc = ve._robin_build_dsh_mcp_description(local_tool_names=["bash"])
    assert "wait_agent" not in min_desc, (
        f"minimal preset without wait_agent must not mention wait_agent: {min_desc!r}"
    )


async def preservation_6_no_early_turn_exit_outside_step_threshold() -> None:
    forbidden_tokens = (
        "end this turn",
        "end the turn",
        "auto-wake",
        "automatically wake",
        "step budget",
    )
    blocking_dict = ve._robin_build_wait_agent_blocking_dict(
        orig_name="execute_mcp", mcp_server="veh", mcp_tool="read"
    )

    actor_to, _ = _make_actor(
        run_id="pr6_to",
        execution_state="RUNNING",
        attachment_state="STREAMING",
    )
    actor_to.loop = asyncio.get_running_loop()
    actor_to._relay_tool_wait_max_seconds = 0.05  # type: ignore[attr-defined]
    orig_resolve = ve._relay_resolve_target

    async def _fake_resolve(*_a: Any, **_kw: Any) -> tuple[Any, Any, str]:
        return actor_to.run, actor_to, "test"

    try:
        ve._relay_resolve_target = _fake_resolve  # type: ignore[assignment]
        http_status, _hdrs, body_bytes = await ve._relay_mcp_tools_call(
            "wait_agent",
            {"timeout_ms": 5000},
            1,
            http_id="http_pr6_1",
            connection_id="conn_pr6_1",
            abort_evt=asyncio.Event(),
        )
    finally:
        ve._relay_resolve_target = orig_resolve  # type: ignore[assignment]
    assert http_status == 200
    resp = json.loads(body_bytes.decode("utf-8"))
    content_text = str(
        ((resp.get("result") or {}).get("content") or [{}])[0].get("text") or ""
    )
    relay_timeout_err = str(json.loads(content_text).get("error") or "")

    actor_low, _ = _make_actor(run_id="pr6_low")
    low_step_notice, low_t1, low_t2 = ve._robin_evaluate_step_notice(
        actor_low.run,
        5,
        had_wait_agent=True,
        had_other_tool=True,
    )
    assert not low_t1 and not low_t2 and "wait_agent" in low_step_notice

    non_threshold_texts = {
        "_ROBIN_WAIT_AGENT_TOOL_DESC_SUFFIX": ve._ROBIN_WAIT_AGENT_TOOL_DESC_SUFFIX,
        "_ROBIN_WAIT_AGENT_RUNTIME_RULE": ve._ROBIN_WAIT_AGENT_RUNTIME_RULE,
        "VE_RELAY_MCP_INSTRUCTIONS": ve.VE_RELAY_MCP_INSTRUCTIONS,
        "_robin_build_wait_agent_blocking_dict.output": str(
            blocking_dict.get("output") or ""
        ),
        "_robin_build_wait_agent_blocking_dict.harness_notice": str(
            blocking_dict.get("harness_notice") or ""
        ),
        "relay_wait_agent_timeout_error": relay_timeout_err,
        "low_step_parallel_wait_agent_notice": low_step_notice,
    }
    for label, text in non_threshold_texts.items():
        low_text = text.lower()
        for token in forbidden_tokens:
            assert token not in low_text, (
                f"{label} must not contain {token!r}: {text!r}"
            )
        assert re.search(r"\bveh\b", text, re.IGNORECASE) is None, (
            f"{label} must not leak internal abbreviation VEH: {text!r}"
        )
        assert re.search(r"\b(?:do\s+not|avoid)\b", text, re.IGNORECASE) is None, (
            f"{label} must not use restrictive phrasing (do not / avoid): {text!r}"
        )

    # Positive check: Tier 1 threshold enables one-turn-only reset guidance without VEH or restrictions
    actor_t1, _ = _make_actor(run_id="pr6_t1")
    t1_notice, t1_hit, t2_hit = ve._robin_evaluate_step_notice(
        actor_t1.run,
        95,
        had_wait_agent=True,
        wait_agent_timed_out=True,
    )
    assert t1_hit and not t2_hit
    t1_low = t1_notice.lower()
    for required_phrase in (
        "for this turn only",
        "end this turn",
        "host runtime",
        "automatically wake",
        "step usage resets to 0",
    ):
        assert required_phrase in t1_low, (
            f"Tier 1 step notice missing {required_phrase!r}: {t1_notice!r}"
        )
    assert re.search(r"\bveh\b", t1_notice, re.IGNORECASE) is None, (
        f"Tier 1 step notice must not contain VEH: {t1_notice!r}"
    )
    assert re.search(r"\b(?:do\s+not|avoid)\b", t1_notice, re.IGNORECASE) is None, (
        f"Tier 1 step notice must not use restrictive phrasing: {t1_notice!r}"
    )

    # Tier 2 high-watermark warning must also never leak VEH or restrictive phrasing
    actor_t2, _ = _make_actor(run_id="pr6_t2")
    t2_notice, t2_t1_hit, t2_t2_hit = ve._robin_evaluate_step_notice(
        actor_t2.run,
        105,
        had_wait_agent=False,
    )
    assert not t2_t1_hit and t2_t2_hit
    assert re.search(r"\bveh\b", t2_notice, re.IGNORECASE) is None, (
        f"Tier 2 step warning must not contain VEH: {t2_notice!r}"
    )
    assert re.search(r"\b(?:do\s+not|avoid)\b", t2_notice, re.IGNORECASE) is None, (
        f"Tier 2 step warning must not use restrictive phrasing: {t2_notice!r}"
    )


# =============================================================================
# ROBIN_STEP_AND_WAIT_SUITE (env boundaries, Relay tail commit, compliance)
# =============================================================================


async def suite_1_env_config_boundaries_and_inversion() -> None:
    # Invalid / empty / negative values fall back safely; 0 disables Tier 1 / Tier 2
    with _with_env(
        {
            "GEMINI_ROBIN_STEP_LIMIT": "not_an_int",
            "GEMINI_ROBIN_STEP_WAIT_AGENT_WARN": "",
            "GEMINI_ROBIN_STEP_HIGH_WATERMARK_WARN": "abc",
            "GEMINI_ROBIN_STEP_WARN_INTERVAL": "-3",
        }
    ):
        cfg = ve._robin_step_config()
        assert cfg == (120, 95, 105, 5), f"unexpected fallback config: {cfg}"

    with _with_env(
        {
            "GEMINI_ROBIN_STEP_LIMIT": "0",
            "GEMINI_ROBIN_STEP_WAIT_AGENT_WARN": "0",
            "GEMINI_ROBIN_STEP_HIGH_WATERMARK_WARN": "0",
            "GEMINI_ROBIN_STEP_WARN_INTERVAL": "0",
        }
    ):
        cfg_zero = ve._robin_step_config()
        assert cfg_zero == (120, 0, 0, 5), f"unexpected zero config: {cfg_zero}"
        actor, _ = _make_actor(run_id="s1_zero")
        notice, t1, t2 = ve._robin_evaluate_step_notice(
            actor.run, 100, had_wait_agent=True, wait_agent_timed_out=True
        )
        assert notice == "" and not t1 and not t2

    # Threshold inversion (wait_warn > high_warn) + step > limit clamping + urgent tightening
    with _with_env(
        {
            "GEMINI_ROBIN_STEP_LIMIT": "100",
            "GEMINI_ROBIN_STEP_WAIT_AGENT_WARN": "95",
            "GEMINI_ROBIN_STEP_HIGH_WATERMARK_WARN": "20",
            "GEMINI_ROBIN_STEP_WARN_INTERVAL": "10",
        }
    ):
        actor_inv, _ = _make_actor(run_id="s1_inv")
        n20, t1_20, t2_20 = ve._robin_evaluate_step_notice(
            actor_inv.run, 20, had_wait_agent=True
        )
        assert not t1_20 and t2_20 and "20/100" in n20

        # Clamping when candidate_step > limit -> remaining=0 (no negative numbers)
        n105, t1_105, t2_105 = ve._robin_evaluate_step_notice(
            actor_inv.run, 105, had_wait_agent=True
        )
        assert t1_105 and t2_105 and "105/100" in n105 and "-5" not in n105

        # Urgent window (candidate_step >= limit - 10 = 90) tightens Tier 2 interval to min(10, 5) == 5
        actor_urg, _ = _make_actor(run_id="s1_urg")
        actor_urg.run.last_high_watermark_warn_step = 86
        n90, _, t2_90 = ve._robin_evaluate_step_notice(
            actor_urg.run, 90, had_wait_agent=False
        )
        assert not t2_90 and n90 == ""
        n91, _, t2_91 = ve._robin_evaluate_step_notice(
            actor_urg.run, 91, had_wait_agent=False
        )
        assert t2_91 and "91/100" in n91


async def suite_2_relay_tail_commit_mixed_send_failed_and_carrier() -> None:
    # 2A: Class-A split -> first tool delivered, second Relay tool aborts -> step commits +1 & flags reset
    actor_ab, _ = _make_actor(run_id="s2_ab")
    _, tc1 = _add_pending_ert_call(
        actor_ab,
        raw_name="client:view_file",
        args={"AbsolutePath": "/w/workspace/a.py"},
        wire_id="w_s2_1",
        delivered=True,
    )
    _, tc2, _ = _add_pending_relay_call(
        actor_ab,
        tool_name="wait_agent",
        args={},
        job_id="job_s2_2",
        delivered=False,
    )
    assert await actor_ab.submit_tool_results([_tool_msg(str(tc1["id"]), "ok")]) == "ok"
    assert actor_ab.run.robin_step_count == 0
    assert actor_ab.run.step_had_upstream_delivery is True
    await actor_ab._relay_abort_tool_call(str(tc2["id"]))
    assert actor_ab.run.robin_step_count == 1
    assert actor_ab.run.step_had_upstream_delivery is False
    assert actor_ab.run.step_had_wait_agent is False
    ve._relay_drop_waiter("job_s2_2")

    # 2B: Relay local immediate command_status (not found -> error) increments step when pending empty
    _, state_cs = await actor_ab._relay_dispatch_command_status(
        {"CommandId": "MISSING_BG"}, "job_s2_cs", {"relay_job_id": "job_s2_cs"}
    )
    assert state_cs == "error"
    assert actor_ab.run.robin_step_count == 2

    # 2C: Mixed Relay + ERT batch where ERT send_failed -> step not committed yet, Relay notice persisted,
    #     then ERT retry succeeds -> commits step exactly once without duplicate warn.
    actor_mix, sent_mix = _make_actor(run_id="s2_mix", ert_flush_succeeds=False)
    actor_mix.run.robin_step_count = 94
    _, tc_mw, fut_mw = _add_pending_relay_call(
        actor_mix,
        tool_name="wait_agent",
        args={},
        job_id="job_s2_mw",
        delivered=True,
    )
    _, tc_me = _add_pending_ert_call(
        actor_mix,
        raw_name="client:view_file",
        args={"AbsolutePath": "/w/workspace/m.py"},
        wire_id="w_s2_me",
        delivered=True,
    )
    st_fail = await actor_mix.submit_tool_results(
        [
            _tool_msg(str(tc_mw["id"]), '{"timedOut": true}'),
            _tool_msg(str(tc_me["id"]), "body"),
        ]
    )
    assert st_fail == "send_failed"
    assert actor_mix.run.robin_step_count == 94
    assert fut_mw.done()
    assert "95/120" in str(fut_mw.result()["result"].get("harness_notice") or "")
    assert actor_mix.run.last_wait_agent_warn_step == 95

    # Now allow ERT flush to succeed and retry the remaining ERT item
    async def _ok_flush() -> None:
        if actor_mix.decoder.pending_ert_outbound_frames:
            sent_mix.extend(actor_mix.decoder.pending_ert_outbound_frames)
            actor_mix.decoder.pending_ert_outbound_frames.clear()

    actor_mix.flush_pending_ert_outbound = _ok_flush  # type: ignore[method-assign]
    st_ok = await actor_mix.submit_tool_results([_tool_msg(str(tc_me["id"]), "body")])
    assert st_ok == "ok"
    assert actor_mix.run.robin_step_count == 95
    _, _, me_dict = _decode_ert_response_struct(sent_mix[-1])
    assert "harness_notice" not in me_dict, (
        f"ERT retry after Relay already delivered notice must not duplicate warn: {me_dict!r}"
    )

    # 2D: _relay_release_carrier tail commit when pending drains
    actor_rc, _ = _make_actor(run_id="s2_rc")
    actor_rc.run.step_had_upstream_delivery = True
    parent_inv = ve._RobinToolInvocation(
        invocation_id="inv_rc_parent",
        run_id=actor_rc.run.run_id,
        wire_call_id="",
        wire_call_id_present=True,
        public_tool_call_id="job_rc_parent",
        orig_call_name="bash",
        dsh_tool_name="bash",
        orig_args={},
        adapted_args={},
        source="relay",
        status="BACKGROUNDED",
        bg_command_id="CMD_RC",
        bg_job_id="bg_rc_1",
    )
    poll_inv = ve._RobinToolInvocation(
        invocation_id="inv_rc_poll",
        run_id=actor_rc.run.run_id,
        wire_call_id="",
        wire_call_id_present=True,
        public_tool_call_id="call_jobout_rc",
        orig_call_name="command_status",
        dsh_tool_name="job_output",
        orig_args={},
        adapted_args={},
        source="relay",
        status="DISPATCHED",
        bg_command_id="CMD_RC",
        bg_job_id="bg_rc_1",
        bg_parent_inv=parent_inv,
        relay_carrier_ctx={"relay_job_id": "job_rc_carrier"},
    )
    actor_rc.run.tool_ledger.invocations[parent_inv.invocation_id] = parent_inv
    actor_rc.run.tool_ledger.invocations[poll_inv.invocation_id] = poll_inv
    actor_rc.run.tool_ledger.by_public_id[poll_inv.public_tool_call_id] = poll_inv
    actor_rc.decoder._robin_ingest_dsh_tool_calls([poll_inv])
    await actor_rc._relay_release_carrier("job_rc_carrier", build_snapshot=False)
    assert actor_rc.run.robin_step_count == 1
    assert actor_rc.run.step_had_upstream_delivery is False

    # 2E: Pure absorbed_bg tail batch increments step without advancing warn watermark
    actor_bg, _ = _make_actor(run_id="s2_bg")
    actor_bg.run.robin_step_count = 104
    actor_bg.run.step_had_upstream_delivery = True
    actor_bg.decoder.pending_tool_calls = [
        {
            "index": 0,
            "id": "call_synth_absorb_1",
            "name": "read",
            "_source": "ert",
            "_delivery_state": "DELIVERED_TO_DSH",
            "_synth_absorb_only": True,
        }
    ]
    actor_bg.decoder.delivered_tool_call_ids.add("call_synth_absorb_1")
    st_bg = await actor_bg.submit_tool_results(
        [_tool_msg("call_synth_absorb_1", "absorbed")]
    )
    assert st_bg == "ok"
    assert actor_bg.run.robin_step_count == 105
    assert actor_bg.run.last_high_watermark_warn_step == 0


def _read_static_check_sources() -> tuple[str, str]:
    ve_src = Path(ve.__file__).resolve().read_text(encoding="utf-8")
    self_src = Path(__file__).resolve().read_text(encoding="utf-8")
    return ve_src, self_src


async def suite_3_agents_iron_rules_static_check() -> None:
    ve_src, self_src = _read_static_check_sources()
    for env_name in (
        "GEMINI_ROBIN_STEP_LIMIT",
        "GEMINI_ROBIN_STEP_WAIT_AGENT_WARN",
        "GEMINI_ROBIN_STEP_HIGH_WATERMARK_WARN",
        "GEMINI_ROBIN_STEP_WARN_INTERVAL",
    ):
        assert env_name in ve_src, f"missing env {env_name} in voice_edge.py"
    forbidden_prefix = "/" + "Users" + "/"
    assert forbidden_prefix not in self_src, (
        "test file must not contain real home paths"
    )


GROUPS: dict[str, list[tuple[str, Any]]] = {
    "bug_repro": [
        (
            "bug_repro_1_step_counting_and_concurrency",
            bug_repro_1_step_counting_and_concurrency,
        ),
        (
            "bug_repro_2_tier1_wait_agent_window_and_lossless_json",
            bug_repro_2_tier1_wait_agent_window_and_lossless_json,
        ),
        (
            "bug_repro_3_tier2_high_watermark_no_wait_agent",
            bug_repro_3_tier2_high_watermark_no_wait_agent,
        ),
        (
            "bug_repro_4_wait_agent_blocking_three_layers",
            bug_repro_4_wait_agent_blocking_three_layers,
        ),
    ],
    "preservation": [
        (
            "preservation_1_low_step_zero_notice_and_lossless_projection",
            preservation_1_low_step_zero_notice_and_lossless_projection,
        ),
        (
            "preservation_2_staged_parallel_wait_agent_not_blocked",
            preservation_2_staged_parallel_wait_agent_not_blocked,
        ),
        (
            "preservation_3_ert_replay_and_list_mcp_no_intercept",
            preservation_3_ert_replay_and_list_mcp_no_intercept,
        ),
        (
            "preservation_4_send_failed_rollback_and_rollover",
            preservation_4_send_failed_rollback_and_rollover,
        ),
        (
            "preservation_5_spliced_notice_signature_and_budget",
            preservation_5_spliced_notice_signature_and_budget,
        ),
        (
            "preservation_6_no_early_turn_exit_outside_step_threshold",
            preservation_6_no_early_turn_exit_outside_step_threshold,
        ),
    ],
    "suite": [
        (
            "suite_1_env_config_boundaries_and_inversion",
            suite_1_env_config_boundaries_and_inversion,
        ),
        (
            "suite_2_relay_tail_commit_mixed_send_failed_and_carrier",
            suite_2_relay_tail_commit_mixed_send_failed_and_carrier,
        ),
        (
            "suite_3_agents_iron_rules_static_check",
            suite_3_agents_iron_rules_static_check,
        ),
    ],
}


async def _run_mode(mode: str) -> int:
    selected_groups = (
        ["bug_repro", "preservation", "suite"] if mode == "all" else [mode]
    )
    failures: list[str] = []
    passed = 0
    for grp in selected_groups:
        for name, fn in GROUPS[grp]:
            try:
                await fn()
                print(f"PASS [{grp}] {name}")
                passed += 1
            except Exception as exc:
                print(f"FAIL [{grp}] {name}: {type(exc).__name__}: {exc}")
                failures.append(f"{grp}:{name}")
    print(f"SUMMARY mode={mode} passed={passed} failed={len(failures)}")
    return 1 if failures else 0


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--mode",
        choices=("bug_repro", "preservation", "suite", "all"),
        default="all",
    )
    args = parser.parse_args()
    return asyncio.run(_run_mode(args.mode))


if __name__ == "__main__":
    raise SystemExit(main())

"""Offline regression tests for dynamic `<system-reminder>` passthrough, rollback, and cross-turn isolation."""

from __future__ import annotations

import asyncio
from typing import Awaitable, cast

import aiohttp

import ve.gemini.common.models as _m_ve_gemini_common_models
import ve.gemini.common.store as _m_ve_gemini_common_store
import ve.gemini.robin.actor as _m_ve_gemini_robin_actor
import ve.gemini.robin.payload as _m_ve_gemini_robin_payload
import ve.gemini.robin.projectors as _m_ve_gemini_robin_projectors
import ve.gemini.robin.stream_decoder as _m_ve_gemini_robin_stream_decoder
import ve.gemini.robin.tool_ledger as _m_ve_gemini_robin_tool_ledger
from ve.core.paths import _ve_patch_global
from ve.gemini.robin.actor import (
    _RobinRunActor,
    _gemini_base_payload,
    _robin_extract_delta_tool_outputs,
)
from ve.testing.registry import selftest


class _dr_DummyHttpSession:
    def __init__(self) -> None:
        self.closed = False

    async def close(self) -> None:
        self.closed = True


class _dr_DummyEmptyIter:
    def __aiter__(self) -> _dr_DummyEmptyIter:
        return self

    async def __anext__(self) -> bytes:
        raise StopAsyncIteration


class _dr_DummyResp:
    def __init__(self) -> None:
        self.status = 200
        self.headers: dict[str, str] = {}
        self.keep_open = True
        self.content = self

    def iter_any(self) -> _dr_DummyEmptyIter:
        return _dr_DummyEmptyIter()

    def release(self) -> None:
        pass


def _dr_setattr(obj: object, name: str, value: object) -> None:
    setattr(obj, name, value)


def _dr_run_async_with_task_guard(
    coro: Awaitable[object],
    *,
    test_id: str = "run_async_with_task_guard",
    cancel_timeout: float = 0.5,
) -> object:
    """Run an awaitable on a fresh event loop and assert zero leaked asyncio tasks."""

    async def _runner() -> object:
        loop = asyncio.get_running_loop()
        current = asyncio.current_task(loop)
        baseline_tasks = {t for t in asyncio.all_tasks(loop) if not t.done()}
        body_exc: BaseException | None = None
        try:
            return await coro
        except BaseException as exc:
            body_exc = exc
            raise
        finally:
            leaked = [
                t
                for t in asyncio.all_tasks(loop)
                if not t.done() and t is not current and t not in baseline_tasks
            ]
            if leaked:
                names = ", ".join(t.get_name() for t in leaked)
                for t in leaked:
                    t.cancel()
                try:
                    await asyncio.wait_for(
                        asyncio.gather(*leaked, return_exceptions=True),
                        timeout=cancel_timeout,
                    )
                except asyncio.TimeoutError:
                    pass
                if body_exc is None:
                    raise AssertionError(
                        f"{test_id}: leaked {len(leaked)} pending asyncio task(s): {names}"
                    )

    return asyncio.run(_runner())


def _dr_make_submit_actor(run_id: str = "run_dyn_rem_1") -> _RobinRunActor:
    run = _m_ve_gemini_robin_projectors._RobinRunState(
        run_id=run_id,
        session_key=f"boot_{run_id}",
        client_session_id=f"boot_{run_id}",
        principal_id="p_dyn",
        execution_state="WAITING_TOOLS",
        attachment_state="TOOL_HANDOFF",
        conversation_id=f"c_{run_id}",
        request_id=f"r_{run_id}",
    )
    dec = _m_ve_gemini_robin_stream_decoder._RobinStreamDecoder(
        f"chatcmpl-{run_id}", 0, "gemini:gemini-4-neon", run=run
    )
    dec.conversation_id = run.conversation_id
    dec.request_id = run.request_id
    return _RobinRunActor(
        session_id=f"s_{run_id}",
        session_key=f"boot_{run_id}",
        boot_key=f"boot_{run_id}",
        full_key="",
        http_session=cast(aiohttp.ClientSession, _dr_DummyHttpSession()),
        response=_dr_DummyResp(),
        iterator=_dr_DummyEmptyIter(),
        decoder=dec,
        run=run,
        conversation_id=run.conversation_id,
        request_id=run.request_id,
        access_token="tok_dyn",
        has_robin_tools=True,
        mux_queue=asyncio.Queue(),
        _pq_recovery_backoff_base_seconds=0.0,
    )


# ---------------------------------------------------------------------------
# Oracle 1a [BUG_REPRO]
# ---------------------------------------------------------------------------
@selftest("gemini.robin", inline=True)
def test_dynamic_reminder_delivered_in_multi_step_tool_loop() -> None:
    """Multi-step tool loop delivers subagent-settled + dynamic <system-reminder> in order via Harness Notice."""
    settled_txt = '<subagent-settled name="worker-a">Worker A finished analysis.</subagent-settled>'
    dyn_rem = (
        "<system-reminder>\n"
        "Redline rule: do not touch order_manifest.json in this step.\n"
        "</system-reminder>"
    )
    pending: list[dict[str, object]] = [
        {
            "id": "call_read_1",
            "type": "function",
            "function": {"name": "read", "arguments": '{"file_path":"a.py"}'},
            "_robin_call_id": "rc_1",
            "_robin_call_name": "client:view_file",
        }
    ]
    messages: list[dict[str, object]] = [
        {"role": "user", "content": "Start working."},
        {
            "role": "assistant",
            "content": "",
            "tool_calls": [
                {
                    "id": "call_read_1",
                    "type": "function",
                    "function": {"name": "read", "arguments": '{"file_path":"a.py"}'},
                }
            ],
        },
        {
            "role": "tool",
            "tool_call_id": "call_read_1",
            "name": "read",
            "content": "file body ok",
        },
        {"role": "user", "content": settled_txt},
        {"role": "user", "content": dyn_rem},
    ]

    reconciled = _robin_extract_delta_tool_outputs(messages, pending_tool_calls=pending)
    assert len(reconciled) == 1
    notice = str(reconciled[0].get("_spliced_user_notice") or "")
    assert settled_txt in notice, f"missing subagent-settled in notice: {notice!r}"
    assert dyn_rem in notice, f"missing dynamic <system-reminder> in notice: {notice!r}"
    assert notice.index(settled_txt) < notice.index(dyn_rem)
    assert notice.count(settled_txt) == 1
    assert notice.count(dyn_rem) == 1

    projected = _m_ve_gemini_robin_payload._robin_project_tool_result_dict(
        reconciled[0]
    )
    proj_str = str(projected)
    assert "--- [Harness Notice] ---" in proj_str
    assert "Redline rule: do not touch order_manifest.json" in proj_str
    assert proj_str.count("Redline rule: do not touch order_manifest.json") == 1

    frames = _m_ve_gemini_robin_payload._robin_build_execute_remote_tools_result_frames(
        reconciled
    )
    assert len(frames) == 1
    frame_text = frames[0].decode("utf-8", "replace")
    assert "--- [Harness Notice] ---" in frame_text
    assert "Redline rule: do not touch order_manifest.json" in frame_text
    assert frame_text.count("Redline rule: do not touch order_manifest.json") == 1


# ---------------------------------------------------------------------------
# Oracle 1b [BUG_REPRO]
# ---------------------------------------------------------------------------
@selftest("gemini.robin", inline=True)
def test_dynamic_reminder_mixed_order_dedup_and_bare_runtime_immunity() -> None:
    """Preserves mixed order, deduplicates repeats, protects bare runtime & newline # AGENTS.md quotes."""
    dyn_before = "<system-reminder>Dyn-Before: check budget</system-reminder>"
    dyn_after = "<system-reminder>Dyn-After: verify diff</system-reminder>"
    dyn_quote_agents = (
        "<system-reminder>\n"
        "Please check the quoted heading below:\n"
        "# AGENTS.md\n"
        "Instructions from: reviewer note\n"
        "</system-reminder>"
    )
    dyn_after_bare_rt = (
        "<system-reminder>Dyn-After-Bare-Runtime: stay focused</system-reminder>"
    )
    bare_runtime_msg = (
        "Current VEH file policy: danger-full-access.\n"
        "Approval policy: auto\n\n"
        f"{dyn_after_bare_rt}"
    )

    messages: list[dict[str, object]] = [
        {"role": "assistant", "content": "", "tool_calls": [{"id": "tc1"}]},
        {"role": "tool", "tool_call_id": "tc1", "name": "bash", "content": "ok"},
        {"role": "user", "content": f"{dyn_before}\n\nNormal mid-turn note 1"},
        {"role": "user", "content": f"Normal mid-turn note 2\n\n{dyn_after}"},
        {"role": "user", "content": dyn_quote_agents},
        {"role": "user", "content": dyn_quote_agents},
        {"role": "user", "content": bare_runtime_msg},
    ]

    reconciled = _robin_extract_delta_tool_outputs(messages)
    assert len(reconciled) == 1
    notice = str(reconciled[0].get("_spliced_user_notice") or "")

    assert dyn_before in notice
    assert "Normal mid-turn note 1" in notice
    assert notice.index(dyn_before) < notice.index("Normal mid-turn note 1")

    assert "Normal mid-turn note 2" in notice
    assert dyn_after in notice
    assert notice.index("Normal mid-turn note 2") < notice.index(dyn_after)

    assert "Please check the quoted heading below:" in notice
    assert "# AGENTS.md" in notice
    assert notice.count("Please check the quoted heading below:") == 1

    assert dyn_after_bare_rt in notice
    assert "Current VEH file policy" not in notice
    assert "\x00VE_DYN_REM_" not in notice

    # Verify extracted context from bare_runtime_msg does not leak placeholder tokens either
    clean_rt, extracted_rt = _m_ve_gemini_common_store._dsh_split_user_text_and_context(
        bare_runtime_msg, preserve_dynamic_reminders=True
    )
    assert extracted_rt, "expected bare runtime context to be extracted"
    assert any("Current VEH file policy" in blk for blk in extracted_rt)
    assert "\x00VE_DYN_REM_" not in clean_rt
    for blk in extracted_rt:
        assert "\x00VE_DYN_REM_" not in blk


# ---------------------------------------------------------------------------
# Oracle 1c [BUG_REPRO]
# ---------------------------------------------------------------------------
@selftest("gemini.robin", inline=True)
def test_dynamic_reminder_background_and_ert_send_failed_partial_rollback() -> None:
    """ERT send_failed restores consumed pending notices accurately and rolls back bg_parent_inv without duplicating sent frames."""

    async def _run() -> None:
        # Part 1: Full batch send_failed restores both pre-existing and same-batch absorbed notices
        actor1 = _dr_make_submit_actor("run_dyn_rb_1")
        pre_notice = "<system-reminder>Pre-existing queued notice</system-reminder>"
        abs_notice = "<system-reminder>Same-batch absorbed notice</system-reminder>"
        actor1.run.pending_spliced_user_notices = [pre_notice]

        inv1 = _m_ve_gemini_robin_tool_ledger._RobinToolInvocation(
            invocation_id="inv_ert_1",
            run_id=actor1.run.run_id,
            wire_call_id="rc_ert_1",
            wire_call_id_present=True,
            public_tool_call_id="tc_ert_1",
            orig_call_name="client:view_file",
            dsh_tool_name="read",
            orig_args={},
            adapted_args={},
            source="ert",
            status="DISPATCHED",
        )
        inv_bg = _m_ve_gemini_robin_tool_ledger._RobinToolInvocation(
            invocation_id="inv_bg_1",
            run_id=actor1.run.run_id,
            wire_call_id="rc_bg_1",
            wire_call_id_present=True,
            public_tool_call_id="tc_bg_1",
            orig_call_name="client:run_command",
            dsh_tool_name="bash",
            orig_args={},
            adapted_args={},
            source="ert",
            status="BACKGROUNDED",
            bg_command_id="cmd_1",
            bg_job_id="job_1",
            result_str="initial output",
        )
        ledger1 = actor1.run.tool_ledger
        assert ledger1 is not None
        ledger1.invocations[inv1.invocation_id] = inv1
        ledger1.by_public_id[inv1.public_tool_call_id] = inv1
        ledger1.invocations[inv_bg.invocation_id] = inv_bg
        ledger1.by_public_id[inv_bg.public_tool_call_id] = inv_bg
        actor1.decoder.pending_tool_calls = [
            {
                "id": "tc_ert_1",
                "type": "function",
                "function": {"name": "read", "arguments": "{}"},
                "_robin_call_id": "rc_ert_1",
                "_robin_call_name": "client:view_file",
            },
            {
                "id": "tc_bg_1",
                "type": "function",
                "function": {"name": "bash", "arguments": "{}"},
                "_robin_call_id": "rc_bg_1",
                "_robin_call_name": "client:run_command",
            },
        ]
        actor1.pending_tool_calls = list(actor1.decoder.pending_tool_calls)
        actor1.ert_response = _dr_DummyResp()

        async def _fail_flush() -> None:
            # Leave frames unsent in pending_ert_outbound_frames
            return None

        _dr_setattr(actor1, "flush_pending_ert_outbound", _fail_flush)
        # Step 1a: background-absorbed batch queues abs_notice behind pre_notice
        messages1_bg: list[dict[str, object]] = [
            {
                "role": "assistant",
                "content": "",
                "tool_calls": [{"id": "tc_bg_1"}, {"id": "tc_ert_1"}],
            },
            {
                "role": "tool",
                "tool_call_id": "tc_bg_1",
                "name": "bash",
                "content": "[still running after 5s]\nThe command keeps running in the background.",
            },
            {"role": "user", "content": abs_notice},
        ]
        status1_bg = await actor1.submit_tool_results(messages1_bg)
        assert status1_bg == "ok", f"expected ok on bg absorb, got {status1_bg}"
        assert actor1.run.pending_spliced_user_notices == [pre_notice, abs_notice], (
            f"expected [pre_notice, abs_notice] after bg absorb, got {actor1.run.pending_spliced_user_notices!r}"
        )

        # Step 1b: ERT batch consumes both pre_notice and abs_notice, then send_failed restores both
        messages1_ert: list[dict[str, object]] = [
            {
                "role": "assistant",
                "content": "",
                "tool_calls": [{"id": "tc_ert_1"}],
            },
            {
                "role": "tool",
                "tool_call_id": "tc_ert_1",
                "name": "read",
                "content": "file content",
            },
        ]
        status1 = await actor1.submit_tool_results(messages1_ert)
        assert status1 == "send_failed", f"expected send_failed, got {status1}"
        assert pre_notice in actor1.run.pending_spliced_user_notices, (
            f"pre_notice lost on ERT send_failed rollback: {actor1.run.pending_spliced_user_notices!r}"
        )
        assert abs_notice in actor1.run.pending_spliced_user_notices, (
            f"abs_notice lost on ERT send_failed rollback: {actor1.run.pending_spliced_user_notices!r}"
        )

        # Part 2: Partial send success (Frame 0 sent, Frame 1 & Frame 2 unsent) + bg_parent_inv rollback
        # + step-level notice replacement of frame_records[idx][4]
        actor2 = _dr_make_submit_actor("run_dyn_rb_2")
        notice_a = "<system-reminder>Notice A for Frame 0</system-reminder>"
        notice_mid = "<system-reminder>Notice Mid for Frame 1</system-reminder>"
        notice_c = "<system-reminder>Notice C for Frame 2</system-reminder>"
        actor2.run.pending_spliced_user_notices = [notice_a]
        actor2.run.robin_step_count = 110

        inv_a = _m_ve_gemini_robin_tool_ledger._RobinToolInvocation(
            invocation_id="inv_a",
            run_id=actor2.run.run_id,
            wire_call_id="rc_a",
            wire_call_id_present=True,
            public_tool_call_id="tc_a",
            orig_call_name="client:view_file",
            dsh_tool_name="read",
            orig_args={},
            adapted_args={},
            source="ert",
            status="DISPATCHED",
        )
        inv_bg_mid = _m_ve_gemini_robin_tool_ledger._RobinToolInvocation(
            invocation_id="inv_bg_mid",
            run_id=actor2.run.run_id,
            wire_call_id="rc_bg_mid",
            wire_call_id_present=True,
            public_tool_call_id="tc_bg_mid",
            orig_call_name="client:run_command",
            dsh_tool_name="bash",
            orig_args={},
            adapted_args={},
            source="ert",
            status="BACKGROUNDED",
            bg_command_id="cmd_mid_2",
            bg_job_id="job_mid_2",
            result_str="mid running",
        )
        bg_parent = _m_ve_gemini_robin_tool_ledger._RobinToolInvocation(
            invocation_id="inv_bg_parent",
            run_id=actor2.run.run_id,
            wire_call_id="rc_bg_parent",
            wire_call_id_present=True,
            public_tool_call_id="tc_bg_parent",
            orig_call_name="client:run_command",
            dsh_tool_name="bash",
            orig_args={},
            adapted_args={},
            source="ert",
            status="BACKGROUNDED",
            bg_command_id="cmd_parent_2",
            result_str="prev_parent_out",
        )
        inv_b = _m_ve_gemini_robin_tool_ledger._RobinToolInvocation(
            invocation_id="inv_b",
            run_id=actor2.run.run_id,
            wire_call_id="rc_b",
            wire_call_id_present=True,
            public_tool_call_id="tc_b",
            orig_call_name="client:command_status",
            dsh_tool_name="bash",
            orig_args={},
            adapted_args={},
            source="ert",
            status="DISPATCHED",
            bg_parent_inv=bg_parent,
            carrier_call_id="rc_carrier_b",
            carrier_call_name="client:command_status",
        )
        inv_bg_mid2 = _m_ve_gemini_robin_tool_ledger._RobinToolInvocation(
            invocation_id="inv_bg_mid2",
            run_id=actor2.run.run_id,
            wire_call_id="rc_bg_mid2",
            wire_call_id_present=True,
            public_tool_call_id="tc_bg_mid2",
            orig_call_name="client:run_command",
            dsh_tool_name="bash",
            orig_args={},
            adapted_args={},
            source="ert",
            status="BACKGROUNDED",
            bg_command_id="cmd_mid2_2",
            bg_job_id="job_mid2_2",
            result_str="mid2 running",
        )
        inv_c = _m_ve_gemini_robin_tool_ledger._RobinToolInvocation(
            invocation_id="inv_c",
            run_id=actor2.run.run_id,
            wire_call_id="rc_c",
            wire_call_id_present=True,
            public_tool_call_id="tc_c",
            orig_call_name="client:view_file",
            dsh_tool_name="read",
            orig_args={},
            adapted_args={},
            source="ert",
            status="DISPATCHED",
        )
        ledger2 = actor2.run.tool_ledger
        assert ledger2 is not None
        for _inv in (inv_a, inv_bg_mid, bg_parent, inv_b, inv_bg_mid2, inv_c):
            ledger2.invocations[_inv.invocation_id] = _inv
            ledger2.by_public_id[_inv.public_tool_call_id] = _inv
        actor2.decoder.pending_tool_calls = [
            {
                "id": "tc_a",
                "type": "function",
                "function": {"name": "read", "arguments": "{}"},
                "_robin_call_id": "rc_a",
                "_robin_call_name": "client:view_file",
            },
            {
                "id": "tc_bg_mid",
                "type": "function",
                "function": {"name": "bash", "arguments": "{}"},
                "_robin_call_id": "rc_bg_mid",
                "_robin_call_name": "client:run_command",
            },
            {
                "id": "tc_b",
                "type": "function",
                "function": {"name": "bash", "arguments": "{}"},
                "_robin_call_id": "rc_b",
                "_robin_call_name": "client:command_status",
            },
            {
                "id": "tc_bg_mid2",
                "type": "function",
                "function": {"name": "bash", "arguments": "{}"},
                "_robin_call_id": "rc_bg_mid2",
                "_robin_call_name": "client:run_command",
            },
            {
                "id": "tc_c",
                "type": "function",
                "function": {"name": "read", "arguments": "{}"},
                "_robin_call_id": "rc_c",
                "_robin_call_name": "client:view_file",
            },
        ]
        actor2.pending_tool_calls = list(actor2.decoder.pending_tool_calls)
        actor2.ert_response = _dr_DummyResp()

        popped_first = False

        async def _partial_flush() -> None:
            nonlocal popped_first
            if (
                not popped_first
                and len(actor2.decoder.pending_ert_outbound_frames) >= 3
            ):
                actor2.decoder.pending_ert_outbound_frames.pop(0)
                popped_first = True

        _dr_setattr(actor2, "flush_pending_ert_outbound", _partial_flush)
        outputs2: list[dict[str, object]] = [
            {
                "tool_call_id": "tc_a",
                "id": "tc_a",
                "name": "read",
                "output": "res a",
                "_robin_call_id": "rc_a",
                "_robin_call_name": "client:view_file",
            },
            {
                "tool_call_id": "tc_bg_mid",
                "id": "tc_bg_mid",
                "name": "bash",
                "output": "[still running after 5s]\nThe command keeps running in the background.",
                "_robin_call_id": "rc_bg_mid",
                "_robin_call_name": "client:run_command",
                "_spliced_user_notice": notice_mid,
            },
            {
                "tool_call_id": "tc_b",
                "id": "tc_b",
                "name": "bash",
                "output": "done b",
                "_robin_call_id": "rc_b",
                "_robin_call_name": "client:command_status",
            },
            {
                "tool_call_id": "tc_bg_mid2",
                "id": "tc_bg_mid2",
                "name": "bash",
                "output": "[still running after 5s]\nThe command keeps running in the background.",
                "_robin_call_id": "rc_bg_mid2",
                "_robin_call_name": "client:run_command",
                "_spliced_user_notice": notice_c,
            },
            {
                "tool_call_id": "tc_c",
                "id": "tc_c",
                "name": "read",
                "output": "res c",
                "_robin_call_id": "rc_c",
                "_robin_call_name": "client:view_file",
            },
        ]

        def _fake_extract(
            _msgs: object, pending_tool_calls: object = None
        ) -> list[dict[str, object]]:
            _ = (_msgs, pending_tool_calls)
            return list(outputs2)

        orig_extract = _m_ve_gemini_robin_actor._robin_extract_delta_tool_outputs
        _ve_patch_global("_robin_extract_delta_tool_outputs", _fake_extract)
        try:
            rec2 = actor2._robin_reconcile_dsh_tool_outputs([])
        finally:
            _ve_patch_global("_robin_extract_delta_tool_outputs", orig_extract)
        assert rec2.notice_attached_channel == "ert", (
            "expected step-level notice to patch Frame 2 in frame_records"
        )
        assert rec2.consumed_spliced_notices_by_frame_idx.get(0) == [notice_a]
        assert rec2.consumed_spliced_notices_by_frame_idx.get(1) == [notice_mid]
        assert rec2.consumed_spliced_notices_by_frame_idx.get(2) == [notice_c]
        status2 = await actor2._finalize_ert_tool_submit(rec2)
        assert status2 == "send_failed"
        assert notice_a not in actor2.run.pending_spliced_user_notices, (
            "sent Frame 0 notice must not be restored on partial rollback"
        )
        assert notice_mid in actor2.run.pending_spliced_user_notices, (
            f"unsent Frame 1 notice_mid lost on partial rollback: {actor2.run.pending_spliced_user_notices!r}"
        )
        assert notice_c in actor2.run.pending_spliced_user_notices, (
            f"unsent step-patched Frame 2 notice_c lost on partial rollback: {actor2.run.pending_spliced_user_notices!r}"
        )
        assert bg_parent.result_str == "prev_parent_out", (
            f"bg_parent_inv.result_str not rolled back: {bg_parent.result_str!r}"
        )

        # Part 3: Relay Path A (execute_mcp reprojection preserves harness_notice & single output) & Path B
        def _run_reconcile_with_outputs(
            target_actor: _m_ve_gemini_robin_actor._RobinRunActor,
            batch_outputs: list[dict[str, object]],
        ) -> _m_ve_gemini_robin_tool_ledger._RobinToolOutputReconcile:
            def _fake_ext(
                _msgs: object, pending_tool_calls: object = None
            ) -> list[dict[str, object]]:
                _ = (_msgs, pending_tool_calls)
                return [dict(o) for o in batch_outputs]

            orig_ext = _m_ve_gemini_robin_actor._robin_extract_delta_tool_outputs
            _ve_patch_global("_robin_extract_delta_tool_outputs", _fake_ext)
            try:
                return target_actor._robin_reconcile_dsh_tool_outputs([])
            finally:
                _ve_patch_global("_robin_extract_delta_tool_outputs", orig_ext)

        actor4 = _dr_make_submit_actor("run_dyn_relay_4")
        actor4.run.detected_model_downgrade = True
        actor4.run.model_downgrade_notice = "Relay downgrade notice."
        actor4.run.model_downgrade_notice_delivered = False
        ledger4 = actor4.run.tool_ledger
        assert ledger4 is not None

        inv_rel_read = _m_ve_gemini_robin_tool_ledger._RobinToolInvocation(
            invocation_id="inv_rel_read",
            run_id=actor4.run.run_id,
            wire_call_id="rc_rel_read",
            wire_call_id_present=True,
            public_tool_call_id="tc_rel_read",
            orig_call_name="client:execute_mcp",
            dsh_tool_name="read",
            orig_args={},
            adapted_args={},
            source="relay",
            status="DISPATCHED",
        )
        ledger4.invocations[inv_rel_read.invocation_id] = inv_rel_read
        ledger4.by_public_id[inv_rel_read.public_tool_call_id] = inv_rel_read
        actor4.run.robin_step_count = 999
        rec_rel_a = _run_reconcile_with_outputs(
            actor4,
            [
                {
                    "tool_call_id": "tc_rel_read",
                    "id": "tc_rel_read",
                    "name": "read",
                    "output": "relay file content",
                    "_orig_call_name": "client:execute_mcp",
                    "_mcp_tool": "read",
                    "_spliced_user_notice": "Existing relay notice",
                }
            ],
        )
        assert rec_rel_a.downgrade_notice_channel == "relay"
        assert len(rec_rel_a.relay_deliveries) == 1
        rel_a_dict = rec_rel_a.relay_deliveries[0].result_dict
        assert "harness_user_notice" not in rel_a_dict
        assert (
            str(rel_a_dict.get("output") or "").count("--- [Harness Notice] ---") == 1
        )
        assert "Existing relay notice" in str(rel_a_dict.get("output") or "")
        assert "Relay downgrade notice." in str(rel_a_dict.get("output") or "")
        assert str(rel_a_dict.get("harness_notice") or "").strip(), (
            "step governance harness_notice must survive Relay Path A reprojection"
        )

        # Relay Path B (end-to-end via _robin_reconcile_dsh_tool_outputs):
        # B1: carrier/bg-only delivery without prior harness_user_notice
        inv_rel_bg1 = _m_ve_gemini_robin_tool_ledger._RobinToolInvocation(
            invocation_id="inv_rel_bg1",
            run_id=actor4.run.run_id,
            wire_call_id="rc_rel_bg1",
            wire_call_id_present=True,
            public_tool_call_id="tc_rel_bg1",
            orig_call_name="client:run_command",
            dsh_tool_name="bash",
            orig_args={},
            adapted_args={},
            source="relay",
            status="BACKGROUNDED",
            bg_command_id="cmd_rel_bg1",
            bg_job_id="job_rel_bg1",
            carrier_call_name="client:command_status",
            carrier_call_id="rc_car_bg1",
        )
        ledger4.invocations[inv_rel_bg1.invocation_id] = inv_rel_bg1
        ledger4.by_public_id[inv_rel_bg1.public_tool_call_id] = inv_rel_bg1
        rec_rel_b1 = _run_reconcile_with_outputs(
            actor4,
            [
                {
                    "tool_call_id": "tc_rel_bg1",
                    "id": "tc_rel_bg1",
                    "name": "bash",
                    "output": "[still running after 5s]\nThe command keeps running in the background.",
                    "_orig_call_name": "client:run_command",
                }
            ],
        )
        assert rec_rel_b1.downgrade_notice_channel == "relay"
        assert len(rec_rel_b1.relay_deliveries) == 1
        assert (
            str(
                rec_rel_b1.relay_deliveries[0].result_dict.get("harness_user_notice")
                or ""
            )
            == "--- [Harness Notice] ---\nRelay downgrade notice."
        )

        # B2: carrier/bg-only delivery with pre-existing harness_user_notice merges with \n\n
        inv_rel_bg2 = _m_ve_gemini_robin_tool_ledger._RobinToolInvocation(
            invocation_id="inv_rel_bg2",
            run_id=actor4.run.run_id,
            wire_call_id="rc_rel_bg2",
            wire_call_id_present=True,
            public_tool_call_id="tc_rel_bg2",
            orig_call_name="client:run_command",
            dsh_tool_name="bash",
            orig_args={},
            adapted_args={},
            source="relay",
            status="BACKGROUNDED",
            bg_command_id="cmd_rel_bg2",
            bg_job_id="job_rel_bg2",
            carrier_call_name="client:command_status",
            carrier_call_id="rc_car_bg2",
        )
        ledger4.invocations[inv_rel_bg2.invocation_id] = inv_rel_bg2
        ledger4.by_public_id[inv_rel_bg2.public_tool_call_id] = inv_rel_bg2
        orig_build_cs = ledger4._build_command_status_result_dict

        def _build_cs_with_existing_hn(
            inv_arg: _m_ve_gemini_robin_tool_ledger._RobinToolInvocation,
            *,
            call_name: str = "command_status",
            mcp_tool_name: str = "",
            max_output_chars: int = 0,
            extra_message: str = "",
            done: bool = True,
        ) -> dict[str, object]:
            res_d: dict[str, object] = dict(
                orig_build_cs(
                    inv_arg,
                    call_name=call_name,
                    mcp_tool_name=mcp_tool_name,
                    max_output_chars=max_output_chars,
                    extra_message=extra_message,
                    done=done,
                )
            )
            res_d["harness_user_notice"] = (
                "--- [Harness Notice] ---\nPrior carrier notice"
            )
            return res_d

        _dr_setattr(
            ledger4, "_build_command_status_result_dict", _build_cs_with_existing_hn
        )
        try:
            rec_rel_b2 = _run_reconcile_with_outputs(
                actor4,
                [
                    {
                        "tool_call_id": "tc_rel_bg2",
                        "id": "tc_rel_bg2",
                        "name": "bash",
                        "output": "[still running after 5s]\nThe command keeps running in the background.",
                        "_orig_call_name": "client:run_command",
                    }
                ],
            )
        finally:
            _dr_setattr(ledger4, "_build_command_status_result_dict", orig_build_cs)
        assert rec_rel_b2.downgrade_notice_channel == "relay"
        assert len(rec_rel_b2.relay_deliveries) == 1
        assert (
            str(
                rec_rel_b2.relay_deliveries[0].result_dict.get("harness_user_notice")
                or ""
            )
            == "--- [Harness Notice] ---\nPrior carrier notice\n\nRelay downgrade notice."
        )

        # B3: Non-shell execute_mcp Relay Path B fallback (zero monkeypatch)
        inv_rel_b3 = _m_ve_gemini_robin_tool_ledger._RobinToolInvocation(
            invocation_id="inv_rel_b3",
            run_id=actor4.run.run_id,
            wire_call_id="rc_rel_b3",
            wire_call_id_present=True,
            public_tool_call_id="tc_rel_b3",
            orig_call_name="client:execute_mcp",
            dsh_tool_name="read",
            orig_args={},
            adapted_args={},
            source="relay",
            status="REPORTED",
        )
        b3_err_msg = (
            "Tool call result missing from client continuation; "
            "aborted without replay to prevent duplicate execution."
        )
        rec_rel_b3 = _m_ve_gemini_robin_tool_ledger._RobinToolOutputReconcile(
            status="ok",
            relay_deliveries=[
                _m_ve_gemini_robin_tool_ledger._RobinRelayDelivery(
                    inv=inv_rel_b3,
                    result_dict={"status": "error", "error": b3_err_msg},
                    is_error=True,
                )
            ],
        )
        actor4._finalize_batch_delivery_reconcile(
            _RobinRunActor._ReconcileDshState(
                rec=rec_rel_b3,
                pending=[],
                ledger=ledger4,
            )
        )
        assert rec_rel_b3.downgrade_notice_channel == "relay"
        assert len(rec_rel_b3.relay_deliveries) == 1
        b3_dict = rec_rel_b3.relay_deliveries[0].result_dict
        assert "harness_user_notice" not in b3_dict
        assert (
            b3_dict.get("output") == "--- [Harness Notice] ---\nRelay downgrade notice."
        )
        assert b3_dict.get("error") == b3_err_msg

        # B4: Relay Path B shell normalization for custom_mcp__*:bash and VEH:BASH
        for b4_idx, b4_tool in enumerate(("custom_mcp__abc:bash", "VEH:BASH")):
            inv_b4 = _m_ve_gemini_robin_tool_ledger._RobinToolInvocation(
                invocation_id=f"inv_b4_{b4_idx}",
                run_id=actor4.run.run_id,
                wire_call_id=f"rc_b4_{b4_idx}",
                wire_call_id_present=True,
                public_tool_call_id=f"tc_b4_{b4_idx}",
                orig_call_name="client:execute_mcp",
                dsh_tool_name=b4_tool,
                orig_args={},
                adapted_args={},
                source="relay",
                status="REPORTED",
            )
            rec_b4 = _m_ve_gemini_robin_tool_ledger._RobinToolOutputReconcile(
                status="ok",
                relay_deliveries=[
                    _m_ve_gemini_robin_tool_ledger._RobinRelayDelivery(
                        inv=inv_b4,
                        result_dict={"output": "Shell result."},
                        is_error=False,
                    )
                ],
            )
            actor4._finalize_batch_delivery_reconcile(
                _RobinRunActor._ReconcileDshState(
                    rec=rec_b4,
                    pending=[],
                    ledger=ledger4,
                )
            )
            assert rec_b4.downgrade_notice_channel == "relay"
            assert len(rec_b4.relay_deliveries) == 1
            b4_dict = rec_b4.relay_deliveries[0].result_dict
            assert (
                b4_dict.get("harness_user_notice")
                == "--- [Harness Notice] ---\nRelay downgrade notice."
            )
            assert "--- [Harness Notice] ---" not in str(b4_dict.get("output") or "")

        # B5: Relay Path B non-shell fallback merges pre-existing harness_user_notice losslessly
        inv_b5 = _m_ve_gemini_robin_tool_ledger._RobinToolInvocation(
            invocation_id="inv_b5",
            run_id=actor4.run.run_id,
            wire_call_id="rc_b5",
            wire_call_id_present=True,
            public_tool_call_id="tc_b5",
            orig_call_name="client:execute_mcp",
            dsh_tool_name="read",
            orig_args={},
            adapted_args={},
            source="relay",
            status="REPORTED",
        )
        rec_b5 = _m_ve_gemini_robin_tool_ledger._RobinToolOutputReconcile(
            status="ok",
            relay_deliveries=[
                _m_ve_gemini_robin_tool_ledger._RobinRelayDelivery(
                    inv=inv_b5,
                    result_dict={
                        "output": "Tool body.",
                        "harness_user_notice": (
                            "--- [Harness Notice] ---\nExisting user notice."
                        ),
                    },
                    is_error=False,
                )
            ],
        )
        actor4._finalize_batch_delivery_reconcile(
            _RobinRunActor._ReconcileDshState(
                rec=rec_b5,
                pending=[],
                ledger=ledger4,
            )
        )
        assert rec_b5.downgrade_notice_channel == "relay"
        b5_dict = rec_b5.relay_deliveries[0].result_dict
        assert "harness_user_notice" not in b5_dict
        b5_out = str(b5_dict.get("output") or "")
        assert b5_out.count("--- [Harness Notice] ---") == 1
        assert "Existing user notice.\n\nRelay downgrade notice." in b5_out

        # B6: Relay Path B non-shell fallback preserves notice header even when tool output literally contains the marker
        inv_b6 = _m_ve_gemini_robin_tool_ledger._RobinToolInvocation(
            invocation_id="inv_b6",
            run_id=actor4.run.run_id,
            wire_call_id="rc_b6",
            wire_call_id_present=True,
            public_tool_call_id="tc_b6",
            orig_call_name="client:execute_mcp",
            dsh_tool_name="read",
            orig_args={},
            adapted_args={},
            source="relay",
            status="REPORTED",
        )
        rec_b6 = _m_ve_gemini_robin_tool_ledger._RobinToolOutputReconcile(
            status="ok",
            relay_deliveries=[
                _m_ve_gemini_robin_tool_ledger._RobinRelayDelivery(
                    inv=inv_b6,
                    result_dict={
                        "output": "Literal doc line: --- [Harness Notice] --- in source file."
                    },
                    is_error=False,
                )
            ],
        )
        actor4._finalize_batch_delivery_reconcile(
            _RobinRunActor._ReconcileDshState(
                rec=rec_b6,
                pending=[],
                ledger=ledger4,
            )
        )
        assert rec_b6.downgrade_notice_channel == "relay"
        b6_dict = rec_b6.relay_deliveries[0].result_dict
        assert "harness_user_notice" not in b6_dict
        b6_out = str(b6_dict.get("output") or "")
        assert b6_out.endswith("\n\n--- [Harness Notice] ---\nRelay downgrade notice.")
        assert b6_out.count("--- [Harness Notice] ---") == 2

        # Part 5: Post-tool pure dynamic <system-reminder> turn-boundary & aborted-tool regression checks
        msgs_p11: list[dict[str, object]] = [
            {"role": "user", "content": "Turn 1 prompt"},
            {
                "role": "assistant",
                "content": "",
                "tool_calls": [
                    {
                        "id": "tc_p11_1",
                        "type": "function",
                        "function": {"name": "bash", "arguments": "{}"},
                    }
                ],
            },
            {
                "role": "tool",
                "tool_call_id": "tc_p11_1",
                "name": "bash",
                "content": "ok",
            },
            {
                "role": "user",
                "content": (
                    "<system-reminder>Time sampled while preparing turn 2, step 1: 2026-01-01T00:00:00Z</system-reminder>\n\n"
                    "<system-reminder>[VE Subagent Progress]\nNew turn pure reminder.\n</system-reminder>"
                ),
            },
        ]
        tv_p11 = _m_ve_gemini_robin_payload._gemini_parse_transcript(msgs_p11)
        assert tv_p11.is_tool_continuation is False
        assert tv_p11.effective_last_role == "user"
        assert any("New turn pure reminder." in t for t in tv_p11.tail_human_user_texts)

        msgs_p12: list[dict[str, object]] = [
            {"role": "user", "content": "Turn 1 prompt"},
            {
                "role": "assistant",
                "content": "",
                "tool_calls": [
                    {
                        "id": "tc_p12_1",
                        "type": "function",
                        "function": {"name": "bash", "arguments": "{}"},
                    }
                ],
            },
            {
                "role": "tool",
                "tool_call_id": "tc_p12_1",
                "name": "bash",
                "content": "Error: Tool call aborted.",
            },
            {
                "role": "user",
                "content": "<system-reminder>[VE Subagent Progress]\nPost-abort reminder.\n</system-reminder>",
            },
        ]
        tv_p12 = _m_ve_gemini_robin_payload._gemini_parse_transcript(msgs_p12)
        assert tv_p12.is_tool_continuation is False
        assert tv_p12.effective_last_role == "user"
        assert any("Post-abort reminder." in t for t in tv_p12.tail_human_user_texts)
        human_idx_p12 = _m_ve_gemini_robin_payload._robin_effective_human_user_indices(
            msgs_p12
        )
        assert 3 in human_idx_p12, f"expected index 3 in {human_idx_p12!r}"
        actor4.run.initial_messages = list(msgs_p12[:3])
        steer_txt_p12, _ = (
            _m_ve_gemini_robin_payload._robin_extract_concurrent_steer_delta(
                msgs_p12, tv_p12, actor4.run
            )
        )
        assert "Post-abort reminder." in steer_txt_p12

    _dr_run_async_with_task_guard(
        _run(),
        test_id="test_dynamic_reminder_background_and_ert_send_failed_partial_rollback",
    )


# ---------------------------------------------------------------------------
# Oracle 3 [BUG_REPRO]
# ---------------------------------------------------------------------------
@selftest("gemini.robin", inline=True)
def test_dynamic_reminder_no_cross_turn_workspace_instructions_accumulation() -> None:
    """Turn 2 <workspace_instructions> excludes Turn 1 tool-hop dynamic reminders while preserving static blocks."""
    static_agents = (
        "<system-reminder>\n"
        "Instructions from: /repo/AGENTS.md\n"
        "Always keep order_manifest.json untouched.\n"
        "</system-reminder>"
    )
    static_skills = (
        "<system-reminder>\n"
        "A skill is a reusable set of task-specific instructions.\n"
        "<available_skills>\n- `dsh-doc`: VEH docs\n</available_skills>\n"
        "</system-reminder>"
    )
    turn1_rt = (
        "<system-reminder>\n"
        "The following information describes your current session:\n"
        "Current VEH file policy: danger-full-access.\n"
        "</system-reminder>"
    )
    turn1_dyn_redline = (
        "<system-reminder>\n"
        "Turn-1 ephemeral tool-hop redline: do not repeat me in Turn 2.\n"
        "</system-reminder>"
    )
    turn2_rt = (
        "<system-reminder>\n"
        "The following information describes your current session:\n"
        "Current VEH file policy: danger-full-access.\n"
        "Time sampled while preparing turn 2, step 1: 2026-01-01T12:00:00Z\n"
        "</system-reminder>"
    )

    messages: list[dict[str, object]] = [
        {
            "role": "user",
            "content": f"{static_agents}\n\n{static_skills}\n\n{turn1_rt}\n\nTurn 1 task",
        },
        {
            "role": "assistant",
            "content": "",
            "tool_calls": [
                {
                    "id": "call_t1",
                    "type": "function",
                    "function": {"name": "read", "arguments": '{"file_path":"x.py"}'},
                }
            ],
        },
        {"role": "tool", "tool_call_id": "call_t1", "name": "read", "content": "ok"},
        {
            "role": "user",
            "content": (
                '<subagent-settled name="w1">done</subagent-settled>\n\n'
                f"{turn1_dyn_redline}"
            ),
        },
        {"role": "assistant", "content": "Turn 1 complete."},
        {"role": "user", "content": f"{turn2_rt}\n\nTurn 2 task"},
    ]

    # Direct call without mid_turn_user_indices (exercises has_mid_turn_indices protection)
    prompt_ctx = _m_ve_gemini_common_store._robin_extract_dsh_prompt_context(messages)
    assert "Turn-1 ephemeral tool-hop redline" not in prompt_ctx, (
        f"dynamic reminder leaked into next turn prompt_ctx: {prompt_ctx!r}"
    )
    assert "Always keep order_manifest.json untouched." in prompt_ctx
    assert "<available_skills>" in prompt_ctx
    assert "Current VEH file policy: danger-full-access." in prompt_ctx

    spec = _m_ve_gemini_common_models.GeminiModelSpec(
        public_id="gemini:gemini-4-neon",
        model_slug="gemini-4-neon",
        upstream_id="gemini-4-neon",
    )
    payload = _gemini_base_payload(spec, {"model": spec.public_id}, messages)
    robin_prompt_ctx = str(payload.get("_ve_robin_prompt_context") or "")
    assert "Turn-1 ephemeral tool-hop redline" not in robin_prompt_ctx
    assert "Always keep order_manifest.json untouched." in robin_prompt_ctx
    assert "<available_skills>" in robin_prompt_ctx

    mcp_desc = _m_ve_gemini_robin_tool_ledger._robin_build_dsh_mcp_description(
        robin_prompt_ctx
    )
    assert "Turn-1 ephemeral tool-hop redline" not in mcp_desc
    assert "Always keep order_manifest.json untouched." in mcp_desc


# ---------------------------------------------------------------------------
# Oracle 2 [PRESERVATION]
# ---------------------------------------------------------------------------
@selftest("gemini.robin", inline=True)
def test_static_runtime_time_blocks_filtered_and_aborted_tool_guard() -> None:
    """Static/runtime/time/sandbox blocks never leak; turn boundary and aborted tool guards block dynamic reminders."""
    static_blocks_msg = (
        "<system-reminder>\n"
        "The following information describes your current session:\n"
        "Current sandbox mode: danger-full-access\n"
        "Current VEH file policy: danger-full-access.\n"
        "</system-reminder>\n\n"
        "<system-reminder>\n"
        "Time sampled while preparing turn 1, step 2: 2026-01-01T12:01:00Z\n"
        "</system-reminder>\n\n"
        "<system-reminder>\n"
        "Instructions from: /repo/AGENTS.md\n"
        "Static policy line\n"
        "</system-reminder>\n\n"
        "<system-reminder>\n"
        "A skill is a reusable set of task-specific instructions.\n"
        "<available_skills>\n- `office`: Office files\n</available_skills>\n"
        "</system-reminder>"
    )
    messages_static: list[dict[str, object]] = [
        {"role": "assistant", "content": "", "tool_calls": [{"id": "tc_s1"}]},
        {"role": "tool", "tool_call_id": "tc_s1", "name": "read", "content": "ok"},
        {"role": "user", "content": static_blocks_msg},
    ]
    rec_static = _robin_extract_delta_tool_outputs(messages_static)
    assert len(rec_static) == 1
    assert not rec_static[0].get("_spliced_user_notice"), (
        f"static/runtime/sandbox blocks leaked: {rec_static[0].get('_spliced_user_notice')!r}"
    )

    # Aborted/crashed tool guard with mixed job notice + dynamic <system-reminder>
    dyn_block = (
        "<system-reminder>Secret dynamic hint must not leak on abort</system-reminder>"
    )
    job_notice = (
        "Background job job_123 finished [status: completed]. "
        "Read its output with job_output."
    )
    messages_aborted: list[dict[str, object]] = [
        {"role": "assistant", "content": "", "tool_calls": [{"id": "tc_ab1"}]},
        {
            "role": "tool",
            "tool_call_id": "tc_ab1",
            "name": "bash",
            "content": "The user cancelled this tool call.",
        },
        {"role": "user", "content": f"{job_notice}\n\n{dyn_block}"},
    ]
    rec_aborted = _robin_extract_delta_tool_outputs(messages_aborted)
    assert len(rec_aborted) == 1
    aborted_notice = str(rec_aborted[0].get("_spliced_user_notice") or "")
    assert job_notice in aborted_notice
    assert "Secret dynamic hint must not leak on abort" not in aborted_notice

    # Turn-boundary guard blocks dynamic <system-reminder>
    messages_boundary: list[dict[str, object]] = [
        {"role": "assistant", "content": "", "tool_calls": [{"id": "tc_tb1"}]},
        {"role": "tool", "tool_call_id": "tc_tb1", "name": "read", "content": "ok"},
        {
            "role": "user",
            "content": (
                "<system-reminder>Time sampled while preparing turn 2, step 1: 2026-01-01T12:05:00Z</system-reminder>\n\n"
                "<system-reminder>Boundary dynamic hint must not splice</system-reminder>\n\n"
                "New human turn text"
            ),
        },
    ]
    rec_boundary = _robin_extract_delta_tool_outputs(messages_boundary)
    assert len(rec_boundary) == 1
    assert not rec_boundary[0].get("_spliced_user_notice")

    # Continuation classification remains IN_FLIGHT_TOOL_CONTINUATION for pure dynamic reminder after tool
    messages_cont: list[dict[str, object]] = [
        {"role": "user", "content": "Run tool"},
        {
            "role": "assistant",
            "content": "",
            "tool_calls": [
                {
                    "id": "tc_c1",
                    "type": "function",
                    "function": {"name": "read", "arguments": "{}"},
                }
            ],
        },
        {"role": "tool", "tool_call_id": "tc_c1", "name": "read", "content": "ok"},
        {
            "role": "user",
            "content": "<system-reminder>Step reminder only</system-reminder>",
        },
    ]
    transcript = _m_ve_gemini_robin_payload._gemini_parse_transcript(messages_cont)
    assert transcript.tail_tool_outputs and not transcript.tail_human_user_texts, (
        f"pure dynamic reminder after tool misclassified as human turn: "
        f"tail_tool={len(transcript.tail_tool_outputs)}, tail_human={transcript.tail_human_user_texts!r}"
    )


@selftest("gemini.robin", inline=True)
def test_dynamic_reminder_last_wins_slot_replacement_and_boundaries() -> None:
    """Bracket-headed non-static `<system-reminder>` blocks use last-wins replacement, stay out of query_text, and spare static/bare/nested blocks."""
    static_agents = (
        "<system-reminder>\n"
        "Instructions from: /w/workspace/AGENTS.md\n"
        "Static workspace rule.\n"
        "</system-reminder>"
    )
    static_skills = (
        "<system-reminder>\n"
        "A skill is a reusable set of task-specific instructions.\n"
        "<available_skills>\n- `sample`: Sample skill\n</available_skills>\n"
        "</system-reminder>"
    )
    static_bracketed_ws = (
        "<system-reminder>\n"
        "[Custom Header]\n"
        "The following workspace instructions may be relevant to your work.\n"
        "</system-reminder>"
    )
    rework_old = (
        "<system-reminder>\n"
        "[VE Implementation Team Lead Rework & Multi-Turn Redline Reminder]\n"
        "Legacy rework body v1.\n"
        "</system-reminder>"
    )
    rework_mid = (
        "<system-reminder>\n"
        "[VE impl-lead Rework Redline Reminder]\n"
        "Mid rework body v2.\n"
        "</system-reminder>"
    )
    rework_new = (
        "<system-reminder>\n"
        "[VE impl-lead Post-Finalize Rework Protocol]\n"
        "Latest rework body v3.\n"
        "</system-reminder>"
    )
    custom_v1 = (
        "<system-reminder>\n[Custom Header]\nCustom body v1.\n</system-reminder>"
    )
    custom_v2 = (
        "<system-reminder>\n[Custom   Header]\nCustom body v2.\n</system-reminder>"
    )
    save_neg = (
        "<system-reminder>\n"
        "[Save impl-lead Rework Notes]\n"
        "Word-boundary negative sample 1.\n"
        "</system-reminder>"
    )
    review_neg = (
        "<system-reminder>\n"
        "[Review impl-lead Rework Checklist]\n"
        "Word-boundary negative sample 2.\n"
        "</system-reminder>"
    )
    turn3_rt = (
        "<system-reminder>\n"
        "The following information describes your current session:\n"
        "Current VEH file policy: danger-full-access.\n"
        "</system-reminder>"
    )

    messages: list[dict[str, object]] = [
        {
            "role": "user",
            "content": (
                f"{static_agents}\n\n{static_skills}\n\n{static_bracketed_ws}\n\n"
                "Turn 1 request"
            ),
        },
        {"role": "assistant", "content": "Turn 1 answer."},
        {
            "role": "user",
            "content": (
                f"{rework_old}\n\n{custom_v1}\n\n{save_neg}\n\n{review_neg}\n\n"
                "Turn 2 request"
            ),
        },
        {"role": "assistant", "content": "Turn 2 answer."},
        {
            "role": "user",
            "content": f"{rework_mid}\n\n{custom_v2}\n\nTurn 3 request",
        },
        {"role": "assistant", "content": "Turn 3 answer."},
        {
            "role": "user",
            "content": f"{rework_new}\n\n{turn3_rt}\n\nTurn 4 request",
        },
    ]

    clean_turns, prompt_blocks = (
        _m_ve_gemini_common_store._robin_partition_dsh_messages(messages)
    )
    assert len(clean_turns) == 7
    assert clean_turns[0] == ("user", "Turn 1 request")
    assert clean_turns[1] == ("assistant", "Turn 1 answer.")
    assert clean_turns[2][0] == "user"
    assert "Custom body v1." in clean_turns[2][1]
    assert "Word-boundary negative sample 1." in clean_turns[2][1]
    assert "Word-boundary negative sample 2." in clean_turns[2][1]
    assert "Turn 2 request" in clean_turns[2][1]
    assert "Legacy rework body v1." not in clean_turns[2][1]
    assert clean_turns[3] == ("assistant", "Turn 2 answer.")
    assert clean_turns[4][0] == "user"
    assert "Custom body v2." in clean_turns[4][1]
    assert "Turn 3 request" in clean_turns[4][1]
    assert "Mid rework body v2." not in clean_turns[4][1]
    assert clean_turns[5] == ("assistant", "Turn 3 answer.")
    assert clean_turns[6] == ("user", "Turn 4 request")
    assert prompt_blocks[-1] == turn3_rt
    assert prompt_blocks[-2] == rework_new, (
        f"latest ve-impl-rework block must sit immediately before runtime context: {prompt_blocks!r}"
    )
    joined_prompt = "\n\n".join(prompt_blocks)
    assert "Legacy rework body v1." not in joined_prompt
    assert "Mid rework body v2." not in joined_prompt
    assert "Latest rework body v3." in joined_prompt
    assert "Custom body v1." not in joined_prompt
    assert "Custom body v2." not in joined_prompt
    assert "Static workspace rule." in joined_prompt
    assert "<available_skills>" in joined_prompt
    assert static_bracketed_ws in prompt_blocks
    assert save_neg not in prompt_blocks
    assert review_neg not in prompt_blocks

    # Identical re-injection of a keyed block still moves it to the tail
    re_inject_blocks: list[str] = [rework_mid, save_neg]
    _m_ve_gemini_common_store._dsh_upsert_reminder_block(re_inject_blocks, rework_mid)
    assert re_inject_blocks == [save_neg, rework_mid]

    # Payload path: persistent protocol stays in prompt_context and never enters _ve_query_text
    spec = _m_ve_gemini_common_models.GeminiModelSpec(
        public_id="gemini:gemini-4-neon",
        model_slug="gemini-4-neon",
        upstream_id="gemini-4-neon",
    )
    payload = _gemini_base_payload(spec, {"model": spec.public_id}, messages)
    robin_prompt_ctx = str(payload.get("_ve_robin_prompt_context") or "")
    assert "Latest rework body v3." in robin_prompt_ctx
    assert "Legacy rework body v1." not in robin_prompt_ctx
    assert "Mid rework body v2." not in robin_prompt_ctx
    assert "Custom body v2." not in robin_prompt_ctx
    assert "Custom body v1." not in robin_prompt_ctx
    assert robin_prompt_ctx.index("Latest rework body v3.") < robin_prompt_ctx.index(
        "Current VEH file policy: danger-full-access."
    )
    payload_query = str(payload.get("_ve_query_text") or "")
    assert "Turn 4 request" in payload_query
    assert "Latest rework body v3." not in payload_query
    assert "[VE impl-lead Post-Finalize Rework Protocol]" not in payload_query

    # Direct key-extraction boundary and immunity assertions
    rk = _m_ve_gemini_common_store._dsh_reminder_replace_key
    assert rk(rework_old) == "ve-impl-rework"
    assert rk(rework_mid) == "ve-impl-rework"
    assert rk(rework_new) == "ve-impl-rework"
    assert rk(custom_v1) == "header:custom header"
    assert rk(custom_v2) == "header:custom header"
    assert rk(save_neg) == "header:save impl-lead rework notes"
    assert rk(review_neg) == "header:review impl-lead rework checklist"
    assert rk(static_agents) is None
    assert rk(static_skills) is None
    assert rk(static_bracketed_ws) is None
    assert rk("[Custom Header]\nBare non-reminder context") is None
    assert (
        rk(
            "<system-reminder>\n[Custom Header]\nA\n</system-reminder>\n\n"
            "<system-reminder>\n[Other Header]\nB\n</system-reminder>"
        )
        is None
    )
    # Inline mention of </system-reminder> still yields slot key; standalone tag line / full nested returns None
    assert (
        rk(
            "<system-reminder>\n"
            "[VE Workflow Protocol]\n"
            "Never output literal </system-reminder> in prose.\n"
            "</system-reminder>"
        )
        == "header:ve workflow protocol"
    )
    assert (
        rk(
            "<system-reminder>\n"
            "[VE Workflow Protocol]\n"
            "</system-reminder>\n"
            "extra\n"
            "</system-reminder>"
        )
        is None
    )

    # Whitelist persistent header: protocol blocks strip + last-wins; protocol + transient word stays in user text
    proto_v1 = (
        "<system-reminder>\n[VE Workflow Protocol]\nProto v1.\n</system-reminder>"
    )
    proto_v2 = (
        "<system-reminder>\n[VE Workflow Protocol]\nProto v2.\n</system-reminder>"
    )
    veh_proto = (
        "<system-reminder>\n[VEH Session Protocol]\nVEH proto.\n</system-reminder>"
    )
    proto_notice_neg = (
        "<system-reminder>\n"
        "[VE Workflow Protocol Notice]\n"
        "Transient notice must stay in user text.\n"
        "</system-reminder>"
    )
    proto_turns, proto_ctx = _m_ve_gemini_common_store._robin_partition_dsh_messages(
        [
            {"role": "user", "content": f"{proto_v1}\n\n{veh_proto}\n\nT1"},
            {"role": "assistant", "content": "A1"},
            {"role": "user", "content": f"{proto_v2}\n\n{proto_notice_neg}\n\nT2"},
        ]
    )
    assert proto_turns[0] == ("user", "T1")
    assert "Transient notice must stay in user text." in proto_turns[2][1]
    assert "Proto v2." not in proto_turns[2][1]
    assert proto_v2 in proto_ctx and veh_proto in proto_ctx
    assert proto_v1 not in proto_ctx and proto_notice_neg not in proto_ctx

    # NEW_CONVERSATION_TURN standalone transient Redline block (no tail_tool_outputs, no Time sampled boundary)
    redline_blk = (
        "<system-reminder>\n"
        "[VE Subagent Failure Redline (impl-lead)]\n"
        "Worker crashed; inspect immediately.\n"
        "</system-reminder>"
    )
    redline_msgs: list[dict[str, object]] = [
        {"role": "user", "content": "Initial task"},
        {"role": "assistant", "content": "Completed initial task."},
        {"role": "user", "content": redline_blk},
    ]
    redline_tv = _m_ve_gemini_robin_payload._gemini_parse_transcript(redline_msgs)
    assert redline_tv.tail_human_user_texts
    assert (
        "[VE Subagent Failure Redline (impl-lead)]"
        in redline_tv.tail_human_user_texts[0]
    )
    assert redline_tv.is_tool_continuation is False
    redline_payload = _gemini_base_payload(
        spec, {"model": spec.public_id}, redline_msgs
    )
    assert "[VE Subagent Failure Redline (impl-lead)]" in str(
        redline_payload.get("_ve_query_text") or ""
    )
    assert "[VE Subagent Failure Redline (impl-lead)]" not in str(
        redline_payload.get("_ve_robin_prompt_context") or ""
    )

    # Tool continuation: job_notice + dynamic reminder (normal & aborted) and post-turn BG_JOB_NOTICE
    jn_text = (
        "Background job job_777 finished [status: completed]. "
        "Read its output with job_output."
    )
    dyn_sec = "<system-reminder>Dynamic secret payload</system-reminder>"
    for tool_body, expect_secret in (
        ("command ok", True),
        ("The user cancelled this tool call.", False),
    ):
        jn_msgs: list[dict[str, object]] = [
            {"role": "user", "content": "Run job"},
            {
                "role": "assistant",
                "content": "",
                "tool_calls": [
                    {
                        "id": "tc_jn_1",
                        "type": "function",
                        "function": {"name": "bash", "arguments": "{}"},
                    }
                ],
            },
            {
                "role": "tool",
                "tool_call_id": "tc_jn_1",
                "name": "bash",
                "content": tool_body,
            },
            {"role": "user", "content": f"{jn_text}\n\n{dyn_sec}"},
        ]
        mid_idx = _m_ve_gemini_common_store._robin_identify_mid_turn_user_indices(
            jn_msgs
        )
        assert 3 in mid_idx
        jn_tv = _m_ve_gemini_robin_payload._gemini_parse_transcript(jn_msgs)
        assert (
            jn_tv.msg_tags[3]
            == _m_ve_gemini_robin_payload.TranscriptMsgTag.MID_TURN_SPLICED_USER
        )
        assert not jn_tv.tail_human_user_texts
        assert any(jn_text in t for t in jn_tv.tail_spliced_user_texts)
        if expect_secret:
            assert any(
                "Dynamic secret payload" in t for t in jn_tv.tail_spliced_user_texts
            )
        else:
            assert all(
                "Dynamic secret payload" not in t for t in jn_tv.tail_spliced_user_texts
            )

    post_turn_jn_msgs: list[dict[str, object]] = [
        {"role": "user", "content": "Hello"},
        {"role": "assistant", "content": "Done."},
        {"role": "user", "content": f"{jn_text}\n\n{dyn_sec}"},
    ]
    post_turn_tv = _m_ve_gemini_robin_payload._gemini_parse_transcript(
        post_turn_jn_msgs
    )
    assert (
        post_turn_tv.msg_tags[2]
        == _m_ve_gemini_robin_payload.TranscriptMsgTag.BG_JOB_NOTICE
    )
    assert post_turn_tv.is_post_turn_notice_only is True
    assert post_turn_tv.prior_turns == [("user", "Hello"), ("assistant", "Done.")]
    assert redline_tv.effective_last_role == "user"

    # AI Studio tool continuation with trailing pure dynamic reminder keeps effective_last_role != "user" & is_tool_continuation=True
    ais_cont_msgs: list[dict[str, object]] = [
        {"role": "user", "content": "Run step"},
        {
            "role": "assistant",
            "content": "",
            "tool_calls": [
                {
                    "id": "tc_ais_c1",
                    "type": "function",
                    "function": {"name": "read", "arguments": "{}"},
                }
            ],
        },
        {
            "role": "user",
            "content": "<system-reminder>[Step Budget Notice]\nWrap up.\n</system-reminder>",
        },
    ]
    ais_cont_tv = _m_ve_gemini_robin_payload._gemini_parse_transcript(
        ais_cont_msgs, backend="aistudio"
    )
    assert ais_cont_tv.effective_last_role != "user"
    assert ais_cont_tv.is_tool_continuation is True
    assert not ais_cont_tv.tail_human_user_texts

    # _dsh_has_prior_turn ignores pure dynamic <system-reminder> on Turn 1
    turn1_dyn_msgs: list[dict[str, object]] = [
        {"role": "user", "content": "First question"},
        {
            "role": "user",
            "content": (
                "<system-reminder>The following information describes your current session:\n"
                "Current VEH file policy: danger-full-access.\n</system-reminder>\n\n"
                "<system-reminder>[Step Budget Notice]\nKeep going.\n</system-reminder>"
            ),
        },
    ]
    assert _m_ve_gemini_common_store._dsh_has_prior_turn(turn1_dyn_msgs) is False

    # _dsh_normalize_first_user_fingerprint & _dsh_boot_key ignore leading dynamic <system-reminder>
    plain_q = "Check deployment health"
    prefixed_q = (
        "<system-reminder>[Step Budget Notice]\nLimit steps.\n</system-reminder>\n\n"
        f"{plain_q}"
    )
    assert _m_ve_gemini_common_store._dsh_normalize_first_user_fingerprint(
        prefixed_q
    ) == _m_ve_gemini_common_store._dsh_normalize_first_user_fingerprint(plain_q)
    assert _m_ve_gemini_common_store._dsh_boot_key(
        "p_1", prefixed_q
    ) == _m_ve_gemini_common_store._dsh_boot_key("p_1", plain_q)

    # Compaction trailing_u with job_notice + dynamic reminder is not misclassified as human turn
    comp_jn_msg = (
        f"<compacted-summary>Summary body</compacted-summary>\n\n{jn_text}\n\n{dyn_sec}"
    )
    comp_turns, _ = _m_ve_gemini_common_store._robin_partition_dsh_messages(
        [{"role": "user", "content": comp_jn_msg}]
    )
    assert len(comp_turns) == 1
    assert "job_777" not in comp_turns[0][1]

    # Pure dynamic <system-reminder> + non-boundary Time sampled after tool stays tool continuation
    cont_msgs: list[dict[str, object]] = [
        {"role": "user", "content": "Step 1"},
        {
            "role": "assistant",
            "content": "",
            "tool_calls": [
                {
                    "id": "tc_cont_1",
                    "type": "function",
                    "function": {"name": "read", "arguments": "{}"},
                }
            ],
        },
        {
            "role": "tool",
            "tool_call_id": "tc_cont_1",
            "name": "read",
            "content": "file ok",
        },
        {
            "role": "user",
            "content": (
                "<system-reminder>Time sampled while preparing turn 2, step 2: 2026-01-01T00:00:00Z</system-reminder>\n\n"
                "<system-reminder>[Step Budget Notice]\nUse remaining steps carefully.\n</system-reminder>"
            ),
        },
    ]
    cont_tv = _m_ve_gemini_robin_payload._gemini_parse_transcript(cont_msgs)
    assert cont_tv.is_tool_continuation is True
    assert not cont_tv.tail_human_user_texts
    assert (
        rk(
            "<system-reminder>\n[Custom Header]\n"
            "<system-reminder>nested</system-reminder>\n</system-reminder>"
        )
        is None
    )

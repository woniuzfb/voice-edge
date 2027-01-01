"""Deterministic offline regression tests for Robin ERT wakeup deficit and spliced steer delivery."""

from __future__ import annotations

import asyncio
import json
import sys
import time
from typing import Awaitable, cast

import aiohttp

import ve.gemini.common.flight_recorder as _m_ve_gemini_common_flight_recorder
import ve.gemini.robin.actor as _m_ve_gemini_robin_actor
import ve.gemini.robin.payload as _m_ve_gemini_robin_payload
import ve.gemini.robin.projectors as _m_ve_gemini_robin_projectors
import ve.gemini.robin.stream_decoder as _m_ve_gemini_robin_stream_decoder
import ve.gemini.robin.tool_ledger as _m_ve_gemini_robin_tool_ledger
import ve.gemini.robin.turn_reconcile as _m_ve_gemini_robin_turn_reconcile
from ve.core.paths import _ve_patch_global, is_singlefile_mode
from ve.testing.registry import selftest


class _sw_FakeHttpSession:
    closed = False


class _sw_StubPqResp:
    status = 200
    keep_open = True

    def release(self) -> None:
        return None

    async def arelease(self, *, reset: bool = True) -> None:
        _ = reset
        return None


class _sw_EmptyAsyncIter:
    def __aiter__(self) -> _sw_EmptyAsyncIter:
        return self

    async def __anext__(self) -> bytes:
        raise StopAsyncIteration


def _sw_set_actor_time(value: object) -> object:
    """Swap actor's time module reference cleanly in both modular and single-file modes."""
    if is_singlefile_mode():
        prev = globals()["time"]
        globals()["time"] = value
        return prev
    actor_mod = sys.modules["ve.gemini.robin.actor"]
    attr = "time"
    prev = getattr(actor_mod, attr)
    setattr(actor_mod, attr, value)
    return prev


def _sw_run_async_with_task_guard(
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


def _sw_make_test_actor(
    *,
    run_id: str,
    conv_id: str,
    execution_state: str = "RUNNING",
    attachment_state: str = "STREAMING",
    ert_response: object | None = None,
    ert_iterator: object | None = None,
    ert_opened_monotonic: float = 0.0,
) -> _m_ve_gemini_robin_actor._RobinRunActor:
    run = _m_ve_gemini_robin_projectors._RobinRunState(
        run_id=run_id,
        session_key=f"boot_{run_id}",
        client_session_id=f"boot_{run_id}",
        principal_id="default",
        execution_state=execution_state,
        attachment_state=attachment_state,
        conversation_id=conv_id,
        request_id=f"req_{run_id}",
    )
    decoder = _m_ve_gemini_robin_stream_decoder._RobinStreamDecoder(
        f"chatcmpl-{run_id}", 0, "gemini:gemini-4-neon", run=run
    )
    decoder.conversation_id = conv_id
    decoder.request_id = f"req_{run_id}"
    return _m_ve_gemini_robin_actor._RobinRunActor(
        session_id=f"sess_{run_id}",
        session_key=f"boot_{run_id}",
        boot_key=f"boot_{run_id}",
        full_key="",
        http_session=cast(aiohttp.ClientSession, _sw_FakeHttpSession()),
        response=_sw_StubPqResp(),
        iterator=_sw_EmptyAsyncIter(),
        decoder=decoder,
        run=run,
        conversation_id=conv_id,
        request_id=f"req_{run_id}",
        access_token="tok_test",
        device_id="dev_test",
        has_robin_tools=True,
        mux_queue=asyncio.Queue(),
        ert_response=ert_response,
        ert_iterator=ert_iterator,
        ert_opened_monotonic=ert_opened_monotonic,
    )


@selftest("gemini.robin", inline=True)
def test_ert_wakeup_partial_redelivery_rearms_residual_deficit() -> None:
    """Partial ERT redelivery after wakeup re-arms residual deficit and triggers a second wakeup."""

    async def _run() -> None:
        fake_now = [100.0]
        orig_open_ert = (
            _m_ve_gemini_robin_turn_reconcile._robin_open_execute_remote_tools_stream
        )

        class _ProxyTime:
            def __init__(self, wrapped: object) -> None:
                self._wrapped = wrapped

            def monotonic(self) -> float:
                return fake_now[0]

            def __getattr__(self, name: str) -> object:
                return getattr(self._wrapped, name)

        class _FakeErtResp:
            status = 200
            keep_open = True

            def __init__(self) -> None:
                self.sent_frames: list[bytes] = []
                self.released = False

            async def send_grpc_frames(
                self, frames: list[bytes], *, end_stream: bool = False
            ) -> None:
                _ = end_stream
                self.sent_frames.extend(frames)

            def release(self) -> None:
                self.released = True

            async def arelease(self, *, reset: bool = True) -> None:
                _ = reset
                self.released = True

            async def ping(self, *, timeout_s: float | None = None) -> bool:
                _ = timeout_s
                return False

        class _GateIter:
            def __init__(self) -> None:
                self.gate = asyncio.Event()

            def __aiter__(self) -> _GateIter:
                return self

            async def __anext__(self) -> bytes:
                await self.gate.wait()
                self.gate.clear()
                return b""

        ert_connect_calls = 0
        opened_iters: list[_GateIter] = []
        opened_resps: list[_FakeErtResp] = []
        first_wakeup_event = asyncio.Event()
        second_wakeup_event = asyncio.Event()

        async def _fake_open_ert(
            *_args: object, **_kwargs: object
        ) -> tuple[object, object]:
            nonlocal ert_connect_calls
            ert_connect_calls += 1
            resp = _FakeErtResp()
            it = _GateIter()
            opened_resps.append(resp)
            opened_iters.append(it)
            if ert_connect_calls == 1:
                first_wakeup_event.set()
            elif ert_connect_calls >= 2:
                second_wakeup_event.set()
            return resp, it

        async def _yield_tick() -> None:
            ev = asyncio.Event()
            asyncio.get_running_loop().call_soon(ev.set)
            await ev.wait()

        real_time = _sw_set_actor_time(_ProxyTime(time))
        _ve_patch_global("_robin_open_execute_remote_tools_stream", _fake_open_ert)
        try:
            init_resp = _FakeErtResp()
            init_iter = _GateIter()
            actor = _sw_make_test_actor(
                run_id="run_wakeup_partial_1",
                conv_id="conv_wakeup_partial_1",
                ert_response=init_resp,
                ert_iterator=init_iter,
                ert_opened_monotonic=90.0,
            )
            decoder = actor.decoder
            # PQ announced 3 parallel client tools, none arrived on ERT yet.
            decoder.step_announced_count = 3
            decoder.step_ert_received_count = 0
            decoder.step_unmatched_pq_tool_monotonic = 100.0
            decoder.step_ert_wakeup_done = False

            fake_now[0] = 103.0
            task = asyncio.create_task(actor._ert_driver_loop(initial_iter=init_iter))
            try:
                await _yield_tick()
                init_iter.gate.set()
                await asyncio.wait_for(first_wakeup_event.wait(), timeout=0.5)
                assert ert_connect_calls == 1, "Expected 1st ERT wakeup reconnect"
                assert decoder.step_ert_wakeup_done is True

                # New ERT stream delivers only 1 of the 3 parallel tools.
                decoder.step_ert_received_count = 1
                decoder.step_ert_received_any = True

                # Submit that 1 tool result via _finalize_ert_tool_submit.
                rec = _m_ve_gemini_robin_tool_ledger._RobinToolOutputReconcile(
                    status="ok",
                    frames=[b"frame_tool_1"],
                    frame_records=[("tc_1", None, "", "", b"frame_tool_1")],
                    remaining_pending=[],
                    ert_touched=True,
                )
                status = await actor._finalize_ert_tool_submit(rec)
                assert status == "ok"
                assert decoder.step_announced_count == 2, (
                    f"Residual deficit (3-1=2) must be preserved after 1st partial wakeup, "
                    f"got {decoder.step_announced_count}"
                )
                assert decoder.step_ert_wakeup_done is False
                assert decoder.step_unmatched_pq_tool_monotonic > 0.0

                # Advance virtual clock past 6.0s outbound grace; 2nd wakeup must fire.
                fake_now[0] = 110.0
                opened_iters[0].gate.set()
                await asyncio.wait_for(second_wakeup_event.wait(), timeout=0.5)
                assert ert_connect_calls == 2, (
                    "2nd ERT wakeup reconnect must fire for residual 2/3 tools"
                )
            finally:
                actor._ert_closing = True
                init_iter.gate.set()
                for it in opened_iters:
                    it.gate.set()
                if not task.done():
                    task.cancel()
                    try:
                        await task
                    except BaseException:
                        pass
                await actor.aclose_ert_resources()
        finally:
            _sw_set_actor_time(real_time)
            _ve_patch_global("_robin_open_execute_remote_tools_stream", orig_open_ert)

    _sw_run_async_with_task_guard(
        _run(), test_id="test_ert_wakeup_partial_redelivery_rearms_residual_deficit"
    )


@selftest("gemini.robin", inline=True)
def test_ert_wakeup_partial_redelivery_caps_at_two_attempts() -> None:
    """Partial ERT redelivery allows 2nd wakeup, restores snapshot on send_failed, and caps at 2 attempts."""

    async def _run() -> None:
        fake_now = [200.0]
        orig_open_ert = (
            _m_ve_gemini_robin_turn_reconcile._robin_open_execute_remote_tools_stream
        )

        class _ProxyTime:
            def __init__(self, wrapped: object) -> None:
                self._wrapped = wrapped

            def monotonic(self) -> float:
                return fake_now[0]

            def __getattr__(self, name: str) -> object:
                return getattr(self._wrapped, name)

        class _FakeErtResp:
            status = 200
            keep_open = True

            def __init__(self, *, fail_send: bool = False) -> None:
                self.fail_send = fail_send
                self.sent_frames: list[bytes] = []

            async def send_grpc_frames(
                self, frames: list[bytes], *, end_stream: bool = False
            ) -> None:
                _ = end_stream
                if self.fail_send:
                    raise OSError("simulated ert send failure")
                self.sent_frames.extend(frames)

            def release(self) -> None:
                return None

            async def arelease(self, *, reset: bool = True) -> None:
                _ = reset
                return None

            async def ping(self, *, timeout_s: float | None = None) -> bool:
                _ = timeout_s
                return False

        class _GateIter:
            def __init__(self) -> None:
                self.gate = asyncio.Event()

            def __aiter__(self) -> _GateIter:
                return self

            async def __anext__(self) -> bytes:
                await self.gate.wait()
                self.gate.clear()
                return b""

        ert_connect_calls = 0
        opened_iters: list[_GateIter] = []
        opened_resps: list[_FakeErtResp] = []
        wakeup_events = [asyncio.Event(), asyncio.Event(), asyncio.Event()]
        fail_reopen = False

        async def _fake_open_ert(
            *_args: object, **_kwargs: object
        ) -> tuple[object, object]:
            nonlocal ert_connect_calls
            if fail_reopen:
                it_fail = _GateIter()
                opened_iters.append(it_fail)
                return _FakeErtResp(fail_send=True), it_fail
            ert_connect_calls += 1
            resp = _FakeErtResp()
            it = _GateIter()
            opened_resps.append(resp)
            opened_iters.append(it)
            if ert_connect_calls <= len(wakeup_events):
                wakeup_events[ert_connect_calls - 1].set()
            return resp, it

        async def _yield_tick() -> None:
            ev = asyncio.Event()
            asyncio.get_running_loop().call_soon(ev.set)
            await ev.wait()

        real_time = _sw_set_actor_time(_ProxyTime(time))
        _ve_patch_global("_robin_open_execute_remote_tools_stream", _fake_open_ert)
        try:
            init_resp = _FakeErtResp()
            init_iter = _GateIter()
            actor = _sw_make_test_actor(
                run_id="run_wakeup_cap_1",
                conv_id="conv_wakeup_cap_1",
                ert_response=init_resp,
                ert_iterator=init_iter,
                ert_opened_monotonic=190.0,
            )
            decoder = actor.decoder
            decoder.step_announced_count = 3
            decoder.step_ert_received_count = 0
            decoder.step_unmatched_pq_tool_monotonic = 200.0
            decoder.step_ert_wakeup_done = False

            fake_now[0] = 203.0
            task = asyncio.create_task(actor._ert_driver_loop(initial_iter=init_iter))
            try:
                await _yield_tick()
                init_iter.gate.set()
                await asyncio.wait_for(wakeup_events[0].wait(), timeout=0.5)
                assert ert_connect_calls == 1

                # 1/3 tool arrives; submit -> must re-arm residual 2 and fire 2nd wakeup.
                decoder.step_ert_received_count = 1
                decoder.step_ert_received_any = True
                rec1 = _m_ve_gemini_robin_tool_ledger._RobinToolOutputReconcile(
                    status="ok",
                    frames=[b"frame_1"],
                    frame_records=[("tc_1", None, "", "", b"frame_1")],
                    remaining_pending=[],
                    ert_touched=True,
                )
                assert await actor._finalize_ert_tool_submit(rec1) == "ok"
                fake_now[0] = 210.0
                opened_iters[0].gate.set()
                try:
                    await asyncio.wait_for(wakeup_events[1].wait(), timeout=0.5)
                except asyncio.TimeoutError:
                    raise AssertionError(
                        "2nd wakeup must fire after 1st partial redelivery"
                    ) from None
                assert ert_connect_calls == 2, (
                    "2nd wakeup must fire after 1st partial redelivery"
                )

                # Now 1 of the remaining 2 tools arrives; simulate send_failed first
                # to verify step_* snapshot is fully restored without resetting attempts.
                decoder.step_ert_received_count = 1
                decoder.step_ert_received_any = True
                opened_resps[1].fail_send = True
                fail_reopen = True
                rec2_fail = _m_ve_gemini_robin_tool_ledger._RobinToolOutputReconcile(
                    status="ok",
                    frames=[b"frame_2_fail"],
                    frame_records=[("tc_2", None, "", "", b"frame_2_fail")],
                    remaining_pending=[],
                    ert_touched=True,
                )
                assert await actor._finalize_ert_tool_submit(rec2_fail) == "send_failed"
                assert decoder.step_ert_wakeup_done is True
                assert getattr(decoder, "step_ert_wakeup_attempts", 0) == 2

                # Retry succeeds -> attempts == 2 cap reached -> must full-clear and forbid 3rd wakeup.
                fail_reopen = False
                opened_resps[1].fail_send = False
                actor.ert_response = opened_resps[1]
                rec2_ok = _m_ve_gemini_robin_tool_ledger._RobinToolOutputReconcile(
                    status="ok",
                    frames=[b"frame_2_ok"],
                    frame_records=[("tc_2", None, "", "", b"frame_2_ok")],
                    remaining_pending=[],
                    ert_touched=True,
                )
                assert await actor._finalize_ert_tool_submit(rec2_ok) == "ok"
                assert decoder.step_announced_count == 0
                assert decoder.step_ert_wakeup_done is False
                assert decoder.step_unmatched_pq_tool_monotonic == 0.0

                fake_now[0] = 225.0
                opened_iters[1].gate.set()
                for _ in range(5):
                    await _yield_tick()
                assert ert_connect_calls == 2, (
                    f"3rd ERT wakeup must be forbidden after 2 attempts, got {ert_connect_calls}"
                )
            finally:
                actor._ert_closing = True
                init_iter.gate.set()
                for it in opened_iters:
                    it.gate.set()
                if not task.done():
                    task.cancel()
                    try:
                        await task
                    except BaseException:
                        pass
                await actor.aclose_ert_resources()
        finally:
            _sw_set_actor_time(real_time)
            _ve_patch_global("_robin_open_execute_remote_tools_stream", orig_open_ert)

    _sw_run_async_with_task_guard(
        _run(), test_id="test_ert_wakeup_partial_redelivery_caps_at_two_attempts"
    )


@selftest("gemini.robin", inline=True)
def test_ert_wakeup_non_wakeup_and_relay_takeover_preservation() -> None:
    """Non-wakeup partial submit preserves deficit, full delivery clears, and Relay takeover decrements."""

    async def _run() -> None:
        class _FakeErtResp:
            status = 200
            keep_open = True

            async def send_grpc_frames(
                self, frames: list[bytes], *, end_stream: bool = False
            ) -> None:
                _ = (frames, end_stream)

            def release(self) -> None:
                return None

            async def arelease(self, *, reset: bool = True) -> None:
                _ = reset
                return None

        actor = _sw_make_test_actor(
            run_id="run_pres_wakeup_1",
            conv_id="conv_pres_wakeup_1",
            ert_response=_FakeErtResp(),
        )
        decoder = actor.decoder

        # 1. Non-wakeup partial path (step_rec == 0, step_ann == 3) preserves deficit.
        decoder.step_announced_count = 3
        decoder.step_ert_received_count = 0
        decoder.step_ert_wakeup_done = False
        rec = _m_ve_gemini_robin_tool_ledger._RobinToolOutputReconcile(
            status="ok",
            frames=[b"frame_non_wakeup"],
            frame_records=[("tc_nw", None, "", "", b"frame_non_wakeup")],
            remaining_pending=[],
            ert_touched=True,
        )
        assert await actor._finalize_ert_tool_submit(rec) == "ok"
        assert decoder.step_announced_count == 3
        assert decoder.step_unmatched_pq_tool_monotonic > 0.0

        # 2. Full delivery clears all step counters.
        decoder.step_announced_count = 2
        decoder.step_ert_received_count = 2
        decoder.step_ert_received_any = True
        rec_full = _m_ve_gemini_robin_tool_ledger._RobinToolOutputReconcile(
            status="ok",
            frames=[b"frame_full"],
            frame_records=[("tc_full", None, "", "", b"frame_full")],
            remaining_pending=[],
            ert_touched=True,
        )
        assert await actor._finalize_ert_tool_submit(rec_full) == "ok"
        assert decoder.step_announced_count == 0
        assert decoder.step_ert_received_count == 0
        assert decoder.step_unmatched_pq_tool_monotonic == 0.0

        # 3. Relay takeover decrements announced deficit and clears timer at zero.
        decoder.announced_client_tool_ids.add("wire_rel_1")
        decoder.step_announced_count = 1
        decoder.step_ert_received_count = 0
        decoder.step_unmatched_pq_tool_monotonic = time.monotonic()
        await actor._relay_dispatch_tool_call(
            "read",
            {"file_path": "/tmp/example.txt"},
            "job_rel_1",
            {"relay_wire_call_id": "wire_rel_1"},
        )
        assert decoder.step_announced_count == 0
        assert decoder.step_unmatched_pq_tool_monotonic == 0.0

    _sw_run_async_with_task_guard(
        _run(), test_id="test_ert_wakeup_non_wakeup_and_relay_takeover_preservation"
    )


@selftest("gemini.robin", inline=True)
def test_spliced_notice_structured_top_level_and_runtime_rule() -> None:
    """Spliced notices use top-level harness_user_notice, keep output clean, and declare runtime rule (4)."""
    notice = "Stop reading and report status now."
    # 1. run_command: clean stdout/stderr + top-level harness_user_notice + coexist with harness_notice
    rc_proj = _m_ve_gemini_robin_payload._robin_project_tool_result_dict(
        {
            "_orig_call_name": "run_command",
            "_orig_args": {"CommandLine": "echo hi", "Cwd": "/tmp"},
            "output": "line1\nline2\n[exit code: 0]",
            "_spliced_user_notice": notice,
            "_robin_harness_notice": "budget warning",
        }
    )
    assert "harness_user_notice" in rc_proj, (
        "run_command must carry top-level harness_user_notice"
    )
    assert notice in str(rc_proj["harness_user_notice"])
    assert "--- [Harness Notice] ---" not in str(rc_proj.get("stdout") or "")
    assert rc_proj.get("harness_notice") == "budget warning"

    # 2. view_file: clean content & error + top-level harness_user_notice
    vf_proj = _m_ve_gemini_robin_payload._robin_project_tool_result_dict(
        {
            "_orig_call_name": "view_file",
            "output": "file body text",
            "_spliced_user_notice": notice,
        }
    )
    assert notice in str(vf_proj.get("harness_user_notice") or "")
    assert "--- [Harness Notice] ---" not in str(vf_proj.get("content") or "")

    # 3. execute_mcp shell (bash): clean output/error + top-level harness_user_notice
    bash_proj = _m_ve_gemini_robin_payload._robin_project_tool_result_dict(
        {
            "_orig_call_name": "execute_mcp",
            "_mcp_tool": "bash",
            "output": "Error: command failed",
            "_spliced_user_notice": notice,
        }
    )
    assert notice in str(bash_proj.get("harness_user_notice") or "")
    assert "--- [Harness Notice] ---" not in str(bash_proj.get("output") or "")
    assert "--- [Harness Notice] ---" not in str(bash_proj.get("error") or "")

    # 4. execute_mcp non-shell (read): single output-embedded notice, clean error, no top-level duplicate
    read_proj = _m_ve_gemini_robin_payload._robin_project_tool_result_dict(
        {
            "_orig_call_name": "execute_mcp",
            "_mcp_tool": "read",
            "output": "Error: missing file",
            "_spliced_user_notice": notice,
        }
    )
    assert "harness_user_notice" not in read_proj
    assert "--- [Harness Notice] ---" in str(read_proj.get("output") or "")
    assert notice in str(read_proj.get("output") or "")
    assert "--- [Harness Notice] ---" not in str(read_proj.get("error") or "")
    assert str(read_proj.get("error") or "") == "Error: missing file"

    # 4b. execute_mcp non-shell blank output: no leading blank lines before notice
    blank_proj = _m_ve_gemini_robin_payload._robin_project_tool_result_dict(
        {
            "_orig_call_name": "execute_mcp",
            "_mcp_tool": "read",
            "output": "   \n  ",
            "_spliced_user_notice": notice,
        }
    )
    assert "harness_user_notice" not in blank_proj
    assert str(blank_proj.get("output") or "") == f"--- [Harness Notice] ---\n{notice}"

    # 4c. execute_mcp non-shell oversized output: notice appended after truncation
    huge_body = "x" * 200000
    huge_proj = _m_ve_gemini_robin_payload._robin_project_tool_result_dict(
        {
            "_orig_call_name": "execute_mcp",
            "_mcp_tool": "read",
            "output": huge_body,
            "_spliced_user_notice": notice,
        }
    )
    assert "harness_user_notice" not in huge_proj
    huge_out = str(huge_proj.get("output") or "")
    assert "...[TRUNCATED " in huge_out
    assert len(huge_out) < len(huge_body)
    assert huge_out.endswith(f"\n\n--- [Harness Notice] ---\n{notice}")

    # 4d. execute_mcp(read) wire frame carries notice in output and omits top-level harness_user_notice
    mcp_frames = (
        _m_ve_gemini_robin_payload._robin_build_execute_remote_tools_result_frames(
            [
                {
                    "tool_call_id": "call_mcp_read_1",
                    "name": "read",
                    "_orig_call_name": "execute_mcp",
                    "_mcp_tool": "read",
                    "output": "file content line",
                    "_spliced_user_notice": notice,
                }
            ]
        )
    )
    assert len(mcp_frames) == 1
    assert b"--- [Harness Notice] ---" in mcp_frames[0]
    assert b"harness_user_notice" not in mcp_frames[0]

    # 4e. execute_mcp shell fallback via item['name']='bash' and prefixed shell tools stay on top-level harness_user_notice
    bash_fb_proj = _m_ve_gemini_robin_payload._robin_project_tool_result_dict(
        {
            "_orig_call_name": "execute_mcp",
            "name": "bash",
            "output": "ok\n[exit code: 0]",
            "_spliced_user_notice": notice,
        }
    )
    assert notice in str(bash_fb_proj.get("harness_user_notice") or "")
    assert "--- [Harness Notice] ---" not in str(bash_fb_proj.get("output") or "")
    for pref_item in (
        {
            "_orig_call_name": "execute_mcp",
            "_mcp_tool": "veh:bash",
            "output": "ok\n[exit code: 0]",
            "_spliced_user_notice": notice,
        },
        {
            "_orig_call_name": "execute_mcp",
            "name": "client:run_command",
            "output": "ok\n[exit code: 0]",
            "_spliced_user_notice": notice,
        },
        {
            "_orig_call_name": "execute_mcp",
            "_mcp_tool": "custom_mcp__abc:bash",
            "output": "ok\n[exit code: 0]",
            "_spliced_user_notice": notice,
        },
    ):
        pref_proj = _m_ve_gemini_robin_payload._robin_project_tool_result_dict(
            pref_item
        )
        assert notice in str(pref_proj.get("harness_user_notice") or "")
        assert "--- [Harness Notice] ---" not in str(pref_proj.get("output") or "")

    # 5. Generic else branch: clean output + top-level harness_user_notice
    else_proj = _m_ve_gemini_robin_payload._robin_project_tool_result_dict(
        {
            "_orig_call_name": "custom_tool",
            "output": "custom result",
            "_spliced_user_notice": notice,
        }
    )
    assert notice in str(else_proj.get("harness_user_notice") or "")
    assert "--- [Harness Notice] ---" not in str(else_proj.get("output") or "")

    # 6. list_mcp exempt from harness_user_notice
    list_proj = _m_ve_gemini_robin_payload._robin_project_tool_result_dict(
        {
            "_orig_call_name": "list_mcp",
            "output": {"servers": []},
            "_spliced_user_notice": notice,
        }
    )
    assert "harness_user_notice" not in list_proj

    # 7. Protobuf round-trip preserves harness_user_notice
    frames = _m_ve_gemini_robin_payload._robin_build_execute_remote_tools_result_frames(
        [
            {
                "tool_call_id": "call_struct_1",
                "name": "run_command",
                "_orig_call_name": "run_command",
                "_orig_args": {"CommandLine": "echo ok", "Cwd": "/tmp"},
                "output": "ok\n[exit code: 0]",
                "_spliced_user_notice": notice,
            }
        ]
    )
    assert len(frames) == 1
    assert b"harness_user_notice" in frames[0]

    # 8. All three MCP descriptions declare rule (4) for harness_user_notice
    std_desc = _m_ve_gemini_robin_tool_ledger._robin_build_dsh_mcp_description(
        "", local_tool_names=["read", "wait_agent"]
    )
    ptc_desc = _m_ve_gemini_robin_tool_ledger._robin_build_dsh_mcp_description(
        "", local_tool_names=["run_code"]
    )
    min_desc = _m_ve_gemini_robin_tool_ledger._robin_build_dsh_mcp_description(
        "", local_tool_names=["bash"]
    )
    for mode_name, desc in (
        ("standard", std_desc),
        ("ptc", ptc_desc),
        ("minimal", min_desc),
    ):
        assert "(4)" in desc and "harness_user_notice" in desc, (
            f"{mode_name} MCP description must declare rule (4) for harness_user_notice"
        )
        assert "--- [Harness Notice] ---" in desc, (
            f"{mode_name} MCP description must reference --- [Harness Notice] ---"
        )
    assert "(5) `wait_agent`" in std_desc


@selftest("gemini.robin", inline=True)
def test_repeated_human_steer_preserves_count_signal() -> None:
    """Repeated identical human steers preserve repeat count while system/subagent blocks deduplicate silently."""
    pending: list[dict[str, object]] = [
        {"id": "call_steer_1", "name": "read", "_orig_call_name": "read"}
    ]
    base_msgs: list[dict[str, object]] = [
        {"role": "assistant", "content": "", "tool_calls": [{"id": "call_steer_1"}]},
        {
            "role": "tool",
            "tool_call_id": "call_steer_1",
            "name": "read",
            "content": "ok",
        },
    ]

    # 1. 7 identical human steers -> "(user repeated 7x)"
    steer_text = "Stop immediately and answer me"
    msgs_7 = base_msgs + [{"role": "user", "content": steer_text} for _ in range(7)]
    out_7 = _m_ve_gemini_robin_actor._robin_extract_delta_tool_outputs(
        msgs_7, pending_tool_calls=pending
    )
    assert len(out_7) == 1
    notice_7 = str(out_7[0].get("_spliced_user_notice") or "")
    assert f"{steer_text} (user repeated 7x)" == notice_7, (
        f"Expected repeated count annotation, got: {notice_7!r}"
    )

    # 2. Single human steer -> no count suffix
    msgs_1 = [*base_msgs, {"role": "user", "content": steer_text}]
    out_1 = _m_ve_gemini_robin_actor._robin_extract_delta_tool_outputs(
        msgs_1, pending_tool_calls=pending
    )
    assert str(out_1[0].get("_spliced_user_notice") or "") == steer_text

    # 3. Repeated multiline <system-reminder> and <subagent-settled> deduplicate silently
    sys_rem = "<system-reminder>\nline 1\nline 2\n</system-reminder>"
    sub_set = '<subagent-settled agent="w1">\ndone\n</subagent-settled>'
    msgs_sys = [
        *base_msgs,
        {"role": "user", "content": sys_rem},
        {"role": "user", "content": sys_rem},
        {"role": "user", "content": sub_set},
        {"role": "user", "content": sub_set},
    ]
    out_sys = _m_ve_gemini_robin_actor._robin_extract_delta_tool_outputs(
        msgs_sys, pending_tool_calls=pending
    )
    notice_sys = str(out_sys[0].get("_spliced_user_notice") or "")
    assert "user repeated" not in notice_sys
    assert notice_sys.count("<system-reminder>") == 1
    assert notice_sys.count("<subagent-settled") == 1

    # 4. seen_turn_boundary job notices deduplicate silently
    job_notice = "[Background job j_1 finished with exit code 0]"
    turn_boundary_msg = (
        "<system-reminder>\nCurrent working directory: /tmp\n</system-reminder>\n"
        f"{job_notice}"
    )
    msgs_tb = [
        *base_msgs,
        {"role": "user", "content": turn_boundary_msg},
        {"role": "user", "content": job_notice},
    ]
    out_tb = _m_ve_gemini_robin_actor._robin_extract_delta_tool_outputs(
        msgs_tb, pending_tool_calls=pending
    )
    notice_tb = str(out_tb[0].get("_spliced_user_notice") or "")
    assert "user repeated" not in notice_tb


@selftest("gemini.robin", inline=True)
def test_spliced_notice_debug_observability_and_cleanup() -> None:
    """Debug events record privacy-safe continuation lengths and ERT outbound previews with retry/cleanup hygiene."""

    async def _run() -> None:
        captured_debug: list[tuple[str, dict[str, object]]] = []
        captured_tool_events: list[dict[str, object]] = []
        orig_debug_fn = _m_ve_gemini_common_flight_recorder._gemini_debug_log_event
        orig_tool_ev_fn = _m_ve_gemini_common_flight_recorder._emit_tool_call_event
        orig_open_ert = (
            _m_ve_gemini_robin_turn_reconcile._robin_open_execute_remote_tools_stream
        )

        def _cap_debug(
            _sess_id: str, event_type: str, payload: dict[str, object]
        ) -> None:
            captured_debug.append((event_type, dict(payload)))

        def _cap_tool_ev(_sess_id: str, **kwargs: object) -> None:
            captured_tool_events.append(dict(kwargs))

        class _FlakyErtResp:
            status = 200
            keep_open = True

            def __init__(self, *, fail: bool = False) -> None:
                self.fail = fail
                self.sent_frames: list[bytes] = []

            async def send_grpc_frames(
                self, frames: list[bytes], *, end_stream: bool = False
            ) -> None:
                _ = end_stream
                if self.fail:
                    raise OSError("transient send error")
                self.sent_frames.extend(frames)

            def release(self) -> None:
                return None

            async def arelease(self, *, reset: bool = True) -> None:
                _ = reset
                return None

        open_calls = 0

        async def _fake_open_ert(
            *_args: object, **_kwargs: object
        ) -> tuple[object, object]:
            nonlocal open_calls
            open_calls += 1
            # 1st reconnect during flush #1 still fails so flush #1 emits ok=False;
            # 2nd reconnect during flush #2 succeeds so retry emits ok=True.
            return _FlakyErtResp(fail=(open_calls == 1)), _sw_EmptyAsyncIter()

        _ve_patch_global("_gemini_debug_log_event", _cap_debug)
        _ve_patch_global("_emit_tool_call_event", _cap_tool_ev)
        _ve_patch_global("_robin_open_execute_remote_tools_stream", _fake_open_ert)
        actor: _m_ve_gemini_robin_actor._RobinRunActor | None = None
        try:
            ert_resp = _FlakyErtResp(fail=True)
            actor = _sw_make_test_actor(
                run_id="run_obs_1",
                conv_id="conv_obs_1",
                execution_state="WAITING_TOOLS",
                attachment_state="TOOL_HANDOFF",
                ert_response=ert_resp,
            )
            actor.decoder.pending_tool_calls = [
                {
                    "id": "call_obs_1",
                    "name": "read",
                    "_orig_call_name": "read",
                    "_source": "ert",
                }
            ]
            steer_raw = "Please pause\nand   check   this   urgent   steer"
            messages: list[dict[str, object]] = [
                {
                    "role": "assistant",
                    "content": "",
                    "tool_calls": [{"id": "call_obs_1"}],
                },
                {
                    "role": "tool",
                    "tool_call_id": "call_obs_1",
                    "name": "read",
                    "content": "file content",
                },
                {"role": "user", "content": steer_raw},
            ]
            # submit_tool_results attempts flush twice on transient failure:
            # 1st attempt fails (ok=False), 2nd attempt succeeds (ok=True).
            res = await actor.submit_tool_results(messages)
            assert res == "ok"

            cont_events = [
                ev
                for ev in captured_tool_events
                if ev.get("phase") == "dsh_continuation_received"
            ]
            assert cont_events, "Expected dsh_continuation_received event"
            extra = cont_events[-1].get("extra")
            assert isinstance(extra, dict), (
                "dsh_continuation_received must include privacy-safe extra metadata"
            )
            assert extra.get("spliced_notice_len") == len(steer_raw)
            assert extra.get("pending_spliced_notices") == 0
            assert "spliced_notice_preview" not in extra
            assert steer_raw not in json.dumps(extra, ensure_ascii=False)

            ert_out_events = [
                payload
                for ev_type, payload in captured_debug
                if ev_type == "ert_outbound"
            ]
            assert len(ert_out_events) >= 2, (
                f"Expected failed + retry ert_outbound events, got {len(ert_out_events)}"
            )
            assert ert_out_events[0].get("ok") is False
            assert ert_out_events[1].get("ok") is True
            for payload in ert_out_events[:2]:
                assert payload.get("spliced_notice_len") == len(steer_raw), (
                    "ert_outbound must carry spliced_notice_len on both failure and retry"
                )
                assert (
                    payload.get("spliced_notice_preview")
                    == " ".join(steer_raw.split())[:80]
                )

            meta_map = getattr(actor, "_ert_frame_notice_meta", None)
            assert isinstance(meta_map, dict)
            assert len(meta_map) == 0, "Successful flush must pop frame notice metadata"

            # Verify _run_ert_cleanup clears any residual metadata
            meta_map[123456] = (5, "stale")
            await actor._run_ert_cleanup()
            assert len(meta_map) == 0
        finally:
            if actor is not None:
                await actor.aclose_ert_resources()
            _ve_patch_global("_gemini_debug_log_event", orig_debug_fn)
            _ve_patch_global("_emit_tool_call_event", orig_tool_ev_fn)
            _ve_patch_global("_robin_open_execute_remote_tools_stream", orig_open_ert)

    _sw_run_async_with_task_guard(
        _run(), test_id="test_spliced_notice_debug_observability_and_cleanup"
    )

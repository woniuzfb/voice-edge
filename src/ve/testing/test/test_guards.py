"""Self-tests for testing CLI capability parsing and resource/task/subprocess guards."""

from __future__ import annotations

import asyncio
import multiprocessing
import subprocess
import sys
import threading
import types
from typing import Any, ClassVar, cast

import ve.testing.cli as testing_cli
import ve.testing.harness.guards as guards
from ve.testing.registry import selftest


def _mp_block_until_eof(conn: Any) -> None:
    """Block a child process until the parent closes the pipe or terminates it."""
    try:
        conn.recv_bytes()
    except EOFError:
        pass
    finally:
        conn.close()


@selftest("testing", inline=False)
def test_cli_capability_empty_and_comma_fail_closed() -> None:
    """Verify --capability/--capabilities reject empty, comma-only, or unknown values with rc=2."""
    bad_argvs = [
        ["--list", "--capability", ""],
        ["--list", "--capabilities", ""],
        ["--list", "--capability", ","],
        ["--list", "--capabilities", " , "],
        ["--list", "--capability="],
        ["--list", "--capabilities=,"],
        ["--list", "--capability", "unknown_cap"],
    ]
    for argv in bad_argvs:
        rc = testing_cli.main(argv)
        assert rc == 2, f"Expected rc=2 for argv={argv!r}, got rc={rc}"


@selftest("testing", inline=False)
def test_cli_capability_repeated_flags_union() -> None:
    """Verify repeated --capability/--capabilities flags merge as a deduplicated union."""
    opts = testing_cli._parse_cli_args(
        ["--capability", "network", "--capability", "browser"]
    )
    assert opts["capabilities"] == {"network", "browser"}, (
        f"Expected union {{'network', 'browser'}}, got {opts['capabilities']!r}"
    )

    opts2 = testing_cli._parse_cli_args(
        ["--capabilities=network", "--capability", "browser,network"]
    )
    assert opts2["capabilities"] == {"network", "browser"}, (
        f"Expected deduplicated union {{'network', 'browser'}}, got {opts2['capabilities']!r}"
    )


@selftest("testing", inline=False)
def test_resource_snapshot_detects_leaked_multiprocessing_child() -> None:
    """Verify capture_resource_snapshot/assert_resource_delta_zero detect leaked multiprocessing children."""
    ctx = multiprocessing.get_context("spawn")
    read_conn, write_conn = ctx.Pipe(duplex=False)
    snap = guards.capture_resource_snapshot()
    proc = ctx.Process(target=_mp_block_until_eof, args=(read_conn,))
    proc.start()
    read_conn.close()
    try:
        assert proc.is_alive(), "Expected spawned child process to be alive"
        leaked_error: AssertionError | None = None
        try:
            guards.assert_resource_delta_zero(
                snap, test_id="mp_leak_case", grace_seconds=0.05
            )
        except AssertionError as exc:
            leaked_error = exc
        assert leaked_error is not None, (
            "Expected assert_resource_delta_zero to raise AssertionError for leaked multiprocessing child"
        )
        assert (
            "process" in str(leaked_error).lower()
            or "child" in str(leaked_error).lower()
        ), f"Unexpected leak error message: {leaked_error}"
        assert not proc.is_alive(), (
            "Expected assert_resource_delta_zero to terminate leaked multiprocessing child before raising"
        )
    finally:
        write_conn.close()
        proc.join(timeout=5.0)
        if proc.is_alive():
            proc.terminate()
            proc.join(timeout=2.0)


@selftest("testing", inline=False)
def test_tracked_subprocess_guard_reentrant_and_cross_thread_error() -> None:
    """Verify tracked_subprocess_guard supports same-thread reentrancy and rejects cross-thread entry."""
    raw_guard = getattr(guards, "tracked_subprocess_guard", None)
    assert callable(raw_guard), "guards.tracked_subprocess_guard must exist"
    guard_factory: Any = raw_guard

    orig_init = subprocess.Popen.__init__
    entered = threading.Event()
    release_main = threading.Event()
    worker_errors: list[BaseException] = []

    def _worker() -> None:
        entered.wait(timeout=5.0)
        try:
            with guard_factory():
                pass
        except BaseException as exc:
            worker_errors.append(exc)
        finally:
            release_main.set()

    thread = threading.Thread(target=_worker, name="test-guard-cross-thread")
    thread.start()
    try:
        with guard_factory():
            assert subprocess.Popen.__init__ is not orig_init
            # Same-thread nested reentrancy must succeed
            with guard_factory():
                entered.set()
                assert release_main.wait(timeout=5.0), "Worker thread did not finish"
            # Outer guard still active; patch must still be installed
            assert subprocess.Popen.__init__ is not orig_init
    finally:
        entered.set()
        thread.join(timeout=5.0)

    assert subprocess.Popen.__init__ is orig_init, (
        "subprocess.Popen.__init__ was not restored after outermost guard exit"
    )
    assert len(worker_errors) == 1 and isinstance(worker_errors[0], RuntimeError), (
        f"Expected cross-thread entry to raise RuntimeError, got {worker_errors!r}"
    )


@selftest("testing", inline=False)
def test_tracked_subprocess_guard_detects_and_cleans_leaked_popen() -> None:
    """Verify tracked_subprocess_guard detects leaked Popen, restores patch in finally, and cleans up."""
    raw_guard = getattr(guards, "tracked_subprocess_guard", None)
    assert callable(raw_guard), "guards.tracked_subprocess_guard must exist"
    guard_factory: Any = raw_guard

    orig_init = subprocess.Popen.__init__
    leaked_proc: subprocess.Popen[bytes] | None = None
    leak_exc: AssertionError | None = None

    try:
        with guard_factory():
            leaked_proc = subprocess.Popen(
                [sys.executable, "-c", "import sys; sys.stdin.read()"],
                stdin=subprocess.PIPE,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
            )
    except AssertionError as exc:
        leak_exc = exc
    finally:
        if leaked_proc is not None:
            for stream in (leaked_proc.stdin, leaked_proc.stdout, leaked_proc.stderr):
                if stream is not None:
                    try:
                        stream.close()
                    except Exception:
                        pass

    assert leak_exc is not None, (
        "Expected tracked_subprocess_guard to raise AssertionError for leaked Popen"
    )
    assert leaked_proc is not None and leaked_proc.poll() is not None, (
        "Expected tracked_subprocess_guard to terminate/clean up leaked Popen"
    )
    assert subprocess.Popen.__init__ is orig_init, (
        "Expected subprocess.Popen.__init__ to be restored even after leak AssertionError"
    )

    # Guard must remain usable for subsequent serial test cases
    with guard_factory():
        pass
    assert subprocess.Popen.__init__ is orig_init


@selftest("testing", inline=False)
def test_async_task_guard_captures_stack_cancels_and_raises() -> None:
    """Verify run_async_with_task_guard and async_task_guard detect delta task leaks and clean them up."""
    raw_run_guard = getattr(guards, "run_async_with_task_guard", None)
    raw_ctx_guard = getattr(guards, "async_task_guard", None)
    assert callable(raw_run_guard), "guards.run_async_with_task_guard must exist"
    assert callable(raw_ctx_guard), "guards.async_task_guard must exist"
    run_guard: Any = raw_run_guard
    ctx_guard: Any = raw_ctx_guard

    leaked_holder: list[asyncio.Task[Any]] = []

    async def _leak_coro() -> None:
        never_set = asyncio.Event()

        async def _dangling_worker() -> None:
            await never_set.wait()

        task = asyncio.create_task(_dangling_worker(), name="dangling_test_worker")
        leaked_holder.append(task)
        await asyncio.sleep(0)

    leak_exc: AssertionError | None = None
    try:
        run_guard(_leak_coro())
    except AssertionError as exc:
        leak_exc = exc

    assert leak_exc is not None, (
        "Expected run_async_with_task_guard to raise AssertionError on leaked task"
    )
    assert "dangling_test_worker" in str(leak_exc), (
        f"Expected leaked task name in diagnostic message: {leak_exc}"
    )
    assert "_dangling_worker" in str(leak_exc), (
        f"Expected stack frame diagnostic in message: {leak_exc}"
    )
    assert leaked_holder and leaked_holder[0].done(), (
        "Expected leaked task to be cancelled and awaited before raising"
    )

    # Verify async_task_guard ignores pre-existing baseline tasks
    async def _baseline_check() -> None:
        stop_ev = asyncio.Event()

        async def _baseline_worker() -> None:
            await stop_ev.wait()

        base_task = asyncio.create_task(_baseline_worker(), name="baseline_worker")
        await asyncio.sleep(0)
        try:
            async with ctx_guard():
                pass
            assert not base_task.done(), "Baseline task must not be cancelled by guard"
        finally:
            stop_ev.set()
            await base_task

    asyncio.run(_baseline_check())


@selftest("testing", inline=False)
def test_cleanup_loaded_business_state_lazy_without_importing() -> None:
    """Verify cleanup_loaded_business_state cleans h2_mux/actor registries lazily without importing."""
    h2_name = "ve.gemini.robin.h2_mux"
    actor_name = "ve.gemini.robin.actor"
    orig_h2 = sys.modules.pop(h2_name, None)
    orig_actor = sys.modules.pop(actor_name, None)
    try:
        # Must not import modules that are not currently loaded
        guards.cleanup_loaded_business_state()
        assert h2_name not in sys.modules, f"{h2_name} must not be lazily imported"
        assert actor_name not in sys.modules, (
            f"{actor_name} must not be lazily imported"
        )

        # Inject lightweight fake modules to verify cleanup hooks
        close_called: list[bool] = []
        cancelled_tasks: list[str] = []

        class _FakeTask:
            def __init__(self, label: str) -> None:
                self._label = label
                self._done = False

            def done(self) -> bool:
                return self._done

            def cancel(self) -> bool:
                cancelled_tasks.append(self._label)
                self._done = True
                return True

        class _FakeMuxClass:
            _LIVE_MUXES: ClassVar[set[Any]] = {"mux1"}
            _LIVE_RELEASE_TASKS: ClassVar[set[Any]] = {_FakeTask("rel1")}

            @classmethod
            def close_all_live_nowait(cls) -> None:
                close_called.append(True)

        class _FakeActorClass:
            _LIVE_ERT_CLEANUP_TASKS: ClassVar[set[Any]] = {_FakeTask("ert1")}

        fake_h2: Any = types.ModuleType(h2_name)
        fake_h2._RobinHTTP2Mux = _FakeMuxClass
        fake_h2._ROBIN_HTTP2_MUXES = {"k": "v"}

        fake_actor: Any = types.ModuleType(actor_name)
        fake_actor._RobinRunActor = _FakeActorClass

        sys.modules[h2_name] = fake_h2
        sys.modules[actor_name] = fake_actor

        guards.cleanup_loaded_business_state()

        assert close_called == [True], (
            "Expected _RobinHTTP2Mux.close_all_live_nowait() to be called"
        )
        assert fake_h2._ROBIN_HTTP2_MUXES == {}, (
            "Expected _ROBIN_HTTP2_MUXES to be cleared"
        )
        assert _FakeMuxClass._LIVE_MUXES == set(), "Expected _LIVE_MUXES to be cleared"
        assert _FakeMuxClass._LIVE_RELEASE_TASKS == set(), (
            "Expected _LIVE_RELEASE_TASKS to be cleared"
        )
        assert _FakeActorClass._LIVE_ERT_CLEANUP_TASKS == set(), (
            "Expected _LIVE_ERT_CLEANUP_TASKS to be cleared"
        )
        assert "ert1" in cancelled_tasks, (
            "Expected pending _LIVE_ERT_CLEANUP_TASKS entry to be cancelled"
        )
    finally:
        if orig_h2 is None:
            sys.modules.pop(h2_name, None)
        else:
            sys.modules[h2_name] = orig_h2
        if orig_actor is None:
            sys.modules.pop(actor_name, None)
        else:
            sys.modules[actor_name] = orig_actor


@selftest("testing", inline=False)
def test_cleanup_loaded_business_state_clears_robin_parked_registry() -> None:
    """Verify cleanup_loaded_business_state empties a _RobinParkedRegistry on ve.gemini.robin.state."""
    from ve.gemini.common.contracts import RobinRunActorProtocol
    from ve.gemini.common.models import _RobinParkedRegistry

    class _FakeRun:
        run_id: str = "run_guard_0001"

    class _FakeParkedActor:
        run = _FakeRun()

    state_name = "ve.gemini.robin.state"
    orig_state = sys.modules.get(state_name)
    reg = _RobinParkedRegistry()
    actor = cast(RobinRunActorProtocol, _FakeParkedActor())
    reg.park(actor, ("sid_guard_1", "boot_guard_1"))
    assert len(reg) > 0 and "sid_guard_1" in reg and "run::run_guard_0001" in reg

    fake_state = types.ModuleType(state_name)
    fake_state.__dict__["_ROBIN_PARKED_STREAMS"] = reg
    sys.modules[state_name] = fake_state
    try:
        guards.cleanup_loaded_business_state()
        assert len(reg) == 0, (
            f"Expected _RobinParkedRegistry to be empty, got {len(reg)}"
        )
        assert not reg, "Expected _RobinParkedRegistry to be falsy after cleanup"
        assert reg.unique_actors() == [], "Expected no remaining parked actors"
        assert "sid_guard_1" not in reg
        assert "run::run_guard_0001" not in reg
    finally:
        if orig_state is None:
            sys.modules.pop(state_name, None)
        else:
            sys.modules[state_name] = orig_state


@selftest("testing", inline=False)
def test_cli_parallel_jobs_and_repeated_determinism() -> None:
    """Verify -j/--jobs parsing, worker env propagation, and deterministic repeated -j 2 runs."""
    import contextlib
    import io

    for bad_argv in (
        ["--list", "-j", "0"],
        ["--list", "--jobs", "-2"],
        ["--list", "--jobs=abc"],
        ["--list", "-j"],
    ):
        err_buf = io.StringIO()
        with contextlib.redirect_stderr(err_buf):
            rc = testing_cli.main(bad_argv)
        assert rc == 2, f"Expected rc=2 for bad_argv={bad_argv!r}, got rc={rc}"

    opts = testing_cli._parse_cli_args(["-j", "2"])
    assert opts["jobs"] == 2
    opts2 = testing_cli._parse_cli_args(["--jobs=4"])
    assert opts2["jobs"] == 4

    repo_root = testing_cli.resolve_repo_root()
    cmd, env = testing_cli._build_subprocess_cmd_and_env(
        ["test_chunk_text"],
        repo_root=repo_root,
        granted_caps=set(),
        in_fresh_process=False,
        disable_debug_symlink=True,
    )
    assert env.get("VE_TESTING_SKIP_ARTIFACT_BUILD") == "1"
    assert env.get("_VE_TESTING_DISABLE_DEBUG_SYMLINK") == "1"
    assert "VE_TESTING_IN_FRESH_PROCESS" not in env
    if sys.dont_write_bytecode:
        assert "-B" in cmd

    outputs: list[str] = []
    for run_idx in range(2):
        out_buf = io.StringIO()
        err_buf = io.StringIO()
        with (
            contextlib.redirect_stdout(out_buf),
            contextlib.redirect_stderr(err_buf),
        ):
            rc = testing_cli.main(["--domain", "audio", "-j", "2"])
        assert rc == 0, (
            f"Expected rc=0 for --domain audio -j 2 run #{run_idx + 1}, "
            f"got rc={rc}, stderr={err_buf.getvalue()!r}"
        )
        summary_lines = [
            ln.strip()
            for ln in out_buf.getvalue().splitlines()
            if ln.strip().startswith("ve.testing.cli:")
        ]
        assert summary_lines, f"Missing summary line in output: {out_buf.getvalue()!r}"
        outputs.append(summary_lines[-1])

    assert outputs[0] == outputs[1], (
        f"Expected deterministic repeated -j 2 summaries, got {outputs!r}"
    )

from __future__ import annotations

import os
import subprocess
import sys
import tempfile
from pathlib import Path

from ve.lifecycle.runtime import (
    AppRuntime,
    create_runtime,
    get_default_runtime,
    set_default_runtime,
)
from ve.testing.harness.dual_mode import (
    assert_dual_mode_equal,
    run_candidate_snippet,
)
from ve.testing.registry import selftest


@selftest(domain="lifecycle", inline=False)
def test_runtime_owns_shared_instances() -> None:
    """AppRuntime owns isolated store, relay waiters, and parked-stream registry."""
    from ve.gemini.common.models import _RobinParkedRegistry
    from ve.gemini.common.store import _GeminiDshStore, get_dsh_store
    from ve.lifecycle.service import bootstrap_singlefile_compat
    import ve.gemini.robin.relay_client as rc
    import ve.gemini.robin.state as rs

    prev_rt = get_default_runtime()
    prev_waiters = rc._RELAY_HTTP_WAITERS
    prev_lock = rs._ROBIN_PARKED_STREAMS_LOCK
    prev_streams = rs._ROBIN_PARKED_STREAMS
    with tempfile.TemporaryDirectory(prefix="ve_rt_test_") as tmp:
        tmp_db = Path(tmp) / "state.sqlite3"
        rt = create_runtime(dsh_store=_GeminiDshStore(tmp_db))
        try:
            assert isinstance(rt, AppRuntime)
            assert isinstance(rt.stream_registry.streams, _RobinParkedRegistry)
            set_default_runtime(rt)
            bound = bootstrap_singlefile_compat(force_new=False)
            assert bound is rt
            assert get_dsh_store() is rt.dsh_store
            assert rc._RELAY_HTTP_WAITERS is rt.relay_coordinator._waiters
            assert rs._ROBIN_PARKED_STREAMS_LOCK is rt.stream_registry.lock
            assert rs._ROBIN_PARKED_STREAMS is rt.stream_registry.streams
        finally:
            set_default_runtime(prev_rt)
            rc._RELAY_HTTP_WAITERS = prev_waiters
            rs._ROBIN_PARKED_STREAMS_LOCK = prev_lock
            rs._ROBIN_PARKED_STREAMS = prev_streams


@selftest(domain="lifecycle", inline=False)
def test_modular_import_zero_auto_wiring() -> None:
    """Importing modular runtime/store modules in a clean process performs zero auto-wiring."""
    env = os.environ.copy()
    env.pop("PYTHONPATH", None)
    code = (
        "import ve.lifecycle.runtime as rt\n"
        "import ve.gemini.common.store as st\n"
        "assert rt.get_default_runtime() is None, 'modular import auto-wired runtime'\n"
        "assert st._GEMINI_DSH_STORE is None, 'modular import bare-instantiated store'\n"
        "print('OK')\n"
    )
    proc = subprocess.run(
        [sys.executable, "-P", "-c", code],
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc.returncode == 0, f"stdout={proc.stdout}\nstderr={proc.stderr}"
    assert "OK" in proc.stdout


@selftest(domain="lifecycle", inline=False, tags=("artifact",))
def test_singlefile_compat_shared_references_and_asgi_app() -> None:
    """Verify AppRuntime shared references and ASGI app wiring in both source and candidate modes."""

    def _source_check() -> dict[str, bool]:
        from ve.gemini.common.store import _GeminiDshStore, get_dsh_store
        from ve.lifecycle.service import app, bootstrap_singlefile_compat
        import ve.gemini.robin.relay_client as rc
        import ve.gemini.robin.state as rs

        prev_rt = get_default_runtime()
        prev_waiters = rc._RELAY_HTTP_WAITERS
        prev_lock = rs._ROBIN_PARKED_STREAMS_LOCK
        prev_streams = rs._ROBIN_PARKED_STREAMS
        with tempfile.TemporaryDirectory(prefix="ve_dual_rt_") as tmp:
            rt = create_runtime(dsh_store=_GeminiDshStore(Path(tmp) / "state.sqlite3"))
            try:
                set_default_runtime(rt)
                bound = bootstrap_singlefile_compat(force_new=False)
                return {
                    "app_present": app is not None,
                    "runtime_present": bound is not None,
                    "store_same_ref": get_dsh_store() is bound.dsh_store,
                    "waiters_same_ref": rc._RELAY_HTTP_WAITERS
                    is bound.relay_coordinator._waiters,
                    "lock_same_ref": rs._ROBIN_PARKED_STREAMS_LOCK
                    is bound.stream_registry.lock,
                    "streams_same_ref": rs._ROBIN_PARKED_STREAMS
                    is bound.stream_registry.streams,
                }
            finally:
                set_default_runtime(prev_rt)
                rc._RELAY_HTTP_WAITERS = prev_waiters
                rs._ROBIN_PARKED_STREAMS_LOCK = prev_lock
                rs._ROBIN_PARKED_STREAMS = prev_streams

    candidate_snippet = """
rt = ve._DEFAULT_RUNTIME
return {
    "app_present": ve.app is not None,
    "runtime_present": rt is not None,
    "store_same_ref": (
        ve._GEMINI_DSH_STORE is rt.dsh_store and ve.get_dsh_store() is rt.dsh_store
    ),
    "waiters_same_ref": ve._RELAY_HTTP_WAITERS is rt.relay_coordinator._waiters,
    "lock_same_ref": ve._ROBIN_PARKED_STREAMS_LOCK is rt.stream_registry.lock,
    "streams_same_ref": ve._ROBIN_PARKED_STREAMS is rt.stream_registry.streams,
}
"""
    src_res, cand_res = assert_dual_mode_equal(_source_check, candidate_snippet)
    assert all(src_res.values()), f"Unexpected source result: {src_res}"
    assert all(cand_res.values()), f"Unexpected candidate result: {cand_res}"


@selftest(domain="lifecycle", inline=False, tags=("artifact",))
def test_direct_run_self_tests_db_isolation_contract() -> None:
    """Direct voice_edge.run_self_tests() isolates DB state and restores store/runtime/env."""
    snippet = """
import sqlite3

orig_store = ve._GEMINI_DSH_STORE
orig_rt_store = ve._DEFAULT_RUNTIME.dsh_store
orig_env = ve.os.environ.get("VE_GEMINI_STATE_DB")
assert orig_store is orig_rt_store
assert orig_env, "Expected VE_GEMINI_STATE_DB to be set"

with sqlite3.connect(orig_env) as conn:
    conn.execute("CREATE TABLE IF NOT EXISTS selftest_isolation_sentinel (k TEXT PRIMARY KEY, v TEXT)")
    conn.execute("INSERT OR REPLACE INTO selftest_isolation_sentinel (k, v) VALUES ('probe', 'intact')")
    conn.commit()

ve.run_self_tests()

with sqlite3.connect(orig_env) as conn:
    row = conn.execute("SELECT v FROM selftest_isolation_sentinel WHERE k = 'probe'").fetchone()

return {
    "store_restored": ve._GEMINI_DSH_STORE is orig_store,
    "runtime_store_restored": ve._DEFAULT_RUNTIME.dsh_store is orig_rt_store,
    "env_restored": ve.os.environ.get("VE_GEMINI_STATE_DB") == orig_env,
    "sentinel_intact": row == ("intact",),
}
"""
    res = run_candidate_snippet(snippet, timeout=120.0)
    assert res == {
        "store_restored": True,
        "runtime_store_restored": True,
        "env_restored": True,
        "sentinel_intact": True,
    }, res

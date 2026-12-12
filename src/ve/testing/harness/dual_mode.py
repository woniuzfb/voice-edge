from __future__ import annotations

import json
import os
import subprocess
import sys
import tempfile
from pathlib import Path
from typing import Any, Callable

from ve.core.paths import resolve_repo_root


def candidate_voice_edge_path(repo_root: Path | None = None) -> Path:
    """Return the fixed test-mode single-file candidate voice_edge.py path."""
    root = resolve_repo_root() if repo_root is None else repo_root.resolve()
    return root / "test" / "voice_edge.py"


def candidate_manifest_path(repo_root: Path | None = None) -> Path:
    """Return the fixed sidecar manifest JSON path for the test-mode candidate."""
    root = resolve_repo_root() if repo_root is None else repo_root.resolve()
    return root / "test" / "voice_edge.manifest.json"


def run_candidate_snippet(
    snippet: str,
    *,
    repo_root: Path | None = None,
    extra_env: dict[str, str] | None = None,
    timeout: float = 60.0,
) -> Any:
    """Execute a JSON-returning snippet against the isolated candidate voice_edge.py.

    Uses `python -P` with `cwd` switched to a clean empty temp directory and
    `PYTHONPATH=<candidate_dir>` so repository root cannot shadow the candidate.
    """
    candidate = candidate_voice_edge_path(repo_root)
    if not candidate.is_file():
        raise RuntimeError(f"Build candidate not found: {candidate}")

    with tempfile.TemporaryDirectory(prefix="ve_dual_mode_") as tmpdir:
        tmp_path = Path(tmpdir)
        empty_cwd = tmp_path / "cwd"
        empty_cwd.mkdir(parents=True, exist_ok=True)
        db_path = tmp_path / "gemini_dsh_state.sqlite3"
        cache_path = tmp_path / "robin_session_cache.json"

        wrapper = (
            "import json, sys\n"
            "from pathlib import Path\n"
            f"_expected = Path({str(candidate.resolve())!r}).resolve()\n"
            "import voice_edge as ve\n"
            "_actual = Path(ve.__file__).resolve()\n"
            "assert _actual == _expected, f'Expected {_expected}, got {_actual}'\n"
            "def _run(ve):\n"
            + "\n".join("    " + line for line in snippet.splitlines())
            + "\n"
            "_result = _run(ve)\n"
            "print('__VE_DUAL_JSON__:' + json.dumps(_result, sort_keys=True, ensure_ascii=False))\n"
        )

        env = os.environ.copy()
        env["PYTHONPATH"] = str(candidate.parent.resolve())
        env["VE_GEMINI_STATE_DB"] = str(db_path)
        env["VE_ROBIN_SESSION_CACHE_FILE"] = str(cache_path)
        if extra_env:
            env.update(extra_env)

        proc = subprocess.run(
            [sys.executable, "-P", "-c", wrapper],
            cwd=str(empty_cwd),
            env=env,
            capture_output=True,
            text=True,
            timeout=timeout,
            check=False,
        )
        if proc.returncode != 0:
            raise AssertionError(
                f"Candidate subprocess failed (rc={proc.returncode}):\n"
                f"STDOUT:\n{proc.stdout}\nSTDERR:\n{proc.stderr}"
            )
        marker = "__VE_DUAL_JSON__:"
        for line in reversed(proc.stdout.splitlines()):
            if line.startswith(marker):
                return json.loads(line[len(marker) :])
        raise AssertionError(
            f"Candidate subprocess did not emit JSON marker.\nSTDOUT:\n{proc.stdout}\nSTDERR:\n{proc.stderr}"
        )


def assert_dual_mode_equal(
    source_fn: Callable[[], Any],
    candidate_snippet: str,
    *,
    repo_root: Path | None = None,
    extra_env: dict[str, str] | None = None,
) -> tuple[Any, Any]:
    """Compare normalized JSON outputs of split source mode and bundled candidate mode."""
    source_raw = source_fn()
    source_norm = json.loads(json.dumps(source_raw, sort_keys=True, ensure_ascii=False))
    candidate_norm = run_candidate_snippet(
        candidate_snippet,
        repo_root=repo_root,
        extra_env=extra_env,
    )
    if source_norm != candidate_norm:
        raise AssertionError(
            "Dual-mode behavior mismatch:\n"
            f"  SOURCE   : {json.dumps(source_norm, sort_keys=True, ensure_ascii=False)}\n"
            f"  CANDIDATE: {json.dumps(candidate_norm, sort_keys=True, ensure_ascii=False)}"
        )
    return source_norm, candidate_norm

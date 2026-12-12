from __future__ import annotations

import os
import subprocess
import sys

from ve.core.paths import resolve_repo_root
from ve.testing.registry import selftest


def _run_live_script(
    script_name: str,
    *,
    extra_args: tuple[str, ...] = (),
    timeout_seconds: float = 300.0,
) -> subprocess.CompletedProcess[str]:
    repo_root = resolve_repo_root()
    script_path = repo_root / "test" / script_name
    if not script_path.is_file():
        raise AssertionError(f"Live probe script not found: {script_path}")
    env = dict(os.environ)
    env["PYTHONPATH"] = str(repo_root)
    return subprocess.run(
        [sys.executable, "-P", str(script_path), *extra_args],
        cwd=str(repo_root),
        env=env,
        capture_output=True,
        text=True,
        timeout=timeout_seconds,
        check=False,
    )


@selftest(
    "gemini.live",
    capabilities=("network", "credentials"),
    isolation="fresh-process",
    inline=False,
    tags=("live",),
)
def test_live_gemini_tool_flow_harness() -> None:
    proc = _run_live_script("gemini_tool_flow_harness.py")
    assert proc.returncode == 0, (
        f"gemini_tool_flow_harness failed (rc={proc.returncode}):\n"
        f"{proc.stdout[-800:]}\n{proc.stderr[-800:]}"
    )


@selftest(
    "gemini.live",
    capabilities=("network", "credentials"),
    isolation="in-process",
    inline=False,
    tags=("live",),
)
def test_live_gemini_action_card_probe() -> None:
    proc = _run_live_script(
        "gemini_action_card_probe.py",
        extra_args=("--label", "live-bash", "--tools", "bash"),
    )
    combined = f"{proc.stdout}\n{proc.stderr}"
    if proc.returncode != 0:
        raise AssertionError(
            f"gemini_action_card_probe failed (rc={proc.returncode}):\n{combined[-800:]}"
        )
    if "VERDICT: DISPATCHED" not in combined:
        raise AssertionError(
            "gemini_action_card_probe did not produce VERDICT: DISPATCHED "
            f"(treating NO_ACTION/CARD/LIST_ONLY as non-zero failure):\n{combined[-800:]}"
        )


@selftest(
    "gemini.live",
    capabilities=("network", "credentials"),
    isolation="in-process",
    inline=False,
    tags=("live",),
)
def test_live_gemini_title_race_harness() -> None:
    proc = _run_live_script(
        "gemini_title_race_harness.py",
        extra_args=("--order", "title-first"),
    )
    combined = f"{proc.stdout}\n{proc.stderr}"
    assert proc.returncode == 0 and "RESULT: PASS" in combined, (
        f"gemini_title_race_harness failed (rc={proc.returncode}):\n{combined[-800:]}"
    )


@selftest(
    "gemini.live",
    capabilities=("network", "credentials"),
    isolation="in-process",
    inline=False,
    tags=("live",),
)
def test_live_gemini_session_resume_harness() -> None:
    proc = _run_live_script("gemini_session_resume_harness.py")
    assert proc.returncode == 0, (
        f"gemini_session_resume_harness failed (rc={proc.returncode}):\n"
        f"{proc.stdout[-800:]}\n{proc.stderr[-800:]}"
    )

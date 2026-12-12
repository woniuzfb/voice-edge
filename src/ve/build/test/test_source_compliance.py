from __future__ import annotations

import os
import re
import subprocess
import sys
import tomllib
from pathlib import Path

from ve.build.bundle import _LEGACY_SCC_ALLOWLIST, _compute_sccs
from ve.core.paths import resolve_repo_root
from ve.testing.registry import selftest

_FORBIDDEN_HOME_PATH_RE = re.compile(r"/Users/[A-Za-z0-9_.-]+/")


@selftest("build", inline=False)
def test_source_tree_zero_scc_and_no_src_init() -> None:
    repo_root = resolve_repo_root()
    src_root = repo_root / "src"
    assert not (src_root / "__init__.py").exists(), (
        "src/__init__.py must never exist under src-layout"
    )
    assert _LEGACY_SCC_ALLOWLIST == frozenset(), (
        f"SCC allowlist must remain permanently empty: {_LEGACY_SCC_ALLOWLIST!r}"
    )
    sccs = _compute_sccs(src_root / "ve")
    assert sccs == [], f"Unexpected import cycles in src/ve/: {sccs!r}"


@selftest("build", inline=False)
def test_sanitized_fixtures_and_live_wrappers_compliance() -> None:
    repo_root = resolve_repo_root()
    fixtures_dir = repo_root / "src" / "ve" / "gemini" / "robin" / "test" / "fixtures"
    assert fixtures_dir.is_dir(), f"Missing sanitized fixtures dir: {fixtures_dir}"
    fixture_files = sorted(fixtures_dir.glob("*.json"))
    assert fixture_files, "Expected at least one sanitized JSON fixture"
    for fp in fixture_files:
        content = fp.read_text(encoding="utf-8")
        assert not _FORBIDDEN_HOME_PATH_RE.search(content), (
            f"Real home path leaked into fixture {fp.name}"
        )
        assert not re.search(r"\b20\d{2}-\d{2}-\d{2}\b", content), (
            f"Calendar date leaked into fixture {fp.name}"
        )

    live_dir = repo_root / "src" / "ve" / "gemini" / "test" / "live"
    assert live_dir.is_dir(), f"Missing live probe directory: {live_dir}"
    live_files = sorted(live_dir.glob("test_*.py"))
    assert live_files, "Expected consolidated live probe test module"
    for lp in live_files:
        text = lp.read_text(encoding="utf-8")
        assert not _FORBIDDEN_HOME_PATH_RE.search(text), (
            f"Real home path leaked into live wrapper {lp.name}"
        )


@selftest("build", inline=False)
def test_venv_editable_sync_and_gitignore_compliance() -> None:
    """Verify pyproject.toml editable config, synced .venv entry points, and .gitignore rules."""
    repo_root = resolve_repo_root()

    # 1. pyproject.toml scripts & hatchling dev-mode-dirs contract (exact 4 scripts)
    pyproject_data = tomllib.loads(
        (repo_root / "pyproject.toml").read_text(encoding="utf-8")
    )
    scripts = pyproject_data.get("project", {}).get("scripts", {})
    expected_scripts = {
        "ve": "voice_edge:main",
        "main": "voice_edge:main",
        "test": "ve.testing.cli:main",
        "build": "ve.build.bundle:main",
    }
    assert scripts == expected_scripts, (
        f"pyproject.toml [project.scripts] expected exact 4 entries {expected_scripts!r}, got {scripts!r}"
    )
    wheel_cfg = (
        pyproject_data.get("tool", {})
        .get("hatch", {})
        .get("build", {})
        .get("targets", {})
        .get("wheel", {})
    )
    dev_mode_dirs = wheel_cfg.get("dev-mode-dirs", [])
    assert "." in dev_mode_dirs and "src" in dev_mode_dirs, (
        f"pyproject.toml dev-mode-dirs must contain '.' and 'src', got {dev_mode_dirs!r}"
    )

    # 2. Clean subprocess without PYTHONPATH can import both ve (src/ve/) and voice_edge (root)
    env = os.environ.copy()
    env.pop("PYTHONPATH", None)
    probe_code = (
        "import ve, voice_edge\nprint(ve.__file__)\nprint(voice_edge.__file__)\n"
    )
    proc = subprocess.run(
        [sys.executable, "-P", "-c", probe_code],
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc.returncode == 0, (
        f"Clean python -P import failed (run `uv sync` to refresh .venv): "
        f"rc={proc.returncode}\nstdout={proc.stdout}\nstderr={proc.stderr}"
    )
    out_lines = [line.strip() for line in proc.stdout.splitlines() if line.strip()]
    assert len(out_lines) >= 2, f"Unexpected import probe output: {proc.stdout!r}"
    assert (
        Path(out_lines[0]).resolve().parent == (repo_root / "src" / "ve").resolve()
    ), f"ve.__file__ resolved outside src/ve/: {out_lines[0]!r}"
    assert Path(out_lines[1]).resolve() == (repo_root / "voice_edge.py").resolve(), (
        f"voice_edge.__file__ resolved outside repo root: {out_lines[1]!r}"
    )

    # 3. Console scripts .venv/bin/{test,build} exist and .venv/bin/install does NOT exist
    bin_dir = Path(sys.executable).parent
    test_script = bin_dir / "test"
    build_script = bin_dir / "build"
    install_script = bin_dir / "install"
    assert test_script.is_file(), f"Missing synced entry point script: {test_script}"
    assert build_script.is_file(), f"Missing synced entry point script: {build_script}"
    assert not install_script.exists(), (
        f"Removed entry point script must not exist: {install_script}"
    )
    test_script_text = test_script.read_text(encoding="utf-8")
    build_script_text = build_script.read_text(encoding="utf-8")
    assert "ve.testing.cli" in test_script_text and "main" in test_script_text, (
        f"Stale test entry point script at {test_script}: {test_script_text!r}"
    )
    assert "ve.build.bundle" in build_script_text and "main" in build_script_text, (
        f"Stale build entry point script at {build_script}: {build_script_text!r}"
    )

    # 4. .gitignore ignores /test/voice_edge.py and /test/voice_edge.manifest.json without ignoring tracked tests or src/ve/build/
    gitignore_lines = {
        line.strip()
        for line in (repo_root / ".gitignore").read_text(encoding="utf-8").splitlines()
        if line.strip() and not line.strip().startswith("#")
    }
    assert "/test/voice_edge.py" in gitignore_lines, (
        ".gitignore must contain '/test/voice_edge.py'"
    )
    assert "/test/voice_edge.manifest.json" in gitignore_lines, (
        ".gitignore must contain '/test/voice_edge.manifest.json'"
    )
    assert "/build/" not in gitignore_lines and "build/" not in gitignore_lines, (
        ".gitignore must not contain removed '/build/' or 'build/' entries"
    )

    # Verify via git check-ignore when inside a git worktree
    if (repo_root / ".git").exists():
        ign_cand = subprocess.run(
            ["git", "check-ignore", "test/voice_edge.py"],
            cwd=str(repo_root),
            capture_output=True,
            text=True,
            check=False,
        )
        assert ign_cand.returncode == 0, (
            f"Expected test/voice_edge.py to be ignored by git: "
            f"rc={ign_cand.returncode} stdout={ign_cand.stdout!r} stderr={ign_cand.stderr!r}"
        )
        ign_tracked_test = subprocess.run(
            ["git", "check-ignore", "test/robin_step_and_wait_agent_test.py"],
            cwd=str(repo_root),
            capture_output=True,
            text=True,
            check=False,
        )
        assert ign_tracked_test.returncode == 1, (
            f"Expected tracked test/robin_step_and_wait_agent_test.py NOT to be ignored: "
            f"rc={ign_tracked_test.returncode} stdout={ign_tracked_test.stdout!r} stderr={ign_tracked_test.stderr!r}"
        )
        ign_src = subprocess.run(
            ["git", "check-ignore", "src/ve/build/bundle.py"],
            cwd=str(repo_root),
            capture_output=True,
            text=True,
            check=False,
        )
        assert ign_src.returncode == 1, (
            f"Expected src/ve/build/bundle.py NOT to be ignored by git: "
            f"rc={ign_src.returncode} stdout={ign_src.stdout!r} stderr={ign_src.stderr!r}"
        )


@selftest(domain="build", inline=False)
def test_testing_cli_capability_and_keyword_filters() -> None:
    """Verify --capability/--capabilities aliases, -k module_name matching, and removed --target rejection."""
    repo_root = resolve_repo_root()
    test_script = Path(sys.executable).parent / "test"
    assert test_script.is_file(), f"Missing synced entry point script: {test_script}"

    for flag in ("--capabilities", "--capability"):
        proc = subprocess.run(
            [str(test_script), "--list", flag, "network"],
            cwd=str(repo_root),
            capture_output=True,
            text=True,
            check=False,
        )
        assert proc.returncode == 0, (
            f"`test --list {flag} network` failed: rc={proc.returncode}\n"
            f"stdout={proc.stdout}\nstderr={proc.stderr}"
        )
        assert "Total:" in proc.stdout, (
            f"Expected Total summary for {flag}: {proc.stdout!r}"
        )

    proc_kw = subprocess.run(
        [str(test_script), "--list", "-k", "test_source_compliance"],
        cwd=str(repo_root),
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc_kw.returncode == 0, (
        f"`test --list -k test_source_compliance` failed: rc={proc_kw.returncode}\n"
        f"stdout={proc_kw.stdout}\nstderr={proc_kw.stderr}"
    )
    assert "test_venv_editable_sync_and_gitignore_compliance" in proc_kw.stdout, (
        f"Expected -k test_source_compliance to match module tests: {proc_kw.stdout!r}"
    )

    proc_target = subprocess.run(
        [str(test_script), "--target", "source"],
        cwd=str(repo_root),
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc_target.returncode == 2, (
        f"Expected `--target source` to fail closed with rc=2, got rc={proc_target.returncode}\n"
        f"stdout={proc_target.stdout}\nstderr={proc_target.stderr}"
    )

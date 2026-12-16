from __future__ import annotations

import concurrent.futures
import importlib
import os
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path
from typing import Any, Sequence

from ve.build.bundle import build_bundle
from ve.core.paths import resolve_repo_root
from ve.testing.discovery import DiscoveredTest, discover_selftests
from ve.testing.harness.dual_mode import candidate_voice_edge_path
from ve.testing.harness.guards import (
    NonLoopbackNetworkGuard,
    assert_resource_delta_zero,
    capture_resource_snapshot,
    cleanup_loaded_business_state,
)
from ve.testing.registry import (
    _SELFTEST_REGISTRY,
    VALID_CAPABILITIES,
    SelfTestSpec,
)
from ve.testing.runner import run_self_tests

ENFORCE_RESOURCE_AND_NETWORK_GUARDS: bool = True

_CLI_USAGE = """Usage: uv run test [OPTIONS]

Run AST-discovered @selftest suites (automatically builds test/voice_edge.py
when running the full suite or any artifact-tagged test).

Options:
  -h, --help                   Show this help message and exit
  --list                       List matching self-tests without running them
  --domain <name>              Filter by domain (repeatable)
  --path <relpath>             Filter by file or directory path (repeatable)
  -k <keyword>                 Filter by substring in test_id/domain/module (repeatable)
  --tag <tag>                  Filter by tag (repeatable)
  --test <test_id>             Run exact test_id (repeatable)
  --capability, --capabilities <csv>
                               Grant live capabilities (e.g. network,browser)
  -j, --jobs <N>               Run test modules in parallel across N processes (default: 1)
"""


def _parse_capabilities_value(flag_name: str, raw_caps: str) -> set[str]:
    if not raw_caps.strip():
        raise ValueError(f"{flag_name} requires a non-empty value")
    caps = [c.strip() for c in raw_caps.split(",") if c.strip()]
    if not caps:
        raise ValueError(
            f"{flag_name} requires at least one valid capability token, got {raw_caps!r}"
        )
    unknown = [c for c in caps if c not in VALID_CAPABILITIES]
    if unknown:
        raise ValueError(
            f"Unknown {flag_name} {unknown!r}; expected subset of {sorted(VALID_CAPABILITIES)}"
        )
    return set(caps)


def _parse_jobs_value(flag_name: str, raw_jobs: str) -> int:
    text = raw_jobs.strip()
    try:
        value = int(text)
    except ValueError as exc:
        raise ValueError(
            f"{flag_name} requires a positive integer, got {raw_jobs!r}"
        ) from exc
    if value < 1:
        raise ValueError(f"{flag_name} requires an integer >= 1, got {value}")
    return value


def _parse_cli_args(argv: Sequence[str]) -> dict[str, Any]:
    opts: dict[str, Any] = {
        "help": False,
        "list": False,
        "domains": [],
        "paths": [],
        "keywords": [],
        "tags": [],
        "tests": [],
        "capabilities": None,
        "jobs": 1,
    }
    i = 0
    while i < len(argv):
        arg = argv[i]
        if arg in ("-h", "--help"):
            opts["help"] = True
            i += 1
        elif arg == "--list":
            opts["list"] = True
            i += 1
        elif arg == "--domain":
            i += 1
            if i >= len(argv):
                raise ValueError("--domain requires a value")
            opts["domains"].append(argv[i])
            i += 1
        elif arg == "--path":
            i += 1
            if i >= len(argv):
                raise ValueError("--path requires a value")
            opts["paths"].append(argv[i])
            i += 1
        elif arg == "-k":
            i += 1
            if i >= len(argv):
                raise ValueError("-k requires a value")
            opts["keywords"].append(argv[i])
            i += 1
        elif arg == "--tag":
            i += 1
            if i >= len(argv):
                raise ValueError("--tag requires a value")
            opts["tags"].append(argv[i])
            i += 1
        elif arg == "--test":
            i += 1
            if i >= len(argv):
                raise ValueError("--test requires a value")
            opts["tests"].append(argv[i])
            i += 1
        elif arg in ("-j", "--jobs") or arg.startswith(("-j=", "--jobs=")):
            if "=" in arg:
                flag_name, raw_jobs = arg.split("=", 1)
            else:
                flag_name = arg
                i += 1
                if i >= len(argv):
                    raise ValueError(f"{flag_name} requires a value")
                raw_jobs = argv[i]
            opts["jobs"] = _parse_jobs_value(flag_name, raw_jobs)
            i += 1
        elif arg in ("--capability", "--capabilities") or arg.startswith(
            ("--capability=", "--capabilities=")
        ):
            if "=" in arg:
                flag_name, raw_caps = arg.split("=", 1)
            else:
                flag_name = arg
                i += 1
                if i >= len(argv):
                    raise ValueError(f"{flag_name} requires a value")
                raw_caps = argv[i]
            parsed_caps = _parse_capabilities_value(flag_name, raw_caps)
            existing_caps = opts["capabilities"]
            if existing_caps is None:
                opts["capabilities"] = set(parsed_caps)
            else:
                existing_caps.update(parsed_caps)
            i += 1
        else:
            raise ValueError(f"Unknown CLI argument: {arg!r}")
    return opts


def _matches_domain(case_domain: str, wanted: str) -> bool:
    return case_domain == wanted or case_domain.startswith(wanted + ".")


def _has_narrow_filter(opts: dict[str, Any]) -> bool:
    return bool(
        opts["domains"]
        or opts["paths"]
        or opts["keywords"]
        or opts["tags"]
        or opts["tests"]
    )


def _filter_discovered(
    all_cases: list[DiscoveredTest],
    opts: dict[str, Any],
    repo_root: Path,
) -> list[DiscoveredTest]:
    is_list = bool(opts["list"])
    known_domains = {c.domain for c in all_cases}
    known_tags = {t for c in all_cases for t in c.tags}

    for dom in opts["domains"]:
        if not any(_matches_domain(d, dom) for d in known_domains):
            raise ValueError(f"Unknown --domain {dom!r}")
    for tag in opts["tags"]:
        if tag not in known_tags:
            raise ValueError(f"Unknown --tag {tag!r}")

    resolved_paths: list[Path] = []
    for raw_p in opts["paths"]:
        p = Path(raw_p)
        if not p.is_absolute():
            p = (repo_root / p).resolve()
        if not p.exists():
            raise ValueError(f"Illegal --path (does not exist): {raw_p!r}")
        resolved_paths.append(p)

    # First apply structural filters (domain, path, -k, tag, test)
    structural: list[DiscoveredTest] = []
    for c in all_cases:
        if opts["domains"] and not any(
            _matches_domain(c.domain, d) for d in opts["domains"]
        ):
            continue
        if resolved_paths:
            matched_p = False
            for rp in resolved_paths:
                if rp.is_file() and c.file_path.resolve() == rp:
                    matched_p = True
                elif rp.is_dir() and c.file_path.resolve().is_relative_to(rp):
                    matched_p = True
            if not matched_p:
                continue
        if opts["keywords"] and not any(
            kw.lower() in c.test_id.lower()
            or kw.lower() in c.domain.lower()
            or kw.lower() in c.module_name.lower()
            for kw in opts["keywords"]
        ):
            continue
        if opts["tags"] and not any(t in c.tags for t in opts["tags"]):
            continue
        if opts["tests"] and c.test_id not in opts["tests"]:
            continue
        structural.append(c)

    if is_list and opts["capabilities"] is None:
        return structural

    granted_caps: set[str] = (
        opts["capabilities"] if opts["capabilities"] is not None else set()
    )

    filtered: list[DiscoveredTest] = []
    for c in structural:
        if not set(c.capabilities).issubset(granted_caps):
            continue
        filtered.append(c)

    if not filtered and not is_list:
        hints: list[str] = []
        if structural:
            needed_caps = sorted(
                {
                    cap
                    for c in structural
                    for cap in c.capabilities
                    if cap not in granted_caps
                }
            )
            if needed_caps:
                hints.append(f"try --capability {','.join(needed_caps)}")
        hint_msg = f" ({'; '.join(hints)})" if hints else ""
        raise RuntimeError(f"Filter matched 0 self-tests{hint_msg}")

    return filtered


def _build_subprocess_cmd_and_env(
    test_ids: Sequence[str],
    *,
    repo_root: Path,
    granted_caps: set[str],
    in_fresh_process: bool,
    disable_debug_symlink: bool,
) -> tuple[list[str], dict[str, str]]:
    cmd: list[str] = [sys.executable]
    if sys.dont_write_bytecode:
        cmd.append("-B")
    cmd.append("-P")
    for warn_opt in sys.warnoptions:
        cmd.extend(["-W", warn_opt])
    cmd.extend(["-m", "ve.testing.cli"])
    for tid in test_ids:
        cmd.extend(["--test", tid])
    if granted_caps:
        cmd.extend(["--capability", ",".join(sorted(granted_caps))])
    env = os.environ.copy()
    if os.environ.get("VE_REPO_ROOT"):
        env["PYTHONPATH"] = f"{repo_root / 'src'}{os.pathsep}{repo_root}"
    else:
        env.pop("PYTHONPATH", None)
    env["VE_TESTING_SKIP_ARTIFACT_BUILD"] = "1"
    if in_fresh_process:
        env["VE_TESTING_IN_FRESH_PROCESS"] = "1"
    else:
        env.pop("VE_TESTING_IN_FRESH_PROCESS", None)
    if disable_debug_symlink:
        env["_VE_TESTING_DISABLE_DEBUG_SYMLINK"] = "1"
    return cmd, env


def _run_fresh_process_case(
    case: DiscoveredTest,
    *,
    repo_root: Path,
    granted_caps: set[str],
    disable_debug_symlink: bool = False,
) -> None:
    cmd, env = _build_subprocess_cmd_and_env(
        [case.test_id],
        repo_root=repo_root,
        granted_caps=granted_caps,
        in_fresh_process=True,
        disable_debug_symlink=disable_debug_symlink,
    )
    proc = subprocess.run(cmd, cwd=str(repo_root), env=env, check=False)
    if proc.returncode != 0:
        raise RuntimeError(
            f"fresh-process test failed: {case.test_id} (rc={proc.returncode})"
        )


def _run_worker_bucket(
    label: str,
    cases: Sequence[DiscoveredTest],
    *,
    repo_root: Path,
    granted_caps: set[str],
    in_fresh_process: bool,
) -> tuple[str, int, int, str, str]:
    cmd, env = _build_subprocess_cmd_and_env(
        [c.test_id for c in cases],
        repo_root=repo_root,
        granted_caps=granted_caps,
        in_fresh_process=in_fresh_process,
        disable_debug_symlink=True,
    )
    proc = subprocess.run(
        cmd,
        cwd=str(repo_root),
        env=env,
        check=False,
        capture_output=True,
        text=True,
    )
    return (label, len(cases), proc.returncode, proc.stdout, proc.stderr)


def _run_parallel_buckets(
    in_proc_cases: Sequence[DiscoveredTest],
    fresh_cases: Sequence[DiscoveredTest],
    *,
    jobs: int,
    repo_root: Path,
    granted_caps: set[str],
) -> int:
    work_items: list[tuple[str, list[DiscoveredTest], bool]] = []
    buckets: dict[str, list[DiscoveredTest]] = {}
    for c in in_proc_cases:
        buckets.setdefault(c.module_name, []).append(c)
    for mod_name, mod_cases in buckets.items():
        work_items.append((mod_name, mod_cases, False))
    for fc in fresh_cases:
        work_items.append((fc.test_id, [fc], True))

    passed = 0
    failures: list[str] = []
    with concurrent.futures.ThreadPoolExecutor(max_workers=jobs) as pool:
        future_map = {
            pool.submit(
                _run_worker_bucket,
                label,
                cases,
                repo_root=repo_root,
                granted_caps=granted_caps,
                in_fresh_process=is_fresh,
            ): label
            for label, cases, is_fresh in work_items
        }
        for fut in concurrent.futures.as_completed(future_map):
            label, count, rc, stdout_txt, stderr_txt = fut.result()
            if stdout_txt:
                sys.stdout.write(stdout_txt)
            if stderr_txt:
                sys.stderr.write(stderr_txt)
            if rc != 0:
                failures.append(f"{label} (rc={rc})")
            else:
                passed += count
    if failures:
        raise RuntimeError(f"Parallel worker bucket(s) failed: {', '.join(failures)}")
    return passed


def main(argv: Sequence[str] | None = None) -> int:
    args = list(sys.argv[1:] if argv is None else argv)
    repo_root = resolve_repo_root()
    try:
        opts = _parse_cli_args(args)
        if opts["help"]:
            print(_CLI_USAGE.rstrip())
            return 0
        all_cases = discover_selftests(repo_root / "src")
        selected = _filter_discovered(all_cases, opts, repo_root)
    except Exception as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 2

    if opts["list"]:
        if not selected:
            print("ERROR: --list matched 0 self-tests", file=sys.stderr)
            return 2
        for c in selected:
            caps = ",".join(c.capabilities) if c.capabilities else "-"
            tags = ",".join(c.tags) if c.tags else "-"
            print(
                f"{c.test_id}\tdomain={c.domain}\t"
                f"inline={c.inline}\tisolation={c.isolation}\tcaps={caps}\ttags={tags}"
            )
        print(f"Total: {len(selected)} self-test(s)")
        return 0

    granted_caps: set[str] = (
        opts["capabilities"] if opts["capabilities"] is not None else set()
    )
    jobs: int = int(opts["jobs"])
    in_fresh = os.environ.get("VE_TESTING_IN_FRESH_PROCESS") == "1"
    skip_artifact_build = os.environ.get("VE_TESTING_SKIP_ARTIFACT_BUILD") == "1"

    needs_test_artifact = (
        (not in_fresh)
        and (not skip_artifact_build)
        and (
            (not _has_narrow_filter(opts))
            or any("artifact" in c.tags for c in selected)
        )
    )
    if needs_test_artifact:
        try:
            build_bundle(
                repo_root,
                output_path=candidate_voice_edge_path(repo_root),
                write_manifest=True,
            )
        except Exception as exc:
            print(f"ERROR: Failed to build test/voice_edge.py: {exc}", file=sys.stderr)
            return 1

    in_proc_cases: list[DiscoveredTest] = []
    fresh_cases: list[DiscoveredTest] = []
    for c in selected:
        if c.isolation == "fresh-process" and not in_fresh:
            fresh_cases.append(c)
        else:
            in_proc_cases.append(c)

    if jobs > 1 and not in_fresh:
        try:
            passed = _run_parallel_buckets(
                in_proc_cases,
                fresh_cases,
                jobs=jobs,
                repo_root=repo_root,
                granted_caps=granted_caps,
            )
            print(f"ve.testing.cli: {passed}/{len(selected)} passed")
            return 0
        except Exception as exc:
            print(f"ERROR: {exc}", file=sys.stderr)
            return 1

    # Pre-import temp DB/cache setup BEFORE importing any selected test/business module
    tmp_dir = Path(tempfile.mkdtemp(prefix="ve_cli_test_"))
    old_db = os.environ.get("VE_GEMINI_STATE_DB")
    old_cache = os.environ.get("VE_ROBIN_SESSION_CACHE_FILE")
    os.environ["VE_GEMINI_STATE_DB"] = str(tmp_dir / "gemini_dsh_state.sqlite3")
    os.environ["VE_ROBIN_SESSION_CACHE_FILE"] = str(
        tmp_dir / "robin_session_cache.json"
    )

    try:
        passed = 0
        if in_proc_cases:
            modules_to_import: list[str] = []
            for c in in_proc_cases:
                if c.module_name not in modules_to_import:
                    modules_to_import.append(c.module_name)
            for mod_name in modules_to_import:
                importlib.import_module(mod_name)

            by_id: dict[str, SelfTestSpec] = {s.test_id: s for s in _SELFTEST_REGISTRY}
            specs_to_run: list[SelfTestSpec] = []
            for c in in_proc_cases:
                spec = by_id.get(c.test_id)
                if spec is None:
                    raise RuntimeError(
                        f"Discovered test {c.test_id!r} was not registered on import of {c.module_name}"
                    )
                specs_to_run.append(spec)

            def _on_case_start(spec: SelfTestSpec) -> Any:
                snap = capture_resource_snapshot()
                net_guard: NonLoopbackNetworkGuard | None = None
                if (
                    ENFORCE_RESOURCE_AND_NETWORK_GUARDS
                    and "network" not in spec.capabilities
                ):
                    net_guard = NonLoopbackNetworkGuard()
                    net_guard.__enter__()
                return (snap, net_guard)

            def _on_case_end(
                spec: SelfTestSpec, token: Any, exc: BaseException | None
            ) -> None:
                snap, net_guard = token if token is not None else (None, None)
                try:
                    if net_guard is not None:
                        net_guard.__exit__(None, None, None)
                finally:
                    cleanup_loaded_business_state()
                if (
                    exc is None
                    and ENFORCE_RESOURCE_AND_NETWORK_GUARDS
                    and snap is not None
                ):
                    assert_resource_delta_zero(snap, test_id=spec.test_id)

            passed += run_self_tests(
                specs_to_run,
                on_case_start=_on_case_start,
                on_case_end=_on_case_end,
            )

        for fc in fresh_cases:
            _run_fresh_process_case(fc, repo_root=repo_root, granted_caps=granted_caps)
            passed += 1

        print(f"ve.testing.cli: {passed}/{len(selected)} passed")
        return 0
    except Exception as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 1
    finally:
        cleanup_loaded_business_state()
        if old_db is None:
            os.environ.pop("VE_GEMINI_STATE_DB", None)
        else:
            os.environ["VE_GEMINI_STATE_DB"] = old_db
        if old_cache is None:
            os.environ.pop("VE_ROBIN_SESSION_CACHE_FILE", None)
        else:
            os.environ["VE_ROBIN_SESSION_CACHE_FILE"] = old_cache
        shutil.rmtree(tmp_dir, ignore_errors=True)


if __name__ == "__main__":
    raise SystemExit(main())

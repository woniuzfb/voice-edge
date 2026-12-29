"""Pure-stdlib single-file bundler for voice-edge."""

from __future__ import annotations

import ast
import hashlib
import io
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
import tokenize
from collections import defaultdict
from pathlib import Path

from ve.core.env_registry import (
    _fix_env_registry_line_numbers,
    render_env_registry_block,
)
from ve.core.paths import compute_src_tree_sha256, project_root
from ve.testing.discovery import discover_selftests

_ORDER_MANIFEST_PATH = Path(__file__).resolve().with_name("order_manifest.json")

_MODULE_HEADER = '''#!/usr/bin/env python3
"""
Voice Edge

- MCP tools: voice dictation, file transcription, and speech synthesis
- OpenAI-compatible chat, transcription, TTS, embedding, rerank, and FIM APIs
- Native Edge-TTS streaming with chunked FIFO playback
- Local MLX chat, embedding, reranking, and completion models
- Optional XiaoAI smart-speaker streaming bridge
- Native macOS HUD with live transcription
- Double-tap Escape to cancel dictation or stop playback
- Double-tap Control or Control+Option to start global dictation
- Double-tap Right CMD to start or pause voice chat

Usage:
    uv run main [--http] [--self-test] [--fix-env-registry] [--mi-login] [--ble-scan] [--ble-listen]
    uv run main --mi-list [name_keyword|full] [false|true] [0|1]
    uv run main --modelscope <org/model>
    uv run test
    uv run build

Assembled from modular sources under src/ve/ via ve.build.bundle.
"""
'''

# Gate 3+: permanently empty SCC allowlist — strict 0-SCC invariant enforced on src/ve/.
_LEGACY_SCC_ALLOWLIST: frozenset[str] = frozenset()

# Gate 2+ retired bare top-level instantiation keys replaced by AppRuntime bootstrap.
_RETIRED_NODE_KEYS: frozenset[str] = frozenset(
    {
        "_RELAY_HTTP_WAITERS",
        "_ROBIN_PARKED_STREAMS_LOCK",
        "_ROBIN_PARKED_STREAMS",
    }
)

_RETIRED_TYPE_DECLS: dict[str, str] = {
    "_RELAY_HTTP_WAITERS": (
        "# Relay HTTP response waiters\n"
        "#\n"
        "# In-memory only: one entry per public MCP `tools/call` that is still waiting for its\n"
        "# DSH result. Keys are Relay `job_id`s (public tool call ids), never ERT wire ids, and\n"
        "# nothing here is written to the tool ledger, SQLite or any ERT frame queue.\n"
        "_RELAY_HTTP_WAITERS: dict[str, asyncio.Future[dict[str, Any]]]\n"
    ),
    "_ROBIN_PARKED_STREAMS_LOCK": "_ROBIN_PARKED_STREAMS_LOCK: threading.RLock\n",
    "_ROBIN_PARKED_STREAMS": "_ROBIN_PARKED_STREAMS: _RobinParkedRegistry\n",
}

# Gate 2+ single-file compatibility hook injected before `app = Starlette(...)`.
_PRE_APP_COMPAT_SNIPPET: str = (
    "_DEFAULT_RUNTIME = bootstrap_singlefile_compat()\n"
    "_GEMINI_DSH_STORE = _DEFAULT_RUNTIME.dsh_store\n"
    "_RELAY_HTTP_WAITERS = _DEFAULT_RUNTIME.relay_coordinator._waiters\n"
    "_ROBIN_PARKED_STREAMS_LOCK = _DEFAULT_RUNTIME.stream_registry.lock\n"
    "_ROBIN_PARKED_STREAMS = _DEFAULT_RUNTIME.stream_registry.streams\n"
    'register_port_hook("apple_speech_process_is_running", _apple_speech_process_is_running)\n'
    'register_port_hook("robin_parked_streams_snapshot", lambda: list(_ROBIN_PARKED_STREAMS.values()))\n'
    'register_port_hook("ais_find_existing_session", _ais_find_existing_session)\n'
    'register_port_hook("ais_browser_runtime", lambda: AIS_BROWSER_RUNTIME)\n'
    'register_port_hook("m365_browser_runtime", lambda: M365_BROWSER_RUNTIME)\n'
    'register_port_hook("deepseek_download_attachment", _deepseek_download_attachment)\n'
    'register_port_hook("local_llm_eos_token", lambda: getattr(mlx_llm_tokenizer, "eos_token", None))\n'
)

_MOD_ALIAS_RE = re.compile(r"^_m_ve_[A-Za-z0-9_]+$")
_STRING_ALIAS_RE = re.compile(r"\b_m_ve_[A-Za-z0-9_]+\.")


def _ast_target_name(target: ast.AST) -> str:
    """Recursively render an assignment target AST node without using ast unparsing."""
    if isinstance(target, ast.Name):
        return target.id
    if isinstance(target, ast.Attribute):
        return f"{_ast_target_name(target.value)}.{target.attr}"
    if isinstance(target, ast.Subscript):
        return f"{_ast_target_name(target.value)}[{_ast_target_name(target.slice)}]"
    if isinstance(target, ast.Tuple):
        return "(" + ", ".join(_ast_target_name(e) for e in target.elts) + ")"
    if isinstance(target, ast.List):
        return "[" + ", ".join(_ast_target_name(e) for e in target.elts) + "]"
    if isinstance(target, ast.Starred):
        return f"*{_ast_target_name(target.value)}"
    if isinstance(target, ast.Constant):
        return repr(target.value)
    return type(target).__name__


def _node_key(node: ast.AST, idx: int) -> str:
    if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
        return node.name
    if isinstance(node, ast.Assign):
        return ",".join(_ast_target_name(t) for t in node.targets)
    if isinstance(node, ast.AnnAssign):
        return _ast_target_name(node.target)
    if isinstance(node, (ast.Import, ast.ImportFrom)):
        return f"__import_{idx}__"
    return f"__stmt_{type(node).__name__}_{idx}__"


def _strip_alias_prefixes_exact(code: str) -> str:
    """Strip `_m_ve_<alias>.` prefixes and local `import ve.*` lines via token spans."""
    if "_m_ve_" not in code and "import ve." not in code:
        return code
    code = re.sub(
        r"^[ \t]*import ve\.[A-Za-z0-9_.]+ as _m_ve_[A-Za-z0-9_]+\r?\n",
        "",
        code,
        flags=re.M,
    )
    if "_m_ve_" not in code:
        return code

    lines = code.splitlines(keepends=True)
    line_starts = [0]
    for ln in lines:
        line_starts.append(line_starts[-1] + len(ln))

    edits: list[tuple[int, int, str]] = []
    tokens = list(tokenize.generate_tokens(io.StringIO(code).readline))
    i = 0
    while i < len(tokens):
        tok = tokens[i]
        if (
            tok.type == tokenize.NAME
            and _MOD_ALIAS_RE.match(tok.string)
            and i + 1 < len(tokens)
            and tokens[i + 1].type == tokenize.OP
            and tokens[i + 1].string == "."
        ):
            s_ln, s_col = tok.start
            e_ln, e_col = tokens[i + 1].end
            start = line_starts[s_ln - 1] + s_col
            end = line_starts[e_ln - 1] + e_col
            edits.append((start, end, ""))
            i += 2
            continue
        if tok.type == tokenize.STRING and "_m_ve_" in tok.string:
            new_s = _STRING_ALIAS_RE.sub("", tok.string)
            if new_s != tok.string:
                s_ln, s_col = tok.start
                e_ln, e_col = tok.end
                start = line_starts[s_ln - 1] + s_col
                end = line_starts[e_ln - 1] + e_col
                edits.append((start, end, new_s))
        i += 1

    if not edits:
        return code

    edits.sort(key=lambda x: x[0], reverse=True)
    out = code
    for start, end, rep in edits:
        out = out[:start] + rep + out[end:]
    return out


def _inject_missing_globals_for_stripped_writes(
    orig_code: str, stripped_code: str
) -> str:
    """When `_m_ve_X.Y = ...` inside a function becomes `Y = ...`, ensure `global Y` is declared."""
    if "_m_ve_" not in orig_code:
        return stripped_code
    try:
        orig_tree = ast.parse(orig_code)
        new_tree = ast.parse(stripped_code)
    except SyntaxError:
        return stripped_code

    # Collect (func_lineno, set_of_written_global_names) from orig_tree
    func_writes: dict[tuple[str, int], set[str]] = {}

    def _scan_func(fn: ast.FunctionDef | ast.AsyncFunctionDef) -> None:
        written: set[str] = set()
        existing_globals: set[str] = set()

        def _walk_body(n: ast.AST) -> None:
            if isinstance(n, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
                if n is not fn:
                    if isinstance(n, (ast.FunctionDef, ast.AsyncFunctionDef)):
                        _scan_func(n)
                    return
            if isinstance(n, ast.Global):
                existing_globals.update(n.names)
            if (
                isinstance(n, ast.Attribute)
                and isinstance(n.ctx, (ast.Store, ast.Del))
                and isinstance(n.value, ast.Name)
                and _MOD_ALIAS_RE.match(n.value.id)
            ):
                written.add(n.attr)
            for child in ast.iter_child_nodes(n):
                _walk_body(child)

        for stmt in fn.body:
            _walk_body(stmt)
        missing = written - existing_globals
        if missing:
            func_writes[(fn.name, fn.lineno)] = missing

    for node in ast.walk(orig_tree):
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
            _scan_func(node)

    if not func_writes:
        return stripped_code

    lines = stripped_code.splitlines(keepends=True)
    insertions: list[tuple[int, str]] = []

    for node in ast.walk(new_tree):
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
            missing = func_writes.get((node.name, node.lineno))
            if not missing or not node.body:
                continue
            first_stmt = node.body[0]
            insert_idx = first_stmt.lineno - 1
            if (
                isinstance(first_stmt, ast.Expr)
                and isinstance(first_stmt.value, ast.Constant)
                and isinstance(first_stmt.value.value, str)
                and len(node.body) > 1
            ):
                insert_idx = node.body[1].lineno - 1
            target_line = lines[first_stmt.lineno - 1]
            indent = target_line[: len(target_line) - len(target_line.lstrip(" "))]
            global_stmt = f"{indent}global {', '.join(sorted(missing))}\n"
            insertions.append((insert_idx, global_stmt))

    if not insertions:
        return stripped_code

    insertions.sort(key=lambda x: x[0], reverse=True)
    for idx, stmt in insertions:
        lines.insert(idx, stmt)
    return "".join(lines)


def _extract_module_nodes(
    mod_path: Path,
) -> tuple[dict[str, str], list[tuple[str, str]]]:
    """Return (by_key_source_map, ordered_list_of_(key, raw_source)) for a module."""
    text = mod_path.read_text(encoding="utf-8")
    lines = text.splitlines(keepends=True)
    tree = ast.parse(text)
    by_key: dict[str, str] = {}
    ordered: list[tuple[str, str]] = []
    prev_end_ln = 0
    for idx, node in enumerate(tree.body):
        end_ln = node.end_lineno or node.lineno
        if isinstance(node, ast.ImportFrom) and node.module == "__future__":
            prev_end_ln = end_ln
            continue
        if isinstance(node, ast.Import):
            if all(a.name.startswith("ve.") for a in node.names):
                prev_end_ln = end_ln
                continue
        if (
            isinstance(node, ast.ImportFrom)
            and node.module
            and node.module.startswith("ve.")
        ):
            prev_end_ln = end_ln
            continue
        # Skip module docstring
        if (
            idx == 0
            and isinstance(node, ast.Expr)
            and isinstance(node.value, ast.Constant)
            and isinstance(node.value.value, str)
        ):
            prev_end_ln = end_ln
            continue

        start_ln = node.lineno
        comment_anchor_ln = node.lineno
        if (
            isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef))
            and node.decorator_list
        ):
            comment_anchor_ln = min(d.lineno for d in node.decorator_list)
            kept_decs = []
            for d in node.decorator_list:
                d_txt = "".join(lines[d.lineno - 1 : (d.end_lineno or d.lineno)])
                if "register_test(" in d_txt or "selftest(" in d_txt:
                    continue
                kept_decs.append(d)
            if kept_decs:
                start_ln = min(d.lineno for d in kept_decs)
            else:
                start_ln = node.lineno

        # Absorb contiguous leading `#` comment block immediately above the node
        # (bounded strictly by prev_end_ln so import/prior-node comments never leak).
        lead_start = comment_anchor_ln
        scan = comment_anchor_ln - 1
        while scan > prev_end_ln:
            s_line = lines[scan - 1]
            if s_line.lstrip().startswith("#") and not s_line.startswith("#!"):
                lead_start = scan
                scan -= 1
            else:
                break
        leading_comments = (
            "".join(lines[lead_start - 1 : comment_anchor_ln - 1])
            if lead_start < comment_anchor_ln
            else ""
        )
        raw = leading_comments + "".join(lines[start_ln - 1 : end_ln])
        key = _node_key(node, idx)
        stripped = _strip_alias_prefixes_exact(raw)
        stripped = _inject_missing_globals_for_stripped_writes(raw, stripped)
        by_key[key] = stripped
        ordered.append((key, stripped))
        prev_end_ln = end_ln
    return by_key, ordered


def _compute_sccs(src_ve: Path) -> list[list[str]]:
    """Compute Tarjan SCCs across non-test ve.* modules."""
    edges: dict[str, set[str]] = defaultdict(set)
    all_mods: set[str] = set()
    for py in sorted(src_ve.rglob("*.py")):
        if py.name == "__init__.py" or "test" in py.parts:
            continue
        rel = py.relative_to(src_ve.parent).with_suffix("")
        mod = ".".join(rel.parts)
        all_mods.add(mod)
        tree = ast.parse(py.read_text(encoding="utf-8"))
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                for a in node.names:
                    if a.name.startswith("ve.") and ".test." not in a.name:
                        edges[mod].add(a.name)
            elif isinstance(node, ast.ImportFrom) and node.module:
                if node.module.startswith("ve.") and ".test." not in node.module:
                    edges[mod].add(node.module)

    idx_box = [0]
    stack: list[str] = []
    on_stack: set[str] = set()
    indices: dict[str, int] = {}
    lowlink: dict[str, int] = {}
    sccs: list[list[str]] = []

    def strongconnect(v: str) -> None:
        indices[v] = lowlink[v] = idx_box[0]
        idx_box[0] += 1
        stack.append(v)
        on_stack.add(v)
        for w in sorted(edges.get(v, ())):
            if w not in all_mods:
                continue
            if w not in indices:
                strongconnect(w)
                lowlink[v] = min(lowlink[v], lowlink[w])
            elif w in on_stack:
                lowlink[v] = min(lowlink[v], indices[w])
        if lowlink[v] == indices[v]:
            scc: list[str] = []
            while True:
                w = stack.pop()
                on_stack.remove(w)
                scc.append(w)
                if w == v:
                    break
            if len(scc) > 1:
                sccs.append(sorted(scc))

    for v in sorted(all_mods):
        if v not in indices:
            strongconnect(v)
    return sccs


def _check_no_local_ve_imports(src_ve: Path) -> None:
    """Fail-closed AST check forbidding function-local `import ve.*` in production modules."""
    violations: list[str] = []
    for py_file in sorted(src_ve.rglob("*.py")):
        if (
            "__pycache__" in py_file.parts
            or "test" in py_file.parts
            or py_file.name == "__init__.py"
        ):
            continue
        tree = ast.parse(py_file.read_text(encoding="utf-8"), filename=str(py_file))
        for node in ast.walk(tree):
            if not isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
                continue
            for sub in ast.walk(node):
                if isinstance(sub, ast.Import):
                    for alias in sub.names:
                        if alias.name == "ve" or alias.name.startswith("ve."):
                            violations.append(
                                f"{py_file}:{sub.lineno} in {node.name}(): import {alias.name}"
                            )
                elif isinstance(sub, ast.ImportFrom):
                    mod_name = sub.module or ""
                    if mod_name == "ve" or mod_name.startswith("ve."):
                        violations.append(
                            f"{py_file}:{sub.lineno} in {node.name}(): from {mod_name} import ..."
                        )
    if violations:
        raise RuntimeError(
            "Forbidden function-local `ve.*` imports detected in production modules:\n"
            + "\n".join(f"  - {v}" for v in sorted(set(violations)))
        )


def _count_suppression_comments(source: str) -> dict[str, int]:
    counts = {"pyright_ignore": 0, "type_ignore": 0, "noqa": 0}
    for tok in tokenize.generate_tokens(io.StringIO(source).readline):
        if tok.type == tokenize.COMMENT:
            s = tok.string
            if "pyright: ignore" in s:
                counts["pyright_ignore"] += 1
            elif "type: ignore" in s:
                counts["type_ignore"] += 1
            elif "noqa" in s:
                counts["noqa"] += 1
    return counts


def _build_run_self_tests_source(inline_tests: list[str]) -> str:
    """Build the single-file `run_self_tests()` function registering all inline tests."""
    lines = [
        "def run_self_tests() -> None:",
        '    """Run all built-in offline self-tests in an isolated temporary state directory."""',
        "    global _GEMINI_DSH_STORE",
        "    tests: list[Any] = [",
    ]
    for name in inline_tests:
        lines.append(f"        {name},")
    lines.extend(
        [
            "    ]",
            "    passed = 0",
            "    # Self-tests must never touch the developer's live session store: point the store at",
            "    # a temp database so `reset_for_tests()` cannot wipe real `parent` triples.",
            '    self_test_dir = Path(tempfile.mkdtemp(prefix="ve_selftest_state_"))',
            '    self_test_db = self_test_dir / "gemini_dsh_state.sqlite3"',
            '    self_test_cache = self_test_dir / "robin_session_cache.json"',
            '    old_db_env = os.environ.get("VE_GEMINI_STATE_DB")',
            '    old_cache_env = os.environ.get("VE_ROBIN_SESSION_CACHE_FILE")',
            "    old_store = _GEMINI_DSH_STORE",
            "    old_rt_store = (",
            "        _DEFAULT_RUNTIME.dsh_store if _DEFAULT_RUNTIME is not None else None",
            "    )",
            '    os.environ["VE_GEMINI_STATE_DB"] = str(self_test_db)',
            '    os.environ["VE_ROBIN_SESSION_CACHE_FILE"] = str(self_test_cache)',
            "    isolated_store = _GeminiDshStore(self_test_db)",
            "    set_dsh_store(isolated_store)",
            "    if _DEFAULT_RUNTIME is not None:",
            "        _DEFAULT_RUNTIME.dsh_store = isolated_store",
            "    try:",
            "        for test_function in tests:",
            "            name = test_function.__name__",
            "            env_snapshot = os.environ.copy()",
            "            try:",
            "                res = test_function()",
            "                if inspect.iscoroutine(res):",
            "                    asyncio.run(res)",
            "            except Exception:",
            '                _app_log.exception("❌ Self-test failed: %s", name)',
            "                raise",
            "            else:",
            "                passed += 1",
            '                _app_log.info("✅ Self-test passed: %s", name)',
            "            finally:",
            "                try:",
            "                    _RobinHTTP2Mux.close_all_live_nowait()",
            "                except Exception:",
            "                    pass",
            "                _RobinHTTP2Mux._LIVE_MUXES.clear()",
            "                for _t in list(_RobinHTTP2Mux._LIVE_RELEASE_TASKS):",
            "                    try:",
            "                        if not _t.done():",
            "                            _t.cancel()",
            "                    except Exception:",
            "                        pass",
            "                _RobinHTTP2Mux._LIVE_RELEASE_TASKS.clear()",
            "                _ROBIN_HTTP2_MUXES.clear()",
            "                _ROBIN_PARKED_STREAMS.clear()",
            "                _ROBIN_ACTIVE_RUNS.clear()",
            "                _ROBIN_SESSION_STATE_CACHE.clear()",
            "                for _t in list(_RobinRunActor._LIVE_ERT_CLEANUP_TASKS):",
            "                    try:",
            "                        if not _t.done():",
            "                            _t.cancel()",
            "                    except Exception:",
            "                        pass",
            "                _RobinRunActor._LIVE_ERT_CLEANUP_TASKS.clear()",
            "                _RELAY_HTTP_WAITERS.clear()",
            "                try:",
            "                    if _GEMINI_DSH_STORE is not None:",
            "                        _GEMINI_DSH_STORE.reset_for_tests()",
            "                except Exception:",
            "                    pass",
            "                os.environ.clear()",
            "                os.environ.update(env_snapshot)",
            "    finally:",
            "        set_dsh_store(old_store)",
            "        if _DEFAULT_RUNTIME is not None and old_rt_store is not None:",
            "            _DEFAULT_RUNTIME.dsh_store = old_rt_store",
            "        if old_db_env is None:",
            '            os.environ.pop("VE_GEMINI_STATE_DB", None)',
            "        else:",
            '            os.environ["VE_GEMINI_STATE_DB"] = old_db_env',
            "        if old_cache_env is None:",
            '            os.environ.pop("VE_ROBIN_SESSION_CACHE_FILE", None)',
            "        else:",
            '            os.environ["VE_ROBIN_SESSION_CACHE_FILE"] = old_cache_env',
            "        shutil.rmtree(self_test_dir, ignore_errors=True)",
            '    _app_log.info("Self-tests complete: %d/%d passed", passed, len(tests))',
            "",
        ]
    )
    return "\n".join(lines) + "\n"


def _mod_to_path(src_root: Path, mod: str) -> Path:
    return src_root.joinpath(*mod.split(".")).with_suffix(".py")


def build_bundle(
    repo_root: Path | None = None,
    *,
    output_path: Path | None = None,
    write_manifest: bool = False,
) -> dict[str, object]:
    """Assemble single-file voice_edge.py (default: repo-root voice_edge.py)."""
    root = project_root() if repo_root is None else repo_root.resolve()
    src_root = root / "src"
    src_ve = src_root / "ve"

    if (src_root / "__init__.py").exists():
        raise RuntimeError("Forbidden file detected: src/__init__.py must not exist")

    _check_no_local_ve_imports(src_ve)

    # Static mutual-exclusion validation of all @selftest decorators (fail-closed)
    discover_selftests(src_root)

    sccs = _compute_sccs(src_ve)
    for scc in sccs:
        disallowed = [m for m in scc if m not in _LEGACY_SCC_ALLOWLIST]
        if disallowed:
            raise RuntimeError(f"Disallowed cyclic dependency SCC detected: {scc}")

    manifest_data = json.loads(_ORDER_MANIFEST_PATH.read_text(encoding="utf-8"))
    order_entries: list[dict[str, object]] = manifest_data["nodes"]
    if manifest_data.get("total_nodes") != len(order_entries):
        raise RuntimeError(
            f"order_manifest.json total_nodes mismatch: "
            f"declared={manifest_data.get('total_nodes')!r}, actual={len(order_entries)}"
        )
    seen_manifest_pairs: set[tuple[str, str]] = set()
    for pos, entry in enumerate(order_entries):
        if "idx" in entry:
            raise RuntimeError(
                f"order_manifest.json entry at position {pos} contains forbidden 'idx' key"
            )
        pair = (str(entry["module"]), str(entry["key"]))
        if pair in seen_manifest_pairs:
            raise RuntimeError(
                f"order_manifest.json contains duplicate (module, key) entry: {pair!r}"
            )
        seen_manifest_pairs.add(pair)

    # Cache extracted nodes per module
    mod_cache: dict[str, tuple[dict[str, str], list[tuple[str, str]]]] = {}

    def get_mod(mod: str) -> tuple[dict[str, str], list[tuple[str, str]]]:
        if mod not in mod_cache:
            p = _mod_to_path(src_root, mod)
            if p.exists():
                mod_cache[mod] = _extract_module_nodes(p)
            else:
                mod_cache[mod] = ({}, [])
        return mod_cache[mod]

    parts: list[str] = [_MODULE_HEADER, "\nfrom __future__ import annotations\n\n"]

    # Emit exact top-level stdlib/third-party imports for single-file mode
    sf_imports_path = Path(__file__).resolve().with_name("singlefile_imports.txt")
    if sf_imports_path.exists():
        parts.append(sf_imports_path.read_text(encoding="utf-8"))
        parts.append("\n")

    # Emit compat platform checks (skipping __all__ and re-emitted imports)
    _, compat_ordered = get_mod("ve.core.compat")
    for k, code in compat_ordered:
        if k == "__all__" or k.startswith("__import_"):
            continue
        parts.append(code)
        if not code.endswith("\n"):
            parts.append("\n")
        parts.append("\n")

    # Emit ENV REGISTRY comment block (never inlining ENV_REGISTRY_ENTRIES tuple)
    parts.append("\n")
    parts.append(render_env_registry_block())
    parts.append("\n")

    # Emit stateless ve.core.paths helpers
    paths_by_key, _ = get_mod("ve.core.paths")
    for helper_name in (
        "is_singlefile_mode",
        "resolve_repo_root",
        "resolve_self_script_path",
        "resolve_tools_dir",
        "resolve_repo_models_dir",
        "resolve_external_models_dir",
        "resolve_optional_tests_dir",
        "project_root",
        "entry_script_path",
        "tools_dir",
        "models_dir",
        "_ve_get_global",
        "_ve_patch_global",
    ):
        if helper_name in paths_by_key:
            parts.append(paths_by_key[helper_name])
            if not paths_by_key[helper_name].endswith("\n"):
                parts.append("\n")
            parts.append("\n")

    # Emit L0 ve.core.ports protocols and runtime port hook registry
    ports_by_key, ports_ordered = get_mod("ve.core.ports")
    for p_key, p_code in ports_ordered:
        if p_key == "__all__" or p_key.startswith("__import_"):
            continue
        parts.append(p_code)
        if not p_code.endswith("\n"):
            parts.append("\n")
        parts.append("\n")

    # Emit generic _parse_http_error_fields from ve.core.http_utils
    hu_by_key, _ = get_mod("ve.core.http_utils")
    if "_parse_http_error_fields" in hu_by_key:
        parts.append(hu_by_key["_parse_http_error_fields"])
        if not hu_by_key["_parse_http_error_fields"].endswith("\n"):
            parts.append("\n")
        parts.append("\n")

    # Emit zero-dependency Gemini structural contracts before order_manifest & Robin helpers
    _, contracts_ordered = get_mod("ve.gemini.common.contracts")
    for c_key, c_code in contracts_ordered:
        if c_key == "__all__" or c_key.startswith("__import_"):
            continue
        parts.append(c_code)
        if not c_code.endswith("\n"):
            parts.append("\n")
        parts.append("\n")

    # Emit Gate 4 Robin pure state machine, side-effect layer, and stream coordinator
    for extra_mod in (
        "ve.gemini.robin.actor_state_machine",
        "ve.gemini.robin.actor_effects",
        "ve.gemini.robin.client_stream",
    ):
        _, extra_ordered = get_mod(extra_mod)
        for e_key, e_code in extra_ordered:
            if e_key == "__all__" or e_key.startswith("__import_"):
                continue
            parts.append(e_code)
            if not e_code.endswith("\n"):
                parts.append("\n")
            parts.append("\n")

    # Collect inline test names in exact manifest order
    inline_tests: list[str] = []
    for entry in order_entries:
        mod = str(entry["module"])
        key = str(entry["key"])
        if ".test." in mod and (
            key.startswith("test_") or key.startswith("_self_test_")
        ):
            inline_tests.append(key)

    emitted_compat_keys = {k for k, _ in compat_ordered}
    last_domain = ""

    for entry in order_entries:
        mod = str(entry["module"])
        key = str(entry["key"])
        if mod == "ve.core.compat":
            continue
        if key in _RETIRED_NODE_KEYS:
            decl = _RETIRED_TYPE_DECLS.get(key)
            if decl:
                parts.append(decl)
                parts.append("\n")
            continue
        if mod == "ve.testing.runner" and key == "run_self_tests":
            parts.append(_build_run_self_tests_source(inline_tests))
            continue

        if key == "app" and _PRE_APP_COMPAT_SNIPPET:
            orch_by_key, _ = get_mod("ve.gateway.orchestrator")
            if "ChatOrchestrator" in orch_by_key:
                parts.append(orch_by_key["ChatOrchestrator"])
                if not orch_by_key["ChatOrchestrator"].endswith("\n"):
                    parts.append("\n")
                parts.append("\n")
            rt_by_key, _ = get_mod("ve.lifecycle.runtime")
            for rt_key in (
                "RelayCoordinator",
                "StreamRegistry",
                "AppRuntime",
                "_DEFAULT_RUNTIME",
                "create_runtime",
                "get_default_runtime",
                "set_default_runtime",
            ):
                if rt_key in rt_by_key:
                    parts.append(rt_by_key[rt_key])
                    if not rt_by_key[rt_key].endswith("\n"):
                        parts.append("\n")
                    parts.append("\n")
            svc_by_key, _ = get_mod("ve.lifecycle.service")
            if "bootstrap_singlefile_compat" in svc_by_key:
                parts.append(svc_by_key["bootstrap_singlefile_compat"])
                if not svc_by_key["bootstrap_singlefile_compat"].endswith("\n"):
                    parts.append("\n")
                parts.append("\n")
            parts.append(_PRE_APP_COMPAT_SNIPPET)
            if not _PRE_APP_COMPAT_SNIPPET.endswith("\n"):
                parts.append("\n")
            parts.append("\n")

        domain = ".".join(mod.split(".")[:2])
        if domain != last_domain:
            parts.append(f"\n# === DOMAIN: {domain} ===\n\n")
            last_domain = domain

        by_key, ordered = get_mod(mod)
        code = by_key.get(key)
        if code is None:
            # Match anonymous statements (`__stmt_...`) in order
            for ok, ocode in ordered:
                if ok.startswith("__stmt_") and ok not in emitted_compat_keys:
                    if (
                        key.startswith("__stmt_Expr_") and ok.startswith("__stmt_Expr_")
                    ) or (key.startswith("__stmt_If_") and ok.startswith("__stmt_If_")):
                        code = ocode
                        emitted_compat_keys.add(ok)
                        break
        if code is None:
            raise RuntimeError(
                f"Missing symbol {key!r} from module {mod!r} referenced by order_manifest.json"
            )

        parts.append(code)
        if not code.endswith("\n"):
            parts.append("\n")
        parts.append("\n")

        if mod == "ve.gemini.common.store" and key == "_GEMINI_DSH_STORE":
            for extra_key in ("get_dsh_store", "set_dsh_store"):
                if extra_key in by_key:
                    parts.append(by_key[extra_key])
                    if not by_key[extra_key].endswith("\n"):
                        parts.append("\n")
                    parts.append("\n")

        if mod == "ve.xiaoai.bridge" and key == "stop_xiaoai_bridge":
            for extra_key in (
                "_xiaoai_should_bypass",
                "_xianyu_is_passthrough",
                "_xianyu_format_full_messages",
                "register_default_browser_relay_policy",
            ):
                if extra_key in by_key:
                    parts.append(by_key[extra_key])
                    if not by_key[extra_key].endswith("\n"):
                        parts.append("\n")
                    parts.append("\n")

    assembled = "".join(parts)

    target_path = (
        (root / "voice_edge.py") if output_path is None else output_path.resolve()
    )
    target_path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = target_path.parent / f".{target_path.stem}.{os.getpid()}.tmp.py"

    try:
        tmp_path.write_text(assembled, encoding="utf-8")

        venv_ruff = root / ".venv" / "bin" / "ruff"
        ruff_bin = str(venv_ruff) if venv_ruff.exists() else shutil.which("ruff")
        if not ruff_bin:
            raise RuntimeError(
                "Required `ruff` executable not found in .venv/bin/ruff or PATH"
            )

        with tempfile.TemporaryDirectory(prefix="ve_bundle_") as tmp_work:
            ruff_cache = str(Path(tmp_work) / "ruff_cache")
            pycache_dir = str(Path(tmp_work) / "pycache")

            subprocess.run(
                [ruff_bin, "format", "--cache-dir", ruff_cache, str(tmp_path)],
                check=True,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
            )

            # Strictly run _fix_env_registry_line_numbers AFTER ruff format (Iron Rule 2)
            rc = _fix_env_registry_line_numbers(tmp_path)
            if rc != 0:
                raise RuntimeError(
                    f"_fix_env_registry_line_numbers failed with exit code {rc}"
                )

            subprocess.run(
                [
                    ruff_bin,
                    "format",
                    "--check",
                    "--cache-dir",
                    ruff_cache,
                    str(tmp_path),
                ],
                check=True,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
            )

            env = dict(os.environ)
            env["PYTHONPYCACHEPREFIX"] = pycache_dir
            subprocess.run(
                [sys.executable, "-m", "py_compile", str(tmp_path)],
                check=True,
                env=env,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
            )

        final_bytes = tmp_path.read_bytes()
        final_text = final_bytes.decode("utf-8")
        cand_sha = hashlib.sha256(final_bytes).hexdigest()
        supp_counts = _count_suppression_comments(final_text)
        with open(tmp_path, "rb+") as fh:
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp_path, target_path)
    except Exception:
        tmp_path.unlink(missing_ok=True)
        raise

    manifest_obj: dict[str, object] = {
        "output": str(target_path),
        "candidate_sha256": cand_sha,
        "src_tree_sha256": compute_src_tree_sha256(src_root),
        "inline_test_count": len(inline_tests),
        "scc_count": len(sccs),
        "suppression_comments": supp_counts,
        "suppression_total": sum(supp_counts.values()),
    }
    if write_manifest:
        manifest_path = target_path.with_suffix(".manifest.json")
        manifest_tmp = (
            manifest_path.parent / f".{manifest_path.stem}.{os.getpid()}.json.tmp"
        )
        try:
            manifest_bytes = (
                json.dumps(manifest_obj, indent=2, sort_keys=True) + "\n"
            ).encode("utf-8")
            with open(manifest_tmp, "wb") as fh:
                fh.write(manifest_bytes)
                fh.flush()
                os.fsync(fh.fileno())
            os.replace(manifest_tmp, manifest_path)
        except Exception:
            manifest_tmp.unlink(missing_ok=True)
            raise
    return manifest_obj


_BUNDLE_USAGE = """Usage: uv run build [-h|--help]

Deterministically bundle src/ve/ and atomically write repo-root voice_edge.py
after running AST, 0-SCC, @selftest, ruff format, ENV REGISTRY, and py_compile gates.
"""


def main() -> int:
    args = sys.argv[1:]
    if args in (["-h"], ["--help"]):
        print(_BUNDLE_USAGE.rstrip())
        return 0
    if args:
        print(
            "ve.build.bundle accepts no CLI flags other than -h/--help.",
            file=sys.stderr,
        )
        return 2
    info = build_bundle(output_path=None, write_manifest=False)
    print(json.dumps(info, indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

"""Artifact-mode verification tests for the bundled single-file candidate."""

from __future__ import annotations

import ast
import hashlib
import io
import json
import re
import subprocess
import sys
import tempfile
import tokenize
import unittest.mock
from pathlib import Path

import ve.build.bundle as _m_ve_build_bundle
from ve.core.paths import project_root
from ve.testing.harness.dual_mode import (
    candidate_manifest_path,
    candidate_voice_edge_path,
)
from ve.testing.registry import selftest


_PRE_INLINED_MODULES: tuple[str, ...] = (
    "ve.core.ports",
    "ve.gemini.common.contracts",
    "ve.gemini.robin.actor_state_machine",
    "ve.gemini.robin.actor_effects",
    "ve.gemini.robin.client_stream",
)


def _count_suppression_comments(text: str) -> tuple[int, int, int]:
    pyright_cnt = type_cnt = noqa_cnt = 0
    for tok in tokenize.generate_tokens(io.StringIO(text).readline):
        if tok.type == tokenize.COMMENT:
            if "pyright: ignore" in tok.string:
                pyright_cnt += 1
            elif "type: ignore" in tok.string:
                type_cnt += 1
            elif "noqa" in tok.string:
                noqa_cnt += 1
    return pyright_cnt, type_cnt, noqa_cnt


def _count_bundled_source_suppressions(root: Path) -> tuple[int, int, int]:
    order_manifest_p = root / "src" / "ve" / "build" / "order_manifest.json"
    order_data = json.loads(order_manifest_p.read_text(encoding="utf-8"))
    bundled_modules = {str(node["module"]) for node in order_data["nodes"]}
    bundled_modules.update(_PRE_INLINED_MODULES)

    src_pyright = src_type = src_noqa = 0
    for mod in sorted(bundled_modules):
        mod_path = root / "src" / Path(*mod.split(".")).with_suffix(".py")
        assert mod_path.is_file(), f"Missing bundled source module: {mod_path}"
        p_cnt, t_cnt, n_cnt = _count_suppression_comments(
            mod_path.read_text(encoding="utf-8")
        )
        src_pyright += p_cnt
        src_type += t_cnt
        src_noqa += n_cnt

    imports_p = root / "src" / "ve" / "build" / "singlefile_imports.txt"
    assert imports_p.is_file(), f"Missing singlefile imports file: {imports_p}"
    p_cnt, t_cnt, n_cnt = _count_suppression_comments(
        imports_p.read_text(encoding="utf-8")
    )
    src_pyright += p_cnt
    src_type += t_cnt
    src_noqa += n_cnt
    return src_pyright, src_type, src_noqa


def _assert_order_manifest_integrity(root: Path) -> None:
    order_manifest_p = root / "src" / "ve" / "build" / "order_manifest.json"
    order_data = json.loads(order_manifest_p.read_text(encoding="utf-8"))
    nodes = order_data["nodes"]
    assert isinstance(nodes, list) and len(nodes) > 0
    assert order_data.get("total_nodes") == len(nodes), (
        f"order_manifest.json total_nodes={order_data.get('total_nodes')!r} != len(nodes)={len(nodes)}"
    )
    assert all("idx" not in node for node in nodes), (
        "order_manifest.json nodes must not contain redundant 'idx' key"
    )
    pairs = [(str(node["module"]), str(node["key"])) for node in nodes]
    assert len(pairs) == len(set(pairs)), (
        "order_manifest.json contains duplicate (module, key) entries"
    )


@selftest(domain="build", inline=False)
def test_order_manifest_static_integrity() -> None:
    """Verify order_manifest.json integrity and fail-closed rejection of invalid manifests in build_bundle."""
    root = project_root()
    _assert_order_manifest_integrity(root)

    # Negative tests for bundle.py fail-closed manifest validation (idx / total_nodes / duplicate)
    cases: tuple[tuple[str, dict[str, object], str], ...] = (
        (
            "forbidden_idx",
            {
                "total_nodes": 1,
                "nodes": [{"idx": 0, "module": "ve.core.config", "key": "X"}],
            },
            "forbidden 'idx' key",
        ),
        (
            "total_nodes_mismatch",
            {
                "total_nodes": 2,
                "nodes": [{"module": "ve.core.config", "key": "X"}],
            },
            "total_nodes mismatch",
        ),
        (
            "duplicate_pair",
            {
                "total_nodes": 2,
                "nodes": [
                    {"module": "ve.core.config", "key": "X"},
                    {"module": "ve.core.config", "key": "X"},
                ],
            },
            "duplicate (module, key)",
        ),
    )
    with tempfile.TemporaryDirectory() as tmp_dir:
        tmp_root = Path(tmp_dir)
        out_p = tmp_root / "rejected_voice_edge.py"
        for case_name, bad_manifest, expected_substr in cases:
            bad_p = tmp_root / f"{case_name}.json"
            bad_p.write_text(
                json.dumps(bad_manifest, indent=2),
                encoding="utf-8",
            )
            raised_msg = ""
            with unittest.mock.patch.object(
                _m_ve_build_bundle, "_ORDER_MANIFEST_PATH", bad_p
            ):
                try:
                    _m_ve_build_bundle.build_bundle(
                        repo_root=root,
                        output_path=out_p,
                    )
                except RuntimeError as exc:
                    raised_msg = str(exc)
            assert expected_substr in raised_msg, (
                f"Expected RuntimeError containing {expected_substr!r} for {case_name}, got {raised_msg!r}"
            )
            assert not out_p.exists()


@selftest(domain="build", inline=False, tags=("artifact",))
def test_bundle_candidate_integrity_and_comments() -> None:
    """Verify bundled test/voice_edge.py preserves suppression comments, clean separators, and single main."""
    root = project_root()
    cand = candidate_voice_edge_path(root)
    manifest_p = candidate_manifest_path(root)
    assert cand.is_file(), f"Missing candidate artifact: {cand}"
    assert manifest_p.is_file(), f"Missing candidate manifest: {manifest_p}"
    assert not (root / "src" / "__init__.py").exists(), "src/__init__.py must not exist"
    _assert_order_manifest_integrity(root)

    text = cand.read_text(encoding="utf-8")
    manifest = json.loads(manifest_p.read_text(encoding="utf-8"))
    actual_sha = hashlib.sha256(text.encode("utf-8")).hexdigest()
    assert manifest["candidate_sha256"] == actual_sha

    # Verify static suppression comments stay within non-increasing budget (<= 84/12/1)
    # and match bundled source modules (order_manifest + pre-inlined modules + singlefile_imports)
    pyright_cnt, type_cnt, noqa_cnt = _count_suppression_comments(text)
    assert pyright_cnt <= 84, f"Expected <= 84 pyright: ignore, got {pyright_cnt}"
    assert type_cnt <= 12, f"Expected <= 12 type: ignore, got {type_cnt}"
    assert noqa_cnt <= 1, f"Expected <= 1 noqa, got {noqa_cnt}"

    src_counts = _count_bundled_source_suppressions(root)
    assert (pyright_cnt, type_cnt, noqa_cnt) == src_counts, (
        f"Suppression comment mismatch between bundled artifact "
        f"{(pyright_cnt, type_cnt, noqa_cnt)} and bundled sources {src_counts}"
    )

    # Verify clean domain separator comments (no file paths, no dates)
    for line in text.splitlines():
        if line.startswith("# === DOMAIN:"):
            assert "/" not in line and "\\" not in line
            assert not re.search(r"20\d{2}-\d{2}-\d{2}", line)

    # Verify single if __name__ == "__main__": guard and complete top-level Usage docstring
    tree = ast.parse(text)
    mod_doc = ast.get_docstring(tree) or ""
    for required_token in (
        "Usage:",
        "--http",
        "--self-test",
        "--fix-env-registry",
        "--mi-list",
        "--modelscope",
        "uv run test",
        "uv run build",
    ):
        assert required_token in mod_doc, (
            f"Bundled module docstring missing required Usage token: {required_token!r}"
        )
    for forbidden_token in ("--target", "uv run install"):
        assert forbidden_token not in mod_doc, (
            f"Bundled module docstring must not contain removed token: {forbidden_token!r}"
        )

    main_guards = 0
    for node in tree.body:
        if isinstance(node, ast.If):
            test_src = ast.get_source_segment(text, node.test) or ""
            if "__name__" in test_src and "__main__" in test_src:
                main_guards += 1
    assert main_guards == 1, f"Expected 1 __main__ guard, got {main_guards}"

    # Verify structural contract Protocols are emitted and key symbols no longer degrade to Any
    top_classes = {node.name for node in tree.body if isinstance(node, ast.ClassDef)}
    for proto_name in (
        "RobinRunActorProtocol",
        "RobinRunStateProtocol",
        "AisToolHopSessionProtocol",
    ):
        assert proto_name in top_classes, (
            f"Bundled voice_edge.py missing structural contract class: {proto_name}"
        )

    top_ann: dict[str, str] = {}
    top_ret: dict[str, str] = {}
    for node in tree.body:
        if isinstance(node, ast.AnnAssign) and isinstance(node.target, ast.Name):
            top_ann[node.target.id] = (
                ast.get_source_segment(text, node.annotation) or ""
            )
        elif isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
            if node.returns is not None:
                top_ret[node.name] = ast.get_source_segment(text, node.returns) or ""

    for var_name in ("_RELAY_ACTIVE_ACTORS", "_RELAY_ACTIVE_ACTOR"):
        ann = top_ann.get(var_name, "")
        assert "RobinRunActorProtocol" in ann and "Any" not in ann, (
            f"{var_name} annotation degraded: {ann!r}"
        )
    assert "RobinRunStateProtocol" in top_ann.get(
        "_ROBIN_ACTIVE_RUNS", ""
    ) and "Any" not in top_ann.get("_ROBIN_ACTIVE_RUNS", "")
    for fn_name in (
        "_relay_active_actor",
        "_relay_live_actors",
        "_robin_pop_parked_stream",
        "_robin_peek_parked_stream",
    ):
        ret = top_ret.get(fn_name, "")
        assert "RobinRunActorProtocol" in ret and "Any" not in ret, (
            f"{fn_name} return annotation degraded: {ret!r}"
        )

    # Verify total AST `Any` occurrences inside type annotations stay strictly within budget (<= 1265)
    any_in_annotations = 0
    for node in ast.walk(tree):
        ann_nodes: list[ast.AST] = []
        if isinstance(node, ast.AnnAssign):
            ann_nodes.append(node.annotation)
        elif isinstance(node, ast.arg) and node.annotation is not None:
            ann_nodes.append(node.annotation)
        elif (
            isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef))
            and node.returns is not None
        ):
            ann_nodes.append(node.returns)
        for ann_node in ann_nodes:
            for sub in ast.walk(ann_node):
                if isinstance(sub, ast.Name) and sub.id == "Any":
                    any_in_annotations += 1
    assert any_in_annotations <= 1265, (
        f"Bundled voice_edge.py AST annotation Any count exceeded budget: {any_in_annotations} > 1265"
    )


@selftest(domain="build", inline=False, tags=("artifact",))
def test_build_cli_help_and_invalid_args() -> None:
    """Verify `build` CLI supports --help (rc=0) and fails closed on unknown flags (rc=2)."""
    root = project_root()
    build_script = Path(sys.executable).parent / "build"
    assert build_script.is_file(), f"Missing synced entry point script: {build_script}"

    proc_help = subprocess.run(
        [str(build_script), "--help"],
        cwd=str(root),
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc_help.returncode == 0, (
        f"`build --help` failed: rc={proc_help.returncode}\n"
        f"stdout={proc_help.stdout}\nstderr={proc_help.stderr}"
    )
    assert "Usage: uv run build" in proc_help.stdout, (
        f"Unexpected build --help output: {proc_help.stdout!r}"
    )
    assert "voice_edge.py" in proc_help.stdout, (
        f"Expected voice_edge.py in build --help output: {proc_help.stdout!r}"
    )

    proc_bad = subprocess.run(
        [str(build_script), "--bogus"],
        cwd=str(root),
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc_bad.returncode == 2, (
        f"`build --bogus` expected rc=2, got rc={proc_bad.returncode}\n"
        f"stdout={proc_bad.stdout}\nstderr={proc_bad.stderr}"
    )

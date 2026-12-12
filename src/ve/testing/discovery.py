from __future__ import annotations

import ast
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from ve.core.paths import resolve_repo_root
from ve.testing.registry import validate_selftest_metadata


@dataclass(frozen=True)
class DiscoveredTest:
    """AST-discovered @selftest metadata without importing the target module."""

    test_id: str
    domain: str
    capabilities: tuple[str, ...]
    isolation: str
    inline: bool
    tags: tuple[str, ...]
    module_name: str
    file_path: Path
    lineno: int


def _const_eval(node: ast.AST) -> Any:
    return ast.literal_eval(node)


def _extract_selftest_decorator(
    func_node: ast.FunctionDef | ast.AsyncFunctionDef,
) -> dict[str, Any] | None:
    for dec in func_node.decorator_list:
        if not isinstance(dec, ast.Call):
            continue
        func = dec.func
        dec_names = ("selftest", "register_test")
        is_selftest = (isinstance(func, ast.Name) and func.id in dec_names) or (
            isinstance(func, ast.Attribute) and func.attr in dec_names
        )
        if not is_selftest:
            continue
        domain: str | None = None
        if dec.args:
            domain = str(_const_eval(dec.args[0]))
        kwargs: dict[str, Any] = {}
        for kw in dec.keywords:
            if kw.arg is None:
                raise ValueError(
                    f"{func_node.name}: **kwargs not allowed in @selftest decorator"
                )
            kwargs[kw.arg] = _const_eval(kw.value)
        if domain is None:
            domain = str(kwargs.pop("domain", ""))
        else:
            kwargs.pop("domain", None)
        return {
            "domain": domain,
            "capabilities": tuple(kwargs.pop("capabilities", ())),
            "isolation": str(kwargs.pop("isolation", "in-process")),
            "inline": bool(kwargs.pop("inline", False)),
            "tags": tuple(kwargs.pop("tags", ())),
            "extra": kwargs,
        }
    return None


def discover_selftests(src_root: Path | None = None) -> list[DiscoveredTest]:
    """Statically discover all @selftest functions under src/ve using pure stdlib AST."""
    repo_root = resolve_repo_root()
    root = (repo_root / "src").resolve() if src_root is None else src_root.resolve()
    ve_root = root / "ve"
    if not ve_root.is_dir():
        raise RuntimeError(f"Source package directory not found: {ve_root}")

    discovered: list[DiscoveredTest] = []
    seen_ids: dict[str, Path] = {}

    for py_file in sorted(ve_root.rglob("test_*.py")):
        if "__pycache__" in py_file.parts:
            continue
        rel = py_file.relative_to(root).with_suffix("")
        module_name = ".".join(rel.parts)
        tree = ast.parse(py_file.read_text(encoding="utf-8"), filename=str(py_file))
        file_inline_values: set[bool] = set()

        for node in tree.body:
            if not isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
                continue
            meta = _extract_selftest_decorator(node)
            if meta is None:
                continue
            if meta["extra"]:
                raise ValueError(
                    f"{py_file}:{node.lineno} {node.name}: unknown @selftest keys {sorted(meta['extra'])}"
                )
            if isinstance(node, ast.AsyncFunctionDef):
                raise ValueError(
                    f"{py_file}:{node.lineno} {node.name}: @selftest must be a synchronous zero-arg def"
                )
            if (
                node.args.args
                or node.args.kwonlyargs
                or node.args.vararg
                or node.args.kwarg
            ):
                raise ValueError(
                    f"{py_file}:{node.lineno} {node.name}: @selftest must take zero parameters"
                )
            validate_selftest_metadata(
                test_id=node.name,
                domain=meta["domain"],
                capabilities=meta["capabilities"],
                isolation=meta["isolation"],
                inline=meta["inline"],
                tags=meta["tags"],
                file_path=str(py_file),
            )
            file_inline_values.add(meta["inline"])
            if node.name in seen_ids:
                raise ValueError(
                    f"Duplicate @selftest id {node.name!r} in {seen_ids[node.name]} and {py_file}"
                )
            seen_ids[node.name] = py_file
            discovered.append(
                DiscoveredTest(
                    test_id=node.name,
                    domain=meta["domain"],
                    capabilities=meta["capabilities"],
                    isolation=meta["isolation"],
                    inline=meta["inline"],
                    tags=meta["tags"],
                    module_name=module_name,
                    file_path=py_file,
                    lineno=node.lineno,
                )
            )
        if len(file_inline_values) > 1:
            raise ValueError(
                f"{py_file}: mixes inline=True and inline=False @selftest functions in one file"
            )
    return discovered

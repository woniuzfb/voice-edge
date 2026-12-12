from __future__ import annotations

import hashlib
import os
from pathlib import Path
import sys
from typing import Any


def is_singlefile_mode() -> bool:
    """Return True when running as the bundled single-file voice_edge module."""
    return not __package__


def resolve_repo_root() -> Path:
    """Resolve the repository root directory across split, bundled, and wheel modes."""
    env_override = os.environ.get("VE_REPO_ROOT", "").strip()
    if env_override:
        return Path(env_override).expanduser().resolve()
    here = Path(__file__).resolve().parent
    for candidate in (here, *here.parents):
        if (candidate / "pyproject.toml").is_file() or (candidate / "tools").is_dir():
            return candidate
    return here


def resolve_self_script_path() -> Path:
    """Resolve the self-referential voice_edge.py path without escaping candidates."""
    if is_singlefile_mode():
        return Path(__file__).resolve()
    return resolve_repo_root() / "voice_edge.py"


def resolve_tools_dir() -> Path:
    """Resolve the read-only tools helper directory."""
    return resolve_repo_root() / "tools"


def resolve_repo_models_dir() -> Path:
    """Resolve the repository-local read-only models directory."""
    return resolve_repo_root() / "models"


def resolve_external_models_dir() -> Path:
    """Resolve the external MLX models directory honoring VE_MODELS_DIR."""
    override = os.getenv("VE_MODELS_DIR")
    if override:
        return Path(override)
    return resolve_repo_root() / ".." / ".." / "models"


def resolve_optional_tests_dir() -> Path:
    """Resolve the optional legacy markdown fixture directory."""
    if is_singlefile_mode():
        return Path(__file__).resolve().with_name("tests")
    return resolve_repo_root() / "tests"


def project_root() -> Path:
    """Alias for resolve_repo_root()."""
    return resolve_repo_root()


def entry_script_path() -> Path:
    """Alias for resolve_self_script_path()."""
    return resolve_self_script_path()


def tools_dir() -> Path:
    """Alias for resolve_tools_dir()."""
    return resolve_tools_dir()


def models_dir() -> Path:
    """Alias for resolve_repo_models_dir()."""
    return resolve_repo_models_dir()


def compute_src_tree_sha256(src_dir: Path | None = None) -> str:
    """Compute a deterministic SHA-256 digest over all .py/.json/.txt bundler inputs under src/ve."""
    root = (
        src_dir.resolve()
        if src_dir is not None
        else (resolve_repo_root() / "src").resolve()
    )
    hasher = hashlib.sha256()
    input_files: list[Path] = []
    if root.is_dir():
        for dirpath, dirnames, filenames in os.walk(root):
            dirnames[:] = sorted(
                d for d in dirnames if d != "__pycache__" and not d.startswith(".")
            )
            for fname in sorted(filenames):
                if fname == ".DS_Store" or fname.endswith((".pyc", ".pyo")):
                    continue
                if fname.endswith((".py", ".json", ".txt")):
                    input_files.append(Path(dirpath) / fname)
    input_files.sort(key=lambda p: p.relative_to(root).as_posix())
    for file_path in input_files:
        rel = file_path.relative_to(root).as_posix().encode("utf-8")
        data = file_path.read_bytes()
        hasher.update(rel)
        hasher.update(b"\x00")
        hasher.update(str(len(data)).encode("ascii"))
        hasher.update(b"\x00")
        hasher.update(data)
        hasher.update(b"\n")
    return hasher.hexdigest()


def _ve_get_global(name: str) -> Any:
    """Read a module-level symbol consistently across single-file and modular modes."""
    if is_singlefile_mode():
        return globals()[name]
    for mod_name, mod in list(sys.modules.items()):
        if mod is not None and mod_name.startswith("ve.") and ".test." not in mod_name:
            mod_dict = getattr(mod, "__dict__", None)
            if isinstance(mod_dict, dict) and name in mod_dict:
                return mod_dict[name]
    for mod_name, mod in list(sys.modules.items()):
        if mod is not None and mod_name.startswith("ve."):
            mod_dict = getattr(mod, "__dict__", None)
            if isinstance(mod_dict, dict) and name in mod_dict:
                return mod_dict[name]
    raise KeyError(name)


def _ve_patch_global(name: str, value: Any) -> None:
    """Patch a module-level symbol across all loaded ve.* modules (or single-file globals)."""
    if is_singlefile_mode():
        globals()[name] = value
        return
    for mod_name, mod in list(sys.modules.items()):
        if mod is not None and mod_name.startswith("ve."):
            mod_dict = getattr(mod, "__dict__", None)
            if isinstance(mod_dict, dict) and name in mod_dict:
                mod_dict[name] = value

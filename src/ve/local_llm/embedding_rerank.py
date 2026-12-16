from __future__ import annotations
from ve.core.config import _app_log
import ve.local_llm.templates as _m_ve_local_llm_templates

from typing import (
    Any,
    Optional,
    Union,
)
from pathlib import Path
import inspect
import os

import ve.core.config as _m_ve_core_config
from ve.core.config import (
    BROWSER_MODEL_ALIASES,
    DEFAULT_EMBED_BATCH_SIZE,
    DEFAULT_EMBED_MAX_LENGTH,
    DEFAULT_LLM_ALIAS,
    EMBED_MODEL_ALIASES,
    EMBED_MODEL_ID,
    FIM_MODEL_ALIASES,
    FIM_MODEL_BACKENDS,
    FIM_MODEL_ID,
    LLM_MODEL_ALIASES,
    LLM_MODEL_BACKENDS,
    LLM_MODEL_ID,
    RERANK_MODEL_ALIASES,
    RERANK_MODEL_ID,
    VE_EMBEDDING_LOG_DEBUG,
    VE_RERANK_LOG_DEBUG,
    VLM_APC_BLOCK_SIZE,
    VLM_APC_DISK_MAX_GB,
    VLM_APC_DISK_PATH,
    VLM_APC_ENABLED,
    VLM_APC_NUM_BLOCKS,
    VLM_MTP_DRAFTER_BY_MODEL,
    VLM_MTP_ENABLED,
    _LLM_PROCESS_EXIT_MODEL_RETENTION,
    _embedding_log,
    _llm_log,
    _memory_log,
    _rerank_log,
    _vlm_log,
)
from ve.core.diagnostics import log_memory_state
from ve.protocol.fim import canonicalize_fim_special_tokens


def _ensure_vlm_drafter_loaded(
    target_model_id: str,
):
    pass
    pass
    pass
    pass

    if not VLM_MTP_ENABLED:
        return None, None

    target_model_id = str(target_model_id or "").strip()

    drafter_id = VLM_MTP_DRAFTER_BY_MODEL.get(target_model_id)

    if not drafter_id:
        return None, None

    if (
        _m_ve_core_config.MLX_VLM_DRAFT_MODEL is not None
        and _m_ve_core_config.MLX_VLM_DRAFTER_ID == drafter_id
        and _m_ve_core_config.MLX_VLM_DRAFTER_TARGET_ID == target_model_id
    ):
        return (
            _m_ve_core_config.MLX_VLM_DRAFT_MODEL,
            _m_ve_core_config.MLX_VLM_DRAFT_KIND,
        )

    _release_vlm_drafter(reason=f"switch_drafter_for:{target_model_id}")

    import importlib

    _drafters_mod = importlib.import_module("mlx_vlm.speculative.drafters")
    _load_drafter_attr, _validate_drafter_attr = (
        "load_drafter",
        "validate_drafter_compatibility",
    )
    load_drafter = getattr(_drafters_mod, _load_drafter_attr)
    validate_drafter_compatibility = getattr(_drafters_mod, _validate_drafter_attr)

    local_drafter_path = resolve_local_hf_snapshot(
        drafter_id,
        revision=None,
    )

    _vlm_log.info(
        "Loading VLM MTP drafter: target=%s drafter=%s path=%s",
        target_model_id,
        drafter_id,
        local_drafter_path,
    )

    (
        draft_model,
        resolved_kind,
    ) = load_drafter(
        local_drafter_path,
        kind="mtp",
    )

    if resolved_kind != "mtp":
        raise RuntimeError(
            f"Expected MTP drafter but load_drafter resolved kind={resolved_kind!r}"
        )

    validate_drafter_compatibility(
        _m_ve_core_config.mlx_vlm_model,
        draft_model,
        resolved_kind,
    )

    _m_ve_core_config.MLX_VLM_DRAFT_MODEL = draft_model
    _m_ve_core_config.MLX_VLM_DRAFT_KIND = resolved_kind
    _m_ve_core_config.MLX_VLM_DRAFTER_ID = drafter_id
    _m_ve_core_config.MLX_VLM_DRAFTER_TARGET_ID = target_model_id

    _vlm_log.info(
        "VLM MTP drafter loaded: drafter=%s kind=%s type=%s",
        drafter_id,
        resolved_kind,
        type(draft_model).__name__,
    )

    return draft_model, resolved_kind


def _release_vlm_drafter(
    reason: str = "",
):
    pass
    pass
    pass
    pass

    if _m_ve_core_config.MLX_VLM_DRAFT_MODEL is None:
        return

    _vlm_log.info(
        "Releasing VLM drafter: drafter=%s kind=%s target=%s reason=%s",
        _m_ve_core_config.MLX_VLM_DRAFTER_ID,
        _m_ve_core_config.MLX_VLM_DRAFT_KIND,
        _m_ve_core_config.MLX_VLM_DRAFTER_TARGET_ID,
        reason,
    )

    _m_ve_core_config.MLX_VLM_DRAFT_MODEL = None
    _m_ve_core_config.MLX_VLM_DRAFT_KIND = None
    _m_ve_core_config.MLX_VLM_DRAFTER_ID = None
    _m_ve_core_config.MLX_VLM_DRAFTER_TARGET_ID = None

    _best_effort_memory_cleanup(f"release_vlm_drafter:{reason}")


def _ensure_vlm_apc_manager(model_id: str):
    """
    Create or reuse APCManager for current VLM model.

    APC helps when multiple prompts share the same long prefix.
    """
    pass

    if not VLM_APC_ENABLED:
        return None

    model_id = str(model_id or "").strip()

    if (
        _m_ve_core_config.mlx_vlm_apc_manager is not None
        and _m_ve_core_config.MLX_VLM_APC_MODEL_ID == model_id
    ):
        return _m_ve_core_config.mlx_vlm_apc_manager

    _release_vlm_apc_manager(reason=f"switch_apc_to:{model_id}")

    # _app_log.info(
    #     f"[VLM APC] creating APCManager: model={model_id}, "
    #     f"num_blocks={VLM_APC_NUM_BLOCKS}, block_size={VLM_APC_BLOCK_SIZE}, "
    #     f"disk={VLM_APC_DISK_PATH}, disk_max_gb={VLM_APC_DISK_MAX_GB}"
    # )

    import importlib

    _apc_mod = importlib.import_module("mlx_vlm.apc")
    _apc_mgr_attr, _disk_store_attr = "APCManager", "DiskBlockStore"
    APCManager = getattr(_apc_mod, _apc_mgr_attr)
    DiskBlockStore = getattr(_apc_mod, _disk_store_attr)

    disk = DiskBlockStore(
        Path(VLM_APC_DISK_PATH).expanduser(),
        namespace=model_id.replace("/", "--"),
        max_bytes=int(VLM_APC_DISK_MAX_GB * (1 << 30)) if VLM_APC_DISK_MAX_GB else None,
    )

    _m_ve_core_config.mlx_vlm_apc_manager = APCManager(
        num_blocks=VLM_APC_NUM_BLOCKS,
        block_size=VLM_APC_BLOCK_SIZE,
        disk=disk,
    )

    _m_ve_core_config.MLX_VLM_APC_MODEL_ID = model_id

    return _m_ve_core_config.mlx_vlm_apc_manager


def _release_vlm_apc_manager(reason: str = "release_vlm_apc"):
    pass

    if _m_ve_core_config.mlx_vlm_apc_manager is None:
        return

    # _app_log.info(f"[VLM APC] releasing APCManager: {MLX_VLM_APC_MODEL_ID} ({reason})")

    # try:
    #     _app_log.info(f"[VLM APC] stats before close: {mlx_vlm_apc_manager.stats_snapshot()}")
    # except Exception:
    #     pass

    try:
        _m_ve_core_config.mlx_vlm_apc_manager.close()
    except Exception as e:
        _vlm_log.debug(f"[VLM APC] close ignored error: {e}")

    _m_ve_core_config.mlx_vlm_apc_manager = None
    _m_ve_core_config.MLX_VLM_APC_MODEL_ID = None


def is_llm_alias(model_name: Optional[str]) -> bool:
    model_name = str(model_name or "").strip()
    return model_name.startswith("LLM:")


def is_embed_alias(model_name: Optional[str]) -> bool:
    model_name = str(model_name or "").strip()
    return model_name.startswith("embed:")


def is_rerank_alias(model_name: Optional[str]) -> bool:
    model_name = str(model_name or "").strip()
    return model_name.startswith("rerank:")


def reject_wrong_model_namespace(
    model_name: Optional[str],
    expected_prefix: str,
    endpoint_name: str,
):
    model_name = str(model_name or "").strip()

    if not model_name:
        return None

    known_prefixes = ("LLM:", "FIM:", "embed:", "rerank:")

    if model_name.startswith(known_prefixes) and not model_name.startswith(
        expected_prefix
    ):
        return (
            f"Invalid model for {endpoint_name}: {model_name}. "
            f"Expected a model starting with {expected_prefix}"
        )

    return None


def resolve_llm_backend(
    model_name: Optional[str], resolved_model: Optional[str] = None
) -> str:
    raw = str(model_name or "").strip()
    model_id = resolved_model or resolve_llm_model_name(raw)

    # An explicitly requested non-default alias always wins.
    if raw and raw != DEFAULT_LLM_ALIAS and raw in LLM_MODEL_BACKENDS:
        return LLM_MODEL_BACKENDS[raw]

    # LLM:default resolves through LLM_MODEL_ID.  If that model ID is also
    # registered under a concrete alias, use the concrete alias backend rather
    # than the hard-coded backend of LLM:default.  Previously LLM:default was
    # encountered first and forced mlx_vlm even when LLM_MODEL_ID pointed to a
    # Qwen alias explicitly registered as mlx_lm.
    for alias, path in LLM_MODEL_ALIASES.items():
        if alias == DEFAULT_LLM_ALIAS:
            continue
        if model_id == path and alias in LLM_MODEL_BACKENDS:
            return LLM_MODEL_BACKENDS[alias]

    # For an unknown model used through LLM:default, keep the configured default
    # backend.  It can be overridden without editing code.
    if raw in ("", DEFAULT_LLM_ALIAS):
        backend = LLM_MODEL_BACKENDS.get(
            DEFAULT_LLM_ALIAS,
            "mlx_lm",
        ).strip()
        if backend not in {"mlx_lm", "mlx_vlm"}:
            raise ValueError("Default LLM backend must be 'mlx_lm' or 'mlx_vlm'")
        return backend

    # Direct unregistered model IDs use mlx_lm unless explicitly aliased.
    return "mlx_lm"


def resolve_fim_model_name(model_name: Optional[str]) -> str:
    model_name = str(model_name or "").strip()

    if (
        model_name.startswith("LLM:")
        or model_name.startswith("embed:")
        or model_name.startswith("rerank:")
    ):
        raise ValueError(f"Invalid FIM model alias: {model_name}")

    return FIM_MODEL_ALIASES.get(model_name, model_name) or FIM_MODEL_ID


def resolve_fim_backend(
    model_name: Optional[str], resolved_model: Optional[str] = None
) -> str:
    raw = str(model_name or "").strip()

    if raw in FIM_MODEL_BACKENDS:
        return FIM_MODEL_BACKENDS[raw]

    return "mlx_lm"


def _best_effort_memory_cleanup(reason: str = ""):
    try:
        import gc

        gc.collect()
    except Exception:
        pass

    try:
        import mlx.core as mx

        # Force a tiny eval so pending lazy ops are flushed.
        try:
            mx.eval(mx.array([0]))
        except Exception:
            pass

        if hasattr(mx, "clear_cache"):
            mx.clear_cache()
            log_memory_state("after mx.clear_cache")
        elif hasattr(mx, "metal") and hasattr(mx.metal, "clear_cache"):
            mx.metal.clear_cache()

        if hasattr(mx, "reset_peak_memory"):
            try:
                mx.reset_peak_memory()
            except Exception:
                pass
        elif hasattr(mx, "metal") and hasattr(mx.metal, "reset_peak_memory"):
            try:
                mx.metal.reset_peak_memory()
            except Exception:
                pass

    except Exception as e:
        _memory_log.debug(f"MLX cache cleanup ignored error during {reason}: {e}")


def _release_vlm_model(
    reason: str = "switch_vlm_model",
):
    pass
    pass
    pass

    _release_vlm_drafter(reason=f"target_release:{reason}")

    _release_vlm_apc_manager(reason=reason)

    if (
        _m_ve_core_config.mlx_vlm_model is None
        and _m_ve_core_config.mlx_vlm_processor is None
    ):
        return

    _vlm_log.info(
        "Releasing MLX-VLM model: %s (%s)",
        _m_ve_core_config.MLX_VLM_CURRENT_MODEL_ID,
        reason,
    )

    _m_ve_core_config.mlx_vlm_model = None
    _m_ve_core_config.mlx_vlm_processor = None
    _m_ve_core_config.MLX_VLM_CURRENT_MODEL_ID = None

    _best_effort_memory_cleanup(reason)


def _release_llm_model(reason: str = "release_llm_model"):
    pass

    if (
        _m_ve_local_llm_templates.mlx_llm_model is None
        and _m_ve_local_llm_templates.mlx_llm_tokenizer is None
    ):
        return

    _llm_log.info(
        f"Releasing MLX LLM model: {_m_ve_core_config.LLM_CURRENT_MODEL_ID} ({reason})"
    )

    _m_ve_local_llm_templates.mlx_llm_model = None
    _m_ve_local_llm_templates.mlx_llm_tokenizer = None
    _m_ve_core_config.LLM_CURRENT_MODEL_ID = None

    _best_effort_memory_cleanup(reason)


def _release_embed_model(reason: str = "switch_embed_model"):
    pass

    if (
        _m_ve_core_config.embed_model is None
        and _m_ve_core_config.embed_processor is None
    ):
        return

    _embedding_log.info(
        f"Releasing embed model: {_m_ve_core_config.embed_model_id_loaded} ({reason})"
    )

    _m_ve_core_config.embed_model = None
    _m_ve_core_config.embed_processor = None
    _m_ve_core_config.embed_model_id_loaded = None

    _best_effort_memory_cleanup(reason)


def _release_rerank_model(reason: str = "switch_rerank_model"):
    pass

    if (
        _m_ve_core_config.rerank_model is None
        and _m_ve_core_config.rerank_processor is None
    ):
        return

    _rerank_log.info(
        f"Releasing rerank model: {_m_ve_core_config.rerank_model_id_loaded} ({reason})"
    )

    _m_ve_core_config.rerank_model = None
    _m_ve_core_config.rerank_processor = None
    _m_ve_core_config.rerank_model_id_loaded = None

    _best_effort_memory_cleanup(reason)


def is_jina_official_mlx_reranker(model_id: Optional[str]) -> bool:
    name = str(model_id or "").lower()
    return "jina-reranker-v3-mlx" in name


def resolve_llm_model_name(model_name: Optional[str]) -> str:
    model_name = str(model_name or "").strip()

    if model_name in BROWSER_MODEL_ALIASES:
        raise ValueError(
            f"Browser model {model_name} must be dispatched through its direct browser route"
        )

    if model_name.startswith("embed:") or model_name.startswith("rerank:"):
        raise ValueError(f"Invalid LLM model alias: {model_name}")

    return LLM_MODEL_ALIASES.get(model_name, model_name) or LLM_MODEL_ID


def resolve_embed_model_name(model_name: Optional[str]) -> str:
    model_name = str(model_name or "").strip()

    if model_name.startswith("LLM:") or model_name.startswith("rerank:"):
        raise ValueError(f"Invalid embedding model alias: {model_name}")

    return EMBED_MODEL_ALIASES.get(model_name, model_name) or EMBED_MODEL_ID


def resolve_rerank_model_name(model_name: Optional[str]) -> str:
    model_name = str(model_name or "").strip()

    if model_name.startswith("LLM:") or model_name.startswith("embed:"):
        raise ValueError(f"Invalid rerank model alias: {model_name}")

    return RERANK_MODEL_ALIASES.get(model_name, model_name) or RERANK_MODEL_ID


def normalize_stop_sequences(stop, fim_profile: Optional[dict] = None) -> list:
    if stop is None:
        stops = []
    elif isinstance(stop, str):
        stops = [stop]
    elif isinstance(stop, list):
        stops = [str(x) for x in stop if str(x)]
    else:
        stops = [str(stop)]

    normalized = []

    for s in stops:
        s2 = canonicalize_fim_special_tokens(s, fim_profile)

        for item in (s, s2):
            if item and item not in normalized:
                normalized.append(item)

    return normalized


def cut_at_suffix_overlap(
    text: str, suffix: Optional[str], min_overlap: int = 8
) -> tuple[str, bool]:
    """
    If generated text starts to reproduce the suffix, cut before the overlap.

    Example:
    suffix = "\\n\\nprint(add(1, 2))"
    text = "return a + b\\n\\nprint(add(1, 2))"
    -> "return a + b"
    """
    if not text or not suffix:
        return text or "", False

    suffix = str(suffix)

    # 1. Exact suffix occurrence.
    idx = text.find(suffix)
    if idx != -1:
        return text[:idx], True

    # 2. Try stripped suffix occurrence.
    suffix_stripped = suffix.strip()
    if suffix_stripped:
        idx = text.find(suffix_stripped)
        if idx != -1:
            # Also trim whitespace before repeated suffix.
            return text[:idx].rstrip(), True

    # 3. Suffix-prefix overlap at end of generated text.
    max_overlap = min(len(text), len(suffix))

    for n in range(max_overlap, min_overlap - 1, -1):
        if text[-n:] == suffix[:n]:
            return text[:-n].rstrip(), True

    # 4. Stripped suffix-prefix overlap.
    if suffix_stripped:
        max_overlap = min(len(text), len(suffix_stripped))
        for n in range(max_overlap, min_overlap - 1, -1):
            if text[-n:] == suffix_stripped[:n]:
                return text[:-n].rstrip(), True

    return text, False


def _release_llm_worker_models():
    """Fully unload worker models during normal runtime, including MLX cache cleanup."""
    _llm_log.info("Releasing LLM worker models...")

    _release_llm_model(reason="worker_release")
    _release_embed_model(reason="worker_release")
    _release_rerank_model(reason="worker_release")
    _release_vlm_model(reason="worker_release")

    _best_effort_memory_cleanup("worker_release")

    _llm_log.info("LLM worker models released")


def _detach_llm_worker_models_for_process_exit():
    """Detach worker model ownership without invoking native MLX teardown.

    The process is already exiting. Keep strong references in a process-lifetime retention
    container, clear all business-visible globals and identifiers, and return immediately.
    This deliberately skips model release helpers, APC close, gc.collect(), and MLX/Metal
    cache cleanup because those native paths can block indefinitely during shutdown.
    """
    pass
    pass
    pass
    pass
    pass
    pass
    pass

    retained = (
        _m_ve_local_llm_templates.mlx_llm_model,
        _m_ve_local_llm_templates.mlx_llm_tokenizer,
        _m_ve_core_config.embed_model,
        _m_ve_core_config.embed_processor,
        _m_ve_core_config.rerank_model,
        _m_ve_core_config.rerank_processor,
        _m_ve_core_config.mlx_vlm_model,
        _m_ve_core_config.mlx_vlm_processor,
        _m_ve_core_config.mlx_vlm_apc_manager,
        _m_ve_core_config.MLX_VLM_DRAFT_MODEL,
    )
    _LLM_PROCESS_EXIT_MODEL_RETENTION.extend(
        value for value in retained if value is not None
    )

    _m_ve_local_llm_templates.mlx_llm_model = None
    _m_ve_local_llm_templates.mlx_llm_tokenizer = None
    _m_ve_core_config.LLM_CURRENT_MODEL_ID = None
    _m_ve_core_config.embed_model = None
    _m_ve_core_config.embed_processor = None
    _m_ve_core_config.embed_model_id_loaded = None
    _m_ve_core_config.rerank_model = None
    _m_ve_core_config.rerank_processor = None
    _m_ve_core_config.rerank_model_id_loaded = None
    _m_ve_core_config.mlx_vlm_model = None
    _m_ve_core_config.mlx_vlm_processor = None
    _m_ve_core_config.MLX_VLM_CURRENT_MODEL_ID = None
    _m_ve_core_config.mlx_vlm_apc_manager = None
    _m_ve_core_config.MLX_VLM_APC_MODEL_ID = None
    _m_ve_core_config.MLX_VLM_DRAFT_MODEL = None
    _m_ve_core_config.MLX_VLM_DRAFT_KIND = None
    _m_ve_core_config.MLX_VLM_DRAFTER_ID = None
    _m_ve_core_config.MLX_VLM_DRAFTER_TARGET_ID = None

    _llm_log.debug(
        "Detached LLM worker models for process exit: retained_objects=%d",
        len(_LLM_PROCESS_EXIT_MODEL_RETENTION),
    )


def _load_jina_official_mlx_reranker_in_worker(model_id: str):
    """
    Load official jinaai/jina-reranker-v3-mlx.

    This repo provides its own rerank.py / MLXReranker API.
    It expects config.json and projector.safetensors to be available
    relative to the model repo directory, so we load from the HF snapshot
    and temporarily chdir into that directory during construction.
    """
    _rerank_log.info(f"Loading official Jina MLX reranker: {model_id}")

    import importlib.util

    from huggingface_hub import snapshot_download

    try:
        local_dir = Path(
            snapshot_download(
                model_id,
                local_files_only=True,
            )
        ).resolve()

        _rerank_log.info(
            "Using cached Jina reranker snapshot: %s",
            local_dir,
        )

    except Exception:
        _rerank_log.info(
            "Cached Jina reranker unavailable; checking Hugging Face: %s",
            model_id,
        )

        local_dir = Path(
            snapshot_download(
                model_id,
                local_files_only=False,
            )
        ).resolve()

    rerank_py = local_dir / "rerank.py"
    config_json = local_dir / "config.json"
    projector_path = local_dir / "projector.safetensors"

    missing = []
    for p in (rerank_py, config_json, projector_path):
        if not p.exists():
            missing.append(str(p))

    if missing:
        raise FileNotFoundError(
            "Official Jina MLX reranker snapshot is missing required files:\n"
            + "\n".join(missing)
        )

    # Import rerank.py from this snapshot explicitly.
    # Avoid plain "import rerank", because another rerank.py may already
    # be cached in sys.modules or found earlier on sys.path.
    module_name = "jina_reranker_v3_mlx_rerank"
    spec = importlib.util.spec_from_file_location(module_name, str(rerank_py))

    if spec is None or spec.loader is None:
        raise RuntimeError(f"Failed to load rerank.py from {rerank_py}")

    rerank_module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(rerank_module)

    MLXReranker = rerank_module.MLXReranker

    cwd = os.getcwd()

    try:
        # Important:
        # rerank.py may use relative paths such as "projector.safetensors".
        # chdir makes MLXReranker() model-card style work.
        os.chdir(str(local_dir))

        sig = inspect.signature(MLXReranker)
        params = sig.parameters

        kwargs = {}

        if "model_path" in params:
            kwargs["model_path"] = str(local_dir)

        if "projector_path" in params:
            kwargs["projector_path"] = str(projector_path)

        try:
            reranker = MLXReranker(**kwargs)
        except TypeError as e:
            _rerank_log.debug(
                f"MLXReranker kwargs failed ({kwargs}), retrying no-arg init: {e}"
            )
            reranker = MLXReranker()

    finally:
        os.chdir(cwd)

    _rerank_log.info(f"Official Jina MLX reranker loaded from: {local_dir}")
    return reranker, None


def _load_mlx_embedding_model_in_worker(model_id: str):
    """
    Load an mlx-embeddings model inside the LLM worker thread.

    Works for:
    - standard text embedding models
    - Qwen3-VL Embedding / Reranker models that expose model.process(...)
    """
    if not model_id:
        return None, None

    _rerank_log.info(f"Loading MLX embedding/rerank model in LLM worker: {model_id}")

    import importlib

    _embed_load_attr = "load"
    try:
        mlx_embed_load = getattr(
            importlib.import_module("mlx_embeddings"), _embed_load_attr
        )
    except Exception:
        mlx_embed_load = getattr(
            importlib.import_module("mlx_embeddings.utils"), _embed_load_attr
        )

    model, processor = mlx_embed_load(model_id)

    _rerank_log.info(f"MLX embedding/rerank model loaded: {model_id}")
    return model, processor


def is_qwen3_vl_model(model_id: Optional[str]) -> bool:
    name = str(model_id or "").lower()
    return "qwen3-vl" in name


def _debug_embed(msg: str, **kwargs):
    if not VE_EMBEDDING_LOG_DEBUG:
        return

    try:
        details = " | ".join(f"{k}={v}" for k, v in kwargs.items())
        _embedding_log.info("[EMBED DEBUG] %s | %s", msg, details)
    except Exception:
        pass


def _debug_rerank(msg: str, **kwargs):
    if not VE_RERANK_LOG_DEBUG:
        return

    try:
        details = " | ".join(f"{k}={v}" for k, v in kwargs.items())
        _rerank_log.info("[RERANK DEBUG] %s | %s", msg, details)
    except Exception:
        pass


def _ensure_embed_model_loaded(model_id: Optional[str] = None):
    pass

    model_id = resolve_embed_model_name(model_id)

    if not model_id:
        return

    if (
        _m_ve_core_config.embed_model is not None
        and _m_ve_core_config.embed_model_id_loaded == model_id
    ):
        return

    # Model is changing: release old one first.
    if (
        _m_ve_core_config.embed_model is not None
        or _m_ve_core_config.embed_processor is not None
    ):
        _release_embed_model(reason=f"switch_embed_model_to:{model_id}")

    _m_ve_core_config.embed_model, _m_ve_core_config.embed_processor = (
        _load_mlx_embedding_model_in_worker(model_id)
    )
    _m_ve_core_config.embed_model_id_loaded = model_id

    _debug_embed(
        "model_loaded",
        model=model_id,
        is_qwen3_vl=is_qwen3_vl_model(model_id),
        model_type=type(_m_ve_core_config.embed_model),
        processor_type=type(_m_ve_core_config.embed_processor),
    )


def _ensure_rerank_model_loaded(model_id: Optional[str] = None):
    pass

    model_id = resolve_rerank_model_name(model_id)

    if not model_id:
        return

    if (
        _m_ve_core_config.rerank_model is not None
        and _m_ve_core_config.rerank_model_id_loaded == model_id
    ):
        return

    # Model is changing: release old one first.
    if (
        _m_ve_core_config.rerank_model is not None
        or _m_ve_core_config.rerank_processor is not None
    ):
        _release_rerank_model(reason=f"switch_rerank_model_to:{model_id}")

    if is_jina_official_mlx_reranker(model_id):
        _m_ve_core_config.rerank_model, _m_ve_core_config.rerank_processor = (
            _load_jina_official_mlx_reranker_in_worker(model_id)
        )
    else:
        _m_ve_core_config.rerank_model, _m_ve_core_config.rerank_processor = (
            _load_mlx_embedding_model_in_worker(model_id)
        )

    _m_ve_core_config.rerank_model_id_loaded = model_id

    _debug_rerank(
        "model_loaded",
        model=model_id,
        jina_official=is_jina_official_mlx_reranker(model_id),
        is_qwen3_vl=is_qwen3_vl_model(model_id),
        model_type=type(_m_ve_core_config.rerank_model),
        processor_type=type(_m_ve_core_config.rerank_processor),
    )

    _debug_rerank_model_capabilities(
        _m_ve_core_config.rerank_model, _m_ve_core_config.rerank_processor
    )


def _mlx_to_list(x: Any) -> list[Any]:
    """Convert an MLX/NumPy-like value to a concrete Python list."""
    try:
        import mlx.core as mx

        mx.eval(x)
    except Exception:
        pass

    tolist = getattr(x, "tolist", None)
    if callable(tolist):
        converted = tolist()
        return converted if isinstance(converted, list) else [converted]

    if isinstance(x, (str, bytes, bytearray, dict)):
        raise TypeError(f"Cannot convert {type(x).__name__} to a numeric list")

    try:
        return list(x)
    except TypeError as exc:
        raise TypeError(
            f"Cannot convert non-iterable {type(x).__name__} to a list"
        ) from exc


def _embed_texts_standard_in_worker(
    model,
    tokenizer,
    texts: Union[str, list[str]],
    batch_size: int = DEFAULT_EMBED_BATCH_SIZE,
    max_length: int = DEFAULT_EMBED_MAX_LENGTH,
) -> list:
    """
    Standard text embedding path:

        tokenizer.batch_encode_plus(...)
        outputs = model(input_ids, attention_mask=...)
        embeddings = outputs.text_embeds

    Suitable for:
    - ModernBERT embedding models
    - voyage-4-nano converted via mlx_embeddings.convert
    - other standard text embedding models
    """
    if model is None or tokenizer is None:
        raise RuntimeError("Embed model/tokenizer is not loaded")

    if isinstance(texts, str):
        texts = [texts]

    texts = [str(t) for t in texts]

    if not texts:
        return []

    import mlx.core as mx

    all_vectors = []

    for i in range(0, len(texts), batch_size):
        batch = texts[i : i + batch_size]

        _debug_embed(
            "standard_batch",
            batch_size=len(batch),
            model=_m_ve_core_config.embed_model_id_loaded,
        )

        # Preferred HF tokenizer-style batch API.
        if hasattr(tokenizer, "batch_encode_plus"):
            inputs = tokenizer.batch_encode_plus(
                batch,
                return_tensors="mlx",
                padding=True,
                truncation=True,
                max_length=max_length,
            )
        else:
            # Fallback for tokenizer.__call__
            inputs = tokenizer(
                batch,
                return_tensors="mlx",
                padding=True,
                truncation=True,
                max_length=max_length,
            )

        input_ids = inputs["input_ids"]
        attention_mask = inputs.get("attention_mask", None)

        if attention_mask is not None:
            outputs = model(
                input_ids,
                attention_mask=attention_mask,
            )
        else:
            outputs = model(input_ids)

        embeddings = getattr(outputs, "text_embeds", None)

        if embeddings is None:
            _debug_mlx_embedding_output(outputs)
            raise RuntimeError(
                f"Embedding output has no text_embeds; output={type(outputs)}"
            )

        mx.eval(embeddings)

        _debug_embed(
            "standard_output",
            shape=getattr(embeddings, "shape", None),
        )

        all_vectors.extend(embeddings.tolist())

    return all_vectors


def _debug_rerank_model_capabilities(model, processor):
    if not VE_RERANK_LOG_DEBUG:
        return

    try:
        _rerank_log.info("Rerank model type: %s", type(model))
        _rerank_log.info("Rerank processor type: %s", type(processor))

        public_methods = [name for name in dir(model) if not name.startswith("_")]

        interesting = [
            name
            for name in public_methods
            if any(
                k in name.lower()
                for k in [
                    "rank",
                    "rerank",
                    "score",
                    "process",
                    "predict",
                    "forward",
                    "generate",
                ]
            )
        ]

        _rerank_log.info("Rerank model interesting methods: %s", interesting)

        try:
            import inspect

            for name in interesting:
                obj = getattr(model, name, None)
                if callable(obj):
                    try:
                        _rerank_log.info(
                            "Method %s signature: %s",
                            name,
                            inspect.signature(obj),
                        )
                    except Exception:
                        pass
        except Exception:
            pass

    except Exception as e:
        _rerank_log.debug("Rerank model capability debug failed: %s", e)


def _debug_mlx_embedding_output(output):
    if not (VE_EMBEDDING_LOG_DEBUG or VE_RERANK_LOG_DEBUG):
        return

    try:
        _embedding_log.info("mlx-embeddings output type: %s", type(output))

        attrs = [name for name in dir(output) if not name.startswith("_")]

        interesting = [
            name
            for name in attrs
            if any(
                k in name.lower()
                for k in ["score", "logit", "embed", "hidden", "prob", "rank"]
            )
        ]

        _embedding_log.info("mlx-embeddings output interesting attrs: %s", interesting)

        for name in interesting:
            try:
                val = getattr(output, name)
                shape = getattr(val, "shape", None)
                _embedding_log.info(
                    "output.%s type=%s shape=%s",
                    name,
                    type(val),
                    shape,
                )
            except Exception:
                pass

    except Exception as e:
        _embedding_log.debug("mlx embedding output debug failed: %s", e)


def resolve_local_hf_snapshot(
    model_id: str,
    *,
    revision: Optional[str] = None,
) -> str:
    """
    Resolve a model reference to an existing local directory.

    Rules:
    1. Existing local paths are returned directly.
    2. Hugging Face repo IDs are resolved from the local Hub cache only.
    3. No network download or remote metadata request is allowed.
    """
    raw = str(model_id or "").strip()

    if not raw:
        raise ValueError("Model id/path is empty")

    expanded = Path(raw).expanduser()

    # Existing local model directory.
    if _is_local_model_path(raw):
        resolved = expanded.resolve()

        if not resolved.exists():
            raise FileNotFoundError(f"Local model path does not exist: {resolved}")

        if not resolved.is_dir():
            raise NotADirectoryError(f"Local model path is not a directory: {resolved}")

        _app_log.info(
            "Using explicit local model path: %s",
            resolved,
        )

        return str(resolved)

    from huggingface_hub import snapshot_download
    from huggingface_hub.errors import LocalEntryNotFoundError

    try:
        local_path = snapshot_download(
            repo_id=raw,
            revision=revision,
            local_files_only=True,
        )
    except LocalEntryNotFoundError as exc:
        revision_text = revision or "cached main"

        raise FileNotFoundError(
            f"Model is not available in the local Hugging Face cache: "
            f"repo={raw}, revision={revision_text}. "
            f"Download it before starting the offline server."
        ) from exc

    resolved = Path(local_path).resolve()

    _app_log.info(
        "Resolved cached Hugging Face model: repo=%s revision=%s path=%s",
        raw,
        revision or "local refs/main",
        resolved,
    )

    return str(resolved)


def _is_local_model_path(model_id: str) -> bool:
    """
    Return True if model_id already points to a local file-system path.

    Supports:
    - absolute paths
    - relative paths beginning with ./ or ../
    - expanded home paths such as ~/Documents/models/model
    """
    raw = str(model_id or "").strip()

    if not raw:
        return False

    expanded = Path(raw).expanduser()

    return (
        expanded.is_absolute()
        or raw.startswith("./")
        or raw.startswith("../")
        or raw.startswith("~/")
        or expanded.exists()
    )

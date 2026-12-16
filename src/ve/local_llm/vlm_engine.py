from __future__ import annotations
from ve.local_llm.embedding_rerank import resolve_local_hf_snapshot
from ve.local_llm.embedding_rerank import _debug_mlx_embedding_output

from typing import (
    Any,
    Optional,
    Union,
    cast,
)
import base64
import json
import math
import numpy as np
import os
import queue
import threading
import time

import ve.core.config as _m_ve_core_config
import ve.local_llm.embedding_rerank as _m_ve_local_llm_embedding_rerank
import ve.local_llm.templates as _m_ve_local_llm_templates
import ve.protocol.model_parser as _m_ve_protocol_model_parser
from ve.core.config import (
    AGGRESSIVE_RELEASE_AUX_ON_VLM_LOAD,
    DEFAULT_EMBED_BATCH_SIZE,
    DEFAULT_FIM_ALIAS,
    DEFAULT_LLM_ALIAS,
    DEFAULT_RERANK_BATCH_SIZE,
    DEFAULT_RERANK_INSTRUCTION,
    EMBED_MODEL_ID,
    FIM_MODEL_ALIASES,
    LLM_CONTROL_FIFO,
    LLM_FORCED_MODEL_LOCK,
    LLM_MODEL_ALIASES,
    LLM_MODEL_BACKENDS,
    LLM_MODEL_ID,
    MODEL_REVISIONS,
    RERANK_MODEL_ID,
    SERVER_SHUTTING_DOWN,
    VLM_KV_BITS,
    VLM_KV_GROUP_SIZE,
    VLM_KV_QUANT_SCHEME,
    VLM_MTP_DRAFT_BLOCK_SIZE,
    VLM_MTP_ENABLED,
    VLM_QUANTIZED_KV_START,
    VLM_STOP_SEQUENCES,
    _app_log,
    _llm_log,
    _rerank_log,
    _vlm_log,
)
from ve.core.media_deps import VLM_NO_TOOL_SYSTEM_GUARD
from ve.protocol.sse import (
    DISABLED_REASONING_EFFORTS,
    _normalize_max_tokens,
    resolve_thinking_enabled_from_body,
    safe_normalize_reasoning_effort,
)


def _embed_qwen3_vl_in_worker(
    model,
    processor,
    items: Union[str, list, dict],
) -> list:
    """
    Qwen3-VL embedding path:

        embeddings = model.process(items, processor=processor)

    items can be:
    - "text"
    - ["text1", "text2"]
    - [{"text": "..."}, {"image": "..."}, {"text": "...", "image": "..."}]
    """
    if model is None or processor is None:
        raise RuntimeError("Qwen3-VL embed model/processor is not loaded")

    import mlx.core as mx

    if isinstance(items, str):
        inputs = [{"text": items}]
    elif isinstance(items, dict):
        inputs = [items]
    elif isinstance(items, list):
        inputs = []
        for item in items:
            if isinstance(item, dict):
                inputs.append(item)
            else:
                inputs.append({"text": str(item)})
    else:
        inputs = [{"text": str(items)}]

    if not inputs:
        return []

    _m_ve_local_llm_embedding_rerank._debug_embed(
        "qwen3_vl_process",
        count=len(inputs),
        model=_m_ve_core_config.embed_model_id_loaded,
    )

    embeddings = model.process(inputs, processor=processor)
    mx.eval(embeddings)

    _m_ve_local_llm_embedding_rerank._debug_embed(
        "qwen3_vl_output",
        shape=getattr(embeddings, "shape", None),
    )

    return embeddings.tolist()


def _embed_texts_in_worker(
    model,
    processor,
    texts: Union[str, list[str], list[dict], dict],
    batch_size: int = DEFAULT_EMBED_BATCH_SIZE,
) -> list:
    """
    Main embedding dispatcher.

    - Qwen3-VL models use model.process(...)
    - Standard text embedding models use batch_encode_plus -> model -> text_embeds
    """
    model_id = _m_ve_core_config.embed_model_id_loaded or EMBED_MODEL_ID

    if _m_ve_local_llm_embedding_rerank.is_qwen3_vl_model(model_id):
        return _embed_qwen3_vl_in_worker(
            model,
            processor,
            texts,
        )

    if not isinstance(texts, str) and not all(isinstance(item, str) for item in texts):
        raise TypeError("Standard embedding backend requires text input")
    text_input = cast(Union[str, list[str]], texts)
    return _m_ve_local_llm_embedding_rerank._embed_texts_standard_in_worker(
        model,
        processor,
        text_input,
        batch_size=batch_size,
    )


def _try_extract_scores_from_output(
    output,
    expected_len: int,
):
    """
    Try extracting native rerank scores from model output.

    Supports:
    - raw MLX array with shape (num_docs,)
    - raw MLX array with shape (num_docs, 1)
    - object attrs: scores / relevance_scores / logits
    - dict keys: scores / relevance_scores / logits
    - flat Python lists / tuples returned through those fields

    Returns:
        list[float] or None
    """
    if output is None or expected_len < 0:
        return None

    import mlx.core as mx

    def normalize_scores(value):
        """
        Convert one candidate value to list[float].

        Returns None when:
        - the shape is unsupported;
        - the result is nested;
        - conversion fails;
        - the number of scores does not match expected_len.
        """
        if value is None:
            return None

        try:
            mx.eval(value)
        except Exception:
            # value may be a regular Python list/tuple rather
            # than an MLX array. Conversion below can still work.
            pass

        shape = getattr(value, "shape", None)

        if shape is not None:
            try:
                normalized_shape = tuple(int(dim) for dim in shape)
            except Exception:
                return None

            if normalized_shape == (expected_len, 1):
                try:
                    value = value[:, 0]
                except Exception:
                    return None

            elif normalized_shape != (expected_len,):
                # In particular, reject classification logits such as
                # (N, 2). They are not one native score per document.
                return None

        try:
            values = _m_ve_local_llm_embedding_rerank._mlx_to_list(value)
        except Exception:
            return None

        if not isinstance(values, (list, tuple)):
            return None

        if len(values) != expected_len:
            return None

        # Explicitly reject nested output. This also prevents accidentally
        # accepting shapes such as (N, 2) when shape metadata is unavailable.
        if any(isinstance(item, (list, tuple)) for item in values):
            return None

        try:
            return [float(item) for item in values]
        except (TypeError, ValueError, OverflowError):
            return None

    # Case 1: output itself is an array/list of scores.
    scores = normalize_scores(output)

    if scores is not None:
        return scores

    # Case 2: scores stored in an output-object attribute.
    for attr in (
        "scores",
        "relevance_scores",
        "logits",
    ):
        try:
            value = getattr(output, attr, None)
        except Exception:
            continue

        scores = normalize_scores(value)

        if scores is not None:
            return scores

    # Case 3: scores stored in a dictionary.
    if isinstance(output, dict):
        for key in (
            "scores",
            "relevance_scores",
            "logits",
        ):
            if key not in output:
                continue

            scores = normalize_scores(output[key])

            if scores is not None:
                return scores

    return None


def _parse_embedding_dimensions(value) -> Optional[int]:
    if value is None:
        return None

    try:
        dimensions = int(value)
    except (TypeError, ValueError) as exc:
        raise ValueError("dimensions must be an integer") from exc

    if dimensions <= 0:
        raise ValueError("dimensions must be greater than 0")

    return dimensions


def _l2_normalize_vector(vec: list[float]) -> list:
    try:
        arr = np.asarray(vec, dtype=np.float32)
        norm = float(np.linalg.norm(arr))

        if norm > 0:
            arr = arr / norm

        return [float(x) for x in arr.tolist()]

    except Exception:
        # Fallback pure Python
        vals = [float(x) for x in vec]
        norm = math.sqrt(sum(x * x for x in vals))

        if norm > 0:
            vals = [x / norm for x in vals]

        return vals


def _apply_embedding_dimensions(
    vectors: list,
    dimensions: Optional[int],
    normalize_after_truncate: bool = True,
) -> list:
    if dimensions is None:
        return vectors

    out = []

    for vec in vectors:
        if len(vec) < dimensions:
            raise ValueError(
                f"Requested dimensions={dimensions}, but embedding has only {len(vec)} dimensions"
            )

        new_vec = [float(x) for x in vec[:dimensions]]

        if normalize_after_truncate:
            new_vec = _l2_normalize_vector(new_vec)

        out.append(new_vec)

    return out


def _encode_embedding_vector(vec: list[float], encoding_format: str):
    if encoding_format == "float":
        return [float(x) for x in vec]

    if encoding_format == "base64":
        arr = np.asarray(vec, dtype=np.float32)
        return base64.b64encode(arr.tobytes()).decode("ascii")

    raise ValueError("encoding_format must be 'float' or 'base64'")


def _embedding_similarity_rerank_in_worker(
    query: str,
    docs: list[str],
    batch_size: int = DEFAULT_EMBED_BATCH_SIZE,
) -> tuple[list[float], str]:
    """
    Fallback rerank by embedding similarity using configured embed model.

    This is not native cross-encoder reranking.
    """
    import mlx.core as mx

    embed_model_id = _m_ve_local_llm_embedding_rerank.resolve_embed_model_name(
        EMBED_MODEL_ID
    )
    _m_ve_local_llm_embedding_rerank._ensure_embed_model_loaded(embed_model_id)

    texts = [f"Query: {query}"] + [f"Document: {doc}" for doc in docs]

    vectors = _embed_texts_in_worker(
        _m_ve_core_config.embed_model,
        _m_ve_core_config.embed_processor,
        texts,
        batch_size=batch_size,
    )

    if not vectors or len(vectors) < 2:
        return [], "embedding_dot_product_empty"

    q = mx.array(vectors[0])
    d = mx.array(vectors[1:])

    scores = mx.matmul(d, q)

    try:
        mx.eval(scores)
    except Exception:
        pass

    method = f"embedding_dot_product:{_m_ve_core_config.embed_model_id_loaded or EMBED_MODEL_ID}"

    _m_ve_local_llm_embedding_rerank._debug_rerank(
        "embedding_fallback",
        method=method,
        count=len(docs),
    )

    raw_scores: Any = scores.tolist()
    if isinstance(raw_scores, list):
        score_list = [float(x) for x in raw_scores]  # pyright: ignore[reportArgumentType]
    else:
        score_list = [float(raw_scores)]  # pyright: ignore[reportArgumentType]
    return score_list, method


def _rerank_qwen3_vl_in_worker(
    model,
    processor,
    query: str,
    docs: list,
    instruction: str = DEFAULT_RERANK_INSTRUCTION,
) -> tuple[list[float], str]:
    """
    Native Qwen3-VL Reranker path:

        scores = model.process(inputs, processor=processor)

    docs may be:
    - list[str]
    - list[dict], e.g. {"text": "..."}, {"image": "..."}, {"text": "...", "image": "..."}
    """
    if model is None or processor is None:
        raise RuntimeError("Qwen3-VL rerank model/processor is not loaded")

    query = str(query or "").strip()

    if not query:
        raise RuntimeError("Rerank query is empty")

    documents = []

    for d in docs:
        if isinstance(d, dict):
            documents.append(d)
        else:
            documents.append({"text": str(d)})

    if not documents:
        return [], "native_qwen3_vl_empty"

    inputs = {
        "instruction": instruction,
        "query": {"text": query},
        "documents": documents,
    }

    _m_ve_local_llm_embedding_rerank._debug_rerank(
        "qwen3_vl_process",
        docs=len(documents),
        model=_m_ve_core_config.rerank_model_id_loaded,
    )

    output = model.process(inputs, processor=processor)

    scores = _try_extract_scores_from_output(
        output,
        expected_len=len(documents),
    )

    if scores is None:
        _debug_mlx_embedding_output(output)
        raise RuntimeError(
            f"Qwen3-VL reranker did not return native scores; output={type(output)}"
        )

    _m_ve_local_llm_embedding_rerank._debug_rerank(
        "qwen3_vl_scores",
        scores=scores[:5],
        count=len(scores),
    )

    return (
        scores,
        f"native_qwen3_vl_process:{_m_ve_core_config.rerank_model_id_loaded or RERANK_MODEL_ID}",
    )


def _rerank_jina_official_mlx_in_worker(
    reranker,
    query: str,
    docs: list,
) -> tuple[list[float], str]:
    """
    Native Jina MLX rerank path.

    Official API:
        results = reranker.rerank(query, documents)

    Expected result item:
        {
            "document": ...,
            "relevance_score": float,
            "index": int,
            ...
        }
    """
    query = str(query or "").strip()

    if not query:
        raise RuntimeError("Rerank query is empty")

    documents = [
        d["text"] if isinstance(d, dict) and "text" in d else str(d) for d in docs
    ]

    if not documents:
        return [], "native_jina_mlx_empty"

    _m_ve_local_llm_embedding_rerank._debug_rerank(
        "jina_official_rerank",
        docs=len(documents),
        model=_m_ve_core_config.rerank_model_id_loaded,
    )

    results = reranker.rerank(
        query,
        documents,
        top_n=None,
        return_embeddings=False,
    )

    scores = [0.0 for _ in documents]

    for item in results:
        idx = item.get("index")
        score = item.get("relevance_score")

        if idx is None or score is None:
            continue

        if 0 <= int(idx) < len(scores):
            scores[int(idx)] = float(score)

    _m_ve_local_llm_embedding_rerank._debug_rerank(
        "jina_official_scores",
        scores=scores[:5],
        count=len(scores),
    )

    return scores, f"native_jina_mlx:{_m_ve_core_config.rerank_model_id_loaded}"


def _rerank_in_worker(
    model,
    processor,
    query: str,
    docs: list,
    batch_size: int = DEFAULT_RERANK_BATCH_SIZE,
) -> tuple[list[float], str]:
    """
    Rerank dispatcher.

    Routes:
    - jinaai/jina-reranker-v3-mlx -> MLXReranker.rerank(...)
    - Qwen3-VL Reranker -> model.process(...)
    - Other mlx-embeddings models -> native process/rank if available
    - Fallback -> embedding dot product
    """
    if model is None:
        raise RuntimeError("Rerank model is not loaded")

    query = str(query or "").strip()

    if not query:
        raise RuntimeError("Rerank query is empty")

    if not docs:
        return [], "rerank_empty"

    model_id = _m_ve_core_config.rerank_model_id_loaded or RERANK_MODEL_ID

    # 1. Official Jina MLX reranker
    if _m_ve_local_llm_embedding_rerank.is_jina_official_mlx_reranker(model_id):
        return _rerank_jina_official_mlx_in_worker(
            model,
            query,
            docs,
        )

    # 2. Qwen3-VL native reranker
    if _m_ve_local_llm_embedding_rerank.is_qwen3_vl_model(model_id):
        return _rerank_qwen3_vl_in_worker(
            model,
            processor,
            query,
            docs,
            instruction=DEFAULT_RERANK_INSTRUCTION,
        )

    # 3. Generic mlx-embeddings native process
    if hasattr(model, "process"):
        try:
            inputs = {
                "query": {"text": query},
                "documents": [
                    d if isinstance(d, dict) else {"text": str(d)} for d in docs
                ],
            }

            output = model.process(inputs, processor=processor)

            scores = _try_extract_scores_from_output(
                output,
                expected_len=len(docs),
            )

            if scores is not None:
                return scores, f"native_process:{model_id}"

            _debug_mlx_embedding_output(output)

        except Exception as e:
            _rerank_log.debug(f"Rerank model.process fallback: {e}")

    # 4. Other native methods
    for method_name in ("rerank", "rank"):
        method = getattr(model, method_name, None)

        if callable(method):
            try:
                output = method(
                    query=query,
                    documents=docs,
                    processor=processor,
                )

                scores = _try_extract_scores_from_output(
                    output,
                    expected_len=len(docs),
                )

                if scores is not None:
                    return scores, f"native_{method_name}:{model_id}"

                raw_scores = _m_ve_local_llm_embedding_rerank._mlx_to_list(output)
                return [
                    float(x) for x in raw_scores
                ], f"native_{method_name}:{model_id}"

            except Exception as e:
                _rerank_log.debug(f"Rerank {method_name} fallback: {e}")

    # 5. Fallback
    _rerank_log.warning(
        "Rerank model did not expose native scores; "
        "falling back to embedding similarity with embed model"
    )

    return _embedding_similarity_rerank_in_worker(
        query=query,
        docs=[
            str(d) if not isinstance(d, dict) else json.dumps(d, ensure_ascii=False)
            for d in docs
        ],
        batch_size=DEFAULT_EMBED_BATCH_SIZE,
    )


def _messages_to_vlm_plain_prompt(
    messages: list, allow_tool_calls: bool = False
) -> str:
    """
    Convert OpenAI chat messages into plain user prompt for mlx-vlm text-only backend.

    For Gemma4 agentic models, prepend a no-tool/no-channel guard.
    """
    messages = _m_ve_local_llm_templates.normalize_chat_messages_for_template(messages)

    system_parts = [] if allow_tool_calls else [VLM_NO_TOOL_SYSTEM_GUARD]
    convo_parts = []

    for msg in messages:
        role = msg.get("role", "user")
        content = msg.get("content", "")

        if content is None:
            content = ""

        if not isinstance(content, str):
            try:
                content = json.dumps(content, ensure_ascii=False)
            except Exception:
                content = str(content)

        content = content.strip()

        if not content:
            continue

        if role == "system":
            # Keep Continue's system prompt, but put our guard before it.
            system_parts.append(content)
        elif role == "assistant":
            convo_parts.append(f"Previous assistant response:\n{content}")
        else:
            convo_parts.append(content)

    parts = []

    if system_parts:
        parts.append("\n\n".join(system_parts))

    parts.extend(convo_parts)

    return "\n\n".join(parts).strip()


def _build_vlm_prompt_for_worker(
    prompt_text: str,
    enable_thinking: bool = False,
    thinking_budget: Optional[int] = None,
) -> str:
    """
    Apply the mlx-vlm chat template for a text-only prompt.

    Rules:
    - Thinking disabled: pass enable_thinking=False and thinking_budget=0.
    - Thinking enabled without a budget: omit thinking_budget.
    - Thinking enabled with a positive budget: pass that budget.
    """
    prompt_text = "" if prompt_text is None else str(prompt_text)

    enable_thinking = bool(enable_thinking)

    if thinking_budget is not None:
        try:
            thinking_budget = int(thinking_budget)
        except (TypeError, ValueError):
            thinking_budget = None

    if enable_thinking and thinking_budget is not None and thinking_budget <= 0:
        thinking_budget = None

    try:
        import importlib

        _tpl_attr = "apply_chat_template"
        apply_chat_template = getattr(
            importlib.import_module("mlx_vlm.prompt_utils"),
            _tpl_attr,
        )

        if enable_thinking:
            template_kwargs = []

            if thinking_budget is not None:
                template_kwargs.append(
                    {
                        "num_images": 0,
                        "enable_thinking": True,
                        "thinking_budget": thinking_budget,
                    }
                )

            template_kwargs.extend(
                [
                    {
                        "num_images": 0,
                        "enable_thinking": True,
                    },
                    {
                        "num_images": 0,
                    },
                    {},
                ]
            )

        else:
            template_kwargs = [
                {
                    "num_images": 0,
                    "enable_thinking": False,
                    "thinking_budget": 0,
                },
                {
                    "num_images": 0,
                    "enable_thinking": False,
                },
                {
                    "num_images": 0,
                },
                {},
            ]

        model = _m_ve_core_config.mlx_vlm_model
        processor = _m_ve_core_config.mlx_vlm_processor
        if model is None or processor is None:
            raise RuntimeError("VLM model/processor not loaded")

        last_error = None

        for kwargs in template_kwargs:
            try:
                prompt = apply_chat_template(
                    processor,
                    model.config,
                    prompt_text,
                    **kwargs,
                )

                _vlm_log.debug(
                    "[VLM] apply_chat_template succeeded: kwargs=%s prompt_chars=%d",
                    kwargs,
                    len(prompt),
                )

                return prompt if isinstance(prompt, str) else str(prompt)

            except TypeError as exc:
                last_error = exc
                continue

        _vlm_log.warning(
            "[VLM] apply_chat_template rejected all "
            "thinking arguments; using raw prompt: %s",
            last_error,
        )

        return prompt_text

    except Exception as exc:
        _vlm_log.warning(
            "[VLM] apply_chat_template failed; using raw prompt: %s",
            exc,
        )

        return prompt_text


def _log_vlm_speculative_stats(
    draft_model,
    draft_kind: str,
):
    if draft_model is None:
        return

    try:
        import importlib

        _stats_attr = "format_speculative_stats"
        format_speculative_stats = getattr(
            importlib.import_module("mlx_vlm.speculative.utils"),
            _stats_attr,
        )

        stats = format_speculative_stats(draft_model)

        if stats:
            _vlm_log.info(
                "[VLM %s] %s",
                str(draft_kind or "draft").upper(),
                stats,
            )

    except Exception:
        _vlm_log.debug(
            "Failed to collect VLM speculative stats",
            exc_info=True,
        )


def _vlm_stream_text(
    model_id: str,
    prompt_text: str,
    max_tokens: int = 500,
    temperature: float = 0.7,
    top_p: float = 1.0,
    stop_event: Optional[threading.Event] = None,
    allow_tool_calls: bool = False,
    enable_thinking: bool = False,
    thinking_budget: Optional[int] = None,
):
    """
    Text-only streaming generation through mlx-vlm.

    Optional features:
    - Gemma 4 MTP speculative decoding
    - APC prefix caching
    - KV-cache TurboQuant
    """
    max_tokens = _normalize_max_tokens(
        max_tokens,
        default=500,
    )

    # Load/resolve the target model first.
    _ensure_vlm_model_loaded(model_id)

    # Use the logical ID for the MTP target-to-drafter mapping.
    resolved_model = (
        _m_ve_core_config.MLX_VLM_CURRENT_MODEL_ID or str(model_id or "").strip()
    )

    draft_model = None
    draft_kind = None

    if VLM_MTP_ENABLED:
        try:
            (
                draft_model,
                draft_kind,
            ) = _m_ve_local_llm_embedding_rerank._ensure_vlm_drafter_loaded(
                resolved_model
            )

        except Exception:
            _vlm_log.exception(
                "VLM MTP drafter initialization failed; using normal decoding"
            )

            draft_model = None
            draft_kind = None

    kwargs = {
        "max_tokens": max_tokens,
        "temperature": temperature,
        "top_p": top_p,
    }

    if draft_model is not None:
        kwargs.update(
            {
                "draft_model": draft_model,
                "draft_kind": draft_kind,
                "draft_block_size": VLM_MTP_DRAFT_BLOCK_SIZE,
            }
        )

    prompt = _build_vlm_prompt_for_worker(
        prompt_text,
        enable_thinking=enable_thinking,
        thinking_budget=thinking_budget,
    )

    apc_manager = _m_ve_local_llm_embedding_rerank._ensure_vlm_apc_manager(
        resolved_model
    )

    if apc_manager is not None:
        kwargs["apc_manager"] = apc_manager

    if VLM_KV_BITS is not None:
        kwargs["kv_bits"] = VLM_KV_BITS

    if VLM_KV_GROUP_SIZE is not None:
        kwargs["kv_group_size"] = VLM_KV_GROUP_SIZE

    if VLM_QUANTIZED_KV_START > 0:
        kwargs["quantized_kv_start"] = VLM_QUANTIZED_KV_START

    if VLM_KV_QUANT_SCHEME:
        kwargs["kv_quant_scheme"] = VLM_KV_QUANT_SCHEME

    _vlm_log.info(
        "[VLM] stream requested: "
        "model=%s mtp=%s draft_kind=%s "
        "draft_block_size=%s max_tokens=%s "
        "temperature=%s top_p=%s "
        "enable_thinking=%s thinking_budget=%s "
        "apc=%s kv_bits=%s kv_group_size=%s "
        "quantized_kv_start=%s kv_scheme=%s",
        resolved_model,
        draft_model is not None,
        draft_kind,
        (VLM_MTP_DRAFT_BLOCK_SIZE if draft_model is not None else None),
        max_tokens,
        temperature,
        top_p,
        enable_thinking,
        thinking_budget,
        apc_manager is not None,
        VLM_KV_BITS,
        VLM_KV_GROUP_SIZE,
        VLM_QUANTIZED_KV_START,
        VLM_KV_QUANT_SCHEME,
    )

    import importlib

    _stream_gen_attr = "stream_generate"
    vlm_stream_generate = getattr(
        importlib.import_module("mlx_vlm.generate"),
        _stream_gen_attr,
    )

    # Do not blindly remove kwargs only because stream_generate
    # exposes them through **kwargs.
    model = _m_ve_core_config.mlx_vlm_model
    processor = _m_ve_core_config.mlx_vlm_processor
    if model is None or processor is None:
        raise RuntimeError("VLM model/processor not loaded")
    processor_for_generate: Any = processor

    generation_kwargs = dict(kwargs)

    _vlm_log.info(
        "[VLM] stream_generate start: prompt_chars=%d kwargs=%s",
        len(prompt),
        sorted(generation_kwargs.keys()),
    )

    try:
        stream_iter = vlm_stream_generate(
            model,
            processor_for_generate,
            prompt,
            image=None,
            audio=None,
            video=None,
            **generation_kwargs,
        )

    except TypeError as exc:
        _vlm_log.warning(
            "[VLM] stream_generate rejected optional "
            "APC/KV arguments: %s; retrying while "
            "preserving MTP",
            exc,
        )

        # Remove only optional APC/KV arguments.
        # Keep the MTP parameters.
        fallback_kwargs = dict(generation_kwargs)

        fallback_kwargs.pop(
            "apc_manager",
            None,
        )
        fallback_kwargs.pop(
            "kv_bits",
            None,
        )
        fallback_kwargs.pop(
            "kv_group_size",
            None,
        )
        fallback_kwargs.pop(
            "quantized_kv_start",
            None,
        )
        fallback_kwargs.pop(
            "kv_quant_scheme",
            None,
        )

        stream_iter = vlm_stream_generate(
            model,
            processor_for_generate,
            prompt,
            image=None,
            audio=None,
            video=None,
            **fallback_kwargs,
        )

    pending_text = ""

    stop_sequences = list(VLM_STOP_SEQUENCES)

    if allow_tool_calls:
        stop_sequences = [
            sequence
            for sequence in VLM_STOP_SEQUENCES
            if ("tool_call" not in sequence and "channel" not in sequence)
        ]

    max_tail = (
        max(
            (len(sequence) for sequence in stop_sequences),
            default=0,
        )
        - 1
    )

    max_tail = max(
        0,
        max_tail,
    )

    try:
        # Some mlx-vlm versions may return a plain string.
        if isinstance(stream_iter, str):
            stream_iter = [stream_iter]

        for chunk in stream_iter:
            if stop_event is not None and stop_event.is_set():
                _vlm_log.info("[VLM] stream stopped by stop_event")
                break

            if isinstance(chunk, str):
                text = chunk
            else:
                text = getattr(
                    chunk,
                    "text",
                    None,
                )

                if text is None:
                    text = str(chunk)

            if not text:
                continue

            pending_text += text

            cut_text, hit_stop = _m_ve_protocol_model_parser.cut_at_stop_sequences(
                pending_text,
                stop_sequences,
            )

            if hit_stop:
                _vlm_log.info(
                    "[VLM] stop marker emitted: cut_text_chars=%d pending_chars=%d",
                    len(cut_text),
                    len(pending_text),
                )

                if cut_text:
                    yield cut_text

                pending_text = ""
                break

            # Retain a short tail so a stop sequence split
            # across token chunks is not leaked.
            if max_tail and len(pending_text) > max_tail:
                emit = pending_text[:-max_tail]
                pending_text = pending_text[-max_tail:]
            else:
                emit = ""

            if emit:
                yield emit

        if pending_text:
            yield pending_text

    finally:
        if draft_model is not None:
            _log_vlm_speculative_stats(
                draft_model,
                draft_kind or "unknown",
            )

        if apc_manager is not None:
            try:
                _vlm_log.debug(
                    "[VLM APC] stats=%s",
                    apc_manager.stats_snapshot(),
                )
            except Exception:
                pass

        _vlm_log.info("[VLM] stream_generate done")


def _vlm_generate_text(
    model_id: str,
    prompt_text: str,
    max_tokens: int = 500,
    temperature: float = 0.7,
    top_p: float = 1.0,
    stop_event: Optional[threading.Event] = None,
    allow_tool_calls: bool = False,
    enable_thinking: bool = False,
    thinking_budget: Optional[int] = None,
) -> str:
    """
    Non-streaming text generation through mlx-vlm.

    This intentionally wraps _vlm_stream_text() so VLM generation has one
    consistent path for:
    - APC
    - KV quantization
    - cancellation
    - stop-marker filtering
    - max-token capping
    """
    chunks = []

    for token_text in _vlm_stream_text(
        model_id=model_id,
        prompt_text=prompt_text,
        max_tokens=max_tokens,
        temperature=temperature,
        top_p=top_p,
        stop_event=stop_event,
        allow_tool_calls=allow_tool_calls,
        enable_thinking=enable_thinking,
        thinking_budget=thinking_budget,
    ):
        if stop_event is not None and stop_event.is_set():
            break

        chunks.append(token_text)

    raw = "".join(chunks)
    return (
        raw
        if allow_tool_calls
        else _m_ve_protocol_model_parser.strip_vlm_artifacts(raw)
    )


def get_model_revision(model_id: str) -> Optional[str]:
    return MODEL_REVISIONS.get(str(model_id or "").strip())


def validate_llm_alias_backends() -> None:
    missing = sorted(set(LLM_MODEL_ALIASES) - set(LLM_MODEL_BACKENDS))
    if missing:
        raise RuntimeError(f"LLM aliases missing backend mappings: {missing}")


def validate_local_model_cache():
    validate_llm_alias_backends()

    groups = {
        "LLM": LLM_MODEL_ALIASES,
        "FIM": FIM_MODEL_ALIASES,
    }

    failures = []

    for group_name, aliases in groups.items():
        for alias, model_id in aliases.items():
            try:
                resolve_local_hf_snapshot(
                    model_id,
                    revision=get_model_revision(model_id),
                )

                # _app_log.info(
                #     "[LOCAL MODEL OK] group=%s alias=%s path=%s",
                #     group_name,
                #     alias,
                #     local_path,
                # )

            except Exception as exc:
                failures.append(f"{group_name} {alias} -> {model_id}: {exc}")

    if failures:
        _app_log.warning(
            "Some models are unavailable locally:\n%s",
            "\n".join(failures),
        )


def validate_default_local_models():
    defaults = [
        (
            "LLM",
            _m_ve_local_llm_embedding_rerank.resolve_llm_model_name(DEFAULT_LLM_ALIAS),
        ),
        (
            "FIM",
            _m_ve_local_llm_embedding_rerank.resolve_fim_model_name(DEFAULT_FIM_ALIAS),
        ),
    ]

    for kind, model_id in defaults:
        local_path = resolve_local_hf_snapshot(
            model_id,
            revision=get_model_revision(model_id),
        )

        _app_log.info(
            "Default %s model available locally: %s",
            kind,
            local_path,
        )


def _ensure_vlm_model_loaded(model_id: str):
    pass

    model_id = str(model_id or "").strip()

    if not model_id:
        raise RuntimeError("Empty MLX-VLM model id")

    if (
        _m_ve_core_config.mlx_vlm_model is not None
        and _m_ve_core_config.mlx_vlm_processor is not None
        and _m_ve_core_config.MLX_VLM_CURRENT_MODEL_ID == model_id
    ):
        return

    # IMPORTANT:
    # If switching from mlx_lm backend to mlx_vlm backend,
    # release normal LLM first to avoid memory spike.
    if (
        _m_ve_local_llm_templates.mlx_llm_model is not None
        or _m_ve_local_llm_templates.mlx_llm_tokenizer is not None
    ):
        _m_ve_local_llm_embedding_rerank._release_llm_model(
            reason=f"switch_to_mlx_vlm:{model_id}"
        )

    if (
        _m_ve_core_config.mlx_vlm_model is not None
        or _m_ve_core_config.mlx_vlm_processor is not None
    ):
        _m_ve_local_llm_embedding_rerank._release_vlm_model(
            reason=f"switch_vlm_model_to:{model_id}"
        )

    if AGGRESSIVE_RELEASE_AUX_ON_VLM_LOAD:
        _vlm_log.info(
            "Aggressive auxiliary-model release: %s",
            AGGRESSIVE_RELEASE_AUX_ON_VLM_LOAD,
        )
        _m_ve_local_llm_embedding_rerank._release_embed_model(
            reason=f"before_loading_vlm:{model_id}"
        )
        _m_ve_local_llm_embedding_rerank._release_rerank_model(
            reason=f"before_loading_vlm:{model_id}"
        )

    _vlm_log.info(f"Loading MLX-VLM model in LLM worker: {model_id}")

    import importlib

    _vlm_load_attr = "load"
    vlm_load = getattr(importlib.import_module("mlx_vlm.utils"), _vlm_load_attr)

    local_model_path = resolve_local_hf_snapshot(
        model_id,
        revision=get_model_revision(model_id),
    )

    _vlm_log.info(
        "Loading MLX-VLM model locally: model=%s path=%s",
        model_id,
        local_model_path,
    )

    _m_ve_core_config.mlx_vlm_model, _m_ve_core_config.mlx_vlm_processor = vlm_load(
        local_model_path,
        strict=False,
    )

    _m_ve_core_config.MLX_VLM_CURRENT_MODEL_ID = model_id

    _vlm_log.info(f"MLX-VLM model loaded in LLM worker: {model_id}")


def _ensure_llm_model_loaded(model_id: str):
    pass

    requested_model = _m_ve_local_llm_embedding_rerank.resolve_llm_model_name(model_id)

    if (
        _m_ve_local_llm_templates.mlx_llm_model is not None
        and _m_ve_local_llm_templates.mlx_llm_tokenizer is not None
        and _m_ve_core_config.LLM_CURRENT_MODEL_ID == requested_model
    ):
        return

    # IMPORTANT:
    # If switching from mlx_vlm backend to mlx_lm backend,
    # release VLM first or unified memory can spike badly.
    if (
        _m_ve_core_config.mlx_vlm_model is not None
        or _m_ve_core_config.mlx_vlm_processor is not None
    ):
        _m_ve_local_llm_embedding_rerank._release_vlm_model(
            reason=f"switch_to_mlx_lm:{requested_model}"
        )

    _llm_log.info(
        f"Switching MLX LLM model: {_m_ve_core_config.LLM_CURRENT_MODEL_ID} -> {requested_model}"
    )

    _m_ve_local_llm_templates.mlx_llm_model = None
    _m_ve_local_llm_templates.mlx_llm_tokenizer = None
    _m_ve_core_config.LLM_CURRENT_MODEL_ID = None

    _m_ve_local_llm_embedding_rerank._best_effort_memory_cleanup(
        f"switch_llm_model_to:{requested_model}"
    )

    _init_mlx_worker_stream()

    import importlib

    _mlx_load_attr = "load"
    mlx_load = getattr(importlib.import_module("mlx_lm"), _mlx_load_attr)

    local_model_path = resolve_local_hf_snapshot(
        requested_model,
        revision=get_model_revision(requested_model),
    )

    _llm_log.info(
        "Loading MLX LLM model from local path: model=%s path=%s",
        requested_model,
        local_model_path,
    )

    (
        _m_ve_local_llm_templates.mlx_llm_model,
        _m_ve_local_llm_templates.mlx_llm_tokenizer,
        *_,
    ) = mlx_load(local_model_path)

    _m_ve_core_config.LLM_CURRENT_MODEL_ID = requested_model

    _llm_log.info(f"MLX LLM model loaded in LLM worker: {requested_model}")


def llm_control_fifo_worker():
    pass

    try:
        if not os.path.exists(LLM_CONTROL_FIFO):
            os.mkfifo(LLM_CONTROL_FIFO)
    except FileExistsError:
        pass
    except Exception as e:
        _llm_log.warning(f"Failed to create LLM control FIFO: {e}")
        return

    _llm_log.info(f"LLM control FIFO listening at {LLM_CONTROL_FIFO}")

    while not SERVER_SHUTTING_DOWN.is_set():
        try:
            # This blocks until someone writes to the FIFO.
            with open(LLM_CONTROL_FIFO, "r", encoding="utf-8") as f:
                for line in f:
                    if SERVER_SHUTTING_DOWN.is_set():
                        break

                    cmd = line.strip()
                    if not cmd:
                        continue

                    if cmd.startswith("switch "):
                        model = cmd[len("switch ") :].strip()

                        with LLM_FORCED_MODEL_LOCK:
                            _m_ve_core_config.LLM_FORCED_MODEL = model

                        _llm_log.info(
                            f"LLM forced model set to: {_m_ve_core_config.LLM_FORCED_MODEL} "
                            f"-> {_m_ve_local_llm_embedding_rerank.resolve_llm_model_name(_m_ve_core_config.LLM_FORCED_MODEL)}"
                        )

                    elif cmd in ("clear", "default", "reset"):
                        with LLM_FORCED_MODEL_LOCK:
                            _m_ve_core_config.LLM_FORCED_MODEL = None

                        _llm_log.info(
                            "LLM forced model cleared; using request/default model"
                        )

                    elif cmd in ("status", "model"):
                        with LLM_FORCED_MODEL_LOCK:
                            forced = _m_ve_core_config.LLM_FORCED_MODEL

                        _llm_log.info(
                            f"LLM model status: forced={forced}, default={LLM_MODEL_ID}"
                        )

                    elif cmd == "shutdown":
                        if SERVER_SHUTTING_DOWN.is_set():
                            break

                    else:
                        _llm_log.warning(f"Unknown LLM FIFO command: {cmd}")

        except Exception as e:
            if not SERVER_SHUTTING_DOWN.is_set():
                _llm_log.debug(f"LLM control FIFO error: {e}")
                time.sleep(0.5)

    _llm_log.debug("LLM control FIFO worker stopped")


def start_llm_control_fifo_worker():
    pass

    if (
        _m_ve_core_config.LLM_CONTROL_THREAD
        and _m_ve_core_config.LLM_CONTROL_THREAD.is_alive()
    ):
        return

    _m_ve_core_config.LLM_CONTROL_THREAD = threading.Thread(
        target=llm_control_fifo_worker,
        daemon=True,
        name="LLMControlFIFO",
    )
    _m_ve_core_config.LLM_CONTROL_THREAD.start()

    _llm_log.info("LLM control FIFO worker started")


def _build_chat_prompt_for_worker(
    messages: list,
    enable_thinking: bool = False,
) -> str:
    """
    Build chat prompt inside the LLM worker thread.

    enable_thinking is passed to chat templates that support it.
    Templates that do not support the argument fall back automatically.
    """
    messages = _m_ve_local_llm_templates.normalize_chat_messages_for_template(messages)

    try:
        return _m_ve_local_llm_templates.mlx_llm_tokenizer.apply_chat_template(  # pyright: ignore[reportAttributeAccessIssue, reportOptionalMemberAccess, reportArgumentType]
            messages,
            tokenize=False,
            add_generation_prompt=True,
            enable_thinking=bool(enable_thinking),
        )

    except TypeError:
        return _m_ve_local_llm_templates.mlx_llm_tokenizer.apply_chat_template(  # pyright: ignore[reportAttributeAccessIssue, reportOptionalMemberAccess, reportArgumentType]
            messages,
            tokenize=False,
            add_generation_prompt=True,
        )


def apply_thinking_policy_to_messages(
    messages: list,
    enable_thinking: bool,
) -> list:
    if enable_thinking:
        return list(messages or [])

    instruction = (
        "Answer directly and provide only the final answer. "
        "Do not expose internal reasoning or analysis."
    )

    return _m_ve_local_llm_templates._merge_instruction_into_system(
        list(messages or []),
        instruction,
    )


def _init_mlx_worker_stream():
    """
    Initialize MLX stream state in the current LLM worker thread.
    """
    import importlib

    import mlx.core as mx

    mlx_generate_mod = importlib.import_module("mlx_lm.generate")

    device = mx.default_device()

    # set_default_stream needs mlx.core.Stream
    default_stream = mx.default_stream(device)
    mx.set_default_stream(default_stream)

    # generation_stream can be ThreadLocalStream; do NOT pass it to set_default_stream
    if hasattr(mx, "new_thread_local_stream"):
        generation_stream = mx.new_thread_local_stream(device)
    else:
        generation_stream = mx.new_stream(device)

    if hasattr(mlx_generate_mod, "generation_stream"):
        mlx_generate_mod.generation_stream = generation_stream  # pyright: ignore[reportAttributeAccessIssue, reportOptionalMemberAccess, reportArgumentType]

    _llm_log.info(f"LLM worker default stream: {default_stream!r}")
    _llm_log.info(f"LLM worker generation_stream rebound: {generation_stream!r}")

    try:
        mx.eval(mx.array([0]))
    except Exception as e:
        _llm_log.debug(f"LLM worker MLX warmup ignored error: {e}")

    return mlx_generate_mod


def _put_queue_interruptible(
    q: queue.Queue, item, stop_event: Optional[threading.Event] = None
):
    """
    Put item into a queue without blocking forever.
    """
    while True:
        if stop_event is not None and stop_event.is_set():
            return False

        try:
            q.put(item, timeout=0.1)
            return True
        except queue.Full:
            continue


def _get_job_thinking_options(
    job: dict,
) -> tuple[bool, Optional[int]]:
    effort = safe_normalize_reasoning_effort(job.get("reasoning_effort"))
    if effort in DISABLED_REASONING_EFFORTS:
        return False, 0

    enable_thinking = resolve_thinking_enabled_from_body(job, default=False)

    raw_budget = job.get("thinking_budget")

    if raw_budget is None:
        return enable_thinking, None

    try:
        thinking_budget = int(raw_budget)
    except (TypeError, ValueError):
        _app_log.warning(
            "Ignoring invalid thinking_budget: %r",
            raw_budget,
        )
        return enable_thinking, None

    if not enable_thinking:
        return False, 0

    if thinking_budget <= 0:
        return True, None

    return True, thinking_budget

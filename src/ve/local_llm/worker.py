from __future__ import annotations
from ve.protocol.model_parser import RerankPayload
from ve.local_llm.embedding_rerank import resolve_rerank_model_name
from ve.local_llm.embedding_rerank import resolve_embed_model_name
from typing import Union

from typing import (
    Optional,
)
import asyncio
import os
import queue
import re
import threading
import time

import ve.core.config as _m_ve_core_config
import ve.local_llm.embedding_rerank as _m_ve_local_llm_embedding_rerank
import ve.local_llm.templates as _m_ve_local_llm_templates
import ve.local_llm.vlm_engine as _m_ve_local_llm_vlm_engine
import ve.protocol.model_parser as _m_ve_protocol_model_parser
from ve.core.config import (
    DEFAULT_EMBED_BATCH_SIZE,
    DEFAULT_FIM_ALIAS,
    DEFAULT_LLM_ALIAS,
    DEFAULT_RERANK_BATCH_SIZE,
    DICTATION_CORRECTION_MODEL,
    EMBED_MODEL_ID,
    LLM_CONTROL_FIFO,
    LLM_FORCED_MODEL_LOCK,
    LLM_JOB_QUEUE,
    LLM_WORKER_READY,
    LLM_WORKER_START_LOCK,
    LLM_WORKER_STOPPED,
    LOAD_EMBED_MODEL_ON_START,
    LOAD_RERANK_MODEL_ON_START,
    RERANK_MODEL_ID,
    SERVER_SHUTTING_DOWN,
    _app_log,
    _embedding_log,
    _llm_log,
    _rerank_log,
    _shutdown_log,
)
from ve.protocol.sse import _normalize_max_tokens


async def cleanup_async_resources(
    wait_seconds: float = 4.0,
):
    """
    尽最大努力取消并回收当前事件循环中的异步任务。

    注意：
    - 这个函数必须运行在 _main_event_loop 内。
    - asyncio 任务只能协作式取消，无法强制终止。
    - wait_seconds 到期后不会继续无限等待残留任务。
    """
    _app_log.info("🧹 清理异步资源...")

    try:
        running_loop = asyncio.get_running_loop()
    except RuntimeError:
        _shutdown_log.debug("异步资源清理跳过：当前线程没有运行中的事件循环")
        return

    main_loop = _m_ve_core_config._main_event_loop

    if main_loop is None:
        _shutdown_log.debug("异步资源清理跳过：主事件循环尚未初始化")
        return

    if main_loop.is_closed():
        _shutdown_log.debug("异步资源清理跳过：主事件循环已经关闭")
        return

    if running_loop is not main_loop:
        _shutdown_log.warning(
            "异步资源清理运行在错误的事件循环：running_loop=%r main_loop=%r",
            running_loop,
            main_loop,
        )
        return

    current_task = asyncio.current_task()

    try:
        tasks = [
            task
            for task in asyncio.all_tasks()
            if (task is not current_task and not task.done())
        ]
    except Exception:
        _shutdown_log.exception("枚举待清理异步任务失败")
        return

    if not tasks:
        _shutdown_log.debug("✅ 无待处理异步任务")
        return

    _shutdown_log.debug(
        "正在取消 %d 个待处理异步任务...",
        len(tasks),
    )

    for task in tasks:
        try:
            task.cancel("Server is shutting down")
        except TypeError:
            # 兼容不支持 cancel(message) 的 Python 版本。
            try:
                task.cancel()
            except Exception:
                _shutdown_log.exception(
                    "取消异步任务失败：task=%r",
                    task,
                )
        except Exception:
            _shutdown_log.exception(
                "取消异步任务失败：task=%r",
                task,
            )

    try:
        done, pending = await asyncio.wait(
            tasks,
            timeout=max(
                0.0,
                float(wait_seconds),
            ),
            return_when=asyncio.ALL_COMPLETED,
        )
    except asyncio.CancelledError:
        # cleanup_async_resources 自身也被外层取消时，
        # 再给目标任务发送一次取消，然后继续抛出。
        for task in tasks:
            if not task.done():
                try:
                    task.cancel("Async cleanup was cancelled")
                except TypeError:
                    try:
                        task.cancel()
                    except Exception:
                        pass
                except Exception:
                    pass

        _shutdown_log.warning("异步资源清理协程自身被取消")
        raise
    except Exception:
        _shutdown_log.exception("等待异步任务退出时发生异常")

        done = {task for task in tasks if task.done()}
        pending = {task for task in tasks if not task.done()}

    cancelled_count = 0
    failed_count = 0

    # 主动读取已完成任务的结果/异常，
    # 避免出现 “Task exception was never retrieved”。
    for task in done:
        if task.cancelled():
            cancelled_count += 1
            continue

        try:
            exception = task.exception()
        except asyncio.CancelledError:
            cancelled_count += 1
            continue
        except Exception:
            failed_count += 1
            _shutdown_log.exception(
                "读取已完成任务状态失败：task=%r",
                task,
            )
            continue

        if exception is not None:
            failed_count += 1
            _shutdown_log.debug(
                "异步任务在关闭期间异常退出：task=%r error=%r",
                task,
                exception,
            )

    if pending:
        _shutdown_log.warning(
            "异步清理超时，仍有 %d 个任务未退出",
            len(pending),
        )

        # 第二次取消只是兜底通知。
        # asyncio 没有安全的“强制杀死 Task”机制。
        for task in pending:
            try:
                task.cancel("Forced shutdown fallback")
            except TypeError:
                try:
                    task.cancel()
                except Exception:
                    pass
            except Exception:
                pass

            try:
                coroutine = task.get_coro()
                coroutine_name = getattr(
                    coroutine,
                    "__qualname__",
                    None,
                )
            except Exception:
                coroutine_name = None

            _shutdown_log.warning(
                "关闭时仍未退出的异步任务：name=%r coro=%r task=%r",
                task.get_name(),
                coroutine_name,
                task,
            )

        # 给第二次 cancel 一个事件循环轮转机会，
        # 但不再无限等待。
        try:
            await asyncio.sleep(0)
        except asyncio.CancelledError:
            raise
        except Exception:
            pass

    _shutdown_log.debug(
        "✅ 异步资源清理结束：total=%d done=%d cancelled=%d failed=%d pending=%d",
        len(tasks),
        len(done),
        cancelled_count,
        failed_count,
        len(pending),
    )


def _llm_worker_loop():
    pass
    global mlx_llm_model, mlx_llm_tokenizer
    pass

    _m_ve_core_config.LLM_WORKER_THREAD_ID = threading.get_ident()

    try:
        mlx_generate_mod = _m_ve_local_llm_vlm_engine._init_mlx_worker_stream()

        mlx_llm_model = None
        mlx_llm_tokenizer = None
        _m_ve_core_config.LLM_CURRENT_MODEL_ID = None

        _llm_log.info("LLM worker initialized; model will be loaded lazily")

        if LOAD_EMBED_MODEL_ON_START and EMBED_MODEL_ID:
            _m_ve_local_llm_embedding_rerank._ensure_embed_model_loaded(EMBED_MODEL_ID)

        if LOAD_RERANK_MODEL_ON_START and RERANK_MODEL_ID:
            _m_ve_local_llm_embedding_rerank._ensure_rerank_model_loaded(
                RERANK_MODEL_ID
            )

    except Exception as e:
        _llm_log.exception(f"Failed to initialize LLM worker: {e}")
        LLM_WORKER_READY.set()
        LLM_WORKER_STOPPED.set()
        return

    LLM_WORKER_READY.set()
    _llm_log.info("LLM worker thread started")

    import importlib

    _sampler_attr = "make_sampler"
    make_sampler = getattr(
        importlib.import_module("mlx_lm.sample_utils"),
        _sampler_attr,
    )

    while True:
        job = LLM_JOB_QUEUE.get()

        try:
            if job is None:
                _llm_log.debug("LLM worker received shutdown signal")
                _m_ve_local_llm_embedding_rerank._detach_llm_worker_models_for_process_exit()
                break

            job_type = job.get("type")
            out_q = job["out_q"]
            stop_event = job.get("stop_event")

            with LLM_FORCED_MODEL_LOCK:
                forced_model = _m_ve_core_config.LLM_FORCED_MODEL

            model_id = (
                forced_model
                or _m_ve_local_llm_embedding_rerank.resolve_llm_model_name(
                    job.get("model") or DEFAULT_LLM_ALIAS
                )
            )

            if SERVER_SHUTTING_DOWN.is_set():
                _m_ve_local_llm_vlm_engine._put_queue_interruptible(
                    out_q,
                    ("error", "Server is shutting down"),
                    stop_event,
                )
                continue

            if job_type == "generate":
                try:
                    requested_model, resolved_model, backend, model_kind = (
                        resolve_generation_model_for_job(
                            job,
                            forced_model=forced_model,
                        )
                    )

                    enable_thinking, thinking_budget = (
                        _m_ve_local_llm_vlm_engine._get_job_thinking_options(job)
                    )

                    if backend == "mlx_vlm":
                        allow_tool_calls = bool(job.get("allow_tool_calls"))
                        prompt_text = (
                            _m_ve_local_llm_vlm_engine._messages_to_vlm_plain_prompt(
                                job["messages"], allow_tool_calls=allow_tool_calls
                            )
                        )

                        vlm_max_tokens = _normalize_max_tokens(
                            job.get("max_tokens"),
                            default=500,
                        )

                        chunks = []

                        for token_text in _m_ve_local_llm_vlm_engine._vlm_stream_text(
                            resolved_model,
                            prompt_text=prompt_text,
                            max_tokens=vlm_max_tokens,
                            temperature=job.get("temperature", 0.7),
                            top_p=job.get("top_p", 1.0),
                            stop_event=stop_event,
                            allow_tool_calls=allow_tool_calls,
                            enable_thinking=enable_thinking,
                            thinking_budget=thinking_budget,
                        ):
                            if stop_event is not None and stop_event.is_set():
                                break

                            chunks.append(token_text)

                        raw = "".join(chunks)

                        if not allow_tool_calls:
                            raw = _m_ve_protocol_model_parser.strip_vlm_artifacts(raw)

                    else:
                        sampler = make_sampler(
                            temp=job.get("temperature", 0.3),
                            top_p=job.get("top_p", 1.0),
                        )
                        _m_ve_local_llm_vlm_engine._ensure_llm_model_loaded(
                            resolved_model
                        )

                        prompt = (
                            _m_ve_local_llm_vlm_engine._build_chat_prompt_for_worker(
                                job["messages"],
                                enable_thinking=enable_thinking,
                            )
                        )

                        raw = mlx_generate_mod.generate(
                            mlx_llm_model,
                            mlx_llm_tokenizer,
                            prompt=prompt,
                            max_tokens=job.get("max_tokens", 500),
                            sampler=sampler,
                            verbose=False,
                        )

                    if job.get("clean_artifacts", True):
                        result = _m_ve_protocol_model_parser.strip_llm_artifacts(
                            raw,
                            remove_reasoning=job.get("remove_reasoning", True),
                        )
                    else:
                        result = raw

                    _m_ve_local_llm_vlm_engine._put_queue_interruptible(
                        out_q, ("result", result), stop_event
                    )

                except Exception as e:
                    _llm_log.exception("LLM generate job failed")
                    _m_ve_local_llm_vlm_engine._put_queue_interruptible(
                        out_q, ("error", str(e)), stop_event
                    )

            elif job_type == "stream":
                try:
                    requested_model, resolved_model, backend, model_kind = (
                        resolve_generation_model_for_job(
                            job,
                            forced_model=forced_model,
                        )
                    )

                    enable_thinking, thinking_budget = (
                        _m_ve_local_llm_vlm_engine._get_job_thinking_options(job)
                    )

                    if backend == "mlx_vlm":
                        allow_tool_calls = bool(job.get("allow_tool_calls"))
                        prompt_text = (
                            _m_ve_local_llm_vlm_engine._messages_to_vlm_plain_prompt(
                                job["messages"], allow_tool_calls=allow_tool_calls
                            )
                        )

                        vlm_max_tokens = _normalize_max_tokens(
                            job.get("max_tokens"),
                            default=500,
                        )

                        for token_text in _m_ve_local_llm_vlm_engine._vlm_stream_text(
                            resolved_model,
                            prompt_text=prompt_text,
                            max_tokens=vlm_max_tokens,
                            temperature=job.get("temperature", 0.7),
                            top_p=job.get("top_p", 1.0),
                            stop_event=stop_event,
                            allow_tool_calls=allow_tool_calls,
                            enable_thinking=enable_thinking,
                            thinking_budget=thinking_budget,
                        ):
                            if stop_event is not None and stop_event.is_set():
                                break

                            if not _m_ve_local_llm_vlm_engine._put_queue_interruptible(
                                out_q,
                                ("token_text", token_text),
                                stop_event,
                            ):
                                break

                        _m_ve_local_llm_vlm_engine._put_queue_interruptible(
                            out_q,
                            ("done", "stop"),
                            stop_event,
                        )

                        continue

                    # Existing mlx_lm streaming path
                    _m_ve_local_llm_vlm_engine._ensure_llm_model_loaded(resolved_model)

                    sampler = make_sampler(
                        temp=job.get("temperature", 0.7),
                        top_p=job.get("top_p", 1.0),
                    )

                    prompt = _m_ve_local_llm_vlm_engine._build_chat_prompt_for_worker(
                        job["messages"],
                        enable_thinking=enable_thinking,
                    )

                    if not _m_ve_local_llm_vlm_engine._put_queue_interruptible(
                        out_q,
                        ("prompt", prompt),
                        stop_event,
                    ):
                        continue

                    last_finish_reason = None

                    for gen_resp in mlx_generate_mod.stream_generate(  # pyright: ignore[reportAttributeAccessIssue, reportOptionalMemberAccess, reportArgumentType]
                        mlx_llm_model,
                        mlx_llm_tokenizer,
                        prompt=prompt,
                        max_tokens=job.get("max_tokens", 500),
                        sampler=sampler,
                    ):
                        if stop_event is not None and stop_event.is_set():
                            break

                        fr = getattr(gen_resp, "finish_reason", None)
                        if fr is not None:
                            last_finish_reason = (
                                fr.value if hasattr(fr, "value") else str(fr).lower()
                            )

                        if not _m_ve_local_llm_vlm_engine._put_queue_interruptible(
                            out_q,
                            ("token", gen_resp),
                            stop_event,
                        ):
                            break

                    _m_ve_local_llm_vlm_engine._put_queue_interruptible(
                        out_q,
                        ("done", last_finish_reason),
                        stop_event,
                    )

                except FileNotFoundError as exc:
                    # Missing offline model snapshots are expected operational
                    # configuration errors. Keep the message actionable without
                    # emitting the chained Hugging Face traceback.
                    error_message = re.sub(r"\s+", " ", str(exc)).strip()
                    _llm_log.error("LLM model unavailable: %s", error_message)
                    _m_ve_local_llm_vlm_engine._put_queue_interruptible(
                        out_q,
                        ("error", error_message),
                        stop_event,
                    )
                except Exception as exc:
                    _llm_log.exception("stream_generate failed")
                    _m_ve_local_llm_vlm_engine._put_queue_interruptible(
                        out_q,
                        ("error", str(exc)),
                        stop_event,
                    )

            elif job_type == "embed":
                try:
                    model_id = (
                        _m_ve_local_llm_embedding_rerank.resolve_embed_model_name(
                            job.get("model")
                        )
                    )
                    _m_ve_local_llm_embedding_rerank._ensure_embed_model_loaded(
                        model_id
                    )

                    texts = job.get("texts") or []
                    batch_size = int(job.get("batch_size") or DEFAULT_EMBED_BATCH_SIZE)

                    vectors = _m_ve_local_llm_vlm_engine._embed_texts_in_worker(
                        _m_ve_core_config.embed_model,
                        _m_ve_core_config.embed_processor,
                        texts,
                        batch_size=batch_size,
                    )

                    _m_ve_local_llm_vlm_engine._put_queue_interruptible(
                        out_q,
                        ("result", vectors),
                        stop_event,
                    )

                except Exception as e:
                    _embedding_log.exception("Embed job failed")
                    _m_ve_local_llm_vlm_engine._put_queue_interruptible(
                        out_q,
                        ("error", str(e)),
                        stop_event,
                    )

            elif job_type == "rerank":
                try:
                    model_id = (
                        _m_ve_local_llm_embedding_rerank.resolve_rerank_model_name(
                            job.get("model")
                        )
                    )
                    _m_ve_local_llm_embedding_rerank._ensure_rerank_model_loaded(
                        model_id
                    )

                    query = job.get("query") or ""
                    docs = job.get("docs") or []
                    batch_size = int(job.get("batch_size") or DEFAULT_RERANK_BATCH_SIZE)

                    scores, score_method = _m_ve_local_llm_vlm_engine._rerank_in_worker(
                        _m_ve_core_config.rerank_model,
                        _m_ve_core_config.rerank_processor,
                        query,
                        docs,
                        batch_size=batch_size,
                    )

                    _m_ve_local_llm_vlm_engine._put_queue_interruptible(
                        out_q,
                        (
                            "result",
                            {
                                "scores": scores,
                                "score_method": score_method,
                            },
                        ),
                        stop_event,
                    )

                except Exception as e:
                    _rerank_log.exception("Rerank job failed")
                    _m_ve_local_llm_vlm_engine._put_queue_interruptible(
                        out_q,
                        ("error", str(e)),
                        stop_event,
                    )

            elif job_type == "completion":
                try:
                    requested_model, resolved_model, backend, model_kind = (
                        resolve_generation_model_for_job(
                            job,
                            forced_model=forced_model,
                        )
                    )

                    prompt = job.get("prompt") or ""

                    if backend == "mlx_vlm":
                        vlm_max_tokens = _normalize_max_tokens(
                            job.get("max_tokens"),
                            default=256,
                        )

                        raw = _m_ve_local_llm_vlm_engine._vlm_generate_text(
                            resolved_model,
                            prompt_text=prompt,
                            max_tokens=vlm_max_tokens,
                            temperature=job.get("temperature", 0.7),
                            top_p=job.get("top_p", 1.0),
                            stop_event=stop_event,
                        )

                        _m_ve_local_llm_vlm_engine._put_queue_interruptible(
                            out_q,
                            ("result", raw),
                            stop_event,
                        )

                        continue

                    else:
                        _m_ve_local_llm_vlm_engine._ensure_llm_model_loaded(
                            resolved_model
                        )

                        sampler = make_sampler(
                            temp=job.get("temperature", 0.7),
                            top_p=job.get("top_p", 1.0),
                        )

                        raw = mlx_generate_mod.generate(
                            mlx_llm_model,
                            mlx_llm_tokenizer,
                            prompt=prompt,
                            max_tokens=job.get("max_tokens", 500),
                            sampler=sampler,
                            verbose=False,
                        )

                    _m_ve_local_llm_vlm_engine._put_queue_interruptible(
                        out_q,
                        ("result", raw),
                        stop_event,
                    )

                except Exception as e:
                    _llm_log.exception("LLM completion job failed")
                    _m_ve_local_llm_vlm_engine._put_queue_interruptible(
                        out_q,
                        ("error", str(e)),
                        stop_event,
                    )

            elif job_type == "completion_stream":
                try:
                    requested_model, resolved_model, backend, model_kind = (
                        resolve_generation_model_for_job(
                            job,
                            forced_model=forced_model,
                        )
                    )

                    prompt = job.get("prompt") or ""

                    if backend == "mlx_vlm":
                        vlm_max_tokens = _normalize_max_tokens(
                            job.get("max_tokens"),
                            default=256,
                        )

                        for token_text in _m_ve_local_llm_vlm_engine._vlm_stream_text(
                            resolved_model,
                            prompt_text=prompt,
                            max_tokens=vlm_max_tokens,
                            temperature=job.get("temperature", 0.7),
                            top_p=job.get("top_p", 1.0),
                            stop_event=stop_event,
                        ):
                            if stop_event is not None and stop_event.is_set():
                                break

                            if not _m_ve_local_llm_vlm_engine._put_queue_interruptible(
                                out_q,
                                ("token_text", token_text),
                                stop_event,
                            ):
                                break

                        _m_ve_local_llm_vlm_engine._put_queue_interruptible(
                            out_q,
                            ("done", "stop"),
                            stop_event,
                        )

                        continue

                    # Existing mlx_lm completion_stream path
                    _m_ve_local_llm_vlm_engine._ensure_llm_model_loaded(resolved_model)

                    sampler = make_sampler(
                        temp=job.get("temperature", 0.7),
                        top_p=job.get("top_p", 1.0),
                    )

                    last_finish_reason = None

                    for gen_resp in mlx_generate_mod.stream_generate(  # pyright: ignore[reportAttributeAccessIssue, reportOptionalMemberAccess, reportArgumentType]
                        mlx_llm_model,
                        mlx_llm_tokenizer,
                        prompt=prompt,
                        max_tokens=job.get("max_tokens", 500),
                        sampler=sampler,
                    ):
                        if stop_event is not None and stop_event.is_set():
                            break

                        fr = getattr(gen_resp, "finish_reason", None)

                        if fr is not None:
                            last_finish_reason = (
                                fr.value if hasattr(fr, "value") else str(fr).lower()
                            )

                        if not _m_ve_local_llm_vlm_engine._put_queue_interruptible(
                            out_q,
                            ("token", gen_resp),
                            stop_event,
                        ):
                            break

                    _m_ve_local_llm_vlm_engine._put_queue_interruptible(
                        out_q,
                        ("done", last_finish_reason),
                        stop_event,
                    )

                except FileNotFoundError as exc:
                    error_message = re.sub(r"\s+", " ", str(exc)).strip()
                    _llm_log.error("Completion model unavailable: %s", error_message)
                    _m_ve_local_llm_vlm_engine._put_queue_interruptible(
                        out_q,
                        ("error", error_message),
                        stop_event,
                    )
                except Exception as exc:
                    _llm_log.exception("completion stream_generate failed")
                    _m_ve_local_llm_vlm_engine._put_queue_interruptible(
                        out_q,
                        ("error", str(exc)),
                        stop_event,
                    )

            else:
                _m_ve_local_llm_vlm_engine._put_queue_interruptible(
                    out_q,
                    ("error", f"Unknown LLM job type: {job_type}"),
                    stop_event,
                )

        finally:
            try:
                LLM_JOB_QUEUE.task_done()
            except Exception:
                pass

    LLM_WORKER_STOPPED.set()
    _llm_log.debug("LLM worker thread stopped")


def start_llm_worker():
    """
    Start the dedicated LLM worker thread once.
    """
    pass

    with LLM_WORKER_START_LOCK:
        if (
            _m_ve_core_config.LLM_WORKER_THREAD is not None
            and _m_ve_core_config.LLM_WORKER_THREAD.is_alive()
        ):
            return

        if SERVER_SHUTTING_DOWN.is_set():
            raise RuntimeError("Cannot start LLM worker during shutdown")

        LLM_WORKER_READY.clear()
        LLM_WORKER_STOPPED.clear()

        thread = threading.Thread(
            target=_llm_worker_loop,
            daemon=True,
            name="LLMWorker",
        )

        _m_ve_core_config.LLM_WORKER_THREAD = thread
        thread.start()

    if not LLM_WORKER_READY.wait(timeout=10):
        _llm_log.warning("LLM worker did not become ready within timeout")


def wake_llm_control_fifo():
    try:
        if os.path.exists(LLM_CONTROL_FIFO):
            fd = os.open(
                LLM_CONTROL_FIFO,
                os.O_WRONLY | os.O_NONBLOCK,
            )

            try:
                os.write(fd, b"shutdown\n")
            finally:
                os.close(fd)

    except OSError:
        pass


def _cancel_pending_llm_jobs_for_shutdown() -> int:
    """
    Remove queued, not-yet-started LLM jobs during shutdown.

    Each removed job is notified through its stop_event and out_q.
    The currently executing job is not affected by this function.
    """
    cancelled = 0
    shutdown_sentinel_seen = False

    while True:
        try:
            job = LLM_JOB_QUEUE.get_nowait()

        except queue.Empty:
            break

        try:
            if job is None:
                shutdown_sentinel_seen = True
                continue

            cancelled += 1

            if isinstance(job, dict):
                stop_event = job.get("stop_event")

                if isinstance(
                    stop_event,
                    threading.Event,
                ):
                    stop_event.set()

                out_q = job.get("out_q")

                if out_q is not None:
                    try:
                        out_q.put_nowait(
                            (
                                "error",
                                "Server is shutting down",
                            )
                        )

                    except queue.Full:
                        pass

                    except Exception:
                        pass

        finally:
            try:
                LLM_JOB_QUEUE.task_done()
            except ValueError:
                pass

    # If a sentinel was already present, restore exactly one.
    if shutdown_sentinel_seen:
        try:
            LLM_JOB_QUEUE.put_nowait(None)
        except queue.Full:
            pass

    if cancelled:
        _llm_log.info(
            "Cancelled %d queued LLM job(s) during shutdown",
            cancelled,
        )

    return cancelled


def stop_llm_worker(
    timeout: float = 10.0,
):
    """
    Stop the dedicated LLM worker.

    Shutdown strategy:
    1. Try to enqueue a sentinel without disturbing queued jobs.
    2. If the queue remains full, cancel pending jobs.
    3. Enqueue the sentinel after space is available.
    4. Wait briefly; never block process exit on native MLX teardown or inference.
    """
    thread = _m_ve_core_config.LLM_WORKER_THREAD

    if thread is None or not thread.is_alive():
        _llm_log.info("LLM worker is already stopped")

        return

    try:
        timeout = max(
            0.1,
            float(timeout),
        )

    except (TypeError, ValueError):
        timeout = 10.0

    sentinel_queued = False

    gentle_deadline = time.monotonic() + min(
        timeout,
        2.0,
    )

    # First try to preserve queued jobs.
    while time.monotonic() < gentle_deadline:
        try:
            LLM_JOB_QUEUE.put(
                None,
                timeout=0.1,
            )

            sentinel_queued = True
            break

        except queue.Full:
            continue

    if not sentinel_queued:
        _llm_log.warning(
            "LLM job queue remained full during shutdown; cancelling queued jobs"
        )

        _cancel_pending_llm_jobs_for_shutdown()

        try:
            LLM_JOB_QUEUE.put(
                None,
                timeout=1.0,
            )

            sentinel_queued = True

        except queue.Full:
            _llm_log.error(
                "Unable to enqueue LLM worker "
                "shutdown sentinel even after "
                "clearing queued jobs"
            )

    join_started_at = time.monotonic()

    thread.join(timeout=timeout)

    if thread.is_alive():
        _llm_log.warning(
            "LLM worker is still alive after "
            "%.1fs shutdown timeout; "
            "sentinel_queued=%s "
            "elapsed=%.1fs",
            timeout,
            sentinel_queued,
            (time.monotonic() - join_started_at),
        )

    else:
        _llm_log.debug("LLM worker stopped cleanly")


def resolve_generation_model_for_job(
    job: dict,
    forced_model: Optional[str] = None,
) -> tuple[str, str, str, str]:
    """
    Returns:
        requested_model, resolved_model, backend, model_kind
    """
    model_kind = job.get("model_kind", "llm")

    if forced_model and model_kind == "llm":
        requested_model = forced_model
    else:
        requested_model = job.get("model")

    if model_kind == "fim":
        requested_model = requested_model or DEFAULT_FIM_ALIAS
        resolved_model = _m_ve_local_llm_embedding_rerank.resolve_fim_model_name(
            requested_model
        )
        backend = _m_ve_local_llm_embedding_rerank.resolve_fim_backend(
            requested_model, resolved_model
        )
        return requested_model, resolved_model, backend, model_kind

    requested_model = requested_model or DEFAULT_LLM_ALIAS
    resolved_model = _m_ve_local_llm_embedding_rerank.resolve_llm_model_name(
        requested_model
    )
    backend = _m_ve_local_llm_embedding_rerank.resolve_llm_backend(
        requested_model, resolved_model
    )
    return requested_model, resolved_model, backend, model_kind


class LLMQueueFullError(RuntimeError):
    pass


def _purge_pending_xiaoai_jobs() -> int:
    kept = []
    removed = 0
    while True:
        try:
            job = LLM_JOB_QUEUE.get_nowait()
        except queue.Empty:
            break
        try:
            if isinstance(job, dict) and job.get("source") == "xiaoai":
                removed += 1
                stop_event = job.get("stop_event")
                if isinstance(stop_event, threading.Event):
                    stop_event.set()
                out_q = job.get("out_q")
                if out_q is not None:
                    try:
                        out_q.put_nowait(("error", "Superseded by newer XiaoAI query"))
                    except Exception:
                        pass
            else:
                kept.append(job)
        finally:
            try:
                LLM_JOB_QUEUE.task_done()
            except ValueError:
                pass
    for job in kept:
        LLM_JOB_QUEUE.put_nowait(job)
    if removed:
        _llm_log.info("Compacted %d pending XiaoAI LLM job(s)", removed)
    return removed


def _submit_llm_job(
    job: dict,
    *,
    timeout: float = 0.5,
) -> None:
    if SERVER_SHUTTING_DOWN.is_set():
        raise RuntimeError("Server is shutting down")

    job["submitted_at"] = time.monotonic()

    if job.get("source") == "xiaoai":
        _purge_pending_xiaoai_jobs()

    try:
        LLM_JOB_QUEUE.put(
            job,
            timeout=timeout,
        )

    except queue.Full as exc:
        raise LLMQueueFullError("MLX inference queue is full") from exc


def _submit_llm_generate_job(
    messages: list,
    model: Optional[str] = None,
    max_tokens: int = 500,
    temperature: float = 0.3,
    top_p: float = 1.0,
    clean_artifacts: bool = True,
    remove_reasoning: bool = True,
    allow_tool_calls: bool = False,
    enable_thinking: bool = False,
    thinking_budget: Optional[int] = None,
    source: Optional[str] = None,
    timeout: float = 180.0,
) -> Optional[str]:
    """
    Submit a non-streaming generation job to the dedicated
    LLM worker and wait for its result.
    """
    if SERVER_SHUTTING_DOWN.is_set():
        raise RuntimeError("Server is shutting down")

    start_llm_worker()

    out_q = queue.Queue(maxsize=4)
    stop_event = threading.Event()

    job = {
        "type": "generate",
        "messages": messages,
        "model": model or DEFAULT_LLM_ALIAS,
        "max_tokens": max_tokens,
        "temperature": temperature,
        "top_p": top_p,
        "clean_artifacts": clean_artifacts,
        "remove_reasoning": remove_reasoning,
        "allow_tool_calls": allow_tool_calls,
        "enable_thinking": enable_thinking,
        "thinking_budget": thinking_budget,
        "source": source,
        "out_q": out_q,
        "stop_event": stop_event,
    }

    # 队列满时，这里应抛出 LLMQueueFullError。
    _submit_llm_job(
        job,
        timeout=0.5,
    )

    try:
        item = out_q.get(timeout=timeout)

    except queue.Empty as exc:
        stop_event.set()

        raise TimeoutError(
            f"LLM generation job timed out after {timeout:.1f} seconds"
        ) from exc

    if not isinstance(item, tuple):
        raise RuntimeError("LLM worker returned an invalid response")

    typ = item[0]

    payload = item[1] if len(item) > 1 else None

    if typ == "result":
        return payload

    if typ == "error":
        raise RuntimeError(str(payload))

    raise RuntimeError(f"LLM worker returned an unexpected response type: {typ!r}")


def _generate_llm_text_via_worker(
    messages: list,
    model: Optional[str] = None,
    max_tokens: int = 500,
    temperature: float = 0.3,
    top_p: float = 1.0,
    clean_artifacts: bool = True,
    remove_reasoning: bool = True,
    allow_tool_calls: bool = False,
    enable_thinking: bool = False,
    thinking_budget: Optional[int] = None,
    source: Optional[str] = None,
) -> Optional[str]:
    """
    Normalize messages, submit generation to the dedicated
    LLM worker, and wait for the result.

    This function does not execute MLX inference directly.
    """
    try:
        normalized_messages = (
            _m_ve_local_llm_templates.normalize_chat_messages_for_template(messages)
        )

        return _submit_llm_generate_job(
            messages=normalized_messages,
            model=model,
            max_tokens=max_tokens,
            temperature=temperature,
            top_p=top_p,
            clean_artifacts=clean_artifacts,
            remove_reasoning=remove_reasoning,
            allow_tool_calls=allow_tool_calls,
            enable_thinking=enable_thinking,
            thinking_budget=thinking_budget,
            source=source,
        )

    except LLMQueueFullError:
        # 必须让 HTTP 层有机会返回 503。
        raise

    except Exception as exc:
        _llm_log.warning(
            "MLX LLM generation error: %s",
            exc,
            exc_info=True,
        )

        return None


def correct_text_sync(text: str, context: str = "") -> str:
    """Correct transcription errors using LLM."""
    result = _generate_llm_text_via_worker(
        messages=[
            {
                "role": "system",
                "content": (
                    "You are a transcription corrector. Your ONLY job is to fix errors in dictated text.\n"
                    "CRITICAL RULES:\n"
                    "1. PRESERVE the original language. If the input is English, output English. If Chinese, output Chinese. If a mix, stay a mix. NEVER translate.\n"
                    "2. Fix obvious transcription errors (misheard words, homophones).\n"
                    "3. Add appropriate punctuation.\n"
                    "4. If Chinese text contains Traditional characters, convert to Simplified (繁體→简体).\n"
                    "5. Do NOT change meaning, add content, or remove content.\n"
                    "6. Output ONLY the corrected text.\n"
                    "7. DO NOT output reasoning, analysis, explanations, markdown, XML tags, or <think> blocks.\n"
                    "8. Do not think step by step.\n"
                    "9. Do not use <think> or </think>. If you need to reason, do it silently."
                ),
            },
            {
                "role": "user",
                "content": f"Dictated text: {text}\n\nCorrected text:",
            },
        ],
        model=DICTATION_CORRECTION_MODEL,
        max_tokens=500,
        temperature=0.1,
    )

    if result:
        return result

    _llm_log.warning("LLM correction failed, using raw text")
    return text


def _submit_completion_job(
    prompt: str,
    model: Optional[str] = None,
    model_kind: str = "llm",
    max_tokens: int = 256,
    temperature: float = 0.7,
    top_p: float = 1.0,
    timeout: float = 180.0,
) -> Optional[str]:
    if SERVER_SHUTTING_DOWN.is_set():
        return None

    start_llm_worker()

    out_q = queue.Queue(maxsize=4)
    stop_event = threading.Event()

    job = {
        "type": "completion",
        "model_kind": model_kind,
        "model": model or DEFAULT_LLM_ALIAS,
        "prompt": prompt,
        "max_tokens": max_tokens,
        "temperature": temperature,
        "top_p": top_p,
        "out_q": out_q,
        "stop_event": stop_event,
    }

    _submit_llm_job(job)

    try:
        item = out_q.get(timeout=timeout)

    except queue.Empty as exc:
        stop_event.set()

        raise TimeoutError(
            f"Completion job timed out after {timeout:.1f} seconds"
        ) from exc

    if not isinstance(item, tuple):
        raise RuntimeError("Completion worker returned an invalid response")

    typ = item[0]

    payload = item[1] if len(item) > 1 else None

    if typ == "result":
        return payload

    if typ == "error":
        raise RuntimeError(str(payload))

    raise RuntimeError(
        f"Completion worker returned an unexpected response type: {typ!r}"
    )


def _submit_embed_job(
    texts: Union[str, list[str]],
    model: Optional[str] = None,
    batch_size: int = DEFAULT_EMBED_BATCH_SIZE,
    timeout: float = 120.0,
) -> Optional[list]:
    if SERVER_SHUTTING_DOWN.is_set():
        return None

    start_llm_worker()

    out_q = queue.Queue(maxsize=4)
    stop_event = threading.Event()

    job = {
        "type": "embed",
        "model": resolve_embed_model_name(model),
        "texts": texts,
        "batch_size": batch_size,
        "out_q": out_q,
        "stop_event": stop_event,
    }

    _submit_llm_job(job)

    try:
        item = out_q.get(timeout=timeout)

    except queue.Empty as exc:
        stop_event.set()

        raise TimeoutError(
            f"Embed generation job timed out after {timeout:.1f} seconds"
        ) from exc

    if not isinstance(item, tuple):
        raise RuntimeError("Embed worker returned an invalid response")

    typ = item[0]

    payload = item[1] if len(item) > 1 else None

    if typ == "result":
        return payload

    if typ == "error":
        raise RuntimeError(str(payload))

    raise RuntimeError(f"Embed worker returned an unexpected response type: {typ!r}")


def _submit_rerank_job(
    query: str,
    docs: list,
    model: Optional[str] = None,
    batch_size: int = DEFAULT_RERANK_BATCH_SIZE,
    timeout: float = 120.0,
) -> Optional[RerankPayload]:
    if SERVER_SHUTTING_DOWN.is_set():
        return None

    start_llm_worker()

    out_q = queue.Queue(maxsize=4)
    stop_event = threading.Event()

    job = {
        "type": "rerank",
        "model": resolve_rerank_model_name(model),
        "query": query,
        "docs": docs,
        "batch_size": batch_size,
        "out_q": out_q,
        "stop_event": stop_event,
    }

    _submit_llm_job(job)

    try:
        item = out_q.get(timeout=timeout)

    except queue.Empty as exc:
        stop_event.set()

        raise TimeoutError(
            f"Rerank generation job timed out after {timeout:.1f} seconds"
        ) from exc

    if not isinstance(item, tuple):
        raise RuntimeError("Rerank worker returned an invalid response")

    typ = item[0]

    payload = item[1] if len(item) > 1 else None

    if typ == "result":
        return payload

    if typ == "error":
        raise RuntimeError(str(payload))

    raise RuntimeError(f"Rerank worker returned an unexpected response type: {typ!r}")

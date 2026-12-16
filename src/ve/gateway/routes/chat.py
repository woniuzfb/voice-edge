from __future__ import annotations
import ve.local_llm.worker as _m_ve_local_llm_worker

from starlette.requests import ClientDisconnect
from starlette.responses import JSONResponse, Response, StreamingResponse
from typing import (
    Sequence,
)
import asyncio
import json
import queue
import threading
import time

from ve.browser.router import (
    _sanitize_browser_chat_request,
    dispatch_browser_chat_model,
)
from ve.core.config import (
    BROWSER_MODEL_ALIASES,
    DEFAULT_EMBED_BATCH_SIZE,
    DEFAULT_FIM_ALIAS,
    DEFAULT_LLM_ALIAS,
    DEFAULT_RERANK_BATCH_SIZE,
    EMBEDDING_TRUNCATE_NORMALIZE_DEFAULT,
    EMBED_MODEL_ID,
    OPENCODE_MODEL_PREFIX,
    OPENCODE_PROTOCOL_SYSTEMONE,
    OPENCODE_ZEN_ENDPOINT,
    RERANK_MODEL_ID,
    SERVER_SHUTTING_DOWN,
    _app_log,
    _embedding_log,
    _http_log,
    _llm_log,
    _rerank_log,
)
from ve.core.diagnostics import log_memory_state
from ve.gemini.common.models import _gemini_is_model
from ve.gemini.robin.client import _direct_gemini_chat_response
from ve.local_llm.embedding_rerank import (
    normalize_stop_sequences,
    reject_wrong_model_namespace,
    resolve_fim_model_name,
    resolve_llm_model_name,
)
from ve.local_llm.templates import (
    normalize_chat_messages_for_template,
    prepare_tool_call_messages,
)
from ve.local_llm.vlm_engine import (
    _apply_embedding_dimensions,
    _encode_embedding_vector,
    _parse_embedding_dimensions,
    apply_thinking_policy_to_messages,
)
from ve.local_llm.worker import (
    LLMQueueFullError,
    _generate_llm_text_via_worker,
    _submit_llm_job,
    start_llm_worker,
)
from ve.protocol.browser_relay import BROWSER_RELAY
from ve.protocol.fim import (
    _debug_completion_log,
    build_completion_prompt,
    convert_legacy_functions,
    extract_fim_from_prompt,
    get_fim_profile_for_model,
    prepare_response_format_messages,
)
from ve.protocol.model_parser import (
    CHAT_EOS_MARKERS,
    ModelProtocolParser,
    ParserEvent,
    StreamingStopFilter,
    cut_at_llm_stop_marker,
    cut_at_stop_sequences,
    parse_complete_response,
    strip_llm_artifacts,
)
from ve.protocol.sse import (
    DISABLED_REASONING_EFFORTS,
    _SSE_DONE_FRAME,
    _chat_sse_data,
    _make_chat_content_chunk,
    _make_chat_finish_chunk,
    _make_chat_reasoning_chunk,
    _make_chat_tool_chunk,
    _resolve_chat_completion_max_tokens,
    parse_bool_field,
    parse_optional_bool,
    parse_optional_reasoning_effort,
    resolve_thinking_enabled_from_body,
)
from ve.providers.opencode import (
    _direct_opencode_chat_response,
    _opencode_is_model,
    _opencode_resolve_spec,
    _opencode_session_id,
    _opencode_shared_client,
)
from ve.providers.opencode import OpenCodeConfig
from ve.providers.openrouter import (
    _direct_openrouter_chat_response,
    _direct_openrouter_text_completion,
    _openrouter_is_model,
)


async def completions_api(request):
    """
    OpenAI-compatible /v1/completions endpoint.

    Supports:
    - prompt: string or list[string]
    - suffix: optional FIM suffix
    - stream: SSE streaming
    - stop: string or list[string]
    """

    try:
        body = await request.json()

        _debug_completion_log(
            "request_body",
            body=body,
        )

        prompt_input = body.get("prompt", "")
        suffix = body.get("suffix", None)

        # Continue sends FIM in prompt:
        # <fim_prefix>prefix<fim_suffix>suffix<fim_middle>
        detected_fim = False

        if isinstance(prompt_input, str) and suffix is None:
            detected_fim, detected_prefix, detected_suffix = extract_fim_from_prompt(
                prompt_input
            )

            if detected_fim:
                prompt_input = detected_prefix
                suffix = detected_suffix

        if isinstance(prompt_input, list):
            prompts = [str(x) for x in prompt_input]
        else:
            prompts = [str(prompt_input)]

        is_fim_request = suffix is not None or detected_fim

        requested_model = body.get("model", None)

        if _openrouter_is_model(requested_model):
            openrouter_stream = body.get("stream", False) in (True, "true", "True", "1")
            return await _direct_openrouter_text_completion(
                dict(body), openrouter_stream
            )

        # OpenCode has no legacy text-completion endpoint: every model is served
        # through /v1/chat/completions (or the Responses/Messages protocol).
        if _opencode_is_model(requested_model):
            return JSONResponse(
                {
                    "error": {
                        "message": (
                            f"{requested_model} is a chat model; use "
                            "/v1/chat/completions instead of /v1/completions"
                        ),
                        "type": "opencode_model_error",
                    }
                },
                status_code=400,
            )

        if is_fim_request:
            requested_model = requested_model or DEFAULT_FIM_ALIAS

            err = reject_wrong_model_namespace(
                requested_model,
                expected_prefix="FIM:",
                endpoint_name="/v1/completions FIM",
            )

            if err:
                _llm_log.warning(err)
                return JSONResponse({"error": err}, status_code=400)

            resolved_model = resolve_fim_model_name(requested_model)
            model_kind = "fim"

        else:
            requested_model = requested_model or DEFAULT_LLM_ALIAS

            err = reject_wrong_model_namespace(
                requested_model,
                expected_prefix="LLM:",
                endpoint_name="/v1/completions",
            )

            if err:
                _llm_log.warning(err)
                return JSONResponse({"error": err}, status_code=400)

            resolved_model = resolve_llm_model_name(requested_model)
            model_kind = "llm"

        fim_profile = get_fim_profile_for_model(requested_model)

        max_tokens = int(body.get("max_tokens", body.get("max_completion_tokens", 256)))
        temperature = float(body.get("temperature", 0.7))
        top_p_val = float(body.get("top_p", 1.0))
        stream_mode = body.get("stream", False) in (True, "true", "True", "1")
        echo = bool(body.get("echo", False))

        stream_options = body.get("stream_options") or {}
        if stream_options and not stream_mode:
            return JSONResponse(
                {"error": "stream_options can only be used when stream=true"},
                status_code=400,
            )

        if not isinstance(stream_options, dict):
            return JSONResponse(
                {"error": "stream_options must be an object"},
                status_code=400,
            )

        include_stream_usage = bool(stream_options.get("include_usage", False))

        stop_sequences = normalize_stop_sequences(body.get("stop"), fim_profile)

        if is_fim_request:
            fim_stops = [
                fim_profile.get("prefix", ""),
                fim_profile.get("suffix", ""),
                fim_profile.get("middle", ""),
                fim_profile.get("pad", ""),
                fim_profile.get("file_sep", ""),
                "<|endoftext|>",
            ]

            # In FIM mode, if the model starts reproducing suffix, stop there.
            suffix_text = str(suffix).strip()
            if suffix_text and suffix_text not in stop_sequences:
                stop_sequences.append(suffix_text)

            for s in fim_stops:
                if s and s not in stop_sequences:
                    stop_sequences.append(s)

        _debug_completion_log(
            "parsed_request",
            model=requested_model,
            model_kind=model_kind,
            resolved_model=resolved_model,
            stream=stream_mode,
            detected_fim=detected_fim,
            is_fim_request=is_fim_request,
            prompt_type=type(prompt_input).__name__,
            prompt_count=len(prompts),
            suffix=suffix,
            max_tokens=max_tokens,
            temperature=temperature,
            top_p=top_p_val,
            stop=body.get("stop"),
            normalized_stop=stop_sequences,
            echo=echo,
        )

        if not prompts:
            return JSONResponse({"error": "No prompt provided"}, status_code=400)

        # Streaming only supports one prompt for simplicity.
        if stream_mode and len(prompts) != 1:
            return JSONResponse(
                {"error": "Streaming completions only support a single prompt"},
                status_code=400,
            )

        completion_id = f"cmpl-{time.monotonic_ns()}"

        created = int(time.time())
        model_name = requested_model

        if stream_mode:
            raw_prompt = build_completion_prompt(
                prompts[0], suffix=suffix, fim_profile=fim_profile
            )

            _debug_completion_log(
                "built_prompt",
                is_fim=suffix is not None,
                raw_prompt=raw_prompt,
                stop_sequences=stop_sequences,
            )

            result_queue = queue.Queue(maxsize=32)

            stop_event = threading.Event()

            start_llm_worker()

            job = {
                "type": "completion_stream",
                "model_kind": model_kind,
                "model": requested_model,
                "prompt": raw_prompt,
                "max_tokens": max_tokens,
                "temperature": temperature,
                "top_p": top_p_val,
                "out_q": result_queue,
                "stop_event": stop_event,
            }

            try:
                _submit_llm_job(job)

            except LLMQueueFullError as exc:
                return JSONResponse(
                    {
                        "error": {
                            "message": str(exc),
                            "type": "server_busy",
                        }
                    },
                    status_code=503,
                    headers={
                        "Retry-After": "1",
                    },
                )

            async def stream_completion():

                pending_text = ""

                suffix_tail = len(str(suffix or "")) - 1 if suffix is not None else 0

                max_stop_tail = max(
                    max([len(s) for s in stop_sequences], default=0) - 1,
                    suffix_tail,
                )
                max_stop_tail = max(0, max_stop_tail)

                finish_reason = None

                try:
                    while True:
                        if SERVER_SHUTTING_DOWN.is_set():
                            _llm_log.info(
                                "Completion stream ending because server is shutting down"
                            )
                            stop_event.set()
                            return

                        if await request.is_disconnected():
                            _llm_log.info("Completion API client disconnected")
                            stop_event.set()
                            return

                        try:
                            item = await asyncio.to_thread(
                                result_queue.get,
                                timeout=0.1,
                            )
                        except queue.Empty:
                            continue

                        if not isinstance(item, tuple):
                            continue

                        item_type = item[0]
                        payload = item[1] if len(item) > 1 else None

                        if item_type == "error":
                            yield f"data: {json.dumps({'error': payload})}\n\n"
                            yield _SSE_DONE_FRAME
                            return

                        if item_type == "done":
                            finish_reason = payload or "stop"

                            final_text = pending_text
                            hit_stop = False
                            hit_suffix_overlap = False

                            if final_text:
                                final_text, hit_stop = cut_at_stop_sequences(
                                    final_text,
                                    stop_sequences,
                                )

                                # if suffix is not None:
                                #     final_text, hit_suffix_overlap = cut_at_suffix_overlap(
                                #         final_text,
                                #         suffix,
                                #     )

                            _debug_completion_log(
                                "stream_done_flush",
                                pending_text=pending_text,
                                final_text=final_text,
                                hit_stop=hit_stop,
                                hit_suffix_overlap=hit_suffix_overlap,
                                finish_reason=finish_reason,
                            )

                            if hit_stop or hit_suffix_overlap:
                                finish_reason = "stop"

                            if final_text:
                                chunk = {
                                    "id": completion_id,
                                    "object": "text_completion",
                                    "created": created,
                                    "model": model_name,
                                    "choices": [
                                        {
                                            "text": final_text,
                                            "index": 0,
                                            "logprobs": None,
                                            "finish_reason": None,
                                        }
                                    ],
                                }

                                _debug_completion_log(
                                    "stream_yield_done_flush",
                                    text=final_text,
                                    finish_reason=finish_reason,
                                )

                                yield f"data: {json.dumps(chunk, ensure_ascii=False)}\n\n"
                                await asyncio.sleep(0)

                            pending_text = ""
                            break

                        if item_type == "token_text":
                            token_text = payload or ""

                        elif item_type == "token":
                            gen_resp = payload
                            if gen_resp is None:
                                continue
                            token_text = gen_resp.text or ""

                        else:
                            continue

                        # if token_text:
                        #     _debug_completion_log(
                        #         "stream_token",
                        #         token_text=token_text,
                        #         pending_text=pending_text,
                        #         finish_reason=finish_reason,
                        #     )

                        token_text, hit_llm_stop = cut_at_llm_stop_marker(token_text)

                        if hit_llm_stop:
                            finish_reason = "stop"

                        pending_text += token_text

                        emit_text, hit_stop = cut_at_stop_sequences(
                            pending_text,
                            stop_sequences,
                        )

                        if hit_stop:
                            finish_reason = "stop"

                            if emit_text:
                                chunk = {
                                    "id": completion_id,
                                    "object": "text_completion",
                                    "created": created,
                                    "model": model_name,
                                    "choices": [
                                        {
                                            "text": emit_text,
                                            "index": 0,
                                            "logprobs": None,
                                            "finish_reason": None,
                                        }
                                    ],
                                }

                                yield f"data: {json.dumps(chunk, ensure_ascii=False)}\n\n"

                            break

                        # Hold a small tail so stop sequences split across tokens
                        # are less likely to leak.
                        if max_stop_tail and len(pending_text) > max_stop_tail:
                            emit = pending_text[:-max_stop_tail]
                            pending_text = pending_text[-max_stop_tail:]
                        else:
                            emit = ""

                        if emit:
                            chunk = {
                                "id": completion_id,
                                "object": "text_completion",
                                "created": created,
                                "model": model_name,
                                "choices": [
                                    {
                                        "text": emit,
                                        "index": 0,
                                        "logprobs": None,
                                        "finish_reason": None,
                                    }
                                ],
                            }

                            # _debug_completion_log(
                            #     "stream_yield_chunk",
                            #     emit=emit,
                            #     finish_reason=finish_reason,
                            # )

                            yield f"data: {json.dumps(chunk, ensure_ascii=False)}\n\n"

                        if hit_llm_stop:
                            break

                    final_chunk = {
                        "id": completion_id,
                        "object": "text_completion",
                        "created": created,
                        "model": model_name,
                        "choices": [
                            {
                                "text": "",
                                "index": 0,
                                "logprobs": None,
                                "finish_reason": finish_reason or "stop",
                            }
                        ],
                    }

                    _debug_completion_log(
                        "stream_final_chunk",
                        finish_reason=finish_reason or "stop",
                    )

                    yield f"data: {json.dumps(final_chunk, ensure_ascii=False)}\n\n"

                    if include_stream_usage:
                        usage_chunk = {
                            "id": completion_id,
                            "object": "text_completion",
                            "created": created,
                            "model": model_name,
                            "choices": [],
                            "usage": {
                                "prompt_tokens": 0,
                                "completion_tokens": 0,
                                "total_tokens": 0,
                            },
                        }

                        yield f"data: {json.dumps(usage_chunk, ensure_ascii=False)}\n\n"

                    yield _SSE_DONE_FRAME

                except asyncio.CancelledError:
                    # _app_log.info("Completion stream cancelled")
                    stop_event.set()
                    return

                finally:
                    stop_event.set()

                    try:
                        while True:
                            result_queue.get_nowait()
                    except queue.Empty:
                        pass

            return StreamingResponse(
                stream_completion(),
                media_type="text/event-stream",
                headers={
                    "Cache-Control": "no-cache",
                    "Connection": "keep-alive",
                    "X-Accel-Buffering": "no",
                    "Access-Control-Allow-Origin": "*",
                },
            )

        # Non-streaming mode
        choices = []

        for idx, p in enumerate(prompts):
            raw_prompt = build_completion_prompt(
                p, suffix=suffix, fim_profile=fim_profile
            )

            _debug_completion_log(
                "built_prompt",
                is_fim=suffix is not None,
                raw_prompt=raw_prompt,
                stop_sequences=stop_sequences,
            )

            try:
                output = await asyncio.to_thread(
                    _m_ve_local_llm_worker._submit_completion_job,
                    prompt=raw_prompt,
                    model=requested_model,
                    model_kind=model_kind,
                    max_tokens=max_tokens,
                    temperature=temperature,
                    top_p=top_p_val,
                )

            except LLMQueueFullError as exc:
                return JSONResponse(
                    {
                        "error": {
                            "message": str(exc),
                            "type": "server_busy",
                        }
                    },
                    status_code=503,
                    headers={
                        "Retry-After": "1",
                    },
                )

            _debug_completion_log(
                "worker_raw_output",
                index=idx,
                output=output,
            )

            if output is None:
                return JSONResponse(
                    {"error": "Completion generation failed"},
                    status_code=500,
                )

            output_before_cleanup = output

            output = strip_llm_artifacts(output, remove_reasoning=False)
            output_after_artifact_cleanup = output

            output, hit_user_stop = cut_at_stop_sequences(output, stop_sequences)

            hit_suffix_overlap = False

            # if suffix is not None:
            #     output, hit_suffix_overlap = cut_at_suffix_overlap(output, suffix)

            _debug_completion_log(
                "postprocess_output",
                index=idx,
                before_cleanup=output_before_cleanup,
                after_artifact_cleanup=output_after_artifact_cleanup,
                after_stop_cut=output,
                hit_user_stop=hit_user_stop,
                hit_suffix_overlap=hit_suffix_overlap,
            )

            if echo:
                visible_prompt = p
                text = visible_prompt + output
            else:
                text = output

            choices.append(
                {
                    "text": text,
                    "index": idx,
                    "logprobs": None,
                    "finish_reason": "stop",
                }
            )

        return JSONResponse(
            {
                "id": completion_id,
                "object": "text_completion",
                "created": created,
                "model": model_name,
                "choices": choices,
                "usage": {
                    "prompt_tokens": 0,
                    "completion_tokens": 0,
                    "total_tokens": 0,
                },
            }
        )

    except ClientDisconnect:
        _llm_log.info("Completions API client disconnected")
        return Response(status_code=499)
    except asyncio.CancelledError:
        _llm_log.info("Completions API cancelled during shutdown")
        raise
    except Exception as e:
        _llm_log.error(f"Completions API error: {e}")
        return JSONResponse({"error": str(e)}, status_code=500)


async def chat_api(request):
    """
    OpenAI-compatible /v1/chat/completions endpoint.
    Supports full SSE streaming when stream=true.
    Tool calling is enabled only when tools/tool_choice is supplied.
    Accepts JSON: { model, messages, tools, tool_choice, temperature, max_completion_tokens, max_tokens, stream }
    """
    try:
        body = await request.json()
        if not isinstance(body, dict):
            return JSONResponse(
                {"error": "JSON body must be an object"}, status_code=400
            )

        body = convert_legacy_functions(body)
        messages = body.get("messages", [])
        temperature = body.get("temperature", 0.7)
        top_p_val = body.get("top_p", 1.0)
        try:
            max_tokens = _resolve_chat_completion_max_tokens(body, default=500)
        except ValueError as exc:
            invalid_param = (
                "max_completion_tokens"
                if body.get("max_completion_tokens") is not None
                else "max_tokens"
            )
            return JSONResponse(
                {
                    "error": {
                        "message": str(exc),
                        "type": "invalid_request_error",
                        "param": invalid_param,
                        "code": None,
                    }
                },
                status_code=400,
            )

        stream_mode = body.get("stream", False) in (True, "true", "True", "1")

        try:
            enable_thinking = parse_optional_bool(
                body.get("enable_thinking"),
                default=False,
                field_name="enable_thinking",
            )
        except ValueError as exc:
            return JSONResponse(
                {"error": str(exc)},
                status_code=400,
            )

        try:
            reasoning_effort = parse_optional_reasoning_effort(
                body.get("reasoning_effort"),
            )
        except ValueError as exc:
            return JSONResponse(
                {"error": str(exc)},
                status_code=400,
            )

        if reasoning_effort in DISABLED_REASONING_EFFORTS:
            enable_thinking = False
        elif reasoning_effort is not None:
            enable_thinking = True

        thinking_budget = body.get("thinking_budget")

        if thinking_budget is not None:
            try:
                thinking_budget = int(thinking_budget)
            except (TypeError, ValueError):
                return JSONResponse(
                    {"error": ("thinking_budget must be an integer or null")},
                    status_code=400,
                )

        if not enable_thinking:
            thinking_budget = 0
        elif thinking_budget is not None and thinking_budget <= 0:
            thinking_budget = None

        stream_options = body.get("stream_options") or {}
        if stream_options and not stream_mode:
            return JSONResponse(
                {"error": "stream_options can only be used when stream=true"},
                status_code=400,
            )

        if not isinstance(stream_options, dict):
            return JSONResponse(
                {"error": "stream_options must be an object"},
                status_code=400,
            )

        include_stream_usage = bool(stream_options.get("include_usage", False))

        response_format = body.get("response_format")
        if response_format:
            messages, response_format_error = prepare_response_format_messages(
                messages,
                response_format,
            )
            if response_format_error:
                return JSONResponse({"error": response_format_error}, status_code=400)

        if not messages:
            return JSONResponse({"error": "No messages provided"}, status_code=400)

        parallel_tool_calls = body.get("parallel_tool_calls", True)

        if not isinstance(parallel_tool_calls, bool):
            return JSONResponse(
                {"error": "parallel_tool_calls must be a boolean"},
                status_code=400,
            )

        requested_model = body.get("model", DEFAULT_LLM_ALIAS)

        # OpenRouter and OpenCode are native HTTP upstreams with their
        # own reasoning/thinking controls. Route them BEFORE apply_thinking_policy_to_messages
        # so omitting the custom `enable_thinking` flag never injects
        # "Answer directly and provide only the final answer. Do not expose internal reasoning or analysis."
        # into the system prompt.
        if _openrouter_is_model(requested_model):
            return await _direct_openrouter_chat_response(
                dict(body),
                list(messages),
                stream_mode,
            )

        if _opencode_is_model(requested_model):
            return await _direct_opencode_chat_response(
                dict(body),
                list(messages),
                stream_mode,
            )

        if _gemini_is_model(requested_model):
            return await _direct_gemini_chat_response(
                dict(body),
                list(messages),
                stream_mode,
                request=request,
            )

        policy_enable_thinking = (
            resolve_thinking_enabled_from_body(
                body, default=(requested_model == "LLM:qwen")
            )
            if requested_model in BROWSER_MODEL_ALIASES
            else enable_thinking
        )
        messages = apply_thinking_policy_to_messages(
            messages,
            enable_thinking=policy_enable_thinking,
        )
        # Snapshot BEFORE normalize. Browser-backed providers (M365, Qwen,
        # Doubao, DeepSeek) parse multimodal content (image_url parts) natively,
        # but normalize_chat_messages_for_template json.dumps()-es any non-str
        # content into literal text for strict local MLX chat templates. Running
        # it first collapsed a pasted image into a giant JSON string, so the
        # browser vision path saw only text. Give browser providers the raw,
        # un-normalized messages; local models still use the normalized copy.
        browser_source_messages = messages
        messages = normalize_chat_messages_for_template(messages)

        # Browser-backed models are plain chat providers. Route them before
        # OpenAI tool validation/instruction injection, stripping tool protocol
        # fields instead of rejecting an otherwise valid chat request.
        if requested_model in BROWSER_MODEL_ALIASES:
            # Keep the OpenAI tool-call fields for ANY browser model whose relay
            # policy advertises tool support (supports_tools=True), so the unified
            # relay can inject <tool_use_instructions> and intercept tool calls.
            if BROWSER_RELAY.policy_for(requested_model).supports_tools:
                browser_body, browser_messages = (
                    dict(body),
                    list(browser_source_messages),
                )
            else:
                browser_body, browser_messages = _sanitize_browser_chat_request(
                    body,
                    browser_source_messages,
                )
                if any(
                    key in body
                    for key in (
                        "tools",
                        "tool_choice",
                        "parallel_tool_calls",
                        "functions",
                        "function_call",
                    )
                ):
                    _http_log.info(
                        "Ignoring OpenAI tool-call fields for plain browser model %s",
                        requested_model,
                    )
            return await dispatch_browser_chat_model(
                requested_model,
                browser_body,
                browser_messages,
                stream_mode,
            )

        (
            tool_mode,
            tool_choice_mode,
            forced_tool_name,
            messages,
            allowed_tool_names,
            tool_error,
        ) = prepare_tool_call_messages(
            messages,
            body.get("tools"),
            body.get("tool_choice"),
            parallel_tool_calls=parallel_tool_calls,
        )

        if tool_error:
            return JSONResponse(
                {"error": tool_error},
                status_code=400,
            )

        messages = normalize_chat_messages_for_template(messages)

        err = reject_wrong_model_namespace(
            requested_model,
            expected_prefix="LLM:",
            endpoint_name="/v1/chat/completions",
        )

        if err:
            _http_log.warning(err)
            return JSONResponse({"error": err}, status_code=400)

        resolved_model = resolve_llm_model_name(requested_model)
        model_name = requested_model or DEFAULT_LLM_ALIAS

        if stream_mode:
            result_queue = queue.Queue(maxsize=32)

            stop_event = threading.Event()

            start_llm_worker()

            job = {
                "type": "stream",
                "model": resolved_model,
                "messages": messages,
                "max_tokens": max_tokens,
                "temperature": temperature,
                "top_p": top_p_val,
                "allow_tool_calls": tool_mode,
                "tool_choice_mode": tool_choice_mode,
                "forced_tool_name": forced_tool_name,
                "enable_thinking": enable_thinking,
                "thinking_budget": thinking_budget,
                "out_q": result_queue,
                "stop_event": stop_event,
                "source": body.get("source"),
            }

            try:
                log_memory_state("before tool-result LLM pass")
                _submit_llm_job(job)
                log_memory_state("after tool-result LLM pass")
            except LLMQueueFullError as exc:
                return JSONResponse(
                    {
                        "error": {
                            "message": str(exc),
                            "type": "server_busy",
                        }
                    },
                    status_code=503,
                    headers={
                        "Retry-After": "1",
                    },
                )

            except RuntimeError as exc:
                # 例如服务器正在关闭。
                return JSONResponse(
                    {
                        "error": {
                            "message": str(exc),
                            "type": "service_unavailable",
                        }
                    },
                    status_code=503,
                )

            async def stream_chat_completions():
                prompt_id = f"chatcmpl-{time.monotonic_ns()}"

                created = int(time.time())

                protocol_parser = ModelProtocolParser(
                    allowed_tools=allowed_tool_names,
                    tool_policy=tool_choice_mode,
                    forced_tool=(
                        forced_tool_name if tool_choice_mode == "forced" else None
                    ),
                    parallel_tool_calls=parallel_tool_calls,
                    expose_reasoning=enable_thinking,
                )

                eos_filter = StreamingStopFilter(CHAT_EOS_MARKERS)

                finish_reason = None
                role_sent = False
                parser_finalized = False

                def serialize_parser_events(
                    parser_events: Sequence[ParserEvent],
                ) -> list[str]:
                    """
                    Convert semantic parser events to OpenAI-compatible SSE chunks.

                    This function does not parse raw model text. It only converts
                    already-classified parser events into SSE output.
                    """
                    nonlocal role_sent

                    sse_events: list[str] = []

                    for event in parser_events:
                        # ====================================================
                        # Visible assistant content
                        # ====================================================
                        if event.kind == "content":
                            if not event.text:
                                continue

                            sse_events.append(
                                _make_chat_content_chunk(
                                    prompt_id=prompt_id,
                                    created=created,
                                    model_name=model_name,
                                    text=event.text,
                                    include_role=not role_sent,
                                )
                            )

                            role_sent = True
                            continue

                        # ====================================================
                        # Reasoning content
                        # ====================================================
                        if event.kind == "reasoning":
                            if not enable_thinking or not event.text:
                                continue

                            sse_events.append(
                                _make_chat_reasoning_chunk(
                                    prompt_id=prompt_id,
                                    created=created,
                                    model_name=model_name,
                                    text=event.text,
                                    include_role=not role_sent,
                                )
                            )

                            role_sent = True
                            continue

                        # ====================================================
                        # Start of an OpenAI tool call
                        # ====================================================
                        if event.kind == "tool_start":
                            if (
                                event.index is None
                                or not event.call_id
                                or not event.name
                            ):
                                _app_log.warning(
                                    "Ignoring invalid tool_start event: %r",
                                    event,
                                )
                                continue

                            sse_events.append(
                                _make_chat_tool_chunk(
                                    prompt_id=prompt_id,
                                    created=created,
                                    model_name=model_name,
                                    call_index=event.index,
                                    call_id=event.call_id,
                                    function_name=event.name,
                                    arguments_delta="",
                                    include_role=not role_sent,
                                )
                            )

                            role_sent = True
                            continue

                        # ====================================================
                        # OpenAI tool-call arguments
                        # ====================================================
                        if event.kind == "arguments_delta":
                            if event.index is None:
                                _app_log.warning(
                                    "Ignoring arguments event without an index: %r",
                                    event,
                                )
                                continue

                            sse_events.append(
                                _make_chat_tool_chunk(
                                    prompt_id=prompt_id,
                                    created=created,
                                    model_name=model_name,
                                    call_index=event.index,
                                    arguments_delta=event.text,
                                )
                            )

                            continue

                        # ====================================================
                        # End of a tool call
                        # ====================================================
                        if event.kind == "tool_end":
                            # OpenAI streaming does not require a separate tool_end
                            # chunk. The final response uses:
                            #
                            #     finish_reason = "tool_calls"
                            #
                            continue

                        # ====================================================
                        # Parser warnings stay in server logs
                        # ====================================================
                        if event.kind == "warning":
                            _app_log.warning(
                                "Model protocol parser warning: %s",
                                event.text,
                            )

                    return sse_events

                async def finalize_protocol_stream():
                    """Flush EOS and protocol-parser tails exactly once.

                    The old code only finalized from the worker's ``done`` item.
                    Local termination (EOS marker, parser error, disconnect) could
                    bypass ``eos_filter.finish()`` / ``protocol_parser.finish()``.
                    """
                    nonlocal parser_finalized
                    if parser_finalized:
                        return []
                    parser_finalized = True
                    output = []
                    eos_tail = eos_filter.finish()
                    if eos_tail:
                        output.extend(
                            serialize_parser_events(protocol_parser.feed(eos_tail))
                        )
                    output.extend(serialize_parser_events(protocol_parser.finish()))
                    return output

                try:
                    while True:
                        if SERVER_SHUTTING_DOWN.is_set():
                            _llm_log.info(
                                "HTTP chat stream ending because "
                                "server is shutting down"
                            )
                            stop_event.set()
                            return

                        if await request.is_disconnected():
                            _llm_log.info("Client disconnected, stopping generation")
                            stop_event.set()
                            return

                        try:
                            item = await asyncio.to_thread(
                                result_queue.get,
                                timeout=0.1,
                            )
                        except queue.Empty:
                            continue

                        if not isinstance(item, tuple):
                            continue

                        item_type = item[0]

                        payload = item[1] if len(item) > 1 else None

                        if item_type == "prompt":
                            continue

                        if item_type == "error":
                            yield _chat_sse_data(
                                {
                                    "error": {
                                        "message": str(payload),
                                        "type": "server_error",
                                    }
                                }
                            )

                            yield _SSE_DONE_FRAME
                            return

                        if item_type == "done":
                            worker_finish_reason = payload or "stop"

                            for sse_event in await finalize_protocol_stream():
                                yield sse_event

                            # ========================================================
                            # Decide OpenAI finish_reason
                            # ========================================================
                            if protocol_parser.error:
                                _llm_log.warning(
                                    "Protocol parser finished with error: %s",
                                    protocol_parser.error,
                                )

                                finish_reason = "stop"

                            elif protocol_parser.completed_calls > 0:
                                finish_reason = "tool_calls"

                            elif tool_choice_mode in (
                                "required",
                                "forced",
                            ):
                                # This normally also sets protocol_parser.error in
                                # protocol_parser.finish(), but keep the check explicit.
                                _llm_log.warning(
                                    "Model did not produce a valid required "
                                    "tool call: mode=%s",
                                    tool_choice_mode,
                                )

                                finish_reason = "stop"

                            elif worker_finish_reason in (
                                "stop",
                                "length",
                                "content_filter",
                            ):
                                finish_reason = worker_finish_reason

                            else:
                                finish_reason = "stop"

                            break

                        if item_type == "token_text":
                            token_text = str(payload or "")

                        elif item_type == "token":
                            gen_resp = payload

                            token_text = str(
                                getattr(
                                    gen_resp,
                                    "text",
                                    "",
                                )
                                or ""
                            )

                        else:
                            continue

                        if not token_text:
                            continue

                        # ============================================================
                        # Step 1: filter actual EOS markers
                        # ============================================================
                        #
                        # Do not call cut_at_llm_stop_marker() here.
                        #
                        # Its marker list contains tool-call markers, which would destroy
                        # a valid tool call before protocol_parser can parse it.
                        #
                        filtered_text, hit_eos = eos_filter.feed(token_text)

                        # ============================================================
                        # Step 2: parse channels, reasoning, content, and tool calls
                        # ============================================================
                        if filtered_text:
                            parser_events = protocol_parser.feed(filtered_text)

                            # ========================================================
                            # Step 3: convert parser events to OpenAI SSE
                            # ========================================================
                            for sse_event in serialize_parser_events(parser_events):
                                yield sse_event

                        # ============================================================
                        # Step 4: stop on fatal protocol errors
                        # ============================================================
                        if protocol_parser.error:
                            _llm_log.warning(
                                "Protocol parser stopped generation: %s",
                                protocol_parser.error,
                            )

                            finish_reason = "stop"
                            stop_event.set()
                            break

                        # ============================================================
                        # Step 5: stop when an actual EOS marker was reached
                        # ============================================================
                        if hit_eos:
                            finish_reason = "stop"
                            stop_event.set()
                            break

                    # Required for every local break path, not just worker done.
                    for sse_event in await finalize_protocol_stream():
                        yield sse_event

                    if protocol_parser.error:
                        finish_reason = "stop"
                    elif protocol_parser.completed_calls > 0:
                        finish_reason = "tool_calls"
                    elif finish_reason is None:
                        finish_reason = "stop"

                    yield _make_chat_finish_chunk(
                        prompt_id=prompt_id,
                        created=created,
                        model_name=model_name,
                        finish_reason=(finish_reason or "stop"),
                    )

                    if include_stream_usage:
                        usage_chunk = {
                            "id": prompt_id,
                            "object": "chat.completion.chunk",
                            "created": created,
                            "model": model_name,
                            "choices": [],
                            "usage": {
                                "prompt_tokens": 0,
                                "completion_tokens": 0,
                                "total_tokens": 0,
                            },
                        }

                        yield _chat_sse_data(usage_chunk)

                    yield _SSE_DONE_FRAME

                except asyncio.CancelledError:
                    stop_event.set()
                    raise

                finally:
                    stop_event.set()

                    try:
                        while True:
                            result_queue.get_nowait()
                    except queue.Empty:
                        pass

            return StreamingResponse(
                stream_chat_completions(),
                media_type="text/event-stream",
                headers={
                    "Cache-Control": "no-cache",
                    "Connection": "keep-alive",
                    "X-Accel-Buffering": "no",
                    "Access-Control-Allow-Origin": "*",
                },
            )

        # Non-streaming mode
        try:
            result = await asyncio.to_thread(
                _generate_llm_text_via_worker,
                messages=messages,
                model=resolved_model,
                max_tokens=max_tokens,
                temperature=temperature,
                top_p=top_p_val,
                clean_artifacts=not tool_mode,
                remove_reasoning=False,
                allow_tool_calls=tool_mode,
                enable_thinking=enable_thinking,
                thinking_budget=thinking_budget,
                source=body.get("source"),
            )

        except LLMQueueFullError as exc:
            return JSONResponse(
                {
                    "error": {
                        "message": str(exc),
                        "type": "server_busy",
                    }
                },
                status_code=503,
                headers={
                    "Retry-After": "1",
                },
            )

        if result is None:
            return JSONResponse({"error": "LLM generation failed"}, status_code=500)

        (
            tool_calls,
            content,
            reasoning_content,
            parse_error,
        ) = parse_complete_response(
            result,
            allowed_tools=allowed_tool_names,
            tool_policy=tool_choice_mode,
            forced_tool=(forced_tool_name if tool_choice_mode == "forced" else None),
            parallel_tool_calls=parallel_tool_calls,
            expose_reasoning=enable_thinking,
        )

        if parse_error:
            _http_log.warning(
                "Model response parse warning: %s",
                parse_error,
            )

        message = {"role": "assistant", "content": content}

        if tool_calls:
            message["tool_calls"] = tool_calls

        if enable_thinking and reasoning_content:
            message["reasoning_content"] = reasoning_content

        completion_id = f"chatcmpl-{time.time_ns()}"
        created = int(time.time())

        return JSONResponse(
            {
                "id": completion_id,
                "object": "chat.completion",
                "created": created,
                "model": model_name,
                "choices": [
                    {
                        "index": 0,
                        "message": message,
                        "finish_reason": "tool_calls" if tool_calls else "stop",
                    }
                ],
                "usage": {
                    "prompt_tokens": 0,
                    "completion_tokens": 0,
                    "total_tokens": 0,
                },
            }
        )

    except ClientDisconnect:
        _http_log.info("Chat API client disconnected")
        return Response(status_code=499)
    except asyncio.CancelledError:
        _http_log.info("Chat API cancelled during shutdown")
        raise
    except Exception as e:
        _http_log.error(f"Chat API error: {e}")
        return JSONResponse({"error": str(e)}, status_code=500)


async def systemone_api(request):
    """
    OpenCode System One (/v1/systemone) endpoint.
    Proxies structured classification/decision requests (e.g. TypeSafe AI Jev).
    Accepts JSON: { model, state, questions, ... }
    """
    try:
        config = OpenCodeConfig.load()
        if not config.api_keys:
            return JSONResponse(
                {
                    "error": {
                        "message": "VE_OPENCODE_API_KEYS is not configured",
                        "type": "opencode_config_error",
                    }
                },
                status_code=503,
            )

        try:
            body = await request.json()
        except Exception as exc:
            return JSONResponse(
                {
                    "error": {
                        "message": f"Invalid JSON body: {exc}",
                        "type": "invalid_request_error",
                    }
                },
                status_code=400,
            )

        if not isinstance(body, dict):
            return JSONResponse(
                {
                    "error": {
                        "message": "JSON body must be an object",
                        "type": "invalid_request_error",
                    }
                },
                status_code=400,
            )

        raw_model = str(body.get("model") or "").strip()
        if not raw_model:
            raw_model = "zen/jev-1.13"

        if not _opencode_is_model(raw_model):
            if "/" not in raw_model:
                raw_model = (
                    f"{OPENCODE_MODEL_PREFIX}{OPENCODE_ZEN_ENDPOINT}/{raw_model}"
                )
            else:
                raw_model = f"{OPENCODE_MODEL_PREFIX}{raw_model}"

        spec, model_error = _opencode_resolve_spec(raw_model)
        if spec is None:
            return JSONResponse(
                {
                    "error": {
                        "message": model_error or "OpenCode model is not available",
                        "type": "opencode_model_error",
                    }
                },
                status_code=404,
            )

        if spec.protocol != OPENCODE_PROTOCOL_SYSTEMONE:
            return JSONResponse(
                {
                    "error": {
                        "message": (
                            f"Model '{spec.public_id}' is not a System One model "
                            f"(protocol: {spec.protocol}). Use /v1/chat/completions instead."
                        ),
                        "type": "invalid_request_error",
                    }
                },
                status_code=400,
            )

        client = _opencode_shared_client(config)
        session_id = _opencode_session_id(body, spec)
        upstream_payload = dict(body)
        upstream_payload["model"] = spec.upstream_id

        return await client.complete(spec, upstream_payload, session_id=session_id)

    except ClientDisconnect:
        _http_log.info("SystemOne API client disconnected")
        return Response(status_code=499)
    except asyncio.CancelledError:
        _http_log.info("SystemOne API cancelled during shutdown")
        raise
    except Exception as e:
        _http_log.error(f"SystemOne API error: {e}")
        return JSONResponse({"error": str(e)}, status_code=500)


async def embeddings_api(request):

    try:
        body = await request.json()

        if not isinstance(body, dict):
            return JSONResponse(
                {"error": "JSON body must be an object"},
                status_code=400,
            )

        input_text = body.get("input")
        if not input_text:
            return JSONResponse({"error": "No input provided"}, status_code=400)

        if isinstance(input_text, str):
            texts = [input_text]
        elif isinstance(input_text, list):
            texts = [str(item) for item in input_text]
        else:
            return JSONResponse(
                {"error": "input must be a string or array"},
                status_code=400,
            )

        empty_indices = [index for index, text in enumerate(texts) if not text.strip()]

        if empty_indices:
            return JSONResponse(
                {
                    "error": (
                        "Embedding input contains empty text "
                        f"at indices: {empty_indices}"
                    )
                },
                status_code=400,
            )

        model = body.get("model") or EMBED_MODEL_ID

        err = reject_wrong_model_namespace(
            model,
            expected_prefix="embed:",
            endpoint_name="/v1/embeddings",
        )

        if err:
            _embedding_log.warning(err)
            return JSONResponse({"error": err}, status_code=400)

        try:
            dimensions = _parse_embedding_dimensions(body.get("dimensions"))
        except ValueError as exc:
            return JSONResponse({"error": str(exc)}, status_code=400)

        encoding_format = body.get("encoding_format", "float")
        if encoding_format not in ("float", "base64"):
            return JSONResponse(
                {"error": "encoding_format must be 'float' or 'base64'"},
                status_code=400,
            )

        (
            normalize_after_truncate,
            bool_error,
        ) = parse_bool_field(
            body,
            "normalize_after_truncate",
            default=EMBEDDING_TRUNCATE_NORMALIZE_DEFAULT,
        )
        if bool_error is not None:
            return bool_error

        try:
            vectors = await asyncio.to_thread(
                _m_ve_local_llm_worker._submit_embed_job,
                texts,
                model,
                DEFAULT_EMBED_BATCH_SIZE,
            )

        except LLMQueueFullError as exc:
            return JSONResponse(
                {
                    "error": {
                        "message": str(exc),
                        "type": "server_busy",
                    }
                },
                status_code=503,
                headers={
                    "Retry-After": "1",
                },
            )

        if vectors is None:
            return JSONResponse({"error": "Embedding failed"}, status_code=500)

        try:
            vectors = _apply_embedding_dimensions(
                vectors,
                dimensions,
                normalize_after_truncate=normalize_after_truncate,
            )
        except ValueError as exc:
            return JSONResponse({"error": str(exc)}, status_code=400)

        try:
            data = [
                {
                    "object": "embedding",
                    "index": i,
                    "embedding": _encode_embedding_vector(vec, encoding_format),
                }
                for i, vec in enumerate(vectors)
            ]
        except ValueError as exc:
            return JSONResponse({"error": str(exc)}, status_code=400)

        return JSONResponse(
            {
                "object": "list",
                "model": model,
                "data": data,
                "usage": {
                    "prompt_tokens": 0,
                    "total_tokens": 0,
                },
            }
        )

    except ClientDisconnect:
        _embedding_log.info("Embeddings API client disconnected")
        return Response(status_code=499)

    except asyncio.CancelledError:
        _embedding_log.info("Embeddings API cancelled during shutdown")
        raise

    except Exception as e:
        _embedding_log.error(f"Embeddings API error: {e}")
        return JSONResponse({"error": str(e)}, status_code=500)


async def rerank_api(request):

    try:
        body = await request.json()

        query = body.get("query", "")
        docs = body.get("documents", [])

        if not query:
            return JSONResponse({"error": "No query provided"}, status_code=400)

        if not docs:
            return JSONResponse({"error": "No documents provided"}, status_code=400)

        docs = [str(d) for d in docs]
        model = body.get("model") or RERANK_MODEL_ID

        err = reject_wrong_model_namespace(
            model,
            expected_prefix="rerank:",
            endpoint_name="/v1/rerank",
        )

        if err:
            _rerank_log.warning(err)
            return JSONResponse({"error": err}, status_code=400)

        try:
            payload = await asyncio.to_thread(
                _m_ve_local_llm_worker._submit_rerank_job,
                query,
                docs,
                model,
                DEFAULT_RERANK_BATCH_SIZE,
            )

        except LLMQueueFullError as exc:
            return JSONResponse(
                {
                    "error": {
                        "message": str(exc),
                        "type": "server_busy",
                    }
                },
                status_code=503,
                headers={
                    "Retry-After": "1",
                },
            )

        if payload is None:
            return JSONResponse({"error": "Rerank failed"}, status_code=500)

        scores = payload["scores"]
        score_method = payload["score_method"]

        results = []

        for i, score in enumerate(scores):
            results.append(
                {
                    "index": i,
                    "score": float(score),
                    "document": docs[i],
                }
            )

        results.sort(key=lambda x: x["score"], reverse=True)

        return JSONResponse(
            {
                "model": model,
                "score_method": score_method,
                "results": results,
            }
        )

    except ClientDisconnect:
        _rerank_log.info("Rerank API client disconnected")
        return Response(status_code=499)
    except asyncio.CancelledError:
        _rerank_log.info("Rerank API cancelled during shutdown")
        raise
    except Exception as e:
        _rerank_log.error(f"Rerank API error: {e}")
        return JSONResponse({"error": str(e)}, status_code=500)

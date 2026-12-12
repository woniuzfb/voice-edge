from __future__ import annotations
import ve.core.http_utils as _m_ve_core_http_utils

from typing import (
    Any,
)
from builtins import BaseExceptionGroup
from starlette.requests import ClientDisconnect
from starlette.responses import HTMLResponse, JSONResponse, Response
import asyncio

import ve.gateway.mcp_tools as _m_ve_gateway_mcp_tools
import ve.gemini.robin.state as _m_ve_gemini_robin_state
from ve.core.config import (
    BROWSER_MODEL_ALIASES,
    BROWSER_MODEL_METADATA,
    EMBED_MODEL_ALIASES,
    EXPOSE_AUX_MODELS_IN_MODELS_API,
    FIM_MODEL_ALIASES,
    GEMINI_AISTUDIO_ENDPOINT,
    GEMINI_AISTUDIO_EXPOSED_MODELS,
    GEMINI_APP_ENDPOINT,
    GEMINI_APP_EXPOSED_MODELS,
    GEMINI_MODEL_PREFIX,
    LLM_MODEL_ALIASES,
    OPENROUTER_EXPOSED_MODELS,
    OPENROUTER_MODEL_PREFIX,
    RERANK_MODEL_ALIASES,
    SERVER_SHUTTING_DOWN,
    _http_log,
)
from ve.gemini.aistudio.runtime import AIS_BROWSER_RUNTIME
from ve.gemini.common.flight_recorder import (
    _GEMINI_DEBUG_LATEST_SYMLINK,
    _GEMINI_LATEST_SESSIONS_INDEX,
    _GEMINI_RECENT_AIS_FRAMES,
    _GEMINI_RECENT_DEBUG_EVENTS,
    _GEMINI_RECENT_DEBUG_LOCK,
    _gemini_debug_enabled,
    _gemini_peek_debug_dir,
    _redact_ais_frame_for_api,
    _redact_debug_event_for_api,
)
from ve.gemini.common.models import (
    GeminiModelSpec,
    _gemini_is_model,
)
from ve.gemini.robin.auth import _gemini_has_credentials
from ve.providers.opencode import (
    OpenCodeModelSpec,
    _opencode_exposed_models,
    _opencode_is_model,
    _opencode_parse_api_keys,
    _opencode_resolve_spec,
)
from ve.providers.openrouter import (
    OpenRouterModelSpec,
    _openrouter_is_model,
    _openrouter_parse_api_keys,
)
from ve.providers.web_search import search_web_sync


async def web_search_api(request):
    """
    Local endpoint for Continue WebContextProvider.

    POST /web

    Request:
        {
            "query": "...",
            "n": 5
        }

    Response:
        [
            {
                "name": "...",
                "description": "...",
                "content": "..."
            }
        ]
    """
    try:
        body = await request.json()

        if not isinstance(body, dict):
            return JSONResponse(
                {"error": ("JSON body must be an object")},
                status_code=400,
            )

        query = str(body.get("query") or "").strip()

        if not query:
            return JSONResponse(
                {"error": ("query must not be empty")},
                status_code=400,
            )

        try:
            n = int(body.get("n", 5))
        except (TypeError, ValueError):
            return JSONResponse(
                {"error": ("n must be an integer")},
                status_code=400,
            )

        if n <= 0:
            return JSONResponse(
                {"error": ("n must be greater than 0")},
                status_code=400,
            )

        results = await asyncio.to_thread(
            search_web_sync,
            query,
            n,
        )

        # Continue expects ContextItem[] directly.
        return JSONResponse(results)

    except ClientDisconnect:
        _http_log.info("Web search client disconnected")
        return Response(status_code=499)

    except asyncio.CancelledError:
        _http_log.info("Web search request cancelled")
        raise

    except Exception as exc:
        _http_log.exception("Tavily web search failed")

        return JSONResponse(
            {
                "error": str(exc),
            },
            status_code=500,
        )


async def home(request):
    return HTMLResponse(
        "<html><body><h1>🎤 STT/TTS MCP Server Running</h1>"
        "<p>OpenAI-compatible streaming endpoints:</p>"
        "<ul>"
        "<li><strong>GET /health</strong> — Health check</li>"
        "<li><strong>POST /v1/chat/completions</strong> — Chat (stream=true for SSE)</li>"
        "<li><strong>POST /v1/audio/transcriptions</strong> — Transcription (stream=true for SSE)</li>"
        "<li><strong>POST /v1/audio/speech</strong> — TTS (stream=true for SSE)</li>"
        "</ul></body></html>"
    )


def _validated_browser_model_metadata() -> dict:
    """Return browser model metadata after validating registry consistency."""
    alias_set = set(BROWSER_MODEL_ALIASES)
    metadata_set = set(BROWSER_MODEL_METADATA)
    if alias_set != metadata_set:
        missing = sorted(alias_set - metadata_set)
        extra = sorted(metadata_set - alias_set)
        raise RuntimeError(
            "Browser model registry mismatch: "
            f"missing_metadata={missing} extra_metadata={extra}"
        )
    return BROWSER_MODEL_METADATA


async def models_list(request):
    data = []

    # LLM / chat / completion models

    for model_id, metadata in _validated_browser_model_metadata().items():
        data.append(
            {
                "id": model_id,
                "object": "model",
                "created": 0,
                **metadata,
            }
        )

    if _openrouter_parse_api_keys():
        for upstream_id in OPENROUTER_EXPOSED_MODELS:
            data.append(
                OpenRouterModelSpec.from_public_id(
                    f"{OPENROUTER_MODEL_PREFIX}{upstream_id}"
                ).as_openai_model()
            )

    if _opencode_parse_api_keys():
        for public_id in _opencode_exposed_models():
            data.append(OpenCodeModelSpec.from_public_id(public_id).as_openai_model())

    if _gemini_has_credentials():
        for slug in GEMINI_APP_EXPOSED_MODELS:
            data.append(
                GeminiModelSpec.from_public_id(
                    f"{GEMINI_MODEL_PREFIX}{GEMINI_APP_ENDPOINT}/{slug}"
                ).as_openai_model()
            )
    for slug in GEMINI_AISTUDIO_EXPOSED_MODELS:
        data.append(
            GeminiModelSpec.from_public_id(
                f"{GEMINI_MODEL_PREFIX}{GEMINI_AISTUDIO_ENDPOINT}/{slug}"
            ).as_openai_model()
        )

    for alias, model_id in LLM_MODEL_ALIASES.items():
        data.append(
            {
                "id": alias,
                "object": "model",
                "created": 0,
                "owned_by": "local",
                "root": model_id,
                "capabilities": ["chat", "completions"],
            }
        )

    for alias, model_id in FIM_MODEL_ALIASES.items():
        data.append(
            {
                "id": alias,
                "object": "model",
                "created": 0,
                "owned_by": "local",
                "root": model_id,
                "capabilities": ["fim", "completions"],
            }
        )

    if EXPOSE_AUX_MODELS_IN_MODELS_API:
        # Embedding models
        for alias, model_id in EMBED_MODEL_ALIASES.items():
            if alias in LLM_MODEL_ALIASES:
                continue

            data.append(
                {
                    "id": alias,
                    "object": "model",
                    "owned_by": "local",
                    "root": model_id,
                    "capabilities": ["embeddings"],
                }
            )

        # Rerank models
        for alias, model_id in RERANK_MODEL_ALIASES.items():
            if alias in LLM_MODEL_ALIASES or alias in EMBED_MODEL_ALIASES:
                continue

            data.append(
                {
                    "id": alias,
                    "object": "model",
                    "owned_by": "local",
                    "root": model_id,
                    "capabilities": ["rerank"],
                }
            )

    return JSONResponse(
        {
            "object": "list",
            "data": data,
        }
    )


async def models_retrieve(request):
    model_id = request.path_params.get("model_id", "")

    if _openrouter_is_model(model_id):
        if not _openrouter_parse_api_keys():
            return JSONResponse(
                {"error": "OpenRouter is not configured"}, status_code=503
            )
        return JSONResponse(
            OpenRouterModelSpec.from_public_id(model_id).as_openai_model()
        )

    if _opencode_is_model(model_id):
        if not _opencode_parse_api_keys():
            return JSONResponse(
                {"error": "OpenCode is not configured"}, status_code=503
            )
        spec, model_error = _opencode_resolve_spec(model_id)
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
        return JSONResponse(spec.as_openai_model())

    if _gemini_is_model(model_id):
        spec = GeminiModelSpec.from_public_id(model_id)
        if spec.endpoint == GEMINI_APP_ENDPOINT and not _gemini_has_credentials():
            return JSONResponse({"error": "Gemini is not configured"}, status_code=503)
        return JSONResponse(spec.as_openai_model())

    if model_id in BROWSER_MODEL_ALIASES:
        return JSONResponse(
            {
                "id": model_id,
                "object": "model",
                **_validated_browser_model_metadata()[model_id],
            }
        )

    if model_id in LLM_MODEL_ALIASES:
        return JSONResponse(
            {
                "id": model_id,
                "object": "model",
                "owned_by": "local",
                "root": LLM_MODEL_ALIASES[model_id],
                "capabilities": ["chat", "completions"],
            }
        )

    if model_id in FIM_MODEL_ALIASES:
        return JSONResponse(
            {
                "id": model_id,
                "object": "model",
                "owned_by": "local",
                "root": FIM_MODEL_ALIASES[model_id],
                "capabilities": [
                    "fim",
                    "completions",
                ],
            }
        )

    if model_id in EMBED_MODEL_ALIASES:
        return JSONResponse(
            {
                "id": model_id,
                "object": "model",
                "owned_by": "local",
                "root": EMBED_MODEL_ALIASES[model_id],
                "capabilities": ["embeddings"],
            }
        )

    if model_id in RERANK_MODEL_ALIASES:
        return JSONResponse(
            {
                "id": model_id,
                "object": "model",
                "owned_by": "local",
                "root": RERANK_MODEL_ALIASES[model_id],
                "capabilities": ["rerank"],
            }
        )

    return JSONResponse(
        {"error": f"Model not found: {model_id}"},
        status_code=404,
    )


def _build_mcp_asgi_app():
    """
    Build FastMCP ASGI app for Streamable HTTP.

    FastMCP version compatibility:
    - Newer FastMCP: mcp.http_app(path="/mcp")
    - Older FastMCP: mcp.streamable_http_app(...)
    """
    http_app_factory = getattr(_m_ve_gateway_mcp_tools.mcp, "http_app", None)
    if callable(http_app_factory):
        _http_log.info("Building MCP ASGI app via mcp.http_app(path='/mcp')")
        return http_app_factory(path="/mcp")

    streamable_http_app_factory = getattr(
        _m_ve_gateway_mcp_tools.mcp, "streamable_http_app", None
    )
    if callable(streamable_http_app_factory):
        _http_log.info("Building MCP ASGI app via mcp.streamable_http_app()")

        try:
            return streamable_http_app_factory(path="/mcp")
        except TypeError:
            return streamable_http_app_factory()

    raise RuntimeError(
        "This FastMCP version does not expose http_app() or streamable_http_app(). "
        "Upgrade FastMCP/MCP SDK or keep using mcp.run()."
    )


class ShutdownSafeASGI:
    """Bound long-lived HTTP/SSE shutdown so Uvicorn cannot wait forever."""

    CANCEL_TIMEOUT = 1.5

    def __init__(self, app, name: str = "ASGI"):
        self.app = app
        self.name = name

    async def _settle(self, task: asyncio.Task, label: str) -> None:
        """Cancel one request task and wait only for a bounded interval."""
        if task.done():
            try:
                task.result()
            except asyncio.CancelledError:
                pass
            except BaseExceptionGroup:
                if not SERVER_SHUTTING_DOWN.is_set():
                    raise
            except BaseException:
                if not SERVER_SHUTTING_DOWN.is_set():
                    raise
            return

        task.cancel("Server is shutting down")
        done, pending = await asyncio.wait({task}, timeout=self.CANCEL_TIMEOUT)
        if pending:
            _http_log.warning(
                "%s %s task did not stop within %.1fs; detaching from request shutdown",
                self.name,
                label,
                self.CANCEL_TIMEOUT,
            )
            return
        try:
            task.result()
        except asyncio.CancelledError:
            pass
        except BaseExceptionGroup:
            if not SERVER_SHUTTING_DOWN.is_set():
                raise
        except BaseException:
            if not SERVER_SHUTTING_DOWN.is_set():
                raise

    async def __call__(self, scope, receive, send):

        if scope.get("type") != "http":
            await self.app(scope, receive, send)
            return

        response_started = False
        response_completed = False
        send_lock = asyncio.Lock()

        async def tracking_send(message):
            nonlocal response_started, response_completed
            async with send_lock:
                if response_completed:
                    return
                msg_type = message.get("type")
                if msg_type == "http.response.start":
                    response_started = True
                elif msg_type == "http.response.body" and not message.get(
                    "more_body", False
                ):
                    response_completed = True
                await send(message)

        app_task = asyncio.create_task(
            self.app(scope, receive, tracking_send),
            name=f"{self.name}-app",
        )
        shutdown_task = asyncio.create_task(
            _m_ve_core_http_utils._wait_for_server_shutdown(),
            name=f"{self.name}-shutdown-waiter",
        )

        try:
            done, _pending = await asyncio.wait(
                {app_task, shutdown_task},
                return_when=asyncio.FIRST_COMPLETED,
            )
            if app_task in done:
                return await app_task

            _http_log.info(
                "%s HTTP/SSE request ending due to server shutdown",
                self.name,
            )

            # Finish the client-facing ASGI response before cancelling the
            # wrapped FastMCP task. Transport errors are expected at shutdown.
            try:
                async with send_lock:
                    if not response_started:
                        await send(
                            {
                                "type": "http.response.start",
                                "status": 503,
                                "headers": [
                                    (b"content-type", b"text/plain; charset=utf-8"),
                                    (b"cache-control", b"no-store"),
                                    (b"connection", b"close"),
                                ],
                            }
                        )
                        response_started = True
                    if not response_completed:
                        await send(
                            {
                                "type": "http.response.body",
                                "body": b"",
                                "more_body": False,
                            }
                        )
                        response_completed = True
            except BaseException:
                pass

            await self._settle(app_task, "wrapped application")
            return
        except asyncio.CancelledError:
            if not SERVER_SHUTTING_DOWN.is_set():
                raise
            _http_log.info("%s wrapper cancelled during shutdown", self.name)
        finally:
            # Never use an unbounded gather here: a non-cooperative FastMCP
            # session must not hold the Uvicorn server thread open.
            await self._settle(shutdown_task, "shutdown waiter")
            if not app_task.done():
                await self._settle(app_task, "wrapped application")


async def gemini_internal_debug_recent_api(request: Any) -> JSONResponse:
    """Return recent Gemini Robin + AI Studio flight-recorder events and extension bridge status without side effects."""
    client_addr = getattr(request, "client", None)
    client_host = str(getattr(client_addr, "host", "") or "").strip()
    if client_host not in (
        "127.0.0.1",
        "::1",
        "localhost",
        "testclient",
    ):
        return JSONResponse(
            {"error": "Forbidden: loopback access only"}, status_code=403
        )
    req_headers = getattr(request, "headers", None) or {}
    origin_hdr = ""
    sec_fetch_site = ""
    host_hdr = ""
    if hasattr(req_headers, "get"):
        origin_hdr = str(
            req_headers.get("origin") or req_headers.get("Origin") or ""
        ).strip()
        sec_fetch_site = (
            str(
                req_headers.get("sec-fetch-site")
                or req_headers.get("Sec-Fetch-Site")
                or ""
            )
            .strip()
            .lower()
        )
        host_hdr = (
            str(req_headers.get("host") or req_headers.get("Host") or "")
            .strip()
            .lower()
        )
    host_only = (
        host_hdr.split("]", 1)[0] + "]"
        if host_hdr.startswith("[") and "]" in host_hdr
        else host_hdr.rsplit(":", 1)[0]
        if host_hdr.count(":") == 1
        else host_hdr
    )
    if not host_only or host_only not in (
        "127.0.0.1",
        "localhost",
        "::1",
        "[::1]",
        "testserver",
        "testclient",
    ):
        return JSONResponse(
            {"error": "Forbidden: missing or invalid Host header"},
            status_code=403,
        )
    if origin_hdr or sec_fetch_site in ("cross-site", "same-site"):
        return JSONResponse(
            {"error": "Forbidden: cross-origin browser access denied"},
            status_code=403,
        )
    qp = getattr(request, "query_params", {}) or {}
    sid_filter = str(qp.get("session_id") or "").strip()
    ev_filter = str(qp.get("event") or "").strip()
    include_sensitive = str(qp.get("include_sensitive") or "").strip().lower() in (
        "1",
        "true",
        "yes",
    )
    try:
        limit = max(1, min(250, int(qp.get("limit") or 50)))
    except (TypeError, ValueError):
        limit = 50
    debug_enabled = _gemini_debug_enabled()
    if debug_enabled:
        with _GEMINI_RECENT_DEBUG_LOCK:
            evs = list(_GEMINI_RECENT_DEBUG_EVENTS)
            ais_frames = list(_GEMINI_RECENT_AIS_FRAMES)
            latest_sessions = dict(_GEMINI_LATEST_SESSIONS_INDEX)
    else:
        evs = []
        ais_frames = []
        latest_sessions = {}
    if sid_filter:
        evs = [e for e in evs if sid_filter in str(e.get("session_id") or "")]
    if ev_filter:
        evs = [e for e in evs if ev_filter == str(e.get("event") or "")]
    evs_out = [
        _redact_debug_event_for_api(e, include_sensitive=include_sensitive)
        for e in evs[-limit:]
    ]
    ais_frames_out = [
        _redact_ais_frame_for_api(f, include_sensitive=include_sensitive)
        for f in ais_frames[-limit:]
    ]
    with _m_ve_gemini_robin_state._ROBIN_PARKED_STREAMS_LOCK:
        parked_count = len(
            {
                id(v)
                for v in _m_ve_gemini_robin_state._ROBIN_PARKED_STREAMS.values()
                if v is not None
            }
        )
    dbg_dir = _gemini_peek_debug_dir()
    return JSONResponse(
        {
            "debug_enabled": debug_enabled,
            "debug_dir": str(dbg_dir) if dbg_dir else "",
            "debug_latest_symlink": str(_GEMINI_DEBUG_LATEST_SYMLINK),
            "robin_parked_runs_count": parked_count,
            "aistudio_bridge": AIS_BROWSER_RUNTIME.status_summary(),
            "latest_sessions": latest_sessions,
            "recent_events": evs_out,
            "recent_ais_bridge_frames": ais_frames_out,
        }
    )

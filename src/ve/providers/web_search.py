from __future__ import annotations

from tavily import TavilyClient
import json
import threading

from ve.core.config import (
    TAVILY_API_KEY,
    TAVILY_SEARCH_DEPTH,
    TAVILY_TOPIC,
    _app_log,
)
from ve.core.diagnostics import log_memory_state

_tavily_client = None

_TAVILY_CLIENT_LOCK = threading.Lock()

TAVILY_MAX_RESULTS = 3

TAVILY_MAX_CHARS_PER_RESULT = 1_500

TAVILY_MAX_TOTAL_CHARS = 5_000


def search_web_sync(
    query: str,
    n: int,
) -> list:
    """
    Search the web through Tavily and return bounded
    Continue ContextItem objects.

    Limits:
    - maximum result count;
    - maximum characters per result;
    - maximum characters across all result content.
    """
    query = str(query or "").strip()

    if not query:
        raise ValueError("Web search query must not be empty")

    try:
        n = int(n)

    except (TypeError, ValueError) as exc:
        raise ValueError("Web search result count must be an integer") from exc

    if n <= 0:
        raise ValueError("Web search result count must be greater than 0")

    n = min(
        n,
        TAVILY_MAX_RESULTS,
    )

    client = _get_tavily_client()

    _app_log.info(
        "[WEB SEARCH] Tavily request: query=%r max_results=%d",
        query,
        n,
    )

    search_kwargs = {
        "query": query,
        "search_depth": TAVILY_SEARCH_DEPTH,
        "topic": TAVILY_TOPIC,
        "max_results": n,
        "include_answer": False,
        "include_raw_content": False,
        "include_images": False,
        "timeout": 30,
    }

    # Advanced search may return multiple snippets for each source.
    # Keep it small to reduce tool-result and LLM context size.
    if TAVILY_SEARCH_DEPTH == "advanced":
        search_kwargs["chunks_per_source"] = 1

    log_memory_state("before Tavily")

    response = client.search(**search_kwargs)

    log_memory_state("after Tavily HTTP response")

    if not isinstance(response, dict):
        raise RuntimeError(
            f"Tavily returned an unexpected response type: {type(response).__name__}"
        )

    raw_results = response.get(
        "results",
        [],
    )

    if not isinstance(raw_results, list):
        raise RuntimeError("Tavily response.results is not an array")

    context_items = []
    total_content_chars = 0

    for index, item in enumerate(raw_results[:n]):
        if not isinstance(item, dict):
            continue

        title = str(item.get("title") or f"Search result {index + 1}").strip()

        url = str(item.get("url") or "").strip()

        # Do not fall back to raw_content. It is intentionally
        # disabled because complete page text can be very large.
        content = str(item.get("content") or "").strip()

        if not content:
            continue

        remaining_chars = TAVILY_MAX_TOTAL_CHARS - total_content_chars

        if remaining_chars <= 0:
            break

        allowed_chars = min(
            TAVILY_MAX_CHARS_PER_RESULT,
            remaining_chars,
        )

        if len(content) > allowed_chars:
            content = content[:allowed_chars].rstrip()

            truncation_marker = "\n[Search result truncated]"

            marker_space = TAVILY_MAX_TOTAL_CHARS - total_content_chars - len(content)

            if marker_space > 0:
                content += truncation_marker[:marker_space]

        if not content:
            continue

        total_content_chars += len(content)

        context_items.append(
            {
                "name": title[:300],
                "description": url[:2_000],
                "content": content,
            }
        )

    serialized_json = json.dumps(
        context_items,
        ensure_ascii=False,
    )

    serialized_chars = len(serialized_json)

    serialized_bytes = len(serialized_json.encode("utf-8"))

    _app_log.info(
        "[WEB SEARCH] Tavily completed: "
        "query=%r results=%d "
        "content_chars=%d "
        "json_chars=%d "
        "json_bytes=%d "
        "result_limit=%d "
        "total_char_limit=%d",
        query,
        len(context_items),
        total_content_chars,
        serialized_chars,
        serialized_bytes,
        TAVILY_MAX_RESULTS,
        TAVILY_MAX_TOTAL_CHARS,
    )

    # Remove references to the larger Tavily response before returning.
    del raw_results
    del response

    return context_items


def _get_tavily_client() -> TavilyClient:
    global _tavily_client

    if _tavily_client is not None:
        return _tavily_client

    if not TAVILY_API_KEY:
        raise RuntimeError("TAVILY_API_KEY is not configured")

    with _TAVILY_CLIENT_LOCK:
        if _tavily_client is None:
            _tavily_client = TavilyClient(api_key=TAVILY_API_KEY)

    return _tavily_client

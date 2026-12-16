from __future__ import annotations

from typing import (
    Any,
    AsyncGenerator,
    Optional,
    cast,
)
import asyncio
import json
import os
import queue

from ve.testing.registry import selftest
from ve.core.paths import _ve_patch_global
import ve.browser.doubao.client as _m_ve_browser_doubao_client
import ve.browser.doubao.engine as _m_ve_browser_doubao_engine
from ve.browser.doubao.client import (
    DoubaoClient,
    DoubaoRuntime,
    DoubaoSSEEvent,
    DoubaoSSEParser,
    DoubaoSessionMeta,
    DoubaoStreamResult,
    _merge_doubao_text,
)
from ve.browser.doubao.engine import DoubaoStaleConversationError
from ve.browser.doubao.db import (
    DOUBAO_DEFAULT_BOT_ID,
    DOUBAO_STREAM_MAX_RETRIES,
    DoubaoConversationStore,
)
from ve.browser.doubao.engine import DoubaoBrowserEngine
from ve.browser.router import _sanitize_browser_chat_request


@selftest(domain="browser.doubao", inline=True)
def test_doubao_session_reuse_preserves_cursor_and_account():
    store = DoubaoConversationStore()
    session = store.create_session("bot")
    session.account_sessionid = "account-a"
    store.update_from_sse(
        session.session_id,
        conversation_id="conv-1",
        section_id="sec-1",
        message_index=5,
    )
    reused = store.get_or_create_session("bot", "conv-1")
    assert reused is session
    assert reused.section_id == "sec-1" and reused.last_message_index == 5
    assert reused.account_sessionid == "account-a"
    assert "local_conversation_id" not in store.build_client_meta(reused.session_id)


@selftest(domain="browser.doubao", inline=True)
def test_doubao_new_payload_matches_web_shape():
    store = DoubaoConversationStore()
    session = store.create_session("bot")
    payload = store.build_full_payload(session.session_id, "hello")
    assert payload["client_meta"]["conversation_id"] == ""
    assert payload["client_meta"]["local_conversation_id"].startswith("local_")
    assert (
        payload["option"]["conversation_init_option"]["need_ack_conversation"] is True
    )
    assert payload["ext"]["sub_conv_firstmet_type"] == "1"


@selftest(domain="browser.doubao", inline=True)
def test_doubao_text_merge_accepts_mixed_event_sources():
    text = ""
    for fragment in (
        "我",
        "是",
        "豆包，由字节跳动",
        "基于 Seed 大模型基座",
        "独立研发的AI助手。",
    ):
        text, _delta = _merge_doubao_text(text, fragment, mode="delta")
    assert text == "我是豆包，由字节跳动基于 Seed 大模型基座独立研发的AI助手。"


@selftest(domain="browser.doubao", inline=True)
def test_doubao_text_merge_preserves_repeated_boundary_characters():
    text, delta = _merge_doubao_text("现在是北京时间2", "2:54。", mode="delta")
    assert text == "现在是北京时间22:54。"
    assert delta == "2:54。"
    snapshot, delta = _merge_doubao_text("现在是", "现在是北京时间", mode="snapshot")
    assert snapshot == "现在是北京时间"
    assert delta == "北京时间"


@selftest(domain="browser.doubao", inline=True)
def test_doubao_cursor_updates_are_monotonic():
    store = DoubaoConversationStore()
    session = store.create_session("bot")
    store.update_from_sse(session.session_id, message_index=7)
    store.update_from_sse(session.session_id, message_index=6)
    assert session.last_message_index == 7


@selftest(domain="browser.doubao", inline=True)
def test_doubao_tool_fields_are_ignored_for_plain_chat():
    body = {
        "model": "LLM:doubao",
        "tools": [{"type": "function", "function": {"name": "search"}}],
        "tool_choice": "auto",
        "parallel_tool_calls": True,
        "conversation_id": "conv-1",
    }
    messages = [
        {"role": "system", "content": "Be concise"},
        {"role": "assistant", "content": "", "tool_calls": [{"id": "x"}]},
        {"role": "tool", "tool_call_id": "x", "content": "tool output"},
        {"role": "user", "content": "hello"},
    ]
    clean_body, clean_messages = _sanitize_browser_chat_request(body, messages)
    assert "tools" not in clean_body
    assert "tool_choice" not in clean_body
    assert "parallel_tool_calls" not in clean_body
    assert clean_body["conversation_id"] == "conv-1"
    assert all(message.get("role") != "tool" for message in clean_messages)
    assert all("tool_calls" not in message for message in clean_messages)
    assert clean_messages[-1] == {"role": "user", "content": "hello"}


@selftest(domain="browser.doubao", inline=True)
def test_doubao_sse_event_is_constructible_and_parser_emits_events():
    event = DoubaoSSEEvent(
        event_type="SSE_HEARTBEAT",
        id="0",
        data={},
    )
    assert event.event_type == "SSE_HEARTBEAT"
    assert event.id == "0"
    assert event.data == {}
    parser = DoubaoSSEParser()
    parsed = parser._split_sse_events("id: 0\nevent: SSE_HEARTBEAT\ndata: {}\n\n")
    assert len(parsed) == 1
    assert parsed[0].event_type == "SSE_HEARTBEAT"
    assert parsed[0].id == "0"
    assert parsed[0].data == {}


@selftest(domain="browser.doubao", inline=True)
def test_doubao_result_models_and_new_cursor_match_web_shape():
    event = DoubaoSSEEvent(event_type="SSE_ACK", id="1", data={})
    meta = DoubaoSessionMeta(conversation_id="conv")
    result = DoubaoStreamResult(error="boom", session_meta=meta)
    assert event.event_type == "SSE_ACK"
    assert result.error == "boom"
    assert result.session_meta.conversation_id == "conv"
    store = DoubaoConversationStore()
    session = store.create_session("bot")
    client_meta = store.build_client_meta(session.session_id)
    assert client_meta["local_conversation_id"].startswith("local_")
    assert client_meta["conversation_id"] == ""
    assert client_meta["last_message_index"] is None


@selftest(domain="browser.doubao", inline=True)
def test_doubao_completion_request_shape_exposes_only_query_names():
    shape = DoubaoBrowserEngine._completion_request_shape(
        "https://www.doubao.com/chat/completion?fp=secret&a_bogus=signed&aid=497858"
    )
    assert shape is not None
    assert shape["has_a_bogus"] is True
    assert shape["device_context"] is False
    assert shape["query_keys"] == ["a_bogus", "aid", "fp"]
    assert "secret" not in json.dumps(shape)
    assert "signed" not in json.dumps(shape)


@selftest(domain="browser.doubao", inline=True)
def test_doubao_passport_security_cookies_are_supported():
    orig_live_snap = _m_ve_browser_doubao_engine._doubao_live_cookie_snapshot
    orig_header_loader = _m_ve_browser_doubao_engine._load_doubao_cookie_header
    env_keys = (
        "DOUBAO_PASSPORT_CSRF_TOKEN",
        "DOUBAO_PASSPORT_CSRF_TOKEN_DEFAULT",
        "DOUBAO_PASSPORT_MFA_TOKEN",
    )
    saved_env = {k: os.environ.get(k) for k in env_keys}
    added_cookies: list[dict[str, object]] = []

    class _FakeContext:
        async def add_cookies(self, cookies: list[dict[str, object]]) -> None:
            added_cookies.extend(cookies)

    def _no_live_cookies() -> list[dict[str, object]]:
        return []

    def _no_header_cookies() -> dict[str, str]:
        return {}

    try:
        os.environ["DOUBAO_PASSPORT_CSRF_TOKEN"] = "csrf-tok-val"
        os.environ["DOUBAO_PASSPORT_CSRF_TOKEN_DEFAULT"] = "csrf-def-val"
        os.environ["DOUBAO_PASSPORT_MFA_TOKEN"] = "mfa-tok-val"
        _ve_patch_global("_doubao_live_cookie_snapshot", _no_live_cookies)
        _ve_patch_global("_load_doubao_cookie_header", _no_header_cookies)
        engine = DoubaoBrowserEngine()
        asyncio.run(engine.inject_session(_FakeContext(), "selftest-sid"))
    finally:
        _ve_patch_global("_doubao_live_cookie_snapshot", orig_live_snap)
        _ve_patch_global("_load_doubao_cookie_header", orig_header_loader)
        for k, prev in saved_env.items():
            if prev is None:
                os.environ.pop(k, None)
            else:
                os.environ[k] = prev

    by_name = {
        str(c.get("name") or ""): str(c.get("value") or "") for c in added_cookies
    }
    assert by_name.get("passport_csrf_token") == "csrf-tok-val"
    assert by_name.get("passport_csrf_token_default") == "csrf-def-val"
    assert by_name.get("passport_mfa_token") == "mfa-tok-val"


@selftest(domain="browser.doubao", inline=True)
def test_doubao_stream_does_not_retry_after_commit():
    async def scenario():
        client = object.__new__(DoubaoClient)
        calls = 0

        def chat_stream(
            text: str,
            bot_id: str = "",
            conversation_id: str = "",
            exclude_accounts: Optional[set] = None,
        ) -> AsyncGenerator[dict, None]:
            del text, bot_id, conversation_id, exclude_accounts
            nonlocal calls
            calls += 1

            async def events():
                yield {"type": "delta", "content": "partial"}
                yield {
                    "type": "error",
                    "message": "connection lost",
                    "retryable": True,
                }

            return events()

        cast(Any, client).chat_stream = chat_stream
        events = [
            event
            async for event in client.stream_with_retry(
                text="hello",
                max_retries=3,
            )
        ]
        assert calls == 1
        assert events[0] == {"type": "delta", "content": "partial"}
        assert events[-1]["type"] == "error"

    asyncio.run(scenario())


@selftest(domain="browser.doubao", inline=True)
def test_doubao_stream_respects_explicit_non_retryable_error():
    async def scenario():
        client = object.__new__(DoubaoClient)
        calls = 0

        def chat_stream(
            text: str,
            bot_id: str = "",
            conversation_id: str = "",
            exclude_accounts: Optional[set] = None,
        ) -> AsyncGenerator[dict, None]:
            del text, bot_id, conversation_id, exclude_accounts
            nonlocal calls
            calls += 1

            async def events():
                yield {
                    "type": "error",
                    "message": "verification required",
                    "retryable": False,
                }

            return events()

        cast(Any, client).chat_stream = chat_stream
        events = [
            event
            async for event in client.stream_with_retry(
                text="hello",
                max_retries=3,
            )
        ]
        assert calls == 1
        assert events == [
            {
                "type": "error",
                "message": "verification required",
                "retryable": False,
            }
        ]

    asyncio.run(scenario())


@selftest(domain="browser.doubao", inline=True)
def test_doubao_stream_retry_is_bounded():
    async def scenario():
        client = object.__new__(DoubaoClient)
        calls = 0

        def chat_stream(
            text: str,
            bot_id: str = "",
            conversation_id: str = "",
            exclude_accounts: Optional[set] = None,
        ) -> AsyncGenerator[dict, None]:
            del text, bot_id, conversation_id, exclude_accounts
            nonlocal calls
            calls += 1

            async def events():
                yield {
                    "type": "error",
                    "message": "temporary failure",
                    "retryable": True,
                }

            return events()

        cast(Any, client).chat_stream = chat_stream
        original_sleep = asyncio.sleep

        async def no_delay(seconds: float):
            del seconds

        asyncio.sleep = no_delay
        try:
            events = [
                event
                async for event in client.stream_with_retry(
                    text="hello",
                    max_retries=3,
                )
            ]
        finally:
            asyncio.sleep = original_sleep

        assert calls == 3
        assert len(events) == 1
        assert events[0]["type"] == "error"
        assert events[0]["retryable"] is True

    asyncio.run(scenario())


@selftest(domain="browser.doubao", inline=True)
def test_doubao_runtime_forwards_retrying_stream_events():
    async def scenario():
        runtime = DoubaoRuntime()
        calls = []

        async def initialized():
            return None

        class FakeClient:
            async def stream_with_retry(
                self,
                text: str,
                bot_id: str = "",
                conversation_id: str = "",
                max_retries: Optional[int] = None,
            ) -> AsyncGenerator[dict, None]:
                calls.append(
                    {
                        "text": text,
                        "bot_id": bot_id,
                        "conversation_id": conversation_id,
                        "max_retries": max_retries,
                    }
                )
                yield {"type": "delta", "content": "hello"}
                yield {"type": "done"}

        cast(Any, runtime)._initialize = initialized
        runtime._client = cast(DoubaoClient, FakeClient())
        output_queue = queue.Queue()
        await runtime._chat_stream("question", "conversation-1", output_queue)

        output = []
        while not output_queue.empty():
            output.append(output_queue.get_nowait())

        assert calls == [
            {
                "text": "question",
                "bot_id": DOUBAO_DEFAULT_BOT_ID,
                "conversation_id": "conversation-1",
                "max_retries": DOUBAO_STREAM_MAX_RETRIES,
            }
        ]
        assert output == [
            {"type": "delta", "content": "hello"},
            {"type": "done"},
        ]

    asyncio.run(scenario())


@selftest(domain="browser.doubao", inline=True)
def test_doubao_runtime_emits_bridge_done_without_terminal_event():
    async def scenario():
        runtime = DoubaoRuntime()

        async def initialized():
            return None

        class FakeClient:
            async def stream_with_retry(
                self,
                text: str,
                bot_id: str = "",
                conversation_id: str = "",
                max_retries: Optional[int] = None,
            ) -> AsyncGenerator[dict, None]:
                del text, bot_id, conversation_id, max_retries
                yield {"type": "delta", "content": "partial"}

        cast(Any, runtime)._initialize = initialized
        runtime._client = cast(DoubaoClient, FakeClient())
        output_queue = queue.Queue()
        await runtime._chat_stream("question", "", output_queue)

        output = []
        while not output_queue.empty():
            output.append(output_queue.get_nowait())

        assert output == [
            {"type": "delta", "content": "partial"},
            {"type": "bridge_done"},
        ]

    asyncio.run(scenario())


@selftest(domain="browser.doubao", inline=True)
def test_doubao_runtime_exception_emits_only_error_terminal():
    async def scenario():
        runtime = DoubaoRuntime()

        async def initialized():
            return None

        class FakeClient:
            async def stream_with_retry(
                self,
                text: str,
                bot_id: str = "",
                conversation_id: str = "",
                max_retries: Optional[int] = None,
            ) -> AsyncGenerator[dict, None]:
                del bot_id, conversation_id, max_retries
                if text == "question":
                    raise RuntimeError("upstream exploded")
                yield {"type": "done"}

        cast(Any, runtime)._initialize = initialized
        runtime._client = cast(DoubaoClient, FakeClient())
        output_queue = queue.Queue()
        await runtime._chat_stream("question", "", output_queue)

        output = []
        while not output_queue.empty():
            output.append(output_queue.get_nowait())

        assert len(output) == 1
        assert output[0]["type"] == "error"
        assert output[0]["source"] == "runtime"
        assert "upstream exploded" in output[0]["message"]

    asyncio.run(scenario())


@selftest(domain="browser.doubao", inline=True)
def test_doubao_retry_closes_previous_stream_before_retry():
    async def scenario():
        client = object.__new__(DoubaoClient)
        calls = 0
        closed = []

        def chat_stream(
            text: str,
            bot_id: str = "",
            conversation_id: str = "",
            exclude_accounts: Optional[set] = None,
        ) -> AsyncGenerator[dict, None]:
            del text, bot_id, conversation_id, exclude_accounts
            nonlocal calls
            calls += 1
            call_number = calls

            async def events():
                try:
                    if call_number == 1:
                        yield {
                            "type": "error",
                            "message": "temporary failure",
                            "retryable": True,
                        }
                    else:
                        yield {"type": "done"}
                finally:
                    closed.append(call_number)

            return events()

        cast(Any, client).chat_stream = chat_stream
        original_sleep = asyncio.sleep

        async def no_delay(seconds: float):
            del seconds

        asyncio.sleep = no_delay
        try:
            events = [
                event
                async for event in client.stream_with_retry(
                    text="hello",
                    max_retries=2,
                )
            ]
        finally:
            asyncio.sleep = original_sleep

        assert calls == 2
        assert closed == [1, 2]
        assert events == [{"type": "done"}]

    asyncio.run(scenario())


@selftest(domain="browser.doubao", inline=True)
def test_doubao_committed_stream_end_returns_partial_error():
    async def scenario():
        client = object.__new__(DoubaoClient)

        def chat_stream(
            text: str,
            bot_id: str = "",
            conversation_id: str = "",
            exclude_accounts: Optional[set] = None,
        ) -> AsyncGenerator[dict, None]:
            del text, bot_id, conversation_id, exclude_accounts

            async def events():
                yield {"type": "conversation", "conversation_id": "conv-1"}
                yield {"type": "delta", "content": "partial"}

            return events()

        cast(Any, client).chat_stream = chat_stream
        events = [
            event
            async for event in client.stream_with_retry(
                text="hello",
                max_retries=3,
            )
        ]

        assert events[:2] == [
            {"type": "conversation", "conversation_id": "conv-1"},
            {"type": "delta", "content": "partial"},
        ]
        assert events[-1] == {
            "type": "error",
            "message": "Doubao stream ended after the request was committed",
            "error_type": "doubao_partial_stream_end",
            "retryable": False,
        }

    asyncio.run(scenario())


@selftest(domain="browser.doubao", inline=True)
def test_doubao_terminal_queue_replaces_oldest_when_full():
    output_queue = queue.Queue(maxsize=1)
    output_queue.put_nowait({"type": "delta", "content": "stale"})

    DoubaoRuntime._put_terminal_nowait(
        output_queue,
        {"type": "error", "message": "terminal"},
    )

    assert output_queue.qsize() == 1
    assert output_queue.get_nowait() == {
        "type": "error",
        "message": "terminal",
    }


@selftest(domain="browser.doubao", inline=True)
def test_doubao_stale_conversation_is_classified_and_recoverable():
    # Behavior test (drives the real exception + real classifier), not a
    # reimplementation of the gate logic.
    stale = DoubaoStaleConversationError("conv-123", "/chat", "/chat/conv-123")
    assert stale.conversation_id == "conv-123"
    assert stale.actual_path == "/chat"
    # The real classifier must mark the stale signal non-retryable with a
    # distinct type, so the HTTP layer performs recovery instead of blind retry.
    assert DoubaoClient._classify_stream_exception(stale) == (
        "doubao_stale_conversation",
        False,
    )
    # Landing on a *different* specific conversation is a real navigation bug,
    # never a stale signal, and must stay a plain non-retryable internal error.
    bug = RuntimeError(
        "Doubao page/payload conversation mismatch: "
        "path='/chat/other' expected='/chat/conv-123'"
    )
    assert DoubaoClient._classify_stream_exception(bug) == (
        "doubao_internal_error",
        False,
    )


@selftest(domain="browser.doubao", inline=True)
def test_doubao_engine_stale_error_survives_to_recovery_flag():
    # End-to-end guard for the exact bug that a broad ``except Exception`` in the
    # engine used to flatten DoubaoStaleConversationError into a status=0 error
    # dict (then a type-erased DoubaoHTTPError), so chat_stream never tagged the
    # recovery flag. This drives the REAL chat_stream + _stream_sse + except
    # logic; only the engine/account_pool/session_store are stubbed.
    async def scenario():
        class FakeSession:
            def __init__(self):
                self.session_id = "s1"
                self.account_sessionid = ""
                self.conversation_id = ""
                self.last_message_index = 0

        class FakeAccount:
            sessionid = "acc1"

        session = FakeSession()
        acc = FakeAccount()

        class FakeSessionStore:
            def get_or_create_session(self, bot_id, conversation_id):
                return session

            def get_session(self, session_id):
                return session

            def build_full_payload(self, session_id, text):
                return {"client_meta": {"last_message_index": 0}}

        class FakeAccountPool:
            def __init__(self):
                self.released = 0

            async def acquire_wait(self, wait_seconds=0, exclude=None):
                return acc

            async def pace_request(self, account):
                return None

            def release(self, account):
                self.released += 1

        class FakeEngine:
            async def fetch_chat_stream(
                self, sessionid, request_body, conversation_id=""
            ):
                # The navigation guard raises this typed error deep in the
                # engine. It must reach chat_stream with its type intact.
                raise DoubaoStaleConversationError("s1", "/chat", "/chat/s1")
                yield {}  # pragma: no cover - makes this an async generator

        client = object.__new__(DoubaoClient)
        pool = FakeAccountPool()
        cast(Any, client).engine = FakeEngine()
        cast(Any, client).account_pool = pool
        cast(Any, client).session_store = FakeSessionStore()

        events = [event async for event in client.chat_stream(text="hi")]

        error_events = [e for e in events if e.get("type") == "error"]
        assert len(error_events) == 1, events
        err = error_events[0]
        # The whole point: the typed stale signal survived end-to-end.
        assert err.get("stale_conversation") is True
        assert err.get("error_type") == "doubao_stale_conversation"
        assert err.get("retryable") is False
        # Account ownership is released exactly once even on the error path.
        assert pool.released == 1

    asyncio.run(scenario())


@selftest(domain="browser.doubao", inline=True)
def test_doubao_reasoning_effort_payload_and_routing():
    import concurrent.futures

    store = DoubaoConversationStore()
    session = store.get_or_create_session("bot-1", "")
    default_payload = store.build_full_payload(session.session_id, "hello")
    assert default_payload["option"]["need_deep_think"] == 0
    assert default_payload["ext"]["use_deep_think"] == "0"

    enabled_payload = store.build_full_payload(
        session.session_id, "hello", enable_thinking=True
    )
    assert enabled_payload["option"]["need_deep_think"] == 1
    assert enabled_payload["ext"]["use_deep_think"] == "1"

    stream_calls: list[bool] = []
    sync_calls: list[bool] = []

    class _FakeDoubaoRuntime:
        def submit_chat_stream(
            self,
            text: str,
            conversation_id: str = "",
            *,
            enable_thinking: bool = False,
        ):
            del text, conversation_id
            stream_calls.append(enable_thinking)
            fut: concurrent.futures.Future[None] = concurrent.futures.Future()
            fut.set_result(None)
            q: queue.Queue[dict[str, object]] = queue.Queue()
            q.put({"type": "delta", "content": "hi"})
            q.put({"type": "done", "conversation_id": "db-conv-1"})
            return fut, q

        def submit_chat(
            self,
            text: str,
            conversation_id: str = "",
            *,
            enable_thinking: bool = False,
        ):
            del text, conversation_id
            sync_calls.append(enable_thinking)
            fut: concurrent.futures.Future[
                tuple[_m_ve_browser_doubao_client.DoubaoStreamResult, str]
            ] = concurrent.futures.Future()
            fut.set_result(
                (
                    _m_ve_browser_doubao_client.DoubaoStreamResult(text="hi"),
                    "local-session-1",
                )
            )
            return fut

    from starlette.responses import StreamingResponse

    async def scenario() -> None:
        msgs = [{"role": "user", "content": "hello"}]
        # Non-streaming path
        for extra, expected in (
            ({"reasoning_effort": "high"}, True),
            ({"reasoning_effort": "off", "enable_thinking": True}, False),
            ({"source": "xiaoai"}, False),
        ):
            resp = await _m_ve_browser_doubao_client._direct_doubao_chat_response(
                {"model": "LLM:doubao", "new_conversation": True, **extra},
                msgs,
                stream_mode=False,
            )
            assert resp.status_code == 200
            assert sync_calls[-1] is expected

        # Streaming path
        for extra, expected in (
            ({"reasoning_effort": "medium"}, True),
            ({"reasoning_effort": "none", "enable_thinking": True}, False),
            ({}, False),
        ):
            resp = await _m_ve_browser_doubao_client._direct_doubao_chat_response(
                {"model": "LLM:doubao", "new_conversation": True, **extra},
                msgs,
                stream_mode=True,
            )
            assert isinstance(resp, StreamingResponse)
            async for _ in resp.body_iterator:
                pass
            assert stream_calls[-1] is expected

    orig_runtime = _m_ve_browser_doubao_client.DOUBAO_RUNTIME
    _ve_patch_global("DOUBAO_RUNTIME", _FakeDoubaoRuntime())
    try:
        asyncio.run(scenario())
    finally:
        _ve_patch_global("DOUBAO_RUNTIME", orig_runtime)

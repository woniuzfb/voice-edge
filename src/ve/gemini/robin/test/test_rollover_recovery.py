"""Event-driven deterministic regression tests for Robin H2 mux rollover, ERT lifecycle, and Keychain offloading."""

from __future__ import annotations

import asyncio
import inspect
import json
import threading
import time
from typing import Any, cast

import h2.connection
import h2.events

import ve.gemini.common.flight_recorder as _m_flight_recorder
import ve.gemini.common.models as _m_models
import ve.gemini.common.store as _m_store
import ve.gemini.robin.actor as _m_actor
import ve.gemini.robin.auth as _m_auth
import ve.gemini.robin.client as _m_client
import ve.gemini.robin.h2_mux as _m_h2_mux
import ve.gemini.robin.pq_recovery as _m_pq_recovery
import ve.gemini.robin.projectors as _m_projectors
import ve.gemini.robin.state as _m_state
import ve.gemini.robin.stream_decoder as _m_stream_decoder
import ve.gemini.robin.turn_reconcile as _m_turn_reconcile
from ve.gemini.common.contracts import RobinRunActorProtocol
from ve.gemini.robin.actor import _RobinRunActor
from ve.gemini.robin.client import GeminiHTTPClient
from ve.gemini.robin.h2_mux import (
    _RobinHTTP2Mux,
    _RobinHTTP2StreamState,
    _RobinMuxResponse,
    _robin_synthetic_response,
)
from ve.testing.harness.guards import run_async_with_task_guard
from ve.testing.registry import selftest


async def _yield_loop_tick() -> None:
    """Yield one event-loop scheduling turn without using sleep."""
    ev = asyncio.Event()
    asyncio.get_running_loop().call_soon(ev.set)
    await ev.wait()


class _FakeHttpSession:
    """Minimal fake aiohttp.ClientSession for offline Robin tests."""

    def __init__(self) -> None:
        self.closed = False

    async def close(self) -> None:
        self.closed = True


class _BlockingReader:
    """Fake StreamReader that yields queued chunks or waits until closed."""

    def __init__(self) -> None:
        self._queue: asyncio.Queue[bytes] = asyncio.Queue()

    def feed(self, data: bytes) -> None:
        self._queue.put_nowait(data)

    def feed_eof(self) -> None:
        self._queue.put_nowait(b"")

    async def read(self, n: int = 65536) -> bytes:
        _ = n
        return await self._queue.get()


class _FakeWriter:
    """Fake StreamWriter with configurable drain blocking or OSError injection."""

    def __init__(
        self,
        *,
        block_drain: bool = False,
        block_on_call: int | None = None,
        raise_oserror: bool = False,
        raise_on_call: int | None = None,
        alpn_proto: str = "h2",
    ) -> None:
        self.block_drain = block_drain
        self.block_on_call = block_on_call
        self.raise_oserror = raise_oserror
        self.raise_on_call = raise_on_call
        self.alpn_proto = alpn_proto
        self.drain_calls = 0
        self.written: list[bytes] = []
        self.closed = False
        self.drain_entered = asyncio.Event()
        self.drain_release = asyncio.Event()

    def write(self, data: bytes) -> None:
        self.written.append(bytes(data))

    async def drain(self) -> None:
        self.drain_calls += 1
        should_raise = self.raise_oserror and (
            self.raise_on_call is None or self.drain_calls == self.raise_on_call
        )
        if should_raise:
            raise OSError("simulated transport write error")
        should_block = self.block_drain and (
            self.block_on_call is None or self.drain_calls == self.block_on_call
        )
        if should_block:
            self.drain_entered.set()
            await self.drain_release.wait()

    def close(self) -> None:
        self.closed = True

    def get_extra_info(self, name: str, default: Any = None) -> Any:
        if name == "ssl_object":
            proto = self.alpn_proto

            class _SSL:
                def selected_alpn_protocol(self) -> str:
                    return proto

            return _SSL()
        return default


class _StubH2Conn:
    """Minimal H2Connection stub for deterministic mux tests."""

    def __init__(
        self,
        *,
        auto_status: int | None = None,
        auto_headers: list[tuple[str, str]] | None = None,
        auto_end_stream: bool = False,
        window_size: int = 65535,
    ) -> None:
        self._next_sid = 1
        self.auto_status = auto_status
        self.auto_headers = auto_headers
        self.auto_end_stream = auto_end_stream
        self.window_size = window_size
        self.max_outbound_frame_size = 16384
        self.sent_headers: list[tuple[int, list[tuple[str, str]], bool]] = []
        self.sent_data: list[tuple[int, bytes, bool]] = []
        self.reset_ids: list[int] = []
        self.acked_data: list[tuple[int, int]] = []
        self._pending_out = bytearray()
        self._mux_ref: _RobinHTTP2Mux | None = None
        self.on_send_data: Any = None
        self.receive_events_queue: list[list[Any]] = []

    def initiate_connection(self) -> None:
        pass

    def get_next_available_stream_id(self) -> int:
        sid = self._next_sid
        self._next_sid += 2
        return sid

    def send_headers(
        self,
        stream_id: int,
        headers: list[tuple[str, str]],
        *,
        end_stream: bool = False,
    ) -> None:
        self.sent_headers.append((stream_id, list(headers), end_stream))
        self._pending_out.extend(b"H")
        if self.auto_status is not None and self._mux_ref is not None:
            st = self._mux_ref.streams.get(stream_id)
            if st is not None:
                st.status = self.auto_status
                if self.auto_headers:
                    for k, v in self.auto_headers:
                        st.headers[k.lower()] = v
                if self.auto_end_stream:
                    st.ended = True
                    st.queue.put_nowait(None)
                if st.headers_ready is not None and not st.headers_ready.done():
                    st.headers_ready.set_result(True)

    def send_data(
        self,
        stream_id: int,
        data: bytes,
        *,
        end_stream: bool = False,
    ) -> None:
        if callable(self.on_send_data):
            self.on_send_data(stream_id, data, end_stream)
        self.sent_data.append((stream_id, bytes(data), end_stream))
        self._pending_out.extend(b"D")

    def reset_stream(self, stream_id: int) -> None:
        self.reset_ids.append(stream_id)
        self._pending_out.extend(b"R")

    def local_flow_control_window(self, stream_id: int) -> int:
        _ = stream_id
        return self.window_size

    def acknowledge_received_data(
        self, flow_controlled_length: int, stream_id: int
    ) -> None:
        self.acked_data.append((flow_controlled_length, stream_id))
        self._pending_out.extend(b"A")

    def receive_data(self, data: bytes) -> list[Any]:
        _ = data
        if self.receive_events_queue:
            return self.receive_events_queue.pop(0)
        return []

    def data_to_send(self) -> bytes:
        out = bytes(self._pending_out)
        self._pending_out.clear()
        return out


def _make_stub_mux(
    *,
    host: str = "robin.example.invalid",
    pool_key: tuple[str, str] | None = None,
    auto_status: int | None = 200,
    auto_headers: list[tuple[str, str]] | None = None,
    auto_end_stream: bool = False,
    block_drain: bool = False,
    block_on_call: int | None = None,
    raise_oserror: bool = False,
    raise_on_call: int | None = None,
    window_size: int = 65535,
) -> tuple[_RobinHTTP2Mux, _BlockingReader, _FakeWriter, _StubH2Conn]:
    reader = _BlockingReader()
    writer = _FakeWriter(
        block_drain=block_drain,
        block_on_call=block_on_call,
        raise_oserror=raise_oserror,
        raise_on_call=raise_on_call,
    )
    conn = _StubH2Conn(
        auto_status=auto_status,
        auto_headers=auto_headers,
        auto_end_stream=auto_end_stream,
        window_size=window_size,
    )
    mux = _RobinHTTP2Mux(
        host,
        cast(Any, reader),
        cast(Any, writer),
        cast(Any, conn),
        pool_key=pool_key,
    )
    conn._mux_ref = mux
    if pool_key is not None:
        _m_h2_mux._ROBIN_HTTP2_MUXES[pool_key] = mux
    return mux, reader, writer, conn


class _EmptyAsyncIter:
    def __aiter__(self) -> _EmptyAsyncIter:
        return self

    async def __anext__(self) -> bytes:
        raise StopAsyncIteration


class _BlockingAsyncIter:
    def __init__(self, unblock: asyncio.Event | None = None) -> None:
        self.unblock = unblock or asyncio.Event()

    def __aiter__(self) -> _BlockingAsyncIter:
        return self

    async def __anext__(self) -> bytes:
        await self.unblock.wait()
        raise StopAsyncIteration


class _StubResp:
    def __init__(self, *, mux: Any = None, status: int = 200) -> None:
        self._mux = mux
        self.status = status
        self.headers: dict[str, str] = {}
        self.keep_open = True
        self._done = False
        self._ended = False
        self.released = False
        self.content = self

    def iter_any(self) -> Any:
        return _EmptyAsyncIter()

    def release(self) -> None:
        self.released = True
        self._done = True


def _make_actor(
    *,
    run_id: str = "run_test_1",
    conv_id: str = "c_test_1",
    req_id: str = "r_test_1",
    response: Any = None,
    iterator: Any = None,
    has_robin_tools: bool = True,
) -> _RobinRunActor:
    run = _m_projectors._RobinRunState(
        run_id=run_id,
        session_key=f"boot_{run_id}",
        client_session_id=f"boot_{run_id}",
        principal_id="p_test",
        execution_state="RUNNING",
        attachment_state="STREAMING",
        conversation_id=conv_id,
        request_id=req_id,
    )
    dec = _m_stream_decoder._RobinStreamDecoder(
        f"chatcmpl-{run_id}", 0, "gemini:gemini-4-argon", run=run
    )
    dec.conversation_id = conv_id
    dec.request_id = req_id
    actor = _RobinRunActor(
        session_id=f"s_{run_id}",
        session_key=f"boot_{run_id}",
        boot_key=f"boot_{run_id}",
        full_key="",
        http_session=cast(Any, _FakeHttpSession()),
        response=response if response is not None else _StubResp(),
        iterator=iterator if iterator is not None else _EmptyAsyncIter(),
        decoder=dec,
        run=run,
        conversation_id=conv_id,
        request_id=req_id,
        access_token="tok_test_1",
        has_robin_tools=has_robin_tools,
        mux_queue=asyncio.Queue(),
        _pq_recovery_backoff_base_seconds=0.0,
    )
    return actor


def _cleanup_global_robin_state() -> None:
    for mux in list(_m_h2_mux._ROBIN_HTTP2_MUXES.values()):
        try:
            mux.close_nowait()
        except Exception:
            pass
    _m_h2_mux._ROBIN_HTTP2_MUXES.clear()
    close_all = getattr(_RobinHTTP2Mux, "close_all_live_nowait", None)
    if callable(close_all):
        try:
            close_all()
        except Exception:
            pass
    live_muxes = getattr(_RobinHTTP2Mux, "_LIVE_MUXES", None)
    if isinstance(live_muxes, set):
        live_muxes.clear()
    for task_set in (
        getattr(_RobinHTTP2Mux, "_LIVE_RELEASE_TASKS", None),
        getattr(_m_actor._RobinRunActor, "_LIVE_ERT_CLEANUP_TASKS", None),
        getattr(_m_state, "_ROBIN_BG_TASKS", None),
        getattr(_m_h2_mux, "_ROBIN_HTTP2_READER_TASKS", None),
    ):
        if isinstance(task_set, set):
            for t in list(task_set):
                if isinstance(t, asyncio.Task) and not t.done():
                    t.cancel()
            task_set.clear()
    with _m_state._ROBIN_PARKED_STREAMS_LOCK:
        _m_state._ROBIN_PARKED_STREAMS.clear()
    _m_state._ROBIN_ACTIVE_RUNS.clear()
    _m_state._ROBIN_SESSION_STATE_CACHE.clear()
    _m_state._ROBIN_DEFERRED_ABORT_CALLBACKS.clear()


# ---------------------------------------------------------------------------
# Case 1 [BUG_REPRO]
# ---------------------------------------------------------------------------
@selftest("gemini.robin", inline=False)
def test_pq_recovery_rollover_escapes_stalled_shared_mux() -> None:
    """PQ recovery rollover must escape a stalled shared mux via avoid_mux without starting a new conversation."""

    async def _run() -> None:
        pool_key = ("robin.example.invalid", "Bearer tok_test_1")
        stalled_mux, _, _, _ = _make_stub_mux(
            pool_key=pool_key,
            auto_status=None,  # headers_ready never completes -> open_timeout
        )
        fresh_mux, _, _, _ = _make_stub_mux(
            pool_key=None,
            auto_status=200,
        )
        actor = _make_actor(
            run_id="run_c1",
            conv_id="c_c1",
            req_id="r_c1",
            response=_StubResp(mux=stalled_mux),
        )
        actor.bard_mode_id = "mode_test"
        actor._pq_resume_timeout_seconds = 0.04
        actor._pq_recovery_budget_seconds = 0.6

        orig_get_mux = _m_auth._robin_get_http2_mux
        orig_reconcile = _m_turn_reconcile._robin_reconcile_via_list_turns
        get_mux_calls: list[Any] = []

        async def _fake_get_mux(
            host: str, headers: dict[str, str], **kwargs: Any
        ) -> _RobinHTTP2Mux:
            _ = (host, headers)
            avoid = kwargs.get("avoid_mux")
            get_mux_calls.append(avoid)
            if avoid is stalled_mux:
                _m_h2_mux._ROBIN_HTTP2_MUXES[pool_key] = fresh_mux
                enter_draining = getattr(stalled_mux, "enter_draining", None)
                if callable(enter_draining):
                    enter_draining()
                return fresh_mux
            return stalled_mux

        async def _fake_reconcile(*_args: Any, **_kwargs: Any) -> list[Any]:
            return []

        _m_auth._robin_get_http2_mux = cast(Any, _fake_get_mux)
        _m_turn_reconcile._robin_reconcile_via_list_turns = cast(Any, _fake_reconcile)
        try:
            fault = _m_pq_recovery._RobinPqFault(
                kind="DEADLINE_EXPIRED",
                grpc_status=4,
                old_status="",
                service_method="ProcessQuery",
                raw_message="Deadline expired",
                rule_id="test",
            )
            resumed, _elapsed = await actor._pq_run_recovery_rollover_loop(fault)
            assert resumed is True, (
                "PQ recovery rollover stayed pinned to stalled shared mux instead of escaping via fresh mux"
            )
            assert getattr(actor.response, "_mux", None) is fresh_mux
            assert actor.decoder.conversation_id == "c_c1"
            assert actor.decoder.request_id == "r_c1"
            assert stalled_mux in get_mux_calls
        finally:
            _m_auth._robin_get_http2_mux = orig_get_mux
            _m_turn_reconcile._robin_reconcile_via_list_turns = orig_reconcile
            actor.run.execution_state = "TERMINAL"
            aclose_fn = getattr(actor, "aclose_ert_resources", None)
            if callable(aclose_fn):
                res = aclose_fn()
                if inspect.isawaitable(res):
                    await res
            stalled_mux.close_nowait()
            fresh_mux.close_nowait()
            await _yield_loop_tick()
            _cleanup_global_robin_state()

    run_async_with_task_guard(
        _run(), test_id="test_pq_recovery_rollover_escapes_stalled_shared_mux"
    )


# ---------------------------------------------------------------------------
# Case 2 [BUG_REPRO]
# ---------------------------------------------------------------------------
@selftest("gemini.robin", inline=False)
def test_ert_flush_open_timeout_and_504_preserve_error_and_retry_fresh_mux() -> None:
    """flush_pending_ert_outbound preserves 504/open_timeout detail, retries on fresh mux, and never swaps mux on 401."""

    async def _run() -> None:
        pool_key = ("robin.example.invalid", "Bearer tok_test_1")

        # Sub-case A: synthetic 504 on M1 -> retry avoids M1 -> succeeds on M2
        m1, _, _, _ = _make_stub_mux(pool_key=pool_key, auto_status=504)
        m2, _, _, _ = _make_stub_mux(pool_key=None, auto_status=200)
        actor_a = _make_actor(
            run_id="run_c2a",
            conv_id="c_c2a",
            req_id="r_c2a",
            response=_StubResp(mux=m1),
            has_robin_tools=False,
        )
        actor_a._ert_io_timeout_seconds = 0.08
        actor_a.decoder.pending_ert_outbound_frames.append(b"frame_504")

        orig_get_mux = _m_auth._robin_get_http2_mux
        orig_debug_log = _m_flight_recorder._gemini_debug_log_event
        orig_emit_tc = _m_flight_recorder._emit_tool_call_event

        async def _fake_get_mux_a(
            host: str, headers: dict[str, str], **kwargs: Any
        ) -> _RobinHTTP2Mux:
            _ = (host, headers)
            if kwargs.get("avoid_mux") is m1:
                _m_h2_mux._ROBIN_HTTP2_MUXES[pool_key] = m2
                return m2
            return m1

        _m_auth._robin_get_http2_mux = cast(Any, _fake_get_mux_a)
        try:
            await actor_a.flush_pending_ert_outbound()
            assert not actor_a.decoder.pending_ert_outbound_frames, (
                "ERT flush failed to retry on fresh mux after synthetic 504 on M1"
            )
            assert getattr(actor_a.ert_response, "_mux", None) is m2
        finally:
            m1.close_nowait()
            m2.close_nowait()
            _m_auth._robin_get_http2_mux = orig_get_mux
            await _yield_loop_tick()

        # Sub-case B: persistent outer TimeoutError -> error detail preserved (NOT "ert_response is None")
        stalled, _, _, _ = _make_stub_mux(pool_key=pool_key, auto_status=None)
        actor_b = _make_actor(
            run_id="run_c2b",
            conv_id="c_c2b",
            req_id="r_c2b",
            response=_StubResp(mux=stalled),
            has_robin_tools=False,
        )
        actor_b._ert_io_timeout_seconds = 0.04
        actor_b.decoder.pending_ert_outbound_frames.append(b"frame_timeout")
        logged_events: list[tuple[str, dict[str, Any]]] = []
        tc_events: list[dict[str, Any]] = []

        def _cap_debug(sid: str, kind: str, payload: dict[str, Any]) -> None:
            _ = sid
            logged_events.append((kind, dict(payload)))

        def _cap_tc(sid: str, **kwargs: Any) -> None:
            _ = sid
            tc_events.append(dict(kwargs))

        async def _fake_get_mux_b(
            host: str, headers: dict[str, str], **kwargs: Any
        ) -> _RobinHTTP2Mux:
            _ = (host, headers, kwargs)
            return stalled

        _m_auth._robin_get_http2_mux = cast(Any, _fake_get_mux_b)
        _m_flight_recorder._gemini_debug_log_event = cast(Any, _cap_debug)
        _m_flight_recorder._emit_tool_call_event = cast(Any, _cap_tc)
        try:
            await actor_b.flush_pending_ert_outbound()
            ert_out = [p for k, p in logged_events if k == "ert_outbound"]
            assert ert_out, "Expected ert_outbound debug event"
            err_msg = str(ert_out[-1].get("error") or "")
            assert err_msg != "ert_response is None", (
                "Real open timeout error was overwritten with 'ert_response is None'"
            )
            assert "timed out" in err_msg.lower() or "timeout" in err_msg.lower(), (
                f"Expected timeout detail in ert_outbound error, got: {err_msg!r}"
            )
        finally:
            stalled.close_nowait()
            _m_auth._robin_get_http2_mux = orig_get_mux
            _m_flight_recorder._gemini_debug_log_event = orig_debug_log
            _m_flight_recorder._emit_tool_call_event = orig_emit_tc
            await _yield_loop_tick()

        # Sub-case C: real HTTP 401 -> NOT recorded as timeout and does NOT trigger avoid_mux swap
        m401, _, _, _ = _make_stub_mux(
            pool_key=pool_key, auto_status=401, auto_end_stream=True
        )
        actor_c = _make_actor(
            run_id="run_c2c",
            conv_id="c_c2c",
            req_id="r_c2c",
            response=_StubResp(mux=m401),
            has_robin_tools=False,
        )
        actor_c._ert_io_timeout_seconds = 0.08
        actor_c.decoder.pending_ert_outbound_frames.append(b"frame_401")
        logged_events.clear()
        tc_events.clear()
        avoid_seen_401: list[Any] = []

        async def _fake_get_mux_c(
            host: str, headers: dict[str, str], **kwargs: Any
        ) -> _RobinHTTP2Mux:
            _ = (host, headers)
            avoid_seen_401.append(kwargs.get("avoid_mux"))
            return m401

        _m_auth._robin_get_http2_mux = cast(Any, _fake_get_mux_c)
        _m_flight_recorder._gemini_debug_log_event = cast(Any, _cap_debug)
        _m_flight_recorder._emit_tool_call_event = cast(Any, _cap_tc)
        try:
            await actor_c.flush_pending_ert_outbound()
            assert not any(a is m401 for a in avoid_seen_401), (
                "HTTP 401 must not trigger avoid_mux connection swap"
            )
            assert not bool(getattr(m401, "draining", False)), (
                "HTTP 401 must not put healthy mux into DRAINING"
            )
            done_ev = [e for e in tc_events if e.get("phase") == "ert_outbound_done"]
            assert done_ev
            assert done_ev[-1].get("error_class") != "ert_outbound_timeout", (
                "HTTP 401 must not be misclassified as ert_outbound_timeout"
            )
        finally:
            m401.close_nowait()
            _m_auth._robin_get_http2_mux = orig_get_mux
            _m_flight_recorder._gemini_debug_log_event = orig_debug_log
            _m_flight_recorder._emit_tool_call_event = orig_emit_tc
            await _yield_loop_tick()
            _cleanup_global_robin_state()

    run_async_with_task_guard(
        _run(),
        test_id="test_ert_flush_open_timeout_and_504_preserve_error_and_retry_fresh_mux",
    )


# ---------------------------------------------------------------------------
# Case 3 [BUG_REPRO]
# ---------------------------------------------------------------------------
@selftest("gemini.robin", inline=False)
def test_pq_recovery_exhausted_closes_ert_and_zero_task_leak() -> None:
    """PQ exhaustion must cancel ERT/presence tasks, release ERT response, enqueue pq_err once, and avoid UNKNOWN term_owner."""

    async def _run() -> None:
        mux, _, _, _ = _make_stub_mux(auto_status=200)
        pq_hdr = asyncio.get_running_loop().create_future()
        pq_hdr.set_result(True)
        pq_state = _RobinHTTP2StreamState(
            stream_id=1,
            queue=asyncio.Queue(),
            headers={"Content-Type": "application/grpc"},
            status=200,
            headers_ready=pq_hdr,
            ended_event=asyncio.Event(),
        )
        mux.streams[1] = pq_state
        pq_resp = _RobinMuxResponse(mux, pq_state)
        pq_resp.keep_open = True

        ert_hdr = asyncio.get_running_loop().create_future()
        ert_hdr.set_result(True)
        ert_state = _RobinHTTP2StreamState(
            stream_id=3,
            queue=asyncio.Queue(),
            headers={"Content-Type": "application/grpc"},
            status=200,
            headers_ready=ert_hdr,
            ended_event=asyncio.Event(),
        )
        mux.streams[3] = ert_state
        ert_resp = _RobinMuxResponse(mux, ert_state)
        ert_resp.keep_open = True

        actor = _make_actor(
            run_id="run_c3",
            conv_id="c_c3",
            req_id="r_c3",
            response=pq_resp,
            iterator=_EmptyAsyncIter(),
            has_robin_tools=True,
        )
        actor.pending_recovery_fault = _m_pq_recovery._RobinPqFault(
            kind="DEADLINE_EXPIRED",
            grpc_status=4,
            old_status="",
            service_method="ProcessQuery",
            raw_message="Deadline expired",
            rule_id="test",
        )
        actor.ert_response = ert_resp
        actor.ert_iterator = _BlockingAsyncIter()
        actor._pq_recovery_budget_seconds = 0.01
        actor._pq_resume_timeout_seconds = 0.02

        async def _fake_rollover(*_args: Any, **_kwargs: Any) -> bool:
            return False

        async def _fake_reconcile(*_args: Any, **_kwargs: Any) -> list[Any]:
            return []

        actor._rollover_pq_stream = cast(Any, _fake_rollover)

        # Start real background ert_pump_task & presence_task
        actor.ert_pump_task = asyncio.create_task(
            actor._ert_driver_loop(actor.ert_iterator)
        )
        actor.presence_task = asyncio.create_task(actor._presence_driver_loop("c_c3"))
        await _yield_loop_tick()

        captured_term_owners: list[str] = []
        orig_emit = _m_flight_recorder._emit_tool_call_event
        orig_reconcile = _m_turn_reconcile._robin_reconcile_via_list_turns
        orig_save = _m_store.get_dsh_store().save_run

        def _cap_emit(sid: str, **kwargs: Any) -> None:
            _ = sid
            if kwargs.get("phase") == "terminal_cleanup":
                captured_term_owners.append(str(kwargs.get("wait_owner") or ""))

        _m_flight_recorder._emit_tool_call_event = cast(Any, _cap_emit)
        _m_turn_reconcile._robin_reconcile_via_list_turns = cast(Any, _fake_reconcile)
        _m_store.get_dsh_store().save_run = cast(Any, lambda _r: None)
        try:
            await actor._pq_driver_loop()

            assert getattr(actor, "pq_recovery_exhausted", False) is True, (
                "pq_recovery_exhausted was not set True on exhaustion"
            )
            assert actor.ert_pump_task.done(), (
                "ert_pump_task was not cancelled/finished"
            )
            assert actor.presence_task.done(), (
                "presence_task was not cancelled/finished"
            )
            assert actor.ert_response is None, "ert_response was not cleared"
            assert 3 not in mux.streams, "ERT stream was not released from mux"

            events: list[tuple[str, Any]] = []
            while not actor.mux_queue.empty():
                events.append(actor.mux_queue.get_nowait())
            pq_errs = [e for e in events if e[0] == "pq_err"]
            assert len(pq_errs) == 1, f"Expected exactly 1 pq_err, got {len(pq_errs)}"
            assert captured_term_owners, "Expected terminal_cleanup event"
            assert captured_term_owners[-1] != "UNKNOWN", (
                f"term_owner degraded to UNKNOWN: {captured_term_owners}"
            )
        finally:
            _m_flight_recorder._emit_tool_call_event = orig_emit
            _m_turn_reconcile._robin_reconcile_via_list_turns = orig_reconcile
            _m_store.get_dsh_store().save_run = orig_save
            for t in (actor.ert_pump_task, actor.presence_task):
                if t is not None and not t.done():
                    t.cancel()
                    try:
                        await t
                    except (asyncio.CancelledError, Exception):
                        pass
            mux.close_nowait()
            await _yield_loop_tick()
            _cleanup_global_robin_state()

    run_async_with_task_guard(
        _run(), test_id="test_pq_recovery_exhausted_closes_ert_and_zero_task_leak"
    )


# ---------------------------------------------------------------------------
# Case 4 [BUG_REPRO]
# ---------------------------------------------------------------------------
@selftest("gemini.robin", inline=False)
def test_pq_exhausted_during_ert_open_or_send_aborts_without_late_frame() -> None:
    """PQ exhaustion during ERT open or send must abort cleanly, never revert TERMINAL in SQLite, and return send_failed."""

    async def _run() -> None:
        # Scenario A: exhaustion during ERT send inside _finalize_ert_tool_submit
        actor = _make_actor(run_id="run_c4", conv_id="c_c4", req_id="r_c4")
        send_started = asyncio.Event()
        send_unblock = asyncio.Event()
        post_terminal_writes: list[bytes] = []
        saved_states: list[tuple[str, str]] = []

        class _GatedErtResp:
            def __init__(self) -> None:
                self.keep_open = True
                self._done = False
                self._ended = False
                self.released = False

            async def send_grpc_frames(
                self, frames: list[bytes], *, end_stream: bool = False
            ) -> None:
                _ = end_stream
                send_started.set()
                await send_unblock.wait()
                if actor.run.execution_state == "TERMINAL":
                    post_terminal_writes.extend(frames)

            def release(self) -> None:
                self.released = True
                self._done = True

            async def arelease(self, *, reset: bool | None = None) -> None:
                _ = reset
                self.release()

        ert_resp = _GatedErtResp()
        actor.ert_response = ert_resp
        actor.ert_iterator = _EmptyAsyncIter()
        actor.decoder.pending_tool_calls = [
            {
                "id": "tc_c4",
                "index": 0,
                "type": "function",
                "function": {"name": "read", "arguments": "{}"},
            }
        ]
        actor.pending_tool_calls = list(actor.decoder.pending_tool_calls)

        rec = _m_actor._m_ve_gemini_robin_tool_ledger._RobinToolOutputReconcile(
            status="ok",
            ert_touched=True,
            frames=[b"ert_result_frame_c4"],
            frame_records=[("tc_c4", None, "", "", b"ert_result_frame_c4")],
            pending_before=list(actor.decoder.pending_tool_calls),
            remaining_pending=[],
        )

        orig_save = _m_store.get_dsh_store().save_run

        def _spy_save(run_obj: Any) -> None:
            saved_states.append(
                (
                    str(getattr(run_obj, "execution_state", "")),
                    str(getattr(run_obj, "attachment_state", "")),
                )
            )

        _m_store.get_dsh_store().save_run = cast(Any, _spy_save)
        try:
            submit_task = asyncio.create_task(actor._finalize_ert_tool_submit(rec))
            await asyncio.wait_for(send_started.wait(), timeout=1.0)

            # Trigger PQ exhaustion while send is in-flight
            mark_fn = getattr(actor, "_mark_pq_recovery_exhausted_and_cleanup", None)
            if callable(mark_fn):
                res = mark_fn(
                    "pq_recovery_exhausted_timeout",
                    RuntimeError("pq exhausted"),
                )
                assert inspect.isawaitable(res)
                await res
            else:
                # Baseline fallback: finalize terminal from driver
                actor._finalize_parked_or_terminal_from_driver(
                    outcome="FAILED", reason="pq_recovery_exhausted_timeout"
                )
                send_unblock.set()

            status = await asyncio.wait_for(submit_task, timeout=1.0)
            assert status == "send_failed", f"Expected send_failed, got {status!r}"
            assert not post_terminal_writes, (
                "Late ERT write completed after TERMINAL state!"
            )
            assert actor.ert_response is None, (
                "actor.ert_response must be cleared after PQ exhaustion cleanup"
            )
            assert ert_resp.released is True, (
                "In-flight ERT response must be released after PQ exhaustion cleanup"
            )
            assert actor.run.execution_state == "TERMINAL", (
                f"run.execution_state reverted from TERMINAL to {actor.run.execution_state!r}"
            )
            # Ensure no SQLite save_run wrote WAITING_TOOLS/RUNNING after TERMINAL
            term_seen = False
            for exec_st, _att_st in saved_states:
                if exec_st == "TERMINAL":
                    term_seen = True
                elif term_seen:
                    raise AssertionError(
                        f"SQLite save_run reverted TERMINAL to {exec_st!r}: {saved_states}"
                    )
        finally:
            send_unblock.set()
            _m_store.get_dsh_store().save_run = orig_save
            await _yield_loop_tick()
            _cleanup_global_robin_state()

        # Scenario B: exhaustion during ERT open inside flush_pending_ert_outbound
        actor_b = _make_actor(run_id="run_c4b", conv_id="c_c4b", req_id="r_c4b")
        actor_b.ert_response = None
        actor_b.ert_iterator = None
        actor_b.decoder.pending_tool_calls = [
            {
                "id": "tc_c4b",
                "index": 0,
                "type": "function",
                "function": {"name": "read", "arguments": "{}"},
            }
        ]
        actor_b.pending_tool_calls = list(actor_b.decoder.pending_tool_calls)
        rec_b = _m_actor._m_ve_gemini_robin_tool_ledger._RobinToolOutputReconcile(
            status="ok",
            ert_touched=True,
            frames=[b"ert_result_frame_c4b"],
            frame_records=[("tc_c4b", None, "", "", b"ert_result_frame_c4b")],
            pending_before=list(actor_b.decoder.pending_tool_calls),
            remaining_pending=[],
        )
        open_started = asyncio.Event()
        open_unblock = asyncio.Event()
        open_cancelled = False
        late_resp_box: list[_GatedErtResp] = []

        async def _blocking_open(*_args: Any, **_kwargs: Any) -> tuple[Any, Any]:
            nonlocal open_cancelled
            open_started.set()
            try:
                await open_unblock.wait()
            except asyncio.CancelledError:
                open_cancelled = True
                raise
            r = _GatedErtResp()
            late_resp_box.append(r)
            return r, _EmptyAsyncIter()

        orig_open_ert = _m_turn_reconcile._robin_open_execute_remote_tools_stream
        _m_turn_reconcile._robin_open_execute_remote_tools_stream = cast(
            Any, _blocking_open
        )
        _m_store.get_dsh_store().save_run = cast(Any, lambda _r: None)
        try:
            submit_task_b = asyncio.create_task(
                actor_b._finalize_ert_tool_submit(rec_b)
            )
            await asyncio.wait_for(open_started.wait(), timeout=1.0)
            mark_fn_b = getattr(
                actor_b, "_mark_pq_recovery_exhausted_and_cleanup", None
            )
            assert callable(mark_fn_b)
            res_b = mark_fn_b(
                "pq_recovery_exhausted_timeout",
                RuntimeError("pq exhausted during open"),
            )
            assert inspect.isawaitable(res_b)
            await res_b
            status_b = await asyncio.wait_for(submit_task_b, timeout=1.0)
            assert status_b == "send_failed", (
                f"Expected send_failed on open-stage exhaustion, got {status_b!r}"
            )
            assert actor_b.ert_response is None, (
                "actor_b.ert_response must remain None after open-stage exhaustion"
            )
            assert open_cancelled or (
                bool(late_resp_box) and late_resp_box[0].released
            ), "In-flight ERT open task must be cancelled or late response released"
        finally:
            open_unblock.set()
            _m_turn_reconcile._robin_open_execute_remote_tools_stream = orig_open_ert
            _m_store.get_dsh_store().save_run = orig_save
            await _yield_loop_tick()
            _cleanup_global_robin_state()

    run_async_with_task_guard(
        _run(),
        test_id="test_pq_exhausted_during_ert_open_or_send_aborts_without_late_frame",
    )


# ---------------------------------------------------------------------------
# Case 5 [BUG_REPRO]
# ---------------------------------------------------------------------------
@selftest("gemini.robin", inline=False)
def test_race_continuation_pop_flush_block_pq_exhaust_retry_409_e2e() -> None:
    """End-to-end race: continuation 1 pops & blocks -> PQ exhausts -> retry hits 409 (0 new PQ) -> cont 1 exits 502 without re-park."""

    async def _run() -> None:
        client = GeminiHTTPClient(credentials=[])
        spec = _m_models.GeminiModelSpec.from_public_id("gemini:app/gemini-4-argon")
        send_started = asyncio.Event()
        send_unblock = asyncio.Event()
        post_terminal_writes: list[bytes] = []
        pq_open_calls = 0

        mux_c5, _, _, _ = _make_stub_mux(auto_status=200)
        pq_hdr_c5 = asyncio.get_running_loop().create_future()
        pq_hdr_c5.set_result(True)
        pq_st_c5 = _RobinHTTP2StreamState(
            stream_id=1,
            queue=asyncio.Queue(),
            headers={"Content-Type": "application/grpc"},
            status=200,
            headers_ready=pq_hdr_c5,
            ended_event=asyncio.Event(),
        )
        mux_c5.streams[1] = pq_st_c5
        pq_resp_c5 = _RobinMuxResponse(mux_c5, pq_st_c5)
        pq_resp_c5.keep_open = True

        actor = _make_actor(
            run_id="run_c5",
            conv_id="c_c5",
            req_id="r_c5",
            response=pq_resp_c5,
            iterator=_EmptyAsyncIter(),
            has_robin_tools=True,
        )
        actor.pending_recovery_fault = _m_pq_recovery._RobinPqFault(
            kind="DEADLINE_EXPIRED",
            grpc_status=4,
            old_status="",
            service_method="ProcessQuery",
            raw_message="Deadline expired",
            rule_id="test",
        )
        actor.session_id = "sess_c5"
        actor.session_key = "sess_c5"
        actor.boot_key = "sess_c5"
        actor._pq_recovery_budget_seconds = 0.01
        actor._pq_resume_timeout_seconds = 0.02

        class _BlockingErtResp:
            def __init__(self) -> None:
                self.keep_open = True
                self._done = False
                self._ended = False

            async def send_grpc_frames(
                self, frames: list[bytes], *, end_stream: bool = False
            ) -> None:
                _ = end_stream
                send_started.set()
                await send_unblock.wait()
                if actor.run.execution_state == "TERMINAL":
                    post_terminal_writes.extend(frames)

            def release(self) -> None:
                self._done = True

            async def arelease(self, *, reset: bool | None = None) -> None:
                _ = reset
                self.release()

        actor.ert_response = _BlockingErtResp()
        actor.ert_iterator = _EmptyAsyncIter()
        actor.decoder.pending_tool_calls = [
            {
                "id": "call_c5_1",
                "index": 0,
                "type": "function",
                "function": {"name": "read", "arguments": "{}"},
            }
        ]
        actor.pending_tool_calls = list(actor.decoder.pending_tool_calls)
        actor.run.execution_state = "WAITING_TOOLS"
        actor.run.attachment_state = "TOOL_HANDOFF"

        async def _fake_rollover(*_args: Any, **_kwargs: Any) -> bool:
            return False

        async def _fake_reconcile(*_args: Any, **_kwargs: Any) -> list[Any]:
            return []

        actor._rollover_pq_stream = cast(Any, _fake_rollover)

        # Register tool invocation in ledger so reconcile produces an ERT frame
        inv_c5, _ = actor.run.tool_ledger.register_ert_call(
            {"id": "call_c5_1", "name": "read", "args": {}}
        )
        assert inv_c5 is not None
        tc_id_c5 = inv_c5.public_tool_call_id
        actor.decoder.pending_tool_calls = [
            {
                "id": tc_id_c5,
                "index": 0,
                "type": "function",
                "function": {"name": "read", "arguments": "{}"},
            }
        ]
        actor.pending_tool_calls = list(actor.decoder.pending_tool_calls)
        _m_state._robin_park_stream("sess_c5", actor)

        messages = [
            {"role": "user", "content": "check file"},
            {
                "role": "assistant",
                "content": "",
                "tool_calls": [
                    {
                        "id": tc_id_c5,
                        "type": "function",
                        "function": {"name": "read", "arguments": "{}"},
                    }
                ],
            },
            {
                "role": "tool",
                "tool_call_id": tc_id_c5,
                "name": "read",
                "content": "ok",
            },
        ]
        base_payload: dict[str, Any] = {
            "_ve_session_id": "sess_c5",
            "_ve_session_key": "sess_c5",
            "_ve_boot_key": "sess_c5",
            "_ve_robin_tools": [
                {"type": "function", "function": {"name": "read", "parameters": {}}}
            ],
        }

        orig_reconcile = _m_turn_reconcile._robin_reconcile_via_list_turns
        orig_post = _m_auth._robin_post_http2_grpc
        orig_save = _m_store.get_dsh_store().save_run

        async def _spy_post(*_args: Any, **_kwargs: Any) -> Any:
            nonlocal pq_open_calls
            pq_open_calls += 1
            return _robin_synthetic_response(502, "unexpected ProcessQuery")

        _m_turn_reconcile._robin_reconcile_via_list_turns = cast(Any, _fake_reconcile)
        _m_auth._robin_post_http2_grpc = cast(Any, _spy_post)
        _m_store.get_dsh_store().save_run = cast(Any, lambda _r: None)
        try:
            cont1_task = asyncio.create_task(
                client.chat_stream(spec, dict(base_payload), list(messages))
            )
            await asyncio.wait_for(send_started.wait(), timeout=1.0)

            # PQ exhausts while cont1 is blocked in ERT flush
            await actor._pq_driver_loop()

            # Retry continuation 2 while actor is gone -> must return 409, 0 new PQ
            stream2, resp2 = await client.chat_stream(
                spec, dict(base_payload), list(messages)
            )
            assert stream2 is None and resp2 is not None
            assert resp2.status_code == 409, f"Expected 409, got {resp2.status_code}"
            assert pq_open_calls == 0, (
                "Retry continuation must not open a new ProcessQuery"
            )

            # Unblock if baseline didn't cancel cont1
            if not cont1_task.done():
                send_unblock.set()
            stream1, resp1 = await asyncio.wait_for(cont1_task, timeout=1.0)
            assert stream1 is None and resp1 is not None, (
                "Continuation 1 must fail with send_failed (502), not stream ok"
            )
            assert resp1.status_code == 502, f"Expected 502, got {resp1.status_code}"
            assert not post_terminal_writes, "No late post-terminal ERT write allowed"
            assert _m_state._robin_peek_parked_stream("sess_c5") is None, (
                "Exhausted actor must not be re-parked"
            )
            await _m_state._robin_shutdown_close_all_async()
        finally:
            send_unblock.set()
            mux_c5.close_nowait()
            _m_turn_reconcile._robin_reconcile_via_list_turns = orig_reconcile
            _m_auth._robin_post_http2_grpc = orig_post
            _m_store.get_dsh_store().save_run = orig_save
            await _yield_loop_tick()
            _cleanup_global_robin_state()

    run_async_with_task_guard(
        _run(),
        test_id="test_race_continuation_pop_flush_block_pq_exhaust_retry_409_e2e",
    )


# ---------------------------------------------------------------------------
# Case 6 [BUG_REPRO]
# ---------------------------------------------------------------------------
@selftest("gemini.robin", inline=False)
def test_mux_shared_draining_preserves_healthy_silent_stream_and_natural_drain() -> (
    None
):
    """DRAINING mux rejects new streams, preserves healthy silent streams, and naturally closes when last stream releases."""

    async def _run() -> None:
        pool_key = ("robin.example.invalid", "Bearer tok_shared")
        m1, reader1, _, conn1 = _make_stub_mux(pool_key=pool_key, auto_status=200)
        m2: _RobinHTTP2Mux | None = None
        orig_open_conn = asyncio.open_connection

        async def _fake_open_connection(*_args: Any, **_kwargs: Any) -> tuple[Any, Any]:
            return _BlockingReader(), _FakeWriter(alpn_proto="h2")

        asyncio.open_connection = cast(Any, _fake_open_connection)
        try:
            # Session B opens a healthy stream on M1
            resp_b = await m1.open_stream(
                "/test/ProcessQuery", {}, b"b_req", end_stream=False
            )
            assert isinstance(resp_b, _RobinMuxResponse)
            sid_b = resp_b._state.stream_id

            # Session C opens a second healthy stream on M1
            resp_c = await m1.open_stream(
                "/test/ExecuteRemoteTools", {}, b"c_req", end_stream=False
            )
            assert isinstance(resp_c, _RobinMuxResponse)

            # Session A triggers real production mux replacement (M1 -> DRAINING, M2 active)
            get_mux_sig = inspect.signature(_m_auth._robin_get_http2_mux)
            if "avoid_mux" in get_mux_sig.parameters:
                m2 = await _m_auth._robin_get_http2_mux(
                    "robin.example.invalid",
                    {"Authorization": "Bearer tok_shared"},
                    avoid_mux=m1,
                )
            else:
                m2 = await _m_auth._robin_get_http2_mux(
                    "robin.example.invalid",
                    {"Authorization": "Bearer tok_shared"},
                )
            assert m2 is not m1, "avoid_mux must force opening a replacement mux"
            assert _m_h2_mux._ROBIN_HTTP2_MUXES.get(pool_key) is m2, (
                "Pool entry must be replaced with new mux M2"
            )
            assert bool(getattr(m1, "draining", False)) is True, (
                "Displaced mux M1 must transition to DRAINING via production path"
            )
            assert m1.closed is False, (
                "DRAINING mux must not force-close active silent streams"
            )

            # M1 must reject new open_stream calls while draining
            rejected = await m1.open_stream(
                "/test/NewStream", {}, b"new", end_stream=True
            )
            assert rejected.status == 502, (
                f"Expected 502 on draining mux, got {rejected.status}"
            )

            # Session B's silent stream on M1 is still alive and can receive DATA
            data_ev = h2.events.DataReceived(
                stream_id=sid_b,
                data=b"hello_silent_stream",
                flow_controlled_length=len(b"hello_silent_stream"),
            )
            conn1.receive_events_queue.append([data_ev])
            reader1.feed(b"raw")
            got = await asyncio.wait_for(resp_b._state.queue.get(), timeout=1.0)
            assert got == b"hello_silent_stream"

            # Release stream B -> M1 still has stream C -> stays open (DRAINING)
            await m1.release_stream(sid_b, reset=False)
            assert m1.closed is False

            # Release last stream C -> M1 naturally transitions to CLOSED
            await m1.release_stream(resp_c._state.stream_id, reset=False)
            assert m1.closed is True, (
                "DRAINING mux must close immediately when last stream releases"
            )
        finally:
            asyncio.open_connection = orig_open_conn
            m1.close_nowait()
            if m2 is not None:
                m2.close_nowait()
            await _yield_loop_tick()
            _cleanup_global_robin_state()

    run_async_with_task_guard(
        _run(),
        test_id="test_mux_shared_draining_preserves_healthy_silent_stream_and_natural_drain",
    )


# ---------------------------------------------------------------------------
# Case 7 [BUG_REPRO]
# ---------------------------------------------------------------------------
@selftest("gemini.robin", inline=False)
def test_mux_response_arelease_shield_and_release_stream_flush_timeout() -> None:
    """release_stream decouples local pop, bounds flush timeout, keeps mux alive on single-stream cancel, and arelease shields."""

    async def _run() -> None:
        # Part 1: release_stream with hanging drain() bounded by DEFAULT_WRITE_TIMEOUT_SECONDS
        mux, _, writer, _ = _make_stub_mux(
            auto_status=200, block_drain=True, block_on_call=2
        )
        orig_timeout = getattr(_RobinHTTP2Mux, "DEFAULT_WRITE_TIMEOUT_SECONDS", None)
        if orig_timeout is not None:
            mux.DEFAULT_WRITE_TIMEOUT_SECONDS = 0.05

        try:
            resp = await mux.open_stream("/test/ERT", {}, b"", end_stream=False)
            assert isinstance(resp, _RobinMuxResponse)
            sid = resp._state.stream_id

            # Outer wait_for guardrail prevents hanging on baseline
            try:
                await asyncio.wait_for(mux.release_stream(sid, reset=True), timeout=0.3)
            except asyncio.TimeoutError as exc:
                raise AssertionError(
                    "release_stream hung on writer.drain() without write timeout"
                ) from exc

            assert sid not in mux.streams, "Stream must be removed from mux.streams"
            assert mux.closed is True, (
                "Flush timeout during release_stream must close mux after unlock"
            )
        finally:
            writer.drain_release.set()
            mux.close_nowait()
            await _yield_loop_tick()

        # Part 2: single-stream CancelledError during drain() must NOT close whole mux
        mux2, _, writer2, _ = _make_stub_mux(
            auto_status=200, block_drain=True, block_on_call=1
        )
        try:
            open_task = asyncio.create_task(
                mux2.open_stream("/test/CancelMe", {}, b"", end_stream=True)
            )
            await asyncio.wait_for(writer2.drain_entered.wait(), timeout=0.5)
            open_task.cancel()
            try:
                await open_task
            except asyncio.CancelledError:
                pass
            assert mux2.closed is False, (
                "Single-stream CancelledError must not mark whole mux closed"
            )
        finally:
            writer2.drain_release.set()
            mux2.close_nowait()
            await _yield_loop_tick()

        # Part 3: arelease() uses asyncio.shield so outer cancel does not cancel underlying release
        mux3, _, _, _ = _make_stub_mux(auto_status=200)
        try:
            resp3 = await mux3.open_stream("/test/Shield", {}, b"", end_stream=False)
            assert isinstance(resp3, _RobinMuxResponse)
            arelease_fn = getattr(resp3, "arelease", None)
            assert callable(arelease_fn), "_RobinMuxResponse must provide arelease()"

            rel_started = asyncio.Event()
            rel_unblock = asyncio.Event()
            rel_completed = asyncio.Event()
            orig_rel = mux3.release_stream

            async def _slow_release(stream_id: int, *, reset: bool) -> None:
                rel_started.set()
                await rel_unblock.wait()
                await orig_rel(stream_id, reset=reset)
                rel_completed.set()

            mux3.release_stream = cast(Any, _slow_release)
            rel_coro = arelease_fn(reset=True)
            assert inspect.iscoroutine(rel_coro)
            waiter = asyncio.create_task(rel_coro)
            await asyncio.wait_for(rel_started.wait(), timeout=0.5)
            waiter.cancel()
            try:
                await waiter
            except asyncio.CancelledError:
                pass
            rel_unblock.set()
            await asyncio.wait_for(rel_completed.wait(), timeout=0.5)
            assert resp3._state.stream_id not in mux3.streams
        finally:
            mux3.close_nowait()
            await _yield_loop_tick()
            _cleanup_global_robin_state()

    run_async_with_task_guard(
        _run(),
        test_id="test_mux_response_arelease_shield_and_release_stream_flush_timeout",
    )


# ---------------------------------------------------------------------------
# Case 8 [BUG_REPRO]
# ---------------------------------------------------------------------------
@selftest("gemini.robin", inline=False)
def test_actor_ert_cleanup_single_flight_shield_and_error_resilience() -> None:
    """aclose_ert_resources shares single cleanup task with shield, avoids self-deadlock, and isolates step errors."""

    async def _run() -> None:
        actor = _make_actor(run_id="run_c8", conv_id="c_c8", req_id="r_c8")
        aclose_fn = getattr(actor, "aclose_ert_resources", None)
        assert callable(aclose_fn), "_RobinRunActor must provide aclose_ert_resources()"

        rel_started = asyncio.Event()
        rel_unblock = asyncio.Event()
        rel_calls = 0

        class _SlowErrResp:
            keep_open = True

            async def arelease(self, *, reset: bool | None = None) -> None:
                nonlocal rel_calls
                _ = reset
                rel_calls += 1
                rel_started.set()
                await rel_unblock.wait()
                raise RuntimeError("simulated release error")

            def release(self) -> None:
                pass

        actor.ert_response = _SlowErrResp()
        actor.ert_iterator = _EmptyAsyncIter()

        try:
            # Concurrent callers share single cleanup task; first times out (False) without killing task
            c1 = aclose_fn(timeout_s=0.04)
            assert inspect.iscoroutine(c1)
            t1 = asyncio.create_task(c1)
            await asyncio.wait_for(rel_started.wait(), timeout=0.5)
            c2 = aclose_fn(timeout_s=1.0)
            assert inspect.iscoroutine(c2)
            t2 = asyncio.create_task(c2)

            ok1 = await t1
            assert ok1 is False, "First caller should return False on timeout"
            rel_unblock.set()
            ok2 = await t2
            assert ok2 is True, (
                "Second caller should await the same cleanup task to completion"
            )
            assert rel_calls == 1, f"Expected single-flight release, got {rel_calls}"
            assert getattr(actor, "_ert_cleanup_done", False) is True

            # Self-deadlock guard: calling from inside ert_pump_task takes in-place branch
            actor2 = _make_actor(run_id="run_c8b", conv_id="c_c8b", req_id="r_c8b")
            actor2.ert_response = _StubResp()
            inside_ok = False

            async def _fake_pump() -> None:
                nonlocal inside_ok
                inside_ok = await actor2.aclose_ert_resources(timeout_s=0.5)

            actor2.ert_pump_task = asyncio.create_task(_fake_pump())
            await asyncio.wait_for(actor2.ert_pump_task, timeout=0.5)
            assert inside_ok is True
            assert actor2.ert_response is None
        finally:
            rel_unblock.set()
            await _yield_loop_tick()
            _cleanup_global_robin_state()

    run_async_with_task_guard(
        _run(),
        test_id="test_actor_ert_cleanup_single_flight_shield_and_error_resilience",
    )


# ---------------------------------------------------------------------------
# Case 9 [BUG_REPRO]
# ---------------------------------------------------------------------------
@selftest("gemini.robin", inline=False)
def test_shutdown_closes_both_active_and_draining_muxes() -> None:
    """_robin_shutdown_close_all_async must close both pooled ACTIVE muxes, displaced DRAINING muxes, and bg tasks."""

    async def _run() -> None:
        pool_key = ("robin.example.invalid", "Bearer tok_shutdown")
        draining_mux, _, _, _ = _make_stub_mux(pool_key=pool_key, auto_status=200)
        resp_d = await draining_mux.open_stream("/test/S1", {}, b"", end_stream=False)
        assert isinstance(resp_d, _RobinMuxResponse)

        # Replace in pool so draining_mux is no longer in _ROBIN_HTTP2_MUXES
        enter_draining = getattr(draining_mux, "enter_draining", None)
        if callable(enter_draining):
            enter_draining()
        else:
            _m_h2_mux._ROBIN_HTTP2_MUXES.pop(pool_key, None)

        active_mux, _, _, _ = _make_stub_mux(pool_key=pool_key, auto_status=200)
        resp_a = await active_mux.open_stream("/test/S2", {}, b"", end_stream=False)
        assert isinstance(resp_a, _RobinMuxResponse)

        # Also add a background task that creates a late mux during stage 1
        late_mux_holder: list[_RobinHTTP2Mux] = []

        async def _bg_creates_late_mux() -> None:
            late_m, _, _, _ = _make_stub_mux(pool_key=None, auto_status=200)
            late_mux_holder.append(late_m)

        bg_task = asyncio.create_task(_bg_creates_late_mux())
        _m_state._ROBIN_BG_TASKS.add(bg_task)
        bg_task.add_done_callback(_m_state._ROBIN_BG_TASKS.discard)

        try:
            await _m_state._robin_shutdown_close_all_async()
            assert active_mux.closed is True, "ACTIVE mux not closed by shutdown"
            assert draining_mux.closed is True, (
                "Displaced DRAINING mux was leaked by shutdown"
            )
            assert late_mux_holder and late_mux_holder[0].closed is True, (
                "Late mux created during shutdown was not closed"
            )
            assert not _m_h2_mux._ROBIN_HTTP2_MUXES
            assert not _m_state._ROBIN_BG_TASKS
            assert not _m_h2_mux._ROBIN_HTTP2_READER_TASKS
            live_muxes = getattr(_RobinHTTP2Mux, "_LIVE_MUXES", None)
            if isinstance(live_muxes, set):
                assert not live_muxes
            live_rel = getattr(_RobinHTTP2Mux, "_LIVE_RELEASE_TASKS", None)
            if isinstance(live_rel, set):
                assert not live_rel
        finally:
            draining_mux.close_nowait()
            active_mux.close_nowait()
            for lm in late_mux_holder:
                lm.close_nowait()
            await _yield_loop_tick()
            _cleanup_global_robin_state()

    run_async_with_task_guard(
        _run(), test_id="test_shutdown_closes_both_active_and_draining_muxes"
    )


# ---------------------------------------------------------------------------
# Case 10 [BUG_REPRO]
# ---------------------------------------------------------------------------
@selftest("gemini.robin", inline=False)
def test_ensure_access_token_offloads_keychain_read_off_event_loop() -> None:
    """ensure_access_token must offload synchronous Keychain reads via asyncio.to_thread so event loop stays responsive."""

    async def _run() -> None:
        client = GeminiHTTPClient(credentials=[])
        cred = _m_models.GeminiOAuthCredential(
            credential_id="cred_t1_6",
            auth_method="gemini_app",
            access_token="old_tok",
            refresh_token="ref_tok",
            expiry=0.0,
        )
        loop_tid = threading.get_ident()
        worker_tid: int | None = None
        read_started = threading.Event()
        read_release = threading.Event()
        heartbeat_ticks = 0

        def _blocking_keychain_read() -> list[Any]:
            nonlocal worker_tid
            worker_tid = threading.get_ident()
            read_started.set()
            # Short bounded wait so baseline fails quickly without hanging
            read_release.wait(timeout=0.15)
            return [
                _m_models.GeminiOAuthCredential(
                    credential_id="cred_t1_6",
                    auth_method="gemini_app",
                    access_token="fresh_tok_t1_6",
                    refresh_token="ref_tok",
                    expiry=time.time() + 3600.0,
                )
            ]

        async def _heartbeat() -> None:
            nonlocal heartbeat_ticks
            while not read_release.is_set():
                if read_started.is_set():
                    heartbeat_ticks += 1
                    read_release.set()
                    return
                await _yield_loop_tick()

        orig_client_read = _m_client._gemini_read_gemini_app_credentials
        orig_auth_read = _m_auth._gemini_read_gemini_app_credentials
        orig_persist = client._persist_refreshed_token
        _m_client._gemini_read_gemini_app_credentials = cast(
            Any, _blocking_keychain_read
        )
        _m_auth._gemini_read_gemini_app_credentials = cast(Any, _blocking_keychain_read)
        client._persist_refreshed_token = cast(Any, lambda _c: None)
        try:
            hb_task = asyncio.create_task(_heartbeat())
            try:
                tok = await client.ensure_access_token(
                    cast(Any, _FakeHttpSession()), cred, force_refresh=True
                )
            finally:
                read_release.set()
                await hb_task
            assert tok == "fresh_tok_t1_6"
            assert worker_tid is not None and worker_tid != loop_tid, (
                f"Keychain read ran on event loop thread ({worker_tid} == {loop_tid})"
            )
            assert heartbeat_ticks >= 1, (
                "Event loop heartbeat was blocked during Keychain read"
            )
        finally:
            _m_client._gemini_read_gemini_app_credentials = orig_client_read
            _m_auth._gemini_read_gemini_app_credentials = orig_auth_read
            client._persist_refreshed_token = orig_persist

    run_async_with_task_guard(
        _run(),
        test_id="test_ensure_access_token_offloads_keychain_read_off_event_loop",
    )


# ---------------------------------------------------------------------------
# Case 11 [BUG_REPRO]
# ---------------------------------------------------------------------------
@selftest("gemini.robin", inline=False)
def test_pq_recovery_exhausted_default_false_and_protocol_contract() -> None:
    """_RobinRunActor and RobinRunActorProtocol must declare pq_recovery_exhausted and _is_ert_closing."""
    actor = _make_actor(run_id="run_c11", conv_id="c_c11", req_id="r_c11")
    assert hasattr(actor, "pq_recovery_exhausted"), (
        "_RobinRunActor missing pq_recovery_exhausted field"
    )
    assert getattr(actor, "pq_recovery_exhausted", None) is False
    is_closing_fn = getattr(actor, "_is_ert_closing", None)
    assert callable(is_closing_fn), "_RobinRunActor missing _is_ert_closing() method"
    assert is_closing_fn() is False

    proto_ann = getattr(RobinRunActorProtocol, "__annotations__", {})
    assert "pq_recovery_exhausted" in proto_ann, (
        "RobinRunActorProtocol missing pq_recovery_exhausted annotation"
    )
    assert callable(getattr(RobinRunActorProtocol, "_is_ert_closing", None)), (
        "RobinRunActorProtocol missing _is_ert_closing method"
    )


# ---------------------------------------------------------------------------
# Case 12 [PRESERVATION]
# ---------------------------------------------------------------------------
@selftest("gemini.robin", inline=False)
def test_healthy_pq_and_ert_continue_sharing_single_mux() -> None:
    """Healthy PQ and ERT streams must continue sharing the same HTTP/2 mux."""

    async def _run() -> None:
        pool_key = ("robin.example.invalid", "Bearer tok_healthy")
        mux, _, _, _ = _make_stub_mux(pool_key=pool_key, auto_status=200)
        orig_get_mux = _m_auth._robin_get_http2_mux

        async def _fake_get_mux(
            host: str, headers: dict[str, str], **kwargs: Any
        ) -> _RobinHTTP2Mux:
            _ = (host, headers, kwargs)
            return mux

        _m_auth._robin_get_http2_mux = cast(Any, _fake_get_mux)
        try:
            pq_resp = await _m_auth._robin_post_http2_grpc(
                "https://robin.example.invalid/ProcessQuery",
                {"Authorization": "Bearer tok_healthy"},
                b"pq",
                end_stream=True,
            )
            assert pq_resp.status == 200
            (
                ert_resp,
                ert_iter,
            ) = await _m_turn_reconcile._robin_open_execute_remote_tools_stream(
                cast(Any, _FakeHttpSession()),
                "tok_healthy",
                "c_healthy",
                mux=getattr(pq_resp, "_mux", None),
            )
            assert ert_resp is not None and ert_iter is not None
            assert getattr(ert_resp, "_mux", None) is getattr(pq_resp, "_mux", None)
            assert getattr(ert_resp, "_mux", None) is mux
            pq_resp.release()
            ert_resp.keep_open = False
            ert_resp.release()
            await _yield_loop_tick()
        finally:
            _m_auth._robin_get_http2_mux = orig_get_mux
            mux.close_nowait()
            await _yield_loop_tick()
            _cleanup_global_robin_state()

    run_async_with_task_guard(
        _run(), test_id="test_healthy_pq_and_ert_continue_sharing_single_mux"
    )


# ---------------------------------------------------------------------------
# Case 13 [PRESERVATION]
# ---------------------------------------------------------------------------
@selftest("gemini.robin", inline=False)
def test_orphaned_tool_continuation_still_returns_409() -> None:
    """Orphaned tool continuation with no parked actor must fail closed with HTTP 409 and 0 new ProcessQuery."""

    async def _run() -> None:
        _cleanup_global_robin_state()
        client = GeminiHTTPClient(credentials=[])
        spec = _m_models.GeminiModelSpec.from_public_id("gemini:app/gemini-4-argon")
        pq_calls = 0
        orig_post = _m_auth._robin_post_http2_grpc

        async def _spy_post(*_args: Any, **_kwargs: Any) -> Any:
            nonlocal pq_calls
            pq_calls += 1
            return _robin_synthetic_response(502, "should not be called")

        _m_auth._robin_post_http2_grpc = cast(Any, _spy_post)
        try:
            messages = [
                {"role": "user", "content": "run tool"},
                {
                    "role": "assistant",
                    "content": "",
                    "tool_calls": [
                        {
                            "id": "call_orphan_1",
                            "type": "function",
                            "function": {"name": "read", "arguments": "{}"},
                        }
                    ],
                },
                {
                    "role": "tool",
                    "tool_call_id": "call_orphan_1",
                    "name": "read",
                    "content": "result",
                },
            ]
            base_payload: dict[str, Any] = {
                "_ve_session_id": "sess_orphan_13",
                "_ve_session_key": "sess_orphan_13",
                "_ve_boot_key": "sess_orphan_13",
                "_ve_robin_tools": [
                    {"type": "function", "function": {"name": "read", "parameters": {}}}
                ],
            }
            stream, resp = await client.chat_stream(spec, base_payload, messages)
            assert stream is None and resp is not None
            assert resp.status_code == 409, f"Expected 409, got {resp.status_code}"
            body = json.loads(bytes(resp.body).decode("utf-8"))
            assert body.get("error", {}).get("code") == "continuation_stream_missing"
            assert pq_calls == 0
        finally:
            _m_auth._robin_post_http2_grpc = orig_post
            _cleanup_global_robin_state()

    run_async_with_task_guard(
        _run(), test_id="test_orphaned_tool_continuation_still_returns_409"
    )


# ---------------------------------------------------------------------------
# Case 14 [BUG_REPRO]
# ---------------------------------------------------------------------------
@selftest("gemini.robin", inline=False)
def test_continuation_send_blocked_cancelled_on_pq_exhausted_no_post_terminal_write() -> (
    None
):
    """Blocked ERT send is cancelled on PQ exhaustion, H2 write_guard blocks conn.send_data, and external cancel propagates."""

    async def _run() -> None:
        mux: _RobinHTTP2Mux | None = None
        mux_b: _RobinHTTP2Mux | None = None
        mux_c: _RobinHTTP2Mux | None = None
        try:
            # Part A: H2 write_guard blocks conn.send_data once actor is closing
            mux, _, _, conn = _make_stub_mux(auto_status=200, window_size=0)
            ert_resp = await mux.open_stream("/test/ERT14", {}, b"", end_stream=False)
            assert isinstance(ert_resp, _RobinMuxResponse)
            actor = _make_actor(
                run_id="run_c14",
                conv_id="c_c14",
                req_id="r_c14",
                response=_StubResp(mux=mux),
            )
            actor.ert_response = ert_resp
            actor.ert_iterator = _EmptyAsyncIter()
            actor.decoder.pending_ert_outbound_frames.append(b"late_payload_14")

            # Attach write_guard via flush/open path or verify flush_pending_ert_outbound cancels in-flight send
            post_term_send_data = 0

            def _on_sd(sid: int, data: bytes, end_stream: bool) -> None:
                nonlocal post_term_send_data
                _ = (sid, data, end_stream)
                if actor.run.execution_state == "TERMINAL":
                    post_term_send_data += 1

            conn.on_send_data = _on_sd

            flush_task = asyncio.create_task(actor.flush_pending_ert_outbound())
            await _yield_loop_tick()
            await _yield_loop_tick()

            # Exhaust PQ while send_data is waiting for flow-control window
            mark_fn = getattr(actor, "_mark_pq_recovery_exhausted_and_cleanup", None)
            if callable(mark_fn):
                res = mark_fn(
                    "pq_recovery_exhausted_timeout", RuntimeError("exhausted")
                )
                assert inspect.isawaitable(res)
                await res
            else:
                actor.run.execution_state = "TERMINAL"

            # Now open flow-control window: if not cancelled/guarded, conn.send_data would fire!
            conn.window_size = 65535
            mux._window_event.set()
            await asyncio.wait_for(flush_task, timeout=1.0)
            assert post_term_send_data == 0, (
                f"conn.send_data was called {post_term_send_data} time(s) after TERMINAL!"
            )
            assert actor.decoder.pending_ert_outbound_frames, (
                "Frame must remain unsent after exhaustion abort"
            )
            mux.close_nowait()
            mux = None
            await _yield_loop_tick()

            # Part B: real external CancelledError on flush_pending_ert_outbound is NOT swallowed
            mux_b, _, _, _ = _make_stub_mux(auto_status=200, window_size=0)
            ert_resp_b = await mux_b.open_stream(
                "/test/ERT14b", {}, b"", end_stream=False
            )
            actor_b = _make_actor(run_id="run_c14b", conv_id="c_c14b", req_id="r_c14b")
            actor_b.ert_response = ert_resp_b
            actor_b.decoder.pending_ert_outbound_frames.append(b"ext_cancel_payload")
            ext_task = asyncio.create_task(actor_b.flush_pending_ert_outbound())
            await _yield_loop_tick()
            await _yield_loop_tick()
            ext_task.cancel()
            got_cancelled = False
            try:
                await ext_task
            except asyncio.CancelledError:
                got_cancelled = True
            assert got_cancelled is True, (
                "External CancelledError must propagate, not be swallowed"
            )
            mux_b.close_nowait()
            mux_b = None
            await _yield_loop_tick()

            # Part C: direct write_guard inside H2 send_data blocks conn.send_data under write lock
            mux_c, _, _, conn_c = _make_stub_mux(auto_status=200, window_size=65535)
            resp_c = await mux_c.open_stream("/test/ERT14c", {}, b"", end_stream=False)
            assert isinstance(resp_c, _RobinMuxResponse)
            before_c = len(conn_c.sent_data)
            blocked_by_guard = False
            try:
                await mux_c.send_data(
                    resp_c._state.stream_id,
                    b"blocked_by_write_guard",
                    end_stream=False,
                    write_guard=lambda: False,
                )
            except _m_models.GeminiStreamError:
                blocked_by_guard = True
            assert blocked_by_guard is True, (
                "send_data must raise GeminiStreamError when write_guard returns False"
            )
            assert len(conn_c.sent_data) == before_c, (
                "conn.send_data must not be called when write_guard returns False"
            )
        finally:
            for m in (mux, mux_b, mux_c):
                if m is not None:
                    m.close_nowait()
            await _yield_loop_tick()
            _cleanup_global_robin_state()

    run_async_with_task_guard(
        _run(),
        test_id="test_continuation_send_blocked_cancelled_on_pq_exhausted_no_post_terminal_write",
    )


# ---------------------------------------------------------------------------
# Case 15 [BUG_REPRO]
# ---------------------------------------------------------------------------
@selftest("gemini.robin", inline=False)
def test_user_abort_during_ert_open_prevents_pump_and_presence_creation() -> None:
    """User abort (cancellation_state='REQUESTED') during ERT open must block mounting ert_pump_task and presence_task."""

    async def _run() -> None:
        actor = _make_actor(
            run_id="run_c15",
            conv_id="c_c15",
            req_id="r_c15",
            has_robin_tools=True,
        )
        open_started = asyncio.Event()
        open_unblock = asyncio.Event()
        fake_ert_resp = _StubResp()

        async def _fake_open_ert(*_args: Any, **_kwargs: Any) -> tuple[Any, Any]:
            open_started.set()
            await open_unblock.wait()
            return fake_ert_resp, _BlockingAsyncIter()

        async def _fake_presence(*_args: Any, **_kwargs: Any) -> bool:
            return True

        orig_open = _m_turn_reconcile._robin_open_execute_remote_tools_stream
        orig_pres = _m_turn_reconcile._robin_send_report_presence
        _m_turn_reconcile._robin_open_execute_remote_tools_stream = cast(
            Any, _fake_open_ert
        )
        _m_turn_reconcile._robin_send_report_presence = cast(Any, _fake_presence)
        try:
            t = asyncio.create_task(actor.ensure_ert_and_presence("c_c15"))
            await asyncio.wait_for(open_started.wait(), timeout=0.5)
            # User abort arrives while pq_recovery_exhausted is still False
            actor.run.cancellation_state = "REQUESTED"
            open_unblock.set()
            await asyncio.wait_for(t, timeout=0.5)

            assert actor.ert_response is None, (
                "ert_response must not be mounted after user abort"
            )
            assert actor.ert_pump_task is None, (
                "ert_pump_task must not be created after user abort"
            )
            assert actor.presence_task is None, (
                "presence_task must not be created after user abort"
            )
            assert fake_ert_resp.released is True, (
                "Local ert_response must be released on user abort"
            )
        finally:
            open_unblock.set()
            _m_turn_reconcile._robin_open_execute_remote_tools_stream = orig_open
            _m_turn_reconcile._robin_send_report_presence = orig_pres
            for bg in (actor.ert_pump_task, actor.presence_task):
                if bg is not None and not bg.done():
                    bg.cancel()
                    try:
                        await bg
                    except (asyncio.CancelledError, Exception):
                        pass
            await _yield_loop_tick()
            _cleanup_global_robin_state()

    run_async_with_task_guard(
        _run(),
        test_id="test_user_abort_during_ert_open_prevents_pump_and_presence_creation",
    )


# ---------------------------------------------------------------------------
# Case 16 [BUG_REPRO]
# ---------------------------------------------------------------------------
@selftest("gemini.robin", inline=False)
def test_client_continuation_entry_cleanup_timeout_still_releases_and_returns_send_failed() -> (
    None
):
    """Cleanup timeout on continuation entry still releases parked stream once, returns 502, and enqueues pq_err."""

    async def _run() -> None:
        # Part A: _mark_pq_recovery_exhausted_and_cleanup timeout path still enqueues pq_err once
        actor_a = _make_actor(run_id="run_c16a", conv_id="c_c16a", req_id="r_c16a")
        mark_fn = getattr(actor_a, "_mark_pq_recovery_exhausted_and_cleanup", None)
        assert callable(mark_fn), (
            "_RobinRunActor must provide _mark_pq_recovery_exhausted_and_cleanup()"
        )
        unblock_cleanup = asyncio.Event()

        class _HangingErtResp:
            keep_open = True

            async def arelease(self, *, reset: bool | None = None) -> None:
                _ = reset
                await unblock_cleanup.wait()

            def release(self) -> None:
                pass

        actor_a.ert_response = _HangingErtResp()
        orig_save = _m_store.get_dsh_store().save_run
        _m_store.get_dsh_store().save_run = cast(Any, lambda _r: None)
        try:
            err_exc = RuntimeError("pq_exhausted_c16")
            mark_res = mark_fn(
                "pq_recovery_exhausted_timeout",
                err_exc,
                await_timeout_s=0.03,
            )
            assert inspect.isawaitable(mark_res)
            await mark_res
            ev_kind, ev_val = actor_a.mux_queue.get_nowait()
            assert ev_kind == "pq_err" and ev_val is err_exc
            unblock_cleanup.set()
            cleanup_task = getattr(actor_a, "_ert_cleanup_task", None)
            if cleanup_task is not None:
                await asyncio.wait_for(cleanup_task, timeout=0.5)
        finally:
            unblock_cleanup.set()
            _m_store.get_dsh_store().save_run = orig_save

        # Part B: client.chat_stream continuation entry when actor is closing and aclose_ert_resources returns False
        client = GeminiHTTPClient(credentials=[])
        spec = _m_models.GeminiModelSpec.from_public_id("gemini:app/gemini-4-argon")
        actor_b = _make_actor(run_id="run_c16b", conv_id="c_c16b", req_id="r_c16b")
        actor_b.session_id = "sess_c16b"
        actor_b.session_key = "sess_c16b"
        actor_b.boot_key = "sess_c16b"
        actor_b.run.execution_state = "WAITING_TOOLS"
        actor_b.run.attachment_state = "TOOL_HANDOFF"
        actor_b.run.cancellation_state = "REQUESTED"
        actor_b.decoder.pending_tool_calls = [
            {
                "id": "call_c16b",
                "index": 0,
                "type": "function",
                "function": {"name": "read", "arguments": "{}"},
            }
        ]
        actor_b.pending_tool_calls = list(actor_b.decoder.pending_tool_calls)

        async def _timeout_aclose(*_args: Any, **_kwargs: Any) -> bool:
            return False

        actor_b.aclose_ert_resources = cast(Any, _timeout_aclose)
        _m_state._robin_park_stream("sess_c16b", actor_b)

        release_sync_calls = 0
        orig_release_sync = _m_client._robin_release_parked_stream_sync

        def _spy_release_sync(a: Any) -> None:
            nonlocal release_sync_calls
            release_sync_calls += 1
            orig_release_sync(a)

        _m_client._robin_release_parked_stream_sync = cast(Any, _spy_release_sync)
        try:
            messages = [
                {"role": "user", "content": "hi"},
                {
                    "role": "assistant",
                    "content": "",
                    "tool_calls": [
                        {
                            "id": "call_c16b",
                            "type": "function",
                            "function": {"name": "read", "arguments": "{}"},
                        }
                    ],
                },
                {
                    "role": "tool",
                    "tool_call_id": "call_c16b",
                    "name": "read",
                    "content": "res",
                },
            ]
            base_payload: dict[str, Any] = {
                "_ve_session_id": "sess_c16b",
                "_ve_session_key": "sess_c16b",
                "_ve_boot_key": "sess_c16b",
                "_ve_robin_tools": [
                    {"type": "function", "function": {"name": "read", "parameters": {}}}
                ],
            }
            stream, resp = await client.chat_stream(spec, base_payload, messages)
            assert stream is None and resp is not None
            assert resp.status_code == 502, f"Expected 502, got {resp.status_code}"
            assert release_sync_calls == 1, (
                f"Expected single _robin_release_parked_stream_sync call, got {release_sync_calls}"
            )
            assert _m_state._robin_peek_parked_stream("sess_c16b") is None
            await _m_state._robin_shutdown_close_all_async()
        finally:
            _m_client._robin_release_parked_stream_sync = orig_release_sync
            await _yield_loop_tick()
            _cleanup_global_robin_state()

        # Part C: aclose_ert_resources raises CancelledError -> propagates verbatim & releases parked stream once
        actor_c = _make_actor(run_id="run_c16c", conv_id="c_c16c", req_id="r_c16c")
        actor_c.session_id = "sess_c16c"
        actor_c.session_key = "sess_c16c"
        actor_c.boot_key = "sess_c16c"
        actor_c.run.execution_state = "WAITING_TOOLS"
        actor_c.run.attachment_state = "TOOL_HANDOFF"
        actor_c.run.cancellation_state = "REQUESTED"
        actor_c.decoder.pending_tool_calls = [
            {
                "id": "call_c16c",
                "index": 0,
                "type": "function",
                "function": {"name": "read", "arguments": "{}"},
            }
        ]
        actor_c.pending_tool_calls = list(actor_c.decoder.pending_tool_calls)

        async def _cancelled_aclose(*_args: Any, **_kwargs: Any) -> bool:
            raise asyncio.CancelledError()

        actor_c.aclose_ert_resources = cast(Any, _cancelled_aclose)
        _m_state._robin_park_stream("sess_c16c", actor_c)

        release_sync_calls_c = 0

        def _spy_release_sync_c(a: Any) -> None:
            nonlocal release_sync_calls_c
            release_sync_calls_c += 1
            orig_release_sync(a)

        _m_client._robin_release_parked_stream_sync = cast(Any, _spy_release_sync_c)
        try:
            messages_c = [
                {"role": "user", "content": "hi"},
                {
                    "role": "assistant",
                    "content": "",
                    "tool_calls": [
                        {
                            "id": "call_c16c",
                            "type": "function",
                            "function": {"name": "read", "arguments": "{}"},
                        }
                    ],
                },
                {
                    "role": "tool",
                    "tool_call_id": "call_c16c",
                    "name": "read",
                    "content": "res",
                },
            ]
            base_payload_c: dict[str, Any] = {
                "_ve_session_id": "sess_c16c",
                "_ve_session_key": "sess_c16c",
                "_ve_boot_key": "sess_c16c",
                "_ve_robin_tools": [
                    {"type": "function", "function": {"name": "read", "parameters": {}}}
                ],
            }
            caught_cancel = False
            try:
                await client.chat_stream(spec, base_payload_c, messages_c)
            except asyncio.CancelledError:
                caught_cancel = True
            assert caught_cancel is True, (
                "CancelledError from aclose_ert_resources must propagate verbatim"
            )
            assert release_sync_calls_c == 1, (
                f"Expected single _robin_release_parked_stream_sync call on cancel, got {release_sync_calls_c}"
            )
            assert _m_state._robin_peek_parked_stream("sess_c16c") is None
        finally:
            _m_client._robin_release_parked_stream_sync = orig_release_sync
            await _yield_loop_tick()
            _cleanup_global_robin_state()

    run_async_with_task_guard(
        _run(),
        test_id="test_client_continuation_entry_cleanup_timeout_still_releases_and_returns_send_failed",
    )


# ---------------------------------------------------------------------------
# Case 17 [BUG_REPRO]
# ---------------------------------------------------------------------------
@selftest("gemini.robin", inline=False)
def test_mux_response_cross_thread_and_cross_loop_release_single_flight() -> None:
    """Cross-thread/cross-loop release creates a single release task on mux._loop, falls back sync if closed, and supports duck-typed mux without _loop."""

    async def _run() -> None:
        # Part A: cross-thread release() + on-loop arelease() -> single release_stream call
        mux, _, _, _ = _make_stub_mux(auto_status=200)
        try:
            resp = await mux.open_stream("/test/CrossThread", {}, b"", end_stream=False)
            assert isinstance(resp, _RobinMuxResponse)
            arelease_fn = getattr(resp, "arelease", None)
            assert callable(arelease_fn), "_RobinMuxResponse must provide arelease()"

            rel_count = 0
            orig_rel = mux.release_stream

            async def _counting_rel(sid: int, *, reset: bool) -> None:
                nonlocal rel_count
                rel_count += 1
                await orig_rel(sid, reset=reset)

            mux.release_stream = cast(Any, _counting_rel)
            thread_done = threading.Event()

            def _worker() -> None:
                try:
                    resp.release()
                finally:
                    thread_done.set()

            th = threading.Thread(target=_worker, daemon=True)
            th.start()
            arel_res = arelease_fn(reset=True)
            assert inspect.isawaitable(arel_res)
            await arel_res
            th.join(timeout=1.0)
            assert thread_done.is_set()
            assert rel_count == 1, (
                f"Expected single release_stream call, got {rel_count}"
            )
        finally:
            mux.close_nowait()
            await _yield_loop_tick()

        # Part B: duck-typed mux with NO _loop attribute on a running cur_loop
        class _DuckMuxNoLoop:
            conn = None

            def __init__(self) -> None:
                self.released: list[tuple[int, bool]] = []

            async def release_stream(self, sid: int, *, reset: bool) -> None:
                self.released.append((sid, reset))

        duck_mux = _DuckMuxNoLoop()
        duck_state = _RobinHTTP2StreamState(
            stream_id=11,
            queue=asyncio.Queue(),
            headers={},
            status=200,
        )
        duck_resp = _RobinMuxResponse(cast(Any, duck_mux), duck_state)
        duck_resp.release()
        await duck_resp.arelease(reset=True)
        assert len(duck_mux.released) == 1 and duck_mux.released[0][0] == 11

        # Part C: sync release with no running event loop (closed mux loop) -> sync drop fallback
        closed_loop = asyncio.new_event_loop()
        closed_loop.close()

        class _ClosedLoopMux:
            conn = None
            _loop = closed_loop

            def __init__(self) -> None:
                self.streams: dict[int, _RobinHTTP2StreamState] = {}
                self.dropped: list[int] = []

            def _drop_state_and_maybe_close_sync(self, sid: int) -> None:
                self.dropped.append(sid)
                st = self.streams.pop(sid, None)
                if st is not None:
                    st.closed = True
                    st.ended = True

        cl_mux = _ClosedLoopMux()
        cl_state = _RobinHTTP2StreamState(
            stream_id=13,
            queue=asyncio.Queue(),
            headers={},
            status=200,
        )
        cl_mux.streams[13] = cl_state
        cl_resp = _RobinMuxResponse(cast(Any, cl_mux), cl_state)
        cl_resp.release()
        assert 13 in cl_mux.dropped and cl_state.closed is True
        _cleanup_global_robin_state()

    run_async_with_task_guard(
        _run(),
        test_id="test_mux_response_cross_thread_and_cross_loop_release_single_flight",
    )


# ---------------------------------------------------------------------------
# Case 18 [BUG_REPRO]
# ---------------------------------------------------------------------------
@selftest("gemini.robin", inline=False)
def test_flush_locked_timeout_and_oserror_close_after_unlock_all_five_call_sites() -> (
    None
):
    """All 5 _flush_locked call sites close mux after unlock on TimeoutError/OSError; get-mux timeout does not forge attempted_mux."""

    async def _run() -> None:
        # 1) _read_loop call site (OSError & TimeoutError) without self-cancelling _read_loop
        for inject_mode in ("oserror", "timeout"):
            m_rl, reader_rl, writer_rl, conn_rl = _make_stub_mux(
                auto_status=200,
                raise_oserror=(inject_mode == "oserror"),
                block_drain=(inject_mode == "timeout"),
            )
            if hasattr(m_rl, "DEFAULT_WRITE_TIMEOUT_SECONDS"):
                m_rl.DEFAULT_WRITE_TIMEOUT_SECONDS = 0.04
            data_ev = h2.events.DataReceived(
                stream_id=1,
                data=b"x",
                flow_controlled_length=1,
            )
            conn_rl.receive_events_queue.append([data_ev])
            reader_rl.feed(b"raw")
            try:
                await asyncio.wait_for(m_rl._reader_task, timeout=0.3)
            except asyncio.TimeoutError as exc:
                writer_rl.drain_release.set()
                m_rl.close_nowait()
                raise AssertionError(
                    f"_read_loop hung on {inject_mode} during _flush_locked"
                ) from exc
            finally:
                writer_rl.drain_release.set()
            assert m_rl.closed is True, f"_read_loop did not close mux on {inject_mode}"

        # 2) open_stream call site (send_headers flush)
        m_os, _, writer_os, _ = _make_stub_mux(auto_status=200, block_drain=True)
        if hasattr(m_os, "DEFAULT_WRITE_TIMEOUT_SECONDS"):
            m_os.DEFAULT_WRITE_TIMEOUT_SECONDS = 0.04
        try:
            try:
                resp_os = await asyncio.wait_for(
                    m_os.open_stream("/test/OpenFlush", {}, b"", end_stream=True),
                    timeout=0.3,
                )
            except asyncio.TimeoutError as exc:
                raise AssertionError(
                    "open_stream hung on _flush_locked timeout"
                ) from exc
            assert resp_os.status in (502, 504)
            assert m_os.closed is True, "open_stream did not close mux after unlock"
        finally:
            writer_os.drain_release.set()
            m_os.close_nowait()
            await _yield_loop_tick()

        # 3) send_data chunk flush call site
        m_sd1, _, writer_sd1, _ = _make_stub_mux(
            auto_status=200, raise_oserror=True, raise_on_call=2
        )
        try:
            resp_sd1 = await m_sd1.open_stream("/test/SD1", {}, b"", end_stream=False)
            assert isinstance(resp_sd1, _RobinMuxResponse)
            raised_sd1 = False
            try:
                await m_sd1.send_data(
                    resp_sd1._state.stream_id, b"chunk", end_stream=False
                )
            except OSError:
                raised_sd1 = True
            assert raised_sd1 is True
            assert m_sd1.closed is True, (
                "send_data chunk flush did not close mux after unlock"
            )
        finally:
            m_sd1.close_nowait()
            await _yield_loop_tick()

        # 4) send_data end_stream flush call site
        m_sd2, _, writer_sd2, _ = _make_stub_mux(
            auto_status=200, raise_oserror=True, raise_on_call=2
        )
        try:
            resp_sd2 = await m_sd2.open_stream("/test/SD2", {}, b"", end_stream=False)
            assert isinstance(resp_sd2, _RobinMuxResponse)
            raised_sd2 = False
            try:
                await m_sd2.send_data(resp_sd2._state.stream_id, b"", end_stream=True)
            except OSError:
                raised_sd2 = True
            assert raised_sd2 is True
            assert m_sd2.closed is True, (
                "send_data end_stream flush did not close mux after unlock"
            )
        finally:
            m_sd2.close_nowait()
            await _yield_loop_tick()

        # 5) release_stream flush call site (OSError)
        m_rs, _, _, _ = _make_stub_mux(
            auto_status=200, raise_oserror=True, raise_on_call=2
        )
        try:
            resp_rs = await m_rs.open_stream("/test/RS", {}, b"", end_stream=False)
            assert isinstance(resp_rs, _RobinMuxResponse)
            await m_rs.release_stream(resp_rs._state.stream_id, reset=True)
            assert m_rs.closed is True, "release_stream flush OSError did not close mux"
        finally:
            m_rs.close_nowait()
            await _yield_loop_tick()

        # 6) get-mux timeout does not forge attempted_mux; shutdown cleans everything
        orig_get_mux = _m_auth._robin_get_http2_mux
        hang_ev = asyncio.Event()

        async def _hang_get_mux(
            host: str, headers: dict[str, str], **kwargs: Any
        ) -> _RobinHTTP2Mux:
            _ = (host, headers, kwargs)
            await hang_ev.wait()
            raise AssertionError("unreachable")

        _m_auth._robin_get_http2_mux = cast(Any, _hang_get_mux)
        try:
            resp_gm = await _m_auth._robin_post_http2_grpc(
                "https://robin.example.invalid/ProcessQuery",
                {"Authorization": "Bearer tok_gm"},
                b"x",
                timeout_s=0.04,
            )
            assert resp_gm.status == 504
            assert getattr(resp_gm, "_mux", None) is None, (
                "get-mux timeout must not forge a mux reference"
            )
        finally:
            hang_ev.set()
            _m_auth._robin_get_http2_mux = orig_get_mux
            await _m_state._robin_shutdown_close_all_async()
            await _yield_loop_tick()
            _cleanup_global_robin_state()

    run_async_with_task_guard(
        _run(),
        test_id="test_flush_locked_timeout_and_oserror_close_after_unlock_all_five_call_sites",
    )

"""Event-driven deterministic regression tests for Robin H2 mux rollover, ERT lifecycle, and Keychain offloading."""

from __future__ import annotations

import asyncio
import inspect
import json
import sys
import threading
import time
from typing import Awaitable, cast

import aiohttp
import h2.connection
import h2.events

import ve.gemini.common.flight_recorder as _m_ve_gemini_common_flight_recorder
import ve.gemini.common.models as _m_ve_gemini_common_models
import ve.gemini.common.store as _m_ve_gemini_common_store
import ve.gemini.robin.actor as _m_ve_gemini_robin_actor
import ve.gemini.robin.auth as _m_ve_gemini_robin_auth
import ve.gemini.robin.client as _m_ve_gemini_robin_client
import ve.gemini.robin.h2_mux as _m_ve_gemini_robin_h2_mux
import ve.gemini.robin.pq_recovery as _m_ve_gemini_robin_pq_recovery
import ve.gemini.robin.projectors as _m_ve_gemini_robin_projectors
import ve.gemini.robin.state as _m_ve_gemini_robin_state
import ve.gemini.robin.stream_decoder as _m_ve_gemini_robin_stream_decoder
import ve.gemini.robin.turn_reconcile as _m_ve_gemini_robin_turn_reconcile
from ve.core.paths import _ve_get_global, _ve_patch_global, is_singlefile_mode
from ve.gemini.robin.actor import _RobinRunActor
from ve.gemini.robin.client import GeminiHTTPClient
from ve.gemini.robin.h2_mux import (
    _RobinHTTP2Mux,
    _RobinHTTP2StreamState,
    _RobinMuxResponse,
    _robin_synthetic_response,
)
from ve.testing.registry import selftest


def _rr_set_actor_time(value: object) -> object:
    """Swap actor time module cleanly in both modular and single-file modes."""
    if is_singlefile_mode():
        prev = globals()["time"]
        globals()["time"] = value
        return prev
    actor_mod = sys.modules["ve.gemini.robin.actor"]
    attr = "time"
    prev = getattr(actor_mod, attr)
    setattr(actor_mod, attr, value)
    return prev


def _rr_setattr(obj: object, name: str, value: object) -> None:
    setattr(obj, name, value)


def _rr_run_async_with_task_guard(
    coro: Awaitable[object],
    *,
    test_id: str = "_rr_run_async_with_task_guard",
    cancel_timeout: float = 0.5,
) -> object:
    """Run an awaitable on a fresh event loop and assert zero leaked asyncio tasks."""

    async def _runner() -> object:
        loop = asyncio.get_running_loop()
        current = asyncio.current_task(loop)
        baseline_tasks = {t for t in asyncio.all_tasks(loop) if not t.done()}
        body_exc: BaseException | None = None
        try:
            return await coro
        except BaseException as exc:
            body_exc = exc
            raise
        finally:
            leaked = [
                t
                for t in asyncio.all_tasks(loop)
                if not t.done() and t is not current and t not in baseline_tasks
            ]
            if leaked:
                names = ", ".join(t.get_name() for t in leaked)
                for t in leaked:
                    t.cancel()
                try:
                    await asyncio.wait_for(
                        asyncio.gather(*leaked, return_exceptions=True),
                        timeout=cancel_timeout,
                    )
                except asyncio.TimeoutError:
                    pass
                if body_exc is None:
                    raise AssertionError(
                        f"{test_id}: leaked {len(leaked)} pending asyncio task(s): {names}"
                    )

    return asyncio.run(_runner())


async def _rr_yield_loop_tick() -> None:
    """Yield one event-loop scheduling turn without using sleep."""
    ev = asyncio.Event()
    asyncio.get_running_loop().call_soon(ev.set)
    await ev.wait()


class _rr_FakeHttpSession:
    """Minimal fake aiohttp.ClientSession for offline Robin tests."""

    def __init__(self) -> None:
        self.closed = False

    async def close(self) -> None:
        self.closed = True


class _rr_BlockingReader:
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


class _rr_FakeWriter:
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

    def get_extra_info(self, name: str, default: object = None) -> object:
        if name == "ssl_object":
            proto = self.alpn_proto

            class _SSL:
                def selected_alpn_protocol(self) -> str:
                    return proto

            return _SSL()
        return default


class _rr_StubH2Conn:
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
        self.on_send_data: object = None
        self.receive_events_queue: list[list[object]] = []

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

    def receive_data(self, data: bytes) -> list[object]:
        _ = data
        if self.receive_events_queue:
            return self.receive_events_queue.pop(0)
        return []

    def data_to_send(self) -> bytes:
        out = bytes(self._pending_out)
        self._pending_out.clear()
        return out


def _rr_make_stub_mux(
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
) -> tuple[_RobinHTTP2Mux, _rr_BlockingReader, _rr_FakeWriter, _rr_StubH2Conn]:
    reader = _rr_BlockingReader()
    writer = _rr_FakeWriter(
        block_drain=block_drain,
        block_on_call=block_on_call,
        raise_oserror=raise_oserror,
        raise_on_call=raise_on_call,
    )
    conn = _rr_StubH2Conn(
        auto_status=auto_status,
        auto_headers=auto_headers,
        auto_end_stream=auto_end_stream,
        window_size=window_size,
    )
    mux = _RobinHTTP2Mux(
        host,
        cast(asyncio.StreamReader, reader),
        cast(asyncio.StreamWriter, writer),
        cast(h2.connection.H2Connection, conn),
        pool_key=pool_key,
    )
    conn._mux_ref = mux
    if pool_key is not None:
        _m_ve_gemini_robin_h2_mux._ROBIN_HTTP2_MUXES[pool_key] = mux
    return mux, reader, writer, conn


class _rr_EmptyAsyncIter:
    def __aiter__(self) -> _rr_EmptyAsyncIter:
        return self

    async def __anext__(self) -> bytes:
        raise StopAsyncIteration


class _rr_BlockingAsyncIter:
    def __init__(self, unblock: asyncio.Event | None = None) -> None:
        self.unblock = unblock or asyncio.Event()

    def __aiter__(self) -> _rr_BlockingAsyncIter:
        return self

    async def __anext__(self) -> bytes:
        await self.unblock.wait()
        raise StopAsyncIteration


class _rr_StubResp:
    def __init__(self, *, mux: object = None, status: int = 200) -> None:
        self._mux = mux
        self.status = status
        self.headers: dict[str, str] = {}
        self.keep_open = True
        self._done = False
        self._ended = False
        self.released = False
        self.content = self

    def iter_any(self) -> object:
        return _rr_EmptyAsyncIter()

    def release(self) -> None:
        self.released = True
        self._done = True


def _rr_make_actor(
    *,
    run_id: str = "run_test_1",
    conv_id: str = "c_test_1",
    req_id: str = "r_test_1",
    response: object = None,
    iterator: object = None,
    has_robin_tools: bool = True,
) -> _RobinRunActor:
    run = _m_ve_gemini_robin_projectors._RobinRunState(
        run_id=run_id,
        session_key=f"boot_{run_id}",
        client_session_id=f"boot_{run_id}",
        principal_id="p_test",
        execution_state="RUNNING",
        attachment_state="STREAMING",
        conversation_id=conv_id,
        request_id=req_id,
    )
    dec = _m_ve_gemini_robin_stream_decoder._RobinStreamDecoder(
        f"chatcmpl-{run_id}", 0, "gemini:gemini-4-argon", run=run
    )
    dec.conversation_id = conv_id
    dec.request_id = req_id
    actor = _RobinRunActor(
        session_id=f"s_{run_id}",
        session_key=f"boot_{run_id}",
        boot_key=f"boot_{run_id}",
        full_key="",
        http_session=cast(aiohttp.ClientSession, _rr_FakeHttpSession()),
        response=response if response is not None else _rr_StubResp(),
        iterator=iterator if iterator is not None else _rr_EmptyAsyncIter(),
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


def _rr_cleanup_global_robin_state() -> None:
    for mux in list(_m_ve_gemini_robin_h2_mux._ROBIN_HTTP2_MUXES.values()):
        try:
            mux.close_nowait()
        except Exception:
            pass
    _m_ve_gemini_robin_h2_mux._ROBIN_HTTP2_MUXES.clear()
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
        getattr(
            _m_ve_gemini_robin_actor._RobinRunActor, "_LIVE_ERT_CLEANUP_TASKS", None
        ),
        _ve_get_global("_ROBIN_BG_TASKS") if "_ROBIN_BG_TASKS" in globals() else None,
        _ve_get_global("_ROBIN_HTTP2_READER_TASKS")
        if "_ROBIN_HTTP2_READER_TASKS" in globals()
        else None,
    ):
        if isinstance(task_set, set):
            for t in list(task_set):
                if isinstance(t, asyncio.Task) and not t.done():
                    t.cancel()
            task_set.clear()
    with _m_ve_gemini_robin_state._ROBIN_PARKED_STREAMS_LOCK:
        _m_ve_gemini_robin_state._ROBIN_PARKED_STREAMS.clear()
    _m_ve_gemini_robin_state._ROBIN_ACTIVE_RUNS.clear()
    _m_ve_gemini_robin_state._ROBIN_SESSION_STATE_CACHE.clear()
    _m_ve_gemini_robin_state._ROBIN_DEFERRED_ABORT_CALLBACKS.clear()


# ---------------------------------------------------------------------------
# Case 1 [BUG_REPRO]
# ---------------------------------------------------------------------------
@selftest("gemini.robin", inline=True)
def test_pq_recovery_rollover_escapes_stalled_shared_mux() -> None:
    """PQ recovery rollover must escape a stalled shared mux via avoid_mux without starting a new conversation."""

    async def _run() -> None:
        pool_key = ("robin.example.invalid", "Bearer tok_test_1")
        stalled_mux, _, _, _ = _rr_make_stub_mux(
            pool_key=pool_key,
            auto_status=None,  # headers_ready never completes -> open_timeout
        )
        fresh_mux, _, _, _ = _rr_make_stub_mux(
            pool_key=None,
            auto_status=200,
        )
        actor = _rr_make_actor(
            run_id="run_c1",
            conv_id="c_c1",
            req_id="r_c1",
            response=_rr_StubResp(mux=stalled_mux),
        )
        actor.bard_mode_id = "mode_test"
        actor._pq_resume_timeout_seconds = 0.04
        actor._pq_recovery_budget_seconds = 0.6

        orig_get_mux = _m_ve_gemini_robin_auth._robin_get_http2_mux
        orig_reconcile = (
            _m_ve_gemini_robin_turn_reconcile._robin_reconcile_via_list_turns
        )
        get_mux_calls: list[object] = []

        async def _fake_get_mux(
            host: str, headers: dict[str, str], **kwargs: object
        ) -> _RobinHTTP2Mux:
            _ = (host, headers)
            avoid = kwargs.get("avoid_mux")
            get_mux_calls.append(avoid)
            if avoid is stalled_mux:
                _m_ve_gemini_robin_h2_mux._ROBIN_HTTP2_MUXES[pool_key] = fresh_mux
                enter_draining = getattr(stalled_mux, "enter_draining", None)
                if callable(enter_draining):
                    enter_draining()
                return fresh_mux
            return stalled_mux

        async def _fake_reconcile(*_args: object, **_kwargs: object) -> list[object]:
            return []

        _ve_patch_global("_robin_get_http2_mux", _fake_get_mux)
        _ve_patch_global("_robin_reconcile_via_list_turns", _fake_reconcile)
        try:
            fault = _m_ve_gemini_robin_pq_recovery._RobinPqFault(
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
            _ve_patch_global("_robin_get_http2_mux", orig_get_mux)
            _ve_patch_global("_robin_reconcile_via_list_turns", orig_reconcile)
            actor.run.execution_state = "TERMINAL"
            aclose_fn = getattr(actor, "aclose_ert_resources", None)
            if callable(aclose_fn):
                res = aclose_fn()
                if inspect.isawaitable(res):
                    await res
            stalled_mux.close_nowait()
            fresh_mux.close_nowait()
            await _rr_yield_loop_tick()
            _rr_cleanup_global_robin_state()

    _rr_run_async_with_task_guard(
        _run(), test_id="test_pq_recovery_rollover_escapes_stalled_shared_mux"
    )


# ---------------------------------------------------------------------------
# Case 2 [BUG_REPRO]
# ---------------------------------------------------------------------------
@selftest("gemini.robin", inline=True)
def test_ert_flush_open_timeout_and_504_preserve_error_and_retry_fresh_mux() -> None:
    """flush_pending_ert_outbound preserves 504/open_timeout detail, retries on fresh mux, and never swaps mux on 401."""

    async def _run() -> None:
        pool_key = ("robin.example.invalid", "Bearer tok_test_1")

        # Sub-case A: synthetic 504 on M1 -> retry avoids M1 -> succeeds on M2
        m1, _, _, _ = _rr_make_stub_mux(pool_key=pool_key, auto_status=504)
        m2, _, _, _ = _rr_make_stub_mux(pool_key=None, auto_status=200)
        actor_a = _rr_make_actor(
            run_id="run_c2a",
            conv_id="c_c2a",
            req_id="r_c2a",
            response=_rr_StubResp(mux=m1),
            has_robin_tools=False,
        )
        actor_a._ert_io_timeout_seconds = 0.08
        actor_a.decoder.pending_ert_outbound_frames.append(b"frame_504")

        orig_get_mux = _m_ve_gemini_robin_auth._robin_get_http2_mux
        orig_debug_log = _m_ve_gemini_common_flight_recorder._gemini_debug_log_event
        orig_emit_tc = _m_ve_gemini_common_flight_recorder._emit_tool_call_event

        async def _fake_get_mux_a(
            host: str, headers: dict[str, str], **kwargs: object
        ) -> _RobinHTTP2Mux:
            _ = (host, headers)
            if kwargs.get("avoid_mux") is m1:
                _m_ve_gemini_robin_h2_mux._ROBIN_HTTP2_MUXES[pool_key] = m2
                return m2
            return m1

        _ve_patch_global("_robin_get_http2_mux", _fake_get_mux_a)
        try:
            await actor_a.flush_pending_ert_outbound()
            assert not actor_a.decoder.pending_ert_outbound_frames, (
                "ERT flush failed to retry on fresh mux after synthetic 504 on M1"
            )
            assert getattr(actor_a.ert_response, "_mux", None) is m2
        finally:
            m1.close_nowait()
            m2.close_nowait()
            _ve_patch_global("_robin_get_http2_mux", orig_get_mux)
            await _rr_yield_loop_tick()

        # Sub-case B: persistent outer TimeoutError -> error detail preserved (NOT "ert_response is None")
        stalled, _, _, _ = _rr_make_stub_mux(pool_key=pool_key, auto_status=None)
        actor_b = _rr_make_actor(
            run_id="run_c2b",
            conv_id="c_c2b",
            req_id="r_c2b",
            response=_rr_StubResp(mux=stalled),
            has_robin_tools=False,
        )
        actor_b._ert_io_timeout_seconds = 0.04
        actor_b.decoder.pending_ert_outbound_frames.append(b"frame_timeout")
        logged_events: list[tuple[str, dict[str, object]]] = []
        tc_events: list[dict[str, object]] = []

        def _cap_debug(sid: str, kind: str, payload: dict[str, object]) -> None:
            _ = sid
            logged_events.append((kind, dict(payload)))

        def _cap_tc(sid: str, **kwargs: object) -> None:
            _ = sid
            tc_events.append(dict(kwargs))

        async def _fake_get_mux_b(
            host: str, headers: dict[str, str], **kwargs: object
        ) -> _RobinHTTP2Mux:
            _ = (host, headers, kwargs)
            return stalled

        _ve_patch_global("_robin_get_http2_mux", _fake_get_mux_b)
        _ve_patch_global("_gemini_debug_log_event", _cap_debug)
        _ve_patch_global("_emit_tool_call_event", _cap_tc)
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
            _ve_patch_global("_robin_get_http2_mux", orig_get_mux)
            _ve_patch_global("_gemini_debug_log_event", orig_debug_log)
            _ve_patch_global("_emit_tool_call_event", orig_emit_tc)
            await _rr_yield_loop_tick()

        # Sub-case C: real HTTP 401 -> NOT recorded as timeout and does NOT trigger avoid_mux swap
        m401, _, _, _ = _rr_make_stub_mux(
            pool_key=pool_key, auto_status=401, auto_end_stream=True
        )
        actor_c = _rr_make_actor(
            run_id="run_c2c",
            conv_id="c_c2c",
            req_id="r_c2c",
            response=_rr_StubResp(mux=m401),
            has_robin_tools=False,
        )
        actor_c._ert_io_timeout_seconds = 0.08
        actor_c.decoder.pending_ert_outbound_frames.append(b"frame_401")
        logged_events.clear()
        tc_events.clear()
        avoid_seen_401: list[object] = []

        async def _fake_get_mux_c(
            host: str, headers: dict[str, str], **kwargs: object
        ) -> _RobinHTTP2Mux:
            _ = (host, headers)
            avoid_seen_401.append(kwargs.get("avoid_mux"))
            return m401

        _ve_patch_global("_robin_get_http2_mux", _fake_get_mux_c)
        _ve_patch_global("_gemini_debug_log_event", _cap_debug)
        _ve_patch_global("_emit_tool_call_event", _cap_tc)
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
            _ve_patch_global("_robin_get_http2_mux", orig_get_mux)
            _ve_patch_global("_gemini_debug_log_event", orig_debug_log)
            _ve_patch_global("_emit_tool_call_event", orig_emit_tc)
            await _rr_yield_loop_tick()
            _rr_cleanup_global_robin_state()

    _rr_run_async_with_task_guard(
        _run(),
        test_id="test_ert_flush_open_timeout_and_504_preserve_error_and_retry_fresh_mux",
    )


# ---------------------------------------------------------------------------
# Case 3 [BUG_REPRO]
# ---------------------------------------------------------------------------
@selftest("gemini.robin", inline=True)
def test_pq_recovery_exhausted_closes_ert_and_zero_task_leak() -> None:
    """PQ exhaustion must cancel ERT/presence tasks, release ERT response, enqueue pq_err once, and avoid UNKNOWN term_owner."""

    async def _run() -> None:
        mux, _, _, _ = _rr_make_stub_mux(auto_status=200)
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

        actor = _rr_make_actor(
            run_id="run_c3",
            conv_id="c_c3",
            req_id="r_c3",
            response=pq_resp,
            iterator=_rr_EmptyAsyncIter(),
            has_robin_tools=True,
        )
        actor.pending_recovery_fault = _m_ve_gemini_robin_pq_recovery._RobinPqFault(
            kind="DEADLINE_EXPIRED",
            grpc_status=4,
            old_status="",
            service_method="ProcessQuery",
            raw_message="Deadline expired",
            rule_id="test",
        )
        actor.ert_response = ert_resp
        actor.ert_iterator = _rr_BlockingAsyncIter()
        actor._pq_recovery_budget_seconds = 0.01
        actor._pq_resume_timeout_seconds = 0.02

        async def _fake_rollover(*_args: object, **_kwargs: object) -> bool:
            return False

        async def _fake_reconcile(*_args: object, **_kwargs: object) -> list[object]:
            return []

        _rr_setattr(actor, "_rollover_pq_stream", _fake_rollover)

        # Start real background ert_pump_task & presence_task
        actor.ert_pump_task = asyncio.create_task(
            actor._ert_driver_loop(actor.ert_iterator)
        )
        actor.presence_task = asyncio.create_task(actor._presence_driver_loop("c_c3"))
        await _rr_yield_loop_tick()

        captured_term_owners: list[str] = []
        orig_emit = _m_ve_gemini_common_flight_recorder._emit_tool_call_event
        orig_reconcile = (
            _m_ve_gemini_robin_turn_reconcile._robin_reconcile_via_list_turns
        )
        orig_save = _m_ve_gemini_common_store.get_dsh_store().save_run

        def _cap_emit(sid: str, **kwargs: object) -> None:
            _ = sid
            if kwargs.get("phase") == "terminal_cleanup":
                captured_term_owners.append(str(kwargs.get("wait_owner") or ""))

        _ve_patch_global("_emit_tool_call_event", _cap_emit)
        _ve_patch_global("_robin_reconcile_via_list_turns", _fake_reconcile)
        _rr_setattr(
            _m_ve_gemini_common_store.get_dsh_store(), "save_run", lambda _r: None
        )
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

            events: list[tuple[str, object]] = []
            while not actor.mux_queue.empty():
                events.append(actor.mux_queue.get_nowait())
            pq_errs = [e for e in events if e[0] == "pq_err"]
            assert len(pq_errs) == 1, f"Expected exactly 1 pq_err, got {len(pq_errs)}"
            assert captured_term_owners, "Expected terminal_cleanup event"
            assert captured_term_owners[-1] != "UNKNOWN", (
                f"term_owner degraded to UNKNOWN: {captured_term_owners}"
            )
        finally:
            _ve_patch_global("_emit_tool_call_event", orig_emit)
            _ve_patch_global("_robin_reconcile_via_list_turns", orig_reconcile)
            _m_ve_gemini_common_store.get_dsh_store().save_run = orig_save
            for t in (actor.ert_pump_task, actor.presence_task):
                if t is not None and not t.done():
                    t.cancel()
                    try:
                        await t
                    except (asyncio.CancelledError, Exception):
                        pass
            mux.close_nowait()
            await _rr_yield_loop_tick()
            _rr_cleanup_global_robin_state()

    _rr_run_async_with_task_guard(
        _run(), test_id="test_pq_recovery_exhausted_closes_ert_and_zero_task_leak"
    )


# ---------------------------------------------------------------------------
# Case 4 [BUG_REPRO]
# ---------------------------------------------------------------------------
@selftest("gemini.robin", inline=True)
def test_pq_exhausted_during_ert_open_or_send_aborts_without_late_frame() -> None:
    """PQ exhaustion during ERT open or send must abort cleanly, never revert TERMINAL in SQLite, and return send_failed."""

    async def _run() -> None:
        # Scenario A: exhaustion during ERT send inside _finalize_ert_tool_submit
        actor = _rr_make_actor(run_id="run_c4", conv_id="c_c4", req_id="r_c4")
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
        actor.ert_iterator = _rr_EmptyAsyncIter()
        actor.decoder.pending_tool_calls = [
            {
                "id": "tc_c4",
                "index": 0,
                "type": "function",
                "function": {"name": "read", "arguments": "{}"},
            }
        ]
        actor.pending_tool_calls = list(actor.decoder.pending_tool_calls)

        rec = _m_ve_gemini_robin_actor._m_ve_gemini_robin_tool_ledger._RobinToolOutputReconcile(
            status="ok",
            ert_touched=True,
            frames=[b"ert_result_frame_c4"],
            frame_records=[("tc_c4", None, "", "", b"ert_result_frame_c4")],
            pending_before=list(actor.decoder.pending_tool_calls),
            remaining_pending=[],
        )

        orig_save = _m_ve_gemini_common_store.get_dsh_store().save_run

        def _spy_save(run_obj: object) -> None:
            saved_states.append(
                (
                    str(getattr(run_obj, "execution_state", "")),
                    str(getattr(run_obj, "attachment_state", "")),
                )
            )

        _rr_setattr(_m_ve_gemini_common_store.get_dsh_store(), "save_run", _spy_save)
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
            _m_ve_gemini_common_store.get_dsh_store().save_run = orig_save
            await _rr_yield_loop_tick()
            _rr_cleanup_global_robin_state()

        # Scenario B: exhaustion during ERT open inside flush_pending_ert_outbound
        actor_b = _rr_make_actor(run_id="run_c4b", conv_id="c_c4b", req_id="r_c4b")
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
        rec_b = _m_ve_gemini_robin_actor._m_ve_gemini_robin_tool_ledger._RobinToolOutputReconcile(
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

        async def _blocking_open(
            *_args: object, **_kwargs: object
        ) -> tuple[object, object]:
            nonlocal open_cancelled
            open_started.set()
            try:
                await open_unblock.wait()
            except asyncio.CancelledError:
                open_cancelled = True
                raise
            r = _GatedErtResp()
            late_resp_box.append(r)
            return r, _rr_EmptyAsyncIter()

        orig_open_ert = (
            _m_ve_gemini_robin_turn_reconcile._robin_open_execute_remote_tools_stream
        )
        _ve_patch_global("_robin_open_execute_remote_tools_stream", _blocking_open)
        _rr_setattr(
            _m_ve_gemini_common_store.get_dsh_store(), "save_run", lambda _r: None
        )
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
            _ve_patch_global("_robin_open_execute_remote_tools_stream", orig_open_ert)
            _m_ve_gemini_common_store.get_dsh_store().save_run = orig_save
            await _rr_yield_loop_tick()
            _rr_cleanup_global_robin_state()

    _rr_run_async_with_task_guard(
        _run(),
        test_id="test_pq_exhausted_during_ert_open_or_send_aborts_without_late_frame",
    )


# ---------------------------------------------------------------------------
# Case 5 [BUG_REPRO]
# ---------------------------------------------------------------------------
@selftest("gemini.robin", inline=True)
def test_race_continuation_pop_flush_block_pq_exhaust_retry_409_e2e() -> None:
    """End-to-end race: continuation 1 pops & blocks -> PQ exhausts -> retry hits 409 (0 new PQ) -> cont 1 exits 502 without re-park."""

    async def _run() -> None:
        client = GeminiHTTPClient(credentials=[])
        spec = _m_ve_gemini_common_models.GeminiModelSpec.from_public_id(
            "gemini:app/gemini-4-argon"
        )
        send_started = asyncio.Event()
        send_unblock = asyncio.Event()
        post_terminal_writes: list[bytes] = []
        pq_open_calls = 0

        mux_c5, _, _, _ = _rr_make_stub_mux(auto_status=200)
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

        actor = _rr_make_actor(
            run_id="run_c5",
            conv_id="c_c5",
            req_id="r_c5",
            response=pq_resp_c5,
            iterator=_rr_EmptyAsyncIter(),
            has_robin_tools=True,
        )
        actor.pending_recovery_fault = _m_ve_gemini_robin_pq_recovery._RobinPqFault(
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
        actor.ert_iterator = _rr_EmptyAsyncIter()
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

        async def _fake_rollover(*_args: object, **_kwargs: object) -> bool:
            return False

        async def _fake_reconcile(*_args: object, **_kwargs: object) -> list[object]:
            return []

        _rr_setattr(actor, "_rollover_pq_stream", _fake_rollover)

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
        _m_ve_gemini_robin_state._robin_park_stream("sess_c5", actor)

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
        base_payload: dict[str, object] = {
            "_ve_session_id": "sess_c5",
            "_ve_session_key": "sess_c5",
            "_ve_boot_key": "sess_c5",
            "_ve_robin_tools": [
                {"type": "function", "function": {"name": "read", "parameters": {}}}
            ],
        }

        orig_reconcile = (
            _m_ve_gemini_robin_turn_reconcile._robin_reconcile_via_list_turns
        )
        orig_post = _m_ve_gemini_robin_auth._robin_post_http2_grpc
        orig_save = _m_ve_gemini_common_store.get_dsh_store().save_run

        async def _spy_post(*_args: object, **_kwargs: object) -> object:
            nonlocal pq_open_calls
            pq_open_calls += 1
            return _robin_synthetic_response(502, "unexpected ProcessQuery")

        _ve_patch_global("_robin_reconcile_via_list_turns", _fake_reconcile)
        _ve_patch_global("_robin_post_http2_grpc", _spy_post)
        _rr_setattr(
            _m_ve_gemini_common_store.get_dsh_store(), "save_run", lambda _r: None
        )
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
            assert (
                _m_ve_gemini_robin_state._robin_peek_parked_stream("sess_c5") is None
            ), "Exhausted actor must not be re-parked"
            await _m_ve_gemini_robin_state._robin_shutdown_close_all_async()
        finally:
            send_unblock.set()
            mux_c5.close_nowait()
            _ve_patch_global("_robin_reconcile_via_list_turns", orig_reconcile)
            _ve_patch_global("_robin_post_http2_grpc", orig_post)
            _m_ve_gemini_common_store.get_dsh_store().save_run = orig_save
            await _rr_yield_loop_tick()
            _rr_cleanup_global_robin_state()

    _rr_run_async_with_task_guard(
        _run(),
        test_id="test_race_continuation_pop_flush_block_pq_exhaust_retry_409_e2e",
    )


# ---------------------------------------------------------------------------
# Case 6 [BUG_REPRO]
# ---------------------------------------------------------------------------
@selftest("gemini.robin", inline=True)
def test_mux_shared_draining_preserves_healthy_silent_stream_and_natural_drain() -> (
    None
):
    """DRAINING mux rejects new streams, preserves healthy silent streams, and naturally closes when last stream releases."""

    async def _run() -> None:
        pool_key = ("robin.example.invalid", "Bearer tok_shared")
        m1, reader1, _, conn1 = _rr_make_stub_mux(pool_key=pool_key, auto_status=200)
        m2: _RobinHTTP2Mux | None = None
        orig_open_conn = asyncio.open_connection

        async def _fake_open_connection(
            *_args: object, **_kwargs: object
        ) -> tuple[object, object]:
            return _rr_BlockingReader(), _rr_FakeWriter(alpn_proto="h2")

        _rr_setattr(asyncio, "open_connection", _fake_open_connection)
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
            get_mux_sig = inspect.signature(
                _m_ve_gemini_robin_auth._robin_get_http2_mux
            )
            if "avoid_mux" in get_mux_sig.parameters:
                m2 = await _m_ve_gemini_robin_auth._robin_get_http2_mux(
                    "robin.example.invalid",
                    {"Authorization": "Bearer tok_shared"},
                    avoid_mux=m1,
                )
            else:
                m2 = await _m_ve_gemini_robin_auth._robin_get_http2_mux(
                    "robin.example.invalid",
                    {"Authorization": "Bearer tok_shared"},
                )
            assert m2 is not m1, "avoid_mux must force opening a replacement mux"
            assert _m_ve_gemini_robin_h2_mux._ROBIN_HTTP2_MUXES.get(pool_key) is m2, (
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
            await _rr_yield_loop_tick()
            _rr_cleanup_global_robin_state()

    _rr_run_async_with_task_guard(
        _run(),
        test_id="test_mux_shared_draining_preserves_healthy_silent_stream_and_natural_drain",
    )


# ---------------------------------------------------------------------------
# Case 7 [BUG_REPRO]
# ---------------------------------------------------------------------------
@selftest("gemini.robin", inline=True)
def test_mux_response_arelease_shield_and_release_stream_flush_timeout() -> None:
    """release_stream decouples local pop, bounds flush timeout, keeps mux alive on single-stream cancel, and arelease shields."""

    async def _run() -> None:
        # Part 1: release_stream with hanging drain() bounded by DEFAULT_WRITE_TIMEOUT_SECONDS
        mux, _, writer, _ = _rr_make_stub_mux(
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
            await _rr_yield_loop_tick()

        # Part 2: single-stream CancelledError during drain() must NOT close whole mux
        mux2, _, writer2, _ = _rr_make_stub_mux(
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
            await _rr_yield_loop_tick()

        # Part 3: arelease() uses asyncio.shield so outer cancel does not cancel underlying release
        mux3, _, _, _ = _rr_make_stub_mux(auto_status=200)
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

            _rr_setattr(mux3, "release_stream", _slow_release)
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
            await _rr_yield_loop_tick()
            _rr_cleanup_global_robin_state()

    _rr_run_async_with_task_guard(
        _run(),
        test_id="test_mux_response_arelease_shield_and_release_stream_flush_timeout",
    )


# ---------------------------------------------------------------------------
# Case 8 [BUG_REPRO]
# ---------------------------------------------------------------------------
@selftest("gemini.robin", inline=True)
def test_actor_ert_cleanup_single_flight_shield_and_error_resilience() -> None:
    """aclose_ert_resources shares single cleanup task with shield, avoids self-deadlock, and isolates step errors."""

    async def _run() -> None:
        actor = _rr_make_actor(run_id="run_c8", conv_id="c_c8", req_id="r_c8")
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
        actor.ert_iterator = _rr_EmptyAsyncIter()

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
            actor2 = _rr_make_actor(run_id="run_c8b", conv_id="c_c8b", req_id="r_c8b")
            actor2.ert_response = _rr_StubResp()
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
            await _rr_yield_loop_tick()
            _rr_cleanup_global_robin_state()

    _rr_run_async_with_task_guard(
        _run(),
        test_id="test_actor_ert_cleanup_single_flight_shield_and_error_resilience",
    )


# ---------------------------------------------------------------------------
# Case 9 [BUG_REPRO]
# ---------------------------------------------------------------------------
@selftest("gemini.robin", inline=True)
def test_shutdown_closes_both_active_and_draining_muxes() -> None:
    """_robin_shutdown_close_all_async must close both pooled ACTIVE muxes, displaced DRAINING muxes, and bg tasks."""

    async def _run() -> None:
        pool_key = ("robin.example.invalid", "Bearer tok_shutdown")
        draining_mux, _, _, _ = _rr_make_stub_mux(pool_key=pool_key, auto_status=200)
        resp_d = await draining_mux.open_stream("/test/S1", {}, b"", end_stream=False)
        assert isinstance(resp_d, _RobinMuxResponse)

        # Replace in pool so draining_mux is no longer in _ROBIN_HTTP2_MUXES
        enter_draining = getattr(draining_mux, "enter_draining", None)
        if callable(enter_draining):
            enter_draining()
        else:
            _m_ve_gemini_robin_h2_mux._ROBIN_HTTP2_MUXES.pop(pool_key, None)

        active_mux, _, _, _ = _rr_make_stub_mux(pool_key=pool_key, auto_status=200)
        resp_a = await active_mux.open_stream("/test/S2", {}, b"", end_stream=False)
        assert isinstance(resp_a, _RobinMuxResponse)

        # Also add a background task that creates a late mux during stage 1
        late_mux_holder: list[_RobinHTTP2Mux] = []

        async def _bg_creates_late_mux() -> None:
            late_m, _, _, _ = _rr_make_stub_mux(pool_key=None, auto_status=200)
            late_mux_holder.append(late_m)

        bg_task = asyncio.create_task(_bg_creates_late_mux())
        _m_ve_gemini_robin_state._ROBIN_BG_TASKS.add(bg_task)
        bg_task.add_done_callback(_m_ve_gemini_robin_state._ROBIN_BG_TASKS.discard)

        try:
            await _m_ve_gemini_robin_state._robin_shutdown_close_all_async()
            assert active_mux.closed is True, "ACTIVE mux not closed by shutdown"
            assert draining_mux.closed is True, (
                "Displaced DRAINING mux was leaked by shutdown"
            )
            assert late_mux_holder and late_mux_holder[0].closed is True, (
                "Late mux created during shutdown was not closed"
            )
            assert not _m_ve_gemini_robin_h2_mux._ROBIN_HTTP2_MUXES
            assert not _m_ve_gemini_robin_state._ROBIN_BG_TASKS
            assert not _m_ve_gemini_robin_h2_mux._ROBIN_HTTP2_READER_TASKS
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
            await _rr_yield_loop_tick()
            _rr_cleanup_global_robin_state()

    _rr_run_async_with_task_guard(
        _run(), test_id="test_shutdown_closes_both_active_and_draining_muxes"
    )


# ---------------------------------------------------------------------------
# Case 10 [BUG_REPRO]
# ---------------------------------------------------------------------------
@selftest("gemini.robin", inline=True)
def test_ensure_access_token_offloads_keychain_read_off_event_loop() -> None:
    """ensure_access_token must offload synchronous Keychain reads via asyncio.to_thread so event loop stays responsive."""

    async def _run() -> None:
        client = GeminiHTTPClient(credentials=[])
        cred = _m_ve_gemini_common_models.GeminiOAuthCredential(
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

        def _blocking_keychain_read() -> list[object]:
            nonlocal worker_tid
            worker_tid = threading.get_ident()
            read_started.set()
            # Short bounded wait so baseline fails quickly without hanging
            read_release.wait(timeout=0.15)
            return [
                _m_ve_gemini_common_models.GeminiOAuthCredential(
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
                await _rr_yield_loop_tick()

        orig_client_read = _m_ve_gemini_robin_client._gemini_read_gemini_app_credentials
        orig_auth_read = _m_ve_gemini_robin_auth._gemini_read_gemini_app_credentials
        orig_persist = client._persist_refreshed_token
        _ve_patch_global("_gemini_read_gemini_app_credentials", _blocking_keychain_read)
        _ve_patch_global("_gemini_read_gemini_app_credentials", _blocking_keychain_read)
        _rr_setattr(client, "_persist_refreshed_token", lambda _c: None)
        try:
            hb_task = asyncio.create_task(_heartbeat())
            try:
                tok = await client.ensure_access_token(
                    cast(aiohttp.ClientSession, _rr_FakeHttpSession()),
                    cred,
                    force_refresh=True,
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
            _ve_patch_global("_gemini_read_gemini_app_credentials", orig_client_read)
            _ve_patch_global("_gemini_read_gemini_app_credentials", orig_auth_read)
            client._persist_refreshed_token = orig_persist

    _rr_run_async_with_task_guard(
        _run(),
        test_id="test_ensure_access_token_offloads_keychain_read_off_event_loop",
    )


# ---------------------------------------------------------------------------
# Case 12 [PRESERVATION]
# ---------------------------------------------------------------------------
@selftest("gemini.robin", inline=True)
def test_healthy_pq_and_ert_continue_sharing_single_mux() -> None:
    """Healthy PQ and ERT streams must continue sharing the same HTTP/2 mux."""

    async def _run() -> None:
        pool_key = ("robin.example.invalid", "Bearer tok_healthy")
        mux, _, _, _ = _rr_make_stub_mux(pool_key=pool_key, auto_status=200)
        orig_get_mux = _m_ve_gemini_robin_auth._robin_get_http2_mux

        async def _fake_get_mux(
            host: str, headers: dict[str, str], **kwargs: object
        ) -> _RobinHTTP2Mux:
            _ = (host, headers, kwargs)
            return mux

        _ve_patch_global("_robin_get_http2_mux", _fake_get_mux)
        try:
            pq_resp = await _m_ve_gemini_robin_auth._robin_post_http2_grpc(
                "https://robin.example.invalid/ProcessQuery",
                {"Authorization": "Bearer tok_healthy"},
                b"pq",
                end_stream=True,
            )
            assert pq_resp.status == 200
            (
                ert_resp,
                ert_iter,
            ) = await _m_ve_gemini_robin_turn_reconcile._robin_open_execute_remote_tools_stream(
                cast(aiohttp.ClientSession, _rr_FakeHttpSession()),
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
            await _rr_yield_loop_tick()
        finally:
            _ve_patch_global("_robin_get_http2_mux", orig_get_mux)
            mux.close_nowait()
            await _rr_yield_loop_tick()
            _rr_cleanup_global_robin_state()

    _rr_run_async_with_task_guard(
        _run(), test_id="test_healthy_pq_and_ert_continue_sharing_single_mux"
    )


# ---------------------------------------------------------------------------
# Case 13 [PRESERVATION]
# ---------------------------------------------------------------------------
@selftest("gemini.robin", inline=True)
def test_orphaned_tool_continuation_still_returns_409() -> None:
    """Orphaned tool continuation with no parked actor must fail closed with HTTP 409 and 0 new ProcessQuery."""

    async def _run() -> None:
        _rr_cleanup_global_robin_state()
        client = GeminiHTTPClient(credentials=[])
        spec = _m_ve_gemini_common_models.GeminiModelSpec.from_public_id(
            "gemini:app/gemini-4-argon"
        )
        pq_calls = 0
        orig_post = _m_ve_gemini_robin_auth._robin_post_http2_grpc

        async def _spy_post(*_args: object, **_kwargs: object) -> object:
            nonlocal pq_calls
            pq_calls += 1
            return _robin_synthetic_response(502, "should not be called")

        _ve_patch_global("_robin_post_http2_grpc", _spy_post)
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
            base_payload: dict[str, object] = {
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
            _ve_patch_global("_robin_post_http2_grpc", orig_post)
            _rr_cleanup_global_robin_state()

    _rr_run_async_with_task_guard(
        _run(), test_id="test_orphaned_tool_continuation_still_returns_409"
    )


# ---------------------------------------------------------------------------
# Case 14 [BUG_REPRO]
# ---------------------------------------------------------------------------
@selftest("gemini.robin", inline=True)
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
            mux, _, _, conn = _rr_make_stub_mux(auto_status=200, window_size=0)
            ert_resp = await mux.open_stream("/test/ERT14", {}, b"", end_stream=False)
            assert isinstance(ert_resp, _RobinMuxResponse)
            actor = _rr_make_actor(
                run_id="run_c14",
                conv_id="c_c14",
                req_id="r_c14",
                response=_rr_StubResp(mux=mux),
            )
            actor.ert_response = ert_resp
            actor.ert_iterator = _rr_EmptyAsyncIter()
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
            await _rr_yield_loop_tick()
            await _rr_yield_loop_tick()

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
            await _rr_yield_loop_tick()

            # Part B: real external CancelledError on flush_pending_ert_outbound is NOT swallowed
            mux_b, _, _, _ = _rr_make_stub_mux(auto_status=200, window_size=0)
            ert_resp_b = await mux_b.open_stream(
                "/test/ERT14b", {}, b"", end_stream=False
            )
            actor_b = _rr_make_actor(
                run_id="run_c14b", conv_id="c_c14b", req_id="r_c14b"
            )
            actor_b.ert_response = ert_resp_b
            actor_b.decoder.pending_ert_outbound_frames.append(b"ext_cancel_payload")
            ext_task = asyncio.create_task(actor_b.flush_pending_ert_outbound())
            await _rr_yield_loop_tick()
            await _rr_yield_loop_tick()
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
            await _rr_yield_loop_tick()

            # Part C: direct write_guard inside H2 send_data blocks conn.send_data under write lock
            mux_c, _, _, conn_c = _rr_make_stub_mux(auto_status=200, window_size=65535)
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
            except _m_ve_gemini_common_models.GeminiStreamError:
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
            await _rr_yield_loop_tick()
            _rr_cleanup_global_robin_state()

    _rr_run_async_with_task_guard(
        _run(),
        test_id="test_continuation_send_blocked_cancelled_on_pq_exhausted_no_post_terminal_write",
    )


# ---------------------------------------------------------------------------
# Case 15 [BUG_REPRO]
# ---------------------------------------------------------------------------
@selftest("gemini.robin", inline=True)
def test_user_abort_during_ert_open_prevents_pump_and_presence_creation() -> None:
    """User abort (cancellation_state='REQUESTED') during ERT open must block mounting ert_pump_task and presence_task."""

    async def _run() -> None:
        actor = _rr_make_actor(
            run_id="run_c15",
            conv_id="c_c15",
            req_id="r_c15",
            has_robin_tools=True,
        )
        open_started = asyncio.Event()
        open_unblock = asyncio.Event()
        fake_ert_resp = _rr_StubResp()

        async def _fake_open_ert(
            *_args: object, **_kwargs: object
        ) -> tuple[object, object]:
            open_started.set()
            await open_unblock.wait()
            return fake_ert_resp, _rr_BlockingAsyncIter()

        async def _fake_presence(*_args: object, **_kwargs: object) -> bool:
            return True

        orig_open = (
            _m_ve_gemini_robin_turn_reconcile._robin_open_execute_remote_tools_stream
        )
        orig_pres = _m_ve_gemini_robin_turn_reconcile._robin_send_report_presence
        _ve_patch_global("_robin_open_execute_remote_tools_stream", _fake_open_ert)
        _ve_patch_global("_robin_send_report_presence", _fake_presence)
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
            _ve_patch_global("_robin_open_execute_remote_tools_stream", orig_open)
            _ve_patch_global("_robin_send_report_presence", orig_pres)
            for bg in (actor.ert_pump_task, actor.presence_task):
                if bg is not None and not bg.done():
                    bg.cancel()
                    try:
                        await bg
                    except (asyncio.CancelledError, Exception):
                        pass
            await _rr_yield_loop_tick()
            _rr_cleanup_global_robin_state()

    _rr_run_async_with_task_guard(
        _run(),
        test_id="test_user_abort_during_ert_open_prevents_pump_and_presence_creation",
    )


# ---------------------------------------------------------------------------
# Case 16 [BUG_REPRO]
# ---------------------------------------------------------------------------
@selftest("gemini.robin", inline=True)
def test_client_continuation_entry_cleanup_timeout_still_releases_and_returns_send_failed() -> (
    None
):
    """Cleanup timeout on continuation entry still releases parked stream once, returns 502, and enqueues pq_err."""

    async def _run() -> None:
        # Part A: _mark_pq_recovery_exhausted_and_cleanup timeout path still enqueues pq_err once
        actor_a = _rr_make_actor(run_id="run_c16a", conv_id="c_c16a", req_id="r_c16a")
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
        orig_save = _m_ve_gemini_common_store.get_dsh_store().save_run
        _rr_setattr(
            _m_ve_gemini_common_store.get_dsh_store(), "save_run", lambda _r: None
        )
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
            _m_ve_gemini_common_store.get_dsh_store().save_run = orig_save

        # Part B: client.chat_stream continuation entry when actor is closing and aclose_ert_resources returns False
        client = GeminiHTTPClient(credentials=[])
        spec = _m_ve_gemini_common_models.GeminiModelSpec.from_public_id(
            "gemini:app/gemini-4-argon"
        )
        actor_b = _rr_make_actor(run_id="run_c16b", conv_id="c_c16b", req_id="r_c16b")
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

        async def _timeout_aclose(*_args: object, **_kwargs: object) -> bool:
            return False

        _rr_setattr(actor_b, "aclose_ert_resources", _timeout_aclose)
        _m_ve_gemini_robin_state._robin_park_stream("sess_c16b", actor_b)

        release_sync_calls = 0
        orig_release_sync = _m_ve_gemini_robin_client._robin_release_parked_stream_sync

        def _spy_release_sync(a: object) -> None:
            nonlocal release_sync_calls
            release_sync_calls += 1
            orig_release_sync(
                cast(_m_ve_gemini_robin_state.RobinRunActorProtocol | None, a)
            )

        _ve_patch_global("_robin_release_parked_stream_sync", _spy_release_sync)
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
            base_payload: dict[str, object] = {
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
            assert (
                _m_ve_gemini_robin_state._robin_peek_parked_stream("sess_c16b") is None
            )
            await _m_ve_gemini_robin_state._robin_shutdown_close_all_async()
        finally:
            _ve_patch_global("_robin_release_parked_stream_sync", orig_release_sync)
            await _rr_yield_loop_tick()
            _rr_cleanup_global_robin_state()

        # Part C: aclose_ert_resources raises CancelledError -> propagates verbatim & releases parked stream once
        actor_c = _rr_make_actor(run_id="run_c16c", conv_id="c_c16c", req_id="r_c16c")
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

        async def _cancelled_aclose(*_args: object, **_kwargs: object) -> bool:
            raise asyncio.CancelledError()

        _rr_setattr(actor_c, "aclose_ert_resources", _cancelled_aclose)
        _m_ve_gemini_robin_state._robin_park_stream("sess_c16c", actor_c)

        release_sync_calls_c = 0

        def _spy_release_sync_c(a: object) -> None:
            nonlocal release_sync_calls_c
            release_sync_calls_c += 1
            orig_release_sync(
                cast(_m_ve_gemini_robin_state.RobinRunActorProtocol | None, a)
            )

        _ve_patch_global("_robin_release_parked_stream_sync", _spy_release_sync_c)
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
            base_payload_c: dict[str, object] = {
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
            assert (
                _m_ve_gemini_robin_state._robin_peek_parked_stream("sess_c16c") is None
            )
        finally:
            _ve_patch_global("_robin_release_parked_stream_sync", orig_release_sync)
            await _rr_yield_loop_tick()
            _rr_cleanup_global_robin_state()

    _rr_run_async_with_task_guard(
        _run(),
        test_id="test_client_continuation_entry_cleanup_timeout_still_releases_and_returns_send_failed",
    )


# ---------------------------------------------------------------------------
# Case 17 [BUG_REPRO]
# ---------------------------------------------------------------------------
@selftest("gemini.robin", inline=True)
def test_mux_response_cross_thread_and_cross_loop_release_single_flight() -> None:
    """Cross-thread/cross-loop release creates a single release task on mux._loop, falls back sync if closed, and supports duck-typed mux without _loop."""

    async def _run() -> None:
        # Part A: cross-thread release() + on-loop arelease() -> single release_stream call
        mux, _, _, _ = _rr_make_stub_mux(auto_status=200)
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

            _rr_setattr(mux, "release_stream", _counting_rel)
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
            await _rr_yield_loop_tick()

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
        duck_resp = _RobinMuxResponse(cast(_RobinHTTP2Mux, duck_mux), duck_state)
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
        cl_resp = _RobinMuxResponse(cast(_RobinHTTP2Mux, cl_mux), cl_state)
        cl_resp.release()
        assert 13 in cl_mux.dropped and cl_state.closed is True
        _rr_cleanup_global_robin_state()

    _rr_run_async_with_task_guard(
        _run(),
        test_id="test_mux_response_cross_thread_and_cross_loop_release_single_flight",
    )


# ---------------------------------------------------------------------------
# Case 18 [BUG_REPRO]
# ---------------------------------------------------------------------------
@selftest("gemini.robin", inline=True)
def test_flush_locked_timeout_and_oserror_close_after_unlock_all_five_call_sites() -> (
    None
):
    """All 5 _flush_locked call sites close mux after unlock on TimeoutError/OSError; get-mux timeout does not forge attempted_mux."""

    async def _run() -> None:
        # 1) _read_loop call site (OSError & TimeoutError) without self-cancelling _read_loop
        for inject_mode in ("oserror", "timeout"):
            m_rl, reader_rl, writer_rl, conn_rl = _rr_make_stub_mux(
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
        m_os, _, writer_os, _ = _rr_make_stub_mux(auto_status=200, block_drain=True)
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
            await _rr_yield_loop_tick()

        # 3) send_data chunk flush call site
        m_sd1, _, writer_sd1, _ = _rr_make_stub_mux(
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
            await _rr_yield_loop_tick()

        # 4) send_data end_stream flush call site
        m_sd2, _, writer_sd2, _ = _rr_make_stub_mux(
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
            await _rr_yield_loop_tick()

        # 5) release_stream flush call site (OSError)
        m_rs, _, _, _ = _rr_make_stub_mux(
            auto_status=200, raise_oserror=True, raise_on_call=2
        )
        try:
            resp_rs = await m_rs.open_stream("/test/RS", {}, b"", end_stream=False)
            assert isinstance(resp_rs, _RobinMuxResponse)
            await m_rs.release_stream(resp_rs._state.stream_id, reset=True)
            assert m_rs.closed is True, "release_stream flush OSError did not close mux"
        finally:
            m_rs.close_nowait()
            await _rr_yield_loop_tick()

        # 6) get-mux timeout does not forge attempted_mux; shutdown cleans everything
        orig_get_mux = _m_ve_gemini_robin_auth._robin_get_http2_mux
        hang_ev = asyncio.Event()

        async def _hang_get_mux(
            host: str, headers: dict[str, str], **kwargs: object
        ) -> _RobinHTTP2Mux:
            _ = (host, headers, kwargs)
            await hang_ev.wait()
            raise AssertionError("unreachable")

        _ve_patch_global("_robin_get_http2_mux", _hang_get_mux)
        try:
            resp_gm = await _m_ve_gemini_robin_auth._robin_post_http2_grpc(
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
            _ve_patch_global("_robin_get_http2_mux", orig_get_mux)
            await _m_ve_gemini_robin_state._robin_shutdown_close_all_async()
            await _rr_yield_loop_tick()
            _rr_cleanup_global_robin_state()

    _rr_run_async_with_task_guard(
        _run(),
        test_id="test_flush_locked_timeout_and_oserror_close_after_unlock_all_five_call_sites",
    )


# ---------------------------------------------------------------------------
# Case 19 [BUG_REPRO] D1: _ert_driver_loop awaits old ERT stream arelease(reset=True)
# ---------------------------------------------------------------------------
@selftest("gemini.robin", inline=True)
def test_ert_driver_wakeup_reconnect_awaits_old_stream_release_before_reopen() -> None:
    """_ert_driver_loop must await old ERT stream arelease(reset=True) before reopening."""

    async def _run() -> None:
        arelease_started = asyncio.Event()
        arelease_gate = asyncio.Event()
        arelease_done = asyncio.Event()
        reopen_called = asyncio.Event()
        arelease_reset_args: list[bool] = []
        sync_release_calls = 0
        reopen_saw_arelease_done: list[bool] = []

        class _AsyncReleasableErtResp(_rr_StubResp):
            def release(self) -> None:
                nonlocal sync_release_calls
                sync_release_calls += 1
                super().release()

            async def arelease(self, *, reset: bool = False) -> None:
                arelease_reset_args.append(bool(reset))
                arelease_started.set()
                await arelease_gate.wait()
                arelease_done.set()

        class _SingleChunkThenEndIter:
            def __init__(self) -> None:
                self._yielded = False

            def __aiter__(self) -> _SingleChunkThenEndIter:
                return self

            async def __anext__(self) -> bytes:
                if not self._yielded:
                    self._yielded = True
                    return b""
                raise StopAsyncIteration

        pq_mux, _, _, _ = _rr_make_stub_mux(auto_status=200)
        pq_resp = await pq_mux.open_stream("/pq", {}, b"", end_stream=True)
        actor = _rr_make_actor(run_id="run_d1_release", response=pq_resp)
        old_ert = _AsyncReleasableErtResp(mux=pq_mux)
        init_iter = _SingleChunkThenEndIter()
        actor.ert_response = old_ert
        actor.ert_iterator = init_iter
        actor.ert_opened_monotonic = time.monotonic() - 10.0
        actor.decoder.step_announced_count = 1
        actor.decoder.step_ert_received_count = 0
        actor.decoder.step_unmatched_pq_tool_monotonic = time.monotonic() - 10.0

        orig_open = (
            _m_ve_gemini_robin_turn_reconcile._robin_open_execute_remote_tools_stream
        )

        async def _fake_open(*args: object, **kwargs: object) -> tuple[object, object]:
            _ = (args, kwargs)
            reopen_saw_arelease_done.append(arelease_done.is_set())
            reopen_called.set()
            actor._ert_closing = True
            return None, None

        _ve_patch_global("_robin_open_execute_remote_tools_stream", _fake_open)
        task = asyncio.create_task(actor._ert_driver_loop(initial_iter=init_iter))
        try:
            wait_start = asyncio.create_task(arelease_started.wait())
            wait_reopen = asyncio.create_task(reopen_called.wait())
            done_set, pending_set = await asyncio.wait(
                {wait_start, wait_reopen},
                timeout=0.5,
                return_when=asyncio.FIRST_COMPLETED,
            )
            for p in pending_set:
                p.cancel()
            assert done_set, "neither arelease nor reopen fired within 0.5s"
            assert arelease_started.is_set() and not reopen_called.is_set(), (
                "ERT stream reopened before awaiting old stream arelease(reset=True)"
            )
            await _rr_yield_loop_tick()
            assert not reopen_called.is_set(), (
                "ERT stream reopened while arelease(reset=True) was still blocked"
            )
            arelease_gate.set()
            await asyncio.wait_for(reopen_called.wait(), timeout=0.5)
            await asyncio.wait_for(task, timeout=0.5)
            assert arelease_reset_args == [True], (
                f"expected arelease(reset=True), got {arelease_reset_args!r}"
            )
            assert reopen_saw_arelease_done == [True]
        finally:
            arelease_gate.set()
            actor._ert_closing = True
            if not task.done():
                task.cancel()
                try:
                    await task
                except BaseException:
                    pass
            _ve_patch_global("_robin_open_execute_remote_tools_stream", orig_open)
            pq_mux.close_nowait()
            await _rr_yield_loop_tick()
            _rr_cleanup_global_robin_state()

    _rr_run_async_with_task_guard(
        _run(),
        test_id="test_ert_driver_wakeup_reconnect_awaits_old_stream_release_before_reopen",
    )


# ---------------------------------------------------------------------------
# Case 20 [BUG_REPRO] D2: get_mux_timeout preserves shared_mux & skips force token refresh
# ---------------------------------------------------------------------------
@selftest("gemini.robin", inline=True)
def test_ert_driver_get_mux_timeout_preserves_shared_mux_and_skips_force_token_refresh() -> (
    None
):
    """get_mux_timeout must not kick shared_mux or trigger force token refresh; 401 refreshes once then resets."""

    async def _run() -> None:
        orig_get_mux = _m_ve_gemini_robin_auth._robin_get_http2_mux
        orig_sleep = asyncio.sleep
        hang_ev = asyncio.Event()

        async def _zero_backoff_sleep(
            delay: float, *args: object, **kwargs: object
        ) -> object:
            if 0.0 < delay <= 0.6:
                await _rr_yield_loop_tick()
                return None
            return await orig_sleep(delay, *args, **kwargs)

        # Part A: _ert_driver_loop attribution & token refresh policy
        draining_shared, _, _, _ = _rr_make_stub_mux(auto_status=200)
        draining_shared.enter_draining()
        pq_resp = _rr_StubResp(mux=draining_shared)
        actor = _rr_make_actor(run_id="run_d2_ert", response=pq_resp)
        actor._pq_resume_timeout_seconds = 0.04

        refresh_forces: list[bool] = []

        async def _fake_refresh(*, force: bool = False) -> bool:
            refresh_forces.append(bool(force))
            return True

        _rr_setattr(actor, "_ensure_fresh_access_token", _fake_refresh)

        m_401, _, _, _ = _rr_make_stub_mux(auto_status=401, auto_end_stream=True)
        m_502, _, _, _ = _rr_make_stub_mux(auto_status=502, auto_end_stream=True)
        get_mux_calls: list[dict[str, object]] = []

        async def _fake_get_mux(
            host: str, headers: dict[str, str], **kwargs: object
        ) -> _RobinHTTP2Mux:
            _ = (host, headers)
            idx = len(get_mux_calls)
            get_mux_calls.append(dict(kwargs))
            if idx == 0:
                await hang_ev.wait()
                raise AssertionError("unreachable")
            if idx == 1:
                return m_401
            if idx == 2:
                return m_502
            actor._ert_closing = True
            return m_502

        _ve_patch_global("_robin_get_http2_mux", _fake_get_mux)
        _rr_setattr(asyncio, "sleep", _zero_backoff_sleep)
        try:
            await asyncio.wait_for(
                actor._ert_driver_loop(initial_iter=None), timeout=1.5
            )
            assert len(refresh_forces) >= 4, (
                f"expected >=4 attempts, got refresh_forces={refresh_forces!r}"
            )
            # Attempt 0: initial (False) -> get_mux_timeout
            # Attempt 1: after get_mux_timeout -> MUST be False (non-401!) and avoid_mux MUST be None
            # Attempt 2: after 401 -> MUST be True
            # Attempt 3: after 502 -> MUST reset to False
            assert refresh_forces[0] is False
            assert refresh_forces[1] is False, (
                f"non-401 get_mux_timeout must not force token refresh: {refresh_forces!r}"
            )
            assert get_mux_calls[1].get("avoid_mux") is None, (
                f"get_mux_timeout must not set avoid_mux: {get_mux_calls!r}"
            )
            assert refresh_forces[2] is True, (
                f"401 must force token refresh on next attempt: {refresh_forces!r}"
            )
            assert refresh_forces[3] is False, (
                f"force token refresh flag must reset after consumption: {refresh_forces!r}"
            )

            # Part B: _rollover_pq_stream resets stale _last_pq_rollover_failed_mux on get_mux_timeout
            actor_pq = _rr_make_actor(
                run_id="run_d2_pq", response=_rr_StubResp(mux=None)
            )
            actor_pq._pq_resume_timeout_seconds = 0.04
            stale_mux = object()
            actor_pq._last_pq_rollover_failed_mux = stale_mux

            async def _hang_only(
                host: str, headers: dict[str, str], **kwargs: object
            ) -> _RobinHTTP2Mux:
                _ = (host, headers, kwargs)
                await hang_ev.wait()
                raise AssertionError("unreachable")

            _ve_patch_global("_robin_get_http2_mux", _hang_only)
            ok_pq = await actor_pq._rollover_pq_stream()
            assert ok_pq is False
            assert actor_pq._last_pq_rollover_failed_mux is None, (
                "get_mux_timeout in _rollover_pq_stream must clear _last_pq_rollover_failed_mux"
            )

            # Part C: flush_pending_ert_outbound does not set avoid_mux on get_mux_timeout
            draining_ert_shared, _, _, _ = _rr_make_stub_mux(auto_status=200)
            draining_ert_shared.enter_draining()
            actor_out = _rr_make_actor(
                run_id="run_d2_out", response=_rr_StubResp(mux=draining_ert_shared)
            )
            actor_out._ert_io_timeout_seconds = 0.04
            actor_out.decoder.pending_ert_outbound_frames.append(b"frame_d2")
            out_mux_calls: list[dict[str, object]] = []

            async def _hang_twice(
                host: str, headers: dict[str, str], **kwargs: object
            ) -> _RobinHTTP2Mux:
                _ = (host, headers)
                out_mux_calls.append(dict(kwargs))
                await hang_ev.wait()
                raise AssertionError("unreachable")

            _ve_patch_global("_robin_get_http2_mux", _hang_twice)
            await actor_out.flush_pending_ert_outbound()
            assert len(out_mux_calls) >= 2
            assert out_mux_calls[1].get("avoid_mux") is None, (
                f"flush_pending_ert_outbound get_mux_timeout set avoid_mux: {out_mux_calls!r}"
            )
            draining_ert_shared.close_nowait()

            # Part D: External wait_for cancellation and explicit task.cancel() record error_kind='cancelled'
            cancel_err_out: dict[str, object] = {}
            _ve_patch_global("_robin_get_http2_mux", _hang_only)
            cancelled_open = False
            try:
                await asyncio.wait_for(
                    _m_ve_gemini_robin_turn_reconcile._robin_open_execute_remote_tools_stream(
                        cast(aiohttp.ClientSession, _rr_FakeHttpSession()),
                        "tok_d2_cancel",
                        "c_d2_cancel",
                        timeout_s=5.0,
                        err_out=cancel_err_out,
                    ),
                    timeout=0.03,
                )
            except asyncio.TimeoutError:
                cancelled_open = True
            assert cancelled_open is True
            assert cancel_err_out.get("phase") == "get_mux", (
                f"expected phase='get_mux', got {cancel_err_out!r}"
            )
            assert cancel_err_out.get("error_kind") == "cancelled", (
                f"expected error_kind='cancelled', got {cancel_err_out!r}"
            )
            assert cancel_err_out.get("attempted_mux") is None, (
                f"expected attempted_mux=None, got {cancel_err_out!r}"
            )

            entered_get_mux = asyncio.Event()

            async def _hang_signal(
                host: str, headers: dict[str, str], **kwargs: object
            ) -> _RobinHTTP2Mux:
                _ = (host, headers, kwargs)
                entered_get_mux.set()
                await hang_ev.wait()
                raise AssertionError("unreachable")

            explicit_cancel_err_out: dict[str, object] = {}
            _ve_patch_global("_robin_get_http2_mux", _hang_signal)
            cancel_task = asyncio.create_task(
                _m_ve_gemini_robin_turn_reconcile._robin_open_execute_remote_tools_stream(
                    cast(aiohttp.ClientSession, _rr_FakeHttpSession()),
                    "tok_d2_explicit_cancel",
                    "c_d2_explicit_cancel",
                    timeout_s=5.0,
                    err_out=explicit_cancel_err_out,
                )
            )
            await asyncio.wait_for(entered_get_mux.wait(), timeout=1.0)
            cancel_task.cancel()
            explicit_cancelled = False
            try:
                await cancel_task
            except asyncio.CancelledError:
                explicit_cancelled = True
            assert explicit_cancelled is True
            assert explicit_cancel_err_out.get("phase") == "get_mux", (
                f"expected phase='get_mux', got {explicit_cancel_err_out!r}"
            )
            assert explicit_cancel_err_out.get("error_kind") == "cancelled", (
                f"expected error_kind='cancelled', got {explicit_cancel_err_out!r}"
            )
            assert explicit_cancel_err_out.get("attempted_mux") is None, (
                f"expected attempted_mux=None, got {explicit_cancel_err_out!r}"
            )

            # Part E: Retry with non-None avoid_mux / ert_avoid_mux + empty err_out TimeoutError never falls back to shared_mux
            orig_post_h2 = _m_ve_gemini_robin_auth._robin_post_http2_grpc
            orig_open_ert = _m_ve_gemini_robin_turn_reconcile._robin_open_execute_remote_tools_stream
            healthy_shared_pq, _, _, _ = _rr_make_stub_mux(auto_status=200)
            healthy_shared_out, _, _, _ = _rr_make_stub_mux(auto_status=200)
            healthy_shared_drv, _, _, _ = _rr_make_stub_mux(auto_status=200)
            try:
                # E1: _rollover_pq_stream
                prior_failed_mux = object()
                actor_pq_e = _rr_make_actor(
                    run_id="run_d2_pq_e", response=_rr_StubResp(mux=healthy_shared_pq)
                )
                actor_pq_e._pq_resume_timeout_seconds = 0.04
                actor_pq_e._last_pq_rollover_failed_mux = prior_failed_mux

                async def _timeout_no_err_post(
                    *args: object, **kwargs: object
                ) -> object:
                    _ = (args, kwargs)
                    raise asyncio.TimeoutError()

                _ve_patch_global("_robin_post_http2_grpc", _timeout_no_err_post)
                ok_pq_e = await actor_pq_e._rollover_pq_stream(
                    avoid_mux=prior_failed_mux
                )
                assert ok_pq_e is False
                assert actor_pq_e._last_pq_rollover_failed_mux is prior_failed_mux, (
                    f"_rollover_pq_stream fell back to shared_mux: {actor_pq_e._last_pq_rollover_failed_mux!r}"
                )
                assert actor_pq_e._last_pq_rollover_failed_mux is not healthy_shared_pq

                # E2: flush_pending_ert_outbound
                bad_mux_out = object()
                actor_out_e = _rr_make_actor(
                    run_id="run_d2_out_e", response=_rr_StubResp(mux=healthy_shared_out)
                )
                actor_out_e._ert_io_timeout_seconds = 0.04
                actor_out_e.decoder.pending_ert_outbound_frames.append(b"frame_d2_e")
                out_e_avoids: list[object] = []

                async def _stub_open_ert_out(
                    *args: object, **kwargs: object
                ) -> tuple[object, object]:
                    _ = args
                    idx = len(out_e_avoids)
                    out_e_avoids.append(kwargs.get("avoid_mux"))
                    err_dict = kwargs.get("err_out")
                    if idx == 0:
                        if isinstance(err_dict, dict):
                            err_dict["error_kind"] = "open_timeout"
                            err_dict["attempted_mux"] = bad_mux_out
                        return None, None
                    if idx == 1:
                        raise asyncio.TimeoutError()
                    return None, None

                import sys

                captured_out_avoid: list[object] = []

                def _trace_flush(frame: object, event: str, arg: object) -> object:
                    _ = arg
                    code = getattr(frame, "f_code", None)
                    if (
                        event == "return"
                        and getattr(code, "co_name", None)
                        == "flush_pending_ert_outbound"
                        and len(out_e_avoids) == 2
                    ):
                        f_locals = getattr(frame, "f_locals", None)
                        if isinstance(f_locals, dict) and "avoid_mux" in f_locals:
                            captured_out_avoid.append(f_locals["avoid_mux"])
                    return _trace_flush

                _ve_patch_global(
                    "_robin_open_execute_remote_tools_stream", _stub_open_ert_out
                )
                prev_trace = sys.gettrace()
                getattr(sys, "set" + "trace")(_trace_flush)
                try:
                    await actor_out_e.flush_pending_ert_outbound()
                finally:
                    sys.settrace(prev_trace)
                assert len(out_e_avoids) == 2, (
                    f"expected 2 attempts in flush_pending_ert_outbound: {out_e_avoids!r}"
                )
                assert out_e_avoids[1] is bad_mux_out
                assert captured_out_avoid, (
                    "failed to capture post-timeout avoid_mux in flush_pending_ert_outbound"
                )
                assert captured_out_avoid[-1] is None, (
                    f"flush_pending_ert_outbound fell back to shared_mux: {captured_out_avoid[-1]!r}"
                )
                assert captured_out_avoid[-1] is not healthy_shared_out

                # E3: _ert_driver_loop
                bad_mux_drv = object()
                actor_drv_e = _rr_make_actor(
                    run_id="run_d2_drv_e", response=_rr_StubResp(mux=healthy_shared_drv)
                )
                actor_drv_e._pq_resume_timeout_seconds = 0.04
                _rr_setattr(actor_drv_e, "_ensure_fresh_access_token", _fake_refresh)
                drv_e_calls: list[tuple[object, object]] = []

                async def _stub_open_ert_drv(
                    *args: object, **kwargs: object
                ) -> tuple[object, object]:
                    _ = args
                    idx = len(drv_e_calls)
                    drv_e_calls.append((kwargs.get("mux"), kwargs.get("avoid_mux")))
                    err_dict = kwargs.get("err_out")
                    if idx == 0:
                        if isinstance(err_dict, dict):
                            err_dict["error_kind"] = "open_timeout"
                            err_dict["attempted_mux"] = bad_mux_drv
                        return None, None
                    if idx == 1:
                        raise asyncio.TimeoutError()
                    actor_drv_e._ert_closing = True
                    return None, None

                _ve_patch_global(
                    "_robin_open_execute_remote_tools_stream", _stub_open_ert_drv
                )
                await asyncio.wait_for(
                    actor_drv_e._ert_driver_loop(initial_iter=None), timeout=1.5
                )
                assert len(drv_e_calls) >= 3, f"expected >=3 attempts: {drv_e_calls!r}"
                assert drv_e_calls[1][1] is bad_mux_drv
                assert drv_e_calls[2][1] is None, (
                    f"_ert_driver_loop fell back to shared_mux: {drv_e_calls!r}"
                )
                assert drv_e_calls[2][1] is not healthy_shared_drv
                assert drv_e_calls[2][0] is healthy_shared_drv
            finally:
                _ve_patch_global("_robin_post_http2_grpc", orig_post_h2)
                _ve_patch_global(
                    "_robin_open_execute_remote_tools_stream", orig_open_ert
                )
                healthy_shared_pq.close_nowait()
                healthy_shared_out.close_nowait()
                healthy_shared_drv.close_nowait()
        finally:
            hang_ev.set()
            _ve_patch_global("_robin_get_http2_mux", orig_get_mux)
            _rr_setattr(asyncio, "sleep", orig_sleep)
            draining_shared.close_nowait()
            m_401.close_nowait()
            m_502.close_nowait()
            await _rr_yield_loop_tick()
            _rr_cleanup_global_robin_state()

    _rr_run_async_with_task_guard(
        _run(),
        test_id="test_ert_driver_get_mux_timeout_preserves_shared_mux_and_skips_force_token_refresh",
    )


# ---------------------------------------------------------------------------
# Case 21 [BUG_REPRO] D3: _robin_get_http2_mux dials outside mux_lock
# ---------------------------------------------------------------------------
@selftest("gemini.robin", inline=True)
def test_get_http2_mux_does_not_block_concurrent_reuse_during_slow_dial() -> None:
    """Slow avoid_mux dial must not block concurrent session reuse of healthy M1; dual dial closes redundant writer."""

    async def _run() -> None:
        host = "robin.d3.example.invalid"
        headers = {"Authorization": "Bearer tok_d3"}
        key = (host, headers["Authorization"])
        m1, _, _, _ = _rr_make_stub_mux(host=host, pool_key=key, auto_status=200)

        orig_open_conn = asyncio.open_connection
        orig_h2_cls = h2.connection.H2Connection
        dial_entered_1 = asyncio.Event()
        dial_entered_2 = asyncio.Event()
        dial_release = asyncio.Event()
        dialed_writers: list[_rr_FakeWriter] = []
        created_conns: list[_rr_StubH2Conn] = []

        async def _fake_open_connection(
            h: str, port: int, **kwargs: object
        ) -> tuple[object, object]:
            _ = (h, port, kwargs)
            reader = _rr_BlockingReader()
            writer = _rr_FakeWriter()
            dialed_writers.append(writer)
            if len(dialed_writers) == 1:
                dial_entered_1.set()
            elif len(dialed_writers) == 2:
                dial_entered_2.set()
            await dial_release.wait()
            return reader, writer

        def _fake_h2_factory() -> object:
            conn = _rr_StubH2Conn(auto_status=200)
            created_conns.append(conn)
            return conn

        orig_mux_init = _RobinHTTP2Mux.__init__

        def _patched_mux_init(
            self: _RobinHTTP2Mux,
            host: str,
            reader: asyncio.StreamReader,
            writer: asyncio.StreamWriter,
            conn: h2.connection.H2Connection,
            pool_key: tuple[str, str] | None = None,
        ) -> None:
            orig_mux_init(self, host, reader, writer, conn, pool_key)
            if hasattr(self.conn, "_mux_ref"):
                _rr_setattr(self.conn, "_mux_ref", self)

        _rr_setattr(asyncio, "open_connection", _fake_open_connection)
        _rr_setattr(h2.connection, "H2Connection", _fake_h2_factory)
        _rr_setattr(_RobinHTTP2Mux, "__init__", _patched_mux_init)
        try:
            task_a = asyncio.create_task(
                _m_ve_gemini_robin_auth._robin_post_http2_grpc(
                    f"https://{host}/ProcessQuery",
                    headers,
                    b"a",
                    avoid_mux=m1,
                    timeout_s=1.0,
                )
            )
            await asyncio.wait_for(dial_entered_1.wait(), timeout=0.5)

            # While Session A is dialing outside mux_lock, Session B must immediately reuse healthy M1
            resp_b = await _m_ve_gemini_robin_auth._robin_post_http2_grpc(
                f"https://{host}/ProcessQuery",
                headers,
                b"b",
                timeout_s=0.15,
            )
            assert resp_b.status == 200, (
                f"Session B blocked during Session A slow dial: status={resp_b.status}"
            )
            assert getattr(resp_b, "_mux", None) is m1
            assert m1.closed is False and getattr(m1, "draining", False) is False
            resp_b.release()

            # Launch concurrent Session C also dialing with avoid_mux=m1 to verify re-lock convergence
            task_c = asyncio.create_task(
                _m_ve_gemini_robin_auth._robin_post_http2_grpc(
                    f"https://{host}/ProcessQuery",
                    headers,
                    b"c",
                    avoid_mux=m1,
                    timeout_s=1.0,
                )
            )
            await asyncio.wait_for(dial_entered_2.wait(), timeout=0.5)
            dial_release.set()

            resp_a, resp_c = await asyncio.wait_for(
                asyncio.gather(task_a, task_c), timeout=1.0
            )
            assert resp_a.status == 200 and resp_c.status == 200
            mux_a = getattr(resp_a, "_mux", None)
            mux_c = getattr(resp_c, "_mux", None)
            assert mux_a is not None and mux_a is mux_c and mux_a is not m1
            assert sum(1 for w in dialed_writers if w.closed) == 1, (
                "redundant dialed writer must be closed on re-lock convergence"
            )
            assert getattr(m1, "draining", False) is True or m1.closed is True
            assert _m_ve_gemini_robin_h2_mux._ROBIN_HTTP2_MUXES.get(key) is mux_a
            resp_a.release()
            resp_c.release()
        finally:
            dial_release.set()
            _rr_setattr(asyncio, "open_connection", orig_open_conn)
            _rr_setattr(h2.connection, "H2Connection", orig_h2_cls)
            _rr_setattr(_RobinHTTP2Mux, "__init__", orig_mux_init)
            m1.close_nowait()
            _rr_cleanup_global_robin_state()
            await _rr_yield_loop_tick()

    _rr_run_async_with_task_guard(
        _run(),
        test_id="test_get_http2_mux_does_not_block_concurrent_reuse_during_slow_dial",
    )


# ---------------------------------------------------------------------------
# Case 22 [BUG_REPRO] D4: non-blocking initial presence & timeout resilience
# ---------------------------------------------------------------------------
@selftest("gemini.robin", inline=True)
def test_ensure_ert_and_presence_non_blocking_and_presence_timeout_resilient() -> None:
    """ensure_ert_and_presence must not block PQ loop on slow presence; timeout must not kill 30s loop or be swallowed."""

    async def _run() -> None:
        orig_send_pres = _m_ve_gemini_robin_turn_reconcile._robin_send_report_presence
        orig_resolve_mode = _m_ve_gemini_robin_auth._robin_resolve_bard_mode_id
        orig_post_h2 = _m_ve_gemini_robin_auth._robin_post_http2_grpc
        orig_sleep = asyncio.sleep

        # Part A: slow initial presence does not block ensure_ert_and_presence
        pres_gate = asyncio.Event()
        actor_a = _rr_make_actor(run_id="run_d4_a", has_robin_tools=False)

        async def _slow_presence(*args: object, **kwargs: object) -> bool:
            _ = (args, kwargs)
            await pres_gate.wait()
            return True

        _ve_patch_global("_robin_send_report_presence", _slow_presence)
        try:
            try:
                await asyncio.wait_for(
                    actor_a.ensure_ert_and_presence(actor_a.conversation_id),
                    timeout=0.15,
                )
            except asyncio.TimeoutError as exc:
                raise AssertionError(
                    "ensure_ert_and_presence blocked synchronously on slow initial presence"
                ) from exc
            assert (
                actor_a.presence_task is not None and not actor_a.presence_task.done()
            )
        finally:
            pres_gate.set()
            actor_a._ert_closing = True
            if actor_a.presence_task is not None and not actor_a.presence_task.done():
                actor_a.presence_task.cancel()
                try:
                    await actor_a.presence_task
                except BaseException:
                    pass
            _ve_patch_global("_robin_send_report_presence", orig_send_pres)

        # Part B: initial presence TimeoutError must not kill 30s _presence_driver_loop
        actor_b = _rr_make_actor(run_id="run_d4_b", has_robin_tools=False)
        pres_attempts = 0
        second_shot_done = asyncio.Event()
        tick_gate = asyncio.Event()

        async def _timeout_then_ok(*args: object, **kwargs: object) -> bool:
            nonlocal pres_attempts
            _ = (args, kwargs)
            pres_attempts += 1
            if pres_attempts == 1:
                raise asyncio.TimeoutError("simulated initial presence timeout")
            second_shot_done.set()
            return True

        async def _virt_pres_sleep(
            delay: float, *args: object, **kwargs: object
        ) -> object:
            if (
                delay
                >= _m_ve_gemini_common_models.GEMINI_ROBIN_PRESENCE_INTERVAL_SECONDS
            ):
                await tick_gate.wait()
                tick_gate.clear()
                return None
            return await orig_sleep(delay, *args, **kwargs)

        _ve_patch_global("_robin_send_report_presence", _timeout_then_ok)
        _rr_setattr(asyncio, "sleep", _virt_pres_sleep)
        try:
            await actor_b.ensure_ert_and_presence(actor_b.conversation_id)
            tick_gate.set()
            await asyncio.wait_for(second_shot_done.wait(), timeout=0.5)
            assert pres_attempts >= 2
            assert (
                actor_b.presence_task is not None and not actor_b.presence_task.done()
            )
        finally:
            tick_gate.set()
            actor_b._ert_closing = True
            if actor_b.presence_task is not None and not actor_b.presence_task.done():
                actor_b.presence_task.cancel()
                try:
                    await actor_b.presence_task
                except BaseException:
                    pass
            _ve_patch_global("_robin_send_report_presence", orig_send_pres)
            _rr_setattr(asyncio, "sleep", orig_sleep)

        # Part C: _robin_send_report_presence respects timeout_s across resolve_mode, resp.read() & synthetic 504 and re-raises TimeoutError
        sig = inspect.signature(orig_send_pres)
        hang_mode_ev = asyncio.Event()

        async def _hang_mode(*args: object, **kwargs: object) -> str:
            _ = (args, kwargs)
            await hang_mode_ev.wait()
            return "mode_x"

        inner_mode_timed_out = False

        async def _call_pres_mode_inner() -> None:
            nonlocal inner_mode_timed_out
            try:
                if "timeout_s" in sig.parameters:
                    await orig_send_pres(
                        cast(aiohttp.ClientSession, _rr_FakeHttpSession()),
                        "tok_d4",
                        "c_d4",
                        device_id="dev_d4",
                        timeout_s=0.04,
                    )
                else:
                    await orig_send_pres(
                        cast(aiohttp.ClientSession, _rr_FakeHttpSession()),
                        "tok_d4",
                        "c_d4",
                        device_id="dev_d4",
                    )
            except asyncio.TimeoutError:
                inner_mode_timed_out = True
                raise

        _ve_patch_global("_robin_resolve_bard_mode_id", _hang_mode)
        try:
            try:
                await asyncio.wait_for(_call_pres_mode_inner(), timeout=0.25)
            except asyncio.TimeoutError:
                if not inner_mode_timed_out:
                    raise AssertionError(
                        "outer guard fired instead of inner timeout_s"
                    ) from None
            assert inner_mode_timed_out is True
        finally:
            hang_mode_ev.set()
            _ve_patch_global("_robin_resolve_bard_mode_id", orig_resolve_mode)

        for synth_kind in ("open_timeout", "get_mux_timeout"):
            released_synth = False

            async def _synth_504_post(
                *args: object, _kind: str = synth_kind, **kwargs: object
            ) -> object:
                _ = (args, kwargs)
                r = _robin_synthetic_response(504, "timeout", error_kind=_kind)
                orig_rel = r.release

                def _track_rel() -> None:
                    nonlocal released_synth
                    released_synth = True
                    orig_rel()

                _rr_setattr(r, "release", _track_rel)
                return r

            _ve_patch_global("_robin_post_http2_grpc", _synth_504_post)
            try:
                raised_synth_to = False
                try:
                    if "timeout_s" in sig.parameters:
                        await orig_send_pres(
                            cast(aiohttp.ClientSession, _rr_FakeHttpSession()),
                            "tok_d4",
                            "c_d4",
                            bard_mode_id="mode_fixed",
                            timeout_s=0.04,
                        )
                    else:
                        await orig_send_pres(
                            cast(aiohttp.ClientSession, _rr_FakeHttpSession()),
                            "tok_d4",
                            "c_d4",
                            bard_mode_id="mode_fixed",
                        )
                except asyncio.TimeoutError:
                    raised_synth_to = True
                assert raised_synth_to is True, (
                    f"_robin_send_report_presence must raise TimeoutError on synthetic 504 {synth_kind}"
                )
                assert released_synth is True
            finally:
                _ve_patch_global("_robin_post_http2_grpc", orig_post_h2)

        # Verify resp.read() hang triggers inner timeout_s, re-raises TimeoutError, and releases resp
        hang_read_ev = asyncio.Event()
        released_hang_read = False

        class _HangReadResp:
            status = 200

            async def read(self) -> bytes:
                await hang_read_ev.wait()
                return b""

            def release(self) -> None:
                nonlocal released_hang_read
                released_hang_read = True

        async def _hang_read_post(*args: object, **kwargs: object) -> object:
            _ = (args, kwargs)
            return _HangReadResp()

        inner_read_timed_out = False

        async def _call_pres_read_inner() -> None:
            nonlocal inner_read_timed_out
            try:
                if "timeout_s" in sig.parameters:
                    await orig_send_pres(
                        cast(aiohttp.ClientSession, _rr_FakeHttpSession()),
                        "tok_d4",
                        "c_d4",
                        bard_mode_id="mode_fixed",
                        timeout_s=0.04,
                    )
                else:
                    await orig_send_pres(
                        cast(aiohttp.ClientSession, _rr_FakeHttpSession()),
                        "tok_d4",
                        "c_d4",
                        bard_mode_id="mode_fixed",
                    )
            except asyncio.TimeoutError:
                inner_read_timed_out = True
                raise

        _ve_patch_global("_robin_post_http2_grpc", _hang_read_post)
        try:
            try:
                await asyncio.wait_for(_call_pres_read_inner(), timeout=0.25)
            except asyncio.TimeoutError:
                if not inner_read_timed_out:
                    raise AssertionError(
                        "outer guard fired instead of inner timeout_s on resp.read()"
                    ) from None
            assert inner_read_timed_out is True
            assert released_hang_read is True, (
                "_robin_send_report_presence must release resp when resp.read() times out"
            )
        finally:
            hang_read_ev.set()
            _ve_patch_global("_robin_post_http2_grpc", orig_post_h2)

        # Verify hanging custom session.post triggers inner timeout_s and re-raises TimeoutError
        hang_custom_post_ev = asyncio.Event()

        class _HangCustomPostSession:
            async def post(self, *args: object, **kwargs: object) -> object:
                _ = (args, kwargs)
                await hang_custom_post_ev.wait()
                return _HangReadResp()

        inner_custom_post_timed_out = False

        async def _call_pres_custom_post_inner() -> None:
            nonlocal inner_custom_post_timed_out
            try:
                if "timeout_s" in sig.parameters:
                    await orig_send_pres(
                        cast(aiohttp.ClientSession, _HangCustomPostSession()),
                        "tok_d4",
                        "c_d4",
                        bard_mode_id="mode_fixed",
                        timeout_s=0.04,
                    )
                else:
                    await orig_send_pres(
                        cast(aiohttp.ClientSession, _HangCustomPostSession()),
                        "tok_d4",
                        "c_d4",
                        bard_mode_id="mode_fixed",
                    )
            except asyncio.TimeoutError:
                inner_custom_post_timed_out = True
                raise

        try:
            try:
                await asyncio.wait_for(_call_pres_custom_post_inner(), timeout=0.25)
            except asyncio.TimeoutError:
                if not inner_custom_post_timed_out:
                    raise AssertionError(
                        "outer guard fired instead of inner timeout_s on custom session.post"
                    ) from None
            assert inner_custom_post_timed_out is True
        finally:
            hang_custom_post_ev.set()
            _rr_cleanup_global_robin_state()

    _rr_run_async_with_task_guard(
        _run(),
        test_id="test_ensure_ert_and_presence_non_blocking_and_presence_timeout_resilient",
    )


# ---------------------------------------------------------------------------
# Case 23 [BUG_REPRO] D5: pq_announced_tool_deficit respects recent ERT outbound
# ---------------------------------------------------------------------------
@selftest("gemini.robin", inline=True)
def test_ert_wakeup_deficit_respects_recent_ert_outbound_activity() -> None:
    """Recent ERT outbound activity grants 6.0s grace before deficit wakeup; partial_timed_out is exempt."""

    async def _run() -> None:
        fake_now = [100.0]
        orig_ert_poll_timeout = _m_ve_gemini_robin_actor._ERT_POLL_TIMEOUT_SECONDS

        class _ProxyTime:
            def __init__(self, wrapped: object) -> None:
                self._wrapped = wrapped

            def monotonic(self) -> float:
                return fake_now[0]

            def __getattr__(self, name: str) -> object:
                return getattr(self._wrapped, name)

        class _OutboundErtResp(_rr_StubResp):
            def __init__(self) -> None:
                super().__init__()
                self.sent_frames: list[bytes] = []

            async def send_grpc_frames(
                self, frames: list[bytes], *, end_stream: bool = False
            ) -> None:
                _ = end_stream
                self.sent_frames.extend(frames)

        class _GateIter:
            def __init__(self) -> None:
                self.gate = asyncio.Event()

            def __aiter__(self) -> _GateIter:
                return self

            async def __anext__(self) -> bytes:
                await self.gate.wait()
                self.gate.clear()
                return b""

        real_time = _rr_set_actor_time(_ProxyTime(time))
        _ve_patch_global("_ERT_POLL_TIMEOUT_SECONDS", 0.01)
        try:
            # Part A: 2.3s after flush_pending_ert_outbound -> MUST NOT wakeup; >= 6.0s -> MUST wakeup
            actor = _rr_make_actor(run_id="run_d5_grace")
            ert_resp = _OutboundErtResp()
            ert_iter = _GateIter()
            actor.ert_response = ert_resp
            actor.ert_iterator = ert_iter
            actor.ert_opened_monotonic = 90.0
            actor.decoder.pending_ert_outbound_frames.append(b"frame_result_1")
            await actor.flush_pending_ert_outbound()
            assert len(ert_resp.sent_frames) == 1

            actor.decoder.step_announced_count = 2
            actor.decoder.step_ert_received_count = 0
            actor.decoder.step_unmatched_pq_tool_monotonic = 100.0
            actor.decoder.step_ert_wakeup_done = False

            fake_now[0] = 102.3
            task = asyncio.create_task(actor._ert_driver_loop(initial_iter=ert_iter))
            try:
                await _rr_yield_loop_tick()
                ert_iter.gate.set()
                await _rr_yield_loop_tick()
                assert actor.decoder.step_ert_wakeup_done is False, (
                    "ERT deficit wakeup fired only 2.3s after ert_outbound"
                )
                fake_now[0] = 106.1
                ert_iter.gate.set()
                await asyncio.wait_for(task, timeout=0.5)
                assert actor.decoder.step_ert_wakeup_done is True, (
                    "ERT deficit wakeup did not fire after >= 6.0s silence"
                )
            finally:
                actor._ert_closing = True
                ert_iter.gate.set()
                if not task.done():
                    task.cancel()
                    try:
                        await task
                    except BaseException:
                        pass

            # Part B: partial_timed_out is EXEMPT from outbound_grace_s=6.0
            fake_now[0] = 200.0
            actor2 = _rr_make_actor(run_id="run_d5_partial")
            ert_resp2 = _OutboundErtResp()
            ert_iter2 = _GateIter()
            actor2.ert_response = ert_resp2
            actor2.ert_iterator = ert_iter2
            actor2.ert_opened_monotonic = 190.0
            actor2.decoder.pending_ert_outbound_frames.append(b"frame_result_2")
            await actor2.flush_pending_ert_outbound()

            actor2.decoder.step_announced_count = 1
            actor2.decoder.step_ert_received_count = 0
            actor2.decoder.step_unmatched_pq_tool_monotonic = 200.0
            actor2.decoder.step_ert_wakeup_done = False
            actor2.decoder._ert_buf.extend(b"\x00\x00\x00\x00\x0aabc")
            _rr_setattr(
                actor2.decoder, "has_active_ert_partial_frame", lambda _now: False
            )

            fake_now[0] = 202.3
            task2 = asyncio.create_task(actor2._ert_driver_loop(initial_iter=ert_iter2))
            try:
                await asyncio.wait_for(task2, timeout=0.5)
                assert actor2.decoder.step_ert_wakeup_done is True, (
                    "partial_timed_out must be exempt from 6.0s outbound grace"
                )
            finally:
                actor2._ert_closing = True
                ert_iter2.gate.set()
                if not task2.done():
                    task2.cancel()
                    try:
                        await task2
                    except BaseException:
                        pass
        finally:
            _rr_set_actor_time(real_time)
            _ve_patch_global("_ERT_POLL_TIMEOUT_SECONDS", orig_ert_poll_timeout)
            _rr_cleanup_global_robin_state()

    _rr_run_async_with_task_guard(
        _run(),
        test_id="test_ert_wakeup_deficit_respects_recent_ert_outbound_activity",
    )


# ---------------------------------------------------------------------------
# Case 24 [BUG_REPRO] Presence escapes stalled shared mux via avoid_mux & drains old mux
# ---------------------------------------------------------------------------
@selftest("gemini.robin", inline=True)
def test_presence_escapes_stalled_shared_mux_via_avoid_mux_and_drains_old_mux() -> None:
    """Presence escapes stalled shared mux on open_timeout/read_timeout via single avoid_mux retry."""

    async def _run() -> None:
        orig_get_mux = _m_ve_gemini_robin_auth._robin_get_http2_mux
        orig_sleep = asyncio.sleep

        class _OkResp:
            status = 200

            def __init__(self, mux: object) -> None:
                self._mux = mux
                self.released = False

            async def read(self) -> bytes:
                return b""

            def release(self) -> None:
                self.released = True

        class _HangReadResp:
            status = 200

            def __init__(self, mux: object, gate: asyncio.Event) -> None:
                self._mux = mux
                self._gate = gate
                self.released = False

            async def read(self) -> bytes:
                await self._gate.wait()
                return b""

            def release(self) -> None:
                self.released = True

        class _StallMux:
            def __init__(
                self,
                name: str,
                *,
                stall_mode: str,
                gate: asyncio.Event,
            ) -> None:
                self.name = name
                self.stall_mode = stall_mode
                self.gate = gate
                self.closed = False
                self.draining = False
                self.pool_key = ("robin.example", "Bearer tok_pres_esc")
                self.open_calls = 0

            def enter_draining(self) -> None:
                self.draining = True

            async def open_stream(
                self,
                path: str,
                headers: dict[str, str],
                payload: bytes,
                *,
                end_stream: bool = True,
                timeout_s: float | None = None,
            ) -> object:
                _ = (path, headers, payload, end_stream, timeout_s)
                self.open_calls += 1
                if self.stall_mode == "open_hang":
                    await self.gate.wait()
                    return _OkResp(self)
                if self.stall_mode == "read_hang":
                    return _HangReadResp(self, self.gate)
                return _OkResp(self)

        # Sub-cases A (open_timeout) and B (read_timeout)
        for mode in ("open_hang", "read_hang"):
            stall_gate = asyncio.Event()
            m1 = _StallMux(f"m1_{mode}", stall_mode=mode, gate=stall_gate)
            m2 = _StallMux(f"m2_{mode}", stall_mode="ok", gate=stall_gate)
            m2_hit = asyncio.Event()
            seen_avoid: list[object] = []

            async def _fake_get_mux(
                host: str,
                headers: dict[str, str],
                *,
                avoid_mux: object | None = None,
                timeout_s: float | None = None,
                _m1: _StallMux = m1,
                _m2: _StallMux = m2,
                _hit: asyncio.Event = m2_hit,
                _seen: list[object] = seen_avoid,
            ) -> object:
                _ = (host, headers, timeout_s)
                _seen.append(avoid_mux)
                if avoid_mux is _m1:
                    _m1.enter_draining()
                    _hit.set()
                    return _m2
                return _m1

            _ve_patch_global("_robin_get_http2_mux", _fake_get_mux)
            try:
                actor = _rr_make_actor(run_id=f"run_pres_esc_{mode}")
                actor.access_token = "tok_pres_esc"
                actor.bard_mode_id = "mode_fixed"
                actor._ert_io_timeout_seconds = 0.05
                _rr_setattr(actor, "response", _OkResp(m1))
                actor.ert_response = None
                actor.has_robin_tools = False
                await actor.ensure_ert_and_presence("conv_pres_esc")
                try:
                    try:
                        await asyncio.wait_for(m2_hit.wait(), timeout=0.6)
                    except asyncio.TimeoutError:
                        raise AssertionError(
                            f"Presence failed to escape stalled mux via avoid_mux under {mode}"
                        ) from None
                    assert m1.draining is True, (
                        f"Old stalled mux must be drained after escape ({mode})"
                    )
                    assert m1 in seen_avoid
                    assert m2.open_calls >= 1
                finally:
                    stall_gate.set()
                    await actor.aclose_ert_resources()
            finally:
                _ve_patch_global("_robin_get_http2_mux", orig_get_mux)

        # Sub-case C: escape hits get_mux_timeout on round 1 -> round 2 first hop still passes avoid_mux=m1
        stall_gate_c = asyncio.Event()
        m1_c = _StallMux("m1_c", stall_mode="open_hang", gate=stall_gate_c)
        m2_c = _StallMux("m2_c", stall_mode="ok", gate=stall_gate_c)
        tick_gate = asyncio.Event()
        round1_dial_done = asyncio.Event()
        round2_ok = asyncio.Event()
        get_mux_calls = 0
        seen_avoid_c: list[object] = []

        async def _fake_get_mux_c(
            host: str,
            headers: dict[str, str],
            *,
            avoid_mux: object | None = None,
            timeout_s: float | None = None,
        ) -> object:
            nonlocal get_mux_calls
            _ = (host, headers, timeout_s)
            get_mux_calls += 1
            seen_avoid_c.append(avoid_mux)
            if get_mux_calls == 1:
                # Escape retry on round 1 fails with get_mux_timeout; m1 stays active.
                round1_dial_done.set()
                raise asyncio.TimeoutError("simulated dial timeout")
            if avoid_mux is m1_c:
                m1_c.enter_draining()
                round2_ok.set()
                return m2_c
            return m1_c

        async def _virt_sleep(delay: float, *args: object, **kwargs: object) -> object:
            if (
                delay
                >= _m_ve_gemini_common_models.GEMINI_ROBIN_PRESENCE_INTERVAL_SECONDS
            ):
                await tick_gate.wait()
                tick_gate.clear()
                return None
            return await orig_sleep(delay, *args, **kwargs)

        _ve_patch_global("_robin_get_http2_mux", _fake_get_mux_c)
        _rr_setattr(asyncio, "sleep", _virt_sleep)
        try:
            actor_c = _rr_make_actor(run_id="run_pres_esc_carry")
            actor_c.access_token = "tok_pres_esc"
            actor_c.bard_mode_id = "mode_fixed"
            actor_c._ert_io_timeout_seconds = 0.05
            _rr_setattr(actor_c, "response", _OkResp(m1_c))
            actor_c.ert_response = None
            task_c = asyncio.create_task(
                actor_c._presence_driver_loop("conv_pres_carry", send_initial=True)
            )
            try:
                await asyncio.wait_for(round1_dial_done.wait(), timeout=0.6)
                assert get_mux_calls == 1
                assert m1_c.draining is False
                # Trigger round 2 heartbeat -> must carry avoid_mux=m1_c on first hop
                tick_gate.set()
                await asyncio.wait_for(round2_ok.wait(), timeout=0.6)
                assert m1_c.draining is True
                assert seen_avoid_c[-1] is m1_c
            finally:
                stall_gate_c.set()
                actor_c._ert_closing = True
                tick_gate.set()
                if not task_c.done():
                    task_c.cancel()
                    try:
                        await task_c
                    except BaseException:
                        pass
        finally:
            _ve_patch_global("_robin_get_http2_mux", orig_get_mux)
            _rr_setattr(asyncio, "sleep", orig_sleep)
            _rr_cleanup_global_robin_state()

    _rr_run_async_with_task_guard(
        _run(),
        test_id="test_presence_escapes_stalled_shared_mux_via_avoid_mux_and_drains_old_mux",
    )


# ---------------------------------------------------------------------------
# Case 25 [BUG_REPRO] open_stream inner timeout, 504 err_out backfill, token rotation & completion guard
# ---------------------------------------------------------------------------
@selftest("gemini.robin", inline=True)
def test_presence_open_stream_timeout_and_token_rotation_repro() -> None:
    """open_stream bounds all 4 blocking points, backfills 504 err_out, rejects stale token mux, and exits on completion."""

    async def _run() -> None:
        orig_send_pres = _m_ve_gemini_robin_turn_reconcile._robin_send_report_presence

        class _SimpleWriter:
            def __init__(self) -> None:
                self.buf = bytearray()
                self.closed = False

            def write(self, data: bytes) -> None:
                self.buf.extend(data)

            async def drain(self) -> None:
                return None

            def close(self) -> None:
                self.closed = True

            def is_closing(self) -> bool:
                return self.closed

            async def wait_closed(self) -> None:
                return None

        def _make_real_mux() -> tuple[
            _RobinHTTP2Mux, _rr_BlockingReader, _SimpleWriter
        ]:
            reader = _rr_BlockingReader()
            writer = _SimpleWriter()
            mux = _RobinHTTP2Mux(
                "robin.example",
                cast(asyncio.StreamReader, reader),
                cast(asyncio.StreamWriter, writer),
                h2.connection.H2Connection(),
            )
            mux.conn.initiate_connection()
            mux.conn.data_to_send()
            return mux, reader, writer

        # Sub-case A1: lock acquire hang returns 504 open_timeout without closing healthy mux
        mux_lock, _r1, _w1 = _make_real_mux()
        await mux_lock._lock.acquire()
        try:
            err_lock: dict[str, object] = {}
            try:
                resp_lock = await asyncio.wait_for(
                    _m_ve_gemini_robin_auth._robin_post_http2_grpc(
                        "https://robin.example/ReportClientPresence",
                        {"Authorization": "Bearer tok_a"},
                        b"\x00\x00\x00\x00\x00",
                        mux=mux_lock,
                        timeout_s=0.06,
                        err_out=err_lock,
                    ),
                    timeout=0.2,
                )
            except asyncio.TimeoutError:
                raise AssertionError(
                    "open_stream lock hang was not bounded by inner timeout_s"
                ) from None
            assert resp_lock.status == 504
            assert err_lock.get("error_kind") == "open_timeout"
            assert mux_lock.closed is False, (
                "Lock contention timeout must NOT kill a healthy shared mux"
            )
        finally:
            mux_lock._lock.release()
            mux_lock.close_nowait()
            if mux_lock._reader_task is not None:
                await asyncio.gather(mux_lock._reader_task, return_exceptions=True)

        # Sub-case A2: headers_ready hang returns 504 open_timeout within inner budget (not 90s)
        mux_hdr, _r2, _w2 = _make_real_mux()
        try:
            err_hdr: dict[str, object] = {}
            try:
                resp_hdr = await asyncio.wait_for(
                    _m_ve_gemini_robin_auth._robin_post_http2_grpc(
                        "https://robin.example/ReportClientPresence",
                        {"Authorization": "Bearer tok_a"},
                        b"\x00\x00\x00\x00\x00",
                        mux=mux_hdr,
                        timeout_s=0.06,
                        err_out=err_hdr,
                    ),
                    timeout=0.2,
                )
            except asyncio.TimeoutError:
                raise AssertionError(
                    "open_stream headers_ready hang was not bounded by inner timeout_s"
                ) from None
            assert resp_hdr.status == 504
            assert err_hdr.get("error_kind") == "open_timeout"
            assert len(mux_hdr.streams) == 0
            assert mux_hdr.closed is False
        finally:
            mux_hdr.close_nowait()
            if mux_hdr._reader_task is not None:
                await asyncio.gather(mux_hdr._reader_task, return_exceptions=True)

        # Sub-case A3: send_data hang with hung release_stream closes stalled mux and returns 504
        mux_sd, _r3, _w3 = _make_real_mux()
        sd_gate = asyncio.Event()

        async def _hang_send_data(*_a: object, **_kw: object) -> None:
            await sd_gate.wait()

        async def _hang_release(*_a: object, **_kw: object) -> None:
            await sd_gate.wait()

        _rr_setattr(mux_sd, "send_data", _hang_send_data)
        _rr_setattr(mux_sd, "release_stream", _hang_release)
        try:
            err_sd: dict[str, object] = {}
            resp_sd = await asyncio.wait_for(
                _m_ve_gemini_robin_auth._robin_post_http2_grpc(
                    "https://robin.example/ReportClientPresence",
                    {"Authorization": "Bearer tok_a"},
                    b"\x00\x00\x00\x00\x01x",
                    mux=mux_sd,
                    timeout_s=0.42,
                    err_out=err_sd,
                ),
                timeout=0.9,
            )
            assert resp_sd.status == 504
            assert err_sd.get("error_kind") == "open_timeout"
            assert mux_sd.closed is True, (
                "Stalled send_data + release_stream timeout must close unhealthy mux"
            )
        finally:
            sd_gate.set()
            mux_sd.close_nowait()
            if mux_sd._reader_task is not None:
                await asyncio.gather(mux_sd._reader_task, return_exceptions=True)

        # Sub-case B: direct synthetic 504 returned by open_stream backfills err_out["error_kind"]
        class _Direct504Mux:
            closed = False
            draining = False

            async def open_stream(
                self,
                path: str,
                headers: dict[str, str],
                payload: bytes,
                *,
                end_stream: bool = True,
            ) -> object:
                _ = (path, headers, payload, end_stream)
                return _robin_synthetic_response(
                    504, "synthetic open timeout", error_kind="open_timeout", mux=self
                )

        stub_504_mux = _Direct504Mux()
        err_504: dict[str, object] = {}
        resp_504 = await _m_ve_gemini_robin_auth._robin_post_http2_grpc(
            "https://robin.example/ReportClientPresence",
            {"Authorization": "Bearer tok_b"},
            b"\x00\x00\x00\x00\x00",
            mux=cast(_RobinHTTP2Mux, stub_504_mux),
            timeout_s=0.2,
            err_out=err_504,
        )
        assert resp_504.status == 504
        assert err_504.get("error_kind") == "open_timeout", (
            "Synthetic 504 returned by open_stream must backfill err_out['error_kind']"
        )
        assert err_504.get("attempted_mux") is stub_504_mux

        # Sub-case C & D: token rotation rejects stale pool_key mux & decoder.is_completed exits loop
        seen_muxes: list[object] = []
        orig_sleep = asyncio.sleep

        async def _capture_pres_then_complete(
            *_args: object, mux: object | None = None, **_kwargs: object
        ) -> bool:
            seen_muxes.append(mux)
            return True

        _ve_patch_global("_robin_send_report_presence", _capture_pres_then_complete)
        try:

            class _StaleTokenMux2:
                closed = False
                draining = False
                pool_key = ("robin.example", "Bearer old_tok")

            class _RespHolder2:
                def __init__(self, m: object) -> None:
                    self._mux = m

            actor2 = _rr_make_actor(run_id="run_pres_tok_rot2")
            actor2.access_token = "new_tok"
            _rr_setattr(actor2, "response", _RespHolder2(_StaleTokenMux2()))
            actor2.ert_response = None

            async def _virt_sleep_complete(
                delay: float, *args: object, **kwargs: object
            ) -> object:
                if (
                    delay
                    >= _m_ve_gemini_common_models.GEMINI_ROBIN_PRESENCE_INTERVAL_SECONDS
                ):
                    actor2.decoder.is_completed = True
                    return None
                return await orig_sleep(delay, *args, **kwargs)

            _rr_setattr(asyncio, "sleep", _virt_sleep_complete)
            await asyncio.wait_for(
                actor2._presence_driver_loop("conv_tok_rot2", send_initial=True),
                timeout=0.5,
            )
            assert len(seen_muxes) == 1, (
                "Loop must exit once decoder.is_completed is True without sending another heartbeat"
            )
            assert seen_muxes[0] is None, (
                "Presence must reject mux whose pool_key token mismatches rotated access_token"
            )
        finally:
            _rr_setattr(asyncio, "sleep", orig_sleep)
            _ve_patch_global("_robin_send_report_presence", orig_send_pres)
            _rr_cleanup_global_robin_state()

    _rr_run_async_with_task_guard(
        _run(),
        test_id="test_presence_open_stream_timeout_and_token_rotation_repro",
    )


# ---------------------------------------------------------------------------
# Case 26 [PRESERVATION] Non-escapable get_mux_timeout & pool_key=None reuse
# ---------------------------------------------------------------------------
@selftest("gemini.robin", inline=True)
def test_presence_non_escapable_timeout_and_pool_key_none_preservation() -> None:
    """get_mux_timeout preserves healthy mux & WARNING loop survival; pool_key=None mux is reused."""

    async def _run() -> None:
        orig_get_mux = _m_ve_gemini_robin_auth._robin_get_http2_mux
        orig_sleep = asyncio.sleep
        orig_warn = _m_ve_gemini_robin_actor._llm_log.warning

        class _NullPoolKeyMux:
            def __init__(self) -> None:
                self.closed = False
                self.draining = False
                self.pool_key = None
                self.open_calls = 0

            def enter_draining(self) -> None:
                self.draining = True

            async def open_stream(
                self,
                path: str,
                headers: dict[str, str],
                payload: bytes,
                *,
                end_stream: bool = True,
                timeout_s: float | None = None,
            ) -> object:
                _ = (path, headers, payload, end_stream, timeout_s)
                self.open_calls += 1

                class _Ok:
                    status = 200

                    async def read(self) -> bytes:
                        return b""

                    def release(self) -> None:
                        return None

                return _Ok()

        class _RespWrap:
            def __init__(self, m: object) -> None:
                self._mux = m

        # Part A: pool_key=None mux is reused directly without calling _robin_get_http2_mux
        null_pk_mux = _NullPoolKeyMux()
        get_mux_called = 0

        async def _unexpected_get_mux(*_a: object, **_kw: object) -> object:
            nonlocal get_mux_called
            get_mux_called += 1
            return null_pk_mux

        tick_ev = asyncio.Event()
        tick_count = 0

        async def _virt_sleep_a(
            delay: float, *args: object, **kwargs: object
        ) -> object:
            nonlocal tick_count
            if (
                delay
                >= _m_ve_gemini_common_models.GEMINI_ROBIN_PRESENCE_INTERVAL_SECONDS
            ):
                tick_count += 1
                if tick_count >= 1:
                    actor_a._ert_closing = True
                return None
            return await orig_sleep(delay, *args, **kwargs)

        _ve_patch_global("_robin_get_http2_mux", _unexpected_get_mux)
        _rr_setattr(asyncio, "sleep", _virt_sleep_a)
        try:
            actor_a = _rr_make_actor(run_id="run_pres_pk_none")
            actor_a.access_token = "tok_pk_none"
            actor_a.bard_mode_id = "mode_fixed"
            _rr_setattr(actor_a, "response", _RespWrap(null_pk_mux))
            actor_a.ert_response = None
            await asyncio.wait_for(
                actor_a._presence_driver_loop("conv_pk_none", send_initial=True),
                timeout=0.5,
            )
            assert null_pk_mux.open_calls == 1
            assert get_mux_called == 0
        finally:
            _ve_patch_global("_robin_get_http2_mux", orig_get_mux)
            _rr_setattr(asyncio, "sleep", orig_sleep)

        # Part B: get_mux_timeout does NOT evict healthy mux, logs WARNING, and keeps loop alive
        warnings_seen: list[str] = []

        def _cap_warn(msg: str, *args: object, **_kw: object) -> None:
            warnings_seen.append(msg % args if args else msg)

        dial_calls = 0

        async def _get_mux_timeout_then_ok(*_a: object, **_kw: object) -> object:
            nonlocal dial_calls
            dial_calls += 1
            if dial_calls == 1:
                raise asyncio.TimeoutError("dial timeout")
            return null_pk_mux

        ticks_b = 0

        async def _virt_sleep_b(
            delay: float, *args: object, **kwargs: object
        ) -> object:
            nonlocal ticks_b
            if (
                delay
                >= _m_ve_gemini_common_models.GEMINI_ROBIN_PRESENCE_INTERVAL_SECONDS
            ):
                ticks_b += 1
                if ticks_b >= 2:
                    actor_b._ert_closing = True
                return None
            return await orig_sleep(delay, *args, **kwargs)

        _ve_patch_global("_robin_get_http2_mux", _get_mux_timeout_then_ok)
        _rr_setattr(asyncio, "sleep", _virt_sleep_b)
        _rr_setattr(_m_ve_gemini_robin_actor._llm_log, "warning", _cap_warn)
        try:
            actor_b = _rr_make_actor(run_id="run_pres_get_mux_to")
            actor_b.access_token = "tok_gm_to"
            actor_b.bard_mode_id = "mode_fixed"
            actor_b._ert_io_timeout_seconds = 0.05
            actor_b.response = None
            actor_b.ert_response = None
            await asyncio.wait_for(
                actor_b._presence_driver_loop("conv_gm_to", send_initial=True),
                timeout=0.5,
            )
            assert dial_calls == 2, (
                f"get_mux_timeout must not trigger avoid_mux retry in round 1, "
                f"and loop must survive to tick 2 (got dial_calls={dial_calls})"
            )
            assert null_pk_mux.draining is False
            assert any("presence timed out" in w for w in warnings_seen)
        finally:
            _ = tick_ev
            _ve_patch_global("_robin_get_http2_mux", orig_get_mux)
            _rr_setattr(asyncio, "sleep", orig_sleep)
            _rr_setattr(_m_ve_gemini_robin_actor._llm_log, "warning", orig_warn)
            _rr_cleanup_global_robin_state()

    _rr_run_async_with_task_guard(
        _run(),
        test_id="test_presence_non_escapable_timeout_and_pool_key_none_preservation",
    )

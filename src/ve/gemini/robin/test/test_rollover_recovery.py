"""Event-driven deterministic regression tests for Robin H2 mux rollover, ERT lifecycle, and Keychain offloading."""

from __future__ import annotations

import asyncio
import inspect
import json
import os
import sys
import tempfile
import threading
import time
from pathlib import Path
from typing import Awaitable, cast

import aiohttp
import h2.connection
import h2.events

import ve.core.config as _m_ve_core_config
import ve.gemini.common.flight_recorder as _m_ve_gemini_common_flight_recorder
import ve.gemini.common.models as _m_ve_gemini_common_models
import ve.gemini.common.protobuf as _m_ve_gemini_common_protobuf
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
        f"chatcmpl-{run_id}", 0, "gemini:gemini-4-neon", run=run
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
    with _m_ve_gemini_robin_auth._GEMINI_RUNTIME_TOKEN_LOCK:
        GeminiHTTPClient._ROBIN_CRED_LATEST_GEN.clear()
    GeminiHTTPClient._ROBIN_INFLIGHT_TOKEN_REFRESHES.clear()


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
            "gemini:app/gemini-4-neon"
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
            "gemini:app/gemini-4-neon"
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
            "gemini:app/gemini-4-neon"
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

            async def ping(self, *, timeout_s: float | None = None) -> bool:
                _ = timeout_s
                return False

        class _SingleChunkThenEndIter:
            def __init__(self) -> None:
                self._yielded = False
                self._hang = asyncio.Event()

            def __aiter__(self) -> _SingleChunkThenEndIter:
                return self

            async def __anext__(self) -> bytes:
                if not self._yielded:
                    self._yielded = True
                    return b""
                await self._hang.wait()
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
            if (
                0.0
                < delay
                <= _m_ve_core_config._ROBIN_ERT_CONNECT_BACKOFF_MAX_SECONDS + 0.1
            ):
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

            # Launch concurrent Session C also dialing with avoid_mux=m1 to verify singleflight coalescing
            task_c = asyncio.create_task(
                _m_ve_gemini_robin_auth._robin_post_http2_grpc(
                    f"https://{host}/ProcessQuery",
                    headers,
                    b"c",
                    avoid_mux=m1,
                    timeout_s=1.0,
                )
            )
            await _rr_yield_loop_tick()
            assert not dial_entered_2.is_set(), (
                "singleflight must coalesce concurrent avoid_mux dial without opening a 2nd connection"
            )
            dial_release.set()

            resp_a, resp_c = await asyncio.wait_for(
                asyncio.gather(task_a, task_c), timeout=1.0
            )
            assert resp_a.status == 200 and resp_c.status == 200
            mux_a = getattr(resp_a, "_mux", None)
            mux_c = getattr(resp_c, "_mux", None)
            assert mux_a is not None and mux_a is mux_c and mux_a is not m1
            assert len(dialed_writers) == 1, (
                f"expected single coalesced dial, got {len(dialed_writers)}"
            )
            assert sum(1 for w in dialed_writers if w.closed) == 0, (
                "coalesced active writer must remain open"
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
        orig_ert_poll_timeout = _m_ve_core_config._ERT_POLL_TIMEOUT_SECONDS

        class _ProxyTime:
            def __init__(self, wrapped: object) -> None:
                self._wrapped = wrapped

            def monotonic(self) -> float:
                return fake_now[0]

            def __getattr__(self, name: str) -> object:
                return getattr(self._wrapped, name)

        class _OutboundErtResp(_rr_StubResp):
            def __init__(self, ping_alive: list[bool]) -> None:
                super().__init__()
                self.sent_frames: list[bytes] = []
                self._ping_alive = ping_alive
                self.ping_count: int = 0
                self.ping_called: asyncio.Event = asyncio.Event()

            async def send_grpc_frames(
                self, frames: list[bytes], *, end_stream: bool = False
            ) -> None:
                _ = end_stream
                self.sent_frames.extend(frames)

            async def ping(self, *, timeout_s: float | None = None) -> bool:
                _ = timeout_s
                self.ping_count += 1
                self.ping_called.set()
                return bool(self._ping_alive[0])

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
            # Part A: healthy PING -> MUST NOT disconnect; failed PING -> immediate deterministic wakeup
            actor = _rr_make_actor(run_id="run_d5_grace")
            ping_state_a = [True]
            ert_resp = _OutboundErtResp(ping_state_a)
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
                await asyncio.wait_for(ert_resp.ping_called.wait(), timeout=0.5)
                await _rr_yield_loop_tick()
                await _rr_yield_loop_tick()
                assert ert_resp.ping_count == 1
                assert actor.decoder.step_ert_wakeup_done is False, (
                    "Healthy ERT stream with PING ACK must not be disconnected"
                )
                assert actor.decoder.step_unmatched_pq_tool_monotonic > 0.0
                assert actor._ert_last_ping_alive_monotonic > 0.0
                ping_state_a[0] = False
                fake_now[0] = (
                    actor._ert_last_ping_alive_monotonic
                    + float(_m_ve_core_config._ROBIN_ERT_PING_REPROBE_INTERVAL_SECONDS)
                    + 0.1
                )
                ert_iter.gate.set()
                await asyncio.wait_for(task, timeout=0.5)
                assert ert_resp.ping_count >= 2
                assert actor.decoder.step_ert_wakeup_done is True, (
                    "ERT deficit wakeup did not fire when PING failed"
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

            # Part B: partial_timed_out reconnects immediately even when PING would succeed
            fake_now[0] = 200.0
            actor2 = _rr_make_actor(run_id="run_d5_partial")
            ert_resp2 = _OutboundErtResp([True])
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
                    "partial_timed_out must trigger immediate reconnect"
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
            await _rr_yield_loop_tick()
            await _rr_yield_loop_tick()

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
                    for _ in range(5):
                        if m2.open_calls >= 1:
                            break
                        await _rr_yield_loop_tick()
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

        # Part B: get_mux_timeout does NOT evict healthy mux, logs debug event (0 WARNING), and keeps loop alive
        orig_debug_log = _m_ve_gemini_common_flight_recorder._gemini_debug_log_event
        warnings_seen: list[str] = []
        debug_events: list[tuple[str, str, dict[str, object]]] = []

        def _cap_warn(msg: str, *args: object, **_kw: object) -> None:
            warnings_seen.append(msg % args if args else msg)

        def _cap_debug(
            session_id: str, event_type: str, data: dict[str, object]
        ) -> None:
            debug_events.append((session_id, event_type, dict(data)))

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
        _ve_patch_global("_gemini_debug_log_event", _cap_debug)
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
            assert warnings_seen == [], (
                f"Expected 0 WARNING on get_mux_timeout, got: {warnings_seen}"
            )
            pres_evs = [ev[2] for ev in debug_events if ev[1] == "presence_timeout"]
            assert len(pres_evs) == 1, (
                f"Expected presence_timeout debug event: {debug_events}"
            )
            assert pres_evs[0].get("run_id") == "run_pres_get_mux_to"
            assert pres_evs[0].get("first_phase") == "get_mux"
            assert pres_evs[0].get("first_error_kind") == "get_mux_timeout"
            assert pres_evs[0].get("avoid_mux_retried") is False
        finally:
            _ = tick_ev
            _ve_patch_global("_robin_get_http2_mux", orig_get_mux)
            _ve_patch_global("_gemini_debug_log_event", orig_debug_log)
            _rr_setattr(asyncio, "sleep", orig_sleep)
            _rr_setattr(_m_ve_gemini_robin_actor._llm_log, "warning", orig_warn)
            _rr_cleanup_global_robin_state()

    _rr_run_async_with_task_guard(
        _run(),
        test_id="test_presence_non_escapable_timeout_and_pool_key_none_preservation",
    )


# ---------------------------------------------------------------------------
# Case 27 [BUG_REPRO #1] Presence two-hop timeout & PQ rollover failure debug events
# ---------------------------------------------------------------------------
@selftest("gemini.robin", inline=True)
def test_presence_two_hop_timeout_and_pq_rollover_failure_debug_events_repro() -> None:
    """Presence timeouts & PQ rollover failures log structured debug events with 0 WARNINGs and no fake pq_stream_closed."""

    async def _run() -> None:
        orig_send_pres = _m_ve_gemini_robin_turn_reconcile._robin_send_report_presence
        orig_post_h2 = _m_ve_gemini_robin_auth._robin_post_http2_grpc
        orig_debug_log = _m_ve_gemini_common_flight_recorder._gemini_debug_log_event
        orig_warn = _m_ve_gemini_robin_actor._llm_log.warning
        orig_sleep = asyncio.sleep
        orig_rollover_s = _m_ve_core_config.GEMINI_PQ_ROLLOVER_SECONDS

        warnings_seen: list[str] = []
        debug_events: list[tuple[str, str, dict[str, object]]] = []

        def _cap_warn(msg: str, *args: object, **_kw: object) -> None:
            warnings_seen.append(msg % args if args else str(msg))

        def _cap_debug(
            session_id: str, event_type: str, data: dict[str, object]
        ) -> None:
            debug_events.append((session_id, event_type, dict(data)))

        class _StalledMux:
            def __init__(self) -> None:
                self.closed = False
                self.draining = False
                self.pool_key = None

        stalled_mux = _StalledMux()

        # Part A1: two-hop presence timeout preserves first hop + retry hop with 0 WARNING
        a1_calls = 0

        async def _pres_two_hop_timeout(*_args: object, **kwargs: object) -> bool:
            nonlocal a1_calls
            a1_calls += 1
            err_out = kwargs.get("err_out")
            if isinstance(err_out, dict):
                if a1_calls == 1:
                    err_out["phase"] = "open_stream"
                    err_out["error_kind"] = "open_timeout"
                    err_out["attempted_mux"] = stalled_mux
                else:
                    err_out["phase"] = "get_mux"
                    err_out["error_kind"] = "get_mux_timeout"
            raise asyncio.TimeoutError("simulated presence timeout")

        async def _stop_after_initial(
            delay: float, *args: object, **kwargs: object
        ) -> object:
            if (
                delay
                >= _m_ve_gemini_common_models.GEMINI_ROBIN_PRESENCE_INTERVAL_SECONDS
            ):
                actor_a1._ert_closing = True
                return None
            return await orig_sleep(delay, *args, **kwargs)

        _ve_patch_global("_robin_send_report_presence", _pres_two_hop_timeout)
        _ve_patch_global("_gemini_debug_log_event", _cap_debug)
        _rr_setattr(_m_ve_gemini_robin_actor._llm_log, "warning", _cap_warn)
        _rr_setattr(asyncio, "sleep", _stop_after_initial)
        try:
            actor_a1 = _rr_make_actor(run_id="run_repro1_a1")
            actor_a1.bard_mode_id = "mode_fixed"
            actor_a1._ert_io_timeout_seconds = 0.05
            _rr_setattr(actor_a1, "response", _rr_StubResp(mux=stalled_mux))
            actor_a1.ert_response = None
            await asyncio.wait_for(
                actor_a1._presence_driver_loop("conv_pres_2hop", send_initial=True),
                timeout=0.5,
            )
            assert warnings_seen == [], (
                f"Expected 0 WARNING on presence timeout, got: {warnings_seen}"
            )
            pres_evs = [ev for ev in debug_events if ev[1] == "presence_timeout"]
            assert len(pres_evs) == 1, (
                f"Expected 1 presence_timeout debug event, got: {debug_events}"
            )
            d1 = pres_evs[0][2]
            assert d1.get("run_id") == "run_repro1_a1"
            assert d1.get("kind") == "initial"
            assert d1.get("conv_id") == "conv_pres_2hop"
            assert d1.get("first_phase") == "open_stream"
            assert d1.get("first_error_kind") == "open_timeout"
            assert d1.get("retry_phase") == "get_mux"
            assert d1.get("retry_error_kind") == "get_mux_timeout"
            assert d1.get("avoid_mux_retried") is True

            # Part A2: avoid_mux retry raises non-TimeoutError -> still logs presence_timeout preserving first hop
            debug_events.clear()
            a2_calls = 0

            async def _pres_retry_non_timeout(*_args: object, **kwargs: object) -> bool:
                nonlocal a2_calls
                a2_calls += 1
                err_out = kwargs.get("err_out")
                if a2_calls == 1:
                    if isinstance(err_out, dict):
                        err_out["phase"] = "read_body"
                        err_out["error_kind"] = "read_timeout"
                        err_out["attempted_mux"] = stalled_mux
                    raise asyncio.TimeoutError("first hop read timeout")
                raise RuntimeError("retry transport failure")

            async def _stop_a2(delay: float, *args: object, **kwargs: object) -> object:
                if (
                    delay
                    >= _m_ve_gemini_common_models.GEMINI_ROBIN_PRESENCE_INTERVAL_SECONDS
                ):
                    actor_a2._ert_closing = True
                    return None
                return await orig_sleep(delay, *args, **kwargs)

            _ve_patch_global("_robin_send_report_presence", _pres_retry_non_timeout)
            _rr_setattr(asyncio, "sleep", _stop_a2)
            actor_a2 = _rr_make_actor(run_id="run_repro1_a2")
            actor_a2.bard_mode_id = "mode_fixed"
            actor_a2._ert_io_timeout_seconds = 0.05
            _rr_setattr(actor_a2, "response", _rr_StubResp(mux=stalled_mux))
            actor_a2.ert_response = None
            await asyncio.wait_for(
                actor_a2._presence_driver_loop(
                    "conv_pres_retry_exc", send_initial=True
                ),
                timeout=0.5,
            )
            assert warnings_seen == []
            pres_evs2 = [ev for ev in debug_events if ev[1] == "presence_timeout"]
            assert len(pres_evs2) == 1, (
                f"Expected presence_timeout on retry exc: {debug_events}"
            )
            d2 = pres_evs2[0][2]
            assert d2.get("first_phase") == "read_body"
            assert d2.get("first_error_kind") == "read_timeout"
            assert d2.get("retry_error_kind") == "RuntimeError"
            assert d2.get("avoid_mux_retried") is True

            # Part A3: initial presence token_refresh_timeout -> debug event & 0 WARNING
            debug_events.clear()

            async def _stop_a3(delay: float, *args: object, **kwargs: object) -> object:
                if (
                    delay
                    >= _m_ve_gemini_common_models.GEMINI_ROBIN_PRESENCE_INTERVAL_SECONDS
                ):
                    actor_a3._ert_closing = True
                    return None
                return await orig_sleep(delay, *args, **kwargs)

            _rr_setattr(asyncio, "sleep", _stop_a3)
            actor_a3 = _rr_make_actor(run_id="run_repro1_a3")
            actor_a3.bard_mode_id = "mode_fixed"
            actor_a3._ert_io_timeout_seconds = 0.05

            async def _tok_refresh_timeout(*_a: object, **_kw: object) -> bool:
                raise asyncio.TimeoutError("token refresh timeout")

            _rr_setattr(actor_a3, "_ensure_fresh_access_token", _tok_refresh_timeout)
            await asyncio.wait_for(
                actor_a3._presence_driver_loop("conv_pres_tok_to", send_initial=True),
                timeout=0.5,
            )
            assert warnings_seen == []
            pres_evs3 = [ev for ev in debug_events if ev[1] == "presence_timeout"]
            assert len(pres_evs3) == 1
            assert pres_evs3[0][2].get("first_phase") == "token_refresh"
            assert pres_evs3[0][2].get("first_error_kind") == "token_refresh_timeout"
            assert pres_evs3[0][2].get("avoid_mux_retried") is False

            # Part B1: PQ rollover 504 / 503 / 401 refresh fail / TimeoutError -> debug events, 0 WARNING
            debug_events.clear()
            actor_b = _rr_make_actor(
                run_id="run_repro1_b1", conv_id="c_b1", req_id="r_b1"
            )
            actor_b.bard_mode_id = "mode_fixed"
            actor_b._pq_resume_timeout_seconds = 0.2
            actor_b.credential = object()
            actor_b.token_refresher = object()

            async def _tok_refresh_fail_on_force(*, force: bool = False) -> bool:
                return not force

            _rr_setattr(
                actor_b, "_ensure_fresh_access_token", _tok_refresh_fail_on_force
            )

            roll_sig = inspect.signature(actor_b._rollover_pq_stream)
            has_reason_param = "reason" in roll_sig.parameters

            async def _call_roll(reason_val: str) -> bool:
                if has_reason_param:
                    return await actor_b._rollover_pq_stream(reason=reason_val)
                return await actor_b._rollover_pq_stream()

            post_step = 0

            async def _fake_post_failures(*_a: object, **kw: object) -> object:
                nonlocal post_step
                post_step += 1
                err_out = kw.get("err_out")
                if post_step == 1:
                    r504 = _robin_synthetic_response(504, "open timed out")
                    _rr_setattr(r504, "_synthetic_error_kind", "open_timeout")
                    _rr_setattr(r504, "_mux", stalled_mux)
                    return r504
                if post_step == 2:
                    r503 = _rr_StubResp(status=503)
                    r503.headers["grpc-status"] = "14"
                    r503.headers["grpc-message"] = "backend%20unavailable"
                    return r503
                if post_step == 3:
                    r401 = _rr_StubResp(status=401)
                    r401.headers["grpc-status"] = "16"
                    r401.headers["grpc-message"] = "unauthenticated"
                    return r401
                if isinstance(err_out, dict):
                    err_out["phase"] = "open_stream"
                    err_out["error_kind"] = "open_timeout"
                    err_out["attempted_mux"] = stalled_mux
                raise asyncio.TimeoutError("rollover post timeout")

            _ve_patch_global("_robin_post_http2_grpc", _fake_post_failures)
            for rsn in ("planned_270s", "planned_270s", "planned_270s", "planned_270s"):
                ok = await _call_roll(rsn)
                assert ok is False
            assert warnings_seen == [], (
                f"Expected 0 WARNING on PQ rollover fail/timeout: {warnings_seen}"
            )
            fail_evs = [ev[2] for ev in debug_events if ev[1] == "pq_rollover_failed"]
            assert len(fail_evs) == 4, (
                f"Expected 4 pq_rollover_failed events, got {len(fail_evs)}: {debug_events}"
            )
            assert fail_evs[0].get("http_status") == 504
            assert fail_evs[0].get("error_kind") == "open_timeout"
            assert fail_evs[0].get("triggered_avoid_mux") is True
            assert fail_evs[0].get("run_id") == "run_repro1_b1"
            assert fail_evs[1].get("http_status") == 503
            assert fail_evs[1].get("grpc_status") == "14"
            assert fail_evs[1].get("grpc_message") == "backend unavailable"
            assert fail_evs[2].get("http_status") == 401
            assert fail_evs[2].get("error_kind") == "auth_401_refresh_failed"
            assert fail_evs[2].get("phase") == "auth_401_token_refresh"
            assert fail_evs[2].get("grpc_status") == "16"
            assert fail_evs[3].get("error_kind") == "open_timeout"
            assert fail_evs[3].get("phase") == "open_stream"

            # Part B2: planned rollover failure in _pq_pump_single_stream_iteration must NOT emit fake pq_stream_closed
            debug_events.clear()
            _ve_patch_global("GEMINI_PQ_ROLLOVER_SECONDS", 0.05)
            post_hit = asyncio.Event()

            async def _post_fail_once(*_a: object, **_kw: object) -> object:
                post_hit.set()
                r = _robin_synthetic_response(504, "planned fail")
                _rr_setattr(r, "_synthetic_error_kind", "open_timeout")
                return r

            _ve_patch_global("_robin_post_http2_grpc", _post_fail_once)
            unblock_iter = asyncio.Event()
            actor_b2 = _rr_make_actor(
                run_id="run_repro1_b2",
                conv_id="c_b2",
                req_id="r_b2",
                iterator=_rr_BlockingAsyncIter(unblock_iter),
            )
            actor_b2.bard_mode_id = "mode_fixed"
            actor_b2._pq_resume_timeout_seconds = 0.2
            actor_b2.recovery_event = None
            pump_task = asyncio.create_task(
                actor_b2._pq_pump_single_stream_iteration(
                    cur_iter=actor_b2.iterator,
                    use_rollover_watchdog=True,
                    next_rollover_deadline=time.monotonic() + 0.02,
                    in_unplanned_reconnect=False,
                    id_scan_buf=bytearray(),
                    progress_at_stream_open=(0, 0),
                    live_max_at_stream_open=0,
                    recovery_wait_task=None,
                )
            )
            try:
                await asyncio.wait_for(post_hit.wait(), timeout=1.5)
                await _rr_yield_loop_tick()
                unblock_iter.set()
                await asyncio.wait_for(pump_task, timeout=1.0)
            finally:
                unblock_iter.set()
                if not pump_task.done():
                    pump_task.cancel()
                    await asyncio.gather(pump_task, return_exceptions=True)
            fake_closed = [ev[2] for ev in debug_events if ev[1] == "pq_stream_closed"]
            assert fake_closed == [], (
                f"Failed planned rollover must not emit fake pq_stream_closed: {fake_closed}"
            )

            # Part B3: first recovery rollover hop (avoid_mux=None) preserves reason="recovery_retry"
            debug_events.clear()
            actor_b3 = _rr_make_actor(
                run_id="run_repro1_b3", conv_id="c_b3", req_id="r_b3"
            )
            actor_b3.bard_mode_id = "mode_fixed"
            actor_b3._pq_recovery_budget_seconds = 0.2
            actor_b3._pq_resume_timeout_seconds = 0.1
            actor_b3._last_pq_rollover_failed_mux = None
            rec_calls = 0

            async def _post_fail_recovery(*_a: object, **_kw: object) -> object:
                nonlocal rec_calls
                rec_calls += 1
                actor_b3.resume_turn_already_finished = True
                r = _rr_StubResp(status=503)
                r.headers["grpc-status"] = "14"
                return r

            _ve_patch_global("_robin_post_http2_grpc", _post_fail_recovery)
            await actor_b3._pq_run_recovery_rollover_loop(None)
            rec_fails = [ev[2] for ev in debug_events if ev[1] == "pq_rollover_failed"]
            assert len(rec_fails) == 1
            assert rec_fails[0].get("rollover_reason") == "recovery_retry", (
                f"First recovery hop must preserve reason='recovery_retry', got: {rec_fails[0]}"
            )
        finally:
            _ve_patch_global("GEMINI_PQ_ROLLOVER_SECONDS", orig_rollover_s)
            _ve_patch_global("_robin_send_report_presence", orig_send_pres)
            _ve_patch_global("_robin_post_http2_grpc", orig_post_h2)
            _ve_patch_global("_gemini_debug_log_event", orig_debug_log)
            _rr_setattr(_m_ve_gemini_robin_actor._llm_log, "warning", orig_warn)
            _rr_setattr(asyncio, "sleep", orig_sleep)
            _rr_cleanup_global_robin_state()

    _rr_run_async_with_task_guard(
        _run(),
        test_id="test_presence_two_hop_timeout_and_pq_rollover_failure_debug_events_repro",
    )


# ---------------------------------------------------------------------------
# Case 28 [BUG_REPRO #2] Non-blocking slow rollover, concurrent handoff, backoff & cancel cleanup
# ---------------------------------------------------------------------------
@selftest("gemini.robin", inline=True)
def test_pq_slow_rollover_non_blocking_old_stream_and_cancel_cleanup_repro() -> None:
    """Slow rollover does not block old stream reads/errors; concurrent handoff preserves tail frame, single release, backoff & cancel cleanup."""

    async def _run() -> None:
        orig_post_h2 = _m_ve_gemini_robin_auth._robin_post_http2_grpc
        orig_debug_log = _m_ve_gemini_common_flight_recorder._gemini_debug_log_event
        orig_rollover_s = _m_ve_core_config.GEMINI_PQ_ROLLOVER_SECONDS

        class _QueueIter:
            def __init__(self) -> None:
                self.q: asyncio.Queue[object] = asyncio.Queue()

            def __aiter__(self) -> _QueueIter:
                return self

            async def __anext__(self) -> bytes:
                item = await self.q.get()
                if item is None:
                    raise StopAsyncIteration
                if isinstance(item, BaseException):
                    raise item
                assert isinstance(item, bytes)
                return item

        class _TrackResp(_m_ve_gemini_robin_h2_mux._RobinHTTP2Response):
            def __init__(self, *, it: object = None, status: int = 200) -> None:
                super().__init__(
                    status,
                    {},
                    reader=None,
                    writer=None,
                    conn=None,
                    stream_id=0,
                )
                self._it = it if it is not None else _QueueIter()
                self.keep_open = True
                self.released = False
                self.arelease_calls = 0
                self.sync_release_calls = 0
                _rr_setattr(self, "content", self)

            def iter_any(self) -> object:
                return self._it

            async def arelease(self, *, reset: bool = False) -> None:
                _ = reset
                self.arelease_calls += 1
                self.released = True
                self._done = True

            def release(self) -> None:
                self.sync_release_calls += 1
                self.released = True
                self._done = True

        debug_events: list[tuple[str, str, dict[str, object]]] = []

        def _cap_debug(
            session_id: str, event_type: str, data: dict[str, object]
        ) -> None:
            debug_events.append((session_id, event_type, dict(data)))

        _ve_patch_global("_gemini_debug_log_event", _cap_debug)
        _ve_patch_global("GEMINI_PQ_ROLLOVER_SECONDS", 0.05)

        try:
            # Part A: slow rollover in progress does not block old stream frame or grpc-status=4 error
            roll_started = asyncio.Event()
            roll_release = asyncio.Event()

            async def _slow_post(*_a: object, **_kw: object) -> object:
                roll_started.set()
                await roll_release.wait()
                return _TrackResp()

            _ve_patch_global("_robin_post_http2_grpc", _slow_post)
            old_iter_a = _QueueIter()
            old_resp_a = _TrackResp(it=old_iter_a)
            old_resp_a.headers["grpc-status"] = "4"
            actor_a = _rr_make_actor(
                run_id="run_repro2_a",
                conv_id="c_r2a",
                req_id="r_r2a",
                response=old_resp_a,
                iterator=old_iter_a,
            )
            actor_a.bard_mode_id = "mode_fixed"
            actor_a._pq_resume_timeout_seconds = 5.0
            actor_a.recovery_event = None
            actor_a.run.submission_state = "IDENTIFIED"

            pump_a = asyncio.create_task(
                actor_a._pq_pump_single_stream_iteration(
                    cur_iter=old_iter_a,
                    use_rollover_watchdog=True,
                    next_rollover_deadline=time.monotonic() + 0.02,
                    in_unplanned_reconnect=False,
                    id_scan_buf=bytearray(),
                    progress_at_stream_open=(0, 0),
                    live_max_at_stream_open=0,
                    recovery_wait_task=None,
                )
            )
            try:
                await asyncio.wait_for(roll_started.wait(), timeout=1.5)
                old_iter_a.q.put_nowait(b"old-frame-during-slow-rollover")
                try:
                    ev_kind, ev_payload = await asyncio.wait_for(
                        actor_a.mux_queue.get(), timeout=0.3
                    )
                except asyncio.TimeoutError as exc:
                    raise AssertionError(
                        "Old stream frame was blocked while slow rollover was pending"
                    ) from exc
                assert (
                    ev_kind == "pq" and ev_payload == b"old-frame-during-slow-rollover"
                )

                # Now deliver grpc-status=4 error on old stream while rollover is still blocked
                err_sig = inspect.signature(
                    _m_ve_gemini_common_models.GeminiStreamError.__init__
                )
                if "grpc_status" in err_sig.parameters:
                    g_err = _m_ve_gemini_common_models.GeminiStreamError(
                        "Deadline expired before operation could complete.",
                        grpc_status=4,
                    )
                else:
                    g_err = _m_ve_gemini_common_models.GeminiStreamError(
                        "Deadline expired before operation could complete."
                    )
                old_iter_a.q.put_nowait(g_err)
                try:
                    res_a = await asyncio.wait_for(pump_a, timeout=0.4)
                except asyncio.TimeoutError as exc:
                    raise AssertionError(
                        "Old stream grpc-status=4 error was blocked by slow rollover"
                    ) from exc
                assert res_a[0] == "eof"
                assert res_a[7] is not None
                assert res_a[7].kind == "TRANSPORT_OR_RPC_TRANSIENT"
            finally:
                roll_release.set()
                if not pump_a.done():
                    pump_a.cancel()
                    await asyncio.gather(pump_a, return_exceptions=True)

            # Part B: concurrent handoff preserves tail frame, releases old resp once, and tolerates rollover exception
            debug_events.clear()
            roll_started_b = asyncio.Event()
            roll_release_b = asyncio.Event()
            new_iter_b = _QueueIter()
            new_resp_b = _TrackResp(it=new_iter_b)
            b_calls = 0

            async def _post_exc_then_ok(*_a: object, **_kw: object) -> object:
                nonlocal b_calls
                b_calls += 1
                if b_calls == 1:
                    raise RuntimeError("transient prepare bug")
                roll_started_b.set()
                await roll_release_b.wait()
                return new_resp_b

            _ve_patch_global("_robin_post_http2_grpc", _post_exc_then_ok)
            old_iter_b = _QueueIter()
            old_resp_b = _TrackResp(it=old_iter_b)
            actor_b = _rr_make_actor(
                run_id="run_repro2_b",
                conv_id="c_r2b",
                req_id="r_r2b",
                response=old_resp_b,
                iterator=old_iter_b,
            )
            actor_b.bard_mode_id = "mode_fixed"
            actor_b.has_robin_tools = False
            actor_b.recovery_event = None
            actor_b._pq_resume_timeout_seconds = 2.0
            if hasattr(actor_b, "_pq_rollover_retry_backoff_base_seconds"):
                _rr_setattr(actor_b, "_pq_rollover_retry_backoff_base_seconds", 0.02)

            pump_b = asyncio.create_task(
                actor_b._pq_pump_single_stream_iteration(
                    cur_iter=old_iter_b,
                    use_rollover_watchdog=True,
                    next_rollover_deadline=time.monotonic() + 0.01,
                    in_unplanned_reconnect=False,
                    id_scan_buf=bytearray(),
                    progress_at_stream_open=(0, 0),
                    live_max_at_stream_open=0,
                    recovery_wait_task=None,
                )
            )
            try:
                await asyncio.wait_for(roll_started_b.wait(), timeout=1.5)
                old_iter_b.q.put_nowait(b"tail-frame-before-handoff")
                roll_release_b.set()
                seen_events: list[tuple[str, object]] = []
                for _ in range(2):
                    seen_events.append(
                        await asyncio.wait_for(actor_b.mux_queue.get(), timeout=0.5)
                    )
                assert ("pq", b"tail-frame-before-handoff") in seen_events
                assert ("pq_rollover", None) in seen_events
                assert old_resp_b.arelease_calls == 1
                assert old_resp_b.sync_release_calls == 0
                assert actor_b.response is new_resp_b
                closed_evs = [
                    ev[2] for ev in debug_events if ev[1] == "pq_stream_closed"
                ]
                assert len(closed_evs) == 1
                new_iter_b.q.put_nowait(None)
                res_b = await asyncio.wait_for(pump_b, timeout=0.5)
                assert res_b[0] == "eof"
            finally:
                roll_release_b.set()
                new_iter_b.q.put_nowait(None)
                if not pump_b.done():
                    pump_b.cancel()
                    await asyncio.gather(pump_b, return_exceptions=True)

            # Part C: exponential backoff verified via virtual clock + cancel releases uncommitted new_resp
            class _FakeTime:
                def __init__(self, start: float) -> None:
                    self.now = start

                def monotonic(self) -> float:
                    return self.now

                def time(self) -> float:
                    return self.now

            fake_clock = _FakeTime(1000.0)
            prev_t = _rr_set_actor_time(fake_clock)
            try:
                fail_times: list[float] = []
                fail_ev_1 = asyncio.Event()
                fail_ev_2 = asyncio.Event()
                fail_ev_3 = asyncio.Event()

                async def _post_always_fail(*_a: object, **_kw: object) -> object:
                    fail_times.append(fake_clock.monotonic())
                    if len(fail_times) == 1:
                        fail_ev_1.set()
                    elif len(fail_times) == 2:
                        fail_ev_2.set()
                    elif len(fail_times) == 3:
                        fail_ev_3.set()
                    return _robin_synthetic_response(504, "fail")

                _ve_patch_global("_robin_post_http2_grpc", _post_always_fail)
                iter_c = _QueueIter()
                actor_c = _rr_make_actor(
                    run_id="run_repro2_c",
                    conv_id="c_r2c",
                    req_id="r_r2c",
                    response=_TrackResp(it=iter_c),
                    iterator=iter_c,
                )
                actor_c.bard_mode_id = "mode_fixed"
                actor_c.recovery_event = None
                if hasattr(actor_c, "_pq_rollover_retry_backoff_base_seconds"):
                    _rr_setattr(actor_c, "_pq_rollover_retry_backoff_base_seconds", 5.0)
                pump_c = asyncio.create_task(
                    actor_c._pq_pump_single_stream_iteration(
                        cur_iter=iter_c,
                        use_rollover_watchdog=True,
                        next_rollover_deadline=1000.0,
                        in_unplanned_reconnect=False,
                        id_scan_buf=bytearray(),
                        progress_at_stream_open=(0, 0),
                        live_max_at_stream_open=0,
                        recovery_wait_task=None,
                    )
                )
                try:
                    await asyncio.wait_for(fail_ev_1.wait(), timeout=0.5)
                    await _rr_yield_loop_tick()
                    await _rr_yield_loop_tick()
                    # Advance 4.0s (< 5.0s first backoff): must NOT retry yet
                    fake_clock.now += 4.0
                    iter_c.q.put_nowait(b"tick1")
                    await asyncio.wait_for(actor_c.mux_queue.get(), timeout=0.3)
                    await _rr_yield_loop_tick()
                    assert len(fail_times) == 1, (
                        f"Retried too early at +4s: {fail_times}"
                    )

                    # Advance +1.5s (total +5.5s >= 5.0s): 2nd attempt triggers
                    fake_clock.now += 1.5
                    iter_c.q.put_nowait(b"tick2")
                    await asyncio.wait_for(actor_c.mux_queue.get(), timeout=0.3)
                    await asyncio.wait_for(fail_ev_2.wait(), timeout=0.5)
                    await _rr_yield_loop_tick()
                    await _rr_yield_loop_tick()
                    assert len(fail_times) == 2

                    # Advance +8.0s (< 10.0s second backoff): must NOT retry yet
                    fake_clock.now += 8.0
                    iter_c.q.put_nowait(b"tick3")
                    await asyncio.wait_for(actor_c.mux_queue.get(), timeout=0.3)
                    await _rr_yield_loop_tick()
                    assert len(fail_times) == 2, (
                        f"Expected 10s exponential backoff after 2nd failure, retried at +8s: {fail_times}"
                    )

                    # Advance +2.5s (total +10.5s >= 10.0s): 3rd attempt triggers
                    fake_clock.now += 2.5
                    iter_c.q.put_nowait(b"tick4")
                    await asyncio.wait_for(actor_c.mux_queue.get(), timeout=0.3)
                    await asyncio.wait_for(fail_ev_3.wait(), timeout=0.5)
                    assert len(fail_times) == 3
                finally:
                    pump_c.cancel()
                    await asyncio.gather(pump_c, return_exceptions=True)
            finally:
                _rr_set_actor_time(prev_t)

            # Part D1: cancelling pump while rollover is in-flight cleans up task with 0 leaked tasks
            cancel_started = asyncio.Event()
            cancel_gate = asyncio.Event()
            uncommitted_resp = _TrackResp()

            async def _post_cancel_race(*_a: object, **_kw: object) -> object:
                cancel_started.set()
                await cancel_gate.wait()
                return uncommitted_resp

            _ve_patch_global("_robin_post_http2_grpc", _post_cancel_race)
            iter_d = _QueueIter()
            actor_d = _rr_make_actor(
                run_id="run_repro2_d",
                conv_id="c_r2d",
                req_id="r_r2d",
                response=_TrackResp(it=iter_d),
                iterator=iter_d,
            )
            actor_d.bard_mode_id = "mode_fixed"
            actor_d.recovery_event = asyncio.Event()
            pump_d = asyncio.create_task(
                actor_d._pq_pump_single_stream_iteration(
                    cur_iter=iter_d,
                    use_rollover_watchdog=True,
                    next_rollover_deadline=time.monotonic() + 0.01,
                    in_unplanned_reconnect=False,
                    id_scan_buf=bytearray(),
                    progress_at_stream_open=(0, 0),
                    live_max_at_stream_open=0,
                    recovery_wait_task=None,
                )
            )
            try:
                await asyncio.wait_for(cancel_started.wait(), timeout=1.5)
                pump_d.cancel()
                await asyncio.gather(pump_d, return_exceptions=True)
            finally:
                cancel_gate.set()

            # Part D2: exit/recovery race where prepare_rollover_task already returned uncommitted_resp -> released by finally
            uncommitted_resp2 = _TrackResp()

            async def _post_ready_then_recovery(*_a: object, **_kw: object) -> object:
                actor_d2.pending_recovery_fault = (
                    _m_ve_gemini_robin_pq_recovery._robin_classify_pq_fault(
                        "Deadline expired before operation could complete.",
                        grpc_status=4,
                    )
                )
                actor_d2.pending_recovery_epoch = actor_d2.recovery_epoch
                assert actor_d2.recovery_event is not None
                actor_d2.recovery_event.set()
                return uncommitted_resp2

            _ve_patch_global("_robin_post_http2_grpc", _post_ready_then_recovery)
            iter_d2 = _QueueIter()
            actor_d2 = _rr_make_actor(
                run_id="run_repro2_d2",
                conv_id="c_r2d2",
                req_id="r_r2d2",
                response=_TrackResp(it=iter_d2),
                iterator=iter_d2,
            )
            actor_d2.bard_mode_id = "mode_fixed"
            actor_d2.recovery_event = asyncio.Event()
            res_d2 = await asyncio.wait_for(
                actor_d2._pq_pump_single_stream_iteration(
                    cur_iter=iter_d2,
                    use_rollover_watchdog=True,
                    next_rollover_deadline=time.monotonic() + 0.01,
                    in_unplanned_reconnect=False,
                    id_scan_buf=bytearray(),
                    progress_at_stream_open=(0, 0),
                    live_max_at_stream_open=0,
                    recovery_wait_task=None,
                ),
                timeout=1.5,
            )
            assert res_d2[0] == "eof"
            assert uncommitted_resp2.released is True, (
                "Uncommitted rollover response returned on exit race must be released by finally"
            )
            assert uncommitted_resp2.arelease_calls == 1
            assert actor_d2.response is not uncommitted_resp2

            # Part E: prepare path shares single eff_timeout budget with _commit_pq_rollover_stream -> _rollover_ert_stream
            fake_clock_e = _FakeTime(2000.0)
            prev_t_e = _rr_set_actor_time(fake_clock_e)
            try:
                # E1: normal deduction (eff_timeout=1.0, prepare takes 0.4s -> ERT gets ~0.6s)
                post_timeouts_e1: list[object] = []
                ert_timeouts_e1: list[float | None] = []
                ert_called_e1 = asyncio.Event()
                new_iter_e1 = _QueueIter()

                async def _post_e1(*_a: object, **kw: object) -> object:
                    post_timeouts_e1.append(kw.get("timeout_s"))
                    fake_clock_e.now += 0.4
                    return _TrackResp(it=new_iter_e1)

                _ve_patch_global("_robin_post_http2_grpc", _post_e1)
                iter_e1 = _QueueIter()
                actor_e1 = _rr_make_actor(
                    run_id="run_repro2_e1",
                    conv_id="c_ert_budget",
                    req_id="r_e1",
                    response=_TrackResp(it=iter_e1),
                    iterator=iter_e1,
                )
                actor_e1.bard_mode_id = "mode_fixed"
                actor_e1.has_robin_tools = True
                actor_e1.ert_response = None
                actor_e1._pq_resume_timeout_seconds = 1.0
                actor_e1.recovery_event = None

                async def _fake_ert_rollover_e1(
                    *, timeout_s: float | None = None
                ) -> bool:
                    ert_timeouts_e1.append(timeout_s)
                    ert_called_e1.set()
                    return True

                _rr_setattr(actor_e1, "_rollover_ert_stream", _fake_ert_rollover_e1)
                pump_e1 = asyncio.create_task(
                    actor_e1._pq_pump_single_stream_iteration(
                        cur_iter=iter_e1,
                        use_rollover_watchdog=True,
                        next_rollover_deadline=2000.0,
                        in_unplanned_reconnect=False,
                        id_scan_buf=bytearray(),
                        progress_at_stream_open=(0, 0),
                        live_max_at_stream_open=0,
                        recovery_wait_task=None,
                    )
                )
                try:
                    await asyncio.wait_for(ert_called_e1.wait(), timeout=1.5)
                    new_iter_e1.q.put_nowait(None)
                    await asyncio.wait_for(pump_e1, timeout=1.5)
                finally:
                    new_iter_e1.q.put_nowait(None)
                    if not pump_e1.done():
                        pump_e1.cancel()
                        await asyncio.gather(pump_e1, return_exceptions=True)

                assert len(post_timeouts_e1) == 1
                assert isinstance(post_timeouts_e1[0], (int, float))
                assert 0.95 <= float(post_timeouts_e1[0]) <= 1.05, (
                    f"Expected prepare timeout_s ~1.0, got {post_timeouts_e1[0]!r}"
                )
                assert len(ert_timeouts_e1) == 1
                assert (
                    ert_timeouts_e1[0] is not None and 0.55 < ert_timeouts_e1[0] <= 0.65
                ), (
                    f"Expected ERT remaining timeout_s in (0.55, 0.65], got {ert_timeouts_e1[0]!r}"
                )

                # E2: over-budget clamp (eff_timeout=1.0, prepare takes 1.2s -> ERT clamped to 0.02s)
                ert_timeouts_e2: list[float | None] = []
                ert_called_e2 = asyncio.Event()
                new_iter_e2 = _QueueIter()

                async def _post_e2(*_a: object, **_kw: object) -> object:
                    fake_clock_e.now += 1.2
                    return _TrackResp(it=new_iter_e2)

                _ve_patch_global("_robin_post_http2_grpc", _post_e2)
                iter_e2 = _QueueIter()
                actor_e2 = _rr_make_actor(
                    run_id="run_repro2_e2",
                    conv_id="c_ert_budget",
                    req_id="r_e2",
                    response=_TrackResp(it=iter_e2),
                    iterator=iter_e2,
                )
                actor_e2.bard_mode_id = "mode_fixed"
                actor_e2.has_robin_tools = True
                actor_e2.ert_response = None
                actor_e2._pq_resume_timeout_seconds = 1.0
                actor_e2.recovery_event = None

                async def _fake_ert_rollover_e2(
                    *, timeout_s: float | None = None
                ) -> bool:
                    ert_timeouts_e2.append(timeout_s)
                    ert_called_e2.set()
                    return True

                _rr_setattr(actor_e2, "_rollover_ert_stream", _fake_ert_rollover_e2)
                pump_e2 = asyncio.create_task(
                    actor_e2._pq_pump_single_stream_iteration(
                        cur_iter=iter_e2,
                        use_rollover_watchdog=True,
                        next_rollover_deadline=fake_clock_e.monotonic(),
                        in_unplanned_reconnect=False,
                        id_scan_buf=bytearray(),
                        progress_at_stream_open=(0, 0),
                        live_max_at_stream_open=0,
                        recovery_wait_task=None,
                    )
                )
                try:
                    await asyncio.wait_for(ert_called_e2.wait(), timeout=1.5)
                    new_iter_e2.q.put_nowait(None)
                    await asyncio.wait_for(pump_e2, timeout=1.5)
                finally:
                    new_iter_e2.q.put_nowait(None)
                    if not pump_e2.done():
                        pump_e2.cancel()
                        await asyncio.gather(pump_e2, return_exceptions=True)

                assert len(ert_timeouts_e2) == 1
                assert ert_timeouts_e2[0] == 0.02, (
                    f"Expected over-budget ERT timeout_s clamped to 0.02, got {ert_timeouts_e2[0]!r}"
                )

                # E3: cross-retry does NOT reuse stale rollover_deadline from failed round 1
                e3_calls = 0
                fail_ev_e3 = asyncio.Event()
                ert_timeouts_e3: list[float | None] = []
                ert_called_e3 = asyncio.Event()
                new_iter_e3 = _QueueIter()

                async def _post_e3(*_a: object, **_kw: object) -> object:
                    nonlocal e3_calls
                    e3_calls += 1
                    if e3_calls == 1:
                        fake_clock_e.now += 1.2
                        fail_ev_e3.set()
                        return _robin_synthetic_response(504, "fail_round_1")
                    fake_clock_e.now += 0.3
                    return _TrackResp(it=new_iter_e3)

                _ve_patch_global("_robin_post_http2_grpc", _post_e3)
                iter_e3 = _QueueIter()
                actor_e3 = _rr_make_actor(
                    run_id="run_repro2_e3",
                    conv_id="c_ert_budget",
                    req_id="r_e3",
                    response=_TrackResp(it=iter_e3),
                    iterator=iter_e3,
                )
                actor_e3.bard_mode_id = "mode_fixed"
                actor_e3.has_robin_tools = True
                actor_e3.ert_response = None
                actor_e3._pq_resume_timeout_seconds = 1.0
                actor_e3._pq_rollover_retry_backoff_base_seconds = 5.0
                actor_e3.recovery_event = None

                async def _fake_ert_rollover_e3(
                    *, timeout_s: float | None = None
                ) -> bool:
                    ert_timeouts_e3.append(timeout_s)
                    ert_called_e3.set()
                    return True

                _rr_setattr(actor_e3, "_rollover_ert_stream", _fake_ert_rollover_e3)
                pump_e3 = asyncio.create_task(
                    actor_e3._pq_pump_single_stream_iteration(
                        cur_iter=iter_e3,
                        use_rollover_watchdog=True,
                        next_rollover_deadline=fake_clock_e.monotonic(),
                        in_unplanned_reconnect=False,
                        id_scan_buf=bytearray(),
                        progress_at_stream_open=(0, 0),
                        live_max_at_stream_open=0,
                        recovery_wait_task=None,
                    )
                )
                try:
                    await asyncio.wait_for(fail_ev_e3.wait(), timeout=1.5)
                    await _rr_yield_loop_tick()
                    await _rr_yield_loop_tick()
                    fake_clock_e.now += 6.0
                    iter_e3.q.put_nowait(b"wake_e3")
                    await asyncio.wait_for(ert_called_e3.wait(), timeout=1.5)
                    new_iter_e3.q.put_nowait(None)
                    await asyncio.wait_for(pump_e3, timeout=1.5)
                finally:
                    new_iter_e3.q.put_nowait(None)
                    if not pump_e3.done():
                        pump_e3.cancel()
                        await asyncio.gather(pump_e3, return_exceptions=True)

                assert e3_calls == 2
                assert len(ert_timeouts_e3) == 1
                assert (
                    ert_timeouts_e3[0] is not None and 0.65 < ert_timeouts_e3[0] <= 0.75
                ), (
                    f"Expected fresh round-2 ERT timeout_s in (0.65, 0.75], got {ert_timeouts_e3[0]!r}"
                )
            finally:
                _rr_set_actor_time(prev_t_e)
        finally:
            _ve_patch_global("GEMINI_PQ_ROLLOVER_SECONDS", orig_rollover_s)
            _ve_patch_global("_robin_post_http2_grpc", orig_post_h2)
            _ve_patch_global("_gemini_debug_log_event", orig_debug_log)
            _rr_cleanup_global_robin_state()

    _rr_run_async_with_task_guard(
        _run(),
        test_id="test_pq_slow_rollover_non_blocking_old_stream_and_cancel_cleanup_repro",
    )


# ---------------------------------------------------------------------------
# Case 29 [BUG_REPRO #3] grpc-status preserved on GeminiStreamError & Deadline expired classification
# ---------------------------------------------------------------------------
@selftest("gemini.robin", inline=True)
def test_grpc_status_preserved_on_stream_error_and_deadline_expired_classification_repro() -> (
    None
):
    """Mux & non-mux HTTP/2 stream errors preserve grpc_status; Deadline expired/exceeded classifies as transient."""

    async def _run() -> None:
        # Part A: _RobinMuxContent.iter_any preserves grpc_status=4
        mux_a, _, _, _ = _rr_make_stub_mux(auto_status=200)
        try:
            st_a = _RobinHTTP2StreamState(
                stream_id=7,
                queue=asyncio.Queue(),
                headers={
                    "grpc-status": "4",
                    "grpc-message": "Deadline%20expired%20before%20operation%20could%20complete.",
                },
                status=200,
            )
            st_a.queue.put_nowait(None)
            resp_a = _RobinMuxResponse(mux_a, st_a)
            caught_a: Exception | None = None
            try:
                async for _ in resp_a.content.iter_any():
                    pass
            except _m_ve_gemini_common_models.GeminiStreamError as exc:
                caught_a = exc
            assert caught_a is not None, (
                "Expected GeminiStreamError from _RobinMuxContent"
            )
            assert "Deadline expired before operation could complete." in str(caught_a)
            assert getattr(caught_a, "grpc_status", None) == 4, (
                f"Expected grpc_status=4 on GeminiStreamError, got {getattr(caught_a, 'grpc_status', None)!r}"
            )
        finally:
            mux_a.close_nowait()
            await _rr_yield_loop_tick()

        # Part B: _RobinHTTP2StreamContent.iter_any validates non-zero grpc-status trailer & preserves grpc_status=4
        reader_b = _rr_BlockingReader()
        writer_b = _rr_FakeWriter()
        conn_b = _rr_StubH2Conn(auto_status=200)
        tr_ev = h2.events.TrailersReceived(
            stream_id=1,
            headers=[
                (b"grpc-status", b"4"),
                (
                    b"grpc-message",
                    b"Deadline%20expired%20before%20operation%20could%20complete.",
                ),
            ],
        )
        end_ev = h2.events.StreamEnded(stream_id=1)
        conn_b.receive_events_queue.append([tr_ev, end_ev])
        reader_b.feed(b"raw")
        resp_b = _m_ve_gemini_robin_h2_mux._RobinHTTP2Response(
            200,
            {},
            reader=cast(asyncio.StreamReader, reader_b),
            writer=cast(asyncio.StreamWriter, writer_b),
            conn=cast(h2.connection.H2Connection, conn_b),
            stream_id=1,
        )
        caught_b: Exception | None = None
        try:
            async for _ in resp_b.content.iter_any():
                pass
        except _m_ve_gemini_common_models.GeminiStreamError as exc:
            caught_b = exc
        assert caught_b is not None, (
            "_RobinHTTP2StreamContent.iter_any must raise GeminiStreamError on non-zero grpc-status trailer"
        )
        assert getattr(caught_b, "grpc_status", None) == 4, (
            f"Expected grpc_status=4 on non-mux GeminiStreamError, got {getattr(caught_b, 'grpc_status', None)!r}"
        )

        # Part C: Deadline expired / DEADLINE EXCEEDED without header classifies as TRANSPORT_OR_RPC_TRANSIENT
        f1 = _m_ve_gemini_robin_pq_recovery._robin_classify_pq_fault(
            "Deadline expired before operation could complete."
        )
        assert f1.kind == "TRANSPORT_OR_RPC_TRANSIENT", (
            f"Expected TRANSPORT_OR_RPC_TRANSIENT for Deadline expired, got {f1.kind}"
        )
        f2 = _m_ve_gemini_robin_pq_recovery._robin_classify_pq_fault(
            "DEADLINE EXCEEDED"
        )
        assert f2.kind == "TRANSPORT_OR_RPC_TRANSIENT", (
            f"Expected TRANSPORT_OR_RPC_TRANSIENT for DEADLINE EXCEEDED, got {f2.kind}"
        )
        assert _m_ve_gemini_robin_pq_recovery._robin_is_transient_pq_stream_error(
            "Deadline expired before operation could complete."
        )

        # Part D: _RobinPqFaultError preserves fault.grpc_status
        f_with_gs = _m_ve_gemini_robin_pq_recovery._robin_classify_pq_fault(
            "Deadline expired before operation could complete.", grpc_status=4
        )
        ferr = _m_ve_gemini_robin_pq_recovery._RobinPqFaultError(
            "Deadline expired before operation could complete.", fault=f_with_gs
        )
        assert getattr(ferr, "grpc_status", None) == 4
        _rr_cleanup_global_robin_state()

    _rr_run_async_with_task_guard(
        _run(),
        test_id="test_grpc_status_preserved_on_stream_error_and_deadline_expired_classification_repro",
    )


# ---------------------------------------------------------------------------
# Case 30 [PRESERVATION #4] Baseline contracts for stream content, fault classification & rollover mux/auth
# ---------------------------------------------------------------------------
@selftest("gemini.robin", inline=True)
def test_pq_rollover_and_classification_baseline_preservation() -> None:
    """Preserves grpc-status=0/no-trailer stream end, non-transient classification, get_mux_timeout & avoid_mux semantics."""

    async def _run() -> None:
        orig_post_h2 = _m_ve_gemini_robin_auth._robin_post_http2_grpc

        # Part A: _RobinHTTP2StreamContent ends cleanly on grpc-status=0 and on no trailers
        for trailer_hdrs in (
            [(b"grpc-status", b"0")],
            [],
        ):
            r_ok = _rr_BlockingReader()
            w_ok = _rr_FakeWriter()
            c_ok = _rr_StubH2Conn(auto_status=200)
            evs: list[object] = [
                h2.events.DataReceived(
                    stream_id=1, data=b"ok_chunk", flow_controlled_length=8
                )
            ]
            if trailer_hdrs:
                evs.append(
                    h2.events.TrailersReceived(stream_id=1, headers=trailer_hdrs)
                )
            evs.append(h2.events.StreamEnded(stream_id=1))
            c_ok.receive_events_queue.append(evs)
            r_ok.feed(b"raw")
            resp_ok = _m_ve_gemini_robin_h2_mux._RobinHTTP2Response(
                200,
                {},
                reader=cast(asyncio.StreamReader, r_ok),
                writer=cast(asyncio.StreamWriter, w_ok),
                conn=cast(h2.connection.H2Connection, c_ok),
                stream_id=1,
            )
            got = bytearray()
            async for chunk in resp_ok.content.iter_any():
                got.extend(chunk)
            assert bytes(got) == b"ok_chunk"

        # Part B: Non-transient errors are NOT misclassified as TRANSPORT_OR_RPC_TRANSIENT
        for msg, gs in (
            ("unauthenticated request", 16),
            ("permission denied", 7),
            ("resource exhausted quota", 8),
            ("invalid argument", 3),
            ("unexpected opaque server payload", None),
        ):
            fault = _m_ve_gemini_robin_pq_recovery._robin_classify_pq_fault(
                msg, grpc_status=gs
            )
            assert fault.kind != "TRANSPORT_OR_RPC_TRANSIENT", (
                f"Non-transient error ({msg!r}, gs={gs}) misclassified as transient: {fault}"
            )

        # Part C: get_mux_timeout preserves healthy mux, non-401 skips force token refresh, open_timeout triggers avoid_mux
        class _HealthyMux:
            def __init__(self) -> None:
                self.closed = False
                self.draining = False

        healthy_mux = _HealthyMux()
        stalled_mux = _HealthyMux()
        force_refresh_calls = 0

        actor = _rr_make_actor(
            run_id="run_pres4",
            conv_id="c_p4",
            req_id="r_p4",
            response=_rr_StubResp(mux=healthy_mux),
            has_robin_tools=False,
        )
        actor.bard_mode_id = "mode_fixed"
        actor.credential = object()
        actor.token_refresher = object()
        actor._pq_resume_timeout_seconds = 0.2

        async def _track_refresh(*, force: bool = False) -> bool:
            nonlocal force_refresh_calls
            if force:
                force_refresh_calls += 1
            return True

        _rr_setattr(actor, "_ensure_fresh_access_token", _track_refresh)

        seen_avoid: list[object] = []
        step = 0

        async def _post_seq(*_a: object, **kw: object) -> object:
            nonlocal step
            step += 1
            seen_avoid.append(kw.get("avoid_mux"))
            if step == 1:
                r_gm = _robin_synthetic_response(504, "get_mux timed out")
                _rr_setattr(r_gm, "_synthetic_error_kind", "get_mux_timeout")
                return r_gm
            if step == 2:
                return _rr_StubResp(status=503)
            if step == 3:
                r_ot = _robin_synthetic_response(504, "open timed out")
                _rr_setattr(r_ot, "_synthetic_error_kind", "open_timeout")
                _rr_setattr(r_ot, "_mux", stalled_mux)
                return r_ot
            return _rr_StubResp(status=200)

        _ve_patch_global("_robin_post_http2_grpc", _post_seq)
        try:
            assert await actor._rollover_pq_stream() is False
            assert actor._last_pq_rollover_failed_mux is None
            assert healthy_mux.closed is False and healthy_mux.draining is False

            assert await actor._rollover_pq_stream() is False
            assert force_refresh_calls == 0

            assert await actor._rollover_pq_stream() is False
            assert actor._last_pq_rollover_failed_mux is stalled_mux

            assert (
                await actor._call_rollover_pq_stream(
                    avoid_mux=actor._last_pq_rollover_failed_mux
                )
                is True
            )
            assert seen_avoid[-1] is stalled_mux
            assert actor._last_pq_rollover_failed_mux is None
        finally:
            _ve_patch_global("_robin_post_http2_grpc", orig_post_h2)
            _rr_cleanup_global_robin_state()

    _rr_run_async_with_task_guard(
        _run(),
        test_id="test_pq_rollover_and_classification_baseline_preservation",
    )


@selftest("gemini.robin", inline=True)
def test_robin_pq_rollover_budget_decoupled_from_token_refresh() -> None:
    """PQ rollover bounds token refresh budget, degrades on timeout with 0 WARNING, and logs budget telemetry."""

    async def _run() -> None:
        orig_post_h2 = _ve_get_global("_robin_post_http2_grpc")
        orig_debug_log = _ve_get_global("_gemini_debug_log_event")
        orig_warn = _m_ve_gemini_robin_actor._llm_log.warning
        warnings_seen: list[str] = []
        debug_events: list[tuple[str, str, dict[str, object]]] = []

        def _capture_warn(msg: object, *args: object, **_kw: object) -> None:
            warnings_seen.append(str(msg) % args if args else str(msg))

        def _capture_debug(
            session_id: str, event: str, payload: dict[str, object]
        ) -> None:
            debug_events.append((session_id, event, dict(payload)))

        _rr_setattr(_m_ve_gemini_robin_actor._llm_log, "warning", _capture_warn)
        _ve_patch_global("_gemini_debug_log_event", _capture_debug)
        try:
            # Part (a): Deterministic timeout on token refresh degrades to existing access_token
            # and leaves sufficient open_stream budget with 0 WARNING (no wall-clock sleep dependency).
            seen_post_timeouts: list[float] = []
            seen_part_a_refresh_to: list[float | None] = []

            class _NeedRefreshCred:
                def needs_refresh(self) -> bool:
                    return True

            async def _timeout_refresher_a(
                _sess: object,
                _cred: object,
                *,
                force_refresh: bool = False,
                timeout_s: float | None = None,
            ) -> str:
                _ = force_refresh
                seen_part_a_refresh_to.append(timeout_s)
                raise asyncio.TimeoutError("simulated refresh timeout")

            async def _ok_post(*_a: object, **kw: object) -> object:
                t_val = kw.get("timeout_s")
                seen_post_timeouts.append(
                    float(t_val) if isinstance(t_val, (int, float)) else 0.0
                )
                return _rr_StubResp(status=200)

            _ve_patch_global("_robin_post_http2_grpc", _ok_post)
            actor_a = _rr_make_actor(
                run_id="run_d1_decouple_a", conv_id="c_d1_a", req_id="r_d1_a"
            )
            actor_a.bard_mode_id = "mode_fixed"
            actor_a.access_token = "tok_existing_fallback"
            actor_a.credential = _NeedRefreshCred()
            actor_a.token_refresher = _timeout_refresher_a
            actor_a._token_refresh_timeout_seconds = 10.0

            resp_a = await actor_a._prepare_pq_rollover_stream(
                timeout_s=10.0, reason="planned_270s"
            )
            assert resp_a is not None and resp_a.status == 200, (
                f"Expected degraded rollover to succeed using existing token, got {resp_a}"
            )
            assert (
                len(seen_part_a_refresh_to) == 1
                and seen_part_a_refresh_to[0] is not None
                and abs(seen_part_a_refresh_to[0] - 4.0) < 0.05
            ), f"Expected 40% refresh budget (~4.0s), got {seen_part_a_refresh_to}"
            assert len(seen_post_timeouts) == 1, (
                f"Expected _robin_post_http2_grpc to be called once, got {seen_post_timeouts}"
            )
            assert seen_post_timeouts[0] >= 5.0, (
                f"Expected remaining open_stream budget >= 5.0s, got {seen_post_timeouts[0]:.3f}s"
            )
            assert warnings_seen == [], (
                f"Expected 0 WARNING on bounded token refresh timeout: {warnings_seen}"
            )

            # Part (b): fake clock + 15.0s budget; refresh advances clock by 10s then fails fast.
            debug_events.clear()
            fake_clock = [1000.0]

            class _FakeTime:
                def __init__(self, real_mod: object) -> None:
                    self._real = real_mod

                def monotonic(self) -> float:
                    return fake_clock[0]

                def time(self) -> float:
                    return 1700000000.0 + fake_clock[0]

                def __getattr__(self, name: str) -> object:
                    return getattr(self._real, name)

            orig_time = _rr_set_actor_time(_FakeTime(time))
            try:

                async def _slow_fail_refresher(
                    _sess: object, _cred: object, *, force_refresh: bool = False
                ) -> str:
                    _ = force_refresh
                    fake_clock[0] += 10.0
                    raise RuntimeError("simulated keychain timeout")

                async def _post_504(*_a: object, **kw: object) -> object:
                    err_out = kw.get("err_out")
                    if isinstance(err_out, dict):
                        err_out["phase"] = "open_stream"
                        err_out["error_kind"] = "open_timeout"
                    r = _robin_synthetic_response(504, "open timed out")
                    _rr_setattr(r, "_synthetic_error_kind", "open_timeout")
                    return r

                _ve_patch_global("_robin_post_http2_grpc", _post_504)
                actor_b = _rr_make_actor(
                    run_id="run_d1_decouple_b", conv_id="c_d1_b", req_id="r_d1_b"
                )
                actor_b.bard_mode_id = "mode_fixed"
                actor_b.access_token = "tok_existing_b"
                actor_b.credential = _NeedRefreshCred()
                actor_b.token_refresher = _slow_fail_refresher

                resp_b = await actor_b._prepare_pq_rollover_stream(
                    timeout_s=15.0, reason="planned_270s"
                )
                assert resp_b is None
                fail_evs = [
                    ev[2] for ev in debug_events if ev[1] == "pq_rollover_failed"
                ]
                assert len(fail_evs) == 1
                ev = fail_evs[0]
                elapsed_val = ev.get("token_refresh_elapsed_s")
                open_to_val = ev.get("open_timeout_s")
                assert isinstance(elapsed_val, float) and elapsed_val >= 9.9, (
                    f"Expected token_refresh_elapsed_s >= 9.9, got {ev}"
                )
                assert isinstance(open_to_val, float) and open_to_val <= 5.1, (
                    f"Expected open_timeout_s <= 5.1, got {ev}"
                )
                assert ev.get("token_refresh_failed") is True, f"got {ev}"
                assert ev.get("budget_starved") is True, f"got {ev}"

                # Sub-case (c): No access_token (non-degradable) -> full budget minus reserve,
                # passed through to token_refresher; tiny rem stays bounded; failure returns None without posting.
                seen_refresher_timeouts: list[float | None] = []
                seen_wait_for_timeouts: list[float | None] = []
                orig_wait_for = asyncio.wait_for

                def _capture_wait_for(
                    aw: Awaitable[object], *args: object, **kwargs: object
                ) -> Awaitable[object]:
                    t_val = args[0] if args else kwargs.get("timeout")
                    seen_wait_for_timeouts.append(
                        float(t_val) if isinstance(t_val, (int, float)) else None
                    )
                    return orig_wait_for(
                        aw,
                        timeout=(
                            float(t_val) if isinstance(t_val, (int, float)) else None
                        ),
                    )

                async def _recording_refresher(
                    _sess: object,
                    _cred: object,
                    *,
                    force_refresh: bool = False,
                    timeout_s: float | None = None,
                ) -> str:
                    _ = force_refresh
                    seen_refresher_timeouts.append(timeout_s)
                    return "tok_refreshed_non_degradable"

                _ve_patch_global("_robin_post_http2_grpc", _ok_post)
                _rr_setattr(asyncio, "wait_for", _capture_wait_for)
                try:
                    for total_budget, expected_refresh in (
                        (15.0, 11.25),
                        (25.0, 18.75),
                        (0.05, 0.05),
                    ):
                        seen_refresher_timeouts.clear()
                        seen_wait_for_timeouts.clear()
                        actor_c = _rr_make_actor(
                            run_id="run_d1_c", conv_id="c_d1_c", req_id="r_d1_c"
                        )
                        actor_c.bard_mode_id = "mode_fixed"
                        actor_c.access_token = ""
                        actor_c.credential = _NeedRefreshCred()
                        actor_c.token_refresher = _recording_refresher
                        resp_c = await actor_c._prepare_pq_rollover_stream(
                            timeout_s=total_budget, reason="planned_270s"
                        )
                        assert resp_c is not None and resp_c.status == 200
                        assert len(seen_refresher_timeouts) == 1
                        got_to = seen_refresher_timeouts[0]
                        assert (
                            got_to is not None and abs(got_to - expected_refresh) < 0.01
                        ), (
                            f"total={total_budget}: expected refresh timeout {expected_refresh}, got {got_to}"
                        )
                        expected_outer = expected_refresh + min(
                            0.35, expected_refresh * 0.2
                        )
                        assert (
                            seen_wait_for_timeouts
                            and seen_wait_for_timeouts[0] is not None
                            and abs(seen_wait_for_timeouts[0] - expected_outer) < 0.01
                        ), (
                            f"total={total_budget}: expected outer wait_for {expected_outer}, got {seen_wait_for_timeouts}"
                        )

                    # Degradable path (existing access_token) scales proportionally (40%) without 6.0s cap.
                    seen_refresher_timeouts.clear()
                    actor_c_deg = _rr_make_actor(
                        run_id="run_d1_c_deg", conv_id="c_d1_cd", req_id="r_d1_cd"
                    )
                    actor_c_deg.bard_mode_id = "mode_fixed"
                    actor_c_deg.access_token = "tok_existing_deg"
                    actor_c_deg.credential = _NeedRefreshCred()
                    actor_c_deg.token_refresher = _recording_refresher
                    resp_c_deg = await actor_c_deg._prepare_pq_rollover_stream(
                        timeout_s=25.0, reason="planned_270s"
                    )
                    assert resp_c_deg is not None and resp_c_deg.status == 200
                    assert (
                        len(seen_refresher_timeouts) == 1
                        and seen_refresher_timeouts[0] is not None
                        and abs(seen_refresher_timeouts[0] - 10.0) < 0.01
                    ), (
                        f"Expected proportional 40% (10.0s) without 6.0s cap, got {seen_refresher_timeouts}"
                    )
                finally:
                    _rr_setattr(asyncio, "wait_for", orig_wait_for)

                # Empty token + refresher fails -> fast-fail None without sending empty Bearer.
                debug_events.clear()
                post_called_empty = [0]

                async def _counting_post(*_a: object, **_kw: object) -> object:
                    post_called_empty[0] += 1
                    return _rr_StubResp(status=200)

                async def _failing_refresher_empty(
                    _sess: object,
                    _cred: object,
                    *,
                    force_refresh: bool = False,
                    timeout_s: float | None = None,
                ) -> str:
                    _ = (force_refresh, timeout_s)
                    raise RuntimeError("refresh failed with empty token")

                _ve_patch_global("_robin_post_http2_grpc", _counting_post)
                actor_empty = _rr_make_actor(
                    run_id="run_d1_empty", conv_id="c_d1_e", req_id="r_d1_e"
                )
                actor_empty.bard_mode_id = "mode_fixed"
                actor_empty.access_token = ""
                actor_empty.credential = _NeedRefreshCred()
                actor_empty.token_refresher = _failing_refresher_empty
                resp_empty = await actor_empty._prepare_pq_rollover_stream(
                    timeout_s=15.0, reason="planned_270s"
                )
                assert resp_empty is None
                assert post_called_empty[0] == 0, (
                    "Must not call _robin_post_http2_grpc with empty Bearer token"
                )
                empty_fail_evs = [
                    ev[2] for ev in debug_events if ev[1] == "pq_rollover_failed"
                ]
                assert len(empty_fail_evs) == 1
                assert empty_fail_evs[0].get("error_kind") == "token_refresh_failed"

                # Sub-case (d): 401 force refresh passes proportional 75% budget (11.25s on 15.0s)
                # and fail_seq guard blocks resending stale 401 token on both error and silent "".
                debug_events.clear()
                force_seen_timeouts: list[float | None] = []
                post_401_calls = [0]

                async def _post_401(*_a: object, **_kw: object) -> object:
                    post_401_calls[0] += 1
                    return _rr_StubResp(status=401)

                async def _refresher_401_fail(
                    _sess: object,
                    _cred: object,
                    *,
                    force_refresh: bool = False,
                    timeout_s: float | None = None,
                ) -> str:
                    if force_refresh:
                        force_seen_timeouts.append(timeout_s)
                        raise RuntimeError("401 force refresh failed")
                    return "tok_initial_401"

                _ve_patch_global("_robin_post_http2_grpc", _post_401)
                actor_401 = _rr_make_actor(
                    run_id="run_d1_401", conv_id="c_d1_401", req_id="r_d1_401"
                )
                actor_401.bard_mode_id = "mode_fixed"
                actor_401.access_token = "tok_initial_401"
                actor_401.credential = _NeedRefreshCred()
                actor_401.token_refresher = _refresher_401_fail
                resp_401 = await actor_401._prepare_pq_rollover_stream(
                    timeout_s=15.0, reason="planned_270s"
                )
                assert resp_401 is None
                assert post_401_calls[0] == 1, (
                    f"401 refresh failure must not resend stale token, got {post_401_calls[0]} posts"
                )
                assert (
                    len(force_seen_timeouts) == 1
                    and force_seen_timeouts[0] is not None
                    and abs(force_seen_timeouts[0] - 11.25) < 0.01
                ), (
                    f"Expected 401 force refresh budget ~11.25s, got {force_seen_timeouts}"
                )

                # Silent "" return from 401 force refresher must increment _token_refresh_fail_seq
                # and block resending stale token, while logging live open_timeout_s.
                debug_events.clear()
                post_401_calls[0] = 0

                async def _refresher_401_silent_empty(
                    _sess: object,
                    _cred: object,
                    *,
                    force_refresh: bool = False,
                    timeout_s: float | None = None,
                ) -> str:
                    _ = timeout_s
                    if force_refresh:
                        fake_clock[0] += 9.0
                        return ""
                    return "tok_initial_401_empty"

                actor_401_empty = _rr_make_actor(
                    run_id="run_d1_401_empty",
                    conv_id="c_d1_401_e",
                    req_id="r_d1_401_e",
                )
                actor_401_empty.bard_mode_id = "mode_fixed"
                actor_401_empty.access_token = "tok_initial_401_empty"
                actor_401_empty.credential = _NeedRefreshCred()
                actor_401_empty.token_refresher = _refresher_401_silent_empty
                seq_before_empty = actor_401_empty._token_refresh_fail_seq
                resp_401_empty = await actor_401_empty._prepare_pq_rollover_stream(
                    timeout_s=15.0, reason="planned_270s"
                )
                assert resp_401_empty is None
                assert actor_401_empty._token_refresh_fail_seq == seq_before_empty + 1
                assert post_401_calls[0] == 1, (
                    f"Silent empty 401 refresh must not resend stale token, got {post_401_calls[0]}"
                )
                ev_401_empty = [
                    ev[2] for ev in debug_events if ev[1] == "pq_rollover_failed"
                ]
                assert len(ev_401_empty) == 1
                assert ev_401_empty[0].get("error_kind") == "auth_401_refresh_failed"
                open_to_401 = ev_401_empty[0].get("open_timeout_s")
                assert isinstance(open_to_401, float) and open_to_401 <= 6.1, (
                    f"Expected live open_timeout_s <= 6.1 after 9s elapsed, got {ev_401_empty[0]}"
                )
                assert ev_401_empty[0].get("budget_starved") is True, (
                    f"Expected live budget_starved=True, got {ev_401_empty[0]}"
                )

                # Sub-case (e): Weak-network refresh takes 6.0s (even with timeout degradation),
                # leaving open_timeout_s=9.0s (>= 7.5s) -> NOT budget_starved, bad_mux IS evicted.
                debug_events.clear()
                bad_mux = object()

                async def _timeout_6s_refresher(
                    _sess: object,
                    _cred: object,
                    *,
                    force_refresh: bool = False,
                    timeout_s: float | None = None,
                ) -> str:
                    _ = (force_refresh, timeout_s)
                    fake_clock[0] += 6.0
                    raise asyncio.TimeoutError("simulated 6s refresh timeout")

                async def _post_bad_mux_504(*_a: object, **kw: object) -> object:
                    err_out = kw.get("err_out")
                    if isinstance(err_out, dict):
                        err_out["phase"] = "open_stream"
                        err_out["error_kind"] = "open_timeout"
                        err_out["attempted_mux"] = bad_mux
                    r = _robin_synthetic_response(504, "bad mux open timed out")
                    _rr_setattr(r, "_synthetic_error_kind", "open_timeout")
                    _rr_setattr(r, "_mux", bad_mux)
                    return r

                _ve_patch_global("_robin_post_http2_grpc", _post_bad_mux_504)
                actor_e = _rr_make_actor(
                    run_id="run_d1_e",
                    conv_id="c_d1_e",
                    req_id="r_d1_e",
                    response=_rr_StubResp(mux=bad_mux),
                )
                actor_e.bard_mode_id = "mode_fixed"
                actor_e.access_token = "tok_existing_e"
                actor_e.credential = _NeedRefreshCred()
                actor_e.token_refresher = _timeout_6s_refresher
                resp_e = await actor_e._prepare_pq_rollover_stream(
                    timeout_s=15.0, reason="planned_270s"
                )
                assert resp_e is None
                ev_e_list = [
                    ev[2] for ev in debug_events if ev[1] == "pq_rollover_failed"
                ]
                assert len(ev_e_list) == 1
                ev_e = ev_e_list[0]
                assert ev_e.get("token_refresh_timed_out") is True, f"got {ev_e}"
                assert ev_e.get("budget_starved") is False, f"got {ev_e}"
                assert ev_e.get("triggered_avoid_mux") is True, f"got {ev_e}"
                assert actor_e._last_pq_rollover_failed_mux is bad_mux
            finally:
                _rr_set_actor_time(orig_time)

            # Sub-case (f): Real GeminiHTTPClient.ensure_access_token timeout inside PQ rollover ->
            # strict 0 WARNING and token_refresh_timed_out is True.
            warnings_seen.clear()
            debug_events.clear()
            orig_read_app_f = _ve_get_global("_gemini_read_gemini_app_credentials")

            def _empty_creds_f() -> list[
                _m_ve_gemini_common_models.GeminiOAuthCredential
            ]:
                return []

            class _TimeoutOAuthSession:
                def post(
                    self,
                    url: str,
                    *,
                    data: object = None,
                    headers: object = None,
                    timeout: object = None,
                ) -> object:
                    _ = (url, data, headers, timeout)

                    class _TimeoutCM:
                        async def __aenter__(self) -> object:
                            raise asyncio.TimeoutError(
                                "simulated OAuth connect timeout"
                            )

                        async def __aexit__(
                            self, exc_type: object, exc: object, tb: object
                        ) -> bool:
                            _ = (exc_type, exc, tb)
                            return False

                    return _TimeoutCM()

            _ve_patch_global("_gemini_read_gemini_app_credentials", _empty_creds_f)
            _ve_patch_global("_robin_post_http2_grpc", _ok_post)
            try:
                real_client = GeminiHTTPClient([])
                real_cred = _m_ve_gemini_common_models.GeminiOAuthCredential(
                    credential_id="cred_d1_real_to_f",
                    access_token="tok_existing_f",
                    refresh_token="rt_d1_f",
                    expiry=time.time() - 60.0,
                    auth_method="gemini_app",
                )
                actor_f = _rr_make_actor(
                    run_id="run_d1_f", conv_id="c_d1_f", req_id="r_d1_f"
                )
                actor_f.http_session = cast(
                    aiohttp.ClientSession, _TimeoutOAuthSession()
                )
                actor_f.bard_mode_id = "mode_fixed"
                actor_f.access_token = "tok_existing_f"
                actor_f.credential = real_cred
                actor_f.token_refresher = real_client.ensure_access_token
                resp_f = await actor_f._prepare_pq_rollover_stream(
                    timeout_s=0.4, reason="planned_270s"
                )
                assert resp_f is not None and resp_f.status == 200
                assert warnings_seen == [], (
                    f"Real client timeout in PQ rollover must emit 0 WARNING: {warnings_seen}"
                )
            finally:
                _ve_patch_global("_gemini_read_gemini_app_credentials", orig_read_app_f)
                with _m_ve_gemini_robin_auth._GEMINI_RUNTIME_TOKEN_LOCK:
                    _m_ve_gemini_robin_auth._GEMINI_RUNTIME_TOKEN_CACHE.pop(
                        "cred_d1_real_to_f", None
                    )

            # Sub-case (g): _rollover_ert_stream shares a single deadline, splits refresh budget,
            # degrades on timeout when access_token exists, fails closed when empty, and tolerates legacy monkeypatch.
            orig_open_ert = _ve_get_global("_robin_open_execute_remote_tools_stream")
            ert_seen_timeouts: list[float | None] = []
            ert_open_timeouts: list[float | None] = []

            class _EmptyErtIter:
                def __aiter__(self) -> _EmptyErtIter:
                    return self

                async def __anext__(self) -> bytes:
                    raise StopAsyncIteration

            async def _fake_open_ert(
                *_a: object, **kw: object
            ) -> tuple[object, object]:
                t_val = kw.get("timeout_s")
                ert_open_timeouts.append(
                    float(t_val) if isinstance(t_val, (int, float)) else None
                )
                return (_rr_StubResp(status=200), _EmptyErtIter())

            async def _ert_refresher_new(
                _sess: object,
                _cred: object,
                *,
                force_refresh: bool = False,
                timeout_s: float | None = None,
            ) -> str:
                _ = force_refresh
                ert_seen_timeouts.append(timeout_s)
                return "tok_ert_fresh"

            _ve_patch_global("_robin_open_execute_remote_tools_stream", _fake_open_ert)
            actor_g1: _RobinRunActor | None = None
            actor_g2: _RobinRunActor | None = None
            actor_g3: _RobinRunActor | None = None
            actor_g4: _RobinRunActor | None = None
            actor_g5: _RobinRunActor | None = None
            try:
                actor_g1 = _rr_make_actor(
                    run_id="run_d1_g1", conv_id="c_d1_g1", req_id="r_d1_g1"
                )
                actor_g1.access_token = "tok_ert_old"
                actor_g1.credential = _NeedRefreshCred()
                actor_g1.token_refresher = _ert_refresher_new
                ok_g1 = await actor_g1._rollover_ert_stream(timeout_s=18.5)
                assert ok_g1 is True
                assert (
                    len(ert_seen_timeouts) == 1
                    and ert_seen_timeouts[0] is not None
                    and abs(ert_seen_timeouts[0] - 7.4) < 0.05
                ), (
                    f"ERT rollover with fallback token must pass 40% (~7.4s), got {ert_seen_timeouts}"
                )

                # Large ERT timeout_s=60.0 must cap refresh budget at GEMINI_CONNECT_TIMEOUT_SECONDS (15.0s).
                assert float(_ve_get_global("GEMINI_CONNECT_TIMEOUT_SECONDS")) == 15.0
                ert_seen_timeouts.clear()
                actor_g5 = _rr_make_actor(
                    run_id="run_d1_g5", conv_id="c_d1_g5", req_id="r_d1_g5"
                )
                actor_g5.access_token = "tok_ert_old"
                actor_g5.credential = _NeedRefreshCred()
                actor_g5.token_refresher = _ert_refresher_new
                ok_g5 = await actor_g5._rollover_ert_stream(timeout_s=60.0)
                assert ok_g5 is True
                assert (
                    len(ert_seen_timeouts) == 1
                    and ert_seen_timeouts[0] is not None
                    and abs(ert_seen_timeouts[0] - 15.0) < 0.05
                ), (
                    f"ERT rollover timeout_s=60.0 must cap refresh at 15.0s, got {ert_seen_timeouts}"
                )

                # Existing token + refresh TimeoutError -> degrades to existing token using remaining shared deadline.
                ert_open_timeouts.clear()
                ert_clock = [3000.0]

                class _ErtFakeTime:
                    def __init__(self, real_mod: object) -> None:
                        self._real = real_mod

                    def monotonic(self) -> float:
                        return ert_clock[0]

                    def time(self) -> float:
                        return 1700000000.0 + ert_clock[0]

                    def __getattr__(self, name: str) -> object:
                        return getattr(self._real, name)

                async def _ert_timeout_refresher(
                    _sess: object,
                    _cred: object,
                    *,
                    force_refresh: bool = False,
                    timeout_s: float | None = None,
                ) -> str:
                    _ = (force_refresh, timeout_s)
                    ert_clock[0] += 5.0
                    raise asyncio.TimeoutError("simulated ERT refresh timeout")

                orig_ert_time = _rr_set_actor_time(_ErtFakeTime(time))
                try:
                    actor_g3 = _rr_make_actor(
                        run_id="run_d1_g3", conv_id="c_d1_g3", req_id="r_d1_g3"
                    )
                    actor_g3.access_token = "tok_ert_fallback"
                    actor_g3.credential = _NeedRefreshCred()
                    actor_g3.token_refresher = _ert_timeout_refresher
                    ok_g3 = await actor_g3._rollover_ert_stream(timeout_s=18.5)
                    assert ok_g3 is True, (
                        "ERT rollover with existing token must degrade on refresh timeout"
                    )
                    assert (
                        len(ert_open_timeouts) == 1
                        and ert_open_timeouts[0] is not None
                        and abs(ert_open_timeouts[0] - 13.5) < 0.05
                    ), (
                        f"ERT open must use remaining shared deadline (~13.5s), got {ert_open_timeouts}"
                    )

                    # Empty token + refresh TimeoutError -> fails closed without opening ERT stream.
                    ert_open_timeouts.clear()
                    actor_g4 = _rr_make_actor(
                        run_id="run_d1_g4", conv_id="c_d1_g4", req_id="r_d1_g4"
                    )
                    actor_g4.access_token = ""
                    actor_g4.credential = _NeedRefreshCred()
                    actor_g4.token_refresher = _ert_timeout_refresher
                    ok_g4 = await actor_g4._rollover_ert_stream(timeout_s=18.5)
                    assert ok_g4 is False
                    assert ert_open_timeouts == [], (
                        f"ERT rollover with empty token must not open stream on timeout, got {ert_open_timeouts}"
                    )
                finally:
                    _rr_set_actor_time(orig_ert_time)

                # Legacy monkeypatched _ensure_fresh_access_token without timeout_s parameter.
                legacy_called = [0]

                async def _legacy_ensure(*, force: bool = False) -> str:
                    _ = force
                    legacy_called[0] += 1
                    return "tok_ert_legacy"

                actor_g2 = _rr_make_actor(
                    run_id="run_d1_g2", conv_id="c_d1_g2", req_id="r_d1_g2"
                )
                actor_g2.access_token = "tok_ert_legacy"
                _rr_setattr(actor_g2, "_ensure_fresh_access_token", _legacy_ensure)
                ok_g2 = await actor_g2._rollover_ert_stream(timeout_s=12.0)
                assert ok_g2 is True and legacy_called[0] == 1
            finally:
                for ag in (actor_g1, actor_g2, actor_g3, actor_g4, actor_g5):
                    if ag is not None:
                        for bg in (ag.ert_pump_task, ag.presence_task):
                            if bg is not None and not bg.done():
                                bg.cancel()
                        bg_list = [
                            bg
                            for bg in (ag.ert_pump_task, ag.presence_task)
                            if bg is not None
                        ]
                        if bg_list:
                            await asyncio.gather(*bg_list, return_exceptions=True)
                _ve_patch_global(
                    "_robin_open_execute_remote_tools_stream", orig_open_ert
                )

            # Sub-case (h): Concurrent ERT/presence refresh failure incrementing shared
            # _token_refresh_fail_seq must NOT break PQ rollover 401 recovery when PQ's
            # own force refresh succeeds.
            pq_h_calls = [0]

            async def _pq_401_then_200(*_a: object, **_kw: object) -> object:
                pq_h_calls[0] += 1
                if pq_h_calls[0] == 1:
                    return _rr_StubResp(status=401)
                return _rr_StubResp(status=200)

            class _FreshCredH:
                def needs_refresh(self) -> bool:
                    return False

            actor_h = _rr_make_actor(
                run_id="run_d1_h", conv_id="c_d1_h", req_id="r_d1_h"
            )
            actor_h.bard_mode_id = "mode_fixed"
            actor_h.access_token = "tok_h_stale"
            actor_h.credential = _FreshCredH()

            async def _concurrent_seq_bump_refresher(
                _sess: object,
                _cred: object,
                *,
                force_refresh: bool = False,
                timeout_s: float | None = None,
            ) -> str:
                _ = (force_refresh, timeout_s)
                # Simulate a concurrent ERT/presence refresh failure bumping shared seq.
                actor_h._token_refresh_fail_seq += 1
                return "tok_h_recovered"

            actor_h.token_refresher = _concurrent_seq_bump_refresher
            _ve_patch_global("_robin_post_http2_grpc", _pq_401_then_200)
            resp_h = await actor_h._prepare_pq_rollover_stream(
                timeout_s=10.0, reason="planned_270s"
            )
            assert resp_h is not None and resp_h.status == 200, (
                "Concurrent _token_refresh_fail_seq bump must not fail PQ 401 recovery"
            )
            assert pq_h_calls[0] == 2
            assert actor_h.access_token == "tok_h_recovered"

            # Sub-case (i): Legacy refresher without timeout_s parameter under tight budget
            # gets exact wait_timeout == refresh_timeout (no +0.25s grace), and non-h2_post
            # TimeoutError refreshes open_timeout_s & budget_starved before emitting debug event.
            orig_wf_i = asyncio.wait_for
            orig_time_i = _m_ve_gemini_robin_actor.time
            fake_now_i = [2000.0]
            inner_wf_timeouts: list[float | None] = []

            class _FakeActorTimeI:
                def monotonic(self) -> float:
                    return fake_now_i[0]

                def time(self) -> float:
                    return orig_time_i.time()

            async def _capture_wf_i(
                aw: Awaitable[object], *args: object, **kwargs: object
            ) -> object:
                to_val = kwargs.get("timeout")
                if to_val is None and args:
                    to_val = args[0]
                inner_wf_timeouts.append(
                    float(to_val) if isinstance(to_val, (int, float)) else None
                )
                return await orig_wf_i(
                    aw,
                    timeout=float(to_val) if isinstance(to_val, (int, float)) else None,
                )

            async def _legacy_slow_refresher(
                _sess: object, _cred: object, *, force_refresh: bool = False
            ) -> str:
                _ = force_refresh
                fake_now_i[0] += 0.08
                raise asyncio.TimeoutError("simulated tight timeout")

            debug_events.clear()
            actor_i = _rr_make_actor(
                run_id="run_d1_i", conv_id="c_d1_i", req_id="r_d1_i"
            )
            actor_i.bard_mode_id = "mode_fixed"
            actor_i.access_token = ""
            actor_i.credential = _NeedRefreshCred()
            actor_i.token_refresher = _legacy_slow_refresher
            _rr_set_actor_time(_FakeActorTimeI())
            _rr_setattr(asyncio, "wait_for", _capture_wf_i)
            try:
                resp_i = await actor_i._prepare_pq_rollover_stream(
                    timeout_s=0.10, reason="planned_270s"
                )
            finally:
                _rr_setattr(asyncio, "wait_for", orig_wf_i)
                _rr_set_actor_time(orig_time_i)

            assert resp_i is None
            # Outer wait_for is 0.075 + min(0.35, 0.075*0.2) = 0.09; inner wait_for must be
            # exact 0.075 (no +0.25s grace because legacy refresher has no timeout_s param).
            assert len(inner_wf_timeouts) >= 2
            assert (
                inner_wf_timeouts[1] is not None
                and abs(inner_wf_timeouts[1] - 0.075) < 1e-6
            ), (
                f"supports_timeout_s=False must use exact refresh_timeout (0.075s), got {inner_wf_timeouts}"
            )
            ev_i = [ev[2] for ev in debug_events if ev[1] == "pq_rollover_failed"]
            assert len(ev_i) == 1
            open_to_i = ev_i[0]["open_timeout_s"]
            assert (
                isinstance(open_to_i, (int, float))
                and abs(float(open_to_i) - 0.02) < 1e-6
            ), (
                f"Non-h2_post TimeoutError must refresh open_timeout_s to 0.02s, got {ev_i[0]}"
            )
            assert ev_i[0]["budget_starved"] is True, (
                f"Non-h2_post TimeoutError with exhausted budget must set budget_starved=True, got {ev_i[0]}"
            )

            # Sub-case (j): PQ rollover fail-fast when remaining budget is exhausted before
            # h2_post, 401 force=True refresh, or post-401 second h2_post.
            orig_time_j = _m_ve_gemini_robin_actor.time
            fake_now_j = [3000.0]

            class _FakeActorTimeJ:
                def monotonic(self) -> float:
                    return fake_now_j[0]

                def time(self) -> float:
                    return orig_time_j.time()

            _rr_set_actor_time(_FakeActorTimeJ())
            try:
                # (j1) Initial refresh consumes entire deadline -> fail-fast before h2_post (0 RPCs).
                j1_posts = [0]

                async def _j1_post(*_a: object, **_kw: object) -> object:
                    j1_posts[0] += 1
                    return _rr_StubResp(status=200)

                async def _j1_exhaust_refresher(
                    _sess: object,
                    _cred: object,
                    *,
                    force_refresh: bool = False,
                    timeout_s: float | None = None,
                ) -> str:
                    _ = (force_refresh, timeout_s)
                    fake_now_j[0] += 12.0
                    return "tok_j1_fresh"

                debug_events.clear()
                actor_j1 = _rr_make_actor(
                    run_id="run_d1_j1", conv_id="c_d1_j1", req_id="r_d1_j1"
                )
                actor_j1.bard_mode_id = "mode_fixed"
                actor_j1.access_token = "tok_j1_old"
                actor_j1.credential = _NeedRefreshCred()
                actor_j1.token_refresher = _j1_exhaust_refresher
                _ve_patch_global("_robin_post_http2_grpc", _j1_post)
                resp_j1 = await actor_j1._prepare_pq_rollover_stream(
                    timeout_s=10.0, reason="planned_270s"
                )
                assert resp_j1 is None
                assert j1_posts[0] == 0, (
                    f"Must fail-fast without launching 20ms h2_post when budget exhausted, got {j1_posts[0]}"
                )
                ev_j1 = [ev[2] for ev in debug_events if ev[1] == "pq_rollover_failed"]
                assert len(ev_j1) == 1 and ev_j1[0]["phase"] == "h2_post"

                # (j2) First h2_post returns 401 with <= 0.05s left -> fail-fast without calling force=True.
                j2_force_calls = [0]

                async def _j2_401_post(*_a: object, **_kw: object) -> object:
                    fake_now_j[0] += 9.97
                    return _rr_StubResp(status=401)

                async def _j2_force_refresher(
                    _sess: object,
                    _cred: object,
                    *,
                    force_refresh: bool = False,
                    timeout_s: float | None = None,
                ) -> str:
                    _ = timeout_s
                    if force_refresh:
                        j2_force_calls[0] += 1
                    return "tok_j2_fresh"

                debug_events.clear()
                actor_j2 = _rr_make_actor(
                    run_id="run_d1_j2", conv_id="c_d1_j2", req_id="r_d1_j2"
                )
                actor_j2.bard_mode_id = "mode_fixed"
                actor_j2.access_token = "tok_j2_old"
                actor_j2.credential = _FreshCredH()
                actor_j2.token_refresher = _j2_force_refresher
                _ve_patch_global("_robin_post_http2_grpc", _j2_401_post)
                resp_j2 = await actor_j2._prepare_pq_rollover_stream(
                    timeout_s=10.0, reason="planned_270s"
                )
                assert resp_j2 is None
                assert j2_force_calls[0] == 0, (
                    f"Must NOT invoke force=True refresh when <=0.05s remains, got {j2_force_calls[0]}"
                )
                ev_j2 = [ev[2] for ev in debug_events if ev[1] == "pq_rollover_failed"]
                assert (
                    len(ev_j2) == 1
                    and ev_j2[0]["error_kind"] == "auth_401_budget_exhausted"
                    and ev_j2[0]["http_status"] == 401
                ), f"Expected auth_401_budget_exhausted event, got {ev_j2}"

                # (j3) 401 force=True refresh consumes remaining budget -> fail-fast before 2nd h2_post.
                j3_posts = [0]

                async def _j3_post(*_a: object, **_kw: object) -> object:
                    j3_posts[0] += 1
                    return _rr_StubResp(status=401)

                async def _j3_force_exhaust(
                    _sess: object,
                    _cred: object,
                    *,
                    force_refresh: bool = False,
                    timeout_s: float | None = None,
                ) -> str:
                    _ = (force_refresh, timeout_s)
                    fake_now_j[0] += 10.5
                    return "tok_j3_fresh"

                debug_events.clear()
                actor_j3 = _rr_make_actor(
                    run_id="run_d1_j3", conv_id="c_d1_j3", req_id="r_d1_j3"
                )
                actor_j3.bard_mode_id = "mode_fixed"
                actor_j3.access_token = "tok_j3_old"
                actor_j3.credential = _FreshCredH()
                actor_j3.token_refresher = _j3_force_exhaust
                _ve_patch_global("_robin_post_http2_grpc", _j3_post)
                resp_j3 = await actor_j3._prepare_pq_rollover_stream(
                    timeout_s=10.0, reason="planned_270s"
                )
                assert resp_j3 is None
                assert j3_posts[0] == 1, (
                    f"Must fail-fast without launching 2nd h2_post when budget exhausted, got {j3_posts[0]}"
                )
            finally:
                _rr_set_actor_time(orig_time_j)

            # Sub-case (k): PQ recovery outer loop bounds _ensure_fresh_access_token by rem_budget
            # and recomputes rem_budget before calling _robin_reconcile_via_list_turns.
            orig_reconcile_k = _ve_get_global("_robin_reconcile_via_list_turns")
            orig_time_k = _m_ve_gemini_robin_actor.time
            fake_now_k = [4000.0]

            class _FakeActorTimeK:
                def monotonic(self) -> float:
                    return fake_now_k[0]

                def time(self) -> float:
                    return orig_time_k.time()

            reconcile_timeouts_k: list[float] = []
            ensure_timeouts_k: list[float | None] = []

            async def _stub_reconcile_k(
                *_a: object, timeout_s: float = 0.0, **_kw: object
            ) -> list[object]:
                reconcile_timeouts_k.append(float(timeout_s))
                fake_now_k[0] += 3.0
                return []

            async def _stub_rollover_fail_k(*_a: object, **_kw: object) -> bool:
                fake_now_k[0] += 4.0
                return False

            async def _stub_ensure_k(
                *, force: bool = False, timeout_s: float | None = None
            ) -> str:
                _ = force
                ensure_timeouts_k.append(timeout_s)
                fake_now_k[0] += 3.0
                return "tok_k_refreshed"

            _ve_patch_global("_robin_reconcile_via_list_turns", _stub_reconcile_k)
            _rr_set_actor_time(_FakeActorTimeK())
            try:
                # (k1) 10s budget: rollover takes 4s -> 6s left -> ensure gets 6*0.4=2.4s, takes 3s
                # -> recomputed rem_budget=3.0s -> reconcile gets 3.0s (not stale 6.0s).
                actor_k1 = _rr_make_actor(
                    run_id="run_d1_k1", conv_id="c_d1_k1", req_id="r_d1_k1"
                )
                actor_k1._pq_recovery_budget_seconds = 10.0
                actor_k1._pq_recovery_backoff_base_seconds = 0.0
                actor_k1._pq_reconcile_timeout_seconds = 10.0
                _rr_setattr(actor_k1, "_rollover_pq_stream", _stub_rollover_fail_k)
                _rr_setattr(actor_k1, "_ensure_fresh_access_token", _stub_ensure_k)
                resumed_k1, _ = await actor_k1._pq_run_recovery_rollover_loop(None)
                assert resumed_k1 is False
                assert (
                    len(ensure_timeouts_k) == 1
                    and ensure_timeouts_k[0] is not None
                    and abs(ensure_timeouts_k[0] - 2.4) < 1e-6
                ), f"Expected outer ensure timeout_s=2.4s, got {ensure_timeouts_k}"
                assert (
                    len(reconcile_timeouts_k) == 1
                    and abs(reconcile_timeouts_k[0] - 3.0) < 1e-6
                ), (
                    f"Expected recomputed reconcile timeout_s=3.0s, got {reconcile_timeouts_k}"
                )

                # (k2) Ensure consumes remaining budget -> reconcile must be skipped (0 calls).
                reconcile_timeouts_k.clear()
                ensure_timeouts_k.clear()

                async def _stub_ensure_exhaust_k(
                    *, force: bool = False, timeout_s: float | None = None
                ) -> str:
                    _ = force
                    ensure_timeouts_k.append(timeout_s)
                    fake_now_k[0] += 6.0
                    return "tok_k2"

                actor_k2 = _rr_make_actor(
                    run_id="run_d1_k2", conv_id="c_d1_k2", req_id="r_d1_k2"
                )
                actor_k2._pq_recovery_budget_seconds = 10.0
                actor_k2._pq_recovery_backoff_base_seconds = 0.0
                actor_k2._pq_reconcile_timeout_seconds = 10.0
                _rr_setattr(actor_k2, "_rollover_pq_stream", _stub_rollover_fail_k)
                _rr_setattr(
                    actor_k2, "_ensure_fresh_access_token", _stub_ensure_exhaust_k
                )
                resumed_k2, _ = await actor_k2._pq_run_recovery_rollover_loop(None)
                assert resumed_k2 is False
                assert reconcile_timeouts_k == [], (
                    f"Must skip reconcile when ensure exhausts rem_budget, got {reconcile_timeouts_k}"
                )

                # (k3) Large rem_budget=60.0s must cap refresh_cap at GEMINI_CONNECT_TIMEOUT_SECONDS (15.0s).
                assert float(_ve_get_global("GEMINI_CONNECT_TIMEOUT_SECONDS")) == 15.0
                reconcile_timeouts_k.clear()
                ensure_timeouts_k.clear()
                actor_k3 = _rr_make_actor(
                    run_id="run_d1_k3", conv_id="c_d1_k3", req_id="r_d1_k3"
                )
                actor_k3._pq_recovery_budget_seconds = 64.0
                actor_k3._pq_recovery_backoff_base_seconds = 0.0
                actor_k3._pq_reconcile_timeout_seconds = 10.0

                async def _stub_ensure_k3(
                    *, force: bool = False, timeout_s: float | None = None
                ) -> str:
                    _ = force
                    ensure_timeouts_k.append(timeout_s)
                    fake_now_k[0] += 60.0
                    return "tok_k3"

                _rr_setattr(actor_k3, "_rollover_pq_stream", _stub_rollover_fail_k)
                _rr_setattr(actor_k3, "_ensure_fresh_access_token", _stub_ensure_k3)
                resumed_k3, _ = await actor_k3._pq_run_recovery_rollover_loop(None)
                assert resumed_k3 is False
                assert (
                    len(ensure_timeouts_k) == 1
                    and ensure_timeouts_k[0] is not None
                    and abs(ensure_timeouts_k[0] - 15.0) < 1e-6
                ), (
                    f"Expected recovery loop refresh_cap capped at 15.0s, got {ensure_timeouts_k}"
                )

                # Oracle 3 matrix & grace-period helper exact checks under default 15.0s.
                for eff_to, exp_fb, exp_nofb, exp_starved_thr in (
                    (15.0, 6.0, 11.25, 7.5),
                    (30.0, 12.0, 22.5, 15.0),
                    (60.0, 15.0, 45.0, 15.0),
                ):
                    got_fb = actor_k3._compute_rollover_refresh_budget(
                        eff_to, eff_to, has_fallback_token=True
                    )
                    got_nofb = actor_k3._compute_rollover_refresh_budget(
                        eff_to, eff_to, has_fallback_token=False
                    )
                    assert abs(got_fb - exp_fb) < 1e-6, (
                        f"eff={eff_to}: expected fallback refresh {exp_fb}, got {got_fb}"
                    )
                    assert abs(got_nofb - exp_nofb) < 1e-6, (
                        f"eff={eff_to}: expected no-fallback refresh {exp_nofb}, got {got_nofb}"
                    )
                    assert (
                        actor_k3._is_open_budget_starved(eff_to, exp_starved_thr - 0.01)
                        is True
                    )
                    assert (
                        actor_k3._is_open_budget_starved(eff_to, exp_starved_thr)
                        is False
                    )
                assert actor_k3._is_open_budget_starved(60.0, 25.0) is False
                assert (
                    abs(
                        _RobinRunActor._token_refresh_wait_timeout(1.0, outer=False)
                        - 1.15
                    )
                    < 1e-6
                )
                assert (
                    abs(
                        _RobinRunActor._token_refresh_wait_timeout(10.0, outer=False)
                        - 10.25
                    )
                    < 1e-6
                )
                assert (
                    abs(
                        _RobinRunActor._token_refresh_wait_timeout(1.0, outer=True)
                        - 1.2
                    )
                    < 1e-6
                )
                assert (
                    abs(
                        _RobinRunActor._token_refresh_wait_timeout(10.0, outer=True)
                        - 10.35
                    )
                    < 1e-6
                )
            finally:
                _rr_set_actor_time(orig_time_k)
                _ve_patch_global("_robin_reconcile_via_list_turns", orig_reconcile_k)
        finally:
            _ve_patch_global("_robin_post_http2_grpc", orig_post_h2)
            _ve_patch_global("_gemini_debug_log_event", orig_debug_log)
            _rr_setattr(_m_ve_gemini_robin_actor._llm_log, "warning", orig_warn)
            _rr_cleanup_global_robin_state()

    _rr_run_async_with_task_guard(
        _run(),
        test_id="test_robin_pq_rollover_budget_decoupled_from_token_refresh",
    )


@selftest("gemini.robin", inline=True)
def test_robin_pq_rollover_budget_starved_does_not_evict_healthy_mux() -> None:
    """Budget-starved PQ rollover open_timeout must not trigger avoid_mux or drain healthy pooled mux."""

    async def _run() -> None:
        orig_post_h2 = _ve_get_global("_robin_post_http2_grpc")
        orig_debug_log = _ve_get_global("_gemini_debug_log_event")
        debug_events: list[tuple[str, str, dict[str, object]]] = []

        def _capture_debug(
            session_id: str, event: str, payload: dict[str, object]
        ) -> None:
            debug_events.append((session_id, event, dict(payload)))

        fake_clock = [2000.0]

        class _FakeTime:
            @staticmethod
            def monotonic() -> float:
                return fake_clock[0]

            @staticmethod
            def time() -> float:
                return 1700000000.0 + fake_clock[0]

        reader = _rr_BlockingReader()
        writer = _rr_FakeWriter()
        conn = _rr_StubH2Conn(auto_status=200)
        pool_key = ("example.test", "Bearer tok_healthy_mux")
        healthy_mux = _RobinHTTP2Mux(
            "example.test",
            cast(asyncio.StreamReader, reader),
            cast(asyncio.StreamWriter, writer),
            cast(h2.connection.H2Connection, conn),
            pool_key=pool_key,
        )
        conn._mux_ref = healthy_mux
        _m_ve_gemini_robin_h2_mux._ROBIN_HTTP2_MUXES[pool_key] = healthy_mux

        _ve_patch_global("_gemini_debug_log_event", _capture_debug)
        orig_time = _rr_set_actor_time(_FakeTime)
        try:

            class _NeedRefreshCred:
                def needs_refresh(self) -> bool:
                    return True

            async def _slow_refresh(
                _sess: object, _cred: object, *, force_refresh: bool = False
            ) -> str:
                _ = force_refresh
                fake_clock[0] += 10.0
                return "tok_healthy_mux"

            async def _post_starved_504(*_a: object, **kw: object) -> object:
                err_out = kw.get("err_out")
                if isinstance(err_out, dict):
                    err_out["phase"] = "open_stream"
                    err_out["error_kind"] = "open_timeout"
                    err_out["attempted_mux"] = healthy_mux
                r = _robin_synthetic_response(504, "open timed out")
                _rr_setattr(r, "_synthetic_error_kind", "open_timeout")
                _rr_setattr(r, "_mux", healthy_mux)
                return r

            _ve_patch_global("_robin_post_http2_grpc", _post_starved_504)
            actor = _rr_make_actor(
                run_id="run_d1_no_evict",
                conv_id="c_d1_ne",
                req_id="r_d1_ne",
                response=_rr_StubResp(mux=healthy_mux),
            )
            actor.bard_mode_id = "mode_fixed"
            actor.access_token = "tok_healthy_mux"
            actor.credential = _NeedRefreshCred()
            actor.token_refresher = _slow_refresh
            # Pre-seed stale failed mux reference to ensure budget-starved failure clears it.
            actor._last_pq_rollover_failed_mux = healthy_mux

            resp = await actor._prepare_pq_rollover_stream(
                timeout_s=15.0, reason="planned_270s"
            )
            assert resp is None
            fail_evs = [ev[2] for ev in debug_events if ev[1] == "pq_rollover_failed"]
            assert len(fail_evs) == 1
            assert fail_evs[0].get("budget_starved") is True, f"got {fail_evs[0]}"
            assert fail_evs[0].get("triggered_avoid_mux") is False, (
                f"Budget-starved open_timeout must not trigger avoid_mux: {fail_evs[0]}"
            )
            assert actor._last_pq_rollover_failed_mux is None, (
                "Stale _last_pq_rollover_failed_mux must be cleared on budget-starved failure"
            )
            assert (
                _m_ve_gemini_robin_h2_mux._ROBIN_HTTP2_MUXES.get(pool_key)
                is healthy_mux
            )
            assert healthy_mux.draining is False
            assert healthy_mux.closed is False

            # Large timeout_s=60.0 under default GEMINI_CONNECT_TIMEOUT_SECONDS=15.0:
            # after refresh consumes 35.0s, open_timeout_s=25.0s >= cap(15.0s), so
            # 504/open_timeout is NOT budget_starved and MUST trigger avoid_mux.
            assert float(_ve_get_global("GEMINI_CONNECT_TIMEOUT_SECONDS")) == 15.0
            debug_events.clear()

            async def _slow_refresh_35s(
                _sess: object, _cred: object, *, force_refresh: bool = False
            ) -> str:
                _ = force_refresh
                fake_clock[0] += 35.0
                return "tok_healthy_mux"

            actor_60 = _rr_make_actor(
                run_id="run_d1_evict_60s",
                conv_id="c_d1_e60",
                req_id="r_d1_e60",
                response=_rr_StubResp(mux=healthy_mux),
            )
            actor_60.bard_mode_id = "mode_fixed"
            actor_60.access_token = "tok_healthy_mux"
            actor_60.credential = _NeedRefreshCred()
            actor_60.token_refresher = _slow_refresh_35s
            resp_60 = await actor_60._prepare_pq_rollover_stream(
                timeout_s=60.0, reason="planned_270s"
            )
            assert resp_60 is None
            fail_evs_60 = [
                ev[2] for ev in debug_events if ev[1] == "pq_rollover_failed"
            ]
            assert len(fail_evs_60) == 1
            assert fail_evs_60[0].get("budget_starved") is False, (
                f"Expected budget_starved=False when open_timeout_s=25s >= 15s cap: {fail_evs_60[0]}"
            )
            assert fail_evs_60[0].get("triggered_avoid_mux") is True, (
                f"Expected triggered_avoid_mux=True when open_timeout_s=25s: {fail_evs_60[0]}"
            )
            assert actor_60._last_pq_rollover_failed_mux is healthy_mux
        finally:
            _rr_set_actor_time(orig_time)
            _ve_patch_global("_robin_post_http2_grpc", orig_post_h2)
            _ve_patch_global("_gemini_debug_log_event", orig_debug_log)
            healthy_mux.close_nowait()
            await asyncio.gather(healthy_mux._reader_task, return_exceptions=True)
            _rr_cleanup_global_robin_state()

    _rr_run_async_with_task_guard(
        _run(),
        test_id="test_robin_pq_rollover_budget_starved_does_not_evict_healthy_mux",
    )


@selftest("gemini.robin", inline=True)
def test_robin_access_token_singleflight_coalescing() -> None:
    """Concurrent ensure_access_token calls coalesce into 1 Keychain read and 1 OAuth POST with explicit timeout."""

    async def _run() -> None:
        orig_read_app = _ve_get_global("_gemini_read_gemini_app_credentials")
        orig_migrate = _ve_get_global("_robin_migrate_account_caches")
        orig_app_cache = _m_ve_gemini_common_models._GEMINI_APP_CRED_CACHE
        keychain_calls = 0
        post_calls = 0
        seen_timeouts: list[object] = []
        post_entered = asyncio.Event()
        post_release = asyncio.Event()

        def _fake_read_app_creds() -> list[object]:
            nonlocal keychain_calls
            keychain_calls += 1
            return []

        def _noop_migrate(old_tok: str, new_tok: str, *, device_id: str = "") -> None:
            _ = (old_tok, new_tok, device_id)

        class _FakeResp:
            status = 200

            async def __aenter__(self) -> _FakeResp:
                return self

            async def __aexit__(
                self, exc_type: object, exc: object, tb: object
            ) -> bool:
                _ = (exc_type, exc, tb)
                return False

            async def read(self) -> bytes:
                return json.dumps(
                    {"access_token": "tok_sf_fresh_01", "expires_in": 3600}
                ).encode("utf-8")

        class _FakeOAuthSession:
            def post(
                self,
                url: str,
                *,
                data: object = None,
                headers: object = None,
                timeout: object = None,
            ) -> _FakeResp:
                nonlocal post_calls
                _ = (url, data, headers)
                post_calls += 1
                seen_timeouts.append(timeout)

                class _GatedResp(_FakeResp):
                    async def __aenter__(self) -> _GatedResp:
                        post_entered.set()
                        await post_release.wait()
                        return self

                return _GatedResp()

        def _noop_persist(_c: object) -> None:
            return None

        cred_id = "cred_sf_coalesce_01"
        client = GeminiHTTPClient([])
        _rr_setattr(client, "_persist_refreshed_token", _noop_persist)
        _ve_patch_global("_gemini_read_gemini_app_credentials", _fake_read_app_creds)
        _ve_patch_global("_robin_migrate_account_caches", _noop_migrate)
        with _m_ve_gemini_robin_auth._GEMINI_RUNTIME_TOKEN_LOCK:
            _m_ve_gemini_robin_auth._GEMINI_RUNTIME_TOKEN_CACHE.pop(cred_id, None)
        with _m_ve_gemini_common_models._GEMINI_APP_CRED_LOCK:
            _m_ve_gemini_common_models._GEMINI_APP_CRED_CACHE = (time.monotonic(), [])
        try:
            creds = [
                _m_ve_gemini_common_models.GeminiOAuthCredential(
                    credential_id=cred_id,
                    access_token="tok_old_expired",
                    refresh_token="rt_sf_coalesce_01",
                    expiry=time.time() - 120.0,
                    auth_method="gemini_app",
                    client_id="cid_sf_01",
                    client_secret="csec_sf_01",
                )
                for _ in range(5)
            ]
            fake_session = _FakeOAuthSession()
            tasks = [
                asyncio.create_task(
                    client.ensure_access_token(
                        cast(aiohttp.ClientSession, fake_session), c
                    )
                )
                for c in creds
            ]
            await asyncio.wait_for(post_entered.wait(), timeout=1.0)
            await _rr_yield_loop_tick()
            post_release.set()
            results = await asyncio.wait_for(asyncio.gather(*tasks), timeout=2.0)

            assert results == ["tok_sf_fresh_01"] * 5, f"Unexpected tokens: {results}"
            assert keychain_calls == 1, (
                f"Expected exactly 1 Keychain read via singleflight, got {keychain_calls}"
            )
            assert post_calls == 1, (
                f"Expected exactly 1 OAuth POST via singleflight, got {post_calls}"
            )
            assert _m_ve_gemini_common_models._GEMINI_APP_CRED_CACHE[0] > 0.0, (
                "Non-force_refresh must not blindly clear _GEMINI_APP_CRED_CACHE"
            )
            assert len(seen_timeouts) == 1 and isinstance(
                seen_timeouts[0], aiohttp.ClientTimeout
            ), f"Expected explicit aiohttp.ClientTimeout, got {seen_timeouts}"
            assert (
                seen_timeouts[0].total is not None
                and seen_timeouts[0].total >= 9.0
                and seen_timeouts[0].connect == seen_timeouts[0].total
            ), (
                f"Expected weak-network-friendly timeout.total >= 9.0s and connect==total, got {seen_timeouts[0]}"
            )
            for idx, c in enumerate(creds):
                assert c.access_token == "tok_sf_fresh_01", (
                    f"cred[{idx}] token mismatch"
                )
                assert c.expiry > time.time() + 1800.0, (
                    f"cred[{idx}] expiry not updated"
                )
                assert c.auth_method == "gemini_app"
                assert c.client_id == "cid_sf_01"
                assert c.client_secret == "csec_sf_01"

            # Under default GEMINI_CONNECT_TIMEOUT_SECONDS (15.0s), explicit timeout_s is
            # forwarded verbatim without being inflated to 15.0s, and dual-candidate refresh
            # smoothly allocates 65% to the first candidate and 100% of remaining to the last.
            assert float(_ve_get_global("GEMINI_CONNECT_TIMEOUT_SECONDS")) == 15.0
            seen_timeouts.clear()
            cred_to_dual = _m_ve_gemini_common_models.GeminiOAuthCredential(
                credential_id="cred_sf_to_dual",
                access_token="tok_old_dual",
                refresh_token="rt_sf_dual",
                expiry=time.time() - 60.0,
                auth_method="gemini_app",
                client_id="cid_sf_01",
                client_secret="csec_sf_01",
            )
            await client.ensure_access_token(
                cast(aiohttp.ClientSession, fake_session),
                cred_to_dual,
                timeout_s=10.0,
            )
            assert len(seen_timeouts) == 1 and isinstance(
                seen_timeouts[0], aiohttp.ClientTimeout
            )
            assert (
                seen_timeouts[0].total is not None
                and 6.0 <= seen_timeouts[0].total <= 6.6
                and seen_timeouts[0].connect == seen_timeouts[0].total
            ), (
                f"Expected ~6.5s dual-attempt gemini_app split timeout, got {seen_timeouts[0]}"
            )

            seen_timeouts.clear()
            cred_to_dual_small = _m_ve_gemini_common_models.GeminiOAuthCredential(
                credential_id="cred_sf_to_dual_small",
                access_token="tok_old_dual_s",
                refresh_token="rt_sf_dual_s",
                expiry=time.time() - 60.0,
                auth_method="gemini_app",
                client_id="cid_sf_01",
                client_secret="csec_sf_01",
            )
            await client.ensure_access_token(
                cast(aiohttp.ClientSession, fake_session),
                cred_to_dual_small,
                timeout_s=6.0,
            )
            assert len(seen_timeouts) == 1 and isinstance(
                seen_timeouts[0], aiohttp.ClientTimeout
            )
            assert (
                seen_timeouts[0].total is not None
                and 3.5 <= seen_timeouts[0].total <= 4.0
                and seen_timeouts[0].connect == seen_timeouts[0].total
            ), (
                f"Expected ~3.9s smooth 65% split timeout under timeout_s=6.0, got {seen_timeouts[0]}"
            )

            # Distinct fallback candidate: smooth 65% first attempt / 100% remaining second attempt
            # under default 15.0s connect timeout (both timeout_s=10.0 and timeout_s=6.0).
            seen_timeouts.clear()
            orig_oauth_cfgs = _ve_get_global("GEMINI_OAUTH_CLIENT_CONFIGS")
            _ve_patch_global(
                "GEMINI_OAUTH_CLIENT_CONFIGS",
                (("oauth_alt", "cid_alt", "csec_alt"),),
            )
            try:
                cred_to_distinct = _m_ve_gemini_common_models.GeminiOAuthCredential(
                    credential_id="cred_sf_to_distinct",
                    access_token="tok_old_distinct",
                    refresh_token="rt_sf_distinct",
                    expiry=time.time() - 60.0,
                    auth_method="oauth_custom",
                    client_id="cid_primary",
                    client_secret="csec_primary",
                )
                await client.ensure_access_token(
                    cast(aiohttp.ClientSession, fake_session),
                    cred_to_distinct,
                    timeout_s=10.0,
                )
                assert len(seen_timeouts) == 1 and isinstance(
                    seen_timeouts[0], aiohttp.ClientTimeout
                )
                assert (
                    seen_timeouts[0].total is not None
                    and 6.0 <= seen_timeouts[0].total <= 6.6
                    and seen_timeouts[0].connect == seen_timeouts[0].total
                ), (
                    f"Expected ~6.5s distinct-candidate split timeout, got {seen_timeouts[0]}"
                )

                seen_timeouts.clear()
                cred_to_distinct_small = (
                    _m_ve_gemini_common_models.GeminiOAuthCredential(
                        credential_id="cred_sf_to_distinct_small",
                        access_token="tok_old_distinct_s",
                        refresh_token="rt_sf_distinct_s",
                        expiry=time.time() - 60.0,
                        auth_method="oauth_custom",
                        client_id="cid_primary",
                        client_secret="csec_primary",
                    )
                )
                await client.ensure_access_token(
                    cast(aiohttp.ClientSession, fake_session),
                    cred_to_distinct_small,
                    timeout_s=6.0,
                )
                assert len(seen_timeouts) == 1 and isinstance(
                    seen_timeouts[0], aiohttp.ClientTimeout
                )
                assert (
                    seen_timeouts[0].total is not None
                    and 3.5 <= seen_timeouts[0].total <= 4.0
                    and seen_timeouts[0].connect == seen_timeouts[0].total
                ), (
                    f"Expected ~3.9s smooth 65% split timeout under timeout_s=6.0, got {seen_timeouts[0]}"
                )

                # Deterministic fake monotonic clock: first candidate times out after 65%,
                # second candidate receives full remaining 35% and succeeds (10.0s & 6.0s).
                def _set_client_time(value: object) -> object:
                    if is_singlefile_mode():
                        prev = globals()["time"]
                        globals()["time"] = value
                        return prev
                    client_mod = sys.modules["ve.gemini.robin.client"]
                    attr = "time"
                    prev = getattr(client_mod, attr)
                    setattr(client_mod, attr, value)
                    return prev

                class _FakeClientTime:
                    def __init__(self, orig: object, clock_ref: list[float]) -> None:
                        self._orig = orig
                        self._clock = clock_ref

                    def monotonic(self) -> float:
                        return self._clock[0]

                    def __getattr__(self, name: str) -> object:
                        return getattr(self._orig, name)

                split_clock = [5000.0]
                orig_client_time = _set_client_time(_FakeClientTime(time, split_clock))
                try:
                    for cid_suffix, req_to, exp_first, exp_second in (
                        ("10s", 10.0, 6.5, 3.5),
                        ("6s", 6.0, 3.9, 2.1),
                    ):
                        split_seen: list[aiohttp.ClientTimeout] = []

                        class _TwoStageTimeoutSession:
                            def __init__(
                                self,
                                advance_s: float,
                                rec: list[aiohttp.ClientTimeout],
                            ) -> None:
                                self._advance_s = advance_s
                                self._rec = rec

                            def post(
                                self,
                                url: str,
                                *,
                                data: object = None,
                                headers: object = None,
                                timeout: object = None,
                            ) -> object:
                                _ = (url, data, headers)
                                assert isinstance(timeout, aiohttp.ClientTimeout)
                                self._rec.append(timeout)
                                attempt_no = len(self._rec)
                                adv = self._advance_s

                                class _StageCM:
                                    status = 200

                                    async def __aenter__(self) -> _StageCM:
                                        if attempt_no == 1:
                                            split_clock[0] += adv
                                            raise asyncio.TimeoutError(
                                                "first candidate timed out"
                                            )
                                        return self

                                    async def __aexit__(
                                        self,
                                        exc_type: object,
                                        exc: object,
                                        tb: object,
                                    ) -> bool:
                                        _ = (exc_type, exc, tb)
                                        return False

                                    async def read(self) -> bytes:
                                        return json.dumps(
                                            {
                                                "access_token": "tok_second_cand_ok",
                                                "expires_in": 3600,
                                            }
                                        ).encode("utf-8")

                                return _StageCM()

                        cred_split = _m_ve_gemini_common_models.GeminiOAuthCredential(
                            credential_id=f"cred_sf_split_{cid_suffix}",
                            access_token="tok_old_split",
                            refresh_token=f"rt_split_{cid_suffix}",
                            expiry=time.time() - 60.0,
                            auth_method="oauth_custom",
                            client_id="cid_primary",
                            client_secret="csec_primary",
                        )
                        tok_split = await client.ensure_access_token(
                            cast(
                                aiohttp.ClientSession,
                                _TwoStageTimeoutSession(exp_first, split_seen),
                            ),
                            cred_split,
                            timeout_s=req_to,
                        )
                        assert tok_split == "tok_second_cand_ok"
                        assert len(split_seen) == 2, (
                            f"Expected 2 attempts for timeout_s={req_to}, got {split_seen}"
                        )
                        assert (
                            split_seen[0].total is not None
                            and abs(split_seen[0].total - exp_first) < 0.05
                            and split_seen[0].connect == split_seen[0].total
                        ), f"First attempt mismatch for {req_to}s: {split_seen[0]}"
                        assert (
                            split_seen[1].total is not None
                            and abs(split_seen[1].total - exp_second) < 0.05
                            and split_seen[1].connect == split_seen[1].total
                        ), f"Second attempt mismatch for {req_to}s: {split_seen[1]}"
                finally:
                    _set_client_time(orig_client_time)
            finally:
                _ve_patch_global("GEMINI_OAUTH_CLIENT_CONFIGS", orig_oauth_cfgs)

            # Explicit timeout_s=10.0 on single-candidate non-gemini_app -> ~10.0s & connect==total.
            seen_timeouts.clear()
            _ve_patch_global("GEMINI_OAUTH_CLIENT_CONFIGS", ())
            try:
                cred_to_single = _m_ve_gemini_common_models.GeminiOAuthCredential(
                    credential_id="cred_sf_to_single",
                    access_token="tok_old_single",
                    refresh_token="rt_sf_single",
                    expiry=time.time() - 60.0,
                    auth_method="oauth_custom",
                    client_id="cid_single",
                    client_secret="csec_single",
                )
                await client.ensure_access_token(
                    cast(aiohttp.ClientSession, fake_session),
                    cred_to_single,
                    timeout_s=10.0,
                )
                assert len(seen_timeouts) == 1 and isinstance(
                    seen_timeouts[0], aiohttp.ClientTimeout
                )
                assert (
                    seen_timeouts[0].total is not None
                    and 9.5 <= seen_timeouts[0].total <= 10.1
                    and seen_timeouts[0].connect == seen_timeouts[0].total
                ), f"Expected ~10.0s single-candidate timeout, got {seen_timeouts[0]}"
            finally:
                _ve_patch_global("GEMINI_OAUTH_CLIENT_CONFIGS", orig_oauth_cfgs)

            # Sub-case (b): Normal refresh colliding with 401 force_refresh (same credential_id).
            # 1) Normal yields genuinely new token -> 401 reuses it without second POST.
            inflight_posts = [0]
            peak_inflight_posts = [0]
            b_post_calls = [0]
            b_next_tokens: list[str] = ["tok_b_fresh_1"]
            b_next_errors: list[Exception | None] = [None]
            b_entered = asyncio.Event()
            b_release = asyncio.Event()

            class _GatedSeqSession:
                def post(
                    self,
                    url: str,
                    *,
                    data: object = None,
                    headers: object = None,
                    timeout: object = None,
                ) -> object:
                    _ = (url, data, headers, timeout)

                    class _SeqCM:
                        status = 200

                        async def __aenter__(self) -> _SeqCM:
                            b_post_calls[0] += 1
                            inflight_posts[0] += 1
                            if inflight_posts[0] > peak_inflight_posts[0]:
                                peak_inflight_posts[0] = inflight_posts[0]
                            b_entered.set()
                            try:
                                await b_release.wait()
                            except BaseException:
                                inflight_posts[0] -= 1
                                raise
                            err = b_next_errors.pop(0) if b_next_errors else None
                            if err is not None:
                                inflight_posts[0] -= 1
                                raise err
                            return self

                        async def __aexit__(
                            self, exc_type: object, exc: object, tb: object
                        ) -> bool:
                            _ = (exc_type, exc, tb)
                            inflight_posts[0] -= 1
                            return False

                        async def read(self) -> bytes:
                            tok = (
                                b_next_tokens.pop(0)
                                if b_next_tokens
                                else "tok_b_default"
                            )
                            return json.dumps(
                                {"access_token": tok, "expires_in": 3600}
                            ).encode("utf-8")

                    return _SeqCM()

            seq_sess = _GatedSeqSession()
            cred_b1_n = _m_ve_gemini_common_models.GeminiOAuthCredential(
                credential_id="cred_sf_b1",
                access_token="tok_b1_stale",
                refresh_token="rt_b1",
                expiry=time.time() - 60.0,
                auth_method="gemini_app",
            )
            cred_b1_f = _m_ve_gemini_common_models.GeminiOAuthCredential(
                credential_id="cred_sf_b1",
                access_token="tok_b1_stale",
                refresh_token="rt_b1",
                expiry=time.time() - 60.0,
                auth_method="gemini_app",
            )
            t_b1_n = asyncio.create_task(
                client.ensure_access_token(
                    cast(aiohttp.ClientSession, seq_sess), cred_b1_n
                )
            )
            await asyncio.wait_for(b_entered.wait(), timeout=1.0)
            t_b1_f = asyncio.create_task(
                client.ensure_access_token(
                    cast(aiohttp.ClientSession, seq_sess),
                    cred_b1_f,
                    force_refresh=True,
                )
            )
            await _rr_yield_loop_tick()
            b_release.set()
            r_b1_n, r_b1_f = await asyncio.wait_for(
                asyncio.gather(t_b1_n, t_b1_f), timeout=2.0
            )
            assert r_b1_n == "tok_b_fresh_1" and r_b1_f == "tok_b_fresh_1"
            assert b_post_calls[0] == 1 and peak_inflight_posts[0] == 1

            # 2) Normal returns stale token (same as 401 rejected token) -> 401 serially upgrades, peak<=1.
            b_post_calls[0] = 0
            peak_inflight_posts[0] = 0
            b_next_tokens[:] = ["tok_b2_stale", "tok_b2_forced_new"]
            b_next_errors[:] = [None, None]
            b_entered.clear()
            b_release.clear()
            cred_b2_n = _m_ve_gemini_common_models.GeminiOAuthCredential(
                credential_id="cred_sf_b2",
                access_token="tok_b2_stale",
                refresh_token="rt_b2",
                expiry=time.time() - 60.0,
                auth_method="gemini_app",
            )
            cred_b2_f = _m_ve_gemini_common_models.GeminiOAuthCredential(
                credential_id="cred_sf_b2",
                access_token="tok_b2_stale",
                refresh_token="rt_b2",
                expiry=time.time() - 60.0,
                auth_method="gemini_app",
            )
            t_b2_n = asyncio.create_task(
                client.ensure_access_token(
                    cast(aiohttp.ClientSession, seq_sess), cred_b2_n
                )
            )
            await asyncio.wait_for(b_entered.wait(), timeout=1.0)
            t_b2_f = asyncio.create_task(
                client.ensure_access_token(
                    cast(aiohttp.ClientSession, seq_sess),
                    cred_b2_f,
                    force_refresh=True,
                )
            )
            await _rr_yield_loop_tick()
            b_release.set()
            r_b2_n, r_b2_f = await asyncio.wait_for(
                asyncio.gather(t_b2_n, t_b2_f), timeout=2.0
            )
            assert r_b2_n == "tok_b2_stale"
            assert r_b2_f == "tok_b2_forced_new"
            assert b_post_calls[0] == 2 and peak_inflight_posts[0] == 1

            # 3) Normal raises aiohttp.ClientError -> 2 concurrent 401 waiters coalesce into 1 forced POST.
            b_post_calls[0] = 0
            peak_inflight_posts[0] = 0
            b_next_tokens[:] = ["tok_b3_recovered"]
            b_next_errors[:] = [
                aiohttp.ClientError("transient1"),
                aiohttp.ClientError("transient2"),
                None,
            ]
            b_entered.clear()
            b_release.clear()
            cred_b3_n = _m_ve_gemini_common_models.GeminiOAuthCredential(
                credential_id="cred_sf_b3",
                access_token="tok_b3_stale",
                refresh_token="rt_b3",
                expiry=time.time() - 60.0,
                auth_method="gemini_app",
            )
            cred_b3_f1 = _m_ve_gemini_common_models.GeminiOAuthCredential(
                credential_id="cred_sf_b3",
                access_token="tok_b3_stale",
                refresh_token="rt_b3",
                expiry=time.time() - 60.0,
                auth_method="gemini_app",
            )
            cred_b3_f2 = _m_ve_gemini_common_models.GeminiOAuthCredential(
                credential_id="cred_sf_b3",
                access_token="tok_b3_stale",
                refresh_token="rt_b3",
                expiry=time.time() - 60.0,
                auth_method="gemini_app",
            )
            t_b3_n = asyncio.create_task(
                client.ensure_access_token(
                    cast(aiohttp.ClientSession, seq_sess), cred_b3_n
                )
            )
            await asyncio.wait_for(b_entered.wait(), timeout=1.0)
            t_b3_f1 = asyncio.create_task(
                client.ensure_access_token(
                    cast(aiohttp.ClientSession, seq_sess),
                    cred_b3_f1,
                    force_refresh=True,
                )
            )
            t_b3_f2 = asyncio.create_task(
                client.ensure_access_token(
                    cast(aiohttp.ClientSession, seq_sess),
                    cred_b3_f2,
                    force_refresh=True,
                )
            )
            await _rr_yield_loop_tick()
            b_release.set()
            res_b3 = await asyncio.wait_for(
                asyncio.gather(t_b3_n, t_b3_f1, t_b3_f2, return_exceptions=True),
                timeout=2.0,
            )
            assert isinstance(res_b3[0], RuntimeError)
            assert res_b3[1] == "tok_b3_recovered" and res_b3[2] == "tok_b3_recovered"
            assert peak_inflight_posts[0] == 1

            # Sub-case (c): 401 force_refresh active + normal refresh arrives -> reuses single forced POST.
            b_post_calls[0] = 0
            peak_inflight_posts[0] = 0
            b_next_tokens[:] = ["tok_c_forced"]
            b_next_errors[:] = [None]
            b_entered.clear()
            b_release.clear()
            cred_c_f = _m_ve_gemini_common_models.GeminiOAuthCredential(
                credential_id="cred_sf_c",
                access_token="tok_c_stale",
                refresh_token="rt_c",
                expiry=time.time() - 60.0,
                auth_method="gemini_app",
            )
            cred_c_n = _m_ve_gemini_common_models.GeminiOAuthCredential(
                credential_id="cred_sf_c",
                access_token="tok_c_stale",
                refresh_token="rt_c",
                expiry=time.time() - 60.0,
                auth_method="gemini_app",
            )
            t_c_f = asyncio.create_task(
                client.ensure_access_token(
                    cast(aiohttp.ClientSession, seq_sess),
                    cred_c_f,
                    force_refresh=True,
                )
            )
            await asyncio.wait_for(b_entered.wait(), timeout=1.0)
            t_c_n = asyncio.create_task(
                client.ensure_access_token(
                    cast(aiohttp.ClientSession, seq_sess), cred_c_n
                )
            )
            await _rr_yield_loop_tick()
            b_release.set()
            r_c_f, r_c_n = await asyncio.wait_for(
                asyncio.gather(t_c_f, t_c_n), timeout=2.0
            )
            assert r_c_f == "tok_c_forced" and r_c_n == "tok_c_forced"
            assert b_post_calls[0] == 1 and peak_inflight_posts[0] == 1

            # Sub-case (d): Unpatched _persist_refreshed_token real generation guard + disk JSON
            # + ensure_project_id(metadata_only=True) token preservation (nested & flat JSON).
            real_persist_client = GeminiHTTPClient([])
            with tempfile.TemporaryDirectory() as tmpdir:
                nested_path = Path(tmpdir) / "nested_cred.json"
                flat_path = Path(tmpdir) / "flat_cred.json"
                nested_path.write_text(
                    json.dumps(
                        {
                            "token": {
                                "access_token": "tok_disk_new",
                                "expiry": "2030-01-01T00:00:00+00:00",
                            }
                        }
                    ),
                    encoding="utf-8",
                )
                flat_path.write_text(
                    json.dumps(
                        {
                            "access_token": "tok_flat_new",
                            "expiry": "2030-01-01T00:00:00+00:00",
                        }
                    ),
                    encoding="utf-8",
                )
                gen_old = real_persist_client._next_token_refresh_gen()
                gen_new = real_persist_client._next_token_refresh_gen()
                cred_d_nested = _m_ve_gemini_common_models.GeminiOAuthCredential(
                    credential_id="cred_sf_d_nested",
                    access_token="tok_disk_new",
                    refresh_token="rt_d",
                    expiry=time.time() + 3600.0,
                    source_path=str(nested_path),
                )
                assert (
                    real_persist_client._commit_refreshed_token_if_latest(
                        cred_d_nested, "tok_disk_old", "", gen_new
                    )
                    is True
                )
                cred_d_stale = _m_ve_gemini_common_models.GeminiOAuthCredential(
                    credential_id="cred_sf_d_nested",
                    access_token="tok_stale_revive",
                    refresh_token="rt_d",
                    expiry=time.time() + 100.0,
                    source_path=str(nested_path),
                )
                assert (
                    real_persist_client._commit_refreshed_token_if_latest(
                        cred_d_stale, "tok_disk_old", "", gen_old
                    )
                    is False
                )
                real_persist_client._persist_refreshed_token(
                    cred_d_stale, expected_generation=gen_old
                )
                with _m_ve_gemini_robin_auth._GEMINI_RUNTIME_TOKEN_LOCK:
                    cached_d = _m_ve_gemini_robin_auth._GEMINI_RUNTIME_TOKEN_CACHE.get(
                        "cred_sf_d_nested"
                    )
                assert cached_d is not None and cached_d[0] == "tok_disk_new"
                nested_disk = json.loads(nested_path.read_text(encoding="utf-8"))
                assert nested_disk["token"]["access_token"] == "tok_disk_new"

                # metadata_only=True must not downgrade token or revive cleared cache.
                cred_d_meta_nested = _m_ve_gemini_common_models.GeminiOAuthCredential(
                    credential_id="cred_sf_d_nested",
                    access_token="tok_old_in_caller",
                    refresh_token="rt_d",
                    expiry=time.time() - 10.0,
                    project_id="proj_meta_1",
                    user_tier="tier_pro",
                    source_path=str(nested_path),
                )
                real_persist_client._persist_refreshed_token(
                    cred_d_meta_nested, metadata_only=True
                )
                with _m_ve_gemini_robin_auth._GEMINI_RUNTIME_TOKEN_LOCK:
                    cached_meta = (
                        _m_ve_gemini_robin_auth._GEMINI_RUNTIME_TOKEN_CACHE.get(
                            "cred_sf_d_nested"
                        )
                    )
                assert cached_meta is not None
                assert cached_meta[0] == "tok_disk_new"
                assert cached_meta[2] == "proj_meta_1"
                assert cached_meta[3] == "tier_pro"
                nested_disk_after = json.loads(nested_path.read_text(encoding="utf-8"))
                assert nested_disk_after["token"]["access_token"] == "tok_disk_new"
                assert nested_disk_after["project_id"] == "proj_meta_1"

                # When runtime cache is cleared (None), metadata_only=True must NOT revive old token.
                with _m_ve_gemini_robin_auth._GEMINI_RUNTIME_TOKEN_LOCK:
                    _m_ve_gemini_robin_auth._GEMINI_RUNTIME_TOKEN_CACHE.pop(
                        "cred_sf_d_flat", None
                    )
                cred_d_meta_flat = _m_ve_gemini_common_models.GeminiOAuthCredential(
                    credential_id="cred_sf_d_flat",
                    access_token="tok_flat_stale",
                    refresh_token="rt_d_flat",
                    expiry=time.time() - 10.0,
                    project_id="proj_flat_1",
                    user_tier="tier_std",
                    source_path=str(flat_path),
                )
                real_persist_client._persist_refreshed_token(
                    cred_d_meta_flat, metadata_only=True
                )
                with _m_ve_gemini_robin_auth._GEMINI_RUNTIME_TOKEN_LOCK:
                    assert (
                        "cred_sf_d_flat"
                        not in _m_ve_gemini_robin_auth._GEMINI_RUNTIME_TOKEN_CACHE
                    )
                flat_disk_after = json.loads(flat_path.read_text(encoding="utf-8"))
                assert flat_disk_after["access_token"] == "tok_flat_new"
                assert flat_disk_after["project_id"] == "proj_flat_1"

                # Concurrent disk persistence under _ROBIN_CRED_FILE_IO_LOCK: stale gen + metadata_only
                # never overwrite newer generation token and leave valid atomic JSON with no .tmp residue.
                import concurrent.futures

                conc_path = Path(tmpdir) / "conc_cred.json"
                conc_path.write_text(
                    json.dumps(
                        {
                            "token": {
                                "access_token": "tok_conc_init",
                                "expiry": "2030-01-01T00:00:00+00:00",
                            }
                        }
                    ),
                    encoding="utf-8",
                )
                gen_c_old = real_persist_client._next_token_refresh_gen()
                gen_c_new = real_persist_client._next_token_refresh_gen()
                cred_c_new = _m_ve_gemini_common_models.GeminiOAuthCredential(
                    credential_id="cred_sf_d_conc",
                    access_token="tok_conc_winner",
                    refresh_token="rt_conc",
                    expiry=time.time() + 3600.0,
                    source_path=str(conc_path),
                )
                assert (
                    real_persist_client._commit_refreshed_token_if_latest(
                        cred_c_new, "tok_conc_init", "", gen_c_new
                    )
                    is True
                )
                cred_c_stale = _m_ve_gemini_common_models.GeminiOAuthCredential(
                    credential_id="cred_sf_d_conc",
                    access_token="tok_conc_stale",
                    refresh_token="rt_conc",
                    expiry=time.time() + 100.0,
                    source_path=str(conc_path),
                )
                cred_c_meta = _m_ve_gemini_common_models.GeminiOAuthCredential(
                    credential_id="cred_sf_d_conc",
                    access_token="tok_conc_meta_stale",
                    refresh_token="rt_conc",
                    expiry=time.time() - 10.0,
                    project_id="proj_conc_1",
                    user_tier="tier_conc",
                    source_path=str(conc_path),
                )

                def _run_stale_write() -> None:
                    for _ in range(5):
                        real_persist_client._persist_refreshed_token(
                            cred_c_stale, expected_generation=gen_c_old
                        )

                def _run_meta_write() -> None:
                    for _ in range(5):
                        real_persist_client._persist_refreshed_token(
                            cred_c_meta, metadata_only=True
                        )

                with concurrent.futures.ThreadPoolExecutor(max_workers=2) as pool:
                    f1 = pool.submit(_run_stale_write)
                    f2 = pool.submit(_run_meta_write)
                    f1.result()
                    f2.result()
                conc_disk = json.loads(conc_path.read_text(encoding="utf-8"))
                assert conc_disk["token"]["access_token"] == "tok_conc_winner"
                assert conc_disk["project_id"] == "proj_conc_1"
                import os

                leftover_tmps = [
                    name for name in os.listdir(tmpdir) if name.endswith(".tmp")
                ]
                assert leftover_tmps == [], (
                    f"Unexpected leftover tmp files: {leftover_tmps}"
                )

            # Sub-case (e): Heterogeneous timeout_s isolation (short leader doesn't poison long waiter;
            # short waiter times out without cancelling long leader).
            e_call_count = [0]
            e_first_entered = asyncio.Event()
            e_short_release = asyncio.Event()
            e_long_release = asyncio.Event()

            class _HeteroTimeoutSession:
                def post(
                    self,
                    url: str,
                    *,
                    data: object = None,
                    headers: object = None,
                    timeout: object = None,
                ) -> object:
                    _ = (url, data, headers)
                    t_total = (
                        float(timeout.total)
                        if isinstance(timeout, aiohttp.ClientTimeout)
                        and timeout.total is not None
                        else 10.0
                    )

                    class _HeteroCM:
                        status = 200

                        async def __aenter__(self) -> _HeteroCM:
                            e_call_count[0] += 1
                            e_first_entered.set()
                            if t_total < 0.5:
                                await e_short_release.wait()
                                raise asyncio.TimeoutError("short leader timed out")
                            await e_long_release.wait()
                            return self

                        async def __aexit__(
                            self, exc_type: object, exc: object, tb: object
                        ) -> bool:
                            _ = (exc_type, exc, tb)
                            return False

                        async def read(self) -> bytes:
                            return json.dumps(
                                {"access_token": "tok_e_long_ok", "expires_in": 3600}
                            ).encode("utf-8")

                    return _HeteroCM()

            hetero_sess = _HeteroTimeoutSession()
            # e1: Under default GEMINI_CONNECT_TIMEOUT_SECONDS (15.0s), short leader (0.35s,
            # single candidate) waits for long waiter (waiters==2) then times out ->
            # long waiter (5.0s) retries and succeeds with e_call_count == 2.
            assert float(_ve_get_global("GEMINI_CONNECT_TIMEOUT_SECONDS")) == 15.0
            orig_oauth_cfgs_e1 = _ve_get_global("GEMINI_OAUTH_CLIENT_CONFIGS")
            _ve_patch_global("GEMINI_OAUTH_CLIENT_CONFIGS", ())
            try:
                cred_e1_short = _m_ve_gemini_common_models.GeminiOAuthCredential(
                    credential_id="cred_sf_e1",
                    access_token="tok_e1_old",
                    refresh_token="rt_e1",
                    expiry=time.time() - 60.0,
                    auth_method="oauth_custom",
                    client_id="cid_e1",
                    client_secret="csec_e1",
                )
                cred_e1_long = _m_ve_gemini_common_models.GeminiOAuthCredential(
                    credential_id="cred_sf_e1",
                    access_token="tok_e1_old",
                    refresh_token="rt_e1",
                    expiry=time.time() - 60.0,
                    auth_method="oauth_custom",
                    client_id="cid_e1",
                    client_secret="csec_e1",
                )
                e_long_release.set()
                t_e1_s = asyncio.create_task(
                    client.ensure_access_token(
                        cast(aiohttp.ClientSession, hetero_sess),
                        cred_e1_short,
                        timeout_s=0.35,
                    )
                )
                await asyncio.wait_for(e_first_entered.wait(), timeout=1.0)
                t_e1_l = asyncio.create_task(
                    client.ensure_access_token(
                        cast(aiohttp.ClientSession, hetero_sess),
                        cred_e1_long,
                        timeout_s=5.0,
                    )
                )
                cur_loop = asyncio.get_running_loop()
                bucket_e1 = GeminiHTTPClient._ROBIN_INFLIGHT_TOKEN_REFRESHES.get(
                    cur_loop
                )
                for _ in range(50):
                    if (
                        bucket_e1 is not None
                        and "cred_sf_e1" in bucket_e1
                        and bucket_e1["cred_sf_e1"].waiters >= 2
                    ):
                        break
                    await _rr_yield_loop_tick()
                assert (
                    bucket_e1 is not None
                    and "cred_sf_e1" in bucket_e1
                    and bucket_e1["cred_sf_e1"].waiters == 2
                ), (
                    "Expected both short leader and long waiter attached before releasing timeout"
                )
                e_short_release.set()
                res_e1_s, res_e1_l = await asyncio.wait_for(
                    asyncio.gather(t_e1_s, t_e1_l, return_exceptions=True),
                    timeout=3.0,
                )
                assert isinstance(res_e1_s, asyncio.TimeoutError), f"got {res_e1_s!r}"
                assert res_e1_l == "tok_e_long_ok", f"got {res_e1_l!r}"
                assert e_call_count[0] == 2, (
                    f"Expected short leader (1) + long waiter retry (1) = 2 POSTs, got {e_call_count[0]}"
                )
            finally:
                _ve_patch_global("GEMINI_OAUTH_CLIENT_CONFIGS", orig_oauth_cfgs_e1)

            # e2: Long leader (2.0s) running + short waiter (0.08s) arrives ->
            # short waiter times out promptly without cancelling long leader.
            e_first_entered.clear()
            e_long_release.clear()
            cred_e2_long = _m_ve_gemini_common_models.GeminiOAuthCredential(
                credential_id="cred_sf_e2",
                access_token="tok_e2_old",
                refresh_token="rt_e2",
                expiry=time.time() - 60.0,
                auth_method="gemini_app",
            )
            cred_e2_short = _m_ve_gemini_common_models.GeminiOAuthCredential(
                credential_id="cred_sf_e2",
                access_token="tok_e2_old",
                refresh_token="rt_e2",
                expiry=time.time() - 60.0,
                auth_method="gemini_app",
            )
            t_e2_l = asyncio.create_task(
                client.ensure_access_token(
                    cast(aiohttp.ClientSession, hetero_sess),
                    cred_e2_long,
                    timeout_s=2.0,
                )
            )
            await asyncio.wait_for(e_first_entered.wait(), timeout=1.0)
            t_e2_s = asyncio.create_task(
                client.ensure_access_token(
                    cast(aiohttp.ClientSession, hetero_sess),
                    cred_e2_short,
                    timeout_s=0.08,
                )
            )
            res_e2_s = await asyncio.wait_for(
                asyncio.gather(t_e2_s, return_exceptions=True), timeout=1.0
            )
            assert isinstance(res_e2_s[0], asyncio.TimeoutError)
            assert not t_e2_l.done(), "Short waiter timeout must not cancel long leader"
            e_long_release.set()
            res_e2_l = await asyncio.wait_for(t_e2_l, timeout=1.5)
            assert res_e2_l == "tok_e_long_ok"

            # Sub-case (f): Short-budget leader hits permanent HTTP 400 invalid_grant ->
            # long-budget waiter immediately receives RuntimeError with strictly 1 OAuth POST (no retry).
            f_post_calls = [0]
            f_entered = asyncio.Event()
            f_release = asyncio.Event()

            class _InvalidGrantSession:
                def post(
                    self,
                    url: str,
                    *,
                    data: object = None,
                    headers: object = None,
                    timeout: object = None,
                ) -> object:
                    _ = (url, data, headers, timeout)

                    class _BadGrantCM:
                        status = 400

                        async def __aenter__(self) -> _BadGrantCM:
                            f_post_calls[0] += 1
                            f_entered.set()
                            await f_release.wait()
                            return self

                        async def __aexit__(
                            self, exc_type: object, exc: object, tb: object
                        ) -> bool:
                            _ = (exc_type, exc, tb)
                            return False

                        async def read(self) -> bytes:
                            return json.dumps(
                                {
                                    "error": "invalid_grant",
                                    "error_description": "Token has been revoked.",
                                }
                            ).encode("utf-8")

                    return _BadGrantCM()

            bad_grant_sess = _InvalidGrantSession()
            cred_f_short = _m_ve_gemini_common_models.GeminiOAuthCredential(
                credential_id="cred_sf_f_400",
                access_token="tok_f_old",
                refresh_token="rt_f_revoked",
                expiry=time.time() - 60.0,
                auth_method="gemini_app",
            )
            cred_f_long = _m_ve_gemini_common_models.GeminiOAuthCredential(
                credential_id="cred_sf_f_400",
                access_token="tok_f_old",
                refresh_token="rt_f_revoked",
                expiry=time.time() - 60.0,
                auth_method="gemini_app",
            )
            t_f_s = asyncio.create_task(
                client.ensure_access_token(
                    cast(aiohttp.ClientSession, bad_grant_sess),
                    cred_f_short,
                    timeout_s=0.2,
                )
            )
            await asyncio.wait_for(f_entered.wait(), timeout=1.0)
            t_f_l = asyncio.create_task(
                client.ensure_access_token(
                    cast(aiohttp.ClientSession, bad_grant_sess),
                    cred_f_long,
                    timeout_s=2.0,
                )
            )
            bucket_f = GeminiHTTPClient._ROBIN_INFLIGHT_TOKEN_REFRESHES.get(cur_loop)
            for _ in range(50):
                if (
                    bucket_f is not None
                    and "cred_sf_f_400" in bucket_f
                    and bucket_f["cred_sf_f_400"].waiters >= 2
                ):
                    break
                await _rr_yield_loop_tick()
            f_release.set()
            res_f_s, res_f_l = await asyncio.wait_for(
                asyncio.gather(t_f_s, t_f_l, return_exceptions=True), timeout=2.0
            )
            assert isinstance(res_f_s, RuntimeError), f"got {res_f_s!r}"
            assert isinstance(res_f_l, RuntimeError), f"got {res_f_l!r}"
            assert f_post_calls[0] == 1, (
                f"Permanent HTTP 400 invalid_grant must not trigger retry POST, got {f_post_calls[0]}"
            )

            # Sub-case (g): Cross-loop force_refresh clears cache while older generation returns ->
            # result.generation < latest_gen and latest_cached is None must NOT pollute cred.
            class _SupersededOAuthSession:
                def __init__(self, target_cid: str) -> None:
                    self._cid = target_cid
                    self.post_calls = 0

                def post(
                    self,
                    url: str,
                    *,
                    data: object = None,
                    headers: object = None,
                    timeout: object = None,
                ) -> object:
                    _ = (url, data, headers, timeout)
                    self.post_calls += 1
                    cid_ref = self._cid

                    class _SupCM:
                        status = 200

                        async def __aenter__(self) -> _SupCM:
                            # Simulate another loop starting a newer force_refresh: bump latest_gen and pop cache.
                            newer_gen = GeminiHTTPClient._next_token_refresh_gen()
                            with _m_ve_gemini_robin_auth._GEMINI_RUNTIME_TOKEN_LOCK:
                                GeminiHTTPClient._ROBIN_CRED_LATEST_GEN[cid_ref] = (
                                    newer_gen + 100
                                )
                                _m_ve_gemini_robin_auth._GEMINI_RUNTIME_TOKEN_CACHE.pop(
                                    cid_ref, None
                                )
                            return self

                        async def __aexit__(
                            self, exc_type: object, exc: object, tb: object
                        ) -> bool:
                            _ = (exc_type, exc, tb)
                            return False

                        async def read(self) -> bytes:
                            return json.dumps(
                                {
                                    "access_token": "tok_superseded_stale",
                                    "expires_in": 3600,
                                }
                            ).encode("utf-8")

                    return _SupCM()

            cred_g_force = _m_ve_gemini_common_models.GeminiOAuthCredential(
                credential_id="cred_sf_g_force",
                access_token="tok_g_original",
                refresh_token="rt_g_force",
                expiry=time.time() - 60.0,
                auth_method="gemini_app",
            )
            sup_sess_force = _SupersededOAuthSession("cred_sf_g_force")
            sup_err: Exception | None = None
            try:
                await client.ensure_access_token(
                    cast(aiohttp.ClientSession, sup_sess_force),
                    cred_g_force,
                    force_refresh=True,
                )
            except RuntimeError as exc:
                sup_err = exc
            assert sup_err is not None and "superseded" in str(sup_err).lower(), (
                f"Expected fail-closed superseded RuntimeError, got {sup_err!r}"
            )
            assert sup_sess_force.post_calls == 1, (
                f"Superseded force_refresh must fail-closed after 1 POST, got {sup_sess_force.post_calls}"
            )
            assert cred_g_force.access_token == "tok_g_original", (
                f"Superseded force_refresh must not pollute cred: {cred_g_force.access_token!r}"
            )

            cred_g_norm = _m_ve_gemini_common_models.GeminiOAuthCredential(
                credential_id="cred_sf_g_norm",
                access_token="tok_g_norm_orig",
                refresh_token="rt_g_norm",
                expiry=time.time() - 60.0,
                auth_method="gemini_app",
            )
            sup_sess_norm = _SupersededOAuthSession("cred_sf_g_norm")
            tok_g_norm = await client.ensure_access_token(
                cast(aiohttp.ClientSession, sup_sess_norm),
                cred_g_norm,
                force_refresh=False,
            )
            assert tok_g_norm == "tok_superseded_stale"
            assert sup_sess_norm.post_calls == 1, (
                f"Superseded non-force refresh must not blind-retry POST, got {sup_sess_norm.post_calls}"
            )
            assert cred_g_norm.access_token == "tok_g_norm_orig", (
                f"Superseded non-force refresh must not pollute cred: {cred_g_norm.access_token!r}"
            )

            # Sub-case (h): Slow Keychain read counts against oauth_deadline and times out promptly
            # without issuing any OAuth HTTP POST.
            kc_posts = [0]

            class _CountingNoPostSession:
                def post(
                    self,
                    url: str,
                    *,
                    data: object = None,
                    headers: object = None,
                    timeout: object = None,
                ) -> object:
                    _ = (url, data, headers, timeout)
                    kc_posts[0] += 1
                    raise AssertionError(
                        "OAuth POST must not run after Keychain timeout"
                    )

            kc_release = threading.Event()
            kc_exited = threading.Event()

            def _slow_keychain_read() -> list[object]:
                try:
                    kc_release.wait(timeout=2.0)
                    return []
                finally:
                    kc_exited.set()

            _ve_patch_global("_gemini_read_gemini_app_credentials", _slow_keychain_read)
            try:
                cred_h = _m_ve_gemini_common_models.GeminiOAuthCredential(
                    credential_id="cred_sf_h_kc",
                    access_token="tok_h_old",
                    refresh_token="rt_h",
                    expiry=time.time() - 60.0,
                    auth_method="gemini_app",
                )
                kc_timed_out = False
                try:
                    await client.ensure_access_token(
                        cast(aiohttp.ClientSession, _CountingNoPostSession()),
                        cred_h,
                        timeout_s=0.06,
                    )
                except asyncio.TimeoutError:
                    kc_timed_out = True
                assert kc_timed_out is True, (
                    "Slow Keychain read must time out within explicit oauth_deadline"
                )
                assert kc_posts[0] == 0
            finally:
                kc_release.set()
                kc_exited.wait(timeout=2.0)

                def _empty_kc_h() -> list[object]:
                    return []

                _ve_patch_global("_gemini_read_gemini_app_credentials", _empty_kc_h)

            # Sub-case (i): Empty stale_tokens (cred.access_token == "") on force_refresh=True
            # colliding with in-flight normal refresh still reuses the freshly fetched token.
            b_post_calls[0] = 0
            peak_inflight_posts[0] = 0
            b_next_tokens[:] = ["tok_i_fresh"]
            b_next_errors[:] = [None]
            b_entered.clear()
            b_release.clear()
            cred_i_n = _m_ve_gemini_common_models.GeminiOAuthCredential(
                credential_id="cred_sf_i_empty",
                access_token="",
                refresh_token="rt_i",
                expiry=0.0,
                auth_method="gemini_app",
            )
            cred_i_f = _m_ve_gemini_common_models.GeminiOAuthCredential(
                credential_id="cred_sf_i_empty",
                access_token="",
                refresh_token="rt_i",
                expiry=0.0,
                auth_method="gemini_app",
            )
            t_i_n = asyncio.create_task(
                client.ensure_access_token(
                    cast(aiohttp.ClientSession, seq_sess), cred_i_n
                )
            )
            await asyncio.wait_for(b_entered.wait(), timeout=1.0)
            t_i_f = asyncio.create_task(
                client.ensure_access_token(
                    cast(aiohttp.ClientSession, seq_sess),
                    cred_i_f,
                    force_refresh=True,
                )
            )
            await _rr_yield_loop_tick()
            b_release.set()
            r_i_n, r_i_f = await asyncio.wait_for(
                asyncio.gather(t_i_n, t_i_f), timeout=2.0
            )
            assert r_i_n == "tok_i_fresh" and r_i_f == "tok_i_fresh"
            assert b_post_calls[0] == 1, (
                f"Empty stale_tokens force_refresh must reuse normal refresh result, got {b_post_calls[0]} POSTs"
            )

            # Sub-case (j): Refresh commit preserves existing non-empty project_id/user_tier
            # in _GEMINI_RUNTIME_TOKEN_CACHE when refreshed credential has empty metadata.
            with _m_ve_gemini_robin_auth._GEMINI_RUNTIME_TOKEN_LOCK:
                _m_ve_gemini_robin_auth._GEMINI_RUNTIME_TOKEN_CACHE[
                    "cred_sf_j_meta"
                ] = (
                    "tok_j_old",
                    time.time() - 60.0,
                    "proj_keep_123",
                    "tier_pro",
                )
            b_post_calls[0] = 0
            b_next_tokens[:] = ["tok_j_new"]
            b_next_errors[:] = [None]
            b_entered.clear()
            b_release.set()
            cred_j = _m_ve_gemini_common_models.GeminiOAuthCredential(
                credential_id="cred_sf_j_meta",
                access_token="tok_j_old",
                refresh_token="rt_j",
                expiry=time.time() - 60.0,
                auth_method="gemini_app",
                project_id="",
                user_tier="",
            )
            tok_j = await client.ensure_access_token(
                cast(aiohttp.ClientSession, seq_sess), cred_j
            )
            assert tok_j == "tok_j_new"
            with _m_ve_gemini_robin_auth._GEMINI_RUNTIME_TOKEN_LOCK:
                cached_j = _m_ve_gemini_robin_auth._GEMINI_RUNTIME_TOKEN_CACHE.get(
                    "cred_sf_j_meta"
                )
            assert cached_j is not None
            assert cached_j[0] == "tok_j_new"
            assert cached_j[2] == "proj_keep_123", (
                f"Existing cached project_id must be preserved on refresh commit, got {cached_j}"
            )
            assert cached_j[3] == "tier_pro", (
                f"Existing cached user_tier must be preserved on refresh commit, got {cached_j}"
            )

            # Sub-case (k): Short-budget Caller A enters first, wide-budget Caller B piggybacks.
            # OAuth finishes after A's timeout but before B's -> A raises TimeoutError, B succeeds
            # on the SAME in-flight leader (total 1 OAuth POST).
            b_post_calls[0] = 0
            peak_inflight_posts[0] = 0
            b_next_tokens[:] = ["tok_k_shared"]
            b_next_errors[:] = [None]
            b_entered.clear()
            b_release.clear()
            cred_k_a = _m_ve_gemini_common_models.GeminiOAuthCredential(
                credential_id="cred_sf_k_decouple",
                access_token="tok_k_old",
                refresh_token="rt_k",
                expiry=time.time() - 60.0,
                auth_method="gemini_app",
            )
            cred_k_b = _m_ve_gemini_common_models.GeminiOAuthCredential(
                credential_id="cred_sf_k_decouple",
                access_token="tok_k_old",
                refresh_token="rt_k",
                expiry=time.time() - 60.0,
                auth_method="gemini_app",
            )
            t_k_a = asyncio.create_task(
                client.ensure_access_token(
                    cast(aiohttp.ClientSession, seq_sess), cred_k_a, timeout_s=0.06
                )
            )
            await asyncio.wait_for(b_entered.wait(), timeout=1.0)
            t_k_b = asyncio.create_task(
                client.ensure_access_token(
                    cast(aiohttp.ClientSession, seq_sess), cred_k_b, timeout_s=2.0
                )
            )
            await _rr_yield_loop_tick()
            a_timed_out = False
            try:
                await t_k_a
            except asyncio.TimeoutError:
                a_timed_out = True
            assert a_timed_out is True, "Short-budget Caller A must time out promptly"
            b_release.set()
            tok_k_b = await asyncio.wait_for(t_k_b, timeout=1.5)
            assert tok_k_b == "tok_k_shared"
            assert b_post_calls[0] == 1, (
                f"Wide-budget Caller B must reuse Caller A's in-flight leader (expected 1 POST, got {b_post_calls[0]})"
            )
        finally:
            _ve_patch_global("_gemini_read_gemini_app_credentials", orig_read_app)
            _ve_patch_global("_robin_migrate_account_caches", orig_migrate)
            with _m_ve_gemini_robin_auth._GEMINI_RUNTIME_TOKEN_LOCK:
                for cid_clean in (
                    cred_id,
                    "cred_sf_to_dual",
                    "cred_sf_to_dual_small",
                    "cred_sf_to_single",
                    "cred_sf_to_distinct",
                    "cred_sf_to_distinct_small",
                    "cred_sf_b1",
                    "cred_sf_b2",
                    "cred_sf_b3",
                    "cred_sf_c",
                    "cred_sf_d_nested",
                    "cred_sf_d_flat",
                    "cred_sf_d_conc",
                    "cred_sf_e1",
                    "cred_sf_e2",
                    "cred_sf_f_400",
                    "cred_sf_g_force",
                    "cred_sf_g_norm",
                    "cred_sf_h_kc",
                    "cred_sf_i_empty",
                    "cred_sf_j_meta",
                    "cred_sf_k_decouple",
                ):
                    _m_ve_gemini_robin_auth._GEMINI_RUNTIME_TOKEN_CACHE.pop(
                        cid_clean, None
                    )
                    client._ROBIN_CRED_LATEST_GEN.pop(cid_clean, None)
            with _m_ve_gemini_common_models._GEMINI_APP_CRED_LOCK:
                _m_ve_gemini_common_models._GEMINI_APP_CRED_CACHE = orig_app_cache
            _rr_cleanup_global_robin_state()

    _rr_run_async_with_task_guard(
        _run(),
        test_id="test_robin_access_token_singleflight_coalescing",
    )


@selftest("gemini.robin", inline=True)
def test_robin_access_token_singleflight_cancel_isolation() -> None:
    """Cancelling one waiter or closing its session isolates sibling waiters; cancelling all cleans up own_session."""

    async def _run() -> None:
        orig_read_app = _ve_get_global("_gemini_read_gemini_app_credentials")
        orig_migrate = _ve_get_global("_robin_migrate_account_caches")
        orig_client_session_cls = aiohttp.ClientSession
        orig_request = aiohttp.ClientSession._request
        with _m_ve_gemini_common_models._GEMINI_APP_CRED_LOCK:
            orig_app_cache_iso = _m_ve_gemini_common_models._GEMINI_APP_CRED_CACHE

        created_own_sessions: list[aiohttp.ClientSession] = []
        post_calls = 0
        current_token = ["tok_cancel_iso_1"]
        post_started = asyncio.Event()
        post_release = asyncio.Event()
        leader_cancel_seen = asyncio.Event()

        class _OfflineResp:
            status = 200

            async def __aenter__(self) -> _OfflineResp:
                return self

            async def __aexit__(
                self, exc_type: object, exc: object, tb: object
            ) -> bool:
                _ = (exc_type, exc, tb)
                return False

            async def read(self) -> bytes:
                return json.dumps(
                    {"access_token": current_token[0], "expires_in": 3600}
                ).encode("utf-8")

            def release(self) -> None:
                pass

            def close(self) -> None:
                pass

        async def _fake_request(
            self: aiohttp.ClientSession,
            method: str,
            url: object,
            **_kwargs: object,
        ) -> _OfflineResp:
            nonlocal post_calls
            _ = (method, url)
            if self.closed:
                raise RuntimeError("Session is closed")
            post_calls += 1
            post_started.set()
            try:
                await post_release.wait()
            except asyncio.CancelledError:
                leader_cancel_seen.set()
                raise
            return _OfflineResp()

        # Construct caller's real ClientSession BEFORE patching aiohttp.ClientSession
        # so created_own_sessions only tracks internal own_session allocations.
        session_a = orig_client_session_cls()
        assert getattr(session_a, "post", None) is not None
        assert (
            _m_ve_gemini_robin_h2_mux._robin_session_post_is_custom(session_a) is False
        )

        own_session_closed_events: list[asyncio.Event] = []

        def _tracked_factory() -> aiohttp.ClientSession:
            sess = orig_client_session_cls()
            closed_ev = asyncio.Event()
            orig_close = sess.close

            async def _wrapped_close() -> None:
                try:
                    await orig_close()
                finally:
                    closed_ev.set()

            _rr_setattr(sess, "close", _wrapped_close)
            created_own_sessions.append(sess)
            own_session_closed_events.append(closed_ev)
            return sess

        def _empty_read_app_creds() -> list[
            _m_ve_gemini_common_models.GeminiOAuthCredential
        ]:
            return []

        def _noop_migrate(_o: str, _n: str, *, device_id: str = "") -> None:
            _ = (_o, _n, device_id)

        def _noop_persist(_c: object) -> None:
            _ = _c

        _rr_setattr(aiohttp.ClientSession, "_request", _fake_request)
        _rr_setattr(aiohttp, "ClientSession", _tracked_factory)
        _ve_patch_global("_gemini_read_gemini_app_credentials", _empty_read_app_creds)
        _ve_patch_global("_robin_migrate_account_caches", _noop_migrate)

        cred_id_a = "cred_sf_cancel_iso_a"
        cred_id_b = "cred_sf_cancel_iso_b"
        client = GeminiHTTPClient([])
        _rr_setattr(client, "_persist_refreshed_token", _noop_persist)
        with _m_ve_gemini_robin_auth._GEMINI_RUNTIME_TOKEN_LOCK:
            _m_ve_gemini_robin_auth._GEMINI_RUNTIME_TOKEN_CACHE.pop(cred_id_a, None)
            _m_ve_gemini_robin_auth._GEMINI_RUNTIME_TOKEN_CACHE.pop(cred_id_b, None)
        try:
            # Sub-scenario (a): Waiter A cancelled & closes session_a; Waiter B still succeeds.
            cred_a1 = _m_ve_gemini_common_models.GeminiOAuthCredential(
                credential_id=cred_id_a,
                access_token="tok_old_a",
                refresh_token="rt_iso_a",
                expiry=time.time() - 60.0,
                auth_method="gemini_app",
            )
            cred_a2 = _m_ve_gemini_common_models.GeminiOAuthCredential(
                credential_id=cred_id_a,
                access_token="tok_old_a",
                refresh_token="rt_iso_a",
                expiry=time.time() - 60.0,
                auth_method="gemini_app",
            )
            task_a = asyncio.create_task(client.ensure_access_token(session_a, cred_a1))
            task_b = asyncio.create_task(client.ensure_access_token(session_a, cred_a2))
            await asyncio.wait_for(post_started.wait(), timeout=1.0)
            await _rr_yield_loop_tick()

            task_a.cancel()
            await asyncio.gather(task_a, return_exceptions=True)
            await session_a.close()
            assert session_a.closed is True

            post_release.set()
            tok_b = await asyncio.wait_for(task_b, timeout=1.5)
            assert tok_b == "tok_cancel_iso_1", (
                f"Waiter B expected fresh token, got {tok_b}"
            )
            assert cred_a2.access_token == "tok_cancel_iso_1"
            assert len(created_own_sessions) == 1, (
                f"Expected 1 isolated own_session, got {len(created_own_sessions)}"
            )
            assert post_calls == 1, f"Expected 1 OAuth POST, got {post_calls}"
            await asyncio.wait_for(own_session_closed_events[0].wait(), timeout=1.0)
            assert created_own_sessions[0].closed is True, (
                "Isolated own_session must be closed after refresh completes"
            )

            # Sub-scenario (b): All waiters cancelled -> leader cancelled & own_session closed;
            # subsequent Waiter C starts a fresh refresh cleanly.
            post_started.clear()
            post_release.clear()
            leader_cancel_seen.clear()
            current_token[0] = "tok_cancel_iso_2"

            session_b = orig_client_session_cls()
            try:
                cred_b1 = _m_ve_gemini_common_models.GeminiOAuthCredential(
                    credential_id=cred_id_b,
                    access_token="tok_old_b",
                    refresh_token="rt_iso_b",
                    expiry=time.time() - 60.0,
                    auth_method="gemini_app",
                )
                cred_b2 = _m_ve_gemini_common_models.GeminiOAuthCredential(
                    credential_id=cred_id_b,
                    access_token="tok_old_b",
                    refresh_token="rt_iso_b",
                    expiry=time.time() - 60.0,
                    auth_method="gemini_app",
                )
                tb1 = asyncio.create_task(
                    client.ensure_access_token(session_b, cred_b1)
                )
                tb2 = asyncio.create_task(
                    client.ensure_access_token(session_b, cred_b2)
                )
                await asyncio.wait_for(post_started.wait(), timeout=1.0)
                await _rr_yield_loop_tick()

                tb1.cancel()
                tb2.cancel()
                await asyncio.gather(tb1, tb2, return_exceptions=True)
                await asyncio.wait_for(leader_cancel_seen.wait(), timeout=1.0)
                assert len(created_own_sessions) == 2
                await asyncio.wait_for(own_session_closed_events[1].wait(), timeout=1.0)
                assert created_own_sessions[1].closed is True, (
                    "own_session must be closed via shielded cleanup when all waiters cancel"
                )

                # New waiter C succeeds on a fresh leader task.
                post_release.set()
                cred_c = _m_ve_gemini_common_models.GeminiOAuthCredential(
                    credential_id=cred_id_b,
                    access_token="tok_old_b",
                    refresh_token="rt_iso_b",
                    expiry=time.time() - 60.0,
                    auth_method="gemini_app",
                )
                tok_c = await asyncio.wait_for(
                    client.ensure_access_token(session_b, cred_c), timeout=1.5
                )
                assert tok_c == "tok_cancel_iso_2"
                assert cred_c.access_token == "tok_cancel_iso_2"
                await asyncio.wait_for(own_session_closed_events[2].wait(), timeout=1.0)
                assert created_own_sessions[2].closed is True

                # Sub-scenario (c): Evicted old leader (no longer in bucket) is still
                # cancelled when its last waiter cancels, without disturbing the new leader.
                cred_id_c = "cred_iso_c"
                post_started.clear()
                post_release.clear()
                leader_cancel_seen.clear()
                cred_ev1 = _m_ve_gemini_common_models.GeminiOAuthCredential(
                    credential_id=cred_id_c,
                    access_token="tok_old_c",
                    refresh_token="rt_iso_c",
                    expiry=time.time() - 60.0,
                    auth_method="gemini_app",
                )
                t_evicted = asyncio.create_task(
                    client.ensure_access_token(session_b, cred_ev1)
                )
                await asyncio.wait_for(post_started.wait(), timeout=1.0)
                loop = asyncio.get_running_loop()
                sf_bucket = client._ROBIN_INFLIGHT_TOKEN_REFRESHES.get(loop, {})
                old_entry = sf_bucket.pop(cred_id_c, None)
                assert old_entry is not None

                # A newer leader takes over bucket[cred_id_c] while t_evicted still awaits old_entry.
                post_started.clear()
                cred_ev2 = _m_ve_gemini_common_models.GeminiOAuthCredential(
                    credential_id=cred_id_c,
                    access_token="tok_old_c",
                    refresh_token="rt_iso_c",
                    expiry=time.time() - 60.0,
                    auth_method="gemini_app",
                )
                t_new_leader = asyncio.create_task(
                    client.ensure_access_token(session_b, cred_ev2, force_refresh=True)
                )
                await asyncio.wait_for(post_started.wait(), timeout=1.0)
                new_entry = sf_bucket.get(cred_id_c)
                assert new_entry is not None and new_entry is not old_entry

                # Cancelling t_evicted drops old_entry.waiters to 0 -> old_entry.task must cancel
                # even though bucket[cred_id_c] now points to new_entry.
                t_evicted.cancel()
                await asyncio.gather(t_evicted, return_exceptions=True)
                await asyncio.wait_for(leader_cancel_seen.wait(), timeout=1.0)
                assert sf_bucket.get(cred_id_c) is new_entry, (
                    "Cancelling evicted old leader must not pop the replacement leader from bucket"
                )
                post_release.set()
                tok_ev2 = await asyncio.wait_for(t_new_leader, timeout=1.5)
                assert tok_ev2.startswith("tok_cancel_iso_")
            finally:
                if not session_b.closed:
                    await session_b.close()
        finally:
            _rr_setattr(aiohttp, "ClientSession", orig_client_session_cls)
            _rr_setattr(aiohttp.ClientSession, "_request", orig_request)
            _ve_patch_global("_gemini_read_gemini_app_credentials", orig_read_app)
            _ve_patch_global("_robin_migrate_account_caches", orig_migrate)
            if not session_a.closed:
                await session_a.close()
            for s in created_own_sessions:
                if not s.closed:
                    await s.close()
            with _m_ve_gemini_robin_auth._GEMINI_RUNTIME_TOKEN_LOCK:
                for cid_iso in (cred_id_a, cred_id_b, "cred_iso_c"):
                    _m_ve_gemini_robin_auth._GEMINI_RUNTIME_TOKEN_CACHE.pop(
                        cid_iso, None
                    )
                    client._ROBIN_CRED_LATEST_GEN.pop(cid_iso, None)
            with _m_ve_gemini_common_models._GEMINI_APP_CRED_LOCK:
                _m_ve_gemini_common_models._GEMINI_APP_CRED_CACHE = orig_app_cache_iso
            _rr_cleanup_global_robin_state()

    _rr_run_async_with_task_guard(
        _run(),
        test_id="test_robin_access_token_singleflight_cancel_isolation",
    )


@selftest("gemini.robin", inline=True)
def test_h2_mux_concurrent_send_data_window_no_lost_wakeup() -> None:
    """Per-stream window_event prevents stream B clear() from wiping stream A's WindowUpdated wakeup."""

    async def _run() -> None:
        orig_idle = _ve_get_global("GEMINI_STREAM_IDLE_TIMEOUT_SECONDS")
        _ve_patch_global("GEMINI_STREAM_IDLE_TIMEOUT_SECONDS", 5.0)
        reader = _rr_BlockingReader()
        writer = _rr_FakeWriter()

        windows: dict[int, int] = {1: 0, 3: 0, 5: 0}
        checked_zero: dict[int, asyncio.Event] = {
            1: asyncio.Event(),
            3: asyncio.Event(),
            5: asyncio.Event(),
        }
        events_order: list[str] = []

        class _PerStreamWindowConn(_rr_StubH2Conn):
            def local_flow_control_window(self, stream_id: int) -> int:
                w = windows.get(stream_id, 0)
                if w <= 0 and stream_id in checked_zero:
                    if stream_id == 3 and "b_zero" not in events_order:
                        events_order.append("b_zero")
                    checked_zero[stream_id].set()
                return w

            def send_data(
                self, stream_id: int, data: bytes, end_stream: bool = False
            ) -> None:
                if stream_id == 1:
                    events_order.append("a_sent")
                super().send_data(stream_id, data, end_stream=end_stream)

        conn = _PerStreamWindowConn()
        mux = _RobinHTTP2Mux(
            "example.test",
            cast(asyncio.StreamReader, reader),
            cast(asyncio.StreamWriter, writer),
            cast(h2.connection.H2Connection, conn),
        )
        conn._mux_ref = mux
        try:
            for sid in (1, 3, 5):
                mux.streams[sid] = _RobinHTTP2StreamState(
                    stream_id=sid,
                    queue=asyncio.Queue(),
                    headers={"Content-Type": "application/grpc"},
                    ended_event=asyncio.Event(),
                )

            task_a: asyncio.Task[None] | None = None
            task_b: asyncio.Task[None] | None = None
            task_c: asyncio.Task[None] | None = None
            try:
                task_a = asyncio.create_task(
                    mux.send_data(1, b"AAAA", end_stream=False)
                )
                await asyncio.wait_for(checked_zero[1].wait(), timeout=0.5)
                await _rr_yield_loop_tick()

                # Queue task_b BEFORE dispatching WindowUpdated for stream 1 so FIFO scheduling
                # guarantees task_b enters send_data(window==0) and clears its window_event
                # BEFORE task_a resumes.
                task_b = asyncio.create_task(
                    mux.send_data(3, b"BBBB", end_stream=False)
                )
                windows[1] = 64
                ev_wu = h2.events.WindowUpdated(stream_id=1, delta=64)
                mux._dispatch(ev_wu)
                await asyncio.wait_for(checked_zero[3].wait(), timeout=0.5)

                # Stream 1's per-stream window_event must still be set despite stream 3's clear().
                st1_ev = getattr(mux.streams[1], "window_event", None)
                assert isinstance(st1_ev, asyncio.Event) and st1_ev.is_set(), (
                    "Stream 1 must retain its own set per-stream window_event after stream 3 clears"
                )

                # _WindowEventProxy must only expose broadcast set() without dead Event methods.
                assert callable(getattr(mux._window_event, "set", None))
                assert not hasattr(mux._window_event, "clear")
                assert not hasattr(mux._window_event, "is_set")
                assert not hasattr(mux._window_event, "wait")
                assert not hasattr(mux._window_event, "_ev")
                st3_ev = getattr(mux.streams[3], "window_event", None)
                assert isinstance(st3_ev, asyncio.Event)
                st3_ev.clear()
                mux._window_event.set()
                assert st3_ev.is_set(), (
                    "_WindowEventProxy.set() must fan out to all per-stream window_events"
                )
                st3_ev.clear()

                # Stream A must NOT lose its wakeup and must complete promptly after stream B ran clear().
                await asyncio.wait_for(task_a, timeout=0.4)
                assert events_order == ["b_zero", "a_sent"], (
                    f"Expected stream B zero-window clear before stream A send, got {events_order}"
                )
                sent_for_1 = [d for s, d, _e in conn.sent_data if s == 1]
                assert sent_for_1 == [b"AAAA"], (
                    f"Expected stream 1 payload sent, got {sent_for_1}"
                )

                # Stream B must wake immediately on StreamReset (well below 5.0s idle timeout)
                # and raise GeminiStreamError("...closed..."), NOT flow-control timeout.
                ev_rst = h2.events.StreamReset(stream_id=3, error_code=8)
                mux._dispatch(ev_rst)
                rst_err_msg = ""
                try:
                    await asyncio.wait_for(task_b, timeout=0.4)
                except _m_ve_gemini_common_models.GeminiStreamError as exc:
                    rst_err_msg = str(exc)
                assert "closed" in rst_err_msg.lower(), (
                    f"StreamReset must wake blocked send_data with closed error, got: {rst_err_msg!r}"
                )

                # Stream 5 must wake immediately on lock-free release_stream.
                task_c = asyncio.create_task(
                    mux.send_data(5, b"CCCC", end_stream=False)
                )
                await asyncio.wait_for(checked_zero[5].wait(), timeout=0.5)
                await _rr_yield_loop_tick()
                await mux.release_stream(5, reset=False)
                rel_err_msg = ""
                try:
                    await asyncio.wait_for(task_c, timeout=0.4)
                except _m_ve_gemini_common_models.GeminiStreamError as exc:
                    rel_err_msg = str(exc)
                assert "closed" in rel_err_msg.lower(), (
                    f"release_stream must wake blocked send_data with closed error, got: {rel_err_msg!r}"
                )
            finally:
                for t in (task_a, task_b, task_c):
                    if t is not None and not t.done():
                        t.cancel()
                pending = [t for t in (task_a, task_b, task_c) if t is not None]
                if pending:
                    await asyncio.gather(*pending, return_exceptions=True)
        finally:
            _ve_patch_global("GEMINI_STREAM_IDLE_TIMEOUT_SECONDS", orig_idle)
            mux.close_nowait()
            await asyncio.gather(mux._reader_task, return_exceptions=True)
            _rr_cleanup_global_robin_state()

    _rr_run_async_with_task_guard(
        _run(),
        test_id="test_h2_mux_concurrent_send_data_window_no_lost_wakeup",
    )


@selftest("gemini.robin", inline=True)
def test_h2_mux_capacity_overflow_creates_new_mux() -> None:
    """Full shared mux overflows to an unpooled mux without evicting pool; overflow mux closes on release/failure."""

    async def _run() -> None:
        from h2.exceptions import TooManyStreamsError

        orig_open_conn = asyncio.open_connection
        orig_h2_cls = h2.connection.H2Connection

        created_overflow_conns: list[_rr_StubH2Conn] = []
        next_conn_mode = ["ok"]
        hang_open_conn = [False]
        cancel_gate_entered = asyncio.Event()
        cancel_gate_hold = asyncio.Event()

        class _RemoteSettings:
            def __init__(self, max_streams: int) -> None:
                self.max_concurrent_streams = max_streams

        class _OverflowConn(_rr_StubH2Conn):
            def __init__(self, mode: str) -> None:
                super().__init__(auto_status=200 if mode == "ok" else None)
                self.remote_settings = _RemoteSettings(100)
                self._mode = mode

        async def _fake_open_connection(
            _host: str, _port: int, **_kw: object
        ) -> tuple[asyncio.StreamReader, asyncio.StreamWriter]:
            if hang_open_conn[0]:
                await asyncio.Event().wait()
            r = _rr_BlockingReader()
            w = _rr_FakeWriter()
            return (
                cast(asyncio.StreamReader, r),
                cast(asyncio.StreamWriter, w),
            )

        def _fake_h2_ctor(*_a: object, **_kw: object) -> h2.connection.H2Connection:
            c = _OverflowConn(next_conn_mode[0])
            created_overflow_conns.append(c)
            return cast(h2.connection.H2Connection, c)

        pool_key = ("example.test", "Bearer tok_overflow_cap")
        headers = {"Authorization": "Bearer tok_overflow_cap"}

        base_reader = _rr_BlockingReader()
        base_writer = _rr_FakeWriter()

        class _CapConn(_rr_StubH2Conn):
            def __init__(self, max_streams: int) -> None:
                super().__init__(auto_status=200)
                self.remote_settings = _RemoteSettings(max_streams)
                self.raise_too_many_once = False

            def send_headers(
                self,
                stream_id: int,
                hdrs: list[tuple[str, str]],
                *,
                end_stream: bool = False,
            ) -> None:
                if self.raise_too_many_once:
                    self.raise_too_many_once = False
                    raise TooManyStreamsError("Max outbound streams is 2")
                super().send_headers(stream_id, hdrs, end_stream=end_stream)

        shared_conn = _CapConn(max_streams=2)
        shared_mux = _RobinHTTP2Mux(
            "example.test",
            cast(asyncio.StreamReader, base_reader),
            cast(asyncio.StreamWriter, base_writer),
            cast(h2.connection.H2Connection, shared_conn),
            pool_key=pool_key,
        )
        shared_conn._mux_ref = shared_mux
        _m_ve_gemini_robin_h2_mux._ROBIN_HTTP2_MUXES[pool_key] = shared_mux

        # Fill shared_mux to capacity limit (remote_max=2 -> headroom=0, safe_limit=2).
        for sid in (1, 3):
            shared_mux.streams[sid] = _RobinHTTP2StreamState(
                stream_id=sid,
                queue=asyncio.Queue(),
                headers={"Content-Type": "application/grpc"},
                ended_event=asyncio.Event(),
            )
        shared_conn._next_sid = 5

        _rr_setattr(asyncio, "open_connection", _fake_open_connection)
        _rr_setattr(h2.connection, "H2Connection", _fake_h2_ctor)
        orig_mux_init = _RobinHTTP2Mux.__init__

        def _binding_mux_init(
            self: _RobinHTTP2Mux,
            host: str,
            reader: asyncio.StreamReader,
            writer: asyncio.StreamWriter,
            conn: h2.connection.H2Connection,
            pool_key: tuple[str, str] | None = None,
        ) -> None:
            orig_mux_init(self, host, reader, writer, conn, pool_key=pool_key)
            if isinstance(conn, _rr_StubH2Conn):
                conn._mux_ref = self

        _rr_setattr(_RobinHTTP2Mux, "__init__", _binding_mux_init)
        try:
            # Sub-case (a): Proactive overflow when shared_mux reaches safe headroom.
            next_conn_mode[0] = "ok"
            resp_a = await _m_ve_gemini_robin_auth._robin_post_http2_grpc(
                "https://example.test/ProcessQuery",
                headers,
                b"",
                end_stream=True,
                mux=shared_mux,
                timeout_s=2.0,
            )
            assert resp_a.status == 200, f"Expected overflow 200, got {resp_a.status}"
            overflow_mux_a = getattr(resp_a, "_mux", None)
            assert isinstance(overflow_mux_a, _RobinHTTP2Mux)
            assert overflow_mux_a is not shared_mux, (
                "Full shared_mux must overflow to a new mux"
            )
            assert (
                _m_ve_gemini_robin_h2_mux._ROBIN_HTTP2_MUXES.get(pool_key) is shared_mux
            ), "Healthy pooled mux must NOT be displaced by overflow mux"
            assert shared_mux.draining is False and shared_mux.closed is False

            resp_a.release()
            if overflow_mux_a._release_tasks:
                await asyncio.gather(
                    *list(overflow_mux_a._release_tasks), return_exceptions=True
                )
            await asyncio.gather(overflow_mux_a._reader_task, return_exceptions=True)
            assert overflow_mux_a.closed is True, (
                "Unpooled overflow mux must auto-close once its last stream releases"
            )

            # Sub-case (b): TOCTOU TooManyStreamsError triggers 1 overflow retry and clears stale err_out.
            shared_conn.remote_settings.max_concurrent_streams = 100
            shared_conn.raise_too_many_once = True
            err_out_b: dict[str, object] = {}
            resp_b = await _m_ve_gemini_robin_auth._robin_post_http2_grpc(
                "https://example.test/ProcessQuery",
                headers,
                b"",
                end_stream=True,
                mux=shared_mux,
                timeout_s=2.0,
                err_out=err_out_b,
            )
            assert resp_b.status == 200, (
                f"Expected TOCTOU overflow retry 200, got {resp_b.status}"
            )
            overflow_mux_b = getattr(resp_b, "_mux", None)
            assert isinstance(overflow_mux_b, _RobinHTTP2Mux)
            assert overflow_mux_b is not shared_mux
            assert "error_kind" not in err_out_b, (
                f"Stale error_kind must be cleared after overflow retry succeeds: {err_out_b}"
            )
            assert set(shared_mux.streams.keys()) == {1, 3}, (
                f"Failed TooManyStreamsError stream must not leak in shared_mux.streams: {shared_mux.streams.keys()}"
            )
            assert (
                _m_ve_gemini_robin_h2_mux._ROBIN_HTTP2_MUXES.get(pool_key) is shared_mux
            )
            assert shared_mux.draining is False

            resp_b.release()
            if overflow_mux_b._release_tasks:
                await asyncio.gather(
                    *list(overflow_mux_b._release_tasks), return_exceptions=True
                )
            await asyncio.gather(overflow_mux_b._reader_task, return_exceptions=True)
            assert overflow_mux_b.closed is True

            # Sub-case (c): Overflow mux cancelled mid-open_stream -> zero leak (closed & release tasks drained).
            shared_conn.remote_settings.max_concurrent_streams = 2
            next_conn_mode[0] = "hang"
            overflow_muxes_seen: list[_RobinHTTP2Mux] = []
            orig_open_stream = _RobinHTTP2Mux.open_stream

            async def _hooked_open_stream(
                self: _RobinHTTP2Mux,
                path: str,
                hdrs: dict[str, str],
                payload: bytes,
                *,
                end_stream: bool = True,
                timeout_s: float | None = None,
            ) -> _m_ve_gemini_robin_h2_mux._RobinHTTP2Response:
                if self is not shared_mux:
                    overflow_muxes_seen.append(self)
                    cancel_gate_entered.set()
                    await cancel_gate_hold.wait()
                return await orig_open_stream(
                    self,
                    path,
                    hdrs,
                    payload,
                    end_stream=end_stream,
                    timeout_s=timeout_s,
                )

            _rr_setattr(_RobinHTTP2Mux, "open_stream", _hooked_open_stream)
            try:
                cancel_task = asyncio.create_task(
                    _m_ve_gemini_robin_auth._robin_post_http2_grpc(
                        "https://example.test/ProcessQuery",
                        headers,
                        b"",
                        end_stream=True,
                        mux=shared_mux,
                        timeout_s=2.0,
                    )
                )
                await asyncio.wait_for(cancel_gate_entered.wait(), timeout=1.0)
                cancel_task.cancel()
                await asyncio.gather(cancel_task, return_exceptions=True)
            finally:
                _rr_setattr(_RobinHTTP2Mux, "open_stream", orig_open_stream)
                cancel_gate_hold.set()

            assert len(overflow_muxes_seen) == 1
            overflow_mux_c = overflow_muxes_seen[0]
            if overflow_mux_c._release_tasks:
                await asyncio.gather(
                    *list(overflow_mux_c._release_tasks), return_exceptions=True
                )
            await asyncio.gather(overflow_mux_c._reader_task, return_exceptions=True)
            assert overflow_mux_c.closed is True, (
                "Cancelled empty overflow mux must be closed in _robin_post_http2_grpc finally"
            )
            assert (
                _m_ve_gemini_robin_h2_mux._ROBIN_HTTP2_MUXES.get(pool_key) is shared_mux
            )

            # Sub-case (d): TOCTOU TooManyStreamsError followed by overflow dial timeout ->
            # returns 504 with get_mux_timeout, resp._mux is None, err_out['attempted_mux'] is None,
            # and healthy shared_mux remains pooled & not draining.
            shared_conn.remote_settings.max_concurrent_streams = 100
            shared_conn.raise_too_many_once = True
            hang_open_conn[0] = True
            err_out_d: dict[str, object] = {}
            try:
                resp_d = await _m_ve_gemini_robin_auth._robin_post_http2_grpc(
                    "https://example.test/ProcessQuery",
                    headers,
                    b"",
                    end_stream=True,
                    mux=shared_mux,
                    timeout_s=0.15,
                    err_out=err_out_d,
                )
            finally:
                hang_open_conn[0] = False
            assert resp_d.status == 504, (
                f"Expected 504 on overflow dial timeout, got {resp_d.status}"
            )
            assert getattr(resp_d, "_synthetic_error_kind", "") == "get_mux_timeout", (
                f"Expected get_mux_timeout, got {getattr(resp_d, '_synthetic_error_kind', '')!r}"
            )
            assert getattr(resp_d, "_mux", None) is None, (
                f"Expected resp._mux is None on overflow dial timeout, got {getattr(resp_d, '_mux', None)!r}"
            )
            assert err_out_d.get("attempted_mux") is None, (
                f"Expected err_out['attempted_mux'] is None, got {err_out_d}"
            )
            assert (
                _m_ve_gemini_robin_h2_mux._ROBIN_HTTP2_MUXES.get(pool_key) is shared_mux
            ), "Healthy shared_mux must not be evicted on overflow dial timeout"
            assert shared_mux.draining is False and shared_mux.closed is False

            # Sub-case (e): has_stream_capacity() proportional headroom on small remote_max
            # and open_outbound_streams accounting.
            cap_reader = _rr_BlockingReader()
            cap_writer = _rr_FakeWriter()

            class _OutboundCapConn(_rr_StubH2Conn):
                def __init__(self, max_streams: int, outbound: int = 0) -> None:
                    super().__init__(auto_status=200)
                    self.remote_settings = _RemoteSettings(max_streams)
                    self.open_outbound_streams = outbound

            cap_conn = _OutboundCapConn(max_streams=4, outbound=0)
            cap_mux = _RobinHTTP2Mux(
                "example.test",
                cast(asyncio.StreamReader, cap_reader),
                cast(asyncio.StreamWriter, cap_writer),
                cast(h2.connection.H2Connection, cap_conn),
            )
            try:
                # remote_max=4 -> headroom = min(4, 4 // 5) = 0 -> safe_limit = 4.
                cap_conn.open_outbound_streams = 3
                assert cap_mux.has_stream_capacity() is True
                cap_conn.open_outbound_streams = 4
                assert cap_mux.has_stream_capacity() is False

                # remote_max=10 -> headroom = min(4, 10 // 5) = 2 -> safe_limit = 8.
                cap_conn.remote_settings.max_concurrent_streams = 10
                cap_conn.open_outbound_streams = 7
                assert cap_mux.has_stream_capacity() is True
                cap_conn.open_outbound_streams = 8
                assert cap_mux.has_stream_capacity() is False

                # remote_max=100 -> headroom = min(4, 100 // 5) = 4 -> safe_limit = 96.
                cap_conn.remote_settings.max_concurrent_streams = 100
                cap_conn.open_outbound_streams = 95
                assert cap_mux.has_stream_capacity() is True
                cap_conn.open_outbound_streams = 96
                assert cap_mux.has_stream_capacity() is False
            finally:
                cap_mux.close_nowait()
                await asyncio.gather(cap_mux._reader_task, return_exceptions=True)

            # Sub-case (f): Same-tick cancellation/timeout of _acquire_mux reclaims unpooled overflow mux.
            orig_get_mux = _ve_get_global("_robin_get_http2_mux")
            orig_wait_for_f = asyncio.wait_for
            reclaimed_muxes: list[_RobinHTTP2Mux] = []
            shared_conn.remote_settings.max_concurrent_streams = 2

            async def _returning_overflow_get_mux(
                _host: str,
                _hdrs: dict[str, str],
                *,
                avoid_mux: object | None = None,
                timeout_s: float | None = None,
                force_overflow: bool = False,
            ) -> _RobinHTTP2Mux:
                _ = (avoid_mux, timeout_s, force_overflow)
                ov_r = _rr_BlockingReader()
                ov_w = _rr_FakeWriter()
                ov_c = _OverflowConn("ok")
                ov_m = _RobinHTTP2Mux(
                    "example.test",
                    cast(asyncio.StreamReader, ov_r),
                    cast(asyncio.StreamWriter, ov_w),
                    cast(h2.connection.H2Connection, ov_c),
                    pool_key=pool_key,
                )
                reclaimed_muxes.append(ov_m)
                return ov_m

            async def _same_tick_timeout_wait_for(
                aw: Awaitable[object], *args: object, **kwargs: object
            ) -> object:
                _ = (args, kwargs)
                # Let the inner task complete first, then simulate same-tick wait_for TimeoutError.
                await aw
                raise asyncio.TimeoutError("same-tick wait_for timeout")

            _ve_patch_global("_robin_get_http2_mux", _returning_overflow_get_mux)
            _rr_setattr(asyncio, "wait_for", _same_tick_timeout_wait_for)
            try:
                resp_f = await _m_ve_gemini_robin_auth._robin_post_http2_grpc(
                    "https://example.test/ProcessQuery",
                    headers,
                    b"",
                    end_stream=True,
                    mux=shared_mux,
                    timeout_s=1.0,
                )
            finally:
                _rr_setattr(asyncio, "wait_for", orig_wait_for_f)
                _ve_patch_global("_robin_get_http2_mux", orig_get_mux)

            assert resp_f.status == 504
            assert len(reclaimed_muxes) == 1
            await asyncio.gather(
                reclaimed_muxes[0]._reader_task, return_exceptions=True
            )
            assert reclaimed_muxes[0].closed is True, (
                "Same-tick timed-out unpooled overflow mux must be reclaimed and closed"
            )

            # Sub-case (g): Overflow budget exhaustion paths.
            # (g1) TOCTOU TooManyStreamsError with <= 0.05s remaining -> returns
            # mux_capacity_exhausted immediately without launching a doomed overflow dial.
            shared_conn.remote_settings.max_concurrent_streams = 100
            get_mux_calls_g = [0]
            orig_get_mux_g = _ve_get_global("_robin_get_http2_mux")
            orig_open_g = _RobinHTTP2Mux.open_stream

            async def _counting_get_mux_g(
                _host: str,
                _hdrs: dict[str, str],
                *,
                avoid_mux: object | None = None,
                timeout_s: float | None = None,
                force_overflow: bool = False,
            ) -> _RobinHTTP2Mux:
                _ = (avoid_mux, timeout_s, force_overflow)
                get_mux_calls_g[0] += 1
                ov_r = _rr_BlockingReader()
                ov_w = _rr_FakeWriter()
                ov_c = _OverflowConn("ok")
                return _RobinHTTP2Mux(
                    "example.test",
                    cast(asyncio.StreamReader, ov_r),
                    cast(asyncio.StreamWriter, ov_w),
                    cast(h2.connection.H2Connection, ov_c),
                    pool_key=pool_key,
                )

            fake_auth_now = [1000.0]

            def _swap_auth_time(value: object) -> object:
                if is_singlefile_mode():
                    prev = globals()["time"]
                    globals()["time"] = value
                    return prev
                auth_mod = sys.modules["ve.gemini.robin.auth"]
                prev = auth_mod.__dict__["time"]
                auth_mod.__dict__["time"] = value
                return prev

            real_time_fn = time.time

            class _FakeAuthTime:
                def monotonic(self) -> float:
                    return fake_auth_now[0]

                def time(self) -> float:
                    return real_time_fn()

            async def _slow_cap_exhausted_open(
                self: _RobinHTTP2Mux,
                path: str,
                hdrs: dict[str, str],
                payload: bytes,
                *,
                end_stream: bool = True,
                timeout_s: float | None = None,
            ) -> _m_ve_gemini_robin_h2_mux._RobinHTTP2Response:
                _ = (path, hdrs, payload, end_stream, timeout_s)
                # Advance deterministic clock by 0.09s out of 0.12s budget (0.03s <= 0.05s left).
                fake_auth_now[0] += 0.09
                return _m_ve_gemini_robin_h2_mux._robin_synthetic_response(
                    503,
                    "mux capacity exhausted",
                    error_kind="mux_capacity_exhausted",
                    mux=self,
                )

            err_out_g1: dict[str, object] = {}
            _ve_patch_global("_robin_get_http2_mux", _counting_get_mux_g)
            _rr_setattr(_RobinHTTP2Mux, "open_stream", _slow_cap_exhausted_open)
            orig_auth_time = _swap_auth_time(_FakeAuthTime())
            try:
                resp_g1 = await _m_ve_gemini_robin_auth._robin_post_http2_grpc(
                    "https://example.test/ProcessQuery",
                    headers,
                    b"",
                    end_stream=True,
                    mux=shared_mux,
                    timeout_s=0.12,
                    err_out=err_out_g1,
                )
            finally:
                _swap_auth_time(orig_auth_time)
                _rr_setattr(_RobinHTTP2Mux, "open_stream", orig_open_g)
                _ve_patch_global("_robin_get_http2_mux", orig_get_mux_g)

            assert get_mux_calls_g[0] == 0, (
                f"Must not launch overflow dial when <=0.05s remains, got {get_mux_calls_g[0]}"
            )
            assert (
                getattr(resp_g1, "_synthetic_error_kind", "")
                == "mux_capacity_exhausted"
            )
            assert err_out_g1.get("error_kind") == "mux_capacity_exhausted"

            # (g2) Overflow _acquire_mux finishes after deadline -> returns 504 get_mux_timeout
            # without calling open_stream on overflow mux, and closes the unpooled overflow mux.
            overflow_g2_muxes: list[_RobinHTTP2Mux] = []
            overflow_g2_open_calls = [0]

            async def _cap_exhausted_fast_open(
                self: _RobinHTTP2Mux,
                path: str,
                hdrs: dict[str, str],
                payload: bytes,
                *,
                end_stream: bool = True,
                timeout_s: float | None = None,
            ) -> _m_ve_gemini_robin_h2_mux._RobinHTTP2Response:
                _ = (path, hdrs, payload, end_stream, timeout_s)
                if self is not shared_mux:
                    overflow_g2_open_calls[0] += 1
                return _m_ve_gemini_robin_h2_mux._robin_synthetic_response(
                    503,
                    "mux capacity exhausted",
                    error_kind="mux_capacity_exhausted",
                    mux=self,
                )

            async def _deadline_consuming_get_mux(
                _host: str,
                _hdrs: dict[str, str],
                *,
                avoid_mux: object | None = None,
                timeout_s: float | None = None,
                force_overflow: bool = False,
            ) -> _RobinHTTP2Mux:
                _ = (avoid_mux, timeout_s, force_overflow)
                await asyncio.sleep(0.11)
                ov_r = _rr_BlockingReader()
                ov_w = _rr_FakeWriter()
                ov_c = _OverflowConn("ok")
                ov_m = _RobinHTTP2Mux(
                    "example.test",
                    cast(asyncio.StreamReader, ov_r),
                    cast(asyncio.StreamWriter, ov_w),
                    cast(h2.connection.H2Connection, ov_c),
                    pool_key=pool_key,
                )
                overflow_g2_muxes.append(ov_m)
                return ov_m

            orig_wait_for_g2 = asyncio.wait_for

            async def _no_timeout_wait_for_g2(
                aw: Awaitable[object], *args: object, **kwargs: object
            ) -> object:
                _ = (args, kwargs)
                return await aw

            err_out_g2: dict[str, object] = {}
            _ve_patch_global("_robin_get_http2_mux", _deadline_consuming_get_mux)
            _rr_setattr(_RobinHTTP2Mux, "open_stream", _cap_exhausted_fast_open)
            _rr_setattr(asyncio, "wait_for", _no_timeout_wait_for_g2)
            try:
                resp_g2 = await _m_ve_gemini_robin_auth._robin_post_http2_grpc(
                    "https://example.test/ProcessQuery",
                    headers,
                    b"",
                    end_stream=True,
                    mux=shared_mux,
                    timeout_s=0.10,
                    err_out=err_out_g2,
                )
            finally:
                _rr_setattr(asyncio, "wait_for", orig_wait_for_g2)
                _rr_setattr(_RobinHTTP2Mux, "open_stream", orig_open_g)
                _ve_patch_global("_robin_get_http2_mux", orig_get_mux_g)

            assert resp_g2.status == 504
            assert getattr(resp_g2, "_synthetic_error_kind", "") == "get_mux_timeout"
            assert getattr(resp_g2, "_mux", None) is None
            assert err_out_g2.get("attempted_mux") is None
            assert overflow_g2_open_calls[0] == 0, (
                "Must not open_stream on overflow mux after deadline is exhausted"
            )
            assert len(overflow_g2_muxes) == 1
            await asyncio.gather(
                overflow_g2_muxes[0]._reader_task, return_exceptions=True
            )
            assert overflow_g2_muxes[0].closed is True, (
                "Unpooled overflow mux acquired at deadline expiry must be closed"
            )
        finally:
            _rr_setattr(_RobinHTTP2Mux, "__init__", orig_mux_init)
            _rr_setattr(asyncio, "open_connection", orig_open_conn)
            _rr_setattr(h2.connection, "H2Connection", orig_h2_cls)
            shared_mux.close_nowait()
            await asyncio.gather(shared_mux._reader_task, return_exceptions=True)
            _rr_cleanup_global_robin_state()

    _rr_run_async_with_task_guard(
        _run(),
        test_id="test_h2_mux_capacity_overflow_creates_new_mux",
    )


# ---------------------------------------------------------------------------
# BUG_REPRO + PRESERVATION: H2 Mux Per-Key Singleflight, Backoff Fence & Cooldown
# ---------------------------------------------------------------------------
@selftest("gemini.robin", inline=True)
def test_h2_mux_singleflight_coalescing_backoff_fence_and_cooldown_reentry() -> None:
    """Verify H2 mux singleflight coalescing, short-timeout isolation, backoff fence, and cooldown re-entry."""

    async def _run() -> None:
        host = "robin.sf.example.invalid"
        headers = {"Authorization": "Bearer tok_sf_01"}
        key = (host, headers["Authorization"])
        orig_open_conn = asyncio.open_connection
        orig_h2_cls = h2.connection.H2Connection
        orig_mux_init = _RobinHTTP2Mux.__init__
        orig_backoff_base = _m_ve_core_config._ROBIN_MUX_BACKOFF_BASE_SECONDS
        orig_backoff_max = _m_ve_core_config._ROBIN_MUX_BACKOFF_MAX_SECONDS
        orig_backoff_jitter = _m_ve_core_config._ROBIN_MUX_BACKOFF_JITTER_RATIO
        orig_connect_timeout = _m_ve_core_config.GEMINI_CONNECT_TIMEOUT_SECONDS

        dial_calls = [0]
        dial_entered = asyncio.Event()
        dial_release = asyncio.Event()
        dial_writers: list[_rr_FakeWriter] = []

        async def _fake_open_conn(
            h: str, port: int, **kwargs: object
        ) -> tuple[object, object]:
            _ = (h, port, kwargs)
            dial_calls[0] += 1
            dial_entered.set()
            reader = _rr_BlockingReader()
            writer = _rr_FakeWriter()
            dial_writers.append(writer)
            await dial_release.wait()
            return reader, writer

        def _fake_h2_factory() -> object:
            return _rr_StubH2Conn(auto_status=200)

        def _patched_mux_init(
            self: _RobinHTTP2Mux,
            h: str,
            reader: asyncio.StreamReader,
            writer: asyncio.StreamWriter,
            conn: h2.connection.H2Connection,
            pool_key: tuple[str, str] | None = None,
        ) -> None:
            orig_mux_init(self, h, reader, writer, conn, pool_key=pool_key)
            if isinstance(conn, _rr_StubH2Conn):
                conn._mux_ref = self

        _ve_patch_global("_ROBIN_MUX_BACKOFF_BASE_SECONDS", 0.08)
        _ve_patch_global("_ROBIN_MUX_BACKOFF_MAX_SECONDS", 0.16)
        _ve_patch_global("_ROBIN_MUX_BACKOFF_JITTER_RATIO", 0.0)
        _rr_setattr(asyncio, "open_connection", _fake_open_conn)
        _rr_setattr(h2.connection, "H2Connection", _fake_h2_factory)
        _rr_setattr(_RobinHTTP2Mux, "__init__", _patched_mux_init)
        try:
            # Part 1: 4 concurrent callers coalesce into 1 dial; short-timeout waiter
            # does NOT poison the shared dial or trigger false backoff when others succeed.
            t_short = asyncio.create_task(
                _m_ve_gemini_robin_auth._robin_get_http2_mux(
                    host, headers, timeout_s=0.04
                )
            )
            t1 = asyncio.create_task(
                _m_ve_gemini_robin_auth._robin_get_http2_mux(
                    host, headers, timeout_s=1.0
                )
            )
            t2 = asyncio.create_task(
                _m_ve_gemini_robin_auth._robin_get_http2_mux(
                    host, headers, timeout_s=1.0
                )
            )
            t3 = asyncio.create_task(
                _m_ve_gemini_robin_auth._robin_get_http2_mux(
                    host, headers, timeout_s=1.0
                )
            )
            await asyncio.wait_for(dial_entered.wait(), timeout=0.5)
            short_timed_out = False
            try:
                await t_short
            except asyncio.TimeoutError:
                short_timed_out = True
            assert short_timed_out is True
            assert dial_calls[0] == 1, f"expected 1 coalesced dial, got {dial_calls[0]}"

            dial_release.set()
            m1, m2, m3 = await asyncio.wait_for(asyncio.gather(t1, t2, t3), timeout=1.0)
            assert m1 is m2 and m2 is m3
            assert dial_calls[0] == 1
            assert (
                _m_ve_gemini_robin_auth._robin_h2_mux_cooldown_remaining_s(
                    host, headers
                )
                == 0.0
            ), "successful coalesced dial must NOT enter backoff cooldown"
            m1.close_nowait()
            await asyncio.gather(m1._reader_task, return_exceptions=True)

            # Part 2: When ALL waiters time out, waiter_count==0 unbinds inflight and enters backoff.
            dial_entered.clear()
            dial_release.clear()
            _ve_patch_global("GEMINI_CONNECT_TIMEOUT_SECONDS", 0.06)
            all_timeout = False
            try:
                await _m_ve_gemini_robin_auth._robin_get_http2_mux(
                    host, headers, timeout_s=0.04
                )
            except asyncio.TimeoutError:
                all_timeout = True
            finally:
                _ve_patch_global("GEMINI_CONNECT_TIMEOUT_SECONDS", orig_connect_timeout)
            assert all_timeout is True
            await _rr_yield_loop_tick()
            cool_rem = _m_ve_gemini_robin_auth._robin_h2_mux_cooldown_remaining_s(
                host, headers
            )
            assert cool_rem > 0.0, f"expected positive backoff cooldown, got {cool_rem}"

            # Short-budget caller during cooldown raises TimeoutError without dialing or bumping failures.
            dials_before_cool = dial_calls[0]
            loop_coords = _m_ve_gemini_robin_h2_mux._ROBIN_HTTP2_DIAL_COORDS.get(
                asyncio.get_running_loop(), {}
            )
            coord = loop_coords.get(key)
            assert coord is not None
            failures_before_cool = coord.consecutive_failures
            cool_fast_fail = False
            try:
                await _m_ve_gemini_robin_auth._robin_get_http2_mux(
                    host, headers, timeout_s=0.02
                )
            except asyncio.TimeoutError:
                cool_fast_fail = True
            assert cool_fast_fail is True
            assert dial_calls[0] == dials_before_cool
            assert coord.consecutive_failures == failures_before_cool

            # Cooldown re-entry: 3 concurrent sessions share 1 coalesced dial after cooldown expires.
            dial_release.set()
            dials_before_reentry = dial_calls[0]
            rec_m1, rec_m2, rec_m3 = await asyncio.wait_for(
                asyncio.gather(
                    _m_ve_gemini_robin_auth._robin_get_http2_mux(
                        host, headers, timeout_s=0.5
                    ),
                    _m_ve_gemini_robin_auth._robin_get_http2_mux(
                        host, headers, timeout_s=0.5
                    ),
                    _m_ve_gemini_robin_auth._robin_get_http2_mux(
                        host, headers, timeout_s=0.5
                    ),
                ),
                timeout=1.0,
            )
            assert rec_m1 is rec_m2 and rec_m2 is rec_m3 and not rec_m1.closed
            assert dial_calls[0] == dials_before_reentry + 1, (
                f"expected 1 coalesced dial across 3 concurrent sessions on cooldown recovery, got {dial_calls[0] - dials_before_reentry}"
            )
            assert (
                _m_ve_gemini_robin_auth._robin_h2_mux_cooldown_remaining_s(
                    host, headers
                )
                == 0.0
            )
            rec_m1.close_nowait()
            await asyncio.gather(rec_m1._reader_task, return_exceptions=True)

            # Cross-round waiter interleaving: round 1 finishes while w1 hasn't run finally,
            # round 2 starts and is cancelled -> no orphan task2 and no backoff pollution.
            dial_release.clear()
            w1 = asyncio.create_task(
                _m_ve_gemini_robin_auth._robin_get_http2_mux(
                    host, headers, timeout_s=0.5
                )
            )
            await asyncio.sleep(0.01)
            attempt1 = coord.inflight
            assert attempt1 is not None
            dial_release.set()
            r1_mux = await asyncio.wait_for(asyncio.shield(attempt1.task), timeout=0.5)
            # Round 1 task is done while w1 has not yet resumed to run its finally block.
            r1_mux.close_nowait()
            dial_release.clear()
            w2 = asyncio.create_task(
                _m_ve_gemini_robin_auth._robin_get_http2_mux(
                    host, headers, timeout_s=0.5
                )
            )
            await asyncio.sleep(0.01)
            attempt2 = coord.inflight
            assert attempt2 is not None and attempt2 is not attempt1
            w2.cancel()
            await asyncio.gather(w1, w2, return_exceptions=True)
            await asyncio.gather(
                attempt2.task, r1_mux._reader_task, return_exceptions=True
            )
            assert attempt2.task.cancelled() or attempt2.task.done(), (
                "Round 2 dial task must be cancelled with zero orphan leak"
            )
            assert coord.inflight is None
            assert coord.consecutive_failures == 0, (
                f"Cancelled round 2 must not pollute consecutive_failures: {coord.consecutive_failures}"
            )
        finally:
            dial_release.set()
            _ve_patch_global("_ROBIN_MUX_BACKOFF_BASE_SECONDS", orig_backoff_base)
            _ve_patch_global("_ROBIN_MUX_BACKOFF_MAX_SECONDS", orig_backoff_max)
            _ve_patch_global("_ROBIN_MUX_BACKOFF_JITTER_RATIO", orig_backoff_jitter)
            _ve_patch_global("GEMINI_CONNECT_TIMEOUT_SECONDS", orig_connect_timeout)
            _rr_setattr(_RobinHTTP2Mux, "__init__", orig_mux_init)
            _rr_setattr(asyncio, "open_connection", orig_open_conn)
            _rr_setattr(h2.connection, "H2Connection", orig_h2_cls)
            _rr_cleanup_global_robin_state()
            await _rr_yield_loop_tick()

    _rr_run_async_with_task_guard(
        _run(),
        test_id="test_h2_mux_singleflight_coalescing_backoff_fence_and_cooldown_reentry",
    )


# ---------------------------------------------------------------------------
# BUG_REPRO: PQ Unreachable Skips Reconcile & Refresh, Capped Backoff & step_resume_t
# ---------------------------------------------------------------------------
@selftest("gemini.robin", inline=True)
def test_pq_recovery_unreachable_skips_reconcile_cooldown_and_capped_backoff() -> None:
    """Verify PQ recovery skips reconcile/refresh on unreachable errors, caps backoff, and passes step_resume_t."""

    async def _run() -> None:
        orig_reconcile = _ve_get_global("_robin_reconcile_via_list_turns")
        orig_dbg = _ve_get_global("_gemini_debug_log_event")
        orig_max_backoff = _m_ve_core_config._ROBIN_PQ_RECOVERY_BACKOFF_MAX_SECONDS
        orig_max_attempts = _m_ve_core_config.GEMINI_PQ_RECOVERY_MAX_ATTEMPTS
        orig_budget = _m_ve_core_config.GEMINI_PQ_RECOVERY_BUDGET_SECONDS

        # Part 1: Deterministic backoff cap in pq_recovery.py
        _ve_patch_global("_ROBIN_PQ_RECOVERY_BACKOFF_MAX_SECONDS", 12.0)
        fault_net = _m_ve_gemini_robin_pq_recovery._robin_classify_pq_fault(
            RuntimeError("upstream unavailable"), grpc_status=14
        )
        ctx_high = _m_ve_gemini_robin_pq_recovery._RobinPqRunContext(
            is_cancelled=False,
            has_remote_identity=True,
            run_phase="RUNNING_NO_ANSWER",
            has_committed_answer=False,
            has_pending_tools=False,
            ert_session_complete=False,
            is_h2_resumable=True,
            attempt=6,
            elapsed_recovery_s=5.0,
            max_attempts=10,
            budget_s=90.0,
            backoff_base_s=2.0,
        )
        plan_high = _m_ve_gemini_robin_pq_recovery._robin_plan_pq_recovery(
            fault_net, ctx_high
        )
        assert plan_high.action == "RESUME_WITH_BACKOFF", (
            f"unexpected recovery action: {plan_high.action!r}"
        )
        assert plan_high.backoff_s == 12.0, (
            f"expected deterministic cap 12.0s, got {plan_high.backoff_s}"
        )

        # Part 2: Recovery loop skips reconcile & token refresh on get_mux_timeout,
        # passes explicit step_resume_t without mutating actor._pq_resume_timeout_seconds,
        # and succeeds on the 2nd attempt when network recovers.
        reconcile_calls = [0]
        refresh_calls = [0]
        seen_rollover_timeouts: list[float | None] = []
        dbg_events: list[tuple[str, dict[str, object]]] = []
        rollover_attempt = [0]

        async def _fake_reconcile(*_a: object, **_kw: object) -> dict[str, object]:
            reconcile_calls[0] += 1
            return {"ok": True, "turns": []}

        def _capture_dbg(_sid: str, name: str, payload: dict[str, object]) -> None:
            dbg_events.append((name, dict(payload)))

        _ve_patch_global("_robin_reconcile_via_list_turns", _fake_reconcile)
        _ve_patch_global("_gemini_debug_log_event", _capture_dbg)
        _ve_patch_global("GEMINI_PQ_RECOVERY_MAX_ATTEMPTS", 4)
        _ve_patch_global("GEMINI_PQ_RECOVERY_BUDGET_SECONDS", 10.0)
        try:
            actor = _rr_make_actor(
                run_id="run_pq_skip_rec",
                conv_id="c_pq_skip_rec",
                req_id="r_pq_skip_rec",
            )
            actor._pq_resume_timeout_seconds = 15.0

            async def _counting_refresh(*_a: object, **_kw: object) -> str:
                refresh_calls[0] += 1
                return "tok_refreshed"

            _rr_setattr(actor, "_ensure_fresh_access_token", _counting_refresh)

            async def _fake_rollover_pq(*, timeout_s: float | None = None) -> bool:
                seen_rollover_timeouts.append(timeout_s)
                rollover_attempt[0] += 1
                if rollover_attempt[0] == 1:
                    actor._last_pq_rollover_error_kind = "get_mux_timeout"
                    return False
                actor._last_pq_rollover_error_kind = ""
                return True

            _rr_setattr(actor, "_rollover_pq_stream", _fake_rollover_pq)
            actor._pq_recovery_backoff_base_seconds = 0.01

            recovered, _elapsed = await actor._pq_run_recovery_rollover_loop(fault_net)
            assert recovered is True, "recovery loop must succeed once network recovers"
            assert reconcile_calls[0] == 0, (
                f"unreachable get_mux_timeout must skip reconcile, got {reconcile_calls[0]}"
            )
            assert refresh_calls[0] == 0, (
                f"unreachable get_mux_timeout must skip redundant token refresh, got {refresh_calls[0]}"
            )
            assert any(n == "pq_recovery_reconcile_skipped" for n, _ in dbg_events)
            assert len(seen_rollover_timeouts) == 2
            assert all(t is not None and t > 0.0 for t in seen_rollover_timeouts)
            assert actor._pq_resume_timeout_seconds == 15.0, (
                "step_resume_t must NOT mutate actor._pq_resume_timeout_seconds"
            )

            # Host cooldown alignment: PQ recovery loop aligns pre-rollover sleep with host cooldown.
            actor_cool = _rr_make_actor(
                run_id="run_pq_cool_align",
                conv_id="c_pq_cool_align",
                req_id="r_pq_cool_align",
            )
            actor_cool._pq_recovery_backoff_base_seconds = 0.005
            cool_calls = [0]
            roll_elapsed: list[float] = []
            cool_start = time.monotonic()

            def _fake_host_cool() -> float:
                cool_calls[0] += 1
                return 0.06 if cool_calls[0] == 1 else 0.0

            async def _cool_rollover(*, timeout_s: float | None = None) -> bool:
                _ = timeout_s
                roll_elapsed.append(time.monotonic() - cool_start)
                return True

            _rr_setattr(actor_cool, "_robin_host_cooldown_remaining_s", _fake_host_cool)
            _rr_setattr(actor_cool, "_rollover_pq_stream", _cool_rollover)
            rec_cool, _ = await actor_cool._pq_run_recovery_rollover_loop(fault_net)
            assert rec_cool is True
            assert len(roll_elapsed) == 1 and roll_elapsed[0] >= 0.045, (
                f"PQ recovery must align sleep with host cooldown before rollover, elapsed={roll_elapsed}"
            )
        finally:
            _ve_patch_global("_robin_reconcile_via_list_turns", orig_reconcile)
            _ve_patch_global("_gemini_debug_log_event", orig_dbg)
            _ve_patch_global("_ROBIN_PQ_RECOVERY_BACKOFF_MAX_SECONDS", orig_max_backoff)
            _ve_patch_global("GEMINI_PQ_RECOVERY_MAX_ATTEMPTS", orig_max_attempts)
            _ve_patch_global("GEMINI_PQ_RECOVERY_BUDGET_SECONDS", orig_budget)
            _rr_cleanup_global_robin_state()

    _rr_run_async_with_task_guard(
        _run(),
        test_id="test_pq_recovery_unreachable_skips_reconcile_cooldown_and_capped_backoff",
    )


# ---------------------------------------------------------------------------
# BUG_REPRO + PRESERVATION: unplanned_eof Exhaustion -> Sanitized FAILED (No Misclassification)
# ---------------------------------------------------------------------------
@selftest("gemini.robin", inline=True)
def test_pq_unplanned_eof_exhaustion_sanitized_failed_and_real_cancel_preservation() -> (
    None
):
    """Verify unplanned_eof exhaustion emits sanitized FAILED/pq_transport_recovery_exhausted, preserving real cancel."""

    async def _run() -> None:
        # Part 1: Bare "exhausted" must NOT be misclassified as MODEL_QUOTA_EXHAUSTED,
        # while explicit "resource_exhausted" / "quota" still classifies as MODEL_QUOTA_EXHAUSTED.
        fault_transport = _m_ve_gemini_robin_pq_recovery._robin_classify_pq_fault(
            RuntimeError("pq recovery exhausted after 8 attempts")
        )
        assert fault_transport.kind != "QUOTA_OR_DOWNGRADE", (
            f"bare 'exhausted' must NOT classify as QUOTA_OR_DOWNGRADE, got {fault_transport.kind}"
        )
        fault_quota = _m_ve_gemini_robin_pq_recovery._robin_classify_pq_fault(
            RuntimeError("upstream RESOURCE_EXHAUSTED quota limit")
        )
        assert fault_quota.kind == "QUOTA_OR_DOWNGRADE"

        # Part 2: Sanitization helper strips raw network/eof tokens so outer client won't retry 5x.
        raw_msg = "unplanned_eof after ECONNRESET / ETIMEDOUT / reset by peer / eof"
        sanitized = GeminiHTTPClient._sanitize_terminal_sse_error_message(raw_msg)
        low_san = sanitized.lower()
        for banned in ("unplanned_eof", "econnreset", "etimedout", "reset by peer"):
            assert banned not in low_san, (
                f"sanitized message must not contain {banned!r}: {sanitized!r}"
            )

        # Part 3: unplanned_eof exhaustion in actor routes through pq_err (not bare pq_eof)
        # and does NOT overwrite CANCELLED when cancellation_state != NONE.
        actor_a = _rr_make_actor(
            run_id="run_eof_exh_a", conv_id="c_eof_exh_a", req_id="r_eof_exh_a"
        )
        actor_a._pq_recovery_budget_seconds = 0.05
        actor_a._pq_recovery_backoff_base_seconds = 0.01

        async def _always_fail_rollover(*, timeout_s: float | None = None) -> bool:
            _ = timeout_s
            actor_a._last_pq_rollover_error_kind = "get_mux_timeout"
            return False

        _rr_setattr(actor_a, "_rollover_pq_stream", _always_fail_rollover)
        orig_max_att = _m_ve_core_config.GEMINI_PQ_RECOVERY_MAX_ATTEMPTS
        orig_rec_fn = _ve_get_global("_robin_reconcile_via_list_turns")

        async def _noop_rec(*_a: object, **_kw: object) -> dict[str, object]:
            return {"ok": False, "turns": []}

        _ve_patch_global("_robin_reconcile_via_list_turns", _noop_rec)
        _ve_patch_global("GEMINI_PQ_RECOVERY_MAX_ATTEMPTS", 1)
        try:
            keep_a, *_rest_a = await actor_a._pq_handle_unplanned_eof(
                use_rollover_watchdog=True,
                active_recovery_fault=None,
                next_rollover_deadline=time.monotonic() + 60.0,
                no_progress_reconnects=0,
                tool_wait_timeouts=0,
                in_unplanned_reconnect=False,
                progress_at_stream_open=(0, 0),
                live_max_at_stream_open=0,
            )
            assert keep_a is False
            assert actor_a.pq_recovery_exhausted is True
            q_items: list[tuple[str, object]] = []
            while not actor_a.mux_queue.empty():
                q_items.append(actor_a.mux_queue.get_nowait())
            assert any(k == "pq_err" for k, _ in q_items), (
                f"unplanned_eof exhaustion must emit pq_err, got {q_items}"
            )

            # _finalize_robin_upstream_failed maps pq_recovery_exhausted -> FAILED / pq_transport_recovery_exhausted
            client_eof = GeminiHTTPClient([])
            spec_eof = _m_ve_gemini_common_models.GeminiModelSpec(
                public_id="gemini-3-pro",
                upstream_id="gemini-3-pro",
                model_slug="gemini-3-pro",
            )
            att_a = _m_ve_gemini_robin_state._RobinAttemptContext(
                attempt_index=0,
                actor=actor_a,
                decoder=actor_a.decoder,
                run=actor_a.run,
                session_id="sess_eof_exh",
                session_key="sess_eof_exh",
                boot_key="boot_eof_exh",
                full_key="full_eof_exh",
                messages=[{"role": "user", "content": "eof exhaustion"}],
                upstream_failed=True,
                upstream_error_msg="unplanned_eof after reset by peer",
                upstream_fault_kind="TRANSPORT_OR_RPC_TRANSIENT",
                upstream_error_code="pq_transport_recovery_exhausted",
            )
            st_a = client_eof._StreamLoopState(
                spec=spec_eof,
                base_payload={
                    "messages": [{"role": "user", "content": "eof exhaustion"}]
                },
                messages=[{"role": "user", "content": "eof exhaustion"}],
                request=None,
                completion_id="chatcmpl_eof_exh",
                created_ts=1700000000,
                session_key="sess_eof_exh",
                boot_key="boot_eof_exh",
                full_key="full_eof_exh",
                robin_tools=[],
                has_robin_tools=False,
                prompt_context="",
                dsh_sandbox_mode="",
                dsh_approval_policy="",
                active_principal="cred_eof_exh",
                is_auxiliary_req=False,
                is_compaction_req=False,
                mid_turn_compacted=False,
                tail_human_user_texts=[],
                tail_human_attachments=[],
                idle_reminder_interval=60.0,
                pre_identity_timeout=10.0,
                poll_wait_timeout=1.0,
            )
            sse_chunks: list[bytes] = []
            async for chunk_b in client_eof._finalize_robin_upstream_failed(
                st_a, att_a
            ):
                sse_chunks.append(chunk_b)
            assert actor_a.run.outcome_state == "FAILED"
            assert actor_a.run.cancellation_state == "NONE"
            joined_sse = b"".join(sse_chunks).decode("utf-8", errors="replace")
            assert "pq_transport_recovery_exhausted" in joined_sse
            assert "quota_exhausted" not in joined_sse
            assert "unplanned_eof" not in joined_sse.lower()
            assert "reset by peer" not in joined_sse.lower()

            # PRESERVATION: Cancelled run must NOT be overwritten to FAILED by unplanned_eof exhaustion.
            actor_c = _rr_make_actor(
                run_id="run_eof_cancel", conv_id="c_eof_cancel", req_id="r_eof_cancel"
            )
            actor_c.run.cancellation_state = "CANCELLED_BY_REMOTE"
            actor_c.run.outcome_state = "CANCELLED"
            _rr_setattr(actor_c, "_rollover_pq_stream", _always_fail_rollover)
            keep_c, *_rest_c = await actor_c._pq_handle_unplanned_eof(
                use_rollover_watchdog=True,
                active_recovery_fault=None,
                next_rollover_deadline=time.monotonic() + 60.0,
                no_progress_reconnects=0,
                tool_wait_timeouts=0,
                in_unplanned_reconnect=False,
                progress_at_stream_open=(0, 0),
                live_max_at_stream_open=0,
            )
            assert keep_c is False
            assert actor_c.run.outcome_state == "CANCELLED"
            assert actor_c.run.cancellation_state == "CANCELLED_BY_REMOTE"
        finally:
            _ve_patch_global("_robin_reconcile_via_list_turns", orig_rec_fn)
            _ve_patch_global("GEMINI_PQ_RECOVERY_MAX_ATTEMPTS", orig_max_att)
            _rr_cleanup_global_robin_state()

    _rr_run_async_with_task_guard(
        _run(),
        test_id="test_pq_unplanned_eof_exhaustion_sanitized_failed_and_real_cancel_preservation",
    )


# ---------------------------------------------------------------------------
# BUG_REPRO: ERT 4-Entry Singleflight, Generation Rollover & Removal of >=5 Kill-Switch
# ---------------------------------------------------------------------------
@selftest("gemini.robin", inline=True)
def test_ert_singleflight_off_lock_generation_rollover_and_no_killswitch() -> None:
    """Verify ERT singleflight coalescing, generation rollover decoder reset, and removal of >=5 kill-switch."""

    async def _run() -> None:
        orig_open_ert = _ve_get_global("_robin_open_execute_remote_tools_stream")
        orig_backoff_base = _m_ve_core_config._ROBIN_ERT_CONNECT_BACKOFF_BASE_SECONDS
        orig_backoff_max = _m_ve_core_config._ROBIN_ERT_CONNECT_BACKOFF_MAX_SECONDS
        orig_backoff_jitter = _m_ve_core_config._ROBIN_ERT_CONNECT_BACKOFF_JITTER_RATIO

        open_calls = [0]
        open_entered = asyncio.Event()
        open_release = asyncio.Event()

        class _SimpleErtIter:
            def __init__(self) -> None:
                self.gate = asyncio.Event()

            def __aiter__(self) -> _SimpleErtIter:
                return self

            async def __anext__(self) -> bytes:
                await self.gate.wait()
                raise StopAsyncIteration

        async def _slow_open_ert(*_a: object, **_kw: object) -> tuple[object, object]:
            open_calls[0] += 1
            open_entered.set()
            await open_release.wait()
            return _rr_StubResp(status=200), _SimpleErtIter()

        _ve_patch_global("_robin_open_execute_remote_tools_stream", _slow_open_ert)
        _ve_patch_global("_ROBIN_ERT_CONNECT_BACKOFF_BASE_SECONDS", 0.005)
        _ve_patch_global("_ROBIN_ERT_CONNECT_BACKOFF_MAX_SECONDS", 0.01)
        _ve_patch_global("_ROBIN_ERT_CONNECT_BACKOFF_JITTER_RATIO", 0.0)
        try:
            # Part 1: Concurrent ERT connect callers coalesce into 1 stream open
            # and bump _ert_stream_gen atomically.
            actor = _rr_make_actor(
                run_id="run_ert_sf", conv_id="c_ert_sf", req_id="r_ert_sf"
            )
            t1 = asyncio.create_task(actor._ensure_ert_stream_connected(timeout_s=1.0))
            await asyncio.wait_for(open_entered.wait(), timeout=0.5)
            t2 = asyncio.create_task(actor._ensure_ert_stream_connected(timeout_s=1.0))
            await _rr_yield_loop_tick()
            assert open_calls[0] == 1, (
                f"ERT singleflight must coalesce concurrent opens, got {open_calls[0]}"
            )
            open_release.set()
            (r1, i1, _e1), (r2, i2, _e2) = await asyncio.wait_for(
                asyncio.gather(t1, t2), timeout=1.0
            )
            assert r1 is not None and r1 is r2 and i1 is i2
            gen_after_first = actor._ert_stream_gen
            assert gen_after_first >= 1

            # Part 2: Generation rollover skips tearing down the newer stream
            # AND calls decoder.on_ert_stream_rollover() to clear stale partial buffer.
            actor.decoder._ert_buf.extend(b"\x00\x00\x00\x00\x04half")
            r3, i3, _e3 = await actor._ensure_ert_stream_connected(
                timeout_s=1.0, force_reconnect=True
            )
            assert r3 is not None and r3 is not r1
            assert actor._ert_stream_gen > gen_after_first
            # Old iterator exits after generation moved on -> must keep new r3/i3 and clear _ert_buf.
            next_it, should_stop = await actor._ert_handle_disconnect_or_rollover(
                i1, False
            )
            assert next_it is i3 and should_stop is False
            assert actor.ert_response is r3 and actor.ert_iterator is i3
            assert len(actor.decoder._ert_buf) == 0, (
                "generation rollover must invoke decoder.on_ert_stream_rollover() to clear _ert_buf"
            )
            actor._ert_closing = True
            await actor.aclose_ert_resources()

            # Part 3: Removal of >=5 permanent kill-switch: 5 consecutive open failures
            # followed by 6th success still recovers ERT stream.
            fail_count = [0]
            recovered_ev = asyncio.Event()
            success_iter = _SimpleErtIter()
            success_resp = _rr_StubResp(status=200)

            async def _fail_5_then_ok(
                *_a: object, **_kw: object
            ) -> tuple[object | None, object | None]:
                fail_count[0] += 1
                if fail_count[0] <= 5:
                    return None, None
                recovered_ev.set()
                return success_resp, success_iter

            _ve_patch_global("_robin_open_execute_remote_tools_stream", _fail_5_then_ok)
            actor2 = _rr_make_actor(
                run_id="run_ert_nokill", conv_id="c_ert_nokill", req_id="r_ert_nokill"
            )
            actor2._pq_resume_timeout_seconds = 0.2
            drv_task = asyncio.create_task(actor2._ert_driver_loop(initial_iter=None))
            try:
                await asyncio.wait_for(recovered_ev.wait(), timeout=2.0)
                await _rr_yield_loop_tick()
                assert fail_count[0] >= 6, (
                    f"expected >=6 connect attempts without >=5 kill-switch, got {fail_count[0]}"
                )
                assert actor2.ert_response is success_resp
            finally:
                actor2._ert_closing = True
                success_iter.gate.set()
                drv_task.cancel()
                await asyncio.gather(drv_task, return_exceptions=True)
                await actor2.aclose_ert_resources()

            # Part 4: Cancel while waiting on _ert_open_lock after open_coro returns must release ert_resp (0 leak).
            lock_resp = _rr_StubResp(status=200)
            lock_iter = _SimpleErtIter()
            lock_open_returned = asyncio.Event()

            async def _instant_open_ert(
                *_a: object, **_kw: object
            ) -> tuple[object, object]:
                lock_open_returned.set()
                return lock_resp, lock_iter

            _ve_patch_global(
                "_robin_open_execute_remote_tools_stream", _instant_open_ert
            )
            actor3 = _rr_make_actor(
                run_id="run_ert_lock_cancel",
                conv_id="c_ert_lock_cancel",
                req_id="r_ert_lock_cancel",
            )
            open_lock_3 = actor3._get_ert_open_lock()
            t_lock_cancel = asyncio.create_task(
                actor3._ensure_ert_stream_connected(timeout_s=1.0)
            )
            await asyncio.wait_for(lock_open_returned.wait(), timeout=0.5)
            # Hold _ert_open_lock while open_coro returns, then cancel caller.
            await open_lock_3.acquire()
            try:
                t_lock_cancel.cancel()
                cancelled_lock = False
                try:
                    await t_lock_cancel
                except asyncio.CancelledError:
                    cancelled_lock = True
                assert cancelled_lock is True
            finally:
                open_lock_3.release()
            await _rr_yield_loop_tick()
            await _rr_yield_loop_tick()
            if actor3._LIVE_ERT_CLEANUP_TASKS:
                await asyncio.gather(
                    *list(actor3._LIVE_ERT_CLEANUP_TASKS), return_exceptions=True
                )
            assert actor3.ert_response is lock_resp or lock_resp.released is True, (
                "uncommitted ert_resp cancelled during _ert_open_lock wait must be released"
            )
            actor3._ert_closing = True
            await actor3.aclose_ert_resources()

            # Part 5: Incompatible waiter is NOT killed when original inflight task is cancelled.
            incompat_enter = asyncio.Event()
            incompat_gate = asyncio.Event()
            incompat_calls = [0]
            incompat_resp_b = _rr_StubResp(status=200)
            incompat_iter_b = _SimpleErtIter()

            async def _incompat_open(
                *_a: object, **_kw: object
            ) -> tuple[object, object]:
                incompat_calls[0] += 1
                if incompat_calls[0] == 1:
                    incompat_enter.set()
                    await incompat_gate.wait()
                    return _rr_StubResp(status=200), _SimpleErtIter()
                return incompat_resp_b, incompat_iter_b

            _ve_patch_global("_robin_open_execute_remote_tools_stream", _incompat_open)
            actor4 = _rr_make_actor(
                run_id="run_ert_incompat_cancel",
                conv_id="c_ert_incompat_cancel",
                req_id="r_ert_incompat_cancel",
            )
            sentinel_mux = object()
            t_orig = asyncio.create_task(
                actor4._ensure_ert_stream_connected(timeout_s=1.0)
            )
            await asyncio.wait_for(incompat_enter.wait(), timeout=0.5)
            t_incompat = asyncio.create_task(
                actor4._ensure_ert_stream_connected(
                    timeout_s=1.0, force_reconnect=True, avoid_mux=sentinel_mux
                )
            )
            await _rr_yield_loop_tick()
            t_orig.cancel()
            await asyncio.gather(t_orig, return_exceptions=True)
            res_b_resp, res_b_iter, _res_b_err = await asyncio.wait_for(
                t_incompat, timeout=1.0
            )
            assert res_b_resp is incompat_resp_b and res_b_iter is incompat_iter_b, (
                "incompatible waiter must survive cancellation of original inflight and open its own ERT stream"
            )
            actor4._ert_closing = True
            await actor4.aclose_ert_resources()
        finally:
            open_release.set()
            _ve_patch_global("_robin_open_execute_remote_tools_stream", orig_open_ert)
            _ve_patch_global(
                "_ROBIN_ERT_CONNECT_BACKOFF_BASE_SECONDS", orig_backoff_base
            )
            _ve_patch_global("_ROBIN_ERT_CONNECT_BACKOFF_MAX_SECONDS", orig_backoff_max)
            _ve_patch_global(
                "_ROBIN_ERT_CONNECT_BACKOFF_JITTER_RATIO", orig_backoff_jitter
            )
            _rr_cleanup_global_robin_state()
            await _rr_yield_loop_tick()

    _rr_run_async_with_task_guard(
        _run(),
        test_id="test_ert_singleflight_off_lock_generation_rollover_and_no_killswitch",
    )


# ---------------------------------------------------------------------------
# BUG_REPRO + PRESERVATION: WAITING_TOOLS 0.0 Unlimited Default, Cooldown Skip & SSOT Dynamic Patch
# ---------------------------------------------------------------------------
@selftest("gemini.robin", inline=True)
def test_waiting_tools_unlimited_default_cooldown_skip_and_ssot_dynamic_patch() -> None:
    """Verify WAITING_TOOLS 0.0 default never wall-clock kills, cooldown skips probe/presence, and SSOT patches work."""

    async def _run() -> None:
        orig_wt_total = _m_ve_core_config.GEMINI_PQ_WAITING_TOOLS_TOTAL_SECONDS
        orig_probe_int = _m_ve_core_config.GEMINI_PQ_WAITING_TOOLS_PROBE_SECONDS
        orig_reconcile = _ve_get_global("_robin_reconcile_via_list_turns")
        orig_cool_fn = _ve_get_global("_robin_h2_mux_cooldown_remaining_s")
        orig_ping_reprobe = _m_ve_core_config._ROBIN_ERT_PING_REPROBE_INTERVAL_SECONDS

        try:
            # Part 1: Default GEMINI_PQ_WAITING_TOOLS_TOTAL_SECONDS == 0.0 means unlimited.
            assert _m_ve_core_config.GEMINI_PQ_WAITING_TOOLS_TOTAL_SECONDS == 0.0
            actor = _rr_make_actor(
                run_id="run_wt_unlim", conv_id="c_wt_unlim", req_id="r_wt_unlim"
            )
            assert actor._effective_waiting_tools_total_budget() == 0.0

            # Positive override clamps cleanly and takes effect dynamically via _ve_patch_global.
            _ve_patch_global("GEMINI_PQ_WAITING_TOOLS_TOTAL_SECONDS", 0.05)
            assert actor._effective_waiting_tools_total_budget() == 0.05
            _ve_patch_global("GEMINI_PQ_WAITING_TOOLS_TOTAL_SECONDS", 0.0)
            assert actor._effective_waiting_tools_total_budget() == 0.0

            # Part 2: During WAITING_TOOLS with cooldown active, periodic probe skips
            # token refresh & reconcile completely, and never kills when budget is 0.0.
            _ve_patch_global("GEMINI_PQ_WAITING_TOOLS_PROBE_SECONDS", 0.01)
            reconcile_calls = [0]
            refresh_calls = [0]

            async def _counting_reconcile(
                *_a: object, **_kw: object
            ) -> dict[str, object]:
                reconcile_calls[0] += 1
                return {"ok": True, "turns": []}

            async def _counting_refresh(*_a: object, **_kw: object) -> str:
                refresh_calls[0] += 1
                return "tok_refreshed"

            _ve_patch_global("_robin_reconcile_via_list_turns", _counting_reconcile)
            _ve_patch_global("_robin_h2_mux_cooldown_remaining_s", lambda _h, _hdr: 5.0)
            _rr_setattr(actor, "_ensure_fresh_access_token", _counting_refresh)
            actor.run.execution_state = "WAITING_TOOLS"
            actor.tools_resumed_event = asyncio.Event()

            async def _resume_after_probes() -> None:
                await asyncio.sleep(0.05)
                assert actor.tools_resumed_event is not None
                actor.run.execution_state = "RUNNING"
                actor.tools_resumed_event.set()

            resumer = asyncio.create_task(_resume_after_probes())
            try:
                wt_timeouts = await actor._pq_wait_for_tools_or_probe(0)
            finally:
                await resumer

            assert wt_timeouts == 0, (
                f"WAITING_TOOLS with 0.0 budget must wait until resumed without timeout, got {wt_timeouts}"
            )
            notices: list[tuple[str, object]] = []
            while not actor.mux_queue.empty():
                notices.append(actor.mux_queue.get_nowait())
            assert any(k == "pq_progress_notice" for k, _ in notices), (
                f"expected at least one WAITING_TOOLS probe slice to fire, got {notices}"
            )
            assert reconcile_calls[0] == 0, (
                f"cooldown active must skip WAITING_TOOLS reconcile, got {reconcile_calls[0]}"
            )
            assert refresh_calls[0] == 0, (
                f"cooldown active must skip WAITING_TOOLS token refresh, got {refresh_calls[0]}"
            )

            # Part 3: SSOT dynamic patch check in modular & singlefile mode for migrated constants.
            _ve_patch_global("_ROBIN_ERT_PING_REPROBE_INTERVAL_SECONDS", 2.5)
            assert _m_ve_core_config._ROBIN_ERT_PING_REPROBE_INTERVAL_SECONDS == 2.5
            assert _ve_get_global("_ROBIN_ERT_PING_REPROBE_INTERVAL_SECONDS") == 2.5

            # Part 4: Explicit positive WAITING_TOOLS budget exhaustion persists FAILED and
            # _finalize_robin_incomplete_turn must NOT overwrite FAILED to CANCELLED/remote_empty.
            _ve_patch_global("GEMINI_PQ_WAITING_TOOLS_TOTAL_SECONDS", 0.03)
            _ve_patch_global("GEMINI_PQ_WAITING_TOOLS_PROBE_SECONDS", 0.01)
            actor_fin = _rr_make_actor(
                run_id="run_wt_fin", conv_id="c_wt_fin", req_id="r_wt_fin"
            )
            actor_fin.run.execution_state = "WAITING_TOOLS"
            actor_fin.run.attachment_state = "TOOL_HANDOFF"
            actor_fin.tools_resumed_event = asyncio.Event()
            wt_fin = await actor_fin._pq_wait_for_tools_or_probe(0)
            assert wt_fin > 0, (
                f"expected WAITING_TOOLS budget exhaustion timeout > 0, got {wt_fin}"
            )
            assert actor_fin.run.outcome_state == "FAILED", (
                f"expected driver to persist outcome_state='FAILED', got {actor_fin.run.outcome_state!r}"
            )
            client_wt = GeminiHTTPClient([])
            spec_wt = _m_ve_gemini_common_models.GeminiModelSpec(
                public_id="gemini-3-pro",
                upstream_id="gemini-3-pro",
                model_slug="gemini-3-pro",
            )
            att_wt = _m_ve_gemini_robin_state._RobinAttemptContext(
                attempt_index=0,
                actor=actor_fin,
                decoder=actor_fin.decoder,
                run=actor_fin.run,
                session_id="sess_wt_fin",
                session_key="sess_wt_fin",
                boot_key="boot_wt_fin",
                full_key="full_wt_fin",
                messages=[{"role": "user", "content": "waiting tools timeout"}],
            )
            st_wt = client_wt._StreamLoopState(
                spec=spec_wt,
                base_payload={
                    "messages": [{"role": "user", "content": "waiting tools timeout"}]
                },
                messages=[{"role": "user", "content": "waiting tools timeout"}],
                request=None,
                completion_id="chatcmpl_wt_fin",
                created_ts=1700000001,
                session_key="sess_wt_fin",
                boot_key="boot_wt_fin",
                full_key="full_wt_fin",
                robin_tools=[],
                has_robin_tools=False,
                prompt_context="",
                dsh_sandbox_mode="",
                dsh_approval_policy="",
                active_principal="cred_wt_fin",
                is_auxiliary_req=False,
                is_compaction_req=False,
                mid_turn_compacted=False,
                tail_human_user_texts=[],
                tail_human_attachments=[],
                idle_reminder_interval=60.0,
                pre_identity_timeout=10.0,
                poll_wait_timeout=1.0,
            )
            wt_sse_chunks: list[bytes] = []
            async for chunk_b in client_wt._finalize_robin_incomplete_turn(
                st_wt, att_wt
            ):
                wt_sse_chunks.append(chunk_b)
            assert actor_fin.run.outcome_state == "FAILED", (
                f"_finalize_robin_incomplete_turn must preserve FAILED, got {actor_fin.run.outcome_state!r}"
            )
            joined_wt_sse = b"".join(wt_sse_chunks).decode("utf-8", errors="replace")
            assert "remote_empty" not in joined_wt_sse, (
                f"FAILED waiting-tools exhaustion must NOT emit remote_empty: {joined_wt_sse!r}"
            )
            assert "remote_incomplete" in joined_wt_sse, (
                f"expected remote_incomplete error code in SSE payload: {joined_wt_sse!r}"
            )
        finally:
            _ve_patch_global("GEMINI_PQ_WAITING_TOOLS_TOTAL_SECONDS", orig_wt_total)
            _ve_patch_global("GEMINI_PQ_WAITING_TOOLS_PROBE_SECONDS", orig_probe_int)
            _ve_patch_global("_robin_reconcile_via_list_turns", orig_reconcile)
            _ve_patch_global("_robin_h2_mux_cooldown_remaining_s", orig_cool_fn)
            _ve_patch_global(
                "_ROBIN_ERT_PING_REPROBE_INTERVAL_SECONDS", orig_ping_reprobe
            )
            _rr_cleanup_global_robin_state()

    _rr_run_async_with_task_guard(
        _run(),
        test_id="test_waiting_tools_unlimited_default_cooldown_skip_and_ssot_dynamic_patch",
    )


def _rr_make_pq_announce_frame(call_ids: list[str]) -> bytes:
    """Build a ProcessQueryResponse frame announcing ERT client tool calls."""
    pb_b = _m_ve_gemini_common_protobuf._pb_bytes_field
    pb_v = _m_ve_gemini_common_protobuf._pb_varint_field
    s_inner = b""
    for cid in call_ids:
        ns_msg = pb_b(1, b"client") + pb_b(2, b"execute_mcp")
        t_item = (
            pb_b(1, b"Running tool")
            + pb_v(4, 1)
            + pb_b(8, pb_b(1, ns_msg))
            + pb_b(10, cid.encode("utf-8"))
        )
        s_inner += pb_b(1, t_item)
    live_entry = pb_b(13, s_inner)
    ids_msg = pb_b(1, b"c_p1_roll") + pb_b(2, b"r_p1_roll")
    cgr = pb_b(2, ids_msg) + pb_b(6, live_entry)
    return pb_b(1003, pb_b(1, cgr))


def _rr_make_ert_tool_frame(call_id: str, cmd: str) -> bytes:
    """Build a gRPC-framed ExecuteRemoteToolsResponse carrying one execute_mcp tool call."""
    pb_b = _m_ve_gemini_common_protobuf._pb_bytes_field
    args_struct = _m_ve_gemini_common_protobuf._pb_encode_struct(
        {
            "ServerName": "veh",
            "ToolName": "bash",
            "Arguments": {"command": cmd},
        }
    )
    fc = (
        pb_b(1, b"client:execute_mcp")
        + pb_b(2, call_id.encode("utf-8"))
        + pb_b(3, args_struct)
    )
    resp_msg = pb_b(2, pb_b(1, fc))
    return _m_ve_gemini_common_protobuf._robin_pack_grpc_frames([resp_msg])


def _rr_make_ert_connect_ack_frame() -> bytes:
    """Build a gRPC-framed ExecuteRemoteToolsResponse connect_ack."""
    pb_b = _m_ve_gemini_common_protobuf._pb_bytes_field
    pb_v = _m_ve_gemini_common_protobuf._pb_varint_field
    ack = pb_b(1, pb_v(1, 1) + pb_b(2, b"ert_sess_p1"))
    return _m_ve_gemini_common_protobuf._robin_pack_grpc_frames([ack])


class _RrQueuedErtResp(_m_ve_gemini_robin_h2_mux._RobinHTTP2Response):
    """In-memory `_RobinHTTP2Response` subclass activating `use_ert_watchdog` for planned rollover tests."""

    def __init__(self, name: str) -> None:
        self.name = name
        self.queue: asyncio.Queue[bytes | None] = asyncio.Queue()
        self.closed = False
        self.keep_open = True
        self.released = False
        self.sent_frames: list[bytes] = []
        self._write_guard: object = None
        self._last_data_mono = time.monotonic()

    @property
    def last_data_monotonic(self) -> float:
        return self._last_data_mono

    @property
    def is_closed_or_ended(self) -> bool:
        return self.closed

    def set_write_guard(self, guard: object) -> None:
        self._write_guard = guard

    def preserve_for_handover(self, enable: bool = True) -> None:
        _ = enable

    async def send_grpc_frames(
        self, frames: list[bytes], *, end_stream: bool = False
    ) -> None:
        _ = end_stream
        if callable(self._write_guard) and not bool(self._write_guard()):
            raise RuntimeError("write guard closed")
        self.sent_frames.extend(frames)

    def push(self, chunk: bytes | None) -> None:
        self.queue.put_nowait(chunk)

    def release(self) -> None:
        self.closed = True
        self.released = True
        self.queue.put_nowait(None)

    async def arelease(self, *, reset: bool = True) -> None:
        _ = reset
        self.release()

    def iter_chunks(self) -> object:
        resp = self

        async def _gen():
            while True:
                item = await resp.queue.get()
                if item is None:
                    break
                yield item

        return _gen()


@selftest("gemini.robin", inline=True)
def test_ert_planned_rollover_collision_zero_tool_loss_four_state_ledger() -> None:
    """P1 BUG_REPRO: Make-Before-Break planned rollover delivers 2 concurrent tools with 0 loss and full 4-state JSONL ledger."""

    async def _run() -> None:
        orig_rollover_s = _ve_get_global("GEMINI_ERT_ROLLOVER_SECONDS")
        orig_poll_s = _ve_get_global("_ERT_POLL_TIMEOUT_SECONDS")
        orig_fast_rel = _ve_get_global("_ROBIN_MUX_FAST_RELEASE_TIMEOUT_SECONDS")
        orig_open_ert = _ve_get_global("_robin_open_execute_remote_tools_stream")
        orig_dbg_env = os.environ.get("VE_GEMINI_LOG_DEBUG")

        with tempfile.TemporaryDirectory() as tmp_dbg:
            os.environ["VE_GEMINI_LOG_DEBUG"] = "1"
            orig_dbg_path = _ve_get_global("_GEMINI_DEBUG_DIR_PATH")
            _ve_patch_global("_GEMINI_DEBUG_DIR_PATH", Path(tmp_dbg))
            _ve_patch_global("GEMINI_ERT_ROLLOVER_SECONDS", 0.05)
            _ve_patch_global("_ERT_POLL_TIMEOUT_SECONDS", 0.06)
            _ve_patch_global("_ROBIN_MUX_FAST_RELEASE_TIMEOUT_SECONDS", 0.02)

            old_resp = _RrQueuedErtResp("gen1")
            new_resp = _RrQueuedErtResp("gen2")
            open_entered = asyncio.Event()
            allow_open_finish = asyncio.Event()
            open_calls = 0

            async def _fake_open_ert(
                _sess: object,
                _tok: str,
                _conv_id: str,
                *,
                server_token: str = "",
                mux: object = None,
                timeout_s: float | None = None,
                avoid_mux: object = None,
                err_out: dict[str, object] | None = None,
            ) -> tuple[object, object]:
                nonlocal open_calls
                _ = (server_token, mux, timeout_s, avoid_mux, err_out)
                open_calls += 1
                open_entered.set()
                await allow_open_finish.wait()
                # Server sends only connect_ack on new stream (never replays tools from old gen)
                new_resp.push(_rr_make_ert_connect_ack_frame())
                return new_resp, new_resp.iter_chunks()

            _ve_patch_global("_robin_open_execute_remote_tools_stream", _fake_open_ert)
            actor: _RobinRunActor | None = None
            try:
                dsh_tools = [
                    {
                        "type": "function",
                        "function": {
                            "name": "bash",
                            "description": "Run shell",
                            "parameters": {"type": "object", "properties": {}},
                        },
                    }
                ]
                run = _m_ve_gemini_robin_projectors._RobinRunState(
                    run_id="run_p1_coll",
                    session_key="sk_p1_coll",
                    client_session_id="sess_p1_coll",
                    principal_id="p_p1_coll",
                    dsh_tools=dsh_tools,
                )
                dec = _m_ve_gemini_robin_stream_decoder._RobinStreamDecoder(
                    "cmpl_p1", 1700000000, "gemini:app/gemini-4-neon", run=run
                )
                old_iter = old_resp.iter_chunks()
                actor = _RobinRunActor(
                    session_id="sess_p1_coll",
                    session_key="sk_p1_coll",
                    boot_key="bk_p1_coll",
                    full_key="fk_p1_coll",
                    http_session=cast(aiohttp.ClientSession, _rr_FakeHttpSession()),
                    response=old_resp,
                    iterator=None,
                    decoder=dec,
                    run=run,
                    conversation_id="c_p1_roll",
                    ert_response=old_resp,
                    ert_iterator=old_iter,
                    has_robin_tools=True,
                )
                assert actor._ert_stream_gen == 1
                assert dec.ert_stream_gen == 1
                actor.ert_opened_monotonic = time.monotonic() - 1.0
                driver_task = asyncio.create_task(actor._ert_driver_loop(old_iter))
                actor.ert_pump_task = driver_task

                # Wait until planned rollover opens new stream concurrently while old stream stays live
                await asyncio.wait_for(open_entered.wait(), timeout=2.0)
                assert not old_resp.released, (
                    "old ERT stream must stay open during Make-Before-Break"
                )

                # Collision: PQ announces 2 concurrent tools while new stream is opening,
                # and server delivers both ERT tool frames on the old stream.
                dec.feed_pq_frame(_rr_make_pq_announce_frame(["w_coll_1", "w_coll_2"]))
                old_resp.push(_rr_make_ert_tool_frame("w_coll_1", "echo 1"))
                old_resp.push(_rr_make_ert_tool_frame("w_coll_2", "echo 2"))

                # Wait for both tools to arrive via mux_queue while old stream is still alive
                collected_tcs: list[dict[str, object]] = []
                deadline = time.monotonic() + 2.0
                while len(collected_tcs) < 2 and time.monotonic() < deadline:
                    ev_kind, ev_val = await asyncio.wait_for(
                        actor.mux_queue.get(), timeout=1.0
                    )
                    if ev_kind == "ert_chunks" and isinstance(ev_val, list):
                        for ch in ev_val:
                            if isinstance(ch, dict):
                                choices = ch.get("choices")
                                if isinstance(choices, list) and choices:
                                    delta = choices[0].get("delta")
                                    if isinstance(delta, dict) and delta.get(
                                        "tool_calls"
                                    ):
                                        collected_tcs.extend(delta["tool_calls"])
                assert len(collected_tcs) == 2, (
                    f"expected 2 tools, got {len(collected_tcs)}"
                )

                # Exercise real client.py `delivered_to_dsh` marker path
                client_inst = GeminiHTTPClient([], backend="robin")
                spec_p1 = _m_ve_gemini_common_models.GeminiModelSpec.from_public_id(
                    "gemini:app/gemini-4-neon"
                )
                loop_st = client_inst._StreamLoopState(
                    spec=spec_p1,
                    base_payload={"messages": []},
                    messages=[],
                    request=None,
                    completion_id="cmpl_p1",
                    created_ts=1700000000,
                    session_key="sk_p1_coll",
                    boot_key="bk_p1_coll",
                    full_key="fk_p1_coll",
                    robin_tools=dsh_tools,
                    has_robin_tools=True,
                    prompt_context="",
                    dsh_sandbox_mode="",
                    dsh_approval_policy="",
                    active_principal="p_p1_coll",
                    is_auxiliary_req=False,
                    is_compaction_req=False,
                    mid_turn_compacted=False,
                    tail_human_user_texts=[],
                    tail_human_attachments=[],
                    idle_reminder_interval=60.0,
                    pre_identity_timeout=10.0,
                    poll_wait_timeout=1.0,
                )
                attempt_ctx = _m_ve_gemini_robin_client._RobinAttemptContext(
                    attempt_index=1,
                    session_id="sess_p1_coll",
                    actor=actor,
                    decoder=dec,
                    run=run,
                    session_key="sk_p1_coll",
                    boot_key="bk_p1_coll",
                    full_key="fk_p1_coll",
                    messages=[],
                )
                client_inst._record_delivered(
                    loop_st,
                    attempt_ctx,
                    {"choices": [{"delta": {"tool_calls": collected_tcs}}]},
                )

                # Submit both tool results outbound via `_finalize_ert_tool_submit`
                tc_ids = [str(tc["id"]) for tc in collected_tcs]
                rec = actor._robin_reconcile_dsh_tool_outputs(
                    [
                        {
                            "role": "assistant",
                            "content": "",
                            "tool_calls": [{"id": tid} for tid in tc_ids],
                        },
                        {
                            "role": "tool",
                            "tool_call_id": tc_ids[0],
                            "name": "bash",
                            "content": "out 1",
                        },
                        {
                            "role": "tool",
                            "tool_call_id": tc_ids[1],
                            "name": "bash",
                            "content": "out 2",
                        },
                    ]
                )
                assert await actor._finalize_ert_tool_submit(rec) == "ok"

                # Now allow the concurrent planned rollover to finish and commit gen2
                allow_open_finish.set()
                for _ in range(200):
                    if actor._ert_stream_gen >= 2:
                        break
                    await asyncio.sleep(0.01)
                assert actor._ert_stream_gen == 2
                assert dec.ert_stream_gen == 2
                assert old_resp.released is True
                assert open_calls == 1

                await actor.aclose_ert_resources()
                assert not actor._ert_frame_wire_call_ids

                # Verify 4-state JSONL ledger + rollover/stream timeline events
                def _load_dbg_events(d: str) -> list[dict[str, object]]:
                    out_ev: list[dict[str, object]] = []
                    for jf in Path(d).glob("*.jsonl"):
                        for ln in jf.read_text(encoding="utf-8").splitlines():
                            if ln.strip():
                                out_ev.append(json.loads(ln))
                    return out_ev

                events = _load_dbg_events(tmp_dbg)
                assert events
                tc_data_rows: list[dict[str, object]] = [
                    d_obj
                    for e in events
                    if e.get("event") == "tool_call_event"
                    and isinstance((d_obj := e.get("data")), dict)
                ]
                tc_phases = [str(m.get("phase") or "") for m in tc_data_rows]
                assert "pq_announced" in tc_phases
                assert "ert_delivered" in tc_phases
                assert "delivered_to_dsh" in tc_phases
                assert "ert_outbound_done" in tc_phases

                phases_by_wcid: dict[str, set[str]] = {}
                for row_m in tc_data_rows:
                    ph_m = str(row_m.get("phase") or "")
                    w_single = str(row_m.get("wire_call_id") or "")
                    if w_single and ph_m:
                        phases_by_wcid.setdefault(w_single, set()).add(ph_m)
                    w_list = row_m.get("wire_call_ids")
                    if isinstance(w_list, list) and ph_m:
                        for item_w in w_list:
                            s_w = str(item_w or "")
                            if s_w:
                                phases_by_wcid.setdefault(s_w, set()).add(ph_m)
                for expected_wcid in ("w_coll_1", "w_coll_2"):
                    got_phs = phases_by_wcid.get(expected_wcid, set())
                    for req_ph in (
                        "pq_announced",
                        "ert_delivered",
                        "delivered_to_dsh",
                        "ert_outbound_done",
                    ):
                        assert req_ph in got_phs, (
                            f"missing {req_ph} for {expected_wcid}: {got_phs}"
                        )
                for phase_name in (
                    "pq_announced",
                    "ert_delivered",
                    "delivered_to_dsh",
                    "ert_outbound_done",
                ):
                    matching = [m for m in tc_data_rows if m.get("phase") == phase_name]
                    assert matching and all("ert_stream_gen" in m for m in matching), (
                        f"missing ert_stream_gen in {phase_name}"
                    )
                ev_names = {str(e.get("event") or "") for e in events}
                assert "ert_rollover_started" in ev_names
                assert "ert_rollover_completed" in ev_names
                assert "ert_stream_closed" in ev_names
                roll_done_events = [
                    d_r
                    for e in events
                    if e.get("event") == "ert_rollover_completed"
                    and isinstance((d_r := e.get("data")), dict)
                ]
                assert roll_done_events and roll_done_events[0].get("gap_ms") == 0.0
            finally:
                allow_open_finish.set()
                if actor is not None:
                    await actor.aclose_ert_resources()
                _ve_patch_global("_GEMINI_DEBUG_DIR_PATH", orig_dbg_path)
                _ve_patch_global("GEMINI_ERT_ROLLOVER_SECONDS", orig_rollover_s)
                _ve_patch_global("_ERT_POLL_TIMEOUT_SECONDS", orig_poll_s)
                _ve_patch_global(
                    "_ROBIN_MUX_FAST_RELEASE_TIMEOUT_SECONDS", orig_fast_rel
                )
                _ve_patch_global(
                    "_robin_open_execute_remote_tools_stream", orig_open_ert
                )
                if orig_dbg_env is None:
                    os.environ.pop("VE_GEMINI_LOG_DEBUG", None)
                else:
                    os.environ["VE_GEMINI_LOG_DEBUG"] = orig_dbg_env
                _rr_cleanup_global_robin_state()

    _rr_run_async_with_task_guard(
        _run(),
        test_id="test_ert_planned_rollover_collision_zero_tool_loss_four_state_ledger",
    )


@selftest("gemini.robin", inline=True)
def test_ert_planned_rollover_defers_while_pq_announced_unmatched() -> None:
    """P1 BUG_REPRO: planned rollover defers with single edge log while PQ tools are announced unmatched."""

    async def _run() -> None:
        orig_rollover_s = _ve_get_global("GEMINI_ERT_ROLLOVER_SECONDS")
        orig_poll_s = _ve_get_global("_ERT_POLL_TIMEOUT_SECONDS")
        orig_open_ert = _ve_get_global("_robin_open_execute_remote_tools_stream")
        orig_dbg_env = os.environ.get("VE_GEMINI_LOG_DEBUG")

        with tempfile.TemporaryDirectory() as tmp_dbg:
            os.environ["VE_GEMINI_LOG_DEBUG"] = "1"
            orig_dbg_path = _ve_get_global("_GEMINI_DEBUG_DIR_PATH")
            _ve_patch_global("_GEMINI_DEBUG_DIR_PATH", Path(tmp_dbg))
            _ve_patch_global("GEMINI_ERT_ROLLOVER_SECONDS", 0.03)
            _ve_patch_global("_ERT_POLL_TIMEOUT_SECONDS", 0.03)
            open_calls = 0

            async def _should_not_open(
                *_args: object, **_kwargs: object
            ) -> tuple[object, object]:
                nonlocal open_calls
                open_calls += 1
                raise AssertionError(
                    "planned rollover must defer while unmatched PQ tools exist"
                )

            _ve_patch_global(
                "_robin_open_execute_remote_tools_stream", _should_not_open
            )
            actor: _RobinRunActor | None = None
            try:
                old_resp = _RrQueuedErtResp("gen1_defer")
                run = _m_ve_gemini_robin_projectors._RobinRunState(
                    run_id="run_p1_defer",
                    session_key="sk_p1_defer",
                    client_session_id="sess_p1_defer",
                    principal_id="p_p1_defer",
                )
                dec = _m_ve_gemini_robin_stream_decoder._RobinStreamDecoder(
                    "cmpl_p1_def", 1700000000, "gemini:app/gemini-4-neon", run=run
                )
                old_iter = old_resp.iter_chunks()
                actor = _RobinRunActor(
                    session_id="sess_p1_defer",
                    session_key="sk_p1_defer",
                    boot_key="bk_p1_defer",
                    full_key="fk_p1_defer",
                    http_session=cast(aiohttp.ClientSession, _rr_FakeHttpSession()),
                    response=old_resp,
                    iterator=None,
                    decoder=dec,
                    run=run,
                    conversation_id="c_p1_roll",
                    ert_response=old_resp,
                    ert_iterator=old_iter,
                    has_robin_tools=True,
                )

                # Keep PING alive so wakeup reconnect doesn't clear unmatched state
                async def _ping_alive(*, timeout_s: float | None = None) -> str:
                    _ = timeout_s
                    return "alive"

                _rr_setattr(old_resp, "ping_status", _ping_alive)
                dec.feed_pq_frame(_rr_make_pq_announce_frame(["w_def_1"]))
                actor.ert_opened_monotonic = time.monotonic() - 1.0
                driver_task = asyncio.create_task(actor._ert_driver_loop(old_iter))
                actor.ert_pump_task = driver_task

                await asyncio.sleep(0.14)
                assert actor.ert_rollover_deferred is True
                assert open_calls == 0
                assert old_resp.released is False

                await actor.aclose_ert_resources()

                def _load_defer_events(d: str) -> list[dict[str, object]]:
                    return [
                        json.loads(ln)
                        for jf in Path(d).glob("*.jsonl")
                        for ln in jf.read_text(encoding="utf-8").splitlines()
                        if ln.strip() and '"event": "ert_rollover_deferred"' in ln
                    ]

                defer_events = _load_defer_events(tmp_dbg)
                assert len(defer_events) == 1, (
                    f"expected 1 edge-triggered defer log, got {len(defer_events)}"
                )
                defer_data = defer_events[0].get("data")
                assert isinstance(defer_data, dict)
                assert "has_unmatched_pq_tools" in str(
                    defer_data.get("defer_reason") or ""
                )
            finally:
                if actor is not None:
                    await actor.aclose_ert_resources()
                _ve_patch_global("_GEMINI_DEBUG_DIR_PATH", orig_dbg_path)
                _ve_patch_global("GEMINI_ERT_ROLLOVER_SECONDS", orig_rollover_s)
                _ve_patch_global("_ERT_POLL_TIMEOUT_SECONDS", orig_poll_s)
                _ve_patch_global(
                    "_robin_open_execute_remote_tools_stream", orig_open_ert
                )
                if orig_dbg_env is None:
                    os.environ.pop("VE_GEMINI_LOG_DEBUG", None)
                else:
                    os.environ["VE_GEMINI_LOG_DEBUG"] = orig_dbg_env
                _rr_cleanup_global_robin_state()

    _rr_run_async_with_task_guard(
        _run(),
        test_id="test_ert_planned_rollover_defers_while_pq_announced_unmatched",
    )


@selftest("gemini.robin", inline=True)
def test_ert_planned_rollover_failure_backoff_and_cas_safety() -> None:
    """P1 PRESERVATION: failed rollover backs off while preserving old stream, lock_busy aborts fast, EOF takes over, cross-gen logs once."""

    async def _run() -> None:
        orig_rollover_s = _ve_get_global("GEMINI_ERT_ROLLOVER_SECONDS")
        orig_poll_s = _ve_get_global("_ERT_POLL_TIMEOUT_SECONDS")
        orig_fast_rel = _ve_get_global("_ROBIN_MUX_FAST_RELEASE_TIMEOUT_SECONDS")
        orig_backoff_base = _ve_get_global("_ROBIN_ERT_CONNECT_BACKOFF_BASE_SECONDS")
        orig_open_ert = _ve_get_global("_robin_open_execute_remote_tools_stream")
        orig_dbg_env = os.environ.get("VE_GEMINI_LOG_DEBUG")

        with tempfile.TemporaryDirectory() as tmp_dbg:
            os.environ["VE_GEMINI_LOG_DEBUG"] = "1"
            orig_dbg_path = _ve_get_global("_GEMINI_DEBUG_DIR_PATH")
            _ve_patch_global("_GEMINI_DEBUG_DIR_PATH", Path(tmp_dbg))
            _ve_patch_global("GEMINI_ERT_ROLLOVER_SECONDS", 0.03)
            _ve_patch_global("_ERT_POLL_TIMEOUT_SECONDS", 0.04)
            _ve_patch_global("_ROBIN_MUX_FAST_RELEASE_TIMEOUT_SECONDS", 0.02)
            _ve_patch_global("_ROBIN_ERT_CONNECT_BACKOFF_BASE_SECONDS", 0.25)

            # Part A: Open failure keeps old stream healthy and backs off without tight spin
            fail_calls = 0

            async def _fail_open(
                *_args: object,
                err_out: dict[str, object] | None = None,
                **_kwargs: object,
            ) -> tuple[object | None, object | None]:
                nonlocal fail_calls
                fail_calls += 1
                if err_out is not None:
                    err_out["error_kind"] = "transport_error"
                return None, None

            _ve_patch_global("_robin_open_execute_remote_tools_stream", _fail_open)
            actor_a: _RobinRunActor | None = None
            actor_b1: _RobinRunActor | None = None
            actor_b: _RobinRunActor | None = None
            b2_release = asyncio.Event()
            try:
                old_a = _RrQueuedErtResp("old_a")
                run_a = _m_ve_gemini_robin_projectors._RobinRunState(
                    run_id="run_p1_fail",
                    session_key="sk_p1_fail",
                    client_session_id="sess_p1_fail",
                    principal_id="p_p1_fail",
                )
                dec_a = _m_ve_gemini_robin_stream_decoder._RobinStreamDecoder(
                    "cmpl_a", 1700000000, "gemini:app/gemini-4-neon", run=run_a
                )
                iter_a = old_a.iter_chunks()
                actor_a = _RobinRunActor(
                    session_id="sess_p1_fail",
                    session_key="sk_p1_fail",
                    boot_key="bk_p1_fail",
                    full_key="fk_p1_fail",
                    http_session=cast(aiohttp.ClientSession, _rr_FakeHttpSession()),
                    response=old_a,
                    iterator=None,
                    decoder=dec_a,
                    run=run_a,
                    conversation_id="c_p1_roll",
                    ert_response=old_a,
                    ert_iterator=iter_a,
                    has_robin_tools=True,
                )
                actor_a.ert_opened_monotonic = time.monotonic() - 1.0
                actor_a.ert_pump_task = asyncio.create_task(
                    actor_a._ert_driver_loop(iter_a)
                )
                await asyncio.sleep(0.14)
                assert fail_calls == 1, (
                    f"expected 1 failed open under backoff, got {fail_calls}"
                )
                assert old_a.released is False
                await actor_a.aclose_ert_resources()

                # Part B1: lock_busy parks new_b1 without releasing; once lock releases, commits new_b1
                # and pre-buffered FunctionCall on new_b1 enters the tool ledger with zero loss.
                b2_started = asyncio.Event()
                open_b1_calls = 0
                new_b1 = _RrQueuedErtResp("new_b1")
                new_b1_opened = asyncio.Event()
                prebuf_call_id = "w_parked_prebuf_b1"
                new_b1.push(_rr_make_ert_tool_frame(prebuf_call_id, "echo parked_ok"))

                async def _open_b1(
                    *_args: object, **_kwargs: object
                ) -> tuple[object, object]:
                    nonlocal open_b1_calls
                    open_b1_calls += 1
                    new_b1_opened.set()
                    return new_b1, new_b1.iter_chunks()

                _ve_patch_global("_robin_open_execute_remote_tools_stream", _open_b1)
                _ve_patch_global("_ROBIN_ERT_CONNECT_BACKOFF_BASE_SECONDS", 0.05)

                old_b1 = _RrQueuedErtResp("old_b1")
                run_b1 = _m_ve_gemini_robin_projectors._RobinRunState(
                    run_id="run_p1_cas_b1",
                    session_key="sk_p1_cas_b1",
                    client_session_id="sess_p1_cas_b1",
                    principal_id="p_p1_cas",
                )
                dec_b1 = _m_ve_gemini_robin_stream_decoder._RobinStreamDecoder(
                    "cmpl_b1", 1700000000, "gemini:app/gemini-4-neon", run=run_b1
                )
                iter_b1 = old_b1.iter_chunks()
                actor_b1 = _RobinRunActor(
                    session_id="sess_p1_cas_b1",
                    session_key="sk_p1_cas_b1",
                    boot_key="bk_p1_cas_b1",
                    full_key="fk_p1_cas_b1",
                    http_session=cast(aiohttp.ClientSession, _rr_FakeHttpSession()),
                    response=old_b1,
                    iterator=None,
                    decoder=dec_b1,
                    run=run_b1,
                    conversation_id="c_p1_roll_b1",
                    ert_response=old_b1,
                    ert_iterator=iter_b1,
                    has_robin_tools=True,
                )
                actor_b1.ert_opened_monotonic = time.monotonic() - 1.0
                assert actor_b1.ert_flush_lock is not None
                await actor_b1.ert_flush_lock.acquire()
                try:
                    actor_b1.ert_pump_task = asyncio.create_task(
                        actor_b1._ert_driver_loop(iter_b1)
                    )
                    await asyncio.wait_for(new_b1_opened.wait(), timeout=1.5)
                    await asyncio.sleep(0.08)
                    assert new_b1.released is False
                    assert actor_b1.ert_response is old_b1
                    assert open_b1_calls == 1
                finally:
                    actor_b1.ert_flush_lock.release()
                for _ in range(150):
                    if actor_b1.ert_response is new_b1 and any(
                        inv.wire_call_id == prebuf_call_id
                        for inv in run_b1.tool_ledger.by_public_id.values()
                    ):
                        break
                    await asyncio.sleep(0.01)
                assert actor_b1.ert_response is new_b1
                assert open_b1_calls == 1
                assert any(
                    inv.wire_call_id == prebuf_call_id
                    for inv in run_b1.tool_ledger.by_public_id.values()
                )
                await actor_b1.aclose_ert_resources()

                # Part B2: non-terminal EOF on old stream takes over inflight planned rollover
                new_b2 = _RrQueuedErtResp("new_b2")

                async def _open_b2(
                    *_args: object, **_kwargs: object
                ) -> tuple[object, object]:
                    b2_started.set()
                    await b2_release.wait()
                    return new_b2, new_b2.iter_chunks()

                _ve_patch_global("_robin_open_execute_remote_tools_stream", _open_b2)

                old_b = _RrQueuedErtResp("old_b")
                run_b = _m_ve_gemini_robin_projectors._RobinRunState(
                    run_id="run_p1_cas",
                    session_key="sk_p1_cas",
                    client_session_id="sess_p1_cas",
                    principal_id="p_p1_cas",
                )
                dec_b = _m_ve_gemini_robin_stream_decoder._RobinStreamDecoder(
                    "cmpl_b", 1700000000, "gemini:app/gemini-4-neon", run=run_b
                )
                iter_b = old_b.iter_chunks()
                actor_b = _RobinRunActor(
                    session_id="sess_p1_cas",
                    session_key="sk_p1_cas",
                    boot_key="bk_p1_cas",
                    full_key="fk_p1_cas",
                    http_session=cast(aiohttp.ClientSession, _rr_FakeHttpSession()),
                    response=old_b,
                    iterator=None,
                    decoder=dec_b,
                    run=run_b,
                    conversation_id="c_p1_roll",
                    ert_response=old_b,
                    ert_iterator=iter_b,
                    has_robin_tools=True,
                )
                actor_b.ert_opened_monotonic = time.monotonic() - 1.0
                actor_b.ert_pump_task = asyncio.create_task(
                    actor_b._ert_driver_loop(iter_b)
                )
                await asyncio.wait_for(b2_started.wait(), timeout=1.5)
                old_b.push(None)  # EOF on old stream
                b2_release.set()
                for _ in range(150):
                    if actor_b.ert_response is new_b2:
                        break
                    await asyncio.sleep(0.01)
                assert actor_b.ert_response is new_b2
                assert actor_b._ert_stream_gen == 2
                assert dec_b.ert_stream_gen == 2

                # Part C: Cross-gen unmatched tools logs `ert_cross_gen_unmatched_tools` once without killing healthy stream
                async def _ping_b_alive(*, timeout_s: float | None = None) -> str:
                    _ = timeout_s
                    return "alive"

                _rr_setattr(new_b2, "ping_status", _ping_b_alive)
                dec_b.step_announced_count = 1
                dec_b.step_ert_received_count = 0
                dec_b.step_unmatched_pq_tool_monotonic = time.monotonic() - 5.0
                dec_b.step_announced_ert_gen = 1
                dec_b.step_cross_gen_unmatched_logged = False
                actor_b._ert_last_ping_alive_monotonic = 0.0
                should_wake_1, _ = await actor_b._ert_maybe_trigger_wakeup_reconnect(
                    time.monotonic(), True, []
                )
                assert should_wake_1 is False
                assert dec_b.step_cross_gen_unmatched_logged is True
                actor_b._ert_last_ping_alive_monotonic = 0.0
                should_wake_2, _ = await actor_b._ert_maybe_trigger_wakeup_reconnect(
                    time.monotonic(), True, []
                )
                assert should_wake_2 is False

                await actor_b.aclose_ert_resources()

                def _load_cross_events(d: str) -> list[dict[str, object]]:
                    return [
                        json.loads(ln)
                        for jf in Path(d).glob("*.jsonl")
                        for ln in jf.read_text(encoding="utf-8").splitlines()
                        if ln.strip()
                        and '"event": "ert_cross_gen_unmatched_tools"' in ln
                    ]

                cross_events = _load_cross_events(tmp_dbg)
                assert len(cross_events) == 1

                # Part D: CAS / Pre-Commit Guard / late-frame / terminal edge cases (a)-(f)
                def _mk_cas_actor(tag: str) -> tuple[_RobinRunActor, _RrQueuedErtResp]:
                    o_resp = _RrQueuedErtResp(f"old_{tag}")
                    r_st = _m_ve_gemini_robin_projectors._RobinRunState(
                        run_id=f"run_{tag}",
                        session_key=f"sk_{tag}",
                        client_session_id=f"sess_{tag}",
                        principal_id=f"p_{tag}",
                    )
                    d_st = _m_ve_gemini_robin_stream_decoder._RobinStreamDecoder(
                        f"cmpl_{tag}",
                        1700000000,
                        "gemini:app/gemini-4-neon",
                        run=r_st,
                    )
                    act = _RobinRunActor(
                        session_id=f"sess_{tag}",
                        session_key=f"sk_{tag}",
                        boot_key=f"bk_{tag}",
                        full_key=f"fk_{tag}",
                        http_session=cast(aiohttp.ClientSession, _rr_FakeHttpSession()),
                        response=o_resp,
                        iterator=None,
                        decoder=d_st,
                        run=r_st,
                        conversation_id="c_p1_roll",
                        ert_response=o_resp,
                        ert_iterator=o_resp.iter_chunks(),
                        has_robin_tools=True,
                    )
                    return act, o_resp

                # (a) Pre-Commit Guard partial-frame parks new stream (loop_st) without losing _ert_buf; loop_st=None releases safely
                act_da, old_da = _mk_cas_actor("da")
                new_da = _RrQueuedErtResp("new_da")
                st_da = _RobinRunActor._ErtLoopState(cur_iter=act_da.ert_iterator)
                act_da.decoder._ert_buf.extend(b"\x00\x00\x00\x00\x10partial")
                try:
                    act_da_res = await act_da._commit_planned_ert_rollover(
                        pr_resp=new_da,
                        pr_iter=new_da.iter_chunks(),
                        cur_iter=act_da.ert_iterator,
                        next_ert_task=None,
                        old_stream_invalid=False,
                        old_invalid_is_desync=False,
                        wakeup_reconnect=False,
                        planned_rollover_started_mono=time.monotonic(),
                        uncommitted_holder=st_da.uncommitted_holder,
                        loop_st=st_da,
                        expected_from_gen=act_da._ert_stream_gen,
                    )
                    assert act_da_res[0] == "deferred"
                    assert new_da.released is False
                    assert st_da.parked_rollover_resp is new_da
                    assert act_da.ert_response is old_da
                    assert (
                        bytes(act_da.decoder._ert_buf) == b"\x00\x00\x00\x00\x10partial"
                    )
                    # Clear partial buffer -> retry commits the parked new_da without reopening
                    act_da.decoder._ert_buf.clear()
                    act_da_res2 = await act_da._commit_planned_ert_rollover(
                        pr_resp=new_da,
                        pr_iter=st_da.parked_rollover_iter,
                        cur_iter=act_da_res[1],
                        next_ert_task=act_da_res[2],
                        old_stream_invalid=False,
                        old_invalid_is_desync=False,
                        wakeup_reconnect=False,
                        planned_rollover_started_mono=st_da.parked_rollover_started_mono,
                        uncommitted_holder=st_da.uncommitted_holder,
                        loop_st=st_da,
                        expected_from_gen=st_da.parked_rollover_from_gen,
                    )
                    assert act_da_res2[0] == "committed"
                    assert act_da.ert_response is new_da
                    assert st_da.parked_rollover_resp is None
                finally:
                    await act_da._cleanup_planned_rollover_state(st_da)
                    await act_da.aclose_ert_resources()

                # (a2) loop_st=None fallback contract releases uncommitted response safely without leak
                act_da_fb, old_da_fb = _mk_cas_actor("da_fb")
                new_da_fb = _RrQueuedErtResp("new_da_fb")
                act_da_fb.decoder._ert_buf.extend(b"\x00\x00\x00\x00\x10partial")
                act_da_fb_res = await act_da_fb._commit_planned_ert_rollover(
                    pr_resp=new_da_fb,
                    pr_iter=new_da_fb.iter_chunks(),
                    cur_iter=act_da_fb.ert_iterator,
                    next_ert_task=None,
                    old_stream_invalid=False,
                    old_invalid_is_desync=False,
                    wakeup_reconnect=False,
                    planned_rollover_started_mono=time.monotonic(),
                    uncommitted_holder=[None],
                )
                assert act_da_fb_res[0] == "continue"
                assert new_da_fb.released is True
                assert act_da_fb.ert_response is old_da_fb
                if act_da_fb_res[2] is not None:
                    act_da_fb_res[2].cancel()
                    await asyncio.gather(act_da_fb_res[2], return_exceptions=True)
                await act_da_fb.aclose_ert_resources()

                # (b) Dual-lock ert_task_ready_in_cas parks new stream without losing ready frame, then commits
                act_db, old_db = _mk_cas_actor("db")
                new_db = _RrQueuedErtResp("new_db")
                st_db = _RobinRunActor._ErtLoopState(cur_iter=act_db.ert_iterator)
                ready_frame = _rr_make_ert_tool_frame("w_cas_ready", "echo ready")

                class _HookLock:
                    def __init__(self, on_enter: object) -> None:
                        self._lock = asyncio.Lock()
                        self._on_enter = on_enter

                    def locked(self) -> bool:
                        return self._lock.locked()

                    async def __aenter__(self) -> None:
                        await self._lock.acquire()
                        if callable(self._on_enter):
                            self._on_enter()
                        await asyncio.sleep(0)

                    async def __aexit__(
                        self, _et: object, _ev: object, _tb: object
                    ) -> None:
                        self._lock.release()

                _rr_setattr(
                    act_db,
                    "_ert_open_lock",
                    _HookLock(lambda: old_db.push(ready_frame)),
                )
                try:
                    act_db_res = await act_db._commit_planned_ert_rollover(
                        pr_resp=new_db,
                        pr_iter=new_db.iter_chunks(),
                        cur_iter=act_db.ert_iterator,
                        next_ert_task=None,
                        old_stream_invalid=False,
                        old_invalid_is_desync=False,
                        wakeup_reconnect=False,
                        planned_rollover_started_mono=time.monotonic(),
                        uncommitted_holder=st_db.uncommitted_holder,
                        loop_st=st_db,
                        expected_from_gen=act_db._ert_stream_gen,
                    )
                    assert act_db_res[0] == "deferred"
                    assert new_db.released is False
                    assert st_db.parked_rollover_resp is new_db
                    assert act_db.ert_response is old_db
                    assert act_db_res[2] is not None and act_db_res[2].done()
                    assert act_db_res[2].result() == ready_frame
                    # After consuming ready frame and resetting lock, retry commits parked new_db
                    _rr_setattr(act_db, "_ert_open_lock", asyncio.Lock())
                    act_db_res2 = await act_db._commit_planned_ert_rollover(
                        pr_resp=new_db,
                        pr_iter=st_db.parked_rollover_iter,
                        cur_iter=act_db_res[1],
                        next_ert_task=None,
                        old_stream_invalid=False,
                        old_invalid_is_desync=False,
                        wakeup_reconnect=False,
                        planned_rollover_started_mono=st_db.parked_rollover_started_mono,
                        uncommitted_holder=st_db.uncommitted_holder,
                        loop_st=st_db,
                        expected_from_gen=st_db.parked_rollover_from_gen,
                    )
                    assert act_db_res2[0] == "committed"
                    assert act_db.ert_response is new_db
                finally:
                    await act_db._cleanup_planned_rollover_state(st_db)
                    await act_db.aclose_ert_resources()

                # (c) Dual-lock cas_gen_mismatch discards new_resp cleanly (0 ResourceWarning)
                act_dc, old_dc = _mk_cas_actor("dc")
                new_dc = _RrQueuedErtResp("new_dc")
                _rr_setattr(
                    act_dc,
                    "_ert_open_lock",
                    _HookLock(lambda: _rr_setattr(act_dc, "_ert_stream_gen", 99)),
                )
                act_dc_res = await act_dc._commit_planned_ert_rollover(
                    pr_resp=new_dc,
                    pr_iter=new_dc.iter_chunks(),
                    cur_iter=act_dc.ert_iterator,
                    next_ert_task=None,
                    old_stream_invalid=False,
                    old_invalid_is_desync=False,
                    wakeup_reconnect=False,
                    planned_rollover_started_mono=time.monotonic(),
                    uncommitted_holder=[None],
                )
                assert act_dc_res[0] == "continue"
                assert new_dc.released is True
                assert act_dc.ert_response is old_dc
                if act_dc_res[2] is not None:
                    act_dc_res[2].cancel()
                    await asyncio.gather(act_dc_res[2], return_exceptions=True)
                await act_dc.aclose_ert_resources()

                # (d) old_stream_invalid + lock_busy parks with loop_st and commits once unlocked; dead/disown/TTL release cleanly
                act_dd, _old_dd = _mk_cas_actor("dd")
                new_dd = _RrQueuedErtResp("new_dd")
                st_dd = _RobinRunActor._ErtLoopState(cur_iter=act_dd.ert_iterator)
                assert act_dd.ert_flush_lock is not None
                await act_dd.ert_flush_lock.acquire()
                try:
                    act_dd_res = await act_dd._commit_planned_ert_rollover(
                        pr_resp=new_dd,
                        pr_iter=new_dd.iter_chunks(),
                        cur_iter=act_dd.ert_iterator,
                        next_ert_task=None,
                        old_stream_invalid=True,
                        old_invalid_is_desync=False,
                        wakeup_reconnect=False,
                        planned_rollover_started_mono=time.monotonic(),
                        uncommitted_holder=st_dd.uncommitted_holder,
                        loop_st=st_dd,
                        expected_from_gen=act_dd._ert_stream_gen,
                    )
                    assert act_dd_res[0] == "deferred"
                    assert new_dd.released is False
                    assert st_dd.parked_rollover_resp is new_dd
                    assert st_dd.parked_rollover_old_stream_invalid is True
                finally:
                    act_dd.ert_flush_lock.release()
                try:
                    act_dd_res2 = await act_dd._commit_planned_ert_rollover(
                        pr_resp=new_dd,
                        pr_iter=st_dd.parked_rollover_iter,
                        cur_iter=act_dd.ert_iterator,
                        next_ert_task=None,
                        old_stream_invalid=True,
                        old_invalid_is_desync=False,
                        wakeup_reconnect=False,
                        planned_rollover_started_mono=st_dd.parked_rollover_started_mono,
                        uncommitted_holder=st_dd.uncommitted_holder,
                        loop_st=st_dd,
                        expected_from_gen=st_dd.parked_rollover_from_gen,
                    )
                    assert act_dd_res2[0] == "committed"
                    assert act_dd.ert_response is new_dd
                    assert st_dd.parked_rollover_resp is None
                finally:
                    await act_dd._cleanup_planned_rollover_state(st_dd)
                    await act_dd.aclose_ert_resources()

                # (d2) Negative release checks: new_stream_dead in CAS, disown gen mismatch, and parked TTL expiry
                act_dn, old_dn = _mk_cas_actor("dn")
                new_dn_dead = _RrQueuedErtResp("new_dn_dead")
                new_dn_dead.released = True
                _rr_setattr(new_dn_dead, "closed", True)
                st_dn = _RobinRunActor._ErtLoopState(cur_iter=act_dn.ert_iterator)
                try:
                    dn_res = await act_dn._commit_planned_ert_rollover(
                        pr_resp=new_dn_dead,
                        pr_iter=new_dn_dead.iter_chunks(),
                        cur_iter=act_dn.ert_iterator,
                        next_ert_task=None,
                        old_stream_invalid=False,
                        old_invalid_is_desync=False,
                        wakeup_reconnect=False,
                        planned_rollover_started_mono=time.monotonic(),
                        uncommitted_holder=st_dn.uncommitted_holder,
                        loop_st=st_dn,
                        expected_from_gen=act_dn._ert_stream_gen,
                    )
                    assert dn_res[0] == "continue"
                    assert act_dn.ert_response is old_dn
                    assert st_dn.parked_rollover_resp is None
                    if dn_res[2] is not None:
                        dn_res[2].cancel()
                        await asyncio.gather(dn_res[2], return_exceptions=True)

                    # Parked TTL expiry releases parked resp, clears all fields, increments failure backoff & sets deferred
                    new_dn_ttl = _RrQueuedErtResp("new_dn_ttl")
                    st_dn.parked_rollover_resp = new_dn_ttl
                    st_dn.parked_rollover_iter = new_dn_ttl.iter_chunks()
                    st_dn.parked_rollover_from_gen = act_dn._ert_stream_gen
                    st_dn.parked_rollover_mono = (
                        time.monotonic()
                        - float(
                            _m_ve_core_config._ROBIN_ERT_CONNECT_BACKOFF_MAX_SECONDS
                        )
                        - 1.0
                    )
                    await act_dn._release_parked_rollover_with_reason(
                        st_dn, "parked_ttl_expired", expired=True
                    )
                    assert new_dn_ttl.released is True
                    assert st_dn.parked_rollover_resp is None
                    assert st_dn.planned_rollover_failures == 1
                    assert st_dn.planned_rollover_next_retry_mono > 0.0
                    assert act_dn.ert_rollover_deferred is True
                finally:
                    await act_dn._cleanup_planned_rollover_state(st_dn)
                    await act_dn.aclose_ert_resources()

                # (e) Off-lock late-frame consumption on old_ert_task + partial _ert_buf cleared
                act_de, old_de = _mk_cas_actor("de")
                new_de = _RrQueuedErtResp("new_de")
                late_payload = (
                    _rr_make_ert_tool_frame("w_late_1", "echo late")
                    + b"\x00\x00\x00\x00\x20truncated"
                )
                orig_rel_de = act_de._release_ert_response_async

                async def _push_late_on_release(
                    resp_obj: _m_ve_gemini_robin_actor._RobinErtResponseProtocol | None,
                    *,
                    reset: bool = True,
                ) -> None:
                    if resp_obj is old_de:
                        old_de.push(late_payload)
                    await orig_rel_de(resp_obj, reset=reset)

                _rr_setattr(
                    act_de, "_release_ert_response_async", _push_late_on_release
                )
                act_de_res = await act_de._commit_planned_ert_rollover(
                    pr_resp=new_de,
                    pr_iter=new_de.iter_chunks(),
                    cur_iter=act_de.ert_iterator,
                    next_ert_task=None,
                    old_stream_invalid=False,
                    old_invalid_is_desync=False,
                    wakeup_reconnect=False,
                    planned_rollover_started_mono=time.monotonic(),
                    uncommitted_holder=[None],
                )
                assert act_de_res[0] == "committed"
                assert act_de.ert_response is new_de
                assert any(
                    str(tc.get("id") or "") for tc in act_de.decoder.pending_tool_calls
                )
                assert not act_de.decoder._ert_buf
                await act_de.aclose_ert_resources()

                # (f) Terminal / internal steer skips starting planned rollover (no zero-backoff loop)
                act_df, _old_df = _mk_cas_actor("df")
                act_df.ert_opened_monotonic = time.monotonic() - 10.0
                act_df._ert_handing_over = True
                loop_st_df = _RobinRunActor._ErtLoopState(cur_iter=act_df.ert_iterator)
                loop_st_df.use_ert_watchdog = True
                wt_df = act_df._ert_prepare_wait_and_rollover(
                    loop_st_df,
                    now_mono=time.monotonic(),
                    has_unmatched_pq_tools=False,
                    ert_pending_tools=[],
                    ledger=None,
                )
                assert loop_st_df.planned_rollover_task is None
                assert wt_df is not None and wt_df > 0.0
                prep_df = await act_df._prepare_ert_rollover_stream(timeout_s=1.0)
                assert (
                    prep_df[0] is None and prep_df[2].get("error_kind") == "ert_closing"
                )
                act_df._ert_handing_over = False
                act_df.decoder.is_completed = True
                prep_df2 = await act_df._prepare_ert_rollover_stream(timeout_s=1.0)
                assert (
                    prep_df2[0] is None
                    and prep_df2[2].get("error_kind") == "ert_closing"
                )
                await act_df.aclose_ert_resources()

                # (g) P1-1: handover cancel during Step 1 drain neither leaks drain_task nor duplicates consumed frame into _ert_buf
                act_dg, old_dg = _mk_cas_actor("dg")
                new_dg = _RrQueuedErtResp("new_dg")
                loop_st_dg = _RobinRunActor._ErtLoopState(cur_iter=act_dg.ert_iterator)
                frame_dg = _rr_make_ert_tool_frame("w_cancel_dg", "echo dg")
                old_dg.push(frame_dg)
                cancel_gate_dg = asyncio.Event()
                resume_gate_dg = asyncio.Event()
                orig_proc_dg = act_dg._ert_process_inbound_frame

                async def _hook_proc_dg(raw_b: bytes) -> bool:
                    assert loop_st_dg.next_ert_task is None
                    res_p = await orig_proc_dg(raw_b)
                    cancel_gate_dg.set()
                    await resume_gate_dg.wait()
                    return res_p

                _rr_setattr(act_dg, "_ert_process_inbound_frame", _hook_proc_dg)
                commit_t = asyncio.create_task(
                    act_dg._commit_planned_ert_rollover(
                        pr_resp=new_dg,
                        pr_iter=new_dg.iter_chunks(),
                        cur_iter=act_dg.ert_iterator,
                        next_ert_task=None,
                        old_stream_invalid=False,
                        old_invalid_is_desync=False,
                        wakeup_reconnect=False,
                        planned_rollover_started_mono=time.monotonic(),
                        uncommitted_holder=[None],
                        loop_st=loop_st_dg,
                    )
                )
                await asyncio.wait_for(cancel_gate_dg.wait(), timeout=1.0)
                assert loop_st_dg.next_ert_task is None
                act_dg._ert_handing_over = True
                commit_t.cancel()
                await asyncio.gather(commit_t, return_exceptions=True)
                assert loop_st_dg.next_ert_task is None
                assert not act_dg.decoder._ert_buf
                await act_dg.aclose_ert_resources()

                # (h) Rework R1 §1.1: Post-Open commit does NOT abort/release new stream for
                #     has_unmatched_pq_tools, busy_with_tools, or pending_ert_outbound;
                #     pending_ert_outbound is flushed asynchronously after commit logs.
                act_dh1, _old_dh1 = _mk_cas_actor("dh1")
                new_dh1 = _RrQueuedErtResp("new_dh1")
                act_dh1.decoder.step_announced_count = 1
                act_dh1.decoder.step_ert_received_count = 0
                act_dh1.decoder.step_unmatched_pq_tool_monotonic = time.monotonic()
                new_dh1.push(_rr_make_ert_tool_frame("w_postopen_new", "echo po"))
                new_dh1_iter = new_dh1.iter_chunks()
                (
                    act_h1,
                    iter_h1,
                    _nt_h1,
                    _wr_h1,
                    _rt_h1,
                ) = await act_dh1._commit_planned_ert_rollover(
                    pr_resp=new_dh1,
                    pr_iter=new_dh1_iter,
                    cur_iter=act_dh1.ert_iterator,
                    next_ert_task=None,
                    old_stream_invalid=False,
                    old_invalid_is_desync=False,
                    wakeup_reconnect=False,
                    planned_rollover_started_mono=time.monotonic() - 0.02,
                    uncommitted_holder=[None],
                )
                assert act_h1 == "committed"
                assert iter_h1 is new_dh1_iter
                assert new_dh1.released is False
                assert act_dh1.ert_response is new_dh1
                raw_h1 = await _m_ve_gemini_robin_actor._m_ve_gemini_robin_payload._robin_start_anext_future(
                    iter_h1
                )
                await act_dh1._ert_process_inbound_frame(raw_h1)
                assert act_dh1.decoder.step_ert_received_count >= 1
                await act_dh1.aclose_ert_resources()

                act_dh2, _old_dh2 = _mk_cas_actor("dh2")
                new_dh2 = _RrQueuedErtResp("new_dh2")
                act_dh2.decoder.pending_tool_calls.append(
                    {"id": "call_busy_h2", "wire_call_id": "w_busy_h2", "source": "ert"}
                )
                (
                    act_h2,
                    _iter_h2,
                    _nt_h2,
                    _wr_h2,
                    _rt_h2,
                ) = await act_dh2._commit_planned_ert_rollover(
                    pr_resp=new_dh2,
                    pr_iter=new_dh2.iter_chunks(),
                    cur_iter=act_dh2.ert_iterator,
                    next_ert_task=None,
                    old_stream_invalid=False,
                    old_invalid_is_desync=False,
                    wakeup_reconnect=False,
                    planned_rollover_started_mono=time.monotonic() - 0.02,
                    uncommitted_holder=[None],
                )
                assert act_h2 == "committed"
                assert new_dh2.released is False
                assert act_dh2.ert_response is new_dh2
                await act_dh2.aclose_ert_resources()

                act_dh3, _old_dh3 = _mk_cas_actor("dh3")
                new_dh3 = _RrQueuedErtResp("new_dh3")
                act_dh3.decoder.pending_ert_outbound_frames.append(b"frame_out_h3")
                flush_events_h3: list[str] = []

                async def _spy_flush_h3() -> None:
                    flush_events_h3.append("flushed")
                    act_dh3.decoder.pending_ert_outbound_frames.clear()

                _rr_setattr(act_dh3, "flush_pending_ert_outbound", _spy_flush_h3)
                (
                    act_h3,
                    _iter_h3,
                    _nt_h3,
                    _wr_h3,
                    _rt_h3,
                ) = await act_dh3._commit_planned_ert_rollover(
                    pr_resp=new_dh3,
                    pr_iter=new_dh3.iter_chunks(),
                    cur_iter=act_dh3.ert_iterator,
                    next_ert_task=None,
                    old_stream_invalid=False,
                    old_invalid_is_desync=False,
                    wakeup_reconnect=False,
                    planned_rollover_started_mono=time.monotonic() - 0.02,
                    uncommitted_holder=[None],
                )
                assert act_h3 == "committed"
                assert new_dh3.released is False
                assert act_dh3.ert_response is new_dh3
                assert not flush_events_h3, (
                    "flush must be scheduled async, not awaited in commit"
                )
                await asyncio.sleep(0.02)
                assert flush_events_h3 == ["flushed"]
                assert not act_dh3.decoder.pending_ert_outbound_frames
                await act_dh3.aclose_ert_resources()

                # (i) Rework R1 §1.2: auth_401 forces token refresh without avoid_mux;
                #     transport_error propagates avoid_mux without force_token_refresh and recovers.
                act_di, _old_di = _mk_cas_actor("di")
                act_di.access_token = "tok_di_initial"
                bad_mux_1 = object()
                bad_mux_2 = object()
                new_di = _RrQueuedErtResp("new_di")
                di_open_calls: list[dict[str, object]] = []
                di_ensure_calls: list[dict[str, object]] = []

                async def _di_ensure_tok(
                    *, force: bool = False, timeout_s: float | None = None
                ) -> None:
                    di_ensure_calls.append({"force": force, "timeout_s": timeout_s})

                async def _di_open_ert(
                    *_args: object, **kwargs: object
                ) -> tuple[object | None, object | None]:
                    err_out_raw = kwargs.get("err_out")
                    assert isinstance(err_out_raw, dict)
                    err_out_d = cast(dict[str, object], err_out_raw)
                    di_open_calls.append({"avoid_mux": kwargs.get("avoid_mux")})
                    idx = len(di_open_calls)
                    if idx == 1:
                        err_out_d["error_kind"] = "auth_401"
                        err_out_d["mux"] = bad_mux_1
                        return None, None
                    if idx == 2:
                        err_out_d["error_kind"] = "transport_error"
                        err_out_d["mux"] = bad_mux_2
                        return None, None
                    return new_di, new_di.iter_chunks()

                _rr_setattr(act_di, "_ensure_fresh_access_token", _di_ensure_tok)
                _ve_patch_global(
                    "_robin_open_execute_remote_tools_stream", _di_open_ert
                )
                loop_st_di = _RobinRunActor._ErtLoopState(cur_iter=act_di.ert_iterator)
                loop_st_di.use_ert_watchdog = True
                act_di.ert_opened_monotonic = time.monotonic() - 10.0

                # Attempt 1 -> auth_401
                act_di._ert_prepare_wait_and_rollover(
                    loop_st_di,
                    now_mono=time.monotonic(),
                    has_unmatched_pq_tools=False,
                    ert_pending_tools=[],
                    ledger=None,
                )
                assert loop_st_di.planned_rollover_task is not None
                await act_di._ert_handle_planned_rollover_completion(
                    loop_st_di, old_stream_invalid=False, old_invalid_is_desync=False
                )
                assert loop_st_di.planned_rollover_force_refresh is True
                assert loop_st_di.planned_rollover_avoid_mux is None

                # Attempt 2 -> force=True, avoid_mux=None -> fails with transport_error on bad_mux_2
                loop_st_di.planned_rollover_next_retry_mono = 0.0
                act_di._ert_prepare_wait_and_rollover(
                    loop_st_di,
                    now_mono=time.monotonic(),
                    has_unmatched_pq_tools=False,
                    ert_pending_tools=[],
                    ledger=None,
                )
                assert loop_st_di.planned_rollover_force_refresh is False
                assert loop_st_di.planned_rollover_task is not None
                await act_di._ert_handle_planned_rollover_completion(
                    loop_st_di, old_stream_invalid=False, old_invalid_is_desync=False
                )
                assert di_ensure_calls[1]["force"] is True
                assert di_open_calls[1]["avoid_mux"] is None
                assert loop_st_di.planned_rollover_avoid_mux is bad_mux_2
                assert loop_st_di.planned_rollover_force_refresh is False

                # Attempt 3 -> avoid_mux=bad_mux_2, force=False -> commits and resets both
                loop_st_di.planned_rollover_next_retry_mono = 0.0
                act_di._ert_prepare_wait_and_rollover(
                    loop_st_di,
                    now_mono=time.monotonic(),
                    has_unmatched_pq_tools=False,
                    ert_pending_tools=[],
                    ledger=None,
                )
                assert loop_st_di.planned_rollover_task is not None
                await act_di._ert_handle_planned_rollover_completion(
                    loop_st_di, old_stream_invalid=False, old_invalid_is_desync=False
                )
                assert di_ensure_calls[2]["force"] is False
                assert di_open_calls[2]["avoid_mux"] is bad_mux_2
                assert act_di.ert_response is new_di
                assert loop_st_di.planned_rollover_avoid_mux is None
                assert loop_st_di.planned_rollover_force_refresh is False
                await act_di.aclose_ert_resources()

                # (j) Rework R1 §1.3: Real gap_ms & overlap_ms measurement
                act_dj1, _old_dj1 = _mk_cas_actor("dj1")
                new_dj1 = _RrQueuedErtResp("new_dj1")
                t_inv_j1 = time.monotonic() - 0.05
                t_open_j1 = t_inv_j1 + 0.03
                (
                    act_j1,
                    _i1,
                    _nt1,
                    _wr1,
                    _rt1,
                ) = await act_dj1._commit_planned_ert_rollover(
                    pr_resp=new_dj1,
                    pr_iter=new_dj1.iter_chunks(),
                    cur_iter=act_dj1.ert_iterator,
                    next_ert_task=None,
                    old_stream_invalid=True,
                    old_invalid_is_desync=False,
                    wakeup_reconnect=False,
                    planned_rollover_started_mono=t_inv_j1 - 0.01,
                    uncommitted_holder=[None],
                    pr_opened_mono=t_open_j1,
                    old_stream_invalid_mono=t_inv_j1,
                )
                assert act_j1 == "committed"
                await act_dj1.aclose_ert_resources()

                act_dj2, _old_dj2 = _mk_cas_actor("dj2")
                new_dj2 = _RrQueuedErtResp("new_dj2")
                t_open_j2 = time.monotonic() - 0.04
                (
                    act_j2,
                    _i2,
                    _nt2,
                    _wr2,
                    _rt2,
                ) = await act_dj2._commit_planned_ert_rollover(
                    pr_resp=new_dj2,
                    pr_iter=new_dj2.iter_chunks(),
                    cur_iter=act_dj2.ert_iterator,
                    next_ert_task=None,
                    old_stream_invalid=False,
                    old_invalid_is_desync=False,
                    wakeup_reconnect=False,
                    planned_rollover_started_mono=t_open_j2 - 0.01,
                    uncommitted_holder=[None],
                    pr_opened_mono=t_open_j2,
                    old_stream_invalid_mono=0.0,
                )
                assert act_j2 == "committed"
                await act_dj2.aclose_ert_resources()

                def _read_dj_events(dbg_root: str) -> list[dict[str, object]]:
                    out_ev: list[dict[str, object]] = []
                    for jf_dj in Path(dbg_root).glob("*.jsonl"):
                        for ln_dj in jf_dj.read_text(encoding="utf-8").splitlines():
                            if ln_dj.strip():
                                out_ev.append(json.loads(ln_dj))
                    return out_ev

                dj_events = _read_dj_events(tmp_dbg)
                comp_dj1 = [
                    cast(dict[str, object], ev["data"])
                    for ev in dj_events
                    if ev.get("event") == "ert_rollover_completed"
                    and isinstance(ev.get("data"), dict)
                    and cast(dict[str, object], ev["data"]).get("run_id")
                    == act_dj1.run.run_id
                ]
                comp_dj2 = [
                    cast(dict[str, object], ev["data"])
                    for ev in dj_events
                    if ev.get("event") == "ert_rollover_completed"
                    and isinstance(ev.get("data"), dict)
                    and cast(dict[str, object], ev["data"]).get("run_id")
                    == act_dj2.run.run_id
                ]
                assert (
                    comp_dj1 and comp_dj1[-1]["reason"] == "old_stream_invalid_takeover"
                )
                assert float(cast(float, comp_dj1[-1]["gap_ms"])) > 0.0
                assert float(cast(float, comp_dj1[-1]["overlap_ms"])) == 0.0
                assert comp_dj2 and comp_dj2[-1]["reason"] == "planned_rollover"
                assert float(cast(float, comp_dj2[-1]["gap_ms"])) == 0.0
                assert float(cast(float, comp_dj2[-1]["overlap_ms"])) > 0.0

                # (k) R6 P1-1: draining mux (closed=False) rejected by _is_ert_response_and_mux_alive,
                #     and should_wakeup refuses parked stream sharing dead_ert_mux and breaks to reconnect.
                act_dk, _old_dk = _mk_cas_actor("dk")
                try:

                    class _FakeMuxK:
                        def __init__(self, *, closed: bool, draining: bool) -> None:
                            self.closed = closed
                            self.draining = draining

                    healthy_mux_k = _FakeMuxK(closed=False, draining=False)
                    draining_mux_k = _FakeMuxK(closed=False, draining=True)
                    resp_dk_ok = _RrQueuedErtResp("dk_ok")
                    _rr_setattr(resp_dk_ok, "_mux", healthy_mux_k)
                    assert act_dk._is_ert_response_and_mux_alive(resp_dk_ok) is True
                    _rr_setattr(resp_dk_ok, "_mux", draining_mux_k)
                    assert act_dk._is_ert_response_and_mux_alive(resp_dk_ok) is False

                    dead_mux_k = _FakeMuxK(closed=False, draining=False)
                    parked_dk = _RrQueuedErtResp("dk_parked_dead_mux")
                    parked_dk.push(
                        _rr_make_ert_tool_frame("w_dead_mux_parked_salvage", "echo dmp")
                    )
                    _rr_setattr(parked_dk, "_mux", dead_mux_k)
                    st_dk = _m_ve_gemini_robin_actor._RobinRunActor._ErtLoopState(
                        act_dk.ert_iterator
                    )
                    st_dk.use_ert_watchdog = True
                    st_dk.parked_rollover_resp = parked_dk
                    st_dk.parked_rollover_iter = parked_dk.iter_chunks()
                    st_dk.parked_rollover_from_gen = act_dk._ert_stream_gen
                    st_dk.parked_rollover_started_mono = time.monotonic() - 0.05
                    st_dk.parked_rollover_opened_mono = time.monotonic() - 0.02
                    st_dk.parked_rollover_mono = time.monotonic() - 0.01
                    st_dk.parked_rollover_next_retry_mono = time.monotonic() + 5.0

                    async def _fake_wakeup_dead_mux(
                        *_args: object, **_kwargs: object
                    ) -> tuple[bool, object | None]:
                        return True, dead_mux_k

                    _rr_setattr(
                        act_dk,
                        "_ert_maybe_trigger_wakeup_reconnect",
                        _fake_wakeup_dead_mux,
                    )
                    await act_dk._ert_drive_active_stream(st_dk)
                    assert parked_dk.released is True
                    assert st_dk.parked_rollover_resp is None
                    assert st_dk.ert_avoid_mux is dead_mux_k
                    assert st_dk.wakeup_reconnect is True
                    assert act_dk.ert_response is not parked_dk
                    assert any(
                        tc.get("wire_call_id") == "w_dead_mux_parked_salvage"
                        for tc in act_dk.decoder.pending_tool_calls
                    )

                    # Also cover _ert_handle_planned_rollover_completion dead_ert_mux rejection salvage
                    planned_dead_dk = _RrQueuedErtResp("dk_planned_dead_mux")
                    planned_dead_dk.push(
                        _rr_make_ert_tool_frame(
                            "w_dead_mux_planned_salvage", "echo dmpl"
                        )
                    )
                    _rr_setattr(planned_dead_dk, "_mux", dead_mux_k)

                    async def _done_dead_planned() -> tuple[
                        object | None, object | None, dict[str, object]
                    ]:
                        return planned_dead_dk, planned_dead_dk.iter_chunks(), {}

                    st_dk2 = _m_ve_gemini_robin_actor._RobinRunActor._ErtLoopState(
                        act_dk.ert_iterator
                    )
                    st_dk2.planned_rollover_task = asyncio.create_task(
                        _done_dead_planned()
                    )
                    st_dk2.planned_rollover_from_gen = act_dk._ert_stream_gen
                    act_dk2_res = await act_dk._ert_handle_planned_rollover_completion(
                        st_dk2,
                        old_stream_invalid=True,
                        old_invalid_is_desync=True,
                        dead_ert_mux=dead_mux_k,
                    )
                    assert act_dk2_res == "break"
                    assert planned_dead_dk.released is True
                    assert st_dk2.wakeup_reconnect is True
                    assert any(
                        tc.get("wire_call_id") == "w_dead_mux_planned_salvage"
                        for tc in act_dk.decoder.pending_tool_calls
                    )
                finally:
                    await act_dk.aclose_ert_resources()

                # (l) Bounded non-blocking uncommitted ERT drain salvage before stream release
                #     1) new_stream_dead salvage (both _RrQueuedErtResp & real _RobinMuxResponse + grpc-status 14)
                act_dl1, _old_dl1 = _mk_cas_actor("dl1")
                try:
                    dead_q_resp = _RrQueuedErtResp("dl1_dead_q")
                    dead_q_resp.push(
                        _rr_make_ert_tool_frame("w_dead_q_salvage", "echo q")
                    )
                    dead_q_resp.closed = True
                    st_dl1 = _m_ve_gemini_robin_actor._RobinRunActor._ErtLoopState(
                        act_dl1.ert_iterator
                    )
                    st_dl1.parked_rollover_resp = dead_q_resp
                    st_dl1.parked_rollover_iter = dead_q_resp.iter_chunks()
                    st_dl1.parked_rollover_from_gen = act_dl1._ert_stream_gen
                    await act_dl1._release_parked_rollover_with_reason(
                        st_dl1, "new_stream_dead"
                    )
                    assert dead_q_resp.released is True
                    assert any(
                        tc.get("wire_call_id") == "w_dead_q_salvage"
                        for tc in act_dl1.decoder.pending_tool_calls
                    )
                    assert not act_dl1.mux_queue.empty()
                    ev_kind_q, ev_payload_q = act_dl1.mux_queue.get_nowait()
                    assert ev_kind_q == "ert_chunks" and bool(ev_payload_q)

                    class _FakeDeadMuxL1:
                        def __init__(self) -> None:
                            self.conn: object = None
                            self.closed: bool = True
                            self.draining: bool = False
                            self.released_sids: list[int] = []

                        async def release_stream(
                            self, stream_id: int, *, reset: bool = True
                        ) -> None:
                            _ = reset
                            self.released_sids.append(stream_id)

                    fake_mux_l1 = _FakeDeadMuxL1()
                    mux_q_l1: asyncio.Queue[object] = asyncio.Queue()
                    mux_q_l1.put_nowait(
                        _rr_make_ert_tool_frame("w_dead_mux_salvage", "echo mux")
                    )
                    mux_q_l1.put_nowait(None)
                    mux_st_l1 = _m_ve_gemini_robin_h2_mux._RobinHTTP2StreamState(
                        stream_id=9,
                        queue=mux_q_l1,
                        headers={
                            "grpc-status": "14",
                            "grpc-message": "unavailable",
                        },
                        status=200,
                        ended=True,
                        closed=True,
                    )
                    real_mux_resp = _m_ve_gemini_robin_h2_mux._RobinMuxResponse(
                        cast(
                            _m_ve_gemini_robin_h2_mux._RobinHTTP2Mux,
                            fake_mux_l1,
                        ),
                        mux_st_l1,
                    )
                    holder_l1: list[object | None] = [real_mux_resp]
                    (
                        act_l1_res,
                        _it_l1,
                        _nt_l1,
                        _wr_l1,
                        _rt_l1,
                    ) = await act_dl1._commit_planned_ert_rollover(
                        pr_resp=real_mux_resp,
                        pr_iter=real_mux_resp.content.iter_any(),
                        cur_iter=act_dl1.ert_iterator,
                        next_ert_task=None,
                        old_stream_invalid=False,
                        old_invalid_is_desync=False,
                        wakeup_reconnect=False,
                        planned_rollover_started_mono=time.monotonic() - 0.02,
                        uncommitted_holder=holder_l1,
                    )
                    assert act_l1_res == "continue"
                    assert 9 in fake_mux_l1.released_sids
                    assert any(
                        tc.get("wire_call_id") == "w_dead_mux_salvage"
                        for tc in act_dl1.decoder.pending_tool_calls
                    )
                    assert not act_dl1.mux_queue.empty()
                    ev_kind_m, ev_payload_m = act_dl1.mux_queue.get_nowait()
                    assert ev_kind_m == "ert_chunks" and bool(ev_payload_m)
                finally:
                    await act_dl1.aclose_ert_resources()

                #     2) parked_ttl_expired + _ert_buf isolation + connect_ack(connected=False) guard
                act_dl2, _old_dl2 = _mk_cas_actor("dl2")
                try:
                    act_dl2.run.ert_transport_state = "OPEN"
                    old_full_frame = _rr_make_ert_tool_frame(
                        "w_old_split", "echo split"
                    )
                    split_at = len(old_full_frame) // 2
                    old_first_half = old_full_frame[:split_at]
                    old_second_half = old_full_frame[split_at:]
                    act_dl2.decoder._ert_buf.extend(old_first_half)
                    prev_inbound_mono_dl2 = time.monotonic() - 10.0
                    act_dl2.decoder.last_ert_inbound_monotonic = prev_inbound_mono_dl2

                    pb_b_l2 = _m_ve_gemini_common_protobuf._pb_bytes_field
                    pb_v_l2 = _m_ve_gemini_common_protobuf._pb_varint_field
                    disc_ack_frame = (
                        _m_ve_gemini_common_protobuf._robin_pack_grpc_frames(
                            [pb_b_l2(1, pb_v_l2(1, 0) + pb_b_l2(2, b"ert_sess_disc"))]
                        )
                    )
                    ttl_tool_frame = _rr_make_ert_tool_frame(
                        "w_ttl_salvage", "echo ttl"
                    )
                    truncated_tail = ttl_tool_frame[:7]
                    parked_ttl_resp = _RrQueuedErtResp("dl2_parked_ttl")
                    parked_ttl_resp.push(disc_ack_frame)
                    parked_ttl_resp.push(ttl_tool_frame)
                    parked_ttl_resp.push(truncated_tail)
                    st_dl2 = _m_ve_gemini_robin_actor._RobinRunActor._ErtLoopState(
                        act_dl2.ert_iterator
                    )
                    st_dl2.parked_rollover_resp = parked_ttl_resp
                    st_dl2.parked_rollover_iter = parked_ttl_resp.iter_chunks()
                    st_dl2.parked_rollover_from_gen = act_dl2._ert_stream_gen
                    await act_dl2._release_parked_rollover_with_reason(
                        st_dl2, "parked_ttl_expired", expired=True
                    )
                    assert parked_ttl_resp.released is True
                    assert any(
                        tc.get("wire_call_id") == "w_ttl_salvage"
                        for tc in act_dl2.decoder.pending_tool_calls
                    )
                    assert act_dl2.run.ert_transport_state == "OPEN"
                    assert bytes(act_dl2.decoder._ert_buf) == old_first_half
                    assert (
                        act_dl2.decoder.last_ert_inbound_monotonic
                        == prev_inbound_mono_dl2
                    )
                    await act_dl2._ert_process_inbound_frame(old_second_half)
                    assert any(
                        tc.get("wire_call_id") == "w_old_split"
                        for tc in act_dl2.decoder.pending_tool_calls
                    )
                finally:
                    await act_dl2.aclose_ert_resources()

                #     3) lock safety (holding ert_flush_lock with confirm_action) & cancel/closing isolation
                act_dl3, _old_dl3 = _mk_cas_actor("dl3")
                try:
                    pb_b_l3 = _m_ve_gemini_common_protobuf._pb_bytes_field
                    confirm_op_msg = pb_b_l3(
                        2,
                        pb_b_l3(
                            1,
                            pb_b_l3(1, b"op_confirm_dl3")
                            + pb_b_l3(2, b"confirm_action")
                            + pb_b_l3(4, b"confirm_payload"),
                        ),
                    )
                    confirm_frame = (
                        _m_ve_gemini_common_protobuf._robin_pack_grpc_frames(
                            [confirm_op_msg]
                        )
                    )
                    confirm_resp = _RrQueuedErtResp("dl3_confirm")
                    confirm_resp.push(confirm_frame)
                    if act_dl3.ert_flush_lock is None:
                        act_dl3.ert_flush_lock = asyncio.Lock()
                    async with act_dl3.ert_flush_lock:
                        rescued_cnt = await asyncio.wait_for(
                            act_dl3._drain_uncommitted_ert_stream_before_release(
                                confirm_resp,
                                confirm_resp.iter_chunks(),
                                reason="lock_held_test",
                            ),
                            timeout=1.0,
                        )
                    assert rescued_cnt == 1
                    assert len(act_dl3.decoder.pending_ert_outbound_frames) >= 1

                    # cleanup_planned_rollover_state(salvage_buffered=True) rescues buffered frame
                    salvage_resp = _RrQueuedErtResp("dl3_cleanup_salvage")
                    salvage_resp.push(
                        _rr_make_ert_tool_frame("w_cleanup_salvage", "echo cs")
                    )
                    st_dl3_s = _m_ve_gemini_robin_actor._RobinRunActor._ErtLoopState(
                        act_dl3.ert_iterator
                    )
                    st_dl3_s.parked_rollover_resp = salvage_resp
                    st_dl3_s.parked_rollover_iter = salvage_resp.iter_chunks()
                    await act_dl3._cleanup_planned_rollover_state(
                        st_dl3_s, salvage_buffered=True
                    )
                    assert salvage_resp.released is True
                    assert any(
                        tc.get("wire_call_id") == "w_cleanup_salvage"
                        for tc in act_dl3.decoder.pending_tool_calls
                    )

                    # _ert_driver_loop CancelledError skips drain via _ert_driver_loop finally (salvage_buffered=not drive_cancelled)
                    act_dl3c, _old_dl3c = _mk_cas_actor("dl3c")
                    try:
                        cancel_parked_resp = _RrQueuedErtResp("dl3c_cancel_parked")
                        cancel_parked_resp.push(
                            _rr_make_ert_tool_frame("w_cancel_must_skip", "echo skip")
                        )

                        async def _drive_inject_cancel(
                            loop_st_arg: _m_ve_gemini_robin_actor._RobinRunActor._ErtLoopState,
                        ) -> None:
                            loop_st_arg.parked_rollover_resp = cancel_parked_resp
                            loop_st_arg.parked_rollover_iter = (
                                cancel_parked_resp.iter_chunks()
                            )
                            raise asyncio.CancelledError()

                        _rr_setattr(
                            act_dl3c, "_ert_drive_active_stream", _drive_inject_cancel
                        )
                        await act_dl3c._ert_driver_loop(
                            initial_iter=act_dl3c.ert_iterator
                        )
                        assert cancel_parked_resp.released is True
                        assert not any(
                            tc.get("wire_call_id") == "w_cancel_must_skip"
                            for tc in act_dl3c.decoder.pending_tool_calls
                        )
                    finally:
                        await act_dl3c.aclose_ert_resources()

                    # _is_ert_closing() skips drain
                    act_dl3._ert_closing = True
                    closing_resp = _RrQueuedErtResp("dl3_closing")
                    closing_resp.push(
                        _rr_make_ert_tool_frame("w_closing_skip", "echo cskip")
                    )
                    assert (
                        await act_dl3._drain_uncommitted_ert_stream_before_release(
                            closing_resp,
                            closing_resp.iter_chunks(),
                            reason="closing_test",
                        )
                        == 0
                    )
                    assert not any(
                        tc.get("wire_call_id") == "w_closing_skip"
                        for tc in act_dl3.decoder.pending_tool_calls
                    )
                finally:
                    await act_dl3.aclose_ert_resources()

                #     4) empty queue short-circuit & real step_timeout on never-returning custom async iterator with zero task leak
                act_dl4, _old_dl4 = _mk_cas_actor("dl4")
                try:
                    empty_q_resp = _RrQueuedErtResp("dl4_empty_q")
                    t0_empty = time.monotonic()
                    assert (
                        await act_dl4._drain_uncommitted_ert_stream_before_release(
                            empty_q_resp,
                            empty_q_resp.iter_chunks(),
                            reason="empty_q_shortcircuit",
                        )
                        == 0
                    )
                    assert (time.monotonic() - t0_empty) < 0.05

                    class _NeverReturningAsyncIter:
                        def __aiter__(self) -> _NeverReturningAsyncIter:
                            return self

                        async def __anext__(self) -> bytes:
                            await asyncio.Event().wait()
                            return b""

                    tasks_before = set(asyncio.all_tasks())
                    custom_resp = object()
                    assert (
                        await act_dl4._drain_uncommitted_ert_stream_before_release(
                            custom_resp,
                            _NeverReturningAsyncIter(),
                            reason="timeout_no_leak",
                        )
                        == 0
                    )
                    await asyncio.sleep(0)
                    leaked_tasks = [
                        t
                        for t in (set(asyncio.all_tasks()) - tasks_before)
                        if not t.done()
                    ]
                    assert not leaked_tasks, leaked_tasks
                finally:
                    await act_dl4.aclose_ert_resources()

                # (m) Uncommitted ERT drain edge cases (control frames, outbound flush, step cap, aclose, callback races):
                #     1) Empty all_chunks control frame (RemoteToolSessionComplete) wakes WAITING_TOOLS
                act_dm1, _old_dm1 = _mk_cas_actor("dm1")
                try:
                    act_dm1.run.execution_state = "WAITING_TOOLS"
                    act_dm1.tools_resumed_event.clear()
                    pb_b_m1 = _m_ve_gemini_common_protobuf._pb_bytes_field
                    sc_frame = _m_ve_gemini_common_protobuf._robin_pack_grpc_frames(
                        [pb_b_m1(3, b"")]
                    )
                    sc_resp = _RrQueuedErtResp("dm1_session_complete")
                    sc_resp.push(sc_frame)
                    rescued_sc = (
                        await act_dm1._drain_uncommitted_ert_stream_before_release(
                            sc_resp,
                            sc_resp.iter_chunks(),
                            reason="empty_chunks_session_complete",
                        )
                    )
                    assert rescued_sc == 1
                    assert act_dm1.decoder.ert_session_complete is True
                    assert act_dm1.run.execution_state == "RUNNING"
                    assert act_dm1.tools_resumed_event.is_set() is True
                finally:
                    await act_dm1.aclose_ert_resources()

                #     2) Next-tick unconditional outbound flush (no async_frames) & needs_async_poll prevents rollover livelock
                act_dm2, old_dm2 = _mk_cas_actor("dm2")
                try:
                    act_dm2.run.execution_state = "WAITING_TOOLS"
                    pb_b_m2 = _m_ve_gemini_common_protobuf._pb_bytes_field
                    confirm_m2 = _m_ve_gemini_common_protobuf._robin_pack_grpc_frames(
                        [
                            pb_b_m2(
                                2,
                                pb_b_m2(
                                    1,
                                    pb_b_m2(1, b"op_confirm_dm2")
                                    + pb_b_m2(2, b"confirm_action")
                                    + pb_b_m2(4, b"confirm_payload"),
                                ),
                            )
                        ]
                    )
                    dm2_resp = _RrQueuedErtResp("dm2_confirm")
                    dm2_resp.push(confirm_m2)
                    assert (
                        await act_dm2._drain_uncommitted_ert_stream_before_release(
                            dm2_resp,
                            dm2_resp.iter_chunks(),
                            reason="confirm_outbound_test",
                        )
                        == 1
                    )
                    assert len(act_dm2.decoder.pending_ert_outbound_frames) == 1
                    st_dm2 = _m_ve_gemini_robin_actor._RobinRunActor._ErtLoopState(
                        act_dm2.ert_iterator
                    )
                    st_dm2.use_ert_watchdog = False
                    # Even with watchdog=False & non-RUNNING state, pending_ert_outbound_frames forces needs_async_poll=True
                    wt_dm2 = act_dm2._ert_prepare_wait_and_rollover(
                        st_dm2,
                        now_mono=time.monotonic(),
                        has_unmatched_pq_tools=False,
                        ert_pending_tools=[],
                        ledger=None,
                    )
                    assert wt_dm2 is not None
                    flush_calls_dm2 = 0
                    orig_flush_dm2 = act_dm2.flush_pending_ert_outbound

                    async def _spy_flush_dm2() -> None:
                        nonlocal flush_calls_dm2
                        flush_calls_dm2 += 1
                        await orig_flush_dm2()

                    _rr_setattr(act_dm2, "flush_pending_ert_outbound", _spy_flush_dm2)
                    old_dm2.push(None)
                    try:
                        await act_dm2._ert_drive_active_stream(st_dm2)
                    except StopAsyncIteration:
                        pass
                    assert flush_calls_dm2 == 1
                    assert not act_dm2.decoder.pending_ert_outbound_frames
                    assert len(old_dm2.sent_frames) >= 1
                finally:
                    await act_dm2.aclose_ert_resources()

                #     3) held_resp + uncommitted_iter exception-path salvage in _cleanup_planned_rollover_state
                act_dm3, _old_dm3 = _mk_cas_actor("dm3")
                try:
                    held_only_resp = _RrQueuedErtResp("dm3_held_only")
                    held_only_resp.push(
                        _rr_make_ert_tool_frame("w_held_iter_salvage", "echo hi")
                    )
                    st_dm3 = _m_ve_gemini_robin_actor._RobinRunActor._ErtLoopState(
                        act_dm3.ert_iterator
                    )
                    st_dm3.uncommitted_holder[0] = held_only_resp
                    st_dm3.uncommitted_iter = held_only_resp.iter_chunks()
                    await act_dm3._cleanup_planned_rollover_state(
                        st_dm3, salvage_buffered=True
                    )
                    assert held_only_resp.released is True
                    assert st_dm3.uncommitted_holder[0] is None
                    assert st_dm3.uncommitted_iter is None
                    assert any(
                        tc.get("wire_call_id") == "w_held_iter_salvage"
                        for tc in act_dm3.decoder.pending_tool_calls
                    )
                finally:
                    await act_dm3.aclose_ert_resources()

                #     4) Real non-queue _RobinHTTP2Response step cap (0 blocking reader.read calls) & empty short-circuit
                act_dm4, _old_dm4 = _mk_cas_actor("dm4")
                try:

                    class _CountingBlockingReader(_rr_BlockingReader):
                        def __init__(self) -> None:
                            super().__init__()
                            self.read_calls: int = 0

                        async def read(self, n: int = 65536) -> bytes:
                            self.read_calls += 1
                            return await super().read(n)

                    rdr_dm4 = _CountingBlockingReader()
                    wtr_dm4 = _rr_FakeWriter()
                    frame_dm4 = _rr_make_ert_tool_frame("w_h2_nonq_1", "echo h2")
                    h2_nonq_resp = _m_ve_gemini_robin_h2_mux._RobinHTTP2Response(
                        200,
                        {},
                        cast(asyncio.StreamReader, rdr_dm4),
                        cast(asyncio.StreamWriter, wtr_dm4),
                        None,
                        3,
                        pending=[frame_dm4],
                        ended=False,
                    )
                    tasks_before_dm4 = set(asyncio.all_tasks())
                    rescued_h2 = (
                        await act_dm4._drain_uncommitted_ert_stream_before_release(
                            h2_nonq_resp,
                            h2_nonq_resp.content.iter_any(),
                            reason="nonq_h2_cap",
                        )
                    )
                    await asyncio.sleep(0)
                    assert rescued_h2 == 1
                    assert rdr_dm4.read_calls == 0
                    assert any(
                        tc.get("wire_call_id") == "w_h2_nonq_1"
                        for tc in act_dm4.decoder.pending_tool_calls
                    )
                    assert not [
                        t
                        for t in (set(asyncio.all_tasks()) - tasks_before_dm4)
                        if not t.done()
                    ]

                    rdr_empty_dm4 = _CountingBlockingReader()
                    h2_empty_resp = _m_ve_gemini_robin_h2_mux._RobinHTTP2Response(
                        200,
                        {},
                        cast(asyncio.StreamReader, rdr_empty_dm4),
                        cast(asyncio.StreamWriter, _rr_FakeWriter()),
                        None,
                        5,
                        pending=[],
                        ended=False,
                    )
                    assert (
                        await act_dm4._drain_uncommitted_ert_stream_before_release(
                            h2_empty_resp,
                            h2_empty_resp.content.iter_any(),
                            reason="nonq_h2_empty",
                        )
                        == 0
                    )
                    assert rdr_empty_dm4.read_calls == 0
                finally:
                    await act_dm4.aclose_ert_resources()

                #     5) Suspended real asyncgen aclose() on early exit, outer cancel, and blocking aclose() timeout
                act_dm5, _old_dm5 = _mk_cas_actor("dm5")
                try:
                    # 5a: early exit triggers asyncgen finally
                    ag_closed_early = False

                    async def _ag_early():
                        nonlocal ag_closed_early
                        try:
                            yield _rr_make_ert_tool_frame("w_ag_early", "echo e")
                            await asyncio.Event().wait()
                        finally:
                            ag_closed_early = True

                    assert (
                        await act_dm5._drain_uncommitted_ert_stream_before_release(
                            object(), _ag_early(), reason="ag_early_exit"
                        )
                        == 1
                    )
                    assert ag_closed_early is True

                    # 5b: outer cancel triggers asyncgen finally and re-raises CancelledError
                    ag_closed_cancel = False
                    ag_second_wait_entered = asyncio.Event()

                    async def _ag_cancel():
                        nonlocal ag_closed_cancel
                        try:
                            yield _rr_make_ert_tool_frame("w_ag_cancel", "echo c")
                            ag_second_wait_entered.set()
                            await asyncio.Event().wait()
                        finally:
                            ag_closed_cancel = True

                    cancel_task = asyncio.create_task(
                        act_dm5._drain_uncommitted_ert_stream_before_release(
                            object(), _ag_cancel(), reason="ag_outer_cancel"
                        )
                    )
                    await ag_second_wait_entered.wait()
                    cancel_task.cancel()
                    cancelled_propagated = False
                    try:
                        await cancel_task
                    except asyncio.CancelledError:
                        cancelled_propagated = True
                    assert cancelled_propagated is True
                    assert ag_closed_cancel is True

                    # 5c: blocking aclose() exits bounded with zero task leak
                    tasks_before_dm5c = set(asyncio.all_tasks())
                    release_ag_5c_close = asyncio.Event()
                    aclose_5c_entered = False

                    class _BlockingAcloseIter:
                        def __init__(self) -> None:
                            self._step = 0

                        def __aiter__(self) -> _BlockingAcloseIter:
                            return self

                        async def __anext__(self) -> bytes:
                            if self._step == 0:
                                self._step = 1
                                return _rr_make_ert_tool_frame("w_ag_blk", "echo b")
                            await asyncio.Event().wait()
                            return b""

                        async def aclose(self) -> None:
                            nonlocal aclose_5c_entered
                            aclose_5c_entered = True
                            await release_ag_5c_close.wait()

                    ag_5c_inst = _BlockingAcloseIter()
                    t0_5c = time.monotonic()
                    assert (
                        await act_dm5._drain_uncommitted_ert_stream_before_release(
                            object(),
                            ag_5c_inst,
                            reason="ag_blocking_aclose",
                        )
                        == 1
                    )
                    assert aclose_5c_entered is True
                    assert (time.monotonic() - t0_5c) < 0.5
                    await asyncio.sleep(0)
                    assert not [
                        t
                        for t in (set(asyncio.all_tasks()) - tasks_before_dm5c)
                        if not t.done()
                    ]
                    release_ag_5c_close.set()
                finally:
                    await act_dm5.aclose_ert_resources()

                #     6) Active planned_rollover_task callback race (TimeoutError & same-tick CancelledError)
                act_dm6, _old_dm6 = _mk_cas_actor("dm6")
                try:
                    # 6a: TimeoutError race with real _start_planned_ert_rollover_task callback
                    race_resp_6a = _RrQueuedErtResp("dm6_timeout_race")
                    race_resp_6a.push(
                        _rr_make_ert_tool_frame("w_timeout_race_6a", "echo tr")
                    )
                    race_6a_release = asyncio.Event()

                    async def _prep_race_6a(
                        *_args: object, **_kwargs: object
                    ) -> tuple[object | None, object | None, dict[str, object]]:
                        await race_6a_release.wait()
                        return race_resp_6a, race_resp_6a.iter_chunks(), {}

                    _rr_setattr(act_dm6, "_prepare_ert_rollover_stream", _prep_race_6a)
                    tasks_before_6a = set(asyncio.all_tasks())
                    own_6a: dict[str, bool] = {"driver_exited": False}
                    pr_task_6a, _st_6a, task_own_6a, _fg_6a = (
                        act_dm6._start_planned_ert_rollover_task(
                            rollover_ownership=own_6a
                        )
                    )
                    orig_wait_for_6a = asyncio.wait_for

                    async def _wait_for_race_6a(
                        fut: object, *args: object, **kwargs: object
                    ) -> object:
                        if fut is pr_task_6a:
                            # Complete pr_task_6a in the same tick as TimeoutError
                            race_6a_release.set()
                            await asyncio.sleep(0)
                            raise asyncio.TimeoutError()
                        t_opt = args[0] if args else kwargs.get("timeout")
                        return await orig_wait_for_6a(
                            cast(Awaitable[object], fut),
                            timeout=cast(float | None, t_opt),
                        )

                    _rr_setattr(asyncio, "wait_for", _wait_for_race_6a)
                    try:
                        (
                            r_6a,
                            it_6a,
                            err_6a,
                        ) = await act_dm6._await_planned_ert_rollover_result(
                            pr_task_6a, task_ownership=task_own_6a
                        )
                    finally:
                        _rr_setattr(asyncio, "wait_for", orig_wait_for_6a)
                    await asyncio.sleep(0.02)
                    assert r_6a is None and it_6a is None
                    assert err_6a.get("error_kind") == "open_timeout"
                    assert task_own_6a["claimed"] is True
                    assert race_resp_6a.released is True
                    assert any(
                        tc.get("wire_call_id") == "w_timeout_race_6a"
                        for tc in act_dm6.decoder.pending_tool_calls
                    )
                    assert not [
                        t
                        for t in _m_ve_gemini_robin_actor._RobinRunActor._LIVE_ERT_CLEANUP_TASKS
                        if not t.done()
                    ]
                    assert not [
                        t
                        for t in (set(asyncio.all_tasks()) - tasks_before_6a)
                        if not t.done()
                    ]

                    # 6b: same-tick CancelledError interrupting _cleanup_planned_rollover_state while t completes
                    race_resp_6b = _RrQueuedErtResp("dm6_cancel_race")
                    prep_6b_entered = asyncio.Event()

                    async def _prep_race_6b(
                        *_args: object, **_kwargs: object
                    ) -> tuple[object | None, object | None, dict[str, object]]:
                        prep_6b_entered.set()
                        try:
                            await asyncio.sleep(10.0)
                        except asyncio.CancelledError:
                            return race_resp_6b, race_resp_6b.iter_chunks(), {}
                        return None, None, {}

                    _rr_setattr(act_dm6, "_prepare_ert_rollover_stream", _prep_race_6b)
                    tasks_before_6b = set(asyncio.all_tasks())
                    st_dm6b = _m_ve_gemini_robin_actor._RobinRunActor._ErtLoopState(
                        act_dm6.ert_iterator
                    )
                    (
                        st_dm6b.planned_rollover_task,
                        st_dm6b.planned_rollover_started_mono,
                        st_dm6b.planned_rollover_task_ownership,
                        st_dm6b.planned_rollover_from_gen,
                    ) = act_dm6._start_planned_ert_rollover_task(
                        rollover_ownership=st_dm6b.rollover_ownership
                    )
                    await prep_6b_entered.wait()
                    cleanup_task_6b = asyncio.create_task(
                        act_dm6._cleanup_planned_rollover_state(
                            st_dm6b, salvage_buffered=True
                        )
                    )
                    await asyncio.sleep(0)
                    cleanup_task_6b.cancel()
                    try:
                        await cleanup_task_6b
                    except asyncio.CancelledError:
                        pass
                    await asyncio.sleep(0.02)
                    assert race_resp_6b.released is True
                    assert not [
                        t
                        for t in _m_ve_gemini_robin_actor._RobinRunActor._LIVE_ERT_CLEANUP_TASKS
                        if not t.done()
                    ]
                    assert not [
                        t
                        for t in (set(asyncio.all_tasks()) - tasks_before_6b)
                        if not t.done()
                    ]

                    # 6c: _cleanup_planned_rollover_state(salvage_buffered=False) same-tick completion releases exactly once
                    fg_release_calls_6c = 0
                    bg_schedule_calls_6c = 0
                    race_resp_6c = _RrQueuedErtResp("dm6_no_double_release")
                    orig_fg_rel_6c = act_dm6._release_uncommitted_ert_resp
                    orig_bg_sched_6c = act_dm6._schedule_ert_response_release

                    async def _spy_fg_rel_6c(resp_arg: object | None) -> None:
                        nonlocal fg_release_calls_6c
                        if resp_arg is race_resp_6c:
                            fg_release_calls_6c += 1
                        await orig_fg_rel_6c(resp_arg)

                    def _spy_bg_sched_6c(resp_arg, *, reset: bool = True) -> None:
                        nonlocal bg_schedule_calls_6c
                        if resp_arg is race_resp_6c:
                            bg_schedule_calls_6c += 1
                        orig_bg_sched_6c(resp_arg, reset=reset)

                    _rr_setattr(
                        act_dm6, "_release_uncommitted_ert_resp", _spy_fg_rel_6c
                    )
                    _rr_setattr(
                        act_dm6, "_schedule_ert_response_release", _spy_bg_sched_6c
                    )
                    prep_6c_entered = asyncio.Event()

                    async def _prep_race_6c(
                        *_args: object, **_kwargs: object
                    ) -> tuple[object | None, object | None, dict[str, object]]:
                        prep_6c_entered.set()
                        try:
                            await asyncio.sleep(10.0)
                        except asyncio.CancelledError:
                            return race_resp_6c, race_resp_6c.iter_chunks(), {}
                        return None, None, {}

                    _rr_setattr(act_dm6, "_prepare_ert_rollover_stream", _prep_race_6c)
                    tasks_before_6c = set(asyncio.all_tasks())
                    st_dm6c = _m_ve_gemini_robin_actor._RobinRunActor._ErtLoopState(
                        act_dm6.ert_iterator
                    )
                    (
                        st_dm6c.planned_rollover_task,
                        st_dm6c.planned_rollover_started_mono,
                        st_dm6c.planned_rollover_task_ownership,
                        st_dm6c.planned_rollover_from_gen,
                    ) = act_dm6._start_planned_ert_rollover_task(
                        rollover_ownership=st_dm6c.rollover_ownership
                    )
                    await prep_6c_entered.wait()
                    await act_dm6._cleanup_planned_rollover_state(
                        st_dm6c, salvage_buffered=False
                    )
                    await asyncio.sleep(0.02)
                    assert race_resp_6c.released is True
                    assert fg_release_calls_6c == 1
                    assert bg_schedule_calls_6c == 0
                    assert not [
                        t
                        for t in _m_ve_gemini_robin_actor._RobinRunActor._LIVE_ERT_CLEANUP_TASKS
                        if not t.done()
                    ]
                    assert not [
                        t
                        for t in (set(asyncio.all_tasks()) - tasks_before_6c)
                        if not t.done()
                    ]

                    # 7a: non-closing terminal_or_handover (pending_internal_veh_steer=True) still salvages buffered frame
                    act_dm7, _old_dm7 = _mk_cas_actor("dm7")
                    try:
                        act_dm7._ert_closing = False
                        act_dm7.pending_internal_veh_steer = True
                        steer_term_resp = _RrQueuedErtResp("dm7_steer_term")
                        steer_term_resp.push(
                            _rr_make_ert_tool_frame("w_steer_term_salvage", "echo st")
                        )
                        holder_dm7: list[object | None] = [steer_term_resp]
                        (
                            act_7_res,
                            _it_7,
                            _nt_7,
                            _wr_7,
                            _rt_7,
                        ) = await act_dm7._commit_planned_ert_rollover(
                            pr_resp=steer_term_resp,
                            pr_iter=steer_term_resp.iter_chunks(),
                            cur_iter=act_dm7.ert_iterator,
                            next_ert_task=None,
                            old_stream_invalid=False,
                            old_invalid_is_desync=False,
                            wakeup_reconnect=False,
                            planned_rollover_started_mono=time.monotonic() - 0.02,
                            uncommitted_holder=holder_dm7,
                        )
                        assert act_7_res == "continue"
                        assert steer_term_resp.released is True
                        assert any(
                            tc.get("wire_call_id") == "w_steer_term_salvage"
                            for tc in act_dm7.decoder.pending_tool_calls
                        )

                        # 7b: valid leading frame + corrupted trailing header (flag=0x7F) salvages leading frame
                        corrupt_tail_resp = _RrQueuedErtResp("dm7_corrupt_tail")
                        corrupt_tail_resp.push(
                            _rr_make_ert_tool_frame("w_corrupt_tail_ok", "echo ok")
                            + b"\x7f\x00\x00\x00\x04abcd"
                        )
                        rescued_7b = (
                            await act_dm7._drain_uncommitted_ert_stream_before_release(
                                corrupt_tail_resp,
                                corrupt_tail_resp.iter_chunks(),
                                reason="corrupt_tail_salvage",
                            )
                        )
                        assert rescued_7b == 1
                        assert any(
                            tc.get("wire_call_id") == "w_corrupt_tail_ok"
                            for tc in act_dm7.decoder.pending_tool_calls
                        )

                        # 7c: pre-existing ert_session_complete=True does not re-trigger wakeup on connect_ack-only drain
                        act_dm7.decoder.ert_session_complete = True
                        act_dm7.run.execution_state = "WAITING_TOOLS"
                        wakeup_calls_7c = 0
                        orig_wakeup_7c = act_dm7._handle_ert_session_complete_wakeup

                        def _spy_wakeup_7c() -> None:
                            nonlocal wakeup_calls_7c
                            wakeup_calls_7c += 1
                            orig_wakeup_7c()

                        _rr_setattr(
                            act_dm7,
                            "_handle_ert_session_complete_wakeup",
                            _spy_wakeup_7c,
                        )
                        ack_only_resp = _RrQueuedErtResp("dm7_ack_only")
                        ack_only_resp.push(_rr_make_ert_connect_ack_frame())
                        rescued_7c = (
                            await act_dm7._drain_uncommitted_ert_stream_before_release(
                                ack_only_resp,
                                ack_only_resp.iter_chunks(),
                                reason="no_dup_session_complete_wakeup",
                            )
                        )
                        assert rescued_7c == 1
                        assert wakeup_calls_7c == 0
                    finally:
                        await act_dm7.aclose_ert_resources()
                finally:
                    await act_dm6.aclose_ert_resources()
            finally:
                b2_release.set()
                if actor_a is not None:
                    await actor_a.aclose_ert_resources()
                if actor_b1 is not None:
                    await actor_b1.aclose_ert_resources()
                if actor_b is not None:
                    await actor_b.aclose_ert_resources()
                _ve_patch_global("_GEMINI_DEBUG_DIR_PATH", orig_dbg_path)
                _ve_patch_global("GEMINI_ERT_ROLLOVER_SECONDS", orig_rollover_s)
                _ve_patch_global("_ERT_POLL_TIMEOUT_SECONDS", orig_poll_s)
                _ve_patch_global(
                    "_ROBIN_MUX_FAST_RELEASE_TIMEOUT_SECONDS", orig_fast_rel
                )
                _ve_patch_global(
                    "_ROBIN_ERT_CONNECT_BACKOFF_BASE_SECONDS", orig_backoff_base
                )
                _ve_patch_global(
                    "_robin_open_execute_remote_tools_stream", orig_open_ert
                )
                if orig_dbg_env is None:
                    os.environ.pop("VE_GEMINI_LOG_DEBUG", None)
                else:
                    os.environ["VE_GEMINI_LOG_DEBUG"] = orig_dbg_env
                _rr_cleanup_global_robin_state()

    _rr_run_async_with_task_guard(
        _run(),
        test_id="test_ert_planned_rollover_failure_backoff_and_cas_safety",
    )

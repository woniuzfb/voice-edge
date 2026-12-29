"""Deterministic offline tests for HTTP/2 PING liveness probing and ERT wakeup reconnect."""

from __future__ import annotations

import asyncio
import time
from typing import Literal, cast

import aiohttp
import h2.connection
import h2.events

import ve.gemini.common.protobuf as _m_ve_gemini_common_protobuf
import ve.gemini.robin.actor as _m_ve_gemini_robin_actor
import ve.gemini.robin.h2_mux as _m_ve_gemini_robin_h2_mux
import ve.gemini.robin.projectors as _m_ve_gemini_robin_projectors
import ve.gemini.robin.stream_decoder as _m_ve_gemini_robin_stream_decoder
import ve.gemini.robin.tool_ledger as _m_ve_gemini_robin_tool_ledger
from ve.core.paths import _ve_get_global, _ve_patch_global
from ve.testing.registry import selftest

_EPL_WORKSPACE = "/w/workspace"


class _EPL_FakeH2Writer:
    """In-memory StreamWriter feeding bytes to an H2 server peer callback."""

    def __init__(self, on_write: object) -> None:
        self._on_write = on_write
        self.closed = False

    def write(self, data: bytes) -> None:
        if callable(self._on_write):
            self._on_write(bytes(data))

    async def drain(self) -> None:
        await asyncio.sleep(0)

    def close(self) -> None:
        self.closed = True


def _epl_make_h2_mux_pair(
    *,
    mode: str,
) -> tuple[
    _m_ve_gemini_robin_h2_mux._RobinHTTP2Mux,
    asyncio.StreamReader,
    h2.connection.H2Connection,
    asyncio.Event,
]:
    """Create a real _RobinHTTP2Mux paired with a real server-side H2Connection."""
    from h2.config import H2Configuration

    client_reader = asyncio.StreamReader()
    server_conn = h2.connection.H2Connection(config=H2Configuration(client_side=False))
    server_conn.initiate_connection()
    client_reader.feed_data(server_conn.data_to_send())
    ping_seen = asyncio.Event()

    def _on_client_write(raw: bytes) -> None:
        if not raw:
            return
        events = server_conn.receive_data(raw)
        for ev in events:
            if isinstance(ev, h2.events.PingReceived):
                ping_seen.set()
                if mode == "ack":
                    out = server_conn.data_to_send()
                    if out:
                        client_reader.feed_data(out)
                elif mode == "goaway":
                    _ = server_conn.data_to_send()
                    server_conn.close_connection()
                    out = server_conn.data_to_send()
                    if out:
                        client_reader.feed_data(out)
                elif mode == "eof":
                    client_reader.feed_eof()
                elif mode == "blackhole":
                    _ = server_conn.data_to_send()
        if mode == "ack":
            out = server_conn.data_to_send()
            if out:
                client_reader.feed_data(out)

    client_writer = _EPL_FakeH2Writer(_on_client_write)
    client_conn = h2.connection.H2Connection(config=H2Configuration(client_side=True))
    client_conn.initiate_connection()
    client_writer.write(client_conn.data_to_send())
    mux = _m_ve_gemini_robin_h2_mux._RobinHTTP2Mux(
        host="selftest.robin.local",
        reader=client_reader,
        writer=cast(asyncio.StreamWriter, client_writer),
        conn=client_conn,
        pool_key=None,
    )
    return mux, client_reader, server_conn, ping_seen


def _epl_build_ert_tool_frame(call_id: bytes) -> bytes:
    """Build a valid packed gRPC ExecuteRemoteTools tool-call frame."""
    pb_b = _m_ve_gemini_common_protobuf._pb_bytes_field
    arg_entry = pb_b(1, b"AbsolutePath") + pb_b(
        2, pb_b(3, f"{_EPL_WORKSPACE}/sample.py".encode("utf-8"))
    )
    fc_pb = (
        pb_b(1, b"client:view_file") + pb_b(2, call_id) + pb_b(3, pb_b(1, arg_entry))
    )
    return _m_ve_gemini_common_protobuf._robin_pack_grpc_frames(
        [pb_b(2, pb_b(1, fc_pb))]
    )


def _epl_make_actor(
    *,
    run_id: str,
    ert_resp: object,
    ert_iter: object,
) -> _m_ve_gemini_robin_actor._RobinRunActor:
    class _FakeSess:
        closed = False

        async def close(self) -> None:
            self.closed = True

    run = _m_ve_gemini_robin_projectors._RobinRunState(
        run_id=run_id,
        session_key=f"sk_{run_id}",
        client_session_id=f"sid_{run_id}",
        principal_id="cred_epl_01",
        execution_state="RUNNING",
        attachment_state="STREAMING",
        conversation_id=f"c_{run_id}",
        request_id=f"r_{run_id}",
    )
    tools: list[dict[str, object]] = [
        {
            "type": "function",
            "function": {
                "name": "read",
                "description": "Read file",
                "parameters": {
                    "type": "object",
                    "properties": {"file_path": {"type": "string"}},
                },
            },
        }
    ]
    run.tool_ledger = _m_ve_gemini_robin_tool_ledger._RobinToolLedger(
        run_id, tools, connected_folders=[_EPL_WORKSPACE]
    )
    dec = _m_ve_gemini_robin_stream_decoder._RobinStreamDecoder(
        f"chatcmpl-{run_id}", 1700000000, "gemini-3-pro", run=run
    )
    dec.conversation_id = f"c_{run_id}"
    dec.request_id = f"r_{run_id}"
    return _m_ve_gemini_robin_actor._RobinRunActor(
        session_id=f"sid_{run_id}",
        session_key=f"sk_{run_id}",
        boot_key=f"bk_{run_id}",
        full_key=f"fk_{run_id}",
        http_session=cast(aiohttp.ClientSession, _FakeSess()),
        response=object(),
        iterator=None,
        decoder=dec,
        run=run,
        conversation_id=f"c_{run_id}",
        request_id=f"r_{run_id}",
        access_token="tok_epl_01",
        ert_response=ert_resp,
        ert_iterator=ert_iter,
    )


@selftest("gemini.robin", inline=True)
def test_robin_h2_mux_ping_ack_timeout_and_terminated() -> None:
    """BUG_REPRO: _RobinHTTP2Mux.ping handles PingAckReceived, GOAWAY, silent EOF, and timeout->draining cleanly."""

    async def _scenario() -> None:
        # 1. Peer replies with PING ACK -> returns True, mux stays ACTIVE, _pending_pings cleared
        mux_ack, _, _, ping_seen_ack = _epl_make_h2_mux_pair(mode="ack")
        try:
            ok = await mux_ack.ping(timeout_s=0.5)
            assert ok is True
            assert ping_seen_ack.is_set()
            assert mux_ack.closed is False
            assert mux_ack.draining is False
            assert not mux_ack._pending_pings
        finally:
            mux_ack.close_nowait()
            await asyncio.gather(mux_ack._reader_task, return_exceptions=True)

        # 2. Peer sends GOAWAY (ConnectionTerminated) -> returns False immediately
        mux_go, _, _, ping_seen_go = _epl_make_h2_mux_pair(mode="goaway")
        try:
            t0 = time.monotonic()
            ok_go = await mux_go.ping(timeout_s=0.5)
            assert ok_go is False
            assert ping_seen_go.is_set()
            assert (time.monotonic() - t0) < 0.3
            assert mux_go.closed is True
            assert not mux_go._pending_pings
        finally:
            mux_go.close_nowait()
            await asyncio.gather(mux_go._reader_task, return_exceptions=True)

        # 3. Peer closes with silent EOF -> _read_loop finally wakes pending ping with False
        mux_eof, _, _, ping_seen_eof = _epl_make_h2_mux_pair(mode="eof")
        try:
            t0 = time.monotonic()
            ok_eof = await mux_eof.ping(timeout_s=0.5)
            assert ok_eof is False
            assert ping_seen_eof.is_set()
            assert (time.monotonic() - t0) < 0.3
            assert mux_eof.closed is True
            assert not mux_eof._pending_pings
        finally:
            mux_eof.close_nowait()
            await asyncio.gather(mux_eof._reader_task, return_exceptions=True)

        # 4. Blackhole peer drops PING -> two-stage debounce: 1st timeout is transient_timeout (no draining),
        # 2nd consecutive timeout enters draining (not closed while stream active), then closes on last stream release.
        mux_bh, _, _, ping_seen_bh = _epl_make_h2_mux_pair(mode="blackhole")
        try:
            hdr_ready_bh: asyncio.Future[bool] = (
                asyncio.get_running_loop().create_future()
            )
            hdr_ready_bh.set_result(True)
            mux_bh.streams[1] = _m_ve_gemini_robin_h2_mux._RobinHTTP2StreamState(
                stream_id=1,
                status=200,
                headers={":status": "200"},
                queue=asyncio.Queue(),
                headers_ready=hdr_ready_bh,
                ended_event=asyncio.Event(),
            )
            st1 = await mux_bh.ping_status(timeout_s=0.08)
            assert st1 == "transient_timeout"
            assert ping_seen_bh.is_set()
            assert mux_bh.draining is False and mux_bh.closed is False
            assert not mux_bh._pending_pings
            st2 = await mux_bh.ping_status(timeout_s=0.08)
            assert st2 == "dead"
            assert mux_bh.draining is True and mux_bh.closed is False
            assert not mux_bh._pending_pings
            await mux_bh.release_stream(1, reset=False)
            assert mux_bh.closed is True
        finally:
            mux_bh.close_nowait()
            await asyncio.gather(mux_bh._reader_task, return_exceptions=True)

    asyncio.run(_scenario())


@selftest("gemini.robin", inline=True)
def test_robin_ert_wakeup_ping_alive_preserves_stream_and_dead_reconnects() -> None:
    """BUG_REPRO: _ert_driver_loop preserves healthy PING-alive streams, cancels PING on frame arrival, and reconnects on PING failure or dead stream."""
    orig_open_ert = _ve_get_global("_robin_open_execute_remote_tools_stream")
    orig_dbg = _ve_get_global("_gemini_debug_log_event")
    orig_poll = _ve_get_global("_ERT_POLL_TIMEOUT_SECONDS")

    async def _scenario() -> None:
        dbg_events: list[tuple[str, dict[str, object]]] = []

        def _capture_dbg(
            _sid: str, name: str, payload: dict[str, object] | None = None
        ) -> None:
            dbg_events.append((name, dict(payload or {})))

        _ve_patch_global("_gemini_debug_log_event", _capture_dbg)
        _ve_patch_global("_ERT_POLL_TIMEOUT_SECONDS", 0.02)

        # --- Case A: ping() -> True preserves stream, keeps step_unmatched_pq_tool_monotonic for cooldown reprobe,
        #             delayed ERT frame arrives cleanly, and later partial-frame timeout still reconnects ---
        class _AliveMux:
            conn = None
            closed = False
            draining = False

            def __init__(self) -> None:
                self.ping_calls = 0

            async def ping(self, *, timeout_s: float | None = None) -> bool:
                _ = timeout_s
                self.ping_calls += 1
                return True

            async def release_stream(
                self, stream_id: int, *, reset: bool = False
            ) -> None:
                _ = (stream_id, reset)

        alive_mux = _AliveMux()
        st_a = _m_ve_gemini_robin_h2_mux._RobinHTTP2StreamState(
            stream_id=201,
            status=200,
            headers={":status": "200"},
            queue=asyncio.Queue(),
            headers_ready=asyncio.get_running_loop().create_future(),
            ended_event=asyncio.Event(),
        )
        resp_a = _m_ve_gemini_robin_h2_mux._RobinMuxResponse(
            cast(_m_ve_gemini_robin_h2_mux._RobinHTTP2Mux, alive_mux), st_a
        )
        resp_a.keep_open = True
        iter_a = resp_a.content.iter_any()
        actor_a = _epl_make_actor(run_id="epl_case_a", ert_resp=resp_a, ert_iter=iter_a)
        actor_a.decoder.step_announced_count = 1
        actor_a.decoder.step_ert_received_count = 0
        actor_a.decoder.step_unmatched_pq_tool_monotonic = time.monotonic() - 10.0

        connect_a_calls: list[object] = []
        partial_reconnected = asyncio.Event()

        async def _fake_open_a(
            *_args: object, **kwargs: object
        ) -> tuple[object, object]:
            connect_a_calls.append(kwargs.get("avoid_mux"))
            partial_reconnected.set()
            actor_a._ert_closing = True
            return None, None

        _ve_patch_global("_robin_open_execute_remote_tools_stream", _fake_open_a)
        task_a = asyncio.create_task(actor_a._ert_driver_loop(iter_a))
        try:
            for _ in range(30):
                if alive_mux.ping_calls > 0:
                    break
                await asyncio.sleep(0.01)
            assert alive_mux.ping_calls == 1
            assert connect_a_calls == []
            assert actor_a.decoder.step_ert_wakeup_done is False
            assert actor_a.decoder.step_unmatched_pq_tool_monotonic > 0.0
            assert actor_a._ert_last_ping_alive_monotonic > 0.0
            assert any(name == "ert_ping_alive" for name, _ in dbg_events)

            # Rewind ping-alive cooldown -> triggers a second PING reprobe on the same step
            actor_a._ert_last_ping_alive_monotonic = (
                time.monotonic()
                - float(_ve_get_global("_ROBIN_ERT_PING_REPROBE_INTERVAL_SECONDS"))
                - 0.1
            )
            for _ in range(30):
                if alive_mux.ping_calls >= 2:
                    break
                await asyncio.sleep(0.01)
            assert alive_mux.ping_calls >= 2
            assert connect_a_calls == []

            # Delayed tool frame arrives on the preserved stream
            st_a.queue.put_nowait(_epl_build_ert_tool_frame(b"call_epl_delayed_1"))
            q_item = await asyncio.wait_for(actor_a.mux_queue.get(), timeout=1.0)
            assert q_item[0] == "ert_chunks"
            assert connect_a_calls == []

            # Clear pending tool and inject timed-out partial frame via real timestamps -> triggers ert_partial_frame_timeout
            actor_a.decoder.pending_tool_calls.clear()
            actor_a.decoder._ert_buf.extend(b"\x00\x00\x00\x00\x10abc")
            actor_a.decoder.last_ert_inbound_monotonic = time.monotonic() - 15.0
            actor_a.decoder._ert_partial_since_monotonic = time.monotonic() - 15.0
            await asyncio.wait_for(partial_reconnected.wait(), timeout=1.0)
            await asyncio.wait_for(task_a, timeout=1.0)
            assert len(connect_a_calls) == 1
            assert any(
                name == "ert_wakeup_reconnect"
                and payload.get("reason") == "ert_partial_frame_timeout"
                for name, payload in dbg_events
            )
        finally:
            actor_a._ert_closing = True
            st_a.queue.put_nowait(None)
            if not task_a.done():
                task_a.cancel()
                await asyncio.gather(task_a, return_exceptions=True)

        # --- Case B: ERT frame arrives while PING is pending -> cancels ping_task, zero dropped frame ---
        ping_started_b = asyncio.Event()
        ping_cancelled_b = asyncio.Event()

        class _SlowPingMux:
            conn = None
            closed = False
            draining = False

            async def ping(self, *, timeout_s: float | None = None) -> bool:
                _ = timeout_s
                ping_started_b.set()
                try:
                    await asyncio.sleep(5.0)
                    return False
                except asyncio.CancelledError:
                    ping_cancelled_b.set()
                    raise

            async def release_stream(
                self, stream_id: int, *, reset: bool = False
            ) -> None:
                _ = (stream_id, reset)

        st_b = _m_ve_gemini_robin_h2_mux._RobinHTTP2StreamState(
            stream_id=202,
            status=200,
            headers={":status": "200"},
            queue=asyncio.Queue(),
            headers_ready=asyncio.get_running_loop().create_future(),
            ended_event=asyncio.Event(),
        )
        resp_b = _m_ve_gemini_robin_h2_mux._RobinMuxResponse(
            cast(_m_ve_gemini_robin_h2_mux._RobinHTTP2Mux, _SlowPingMux()), st_b
        )
        resp_b.keep_open = True
        iter_b = resp_b.content.iter_any()
        actor_b = _epl_make_actor(run_id="epl_case_b", ert_resp=resp_b, ert_iter=iter_b)
        actor_b.decoder.step_announced_count = 1
        actor_b.decoder.step_ert_received_count = 0
        actor_b.decoder.step_unmatched_pq_tool_monotonic = time.monotonic() - 10.0

        connect_b_calls = 0

        async def _fake_open_b(
            *_args: object, **_kwargs: object
        ) -> tuple[object, object]:
            nonlocal connect_b_calls
            connect_b_calls += 1
            return None, None

        _ve_patch_global("_robin_open_execute_remote_tools_stream", _fake_open_b)
        task_b = asyncio.create_task(actor_b._ert_driver_loop(iter_b))
        try:
            await asyncio.wait_for(ping_started_b.wait(), timeout=1.0)
            st_b.queue.put_nowait(_epl_build_ert_tool_frame(b"call_epl_race_win"))
            q_item_b = await asyncio.wait_for(actor_b.mux_queue.get(), timeout=1.0)
            assert q_item_b[0] == "ert_chunks"
            await asyncio.wait_for(ping_cancelled_b.wait(), timeout=1.0)
            assert connect_b_calls == 0
        finally:
            actor_b._ert_closing = True
            st_b.queue.put_nowait(None)
            if not task_b.done():
                task_b.cancel()
                await asyncio.gather(task_b, return_exceptions=True)

        # --- Case C: ping() -> False triggers ert_ping_failed and passes dead_ert_mux as avoid_mux ---
        class _DeadPingMux:
            conn = None
            closed = False
            draining = False

            async def ping(self, *, timeout_s: float | None = None) -> bool:
                _ = timeout_s
                return False

            async def release_stream(
                self, stream_id: int, *, reset: bool = False
            ) -> None:
                _ = (stream_id, reset)

        dead_mux_c = _DeadPingMux()
        st_c = _m_ve_gemini_robin_h2_mux._RobinHTTP2StreamState(
            stream_id=203,
            status=200,
            headers={":status": "200"},
            queue=asyncio.Queue(),
            headers_ready=asyncio.get_running_loop().create_future(),
            ended_event=asyncio.Event(),
        )
        resp_c = _m_ve_gemini_robin_h2_mux._RobinMuxResponse(
            cast(_m_ve_gemini_robin_h2_mux._RobinHTTP2Mux, dead_mux_c), st_c
        )
        resp_c.keep_open = True
        iter_c = resp_c.content.iter_any()
        actor_c = _epl_make_actor(run_id="epl_case_c", ert_resp=resp_c, ert_iter=iter_c)
        actor_c.decoder.step_announced_count = 1
        actor_c.decoder.step_ert_received_count = 0
        actor_c.decoder.step_unmatched_pq_tool_monotonic = time.monotonic() - 10.0

        avoid_mux_c: list[object] = []

        async def _fake_open_c(
            *_args: object, **kwargs: object
        ) -> tuple[object, object]:
            avoid_mux_c.append(kwargs.get("avoid_mux"))
            actor_c._ert_closing = True
            return None, None

        _ve_patch_global("_robin_open_execute_remote_tools_stream", _fake_open_c)
        task_c = asyncio.create_task(actor_c._ert_driver_loop(iter_c))
        try:
            await asyncio.wait_for(task_c, timeout=1.0)
            assert avoid_mux_c == [dead_mux_c]
            assert any(
                name == "ert_wakeup_reconnect"
                and payload.get("reason") == "ert_ping_failed"
                for name, payload in dbg_events
            )
        finally:
            actor_c._ert_closing = True
            st_c.queue.put_nowait(None)
            if not task_c.done():
                task_c.cancel()
                await asyncio.gather(task_c, return_exceptions=True)

        # --- Case D: Single stream closed while shared mux healthy -> reconnects with avoid_mux=None ---
        healthy_shared_mux = _AliveMux()
        st_d = _m_ve_gemini_robin_h2_mux._RobinHTTP2StreamState(
            stream_id=204,
            status=200,
            headers={":status": "200"},
            queue=asyncio.Queue(),
            headers_ready=asyncio.get_running_loop().create_future(),
            ended_event=asyncio.Event(),
            closed=True,
        )
        resp_d = _m_ve_gemini_robin_h2_mux._RobinMuxResponse(
            cast(_m_ve_gemini_robin_h2_mux._RobinHTTP2Mux, healthy_shared_mux), st_d
        )
        resp_d.keep_open = True
        iter_d = resp_d.content.iter_any()
        actor_d = _epl_make_actor(run_id="epl_case_d", ert_resp=resp_d, ert_iter=iter_d)
        actor_d.decoder.step_announced_count = 1
        actor_d.decoder.step_ert_received_count = 0
        actor_d.decoder.step_unmatched_pq_tool_monotonic = time.monotonic() - 10.0

        avoid_mux_d: list[object] = []

        async def _fake_open_d(
            *_args: object, **kwargs: object
        ) -> tuple[object, object]:
            avoid_mux_d.append(kwargs.get("avoid_mux"))
            actor_d._ert_closing = True
            return None, None

        _ve_patch_global("_robin_open_execute_remote_tools_stream", _fake_open_d)
        task_d = asyncio.create_task(actor_d._ert_driver_loop(iter_d))
        try:
            await asyncio.wait_for(task_d, timeout=1.0)
            assert avoid_mux_d == [None]
        finally:
            actor_d._ert_closing = True
            st_d.queue.put_nowait(None)
            if not task_d.done():
                task_d.cancel()
                await asyncio.gather(task_d, return_exceptions=True)

        # --- Case E: _RobinMuxResponse wrapping stub mux without .ping -> branch 2c, never disconnects ---
        class _NoPingMux:
            conn = None
            closed = False
            draining = False

            async def release_stream(
                self, stream_id: int, *, reset: bool = False
            ) -> None:
                _ = (stream_id, reset)

        st_e = _m_ve_gemini_robin_h2_mux._RobinHTTP2StreamState(
            stream_id=205,
            status=200,
            headers={":status": "200"},
            queue=asyncio.Queue(),
            headers_ready=asyncio.get_running_loop().create_future(),
            ended_event=asyncio.Event(),
        )
        resp_e = _m_ve_gemini_robin_h2_mux._RobinMuxResponse(
            cast(_m_ve_gemini_robin_h2_mux._RobinHTTP2Mux, _NoPingMux()), st_e
        )
        resp_e.keep_open = True
        iter_e = resp_e.content.iter_any()
        actor_e = _epl_make_actor(run_id="epl_case_e", ert_resp=resp_e, ert_iter=iter_e)
        actor_e.decoder.step_announced_count = 1
        actor_e.decoder.step_ert_received_count = 0
        actor_e.decoder.step_unmatched_pq_tool_monotonic = time.monotonic() - 10.0

        connect_e_calls = 0

        async def _fake_open_e(
            *_args: object, **_kwargs: object
        ) -> tuple[object, object]:
            nonlocal connect_e_calls
            connect_e_calls += 1
            return None, None

        _ve_patch_global("_robin_open_execute_remote_tools_stream", _fake_open_e)
        task_e = asyncio.create_task(actor_e._ert_driver_loop(iter_e))
        try:
            await asyncio.sleep(0.06)
            assert connect_e_calls == 0
            assert actor_e.decoder.step_unmatched_pq_tool_monotonic == 0.0
            assert actor_e.decoder.step_ert_wakeup_done is False
        finally:
            actor_e._ert_closing = True
            st_e.queue.put_nowait(None)
            if not task_e.done():
                task_e.cancel()
                await asyncio.gather(task_e, return_exceptions=True)

    try:
        asyncio.run(_scenario())
    finally:
        _ve_patch_global("_robin_open_execute_remote_tools_stream", orig_open_ert)
        _ve_patch_global("_gemini_debug_log_event", orig_dbg)
        _ve_patch_global("_ERT_POLL_TIMEOUT_SECONDS", orig_poll)


@selftest("gemini.robin", inline=True)
def test_robin_h2_mux_draining_ping_4states_and_actor_preservation() -> None:
    """BUG_REPRO: STATE_DRAINING mux supports real HTTP/2 PING across all 4 states and actor preserves live draining ERT stream."""
    orig_open_ert = _ve_get_global("_robin_open_execute_remote_tools_stream")
    orig_dbg = _ve_get_global("_gemini_debug_log_event")
    orig_poll = _ve_get_global("_ERT_POLL_TIMEOUT_SECONDS")

    async def _scenario() -> None:
        # 1. Real _RobinHTTP2Mux in STATE_DRAINING (with 1 active stream) across all 4 modes
        for mode in ("ack", "goaway", "eof", "blackhole"):
            mux, _, _, ping_seen = _epl_make_h2_mux_pair(mode=mode)
            try:
                hdr_ready: asyncio.Future[bool] = (
                    asyncio.get_running_loop().create_future()
                )
                hdr_ready.set_result(True)
                active_st = _m_ve_gemini_robin_h2_mux._RobinHTTP2StreamState(
                    stream_id=1,
                    status=200,
                    headers={":status": "200"},
                    queue=asyncio.Queue(),
                    headers_ready=hdr_ready,
                    ended_event=asyncio.Event(),
                )
                mux.streams[1] = active_st
                mux.enter_draining()
                assert mux.draining is True and mux.closed is False
                ok = await mux.ping(timeout_s=0.08 if mode == "blackhole" else 0.5)
                assert ping_seen.is_set()
                if mode == "ack":
                    assert ok is True
                    assert mux.draining is True and mux.closed is False
                    assert not mux._pending_pings
                elif mode == "goaway":
                    assert ok is False
                    assert mux.closed is True
                    assert not mux._pending_pings
                elif mode == "eof":
                    assert ok is False
                    assert mux.closed is True
                    assert not mux._pending_pings
                else:
                    assert ok is False
                    assert mux.closed is True and mux.draining is False
                    assert not mux._pending_pings
            finally:
                mux.close_nowait()
                await asyncio.gather(mux._reader_task, return_exceptions=True)

        # 2. actor._ert_driver_loop with draining=True, closed=False
        dbg_events: list[tuple[str, dict[str, object]]] = []

        def _cap_dbg(
            _sid: str, name: str, payload: dict[str, object] | None = None
        ) -> None:
            dbg_events.append((name, dict(payload or {})))

        _ve_patch_global("_gemini_debug_log_event", _cap_dbg)
        _ve_patch_global("_ERT_POLL_TIMEOUT_SECONDS", 0.02)

        class _DrainingMux:
            conn = None
            closed = False
            draining = True

            def __init__(self, *, alive: bool) -> None:
                self._alive = alive
                self.ping_calls = 0

            async def ping(self, *, timeout_s: float | None = None) -> bool:
                _ = timeout_s
                self.ping_calls += 1
                return self._alive

            async def release_stream(
                self, stream_id: int, *, reset: bool = False
            ) -> None:
                _ = (stream_id, reset)

        # (a) draining=True + ping()->True preserves stream, zero ert_transport_unhealthy
        dr_alive_mux = _DrainingMux(alive=True)
        st_da = _m_ve_gemini_robin_h2_mux._RobinHTTP2StreamState(
            stream_id=301,
            status=200,
            headers={":status": "200"},
            queue=asyncio.Queue(),
            headers_ready=asyncio.get_running_loop().create_future(),
            ended_event=asyncio.Event(),
        )
        resp_da = _m_ve_gemini_robin_h2_mux._RobinMuxResponse(
            cast(_m_ve_gemini_robin_h2_mux._RobinHTTP2Mux, dr_alive_mux), st_da
        )
        resp_da.keep_open = True
        iter_da = resp_da.content.iter_any()
        actor_da = _epl_make_actor(
            run_id="epl_drain_alive", ert_resp=resp_da, ert_iter=iter_da
        )
        actor_da.decoder.step_announced_count = 1
        actor_da.decoder.step_ert_received_count = 0
        actor_da.decoder.step_unmatched_pq_tool_monotonic = time.monotonic() - 10.0

        connect_da = 0

        async def _fake_open_da(*_a: object, **_kw: object) -> tuple[object, object]:
            nonlocal connect_da
            connect_da += 1
            return None, None

        _ve_patch_global("_robin_open_execute_remote_tools_stream", _fake_open_da)
        task_da = asyncio.create_task(actor_da._ert_driver_loop(iter_da))
        try:
            for _ in range(30):
                if dr_alive_mux.ping_calls > 0:
                    break
                await asyncio.sleep(0.01)
            assert dr_alive_mux.ping_calls == 1
            assert connect_da == 0
            assert not any(
                n == "ert_wakeup_reconnect"
                and p.get("reason") == "ert_transport_unhealthy"
                for n, p in dbg_events
            )
            assert any(n == "ert_ping_alive" for n, _ in dbg_events)
        finally:
            actor_da._ert_closing = True
            st_da.queue.put_nowait(None)
            if not task_da.done():
                task_da.cancel()
                await asyncio.gather(task_da, return_exceptions=True)

        # (b) draining=True + ping()->False triggers ert_ping_failed with avoid_mux=dr_dead_mux
        dr_dead_mux = _DrainingMux(alive=False)
        st_dd = _m_ve_gemini_robin_h2_mux._RobinHTTP2StreamState(
            stream_id=302,
            status=200,
            headers={":status": "200"},
            queue=asyncio.Queue(),
            headers_ready=asyncio.get_running_loop().create_future(),
            ended_event=asyncio.Event(),
        )
        resp_dd = _m_ve_gemini_robin_h2_mux._RobinMuxResponse(
            cast(_m_ve_gemini_robin_h2_mux._RobinHTTP2Mux, dr_dead_mux), st_dd
        )
        resp_dd.keep_open = True
        iter_dd = resp_dd.content.iter_any()
        actor_dd = _epl_make_actor(
            run_id="epl_drain_dead", ert_resp=resp_dd, ert_iter=iter_dd
        )
        actor_dd.decoder.step_announced_count = 1
        actor_dd.decoder.step_ert_received_count = 0
        actor_dd.decoder.step_unmatched_pq_tool_monotonic = time.monotonic() - 10.0

        avoid_dd: list[object] = []

        async def _fake_open_dd(*_a: object, **kw: object) -> tuple[object, object]:
            avoid_dd.append(kw.get("avoid_mux"))
            actor_dd._ert_closing = True
            return None, None

        _ve_patch_global("_robin_open_execute_remote_tools_stream", _fake_open_dd)
        task_dd = asyncio.create_task(actor_dd._ert_driver_loop(iter_dd))
        try:
            await asyncio.wait_for(task_dd, timeout=1.0)
            assert dr_dead_mux.ping_calls == 1
            assert avoid_dd == [dr_dead_mux]
            assert any(
                n == "ert_wakeup_reconnect" and p.get("reason") == "ert_ping_failed"
                for n, p in dbg_events
            )
        finally:
            actor_dd._ert_closing = True
            st_dd.queue.put_nowait(None)
            if not task_dd.done():
                task_dd.cancel()
                await asyncio.gather(task_dd, return_exceptions=True)

    try:
        asyncio.run(_scenario())
    finally:
        _ve_patch_global("_robin_open_execute_remote_tools_stream", orig_open_ert)
        _ve_patch_global("_gemini_debug_log_event", orig_dbg)
        _ve_patch_global("_ERT_POLL_TIMEOUT_SECONDS", orig_poll)


@selftest("gemini.robin", inline=True)
def test_ert_ping_two_stage_debounce_singleflight_and_four_way_status() -> None:
    """Verify two-stage PING debounce, shared-mux singleflight coalescing, and 4-way status semantics."""
    orig_ping_timeout = _ve_get_global("_ROBIN_ERT_PING_TIMEOUT_SECONDS")
    orig_ping_max_fail = _ve_get_global("_ROBIN_ERT_PING_MAX_CONSECUTIVE_FAILURES")

    async def _scenario() -> None:
        _ve_patch_global("_ROBIN_ERT_PING_TIMEOUT_SECONDS", 0.08)
        _ve_patch_global("_ROBIN_ERT_PING_MAX_CONSECUTIVE_FAILURES", 2)
        mux_sf, _r_sf, _srv_sf, _seen_sf = _epl_make_h2_mux_pair(mode="blackhole")
        ping_frames_sent = [0]
        orig_ping_fn = mux_sf.conn.ping

        def _counting_ping(opaque_data: bytes) -> None:
            ping_frames_sent[0] += 1
            orig_ping_fn(opaque_data)

        ping_attr = "ping"
        setattr(mux_sf.conn, ping_attr, _counting_ping)
        try:
            res_batch = await asyncio.gather(
                mux_sf.ping_status(),
                mux_sf.ping_status(),
                mux_sf.ping_status(),
                mux_sf.ping_status(),
            )
            assert res_batch == ["transient_timeout"] * 4, (
                f"expected 4x transient_timeout, got {res_batch}"
            )
            assert ping_frames_sent[0] == 1, (
                f"expected singleflight to send 1 PING frame, sent {ping_frames_sent[0]}"
            )
            assert mux_sf._consecutive_ping_failures == 1
            assert mux_sf.draining is False and mux_sf.closed is False

            await mux_sf._lock.acquire()
            try:
                lock_status = await mux_sf.ping_status(timeout_s=0.02)
                assert lock_status == "transient_timeout", (
                    f"expected transient_timeout on lock contention, got {lock_status}"
                )
                assert mux_sf._consecutive_ping_failures == 1, (
                    "lock contention must not increment consecutive ping failures"
                )
                assert mux_sf.draining is False
            finally:
                mux_sf._lock.release()

            cancel_task = asyncio.create_task(mux_sf.ping_status(timeout_s=0.06))
            await asyncio.sleep(0.01)
            cancel_task.cancel()
            cancelled_ok = False
            try:
                await cancel_task
            except asyncio.CancelledError:
                cancelled_ok = True
            assert cancelled_ok is True
            assert mux_sf._consecutive_ping_failures == 1, (
                "CancelledError must not increment consecutive ping failures"
            )

            second_status = await mux_sf.ping_status(timeout_s=0.03)
            assert second_status == "dead", (
                f"expected dead on 2nd consecutive timeout, got {second_status}"
            )
            assert mux_sf._consecutive_ping_failures == 2
            assert mux_sf.draining is True or mux_sf.closed is True

            mux_dr, _r_dr, _srv_dr, _seen_dr = _epl_make_h2_mux_pair(mode="blackhole")
            mux_dr._mux_state = mux_dr.STATE_DRAINING
            try:
                dr_status = await mux_dr.ping_status(timeout_s=0.03)
                assert dr_status == "dead"
                assert mux_dr.closed is True
            finally:
                mux_dr.close_nowait()
                await asyncio.gather(mux_dr._reader_task, return_exceptions=True)

            # Cross-round PING singleflight waiter interleaving: round 1 finishes while pw1
            # hasn't run finally, round 2 starts and is cancelled -> zero orphan PING task.
            mux_ir, _r_ir, _srv_ir, _seen_ir = _epl_make_h2_mux_pair(mode="blackhole")
            r1_gate = asyncio.Event()
            r2_started = asyncio.Event()
            r2_gate = asyncio.Event()
            probe_round = [0]

            async def _interleaved_probe(
                eff_timeout: float,
            ) -> Literal["alive", "transient_timeout", "dead"]:
                _ = eff_timeout
                probe_round[0] += 1
                if probe_round[0] == 1:
                    await r1_gate.wait()
                    return "alive"
                r2_started.set()
                await r2_gate.wait()
                return "alive"

            mux_ir._execute_ping_probe = _interleaved_probe
            try:
                pw1 = asyncio.create_task(mux_ir.ping_status())
                await asyncio.sleep(0.01)
                ping_attempt1 = mux_ir._inflight_ping
                assert ping_attempt1 is not None
                r1_gate.set()
                await asyncio.wait_for(asyncio.shield(ping_attempt1.task), timeout=0.5)
                pw2 = asyncio.create_task(mux_ir.ping_status())
                await asyncio.wait_for(r2_started.wait(), timeout=0.5)
                ping_attempt2 = mux_ir._inflight_ping
                assert ping_attempt2 is not None and ping_attempt2 is not ping_attempt1
                pw2.cancel()
                await asyncio.gather(pw1, pw2, return_exceptions=True)
                await asyncio.gather(ping_attempt2.task, return_exceptions=True)
                assert ping_attempt2.task.cancelled() or ping_attempt2.task.done(), (
                    "Round 2 PING task must be cancelled with zero orphan leak"
                )
                assert mux_ir._inflight_ping is None
            finally:
                r1_gate.set()
                r2_gate.set()
                mux_ir.close_nowait()
                await asyncio.gather(mux_ir._reader_task, return_exceptions=True)

            # close_nowait() cancelling inflight singleflight PING must return "dead" (not CancelledError)
            # to non-cancelled waiters and must not kill _ert_maybe_trigger_wakeup_reconnect.
            mux_cl, _r_cl, _srv_cl, _seen_cl = _epl_make_h2_mux_pair(mode="blackhole")
            cl_started = asyncio.Event()
            cl_gate = asyncio.Event()

            async def _hanging_ping_probe(
                eff_timeout: float,
            ) -> Literal["alive", "transient_timeout", "dead"]:
                _ = eff_timeout
                cl_started.set()
                await cl_gate.wait()
                return "alive"

            mux_cl._execute_ping_probe = _hanging_ping_probe
            try:
                w_cl = asyncio.create_task(mux_cl.ping_status())
                await asyncio.wait_for(cl_started.wait(), timeout=0.5)
                mux_cl.close_nowait()
                cl_status = await asyncio.wait_for(w_cl, timeout=0.5)
                assert cl_status == "dead", (
                    f"close_nowait() during singleflight PING must return 'dead', got {cl_status!r}"
                )
            finally:
                cl_gate.set()
                mux_cl.close_nowait()
                await asyncio.gather(mux_cl._reader_task, return_exceptions=True)

            # Defensive isolation in _ert_maybe_trigger_wakeup_reconnect: if ping_task is
            # cancelled internally while caller is not cancelled, treat as "dead" (no CancelledError leak).
            class _CancelledPingMux:
                conn = None
                closed = False
                draining = False

                async def ping_status(
                    self, *, timeout_s: float | None = None
                ) -> Literal["alive", "transient_timeout", "dead"]:
                    _ = timeout_s
                    raise asyncio.CancelledError()

                async def release_stream(
                    self, stream_id: int, *, reset: bool = False
                ) -> None:
                    _ = (stream_id, reset)

            canc_mux = _CancelledPingMux()
            st_cl = _m_ve_gemini_robin_h2_mux._RobinHTTP2StreamState(
                stream_id=301,
                status=200,
                headers={":status": "200"},
                queue=asyncio.Queue(),
                headers_ready=asyncio.get_running_loop().create_future(),
                ended_event=asyncio.Event(),
            )
            resp_cl = _m_ve_gemini_robin_h2_mux._RobinMuxResponse(
                cast(_m_ve_gemini_robin_h2_mux._RobinHTTP2Mux, canc_mux), st_cl
            )
            resp_cl.keep_open = True
            iter_cl = resp_cl.content.iter_any()
            actor_cl = _epl_make_actor(
                run_id="epl_close_nowait_cancel", ert_resp=resp_cl, ert_iter=iter_cl
            )
            actor_cl.decoder.step_announced_count = 1
            actor_cl.decoder.step_ert_received_count = 0
            actor_cl.decoder.step_unmatched_pq_tool_monotonic = time.monotonic() - 10.0
            (
                should_reconn,
                dead_mux_out,
            ) = await actor_cl._ert_maybe_trigger_wakeup_reconnect(
                time.monotonic(), True, ()
            )
            assert should_reconn is True, (
                "internal CancelledError from ping_task must trigger reconnect instead of killing driver"
            )
            assert dead_mux_out is canc_mux
        finally:
            mux_sf.close_nowait()
            await asyncio.gather(mux_sf._reader_task, return_exceptions=True)

    try:
        asyncio.run(_scenario())
    finally:
        _ve_patch_global("_ROBIN_ERT_PING_TIMEOUT_SECONDS", orig_ping_timeout)
        _ve_patch_global("_ROBIN_ERT_PING_MAX_CONSECUTIVE_FAILURES", orig_ping_max_fail)

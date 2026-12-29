"""Deterministic offline regression tests for Robin manual-stop abort closure."""

from __future__ import annotations

import asyncio
import sqlite3
import tempfile
import threading
from pathlib import Path
from typing import Any, Awaitable, cast

import h2.connection
import h2.events

import ve.gemini.common.models as _m_ve_gemini_common_models
import ve.gemini.common.protobuf as _m_ve_gemini_common_protobuf
import ve.gemini.common.store as _m_ve_gemini_common_store
import ve.gemini.robin.actor as _m_ve_gemini_robin_actor
import ve.gemini.robin.client as _m_ve_gemini_robin_client
import ve.gemini.robin.h2_mux as _m_ve_gemini_robin_h2_mux
import ve.gemini.robin.projectors as _m_ve_gemini_robin_projectors
import ve.gemini.robin.relay_client as _m_ve_gemini_robin_relay_client
import ve.gemini.robin.state as _m_ve_gemini_robin_state
import ve.gemini.robin.stream_decoder as _m_ve_gemini_robin_stream_decoder
import ve.gemini.robin.turn_reconcile as _m_ve_gemini_robin_turn_reconcile
from ve.core.paths import _ve_get_global, _ve_patch_global
from ve.testing.registry import selftest


class _ms_FakeHttpSession:
    """Minimal fake aiohttp.ClientSession for offline manual-stop tests."""

    def __init__(self, *, closed: bool = False) -> None:
        self.closed = closed
        self.close_calls = 0

    async def close(self) -> None:
        self.close_calls += 1
        self.closed = True


class _ms_FakeResponse:
    """Minimal fake streaming response tracking release and finish_cleanly calls."""

    def __init__(
        self,
        *,
        status: int = 200,
        headers: dict[str, str] | None = None,
        body: bytes = b"",
    ) -> None:
        self.status = status
        self.headers = dict(headers or {})
        self.keep_open = True
        self.released = False
        self.release_calls = 0
        self.finish_cleanly_calls = 0
        self._body = body
        self.release_event = asyncio.Event()

    async def read(self) -> bytes:
        return self._body

    def release(self) -> None:
        self.released = True
        self.release_calls += 1
        self.release_event.set()

    async def finish_cleanly(self, *, timeout_seconds: float = 1.0) -> None:
        _ = timeout_seconds
        self.finish_cleanly_calls += 1
        self.released = True


class _ms_FakeRequest:
    """Fake Starlette-like Request exposing async is_disconnected()."""

    def __init__(self, disconnected: bool = False) -> None:
        self._disconnected = disconnected
        self.checks = 0

    def set_disconnected(self, value: bool = True) -> None:
        self._disconnected = value

    async def is_disconnected(self) -> bool:
        self.checks += 1
        return self._disconnected


class _ms_QueuedAsyncIter:
    """Async iterator that yields initial frames then blocks or terminates."""

    def __init__(
        self,
        frames: list[bytes],
        *,
        block_after: bool = False,
        on_yield: object = None,
        gate: asyncio.Event | None = None,
    ) -> None:
        self._frames = list(frames)
        self._idx = 0
        self._block_after = block_after
        self._on_yield = on_yield
        self._gate = gate if gate is not None else asyncio.Event()

    def __aiter__(self) -> "_ms_QueuedAsyncIter":
        return self

    async def __anext__(self) -> bytes:
        if self._idx < len(self._frames):
            frame = self._frames[self._idx]
            self._idx += 1
            if callable(self._on_yield):
                self._on_yield(self._idx)
            return frame
        if self._block_after:
            await self._gate.wait()
        raise StopAsyncIteration


def _ms_build_pq_frame(
    conv_id: str,
    req_id: str,
    resp_id: str,
    text: str,
    *,
    completed: bool = False,
) -> bytes:
    """Build a minimal Robin ProcessQuery gRPC frame carrying identity and text."""
    _pb_bytes = _m_ve_gemini_common_protobuf._pb_bytes_field
    _pb_varint = _m_ve_gemini_common_protobuf._pb_varint_field
    _pack = _m_ve_gemini_common_protobuf._robin_pack_grpc_frames
    cand_pb = (
        _pb_bytes(1, resp_id)
        + _pb_bytes(2, _pb_bytes(1, text))
        + _pb_varint(19, 2 if completed else 1)
    )
    id_pb = _pb_bytes(1, conv_id) + _pb_bytes(2, req_id)
    inner_1003 = _pb_bytes(2, id_pb) + _pb_bytes(1, cand_pb)
    frames = [_pb_bytes(1003, _pb_bytes(1, inner_1003))]
    if completed:
        frames.append(_pb_bytes(1006, _pb_varint(1, 1)))
    return _pack(frames)


def _ms_make_client() -> tuple[
    _m_ve_gemini_robin_client.GeminiHTTPClient,
    _m_ve_gemini_common_models.GeminiModelSpec,
]:
    """Create an offline Robin GeminiHTTPClient with a synthetic credential."""
    cred = _m_ve_gemini_common_models.GeminiOAuthCredential(
        credential_id="cred_ms_01",
        access_token="tok_ms_01",
        refresh_token="ref_ms_01",
        auth_method="gemini_app",
    )
    client = _m_ve_gemini_robin_client.GeminiHTTPClient(
        credentials=[cred],
        backend=_m_ve_gemini_robin_client.GEMINI_BACKEND_ROBIN,
    )
    spec = _m_ve_gemini_common_models.GeminiModelSpec(
        public_id="gemini-3-pro",
        upstream_id="gemini-3-pro",
        model_slug="gemini-3-pro",
    )
    return client, spec


def _ms_make_base_payload(
    session_id: str,
    *,
    query_text: str = "hello",
    with_tools: bool = False,
) -> dict[str, object]:
    """Build a minimal Robin chat_stream payload."""
    payload: dict[str, object] = {
        "_ve_session_id": session_id,
        "_ve_query_text": query_text,
        "_ve_robin_device_id": "dev_ms_01",
        "_ve_robin_connected_folders": ["/w/workspace"],
        "_ve_dsh_sandbox_mode": "workspace-write",
    }
    if with_tools:
        payload["_ve_robin_tools"] = [
            {
                "name": "read",
                "description": "Read a file",
                "parameters": {"type": "object", "properties": {}},
            }
        ]
    return payload


def _ms_snapshot_and_clear_globals() -> dict[str, object]:
    """Snapshot mutable Robin globals so tests leave zero cross-test pollution."""
    with _m_ve_gemini_robin_state._ROBIN_PARKED_STREAMS_LOCK:
        parked_snap = dict(_m_ve_gemini_robin_state._ROBIN_PARKED_STREAMS)
        _m_ve_gemini_robin_state._ROBIN_PARKED_STREAMS.clear()
    active_snap = dict(_m_ve_gemini_common_models._ROBIN_ACTIVE_RUNS)
    _m_ve_gemini_common_models._ROBIN_ACTIVE_RUNS.clear()
    sess_snap = dict(_m_ve_gemini_robin_state._ROBIN_SESSION_STATE_CACHE)
    _m_ve_gemini_robin_state._ROBIN_SESSION_STATE_CACHE.clear()
    deferred_snap = list(_m_ve_gemini_robin_state._ROBIN_DEFERRED_ABORT_CALLBACKS)
    _m_ve_gemini_robin_state._ROBIN_DEFERRED_ABORT_CALLBACKS.clear()
    bg_snap = set(_m_ve_gemini_robin_state._ROBIN_BG_TASKS)
    _m_ve_gemini_robin_state._ROBIN_BG_TASKS.clear()
    with _m_ve_gemini_robin_relay_client._RELAY_REGISTRY_LOCK:
        relay_runs_snap = dict(_m_ve_gemini_robin_relay_client._RELAY_ACTIVE_RUNS)
        relay_actors_snap = dict(_m_ve_gemini_robin_relay_client._RELAY_ACTIVE_ACTORS)
        _m_ve_gemini_robin_relay_client._RELAY_ACTIVE_RUNS.clear()
        _m_ve_gemini_robin_relay_client._RELAY_ACTIVE_ACTORS.clear()
    return {
        "parked": parked_snap,
        "active": active_snap,
        "sess": sess_snap,
        "deferred": deferred_snap,
        "bg": bg_snap,
        "relay_runs": relay_runs_snap,
        "relay_actors": relay_actors_snap,
    }


def _ms_restore_globals(snap: dict[str, object]) -> None:
    """Restore snapshotted Robin globals under their corresponding locks."""
    s_any = cast(Any, snap)
    with _m_ve_gemini_robin_state._ROBIN_PARKED_STREAMS_LOCK:
        _m_ve_gemini_robin_state._ROBIN_PARKED_STREAMS.clear()
        _m_ve_gemini_robin_state._ROBIN_PARKED_STREAMS.update(s_any["parked"])
    _m_ve_gemini_common_models._ROBIN_ACTIVE_RUNS.clear()
    _m_ve_gemini_common_models._ROBIN_ACTIVE_RUNS.update(s_any["active"])
    _m_ve_gemini_robin_state._ROBIN_SESSION_STATE_CACHE.clear()
    _m_ve_gemini_robin_state._ROBIN_SESSION_STATE_CACHE.update(s_any["sess"])
    _m_ve_gemini_robin_state._ROBIN_DEFERRED_ABORT_CALLBACKS.clear()
    _m_ve_gemini_robin_state._ROBIN_DEFERRED_ABORT_CALLBACKS.extend(s_any["deferred"])
    _m_ve_gemini_robin_state._ROBIN_BG_TASKS.clear()
    _m_ve_gemini_robin_state._ROBIN_BG_TASKS.update(s_any["bg"])
    with _m_ve_gemini_robin_relay_client._RELAY_REGISTRY_LOCK:
        _m_ve_gemini_robin_relay_client._RELAY_ACTIVE_RUNS.clear()
        _m_ve_gemini_robin_relay_client._RELAY_ACTIVE_RUNS.update(s_any["relay_runs"])
        _m_ve_gemini_robin_relay_client._RELAY_ACTIVE_ACTORS.clear()
        _m_ve_gemini_robin_relay_client._RELAY_ACTIVE_ACTORS.update(
            s_any["relay_actors"]
        )


def _ms_run_async_with_guards(
    coro: Awaitable[object],
    *,
    test_id: str,
    check_tasks: bool = True,
    cancel_timeout: float = 0.5,
) -> object:
    """Run an awaitable on a fresh loop asserting zero leaked tasks and zero ResourceWarnings."""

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
                names = ", ".join(f"{t.get_name()}({t.get_coro()})" for t in leaked)
                for t in leaked:
                    t.cancel()
                try:
                    await asyncio.wait_for(
                        asyncio.gather(*leaked, return_exceptions=True),
                        timeout=cancel_timeout,
                    )
                except asyncio.TimeoutError:
                    pass
                if check_tasks and body_exc is None:
                    raise AssertionError(
                        f"{test_id}: leaked {len(leaked)} pending asyncio task(s): {names}"
                    )

    import warnings

    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always", ResourceWarning)
        result = asyncio.run(_runner())
    res_warns = [w for w in caught if issubclass(w.category, ResourceWarning)]
    if res_warns:
        msgs = "; ".join(str(w.message) for w in res_warns)
        raise AssertionError(f"{test_id}: unexpected ResourceWarning(s): {msgs}")
    return result


def _ms_close_store(store: _m_ve_gemini_common_store._GeminiDshStore) -> None:
    """Close the temporary DSH store connection without leaving ResourceWarnings."""
    conn = getattr(store, "_conn", None)
    if conn is not None:
        try:
            conn.close()
        finally:
            store._conn = None


def _ms_query_run_states(db_path: Path, run_id: str) -> tuple[str, str] | None:
    """Read (outcome_state, cancellation_state) for a persisted run_id."""
    conn = sqlite3.connect(str(db_path))
    try:
        row = conn.execute(
            "SELECT outcome_state, cancellation_state FROM runs WHERE run_id = ?",
            (run_id,),
        ).fetchone()
        if row is None:
            return None
        return (str(row[0]), str(row[1]))
    finally:
        conn.close()


def _ms_query_outbound_actions(db_path: Path, run_id: str) -> list[tuple[str, str]]:
    """Read (action_type, status) rows from outbound_actions for a run_id."""
    conn = sqlite3.connect(str(db_path))
    try:
        rows = conn.execute(
            "SELECT action_type, status FROM outbound_actions WHERE run_id = ? ORDER BY created_at ASC",
            (run_id,),
        ).fetchall()
        return [(str(r[0]), str(r[1])) for r in rows]
    finally:
        conn.close()


@selftest("gemini.robin", inline=True)
def test_robin_abort_is_disconnected_cleanup_cancel_race() -> None:
    """BUG_REPRO (Bug 1): outer Task.cancel() during is_disconnected cleanup must not interrupt abort/save/rollback."""
    snap = _ms_snapshot_and_clear_globals()
    orig_abort = _ve_get_global("_robin_send_abort_generation")
    orig_resolve_rc = _ve_get_global("_robin_resolve_response_id_via_list_turns")
    orig_dbg = _ve_get_global("_gemini_debug_log_event")
    orig_poll_reminder = _ve_get_global("GEMINI_STREAM_IDLE_REMINDER_SECONDS")
    debug_events: list[tuple[str, str, dict[str, object]]] = []
    abort_completed: list[tuple[str, str]] = []
    captured_run_ids: list[str] = []

    def _spy_dbg(sid: str, ev: str, payload: dict[str, object]) -> None:
        debug_events.append((str(sid), str(ev), dict(payload)))

    with tempfile.TemporaryDirectory() as tmpdir:
        db_path = Path(tmpdir) / "dsh_ms_race.sqlite3"
        store = _m_ve_gemini_common_store._GeminiDshStore(db_path)
        prev_store = _m_ve_gemini_common_store.set_dsh_store(store)
        _ve_patch_global("_gemini_debug_log_event", _spy_dbg)
        _ve_patch_global("GEMINI_STREAM_IDLE_REMINDER_SECONDS", 0.05)
        try:

            async def _scenario() -> None:
                client, spec = _ms_make_client()
                sid = "sess_ms_race_01"
                req = _ms_FakeRequest(disconnected=False)
                abort_entered = asyncio.Event()
                allow_abort_finish = asyncio.Event()
                fake_sess = _ms_FakeHttpSession()
                fake_resp = _ms_FakeResponse()

                def _on_yield(idx: int) -> None:
                    if idx == 1:
                        req.set_disconnected(True)

                frame1 = _ms_build_pq_frame(
                    "c_ms_race_01",
                    "r_ms_race_01",
                    "",
                    "partial answer chunk",
                    completed=False,
                )

                async def _fake_open_stream(
                    _spec: object, _payload: dict[str, object]
                ) -> tuple[object, object]:
                    return (
                        _m_ve_gemini_robin_actor._GeminiOpenedStream(
                            session=cast(Any, fake_sess),
                            response=fake_resp,
                            backend=_m_ve_gemini_robin_client.GEMINI_BACKEND_ROBIN,
                            prefetched_chunks=[],
                            iterator=cast(
                                Any,
                                _ms_QueuedAsyncIter(
                                    [frame1],
                                    block_after=True,
                                    on_yield=_on_yield,
                                    gate=fake_resp.release_event,
                                ),
                            ),
                            credential_id="cred_ms_01",
                            access_token="tok_ms_01",
                            device_id="dev_ms_01",
                        ),
                        None,
                    )

                async def _spy_slow_abort(
                    http_session: object,
                    access_token: str,
                    conversation_id: str,
                    request_id: str,
                    *,
                    device_id: str = "",
                    server_token: str = "",
                    run: _m_ve_gemini_robin_state._RobinRunState | None = None,
                ) -> bool:
                    _ = (http_session, access_token, device_id, server_token)
                    if run is not None:
                        captured_run_ids.append(str(run.run_id))
                    abort_entered.set()
                    await allow_abort_finish.wait()
                    abort_completed.append((str(conversation_id), str(request_id)))
                    if run is not None:
                        run.cancellation_state = "CONFIRMED"
                    return True

                async def _spy_resolve_rc(
                    http_session: object,
                    access_token: str,
                    conversation_id: str,
                    request_id: str,
                    *,
                    device_id: str = "",
                    server_token: str = "",
                ) -> str:
                    _ = (
                        http_session,
                        access_token,
                        conversation_id,
                        request_id,
                        device_id,
                        server_token,
                    )
                    return "rc_ms_race_01"

                cast(Any, client)._open_stream = _fake_open_stream
                _ve_patch_global("_robin_send_abort_generation", _spy_slow_abort)
                _ve_patch_global(
                    "_robin_resolve_response_id_via_list_turns", _spy_resolve_rc
                )

                msgs = [{"role": "user", "content": "explain robin abort race"}]
                payload = _ms_make_base_payload(
                    sid, query_text="explain robin abort race"
                )

                async def _consume() -> None:
                    gen, err = await client.chat_stream(
                        spec, payload, msgs, request=req
                    )
                    assert err is None and gen is not None
                    async for _chunk in gen:
                        pass

                consumer_task = asyncio.create_task(_consume(), name="ms_race_consumer")
                await asyncio.wait_for(abort_entered.wait(), timeout=2.0)
                # Simulate Starlette / outer task cancellation while cleanup is awaiting AbortGeneration.
                consumer_task.cancel()
                await asyncio.sleep(0.02)
                allow_abort_finish.set()
                outer_cancelled = False
                try:
                    await asyncio.wait_for(consumer_task, timeout=2.0)
                except asyncio.CancelledError:
                    outer_cancelled = True

                assert outer_cancelled is True, (
                    "outer CancelledError must be deterministically re-raised after shielded cleanup"
                )
                assert ("c_ms_race_01", "r_ms_race_01") in abort_completed, (
                    f"AbortGeneration was interrupted by outer cancel: {abort_completed!r}"
                )
                assert captured_run_ids, "run_id was not captured during abort"
                persisted = _ms_query_run_states(db_path, captured_run_ids[0])
                assert persisted is not None, "run was not persisted by save_run()"
                assert persisted[0] == "CANCELLED", (
                    f"expected persisted outcome_state=CANCELLED, got {persisted[0]!r}"
                )
                assert persisted[1] == "CONFIRMED", (
                    f"expected persisted cancellation_state=CONFIRMED, got {persisted[1]!r}"
                )
                # Provisional continuation for uncommitted turn must be rolled back (no lingering provisional cursor).
                for (
                    cached_st
                ) in _m_ve_gemini_robin_state._ROBIN_SESSION_STATE_CACHE.values():
                    assert getattr(cached_st, "provisional", False) is False, (
                        "provisional continuation was not rolled back after cancelled cleanup"
                    )
                cleanup_evts = [
                    e[2] for e in debug_events if e[1] == "robin_abort_cleanup"
                ]
                assert cleanup_evts and cleanup_evts[-1].get("rollback_done") is True, (
                    f"expected rollback_done=True in robin_abort_cleanup event: {cleanup_evts!r}"
                )
                ev_names = [e[1] for e in debug_events]
                assert "robin_client_disconnected" in ev_names, (
                    f"missing robin_client_disconnected debug event: {ev_names!r}"
                )
                assert any(
                    "abort" in n or "cleanup" in n
                    for n in ev_names
                    if n != "robin_client_disconnected"
                ), f"missing cleanup terminal debug event: {ev_names!r}"
                assert fake_sess.closed is True
                assert fake_resp.released is True

            _ms_run_async_with_guards(
                _scenario(),
                test_id="test_robin_abort_is_disconnected_cleanup_cancel_race",
            )
        finally:
            _m_ve_gemini_common_store.set_dsh_store(prev_store)
            _ms_close_store(store)
            _ve_patch_global("_robin_send_abort_generation", orig_abort)
            _ve_patch_global(
                "_robin_resolve_response_id_via_list_turns", orig_resolve_rc
            )
            _ve_patch_global("_gemini_debug_log_event", orig_dbg)
            _ve_patch_global("GEMINI_STREAM_IDLE_REMINDER_SECONDS", orig_poll_reminder)
            _ms_restore_globals(snap)


@selftest("gemini.robin", inline=True)
def test_robin_abort_pre_first_chunk_unstarted_gen() -> None:
    """BUG_REPRO (Bug 2b/2c): pre-open disconnect short-circuits and unstarted gen.aclose() triggers full cleanup."""
    snap = _ms_snapshot_and_clear_globals()
    orig_abort = _ve_get_global("_robin_send_abort_generation")
    orig_resolve_rc = _ve_get_global("_robin_resolve_response_id_via_list_turns")
    abort_calls: list[tuple[str, str]] = []
    open_calls = 0

    with tempfile.TemporaryDirectory() as tmpdir:
        db_path = Path(tmpdir) / "dsh_ms_unstarted.sqlite3"
        store = _m_ve_gemini_common_store._GeminiDshStore(db_path)
        prev_store = _m_ve_gemini_common_store.set_dsh_store(store)
        try:

            async def _scenario() -> None:
                nonlocal open_calls
                client, spec = _ms_make_client()
                fake_sess = _ms_FakeHttpSession()
                fake_resp = _ms_FakeResponse()
                frame_id = _ms_build_pq_frame(
                    "c_ms_unstarted_01",
                    "r_ms_unstarted_01",
                    "rc_ms_unstarted_01",
                    "first chunk",
                    completed=False,
                )

                async def _fake_open_stream(
                    _spec: object, _payload: dict[str, object]
                ) -> tuple[object, object]:
                    nonlocal open_calls
                    open_calls += 1
                    return (
                        _m_ve_gemini_robin_actor._GeminiOpenedStream(
                            session=cast(Any, fake_sess),
                            response=fake_resp,
                            backend=_m_ve_gemini_robin_client.GEMINI_BACKEND_ROBIN,
                            prefetched_chunks=[],
                            iterator=cast(
                                Any,
                                _ms_QueuedAsyncIter(
                                    [frame_id],
                                    block_after=True,
                                    gate=fake_resp.release_event,
                                ),
                            ),
                            credential_id="cred_ms_01",
                            access_token="tok_ms_01",
                            device_id="dev_ms_01",
                        ),
                        None,
                    )

                async def _spy_abort(
                    http_session: object,
                    access_token: str,
                    conversation_id: str,
                    request_id: str,
                    *,
                    device_id: str = "",
                    server_token: str = "",
                    run: _m_ve_gemini_robin_state._RobinRunState | None = None,
                ) -> bool:
                    _ = (http_session, access_token, device_id, server_token)
                    abort_calls.append((str(conversation_id), str(request_id)))
                    if run is not None:
                        run.cancellation_state = "CONFIRMED"
                    return True

                async def _spy_resolve_rc(
                    http_session: object,
                    access_token: str,
                    conversation_id: str,
                    request_id: str,
                    *,
                    device_id: str = "",
                    server_token: str = "",
                ) -> str:
                    _ = (
                        http_session,
                        access_token,
                        conversation_id,
                        request_id,
                        device_id,
                        server_token,
                    )
                    return ""

                cast(Any, client)._open_stream = _fake_open_stream
                _ve_patch_global("_robin_send_abort_generation", _spy_abort)
                _ve_patch_global(
                    "_robin_resolve_response_id_via_list_turns", _spy_resolve_rc
                )

                # (a) Request already disconnected before _open_stream -> must short-circuit.
                disconn_req = _ms_FakeRequest(disconnected=True)
                msgs_a = [{"role": "user", "content": "pre-disconnect"}]
                gen_pre, err_pre = await client.chat_stream(
                    spec,
                    _ms_make_base_payload(
                        "sess_ms_pre_01", query_text="pre-disconnect"
                    ),
                    msgs_a,
                    request=disconn_req,
                )
                assert err_pre is None and gen_pre is not None
                chunks_pre = [c async for c in gen_pre]
                assert chunks_pre == []
                assert open_calls == 0, (
                    f"expected _open_stream not called when request already disconnected, got {open_calls}"
                )

                # (b) Stream opened, then gen.aclose() called BEFORE first __anext__() with confirmed client disconnect.
                conn_req = _ms_FakeRequest(disconnected=False)
                msgs_b = [{"role": "user", "content": "unstarted close"}]
                gen, err = await client.chat_stream(
                    spec,
                    _ms_make_base_payload(
                        "sess_ms_unstarted_01", query_text="unstarted close"
                    ),
                    msgs_b,
                    request=conn_req,
                )
                assert err is None and gen is not None
                assert open_calls == 1
                conn_req.set_disconnected(True)
                await gen.aclose()

                assert not _m_ve_gemini_common_models._ROBIN_ACTIVE_RUNS, (
                    "unstarted gen.aclose() leaked active run in _ROBIN_ACTIVE_RUNS"
                )
                assert fake_sess.closed is True, (
                    "unstarted gen.aclose() did not close actor http_session"
                )
                assert fake_resp.released is True, (
                    "unstarted gen.aclose() did not release actor response"
                )
                assert ("c_ms_unstarted_01", "r_ms_unstarted_01") in abort_calls, (
                    f"unstarted gen.aclose() did not send AbortGeneration: {abort_calls!r}"
                )

                # Re-entering closed generator must immediately raise StopAsyncIteration.
                stopped = False
                try:
                    await gen.__anext__()
                except StopAsyncIteration:
                    stopped = True
                assert stopped is True, (
                    "closed stream did not raise StopAsyncIteration on re-entry"
                )

            _ms_run_async_with_guards(
                _scenario(), test_id="test_robin_abort_pre_first_chunk_unstarted_gen"
            )
        finally:
            _m_ve_gemini_common_store.set_dsh_store(prev_store)
            _ms_close_store(store)
            _ve_patch_global("_robin_send_abort_generation", orig_abort)
            _ve_patch_global(
                "_robin_resolve_response_id_via_list_turns", orig_resolve_rc
            )
            _ms_restore_globals(snap)


@selftest("gemini.robin", inline=True)
def test_robin_abort_open_stream_and_parked_cancel_leak() -> None:
    """BUG_REPRO (Bug 2a/2b): cancellation in _open_stream, pre-handoff, and parked submit_tool_results must not leak."""
    snap = _ms_snapshot_and_clear_globals()
    orig_abort = _ve_get_global("_robin_send_abort_generation")
    orig_post_h2 = _ve_get_global("_robin_post_http2_grpc")
    orig_ensure_dev = _ve_get_global("_robin_ensure_device_registered")
    orig_resolve_mode = _ve_get_global("_robin_resolve_bard_mode_id")
    orig_desktop_id = _ve_get_global("_robin_desktop_identity")
    abort_calls: list[tuple[str, str]] = []

    with tempfile.TemporaryDirectory() as tmpdir:
        db_path = Path(tmpdir) / "dsh_ms_cancel_leak.sqlite3"
        store = _m_ve_gemini_common_store._GeminiDshStore(db_path)
        prev_store = _m_ve_gemini_common_store.set_dsh_store(store)
        try:

            async def _scenario() -> None:
                client, spec = _ms_make_client()

                async def _spy_abort(
                    http_session: object,
                    access_token: str,
                    conversation_id: str,
                    request_id: str,
                    *,
                    device_id: str = "",
                    server_token: str = "",
                    run: _m_ve_gemini_robin_state._RobinRunState | None = None,
                ) -> bool:
                    _ = (http_session, access_token, device_id, server_token)
                    abort_calls.append((str(conversation_id), str(request_id)))
                    if run is not None:
                        run.cancellation_state = "CONFIRMED"
                    return True

                _ve_patch_global("_robin_send_abort_generation", _spy_abort)

                # (a1) _open_stream cancelled during 401/500 resp.read() must release active_resp.
                read_entered = asyncio.Event()
                created_resps: list[_CancelOnReadResp] = []

                class _CancelOnReadResp:
                    status = 500

                    def __init__(self) -> None:
                        self.headers: dict[str, str] = {}
                        self.released = False

                    async def read(self) -> bytes:
                        read_entered.set()
                        await asyncio.Event().wait()
                        return b""

                    def release(self) -> None:
                        self.released = True

                async def _fake_post_h2_cancel(
                    *args: object, **kwargs: object
                ) -> object:
                    _ = (args, kwargs)
                    r = _CancelOnReadResp()
                    created_resps.append(r)
                    return r

                def _fake_desktop_id() -> object:
                    return _m_ve_gemini_common_models._RobinDesktopIdentity(
                        app_version="1.0.0",
                        app_build_variant="prod",
                        macos_version="15.0",
                        time_zone="UTC",
                        bard_mode_id="mode_ms_01",
                    )

                async def _fake_resolve_mode(*args: object, **kwargs: object) -> str:
                    _ = (args, kwargs)
                    return "mode_ms_01"

                async def _fake_ensure_dev(*args: object, **kwargs: object) -> bool:
                    _ = (args, kwargs)
                    return True

                async def _fake_ensure_tok(*args: object, **kwargs: object) -> str:
                    _ = (args, kwargs)
                    return "tok_ms_01"

                orig_ensure_token_method = client.ensure_access_token
                cast(Any, client).ensure_access_token = _fake_ensure_tok
                _ve_patch_global("_robin_post_http2_grpc", _fake_post_h2_cancel)
                _ve_patch_global("_robin_desktop_identity", _fake_desktop_id)
                _ve_patch_global("_robin_resolve_bard_mode_id", _fake_resolve_mode)
                _ve_patch_global("_robin_ensure_device_registered", _fake_ensure_dev)
                try:
                    open_task = asyncio.create_task(
                        client._open_stream(
                            spec,
                            _ms_make_base_payload("sess_ms_open_read", query_text="hi"),
                        ),
                        name="ms_open_read_cancel",
                    )
                    await asyncio.wait_for(read_entered.wait(), timeout=2.0)
                    open_task.cancel()
                    open_cancelled = False
                    try:
                        await open_task
                    except asyncio.CancelledError:
                        open_cancelled = True
                    assert open_cancelled is True
                    assert created_resps and created_resps[0].released is True, (
                        "_open_stream leaked unreleased response when cancelled during resp.read()"
                    )
                finally:
                    cast(Any, client).ensure_access_token = orig_ensure_token_method
                    _ve_patch_global("_robin_post_http2_grpc", orig_post_h2)
                    _ve_patch_global("_robin_desktop_identity", orig_desktop_id)
                    _ve_patch_global("_robin_resolve_bard_mode_id", orig_resolve_mode)
                    _ve_patch_global("_robin_ensure_device_registered", orig_ensure_dev)

                # (a2) chat_stream cancelled inside _open_stream after pre_run registration must clean pre_run.
                async def _cancel_open_stream(
                    _spec: object, _payload: dict[str, object]
                ) -> tuple[object, object]:
                    raise asyncio.CancelledError()

                orig_open_stream = client._open_stream
                cast(Any, client)._open_stream = _cancel_open_stream
                try:
                    got_cancel_a2 = False
                    try:
                        await client.chat_stream(
                            spec,
                            _ms_make_base_payload(
                                "sess_ms_prerun_cancel",
                                query_text="run tool",
                                with_tools=True,
                            ),
                            [{"role": "user", "content": "run tool"}],
                        )
                    except asyncio.CancelledError:
                        got_cancel_a2 = True
                    assert got_cancel_a2 is True
                    assert not _m_ve_gemini_common_models._ROBIN_ACTIVE_RUNS, (
                        "chat_stream leaked pre_run in _ROBIN_ACTIVE_RUNS on CancelledError"
                    )
                    with _m_ve_gemini_robin_relay_client._RELAY_REGISTRY_LOCK:
                        assert not _m_ve_gemini_robin_relay_client._RELAY_ACTIVE_RUNS, (
                            "chat_stream leaked relay active run on CancelledError"
                        )
                finally:
                    cast(Any, client)._open_stream = orig_open_stream

                # (b) Parked continuation cancelled during actor.submit_tool_results must release & abort actor.
                parked_sess = _ms_FakeHttpSession()
                parked_resp = _ms_FakeResponse()
                parked_run = _m_ve_gemini_robin_projectors._RobinRunState(
                    run_id="run_ms_parked_01",
                    session_key="sess_ms_parked_01",
                    client_session_id="sess_ms_parked_01",
                    principal_id="cred_ms_01",
                    conversation_id="c_ms_parked_01",
                    request_id="r_ms_parked_01",
                    execution_state="WAITING_TOOLS",
                    attachment_state="PARKED",
                )
                parked_dec = _m_ve_gemini_robin_stream_decoder._RobinStreamDecoder(
                    "chatcmpl-ms-parked",
                    1000,
                    spec.public_id,
                    run=parked_run,
                )
                parked_dec.conversation_id = "c_ms_parked_01"
                parked_dec.request_id = "r_ms_parked_01"
                parked_actor = _m_ve_gemini_robin_actor._RobinRunActor(
                    session_id="sess_ms_parked_01",
                    session_key="sess_ms_parked_01",
                    boot_key="boot_ms_parked_01",
                    full_key="full_ms_parked_01",
                    http_session=cast(Any, parked_sess),
                    response=parked_resp,
                    iterator=cast(Any, _ms_QueuedAsyncIter([], block_after=False)),
                    decoder=parked_dec,
                    run=parked_run,
                    conversation_id="c_ms_parked_01",
                    request_id="r_ms_parked_01",
                    credential_id="cred_ms_01",
                    access_token="tok_ms_01",
                    device_id="dev_ms_01",
                    has_robin_tools=True,
                )

                async def _cancel_submit_tool_results(
                    *args: object, **kwargs: object
                ) -> str:
                    _ = (args, kwargs)
                    raise asyncio.CancelledError()

                parked_actor.pending_tool_calls.append(
                    {"id": "call_ms_01", "name": "read"}
                )
                cast(
                    Any, parked_actor
                ).submit_tool_results = _cancel_submit_tool_results
                _m_ve_gemini_common_models._ROBIN_ACTIVE_RUNS[parked_run.run_id] = (
                    parked_run
                )
                _m_ve_gemini_robin_state._robin_park_stream(
                    "sess_ms_parked_01", parked_actor
                )

                got_cancel_b = False
                try:
                    await client.chat_stream(
                        spec,
                        _ms_make_base_payload(
                            "sess_ms_parked_01",
                            query_text="tool result",
                            with_tools=True,
                        ),
                        [
                            {"role": "user", "content": "run tool"},
                            {
                                "role": "assistant",
                                "tool_calls": [
                                    {
                                        "id": "call_ms_01",
                                        "type": "function",
                                        "function": {"name": "read", "arguments": "{}"},
                                    }
                                ],
                            },
                            {
                                "role": "tool",
                                "tool_call_id": "call_ms_01",
                                "name": "read",
                                "content": "ok",
                            },
                        ],
                        request=_ms_FakeRequest(disconnected=True),
                    )
                except asyncio.CancelledError:
                    got_cancel_b = True

                assert got_cancel_b is True
                bg_tasks = list(_m_ve_gemini_robin_state._ROBIN_BG_TASKS)
                if bg_tasks:
                    await asyncio.gather(*bg_tasks, return_exceptions=True)
                await _m_ve_gemini_robin_state._robin_flush_deferred_aborts()

                assert parked_resp.released is True, (
                    "parked actor response leaked when submit_tool_results was cancelled"
                )
                assert parked_sess.closed is True, (
                    "parked actor session leaked when submit_tool_results was cancelled"
                )
                assert ("c_ms_parked_01", "r_ms_parked_01") in abort_calls, (
                    f"parked actor cancellation did not send AbortGeneration: {abort_calls!r}"
                )
                assert not _m_ve_gemini_common_models._ROBIN_ACTIVE_RUNS

            _ms_run_async_with_guards(
                _scenario(),
                test_id="test_robin_abort_open_stream_and_parked_cancel_leak",
            )
        finally:
            _m_ve_gemini_common_store.set_dsh_store(prev_store)
            _ms_close_store(store)
            _ve_patch_global("_robin_send_abort_generation", orig_abort)
            _ve_patch_global("_robin_post_http2_grpc", orig_post_h2)
            _ve_patch_global("_robin_ensure_device_registered", orig_ensure_dev)
            _ve_patch_global("_robin_resolve_bard_mode_id", orig_resolve_mode)
            _ve_patch_global("_robin_desktop_identity", orig_desktop_id)
            _ms_restore_globals(snap)


@selftest("gemini.robin", inline=True)
def test_robin_abort_release_parked_closed_session() -> None:
    """BUG_REPRO (Bug 3 & Bug 5): _robin_release_parked_stream_sync must abort via mux even when http_session is closed/None and reap _ert_inflight_tasks."""
    snap = _ms_snapshot_and_clear_globals()
    orig_abort = _ve_get_global("_robin_send_abort_generation")
    abort_calls: list[tuple[object, str, str]] = []

    with tempfile.TemporaryDirectory() as tmpdir:
        db_path = Path(tmpdir) / "dsh_ms_closed_sess.sqlite3"
        store = _m_ve_gemini_common_store._GeminiDshStore(db_path)
        prev_store = _m_ve_gemini_common_store.set_dsh_store(store)
        try:

            async def _scenario() -> None:
                async def _spy_abort(
                    http_session: object,
                    access_token: str,
                    conversation_id: str,
                    request_id: str,
                    *,
                    device_id: str = "",
                    server_token: str = "",
                    run: _m_ve_gemini_robin_state._RobinRunState | None = None,
                ) -> bool:
                    _ = (access_token, device_id, server_token)
                    abort_calls.append(
                        (http_session, str(conversation_id), str(request_id))
                    )
                    if run is not None:
                        run.cancellation_state = "CONFIRMED"
                    return True

                _ve_patch_global("_robin_send_abort_generation", _spy_abort)

                for idx, sess_obj in enumerate(
                    (_ms_FakeHttpSession(closed=True), None), start=1
                ):
                    run = _m_ve_gemini_robin_projectors._RobinRunState(
                        run_id=f"run_ms_closed_{idx}",
                        session_key=f"sess_ms_closed_{idx}",
                        client_session_id=f"sess_ms_closed_{idx}",
                        principal_id="cred_ms_01",
                        conversation_id=f"c_ms_closed_{idx}",
                        request_id=f"r_ms_closed_{idx}",
                        execution_state="WAITING_TOOLS",
                        attachment_state="PARKED",
                    )
                    dec = _m_ve_gemini_robin_stream_decoder._RobinStreamDecoder(
                        f"chatcmpl-ms-closed-{idx}",
                        1000,
                        "gemini-3-pro",
                        run=run,
                    )
                    dec.conversation_id = f"c_ms_closed_{idx}"
                    dec.request_id = f"r_ms_closed_{idx}"
                    resp = _ms_FakeResponse()
                    actor = _m_ve_gemini_robin_actor._RobinRunActor(
                        session_id=f"sess_ms_closed_{idx}",
                        session_key=f"sess_ms_closed_{idx}",
                        boot_key=f"boot_ms_closed_{idx}",
                        full_key=f"full_ms_closed_{idx}",
                        http_session=cast(Any, sess_obj),
                        response=resp,
                        iterator=cast(Any, _ms_QueuedAsyncIter([], block_after=False)),
                        decoder=dec,
                        run=run,
                        conversation_id=f"c_ms_closed_{idx}",
                        request_id=f"r_ms_closed_{idx}",
                        credential_id="cred_ms_01",
                        access_token="tok_ms_01",
                        device_id="dev_ms_01",
                    )

                    async def _hang() -> None:
                        await asyncio.Event().wait()

                    inflight_task = asyncio.create_task(
                        _hang(), name=f"ms_ert_inflight_{idx}"
                    )
                    actor._ert_inflight_tasks.add(inflight_task)

                    _m_ve_gemini_robin_state._robin_release_parked_stream_sync(
                        actor, abort_remote=True
                    )
                    assert getattr(actor, "_ert_closing", False) is True, (
                        "expected _ert_closing=True immediately upon release"
                    )
                    bg_tasks = list(_m_ve_gemini_robin_state._ROBIN_BG_TASKS)
                    if bg_tasks:
                        await asyncio.gather(*bg_tasks, return_exceptions=True)
                    await _m_ve_gemini_robin_state._robin_flush_deferred_aborts()

                    assert inflight_task.done(), (
                        f"case {idx}: _ert_inflight_tasks was not cancelled and reaped"
                    )
                    assert (
                        None,
                        f"c_ms_closed_{idx}",
                        f"r_ms_closed_{idx}",
                    ) in abort_calls, (
                        f"case {idx}: AbortGeneration skipped or passed closed session: {abort_calls!r}"
                    )

            _ms_run_async_with_guards(
                _scenario(), test_id="test_robin_abort_release_parked_closed_session"
            )
        finally:
            _m_ve_gemini_common_store.set_dsh_store(prev_store)
            _ms_close_store(store)
            _ve_patch_global("_robin_send_abort_generation", orig_abort)
            _ms_restore_globals(snap)


@selftest("gemini.robin", inline=True)
def test_robin_abort_grpc_error_and_observability() -> None:
    """BUG_REPRO (Bug 4): AbortGeneration validates HTTP/grpc-status, bounds timeout, records terminal outbound_actions & debug event."""
    snap = _ms_snapshot_and_clear_globals()
    orig_post_h2 = _ve_get_global("_robin_post_http2_grpc")
    orig_dbg = _ve_get_global("_gemini_debug_log_event")
    orig_timeout = _ve_get_global("_ROBIN_RECONCILE_TIMEOUT_SECONDS")
    debug_events: list[tuple[str, str, dict[str, object]]] = []

    def _spy_dbg(sid: str, ev: str, payload: dict[str, object]) -> None:
        debug_events.append((str(sid), str(ev), dict(payload)))

    with tempfile.TemporaryDirectory() as tmpdir:
        db_path = Path(tmpdir) / "dsh_ms_grpc_err.sqlite3"
        store = _m_ve_gemini_common_store._GeminiDshStore(db_path)
        prev_store = _m_ve_gemini_common_store.set_dsh_store(store)
        _ve_patch_global("_gemini_debug_log_event", _spy_dbg)
        try:

            async def _scenario() -> None:
                send_abort = (
                    _m_ve_gemini_robin_turn_reconcile._robin_send_abort_generation
                )

                # (a1) Custom unclosed session.post returning HTTP 500
                class _CustomPostSess:
                    def __init__(self, resp_obj: object) -> None:
                        self.closed = False
                        self._resp = resp_obj

                    async def post(self, *args: object, **kwargs: object) -> object:
                        _ = (args, kwargs)
                        return self._resp

                run_500 = _m_ve_gemini_robin_projectors._RobinRunState(
                    run_id="run_ms_http500",
                    session_key="sess_ms_grpc",
                    client_session_id="sess_ms_grpc",
                    principal_id="cred_ms_01",
                )
                resp_500 = _ms_FakeResponse(status=500, headers={})
                ok_500 = await send_abort(
                    cast(Any, _CustomPostSess(resp_500)),
                    "tok_ms_01",
                    "c_ms_err",
                    "r_ms_500",
                    run=run_500,
                )
                assert ok_500 is False
                assert resp_500.released is True
                assert run_500.cancellation_state == "FAILED", (
                    f"HTTP 500 must set cancellation_state=FAILED, got {run_500.cancellation_state!r}"
                )
                actions_500 = _ms_query_outbound_actions(db_path, "run_ms_http500")
                assert ("AbortGeneration", "FAILED") in actions_500, (
                    f"missing terminal FAILED outbound_actions row: {actions_500!r}"
                )

                # (a2) Custom unclosed session.post returning HTTP 200 + grpc-status: 5
                run_g5 = _m_ve_gemini_robin_projectors._RobinRunState(
                    run_id="run_ms_grpc5",
                    session_key="sess_ms_grpc",
                    client_session_id="sess_ms_grpc",
                    principal_id="cred_ms_01",
                )
                resp_g5 = _ms_FakeResponse(
                    status=200,
                    headers={"grpc-status": "5", "grpc-message": "not found"},
                )
                ok_g5 = await send_abort(
                    cast(Any, _CustomPostSess(resp_g5)),
                    "tok_ms_01",
                    "c_ms_err",
                    "r_ms_g5",
                    run=run_g5,
                )
                assert ok_g5 is False, "HTTP 200 with grpc-status=5 must return False"
                assert run_g5.cancellation_state == "FAILED", (
                    f"grpc-status=5 must set cancellation_state=FAILED, got {run_g5.cancellation_state!r}"
                )

                resp_s0 = _ms_FakeResponse(status=0, headers={})
                run_s0 = _m_ve_gemini_robin_projectors._RobinRunState(
                    run_id="run_ms_http0",
                    session_key="sess_ms_grpc",
                    client_session_id="sess_ms_grpc",
                    principal_id="cred_ms_01",
                )
                ok_s0 = await send_abort(
                    cast(Any, _CustomPostSess(resp_s0)),
                    "tok_ms_01",
                    "c_ms_err",
                    "r_ms_s0",
                    run=run_s0,
                )
                assert ok_s0 is False, (
                    "HTTP status=0 without grpc-status must return False"
                )
                assert run_s0.cancellation_state == "FAILED", (
                    f"HTTP status=0 must set cancellation_state=FAILED, got {run_s0.cancellation_state!r}"
                )

                # (b) Production H2 mux path where resp.read() raises GeminiStreamError with grpc-status=13
                class _MuxErrResp:
                    status = 200

                    def __init__(self) -> None:
                        self.headers = {"grpc-status": "13", "grpc-message": "internal"}
                        self.released = False

                    async def read(self) -> bytes:
                        raise _m_ve_gemini_common_models.GeminiStreamError(
                            "RobinService gRPC error (grpc-status=13)"
                        )

                    def release(self) -> None:
                        self.released = True

                mux_err_resp = _MuxErrResp()
                captured_h2_calls: list[dict[str, object]] = []

                async def _fake_post_h2_err(
                    url: str,
                    headers: dict[str, str],
                    payload: bytes,
                    *,
                    end_stream: bool = True,
                    timeout_s: float | None = None,
                    err_out: dict[str, object] | None = None,
                ) -> object:
                    captured_h2_calls.append(
                        {
                            "url": url,
                            "headers": dict(headers),
                            "payload": bytes(payload),
                            "end_stream": end_stream,
                            "timeout_s": timeout_s,
                            "has_err_out": isinstance(err_out, dict),
                        }
                    )
                    if isinstance(err_out, dict):
                        err_out["phase"] = "post_headers"
                        err_out["error_kind"] = "synthetic_mux_err"
                    return mux_err_resp

                _ve_patch_global("_robin_post_http2_grpc", _fake_post_h2_err)
                run_mux = _m_ve_gemini_robin_projectors._RobinRunState(
                    run_id="run_ms_mux_err",
                    session_key="sess_ms_grpc",
                    client_session_id="sess_ms_grpc",
                    principal_id="cred_ms_01",
                )
                ok_mux = await send_abort(
                    None,
                    "tok_ms_01",
                    "c_ms_err",
                    "r_ms_mux13",
                    run=run_mux,
                )
                assert ok_mux is False
                assert mux_err_resp.released is True
                assert captured_h2_calls, "expected _robin_post_http2_grpc call"
                h2_call0 = captured_h2_calls[0]
                h2_hdrs = cast(dict[str, str], h2_call0["headers"])
                h2_payload = cast(bytes, h2_call0["payload"])
                assert h2_hdrs.get("grpc-encoding") == "gzip", (
                    f"AbortGeneration must send grpc-encoding=gzip, got {h2_hdrs!r}"
                )
                assert "x-goog-ext-202964622-bin" in h2_hdrs, (
                    f"AbortGeneration missing standard gRPC extension header: {h2_hdrs!r}"
                )
                assert h2_payload and h2_payload[0] == 1, (
                    f"AbortGeneration payload must be compressed (flag=1), got {h2_payload[:5]!r}"
                )
                assert h2_call0["timeout_s"] is not None, (
                    "AbortGeneration must forward explicit timeout_s to _robin_post_http2_grpc"
                )
                assert float(cast(float, h2_call0["timeout_s"])) >= 11.5, (
                    f"expected default AbortGeneration timeout >= 12.0s, got {h2_call0['timeout_s']!r}"
                )
                assert h2_call0["has_err_out"] is True, (
                    "AbortGeneration must pass err_out dict to _robin_post_http2_grpc"
                )
                assert run_mux.cancellation_state == "FAILED", (
                    f"GeminiStreamError must set cancellation_state=FAILED, got {run_mux.cancellation_state!r}"
                )
                actions_mux = _ms_query_outbound_actions(db_path, "run_ms_mux_err")
                assert ("AbortGeneration", "FAILED") in actions_mux, (
                    f"missing terminal FAILED outbound_actions for mux error: {actions_mux!r}"
                )

                abort_evts = [
                    e for e in debug_events if e[1] == "robin_abort_generation"
                ]
                assert abort_evts, (
                    f"missing robin_abort_generation debug events: {debug_events!r}"
                )
                assert any(
                    str(e[2].get("grpc_status")) == "13"
                    and e[2].get("ok") is False
                    and e[2].get("phase") == "read_body"
                    and e[2].get("error_kind") == "synthetic_mux_err"
                    for e in abort_evts
                ), (
                    f"mux grpc_status=13 / phase / error_kind not captured in debug events: {abort_evts!r}"
                )

                # (c) Timeout bound via _ROBIN_RECONCILE_TIMEOUT_SECONDS (post timeout + read_timeout)
                async def _fake_post_h2_hang(
                    url: str,
                    headers: dict[str, str],
                    payload: bytes,
                    *,
                    end_stream: bool = True,
                    timeout_s: float | None = None,
                    err_out: dict[str, object] | None = None,
                ) -> object:
                    _ = (url, headers, payload, end_stream, timeout_s)
                    if isinstance(err_out, dict):
                        err_out["phase"] = "post_headers"
                        err_out["error_kind"] = "connect_wait"
                    await asyncio.Event().wait()
                    return mux_err_resp

                _ve_patch_global("_ROBIN_RECONCILE_TIMEOUT_SECONDS", 0.05)
                _ve_patch_global("_robin_post_http2_grpc", _fake_post_h2_hang)
                run_to = _m_ve_gemini_robin_projectors._RobinRunState(
                    run_id="run_ms_timeout",
                    session_key="sess_ms_grpc",
                    client_session_id="sess_ms_grpc",
                    principal_id="cred_ms_01",
                )
                try:
                    ok_to = await asyncio.wait_for(
                        send_abort(
                            None,
                            "tok_ms_01",
                            "c_ms_err",
                            "r_ms_timeout",
                            run=run_to,
                        ),
                        timeout=0.3,
                    )
                except asyncio.TimeoutError as exc:
                    raise AssertionError(
                        "AbortGeneration hung beyond bounded timeout (no internal wait_for)"
                    ) from exc
                assert ok_to is False
                assert run_to.cancellation_state == "FAILED", (
                    f"timeout must set cancellation_state=FAILED, got {run_to.cancellation_state!r}"
                )
                assert any(
                    e[1] == "robin_abort_generation"
                    and e[2].get("run_id") == "run_ms_timeout"
                    and e[2].get("phase") == "post_headers"
                    and e[2].get("error_kind") == "connect_wait"
                    for e in debug_events
                ), (
                    f"post_timeout phase/error_kind missing in debug events: {debug_events!r}"
                )

                class _HangReadResp:
                    status = 200

                    def __init__(self) -> None:
                        self.headers: dict[str, str] = {}
                        self.released = False

                    async def read(self) -> bytes:
                        await asyncio.Event().wait()
                        return b""

                    def release(self) -> None:
                        self.released = True

                hang_read_resp = _HangReadResp()

                async def _fake_post_h2_read_hang(
                    url: str,
                    headers: dict[str, str],
                    payload: bytes,
                    *,
                    end_stream: bool = True,
                    timeout_s: float | None = None,
                    err_out: dict[str, object] | None = None,
                ) -> object:
                    _ = (url, headers, payload, end_stream, timeout_s, err_out)
                    return hang_read_resp

                _ve_patch_global("_robin_post_http2_grpc", _fake_post_h2_read_hang)
                run_rto = _m_ve_gemini_robin_projectors._RobinRunState(
                    run_id="run_ms_read_timeout",
                    session_key="sess_ms_grpc",
                    client_session_id="sess_ms_grpc",
                    principal_id="cred_ms_01",
                )
                ok_rto = await asyncio.wait_for(
                    send_abort(
                        None,
                        "tok_ms_01",
                        "c_ms_err",
                        "r_ms_rto",
                        run=run_rto,
                    ),
                    timeout=0.3,
                )
                assert ok_rto is False
                assert hang_read_resp.released is True
                assert any(
                    e[1] == "robin_abort_generation"
                    and e[2].get("run_id") == "run_ms_read_timeout"
                    and e[2].get("phase") == "read_body"
                    and e[2].get("error_kind") == "read_timeout"
                    for e in debug_events
                ), f"read_timeout attribution missing in debug events: {debug_events!r}"

            _ms_run_async_with_guards(
                _scenario(), test_id="test_robin_abort_grpc_error_and_observability"
            )
        finally:
            _m_ve_gemini_common_store.set_dsh_store(prev_store)
            _ms_close_store(store)
            _ve_patch_global("_robin_post_http2_grpc", orig_post_h2)
            _ve_patch_global("_gemini_debug_log_event", orig_dbg)
            _ve_patch_global("_ROBIN_RECONCILE_TIMEOUT_SECONDS", orig_timeout)
            _ms_restore_globals(snap)


@selftest("gemini.robin", inline=True)
def test_robin_abort_cleanup_reaps_ert_inflight_tasks() -> None:
    """BUG_REPRO (Bug 5): _cleanup_robin_attempt must set _ert_closing, reap _ert_inflight_tasks, and bounded-await pumps."""
    snap = _ms_snapshot_and_clear_globals()
    orig_abort = _ve_get_global("_robin_send_abort_generation")
    orig_resolve_rc = _ve_get_global("_robin_resolve_response_id_via_list_turns")
    orig_post_h2 = _ve_get_global("_robin_post_http2_grpc")
    orig_dbg = _ve_get_global("_gemini_debug_log_event")

    with tempfile.TemporaryDirectory() as tmpdir:
        db_path = Path(tmpdir) / "dsh_ms_reap.sqlite3"
        store = _m_ve_gemini_common_store._GeminiDshStore(db_path)
        prev_store = _m_ve_gemini_common_store.set_dsh_store(store)
        try:

            async def _scenario() -> None:
                client, spec = _ms_make_client()
                dbg_events: list[tuple[str, str, dict[str, object]]] = []

                def _spy_dbg(
                    sid: str, event_name: str, payload: dict[str, object]
                ) -> None:
                    dbg_events.append((sid, event_name, dict(payload)))

                _ve_patch_global("_gemini_debug_log_event", _spy_dbg)
                frame1 = _ms_build_pq_frame(
                    "c_ms_reap_01",
                    "r_ms_reap_01",
                    "rc_ms_reap_01",
                    "streaming...",
                    completed=False,
                )
                live_actor_ref: list[object] = []
                pre_abort_checks: list[tuple[bool, bool]] = []

                async def _spy_abort(
                    http_session: object,
                    access_token: str,
                    conversation_id: str,
                    request_id: str,
                    *,
                    device_id: str = "",
                    server_token: str = "",
                    run: _m_ve_gemini_robin_state._RobinRunState | None = None,
                ) -> bool:
                    _ = (
                        http_session,
                        access_token,
                        conversation_id,
                        request_id,
                        device_id,
                        server_token,
                    )
                    if live_actor_ref:
                        la = cast(Any, live_actor_ref[0])
                        pq_t_now = la.pq_pump_task
                        pre_abort_checks.append(
                            (
                                bool(getattr(la, "_ert_closing", False)),
                                pq_t_now is not None
                                and (
                                    pq_t_now.cancelling() > 0
                                    or pq_t_now.cancelled()
                                    or pq_t_now.done()
                                ),
                            )
                        )
                    if run is not None:
                        run.cancellation_state = "CONFIRMED"
                    return True

                async def _spy_resolve_rc(
                    http_session: object,
                    access_token: str,
                    conversation_id: str,
                    request_id: str,
                    *,
                    device_id: str = "",
                    server_token: str = "",
                ) -> str:
                    _ = (
                        http_session,
                        access_token,
                        conversation_id,
                        request_id,
                        device_id,
                        server_token,
                    )
                    return ""

                async def _spy_post_h2(*_args: object, **_kwargs: object) -> object:
                    return _ms_FakeResponse()

                _ve_patch_global("_robin_send_abort_generation", _spy_abort)
                _ve_patch_global(
                    "_robin_resolve_response_id_via_list_turns", _spy_resolve_rc
                )
                _ve_patch_global("_robin_post_http2_grpc", _spy_post_h2)

                arelease_calls: list[bool] = []

                class _AreleaseFakeResponse(_ms_FakeResponse):
                    async def arelease(self, *, reset: bool = True) -> None:
                        arelease_calls.append(reset)
                        self.release()

                fake_sess2 = _ms_FakeHttpSession()
                fake_resp2 = _AreleaseFakeResponse()

                async def _fake_open_stream2(
                    _spec: object, _payload: dict[str, object]
                ) -> tuple[object, object]:
                    return (
                        _m_ve_gemini_robin_actor._GeminiOpenedStream(
                            session=cast(Any, fake_sess2),
                            response=fake_resp2,
                            backend=_m_ve_gemini_robin_client.GEMINI_BACKEND_ROBIN,
                            prefetched_chunks=[],
                            iterator=cast(
                                Any,
                                _ms_QueuedAsyncIter(
                                    [frame1],
                                    block_after=True,
                                    gate=fake_resp2.release_event,
                                ),
                            ),
                            ert_response=_ms_FakeResponse(),
                            ert_iterator=cast(
                                Any,
                                _ms_QueuedAsyncIter(
                                    [],
                                    block_after=True,
                                    gate=fake_resp2.release_event,
                                ),
                            ),
                            credential_id="cred_ms_01",
                            access_token="tok_ms_01",
                            device_id="dev_ms_01",
                        ),
                        None,
                    )

                cast(Any, client)._open_stream = _fake_open_stream2
                gen2, err2 = await client.chat_stream(
                    spec,
                    _ms_make_base_payload(
                        "sess_ms_reap_02", query_text="reap test 2", with_tools=True
                    ),
                    [{"role": "user", "content": "reap test 2"}],
                )
                assert err2 is None and gen2 is not None
                first_chunk2 = await gen2.__anext__()
                assert first_chunk2

                with _m_ve_gemini_robin_relay_client._RELAY_REGISTRY_LOCK:
                    live_actors = list(
                        _m_ve_gemini_robin_relay_client._RELAY_ACTIVE_ACTORS.values()
                    )
                assert live_actors and live_actors[0] is not None
                live_actor = cast(Any, live_actors[0])
                live_actor_ref.append(live_actor)

                pq_cancelled_before_aclose: list[bool] = []
                orig_aclose_ert = live_actor.aclose_ert_resources

                async def _spy_aclose_ert() -> None:
                    pq_t = live_actor.pq_pump_task
                    pq_cancelled_before_aclose.append(
                        pq_t is not None
                        and (pq_t.cancelling() > 0 or pq_t.cancelled() or pq_t.done())
                    )
                    await orig_aclose_ert()

                live_actor.aclose_ert_resources = _spy_aclose_ert

                async def _hang_ert() -> None:
                    await asyncio.Event().wait()

                ert_task = asyncio.create_task(_hang_ert(), name="ms_live_ert_inflight")
                live_actor._ert_inflight_tasks.add(ert_task)

                await gen2.aclose()

                assert pre_abort_checks == [(True, True)], (
                    f"_ert_closing and pq_pump_task.cancel() must precede AbortGeneration, got {pre_abort_checks!r}"
                )
                assert pq_cancelled_before_aclose == [True], (
                    f"pq_pump_task must be cancelled before aclose_ert_resources runs, observed {pq_cancelled_before_aclose!r}"
                )
                assert arelease_calls == [True], (
                    f"_cleanup_robin_attempt must await response.arelease(reset=True), got {arelease_calls!r}"
                )
                assert fake_resp2.released is True
                assert getattr(live_actor, "_ert_closing", False) is True, (
                    "_cleanup_robin_attempt did not set actor._ert_closing=True"
                )
                assert ert_task.done(), (
                    "_cleanup_robin_attempt leaked _ert_inflight_tasks task"
                )
                assert (
                    live_actor.pq_pump_task is None or live_actor.pq_pump_task.done()
                ), "_cleanup_robin_attempt did not bounded-await pq_pump_task"
                reap_disc_evts = [
                    e
                    for e in dbg_events
                    if e[0] == "sess_ms_reap_02" and e[1] == "robin_client_disconnected"
                ]
                assert len(reap_disc_evts) == 1, (
                    f"expected exactly 1 robin_client_disconnected on GeneratorExit, got {reap_disc_evts!r}"
                )
                reap_cleanup_evts = [
                    e
                    for e in dbg_events
                    if e[0] == "sess_ms_reap_02" and e[1] == "robin_abort_cleanup"
                ]
                assert (
                    reap_cleanup_evts
                    and reap_cleanup_evts[-1][2].get("trigger") == "client_disconnected"
                ), f"expected trigger=client_disconnected, got {reap_cleanup_evts!r}"

                # Normal completion must NOT emit robin_client_disconnected or robin_abort_cleanup on aclose()
                live_actor_ref.clear()
                done_frame = _ms_build_pq_frame(
                    "c_ms_done_01",
                    "r_ms_done_01",
                    "rc_ms_done_01",
                    "all done cleanly",
                    completed=True,
                )

                async def _fake_open_done(
                    _spec: object, _payload: dict[str, object]
                ) -> tuple[object, object]:
                    return (
                        _m_ve_gemini_robin_actor._GeminiOpenedStream(
                            session=cast(Any, _ms_FakeHttpSession()),
                            response=_ms_FakeResponse(),
                            backend=_m_ve_gemini_robin_client.GEMINI_BACKEND_ROBIN,
                            prefetched_chunks=[],
                            iterator=cast(Any, _ms_QueuedAsyncIter([done_frame])),
                            credential_id="cred_ms_01",
                            access_token="tok_ms_01",
                            device_id="dev_ms_01",
                        ),
                        None,
                    )

                cast(Any, client)._open_stream = _fake_open_done
                gen_ok, err_ok = await client.chat_stream(
                    spec,
                    _ms_make_base_payload(
                        "sess_ms_done_ok", query_text="normal finish"
                    ),
                    [{"role": "user", "content": "normal finish"}],
                )
                assert err_ok is None and gen_ok is not None
                _ = [c async for c in gen_ok]
                await gen_ok.aclose()
                assert not [
                    e
                    for e in dbg_events
                    if e[0] == "sess_ms_done_ok"
                    and e[1] in ("robin_client_disconnected", "robin_abort_cleanup")
                ], "normal completion must not emit disconnect or abort cleanup events"

                # Unhandled Exception inside _run_robin_stream must record trigger=unhandled_exception + unhandled_exc
                orig_consume = client._consume_robin_attempt_events

                async def _boom_consume(
                    _st: object, _att: object
                ) -> _m_ve_gemini_robin_client.AsyncGenerator[bytes, None]:
                    if False:
                        yield b""
                    raise RuntimeError("boom_internal_r2")

                cast(Any, client)._consume_robin_attempt_events = _boom_consume
                try:
                    gen_exc, err_exc = await client.chat_stream(
                        spec,
                        _ms_make_base_payload(
                            "sess_ms_unhandled", query_text="unhandled boom"
                        ),
                        [{"role": "user", "content": "unhandled boom"}],
                    )
                    assert err_exc is None and gen_exc is not None
                    raised_boom = False
                    try:
                        await gen_exc.__anext__()
                    except RuntimeError as exc_caught:
                        raised_boom = "boom_internal_r2" in str(exc_caught)
                    assert raised_boom is True
                finally:
                    cast(Any, client)._consume_robin_attempt_events = orig_consume
                unhandled_evts = [
                    e
                    for e in dbg_events
                    if e[0] == "sess_ms_unhandled" and e[1] == "robin_abort_cleanup"
                ]
                assert (
                    unhandled_evts
                    and unhandled_evts[-1][2].get("trigger") == "unhandled_exception"
                    and "boom_internal_r2"
                    in str(unhandled_evts[-1][2].get("unhandled_exc", ""))
                ), f"expected trigger=unhandled_exception, got {unhandled_evts!r}"

            _ms_run_async_with_guards(
                _scenario(), test_id="test_robin_abort_cleanup_reaps_ert_inflight_tasks"
            )
        finally:
            _m_ve_gemini_common_store.set_dsh_store(prev_store)
            _ms_close_store(store)
            _ve_patch_global("_robin_send_abort_generation", orig_abort)
            _ve_patch_global(
                "_robin_resolve_response_id_via_list_turns", orig_resolve_rc
            )
            _ve_patch_global("_robin_post_http2_grpc", orig_post_h2)
            _ve_patch_global("_gemini_debug_log_event", orig_dbg)
            _ms_restore_globals(snap)


@selftest("gemini.robin", inline=True)
def test_robin_abort_same_session_next_turn_clean() -> None:
    """PRESERVATION + Oracle 3: after Turn 1 abort cleanup, Turn 2 on the same session succeeds cleanly."""
    snap = _ms_snapshot_and_clear_globals()
    orig_abort = _ve_get_global("_robin_send_abort_generation")
    orig_resolve_rc = _ve_get_global("_robin_resolve_response_id_via_list_turns")
    abort_calls: list[tuple[str, str]] = []

    with tempfile.TemporaryDirectory() as tmpdir:
        db_path = Path(tmpdir) / "dsh_ms_next_turn.sqlite3"
        store = _m_ve_gemini_common_store._GeminiDshStore(db_path)
        prev_store = _m_ve_gemini_common_store.set_dsh_store(store)
        try:

            async def _scenario() -> None:
                client, spec = _ms_make_client()
                turn_idx = 0
                sessions: list[_ms_FakeHttpSession] = []
                resps: list[_ms_FakeResponse] = []

                async def _fake_open_stream(
                    _spec: object, _payload: dict[str, object]
                ) -> tuple[object, object]:
                    nonlocal turn_idx
                    turn_idx += 1
                    sess = _ms_FakeHttpSession()
                    resp = _ms_FakeResponse()
                    sessions.append(sess)
                    resps.append(resp)
                    if turn_idx == 1:
                        f1 = _ms_build_pq_frame(
                            "c_ms_next_01",
                            "r_ms_next_1",
                            "rc_ms_next_1",
                            "aborted turn text",
                            completed=False,
                        )
                        it = _ms_QueuedAsyncIter(
                            [f1], block_after=True, gate=resp.release_event
                        )
                    else:
                        f2 = _ms_build_pq_frame(
                            "c_ms_next_02",
                            "r_ms_next_2",
                            "rc_ms_next_2",
                            "clean second turn answer",
                            completed=True,
                        )
                        it = _ms_QueuedAsyncIter([f2], block_after=False)
                    return (
                        _m_ve_gemini_robin_actor._GeminiOpenedStream(
                            session=cast(Any, sess),
                            response=resp,
                            backend=_m_ve_gemini_robin_client.GEMINI_BACKEND_ROBIN,
                            prefetched_chunks=[],
                            iterator=cast(Any, it),
                            credential_id="cred_ms_01",
                            access_token="tok_ms_01",
                            device_id="dev_ms_01",
                        ),
                        None,
                    )

                async def _spy_abort(
                    http_session: object,
                    access_token: str,
                    conversation_id: str,
                    request_id: str,
                    *,
                    device_id: str = "",
                    server_token: str = "",
                    run: _m_ve_gemini_robin_state._RobinRunState | None = None,
                ) -> bool:
                    _ = (http_session, access_token, device_id, server_token)
                    abort_calls.append((str(conversation_id), str(request_id)))
                    if run is not None:
                        run.cancellation_state = "CONFIRMED"
                    return True

                async def _spy_resolve_rc(
                    http_session: object,
                    access_token: str,
                    conversation_id: str,
                    request_id: str,
                    *,
                    device_id: str = "",
                    server_token: str = "",
                ) -> str:
                    _ = (
                        http_session,
                        access_token,
                        conversation_id,
                        request_id,
                        device_id,
                        server_token,
                    )
                    return ""

                cast(Any, client)._open_stream = _fake_open_stream
                _ve_patch_global("_robin_send_abort_generation", _spy_abort)
                _ve_patch_global(
                    "_robin_resolve_response_id_via_list_turns", _spy_resolve_rc
                )

                sid = "sess_ms_next_turn_01"
                # Turn 1: yield first chunk then abort via aclose()
                gen1, err1 = await client.chat_stream(
                    spec,
                    _ms_make_base_payload(sid, query_text="turn one"),
                    [{"role": "user", "content": "turn one"}],
                )
                assert err1 is None and gen1 is not None
                c1 = await gen1.__anext__()
                assert c1
                await gen1.aclose()
                await asyncio.sleep(0.01)
                assert ("c_ms_next_01", "r_ms_next_1") in abort_calls
                assert sessions[0].closed is True

                # Turn 2: fresh request on the same session must succeed cleanly without extra aborts
                abort_count_before_t2 = len(abort_calls)
                gen2, err2 = await client.chat_stream(
                    spec,
                    _ms_make_base_payload(sid, query_text="turn two"),
                    [{"role": "user", "content": "turn two"}],
                )
                assert err2 is None and gen2 is not None
                out2 = b"".join([c async for c in gen2]).decode(
                    "utf-8", errors="replace"
                )
                await asyncio.sleep(0.01)
                assert "clean second turn answer" in out2
                assert len(abort_calls) == abort_count_before_t2
                assert sessions[1].closed is True
                assert not _m_ve_gemini_common_models._ROBIN_ACTIVE_RUNS

            _ms_run_async_with_guards(
                _scenario(),
                test_id="test_robin_abort_same_session_next_turn_clean",
            )
        finally:
            _m_ve_gemini_common_store.set_dsh_store(prev_store)
            _ms_close_store(store)
            _ve_patch_global("_robin_send_abort_generation", orig_abort)
            _ve_patch_global(
                "_robin_resolve_response_id_via_list_turns", orig_resolve_rc
            )
            _ms_restore_globals(snap)


@selftest("gemini.robin", inline=True)
def test_robin_abort_preservation_normal_and_concurrent() -> None:
    """PRESERVATION: normal finish_cleanly, CAS rollback isolation, H2 mux single-stream RST isolation, grpc-status=0, and targeted aborted_tool_stop."""
    snap = _ms_snapshot_and_clear_globals()
    orig_abort = _ve_get_global("_robin_send_abort_generation")
    orig_post_h2 = _ve_get_global("_robin_post_http2_grpc")
    orig_resolve_rc = _ve_get_global("_robin_resolve_response_id_via_list_turns")
    abort_calls: list[tuple[str, str]] = []

    with tempfile.TemporaryDirectory() as tmpdir:
        db_path = Path(tmpdir) / "dsh_ms_preserv.sqlite3"
        store = _m_ve_gemini_common_store._GeminiDshStore(db_path)
        prev_store = _m_ve_gemini_common_store.set_dsh_store(store)
        try:

            async def _scenario() -> None:
                client, spec = _ms_make_client()

                async def _spy_abort(
                    http_session: object,
                    access_token: str,
                    conversation_id: str,
                    request_id: str,
                    *,
                    device_id: str = "",
                    server_token: str = "",
                    run: _m_ve_gemini_robin_state._RobinRunState | None = None,
                ) -> bool:
                    _ = (http_session, access_token, device_id, server_token)
                    abort_calls.append((str(conversation_id), str(request_id)))
                    if run is not None:
                        run.cancellation_state = "CONFIRMED"
                    return True

                async def _spy_resolve_rc(
                    http_session: object,
                    access_token: str,
                    conversation_id: str,
                    request_id: str,
                    *,
                    device_id: str = "",
                    server_token: str = "",
                ) -> str:
                    _ = (
                        http_session,
                        access_token,
                        conversation_id,
                        request_id,
                        device_id,
                        server_token,
                    )
                    return ""

                _ve_patch_global("_robin_send_abort_generation", _spy_abort)
                _ve_patch_global(
                    "_robin_resolve_response_id_via_list_turns", _spy_resolve_rc
                )

                # (a) Normal completion uses finish_cleanly and does NOT call AbortGeneration.
                sess_a = _ms_FakeHttpSession()
                resp_a = _ms_FakeResponse()
                frame_done = _ms_build_pq_frame(
                    "c_ms_norm_01",
                    "r_ms_norm_01",
                    "rc_ms_norm_01",
                    "normal complete reply",
                    completed=True,
                )

                async def _open_norm(
                    _spec: object, _payload: dict[str, object]
                ) -> tuple[object, object]:
                    return (
                        _m_ve_gemini_robin_actor._GeminiOpenedStream(
                            session=cast(Any, sess_a),
                            response=resp_a,
                            backend=_m_ve_gemini_robin_client.GEMINI_BACKEND_ROBIN,
                            prefetched_chunks=[],
                            iterator=cast(
                                Any,
                                _ms_QueuedAsyncIter([frame_done], block_after=False),
                            ),
                            credential_id="cred_ms_01",
                            access_token="tok_ms_01",
                            device_id="dev_ms_01",
                        ),
                        None,
                    )

                cast(Any, client)._open_stream = _open_norm
                gen_a, err_a = await client.chat_stream(
                    spec,
                    _ms_make_base_payload("sess_ms_norm_01", query_text="norm"),
                    [{"role": "user", "content": "norm"}],
                )
                assert err_a is None and gen_a is not None
                out_a = b"".join([c async for c in gen_a]).decode(
                    "utf-8", errors="replace"
                )
                await asyncio.sleep(0)
                assert "normal complete reply" in out_a
                assert resp_a.finish_cleanly_calls == 1
                assert abort_calls == []
                assert sess_a.closed is True

                # (b) Post-first-chunk disconnect aborts cleanly while CAS rollback does not overwrite a newer committed cursor.
                sess_b = _ms_FakeHttpSession()
                resp_b = _ms_FakeResponse()
                frame_b = _ms_build_pq_frame(
                    "c_ms_cas_01",
                    "r_ms_cas_old",
                    "rc_ms_cas_old",
                    "chunk before disconnect",
                    completed=False,
                )

                async def _open_cas(
                    _spec: object, _payload: dict[str, object]
                ) -> tuple[object, object]:
                    return (
                        _m_ve_gemini_robin_actor._GeminiOpenedStream(
                            session=cast(Any, sess_b),
                            response=resp_b,
                            backend=_m_ve_gemini_robin_client.GEMINI_BACKEND_ROBIN,
                            prefetched_chunks=[],
                            iterator=cast(
                                Any,
                                _ms_QueuedAsyncIter(
                                    [frame_b],
                                    block_after=True,
                                    gate=resp_b.release_event,
                                ),
                            ),
                            credential_id="cred_ms_01",
                            access_token="tok_ms_01",
                            device_id="dev_ms_01",
                        ),
                        None,
                    )

                cast(Any, client)._open_stream = _open_cas
                gen_b, err_b = await client.chat_stream(
                    spec,
                    _ms_make_base_payload("sess_ms_cas_01", query_text="cas"),
                    [{"role": "user", "content": "cas"}],
                )
                assert err_b is None and gen_b is not None
                first_b = await gen_b.__anext__()
                assert first_b
                # Simulate a concurrent newer committed turn advancing the cache epoch.
                for k_st, v_st in list(
                    _m_ve_gemini_robin_state._ROBIN_SESSION_STATE_CACHE.items()
                ):
                    if getattr(v_st, "conversation_id", "") == "c_ms_cas_01":
                        v_st.parent_request_id = "r_ms_cas_newer"
                        v_st.parent_response_id = "rc_ms_cas_newer"
                        v_st.owner_epoch += 5
                        _m_ve_gemini_robin_state._ROBIN_SESSION_STATE_CACHE[k_st] = v_st
                await gen_b.aclose()
                await asyncio.sleep(0)
                assert ("c_ms_cas_01", "r_ms_cas_old") in abort_calls
                for (
                    v_st
                ) in _m_ve_gemini_robin_state._ROBIN_SESSION_STATE_CACHE.values():
                    if getattr(v_st, "conversation_id", "") == "c_ms_cas_01":
                        assert v_st.parent_request_id == "r_ms_cas_newer"

                # (c) Shared _RobinHTTP2Mux single-stream RST_STREAM isolates concurrent healthy stream.
                class _FakeWriter:
                    def __init__(self) -> None:
                        self.written = bytearray()
                        self.closed = False

                    def write(self, data: bytes) -> None:
                        self.written.extend(data)

                    async def drain(self) -> None:
                        return None

                    def is_closing(self) -> bool:
                        return self.closed

                    def close(self) -> None:
                        self.closed = True

                class _FakeReader:
                    def __init__(self) -> None:
                        self._eof = asyncio.Event()

                    async def read(self, n: int = 65536) -> bytes:
                        _ = n
                        await self._eof.wait()
                        return b""

                h2_conn = h2.connection.H2Connection()
                h2_conn.initiate_connection()
                h2_conn.clear_outbound_data_buffer()
                reader = _FakeReader()
                writer = _FakeWriter()
                mux = _m_ve_gemini_robin_h2_mux._RobinHTTP2Mux(
                    "robin.test:443",
                    cast(Any, reader),
                    cast(Any, writer),
                    h2_conn,
                )
                h2_conn.send_headers(
                    1,
                    [
                        (":method", "POST"),
                        (":path", "/p1"),
                        (":scheme", "https"),
                        (":authority", "robin.test"),
                    ],
                )
                h2_conn.send_headers(
                    3,
                    [
                        (":method", "POST"),
                        (":path", "/p2"),
                        (":scheme", "https"),
                        (":authority", "robin.test"),
                    ],
                )
                h2_conn.clear_outbound_data_buffer()
                st1 = _m_ve_gemini_robin_h2_mux._RobinHTTP2StreamState(
                    1, asyncio.Queue(), {}
                )
                st3 = _m_ve_gemini_robin_h2_mux._RobinHTTP2StreamState(
                    3, asyncio.Queue(), {}
                )
                mux.streams[1] = st1
                mux.streams[3] = st3
                await mux.release_stream(1, reset=True)
                assert 1 not in mux.streams
                assert 3 in mux.streams
                assert mux.closed is False
                # Deliver data on healthy stream 3 and verify it still works.
                st3.queue.put_nowait(b"healthy-stream-3")
                st3.queue.put_nowait(None)
                resp3 = _m_ve_gemini_robin_h2_mux._RobinMuxResponse(mux, st3)
                data3 = await resp3.read()
                assert data3 == b"healthy-stream-3"
                await mux.release_stream(3, reset=False)
                reader._eof.set()
                mux.close_nowait()
                if not mux._reader_task.done():
                    mux._reader_task.cancel()
                await asyncio.gather(mux._reader_task, return_exceptions=True)

                # (d) Real _robin_send_abort_generation with HTTP 200 + grpc-status: 0 returns True & CONFIRMED.
                _ve_patch_global("_robin_send_abort_generation", orig_abort)
                ok_resp = _ms_FakeResponse(
                    status=200,
                    headers={"grpc-status": "0"},
                )

                async def _fake_post_h2_ok(*args: object, **kwargs: object) -> object:
                    _ = (args, kwargs)
                    return ok_resp

                _ve_patch_global("_robin_post_http2_grpc", _fake_post_h2_ok)
                run_ok = _m_ve_gemini_robin_projectors._RobinRunState(
                    run_id="run_ms_ok0",
                    session_key="sess_ms_ok0",
                    client_session_id="sess_ms_ok0",
                    principal_id="cred_ms_01",
                )
                ok_res = await _m_ve_gemini_robin_turn_reconcile._robin_send_abort_generation(
                    None,
                    "tok_ms_01",
                    "c_ms_ok0",
                    "r_ms_ok0",
                    run=run_ok,
                )
                assert ok_res is True
                assert run_ok.cancellation_state == "CONFIRMED"
                assert ok_resp.released is True

                # (e) Aborted tool stop releases only the target session's parked actor, preserving other sessions.
                _ve_patch_global("_robin_send_abort_generation", _spy_abort)
                target_sess = _ms_FakeHttpSession()
                other_sess = _ms_FakeHttpSession()
                target_resp = _ms_FakeResponse()
                other_resp = _ms_FakeResponse()

                def _make_parked(
                    tag: str, s_obj: object, r_obj: object, call_id: str
                ) -> object:
                    r_st = _m_ve_gemini_robin_projectors._RobinRunState(
                        run_id=f"run_ms_{tag}",
                        session_key=f"sess_ms_{tag}",
                        client_session_id=f"sess_ms_{tag}",
                        principal_id="cred_ms_01",
                        conversation_id=f"c_ms_{tag}",
                        request_id=f"r_ms_{tag}",
                        execution_state="WAITING_TOOLS",
                        attachment_state="PARKED",
                    )
                    dec = _m_ve_gemini_robin_stream_decoder._RobinStreamDecoder(
                        f"chatcmpl-{tag}", 1000, spec.public_id, run=r_st
                    )
                    dec.conversation_id = f"c_ms_{tag}"
                    dec.request_id = f"r_ms_{tag}"
                    act = _m_ve_gemini_robin_actor._RobinRunActor(
                        session_id=f"sess_ms_{tag}",
                        session_key=f"sess_ms_{tag}",
                        boot_key=f"boot_ms_{tag}",
                        full_key=f"full_ms_{tag}",
                        http_session=cast(Any, s_obj),
                        response=r_obj,
                        iterator=cast(Any, _ms_QueuedAsyncIter([], block_after=False)),
                        decoder=dec,
                        run=r_st,
                        conversation_id=f"c_ms_{tag}",
                        request_id=f"r_ms_{tag}",
                        credential_id="cred_ms_01",
                        access_token="tok_ms_01",
                        device_id="dev_ms_01",
                    )
                    act.pending_tool_calls.append({"id": call_id, "name": "read"})
                    return act

                act_target = _make_parked(
                    "target", target_sess, target_resp, "call_ms_target"
                )
                act_other = _make_parked(
                    "other", other_sess, other_resp, "call_ms_other"
                )
                _m_ve_gemini_robin_state._robin_park_stream(
                    "sess_ms_target", cast(Any, act_target)
                )
                _m_ve_gemini_robin_state._robin_park_stream(
                    "sess_ms_other", cast(Any, act_other)
                )

                gen_e, err_e = await client.chat_stream(
                    spec,
                    _ms_make_base_payload(
                        "sess_ms_target", query_text="", with_tools=True
                    ),
                    [
                        {"role": "user", "content": "read file"},
                        {
                            "role": "assistant",
                            "tool_calls": [
                                {
                                    "id": "call_ms_target",
                                    "type": "function",
                                    "function": {"name": "read", "arguments": "{}"},
                                }
                            ],
                        },
                        {
                            "role": "tool",
                            "tool_call_id": "call_ms_target",
                            "name": "read",
                            "content": "Error: tool call aborted before dispatch",
                        },
                    ],
                )
                assert err_e is None and gen_e is not None
                _ = [c async for c in gen_e]
                bg_e = list(_m_ve_gemini_robin_state._ROBIN_BG_TASKS)
                if bg_e:
                    await asyncio.gather(*bg_e, return_exceptions=True)
                await _m_ve_gemini_robin_state._robin_flush_deferred_aborts()

                assert target_resp.released is True
                assert target_sess.closed is True
                assert other_resp.released is False, (
                    "aborted_tool_stop must not release another session's parked actor"
                )
                assert other_sess.closed is False

            _ms_run_async_with_guards(
                _scenario(),
                test_id="test_robin_abort_preservation_normal_and_concurrent",
            )
        finally:
            _m_ve_gemini_common_store.set_dsh_store(prev_store)
            _ms_close_store(store)
            _ve_patch_global("_robin_send_abort_generation", orig_abort)
            _ve_patch_global("_robin_post_http2_grpc", orig_post_h2)
            _ve_patch_global(
                "_robin_resolve_response_id_via_list_turns", orig_resolve_rc
            )
            _ms_restore_globals(snap)


@selftest("gemini.robin", inline=True)
def test_robin_pq_rollover_clears_buffer_and_handles_corrupt_gzip() -> None:
    """BUG_REPRO (P0-1 & P0-2): pq_rollover must clear decoder._buf and corrupt gzip must be contained across all decode paths."""
    snap = _ms_snapshot_and_clear_globals()
    with tempfile.TemporaryDirectory() as tmpdir:
        db_path = Path(tmpdir) / "dsh_ms_rollover.sqlite3"
        store = _m_ve_gemini_common_store._GeminiDshStore(db_path)
        prev_store = _m_ve_gemini_common_store.set_dsh_store(store)
        try:

            async def _scenario() -> None:
                client, spec = _ms_make_client()
                pb_answer = _ms_build_pq_frame(
                    "c_ms_ro_01",
                    "r_ms_ro_01",
                    "rc_ms_ro_01",
                    "rollover clean answer",
                    completed=True,
                )
                # Strip the 5-byte uncompressed gRPC header to get raw protobuf payload, then repack compressed.
                raw_pb = pb_answer[5:]
                valid_gz_frame = _m_ve_gemini_common_protobuf._robin_pack_grpc_frames(
                    [raw_pb], compress=True
                )
                assert valid_gz_frame[0] == 1

                # (a) Real _consume_robin_attempt_events with unclosed compressed prefix before pq_rollover
                fake_sess = _ms_FakeHttpSession()
                fake_resp = _ms_FakeResponse()
                run = _m_ve_gemini_robin_projectors._RobinRunState(
                    run_id="run_ms_rollover_01",
                    session_key="sess_ms_rollover",
                    client_session_id="sess_ms_rollover",
                    principal_id="cred_ms_01",
                )
                decoder = _m_ve_gemini_robin_stream_decoder._RobinStreamDecoder(
                    model_id=spec.public_id,
                    completion_id="chatcmpl_ms_ro_01",
                    created=1700000000,
                    run=run,
                )
                actor = _m_ve_gemini_robin_actor._RobinRunActor(
                    run=run,
                    decoder=decoder,
                    http_session=cast(Any, fake_sess),
                    response=fake_resp,
                    iterator=cast(Any, _ms_QueuedAsyncIter([])),
                    credential_id="cred_ms_01",
                    access_token="tok_ms_01",
                    device_id="dev_ms_01",
                    session_id="sess_ms_rollover",
                    session_key="sess_ms_rollover",
                    boot_key="boot_ms_rollover",
                    full_key="full_ms_rollover",
                )
                # Partial compressed frame claiming 20 bytes so appending valid_gz_frame triggers gzip error if not cleared.
                unclosed_prefix = b"\x01\x00\x00\x00\x14\x1f\x8b\x08\x00\x00"
                decoder._buf.extend(unclosed_prefix)
                actor.mux_queue.put_nowait(("pq_rollover", None))
                actor.mux_queue.put_nowait(("pq", valid_gz_frame))

                loop_state = client._StreamLoopState(
                    spec=spec,
                    base_payload=_ms_make_base_payload(
                        "sess_ms_rollover", query_text="rollover test"
                    ),
                    messages=[{"role": "user", "content": "rollover test"}],
                    request=None,
                    completion_id="chatcmpl_ms_ro_01",
                    created_ts=1700000000,
                    session_key="sess_ms_rollover",
                    boot_key="boot_ms_rollover",
                    full_key="full_ms_rollover",
                    robin_tools=[],
                    has_robin_tools=False,
                    prompt_context="",
                    dsh_sandbox_mode="",
                    dsh_approval_policy="",
                    active_principal="cred_ms_01",
                    is_auxiliary_req=False,
                    is_compaction_req=False,
                    mid_turn_compacted=False,
                    tail_human_user_texts=[],
                    tail_human_attachments=[],
                    idle_reminder_interval=60.0,
                    pre_identity_timeout=10.0,
                    poll_wait_timeout=1.0,
                )
                attempt = _m_ve_gemini_robin_state._RobinAttemptContext(
                    attempt_index=0,
                    actor=actor,
                    decoder=decoder,
                    run=run,
                    session_id="sess_ms_rollover",
                    session_key="sess_ms_rollover",
                    boot_key="boot_ms_rollover",
                    full_key="full_ms_rollover",
                    messages=[{"role": "user", "content": "rollover test"}],
                    flush_cached_actor_only=True,
                )
                chunks: list[bytes] = []
                async for out_b in client._consume_robin_attempt_events(
                    loop_state, attempt
                ):
                    chunks.append(out_b)
                combined = b"".join(chunks).decode("utf-8", errors="replace")
                assert "rollover clean answer" in combined, (
                    f"expected decoded answer after pq_rollover, got {combined!r}"
                )

                # (b) Corrupt gzip frame containment across feed_bytes, feed_ert_bytes, _pre_scan_pq_bytes, and remote_identity scan
                corrupt_body = (
                    b"\x1f\x8b\x08\x00\x00\x00\x00\x00\x00\x03\xff\xff\xff\xff"
                )
                corrupt_gz_frame = (
                    b"\x01" + len(corrupt_body).to_bytes(4, "big") + corrupt_body
                )

                got_pq_err = False
                try:
                    decoder.feed_bytes(corrupt_gz_frame)
                except _m_ve_gemini_common_models.GeminiStreamError:
                    got_pq_err = True
                assert got_pq_err is True, (
                    "feed_bytes must convert corrupt gzip to GeminiStreamError"
                )
                assert len(decoder._buf) == 0, (
                    "feed_bytes must clear decoder._buf after corrupt gzip error"
                )

                got_ert_desync = False
                try:
                    decoder.feed_ert_bytes(corrupt_gz_frame)
                except _m_ve_gemini_common_protobuf._RobinGrpcFrameDesyncError:
                    got_ert_desync = True
                assert got_ert_desync is True, (
                    "feed_ert_bytes must convert corrupt gzip to _RobinGrpcFrameDesyncError"
                )
                assert len(decoder._ert_buf) == 0, (
                    "feed_ert_bytes must clear decoder._ert_buf after corrupt gzip error"
                )

                # _pre_scan_pq_bytes: non-empty decoder._buf short-circuits, and corrupt frame returns False without raising
                decoder._buf.extend(b"\x00\x00")
                assert (
                    client._pre_scan_pq_bytes(loop_state, attempt, valid_gz_frame)
                    is False
                )
                decoder._buf.clear()
                assert (
                    client._pre_scan_pq_bytes(loop_state, attempt, corrupt_gz_frame)
                    is False
                )

                # _robin_ensure_attempt_remote_identity: clears scan_buf across pq_rollover / corrupt gzip and retains mux_queue items
                run_id_scan = _m_ve_gemini_robin_projectors._RobinRunState(
                    run_id="run_ms_idscan_01",
                    session_key="sess_ms_idscan",
                    client_session_id="sess_ms_idscan",
                    principal_id="cred_ms_01",
                )
                dec_id_scan = _m_ve_gemini_robin_stream_decoder._RobinStreamDecoder(
                    model_id=spec.public_id,
                    completion_id="chatcmpl_ms_idscan",
                    created=1700000000,
                    run=run_id_scan,
                )
                actor_id_scan = _m_ve_gemini_robin_actor._RobinRunActor(
                    run=run_id_scan,
                    decoder=dec_id_scan,
                    http_session=cast(Any, _ms_FakeHttpSession()),
                    response=_ms_FakeResponse(),
                    iterator=cast(Any, _ms_QueuedAsyncIter([])),
                    credential_id="cred_ms_01",
                    access_token="tok_ms_01",
                    device_id="dev_ms_01",
                    session_id="sess_ms_idscan",
                    session_key="sess_ms_idscan",
                    boot_key="boot_ms_idscan",
                    full_key="full_ms_idscan",
                )
                actor_id_scan.mux_queue.put_nowait(("pq", corrupt_gz_frame))
                actor_id_scan.mux_queue.put_nowait(("pq", unclosed_prefix))
                actor_id_scan.mux_queue.put_nowait(("pq_rollover", None))
                actor_id_scan.mux_queue.put_nowait(("pq", valid_gz_frame))
                att_id_scan = _m_ve_gemini_robin_state._RobinAttemptContext(
                    attempt_index=0,
                    actor=actor_id_scan,
                    decoder=dec_id_scan,
                    run=run_id_scan,
                    session_id="sess_ms_idscan",
                    session_key="sess_ms_idscan",
                    boot_key="boot_ms_idscan",
                    full_key="full_ms_idscan",
                    messages=[{"role": "user", "content": "id scan"}],
                    flush_cached_actor_only=True,
                )
                (
                    cid_out,
                    rid_out,
                ) = await _m_ve_gemini_robin_state._robin_ensure_attempt_remote_identity(
                    att_id_scan, wait_seconds=0.05
                )
                assert cid_out == "c_ms_ro_01" and rid_out == "r_ms_ro_01", (
                    f"expected (c_ms_ro_01, r_ms_ro_01), got ({cid_out!r}, {rid_out!r})"
                )
                assert actor_id_scan.mux_queue.qsize() == 4, (
                    f"expected all 4 mux_queue items retained, got {actor_id_scan.mux_queue.qsize()}"
                )

            _ms_run_async_with_guards(
                _scenario(),
                test_id="test_robin_pq_rollover_clears_buffer_and_handles_corrupt_gzip",
            )
        finally:
            _m_ve_gemini_common_store.set_dsh_store(prev_store)
            _ms_close_store(store)
            _ms_restore_globals(snap)


@selftest("gemini.robin", inline=True)
def test_cancel_attribution_six_entries_server_shutdown_and_need_remote_abort_gating() -> (
    None
):
    """Verify SERVER_SHUTTING_DOWN.is_set(), write-once cancel attribution, and strict need_remote_abort gating."""
    with tempfile.TemporaryDirectory() as tmpdir:
        db_path = Path(tmpdir) / "test_cancel_attr.db"
        store = _m_ve_gemini_common_store._GeminiDshStore(db_path)
        prev_store = _m_ve_gemini_common_store.get_dsh_store()
        _m_ve_gemini_common_store.set_dsh_store(store)
        snap = _ms_snapshot_and_clear_globals()
        orig_abort = _ve_get_global("_robin_send_abort_generation")
        orig_dbg = _ve_get_global("_gemini_debug_log_event")
        orig_shutdown = _ve_get_global("SERVER_SHUTTING_DOWN")
        abort_calls: list[tuple[str, str]] = []
        debug_events: list[tuple[str, dict[str, object]]] = []

        async def _fake_abort(
            _sess: object,
            _tok: str,
            conv_id: str,
            req_id: str,
            **_kw: object,
        ) -> tuple[bool, int, int | None, str]:
            abort_calls.append((conv_id, req_id))
            return True, 200, 0, ""

        def _capture_dbg(
            _sid: str, event_name: str, payload: dict[str, object]
        ) -> None:
            debug_events.append((event_name, dict(payload)))

        def _make_attr_actor(
            *, run_id: str, conv_id: str, req_id: str
        ) -> tuple[
            _m_ve_gemini_robin_actor._RobinRunActor,
            _m_ve_gemini_robin_stream_decoder._RobinStreamDecoder,
            _m_ve_gemini_robin_projectors._RobinRunState,
        ]:
            run_obj = _m_ve_gemini_robin_projectors._RobinRunState(
                run_id=run_id,
                session_key="sess_ms_attr",
                client_session_id="sess_ms_attr",
                principal_id="cred_ms_attr",
            )
            run_obj.conversation_id = conv_id
            run_obj.request_id = req_id
            dec_obj = _m_ve_gemini_robin_stream_decoder._RobinStreamDecoder(
                model_id="gemini-3-flash-preview",
                completion_id="chatcmpl_ms_attr",
                created=1700000000,
                run=run_obj,
            )
            dec_obj.conversation_id = conv_id
            dec_obj.request_id = req_id
            actor_obj = _m_ve_gemini_robin_actor._RobinRunActor(
                run=run_obj,
                decoder=dec_obj,
                http_session=cast(
                    _m_ve_gemini_robin_client.aiohttp.ClientSession,
                    _ms_FakeHttpSession(),
                ),
                response=_ms_FakeResponse(),
                iterator=_ms_QueuedAsyncIter([]),
                credential_id="cred_ms_attr",
                access_token="tok_ms_attr",
                device_id="dev_ms_attr",
                session_id="sess_ms_attr",
                session_key="sess_ms_attr",
                boot_key="boot_ms_attr",
                full_key="full_ms_attr",
            )
            return actor_obj, dec_obj, run_obj

        _ve_patch_global("_robin_send_abort_generation", _fake_abort)
        _ve_patch_global("_gemini_debug_log_event", _capture_dbg)

        orig_reconcile = _ve_get_global("_robin_reconcile_via_list_turns")
        orig_post_grpc = _ve_get_global("_robin_post_http2_grpc")

        async def _fake_reconcile(*_a: object, **_kw: object) -> dict[str, object]:
            return {"ok": True, "turns": []}

        async def _fake_post_grpc(*_a: object, **_kw: object) -> object:
            return _m_ve_gemini_robin_h2_mux._robin_synthetic_response(200, "")

        _ve_patch_global("_robin_reconcile_via_list_turns", _fake_reconcile)
        _ve_patch_global("_robin_post_http2_grpc", _fake_post_grpc)

        try:

            async def _scenario() -> None:
                client, spec = _ms_make_client()

                def _make_loop_state(
                    *, session_key: str, req_obj: _ms_FakeRequest | None
                ) -> _m_ve_gemini_robin_client.GeminiHTTPClient._StreamLoopState:
                    return client._StreamLoopState(
                        spec=spec,
                        base_payload=_ms_make_base_payload(
                            session_key, query_text="attr test"
                        ),
                        messages=[{"role": "user", "content": "attr test"}],
                        request=req_obj,
                        completion_id="chatcmpl_ms_attr",
                        created_ts=1700000000,
                        session_key=session_key,
                        boot_key=session_key,
                        full_key=session_key,
                        robin_tools=[],
                        has_robin_tools=False,
                        prompt_context="",
                        dsh_sandbox_mode="",
                        dsh_approval_policy="",
                        active_principal="cred_ms_attr",
                        is_auxiliary_req=False,
                        is_compaction_req=False,
                        mid_turn_compacted=False,
                        tail_human_user_texts=[],
                        tail_human_attachments=[],
                        idle_reminder_interval=60.0,
                        pre_identity_timeout=10.0,
                        poll_wait_timeout=1.0,
                    )

                # 1. _is_server_shutting_down() must inspect threading.Event.is_set(), not bool(Event).
                ev_off = threading.Event()
                _ve_patch_global("SERVER_SHUTTING_DOWN", ev_off)
                assert client._is_server_shutting_down() is False, (
                    "unset threading.Event must NOT evaluate as shutting down"
                )
                ev_off.set()
                assert client._is_server_shutting_down() is True
                ev_off.clear()
                assert client._is_server_shutting_down() is False

                # 2. Write-once cancel_trigger + disconnected=False must NOT trigger AbortGeneration
                # and must persist FAILED/TERMINAL/CLOSED locally.
                actor_a, dec_a, run_a = _make_attr_actor(
                    run_id="run_ms_attr_internal",
                    conv_id="c_ms_attr_internal",
                    req_id="r_ms_attr_internal",
                )
                store.save_run(run_a)
                att_a = _m_ve_gemini_robin_state._RobinAttemptContext(
                    attempt_index=0,
                    actor=actor_a,
                    decoder=dec_a,
                    run=run_a,
                    session_id="sess_ms_attr_a",
                    session_key="sess_ms_attr_a",
                    boot_key="boot_ms_attr_a",
                    full_key="full_ms_attr_a",
                    messages=[{"role": "user", "content": "attr internal"}],
                    flush_cached_actor_only=True,
                )
                req_a = _ms_FakeRequest(disconnected=False)
                trigger_1, disc_1 = await client._attribute_stream_cancellation(
                    stage="run_robin_stream_cancelled",
                    request=req_a,
                    session_id="sess_ms_attr_a",
                    actor=actor_a,
                    attempt=att_a,
                )
                assert trigger_1 == "internal_task_cancelled"
                assert disc_1 is False
                assert att_a.cancel_trigger == "internal_task_cancelled"
                assert att_a.client_disconnected is False

                # Subsequent call even after request becomes disconnected must respect write-once.
                req_a.set_disconnected(True)
                trigger_2, _disc_2 = await client._attribute_stream_cancellation(
                    stage="managed_stream_aclose_unstarted",
                    request=req_a,
                    session_id="sess_ms_attr_a",
                    actor=actor_a,
                    attempt=att_a,
                )
                assert trigger_2 == "internal_task_cancelled", (
                    f"write-once cancel_trigger must not be overwritten, got {trigger_2!r}"
                )
                assert att_a.client_disconnected is False
                assert any(n == "robin_stream_cancelled" for n, _ in debug_events)

                await client._cleanup_robin_attempt(
                    _make_loop_state(session_key="sess_ms_attr_a", req_obj=req_a),
                    att_a,
                )
                assert abort_calls == [], (
                    f"internal_task_cancelled must NOT fire AbortGeneration, got {abort_calls}"
                )
                assert run_a.outcome_state == "FAILED"
                assert run_a.execution_state == "TERMINAL"
                assert run_a.attachment_state == "CLOSED"
                assert run_a.finalization_state == "CLOSED"
                assert run_a.cancellation_state == "NONE"
                persisted_a = _ms_query_run_states(db_path, run_a.run_id)
                assert persisted_a == ("FAILED", "NONE"), (
                    f"expected persisted ('FAILED', 'NONE'), got {persisted_a!r}"
                )

                # 3. PRESERVATION: confirmed disconnected=True still fires AbortGeneration.
                actor_b, dec_b, run_b = _make_attr_actor(
                    run_id="run_ms_attr_real_disc",
                    conv_id="c_ms_attr_real_disc",
                    req_id="r_ms_attr_real_disc",
                )
                store.save_run(run_b)
                att_b = _m_ve_gemini_robin_state._RobinAttemptContext(
                    attempt_index=0,
                    actor=actor_b,
                    decoder=dec_b,
                    run=run_b,
                    session_id="sess_ms_attr_b",
                    session_key="sess_ms_attr_b",
                    boot_key="boot_ms_attr_b",
                    full_key="full_ms_attr_b",
                    messages=[{"role": "user", "content": "attr real disc"}],
                    flush_cached_actor_only=True,
                )
                req_b = _ms_FakeRequest(disconnected=True)
                trigger_b, disc_b = await client._attribute_stream_cancellation(
                    stage="run_robin_stream_cancelled",
                    request=req_b,
                    session_id="sess_ms_attr_b",
                    actor=actor_b,
                    attempt=att_b,
                )
                assert trigger_b == "client_disconnected" and disc_b is True
                assert att_b.client_disconnected is True
                await client._cleanup_robin_attempt(
                    _make_loop_state(session_key="sess_ms_attr_b", req_obj=req_b),
                    att_b,
                )
                assert abort_calls == [
                    ("c_ms_attr_real_disc", "r_ms_attr_real_disc")
                ], (
                    f"confirmed client_disconnected must fire AbortGeneration, got {abort_calls}"
                )

                # 4. _cleanup_failed_post_open_stream(abort_remote=False) skips AbortGeneration
                # and persists local FAILED/TERMINAL/CLOSED.
                abort_calls.clear()
                actor_c, _dec_c, run_c = _make_attr_actor(
                    run_id="run_ms_attr_post_open",
                    conv_id="c_ms_attr_post_open",
                    req_id="r_ms_attr_post_open",
                )
                store.save_run(run_c)
                opened_c = _m_ve_gemini_robin_actor._GeminiOpenedStream(
                    session=actor_c.http_session,
                    response=actor_c.response,
                    iterator=actor_c.iterator,
                    prefetched_chunks=[],
                    credential_id="cred_ms_attr",
                    access_token="tok_ms_attr",
                    backend=_m_ve_gemini_robin_client.GEMINI_BACKEND_ROBIN,
                )
                await client._cleanup_failed_post_open_stream(
                    opened=opened_c,
                    actor=actor_c,
                    handover_ert_resp=None,
                    steer_done_event=None,
                    steer_drain_task=None,
                    abort_remote=False,
                )
                assert abort_calls == []
                assert run_c.outcome_state == "FAILED"
                assert run_c.execution_state == "TERMINAL"
                assert run_c.attachment_state == "CLOSED"
                persisted_c = _ms_query_run_states(db_path, run_c.run_id)
                assert persisted_c == ("FAILED", "NONE"), (
                    f"expected persisted ('FAILED', 'NONE'), got {persisted_c!r}"
                )

                # 5. SERVER_SHUTTING_DOWN.set() -> _attribute_stream_cancellation -> _cleanup_robin_attempt
                # produces trigger="server_shutdown", skips AbortGeneration, persists FAILED/TERMINAL.
                abort_calls.clear()
                ev_off.set()
                try:
                    actor_d, dec_d, run_d = _make_attr_actor(
                        run_id="run_ms_attr_shutdown",
                        conv_id="c_ms_attr_shutdown",
                        req_id="r_ms_attr_shutdown",
                    )
                    store.save_run(run_d)
                    att_d = _m_ve_gemini_robin_state._RobinAttemptContext(
                        attempt_index=0,
                        actor=actor_d,
                        decoder=dec_d,
                        run=run_d,
                        session_id="sess_ms_attr_d",
                        session_key="sess_ms_attr_d",
                        boot_key="boot_ms_attr_d",
                        full_key="full_ms_attr_d",
                        messages=[{"role": "user", "content": "attr shutdown"}],
                        flush_cached_actor_only=True,
                    )
                    req_d = _ms_FakeRequest(disconnected=True)
                    trig_d, _disc_d = await client._attribute_stream_cancellation(
                        stage="run_robin_stream_cancelled",
                        request=req_d,
                        session_id="sess_ms_attr_d",
                        actor=actor_d,
                        attempt=att_d,
                    )
                    assert trig_d == "server_shutdown"
                    assert att_d.cancel_trigger == "server_shutdown"
                    assert att_d.client_disconnected is False
                    await client._cleanup_robin_attempt(
                        _make_loop_state(session_key="sess_ms_attr_d", req_obj=req_d),
                        att_d,
                    )
                    assert abort_calls == []
                    assert run_d.outcome_state == "FAILED"
                    assert run_d.execution_state == "TERMINAL"
                    assert _ms_query_run_states(db_path, run_d.run_id) == (
                        "FAILED",
                        "NONE",
                    )
                finally:
                    ev_off.clear()

                # 6. Started stream closed via aclose() (GeneratorExit) when request.is_disconnected()==False
                # must NOT set client_disconnected=True and must NOT fire AbortGeneration.
                abort_calls.clear()
                actor_e, dec_e, run_e = _make_attr_actor(
                    run_id="run_ms_attr_genexit_connected",
                    conv_id="c_ms_attr_genexit_connected",
                    req_id="r_ms_attr_genexit_connected",
                )
                store.save_run(run_e)
                req_e = _ms_FakeRequest(disconnected=False)
                actor_e.mux_queue.put_nowait(
                    (
                        "pq",
                        _ms_build_pq_frame(
                            text="partial",
                            conv_id="c_ms_attr_genexit_connected",
                            req_id="r_ms_attr_genexit_connected",
                            resp_id="resp_ms_attr_e",
                        ),
                    )
                )
                att_e = _m_ve_gemini_robin_state._RobinAttemptContext(
                    attempt_index=0,
                    actor=actor_e,
                    decoder=dec_e,
                    run=run_e,
                    session_id="sess_ms_attr_e",
                    session_key="sess_ms_attr_e",
                    boot_key="boot_ms_attr_e",
                    full_key="full_ms_attr_e",
                    messages=[{"role": "user", "content": "genexit connected"}],
                    flush_cached_actor_only=True,
                )
                loop_state_e = _make_loop_state(
                    session_key="sess_ms_attr_e", req_obj=req_e
                )
                gen_e = client._run_robin_stream(loop_state_e, att_e)
                first_chunk = await gen_e.__anext__()
                assert first_chunk
                await gen_e.aclose()
                assert abort_calls == [], (
                    f"GeneratorExit with is_disconnected()==False must NOT fire AbortGeneration, got {abort_calls}"
                )
                assert att_e.client_disconnected is False
                assert run_e.outcome_state == "FAILED"
                assert run_e.execution_state == "TERMINAL"

                cur_t = asyncio.current_task()
                bg_tasks = [t for t in asyncio.all_tasks() if t is not cur_t]
                if bg_tasks:
                    await asyncio.wait_for(
                        asyncio.gather(*bg_tasks, return_exceptions=True),
                        timeout=1.0,
                    )

            _ms_run_async_with_guards(
                _scenario(),
                test_id="test_cancel_attribution_six_entries_server_shutdown_and_need_remote_abort_gating",
            )
        finally:
            _ve_patch_global("_robin_send_abort_generation", orig_abort)
            _ve_patch_global("_robin_reconcile_via_list_turns", orig_reconcile)
            _ve_patch_global("_robin_post_http2_grpc", orig_post_grpc)
            _ve_patch_global("_gemini_debug_log_event", orig_dbg)
            _ve_patch_global("SERVER_SHUTTING_DOWN", orig_shutdown)
            _m_ve_gemini_common_store.set_dsh_store(prev_store)
            _ms_close_store(store)
            _ms_restore_globals(snap)

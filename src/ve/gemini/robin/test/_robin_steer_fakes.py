"""Shared deterministic fakes and wire helpers for Robin steer inline self-tests."""

from __future__ import annotations

import asyncio
import inspect
import logging
import time
from typing import Awaitable, Callable, Sequence, cast

import aiohttp
from starlette.responses import Response

import ve.core.config as _m_ve_core_config
import ve.gemini.common.contracts as _m_ve_gemini_common_contracts
import ve.gemini.common.models as _m_ve_gemini_common_models
import ve.gemini.common.protobuf as _m_ve_gemini_common_protobuf
import ve.gemini.robin.actor as _m_ve_gemini_robin_actor
import ve.gemini.robin.client as _m_ve_gemini_robin_client
import ve.gemini.robin.projectors as _m_ve_gemini_robin_projectors
import ve.gemini.robin.state as _m_ve_gemini_robin_state
import ve.gemini.robin.stream_decoder as _m_ve_gemini_robin_stream_decoder

_SF46_PNG_1X1_B64 = "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mNk+A8AAQUBAScY42YAAAAASUVORK5CYII="
_SF46_PNG_DATA_URL = f"data:image/png;base64,{_SF46_PNG_1X1_B64}"
_SF46_CRED_ID = "cred_selftest_steer_f46_01"
_SF46_DEVICE_ID = "00000000-0000-4000-8000-000000000046"


def _sf46_decode_fields(raw: bytes) -> dict[int, list[tuple[int, object]]]:
    """Decode top-level protobuf fields into `{field_no: [(wire_type, value), ...]}`."""
    out: dict[int, list[tuple[int, object]]] = {}
    for fno, wtype, val in _m_ve_gemini_common_protobuf._pb_iter_fields(raw):
        out.setdefault(fno, []).append((wtype, val))
    return out


def _sf46_build_completed_pq_frame(
    conv_id: str,
    req_id: str,
    resp_id: str,
    answer_text: str,
) -> bytes:
    """Build a minimal completed ProcessQuery response frame carrying `(conv_id, req_id, resp_id, answer_text)`."""
    pb_b = _m_ve_gemini_common_protobuf._pb_bytes_field
    pb_v = _m_ve_gemini_common_protobuf._pb_varint_field
    inner_cand = pb_b(1, resp_id) + pb_b(2, pb_b(1, answer_text)) + pb_v(19, 2)
    inner_1003 = pb_b(2, pb_b(1, conv_id) + pb_b(2, req_id)) + pb_b(1, inner_cand)
    frames = [
        pb_b(1003, pb_b(1, inner_1003)),
        pb_b(1006, pb_v(1, 1)),
    ]
    return b"".join(b"\x00" + len(fr).to_bytes(4, "big") + fr for fr in frames)


class _Sf46DummySession:
    """Lightweight aiohttp.ClientSession stand-in tracking close state for zero-leak assertions."""

    def __init__(self) -> None:
        self.closed = False
        self.close_calls = 0

    async def close(self) -> None:
        self.closed = True
        self.close_calls += 1


class _Sf46DummyResp:
    """Lightweight HTTP response stand-in implementing `_RobinErtResponseProtocol`."""

    def __init__(self) -> None:
        self.keep_open = True
        self.released = False
        self._done = False
        self._ended = False
        self._last_data_monotonic = 0.0
        self._write_guard: object | None = None
        self.content = self

    @property
    def is_closed_or_ended(self) -> bool:
        return bool(self._done or self._ended or self.released)

    @property
    def last_data_monotonic(self) -> float:
        return self._last_data_monotonic

    def set_write_guard(self, guard: object) -> None:
        self._write_guard = guard

    def preserve_for_handover(self, enable: bool = True) -> None:
        self.keep_open = bool(enable)

    async def iter_any(self):
        if False:
            yield b""

    def release(self) -> None:
        self.released = True
        self._done = True

    async def arelease(self, *, reset: bool | None = None) -> None:
        _ = reset
        self.release()


class _Sf46GateIter:
    """Async byte-frame iterator gated by an asyncio.Event to control dual-stream interleaving."""

    def __init__(self, frame: bytes, gate: asyncio.Event | None = None) -> None:
        self._frame = frame
        self._gate = gate
        self._sent = False

    def __aiter__(self) -> _Sf46GateIter:
        return self

    async def __anext__(self) -> bytes:
        if self._sent:
            raise StopAsyncIteration
        if self._gate is not None:
            await self._gate.wait()
        self._sent = True
        return self._frame


class _RobinSteerFakeManagedResp:
    """Parameterized managed response double implementing `_RobinManagedResponseProtocol`."""

    def __init__(
        self,
        *,
        fail_arelease: BaseException | None = None,
        fail_finish: BaseException | None = None,
        keep_open: bool = True,
    ) -> None:
        self.keep_open = keep_open
        self._fail_arelease = fail_arelease
        self._fail_finish = fail_finish
        self.preserved_vals: list[bool] = []
        self.finish_timeouts: list[float | None] = []
        self.arelease_resets: list[bool | None] = []
        self.arelease_called = False
        self.sync_released = False
        self.released = False
        self.release_calls = 0
        self.finish_calls = 0
        self.events: list[str] = []

    def preserve_for_handover(self, enable: bool = True, /) -> None:
        self.keep_open = bool(enable)
        self.preserved_vals.append(bool(enable))
        self.events.append(f"preserve:{bool(enable)}")

    async def finish_cleanly(self, timeout_seconds: float | None = None) -> None:
        self.finish_calls += 1
        self.finish_timeouts.append(timeout_seconds)
        self.events.append("finish_cleanly")
        if self._fail_finish is not None:
            raise self._fail_finish

    async def arelease(self, *, reset: bool | None = None) -> None:
        self.arelease_called = True
        self.arelease_resets.append(reset)
        self.events.append(f"arelease:{reset}")
        if self._fail_arelease is not None:
            raise self._fail_arelease
        self.released = True
        self.release_calls += 1

    def release(self) -> None:
        self.sync_released = True
        self.released = True
        self.release_calls += 1
        self.events.append("release")


class _RobinSteerFakeSyncOnlyResp:
    """Sync-only response double implementing only `release()` (not `arelease()`)."""

    def __init__(self, *, keep_open: bool = True) -> None:
        self.keep_open = bool(keep_open)
        self.release_calls = 0

    def release(self) -> None:
        self.release_calls += 1


class _RobinSteerFakeInflightConnect:
    """Parameterized stand-in for an in-flight ERT connect record holding an asyncio.Task."""

    def __init__(self, task: asyncio.Task[object]) -> None:
        self.task = task


class _RobinSteerFakeRunActor:
    """Parameterized actor stand-in exercising protocol-based sync release and parked registry ops."""

    def __init__(
        self,
        *,
        run_id: str,
        session_id: str = "",
        session_key: str = "",
        boot_key: str = "",
        full_key: str = "",
        credential_id: str = _SF46_CRED_ID,
        access_token: str = "",
        ert_response: object | None = None,
        response: object | None = None,
        http_session: object | None = None,
        pq_pump_task: asyncio.Task[object] | None = None,
        ert_pump_task: asyncio.Task[object] | None = None,
        presence_task: asyncio.Task[object] | None = None,
        ert_connect_inflight: object | None = None,
        recovery_event: asyncio.Event | None = None,
    ) -> None:
        self.run = _m_ve_gemini_robin_projectors._RobinRunState(
            run_id=run_id,
            session_key=session_key or f"sk_{run_id}",
            client_session_id=session_id or f"sid_{run_id}",
            principal_id=credential_id,
            boot_key=boot_key,
            full_key=full_key,
        )
        self.session_id = session_id or f"sid_{run_id}"
        self.session_key = session_key or f"sk_{run_id}"
        self.boot_key = boot_key
        self.full_key = full_key
        self.credential_id = credential_id
        self.access_token = access_token
        self.conversation_id = ""
        self.request_id = ""
        self.response_id = ""
        self.pending_tool_calls: list[dict[str, object]] = []
        self.decoder = _m_ve_gemini_robin_stream_decoder._RobinStreamDecoder(
            completion_id=f"cmpl_{run_id}",
            created=0,
            model_id="gemini-3.1-pro",
        )
        self.ert_response = ert_response
        self.response = response
        self.http_session = (
            http_session if http_session is not None else _Sf46DummySession()
        )
        self.unplanned_no_progress_failed = False
        self.pq_pump_task = pq_pump_task
        self.ert_pump_task = ert_pump_task
        self.presence_task = presence_task
        self.recovery_event = recovery_event
        self._ert_closing = False
        self._ert_connect_inflight = ert_connect_inflight
        self._ert_inflight_tasks: set[object] = set()
        self.relay_cancelled_reasons: list[str] = []
        self.mark_ert_closing_calls = 0

    def _relay_cancel_pending(self, reason: str) -> None:
        self.relay_cancelled_reasons.append(reason)

    def mark_ert_closing(self) -> asyncio.Task[object] | None:
        self.mark_ert_closing_calls += 1
        self._ert_closing = True
        rec = self._ert_connect_inflight
        self._ert_connect_inflight = None
        if rec is not None:
            task = getattr(rec, "task", None)
            try:
                cur_task: asyncio.Task[object] | None = asyncio.current_task()
            except RuntimeError:
                cur_task = None
            return _m_ve_gemini_robin_state._robin_cancel_task_safely(
                task,
                cur_task=cur_task,
                track_set=self._ert_inflight_tasks,
            )
        return None


class _RobinSteerFakeOpenedStream:
    """Factory helper building `_GeminiOpenedStream` instances for deterministic steer tests."""

    @staticmethod
    def build(
        *,
        frame: bytes,
        gate: asyncio.Event | None = None,
        session: _Sf46DummySession | None = None,
        response: _Sf46DummyResp | None = None,
        ert_response: _Sf46DummyResp | None = None,
        credential_id: str = _SF46_CRED_ID,
        access_token: str = "tok_selftest_steer",
        device_id: str = _SF46_DEVICE_ID,
        mux_queue: asyncio.Queue[object] | None = None,
    ) -> _m_ve_gemini_robin_actor._GeminiOpenedStream:
        sess = session if session is not None else _Sf46DummySession()
        resp = response if response is not None else _Sf46DummyResp()
        it = _Sf46GateIter(frame, gate=gate)
        return _m_ve_gemini_robin_actor._GeminiOpenedStream(
            backend=_m_ve_core_config.GEMINI_BACKEND_ROBIN,
            session=cast(aiohttp.ClientSession, sess),
            response=resp,
            prefetched_chunks=[],
            iterator=it,
            ert_response=ert_response,
            ert_iterator=None,
            mux_queue=mux_queue,
            credential_id=credential_id,
            access_token=access_token,
            server_token="",
            device_id=device_id,
            bard_mode_id="",
            mode_category=0,
        )


class _RobinSteerFakeNeverIter:
    """Async iterator that blocks on a gate event and terminates without yielding."""

    def __init__(self, gate: asyncio.Event) -> None:
        self._gate = gate

    def __aiter__(self) -> _RobinSteerFakeNeverIter:
        return self

    async def __anext__(self) -> bytes:
        await self._gate.wait()
        raise StopAsyncIteration


class _RobinSteerFakeErtResp(_Sf46DummyResp):
    """Parameterized ERT/loopback response double covering writable, loopback, and failure scenarios."""

    def __init__(
        self,
        *,
        writer: asyncio.StreamWriter | None = None,
        chunks: Sequence[bytes] | None = None,
        iter_sleep_s: float = 0.0,
        closed: bool = False,
        always_open: bool = False,
        status: int = 200,
        keep_open: bool = True,
        fail_preserve_on_enable: BaseException | None = None,
        fail_send_exc: BaseException | None = None,
        fail_arelease_exc: BaseException | None = None,
        on_send_frames: Callable[[list[bytes]], Awaitable[None] | None] | None = None,
    ) -> None:
        super().__init__()
        self._write: asyncio.StreamWriter | None = writer
        self._chunks: list[bytes] = list(chunks or [])
        self._iter_sleep_s = float(iter_sleep_s)
        self.closed = bool(closed)
        self._always_open = bool(always_open)
        self.status = int(status)
        self.keep_open = bool(keep_open)
        self._fail_preserve_on_enable = fail_preserve_on_enable
        self._fail_send_exc = fail_send_exc
        self._fail_arelease_exc = fail_arelease_exc
        self._on_send_frames = on_send_frames
        self.sent_frames: list[bytes] = []
        self.preserved_vals: list[bool] = []
        self.arelease_called = False
        self.sync_released = False

    @property
    def is_closed_or_ended(self) -> bool:
        if self._always_open:
            return False
        return bool(self._done or self._ended or self.closed or self.released)

    def preserve_for_handover(self, enable: bool = True, /) -> None:
        self.preserved_vals.append(bool(enable))
        if enable and self._fail_preserve_on_enable is not None:
            raise self._fail_preserve_on_enable
        self.keep_open = bool(enable)

    async def iter_any(self):
        for ch in self._chunks:
            self._last_data_monotonic = time.monotonic()
            yield ch
        if self._iter_sleep_s > 0.0:
            await asyncio.sleep(self._iter_sleep_s)
            if not self._chunks:
                yield b""

    async def send_grpc_frames(
        self, frames: list[bytes], *, end_stream: bool = False, **_kw: object
    ) -> None:
        _ = end_stream
        if callable(self._write_guard) and not self._write_guard():
            raise RuntimeError("write blocked by closing guard")
        if self._on_send_frames is not None:
            cb_res = self._on_send_frames(frames)
            if inspect.isawaitable(cb_res):
                await cb_res
        if self._fail_send_exc is not None:
            raise self._fail_send_exc
        self.sent_frames.extend(frames)

    def release(self) -> None:
        self._done = True
        self.closed = True
        self.released = True
        self.sync_released = True
        w = self._write
        self._write = None
        if w is not None:
            try:
                w.close()
            except Exception:
                pass

    async def arelease(self, *, reset: bool | None = None) -> None:
        _ = reset
        self.arelease_called = True
        if self._fail_arelease_exc is not None:
            raise self._fail_arelease_exc
        w = self._write
        self.release()
        if w is not None:
            try:
                await asyncio.wait_for(
                    w.wait_closed(),
                    timeout=_m_ve_gemini_common_models._ROBIN_TRANSPORT_CLOSE_TIMEOUT_S,
                )
            except Exception:
                pass


class _RobinSteerFakeSlowWriter:
    """Parameterized stream writer double for bounded close/cancel tests."""

    def __init__(
        self,
        *,
        sleep_s: float = 0.0,
        on_wait_closed: Callable[[], None] | None = None,
    ) -> None:
        self._sleep_s = float(sleep_s)
        self._on_wait_closed = on_wait_closed
        self.closed = False
        self.wait_closed_called = False

    def close(self) -> None:
        self.closed = True

    async def wait_closed(self) -> None:
        self.wait_closed_called = True
        if self._on_wait_closed is not None:
            self._on_wait_closed()
        if self._sleep_s > 0.0:
            await asyncio.sleep(self._sleep_s)


class _RobinSteerFakeMux:
    """Parameterized HTTP/2 mux double for `aclose_all_live` and cleanup tests."""

    def __init__(
        self,
        *,
        writer: object | None = None,
        reader_task: asyncio.Task[None] | None = None,
        close_writer_on_nowait: bool = False,
    ) -> None:
        self.writer = writer
        self._reader_task = reader_task
        self._close_writer_on_nowait = bool(close_writer_on_nowait)
        self.closed = False

    def close_nowait(self) -> None:
        self.closed = True
        if self._close_writer_on_nowait and self.writer is not None:
            close_fn = getattr(self.writer, "close", None)
            if callable(close_fn):
                close_fn()


class _RobinSteerFakeCaptureHandler(logging.Handler):
    """Log handler capturing formatted debug messages into a caller-provided list."""

    def __init__(self, sink: list[str], level: int = logging.DEBUG) -> None:
        super().__init__(level=level)
        self._sink = sink

    def emit(self, record: logging.LogRecord) -> None:
        self._sink.append(record.getMessage())


class _RobinSteerFakeOAuthStore:
    """Minimal OAuth token store double validating a single expected token."""

    def __init__(self, valid_token: str) -> None:
        self._valid_token = valid_token

    def is_token_valid(self, token: str) -> bool:
        return token == self._valid_token


class _RobinSteerFakeHttpResp:
    """Minimal async-context HTTP response double for 401/429 retry tests."""

    def __init__(
        self,
        *,
        status: int,
        body: bytes,
        headers: dict[str, str] | None = None,
    ) -> None:
        self.status = int(status)
        self._body = body
        self.headers: dict[str, str] = dict(headers or {})
        self.released = False

    async def __aenter__(self) -> _RobinSteerFakeHttpResp:
        return self

    async def __aexit__(self, exc_type: object, exc: object, tb: object) -> None:
        _ = (exc_type, exc, tb)

    async def read(self) -> bytes:
        return self._body

    def release(self) -> None:
        self.released = True


class _RobinSteerFakeHttpSession:
    """Minimal HTTP session double returning a configured `_RobinSteerFakeHttpResp` on `post()`."""

    def __init__(
        self,
        *,
        status: int,
        body: bytes,
        headers: dict[str, str] | None = None,
    ) -> None:
        self._status = int(status)
        self._body = body
        self._headers: dict[str, str] = dict(headers or {})
        self.post_count = 0

    def post(
        self,
        url: str,
        *,
        data: bytes = b"",
        headers: dict[str, str] | None = None,
        skip_auto_headers: object = None,
        timeout: aiohttp.ClientTimeout | None = None,
    ) -> _RobinSteerFakeHttpResp:
        _ = (url, data, headers, skip_auto_headers, timeout)
        self.post_count += 1
        return _RobinSteerFakeHttpResp(
            status=self._status,
            body=self._body,
            headers=self._headers,
        )


class _RobinSteerFakeBoomDetachActor(_m_ve_gemini_robin_actor._RobinRunActor):
    """`_RobinRunActor` double whose `detach_ert_channel_for_handover` raises a configured error."""

    detach_boom_exc: BaseException = RuntimeError("handover boom after ack")

    async def detach_ert_channel_for_handover(
        self,
    ) -> (
        tuple[
            _m_ve_gemini_common_contracts._RobinErtResponseProtocol,
            _m_ve_gemini_common_contracts._RobinErtByteIteratorProtocol,
            bytes,
            float,
        ]
        | None
    ):
        raise self.detach_boom_exc


class _RobinSteerFakeOpenClient(_m_ve_gemini_robin_client.GeminiHTTPClient):
    """Parameterized `GeminiHTTPClient` test double supporting stream-open and handover fault injection."""

    def __init__(
        self,
        *,
        credentials: list[_m_ve_gemini_common_models.GeminiOAuthCredential],
        backend: str | None = None,
        open_stream_fn: (
            Callable[
                [
                    _m_ve_gemini_common_models.GeminiModelSpec,
                    dict[str, object],
                ],
                Awaitable[
                    tuple[
                        _m_ve_gemini_robin_actor._GeminiOpenedStream | None,
                        Response | None,
                    ]
                ],
            ]
            | None
        ) = None,
        opened_stream: _m_ve_gemini_robin_actor._GeminiOpenedStream | None = None,
        fail_commit_exc: BaseException | None = None,
        fail_after_commit_exc: BaseException | None = None,
        on_after_commit: (
            Callable[
                [_m_ve_gemini_robin_client._SteerHandoverCommitResult],
                Awaitable[None] | None,
            ]
            | None
        ) = None,
        fail_reconcile_exc: BaseException | None = None,
        handover_ert_override: (
            tuple[
                _m_ve_gemini_common_contracts._RobinErtResponseProtocol | None,
                _m_ve_gemini_common_contracts._RobinErtByteIteratorProtocol | None,
                bytes,
                float,
                str,
            ]
            | None
        ) = None,
        fail_collect_superseded_exc: BaseException | None = None,
        on_aclose_opened_stream: (
            Callable[
                [_m_ve_gemini_robin_actor._GeminiOpenedStream | None, object | None],
                Awaitable[None] | None,
            ]
            | None
        ) = None,
    ) -> None:
        if backend is not None:
            super().__init__(credentials=credentials, backend=backend)
        else:
            super().__init__(credentials=credentials)
        self._open_stream_fn = open_stream_fn
        self._opened_stream = opened_stream
        self._fail_commit_exc = fail_commit_exc
        self._fail_after_commit_exc = fail_after_commit_exc
        self._on_after_commit = on_after_commit
        self._fail_reconcile_exc = fail_reconcile_exc
        self._handover_ert_override = handover_ert_override
        self._fail_collect_superseded_exc = fail_collect_superseded_exc
        self._on_aclose_opened_stream = on_aclose_opened_stream

    async def _open_stream(
        self,
        spec: _m_ve_gemini_common_models.GeminiModelSpec,
        base_payload: dict[str, object],
    ) -> tuple[
        _m_ve_gemini_robin_actor._GeminiOpenedStream | None,
        Response | None,
    ]:
        if self._open_stream_fn is not None:
            return await self._open_stream_fn(spec, base_payload)
        if self._opened_stream is not None:
            return self._opened_stream, None
        return await super()._open_stream(spec, base_payload)

    async def _commit_steer_handover(
        self,
        *,
        superseded_run: _m_ve_gemini_common_contracts.RobinRunStateProtocol | None,
        superseded_actor: _m_ve_gemini_common_contracts.RobinRunActorProtocol | None,
        next_run: _m_ve_gemini_robin_projectors._RobinRunState,
        next_opened: _m_ve_gemini_robin_actor._GeminiOpenedStream,
        next_decoder: _m_ve_gemini_robin_stream_decoder._RobinStreamDecoder,
        session_id: str,
        session_key: str,
        boot_key: str,
        full_key: str,
        has_robin_tools: bool,
        is_auxiliary_req: bool,
        new_conv_id: str,
        steer_lease: _m_ve_gemini_robin_projectors._SteerLease | None = None,
        commit_lease_after_post_handover: bool = False,
        unconditional_ert_handover: bool = False,
        prev_steer_done_event: asyncio.Event | None = None,
        detach_even_if_opened_has_ert: bool = False,
        post_handover_before_drain: (
            Callable[[_m_ve_gemini_robin_actor._RobinRunActor], Awaitable[None]] | None
        ) = None,
        on_lease_committed_sync: Callable[[], None] | None = None,
        on_committed_sync: (
            Callable[[_m_ve_gemini_robin_client._SteerHandoverCommitResult], None]
            | None
        ) = None,
        on_ert_detached: (
            Callable[
                [_m_ve_gemini_common_contracts._RobinErtResponseProtocol | None, bool],
                None,
            ]
            | None
        ) = None,
        on_actor_built: (
            Callable[[_m_ve_gemini_robin_actor._RobinRunActor], None] | None
        ) = None,
    ) -> _m_ve_gemini_robin_client._SteerHandoverCommitResult:
        if self._fail_commit_exc is not None:
            raise self._fail_commit_exc
        commit_res = await super()._commit_steer_handover(
            superseded_run=superseded_run,
            superseded_actor=superseded_actor,
            next_run=next_run,
            next_opened=next_opened,
            next_decoder=next_decoder,
            session_id=session_id,
            session_key=session_key,
            boot_key=boot_key,
            full_key=full_key,
            has_robin_tools=has_robin_tools,
            is_auxiliary_req=is_auxiliary_req,
            new_conv_id=new_conv_id,
            steer_lease=steer_lease,
            commit_lease_after_post_handover=commit_lease_after_post_handover,
            unconditional_ert_handover=unconditional_ert_handover,
            prev_steer_done_event=prev_steer_done_event,
            detach_even_if_opened_has_ert=detach_even_if_opened_has_ert,
            post_handover_before_drain=post_handover_before_drain,
            on_lease_committed_sync=on_lease_committed_sync,
            on_committed_sync=on_committed_sync,
            on_ert_detached=on_ert_detached,
            on_actor_built=on_actor_built,
        )
        if self._on_after_commit is not None:
            cb_res = self._on_after_commit(commit_res)
            if inspect.isawaitable(cb_res):
                await cb_res
        if self._fail_after_commit_exc is not None:
            raise self._fail_after_commit_exc
        return commit_res

    def _reconcile_post_open_usage_guard(
        self,
        run: _m_ve_gemini_robin_projectors._RobinRunState,
        *,
        initial_account_key: str,
        final_account_key: str,
        opened_mono: float,
        is_controlled_turn: bool,
    ) -> None:
        if self._fail_reconcile_exc is not None:
            raise self._fail_reconcile_exc
        super()._reconcile_post_open_usage_guard(
            run,
            initial_account_key=initial_account_key,
            final_account_key=final_account_key,
            opened_mono=opened_mono,
            is_controlled_turn=is_controlled_turn,
        )

    async def _maybe_handover_ert_channel(
        self,
        superseded_actor: _m_ve_gemini_common_contracts.RobinRunActorProtocol | None,
        *,
        opened_ert_response: (
            _m_ve_gemini_common_contracts._RobinErtResponseProtocol | None
        ),
        has_robin_tools: bool,
        is_auxiliary_req: bool,
        new_conv: str,
    ) -> tuple[
        _m_ve_gemini_common_contracts._RobinErtResponseProtocol | None,
        _m_ve_gemini_common_contracts._RobinErtByteIteratorProtocol | None,
        bytes,
        float,
        str,
    ]:
        if self._handover_ert_override is not None:
            return self._handover_ert_override
        return await super()._maybe_handover_ert_channel(
            superseded_actor,
            opened_ert_response=opened_ert_response,
            has_robin_tools=has_robin_tools,
            is_auxiliary_req=is_auxiliary_req,
            new_conv=new_conv,
        )

    def _collect_superseded_wire_call_ids(
        self,
        superseded_run: _m_ve_gemini_common_contracts.RobinRunStateProtocol | None,
        superseded_actor: _m_ve_gemini_common_contracts.RobinRunActorProtocol | None,
    ) -> set[str]:
        if self._fail_collect_superseded_exc is not None:
            raise self._fail_collect_superseded_exc
        return super()._collect_superseded_wire_call_ids(
            superseded_run, superseded_actor
        )

    async def _aclose_opened_stream(
        self,
        opened: _m_ve_gemini_robin_actor._GeminiOpenedStream | None,
        *,
        skip_ert_resp: object | None = None,
    ) -> None:
        if self._on_aclose_opened_stream is not None:
            cb_res = self._on_aclose_opened_stream(opened, skip_ert_resp)
            if inspect.isawaitable(cb_res):
                await cb_res
        await super()._aclose_opened_stream(opened, skip_ert_resp=skip_ert_resp)

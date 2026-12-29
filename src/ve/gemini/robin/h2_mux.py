from __future__ import annotations

from typing import (
    Any,
    AsyncGenerator,
    Awaitable,
    Callable,
    ClassVar,
    Literal,
    cast,
)
from h2.exceptions import H2Error
import aiohttp
import asyncio
import concurrent.futures
from dataclasses import dataclass, field
import h2.connection
import h2.events
import inspect
import json
import os
import threading
import time
import urllib.parse
import weakref

import ve.core.config as _m_ve_core_config
from ve.gemini.common.contracts import (
    _RobinAsyncReleasableResponseProtocol,
    _RobinManagedResponseProtocol,
    _RobinReleasableResponseProtocol,
)
import ve.gemini.common.models as _m_ve_gemini_common_models
import ve.gemini.common.protobuf as _m_ve_gemini_common_protobuf
import ve.gemini.robin.payload as _m_ve_gemini_robin_payload


class _RobinBufferedContent:
    """In-memory byte iterator used for pre-read or synthetic error bodies."""

    def __init__(self, chunks: list[bytes]) -> None:
        self._chunks = list(chunks)

    async def iter_any(self) -> AsyncGenerator[bytes, None]:
        for chunk in self._chunks:
            if chunk:
                yield chunk

    async def read_all(self) -> bytes:
        return b"".join(chunk for chunk in self._chunks if chunk)


class _RobinHTTP2Response:
    """HTTP/2 gRPC response built on `h2`, with trailer and bidirectional frame support."""

    _synthetic_error_kind: str = ""
    _mux: object | None = None
    _write_guard: Callable[[], bool] | None = None

    def __init__(
        self,
        status: int,
        headers: dict[str, str],
        reader: asyncio.StreamReader | None,
        writer: asyncio.StreamWriter | None,
        conn: Any,
        stream_id: int,
        pending: list[bytes] | None = None,
        ended: bool = False,
        pump_body: Any = None,
        *,
        client_ended: bool = True,
        enqueue_body: Any = None,
    ) -> None:
        self.status = status
        self.headers = headers
        self._read = reader
        self._write = writer
        self._conn = conn
        self._sid = stream_id
        self._pending = list(pending or [])
        self._raw = bytearray()
        self._done = False
        self._ended_flag: bool = bool(ended)
        self._client_ended = client_ended
        self._pump_body = pump_body
        self._enqueue_body = enqueue_body
        self.keep_open = False
        self._write_guard: Callable[[], bool] | None = None
        self._last_data_monotonic: float = time.monotonic() if self._pending else 0.0
        self.content: Any = (
            _RobinHTTP2StreamContent(self)
            if reader is not None and writer is not None
            else _RobinBufferedContent(self._pending)
        )

    @property
    def _ended(self) -> bool:
        return self._ended_flag

    @_ended.setter
    def _ended(self, value: bool) -> None:
        self._ended_flag = bool(value)

    @property
    def is_closed_or_ended(self) -> bool:
        return bool(self._done or self._ended)

    @property
    def last_data_monotonic(self) -> float:
        return self._last_data_monotonic

    def set_write_guard(self, guard: Callable[[], bool] | None) -> None:
        self._write_guard = guard

    def preserve_for_handover(self, enable: bool = True) -> None:
        self.keep_open = bool(enable)

    def __await__(self):
        async def _coro():
            return self

        return _coro().__await__()

    async def send_grpc_frames(
        self, frames: list[bytes], *, end_stream: bool = False
    ) -> None:
        if self._write_guard is not None and not self._write_guard():
            raise _m_ve_gemini_common_models.GeminiStreamError(
                "RobinService HTTP/2 stream write blocked by closing guard"
            )
        if (
            self._done
            or self._client_ended
            or self._conn is None
            or self._write is None
        ):
            raise _m_ve_gemini_common_models.GeminiStreamError(
                "RobinService HTTP/2 stream is no longer writable for follow-up frames"
            )
        packed = (
            _m_ve_gemini_common_protobuf._robin_pack_grpc_frames(frames)
            if frames
            else b""
        )
        if self._enqueue_body is not None:
            self._enqueue_body(packed, end_stream=end_stream)
        elif packed or end_stream:
            self._conn.send_data(self._sid, packed, end_stream=end_stream)
            if end_stream:
                self._client_ended = True
        if self._pump_body is not None:
            self._pump_body()
        outbound = self._conn.data_to_send()
        if outbound:
            self._write.write(outbound)
            await self._write.drain()

    async def finish_cleanly(self, timeout_seconds: float | None = None) -> None:
        if self._done:
            return
        if self._read is None or self._write is None or self._conn is None:
            self._close(reset=False)
            return
        eff_timeout = (
            _m_ve_core_config._ROBIN_MUX_FINISH_CLEANLY_TIMEOUT_SECONDS
            if timeout_seconds is None
            else float(timeout_seconds)
        )
        try:
            if not self._client_ended:
                await self.send_grpc_frames(
                    [_m_ve_gemini_robin_payload._robin_build_half_close_frame()],
                    end_stream=True,
                )
            loop = asyncio.get_running_loop()
            deadline = loop.time() + max(0.1, eff_timeout)
            while not self._ended:
                remaining = deadline - loop.time()
                if remaining <= 0:
                    break
                try:
                    data = await asyncio.wait_for(
                        self._read.read(65536), timeout=remaining
                    )
                except asyncio.TimeoutError:
                    break
                if not data:
                    self._ended = True
                    break
                for event in self._conn.receive_data(data):
                    if isinstance(event, h2.events.DataReceived):
                        self._conn.acknowledge_received_data(
                            event.flow_controlled_length, self._sid
                        )
                    elif isinstance(event, h2.events.TrailersReceived):
                        _robin_absorb_headers(self.headers, event.headers)
                    elif isinstance(
                        event,
                        (h2.events.StreamEnded, h2.events.ConnectionTerminated),
                    ):
                        self._ended = True
                if self._pump_body is not None:
                    self._pump_body()
                outbound = self._conn.data_to_send()
                if outbound:
                    self._write.write(outbound)
                    await self._write.drain()
        except (H2Error, OSError, _m_ve_gemini_common_models.GeminiStreamError):
            pass
        finally:
            self._close(reset=False)

    async def read(self) -> bytes:
        if isinstance(self.content, _RobinBufferedContent):
            return await self.content.read_all()
        async for _chunk in self.content.iter_any():
            pass
        return bytes(self._raw)

    def release(self) -> None:
        self._close(reset=not self._ended)

    async def arelease(self, *, reset: bool | None = None) -> None:
        """Close the stream and await transport closure so no ResourceWarning leaks."""
        do_reset = (not self._ended) if reset is None else bool(reset)
        writer = self._write
        self._close(reset=do_reset)
        if writer is not None:
            try:
                await asyncio.wait_for(
                    writer.wait_closed(),
                    timeout=_m_ve_core_config._ROBIN_TRANSPORT_CLOSE_TIMEOUT_S,
                )
            except (asyncio.TimeoutError, OSError, RuntimeError):
                pass

    def _close(self, *, reset: bool) -> None:
        if self._done:
            return
        self._done = True
        if reset and not self._ended and self._conn is not None:
            try:
                self._conn.reset_stream(self._sid)
            except (H2Error, OSError):
                pass
        writer = self._write
        self._write = None
        if writer is not None:
            try:
                writer.close()
            except (OSError, RuntimeError):
                pass


def _clear_robin_response_handover_flags(
    resp: object,
    *,
    is_managed: bool,
    log_prefix: str = "",
) -> None:
    """Clear handover preservation and keep-open flags before releasing a response."""
    if is_managed:
        managed_resp = cast(_RobinManagedResponseProtocol, resp)
        try:
            managed_resp.preserve_for_handover(False)
        except Exception as exc:
            if log_prefix:
                _m_ve_core_config._llm_log.debug(
                    "%s preserve_for_handover(False) failed: %s: %s",
                    log_prefix,
                    type(exc).__name__,
                    exc,
                )
        try:
            managed_resp.keep_open = False
        except Exception as exc:
            if log_prefix:
                _m_ve_core_config._llm_log.debug(
                    "%s keep_open=False failed: %s: %s",
                    log_prefix,
                    type(exc).__name__,
                    exc,
                )
        return
    preserve_fn = getattr(resp, "preserve_for_handover", None)
    if callable(preserve_fn):
        try:
            preserve_fn(False)
        except Exception as exc:
            if log_prefix:
                _m_ve_core_config._llm_log.debug(
                    "%s preserve_for_handover(False) failed: %s: %s",
                    log_prefix,
                    type(exc).__name__,
                    exc,
                )
    keep_open_attr = "keep_open"
    if hasattr(resp, keep_open_attr):
        try:
            setattr(resp, keep_open_attr, False)
        except Exception as exc:
            if log_prefix:
                _m_ve_core_config._llm_log.debug(
                    "%s keep_open=False failed: %s: %s",
                    log_prefix,
                    type(exc).__name__,
                    exc,
                )


def close_robin_response_sync(
    resp: object | None,
    *,
    clear_handover: bool = True,
    log_prefix: str = "",
) -> None:
    """Best-effort synchronous release for a Robin HTTP/2 or aiohttp response."""
    if resp is None:
        return
    managed_resp = resp if isinstance(resp, _RobinManagedResponseProtocol) else None
    is_managed = managed_resp is not None
    if clear_handover:
        _clear_robin_response_handover_flags(
            resp, is_managed=is_managed, log_prefix=log_prefix
        )
    releasable: _RobinReleasableResponseProtocol | None = (
        managed_resp
        if managed_resp is not None
        else (resp if isinstance(resp, _RobinReleasableResponseProtocol) else None)
    )
    if releasable is not None:
        try:
            releasable.release()
        except Exception as exc:
            if log_prefix:
                _m_ve_core_config._llm_log.debug(
                    "%s sync release failed: %s: %s",
                    log_prefix,
                    type(exc).__name__,
                    exc,
                )


async def aclose_robin_response(
    resp: object | None,
    *,
    reset: bool = True,
    clean_finish: bool = False,
    timeout_s: float | None = None,
    finish_timeout_s: float | None = None,
    log_prefix: str = "",
) -> None:
    """Best-effort bounded async release for a Robin response with sync fallback."""
    if resp is None:
        return
    eff_timeout = (
        _m_ve_core_config._ROBIN_TRANSPORT_CLOSE_TIMEOUT_S
        if timeout_s is None
        else float(timeout_s)
    )
    eff_finish_timeout = (
        _m_ve_core_config._ROBIN_PQ_FINISH_CLEANLY_TIMEOUT_S
        if finish_timeout_s is None
        else float(finish_timeout_s)
    )
    is_managed = isinstance(resp, _RobinManagedResponseProtocol)
    _clear_robin_response_handover_flags(
        resp, is_managed=is_managed, log_prefix=log_prefix
    )
    try:
        if is_managed:
            managed_resp = cast(_RobinManagedResponseProtocol, resp)
            if clean_finish:
                await asyncio.wait_for(
                    managed_resp.finish_cleanly(timeout_seconds=eff_finish_timeout),
                    timeout=max(eff_finish_timeout, eff_timeout),
                )
            else:
                await asyncio.wait_for(
                    managed_resp.arelease(reset=reset), timeout=eff_timeout
                )
            return
        if clean_finish:
            finish_fn = getattr(resp, "finish_cleanly", None)
            if callable(finish_fn):
                res = finish_fn(timeout_seconds=eff_finish_timeout)
                if isinstance(res, Awaitable):
                    await asyncio.wait_for(
                        res,
                        timeout=max(eff_finish_timeout, eff_timeout),
                    )
                return
        if isinstance(resp, _RobinAsyncReleasableResponseProtocol):
            await asyncio.wait_for(resp.arelease(reset=reset), timeout=eff_timeout)
            return
        if isinstance(resp, _RobinReleasableResponseProtocol):
            resp.release()
    except asyncio.CancelledError:
        close_robin_response_sync(resp, clear_handover=False, log_prefix=log_prefix)
        raise
    except Exception as exc:
        if log_prefix:
            _m_ve_core_config._llm_log.debug(
                "%s async release failed: %s: %s",
                log_prefix,
                type(exc).__name__,
                exc,
            )
        close_robin_response_sync(resp, clear_handover=False, log_prefix=log_prefix)


class _RobinHTTP2StreamContent:
    """Yield DATA frames as they arrive, then validate the gRPC trailers."""

    def __init__(self, response: _RobinHTTP2Response) -> None:
        self._response = response

    async def iter_any(self) -> AsyncGenerator[bytes, None]:
        response = self._response
        reader = response._read
        writer = response._write
        conn = response._conn
        stream_id = response._sid
        if reader is None or writer is None or response._done:
            return
        if response._pending:
            for chunk in response._pending:
                response._raw.extend(chunk)
                response._last_data_monotonic = time.monotonic()
                yield chunk
            response._pending = []
        deadline = (
            asyncio.get_running_loop().time()
            + _m_ve_core_config.GEMINI_TOTAL_TIMEOUT_SECONDS
        )
        try:
            while not response._ended:
                remaining = deadline - asyncio.get_running_loop().time()
                timeout = min(
                    _m_ve_core_config.GEMINI_STREAM_IDLE_TIMEOUT_SECONDS,
                    max(remaining, 0.0),
                )
                if timeout <= 0:
                    raise _m_ve_gemini_common_models.GeminiStreamError(
                        "RobinService stream timed out"
                    )
                try:
                    data = await asyncio.wait_for(reader.read(65536), timeout)
                except asyncio.TimeoutError as exc:
                    raise _m_ve_gemini_common_models.GeminiStreamError(
                        "RobinService stream timed out"
                    ) from exc
                if not data:
                    break
                chunks_to_yield: list[bytes] = []
                for event in conn.receive_data(data):
                    if isinstance(event, h2.events.DataReceived):
                        chunk = bytes(event.data)
                        conn.acknowledge_received_data(
                            event.flow_controlled_length, stream_id
                        )
                        if chunk:
                            response._raw.extend(chunk)
                            response._last_data_monotonic = time.monotonic()
                            chunks_to_yield.append(chunk)
                    elif isinstance(event, h2.events.TrailersReceived):
                        _robin_absorb_headers(response.headers, event.headers)
                    elif isinstance(
                        event,
                        (h2.events.StreamEnded, h2.events.ConnectionTerminated),
                    ):
                        response._ended = True
                    elif isinstance(event, h2.events.StreamReset):
                        response._ended = True
                        raise _m_ve_gemini_common_models.GeminiStreamError(
                            f"RobinService HTTP/2 stream reset ({event.error_code})"
                        )
                if response._pump_body is not None:
                    response._pump_body()
                outbound = conn.data_to_send()
                if outbound:
                    writer.write(outbound)
                    await writer.drain()
                for chunk in chunks_to_yield:
                    yield chunk
            grpc_status = response.headers.get("grpc-status")
            raw_gs = str(grpc_status).strip() if grpc_status is not None else ""
            if raw_gs and raw_gs != "0":
                parsed_gs: int | None = None
                try:
                    parsed_gs = int(raw_gs)
                except ValueError:
                    parsed_gs = None
                detail = urllib.parse.unquote(
                    response.headers.get("grpc-message") or ""
                )
                raise _m_ve_gemini_common_models.GeminiStreamError(
                    detail or f"RobinService gRPC error (grpc-status={raw_gs})",
                    grpc_status=parsed_gs,
                )
        finally:
            if not response.keep_open:
                response._close(reset=not response._ended)


def _robin_absorb_headers(target: dict[str, str], raw_headers: Any) -> int:
    status = 0
    for name, value in raw_headers:
        key = (
            name.decode("ascii", "replace").lower()
            if isinstance(name, (bytes, bytearray))
            else str(name).lower()
        )
        text = (
            value.decode("utf-8", "replace")
            if isinstance(value, (bytes, bytearray))
            else str(value)
        )
        if key == ":status":
            try:
                status = int(text)
            except ValueError:
                status = 0
            continue
        if key.startswith(":"):
            continue
        target[key] = text
        if key == "content-type":
            target["Content-Type"] = text
    return status


_AIOHTTP_CLIENT_SESSION_POST = aiohttp.ClientSession.post

_AIOHTTP_CLIENT_SESSION_PUT = aiohttp.ClientSession.put


def _robin_session_post_is_custom(session: Any) -> bool:
    """Return True only when `session.post` is a test double instead of aiohttp's own method.

    The previous guard compared a *bound* method against the class function
    (`post_fn is not aiohttp.ClientSession.post`), which is always True: every
    RobinService RPC therefore left the shared HTTP/2 mux and opened its own aiohttp
    connection. An aiohttp response cannot push frames after the request body is
    sent, so `ExecuteRemoteTools` results (`list_mcp`, `execute_mcp`, native tool
    responses) were silently dropped.

    The reference method is captured at import time so tests that replace
    `aiohttp.ClientSession.post` are still recognised as doubles.
    """
    post_fn = getattr(session, "post", None)
    if post_fn is None:
        return False
    underlying = getattr(post_fn, "__func__", None)
    if underlying is not None:
        return underlying is not _AIOHTTP_CLIENT_SESSION_POST
    return True


def _robin_session_put_is_custom(session: Any) -> bool:
    """Return True when `session.put` is a test double instead of aiohttp's own method."""
    put_fn = getattr(session, "put", None)
    if put_fn is None:
        return False
    underlying = getattr(put_fn, "__func__", None)
    if underlying is not None:
        return underlying is not _AIOHTTP_CLIENT_SESSION_PUT
    return True


def _robin_synthetic_response(
    status: int,
    message: str,
    headers: dict[str, str] | None = None,
    *,
    error_kind: str = "",
    mux: object | None = None,
) -> _RobinHTTP2Response:
    body = json.dumps({"error": {"message": message}}).encode("utf-8")
    base_headers = {"Content-Type": "application/grpc"}
    if headers:
        base_headers.update(headers)
    resp = _RobinHTTP2Response(status, base_headers, None, None, None, 0, [body])
    resp._synthetic_error_kind = str(error_kind or "")
    resp._mux = mux
    return resp


@dataclass
class _RobinHTTP2StreamState:
    """One HTTP/2 stream on a shared Robin connection."""

    stream_id: int
    queue: asyncio.Queue[Any]
    headers: dict[str, str]
    status: int = 0
    ended: bool = False
    closed: bool = False
    client_ended: bool = False
    headers_ready: asyncio.Future[bool] | None = None
    ended_event: asyncio.Event | None = None
    reset_error_code: int | None = None
    last_data_monotonic: float = 0.0
    window_event: asyncio.Event | None = None


class _RobinMuxContent:
    """Yield DATA frames for one stream of a shared HTTP/2 connection."""

    def __init__(self, response: "_RobinMuxResponse") -> None:
        self._response = response

    async def iter_any(self) -> AsyncGenerator[bytes, None]:
        state = self._response._state
        while True:
            item = await state.queue.get()
            if item is None:
                break
            if isinstance(item, BaseException):
                raise item
            yield bytes(item)
        grpc_status = state.headers.get("grpc-status")
        raw_gs = str(grpc_status).strip() if grpc_status is not None else ""
        if raw_gs and raw_gs != "0":
            parsed_gs: int | None = None
            try:
                parsed_gs = int(raw_gs)
            except ValueError:
                parsed_gs = None
            detail = urllib.parse.unquote(state.headers.get("grpc-message") or "")
            raise _m_ve_gemini_common_models.GeminiStreamError(
                detail or f"RobinService gRPC error (grpc-status={raw_gs})",
                grpc_status=parsed_gs,
            )

    async def read_all(self) -> bytes:
        out = bytearray()
        async for chunk in self.iter_any():
            out.extend(chunk)
        return bytes(out)


class _RobinMuxResponse(_RobinHTTP2Response):
    """Response bound to one stream of a shared `_RobinHTTP2Mux`."""

    def __init__(self, mux: "_RobinHTTP2Mux", state: _RobinHTTP2StreamState) -> None:
        self._mux = mux
        self._state = state
        self._release_tasks: set[asyncio.Task[None]] = set()
        self._release_lock = threading.Lock()
        self._release_started: bool = False
        self._release_cfut: concurrent.futures.Future[None] = (
            concurrent.futures.Future()
        )
        self._release_task: asyncio.Task[None] | None = None
        super().__init__(
            state.status,
            state.headers,
            None,
            None,
            mux.conn,
            state.stream_id,
            [],
            ended=state.ended,
        )
        self.content = _RobinMuxContent(self)

    @property
    def _ended(self) -> bool:
        return self._state.ended

    @_ended.setter
    def _ended(self, value: bool) -> None:
        self._state.ended = bool(value)

    @property
    def reset_error_code(self) -> int | None:
        return self._state.reset_error_code

    @property
    def is_closed_or_ended(self) -> bool:
        mux_closed = isinstance(self._mux, _RobinHTTP2Mux) and self._mux.closed
        return bool(self._done or self._state.closed or self._state.ended or mux_closed)

    @property
    def last_data_monotonic(self) -> float:
        return self._state.last_data_monotonic

    async def send_grpc_frames(
        self, frames: list[bytes], *, end_stream: bool = False
    ) -> None:
        if self._write_guard is not None and not self._write_guard():
            raise _m_ve_gemini_common_models.GeminiStreamError(
                "RobinService HTTP/2 stream write blocked by closing guard"
            )
        if self._done or self._state.client_ended or self._state.closed:
            raise _m_ve_gemini_common_models.GeminiStreamError(
                "RobinService HTTP/2 stream is no longer writable for follow-up frames"
            )
        packed = (
            _m_ve_gemini_common_protobuf._robin_pack_grpc_frames(frames)
            if frames
            else b""
        )
        if packed or end_stream:
            if isinstance(self._mux, _RobinHTTP2Mux):
                await self._mux.send_data(
                    self._state.stream_id,
                    packed,
                    end_stream=end_stream,
                    write_guard=self._write_guard,
                )
            else:
                send_fn = getattr(self._mux, "send_data", None)
                if callable(send_fn):
                    res = send_fn(self._state.stream_id, packed, end_stream=end_stream)
                    if isinstance(res, Awaitable):
                        await res
            if end_stream:
                self._state.client_ended = True

    async def finish_cleanly(self, timeout_seconds: float | None = None) -> None:
        if self._done:
            return
        eff_timeout = (
            _m_ve_core_config._ROBIN_MUX_FINISH_CLEANLY_TIMEOUT_SECONDS
            if timeout_seconds is None
            else float(timeout_seconds)
        )
        try:
            if not self._state.client_ended and not self._state.ended:
                await self.send_grpc_frames(
                    [_m_ve_gemini_robin_payload._robin_build_half_close_frame()],
                    end_stream=True,
                )
            if self._state.ended_event is not None:
                await asyncio.wait_for(
                    self._state.ended_event.wait(), max(0.1, eff_timeout)
                )
        except (_m_ve_gemini_common_models.GeminiStreamError, H2Error, OSError):
            pass
        finally:
            self._finish()

    async def read(self) -> bytes:
        if isinstance(self.content, _RobinMuxContent):
            return await self.content.read_all()
        return await super().read()

    async def ping_status(
        self, *, timeout_s: float | None = None
    ) -> Literal["alive", "transient_timeout", "dead"]:
        """Send an HTTP/2 PING on the underlying mux and return three-state liveness status."""
        if self._done or self._state.closed or self._state.ended:
            return "dead"
        mux_ping_status = getattr(self._mux, "ping_status", None)
        if callable(mux_ping_status):
            res = mux_ping_status(timeout_s=timeout_s)
            if isinstance(res, Awaitable):
                status = await res
            else:
                status = res
            if status in ("alive", "transient_timeout", "dead"):
                return status
            return "alive" if bool(status) else "dead"
        mux_ping = getattr(self._mux, "ping", None)
        if callable(mux_ping):
            res = mux_ping(timeout_s=timeout_s)
            if isinstance(res, Awaitable):
                return "alive" if bool(await res) else "dead"
            return "alive" if bool(res) else "dead"
        return "dead"

    async def ping(self, *, timeout_s: float | None = None) -> bool:
        """Send an HTTP/2 PING on the underlying mux to verify connection liveness."""
        return (await self.ping_status(timeout_s=timeout_s)) == "alive"

    def _sync_drop_fallback(self) -> None:
        try:
            drop_fn = getattr(self._mux, "_drop_state_and_maybe_close_sync", None)
            if callable(drop_fn):
                drop_fn(self._state.stream_id)
            else:
                self._state.closed = True
                self._state.ended = True
                if (
                    self._state.headers_ready is not None
                    and not self._state.headers_ready.done()
                ):
                    self._state.headers_ready.set_result(False)
                if self._state.ended_event is not None:
                    self._state.ended_event.set()
                try:
                    self._state.queue.put_nowait(None)
                except Exception:
                    pass
        except Exception:
            pass
        finally:
            if not self._release_cfut.done():
                self._release_cfut.set_result(None)

    async def _run_release(self, *, reset: bool) -> None:
        try:
            rel_fn = getattr(self._mux, "release_stream", None)
            if callable(rel_fn):
                res = rel_fn(self._state.stream_id, reset=reset)
                if isinstance(res, Awaitable):
                    await res
        except Exception:
            pass
        finally:
            if not self._release_cfut.done():
                self._release_cfut.set_result(None)

    def _ensure_release_started(
        self, *, reset: bool
    ) -> concurrent.futures.Future[None]:
        with self._release_lock:
            self._done = True
            if self._release_started:
                return self._release_cfut
            self._release_started = True

        mux_loop = getattr(self._mux, "_loop", None)
        try:
            cur_loop: asyncio.AbstractEventLoop | None = asyncio.get_running_loop()
        except RuntimeError:
            cur_loop = None

        def _spawn_on_loop(target_loop: asyncio.AbstractEventLoop) -> None:
            if target_loop.is_closed():
                self._sync_drop_fallback()
                return
            try:
                task = target_loop.create_task(self._run_release(reset=reset))
            except RuntimeError:
                self._sync_drop_fallback()
                return
            self._release_task = task
            self._release_tasks.add(task)
            task.add_done_callback(self._release_tasks.discard)
            _RobinHTTP2Mux._LIVE_RELEASE_TASKS.add(task)
            task.add_done_callback(_RobinHTTP2Mux._LIVE_RELEASE_TASKS.discard)

        if mux_loop is not None and not mux_loop.is_closed():
            if cur_loop is mux_loop:
                _spawn_on_loop(mux_loop)
            else:
                try:
                    mux_loop.call_soon_threadsafe(_spawn_on_loop, mux_loop)
                except RuntimeError:
                    self._sync_drop_fallback()
        elif mux_loop is None and cur_loop is not None and not cur_loop.is_closed():
            _spawn_on_loop(cur_loop)
        else:
            self._sync_drop_fallback()
        return self._release_cfut

    async def arelease(self, *, reset: bool | None = None) -> None:
        eff_reset = (
            (not self._state.ended and not self.keep_open)
            if reset is None
            else (bool(reset) and not self._state.ended)
        )
        cfut = self._ensure_release_started(reset=eff_reset)
        cur_loop = asyncio.get_running_loop()
        task = self._release_task
        if task is not None and task.get_loop() is cur_loop:
            await asyncio.shield(task)
            return
        timeout_s = float(
            getattr(
                self._mux,
                "DEFAULT_WRITE_TIMEOUT_SECONDS",
                _RobinHTTP2Mux.DEFAULT_WRITE_TIMEOUT_SECONDS,
            )
        )
        try:
            await asyncio.wait_for(
                asyncio.shield(asyncio.wrap_future(cfut)),
                timeout=max(0.05, timeout_s),
            )
        except asyncio.TimeoutError:
            mux_loop = getattr(self._mux, "_loop", None)
            if (mux_loop is not None and mux_loop.is_closed()) or bool(
                getattr(self._mux, "closed", False)
            ):
                self._sync_drop_fallback()

    def _schedule_release(self, *, reset: bool) -> None:
        self._ensure_release_started(reset=reset)

    def release(self) -> None:
        self._ensure_release_started(reset=not self._state.ended and not self.keep_open)

    def _finish(self) -> None:
        self._ensure_release_started(reset=not self._state.ended and not self.keep_open)

    def _close(self, *, reset: bool) -> None:
        self._ensure_release_started(reset=reset and not self._state.ended)


_ROBIN_HTTP2_READER_TASKS: set[asyncio.Task[Any]] = set()

_ROBIN_HTTP2_MUX_LOCKS: weakref.WeakKeyDictionary[
    asyncio.AbstractEventLoop, asyncio.Lock
] = weakref.WeakKeyDictionary()


@dataclass
class _RobinMuxDialAttempt:
    """Per-round singleflight HTTP/2 dial state isolated from subsequent rounds."""

    task: asyncio.Task[_RobinHTTP2Mux]
    waiter_count: int = 0
    timed_out_waiters: int = 0
    round_settled: bool = False
    dial_started_monotonic: float = 0.0
    displaced_mux_ids: set[int] = field(default_factory=set)


@dataclass
class _RobinMuxDialState:
    """Per-(host, auth) singleflight dial coordinator and failure backoff fence."""

    inflight: _RobinMuxDialAttempt | None = None
    consecutive_failures: int = 0
    backoff_until_monotonic: float = 0.0


_ROBIN_HTTP2_DIAL_COORDS: weakref.WeakKeyDictionary[
    asyncio.AbstractEventLoop, dict[tuple[str, str], _RobinMuxDialState]
] = weakref.WeakKeyDictionary()


@dataclass
class _InflightPingAttempt:
    """Per-round singleflight HTTP/2 PING probe state isolated from subsequent rounds."""

    task: asyncio.Task[Literal["alive", "transient_timeout", "dead"]]
    waiter_count: int = 0


class _RobinHTTP2Mux:
    """Shared TLS/HTTP-2 connection multiplexing ProcessQuery and ExecuteRemoteTools."""

    class _WindowEventProxy:
        """Connection-level window event facade that fans out set() to per-stream events."""

        def __init__(self, mux: _RobinHTTP2Mux) -> None:
            self._mux = mux

        def set(self) -> None:
            for st in list(self._mux.streams.values()):
                if st.window_event is not None:
                    st.window_event.set()

    STATE_ACTIVE: ClassVar[str] = "ACTIVE"
    STATE_DRAINING: ClassVar[str] = "DRAINING"
    STATE_CLOSED: ClassVar[str] = "CLOSED"
    _LIVE_MUXES: ClassVar[set[_RobinHTTP2Mux]] = set()
    _LIVE_RELEASE_TASKS: ClassVar[set[asyncio.Task[None]]] = set()
    DEFAULT_WRITE_TIMEOUT_SECONDS: float = (
        _m_ve_core_config._ROBIN_MUX_WRITE_TIMEOUT_SECONDS
    )
    _STREAM_CAPACITY_MAX_HEADROOM: ClassVar[int] = (
        _m_ve_core_config._ROBIN_MUX_STREAM_CAPACITY_MAX_HEADROOM
    )
    _STREAM_CAPACITY_HEADROOM_DIVISOR: ClassVar[int] = (
        _m_ve_core_config._ROBIN_MUX_STREAM_CAPACITY_HEADROOM_DIVISOR
    )

    def _effective_write_timeout_seconds(self) -> float:
        if "DEFAULT_WRITE_TIMEOUT_SECONDS" in self.__dict__:
            return float(self.DEFAULT_WRITE_TIMEOUT_SECONDS)
        return float(_m_ve_core_config._ROBIN_MUX_WRITE_TIMEOUT_SECONDS)

    def __init__(
        self,
        host: str,
        reader: asyncio.StreamReader,
        writer: asyncio.StreamWriter,
        conn: h2.connection.H2Connection,
        pool_key: tuple[str, str] | None = None,
    ) -> None:
        self.host = host
        self.reader = reader
        self.writer = writer
        self.conn = conn
        self.pool_key = pool_key
        self.streams: dict[int, _RobinHTTP2StreamState] = {}
        self.closed = False
        self._mux_state: str = self.STATE_ACTIVE
        self._write_failed: bool = False
        self._loop = asyncio.get_running_loop()
        self._lock = asyncio.Lock()
        self._window_event = self._WindowEventProxy(self)
        self._pending_pings: dict[bytes, asyncio.Future[bool]] = {}
        self._consecutive_ping_failures: int = 0
        self._inflight_ping: _InflightPingAttempt | None = None
        self._release_tasks: set[asyncio.Task[None]] = set()
        self._LIVE_MUXES.add(self)
        self._reader_task = asyncio.create_task(self._read_loop())
        _ROBIN_HTTP2_READER_TASKS.add(self._reader_task)
        self._reader_task.add_done_callback(_ROBIN_HTTP2_READER_TASKS.discard)

    @property
    def draining(self) -> bool:
        return self._mux_state == self.STATE_DRAINING

    def has_stream_capacity(self) -> bool:
        """Return True when active streams stay below safe headroom under remote max_concurrent_streams."""
        remote_max = getattr(
            getattr(self.conn, "remote_settings", None),
            "max_concurrent_streams",
            None,
        )
        if isinstance(remote_max, int) and not isinstance(remote_max, bool):
            if remote_max <= 0:
                return False
            max_headroom = int(
                _m_ve_core_config._ROBIN_MUX_STREAM_CAPACITY_MAX_HEADROOM
            )
            headroom_div = max(
                1,
                int(_m_ve_core_config._ROBIN_MUX_STREAM_CAPACITY_HEADROOM_DIVISOR),
            )
            headroom = min(max_headroom, remote_max // headroom_div)
            safe_limit = max(1, remote_max - headroom)
            raw_outbound = getattr(self.conn, "open_outbound_streams", 0)
            outbound_streams = (
                raw_outbound
                if isinstance(raw_outbound, int) and not isinstance(raw_outbound, bool)
                else 0
            )
            active_streams = max(len(self.streams), outbound_streams)
            return active_streams < safe_limit
        return True

    def enter_draining(self) -> None:
        """Transition an ACTIVE mux to DRAINING, displace it from the pool, and close if empty."""
        if self.closed or self._mux_state == self.STATE_CLOSED:
            return
        self._mux_state = self.STATE_DRAINING
        if self.pool_key and _ROBIN_HTTP2_MUXES.get(self.pool_key) is self:
            _ROBIN_HTTP2_MUXES.pop(self.pool_key, None)
        if not self.streams:
            self.close_nowait()

    @classmethod
    def close_all_live_nowait(cls) -> int:
        """Close all live (ACTIVE and DRAINING) muxes and clear tracking containers."""
        unique: dict[int, _RobinHTTP2Mux] = {}
        for mux in list(cls._LIVE_MUXES):
            unique[id(mux)] = mux
        for mux in list(_ROBIN_HTTP2_MUXES.values()):
            unique[id(mux)] = mux
        closed_cnt = 0
        for mux in unique.values():
            try:
                mux.close_nowait()
                closed_cnt += 1
            except Exception:
                pass
        cls._LIVE_MUXES.clear()
        _ROBIN_HTTP2_MUXES.clear()
        for loop_coords in list(_ROBIN_HTTP2_DIAL_COORDS.values()):
            for coord in list(loop_coords.values()):
                inflight = coord.inflight
                coord.inflight = None
                t = inflight.task if inflight is not None else None
                if t is not None and not t.done():
                    try:
                        t_loop = t.get_loop()
                        try:
                            cur_loop = asyncio.get_running_loop()
                        except RuntimeError:
                            cur_loop = None
                        if cur_loop is t_loop:
                            t.cancel()
                        elif not t_loop.is_closed():
                            t_loop.call_soon_threadsafe(t.cancel)
                    except Exception:
                        pass
        _ROBIN_HTTP2_DIAL_COORDS.clear()
        return closed_cnt

    @classmethod
    async def aclose_all_live(
        cls,
        timeout_s: float | None = None,
    ) -> int:
        """Close all live muxes and await reader tasks and transport closure within a shared deadline."""
        unique: dict[int, _RobinHTTP2Mux] = {}
        for mux in list(cls._LIVE_MUXES):
            unique[id(mux)] = mux
        for mux in list(_ROBIN_HTTP2_MUXES.values()):
            unique[id(mux)] = mux
        writers: list[asyncio.StreamWriter] = []
        reader_tasks: list[asyncio.Task[None]] = []
        cur_task = asyncio.current_task()
        closed_cnt = 0
        for mux in unique.values():
            if mux.writer is not None:
                writers.append(mux.writer)
            if (
                mux._reader_task is not None
                and not mux._reader_task.done()
                and mux._reader_task is not cur_task
            ):
                reader_tasks.append(mux._reader_task)
            try:
                mux.close_nowait()
                closed_cnt += 1
            except Exception:
                pass
        cls._LIVE_MUXES.clear()
        _ROBIN_HTTP2_MUXES.clear()
        for loop_coords in list(_ROBIN_HTTP2_DIAL_COORDS.values()):
            for coord in list(loop_coords.values()):
                inflight = coord.inflight
                coord.inflight = None
                t = inflight.task if inflight is not None else None
                if t is not None and not t.done():
                    try:
                        t_loop = t.get_loop()
                        try:
                            cur_loop = asyncio.get_running_loop()
                        except RuntimeError:
                            cur_loop = None
                        if cur_loop is t_loop:
                            t.cancel()
                        elif not t_loop.is_closed():
                            t_loop.call_soon_threadsafe(t.cancel)
                    except Exception:
                        pass
        _ROBIN_HTTP2_DIAL_COORDS.clear()
        effective_timeout = (
            _m_ve_core_config._ROBIN_TRANSPORT_CLOSE_TIMEOUT_S
            if timeout_s is None
            else timeout_s
        )
        total_budget = max(0.0, float(effective_timeout))
        deadline = time.monotonic() + total_budget
        cancelled = False
        if reader_tasks:
            rem_readers = deadline - time.monotonic()
            if rem_readers > 0.0:
                try:
                    await asyncio.wait_for(
                        asyncio.gather(*reader_tasks, return_exceptions=True),
                        timeout=rem_readers,
                    )
                except asyncio.CancelledError:
                    cancelled = True
                except Exception:
                    pass
        rem_writers = deadline - time.monotonic()
        if not cancelled and rem_writers > 0.0:
            wait_coros = []
            for w in writers:
                wait_closed = getattr(w, "wait_closed", None)
                if callable(wait_closed):
                    try:
                        res = wait_closed()
                        if asyncio.iscoroutine(res) or hasattr(res, "__await__"):
                            wait_coros.append(res)
                    except Exception:
                        pass
            if wait_coros:
                rem_after_collect = deadline - time.monotonic()
                if rem_after_collect > 0.0:
                    try:
                        await asyncio.wait_for(
                            asyncio.gather(*wait_coros, return_exceptions=True),
                            timeout=rem_after_collect,
                        )
                    except asyncio.CancelledError:
                        cancelled = True
                    except Exception:
                        pass
                else:
                    for coro in wait_coros:
                        if asyncio.iscoroutine(coro):
                            coro.close()
        if cancelled:
            raise asyncio.CancelledError()
        return closed_cnt

    def _drop_state_and_maybe_close_sync(self, stream_id: int) -> None:
        self._drop_state(stream_id)
        if (
            not self.closed
            and not self.streams
            and (
                self.draining
                or (
                    self.pool_key is not None
                    and _ROBIN_HTTP2_MUXES.get(self.pool_key) is not self
                )
            )
        ):
            self.close_nowait()

    def _schedule_release_stream(self, stream_id: int, *, reset: bool = True) -> None:
        if stream_id <= 0:
            return
        try:
            asyncio.get_running_loop()
        except RuntimeError:
            self._drop_state_and_maybe_close_sync(stream_id)
            return
        task = asyncio.create_task(self.release_stream(stream_id, reset=reset))
        self._release_tasks.add(task)
        task.add_done_callback(self._release_tasks.discard)
        self._LIVE_RELEASE_TASKS.add(task)
        task.add_done_callback(self._LIVE_RELEASE_TASKS.discard)

    def _fail_pending_pings(self) -> None:
        """Resolve all in-flight PING futures to False across threads safely."""
        pending = list(self._pending_pings.values())
        self._pending_pings.clear()
        if not pending:
            return

        def _resolve_false(f: asyncio.Future[bool]) -> None:
            if not f.done():
                f.set_result(False)

        try:
            cur_loop = asyncio.get_running_loop()
        except RuntimeError:
            cur_loop = None
        for fut in pending:
            if fut.done():
                continue
            if cur_loop is self._loop:
                _resolve_false(fut)
            elif not self._loop.is_closed():
                try:
                    self._loop.call_soon_threadsafe(_resolve_false, fut)
                except RuntimeError:
                    pass

    def close_nowait(self) -> None:
        """Mark the mux closed, close the underlying transport, and cancel `_reader_task` cleanly."""
        self.closed = True
        self._mux_state = self.STATE_CLOSED
        self._LIVE_MUXES.discard(self)
        self._window_event.set()
        self._fail_pending_pings()
        ping_attempt = self._inflight_ping
        self._inflight_ping = None
        ping_task = ping_attempt.task if ping_attempt is not None else None
        if ping_task is not None and not ping_task.done():
            try:
                cur_loop = asyncio.get_running_loop()
            except RuntimeError:
                cur_loop = None
            if cur_loop is self._loop:
                cur_task = asyncio.current_task()
                if ping_task is not cur_task:
                    ping_task.cancel()
            elif not self._loop.is_closed():
                try:
                    self._loop.call_soon_threadsafe(ping_task.cancel)
                except RuntimeError:
                    pass
        if self.pool_key and _ROBIN_HTTP2_MUXES.get(self.pool_key) is self:
            _ROBIN_HTTP2_MUXES.pop(self.pool_key, None)
        closed_loop_fallback = self._loop.is_closed()
        try:
            self.writer.close()
        except (OSError, RuntimeError):
            closed_loop_fallback = True
        if closed_loop_fallback:
            transport: object = getattr(self.writer, "transport", None)
            visited: set[int] = set()
            while transport is not None and id(transport) not in visited:
                visited.add(id(transport))
                sock = getattr(transport, "_sock", None)
                if sock is not None:
                    close_sock = getattr(sock, "close", None)
                    if callable(close_sock):
                        try:
                            close_sock()
                        except OSError:
                            pass
                    try:
                        _sock_attr = "_sock"
                        setattr(transport, _sock_attr, None)
                    except Exception:
                        pass
                ssl_proto = getattr(transport, "_ssl_protocol", None)
                transport = (
                    getattr(ssl_proto, "_transport", None)
                    if ssl_proto is not None
                    else None
                )
        if not self._reader_task.done():
            try:
                cur_loop = asyncio.get_running_loop()
            except RuntimeError:
                cur_loop = None
            if cur_loop is self._loop:
                cur_task = asyncio.current_task()
                if self._reader_task is not cur_task:
                    self._reader_task.cancel()
            elif not self._loop.is_closed():
                self._loop.call_soon_threadsafe(self._reader_task.cancel)

    async def _read_loop(self) -> None:
        try:
            while not self.closed:
                data = await self.reader.read(65536)
                if not data:
                    break
                should_break = False
                try:
                    async with self._lock:
                        try:
                            events = self.conn.receive_data(data)
                        except H2Error:
                            should_break = True
                            events = []
                        if not should_break:
                            for event in events:
                                self._dispatch(event)
                            try:
                                await self._flush_locked()
                            except (OSError, asyncio.TimeoutError):
                                should_break = True
                finally:
                    if self._write_failed and not self.closed:
                        self.close_nowait()
                if should_break or self.closed:
                    break
        except (OSError, asyncio.TimeoutError, asyncio.CancelledError):
            pass
        finally:
            self.closed = True
            self._mux_state = self.STATE_CLOSED
            self._LIVE_MUXES.discard(self)
            for state in list(self.streams.values()):
                state.closed = True
                state.ended = True
                if state.headers_ready is not None and not state.headers_ready.done():
                    state.headers_ready.set_exception(
                        _m_ve_gemini_common_models.GeminiStreamError(
                            "RobinService HTTP/2 connection closed"
                        )
                    )
                state.queue.put_nowait(None)
                if state.ended_event is not None:
                    state.ended_event.set()
                if state.window_event is not None:
                    state.window_event.set()
            self._window_event.set()
            self._fail_pending_pings()
            self.streams.clear()
            if self.pool_key and _ROBIN_HTTP2_MUXES.get(self.pool_key) is self:
                _ROBIN_HTTP2_MUXES.pop(self.pool_key, None)
            try:
                self.writer.close()
            except OSError:
                pass

    def _dispatch(self, event: Any) -> None:
        sid = getattr(event, "stream_id", None)
        state = self.streams.get(sid) if sid is not None else None
        if isinstance(event, h2.events.DataReceived):
            self.conn.acknowledge_received_data(
                event.flow_controlled_length, event.stream_id
            )
            if state is not None:
                state.last_data_monotonic = time.monotonic()
                state.queue.put_nowait(bytes(event.data))
        elif isinstance(event, h2.events.ResponseReceived):
            if state is not None:
                status = _robin_absorb_headers(state.headers, event.headers)
                if status:
                    state.status = status
                if state.headers_ready is not None and not state.headers_ready.done():
                    state.headers_ready.set_result(True)
        elif isinstance(event, h2.events.TrailersReceived):
            if state is not None:
                _robin_absorb_headers(state.headers, event.headers)
        elif isinstance(event, h2.events.StreamEnded):
            if state is not None:
                state.ended = True
                state.closed = True
                if state.headers_ready is not None and not state.headers_ready.done():
                    state.headers_ready.set_result(True)
                state.queue.put_nowait(None)
                if state.ended_event is not None:
                    state.ended_event.set()
                if state.window_event is not None:
                    state.window_event.set()
        elif isinstance(event, h2.events.StreamReset):
            if state is not None:
                state.reset_error_code = getattr(event, "error_code", None)
                state.ended = True
                state.closed = True
                if state.headers_ready is not None and not state.headers_ready.done():
                    state.headers_ready.set_result(False)
                state.queue.put_nowait(None)
                if state.ended_event is not None:
                    state.ended_event.set()
                if state.window_event is not None:
                    state.window_event.set()
        elif isinstance(event, h2.events.WindowUpdated):
            if sid == 0 or sid is None:
                self._window_event.set()
            elif state is not None and state.window_event is not None:
                state.window_event.set()
        elif isinstance(event, h2.events.PingAckReceived):
            opaque = bytes(getattr(event, "ping_data", b"") or b"")
            fut = self._pending_pings.pop(opaque, None)
            if fut is not None and not fut.done():
                fut.set_result(True)
        elif isinstance(event, h2.events.ConnectionTerminated):
            self.closed = True
            self._window_event.set()
            self._fail_pending_pings()

    async def _execute_ping_probe(
        self, eff_timeout: float
    ) -> Literal["alive", "transient_timeout", "dead"]:
        """Execute one HTTP/2 PING round-trip and classify timeout/failure into three states."""
        if self.closed or self.conn is None:
            return "dead"
        deadline = time.monotonic() + eff_timeout
        loop = asyncio.get_running_loop()
        opaque = os.urandom(8)
        while opaque in self._pending_pings:
            opaque = os.urandom(8)
        fut: asyncio.Future[bool] = loop.create_future()
        lock_min = max(0.01, float(_m_ve_core_config._ROBIN_MUX_LOCK_WAIT_MIN_SECONDS))
        try:
            rem_acq = deadline - time.monotonic()
            try:
                await asyncio.wait_for(
                    self._lock.acquire(), timeout=max(lock_min, rem_acq)
                )
            except asyncio.TimeoutError:
                # Stage 1: local write-lock contention before PING was even sent.
                return "transient_timeout"
            try:
                if self.closed or self.conn is None:
                    return "dead"
                self._pending_pings[opaque] = fut
                self.conn.ping(opaque)
                try:
                    await self._flush_locked(
                        timeout_s=max(lock_min, deadline - time.monotonic())
                    )
                except (OSError, H2Error, asyncio.TimeoutError):
                    return "dead"
            finally:
                self._lock.release()
                if self._write_failed and not self.closed:
                    self.close_nowait()
            if self.closed or self._write_failed:
                return "dead"
            rem_wait = max(lock_min, deadline - time.monotonic())
            try:
                ack_ok = bool(await asyncio.wait_for(fut, timeout=rem_wait))
            except asyncio.TimeoutError:
                if self.closed:
                    return "dead"
                if self.draining:
                    self.close_nowait()
                    return "dead"
                self._consecutive_ping_failures += 1
                max_fail = max(
                    1, int(_m_ve_core_config._ROBIN_ERT_PING_MAX_CONSECUTIVE_FAILURES)
                )
                if self._consecutive_ping_failures >= max_fail:
                    self.enter_draining()
                    return "dead"
                return "transient_timeout"
            if ack_ok:
                self._consecutive_ping_failures = 0
                return "alive"
            return "dead"
        except asyncio.CancelledError:
            raise
        except (OSError, H2Error, RuntimeError):
            if not self.closed:
                self.close_nowait()
            return "dead"
        finally:
            self._pending_pings.pop(opaque, None)

    async def ping_status(
        self, *, timeout_s: float | None = None
    ) -> Literal["alive", "transient_timeout", "dead"]:
        """Send an HTTP/2 PING (singleflight-coalesced for default/long timeouts) and return three-state status."""
        if self.closed or self.conn is None:
            return "dead"
        default_ping_timeout = max(
            0.05, float(_m_ve_core_config._ROBIN_ERT_PING_TIMEOUT_SECONDS)
        )
        if timeout_s is not None and float(timeout_s) < default_ping_timeout:
            return await self._execute_ping_probe(max(0.05, float(timeout_s)))

        attempt = self._inflight_ping
        if attempt is None or attempt.task.done():
            ping_task = asyncio.create_task(
                self._execute_ping_probe(default_ping_timeout)
            )
            attempt = _InflightPingAttempt(task=ping_task)
            self._inflight_ping = attempt

            def _consume_ping_task(
                done_task: asyncio.Task[Literal["alive", "transient_timeout", "dead"]],
                bound_attempt: _InflightPingAttempt = attempt,
            ) -> None:
                if self._inflight_ping is bound_attempt:
                    self._inflight_ping = None
                if done_task.cancelled():
                    return
                try:
                    done_task.exception()
                except asyncio.CancelledError:
                    pass

            ping_task.add_done_callback(_consume_ping_task)

        attempt.waiter_count += 1
        try:
            if timeout_s is None:
                return await asyncio.shield(attempt.task)
            return await asyncio.wait_for(
                asyncio.shield(attempt.task), timeout=max(0.05, float(timeout_s))
            )
        except asyncio.TimeoutError:
            return "transient_timeout"
        except asyncio.CancelledError:
            cur_task = asyncio.current_task()
            if (self.closed or self.conn is None) and (
                cur_task is None or cur_task.cancelling() == 0
            ):
                return "dead"
            raise
        finally:
            attempt.waiter_count = max(0, attempt.waiter_count - 1)
            if attempt.waiter_count == 0:
                if self._inflight_ping is attempt:
                    self._inflight_ping = None
                if not attempt.task.done():
                    attempt.task.cancel()

    async def ping(self, *, timeout_s: float | None = None) -> bool:
        """Send an HTTP/2 PING frame and return True only when the matching PING ACK arrives."""
        return (await self.ping_status(timeout_s=timeout_s)) == "alive"

    async def _flush_locked(self, *, timeout_s: float | None = None) -> None:
        outbound = self.conn.data_to_send()
        if outbound:
            self.writer.write(outbound)
            write_timeout = self._effective_write_timeout_seconds()
            eff_timeout = (
                write_timeout
                if timeout_s is None
                else min(
                    write_timeout,
                    max(0.02, float(timeout_s)),
                )
            )
            try:
                await asyncio.wait_for(
                    self.writer.drain(),
                    timeout=eff_timeout,
                )
            except (asyncio.TimeoutError, OSError):
                self._write_failed = True
                raise

    def _drop_state(self, stream_id: int) -> None:
        state = self.streams.pop(stream_id, None)
        if state is not None:
            state.closed = True
            state.ended = True
            if state.headers_ready is not None and not state.headers_ready.done():
                state.headers_ready.set_result(False)
            if state.ended_event is not None:
                state.ended_event.set()
            if state.window_event is not None:
                state.window_event.set()
            state.queue.put_nowait(None)

    async def open_stream(
        self,
        path: str,
        headers: dict[str, str],
        payload: bytes,
        *,
        end_stream: bool = True,
        timeout_s: float | None = None,
    ) -> _RobinHTTP2Response:
        if self.closed or self.draining:
            return _robin_synthetic_response(
                502,
                (
                    "RobinService HTTP/2 connection is draining"
                    if self.draining and not self.closed
                    else "RobinService HTTP/2 connection is closed"
                ),
                error_kind="transport_error",
                mux=self,
            )
        open_deadline = (
            time.monotonic() + max(0.02, float(timeout_s))
            if timeout_s is not None
            else None
        )
        state = _RobinHTTP2StreamState(
            stream_id=0,
            queue=asyncio.Queue(),
            headers={"Content-Type": "application/grpc"},
            headers_ready=asyncio.get_running_loop().create_future(),
            ended_event=asyncio.Event(),
            window_event=asyncio.Event(),
        )
        authority = f"{self.host}:443" if ":" not in self.host else self.host
        grpc_timeout = headers.get("grpc-timeout") or (
            f"{_m_ve_core_config._ROBIN_MUX_GRPC_TIMEOUT_MS}m"
            if (not end_stream or path.endswith("/ProcessQuery"))
            else f"{_m_ve_core_config._ROBIN_MUX_GRPC_STREAM_TIMEOUT_US}u"
        )
        request_headers = [
            (":method", "POST"),
            (":authority", authority),
            (":scheme", "https"),
            (":path", path),
            ("content-type", headers.get("Content-Type") or "application/grpc"),
            ("te", "trailers"),
            ("authorization", headers.get("Authorization") or ""),
            (
                "user-agent",
                headers.get("User-Agent")
                or _m_ve_gemini_common_models.GEMINI_ROBIN_GRPC_USER_AGENT,
            ),
            (
                "grpc-accept-encoding",
                headers.get("grpc-accept-encoding") or "identity,gzip",
            ),
            ("grpc-timeout", grpc_timeout),
        ]
        server_token = headers.get("X-Server-Token") or headers.get("x-server-token")
        if server_token:
            request_headers.append(("x-server-token", server_token))
        accept_encoding = headers.get("accept-encoding") or headers.get(
            "Accept-Encoding"
        )
        if accept_encoding:
            request_headers.append(("accept-encoding", accept_encoding))
        lower_headers = {str(k).lower(): v for k, v in headers.items()}
        for extra_name in (
            "x-ios-bundle-identifier",
            "accept-language",
            "grpc-encoding",
            "x-goog-ext-202964622-bin",
        ):
            extra_value = lower_headers.get(extra_name)
            if extra_value:
                request_headers.append((extra_name, str(extra_value)))
        try:
            lock_acquired = False
            if open_deadline is not None:
                try:
                    await asyncio.wait_for(
                        self._lock.acquire(),
                        timeout=max(0.02, open_deadline - time.monotonic()),
                    )
                    lock_acquired = True
                except asyncio.TimeoutError:
                    return _robin_synthetic_response(
                        504,
                        "RobinService HTTP/2 lock acquire timed out",
                        error_kind="open_timeout",
                        mux=self,
                    )
            else:
                await self._lock.acquire()
                lock_acquired = True
            try:
                try:
                    try:
                        if self.closed or self.draining:
                            return _robin_synthetic_response(
                                502,
                                (
                                    "RobinService HTTP/2 connection is draining"
                                    if self.draining and not self.closed
                                    else "RobinService HTTP/2 connection is closed"
                                ),
                                error_kind="transport_error",
                                mux=self,
                            )
                        if not self.has_stream_capacity():
                            return _robin_synthetic_response(
                                502,
                                "RobinService HTTP/2 concurrent stream capacity reached",
                                error_kind="mux_capacity_exhausted",
                                mux=self,
                            )
                        stream_id = self.conn.get_next_available_stream_id()
                        state.stream_id = stream_id
                        self.streams[stream_id] = state
                        header_only_end = bool(end_stream and not payload)
                        self.conn.send_headers(
                            stream_id, request_headers, end_stream=header_only_end
                        )
                        state.client_ended = header_only_end
                        if open_deadline is None:
                            await self._flush_locked()
                        else:
                            flush_rem = max(0.02, open_deadline - time.monotonic())
                            flush_params = inspect.signature(
                                self._flush_locked
                            ).parameters
                            if "timeout_s" in flush_params or any(
                                p.kind == inspect.Parameter.VAR_KEYWORD
                                for p in flush_params.values()
                            ):
                                await self._flush_locked(timeout_s=flush_rem)
                            else:
                                try:
                                    await asyncio.wait_for(
                                        self._flush_locked(),
                                        timeout=min(
                                            self._effective_write_timeout_seconds(),
                                            flush_rem,
                                        ),
                                    )
                                except asyncio.TimeoutError:
                                    self._write_failed = True
                                    raise
                    finally:
                        if lock_acquired:
                            self._lock.release()
                            lock_acquired = False
                finally:
                    if self._write_failed and not self.closed:
                        self.close_nowait()
            except asyncio.TimeoutError:
                self._drop_state_and_maybe_close_sync(state.stream_id)
                return _robin_synthetic_response(
                    504,
                    "RobinService HTTP/2 headers flush timed out",
                    error_kind="open_timeout",
                    mux=self,
                )
            except (H2Error, OSError) as exc:
                self._drop_state_and_maybe_close_sync(state.stream_id)
                if (
                    isinstance(exc, H2Error)
                    and type(exc).__name__ == "TooManyStreamsError"
                ):
                    return _robin_synthetic_response(
                        502,
                        f"RobinService HTTP/2 max concurrent streams reached: {exc}",
                        error_kind="mux_capacity_exhausted",
                        mux=self,
                    )
                return _robin_synthetic_response(
                    502,
                    f"RobinService HTTP/2 send failed: {exc}",
                    error_kind="transport_error",
                    mux=self,
                )
            if payload:
                try:
                    if open_deadline is not None:
                        await asyncio.wait_for(
                            self.send_data(
                                state.stream_id, payload, end_stream=end_stream
                            ),
                            timeout=max(0.02, open_deadline - time.monotonic()),
                        )
                    else:
                        await self.send_data(
                            state.stream_id, payload, end_stream=end_stream
                        )
                except asyncio.TimeoutError:
                    if self.closed:
                        self._drop_state_and_maybe_close_sync(state.stream_id)
                    else:
                        try:
                            await asyncio.wait_for(
                                self.release_stream(state.stream_id, reset=True),
                                timeout=_m_ve_core_config._ROBIN_MUX_FAST_RELEASE_TIMEOUT_SECONDS,
                            )
                        except (asyncio.TimeoutError, Exception):
                            self._write_failed = True
                            if not self.closed:
                                self.close_nowait()
                            self._drop_state_and_maybe_close_sync(state.stream_id)
                    return _robin_synthetic_response(
                        504,
                        "RobinService HTTP/2 payload flush timed out",
                        error_kind="open_timeout",
                        mux=self,
                    )
                except (
                    H2Error,
                    OSError,
                    _m_ve_gemini_common_models.GeminiStreamError,
                ) as exc:
                    self._drop_state_and_maybe_close_sync(state.stream_id)
                    return _robin_synthetic_response(
                        502,
                        f"RobinService HTTP/2 send failed: {exc}",
                        error_kind="transport_error",
                        mux=self,
                    )
            try:
                assert state.headers_ready is not None
                first_evt_to = _m_ve_core_config.GEMINI_FIRST_EVENT_TIMEOUT_SECONDS
                hdr_timeout = (
                    min(
                        first_evt_to,
                        max(0.02, open_deadline - time.monotonic()),
                    )
                    if open_deadline is not None
                    else first_evt_to
                )
                await asyncio.wait_for(state.headers_ready, hdr_timeout)
            except asyncio.TimeoutError:
                if open_deadline is not None:
                    try:
                        await asyncio.wait_for(
                            self.release_stream(state.stream_id, reset=True),
                            timeout=_m_ve_core_config._ROBIN_MUX_FAST_RELEASE_TIMEOUT_SECONDS,
                        )
                    except (asyncio.TimeoutError, Exception):
                        self._drop_state_and_maybe_close_sync(state.stream_id)
                else:
                    await self.release_stream(state.stream_id, reset=True)
                return _robin_synthetic_response(
                    504,
                    "RobinService HTTP/2 response headers timed out",
                    error_kind="open_timeout",
                    mux=self,
                )
            if not state.status:
                await self.release_stream(state.stream_id, reset=True)
                return _robin_synthetic_response(
                    502,
                    "RobinService closed the stream before sending response headers",
                    error_kind="transport_error",
                    mux=self,
                )
            grpc_status = str(state.headers.get("grpc-status") or "")
            if state.status >= 400 or grpc_status not in ("", "0"):
                body = await self.collect_body(state)
                mapped = state.status
                if grpc_status == "8":
                    mapped = 429
                elif grpc_status == "16":
                    mapped = 401
                elif grpc_status == "7":
                    mapped = 403
                elif grpc_status not in ("", "0") and state.status < 400:
                    mapped = 502
                detail = urllib.parse.unquote(state.headers.get("grpc-message") or "")
                if not detail:
                    detail = body.decode("utf-8", "replace").strip() or (
                        f"RobinService returned HTTP {state.status}"
                    )
                await self.release_stream(state.stream_id, reset=not state.ended)
                err_kind = (
                    "auth_401"
                    if mapped == 401
                    else ("open_timeout" if mapped == 504 else "http_error")
                )
                return _robin_synthetic_response(
                    mapped,
                    detail,
                    headers=dict(state.headers),
                    error_kind=err_kind,
                    mux=self,
                )
            return _RobinMuxResponse(self, state)
        except asyncio.CancelledError:
            if state.stream_id > 0 and state.stream_id in self.streams:
                self._schedule_release_stream(state.stream_id, reset=True)
            raise

    async def send_data(
        self,
        stream_id: int,
        data: bytes,
        *,
        end_stream: bool = False,
        write_guard: Callable[[], bool] | None = None,
    ) -> None:
        if self.closed:
            raise _m_ve_gemini_common_models.GeminiStreamError(
                "RobinService HTTP/2 connection is closed"
            )
        offset = 0
        while offset < len(data):
            wait_event: asyncio.Event | None = None
            try:
                async with self._lock:
                    state = self.streams.get(stream_id)
                    if (
                        self.closed
                        or state is None
                        or state.closed
                        or (write_guard is not None and not write_guard())
                    ):
                        raise _m_ve_gemini_common_models.GeminiStreamError(
                            "RobinService HTTP/2 stream is closed"
                        )
                    window = self.conn.local_flow_control_window(stream_id)
                    if window <= 0:
                        if state.window_event is None:
                            state.window_event = asyncio.Event()
                        state.window_event.clear()
                        if self.closed or state.closed or stream_id not in self.streams:
                            raise _m_ve_gemini_common_models.GeminiStreamError(
                                "RobinService HTTP/2 stream is closed"
                            )
                        wait_event = state.window_event
                    else:
                        chunk = data[
                            offset : offset
                            + min(window, self.conn.max_outbound_frame_size)
                        ]
                        self.conn.send_data(stream_id, chunk, end_stream=False)
                        offset += len(chunk)
                        await self._flush_locked()
            finally:
                if self._write_failed and not self.closed:
                    self.close_nowait()
            if wait_event is not None:
                try:
                    await asyncio.wait_for(
                        wait_event.wait(),
                        _m_ve_core_config.GEMINI_STREAM_IDLE_TIMEOUT_SECONDS,
                    )
                except asyncio.TimeoutError as exc:
                    raise _m_ve_gemini_common_models.GeminiStreamError(
                        "RobinService HTTP/2 flow-control window timed out"
                    ) from exc
        if end_stream:
            try:
                async with self._lock:
                    state = self.streams.get(stream_id)
                    if (
                        self.closed
                        or state is None
                        or state.closed
                        or (write_guard is not None and not write_guard())
                    ):
                        raise _m_ve_gemini_common_models.GeminiStreamError(
                            "RobinService HTTP/2 stream is closed"
                        )
                    self.conn.send_data(stream_id, b"", end_stream=True)
                    state.client_ended = True
                    await self._flush_locked()
            finally:
                if self._write_failed and not self.closed:
                    self.close_nowait()

    async def collect_body(
        self,
        state: _RobinHTTP2StreamState,
        timeout_seconds: float | None = None,
    ) -> bytes:
        eff_timeout = (
            _m_ve_core_config._ROBIN_MUX_COLLECT_BODY_TIMEOUT_SECONDS
            if timeout_seconds is None
            else float(timeout_seconds)
        )
        out = bytearray()
        deadline = asyncio.get_running_loop().time() + max(0.1, eff_timeout)
        while True:
            remaining = deadline - asyncio.get_running_loop().time()
            if remaining <= 0:
                break
            try:
                item = await asyncio.wait_for(state.queue.get(), remaining)
            except asyncio.TimeoutError:
                break
            if item is None or isinstance(item, BaseException):
                break
            out.extend(item)
        return bytes(out)

    async def release_stream(self, stream_id: int, *, reset: bool) -> None:
        # Stage 1: lock-free local removal & waiter wakeup (idempotent)
        state = self.streams.pop(stream_id, None)
        if state is not None:
            state.closed = True
            state.ended = True
            if state.headers_ready is not None and not state.headers_ready.done():
                state.headers_ready.set_result(False)
            if state.ended_event is not None:
                state.ended_event.set()
            if state.window_event is not None:
                state.window_event.set()
            state.queue.put_nowait(None)
        try:
            # Stage 2: bounded best-effort RST_STREAM + flush
            if state is not None and reset and not self.closed:
                acquired = False
                try:
                    await asyncio.wait_for(
                        self._lock.acquire(),
                        timeout=self._effective_write_timeout_seconds(),
                    )
                    acquired = True
                except asyncio.TimeoutError:
                    acquired = False
                if acquired:
                    try:
                        if not self.closed:
                            try:
                                self.conn.reset_stream(stream_id)
                            except H2Error:
                                pass
                            else:
                                try:
                                    await self._flush_locked()
                                except (OSError, asyncio.TimeoutError):
                                    pass
                    finally:
                        self._lock.release()
                        if self._write_failed and not self.closed:
                            self.close_nowait()
        finally:
            if (
                not self.closed
                and not self.streams
                and (
                    self.draining
                    or (
                        self.pool_key is not None
                        and _ROBIN_HTTP2_MUXES.get(self.pool_key) is not self
                    )
                )
            ):
                self.close_nowait()


_ROBIN_HTTP2_MUXES: dict[tuple[str, str], _RobinHTTP2Mux] = {}

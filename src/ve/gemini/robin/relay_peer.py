from __future__ import annotations

import asyncio
from collections.abc import Mapping
from dataclasses import dataclass, field
import errno
import json
import os
import socket
import stat
import time
from typing import Awaitable, Callable, Sequence
import uuid

import ve.core.config as _m_ve_core_config
from ve.core.config import (
    _RELAY_PEER_ACK_TIMEOUT_SECONDS as _RELAY_PEER_ACK_TIMEOUT_SECONDS,
    _RELAY_PEER_DEFAULT_MAX_LINE_BYTES as _RELAY_PEER_DEFAULT_MAX_LINE_BYTES,
    _llm_log,
)

_RELAY_PEER_PROTOCOL_VERSION = 1
_RELAY_PEER_MAX_SUN_PATH_BYTES = 103

_RelayPeerToolHandler = Callable[
    [str, dict[str, object], asyncio.Event],
    Awaitable[tuple[dict[str, object], bool, list[dict[str, str]] | None]],
]
_RelayPeerDispatchCb = Callable[
    [str, str, str, dict[str, object], str, str, float],
    Awaitable[None],
]
_RelayPeerCancelCb = Callable[[str, str], Awaitable[None]]


def _relay_peer_enabled() -> bool:
    """Explicit opt-in gate for the local UDS Relay Peer Broker (default disabled)."""
    raw = str(os.getenv("VE_RELAY_PEER_ENABLED", "0") or "0").strip().lower()
    return raw in ("1", "true", "yes", "on")


def _relay_peer_socket_path() -> str:
    """Resolve the local UDS path shared by the main broker and peer clients."""
    raw = str(os.getenv("VE_RELAY_PEER_SOCKET_PATH", "") or "").strip()
    if raw:
        return os.path.expanduser(raw)
    return f"/tmp/ve_rp_{os.getuid()}/broker.sock"


def _relay_peer_validate_socket_path(raw_path: str) -> str:
    """Validate that a UDS path is absolute and fits macOS sun_path (<= 103 bytes)."""
    path = os.path.expanduser(str(raw_path or "").strip())
    if not path:
        raise ValueError("relay peer socket path must not be empty")
    if not os.path.isabs(path):
        raise ValueError(f"relay peer socket path must be absolute: {path!r}")
    encoded = os.fsencode(path)
    if len(encoded) > _RELAY_PEER_MAX_SUN_PATH_BYTES:
        raise ValueError(
            f"relay peer socket path exceeds {_RELAY_PEER_MAX_SUN_PATH_BYTES} bytes "
            f"({len(encoded)} bytes): {path!r}"
        )
    return path


def _relay_peer_prepare_parent_dir(socket_path: str) -> None:
    """Ensure the socket parent directory is private (0700) without touching process umask."""
    parent = os.path.dirname(socket_path)
    if not parent:
        raise ValueError(f"invalid relay peer socket parent for {socket_path!r}")
    my_uid = os.getuid()
    try:
        st = os.lstat(parent)
    except FileNotFoundError:
        os.mkdir(parent, 0o700)
        os.chmod(parent, 0o700)
        st = os.lstat(parent)
        if stat.S_ISLNK(st.st_mode) or not stat.S_ISDIR(st.st_mode):
            raise PermissionError(
                f"created relay peer socket parent is not a real directory: {parent!r}"
            ) from None
        if st.st_uid != my_uid or stat.S_IMODE(st.st_mode) != 0o700:
            raise PermissionError(
                f"created relay peer socket parent failed 0700/uid check: {parent!r}"
            ) from None
        return
    if stat.S_ISLNK(st.st_mode) or not stat.S_ISDIR(st.st_mode):
        raise PermissionError(
            f"relay peer socket parent must be a real directory (non-symlink): {parent!r}"
        )
    if st.st_uid != my_uid:
        raise PermissionError(
            f"relay peer socket parent is not owned by uid {my_uid}: {parent!r}"
        )
    if (stat.S_IMODE(st.st_mode) & 0o077) != 0:
        raise PermissionError(
            f"relay peer socket parent must not be group/other accessible: {parent!r}"
        )


def _relay_peer_check_and_clean_target(socket_path: str) -> None:
    """Verify an existing target path via lstat and unlink only same-user stale sockets."""
    try:
        st = os.lstat(socket_path)
    except FileNotFoundError:
        return
    if stat.S_ISLNK(st.st_mode):
        raise PermissionError(
            f"refusing symlink target for relay peer socket: {socket_path!r}"
        )
    if not stat.S_ISSOCK(st.st_mode):
        raise PermissionError(
            f"refusing non-socket target for relay peer socket: {socket_path!r}"
        )
    my_uid = os.getuid()
    if st.st_uid != my_uid:
        raise PermissionError(
            f"refusing relay peer socket owned by another uid: {socket_path!r}"
        )
    probe = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    try:
        probe.setblocking(False)
        try:
            probe.connect(socket_path)
        except BlockingIOError as exc:
            raise OSError(
                errno.EADDRINUSE, "relay peer broker already listening", socket_path
            ) from exc
        except OSError as exc:
            if exc.errno == errno.ECONNREFUSED:
                os.unlink(socket_path)
                return
            if exc.errno in (errno.EINPROGRESS, errno.EALREADY, errno.EAGAIN):
                raise OSError(
                    errno.EADDRINUSE, "relay peer broker already listening", socket_path
                ) from exc
            raise
        raise OSError(
            errno.EADDRINUSE, "relay peer broker already listening", socket_path
        )
    finally:
        probe.close()


def _relay_peer_verify_client_socket(socket_path: str) -> str:
    """Verify the target UDS before a peer client connects."""
    path = _relay_peer_validate_socket_path(socket_path)
    st = os.lstat(path)
    if stat.S_ISLNK(st.st_mode):
        raise PermissionError(
            f"refusing symlink target for relay peer socket: {path!r}"
        )
    if not stat.S_ISSOCK(st.st_mode):
        raise PermissionError(
            f"refusing non-socket target for relay peer socket: {path!r}"
        )
    my_uid = os.getuid()
    if st.st_uid != my_uid:
        raise PermissionError(
            f"refusing relay peer socket owned by another uid: {path!r}"
        )
    return path


def _relay_peer_validate_tools(
    raw_tools: object,
) -> tuple[list[dict[str, object]], str]:
    """Validate and normalize standard MCP tool declarations registered by a peer."""
    if not isinstance(raw_tools, list):
        return [], "tools must be a list"
    clean: list[dict[str, object]] = []
    seen: set[str] = set()
    for item in raw_tools:
        if not isinstance(item, Mapping):
            return [], "each tool entry must be an object"
        name = str(item.get("name") or "").strip()
        if not name:
            return [], "tool name must not be empty"
        if name == "list_mcp":
            return [], "tool name 'list_mcp' is reserved"
        if name in seen:
            return [], f"duplicate tool name: {name}"
        seen.add(name)
        raw_schema = item.get("inputSchema")
        if raw_schema is None:
            schema: dict[str, object] = {"type": "object", "properties": {}}
        elif isinstance(raw_schema, Mapping):
            schema = {str(k): v for k, v in raw_schema.items()}
        else:
            return [], f"tool {name!r} inputSchema must be an object"
        props = schema.get("properties")
        if isinstance(props, Mapping):
            if "_ve_tl_id" in props or "_ve_wire_call_id" in props:
                return [], f"tool {name!r} must not pre-declare internal routing params"
        req = schema.get("required")
        if isinstance(req, (list, tuple)):
            for key in req:
                if key in ("_ve_tl_id", "_ve_wire_call_id"):
                    return (
                        [],
                        f"tool {name!r} must not require internal routing params",
                    )
        entry: dict[str, object] = {
            "name": name,
            "description": str(item.get("description") or ""),
            "inputSchema": schema,
        }
        annotations = item.get("annotations")
        if isinstance(annotations, Mapping) and annotations:
            entry["annotations"] = {str(k): v for k, v in annotations.items()}
        clean.append(entry)
    return clean, ""


def _relay_peer_sanitize_images(
    raw_images: object,
) -> list[dict[str, str]] | None:
    """Keep only well-formed {mime_type, data_b64} image entries."""
    if not isinstance(raw_images, Sequence) or isinstance(raw_images, (str, bytes)):
        return None
    out: list[dict[str, str]] = []
    for item in raw_images:
        if not isinstance(item, Mapping):
            continue
        mime = item.get("mime_type")
        data = item.get("data_b64")
        if isinstance(mime, str) and isinstance(data, str) and mime.strip() and data:
            out.append({"mime_type": mime.strip(), "data_b64": data})
    return out or None


async def _relay_peer_write_frame(
    writer: asyncio.StreamWriter,
    write_lock: asyncio.Lock,
    frame: dict[str, object],
    max_line_bytes: int,
    write_timeout_s: float | None = None,
) -> None:
    """Serialize and write one NDJSON frame under the per-connection lock with bounded timeout."""
    raw = (
        json.dumps(frame, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
        + b"\n"
    )
    if len(raw) > max_line_bytes:
        raise ValueError(
            f"relay peer frame exceeds max_line_bytes ({len(raw)} > {max_line_bytes})"
        )
    eff_write_timeout = (
        _m_ve_core_config._RELAY_PEER_WRITE_TIMEOUT_SECONDS
        if write_timeout_s is None
        else float(write_timeout_s)
    )
    timeout = max(0.01, eff_write_timeout)
    deadline = time.monotonic() + timeout
    try:
        await asyncio.wait_for(write_lock.acquire(), timeout=timeout)
    except TimeoutError as exc:
        try:
            writer.close()
        except Exception:
            pass
        try:
            transport = getattr(writer, "transport", None)
            if transport is not None and hasattr(transport, "abort"):
                transport.abort()
        except Exception:
            pass
        raise ConnectionError("relay peer write lock timed out") from exc
    try:
        if writer.is_closing():
            raise ConnectionError("relay peer stream is closing")
        writer.write(raw)
        remaining = max(0.01, deadline - time.monotonic())
        try:
            await asyncio.wait_for(writer.drain(), timeout=remaining)
        except TimeoutError as exc:
            try:
                writer.close()
            except Exception:
                pass
            try:
                transport = getattr(writer, "transport", None)
                if transport is not None and hasattr(transport, "abort"):
                    transport.abort()
            except Exception:
                pass
            raise ConnectionError("relay peer write drain timed out") from exc
    finally:
        write_lock.release()


@dataclass
class _RelayPeerConnection:
    conn_id: str
    reader: asyncio.StreamReader
    writer: asyncio.StreamWriter
    write_lock: asyncio.Lock = field(default_factory=asyncio.Lock)
    peer_id: str = ""
    peer_name: str = ""
    handshake_done: bool = False
    closed: bool = False
    inflight_calls: dict[str, str] = field(default_factory=dict)


class _RelayPeerBroker:
    """Local Unix domain socket NDJSON broker for concurrent Relay peer processes."""

    def __init__(
        self,
        *,
        socket_path: str = "",
        max_line_bytes: int | None = None,
        is_relay_ready: Callable[[], bool],
        on_register_run: Callable[
            [
                str,
                str,
                str,
                list[dict[str, object]],
                str,
                _RelayPeerDispatchCb,
                _RelayPeerCancelCb,
            ],
            tuple[bool, str],
        ],
        on_update_tools: Callable[
            [str, str, list[dict[str, object]]], tuple[bool, str]
        ],
        on_unregister_run: Callable[[str, str], tuple[bool, str]],
        on_pq_announce: Callable[[str, str, str, str], tuple[bool, str]],
        on_pq_retire: Callable[[str, str, str], tuple[bool, str]],
        on_peer_disconnect: Callable[[str, set[str]], None],
        on_settle_call: Callable[
            [str, dict[str, object], bool, list[dict[str, str]] | None], bool
        ],
    ) -> None:
        self._configured_path = str(socket_path or "").strip()
        eff_max_line_bytes = (
            _m_ve_core_config._RELAY_PEER_DEFAULT_MAX_LINE_BYTES
            if max_line_bytes is None
            else int(max_line_bytes)
        )
        self._max_line_bytes = max(65536, eff_max_line_bytes)
        self._write_timeout_s: float = (
            _m_ve_core_config._RELAY_PEER_WRITE_TIMEOUT_SECONDS
        )
        self._is_relay_ready = is_relay_ready
        self._on_register_run = on_register_run
        self._on_update_tools = on_update_tools
        self._on_unregister_run = on_unregister_run
        self._on_pq_announce = on_pq_announce
        self._on_pq_retire = on_pq_retire
        self._on_peer_disconnect = on_peer_disconnect
        self._on_settle_call = on_settle_call
        self._server: asyncio.AbstractServer | None = None
        self._loop: asyncio.AbstractEventLoop | None = None
        self._bound_path: str = ""
        self._bound_inode: tuple[int, int] | None = None
        self._conns: dict[str, _RelayPeerConnection] = {}
        self._client_tasks: set[asyncio.Task[object]] = set()

    @staticmethod
    def _unlink_socket_safely(
        path: str, expected_inode: tuple[int, int] | None
    ) -> None:
        if not path or expected_inode is None:
            return
        try:
            cur_st = os.lstat(path)
        except OSError:
            return
        if (
            not stat.S_ISLNK(cur_st.st_mode)
            and stat.S_ISSOCK(cur_st.st_mode)
            and (cur_st.st_dev, cur_st.st_ino) == expected_inode
        ):
            try:
                os.unlink(path)
            except OSError:
                pass

    @property
    def socket_path(self) -> str:
        return self._bound_path or self._configured_path

    @property
    def is_serving(self) -> bool:
        return self._server is not None and self._server.is_serving()

    async def start(self) -> None:
        if self._server is not None:
            return
        raw_path = self._configured_path or _relay_peer_socket_path()
        path = _relay_peer_validate_socket_path(raw_path)
        _relay_peer_prepare_parent_dir(path)
        _relay_peer_check_and_clean_target(path)
        sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        bound = False
        bound_inode: tuple[int, int] | None = None
        try:
            sock.bind(path)
            bound = True
            st0 = os.lstat(path)
            if (
                stat.S_ISLNK(st0.st_mode)
                or not stat.S_ISSOCK(st0.st_mode)
                or st0.st_uid != os.getuid()
            ):
                raise PermissionError(
                    f"bound relay peer path is not a user-owned socket: {path!r}"
                )
            bound_inode = (st0.st_dev, st0.st_ino)
            os.chmod(path, 0o600)
            st = os.lstat(path)
            if (
                stat.S_ISLNK(st.st_mode)
                or not stat.S_ISSOCK(st.st_mode)
                or st.st_uid != os.getuid()
                or (st.st_dev, st.st_ino) != bound_inode
            ):
                raise PermissionError(
                    f"bound relay peer path is not a socket: {path!r}"
                )
            if stat.S_IMODE(st.st_mode) != 0o600:
                raise PermissionError(
                    f"relay peer socket mode is not 0600: {oct(stat.S_IMODE(st.st_mode))}"
                )
            sock.listen(64)
            sock.setblocking(False)
            server = await asyncio.start_unix_server(
                self._handle_client,
                sock=sock,
                limit=self._max_line_bytes,
            )
        except BaseException:
            try:
                sock.close()
            except OSError:
                pass
            if bound:
                self._unlink_socket_safely(path, bound_inode)
            raise
        self._loop = asyncio.get_running_loop()
        self._server = server
        self._bound_path = path
        self._bound_inode = bound_inode
        _llm_log.info("VEH relay peer broker listening on %s", path)

    async def close(self) -> None:
        server = self._server
        self._server = None
        bound_path = self._bound_path
        bound_inode = self._bound_inode
        self._bound_path = ""
        self._bound_inode = None
        try:
            if server is not None:
                server.close()
            conns = list(self._conns.values())
            for conn in conns:
                conn.closed = True
                try:
                    conn.writer.close()
                except Exception:
                    pass
            tasks = [t for t in list(self._client_tasks) if not t.done()]
            for t in tasks:
                t.cancel()
            if tasks:
                await asyncio.gather(*tasks, return_exceptions=True)
            for conn in conns:
                try:
                    await asyncio.wait_for(
                        conn.writer.wait_closed(),
                        timeout=_m_ve_core_config._ROBIN_RELAY_CLOSE_WAIT_TIMEOUT_SECONDS,
                    )
                except Exception:
                    try:
                        transport = getattr(conn.writer, "transport", None)
                        if transport is not None and hasattr(transport, "abort"):
                            transport.abort()
                    except Exception:
                        pass
            if server is not None:
                try:
                    await asyncio.wait_for(
                        server.wait_closed(),
                        timeout=_m_ve_core_config._ROBIN_RELAY_CLOSE_WAIT_TIMEOUT_SECONDS,
                    )
                except Exception:
                    pass
        finally:
            self._loop = None
            self._unlink_socket_safely(bound_path, bound_inode)

    async def _send_on_conn(
        self, conn: _RelayPeerConnection, frame: dict[str, object]
    ) -> None:
        if conn.closed:
            raise ConnectionError("relay peer connection closed")
        try:
            await _relay_peer_write_frame(
                conn.writer,
                conn.write_lock,
                frame,
                self._max_line_bytes,
                write_timeout_s=self._write_timeout_s,
            )
        except (ConnectionError, OSError):
            conn.closed = True
            try:
                conn.writer.close()
            except Exception:
                pass
            raise

    def _make_dispatch_cb(self, conn: _RelayPeerConnection) -> _RelayPeerDispatchCb:
        async def _dispatch_local(
            call_token: str,
            run_id: str,
            tool_name: str,
            arguments: dict[str, object],
            wire_call_id: str,
            routed_by: str,
            timeout_s: float,
        ) -> None:
            if conn.closed:
                raise ConnectionError("relay peer connection closed")
            conn.inflight_calls[call_token] = run_id
            frame: dict[str, object] = {
                "type": "tools_call",
                "call_token": call_token,
                "run_id": run_id,
                "tool_name": tool_name,
                "arguments": arguments,
                "wire_call_id": wire_call_id,
                "routed_by": routed_by,
                "timeout_s": float(timeout_s),
            }
            try:
                await self._send_on_conn(conn, frame)
            except BaseException:
                conn.inflight_calls.pop(call_token, None)
                raise

        async def _dispatch(
            call_token: str,
            run_id: str,
            tool_name: str,
            arguments: dict[str, object],
            wire_call_id: str,
            routed_by: str,
            timeout_s: float,
        ) -> None:
            broker_loop = self._loop
            try:
                current = asyncio.get_running_loop()
            except RuntimeError:
                current = None
            if broker_loop is None or broker_loop.is_closed():
                raise ConnectionError("relay peer broker loop is closed")
            coro = _dispatch_local(
                call_token,
                run_id,
                tool_name,
                arguments,
                wire_call_id,
                routed_by,
                timeout_s,
            )
            if current is broker_loop:
                await coro
                return
            try:
                fut = asyncio.run_coroutine_threadsafe(coro, broker_loop)
            except RuntimeError as exc:
                coro.close()
                raise ConnectionError("relay peer broker loop is closed") from exc
            await asyncio.wrap_future(fut)

        return _dispatch

    def _make_cancel_cb(self, conn: _RelayPeerConnection) -> _RelayPeerCancelCb:
        async def _cancel_local(call_token: str, reason: str) -> None:
            conn.inflight_calls.pop(call_token, None)
            if conn.closed:
                return
            try:
                await self._send_on_conn(
                    conn,
                    {
                        "type": "cancel",
                        "call_token": call_token,
                        "reason": str(reason or "cancelled"),
                    },
                )
            except (OSError, ConnectionError, ValueError):
                pass

        async def _cancel(call_token: str, reason: str) -> None:
            broker_loop = self._loop
            if broker_loop is None or broker_loop.is_closed():
                return
            try:
                current = asyncio.get_running_loop()
            except RuntimeError:
                current = None
            coro = _cancel_local(call_token, reason)
            if current is broker_loop:
                await coro
                return
            try:
                fut = asyncio.run_coroutine_threadsafe(coro, broker_loop)
            except RuntimeError:
                coro.close()
                return
            try:
                await asyncio.wrap_future(fut)
            except (RuntimeError, OSError, ConnectionError):
                pass

        return _cancel

    async def _send_ack(
        self, conn: _RelayPeerConnection, req_id: str, ok: bool, error: str = ""
    ) -> None:
        await self._send_on_conn(
            conn,
            {
                "type": "ack",
                "req_id": req_id,
                "ok": bool(ok),
                "error": str(error or ""),
            },
        )

    async def _handle_client(
        self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
        task = asyncio.current_task()
        if task is not None:
            self._client_tasks.add(task)
        conn = _RelayPeerConnection(
            conn_id=f"conn_{uuid.uuid4().hex[:10]}",
            reader=reader,
            writer=writer,
        )
        try:
            while not conn.closed:
                try:
                    raw_line = await reader.readline()
                except (ValueError, asyncio.LimitOverrunError) as exc:
                    _llm_log.warning(
                        "VEH relay peer frame exceeded limit (%s): %s",
                        conn.peer_id or conn.conn_id,
                        exc,
                    )
                    break
                except (ConnectionError, OSError):
                    break
                if not raw_line:
                    break
                if len(raw_line) > self._max_line_bytes:
                    _llm_log.warning(
                        "VEH relay peer frame exceeded max_line_bytes (%s)",
                        conn.peer_id or conn.conn_id,
                    )
                    break
                try:
                    frame = json.loads(raw_line.decode("utf-8"))
                except (UnicodeDecodeError, ValueError):
                    _llm_log.warning(
                        "VEH relay peer sent invalid JSON (%s)",
                        conn.peer_id or conn.conn_id,
                    )
                    break
                if not isinstance(frame, dict):
                    break
                msg_type = str(frame.get("type") or "")
                if not conn.handshake_done:
                    if msg_type != "hello":
                        break
                    proto = frame.get("protocol")
                    if proto != _RELAY_PEER_PROTOCOL_VERSION or isinstance(proto, bool):
                        break
                    conn.peer_id = f"peer_{uuid.uuid4().hex[:10]}"
                    conn.peer_name = str(frame.get("peer_name") or "peer").strip()
                    conn.handshake_done = True
                    self._conns[conn.peer_id] = conn
                    await self._send_on_conn(
                        conn,
                        {
                            "type": "hello_ack",
                            "protocol": _RELAY_PEER_PROTOCOL_VERSION,
                            "peer_id": conn.peer_id,
                            "relay_ready": bool(self._is_relay_ready()),
                        },
                    )
                    continue
                if msg_type == "hello":
                    break
                if msg_type == "ping":
                    raw_ts = frame.get("ts")
                    ts_val = (
                        float(raw_ts)
                        if isinstance(raw_ts, (int, float))
                        and not isinstance(raw_ts, bool)
                        else time.time()
                    )
                    await self._send_on_conn(conn, {"type": "pong", "ts": ts_val})
                elif msg_type == "register_run":
                    req_id = frame.get("req_id")
                    if not isinstance(req_id, str) or not req_id.strip():
                        break
                    run_id = str(frame.get("run_id") or "").strip()
                    session_id = str(frame.get("session_id") or "").strip()
                    if not run_id:
                        await self._send_ack(conn, req_id, False, "run_id is required")
                        continue
                    tools, tool_err = _relay_peer_validate_tools(frame.get("tools"))
                    if tool_err:
                        await self._send_ack(conn, req_id, False, tool_err)
                        continue
                    ok, err = self._on_register_run(
                        conn.peer_id,
                        conn.conn_id,
                        run_id,
                        tools,
                        session_id,
                        self._make_dispatch_cb(conn),
                        self._make_cancel_cb(conn),
                    )
                    await self._send_ack(conn, req_id, ok, err)
                elif msg_type == "update_tools":
                    req_id = frame.get("req_id")
                    if not isinstance(req_id, str) or not req_id.strip():
                        break
                    run_id = str(frame.get("run_id") or "").strip()
                    if not run_id:
                        await self._send_ack(conn, req_id, False, "run_id is required")
                        continue
                    tools, tool_err = _relay_peer_validate_tools(frame.get("tools"))
                    if tool_err:
                        await self._send_ack(conn, req_id, False, tool_err)
                        continue
                    ok, err = self._on_update_tools(conn.peer_id, run_id, tools)
                    await self._send_ack(conn, req_id, ok, err)
                elif msg_type == "unregister_run":
                    req_id = frame.get("req_id")
                    if not isinstance(req_id, str) or not req_id.strip():
                        break
                    run_id = str(frame.get("run_id") or "").strip()
                    if not run_id:
                        await self._send_ack(conn, req_id, False, "run_id is required")
                        continue
                    ok, err = self._on_unregister_run(conn.peer_id, run_id)
                    if ok:
                        stale_tokens = [
                            tok
                            for tok, owner_rid in list(conn.inflight_calls.items())
                            if owner_rid == run_id
                        ]
                        for tok in stale_tokens:
                            conn.inflight_calls.pop(tok, None)
                            self._on_settle_call(
                                tok,
                                {
                                    "status": "error",
                                    "error": "relay peer run unregistered",
                                },
                                True,
                                None,
                            )
                    await self._send_ack(conn, req_id, ok, err)
                elif msg_type == "pq_announce":
                    run_id = str(frame.get("run_id") or "").strip()
                    tool_name = str(frame.get("tool_name") or "").strip()
                    call_id = str(frame.get("call_id") or "").strip()
                    ok, err = self._on_pq_announce(
                        conn.peer_id, run_id, tool_name, call_id
                    )
                    req_id = frame.get("req_id")
                    if isinstance(req_id, str) and req_id.strip():
                        await self._send_ack(conn, req_id, ok, err)
                elif msg_type == "pq_retire":
                    run_id = str(frame.get("run_id") or "").strip()
                    call_id = str(frame.get("call_id") or "").strip()
                    ok, err = self._on_pq_retire(conn.peer_id, run_id, call_id)
                    req_id = frame.get("req_id")
                    if isinstance(req_id, str) and req_id.strip():
                        await self._send_ack(conn, req_id, ok, err)
                elif msg_type == "tools_result":
                    call_token = str(frame.get("call_token") or "").strip()
                    if not call_token:
                        continue
                    owner_rid = conn.inflight_calls.pop(call_token, None)
                    if owner_rid is None:
                        continue
                    raw_res = frame.get("result")
                    res_dict: dict[str, object] = (
                        {str(k): v for k, v in raw_res.items()}
                        if isinstance(raw_res, Mapping)
                        else {}
                    )
                    is_err = bool(frame.get("is_error"))
                    clean_images = _relay_peer_sanitize_images(frame.get("images"))
                    self._on_settle_call(call_token, res_dict, is_err, clean_images)
                else:
                    _llm_log.debug(
                        "ignoring unknown relay peer frame type %r", msg_type
                    )
        except asyncio.CancelledError:
            pass
        except (ConnectionError, OSError):
            pass
        finally:
            conn.closed = True
            if conn.peer_id:
                self._conns.pop(conn.peer_id, None)
            inflight_tokens = set(conn.inflight_calls.keys())
            conn.inflight_calls.clear()
            if conn.peer_id:
                self._on_peer_disconnect(conn.peer_id, inflight_tokens)
            try:
                writer.close()
            except Exception:
                pass
            try:
                await asyncio.wait_for(
                    writer.wait_closed(),
                    timeout=_m_ve_core_config._ROBIN_RELAY_CLOSE_WAIT_TIMEOUT_SECONDS,
                )
            except Exception:
                try:
                    transport = getattr(writer, "transport", None)
                    if transport is not None and hasattr(transport, "abort"):
                        transport.abort()
                except Exception:
                    pass
            if task is not None:
                self._client_tasks.discard(task)


class RelayPeerClient:
    """Lightweight local UDS client for registering peer runs with the Relay Peer Broker."""

    def __init__(
        self,
        socket_path: str = "",
        peer_name: str = "peer",
        *,
        max_line_bytes: int | None = None,
    ) -> None:
        self._configured_path = str(socket_path or "").strip()
        self._resolved_path = ""
        self._peer_name = str(peer_name or "peer").strip() or "peer"
        eff_max_line_bytes = (
            _m_ve_core_config._RELAY_PEER_DEFAULT_MAX_LINE_BYTES
            if max_line_bytes is None
            else int(max_line_bytes)
        )
        self._max_line_bytes = max(65536, eff_max_line_bytes)
        self._peer_id = ""
        self._relay_ready = False
        self._reader: asyncio.StreamReader | None = None
        self._writer: asyncio.StreamWriter | None = None
        self._write_lock = asyncio.Lock()
        self._read_task: asyncio.Task[None] | None = None
        self._handlers: dict[str, _RelayPeerToolHandler] = {}
        self._pending_acks: dict[str, asyncio.Future[tuple[bool, str]]] = {}
        self._call_tasks: dict[str, asyncio.Task[None]] = {}
        self._call_cancels: dict[str, asyncio.Event] = {}
        self._closed = False

    @property
    def peer_id(self) -> str:
        return self._peer_id

    @property
    def relay_ready(self) -> bool:
        return self._relay_ready

    @property
    def socket_path(self) -> str:
        return self._resolved_path or self._configured_path or _relay_peer_socket_path()

    async def __aenter__(self) -> RelayPeerClient:
        await self.connect()
        return self

    async def __aexit__(self, exc_type: object, exc: object, tb: object) -> None:
        await self.close()

    async def connect(self) -> None:
        if self._writer is not None and not self._closed:
            return
        raw_path = self._configured_path or _relay_peer_socket_path()
        path = _relay_peer_verify_client_socket(raw_path)
        reader, writer = await asyncio.open_unix_connection(
            path, limit=self._max_line_bytes
        )
        self._reader = reader
        self._writer = writer
        self._resolved_path = path
        self._closed = False
        try:
            await _relay_peer_write_frame(
                writer,
                self._write_lock,
                {
                    "type": "hello",
                    "protocol": _RELAY_PEER_PROTOCOL_VERSION,
                    "peer_name": self._peer_name,
                },
                self._max_line_bytes,
            )
            raw_line = await asyncio.wait_for(
                reader.readline(),
                timeout=_m_ve_core_config._RELAY_PEER_ACK_TIMEOUT_SECONDS,
            )
            if not raw_line:
                raise ConnectionError("relay peer broker closed before hello_ack")
            ack = json.loads(raw_line.decode("utf-8"))
            if (
                not isinstance(ack, dict)
                or ack.get("type") != "hello_ack"
                or ack.get("protocol") != _RELAY_PEER_PROTOCOL_VERSION
            ):
                raise ConnectionError("invalid hello_ack from relay peer broker")
            pid = str(ack.get("peer_id") or "").strip()
            if not pid:
                raise ConnectionError("empty peer_id in hello_ack")
            self._peer_id = pid
            self._relay_ready = bool(ack.get("relay_ready"))
        except BaseException:
            await self.close()
            raise
        self._read_task = asyncio.create_task(self._read_loop())

    async def close(self) -> None:
        self._closed = True
        for fut in list(self._pending_acks.values()):
            if not fut.done():
                fut.set_exception(ConnectionError("relay peer client closed"))
        self._pending_acks.clear()
        for evt in list(self._call_cancels.values()):
            evt.set()
        self._call_cancels.clear()
        tasks_to_wait: list[asyncio.Task[None]] = []
        read_task = self._read_task
        self._read_task = None
        if read_task is not None and not read_task.done():
            read_task.cancel()
            tasks_to_wait.append(read_task)
        for t in list(self._call_tasks.values()):
            if not t.done():
                t.cancel()
            tasks_to_wait.append(t)
        self._call_tasks.clear()
        writer = self._writer
        self._writer = None
        self._reader = None
        if writer is not None:
            try:
                writer.close()
            except Exception:
                pass
        if tasks_to_wait:
            await asyncio.gather(*tasks_to_wait, return_exceptions=True)
        if writer is not None:
            try:
                await asyncio.wait_for(
                    writer.wait_closed(),
                    timeout=_m_ve_core_config._ROBIN_RELAY_CLOSE_WAIT_TIMEOUT_SECONDS,
                )
            except Exception:
                try:
                    transport = getattr(writer, "transport", None)
                    if transport is not None and hasattr(transport, "abort"):
                        transport.abort()
                except Exception:
                    pass
        self._handlers.clear()

    async def _send_frame(self, frame: dict[str, object]) -> None:
        writer = self._writer
        if self._closed or writer is None:
            raise ConnectionError("relay peer client is not connected")
        await _relay_peer_write_frame(
            writer, self._write_lock, frame, self._max_line_bytes
        )

    async def _request_ack(
        self,
        frame: dict[str, object],
        *,
        timeout_s: float | None = None,
    ) -> None:
        eff_timeout = (
            _m_ve_core_config._RELAY_PEER_ACK_TIMEOUT_SECONDS
            if timeout_s is None
            else float(timeout_s)
        )
        req_id = f"req_{uuid.uuid4().hex[:10]}"
        fut: asyncio.Future[tuple[bool, str]] = (
            asyncio.get_running_loop().create_future()
        )
        self._pending_acks[req_id] = fut
        payload = dict(frame)
        payload["req_id"] = req_id
        try:
            await self._send_frame(payload)
            ok, err = await asyncio.wait_for(fut, timeout=eff_timeout)
        finally:
            self._pending_acks.pop(req_id, None)
        if not ok:
            low = err.lower()
            if "own" in low or "permission" in low:
                raise PermissionError(err or "relay peer request denied")
            raise ValueError(err or "relay peer request rejected")

    async def register_run(
        self,
        run_id: str,
        tools: list[dict[str, object]],
        handler: _RelayPeerToolHandler,
        *,
        session_id: str = "",
    ) -> None:
        rid = str(run_id or "").strip()
        if not rid:
            raise ValueError("run_id is required")
        self._handlers[rid] = handler
        try:
            await self._request_ack(
                {
                    "type": "register_run",
                    "run_id": rid,
                    "tools": tools,
                    "session_id": str(session_id or ""),
                }
            )
        except BaseException:
            self._handlers.pop(rid, None)
            raise

    async def update_tools(self, run_id: str, tools: list[dict[str, object]]) -> None:
        rid = str(run_id or "").strip()
        if not rid:
            raise ValueError("run_id is required")
        await self._request_ack(
            {
                "type": "update_tools",
                "run_id": rid,
                "tools": tools,
            }
        )

    async def announce_pq(
        self,
        run_id: str,
        *,
        tool_name: str = "",
        call_id: str = "",
        wait_ack: bool = False,
    ) -> None:
        frame: dict[str, object] = {
            "type": "pq_announce",
            "run_id": str(run_id or "").strip(),
            "tool_name": str(tool_name or "").strip(),
            "call_id": str(call_id or "").strip(),
        }
        if wait_ack:
            await self._request_ack(frame)
        else:
            await self._send_frame(frame)

    async def retire_pq(
        self,
        run_id: str,
        *,
        call_id: str = "",
        wait_ack: bool = False,
    ) -> None:
        frame: dict[str, object] = {
            "type": "pq_retire",
            "run_id": str(run_id or "").strip(),
            "call_id": str(call_id or "").strip(),
        }
        if wait_ack:
            await self._request_ack(frame)
        else:
            await self._send_frame(frame)

    async def unregister_run(self, run_id: str) -> None:
        rid = str(run_id or "").strip()
        if not rid:
            raise ValueError("run_id is required")
        try:
            await self._request_ack(
                {
                    "type": "unregister_run",
                    "run_id": rid,
                }
            )
        finally:
            self._handlers.pop(rid, None)

    async def _run_tool_call(
        self,
        call_token: str,
        run_id: str,
        tool_name: str,
        arguments: dict[str, object],
        cancel_evt: asyncio.Event,
    ) -> None:
        handler = self._handlers.get(run_id)
        if handler is None:
            result_dict: dict[str, object] = {
                "status": "error",
                "error": f"no handler registered for peer run {run_id!r}",
            }
            is_err = True
            images: list[dict[str, str]] | None = None
        else:
            try:
                result_dict, is_err, images = await handler(
                    tool_name, arguments, cancel_evt
                )
            except asyncio.CancelledError:
                return
            except Exception as exc:
                result_dict = {
                    "status": "error",
                    "error": f"peer tool handler error: {exc}",
                }
                is_err = True
                images = None
        if cancel_evt.is_set() or self._closed:
            return
        frame: dict[str, object] = {
            "type": "tools_result",
            "call_token": call_token,
            "result": result_dict,
            "is_error": bool(is_err),
            "images": images,
        }
        try:
            await self._send_frame(frame)
        except (ValueError, TypeError) as exc:
            err_text = f"peer tool result encode error: {type(exc).__name__}: {exc}"[
                :512
            ]
            fallback_frame: dict[str, object] = {
                "type": "tools_result",
                "call_token": call_token,
                "result": {"status": "error", "error": err_text},
                "is_error": True,
                "images": None,
            }
            try:
                await self._send_frame(fallback_frame)
            except (OSError, ConnectionError, ValueError, TypeError):
                pass
        except (OSError, ConnectionError):
            pass

    async def _read_loop(self) -> None:
        reader = self._reader
        if reader is None:
            return
        try:
            while not self._closed:
                try:
                    raw_line = await reader.readline()
                except (
                    ValueError,
                    asyncio.LimitOverrunError,
                    ConnectionError,
                    OSError,
                ):
                    break
                if not raw_line:
                    break
                try:
                    frame = json.loads(raw_line.decode("utf-8"))
                except (UnicodeDecodeError, ValueError):
                    break
                if not isinstance(frame, dict):
                    break
                msg_type = str(frame.get("type") or "")
                if msg_type == "ack":
                    req_id = str(frame.get("req_id") or "")
                    fut = self._pending_acks.get(req_id)
                    if fut is not None and not fut.done():
                        fut.set_result(
                            (bool(frame.get("ok")), str(frame.get("error") or ""))
                        )
                elif msg_type == "ping":
                    raw_ts = frame.get("ts")
                    ts_val = (
                        float(raw_ts)
                        if isinstance(raw_ts, (int, float))
                        and not isinstance(raw_ts, bool)
                        else time.time()
                    )
                    try:
                        await self._send_frame({"type": "pong", "ts": ts_val})
                    except (OSError, ConnectionError, ValueError):
                        break
                elif msg_type == "tools_call":
                    call_token = str(frame.get("call_token") or "").strip()
                    run_id = str(frame.get("run_id") or "").strip()
                    tool_name = str(frame.get("tool_name") or "").strip()
                    raw_args = frame.get("arguments")
                    args_dict: dict[str, object] = (
                        {str(k): v for k, v in raw_args.items()}
                        if isinstance(raw_args, Mapping)
                        else {}
                    )
                    if not call_token or not run_id or not tool_name:
                        continue
                    cancel_evt = asyncio.Event()
                    self._call_cancels[call_token] = cancel_evt
                    task = asyncio.create_task(
                        self._run_tool_call(
                            call_token, run_id, tool_name, args_dict, cancel_evt
                        )
                    )
                    self._call_tasks[call_token] = task

                    def _cleanup_call_task(
                        _done: asyncio.Task[None], _tok: str = call_token
                    ) -> None:
                        self._call_tasks.pop(_tok, None)
                        self._call_cancels.pop(_tok, None)

                    task.add_done_callback(_cleanup_call_task)
                elif msg_type == "cancel":
                    call_token = str(frame.get("call_token") or "").strip()
                    evt = self._call_cancels.get(call_token)
                    if evt is not None:
                        evt.set()
                    call_task = self._call_tasks.get(call_token)
                    if call_task is not None and not call_task.done():
                        call_task.cancel()
        except asyncio.CancelledError:
            pass
        finally:
            self._closed = True
            for evt in list(self._call_cancels.values()):
                evt.set()
            for call_task in list(self._call_tasks.values()):
                if not call_task.done():
                    call_task.cancel()
            for fut in list(self._pending_acks.values()):
                if not fut.done():
                    fut.set_exception(ConnectionError("relay peer connection closed"))
            self._pending_acks.clear()
            writer = self._writer
            self._writer = None
            if writer is not None:
                try:
                    writer.close()
                except Exception:
                    pass
                try:
                    await asyncio.wait_for(
                        writer.wait_closed(),
                        timeout=_m_ve_core_config._ROBIN_RELAY_CLOSE_WAIT_TIMEOUT_SECONDS,
                    )
                except Exception:
                    try:
                        transport = getattr(writer, "transport", None)
                        if transport is not None and hasattr(transport, "abort"):
                            transport.abort()
                    except Exception:
                        pass

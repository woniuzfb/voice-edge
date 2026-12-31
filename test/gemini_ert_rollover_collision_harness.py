#!/usr/bin/env python3
"""Compressed-cycle ERT rollover collision harness (`--dry-run` offline & `--live` real Robin).

Verifies zero tool loss, zero REMOTE_TOOL_TIMEOUT, bounded 0.0ms rollover gap,
and complete four-state tool ledger (`pq_announced -> ert_delivered ->
delivered_to_dsh -> ert_outbound_done`) across single-session and dual-concurrent
Robin sessions colliding with compressed ERT rollover cycles.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import re
import shutil
import sys
import tempfile
import time
from collections.abc import Callable
from pathlib import Path
from typing import cast

import aiohttp
import h2.config
import h2.connection
import h2.events

_REPO_ROOT = Path(__file__).resolve().parents[1]
_SRC_DIR = _REPO_ROOT / "src"
if str(_SRC_DIR) not in sys.path:
    sys.path.insert(0, str(_SRC_DIR))
if str(_REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(_REPO_ROOT))


class _InMemoryH2Transport(asyncio.Transport):
    """Self-contained in-memory asyncio.Transport pairing `_RobinHTTP2Mux` with an H2 server peer."""

    def __init__(
        self,
        loop: asyncio.AbstractEventLoop,
        protocol: asyncio.Protocol,
        reader: asyncio.StreamReader,
        on_client_bytes: Callable[[bytes], None],
    ) -> None:
        super().__init__()
        self._loop = loop
        self._protocol = protocol
        self._reader = reader
        self._on_client_bytes = on_client_bytes
        self._closing = False

    def is_closing(self) -> bool:
        return self._closing

    def write(self, data: bytes | bytearray | memoryview) -> None:
        if self._closing or not data:
            return
        self._on_client_bytes(bytes(data))

    def writelines(self, list_of_data: object) -> None:
        if self._closing:
            return
        if isinstance(list_of_data, (list, tuple)):
            for chunk in list_of_data:
                if isinstance(chunk, (bytes, bytearray, memoryview)):
                    self.write(chunk)

    def write_eof(self) -> None:
        return None

    def can_write_eof(self) -> bool:
        return False

    def close(self) -> None:
        if self._closing:
            return
        self._closing = True
        self._reader.feed_eof()
        self._loop.call_soon(self._protocol.connection_lost, None)

    def abort(self) -> None:
        self.close()

    def get_extra_info(self, name: str, default: object = None) -> object:
        if name == "peername":
            return ("127.0.0.1", 443)
        if name == "sockname":
            return ("127.0.0.1", 50000)
        return default


def _dyn_getattr(obj: object, attr: str) -> object:
    return getattr(obj, attr)


def _dyn_setattr(obj: object, attr: str, value: object) -> None:
    setattr(obj, attr, value)


def _read_jsonl_events(dbg_dir: Path) -> list[dict[str, object]]:
    out: list[dict[str, object]] = []
    for jf in dbg_dir.glob("*.jsonl"):
        for ln in jf.read_text(encoding="utf-8").splitlines():
            if ln.strip():
                out.append(json.loads(ln))
    return out


class _ErtRolloverWireTap:
    """Byte-level HTTP/2 wire tap aligned with `_RobinHTTP2Mux` signatures."""

    def __init__(self, mux_cls: type[object]) -> None:
        self._mux_cls = mux_cls
        self._orig_open = cast(
            Callable[..., object], _dyn_getattr(mux_cls, "open_stream")
        )
        self._orig_send = cast(
            Callable[..., object], _dyn_getattr(mux_cls, "send_data")
        )
        self._orig_dispatch = cast(
            Callable[..., object], _dyn_getattr(mux_cls, "_dispatch")
        )
        self._orig_release = cast(
            Callable[..., object], _dyn_getattr(mux_cls, "release_stream")
        )
        self._installed = False
        self.ert_streams_by_key: dict[tuple[int, int], dict[str, object]] = {}
        self.opened_count: int = 0
        self.closed_count: int = 0
        self.gap_ms_samples: list[float] = []
        self._last_closed_mono_by_conv: dict[str, float] = {}
        self._active_ert_keys_by_conv: dict[str, set[tuple[int, int]]] = {}
        self._conv_by_key: dict[tuple[int, int], str] = {}

    @staticmethod
    def _extract_conv_key(body: bytes) -> str:
        m = re.search(rb"(?<![a-zA-Z0-9_])c_[a-zA-Z0-9_]{6,}", body)
        return m.group(0).decode("ascii") if m is not None else "default"

    def _mark_stream_closed(self, key: tuple[int, int], closed_mono: float) -> None:
        conv_key = self._conv_by_key.pop(key, None)
        if conv_key is None:
            return
        active_set = self._active_ert_keys_by_conv.get(conv_key)
        if active_set is not None:
            active_set.discard(key)
        self.closed_count += 1
        self._last_closed_mono_by_conv[conv_key] = closed_mono
        info = self.ert_streams_by_key.get(key)
        if info is not None:
            info["closed_mono"] = closed_mono

    def install(self) -> None:
        if self._installed:
            return
        tap = self
        orig_open = self._orig_open
        orig_send = self._orig_send
        orig_dispatch = self._orig_dispatch
        orig_release = self._orig_release

        async def _tapped_open_stream(
            mux_self: object,
            path: str,
            headers: dict[str, str],
            body: bytes,
            *,
            end_stream: bool = True,
            timeout_s: float | None = None,
        ) -> object:
            resp_coro = orig_open(
                mux_self,
                path,
                headers,
                body,
                end_stream=end_stream,
                timeout_s=timeout_s,
            )
            resp = await cast(asyncio.Future[object], resp_coro)
            if "ExecuteRemoteTools" in str(path):
                st = getattr(resp, "_state", None)
                sid = int(getattr(st, "stream_id", 0) or 0)
                if sid > 0:
                    key = (id(mux_self), sid)
                    conv_key = tap._extract_conv_key(body)
                    now_m = time.monotonic()
                    active_set = tap._active_ert_keys_by_conv.setdefault(
                        conv_key, set()
                    )
                    last_closed = tap._last_closed_mono_by_conv.get(conv_key, 0.0)
                    if not active_set and last_closed > 0.0:
                        tap.gap_ms_samples.append(
                            max(0.0, (now_m - last_closed) * 1000.0)
                        )
                    elif active_set:
                        tap.gap_ms_samples.append(0.0)
                    active_set.add(key)
                    tap._conv_by_key[key] = conv_key
                    tap.opened_count += 1
                    tap.ert_streams_by_key[key] = {
                        "path": path,
                        "conv_key": conv_key,
                        "opened_mono": now_m,
                        "closed_mono": 0.0,
                    }
            return resp

        async def _tapped_send_data(
            mux_self: object,
            stream_id: int,
            data: bytes,
            *,
            end_stream: bool = False,
            write_guard: Callable[[], bool] | None = None,
        ) -> None:
            send_coro = orig_send(
                mux_self,
                stream_id,
                data,
                end_stream=end_stream,
                write_guard=write_guard,
            )
            await cast(asyncio.Future[None], send_coro)

        def _tapped_dispatch(mux_self: object, event: object) -> None:
            if isinstance(event, (h2.events.StreamEnded, h2.events.StreamReset)):
                sid = int(getattr(event, "stream_id", 0) or 0)
                if sid > 0:
                    tap._mark_stream_closed((id(mux_self), sid), time.monotonic())
            elif isinstance(event, h2.events.ConnectionTerminated):
                now_m = time.monotonic()
                mux_id = id(mux_self)
                for k in [k for k in tap._conv_by_key if k[0] == mux_id]:
                    tap._mark_stream_closed(k, now_m)
            orig_dispatch(mux_self, event)

        async def _tapped_release_stream(
            mux_self: object, stream_id: int, *, reset: bool
        ) -> None:
            tap._mark_stream_closed((id(mux_self), int(stream_id)), time.monotonic())
            rel_coro = orig_release(mux_self, stream_id, reset=reset)
            await cast(asyncio.Future[None], rel_coro)

        _dyn_setattr(self._mux_cls, "open_stream", _tapped_open_stream)
        _dyn_setattr(self._mux_cls, "send_data", _tapped_send_data)
        _dyn_setattr(self._mux_cls, "_dispatch", _tapped_dispatch)
        _dyn_setattr(self._mux_cls, "release_stream", _tapped_release_stream)
        self._installed = True

    def restore(self) -> None:
        if not self._installed:
            return
        _dyn_setattr(self._mux_cls, "open_stream", self._orig_open)
        _dyn_setattr(self._mux_cls, "send_data", self._orig_send)
        _dyn_setattr(self._mux_cls, "_dispatch", self._orig_dispatch)
        _dyn_setattr(self._mux_cls, "release_stream", self._orig_release)
        self._installed = False


class _InMemoryRobinH2Server:
    """Lightweight in-memory HTTP/2 Robin server peer for offline `--dry-run` collision verification."""

    def __init__(
        self,
        loop: asyncio.AbstractEventLoop,
        reader: asyncio.StreamReader,
        *,
        pb_bytes: Callable[[int, bytes], bytes],
        pb_varint: Callable[[int, int], bytes],
        pb_struct: Callable[[dict[str, object]], bytes],
        pack_grpc: Callable[[list[bytes]], bytes],
        unpack_grpc: Callable[[bytearray], list[bytes]],
        mode_id: str,
    ) -> None:
        self._loop = loop
        self._reader = reader
        self._pb_bytes = pb_bytes
        self._pb_varint = pb_varint
        self._pb_struct = pb_struct
        self._pack_grpc = pack_grpc
        self._unpack_grpc = unpack_grpc
        self._mode_id = mode_id
        self._conn = h2.connection.H2Connection(
            config=h2.config.H2Configuration(client_side=False)
        )
        self._conn.initiate_connection()
        self._flush_to_client()
        self._stream_paths: dict[int, str] = {}
        self._stream_bufs: dict[int, bytearray] = {}
        self._pq_stream_by_conv: dict[str, int] = {}
        self._ert_streams_by_conv: dict[str, list[int]] = {}
        self._ert_gen_counter_by_conv: dict[str, int] = {}
        self._ert_stream_gen_by_sid: dict[int, int] = {}
        self._ert_ready_events: dict[str, asyncio.Event] = {}
        self._dual_ert_events: dict[str, asyncio.Event] = {}
        self._ert_acked_streams: set[int] = set()
        self._conv_step: dict[str, int] = {}
        self._conv_counter = 0
        self._pending_tasks: set[asyncio.Task[None]] = set()
        self.tool_responses_received: dict[str, int] = {}
        self.ert_streams_opened: int = 0
        self.tool_delivery_records: list[dict[str, object]] = []

    def server_close_ert_stream(self, stream_id: int, *, reset: bool = False) -> None:
        if reset:
            self._conn.reset_stream(stream_id)
        else:
            self._conn.send_headers(stream_id, [("grpc-status", "0")], end_stream=True)
        for conv_streams in self._ert_streams_by_conv.values():
            if stream_id in conv_streams:
                conv_streams.remove(stream_id)
        self._flush_to_client()

    def _flush_to_client(self) -> None:
        data = self._conn.data_to_send()
        if data:
            self._reader.feed_data(data)

    def _send_headers_and_data(
        self,
        stream_id: int,
        payload: bytes,
        *,
        end_stream: bool,
    ) -> None:
        self._conn.send_headers(
            stream_id,
            [
                (":status", "200"),
                ("content-type", "application/grpc"),
            ],
            end_stream=False,
        )
        if payload:
            self._conn.send_data(stream_id, payload, end_stream=False)
        if end_stream:
            self._conn.send_headers(
                stream_id,
                [("grpc-status", "0")],
                end_stream=True,
            )
        self._flush_to_client()

    def _build_user_status_frame(self) -> bytes:
        mode_entry = (
            self._pb_bytes(1, self._mode_id.encode("utf-8"))
            + self._pb_bytes(19, b"4 Neon")
            + self._pb_varint(21, 1)
            + self._pb_varint(23, 3)
        )
        body = self._pb_bytes(17, mode_entry)
        return self._pack_grpc([body])

    def _build_register_device_frame(self) -> bytes:
        return self._pack_grpc([self._pb_bytes(1, b"dev_dryrun_001")])

    def _build_ert_connect_ack(self) -> bytes:
        ack = self._pb_bytes(
            1, self._pb_varint(1, 1) + self._pb_bytes(2, b"ert_sess_dryrun")
        )
        return self._pack_grpc([ack])

    def _build_pq_announce(
        self, conv_id: str, req_id: str, call_ids: list[str]
    ) -> bytes:
        s_inner = b""
        for cid in call_ids:
            ns_msg = self._pb_bytes(1, b"client") + self._pb_bytes(2, b"execute_mcp")
            t_item = (
                self._pb_bytes(1, b"Running bash")
                + self._pb_varint(4, 1)
                + self._pb_bytes(8, self._pb_bytes(1, ns_msg))
                + self._pb_bytes(10, cid.encode("utf-8"))
            )
            s_inner += self._pb_bytes(1, t_item)
        live_entry = self._pb_bytes(13, s_inner)
        ids_msg = self._pb_bytes(1, conv_id.encode("utf-8")) + self._pb_bytes(
            2, req_id.encode("utf-8")
        )
        cgr = self._pb_bytes(2, ids_msg) + self._pb_bytes(6, live_entry)
        return self._pack_grpc([self._pb_bytes(1003, self._pb_bytes(1, cgr))])

    def _build_ert_tool_frame(self, call_id: str, cmd: str) -> bytes:
        args_struct = self._pb_struct(
            {
                "ServerName": "veh",
                "ToolName": "bash",
                "Arguments": {"command": cmd},
            }
        )
        fc = (
            self._pb_bytes(1, b"client:execute_mcp")
            + self._pb_bytes(2, call_id.encode("utf-8"))
            + self._pb_bytes(3, args_struct)
        )
        return self._pack_grpc([self._pb_bytes(2, self._pb_bytes(1, fc))])

    def _build_pq_final(self, conv_id: str, req_id: str, text: str) -> bytes:
        ids_msg = self._pb_bytes(1, conv_id.encode("utf-8")) + self._pb_bytes(
            2, req_id.encode("utf-8")
        )
        cand = (
            self._pb_bytes(1, f"rc_{req_id}".encode("utf-8"))
            + self._pb_bytes(2, self._pb_bytes(1, text.encode("utf-8")))
            + self._pb_varint(19, 2)
        )
        cgr = (
            self._pb_bytes(1, cand)
            + self._pb_bytes(2, ids_msg)
            + self._pb_bytes(25, self._mode_id.encode("utf-8"))
            + self._pb_bytes(30, b"Used 4 Neon High model")
            + self._pb_varint(41, 3)
        )
        ext = self._pb_bytes(1, cgr) + self._pb_varint(2, 1)
        return self._pack_grpc([self._pb_bytes(1003, ext)])

    def _extract_conv_id_from_bytes(self, raw: bytes) -> str:
        text = raw.decode("latin1")
        marker = "c_dryrun_"
        idx = text.find(marker)
        if idx < 0:
            return ""
        end = idx + len(marker)
        while end < len(text) and (text[end].isalnum() or text[end] == "_"):
            end += 1
        return text[idx:end]

    async def _drive_conv_step(self, conv_id: str, req_id: str, step_idx: int) -> None:
        ev = self._ert_ready_events.setdefault(conv_id, asyncio.Event())
        if not self._ert_streams_by_conv.get(conv_id):
            try:
                await asyncio.wait_for(ev.wait(), timeout=3.0)
            except asyncio.TimeoutError:
                return
        ert_list = self._ert_streams_by_conv.get(conv_id)
        pq_sid = self._pq_stream_by_conv.get(conv_id)
        if not ert_list or pq_sid is None:
            return
        c1 = f"w_{conv_id}_s{step_idx}_a"
        c2 = f"w_{conv_id}_s{step_idx}_b"
        try:
            self._conn.send_data(
                pq_sid,
                self._build_pq_announce(conv_id, req_id, [c1, c2]),
                end_stream=False,
            )
            self._flush_to_client()
            await asyncio.sleep(0.005)
            active_now = list(self._ert_streams_by_conv.get(conv_id) or [])
            if not active_now:
                return
            if step_idx == 2 and len(active_now) >= 2:
                # Deterministic dual-route coverage: c1 on old stream, c2 on new stream.
                old_sid = active_now[0]
                new_sid = active_now[-1]
                active_cnt = len(active_now)
                c1_sid = old_sid
                c1_role = "old"
                try:
                    self._conn.send_data(
                        c1_sid,
                        self._build_ert_tool_frame(c1, f"echo {c1}"),
                        end_stream=False,
                    )
                except Exception:
                    c1_sid = new_sid
                    c1_role = "new"
                    self._conn.send_data(
                        c1_sid,
                        self._build_ert_tool_frame(c1, f"echo {c1}"),
                        end_stream=False,
                    )
                self._conn.send_data(
                    new_sid,
                    self._build_ert_tool_frame(c2, f"echo {c2}"),
                    end_stream=False,
                )
                self._flush_to_client()
                self.tool_delivery_records.append(
                    {
                        "conv_id": conv_id,
                        "step_idx": step_idx,
                        "target_ert_sid": c1_sid,
                        "target_ert_role": c1_role,
                        "ert_gen": self._ert_stream_gen_by_sid.get(c1_sid, 0),
                        "active_ert_count": active_cnt,
                        "call_ids": [c1],
                    }
                )
                self.tool_delivery_records.append(
                    {
                        "conv_id": conv_id,
                        "step_idx": step_idx,
                        "target_ert_sid": new_sid,
                        "target_ert_role": "new",
                        "ert_gen": self._ert_stream_gen_by_sid.get(new_sid, 0),
                        "active_ert_count": active_cnt,
                        "call_ids": [c2],
                    }
                )
            else:
                target_ert_sid = active_now[0]
                target_role = "old" if len(active_now) >= 2 else "single"
                try:
                    self._conn.send_data(
                        target_ert_sid,
                        self._build_ert_tool_frame(c1, f"echo {c1}"),
                        end_stream=False,
                    )
                    self._conn.send_data(
                        target_ert_sid,
                        self._build_ert_tool_frame(c2, f"echo {c2}"),
                        end_stream=False,
                    )
                except Exception:
                    fallback_sid = active_now[-1]
                    if fallback_sid == target_ert_sid:
                        return
                    target_ert_sid = fallback_sid
                    target_role = "new"
                    self._conn.send_data(
                        target_ert_sid,
                        self._build_ert_tool_frame(c1, f"echo {c1}"),
                        end_stream=False,
                    )
                    self._conn.send_data(
                        target_ert_sid,
                        self._build_ert_tool_frame(c2, f"echo {c2}"),
                        end_stream=False,
                    )
                self._flush_to_client()
                self.tool_delivery_records.append(
                    {
                        "conv_id": conv_id,
                        "step_idx": step_idx,
                        "target_ert_sid": target_ert_sid,
                        "target_ert_role": target_role,
                        "ert_gen": self._ert_stream_gen_by_sid.get(target_ert_sid, 0),
                        "active_ert_count": len(active_now),
                        "call_ids": [c1, c2],
                    }
                )
        except Exception:
            return

    def feed_client_bytes(self, data: bytes) -> None:
        events = self._conn.receive_data(data)
        for ev in events:
            if isinstance(ev, h2.events.RequestReceived):
                hdrs = {
                    (k.decode("utf-8") if isinstance(k, bytes) else str(k)): (
                        v.decode("utf-8") if isinstance(v, bytes) else str(v)
                    )
                    for k, v in (ev.headers or [])
                }
                path = hdrs.get(":path", "")
                self._stream_paths[ev.stream_id] = path
                self._stream_bufs[ev.stream_id] = bytearray()
            elif isinstance(ev, h2.events.DataReceived):
                self._conn.acknowledge_received_data(
                    ev.flow_controlled_length, ev.stream_id
                )
                buf = self._stream_bufs.setdefault(ev.stream_id, bytearray())
                buf.extend(ev.data)
                path = self._stream_paths.get(ev.stream_id, "")
                if "ExecuteRemoteTools" in path:
                    self._handle_ert_data(ev.stream_id, buf)
            elif isinstance(ev, h2.events.StreamEnded):
                path = self._stream_paths.get(ev.stream_id, "")
                buf = self._stream_bufs.get(ev.stream_id, bytearray())
                if "GetUserStatus" in path:
                    self._send_headers_and_data(
                        ev.stream_id, self._build_user_status_frame(), end_stream=True
                    )
                elif "RegisterDevice" in path:
                    self._send_headers_and_data(
                        ev.stream_id,
                        self._build_register_device_frame(),
                        end_stream=True,
                    )
                elif "ReportClientPresence" in path:
                    self._send_headers_and_data(ev.stream_id, b"", end_stream=True)
                elif "GetUsageInfo" in path:
                    self._send_headers_and_data(ev.stream_id, b"", end_stream=True)
                elif "ProcessQuery" in path:
                    self._handle_pq_open(ev.stream_id, bytes(buf))
            elif isinstance(ev, h2.events.StreamReset):
                for conv_streams in self._ert_streams_by_conv.values():
                    if ev.stream_id in conv_streams:
                        conv_streams.remove(ev.stream_id)
        self._flush_to_client()

    def _handle_pq_open(self, stream_id: int, raw_body: bytes) -> None:
        conv_id = self._extract_conv_id_from_bytes(raw_body)
        if not conv_id:
            self._conv_counter += 1
            conv_id = f"c_dryrun_{self._conv_counter}"
        req_id = f"r_{conv_id}_1"
        self._pq_stream_by_conv[conv_id] = stream_id
        self._conv_step.setdefault(conv_id, 1)
        self.tool_responses_received.setdefault(conv_id, 0)
        # Send initial identity frame on ProcessQuery
        ids_msg = self._pb_bytes(1, conv_id.encode("utf-8")) + self._pb_bytes(
            2, req_id.encode("utf-8")
        )
        init_cgr = self._pb_bytes(2, ids_msg)
        init_frame = self._pack_grpc(
            [self._pb_bytes(1003, self._pb_bytes(1, init_cgr))]
        )
        self._send_headers_and_data(stream_id, init_frame, end_stream=False)
        t = self._loop.create_task(self._drive_conv_step(conv_id, req_id, 1))
        self._pending_tasks.add(t)
        t.add_done_callback(self._pending_tasks.discard)

    def _handle_ert_data(self, stream_id: int, buf: bytearray) -> None:
        frames = self._unpack_grpc(buf)
        if not frames:
            return
        for fr in frames:
            if stream_id not in self._ert_acked_streams:
                conv_id = self._extract_conv_id_from_bytes(fr)
                if conv_id:
                    self._ert_acked_streams.add(stream_id)
                    conv_ert_list = self._ert_streams_by_conv.setdefault(conv_id, [])
                    conv_ert_list.append(stream_id)
                    next_gen = self._ert_gen_counter_by_conv.get(conv_id, 0) + 1
                    self._ert_gen_counter_by_conv[conv_id] = next_gen
                    self._ert_stream_gen_by_sid[stream_id] = next_gen
                    self._ert_ready_events.setdefault(conv_id, asyncio.Event()).set()
                    self.ert_streams_opened += 1
                    self._send_headers_and_data(
                        stream_id, self._build_ert_connect_ack(), end_stream=False
                    )
                    if len(conv_ert_list) >= 2:
                        self._dual_ert_events.setdefault(conv_id, asyncio.Event()).set()
                    continue
            # Outbound FunctionResponse arrived on an active ERT stream
            owner_conv = ""
            for cid, sids in self._ert_streams_by_conv.items():
                if stream_id in sids:
                    owner_conv = cid
                    break
            if not owner_conv:
                continue
            self.tool_responses_received[owner_conv] = (
                self.tool_responses_received.get(owner_conv, 0) + 1
            )
            cnt = self.tool_responses_received[owner_conv]
            step = self._conv_step.get(owner_conv, 1)
            pq_sid = self._pq_stream_by_conv.get(owner_conv)
            if pq_sid is None:
                continue
            if step == 1 and cnt == 2:
                self._conv_step[owner_conv] = 2

                # Gate Step 2 on deterministic dual-stream presence (len(ert_list) >= 2).
                async def _gated_step2(cid_s: str = owner_conv) -> None:
                    dual_ev = self._dual_ert_events.setdefault(cid_s, asyncio.Event())
                    if len(self._ert_streams_by_conv.get(cid_s) or []) < 2:
                        try:
                            await asyncio.wait_for(dual_ev.wait(), timeout=2.0)
                        except asyncio.TimeoutError:
                            pass
                    await self._drive_conv_step(cid_s, f"r_{cid_s}_1", 2)

                t2 = self._loop.create_task(_gated_step2())
                self._pending_tasks.add(t2)
                t2.add_done_callback(self._pending_tasks.discard)
            elif step == 2 and cnt >= 4:
                self._conv_step[owner_conv] = 3
                try:
                    self._conn.send_data(
                        pq_sid,
                        self._build_pq_final(
                            owner_conv, f"r_{owner_conv}_1", f"Completed {owner_conv}"
                        ),
                        end_stream=False,
                    )
                    self._conn.send_headers(
                        pq_sid, [("grpc-status", "0")], end_stream=True
                    )
                    self._flush_to_client()
                except Exception:
                    pass

    async def aclose(self) -> None:
        tasks = list(self._pending_tasks)
        for t in tasks:
            if not t.done():
                t.cancel()
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)


class _AsyncByteStreamProto:
    """Minimal structural type for an async byte stream returned by `chat_stream`."""

    def __aiter__(self) -> _AsyncByteStreamProto:
        return self

    async def __anext__(self) -> bytes:
        raise StopAsyncIteration

    async def aclose(self) -> None:
        return None


async def _run_single_session(
    client: object,
    spec: object,
    prompt: str,
    credential_id: str,
    base_payload_fn: Callable[..., dict[str, object]],
) -> dict[str, object]:
    tools = [
        {
            "type": "function",
            "function": {
                "name": "bash",
                "description": "Execute shell command",
                "parameters": {"type": "object", "properties": {}},
            },
        }
    ]
    messages: list[dict[str, object]] = [{"role": "user", "content": prompt}]
    tool_calls_seen: list[str] = []
    final_text = ""

    for _round_idx in range(6):
        base_p = base_payload_fn(
            spec,
            {"model": "gemini:app/gemini-4-neon", "stream": True, "tools": tools},
            messages,
            credential_id=credential_id,
        )
        chat_stream_fn = cast(
            Callable[
                ..., asyncio.Future[tuple[_AsyncByteStreamProto | None, object | None]]
            ],
            _dyn_getattr(client, "chat_stream"),
        )
        gen, err = await chat_stream_fn(spec, base_p, messages)
        if err is not None or gen is None:
            raise AssertionError(f"chat_stream failed: {getattr(err, 'body', err)}")
        round_tcs: list[dict[str, object]] = []
        round_text_parts: list[str] = []
        try:
            async for raw_sse in gen:
                line = raw_sse.decode("utf-8", errors="replace").strip()
                if not line.startswith("data:") or line == "data: [DONE]":
                    continue
                obj = json.loads(line[5:].strip())
                choices = obj.get("choices")
                if not isinstance(choices, list) or not choices:
                    continue
                delta = choices[0].get("delta")
                if not isinstance(delta, dict):
                    continue
                if delta.get("content"):
                    round_text_parts.append(str(delta["content"]))
                if delta.get("tool_calls"):
                    for tc in delta["tool_calls"]:
                        if isinstance(tc, dict):
                            round_tcs.append(tc)
        finally:
            await gen.aclose()

        if round_tcs:
            messages.append(
                {"role": "assistant", "content": "", "tool_calls": round_tcs}
            )
            for tc in round_tcs:
                tc_id = str(tc.get("id") or "")
                tool_calls_seen.append(tc_id)
                messages.append(
                    {
                        "role": "tool",
                        "tool_call_id": tc_id,
                        "name": "bash",
                        "content": f"ok:{tc_id}",
                    }
                )
        else:
            final_text = "".join(round_text_parts)
            break

    return {
        "prompt": prompt,
        "tool_calls_count": len(tool_calls_seen),
        "final_text": final_text,
    }


def _summarize_and_verify_events(
    events: list[dict[str, object]],
    tap: _ErtRolloverWireTap,
    *,
    ert_streams_opened: int,
    scenario: str,
    expected_tool_calls: int,
    strict_dry_run: bool,
    tool_delivery_records: list[dict[str, object]] | None = None,
) -> dict[str, object]:
    remote_tool_timeout_count = 0
    rollover_completed_count = 0
    forbidden_abort_reasons: list[str] = []
    phases_all: set[str] = set()
    phases_by_wire_call: dict[str, set[str]] = {}

    for ev in events:
        ev_name = str(ev.get("event") or "")
        data_obj = ev.get("data")
        serialized_low = (
            ev_name + " " + json.dumps(data_obj, ensure_ascii=False)
            if isinstance(data_obj, dict)
            else ev_name
        ).lower()
        if "remote_tool_timeout" in serialized_low:
            remote_tool_timeout_count += 1
        if ev_name == "ert_rollover_completed":
            rollover_completed_count += 1
        if ev_name == "ert_rollover_aborted" and isinstance(data_obj, dict):
            ab_reason = str(data_obj.get("reason") or "")
            if ab_reason in (
                "has_unmatched_pq_tools",
                "busy_with_tools",
                "pending_ert_outbound",
            ):
                forbidden_abort_reasons.append(ab_reason)
        if ev_name == "tool_call_event" and isinstance(data_obj, dict):
            phase = str(data_obj.get("phase") or "")
            if phase:
                phases_all.add(phase)
            wcid = str(data_obj.get("wire_call_id") or "")
            if wcid and phase:
                phases_by_wire_call.setdefault(wcid, set()).add(phase)
            wcids = data_obj.get("wire_call_ids")
            if isinstance(wcids, list) and phase:
                for item_wcid in wcids:
                    s_wcid = str(item_wcid or "")
                    if s_wcid:
                        phases_by_wire_call.setdefault(s_wcid, set()).add(phase)

    required_phases = (
        "pq_announced",
        "ert_delivered",
        "delivered_to_dsh",
        "ert_outbound_done",
    )
    complete_wire_calls = [
        wcid
        for wcid, phs in phases_by_wire_call.items()
        if all(req in phs for req in required_phases)
    ]
    incomplete_wire_calls = {
        wcid: sorted(phs)
        for wcid, phs in phases_by_wire_call.items()
        if not all(req in phs for req in required_phases)
    }
    max_gap_ms = max(tap.gap_ms_samples) if tap.gap_ms_samples else 0.0

    if strict_dry_run:
        expected_min_rollovers = {"single": 1, "concurrent": 2, "all": 3}[scenario]
        expected_min_streams = {"single": 2, "concurrent": 4, "all": 6}[scenario]
        assert events, "expected debug jsonl events"
        assert remote_tool_timeout_count == 0, (
            f"unexpected remote_tool_timeout_count={remote_tool_timeout_count}"
        )
        assert not forbidden_abort_reasons, (
            f"unexpected Post-Open busy/unmatched/outbound abort: {forbidden_abort_reasons}"
        )
        assert len(tap.gap_ms_samples) >= expected_min_rollovers, (
            f"expected >= {expected_min_rollovers} gap_ms_samples, got {tap.gap_ms_samples}"
        )
        assert max_gap_ms == 0.0, f"expected 0.0ms rollover gap, got {max_gap_ms}"
        assert ert_streams_opened >= expected_min_streams, (
            f"expected >= {expected_min_streams} ert_streams_opened, got {ert_streams_opened}"
        )
        assert rollover_completed_count >= expected_min_rollovers, (
            f"expected >= {expected_min_rollovers} ert_rollover_completed, got {rollover_completed_count}"
        )
        for req_phase in required_phases:
            assert req_phase in phases_all, f"missing {req_phase} in {phases_all}"
        assert not incomplete_wire_calls, (
            f"incomplete 4-state ledger for wire_call_ids: {incomplete_wire_calls}"
        )
        assert len(complete_wire_calls) == expected_tool_calls, (
            f"expected {expected_tool_calls} complete wire calls, got {len(complete_wire_calls)}"
        )
        if tool_delivery_records is not None:
            new_dual_hits = [
                rec
                for rec in tool_delivery_records
                if int(cast(int, rec.get("active_ert_count") or 0)) >= 2
                and str(rec.get("target_ert_role") or "") == "new"
            ]
            assert new_dual_hits, (
                f"expected >= 1 dual-stream delivery to new ERT stream, got {tool_delivery_records}"
            )

    return {
        "ert_streams_opened": ert_streams_opened,
        "ert_rollover_completed_count": rollover_completed_count,
        "forbidden_abort_reasons": forbidden_abort_reasons,
        "gap_ms_samples": list(tap.gap_ms_samples),
        "max_gap_ms": max_gap_ms,
        "phases": sorted(phases_all),
        "complete_wire_call_count": len(complete_wire_calls),
        "incomplete_wire_calls": incomplete_wire_calls,
        "remote_tool_timeout_count": remote_tool_timeout_count,
    }


async def _run_dry_run(
    *,
    ert_rollover_s: float,
    pq_rollover_s: float,
    scenario: str,
) -> dict[str, object]:
    tmp_dir = Path(tempfile.mkdtemp(prefix="ve_ert_rollover_harness_"))
    dbg_dir = tmp_dir / "debug"
    dbg_dir.mkdir(parents=True, exist_ok=True)
    orig_env = {
        k: os.environ.get(k)
        for k in (
            "VE_GEMINI_STATE_DB",
            "VE_ROBIN_SESSION_CACHE_FILE",
            "VE_GEMINI_LOG_DEBUG",
            "_VE_TESTING_DISABLE_DEBUG_SYMLINK",
        )
    }
    os.environ["VE_GEMINI_STATE_DB"] = str(tmp_dir / "state.db")
    os.environ["VE_ROBIN_SESSION_CACHE_FILE"] = str(tmp_dir / "session_cache.json")
    os.environ["VE_GEMINI_LOG_DEBUG"] = "1"
    os.environ["_VE_TESTING_DISABLE_DEBUG_SYMLINK"] = "1"

    # Delayed imports after environment isolation (strictly no ve.gemini.robin.test.*)
    import ve.core.config as cfg_mod
    import ve.gemini.common.flight_recorder as fr_mod
    import ve.gemini.common.models as models_mod
    import ve.gemini.common.protobuf as pb_mod
    import ve.gemini.common.store as store_mod
    import ve.gemini.robin.actor as actor_mod
    import ve.gemini.robin.auth as auth_mod
    import ve.gemini.robin.client as client_mod
    import ve.gemini.robin.h2_mux as h2_mux_mod
    import ve.gemini.robin.state as state_mod

    orig_dbg_path = fr_mod._GEMINI_DEBUG_DIR_PATH
    fr_mod._GEMINI_DEBUG_DIR_PATH = dbg_dir
    tmp_store = store_mod._GeminiDshStore(db_path=tmp_dir / "state.db")
    prev_store = store_mod.set_dsh_store(tmp_store)

    # Patch desktop identity and bundle signature so zero host files / Applications are touched
    orig_sig_fn = models_mod._robin_app_bundle_plist_signature
    orig_ident = models_mod._ROBIN_DESKTOP_IDENTITY
    orig_ident_sig = models_mod._ROBIN_DESKTOP_IDENTITY_SIG
    orig_modes_by_acc = dict(models_mod._ROBIN_BARD_MODES_BY_ACCOUNT)
    orig_mode_by_acc = dict(models_mod._ROBIN_BARD_MODE_BY_ACCOUNT)
    orig_upload_limits = dict(models_mod._ROBIN_UPLOAD_LIMITS_BY_ACCOUNT)
    orig_sess_cache = dict(models_mod._ROBIN_SESSION_STATE_CACHE)
    orig_reg_devices = dict(auth_mod._ROBIN_REGISTERED_DEVICES)
    orig_get_mux = auth_mod._robin_get_http2_mux
    orig_rollover_s = cfg_mod.GEMINI_ERT_ROLLOVER_SECONDS
    orig_pq_rollover_s = cfg_mod.GEMINI_PQ_ROLLOVER_SECONDS
    orig_poll_s = cfg_mod._ERT_POLL_TIMEOUT_SECONDS
    orig_fast_rel = cfg_mod._ROBIN_MUX_FAST_RELEASE_TIMEOUT_SECONDS
    orig_aiohttp_req = aiohttp.ClientSession._request

    def _const_plist_sig() -> tuple[tuple[str, int, int, int], ...]:
        return ()

    async def _fail_closed_aiohttp(
        _self: aiohttp.ClientSession, method: str, url: object, **_kwargs: object
    ) -> object:
        raise AssertionError(
            f"dry-run must make zero external aiohttp requests: {method} {url}"
        )

    models_mod._robin_app_bundle_plist_signature = _const_plist_sig
    models_mod._ROBIN_DESKTOP_IDENTITY_SIG = ()
    models_mod._ROBIN_DESKTOP_IDENTITY = models_mod._RobinDesktopIdentity(
        app_version="1.0.0",
        app_build_variant="prod",
        macos_version="15.0.0",
        time_zone="UTC",
        bard_mode_id="mode_dryrun_neon",
        app_bundle="/synthetic/Gemini.app",
    )
    cred_id = "cred_dryrun_01"
    acc_key = auth_mod._robin_account_key("tok_dryrun_01")
    models_mod._ROBIN_BARD_MODES_BY_ACCOUNT[acc_key] = {
        models_mod.GEMINI_ROBIN_MODE_CATEGORY_PRO: "mode_dryrun_neon",
        models_mod.GEMINI_ROBIN_MODE_CATEGORY_COMPLEX_TASK: "mode_dryrun_neon",
    }
    models_mod._ROBIN_BARD_MODE_BY_ACCOUNT[acc_key] = "mode_dryrun_neon"
    cfg_mod.GEMINI_ERT_ROLLOVER_SECONDS = ert_rollover_s
    cfg_mod.GEMINI_PQ_ROLLOVER_SECONDS = pq_rollover_s
    cfg_mod._ERT_POLL_TIMEOUT_SECONDS = 0.04
    cfg_mod._ROBIN_MUX_FAST_RELEASE_TIMEOUT_SECONDS = 0.02
    _dyn_setattr(aiohttp.ClientSession, "_request", _fail_closed_aiohttp)

    loop = asyncio.get_running_loop()
    reader = asyncio.StreamReader(loop=loop)
    protocol = asyncio.StreamReaderProtocol(reader, loop=loop)
    h2_server = _InMemoryRobinH2Server(
        loop,
        reader,
        pb_bytes=pb_mod._pb_bytes_field,
        pb_varint=pb_mod._pb_varint_field,
        pb_struct=pb_mod._pb_encode_struct,
        pack_grpc=pb_mod._robin_pack_grpc_frames,
        unpack_grpc=pb_mod._robin_unpack_grpc_frames,
        mode_id="mode_dryrun_neon",
    )
    transport = _InMemoryH2Transport(
        loop, protocol, reader, h2_server.feed_client_bytes
    )
    writer = asyncio.StreamWriter(transport, protocol, reader, loop)
    client_h2_conn = h2.connection.H2Connection(
        config=h2.config.H2Configuration(client_side=True)
    )
    client_h2_conn.initiate_connection()
    init_bytes = client_h2_conn.data_to_send()
    if init_bytes:
        writer.write(init_bytes)
    mux_pool_key = ("robin.example.invalid", "Bearer tok_dryrun_01")
    mux = h2_mux_mod._RobinHTTP2Mux(
        "robin.example.invalid",
        reader,
        writer,
        client_h2_conn,
        pool_key=mux_pool_key,
    )
    h2_mux_mod._ROBIN_HTTP2_MUXES[mux_pool_key] = mux

    async def _get_inmemory_mux(
        _host: str,
        _headers: dict[str, str],
        **_kwargs: object,
    ) -> h2_mux_mod._RobinHTTP2Mux:
        return mux

    auth_mod._robin_get_http2_mux = _get_inmemory_mux
    tap = _ErtRolloverWireTap(h2_mux_mod._RobinHTTP2Mux)
    tap.install()

    cred = models_mod.GeminiOAuthCredential(
        credential_id=cred_id,
        access_token="tok_dryrun_01",
        refresh_token="ref_dryrun_01",
        expiry=time.time() + 3600.0,
        auth_method="gemini_app",
        client_id="cid_dryrun",
        client_secret="csec_dryrun",
        source_path="synthetic",
    )
    client = client_mod.GeminiHTTPClient([cred], backend="robin")

    async def _stub_ensure_access_token(
        _sess: object, _cred: object, *, force_refresh: bool = False
    ) -> str:
        _ = force_refresh
        return "tok_dryrun_01"

    _dyn_setattr(client, "ensure_access_token", _stub_ensure_access_token)
    spec = models_mod.GeminiModelSpec.from_public_id("gemini:app/gemini-4-neon")

    try:
        res_single: dict[str, object] | None = None
        res_concurrent: list[dict[str, object]] = []
        expected_tool_calls = 0

        if scenario in ("single", "all"):
            res_single = await _run_single_session(
                client,
                spec,
                "Dry-run single session collision",
                cred_id,
                actor_mod._gemini_base_payload,
            )
            assert res_single["tool_calls_count"] == 4, res_single
            assert "Completed" in str(res_single["final_text"]), res_single
            expected_tool_calls += 4

        if scenario in ("concurrent", "all"):
            res_c1, res_c2 = await asyncio.gather(
                _run_single_session(
                    client,
                    spec,
                    "Dry-run concurrent session A",
                    cred_id,
                    actor_mod._gemini_base_payload,
                ),
                _run_single_session(
                    client,
                    spec,
                    "Dry-run concurrent session B",
                    cred_id,
                    actor_mod._gemini_base_payload,
                ),
            )
            assert res_c1["tool_calls_count"] == 4, res_c1
            assert res_c2["tool_calls_count"] == 4, res_c2
            res_concurrent = [res_c1, res_c2]
            expected_tool_calls += 8

        events = _read_jsonl_events(dbg_dir)
        summary = _summarize_and_verify_events(
            events,
            tap,
            ert_streams_opened=h2_server.ert_streams_opened,
            scenario=scenario,
            expected_tool_calls=expected_tool_calls,
            strict_dry_run=True,
            tool_delivery_records=h2_server.tool_delivery_records,
        )

        # Server-side close-first verification sub-scenario (validates _tapped_dispatch StreamEnded -> gap_ms > 0.0)
        pre_gap_len = len(tap.gap_ms_samples)
        srv_close_conv = "c_dryrun_srvclose"
        srv_close_body = pb_mod._robin_pack_grpc_frames(
            [pb_mod._pb_bytes_field(1, srv_close_conv.encode("utf-8"))]
        )
        srv_close_hdrs = {
            "authorization": "Bearer tok_dryrun_01",
            "content-type": "application/grpc",
        }
        r_srv1 = await mux.open_stream(
            "/google.internal.robin.v1.RobinService/ExecuteRemoteTools",
            srv_close_hdrs,
            srv_close_body,
            end_stream=False,
            timeout_s=2.0,
        )
        srv1_sid = int(getattr(getattr(r_srv1, "_state", None), "stream_id", 0) or 0)
        assert srv1_sid > 0
        h2_server.server_close_ert_stream(srv1_sid, reset=False)
        await asyncio.sleep(0.025)
        r_srv2 = await mux.open_stream(
            "/google.internal.robin.v1.RobinService/ExecuteRemoteTools",
            srv_close_hdrs,
            srv_close_body,
            end_stream=False,
            timeout_s=2.0,
        )
        srv_close_gaps = tap.gap_ms_samples[pre_gap_len:]
        assert srv_close_gaps and srv_close_gaps[-1] > 0.0, (
            f"expected server-close-first gap_ms > 0.0, got {srv_close_gaps}"
        )
        server_close_first_gap_ms = round(srv_close_gaps[-1], 3)
        await mux.release_stream(srv1_sid, reset=False)
        srv2_sid = int(getattr(getattr(r_srv2, "_state", None), "stream_id", 0) or 0)
        if srv2_sid > 0:
            await mux.release_stream(srv2_sid, reset=True)

        return {
            "mode": "dry-run",
            "scenario": scenario,
            "ert_rollover_s": ert_rollover_s,
            "pq_rollover_s": pq_rollover_s,
            "single": res_single,
            "concurrent": res_concurrent,
            "tool_delivery_records": h2_server.tool_delivery_records,
            "server_close_first_gap_ms": server_close_first_gap_ms,
            **summary,
        }
    finally:
        try:
            await h2_server.aclose()
            seen_actor_ids: set[int] = set()
            for parked_actor in list(state_mod._ROBIN_PARKED_STREAMS.values()):
                aid = id(parked_actor)
                if aid in seen_actor_ids:
                    continue
                seen_actor_ids.add(aid)
                aclose_ert = getattr(parked_actor, "aclose_ert_resources", None)
                if callable(aclose_ert):
                    await cast(Callable[[], asyncio.Future[object]], aclose_ert)()
            state_mod._ROBIN_PARKED_STREAMS.clear()
            close_client_fn = getattr(client, "close", None)
            if callable(close_client_fn):
                close_res = close_client_fn()
                if asyncio.iscoroutine(close_res):
                    await close_res
            await state_mod._ROBIN_USAGE_GUARD.aclose()
            for task_set in (
                actor_mod._RobinRunActor._LIVE_ERT_CLEANUP_TASKS,
                state_mod._ROBIN_BG_TASKS,
            ):
                pending = [t for t in list(task_set) if not t.done()]
                if pending:
                    await asyncio.gather(*pending, return_exceptions=True)
            mux.close_nowait()
            reader_task = getattr(mux, "_reader_task", None)
            if isinstance(reader_task, asyncio.Task):
                await asyncio.gather(reader_task, return_exceptions=True)
            await writer.wait_closed()
            rel_pending = [
                t
                for t in list(h2_mux_mod._RobinHTTP2Mux._LIVE_RELEASE_TASKS)
                if not t.done()
            ]
            if rel_pending:
                await asyncio.gather(*rel_pending, return_exceptions=True)
            http_sess = getattr(client, "_session", None)
            if http_sess is not None and not http_sess.closed:
                await http_sess.close()
        finally:
            store_mod.set_dsh_store(prev_store)
            with tmp_store._lock:
                if tmp_store._conn is not None:
                    tmp_store._conn.close()
                    tmp_store._conn = None
            models_mod._ROBIN_DESKTOP_IDENTITY = orig_ident
            models_mod._ROBIN_DESKTOP_IDENTITY_SIG = orig_ident_sig
            models_mod._robin_app_bundle_plist_signature = orig_sig_fn
            models_mod._ROBIN_BARD_MODES_BY_ACCOUNT.clear()
            models_mod._ROBIN_BARD_MODES_BY_ACCOUNT.update(orig_modes_by_acc)
            models_mod._ROBIN_BARD_MODE_BY_ACCOUNT.clear()
            models_mod._ROBIN_BARD_MODE_BY_ACCOUNT.update(orig_mode_by_acc)
            models_mod._ROBIN_UPLOAD_LIMITS_BY_ACCOUNT.clear()
            models_mod._ROBIN_UPLOAD_LIMITS_BY_ACCOUNT.update(orig_upload_limits)
            models_mod._ROBIN_SESSION_STATE_CACHE.clear()
            models_mod._ROBIN_SESSION_STATE_CACHE.update(orig_sess_cache)
            auth_mod._ROBIN_REGISTERED_DEVICES.clear()
            auth_mod._ROBIN_REGISTERED_DEVICES.update(orig_reg_devices)
            fr_mod._GEMINI_DEBUG_DIR_PATH = orig_dbg_path
            h2_mux_mod._ROBIN_HTTP2_MUXES.clear()
            models_mod._ROBIN_ACTIVE_RUNS.clear()
            tap.restore()
            auth_mod._robin_get_http2_mux = orig_get_mux
            cfg_mod.GEMINI_ERT_ROLLOVER_SECONDS = orig_rollover_s
            cfg_mod.GEMINI_PQ_ROLLOVER_SECONDS = orig_pq_rollover_s
            cfg_mod._ERT_POLL_TIMEOUT_SECONDS = orig_poll_s
            cfg_mod._ROBIN_MUX_FAST_RELEASE_TIMEOUT_SECONDS = orig_fast_rel
            _dyn_setattr(aiohttp.ClientSession, "_request", orig_aiohttp_req)
            for k, v in orig_env.items():
                if v is None:
                    os.environ.pop(k, None)
                else:
                    os.environ[k] = v
            shutil.rmtree(tmp_dir, ignore_errors=True)
        assert not h2_mux_mod._ROBIN_HTTP2_READER_TASKS
        assert not h2_mux_mod._RobinHTTP2Mux._LIVE_MUXES


async def _run_live(
    *,
    ert_rollover_s: float,
    pq_rollover_s: float,
    scenario: str,
) -> tuple[dict[str, object], int]:
    tmp_dir = Path(tempfile.mkdtemp(prefix="ve_ert_rollover_live_"))
    dbg_dir = tmp_dir / "debug"
    dbg_dir.mkdir(parents=True, exist_ok=True)
    orig_env = {
        k: os.environ.get(k)
        for k in (
            "VE_GEMINI_STATE_DB",
            "VE_ROBIN_SESSION_CACHE_FILE",
            "VE_GEMINI_LOG_DEBUG",
            "_VE_TESTING_DISABLE_DEBUG_SYMLINK",
        )
    }
    os.environ["VE_GEMINI_STATE_DB"] = str(tmp_dir / "state.db")
    os.environ["VE_ROBIN_SESSION_CACHE_FILE"] = str(tmp_dir / "session_cache.json")
    os.environ["VE_GEMINI_LOG_DEBUG"] = "1"
    os.environ["_VE_TESTING_DISABLE_DEBUG_SYMLINK"] = "1"

    import ve.core.config as cfg_mod
    import ve.gemini.common.flight_recorder as fr_mod
    import ve.gemini.common.models as models_mod
    import ve.gemini.common.store as store_mod
    import ve.gemini.robin.actor as actor_mod
    import ve.gemini.robin.auth as auth_mod
    import ve.gemini.robin.client as client_mod
    import ve.gemini.robin.h2_mux as h2_mux_mod
    import ve.gemini.robin.state as state_mod

    orig_dbg_path = fr_mod._GEMINI_DEBUG_DIR_PATH
    fr_mod._GEMINI_DEBUG_DIR_PATH = dbg_dir
    tmp_store = store_mod._GeminiDshStore(db_path=tmp_dir / "state.db")
    prev_store = store_mod.set_dsh_store(tmp_store)
    orig_rollover_s = cfg_mod.GEMINI_ERT_ROLLOVER_SECONDS
    orig_pq_rollover_s = cfg_mod.GEMINI_PQ_ROLLOVER_SECONDS
    cfg_mod.GEMINI_ERT_ROLLOVER_SECONDS = ert_rollover_s
    cfg_mod.GEMINI_PQ_ROLLOVER_SECONDS = pq_rollover_s
    tap = _ErtRolloverWireTap(h2_mux_mod._RobinHTTP2Mux)
    tap.install()
    client: object | None = None

    try:
        creds = auth_mod._gemini_read_gemini_app_credentials()
        if not creds:
            return (
                {
                    "mode": "live",
                    "status": "error",
                    "error": "no_robin_credentials_available",
                    "ert_rollover_s": ert_rollover_s,
                    "pq_rollover_s": pq_rollover_s,
                    "scenario": scenario,
                },
                2,
            )
        cred_id = creds[0].credential_id
        client = client_mod.GeminiHTTPClient(creds, backend="robin")
        spec = models_mod.GeminiModelSpec.from_public_id("gemini:app/gemini-4-neon")
        res_single: dict[str, object] | None = None
        res_concurrent: list[dict[str, object]] = []
        if scenario in ("single", "all"):
            res_single = await _run_single_session(
                client,
                spec,
                "Run `bash` twice sequentially to echo step1 and step2, then reply DONE.",
                cred_id,
                actor_mod._gemini_base_payload,
            )
        if scenario in ("concurrent", "all"):
            res_c1, res_c2 = await asyncio.gather(
                _run_single_session(
                    client,
                    spec,
                    "Run `bash` to echo live_session_A, then reply DONE_A.",
                    cred_id,
                    actor_mod._gemini_base_payload,
                ),
                _run_single_session(
                    client,
                    spec,
                    "Run `bash` to echo live_session_B, then reply DONE_B.",
                    cred_id,
                    actor_mod._gemini_base_payload,
                ),
            )
            res_concurrent = [res_c1, res_c2]

        events = _read_jsonl_events(dbg_dir)
        summary = _summarize_and_verify_events(
            events,
            tap,
            ert_streams_opened=tap.opened_count,
            scenario=scenario,
            expected_tool_calls=0,
            strict_dry_run=False,
        )
        no_errors = int(
            cast(int, summary["remote_tool_timeout_count"])
        ) == 0 and not bool(summary["incomplete_wire_calls"])
        has_observed_collision = (
            int(cast(int, summary["complete_wire_call_count"])) > 0
            and int(cast(int, summary["ert_rollover_completed_count"])) >= 1
        )
        ok = no_errors and has_observed_collision
        status_str = "ok" if ok else ("inconclusive" if no_errors else "failed")
        return (
            {
                "mode": "live",
                "status": status_str,
                "scenario": scenario,
                "ert_rollover_s": ert_rollover_s,
                "pq_rollover_s": pq_rollover_s,
                "single": res_single,
                "concurrent": res_concurrent,
                **summary,
            },
            0 if ok else 1,
        )
    finally:
        try:
            seen_live_actor_ids: set[int] = set()
            for parked_actor in list(state_mod._ROBIN_PARKED_STREAMS.values()):
                aid = id(parked_actor)
                if aid in seen_live_actor_ids:
                    continue
                seen_live_actor_ids.add(aid)
                aclose_ert = getattr(parked_actor, "aclose_ert_resources", None)
                if callable(aclose_ert):
                    await cast(Callable[[], asyncio.Future[object]], aclose_ert)()
            state_mod._ROBIN_PARKED_STREAMS.clear()
            if client is not None:
                close_client_fn = getattr(client, "close", None)
                if callable(close_client_fn):
                    close_res = close_client_fn()
                    if asyncio.iscoroutine(close_res):
                        await close_res
                http_sess = getattr(client, "_session", None)
                if http_sess is not None and not http_sess.closed:
                    await http_sess.close()
            await state_mod._ROBIN_USAGE_GUARD.aclose()
            for task_set in (
                actor_mod._RobinRunActor._LIVE_ERT_CLEANUP_TASKS,
                state_mod._ROBIN_BG_TASKS,
            ):
                pending = [t for t in list(task_set) if not t.done()]
                if pending:
                    await asyncio.gather(*pending, return_exceptions=True)
            for live_mux in list(h2_mux_mod._ROBIN_HTTP2_MUXES.values()):
                live_mux.close_nowait()
                rt = getattr(live_mux, "_reader_task", None)
                if isinstance(rt, asyncio.Task):
                    await asyncio.gather(rt, return_exceptions=True)
            rel_pending = [
                t
                for t in list(h2_mux_mod._RobinHTTP2Mux._LIVE_RELEASE_TASKS)
                if not t.done()
            ]
            if rel_pending:
                await asyncio.gather(*rel_pending, return_exceptions=True)
        finally:
            store_mod.set_dsh_store(prev_store)
            with tmp_store._lock:
                if tmp_store._conn is not None:
                    tmp_store._conn.close()
                    tmp_store._conn = None
            fr_mod._GEMINI_DEBUG_DIR_PATH = orig_dbg_path
            h2_mux_mod._ROBIN_HTTP2_MUXES.clear()
            models_mod._ROBIN_ACTIVE_RUNS.clear()
            tap.restore()
            cfg_mod.GEMINI_ERT_ROLLOVER_SECONDS = orig_rollover_s
            cfg_mod.GEMINI_PQ_ROLLOVER_SECONDS = orig_pq_rollover_s
            for k, v in orig_env.items():
                if v is None:
                    os.environ.pop(k, None)
                else:
                    os.environ[k] = v
            shutil.rmtree(tmp_dir, ignore_errors=True)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Compressed-cycle Robin ERT rollover collision harness."
    )
    mode_grp = parser.add_mutually_exclusive_group()
    mode_grp.add_argument(
        "--dry-run",
        action="store_true",
        default=True,
        help="Run offline deterministic collision check with in-memory H2 server (default).",
    )
    mode_grp.add_argument(
        "--live",
        action="store_true",
        default=False,
        help="Run against live Robin backend (explicit opt-in only).",
    )
    parser.add_argument("--ert-rollover-s", type=float, default=None)
    parser.add_argument("--pq-rollover-s", type=float, default=60.0)
    parser.add_argument(
        "--scenario",
        choices=("single", "concurrent", "all"),
        default="all",
    )
    parser.add_argument("--output-json", type=str, default="")
    args = parser.parse_args(argv)
    eff_ert_rollover_s = (
        float(args.ert_rollover_s)
        if args.ert_rollover_s is not None
        else (15.0 if args.live else 0.06)
    )

    if args.live:
        report, rc = asyncio.run(
            _run_live(
                ert_rollover_s=eff_ert_rollover_s,
                pq_rollover_s=float(args.pq_rollover_s),
                scenario=str(args.scenario),
            )
        )
        out_text = json.dumps(report, ensure_ascii=False, indent=2)
        if args.output_json:
            Path(args.output_json).write_text(out_text, encoding="utf-8")
        print(out_text)
        return rc

    report = asyncio.run(
        _run_dry_run(
            ert_rollover_s=eff_ert_rollover_s,
            pq_rollover_s=float(args.pq_rollover_s),
            scenario=str(args.scenario),
        )
    )
    out_text = json.dumps(report, ensure_ascii=False, indent=2)
    if args.output_json:
        Path(args.output_json).write_text(out_text, encoding="utf-8")
    print(out_text)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

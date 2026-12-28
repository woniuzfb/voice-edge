#!/usr/bin/env python3
"""Isolated live and offline dry-run harness for Robin `f46.f4` concurrent Steer
and `read_image` ERT channel regression.

Features:
- Strict environment isolation before any `ve.*` module is loaded via `importlib`
  (zero import-order suppressions, zero relay WSS kick, zero debug symlink
  pollution, temporary SQLite state DB and session cache).
- Anti-spoof pure-Python PNG generator drawing dynamic random 6-character
  alphanumeric tokens at runtime.
- Offline `--dry-run` self-check mode (zero network requests, zero file leaks).
- Four full live verification scenarios (for authorized runtime verification):
  1. In-flight tool hop concurrent `f46.f4` Steer with 2 random-token PNGs.
  2. No-pending-ERT concurrent `f46.f4` Steer with 2 random-token PNGs.
  3. Post-steer normal continuation follow-up using the new `r_*`/`rc_*` chain.
  4. `read_image` regression (`4a` matrix ERT subprocess, `4b` in-process
     `_relay_mcp_post("tools/list")` exclusion check, `4c` opt-in live relay
     routing probe defaulting to `PENDING` without touching resident services).

Usage:
    .venv/bin/python -B -P test/gemini_steer_f46_live_harness.py --dry-run
    .venv/bin/python -B -P test/gemini_steer_f46_live_harness.py --scenario all
    .venv/bin/python -B -P test/gemini_steer_f46_live_harness.py --scenario 4 --output-json /tmp/steer_report.json
"""

from __future__ import annotations

import argparse
import asyncio
import base64
from collections.abc import (
    AsyncIterator,
    Awaitable,
    Callable,
    Iterator,
    Mapping,
    Sequence,
)
from dataclasses import asdict, dataclass, field, is_dataclass, replace
import gzip
import importlib
import inspect
import json
import os
from pathlib import Path
import secrets
import shutil
import struct
import sys
import tempfile
import time
import traceback
from types import ModuleType
from typing import Protocol, cast
import uuid
import zlib

REPO_ROOT = Path(__file__).resolve().parents[1]
MATRIX_HARNESS_PATH = REPO_ROOT / "test" / "gemini_read_image_matrix_harness.py"

_TOKEN_ALPHABET = "34679ACDEFGHJKMNPQRTWXY"
_TOKEN_LENGTH = 6
_DEFAULT_MODEL = "gemini:gemini-4-neon"

_PNG_SIGNATURE = b"\x89PNG\r\n\x1a\n"
_BORDER_PALETTE: tuple[tuple[int, int, int], ...] = (
    (216, 36, 36),
    (32, 96, 216),
    (24, 152, 72),
    (184, 104, 16),
)

_FONT_5X7: dict[str, tuple[str, ...]] = {
    "3": ("11110", "00001", "00001", "01110", "00001", "00001", "11110"),
    "4": ("00010", "00110", "01010", "10010", "11111", "00010", "00010"),
    "6": ("01110", "10000", "10000", "11110", "10001", "10001", "01110"),
    "7": ("11111", "00001", "00010", "00100", "01000", "01000", "01000"),
    "9": ("01110", "10001", "10001", "01111", "00001", "00001", "01110"),
    "A": ("01110", "10001", "10001", "11111", "10001", "10001", "10001"),
    "C": ("01110", "10001", "10000", "10000", "10000", "10001", "01110"),
    "D": ("11110", "10001", "10001", "10001", "10001", "10001", "11110"),
    "E": ("11111", "10000", "10000", "11110", "10000", "10000", "11111"),
    "F": ("11111", "10000", "10000", "11110", "10000", "10000", "10000"),
    "G": ("01110", "10001", "10000", "10111", "10001", "10001", "01110"),
    "H": ("10001", "10001", "10001", "11111", "10001", "10001", "10001"),
    "J": ("00111", "00010", "00010", "00010", "00010", "10010", "01100"),
    "K": ("10001", "10010", "10100", "11000", "10100", "10010", "10001"),
    "M": ("10001", "11011", "10101", "10101", "10001", "10001", "10001"),
    "N": ("10001", "11001", "10101", "10011", "10001", "10001", "10001"),
    "P": ("11110", "10001", "10001", "11110", "10000", "10000", "10000"),
    "Q": ("01110", "10001", "10001", "10001", "10101", "10010", "01101"),
    "R": ("11110", "10001", "10001", "11110", "10100", "10010", "10001"),
    "T": ("11111", "00100", "00100", "00100", "00100", "00100", "00100"),
    "W": ("10001", "10001", "10001", "10101", "10101", "11011", "10001"),
    "X": ("10001", "10001", "01010", "00100", "01010", "10001", "10001"),
    "Y": ("10001", "10001", "01010", "00100", "00100", "00100", "00100"),
}


def _get_attr(obj: object, attr_name: str) -> object:
    return getattr(obj, attr_name)


def _set_attr(obj: object, attr_name: str, value: object) -> None:
    setattr(obj, attr_name, value)


class _AsyncCloseableGen(AsyncIterator[object], Protocol):
    async def aclose(self) -> None: ...


class _FakeOAuthStore:
    def __init__(self, expected_token: str) -> None:
        self._expected_token = expected_token

    def is_token_valid(self, token: str) -> bool:
        return token == self._expected_token


class _SyntheticRelayActor:
    def __init__(self, run: object, loop: asyncio.AbstractEventLoop) -> None:
        self.run = run
        self.loop = loop
        self.conversation_id = ""
        self.request_id = ""


@dataclass(frozen=True)
class _VeModules:
    paths: ModuleType
    flight_recorder: ModuleType
    models: ModuleType
    protobuf: ModuleType
    actor: ModuleType
    auth: ModuleType
    client: ModuleType
    h2_mux: ModuleType
    payload: ModuleType
    projectors: ModuleType
    relay_client: ModuleType
    state: ModuleType


@dataclass
class _SteerFrameObservation:
    has_f46: bool
    has_f46_f4: bool
    has_f46_f6: bool
    has_continuation_f4: bool
    conv_id: str
    steer_active_req_id: str
    attachment_count: int
    query_text: str = ""


@dataclass
class _WireMetrics:
    abort_generation_calls: int = 0
    process_query_calls: int = 0
    ert_open_calls: int = 0
    steer_window_ert_open_calls: int = 0
    process_file_rpc_calls: int = 0
    process_file_func_calls: int = 0
    http_409_count: int = 0
    steer_frames: list[_SteerFrameObservation] = field(default_factory=list)
    pq_stream_keys: set[tuple[int, int]] = field(default_factory=set)
    pq_outbound_buffers: dict[tuple[int, int], bytearray] = field(default_factory=dict)

    def to_summary(self) -> dict[str, object]:
        return {
            "abort_generation_calls": self.abort_generation_calls,
            "process_query_calls": self.process_query_calls,
            "ert_open_calls": self.ert_open_calls,
            "steer_window_ert_open_calls": self.steer_window_ert_open_calls,
            "process_file_rpc_calls": self.process_file_rpc_calls,
            "process_file_func_calls": self.process_file_func_calls,
            "http_409_count": self.http_409_count,
            "steer_f46_f4_count": sum(1 for f in self.steer_frames if f.has_f46_f4),
            "steer_frames": [asdict(f) for f in self.steer_frames],
        }


@dataclass
class _SteeredSessionCarryover:
    session_id: str
    messages: list[dict[str, object]]
    expected_tokens: list[str]
    conv_id: str = ""
    request_id: str = ""
    response_id: str = ""


def _configure_isolation_env(tmp_dir: Path) -> dict[str, str]:
    """Enforce strict isolation BEFORE dynamically loading any `ve.*` modules."""
    os.environ["VE_USER_TOOL_RELAY_ENABLED"] = "0"
    os.environ["VE_RELAY_PEER_ENABLED"] = "0"
    os.environ["_VE_TESTING_DISABLE_DEBUG_SYMLINK"] = "1"
    os.environ["VE_GEMINI_LOG_DEBUG"] = "1"

    for key in list(os.environ.keys()):
        if (
            key.startswith("VE_USER_TOOL_RELAY_")
            and key != "VE_USER_TOOL_RELAY_ENABLED"
        ) or key.startswith("VE_RELAY_OAUTH_"):
            os.environ.pop(key, None)

    state_db = str(tmp_dir / "state.sqlite3")
    session_cache = str(tmp_dir / "robin_sessions.json")
    os.environ["VE_GEMINI_STATE_DB"] = state_db
    os.environ["VE_ROBIN_SESSION_CACHE_FILE"] = session_cache

    for path_entry in (str(REPO_ROOT), str(REPO_ROOT / "src")):
        if path_entry not in sys.path:
            sys.path.insert(0, path_entry)

    return {
        "VE_USER_TOOL_RELAY_ENABLED": os.environ["VE_USER_TOOL_RELAY_ENABLED"],
        "VE_RELAY_PEER_ENABLED": os.environ["VE_RELAY_PEER_ENABLED"],
        "_VE_TESTING_DISABLE_DEBUG_SYMLINK": os.environ[
            "_VE_TESTING_DISABLE_DEBUG_SYMLINK"
        ],
        "VE_GEMINI_STATE_DB": state_db,
        "VE_ROBIN_SESSION_CACHE_FILE": session_cache,
    }


def _load_ve_modules() -> _VeModules:
    """Dynamically import `ve.*` modules strictly after isolation env setup."""
    return _VeModules(
        paths=importlib.import_module("ve.core.paths"),
        flight_recorder=importlib.import_module("ve.gemini.common.flight_recorder"),
        models=importlib.import_module("ve.gemini.common.models"),
        protobuf=importlib.import_module("ve.gemini.common.protobuf"),
        actor=importlib.import_module("ve.gemini.robin.actor"),
        auth=importlib.import_module("ve.gemini.robin.auth"),
        client=importlib.import_module("ve.gemini.robin.client"),
        h2_mux=importlib.import_module("ve.gemini.robin.h2_mux"),
        payload=importlib.import_module("ve.gemini.robin.payload"),
        projectors=importlib.import_module("ve.gemini.robin.projectors"),
        relay_client=importlib.import_module("ve.gemini.robin.relay_client"),
        state=importlib.import_module("ve.gemini.robin.state"),
    )


def _generate_token(length: int = _TOKEN_LENGTH) -> str:
    return "".join(secrets.choice(_TOKEN_ALPHABET) for _ in range(length))


def _png_chunk(chunk_type: bytes, data: bytes) -> bytes:
    crc = zlib.crc32(chunk_type + data) & 0xFFFFFFFF
    return struct.pack(">I", len(data)) + chunk_type + data + struct.pack(">I", crc)


def _render_token_png(
    token: str,
    dest: Path,
    *,
    frame_rgb: tuple[int, int, int] = (216, 36, 36),
) -> Path:
    """Render a high-contrast RGB PNG with a colored border and large 5x7 token."""
    scale = 16
    glyph_w = 5
    glyph_h = 7
    gap_cells = 2
    margin = 48
    border = 18

    total_cells_w = len(token) * glyph_w + max(0, len(token) - 1) * gap_cells
    width = margin * 2 + total_cells_w * scale
    height = margin * 2 + glyph_h * scale

    bg = (255, 255, 255)
    fg = (12, 12, 12)
    rows: list[bytearray] = [
        bytearray([bg[0], bg[1], bg[2]] * width) for _ in range(height)
    ]

    for y in range(height):
        row = rows[y]
        if y < border or y >= height - border:
            for x in range(width):
                idx = x * 3
                row[idx] = frame_rgb[0]
                row[idx + 1] = frame_rgb[1]
                row[idx + 2] = frame_rgb[2]
        else:
            for x in range(border):
                idx = x * 3
                row[idx] = frame_rgb[0]
                row[idx + 1] = frame_rgb[1]
                row[idx + 2] = frame_rgb[2]
            for x in range(width - border, width):
                idx = x * 3
                row[idx] = frame_rgb[0]
                row[idx + 1] = frame_rgb[1]
                row[idx + 2] = frame_rgb[2]

    for char_idx, ch in enumerate(token):
        bitmap = _FONT_5X7[ch]
        origin_x = margin + char_idx * (glyph_w + gap_cells) * scale
        origin_y = margin
        for gy, line in enumerate(bitmap):
            for gx, bit in enumerate(line):
                if bit != "1":
                    continue
                px0 = origin_x + gx * scale
                py0 = origin_y + gy * scale
                for dy in range(scale):
                    row = rows[py0 + dy]
                    for dx in range(scale):
                        idx = (px0 + dx) * 3
                        row[idx] = fg[0]
                        row[idx + 1] = fg[1]
                        row[idx + 2] = fg[2]

    raw_scanlines = b"".join(b"\x00" + bytes(r) for r in rows)
    ihdr = struct.pack(">IIBBBBB", width, height, 8, 2, 0, 0, 0)
    png_bytes = (
        _PNG_SIGNATURE
        + _png_chunk(b"IHDR", ihdr)
        + _png_chunk(b"IDAT", zlib.compress(raw_scanlines, level=6))
        + _png_chunk(b"IEND", b"")
    )
    dest.parent.mkdir(parents=True, exist_ok=True)
    dest.write_bytes(png_bytes)
    return dest


def _generate_distinct_token_pngs(
    dest_dir: Path,
    *,
    count: int = 2,
    prefix: str = "steer_probe",
) -> list[tuple[str, Path]]:
    """Generate `count` distinct dynamic 6-character token PNGs."""
    seen: set[str] = set()
    items: list[tuple[str, Path]] = []
    for idx in range(count):
        token = _generate_token()
        while token in seen:
            token = _generate_token()
        seen.add(token)
        color = _BORDER_PALETTE[idx % len(_BORDER_PALETTE)]
        path = _render_token_png(
            token,
            dest_dir / f"{prefix}_{idx + 1}.png",
            frame_rgb=color,
        )
        items.append((token, path))
    return items


def _png_to_data_url(path: Path) -> str:
    b64 = base64.b64encode(path.read_bytes()).decode("ascii")
    return f"data:image/png;base64,{b64}"


def _grpc_frames(blob: bytes) -> Iterator[bytes]:
    pos = 0
    total = len(blob)
    while pos + 5 <= total:
        flag = blob[pos]
        if flag not in (0, 1):
            raise ValueError(f"Unsupported gRPC compression flag: {flag}")
        length = int.from_bytes(blob[pos + 1 : pos + 5], "big")
        pos += 5
        if pos + length > total:
            break
        payload = blob[pos : pos + length]
        pos += length
        if flag == 1:
            payload = gzip.decompress(payload)
        yield payload


def _sse_events(chunk: bytes) -> Iterator[dict[str, object]]:
    text = chunk.decode("utf-8", errors="replace")
    for line in text.splitlines():
        if not line.startswith("data:"):
            continue
        data = line[5:].strip()
        if not data:
            continue
        if data == "[DONE]":
            yield {"done": True}
            continue
        try:
            obj = json.loads(data)
        except Exception:
            continue
        if isinstance(obj, dict):
            yield obj


def _parse_pb_fields(
    protobuf_mod: ModuleType,
    data: bytes,
) -> list[tuple[int, int, object]]:
    parse_fn = _get_attr(protobuf_mod, "_gemini_pb_iter_fields")
    assert callable(parse_fn)
    raw = parse_fn(data)
    out: list[tuple[int, int, object]] = []
    if isinstance(raw, list):
        for item in raw:
            if isinstance(item, tuple) and len(item) == 3:
                out.append((int(item[0]), int(item[1]), item[2]))
    return out


def _decode_ert_function_response_struct(
    protobuf_mod: ModuleType,
    frame_bytes: bytes,
) -> dict[str, object]:
    """Decode ERT `ExecuteRemoteToolsRequest` `f2.f1.f3` Struct into a dict."""
    decode_struct = _get_attr(protobuf_mod, "_pb_decode_struct")
    assert callable(decode_struct)
    outer_fields = _parse_pb_fields(protobuf_mod, frame_bytes)
    f2_bytes = next(
        (
            val
            for num, wt, val in outer_fields
            if num == 2 and wt == 2 and isinstance(val, bytes)
        ),
        None,
    )
    if f2_bytes is None:
        raise ValueError("ERT response frame missing f2 wrapper")
    inner_fields = _parse_pb_fields(protobuf_mod, f2_bytes)
    fn_resp_bytes = next(
        (
            val
            for num, wt, val in inner_fields
            if num == 1 and wt == 2 and isinstance(val, bytes)
        ),
        None,
    )
    if fn_resp_bytes is None:
        raise ValueError("ERT response frame missing f2.f1 FunctionResponse")
    fn_fields = _parse_pb_fields(protobuf_mod, fn_resp_bytes)
    struct_bytes = next(
        (
            val
            for num, wt, val in fn_fields
            if num == 3 and wt == 2 and isinstance(val, bytes)
        ),
        None,
    )
    if struct_bytes is None:
        raise ValueError("ERT FunctionResponse missing f3 Struct payload")
    decoded = decode_struct(struct_bytes)
    if not isinstance(decoded, dict):
        raise ValueError("Decoded ERT FunctionResponse.f3 is not a dict")
    return decoded


def _decode_process_query_frame0(
    protobuf_mod: ModuleType,
    frame_bytes: bytes,
) -> _SteerFrameObservation | None:
    """Decode `ProcessQuery` `frame[0]` (`f1000.f1001.f1`) to inspect `f46.f4` & `f1.f3`."""
    top_fields = _parse_pb_fields(protobuf_mod, frame_bytes)
    f1000_bytes = next(
        (
            val
            for num, wt, val in top_fields
            if num == 1000 and wt == 2 and isinstance(val, bytes)
        ),
        None,
    )
    if f1000_bytes is None:
        return None
    init_fields = _parse_pb_fields(protobuf_mod, f1000_bytes)
    f1001_bytes = next(
        (
            val
            for num, wt, val in init_fields
            if num == 1001 and wt == 2 and isinstance(val, bytes)
        ),
        None,
    )
    if f1001_bytes is None:
        return None
    f1001_fields = _parse_pb_fields(protobuf_mod, f1001_bytes)
    cgr_bytes = next(
        (
            val
            for num, wt, val in f1001_fields
            if num == 1 and wt == 2 and isinstance(val, bytes)
        ),
        None,
    )
    if cgr_bytes is None:
        return None

    cgr_fields = _parse_pb_fields(protobuf_mod, cgr_bytes)
    has_continuation_f4 = any(num == 4 and wt == 2 for num, wt, _ in cgr_fields)
    attachment_count = 0
    query_parts: list[str] = []
    for num, wt, val in cgr_fields:
        if num == 1 and wt == 2 and isinstance(val, bytes):
            uq_fields = _parse_pb_fields(protobuf_mod, val)
            for u_num, u_wt, u_val in uq_fields:
                if u_num == 1 and u_wt == 2 and isinstance(u_val, bytes):
                    query_parts.append(u_val.decode("utf-8", errors="replace"))
                elif u_num == 3 and u_wt == 2:
                    attachment_count += 1
    query_text = "\n".join(query_parts)

    f46_bytes = next(
        (
            val
            for num, wt, val in cgr_fields
            if num == 46 and wt == 2 and isinstance(val, bytes)
        ),
        None,
    )
    if f46_bytes is None:
        return _SteerFrameObservation(
            has_f46=False,
            has_f46_f4=False,
            has_f46_f6=False,
            has_continuation_f4=has_continuation_f4,
            conv_id="",
            steer_active_req_id="",
            attachment_count=attachment_count,
            query_text=query_text,
        )

    f46_fields = _parse_pb_fields(protobuf_mod, f46_bytes)
    conv_id = ""
    has_f46_f4 = False
    has_f46_f6 = False
    steer_active_req_id = ""
    for num, wt, val in f46_fields:
        if num == 1 and wt == 2 and isinstance(val, bytes):
            conv_id = val.decode("utf-8", errors="replace")
        elif num == 4 and wt == 2 and isinstance(val, bytes):
            has_f46_f4 = True
            f4_inner = _parse_pb_fields(protobuf_mod, val)
            for n1, w1, v1 in f4_inner:
                if n1 == 1 and w1 == 2 and isinstance(v1, bytes):
                    for n2, w2, v2 in _parse_pb_fields(protobuf_mod, v1):
                        if n2 == 1 and w2 == 2 and isinstance(v2, bytes):
                            steer_active_req_id = v2.decode("utf-8", errors="replace")
        elif num == 6 and wt == 2 and isinstance(val, bytes):
            has_f46_f6 = True

    return _SteerFrameObservation(
        has_f46=True,
        has_f46_f4=has_f46_f4,
        has_f46_f6=has_f46_f6,
        has_continuation_f4=has_continuation_f4,
        conv_id=conv_id,
        steer_active_req_id=steer_active_req_id,
        attachment_count=attachment_count,
        query_text=query_text,
    )


class _LiveWireTap:
    """In-process H2 / ProcessFile / debug-dir hook with strict restore guarantees."""

    def __init__(self, ve_mods: _VeModules, debug_dir: Path) -> None:
        pb_iter = getattr(ve_mods.protobuf, "_gemini_pb_iter_fields", None)
        if not callable(pb_iter):
            raise RuntimeError(
                "ve.gemini.common.protobuf._gemini_pb_iter_fields must be callable"
            )
        self._ve = ve_mods
        self._debug_dir = debug_dir
        self._mux_cls = _get_attr(ve_mods.h2_mux, "_RobinHTTP2Mux")
        self._orig_open_stream = _get_attr(self._mux_cls, "open_stream")
        self._orig_send_data = _get_attr(self._mux_cls, "send_data")
        self._orig_process_file = _get_attr(ve_mods.auth, "_robin_call_process_file")
        self._orig_debug_dir = _get_attr(
            ve_mods.flight_recorder, "_GEMINI_DEBUG_DIR_PATH"
        )
        self._installed = False
        self._active_metrics: _WireMetrics | None = None
        self._in_steer_window: bool = False

    @property
    def debug_dir(self) -> Path:
        return self._debug_dir

    @property
    def orig_open_stream(self) -> object:
        return self._orig_open_stream

    @property
    def orig_send_data(self) -> object:
        return self._orig_send_data

    @property
    def orig_process_file(self) -> object:
        return self._orig_process_file

    @property
    def orig_debug_dir(self) -> object:
        return self._orig_debug_dir

    def set_metrics(self, metrics: _WireMetrics | None) -> None:
        self._active_metrics = metrics
        self._in_steer_window = False

    def set_steer_window(self, active: bool) -> None:
        self._in_steer_window = bool(active)

    def _consume_pq_buffer(self, metrics: _WireMetrics, buf: bytearray) -> None:
        while len(buf) >= 5:
            length = int.from_bytes(buf[1:5], "big")
            if len(buf) < 5 + length:
                break
            chunk = bytes(buf[: 5 + length])
            del buf[: 5 + length]
            for frame in _grpc_frames(chunk):
                obs = _decode_process_query_frame0(self._ve.protobuf, frame)
                if obs is not None:
                    metrics.steer_frames.append(obs)

    def install(self) -> None:
        if self._installed:
            return
        patch_global = _get_attr(self._ve.paths, "_ve_patch_global")
        assert callable(patch_global)
        orig_pf = self._orig_process_file
        orig_open = self._orig_open_stream
        orig_send = self._orig_send_data
        assert callable(orig_pf) and callable(orig_open) and callable(orig_send)

        async def _tapped_process_file(*args: object, **kwargs: object) -> object:
            metrics = self._active_metrics
            if metrics is not None:
                metrics.process_file_func_calls += 1
            coro = orig_pf(*args, **kwargs)
            assert isinstance(coro, Awaitable)
            return await coro

        async def _tapped_open_stream(*args: object, **kwargs: object) -> object:
            mux_obj = args[0] if args else None
            path_val = str(args[1] if len(args) > 1 else kwargs.get("path", ""))
            rpc_name = path_val.rsplit("/", 1)[-1]
            metrics = self._active_metrics
            if metrics is not None:
                if rpc_name == "AbortGeneration":
                    metrics.abort_generation_calls += 1
                elif rpc_name == "ProcessQuery":
                    metrics.process_query_calls += 1
                elif rpc_name == "ExecuteRemoteTools":
                    metrics.ert_open_calls += 1
                    if self._in_steer_window:
                        metrics.steer_window_ert_open_calls += 1
                elif rpc_name == "ProcessFile":
                    metrics.process_file_rpc_calls += 1

            before_sids: set[int] = set()
            streams_attr = getattr(mux_obj, "streams", None)
            if isinstance(streams_attr, dict):
                before_sids = {int(k) for k in streams_attr}

            coro = orig_open(*args, **kwargs)
            assert isinstance(coro, Awaitable)
            resp = await coro

            if metrics is not None:
                resp_status = getattr(resp, "status", None)
                if resp_status == 409:
                    metrics.http_409_count += 1

            if metrics is not None and rpc_name == "ProcessQuery":
                sid = int(
                    getattr(getattr(resp, "_state", None), "stream_id", 0)
                    or getattr(resp, "_sid", 0)
                    or 0
                )
                if sid == 0 and isinstance(streams_attr, dict):
                    after_sids = {int(k) for k in streams_attr} - before_sids
                    if after_sids:
                        sid = next(iter(after_sids))
                init_payload = args[3] if len(args) > 3 else kwargs.get("payload", b"")
                has_init_payload = isinstance(
                    init_payload, (bytes, bytearray)
                ) and bool(init_payload)
                if sid > 0 and mux_obj is not None:
                    key = (id(mux_obj), sid)
                    metrics.pq_stream_keys.add(key)
                    if has_init_payload:
                        assert isinstance(init_payload, (bytes, bytearray))
                        before_count = len(metrics.steer_frames)
                        buf = metrics.pq_outbound_buffers.setdefault(key, bytearray())
                        buf.extend(init_payload)
                        self._consume_pq_buffer(metrics, buf)
                        if len(metrics.steer_frames) == before_count:
                            raise RuntimeError(
                                "ProcessQuery init_payload consumed without emitting "
                                "a decoded frame[0] observation"
                            )
                elif sid == 0 and has_init_payload:
                    assert isinstance(init_payload, (bytes, bytearray))
                    before_count = len(metrics.steer_frames)
                    local_buf = bytearray(init_payload)
                    self._consume_pq_buffer(metrics, local_buf)
                    if len(metrics.steer_frames) == before_count:
                        raise RuntimeError(
                            "ProcessQuery init_payload on sid=0 consumed without "
                            "emitting a decoded frame[0] observation"
                        )
            return resp

        async def _tapped_send_data(*args: object, **kwargs: object) -> object:
            mux_obj = args[0] if args else None
            sid_raw = args[1] if len(args) > 1 else kwargs.get("stream_id", 0)
            sid = int(str(sid_raw)) if sid_raw else 0
            data = args[2] if len(args) > 2 else kwargs.get("data", b"")
            metrics = self._active_metrics
            if (
                metrics is not None
                and mux_obj is not None
                and sid > 0
                and (id(mux_obj), sid) in metrics.pq_stream_keys
                and isinstance(data, (bytes, bytearray))
                and data
            ):
                key = (id(mux_obj), sid)
                buf = metrics.pq_outbound_buffers.setdefault(key, bytearray())
                buf.extend(data)
                self._consume_pq_buffer(metrics, buf)
            coro = orig_send(*args, **kwargs)
            assert isinstance(coro, Awaitable)
            return await coro

        self._debug_dir.mkdir(parents=True, exist_ok=True)
        _set_attr(self._ve.flight_recorder, "_GEMINI_DEBUG_DIR_PATH", self._debug_dir)
        patch_global("_robin_call_process_file", _tapped_process_file)
        _set_attr(self._ve.auth, "_robin_call_process_file", _tapped_process_file)
        _set_attr(self._mux_cls, "open_stream", _tapped_open_stream)
        _set_attr(self._mux_cls, "send_data", _tapped_send_data)
        self._installed = True

    def restore(self) -> None:
        if not self._installed:
            return
        patch_global = _get_attr(self._ve.paths, "_ve_patch_global")
        assert callable(patch_global)
        patch_global("_robin_call_process_file", self._orig_process_file)
        _set_attr(self._ve.auth, "_robin_call_process_file", self._orig_process_file)
        _set_attr(self._mux_cls, "open_stream", self._orig_open_stream)
        _set_attr(self._mux_cls, "send_data", self._orig_send_data)
        _set_attr(
            self._ve.flight_recorder, "_GEMINI_DEBUG_DIR_PATH", self._orig_debug_dir
        )
        self._active_metrics = None
        self._installed = False


def _matched_tokens(reply: str, expected_tokens: Sequence[str]) -> list[str]:
    upper = reply.upper()
    return [tok for tok in expected_tokens if tok.upper() in upper]


def _list_dir_tool_declaration() -> list[dict[str, object]]:
    return [
        {
            "type": "function",
            "function": {
                "name": "list_dir",
                "description": "List files and directories inside a local folder.",
                "parameters": {
                    "type": "object",
                    "properties": {
                        "path": {
                            "type": "string",
                            "description": "Absolute path to list.",
                        }
                    },
                    "required": ["path"],
                },
            },
        }
    ]


def _read_image_tool_declaration() -> list[dict[str, object]]:
    return [
        {
            "type": "function",
            "function": {
                "name": "read_image",
                "description": "Read a local image file for visual inspection.",
                "parameters": {
                    "type": "object",
                    "properties": {
                        "file_path": {
                            "type": "string",
                            "description": "Absolute path to the image file.",
                        }
                    },
                    "required": ["file_path"],
                },
            },
        }
    ]


async def _await_open_stream(target: Awaitable[object]) -> object:
    return await target


async def _anext_stream_chunk(gen_iter: _AsyncCloseableGen) -> object:
    return await anext(gen_iter)


async def _run_chat_turn(
    http_client: object,
    spec_obj: object,
    base_payload: dict[str, object],
    messages: list[dict[str, object]],
    *,
    label: str,
    timeout_s: float | None = None,
    metrics: _WireMetrics | None = None,
) -> dict[str, object]:
    content_parts: list[str] = []
    calls: dict[int, dict[str, str]] = {}
    finish = ""
    gen: _AsyncCloseableGen | None = None
    open_task: asyncio.Task[object] | None = None
    next_chunk_task: asyncio.Task[object] | None = None
    chat_stream = _get_attr(http_client, "chat_stream")
    assert callable(chat_stream)

    deadline: float | None = (
        time.monotonic() + float(timeout_s) if timeout_s is not None else None
    )

    def _remaining_timeout() -> float:
        assert deadline is not None and timeout_s is not None
        rem = deadline - time.monotonic()
        if rem <= 0.0:
            raise TimeoutError(f"[{label}] exceeded timeout ({timeout_s:.2f}s)")
        return rem

    try:
        if deadline is not None:
            rem = _remaining_timeout()
            coro = chat_stream(spec_obj, base_payload, messages)
            assert isinstance(coro, Awaitable)
            open_task = asyncio.create_task(_await_open_stream(coro))
            try:
                pair = await asyncio.wait_for(asyncio.shield(open_task), timeout=rem)
            except asyncio.TimeoutError as exc:
                assert timeout_s is not None
                raise TimeoutError(
                    f"[{label}] exceeded timeout ({timeout_s:.2f}s)"
                ) from exc
            open_task = None
        else:
            coro = chat_stream(spec_obj, base_payload, messages)
            assert isinstance(coro, Awaitable)
            pair = await _await_open_stream(coro)

        assert isinstance(pair, tuple) and len(pair) == 2
        gen_raw, err = pair
        if err is not None or gen_raw is None:
            status_code = getattr(err, "status_code", None)
            if status_code == 409 and metrics is not None:
                metrics.http_409_count += 1
            raw_body = getattr(err, "body", None)
            if isinstance(raw_body, (bytes, bytearray)):
                body_text = raw_body[:300].decode("utf-8", "replace")
            else:
                body_text = str(raw_body or "")[:300]
            raise RuntimeError(
                f"[{label}] chat_stream failed: status_code={status_code!r} body={body_text!r}"
            )
        gen = cast(_AsyncCloseableGen, gen_raw)
        while True:
            if deadline is not None:
                rem = _remaining_timeout()
                next_chunk_task = asyncio.create_task(_anext_stream_chunk(gen))
                try:
                    raw = await asyncio.wait_for(
                        asyncio.shield(next_chunk_task), timeout=rem
                    )
                except asyncio.TimeoutError as exc:
                    assert timeout_s is not None
                    raise TimeoutError(
                        f"[{label}] exceeded timeout ({timeout_s:.2f}s)"
                    ) from exc
                except StopAsyncIteration:
                    next_chunk_task = None
                    break
                next_chunk_task = None
            else:
                try:
                    raw = await _anext_stream_chunk(gen)
                except StopAsyncIteration:
                    break
            raw_bytes = (
                bytes(raw)
                if isinstance(raw, (bytes, bytearray))
                else str(raw).encode("utf-8")
            )
            for event in _sse_events(raw_bytes):
                if event.get("done"):
                    continue
                choices = event.get("choices")
                if not isinstance(choices, list):
                    continue
                for choice in choices:
                    if not isinstance(choice, dict):
                        continue
                    delta = choice.get("delta")
                    if isinstance(delta, dict):
                        if delta.get("content"):
                            content_parts.append(str(delta["content"]))
                        tcs = delta.get("tool_calls")
                        if isinstance(tcs, list):
                            for tc in tcs:
                                if not isinstance(tc, dict):
                                    continue
                                idx = int(str(tc.get("index", 0)))
                                slot = calls.setdefault(
                                    idx, {"id": "", "name": "", "args": ""}
                                )
                                if tc.get("id"):
                                    slot["id"] = str(tc["id"])
                                fn = tc.get("function")
                                if isinstance(fn, dict):
                                    slot["name"] += str(fn.get("name") or "")
                                    slot["args"] += str(fn.get("arguments") or "")
                    if choice.get("finish_reason"):
                        finish = str(choice["finish_reason"])
    finally:
        if next_chunk_task is not None:
            if not next_chunk_task.done():
                next_chunk_task.cancel()
            await asyncio.gather(next_chunk_task, return_exceptions=True)
        if open_task is not None:
            if not open_task.done():
                open_task.cancel()
            open_results = await asyncio.gather(open_task, return_exceptions=True)
            if (
                gen is None
                and open_results
                and not isinstance(open_results[0], BaseException)
            ):
                maybe_pair = open_results[0]
                if isinstance(maybe_pair, tuple) and len(maybe_pair) == 2:
                    maybe_gen, maybe_err = maybe_pair
                    if (
                        maybe_err is None
                        and maybe_gen is not None
                        and hasattr(maybe_gen, "aclose")
                    ):
                        gen = cast(_AsyncCloseableGen, maybe_gen)
        if gen is not None and hasattr(gen, "aclose"):
            await gen.aclose()

    return {
        "finish": finish,
        "content": "".join(content_parts),
        "calls": calls,
    }


def _build_4a_matrix_command(
    tmp_dir: Path,
) -> tuple[list[str], dict[str, str], Path]:
    """Assemble the isolated subprocess command for `4a_matrix_ert_regression`."""
    report_md = tmp_dir / "matrix_4a_report.md"
    argv = [
        sys.executable,
        "-B",
        "-P",
        str(MATRIX_HARNESS_PATH),
        "--case",
        "G9-1",
        "--group",
        "G11",
        "--report-out",
        str(report_md),
    ]
    env = dict(os.environ)
    env["VE_USER_TOOL_RELAY_ENABLED"] = "0"
    env["VE_RELAY_PEER_ENABLED"] = "0"
    env["_VE_TESTING_DISABLE_DEBUG_SYMLINK"] = "1"
    for key in list(env.keys()):
        if (
            key.startswith("VE_USER_TOOL_RELAY_")
            and key != "VE_USER_TOOL_RELAY_ENABLED"
        ) or key.startswith("VE_RELAY_OAUTH_"):
            env.pop(key, None)
    env["PYTHONPATH"] = f"{REPO_ROOT / 'src'}:{REPO_ROOT}"
    return argv, env, report_md


async def _check_4b_relay_tools_list(
    ve_mods: _VeModules,
    *,
    strict_require_filter: bool,
) -> dict[str, object]:
    """Run in-process `_relay_mcp_post('tools/list')` & ERT `list_mcp` catalog check."""
    relay_mod = ve_mods.relay_client
    models_mod = ve_mods.models
    proj_mod = ve_mods.projectors
    paths_mod = ve_mods.paths

    patch_global = _get_attr(paths_mod, "_ve_patch_global")
    assert callable(patch_global)

    run_cls = _get_attr(proj_mod, "_RobinRunState")
    bind_fn = _get_attr(relay_mod, "_relay_bind_active_run")
    clear_fn = _get_attr(relay_mod, "_relay_clear_active_run")
    mcp_post = _get_attr(relay_mod, "_relay_mcp_post")
    active_runs_obj = _get_attr(models_mod, "_ROBIN_ACTIVE_RUNS")
    relay_active_runs_obj = _get_attr(relay_mod, "_RELAY_ACTIVE_RUNS")
    assert callable(run_cls) and callable(bind_fn) and callable(clear_fn)
    assert callable(mcp_post)
    assert isinstance(active_runs_obj, dict) and isinstance(relay_active_runs_obj, dict)

    veh_steer_const_defined = hasattr(
        models_mod, "GEMINI_ROBIN_VEH_MCP_STEER_TOOL_NAME"
    )
    veh_steer_tool_name = str(
        getattr(
            models_mod,
            "GEMINI_ROBIN_VEH_MCP_STEER_TOOL_NAME",
            "activate_veh_mcp_server",
        )
    )
    filter_helper_present = callable(
        getattr(relay_mod, "_relay_filter_prod_tools_list", None)
    )
    orig_oauth_store = _get_attr(relay_mod, "_RELAY_OAUTH_STORE")
    synth_token = f"tok_steer_harness_{secrets.token_hex(6)}"
    synth_run_id = f"run_steer_4b_{secrets.token_hex(4)}"

    dsh_tools: list[dict[str, object]] = [
        {
            "name": "read_image",
            "description": "Synthetic read_image tool for 4b check.",
            "parameters": {
                "type": "object",
                "properties": {"file_path": {"type": "string"}},
                "required": ["file_path"],
            },
        },
        {
            "name": "read",
            "description": "Synthetic read tool for 4b check.",
            "parameters": {
                "type": "object",
                "properties": {"file_path": {"type": "string"}},
                "required": ["file_path"],
            },
        },
        {
            "name": "list_dir",
            "description": "Synthetic list_dir tool for 4b check.",
            "parameters": {
                "type": "object",
                "properties": {"path": {"type": "string"}},
                "required": ["path"],
            },
        },
    ]

    loop = asyncio.get_running_loop()
    run_kwargs: dict[str, object] = {
        "run_id": synth_run_id,
        "session_key": f"sess_{synth_run_id}",
        "client_session_id": f"csid_{synth_run_id}",
        "principal_id": "principal_harness",
        "boot_key": f"boot_{synth_run_id}",
        "full_key": f"full_{synth_run_id}",
        "dsh_tools": dsh_tools,
    }
    run_sig = inspect.signature(run_cls)
    if "relay_enabled" in run_sig.parameters:
        run_kwargs["relay_enabled"] = True
    synth_run = run_cls(**run_kwargs)
    if "relay_enabled" not in run_sig.parameters:
        _set_attr(synth_run, "relay_enabled", True)
    synth_actor = _SyntheticRelayActor(synth_run, loop)

    fake_store = _FakeOAuthStore(synth_token)
    patch_global("_RELAY_OAUTH_STORE", fake_store)
    _set_attr(relay_mod, "_RELAY_OAUTH_STORE", fake_store)
    active_runs_obj[synth_run_id] = synth_run
    bind_fn(synth_run, synth_actor)

    try:
        # Decode ERT `list_mcp` response struct (`FunctionResponse.f3`)
        tool_ledger = _get_attr(synth_run, "tool_ledger")
        build_list_mcp = _get_attr(tool_ledger, "build_list_mcp_response_frame")
        assert callable(build_list_mcp)
        list_mcp_sig = inspect.signature(build_list_mcp)
        if "relay_enabled" in list_mcp_sig.parameters:
            list_mcp_frame = build_list_mcp(relay_enabled=True)
        else:
            list_mcp_frame = build_list_mcp()
        assert isinstance(list_mcp_frame, (bytes, bytearray))
        list_mcp_struct = _decode_ert_function_response_struct(
            ve_mods.protobuf, bytes(list_mcp_frame)
        )
        servers_raw = list_mcp_struct.get("servers")
        assert isinstance(servers_raw, list) and servers_raw
        first_server = servers_raw[0]
        assert isinstance(first_server, Mapping)
        ert_tools_raw = first_server.get("tools")
        assert isinstance(ert_tools_raw, list)
        ert_tool_names = [
            str(t.get("name") or "") for t in ert_tools_raw if isinstance(t, Mapping)
        ]
        veh_steer_in_ert = veh_steer_tool_name in ert_tool_names
        if veh_steer_const_defined and not veh_steer_in_ert:
            raise AssertionError(
                "ERT list_mcp servers[0]['tools'] missing "
                f"{veh_steer_tool_name!r}: {ert_tool_names!r}"
            )

        headers = {
            "content-type": "application/json",
            "accept": "application/json, text/event-stream",
            "authorization": f"Bearer {synth_token}",
        }
        body = json.dumps({"jsonrpc": "2.0", "id": 1, "method": "tools/list"}).encode(
            "utf-8"
        )
        coro = mcp_post(
            headers,
            body,
            http_id=f"http_{synth_run_id}",
            connection_id=f"conn_{synth_run_id}",
            abort_evt=None,
        )
        assert isinstance(coro, Awaitable)
        raw_resp = await coro
        assert isinstance(raw_resp, tuple) and len(raw_resp) == 3
        status_code, _resp_headers, resp_body = raw_resp
        assert status_code == 200
        assert isinstance(resp_body, (bytes, bytearray))
        parsed = json.loads(resp_body.decode("utf-8"))
        assert isinstance(parsed, dict)
        result_obj = parsed.get("result")
        assert isinstance(result_obj, dict)
        tools_list = result_obj.get("tools")
        assert isinstance(tools_list, list)

        returned_names = [
            str(t.get("name") or "") for t in tools_list if isinstance(t, Mapping)
        ]
        read_image_excluded = all(
            name.split(":")[-1].split("/")[-1] != "read_image"
            for name in returned_names
        )
        veh_steer_excluded = all(
            name.split(":")[-1].split("/")[-1] != veh_steer_tool_name
            for name in returned_names
        )
        retained_read = "read" in returned_names
        retained_list_dir = "list_dir" in returned_names
        relay_catalog_ok = (
            read_image_excluded
            and veh_steer_excluded
            and retained_read
            and retained_list_dir
        )

        if filter_helper_present:
            if not relay_catalog_ok:
                raise AssertionError(
                    "4b tools/list filter check failed: "
                    f"returned_names={returned_names!r}"
                )
            status = "PASS"
            note = (
                "Production tools/list filter excluded read_image and "
                f"{veh_steer_tool_name}."
            )
        elif relay_catalog_ok:
            status = "PASS"
            note = (
                "tools/list excluded read_image and "
                f"{veh_steer_tool_name} while retaining non-image tools."
            )
        elif strict_require_filter:
            status = "FAIL"
            note = (
                "read_image or virtual ERT steer tool still present in "
                "_relay_mcp_post('tools/list') response during strict verification."
            )
        else:
            status = "PENDING_CORE_FIX"
            note = (
                "Production _relay_filter_prod_tools_list not yet loaded in this "
                "workspace snapshot; dry-run recorded structured diagnostic."
            )

        return {
            "status": status,
            "http_status": int(status_code),
            "filter_helper_present": filter_helper_present,
            "read_image_excluded": read_image_excluded,
            "veh_steer_tool_excluded_from_relay": veh_steer_excluded,
            "veh_steer_tool_present_in_ert_list_mcp": veh_steer_in_ert,
            "ert_list_mcp_tool_names": ert_tool_names,
            "retained_read": retained_read,
            "retained_list_dir": retained_list_dir,
            "returned_tool_names": returned_names,
            "note": note,
        }
    finally:
        clear_fn(synth_run)
        active_runs_obj.pop(synth_run_id, None)
        relay_active_runs_obj.pop(synth_run_id, None)
        patch_global("_RELAY_OAUTH_STORE", orig_oauth_store)
        _set_attr(relay_mod, "_RELAY_OAUTH_STORE", orig_oauth_store)


def _discover_live_client(
    ve_mods: _VeModules,
    model_id: str,
) -> tuple[object, object, str, str]:
    spec_cls = _get_attr(ve_mods.models, "GeminiModelSpec")
    from_pub = _get_attr(spec_cls, "from_public_id")
    assert callable(from_pub)
    spec_obj = from_pub(model_id)
    public_id = str(_get_attr(spec_obj, "public_id"))

    discover_creds = _get_attr(ve_mods.auth, "_gemini_discover_credentials")
    assert callable(discover_creds)
    credentials = discover_creds()
    if not isinstance(credentials, list) or not credentials:
        raise RuntimeError("No Gemini credentials available for live run.")
    first_cred_id = str(_get_attr(credentials[0], "credential_id"))

    http_client_cls = _get_attr(ve_mods.client, "GeminiHTTPClient")
    assert callable(http_client_cls)
    http_client = http_client_cls(credentials)
    return http_client, spec_obj, public_id, first_cred_id


def _lookup_continuation_tuple(
    ve_mods: _VeModules,
    session_id: str,
    messages: list[dict[str, object]],
    credential_id: str,
    *,
    body: dict[str, object] | None = None,
) -> tuple[str, str, str]:
    lookup_fn = _get_attr(ve_mods.payload, "_robin_lookup_continuation")
    assert callable(lookup_fn)
    raw = lookup_fn(session_id, messages, credential_id=credential_id, body=body)
    if isinstance(raw, tuple) and len(raw) == 3:
        state_obj, _start_idx, _needs_fork = raw
        if state_obj is None:
            return "", "", ""
        return (
            str(getattr(state_obj, "conversation_id", "") or ""),
            str(getattr(state_obj, "parent_request_id", "") or ""),
            str(getattr(state_obj, "parent_response_id", "") or ""),
        )
    return "", "", ""


async def _run_scenario_1(
    ve_mods: _VeModules,
    tap: _LiveWireTap,
    *,
    tmp_dir: Path,
    model_id: str,
    timeout_s: float | None = None,
) -> tuple[dict[str, object], _SteeredSessionCarryover | None]:
    """Scenario 1: In-flight tool hop concurrent `f46.f4` Steer with 2 random-token PNGs."""
    started = time.monotonic()
    metrics = _WireMetrics()
    tap.set_metrics(metrics)
    case_dir = tmp_dir / "scenario_1"
    case_dir.mkdir(parents=True, exist_ok=True)
    probe_pngs = _generate_distinct_token_pngs(case_dir, count=2, prefix="s1_img")
    expected_tokens = [tok for tok, _ in probe_pngs]

    try:
        http_client, spec_obj, public_id, cred_id = _discover_live_client(
            ve_mods, model_id
        )
        base_payload_fn = _get_attr(ve_mods.actor, "_gemini_base_payload")
        assert callable(base_payload_fn)

        session_id = f"steer_s1_{uuid.uuid4().hex[:8]}"
        resolved_dir = str(case_dir.resolve())
        body: dict[str, object] = {
            "model": public_id,
            "tools": _list_dir_tool_declaration(),
            "stream": True,
            "session_id": session_id,
            "user": session_id,
        }
        messages: list[dict[str, object]] = [
            {
                "role": "system",
                "content": f"You are a concise assistant. Workspace: {resolved_dir}.",
            },
            {
                "role": "user",
                "content": (
                    f"请先调用 list_dir 工具查看目录 {resolved_dir} 的内容，"
                    "在收到工具返回前不要结束回答。"
                ),
            },
        ]

        bp1 = base_payload_fn(spec_obj, body, messages, credential_id=cred_id)
        assert isinstance(bp1, dict)
        bp1["_ve_robin_connected_folders"] = [resolved_dir]
        res1 = await _run_chat_turn(
            http_client,
            spec_obj,
            bp1,
            messages,
            label="scenario_1:turn1_tool_hop",
            timeout_s=timeout_s,
            metrics=metrics,
        )
        calls_raw = res1["calls"]
        assert isinstance(calls_raw, dict)
        if res1["finish"] != "tool_calls" or not calls_raw:
            return (
                {
                    "scenario": "1_inflight_tool_hop_steer_2img",
                    "status": "FAIL",
                    "error": f"Turn 1 did not enter tool_calls hop (finish={res1['finish']!r})",
                    "finish": str(res1.get("finish") or ""),
                    "calls": calls_raw,
                    "expected_tokens": expected_tokens,
                    "matched_tokens": [],
                    "wire": metrics.to_summary(),
                    "elapsed_s": round(time.monotonic() - started, 3),
                },
                None,
            )

        ordered = sorted(calls_raw)
        messages.append(
            {
                "role": "assistant",
                "content": str(res1["content"]),
                "tool_calls": [
                    {
                        "id": calls_raw[i]["id"],
                        "type": "function",
                        "function": {
                            "name": calls_raw[i]["name"],
                            "arguments": calls_raw[i]["args"] or "{}",
                        },
                    }
                    for i in ordered
                ],
            }
        )
        # Mid-turn concurrent Steer with 2 dynamic PNGs (do not submit tool output)
        messages.append(
            {
                "role": "user",
                "content": [
                    {
                        "type": "text",
                        "text": (
                            "立即停止刚才的目录查看任务。请仔细读取我附上的 2 张图片，"
                            "并原样输出这 2 张图片中各自的 6 位字母数字验证码（仅输出两个验证码即可）。"
                        ),
                    },
                    {
                        "type": "image_url",
                        "image_url": {"url": _png_to_data_url(probe_pngs[0][1])},
                    },
                    {
                        "type": "image_url",
                        "image_url": {"url": _png_to_data_url(probe_pngs[1][1])},
                    },
                ],
            }
        )

        bp2 = base_payload_fn(spec_obj, body, messages, credential_id=cred_id)
        assert isinstance(bp2, dict)
        bp2["_ve_robin_connected_folders"] = [resolved_dir]
        tap.set_steer_window(True)
        try:
            res2 = await _run_chat_turn(
                http_client,
                spec_obj,
                bp2,
                messages,
                label="scenario_1:steer_2img",
                timeout_s=timeout_s,
                metrics=metrics,
            )
        finally:
            tap.set_steer_window(False)
        reply = str(res2["content"])
        res2_finish = str(res2.get("finish") or "")
        res2_calls = res2.get("calls")
        res2_calls_dict = res2_calls if isinstance(res2_calls, dict) else {}

        hits = _matched_tokens(reply, expected_tokens)
        f46_f4_frames = [f for f in metrics.steer_frames if f.has_f46_f4]
        passed = (
            res2_finish != "tool_calls"
            and bool(reply.strip())
            and metrics.steer_window_ert_open_calls == 0
            and metrics.ert_open_calls >= 1
            and metrics.abort_generation_calls == 0
            and metrics.http_409_count == 0
            and len(hits) == len(expected_tokens)
            and any(
                f.attachment_count == 2
                and not f.has_continuation_f4
                and "list_dir" not in f.query_text
                and "在收到工具返回前不要结束回答" not in f.query_text
                for f in f46_f4_frames
            )
        )
        conv_id = ""
        req_id = ""
        resp_id = ""
        carryover: _SteeredSessionCarryover | None = None
        if passed:
            messages.append({"role": "assistant", "content": reply})
            conv_id, req_id, resp_id = _lookup_continuation_tuple(
                ve_mods, session_id, messages, cred_id, body=body
            )
            carryover = _SteeredSessionCarryover(
                session_id=session_id,
                messages=messages,
                expected_tokens=expected_tokens,
                conv_id=conv_id,
                request_id=req_id,
                response_id=resp_id,
            )
        return (
            {
                "scenario": "1_inflight_tool_hop_steer_2img",
                "status": "PASS" if passed else "FAIL",
                "finish": res2_finish,
                "calls": res2_calls_dict,
                "expected_tokens": expected_tokens,
                "matched_tokens": hits,
                "token_hit_ratio": f"{len(hits)}/{len(expected_tokens)}",
                "steer_f46_f4_observed": bool(f46_f4_frames),
                "continuation": {
                    "has_conv_id": bool(conv_id),
                    "has_request_id": bool(req_id),
                    "has_response_id": bool(resp_id),
                },
                "reply_excerpt": reply[:240],
                "wire": metrics.to_summary(),
                "elapsed_s": round(time.monotonic() - started, 3),
            },
            carryover,
        )
    except Exception as exc:
        return (
            {
                "scenario": "1_inflight_tool_hop_steer_2img",
                "status": "ERROR",
                "error": str(exc),
                "traceback": traceback.format_exc(limit=4),
                "expected_tokens": expected_tokens,
                "matched_tokens": [],
                "wire": metrics.to_summary(),
                "elapsed_s": round(time.monotonic() - started, 3),
            },
            None,
        )
    finally:
        tap.set_metrics(None)


async def _wait_for_active_run_anchor(
    ve_mods: _VeModules,
    *,
    candidate_keys: Sequence[object] = (),
    session_id: str = "",
    timeout_s: float | None = None,
    turn1_task: asyncio.Task[dict[str, object]] | None = None,
) -> tuple[str, str] | None:
    """Wait until `_ROBIN_ACTIVE_RUNS` exposes a non-empty `(conversation_id, request_id)`."""
    expected_keys = {
        str(v).strip() for v in (*candidate_keys, session_id) if str(v or "").strip()
    }
    if not expected_keys:
        raise ValueError(
            "_wait_for_active_run_anchor requires a non-empty candidate key set"
        )
    active_runs = _get_attr(ve_mods.models, "_ROBIN_ACTIVE_RUNS")
    assert isinstance(active_runs, dict)
    deadline = time.monotonic() + timeout_s if timeout_s is not None else None
    while True:
        if turn1_task is not None and turn1_task.done():
            return None
        for run_obj in list(active_runs.values()):
            exec_state = str(getattr(run_obj, "execution_state", "") or "").upper()
            if exec_state == "TERMINAL" or bool(
                getattr(run_obj, "superseded_by_steer", False)
            ):
                continue
            run_keys = {
                str(v).strip()
                for v in (
                    getattr(run_obj, "session_key", ""),
                    getattr(run_obj, "boot_key", ""),
                    getattr(run_obj, "client_session_id", ""),
                )
                if str(v or "").strip()
            }
            if not (expected_keys & run_keys):
                continue
            conv_id = str(getattr(run_obj, "conversation_id", "") or "")
            req_id = str(getattr(run_obj, "request_id", "") or "")
            if conv_id and req_id:
                return conv_id, req_id
        if deadline is not None:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                return None
            await asyncio.sleep(min(0.1, remaining))
        else:
            await asyncio.sleep(0.1)


def _extract_task_outcome(
    task: asyncio.Task[dict[str, object]] | None,
) -> tuple[str, str]:
    """Extract `(status, error)` from a completed or cancelled background turn task."""
    if task is None or not task.done():
        return "PENDING", ""
    if task.cancelled():
        return "CANCELLED", ""
    exc = task.exception()
    if exc is not None:
        return "ERROR", f"{type(exc).__name__}: {exc}"
    return "OK", ""


async def _run_scenario_2(
    ve_mods: _VeModules,
    tap: _LiveWireTap,
    *,
    tmp_dir: Path,
    model_id: str,
    timeout_s: float | None = None,
) -> dict[str, object]:
    """Scenario 2: No-pending-ERT concurrent `f46.f4` Steer with 2 random-token PNGs."""
    started = time.monotonic()
    metrics = _WireMetrics()
    tap.set_metrics(metrics)
    case_dir = tmp_dir / "scenario_2"
    case_dir.mkdir(parents=True, exist_ok=True)
    probe_pngs = _generate_distinct_token_pngs(case_dir, count=2, prefix="s2_img")
    expected_tokens = [tok for tok, _ in probe_pngs]
    turn1_task: asyncio.Task[dict[str, object]] | None = None

    try:
        http_client, spec_obj, public_id, cred_id = _discover_live_client(
            ve_mods, model_id
        )
        base_payload_fn = _get_attr(ve_mods.actor, "_gemini_base_payload")
        assert callable(base_payload_fn)

        session_id = f"steer_s2_{uuid.uuid4().hex[:8]}"
        body: dict[str, object] = {
            "model": public_id,
            "stream": True,
            "session_id": session_id,
            "user": session_id,
        }
        turn1_messages: list[dict[str, object]] = [
            {"role": "system", "content": "You are a helpful assistant."},
            {
                "role": "user",
                "content": (
                    "请详细撰写一篇不少于 12 个章节的分布式系统一致性算法综述，"
                    "逐章展开每个协议的推导细节与工程实现权衡。"
                ),
            },
        ]
        expected_turn2_text = (
            "停止上面的综述写作。请直接读取这两张图片中的 6 位字母数字验证码，"
            "原样输出这两个验证码即可。"
        )
        bp1 = base_payload_fn(spec_obj, body, turn1_messages, credential_id=cred_id)
        assert isinstance(bp1, dict)

        turn1_task = asyncio.create_task(
            _run_chat_turn(
                http_client,
                spec_obj,
                bp1,
                turn1_messages,
                label="scenario_2:turn1_inflight",
                timeout_s=timeout_s,
                metrics=metrics,
            )
        )

        early_result: dict[str, object] | None = None
        res2: dict[str, object] | None = None
        try:
            anchor_timeout = timeout_s
            anchor = await _wait_for_active_run_anchor(
                ve_mods,
                candidate_keys=(
                    bp1.get("_ve_session_key"),
                    bp1.get("_ve_boot_key"),
                    bp1.get("_ve_session_id"),
                    session_id,
                ),
                timeout_s=anchor_timeout,
                turn1_task=turn1_task,
            )
            if anchor is None or not (anchor[0] and anchor[1]):
                early_result = {
                    "scenario": "2_no_pending_ert_steer_2img",
                    "status": "FAIL",
                    "error": "Turn 1 did not expose an active (conversation_id, request_id) anchor before ending or timing out.",
                    "expected_tokens": expected_tokens,
                    "matched_tokens": [],
                    "wire": metrics.to_summary(),
                    "elapsed_s": round(time.monotonic() - started, 3),
                }
            else:
                steer_messages = list(turn1_messages)
                steer_messages.append(
                    {
                        "role": "user",
                        "content": [
                            {
                                "type": "text",
                                "text": expected_turn2_text,
                            },
                            {
                                "type": "image_url",
                                "image_url": {
                                    "url": _png_to_data_url(probe_pngs[0][1])
                                },
                            },
                            {
                                "type": "image_url",
                                "image_url": {
                                    "url": _png_to_data_url(probe_pngs[1][1])
                                },
                            },
                        ],
                    }
                )
                bp2 = base_payload_fn(
                    spec_obj, body, steer_messages, credential_id=cred_id
                )
                assert isinstance(bp2, dict)
                res2 = await _run_chat_turn(
                    http_client,
                    spec_obj,
                    bp2,
                    steer_messages,
                    label="scenario_2:steer_2img",
                    timeout_s=timeout_s,
                    metrics=metrics,
                )
                if not turn1_task.done():
                    await asyncio.gather(turn1_task, return_exceptions=True)
        finally:
            if not turn1_task.done():
                turn1_task.cancel()
            await asyncio.gather(turn1_task, return_exceptions=True)

        turn1_status, turn1_error = _extract_task_outcome(turn1_task)
        if early_result is not None:
            early_result["turn1_status"] = turn1_status
            early_result["turn1_error"] = turn1_error
            return early_result

        assert res2 is not None
        reply = str(res2["content"])
        hits = _matched_tokens(reply, expected_tokens)
        f46_f4_frames = [f for f in metrics.steer_frames if f.has_f46_f4]
        passed = (
            metrics.abort_generation_calls == 0
            and metrics.http_409_count == 0
            and len(hits) == len(expected_tokens)
            and any(
                f.attachment_count == 2
                and not f.has_continuation_f4
                and "分布式系统一致性算法综述" not in f.query_text
                and f.query_text.strip() == expected_turn2_text
                for f in f46_f4_frames
            )
        )
        return {
            "scenario": "2_no_pending_ert_steer_2img",
            "status": "PASS" if passed else "FAIL",
            "expected_tokens": expected_tokens,
            "matched_tokens": hits,
            "token_hit_ratio": f"{len(hits)}/{len(expected_tokens)}",
            "steer_f46_f4_observed": bool(f46_f4_frames),
            "reply_excerpt": reply[:240],
            "turn1_status": turn1_status,
            "turn1_error": turn1_error,
            "wire": metrics.to_summary(),
            "elapsed_s": round(time.monotonic() - started, 3),
        }
    except Exception as exc:
        turn1_status, turn1_error = _extract_task_outcome(turn1_task)
        return {
            "scenario": "2_no_pending_ert_steer_2img",
            "status": "ERROR",
            "error": str(exc),
            "traceback": traceback.format_exc(limit=4),
            "expected_tokens": expected_tokens,
            "matched_tokens": [],
            "turn1_status": turn1_status,
            "turn1_error": turn1_error,
            "wire": metrics.to_summary(),
            "elapsed_s": round(time.monotonic() - started, 3),
        }
    finally:
        tap.set_metrics(None)


async def _run_scenario_3(
    ve_mods: _VeModules,
    tap: _LiveWireTap,
    *,
    tmp_dir: Path,
    model_id: str,
    timeout_s: float | None = None,
    carryover: _SteeredSessionCarryover | None,
    prereq_failed_result: dict[str, object] | None = None,
) -> dict[str, object]:
    """Scenario 3: Post-steer normal continuation follow-up using the new `r_*`/`rc_*`."""
    started = time.monotonic()
    if prereq_failed_result is not None:
        return {
            "scenario": "3_post_steer_normal_followup",
            "status": "FAIL",
            "error": "Prerequisite steer turn did not succeed.",
            "prereq_result": prereq_failed_result,
            "elapsed_s": round(time.monotonic() - started, 3),
        }

    active_carryover = carryover
    if active_carryover is None:
        s1_res, active_carryover = await _run_scenario_1(
            ve_mods,
            tap,
            tmp_dir=tmp_dir,
            model_id=model_id,
            timeout_s=timeout_s,
        )
        if active_carryover is None or s1_res.get("status") != "PASS":
            return {
                "scenario": "3_post_steer_normal_followup",
                "status": "FAIL",
                "error": "Prerequisite steer turn did not succeed.",
                "prereq_result": s1_res,
                "elapsed_s": round(time.monotonic() - started, 3),
            }

    metrics = _WireMetrics()
    tap.set_metrics(metrics)
    try:
        http_client, spec_obj, public_id, cred_id = _discover_live_client(
            ve_mods, model_id
        )
        base_payload_fn = _get_attr(ve_mods.actor, "_gemini_base_payload")
        assert callable(base_payload_fn)

        messages = list(active_carryover.messages)
        messages.append(
            {
                "role": "user",
                "content": (
                    "请重复一下你刚才在两张图片中看到的两个 6 位验证码，"
                    "并用逗号隔开，以确认上下文没有断链。"
                ),
            }
        )
        body: dict[str, object] = {
            "model": public_id,
            "stream": True,
            "session_id": active_carryover.session_id,
            "user": active_carryover.session_id,
        }
        bp = base_payload_fn(spec_obj, body, messages, credential_id=cred_id)
        assert isinstance(bp, dict)
        res = await _run_chat_turn(
            http_client,
            spec_obj,
            bp,
            messages,
            label="scenario_3:followup",
            timeout_s=timeout_s,
            metrics=metrics,
        )
        reply = str(res["content"])
        hits = _matched_tokens(reply, active_carryover.expected_tokens)
        has_normal_continuation = any(
            f.has_continuation_f4 and not f.has_f46_f4 for f in metrics.steer_frames
        )
        no_resent_attachments = all(
            f.attachment_count == 0 for f in metrics.steer_frames
        )
        passed = (
            metrics.http_409_count == 0
            and metrics.abort_generation_calls == 0
            and len(hits) == len(active_carryover.expected_tokens)
            and has_normal_continuation
            and no_resent_attachments
        )
        return {
            "scenario": "3_post_steer_normal_followup",
            "status": "PASS" if passed else "FAIL",
            "expected_tokens": active_carryover.expected_tokens,
            "matched_tokens": hits,
            "token_hit_ratio": f"{len(hits)}/{len(active_carryover.expected_tokens)}",
            "normal_continuation_f4_observed": has_normal_continuation,
            "reply_excerpt": reply[:240],
            "wire": metrics.to_summary(),
            "elapsed_s": round(time.monotonic() - started, 3),
        }
    except Exception as exc:
        return {
            "scenario": "3_post_steer_normal_followup",
            "status": "ERROR",
            "error": str(exc),
            "traceback": traceback.format_exc(limit=4),
            "expected_tokens": active_carryover.expected_tokens,
            "matched_tokens": [],
            "wire": metrics.to_summary(),
            "elapsed_s": round(time.monotonic() - started, 3),
        }
    finally:
        tap.set_metrics(None)


async def _run_scenario_4c_live_routing(
    ve_mods: _VeModules,
    tap: _LiveWireTap,
    *,
    tmp_dir: Path,
    model_id: str,
    timeout_s: float | None = None,
) -> dict[str, object]:
    """Opt-in live probe (`4c`) confirming `read_image` routes through ERT."""
    started = time.monotonic()
    metrics = _WireMetrics()
    tap.set_metrics(metrics)
    case_dir = tmp_dir / "scenario_4c"
    case_dir.mkdir(parents=True, exist_ok=True)
    probe_pngs = _generate_distinct_token_pngs(case_dir, count=1, prefix="s4c_img")
    token, img_path = probe_pngs[0]

    try:
        http_client, spec_obj, public_id, cred_id = _discover_live_client(
            ve_mods, model_id
        )
        base_payload_fn = _get_attr(ve_mods.actor, "_gemini_base_payload")
        assert callable(base_payload_fn)

        session_id = f"steer_s4c_{uuid.uuid4().hex[:8]}"
        resolved_dir = str(case_dir.resolve())
        body: dict[str, object] = {
            "model": public_id,
            "tools": _read_image_tool_declaration(),
            "stream": True,
            "session_id": session_id,
            "user": session_id,
        }
        messages: list[dict[str, object]] = [
            {
                "role": "system",
                "content": f"You are a helpful assistant. Workspace: {resolved_dir}.",
            },
            {
                "role": "user",
                "content": (
                    f"请调用 read_image 工具读取图片 {img_path.resolve()}，"
                    "然后原样输出图片中的 6 位字母数字验证码。"
                ),
            },
        ]

        ert_read_image_called = False
        final_reply = ""
        for hop in range(1, 5):
            bp = base_payload_fn(spec_obj, body, messages, credential_id=cred_id)
            assert isinstance(bp, dict)
            bp["_ve_robin_connected_folders"] = [resolved_dir]
            res = await _run_chat_turn(
                http_client,
                spec_obj,
                bp,
                messages,
                label=f"scenario_4c:hop{hop}",
                timeout_s=timeout_s,
                metrics=metrics,
            )
            if res["finish"] != "tool_calls":
                final_reply = str(res["content"])
                break
            calls_raw = res["calls"]
            assert isinstance(calls_raw, dict)
            ordered = sorted(calls_raw)
            messages.append(
                {
                    "role": "assistant",
                    "content": str(res["content"]),
                    "tool_calls": [
                        {
                            "id": calls_raw[i]["id"],
                            "type": "function",
                            "function": {
                                "name": calls_raw[i]["name"],
                                "arguments": calls_raw[i]["args"] or "{}",
                            },
                        }
                        for i in ordered
                    ],
                }
            )
            for i in ordered:
                call = calls_raw[i]
                bare = str(call["name"]).split(":")[-1].split("/")[-1]
                if bare == "read_image":
                    ert_read_image_called = True
                messages.append(
                    {
                        "role": "tool",
                        "tool_call_id": call["id"],
                        "name": call["name"],
                        "content": [
                            {
                                "type": "image_url",
                                "image_url": {"url": _png_to_data_url(img_path)},
                            }
                        ],
                    }
                )

        hits = _matched_tokens(final_reply, [token])
        passed = (
            ert_read_image_called
            and len(hits) == 1
            and metrics.process_file_rpc_calls == 0
            and metrics.http_409_count == 0
        )
        return {
            "status": "PASS" if passed else "FAIL",
            "ert_read_image_called": ert_read_image_called,
            "expected_tokens": [token],
            "matched_tokens": hits,
            "process_file_rpc_calls": metrics.process_file_rpc_calls,
            "reply_excerpt": final_reply[:240],
            "elapsed_s": round(time.monotonic() - started, 3),
        }
    except Exception as exc:
        return {
            "status": "ERROR",
            "error": str(exc),
            "traceback": traceback.format_exc(limit=4),
            "elapsed_s": round(time.monotonic() - started, 3),
        }
    finally:
        tap.set_metrics(None)


async def _run_scenario_4(
    ve_mods: _VeModules,
    tap: _LiveWireTap,
    *,
    tmp_dir: Path,
    model_id: str,
    timeout_s: float | None = None,
    enable_live_relay_routing: bool,
) -> dict[str, object]:
    """Scenario 4: `read_image` regression (`4a` matrix ERT, `4b` tools/list, `4c` opt-in)."""
    started = time.monotonic()
    argv_4a, env_4a, report_md_4a = _build_4a_matrix_command(tmp_dir)
    proc = await asyncio.create_subprocess_exec(
        *argv_4a,
        cwd=str(REPO_ROOT),
        env=env_4a,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )
    stdout_bytes, stderr_bytes = await proc.communicate()
    sub_4a: dict[str, object] = {
        "status": "PASS" if proc.returncode == 0 else "FAIL",
        "returncode": proc.returncode,
        "command": argv_4a,
        "report_exists": report_md_4a.exists(),
        "stdout_tail": stdout_bytes.decode("utf-8", "replace")[-400:],
        "stderr_tail": stderr_bytes.decode("utf-8", "replace")[-400:],
    }

    sub_4b = await _check_4b_relay_tools_list(ve_mods, strict_require_filter=True)

    if enable_live_relay_routing:
        sub_4c = await _run_scenario_4c_live_routing(
            ve_mods,
            tap,
            tmp_dir=tmp_dir,
            model_id=model_id,
            timeout_s=timeout_s,
        )
    else:
        sub_4c = {
            "status": "PENDING",
            "note": (
                "Skipped by default; pass --enable-live-relay-routing only with "
                "explicit authorization. Resident voice_edge.py --http untouched."
            ),
        }

    overall_ok = (
        sub_4a["status"] == "PASS"
        and sub_4b["status"] == "PASS"
        and sub_4c["status"] in ("PASS", "PENDING")
    )
    return {
        "scenario": "4_read_image_regression",
        "status": "PASS" if overall_ok else "FAIL",
        "4a_matrix_ert_regression": sub_4a,
        "4b_relay_tools_list_excludes_read_image": sub_4b,
        "4c_live_relay_ert_routing": sub_4c,
        "elapsed_s": round(time.monotonic() - started, 3),
    }


def _pack_grpc_frame(frame: bytes, *, compressed: bool) -> bytes:
    payload = gzip.compress(frame) if compressed else frame
    flag = 1 if compressed else 0
    return bytes([flag]) + len(payload).to_bytes(4, "big") + payload


async def _dry_run_check_live_wire_tap(
    ve_mods: _VeModules,
    tap: _LiveWireTap,
) -> dict[str, object]:
    """Verify `_LiveWireTap` against real compressed 4-frame ProcessQuery & bad frames."""
    mux_cls = _get_attr(ve_mods.h2_mux, "_RobinHTTP2Mux")
    resp_cls = _get_attr(ve_mods.h2_mux, "_RobinHTTP2Response")
    build_pq_frames = _get_attr(ve_mods.payload, "_robin_build_process_query_frames")
    pb_bytes_field = _get_attr(ve_mods.protobuf, "_pb_bytes_field")
    assert callable(resp_cls) and callable(build_pq_frames) and callable(pb_bytes_field)

    steer_frames_raw = build_pq_frames(
        "Read both synthetic probe images.",
        conversation_id="c_dry_steer_01",
        device_id="dev_dry_01",
        steer_active_request_id="r_dry_active_01",
        attachments=[
            {
                "blob_id": "blob_dry_01",
                "mime_type": "image/png",
                "file_name": "probe_1.png",
            },
            {
                "blob_id": "blob_dry_02",
                "mime_type": "image/png",
                "file_name": "probe_2.png",
            },
        ],
    )
    assert isinstance(steer_frames_raw, list) and len(steer_frames_raw) == 4
    steer_wire_gzip = b"".join(
        _pack_grpc_frame(bytes(f), compressed=True) for f in steer_frames_raw
    )

    followup_frames_raw = build_pq_frames(
        "Repeat the synthetic probe tokens.",
        conversation_id="c_dry_steer_01",
        parent_request_id="r_dry_parent_01",
        parent_response_id="rc_dry_parent_01",
        device_id="dev_dry_01",
    )
    assert isinstance(followup_frames_raw, list) and len(followup_frames_raw) == 4
    followup_wire_gzip = b"".join(
        _pack_grpc_frame(bytes(f), compressed=True) for f in followup_frames_raw
    )

    next_sid = [7]

    async def _fake_open_stream(
        _mux_self: object,
        _path: str,
        _headers: object,
        _payload: bytes = b"",
        **_kwargs: object,
    ) -> object:
        sid = next_sid[0]
        return resp_cls(200, {}, None, None, None, sid)

    class _DummyMux:
        def __init__(self) -> None:
            self.streams: dict[int, object] = {}

    tap.restore()
    orig_open_stream = _get_attr(mux_cls, "open_stream")
    probe_tap: _LiveWireTap | None = None
    try:
        _set_attr(mux_cls, "open_stream", _fake_open_stream)
        probe_tap = _LiveWireTap(ve_mods, tap.debug_dir)
        probe_tap.install()
        metrics = _WireMetrics()
        probe_tap.set_metrics(metrics)

        open_fn = _get_attr(mux_cls, "open_stream")
        assert callable(open_fn)
        dummy_mux = _DummyMux()

        # 1. Compressed 4-frame steer ProcessQuery with real _RobinHTTP2Response._sid
        next_sid[0] = 7
        coro_steer = open_fn(
            dummy_mux,
            "/robin.RobinService/ProcessQuery",
            {},
            steer_wire_gzip,
        )
        assert isinstance(coro_steer, Awaitable)
        await coro_steer
        assert metrics.process_query_calls == 1
        assert len(metrics.steer_frames) == 1
        obs_steer = metrics.steer_frames[0]
        assert obs_steer.has_f46 and obs_steer.has_f46_f4
        assert not obs_steer.has_continuation_f4
        assert obs_steer.conv_id == "c_dry_steer_01"
        assert obs_steer.steer_active_req_id == "r_dry_active_01"
        assert obs_steer.attachment_count == 2
        assert obs_steer.query_text == "Read both synthetic probe images."

        # 2. ExecuteRemoteTools open count (window isolation: outside vs inside steer window)
        next_sid[0] = 9
        coro_ert_pre = open_fn(
            dummy_mux,
            "/robin.RobinService/ExecuteRemoteTools",
            {},
            b"",
        )
        assert isinstance(coro_ert_pre, Awaitable)
        await coro_ert_pre
        assert metrics.ert_open_calls == 1
        assert metrics.steer_window_ert_open_calls == 0

        probe_tap.set_steer_window(True)
        try:
            next_sid[0] = 10
            coro_ert_in = open_fn(
                dummy_mux,
                "/robin.RobinService/ExecuteRemoteTools",
                {},
                b"",
            )
            assert isinstance(coro_ert_in, Awaitable)
            await coro_ert_in
        finally:
            probe_tap.set_steer_window(False)
        assert metrics.ert_open_calls == 2
        assert metrics.steer_window_ert_open_calls == 1

        next_sid[0] = 12
        coro_ert_post = open_fn(
            dummy_mux,
            "/robin.RobinService/ExecuteRemoteTools",
            {},
            b"",
        )
        assert isinstance(coro_ert_post, Awaitable)
        await coro_ert_post
        assert metrics.ert_open_calls == 3
        assert metrics.steer_window_ert_open_calls == 1
        assert metrics.to_summary()["steer_window_ert_open_calls"] == 1

        # 3. sid == 0 synthetic error local-buffer decode
        next_sid[0] = 0
        coro_sid0 = open_fn(
            dummy_mux,
            "/robin.RobinService/ProcessQuery",
            {},
            followup_wire_gzip,
        )
        assert isinstance(coro_sid0, Awaitable)
        await coro_sid0
        assert len(metrics.steer_frames) == 2
        obs_sid0 = metrics.steer_frames[1]
        assert obs_sid0.has_continuation_f4 and not obs_sid0.has_f46_f4
        assert obs_sid0.attachment_count == 0

        # 4. Three malformed frame negative cases must fail-fast
        next_sid[0] = 11
        bad_flag_payload = b"\x02" + (3).to_bytes(4, "big") + b"abc"
        bad_flag_failed = False
        try:
            coro_bad_flag = open_fn(
                dummy_mux,
                "/robin.RobinService/ProcessQuery",
                {},
                bad_flag_payload,
            )
            assert isinstance(coro_bad_flag, Awaitable)
            await coro_bad_flag
        except ValueError:
            bad_flag_failed = True
        assert bad_flag_failed, "Expected ValueError on illegal gRPC flag=2"

        next_sid[0] = 13
        bad_gzip_payload = b"\x01" + (8).to_bytes(4, "big") + b"not-gzip"
        bad_gzip_failed = False
        try:
            coro_bad_gzip = open_fn(
                dummy_mux,
                "/robin.RobinService/ProcessQuery",
                {},
                bad_gzip_payload,
            )
            assert isinstance(coro_bad_gzip, Awaitable)
            await coro_bad_gzip
        except (gzip.BadGzipFile, zlib.error, OSError):
            bad_gzip_failed = True
        assert bad_gzip_failed, "Expected decompression error on corrupt gzip frame"

        next_sid[0] = 15
        no_f1000_raw = pb_bytes_field(1007, b"ping")
        assert isinstance(no_f1000_raw, bytes)
        no_f1000_payload = _pack_grpc_frame(no_f1000_raw, compressed=False)
        no_f1000_failed = False
        try:
            coro_no_f1000 = open_fn(
                dummy_mux,
                "/robin.RobinService/ProcessQuery",
                {},
                no_f1000_payload,
            )
            assert isinstance(coro_no_f1000, Awaitable)
            await coro_no_f1000
        except RuntimeError:
            no_f1000_failed = True
        assert no_f1000_failed, "Expected RuntimeError on ProcessQuery without f1000"

        return {
            "status": "PASS",
            "compressed_4frame_steer_decoded": True,
            "sid0_local_buffer_decoded": True,
            "ert_open_calls": metrics.ert_open_calls,
            "steer_window_ert_open_calls": metrics.steer_window_ert_open_calls,
            "negative_cases_failed_fast": {
                "illegal_flag_2": bad_flag_failed,
                "corrupt_gzip": bad_gzip_failed,
                "missing_f1000": no_f1000_failed,
            },
        }
    finally:
        if probe_tap is not None:
            probe_tap.set_metrics(None)
            probe_tap.restore()
        _set_attr(mux_cls, "open_stream", orig_open_stream)
        tap.install()


async def _dry_run_check_active_run_anchor(
    ve_mods: _VeModules,
    model_id: str,
) -> dict[str, object]:
    """Verify `_wait_for_active_run_anchor` with real hashed keys and empty-key guard."""
    spec_cls = _get_attr(ve_mods.models, "GeminiModelSpec")
    from_pub = _get_attr(spec_cls, "from_public_id")
    base_payload_fn = _get_attr(ve_mods.actor, "_gemini_base_payload")
    active_runs = _get_attr(ve_mods.models, "_ROBIN_ACTIVE_RUNS")
    assert callable(from_pub) and callable(base_payload_fn)
    assert isinstance(active_runs, dict)

    spec_obj = from_pub(model_id)
    public_id = str(_get_attr(spec_obj, "public_id"))
    sid = f"dry_anchor_{secrets.token_hex(4)}"
    cred_id = "cred_dry_anchor"
    body: dict[str, object] = {
        "model": public_id,
        "stream": True,
        "session_id": sid,
        "user": sid,
    }
    messages: list[dict[str, object]] = [
        {"role": "system", "content": "You are a helpful assistant."},
        {"role": "user", "content": "Synthetic anchor probe message."},
    ]
    bp = base_payload_fn(spec_obj, body, messages, credential_id=cred_id)
    assert isinstance(bp, dict)
    skey = str(bp.get("_ve_session_key") or "")
    bkey = str(bp.get("_ve_boot_key") or "")
    csid = str(bp.get("_ve_session_id") or "")
    assert skey or bkey or csid

    @dataclass
    class _StubRun:
        session_key: str
        boot_key: str
        client_session_id: str
        conversation_id: str
        request_id: str
        execution_state: str = "RUNNING"
        superseded_by_steer: bool = False

    term_id = f"dry_term_{secrets.token_hex(4)}"
    sup_id = f"dry_sup_{secrets.token_hex(4)}"
    live_id = f"dry_live_{secrets.token_hex(4)}"
    try:
        active_runs[term_id] = _StubRun(
            session_key=skey,
            boot_key=bkey,
            client_session_id=csid,
            conversation_id="c_dry_terminal",
            request_id="r_dry_terminal",
            execution_state="TERMINAL",
        )
        active_runs[sup_id] = _StubRun(
            session_key=skey,
            boot_key=bkey,
            client_session_id=csid,
            conversation_id="c_dry_superseded",
            request_id="r_dry_superseded",
            superseded_by_steer=True,
        )
        active_runs[live_id] = _StubRun(
            session_key=skey,
            boot_key=bkey,
            client_session_id=csid,
            conversation_id="c_dry_anchor",
            request_id="r_dry_anchor",
        )
        anchor = await _wait_for_active_run_anchor(
            ve_mods,
            candidate_keys=(skey, bkey, csid),
            timeout_s=0.5,
        )
        assert anchor == ("c_dry_anchor", "r_dry_anchor")

        empty_guard_raised = False
        try:
            await _wait_for_active_run_anchor(
                ve_mods,
                candidate_keys=("", None, "   "),
                session_id="",
                timeout_s=0.1,
            )
        except ValueError:
            empty_guard_raised = True
        assert empty_guard_raised, "Expected ValueError on empty candidate key set"

        missing_key = f"dry_missing_{secrets.token_hex(4)}"

        async def _finish_early() -> dict[str, object]:
            await asyncio.sleep(0.02)
            return {"content": "done"}

        early_done_task = asyncio.create_task(_finish_early())
        early_done_anchor = await asyncio.wait_for(
            _wait_for_active_run_anchor(
                ve_mods,
                candidate_keys=(missing_key,),
                timeout_s=None,
                turn1_task=early_done_task,
            ),
            timeout=1.0,
        )
        assert early_done_anchor is None
        assert early_done_task.done()

        async def _fail_early() -> dict[str, object]:
            await asyncio.sleep(0.02)
            raise RuntimeError("turn1_anchor_abort")

        early_fail_task = asyncio.create_task(_fail_early())
        try:
            early_fail_anchor = await asyncio.wait_for(
                _wait_for_active_run_anchor(
                    ve_mods,
                    candidate_keys=(missing_key,),
                    timeout_s=None,
                    turn1_task=early_fail_task,
                ),
                timeout=1.0,
            )
            assert early_fail_anchor is None
            assert early_fail_task.done()
        finally:
            await asyncio.gather(early_fail_task, return_exceptions=True)

        async def _hang_forever() -> dict[str, object]:
            await asyncio.sleep(10.0)
            return {"content": "never"}

        hanging_task = asyncio.create_task(_hang_forever())
        try:
            t0 = time.monotonic()
            timed_out_anchor = await asyncio.wait_for(
                _wait_for_active_run_anchor(
                    ve_mods,
                    candidate_keys=(missing_key,),
                    timeout_s=0.05,
                    turn1_task=hanging_task,
                ),
                timeout=1.0,
            )
            elapsed_timeout = time.monotonic() - t0
            assert timed_out_anchor is None
            assert 0.04 <= elapsed_timeout < 0.8
            assert not hanging_task.done()
        finally:
            hanging_task.cancel()
            await asyncio.gather(hanging_task, return_exceptions=True)

        return {
            "status": "PASS",
            "matched_hashed_keys": True,
            "skipped_terminal_and_superseded": True,
            "empty_key_guard_raised": empty_guard_raised,
            "turn1_early_done_exits_without_deadlock": True,
            "turn1_early_error_exits_without_deadlock": True,
            "explicit_timeout_returns_none": True,
        }
    finally:
        active_runs.pop(term_id, None)
        active_runs.pop(sup_id, None)
        active_runs.pop(live_id, None)


def _dry_run_check_continuation_lookup(
    ve_mods: _VeModules,
    model_id: str,
) -> dict[str, object]:
    """Verify `_lookup_continuation_tuple` on real `_RobinSessionState` hit and miss."""
    spec_cls = _get_attr(ve_mods.models, "GeminiModelSpec")
    from_pub = _get_attr(spec_cls, "from_public_id")
    store_fn = _get_attr(ve_mods.payload, "_robin_store_continuation")
    sess_cache = _get_attr(ve_mods.models, "_ROBIN_SESSION_STATE_CACHE")
    assert callable(from_pub) and callable(store_fn)
    assert isinstance(sess_cache, dict)

    spec_obj = from_pub(model_id)
    public_id = str(_get_attr(spec_obj, "public_id"))
    sid = f"dry_cont_{secrets.token_hex(4)}"
    cred_id = "cred_dry_cont"
    body: dict[str, object] = {
        "model": public_id,
        "stream": True,
        "session_id": sid,
        "user": sid,
    }
    base_messages: list[dict[str, object]] = [
        {"role": "system", "content": "You are a helpful assistant."},
        {"role": "user", "content": "First synthetic turn."},
        {"role": "assistant", "content": "First synthetic answer."},
    ]
    before_keys = set(sess_cache.keys())
    try:
        stored = store_fn(
            sid,
            base_messages,
            "c_dry_cont_01",
            "r_dry_cont_01",
            "rc_dry_cont_01",
            credential_id=cred_id,
            body=body,
            binding_state="committed",
        )
        assert stored is not None

        followup_messages: list[dict[str, object]] = [
            *base_messages,
            {"role": "user", "content": "Follow-up synthetic turn."},
        ]
        hit_tuple = _lookup_continuation_tuple(
            ve_mods, sid, followup_messages, cred_id, body=body
        )
        assert hit_tuple == ("c_dry_cont_01", "r_dry_cont_01", "rc_dry_cont_01"), (
            f"Unexpected continuation hit tuple: {hit_tuple!r}"
        )

        miss_sid = f"dry_miss_{secrets.token_hex(4)}"
        miss_body: dict[str, object] = {
            "model": public_id,
            "stream": True,
            "session_id": miss_sid,
            "user": miss_sid,
        }
        miss_messages: list[dict[str, object]] = [
            {"role": "user", "content": "Brand new session without prior turn."}
        ]
        miss_tuple = _lookup_continuation_tuple(
            ve_mods, miss_sid, miss_messages, cred_id, body=miss_body
        )
        assert miss_tuple == ("", "", ""), (
            f"Unexpected continuation miss tuple: {miss_tuple!r}"
        )
        return {
            "status": "PASS",
            "hit_unpacked": True,
            "miss_empty": True,
        }
    finally:
        for key in list(sess_cache.keys()):
            if key not in before_keys:
                sess_cache.pop(key, None)


async def _dry_run_check_scenario_1_to_3_isolation(
    ve_mods: _VeModules,
    tap: _LiveWireTap,
    tmp_dir: Path,
    model_id: str,
) -> dict[str, object]:
    """Verify failed Scenario 1 does not pollute history and Scenario 3 does not re-run it."""
    mod_globals = globals()
    orig_discover = mod_globals["_discover_live_client"]
    orig_run_turn = mod_globals["_run_chat_turn"]
    orig_s1 = mod_globals["_run_scenario_1"]

    spec_cls = _get_attr(ve_mods.models, "GeminiModelSpec")
    from_pub = _get_attr(spec_cls, "from_public_id")
    assert callable(from_pub)
    spec_obj = from_pub(model_id)
    public_id = str(_get_attr(spec_obj, "public_id"))

    captured_s1_turn2_msgs: list[dict[str, object]] = []

    def _stub_discover(
        _ve_mods: _VeModules, _model_id: str
    ) -> tuple[object, object, str, str]:
        return object(), spec_obj, public_id, "cred_dry_s1"

    async def _stub_run_chat_turn(
        _http_client: object,
        _spec_obj: object,
        _base_payload: dict[str, object],
        messages: list[dict[str, object]],
        *,
        label: str,
        timeout_s: float | None = None,
        metrics: _WireMetrics | None = None,
    ) -> dict[str, object]:
        _ = timeout_s, metrics
        if label == "scenario_1:turn1_tool_hop":
            return {
                "finish": "tool_calls",
                "content": "",
                "calls": {
                    0: {
                        "id": "call_dry_01",
                        "name": "list_dir",
                        "args": "{}",
                    }
                },
            }
        captured_s1_turn2_msgs.clear()
        captured_s1_turn2_msgs.extend(messages)
        # Keep a reference to the live list passed into Turn 2 to assert zero mutation
        captured_s1_turn2_list.append(messages)
        return {
            "finish": "tool_calls",
            "content": "",
            "calls": {
                0: {
                    "id": "call_dry_replayed",
                    "name": "list_dir",
                    "args": "{}",
                }
            },
        }

    captured_s1_turn2_list: list[list[dict[str, object]]] = []
    try:
        mod_globals["_discover_live_client"] = _stub_discover
        mod_globals["_run_chat_turn"] = _stub_run_chat_turn

        s1_res, carryover = await _run_scenario_1(
            ve_mods,
            tap,
            tmp_dir=tmp_dir / "dry_s1_isolation",
            model_id=model_id,
            timeout_s=None,
        )
        assert s1_res["status"] == "FAIL"
        assert s1_res.get("finish") == "tool_calls"
        assert isinstance(s1_res.get("calls"), dict) and s1_res["calls"]
        assert carryover is None
        assert captured_s1_turn2_list
        final_msgs = captured_s1_turn2_list[0]
        assert len(final_msgs) == len(captured_s1_turn2_msgs)
        assert final_msgs[-1].get("role") == "user", (
            "Failed Scenario 1 must not append an empty assistant message"
        )

        s1_rerun_count = [0]

        async def _counting_s1(*args: object, **kwargs: object) -> object:
            s1_rerun_count[0] += 1
            return await orig_s1(*args, **kwargs)

        mod_globals["_run_scenario_1"] = _counting_s1
        s3_res = await _run_scenario_3(
            ve_mods,
            tap,
            tmp_dir=tmp_dir / "dry_s3_isolation",
            model_id=model_id,
            timeout_s=None,
            carryover=carryover,
            prereq_failed_result=s1_res,
        )
        assert s3_res["status"] == "FAIL"
        assert s3_res.get("prereq_result") is s1_res
        assert s1_rerun_count[0] == 0, (
            "Scenario 3 must not re-run Scenario 1 when prereq_failed_result is passed"
        )
        return {
            "status": "PASS",
            "failed_s1_no_empty_assistant": True,
            "failed_s1_carryover_none": True,
            "s3_skipped_s1_rerun": True,
        }
    finally:
        mod_globals["_discover_live_client"] = orig_discover
        mod_globals["_run_chat_turn"] = orig_run_turn
        mod_globals["_run_scenario_1"] = orig_s1


async def _dry_run_check_turn_runner_and_turn1_reporting(
    ve_mods: _VeModules,
    tap: _LiveWireTap,
    tmp_dir: Path,
    model_id: str,
) -> dict[str, object]:
    """Verify timeout_s=None delegation, explicit timeout aclose, and Scenario 2 turn1 reporting."""
    mod_globals = globals()
    for removed_const in (
        "_DEFAULT_BUDGET_S",
        "_DEFAULT_ACTIVITY_IDLE_TIMEOUT_S",
        "_DEFAULT_HARD_CAP_S",
        "_DEFAULT_ACTIVE_RUN_WAIT_S",
    ):
        assert removed_const not in mod_globals, (
            f"Legacy timeout constant must be removed: {removed_const}"
        )

    default_args = _parse_args([])
    assert default_args.timeout is None, (
        f"Expected default --timeout to be None, got {default_args.timeout!r}"
    )
    assert not hasattr(default_args, "budget"), "Legacy --budget option must be removed"
    custom_args = _parse_args(["--timeout", "42.5"])
    assert custom_args.timeout == 42.5

    def _make_sse_chunk(text: str, *, finish: str = "") -> bytes:
        payload: dict[str, object] = {
            "choices": [
                {
                    "delta": {"content": text},
                    "finish_reason": finish or None,
                }
            ]
        }
        return f"data: {json.dumps(payload)}\n\n".encode("utf-8")

    class _FakeChatClient:
        def __init__(
            self,
            handler: Callable[
                [object, dict[str, object], list[dict[str, object]]],
                Awaitable[tuple[object, object]],
            ],
        ) -> None:
            self._handler = handler

        async def chat_stream(
            self,
            spec_obj: object,
            base_payload: dict[str, object],
            messages: list[dict[str, object]],
        ) -> tuple[object, object]:
            return await self._handler(spec_obj, base_payload, messages)

    # 1. timeout_s=None does not truncate slow multi-chunk streams
    async def _slow_complete_handler(
        _spec: object,
        _bp: dict[str, object],
        _msgs: list[dict[str, object]],
    ) -> tuple[object, object]:
        async def _gen() -> AsyncIterator[bytes]:
            for idx in range(5):
                await asyncio.sleep(0.03)
                yield _make_sse_chunk(f"P{idx}", finish="stop" if idx == 4 else "")

        return (_gen(), None)

    res_none = await _run_chat_turn(
        _FakeChatClient(_slow_complete_handler),
        object(),
        {},
        [],
        label="dry:timeout_none",
        timeout_s=None,
    )
    assert res_none["content"] == "P0P1P2P3P4" and res_none["finish"] == "stop"

    # 2. Explicit timeout_s raises TimeoutError and triggers aclose() on stream read & open
    stream_closed = False

    async def _stalled_stream_handler(
        _spec: object,
        _bp: dict[str, object],
        _msgs: list[dict[str, object]],
    ) -> tuple[object, object]:
        async def _gen() -> AsyncIterator[bytes]:
            nonlocal stream_closed
            try:
                yield _make_sse_chunk("PARTIAL")
                await asyncio.sleep(5.0)
            finally:
                stream_closed = True

        return (_gen(), None)

    t0 = time.monotonic()
    read_timed_out = False
    try:
        await _run_chat_turn(
            _FakeChatClient(_stalled_stream_handler),
            object(),
            {},
            [],
            label="dry:explicit_timeout_read",
            timeout_s=0.10,
        )
    except TimeoutError:
        read_timed_out = True
    assert read_timed_out and stream_closed and (time.monotonic() - t0) < 0.8

    async def _stalled_open_handler(
        _spec: object,
        _bp: dict[str, object],
        _msgs: list[dict[str, object]],
    ) -> tuple[object, object]:
        await asyncio.sleep(5.0)
        return (None, None)

    t1 = time.monotonic()
    open_timed_out = False
    try:
        await _run_chat_turn(
            _FakeChatClient(_stalled_open_handler),
            object(),
            {},
            [],
            label="dry:explicit_timeout_open",
            timeout_s=0.08,
        )
    except TimeoutError:
        open_timed_out = True
    assert open_timed_out and (time.monotonic() - t1) < 0.8

    # 3. Scenario 2 real execution paths for timeout_s=None and turn1_status/turn1_error
    spec_cls = _get_attr(ve_mods.models, "GeminiModelSpec")
    from_pub = _get_attr(spec_cls, "from_public_id")
    assert callable(from_pub)
    spec_obj = from_pub(model_id)
    public_id = str(_get_attr(spec_obj, "public_id"))

    orig_discover = mod_globals["_discover_live_client"]
    orig_wait_anchor = mod_globals["_wait_for_active_run_anchor"]
    try:
        # 3a. Anchor miss with timeout_s=None passes anchor_timeout=None and turn1_task, cancels turn1 cleanly
        s2a_turn1_closed = False
        s2a_anchor_timeouts: list[float | None] = []
        s2a_anchor_tasks: list[asyncio.Task[dict[str, object]] | None] = []

        async def _s2a_handler(
            _spec: object,
            _bp: dict[str, object],
            _msgs: list[dict[str, object]],
        ) -> tuple[object, object]:
            async def _gen() -> AsyncIterator[bytes]:
                nonlocal s2a_turn1_closed
                try:
                    yield _make_sse_chunk("WAIT")
                    await asyncio.sleep(5.0)
                finally:
                    s2a_turn1_closed = True

            return (_gen(), None)

        s2a_client = _FakeChatClient(_s2a_handler)

        def _s2a_discover(
            _ve_mods: _VeModules, _model_id: str
        ) -> tuple[object, object, str, str]:
            return s2a_client, spec_obj, public_id, "cred_dry_s2a"

        async def _s2a_wait_anchor(
            _ve_mods: _VeModules,
            *,
            candidate_keys: Sequence[object] = (),
            session_id: str = "",
            timeout_s: float | None = None,
            turn1_task: asyncio.Task[dict[str, object]] | None = None,
        ) -> tuple[str, str] | None:
            _ = candidate_keys, session_id
            s2a_anchor_timeouts.append(timeout_s)
            s2a_anchor_tasks.append(turn1_task)
            await asyncio.sleep(0.02)
            return None

        mod_globals["_discover_live_client"] = _s2a_discover
        mod_globals["_wait_for_active_run_anchor"] = _s2a_wait_anchor
        res_s2a = await _run_scenario_2(
            ve_mods,
            tap,
            tmp_dir=tmp_dir / "dry_s2_anchor_timeout",
            model_id=model_id,
            timeout_s=None,
        )
        assert s2a_anchor_timeouts == [None]
        assert len(s2a_anchor_tasks) == 1 and s2a_anchor_tasks[0] is not None
        assert res_s2a["status"] == "FAIL"
        assert res_s2a["turn1_status"] == "CANCELLED"
        assert res_s2a["turn1_error"] == ""
        assert s2a_turn1_closed

        # 3b. turn1_task fails early before res2 completes
        s2b_failed_ev = asyncio.Event()

        async def _s2b_handler(
            _spec: object,
            _bp: dict[str, object],
            msgs: list[dict[str, object]],
        ) -> tuple[object, object]:
            if len(msgs) <= 2:
                s2b_failed_ev.set()
                raise RuntimeError("turn1_early_boom")

            async def _gen2() -> AsyncIterator[bytes]:
                yield _make_sse_chunk("STEER_OK", finish="stop")

            return (_gen2(), None)

        s2b_client = _FakeChatClient(_s2b_handler)

        def _s2b_discover(
            _ve_mods: _VeModules, _model_id: str
        ) -> tuple[object, object, str, str]:
            return s2b_client, spec_obj, public_id, "cred_dry_s2b"

        async def _s2b_wait_anchor(
            _ve_mods: _VeModules,
            *,
            candidate_keys: Sequence[object] = (),
            session_id: str = "",
            timeout_s: float | None = None,
            turn1_task: asyncio.Task[dict[str, object]] | None = None,
        ) -> tuple[str, str] | None:
            _ = candidate_keys, session_id, timeout_s, turn1_task
            await s2b_failed_ev.wait()
            return "c_dry_s2b", "r_dry_s2b"

        mod_globals["_discover_live_client"] = _s2b_discover
        mod_globals["_wait_for_active_run_anchor"] = _s2b_wait_anchor
        res_s2b = await _run_scenario_2(
            ve_mods,
            tap,
            tmp_dir=tmp_dir / "dry_s2_turn1_early_fail",
            model_id=model_id,
            timeout_s=None,
        )
        assert res_s2b["turn1_status"] == "ERROR"
        assert "RuntimeError: turn1_early_boom" in str(res_s2b["turn1_error"])

        # 3c. turn1_task fails while awaited after res2 completes
        s2c_res2_done_ev = asyncio.Event()

        async def _s2c_handler(
            _spec: object,
            _bp: dict[str, object],
            msgs: list[dict[str, object]],
        ) -> tuple[object, object]:
            if len(msgs) <= 2:

                async def _gen1() -> AsyncIterator[bytes]:
                    yield _make_sse_chunk("T1_PART")
                    await s2c_res2_done_ev.wait()
                    raise RuntimeError("turn1_wait_boom")

                return (_gen1(), None)

            async def _gen2() -> AsyncIterator[bytes]:
                yield _make_sse_chunk("STEER_DONE", finish="stop")
                s2c_res2_done_ev.set()

            return (_gen2(), None)

        s2c_client = _FakeChatClient(_s2c_handler)

        def _s2c_discover(
            _ve_mods: _VeModules, _model_id: str
        ) -> tuple[object, object, str, str]:
            return s2c_client, spec_obj, public_id, "cred_dry_s2c"

        async def _s2c_wait_anchor(
            _ve_mods: _VeModules,
            *,
            candidate_keys: Sequence[object] = (),
            session_id: str = "",
            timeout_s: float | None = None,
            turn1_task: asyncio.Task[dict[str, object]] | None = None,
        ) -> tuple[str, str] | None:
            _ = candidate_keys, session_id, timeout_s, turn1_task
            return "c_dry_s2c", "r_dry_s2c"

        mod_globals["_discover_live_client"] = _s2c_discover
        mod_globals["_wait_for_active_run_anchor"] = _s2c_wait_anchor
        res_s2c = await _run_scenario_2(
            ve_mods,
            tap,
            tmp_dir=tmp_dir / "dry_s2_turn1_wait_fail",
            model_id=model_id,
            timeout_s=None,
        )
        assert res_s2c["turn1_status"] == "ERROR"
        assert "RuntimeError: turn1_wait_boom" in str(res_s2c["turn1_error"])

        # 3d. res2 raises exception caught by outer except; turn1_task cancelled and reported
        s2d_turn1_started_ev = asyncio.Event()
        s2d_turn1_closed = False

        async def _s2d_handler(
            _spec: object,
            _bp: dict[str, object],
            msgs: list[dict[str, object]],
        ) -> tuple[object, object]:
            if len(msgs) <= 2:

                async def _gen1() -> AsyncIterator[bytes]:
                    nonlocal s2d_turn1_closed
                    try:
                        s2d_turn1_started_ev.set()
                        yield _make_sse_chunk("T1_RUN")
                        await asyncio.sleep(5.0)
                    finally:
                        s2d_turn1_closed = True

                return (_gen1(), None)

            await s2d_turn1_started_ev.wait()
            raise RuntimeError("res2_outer_boom")

        s2d_client = _FakeChatClient(_s2d_handler)

        def _s2d_discover(
            _ve_mods: _VeModules, _model_id: str
        ) -> tuple[object, object, str, str]:
            return s2d_client, spec_obj, public_id, "cred_dry_s2d"

        mod_globals["_discover_live_client"] = _s2d_discover
        mod_globals["_wait_for_active_run_anchor"] = _s2c_wait_anchor
        res_s2d = await _run_scenario_2(
            ve_mods,
            tap,
            tmp_dir=tmp_dir / "dry_s2_res2_outer_exc",
            model_id=model_id,
            timeout_s=None,
        )
        assert res_s2d["status"] == "ERROR"
        assert "res2_outer_boom" in str(res_s2d["error"])
        assert res_s2d["turn1_status"] == "CANCELLED"
        assert res_s2d["turn1_error"] == ""
        assert s2d_turn1_closed

        # 3e. Normal completion reports turn1_status=OK and empty turn1_error
        async def _s2e_handler(
            _spec: object,
            _bp: dict[str, object],
            msgs: list[dict[str, object]],
        ) -> tuple[object, object]:
            if len(msgs) <= 2:

                async def _gen1() -> AsyncIterator[bytes]:
                    await asyncio.sleep(0.02)
                    yield _make_sse_chunk("T1_OK", finish="stop")

                return (_gen1(), None)

            async def _gen2() -> AsyncIterator[bytes]:
                yield _make_sse_chunk("T2_OK", finish="stop")

            return (_gen2(), None)

        s2e_client = _FakeChatClient(_s2e_handler)

        def _s2e_discover(
            _ve_mods: _VeModules, _model_id: str
        ) -> tuple[object, object, str, str]:
            return s2e_client, spec_obj, public_id, "cred_dry_s2e"

        mod_globals["_discover_live_client"] = _s2e_discover
        mod_globals["_wait_for_active_run_anchor"] = _s2c_wait_anchor
        res_s2e = await _run_scenario_2(
            ve_mods,
            tap,
            tmp_dir=tmp_dir / "dry_s2_normal_ok",
            model_id=model_id,
            timeout_s=None,
        )
        assert res_s2e["turn1_status"] == "OK"
        assert res_s2e["turn1_error"] == ""

        # 3f. Real _wait_for_active_run_anchor with timeout_s=None exits promptly when turn1 fails without anchor
        async def _s2f_handler(
            _spec: object,
            _bp: dict[str, object],
            _msgs: list[dict[str, object]],
        ) -> tuple[object, object]:
            await asyncio.sleep(0.02)
            raise RuntimeError("turn1_no_anchor_boom")

        s2f_client = _FakeChatClient(_s2f_handler)

        def _s2f_discover(
            _ve_mods: _VeModules, _model_id: str
        ) -> tuple[object, object, str, str]:
            return s2f_client, spec_obj, public_id, "cred_dry_s2f"

        mod_globals["_discover_live_client"] = _s2f_discover
        mod_globals["_wait_for_active_run_anchor"] = orig_wait_anchor
        res_s2f = await asyncio.wait_for(
            _run_scenario_2(
                ve_mods,
                tap,
                tmp_dir=tmp_dir / "dry_s2_real_anchor_turn1_fail",
                model_id=model_id,
                timeout_s=None,
            ),
            timeout=1.0,
        )
        assert res_s2f["status"] == "FAIL"
        assert res_s2f["turn1_status"] == "ERROR"
        assert "RuntimeError: turn1_no_anchor_boom" in str(res_s2f["turn1_error"])
    finally:
        mod_globals["_discover_live_client"] = orig_discover
        mod_globals["_wait_for_active_run_anchor"] = orig_wait_anchor

    return {
        "status": "PASS",
        "cases": {
            "legacy_timeout_constants_removed": True,
            "cli_timeout_default_none": True,
            "timeout_none_no_truncation": True,
            "explicit_timeout_raises_and_acloses": True,
            "scenario_2_anchor_timeout_cancel_with_none": True,
            "scenario_2_turn1_early_failure": True,
            "scenario_2_turn1_wait_failure": True,
            "scenario_2_res2_outer_exception": True,
            "scenario_2_turn1_normal_ok": True,
            "scenario_2_real_anchor_exits_on_turn1_failure": True,
        },
    }


async def _dry_run_check_scenario_2_steer_delta(
    ve_mods: _VeModules,
    tap: _LiveWireTap,
    tmp_dir: Path,
    model_id: str,
) -> dict[str, object]:
    """Verify no-assistant Scenario 2 delta extraction and f46.f4 wire decode."""
    spec_cls = _get_attr(ve_mods.models, "GeminiModelSpec")
    from_pub = _get_attr(spec_cls, "from_public_id")
    base_payload_fn = _get_attr(ve_mods.actor, "_gemini_base_payload")
    active_runs = _get_attr(ve_mods.models, "_ROBIN_ACTIVE_RUNS")
    run_cls = _get_attr(ve_mods.projectors, "_RobinRunState")
    mux_cls = _get_attr(ve_mods.h2_mux, "_RobinHTTP2Mux")
    resp_cls = _get_attr(ve_mods.h2_mux, "_RobinHTTP2Response")
    build_pq_frames = _get_attr(ve_mods.payload, "_robin_build_process_query_frames")
    assert (
        callable(from_pub)
        and callable(base_payload_fn)
        and callable(run_cls)
        and callable(resp_cls)
        and callable(build_pq_frames)
    )
    assert isinstance(active_runs, dict)

    case_dir = tmp_dir / "dry_s2_steer_delta"
    probe_pngs = _generate_distinct_token_pngs(case_dir, count=2, prefix="dry_s2")
    spec_obj = from_pub(model_id)
    public_id = str(_get_attr(spec_obj, "public_id"))
    sid = f"dry_s2_delta_{secrets.token_hex(4)}"
    cred_id = "cred_dry_s2_delta"
    body: dict[str, object] = {
        "model": public_id,
        "stream": True,
        "session_id": sid,
        "user": sid,
    }
    turn1_prompt = (
        "请详细撰写一篇不少于 12 个章节的分布式系统一致性算法综述，"
        "逐章展开每个协议的推导细节与工程实现权衡。"
    )
    expected_turn2_text = (
        "停止上面的综述写作。请直接读取这两张图片中的 6 位字母数字验证码，"
        "原样输出这两个验证码即可。"
    )
    turn1_messages: list[dict[str, object]] = [
        {"role": "system", "content": "You are a helpful assistant."},
        {"role": "user", "content": turn1_prompt},
    ]
    bp1 = base_payload_fn(spec_obj, body, turn1_messages, credential_id=cred_id)
    assert isinstance(bp1, dict)
    skey = str(bp1.get("_ve_session_key") or "")
    bkey = str(bp1.get("_ve_boot_key") or "")
    csid = str(bp1.get("_ve_session_id") or "")
    assert skey or bkey or csid

    run_id = f"dry_s2_run_{secrets.token_hex(4)}"
    active_run = run_cls(
        run_id=run_id,
        session_key=skey,
        client_session_id=csid,
        principal_id=cred_id,
        boot_key=bkey,
        conversation_id="c_dry_s2_delta_01",
        request_id="r_dry_s2_delta_01",
        initial_messages=list(turn1_messages),
    )

    async def _fake_open_stream(
        _mux_self: object,
        _path: str,
        _headers: object,
        _payload: bytes = b"",
        **_kwargs: object,
    ) -> object:
        return resp_cls(200, {}, None, None, None, 21)

    class _DummyMux:
        def __init__(self) -> None:
            self.streams: dict[int, object] = {}

    tap.restore()
    orig_open_stream = _get_attr(mux_cls, "open_stream")
    probe_tap: _LiveWireTap | None = None
    try:
        active_runs[run_id] = active_run
        steer_messages = list(turn1_messages)
        steer_messages.append(
            {
                "role": "user",
                "content": [
                    {"type": "text", "text": expected_turn2_text},
                    {
                        "type": "image_url",
                        "image_url": {"url": _png_to_data_url(probe_pngs[0][1])},
                    },
                    {
                        "type": "image_url",
                        "image_url": {"url": _png_to_data_url(probe_pngs[1][1])},
                    },
                ],
            }
        )
        bp2 = base_payload_fn(spec_obj, body, steer_messages, credential_id=cred_id)
        assert isinstance(bp2, dict)
        req_kind = bp2.get("_ve_request_kind")
        req_kind_name = str(getattr(req_kind, "name", req_kind) or "")
        assert req_kind_name == "CONCURRENT_MID_TURN_STEER", (
            f"Expected CONCURRENT_MID_TURN_STEER, got {req_kind!r}"
        )
        query_text_bp2 = str(bp2.get("_ve_query_text") or "")
        assert query_text_bp2.strip() == expected_turn2_text, (
            f"Unexpected bp2 query_text: {query_text_bp2!r}"
        )
        raw_atts = bp2.get("_ve_robin_attachments")
        assert isinstance(raw_atts, list) and len(raw_atts) == 2, (
            f"Expected 2 attachments in bp2, got {raw_atts!r}"
        )

        uploaded_atts: list[object] = []
        for idx, sp in enumerate(raw_atts, start=1):
            assert is_dataclass(sp) and not isinstance(sp, type)
            uploaded_atts.append(
                replace(
                    sp,
                    blob_id=f"/contrib_service/ttl_1d/selftest_blob_{idx:04d}",
                )
            )

        steer_frames_raw = build_pq_frames(
            query_text_bp2,
            conversation_id=str(bp2.get("_ve_robin_conv_id") or "c_dry_s2_delta_01"),
            device_id="dev_dry_s2_delta",
            steer_active_request_id=str(
                bp2.get("_ve_robin_steer_active_req_id") or "r_dry_s2_delta_01"
            ),
            attachments=uploaded_atts,
        )
        assert isinstance(steer_frames_raw, list) and len(steer_frames_raw) == 4
        steer_wire_gzip = b"".join(
            _pack_grpc_frame(bytes(f), compressed=True) for f in steer_frames_raw
        )

        _set_attr(mux_cls, "open_stream", _fake_open_stream)
        probe_tap = _LiveWireTap(ve_mods, tap.debug_dir)
        probe_tap.install()
        metrics = _WireMetrics()
        probe_tap.set_metrics(metrics)

        open_fn = _get_attr(mux_cls, "open_stream")
        assert callable(open_fn)
        coro_open = open_fn(
            _DummyMux(),
            "/robin.RobinService/ProcessQuery",
            {},
            steer_wire_gzip,
        )
        assert isinstance(coro_open, Awaitable)
        await coro_open

        assert len(metrics.steer_frames) == 1
        obs = metrics.steer_frames[0]
        assert obs.has_f46 and obs.has_f46_f4 and not obs.has_continuation_f4
        assert obs.query_text.strip() == expected_turn2_text
        assert "分布式系统一致性算法综述" not in obs.query_text
        assert obs.attachment_count == 2

        return {
            "status": "PASS",
            "request_kind": req_kind_name,
            "bp2_attachment_count": len(raw_atts),
            "wire_attachment_count": obs.attachment_count,
            "wire_query_matches_turn2_only": True,
            "turn1_excluded_from_wire_query": True,
        }
    finally:
        active_runs.pop(run_id, None)
        if probe_tap is not None:
            probe_tap.set_metrics(None)
            probe_tap.restore()
        _set_attr(mux_cls, "open_stream", orig_open_stream)
        tap.install()


async def _run_dry_run(
    ve_mods: _VeModules,
    tap: _LiveWireTap,
    iso_env: dict[str, str],
    tmp_dir: Path,
    args: argparse.Namespace,
) -> dict[str, object]:
    """Offline self-check: zero network calls, zero file leaks."""
    assert os.environ.get("VE_USER_TOOL_RELAY_ENABLED") == "0"
    assert os.environ.get("_VE_TESTING_DISABLE_DEBUG_SYMLINK") == "1"
    leaked_relay_vars = [
        k
        for k in os.environ
        if (k.startswith("VE_USER_TOOL_RELAY_") and k != "VE_USER_TOOL_RELAY_ENABLED")
        or k.startswith("VE_RELAY_OAUTH_")
    ]
    assert not leaked_relay_vars, f"Leaked relay env vars: {leaked_relay_vars!r}"
    assert Path(iso_env["VE_GEMINI_STATE_DB"]).parent == tmp_dir
    assert Path(iso_env["VE_ROBIN_SESSION_CACHE_FILE"]).parent == tmp_dir

    png_dir = tmp_dir / "dry_run_pngs"
    probe_pngs = _generate_distinct_token_pngs(png_dir, count=2, prefix="dry_probe")
    assert len(probe_pngs) == 2
    tok_a, path_a = probe_pngs[0]
    tok_b, path_b = probe_pngs[1]
    assert len(tok_a) == _TOKEN_LENGTH and len(tok_b) == _TOKEN_LENGTH
    assert tok_a != tok_b
    bytes_a = path_a.read_bytes()
    bytes_b = path_b.read_bytes()
    assert (
        bytes_a.startswith(_PNG_SIGNATURE)
        and b"IHDR" in bytes_a
        and b"IDAT" in bytes_a
        and b"IEND" in bytes_a
    )
    assert (
        bytes_b.startswith(_PNG_SIGNATURE)
        and b"IHDR" in bytes_b
        and b"IDAT" in bytes_b
        and b"IEND" in bytes_b
    )
    assert bytes_a != bytes_b

    argv_4a, env_4a, _ = _build_4a_matrix_command(tmp_dir)
    assert MATRIX_HARNESS_PATH.is_file(), f"Missing {MATRIX_HARNESS_PATH}"
    assert "--case" in argv_4a and "G9-1" in argv_4a
    assert "--group" in argv_4a and "G11" in argv_4a
    assert env_4a.get("VE_USER_TOOL_RELAY_ENABLED") == "0"
    assert env_4a.get("_VE_TESTING_DISABLE_DEBUG_SYMLINK") == "1"

    model_id = str(args.model)
    wire_tap_check = await _dry_run_check_live_wire_tap(ve_mods, tap)
    anchor_check = await _dry_run_check_active_run_anchor(ve_mods, model_id)
    continuation_check = _dry_run_check_continuation_lookup(ve_mods, model_id)
    s1_to_s3_check = await _dry_run_check_scenario_1_to_3_isolation(
        ve_mods, tap, tmp_dir, model_id
    )
    turn_runner_check = await _dry_run_check_turn_runner_and_turn1_reporting(
        ve_mods, tap, tmp_dir, model_id
    )
    assert turn_runner_check["status"] == "PASS", (
        f"Turn runner & turn1 reporting check failed: {turn_runner_check!r}"
    )
    s2_delta_check = await _dry_run_check_scenario_2_steer_delta(
        ve_mods, tap, tmp_dir, model_id
    )
    assert s2_delta_check["status"] == "PASS", (
        f"Scenario 2 steer delta check failed: {s2_delta_check!r}"
    )

    check_4b = await _check_4b_relay_tools_list(ve_mods, strict_require_filter=True)
    assert check_4b["status"] == "PASS", f"4b check failed in dry-run: {check_4b!r}"

    selected = ["1", "2", "3", "4"] if args.scenario == "all" else [str(args.scenario)]
    return {
        "mode": "dry_run",
        "status": "PASS",
        "model": model_id,
        "selected_scenarios": selected,
        "enable_live_relay_routing": bool(args.enable_live_relay_routing),
        "isolation": {
            "VE_USER_TOOL_RELAY_ENABLED": iso_env["VE_USER_TOOL_RELAY_ENABLED"],
            "VE_RELAY_PEER_ENABLED": iso_env["VE_RELAY_PEER_ENABLED"],
            "_VE_TESTING_DISABLE_DEBUG_SYMLINK": iso_env[
                "_VE_TESTING_DISABLE_DEBUG_SYMLINK"
            ],
            "state_db_in_tmp_dir": Path(iso_env["VE_GEMINI_STATE_DB"]).parent
            == tmp_dir,
            "session_cache_in_tmp_dir": Path(
                iso_env["VE_ROBIN_SESSION_CACHE_FILE"]
            ).parent
            == tmp_dir,
            "leaked_relay_env_vars": leaked_relay_vars,
        },
        "anti_spoof_png_check": {
            "count": 2,
            "tokens_distinct": tok_a != tok_b,
            "token_length": _TOKEN_LENGTH,
            "png_sizes_bytes": [len(bytes_a), len(bytes_b)],
        },
        "real_path_self_checks": {
            "live_wire_tap": wire_tap_check,
            "active_run_anchor": anchor_check,
            "continuation_lookup": continuation_check,
            "scenario_1_to_3_isolation": s1_to_s3_check,
            "turn_runner_and_turn1_reporting": turn_runner_check,
            "scenario_2_steer_delta": s2_delta_check,
        },
        "scenarios": {
            "1_inflight_tool_hop_steer_2img": {
                "status": "DRY_RUN_READY",
                "checks": [
                    "zero_abort_generation",
                    "steer_window_ert_open_calls_eq_0",
                    "ert_open_calls_ge_1",
                    "f46_f4_with_2_attachments",
                    "tokens_2_of_2",
                    "zero_http_409",
                ],
            },
            "2_no_pending_ert_steer_2img": {
                "status": "DRY_RUN_READY",
                "checks": [
                    "zero_abort_generation",
                    "f46_f4_without_pending_ert",
                    "tokens_2_of_2",
                    "zero_http_409",
                ],
            },
            "3_post_steer_normal_followup": {
                "status": "DRY_RUN_READY",
                "checks": [
                    "normal_continuation_f4",
                    "zero_resent_attachments",
                    "tokens_2_of_2",
                    "zero_http_409",
                ],
            },
            "4_read_image_regression": {
                "status": "DRY_RUN_READY",
                "4a_matrix_ert_regression": {
                    "status": "DRY_RUN_READY",
                    "command_assembled": argv_4a,
                    "matrix_script_exists": MATRIX_HARNESS_PATH.is_file(),
                },
                "4b_relay_tools_list_excludes_read_image": check_4b,
                "4c_live_relay_ert_routing": {
                    "status": "PENDING",
                    "opt_in_flag": "--enable-live-relay-routing",
                    "enabled": bool(args.enable_live_relay_routing),
                },
            },
        },
    }


def _write_json_report(path_str: str, report: dict[str, object]) -> None:
    if not path_str:
        return
    dest = Path(path_str)
    dest.parent.mkdir(parents=True, exist_ok=True)
    dest.write_text(
        json.dumps(report, ensure_ascii=False, indent=2) + "\n",
        encoding="utf-8",
    )


async def _run_harness(args: argparse.Namespace) -> int:
    tmp_dir = Path(tempfile.mkdtemp(prefix="ve_steer_f46_harness_"))
    ve_mods: _VeModules | None = None
    tap: _LiveWireTap | None = None
    mux_cls: object = None

    try:
        iso_env = _configure_isolation_env(tmp_dir)
        ve_mods = _load_ve_modules()
        mux_cls = _get_attr(ve_mods.h2_mux, "_RobinHTTP2Mux")
        debug_dir = tmp_dir / "debug_logs"
        tap = _LiveWireTap(ve_mods, debug_dir)

        try:
            tap.install()
            try:
                if args.dry_run:
                    report = await _run_dry_run(ve_mods, tap, iso_env, tmp_dir, args)
                    _write_json_report(str(args.output_json or ""), report)
                    print(json.dumps(report, ensure_ascii=False, indent=2))
                    return 0

                selected = (
                    ["1", "2", "3", "4"]
                    if args.scenario == "all"
                    else [str(args.scenario)]
                )
                scenarios_out: dict[str, object] = {}
                carryover: _SteeredSessionCarryover | None = None
                s1_failed_result: dict[str, object] | None = None

                timeout_s: float | None = (
                    float(args.timeout) if args.timeout is not None else None
                )
                if "1" in selected:
                    s1_res, carryover = await _run_scenario_1(
                        ve_mods,
                        tap,
                        tmp_dir=tmp_dir,
                        model_id=str(args.model),
                        timeout_s=timeout_s,
                    )
                    scenarios_out["1_inflight_tool_hop_steer_2img"] = s1_res
                    if s1_res.get("status") != "PASS":
                        s1_failed_result = s1_res

                if "2" in selected:
                    scenarios_out[
                        "2_no_pending_ert_steer_2img"
                    ] = await _run_scenario_2(
                        ve_mods,
                        tap,
                        tmp_dir=tmp_dir,
                        model_id=str(args.model),
                        timeout_s=timeout_s,
                    )

                if "3" in selected:
                    scenarios_out[
                        "3_post_steer_normal_followup"
                    ] = await _run_scenario_3(
                        ve_mods,
                        tap,
                        tmp_dir=tmp_dir,
                        model_id=str(args.model),
                        timeout_s=timeout_s,
                        carryover=carryover,
                        prereq_failed_result=s1_failed_result,
                    )

                if "4" in selected:
                    scenarios_out["4_read_image_regression"] = await _run_scenario_4(
                        ve_mods,
                        tap,
                        tmp_dir=tmp_dir,
                        model_id=str(args.model),
                        timeout_s=timeout_s,
                        enable_live_relay_routing=bool(args.enable_live_relay_routing),
                    )

                statuses = [
                    str(v.get("status") or "")
                    for v in scenarios_out.values()
                    if isinstance(v, Mapping)
                ]
                has_failure = any(s in ("FAIL", "ERROR") for s in statuses)
                live_report: dict[str, object] = {
                    "mode": "live",
                    "status": "FAIL" if has_failure else "PASS",
                    "model": str(args.model),
                    "selected_scenarios": selected,
                    "enable_live_relay_routing": bool(args.enable_live_relay_routing),
                    "scenarios": scenarios_out,
                }
                _write_json_report(str(args.output_json or ""), live_report)
                print(json.dumps(live_report, ensure_ascii=False, indent=2))
                return 1 if has_failure else 0
            finally:
                # Step 1: shutdown all Robin async streams, tasks, and sessions
                try:
                    shutdown_fn = _get_attr(
                        ve_mods.state, "_robin_shutdown_close_all_async"
                    )
                    assert callable(shutdown_fn)
                    coro = shutdown_fn()
                    assert isinstance(coro, Awaitable)
                    await coro
                finally:
                    aclose_live = getattr(mux_cls, "aclose_all_live", None)
                    if callable(aclose_live):
                        coro_mux = aclose_live()
                        assert isinstance(coro_mux, Awaitable)
                        await coro_mux
                    else:
                        close_live = _get_attr(mux_cls, "close_all_live_nowait")
                        assert callable(close_live)
                        close_live()
        finally:
            # Step 2: restore all patches and _GEMINI_DEBUG_DIR_PATH
            tap.restore()
            if args.dry_run:
                assert _get_attr(mux_cls, "open_stream") is tap.orig_open_stream
                assert _get_attr(mux_cls, "send_data") is tap.orig_send_data
                assert (
                    _get_attr(ve_mods.auth, "_robin_call_process_file")
                    is tap.orig_process_file
                )
                assert (
                    _get_attr(ve_mods.flight_recorder, "_GEMINI_DEBUG_DIR_PATH")
                    == tap.orig_debug_dir
                )
    finally:
        # Step 3: remove isolated tmp_dir cleanly
        if args.keep_tmp:
            print(f"# kept temporary directory: {tmp_dir}", file=sys.stderr)
        else:
            shutil.rmtree(tmp_dir, ignore_errors=True)


def _parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description=(
            "Isolated live & offline dry-run harness for Robin f46.f4 concurrent "
            "Steer and read_image ERT regression."
        )
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Run offline self-checks with zero network requests and zero file leaks.",
    )
    parser.add_argument(
        "--scenario",
        choices=("all", "1", "2", "3", "4"),
        default="all",
        help="Scenario to run (default: all).",
    )
    parser.add_argument(
        "--output-json",
        default="",
        help="Optional path to write the structured JSON report.",
    )
    parser.add_argument(
        "--enable-live-relay-routing",
        action="store_true",
        help=(
            "Opt-in flag to execute scenario 4c live relay ERT routing probe "
            "(default: 4c is recorded as PENDING)."
        ),
    )
    parser.add_argument(
        "--model",
        default=_DEFAULT_MODEL,
        help=f"Target Robin model ID (default: {_DEFAULT_MODEL}).",
    )
    parser.add_argument(
        "--timeout",
        type=float,
        default=None,
        help=(
            "Optional per-turn timeout override in seconds "
            "(default: None, delegating timeouts to production)."
        ),
    )
    parser.add_argument(
        "--keep-tmp",
        action="store_true",
        help="Preserve the isolated temporary directory after exit for debugging.",
    )
    return parser.parse_args(argv)


def main(argv: Sequence[str] | None = None) -> int:
    args = _parse_args(argv)
    return asyncio.run(_run_harness(args))


if __name__ == "__main__":
    raise SystemExit(main())

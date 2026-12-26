#!/usr/bin/env python3
"""Live new-session harness verifying Gemini Robin tool-based image reading.

Drives the production path in-process (`GeminiHTTPClient.chat_stream` ->
`_RobinRunActor` -> `_RobinHTTP2Mux` -> `ExecuteRemoteTools` + `upload/`) with
isolated temporary state and debug directories, asserting:

  P1  `read_image` is invoked via the real tool flow, all RobinService RPCs run
      over `_RobinHTTP2Mux`, and `ProcessFile` is never called (`count == 0`);
  P2  outbound `ExecuteRemoteTools` `FunctionResponse` carries `f4` attachment
      metadata without `cache_key`, keeps internal keys and base64 out of `f3`,
      aligns `f3["content"]` with `f4[0].f2` for `view_file`, records
      `ert_image_upload` (`ert_attached_count >= 1`), and exhibits zero
      unhealthy/partial-timeout wakeup reconnects or `REMOTE_TOOL_TIMEOUT`;
  P3  the model visually confirms pixel content (matching a dynamically
      generated anti-spoof token in default mode, or describing the supplied
      local raster image in `--image` mode) without emitting `CANNOT_SEE_PIXELS`.

Usage:
    .venv/bin/python -B -P test/gemini_read_image_harness.py
    .venv/bin/python -B -P test/gemini_read_image_harness.py --image <path>
"""

from __future__ import annotations

import argparse
import asyncio
import base64
import gzip
import json
import os
import re
import secrets
import shutil
import struct
import sys
import tempfile
import time
import traceback
import zlib
from collections.abc import Awaitable, Callable, Iterator
from pathlib import Path
from typing import Any

REPO_ROOT = Path(__file__).resolve().parents[1]

_TOKEN_ALPHABET = "34679ACDEFGHJKMNPQRTWXY"
_TOKEN_LENGTH = 6
_REFUSAL_MARKER = "CANNOT_SEE_PIXELS"
_INTERNAL_F3_KEYS: tuple[str, ...] = (
    "_ve_mcp_images",
    "_robin_ert_attachments",
    "_robin_image_upload_note",
)
_BAD_WAKEUP_REASONS: tuple[str, ...] = (
    "ert_transport_unhealthy",
    "ert_partial_frame_timeout",
    "ert_ping_failed",
)
_NATURAL_REFUSAL_PHRASES: tuple[str, ...] = (
    "无法看到图片",
    "看不到图片",
    "无法查看图片",
    "看不到图像",
    "无法识别图片内容",
    "cannot see the image",
    "can't see the image",
    "cannot view the image",
    "unable to view the image",
    "unable to see the image",
    "do not have access to the image",
    "don't have access to the image",
)


def _strip_tool_prefix(name: str) -> str:
    for prefix in ("client:", "dsh:", "veh:", "client/", "dsh/", "veh/"):
        if name.startswith(prefix):
            return name[len(prefix) :]
    return name


_EXT_TO_MIME: dict[str, str] = {
    ".png": "image/png",
    ".jpg": "image/jpeg",
    ".jpeg": "image/jpeg",
    ".webp": "image/webp",
    ".gif": "image/gif",
}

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


def _configure_isolation_env(tmp_dir: Path) -> None:
    """Redirect debug/state outputs into `tmp_dir` before importing `voice_edge`."""
    os.environ["VE_GEMINI_LOG_DEBUG"] = "1"
    os.environ["_VE_TESTING_DISABLE_DEBUG_SYMLINK"] = "1"
    os.environ["VE_GEMINI_STATE_DB"] = str(tmp_dir / "state.sqlite3")
    os.environ["VE_ROBIN_SESSION_CACHE_FILE"] = str(tmp_dir / "robin_sessions.json")
    repo_str = str(REPO_ROOT)
    if not sys.path or sys.path[0] != repo_str:
        sys.path.insert(0, repo_str)


def _png_chunk(chunk_type: bytes, data: bytes) -> bytes:
    crc = zlib.crc32(chunk_type + data) & 0xFFFFFFFF
    return struct.pack(">I", len(data)) + chunk_type + data + struct.pack(">I", crc)


def _render_token_png(token: str, dest: Path) -> Path:
    """Render a high-contrast RGB PNG with a vivid crimson border and large 5x7 token."""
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
    frame_rgb = (220, 32, 32)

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
        b"\x89PNG\r\n\x1a\n"
        + _png_chunk(b"IHDR", ihdr)
        + _png_chunk(b"IDAT", zlib.compress(raw_scanlines, level=6))
        + _png_chunk(b"IEND", b"")
    )
    dest.write_bytes(png_bytes)
    return dest


def _prepare_target_image(
    tmp_dir: Path, image_arg: str | None
) -> tuple[Path, str, str | None]:
    """Return `(abs_img_path, expected_mime, expected_token_or_none)`."""
    if image_arg is None:
        token = "".join(secrets.choice(_TOKEN_ALPHABET) for _ in range(_TOKEN_LENGTH))
        img_path = _render_token_png(token, tmp_dir / "sample_visual_probe.png")
        return img_path.resolve(), "image/png", token

    candidate = Path(image_arg).expanduser().resolve()
    if not candidate.is_file():
        raise AssertionError(f"Input image does not exist: {candidate}")
    if candidate.stat().st_size <= 0:
        raise AssertionError(f"Input image is empty: {candidate}")
    mime = _EXT_TO_MIME.get(candidate.suffix.lower())
    if mime is None:
        raise AssertionError(
            f"Unsupported raster image extension {candidate.suffix!r}; "
            f"expected one of {sorted(_EXT_TO_MIME)}"
        )
    if "file not found" in str(candidate).lower():
        raise AssertionError(
            "Input image path must not contain the phrase 'file not found'"
        )
    return candidate, mime, None


def _build_user_prompt(abs_img_path: str, synthetic_mode: bool) -> str:
    if synthetic_mode:
        return (
            f"请使用可用的文件工具查看本地图片 {abs_img_path}，"
            "准确抄出图片正中央的大号文字字符，并说明图片的背景颜色与边框颜色。"
            f"仅当你完全看不到图片像素时才回复 {_REFUSAL_MARKER}；"
            f"只要你能看到图片内容，就绝对不要在回复中输出 {_REFUSAL_MARKER}。"
        )
    return (
        f"请使用可用的文件工具查看本地图片 {abs_img_path}，"
        "客观、具体地描述你在图片像素中看到的主要画面元素、颜色与文字内容。"
        f"仅当你完全看不到图片像素时才回复 {_REFUSAL_MARKER}；"
        f"只要你能看到图片内容，就绝对不要在回复中输出 {_REFUSAL_MARKER}。"
    )


def _grpc_frames(blob: bytes) -> Iterator[bytes]:
    """Split HTTP/2 DATA bytes into gRPC message frames."""
    i = 0
    while i + 5 <= len(blob):
        flag = blob[i]
        length = int.from_bytes(blob[i + 1 : i + 5], "big")
        body = blob[i + 5 : i + 5 + length]
        if len(body) < length:
            return
        if flag & 1:
            try:
                body = gzip.decompress(body)
            except OSError:
                pass
        yield body
        i += 5 + length


def _sse_events(chunk: bytes) -> Iterator[dict[str, Any]]:
    for line in chunk.decode("utf-8", "replace").splitlines():
        stripped = line.strip()
        if not stripped.startswith("data:"):
            continue
        payload = stripped[5:].strip()
        if not payload:
            continue
        if payload == "[DONE]":
            yield {"done": True}
            continue
        try:
            parsed = json.loads(payload)
            if isinstance(parsed, dict):
                yield parsed
        except json.JSONDecodeError:
            pass


def _parse_pb_fields(
    iter_fields: Callable[[bytes], Iterator[tuple[int, int, Any]]], raw: bytes
) -> dict[int, list[tuple[int, Any]]]:
    out: dict[int, list[tuple[int, Any]]] = {}
    for fnum, wtype, val in iter_fields(raw):
        out.setdefault(fnum, []).append((wtype, val))
    return out


async def _run_turn(
    client: Any,
    spec: Any,
    base_payload: dict[str, Any],
    messages: list[dict[str, Any]],
    label: str,
    budget: float,
) -> dict[str, Any]:
    started = time.monotonic()
    content_parts: list[str] = []
    reasoning_parts: list[str] = []
    raw_sse_parts: list[str] = []
    calls: dict[int, dict[str, str]] = {}
    finish: str | None = None

    gen: Any = None
    try:
        async with asyncio.timeout(budget):
            gen, err = await client.chat_stream(spec, base_payload, messages)
            assert err is None and gen is not None, (
                f"[{label}] chat_stream failed: err={err!r} gen={gen!r}"
            )
            async for raw in gen:
                raw_text = (
                    raw.decode("utf-8", "replace")
                    if isinstance(raw, (bytes, bytearray))
                    else str(raw)
                )
                raw_sse_parts.append(raw_text)
                raw_bytes = (
                    bytes(raw)
                    if isinstance(raw, (bytes, bytearray))
                    else raw_text.encode("utf-8")
                )
                for event in _sse_events(raw_bytes):
                    if event.get("done"):
                        continue
                    for choice in event.get("choices") or []:
                        delta = choice.get("delta") or {}
                        if delta.get("content"):
                            content_parts.append(str(delta["content"]))
                        if delta.get("reasoning_content"):
                            reasoning_parts.append(str(delta["reasoning_content"]))
                        for tc in delta.get("tool_calls") or []:
                            slot = calls.setdefault(
                                int(tc.get("index", 0)),
                                {"id": "", "name": "", "args": ""},
                            )
                            if tc.get("id"):
                                slot["id"] = str(tc["id"])
                            fn = tc.get("function") or {}
                            slot["name"] += str(fn.get("name") or "")
                            slot["args"] += str(fn.get("arguments") or "")
                        if choice.get("finish_reason"):
                            finish = str(choice["finish_reason"])
    finally:
        if gen is not None:
            await gen.aclose()

    assert not (finish == "tool_calls" and not calls), (
        f"[{label}] finish_reason=tool_calls with empty tool_calls"
    )
    elapsed = time.monotonic() - started
    content = "".join(content_parts)
    reasoning = "".join(reasoning_parts)
    print(f"\n== [{label}] finish={finish} in {elapsed:.1f}s")
    print(f"   reasoning: {reasoning[:160].replace(chr(10), ' / ')}")
    print(f"   content  : {content[:240].replace(chr(10), ' / ')}")
    for idx in sorted(calls):
        call = calls[idx]
        print(
            f"   tool_call[{idx}] id={call['id']!r} "
            f"name={call['name']!r} args={call['args'][:200]}"
        )
    return {
        "finish": finish,
        "content": content,
        "reasoning": reasoning,
        "calls": calls,
        "raw_sse": "".join(raw_sse_parts),
    }


def _declare_tools() -> list[dict[str, Any]]:
    return [
        {
            "type": "function",
            "function": {
                "name": "read_image",
                "description": "Read a PNG/JPEG/WebP/GIF file and return the image pixels.",
                "parameters": {
                    "type": "object",
                    "properties": {"file_path": {"type": "string"}},
                    "required": ["file_path"],
                },
            },
        },
        {
            "type": "function",
            "function": {
                "name": "read",
                "description": "Read a UTF-8 text file from the local filesystem.",
                "parameters": {
                    "type": "object",
                    "properties": {"file_path": {"type": "string"}},
                    "required": ["file_path"],
                },
            },
        },
        {
            "type": "function",
            "function": {
                "name": "glob",
                "description": "Find files matching a glob pattern.",
                "parameters": {
                    "type": "object",
                    "properties": {
                        "pattern": {"type": "string"},
                        "path": {"type": "string"},
                    },
                    "required": ["pattern"],
                },
            },
        },
    ]


def _get_attr(obj: Any, attr_name: str) -> Any:
    return getattr(obj, attr_name)


def _set_attr(obj: Any, attr_name: str, value: Any) -> None:
    setattr(obj, attr_name, value)


def _verify_voice_edge_path(ve_file: str | None) -> None:
    assert ve_file is not None, "voice_edge.__file__ is None"
    assert Path(ve_file).resolve() == (REPO_ROOT / "voice_edge.py").resolve(), (
        f"Unexpected voice_edge import target: {ve_file}"
    )


def _ensure_debug_dir(tmp_dir: Path) -> Path:
    debug_dir = tmp_dir / "debug_logs"
    debug_dir.mkdir(parents=True, exist_ok=True)
    return debug_dir


def _read_image_bytes(img_path: Path) -> tuple[bytes, str]:
    img_bytes = img_path.read_bytes()
    return img_bytes, str(img_path.parent.resolve())


async def _run_harness(args: argparse.Namespace) -> None:
    tmp_dir = Path(tempfile.mkdtemp(prefix="ve_read_image_harness_"))
    try:
        _configure_isolation_env(tmp_dir)
        import voice_edge as ve

        _verify_voice_edge_path(ve.__file__)

        debug_dir = _ensure_debug_dir(tmp_dir)
        orig_debug_dir = ve._GEMINI_DEBUG_DIR_PATH

        mux_cls = ve._RobinHTTP2Mux
        orig_open: Callable[..., Awaitable[Any]] = _get_attr(mux_cls, "open_stream")
        orig_send: Callable[..., Awaitable[Any]] = _get_attr(mux_cls, "send_data")
        orig_log_event: Callable[..., Any] = _get_attr(ve, "_gemini_debug_log_event")

        mux_events: list[dict[str, Any]] = []
        debug_events: list[tuple[str, str, Any]] = []

        async def _tapped_open_stream(*a: Any, **kw: Any) -> Any:
            mux_obj = a[0]
            path_val = str(a[1] if len(a) > 1 else kw.get("path", ""))
            before_sids = set(getattr(mux_obj, "streams", {}).keys())
            resp = await orig_open(*a, **kw)
            sid = int(
                getattr(getattr(resp, "_state", None), "stream_id", 0)
                or getattr(resp, "_sid", 0)
                or 0
            )
            if sid == 0:
                after_sids = set(getattr(mux_obj, "streams", {}).keys()) - before_sids
                if after_sids:
                    sid = int(next(iter(after_sids)))
            mux_events.append(
                {
                    "kind": "open",
                    "sid": sid,
                    "path": path_val,
                    "mux_id": id(mux_obj),
                    "has_push": hasattr(resp, "send_grpc_frames"),
                }
            )
            return resp

        async def _tapped_send_data(*a: Any, **kw: Any) -> Any:
            stream_id = int(a[1] if len(a) > 1 else kw.get("stream_id", 0))
            raw_data = a[2] if len(a) > 2 else kw.get("data", b"")
            res = await orig_send(*a, **kw)
            mux_events.append(
                {
                    "kind": "out",
                    "mux_id": id(a[0]) if a else 0,
                    "sid": stream_id,
                    "data": bytes(raw_data),
                }
            )
            return res

        def _tapped_debug_log_event(*a: Any, **kw: Any) -> Any:
            sid = a[0] if len(a) > 0 else kw.get("session_id", "")
            ev_type = a[1] if len(a) > 1 else kw.get("event_type", "")
            ev_payload = a[2] if len(a) > 2 else kw.get("payload", {})
            debug_events.append((str(sid), str(ev_type), ev_payload))
            return orig_log_event(*a, **kw)

        try:
            ve._GEMINI_DEBUG_DIR_PATH = debug_dir
            _set_attr(mux_cls, "open_stream", _tapped_open_stream)
            _set_attr(mux_cls, "send_data", _tapped_send_data)
            _set_attr(ve, "_gemini_debug_log_event", _tapped_debug_log_event)
            try:
                img_path, expected_mime, expected_token = _prepare_target_image(
                    tmp_dir, args.image
                )
                abs_img_path = str(img_path)
                img_bytes, img_parent_dir = _read_image_bytes(img_path)
                img_b64 = base64.b64encode(img_bytes).decode("ascii")
                synthetic_mode = expected_token is not None

                spec = ve.GeminiModelSpec.from_public_id(args.model)
                credentials = ve._gemini_discover_credentials()
                assert credentials, "No Gemini credentials available"

                mode_label = (
                    f"synthetic(token={expected_token})"
                    if synthetic_mode
                    else f"external(mime={expected_mime}, bytes={len(img_bytes)})"
                )
                print(
                    f"# model={spec.public_id} mode={mode_label} "
                    f"image={img_path.name} tmp={tmp_dir}"
                )

                tools = _declare_tools()
                body: dict[str, Any] = {
                    "model": spec.public_id,
                    "tools": tools,
                    "stream": True,
                }
                connected_folders = list(
                    dict.fromkeys([img_parent_dir, str(REPO_ROOT)])
                )
                messages: list[dict[str, Any]] = [
                    {
                        "role": "system",
                        "content": (
                            f"You are a helpful assistant. Your working directory is "
                            f"{img_parent_dir}."
                        ),
                    },
                    {
                        "role": "user",
                        "content": _build_user_prompt(abs_img_path, synthetic_mode),
                    },
                ]
                client = ve.GeminiHTTPClient(credentials)

                max_turns = 6
                read_image_calls = 0
                all_raw_sse: list[str] = []
                final_content = ""
                finished = False

                for turn_idx in range(1, max_turns + 1):
                    base_payload = ve._gemini_base_payload(
                        spec,
                        body,
                        messages,
                        credential_id=credentials[0].credential_id,
                    )
                    base_payload["_ve_robin_connected_folders"] = list(
                        connected_folders
                    )
                    res = await _run_turn(
                        client,
                        spec,
                        base_payload,
                        messages,
                        f"turn{turn_idx}",
                        float(args.budget),
                    )
                    all_raw_sse.append(res["raw_sse"])
                    if res["finish"] != "tool_calls":
                        final_content = str(res["content"])
                        finished = True
                        break

                    turn_calls: dict[int, dict[str, str]] = res["calls"]
                    ordered_indices = sorted(turn_calls)
                    messages.append(
                        {
                            "role": "assistant",
                            "content": res["content"],
                            "tool_calls": [
                                {
                                    "id": turn_calls[idx]["id"],
                                    "type": "function",
                                    "function": {
                                        "name": turn_calls[idx]["name"],
                                        "arguments": turn_calls[idx]["args"] or "{}",
                                    },
                                }
                                for idx in ordered_indices
                            ],
                        }
                    )

                    pending_user_image_msgs: list[dict[str, Any]] = []
                    for idx in ordered_indices:
                        call = turn_calls[idx]
                        call_id = call["id"]
                        tool_name = call["name"]
                        if tool_name == "read_image":
                            read_image_calls += 1
                            tool_output = (
                                f"<path>{abs_img_path}</path>\n"
                                "<type>image</type>\n"
                                "<content>\n"
                                f"{expected_mime} image, {len(img_bytes)} bytes\n"
                                "</content>"
                            )
                            messages.append(
                                {
                                    "role": "tool",
                                    "tool_call_id": call_id,
                                    "name": "read_image",
                                    "content": tool_output,
                                }
                            )
                            pending_user_image_msgs.append(
                                {
                                    "role": "user",
                                    "content": [
                                        {
                                            "type": "text",
                                            "text": "Attached image(s) from tool result:",
                                        },
                                        {
                                            "type": "image_url",
                                            "image_url": {
                                                "url": f"data:{expected_mime};base64,{img_b64}"
                                            },
                                        },
                                    ],
                                }
                            )
                        elif tool_name == "glob":
                            messages.append(
                                {
                                    "role": "tool",
                                    "tool_call_id": call_id,
                                    "name": "glob",
                                    "content": abs_img_path,
                                }
                            )
                        elif tool_name == "read":
                            messages.append(
                                {
                                    "role": "tool",
                                    "tool_call_id": call_id,
                                    "name": "read",
                                    "content": (
                                        f"Error: cannot read {abs_img_path!r}: "
                                        "binary file"
                                    ),
                                }
                            )
                        else:
                            messages.append(
                                {
                                    "role": "tool",
                                    "tool_call_id": call_id,
                                    "name": tool_name,
                                    "content": f"Error: unsupported tool {tool_name!r}",
                                }
                            )

                    messages.extend(pending_user_image_msgs)

                assert finished, f"Model did not finish within {max_turns} turns"

                # --- P1: tool invocation + shared HTTP/2 mux + zero ProcessFile ---
                assert read_image_calls >= 1, (
                    f"P1: expected >= 1 read_image call, got {read_image_calls}"
                )
                open_events = [e for e in mux_events if e["kind"] == "open"]
                rpc_names = [e["path"].rsplit("/", 1)[-1] for e in open_events]
                required_rpcs = {
                    "RegisterDevice",
                    "ProcessQuery",
                    "ReportClientPresence",
                    "ExecuteRemoteTools",
                }
                missing_rpcs = required_rpcs - set(rpc_names)
                assert not missing_rpcs, (
                    f"P1: missing RobinService RPCs on _RobinHTTP2Mux: "
                    f"{sorted(missing_rpcs)} (observed={rpc_names})"
                )
                process_file_count = sum(
                    1 for name in rpc_names if name == "ProcessFile"
                )
                assert process_file_count == 0, (
                    f"P1: ProcessFile must not be called for ERT tool images "
                    f"(count={process_file_count})"
                )
                ert_opens = [
                    e
                    for e in open_events
                    if e["path"].rsplit("/", 1)[-1] == "ExecuteRemoteTools"
                ]
                assert ert_opens and all(e["has_push"] for e in ert_opens), (
                    "P1: ExecuteRemoteTools stream is not push-capable"
                )
                print(
                    f"\n[P1 PASS] read_image_calls={read_image_calls} "
                    f"process_file_calls=0 mux_count={len({e['mux_id'] for e in open_events})} "
                    f"rpcs={rpc_names}"
                )

                # --- P2: ERT outbound f4 wire shape + debug events + zero timeout ---
                ert_stream_keys = {
                    (int(e["mux_id"]), int(e["sid"]))
                    for e in ert_opens
                    if int(e["sid"]) > 0
                }
                ert_outbound_by_key: dict[tuple[int, int], bytearray] = {}
                for e in mux_events:
                    if e["kind"] != "out":
                        continue
                    sid_val = int(e["sid"])
                    stream_key = (int(e["mux_id"]), sid_val)
                    if sid_val > 0 and stream_key in ert_stream_keys:
                        ert_outbound_by_key.setdefault(stream_key, bytearray()).extend(
                            e["data"]
                        )
                ert_outbound_frames = [
                    frame
                    for buf in ert_outbound_by_key.values()
                    for frame in _grpc_frames(bytes(buf))
                ]
                f4_matches: list[dict[str, Any]] = []
                b64_probe = img_b64[:48].encode("ascii")

                for frame in ert_outbound_frames:
                    top = _parse_pb_fields(ve._pb_iter_fields, frame)
                    for _, f2_raw in top.get(2, []):
                        if not isinstance(f2_raw, bytes):
                            continue
                        inner = _parse_pb_fields(ve._pb_iter_fields, f2_raw)
                        for _, fn_raw in inner.get(1, []):
                            if not isinstance(fn_raw, bytes):
                                continue
                            fn_resp = _parse_pb_fields(ve._pb_iter_fields, fn_raw)
                            fn_name_raw = fn_resp[1][0][1] if fn_resp.get(1) else b""
                            fn_name = (
                                fn_name_raw.decode("utf-8", "replace")
                                if isinstance(fn_name_raw, bytes)
                                else str(fn_name_raw)
                            )
                            bare_fn_name = _strip_tool_prefix(fn_name)
                            f3_raw = fn_resp[3][0][1] if fn_resp.get(3) else b""
                            assert isinstance(f3_raw, bytes), (
                                "P2: f3 Struct must be bytes"
                            )
                            for key in _INTERNAL_F3_KEYS:
                                assert key.encode("ascii") not in f3_raw, (
                                    f"P2: internal key {key} leaked in f3"
                                )
                            assert b64_probe not in f3_raw, (
                                "P2: raw base64 pixel data leaked in f3"
                            )
                            f3_struct: dict[str, Any] = (
                                ve._pb_decode_struct(f3_raw) if f3_raw else {}
                            )
                            for key in _INTERNAL_F3_KEYS:
                                assert key not in f3_struct, (
                                    f"P2: {key} present in decoded f3"
                                )

                            f4_list = fn_resp.get(4, [])
                            if not f4_list:
                                continue

                            att_raw = f4_list[0][1]
                            assert isinstance(att_raw, bytes), "P2: f4[0] must be bytes"
                            att_msg = _parse_pb_fields(ve._pb_iter_fields, att_raw)
                            file_att_raw = att_msg[1][0][1]
                            assert isinstance(file_att_raw, bytes), (
                                "P2: f4[0].f1 must be bytes"
                            )
                            file_att = _parse_pb_fields(
                                ve._pb_iter_fields, file_att_raw
                            )
                            blob_id_raw = file_att[1][0][1]
                            blob_id = (
                                blob_id_raw.decode("utf-8", "replace")
                                if isinstance(blob_id_raw, bytes)
                                else str(blob_id_raw)
                            )
                            file_type = file_att[2][0][1]
                            mime_raw = file_att[3][0][1]
                            wire_mime = (
                                mime_raw.decode("utf-8", "replace")
                                if isinstance(mime_raw, bytes)
                                else str(mime_raw)
                            )
                            storage_type = file_att[4][0][1]
                            file_name_raw = att_msg[2][0][1]
                            wire_file_name = (
                                file_name_raw.decode("utf-8", "replace")
                                if isinstance(file_name_raw, bytes)
                                else str(file_name_raw)
                            )

                            assert blob_id.strip(), "P2: f4[0].f1.f1 blob_id is empty"
                            assert file_type == 1, (
                                f"P2: expected f4[0].f1.f2 file_type=1, got {file_type!r}"
                            )
                            assert wire_mime == expected_mime, (
                                f"P2: expected mime {expected_mime!r}, got {wire_mime!r}"
                            )
                            assert storage_type == 1, (
                                f"P2: expected storage_type=1, got {storage_type!r}"
                            )
                            assert 5 not in file_att, (
                                "P2: f4[0].f1.f5 (cache_key) must not be set on ERT upload"
                            )
                            assert wire_file_name == abs_img_path, (
                                f"P2: expected f4[0].f2 == {abs_img_path!r}, "
                                f"got {wire_file_name!r}"
                            )

                            if bare_fn_name == "view_file":
                                assert f3_struct.get("content") == wire_file_name, (
                                    f"P2: view_file f3['content']={f3_struct.get('content')!r} "
                                    f"!= f4[0].f2={wire_file_name!r}"
                                )

                            f4_matches.append(
                                {
                                    "fn_name": fn_name,
                                    "bare_fn_name": bare_fn_name,
                                    "blob_id_prefix": blob_id[:36],
                                    "mime_type": wire_mime,
                                    "file_name": wire_file_name,
                                    "f3_content": f3_struct.get("content"),
                                }
                            )

                assert f4_matches, (
                    "P2: no outbound ExecuteRemoteTools FunctionResponse carried f4"
                )

                upload_events = [
                    payload
                    for _, ev_type, payload in debug_events
                    if ev_type == "ert_image_upload" and isinstance(payload, dict)
                ]
                assert upload_events, "P2: missing ert_image_upload debug event"
                assert all(
                    int(ev.get("ert_attached_count", 0)) >= 1 for ev in upload_events
                ), f"P2: ert_image_upload attached_count < 1: {upload_events}"
                if any(m["bare_fn_name"] == "view_file" for m in f4_matches):
                    assert any(
                        ev.get("f3_content_matches_f4") is True for ev in upload_events
                    ), (
                        f"P2: view_file ert_image_upload missing "
                        f"f3_content_matches_f4=True: {upload_events}"
                    )

                bad_wakeups = [
                    payload
                    for _, ev_type, payload in debug_events
                    if ev_type == "ert_wakeup_reconnect"
                    and isinstance(payload, dict)
                    and payload.get("reason") in _BAD_WAKEUP_REASONS
                ]
                assert not bad_wakeups, (
                    f"P2: unexpected unhealthy/partial-timeout/ping-failed "
                    f"ert_wakeup_reconnect: {bad_wakeups}"
                )

                combined_sse = "\n".join(all_raw_sse)
                assert "REMOTE_TOOL_TIMEOUT" not in combined_sse, (
                    "P2: REMOTE_TOOL_TIMEOUT detected in SSE output"
                )
                for _, ev_type, ev_payload in debug_events:
                    serialized = json.dumps(ev_payload, ensure_ascii=False, default=str)
                    assert "REMOTE_TOOL_TIMEOUT" not in serialized, (
                        f"P2: REMOTE_TOOL_TIMEOUT detected in debug event {ev_type}"
                    )

                print(
                    f"[P2 PASS] f4_frames={len(f4_matches)} "
                    f"fn_names={[m['fn_name'] for m in f4_matches]} "
                    f"upload_events={len(upload_events)} bad_wakeups=0"
                )

                # --- P3: visual pixel confirmation ---
                assert final_content.strip(), "P3: model returned empty final response"
                assert _REFUSAL_MARKER not in final_content.upper(), (
                    f"P3: model emitted refusal marker {_REFUSAL_MARKER!r}: "
                    f"{final_content!r}"
                )
                if expected_token is not None:
                    normalized = re.sub(r"[^A-Z0-9]", "", final_content.upper())
                    assert expected_token in normalized, (
                        f"P3: expected token {expected_token!r} not found in "
                        f"normalized output {normalized!r} (raw={final_content!r})"
                    )
                    print(f"[P3 PASS] token={expected_token} matched in model reply")
                else:
                    lower_reply = final_content.lower()
                    matched_refusals = [
                        phrase
                        for phrase in _NATURAL_REFUSAL_PHRASES
                        if phrase in lower_reply
                    ]
                    assert not matched_refusals, (
                        f"P3: model reply matched natural-language refusal "
                        f"{matched_refusals!r}: {final_content!r}"
                    )
                    print("[P3 PASS] model visually described supplied image")

                expected_texts = [
                    str(item).strip()
                    for item in (args.expect_text or [])
                    if str(item).strip()
                ]
                for needle in expected_texts:
                    assert needle.lower() in final_content.lower(), (
                        f"P3: expected text {needle!r} not found in model reply: "
                        f"{final_content!r}"
                    )
                if expected_texts:
                    print(f"[P3 PASS] expect_text matched: {expected_texts}")

                print("\n--- MODEL FINAL REPLY ---")
                print(final_content.strip())
                print("--- END REPLY ---")
                print("\nRESULT: PASS")
            finally:
                try:
                    await ve._robin_shutdown_close_all_async()
                finally:
                    ve._RobinHTTP2Mux.close_all_live_nowait()
        finally:
            _set_attr(mux_cls, "open_stream", orig_open)
            _set_attr(mux_cls, "send_data", orig_send)
            _set_attr(ve, "_gemini_debug_log_event", orig_log_event)
            ve._GEMINI_DEBUG_DIR_PATH = orig_debug_dir
    finally:
        if args.keep_tmp:
            print(f"# kept temporary directory: {tmp_dir}")
        else:
            shutil.rmtree(tmp_dir, ignore_errors=True)


def _parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Live new-session harness for Gemini Robin read_image pixel delivery."
    )
    parser.add_argument(
        "--model",
        default="gemini:gemini-4-neon",
        help="Public Gemini model id (default: gemini:gemini-4-neon).",
    )
    parser.add_argument(
        "--image",
        default=None,
        help="Optional local raster image path (.png/.jpg/.jpeg/.webp/.gif).",
    )
    parser.add_argument(
        "--budget",
        type=float,
        default=120.0,
        help="Per-turn timeout budget in seconds (default: 120).",
    )
    parser.add_argument(
        "--expect-text",
        action="append",
        default=[],
        help="Optional expected substring(s) in the model reply (case-insensitive; repeatable).",
    )
    parser.add_argument(
        "--keep-tmp",
        action="store_true",
        help="Preserve the isolated temporary directory after exit.",
    )
    return parser.parse_args()


def main() -> int:
    args = _parse_args()
    try:
        asyncio.run(_run_harness(args))
    except BaseException as exc:
        if isinstance(exc, KeyboardInterrupt):
            return 130
        if "REMOTE_TOOL_TIMEOUT" in str(exc):
            print(f"\nRESULT: FAIL - REMOTE_TOOL_TIMEOUT in exception: {exc}")
        else:
            print(f"\nRESULT: FAIL - {exc}")
        traceback.print_exc()
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

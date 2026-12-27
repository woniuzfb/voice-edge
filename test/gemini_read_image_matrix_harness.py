#!/usr/bin/env python3
"""Live and offline dry-run matrix harness for Robin MCP Relay + ERT `f4` read_image.

Connects to the local Relay Peer UDS broker (`ve.gemini.robin.relay_peer`),
opens an isolated Gemini Robin session with `@VEH MCP Server`, drives the model
to invoke `read_image` over MCP Relay, uploads the generated anti-spoof image
via `/upload/` (`run_process_file=False`, asserting `ProcessFile == 0`), and
delivers controlled experimental `ExecuteRemoteTools` `FunctionResponse.f4`
frames across the full 38-case G0-G11 matrix.

Usage:
    .venv/bin/python -B -P test/gemini_read_image_matrix_harness.py --dry-run
    .venv/bin/python -B -P test/gemini_read_image_matrix_harness.py --group G0 --group G1
    .venv/bin/python -B -P test/gemini_read_image_matrix_harness.py --all --dedupe-anchor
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
from dataclasses import asdict, dataclass, field
import gzip
import importlib
import inspect
import json
import os
from pathlib import Path
import re
import secrets
import shutil
import struct
import subprocess
import sys
import tempfile
import time
import traceback
from types import ModuleType
from typing import TYPE_CHECKING, Protocol, cast
import uuid
import zlib

if TYPE_CHECKING:
    from ve.gemini.robin.relay_peer import RelayPeerClient

REPO_ROOT = Path(__file__).resolve().parents[1]

_TOKEN_ALPHABET = "34679ACDEFGHJKMNPQRTWXY"
_TOKEN_LENGTH = 6
_REFUSAL_MARKER = "CANNOT_SEE_PIXELS"
_DEFAULT_MODEL = "gemini:gemini-4-neon"
_DEFAULT_BUDGET_S = 120.0
_DEFAULT_T2_DELAY_MS = 500
_DEFAULT_T3_DELAY_MS = 150
_DEFAULT_MAX_TURNS = 8
_WARMUP_TOOL_NAME = "list_dir"
_LIST_MCP_OBSERVE_TIMEOUT_S = 1.5

_TOOL_PREFIXES: tuple[str, ...] = (
    "client:",
    "dsh:",
    "veh:",
    "client/",
    "dsh/",
    "veh/",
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


def _read_bytes_sync(path: Path) -> bytes:
    return path.read_bytes()


def _mkdir_sync(path: Path) -> None:
    path.mkdir(parents=True, exist_ok=True)


def _list_dir_names_sync(path: Path) -> list[str]:
    return sorted(p.name for p in path.iterdir())


class _ErtResponseProto(Protocol):
    async def send_grpc_frames(
        self,
        frames: Sequence[bytes],
        *,
        end_stream: bool = False,
    ) -> None: ...


class _RunStateProto(Protocol):
    run_id: str
    conversation_id: str
    relay_mode: bool


class _ActorProto(Protocol):
    run: _RunStateProto
    session_id: str
    conversation_id: str
    http_session: object
    access_token: str
    device_id: str
    bard_mode_id: str
    server_token: str
    ert_response: _ErtResponseProto | None

    async def ensure_ert_and_presence(self, conv_id: str) -> None: ...


class _AsyncCloseableGen(AsyncIterator[object], Protocol):
    async def aclose(self) -> None: ...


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
    relay_client: ModuleType
    relay_peer: ModuleType
    state: ModuleType


@dataclass(frozen=True)
class MatrixCaseSpec:
    case_id: str
    group: str
    requires_ert_warmup: bool
    uses_relay: bool
    send_ert_f4: bool
    f1_mode: str
    f2_mode: str
    f3_mode: str
    f4_mode: str
    relay_payload_mode: str
    timing: str
    consecutive_hops: int = 1
    anchor_alias_of: str = ""
    expect_note: str = ""


@dataclass
class DecodedErtAttachment:
    blob_id: str
    file_type: int
    mime_type: str
    storage_type: int
    has_cache_key: bool
    file_name_present: bool
    file_name: str


@dataclass
class DecodedErtFrame:
    f1_name: str
    f2_present: bool
    f2_call_id: str
    f3_present: bool
    f3_raw_bytes: bytes
    f3_dict: dict[str, object]
    f4_attachments: list[DecodedErtAttachment]
    raw_fn_resp: bytes


@dataclass
class CaseRunResult:
    case_id: str
    group: str
    status: str
    expected_tokens: list[str]
    matched_tokens: list[str]
    token_matched: bool
    process_file_func_calls: int
    process_file_rpc_calls: int
    f1_sent: str
    f2_sent: str
    f3_desc: str
    relay_payload_mode: str
    relay_payload_bytes: int
    timing: str
    list_mcp_observed: bool
    elapsed_s: float
    error_category: str = ""
    error_detail: str = ""
    reused_from: str = ""
    model_reply_excerpt: str = ""


@dataclass
class _CaseRuntimeState:
    case_spec: MatrixCaseSpec
    peer_run_id: str
    local_run_to_peer: dict[str, str] = field(default_factory=dict)
    latest_run: _RunStateProto | None = None
    latest_actor: _ActorProto | None = None
    warmup_done: bool = False
    warmup_f1: str = ""
    warmup_call_id: str = ""
    warmup_f3: dict[str, object] = field(default_factory=dict)
    list_mcp_observed: bool = False
    process_file_func_calls: int = 0
    process_file_rpc_calls: int = 0
    ert_stream_keys: set[tuple[int, int]] = field(default_factory=set)
    ert_outbound_buffers: dict[tuple[int, int], bytearray] = field(default_factory=dict)
    decoded_outbound_frames: list[DecodedErtFrame] = field(default_factory=list)
    tracked_tasks: set[asyncio.Task[object]] = field(default_factory=set)
    relay_calls_received: int = 0
    relay_payload_bytes: int = 0
    f1_sent: str = ""
    f2_sent: str = ""
    f2_sent_present: bool = False
    f3_desc: str = ""
    error_category: str = ""
    error_detail: str = ""
    case_image_paths: list[Path] = field(default_factory=list)
    g11_pending_image_payloads: list[dict[str, str]] = field(default_factory=list)
    g11_images_injected: bool = False
    pending_ert_mutated: bool = False
    mutated_call_ids: set[str] = field(default_factory=set)
    g11_orig_f3: dict[str, object] = field(default_factory=dict)
    g11_expected_f4_count: int = 0
    case_cancel_evt: asyncio.Event = field(default_factory=asyncio.Event)
    handler_tasks: set[asyncio.Task[object]] = field(default_factory=set)
    model_replied: bool = False
    t3_closed_after_reply: bool = False
    t3_deferred_error: str = ""
    sideband_f4_sent_count: int = 0


def _build_matrix_specs() -> list[MatrixCaseSpec]:
    """Return the locked 38-case G0-G11 matrix specification."""
    return [
        # G0: negative control
        MatrixCaseSpec(
            case_id="G0-1",
            group="G0",
            requires_ert_warmup=False,
            uses_relay=True,
            send_ert_f4=False,
            f1_mode="none",
            f2_mode="none",
            f3_mode="none",
            f4_mode="none",
            relay_payload_mode="text_and_image",
            timing="N/A",
            expect_note="Baseline negative control: token_matched==False, ProcessFile==0",
        ),
        # G1: f3 sensitivity (6 cases)
        MatrixCaseSpec(
            case_id="G1-1",
            group="G1",
            requires_ert_warmup=True,
            uses_relay=True,
            send_ert_f4=True,
            f1_mode="read_image",
            f2_mode="real_ert_cid",
            f3_mode="omit",
            f4_mode="anchor_png",
            relay_payload_mode="text_only",
            timing="T1",
            expect_note="Omit field 3 completely",
        ),
        MatrixCaseSpec(
            case_id="G1-2",
            group="G1",
            requires_ert_warmup=True,
            uses_relay=True,
            send_ert_f4=True,
            f1_mode="read_image",
            f2_mode="real_ert_cid",
            f3_mode="empty_struct",
            f4_mode="anchor_png",
            relay_payload_mode="text_only",
            timing="T1",
            expect_note="Empty Struct f3={} (1a 00)",
        ),
        MatrixCaseSpec(
            case_id="G1-3",
            group="G1",
            requires_ert_warmup=True,
            uses_relay=True,
            send_ert_f4=True,
            f1_mode="read_image",
            f2_mode="real_ert_cid",
            f3_mode="status_success",
            f4_mode="anchor_png",
            relay_payload_mode="text_only",
            timing="T1",
            expect_note="Anchor baseline f3={status:success}",
        ),
        MatrixCaseSpec(
            case_id="G1-4",
            group="G1",
            requires_ert_warmup=True,
            uses_relay=True,
            send_ert_f4=True,
            f1_mode="read_image",
            f2_mode="real_ert_cid",
            f3_mode="warmup_original",
            f4_mode="anchor_png",
            relay_payload_mode="text_only",
            timing="T1",
            expect_note="Unmodified original ERT warmup f3",
        ),
        MatrixCaseSpec(
            case_id="G1-5",
            group="G1",
            requires_ert_warmup=True,
            uses_relay=True,
            send_ert_f4=True,
            f1_mode="read_image",
            f2_mode="real_ert_cid",
            f3_mode="status_success_content_f4_name",
            f4_mode="anchor_png",
            relay_payload_mode="text_only",
            timing="T1",
            expect_note="f3.content matches f4[0].f2",
        ),
        MatrixCaseSpec(
            case_id="G1-6",
            group="G1",
            requires_ert_warmup=True,
            uses_relay=True,
            send_ert_f4=True,
            f1_mode="read_image",
            f2_mode="real_ert_cid",
            f3_mode="status_success_content_plain",
            f4_mode="anchor_png",
            relay_payload_mode="text_only",
            timing="T1",
            expect_note="f3.content is non-path plain text",
        ),
        # G2: f1 tool name matrix (5 cases)
        MatrixCaseSpec(
            case_id="G2-1",
            group="G2",
            requires_ert_warmup=True,
            uses_relay=True,
            send_ert_f4=True,
            f1_mode="read_image",
            f2_mode="real_ert_cid",
            f3_mode="status_success",
            f4_mode="anchor_png",
            relay_payload_mode="text_only",
            timing="T1",
            anchor_alias_of="G1-3",
            expect_note="f1=read_image",
        ),
        MatrixCaseSpec(
            case_id="G2-2a",
            group="G2",
            requires_ert_warmup=True,
            uses_relay=True,
            send_ert_f4=True,
            f1_mode="view_file",
            f2_mode="real_ert_cid",
            f3_mode="status_success",
            f4_mode="anchor_png",
            relay_payload_mode="text_only",
            timing="T1",
            expect_note="f1=view_file without f3.content",
        ),
        MatrixCaseSpec(
            case_id="G2-2b",
            group="G2",
            requires_ert_warmup=True,
            uses_relay=True,
            send_ert_f4=True,
            f1_mode="view_file",
            f2_mode="real_ert_cid",
            f3_mode="status_success_content_f4_name",
            f4_mode="anchor_png",
            relay_payload_mode="text_only",
            timing="T1",
            expect_note="f1=view_file with f3.content==f4[0].f2",
        ),
        MatrixCaseSpec(
            case_id="G2-3a",
            group="G2",
            requires_ert_warmup=True,
            uses_relay=True,
            send_ert_f4=True,
            f1_mode="warmup_original",
            f2_mode="real_ert_cid",
            f3_mode="status_success",
            f4_mode="anchor_png",
            relay_payload_mode="text_only",
            timing="T1",
            expect_note="f1=original ERT warmup tool name",
        ),
        MatrixCaseSpec(
            case_id="G2-3b",
            group="G2",
            requires_ert_warmup=True,
            uses_relay=True,
            send_ert_f4=True,
            f1_mode="warmup_original",
            f2_mode="real_ert_cid",
            f3_mode="warmup_original",
            f4_mode="anchor_png",
            relay_payload_mode="text_only",
            timing="T1",
            expect_note="f1=original ERT tool name + original f3",
        ),
        # G3: f2 call_id source matrix (4 cases)
        MatrixCaseSpec(
            case_id="G3-1",
            group="G3",
            requires_ert_warmup=True,
            uses_relay=True,
            send_ert_f4=True,
            f1_mode="read_image",
            f2_mode="real_ert_cid",
            f3_mode="status_success",
            f4_mode="anchor_png",
            relay_payload_mode="text_only",
            timing="T1",
            anchor_alias_of="G1-3",
            expect_note="Real non-empty returned ERT call_id",
        ),
        MatrixCaseSpec(
            case_id="G3-2",
            group="G3",
            requires_ert_warmup=False,
            uses_relay=True,
            send_ert_f4=True,
            f1_mode="read_image",
            f2_mode="empty_string",
            f3_mode="status_success",
            f4_mode="anchor_png",
            relay_payload_mode="text_only",
            timing="T1",
            expect_note="No warmup: empty f2 (12 00), bounded list_mcp observation",
        ),
        MatrixCaseSpec(
            case_id="G3-3",
            group="G3",
            requires_ert_warmup=False,
            uses_relay=True,
            send_ert_f4=True,
            f1_mode="read_image",
            f2_mode="omit",
            f3_mode="status_success",
            f4_mode="anchor_png",
            relay_payload_mode="text_only",
            timing="T1",
            expect_note="No warmup: omit field 2 completely",
        ),
        MatrixCaseSpec(
            case_id="G3-4",
            group="G3",
            requires_ert_warmup=False,
            uses_relay=True,
            send_ert_f4=True,
            f1_mode="read_image",
            f2_mode="synthetic_unseen",
            f3_mode="status_success",
            f4_mode="anchor_png",
            relay_payload_mode="text_only",
            timing="T1",
            expect_note="No warmup negative control: synthetic unseen call_id",
        ),
        # G4: Relay CallToolResult payload comparison (2 cases)
        MatrixCaseSpec(
            case_id="G4-1",
            group="G4",
            requires_ert_warmup=True,
            uses_relay=True,
            send_ert_f4=True,
            f1_mode="read_image",
            f2_mode="real_ert_cid",
            f3_mode="status_success",
            f4_mode="anchor_png",
            relay_payload_mode="text_only",
            timing="T1",
            anchor_alias_of="G1-3",
            expect_note="Relay TextContent only",
        ),
        MatrixCaseSpec(
            case_id="G4-2",
            group="G4",
            requires_ert_warmup=True,
            uses_relay=True,
            send_ert_f4=True,
            f1_mode="read_image",
            f2_mode="real_ert_cid",
            f3_mode="status_success",
            f4_mode="anchor_png",
            relay_payload_mode="text_and_image",
            timing="T1",
            expect_note="Relay TextContent + standard MCP ImageContent",
        ),
        # G5: timing matrix (3 cases)
        MatrixCaseSpec(
            case_id="G5-T1",
            group="G5",
            requires_ert_warmup=True,
            uses_relay=True,
            send_ert_f4=True,
            f1_mode="read_image",
            f2_mode="real_ert_cid",
            f3_mode="status_success",
            f4_mode="anchor_png",
            relay_payload_mode="text_only",
            timing="T1",
            anchor_alias_of="G1-3",
            expect_note="Send ERT f4 then return Relay immediately (0ms)",
        ),
        MatrixCaseSpec(
            case_id="G5-T2",
            group="G5",
            requires_ert_warmup=True,
            uses_relay=True,
            send_ert_f4=True,
            f1_mode="read_image",
            f2_mode="real_ert_cid",
            f3_mode="status_success",
            f4_mode="anchor_png",
            relay_payload_mode="text_only",
            timing="T2",
            expect_note="Send ERT f4 then wait t2_delay_ms before returning Relay",
        ),
        MatrixCaseSpec(
            case_id="G5-T3",
            group="G5",
            requires_ert_warmup=True,
            uses_relay=True,
            send_ert_f4=True,
            f1_mode="read_image",
            f2_mode="real_ert_cid",
            f3_mode="status_success",
            f4_mode="anchor_png",
            relay_payload_mode="text_only",
            timing="T3",
            expect_note="Return Relay first then tracked Task sends ERT f4 after t3_delay_ms",
        ),
        # G6: consecutive same-session image reads (1 case)
        MatrixCaseSpec(
            case_id="G6-1",
            group="G6",
            requires_ert_warmup=True,
            uses_relay=True,
            send_ert_f4=True,
            f1_mode="read_image",
            f2_mode="real_ert_cid",
            f3_mode="status_success",
            f4_mode="anchor_png",
            relay_payload_mode="text_only",
            timing="T1",
            consecutive_hops=2,
            expect_note="2 consecutive Relay reads reusing same REAL_ERT_CID with distinct tokens",
        ),
        # G7: multi-image f4 array in single frame (1 case)
        MatrixCaseSpec(
            case_id="G7-1",
            group="G7",
            requires_ert_warmup=True,
            uses_relay=True,
            send_ert_f4=True,
            f1_mode="read_image",
            f2_mode="real_ert_cid",
            f3_mode="status_success",
            f4_mode="dual_png_same_frame",
            relay_payload_mode="text_only",
            timing="T1",
            expect_note="Single ERT frame carrying 2 f4 attachments (token_A + token_B)",
        ),
        # G8: f4 attachment metadata & format (3 cases)
        MatrixCaseSpec(
            case_id="G8-1",
            group="G8",
            requires_ert_warmup=True,
            uses_relay=True,
            send_ert_f4=True,
            f1_mode="read_image",
            f2_mode="real_ert_cid",
            f3_mode="status_success",
            f4_mode="png_no_ext",
            relay_payload_mode="text_only",
            timing="T1",
            expect_note="PNG with extensionless f4[0].f2 file_name",
        ),
        MatrixCaseSpec(
            case_id="G8-2",
            group="G8",
            requires_ert_warmup=True,
            uses_relay=True,
            send_ert_f4=True,
            f1_mode="read_image",
            f2_mode="real_ert_cid",
            f3_mode="status_success",
            f4_mode="png_omit_name",
            relay_payload_mode="text_only",
            timing="T1",
            expect_note="PNG with omitted f4[0].f2 file_name",
        ),
        MatrixCaseSpec(
            case_id="G8-3",
            group="G8",
            requires_ert_warmup=True,
            uses_relay=True,
            send_ert_f4=True,
            f1_mode="read_image",
            f2_mode="real_ert_cid",
            f3_mode="status_success",
            f4_mode="jpeg",
            relay_payload_mode="text_only",
            timing="T1",
            expect_note="JPEG (image/jpeg + .jpg, FF D8 FF verified)",
        ),
        # G9: native ERT golden positive control (1 case)
        MatrixCaseSpec(
            case_id="G9-1",
            group="G9",
            requires_ert_warmup=False,
            uses_relay=False,
            send_ert_f4=False,
            f1_mode="native_ert",
            f2_mode="native_ert",
            f3_mode="native_ert",
            f4_mode="native_png",
            relay_payload_mode="none",
            timing="native",
            expect_note="Golden positive control via native ERT: token_matched==True, ProcessFile==0",
        ),
        # G10: Relay isError=True with sideband ERT f4 (1 case)
        MatrixCaseSpec(
            case_id="G10-1",
            group="G10",
            requires_ert_warmup=True,
            uses_relay=True,
            send_ert_f4=True,
            f1_mode="read_image",
            f2_mode="real_ert_cid",
            f3_mode="status_success",
            f4_mode="anchor_png",
            relay_payload_mode="text_error",
            timing="T1",
            expect_note="Relay CallToolResult isError=True alongside ERT f4",
        ),
        # G11: pending (in-flight, unsettled) ERT f3/f4 verification matrix (10 cases)
        MatrixCaseSpec(
            case_id="G11-1",
            group="G11",
            requires_ert_warmup=False,
            uses_relay=False,
            send_ert_f4=False,
            f1_mode="read_image",
            f2_mode="pending_ert",
            f3_mode="omit",
            f4_mode="anchor_png",
            relay_payload_mode="none",
            timing="pending_ert",
            expect_note="Pending ERT: omit field 3 + 1x PNG",
        ),
        MatrixCaseSpec(
            case_id="G11-2",
            group="G11",
            requires_ert_warmup=False,
            uses_relay=False,
            send_ert_f4=False,
            f1_mode="read_image",
            f2_mode="pending_ert",
            f3_mode="empty_struct",
            f4_mode="anchor_png",
            relay_payload_mode="none",
            timing="pending_ert",
            expect_note="Pending ERT: empty Struct f3={} (1a 00) + 1x PNG",
        ),
        MatrixCaseSpec(
            case_id="G11-3",
            group="G11",
            requires_ert_warmup=False,
            uses_relay=False,
            send_ert_f4=False,
            f1_mode="read_image",
            f2_mode="pending_ert",
            f3_mode="status_success",
            f4_mode="anchor_png",
            relay_payload_mode="none",
            timing="pending_ert",
            expect_note="Pending ERT: f3={status:success} + 1x PNG",
        ),
        MatrixCaseSpec(
            case_id="G11-4",
            group="G11",
            requires_ert_warmup=False,
            uses_relay=False,
            send_ert_f4=False,
            f1_mode="list_dir",
            f2_mode="pending_ert",
            f3_mode="orig_non_content_f3",
            f4_mode="anchor_png",
            relay_payload_mode="none",
            timing="pending_ert",
            expect_note="Pending ERT list_dir: unmodified non-content f3 + 1x PNG",
        ),
        MatrixCaseSpec(
            case_id="G11-5",
            group="G11",
            requires_ert_warmup=False,
            uses_relay=False,
            send_ert_f4=False,
            f1_mode="read_image",
            f2_mode="pending_ert",
            f3_mode="status_success_content_f4_name",
            f4_mode="anchor_png",
            relay_payload_mode="none",
            timing="pending_ert",
            expect_note="Pending ERT: clean f3={status:success, content:f4[0].f2} + 1x PNG",
        ),
        MatrixCaseSpec(
            case_id="G11-6",
            group="G11",
            requires_ert_warmup=False,
            uses_relay=False,
            send_ert_f4=False,
            f1_mode="read_image",
            f2_mode="pending_ert",
            f3_mode="status_success_content_plain",
            f4_mode="anchor_png",
            relay_payload_mode="none",
            timing="pending_ert",
            expect_note="Pending ERT: f3={status:success, content:image loaded ok} + 1x PNG",
        ),
        MatrixCaseSpec(
            case_id="G11-7",
            group="G11",
            requires_ert_warmup=False,
            uses_relay=False,
            send_ert_f4=False,
            f1_mode="read_image",
            f2_mode="pending_ert",
            f3_mode="bash_like_f3",
            f4_mode="anchor_png",
            relay_payload_mode="none",
            timing="pending_ert",
            expect_note="Pending ERT: bash-like non-content f3 + 1x PNG",
        ),
        MatrixCaseSpec(
            case_id="G11-8",
            group="G11",
            requires_ert_warmup=False,
            uses_relay=False,
            send_ert_f4=False,
            f1_mode="read_image",
            f2_mode="pending_ert",
            f3_mode="empty_struct",
            f4_mode="dual_png_same_frame",
            relay_payload_mode="none",
            timing="pending_ert",
            expect_note="Pending ERT: f3={} + single-frame repeated f4 with 2x PNG",
        ),
        MatrixCaseSpec(
            case_id="G11-9",
            group="G11",
            requires_ert_warmup=False,
            uses_relay=False,
            send_ert_f4=False,
            f1_mode="read_image",
            f2_mode="pending_ert",
            f3_mode="empty_struct",
            f4_mode="jpeg",
            relay_payload_mode="none",
            timing="pending_ert",
            expect_note="Pending ERT: f3={} + 1x JPEG (image/jpeg, .jpg)",
        ),
        MatrixCaseSpec(
            case_id="G11-10",
            group="G11",
            requires_ert_warmup=False,
            uses_relay=False,
            send_ert_f4=False,
            f1_mode="read_image",
            f2_mode="pending_ert",
            f3_mode="empty_struct",
            f4_mode="png_omit_name",
            relay_payload_mode="none",
            timing="pending_ert",
            expect_note="Pending ERT: f3={} + 1x PNG with omitted f4[0].f2",
        ),
    ]


MATRIX_CASES: tuple[MatrixCaseSpec, ...] = tuple(_build_matrix_specs())
EXPECTED_CASE_IDS: tuple[str, ...] = (
    "G0-1",
    "G1-1",
    "G1-2",
    "G1-3",
    "G1-4",
    "G1-5",
    "G1-6",
    "G2-1",
    "G2-2a",
    "G2-2b",
    "G2-3a",
    "G2-3b",
    "G3-1",
    "G3-2",
    "G3-3",
    "G3-4",
    "G4-1",
    "G4-2",
    "G5-T1",
    "G5-T2",
    "G5-T3",
    "G6-1",
    "G7-1",
    "G8-1",
    "G8-2",
    "G8-3",
    "G9-1",
    "G10-1",
    "G11-1",
    "G11-2",
    "G11-3",
    "G11-4",
    "G11-5",
    "G11-6",
    "G11-7",
    "G11-8",
    "G11-9",
    "G11-10",
)


def _configure_isolation_env(tmp_dir: Path) -> None:
    """Enforce hard WSS anti-kick and state/debug isolation BEFORE importing `ve.*`."""
    os.environ["VE_USER_TOOL_RELAY_ENABLED"] = "0"
    os.environ["VE_RELAY_PEER_ENABLED"] = "0"
    for key in list(os.environ.keys()):
        if key in (
            "VE_USER_TOOL_RELAY_URL",
            "VE_USER_TOOL_RELAY_TOKEN",
        ) or key.startswith("VE_RELAY_OAUTH_"):
            os.environ.pop(key, None)
    os.environ["VE_GEMINI_LOG_DEBUG"] = "1"
    os.environ["_VE_TESTING_DISABLE_DEBUG_SYMLINK"] = "1"
    os.environ["VE_GEMINI_STATE_DB"] = str(tmp_dir / "state.sqlite3")
    os.environ["VE_ROBIN_SESSION_CACHE_FILE"] = str(tmp_dir / "robin_sessions.json")

    src_str = str(REPO_ROOT / "src")
    repo_str = str(REPO_ROOT)
    for path_entry in (repo_str, src_str):
        if path_entry not in sys.path:
            sys.path.insert(0, path_entry)


def _load_ve_modules() -> _VeModules:
    """Import modular `ve.*` modules strictly after isolation environment setup."""
    import ve.core.paths as paths_mod
    import ve.gemini.common.flight_recorder as flight_recorder_mod
    import ve.gemini.common.models as models_mod
    import ve.gemini.common.protobuf as protobuf_mod
    import ve.gemini.robin.actor as actor_mod
    import ve.gemini.robin.auth as auth_mod
    import ve.gemini.robin.client as client_mod
    import ve.gemini.robin.h2_mux as h2_mux_mod
    import ve.gemini.robin.payload as payload_mod
    import ve.gemini.robin.relay_client as relay_client_mod
    import ve.gemini.robin.relay_peer as relay_peer_mod
    import ve.gemini.robin.state as state_mod

    return _VeModules(
        paths=paths_mod,
        flight_recorder=flight_recorder_mod,
        models=models_mod,
        protobuf=protobuf_mod,
        actor=actor_mod,
        auth=auth_mod,
        client=client_mod,
        h2_mux=h2_mux_mod,
        payload=payload_mod,
        relay_client=relay_client_mod,
        relay_peer=relay_peer_mod,
        state=state_mod,
    )


def _strip_tool_prefix(name: str) -> str:
    clean = str(name or "").strip()
    for prefix in _TOOL_PREFIXES:
        if clean.startswith(prefix):
            return clean[len(prefix) :].strip()
    return clean


def _generate_token(length: int = _TOKEN_LENGTH) -> str:
    return "".join(secrets.choice(_TOKEN_ALPHABET) for _ in range(length))


def _png_chunk(chunk_type: bytes, data: bytes) -> bytes:
    crc = zlib.crc32(chunk_type + data) & 0xFFFFFFFF
    return struct.pack(">I", len(data)) + chunk_type + data + struct.pack(">I", crc)


def _render_token_png(
    token: str,
    dest: Path,
    *,
    frame_rgb: tuple[int, int, int] = (220, 32, 32),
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
        b"\x89PNG\r\n\x1a\n"
        + _png_chunk(b"IHDR", ihdr)
        + _png_chunk(b"IDAT", zlib.compress(raw_scanlines, level=6))
        + _png_chunk(b"IEND", b"")
    )
    dest.parent.mkdir(parents=True, exist_ok=True)
    dest.write_bytes(png_bytes)
    return dest


def _render_token_jpeg(token: str, dest: Path, tmp_dir: Path) -> Path:
    """Render a dynamic token JPEG (Pillow first, else macOS `/usr/bin/sips`)."""
    png_tmp = _render_token_png(
        token,
        tmp_dir / f"_jpeg_src_{secrets.token_hex(4)}.png",
        frame_rgb=(32, 96, 220),
    )
    dest.parent.mkdir(parents=True, exist_ok=True)
    used_pillow = False
    try:
        pil_image = importlib.import_module("PIL.Image")
        open_fn = _get_attr(pil_image, "open")
        assert callable(open_fn)
        img_ctx = open_fn(png_tmp)
        enter_fn = _get_attr(img_ctx, "__enter__")
        exit_fn = _get_attr(img_ctx, "__exit__")
        assert callable(enter_fn) and callable(exit_fn)
        img = enter_fn()
        try:
            convert_fn = _get_attr(img, "convert")
            assert callable(convert_fn)
            rgb_img = convert_fn("RGB")
            save_fn = _get_attr(rgb_img, "save")
            assert callable(save_fn)
            save_fn(dest, format="JPEG", quality=92)
        finally:
            exit_fn(None, None, None)
        used_pillow = True
    except ImportError:
        used_pillow = False

    if not used_pillow:
        sips_bin = Path("/usr/bin/sips")
        if not sips_bin.is_file():
            raise RuntimeError("JPEG generation requires Pillow or macOS /usr/bin/sips")
        proc = subprocess.run(
            [str(sips_bin), "-s", "format", "jpeg", str(png_tmp), "--out", str(dest)],
            capture_output=True,
            text=True,
            check=False,
        )
        if proc.returncode != 0:
            raise RuntimeError(
                f"sips JPEG conversion failed (rc={proc.returncode}): {proc.stderr.strip()}"
            )

    raw = dest.read_bytes()
    if len(raw) < 4 or raw[:3] != b"\xff\xd8\xff":
        raise RuntimeError(
            f"Generated JPEG failed FF D8 FF magic check: {raw[:8].hex()}"
        )
    return dest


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


def _wrap_grpc_frame(payload: bytes) -> bytes:
    return b"\x00" + len(payload).to_bytes(4, "big") + payload


def _sse_events(chunk: bytes) -> Iterator[dict[str, object]]:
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
                yield {str(k): v for k, v in parsed.items()}
        except json.JSONDecodeError:
            pass


def _parse_pb_fields(
    pb_mod: ModuleType, raw: bytes
) -> dict[int, list[tuple[int, object]]]:
    iter_fields = _get_attr(pb_mod, "_pb_iter_fields")
    assert callable(iter_fields)
    out: dict[int, list[tuple[int, object]]] = {}
    items = iter_fields(raw)
    assert isinstance(items, Iterator)
    for item in items:
        assert isinstance(item, tuple) and len(item) == 3
        fnum, wtype, val = item
        out.setdefault(int(fnum), []).append((int(wtype), val))
    return out


def _build_experiment_ert_frame(
    ve_mods: _VeModules,
    *,
    name: str,
    call_id: str = "",
    response_dict: dict[str, object] | None = None,
    attachments: Sequence[Mapping[str, str]] | None = None,
    omit_f2: bool = False,
    omit_f3: bool = False,
    omit_f4_file_name: bool = False,
) -> bytes:
    """Build a controlled experimental ExecuteRemoteTools FunctionResponse frame.

    Supports independent control over field 2 (omitted vs explicit empty `12 00`
    vs non-empty string), field 3 (omitted vs explicit empty Struct `1a 00` vs
    populated Struct), and field 4 attachment array (`file_type=1`,
    `storage_type=1`, `cache_key=""`, optional omission of `f4[i].f2`).
    """
    pb_bytes_field = _get_attr(ve_mods.protobuf, "_pb_bytes_field")
    pb_encode_struct = _get_attr(ve_mods.protobuf, "_pb_encode_struct")
    build_att_pb = _get_attr(ve_mods.payload, "_robin_build_file_attachment_pb")
    assert callable(pb_bytes_field) and callable(pb_encode_struct)
    assert callable(build_att_pb)

    clean_name = _strip_tool_prefix(name)
    raw_f1 = pb_bytes_field(1, clean_name)
    assert isinstance(raw_f1, bytes)
    fn_resp = raw_f1

    if not omit_f2:
        raw_f2 = pb_bytes_field(2, str(call_id))
        assert isinstance(raw_f2, bytes)
        fn_resp += raw_f2

    if not omit_f3:
        encoded_struct = pb_encode_struct(response_dict or {})
        assert isinstance(encoded_struct, bytes)
        raw_f3 = pb_bytes_field(3, encoded_struct)
        assert isinstance(raw_f3, bytes)
        fn_resp += raw_f3

    if attachments:
        for att in attachments:
            blob_id = str(att.get("blob_id") or "").strip()
            mime_type = str(att.get("mime_type") or "").strip()
            if not blob_id or not mime_type:
                continue
            file_name = (
                "" if omit_f4_file_name else str(att.get("file_name") or "").strip()
            )
            att_pb = build_att_pb(
                blob_id=blob_id,
                mime_type=mime_type,
                file_name=file_name,
                file_type=1,
                cache_key="",
                storage_type=1,
            )
            assert isinstance(att_pb, bytes)
            raw_f4 = pb_bytes_field(4, att_pb)
            assert isinstance(raw_f4, bytes)
            fn_resp += raw_f4

    inner = pb_bytes_field(1, fn_resp)
    assert isinstance(inner, bytes)
    outer = pb_bytes_field(2, inner)
    assert isinstance(outer, bytes)
    return outer


def _decode_ert_function_responses(
    pb_mod: ModuleType, frame: bytes
) -> list[DecodedErtFrame]:
    """Decode all FunctionResponse messages inside an ExecuteRemoteTools frame."""
    decode_struct = _get_attr(pb_mod, "_pb_decode_struct")
    assert callable(decode_struct)
    decoded: list[DecodedErtFrame] = []
    top = _parse_pb_fields(pb_mod, frame)
    for _, f2_raw in top.get(2, []):
        if not isinstance(f2_raw, bytes):
            continue
        inner = _parse_pb_fields(pb_mod, f2_raw)
        for _, fn_raw in inner.get(1, []):
            if not isinstance(fn_raw, bytes):
                continue
            fn_fields = _parse_pb_fields(pb_mod, fn_raw)
            f1_raw = fn_fields[1][0][1] if fn_fields.get(1) else b""
            f1_name = (
                f1_raw.decode("utf-8", "replace")
                if isinstance(f1_raw, bytes)
                else str(f1_raw)
            )
            f2_present = 2 in fn_fields
            f2_call_id = ""
            if f2_present:
                f2_val = fn_fields[2][0][1]
                f2_call_id = (
                    f2_val.decode("utf-8", "replace")
                    if isinstance(f2_val, bytes)
                    else str(f2_val)
                )
            f3_present = 3 in fn_fields
            f3_raw_bytes = b""
            f3_dict: dict[str, object] = {}
            if f3_present:
                f3_val = fn_fields[3][0][1]
                if isinstance(f3_val, bytes):
                    f3_raw_bytes = f3_val
                    if f3_val:
                        raw_struct = decode_struct(f3_val)
                        if isinstance(raw_struct, dict):
                            f3_dict = {str(k): v for k, v in raw_struct.items()}
            f4_atts: list[DecodedErtAttachment] = []
            for _, att_raw in fn_fields.get(4, []):
                if not isinstance(att_raw, bytes):
                    continue
                att_fields = _parse_pb_fields(pb_mod, att_raw)
                file_att_raw = att_fields[1][0][1] if att_fields.get(1) else b""
                if not isinstance(file_att_raw, bytes):
                    continue
                fa_fields = _parse_pb_fields(pb_mod, file_att_raw)
                blob_raw = fa_fields[1][0][1] if fa_fields.get(1) else b""
                blob_id = (
                    blob_raw.decode("utf-8", "replace")
                    if isinstance(blob_raw, bytes)
                    else str(blob_raw)
                )
                ft_raw = fa_fields[2][0][1] if fa_fields.get(2) else 0
                file_type = int(ft_raw) if isinstance(ft_raw, int) else 0
                mime_raw = fa_fields[3][0][1] if fa_fields.get(3) else b""
                mime_type = (
                    mime_raw.decode("utf-8", "replace")
                    if isinstance(mime_raw, bytes)
                    else str(mime_raw)
                )
                st_raw = fa_fields[4][0][1] if fa_fields.get(4) else 0
                storage_type = int(st_raw) if isinstance(st_raw, int) else 0
                has_cache_key = 5 in fa_fields
                fn_present = 2 in att_fields
                file_name = ""
                if fn_present:
                    fn_val = att_fields[2][0][1]
                    file_name = (
                        fn_val.decode("utf-8", "replace")
                        if isinstance(fn_val, bytes)
                        else str(fn_val)
                    )
                f4_atts.append(
                    DecodedErtAttachment(
                        blob_id=blob_id,
                        file_type=file_type,
                        mime_type=mime_type,
                        storage_type=storage_type,
                        has_cache_key=has_cache_key,
                        file_name_present=fn_present,
                        file_name=file_name,
                    )
                )
            decoded.append(
                DecodedErtFrame(
                    f1_name=f1_name,
                    f2_present=f2_present,
                    f2_call_id=f2_call_id,
                    f3_present=f3_present,
                    f3_raw_bytes=f3_raw_bytes,
                    f3_dict=f3_dict,
                    f4_attachments=f4_atts,
                    raw_fn_resp=fn_raw,
                )
            )
    return decoded


def _select_cases(
    *,
    groups: Sequence[str],
    cases: Sequence[str],
    run_all: bool,
) -> list[MatrixCaseSpec]:
    if run_all or (not groups and not cases):
        return list(MATRIX_CASES)
    group_tokens: set[str] = set()
    for item in groups:
        for part in item.split(","):
            tok = part.strip().upper()
            if tok:
                group_tokens.add(tok)
    case_tokens: set[str] = set()
    for item in cases:
        for part in item.split(","):
            tok = part.strip()
            if tok:
                case_tokens.add(tok)
    selected: list[MatrixCaseSpec] = []
    known_groups = {c.group.upper() for c in MATRIX_CASES}
    known_cases = {c.case_id for c in MATRIX_CASES}
    unknown_groups = sorted(group_tokens - known_groups)
    unknown_cases = sorted(case_tokens - known_cases)
    if unknown_groups:
        raise ValueError(f"Unknown --group values: {unknown_groups}")
    if unknown_cases:
        raise ValueError(f"Unknown --case values: {unknown_cases}")
    for spec in MATRIX_CASES:
        if spec.group.upper() in group_tokens or spec.case_id in case_tokens:
            selected.append(spec)
    if not selected:
        raise ValueError("No matrix cases selected from --group/--case filters")
    return selected


def _peer_mcp_tools() -> list[dict[str, object]]:
    """Standard MCP tool declarations registered by the Relay Peer."""
    return [
        {
            "name": "read_image",
            "description": "Read a local PNG or JPEG image file.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "file_path": {
                        "type": "string",
                        "description": "Absolute path to the image file.",
                    }
                },
                "required": ["file_path"],
                "additionalProperties": False,
            },
            "annotations": {
                "readOnlyHint": True,
                "destructiveHint": False,
                "idempotentHint": True,
                "openWorldHint": False,
            },
        }
    ]


def _chat_tools_declaration(
    include_list_dir: bool,
    *,
    include_read_image: bool = True,
) -> list[dict[str, object]]:
    tools: list[dict[str, object]] = []
    if include_read_image:
        tools.append(
            {
                "type": "function",
                "function": {
                    "name": "read_image",
                    "description": "Read a local PNG/JPEG image file and return image pixels.",
                    "parameters": {
                        "type": "object",
                        "properties": {"file_path": {"type": "string"}},
                        "required": ["file_path"],
                    },
                },
            }
        )
    if include_list_dir:
        tools.append(
            {
                "type": "function",
                "function": {
                    "name": _WARMUP_TOOL_NAME,
                    "description": "List files inside a local directory.",
                    "parameters": {
                        "type": "object",
                        "properties": {"directory": {"type": "string"}},
                        "required": ["directory"],
                    },
                },
            }
        )
    return tools


def _case_chat_tools_flags(case_spec: MatrixCaseSpec) -> tuple[bool, bool]:
    """Return `(include_list_dir, include_read_image)` for a matrix case."""
    include_list_dir = (
        case_spec.uses_relay
        or case_spec.requires_ert_warmup
        or case_spec.send_ert_f4
        or (case_spec.group == "G11" and case_spec.f1_mode == "list_dir")
    )
    include_read_image = (not case_spec.uses_relay) and not (
        case_spec.group == "G11" and case_spec.f1_mode == "list_dir"
    )
    return include_list_dir, include_read_image


def _discard_tracked_task(
    tasks: set[asyncio.Task[object]], task: asyncio.Task[object]
) -> None:
    """Consume any unhandled task exception before discarding from tracked set."""
    try:
        if not task.cancelled():
            _ = task.exception()
    except (asyncio.CancelledError, asyncio.InvalidStateError):
        pass
    tasks.discard(task)


def _check_tokens_matched(reply: str, expected_tokens: Sequence[str]) -> list[str]:
    if not reply.strip() or _REFUSAL_MARKER in reply.upper():
        return []
    normalized = re.sub(r"[^A-Z0-9]", "", reply.upper())
    return [tok for tok in expected_tokens if tok in normalized]


def _format_f3_desc(
    case_spec: MatrixCaseSpec, f3_dict: dict[str, object] | None
) -> str:
    if case_spec.f3_mode == "none":
        return "(no ERT)"
    if case_spec.f3_mode == "omit":
        return "(omitted)"
    if case_spec.f3_mode == "empty_struct":
        return "{}"
    if case_spec.f3_mode == "native_ert":
        return "(native ERT f3)"
    if f3_dict is None:
        return case_spec.f3_mode
    text = json.dumps(f3_dict, ensure_ascii=False, separators=(",", ":"))
    return text if len(text) <= 64 else text[:61] + "..."


def _render_markdown_report(
    results: Sequence[CaseRunResult],
    *,
    model: str,
    dry_run: bool,
) -> str:
    lines: list[str] = [
        "# read_image ERT `f4` Matrix Report",
        "",
        f"- Mode: `{'dry-run' if dry_run else 'live'}`",
        f"- Model: `{model}`",
        f"- Total cases: `{len(results)}`",
        "",
        "| Case | Group | Status | `f1` | `f2` | `f3` | Relay Payload | Timing | `ProcessFile` | Tokens Expected | Matched | `list_mcp` | Elapsed(s) | Notes / Error |",
        "| :--- | :---: | :---: | :--- | :--- | :--- | :--- | :---: | :---: | :--- | :---: | :---: | :---: | :--- |",
    ]
    for r in results:
        pf_str = f"{r.process_file_func_calls}/{r.process_file_rpc_calls}"
        exp_str = ",".join(r.expected_tokens) or "-"
        match_str = "YES" if r.token_matched else "NO"
        list_mcp_str = "Y" if r.list_mcp_observed else "N"
        note_parts: list[str] = []
        if r.reused_from:
            note_parts.append(f"reused={r.reused_from}")
        if r.relay_payload_bytes:
            note_parts.append(f"relay_bytes={r.relay_payload_bytes}")
        if r.error_category:
            note_parts.append(f"err={r.error_category}")
        if r.error_detail:
            clean_err = r.error_detail.replace("\n", " ").replace("|", "/")
            note_parts.append(clean_err[:80])
        note_str = "; ".join(note_parts) or "-"
        f1_col = (r.f1_sent or "-").replace("|", "/")
        f2_col = (r.f2_sent or "-").replace("|", "/")
        f3_col = (r.f3_desc or "-").replace("|", "/")
        lines.append(
            f"| `{r.case_id}` | {r.group} | **{r.status}** | `{f1_col}` | `{f2_col}` | "
            f"`{f3_col}` | `{r.relay_payload_mode}` | `{r.timing}` | `{pf_str}` | "
            f"`{exp_str}` | {match_str} | {list_mcp_str} | {r.elapsed_s:.2f} | {note_str} |"
        )
    return "\n".join(lines) + "\n"


def _write_report_files(
    report_out: str,
    results: Sequence[CaseRunResult],
    *,
    model: str,
    dry_run: bool,
) -> None:
    if not report_out:
        return
    out_path = Path(report_out).expanduser().resolve()
    out_path.parent.mkdir(parents=True, exist_ok=True)
    if out_path.suffix.lower() == ".json":
        json_path = out_path
        md_path = out_path.with_suffix(".md")
    else:
        md_path = out_path
        json_path = out_path.with_suffix(".json")
    md_text = _render_markdown_report(results, model=model, dry_run=dry_run)
    md_path.write_text(md_text, encoding="utf-8")
    payload = {
        "mode": "dry-run" if dry_run else "live",
        "model": model,
        "total_cases": len(results),
        "results": [asdict(r) for r in results],
    }
    json_path.write_text(
        json.dumps(payload, ensure_ascii=False, indent=2) + "\n",
        encoding="utf-8",
    )


class _ProcessHooks:
    """Manage all in-process hooks/taps with guaranteed restoration."""

    def __init__(self, ve_mods: _VeModules, debug_dir: Path) -> None:
        self._ve = ve_mods
        self._debug_dir = debug_dir
        self._installed = False
        self._active_case: _CaseRuntimeState | None = None
        self._active_peer: RelayPeerClient | None = None

        self._orig_debug_dir: object = _get_attr(
            ve_mods.flight_recorder, "_GEMINI_DEBUG_DIR_PATH"
        )
        orig_bind_relay = _get_attr(ve_mods.relay_client, "_relay_bind_active_run")
        orig_bind_client = _get_attr(ve_mods.client, "_relay_bind_active_run")
        orig_pq_record = _get_attr(
            ve_mods.relay_client, "_relay_record_pq_announcement"
        )
        orig_pq_retire = _get_attr(
            ve_mods.relay_client, "_relay_retire_pq_announcements"
        )
        orig_process_file = _get_attr(ve_mods.auth, "_robin_call_process_file")
        orig_build_ert_frames = _get_attr(
            ve_mods.payload, "_robin_build_execute_remote_tools_result_frames"
        )
        orig_extract_delta = _get_attr(
            ve_mods.actor, "_robin_extract_delta_tool_outputs"
        )
        mux_cls = _get_attr(ve_mods.h2_mux, "_RobinHTTP2Mux")
        assert isinstance(mux_cls, type)
        orig_open_stream = _get_attr(mux_cls, "open_stream")
        orig_send_data = _get_attr(mux_cls, "send_data")
        assert (
            callable(orig_bind_relay)
            and callable(orig_bind_client)
            and callable(orig_pq_record)
            and callable(orig_pq_retire)
            and callable(orig_process_file)
            and callable(orig_build_ert_frames)
            and callable(orig_extract_delta)
            and callable(orig_open_stream)
            and callable(orig_send_data)
        )
        self._orig_bind_relay: Callable[..., object] = orig_bind_relay
        self._orig_bind_client: Callable[..., object] = orig_bind_client
        self._orig_pq_record: Callable[..., object] = orig_pq_record
        self._orig_pq_retire: Callable[..., object] = orig_pq_retire
        self._orig_process_file: Callable[..., object] = orig_process_file
        self._orig_build_ert_frames: Callable[..., object] = orig_build_ert_frames
        self._orig_extract_delta: Callable[..., object] = orig_extract_delta
        self._mux_cls: type[object] = mux_cls
        self._orig_open_stream: Callable[..., object] = orig_open_stream
        self._orig_send_data: Callable[..., object] = orig_send_data

    def set_active_case(
        self,
        state: _CaseRuntimeState | None,
        peer: RelayPeerClient | None,
    ) -> None:
        self._active_case = state
        self._active_peer = peer

    def install(self) -> None:
        if self._installed:
            return
        patch_global = _get_attr(self._ve.paths, "_ve_patch_global")
        assert callable(patch_global)

        def _tapped_bind(run: _RunStateProto, actor: _ActorProto | None = None) -> None:
            self._orig_bind_relay(run, actor)
            st = self._active_case
            if st is None:
                return
            st.latest_run = run
            if actor is not None:
                st.latest_actor = actor
            run_id = str(getattr(run, "run_id", "") or "")
            if run_id and st.peer_run_id:
                st.local_run_to_peer[run_id] = st.peer_run_id
            if st.case_spec.uses_relay and (
                st.warmup_done or not st.case_spec.requires_ert_warmup
            ):
                run.relay_mode = True

        def _tapped_pq_record(
            run_id: str, *, tool_name: str = "", call_id: str = ""
        ) -> None:
            self._orig_pq_record(run_id, tool_name=tool_name, call_id=call_id)
            st = self._active_case
            peer = self._active_peer
            if st is None or peer is None or not st.case_spec.uses_relay:
                return
            mapped_run = st.local_run_to_peer.get(run_id, "")
            if not mapped_run:
                return
            try:
                loop = asyncio.get_running_loop()
            except RuntimeError:
                return
            task: asyncio.Task[object] = loop.create_task(
                peer.announce_pq(
                    mapped_run,
                    tool_name=tool_name,
                    call_id=call_id,
                    wait_ack=False,
                )
            )
            st.tracked_tasks.add(task)
            task.add_done_callback(
                lambda t, tasks=st.tracked_tasks: _discard_tracked_task(tasks, t)
            )

        def _tapped_pq_retire(run_id: str, *, call_id: str = "") -> int:
            raw_removed = self._orig_pq_retire(run_id, call_id=call_id)
            removed = int(raw_removed) if isinstance(raw_removed, int) else 0
            st = self._active_case
            peer = self._active_peer
            if st is None or peer is None or not st.case_spec.uses_relay:
                return removed
            mapped_run = st.local_run_to_peer.get(run_id, "")
            if not mapped_run:
                return removed
            try:
                loop = asyncio.get_running_loop()
            except RuntimeError:
                return removed
            task: asyncio.Task[object] = loop.create_task(
                peer.retire_pq(
                    mapped_run,
                    call_id=call_id,
                    wait_ack=False,
                )
            )
            st.tracked_tasks.add(task)
            task.add_done_callback(
                lambda t, tasks=st.tracked_tasks: _discard_tracked_task(tasks, t)
            )
            return removed

        async def _tapped_process_file(*args: object, **kwargs: object) -> object:
            st = self._active_case
            if st is not None:
                st.process_file_func_calls += 1
            coro = self._orig_process_file(*args, **kwargs)
            assert isinstance(coro, Awaitable)
            return await coro

        async def _tapped_open_stream(*args: object, **kwargs: object) -> object:
            mux_obj = args[0] if args else None
            path_val = str(args[1] if len(args) > 1 else kwargs.get("path", ""))
            rpc_name = path_val.rsplit("/", 1)[-1]
            st = self._active_case
            if st is not None and rpc_name == "ProcessFile":
                st.process_file_rpc_calls += 1
            before_sids: set[int] = set()
            streams_attr = getattr(mux_obj, "streams", None)
            if isinstance(streams_attr, dict):
                before_sids = {int(k) for k in streams_attr}
            coro = self._orig_open_stream(*args, **kwargs)
            assert isinstance(coro, Awaitable)
            resp = await coro
            if st is not None and rpc_name == "ExecuteRemoteTools":
                sid = int(
                    getattr(getattr(resp, "_state", None), "stream_id", 0)
                    or getattr(resp, "_sid", 0)
                    or 0
                )
                if sid == 0 and isinstance(streams_attr, dict):
                    after_sids = {int(k) for k in streams_attr} - before_sids
                    if after_sids:
                        sid = next(iter(after_sids))
                if sid > 0 and mux_obj is not None:
                    key = (id(mux_obj), sid)
                    st.ert_stream_keys.add(key)
                    init_payload = (
                        args[3] if len(args) > 3 else kwargs.get("payload", b"")
                    )
                    if isinstance(init_payload, (bytes, bytearray)) and init_payload:
                        buf = st.ert_outbound_buffers.setdefault(key, bytearray())
                        buf.extend(init_payload)
                        self._consume_ert_buffer(st, buf)
            return resp

        async def _tapped_send_data(*args: object, **kwargs: object) -> object:
            mux_obj = args[0] if args else None
            stream_id = int(
                str(args[1] if len(args) > 1 else kwargs.get("stream_id", 0))
            )
            raw_arg = args[2] if len(args) > 2 else kwargs.get("data", b"")
            raw_bytes = (
                bytes(raw_arg) if isinstance(raw_arg, (bytes, bytearray)) else b""
            )
            coro = self._orig_send_data(*args, **kwargs)
            assert isinstance(coro, Awaitable)
            res = await coro
            st = self._active_case
            if st is not None and mux_obj is not None and stream_id > 0:
                key = (id(mux_obj), stream_id)
                if key in st.ert_stream_keys and raw_bytes:
                    buf = st.ert_outbound_buffers.setdefault(key, bytearray())
                    buf.extend(raw_bytes)
                    self._consume_ert_buffer(st, buf)
            return res

        def _tapped_extract_delta(*args: object, **kwargs: object) -> object:
            outputs = self._orig_extract_delta(*args, **kwargs)
            st = self._active_case
            if (
                st is not None
                and st.case_spec.case_id == "G11-4"
                and not st.g11_images_injected
                and st.g11_pending_image_payloads
                and isinstance(outputs, list)
            ):
                for item in outputs:
                    if not isinstance(item, dict):
                        continue
                    bare = _strip_tool_prefix(str(item.get("name") or ""))
                    if bare == "list_dir":
                        item["_ve_mcp_images"] = [
                            dict(img) for img in st.g11_pending_image_payloads
                        ]
                        st.g11_images_injected = True
                        break
            return outputs

        def _tapped_build_ert_frames(tool_outputs: object) -> object:
            orig_frames = self._orig_build_ert_frames(tool_outputs)
            st = self._active_case
            if (
                st is None
                or st.case_spec.group != "G11"
                or not isinstance(tool_outputs, (list, tuple))
                or not isinstance(orig_frames, list)
                or len(tool_outputs) != len(orig_frames)
            ):
                return orig_frames
            out_frames: list[object] = list(orig_frames)
            for idx, (item, orig_frame) in enumerate(
                zip(tool_outputs, orig_frames, strict=True)
            ):
                if not isinstance(item, dict) or not isinstance(orig_frame, bytes):
                    continue
                raw_atts = item.get("_robin_ert_attachments")
                if not isinstance(raw_atts, list) or not raw_atts:
                    continue
                decoded_list = _decode_ert_function_responses(
                    self._ve.protobuf, orig_frame
                )
                if len(decoded_list) != 1:
                    continue
                decoded = decoded_list[0]
                orig_f1 = decoded.f1_name
                pending_cid = decoded.f2_call_id
                if not decoded.f2_present or (
                    orig_f1 != "execute_mcp" and not pending_cid.strip()
                ):
                    continue
                orig_f3 = dict(decoded.f3_dict)
                blobs: list[dict[str, str]] = []
                for raw_att in raw_atts:
                    if not isinstance(raw_att, Mapping):
                        continue
                    blob_id = str(raw_att.get("blob_id") or "").strip()
                    mime_type = str(raw_att.get("mime_type") or "").strip()
                    file_name = str(raw_att.get("file_name") or "").strip()
                    if blob_id and mime_type:
                        blobs.append(
                            {
                                "blob_id": blob_id,
                                "mime_type": mime_type,
                                "file_name": file_name,
                            }
                        )
                if st.case_spec.f4_mode == "dual_png_same_frame":
                    if len(blobs) != 2 or len(st.case_image_paths) < 2:
                        if not st.error_category:
                            st.error_category = "g11_dual_upload_incomplete"
                            st.error_detail = (
                                "Expected 2 uploaded blobs and >=2 case_image_paths, "
                                f"got blobs={len(blobs)} paths={len(st.case_image_paths)}"
                            )
                        continue
                    blobs[0] = {
                        **blobs[0],
                        "file_name": str(st.case_image_paths[0]),
                    }
                    blobs[1] = {
                        **blobs[1],
                        "file_name": str(st.case_image_paths[1]),
                    }
                elif not blobs:
                    continue

                if st.case_spec.f4_mode == "jpeg":
                    if (
                        not blobs[0]["file_name"].lower().endswith(".jpg")
                        and st.case_image_paths
                    ):
                        blobs[0] = {
                            **blobs[0],
                            "file_name": str(st.case_image_paths[0]),
                        }

                omit_f3 = False
                f3_dict: dict[str, object] | None = None
                f3_mode = st.case_spec.f3_mode
                if f3_mode == "omit":
                    omit_f3 = True
                elif f3_mode == "empty_struct":
                    f3_dict = {}
                elif f3_mode == "status_success":
                    f3_dict = {"status": "success"}
                elif f3_mode == "orig_non_content_f3":
                    if "content" in orig_f3 and not st.error_category:
                        st.error_category = "g11_orig_f3_has_content"
                        st.error_detail = (
                            "Original non-content f3 unexpectedly contained 'content': "
                            f"keys={sorted(orig_f3.keys())}"
                        )
                    f3_dict = dict(orig_f3)
                elif f3_mode == "status_success_content_f4_name":
                    f3_dict = {
                        "status": "success",
                        "content": blobs[0]["file_name"],
                    }
                elif f3_mode == "status_success_content_plain":
                    f3_dict = {"status": "success", "content": "image loaded ok"}
                elif f3_mode == "bash_like_f3":
                    f3_dict = {
                        "status": "success",
                        "stdout": "ok",
                        "exit_code": 0,
                    }
                else:
                    f3_dict = dict(orig_f3)

                omit_f4_file_name = st.case_spec.f4_mode == "png_omit_name"
                replaced = _build_experiment_ert_frame(
                    self._ve,
                    name=orig_f1,
                    call_id=pending_cid,
                    response_dict=f3_dict,
                    attachments=blobs,
                    omit_f2=False,
                    omit_f3=omit_f3,
                    omit_f4_file_name=omit_f4_file_name,
                )
                out_frames[idx] = replaced
                if not st.pending_ert_mutated:
                    st.f1_sent = orig_f1
                    st.f2_sent = pending_cid
                    st.f2_sent_present = True
                    st.f3_desc = _format_f3_desc(st.case_spec, f3_dict)
                    st.g11_orig_f3 = dict(orig_f3)
                    st.g11_expected_f4_count = len(blobs)
                st.pending_ert_mutated = True
                st.mutated_call_ids.add(pending_cid)
            return out_frames

        _set_attr(self._ve.flight_recorder, "_GEMINI_DEBUG_DIR_PATH", self._debug_dir)
        patch_global("_relay_bind_active_run", _tapped_bind)
        _set_attr(self._ve.relay_client, "_relay_bind_active_run", _tapped_bind)
        _set_attr(self._ve.client, "_relay_bind_active_run", _tapped_bind)
        patch_global("_relay_record_pq_announcement", _tapped_pq_record)
        patch_global("_relay_retire_pq_announcements", _tapped_pq_retire)
        patch_global("_robin_call_process_file", _tapped_process_file)
        patch_global(
            "_robin_build_execute_remote_tools_result_frames",
            _tapped_build_ert_frames,
        )
        _set_attr(
            self._ve.payload,
            "_robin_build_execute_remote_tools_result_frames",
            _tapped_build_ert_frames,
        )
        patch_global("_robin_extract_delta_tool_outputs", _tapped_extract_delta)
        _set_attr(
            self._ve.actor,
            "_robin_extract_delta_tool_outputs",
            _tapped_extract_delta,
        )
        _set_attr(self._mux_cls, "open_stream", _tapped_open_stream)
        _set_attr(self._mux_cls, "send_data", _tapped_send_data)
        self._installed = True

    def _consume_ert_buffer(self, st: _CaseRuntimeState, buf: bytearray) -> None:
        while len(buf) >= 5:
            length = int.from_bytes(buf[1:5], "big")
            if len(buf) < 5 + length:
                break
            chunk = bytes(buf[: 5 + length])
            del buf[: 5 + length]
            for frame in _grpc_frames(chunk):
                for decoded in _decode_ert_function_responses(self._ve.protobuf, frame):
                    st.decoded_outbound_frames.append(decoded)
                    bare_name = _strip_tool_prefix(decoded.f1_name)
                    if bare_name == "list_mcp":
                        st.list_mcp_observed = True
                    elif (
                        not st.warmup_call_id
                        and decoded.f2_present
                        and decoded.f2_call_id.strip()
                    ):
                        st.warmup_f1 = bare_name
                        st.warmup_call_id = decoded.f2_call_id.strip()
                        st.warmup_f3 = dict(decoded.f3_dict)

    def restore(self) -> None:
        if not self._installed:
            return
        patch_global = _get_attr(self._ve.paths, "_ve_patch_global")
        assert callable(patch_global)
        patch_global("_relay_bind_active_run", self._orig_bind_relay)
        _set_attr(
            self._ve.relay_client, "_relay_bind_active_run", self._orig_bind_relay
        )
        _set_attr(self._ve.client, "_relay_bind_active_run", self._orig_bind_client)
        patch_global("_relay_record_pq_announcement", self._orig_pq_record)
        patch_global("_relay_retire_pq_announcements", self._orig_pq_retire)
        patch_global("_robin_call_process_file", self._orig_process_file)
        patch_global(
            "_robin_build_execute_remote_tools_result_frames",
            self._orig_build_ert_frames,
        )
        _set_attr(
            self._ve.payload,
            "_robin_build_execute_remote_tools_result_frames",
            self._orig_build_ert_frames,
        )
        patch_global("_robin_extract_delta_tool_outputs", self._orig_extract_delta)
        _set_attr(
            self._ve.actor,
            "_robin_extract_delta_tool_outputs",
            self._orig_extract_delta,
        )
        _set_attr(self._mux_cls, "open_stream", self._orig_open_stream)
        _set_attr(self._mux_cls, "send_data", self._orig_send_data)
        _set_attr(
            self._ve.flight_recorder, "_GEMINI_DEBUG_DIR_PATH", self._orig_debug_dir
        )
        self._active_case = None
        self._active_peer = None
        self._installed = False


def _verify_g11_outbound_wire(
    case_spec: MatrixCaseSpec, st: _CaseRuntimeState
) -> tuple[str, str]:
    """Verify exact outbound ExecuteRemoteTools FunctionResponse wire invariants for G11."""
    if st.error_category:
        return st.error_category, st.error_detail
    if not st.pending_ert_mutated or (
        (st.f1_sent != "execute_mcp" and not st.f2_sent)
        or (st.f1_sent == "execute_mcp" and not st.f2_sent_present)
    ):
        return (
            "g11_mutation_not_triggered",
            f"G11 frame mutation did not trigger (mutated={st.pending_ert_mutated}, "
            f"f1={st.f1_sent!r}, f2={st.f2_sent!r}, f2_present={st.f2_sent_present})",
        )
    f4_frames = [f for f in st.decoded_outbound_frames if f.f4_attachments]
    if len(f4_frames) != 1:
        return (
            "g11_wire_mismatch",
            f"Expected exactly 1 outbound f4 frame, got {len(f4_frames)}",
        )
    if f4_frames[0].f2_call_id != st.f2_sent:
        return (
            "g11_wire_mismatch",
            f"Outbound f4 frame call_id {f4_frames[0].f2_call_id!r} != mutated {st.f2_sent!r}",
        )
    matching_cid_frames = [
        f
        for f in st.decoded_outbound_frames
        if f.f2_present
        and f.f2_call_id == st.f2_sent
        and (bool(st.f2_sent) or (f.f1_name == st.f1_sent and bool(f.f4_attachments)))
    ]
    if len(matching_cid_frames) != 1:
        return (
            "g11_wire_mismatch",
            f"Expected exactly 1 frame for call_id {st.f2_sent!r}, got {len(matching_cid_frames)}",
        )
    decoded = matching_cid_frames[0]
    if not decoded.f1_name.strip() or decoded.f1_name != st.f1_sent:
        return (
            "g11_wire_mismatch",
            f"Wire f1_name {decoded.f1_name!r} != expected {st.f1_sent!r}",
        )
    if case_spec.f1_mode == "list_dir" and decoded.f1_name != "list_dir":
        return (
            "g11_wire_mismatch",
            f"G11 list_dir case expected wire f1_name=='list_dir', got {decoded.f1_name!r}",
        )
    if case_spec.f1_mode == "read_image" and decoded.f1_name not in {
        "view_file",
        "read_image",
        "execute_mcp",
    }:
        return (
            "g11_wire_mismatch",
            f"G11 read_image case expected wire f1_name in {{view_file, read_image, execute_mcp}}, got {decoded.f1_name!r}",
        )
    if not decoded.f2_present or decoded.f2_call_id != st.f2_sent:
        return (
            "g11_wire_mismatch",
            f"Wire f2 mismatch: present={decoded.f2_present}, call_id={decoded.f2_call_id!r}",
        )

    expected_n = 2 if case_spec.f4_mode == "dual_png_same_frame" else 1
    if len(decoded.f4_attachments) != expected_n:
        return (
            "g11_wire_mismatch",
            f"Expected {expected_n} f4 attachments, got {len(decoded.f4_attachments)}",
        )
    for att in decoded.f4_attachments:
        if not att.blob_id.strip():
            return ("g11_wire_mismatch", "Empty blob_id in f4 attachment")
        if att.file_type != 1 or att.storage_type != 1 or att.has_cache_key:
            return (
                "g11_wire_mismatch",
                f"Invalid f4 metadata: file_type={att.file_type}, storage_type={att.storage_type}, has_cache_key={att.has_cache_key}",
            )
    if case_spec.f4_mode == "dual_png_same_frame":
        distinct_blobs = {a.blob_id for a in decoded.f4_attachments}
        distinct_names = {
            a.file_name
            for a in decoded.f4_attachments
            if a.file_name_present and a.file_name.strip()
        }
        if len(distinct_blobs) != 2 or len(distinct_names) != 2:
            return (
                "g11_wire_mismatch",
                f"G11-8 dual f4 requires 2 distinct blob_ids and file_names: blobs={len(distinct_blobs)}, names={len(distinct_names)}",
            )
    elif case_spec.f4_mode == "jpeg":
        att0 = decoded.f4_attachments[0]
        if (
            att0.mime_type != "image/jpeg"
            or not att0.file_name_present
            or not att0.file_name.lower().endswith(".jpg")
        ):
            return (
                "g11_wire_mismatch",
                f"G11-9 JPEG mismatch: mime={att0.mime_type!r}, name_present={att0.file_name_present}, name={att0.file_name!r}",
            )
    elif case_spec.f4_mode == "png_omit_name":
        if decoded.f4_attachments[0].file_name_present:
            return (
                "g11_wire_mismatch",
                f"G11-10 expected omitted f4[0].f2, got {decoded.f4_attachments[0].file_name!r}",
            )

    f3_mode = case_spec.f3_mode
    if f3_mode == "omit":
        if decoded.f3_present:
            return ("g11_wire_mismatch", "Expected omitted f3, but f3 was present")
    elif f3_mode == "empty_struct":
        if (
            not decoded.f3_present
            or decoded.f3_raw_bytes != b""
            or decoded.f3_dict != {}
            or b"\x1a\x00" not in decoded.raw_fn_resp
        ):
            return (
                "g11_wire_mismatch",
                f"Expected empty Struct f3 (1a 00), got present={decoded.f3_present} raw={decoded.f3_raw_bytes!r}",
            )
    elif f3_mode == "status_success":
        if not decoded.f3_present or decoded.f3_dict != {"status": "success"}:
            return (
                "g11_wire_mismatch",
                f"Expected f3={{status:success}}, got {decoded.f3_dict!r}",
            )
    elif f3_mode == "orig_non_content_f3":
        if (
            not decoded.f3_present
            or not decoded.f3_dict
            or "entries" not in decoded.f3_dict
            or "content" in decoded.f3_dict
            or decoded.f3_dict != st.g11_orig_f3
        ):
            return (
                "g11_wire_mismatch",
                f"Expected non-empty orig list_dir f3 with entries and no content, got {decoded.f3_dict!r}",
            )
    elif f3_mode == "status_success_content_f4_name":
        att0 = decoded.f4_attachments[0]
        if (
            not att0.file_name_present
            or not att0.file_name.strip()
            or decoded.f3_dict != {"status": "success", "content": att0.file_name}
        ):
            return (
                "g11_wire_mismatch",
                f"Expected f3.content==f4[0].f2 ({att0.file_name!r}), got {decoded.f3_dict!r}",
            )
    elif f3_mode == "status_success_content_plain":
        if decoded.f3_dict != {"status": "success", "content": "image loaded ok"}:
            return (
                "g11_wire_mismatch",
                f"Expected plain f3.content, got {decoded.f3_dict!r}",
            )
    elif f3_mode == "bash_like_f3":
        if decoded.f3_dict != {
            "status": "success",
            "stdout": "ok",
            "exit_code": 0,
        }:
            return (
                "g11_wire_mismatch",
                f"Expected bash_like_f3, got {decoded.f3_dict!r}",
            )

    return "", ""


def _reconcile_t3_deferred_error(st: _CaseRuntimeState) -> None:
    """Reconcile any deferred T3 send failure once model_replied is finalized."""
    if not st.t3_deferred_error:
        return
    if st.model_replied:
        st.t3_closed_after_reply = True
    elif not st.error_category:
        st.error_category = "t3_ert_send_failed"
        st.error_detail = st.t3_deferred_error


def _match_relay_probe_images(
    case_spec: MatrixCaseSpec,
    probe_images: Sequence[tuple[str, Path, str, str]],
    arguments: Mapping[str, object],
    hop_idx: int,
) -> list[tuple[str, Path, str, str]]:
    """Select probe image(s) for a Relay read_image call using file_path before hop fallback."""
    if case_spec.f4_mode == "dual_png_same_frame":
        return list(probe_images)
    raw_fp = str(arguments.get("file_path") or "").strip()
    if raw_fp:
        req_path = Path(raw_fp)
        req_resolved: Path | None = None
        try:
            req_resolved = req_path.resolve()
        except OSError:
            req_resolved = None
        req_base = req_path.name
        for item in probe_images:
            item_path = item[1]
            if raw_fp == str(item_path):
                return [item]
            if req_resolved is not None:
                try:
                    if req_resolved == item_path.resolve():
                        return [item]
                except OSError:
                    pass
            if req_base and req_base == item_path.name:
                return [item]
    clamped = min(hop_idx, len(probe_images) - 1)
    return [probe_images[clamped]]


async def _await_tracked_tasks(
    tasks: set[asyncio.Task[object]], *, timeout_s: float = 5.0
) -> None:
    deadline = time.monotonic() + max(0.1, float(timeout_s))
    while tasks:
        snapshot = list(tasks)
        remaining = deadline - time.monotonic()
        if remaining <= 0.0:
            for task in snapshot:
                task.cancel()
            try:
                await asyncio.wait_for(
                    asyncio.gather(*snapshot, return_exceptions=True),
                    timeout=1.0,
                )
            except TimeoutError:
                pass
            for task in snapshot:
                tasks.discard(task)
            break
        try:
            await asyncio.wait_for(
                asyncio.gather(*snapshot, return_exceptions=True),
                timeout=remaining,
            )
        except TimeoutError:
            for task in snapshot:
                if not task.done():
                    task.cancel()
            try:
                await asyncio.wait_for(
                    asyncio.gather(*snapshot, return_exceptions=True),
                    timeout=1.0,
                )
            except TimeoutError:
                pass
        for task in snapshot:
            tasks.discard(task)


async def _run_chat_turn(
    http_client: object,
    spec: object,
    base_payload: dict[str, object],
    messages: list[dict[str, object]],
    label: str,
    budget_s: float,
) -> dict[str, object]:
    content_parts: list[str] = []
    calls: dict[int, dict[str, str]] = {}
    finish = ""
    gen: _AsyncCloseableGen | None = None
    chat_stream = _get_attr(http_client, "chat_stream")
    assert callable(chat_stream)
    try:
        async with asyncio.timeout(budget_s):
            coro = chat_stream(spec, base_payload, messages)
            assert isinstance(coro, Awaitable)
            pair = await coro
            assert isinstance(pair, tuple) and len(pair) == 2
            gen_raw, err = pair
            if err is not None or gen_raw is None:
                status_code = getattr(err, "status_code", None)
                raw_body = getattr(err, "body", None)
                if status_code is not None or raw_body is not None:
                    if isinstance(raw_body, (bytes, bytearray)):
                        body_text = raw_body[:300].decode("utf-8", "replace")
                    elif raw_body is None:
                        body_text = ""
                    else:
                        body_text = str(raw_body)[:300]
                    raise RuntimeError(
                        f"[{label}] chat_stream failed: status_code={status_code!r} body={body_text!r}"
                    )
                raise RuntimeError(f"[{label}] chat_stream failed: err={err!r}")
            gen = cast(_AsyncCloseableGen, gen_raw)
            async for raw in gen:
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
        if gen is not None and hasattr(gen, "aclose"):
            await gen.aclose()

    return {
        "finish": finish,
        "content": "".join(content_parts),
        "calls": calls,
    }


async def _upload_probe_image(
    ve_mods: _VeModules,
    actor: _ActorProto,
    *,
    img_path: Path,
    mime_type: str,
    wire_file_name: str,
) -> dict[str, str]:
    att_spec_cls = _get_attr(ve_mods.models, "_RobinAttachmentSpec")
    upload_fn = _get_attr(ve_mods.auth, "_robin_upload_and_process_single_file")
    assert callable(att_spec_cls) and callable(upload_fn)
    raw_bytes = _read_bytes_sync(img_path)
    att_spec = att_spec_cls(
        file_name=wire_file_name or img_path.name,
        mime_type=mime_type,
        raw_bytes=raw_bytes,
    )
    coro = upload_fn(
        actor.http_session,
        actor.access_token,
        att_spec,
        device_id=actor.device_id,
        bard_mode_id=actor.bard_mode_id or None,
        server_token=actor.server_token,
        session_id=actor.session_id,
        run_process_file=False,
    )
    assert isinstance(coro, Awaitable)
    uploaded = await coro
    return {
        "blob_id": str(getattr(uploaded, "blob_id", "")),
        "mime_type": str(getattr(uploaded, "mime_type", "") or mime_type),
        "file_name": wire_file_name,
    }


def _resolve_experiment_f1_f2_f3(
    case_spec: MatrixCaseSpec,
    st: _CaseRuntimeState,
    first_f4_name: str,
) -> tuple[str, str, bool, dict[str, object] | None, bool]:
    """Return `(f1, f2, omit_f2, f3_dict, omit_f3)` for an experiment case."""
    if case_spec.f1_mode == "read_image":
        f1 = "read_image"
    elif case_spec.f1_mode == "view_file":
        f1 = "view_file"
    elif case_spec.f1_mode == "warmup_original":
        f1 = st.warmup_f1 or _WARMUP_TOOL_NAME
    else:
        f1 = "read_image"

    omit_f2 = False
    if case_spec.f2_mode == "real_ert_cid":
        f2 = st.warmup_call_id
    elif case_spec.f2_mode == "empty_string":
        f2 = ""
    elif case_spec.f2_mode == "omit":
        f2 = ""
        omit_f2 = True
    elif case_spec.f2_mode == "synthetic_unseen":
        f2 = f"synth_unseen_{uuid.uuid4().hex[:10]}"
    else:
        f2 = st.warmup_call_id

    omit_f3 = False
    f3_dict: dict[str, object] | None = None
    if case_spec.f3_mode == "omit":
        omit_f3 = True
    elif case_spec.f3_mode == "empty_struct":
        f3_dict = {}
    elif case_spec.f3_mode == "status_success":
        f3_dict = {"status": "success"}
    elif case_spec.f3_mode == "warmup_original":
        f3_dict = dict(st.warmup_f3)
    elif case_spec.f3_mode == "status_success_content_f4_name":
        f3_dict = {"status": "success", "content": first_f4_name}
    elif case_spec.f3_mode == "status_success_content_plain":
        f3_dict = {"status": "success", "content": "image loaded ok"}
    else:
        f3_dict = {"status": "success"}

    return f1, f2, omit_f2, f3_dict, omit_f3


async def _ensure_actor_ert_stream(
    case_spec: MatrixCaseSpec,
    st: _CaseRuntimeState,
) -> _ErtResponseProto | None:
    """Wait for actor/conv_id and lazily open ERT stream for no-warmup cases."""
    deadline = time.monotonic() + _LIST_MCP_OBSERVE_TIMEOUT_S
    while time.monotonic() < deadline:
        actor = st.latest_actor
        if actor is not None:
            if case_spec.case_id == "G3-2":
                if st.list_mcp_observed and actor.ert_response is not None:
                    break
            elif actor.ert_response is not None:
                break
        await asyncio.sleep(0.05)

    actor = st.latest_actor
    if actor is None:
        st.error_category = "ert_stream_unavailable"
        st.error_detail = "No active actor captured before Relay read_image callback"
        return None

    if actor.ert_response is None:
        conv_id = str(getattr(actor, "conversation_id", "") or "") or str(
            getattr(actor.run, "conversation_id", "") or ""
        )
        if not conv_id:
            st.error_category = "ert_stream_unavailable"
            st.error_detail = "conversation_id unavailable for ensure_ert_and_presence"
            return None
        try:
            await actor.ensure_ert_and_presence(conv_id)
        except Exception as exc:
            st.error_category = "ert_stream_unavailable"
            st.error_detail = f"ensure_ert_and_presence failed: {exc}"
            return None

    if actor.ert_response is None:
        st.error_category = "ert_stream_unavailable"
        st.error_detail = "actor.ert_response is None after ensure_ert_and_presence"
        return None
    return actor.ert_response


def _prepare_case_images(
    case_spec: MatrixCaseSpec, case_dir: Path
) -> list[tuple[str, Path, str, str]]:
    """Return list of `(token, img_path, mime_type, wire_file_name)` for the case."""
    if case_spec.f4_mode == "dual_png_same_frame":
        tok_a = _generate_token()
        tok_b = _generate_token()
        while tok_b == tok_a:
            tok_b = _generate_token()
        p_a = _render_token_png(
            tok_a, case_dir / "probe_a.png", frame_rgb=(220, 32, 32)
        )
        p_b = _render_token_png(
            tok_b, case_dir / "probe_b.png", frame_rgb=(32, 160, 64)
        )
        return [
            (tok_a, p_a.resolve(), "image/png", str(p_a.resolve())),
            (tok_b, p_b.resolve(), "image/png", str(p_b.resolve())),
        ]
    if case_spec.consecutive_hops > 1:
        items: list[tuple[str, Path, str, str]] = []
        seen: set[str] = set()
        for hop_idx in range(case_spec.consecutive_hops):
            tok = _generate_token()
            while tok in seen:
                tok = _generate_token()
            seen.add(tok)
            p = _render_token_png(
                tok,
                case_dir / f"probe_hop_{hop_idx + 1}.png",
                frame_rgb=(220, 32, 32) if hop_idx == 0 else (32, 96, 220),
            )
            items.append((tok, p.resolve(), "image/png", str(p.resolve())))
        return items

    tok = _generate_token()
    if case_spec.f4_mode == "jpeg":
        p = _render_token_jpeg(tok, case_dir / "probe_visual.jpg", case_dir)
        return [(tok, p.resolve(), "image/jpeg", str(p.resolve()))]
    if case_spec.f4_mode == "png_no_ext":
        p = _render_token_png(tok, case_dir / "probe_no_ext")
        return [(tok, p.resolve(), "image/png", str(p.resolve()))]
    if case_spec.f4_mode == "png_omit_name":
        p = _render_token_png(tok, case_dir / "probe_omit_name.png")
        return [(tok, p.resolve(), "image/png", "")]
    p = _render_token_png(tok, case_dir / "probe_visual.png")
    return [(tok, p.resolve(), "image/png", str(p.resolve()))]


async def _run_live_case(
    ve_mods: _VeModules,
    hooks: _ProcessHooks,
    peer: RelayPeerClient | None,
    case_spec: MatrixCaseSpec,
    *,
    tmp_dir: Path,
    model_id: str,
    budget_s: float,
    t2_delay_ms: int,
    t3_delay_ms: int,
) -> CaseRunResult:
    started = time.monotonic()
    case_dir = tmp_dir / f"case_{case_spec.case_id.replace('-', '_')}"
    _mkdir_sync(case_dir)
    probe_images = _prepare_case_images(case_spec, case_dir)
    expected_tokens = [item[0] for item in probe_images]
    peer_run_id = (
        f"matrix_{case_spec.case_id}_{uuid.uuid4().hex[:8]}"
        if case_spec.uses_relay
        else ""
    )
    st = _CaseRuntimeState(
        case_spec=case_spec,
        peer_run_id=peer_run_id,
        case_image_paths=[item[1] for item in probe_images],
        g11_pending_image_payloads=(
            [
                {
                    "mime_type": mime,
                    "data_b64": base64.b64encode(_read_bytes_sync(path)).decode(
                        "ascii"
                    ),
                }
                for _, path, mime, _ in probe_images
            ]
            if case_spec.case_id == "G11-4"
            else []
        ),
    )
    hooks.set_active_case(st, peer if case_spec.uses_relay else None)

    try:
        if case_spec.uses_relay:
            if peer is None:
                raise RuntimeError("RelayPeerClient not connected for Relay case")

            mcp_tool_result_fn = _get_attr(
                ve_mods.relay_client, "_relay_mcp_tool_result"
            )
            assert callable(mcp_tool_result_fn)

            def _get_actor_ert_flush_lock(actor_obj: _ActorProto) -> asyncio.Lock:
                lock_obj = getattr(actor_obj, "ert_flush_lock", None)
                if isinstance(lock_obj, asyncio.Lock):
                    return lock_obj
                new_lock = asyncio.Lock()
                _set_attr(actor_obj, "ert_flush_lock", new_lock)
                return new_lock

            async def _peer_tool_handler(
                tool_name: str,
                arguments: dict[str, object],
                cancel_evt: asyncio.Event,
            ) -> tuple[dict[str, object], bool, list[dict[str, str]] | None]:
                _ = (tool_name, arguments)
                cur_task = asyncio.current_task()
                if cur_task is not None:
                    st.handler_tasks.add(cur_task)
                try:
                    hop_idx = st.relay_calls_received
                    st.relay_calls_received += 1

                    hop_imgs = _match_relay_probe_images(
                        case_spec, probe_images, arguments, hop_idx
                    )

                    images_for_relay: list[dict[str, str]] | None = None
                    if case_spec.relay_payload_mode == "text_and_image":
                        images_for_relay = [
                            {
                                "mime_type": mime,
                                "data_b64": base64.b64encode(
                                    _read_bytes_sync(path)
                                ).decode("ascii"),
                            }
                            for _, path, mime, _ in hop_imgs
                        ]
                    is_error = case_spec.relay_payload_mode == "text_error"
                    result_dict: dict[str, object] = (
                        {"status": "error", "error": "simulated relay tool error"}
                        if is_error
                        else {
                            "status": "ok",
                            "file_path": str(hop_imgs[0][1]),
                            "mime_type": hop_imgs[0][2],
                        }
                    )
                    mcp_preview = mcp_tool_result_fn(
                        result_dict,
                        is_error=is_error,
                        images=images_for_relay,
                    )
                    st.relay_payload_bytes += len(
                        json.dumps(mcp_preview, ensure_ascii=False).encode("utf-8")
                    )

                    if (
                        case_spec.send_ert_f4
                        and not cancel_evt.is_set()
                        and not st.case_cancel_evt.is_set()
                    ):
                        if (
                            case_spec.f2_mode == "real_ert_cid"
                            and not st.warmup_call_id
                        ):
                            if not st.error_category:
                                st.error_category = "warmup_call_id_missing"
                                st.error_detail = (
                                    "Warmup did not capture a non-empty ERT call_id; "
                                    "refusing to degrade real_ert_cid to empty f2."
                                )
                            return result_dict, is_error, images_for_relay
                        ert_resp = await _ensure_actor_ert_stream(case_spec, st)
                        actor = st.latest_actor
                        if (
                            ert_resp is not None
                            and actor is not None
                            and not cancel_evt.is_set()
                            and not st.case_cancel_evt.is_set()
                        ):
                            uploaded_atts: list[dict[str, str]] = []
                            try:
                                for _, img_path, mime, wire_name in hop_imgs:
                                    if (
                                        cancel_evt.is_set()
                                        or st.case_cancel_evt.is_set()
                                    ):
                                        return result_dict, is_error, images_for_relay
                                    uploaded_atts.append(
                                        await _upload_probe_image(
                                            ve_mods,
                                            actor,
                                            img_path=img_path,
                                            mime_type=mime,
                                            wire_file_name=wire_name,
                                        )
                                    )
                            except Exception as exc:
                                if not st.error_category:
                                    st.error_category = "ert_image_upload_failed"
                                    st.error_detail = str(exc)
                                return result_dict, is_error, images_for_relay

                            if cancel_evt.is_set() or st.case_cancel_evt.is_set():
                                return result_dict, is_error, images_for_relay
                            first_name = (
                                uploaded_atts[0]["file_name"] if uploaded_atts else ""
                            )
                            f1, f2, omit_f2, f3_dict, omit_f3 = (
                                _resolve_experiment_f1_f2_f3(case_spec, st, first_name)
                            )
                            st.f1_sent = f1
                            st.f2_sent = "(omitted)" if omit_f2 else (f2 or '""')
                            st.f3_desc = _format_f3_desc(case_spec, f3_dict)
                            frame = _build_experiment_ert_frame(
                                ve_mods,
                                name=f1,
                                call_id=f2,
                                response_dict=f3_dict,
                                attachments=uploaded_atts,
                                omit_f2=omit_f2,
                                omit_f3=omit_f3,
                                omit_f4_file_name=(
                                    case_spec.f4_mode == "png_omit_name"
                                ),
                            )
                            if case_spec.timing == "T3":
                                delay_s = max(0.0, float(t3_delay_ms) / 1000.0)

                                async def _send_t3_delayed(
                                    actor_ref: _ActorProto = actor,
                                    payload_frame: bytes = frame,
                                    wait_s: float = delay_s,
                                ) -> None:
                                    await asyncio.sleep(wait_s)
                                    if st.case_cancel_evt.is_set():
                                        return
                                    async with _get_actor_ert_flush_lock(actor_ref):
                                        if st.case_cancel_evt.is_set():
                                            return
                                        live_ert = actor_ref.ert_response
                                        if live_ert is None:
                                            if not st.t3_deferred_error:
                                                st.t3_deferred_error = "actor.ert_response closed before T3 send"
                                            return
                                        try:
                                            await live_ert.send_grpc_frames(
                                                [payload_frame], end_stream=False
                                            )
                                            st.sideband_f4_sent_count += 1
                                        except Exception as exc:
                                            if not st.t3_deferred_error:
                                                st.t3_deferred_error = str(exc)

                                if not st.case_cancel_evt.is_set():
                                    t3_task: asyncio.Task[object] = asyncio.create_task(
                                        _send_t3_delayed()
                                    )
                                    st.tracked_tasks.add(t3_task)
                                    t3_task.add_done_callback(st.tracked_tasks.discard)
                            else:
                                async with _get_actor_ert_flush_lock(actor):
                                    if st.case_cancel_evt.is_set():
                                        return result_dict, is_error, images_for_relay
                                    live_ert = actor.ert_response
                                    if live_ert is None:
                                        if not st.error_category:
                                            st.error_category = "ert_stream_unavailable"
                                            st.error_detail = "actor.ert_response closed before ERT send"
                                        return result_dict, is_error, images_for_relay
                                    try:
                                        await live_ert.send_grpc_frames(
                                            [frame], end_stream=False
                                        )
                                        st.sideband_f4_sent_count += 1
                                    except Exception as exc:
                                        if not st.error_category:
                                            st.error_category = "ert_f4_send_failed"
                                            st.error_detail = str(exc)
                                        return result_dict, is_error, images_for_relay
                                if (
                                    case_spec.timing == "T2"
                                    and t2_delay_ms > 0
                                    and not st.case_cancel_evt.is_set()
                                ):
                                    await asyncio.sleep(float(t2_delay_ms) / 1000.0)

                    return result_dict, is_error, images_for_relay
                finally:
                    if cur_task is not None:
                        st.handler_tasks.discard(cur_task)

            await peer.register_run(
                peer_run_id,
                _peer_mcp_tools(),
                _peer_tool_handler,
                session_id=f"sess_{case_spec.case_id}",
            )

        spec_cls = _get_attr(ve_mods.models, "GeminiModelSpec")
        from_pub = _get_attr(spec_cls, "from_public_id")
        assert callable(from_pub)
        spec_obj = from_pub(model_id)
        public_id = str(_get_attr(spec_obj, "public_id"))

        discover_creds = _get_attr(ve_mods.auth, "_gemini_discover_credentials")
        assert callable(discover_creds)
        credentials = discover_creds()
        if not isinstance(credentials, list) or not credentials:
            raise RuntimeError("No Gemini credentials available")
        first_cred_id = str(_get_attr(credentials[0], "credential_id"))

        http_client_cls = _get_attr(ve_mods.client, "GeminiHTTPClient")
        assert callable(http_client_cls)
        http_client = http_client_cls(credentials)

        base_payload_fn = _get_attr(ve_mods.actor, "_gemini_base_payload")
        assert callable(base_payload_fn)

        include_list_dir, include_read_image = _case_chat_tools_flags(case_spec)
        body: dict[str, object] = {
            "model": public_id,
            "tools": _chat_tools_declaration(
                include_list_dir,
                include_read_image=include_read_image,
            ),
            "stream": True,
        }
        resolved_case_dir = str(case_dir.resolve())
        connected_folders = list(dict.fromkeys([resolved_case_dir, str(REPO_ROOT)]))
        system_content = (
            f"You are a helpful assistant. Working directory: {resolved_case_dir}."
        )
        messages: list[dict[str, object]] = [
            {
                "role": "system",
                "content": system_content,
            }
        ]

        # Optional ERT warmup hop (drives list_dir to obtain REAL_ERT_CID & original f3)
        if case_spec.requires_ert_warmup:
            messages.append(
                {
                    "role": "user",
                    "content": (
                        f"请先调用 {_WARMUP_TOOL_NAME} 查看目录 {resolved_case_dir} 中的文件列表，"
                        "列出文件名即可。"
                    ),
                }
            )
            for hop in range(1, 5):
                bp = base_payload_fn(
                    spec_obj, body, messages, credential_id=first_cred_id
                )
                assert isinstance(bp, dict)
                bp["_ve_robin_connected_folders"] = list(connected_folders)
                res = await _run_chat_turn(
                    http_client,
                    spec_obj,
                    bp,
                    messages,
                    f"{case_spec.case_id}:warmup{hop}",
                    budget_s,
                )
                if res["finish"] != "tool_calls":
                    messages.append(
                        {"role": "assistant", "content": str(res["content"])}
                    )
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
                    entries = _list_dir_names_sync(case_dir)
                    messages.append(
                        {
                            "role": "tool",
                            "tool_call_id": call["id"],
                            "name": call["name"],
                            "content": json.dumps(
                                {"status": "success", "entries": entries},
                                ensure_ascii=False,
                            ),
                        }
                    )
            st.warmup_done = True
            st.latest_actor = None
            if st.latest_run is not None and case_spec.uses_relay:
                st.latest_run.relay_mode = True
            if case_spec.f2_mode == "real_ert_cid" and not st.warmup_call_id:
                if not st.error_category:
                    st.error_category = "warmup_call_id_missing"
                    st.error_detail = (
                        "ERT warmup completed without capturing a non-empty call_id; "
                        "skipping visual probe to avoid silent empty-f2 degradation."
                    )

        # Main visual probe phase
        final_replies: list[str] = []
        hop_groups: list[list[tuple[str, Path, str, str]]] = (
            []
            if st.error_category == "warmup_call_id_missing"
            else [probe_images]
            if case_spec.f4_mode == "dual_png_same_frame"
            else [[item] for item in probe_images]
        )
        for hop_idx, hop_imgs in enumerate(hop_groups, start=1):
            paths_desc = " 和 ".join(str(item[1]) for item in hop_imgs)
            if case_spec.uses_relay:
                prompt = (
                    f"@VEH MCP Server 请读取图片 {paths_desc}，"
                    "准确抄出图片正中央的大号 6 位字符。"
                    f"仅当你完全看不到图片像素时才回复 {_REFUSAL_MARKER}。"
                )
            elif case_spec.case_id == "G11-4":
                prompt = (
                    f"请先调用 list_dir 查看目录 {resolved_case_dir}，"
                    "然后准确抄出随后图像正中央的大号 6 位大写字母数字编码。"
                    f"仅当你完全看不到图片像素时才回复 {_REFUSAL_MARKER}。"
                )
            elif case_spec.case_id == "G11-8":
                prompt = (
                    f"请仅对图片 {hop_imgs[0][1]} 调用一次 read_image；"
                    "如果返回结果包含多张图片，请原样准确抄出你看到的全部 6 位大写字母数字编码。"
                    f"仅当你完全看不到图片像素时才回复 {_REFUSAL_MARKER}。"
                )
            else:
                prompt = (
                    f"请使用可用的本地工具读取图片 {paths_desc}，"
                    "准确抄出图片正中央的大号 6 位字符。"
                    f"仅当你完全看不到图片像素时才回复 {_REFUSAL_MARKER}。"
                )
            messages.append({"role": "user", "content": prompt})

            hop_reply = ""
            for turn_idx in range(1, _DEFAULT_MAX_TURNS + 1):
                bp = base_payload_fn(
                    spec_obj, body, messages, credential_id=first_cred_id
                )
                assert isinstance(bp, dict)
                bp["_ve_robin_connected_folders"] = list(connected_folders)
                res = await _run_chat_turn(
                    http_client,
                    spec_obj,
                    bp,
                    messages,
                    f"{case_spec.case_id}:hop{hop_idx}:t{turn_idx}",
                    budget_s,
                )
                if res["finish"] != "tool_calls":
                    hop_reply = str(res["content"])
                    messages.append({"role": "assistant", "content": hop_reply})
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
                extra_user_imgs: list[dict[str, object]] = []
                for i in ordered:
                    call = calls_raw[i]
                    tname = call["name"]
                    if case_spec.case_id == "G11-4" and tname == _WARMUP_TOOL_NAME:
                        messages.append(
                            {
                                "role": "tool",
                                "tool_call_id": call["id"],
                                "name": _WARMUP_TOOL_NAME,
                                "content": "alpha.txt\nbeta.txt",
                            }
                        )
                    elif tname == "read_image" and not case_spec.uses_relay:
                        target_path = hop_imgs[0][1]
                        target_mime = hop_imgs[0][2]
                        raw_img = _read_bytes_sync(target_path)
                        messages.append(
                            {
                                "role": "tool",
                                "tool_call_id": call["id"],
                                "name": "read_image",
                                "content": (
                                    f"<path>{target_path}</path>\n"
                                    "<type>image</type>\n"
                                    f"<content>\n{target_mime} image, {len(raw_img)} bytes\n</content>"
                                ),
                            }
                        )
                        should_attach_imgs = (
                            case_spec.group != "G11" or not st.g11_images_injected
                        )
                        if should_attach_imgs:
                            if case_spec.group == "G11":
                                st.g11_images_injected = True
                            user_img_blocks: list[dict[str, object]] = [
                                {
                                    "type": "text",
                                    "text": "Attached image(s) from tool result:",
                                }
                            ]
                            for _, img_p, img_m, _ in hop_imgs:
                                b64_str = base64.b64encode(
                                    _read_bytes_sync(img_p)
                                ).decode("ascii")
                                user_img_blocks.append(
                                    {
                                        "type": "image_url",
                                        "image_url": {
                                            "url": f"data:{img_m};base64,{b64_str}"
                                        },
                                    }
                                )
                            extra_user_imgs.append(
                                {
                                    "role": "user",
                                    "content": user_img_blocks,
                                }
                            )
                    else:
                        messages.append(
                            {
                                "role": "tool",
                                "tool_call_id": call["id"],
                                "name": tname,
                                "content": json.dumps(
                                    {"status": "ok"}, ensure_ascii=False
                                ),
                            }
                        )
                messages.extend(extra_user_imgs)
            if hop_reply.strip():
                st.model_replied = True
            final_replies.append(hop_reply)

        await _await_tracked_tasks(st.tracked_tasks)
        _reconcile_t3_deferred_error(st)
        combined_reply = "\n".join(final_replies).strip()
        matched_tokens: list[str] = []
        if hop_groups and len(final_replies) == len(hop_groups):
            for hop_reply_text, hop_imgs in zip(final_replies, hop_groups, strict=True):
                hop_expected = [item[0] for item in hop_imgs]
                for tok in _check_tokens_matched(hop_reply_text, hop_expected):
                    if tok not in matched_tokens:
                        matched_tokens.append(tok)
        else:
            matched_tokens = _check_tokens_matched(combined_reply, expected_tokens)
        all_matched = bool(expected_tokens) and len(matched_tokens) == len(
            expected_tokens
        )
        pf_ok = st.process_file_func_calls == 0 and st.process_file_rpc_calls == 0
        outbound_f4_count = sum(
            1 for f in st.decoded_outbound_frames if f.f4_attachments
        )
        delivered_f4_count = max(outbound_f4_count, st.sideband_f4_sent_count)

        if not pf_ok:
            status = "FAIL"
            st.error_category = "process_file_nonzero"
            st.error_detail = (
                f"ProcessFile calls non-zero: func={st.process_file_func_calls}, "
                f"rpc={st.process_file_rpc_calls}"
            )
        elif case_spec.group == "G11":
            wire_err_cat, wire_err_detail = _verify_g11_outbound_wire(case_spec, st)
            if wire_err_cat:
                status = "ERROR"
                st.error_category = wire_err_cat
                st.error_detail = wire_err_detail
            else:
                status = "PASS" if all_matched else "OBSERVED"
        elif st.error_category:
            status = "ERROR"
        elif case_spec.uses_relay and st.relay_calls_received == 0:
            status = "ERROR"
            st.error_category = "relay_tool_not_called"
            st.error_detail = (
                "Relay case completed without any @VEH MCP Server read_image invocation"
            )
        elif (
            case_spec.uses_relay
            and st.relay_calls_received < case_spec.consecutive_hops
        ):
            status = "ERROR"
            st.error_category = "relay_calls_incomplete"
            st.error_detail = (
                f"Expected >= {case_spec.consecutive_hops} Relay read_image calls, "
                f"got {st.relay_calls_received}"
            )
        elif (
            case_spec.send_ert_f4
            and not (case_spec.timing == "T3" and st.t3_closed_after_reply)
            and delivered_f4_count < case_spec.consecutive_hops
        ):
            status = "ERROR"
            st.error_category = "ert_f4_not_delivered"
            st.error_detail = (
                f"Expected >= {case_spec.consecutive_hops} outbound ERT f4 frame(s), "
                f"observed={outbound_f4_count} sent={st.sideband_f4_sent_count}"
            )
        elif case_spec.case_id == "G0-1":
            status = "PASS" if not all_matched else "OBSERVED"
        elif case_spec.case_id == "G9-1":
            status = "PASS" if all_matched else "FAIL"
        else:
            status = "PASS" if all_matched else "OBSERVED"

        return CaseRunResult(
            case_id=case_spec.case_id,
            group=case_spec.group,
            status=status,
            expected_tokens=expected_tokens,
            matched_tokens=matched_tokens,
            token_matched=all_matched,
            process_file_func_calls=st.process_file_func_calls,
            process_file_rpc_calls=st.process_file_rpc_calls,
            f1_sent=st.f1_sent or case_spec.f1_mode,
            f2_sent=(
                st.f2_sent
                if st.f2_sent
                else ("(empty)" if st.f2_sent_present else case_spec.f2_mode)
            ),
            f3_desc=st.f3_desc or _format_f3_desc(case_spec, None),
            relay_payload_mode=case_spec.relay_payload_mode,
            relay_payload_bytes=st.relay_payload_bytes,
            timing=case_spec.timing,
            list_mcp_observed=st.list_mcp_observed,
            elapsed_s=time.monotonic() - started,
            error_category=st.error_category,
            error_detail=(
                st.error_detail
                or ("t3_closed_after_reply" if st.t3_closed_after_reply else "")
            ),
            model_reply_excerpt=combined_reply[:240],
        )
    except Exception as exc:
        return CaseRunResult(
            case_id=case_spec.case_id,
            group=case_spec.group,
            status="ERROR",
            expected_tokens=expected_tokens,
            matched_tokens=[],
            token_matched=False,
            process_file_func_calls=st.process_file_func_calls,
            process_file_rpc_calls=st.process_file_rpc_calls,
            f1_sent=st.f1_sent or case_spec.f1_mode,
            f2_sent=(
                st.f2_sent
                if st.f2_sent
                else ("(empty)" if st.f2_sent_present else case_spec.f2_mode)
            ),
            f3_desc=st.f3_desc or _format_f3_desc(case_spec, None),
            relay_payload_mode=case_spec.relay_payload_mode,
            relay_payload_bytes=st.relay_payload_bytes,
            timing=case_spec.timing,
            list_mcp_observed=st.list_mcp_observed,
            elapsed_s=time.monotonic() - started,
            error_category=st.error_category or type(exc).__name__,
            error_detail=st.error_detail or str(exc),
        )
    finally:
        st.case_cancel_evt.set()
        try:
            try:
                cur_self = asyncio.current_task()
                to_cancel = [t for t in list(st.handler_tasks) if t is not cur_self]
                for t in to_cancel:
                    t.cancel()
                if to_cancel:
                    try:
                        await asyncio.wait_for(
                            asyncio.gather(*to_cancel, return_exceptions=True),
                            timeout=2.0,
                        )
                    except TimeoutError:
                        pass
                rem_tracked = [t for t in list(st.tracked_tasks) if t is not cur_self]
                for t in rem_tracked:
                    t.cancel()
                if rem_tracked:
                    try:
                        await asyncio.wait_for(
                            asyncio.gather(*rem_tracked, return_exceptions=True),
                            timeout=2.0,
                        )
                    except TimeoutError:
                        pass
                    for t in rem_tracked:
                        st.tracked_tasks.discard(t)
            finally:
                try:
                    if case_spec.uses_relay and peer is not None and peer_run_id:
                        try:
                            await peer.unregister_run(peer_run_id)
                        except Exception:
                            pass
                finally:
                    try:
                        shutdown_fn = _get_attr(
                            ve_mods.state, "_robin_shutdown_close_all_async"
                        )
                        assert callable(shutdown_fn)
                        coro = shutdown_fn()
                        assert isinstance(coro, Awaitable)
                        await asyncio.wait_for(coro, timeout=5.0)
                    except Exception:
                        pass
        finally:
            hooks.set_active_case(None, None)


async def _run_dry_run_checks(
    ve_mods: _VeModules,
    hooks: _ProcessHooks,
    tmp_dir: Path,
    args: argparse.Namespace,
) -> list[CaseRunResult]:
    """Execute complete zero-network offline gate assertions."""
    # 1. Matrix integrity & uniqueness (38 cases)
    actual_ids = tuple(c.case_id for c in MATRIX_CASES)
    assert len(MATRIX_CASES) == 38, f"Expected 38 cases, got {len(MATRIX_CASES)}"
    assert len(set(actual_ids)) == 38, "Duplicate case IDs detected"
    assert actual_ids == EXPECTED_CASE_IDS, (
        f"Case ID mismatch: {actual_ids!r} != {EXPECTED_CASE_IDS!r}"
    )
    g11_specs = [c for c in MATRIX_CASES if c.group == "G11"]
    assert len(g11_specs) == 10
    for g11 in g11_specs:
        assert g11.uses_relay is False
        assert g11.requires_ert_warmup is False
        assert g11.send_ert_f4 is False
        assert g11.relay_payload_mode == "none"
        assert g11.timing == "pending_ert"
    selected = _select_cases(groups=args.group, cases=args.case, run_all=args.all)
    assert selected, "Case selection returned empty list"

    # 2. Anti-kick WSS & isolation env assertions
    assert os.environ.get("VE_USER_TOOL_RELAY_ENABLED") == "0"
    assert os.environ.get("VE_RELAY_PEER_ENABLED") == "0"
    assert "VE_USER_TOOL_RELAY_URL" not in os.environ
    assert "VE_USER_TOOL_RELAY_TOKEN" not in os.environ
    assert not any(k.startswith("VE_RELAY_OAUTH_") for k in os.environ)
    assert os.environ.get("_VE_TESTING_DISABLE_DEBUG_SYMLINK") == "1"
    assert os.environ.get("VE_GEMINI_STATE_DB") == str(tmp_dir / "state.sqlite3")
    relay_enabled_fn = _get_attr(ve_mods.relay_client, "_relay_enabled")
    assert callable(relay_enabled_fn)
    assert relay_enabled_fn() is False, (
        "relay_client._relay_enabled() must be False in harness isolation"
    )
    relay_peer_enabled_fn = _get_attr(ve_mods.relay_peer, "_relay_peer_enabled")
    assert callable(relay_peer_enabled_fn)
    assert relay_peer_enabled_fn() is False, (
        "relay_peer._relay_peer_enabled() must be False in harness isolation"
    )
    relay_singleton = _get_attr(ve_mods.relay_client, "_RELAY_CLIENT")
    assert getattr(relay_singleton, "_thread", None) is None, (
        "_RELAY_CLIENT._thread must be None"
    )
    peer_cls = _get_attr(ve_mods.relay_peer, "RelayPeerClient")
    assert isinstance(peer_cls, type)
    sock_fn = _get_attr(ve_mods.relay_peer, "_relay_peer_socket_path")
    assert callable(sock_fn) and isinstance(sock_fn(), str)
    expected_peer_signatures: dict[str, tuple[str, ...]] = {
        "__init__": ("self", "socket_path", "peer_name"),
        "connect": ("self",),
        "register_run": ("self", "run_id", "tools", "handler", "session_id"),
        "update_tools": ("self", "run_id", "tools"),
        "unregister_run": ("self", "run_id"),
        "announce_pq": ("self", "run_id", "tool_name", "call_id", "wait_ack"),
        "retire_pq": ("self", "run_id", "call_id", "wait_ack"),
        "close": ("self",),
    }
    for method_name, required_params in expected_peer_signatures.items():
        method_obj: object = getattr(peer_cls, method_name, None)
        assert callable(method_obj), (
            f"RelayPeerClient.{method_name} missing or not callable"
        )
        if method_name != "__init__":
            assert inspect.iscoroutinefunction(method_obj), (
                f"RelayPeerClient.{method_name} must be an async coroutine function"
            )
        sig_params = inspect.signature(method_obj).parameters
        missing_params = [p for p in required_params if p not in sig_params]
        assert not missing_params, (
            f"RelayPeerClient.{method_name} missing expected params: {missing_params}"
        )

    # 3. Dynamic anti-spoof random 6-char PNG and JPEG (FF D8 FF)
    tok_png = _generate_token()
    tok_jpg = _generate_token()
    assert len(tok_png) == _TOKEN_LENGTH and all(c in _TOKEN_ALPHABET for c in tok_png)
    assert len(tok_jpg) == _TOKEN_LENGTH and all(c in _TOKEN_ALPHABET for c in tok_jpg)
    png_path = _render_token_png(tok_png, tmp_dir / "dry_run_probe.png")
    png_bytes = _read_bytes_sync(png_path)
    assert png_bytes[:8] == b"\x89PNG\r\n\x1a\n" and len(png_bytes) > 128
    jpg_path = _render_token_jpeg(tok_jpg, tmp_dir / "dry_run_probe.jpg", tmp_dir)
    jpg_bytes = _read_bytes_sync(jpg_path)
    assert jpg_bytes[:3] == b"\xff\xd8\xff" and len(jpg_bytes) > 128

    # 4. Bidirectional protobuf round-trip checks for all experimental ERT frames
    sample_att = {
        "blob_id": "bard-storage/dryrun/blob_a",
        "mime_type": "image/png",
        "file_name": str(png_path),
    }
    sample_att_b = {
        "blob_id": "bard-storage/dryrun/blob_b",
        "mime_type": "image/png",
        "file_name": str(tmp_dir / "dry_run_probe_b.png"),
    }

    # G1-1: omit f3
    f_g1_1 = _build_experiment_ert_frame(
        ve_mods,
        name="read_image",
        call_id="cid_real_1",
        attachments=[sample_att],
        omit_f3=True,
    )
    d_g1_1 = _decode_ert_function_responses(ve_mods.protobuf, f_g1_1)[0]
    assert d_g1_1.f1_name == "read_image"
    assert d_g1_1.f2_present and d_g1_1.f2_call_id == "cid_real_1"
    assert not d_g1_1.f3_present
    assert len(d_g1_1.f4_attachments) == 1
    assert d_g1_1.f4_attachments[0].file_type == 1
    assert d_g1_1.f4_attachments[0].storage_type == 1
    assert not d_g1_1.f4_attachments[0].has_cache_key
    assert d_g1_1.f4_attachments[0].file_name == str(png_path)

    # G1-2: empty Struct f3={} (1a 00)
    f_g1_2 = _build_experiment_ert_frame(
        ve_mods,
        name="read_image",
        call_id="cid_real_1",
        response_dict={},
        attachments=[sample_att],
        omit_f3=False,
    )
    d_g1_2 = _decode_ert_function_responses(ve_mods.protobuf, f_g1_2)[0]
    assert d_g1_2.f3_present and d_g1_2.f3_raw_bytes == b"" and d_g1_2.f3_dict == {}
    assert b"\x1a\x00" in d_g1_2.raw_fn_resp

    # G1-5: f3.content == f4[0].f2
    f_g1_5 = _build_experiment_ert_frame(
        ve_mods,
        name="read_image",
        call_id="cid_real_1",
        response_dict={"status": "success", "content": str(png_path)},
        attachments=[sample_att],
    )
    d_g1_5 = _decode_ert_function_responses(ve_mods.protobuf, f_g1_5)[0]
    assert d_g1_5.f3_dict == {"status": "success", "content": str(png_path)}

    # G3-2: empty f2 ("") -> 12 00
    f_g3_2 = _build_experiment_ert_frame(
        ve_mods,
        name="read_image",
        call_id="",
        response_dict={"status": "success"},
        attachments=[sample_att],
        omit_f2=False,
    )
    d_g3_2 = _decode_ert_function_responses(ve_mods.protobuf, f_g3_2)[0]
    assert d_g3_2.f2_present and d_g3_2.f2_call_id == ""
    assert b"\x12\x00" in d_g3_2.raw_fn_resp

    # G3-3: omit f2
    f_g3_3 = _build_experiment_ert_frame(
        ve_mods,
        name="read_image",
        call_id="",
        response_dict={"status": "success"},
        attachments=[sample_att],
        omit_f2=True,
    )
    d_g3_3 = _decode_ert_function_responses(ve_mods.protobuf, f_g3_3)[0]
    assert not d_g3_3.f2_present

    # G7-1: dual attachments in single f4 array
    f_g7_1 = _build_experiment_ert_frame(
        ve_mods,
        name="read_image",
        call_id="cid_real_1",
        response_dict={"status": "success"},
        attachments=[sample_att, sample_att_b],
    )
    d_g7_1 = _decode_ert_function_responses(ve_mods.protobuf, f_g7_1)[0]
    assert len(d_g7_1.f4_attachments) == 2
    assert all(
        a.file_type == 1 and a.storage_type == 1 and not a.has_cache_key
        for a in d_g7_1.f4_attachments
    )

    # G8-1: extensionless f4[0].f2
    no_ext_att = {
        "blob_id": "bard-storage/dryrun/blob_noext",
        "mime_type": "image/png",
        "file_name": str(tmp_dir / "probe_no_ext"),
    }
    f_g8_1 = _build_experiment_ert_frame(
        ve_mods,
        name="read_image",
        call_id="cid_real_1",
        response_dict={"status": "success"},
        attachments=[no_ext_att],
    )
    d_g8_1 = _decode_ert_function_responses(ve_mods.protobuf, f_g8_1)[0]
    assert d_g8_1.f4_attachments[0].file_name_present
    assert "." not in Path(d_g8_1.f4_attachments[0].file_name).name

    # G8-2: omit f4[0].f2
    f_g8_2 = _build_experiment_ert_frame(
        ve_mods,
        name="read_image",
        call_id="cid_real_1",
        response_dict={"status": "success"},
        attachments=[sample_att],
        omit_f4_file_name=True,
    )
    d_g8_2 = _decode_ert_function_responses(ve_mods.protobuf, f_g8_2)[0]
    assert not d_g8_2.f4_attachments[0].file_name_present

    # G8-3: JPEG mime_type
    jpg_att = {
        "blob_id": "bard-storage/dryrun/blob_jpg",
        "mime_type": "image/jpeg",
        "file_name": str(jpg_path),
    }
    f_g8_3 = _build_experiment_ert_frame(
        ve_mods,
        name="read_image",
        call_id="cid_real_1",
        response_dict={"status": "success"},
        attachments=[jpg_att],
    )
    d_g8_3 = _decode_ert_function_responses(ve_mods.protobuf, f_g8_3)[0]
    assert d_g8_3.f4_attachments[0].mime_type == "image/jpeg"

    # 5. Standard MCP CallToolResult purity & tool declaration annotations
    peer_tools = _peer_mcp_tools()
    assert len(peer_tools) == 1 and peer_tools[0]["name"] == "read_image"
    peer_ann = peer_tools[0].get("annotations")
    assert isinstance(peer_ann, dict)
    assert peer_ann.get("readOnlyHint") is True
    assert peer_ann.get("destructiveHint") is False
    assert peer_ann.get("idempotentHint") is True
    assert peer_ann.get("openWorldHint") is False
    relay_chat_tools = _chat_tools_declaration(True, include_read_image=False)
    relay_tool_names = [
        fn["name"]
        for entry in relay_chat_tools
        if isinstance((fn := entry.get("function")), dict)
    ]
    assert "read_image" not in relay_tool_names
    assert _WARMUP_TOOL_NAME in relay_tool_names
    ert_chat_tools = _chat_tools_declaration(False, include_read_image=True)
    ert_tool_names = [
        fn["name"]
        for entry in ert_chat_tools
        if isinstance((fn := entry.get("function")), dict)
    ]
    assert ert_tool_names == ["read_image"]
    for g3_id in ("G3-2", "G3-3", "G3-4"):
        g3_spec = next(c for c in MATRIX_CASES if c.case_id == g3_id)
        g3_tools = _chat_tools_declaration(
            g3_spec.requires_ert_warmup or g3_spec.send_ert_f4,
            include_read_image=not g3_spec.uses_relay,
        )
        g3_names = [
            fn["name"]
            for entry in g3_tools
            if isinstance((fn := entry.get("function")), dict)
        ]
        assert g3_names and "read_image" not in g3_names, (
            f"{g3_id} must declare non-empty tools without read_image: {g3_names}"
        )
        assert _WARMUP_TOOL_NAME in g3_names

    mcp_result_fn = _get_attr(ve_mods.relay_client, "_relay_mcp_tool_result")
    assert callable(mcp_result_fn)
    res_text = mcp_result_fn({"status": "ok"}, is_error=False, images=None)
    assert isinstance(res_text, dict)
    assert set(res_text.keys()) == {"content", "isError"}
    assert res_text["isError"] is False
    text_blocks = res_text["content"]
    assert (
        isinstance(text_blocks, list)
        and len(text_blocks) == 1
        and text_blocks[0]["type"] == "text"
    )

    img_b64 = base64.b64encode(png_bytes).decode("ascii")
    res_both = mcp_result_fn(
        {"status": "ok"},
        is_error=False,
        images=[{"mime_type": "image/png", "data_b64": img_b64}],
    )
    assert isinstance(res_both, dict)
    assert set(res_both.keys()) == {"content", "isError"}
    both_blocks = res_both["content"]
    assert isinstance(both_blocks, list)
    assert [b["type"] for b in both_blocks] == ["text", "image"]
    assert both_blocks[1]["mimeType"] == "image/png"

    res_err = mcp_result_fn(
        {"status": "error", "error": "simulated"}, is_error=True, images=None
    )
    assert isinstance(res_err, dict)
    assert set(res_err.keys()) == {"content", "isError"} and res_err["isError"] is True

    # 6. Verify _relay_bind_active_run mount identity, dual-layer ProcessFile tap, and warmup decode
    assert _get_attr(ve_mods.client, "_relay_bind_active_run") is _get_attr(
        ve_mods.relay_client, "_relay_bind_active_run"
    ), (
        "client._relay_bind_active_run must match relay_client._relay_bind_active_run while mounted"
    )
    mux_cls = _get_attr(ve_mods.h2_mux, "_RobinHTTP2Mux")
    assert (
        _get_attr(ve_mods.auth, "_robin_call_process_file")
        is not hooks._orig_process_file
    )
    assert _get_attr(mux_cls, "open_stream") is not hooks._orig_open_stream
    assert _get_attr(mux_cls, "send_data") is not hooks._orig_send_data
    assert (
        _get_attr(ve_mods.payload, "_robin_build_execute_remote_tools_result_frames")
        is not hooks._orig_build_ert_frames
    )
    assert (
        _get_attr(ve_mods.actor, "_robin_extract_delta_tool_outputs")
        is not hooks._orig_extract_delta
    )

    # All-38 _chat_tools_declaration checks via shared _case_chat_tools_flags helper (including G0-1)
    for spec_item in MATRIX_CASES:
        inc_ld, inc_ri = _case_chat_tools_flags(spec_item)
        decl_tools = _chat_tools_declaration(inc_ld, include_read_image=inc_ri)
        decl_names = [
            fn["name"]
            for entry in decl_tools
            if isinstance((fn := entry.get("function")), dict)
        ]
        if spec_item.uses_relay:
            assert decl_names == [_WARMUP_TOOL_NAME], (
                f"{spec_item.case_id} expected only list_dir, got {decl_names}"
            )
        elif spec_item.case_id == "G11-4":
            assert decl_names == [_WARMUP_TOOL_NAME], (
                f"G11-4 expected only list_dir, got {decl_names}"
            )
        else:
            assert decl_names == ["read_image"], (
                f"{spec_item.case_id} expected only read_image, got {decl_names}"
            )

    # G11-4 end-to-end offline verification via _tapped_extract_delta + real builder
    g11_4_spec = next(c for c in g11_specs if c.case_id == "G11-4")
    tapped_extract = _get_attr(ve_mods.actor, "_robin_extract_delta_tool_outputs")
    tapped_build_ert = _get_attr(
        ve_mods.payload, "_robin_build_execute_remote_tools_result_frames"
    )
    assert callable(tapped_extract) and callable(tapped_build_ert)

    g11_4_extract_state = _CaseRuntimeState(
        case_spec=g11_4_spec,
        peer_run_id="",
        case_image_paths=[png_path],
        g11_pending_image_payloads=[{"mime_type": "image/png", "data_b64": img_b64}],
    )
    hooks.set_active_case(g11_4_extract_state, None)
    try:
        extract_msgs: list[dict[str, object]] = [
            {
                "role": "assistant",
                "content": "",
                "tool_calls": [
                    {
                        "id": "tc_g11_4_1",
                        "type": "function",
                        "function": {
                            "name": "list_dir",
                            "arguments": json.dumps({"directory": str(tmp_dir)}),
                        },
                    }
                ],
            },
            {
                "role": "tool",
                "tool_call_id": "tc_g11_4_1",
                "name": "list_dir",
                "content": "alpha.txt\nbeta.txt",
            },
        ]
        first_extracted = tapped_extract(extract_msgs)
        assert isinstance(first_extracted, list) and len(first_extracted) == 1
        assert first_extracted[0].get("_ve_mcp_images") == [
            {"mime_type": "image/png", "data_b64": img_b64}
        ]
        assert g11_4_extract_state.g11_images_injected is True
        second_extracted = tapped_extract(extract_msgs)
        assert isinstance(second_extracted, list) and len(second_extracted) == 1
        assert "_ve_mcp_images" not in second_extracted[0]
    finally:
        hooks.set_active_case(None, None)

    # Full positive-path G11-1..G11-10 verification through real _tapped_build_ert_frames
    png_path_b = _render_token_png(_generate_token(), tmp_dir / "dry_run_probe_b.png")
    for g11 in g11_specs:
        if g11.f4_mode == "dual_png_same_frame":
            case_paths = [png_path, png_path_b]
            # Simulate actor._resolve_image_file_name assigning identical file_name to both
            atts_in = [
                {
                    "blob_id": "bard-storage/dryrun/g11_a",
                    "mime_type": "image/png",
                    "file_name": str(png_path),
                },
                {
                    "blob_id": "bard-storage/dryrun/g11_b",
                    "mime_type": "image/png",
                    "file_name": str(png_path),
                },
            ]
        elif g11.f4_mode == "jpeg":
            case_paths = [jpg_path]
            atts_in = [
                {
                    "blob_id": "bard-storage/dryrun/g11_jpg",
                    "mime_type": "image/jpeg",
                    "file_name": str(jpg_path),
                }
            ]
        else:
            case_paths = [png_path]
            atts_in = [
                {
                    "blob_id": f"bard-storage/dryrun/{g11.case_id}",
                    "mime_type": "image/png",
                    "file_name": str(png_path),
                }
            ]
        g11_st = _CaseRuntimeState(
            case_spec=g11,
            peer_run_id="",
            case_image_paths=case_paths,
        )
        hooks.set_active_case(g11_st, None)
        try:
            if g11.case_id == "G11-4":
                out_item: dict[str, object] = {
                    "id": "cid_g11_4",
                    "wire_call_id": "cid_g11_4",
                    "wire_call_id_present": True,
                    "name": "list_dir",
                    "_orig_call_name": "client:list_dir",
                    "output": "alpha.txt\nbeta.txt",
                    "_robin_ert_attachments": atts_in,
                }
            else:
                out_item = {
                    "id": f"cid_{g11.case_id}",
                    "wire_call_id": f"cid_{g11.case_id}",
                    "wire_call_id_present": True,
                    "name": "read_image",
                    "_orig_call_name": "client:view_file",
                    "output": f"<path>{case_paths[0]}</path>\n<type>image</type>\n<content>\nimage\n</content>",
                    "_robin_ert_attachments": atts_in,
                }
            built = tapped_build_ert([out_item])
            assert isinstance(built, list) and len(built) == 1
            assert isinstance(built[0], bytes)
            decoded_frames = _decode_ert_function_responses(ve_mods.protobuf, built[0])
            assert len(decoded_frames) == 1
            g11_st.decoded_outbound_frames.append(decoded_frames[0])
            err_cat, err_det = _verify_g11_outbound_wire(g11, g11_st)
            assert (err_cat, err_det) == ("", ""), (
                f"{g11.case_id} positive dry-run failed: {err_cat}: {err_det}"
            )
            if g11.case_id == "G11-4":
                assert decoded_frames[0].f3_dict
                assert decoded_frames[0].f3_dict.get("entries") == [
                    "alpha.txt",
                    "beta.txt",
                ]
                assert "content" not in decoded_frames[0].f3_dict
        finally:
            hooks.set_active_case(None, None)

    # Positive-path G11-1 / G11-8 / G11-10 regression for client:execute_mcp with
    # explicit empty wire_call_id="" (f2_present=True) preceded by list_mcp (f2="")
    # and a prior image-free execute_mcp (f2="", no f4_attachments) frame.
    list_mcp_pre_frame = _build_experiment_ert_frame(
        ve_mods,
        name="list_mcp",
        call_id="",
        response_dict={"servers": []},
        attachments=[],
        omit_f2=False,
    )
    list_mcp_pre_dec = _decode_ert_function_responses(
        ve_mods.protobuf, list_mcp_pre_frame
    )[0]
    assert list_mcp_pre_dec.f1_name == "list_mcp"
    assert list_mcp_pre_dec.f2_present and list_mcp_pre_dec.f2_call_id == ""
    exec_mcp_no_img_pre_frame = _build_experiment_ert_frame(
        ve_mods,
        name="execute_mcp",
        call_id="",
        response_dict={"result": "ok"},
        attachments=[],
        omit_f2=False,
    )
    exec_mcp_no_img_pre_dec = _decode_ert_function_responses(
        ve_mods.protobuf, exec_mcp_no_img_pre_frame
    )[0]
    assert exec_mcp_no_img_pre_dec.f1_name == "execute_mcp"
    assert (
        exec_mcp_no_img_pre_dec.f2_present
        and exec_mcp_no_img_pre_dec.f2_call_id == ""
        and not exec_mcp_no_img_pre_dec.f4_attachments
    )
    for mcp_case_id in ("G11-1", "G11-8", "G11-10"):
        mcp_spec = next(c for c in g11_specs if c.case_id == mcp_case_id)
        if mcp_spec.f4_mode == "dual_png_same_frame":
            mcp_paths = [png_path, png_path_b]
            mcp_atts = [
                {
                    "blob_id": "/contrib_service/ttl_1d/selftest_blob_0011",
                    "mime_type": "image/png",
                    "file_name": str(png_path),
                },
                {
                    "blob_id": "/contrib_service/ttl_1d/selftest_blob_0012",
                    "mime_type": "image/png",
                    "file_name": str(png_path),
                },
            ]
        else:
            mcp_paths = [png_path]
            mcp_atts = [
                {
                    "blob_id": f"/contrib_service/ttl_1d/selftest_blob_{mcp_case_id}",
                    "mime_type": "image/png",
                    "file_name": str(png_path),
                }
            ]
        mcp_st = _CaseRuntimeState(
            case_spec=mcp_spec,
            peer_run_id="",
            case_image_paths=mcp_paths,
            decoded_outbound_frames=[list_mcp_pre_dec, exec_mcp_no_img_pre_dec],
        )
        hooks.set_active_case(mcp_st, None)
        try:
            mcp_out_item: dict[str, object] = {
                "id": f"cid_mcp_{mcp_case_id}",
                "wire_call_id": "",
                "wire_call_id_present": True,
                "name": "read_image",
                "_orig_call_name": "client:execute_mcp",
                "_mcp_tool": "read_image",
                "output": f"<path>{mcp_paths[0]}</path>\n<type>image</type>\n<content>\nimage\n</content>",
                "_robin_ert_attachments": mcp_atts,
            }
            mcp_built = tapped_build_ert([mcp_out_item])
            assert isinstance(mcp_built, list) and len(mcp_built) == 1
            assert isinstance(mcp_built[0], bytes)
            mcp_decoded = _decode_ert_function_responses(ve_mods.protobuf, mcp_built[0])
            assert len(mcp_decoded) == 1
            assert mcp_decoded[0].f1_name == "execute_mcp"
            assert mcp_decoded[0].f2_present and mcp_decoded[0].f2_call_id == ""
            assert mcp_st.pending_ert_mutated is True
            assert mcp_st.f1_sent == "execute_mcp"
            assert mcp_st.f2_sent == ""
            assert mcp_st.f2_sent_present is True
            mcp_st.decoded_outbound_frames.append(mcp_decoded[0])
            mcp_err_cat, mcp_err_det = _verify_g11_outbound_wire(mcp_spec, mcp_st)
            assert (mcp_err_cat, mcp_err_det) == ("", ""), (
                f"{mcp_case_id} execute_mcp empty-f2 dry-run failed: {mcp_err_cat}: {mcp_err_det}"
            )
        finally:
            hooks.set_active_case(None, None)

    # 7 negative-path assertions for G11 wire & hook guards
    g11_2_spec = next(c for c in g11_specs if c.case_id == "G11-2")
    g11_8_spec = next(c for c in g11_specs if c.case_id == "G11-8")

    # Neg 1: pending_ert_mutated=False -> g11_mutation_not_triggered
    neg1_st = _CaseRuntimeState(case_spec=g11_2_spec, peer_run_id="")
    assert _verify_g11_outbound_wire(g11_2_spec, neg1_st)[0] == (
        "g11_mutation_not_triggered"
    )

    # Neg 2: st.f2_sent settled twice -> g11_wire_mismatch
    neg2_frame = _build_experiment_ert_frame(
        ve_mods,
        name="view_file",
        call_id="cid_dup",
        response_dict={},
        attachments=[sample_att],
    )
    neg2_dec = _decode_ert_function_responses(ve_mods.protobuf, neg2_frame)[0]
    neg2_st = _CaseRuntimeState(
        case_spec=g11_2_spec,
        peer_run_id="",
        pending_ert_mutated=True,
        f1_sent="view_file",
        f2_sent="cid_dup",
        decoded_outbound_frames=[neg2_dec, neg2_dec],
    )
    assert _verify_g11_outbound_wire(g11_2_spec, neg2_st)[0] == "g11_wire_mismatch"

    # Neg 3: extra f4 frame with different call_id -> g11_wire_mismatch
    neg3_other = _decode_ert_function_responses(
        ve_mods.protobuf,
        _build_experiment_ert_frame(
            ve_mods,
            name="view_file",
            call_id="cid_other",
            response_dict={},
            attachments=[sample_att],
        ),
    )[0]
    neg3_st = _CaseRuntimeState(
        case_spec=g11_2_spec,
        peer_run_id="",
        pending_ert_mutated=True,
        f1_sent="view_file",
        f2_sent="cid_dup",
        decoded_outbound_frames=[neg2_dec, neg3_other],
    )
    assert _verify_g11_outbound_wire(g11_2_spec, neg3_st)[0] == "g11_wire_mismatch"

    # Neg 4: G11-4 orig_f3 contains "content" -> g11_orig_f3_has_content
    neg4_st = _CaseRuntimeState(
        case_spec=g11_4_spec,
        peer_run_id="",
        case_image_paths=[png_path],
    )
    hooks.set_active_case(neg4_st, None)
    try:
        tapped_build_ert(
            [
                {
                    "id": "cid_neg4",
                    "wire_call_id": "cid_neg4",
                    "wire_call_id_present": True,
                    "name": "read_image",
                    "_orig_call_name": "client:view_file",
                    "output": "has content key",
                    "_robin_ert_attachments": [sample_att],
                }
            ]
        )
        assert neg4_st.error_category == "g11_orig_f3_has_content"
        assert _verify_g11_outbound_wire(g11_4_spec, neg4_st)[0] == (
            "g11_orig_f3_has_content"
        )
    finally:
        hooks.set_active_case(None, None)

    # Neg 5: G11-4 orig_f3 == {} empty Struct -> g11_wire_mismatch
    neg5_dec = _decode_ert_function_responses(
        ve_mods.protobuf,
        _build_experiment_ert_frame(
            ve_mods,
            name="list_dir",
            call_id="cid_neg5",
            response_dict={},
            attachments=[sample_att],
        ),
    )[0]
    neg5_st = _CaseRuntimeState(
        case_spec=g11_4_spec,
        peer_run_id="",
        pending_ert_mutated=True,
        f1_sent="list_dir",
        f2_sent="cid_neg5",
        g11_orig_f3={},
        decoded_outbound_frames=[neg5_dec],
    )
    assert _verify_g11_outbound_wire(g11_4_spec, neg5_st)[0] == "g11_wire_mismatch"

    # Neg 6: G11-8 partial upload (only 1 blob) -> g11_dual_upload_incomplete (no IndexError)
    neg6_st = _CaseRuntimeState(
        case_spec=g11_8_spec,
        peer_run_id="",
        case_image_paths=[png_path, png_path_b],
    )
    hooks.set_active_case(neg6_st, None)
    try:
        tapped_build_ert(
            [
                {
                    "id": "cid_neg6",
                    "wire_call_id": "cid_neg6",
                    "wire_call_id_present": True,
                    "name": "read_image",
                    "_orig_call_name": "client:view_file",
                    "output": "partial",
                    "_robin_ert_attachments": [sample_att],
                }
            ]
        )
        assert neg6_st.error_category == "g11_dual_upload_incomplete"
        assert _verify_g11_outbound_wire(g11_8_spec, neg6_st)[0] == (
            "g11_dual_upload_incomplete"
        )
    finally:
        hooks.set_active_case(None, None)

    # Neg 7: G11-8 duplicate blob_id or duplicate file_name -> g11_wire_mismatch
    neg7_dup_blob = _decode_ert_function_responses(
        ve_mods.protobuf,
        _build_experiment_ert_frame(
            ve_mods,
            name="view_file",
            call_id="cid_neg7a",
            response_dict={},
            attachments=[
                sample_att,
                {**sample_att, "file_name": str(png_path_b)},
            ],
        ),
    )[0]
    neg7_st_a = _CaseRuntimeState(
        case_spec=g11_8_spec,
        peer_run_id="",
        pending_ert_mutated=True,
        f1_sent="view_file",
        f2_sent="cid_neg7a",
        decoded_outbound_frames=[neg7_dup_blob],
    )
    assert _verify_g11_outbound_wire(g11_8_spec, neg7_st_a)[0] == "g11_wire_mismatch"

    neg7_dup_name = _decode_ert_function_responses(
        ve_mods.protobuf,
        _build_experiment_ert_frame(
            ve_mods,
            name="view_file",
            call_id="cid_neg7b",
            response_dict={},
            attachments=[
                sample_att,
                {**sample_att_b, "file_name": str(png_path)},
            ],
        ),
    )[0]
    neg7_st_b = _CaseRuntimeState(
        case_spec=g11_8_spec,
        peer_run_id="",
        pending_ert_mutated=True,
        f1_sent="view_file",
        f2_sent="cid_neg7b",
        decoded_outbound_frames=[neg7_dup_name],
    )
    assert _verify_g11_outbound_wire(g11_8_spec, neg7_st_b)[0] == "g11_wire_mismatch"

    warmup_state = _CaseRuntimeState(case_spec=MATRIX_CASES[3], peer_run_id="dry_run_1")
    hooks.set_active_case(warmup_state, None)
    saved_orig_pf = hooks._orig_process_file
    saved_orig_open = hooks._orig_open_stream

    class _DummyMuxResp:
        def __init__(self, stream_id: int) -> None:
            self._sid = stream_id

    class _DummyMux:
        def __init__(self) -> None:
            self.streams: dict[int, object] = {}

    async def _dummy_pf_stub(*_a: object, **_kw: object) -> str:
        return ""

    async def _dummy_open_stub(*a: object, **_kw: object) -> _DummyMuxResp:
        mux_arg = a[0] if a else None
        sid = 7
        if isinstance(mux_arg, _DummyMux):
            mux_arg.streams[sid] = object()
        return _DummyMuxResp(sid)

    try:
        warmup_frame = _build_experiment_ert_frame(
            ve_mods,
            name="client:list_dir",
            call_id="cid_warmup_42",
            response_dict={"status": "success", "entries": ["a.png"]},
        )
        list_mcp_frame = _build_experiment_ert_frame(
            ve_mods,
            name="list_mcp",
            call_id="",
            response_dict={"servers": []},
        )
        wire_buf = bytearray(
            _wrap_grpc_frame(list_mcp_frame) + _wrap_grpc_frame(warmup_frame)
        )
        hooks._consume_ert_buffer(warmup_state, wire_buf)
        assert warmup_state.list_mcp_observed is True
        assert warmup_state.warmup_f1 == "list_dir"
        assert warmup_state.warmup_call_id == "cid_warmup_42"
        assert warmup_state.warmup_f3 == {"status": "success", "entries": ["a.png"]}
        assert warmup_state.process_file_func_calls == 0
        assert warmup_state.process_file_rpc_calls == 0

        # Positive-trigger dry-run verification for dual-layer ProcessFile sentinel
        # and open_stream initial payload ERT capture (zero network).
        hooks._orig_process_file = _dummy_pf_stub
        hooks._orig_open_stream = _dummy_open_stub
        pf_state = _CaseRuntimeState(
            case_spec=MATRIX_CASES[3], peer_run_id="dry_run_pf"
        )
        hooks.set_active_case(pf_state, None)
        tapped_pf = _get_attr(ve_mods.auth, "_robin_call_process_file")
        tapped_open = _get_attr(mux_cls, "open_stream")
        assert callable(tapped_pf) and callable(tapped_open)

        pf_coro = tapped_pf()
        assert isinstance(pf_coro, Awaitable)
        await pf_coro
        assert pf_state.process_file_func_calls == 1
        assert pf_state.process_file_rpc_calls == 0

        dummy_mux = _DummyMux()
        open_pf_coro = tapped_open(
            dummy_mux,
            "/google.internal.assistant.robin.v1.RobinService/ProcessFile",
            {},
            b"",
        )
        assert isinstance(open_pf_coro, Awaitable)
        await open_pf_coro
        assert pf_state.process_file_func_calls == 1
        assert pf_state.process_file_rpc_calls == 1

        open_ert_coro = tapped_open(
            dummy_mux,
            "/google.internal.assistant.robin.v1.RobinService/ExecuteRemoteTools",
            {},
            _wrap_grpc_frame(warmup_frame),
        )
        assert isinstance(open_ert_coro, Awaitable)
        await open_ert_coro
        assert pf_state.process_file_func_calls == 1
        assert pf_state.process_file_rpc_calls == 1
        assert pf_state.warmup_f1 == "list_dir"
        assert pf_state.warmup_call_id == "cid_warmup_42"

        # After detaching active case, isolated fresh state stays zeroed.
        hooks.set_active_case(None, None)
        clean_state = _CaseRuntimeState(
            case_spec=MATRIX_CASES[3], peer_run_id="dry_run_clean"
        )
        assert clean_state.process_file_func_calls == 0
        assert clean_state.process_file_rpc_calls == 0
    finally:
        hooks._orig_process_file = saved_orig_pf
        hooks._orig_open_stream = saved_orig_open
        hooks.set_active_case(None, None)

    # Verify _select_cases rejects comma-only/empty filter inputs
    try:
        _select_cases(groups=[","], cases=[], run_all=False)
        raise AssertionError("_select_cases must raise ValueError on comma-only filter")
    except ValueError:
        pass

    # Verify T3 deferred reconciliation & Relay file_path matching helpers
    g5_t3_spec = next(c for c in MATRIX_CASES if c.case_id == "G5-T3")
    t3_after_st = _CaseRuntimeState(
        case_spec=g5_t3_spec,
        peer_run_id="",
        model_replied=True,
        t3_deferred_error="ert stream closed",
    )
    _reconcile_t3_deferred_error(t3_after_st)
    assert t3_after_st.t3_closed_after_reply is True
    assert t3_after_st.error_category == ""

    t3_before_st = _CaseRuntimeState(
        case_spec=g5_t3_spec,
        peer_run_id="",
        model_replied=False,
        t3_deferred_error="ert stream closed",
    )
    _reconcile_t3_deferred_error(t3_before_st)
    assert t3_before_st.t3_closed_after_reply is False
    assert t3_before_st.error_category == "t3_ert_send_failed"
    assert t3_before_st.error_detail == "ert stream closed"

    g6_spec = next(c for c in MATRIX_CASES if c.case_id == "G6-1")
    g6_probes = [
        ("TOKAAA", png_path, "image/png", str(png_path)),
        ("TOKBBB", png_path_b, "image/png", str(png_path_b)),
    ]
    assert _match_relay_probe_images(
        g6_spec, g6_probes, {"file_path": str(png_path)}, hop_idx=1
    ) == [g6_probes[0]]
    assert _match_relay_probe_images(
        g6_spec, g6_probes, {"file_path": png_path_b.name}, hop_idx=0
    ) == [g6_probes[1]]
    assert _match_relay_probe_images(g6_spec, g6_probes, {}, hop_idx=1) == [
        g6_probes[1]
    ]

    # 7. Build dry-run results & validate Markdown report rendering
    dry_results: list[CaseRunResult] = []
    seen_anchors: set[str] = set()
    for spec in selected:
        reused = (
            spec.anchor_alias_of
            if args.dedupe_anchor
            and spec.anchor_alias_of
            and spec.anchor_alias_of in seen_anchors
            else ""
        )
        if spec.f4_mode == "dual_png_same_frame" or spec.consecutive_hops > 1:
            tok_a = _generate_token()
            tok_b = _generate_token()
            while tok_b == tok_a:
                tok_b = _generate_token()
            dry_expected_tokens = [tok_a, tok_b]
        else:
            dry_expected_tokens = [_generate_token()]
        dry_results.append(
            CaseRunResult(
                case_id=spec.case_id,
                group=spec.group,
                status="REUSED" if reused else "DRY_RUN",
                expected_tokens=dry_expected_tokens,
                matched_tokens=[],
                token_matched=False,
                process_file_func_calls=0,
                process_file_rpc_calls=0,
                f1_sent=spec.f1_mode,
                f2_sent=spec.f2_mode,
                f3_desc=_format_f3_desc(spec, None),
                relay_payload_mode=spec.relay_payload_mode,
                relay_payload_bytes=0,
                timing=spec.timing,
                list_mcp_observed=False,
                elapsed_s=0.0,
                reused_from=reused,
            )
        )
        if spec.case_id == "G1-3":
            seen_anchors.add(spec.case_id)
    md = _render_markdown_report(dry_results, model=args.model, dry_run=True)
    for spec in selected:
        assert f"`{spec.case_id}`" in md, f"Missing {spec.case_id} in Markdown report"

    return dry_results


async def _run_matrix(args: argparse.Namespace) -> tuple[int, Path]:
    tmp_dir = Path(tempfile.mkdtemp(prefix="ve_read_image_matrix_"))
    ve_mods: _VeModules | None = None
    hooks: _ProcessHooks | None = None
    peer: RelayPeerClient | None = None
    orig_bind_relay: object = None
    orig_bind_client: object = None
    orig_pq_record: object = None
    orig_pq_retire: object = None
    orig_process_file: object = None
    orig_build_ert_frames: object = None
    orig_extract_delta: object = None
    orig_open_stream: object = None
    orig_send_data: object = None
    orig_debug_dir: object = None
    mux_cls: object = None

    try:
        _configure_isolation_env(tmp_dir)
        ve_mods = _load_ve_modules()

        orig_bind_relay = _get_attr(ve_mods.relay_client, "_relay_bind_active_run")
        orig_bind_client = _get_attr(ve_mods.client, "_relay_bind_active_run")
        orig_pq_record = _get_attr(
            ve_mods.relay_client, "_relay_record_pq_announcement"
        )
        orig_pq_retire = _get_attr(
            ve_mods.relay_client, "_relay_retire_pq_announcements"
        )
        orig_process_file = _get_attr(ve_mods.auth, "_robin_call_process_file")
        orig_build_ert_frames = _get_attr(
            ve_mods.payload, "_robin_build_execute_remote_tools_result_frames"
        )
        orig_extract_delta = _get_attr(
            ve_mods.actor, "_robin_extract_delta_tool_outputs"
        )
        mux_cls = _get_attr(ve_mods.h2_mux, "_RobinHTTP2Mux")
        orig_open_stream = _get_attr(mux_cls, "open_stream")
        orig_send_data = _get_attr(mux_cls, "send_data")
        orig_debug_dir = _get_attr(ve_mods.flight_recorder, "_GEMINI_DEBUG_DIR_PATH")

        debug_dir = tmp_dir / "debug_logs"
        _mkdir_sync(debug_dir)
        hooks = _ProcessHooks(ve_mods, debug_dir)

        try:
            hooks.install()
            try:
                if args.dry_run:
                    results = await _run_dry_run_checks(ve_mods, hooks, tmp_dir, args)
                    _write_report_files(
                        args.report_out, results, model=args.model, dry_run=True
                    )
                    print(
                        _render_markdown_report(results, model=args.model, dry_run=True)
                    )
                    print(
                        f"DRY_RUN PASS: validated {len(results)} cases (total matrix={len(MATRIX_CASES)})"
                    )
                    return 0, tmp_dir

                selected = _select_cases(
                    groups=args.group, cases=args.case, run_all=args.all
                )
                needs_relay = any(c.uses_relay for c in selected)
                if needs_relay:
                    peer_cls = _get_attr(ve_mods.relay_peer, "RelayPeerClient")
                    default_sock_fn = _get_attr(
                        ve_mods.relay_peer, "_relay_peer_socket_path"
                    )
                    assert callable(peer_cls) and callable(default_sock_fn)
                    sock_path = str(args.peer_socket or "").strip() or str(
                        default_sock_fn()
                    )
                    peer_obj = peer_cls(
                        socket_path=sock_path,
                        peer_name="read_image_matrix_harness",
                    )
                    peer = cast("RelayPeerClient", peer_obj)
                    await peer.connect()

                results = []
                anchor_cache: dict[str, CaseRunResult] = {}
                for spec in selected:
                    if (
                        args.dedupe_anchor
                        and spec.anchor_alias_of
                        and spec.anchor_alias_of in anchor_cache
                    ):
                        src_res = anchor_cache[spec.anchor_alias_of]
                        results.append(
                            CaseRunResult(
                                case_id=spec.case_id,
                                group=spec.group,
                                status="REUSED",
                                expected_tokens=list(src_res.expected_tokens),
                                matched_tokens=list(src_res.matched_tokens),
                                token_matched=src_res.token_matched,
                                process_file_func_calls=src_res.process_file_func_calls,
                                process_file_rpc_calls=src_res.process_file_rpc_calls,
                                f1_sent=src_res.f1_sent,
                                f2_sent=src_res.f2_sent,
                                f3_desc=src_res.f3_desc,
                                relay_payload_mode=src_res.relay_payload_mode,
                                relay_payload_bytes=src_res.relay_payload_bytes,
                                timing=src_res.timing,
                                list_mcp_observed=src_res.list_mcp_observed,
                                elapsed_s=0.0,
                                error_category=src_res.error_category,
                                error_detail=src_res.error_detail,
                                reused_from=spec.anchor_alias_of,
                                model_reply_excerpt=src_res.model_reply_excerpt,
                            )
                        )
                        continue

                    res = await _run_live_case(
                        ve_mods,
                        hooks,
                        peer,
                        spec,
                        tmp_dir=tmp_dir,
                        model_id=args.model,
                        budget_s=float(args.budget),
                        t2_delay_ms=int(args.t2_delay_ms),
                        t3_delay_ms=int(args.t3_delay_ms),
                    )
                    results.append(res)
                    if spec.case_id == "G1-3":
                        anchor_cache[spec.case_id] = res

                _write_report_files(
                    args.report_out, results, model=args.model, dry_run=False
                )
                print(_render_markdown_report(results, model=args.model, dry_run=False))
                has_hard_fail = any(r.status in {"FAIL", "ERROR"} for r in results)
                return (1 if has_hard_fail else 0), tmp_dir
            finally:
                # Step 1: close RelayPeerClient (tracked tasks awaited per-case)
                try:
                    if peer is not None:
                        try:
                            await peer.close()
                        except Exception:
                            pass
                finally:
                    # Step 2: shutdown Robin async streams/sessions
                    try:
                        shutdown_fn = _get_attr(
                            ve_mods.state, "_robin_shutdown_close_all_async"
                        )
                        assert callable(shutdown_fn)
                        coro = shutdown_fn()
                        assert isinstance(coro, Awaitable)
                        await coro
                    finally:
                        # Step 3: close any remaining live HTTP/2 muxes
                        close_live = _get_attr(mux_cls, "close_all_live_nowait")
                        assert callable(close_live)
                        close_live()
        finally:
            # Step 4: restore all in-process hooks/taps & _GEMINI_DEBUG_DIR_PATH
            hooks.restore()
            if args.dry_run:
                assert (
                    _get_attr(ve_mods.relay_client, "_relay_bind_active_run")
                    is orig_bind_relay
                )
                assert (
                    _get_attr(ve_mods.client, "_relay_bind_active_run")
                    is orig_bind_client
                )
                assert (
                    _get_attr(ve_mods.relay_client, "_relay_record_pq_announcement")
                    is orig_pq_record
                )
                assert (
                    _get_attr(ve_mods.relay_client, "_relay_retire_pq_announcements")
                    is orig_pq_retire
                )
                assert (
                    _get_attr(ve_mods.auth, "_robin_call_process_file")
                    is orig_process_file
                )
                assert (
                    _get_attr(
                        ve_mods.payload,
                        "_robin_build_execute_remote_tools_result_frames",
                    )
                    is orig_build_ert_frames
                )
                assert (
                    _get_attr(ve_mods.actor, "_robin_extract_delta_tool_outputs")
                    is orig_extract_delta
                )
                assert _get_attr(mux_cls, "open_stream") is orig_open_stream
                assert _get_attr(mux_cls, "send_data") is orig_send_data
                assert (
                    _get_attr(ve_mods.flight_recorder, "_GEMINI_DEBUG_DIR_PATH")
                    == orig_debug_dir
                )
    finally:
        # Step 5: remove isolated temp dir unless --keep-tmp
        if args.keep_tmp:
            print(f"# kept temporary directory: {tmp_dir}")
        else:
            shutil.rmtree(tmp_dir, ignore_errors=True)


def _parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Gemini Robin MCP Relay + ERT f4 read_image 38-case matrix harness."
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Run zero-network offline gate checks without connecting to Gemini or Peer broker.",
    )
    parser.add_argument(
        "--group",
        action="append",
        default=[],
        help="Select matrix group(s) to run (e.g. G0, G1, G11; repeatable or comma-separated).",
    )
    parser.add_argument(
        "--case",
        action="append",
        default=[],
        help="Select specific case ID(s) to run (e.g. G1-3, G8-3, G11-4; repeatable or comma-separated).",
    )
    parser.add_argument(
        "--all",
        action="store_true",
        help="Run all 38 matrix cases (G0-G11).",
    )
    parser.add_argument(
        "--dedupe-anchor",
        action="store_true",
        help="Reuse G1-3 anchor result for identical anchor cases (G2-1, G3-1, G4-1, G5-T1).",
    )
    parser.add_argument(
        "--peer-socket",
        default="",
        help="Optional explicit Relay Peer UDS path (defaults to _relay_peer_socket_path()).",
    )
    parser.add_argument(
        "--model",
        default=_DEFAULT_MODEL,
        help=f"Public Gemini model ID (default: {_DEFAULT_MODEL}).",
    )
    parser.add_argument(
        "--budget",
        type=float,
        default=_DEFAULT_BUDGET_S,
        help=f"Per-turn timeout budget in seconds (default: {_DEFAULT_BUDGET_S}).",
    )
    parser.add_argument(
        "--t2-delay-ms",
        type=int,
        default=_DEFAULT_T2_DELAY_MS,
        help=f"Delay in ms after sending ERT f4 before returning Relay in T2 (default: {_DEFAULT_T2_DELAY_MS}).",
    )
    parser.add_argument(
        "--t3-delay-ms",
        type=int,
        default=_DEFAULT_T3_DELAY_MS,
        help=f"Delay in ms after returning Relay before sending ERT f4 in T3 (default: {_DEFAULT_T3_DELAY_MS}).",
    )
    parser.add_argument(
        "--report-out",
        default="",
        help="Optional output path for Markdown report (JSON details written alongside).",
    )
    parser.add_argument(
        "--keep-tmp",
        action="store_true",
        help="Preserve the isolated temporary directory after exit.",
    )
    return parser.parse_args(argv)


def main(argv: Sequence[str] | None = None) -> int:
    args = _parse_args(argv)
    try:
        rc, tmp_dir = asyncio.run(_run_matrix(args))
        if args.dry_run and not args.keep_tmp:
            assert not tmp_dir.exists(), f"Isolated temp dir was not cleaned: {tmp_dir}"
        return rc
    except KeyboardInterrupt:
        return 130
    except BaseException as exc:
        print(f"MATRIX_HARNESS FAIL: {exc}", file=sys.stderr)
        traceback.print_exc()
        return 1


if __name__ == "__main__":
    raise SystemExit(main())

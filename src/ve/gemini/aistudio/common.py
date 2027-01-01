from __future__ import annotations
from ve.core.ports import register_port_hook as _ve_register_port_hook
from ve.gemini.common.contracts import AisToolHopSessionProtocol
import time
import asyncio
from ve.gemini.common.models import _gemini_parse_data_uri
from ve.gemini.common.models import _gemini_guess_file_mime
from dataclasses import field
from ve.gemini.common.models import _dsh_user_msg_has_media_blocks
from ve.gemini.common.store import _ais_identify_mid_turn_user_indices
from ve.gemini.common.models import _DSH_FILE_HANDLE_RE

from typing import (
    Any,
    Sequence,
)
from collections import OrderedDict
from pathlib import Path
import base64
from dataclasses import dataclass
import hashlib
import json
import os
import re
import threading

import ve.gemini.common.models as _m_ve_gemini_common_models
import ve.gemini.common.store as _m_ve_gemini_common_store
import ve.gemini.robin.payload as _m_ve_gemini_robin_payload
from ve.protocol.sse import (
    DISABLED_REASONING_EFFORTS,
    map_reasoning_effort_to_gemini_level,
    safe_normalize_reasoning_effort,
)

AISTUDIO_DEFAULT_ENTRY_URL = (
    "https://aistudio.google.com/prompts/new_chat?model=gemini-4-neon"
)

AISTUDIO_MAKERSUITE_RPC_BASE = (
    "https://alkalimakersuite-pa.clients6.google.com"
    "/$rpc/google.internal.alkali.applications.makersuite.v1.MakerSuiteService"
)

AISTUDIO_GENERATE_CONTENT_URL = f"{AISTUDIO_MAKERSUITE_RPC_BASE}/GenerateContent"

AISTUDIO_GENERATE_TITLE_URL = f"{AISTUDIO_MAKERSUITE_RPC_BASE}/GenerateTitle"

AISTUDIO_CREATE_PROMPT_URL = f"{AISTUDIO_MAKERSUITE_RPC_BASE}/CreatePrompt"

AISTUDIO_UPDATE_PROMPT_URL = f"{AISTUDIO_MAKERSUITE_RPC_BASE}/UpdatePrompt"

AISTUDIO_LIST_PROMPTS_URL = f"{AISTUDIO_MAKERSUITE_RPC_BASE}/ListPrompts"

AISTUDIO_LIST_MODELS_URL = f"{AISTUDIO_MAKERSUITE_RPC_BASE}/ListModels"

AISTUDIO_CREATE_APPLET_URL = f"{AISTUDIO_MAKERSUITE_RPC_BASE}/CreateApplet"

AISTUDIO_GET_APPLET_URL = f"{AISTUDIO_MAKERSUITE_RPC_BASE}/GetApplet"

AISTUDIO_LIST_APPLETS_URL = f"{AISTUDIO_MAKERSUITE_RPC_BASE}/ListApplets"

AISTUDIO_CODE_ASSISTANT_OFFLINE_URL = (
    f"{AISTUDIO_MAKERSUITE_RPC_BASE}/CodeAssistantOffline"
)

AISTUDIO_STREAM_CODE_ASSISTANT_URL = (
    f"{AISTUDIO_MAKERSUITE_RPC_BASE}/StreamCodeAssistantOfflineGeneration"
)

AISTUDIO_CANCEL_CODE_ASSISTANT_URL = (
    f"{AISTUDIO_MAKERSUITE_RPC_BASE}/CancelCodeAssistantOfflineGeneration"
)

AISTUDIO_DELETE_APPLET_URL = (
    "https://alkalimakersuiteapplets.pa.clients6.google.com"
    "/$rpc/google.internal.alkali.applications.makersuite.v1.applets.AppletService/DeleteApplet"
)

AISTUDIO_SKIP_THOUGHT_SIGNATURE = "skip_thought_signature_validator"

AISTUDIO_FIRST_BYTE_TIMEOUT = float(
    os.environ.get("VE_AISTUDIO_FIRST_BYTE_TIMEOUT", "240.0")
)

AISTUDIO_STREAM_IDLE_TIMEOUT = float(
    os.environ.get("VE_AISTUDIO_STREAM_IDLE_TIMEOUT", "240.0")
)

_AIS_DEFAULT_SAFETY_SETTINGS: list[list[Any]] = [
    [None, None, 7, 5],
    [None, None, 8, 5],
    [None, None, 9, 5],
    [None, None, 10, 5],
]

# Thinking level wire codes in MakerSuiteService/GenerateContent config[16][3]:
# LOW=1, MEDIUM=2, HIGH=3, MINIMAL=4 (ordered by intensity: [4, 1, 2, 3])
_AIS_THINKING_LEVEL_CODES: dict[str, int] = {
    "LOW": 1,
    "MEDIUM": 2,
    "HIGH": 3,
    "MINIMAL": 4,
}

_AIS_THINKING_INTENSITY_ORDER: tuple[int, ...] = (4, 1, 2, 3)


@dataclass(frozen=True)
class _AisModelInfo:
    model_id: str
    input_limit: int = 1048576
    output_limit: int = 65536
    temperature: float = 1.0
    top_p: float = 0.95
    top_k: int = 64
    capabilities: frozenset[int] = frozenset(
        {1, 9, 10, 12, 13, 25, 42, 47, 48, 52, 62, 74, 83, 88}
    )
    default_thinking_level: int | None = 2
    supported_thinking_levels: tuple[int, ...] = (1, 2, 3)

    @property
    def supports_output_continuation(self) -> bool:
        return 91 in self.capabilities

    @property
    def supports_thinking_level(self) -> bool:
        return 52 in self.capabilities

    @property
    def supports_thinking_budget(self) -> bool:
        return 35 in self.capabilities

    @property
    def supports_code_assistant(self) -> bool:
        return 48 in self.capabilities


_AIS_BUILTIN_MODELS: dict[str, _AisModelInfo] = {
    "gemini-4-carbon": _AisModelInfo(
        model_id="gemini-4-carbon",
        input_limit=1048576,
        output_limit=65536,
        temperature=1.0,
        top_p=0.95,
        top_k=64,
        capabilities=frozenset(
            {1, 9, 10, 12, 13, 25, 42, 47, 48, 52, 62, 74, 83, 88, 91}
        ),
        default_thinking_level=2,
        supported_thinking_levels=(1, 2, 3),
    ),
    "gemini-4-helium": _AisModelInfo(
        model_id="gemini-4-helium",
        input_limit=1048576,
        output_limit=65536,
        temperature=1.0,
        top_p=0.95,
        top_k=64,
        capabilities=frozenset({1, 9, 10, 12, 13, 25, 42, 47, 48, 52, 62, 74, 83, 88}),
        default_thinking_level=3,
        supported_thinking_levels=(1, 2, 3),
    ),
    "gemini-4-neon": _AisModelInfo(
        model_id="gemini-4-neon",
        input_limit=1048576,
        output_limit=65536,
        temperature=1.0,
        top_p=0.95,
        top_k=64,
        capabilities=frozenset(
            {1, 9, 10, 12, 13, 25, 42, 47, 48, 52, 62, 74, 83, 88, 91}
        ),
        default_thinking_level=2,
        supported_thinking_levels=(1, 2, 3),
    ),
}

_AIS_DYNAMIC_MODELS: dict[str, _AisModelInfo] = {}

_AIS_DYNAMIC_MODELS_LOCK = threading.RLock()


def _ais_get_model_info(model_id: str) -> _AisModelInfo:
    clean = str(model_id or "").strip()
    if clean.startswith("models/"):
        clean = clean[len("models/") :].strip()
    with _AIS_DYNAMIC_MODELS_LOCK:
        dyn = _AIS_DYNAMIC_MODELS.get(clean)
    if dyn is not None:
        return dyn
    return _AIS_BUILTIN_MODELS.get(clean) or _AisModelInfo(
        model_id=clean or "gemini-4-neon"
    )


def _ais_update_dynamic_models(raw_list_models: Any) -> int:
    """Parse MakerSuiteService/ListModels response array and update runtime model catalog."""
    if not isinstance(raw_list_models, list) or not raw_list_models:
        return 0
    rows = raw_list_models[0] if isinstance(raw_list_models[0], list) else []
    updated = 0
    with _AIS_DYNAMIC_MODELS_LOCK:
        for row in rows:
            if not isinstance(row, list) or not row or not isinstance(row[0], str):
                continue
            mid = row[0].strip()
            if mid.startswith("models/"):
                mid = mid[len("models/") :].strip()
            if not mid:
                continue
            base = _AIS_BUILTIN_MODELS.get(mid)
            in_lim = (
                int(row[5])
                if len(row) > 5 and isinstance(row[5], int) and row[5] > 0
                else (base.input_limit if base else 1048576)
            )
            out_lim = (
                int(row[6])
                if len(row) > 6 and isinstance(row[6], int) and row[6] > 0
                else (base.output_limit if base else 65536)
            )
            temp = (
                float(row[8])
                if len(row) > 8 and isinstance(row[8], (int, float))
                else (base.temperature if base else 1.0)
            )
            top_p = (
                float(row[9])
                if len(row) > 9 and isinstance(row[9], (int, float))
                else (base.top_p if base else 0.95)
            )
            top_k = (
                int(row[10])
                if len(row) > 10 and isinstance(row[10], int)
                else (base.top_k if base else 64)
            )
            caps_raw = row[64] if len(row) > 64 and isinstance(row[64], list) else None
            caps = (
                frozenset(int(c) for c in caps_raw if isinstance(c, int))
                if caps_raw is not None
                else (
                    base.capabilities
                    if base
                    else frozenset({1, 9, 10, 12, 13, 25, 42, 47, 52, 62, 74, 83, 88})
                )
            )
            def_level = base.default_thinking_level if base else 2
            sup_levels = base.supported_thinking_levels if base else (1, 2, 3)
            if len(row) > 71 and isinstance(row[71], list):
                t_cfg = row[71]
                if len(t_cfg) > 5 and isinstance(t_cfg[5], int):
                    def_level = int(t_cfg[5])
                if len(t_cfg) > 6 and isinstance(t_cfg[6], list) and t_cfg[6]:
                    parsed_lvls = tuple(int(x) for x in t_cfg[6] if isinstance(x, int))
                    if parsed_lvls:
                        sup_levels = parsed_lvls
            _AIS_DYNAMIC_MODELS[mid] = _AisModelInfo(
                model_id=mid,
                input_limit=in_lim,
                output_limit=out_lim,
                temperature=temp,
                top_p=top_p,
                top_k=top_k,
                capabilities=caps,
                default_thinking_level=def_level,
                supported_thinking_levels=sup_levels,
            )
            updated += 1
    return updated


_GEMINI_ATTRIBUTION_BANNER_RE = re.compile(
    r"^\s*(?:>\s*⏳[^\n]*\n+\s*)*(?:使用了\s+[^\n]+\s*模型|[Uu]sed\s+[^\n]+\s+[Mm]odel)\s*\n+(?:\s*>\s*⏳[^\n]*\n+)*",
    re.UNICODE,
)

_GEMINI_PROGRESS_REMINDER_RE = re.compile(
    r"(?:^|\n+)\s*>\s*⏳[^\n]*(?:\n+|$)", re.UNICODE
)


def _robin_format_duration_cn(seconds: float | int) -> str:
    """Format a duration in seconds as Chinese '几分几秒' / '几秒' without spaces."""
    total_s = max(1, int(round(float(seconds))))
    mins, secs = divmod(total_s, 60)
    return f"{mins}分{secs}秒" if mins > 0 else f"{secs}秒"


def _robin_render_progress_reminder_text(
    notice_info: dict[str, Any] | None,
    *,
    fallback_elapsed_s: float | int = 1,
) -> str:
    """Render a unified single-line blockquote progress reminder for Robin long waits."""
    raw_idle_s = (
        notice_info.get("idle_seconds")
        if isinstance(notice_info, dict) and notice_info.get("idle_seconds") is not None
        else (notice_info.get("elapsed_s") if isinstance(notice_info, dict) else None)
    )
    elapsed_val = (
        float(raw_idle_s)
        if isinstance(raw_idle_s, (int, float))
        else float(fallback_elapsed_s)
    )
    dur_str = _robin_format_duration_cn(elapsed_val)
    n_reason = str((notice_info or {}).get("reason") or "")
    if n_reason == "waiting_tools_timeout":
        wait_cnt = int(
            (notice_info or {}).get("tool_wait_timeouts")
            or (notice_info or {}).get("count")
            or 1
        )
        return (
            f"\n\n> ⏳ 远端正在处理工具结果并规划下一步（第 {wait_cnt} 次长等待，"
            f"本轮已运行 {dur_str}；脚本保持连接不主动中断，如需停止可随时点击停止按钮）…\n\n"
        )
    if n_reason in (
        "unplanned_eof_no_progress",
        "no_progress_rollover",
    ):
        roll_cnt = int((notice_info or {}).get("no_progress_reconnects") or 1)
        return (
            f"\n\n> ⏳ 远端深度思考或重放状态中（已完成 {roll_cnt} 次流续接，"
            f"本轮已运行 {dur_str}；脚本保持连接不主动中断，如需停止可随时点击停止按钮）…\n\n"
        )
    return (
        f"\n\n> ⏳ 远端模型仍在处理中（已等待 {dur_str}，期间暂无新增状态输出；"
        "脚本保持连接不主动中断，如需停止可随时点击停止按钮）…\n\n"
    )


def _robin_make_progress_reminder_chunk(
    notice_info: dict[str, Any] | None = None,
    *,
    completion_id: str,
    created_ts: int,
    model: str,
    fallback_elapsed_s: float | int = 1,
) -> dict[str, Any]:
    """Build a standard chat.completion.chunk carrying a unified progress reminder."""
    reminder_txt = _robin_render_progress_reminder_text(
        notice_info,
        fallback_elapsed_s=fallback_elapsed_s,
    )
    return {
        "id": completion_id,
        "object": "chat.completion.chunk",
        "created": created_ts,
        "model": model,
        "choices": [
            {
                "index": 0,
                "delta": {
                    "reasoning_content": reminder_txt,
                },
                "finish_reason": None,
            }
        ],
    }


def _robin_is_progress_reminder_chunk(chunk_obj: dict[str, Any]) -> bool:
    """Return True if a chat completion chunk is a Robin progress reminder."""
    choices = chunk_obj.get("choices") or []
    if not choices or not isinstance(choices[0], dict):
        return False
    delta = choices[0].get("delta") or {}
    r_txt = str(delta.get("reasoning_content") or "")
    return "> ⏳ " in r_txt


def _ais_model_attribution_banner(
    spec_or_id: _m_ve_gemini_common_models.GeminiModelSpec | str,
) -> str:
    """Format the standalone model attribution line displayed at the top of the first DSH reasoning block of a user turn."""
    if isinstance(spec_or_id, _m_ve_gemini_common_models.GeminiModelSpec):
        raw_slug = (
            spec_or_id.model_slug
            if (
                spec_or_id.explicit_thinking_suffix
                or spec_or_id.aistudio_mode == "build"
            )
            else spec_or_id.upstream_id
        )
    else:
        raw_slug = str(spec_or_id or "").strip()
    clean = str(raw_slug or "").strip()
    if clean.startswith("models/"):
        clean = clean[len("models/") :].strip()
    if clean.startswith("gemini-"):
        clean = clean[len("gemini-") :]
    clean = clean.replace("(", "-").replace(")", "")
    if clean.endswith("-preview"):
        clean = clean[: -len("-preview")]
    parts = [p for p in clean.split("-") if p]
    formatted = " ".join(p.capitalize() if not p[0].isdigit() else p for p in parts)
    return f"使用了 {formatted or '4 Neon'} 模型"


def _ais_find_existing_session(
    messages: Sequence[Any], body: dict[str, Any] | None = None
) -> "_AisSessionState | None":
    """Look up an active in-memory `_AisSessionState` for `messages` without creating or persisting state."""
    if not messages:
        return None
    try:
        client_sid, boot_key, full_key = (
            _m_ve_gemini_common_store._dsh_conversation_keys(
                "aistudio", messages, body=body
            )
        )
    except Exception:
        return None
    with _AIS_SESSIONS_LOCK:
        for k in (full_key, boot_key, client_sid):
            if k and k in _AIS_SESSIONS_BY_KEY:
                return _AIS_SESSIONS_BY_KEY[k]
    return None


def _ais_is_tool_continuation_step(
    messages: Sequence[Any],
    sess_state: AisToolHopSessionProtocol | None = None,
) -> bool:
    """Return True when the current `/v1/chat/completions` call is a tool-result continuation step within an active user turn."""
    view = _m_ve_gemini_robin_payload._gemini_parse_transcript(
        messages, backend="aistudio", ais_session=sess_state
    )
    return view.is_tool_continuation


def _ais_closest_supported_thinking_level(
    requested_level: int, supported: Sequence[int]
) -> int:
    if not supported:
        return requested_level
    if requested_level in supported:
        return requested_level
    order = _AIS_THINKING_INTENSITY_ORDER
    req_pos = order.index(requested_level) if requested_level in order else 1
    best = supported[0]
    best_dist = 999
    for candidate in supported:
        cand_pos = order.index(candidate) if candidate in order else 1
        dist = abs(cand_pos - req_pos)
        if dist < best_dist:
            best_dist = dist
            best = candidate
    return best


class _AisThoughtSignatureStore:
    """Bounded in-memory store recovering thought signatures when OpenAI clients strip extra_content."""

    def __init__(self, max_entries: int = 4096):
        self._max_entries = max(64, int(max_entries))
        self._lock = threading.RLock()
        self._by_exact: OrderedDict[str, str] = OrderedDict()
        self._by_call_id: OrderedDict[str, str] = OrderedDict()
        self._by_turn_text: OrderedDict[str, str] = OrderedDict()

    @staticmethod
    def _canonical_args(args: Any) -> str:
        if isinstance(args, str):
            text = args.strip()
            if not text:
                return "{}"
            try:
                parsed = json.loads(text)
                return json.dumps(
                    parsed, sort_keys=True, separators=(",", ":"), ensure_ascii=False
                )
            except Exception:
                return text
        if isinstance(args, dict):
            return json.dumps(
                args, sort_keys=True, separators=(",", ":"), ensure_ascii=False
            )
        return "{}"

    def remember(self, call_id: str, name: str, args: Any, signature: str) -> None:
        sig = str(signature or "").strip()
        if not sig or sig == AISTUDIO_SKIP_THOUGHT_SIGNATURE:
            return
        cid = str(call_id or "").strip()
        fn = str(name or "").strip()
        canon = self._canonical_args(args)
        exact_key = f"{cid}\x00{fn}\x00{canon}"
        no_id_key = f"\x00{fn}\x00{canon}"
        with self._lock:
            self._by_exact[exact_key] = sig
            self._by_exact.move_to_end(exact_key)
            self._by_exact[no_id_key] = sig
            self._by_exact.move_to_end(no_id_key)
            while len(self._by_exact) > self._max_entries:
                self._by_exact.popitem(last=False)
            if cid:
                self._by_call_id[cid] = sig
                self._by_call_id.move_to_end(cid)
                while len(self._by_call_id) > self._max_entries:
                    self._by_call_id.popitem(last=False)

    def lookup(self, call_id: str, name: str, args: Any) -> str:
        cid = str(call_id or "").strip()
        fn = str(name or "").strip()
        canon = self._canonical_args(args)
        exact_key = f"{cid}\x00{fn}\x00{canon}"
        no_id_key = f"\x00{fn}\x00{canon}"
        with self._lock:
            if exact_key in self._by_exact:
                self._by_exact.move_to_end(exact_key)
                return self._by_exact[exact_key]
            if cid and cid in self._by_call_id:
                self._by_call_id.move_to_end(cid)
                return self._by_call_id[cid]
            if no_id_key in self._by_exact:
                self._by_exact.move_to_end(no_id_key)
                return self._by_exact[no_id_key]
        return ""

    def remember_turn_text(self, text: str, signature: str) -> None:
        sig = str(signature or "").strip()
        norm = str(text or "").strip()
        if not sig or not norm or sig == AISTUDIO_SKIP_THOUGHT_SIGNATURE:
            return
        digest = hashlib.sha256(norm.encode("utf-8")).hexdigest()
        with self._lock:
            self._by_turn_text[digest] = sig
            self._by_turn_text.move_to_end(digest)
            while len(self._by_turn_text) > self._max_entries:
                self._by_turn_text.popitem(last=False)

    def lookup_turn_text(self, text: str) -> str:
        norm = str(text or "").strip()
        if not norm:
            return ""
        digest = hashlib.sha256(norm.encode("utf-8")).hexdigest()
        with self._lock:
            if digest in self._by_turn_text:
                self._by_turn_text.move_to_end(digest)
                return self._by_turn_text[digest]
        return ""

    def clear(self) -> None:
        with self._lock:
            self._by_exact.clear()
            self._by_call_id.clear()
            self._by_turn_text.clear()


_AIS_THOUGHT_SIG_STORE = _AisThoughtSignatureStore()


def _ais_encode_value(val: Any) -> list[Any]:
    if val is None:
        return [0]
    if isinstance(val, bool):
        return [None, None, None, val]
    if isinstance(val, (int, float)):
        return [None, val]
    if isinstance(val, str):
        return [None, None, val]
    if isinstance(val, dict):
        return [None, None, None, None, _ais_encode_struct(val)]
    if isinstance(val, (list, tuple)):
        return [None, None, None, None, None, [[_ais_encode_value(x) for x in val]]]
    return [None, None, str(val)]


def _ais_encode_struct(obj: dict[str, Any] | None) -> list[Any]:
    if not obj or not isinstance(obj, dict):
        return []
    entries = [[str(k), _ais_encode_value(obj[k])] for k in sorted(obj.keys())]
    return [entries]


def _ais_decode_value(raw: Any) -> Any:
    if not isinstance(raw, list) or not raw:
        return None
    if len(raw) > 0 and raw[0] is not None:
        return None
    if len(raw) > 1 and raw[1] is not None:
        return raw[1]
    if len(raw) > 2 and raw[2] is not None:
        return str(raw[2])
    if len(raw) > 3 and raw[3] is not None:
        return bool(raw[3])
    if len(raw) > 4 and raw[4] is not None:
        return _ais_decode_struct(raw[4])
    if len(raw) > 5 and raw[5] is not None:
        list_val = raw[5]
        if isinstance(list_val, list) and list_val and isinstance(list_val[0], list):
            return [_ais_decode_value(item) for item in list_val[0]]
        return []
    return None


def _ais_decode_struct(raw: Any) -> dict[str, Any]:
    out: dict[str, Any] = {}
    if not isinstance(raw, list) or not raw:
        return out
    entries = raw[0]
    if not isinstance(entries, list):
        return out
    for pair in entries:
        if isinstance(pair, list) and len(pair) >= 2 and isinstance(pair[0], str):
            out[pair[0]] = _ais_decode_value(pair[1])
    return out


# ---- 5-Step Schema Normalization & Playground 23-Slot Wire Encoder -----------
_AIS_SCHEMA_TYPE_CODES: dict[str, int] = {
    "TYPE_UNSPECIFIED": 0,
    "STRING": 1,
    "NUMBER": 2,
    "INTEGER": 3,
    "BOOLEAN": 4,
    "ARRAY": 5,
    "OBJECT": 6,
}

_AIS_INT_CONSTRAINT_KEYS = frozenset(
    {
        "minItems",
        "maxItems",
        "minProperties",
        "maxProperties",
        "minLength",
        "maxLength",
    }
)

_AIS_SUPPORTED_SCHEMA_KEYS = frozenset(
    {
        "type",
        "format",
        "description",
        "nullable",
        "enum",
        "items",
        "properties",
        "required",
        "minProperties",
        "maxProperties",
        "minimum",
        "maximum",
        "minLength",
        "maxLength",
        "pattern",
        "example",
        "default",
        "oneOf",
        "anyOf",
        "allOf",
        "not",
        "maxItems",
        "minItems",
        "propertyOrdering",
        "title",
        "$id",
        "$comment",
        "const",
        "prefixItems",
    }
)


def _ais_clean_schema_node(node: Any) -> Any:
    if isinstance(node, bool):
        return node
    if not isinstance(node, dict):
        return node
    cleaned: dict[str, Any] = {}
    for k, v in node.items():
        if v is None and k in _AIS_SUPPORTED_SCHEMA_KEYS:
            continue
        if k == "type" and isinstance(v, str) and v.upper() == "TYPE_UNSPECIFIED":
            continue
        if k in _AIS_INT_CONSTRAINT_KEYS:
            if isinstance(v, str) and v.strip().lstrip("-").isdigit():
                v = int(v.strip())
            elif isinstance(v, float) and v.is_integer():
                v = int(v)
        if k == "properties" and isinstance(v, dict):
            props: dict[str, Any] = {}
            for pk, pv in v.items():
                props[str(pk)] = True if pv is None else _ais_clean_schema_node(pv)
            cleaned[k] = props
            continue
        if k in ("$defs", "definitions") and isinstance(v, dict):
            cleaned[k] = {str(dk): _ais_clean_schema_node(dv) for dk, dv in v.items()}
            continue
        if k in ("anyOf", "oneOf") and isinstance(v, list):
            branches = [_ais_clean_schema_node(b) for b in v if b is not False]
            if any(b is True for b in branches):
                continue
            cleaned[k] = branches
            continue
        if k == "allOf" and isinstance(v, list):
            branches = [_ais_clean_schema_node(b) for b in v if b is not True]
            cleaned[k] = branches
            continue
        if k in ("items", "not", "additionalProperties"):
            cleaned[k] = _ais_clean_schema_node(v)
            continue
        if k == "prefixItems" and isinstance(v, list):
            cleaned[k] = [_ais_clean_schema_node(b) for b in v]
            continue
        cleaned[k] = v
    return cleaned


def _ais_clean_schema_input(raw_schema: Any) -> dict[str, Any]:
    if (
        raw_schema is None
        or raw_schema is True
        or raw_schema == ""
        or raw_schema == "null"
    ):
        return {"type": "object"}
    if isinstance(raw_schema, str):
        try:
            raw_schema = json.loads(raw_schema)
        except Exception:
            return {"type": "object"}
    if not isinstance(raw_schema, dict) or not raw_schema:
        return {"type": "object"}
    res = _ais_clean_schema_node(raw_schema)
    return res if isinstance(res, dict) and res else {"type": "object"}


def _ais_normalize_function_parameters(schema: Any) -> Any:
    if isinstance(schema, bool):
        return {"type": "object"} if schema else False
    if not isinstance(schema, dict):
        return {"type": "object"}
    out = dict(schema)
    raw_props = out.get("properties")
    props: dict[str, Any] = dict(raw_props) if isinstance(raw_props, dict) else {}
    req = out.get("required")
    if isinstance(req, list):
        for field_name in req:
            if isinstance(field_name, str) and field_name not in props:
                props[field_name] = {}
    if props or "properties" in out:
        out["properties"] = {
            k: (True if v is True else _ais_normalize_function_parameters(v))
            for k, v in props.items()
        }
    for comb in ("anyOf", "oneOf", "allOf", "prefixItems"):
        if isinstance(out.get(comb), list):
            out[comb] = [
                (b if isinstance(b, bool) else _ais_normalize_function_parameters(b))
                for b in out[comb]
            ]
    if isinstance(out.get("items"), dict):
        out["items"] = _ais_normalize_function_parameters(out["items"])
    if isinstance(out.get("not"), dict):
        out["not"] = _ais_normalize_function_parameters(out["not"])
    for defs_key in ("$defs", "definitions"):
        if isinstance(out.get(defs_key), dict):
            out[defs_key] = {
                k: _ais_normalize_function_parameters(v)
                for k, v in out[defs_key].items()
            }
    return out


def _ais_inline_schema_refs(root_schema: dict[str, Any]) -> dict[str, Any]:
    defs_map: dict[str, Any] = {}
    for key in ("$defs", "definitions"):
        sub = root_schema.get(key)
        if isinstance(sub, dict):
            for name, target in sub.items():
                defs_map[f"#/{key}/{name}"] = target

    def _resolve(node: Any, active: frozenset[str]) -> Any:
        if not isinstance(node, dict):
            return node
        ref = node.get("$ref")
        if isinstance(ref, str):
            ref_str = ref.strip()
            if ref_str in active:
                return {"type": "object"}
            target = defs_map.get(ref_str)
            if isinstance(target, dict):
                merged = dict(_resolve(target, active | {ref_str}))
                for k, v in node.items():
                    if k != "$ref":
                        merged[k] = _resolve(v, active)
                return merged
            # Unresolvable ref -> open object fallback
            fallback = {k: _resolve(v, active) for k, v in node.items() if k != "$ref"}
            if "type" not in fallback:
                fallback["type"] = "object"
            return fallback

        out: dict[str, Any] = {}
        for k, v in node.items():
            if k in ("$defs", "definitions"):
                continue
            if k == "properties" and isinstance(v, dict):
                out[k] = {pk: _resolve(pv, active) for pk, pv in v.items()}
            elif k in ("anyOf", "oneOf", "allOf", "prefixItems") and isinstance(
                v, list
            ):
                out[k] = [_resolve(item, active) for item in v]
            elif k in ("items", "not", "additionalProperties") and isinstance(v, dict):
                out[k] = _resolve(v, active)
            else:
                out[k] = v
        return out

    resolved = _resolve(root_schema, frozenset())
    return resolved if isinstance(resolved, dict) else {"type": "object"}


def _ais_open_schema_dict() -> dict[str, Any]:
    scalar_branches = [
        {"type": "STRING"},
        {"type": "NUMBER"},
        {"type": "BOOLEAN"},
    ]
    return {
        "nullable": True,
        "anyOf": [
            *scalar_branches,
            {
                "type": "ARRAY",
                "items": {
                    "nullable": True,
                    "anyOf": list(scalar_branches),
                },
            },
        ],
    }


def _ais_tool_schema_shape(node: Any) -> Any:
    """Fallback skeleton converter stripping unsupported JSON Schema keywords."""
    if isinstance(node, bool):
        return _ais_open_schema_dict() if node else {"not": _ais_open_schema_dict()}
    if not isinstance(node, dict):
        return _ais_open_schema_dict()
    out: dict[str, Any] = {}
    for k in (
        "type",
        "format",
        "description",
        "nullable",
        "required",
        "minProperties",
        "maxProperties",
        "minimum",
        "maximum",
        "minLength",
        "maxLength",
        "pattern",
        "maxItems",
        "minItems",
        "propertyOrdering",
    ):
        if k in node:
            out[k] = node[k]
    if "const" in node:
        cval = node["const"]
        if isinstance(cval, str):
            out["type"] = "string"
            out["enum"] = [cval]
        elif isinstance(cval, bool):
            out["type"] = "boolean"
        elif isinstance(cval, int):
            out["type"] = "integer"
            out["minimum"] = cval
            out["maximum"] = cval
        elif isinstance(cval, float):
            out["type"] = "number"
            out["minimum"] = cval
            out["maximum"] = cval
    if isinstance(node.get("enum"), list):
        str_enums = [str(x) for x in node["enum"] if isinstance(x, str)]
        if str_enums and len(str_enums) == len(node["enum"]):
            out["enum"] = str_enums
        elif all(isinstance(x, bool) for x in node["enum"] if x is not None):
            out.setdefault("type", "boolean")
        elif all(
            isinstance(x, int) and not isinstance(x, bool)
            for x in node["enum"]
            if x is not None
        ):
            out.setdefault("type", "integer")
        elif all(
            isinstance(x, (int, float)) and not isinstance(x, bool)
            for x in node["enum"]
            if x is not None
        ):
            out.setdefault("type", "number")
    if isinstance(node.get("properties"), dict):
        out["properties"] = {
            pk: _ais_tool_schema_shape(pv) for pk, pv in node["properties"].items()
        }
    if "items" in node:
        if node["items"] is False:
            out["items"] = _ais_open_schema_dict()
            out["maxItems"] = 0
        else:
            out["items"] = _ais_tool_schema_shape(node["items"])
    elif isinstance(node.get("prefixItems"), list) and node["prefixItems"]:
        out["items"] = {
            "anyOf": [_ais_tool_schema_shape(b) for b in node["prefixItems"]]
        }
    for comb in ("anyOf", "oneOf", "allOf"):
        if isinstance(node.get(comb), list) and node[comb]:
            out[comb] = [_ais_tool_schema_shape(b) for b in node[comb]]
    if isinstance(node.get("not"), dict):
        out["not"] = _ais_tool_schema_shape(node["not"])
    return out


def _ais_playground_schema(node: Any) -> list[Any]:
    """Encode a cleaned/inlined JSON Schema node into the 23-slot MakerSuite Schema array."""
    if node is True or node == {}:
        node = _ais_open_schema_dict()
    elif node is False:
        node = {"not": _ais_open_schema_dict()}
    if not isinstance(node, dict):
        raise ValueError(f"Invalid schema node: {node!r}")

    work = dict(node)
    for meta_key in ("title", "$id", "$comment"):
        work.pop(meta_key, None)

    if "const" in work:
        cval = work.pop("const")
        if isinstance(cval, str):
            work.setdefault("type", "string")
            work["enum"] = [cval]
        else:
            raise ValueError("Non-string const requires shape fallback")

    unknown = set(work.keys()) - _AIS_SUPPORTED_SCHEMA_KEYS
    if unknown:
        raise ValueError(f"Unsupported schema keywords: {sorted(unknown)}")

    nullable: bool | None = (
        work.get("nullable") if isinstance(work.get("nullable"), bool) else None
    )

    # Normalize type array e.g. ["string", "null"]
    raw_type = work.get("type")
    if isinstance(raw_type, list):
        non_null_types = [str(t).upper() for t in raw_type if str(t).lower() != "null"]
        if len(non_null_types) < len(raw_type):
            nullable = True
        if len(non_null_types) == 1:
            work["type"] = non_null_types[0]
        elif len(non_null_types) > 1:
            work.pop("type", None)
            work["anyOf"] = [{"type": t} for t in non_null_types]
        else:
            work.pop("type", None)
            nullable = True

    # Strip {"type": "null"} branches from anyOf / oneOf
    for comb in ("anyOf", "oneOf"):
        branches = work.get(comb)
        if isinstance(branches, list):
            kept = []
            saw_null = False
            for b in branches:
                if (
                    isinstance(b, dict)
                    and str(b.get("type") or "").lower() == "null"
                    and len(b) == 1
                ):
                    saw_null = True
                else:
                    kept.append(b)
            if saw_null:
                nullable = True
                if len(kept) == 1 and isinstance(kept[0], dict):
                    single = kept[0]
                    work.pop(comb, None)
                    for sk, sv in single.items():
                        work.setdefault(sk, sv)
                else:
                    work[comb] = kept

    # Normalize `not`
    if "not" in work:
        not_val = work["not"]
        if not_val is False:
            work.pop("not", None)
        elif (
            isinstance(not_val, dict)
            and str(not_val.get("type") or "").lower() == "null"
            and len(not_val) == 1
        ):
            work.pop("not", None)
            nullable = False
        elif isinstance(not_val, str):
            work["not"] = {"type": "STRING", "enum": [not_val]}
        elif isinstance(not_val, list) and all(isinstance(x, str) for x in not_val):
            work["not"] = {"type": "STRING", "enum": list(not_val)}

    # Normalize `items: false` and `prefixItems`
    if work.get("items") is False:
        work["items"] = _ais_open_schema_dict()
        work["maxItems"] = 0
    if "prefixItems" in work:
        p_items = work.pop("prefixItems")
        if "items" not in work and isinstance(p_items, list) and p_items:
            work["items"] = {"anyOf": p_items}

    # Implicit type inference
    type_str = str(work.get("type") or "").upper()
    if type_str == "NULL":
        raise ValueError("Standalone NULL schema type is not supported")
    if not type_str:
        if (
            isinstance(work.get("properties"), dict)
            or "minProperties" in work
            or "maxProperties" in work
        ):
            type_str = "OBJECT"
        elif "items" in work or "minItems" in work or "maxItems" in work:
            type_str = "ARRAY"
        elif any(
            k in work for k in ("enum", "pattern", "format", "minLength", "maxLength")
        ):
            type_str = "STRING"
        elif "minimum" in work or "maximum" in work:
            type_str = "NUMBER"

    if type_str == "ARRAY" and "items" not in work:
        work["items"] = _ais_open_schema_dict()

    if (
        not type_str
        and not work.get("anyOf")
        and not work.get("oneOf")
        and not work.get("allOf")
        and not work.get("not")
    ):
        open_d = _ais_open_schema_dict()
        work["anyOf"] = open_d["anyOf"]
        if nullable is None:
            nullable = True

    type_code = _AIS_SCHEMA_TYPE_CODES.get(type_str, 0)

    enum_list: list[str] | None = None
    if "enum" in work:
        raw_enum = work["enum"]
        if not isinstance(raw_enum, list) or not all(
            isinstance(x, str) for x in raw_enum
        ):
            raise ValueError("Playground enum only supports string values")
        enum_list = [str(x) for x in raw_enum]

    wire: list[Any] = [None] * 23
    wire[0] = type_code
    if isinstance(work.get("format"), str) and work["format"]:
        wire[1] = work["format"]
    if isinstance(work.get("description"), str) and work["description"]:
        wire[2] = work["description"]
    if nullable is not None:
        wire[3] = bool(nullable)
    if enum_list:
        wire[4] = enum_list
    if "items" in work and work["items"] is not None:
        wire[5] = _ais_playground_schema(work["items"])
    if isinstance(work.get("properties"), dict) and work["properties"]:
        props_dict = work["properties"]
        wire[6] = [
            [str(pk), _ais_playground_schema(props_dict[pk])]
            for pk in sorted(props_dict.keys())
        ]
    if isinstance(work.get("required"), list) and work["required"]:
        wire[7] = [str(r) for r in work["required"] if isinstance(r, str)]
    if isinstance(work.get("minProperties"), int):
        wire[8] = work["minProperties"]
    if isinstance(work.get("maxProperties"), int):
        wire[9] = work["maxProperties"]
    if isinstance(work.get("minimum"), (int, float)) and not isinstance(
        work.get("minimum"), bool
    ):
        wire[10] = work["minimum"]
    if isinstance(work.get("maximum"), (int, float)) and not isinstance(
        work.get("maximum"), bool
    ):
        wire[11] = work["maximum"]
    if isinstance(work.get("minLength"), int):
        wire[12] = work["minLength"]
    if isinstance(work.get("maxLength"), int):
        wire[13] = work["maxLength"]
    if isinstance(work.get("pattern"), str) and work["pattern"]:
        wire[14] = work["pattern"]
    if "example" in work and work["example"] is not None:
        wire[15] = _ais_encode_value(work["example"])
    elif "default" in work and work["default"] is not None:
        wire[15] = _ais_encode_value(work["default"])
    if isinstance(work.get("oneOf"), list) and work["oneOf"]:
        wire[16] = [_ais_playground_schema(b) for b in work["oneOf"]]
    if isinstance(work.get("anyOf"), list) and work["anyOf"]:
        wire[17] = [_ais_playground_schema(b) for b in work["anyOf"]]
    if isinstance(work.get("allOf"), list) and work["allOf"]:
        wire[18] = [_ais_playground_schema(b) for b in work["allOf"]]
    if "not" in work and work["not"] is not None:
        wire[19] = _ais_playground_schema(work["not"])
    if isinstance(work.get("maxItems"), int):
        wire[20] = work["maxItems"]
    if isinstance(work.get("minItems"), int):
        wire[21] = work["minItems"]
    if isinstance(work.get("propertyOrdering"), list) and work["propertyOrdering"]:
        wire[22] = [str(p) for p in work["propertyOrdering"] if isinstance(p, str)]

    while len(wire) > 1 and wire[-1] is None:
        wire.pop()
    return wire


def _ais_schema_wire_needs_build(wire: Any) -> bool:
    if not isinstance(wire, list) or not wire:
        return False
    if wire[0] in (0, None):
        return True
    if (
        len(wire) > 5
        and isinstance(wire[5], list)
        and _ais_schema_wire_needs_build(wire[5])
    ):
        return True
    if len(wire) > 6 and isinstance(wire[6], list):
        for pair in wire[6]:
            if (
                isinstance(pair, list)
                and len(pair) >= 2
                and _ais_schema_wire_needs_build(pair[1])
            ):
                return True
    for idx in (16, 17, 18):
        if len(wire) > idx and isinstance(wire[idx], list):
            for branch in wire[idx]:
                if _ais_schema_wire_needs_build(branch):
                    return True
    if (
        len(wire) > 19
        and isinstance(wire[19], list)
        and _ais_schema_wire_needs_build(wire[19])
    ):
        return True
    return False


def _ais_project_tool_schema(wire: list[Any]) -> list[Any]:
    """Ensure every Schema node has a non-zero type code in slot 0."""
    if not isinstance(wire, list) or not wire:
        return [1]
    if len(wire) > 5 and isinstance(wire[5], list):
        wire[5] = _ais_project_tool_schema(wire[5])
    if len(wire) > 6 and isinstance(wire[6], list):
        for pair in wire[6]:
            if isinstance(pair, list) and len(pair) >= 2 and isinstance(pair[1], list):
                pair[1] = _ais_project_tool_schema(pair[1])
    for idx in (16, 17, 18):
        if len(wire) > idx and isinstance(wire[idx], list):
            wire[idx] = [
                _ais_project_tool_schema(b) if isinstance(b, list) else b
                for b in wire[idx]
            ]
            if wire[0] in (0, None) and wire[idx]:
                first_branch = wire[idx][0]
                if isinstance(first_branch, list) and first_branch:
                    wire[0] = first_branch[0] or 1
                    if wire[0] == 5 and (len(wire) <= 5 or wire[5] is None):
                        while len(wire) <= 5:
                            wire.append(None)
                        wire[5] = (
                            first_branch[5]
                            if len(first_branch) > 5 and first_branch[5] is not None
                            else [1]
                        )
    if len(wire) > 19 and isinstance(wire[19], list):
        wire[19] = _ais_project_tool_schema(wire[19])
    if wire[0] in (0, None):
        wire[0] = 1
    return wire


def _ais_encode_function_parameters(
    raw_params: Any, description: str = "", strict: bool = False
) -> tuple[list[Any], str]:
    """Run the 5-step schema pipeline and return (parameters_wire, updated_description)."""
    step1 = _ais_clean_schema_input(raw_params)
    step2 = _ais_normalize_function_parameters(step1)
    normalized_raw_json = json.dumps(step2, separators=(",", ":"), ensure_ascii=False)
    step3 = _ais_inline_schema_refs(step2)
    fallback_triggered = False
    try:
        wire = _ais_playground_schema(step3)
    except Exception:
        fallback_triggered = True
        shaped = _ais_tool_schema_shape(step3)
        wire = _ais_playground_schema(shaped)

    needs_contract_desc = (
        fallback_triggered
        or strict
        or _ais_schema_wire_needs_build(wire)
        or any(
            kw in normalized_raw_json
            for kw in (
                '"additionalProperties"',
                '"prefixItems"',
                '"exclusiveMinimum"',
                '"propertyNames"',
                '"$ref"',
            )
        )
    )
    final_desc = str(description or "").strip()
    if needs_contract_desc:
        suffix = f"Arguments must follow this JSON Schema: {normalized_raw_json}"
        if suffix not in final_desc:
            final_desc = f"{final_desc}\n{suffix}".strip()
    wire = _ais_project_tool_schema(wire)
    return wire, final_desc


# ---- Tools (`body[6]`), `toolConfig` (`body[13]`) & Local Tool Contract ------
@dataclass
class _AisToolContract:
    explicit_tools: bool = False
    tools_wire: list[Any] | None = None
    tool_config_wire: list[Any] | None = None
    system_suffix: str = ""
    require_call: bool = False
    max_calls: int | None = None
    allowed_names: frozenset[str] | None = None


def _ais_prepare_tools_and_contract(
    body: dict[str, Any],
    timezone: str = "UTC",
    *,
    model_info: _AisModelInfo | None = None,
) -> _AisToolContract:
    raw_tools = body.get("tools")
    raw_choice = body.get("tool_choice")
    parallel_calls = body.get("parallel_tool_calls")

    choice_mode = "auto"
    allowed_set: set[str] | None = None
    if isinstance(raw_choice, str):
        cm = raw_choice.strip().lower()
        if cm in ("none", "auto", "required"):
            choice_mode = cm
    elif isinstance(raw_choice, dict):
        ctype = str(raw_choice.get("type") or "").strip().lower()
        if ctype == "none":
            choice_mode = "none"
        elif ctype in ("required", "any"):
            choice_mode = "required"
        elif ctype == "function":
            fn_obj = raw_choice.get("function")
            fn_name = (
                str(fn_obj.get("name") or "").strip()
                if isinstance(fn_obj, dict)
                else str(raw_choice.get("name") or "").strip()
            )
            if fn_name:
                choice_mode = "required"
                allowed_set = {fn_name}
        elif ctype == "allowed_tools":
            mode_val = str(raw_choice.get("mode") or "auto").strip().lower()
            if mode_val in ("required", "any"):
                choice_mode = "required"
            tools_arr = raw_choice.get("tools")
            if isinstance(tools_arr, list):
                names = set()
                for t_item in tools_arr:
                    if isinstance(t_item, dict):
                        fn_sub = t_item.get("function")
                        n = (
                            str(fn_sub.get("name") or "").strip()
                            if isinstance(fn_sub, dict)
                            else str(t_item.get("name") or "").strip()
                        )
                        if n:
                            names.add(n)
                if names:
                    allowed_set = names

    if choice_mode == "none":
        return _AisToolContract(explicit_tools=True, tools_wire=None)

    fn_decls: list[list[Any]] = []
    fn_names: list[str] = []
    builtin_tools: list[list[Any]] = []
    has_code_exec = False
    has_url_context = False
    has_google_maps = False
    has_web_search = False
    has_image_search = False

    if isinstance(raw_tools, list):
        for tool in raw_tools:
            if not isinstance(tool, dict):
                continue
            ttype = str(tool.get("type") or "function").strip().lower()
            if ttype == "function":
                fn = (
                    tool.get("function")
                    if isinstance(tool.get("function"), dict)
                    else tool
                )
                if not isinstance(fn, dict):
                    continue
                name = str(fn.get("name") or "").strip()
                if not name:
                    continue
                if allowed_set is not None and name not in allowed_set:
                    continue
                desc = str(fn.get("description") or "").strip()
                strict = bool(fn.get("strict") is True)
                params_wire, updated_desc = _ais_encode_function_parameters(
                    fn.get("parameters"), description=desc, strict=strict
                )
                fn_decls.append([name, updated_desc, params_wire])
                fn_names.append(name)
            elif ttype in ("code_execution", "code_interpreter"):
                has_code_exec = True
                builtin_tools.append([[]])
            elif ttype in ("google_search", "web_search", "web_search_preview"):
                has_web_search = True
            elif ttype == "image_search":
                has_image_search = True
            elif ttype == "url_context":
                has_url_context = True
                builtin_tools.append([None, None, None, None, None, None, None, []])
            elif ttype == "google_maps":
                has_google_maps = True
                builtin_tools.append([None] * 10 + [[]])

    if has_google_maps and (has_code_exec or has_url_context):
        raise ValueError(
            "google_maps cannot be combined with code_execution or url_context"
        )

    if has_web_search or has_image_search:
        search_types = (
            [[], []]
            if (has_web_search and has_image_search)
            else [[]]
            if has_web_search
            else [None, []]
        )
        builtin_tools.append([None, None, None, [None, search_types]])

    if allowed_set is not None and not fn_decls:
        raise ValueError(
            f"tool_choice referenced undeclared function(s): {sorted(allowed_set)}"
        )

    tools_wire: list[Any] = []
    if fn_decls:
        tools_wire.append([None, fn_decls])
    tools_wire.extend(builtin_tools)

    if not tools_wire:
        if model_info is not None and 49 in model_info.capabilities:
            return _AisToolContract(
                explicit_tools=True,
                tools_wire=[[None, None, None, [None, []]]],
            )
        return _AisToolContract(explicit_tools=False, tools_wire=None)

    sys_lines: list[str] = []
    require_call = False
    if choice_mode == "required" and fn_names:
        require_call = True
        sys_lines.append(
            f"Use one of these tools in this response: {', '.join(fn_names)}. Use the tool before answering."
        )
    max_calls: int | None = None
    if parallel_calls is False and fn_names:
        max_calls = 1
        sys_lines.append("Call at most one function in this response.")

    tz = str(timezone or "").strip()
    retrieval_cfg = [None, None, tz] if tz else None
    server_side = bool(builtin_tools and fn_decls)
    tool_config_wire: list[Any] | None = None
    if server_side:
        tool_config_wire = [retrieval_cfg, None, True]
    elif retrieval_cfg is not None:
        tool_config_wire = [retrieval_cfg]

    return _AisToolContract(
        explicit_tools=True,
        tools_wire=tools_wire,
        tool_config_wire=tool_config_wire,
        system_suffix="\n".join(sys_lines),
        require_call=require_call,
        max_calls=max_calls,
        allowed_names=frozenset(fn_names) if allowed_set is not None else None,
    )


# ---- Message / Multimodal / FunctionCall / FunctionResult Encoding -----------
_AIS_YOUTUBE_URL_RE = re.compile(
    r"https?://(?:www\.|m\.)?(?:youtube\.com/watch\?[^\s\"'<>]*v=([A-Za-z0-9_-]{11})|youtu\.be/([A-Za-z0-9_-]{11}))[^\s\"'<>]*",
    re.IGNORECASE,
)

_DSH_IMAGE_HANDLE_RE = re.compile(
    r'Image\s+"([^"]*)"\s+\(sha256:([0-9a-fA-F]+)\);[^\n]*?Normalized\s+copy[^\n]*?:\s+"([^"]+)"[^\n]*?before\s+editing\.',
    re.DOTALL,
)

_AIS_INLINE_FILE_MAX_BYTES = 20 * 1024 * 1024

_AIS_ATTACHMENT_FILENAMES: dict[str, str] = {}


def _ais_extract_dsh_file_handle_inline_parts(text: str) -> list[list[Any]]:
    if not text or "[File " not in text:
        return []
    inline_parts: list[list[Any]] = []
    seen_paths: set[str] = set()
    for m in _DSH_FILE_HANDLE_RE.finditer(text):
        file_name = (m.group(1) or "").strip()
        saved_path_str = (m.group(4) or "").strip()
        if not saved_path_str or saved_path_str in seen_paths:
            continue
        seen_paths.add(saved_path_str)
        try:
            p = Path(saved_path_str)
            if not p.is_file():
                continue
            size = p.stat().st_size
            if size <= 0 or size > _AIS_INLINE_FILE_MAX_BYTES:
                continue
            raw_bytes = p.read_bytes()
            sha_hex = hashlib.sha256(raw_bytes).hexdigest()
            resolved_name = file_name or p.name
            if resolved_name:
                _AIS_ATTACHMENT_FILENAMES[sha_hex] = resolved_name
            b64 = base64.b64encode(raw_bytes).decode("ascii")
            mime = _gemini_guess_file_mime(
                resolved_name or saved_path_str, "application/pdf"
            )
            inline_parts.append([None, None, [mime, b64]])
        except OSError:
            continue
    return inline_parts


def _ais_encode_text_with_youtube_parts(text: str) -> list[list[Any]]:
    raw = str(text or "")
    if not raw:
        return []
    parts: list[list[Any]] = []
    cursor = 0
    for m in _AIS_YOUTUBE_URL_RE.finditer(raw):
        vid = m.group(1) or m.group(2)
        if not vid:
            continue
        before = raw[cursor : m.start()]
        if before:
            parts.append([None, before])
        yt_url = f"https://www.youtube.com/watch?v={vid}"
        parts.append([None, None, None, None, None, None, ["video/*", yt_url]])
        cursor = m.end()
    tail = raw[cursor:]
    if tail or not parts:
        parts.append([None, tail])
    return parts


def _ais_encode_user_content_parts(
    content: Any, *, strip_dsh_context: bool = True
) -> tuple[list[list[Any]], list[str]]:
    ctx_blocks: list[str] = []

    def _clean_text(raw_t: str) -> str:
        if not strip_dsh_context or not raw_t:
            return raw_t
        clean_u, extracted = _m_ve_gemini_common_store._dsh_split_user_text_and_context(
            raw_t
        )
        if extracted:
            ctx_blocks.extend(extracted)
        return clean_u

    if isinstance(content, str):
        cleaned = _clean_text(content)
        if not cleaned:
            return [], ctx_blocks
        out_parts = _ais_encode_text_with_youtube_parts(cleaned)
        if strip_dsh_context:
            out_parts.extend(_ais_extract_dsh_file_handle_inline_parts(cleaned))
        return out_parts, ctx_blocks
    if not isinstance(content, list):
        cleaned = _clean_text(str(content or ""))
        if not cleaned:
            return [], ctx_blocks
        out_parts = [[None, cleaned]]
        if strip_dsh_context:
            out_parts.extend(_ais_extract_dsh_file_handle_inline_parts(cleaned))
        return out_parts, ctx_blocks
    parts: list[list[Any]] = []
    deferred_file_parts: list[list[Any]] = []
    pending_img_names: list[str] = []

    def _append_text_parts(new_t_parts: list[list[Any]]) -> None:
        for tp in new_t_parts:
            if (
                parts
                and isinstance(parts[-1], list)
                and len(parts[-1]) > 1
                and isinstance(parts[-1][1], str)
                and parts[-1][1]
                and isinstance(tp, list)
                and len(tp) > 1
                and isinstance(tp[1], str)
                and tp[1]
            ):
                prev_s = parts[-1][1]
                cur_s = tp[1]
                if not prev_s.endswith("\n") and not cur_s.startswith("\n"):
                    tp = [None, "\n" + cur_s]
            parts.append(tp)

    for block in content:
        if isinstance(block, str):
            cleaned = _clean_text(block)
            if cleaned:
                for m_img in _DSH_IMAGE_HANDLE_RE.finditer(cleaned):
                    if m_img.group(1):
                        pending_img_names.append(m_img.group(1).strip())
                _append_text_parts(_ais_encode_text_with_youtube_parts(cleaned))
                if strip_dsh_context:
                    deferred_file_parts.extend(
                        _ais_extract_dsh_file_handle_inline_parts(cleaned)
                    )
            continue
        if not isinstance(block, dict):
            continue
        btype = str(block.get("type") or "text").strip().lower()
        if btype in ("text", "input_text"):
            txt = str(block.get("text") or block.get("content") or "")
            cleaned = _clean_text(txt)
            if cleaned:
                for m_img in _DSH_IMAGE_HANDLE_RE.finditer(cleaned):
                    if m_img.group(1):
                        pending_img_names.append(m_img.group(1).strip())
                _append_text_parts(_ais_encode_text_with_youtube_parts(cleaned))
                if strip_dsh_context:
                    deferred_file_parts.extend(
                        _ais_extract_dsh_file_handle_inline_parts(cleaned)
                    )
        elif btype in ("image_url", "input_image"):
            img_val = block.get("image_url")
            url_str = (
                str(img_val.get("url") or "").strip()
                if isinstance(img_val, dict)
                else str(img_val or block.get("url") or "").strip()
            )
            parsed = _gemini_parse_data_uri(url_str)
            if parsed is not None:
                mime, b64 = parsed
                img_name = (
                    pending_img_names.pop(0)
                    if pending_img_names
                    else str(
                        block.get("filename")
                        or block.get("name")
                        or (
                            img_val.get("filename") if isinstance(img_val, dict) else ""
                        )
                        or ""
                    ).strip()
                )
                if img_name and b64:
                    try:
                        img_sha = hashlib.sha256(base64.b64decode(b64)).hexdigest()
                        _AIS_ATTACHMENT_FILENAMES[img_sha] = img_name
                    except Exception:
                        pass
                parts.append([None, None, [mime, b64]])
            elif url_str:
                _append_text_parts([[None, f"[image: {url_str}]"]])
        elif btype == "input_audio":
            aud = block.get("input_audio")
            if isinstance(aud, dict):
                b64 = re.sub(r"\s+", "", str(aud.get("data") or ""))
                fmt = str(aud.get("format") or "wav").strip().lower()
                mime = "audio/mpeg" if fmt == "mp3" else f"audio/{fmt}"
                if b64:
                    parts.append([None, None, [mime, b64]])
        elif btype in ("file", "input_file"):
            raw_file = block.get("file")
            fobj: dict[str, Any] = raw_file if isinstance(raw_file, dict) else block
            fdata = str(fobj.get("file_data") or fobj.get("data") or "").strip()
            fname = str(fobj.get("filename") or fobj.get("name") or "").strip()
            parsed = _gemini_parse_data_uri(fdata)
            if parsed is not None:
                mime, b64 = parsed
                if fname and b64:
                    try:
                        f_sha = hashlib.sha256(base64.b64decode(b64)).hexdigest()
                        _AIS_ATTACHMENT_FILENAMES[f_sha] = fname
                    except Exception:
                        pass
                parts.append([None, None, [mime, b64]])
            elif fdata:
                mime = str(fobj.get("mime_type") or "application/pdf").strip()
                clean_f_b64 = re.sub(r"\s+", "", fdata)
                if fname and clean_f_b64:
                    try:
                        f_sha = hashlib.sha256(
                            base64.b64decode(clean_f_b64)
                        ).hexdigest()
                        _AIS_ATTACHMENT_FILENAMES[f_sha] = fname
                    except Exception:
                        pass
                parts.append([None, None, [mime, clean_f_b64]])
    if deferred_file_parts:
        parts.extend(deferred_file_parts)
    return parts, ctx_blocks


def _ais_normalize_tool_result_parts(
    func_name: str, call_id: str, raw_content: Any
) -> list[list[Any]]:
    extra_media_parts: list[list[Any]] = []
    if isinstance(raw_content, list):
        text_chunks: list[str] = []
        for item in raw_content:
            if isinstance(item, dict):
                itype = str(item.get("type") or "text").strip().lower()
                if itype in ("text", "input_text"):
                    text_chunks.append(str(item.get("text") or ""))
                else:
                    extra_media, _ = _ais_encode_user_content_parts(
                        [item], strip_dsh_context=False
                    )
                    extra_media_parts.extend(extra_media)
            elif isinstance(item, str):
                text_chunks.append(item)
        raw_text = "\n".join(text_chunks)
    else:
        raw_text = "" if raw_content is None else str(raw_content)

    trimmed = raw_text.strip()
    result_obj: dict[str, Any]
    if trimmed.startswith("{"):
        try:
            parsed = json.loads(trimmed)
            if isinstance(parsed, dict):
                result_obj = parsed
            else:
                result_obj = {"result": parsed}
        except Exception:
            result_obj = {"result": raw_text}
    elif trimmed and trimmed[0] in (
        "[",
        '"',
        "t",
        "f",
        "n",
        "-",
        "0",
        "1",
        "2",
        "3",
        "4",
        "5",
        "6",
        "7",
        "8",
        "9",
    ):
        try:
            parsed = json.loads(trimmed)
            result_obj = parsed if isinstance(parsed, dict) else {"result": parsed}
        except Exception:
            result_obj = {"result": raw_text}
    else:
        result_obj = {"result": raw_text}

    fn_res_val: list[Any] = [func_name, _ais_encode_struct(result_obj)]
    if call_id:
        fn_res_val.append(call_id)
    part_11: list[Any] = [None] * 12
    part_11[11] = fn_res_val
    return [part_11, *extra_media_parts]


def _ais_extract_stale_edit_retries(
    messages: Sequence[Any],
    sess_state: AisToolHopSessionProtocol | None,
) -> list[tuple[str, dict[str, Any]]]:
    """Inspect the trailing tool results of `messages` for DSH `file changed since it was read` (`FS_STALE_VERSION`) errors on `edit` calls that have not yet been auto-healed."""
    if sess_state is None or not messages:
        return []
    msg_list = list(messages)
    mid_turn_user_indices = _ais_identify_mid_turn_user_indices(msg_list, sess_state)
    tail_tools: list[dict[str, Any]] = []
    assistant_msg: dict[str, Any] | None = None
    for idx in range(len(msg_list) - 1, -1, -1):
        msg = msg_list[idx]
        if not isinstance(msg, dict):
            continue
        r = str(msg.get("role") or "").strip().lower()
        if r in ("tool", "function"):
            tail_tools.append(msg)
        elif r == "assistant":
            assistant_msg = msg
            break
        elif r in ("system", "developer"):
            continue
        elif r == "user":
            if idx in mid_turn_user_indices:
                continue
            raw_u = _m_ve_gemini_common_store._dsh_extract_message_plain_text(msg)
            clean_u, _ = _m_ve_gemini_common_store._dsh_split_user_text_and_context(
                raw_u
            )
            if not clean_u.strip() and not _dsh_user_msg_has_media_blocks(msg):
                continue
            return []
        else:
            return []
    if not tail_tools or assistant_msg is None:
        return []
    raw_tcs = assistant_msg.get("tool_calls")
    if not isinstance(raw_tcs, list) or not raw_tcs:
        return []
    tc_by_id: dict[str, dict[str, Any]] = {}
    for tc in raw_tcs:
        if isinstance(tc, dict):
            tid = str(tc.get("id") or "").strip()
            if tid:
                tc_by_id[tid] = tc

    retries: list[tuple[str, dict[str, Any]]] = []
    for t_msg in reversed(tail_tools):
        call_id = str(t_msg.get("tool_call_id") or t_msg.get("id") or "").strip()
        if not call_id or call_id in sess_state.stale_retried_call_ids:
            continue
        tc_entry = tc_by_id.get(call_id)
        if tc_entry is None:
            continue
        fn_obj = tc_entry.get("function")
        fn_dict: dict[str, Any] = fn_obj if isinstance(fn_obj, dict) else tc_entry
        fn_name = str(fn_dict.get("name") or t_msg.get("name") or "").strip()
        if fn_name != "edit":
            continue
        raw_out = _m_ve_gemini_common_models._dsh_stringify_tool_output(
            t_msg.get("content")
        )
        if not _m_ve_gemini_common_store._dsh_is_stale_file_error(raw_out):
            continue
        raw_args = fn_dict.get("arguments", "{}")
        args_dict: dict[str, Any] = {}
        if isinstance(raw_args, dict):
            args_dict = dict(raw_args)
        elif isinstance(raw_args, str) and raw_args.strip():
            try:
                parsed_a = json.loads(raw_args)
                if isinstance(parsed_a, dict):
                    args_dict = parsed_a
            except Exception:
                args_dict = {}
        target_fp = str(
            args_dict.get("file_path") or args_dict.get("path") or ""
        ).strip()
        if not target_fp:
            continue
        retries.append((call_id, args_dict))
    return retries


def _ais_fold_mid_turn_user_into_tool_turn(
    contents: list[list[Any]],
    pending_calls: list[dict[str, str]],
    u_parts: list[list[Any]],
    append_turn_fn: Any,
) -> None:
    """Fold a mid-turn DSH `user` message into the active `part_11` (`functionResponse`) tool turn."""
    notice_texts: list[str] = []
    media_parts: list[list[Any]] = []
    for p in u_parts:
        if (
            isinstance(p, list)
            and len(p) == 2
            and p[0] is None
            and isinstance(p[1], str)
        ):
            if p[1].strip():
                notice_texts.append(p[1].strip())
        elif isinstance(p, list):
            media_parts.append(p)

    notice_str = "\n\n".join(notice_texts).strip()
    if contents and contents[-1][1] == "user":
        last_turn_parts = contents[-1][0]
        last_p11: list[Any] | None = None
        for p in reversed(last_turn_parts):
            if isinstance(p, list) and len(p) > 11 and isinstance(p[11], list):
                last_p11 = p
                break
        if last_p11 is not None:
            if notice_str:
                fn_res_val = last_p11[11]
                decoded_val = (
                    _ais_decode_struct(fn_res_val[1])
                    if len(fn_res_val) > 1
                    else {"result": ""}
                )
                cur_obj: dict[str, Any] = (
                    dict(decoded_val)
                    if isinstance(decoded_val, dict)
                    else {"result": decoded_val}
                )
                if isinstance(cur_obj.get("result"), str):
                    prev_r = str(cur_obj["result"])
                    cur_obj["result"] = (
                        f"{prev_r}\n\n--- [Harness Notice] ---\n{notice_str}"
                        if prev_r
                        else notice_str
                    )
                else:
                    prev_n = str(cur_obj.get("harness_notice") or "")
                    cur_obj["harness_notice"] = (
                        f"{prev_n}\n\n{notice_str}" if prev_n else notice_str
                    )
                fn_res_val[1] = _ais_encode_struct(cur_obj)
            if media_parts:
                last_turn_parts.extend(media_parts)
            return

    fn_name = pending_calls[0]["name"] if pending_calls else "tool"
    call_id = pending_calls[0]["id"] if pending_calls else ""
    synth_parts = _ais_normalize_tool_result_parts(fn_name, call_id, notice_str)
    if media_parts:
        synth_parts.extend(media_parts)
    append_turn_fn("user", synth_parts)


def _ais_build_contents_and_system(
    messages: Sequence[Any],
    system_suffix: str = "",
    *,
    sess_state: AisToolHopSessionProtocol | None = None,
) -> tuple[list[list[Any]], list[Any] | None]:
    msg_list = list(messages or [])
    mid_turn_user_indices = _ais_identify_mid_turn_user_indices(msg_list, sess_state)
    system_texts: list[str] = []
    reminder_blocks: list[str] = []
    latest_runtime_context = ""
    latest_policy_notice = ""
    latest_wd_notice = ""
    contents: list[list[Any]] = []
    pending_calls: list[dict[str, str]] = []
    pending_mid_turn_u_parts: list[list[Any]] = []
    pending_compaction_summary = ""

    def _has_active_p11() -> bool:
        if not contents or contents[-1][1] != "user":
            return False
        return any(
            isinstance(p, list) and len(p) > 11 and isinstance(p[11], list)
            for p in contents[-1][0]
        )

    def _flush_pending_mid_turn_u() -> None:
        if not pending_mid_turn_u_parts:
            return
        buffered = list(pending_mid_turn_u_parts)
        pending_mid_turn_u_parts.clear()
        _ais_fold_mid_turn_user_into_tool_turn(
            contents, pending_calls, buffered, _append_turn
        )

    def _record_context_blocks(ctx_list: list[str]) -> None:
        nonlocal latest_runtime_context, latest_policy_notice, latest_wd_notice
        for c_blk in ctx_list:
            cls_blk = _m_ve_gemini_common_store._dsh_classify_context_block(c_blk)
            if cls_blk == "runtime_cleared":
                latest_runtime_context = c_blk
                latest_policy_notice = ""
                latest_wd_notice = ""
                continue
            if cls_blk == "policy_snapshot":
                if _m_ve_gemini_common_store._dsh_snapshot_has_valid_wd(c_blk):
                    latest_wd_notice = ""
                elif not latest_wd_notice:
                    prev_wd = (
                        _m_ve_gemini_common_store._dsh_extract_valid_wd_lines(
                            latest_policy_notice
                        )
                        if latest_policy_notice
                        else ""
                    ) or (
                        _m_ve_gemini_common_store._dsh_extract_valid_wd_lines(
                            latest_runtime_context
                        )
                        if latest_runtime_context
                        else ""
                    )
                    if prev_wd:
                        latest_wd_notice = prev_wd
                latest_runtime_context = c_blk
                latest_policy_notice = ""
            elif cls_blk == "policy_notice":
                if _m_ve_gemini_common_store._dsh_snapshot_has_valid_wd(c_blk):
                    latest_wd_notice = ""
                elif not latest_wd_notice and latest_policy_notice:
                    prev_wd = _m_ve_gemini_common_store._dsh_extract_valid_wd_lines(
                        latest_policy_notice
                    )
                    if prev_wd:
                        latest_wd_notice = prev_wd
                latest_policy_notice = c_blk
            elif cls_blk == "wd_notice":
                latest_wd_notice = c_blk
            elif cls_blk == "time_ctx":
                continue
            else:
                _m_ve_gemini_common_store._dsh_upsert_reminder_block(
                    reminder_blocks, c_blk
                )

    def _append_turn(role_wire: str, parts_to_add: list[list[Any]]) -> None:
        if not parts_to_add:
            return
        if contents and contents[-1][1] == role_wire:
            if (
                role_wire == "user"
                and len(parts_to_add) == 1
                and len(parts_to_add[0]) == 2
                and parts_to_add[0][0] is None
                and isinstance(parts_to_add[0][1], str)
                and contents[-1][0]
                and len(contents[-1][0][-1]) == 2
                and contents[-1][0][-1][0] is None
                and isinstance(contents[-1][0][-1][1], str)
            ):
                prev_txt = contents[-1][0][-1][1]
                new_txt = parts_to_add[0][1]
                contents[-1][0][-1][1] = (
                    f"{prev_txt}\n\n{new_txt}"
                    if prev_txt and new_txt
                    else (prev_txt or new_txt)
                )
            else:
                contents[-1][0].extend(parts_to_add)
        else:
            contents.append([list(parts_to_add), role_wire])

    for msg_idx, msg in enumerate(msg_list):
        if not isinstance(msg, dict):
            continue
        role = str(msg.get("role") or "user").strip().lower()
        name_prefix = str(msg.get("name") or "").strip()

        if role in ("system", "developer"):
            raw_c = msg.get("content")
            if isinstance(raw_c, list):
                txt = "\n".join(
                    str(b.get("text") or "")
                    for b in raw_c
                    if isinstance(b, dict) and b.get("text")
                )
            else:
                txt = str(raw_c or "")
            if txt.strip():
                if name_prefix and role != "system":
                    txt = f"{name_prefix}: {txt}"
                system_texts.append(txt)
            continue

        if role in ("tool", "function"):
            call_id = str(msg.get("tool_call_id") or msg.get("id") or "").strip()
            fn_name = str(msg.get("name") or "").strip()
            matched_idx = -1
            if call_id:
                for idx, pc in enumerate(pending_calls):
                    if pc["id"] == call_id:
                        matched_idx = idx
                        break
            if matched_idx < 0 and len(pending_calls) == 1:
                if not fn_name or pending_calls[0]["name"] == fn_name:
                    matched_idx = 0
            if matched_idx >= 0:
                matched = pending_calls.pop(matched_idx)
                if not fn_name:
                    fn_name = matched["name"]
                if not call_id:
                    call_id = matched["id"]
            if not fn_name:
                fn_name = "tool"
            res_parts = _ais_normalize_tool_result_parts(
                fn_name, call_id, msg.get("content")
            )
            _append_turn("user", res_parts)
            if pending_mid_turn_u_parts:
                _flush_pending_mid_turn_u()
            continue

        if role == "assistant":
            _flush_pending_mid_turn_u()
            raw_c = msg.get("content")
            plain_a = ""
            if isinstance(raw_c, str):
                plain_a = raw_c
            elif isinstance(raw_c, list):
                plain_a = "".join(
                    str(b.get("text") or "")
                    for b in raw_c
                    if isinstance(b, dict) and b.get("text")
                )
            tcalls = msg.get("tool_calls")
            has_tcalls = isinstance(tcalls, list) and bool(tcalls)

            # Strip duplicate compaction summary assistant message injected by DSH
            if (
                not has_tcalls
                and pending_compaction_summary
                and _m_ve_gemini_common_store._dsh_is_compaction_duplicate_assistant(
                    plain_a.strip(), pending_compaction_summary
                )
            ):
                pending_compaction_summary = ""
                continue
            pending_compaction_summary = ""

            model_parts: list[list[Any]] = []
            reasoning_txt = _GEMINI_PROGRESS_REMINDER_RE.sub(
                "\n\n",
                _GEMINI_ATTRIBUTION_BANNER_RE.sub(
                    "", str(msg.get("reasoning_content") or "")
                ),
            ).strip()
            turn_sig = (
                _AIS_THOUGHT_SIG_STORE.lookup_turn_text(plain_a) if plain_a else ""
            )
            if reasoning_txt and (has_tcalls or turn_sig):
                p_thought: list[Any] = [None] * 13
                p_thought[1] = reasoning_txt
                p_thought[12] = True
                model_parts.append(p_thought)

            if isinstance(raw_c, str) and raw_c:
                model_parts.append([None, raw_c])
            elif isinstance(raw_c, list):
                for b in raw_c:
                    if isinstance(b, dict) and b.get("text"):
                        model_parts.append([None, str(b.get("text"))])

            pending_calls.clear()
            if isinstance(tcalls, list):
                for tc in tcalls:
                    if not isinstance(tc, dict):
                        continue
                    tc_id = str(tc.get("id") or "").strip()
                    raw_fn = tc.get("function")
                    fn_obj: dict[str, Any] = raw_fn if isinstance(raw_fn, dict) else {}
                    tc_name = str(fn_obj.get("name") or tc.get("name") or "").strip()
                    if not tc_name:
                        continue
                    raw_args = fn_obj.get("arguments", "{}")
                    args_dict: dict[str, Any] = {}
                    if isinstance(raw_args, dict):
                        args_dict = raw_args
                    elif isinstance(raw_args, str) and raw_args.strip():
                        try:
                            parsed_a = json.loads(raw_args)
                            if isinstance(parsed_a, dict):
                                args_dict = parsed_a
                        except Exception:
                            args_dict = {}

                    # 3-Tier Thought Signature Recovery
                    sig = ""
                    extra = tc.get("extra_content")
                    if isinstance(extra, dict):
                        g_ext = extra.get("google")
                        if isinstance(g_ext, dict):
                            sig = str(g_ext.get("thought_signature") or "").strip()
                    if not sig:
                        sig = _AIS_THOUGHT_SIG_STORE.lookup(tc_id, tc_name, raw_args)
                    if not sig:
                        sig = AISTUDIO_SKIP_THOUGHT_SIGNATURE

                    fn_call_val: list[Any] = [tc_name, _ais_encode_struct(args_dict)]
                    if tc_id:
                        fn_call_val.append(tc_id)
                    p_call: list[Any] = [None] * 15
                    p_call[10] = fn_call_val
                    p_call[14] = sig
                    model_parts.append(p_call)
                    pending_calls.append({"id": tc_id, "name": tc_name})
            elif turn_sig:
                p_sig: list[Any] = [None] * 15
                p_sig[1] = ""
                p_sig[14] = turn_sig
                model_parts.append(p_sig)

            if not model_parts:
                model_parts.append([None, ""])
            _append_turn("model", model_parts)
            continue

        # Default: user message (strip DSH <system-reminder>, runtime context, and standalone approval notices)
        u_parts, extracted_ctx = _ais_encode_user_content_parts(
            msg.get("content"), strip_dsh_context=True
        )
        _record_context_blocks(extracted_ctx)
        if not u_parts:
            continue
        if msg_idx in mid_turn_user_indices:
            if _has_active_p11():
                _ais_fold_mid_turn_user_into_tool_turn(
                    contents, pending_calls, u_parts, _append_turn
                )
            else:
                pending_mid_turn_u_parts.extend(u_parts)
            continue
        _flush_pending_mid_turn_u()
        pending_calls.clear()
        for up in u_parts:
            if (
                isinstance(up, list)
                and len(up) > 1
                and isinstance(up[1], str)
                and up[1]
            ):
                is_comp, _, sum_inner, _ = (
                    _m_ve_gemini_common_store._dsh_parse_compaction_user_text(up[1])
                )
                if is_comp and sum_inner:
                    pending_compaction_summary = sum_inner
        _append_turn("user", u_parts)

    _flush_pending_mid_turn_u()

    for rb in reminder_blocks:
        if rb and rb not in system_texts:
            system_texts.append(rb)
    if latest_runtime_context and latest_runtime_context not in system_texts:
        system_texts.append(latest_runtime_context)
    if latest_policy_notice and latest_policy_notice not in system_texts:
        system_texts.append(latest_policy_notice)
    if latest_wd_notice and latest_wd_notice not in system_texts:
        system_texts.append(latest_wd_notice)
    if system_suffix.strip():
        system_texts.append(system_suffix.strip())

    # If contents is empty but system is non-empty, promote system to first user turn
    if not contents and system_texts:
        contents.append([[[None, "\n\n".join(system_texts)]], "user"])
        system_texts = []
    elif not contents:
        contents.append([[[None, ""]], "user"])

    # Prefill rewrite: if last turn is model without tool_calls, wrap into user turn
    if (
        contents
        and contents[-1][1] == "model"
        and not any(
            isinstance(p, list) and len(p) > 10 and p[10] is not None
            for p in contents[-1][0]
        )
    ):
        last_model_parts = contents.pop()[0]
        prefill_text = "".join(
            str(p[1])
            for p in last_model_parts
            if isinstance(p, list)
            and len(p) > 1
            and p[1] is not None
            and not (len(p) > 12 and p[12])
        )
        if prefill_text:
            system_texts.append(
                f"Continue the assistant response starting with:\n<assistant_prefix>{prefill_text}</assistant_prefix>"
            )
        if not contents:
            contents.append([[[None, prefill_text or "Continue."]], "user"])

    sys_wire: list[Any] | None = None
    if system_texts:
        sys_wire = [[[None, t] for t in system_texts], "user"]

    return contents, sys_wire


def _ais_binding_and_page_prompt(contents: list[list[Any]]) -> tuple[str, str, str]:
    """Return `(binding_prompt, sha256_digest, page_prompt)` for MakerSuite WAA proof generation."""
    binding_tokens: list[str] = []
    for turn in contents or []:
        if not isinstance(turn, list) or not turn:
            continue
        parts = turn[0] if isinstance(turn[0], list) else []
        for part in parts:
            if not isinstance(part, list):
                binding_tokens.append("")
                continue
            if len(part) > 1 and part[1] is not None:
                binding_tokens.append(str(part[1]))
            elif (
                len(part) > 2
                and isinstance(part[2], list)
                and len(part[2]) >= 2
                and part[2][1] is not None
            ):
                binding_tokens.append(str(part[2][1]))
            elif (
                len(part) > 5
                and isinstance(part[5], list)
                and len(part[5]) >= 1
                and part[5][0] is not None
            ):
                binding_tokens.append(str(part[5][0]))
            else:
                binding_tokens.append("")

    binding_prompt = " ".join(binding_tokens)
    digest = hashlib.sha256(binding_prompt.encode("utf-8")).hexdigest()

    last_texts: list[str] = []
    if contents and isinstance(contents[-1], list) and contents[-1]:
        last_parts = contents[-1][0] if isinstance(contents[-1][0], list) else []
        for part in last_parts:
            if isinstance(part, list) and len(part) > 1 and part[1]:
                norm = str(part[1]).replace("\r\n", "\n").replace("\r", "\n")
                if norm:
                    last_texts.append(norm)
    page_prompt = " ".join(last_texts)
    return binding_prompt, digest, page_prompt


def _ais_encode_playground_request(
    spec: _m_ve_gemini_common_models.GeminiModelSpec,
    body: dict[str, Any],
    messages: Sequence[Any],
    *,
    timezone: str = "UTC",
    continuation_token: str = "",
    round_max_tokens: int | None = None,
    sess_state: "_AisSessionState | None" = None,
) -> tuple[list[Any], _AisToolContract, str, str, bool]:
    """Encode an OpenAI chat request into the 11/14/17-slot MakerSuite GenerateContent array.

    Returns `(request_wire, tool_contract, digest, page_prompt, has_system)`.
    """
    model_info = _ais_get_model_info(spec.upstream_id)
    contract = _ais_prepare_tools_and_contract(
        body, timezone=timezone, model_info=model_info
    )
    contents_wire, sys_wire = _ais_build_contents_and_system(
        messages, system_suffix=contract.system_suffix, sess_state=sess_state
    )

    # Resolve generationConfig (body[3])
    config_len = 46 if model_info.supports_output_continuation else 17
    config: list[Any] = [None] * config_len

    # maxOutputTokens (config[3])
    req_max = body.get("max_completion_tokens") or body.get("max_tokens")
    if round_max_tokens is not None:
        max_out = int(round_max_tokens)
    elif req_max is not None:
        try:
            max_out = min(int(req_max), model_info.output_limit)
        except (TypeError, ValueError):
            max_out = model_info.output_limit
    else:
        max_out = (
            32768
            if model_info.supports_output_continuation
            else model_info.output_limit
        )
    if (
        model_info.supports_output_continuation
        and max_out > 32768
        and not continuation_token
    ):
        max_out = 32768
    config[3] = max_out

    # temperature / topP / topK (config[4..6])
    temp = body.get("temperature")
    config[4] = float(temp) if temp is not None else model_info.temperature
    top_p = body.get("top_p")
    config[5] = float(top_p) if top_p is not None else model_info.top_p
    top_k = body.get("top_k")
    config[6] = int(top_k) if top_k is not None else model_info.top_k

    # response_format (config[7..8])
    resp_fmt = body.get("response_format")
    if isinstance(resp_fmt, dict):
        fmt_type = str(resp_fmt.get("type") or "").strip().lower()
        if fmt_type == "json_object":
            config[7] = "application/json"
        elif fmt_type == "json_schema":
            config[7] = "application/json"
            jschema_wrapper = resp_fmt.get("json_schema")
            raw_jschema = (
                jschema_wrapper.get("schema")
                if isinstance(jschema_wrapper, dict)
                else None
            )
            if isinstance(raw_jschema, dict):
                try:
                    s1 = _ais_clean_schema_input(raw_jschema)
                    s2 = _ais_normalize_function_parameters(s1)
                    s3 = _ais_inline_schema_refs(s2)
                    s_wire = _ais_playground_schema(s3)
                    if not _ais_schema_wire_needs_build(s_wire):
                        config[8] = s_wire
                    else:
                        raise ValueError("Schema requires system instruction fallback")
                except Exception:
                    schema_txt = json.dumps(raw_jschema, ensure_ascii=False)
                    fallback_msg = (
                        f"Respond with valid JSON matching this schema:\n{schema_txt}"
                    )
                    if sys_wire is None:
                        sys_wire = [[[None, fallback_msg]], "user"]
                    else:
                        sys_wire[0].append([None, fallback_msg])

    # Fixed flag (config[13] = 1 for non-image models)
    config[13] = 1

    # Thinking config (config[16])
    level_code: int | None = None
    budget_val: int | None = spec.thinking_budget
    explicit_effort = safe_normalize_reasoning_effort(body.get("reasoning_effort"))
    explicit_level = map_reasoning_effort_to_gemini_level(explicit_effort)
    if explicit_effort is not None:
        budget_val = None
        if explicit_level and explicit_level in _AIS_THINKING_LEVEL_CODES:
            level_code = _AIS_THINKING_LEVEL_CODES[explicit_level]
        if (
            not model_info.supports_thinking_level
            and model_info.supports_thinking_budget
        ):
            if explicit_effort in DISABLED_REASONING_EFFORTS:
                budget_val = 0
            else:
                budget_val = {
                    "minimal": 1024,
                    "low": 2048,
                    "medium": 8192,
                    "high": 16384,
                    "xhigh": 24576,
                    "max": 32768,
                }.get(explicit_effort)
    elif spec.thinking_level and spec.thinking_level in _AIS_THINKING_LEVEL_CODES:
        level_code = _AIS_THINKING_LEVEL_CODES[spec.thinking_level]
    elif not spec.explicit_thinking_suffix:
        raw_budget = body.get("thinking_budget")
        if raw_budget is not None and not isinstance(raw_budget, bool):
            try:
                b_int = int(raw_budget)
                if model_info.supports_thinking_budget:
                    budget_val = b_int
                else:
                    level_code = (
                        4
                        if b_int <= 0
                        else 1
                        if b_int <= 1024
                        else 2
                        if b_int <= 8192
                        else 3
                    )
            except (TypeError, ValueError):
                pass
        if level_code is None and budget_val is None:
            level_code = model_info.default_thinking_level

    if level_code is not None and model_info.supports_thinking_level:
        level_code = _ais_closest_supported_thinking_level(
            level_code, model_info.supported_thinking_levels
        )
        config[16] = [1, budget_val, None, level_code]
    elif budget_val is not None:
        config[16] = [1, budget_val]

    if body.get("seed") is not None:
        try:
            while len(config) <= 18:
                config.append(None)
            config[18] = int(body["seed"])
        except (TypeError, ValueError):
            pass

    if model_info.supports_output_continuation:
        config[45] = 1

    while len(config) > 1 and config[-1] is None:
        config.pop()

    # Root array size: 17 if continuation_token, 14 if tool_config_wire, else 11
    root_len = (
        17
        if continuation_token
        else 14
        if contract.tool_config_wire is not None
        else 11
    )
    req_wire: list[Any] = [None] * root_len
    req_wire[0] = f"models/{model_info.model_id}"
    req_wire[1] = contents_wire
    req_wire[2] = _AIS_DEFAULT_SAFETY_SETTINGS
    req_wire[3] = config
    req_wire[4] = (
        None  # WAA proof slot (1-based field 5, populated in browser main world)
    )
    req_wire[5] = sys_wire
    if contract.explicit_tools:
        req_wire[6] = contract.tools_wire
    if not model_info.supports_output_continuation:
        req_wire[10] = 1
    if contract.tool_config_wire is not None:
        req_wire[13] = contract.tool_config_wire
    if continuation_token:
        req_wire[16] = continuation_token

    _, digest, page_prompt = _ais_binding_and_page_prompt(contents_wire)
    return req_wire, contract, digest, page_prompt, (sys_wire is not None)


def _ais_sparse_json_normalize(raw: str) -> str:
    """Normalize protobuf-JSON sparse arrays (`[,`, `,,`, `,]`) outside string literals."""
    out: list[str] = []
    in_string = False
    escaped = False
    prev_sig = ""
    for ch in raw:
        if in_string:
            out.append(ch)
            if escaped:
                escaped = False
            elif ch == "\\":
                escaped = True
            elif ch == '"':
                in_string = False
                prev_sig = '"'
            continue
        if ch == '"':
            in_string = True
            out.append(ch)
            continue
        if ch in (" ", "\t", "\r", "\n"):
            out.append(ch)
            continue
        if ch == ",":
            if prev_sig in ("[", ","):
                out.append("null")
            out.append(",")
            prev_sig = ","
            continue
        if ch == "]":
            if prev_sig == ",":
                out.append("null")
            out.append("]")
            prev_sig = "]"
            continue
        out.append(ch)
        prev_sig = ch
    return "".join(out)


class _AisStopSequenceMatcher:
    """Local streaming stop-sequence matcher."""

    def __init__(self, sequences: Sequence[str] | None):
        cleaned = [str(s) for s in (sequences or []) if isinstance(s, str) and s]
        self._sequences = tuple(cleaned)
        self._pending = ""
        self.stopped = False

    def push(self, delta: str) -> tuple[str, bool]:
        if self.stopped or not delta:
            return "", self.stopped
        if not self._sequences:
            return delta, False
        buf = self._pending + delta
        self._pending = ""
        earliest_pos = -1
        for seq in self._sequences:
            idx = buf.find(seq)
            if idx != -1 and (earliest_pos == -1 or idx < earliest_pos):
                earliest_pos = idx
        if earliest_pos != -1:
            self.stopped = True
            return buf[:earliest_pos], True

        # Hold any suffix of buf that is a strict prefix of any stop sequence
        hold_len = 0
        for seq in self._sequences:
            max_k = min(len(buf), len(seq) - 1)
            for k in range(max_k, 0, -1):
                if buf.endswith(seq[:k]):
                    if k > hold_len:
                        hold_len = k
                    break
        if hold_len > 0:
            emit_txt = buf[:-hold_len]
            self._pending = buf[-hold_len:]
            return emit_txt, False
        return buf, False

    def flush(self) -> str:
        if self.stopped or not self._pending:
            self._pending = ""
            return ""
        rem = self._pending
        self._pending = ""
        return rem


_AIS_SESSIONS_BY_KEY: dict[str, _AisSessionState] = {}

_AIS_SESSIONS_LOCK = threading.RLock()


@dataclass
class _AisSessionState:
    session_id: str
    boot_key: str
    full_key: str = ""
    updated_at: float = field(default_factory=time.monotonic)
    prompt_id: str = ""
    title: str = ""
    auth_key: str = ""
    first_user_text: str = ""
    first_model_text: str = ""
    history_turns: list[list[Any]] = field(default_factory=list)
    prompt_ids_by_auth: dict[str, str] = field(default_factory=dict)
    stale_retried_call_ids: set[str] = field(default_factory=set)
    tool_hop_user_counts: dict[str, int] = field(default_factory=dict)
    active_pending_hop_key: str = ""
    prompt_ready_event: asyncio.Event | None = None
    title_ready_event: asyncio.Event | None = None


_ve_register_port_hook("ais_find_existing_session", _ais_find_existing_session)

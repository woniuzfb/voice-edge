from __future__ import annotations
from ve.core.ports import get_port_hook

from typing import (
    Optional,
    Sequence,
)
from collections import OrderedDict
from pathlib import Path
import aiohttp
import base64
import binascii
from datetime import datetime
import hashlib
import json
import os
import re
import threading
import urllib.parse
import uuid

import ve.protocol.types as _m_ve_protocol_types
from ve.core.config import (
    BROWSER_MODEL_METADATA,
    M365_BROWSER_MODEL_TONES,
    VE_M365_LOG_ATTACHMENT,
    VE_M365_LOG_DEBUG,
    _m365_log,
)
from ve.protocol.attachments import (
    _deepseek_decode_data_uri,
)
from ve.protocol.browser_state_store import (
    VOICE_EDGE_RESTORE_LAST_CONVERSATION,
    _browser_persisted_conversation,
    _browser_state_update,
)

M365_ENTRY_URL = os.getenv("M365_ENTRY_URL", "").strip()

SHAREPOINT_HOME_URL = os.getenv("SHAREPOINT_HOME_URL", "").strip().rstrip("/")

SHAREPOINT_UPLOAD_FOLDER = os.getenv("SHAREPOINT_UPLOAD_FOLDER", "").strip().strip("/")

SHAREPOINT_DOWNLOAD_FOLDER = os.getenv("SHAREPOINT_DOWNLOAD_FOLDER", "").strip()


def _validate_sharepoint_settings() -> None:
    if SHAREPOINT_HOME_URL:
        parsed = urllib.parse.urlparse(SHAREPOINT_HOME_URL)
        host = str(parsed.hostname or "").lower()
        if (
            parsed.scheme != "https"
            or not host.endswith(".sharepoint.com")
            or not re.fullmatch(
                r"/sites/[^/?#]+", parsed.path.rstrip("/"), re.IGNORECASE
            )
            or parsed.params
            or parsed.query
            or parsed.fragment
        ):
            raise ValueError(
                "SHAREPOINT_HOME_URL must look like "
                "https://tenant.sharepoint.com/sites/site_name"
            )
    if ".." in SHAREPOINT_UPLOAD_FOLDER.split("/"):
        raise ValueError(
            "SHAREPOINT_UPLOAD_FOLDER must be a safe document-library-relative folder"
        )


M365_BRIDGE_HOST = os.getenv("M365_BRIDGE_HOST", "127.0.0.1").strip()

M365_BRIDGE_PORT = int(os.getenv("M365_BRIDGE_PORT", "5003"))

M365_FIRST_EVENT_TIMEOUT = max(5.0, float(os.getenv("M365_FIRST_EVENT_TIMEOUT", "60")))

M365_IDLE_BASE_SECONDS = max(5.0, float(os.getenv("M365_IDLE_BASE_SECONDS", "180")))

M365_IDLE_SECONDS_PER_FILE = max(
    0.0, float(os.getenv("M365_IDLE_SECONDS_PER_FILE", "15"))
)

M365_IDLE_SECONDS_PER_MIB = max(
    0.0, float(os.getenv("M365_IDLE_SECONDS_PER_MIB", "12"))
)

M365_IDLE_MAX_SECONDS = max(
    M365_IDLE_BASE_SECONDS, float(os.getenv("M365_IDLE_MAX_SECONDS", "900"))
)

# Code Interpreter may legitimately emit no Chathub frames for longer than the
# normal request idle budget. Apply this separate absolute ceiling only after an
# explicit codeExecuting signal; ordinary stalled requests keep the short idle
# timeout above.
M365_CODE_EXECUTION_MAX_SECONDS = max(
    M365_IDLE_BASE_SECONDS,
    float(os.getenv("M365_CODE_EXECUTION_MAX_SECONDS", "1800")),
)

M365_GETCHATS_TIMEOUT = max(3.0, float(os.getenv("M365_GETCHATS_TIMEOUT", "20")))


def _m365_request_idle_seconds(attachments: Optional[Sequence[dict]]) -> float:
    """Return this request's idle budget from attachment count and total bytes."""
    items = list(attachments or [])
    total_bytes = sum(max(0, int(item.get("size") or 0)) for item in items)
    return min(
        M365_IDLE_MAX_SECONDS,
        M365_IDLE_BASE_SECONDS
        + len(items) * M365_IDLE_SECONDS_PER_FILE
        + total_bytes / (1024 * 1024) * M365_IDLE_SECONDS_PER_MIB,
    )


# A browser hook may observe weak UI completion signals (for example
# isLastUpdate or ReferencesListComplete) several seconds before SignalR sends
# the authoritative type=3 Completion frame. Keep the relay alive for a bounded
# drain window so late snapshots/deltas can repair the final answer.
M365_TERMINAL_DRAIN_SECONDS = max(
    0.0, float(os.getenv("M365_TERMINAL_DRAIN_SECONDS", "6.0"))
)

# 模型产出的图片现在会以 base64 data-URI 内联进答案（随 M365_DONE.appendText，
# 方向为 extension→Python）。aiohttp 的 WSResponse 默认 max_msg_size 是 4 MiB，
# 单张大图 + 答案正文就可能超限 → 桥会丢掉整个 DONE 帧，图片和链接一起消失。
# 抬高上限；扩展端已对单图内联做了 M365_INLINE_IMAGE_MAX_B64(~3MB) 上限并对超限回退为链接。
M365_BRIDGE_MAX_MSG_SIZE = int(
    os.getenv("M365_BRIDGE_MAX_MSG_SIZE", str(32 * 1024 * 1024))
)


# Observation-only relay tracing. When enabled, the M365 pipeline accounts for
# every answer character at two points and logs a per-request summary:
#   [producer] the driver() coroutine that converts the extension's cumulative
#              M365_DELTA snapshots into incremental "delta" events (emit()).
#   [consumer] the events() SSE generator that yields those deltas to Continue.
# Comparing len(best) vs producer-emitted vs consumer-yielded isolates whether
# any text loss happens inside Python (relay/queue) or downstream (SSE transport
# / Continue rendering). It never alters the reconstruction logic; it only
# counts and hashes what already flows. Gated so production stays silent.
def _m365_trace_digest(text: str) -> str:
    """Short, non-sensitive fingerprint of accumulated answer text for tracing.

    Returns "<char_count>:<sha8>:<head>…<tail>" so two trace points can be
    compared for exact equality (via sha) and eyeballed (via head/tail) without
    dumping the whole answer into logs.
    """
    raw = text or ""
    sha8 = hashlib.sha256(raw.encode("utf-8")).hexdigest()[:8]
    head = raw[:24].replace("\n", "\\n")
    tail = raw[-24:].replace("\n", "\\n")
    return f"{len(raw)}chars:{sha8}:{head!r}…{tail!r}"


def _m365_trace_inbound_key(mtype: str, msg: dict) -> str:
    """Bucket key for [relay-producer] inbound_types accounting.

    A Progress frame carries the model's REAL chain-of-thought only when the
    extension forwards addToChainOfThought:true (content-m365.js sets this at
    the top level of the M365_PROGRESS message); frames without the flag are
    mere status placeholders ("正在思考...", EarlyProgress). Splitting the count
    into "M365_PROGRESS(CoT)" vs "M365_PROGRESS" makes the trace state, per
    request, whether the M365 backend actually emitted a reasoning stream this
    turn — independently of whether the M365_REASONING extraction path exists or
    works. This resolves the ambiguity where "no reasoning shown" could mean
    either "backend sent none" or "extraction dropped it". Pure classification;
    no side effects.
    """
    base = mtype or "<empty>"
    if base == "M365_PROGRESS" and msg.get("addToChainOfThought") is True:
        return "M365_PROGRESS(CoT)"
    return base


def _m365_attachment_debug(event: str, **fields) -> None:
    if not VE_M365_LOG_ATTACHMENT:
        return
    safe = {}
    for key, value in fields.items():
        if key in {"data", "content", "raw", "token", "authorization"}:
            continue
        safe[key] = value
    _m365_log.info(
        "attachment-debug %s %s",
        event,
        json.dumps(safe, ensure_ascii=False, default=str),
    )


def _validate_m365_entry_url(value: str) -> str:
    value = str(value or "").strip()
    if not value:
        return ""
    parsed = urllib.parse.urlparse(value)
    if parsed.scheme != "https" or parsed.hostname != "outlook.cloud.microsoft":
        raise ValueError("M365_ENTRY_URL must use https://outlook.cloud.microsoft")
    if not re.fullmatch(
        r"/host/[0-9a-f-]{36}/entity1-[0-9a-f-]{36}/?",
        parsed.path,
        re.IGNORECASE,
    ):
        raise ValueError("M365_ENTRY_URL must match /host/{uuid}/entity1-{uuid}")
    if parsed.params or parsed.query or parsed.fragment:
        raise ValueError("M365_ENTRY_URL must not contain params, query, or fragment")
    return urllib.parse.urlunparse(
        (parsed.scheme, parsed.netloc, parsed.path.rstrip("/"), "", "", "")
    )


# ---- conversation-id persistence (mirrors _qwen_http_* / _doubao_http_*) --------
_M365_HTTP_CONVERSATION_LOCK = threading.RLock()

_M365_HTTP_LAST_BY_TONE = {tone: "" for tone in M365_BROWSER_MODEL_TONES.values()}


def _m365_http_get_conversation_id(tone: str) -> str:
    with _M365_HTTP_CONVERSATION_LOCK:
        current = _M365_HTTP_LAST_BY_TONE.get(tone, "")
    if current or not VOICE_EDGE_RESTORE_LAST_CONVERSATION:
        return current
    ids = _browser_persisted_conversation("m365").get("last_conversation_ids", {})
    return str(ids.get(tone) or "") if isinstance(ids, dict) else ""


def _m365_http_set_conversation_id(cid: str, tone: str) -> None:
    cid = str(cid or "").strip()
    tone = str(tone or "").strip()
    if not cid or tone not in M365_BROWSER_MODEL_TONES.values():
        return
    with _M365_HTTP_CONVERSATION_LOCK:
        _M365_HTTP_LAST_BY_TONE[tone] = cid
    conv = _browser_persisted_conversation("m365")
    ids = dict(conv.get("last_conversation_ids", {}))
    ids[tone] = cid

    # `tones` is a reverse index of the current per-tone conversations, not
    # conversation history. Rebuild it from last_conversation_ids so replacing
    # one tone cannot leave stale IDs mapped to the same tone. This also repairs
    # state written by older builds on the next snapshot/response.
    tones = {
        str(conversation_id): str(mapped_tone)
        for mapped_tone, conversation_id in ids.items()
        if str(mapped_tone) in M365_BROWSER_MODEL_TONES.values()
        and str(conversation_id).strip()
    }
    _browser_state_update(
        "m365", "conversation", {"last_conversation_ids": ids, "tones": tones}
    )


def _m365_ingest_chats_snapshot(chats: list) -> dict:
    newest = {}
    for x in chats or []:
        if not isinstance(x, dict):
            continue
        tone = str(x.get("tone") or "")
        cid = str(x.get("conversationId") or "")
        if tone not in M365_BROWSER_MODEL_TONES.values() or not cid:
            continue
        if str(x.get("turnState") or "Completed") != "Completed":
            continue
        raw_time = x.get("updateTimeUtc")
        try:
            t = float(raw_time or 0)
        except (TypeError, ValueError):
            try:
                t = datetime.fromisoformat(
                    str(raw_time).replace("Z", "+00:00")
                ).timestamp()
            except (TypeError, ValueError):
                t = 0.0
        if tone not in newest or t >= newest[tone][1]:
            newest[tone] = (cid, t)
    for tone, (cid, _) in newest.items():
        _m365_http_set_conversation_id(cid, tone)
    return {k: v[0] for k, v in newest.items()}


# ---- per-client-chat conversation identity (Continue/OpenAI clients) ---------
# OpenAI-compatible clients (Continue, Cline) never send a conversation_id and
# replay the FULL message history every request. Keying the remembered M365
# ConversationId by model tone alone (the legacy _M365_HTTP_LAST_BY_TONE slot)
# collapsed every chat for one model onto ONE server conversation: a brand-new
# client chat silently continued the previous thread.
# We instead key by a hash of the FROZEN head of the transcript, which is
# byte-identical across every turn of one client chat and differs between chats.
#
# Two keys per chat:
#   boot_key = H(tone | first_user_turn)                    — stable ALL turns
#   full_key = H(tone | first_user_turn | first_assistant)  — from turn 2 on
# boot_key bridges the first→second turn (before any assistant reply exists);
# full_key is the strong, collision-resistant identity used thereafter. The
# first assistant reply is model output the client never rewrites, so two
# independent chats sharing a first user line still get distinct full_keys.
#
# Memory is bounded by an LRU cap; a dropped mapping degrades to a fresh M365
# conversation on that chat's next turn (never an error, never cross-talk).
M365_CONV_MAP_MAX = max(16, int(os.getenv("M365_CONV_MAP_MAX", "1024")))

_M365_CONV_BY_KEY: "OrderedDict[str, str]" = OrderedDict()


# Marker used inside the conversation-identity text to stand in for a stripped
# inline <file_content> block. It carries ONLY the attachment path (never the
# body) and uses control characters that cannot appear in normal prose so a
# placeholder can never collide with user-authored text. \x1e separates the
# tag from the path.
def _m365_inline_file_identity_placeholder(path: str) -> str:
    return "\x00m365-file\x1e" + str(path or "") + "\x00"


# A client may replay an earlier attachment either as the full <file_content>
# block OR as its own short placeholder like "[file: /abs/path/a.js]". Both are
# canonicalized to the SAME identity placeholder so turn 1 (full block) and a
# later replay (bracket form) hash to one conversation. Path must not contain
# ']' or a newline; the body is never present in this form so nothing to strip.
_M365_IDENTITY_FILE_PLACEHOLDER_RE = re.compile(
    r"\[\s*file\s*:\s*(?P<path>[^\]\r\n]+?)\s*\]",
    re.IGNORECASE,
)


def _m365_strip_inline_files_for_identity(text: str) -> str:
    """Replace every inline attachment reference with a stable, path-only
    placeholder, whether it arrives as a full <file_content> block or as a
    client-rendered "[file: /path]" replay placeholder.

    The file BODY is intentionally discarded from the identity so a later turn
    that resends the same attachment with different bytes (the file changed) or
    different surrounding whitespace still hashes to the same conversation.
    Keeping a per-path placeholder (rather than deleting the block outright)
    preserves the fact that a file WAS attached and WHICH one, so two otherwise
    identical prompts that attach different files stay distinct chats. Both the
    full-block path and the bracket path are normalized identically
    (strip + rstrip("\\")) so equivalent paths collapse to one identity.
    """
    value = str(text or "")
    # Mirror the opening-tag escape normalization used when the attachment is
    # actually consumed (_client_collect_inline_files), so identity spans
    # line up 1:1 with the blocks that were uploaded.
    scan_text = re.sub(
        r'(?m)^([ \t]*<file_content\b[^>\r\n]*?\bpath\s*=\s*)\\(["\'])',
        r"\1\2",
        value,
        flags=re.IGNORECASE,
    )
    spans = _client_inline_file_spans(scan_text)
    if spans:
        pieces = []
        cursor = 0
        for span in spans:
            pieces.append(scan_text[cursor : span["start"]])
            pieces.append(_m365_inline_file_identity_placeholder(span["path"]))
            cursor = span["end"]
        pieces.append(scan_text[cursor:])
        scan_text = "".join(pieces)

    # Fold client-rendered "[file: /path]" replay placeholders into the same
    # canonical form. Runs after the block pass; the control-character
    # placeholders emitted above contain no brackets, so they are untouched.
    def _fold_bracket(match: "re.Match") -> str:
        raw_path = str(match.group("path") or "").strip().rstrip("\\")
        return _m365_inline_file_identity_placeholder(raw_path)

    return _M365_IDENTITY_FILE_PLACEHOLDER_RE.sub(_fold_bracket, scan_text)


# Mirror of the client's stripInlineImageBase64 history normalization
# (continue messageContent.ts): from the second turn onward the client replays
# history with every inline-image data-URI "![alt](data:...)" collapsed to a
# bare "![alt]" marker — for BOTH user and assistant messages. The identity
# must be computed on the same normalized text, or the turn that GENERATED the
# image (full base64 in history) and every later turn (stripped marker) hash
# to different keys and the M365 conversation silently forks. Only "data:"
# URLs are stripped; ordinary link images stay identity-bearing.
_M365_INLINE_DATA_IMAGE_RE = re.compile(
    r"(?P<head>!\[[^\]\n]*\])\([ \t]*data:",
    re.IGNORECASE,
)


def _m365_strip_inline_data_images(text: str) -> str:
    """Collapse every "![alt](data:...)" to "![alt]", mirroring the client.

    The data-URI payload may itself contain "(" / ")" (e.g. non-base64
    "data:...;utf8," payloads), so the closing paren is found by bracket-depth
    tracking from the opening "(" exactly like the client — a regex that stops
    at the first ")" would truncate early and leave a drifting payload tail in
    the identity. An unterminated image is left untouched.
    """
    value = str(text or "")
    pieces: list[str] = []
    cursor = 0
    for match in _M365_INLINE_DATA_IMAGE_RE.finditer(value):
        if match.start() < cursor:
            continue  # inside an already-consumed image payload
        depth = 0
        end = -1
        for index in range(match.end("head"), len(value)):
            char = value[index]
            if char == "(":
                depth += 1
            elif char == ")":
                depth -= 1
                if depth == 0:
                    end = index + 1
                    break
        if end < 0:
            continue  # unterminated: leave the text as-is
        pieces.append(value[cursor : match.start()])
        pieces.append(match.group("head"))
        cursor = end
    if not pieces:
        return value
    pieces.append(value[cursor:])
    return "".join(pieces)


def _m365_identity_normalize(text: str) -> str:
    """Whitespace-tolerant identity text for conversation keying.

    Collapses inline <file_content> blocks (and client "[file: /path]" replay
    placeholders) to path-only placeholders, collapses inline-image data-URIs
    to bare "![alt]" markers (mirroring the client's history normalization),
    then folds whitespace so blank lines and trailing/duplicated spaces cannot
    change the key across turns (a client may re-emit the frozen head with
    cosmetically different whitespace).

    A dedicated step folds whitespace *immediately adjacent* to the \\x00
    placeholder sentinels. Without it, the number of blank lines a client puts
    BETWEEN two consecutive <file_content> blocks would leak into the identity
    (adjacent placeholders "{A}\\n{B}" vs "{A}{B}"), because the per-line fold
    below never touches the boundary between two control-character tokens. A
    path can never contain \\x00, so every \\x00 is a true placeholder boundary
    and stripping whitespace around it is always safe.
    """
    stripped = _m365_strip_inline_data_images(
        _m365_strip_inline_files_for_identity(text)
    )
    # Canonicalize whitespace hugging placeholder sentinels so inter-file and
    # prose-to-file spacing (spaces, tabs, or any number of newlines) cannot
    # alter the identity. Placeholder count, order, and paths are preserved.
    stripped = re.sub(r"[ \t\r\n\f\v]*\x00[ \t\r\n\f\v]*", "\x00", stripped)
    lines = []
    for raw_line in stripped.replace("\r\n", "\n").replace("\r", "\n").split("\n"):
        collapsed = re.sub(r"[ \t]+", " ", raw_line).strip()
        if collapsed:
            lines.append(collapsed)
    return "\n".join(lines)


def _m365_first_user_and_assistant(messages: list) -> tuple[str, str]:
    """Whitespace-tolerant first user turn and first assistant reply, used only
    to derive a per-client-chat conversation identity.

    A client replays history verbatim, so a hash of the frozen head is a stable
    per-chat identity - EXCEPT that an uploaded file's <file_content> body may
    be resent with different bytes (the file changed) or different whitespace on
    a later turn. Both turns therefore strip inline file blocks down to a
    path-only placeholder and fold whitespace via _m365_identity_normalize, so
    the identity depends on the user-authored text and WHICH files were
    attached, never on the (possibly re-read/reformatted) file body. Inline
    data-URI images are likewise collapsed to bare "![alt]" markers, mirroring
    the client's stripInlineImageBase64 history normalization.
    """
    first_user = ""
    first_assistant = ""
    for message in messages or []:
        if not isinstance(message, dict):
            continue
        role = str(message.get("role") or "").strip().lower()
        if role == "user" and not first_user:
            first_user = _m365_identity_normalize(_client_user_text(message))
        elif role == "assistant" and not first_assistant:
            first_assistant = _m365_identity_normalize(_client_user_text(message))
        if first_user and first_assistant:
            break
    return first_user, first_assistant


def _m365_conversation_key(tone: str, messages: list) -> tuple[str, str]:
    """Return (full_key, boot_key). full_key is "" until an assistant reply
    exists (i.e. before the second turn). \\x1e separates fields so distinct
    (user, assistant) splits cannot collide by concatenation."""
    first_user, first_assistant = _m365_first_user_and_assistant(messages)
    boot = hashlib.sha256(f"{tone}\x1e{first_user}".encode("utf-8")).hexdigest()[:16]
    full = (
        hashlib.sha256(
            f"{tone}\x1e{first_user}\x1e{first_assistant}".encode("utf-8")
        ).hexdigest()[:16]
        if first_assistant
        else ""
    )
    return full, boot


def _m365_has_prior_assistant_turn(messages: list) -> bool:
    """True when the client is CONTINUING an existing chat (has ≥1 assistant
    turn). A first turn carries only system/user messages, so a missing mapping
    then means "start fresh" rather than "reuse an unrelated conversation"."""
    for message in messages or []:
        if (
            isinstance(message, dict)
            and str(message.get("role") or "").strip().lower() == "assistant"
        ):
            return True
    return False


def _m365_lru_get(key: str) -> str:
    if not key:
        return ""
    with _M365_HTTP_CONVERSATION_LOCK:
        cid = _M365_CONV_BY_KEY.get(key, "")
        if cid:
            _M365_CONV_BY_KEY.move_to_end(key)
    return cid


def _m365_lru_put(key: str, cid: str) -> None:
    cid = str(cid or "").strip()
    if not key or not cid:
        return
    with _M365_HTTP_CONVERSATION_LOCK:
        _M365_CONV_BY_KEY[key] = cid
        _M365_CONV_BY_KEY.move_to_end(key)
        while len(_M365_CONV_BY_KEY) > M365_CONV_MAP_MAX:
            _M365_CONV_BY_KEY.popitem(last=False)


def _m365_persisted_keyed() -> dict:
    ids = _browser_persisted_conversation("m365").get("keyed_conversation_ids", {})
    return ids if isinstance(ids, dict) else {}


def _m365_persist_keyed(key: str, cid: str) -> None:
    # Persistence is opt-in via the existing restore switch; in-memory keying
    # works regardless. Stored map is bounded the same way as memory so it
    # cannot grow unbounded across restarts.
    if not (VOICE_EDGE_RESTORE_LAST_CONVERSATION and key and cid):
        return
    ids = dict(_m365_persisted_keyed())
    if ids.get(key) == cid:
        return
    ids[key] = cid
    if len(ids) > M365_CONV_MAP_MAX:
        for stale in list(ids.keys())[: len(ids) - M365_CONV_MAP_MAX]:
            ids.pop(stale, None)
    _browser_state_update("m365", "conversation", {"keyed_conversation_ids": ids})


def _m365_resolve_conversation(full_key: str, boot_key: str) -> str:
    """ConversationId for a CONTINUING client chat, or "" to start fresh.

    Order: in-memory full → in-memory boot → (if restore enabled) persisted
    full → persisted boot. Persisted hits are warmed back into memory. Only
    called when the request already contains an assistant turn, so restoring a
    persisted id here means resuming a chat whose earlier turn completed."""
    for key in (full_key, boot_key):
        cid = _m365_lru_get(key)
        if cid:
            return cid
    if VOICE_EDGE_RESTORE_LAST_CONVERSATION:
        persisted = _m365_persisted_keyed()
        for key in (full_key, boot_key):
            cid = str(persisted.get(key) or "") if key else ""
            if cid:
                _m365_lru_put(key, cid)  # warm memory
                return cid
    return ""


def _m365_remember_conversation(
    cid: str, full_key: str, boot_key: str, tone: str, has_history: bool
) -> None:
    cid = str(cid or "").strip()
    if not cid:
        return
    # Collision guard (debug-only): if the weak boot alias already points at a
    # DIFFERENT ConversationId, two client chats share an identical first user
    # turn. full_key separates them from turn 2 on; the residual window is the
    # first↔second-turn boundary. Surface it rather than crossing talk silently.
    if VE_M365_LOG_DEBUG and boot_key:
        prior = _m365_lru_get(boot_key)
        if prior and prior != cid:
            _m365_log.debug(
                "[conv-collision] boot_key=%s already=%s… incoming=%s… tone=%s "
                "has_history=%s — two chats share the same first user turn",
                boot_key,
                prior[:16],
                cid[:16],
                tone,
                has_history,
            )
    # Always bind the boot alias (bridges turn 1→2, incl. across a restart).
    # Bind the strong full key only when the client is replaying an assistant
    # turn, so persist(full) and restore(full) both hash the CLIENT's copy of
    # the first assistant reply and therefore agree byte-for-byte.
    _m365_lru_put(boot_key, cid)
    _m365_persist_keyed(boot_key, cid)
    if has_history and full_key:
        _m365_lru_put(full_key, cid)
        _m365_persist_keyed(full_key, cid)
    # Keep the legacy per-tone slot fresh for the restore/telemetry UI only; it
    # is no longer consulted when choosing a conversation.
    _m365_http_set_conversation_id(cid, tone)


# ==================== DeepSeek Harness bridge (M365 models) ====================
# When a model opts in via BROWSER_MODEL_METADATA["deepseek_harness"] and the
# plugin endpoint is configured, each request is bound to a Harness session
# through the conversation identity (_m365_conversation_key) and model steps
# are mirrored into the session log. Tool schemas are merged into the relayed
# tool set (and Harness tool calls are executed by the plugin instead of being
# returned to Continue) ONLY when the per-model "deepseek_harness_tools"
# switch is True — it defaults to False, so the default bridge is a passive
# session logger. The bridge boundary is strict: the plugin never returns
# model context, and this file never asks for any — the model request, the
# tool loop, and the Continue-visible output stay owned here.
VOICE_EDGE_HARNESS_URL = os.getenv("VOICE_EDGE_HARNESS_URL", "").strip().rstrip("/")

VOICE_EDGE_HARNESS_TOKEN = os.getenv("VOICE_EDGE_HARNESS_TOKEN", "").strip()

VOICE_EDGE_HARNESS_TIMEOUT = max(
    3.0, float(os.getenv("VOICE_EDGE_HARNESS_TIMEOUT", "30"))
)

VOICE_EDGE_HARNESS_MAX_STEPS = max(
    1, int(os.getenv("VOICE_EDGE_HARNESS_MAX_STEPS", "8"))
)

# Tool executions outlive the sync budget (the plugin's own default tool
# timeout is 120s), so the execute call gets its own floor.
VOICE_EDGE_HARNESS_TOOL_TIMEOUT = max(
    VOICE_EDGE_HARNESS_TIMEOUT,
    float(os.getenv("VOICE_EDGE_HARNESS_TOOL_TIMEOUT", "150")),
)


def _harness_tools_enabled(model_name: str) -> bool:
    """deepseek_harness_tools metadata switch (default False). When off, the
    bridge still binds the session and mirrors turns, but NO Harness tool
    schemas are injected into the relayed prompt: the model is never told
    about the tools, and the ownership name set stays empty so no parsed
    tool call can ever be classified as harness-owned (hence never executed
    by the plugin)."""
    return bool(
        (BROWSER_MODEL_METADATA.get(model_name) or {}).get("deepseek_harness_tools")
    )


async def _harness_post(path: str, payload: dict, timeout_seconds: float = 0.0) -> dict:
    """One JSON round-trip to the Harness voice-edge plugin. Raises on
    transport or HTTP error; each caller picks its own failure stance."""
    if not VOICE_EDGE_HARNESS_URL:
        raise RuntimeError("harness bridge is not configured")
    effective = timeout_seconds if timeout_seconds > 0 else VOICE_EDGE_HARNESS_TIMEOUT
    async with aiohttp.ClientSession(
        timeout=aiohttp.ClientTimeout(total=effective),
        headers={
            "authorization": f"Bearer {VOICE_EDGE_HARNESS_TOKEN}",
            "content-type": "application/json",
        },
    ) as session:
        async with session.post(
            f"{VOICE_EDGE_HARNESS_URL}{path}", json=payload
        ) as response:
            data = await response.json(content_type=None)
            if response.status >= 400:
                message = (
                    data.get("error", {}).get("message")
                    if isinstance(data, dict)
                    else None
                )
                raise RuntimeError(
                    f"harness {path} -> HTTP {response.status}: {message or data}"
                )
            if not isinstance(data, dict):
                raise RuntimeError(f"harness {path} -> non-object response")
            return data


async def _harness_user_message(bridge: dict, model_name: str, prompt: str) -> None:
    """Record the user's fresh turn text as the turn's user message, verbatim
    — no truncation. The text is the relay-extracted prompt body (the FIRST
    extractor's output, not a second parser), minus transport framing, so
    the mirror shows the conversation the model saw. Fail-open like every
    mirror tap."""
    bridge["sequence"] += 1
    payload: dict = {
        "conversation_key": bridge["key"],
        "type": "voice-edge/sync",
        "request_id": uuid.uuid4().hex,
        "model": model_name,
        "messages": [
            {
                "role": "user",
                "text": prompt,
            }
        ],
    }
    if bridge.get("boot_key"):
        payload["boot_key"] = bridge["boot_key"]
    if bridge.get("full_key"):
        payload["full_key"] = bridge["full_key"]
    try:
        await _harness_post("/event", payload)
    except Exception as exc:
        _m365_log.warning("[harness] user message mirror failed: %s", exc)


def _harness_tools_to_openai(tools: list, client_names: set) -> tuple[list, set]:
    """Convert Harness tool schemas into OpenAI function tools for relay
    injection. A name colliding with a client-provided tool stays CLIENT-owned
    (client wins), so the bridge can never hijack an MCP/IDE tool."""
    converted: list = []
    names: set = set()
    for tool in tools or []:
        if not isinstance(tool, dict):
            continue
        name = str(tool.get("name") or "").strip()
        if not name or name in client_names:
            continue
        parameters = tool.get("parameters")
        converted.append(
            {
                "type": "function",
                "function": {
                    "name": name,
                    "description": str(tool.get("description") or ""),
                    "parameters": (
                        parameters
                        if isinstance(parameters, dict)
                        else {"type": "object", "properties": {}}
                    ),
                },
            }
        )
        names.add(name)
    return converted, names


def _harness_client_tool_names(body: dict) -> set:
    names: set = set()
    for tool in (body or {}).get("tools") or []:
        if not isinstance(tool, dict):
            continue
        fn = tool.get("function")
        if isinstance(fn, dict):
            name = str(fn.get("name") or "").strip()
            if name:
                names.add(name)
    return names


async def _harness_begin(
    model_name: str, body: dict, messages: list, tone: str
) -> Optional[dict]:
    """Bind this client conversation to a Harness session and fetch the
    agent-scoped Harness tool schemas. Bind records nothing — every mirror
    append is a separate explicit tap by the caller. Fail-open: any error
    logs and returns None, and the request then runs exactly as it did
    before the bridge."""
    full_key, boot_key = _m365_conversation_key(tone, messages)
    conversation_key = full_key or boot_key
    if not conversation_key:
        return None
    try:
        response = await _harness_post(
            "/session/bind",
            {
                "conversation_key": conversation_key,
                "boot_key": boot_key,
                "full_key": full_key,
                "model": model_name,
            },
        )
    except Exception as exc:
        _m365_log.warning(
            "[harness] session bind failed; continuing without bridge: %s", exc
        )
        return None
    raw_tools = response.get("tools")
    if _harness_tools_enabled(model_name):
        openai_tools, names = _harness_tools_to_openai(
            raw_tools if isinstance(raw_tools, list) else [],
            _harness_client_tool_names(body),
        )
    else:
        # deepseek_harness_tools switch (default False): bind and mirror
        # only. Empty injection set AND empty ownership names — no schema
        # reaches the prompt and no parsed call is harness-executed.
        openai_tools, names = [], set()
    try:
        sequence = int(response.get("sequence") or 0)
    except (TypeError, ValueError):
        # A malformed optional sequence must not violate the bridge's
        # fail-open contract or take down the M365 request path.
        sequence = 0
    return {
        "key": str(response.get("conversation_key") or conversation_key),
        "session_id": str(response.get("harness_session_id") or ""),
        "sequence": sequence,
        "openai_tools": openai_tools,
        "names": names,
        "boot_key": boot_key or "",
        "full_key": full_key or "",
    }


async def _harness_mirror_event(
    bridge: dict,
    *,
    kind: str,
    text: str = "",
    reasoning: str = "",
    tool_calls: Optional[list] = None,
    finish_reason: str = "",
) -> None:
    """Mirror one model step into the Harness session log. Mirror failures are
    logged and dropped — the client-visible stream is never hostage to the
    bridge."""
    bridge["sequence"] += 1
    payload: dict = {
        "conversation_key": bridge["key"],
        "type": "voice-edge/model-event",
        "sequence": bridge["sequence"],
        "kind": kind,
    }
    if text:
        payload["text"] = text
    if reasoning:
        payload["reasoning"] = reasoning
    if tool_calls:
        payload["tool_calls"] = [
            {
                "id": str(call.get("id") or ""),
                "name": str((call.get("function") or {}).get("name") or ""),
                "arguments": str((call.get("function") or {}).get("arguments") or ""),
            }
            for call in tool_calls
        ]
    if finish_reason:
        payload["finish_reason"] = finish_reason
    try:
        await _harness_post("/event", payload)
    except Exception as exc:
        _m365_log.warning("[harness] model event mirror failed: %s", exc)


def _harness_split_calls(calls: list, harness_names: set) -> tuple[list, list]:
    """Split parsed tool calls into (harness-owned, client-owned)."""
    harness_calls = [
        c
        for c in calls
        if str((c.get("function") or {}).get("name") or "") in harness_names
    ]
    client_calls = [
        c
        for c in calls
        if str((c.get("function") or {}).get("name") or "") not in harness_names
    ]
    return harness_calls, client_calls


async def _harness_execute_tool(
    bridge: dict, call: dict
) -> "_m_ve_protocol_types.ToolResult":
    """Execute one Harness tool call through the plugin and shape the outcome
    as the ToolResult the relay's tool-results block expects. Transport and
    tool errors both become error result TEXT so the model can react."""
    fn = call.get("function") or {}
    name = str(fn.get("name") or "")
    call_id = str(call.get("id") or "")
    raw_arguments = fn.get("arguments")
    arguments: object = {}
    if isinstance(raw_arguments, str) and raw_arguments.strip():
        try:
            arguments = json.loads(raw_arguments)
        except ValueError:
            arguments = {"_raw": raw_arguments}
    elif isinstance(raw_arguments, (dict, list)):
        arguments = raw_arguments
    try:
        response = await _harness_post(
            "/tool/execute",
            {
                "conversation_key": bridge["key"],
                "call_id": call_id,
                "name": name,
                "arguments": arguments,
            },
            timeout_seconds=VOICE_EDGE_HARNESS_TOOL_TIMEOUT,
        )
        result = response.get("tool_result") or {}
        text = str(result.get("text") or "")
        if result.get("isError"):
            text = f"[harness tool error] {text}"
    except Exception as exc:
        text = f"[harness tool transport error] {exc}"
    return _m_ve_protocol_types.ToolResult(name=name, call_id=call_id, content=text)


def _harness_client_refusal(call: dict) -> "_m_ve_protocol_types.ToolResult":
    """Synthetic error result for a CLIENT-owned tool call that arrived in the
    same batch as Harness calls: the client executes its own tools on the next
    OpenAI turn, so co-hosted calls are asked to retry separately."""
    fn = call.get("function") or {}
    return _m_ve_protocol_types.ToolResult(
        name=str(fn.get("name") or ""),
        call_id=str(call.get("id") or ""),
        content=(
            "[voice-edge] this tool is executed by the client, but it was "
            "called in the same step as Harness-hosted tools, which are "
            "handled internally. Call it again in a separate step."
        ),
    )


async def _harness_finish(bridge: Optional[dict], status: str = "completed") -> None:
    """Close the turn in the Harness session (finish marker + durability
    checkpoint). Fire-and-log like the mirror."""
    if not bridge:
        return
    bridge["sequence"] += 1
    try:
        await _harness_post(
            "/event",
            {
                "conversation_key": bridge["key"],
                "type": "voice-edge/finish",
                "sequence": bridge["sequence"],
                "status": status,
            },
        )
    except Exception as exc:
        _m365_log.warning("[harness] turn finish failed: %s", exc)


M365_UPLOAD_MAX_BYTES = max(
    1024 * 1024,
    int(os.getenv("M365_UPLOAD_MAX_BYTES", str(50 * 1024 * 1024))),
)

# A client tool result (the output of an MCP / IDE tool call — e.g. a large
# read_file) is normally inlined verbatim into this turn's prompt via
# compose_turn_text -> build_tool_results_block. Those bytes then count against
# M365 Copilot's context window; two big results (a few thousand tokens each)
# crowd out the user's actual request and Copilot "forgets" what was asked.
# Above this many UTF-8 bytes a single tool result is OFFLOADED: its body is
# uploaded to SharePoint as a text attachment (the same FileUrl document-link
# egress inline files already use) and only a short pointer stays inline, so the
# model pulls the full result from the attachment on demand instead of paying
# for it in-context every turn. 0 disables offloading (always inline). Only the
# m365 family has a SharePoint upload egress, so only _direct_m365_chat_response
# applies this; qwen/doubao/deepseek keep inlining.
M365_TOOL_RESULT_INLINE_MAX_BYTES = max(
    0,
    int(os.getenv("M365_TOOL_RESULT_INLINE_MAX_BYTES", str(6 * 1024))),
)


# A Cline/Continue client may emit an empty <file_content> wrapper while still
# including the absolute path selected by the user. In that case, read the
# selected local file directly. The normal size and regular-file checks remain.
def _client_read_local_attachment_fallback(raw_path: str) -> tuple[bytes, Path]:
    candidate = Path(str(raw_path or "")).expanduser()
    if not candidate.is_absolute():
        raise ValueError("empty inline attachment path is not absolute")
    try:
        resolved = candidate.resolve(strict=True)
    except (FileNotFoundError, OSError) as exc:
        raise ValueError("empty inline attachment file was not found") from exc
    if not resolved.is_file():
        raise ValueError("empty inline attachment path is not a regular file")
    try:
        size = resolved.stat().st_size
    except OSError as exc:
        raise ValueError("empty inline attachment file cannot be inspected") from exc
    if size > M365_UPLOAD_MAX_BYTES:
        raise ValueError("inline attachment exceeds upload limit")
    try:
        data = resolved.read_bytes()
    except OSError as exc:
        raise ValueError("empty inline attachment file cannot be read") from exc
    if len(data) != size:
        raise ValueError("local attachment changed while being read")
    return data, resolved


def _client_safe_filename(value: str, fallback: str) -> str:
    name = Path(str(value or "")).name.strip()
    name = re.sub(r"[^A-Za-z0-9._ -]+", "_", name)
    return name[:180] or fallback


def _client_latest_user_message(messages: list) -> dict:
    for message in reversed(messages or []):
        if (
            isinstance(message, dict)
            and str(message.get("role") or "").strip().lower() == "user"
        ):
            return message
    return {}


# The opening AND closing protocol markers must EACH occupy their own line
# (the documented contract of _client_inline_file_spans). Previously only the
# closing marker was line-anchored, so a bare "<file_content path=...>" mention
# appearing MID-LINE in ordinary prose (a user quoting/discussing the marker, or
# a pasted report containing the text "file_content") started a span that
# swallowed everything up to the next standalone "</file_content>" line.
# Anchoring the opening tag to a standalone line makes a real IDE-injected
# attachment match while an inline prose mention never starts a span. Limiting
# attrs to [^>\r\n]* stops the opening tag from spanning lines. As a bonus the
# content group now begins AFTER the opening line's newline, so the extracted
# payload is byte-exact (no stray leading "\n").
_CLIENT_FILE_CONTENT_RE = re.compile(
    r"^[ \t]*<file_content\b(?P<attrs>[^>\r\n]*)>[ \t]*\r?\n"
    r"(?P<content>.*?)"
    r"^[ \t]*</file_content\s*>[ \t]*(?:\r?\n|\Z)",
    re.IGNORECASE | re.MULTILINE | re.DOTALL,
)

_CLIENT_FILE_PATH_RE = re.compile(
    r"\bpath\s*=\s*(?:"
    r'"(?P<double>[^"]+)"|'
    r"'(?P<single>[^']+)'|"
    r"(?P<bare>[^\s>]+)"
    r")",
    re.IGNORECASE | re.DOTALL,
)

_CLINE_TASK_RE = re.compile(
    r"<task\s*>(?P<task>.*?)</task>",
    re.IGNORECASE | re.DOTALL,
)

_CLINE_ENVIRONMENT_RE = re.compile(
    r"<environment_details\s*>.*?</environment_details>",
    re.IGNORECASE | re.DOTALL,
)

_CLINE_TASK_PROGRESS_RE = re.compile(
    r"(?:^|\n)\s*#\s*task_progress\s+List.*?(?=\n\s*<environment_details\s*>|\Z)",
    re.IGNORECASE | re.DOTALL,
)


def _client_user_text_parts(message: dict) -> list[str]:
    content = message.get("content")
    if isinstance(content, list):
        return [
            str(part.get("text") or "")
            for part in content
            if isinstance(part, dict)
            and str(part.get("type") or "").strip().lower() in {"text", "input_text"}
        ]
    return [str(content or "")]


def _client_user_text(message: dict) -> str:
    """Reassemble one logical user text stream before parsing wrappers.

    OpenAI/Continue clients may split a single Cline wrapper, its payload, and
    its closing marker across multiple text/input_text parts. Joining with an
    empty separator preserves the original byte-for-byte character stream;
    parsing each part independently can create empty or missing attachments.
    """
    return "".join(_client_user_text_parts(message))


def _client_inline_file_spans(text: str) -> list[dict]:
    """Return every complete, line-delimited Cline inline-file span.

    Opening and closing protocol markers must each occupy their own line.
    Consecutive attachment blocks are matched independently by finditer().
    Marker-like text embedded within a source line remains attachment payload.
    """
    value = str(text or "")
    spans: list[dict] = []

    for match in _CLIENT_FILE_CONTENT_RE.finditer(value):
        attrs = match.group("attrs") or ""
        path_match = _CLIENT_FILE_PATH_RE.search(attrs)
        if path_match is None:
            _m365_attachment_debug(
                "cline-file-skip",
                reason="standalone file block has no valid path attribute",
                attrs_preview=attrs[:160],
            )
            continue

        raw_path = (
            next(item for item in path_match.group("double", "single", "bare") if item)
            .strip()
            .rstrip("\\")
        )
        spans.append(
            {
                "start": match.start(),
                "end": match.end(),
                "content_start": match.start("content"),
                "content_end": match.end("content"),
                "path": raw_path,
            }
        )

    return spans


def _client_collect_inline_files(message: dict) -> list[dict]:
    attachments: list[dict] = []
    text_parts = _client_user_text_parts(message)
    logical_text = "".join(text_parts)
    # Some Cline builds JSON-escape quotes inside the already decoded opening
    # tag (path=\"...\"). Normalize only protocol opening-tag syntax after
    # all text fragments have been reassembled.
    scan_text = re.sub(
        r'(?m)^([ \t]*<file_content\b[^>\r\n]*?\bpath\s*=\s*)\\(["\'])',
        r"\1\2",
        logical_text,
        flags=re.IGNORECASE,
    )
    spans = _client_inline_file_spans(scan_text)

    _m365_attachment_debug(
        "cline-scan",
        content_type=type(message.get("content")).__name__,
        part_count=len(text_parts),
        part_lengths=[len(text) for text in text_parts],
        logical_length=len(logical_text),
        normalized_length=len(scan_text),
        file_tag_count=len(spans),
        task_tag_count=len(_CLINE_TASK_RE.findall(logical_text)),
    )
    attachment_index = 0
    for span in spans:
        attachment_index += 1
        extracted_text = scan_text[span["content_start"] : span["content_end"]]
        # Continue serializes attachments with </file_content> on a new line.
        # For .b64 / .b64.NNN chunks without trailing newlines, the transport
        # newline before the closing tag causes .b64 attachments to gain a byte
        # and fail b64_total_bytes / b64_total_sha256 verification. Strip the
        # transport newline specifically for .b64 attachments while keeping
        # ordinary source files byte-exact.
        #
        if re.search(r"\.b64(?:\.\d+)?$", span["path"], re.IGNORECASE):
            if extracted_text.endswith("\r\n"):
                extracted_text = extracted_text[:-2]
            elif extracted_text.endswith("\n"):
                extracted_text = extracted_text[:-1]
        data = extracted_text.encode("utf-8")
        source = "inline"
        resolved_path = ""
        if not extracted_text.strip():
            data, local_path = _client_read_local_attachment_fallback(span["path"])
            source = "local-path-fallback"
            resolved_path = str(local_path)
        _m365_attachment_debug(
            "inline-extracted",
            attachment_index=attachment_index,
            raw_path=span["path"],
            source=source,
            resolved_path=resolved_path,
            content_start=span["content_start"],
            content_end=span["content_end"],
            scan_length=len(scan_text),
            extracted_chars=len(extracted_text),
            extracted_bytes=len(data),
            extracted_sha256=hashlib.sha256(data).hexdigest(),
            prefix_hex=data[:32].hex(),
            suffix_hex=data[-32:].hex() if data else "",
            newline_count=extracted_text.count("\n"),
        )
        if len(data) > M365_UPLOAD_MAX_BYTES:
            raise ValueError("inline attachment exceeds upload limit")
        fallback = f"attachment-{attachment_index}.txt"
        name = _client_safe_filename(span["path"], fallback)
        suffix = Path(name).suffix.lower()
        mime = {
            ".py": "text/x-python",
            ".js": "text/javascript",
            ".json": "application/json",
            ".md": "text/markdown",
            ".txt": "text/plain",
            ".html": "text/html",
            ".css": "text/css",
            ".xml": "application/xml",
            ".yaml": "application/yaml",
            ".yml": "application/yaml",
        }.get(suffix, "text/plain")
        attachments.append(
            {
                "name": name,
                "mimeType": mime,
                "size": len(data),
                "data": base64.b64encode(data).decode("ascii"),
            }
        )
        _m365_attachment_debug("cline-file", name=name, mime_type=mime, size=len(data))
    _m365_attachment_debug(
        "cline-scan-result",
        attachment_count=len(attachments),
        names=[item["name"] for item in attachments],
    )
    return attachments


def _client_text_outside_inline_files(text: str) -> str:
    """Return user-authored text while removing only parsed attachment spans."""
    value = str(text or "")
    spans = _client_inline_file_spans(value)
    if not spans:
        return value
    pieces = []
    cursor = 0
    for span in spans:
        pieces.append(value[cursor : span["start"]])
        cursor = span["end"]
    pieces.append(value[cursor:])
    return "".join(pieces)


# Continue 专属：Continue（streamResponse.ts 的 buildAttachedFilesText）在附件
# 前注入一行 "Files attached by the user:"，与 <file_content> 块一同作为【独立
# text part】发送。_client_user_text 用空串合并多 part 时，这行可能【紧贴用户正文
# 末尾且不换行】。这行对模型没有信息量（真正的文件上下文由 m365 的 ConversationId
# 承载，见 _m365_first_user_and_assistant 的跨轮 identity 归一），故整段【干净删除】、
# 不留占位符。剥离不做行首锚定（否则粘连时漏剥）；但要求 marker 后紧跟换行或字符串
# 结尾，避免误删用户正文里句中随口提到的同名文字。这是 Continue 客户端格式的一部分
# （Cline 不发此行），故独立成 _continue_ 函数。
_CONTINUE_ATTACHMENT_NOTICE_RE = re.compile(
    r"[ \t]*Files attached by the user:[ \t]*(?:\r?\n+|\Z)",
    re.IGNORECASE,
)


def _continue_strip_attachment_notice(text: str) -> str:
    """Delete Continue's injected "Files attached by the user:" notice line.

    The notice carries no signal for the model (attachment context is owned by
    m365's ConversationId across turns), so it is removed outright rather than
    replaced with a placeholder. Stripping is position-tolerant (no line anchor,
    since _client_user_text may glue the notice mid-line) but still requires a
    newline/EOF after the marker so a literal same-text mention the user typed in
    prose is never over-stripped.
    """
    return _CONTINUE_ATTACHMENT_NOTICE_RE.sub("", text)


def _client_prompt_from_message(message: dict) -> str:
    logical_text = _client_user_text(message)
    parts = [_client_text_outside_inline_files(logical_text)]
    explicit_tasks = []
    for text in parts:
        explicit_tasks.extend(
            match.group("task").strip()
            for match in _CLINE_TASK_RE.finditer(text)
            if match.group("task").strip()
        )
    if explicit_tasks:
        return "\n\n".join(explicit_tasks).strip()

    cleaned = []
    for text in parts:
        text = _CLINE_ENVIRONMENT_RE.sub("", text)
        text = _CLINE_TASK_PROGRESS_RE.sub("", text)
        text = _continue_strip_attachment_notice(text)
        text = text.strip()
        if text:
            cleaned.append(text)
    return "\n\n".join(cleaned).strip()


async def _client_collect_attachments(messages: list) -> list[dict]:
    message = _client_latest_user_message(messages)
    content = message.get("content")
    attachments: list[dict] = _client_collect_inline_files(message)
    _m365_attachment_debug(
        "collect-start",
        message_count=len(messages or []),
        latest_content_type=type(content).__name__,
        inline_count=len(attachments),
    )
    if not isinstance(content, list):
        _m365_attachment_debug(
            "collect-done",
            total_count=len(attachments),
            names=[x["name"] for x in attachments],
        )
        return attachments
    file_kinds = {"file", "input_file"}
    image_kinds = {"image_url", "input_image", "imageurl", "image"}
    for index, part in enumerate(content):
        if not isinstance(part, dict):
            continue
        kind = str(part.get("type") or "").strip().lower()
        if kind not in file_kinds | image_kinds:
            continue
        is_image = kind in image_kinds
        source = (
            part.get("file")
            if kind in file_kinds
            else part.get("image_url") or part.get("imageUrl")
        )
        if isinstance(source, dict):
            raw = source.get("file_data") or source.get("data") or source.get("url")
            filename = source.get("filename") or source.get("name")
            mime = source.get("mime_type") or source.get("content_type")
        else:
            raw = source or part.get("file_data") or part.get("data") or part.get("url")
            filename = part.get("filename") or part.get("name")
            mime = part.get("mime_type") or part.get("content_type")
        if not isinstance(raw, str) or not raw.strip():
            continue
        raw = raw.strip()
        decoded = _deepseek_decode_data_uri(raw)
        if decoded is not None:
            data, detected_mime = decoded
        elif raw.startswith(("https://", "http://")):
            _dl_fn = get_port_hook("deepseek_download_attachment")
            if _dl_fn is None:
                raise RuntimeError(
                    "deepseek_download_attachment port hook is not registered"
                )
            data, detected_mime = await _dl_fn(raw)
        else:
            try:
                data = base64.b64decode(raw, validate=True)
                detected_mime = "application/octet-stream"
            except (ValueError, binascii.Error):
                continue
        if len(data) > M365_UPLOAD_MAX_BYTES:
            raise ValueError("inline attachment exceeds upload limit")
        effective_mime = str(mime or detected_mime or "application/octet-stream")
        if not is_image and effective_mime.startswith("image/"):
            is_image = True
        # Continue never supplies a filename for pasted images. Derive a real
        # extension from the MIME type so SharePoint stores a proper image file
        # (both SharePoint and the model key off the extension); non-image
        # attachments keep the existing generic fallback.
        if is_image:
            ext = (
                effective_mime.split("/", 1)[-1].split("+", 1)[0].replace("jpeg", "jpg")
                or "png"
            )
            fallback = f"image-{index + 1}.{ext}"
        else:
            fallback = f"attachment-{index + 1}.bin"
        attachments.append(
            {
                # Preserve the image/file distinction end-to-end. The extension
                # routes kind=="image" through the inline owahub UploadFile path
                # (ImageFile annotation, vision model sees the pixels); anything
                # else takes the SharePoint upload / FileUrl document-link path.
                # Without this tag the extension cannot tell a pasted image from
                # a document and silently sends it as a FileUrl link.
                "kind": "image" if is_image else "file",
                "name": _client_safe_filename(str(filename or ""), fallback),
                "mimeType": effective_mime,
                "size": len(data),
                "data": base64.b64encode(data).decode("ascii"),
                # Preserve the originating multimodal content slot so Harness
                # can mirror text and images in the exact order the user sent.
                "content_index": index,
            }
        )
    _m365_attachment_debug(
        "collect-done",
        total_count=len(attachments),
        names=[x["name"] for x in attachments],
    )
    return attachments


_CLINE_PROTOCOL_MARKERS = (
    "# reminder: instructions for tool use",
    "<attempt_completion>",
    "[attempt_completion] result:",
    "# task_progress list",
)


def _cline_is_request(messages: list) -> bool:
    """Detect the Cline response protocol without misclassifying Continue.

    Continue reuses only <file_content> for inline file uploads. That tag is
    attachment syntax, not a Cline protocol signal. Inspect only the latest user
    message and require Cline-specific control structure before enabling the
    attempt_completion response envelope.
    """
    message = _client_latest_user_message(messages)
    texts = (
        _client_text_outside_inline_files(text)
        for text in _client_user_text_parts(message)
    )
    lowered = "\n".join(texts).lower()
    if "<environment_details>" not in lowered:
        return False
    return "<task>" in lowered or any(
        marker in lowered for marker in _CLINE_PROTOCOL_MARKERS
    )


def _cline_result_open() -> str:
    return "<attempt_completion>\n<result>\n"


def _cline_result_close() -> str:
    return "\n</result>\n</attempt_completion>"


# a MODEL under the relayed classic-Cline system prompt may emit the
# envelope tags itself. These primitives strip those TAGS (keeping all inner +
# surrounding text) so the transport can add exactly one envelope. The tag regex
# is whitespace-tolerant; the marker list drives streaming holdback so a tag
# split across two chunks is never leaked as content.
_CLINE_ENVELOPE_TAG_RE = re.compile(
    r"<\s*/?\s*(?:attempt_completion|result)\s*>",
    re.IGNORECASE,
)

_CLINE_ENVELOPE_TAG_MARKERS = (
    "<attempt_completion>",
    "</attempt_completion>",
    "<result>",
    "</result>",
)


def _cline_env_tag_holdback(buf: str) -> int:
    """Longest suffix of buf that could BEGIN one of the envelope tags (so it is
    held back across a chunk boundary). Complete tags are handled by the regex,
    so this only inspects proper prefixes."""
    lo = buf.lower()
    best = 0
    for marker in _CLINE_ENVELOPE_TAG_MARKERS:
        ml = marker.lower()
        for k in range(min(len(lo), len(ml) - 1), 0, -1):
            if lo.endswith(ml[:k]):
                best = max(best, k)
                break
    return best


def _cline_wrap_result(text: str) -> str:
    value = str(text or "").strip()
    # The transport owns the Cline envelope. Remove ANY model-emitted envelope
    # TAGS (keeping all surrounding + inner text) so re-wrapping cannot nest
    # attempt_completion. Tag-removal (not extracting only <result>…</result>)
    # is used deliberately: it never DROPS prose the model placed outside its
    # own envelope, which extraction would.
    value = _CLINE_ENVELOPE_TAG_RE.sub("", value).strip()
    return _cline_result_open() + value + _cline_result_close()


class ClineEnvelope:
    """Cline attempt_completion response envelope, shared by ALL browser handlers.

    The Cline client expects a plain-text final answer wrapped as
    <attempt_completion><result>…</result></attempt_completion>. That framing is
    a CLIENT format (not model-specific), so the wrapping lives here and every
    family (m365 / deepseek / qwen / doubao) applies it identically when
    prepared.client_kind == "cline".

    Semantics (the agreed default):
      * plain-text answer -> wrapped (streaming: open tag on the FIRST content
        chunk, close tag at done; non-stream: wrap the whole text).
      * tool_calls        -> NOT wrapped: a tool call is a request, not the final
        result. Call suppress() before emitting tool_calls; the envelope then
        opens/closes nothing.
      * reasoning_content -> NEVER wrapped (handlers must not feed reasoning
        through open_prefix()/wrap()).

    Usage (streaming):
        env = ClineEnvelope(prepared.client_kind == "cline")
        # for each answer content piece (m365 also strips model-emitted tags):
        piece = env.strip_envelope_tags(content)                 # A: drop model envelope tags
        if not piece:                              #    (held-back partial tag)
            continue
        content = env.open_prefix() + piece        # open tag once, else ""
        # if a tool_call is produced instead (emit any returned close tag first):
        closing = env.suppress()   # non-"" only if content already opened it
        # if closing: emit_content(closing)   then emit tool_calls
        # at stream end, before finish_reason=stop:
        closing = env.closing()                    # close tag / empty env / ""
    Usage (non-stream):
        message_content = env.wrap(full_text)
    """

    def __init__(self, active: bool) -> None:
        self.active = bool(active)
        self._opened = False
        self._suppressed = False
        self._strip_buf = ""  # A: streaming model-envelope-tag holdback

    def open_prefix(self) -> str:
        """Opening tag to prepend to the FIRST content chunk (once). "" after
        that, or when inactive/suppressed."""
        if not self.active or self._opened or self._suppressed:
            return ""
        self._opened = True
        return _cline_result_open()

    def strip_envelope_tags(self, text: str) -> str:
        """A (defense-in-depth): remove MODEL-emitted envelope tags
        (<attempt_completion>/<result> + closers) from one streamed content
        chunk, keeping all surrounding + inner text. Holds back a partial tag
        that spans the chunk boundary (returns it once the next chunk completes
        or discards it at stream end as protocol noise). Returns "" when the
        whole chunk was tag(s)/held. No-op byte-passthrough when inactive
        (non-cline), so callers stay identical for plain clients.

        Call BEFORE open_prefix(): strip_envelope_tags() yields the raw answer
        open_prefix() adds the transport\'s single opening tag on the first
        non-empty piece.
        """
        text = str(text or "")
        if not self.active:
            return text
        self._strip_buf += text
        self._strip_buf = _CLINE_ENVELOPE_TAG_RE.sub("", self._strip_buf)
        hb = _cline_env_tag_holdback(self._strip_buf)
        safe = self._strip_buf[: len(self._strip_buf) - hb]
        self._strip_buf = self._strip_buf[len(safe) :]
        return safe

    def suppress(self) -> str:
        """Mark this turn as a tool-call turn (a tool call is a request, not the
        final result): no further envelope opens and closing() stays silent.

        Returns the closing tag ONLY when the streaming envelope was ALREADY
        opened — i.e. the transpiler streamed pre-fence content (open_prefix
        fired) before the tool block was detected. REQUIRED / AUTO+fence json
        modes emit pre-fence text as content, so they can open the envelope
        before a tool call is seen; AUTO+sentinel buffers until decided and
        never opens. The handler MUST emit this returned tag BEFORE the
        tool_calls delta, otherwise the client receives an unclosed <result>
        followed by tool_calls. Returns "" when nothing was opened (the normal
        tool-only turn) or when inactive / already suppressed.
        """
        if self._suppressed:
            return ""
        self._suppressed = True
        if self.active and self._opened:
            return _cline_result_close()
        return ""

    def closing(self) -> str:
        """Closing text at stream end: close tag if content opened the envelope,
        an empty <result></result> envelope if cline is active but nothing was
        streamed, or "" when inactive/suppressed."""
        if not self.active or self._suppressed:
            return ""
        if self._opened:
            return _cline_result_close()
        return _cline_wrap_result("")

    def wrap(self, text: str) -> str:
        """Non-stream: wrap the whole final text, or pass it through."""
        if not self.active or self._suppressed:
            return str(text or "")
        return _cline_wrap_result(text)


def _harness_inline_image_markdown(attachments: list[dict]) -> str:
    """Rebuild the user's inline images as markdown data URIs for the mirror.

    The m365 egress uploads them for the vision model (attachment channel),
    so the extracted turn text carries no trace; the Harness mirror records
    what the user actually sent. kind=="file" attachments (documents) stay
    out — no faithful chat rendering exists for them.
    """
    return "".join(
        f"\n\n![{a['name']}](data:{a['mimeType']};base64,{a['data']})"
        for a in attachments
        if a.get("kind") == "image"
    )


def _harness_ordered_user_content(message: dict, attachments: list[dict]) -> str:
    """Mirror a fresh multimodal user turn without moving its inline images.

    Text is cleaned by the same prompt extractor used for the model-facing user
    body. Successfully collected image parts are replaced in their original
    content-list slots with markdown data URIs; documents remain attachment-only.
    """
    content = message.get("content") if isinstance(message, dict) else None
    if not isinstance(content, list):
        return _client_prompt_from_message(message) + _harness_inline_image_markdown(
            attachments
        )

    images_by_index = {
        a.get("content_index"): a
        for a in attachments
        if a.get("kind") == "image" and isinstance(a.get("content_index"), int)
    }
    logical_parts: list[str] = []
    for index, part in enumerate(content):
        if not isinstance(part, dict):
            continue
        kind = str(part.get("type") or "").strip().lower()
        if kind in {"text", "input_text"}:
            logical_parts.append(str(part.get("text") or ""))
            continue
        image = images_by_index.get(index)
        if image is not None:
            logical_parts.append(
                f"\n\n![{image['name']}]"
                f"(data:{image['mimeType']};base64,{image['data']})\n\n"
            )
    return _client_prompt_from_message(
        {"role": "user", "content": "".join(logical_parts)}
    )


def _client_extract_prompt(messages: list) -> str:
    """Envelope-aware user-text extraction for ALL browser models.

    Takes ONLY the newest user turn (Copilot owns history per ConversationId;
    replaying the transcript would duplicate context and leak IDE system prompts
    into the visible chat — mirrors the Qwen/DeepSeek browser backends), unwraps
    <task>…</task> and strips inline <file_content>/<environment_details>/
    task_progress plus Continue's "Files attached by the user:" notice, so
    (a) the raw IDE envelope is never sent as the prompt and (b) inline files are
    not duplicated once as prose and again as each family's attachment egress.
    A no-op for plain chat with no envelope markers.
    """
    for message in reversed(messages or []):
        if not isinstance(message, dict):
            continue
        if str(message.get("role") or "").strip().lower() != "user":
            continue
        text = _client_prompt_from_message(message)
        if text:
            return text
    return ""


# Normalize the three M365 citation encodings plus host-protocol inline images.
# Ordinary Markdown (links, brackets, code samples) must never enter this path.
_M365_CITE_REFID = r"[A-Za-z0-9][A-Za-z0-9_:\-]*"

# —— 完整跨度：位置稳定、可安全整体删除。全部限定单行：引用编码是服务器下发的
#    原子 token，永不跨行；不这么限，散文里一个孤零零的 "【1-" 会和几百字符之后
#    真正的 【N-x】 拼成巨型跨度被整体删除（= 吞正文）。——
_M365_CITE_COMPLETE_RES = (
    re.compile(r"<cite\b[^\n>]*>" + _M365_CITE_REFID + r"</cite>", re.IGNORECASE),  # ③
    re.compile("\ue200[^\ue201\n]*\ue201"),  # ① 私有区已解析（单行原子 token）
    re.compile(
        r"【\d+-[^】\n]*】"
    ),  # ② 未解析占位符 【N-xxx】（要求“数字-”，不误伤中文【重要】等）
    # ④ 宿主协议内联图 markdown：![alt](attachment://…) / ![alt](sandbox:…)。
    # attachment:// 是 Copilot 宿主内部协议，Continue 加载不了（坏图占位）；真图走
    # appendText 的 data-URI，正文里这类图 markdown 冗余且坏，删掉。只删 attachment:/
    # sandbox: 协议，普通 http(s)/data: 图片一律保留。URL 用宽字符集（除 ) 和换行）：
    # 尾部扣留（④ 在途分支）本就是宽字符集，CJK 路径的宿主图会被 JS/Python 扣到闭合，
    # 这里必须同宽删除——否则扣完不删，坏图占位泄漏进正文（内联图"中断"的现形之一）。
    re.compile(
        r"!\[[^\]\n]*\]\([ \t]*(?:attachment:|sandbox:)[^)\n]*\)",
        re.IGNORECASE,
    ),
)

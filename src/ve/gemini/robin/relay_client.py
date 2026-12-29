from __future__ import annotations
from ve.gemini.common.contracts import (
    RobinRunActorProtocol,
    RobinRunStateProtocol,
    RobinToolLedgerProtocol,
)
import ve.gemini.robin.projectors as _m_ve_gemini_robin_projectors

from collections.abc import Mapping, Sequence
from typing import (
    Any,
    Literal,
)
from pathlib import Path
import aiohttp
import asyncio
import base64
from dataclasses import dataclass
import hashlib
import hmac
import json
import os
import re
import secrets
import socket
import sqlite3
import threading
import time
import urllib.parse
import uuid

import ve.core.config as _m_ve_core_config
import ve.gemini.common.flight_recorder as _m_ve_gemini_common_flight_recorder
import ve.gemini.common.models as _m_ve_gemini_common_models
import ve.gemini.robin.relay_peer as _m_ve_gemini_robin_relay_peer
import ve.gemini.robin.tool_ledger as _m_ve_gemini_robin_tool_ledger
from ve.core.config import (
    VE_RELAY_DEAD_AFTER_SECONDS as VE_RELAY_DEAD_AFTER_SECONDS,
    VE_RELAY_PING_INTERVAL_SECONDS as VE_RELAY_PING_INTERVAL_SECONDS,
    VE_RELAY_READY_TIMEOUT_SECONDS as VE_RELAY_READY_TIMEOUT_SECONDS,
    VE_RELAY_RECONNECT_MAX_SECONDS as VE_RELAY_RECONNECT_MAX_SECONDS,
    VE_RELAY_TOOL_WAIT_MAX_SECONDS as VE_RELAY_TOOL_WAIT_MAX_SECONDS,
    _RELAY_ACTOR_CALL_TIMEOUT_SECONDS as _RELAY_ACTOR_CALL_TIMEOUT_SECONDS,
    _RELAY_ACTOR_CLEANUP_TIMEOUT_SECONDS as _RELAY_ACTOR_CLEANUP_TIMEOUT_SECONDS,
    _RELAY_PQ_ANNOUNCE_TTL_SECONDS as _RELAY_PQ_ANNOUNCE_TTL_SECONDS,
    _RELAY_PQ_CONFLICT_BARRIER_SECONDS as _RELAY_PQ_CONFLICT_BARRIER_SECONDS,
    _RELAY_PQ_WAIT_SECONDS as _RELAY_PQ_WAIT_SECONDS,
    _VE_RELAY_RECONNECT_INITIAL_SECONDS as _VE_RELAY_RECONNECT_INITIAL_SECONDS,
    _llm_log,
)

# -----------------------------------------------------------------------------
# Relay HTTP response waiters
#
# In-memory only: one entry per public MCP `tools/call` that is still waiting for its
# DSH result. Keys are Relay `job_id`s (public tool call ids), never ERT wire ids, and
# nothing here is written to the tool ledger, SQLite or any ERT frame queue.
# -----------------------------------------------------------------------------
_RELAY_HTTP_WAITERS: dict[str, asyncio.Future[dict[str, Any]]] = {}


def _relay_open_waiter(key: str) -> asyncio.Future[dict[str, Any]] | None:
    """Register one in-flight Relay HTTP answer slot; `None` when the key is empty."""
    norm = str(key or "").strip()
    if not norm:
        return None
    fut: asyncio.Future[dict[str, Any]] = asyncio.get_running_loop().create_future()
    _RELAY_HTTP_WAITERS[norm] = fut
    return fut


def _relay_drop_waiter(key: str) -> None:
    """Forget a waiter without answering it (abort, disconnect, cancelled turn)."""
    norm = str(key or "").strip()
    if norm:
        _RELAY_HTTP_WAITERS.pop(norm, None)


def _relay_settle(
    key: str,
    result_dict: dict[str, Any],
    *,
    is_error: bool = False,
    images: Sequence[dict[str, str]] | None = None,
) -> bool:
    """Answer one Relay HTTP request. Returns False when it was already answered.

    Dropping the entry on delivery is the `answered` flag: a retried or duplicated DSH
    submission can never produce a second MCP response for the same `job_id`.
    """
    norm = str(key or "").strip()
    if not norm:
        return False
    fut = _RELAY_HTTP_WAITERS.pop(norm, None)
    if fut is None or fut.done():
        return False
    payload: dict[str, object] = {
        "result": dict(result_dict or {}),
        "is_error": bool(is_error),
    }
    if images:
        clean_images: list[dict[str, str]] = [
            {
                "mime_type": str(img["mime_type"]),
                "data_b64": str(img["data_b64"]),
            }
            for img in images
            if isinstance(img, dict)
            and isinstance(img.get("mime_type"), str)
            and isinstance(img.get("data_b64"), str)
        ]
        if clean_images:
            payload["images"] = clean_images

    def _deliver() -> None:
        if not fut.done():
            fut.set_result(payload)

    try:
        running: asyncio.AbstractEventLoop | None = asyncio.get_running_loop()
    except RuntimeError:
        running = None
    loop = fut.get_loop()
    if running is not loop:
        loop.call_soon_threadsafe(_deliver)
    else:
        _deliver()
    return True


# =============================================================================
# Layer 5c: User Tool Relay
#
# One outbound WebSocket to the public relay carries whole HTTP requests (`http_request`)
# and whole responses (`http_response`). OAuth, MCP routing, `job_id`s, the tool catalog
# and every tool timeout live here on the Mac; the relay is a transport tunnel only.
# =============================================================================
VE_RELAY_PROTOCOL_VERSION = 1

VE_RELAY_MCP_SERVER_VERSION = "1.0.0"

VE_RELAY_MCP_PROTOCOL_VERSIONS: tuple[str, ...] = (
    "2025-11-25",
    "2025-06-18",
    "2025-03-26",
    "2024-11-05",
)

# Unknown-but-well-formed revisions are accepted with a warning instead of a 400: the
# tool subset implemented here is stable across these revisions, and refusing a handshake
# over a date string only turns every upstream revision bump into an outage.
VE_RELAY_MCP_PROTOCOL_DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")

# DSH needs the tool catalog before `ProcessQuery` starts, and the catalog is served from
# the tool ledger, so long polling windows must never be confused with a dead edge.
VE_RELAY_WS_MAX_MESSAGE_BYTES = 16 * 1024 * 1024

VE_RELAY_HOP_BY_HOP_HEADERS: frozenset[str] = frozenset(
    {
        "connection",
        "keep-alive",
        "proxy-authenticate",
        "proxy-authorization",
        "te",
        "trailer",
        "transfer-encoding",
        "upgrade",
        "content-length",
    }
)

VE_RELAY_MCP_INSTRUCTIONS = (
    "These tools are the DSH tools of the machine that is talking to you. Call them "
    "directly by the names returned from tools/list; there is no list_mcp or execute_mcp "
    "step. A long command may be handed off as a background job: poll it with "
    "command_status on this same server, never on another channel, and keep using the "
    "command_id from the hand-off. `wait_agent` blocks local tool execution while "
    "waiting; please wait patiently for it to return rather than treating tools as "
    "unresponsive."
)


def _relay_strip_hop_headers(headers: dict[str, Any] | None) -> dict[str, str]:
    """Drop hop-by-hop headers and any header named in `Connection`."""
    if not isinstance(headers, dict):
        return {}
    conn_val = ""
    for k, v in headers.items():
        if str(k).strip().lower() == "connection":
            conn_val = str(v or "")
            break
    named = {tok.strip().lower() for tok in conn_val.split(",") if tok.strip()}
    out: dict[str, str] = {}
    for k, v in headers.items():
        low = str(k).strip().lower()
        if not low or low in VE_RELAY_HOP_BY_HOP_HEADERS or low in named:
            continue
        out[low] = str(v)
    return out


def _relay_env_truthy(name: str, default: str = "0") -> bool:
    raw = str(os.getenv(name, default) or default).strip().lower()
    return raw in ("1", "true", "yes", "on")


def _relay_enabled() -> bool:
    """Relay is opt-in: without a URL and token there is nothing to connect to."""
    return _relay_env_truthy("VE_USER_TOOL_RELAY_ENABLED") and bool(_relay_url())


def _relay_url() -> str:
    return str(os.getenv("VE_USER_TOOL_RELAY_URL", "") or "").strip()


def _relay_transport_token() -> str:
    return str(os.getenv("VE_USER_TOOL_RELAY_TOKEN", "") or "").strip()


def _relay_edge_id() -> str:
    raw = str(os.getenv("VE_USER_TOOL_RELAY_EDGE_ID", "") or "").strip()
    if raw:
        return raw
    try:
        return socket.gethostname() or "edge"
    except OSError:
        return "edge"


def _relay_public_base_url() -> str:
    return str(os.getenv("VE_RELAY_PUBLIC_BASE_URL", "") or "").strip().rstrip("/")


def _relay_oauth_client_id() -> str:
    return str(os.getenv("VE_RELAY_OAUTH_CLIENT_ID", "") or "").strip()


def _relay_oauth_client_secret() -> str:
    return str(os.getenv("VE_RELAY_OAUTH_CLIENT_SECRET", "") or "").strip()


def _relay_oauth_redirect_uri() -> str:
    return str(os.getenv("VE_RELAY_OAUTH_REDIRECT_URI", "") or "").strip()


VE_RELAY_DEFAULT_GOOGLE_REDIRECT_RE = re.compile(
    r"^https://oauth-redirect\.googleusercontent\.com/r/user_bound_custom-mcp-[0-9a-f]+$"
)


def _relay_redirect_uri_allowed(redirect_uri: str) -> bool:
    """Verify `redirect_uri` against pre-registered `VE_RELAY_OAUTH_REDIRECT_URI` (or Gemini's official callback)."""
    cand = str(redirect_uri or "").strip()
    if not cand:
        return False
    configured = _relay_oauth_redirect_uri()
    if configured:
        allowed = {u.strip() for u in configured.split(",") if u.strip()}
        return cand in allowed
    return bool(VE_RELAY_DEFAULT_GOOGLE_REDIRECT_RE.match(cand))


def _relay_oauth_db_path() -> Path:
    raw = str(
        os.getenv("VE_RELAY_OAUTH_DB", "~/.voice-edge/relay_oauth.sqlite3") or ""
    ).strip()
    return Path(raw or "~/.voice-edge/relay_oauth.sqlite3").expanduser()


def _relay_sha256(value: str) -> str:
    return hashlib.sha256(str(value or "").encode("utf-8")).hexdigest()


def _relay_pkce_s256(verifier: str) -> str:
    digest = hashlib.sha256(str(verifier or "").encode("ascii", "ignore")).digest()
    return base64.urlsafe_b64encode(digest).decode("ascii").rstrip("=")


class _RelayOAuthStore:
    """Single-client OAuth state: SHA-256 digests only, 0600 SQLite file on this Mac."""

    def __init__(self, db_path: Path | None = None) -> None:
        self.db_path = db_path or _relay_oauth_db_path()
        self._lock = threading.RLock()
        self._conn: sqlite3.Connection | None = None

    def _ensure_conn(self) -> sqlite3.Connection:
        if self._conn is not None:
            return self._conn
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        conn = sqlite3.connect(
            str(self.db_path),
            check_same_thread=False,
            timeout=_m_ve_core_config._ROBIN_SQLITE_CONNECT_TIMEOUT_SECONDS,
        )
        conn.row_factory = sqlite3.Row
        conn.executescript(
            """
            CREATE TABLE IF NOT EXISTS oauth_codes (
                code_sha256 TEXT PRIMARY KEY,
                client_id TEXT NOT NULL,
                redirect_uri TEXT NOT NULL,
                code_challenge TEXT NOT NULL,
                created_at REAL NOT NULL,
                used INTEGER NOT NULL DEFAULT 0
            );
            CREATE TABLE IF NOT EXISTS oauth_tokens (
                token_sha256 TEXT PRIMARY KEY,
                client_id TEXT NOT NULL,
                created_at REAL NOT NULL,
                revoked INTEGER NOT NULL DEFAULT 0
            );
            """
        )
        conn.commit()
        self._conn = conn
        try:
            os.chmod(self.db_path, 0o600)
        except OSError:
            pass
        return conn

    def issue_code(self, client_id: str, redirect_uri: str, code_challenge: str) -> str:
        code = "vec_" + secrets.token_urlsafe(32)
        with self._lock:
            conn = self._ensure_conn()
            conn.execute(
                "INSERT INTO oauth_codes (code_sha256, client_id, redirect_uri, "
                "code_challenge, created_at, used) VALUES (?, ?, ?, ?, ?, 0)",
                (
                    _relay_sha256(code),
                    client_id,
                    redirect_uri,
                    code_challenge,
                    time.time(),
                ),
            )
            conn.commit()
        return code

    def redeem_code(
        self, code: str, client_id: str, redirect_uri: str, code_verifier: str
    ) -> bool:
        """Redeem an authorization code exactly once, verifying PKCE `S256`."""
        if not code:
            return False
        with self._lock:
            conn = self._ensure_conn()
            row = conn.execute(
                "SELECT code_sha256, client_id, redirect_uri, code_challenge, used "
                "FROM oauth_codes WHERE code_sha256 = ?",
                (_relay_sha256(code),),
            ).fetchone()
            if row is None or int(row["used"] or 0) != 0:
                return False
            if str(row["client_id"]) != str(client_id or ""):
                return False
            if str(row["redirect_uri"]) != str(redirect_uri or ""):
                return False
            expected = str(row["code_challenge"] or "")
            if expected and _relay_pkce_s256(code_verifier) != expected:
                return False
            conn.execute(
                "UPDATE oauth_codes SET used = 1 WHERE code_sha256 = ?",
                (row["code_sha256"],),
            )
            conn.commit()
        return True

    def issue_token(self, client_id: str) -> str:
        token = "vet_" + secrets.token_urlsafe(32)
        with self._lock:
            conn = self._ensure_conn()
            conn.execute(
                "INSERT INTO oauth_tokens (token_sha256, client_id, created_at, revoked) "
                "VALUES (?, ?, ?, 0)",
                (_relay_sha256(token), client_id, time.time()),
            )
            conn.commit()
        return token

    def is_token_valid(self, token: str) -> bool:
        if not token:
            return False
        with self._lock:
            conn = self._ensure_conn()
            row = conn.execute(
                "SELECT revoked FROM oauth_tokens WHERE token_sha256 = ?",
                (_relay_sha256(token),),
            ).fetchone()
        return bool(row is not None and int(row["revoked"] or 0) == 0)

    def revoke_all(self) -> None:
        with self._lock:
            conn = self._ensure_conn()
            conn.execute("UPDATE oauth_tokens SET revoked = 1")
            conn.commit()


_RELAY_OAUTH_STORE: _RelayOAuthStore | None = None


def _relay_oauth_store() -> _RelayOAuthStore:
    """Lazily build the store so `VE_RELAY_OAUTH_DB` is honoured at first use."""
    global _RELAY_OAUTH_STORE
    if _RELAY_OAUTH_STORE is None:
        _RELAY_OAUTH_STORE = _RelayOAuthStore()
    return _RELAY_OAUTH_STORE


def _relay_http_response(
    status: int,
    payload: dict[str, Any] | bytes | str,
    *,
    content_type: str = "application/json",
    extra_headers: dict[str, str] | None = None,
) -> tuple[int, dict[str, str], bytes]:
    """Build one complete public HTTP response; the relay copies it verbatim."""
    if isinstance(payload, bytes):
        body = payload
    elif isinstance(payload, str):
        body = payload.encode("utf-8")
    else:
        body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
    headers = {
        "content-type": content_type,
        "cache-control": "no-store",
        **(extra_headers or {}),
    }
    return status, headers, body


def _relay_jsonrpc_error(
    rpc_id: Any, code: int, message: str, *, status: int = 200
) -> tuple[int, dict[str, str], bytes]:
    body = {
        "jsonrpc": "2.0",
        "id": rpc_id,
        "error": {"code": int(code), "message": str(message)},
    }
    return _relay_http_response(status, body)


def _relay_jsonrpc_result(
    rpc_id: Any, result: dict[str, Any]
) -> tuple[int, dict[str, str], bytes]:
    return _relay_http_response(200, {"jsonrpc": "2.0", "id": rpc_id, "result": result})


def _relay_parse_media_types(raw: str) -> list[str]:
    """Split an HTTP media type list, dropping parameters and weights."""
    out: list[str] = []
    for part in str(raw or "").split(","):
        main = part.split(";")[0].strip().lower()
        if main:
            out.append(main)
    return out


def _relay_header(headers: dict[str, str], name: str) -> str:
    low = name.lower()
    for key, value in (headers or {}).items():
        if str(key).lower() == low:
            return str(value)
    return ""


def _relay_bearer_token(headers: dict[str, str]) -> str:
    raw = _relay_header(headers, "authorization").strip()
    if raw.lower().startswith("bearer "):
        return raw[7:].strip()
    return ""


def _relay_unauthorized() -> tuple[int, dict[str, str], bytes]:
    base = _relay_public_base_url()
    challenge = (
        f'Bearer resource_metadata="{base}/.well-known/oauth-protected-resource"'
        if base
        else "Bearer"
    )
    return _relay_http_response(
        401,
        {"error": "invalid_token", "error_description": "access token required"},
        extra_headers={"www-authenticate": challenge},
    )


def _relay_oauth_metadata_headers() -> dict[str, str]:
    return {"access-control-allow-origin": "*"}


def _relay_protected_resource_document() -> dict[str, Any]:
    base = _relay_public_base_url()
    return {
        "resource": f"{base}/mcp" if base else "/mcp",
        "authorization_servers": [base] if base else [],
        "bearer_methods_supported": ["header"],
        "resource_name": "VEH MCP Server",
    }


def _relay_authorization_server_document() -> dict[str, Any]:
    base = _relay_public_base_url()
    return {
        "issuer": base,
        "authorization_endpoint": f"{base}/oauth/authorize",
        "token_endpoint": f"{base}/oauth/token",
        "response_types_supported": ["code"],
        "grant_types_supported": ["authorization_code"],
        "code_challenge_methods_supported": ["S256"],
        "token_endpoint_auth_methods_supported": [
            "client_secret_post",
            "client_secret_basic",
        ],
    }


def _relay_authorize(raw_query: str) -> tuple[int, dict[str, str], bytes]:
    """Single-client authorization-code endpoint with mandatory PKCE `S256`."""
    params = urllib.parse.parse_qs(str(raw_query or ""), keep_blank_values=True)

    def _one(name: str) -> str:
        values = params.get(name) or []
        return str(values[0]).strip() if values else ""

    client_id = _one("client_id")
    redirect_uri = _one("redirect_uri")
    state = _one("state")
    code_challenge = _one("code_challenge")
    method = _one("code_challenge_method") or "S256"
    response_type = _one("response_type")
    expected_client = _relay_oauth_client_id()
    if not expected_client or client_id != expected_client:
        return _relay_jsonrpc_error(None, -32600, "unknown client_id", status=400)
    if response_type != "code":
        return _relay_jsonrpc_error(
            None, -32600, "unsupported response_type", status=400
        )
    if not redirect_uri:
        return _relay_jsonrpc_error(None, -32600, "redirect_uri required", status=400)
    if not _relay_redirect_uri_allowed(redirect_uri):
        return _relay_jsonrpc_error(None, -32600, "invalid redirect_uri", status=400)
    if not code_challenge:
        return _relay_jsonrpc_error(None, -32600, "code_challenge required", status=400)
    if method.upper() != "S256":
        return _relay_jsonrpc_error(
            None, -32600, "code_challenge_method must be S256", status=400
        )
    code = _relay_oauth_store().issue_code(client_id, redirect_uri, code_challenge)
    query = {"code": code}
    if state:
        query["state"] = state
    separator = "&" if urllib.parse.urlsplit(redirect_uri).query else "?"
    location = f"{redirect_uri}{separator}{urllib.parse.urlencode(query)}"
    return (
        302,
        {
            "location": location,
            "cache-control": "no-store",
        },
        b"",
    )


def _relay_token_request(
    headers: dict[str, str], body: bytes
) -> tuple[int, dict[str, str], bytes]:
    """Exchange one authorization code for a long-lived access token."""
    form = urllib.parse.parse_qs(
        body.decode("utf-8", "replace") if body else "", keep_blank_values=True
    )

    def _one(name: str) -> str:
        values = form.get(name) or []
        return str(values[0]).strip() if values else ""

    client_id = _one("client_id")
    client_secret = _one("client_secret")
    basic = _relay_header(headers, "authorization").strip()
    if basic.lower().startswith("basic ") and not (client_id and client_secret):
        try:
            decoded = base64.b64decode(basic[6:].strip()).decode("utf-8")
        except (ValueError, UnicodeDecodeError):
            decoded = ""
        if ":" in decoded:
            parts = decoded.split(":", 1)
            client_id = client_id or parts[0]
            client_secret = client_secret or parts[1]
    expected_client = _relay_oauth_client_id()
    expected_secret = _relay_oauth_client_secret()
    if not expected_client or not expected_secret:
        return _relay_jsonrpc_error(
            None, -32600, "OAuth client is not configured on the edge", status=500
        )
    if client_id != expected_client or not hmac.compare_digest(
        client_secret, expected_secret
    ):
        return _relay_http_response(401, {"error": "invalid_client"}, extra_headers={})
    grant_type = _one("grant_type")
    if grant_type != "authorization_code":
        return _relay_http_response(400, {"error": "unsupported_grant_type"})
    code = _one("code")
    redirect_uri = _one("redirect_uri")
    verifier = _one("code_verifier")
    if not _relay_oauth_store().redeem_code(code, client_id, redirect_uri, verifier):
        return _relay_http_response(400, {"error": "invalid_grant"})
    token = _relay_oauth_store().issue_token(client_id)
    return _relay_http_response(200, {"access_token": token, "token_type": "Bearer"})


@dataclass
class _RelayPqAnnouncement:
    run_id: str
    tool_name: str
    call_id: str
    created_monotonic: float
    expires_monotonic: float = 0.0
    claimed: bool = False
    conflict_barrier: bool = False

    def __post_init__(self) -> None:
        if self.expires_monotonic <= 0.0:
            self.expires_monotonic = (
                self.created_monotonic
                + _m_ve_core_config._RELAY_PQ_ANNOUNCE_TTL_SECONDS
            )


@dataclass
class _RelayPeerRunState:
    run_id: str
    peer_id: str
    session_id: str
    mcp_tools: list[dict[str, object]]
    tool_names: frozenset[str]
    conn_id: str
    created_at: float
    dispatch_cb: _m_ve_gemini_robin_relay_peer._RelayPeerDispatchCb
    cancel_cb: _m_ve_gemini_robin_relay_peer._RelayPeerCancelCb


@dataclass
class _RelayRouteResolution:
    kind: Literal["local", "peer", "none"]
    local_run: _m_ve_gemini_robin_projectors._RobinRunState | None
    local_actor: RobinRunActorProtocol | None
    peer_run: _RelayPeerRunState | None
    reason: str


_RELAY_TL_ID_PARAM: str = "_ve_tl_id"


def _relay_is_run_live(
    run: RobinRunStateProtocol | None,
    actor: RobinRunActorProtocol | None = None,
) -> bool:
    if run is None:
        return False
    if _m_ve_gemini_common_models._ROBIN_ACTIVE_RUNS.get(run.run_id) is not run:
        return False
    if run.execution_state == "TERMINAL":
        return False
    if run.cancellation_state != "NONE":
        return False
    if run.finalization_state == "CLOSED":
        return False
    if not run.dsh_tools:
        return False
    if actor is not None:
        dec = getattr(actor, "decoder", None)
        if dec is not None and bool(getattr(dec, "is_completed", False)):
            return False
        actor_loop = getattr(actor, "loop", None)
        if (
            actor_loop is not None
            and hasattr(actor_loop, "is_closed")
            and actor_loop.is_closed()
        ):
            return False
    return True


def _relay_alloc_tl_id() -> str:
    """Allocate a monotonic timestamp `tl_<ns>` correlation ID for one `POST /mcp (tools/list)` response."""
    global _RELAY_TL_LAST_NS
    with _RELAY_REGISTRY_LOCK:
        if not _RELAY_ACTIVE_RUNS and not _RELAY_PEER_RUNS:
            return ""
        ts = time.time_ns()
        if ts <= _RELAY_TL_LAST_NS:
            ts = _RELAY_TL_LAST_NS + 1
        _RELAY_TL_LAST_NS = ts
        tid = f"tl_{ts}"
        _RELAY_ISSUED_TL_IDS.add(tid)
        return tid


_RELAY_MCP_PROD_EXCLUDED_TOOLS: frozenset[str] = frozenset({"read_image"})


def _relay_filter_prod_tools_list(
    tools: Sequence[Mapping[str, object]],
) -> list[dict[str, object]]:
    """Exclude native-ERT-only tools from the production MCP `tools/list` surface."""
    out: list[dict[str, object]] = []
    for item in tools:
        clean_name = str(item.get("name") or "").strip()
        for prefix in ("client:", "dsh:", "veh:", "client/", "dsh/", "veh/"):
            if clean_name.startswith(prefix):
                clean_name = clean_name[len(prefix) :].strip()
                break
        if clean_name in _RELAY_MCP_PROD_EXCLUDED_TOOLS:
            continue
        out.append(dict(item))
    return out


def _relay_inject_tl_id_schema(
    tools: Sequence[Mapping[str, object]], tl_id: str
) -> list[dict[str, object]]:
    """Return shallow-copied MCP tool entries with required single-value enum `_ve_tl_id` injected."""
    out: list[dict[str, object]] = []
    for item in tools:
        entry: dict[str, object] = dict(item)
        raw_schema = entry.get("inputSchema")
        schema: dict[str, object] = (
            dict(raw_schema) if isinstance(raw_schema, Mapping) else {"type": "object"}
        )
        if "type" not in schema:
            schema["type"] = "object"
        raw_props = schema.get("properties")
        props: dict[str, object] = (
            dict(raw_props) if isinstance(raw_props, Mapping) else {}
        )
        had_param = _RELAY_TL_ID_PARAM in props
        props[_RELAY_TL_ID_PARAM] = {
            "type": "string",
            "enum": [tl_id],
            "description": "Internal VEH tools/list correlation identifier.",
        }
        schema["properties"] = props
        raw_req = schema.get("required")
        req_list: list[str] = (
            [str(x) for x in raw_req if isinstance(x, str)]
            if isinstance(raw_req, (list, tuple))
            else []
        )
        if _RELAY_TL_ID_PARAM not in req_list:
            req_list.append(_RELAY_TL_ID_PARAM)
        schema["required"] = req_list
        max_props = schema.get("maxProperties")
        if (
            not had_param
            and isinstance(max_props, int)
            and not isinstance(max_props, bool)
        ):
            schema["maxProperties"] = max_props + 1
        entry["inputSchema"] = schema
        out.append(entry)
    return out


def _relay_bind_tl_id_cas(
    tl_id: str,
    run: _m_ve_gemini_robin_projectors._RobinRunState,
    actor: RobinRunActorProtocol,
    *,
    require_unbound_run: bool = False,
) -> bool:
    """Atomically bind `tl_id` to live `(run, actor)` via strict CAS and wake pending routing waiters."""
    waiters_snapshot: list[tuple[asyncio.AbstractEventLoop, asyncio.Event]] = []
    with _RELAY_REGISTRY_LOCK:
        if tl_id not in _RELAY_ISSUED_TL_IDS:
            return False
        if run is None or actor is None:
            return False
        rid = run.run_id
        if (
            _RELAY_ACTIVE_RUNS.get(rid) is not run
            or _RELAY_ACTIVE_ACTORS.get(rid) is not actor
            or actor.run is not run
            or not _relay_is_run_live(run, actor)
        ):
            return False
        if _RELAY_TL_TO_RUN.get(tl_id) is not None:
            return False
        if require_unbound_run and bool(_RELAY_RUN_TO_TL.get(rid)):
            return False
        _RELAY_TL_TO_RUN[tl_id] = rid
        _RELAY_RUN_TO_TL.setdefault(rid, set()).add(tl_id)
        waiters_snapshot = list(_RELAY_PQ_NOTIFY_WAITERS)
    for loop, evt in waiters_snapshot:
        try:
            if not loop.is_closed():
                loop.call_soon_threadsafe(evt.set)
        except RuntimeError:
            pass
    return True


def _relay_bind_peer_tl_id_cas(
    tl_id: str,
    peer_run: _RelayPeerRunState,
    *,
    require_unbound_run: bool = False,
) -> bool:
    """Atomically bind `tl_id` to a live peer run via strict CAS and wake pending routing waiters."""
    waiters_snapshot: list[tuple[asyncio.AbstractEventLoop, asyncio.Event]] = []
    with _RELAY_REGISTRY_LOCK:
        if tl_id not in _RELAY_ISSUED_TL_IDS:
            return False
        rid = peer_run.run_id
        if _RELAY_PEER_RUNS.get(rid) is not peer_run:
            return False
        if _RELAY_TL_TO_RUN.get(tl_id) is not None:
            return False
        if require_unbound_run and bool(_RELAY_RUN_TO_TL.get(rid)):
            return False
        _RELAY_TL_TO_RUN[tl_id] = rid
        _RELAY_RUN_TO_TL.setdefault(rid, set()).add(tl_id)
        waiters_snapshot = list(_RELAY_PQ_NOTIFY_WAITERS)
    for loop, evt in waiters_snapshot:
        try:
            if not loop.is_closed():
                loop.call_soon_threadsafe(evt.set)
        except RuntimeError:
            pass
    return True


def _relay_evict_run_locked(rid: str) -> None:
    """Evict `rid` from active local Relay tables and release its bound `_ve_tl_id` entries under `_RELAY_REGISTRY_LOCK`."""
    _RELAY_ACTIVE_RUNS.pop(rid, None)
    _RELAY_ACTIVE_ACTORS.pop(rid, None)
    bound_tids = _RELAY_RUN_TO_TL.pop(rid, None)
    if bound_tids:
        for tid in bound_tids:
            _RELAY_TL_TO_RUN.pop(tid, None)
            _RELAY_ISSUED_TL_IDS.discard(tid)
    if not _RELAY_ACTIVE_RUNS and not _RELAY_PEER_RUNS:
        _RELAY_ISSUED_TL_IDS.clear()


def _relay_evict_peer_run_locked(rid: str) -> None:
    """Evict `rid` from peer Relay tables and release its bound `_ve_tl_id` entries under `_RELAY_REGISTRY_LOCK`."""
    _RELAY_PEER_RUNS.pop(rid, None)
    bound_tids = _RELAY_RUN_TO_TL.pop(rid, None)
    if bound_tids:
        for tid in bound_tids:
            _RELAY_TL_TO_RUN.pop(tid, None)
            _RELAY_ISSUED_TL_IDS.discard(tid)
    if not _RELAY_ACTIVE_RUNS and not _RELAY_PEER_RUNS:
        _RELAY_ISSUED_TL_IDS.clear()


def _relay_active_run() -> RobinRunStateProtocol | None:
    with _RELAY_REGISTRY_LOCK:
        run_id = _RELAY_ACTIVE_RUN_ID
        if run_id:
            run = _m_ve_gemini_common_models._ROBIN_ACTIVE_RUNS.get(run_id)
            actor = _RELAY_ACTIVE_ACTORS.get(run_id)
            if _relay_is_run_live(run, actor):
                return run
        for rid in reversed(list(_RELAY_ACTIVE_RUNS.keys())):
            cand = _RELAY_ACTIVE_RUNS.get(rid)
            cand_actor = _RELAY_ACTIVE_ACTORS.get(rid)
            if _relay_is_run_live(cand, cand_actor):
                return cand
            _relay_evict_run_locked(rid)
    return None


def _relay_active_actor() -> RobinRunActorProtocol | None:
    with _RELAY_REGISTRY_LOCK:
        run_id = _RELAY_ACTIVE_RUN_ID
        if run_id:
            run = _m_ve_gemini_common_models._ROBIN_ACTIVE_RUNS.get(run_id)
            actor = _RELAY_ACTIVE_ACTOR
            if _relay_is_run_live(run, actor):
                if actor is not None and actor.run is run:
                    return actor
                return None
        for rid in reversed(list(_RELAY_ACTIVE_RUNS.keys())):
            cand = _RELAY_ACTIVE_RUNS.get(rid)
            cand_actor = _RELAY_ACTIVE_ACTORS.get(rid)
            if _relay_is_run_live(cand, cand_actor):
                if cand_actor is not None and cand_actor.run is cand:
                    return cand_actor
            else:
                _relay_evict_run_locked(rid)
    return None


def _relay_live_actors() -> list[
    tuple[
        _m_ve_gemini_robin_projectors._RobinRunState,
        RobinRunActorProtocol,
    ]
]:
    """Return all live `(run, actor)` pairs registered for Relay MCP, oldest-to-newest."""
    out: list[
        tuple[
            _m_ve_gemini_robin_projectors._RobinRunState,
            RobinRunActorProtocol,
        ]
    ] = []
    waiters_snapshot: list[tuple[asyncio.AbstractEventLoop, asyncio.Event]] = []
    evicted_any = False
    with _RELAY_REGISTRY_LOCK:
        for rid in list(_RELAY_ACTIVE_RUNS.keys()):
            run = _RELAY_ACTIVE_RUNS.get(rid)
            actor = _RELAY_ACTIVE_ACTORS.get(rid)
            if not _relay_is_run_live(run, actor):
                _relay_evict_run_locked(rid)
                evicted_any = True
                continue
            if actor is not None and run is not None and actor.run is run:
                out.append((run, actor))
        if evicted_any:
            waiters_snapshot = list(_RELAY_PQ_NOTIFY_WAITERS)
    for loop, evt in waiters_snapshot:
        try:
            if not loop.is_closed():
                loop.call_soon_threadsafe(evt.set)
        except RuntimeError:
            pass
    return out


def _relay_bind_active_run(
    run: _m_ve_gemini_robin_projectors._RobinRunState,
    actor: RobinRunActorProtocol | None = None,
) -> None:
    """Register a live turn in the Relay MCP routing table and mark it most-recent."""
    global _RELAY_ACTIVE_RUN_ID, _RELAY_ACTIVE_ACTOR
    waiters_snapshot: list[tuple[asyncio.AbstractEventLoop, asyncio.Event]] = []
    with _RELAY_REGISTRY_LOCK:
        if run.run_id in _RELAY_PEER_RUNS:
            _relay_evict_peer_run_locked(run.run_id)
            _RELAY_PQ_ANNOUNCEMENTS[:] = [
                ann for ann in _RELAY_PQ_ANNOUNCEMENTS if ann.run_id != run.run_id
            ]
        _RELAY_ACTIVE_RUNS.pop(run.run_id, None)
        _RELAY_ACTIVE_RUNS[run.run_id] = run
        if actor is not None:
            _RELAY_ACTIVE_ACTORS[run.run_id] = actor
        elif run.run_id not in _RELAY_ACTIVE_ACTORS:
            _RELAY_ACTIVE_ACTORS.pop(run.run_id, None)
        _RELAY_ACTIVE_RUN_ID = run.run_id
        if (
            actor is not None
            or _RELAY_ACTIVE_ACTOR is None
            or _RELAY_ACTIVE_ACTOR.run is not run
        ):
            _RELAY_ACTIVE_ACTOR = actor
        if actor is not None:
            waiters_snapshot = list(_RELAY_PQ_NOTIFY_WAITERS)
    for loop, evt in waiters_snapshot:
        try:
            if not loop.is_closed():
                loop.call_soon_threadsafe(evt.set)
        except RuntimeError:
            pass


def _relay_clear_active_run(
    run: RobinRunStateProtocol | None = None,
) -> None:
    global _RELAY_ACTIVE_RUN_ID, _RELAY_ACTIVE_ACTOR, _RELAY_TL_LAST_NS
    waiters_snapshot: list[tuple[asyncio.AbstractEventLoop, asyncio.Event]]
    with _RELAY_REGISTRY_LOCK:
        if run is None:
            _RELAY_ACTIVE_RUNS.clear()
            _RELAY_ACTIVE_ACTORS.clear()
            _RELAY_PEER_RUNS.clear()
            _RELAY_PQ_ANNOUNCEMENTS.clear()
            _RELAY_ISSUED_TL_IDS.clear()
            _RELAY_TL_TO_RUN.clear()
            _RELAY_RUN_TO_TL.clear()
            _RELAY_TL_LAST_NS = 0
            _RELAY_ACTIVE_RUN_ID = ""
            _RELAY_ACTIVE_ACTOR = None
        else:
            rid = run.run_id
            _relay_evict_run_locked(rid)
            _RELAY_PQ_ANNOUNCEMENTS[:] = [
                ann for ann in _RELAY_PQ_ANNOUNCEMENTS if ann.run_id != rid
            ]
            if rid == _RELAY_ACTIVE_RUN_ID:
                _RELAY_ACTIVE_RUN_ID = ""
                _RELAY_ACTIVE_ACTOR = None
                for rem_id in reversed(list(_RELAY_ACTIVE_RUNS.keys())):
                    rem_run = _RELAY_ACTIVE_RUNS.get(rem_id)
                    rem_actor = _RELAY_ACTIVE_ACTORS.get(rem_id)
                    if _relay_is_run_live(rem_run, rem_actor):
                        _RELAY_ACTIVE_RUN_ID = rem_id
                        _RELAY_ACTIVE_ACTOR = (
                            rem_actor
                            if rem_actor is not None and rem_actor.run is rem_run
                            else None
                        )
                        break
                    _relay_evict_run_locked(rem_id)
        waiters_snapshot = list(_RELAY_PQ_NOTIFY_WAITERS)
    for loop, evt in waiters_snapshot:
        try:
            if not loop.is_closed():
                loop.call_soon_threadsafe(evt.set)
        except RuntimeError:
            pass


def _relay_record_pq_announcement(
    run_id: str, *, tool_name: str = "", call_id: str = ""
) -> None:
    """Record a ProcessQuery custom-MCP tool announcement and wake pending routers."""
    if not run_id:
        return
    now = time.monotonic()
    waiters_snapshot: list[tuple[asyncio.AbstractEventLoop, asyncio.Event]]
    with _RELAY_REGISTRY_LOCK:
        _RELAY_PQ_ANNOUNCEMENTS[:] = [
            ann
            for ann in _RELAY_PQ_ANNOUNCEMENTS
            if not ann.claimed and ann.expires_monotonic > now
        ]
        _RELAY_PQ_ANNOUNCEMENTS.append(
            _RelayPqAnnouncement(
                run_id=run_id,
                tool_name=str(tool_name or "").strip(),
                call_id=str(call_id or "").strip(),
                created_monotonic=now,
                expires_monotonic=now
                + _m_ve_core_config._RELAY_PQ_ANNOUNCE_TTL_SECONDS,
            )
        )
        waiters_snapshot = list(_RELAY_PQ_NOTIFY_WAITERS)
    for loop, evt in waiters_snapshot:
        try:
            if not loop.is_closed():
                loop.call_soon_threadsafe(evt.set)
        except RuntimeError:
            pass


def _relay_retire_pq_announcements(run_id: str, *, call_id: str = "") -> int:
    """Precisely retire PQ announcements for `run_id` (optionally scoped to `call_id`)."""
    rid = str(run_id or "").strip()
    cid = str(call_id or "").strip()
    if not rid:
        return 0
    waiters_snapshot: list[tuple[asyncio.AbstractEventLoop, asyncio.Event]] = []
    removed = 0
    with _RELAY_REGISTRY_LOCK:
        kept: list[_RelayPqAnnouncement] = []
        for ann in _RELAY_PQ_ANNOUNCEMENTS:
            if ann.run_id == rid and (not cid or ann.call_id == cid):
                removed += 1
                continue
            kept.append(ann)
        if removed:
            _RELAY_PQ_ANNOUNCEMENTS[:] = kept
            waiters_snapshot = list(_RELAY_PQ_NOTIFY_WAITERS)
    for loop, evt in waiters_snapshot:
        try:
            if not loop.is_closed():
                loop.call_soon_threadsafe(evt.set)
        except RuntimeError:
            pass
    return removed


def _relay_claim_pq_announcement(
    tool_name: str,
    wire_call_id: str,
    candidate_run_ids: set[str],
    *,
    conflict_run_ids: set[str] | None = None,
) -> tuple[str, str] | None:
    """Claim the best matching unclaimed PQ announcement among `candidate_run_ids`."""
    now = time.monotonic()
    tname = str(tool_name or "").strip()
    wid = str(wire_call_id or "").strip()
    with _RELAY_REGISTRY_LOCK:
        _RELAY_PQ_ANNOUNCEMENTS[:] = [
            ann
            for ann in _RELAY_PQ_ANNOUNCEMENTS
            if not ann.claimed and ann.expires_monotonic > now
        ]
        if wid:
            for ann in _RELAY_PQ_ANNOUNCEMENTS:
                if ann.call_id == wid and ann.run_id in candidate_run_ids:
                    ann.claimed = True
                    _RELAY_PQ_ANNOUNCEMENTS.remove(ann)
                    return ann.run_id, "pq_wire_id"
            # When the caller carries an explicit `wire_call_id`, never downgrade to
            # tool-name or generic display matching on another session's announcement.
            return None
        matching_named = (
            [
                ann
                for ann in _RELAY_PQ_ANNOUNCEMENTS
                if ann.tool_name == tname and ann.run_id in candidate_run_ids
            ]
            if tname
            else []
        )
        matching_generic = [
            ann
            for ann in _RELAY_PQ_ANNOUNCEMENTS
            if not ann.tool_name and ann.run_id in candidate_run_ids
        ]
        distinct_runs = {ann.run_id for ann in matching_named} | {
            ann.run_id for ann in matching_generic
        }
        ext_conflict_ids = (
            conflict_run_ids - candidate_run_ids if conflict_run_ids else set()
        )
        if distinct_runs and ext_conflict_ids:
            for ann in _RELAY_PQ_ANNOUNCEMENTS:
                if ann.run_id in ext_conflict_ids and (
                    (tname and ann.tool_name == tname) or not ann.tool_name
                ):
                    return "", "ambiguous"
        if len(distinct_runs) > 1:
            barrier_cap = now + _m_ve_core_config._RELAY_PQ_CONFLICT_BARRIER_SECONDS
            for ann in (*matching_named, *matching_generic):
                ann.conflict_barrier = True
                ann.expires_monotonic = min(ann.expires_monotonic, barrier_cap)
            return "", "ambiguous"
        if len(distinct_runs) == 1:
            claimable_named = [
                ann for ann in matching_named if not ann.conflict_barrier
            ]
            if claimable_named:
                chosen = claimable_named[0]
                chosen.claimed = True
                _RELAY_PQ_ANNOUNCEMENTS.remove(chosen)
                return chosen.run_id, "pq_tool_name"
            claimable_generic = [
                ann for ann in matching_generic if not ann.conflict_barrier
            ]
            if claimable_generic:
                chosen = claimable_generic[0]
                chosen.claimed = True
                _RELAY_PQ_ANNOUNCEMENTS.remove(chosen)
                return chosen.run_id, "pq_mcp_display"
            return "", "ambiguous"
    return None


def _relay_clear_session_runs(
    *,
    session_key: str = "",
    boot_key: str = "",
    full_key: str = "",
    conv_id: str = "",
) -> int:
    """Clear all registered Relay runs belonging to the given session identifiers."""
    with _RELAY_REGISTRY_LOCK:
        matching = [
            r
            for r in list(_RELAY_ACTIVE_RUNS.values())
            if (session_key and r.session_key == session_key)
            or (boot_key and r.boot_key == boot_key)
            or (full_key and r.full_key == full_key)
            or (
                conv_id
                and (r.conversation_id == conv_id or r.parent_conv_id == conv_id)
            )
        ]
    for r in matching:
        _relay_clear_active_run(r)
    return len(matching)


def _relay_merged_tool_catalog() -> list[dict[str, Any]]:
    """Return the deduplicated union of MCP tool catalogs across all live local and peer Relay runs."""
    live_runs: list[_m_ve_gemini_robin_projectors._RobinRunState] = []
    live_peer_runs: list[_RelayPeerRunState] = []
    with _RELAY_REGISTRY_LOCK:
        for rid in reversed(list(_RELAY_ACTIVE_RUNS.keys())):
            r = _RELAY_ACTIVE_RUNS.get(rid)
            a = _RELAY_ACTIVE_ACTORS.get(rid)
            if _relay_is_run_live(r, a) and r is not None:
                live_runs.append(r)
            else:
                _relay_evict_run_locked(rid)
        live_peer_runs = list(_RELAY_PEER_RUNS.values())
    if not live_runs and not live_peer_runs:
        active = _relay_active_run()
        return _relay_mcp_tool_catalog(active.tool_ledger) if active is not None else []
    merged: list[dict[str, Any]] = []
    seen_names: set[str] = set()
    for r in live_runs:
        for item in _relay_mcp_tool_catalog(r.tool_ledger):
            name = str(item.get("name") or "").strip()
            if name and name not in seen_names:
                seen_names.add(name)
                merged.append(item)
    for peer_r in live_peer_runs:
        for item in peer_r.mcp_tools:
            name = str(item.get("name") or "").strip()
            if name and name not in seen_names:
                seen_names.add(name)
                merged.append(dict(item))
    return merged


async def _relay_resolve_target_unified(
    tool_name: str,
    tool_args: Mapping[str, object],
    wire_call_id: str,
    abort_evt: asyncio.Event | None,
    *,
    tl_id: object = None,
) -> _RelayRouteResolution:
    """Resolve which live local `(run, actor)` or peer run owns an incoming Relay MCP `tools/call`."""
    route_t0 = time.monotonic()

    @dataclass
    class _Cand:
        run_id: str
        kind: Literal["local", "peer"]
        local_run: _m_ve_gemini_robin_projectors._RobinRunState | None
        local_actor: RobinRunActorProtocol | None
        peer_run: _RelayPeerRunState | None
        tool_names: frozenset[str]

    def _matches_tool(cand: _Cand) -> bool:
        if cand.kind == "local":
            return (
                tool_name in ("command_status", "list_mcp")
                or tool_name in cand.tool_names
            )
        return tool_name in cand.tool_names

    def _snapshot_candidate_states(
        cand_ids_list: list[str],
    ) -> list[dict[str, object]]:
        states: list[dict[str, object]] = []
        with _RELAY_REGISTRY_LOCK:
            for cid in cand_ids_list:
                r_c = _RELAY_ACTIVE_RUNS.get(cid)
                a_c = _RELAY_ACTIVE_ACTORS.get(cid)
                if r_c is not None:
                    dec_c = getattr(a_c, "decoder", None) if a_c is not None else None
                    pend_ert = getattr(dec_c, "pending_tool_calls", None)
                    pending_ert_cnt = (
                        sum(
                            1
                            for tc in pend_ert
                            if not (
                                isinstance(tc, dict)
                                and str(tc.get("_source") or "ert") == "relay"
                            )
                        )
                        if isinstance(pend_ert, list)
                        else 0
                    )
                    pending_relay_cnt = sum(
                        1
                        for inv in r_c.tool_ledger.invocations.values()
                        if inv.source == "relay"
                        and inv.status not in ("REPORTED", "CANCELLED")
                    )
                    states.append(
                        {
                            "run_id": cid,
                            "kind": "local",
                            "execution_state": str(r_c.execution_state or ""),
                            "pending_relay": pending_relay_cnt,
                            "pending_ert": pending_ert_cnt,
                        }
                    )
                    continue
                p_c = _RELAY_PEER_RUNS.get(cid)
                if p_c is not None:
                    states.append(
                        {
                            "run_id": cid,
                            "kind": "peer",
                            "peer_id": p_c.peer_id,
                        }
                    )
        return states

    def _emit_route_done(
        cand: _Cand | None,
        reason: str,
        *,
        cand_ids_snap: list[str] | None = None,
    ) -> _RelayRouteResolution:
        elapsed = (time.monotonic() - route_t0) * 1000.0
        if (
            cand is not None
            and cand.kind == "local"
            and cand.local_run is not None
            and cand.local_actor is not None
        ):
            r_obj = cand.local_run
            a_obj = cand.local_actor
            _m_ve_gemini_common_flight_recorder._emit_tool_call_event(
                str(r_obj.client_session_id or r_obj.session_key or r_obj.run_id),
                phase="relay_route_resolved",
                run=r_obj,
                decoder=getattr(a_obj, "decoder", None),
                wire_call_id=wire_call_id,
                tool_name=tool_name,
                source="relay",
                wait_owner="LOCAL_RELAY_ROUTING",
                elapsed_ms=elapsed,
                timeout_budget_ms=_m_ve_core_config._RELAY_PQ_WAIT_SECONDS * 1000.0,
                outcome=reason,
            )
            return _RelayRouteResolution("local", r_obj, a_obj, None, reason)
        if cand is not None and cand.kind == "peer" and cand.peer_run is not None:
            p_obj = cand.peer_run
            _m_ve_gemini_common_flight_recorder._emit_tool_call_event(
                str(p_obj.session_id or p_obj.run_id),
                phase="relay_route_resolved",
                wire_call_id=wire_call_id,
                tool_name=tool_name,
                source="relay",
                wait_owner="LOCAL_RELAY_ROUTING",
                elapsed_ms=elapsed,
                timeout_budget_ms=_m_ve_core_config._RELAY_PQ_WAIT_SECONDS * 1000.0,
                outcome=reason,
                extra={"peer_id": p_obj.peer_id, "peer_run_id": p_obj.run_id},
            )
            return _RelayRouteResolution("peer", None, None, p_obj, reason)
        cand_list = list(cand_ids_snap or [])
        with _RELAY_REGISTRY_LOCK:
            ann_snap = [
                {
                    "run_id": ann.run_id,
                    "tool_name": ann.tool_name,
                    "conflict_barrier": ann.conflict_barrier,
                }
                for ann in _RELAY_PQ_ANNOUNCEMENTS
                if not ann.claimed
            ]
        _m_ve_gemini_common_flight_recorder._emit_tool_call_event(
            "relay",
            phase="relay_route_failed",
            wire_call_id=wire_call_id,
            tool_name=tool_name,
            source="relay",
            wait_owner=(
                "CLIENT_ABORT_OR_DISCONNECT"
                if reason == "aborted"
                else "LOCAL_RELAY_ROUTING"
            ),
            elapsed_ms=elapsed,
            timeout_budget_ms=_m_ve_core_config._RELAY_PQ_WAIT_SECONDS * 1000.0,
            outcome=reason,
            error_class=reason,
            extra={
                "candidate_run_ids": cand_list,
                "candidate_states": _snapshot_candidate_states(cand_list),
                "pq_announcements": ann_snap,
            },
        )
        return _RelayRouteResolution("none", None, None, None, reason)

    def _has_bound_fk_conflict(
        bound_cand: _Cand,
        live_cands: list[_Cand],
    ) -> bool:
        local_pairs = [
            (c.local_run, c.local_actor)
            for c in live_cands
            if c.kind == "local"
            and c.local_run is not None
            and c.local_actor is not None
        ]
        if tool_name == "command_status":
            if bound_cand.kind != "local" or bound_cand.local_run is None:
                return True
            cmd_id_fk = str(
                tool_args.get("CommandId") or tool_args.get("command_id") or ""
            ).strip()
            if cmd_id_fk:
                if any(
                    r.run_id != bound_cand.run_id
                    and r.tool_ledger.has_exact_background_command_id(
                        cmd_id_fk, source="relay"
                    )
                    for r, _ in local_pairs
                ):
                    return True
                if len(local_pairs) > 1 and not (
                    bound_cand.local_run.tool_ledger.has_exact_background_command_id(
                        cmd_id_fk, source="relay"
                    )
                ):
                    return True
        if tool_name in ("job_output", "job_kill"):
            raw_jid_fk = tool_args.get("job_id") or tool_args.get("jobId")
            jid_fk = raw_jid_fk.strip() if isinstance(raw_jid_fk, str) else ""
            if jid_fk and any(
                r.run_id != bound_cand.run_id and r.tool_ledger.has_exact_job_id(jid_fk)
                for r, _ in local_pairs
            ):
                return True
        if wire_call_id:
            if any(
                r.run_id != bound_cand.run_id
                and wire_call_id in a.decoder.announced_client_tool_ids
                for r, a in local_pairs
            ):
                return True
            now_fk = time.monotonic()
            with _RELAY_REGISTRY_LOCK:
                if any(
                    not ann.claimed
                    and ann.expires_monotonic > now_fk
                    and ann.call_id == wire_call_id
                    and ann.run_id != bound_cand.run_id
                    for ann in _RELAY_PQ_ANNOUNCEMENTS
                ):
                    return True
        return False

    def _wake_waiters(
        waiters_snap: list[tuple[asyncio.AbstractEventLoop, asyncio.Event]],
    ) -> None:
        for loop_w, evt_w in waiters_snap:
            try:
                if not loop_w.is_closed():
                    loop_w.call_soon_threadsafe(evt_w.set)
            except RuntimeError:
                pass

    def _snapshot_live_and_pending() -> tuple[
        list[_Cand],
        list[_m_ve_gemini_robin_projectors._RobinRunState],
        list[_m_ve_gemini_robin_projectors._RobinRunState],
    ]:
        live_out: list[_Cand] = []
        pre_runs: list[_m_ve_gemini_robin_projectors._RobinRunState] = []
        waiters_snapshot: list[tuple[asyncio.AbstractEventLoop, asyncio.Event]] = []
        evicted_any = False
        with _RELAY_REGISTRY_LOCK:
            for rid in list(_RELAY_ACTIVE_RUNS.keys()):
                run_i = _RELAY_ACTIVE_RUNS.get(rid)
                actor_i = _RELAY_ACTIVE_ACTORS.get(rid)
                if actor_i is not None and run_i is not None and actor_i.run is run_i:
                    if not _relay_is_run_live(run_i, actor_i):
                        _relay_evict_run_locked(rid)
                        evicted_any = True
                        continue
                    live_out.append(
                        _Cand(
                            run_id=run_i.run_id,
                            kind="local",
                            local_run=run_i,
                            local_actor=actor_i,
                            peer_run=None,
                            tool_names=frozenset(run_i.tool_ledger.local_tool_names),
                        )
                    )
                else:
                    if not _relay_is_run_live(run_i, None):
                        _relay_evict_run_locked(rid)
                        evicted_any = True
                        continue
                    if run_i is not None:
                        pre_runs.append(run_i)
            for peer_r in list(_RELAY_PEER_RUNS.values()):
                live_out.append(
                    _Cand(
                        run_id=peer_r.run_id,
                        kind="peer",
                        local_run=None,
                        local_actor=None,
                        peer_run=peer_r,
                        tool_names=peer_r.tool_names,
                    )
                )
            tool_pre_runs = [
                r
                for r in pre_runs
                if tool_name in ("command_status", "list_mcp")
                or tool_name in r.tool_ledger.local_tool_names
            ]
            if evicted_any:
                waiters_snapshot = list(_RELAY_PQ_NOTIFY_WAITERS)
        if waiters_snapshot:
            _wake_waiters(waiters_snapshot)
        return live_out, pre_runs, tool_pre_runs

    def _classify_tl_id_locked(
        tid: str,
    ) -> tuple[
        str,
        _Cand | None,
        list[tuple[asyncio.AbstractEventLoop, asyncio.Event]],
    ]:
        bound_rid = _RELAY_TL_TO_RUN.get(tid)
        if bound_rid is not None:
            r_b = _RELAY_ACTIVE_RUNS.get(bound_rid)
            a_b = _RELAY_ACTIVE_ACTORS.get(bound_rid)
            if (
                r_b is not None
                and a_b is not None
                and a_b.run is r_b
                and _relay_is_run_live(r_b, a_b)
            ):
                return (
                    "bound",
                    _Cand(
                        run_id=r_b.run_id,
                        kind="local",
                        local_run=r_b,
                        local_actor=a_b,
                        peer_run=None,
                        tool_names=frozenset(r_b.tool_ledger.local_tool_names),
                    ),
                    [],
                )
            p_b = _RELAY_PEER_RUNS.get(bound_rid)
            if p_b is not None:
                return (
                    "bound",
                    _Cand(
                        run_id=p_b.run_id,
                        kind="peer",
                        local_run=None,
                        local_actor=None,
                        peer_run=p_b,
                        tool_names=p_b.tool_names,
                    ),
                    [],
                )
            a_check = a_b if (a_b is not None and a_b.run is r_b) else None
            if r_b is None or not _relay_is_run_live(r_b, a_check):
                _relay_evict_run_locked(bound_rid)
                _RELAY_TL_TO_RUN.pop(tid, None)
                _RELAY_ISSUED_TL_IDS.discard(tid)
                return "invalid", None, list(_RELAY_PQ_NOTIFY_WAITERS)
            _RELAY_TL_TO_RUN.pop(tid, None)
            _RELAY_ISSUED_TL_IDS.discard(tid)
            tids_b = _RELAY_RUN_TO_TL.get(bound_rid)
            if tids_b is not None:
                tids_b.discard(tid)
                if not tids_b:
                    _RELAY_RUN_TO_TL.pop(bound_rid, None)
            return "invalid", None, []
        if tid in _RELAY_ISSUED_TL_IDS:
            return "unbound", None, []
        return "invalid", None, []

    def _resolve_bound_tl(
        tid: str,
        cand_b: _Cand,
        *,
        claim_pq: bool = True,
    ) -> _RelayRouteResolution:
        live_b, _, _ = _snapshot_live_and_pending()
        still_live = any(
            (
                cand_b.kind == "local"
                and c.kind == "local"
                and c.local_run is cand_b.local_run
                and c.local_actor is cand_b.local_actor
            )
            or (
                cand_b.kind == "peer"
                and c.kind == "peer"
                and c.peer_run is cand_b.peer_run
            )
            for c in live_b
        )
        if not still_live:
            waiters_b: list[tuple[asyncio.AbstractEventLoop, asyncio.Event]] = []
            with _RELAY_REGISTRY_LOCK:
                rid_b = cand_b.run_id
                if (
                    cand_b.kind == "local"
                    and cand_b.local_run is not None
                    and _RELAY_ACTIVE_RUNS.get(rid_b) is cand_b.local_run
                ):
                    _relay_evict_run_locked(rid_b)
                    waiters_b = list(_RELAY_PQ_NOTIFY_WAITERS)
                elif (
                    cand_b.kind == "peer"
                    and cand_b.peer_run is not None
                    and _RELAY_PEER_RUNS.get(rid_b) is cand_b.peer_run
                ):
                    _relay_evict_peer_run_locked(rid_b)
                    waiters_b = list(_RELAY_PQ_NOTIFY_WAITERS)
                else:
                    _RELAY_TL_TO_RUN.pop(tid, None)
                    _RELAY_ISSUED_TL_IDS.discard(tid)
                    tids_b = _RELAY_RUN_TO_TL.get(rid_b)
                    if tids_b is not None:
                        tids_b.discard(tid)
                        if not tids_b:
                            _RELAY_RUN_TO_TL.pop(rid_b, None)
            if waiters_b:
                _wake_waiters(waiters_b)
            return _emit_route_done(None, "tl_id_invalid")
        if _has_bound_fk_conflict(cand_b, live_b):
            return _emit_route_done(None, "tl_id_conflict")
        if claim_pq:
            _relay_claim_pq_announcement(tool_name, wire_call_id, {cand_b.run_id})
        return _emit_route_done(cand_b, "tl_id_bound")

    def _finalize_tl_bind(
        tid: str,
        target: _Cand,
        learned_reason: str,
        *,
        require_unbound_run: bool,
        claim_pq: bool,
    ) -> _RelayRouteResolution | None:
        bound_ok = False
        if (
            target.kind == "local"
            and target.local_run is not None
            and target.local_actor is not None
        ):
            bound_ok = _relay_bind_tl_id_cas(
                tid,
                target.local_run,
                target.local_actor,
                require_unbound_run=require_unbound_run,
            )
        elif target.kind == "peer" and target.peer_run is not None:
            bound_ok = _relay_bind_peer_tl_id_cas(
                tid,
                target.peer_run,
                require_unbound_run=require_unbound_run,
            )
        if bound_ok:
            if claim_pq:
                _relay_claim_pq_announcement(tool_name, wire_call_id, {target.run_id})
            return _emit_route_done(target, learned_reason)
        with _RELAY_REGISTRY_LOCK:
            st_re, cand_re, waiters_re = _classify_tl_id_locked(tid)
        if waiters_re:
            _wake_waiters(waiters_re)
        if st_re == "invalid":
            return _emit_route_done(None, "tl_id_invalid")
        if st_re == "bound" and cand_re is not None:
            return _resolve_bound_tl(tid, cand_re, claim_pq=claim_pq)
        return None

    _m_ve_gemini_common_flight_recorder._emit_tool_call_event(
        "relay",
        phase="relay_route_start",
        wire_call_id=wire_call_id,
        tool_name=tool_name,
        source="relay",
        wait_owner="LOCAL_RELAY_ROUTING",
        timeout_budget_ms=_m_ve_core_config._RELAY_PQ_WAIT_SECONDS * 1000.0,
    )
    if abort_evt is not None and abort_evt.is_set():
        return _emit_route_done(None, "aborted")

    tl_new = ""
    stale_tl_fallback = False
    prefetched_snap: (
        tuple[
            list[_Cand],
            list[_m_ve_gemini_robin_projectors._RobinRunState],
            list[_m_ve_gemini_robin_projectors._RobinRunState],
        ]
        | None
    ) = None
    if tl_id is not None:
        if (
            not isinstance(tl_id, str)
            or not tl_id.startswith("tl_")
            or len(tl_id) <= 3
            or not (tl_id[3:].isascii() and tl_id[3:].isdigit())
        ):
            return _emit_route_done(None, "tl_id_invalid")
        with _RELAY_REGISTRY_LOCK:
            st_tl, cand_tl, waiters_tl = _classify_tl_id_locked(tl_id)
        if waiters_tl:
            _wake_waiters(waiters_tl)
        if st_tl == "invalid":
            prefetched_snap = _snapshot_live_and_pending()
            if not prefetched_snap[0]:
                return _emit_route_done(None, "tl_id_invalid")
            stale_tl_fallback = True
            tl_new = ""
        elif st_tl == "bound" and cand_tl is not None:
            return _resolve_bound_tl(tl_id, cand_tl, claim_pq=True)
        else:
            tl_new = tl_id

    live, pending_pre_runs, pending_tool_pre_runs = (
        prefetched_snap if prefetched_snap is not None else _snapshot_live_and_pending()
    )
    if not live:
        return _emit_route_done(None, "tl_id_invalid" if stale_tl_fallback else "none")

    if not tl_new:
        if len(live) == 1 and not stale_tl_fallback and not pending_pre_runs:
            return _emit_route_done(live[0], "single_active")

        candidates = [c for c in live if _matches_tool(c)]
        had_named_owner = bool(candidates or pending_tool_pre_runs)
        effective_pending = (
            pending_tool_pre_runs if had_named_owner else pending_pre_runs
        )
        skip_init_routing = False
        if not candidates:
            if pending_tool_pre_runs:
                skip_init_routing = True
            else:
                candidates = live
        by_id = {c.run_id: c for c in candidates}
        cand_ids = set(by_id.keys())

        if not skip_init_routing:
            if len(candidates) == 1 and not stale_tl_fallback and not effective_pending:
                return _emit_route_done(candidates[0], "unique_tool_owner")

            if tool_name == "command_status":
                cmd_id = str(
                    tool_args.get("CommandId") or tool_args.get("command_id") or ""
                ).strip()
                local_cands = [
                    c
                    for c in candidates
                    if c.kind == "local" and c.local_run is not None
                ]
                if cmd_id:
                    exact_matches = [
                        c
                        for c in local_cands
                        if c.local_run is not None
                        and c.local_run.tool_ledger.has_exact_background_command_id(
                            cmd_id, source="relay"
                        )
                    ]
                    if len(exact_matches) == 1:
                        return _emit_route_done(exact_matches[0], "command_id")
                    if len(exact_matches) > 1:
                        return _emit_route_done(
                            None, "ambiguous", cand_ids_snap=sorted(cand_ids)
                        )
                    return _emit_route_done(
                        None, "command_id_not_found", cand_ids_snap=sorted(cand_ids)
                    )
                bg_owners = [
                    c
                    for c in local_cands
                    if c.local_run is not None
                    and any(
                        inv.bg_parent_inv is None
                        and (inv.status == "BACKGROUNDED" or bool(inv.bg_command_id))
                        for inv in c.local_run.tool_ledger._source_candidates("relay")
                    )
                ]
                if len(bg_owners) == 1:
                    return _emit_route_done(bg_owners[0], "command_id")
                if not bg_owners and stale_tl_fallback:
                    return _emit_route_done(
                        None, "tl_id_invalid", cand_ids_snap=sorted(cand_ids)
                    )
                return _emit_route_done(
                    None, "ambiguous", cand_ids_snap=sorted(cand_ids)
                )

            if tool_name in ("job_output", "job_kill"):
                raw_jid = tool_args.get("job_id") or tool_args.get("jobId")
                jid = raw_jid.strip() if isinstance(raw_jid, str) else ""
                if jid:
                    job_matches = [
                        c
                        for c in candidates
                        if c.kind == "local"
                        and c.local_run is not None
                        and c.local_run.tool_ledger.has_exact_job_id(jid)
                    ]
                    if len(job_matches) == 1:
                        return _emit_route_done(job_matches[0], "job_id")
                    if len(job_matches) > 1:
                        return _emit_route_done(
                            None, "ambiguous", cand_ids_snap=sorted(cand_ids)
                        )

            if wire_call_id:
                for c in reversed(candidates):
                    if (
                        c.kind == "local"
                        and c.local_actor is not None
                        and wire_call_id
                        in c.local_actor.decoder.announced_client_tool_ids
                    ):
                        return _emit_route_done(c, "wire_call_id")

            conflict_rids_init = (
                {r.run_id for r in effective_pending}
                if (not wire_call_id and effective_pending)
                else None
            )
            claimed = _relay_claim_pq_announcement(
                tool_name, wire_call_id, cand_ids, conflict_run_ids=conflict_rids_init
            )
            if claimed is not None:
                matched_rid, reason = claimed
                if reason == "ambiguous":
                    return _emit_route_done(
                        None, "ambiguous", cand_ids_snap=sorted(cand_ids)
                    )
                matched_cand = by_id.get(matched_rid)
                if matched_cand is not None:
                    return _emit_route_done(matched_cand, reason)

        loop = asyncio.get_running_loop()
        notify_evt = asyncio.Event()
        entry = (loop, notify_evt)
        with _RELAY_REGISTRY_LOCK:
            _RELAY_PQ_NOTIFY_WAITERS.append(entry)
        try:
            deadline = time.monotonic() + _m_ve_core_config._RELAY_PQ_WAIT_SECONDS
            while True:
                notify_evt.clear()
                if abort_evt is not None and abort_evt.is_set():
                    return _emit_route_done(None, "aborted")
                live_now, pending_pre_runs_now, pending_tool_pre_runs_now = (
                    _snapshot_live_and_pending()
                )
                if not live_now:
                    return _emit_route_done(
                        None, "tl_id_invalid" if stale_tl_fallback else "none"
                    )
                cands_now = [c for c in live_now if _matches_tool(c)]
                had_named_owner_now = bool(cands_now)
                had_named_owner = (
                    had_named_owner
                    or had_named_owner_now
                    or bool(pending_tool_pre_runs_now)
                )
                skip_routing_round = False
                if not cands_now:
                    if had_named_owner and not pending_tool_pre_runs_now:
                        return _emit_route_done(
                            None, "tl_id_invalid" if stale_tl_fallback else "none"
                        )
                    if pending_tool_pre_runs_now:
                        skip_routing_round = True
                    else:
                        cands_now = live_now
                if not skip_routing_round:
                    effective_pending_now = (
                        pending_tool_pre_runs_now
                        if had_named_owner_now
                        else pending_pre_runs_now
                    )
                    by_id = {c.run_id: c for c in cands_now}
                    cand_ids = set(by_id.keys())
                    if tool_name in ("job_output", "job_kill"):
                        raw_jid_w = tool_args.get("job_id") or tool_args.get("jobId")
                        jid_w = raw_jid_w.strip() if isinstance(raw_jid_w, str) else ""
                        if jid_w:
                            job_matches_w = [
                                c
                                for c in cands_now
                                if c.kind == "local"
                                and c.local_run is not None
                                and c.local_run.tool_ledger.has_exact_job_id(jid_w)
                            ]
                            if len(job_matches_w) == 1:
                                return _emit_route_done(job_matches_w[0], "job_id")
                            if len(job_matches_w) > 1:
                                return _emit_route_done(
                                    None, "ambiguous", cand_ids_snap=sorted(cand_ids)
                                )
                    if not wire_call_id:
                        if (
                            len(live_now) == 1
                            and live_now[0].run_id in by_id
                            and not stale_tl_fallback
                            and not pending_pre_runs_now
                        ):
                            return _emit_route_done(live_now[0], "single_active")
                        if (
                            len(cands_now) == 1
                            and not stale_tl_fallback
                            and not effective_pending_now
                        ):
                            return _emit_route_done(cands_now[0], "unique_tool_owner")
                    else:
                        for c in reversed(cands_now):
                            if (
                                c.kind == "local"
                                and c.local_actor is not None
                                and wire_call_id
                                in c.local_actor.decoder.announced_client_tool_ids
                            ):
                                return _emit_route_done(c, "wire_call_id")
                    conflict_rids_now = (
                        {r.run_id for r in effective_pending_now}
                        if (not wire_call_id and effective_pending_now)
                        else None
                    )
                    claimed = _relay_claim_pq_announcement(
                        tool_name,
                        wire_call_id,
                        cand_ids,
                        conflict_run_ids=conflict_rids_now,
                    )
                    if claimed is not None:
                        matched_rid, reason = claimed
                        if reason == "ambiguous":
                            return _emit_route_done(
                                None, "ambiguous", cand_ids_snap=sorted(cand_ids)
                            )
                        matched_cand = by_id.get(matched_rid)
                        if matched_cand is not None:
                            return _emit_route_done(matched_cand, reason)
                remaining = deadline - time.monotonic()
                if remaining <= 0.0:
                    break
                wait_tasks: list[asyncio.Task[object]] = [
                    asyncio.create_task(notify_evt.wait())
                ]
                abort_task: asyncio.Task[object] | None = None
                if abort_evt is not None:
                    abort_task = asyncio.create_task(abort_evt.wait())
                    wait_tasks.append(abort_task)
                try:
                    await asyncio.wait(
                        wait_tasks,
                        timeout=remaining,
                        return_when=asyncio.FIRST_COMPLETED,
                    )
                finally:
                    for t in wait_tasks:
                        if not t.done():
                            t.cancel()
        finally:
            with _RELAY_REGISTRY_LOCK:
                try:
                    _RELAY_PQ_NOTIFY_WAITERS.remove(entry)
                except ValueError:
                    pass

        if abort_evt is not None and abort_evt.is_set():
            return _emit_route_done(None, "aborted")
        return _emit_route_done(
            None,
            "tl_id_invalid" if stale_tl_fallback else "ambiguous_no_announcement",
            cand_ids_snap=sorted(cand_ids),
        )

    candidates = [c for c in live if _matches_tool(c)]
    had_named_owner = bool(candidates or pending_tool_pre_runs)
    skip_init_routing_tl = False
    if not candidates:
        if pending_tool_pre_runs:
            skip_init_routing_tl = True
        else:
            candidates = live
    by_id = {c.run_id: c for c in candidates}
    cand_ids = set(by_id.keys())
    saw_pq_ambiguous = False
    effective_pending = pending_tool_pre_runs if had_named_owner else pending_pre_runs

    if not skip_init_routing_tl:
        if tool_name == "command_status":
            if (
                len(live) == 1
                and live[0].kind == "local"
                and not pending_pre_runs
                and not wire_call_id
            ):
                res_cs_single = _finalize_tl_bind(
                    tl_new,
                    live[0],
                    "tl_id_learned_single",
                    require_unbound_run=True,
                    claim_pq=True,
                )
                if res_cs_single is not None:
                    return res_cs_single
            cmd_id = str(
                tool_args.get("CommandId") or tool_args.get("command_id") or ""
            ).strip()
            local_cands_tl = [
                c for c in candidates if c.kind == "local" and c.local_run is not None
            ]
            if cmd_id:
                exact_matches = [
                    c
                    for c in local_cands_tl
                    if c.local_run is not None
                    and c.local_run.tool_ledger.has_exact_background_command_id(
                        cmd_id, source="relay"
                    )
                ]
                if len(exact_matches) == 1:
                    res_cmd = _finalize_tl_bind(
                        tl_new,
                        exact_matches[0],
                        "tl_id_learned_command_id",
                        require_unbound_run=False,
                        claim_pq=True,
                    )
                    if res_cmd is not None:
                        return res_cmd
                    return _emit_route_done(
                        None, "command_id_not_found", cand_ids_snap=sorted(cand_ids)
                    )
                if len(exact_matches) > 1:
                    return _emit_route_done(
                        None, "ambiguous", cand_ids_snap=sorted(cand_ids)
                    )
                return _emit_route_done(
                    None, "command_id_not_found", cand_ids_snap=sorted(cand_ids)
                )
            bg_owners = [
                c
                for c in local_cands_tl
                if c.local_run is not None
                and any(
                    inv.bg_parent_inv is None
                    and (inv.status == "BACKGROUNDED" or bool(inv.bg_command_id))
                    for inv in c.local_run.tool_ledger._source_candidates("relay")
                )
            ]
            if len(bg_owners) == 1:
                res_bg = _finalize_tl_bind(
                    tl_new,
                    bg_owners[0],
                    "tl_id_learned_command_id",
                    require_unbound_run=False,
                    claim_pq=True,
                )
                if res_bg is not None:
                    return res_bg
            return _emit_route_done(None, "ambiguous", cand_ids_snap=sorted(cand_ids))

        if tool_name in ("job_output", "job_kill"):
            raw_jid = tool_args.get("job_id") or tool_args.get("jobId")
            jid = raw_jid.strip() if isinstance(raw_jid, str) else ""
            if jid:
                job_matches = [
                    c
                    for c in candidates
                    if c.kind == "local"
                    and c.local_run is not None
                    and c.local_run.tool_ledger.has_exact_job_id(jid)
                ]
                if len(job_matches) == 1:
                    res_job = _finalize_tl_bind(
                        tl_new,
                        job_matches[0],
                        "tl_id_learned_job_id",
                        require_unbound_run=False,
                        claim_pq=True,
                    )
                    if res_job is not None:
                        return res_job
                    return _emit_route_done(
                        None, "none", cand_ids_snap=sorted(cand_ids)
                    )
                if len(job_matches) > 1:
                    return _emit_route_done(
                        None, "ambiguous", cand_ids_snap=sorted(cand_ids)
                    )

        if wire_call_id:
            wire_matches = [
                c
                for c in candidates
                if c.kind == "local"
                and c.local_actor is not None
                and wire_call_id in c.local_actor.decoder.announced_client_tool_ids
            ]
            if len(wire_matches) == 1:
                res_w = _finalize_tl_bind(
                    tl_new,
                    wire_matches[0],
                    "tl_id_learned_wire_call_id",
                    require_unbound_run=False,
                    claim_pq=True,
                )
                if res_w is not None:
                    return res_w
                return _emit_route_done(None, "none", cand_ids_snap=sorted(cand_ids))
            if len(wire_matches) > 1:
                return _emit_route_done(
                    None, "ambiguous", cand_ids_snap=sorted(cand_ids)
                )
            claimed_w = _relay_claim_pq_announcement(tool_name, wire_call_id, cand_ids)
            if claimed_w is not None:
                matched_rid, reason = claimed_w
                if reason == "ambiguous":
                    saw_pq_ambiguous = True
                else:
                    matched_cand = by_id.get(matched_rid)
                    if matched_cand is not None:
                        res_pw = _finalize_tl_bind(
                            tl_new,
                            matched_cand,
                            "tl_id_learned_wire_call_id",
                            require_unbound_run=False,
                            claim_pq=False,
                        )
                        if res_pw is not None:
                            return res_pw
                        return _emit_route_done(
                            None, "none", cand_ids_snap=sorted(cand_ids)
                        )
        else:
            if len(live) == 1 and not pending_pre_runs:
                res_s = _finalize_tl_bind(
                    tl_new,
                    live[0],
                    "tl_id_learned_single",
                    require_unbound_run=True,
                    claim_pq=True,
                )
                if res_s is not None:
                    return res_s
            if had_named_owner and len(candidates) == 1 and not effective_pending:
                res_u = _finalize_tl_bind(
                    tl_new,
                    candidates[0],
                    "tl_id_learned_unique_tool",
                    require_unbound_run=True,
                    claim_pq=True,
                )
                if res_u is not None:
                    return res_u
            with _RELAY_REGISTRY_LOCK:
                bound_rids = {rid for rid, tids in _RELAY_RUN_TO_TL.items() if tids}
            unbound_cands = [c for c in candidates if c.run_id not in bound_rids]
            if len(unbound_cands) == 1 and not effective_pending:
                res_ex = _finalize_tl_bind(
                    tl_new,
                    unbound_cands[0],
                    "tl_id_exclusion",
                    require_unbound_run=True,
                    claim_pq=True,
                )
                if res_ex is not None:
                    return res_ex
            elif unbound_cands and (len(unbound_cands) >= 2 or effective_pending):
                unbound_ids = {c.run_id for c in unbound_cands}
                pending_conflict_rids = (
                    {r.run_id for r in effective_pending} if effective_pending else None
                )
                claimed_u = _relay_claim_pq_announcement(
                    tool_name, "", unbound_ids, conflict_run_ids=pending_conflict_rids
                )
                if claimed_u is not None:
                    matched_rid, reason = claimed_u
                    if reason == "ambiguous":
                        saw_pq_ambiguous = True
                    else:
                        matched_cand = by_id.get(matched_rid)
                        if matched_cand is not None:
                            res_pq = _finalize_tl_bind(
                                tl_new,
                                matched_cand,
                                "tl_id_learned_pq",
                                require_unbound_run=True,
                                claim_pq=False,
                            )
                            if res_pq is not None:
                                return res_pq
            elif not unbound_cands and not effective_pending:
                claimed_rl = _relay_claim_pq_announcement(tool_name, "", cand_ids)
                if claimed_rl is not None:
                    matched_rid, reason = claimed_rl
                    if reason == "ambiguous":
                        saw_pq_ambiguous = True
                    else:
                        matched_cand = by_id.get(matched_rid)
                        if matched_cand is not None:
                            res_rl = _finalize_tl_bind(
                                tl_new,
                                matched_cand,
                                "tl_id_learned_pq_relist",
                                require_unbound_run=False,
                                claim_pq=False,
                            )
                            if res_rl is not None:
                                return res_rl

    if tool_name == "command_status":
        return _emit_route_done(None, "ambiguous", cand_ids_snap=sorted(cand_ids))

    loop = asyncio.get_running_loop()
    notify_evt = asyncio.Event()
    entry = (loop, notify_evt)
    with _RELAY_REGISTRY_LOCK:
        _RELAY_PQ_NOTIFY_WAITERS.append(entry)
    try:
        deadline = time.monotonic() + _m_ve_core_config._RELAY_PQ_WAIT_SECONDS
        while True:
            notify_evt.clear()
            if abort_evt is not None and abort_evt.is_set():
                return _emit_route_done(None, "aborted")
            with _RELAY_REGISTRY_LOCK:
                st_p5, cand_p5, waiters_p5 = _classify_tl_id_locked(tl_new)
            if waiters_p5:
                _wake_waiters(waiters_p5)
            if st_p5 == "invalid":
                return _emit_route_done(None, "tl_id_invalid")
            if st_p5 == "bound" and cand_p5 is not None:
                return _resolve_bound_tl(tl_new, cand_p5, claim_pq=True)
            live_now, pending_pre_runs_now, pending_tool_pre_runs_now = (
                _snapshot_live_and_pending()
            )
            if not live_now:
                return _emit_route_done(None, "none")
            cands_now = [c for c in live_now if _matches_tool(c)]
            had_named_owner_now = bool(cands_now)
            had_named_owner = (
                had_named_owner
                or had_named_owner_now
                or bool(pending_tool_pre_runs_now)
            )
            skip_routing_round = False
            if not cands_now:
                if had_named_owner and not pending_tool_pre_runs_now:
                    return _emit_route_done(None, "none")
                if pending_tool_pre_runs_now:
                    skip_routing_round = True
                else:
                    cands_now = live_now
            if not skip_routing_round:
                by_id = {c.run_id: c for c in cands_now}
                cand_ids = set(by_id.keys())
                effective_pending_now = (
                    pending_tool_pre_runs_now
                    if had_named_owner_now
                    else pending_pre_runs_now
                )
                if tool_name in ("job_output", "job_kill"):
                    raw_jid_5 = tool_args.get("job_id") or tool_args.get("jobId")
                    jid_5 = raw_jid_5.strip() if isinstance(raw_jid_5, str) else ""
                    if jid_5:
                        job_matches_5 = [
                            c
                            for c in cands_now
                            if c.kind == "local"
                            and c.local_run is not None
                            and c.local_run.tool_ledger.has_exact_job_id(jid_5)
                        ]
                        if len(job_matches_5) == 1:
                            res_job5 = _finalize_tl_bind(
                                tl_new,
                                job_matches_5[0],
                                "tl_id_learned_job_id",
                                require_unbound_run=False,
                                claim_pq=True,
                            )
                            if res_job5 is not None:
                                return res_job5
                            return _emit_route_done(
                                None, "none", cand_ids_snap=sorted(cand_ids)
                            )
                        if len(job_matches_5) > 1:
                            return _emit_route_done(
                                None, "ambiguous", cand_ids_snap=sorted(cand_ids)
                            )
                if wire_call_id:
                    wire_matches_5 = [
                        c
                        for c in cands_now
                        if c.kind == "local"
                        and c.local_actor is not None
                        and wire_call_id
                        in c.local_actor.decoder.announced_client_tool_ids
                    ]
                    if len(wire_matches_5) == 1:
                        res_w5 = _finalize_tl_bind(
                            tl_new,
                            wire_matches_5[0],
                            "tl_id_learned_wire_call_id",
                            require_unbound_run=False,
                            claim_pq=True,
                        )
                        if res_w5 is not None:
                            return res_w5
                        return _emit_route_done(
                            None, "none", cand_ids_snap=sorted(cand_ids)
                        )
                    if len(wire_matches_5) > 1:
                        return _emit_route_done(
                            None, "ambiguous", cand_ids_snap=sorted(cand_ids)
                        )
                    claimed_w5 = _relay_claim_pq_announcement(
                        tool_name, wire_call_id, cand_ids
                    )
                    if claimed_w5 is not None:
                        matched_rid, reason = claimed_w5
                        if reason == "ambiguous":
                            saw_pq_ambiguous = True
                        else:
                            matched_cand = by_id.get(matched_rid)
                            if matched_cand is not None:
                                res_pw5 = _finalize_tl_bind(
                                    tl_new,
                                    matched_cand,
                                    "tl_id_learned_wire_call_id",
                                    require_unbound_run=False,
                                    claim_pq=False,
                                )
                                if res_pw5 is not None:
                                    return res_pw5
                                return _emit_route_done(
                                    None, "none", cand_ids_snap=sorted(cand_ids)
                                )
                else:
                    if (
                        len(live_now) == 1
                        and live_now[0].run_id in by_id
                        and not pending_pre_runs_now
                    ):
                        res_s5 = _finalize_tl_bind(
                            tl_new,
                            live_now[0],
                            "tl_id_learned_single",
                            require_unbound_run=True,
                            claim_pq=True,
                        )
                        if res_s5 is not None:
                            return res_s5
                    if (
                        had_named_owner_now
                        and len(cands_now) == 1
                        and not effective_pending_now
                    ):
                        res_u5 = _finalize_tl_bind(
                            tl_new,
                            cands_now[0],
                            "tl_id_learned_unique_tool",
                            require_unbound_run=True,
                            claim_pq=True,
                        )
                        if res_u5 is not None:
                            return res_u5
                    with _RELAY_REGISTRY_LOCK:
                        bound_rids_5 = {
                            rid for rid, tids in _RELAY_RUN_TO_TL.items() if tids
                        }
                    unbound_now = [c for c in cands_now if c.run_id not in bound_rids_5]
                    if len(unbound_now) == 1 and not effective_pending_now:
                        res_ex5 = _finalize_tl_bind(
                            tl_new,
                            unbound_now[0],
                            "tl_id_exclusion",
                            require_unbound_run=True,
                            claim_pq=True,
                        )
                        if res_ex5 is not None:
                            return res_ex5
                    elif unbound_now and (
                        len(unbound_now) >= 2 or effective_pending_now
                    ):
                        unbound_ids_5 = {c.run_id for c in unbound_now}
                        pending_conflict_rids_5 = (
                            {r.run_id for r in effective_pending_now}
                            if effective_pending_now
                            else None
                        )
                        claimed_u5 = _relay_claim_pq_announcement(
                            tool_name,
                            "",
                            unbound_ids_5,
                            conflict_run_ids=pending_conflict_rids_5,
                        )
                        if claimed_u5 is not None:
                            matched_rid, reason = claimed_u5
                            if reason == "ambiguous":
                                saw_pq_ambiguous = True
                            else:
                                matched_cand = by_id.get(matched_rid)
                                if matched_cand is not None:
                                    res_pq5 = _finalize_tl_bind(
                                        tl_new,
                                        matched_cand,
                                        "tl_id_learned_pq",
                                        require_unbound_run=True,
                                        claim_pq=False,
                                    )
                                    if res_pq5 is not None:
                                        return res_pq5
                    elif not unbound_now and not effective_pending_now:
                        claimed_rl5 = _relay_claim_pq_announcement(
                            tool_name, "", cand_ids
                        )
                        if claimed_rl5 is not None:
                            matched_rid, reason = claimed_rl5
                            if reason == "ambiguous":
                                saw_pq_ambiguous = True
                            else:
                                matched_cand = by_id.get(matched_rid)
                                if matched_cand is not None:
                                    res_rl5 = _finalize_tl_bind(
                                        tl_new,
                                        matched_cand,
                                        "tl_id_learned_pq_relist",
                                        require_unbound_run=False,
                                        claim_pq=False,
                                    )
                                    if res_rl5 is not None:
                                        return res_rl5
            remaining = deadline - time.monotonic()
            if remaining <= 0.0:
                break
            wait_tasks_tl: list[asyncio.Task[object]] = [
                asyncio.create_task(notify_evt.wait())
            ]
            abort_task_tl: asyncio.Task[object] | None = None
            if abort_evt is not None:
                abort_task_tl = asyncio.create_task(abort_evt.wait())
                wait_tasks_tl.append(abort_task_tl)
            try:
                await asyncio.wait(
                    wait_tasks_tl,
                    timeout=remaining,
                    return_when=asyncio.FIRST_COMPLETED,
                )
            finally:
                for t in wait_tasks_tl:
                    if not t.done():
                        t.cancel()
    finally:
        with _RELAY_REGISTRY_LOCK:
            try:
                _RELAY_PQ_NOTIFY_WAITERS.remove(entry)
            except ValueError:
                pass

    if abort_evt is not None and abort_evt.is_set():
        return _emit_route_done(None, "aborted")
    return _emit_route_done(
        None,
        "ambiguous" if saw_pq_ambiguous else "ambiguous_no_announcement",
        cand_ids_snap=sorted(cand_ids),
    )


async def _relay_resolve_target(
    tool_name: str,
    tool_args: dict[str, Any],
    wire_call_id: str,
    abort_evt: asyncio.Event | None,
    *,
    tl_id: object = None,
) -> tuple[
    _m_ve_gemini_robin_projectors._RobinRunState | None,
    RobinRunActorProtocol | None,
    str,
]:
    """Resolve which live local `(run, actor)` owns an incoming Relay MCP `tools/call`."""
    res = await _relay_resolve_target_unified(
        tool_name, tool_args, wire_call_id, abort_evt, tl_id=tl_id
    )
    if res.kind == "local":
        return res.local_run, res.local_actor, res.reason
    return None, None, res.reason


_RELAY_RESOLVE_TARGET_DEFAULT = _relay_resolve_target


def _relay_mcp_tool_catalog(
    ledger: RobinToolLedgerProtocol,
) -> list[dict[str, Any]]:
    """Project the current DSH tool table into a standard MCP tool list."""
    raw_schemas: dict[str, dict[str, Any]] = {}
    for item in ledger.dsh_tools:
        if not isinstance(item, dict):
            continue
        fn = item.get("function") if item.get("type") == "function" else item
        if not isinstance(fn, dict):
            continue
        name = str(fn.get("name") or "").strip()
        if not name or name in raw_schemas:
            continue
        schema = fn.get("parameters") or fn.get("inputSchema")
        raw_schemas[name] = schema if isinstance(schema, dict) else {}
    tools: list[dict[str, Any]] = []
    for item in ledger.normalized_mcp_tools:
        name = str(item.get("name") or "").strip()
        if not name:
            continue
        schema = raw_schemas.get(name) or {}
        if not schema:
            schema = {"type": "object", "properties": {}}
        entry: dict[str, Any] = {
            "name": name,
            "description": str(item.get("description") or ""),
            "inputSchema": dict(schema),
        }
        annotations = item.get("toolAnnotations")
        if isinstance(annotations, dict) and annotations:
            entry["annotations"] = dict(annotations)
        tools.append(entry)
    if any(
        tool["name"] in ("bash", "pwsh", "run_command", "run_code") for tool in tools
    ):
        tools.append(
            {
                "name": "command_status",
                "description": (
                    "Poll a backgrounded command started by this MCP server and return "
                    "its incremental output. Use the command_id from the hand-off."
                ),
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "CommandId": {"type": "string"},
                        "WaitDurationSeconds": {"type": "number"},
                        "OutputCharacterCount": {"type": "integer"},
                    },
                    "required": ["CommandId"],
                },
                "annotations": {
                    "readOnlyHint": True,
                    "destructiveHint": False,
                    "idempotentHint": True,
                    "openWorldHint": False,
                },
            }
        )
    return tools


def _relay_schema_type_ok(value: Any, expected: str) -> bool:
    if expected == "string":
        return isinstance(value, str)
    if expected == "boolean":
        return isinstance(value, bool)
    if expected == "integer":
        return isinstance(value, int) and not isinstance(value, bool)
    if expected == "number":
        return isinstance(value, (int, float)) and not isinstance(value, bool)
    if expected == "array":
        return isinstance(value, (list, tuple))
    if expected == "object":
        return isinstance(value, dict)
    if expected == "null":
        return value is None
    return True


def _relay_validate_schema_value(
    schema: dict[str, Any], value: Any, path: str = "arguments"
) -> str:
    """Recursive JSON Schema validation for MCP tool arguments."""
    if not isinstance(schema, dict):
        return ""
    for comb_key in ("allOf", "anyOf", "oneOf"):
        subschemas = schema.get(comb_key)
        if isinstance(subschemas, (list, tuple)) and subschemas:
            valid_subs = [s for s in subschemas if isinstance(s, dict)]
            if valid_subs:
                results = [
                    _relay_validate_schema_value(s, value, path) for s in valid_subs
                ]
                if comb_key == "allOf":
                    for err in results:
                        if err:
                            return err
                elif comb_key == "anyOf":
                    if all(bool(err) for err in results):
                        return results[0]
                elif comb_key == "oneOf":
                    matched_count = sum(1 for err in results if not err)
                    if matched_count != 1:
                        return (
                            results[0]
                            if matched_count == 0
                            else f"{path} matched multiple oneOf schemas"
                        )
    if "const" in schema and value != schema["const"]:
        return f"{path} must equal {schema['const']!r}"
    enum_vals = schema.get("enum")
    if isinstance(enum_vals, (list, tuple)):
        if not any(
            value == item and type(value) is type(item)
            if isinstance(value, bool) or isinstance(item, bool)
            else value == item
            for item in enum_vals
        ):
            return f"{path} must be one of {list(enum_vals)!r}"
    expected = schema.get("type")
    if isinstance(expected, str):
        if not _relay_schema_type_ok(value, expected):
            return f"argument {path} must be of type {expected}"
    elif isinstance(expected, (list, tuple)) and expected:
        type_names = [str(t) for t in expected if isinstance(t, str)]
        if type_names and not any(_relay_schema_type_ok(value, t) for t in type_names):
            return f"argument {path} must be of type {'|'.join(type_names)}"
    if isinstance(value, str):
        min_len = schema.get("minLength")
        if (
            isinstance(min_len, int)
            and not isinstance(min_len, bool)
            and len(value) < min_len
        ):
            return f"argument {path} length must be >= {min_len}"
        max_len = schema.get("maxLength")
        if (
            isinstance(max_len, int)
            and not isinstance(max_len, bool)
            and len(value) > max_len
        ):
            return f"argument {path} length must be <= {max_len}"
        pattern = schema.get("pattern")
        if isinstance(pattern, str):
            try:
                if re.search(pattern, value) is None:
                    return f"argument {path} does not match pattern {pattern!r}"
            except re.error:
                pass
    elif isinstance(value, (int, float)) and not isinstance(value, bool):
        minimum = schema.get("minimum")
        if (
            isinstance(minimum, (int, float))
            and not isinstance(minimum, bool)
            and value < minimum
        ):
            return f"argument {path} must be >= {minimum}"
        maximum = schema.get("maximum")
        if (
            isinstance(maximum, (int, float))
            and not isinstance(maximum, bool)
            and value > maximum
        ):
            return f"argument {path} must be <= {maximum}"
        excl_min = schema.get("exclusiveMinimum")
        if (
            isinstance(excl_min, (int, float))
            and not isinstance(excl_min, bool)
            and value <= excl_min
        ):
            return f"argument {path} must be > {excl_min}"
        excl_max = schema.get("exclusiveMaximum")
        if (
            isinstance(excl_max, (int, float))
            and not isinstance(excl_max, bool)
            and value >= excl_max
        ):
            return f"argument {path} must be < {excl_max}"
    elif isinstance(value, (list, tuple)):
        min_items = schema.get("minItems")
        if (
            isinstance(min_items, int)
            and not isinstance(min_items, bool)
            and len(value) < min_items
        ):
            return f"argument {path} must have at least {min_items} items"
        max_items = schema.get("maxItems")
        if (
            isinstance(max_items, int)
            and not isinstance(max_items, bool)
            and len(value) > max_items
        ):
            return f"argument {path} must have at most {max_items} items"
        items_schema = schema.get("items")
        if isinstance(items_schema, dict):
            for idx, elem in enumerate(value):
                err = _relay_validate_schema_value(items_schema, elem, f"{path}[{idx}]")
                if err:
                    return err
    elif isinstance(value, dict):
        required = schema.get("required")
        if isinstance(required, (list, tuple)):
            for req_key in required:
                req_name = str(req_key)
                if req_name not in value:
                    return (
                        f"missing required argument: {req_name}"
                        if path == "arguments"
                        else f"missing required argument: {path}.{req_name}"
                    )
        min_props = schema.get("minProperties")
        if (
            isinstance(min_props, int)
            and not isinstance(min_props, bool)
            and len(value) < min_props
        ):
            return f"argument {path} must have at least {min_props} properties"
        max_props = schema.get("maxProperties")
        if (
            isinstance(max_props, int)
            and not isinstance(max_props, bool)
            and len(value) > max_props
        ):
            return f"argument {path} must have at most {max_props} properties"
        props = schema.get("properties")
        props_dict = props if isinstance(props, dict) else {}
        addl = schema.get("additionalProperties", True)
        for key, prop_val in value.items():
            key_str = str(key)
            child_path = key_str if path == "arguments" else f"{path}.{key_str}"
            if key_str in props_dict:
                spec = props_dict[key_str]
                if isinstance(spec, dict):
                    err = _relay_validate_schema_value(spec, prop_val, child_path)
                    if err:
                        return err
            elif addl is False:
                return f"unexpected argument: {child_path}"
            elif isinstance(addl, dict):
                err = _relay_validate_schema_value(addl, prop_val, child_path)
                if err:
                    return err
    return ""


def _relay_validate_tool_args(schema: dict[str, Any], args: Any) -> str:
    """Validate MCP tool `arguments` against the tool's JSON Schema."""
    if not isinstance(args, dict):
        return "arguments must be an object"
    if not isinstance(schema, dict):
        return ""
    return _relay_validate_schema_value(schema, args, "arguments")


def _relay_mcp_tool_result(
    result_dict: dict[str, Any],
    *,
    is_error: bool = False,
    images: Sequence[dict[str, str]] | None = None,
) -> dict[str, Any]:
    image_blocks: list[dict[str, str]] = []
    if images:
        for img in images:
            if not isinstance(img, dict):
                continue
            mime_type = str(img.get("mime_type") or "").strip().lower()
            data_b64 = str(img.get("data_b64") or "").strip()
            if mime_type.startswith("image/") and data_b64:
                image_blocks.append(
                    {
                        "type": "image",
                        "data": data_b64,
                        "mimeType": mime_type,
                    }
                )
    content: list[dict[str, str]] = [
        {
            "type": "text",
            "text": json.dumps(result_dict, ensure_ascii=False),
        }
    ]
    if image_blocks:
        content.extend(image_blocks)
    return {
        "content": content,
        "isError": bool(is_error),
    }


async def _relay_wait_with_abort(
    fut: asyncio.Future[dict[str, Any]],
    abort_evt: asyncio.Event | None,
    max_wait: float | None,
) -> tuple[str, dict[str, Any] | None]:
    """Wait for a Relay answer, an `http_abort`, or the hand-off deadline."""
    abort_task: asyncio.Task[bool] | None = None
    waiters: set[Any] = {fut}
    if abort_evt is not None:
        abort_task = asyncio.create_task(abort_evt.wait())
        waiters.add(abort_task)
    try:
        done, _ = await asyncio.wait(
            waiters, timeout=max_wait, return_when=asyncio.FIRST_COMPLETED
        )
    finally:
        if abort_task is not None and not abort_task.done():
            abort_task.cancel()
    if fut in done and fut.done():
        return "result", fut.result()
    if abort_task is not None and abort_task in done:
        return "abort", None
    return "timeout", None


async def _relay_call_on_actor(
    actor: RobinRunActorProtocol,
    coro: Any,
    *,
    timeout_s: float | None = None,
) -> Any:
    """Run one coroutine on the actor's loop with a bounded timeout, canceling on expiry."""
    eff_timeout = (
        max(0.01, float(timeout_s))
        if timeout_s is not None
        else _m_ve_core_config._RELAY_ACTOR_CALL_TIMEOUT_SECONDS
    )
    loop = getattr(actor, "loop", None)
    try:
        current = asyncio.get_running_loop()
    except RuntimeError:
        current = None
    if loop is None or loop is current:
        return await asyncio.wait_for(coro, timeout=eff_timeout)
    if loop.is_closed():
        if hasattr(coro, "close"):
            coro.close()
        raise asyncio.TimeoutError("actor loop closed")
    try:
        future = asyncio.run_coroutine_threadsafe(coro, loop)
    except RuntimeError as exc:
        if hasattr(coro, "close"):
            coro.close()
        raise asyncio.TimeoutError("actor loop closed") from exc
    try:
        return await asyncio.wait_for(asyncio.wrap_future(future), timeout=eff_timeout)
    except asyncio.TimeoutError:
        future.cancel()
        raise


async def _relay_mcp_tools_call(
    tool_name: str,
    tool_args: dict[str, Any],
    rpc_id: Any,
    *,
    http_id: str,
    connection_id: str,
    abort_evt: asyncio.Event | None,
    route_meta: dict[str, str] | None = None,
) -> tuple[int, dict[str, str], bytes]:
    """Serve one MCP `tools/call`: register the DSH call, then answer its HTTP request."""
    if abort_evt is not None and abort_evt.is_set():
        return _relay_jsonrpc_result(
            rpc_id,
            _relay_mcp_tool_result(
                {"status": "cancelled", "error": "http request aborted"}, is_error=True
            ),
        )
    if isinstance(tool_args, dict):
        tool_args = dict(tool_args)
    tl_id_arg: object = None
    if isinstance(tool_args, dict) and _RELAY_TL_ID_PARAM in tool_args:
        raw_tl = tool_args.pop(_RELAY_TL_ID_PARAM)
        tl_id_arg = "" if raw_tl is None else raw_tl
    peek_wire_id = (
        str(tool_args.get("_ve_wire_call_id") or "")
        if isinstance(tool_args, dict)
        else ""
    )
    args_len = 0
    if isinstance(tool_args, dict):
        try:
            args_len = len(json.dumps(tool_args, ensure_ascii=False, default=str))
        except Exception:
            args_len = 0
    _m_ve_gemini_common_flight_recorder._emit_tool_call_event(
        "relay",
        phase="relay_mcp_received",
        wire_call_id=peek_wire_id,
        tool_name=tool_name,
        source="relay",
        wait_owner="LOCAL_RELAY_ROUTING",
        args_digest=_m_ve_gemini_common_flight_recorder._tool_call_args_digest(
            tool_args if isinstance(tool_args, dict) else {}
        ),
        payload_len=args_len,
    )
    if _relay_resolve_target is not _RELAY_RESOLVE_TARGET_DEFAULT:
        stub_run, stub_actor, stub_reason = await _relay_resolve_target(
            tool_name,
            tool_args if isinstance(tool_args, dict) else {},
            peek_wire_id,
            abort_evt,
            tl_id=tl_id_arg,
        )
        resolution = _RelayRouteResolution(
            kind="local"
            if (stub_run is not None and stub_actor is not None)
            else "none",
            local_run=stub_run,
            local_actor=stub_actor,
            peer_run=None,
            reason=stub_reason,
        )
    else:
        resolution = await _relay_resolve_target_unified(
            tool_name,
            tool_args if isinstance(tool_args, dict) else {},
            peek_wire_id,
            abort_evt,
            tl_id=tl_id_arg,
        )
    run = resolution.local_run
    actor = resolution.local_actor
    peer_run = resolution.peer_run
    routed_by = resolution.reason
    if route_meta is not None:
        route_meta["routed_by"] = str(routed_by or "")
        route_meta["tool"] = str(tool_name or "")
        if resolution.kind == "none":
            with _RELAY_REGISTRY_LOCK:
                peer_count = len(_RELAY_PEER_RUNS)
            route_meta["active_run_count"] = str(len(_relay_live_actors()) + peer_count)
    if routed_by == "aborted" or (abort_evt is not None and abort_evt.is_set()):
        return _relay_jsonrpc_result(
            rpc_id,
            _relay_mcp_tool_result(
                {"status": "cancelled", "error": "http request aborted"}, is_error=True
            ),
        )
    if routed_by == "command_id_not_found":
        cmd_id = (
            str(tool_args.get("CommandId") or tool_args.get("command_id") or "").strip()
            if isinstance(tool_args, dict)
            else ""
        )
        return _relay_jsonrpc_result(
            rpc_id,
            _relay_mcp_tool_result(
                {
                    "command_id": cmd_id,
                    "status": "error",
                    "error": f"No background command found for CommandId={cmd_id!r}.",
                },
                is_error=True,
            ),
        )
    if routed_by in ("tl_id_invalid", "tl_id_conflict"):
        return _relay_jsonrpc_result(
            rpc_id,
            _relay_mcp_tool_result(
                {
                    "status": "error",
                    "error": (
                        f"relay routing rejected ({routed_by}): tool {tool_name!r} "
                        "cannot be dispatched with this _ve_tl_id."
                    ),
                },
                is_error=True,
            ),
        )
    if routed_by in ("ambiguous", "ambiguous_no_announcement"):
        return _relay_jsonrpc_result(
            rpc_id,
            _relay_mcp_tool_result(
                {
                    "status": "error",
                    "error": (
                        f"ambiguous relay routing ({routed_by}): multiple active sessions "
                        f"could own tool {tool_name!r}; retry after a short staggered delay "
                        "or use native client:* tools."
                    ),
                },
                is_error=True,
            ),
        )
    if resolution.kind == "peer" and peer_run is not None:
        if route_meta is not None:
            route_meta["session_id"] = str(peer_run.session_id or "")
        if not isinstance(tool_args, dict):
            return _relay_jsonrpc_error(rpc_id, -32602, "arguments must be an object")
        wire_call_id = str(tool_args.pop("_ve_wire_call_id", "") or "")
        if tool_name == "list_mcp" or tool_name not in peer_run.tool_names:
            avail_names = sorted(peer_run.tool_names)
            if avail_names and tool_name != "list_mcp":
                avail_preview = ", ".join(avail_names[:20])
                err_msg = (
                    f"unknown tool: {tool_name} (not enabled in current turn; "
                    f"available tools: {avail_preview})"
                )
            else:
                err_msg = f"unknown tool: {tool_name}"
            return _relay_jsonrpc_error(rpc_id, -32602, err_msg)
        peer_schema: dict[str, object] = {}
        for item in peer_run.mcp_tools:
            if item.get("name") == tool_name:
                cand_schema = item.get("inputSchema")
                if isinstance(cand_schema, dict):
                    peer_schema = cand_schema
                break
        schema_error = _relay_validate_tool_args(peer_schema, tool_args)
        if schema_error:
            return _relay_jsonrpc_error(rpc_id, -32602, schema_error)
        if abort_evt is not None and abort_evt.is_set():
            return _relay_jsonrpc_result(
                rpc_id,
                _relay_mcp_tool_result(
                    {"status": "cancelled", "error": "http request aborted"},
                    is_error=True,
                ),
            )
        call_token = f"peer_call_{uuid.uuid4().hex[:12]}"
        fut = _relay_open_waiter(call_token)
        if fut is None:
            return _relay_jsonrpc_error(
                rpc_id, -32603, "relay waiter registration failed"
            )
        peer_max_wait = float(_m_ve_core_config.VE_RELAY_TOOL_WAIT_MAX_SECONDS)
        dispatch_timeout = max(
            0.05,
            min(
                float(_m_ve_core_config._RELAY_ACTOR_CALL_TIMEOUT_SECONDS),
                peer_max_wait,
            ),
        )
        try:
            try:

                async def _run_peer_dispatch() -> None:
                    await peer_run.dispatch_cb(
                        call_token,
                        peer_run.run_id,
                        tool_name,
                        tool_args,
                        wire_call_id,
                        routed_by,
                        peer_max_wait,
                    )

                dispatch_task: asyncio.Task[None] = asyncio.create_task(
                    _run_peer_dispatch()
                )
                abort_wait_task: asyncio.Task[bool] | None = (
                    asyncio.create_task(abort_evt.wait())
                    if abort_evt is not None
                    else None
                )
                try:
                    wait_set: set[asyncio.Task[None] | asyncio.Task[bool]] = {
                        dispatch_task
                    }
                    if abort_wait_task is not None:
                        wait_set.add(abort_wait_task)
                    done, _pending = await asyncio.wait(
                        wait_set,
                        timeout=dispatch_timeout,
                        return_when=asyncio.FIRST_COMPLETED,
                    )
                    if abort_wait_task is not None and not abort_wait_task.done():
                        abort_wait_task.cancel()
                        try:
                            await abort_wait_task
                        except BaseException:
                            pass
                    if dispatch_task not in done:
                        dispatch_task.cancel()
                        try:
                            await dispatch_task
                        except BaseException:
                            pass
                        _relay_drop_waiter(call_token)
                        aborted = (
                            abort_wait_task is not None and abort_wait_task in done
                        )
                        dispatch_cancel_reason = (
                            "http_abort" if aborted else "dispatch_timeout"
                        )
                        try:
                            await asyncio.wait_for(
                                peer_run.cancel_cb(call_token, dispatch_cancel_reason),
                                timeout=_m_ve_core_config._ROBIN_RELAY_CLOSE_WAIT_TIMEOUT_SECONDS,
                            )
                        except Exception:
                            pass
                        if aborted:
                            return _relay_jsonrpc_result(
                                rpc_id,
                                _relay_mcp_tool_result(
                                    {
                                        "status": "cancelled",
                                        "error": "http request aborted",
                                    },
                                    is_error=True,
                                ),
                            )
                        return _relay_jsonrpc_result(
                            rpc_id,
                            _relay_mcp_tool_result(
                                {
                                    "status": "timeout",
                                    "error": (
                                        f"relay peer dispatch timed out after "
                                        f"{dispatch_timeout:.1f}s"
                                    ),
                                },
                                is_error=True,
                            ),
                        )
                    try:
                        dispatch_task.result()
                    except (
                        OSError,
                        ConnectionError,
                        RuntimeError,
                        ValueError,
                        TimeoutError,
                    ) as exc:
                        _relay_drop_waiter(call_token)
                        return _relay_jsonrpc_result(
                            rpc_id,
                            _relay_mcp_tool_result(
                                {
                                    "status": "error",
                                    "error": f"relay peer dispatch failed: {exc}",
                                },
                                is_error=True,
                            ),
                        )
                except asyncio.CancelledError:
                    for pending_t in (dispatch_task, abort_wait_task):
                        if pending_t is not None and not pending_t.done():
                            pending_t.cancel()
                            try:
                                await pending_t
                            except BaseException:
                                pass
                    raise
                p_state, p_payload = await _relay_wait_with_abort(
                    fut, abort_evt, peer_max_wait
                )
            except asyncio.CancelledError:
                _relay_drop_waiter(call_token)
                try:
                    await asyncio.wait_for(
                        peer_run.cancel_cb(call_token, "task_cancelled"),
                        timeout=_m_ve_core_config._ROBIN_RELAY_CLOSE_WAIT_TIMEOUT_SECONDS,
                    )
                except BaseException:
                    pass
                raise
        finally:
            _relay_drop_waiter(call_token)
        if p_state != "result" or p_payload is None:
            cancel_reason = "timeout" if p_state == "timeout" else "http_abort"
            _relay_drop_waiter(call_token)
            try:
                await asyncio.wait_for(
                    peer_run.cancel_cb(call_token, cancel_reason),
                    timeout=_m_ve_core_config._ROBIN_RELAY_CLOSE_WAIT_TIMEOUT_SECONDS,
                )
            except Exception:
                pass
            if p_state == "timeout":
                return _relay_jsonrpc_result(
                    rpc_id,
                    _relay_mcp_tool_result(
                        {
                            "status": "timeout",
                            "error": (
                                f"Tool call {tool_name!r} timed out after "
                                f"{peer_max_wait:.1f}s waiting for peer result."
                            ),
                        },
                        is_error=True,
                    ),
                )
            return _relay_jsonrpc_result(
                rpc_id,
                _relay_mcp_tool_result(
                    {"status": "cancelled", "error": "http request aborted"},
                    is_error=True,
                ),
            )
        p_res = p_payload.get("result") or {}
        return _relay_jsonrpc_result(
            rpc_id,
            _relay_mcp_tool_result(
                p_res,
                is_error=bool(p_payload.get("is_error")),
                images=p_payload.get("images"),
            ),
        )
    if run is None or actor is None:
        return _relay_jsonrpc_result(
            rpc_id,
            _relay_mcp_tool_result(
                {
                    "status": "error",
                    "error": "no active turn: no client tools are attached to the current turn; "
                    "answer directly without calling client tools.",
                },
                is_error=True,
            ),
        )
    if route_meta is not None:
        route_meta["session_id"] = str(run.client_session_id or run.session_key or "")
    ledger = run.tool_ledger
    if tool_name == "list_mcp" or (
        tool_name not in ledger.local_tool_names and tool_name != "command_status"
    ):
        avail_names = sorted(ledger.local_tool_names)
        if avail_names and tool_name != "list_mcp":
            avail_preview = ", ".join(avail_names[:20])
            err_msg = (
                f"unknown tool: {tool_name} (not enabled in current turn; "
                f"available tools: {avail_preview})"
            )
        else:
            err_msg = f"unknown tool: {tool_name}"
        return _relay_jsonrpc_error(rpc_id, -32602, err_msg)
    if not isinstance(tool_args, dict):
        return _relay_jsonrpc_error(rpc_id, -32602, "arguments must be an object")
    wire_call_id = str(tool_args.pop("_ve_wire_call_id", "") or "")
    schema = {}
    for item in _relay_mcp_tool_catalog(ledger):
        if item.get("name") == tool_name:
            candidate = item.get("inputSchema")
            schema = candidate if isinstance(candidate, dict) else {}
            break
    schema_error = _relay_validate_tool_args(schema, tool_args)
    if schema_error:
        return _relay_jsonrpc_error(rpc_id, -32602, schema_error)
    if abort_evt is not None and abort_evt.is_set():
        return _relay_jsonrpc_result(
            rpc_id,
            _relay_mcp_tool_result(
                {"status": "cancelled", "error": "http request aborted"}, is_error=True
            ),
        )
    job_id = f"call_{uuid.uuid4().hex[:12]}"
    ctx = {
        "relay_job_id": job_id,
        "relay_http_id": str(http_id or ""),
        "relay_connection_id": str(connection_id or ""),
        "relay_rpc_id": str(rpc_id) if rpc_id is not None else "",
        "relay_wire_call_id": wire_call_id,
        "relay_routed_by": routed_by,
    }
    fut = _relay_open_waiter(job_id)
    if fut is None:
        return _relay_jsonrpc_error(rpc_id, -32603, "relay waiter registration failed")

    actor_dispatch_timeout = float(
        getattr(actor, "_relay_actor_call_timeout_seconds", None)
        or _m_ve_core_config._RELAY_ACTOR_CALL_TIMEOUT_SECONDS
    )
    actor_cleanup_timeout = float(
        getattr(actor, "_relay_actor_cleanup_timeout_seconds", None)
        or _m_ve_core_config._RELAY_ACTOR_CLEANUP_TIMEOUT_SECONDS
    )
    max_tool_wait = float(
        getattr(actor, "_relay_tool_wait_max_seconds", None)
        or _m_ve_core_config.VE_RELAY_TOOL_WAIT_MAX_SECONDS
    )

    if tool_name == "command_status":
        try:
            immediate, state = await _relay_call_on_actor(
                actor,
                actor._relay_dispatch_command_status(tool_args, job_id, ctx),
                timeout_s=actor_dispatch_timeout,
            )
        except asyncio.TimeoutError:
            _relay_drop_waiter(job_id)
            return _relay_jsonrpc_result(
                rpc_id,
                _relay_mcp_tool_result(
                    {
                        "status": "timeout",
                        "error": f"command_status dispatch timed out after {actor_dispatch_timeout:.1f}s.",
                    },
                    is_error=True,
                ),
            )
        if state in ("done", "running", "error"):
            _relay_drop_waiter(job_id)
            return _relay_jsonrpc_result(
                rpc_id,
                _relay_mcp_tool_result(immediate or {}, is_error=(state == "error")),
            )
        raw_wait = (
            tool_args.get("WaitDurationSeconds")
            if "WaitDurationSeconds" in tool_args
            else tool_args.get("wait_duration_seconds")
        )
        try:
            parsed_wait = max(0.0, float(raw_wait) if raw_wait is not None else 10.0)
        except (TypeError, ValueError):
            parsed_wait = 10.0
        if state == "carrier":
            carrier_wait = min(parsed_wait, max_tool_wait)
        else:
            # Dispatched `job_output` poll: bounded above by `max_tool_wait` using WaitDurationSeconds.
            carrier_wait = min(max(parsed_wait + 15.0, 45.0), max_tool_wait)
        payload_state, payload = await _relay_wait_with_abort(
            fut, abort_evt, carrier_wait
        )
        if payload_state == "timeout":
            release_timed_out = False
            try:
                timeout_dict = await _relay_call_on_actor(
                    actor,
                    actor._relay_release_carrier(job_id, build_snapshot=True),
                    timeout_s=actor_cleanup_timeout,
                )
            except asyncio.TimeoutError:
                release_timed_out = True
                timeout_dict = {
                    "status": "timeout",
                    "error": f"command_status release timed out after {actor_cleanup_timeout:.1f}s.",
                }
            if fut.done():
                payload = fut.result()
                return _relay_jsonrpc_result(
                    rpc_id,
                    _relay_mcp_tool_result(
                        payload.get("result") or {},
                        is_error=bool(payload.get("is_error")),
                    ),
                )
            _relay_drop_waiter(job_id)
            return _relay_jsonrpc_result(
                rpc_id,
                _relay_mcp_tool_result(timeout_dict or {}, is_error=release_timed_out),
            )
        if payload_state != "result" or payload is None:
            try:
                await _relay_call_on_actor(
                    actor,
                    actor._relay_release_carrier(job_id, build_snapshot=False),
                    timeout_s=actor_cleanup_timeout,
                )
            except asyncio.TimeoutError:
                pass
            _relay_drop_waiter(job_id)
            return _relay_jsonrpc_result(
                rpc_id,
                _relay_mcp_tool_result(
                    {"status": "cancelled", "error": "command_status request aborted"},
                    is_error=True,
                ),
            )
        return _relay_jsonrpc_result(
            rpc_id,
            _relay_mcp_tool_result(
                payload.get("result") or {}, is_error=bool(payload.get("is_error"))
            ),
        )

    try:
        inv, local = await _relay_call_on_actor(
            actor,
            actor._relay_dispatch_tool_call(tool_name, tool_args, job_id, ctx),
            timeout_s=actor_dispatch_timeout,
        )
    except asyncio.TimeoutError:
        _relay_drop_waiter(job_id)
        return _relay_jsonrpc_result(
            rpc_id,
            _relay_mcp_tool_result(
                {
                    "status": "timeout",
                    "error": f"tool dispatch timed out after {actor_dispatch_timeout:.1f}s.",
                },
                is_error=True,
            ),
        )
    if local is not None:
        _relay_drop_waiter(job_id)
        is_error = bool(
            local.response_dict.get("error")
            or local.response_dict.get("status") == "error"
            or local.response_dict.get("success") == "false"
        )
        return _relay_jsonrpc_result(
            rpc_id, _relay_mcp_tool_result(local.response_dict, is_error=is_error)
        )
    if inv is None:
        _relay_drop_waiter(job_id)
        return _relay_jsonrpc_error(rpc_id, -32603, "tool dispatch failed")

    wait_started = time.monotonic()
    overall_deadline = wait_started + max(0.01, max_tool_wait)
    relay_sid = str(run.client_session_id or run.session_key or run.run_id)
    _m_ve_gemini_common_flight_recorder._emit_tool_call_event(
        relay_sid,
        phase="relay_http_start",
        run=run,
        decoder=getattr(actor, "decoder", None),
        public_tool_call_id=job_id,
        wire_call_id=wire_call_id,
        tool_name=tool_name,
        source="relay",
        wait_owner="DSH_TOOL_EXECUTION",
        timeout_budget_ms=max_tool_wait * 1000.0,
        args_digest=_m_ve_gemini_common_flight_recorder._tool_call_args_digest(
            tool_args
        ),
    )

    def _emit_relay_done(
        *,
        outcome: str,
        wait_owner: str,
        error_class: str = "",
        res_obj: Any = None,
        images: Sequence[dict[str, str]] | None = None,
    ) -> None:
        res_len = 0
        if res_obj is not None:
            try:
                res_len = len(json.dumps(res_obj, ensure_ascii=False, default=str))
            except Exception:
                res_len = 0
        img_count = 0
        img_b64_bytes = 0
        if images:
            for img in images:
                if not isinstance(img, dict):
                    continue
                m_type = str(img.get("mime_type") or "").strip().lower()
                d_b64 = str(img.get("data_b64") or "").strip()
                if m_type.startswith("image/") and d_b64:
                    img_count += 1
                    img_b64_bytes += len(d_b64)
        extra_meta: dict[str, object] | None = (
            {
                "image_count": img_count,
                "image_b64_bytes": img_b64_bytes,
            }
            if img_count > 0
            else None
        )
        _m_ve_gemini_common_flight_recorder._emit_tool_call_event(
            relay_sid,
            phase="relay_http_done",
            run=run,
            decoder=getattr(actor, "decoder", None),
            public_tool_call_id=job_id,
            wire_call_id=wire_call_id,
            tool_name=tool_name,
            source="relay",
            wait_owner=wait_owner,
            elapsed_ms=(time.monotonic() - wait_started) * 1000.0,
            timeout_budget_ms=max_tool_wait * 1000.0,
            outcome=outcome,
            error_class=error_class,
            payload_len=res_len,
            extra=extra_meta,
        )

    ledger_r = getattr(actor.run, "tool_ledger", None)
    client_native_bg = bool(
        ledger_r is not None and ledger_r._client_supports_native_bg_jobs()
    )
    if (
        _m_ve_core_config.GEMINI_ROBIN_TOOL_ASYNC_HANDOFF_SECONDS > 0
        and not client_native_bg
    ):
        elapsed = time.monotonic() - inv.dispatched_monotonic
        handoff_rem = max(
            0.0,
            _m_ve_core_config.GEMINI_ROBIN_TOOL_ASYNC_HANDOFF_SECONDS - elapsed,
        )
        first_wait = min(handoff_rem, max(0.0, overall_deadline - time.monotonic()))
        state, payload = await _relay_wait_with_abort(fut, abort_evt, first_wait)
        if state == "result" and payload is not None:
            res_dict = payload.get("result") or {}
            _emit_relay_done(
                outcome="error" if payload.get("is_error") else "ok",
                wait_owner="ROBIN_AFTER_TOOL_RESULT_OR_TRANSPORT",
                res_obj=res_dict,
                images=payload.get("images"),
            )
            return _relay_jsonrpc_result(
                rpc_id,
                _relay_mcp_tool_result(
                    res_dict,
                    is_error=bool(payload.get("is_error")),
                    images=payload.get("images"),
                ),
            )
        if state == "abort":
            try:
                await _relay_call_on_actor(
                    actor,
                    actor._relay_abort_tool_call(job_id),
                    timeout_s=actor_cleanup_timeout,
                )
            except asyncio.TimeoutError:
                pass
            _relay_drop_waiter(job_id)
            _emit_relay_done(
                outcome="aborted",
                wait_owner="CLIENT_ABORT_OR_DISCONNECT",
                error_class="http_abort",
            )
            return _relay_jsonrpc_result(
                rpc_id,
                _relay_mcp_tool_result(
                    {"status": "cancelled", "error": "http request aborted"},
                    is_error=True,
                ),
            )
        if time.monotonic() < overall_deadline:
            try:
                handoff = await _relay_call_on_actor(
                    actor,
                    actor._relay_try_background(inv),
                    timeout_s=actor_cleanup_timeout,
                )
            except asyncio.TimeoutError:
                handoff = None
            if fut.done():
                payload = fut.result()
                res_dict = payload.get("result") or {}
                _emit_relay_done(
                    outcome="error" if payload.get("is_error") else "ok",
                    wait_owner="ROBIN_AFTER_TOOL_RESULT_OR_TRANSPORT",
                    res_obj=res_dict,
                    images=payload.get("images"),
                )
                return _relay_jsonrpc_result(
                    rpc_id,
                    _relay_mcp_tool_result(
                        res_dict,
                        is_error=bool(payload.get("is_error")),
                        images=payload.get("images"),
                    ),
                )
            if handoff is not None:
                _relay_drop_waiter(job_id)
                _emit_relay_done(
                    outcome="background_handoff",
                    wait_owner="ROBIN_AFTER_TOOL_RESULT_OR_TRANSPORT",
                    res_obj=handoff,
                )
                return _relay_jsonrpc_result(
                    rpc_id, _relay_mcp_tool_result(handoff, is_error=False)
                )
        # Not backgroundable: wait only until the absolute `overall_deadline`.
        rem_overall = max(0.0, overall_deadline - time.monotonic())
        state, payload = await _relay_wait_with_abort(fut, abort_evt, rem_overall)
    else:
        # Native background client or auto-handoff disabled: single bounded wait up to `overall_deadline`.
        rem_overall = max(0.0, overall_deadline - time.monotonic())
        state, payload = await _relay_wait_with_abort(fut, abort_evt, rem_overall)

    if state != "result" or payload is None:
        try:
            await _relay_call_on_actor(
                actor,
                actor._relay_abort_tool_call(job_id),
                timeout_s=actor_cleanup_timeout,
            )
        except asyncio.TimeoutError:
            pass
        _relay_drop_waiter(job_id)
        if state == "timeout":
            _emit_relay_done(
                outcome="timeout",
                wait_owner="DSH_TOOL_EXECUTION",
                error_class="relay_tool_wait_timeout",
            )
            timeout_err = (
                f"Tool call {tool_name!r} timed out after "
                f"{max_tool_wait:.1f}s waiting for client result."
            )
            if (
                _m_ve_gemini_robin_tool_ledger._robin_strip_tool_prefix(tool_name)
                == "wait_agent"
            ):
                timeout_err += (
                    " The local wait_agent call is blocking and may still be "
                    "waiting for subagents; please wait patiently for it to finish."
                )
            return _relay_jsonrpc_result(
                rpc_id,
                _relay_mcp_tool_result(
                    {
                        "status": "timeout",
                        "error": timeout_err,
                    },
                    is_error=True,
                ),
            )
        _emit_relay_done(
            outcome="aborted",
            wait_owner="CLIENT_ABORT_OR_DISCONNECT",
            error_class="http_abort",
        )
        return _relay_jsonrpc_result(
            rpc_id,
            _relay_mcp_tool_result(
                {"status": "cancelled", "error": "http request aborted"}, is_error=True
            ),
        )
    res_dict = payload.get("result") or {}
    _emit_relay_done(
        outcome="error" if payload.get("is_error") else "ok",
        wait_owner="ROBIN_AFTER_TOOL_RESULT_OR_TRANSPORT",
        res_obj=res_dict,
        images=payload.get("images"),
    )
    return _relay_jsonrpc_result(
        rpc_id,
        _relay_mcp_tool_result(
            res_dict,
            is_error=bool(payload.get("is_error")),
            images=payload.get("images"),
        ),
    )


def _relay_mcp_reject_log(reason: str, **detail: Any) -> None:
    """Log why an MCP request was refused: the relay is blind, so the edge must speak."""
    _llm_log.warning("VEH relay /mcp rejected: %s | %s", reason, detail)


async def _relay_mcp_post(
    headers: dict[str, str],
    body: bytes,
    *,
    http_id: str,
    connection_id: str,
    abort_evt: asyncio.Event | None,
    route_meta: dict[str, str] | None = None,
) -> tuple[int, dict[str, str], bytes]:
    """Handle one Streamable HTTP MCP POST (JSON in, JSON out, POST only)."""
    requested_version = _relay_header(headers, "mcp-protocol-version")
    content_types = _relay_parse_media_types(_relay_header(headers, "content-type"))
    if not content_types or content_types[0] not in (
        "application/json",
        "application/json-rpc",
    ):
        _relay_mcp_reject_log(
            "unsupported content-type",
            content_type=_relay_header(headers, "content-type"),
            body_len=len(body),
        )
        return _relay_jsonrpc_error(
            None, -32700, "Content-Type must be application/json", status=415
        )
    accepts = _relay_parse_media_types(_relay_header(headers, "accept"))
    if "application/json" not in accepts or "text/event-stream" not in accepts:
        _relay_mcp_reject_log(
            "unsupported accept",
            accept=_relay_header(headers, "accept"),
            body_len=len(body),
        )
        return _relay_jsonrpc_error(
            None,
            -32600,
            "Accept must allow application/json and text/event-stream",
            status=406,
        )
    if not _relay_oauth_store().is_token_valid(_relay_bearer_token(headers)):
        _llm_log.info(
            "VEH relay /mcp needs a valid access token (body_len=%d)", len(body)
        )
        return _relay_unauthorized()
    try:
        payload = json.loads(body.decode("utf-8")) if body else None
    except (UnicodeDecodeError, ValueError):
        _relay_mcp_reject_log(
            "body is not valid JSON",
            body_len=len(body),
            protocol_version=requested_version,
        )
        return _relay_jsonrpc_error(None, -32700, "Parse error", status=400)
    if not isinstance(payload, dict):
        return _relay_jsonrpc_error(
            None, -32600, "Invalid Request: a single JSON-RPC object is required"
        )
    rpc_id = payload.get("id")
    method = str(payload.get("method") or "")
    is_notification = "id" not in payload or rpc_id is None
    if (
        method != "initialize"
        and rpc_id is not None
        and requested_version
        and requested_version not in VE_RELAY_MCP_PROTOCOL_VERSIONS
    ):
        if not VE_RELAY_MCP_PROTOCOL_DATE_RE.match(requested_version):
            _relay_mcp_reject_log(
                "malformed protocol version header",
                protocol_version=requested_version,
                method=method,
                supported=list(VE_RELAY_MCP_PROTOCOL_VERSIONS),
            )
            return _relay_jsonrpc_error(
                rpc_id,
                -32600,
                f"malformed MCP protocol version: {requested_version}",
                status=400,
            )
        _relay_mcp_reject_log(
            "unknown protocol version header accepted",
            protocol_version=requested_version,
            method=method,
            supported=list(VE_RELAY_MCP_PROTOCOL_VERSIONS),
        )
    if method == "initialize":
        params = payload.get("params")
        client_version = ""
        if isinstance(params, dict):
            client_version = str(params.get("protocolVersion") or "")
        negotiated = (
            client_version
            if client_version in VE_RELAY_MCP_PROTOCOL_VERSIONS
            else VE_RELAY_MCP_PROTOCOL_VERSIONS[0]
        )
        if is_notification:
            return 202, {}, b""
        return _relay_jsonrpc_result(
            rpc_id,
            {
                "protocolVersion": negotiated,
                "capabilities": {"tools": {}},
                "serverInfo": {
                    "name": "VEH MCP Server",
                    "version": VE_RELAY_MCP_SERVER_VERSION,
                },
                "instructions": VE_RELAY_MCP_INSTRUCTIONS,
            },
        )
    if method in (
        "notifications/initialized",
        "notifications/cancelled",
        "notifications/roots/list_changed",
    ) or (is_notification and method):
        return 202, {}, b""
    if method == "ping":
        return _relay_jsonrpc_result(rpc_id, {})
    if method == "tools/list":
        tools = _relay_filter_prod_tools_list(_relay_merged_tool_catalog())
        if tools:
            tl_id = _relay_alloc_tl_id()
            if not tl_id:
                return _relay_jsonrpc_result(rpc_id, {"tools": []})
            tools = _relay_inject_tl_id_schema(tools, tl_id)
        return _relay_jsonrpc_result(rpc_id, {"tools": tools})
    if method == "tools/call":
        params = payload.get("params")
        if not isinstance(params, dict):
            return _relay_jsonrpc_error(rpc_id, -32602, "params must be an object")
        tool_name = str(params.get("name") or "").strip()
        if not tool_name:
            return _relay_jsonrpc_error(rpc_id, -32602, "tool name is required")
        raw_args = params.get("arguments")
        if raw_args is None:
            tool_args: dict[str, Any] = {}
        elif isinstance(raw_args, dict):
            tool_args = dict(raw_args)
        else:
            return _relay_jsonrpc_error(rpc_id, -32602, "arguments must be an object")
        return await _relay_mcp_tools_call(
            tool_name,
            tool_args,
            rpc_id,
            http_id=http_id,
            connection_id=connection_id,
            abort_evt=abort_evt,
            route_meta=route_meta,
        )
    return _relay_jsonrpc_error(rpc_id, -32601, f"method not found: {method}")


async def _relay_http_handle(
    request: dict[str, Any],
    abort_evt: asyncio.Event | None = None,
    route_meta: dict[str, str] | None = None,
) -> tuple[int, dict[str, str], bytes]:
    """Route one tunnelled public HTTP request and return its complete response."""
    path = str(request.get("path") or "/")
    method = str(request.get("method") or "GET").upper()
    query = str(request.get("query") or "")
    raw_headers = request.get("headers")
    headers: dict[str, str] = _relay_strip_hop_headers(
        raw_headers if isinstance(raw_headers, dict) else None
    )
    body = b""
    raw_body = request.get("body_b64")
    if isinstance(raw_body, str) and raw_body:
        try:
            body = base64.b64decode(raw_body)
        except (ValueError, TypeError):
            body = b""
    if path == "/.well-known/oauth-protected-resource":
        status, resp_headers, resp_body = _relay_http_response(
            200,
            _relay_protected_resource_document(),
            extra_headers=_relay_oauth_metadata_headers(),
        )
    elif path == "/.well-known/oauth-authorization-server":
        status, resp_headers, resp_body = _relay_http_response(
            200,
            _relay_authorization_server_document(),
            extra_headers=_relay_oauth_metadata_headers(),
        )
    elif path == "/oauth/authorize":
        if method != "GET":
            status, resp_headers, resp_body = _relay_http_response(
                405, {"error": "method_not_allowed"}, extra_headers={"allow": "GET"}
            )
        else:
            status, resp_headers, resp_body = _relay_authorize(query)
    elif path == "/oauth/token":
        if method != "POST":
            status, resp_headers, resp_body = _relay_http_response(
                405, {"error": "method_not_allowed"}, extra_headers={"allow": "POST"}
            )
        else:
            status, resp_headers, resp_body = _relay_token_request(headers, body)
    elif path == "/mcp":
        if method != "POST":
            status, resp_headers, resp_body = _relay_http_response(
                405,
                {"error": "method_not_allowed", "error_description": "POST only"},
                extra_headers={"allow": "POST"},
            )
        else:
            status, resp_headers, resp_body = await _relay_mcp_post(
                headers,
                body,
                http_id=str(request.get("http_id") or ""),
                connection_id=str(request.get("connection_id") or ""),
                abort_evt=abort_evt,
                route_meta=route_meta,
            )
    else:
        status, resp_headers, resp_body = _relay_http_response(
            404, {"error": "not_found", "path": path}
        )
    return status, _relay_strip_hop_headers(resp_headers), resp_body


class _VoiceEdgeRelayClient:
    """Outbound WSS tunnel to the relay, running on its own daemon loop thread."""

    def __init__(self) -> None:
        self._thread: threading.Thread | None = None
        self._loop: asyncio.AbstractEventLoop | None = None
        self._lock = threading.Lock()
        self._ready = threading.Event()
        self._stop = threading.Event()
        self._async_stop: asyncio.Event | None = None
        self._session_task: asyncio.Task[None] | None = None
        self._peer_broker: _m_ve_gemini_robin_relay_peer._RelayPeerBroker | None = None
        self._auth_failed = False
        self._ws: Any = None
        self._last_seen = 0.0
        self._aborts: dict[str, asyncio.Event] = {}
        self._tasks: set[asyncio.Task[Any]] = set()

    def _build_peer_broker(
        self, socket_path: str = ""
    ) -> _m_ve_gemini_robin_relay_peer._RelayPeerBroker:
        def _wake_all(
            waiters: list[tuple[asyncio.AbstractEventLoop, asyncio.Event]],
        ) -> None:
            for loop_w, evt_w in waiters:
                try:
                    if not loop_w.is_closed():
                        loop_w.call_soon_threadsafe(evt_w.set)
                except RuntimeError:
                    pass

        def _on_register_run(
            peer_id: str,
            conn_id: str,
            run_id: str,
            tools: list[dict[str, object]],
            session_id: str,
            dispatch_cb: _m_ve_gemini_robin_relay_peer._RelayPeerDispatchCb,
            cancel_cb: _m_ve_gemini_robin_relay_peer._RelayPeerCancelCb,
        ) -> tuple[bool, str]:
            waiters_snap: list[tuple[asyncio.AbstractEventLoop, asyncio.Event]] = []
            with _RELAY_REGISTRY_LOCK:
                if run_id in _RELAY_ACTIVE_RUNS:
                    return False, "run_id conflicts with active local run"
                existing = _RELAY_PEER_RUNS.get(run_id)
                if existing is not None and existing.peer_id != peer_id:
                    return False, "run_id already owned by another peer"
                tool_names = frozenset(
                    str(item.get("name") or "").strip()
                    for item in tools
                    if str(item.get("name") or "").strip()
                )
                _RELAY_PEER_RUNS[run_id] = _RelayPeerRunState(
                    run_id=run_id,
                    peer_id=peer_id,
                    session_id=session_id,
                    mcp_tools=[dict(item) for item in tools],
                    tool_names=tool_names,
                    conn_id=conn_id,
                    created_at=time.monotonic(),
                    dispatch_cb=dispatch_cb,
                    cancel_cb=cancel_cb,
                )
                waiters_snap = list(_RELAY_PQ_NOTIFY_WAITERS)
            _wake_all(waiters_snap)
            return True, ""

        def _on_update_tools(
            peer_id: str, run_id: str, tools: list[dict[str, object]]
        ) -> tuple[bool, str]:
            waiters_snap: list[tuple[asyncio.AbstractEventLoop, asyncio.Event]] = []
            with _RELAY_REGISTRY_LOCK:
                existing = _RELAY_PEER_RUNS.get(run_id)
                if existing is None:
                    return False, "unknown peer run_id"
                if existing.peer_id != peer_id:
                    return False, "peer_id does not own run_id"
                existing.mcp_tools = [dict(item) for item in tools]
                existing.tool_names = frozenset(
                    str(item.get("name") or "").strip()
                    for item in tools
                    if str(item.get("name") or "").strip()
                )
                waiters_snap = list(_RELAY_PQ_NOTIFY_WAITERS)
            _wake_all(waiters_snap)
            return True, ""

        def _on_unregister_run(peer_id: str, run_id: str) -> tuple[bool, str]:
            waiters_snap: list[tuple[asyncio.AbstractEventLoop, asyncio.Event]] = []
            with _RELAY_REGISTRY_LOCK:
                existing = _RELAY_PEER_RUNS.get(run_id)
                if existing is None:
                    return False, "unknown peer run_id"
                if existing.peer_id != peer_id:
                    return False, "peer_id does not own run_id"
                _relay_evict_peer_run_locked(run_id)
                _RELAY_PQ_ANNOUNCEMENTS[:] = [
                    ann for ann in _RELAY_PQ_ANNOUNCEMENTS if ann.run_id != run_id
                ]
                waiters_snap = list(_RELAY_PQ_NOTIFY_WAITERS)
            _wake_all(waiters_snap)
            return True, ""

        def _on_pq_announce(
            peer_id: str, run_id: str, tool_name: str, call_id: str
        ) -> tuple[bool, str]:
            with _RELAY_REGISTRY_LOCK:
                existing = _RELAY_PEER_RUNS.get(run_id)
                if existing is None or existing.peer_id != peer_id:
                    return False, "peer_id does not own run_id"
            _relay_record_pq_announcement(run_id, tool_name=tool_name, call_id=call_id)
            return True, ""

        def _on_pq_retire(peer_id: str, run_id: str, call_id: str) -> tuple[bool, str]:
            with _RELAY_REGISTRY_LOCK:
                existing = _RELAY_PEER_RUNS.get(run_id)
                if existing is None or existing.peer_id != peer_id:
                    return False, "peer_id does not own run_id"
            _relay_retire_pq_announcements(run_id, call_id=call_id)
            return True, ""

        def _on_peer_disconnect(peer_id: str, inflight_tokens: set[str]) -> None:
            waiters_snap: list[tuple[asyncio.AbstractEventLoop, asyncio.Event]] = []
            with _RELAY_REGISTRY_LOCK:
                owned_rids = [
                    rid
                    for rid, peer_r in list(_RELAY_PEER_RUNS.items())
                    if peer_r.peer_id == peer_id
                ]
                for rid in owned_rids:
                    _relay_evict_peer_run_locked(rid)
                if owned_rids:
                    owned_set = set(owned_rids)
                    _RELAY_PQ_ANNOUNCEMENTS[:] = [
                        ann
                        for ann in _RELAY_PQ_ANNOUNCEMENTS
                        if ann.run_id not in owned_set
                    ]
                    waiters_snap = list(_RELAY_PQ_NOTIFY_WAITERS)
            _wake_all(waiters_snap)
            for tok in inflight_tokens:
                _relay_settle(
                    tok,
                    {"status": "error", "error": "relay peer disconnected"},
                    is_error=True,
                )

        def _on_settle_call(
            call_token: str,
            result_dict: dict[str, object],
            is_error: bool,
            clean_images: list[dict[str, str]] | None,
        ) -> bool:
            return _relay_settle(
                call_token, result_dict, is_error=is_error, images=clean_images
            )

        return _m_ve_gemini_robin_relay_peer._RelayPeerBroker(
            socket_path=socket_path,
            max_line_bytes=VE_RELAY_WS_MAX_MESSAGE_BYTES,
            is_relay_ready=self.is_ready,
            on_register_run=_on_register_run,
            on_update_tools=_on_update_tools,
            on_unregister_run=_on_unregister_run,
            on_pq_announce=_on_pq_announce,
            on_pq_retire=_on_pq_retire,
            on_peer_disconnect=_on_peer_disconnect,
            on_settle_call=_on_settle_call,
        )

    # -- lifecycle ---------------------------------------------------------
    def start(self) -> None:
        with self._lock:
            if self._thread is not None and self._thread.is_alive():
                return
            if not _relay_enabled():
                return
            self._stop.clear()
            self._thread = threading.Thread(
                target=self._thread_main, daemon=True, name="veh-relay-client"
            )
            self._thread.start()

    def _thread_main(self) -> None:
        loop = asyncio.new_event_loop()
        self._loop = loop
        asyncio.set_event_loop(loop)
        try:
            loop.run_until_complete(self._run_forever())
        finally:
            try:
                loop.run_until_complete(loop.shutdown_asyncgens())
            except Exception:
                pass
            loop.close()
            self._loop = None
            self._ready.clear()

    def stop(self) -> None:
        self._stop.set()
        loop = self._loop
        if loop is not None and not loop.is_closed():

            def _signal_stop() -> None:
                if self._async_stop is not None:
                    self._async_stop.set()
                ws = self._ws
                if ws is not None and not getattr(ws, "closed", True):
                    close_task = asyncio.create_task(ws.close())

                    def _drain_ws_close(done_task: asyncio.Task[Any]) -> None:
                        if done_task.cancelled():
                            return
                        try:
                            done_task.exception()
                        except BaseException:
                            pass

                    close_task.add_done_callback(_drain_ws_close)
                session_task = self._session_task
                if session_task is not None and not session_task.done():
                    session_task.cancel()

            try:
                loop.call_soon_threadsafe(_signal_stop)
            except RuntimeError:
                pass

    def is_ready(self) -> bool:
        return self._ready.is_set()

    def wait_ready(self, timeout: float | None = None) -> bool:
        eff_to = (
            _m_ve_core_config.VE_RELAY_READY_TIMEOUT_SECONDS
            if timeout is None
            else float(timeout)
        )
        return self._ready.wait(timeout=max(0.0, eff_to))

    @property
    def auth_failed(self) -> bool:
        return self._auth_failed

    # -- connection --------------------------------------------------------
    async def _run_forever(self) -> None:
        backoff = _m_ve_core_config._VE_RELAY_RECONNECT_INITIAL_SECONDS
        conn_failed_logged = False
        url = _relay_url()
        if not url or not _relay_transport_token():
            _llm_log.error(
                "VEH relay is enabled but VE_USER_TOOL_RELAY_URL / "
                "VE_USER_TOOL_RELAY_TOKEN is missing; relay disabled"
            )
            return
        async_stop = asyncio.Event()
        self._async_stop = async_stop
        if self._stop.is_set():
            async_stop.set()
        broker: _m_ve_gemini_robin_relay_peer._RelayPeerBroker | None = None
        if _relay_enabled() and _m_ve_gemini_robin_relay_peer._relay_peer_enabled():
            candidate = self._build_peer_broker()
            try:
                await candidate.start()
                broker = candidate
                self._peer_broker = broker
            except Exception as exc:
                _llm_log.error(
                    "VEH relay peer broker failed to start (continuing WSS without peer broker): %s",
                    exc,
                )
                broker = None
                self._peer_broker = None
        try:
            while not self._stop.is_set():
                if self._auth_failed:
                    break
                session_task = asyncio.create_task(self._session_once(url))
                self._session_task = session_task
                if self._stop.is_set():
                    session_task.cancel()
                try:
                    await session_task
                    backoff = _m_ve_core_config._VE_RELAY_RECONNECT_INITIAL_SECONDS
                    conn_failed_logged = False
                except asyncio.CancelledError:
                    if self._stop.is_set():
                        break
                    raise
                except _RelayAuthFailed:
                    self._auth_failed = True
                    _llm_log.error(
                        "VEH relay rejected the transport token (401/403); "
                        "stopping reconnect until the next process start"
                    )
                    break
                except (aiohttp.ClientError, asyncio.TimeoutError, OSError) as exc:
                    if self._ready.is_set():
                        conn_failed_logged = False
                    if not conn_failed_logged:
                        _llm_log.warning(
                            "VEH relay connection failed: %s "
                            "(suppressing repeated failures until reconnected)",
                            exc,
                        )
                        conn_failed_logged = True
                    else:
                        _llm_log.debug("VEH relay connection failed: %s", exc)
                except Exception as exc:
                    if self._ready.is_set():
                        conn_failed_logged = False
                    if not conn_failed_logged:
                        _llm_log.warning(
                            "VEH relay unexpected error: %s "
                            "(suppressing repeated failures until reconnected)",
                            exc,
                        )
                        conn_failed_logged = True
                    else:
                        _llm_log.debug("VEH relay unexpected error: %s", exc)
                finally:
                    self._session_task = None
                    self._ready.clear()
                    self._ws = None
                    for evt in list(self._aborts.values()):
                        evt.set()
                if self._stop.is_set():
                    async_stop.set()
                    break
                try:
                    await asyncio.wait_for(async_stop.wait(), timeout=backoff)
                    break
                except asyncio.TimeoutError:
                    pass
                backoff = min(
                    backoff * 2.0, _m_ve_core_config.VE_RELAY_RECONNECT_MAX_SECONDS
                )
        finally:
            pending_tasks = [t for t in list(self._tasks) if not t.done()]
            for pending_t in pending_tasks:
                pending_t.cancel()
            if pending_tasks:
                try:
                    await asyncio.wait_for(
                        asyncio.gather(*pending_tasks, return_exceptions=True),
                        timeout=_m_ve_core_config._ROBIN_RELAY_CLOSE_WAIT_TIMEOUT_SECONDS,
                    )
                except Exception:
                    pass
            self._tasks.clear()
            if broker is not None:
                try:
                    await broker.close()
                except Exception as exc:
                    _llm_log.debug("VEH relay peer broker close error: %s", exc)
                self._peer_broker = None
            self._async_stop = None
            self._session_task = None

    async def _keepalive_loop(self, ws: Any) -> None:
        """Ping every 20s and close the socket only after 60s of total silence."""
        try:
            while not self._stop.is_set() and self._ws is ws and not ws.closed:
                await asyncio.sleep(_m_ve_core_config.VE_RELAY_PING_INTERVAL_SECONDS)
                if self._ws is not ws or ws.closed:
                    break
                if (
                    time.monotonic() - self._last_seen
                    > _m_ve_core_config.VE_RELAY_DEAD_AFTER_SECONDS
                ):
                    _llm_log.warning(
                        "VEH relay tunnel silent for %.0fs; closing connection",
                        _m_ve_core_config.VE_RELAY_DEAD_AFTER_SECONDS,
                    )
                    await ws.close()
                    break
                try:
                    await ws.ping(b"ve")
                except (ConnectionError, OSError):
                    await ws.close()
                    break
        except asyncio.CancelledError:
            pass

    async def _session_once(self, url: str) -> None:
        token = _relay_transport_token()
        timeout = aiohttp.ClientTimeout(total=None, sock_connect=15)
        async with aiohttp.ClientSession(timeout=timeout) as session:
            try:
                ws = await session.ws_connect(
                    url,
                    headers={"Authorization": f"Bearer {token}"},
                    max_msg_size=VE_RELAY_WS_MAX_MESSAGE_BYTES,
                    heartbeat=None,
                    autoping=False,
                )
            except aiohttp.WSServerHandshakeError as exc:
                if exc.status in (401, 403):
                    raise _RelayAuthFailed(str(exc.status)) from exc
                raise
            self._ws = ws
            if self._stop.is_set():
                await ws.close()
                return
            self._last_seen = time.monotonic()
            try:
                await ws.send_json(
                    {
                        "type": "hello",
                        "edge_id": _relay_edge_id(),
                        "protocol": VE_RELAY_PROTOCOL_VERSION,
                    }
                )
            except (ConnectionError, OSError) as exc:
                raise aiohttp.ClientError(str(exc)) from exc
            self._ready.set()
            _llm_log.info("VEH relay tunnel established (edge_id=%s)", _relay_edge_id())
            self._ensure_catalog_ready()
            ping_task = asyncio.create_task(self._keepalive_loop(ws))
            try:
                async for msg in ws:
                    self._last_seen = time.monotonic()
                    if msg.type == aiohttp.WSMsgType.TEXT:
                        self._dispatch_frame(str(msg.data), ws)
                    elif msg.type == aiohttp.WSMsgType.PING:
                        try:
                            await ws.pong(msg.data)
                        except (ConnectionError, OSError):
                            break
                    elif msg.type == aiohttp.WSMsgType.PONG:
                        continue
                    elif msg.type in (
                        aiohttp.WSMsgType.CLOSED,
                        aiohttp.WSMsgType.CLOSING,
                        aiohttp.WSMsgType.ERROR,
                    ):
                        break
            finally:
                ping_task.cancel()
                try:
                    await ping_task
                except asyncio.CancelledError:
                    pass
            _llm_log.warning("VEH relay tunnel closed")

    def _ensure_catalog_ready(self) -> None:
        """The catalog lives in the run's ledger; nothing to push, only to keep warm."""

    def _dispatch_frame(self, raw: str, origin_ws: Any = None) -> None:
        try:
            frame = json.loads(raw)
        except ValueError:
            _llm_log.warning("VEH relay sent a non-JSON frame")
            return
        if not isinstance(frame, dict):
            return
        kind = str(frame.get("type") or "")
        if kind == "http_request":
            task = asyncio.create_task(
                self._serve_http_request(frame, origin_ws=origin_ws or self._ws)
            )
            # Keep a strong reference: a bare `create_task` result can be collected
            # while the request is still waiting for its DSH result.
            self._tasks.add(task)
            task.add_done_callback(self._tasks.discard)
        elif kind == "http_abort":
            http_id = str(frame.get("http_id") or "")
            evt = self._aborts.get(http_id)
            if evt is not None:
                evt.set()
        else:
            _llm_log.debug("ignoring relay frame type %r", kind)

    async def _serve_http_request(
        self, request: dict[str, Any], *, origin_ws: Any = None
    ) -> None:
        http_id = str(request.get("http_id") or "")
        abort_evt = asyncio.Event()
        if http_id:
            self._aborts[http_id] = abort_evt
        started = time.monotonic()
        route_meta: dict[str, str] = {}
        try:
            status, headers, body = await _relay_http_handle(
                request, abort_evt, route_meta=route_meta
            )
        except Exception as exc:
            _llm_log.error("VEH relay HTTP handler crashed: %s", exc, exc_info=True)
            status, headers, body = _relay_http_response(
                500, {"error": "edge_internal_error"}
            )
        finally:
            if http_id:
                self._aborts.pop(http_id, None)
        routed_sid = str(route_meta.get("session_id") or "").strip()
        log_sid = routed_sid or "relay"
        ws = self._ws
        if (
            abort_evt.is_set()
            or ws is None
            or (origin_ws is not None and ws is not origin_ws)
            or getattr(ws, "closed", False)
        ):
            _m_ve_gemini_common_flight_recorder._gemini_debug_log_event(
                log_sid,
                "relay_http_aborted",
                {
                    "http_id": http_id,
                    "path": str(request.get("path") or ""),
                    "ms": round((time.monotonic() - started) * 1000.0, 1),
                },
            )
            return
        try:
            await ws.send_json(
                {
                    "type": "http_response",
                    "connection_id": str(request.get("connection_id") or ""),
                    "http_id": http_id,
                    "status": int(status),
                    "headers": headers,
                    "body_b64": base64.b64encode(body).decode("ascii") if body else "",
                }
            )
        except (ConnectionError, OSError) as exc:
            _llm_log.info("VEH relay response write failed: %s", exc)
        relay_http_payload: dict[str, Any] = {
            "http_id": http_id,
            "path": str(request.get("path") or ""),
            "method": str(request.get("method") or ""),
            "status": int(status),
            "ms": round((time.monotonic() - started) * 1000.0, 1),
        }
        for meta_k in ("routed_by", "tool", "active_run_count"):
            if meta_k in route_meta and route_meta[meta_k] != "":
                relay_http_payload[meta_k] = route_meta[meta_k]
        _m_ve_gemini_common_flight_recorder._gemini_debug_log_event(
            log_sid,
            "relay_http",
            relay_http_payload,
        )


class _RelayAuthFailed(RuntimeError):
    """The relay refused the transport token; reconnect would only loop."""


_RELAY_CLIENT = _VoiceEdgeRelayClient()

_RELAY_REGISTRY_LOCK = threading.Lock()

_RELAY_ACTIVE_RUNS: dict[str, _m_ve_gemini_robin_projectors._RobinRunState] = {}

_RELAY_ACTIVE_ACTORS: dict[str, RobinRunActorProtocol] = {}

_RELAY_PEER_RUNS: dict[str, _RelayPeerRunState] = {}

_RELAY_PQ_ANNOUNCEMENTS: list[_RelayPqAnnouncement] = []

_RELAY_PQ_NOTIFY_WAITERS: list[tuple[asyncio.AbstractEventLoop, asyncio.Event]] = []

_RELAY_ACTIVE_RUN_ID = ""

_RELAY_ACTIVE_ACTOR: RobinRunActorProtocol | None = None

_RELAY_TL_LAST_NS: int = 0

_RELAY_ISSUED_TL_IDS: set[str] = set()

_RELAY_TL_TO_RUN: dict[str, str] = {}

_RELAY_RUN_TO_TL: dict[str, set[str]] = {}


def _relay_client() -> _VoiceEdgeRelayClient:
    return _RELAY_CLIENT


_RELAY_VEH_INJECTED_KEYS: set[str] = set()

_RELAY_VEH_INJECT_LOCK = threading.Lock()


def _relay_should_inject_veh(boot_key: str) -> bool:
    """Return True exactly once per session owner, so the pointer is injected one time."""
    key = str(boot_key or "").strip()
    if not key:
        return False
    with _RELAY_VEH_INJECT_LOCK:
        if key in _RELAY_VEH_INJECTED_KEYS:
            return False
        _RELAY_VEH_INJECTED_KEYS.add(key)
    return True


def _relay_reset_veh_injection_for_tests() -> None:
    with _RELAY_VEH_INJECT_LOCK:
        _RELAY_VEH_INJECTED_KEYS.clear()


def _relay_start_client() -> None:
    if _relay_enabled():
        _RELAY_CLIENT.start()


def _relay_stop_client(timeout: float | None = None) -> None:
    """Stop the Relay client (and any local peer broker) and wait boundedly for exit."""
    eff_to = (
        _m_ve_core_config._ROBIN_SHUTDOWN_STAGE1_TIMEOUT_S
        if timeout is None
        else float(timeout)
    )
    _RELAY_CLIENT.stop()
    thread = _RELAY_CLIENT._thread
    if thread is not None and thread.is_alive():
        thread.join(timeout=max(0.0, eff_to))


def _relay_wait_ready(timeout: float | None = None) -> bool:
    """Block until the tunnel is ready; `False` means the turn must not start."""
    if not _relay_enabled():
        return False
    if _RELAY_CLIENT.auth_failed:
        return False
    _RELAY_CLIENT.start()
    return _RELAY_CLIENT.wait_ready(timeout)

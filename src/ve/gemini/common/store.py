from __future__ import annotations
from ve.core.ports import get_port_hook
from ve.gemini.common.contracts import AisToolHopSessionProtocol, RobinRunStateProtocol
from ve.gemini.common.models import _robin_strip_action_card_markers
from ve.gemini.common.models import _dsh_user_msg_has_media_blocks
from ve.gemini.common.models import _dsh_count_tool_injected_media_quota
from ve.gemini.common.models import _dsh_assistant_hop_key
from ve.gemini.common.models import _VE_CHAINED_TURN_SEP
from ve.gemini.common.models import _VEH_DIALECT_TOOL_NAMES
from ve.gemini.common.models import _ROBIN_TOOL_HOP_USER_COUNTS
from ve.gemini.common.models import _GEMINI_ANY_ATTRIBUTION_BANNER_RE
from ve.gemini.common.models import _DSH_TOOL_INJECTED_IMAGE_CAPTION_RE
from ve.gemini.common.models import _DSH_PTC_RENDERED_IMAGE_CAPTION_RE
from ve.gemini.common.models import _DSH_FILE_HANDLE_RE
from ve.gemini.common.models import _CONTINUE_DIALECT_TOOL_NAMES
from ve.gemini.common.models import _AIS_TOOL_HOP_USER_COUNTS

from typing import (
    Any,
    Sequence,
)
from collections import OrderedDict
from pathlib import Path
import base64
import hashlib
import json
import os
import re
from dataclasses import replace
import sqlite3
import threading
import time
import unicodedata
import urllib.parse
import uuid

import ve.core.config as _m_ve_core_config
import ve.gemini.common.models as _m_ve_gemini_common_models
import ve.gemini.common.protobuf as _m_ve_gemini_common_protobuf
from ve.core.config import (
    _llm_log,
    _ve_env_flag,
)
from ve.gemini.common.store_schema import _gemini_state_db_path


class _GeminiDshStore:
    """Transactional SQLite store for Gemini / DSH sessions, runs, state tapes, and tool ledgers."""

    _TOOL_HOP_USER_COUNTS_MAX_ENTRIES: int = 65536
    _TOOL_HOP_TOUCH_MIN_INTERVAL_SEC: float = 300.0
    _TOOL_HOP_PRUNE_CHECK_INTERVAL: int = 256
    _TOOL_HOP_RAM_LOCK: threading.RLock = threading.RLock()

    def __init__(self, db_path: Path | None = None) -> None:
        self.db_path = db_path or _gemini_state_db_path()
        self._lock = threading.RLock()
        self._conn: sqlite3.Connection | None = None
        self._tool_hop_max_entries: int = self._TOOL_HOP_USER_COUNTS_MAX_ENTRIES
        self._tool_hop_touch_ts: dict[str, float] = {}
        self._tool_hop_row_count: int | None = None
        self._tool_hop_writes_since_prune: int = 0

    def _ensure_conn(self) -> sqlite3.Connection:
        if self._conn is not None:
            return self._conn
        try:
            self.db_path.parent.mkdir(parents=True, exist_ok=True)
            conn = sqlite3.connect(
                str(self.db_path),
                check_same_thread=False,
                timeout=_m_ve_core_config._ROBIN_SQLITE_CONNECT_TIMEOUT_SECONDS,
            )
        except sqlite3.Error:
            conn = sqlite3.connect(":memory:", check_same_thread=False)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA journal_mode=WAL")
        conn.execute("PRAGMA synchronous=NORMAL")
        conn.executescript(
            """
            CREATE TABLE IF NOT EXISTS sessions (
                session_key TEXT PRIMARY KEY,
                client_session_id TEXT NOT NULL,
                principal_id TEXT NOT NULL,
                boot_key TEXT NOT NULL DEFAULT '',
                full_key TEXT NOT NULL DEFAULT '',
                conversation_id TEXT NOT NULL DEFAULT '',
                parent_req_id TEXT NOT NULL DEFAULT '',
                parent_resp_id TEXT NOT NULL DEFAULT '',
                binding_state TEXT NOT NULL DEFAULT 'committed',
                title TEXT NOT NULL DEFAULT '',
                dsh_sandbox_mode TEXT NOT NULL DEFAULT 'workspace-write',
                dsh_approval_policy TEXT NOT NULL DEFAULT 'ask',
                connected_folders_json TEXT NOT NULL DEFAULT '[]',
                active_run_id TEXT NOT NULL DEFAULT '',
                owner_epoch INTEGER NOT NULL DEFAULT 1,
                synced_turn_count INTEGER NOT NULL DEFAULT 0,
                synced_turns_hash TEXT NOT NULL DEFAULT '',
                interrupted_req_id TEXT NOT NULL DEFAULT '',
                interrupted_resp_id TEXT NOT NULL DEFAULT '',
                interrupted_turn_count INTEGER NOT NULL DEFAULT 0,
                interrupted_turns_hash TEXT NOT NULL DEFAULT '',
                conv_base_msg_idx INTEGER NOT NULL DEFAULT 0,
                context_tokens INTEGER NOT NULL DEFAULT 0,
                compacted INTEGER NOT NULL DEFAULT 0,
                veh_mcp_tools_hash TEXT NOT NULL DEFAULT '',
                updated_at REAL NOT NULL
            );
            CREATE TABLE IF NOT EXISTS runs (
                run_id TEXT PRIMARY KEY,
                session_key TEXT NOT NULL,
                submission_attempt INTEGER NOT NULL DEFAULT 1,
                parent_conv_id TEXT NOT NULL DEFAULT '',
                parent_req_id TEXT NOT NULL DEFAULT '',
                parent_resp_id TEXT NOT NULL DEFAULT '',
                request_id TEXT NOT NULL DEFAULT '',
                response_id TEXT NOT NULL DEFAULT '',
                connected_folders_json TEXT NOT NULL DEFAULT '[]',
                submission_state TEXT NOT NULL DEFAULT 'PREPARED',
                execution_state TEXT NOT NULL DEFAULT 'SUBMITTING',
                outcome_state TEXT NOT NULL DEFAULT 'UNKNOWN',
                cancellation_state TEXT NOT NULL DEFAULT 'NONE',
                finalization_state TEXT NOT NULL DEFAULT 'OPEN',
                attachment_state TEXT NOT NULL DEFAULT 'STREAMING',
                pq_transport_state TEXT NOT NULL DEFAULT 'OPEN',
                ert_transport_state TEXT NOT NULL DEFAULT 'OPEN',
                projection_conflict INTEGER NOT NULL DEFAULT 0,
                updated_at REAL NOT NULL
            );
            CREATE TABLE IF NOT EXISTS state_events (
                run_id TEXT NOT NULL,
                state_seq INTEGER NOT NULL,
                source TEXT NOT NULL,
                response_id TEXT NOT NULL DEFAULT '',
                raw_bytes BLOB NOT NULL,
                PRIMARY KEY (run_id, state_seq)
            );
            CREATE TABLE IF NOT EXISTS thought_rows (
                run_id TEXT NOT NULL,
                row_idx INTEGER NOT NULL,
                state_seq INTEGER NOT NULL,
                kind TEXT NOT NULL,
                call_id TEXT NOT NULL DEFAULT '',
                display_text TEXT NOT NULL,
                raw_status INTEGER NOT NULL DEFAULT 0,
                revision INTEGER NOT NULL DEFAULT 1,
                PRIMARY KEY (run_id, row_idx)
            );
            CREATE TABLE IF NOT EXISTS invocations (
                invocation_id TEXT PRIMARY KEY,
                run_id TEXT NOT NULL,
                wire_call_id TEXT NOT NULL DEFAULT '',
                wire_call_id_present INTEGER NOT NULL DEFAULT 1,
                public_tool_call_id TEXT NOT NULL,
                orig_call_name TEXT NOT NULL,
                dsh_tool_name TEXT NOT NULL,
                mcp_server TEXT NOT NULL DEFAULT '',
                mcp_tool TEXT NOT NULL DEFAULT '',
                orig_args_json TEXT NOT NULL DEFAULT '{}',
                adapted_args_json TEXT NOT NULL DEFAULT '{}',
                status TEXT NOT NULL DEFAULT 'DISPATCHED',
                result_str TEXT NOT NULL DEFAULT '',
                updated_at REAL NOT NULL
            );
            CREATE TABLE IF NOT EXISTS outbound_actions (
                action_id TEXT PRIMARY KEY,
                run_id TEXT NOT NULL,
                action_type TEXT NOT NULL,
                target_conv_id TEXT NOT NULL DEFAULT '',
                target_req_id TEXT NOT NULL DEFAULT '',
                status TEXT NOT NULL DEFAULT 'SENT',
                created_at REAL NOT NULL
            );
            CREATE TABLE IF NOT EXISTS delivery_cursors (
                run_id TEXT PRIMARY KEY,
                thought_char_offset INTEGER NOT NULL DEFAULT 0,
                answer_char_offset INTEGER NOT NULL DEFAULT 0,
                projection_revision INTEGER NOT NULL DEFAULT 0,
                updated_at REAL NOT NULL
            );
            CREATE TABLE IF NOT EXISTS account_modes (
                scope_key TEXT PRIMARY KEY,
                default_mode_id TEXT NOT NULL DEFAULT '',
                modes_by_category_json TEXT NOT NULL DEFAULT '{}',
                policy_name TEXT NOT NULL DEFAULT '',
                policy_configs_json TEXT NOT NULL DEFAULT '[]',
                attachment_limits_json TEXT NOT NULL DEFAULT '{}',
                updated_at REAL NOT NULL
            );
            CREATE TABLE IF NOT EXISTS tool_hop_user_counts (
                hop_key TEXT PRIMARY KEY,
                user_count INTEGER NOT NULL,
                updated_at REAL NOT NULL
            );
            """
        )
        for col_ddl in (
            "ALTER TABLE sessions ADD COLUMN boot_key TEXT NOT NULL DEFAULT ''",
            "ALTER TABLE sessions ADD COLUMN full_key TEXT NOT NULL DEFAULT ''",
            "ALTER TABLE sessions ADD COLUMN binding_state TEXT NOT NULL DEFAULT 'committed'",
            "ALTER TABLE sessions ADD COLUMN title TEXT NOT NULL DEFAULT ''",
            "ALTER TABLE sessions ADD COLUMN dsh_sandbox_mode TEXT NOT NULL DEFAULT 'workspace-write'",
            "ALTER TABLE sessions ADD COLUMN dsh_approval_policy TEXT NOT NULL DEFAULT 'ask'",
            "ALTER TABLE sessions ADD COLUMN synced_turn_count INTEGER NOT NULL DEFAULT 0",
            "ALTER TABLE sessions ADD COLUMN synced_turns_hash TEXT NOT NULL DEFAULT ''",
            "ALTER TABLE sessions ADD COLUMN interrupted_req_id TEXT NOT NULL DEFAULT ''",
            "ALTER TABLE sessions ADD COLUMN interrupted_resp_id TEXT NOT NULL DEFAULT ''",
            "ALTER TABLE sessions ADD COLUMN interrupted_turn_count INTEGER NOT NULL DEFAULT 0",
            "ALTER TABLE sessions ADD COLUMN interrupted_turns_hash TEXT NOT NULL DEFAULT ''",
            "ALTER TABLE sessions ADD COLUMN conv_base_msg_idx INTEGER NOT NULL DEFAULT 0",
            "ALTER TABLE sessions ADD COLUMN context_tokens INTEGER NOT NULL DEFAULT 0",
            "ALTER TABLE sessions ADD COLUMN compacted INTEGER NOT NULL DEFAULT 0",
            "ALTER TABLE sessions ADD COLUMN veh_mcp_tools_hash TEXT NOT NULL DEFAULT ''",
            "ALTER TABLE sessions DROP COLUMN branch_heads_json",
        ):
            try:
                conn.execute(col_ddl)
            except sqlite3.Error:
                pass
        for idx_ddl in (
            "CREATE INDEX IF NOT EXISTS idx_invocations_public_tool_call_id "
            "ON invocations (public_tool_call_id, updated_at DESC)",
            "CREATE INDEX IF NOT EXISTS idx_invocations_run_id ON invocations (run_id)",
            "CREATE INDEX IF NOT EXISTS idx_tool_hop_user_counts_updated_at "
            "ON tool_hop_user_counts (updated_at DESC, hop_key)",
        ):
            try:
                conn.execute(idx_ddl)
            except sqlite3.Error as exc:
                _llm_log.warning("DSH state DB index init skipped: %s", exc)
        conn.commit()
        self._conn = conn
        return conn

    def reset_for_tests(self) -> None:
        """Wipe the store for tests, but never the developer's live database.

        Self-tests used to delete every row of `~/.voice-edge/gemini_dsh_state.sqlite3`,
        which destroyed real session parents and made the next turn open a brand-new
        Gemini conversation after a restart. Tests must point `VE_GEMINI_STATE_DB` at a
        temp file; the live store is only cleared with an explicit override.
        """
        default_live_db = (
            Path("~/.voice-edge/gemini_dsh_state.sqlite3").expanduser().resolve()
        )
        if self.db_path.resolve() == default_live_db and not _ve_env_flag(
            "VE_ALLOW_STATE_DB_RESET"
        ):
            _llm_log.warning(
                "reset_for_tests ignored for live state db: %s", self.db_path
            )
            return
        with self._TOOL_HOP_RAM_LOCK:
            _m_ve_gemini_common_models._ROBIN_TOOL_HOP_USER_COUNTS.clear()
            _m_ve_gemini_common_models._AIS_TOOL_HOP_USER_COUNTS.clear()
        with self._lock:
            self._tool_hop_max_entries = self._TOOL_HOP_USER_COUNTS_MAX_ENTRIES
            self._tool_hop_touch_ts.clear()
            self._tool_hop_row_count = None
            self._tool_hop_writes_since_prune = 0
            if self._conn is not None:
                try:
                    self._conn.executescript(
                        """
                        DELETE FROM sessions;
                        DELETE FROM runs;
                        DELETE FROM state_events;
                        DELETE FROM thought_rows;
                        DELETE FROM invocations;
                        DELETE FROM outbound_actions;
                        DELETE FROM delivery_cursors;
                        DELETE FROM account_modes;
                        DELETE FROM tool_hop_user_counts;
                        """
                    )
                    self._conn.commit()
                except sqlite3.Error:
                    pass

    def get_session(self, session_key: str) -> dict[str, Any] | None:
        with self._lock:
            conn = self._ensure_conn()
            row = conn.execute(
                "SELECT * FROM sessions WHERE session_key = ?", (session_key,)
            ).fetchone()
            return dict(row) if row is not None else None

    def find_session(
        self,
        *,
        full_key: str = "",
        boot_key: str = "",
        session_key: str = "",
        principal_id: str = "",
    ) -> dict[str, Any] | None:
        """Look up a session in SQLite by `session_key -> full_key -> boot_key`, optionally scoped by `principal_id`."""
        with self._lock:
            conn = self._ensure_conn()
            if session_key and "::fork::" in session_key:
                if principal_id:
                    row = conn.execute(
                        "SELECT * FROM sessions WHERE session_key = ? AND principal_id = ? LIMIT 1",
                        (session_key, principal_id),
                    ).fetchone()
                else:
                    row = conn.execute(
                        "SELECT * FROM sessions WHERE session_key = ? LIMIT 1",
                        (session_key,),
                    ).fetchone()
                if row is not None:
                    return dict(row)
                return None
            if full_key:
                if principal_id:
                    row = conn.execute(
                        "SELECT * FROM sessions WHERE (full_key = ? OR session_key = ?) AND principal_id = ? AND session_key NOT LIKE '%::fork::%' ORDER BY updated_at DESC LIMIT 1",
                        (full_key, full_key, principal_id),
                    ).fetchone()
                else:
                    row = conn.execute(
                        "SELECT * FROM sessions WHERE (full_key = ? OR session_key = ?) AND session_key NOT LIKE '%::fork::%' ORDER BY updated_at DESC LIMIT 1",
                        (full_key, full_key),
                    ).fetchone()
                if row is not None:
                    return dict(row)
            if boot_key:
                if principal_id:
                    row = conn.execute(
                        "SELECT * FROM sessions WHERE (boot_key = ? OR session_key = ?) AND principal_id = ? AND session_key NOT LIKE '%::fork::%' ORDER BY updated_at DESC LIMIT 1",
                        (boot_key, boot_key, principal_id),
                    ).fetchone()
                else:
                    row = conn.execute(
                        "SELECT * FROM sessions WHERE (boot_key = ? OR session_key = ?) AND session_key NOT LIKE '%::fork::%' ORDER BY updated_at DESC LIMIT 1",
                        (boot_key, boot_key),
                    ).fetchone()
                if row is not None:
                    return dict(row)
            if session_key:
                if principal_id:
                    row = conn.execute(
                        "SELECT * FROM sessions WHERE session_key = ? AND principal_id = ? LIMIT 1",
                        (session_key, principal_id),
                    ).fetchone()
                else:
                    row = conn.execute(
                        "SELECT * FROM sessions WHERE session_key = ? LIMIT 1",
                        (session_key,),
                    ).fetchone()
                if row is not None:
                    return dict(row)
            return None

    def list_sessions_by_lineage(
        self,
        *,
        full_key: str = "",
        boot_key: str = "",
        principal_id: str = "",
    ) -> list[dict[str, Any]]:
        """Return all root and `::fork::` branch rows sharing `full_key` or `boot_key` for `principal_id`."""
        clauses: list[str] = []
        params: list[Any] = []
        if full_key:
            clauses.append("(full_key = ? OR session_key = ? OR session_key LIKE ?)")
            params.extend([full_key, full_key, f"{full_key}::fork::%"])
        if boot_key:
            clauses.append("(boot_key = ? OR session_key = ? OR session_key LIKE ?)")
            params.extend([boot_key, boot_key, f"{boot_key}::fork::%"])
        if not clauses:
            return []
        where_sql = "(" + " OR ".join(clauses) + ")"
        if principal_id:
            where_sql += " AND principal_id = ?"
            params.append(principal_id)
        with self._lock:
            conn = self._ensure_conn()
            rows = conn.execute(
                f"SELECT * FROM sessions WHERE {where_sql} ORDER BY updated_at DESC",
                tuple(params),
            ).fetchall()
            return [dict(r) for r in rows]

    def upsert_session(
        self,
        *,
        session_key: str,
        client_session_id: str,
        principal_id: str,
        boot_key: str = "",
        full_key: str = "",
        conversation_id: str = "",
        parent_req_id: str = "",
        parent_resp_id: str = "",
        binding_state: str = "provisional",
        title: str = "",
        dsh_sandbox_mode: str = "workspace-write",
        dsh_approval_policy: str = "ask",
        connected_folders: Sequence[str] | None = None,
        active_run_id: str = "",
        owner_epoch: int = 1,
        synced_turn_count: int = 0,
        synced_turns_hash: str = "",
        interrupted_req_id: str = "",
        interrupted_resp_id: str = "",
        interrupted_turn_count: int = 0,
        interrupted_turns_hash: str = "",
        conv_base_msg_idx: int = 0,
        context_tokens: int = 0,
        compacted: bool = False,
        veh_mcp_tools_hash: str = "",
    ) -> None:
        folders_json = json.dumps(list(connected_folders or []), ensure_ascii=False)
        now = time.time()
        norm_binding = (
            "committed"
            if binding_state == "committed" and bool(parent_resp_id)
            else "provisional"
        )
        with self._lock:
            conn = self._ensure_conn()
            existing_row = None
            if "::fork::" not in session_key:
                if bool(full_key) and session_key == full_key:
                    existing_row = conn.execute(
                        "SELECT session_key FROM sessions WHERE (full_key = ? OR session_key = ?) AND principal_id = ? AND session_key NOT LIKE '%::fork::%' ORDER BY updated_at DESC LIMIT 1",
                        (full_key, full_key, principal_id),
                    ).fetchone()
                    if existing_row is None and boot_key:
                        if conversation_id:
                            existing_row = conn.execute(
                                "SELECT session_key FROM sessions WHERE (boot_key = ? OR session_key = ?) AND full_key = '' AND (conversation_id = '' OR conversation_id = ?) AND principal_id = ? AND session_key NOT LIKE '%::fork::%' ORDER BY updated_at DESC LIMIT 1",
                                (boot_key, boot_key, conversation_id, principal_id),
                            ).fetchone()
                        else:
                            existing_row = conn.execute(
                                "SELECT session_key FROM sessions WHERE (boot_key = ? OR session_key = ?) AND full_key = '' AND principal_id = ? AND session_key NOT LIKE '%::fork::%' ORDER BY updated_at DESC LIMIT 1",
                                (boot_key, boot_key, principal_id),
                            ).fetchone()
                elif boot_key and conversation_id:
                    existing_row = conn.execute(
                        "SELECT session_key FROM sessions WHERE (boot_key = ? OR session_key = ?) AND conversation_id = ? AND principal_id = ? AND session_key != ? AND session_key NOT LIKE '%::fork::%' ORDER BY updated_at DESC LIMIT 1",
                        (
                            boot_key,
                            boot_key,
                            conversation_id,
                            principal_id,
                            session_key,
                        ),
                    ).fetchone()
                if (
                    existing_row is not None
                    and str(existing_row["session_key"]) != session_key
                ):
                    old_sk = str(existing_row["session_key"])
                    conn.execute(
                        "DELETE FROM sessions WHERE session_key = ? AND principal_id = ?",
                        (old_sk, principal_id),
                    )
            conn.execute(
                """
                INSERT INTO sessions (
                    session_key, client_session_id, principal_id,
                    boot_key, full_key, conversation_id, parent_req_id, parent_resp_id,
                    binding_state, title, dsh_sandbox_mode, dsh_approval_policy,
                    connected_folders_json, active_run_id, owner_epoch,
                    synced_turn_count, synced_turns_hash,
                    interrupted_req_id, interrupted_resp_id, interrupted_turn_count, interrupted_turns_hash,
                    conv_base_msg_idx, context_tokens, compacted, veh_mcp_tools_hash, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(session_key) DO UPDATE SET
                    client_session_id = excluded.client_session_id,
                    principal_id = excluded.principal_id,
                    boot_key = CASE WHEN excluded.boot_key != '' THEN excluded.boot_key ELSE sessions.boot_key END,
                    full_key = CASE WHEN excluded.full_key != '' THEN excluded.full_key ELSE sessions.full_key END,
                    conversation_id = CASE WHEN excluded.conversation_id != '' THEN excluded.conversation_id ELSE sessions.conversation_id END,
                    parent_req_id = CASE WHEN excluded.parent_req_id != '' THEN excluded.parent_req_id ELSE sessions.parent_req_id END,
                    parent_resp_id = CASE WHEN excluded.parent_resp_id != '' THEN excluded.parent_resp_id WHEN excluded.parent_req_id = sessions.parent_req_id THEN sessions.parent_resp_id ELSE '' END,
                    binding_state = CASE WHEN excluded.parent_req_id = sessions.parent_req_id AND sessions.binding_state = 'committed' AND sessions.parent_resp_id != '' AND excluded.binding_state = 'provisional' THEN 'committed' ELSE excluded.binding_state END,
                    title = CASE WHEN excluded.title != '' THEN excluded.title ELSE sessions.title END,
                    dsh_sandbox_mode = excluded.dsh_sandbox_mode,
                    dsh_approval_policy = excluded.dsh_approval_policy,
                    connected_folders_json = excluded.connected_folders_json,
                    active_run_id = excluded.active_run_id,
                    owner_epoch = excluded.owner_epoch,
                    synced_turn_count = CASE WHEN excluded.synced_turn_count > 0 THEN excluded.synced_turn_count ELSE sessions.synced_turn_count END,
                    synced_turns_hash = CASE WHEN excluded.synced_turns_hash != '' THEN excluded.synced_turns_hash ELSE sessions.synced_turns_hash END,
                    interrupted_req_id = excluded.interrupted_req_id,
                    interrupted_resp_id = excluded.interrupted_resp_id,
                    interrupted_turn_count = excluded.interrupted_turn_count,
                    interrupted_turns_hash = excluded.interrupted_turns_hash,
                    conv_base_msg_idx = CASE WHEN sessions.conversation_id != '' AND excluded.conversation_id = sessions.conversation_id AND sessions.conv_base_msg_idx > 0 AND excluded.conv_base_msg_idx > sessions.conv_base_msg_idx THEN sessions.conv_base_msg_idx WHEN excluded.conv_base_msg_idx >= 0 THEN excluded.conv_base_msg_idx ELSE sessions.conv_base_msg_idx END,
                    context_tokens = CASE WHEN sessions.conversation_id != '' AND excluded.conversation_id = sessions.conversation_id AND excluded.context_tokens > sessions.context_tokens THEN excluded.context_tokens WHEN (sessions.conversation_id = '' OR excluded.conversation_id != sessions.conversation_id) AND excluded.context_tokens > 0 THEN excluded.context_tokens ELSE sessions.context_tokens END,
                    compacted = CASE WHEN excluded.compacted > 0 THEN 1 ELSE sessions.compacted END,
                    veh_mcp_tools_hash = CASE WHEN sessions.conversation_id != '' AND excluded.conversation_id != '' AND excluded.conversation_id != sessions.conversation_id THEN excluded.veh_mcp_tools_hash WHEN excluded.veh_mcp_tools_hash != '' THEN excluded.veh_mcp_tools_hash ELSE sessions.veh_mcp_tools_hash END,
                    updated_at = excluded.updated_at
                """,
                (
                    session_key,
                    client_session_id,
                    principal_id,
                    boot_key,
                    full_key,
                    conversation_id,
                    parent_req_id,
                    parent_resp_id,
                    norm_binding,
                    title,
                    dsh_sandbox_mode,
                    dsh_approval_policy,
                    folders_json,
                    active_run_id,
                    owner_epoch,
                    int(synced_turn_count),
                    str(synced_turns_hash or ""),
                    str(interrupted_req_id or ""),
                    str(interrupted_resp_id or ""),
                    int(interrupted_turn_count or 0),
                    str(interrupted_turns_hash or ""),
                    int(conv_base_msg_idx),
                    int(context_tokens),
                    1 if compacted else 0,
                    str(veh_mcp_tools_hash or ""),
                    now,
                ),
            )
            conn.commit()

    def delete_provisional_session(
        self,
        *keys: str,
        request_id: str = "",
        conversation_id: str = "",
        owner_epoch: int = 0,
    ) -> None:
        """CAS-delete uncommitted `provisional` session rows owned by `(request_id, owner_epoch)`."""
        clean_keys = [str(k or "").strip() for k in keys if str(k or "").strip()]
        req_id = str(request_id or "").strip()
        conv_id = str(conversation_id or "").strip()
        epoch = int(owner_epoch or 0)
        if not clean_keys and not req_id and not conv_id:
            return
        with self._lock:
            conn = self._ensure_conn()
            if req_id:
                for sk in clean_keys:
                    if epoch > 0:
                        conn.execute(
                            "DELETE FROM sessions WHERE (session_key = ? OR boot_key = ? OR full_key = ? OR client_session_id = ?) "
                            "AND binding_state = 'provisional' "
                            "AND ((parent_req_id = ? AND (owner_epoch = 0 OR owner_epoch = ?)) OR (parent_req_id = '' AND owner_epoch = ?))",
                            (sk, sk, sk, sk, req_id, epoch, epoch),
                        )
                    else:
                        conn.execute(
                            "DELETE FROM sessions WHERE (session_key = ? OR boot_key = ? OR full_key = ? OR client_session_id = ?) "
                            "AND binding_state = 'provisional' AND parent_req_id = ?",
                            (sk, sk, sk, sk, req_id),
                        )
                if epoch > 0:
                    conn.execute(
                        "DELETE FROM sessions WHERE parent_req_id = ? AND binding_state = 'provisional' AND (owner_epoch = 0 OR owner_epoch = ?)",
                        (req_id, epoch),
                    )
                else:
                    conn.execute(
                        "DELETE FROM sessions WHERE parent_req_id = ? AND binding_state = 'provisional'",
                        (req_id,),
                    )
            else:
                for sk in clean_keys:
                    if epoch > 0:
                        conn.execute(
                            "DELETE FROM sessions WHERE (session_key = ? OR boot_key = ? OR full_key = ? OR client_session_id = ?) "
                            "AND binding_state = 'provisional' AND parent_req_id = '' AND owner_epoch = ?",
                            (sk, sk, sk, sk, epoch),
                        )
                    elif conv_id:
                        conn.execute(
                            "DELETE FROM sessions WHERE (session_key = ? OR boot_key = ? OR full_key = ? OR client_session_id = ?) "
                            "AND binding_state = 'provisional' AND parent_req_id = '' AND (conversation_id = '' OR conversation_id = ?)",
                            (sk, sk, sk, sk, conv_id),
                        )
                    else:
                        conn.execute(
                            "DELETE FROM sessions WHERE (session_key = ? OR boot_key = ? OR full_key = ? OR client_session_id = ?) "
                            "AND binding_state = 'provisional' AND parent_req_id = ''",
                            (sk, sk, sk, sk),
                        )
                if conv_id:
                    if epoch > 0:
                        conn.execute(
                            "DELETE FROM sessions WHERE conversation_id = ? AND binding_state = 'provisional' AND parent_req_id = '' AND owner_epoch = ?",
                            (conv_id, epoch),
                        )
                    else:
                        conn.execute(
                            "DELETE FROM sessions WHERE conversation_id = ? AND binding_state = 'provisional' AND parent_req_id = ''",
                            (conv_id,),
                        )
            conn.commit()

    def get_invocation_result_by_public_id(
        self, public_tool_call_id: str
    ) -> tuple[str, str] | None:
        """Look up `(dsh_tool_name, result_str)` from SQLite `invocations` when in-memory cache is cold after restart."""
        tc_id = str(public_tool_call_id or "").strip()
        if not tc_id:
            return None
        with self._lock:
            conn = self._ensure_conn()
            row = conn.execute(
                "SELECT dsh_tool_name, result_str FROM invocations WHERE public_tool_call_id = ? AND result_str != '' ORDER BY updated_at DESC LIMIT 1",
                (tc_id,),
            ).fetchone()
            if row is None:
                return None
            return str(row["dsh_tool_name"] or ""), str(row["result_str"] or "")

    def save_run(self, run: RobinRunStateProtocol) -> None:
        now = time.time()
        folders_json = json.dumps(list(run.connected_folders), ensure_ascii=False)
        with self._lock:
            conn = self._ensure_conn()
            conn.execute(
                """
                INSERT INTO runs (
                    run_id, session_key, submission_attempt,
                    parent_conv_id, parent_req_id, parent_resp_id,
                    request_id, response_id, connected_folders_json,
                    submission_state, execution_state, outcome_state,
                    cancellation_state, finalization_state, attachment_state,
                    pq_transport_state, ert_transport_state, projection_conflict,
                    updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(run_id) DO UPDATE SET
                    request_id = excluded.request_id,
                    response_id = excluded.response_id,
                    submission_state = excluded.submission_state,
                    execution_state = excluded.execution_state,
                    outcome_state = excluded.outcome_state,
                    cancellation_state = excluded.cancellation_state,
                    finalization_state = excluded.finalization_state,
                    attachment_state = excluded.attachment_state,
                    pq_transport_state = excluded.pq_transport_state,
                    ert_transport_state = excluded.ert_transport_state,
                    projection_conflict = excluded.projection_conflict,
                    updated_at = excluded.updated_at
                """,
                (
                    run.run_id,
                    run.session_key,
                    run.submission_attempt,
                    run.parent_conv_id,
                    run.parent_req_id,
                    run.parent_resp_id,
                    run.request_id,
                    run.response_id,
                    folders_json,
                    run.submission_state,
                    run.execution_state,
                    run.outcome_state,
                    run.cancellation_state,
                    run.finalization_state,
                    run.attachment_state,
                    run.pq_transport_state,
                    run.ert_transport_state,
                    1 if run.state_tape.projection_conflict else 0,
                    now,
                ),
            )
            conn.execute(
                """
                INSERT INTO delivery_cursors (
                    run_id, thought_char_offset, answer_char_offset,
                    projection_revision, updated_at
                ) VALUES (?, ?, ?, ?, ?)
                ON CONFLICT(run_id) DO UPDATE SET
                    thought_char_offset = excluded.thought_char_offset,
                    answer_char_offset = excluded.answer_char_offset,
                    projection_revision = excluded.projection_revision,
                    updated_at = excluded.updated_at
                """,
                (
                    run.run_id,
                    run.thought_projector.delivered_char_offset,
                    run.answer_projector.delivered_char_offset,
                    run.thought_projector.revision,
                    now,
                ),
            )
            for entry in run.state_tape.entries:
                conn.execute(
                    """
                    INSERT OR IGNORE INTO state_events (
                        run_id, state_seq, source, response_id, raw_bytes
                    ) VALUES (?, ?, ?, ?, ?)
                    """,
                    (
                        run.run_id,
                        entry.state_seq,
                        entry.source,
                        entry.response_id,
                        sqlite3.Binary(entry.raw_bytes),
                    ),
                )
            for row in run.thought_projector.rows:
                conn.execute(
                    """
                    INSERT INTO thought_rows (
                        run_id, row_idx, state_seq, kind, call_id,
                        display_text, raw_status, revision
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                    ON CONFLICT(run_id, row_idx) DO UPDATE SET
                        display_text = excluded.display_text,
                        raw_status = excluded.raw_status,
                        revision = excluded.revision
                    """,
                    (
                        run.run_id,
                        row.row_idx,
                        row.state_seq,
                        row.kind,
                        row.call_id,
                        row.text,
                        row.raw_status,
                        row.revision,
                    ),
                )
            for inv in run.tool_ledger.invocations.values():
                conn.execute(
                    """
                    INSERT INTO invocations (
                        invocation_id, run_id, wire_call_id, wire_call_id_present,
                        public_tool_call_id, orig_call_name, dsh_tool_name,
                        mcp_server, mcp_tool, orig_args_json, adapted_args_json,
                        status, result_str, updated_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    ON CONFLICT(invocation_id) DO UPDATE SET
                        status = excluded.status,
                        result_str = excluded.result_str,
                        updated_at = excluded.updated_at
                    """,
                    (
                        inv.invocation_id,
                        run.run_id,
                        inv.wire_call_id,
                        1 if inv.wire_call_id_present else 0,
                        inv.public_tool_call_id,
                        inv.orig_call_name,
                        inv.dsh_tool_name,
                        inv.mcp_server,
                        inv.mcp_tool,
                        json.dumps(inv.orig_args, ensure_ascii=False),
                        json.dumps(inv.adapted_args, ensure_ascii=False),
                        inv.status,
                        inv.result_str,
                        now,
                    ),
                )
            conn.commit()

    def record_outbound_action(
        self,
        *,
        run_id: str,
        action_type: str,
        target_conv_id: str = "",
        target_req_id: str = "",
        status: str = "SENT",
    ) -> None:
        with self._lock:
            conn = self._ensure_conn()
            conn.execute(
                """
                INSERT INTO outbound_actions (
                    action_id, run_id, action_type, target_conv_id,
                    target_req_id, status, created_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    f"act_{uuid.uuid4().hex[:12]}",
                    run_id,
                    action_type,
                    target_conv_id,
                    target_req_id,
                    status,
                    time.time(),
                ),
            )
            conn.commit()

    def save_account_modes(
        self,
        *,
        scope_keys: Sequence[str],
        default_mode_id: str,
        modes_by_category: dict[int, str],
        policy_name: str = "",
        policy_configs: list[dict[str, Any]] | None = None,
        attachment_limits: dict[str, int | float] | None = None,
    ) -> None:
        clean_keys = [str(k).strip() for k in scope_keys if str(k).strip()]
        if not clean_keys or (not default_mode_id and not modes_by_category):
            return
        modes_json = json.dumps(
            {
                str(int(k)): str(v).strip()
                for k, v in modes_by_category.items()
                if int(k) > 0 and str(v).strip()
            },
            ensure_ascii=False,
        )
        pol_json = json.dumps(list(policy_configs or []), ensure_ascii=False)
        lim_json = json.dumps(dict(attachment_limits or {}), ensure_ascii=False)
        now = time.time()
        with self._lock:
            conn = self._ensure_conn()
            for key in clean_keys:
                conn.execute(
                    """
                    INSERT INTO account_modes (
                        scope_key, default_mode_id, modes_by_category_json,
                        policy_name, policy_configs_json, attachment_limits_json, updated_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?)
                    ON CONFLICT(scope_key) DO UPDATE SET
                        default_mode_id = excluded.default_mode_id,
                        modes_by_category_json = excluded.modes_by_category_json,
                        policy_name = CASE
                            WHEN excluded.policy_name != '' THEN excluded.policy_name
                            ELSE account_modes.policy_name
                        END,
                        policy_configs_json = CASE
                            WHEN excluded.policy_configs_json != '[]' THEN excluded.policy_configs_json
                            ELSE account_modes.policy_configs_json
                        END,
                        attachment_limits_json = CASE
                            WHEN excluded.attachment_limits_json != '{}' THEN excluded.attachment_limits_json
                            ELSE account_modes.attachment_limits_json
                        END,
                        updated_at = excluded.updated_at
                    """,
                    (
                        key,
                        str(default_mode_id or "").strip(),
                        modes_json,
                        str(policy_name or "").strip(),
                        pol_json,
                        lim_json,
                        now,
                    ),
                )
            conn.commit()

    def load_account_modes(self, *, scope_keys: Sequence[str]) -> dict[str, Any] | None:
        clean_keys = [str(k).strip() for k in scope_keys if str(k).strip()]
        if not clean_keys:
            return None
        with self._lock:
            conn = self._ensure_conn()
            for key in clean_keys:
                row = conn.execute(
                    "SELECT * FROM account_modes WHERE scope_key = ?", (key,)
                ).fetchone()
                if row is None:
                    continue
                try:
                    raw_modes = json.loads(row["modes_by_category_json"] or "{}")
                except Exception:
                    raw_modes = {}
                modes_by_cat: dict[int, str] = {}
                if isinstance(raw_modes, dict):
                    for k, v in raw_modes.items():
                        try:
                            cat_int = int(k)
                        except (TypeError, ValueError):
                            continue
                        v_str = str(v or "").strip()
                        if cat_int > 0 and v_str:
                            modes_by_cat[cat_int] = v_str
                default_mode = str(row["default_mode_id"] or "").strip()
                if not default_mode and not modes_by_cat:
                    continue
                try:
                    pol_cfgs = json.loads(row["policy_configs_json"] or "[]")
                except Exception:
                    pol_cfgs = []
                try:
                    att_lims = json.loads(row["attachment_limits_json"] or "{}")
                except Exception:
                    att_lims = {}
                return {
                    "scope_key": key,
                    "default_mode_id": default_mode,
                    "modes_by_category": modes_by_cat,
                    "policy_name": str(row["policy_name"] or "").strip(),
                    "policy_configs": pol_cfgs if isinstance(pol_cfgs, list) else [],
                    "attachment_limits": att_lims if isinstance(att_lims, dict) else {},
                }
        return None

    def delete_account_modes(self, *, scope_keys: Sequence[str]) -> None:
        clean_keys = [str(k).strip() for k in scope_keys if str(k).strip()]
        if not clean_keys:
            return
        with self._lock:
            conn = self._ensure_conn()
            for key in clean_keys:
                conn.execute("DELETE FROM account_modes WHERE scope_key = ?", (key,))
            conn.commit()

    def _prune_tool_hop_user_counts_locked(
        self, conn: sqlite3.Connection, written_count: int
    ) -> tuple[int, list[str]]:
        cap = max(1, int(self._tool_hop_max_entries))
        self._tool_hop_writes_since_prune += max(1, int(written_count))
        refreshed = False
        if (
            self._tool_hop_row_count is None
            or self._tool_hop_writes_since_prune >= self._TOOL_HOP_PRUNE_CHECK_INTERVAL
        ):
            cnt_row = conn.execute(
                "SELECT COUNT(*) FROM tool_hop_user_counts"
            ).fetchone()
            row_count = int(cnt_row[0]) if cnt_row is not None else 0
            self._tool_hop_writes_since_prune = 0
            refreshed = True
        else:
            row_count = self._tool_hop_row_count + max(1, int(written_count))
        evicted_keys: list[str] = []
        if row_count > cap:
            if refreshed:
                actual = row_count
            else:
                cnt_row2 = conn.execute(
                    "SELECT COUNT(*) FROM tool_hop_user_counts"
                ).fetchone()
                actual = int(cnt_row2[0]) if cnt_row2 is not None else 0
                self._tool_hop_writes_since_prune = 0
            if actual > cap:
                excess = actual - cap
                rows = conn.execute(
                    """
                    DELETE FROM tool_hop_user_counts
                    WHERE hop_key IN (
                        SELECT hop_key FROM tool_hop_user_counts
                        ORDER BY updated_at ASC, hop_key DESC
                        LIMIT ?
                    )
                    RETURNING hop_key
                    """,
                    (excess,),
                ).fetchall()
                evicted_keys = [str(r[0]) for r in rows]
                row_count = max(0, actual - len(evicted_keys))
            else:
                row_count = actual
        return row_count, evicted_keys

    def _finalize_tool_hop_touch_state_locked(
        self,
        touched_keys: Sequence[str],
        mono_now: float,
        new_row_count: int,
        evicted_keys: Sequence[str],
    ) -> None:
        self._tool_hop_row_count = new_row_count
        for k in touched_keys:
            self._tool_hop_touch_ts[k] = mono_now
        for ek in evicted_keys:
            self._tool_hop_touch_ts.pop(ek, None)
        cap = max(1, int(self._tool_hop_max_entries))
        if len(self._tool_hop_touch_ts) > cap * 2:
            newest = sorted(
                self._tool_hop_touch_ts.items(),
                key=lambda kv: kv[1],
                reverse=True,
            )[:cap]
            self._tool_hop_touch_ts = dict(newest)

    def upsert_tool_hop_user_count(self, hop_key: str, user_count: int) -> None:
        key = str(hop_key or "").strip()
        if not key:
            return
        with self._lock:
            conn = self._ensure_conn()
            wall_now = time.time()
            mono_now = time.monotonic()
            try:
                conn.execute(
                    """
                    INSERT INTO tool_hop_user_counts (hop_key, user_count, updated_at)
                    VALUES (?, ?, ?)
                    ON CONFLICT(hop_key) DO UPDATE SET
                        user_count = excluded.user_count,
                        updated_at = excluded.updated_at
                    """,
                    (key, int(user_count), wall_now),
                )
                new_cnt, evicted = self._prune_tool_hop_user_counts_locked(conn, 1)
                conn.commit()
            except sqlite3.Error:
                if conn.in_transaction:
                    conn.rollback()
                self._tool_hop_row_count = None
                raise
            self._finalize_tool_hop_touch_state_locked(
                (key,), mono_now, new_cnt, evicted
            )

    def touch_tool_hop_user_counts(
        self,
        items: Sequence[tuple[str, int]],
        *,
        min_interval_sec: float | None = None,
    ) -> int:
        deduped: dict[str, int] = {}
        for raw_key, raw_cnt in items:
            k = str(raw_key or "").strip()
            if k:
                deduped[k] = int(raw_cnt)
        if not deduped:
            return 0
        with self._lock:
            wall_now = time.time()
            mono_now = time.monotonic()
            interval = (
                self._TOOL_HOP_TOUCH_MIN_INTERVAL_SEC
                if min_interval_sec is None
                else max(0.0, float(min_interval_sec))
            )
            to_touch: list[tuple[str, int]] = []
            for k, cnt in deduped.items():
                prev_ts = self._tool_hop_touch_ts.get(k)
                if prev_ts is None or (mono_now - prev_ts) >= interval:
                    to_touch.append((k, cnt))
            if not to_touch:
                return 0
            conn = self._ensure_conn()
            try:
                conn.executemany(
                    """
                    INSERT INTO tool_hop_user_counts (hop_key, user_count, updated_at)
                    VALUES (?, ?, ?)
                    ON CONFLICT(hop_key) DO UPDATE SET
                        updated_at = excluded.updated_at
                    """,
                    [(k, cnt, wall_now) for k, cnt in to_touch],
                )
                new_cnt, evicted = self._prune_tool_hop_user_counts_locked(
                    conn, len(to_touch)
                )
                conn.commit()
            except sqlite3.Error:
                if conn.in_transaction:
                    conn.rollback()
                self._tool_hop_row_count = None
                raise
            self._finalize_tool_hop_touch_state_locked(
                [k for k, _ in to_touch], mono_now, new_cnt, evicted
            )
            return len(to_touch)

    def get_tool_hop_user_count(self, hop_key: str) -> int | None:
        key = str(hop_key or "").strip()
        if not key:
            return None
        with self._lock:
            conn = self._ensure_conn()
            row = conn.execute(
                "SELECT user_count FROM tool_hop_user_counts WHERE hop_key = ?",
                (key,),
            ).fetchone()
            if row is None:
                return None
            return int(row["user_count"])


_GEMINI_DSH_STORE: _GeminiDshStore | None = None


def get_dsh_store() -> _GeminiDshStore:
    """Return the active Gemini DSH SQLite store (lazy in split mode; honors patches)."""
    global _GEMINI_DSH_STORE
    if _GEMINI_DSH_STORE is None:
        _GEMINI_DSH_STORE = _GeminiDshStore()
    return _GEMINI_DSH_STORE


def set_dsh_store(store: _GeminiDshStore | None) -> _GeminiDshStore | None:
    """Set the active Gemini DSH SQLite store and return the previous instance."""
    global _GEMINI_DSH_STORE
    prev = _GEMINI_DSH_STORE
    _GEMINI_DSH_STORE = store
    return prev


_DSH_SYSTEM_REMINDER_BLOCK_RE = re.compile(
    r"<system-reminder>\s*.*?\s*</system-reminder>",
    flags=re.DOTALL | re.IGNORECASE,
)

_DSH_TIME_CONTEXT_BLOCK_RE = re.compile(
    r"(?:^|\r?\n\r?\n)Time[ \t]+sampled[ \t]+while[ \t]+preparing[ \t]+turn[ \t]+\d+,[ \t]*step[ \t]+\d+:[^\r\n]*(?:\r?\n(?:Browser[ \t]+time[ \t]+zone[ \t]+for[ \t]+this[ \t]+request:[^\r\n]*|Elapsed[ \t]+since[ \t]+the[ \t]+preceding[ \t]+(?:model-visible[ \t]+message|step[ \t]+context):[^\r\n]*))*",
    flags=re.IGNORECASE,
)

_DSH_TURN_STEP1_TIME_CTX_RE = re.compile(
    r"Time\s+sampled\s+while\s+preparing\s+turn\s+(?:[2-9]|\d{2,}),\s*step\s+1\s*:",
    flags=re.IGNORECASE,
)

_DSH_ANY_STEP1_TIME_CTX_RE = re.compile(
    r"Time\s+sampled\s+while\s+preparing\s+turn\s+\d+,\s*step\s+1\s*:",
    flags=re.IGNORECASE,
)

_DSH_APPROVAL_POLICY_CHANGED_FULL_RE = re.compile(
    r"^[ \t]*(?:The[ \t]*approval[ \t]+policy[ \t]+changed|The[ \t]+user[ \t]+changed[ \t]+the[ \t]+approval[ \t]+policy)"
    r'[ \t]+from[ \t]+"[^"\r\n]*"[ \t]+to[ \t]+"'
    r"(?P<target>read-only|workspace-write|danger-full-access|auto-review|auto|never|ask|on-request"
    r"|never[ \t]+ask[ \t]+the[ \t]+user[ \t]+for[ \t]+approval"
    r'|ask[ \t]+the[ \t]+user[ \t]+for[ \t]+approval)"'
    r"(?:[ \t]*\(changed[ \t]+by[ \t]+the[ \t]+user\))?\.?[ \t]*$",
    flags=re.IGNORECASE,
)

_DSH_COMPACTED_SUMMARY_RE = re.compile(
    r"<compacted-summary>\s*(.*?)\s*</compacted-summary>(?=[ \t]*(?:\r?\n|$))",
    flags=re.DOTALL | re.IGNORECASE,
)

_DSH_CHECKPOINT_PREAMBLE_RE = re.compile(
    r"This\s+is\s+an\s+automatically\s+generated\s+checkpoint\s+condensing\s+an\s+earlier\s+span\s+of\s+the\s+conversation",
    flags=re.IGNORECASE,
)

_DSH_FILE_HANDLE_PREFIX_RE = re.compile(
    r"^\s*(?:\[File\s+\"[^\"]*\"\s+\(\d+\s+bytes,\s+sha256:[0-9a-fA-F]+\):\s+verbatim\s+read-only\s+copy\s+saved\s+at\s+\"([^\"]+)\"\.[^\]]*\]\s*)+",
    flags=re.DOTALL,
)

_DSH_IMAGE_HANDLE_INLINE_RE = re.compile(
    r'Image\s+"([^"]*)"\s+\(sha256:([0-9a-fA-F]+)\);[^\n]*?Normalized\s+copy[^\n]*?:\s+"([^"]+)"[^\n]*?before\s+editing\.',
    flags=re.DOTALL,
)

_CJK_CHAR_RE = re.compile(r"[\u2e80-\u9fff\uf900-\ufaff\u3040-\u30ff\uac00-\ud7af]")


def _robin_estimate_tokens(text: str) -> int:
    """Estimate token count at 4 chars/token aligned with DSH's surface token meter."""
    if not text:
        return 0
    s = str(text)
    if not s.strip():
        return 0
    return max(1, (len(s) + 3) // 4)


def _dsh_parse_compaction_user_text(
    text: str,
) -> tuple[bool, str, str, str]:
    """Inspect user text for a DSH compaction checkpoint and `<compacted-summary>`.

    Returns `(is_compaction, checkpoint_block_with_single_summary, summary_inner, trailing_real_user_text)`.
    Also strips any inline `Assistant: <duplicate summary>` if the client flattened the checkpoint turn.
    """
    if not text:
        return False, "", "", ""
    m_sum = _DSH_COMPACTED_SUMMARY_RE.search(text)
    if m_sum is None and _DSH_CHECKPOINT_PREAMBLE_RE.search(text) is None:
        return False, "", "", ""
    if m_sum is None:
        return False, "", "", ""

    summary_inner = m_sum.group(1).strip()
    checkpoint_block = text[: m_sum.end()].strip()
    if checkpoint_block.startswith("User: "):
        checkpoint_block = checkpoint_block[len("User: ") :].strip()

    remainder = text[m_sum.end() :].strip()
    if remainder.startswith("Assistant:"):
        after_label = remainder[len("Assistant:") :].lstrip()
        m_dup = _DSH_COMPACTED_SUMMARY_RE.match(after_label)
        if m_dup is not None:
            after_label = after_label[m_dup.end() :].strip()
        elif summary_inner and after_label.startswith(summary_inner):
            after_label = after_label[len(summary_inner) :].strip()
        remainder = after_label

    if remainder.startswith("User: "):
        remainder = remainder[len("User: ") :].strip()
    return True, checkpoint_block, summary_inner, remainder


def _dsh_is_compaction_duplicate_assistant(
    assistant_text: str, summary_inner: str
) -> bool:
    """Return True when an `assistant` message is the verbatim duplicate of `<compacted-summary>`."""
    if not assistant_text or not summary_inner:
        return False
    a_clean = assistant_text.strip()
    m_sum = _DSH_COMPACTED_SUMMARY_RE.search(a_clean)
    if m_sum is not None:
        a_clean = m_sum.group(1).strip()
    norm_a = re.sub(r"\s+", " ", a_clean).strip()
    norm_s = re.sub(r"\s+", " ", summary_inner).strip()
    return bool(norm_a and norm_a == norm_s)


def _dsh_messages_has_compaction_checkpoint(messages: Sequence[Any]) -> bool:
    """Return True when `messages` contains a DSH `<compacted-summary>` checkpoint."""
    return bool(_dsh_latest_compaction_signature(messages))


_CONTINUE_FILE_CONTENT_SELF_CLOSING_RE = re.compile(
    r"^[ \t]*<file_content\b(?P<attrs>[^>\r\n]*)/>[ \t]*(?:\r?\n|\Z)",
    flags=re.IGNORECASE | re.MULTILINE,
)

_CONTINUE_FILE_CONTENT_BLOCK_RE = re.compile(
    r"^[ \t]*<file_content\b(?P<attrs>[^>\r\n]*)>[ \t]*\r?\n(?P<content>[\s\S]*?)^[ \t]*</file_content\s*>[ \t]*(?:\r?\n|\Z)",
    flags=re.IGNORECASE | re.MULTILINE,
)

_CONTINUE_FILE_PATH_ATTR_RE = re.compile(
    r"\bpath\s*=\s*(?:"
    r'"(?P<double>[^"]+)"|'
    r"'(?P<single>[^']+)'|"
    r"(?P<bare>[^\s>]+)"
    r")",
    flags=re.IGNORECASE,
)


def _dsh_extract_file_content_attr_path(attrs: str) -> str:
    """Extract the `path` attribute from `<file_content ...>` opening tag attributes (double-quoted, single-quoted, or bare)."""
    m = _CONTINUE_FILE_PATH_ATTR_RE.search(str(attrs or ""))
    if m is None:
        return ""
    raw_p = m.group("double") or m.group("single") or m.group("bare") or ""
    return raw_p.strip().rstrip("\\")


def _dsh_replace_file_content_blocks(text: str) -> str:
    """Replace line-anchored `<file_content ...>...</file_content>` and self-closing `<file_content .../>` blocks with `[file: path]` or `[file]`, matching Continue `replaceFileContentBlocks`."""
    s = str(text or "")
    if not s or "<file_content" not in s.lower():
        return s

    def _repl(m: re.Match[str]) -> str:
        p = _dsh_extract_file_content_attr_path(m.group("attrs"))
        return f"[file: {p}]" if p else "[file]"

    s = _CONTINUE_FILE_CONTENT_SELF_CLOSING_RE.sub(_repl, s)
    return _CONTINUE_FILE_CONTENT_BLOCK_RE.sub(_repl, s)


_FILE_PLACEHOLDER_TRAILING_WS_RE = re.compile(
    r"(\[file(?::\s*[^\]\r\n]+)?\])[ \t\r\n]+"
)


def _dsh_canonicalize_file_content_for_identity(text: str) -> str:
    """Collapse `<file_content>` blocks to `[file: path]` and normalize trailing whitespace after `[file: ...]` so single-part and multi-part replays hash identically."""
    s = _dsh_replace_file_content_blocks(str(text or ""))
    if "[file" in s:
        s = _FILE_PLACEHOLDER_TRAILING_WS_RE.sub(r"\1", s)
    return s


_CONTINUE_SYS_COMPACTION_SUMMARY_RE = re.compile(
    r"(?:^|\n\n)Previous\s+conversation\s+summary:\s*\n+\s*(.+)\Z",
    flags=re.DOTALL | re.IGNORECASE,
)


def _dsh_extract_continue_system_compaction_summary(messages: Sequence[Any]) -> str:
    """Return the normalized summary text from the latest Continue `Previous conversation summary:` system block, or `''`."""
    latest_sys_sig = ""
    for msg in messages or ():
        if not isinstance(msg, dict) or str(msg.get("role") or "") != "system":
            continue
        raw_sys = _dsh_extract_message_plain_text(msg)
        if not raw_sys:
            continue
        m_sum = _CONTINUE_SYS_COMPACTION_SUMMARY_RE.search(raw_sys)
        if m_sum is not None:
            sig = re.sub(r"\s+", " ", m_sum.group(1)).strip()
            if sig:
                latest_sys_sig = sig
    return latest_sys_sig


def _dsh_latest_compaction_signature(messages: Sequence[Any]) -> str:
    """Return the normalized summary text of the latest `<compacted-summary>` or Continue system compaction checkpoint in `messages`, or `''`."""
    latest_sig = ""
    for msg in messages or ():
        if not isinstance(msg, dict):
            continue
        role = str(msg.get("role") or "")
        if role == "system":
            raw_sys = _dsh_extract_message_plain_text(msg)
            if raw_sys:
                m_sum = _CONTINUE_SYS_COMPACTION_SUMMARY_RE.search(raw_sys)
                if m_sum is not None:
                    sig = re.sub(r"\s+", " ", m_sum.group(1)).strip()
                    if sig:
                        latest_sig = sig
        elif role == "user":
            raw = _dsh_extract_message_plain_text(msg)
            clean_u, _ = _dsh_split_user_text_and_context(raw)
            is_comp, _, comp_summary, _ = _dsh_parse_compaction_user_text(
                clean_u or raw
            )
            if is_comp and comp_summary:
                latest_sig = re.sub(r"\s+", " ", comp_summary).strip()
    return latest_sig


def _dsh_extract_message_plain_text(msg: Any) -> str:
    if not isinstance(msg, dict):
        return ""
    content = msg.get("content")
    if isinstance(content, str):
        return content.strip()
    if isinstance(content, list):
        parts: list[str] = []
        for item in content:
            if isinstance(item, dict) and str(
                item.get("type") or ""
            ).strip().lower() in (
                "text",
                "input_text",
            ):
                parts.append(str(item.get("text") or item.get("content") or ""))
            elif isinstance(item, str):
                parts.append(item)
        return "\n".join(parts).strip()
    return ""


_DSH_SINGLE_SYSTEM_REMINDER_RE = re.compile(
    r"\s*<system-reminder>(.*?)</system-reminder>\s*",
    flags=re.DOTALL | re.IGNORECASE,
)

_DSH_REMINDER_BRACKET_HEADER_RE = re.compile(r"^\[([^\[\]\r\n]{3,120})\]$")

_DSH_VE_WORD_BOUNDARY_RE = re.compile(r"\bve\b")

_DSH_WD_PATH_ATOM = (
    r'(?:"(?:/|~(?:/|(?=")))[^"\r\n]*"'
    r"|'(?:/|~(?:/|(?=')))[^'\r\n]*'"
    r"|`(?:/|~(?:/|(?=`)))[^`\r\n]*`"
    r'|(?:/|~(?:/|(?=\.?[ \t]*$)))[^\s"\'<>`,;()]*)'
)

_DSH_CUR_WD_DECL_RE = re.compile(
    rf"^[ \t]*Current[ \t]+working[ \t]+directory[ \t]*:[ \t]*{_DSH_WD_PATH_ATOM}\.?[ \t]*$",
    flags=re.IGNORECASE,
)

_DSH_ALT_WD_DECL_RE = re.compile(
    rf"^[ \t]*(?:Working[ \t]+directory[ \t]*:[ \t]*{_DSH_WD_PATH_ATOM}\.?|Your[ \t]+working[ \t]+directory[ \t]+is[ \t]+{_DSH_WD_PATH_ATOM}\.?)[ \t]*$",
    flags=re.IGNORECASE,
)

_DSH_WD_CHANGED_RE = re.compile(
    r'^[ \t]*The[ \t]+working[ \t]+directory[ \t]+(?:changed[ \t]+from[ \t]+"[^"\r\n]*"[ \t]+to|is[ \t]+now)[ \t]+"(?:/|~(?:/|(?=")))[^"\r\n]*"(?:[ \t]*\(changed[ \t]+by[ \t]+the[ \t]+user\))?\.?[ \t]*$',
    flags=re.IGNORECASE,
)

_DSH_TIME_HDR_RE = re.compile(
    r"^[ \t]*Time[ \t]+sampled[ \t]+while[ \t]+preparing[ \t]+turn[ \t]+\d+,[ \t]*step[ \t]+\d+:",
    flags=re.IGNORECASE,
)

_DSH_FILE_POLICY_LINE_RE = re.compile(
    r"^[ \t]*Current[ \t]+(?:VEH|DSH)[ \t]+file[ \t]+policy:[ \t]*(read-only|workspace-write|danger-full-access)(?:\.?[ \t]*$|\.[ \t]+(?:The[ \t]+(?:VEH|DSH)[ \t]+file[ \t]+sandbox\b|Session[ \t]+workspace:|Any[ \t]+available[ \t]+operation\b|Files[ \t]+under\b|Only[ \t]+files[ \t]+under\b|Modifications[ \t]+are\b|You[ \t]+(?:can|may)\b))",
    flags=re.IGNORECASE,
)

_DSH_SANDBOX_MODE_LINE_RE = re.compile(
    r"^[ \t]*Current[ \t]+sandbox[ \t]+mode:[ \t]*(read-only|workspace-write|danger-full-access)\.?[ \t]*$",
    flags=re.IGNORECASE,
)

_DSH_APPROVAL_PROMPTS_LINE_RE = re.compile(
    r"^[ \t]*Approval[ \t]+prompts[ \t]+are[ \t]+(disabled|enabled)[ \t]+in[ \t]+this[ \t]+session(?:\.?[ \t]*$|(?:\.[ \t]+|:[ \t]+)(?:Actions[ \t]+that[ \t]+require[ \t]+approval\b|Operations[ \t]+that[ \t]+require[ \t]+approval\b|The[ \t]+(?:VEH|DSH)[ \t]+|You[ \t]+(?:can|may)\b|Do[ \t]+not[ \t]+request[ \t]+sandbox[ \t]+escalation\b))",
    flags=re.IGNORECASE,
)

_DSH_APPROVAL_POLICY_LINE_RE = re.compile(
    r"^[ \t]*Approval[ \t]+policy:[ \t]*(ask|never|auto|auto-review|on-request)(?:\.?[ \t]*$|\.[ \t]+(?:Operations|Actions)[ \t]+that[ \t]+require[ \t]+approval\b)",
    flags=re.IGNORECASE,
)

_DSH_WS_POLICY_PATH_RE = re.compile(
    r'^[ \t]*Current[ \t]+(?:VEH|DSH)[ \t]+file[ \t]+policy:[ \t]*workspace-write\.[ \t]+(?=(?:The[ \t]+(?:VEH|DSH)[ \t]+file[ \t]+sandbox\b|Session[ \t]+workspace:|Any[ \t]+available[ \t]+operation\b|Files[ \t]+under\b|Only[ \t]+files[ \t]+under\b|Modifications[ \t]+are\b|You[ \t]+(?:can|may)\b))[^\r\n]*(?:under[ \t]+the[ \t]+)?session[ \t]+workspace:[ \t]*("(?:/|~(?:/|(?=")))[^"\r\n]*")',
    flags=re.IGNORECASE,
)


def _dsh_classify_runtime_line(
    line: str,
    *,
    include_changed: bool = False,
    allow_space_wd: bool = False,
) -> str:
    """Classify a single line into an allowlisted runtime tag or empty string."""
    stripped_low = line.strip().lower()
    if (
        not stripped_low
        or stripped_low == "user:"
        or stripped_low.startswith(
            (
                "browser time zone for this request:",
                "elapsed since the preceding model-visible message:",
                "elapsed since the preceding step context:",
            )
        )
    ):
        return "aux"
    if (
        re.match(
            r"^[ \t]*Current[ \t]+runtime[ \t]+context(?:\.[ \t]*(?:This[ \t]+snapshot[ \t]+supersedes[ \t]+earlier[ \t]+runtime-context[ \t]+snapshots\.?)?|:[ \t]*)[ \t]*$",
            line,
            flags=re.IGNORECASE,
        )
        is not None
        or re.match(
            r"^[ \t]*The[ \t]+following[ \t]+information[ \t]+describes[ \t]+your[ \t]+current[ \t]+session(?:\.(?:[ \t]+It[ \t]+replaces[ \t]+earlier[ \t]+versions[ \t]+of[ \t]+this[ \t]+context(?:,[ \t]+including[ \t]+any[ \t]+retained[ \t]+in[ \t]+conversation[ \t]+summaries)?\.?)?|:)[ \t]*$",
            line,
            flags=re.IGNORECASE,
        )
        is not None
    ):
        return "snapshot_hdr"
    if (
        re.match(
            r"^[ \t]*Current[ \t]+runtime[ \t]+context:[ \t]*none\.[ \t]+Earlier[ \t]+runtime-context[ \t]+snapshots[ \t]+no[ \t]+longer[ \t]+apply\.?[ \t]*$",
            line,
            flags=re.IGNORECASE,
        )
        is not None
    ):
        return "cleared"
    if (
        _DSH_APPROVAL_PROMPTS_LINE_RE.match(line) is not None
        or _DSH_FILE_POLICY_LINE_RE.match(line) is not None
        or _DSH_SANDBOX_MODE_LINE_RE.match(line) is not None
        or _DSH_APPROVAL_POLICY_LINE_RE.match(line) is not None
        or (
            include_changed
            and _DSH_APPROVAL_POLICY_CHANGED_FULL_RE.fullmatch(line) is not None
        )
    ):
        return "policy"
    if "\\n" not in line and "\\r" not in line:
        if _DSH_CUR_WD_DECL_RE.match(line) is not None or (
            include_changed
            and (
                _DSH_ALT_WD_DECL_RE.match(line) is not None
                or _DSH_WD_CHANGED_RE.match(line) is not None
            )
        ):
            return "wd"
        if allow_space_wd:
            line_r = line.rstrip(" \t")
            space_path_atom = (
                r'(?:"(?:/|~(?:/|(?=")))[^"\r\n]*"'
                r"|'(?:/|~(?:/|(?=')))[^'\r\n]*'"
                r"|`(?:/|~(?:/|(?=`)))[^`\r\n]*`"
                r'|(?:/|~(?:/|(?=\.?$)))[^\r\n"\'<>`,;()?!]*)'
            )
            m_sp = re.match(
                rf"^[ \t]*Current[ \t]+working[ \t]+directory[ \t]*:[ \t]*({space_path_atom})\.?$",
                line_r,
                flags=re.IGNORECASE,
            )
            if m_sp is None and include_changed:
                m_sp = re.match(
                    rf"^[ \t]*(?:Working[ \t]+directory[ \t]*:[ \t]*({space_path_atom})\.?|Your[ \t]+working[ \t]+directory[ \t]+is[ \t]+({space_path_atom})\.?)$",
                    line_r,
                    flags=re.IGNORECASE,
                )
            if m_sp is not None:
                cand_sp = (
                    m_sp.group(1)
                    if m_sp.lastindex == 1
                    else (m_sp.group(1) or m_sp.group(2) or "")
                ).strip()
                is_q = (
                    len(cand_sp) >= 2
                    and cand_sp[0] in ('"', "'", "`")
                    and cand_sp[-1] == cand_sp[0]
                )
                if is_q or re.search(r"\.[ \t]|[ \t]+-[ \t]+", cand_sp) is None:
                    return "wd"
    if _DSH_TIME_HDR_RE.match(line) is not None:
        return "time"
    return ""


def _dsh_is_pure_runtime_block(
    block_text: str,
    *,
    include_changed: bool = False,
    allow_header_only: bool = False,
) -> bool:
    """Return True when all non-empty lines are allowlisted runtime lines with at least one primary line."""
    has_primary = False
    has_header = False
    for ln in block_text.splitlines():
        if not ln.strip():
            continue
        cls = _dsh_classify_runtime_line(ln, include_changed=include_changed)
        if not cls:
            return False
        if cls in ("policy", "wd", "time", "cleared"):
            has_primary = True
        elif cls == "snapshot_hdr":
            has_header = True
    return has_primary or (allow_header_only and has_header)


def _dsh_scan_tail_runtime_offset(
    seg_text: str, *, include_changed: bool = False
) -> int | None:
    """Scan backward over `seg_text` lines and return the start offset of a trailing pure runtime suffix."""
    lines = seg_text.splitlines(keepends=True)
    if not lines:
        return None
    offsets: list[int] = []
    off = 0
    for ln in lines:
        offsets.append(off)
        off += len(ln)
    tail_start: int | None = None
    for idx in range(len(lines) - 1, -1, -1):
        l_start = offsets[idx]
        ln_no_eol = lines[idx].rstrip("\r\n")
        cls = _dsh_classify_runtime_line(ln_no_eol, include_changed=include_changed)
        if cls in ("snapshot_hdr", "policy", "wd", "time", "cleared"):
            tail_start = l_start
            continue
        if cls == "aux":
            stripped = ln_no_eol.strip()
            if tail_start is not None and stripped and stripped.lower() != "user:":
                tail_start = l_start
            continue
        break
    if tail_start is not None and _dsh_is_pure_runtime_block(
        seg_text[tail_start:],
        include_changed=include_changed,
        allow_header_only=False,
    ):
        return tail_start
    return None


def _dsh_split_bare_runtime_chunks(
    blk: str, *, include_changed: bool = False
) -> list[str]:
    """Split a bare runtime block when it mixes time with policy/wd lines or emits cleared lines as standalone chunks."""
    blk_s = blk.strip()
    if not blk_s:
        return []
    line_classes: list[tuple[str, str]] = []
    has_time = False
    has_policy_or_wd = False
    has_cleared = False
    for ln in blk_s.splitlines():
        cls = _dsh_classify_runtime_line(ln, include_changed=include_changed)
        line_classes.append((ln, cls))
        if cls == "time":
            has_time = True
        elif cls in ("policy", "wd"):
            has_policy_or_wd = True
        elif cls == "cleared":
            has_cleared = True
    if any(
        not cls
        for ln, cls in line_classes
        if ln.strip() and ln.strip().lower() != "user:"
    ):
        return []
    non_empty_line_count = sum(1 for ln, _ in line_classes if ln.strip())
    if not (
        (has_time and has_policy_or_wd) or (has_cleared and non_empty_line_count > 1)
    ):
        if _dsh_is_pure_runtime_block(
            blk_s, include_changed=include_changed, allow_header_only=False
        ):
            return [blk_s]
        return []
    chunks: list[tuple[str, list[str]]] = []
    pending_aux: list[str] = []
    pending_hdr: list[str] = []
    for ln, cls in line_classes:
        stripped = ln.strip()
        if not stripped or stripped.lower() == "user:":
            continue
        if cls == "cleared":
            pending_hdr.clear()
            pending_aux.clear()
            chunks.append(("cleared", [ln]))
            continue
        if cls == "snapshot_hdr":
            if chunks and chunks[-1][0] == "non_time":
                chunks[-1][1].append(ln)
            else:
                pending_hdr.append(ln)
            continue
        if cls == "aux":
            if chunks and chunks[-1][0] == "time":
                chunks[-1][1].append(ln)
            else:
                pending_aux.append(ln)
            continue
        if cls == "time":
            if chunks and chunks[-1][0] == "time":
                if pending_aux:
                    chunks[-1][1].extend(pending_aux)
                    pending_aux.clear()
                chunks[-1][1].append(ln)
            else:
                grp_lines = [*pending_aux, ln]
                pending_aux.clear()
                chunks.append(("time", grp_lines))
        else:
            if chunks and chunks[-1][0] == "non_time":
                if pending_hdr:
                    chunks[-1][1].extend(pending_hdr)
                    pending_hdr.clear()
                chunks[-1][1].append(ln)
            else:
                grp_lines = [*pending_hdr, ln]
                pending_hdr.clear()
                chunks.append(("non_time", grp_lines))
    result: list[str] = []
    for _, grp_lines in chunks:
        chunk_text = "\n".join(grp_lines).strip()
        if chunk_text and _dsh_is_pure_runtime_block(
            chunk_text,
            include_changed=include_changed,
            allow_header_only=False,
        ):
            result.append(chunk_text)
    return result


def _dsh_classify_context_block(block: str) -> str:
    """Classify a `<system-reminder>` or bare runtime block into one of 7 allowlisted categories."""
    s = block.strip()
    if not s:
        return "none"
    is_reminder_wrapped = False
    if s.lower().startswith("<system-reminder>"):
        m_blk = _DSH_SINGLE_SYSTEM_REMINDER_RE.fullmatch(s)
        if m_blk is None:
            return "none"
        inner = m_blk.group(1)
        if _DSH_SYSTEM_REMINDER_BLOCK_RE.search(inner) is not None or any(
            ln.strip().lower() in ("<system-reminder>", "</system-reminder>")
            for ln in inner.splitlines()
        ):
            return "none"
        inner = inner.strip()
        is_reminder_wrapped = True
    else:
        inner = s
    if not inner:
        return "none"
    non_empty = [ln for ln in inner.splitlines() if ln.strip()]
    if not non_empty:
        return "none"
    low = inner.lower()
    first_stripped = non_empty[0].strip()
    first_line = first_stripped.lower()
    if _DSH_REMINDER_BRACKET_HEADER_RE.match(first_stripped) is not None:
        if (
            "the following workspace instructions may be relevant to your work" in low
            or "this complete workspace instruction baseline replaces all earlier workspace instruction baselines"
            in low
        ):
            return "workspace_static"
        return "none"
    first_cls = _dsh_classify_runtime_line(
        non_empty[0],
        include_changed=True,
        allow_space_wd=is_reminder_wrapped,
    )
    if first_cls != "snapshot_hdr" and (
        first_line.startswith(
            ("instructions from:", "additional instructions from:", "# agents.md")
        )
        or "the following workspace instructions may be relevant to your work" in low
        or "this complete workspace instruction baseline replaces all earlier workspace instruction baselines"
        in low
        or "workspace instructions were omitted or truncated to fit the configured byte budget"
        in low
        or "<available_skills>" in low
        or "</available_skills>" in low
        or "a skill is a reusable set of task-specific instructions" in low
        or "the available skill catalog changed" in low
        or "skill discovery is incomplete" in low
        or "no skills could be confirmed in this discovery attempt" in low
        or "no skills are currently available through the" in low
        or low == "available skills"
    ):
        return "workspace_static"
    if not first_cls:
        return "none"
    classes = [
        first_cls,
        *(
            _dsh_classify_runtime_line(
                ln,
                include_changed=True,
                allow_space_wd=is_reminder_wrapped,
            )
            for ln in non_empty[1:]
        ),
    ]
    if classes == ["cleared"]:
        return "runtime_cleared"
    if "cleared" in classes:
        return "none"
    all_known = all(c != "" for c in classes)
    if first_cls == "snapshot_hdr" and len(non_empty) > 1:
        if "policy" in classes[1:]:
            if all(
                c != "policy"
                or _DSH_APPROVAL_POLICY_CHANGED_FULL_RE.fullmatch(ln) is not None
                for ln, c in zip(non_empty[1:], classes[1:], strict=True)
            ):
                return "policy_notice"
            return "policy_snapshot"
        if "wd" in classes[1:]:
            return "wd_notice"
        if all_known and "time" in classes[1:]:
            return "time_ctx"
        return "none"
    if all_known:
        if "policy" in classes:
            if all(
                c != "policy"
                or _DSH_APPROVAL_POLICY_CHANGED_FULL_RE.fullmatch(ln) is not None
                for ln, c in zip(non_empty, classes, strict=True)
            ):
                return "policy_notice"
            return "policy_snapshot"
        if "wd" in classes:
            return "wd_notice"
        if "time" in classes:
            return "time_ctx"
    return "none"


def _dsh_snapshot_has_valid_wd(block: str) -> bool:
    """Return True when `block` contains a valid working-directory or session-workspace declaration."""
    s_c = block.strip()
    if not s_c:
        return False
    is_wrapped_c = False
    if s_c.lower().startswith("<system-reminder>"):
        m_c = _DSH_SINGLE_SYSTEM_REMINDER_RE.fullmatch(s_c)
        inner_c = m_c.group(1).strip() if m_c is not None else ""
        is_wrapped_c = True
    else:
        inner_c = s_c
    if not inner_c:
        return False
    for ln in inner_c.splitlines():
        if (
            _dsh_classify_runtime_line(
                ln, include_changed=True, allow_space_wd=is_wrapped_c
            )
            == "wd"
        ):
            return True
        m_ws_c = _DSH_WS_POLICY_PATH_RE.match(ln)
        if m_ws_c is not None:
            raw_ws = m_ws_c.group(1)[1:-1]
            if (
                (raw_ws.startswith("/") or raw_ws == "~" or raw_ws.startswith("~/"))
                and "\\n" not in raw_ws
                and "\\r" not in raw_ws
            ):
                return True
    return False


def _dsh_extract_valid_wd_lines(block: str) -> str:
    """Extract valid working-directory or session-workspace lines from `block`."""
    s_c = block.strip()
    if not s_c:
        return ""
    is_wrapped_c = False
    if s_c.lower().startswith("<system-reminder>"):
        m_c = _DSH_SINGLE_SYSTEM_REMINDER_RE.fullmatch(s_c)
        inner_c = m_c.group(1).strip() if m_c is not None else ""
        is_wrapped_c = True
    else:
        inner_c = s_c
    if not inner_c:
        return ""
    wd_lines: list[str] = []
    for ln in inner_c.splitlines():
        if (
            _dsh_classify_runtime_line(
                ln, include_changed=True, allow_space_wd=is_wrapped_c
            )
            == "wd"
        ):
            wd_lines.append(ln.strip())
            continue
        m_ws_c = _DSH_WS_POLICY_PATH_RE.match(ln)
        if m_ws_c is not None:
            raw_ws = m_ws_c.group(1)[1:-1]
            if (
                (raw_ws.startswith("/") or raw_ws == "~" or raw_ws.startswith("~/"))
                and "\\n" not in raw_ws
                and "\\r" not in raw_ws
            ):
                wd_lines.append(f'Current working directory: "{raw_ws}".')
    return "\n".join(wd_lines)


def _dsh_is_static_or_runtime_reminder_block(blk: str) -> bool:
    """Return True when a `<system-reminder>` block is static workspace/skill or runtime/time context."""
    s = blk.strip()
    if s.lower().startswith("<system-reminder>"):
        m_blk = _DSH_SINGLE_SYSTEM_REMINDER_RE.fullmatch(s)
        if m_blk is not None:
            inner = m_blk.group(1)
            if (
                _DSH_SYSTEM_REMINDER_BLOCK_RE.search(inner) is None
                and not any(
                    ln.strip().lower() in ("<system-reminder>", "</system-reminder>")
                    for ln in inner.splitlines()
                )
                and not inner.strip()
            ):
                return True
    return _dsh_classify_context_block(blk) in (
        "workspace_static",
        "policy_snapshot",
        "policy_notice",
        "wd_notice",
        "time_ctx",
        "runtime_cleared",
    )


def _dsh_reminder_replace_key(blk: str) -> str | None:
    """Return a last-wins slot key for a single non-static bracket-headed `<system-reminder>` block, or `None`."""
    if not blk:
        return None
    m_blk = _DSH_SINGLE_SYSTEM_REMINDER_RE.fullmatch(blk)
    if m_blk is None:
        return None
    inner = m_blk.group(1)
    if _DSH_SYSTEM_REMINDER_BLOCK_RE.search(inner) is not None or any(
        ln.strip().lower() in ("<system-reminder>", "</system-reminder>")
        for ln in inner.splitlines()
    ):
        return None
    if _dsh_is_static_or_runtime_reminder_block(blk):
        return None
    first_line = ""
    for ln in inner.splitlines():
        stripped = ln.strip()
        if stripped:
            first_line = stripped
            break
    if not first_line:
        return None
    m_hdr = _DSH_REMINDER_BRACKET_HEADER_RE.match(first_line)
    if m_hdr is None:
        return None
    inner_low = re.sub(r"\s+", " ", m_hdr.group(1).strip().lower())
    if not inner_low:
        return None
    if (
        _DSH_VE_WORD_BOUNDARY_RE.search(inner_low)
        and "rework" in inner_low
        and ("impl-lead" in inner_low or "implementation team lead" in inner_low)
    ):
        return "ve-impl-rework"
    return f"header:{inner_low}"


def _dsh_upsert_reminder_block(reminder_blocks: list[str], c_blk: str) -> None:
    """Insert `c_blk` into `reminder_blocks`, replacing any prior same-slot block and moving it to the tail."""
    key = _dsh_reminder_replace_key(c_blk)
    if key is not None:
        reminder_blocks[:] = [
            existing
            for existing in reminder_blocks
            if _dsh_reminder_replace_key(existing) != key
        ]
        reminder_blocks.append(c_blk)
        return
    if c_blk not in reminder_blocks:
        reminder_blocks.append(c_blk)


_DSH_FENCE_OPEN_RE = re.compile(r"^ {0,3}(`{3,}|~{3,})(.*)$")

_DSH_SUBAGENT_SETTLED_RE = re.compile(
    r"<subagent-settled>[\s\S]*?</subagent-settled>",
    flags=re.IGNORECASE,
)

_DSH_SYS_REM_LINE_OPEN_RE = re.compile(
    r"^[ \t]*<system-reminder>",
    flags=re.IGNORECASE,
)

_DSH_SYS_REM_LINE_CLOSE_RE = re.compile(
    r"</system-reminder>[ \t]*$",
    flags=re.IGNORECASE,
)

_DSH_SYS_REM_TAG_RE = re.compile(
    r"</?system-reminder>",
    flags=re.IGNORECASE,
)


def _dsh_scan_boundary_system_reminder_blocks(
    text: str,
) -> tuple[list[tuple[int, int, str]], list[tuple[int, int, str]]]:
    """Scan line-anchored non-nested `<system-reminder>` blocks outside CommonMark fenced code blocks."""
    candidates: list[tuple[int, int, str]] = []
    fenced_blocks: list[tuple[int, int, str]] = []
    lines = text.splitlines(keepends=True)
    n_lines = len(lines)

    def _parse_close_fence(ln_no_eol: str) -> tuple[str, int] | None:
        if ln_no_eol.startswith("\t"):
            return None
        lead_spaces = len(ln_no_eol) - len(ln_no_eol.lstrip(" "))
        if lead_spaces > 3:
            return None
        rest_after_lead = ln_no_eol[lead_spaces:]
        if not rest_after_lead:
            return None
        ch = rest_after_lead[0]
        if ch not in ("`", "~"):
            return None
        run_len = len(rest_after_lead) - len(rest_after_lead.lstrip(ch))
        if run_len < 3:
            return None
        if rest_after_lead[run_len:].strip(" \t"):
            return None
        return ch, run_len

    max_close_bt = [0] * (n_lines + 1)
    max_close_tl = [0] * (n_lines + 1)
    for r_idx in range(n_lines - 1, -1, -1):
        r_no_eol = lines[r_idx].rstrip("\r\n")
        bt_val = max_close_bt[r_idx + 1]
        tl_val = max_close_tl[r_idx + 1]
        parsed_close = _parse_close_fence(r_no_eol)
        if parsed_close is not None:
            c_ch, c_len = parsed_close
            if c_ch == "`" and c_len > bt_val:
                bt_val = c_len
            elif c_ch == "~" and c_len > tl_val:
                tl_val = c_len
        max_close_bt[r_idx] = bt_val
        max_close_tl[r_idx] = tl_val

    in_fence = [False] * n_lines
    pre_fc = ""
    pre_fl = 0
    for p_idx in range(n_lines):
        p_no_eol = lines[p_idx].rstrip("\r\n")
        if pre_fc:
            in_fence[p_idx] = True
            parsed_pc = _parse_close_fence(p_no_eol)
            if (
                parsed_pc is not None
                and parsed_pc[0] == pre_fc
                and parsed_pc[1] >= pre_fl
            ):
                pre_fc = ""
                pre_fl = 0
            continue
        m_pf = _DSH_FENCE_OPEN_RE.match(p_no_eol)
        if m_pf is not None:
            p_marker = m_pf.group(1)
            p_info = m_pf.group(2)
            if p_marker[0] != "`" or "`" not in p_info:
                p_flen = len(p_marker)
                p_arr = max_close_bt if p_marker[0] == "`" else max_close_tl
                if p_idx + 1 < n_lines and p_arr[p_idx + 1] >= p_flen:
                    pre_fc = p_marker[0]
                    pre_fl = p_flen
                    in_fence[p_idx] = True

    last_close_rem_idx = -1
    for r_idx in range(n_lines - 1, -1, -1):
        if (
            not in_fence[r_idx]
            and lines[r_idx].rstrip("\r\n").strip().lower() == "</system-reminder>"
        ):
            last_close_rem_idx = r_idx
            break

    pos = 0
    fence_char = ""
    fence_len = 0
    fence_start = -1
    block_start = -1
    inner_fence_char = ""
    inner_fence_len = 0
    inner_fence_start = -1
    pending_inner_fences: list[tuple[int, int, str]] = []

    idx = 0
    while idx < n_lines:
        line = lines[idx]
        line_no_eol = line.rstrip("\r\n")
        line_end_no_eol = pos + len(line_no_eol)
        line_end = pos + len(line)

        if fence_char:
            parsed_close = _parse_close_fence(line_no_eol)
            if (
                parsed_close is not None
                and parsed_close[0] == fence_char
                and parsed_close[1] >= fence_len
            ):
                fenced_blocks.append(
                    (fence_start, line_end, text[fence_start:line_end])
                )
                fence_char = ""
                fence_len = 0
                fence_start = -1
            pos = line_end
            idx += 1
            continue

        if block_start >= 0:
            if inner_fence_char:
                parsed_ic = _parse_close_fence(line_no_eol)
                if (
                    parsed_ic is not None
                    and parsed_ic[0] == inner_fence_char
                    and parsed_ic[1] >= inner_fence_len
                ):
                    pending_inner_fences.append(
                        (
                            inner_fence_start,
                            line_end,
                            text[inner_fence_start:line_end],
                        )
                    )
                    inner_fence_char = ""
                    inner_fence_len = 0
                    inner_fence_start = -1
                pos = line_end
                idx += 1
                continue
            m_inner_fence = _DSH_FENCE_OPEN_RE.match(line_no_eol)
            if m_inner_fence is not None:
                im_marker = m_inner_fence.group(1)
                im_info = m_inner_fence.group(2)
                if im_marker[0] != "`" or "`" not in im_info:
                    im_flen = len(im_marker)
                    im_arr = max_close_bt if im_marker[0] == "`" else max_close_tl
                    if idx + 1 < n_lines and im_arr[idx + 1] >= im_flen:
                        inner_fence_char = im_marker[0]
                        inner_fence_len = im_flen
                        inner_fence_start = pos
                        pos = line_end
                        idx += 1
                        continue
            stripped_low = line_no_eol.strip().lower()
            if stripped_low == "</system-reminder>":
                candidates.append(
                    (
                        block_start,
                        line_end_no_eol,
                        text[block_start:line_end_no_eol],
                    )
                )
                pending_inner_fences.clear()
                block_start = -1
                pos = line_end
                idx += 1
                continue
            if stripped_low == "<system-reminder>":
                if pending_inner_fences:
                    fenced_blocks.extend(pending_inner_fences)
                    pending_inner_fences.clear()
                block_start = pos if idx < last_close_rem_idx else -1
                pos = line_end
                idx += 1
                continue
            m_inline_open = _DSH_SYS_REM_LINE_OPEN_RE.match(line_no_eol)
            if m_inline_open is not None:
                after_in_open = line_no_eol[m_inline_open.end() :]
                m_inline_close = _DSH_SYS_REM_LINE_CLOSE_RE.search(after_in_open)
                if (
                    m_inline_close is not None
                    and _DSH_SYS_REM_TAG_RE.search(
                        after_in_open[: m_inline_close.start()]
                    )
                    is None
                ):
                    if pending_inner_fences:
                        fenced_blocks.extend(pending_inner_fences)
                        pending_inner_fences.clear()
                    block_start = -1
                    continue
                if (
                    m_inline_close is None
                    and "<system-reminder>" not in after_in_open.lower()
                    and "</system-reminder>" not in after_in_open.lower()
                ):
                    if pending_inner_fences:
                        fenced_blocks.extend(pending_inner_fences)
                        pending_inner_fences.clear()
                    block_start = pos if idx < last_close_rem_idx else -1
                    pos = line_end
                    idx += 1
                    continue
                else:
                    if pending_inner_fences:
                        fenced_blocks.extend(pending_inner_fences)
                        pending_inner_fences.clear()
                    block_start = -1
                    pos = line_end
                    idx += 1
                    continue
            pos = line_end
            idx += 1
            continue

        m_fence = _DSH_FENCE_OPEN_RE.match(line_no_eol)
        if m_fence is not None:
            marker = m_fence.group(1)
            info = m_fence.group(2)
            if marker[0] != "`" or "`" not in info:
                flen = len(marker)
                max_close_arr = max_close_bt if marker[0] == "`" else max_close_tl
                if idx + 1 < n_lines and max_close_arr[idx + 1] >= flen:
                    fence_char = marker[0]
                    fence_len = flen
                    fence_start = pos
                    pos = line_end
                    idx += 1
                    continue

        m_open = _DSH_SYS_REM_LINE_OPEN_RE.match(line_no_eol)
        if m_open is not None:
            after_open = line_no_eol[m_open.end() :]
            after_low = after_open.lower()
            if "</system-reminder>" in after_low:
                m_close = _DSH_SYS_REM_LINE_CLOSE_RE.search(after_open)
                if m_close is not None:
                    inner = after_open[: m_close.start()]
                    if _DSH_SYS_REM_TAG_RE.search(inner) is None:
                        candidates.append((pos, line_end_no_eol, line_no_eol))
            elif "<system-reminder>" not in after_low:
                if idx < last_close_rem_idx:
                    block_start = pos

        pos = line_end
        idx += 1

    if pending_inner_fences:
        fenced_blocks.extend(pending_inner_fences)
        fenced_blocks.sort(key=lambda item: item[0])

    return candidates, fenced_blocks


def _dsh_is_pure_system_injection_remainder(
    text: str, candidates: Sequence[tuple[int, int, str]]
) -> bool:
    """Return True when removing candidate `<system-reminder>` blocks leaves only VEH runtime/job notices."""
    occupied: list[tuple[int, int]] = sorted(
        [(cs, ce) for cs, ce, _ in candidates],
        key=lambda item: item[0],
    )
    for m_sub in _DSH_SUBAGENT_SETTLED_RE.finditer(text):
        ms, me = m_sub.start(), m_sub.end()
        if not any(ms < be and me > bs for bs, be in occupied):
            occupied.append((ms, me))
    occupied.sort(key=lambda item: item[0])
    gaps: list[str] = []
    gap_cur = 0
    for occ_s, occ_e in occupied:
        if occ_s > gap_cur:
            gaps.append(text[gap_cur:occ_s])
        if occ_e > gap_cur:
            gap_cur = occ_e
    if gap_cur < len(text):
        gaps.append(text[gap_cur:])
    if not any(g.strip() for g in gaps):
        return True
    kept_paras: list[str] = []
    for gap in gaps:
        pending_hdr_paras: list[str] = []
        prev_was_rt = False
        for para in re.split(r"\r?\n[ \t]*\r?\n", gap):
            if not para.strip():
                continue
            if _dsh_is_pure_runtime_block(
                para, include_changed=True, allow_header_only=False
            ):
                pending_hdr_paras.clear()
                prev_was_rt = True
                continue
            if _dsh_is_pure_runtime_block(
                para, include_changed=True, allow_header_only=True
            ):
                pending_hdr_paras.append(para)
                prev_was_rt = True
                continue
            if prev_was_rt and all(
                _dsh_classify_runtime_line(ln, include_changed=True) == "aux"
                for ln in para.splitlines()
                if ln.strip()
            ):
                continue
            if pending_hdr_paras:
                kept_paras.extend(pending_hdr_paras)
                pending_hdr_paras.clear()
            prev_was_rt = False
            tail_off = _dsh_scan_tail_runtime_offset(para, include_changed=True)
            prefix = para[:tail_off].strip() if tail_off is not None else para
            if prefix.strip():
                kept_paras.append(prefix)
        if pending_hdr_paras:
            kept_paras.extend(pending_hdr_paras)
            pending_hdr_paras.clear()
        prev_was_rt = False
    rem_test = "\n\n".join(kept_paras)
    rem_test = re.sub(r"(?:^|\n)[ \t]*User:[ \t]*$", "", rem_test).strip()
    if rem_test.startswith("User: "):
        rem_test = rem_test[len("User: ") :].strip()
    if not rem_test:
        return True
    if _dsh_is_job_notice_text(rem_test):
        return True
    if _DSH_APPROVAL_POLICY_CHANGED_FULL_RE.fullmatch(rem_test) is not None or (
        _DSH_WD_CHANGED_RE.fullmatch(rem_test) is not None
        and "\\n" not in rem_test
        and "\\r" not in rem_test
    ):
        return True
    return False


def _dsh_split_user_text_and_context(
    raw_text: str,
    *,
    preserve_dynamic_reminders: bool = False,
) -> tuple[str, list[str]]:
    """Split a raw user message into `(clean_user_text, extracted_context_blocks)`."""
    if not raw_text:
        return "", []
    text = str(raw_text)
    # Normalize synthetic boundary `User:` labels before block scanning so leading blocks
    # and fenced code blocks anchor cleanly; post-scan `User:` stripping remains below.
    text = re.sub(r"(?:^|\n)[ \t]*User:[ \t]*$", "", text)
    if text.startswith("User: "):
        text = text[len("User: ") :].lstrip()

    def _is_persistent_protocol_reminder_block(blk: str) -> bool:
        key = _dsh_reminder_replace_key(blk)
        if key is None:
            return False
        if key == "ve-impl-rework":
            return True
        if key.startswith("header:"):
            hdr = key[len("header:") :]
            return (
                hdr.startswith(("ve ", "veh "))
                and "protocol" in hdr
                and not any(
                    tok in hdr
                    for tok in (
                        "redline",
                        "failure",
                        "notice",
                        "budget",
                        "warning",
                        "alert",
                    )
                )
            )
        return False

    extracted: list[str] = []
    candidates, fenced_blocks = _dsh_scan_boundary_system_reminder_blocks(text)
    is_pure_injection = bool(candidates) and (
        _dsh_is_pure_system_injection_remainder(text, candidates)
    )

    nonce = 0
    while f"\x00VE_PROT_{nonce}_" in text:
        nonce += 1
    prot_prefix = f"\x00VE_PROT_{nonce}_"
    protected_blocks: list[tuple[str, str]] = []

    span_ops: list[tuple[int, int, str, str]] = []
    for f_start, f_end, f_raw in fenced_blocks:
        span_ops.append((f_start, f_end, "protect", f_raw))

    cursor = 0
    in_leading = True
    leading_rt_spans: list[tuple[int, int]] = []
    # Detect whether trailing static/runtime `<system-reminder>` blocks sit directly
    # before a trailing bare runtime/time context footer appended by DSH (including
    # blocks concatenated without a preceding/following newline).
    trailing_bare_rt_idx = len(candidates)
    if (
        not candidates
        and not fenced_blocks
        and text.strip()
        and _dsh_is_pure_runtime_block(
            text, include_changed=True, allow_header_only=False
        )
    ):
        return "", _dsh_split_bare_runtime_chunks(text.strip(), include_changed=True)
    if not is_pure_injection:
        # 1) Leading pure bare runtime paragraph cluster before first human text.
        occupied_lead: list[tuple[int, int, bool, str]] = sorted(
            [(fs, fe, True, fr) for fs, fe, fr in fenced_blocks]
            + [(cs, ce, False, cr) for cs, ce, cr in candidates],
            key=lambda item: item[0],
        )
        lead_gap_cur = 0
        stop_leading_rt = False
        for occ_s, occ_e, occ_is_fence, occ_raw in occupied_lead:
            if occ_s > lead_gap_cur:
                seg_cur = lead_gap_cur
                cluster_s = -1
                cluster_e = -1
                for m_sep in re.finditer(r"\r?\n[ \t]*\r?\n", text[lead_gap_cur:occ_s]):
                    p_end = lead_gap_cur + m_sep.start()
                    seg_str = text[seg_cur:p_end]
                    seg_stripped = seg_str.strip()
                    if seg_stripped and seg_stripped.lower() != "user:":
                        if _dsh_is_pure_runtime_block(
                            seg_str, include_changed=False, allow_header_only=True
                        ):
                            if cluster_s < 0:
                                cluster_s = seg_cur
                            cluster_e = p_end
                        elif cluster_s >= 0 and all(
                            _dsh_classify_runtime_line(ln, include_changed=False)
                            == "aux"
                            for ln in seg_str.splitlines()
                            if ln.strip()
                        ):
                            cluster_e = p_end
                        else:
                            stop_leading_rt = True
                            break
                    seg_cur = lead_gap_cur + m_sep.end()
                if not stop_leading_rt and occ_s > seg_cur:
                    seg_str = text[seg_cur:occ_s]
                    seg_stripped = seg_str.strip()
                    if seg_stripped and seg_stripped.lower() != "user:":
                        if _dsh_is_pure_runtime_block(
                            seg_str, include_changed=False, allow_header_only=True
                        ):
                            if cluster_s < 0:
                                cluster_s = seg_cur
                            cluster_e = occ_s
                        elif cluster_s >= 0 and all(
                            _dsh_classify_runtime_line(ln, include_changed=False)
                            == "aux"
                            for ln in seg_str.splitlines()
                            if ln.strip()
                        ):
                            cluster_e = occ_s
                        else:
                            stop_leading_rt = True
                if cluster_s >= 0:
                    if _dsh_is_pure_runtime_block(
                        text[cluster_s:cluster_e],
                        include_changed=False,
                        allow_header_only=False,
                    ):
                        leading_rt_spans.append((cluster_s, cluster_e))
                    else:
                        stop_leading_rt = True
            if stop_leading_rt:
                break
            if occ_is_fence:
                stop_leading_rt = True
                break
            occ_blk = occ_raw.strip()
            occ_strips = (
                not occ_blk
                or _dsh_is_static_or_runtime_reminder_block(occ_blk)
                or (
                    not preserve_dynamic_reminders
                    and _is_persistent_protocol_reminder_block(occ_blk)
                )
            )
            if not occ_strips:
                stop_leading_rt = True
                break
            if occ_e > lead_gap_cur:
                lead_gap_cur = occ_e
        if not stop_leading_rt and lead_gap_cur < len(text):
            seg_cur = lead_gap_cur
            cluster_s = -1
            cluster_e = -1
            for m_sep in re.finditer(r"\r?\n[ \t]*\r?\n", text[lead_gap_cur:]):
                p_end = lead_gap_cur + m_sep.start()
                seg_str = text[seg_cur:p_end]
                seg_stripped = seg_str.strip()
                if seg_stripped and seg_stripped.lower() != "user:":
                    if _dsh_is_pure_runtime_block(
                        seg_str, include_changed=False, allow_header_only=True
                    ):
                        if cluster_s < 0:
                            cluster_s = seg_cur
                        cluster_e = p_end
                    elif cluster_s >= 0 and all(
                        _dsh_classify_runtime_line(ln, include_changed=False) == "aux"
                        for ln in seg_str.splitlines()
                        if ln.strip()
                    ):
                        cluster_e = p_end
                    else:
                        stop_leading_rt = True
                        break
                seg_cur = lead_gap_cur + m_sep.end()
            if not stop_leading_rt and len(text) > seg_cur:
                seg_str = text[seg_cur:]
                seg_stripped = seg_str.strip()
                if seg_stripped and seg_stripped.lower() != "user:":
                    if _dsh_is_pure_runtime_block(
                        seg_str, include_changed=False, allow_header_only=True
                    ):
                        if cluster_s < 0:
                            cluster_s = seg_cur
                        cluster_e = len(text)
                    elif cluster_s >= 0 and all(
                        _dsh_classify_runtime_line(ln, include_changed=False) == "aux"
                        for ln in seg_str.splitlines()
                        if ln.strip()
                    ):
                        cluster_e = len(text)
            if cluster_s >= 0:
                if _dsh_is_pure_runtime_block(
                    text[cluster_s:cluster_e],
                    include_changed=False,
                    allow_header_only=False,
                ):
                    leading_rt_spans.append((cluster_s, cluster_e))
                else:
                    stop_leading_rt = True
        for ls, le in leading_rt_spans:
            span_ops.append((ls, le, "strip_bare", text[ls:le]))

        min_tail_pos = leading_rt_spans[-1][1] if leading_rt_spans else 0
        # Cross trailing contiguous static/runtime `<system-reminder>` blocks so
        # "human text + trailing bare runtime + trailing static/time reminder" is caught.
        tail_static_start_idx = len(candidates)
        next_tail_bound = len(text)
        k_tail = len(candidates) - 1
        while k_tail >= 0:
            c_s_t, c_e_t, c_raw_t = candidates[k_tail]
            if c_s_t < min_tail_pos:
                break
            if not _dsh_is_static_or_runtime_reminder_block(c_raw_t.strip()):
                break
            if text[c_e_t:next_tail_bound].strip():
                break
            if any(
                not (next_tail_bound <= fs or c_s_t >= fe)
                for fs, fe, _ in fenced_blocks
            ):
                break
            tail_static_start_idx = k_tail
            next_tail_bound = c_s_t
            k_tail -= 1
        tail_scan_end_pos = (
            candidates[tail_static_start_idx][0]
            if tail_static_start_idx < len(candidates)
            else len(text)
        )
        prefix_candidates = candidates[:tail_static_start_idx]

        rt_matches: list[int] = []
        # 2) Trailing bare runtime/time lines (single `\n`, `\n\n`, or multi-line).
        safe_tail_start = max(
            [
                min_tail_pos,
                *(fe for fs, fe, _ in fenced_blocks if fs < tail_scan_end_pos),
                *(ce for cs, ce, _ in prefix_candidates if cs < tail_scan_end_pos),
            ]
        )
        if safe_tail_start > 0 and text[safe_tail_start - 1] not in ("\n", "\r"):
            nl = text.find("\n", safe_tail_start, tail_scan_end_pos)
            safe_tail_start = nl + 1 if nl >= 0 else tail_scan_end_pos
        if safe_tail_start < tail_scan_end_pos:
            tail_seg = text[safe_tail_start:tail_scan_end_pos]
            rel_tail_off = _dsh_scan_tail_runtime_offset(
                tail_seg,
                include_changed=False,
            )
            if rel_tail_off is not None:
                rt_matches.append(safe_tail_start + rel_tail_off)
            else:
                tail_r = tail_seg.rstrip(" \t\r\n")
                last_nl = tail_r.rfind("\n")
                if last_nl > 0:
                    prev_part = tail_r[:last_nl]
                    prev_no_cr = (
                        prev_part[:-1] if prev_part.endswith("\r") else prev_part
                    )
                    last_ln = tail_r[last_nl + 1 :]
                    if (
                        prev_no_cr.rstrip(" \t").endswith("\n")
                        and "(changed by the user)" in last_ln.lower()
                        and (
                            _DSH_APPROVAL_POLICY_CHANGED_FULL_RE.fullmatch(last_ln)
                            is not None
                            or (
                                _DSH_WD_CHANGED_RE.fullmatch(last_ln) is not None
                                and "\\n" not in last_ln
                                and "\\r" not in last_ln
                            )
                        )
                    ):
                        rt_matches.append(safe_tail_start + last_nl + 1)

        glued_rt_re = re.compile(
            r"</system-reminder>[ \t]*("
            r"Current[ \t]+runtime[ \t]+context[.:]"
            r"|The[ \t]+following[ \t]+information[ \t]+describes[ \t]+your[ \t]+current[ \t]+session"
            r"|Current[ \t]+working[ \t]+directory:"
            r"|Current[ \t]+(?:VEH|DSH)[ \t]+file[ \t]+policy:"
            r"|Current[ \t]+sandbox[ \t]+mode:"
            r"|Approval[ \t]+policy:"
            r"|Approval[ \t]+prompts[ \t]+are[ \t]+(?:disabled|enabled)[ \t]+in[ \t]+this[ \t]+session"
            r"|Time[ \t]+sampled[ \t]+while[ \t]+preparing[ \t]+turn[ \t]+\d+,[ \t]*step[ \t]+\d+:"
            r")",
            flags=re.IGNORECASE,
        )
        for m_glued_rt in glued_rt_re.finditer(text):
            m_pos = m_glued_rt.start(1)
            if m_pos < min_tail_pos or m_pos >= tail_scan_end_pos:
                continue
            if any(
                fe > m_pos and fs < tail_scan_end_pos for fs, fe, _ in fenced_blocks
            ) or any(ce > m_pos for _, ce, _ in prefix_candidates):
                continue
            if _dsh_is_pure_runtime_block(
                text[m_pos:tail_scan_end_pos],
                include_changed=False,
                allow_header_only=False,
            ):
                rt_matches.append(m_pos)

        if rt_matches:
            rt_pos = min(rt_matches)
            text_low = text.lower()
            glued_candidates: list[tuple[int, int, str]] = []
            scan_end = rt_pos
            close_tag = "</system-reminder>"
            open_tag = "<system-reminder>"
            while scan_end > min_tail_pos:
                trimmed_end = scan_end
                while trimmed_end > min_tail_pos and text[trimmed_end - 1].isspace():
                    trimmed_end -= 1
                if trimmed_end - min_tail_pos < len(close_tag):
                    break
                if text_low[trimmed_end - len(close_tag) : trimmed_end] != close_tag:
                    break
                if any(cs <= trimmed_end - 1 < ce for cs, ce, _ in candidates) or any(
                    fs <= trimmed_end - 1 < fe for fs, fe, _ in fenced_blocks
                ):
                    break
                open_idx = text_low.rfind(
                    open_tag, min_tail_pos, trimmed_end - len(close_tag)
                )
                if open_idx < min_tail_pos:
                    break
                if any(
                    not (trimmed_end <= fs or open_idx >= fe)
                    for fs, fe, _ in fenced_blocks
                ) or any(
                    not (trimmed_end <= cs or open_idx >= ce)
                    for cs, ce, _ in candidates
                ):
                    break
                inner_slice = text[
                    open_idx + len(open_tag) : trimmed_end - len(close_tag)
                ]
                if _DSH_SYS_REM_TAG_RE.search(inner_slice) is not None:
                    break
                raw_blk = text[open_idx:trimmed_end]
                if not _dsh_is_static_or_runtime_reminder_block(raw_blk.strip()):
                    break
                glued_candidates.append((open_idx, trimmed_end, raw_blk))
                scan_end = open_idx
            if glued_candidates:
                candidates = sorted(
                    [*candidates, *glued_candidates], key=lambda item: item[0]
                )
            tail_after_rt_idx = tail_static_start_idx + len(glued_candidates)
            trailing_bare_rt_idx = tail_after_rt_idx
            if tail_after_rt_idx > 0:
                k = tail_after_rt_idx - 1
                while k >= 0:
                    c_blk_k = candidates[k][2].strip()
                    if not _dsh_is_static_or_runtime_reminder_block(c_blk_k):
                        break
                    if k == tail_after_rt_idx - 1:
                        if candidates[k][1] > rt_pos:
                            break
                        gap_to_rt = text[candidates[k][1] : rt_pos].strip()
                        if gap_to_rt:
                            break
                    else:
                        gap_k = text[candidates[k][1] : candidates[k + 1][0]].strip()
                        if gap_k:
                            break
                    trailing_bare_rt_idx = k
                    k -= 1
            span_ops.append(
                (
                    rt_pos,
                    tail_scan_end_pos,
                    "strip_bare",
                    text[rt_pos:tail_scan_end_pos],
                )
            )
    else:
        base_occupied_pure = sorted(
            [(fs, fe) for fs, fe, _ in fenced_blocks]
            + [(cs, ce) for cs, ce, _ in candidates],
            key=lambda item: item[0],
        )
        sub_settled_spans: list[tuple[int, int]] = []
        for m_sub in _DSH_SUBAGENT_SETTLED_RE.finditer(text):
            ms, me = m_sub.start(), m_sub.end()
            if not any(ms < be and me > bs for bs, be in base_occupied_pure):
                sub_settled_spans.append((ms, me))
        occupied_pure = sorted(
            base_occupied_pure + sub_settled_spans,
            key=lambda item: item[0],
        )
        gap_cur = 0
        pure_gaps: list[tuple[int, int]] = []
        for occ_s, occ_e in occupied_pure:
            if occ_s > gap_cur:
                pure_gaps.append((gap_cur, occ_s))
            if occ_e > gap_cur:
                gap_cur = occ_e
        if gap_cur < len(text):
            pure_gaps.append((gap_cur, len(text)))

        def _flush_pure_cluster(c_s: int, c_e: int) -> None:
            if c_s >= 0 and _dsh_is_pure_runtime_block(
                text[c_s:c_e],
                include_changed=True,
                allow_header_only=False,
            ):
                span_ops.append((c_s, c_e, "strip_bare", text[c_s:c_e]))

        for g_start, g_end in pure_gaps:
            seg_cur = g_start
            cluster_s = -1
            cluster_e = -1
            for m_sep in re.finditer(r"\r?\n[ \t]*\r?\n", text[g_start:g_end]):
                p_end = g_start + m_sep.start()
                seg = text[seg_cur:p_end]
                if p_end > seg_cur and _dsh_is_pure_runtime_block(
                    seg, include_changed=True, allow_header_only=True
                ):
                    if cluster_s < 0:
                        cluster_s = seg_cur
                    cluster_e = p_end
                elif (
                    cluster_s >= 0
                    and seg.strip()
                    and all(
                        _dsh_classify_runtime_line(ln, include_changed=True) == "aux"
                        for ln in seg.splitlines()
                        if ln.strip()
                    )
                ):
                    cluster_e = p_end
                elif seg.strip():
                    if cluster_s >= 0:
                        _flush_pure_cluster(cluster_s, cluster_e)
                        cluster_s = -1
                        cluster_e = -1
                    rel_off = _dsh_scan_tail_runtime_offset(seg, include_changed=True)
                    if rel_off is not None and rel_off > 0:
                        span_ops.append(
                            (
                                seg_cur + rel_off,
                                p_end,
                                "strip_bare",
                                text[seg_cur + rel_off : p_end],
                            )
                        )
                seg_cur = g_start + m_sep.end()
            if g_end > seg_cur:
                seg = text[seg_cur:g_end]
                if _dsh_is_pure_runtime_block(
                    seg, include_changed=True, allow_header_only=True
                ):
                    if cluster_s < 0:
                        cluster_s = seg_cur
                    cluster_e = g_end
                elif (
                    cluster_s >= 0
                    and seg.strip()
                    and all(
                        _dsh_classify_runtime_line(ln, include_changed=True) == "aux"
                        for ln in seg.splitlines()
                        if ln.strip()
                    )
                ):
                    cluster_e = g_end
                elif seg.strip():
                    if cluster_s >= 0:
                        _flush_pure_cluster(cluster_s, cluster_e)
                        cluster_s = -1
                        cluster_e = -1
                    rel_off = _dsh_scan_tail_runtime_offset(seg, include_changed=True)
                    if rel_off is not None and rel_off > 0:
                        span_ops.append(
                            (
                                seg_cur + rel_off,
                                g_end,
                                "strip_bare",
                                text[seg_cur + rel_off : g_end],
                            )
                        )
            if cluster_s >= 0:
                _flush_pure_cluster(cluster_s, cluster_e)

    for idx_c, (c_start, c_end, c_raw) in enumerate(candidates):
        if not is_pure_injection and in_leading:
            between_parts: list[str] = []
            b_cur = cursor
            for ls, le in leading_rt_spans:
                if le <= b_cur:
                    continue
                if ls >= c_start:
                    break
                if ls > b_cur:
                    between_parts.append(text[b_cur:ls])
                b_cur = max(b_cur, min(le, c_start))
            if b_cur < c_start:
                between_parts.append(text[b_cur:c_start])
            between = "".join(between_parts)
            between_clean = re.sub(
                r"(?:^|\n)[ \t]*User:[ \t]*(?=\n|$)", "", between
            ).strip()
            if between_clean:
                in_leading = False
        blk = c_raw.strip()
        should_strip = False
        if not blk:
            should_strip = True
        elif is_pure_injection or in_leading:
            should_strip = _dsh_is_static_or_runtime_reminder_block(blk) or (
                not preserve_dynamic_reminders
                and _is_persistent_protocol_reminder_block(blk)
            )
        elif idx_c >= trailing_bare_rt_idx:
            should_strip = True
        if should_strip:
            span_ops.append((c_start, c_end, "strip", c_raw))
        else:
            span_ops.append((c_start, c_end, "protect", c_raw))
            in_leading = False
        cursor = c_end

    if span_ops:
        span_ops.sort(key=lambda item: item[0])
        rebuilt: list[str] = []
        pos = 0
        for op_start, op_end, op_kind, op_raw in span_ops:
            rebuilt.append(text[pos:op_start])
            if op_kind == "strip":
                op_stripped = op_raw.strip()
                if op_stripped:
                    extracted.append(op_stripped)
                rebuilt.append("\n\n")
            elif op_kind == "strip_bare":
                op_stripped = op_raw.strip()
                if op_stripped:
                    extracted.extend(
                        _dsh_split_bare_runtime_chunks(
                            op_stripped,
                            include_changed=(
                                is_pure_injection
                                or _DSH_APPROVAL_POLICY_CHANGED_FULL_RE.fullmatch(
                                    op_stripped
                                )
                                is not None
                                or (
                                    _DSH_WD_CHANGED_RE.fullmatch(op_stripped)
                                    is not None
                                    and "\\n" not in op_stripped
                                    and "\\r" not in op_stripped
                                )
                            ),
                        )
                    )
                rebuilt.append("\n\n")
            else:
                placeholder = f"{prot_prefix}{len(protected_blocks)}\x00"
                protected_blocks.append((placeholder, op_raw))
                rebuilt.append(placeholder)
            pos = op_end
        rebuilt.append(text[pos:])
        text = "".join(rebuilt)

    for m_tc in _DSH_TIME_CONTEXT_BLOCK_RE.finditer(text):
        tc_blk = m_tc.group(0).strip()
        if tc_blk:
            extracted.append(tc_blk)
    text = _DSH_TIME_CONTEXT_BLOCK_RE.sub("\n\n", text)

    text = re.sub(r"(?:^|\n)\s*User:\s*$", "", text).strip()
    if text.startswith("User: "):
        text = text[len("User: ") :].strip()
    if _DSH_APPROVAL_POLICY_CHANGED_FULL_RE.fullmatch(text) is not None or (
        _DSH_WD_CHANGED_RE.fullmatch(text) is not None
        and "\\n" not in text
        and "\\r" not in text
    ):
        extracted.append(text.strip())
        text = ""
    if protected_blocks:
        text = re.sub(r"\n{3,}", "\n\n", text).strip()
        for placeholder, raw_blk in protected_blocks:
            text = text.replace(placeholder, raw_blk)
    return text, extracted


def _dsh_is_turn_boundary_context_block(
    ctx_block: str, *, allow_turn1_step1: bool = False
) -> bool:
    """Return True when `ctx_block` marks a turn-boundary runtime/session snapshot."""
    if not ctx_block:
        return False
    low = ctx_block.lower()
    if (
        "current runtime context" in low
        or "the following information describes your current session" in low
    ):
        return True
    if allow_turn1_step1:
        return bool(_DSH_ANY_STEP1_TIME_CTX_RE.search(ctx_block))
    return bool(_DSH_TURN_STEP1_TIME_CTX_RE.search(ctx_block))


def _dsh_is_runtime_policy_or_context_block(ctx_block: str) -> bool:
    """Return True when `ctx_block` is a replaceable runtime/session/policy snapshot block."""
    return _dsh_classify_context_block(ctx_block) == "policy_snapshot"


_ZERO_WIDTH_CHARS_RE = re.compile(
    r"[\u200b-\u200f\u202a-\u202e\u2060-\u2064\ufeff\u00ad]"
)

_CONTROL_CHARS_RE = re.compile(r"[\x00-\x08\x0b-\x1f\x7f]")


def _dsh_normalize_first_user_fingerprint(
    text: str, *, strip_compaction: bool = True
) -> str:
    """Normalize one user message into a stable fingerprint for boot-key derivation."""
    raw = unicodedata.normalize("NFKC", str(text or ""))
    clean_u, _ = _dsh_split_user_text_and_context(raw)
    if strip_compaction:
        is_comp, _, _, trailing_u = _dsh_parse_compaction_user_text(clean_u)
        if is_comp and trailing_u:
            clean_u, _ = _dsh_split_user_text_and_context(trailing_u)
    clean_u_fp = clean_u.strip()
    cands_fp, _ = _dsh_scan_boundary_system_reminder_blocks(clean_u_fp)
    if cands_fp:
        parts_fp: list[str] = []
        cur_fp = 0
        for cs_fp, ce_fp, _ in cands_fp:
            parts_fp.append(clean_u_fp[cur_fp:cs_fp])
            cur_fp = ce_fp
        parts_fp.append(clean_u_fp[cur_fp:])
        u_no_rem_fp = "\n\n".join(parts_fp).strip()
        if u_no_rem_fp:
            clean_u = u_no_rem_fp
    cleaned = _ZERO_WIDTH_CHARS_RE.sub("", clean_u)
    cleaned = _CONTROL_CHARS_RE.sub("", cleaned)
    cleaned = _dsh_canonicalize_file_content_for_identity(cleaned)
    cleaned = re.sub(
        r"<ADDITIONAL_METADATA>.*?</ADDITIONAL_METADATA>",
        "",
        cleaned,
        flags=re.DOTALL,
    )
    m = re.search(r"<USER_REQUEST>\s*(.*?)\s*</USER_REQUEST>", cleaned, flags=re.DOTALL)
    if m:
        cleaned = m.group(1)
    without_handles = _DSH_FILE_HANDLE_PREFIX_RE.sub("", cleaned).strip()
    without_handles = _m_ve_gemini_common_models._DSH_FILE_HANDLE_RE.sub(
        "", without_handles
    ).strip()
    without_handles = _DSH_IMAGE_HANDLE_INLINE_RE.sub("", without_handles).strip()
    if without_handles:
        cleaned = without_handles
    cleaned = re.sub(r"\s+", " ", cleaned).strip()
    return cleaned or "empty_user_message"


def _dsh_boot_key(
    principal_id: str, first_user_text: str, *, strip_compaction: bool = True
) -> str:
    """Derive `boot_key` from a principal and one human user message."""
    principal = str(principal_id or "default").strip() or "default"
    first_u = _dsh_normalize_first_user_fingerprint(
        first_user_text, strip_compaction=strip_compaction
    )
    digest = hashlib.sha256(f"{principal}\x1e{first_u}".encode("utf-8")).hexdigest()[
        :16
    ]
    return f"boot_{digest}"


def _dsh_is_empty_assistant_stub(msg: Any) -> bool:
    """Return True when `msg` is a `role == 'assistant'` message with no text, no `tool_calls`, and no `reasoning_content`."""
    if (
        not isinstance(msg, dict)
        or str(msg.get("role") or "").strip().lower() != "assistant"
    ):
        return False
    if _dsh_is_ve_fork_assistant_msg(msg):
        return False
    tcs = msg.get("tool_calls")
    if isinstance(tcs, list) and tcs:
        return False
    if str(msg.get("reasoning_content") or "").strip():
        return False
    return not bool(
        _m_ve_gemini_common_models._robin_strip_action_card_markers(
            _dsh_extract_message_plain_text(msg)
        )[0].strip()
    )


def _dsh_has_prior_turn(messages: Sequence[Any]) -> bool:
    """Return True when `messages` contains a prior `assistant`/`tool` turn or multiple runtime-context-separated user turns.

    Synthetic fork-choice messages (`call_ve_fork_*`) and empty assistant stubs (settled from
    short-circuited post-turn background job notices) are ignored so they never masquerade as
    a completed remote turn.
    """
    pending_compaction_summary = ""
    seen_human_user = False
    seen_post_user_runtime_ctx = False
    for m in messages:
        if not isinstance(m, dict):
            continue
        role = str(m.get("role") or "")
        if role == "tool":
            if _dsh_extract_ve_fork_choice_from_tool_msg(m)[0]:
                continue
            return True
        if role == "user":
            raw_txt = _dsh_extract_message_plain_text(m)
            clean_u, ctx_list = _dsh_split_user_text_and_context(raw_txt)
            if seen_human_user and any(
                _dsh_is_turn_boundary_context_block(c) for c in ctx_list
            ):
                seen_post_user_runtime_ctx = True
            is_comp, _, sum_inner, trailing_u = _dsh_parse_compaction_user_text(clean_u)
            if is_comp and not trailing_u:
                pending_compaction_summary = sum_inner
            else:
                pending_compaction_summary = ""
                clean_u_hp = clean_u.strip()
                cands_hp, _ = _dsh_scan_boundary_system_reminder_blocks(clean_u_hp)
                if cands_hp:
                    parts_hp: list[str] = []
                    cur_hp = 0
                    for cs_hp, ce_hp, _ in cands_hp:
                        parts_hp.append(clean_u_hp[cur_hp:cs_hp])
                        cur_hp = ce_hp
                    parts_hp.append(clean_u_hp[cur_hp:])
                    u_no_rem_hp = "\n\n".join(parts_hp).strip()
                else:
                    u_no_rem_hp = clean_u_hp
                if u_no_rem_hp and not _dsh_is_job_notice_text(u_no_rem_hp):
                    if seen_post_user_runtime_ctx:
                        return True
                    seen_human_user = True
        elif role == "assistant":
            if _dsh_is_ve_fork_assistant_msg(m) or _dsh_is_empty_assistant_stub(m):
                continue
            raw_a = _dsh_extract_message_plain_text(m)
            tcs = m.get("tool_calls")
            has_tcs = bool(isinstance(tcs, list) and tcs)
            if (
                pending_compaction_summary
                and not has_tcs
                and _dsh_is_compaction_duplicate_assistant(
                    raw_a, pending_compaction_summary
                )
            ):
                pending_compaction_summary = ""
                continue
            return True
    return False


_VE_FORK_CALL_ID_PREFIX = "call_ve_fork_"

_VE_FORK_QUESTION_ID = "ve_fork_action"

_VE_FORK_OPTION_CONTINUE = "继续原远端会话"

_VE_FORK_OPTION_NEW = "新建独立远端会话"

_VE_FORK_CANCELLED_REPLY = (
    "已取消本次分支会话选择，未向远端发送请求。"
    "继续发送消息时可重新选择「新建独立远端会话」或「继续原远端会话」。"
)


def _dsh_is_ve_fork_assistant_msg(msg: Any) -> str:
    """Return the `call_ve_fork_<id>` tool_call id (or `'cancelled_reply'`) when `msg` is a synthetic fork assistant message."""
    if not isinstance(msg, dict) or str(msg.get("role") or "") != "assistant":
        return ""
    tcs = msg.get("tool_calls")
    if isinstance(tcs, list) and tcs:
        for tc in tcs:
            if not isinstance(tc, dict):
                continue
            tc_id = str(tc.get("id") or "").strip()
            if tc_id.startswith(_VE_FORK_CALL_ID_PREFIX):
                return tc_id
    txt = _dsh_extract_message_plain_text(msg).strip()
    if txt == _VE_FORK_CANCELLED_REPLY:
        return "cancelled_reply"
    return ""


_VE_FORK_TARGET_RE = re.compile(r"\[target=([^\[\]\s]+)\]")


def _dsh_extract_ve_fork_choice_from_tool_msg(msg: Any) -> tuple[str, str]:
    """Return `(fork_call_id, 'continue' | 'continue:<target_sk>' | 'new' | 'cancelled' | '')` from a `role == 'tool'` response to `call_ve_fork_*`."""
    if not isinstance(msg, dict) or str(msg.get("role") or "") != "tool":
        return "", ""
    tc_id = str(msg.get("tool_call_id") or msg.get("id") or "").strip()
    if not tc_id.startswith(_VE_FORK_CALL_ID_PREFIX):
        return "", ""
    raw = _dsh_extract_message_plain_text(msg).strip()
    if not raw:
        return tc_id, "cancelled"
    low = raw.lower()
    if (
        low.startswith("error:")
        or "ask_cancelled" in low
        or "ask_aborted" in low
        or "cancelled ask_user_question" in low
        or "canceled ask_user_question" in low
        or "cancelled this tool call" in low
        or "canceled this tool call" in low
        or "cancelled or skipped" in low
        or "canceled or skipped" in low
        or "was aborted before the user answered" in low
        or "tool outcome unknown" in low
    ):
        return tc_id, "cancelled"
    try:
        parsed = json.loads(raw)
    except (TypeError, ValueError):
        parsed = None
    if isinstance(parsed, dict):
        if (
            parsed.get("pending") is True
            or parsed.get("cancelled") is True
            or parsed.get("canceled") is True
        ):
            return tc_id, "cancelled"
        err_obj = parsed.get("error")
        if isinstance(err_obj, dict) or parsed.get("isError") is True:
            return tc_id, "cancelled"
        answers = parsed.get("answers")
        if isinstance(answers, list):
            if not answers:
                return tc_id, "cancelled"
            for ans_item in answers:
                if not isinstance(ans_item, dict):
                    continue
                sel_list = ans_item.get("selected")
                selected_strs = (
                    [str(s).strip() for s in sel_list if str(s).strip()]
                    if isinstance(sel_list, list)
                    else []
                )
                custom_str = str(ans_item.get("custom") or "").strip()
                combined = " ".join([*selected_strs, custom_str])
                comb_low = combined.lower()
                if not combined or "取消" in combined or "cancel" in comb_low:
                    return tc_id, "cancelled"
                if "继续" in combined or "continue" in comb_low:
                    m_t = _VE_FORK_TARGET_RE.search(combined)
                    if m_t:
                        return tc_id, f"continue:{m_t.group(1)}"
                    return tc_id, "continue"
                if "新建" in combined or "new" in comb_low:
                    return tc_id, "new"
            return tc_id, "cancelled"
    if "取消" in raw or "cancel" in low:
        return tc_id, "cancelled"
    if "继续" in raw or "continue" in low:
        m_t = _VE_FORK_TARGET_RE.search(raw)
        if m_t:
            return tc_id, f"continue:{m_t.group(1)}"
        return tc_id, "continue"
    if "新建" in raw or "new" in low:
        return tc_id, "new"
    return tc_id, "cancelled"


def _dsh_extract_latest_fork_decision(
    messages: Sequence[Any],
) -> tuple[str, str, bool]:
    """Return `(latest_fork_call_id, latest_choice, is_immediate_tail_resolution)` from `messages`."""
    msgs_list = list(messages)
    decisions: list[tuple[int, str, str]] = []
    for idx, m in enumerate(msgs_list):
        fid, ch = _dsh_extract_ve_fork_choice_from_tool_msg(m)
        if fid and ch:
            decisions.append((idx, fid, ch))
    if not decisions:
        return "", "", False

    def _is_tail_idx(target_idx: int) -> bool:
        for after_m in msgs_list[target_idx + 1 :]:
            if not isinstance(after_m, dict):
                continue
            r = str(after_m.get("role") or "")
            if (
                r == "assistant"
                and not _dsh_is_ve_fork_assistant_msg(after_m)
                and not _dsh_is_empty_assistant_stub(after_m)
            ):
                return False
            if r == "user":
                u_clean, _ = _dsh_split_user_text_and_context(
                    _dsh_extract_message_plain_text(after_m)
                )
                if (
                    u_clean.strip() and not _dsh_is_job_notice_text(u_clean)
                ) or _m_ve_gemini_common_models._dsh_user_msg_has_media_blocks(after_m):
                    return False
        return True

    last_idx, last_fid, last_ch = decisions[-1]
    if last_ch == "cancelled" and _is_tail_idx(last_idx):
        return last_fid, "cancelled", True

    for idx, fid, ch in reversed(decisions):
        if ch == "new" or ch.startswith("continue"):
            return fid, ch, _is_tail_idx(idx)
    return "", "", False


def _dsh_extract_parent_fork_id(messages: Sequence[Any], current_fork_id: str) -> str:
    """Return the resolved `call_ve_fork_*` id immediately preceding `current_fork_id` for nested forks."""
    prev_id = ""
    for m in messages:
        fid, ch = _dsh_extract_ve_fork_choice_from_tool_msg(m)
        if not fid or not (ch == "new" or ch.startswith("continue")):
            continue
        if fid == current_fork_id:
            break
        prev_id = fid
    return prev_id


def _dsh_canonicalize_assistant_turn_for_key(msg: dict[str, Any]) -> str:
    """Build a canonical fingerprint of one `role == 'assistant'` message (content + tool_calls)."""
    if _dsh_is_ve_fork_assistant_msg(msg):
        return ""
    parts: list[str] = []
    txt = _dsh_extract_message_plain_text(msg)
    if txt:
        parts.append(re.sub(r"\s+", " ", txt).strip())
    tcs = msg.get("tool_calls")
    if isinstance(tcs, list):
        for tc in tcs:
            if not isinstance(tc, dict):
                continue
            raw_fn = tc.get("function")
            fn: dict[str, Any] = raw_fn if isinstance(raw_fn, dict) else tc
            fn_name = str(fn.get("name") or "").strip()
            raw_args = fn.get("arguments")
            if isinstance(raw_args, str):
                try:
                    parsed_args = json.loads(raw_args)
                    args_canon = json.dumps(
                        parsed_args,
                        sort_keys=True,
                        separators=(",", ":"),
                        ensure_ascii=False,
                    )
                except (TypeError, ValueError):
                    args_canon = re.sub(r"\s+", " ", raw_args).strip()
            elif isinstance(raw_args, dict):
                args_canon = json.dumps(
                    raw_args, sort_keys=True, separators=(",", ":"), ensure_ascii=False
                )
            else:
                args_canon = ""
            if fn_name:
                parts.append(f"tc:{fn_name}:{args_canon}")
    return "|".join(parts)


_DSH_KNOWN_JOB_IDS_LOCK = threading.RLock()

_DSH_KNOWN_JOB_IDS: set[str] = set()

_DSH_MOVED_TO_BG_JOB_RE = re.compile(
    r"(?:^|\n)\s*(?:Command\s+|\[\s*still running\b[^\n;\]]*;\s*)?moved to background (?:job|as)\s+([A-Za-z0-9_.:-]+)",
    flags=re.IGNORECASE,
)

_DSH_JOB_COMPLETION_NOTICE_RE = re.compile(
    r"^\s*(?:"
    r"background job\s+([A-Za-z0-9_.:-]+)\s+(?:\([^\n]*?\)\s+)?finished\s+\[status:[^\n]*?\](?:\.\s*Read its output with job_output\.?)?"
    r"|background job\s+([A-Za-z0-9_.:-]+)\s*\n\[notice truncated\](?:\n[^\n]*?\bjob_output\.?)?"
    r"|job\s+([A-Za-z0-9_.:-]+)\s+had already finished\b[^\n]*"
    r"|\[background job\s+([A-Za-z0-9_.:-]+)\s+finished\b[^\r\n\]]*\]"
    r")\s*$",
    flags=re.IGNORECASE,
)

_DSH_JOB_COMPLETION_PREFIX_RE = re.compile(
    r"^\s*(?:"
    r"background job\s+([A-Za-z0-9_.:-]+)\s+(?:\([^\r\n]*?\)\s+)?finished\s+\[status:[^\r\n]*?\](?:\.\s*Read its output with job_output\.?)?"
    r"|background job\s+([A-Za-z0-9_.:-]+)\s*\r?\n\[notice truncated\](?:\r?\n[^\r\n]*?\bjob_output\.?)?"
    r"|job\s+([A-Za-z0-9_.:-]+)\s+had already finished\b[^\r\n]*"
    r"|\[background job\s+([A-Za-z0-9_.:-]+)\s+finished\b[^\r\n\]]*\]"
    r")[ \t]*(?:(?:\r?\n)+|$)",
    flags=re.IGNORECASE,
)

_DSH_JOB_STILL_RUNNING_RE = re.compile(
    r"(?:\[still running\b| keeps running in the background\b|status:\s*running\b|is still running\b)",
    flags=re.IGNORECASE,
)

_DSH_JOB_TERMINAL_NOTICE_RE = re.compile(
    r"(?:\bjob_kill\b|\bkilled\b|\bcancelled\b|\bcanceled\b|\bremoved\b|"
    r"\bno such job\b|\bunknown job\b|\bjob not found\b|"
    r"\[status:\s*(?:completed|failed|killed|cancelled|canceled|terminated|error)\b|"
    r"\[exit code:\s*-?\d+\])",
    flags=re.IGNORECASE,
)

_DSH_STALE_FILE_ERROR_RE = re.compile(
    r"\bfile (?:changed since it was read|has not been read)\b",
    flags=re.IGNORECASE,
)


def _dsh_record_job_id(job_id: str) -> str:
    norm = str(job_id or "").strip()
    if norm:
        with _DSH_KNOWN_JOB_IDS_LOCK:
            _DSH_KNOWN_JOB_IDS.add(norm)
    return norm


def _dsh_extract_moved_bg_job_id(text: str) -> str:
    """Extract `<jobId>` from a DSH tool output that cut over (`moved to background job <jobId>`)."""
    if not text:
        return ""
    m = _DSH_MOVED_TO_BG_JOB_RE.search(str(text))
    if m is None:
        return ""
    return _dsh_record_job_id(m.group(1).rstrip(".,;:)"))


def _dsh_strip_job_notice_prefix(text: str) -> str:
    """Strip any leading DSH background job completion notice block(s) from `text`, recording their job IDs."""
    rem = str(text or "").strip()
    while rem:
        m = _DSH_JOB_COMPLETION_PREFIX_RE.match(rem)
        if m is None:
            break
        matched_id = m.group(1) or m.group(2) or m.group(3) or m.group(4) or ""
        if matched_id:
            _dsh_record_job_id(matched_id)
        rem = rem[m.end() :].strip()
    return rem


def _dsh_extract_notice_job_id(text: str) -> str:
    """Return `<jobId>` when `text` is purely a DSH `tool-jobs` completion notice (`fitCompletionNotice`)."""
    raw = str(text or "").strip()
    if not raw:
        return ""
    clean_u, _ = _dsh_split_user_text_and_context(raw)
    target = (clean_u or raw).strip()
    m = _DSH_JOB_COMPLETION_NOTICE_RE.match(target)
    if m is not None:
        matched_id = m.group(1) or m.group(2) or m.group(3) or m.group(4) or ""
        if matched_id:
            return _dsh_record_job_id(matched_id)
    first_m = _DSH_JOB_COMPLETION_PREFIX_RE.match(target)
    if first_m is not None:
        first_id = (
            first_m.group(1)
            or first_m.group(2)
            or first_m.group(3)
            or first_m.group(4)
            or ""
        )
        if first_id and not _dsh_strip_job_notice_prefix(target):
            return _dsh_record_job_id(first_id)
    return ""


def _dsh_is_job_notice_text(text: str) -> bool:
    """Return True when `text` consists solely of DSH background job completion or runtime reset notice(s)."""
    raw = str(text or "").strip()
    if not raw:
        return False
    cands, _ = _dsh_scan_boundary_system_reminder_blocks(raw)
    if cands:
        parts: list[str] = []
        cur = 0
        for cs, ce, _ in cands:
            parts.append(raw[cur:cs])
            cur = ce
        parts.append(raw[cur:])
        stripped = "\n\n".join(parts).strip()
    else:
        stripped = raw
    if not stripped:
        return False
    if stripped.lower().startswith(
        "program environment reset; retained variables cleared."
    ):
        return True
    return bool(_dsh_extract_notice_job_id(stripped))


def _dsh_is_bg_job_still_running_output(text: str) -> bool:
    """Return True when a DSH tool or `job_output` response indicates the background job is still running."""
    s = str(text or "").strip()
    if not s:
        return False
    if _dsh_extract_moved_bg_job_id(s):
        return True
    if _DSH_JOB_TERMINAL_NOTICE_RE.search(s):
        return False
    return bool(_DSH_JOB_STILL_RUNNING_RE.search(s))


def _dsh_is_stale_file_error(text: str) -> bool:
    """Return True when a DSH file edit error indicates the observed file version is stale or unread."""
    s = str(text or "").strip()
    if not s:
        return False
    return bool(_DSH_STALE_FILE_ERROR_RE.search(s))


def _dsh_extract_first_turn_identity(
    messages: Sequence[Any], *, strip_compaction: bool = True
) -> tuple[str, str]:
    """Extract `(first_user_norm, first_assistant_norm)` from the first complete turn of `messages`.

    Within Turn 1 (before the first non-compaction-duplicate `assistant` message), selects the
    last non-empty `user` message so any preceding `next-step` injections are naturally bypassed.
    """
    first_user_norm = ""
    fallback_compaction_user_norm = ""
    fallback_notice_user_norm = ""
    first_assistant_parts: list[str] = []
    seen_first_user = False
    seen_turn1_assistant = False
    turn1_completed = False
    last_turn1_assistant_had_tool_calls = False
    pending_compaction_summary = ""
    turn1_boundary_passed = False
    turn1_saw_crashed_or_aborted_tool = False

    def _has_turn1_assistant_continuation(rem_msgs: Sequence[object]) -> bool:
        for nxt in rem_msgs:
            if not isinstance(nxt, dict):
                continue
            nxt_r = str(nxt.get("role") or "")
            if nxt_r == "tool":
                if _dsh_extract_ve_fork_choice_from_tool_msg(nxt)[0]:
                    continue
                t_s = _m_ve_gemini_common_models._dsh_stringify_tool_output(
                    nxt.get("content")
                )
                if _dsh_is_crashed_tool_output(t_s) or _dsh_is_aborted_tool_output(t_s):
                    return False
                continue
            if nxt_r == "assistant":
                if _dsh_is_ve_fork_assistant_msg(nxt) or _dsh_is_empty_assistant_stub(
                    nxt
                ):
                    continue
                return True
            if nxt_r == "user":
                u_c, u_ctx = _dsh_split_user_text_and_context(
                    _dsh_extract_message_plain_text(nxt)
                )
                if any(_dsh_is_turn_boundary_context_block(c) for c in u_ctx):
                    return False
                if not u_c or _dsh_is_job_notice_text(u_c):
                    continue
                if _dsh_parse_compaction_user_text(u_c)[0]:
                    return False
                continue
        return False

    for idx_m, msg in enumerate(messages):
        if not isinstance(msg, dict):
            continue
        role = str(msg.get("role") or "")
        if role == "tool":
            if _dsh_extract_ve_fork_choice_from_tool_msg(msg)[0]:
                continue
            if seen_first_user:
                seen_turn1_assistant = True
                t_out_s = _m_ve_gemini_common_models._dsh_stringify_tool_output(
                    msg.get("content")
                )
                if _dsh_is_crashed_tool_output(t_out_s) or _dsh_is_aborted_tool_output(
                    t_out_s
                ):
                    turn1_saw_crashed_or_aborted_tool = True
            continue
        if role == "assistant" and _dsh_is_ve_fork_assistant_msg(msg):
            continue
        if role == "user":
            raw_txt = _dsh_extract_message_plain_text(msg)
            clean_u, ctx_list = _dsh_split_user_text_and_context(raw_txt)
            clean_u_s = clean_u.strip()
            cands_ft, _ = _dsh_scan_boundary_system_reminder_blocks(clean_u_s)
            if cands_ft:
                rem_parts_ft: list[str] = []
                rem_cur_ft = 0
                for cs_ft, ce_ft, _ in cands_ft:
                    rem_parts_ft.append(clean_u_s[rem_cur_ft:cs_ft])
                    rem_cur_ft = ce_ft
                rem_parts_ft.append(clean_u_s[rem_cur_ft:])
                u_no_rem_ft = "\n\n".join(rem_parts_ft).strip()
            else:
                u_no_rem_ft = clean_u_s
            if (
                seen_first_user
                and seen_turn1_assistant
                and any(_dsh_is_turn_boundary_context_block(c) for c in ctx_list)
            ):
                turn1_boundary_passed = True
            if not clean_u_s:
                continue
            if bool(u_no_rem_ft) and _dsh_is_job_notice_text(u_no_rem_ft):
                if not fallback_notice_user_norm:
                    fallback_notice_user_norm = _dsh_normalize_first_user_fingerprint(
                        u_no_rem_ft, strip_compaction=strip_compaction
                    )
                continue
            if (
                strip_compaction
                and not seen_turn1_assistant
                and not turn1_boundary_passed
            ):
                is_comp, _, sum_inner, trailing_u = _dsh_parse_compaction_user_text(
                    clean_u
                )
                if is_comp:
                    if not fallback_compaction_user_norm:
                        fallback_compaction_user_norm = (
                            _dsh_normalize_first_user_fingerprint(
                                clean_u, strip_compaction=False
                            )
                        )
                    if trailing_u:
                        clean_trailing, _ = _dsh_split_user_text_and_context(trailing_u)
                        clean_tr_s = clean_trailing.strip()
                        cands_tr, _ = _dsh_scan_boundary_system_reminder_blocks(
                            clean_tr_s
                        )
                        if cands_tr:
                            rem_parts_tr: list[str] = []
                            rem_cur_tr = 0
                            for cs_tr, ce_tr, _ in cands_tr:
                                rem_parts_tr.append(clean_tr_s[rem_cur_tr:cs_tr])
                                rem_cur_tr = ce_tr
                            rem_parts_tr.append(clean_tr_s[rem_cur_tr:])
                            tr_no_rem = "\n\n".join(rem_parts_tr).strip()
                        else:
                            tr_no_rem = clean_tr_s
                        if clean_tr_s and not (
                            bool(tr_no_rem) and _dsh_is_job_notice_text(tr_no_rem)
                        ):
                            seen_first_user = True
                            first_user_norm = _dsh_normalize_first_user_fingerprint(
                                clean_trailing, strip_compaction=True
                            )
                            pending_compaction_summary = ""
                            continue
                    pending_compaction_summary = sum_inner
                    continue
            if not seen_turn1_assistant and not turn1_boundary_passed:
                if seen_first_user and not u_no_rem_ft and bool(cands_ft):
                    continue
                seen_first_user = True
                first_user_norm = _dsh_normalize_first_user_fingerprint(
                    clean_u, strip_compaction=strip_compaction
                )
            elif first_assistant_parts and not last_turn1_assistant_had_tool_calls:
                turn1_completed = True
                break
            elif turn1_boundary_passed or turn1_saw_crashed_or_aborted_tool:
                break
            elif (
                last_turn1_assistant_had_tool_calls
                and not _has_turn1_assistant_continuation(messages[idx_m + 1 :])
            ):
                break
        elif role == "assistant":
            if _dsh_is_empty_assistant_stub(msg):
                continue
            if not seen_first_user:
                if pending_compaction_summary:
                    raw_a = _dsh_extract_message_plain_text(msg)
                    if _dsh_is_compaction_duplicate_assistant(
                        raw_a, pending_compaction_summary
                    ):
                        pending_compaction_summary = ""
                continue
            seen_turn1_assistant = True
            canon_a = _dsh_canonicalize_assistant_turn_for_key(msg)
            if canon_a:
                first_assistant_parts.append(canon_a)
            tcs = msg.get("tool_calls")
            last_turn1_assistant_had_tool_calls = bool(isinstance(tcs, list) and tcs)

    if not first_user_norm:
        first_user_norm = (
            fallback_compaction_user_norm
            or fallback_notice_user_norm
            or "empty_user_message"
        )
    if (
        not turn1_completed
        and first_assistant_parts
        and not last_turn1_assistant_had_tool_calls
    ):
        last_non_ctx_role = ""
        for rev_m in reversed(messages):
            if not isinstance(rev_m, dict):
                continue
            r = str(rev_m.get("role") or "")
            if r == "tool" and _dsh_extract_ve_fork_choice_from_tool_msg(rev_m)[0]:
                continue
            if r == "assistant" and (
                _dsh_is_ve_fork_assistant_msg(rev_m)
                or _dsh_is_empty_assistant_stub(rev_m)
            ):
                continue
            if r == "user":
                u_clean, _ = _dsh_split_user_text_and_context(
                    _dsh_extract_message_plain_text(rev_m)
                )
                if not u_clean or _dsh_is_job_notice_text(u_clean):
                    continue
            last_non_ctx_role = r
            break
        if last_non_ctx_role != "tool":
            turn1_completed = True
    first_assistant_norm = "\x1f".join(first_assistant_parts) if turn1_completed else ""
    return first_user_norm, first_assistant_norm


def _dsh_conversation_keys(
    principal_id: str,
    messages: Sequence[Any],
    body: dict[str, Any] | None = None,
    headers: dict[str, str] | None = None,
    *,
    strip_compaction: bool = True,
    transcript: Any = None,
) -> tuple[str, str, str]:
    """Return `(client_session_id, boot_key, full_key)` using Turn 1 dual-key derivation."""
    principal = str(principal_id or "default").strip() or "default"
    explicit_id = ""
    if isinstance(headers, dict):
        lower_h = {str(k).lower(): str(v).strip() for k, v in headers.items() if v}
        explicit_id = (
            lower_h.get("x-session-id") or lower_h.get("x-conversation-id") or ""
        )
    if not explicit_id and isinstance(body, dict):
        raw_meta = body.get("metadata")
        meta: dict[str, Any] = raw_meta if isinstance(raw_meta, dict) else {}
        explicit_id = str(
            body.get("session_id")
            or body.get("conversation_id")
            or body.get("prompt_cache_key")
            or meta.get("session_id")
            or meta.get("conversation_id")
            or ""
        ).strip()

    if explicit_id:
        explicit_key = str(
            uuid.uuid5(
                uuid.NAMESPACE_DNS,
                f"voice-edge-gemini-dsh:{principal}:{explicit_id}",
            )
        )
        return explicit_id, explicit_key, explicit_key

    if (
        transcript is not None
        and strip_compaction
        and hasattr(transcript, "first_user_norm")
        and hasattr(transcript, "first_assistant_norm")
    ):
        first_u = str(transcript.first_user_norm or "")
        first_a = str(transcript.first_assistant_norm or "")
    else:
        first_u, first_a = _dsh_extract_first_turn_identity(
            messages, strip_compaction=strip_compaction
        )
    boot_key = _dsh_boot_key(principal, first_u, strip_compaction=False)
    full_key = ""
    if first_a:
        full_digest = hashlib.sha256(
            f"{principal}\x1e{first_u}\x1e{first_a}".encode("utf-8")
        ).hexdigest()[:16]
        full_key = f"full_{full_digest}"
    client_session_id = full_key or boot_key
    return client_session_id, boot_key, full_key


def _gemini_derive_session_identity(
    body: dict[str, Any],
    messages: Sequence[Any],
    principal_id: str = "default",
    headers: dict[str, str] | None = None,
) -> tuple[str, str]:
    """Return `(client_session_id, primary_session_key)` backed by `(boot_key, full_key)`."""
    client_sid, boot_key, full_key = _dsh_conversation_keys(
        principal_id, messages, body=body, headers=headers
    )
    return client_sid, (full_key or boot_key)


def _dsh_extract_policy(messages: Sequence[Any]) -> dict[str, str]:
    """Inspect DSH system and runtime-context prompts to determine the active DSH permission mode and workspace root.

    Strictly aligns with DSH's 3 permission modes:
      1. `read-only` (`仅可查看`):
         `Current VEH file policy: read-only...` + `Approval policy: ask...`
      2. `workspace-write` (`工作区内修改`, default):
         `Current VEH file policy: workspace-write. Any available operation enforced by the DSH file sandbox may modify files under the session workspace: "<path>"...` + `Approval policy: ask...`
      3. `danger-full-access` (`完全权限` / `自动审核`):
         `Current VEH file policy: danger-full-access. The DSH file sandbox does not restrict file modifications by available operations.`
         + `Approval prompts are disabled in this session...` (`never`) or `Approval policy: ask...` (`auto-review`).
    Also tracks mid-session mode switch notices:
      `Theapproval policy changed from "..." to "<preset>" (changed by the user).`
    """
    sandbox_mode = "workspace-write"
    approval_policy = "ask"
    workspace_root = ""
    sys_path_atom = (
        r'(?:"(?:/|~(?:/|(?=")))[^"\r\n]*"'
        r"|'(?:/|~(?:/|(?=')))[^'\r\n]*'"
        r"|`(?:/|~(?:/|(?=`)))[^`\r\n]*`"
        r'|(?:/|~(?:/|(?=\.?$)))[^\r\n"\'<>`,;()?!]*)'
    )

    def _accept_ws_cand(raw: str) -> str | None:
        s_raw = raw.strip()
        if not s_raw:
            return None
        quoted = (
            len(s_raw) >= 2 and s_raw[0] in ('"', "'", "`") and s_raw[-1] == s_raw[0]
        )
        if quoted:
            cand = s_raw[1:-1].strip()
        elif s_raw.endswith(".") and not s_raw.endswith(("/.", "/..")):
            cand = s_raw[:-1].rstrip(" \t")
        else:
            cand = s_raw
        if not quoted and re.search(r"\.[ \t]|[ \t]+-[ \t]+", cand) is not None:
            return None
        if "\n" in cand or "\r" in cand or "\\n" in cand or "\\r" in cand:
            return None
        if cand.startswith("/"):
            return os.path.normpath(cand)
        if cand == "~" or cand.startswith("~/"):
            try:
                expanded = str(Path(cand).expanduser())
            except RuntimeError:
                return None
            if expanded.startswith("/"):
                return os.path.normpath(expanded)
        return None

    wd_changed_re = re.compile(
        r'^[ \t]*The[ \t]+working[ \t]+directory[ \t]+(?:changed[ \t]+from[ \t]+"[^"\r\n]*"[ \t]+to|is[ \t]+now)[ \t]+("(?:/|~(?:/|(?=")))[^"\r\n]*")(?:[ \t]*\(changed[ \t]+by[ \t]+the[ \t]+user\))?\.?[ \t]*$',
        flags=re.IGNORECASE,
    )

    for msg in messages:
        if not isinstance(msg, dict):
            continue
        role = str(msg.get("role") or "")
        if role not in ("system", "user"):
            continue
        txt = _dsh_extract_message_plain_text(msg)
        if not txt:
            continue

        scan_items: list[tuple[str, bool]] = []
        if role == "system":
            scan_items.append((txt, True))
        else:
            _, ctx_blocks = _dsh_split_user_text_and_context(
                txt, preserve_dynamic_reminders=False
            )
            for blk in ctx_blocks:
                # Intentionally skip "runtime_cleared" to keep established sandbox_mode/approval_policy/workspace_root sticky.
                if _dsh_classify_context_block(blk) in (
                    "policy_snapshot",
                    "policy_notice",
                    "wd_notice",
                ):
                    s_blk = blk.strip()
                    if s_blk.lower().startswith("<system-reminder>"):
                        m_un = _DSH_SINGLE_SYSTEM_REMINDER_RE.fullmatch(s_blk)
                        inner_blk = m_un.group(1).strip() if m_un is not None else ""
                        if inner_blk:
                            scan_items.append((inner_blk, True))
                    elif s_blk:
                        scan_items.append((s_blk, False))

        for inner, allow_space_path in scan_items:
            path_atom = sys_path_atom if allow_space_path else _DSH_WD_PATH_ATOM
            wd_your_re = re.compile(
                rf"^[ \t]*Your[ \t]+working[ \t]+directory[ \t]+is[ \t]+({path_atom})\.?$",
                flags=re.IGNORECASE,
            )
            wd_explicit_re = re.compile(
                rf"^[ \t]*(?:Current[ \t]+)?Working[ \t]+directory[ \t]*:[ \t]*({path_atom})\.?$",
                flags=re.IGNORECASE,
            )

            for ln in inner.splitlines():
                ln_r = ln.rstrip(" \t")
                m_wd = wd_your_re.match(ln_r)
                if m_wd is not None:
                    acc = _accept_ws_cand(m_wd.group(1))
                    if acc is not None:
                        workspace_root = acc
                    continue
                m_explicit = wd_explicit_re.match(ln_r)
                if m_explicit is not None:
                    acc = _accept_ws_cand(m_explicit.group(1))
                    if acc is not None:
                        workspace_root = acc
                    continue
                m_wd_chg = wd_changed_re.match(ln)
                if m_wd_chg is not None:
                    acc = _accept_ws_cand(m_wd_chg.group(1))
                    if acc is not None:
                        workspace_root = acc
                    continue
                m_ws = _DSH_WS_POLICY_PATH_RE.match(ln)
                if m_ws is not None:
                    acc = _accept_ws_cand(m_ws.group(1))
                    if acc is not None:
                        workspace_root = acc
                m_pol = _DSH_FILE_POLICY_LINE_RE.match(
                    ln
                ) or _DSH_SANDBOX_MODE_LINE_RE.match(ln)
                if m_pol is not None:
                    sandbox_mode = m_pol.group(1).lower()
                    continue
                m_prompts = _DSH_APPROVAL_PROMPTS_LINE_RE.match(ln)
                if m_prompts is not None:
                    approval_policy = (
                        "never" if m_prompts.group(1).lower() == "disabled" else "ask"
                    )
                    continue
                m_app = _DSH_APPROVAL_POLICY_LINE_RE.match(ln)
                if m_app is not None:
                    approval_policy = (
                        "never" if m_app.group(1).lower() == "never" else "ask"
                    )
                    continue
                m_chg = _DSH_APPROVAL_POLICY_CHANGED_FULL_RE.fullmatch(ln)
                if m_chg is not None:
                    preset = (
                        re.sub(r"[ \t]+", " ", m_chg.group("target")).strip().lower()
                    )
                    if preset == "read-only":
                        sandbox_mode = "read-only"
                        approval_policy = "ask"
                    elif preset == "workspace-write":
                        sandbox_mode = "workspace-write"
                        approval_policy = "ask"
                    elif preset == "danger-full-access":
                        sandbox_mode = "danger-full-access"
                        approval_policy = "never"
                    elif preset in ("auto-review", "auto"):
                        sandbox_mode = "danger-full-access"
                        approval_policy = "ask"
                    elif preset in ("never", "never ask the user for approval"):
                        approval_policy = "never"
                    elif preset in ("ask", "on-request", "ask the user for approval"):
                        approval_policy = "ask"

    return {
        "sandbox_mode": sandbox_mode,
        "approval_policy": approval_policy,
        "workspace_root": workspace_root,
    }


def _dsh_messages_has_explicit_policy(messages: Sequence[Any]) -> bool:
    """Return True when `messages` explicitly declares a standing or changed permission policy."""
    for msg in messages:
        if not isinstance(msg, dict):
            continue
        role = str(msg.get("role") or "")
        if role not in ("system", "user"):
            continue
        txt = _dsh_extract_message_plain_text(msg)
        if not txt:
            continue
        scan_texts: list[str] = []
        if role == "system":
            scan_texts.append(txt)
        else:
            _, ctx_blocks = _dsh_split_user_text_and_context(
                txt, preserve_dynamic_reminders=False
            )
            for blk in ctx_blocks:
                if _dsh_classify_context_block(blk) in (
                    "policy_snapshot",
                    "policy_notice",
                ):
                    s_blk = blk.strip()
                    if s_blk.lower().startswith("<system-reminder>"):
                        m_un = _DSH_SINGLE_SYSTEM_REMINDER_RE.fullmatch(s_blk)
                        inner_blk = m_un.group(1).strip() if m_un is not None else ""
                    else:
                        inner_blk = s_blk
                    if inner_blk:
                        scan_texts.append(inner_blk)
        for inner in scan_texts:
            for ln in inner.splitlines():
                if (
                    _DSH_FILE_POLICY_LINE_RE.match(ln) is not None
                    or _DSH_SANDBOX_MODE_LINE_RE.match(ln) is not None
                    or _DSH_APPROVAL_PROMPTS_LINE_RE.match(ln) is not None
                    or _DSH_APPROVAL_POLICY_LINE_RE.match(ln) is not None
                    or _DSH_APPROVAL_POLICY_CHANGED_FULL_RE.fullmatch(ln) is not None
                ):
                    return True
    return False


def _robin_extract_connected_folders(
    messages: Sequence[Any],
    body: dict[str, Any] | None = None,
) -> list[str]:
    """Extract `connected_folders` strictly aligned with DSH's workspace root.

    Never expands `connected_folders` with `~`, `/tmp`, the DSH implementation checkout path,
    or paths extracted from `role == "user"` messages.
    """
    candidates: list[str] = []
    if isinstance(body, dict):
        raw_cf = body.get("connected_folders")
        if not raw_cf and isinstance(body.get("metadata"), dict):
            raw_cf = body["metadata"].get("connected_folders")
        if isinstance(raw_cf, (list, tuple)):
            for item in raw_cf:
                if isinstance(item, str) and item.strip():
                    candidates.append(item.strip())

    policy = _dsh_extract_policy(messages)
    if policy["workspace_root"]:
        candidates.append(policy["workspace_root"])

    if not candidates:
        for msg in messages:
            if not isinstance(msg, dict):
                continue
            role = str(msg.get("role") or "")
            if role != "system":
                continue
            text = _dsh_extract_message_plain_text(msg)
            if not text:
                continue
            for pat in (
                r'\bcwd\s*[:=]\s*["\'`]?([^\r\n"\'<>`]+)',
                r'\bworkspace(?:\s+root|\s+directory)?\s*[:=]\s*["\'`]?([^\r\n"\'<>`]+)',
                r"connected\s+the\s+following\s+local\s+folders[^:\n]*:\s*\[([^\]]+)\]",
            ):
                for m in re.finditer(pat, text, flags=re.IGNORECASE):
                    group_val = m.group(1).strip()
                    for part in re.split(r"[,;\n]+", group_val):
                        cleaned = part.strip().strip("'\"`[]()")
                        if cleaned.startswith("/"):
                            candidates.append(cleaned)
                        elif cleaned == "~" or cleaned.startswith("~/"):
                            try:
                                expanded = str(Path(cleaned).expanduser())
                            except RuntimeError:
                                expanded = ""
                            if expanded.startswith("/"):
                                candidates.append(expanded)

    deduped: list[str] = []
    seen: set[str] = set()
    for c in candidates:
        norm = os.path.normpath(c.strip())
        if norm and norm.startswith("/") and norm not in seen:
            seen.add(norm)
            deduped.append(norm)
    if not deduped:
        deduped.append(os.getcwd())
    return deduped


def _dsh_partition_messages(
    messages: Sequence[Any],
    *,
    mid_turn_user_indices: set[int] | None = None,
) -> tuple[list[tuple[str, str]], list[str]]:
    """Separate DSH conversation messages into `(clean_user_assistant_turns, prompt_context_blocks)`."""
    clean_turns: list[tuple[str, str]] = []
    system_blocks: list[str] = []
    reminder_blocks: list[str] = []
    latest_runtime_context: str = ""
    latest_policy_notice: str = ""
    latest_wd_notice: str = ""
    latest_time_context: str = ""
    pending_compaction_block: str = ""
    pending_compaction_summary: str = ""
    can_merge_user: bool = False
    can_merge_assistant: bool = False
    in_assistant_group: bool = False
    seen_first_assistant_turn: bool = False

    def _flush_assistant_group() -> None:
        nonlocal in_assistant_group, can_merge_assistant, seen_first_assistant_turn
        if in_assistant_group or any(r == "assistant" for r, _ in clean_turns):
            seen_first_assistant_turn = True
        in_assistant_group = False
        can_merge_assistant = False

    def _append_user_turn(u_txt: str) -> None:
        nonlocal can_merge_user
        if not u_txt:
            return
        _flush_assistant_group()
        if clean_turns and clean_turns[-1][0] == "user" and can_merge_user:
            clean_turns[-1] = ("user", f"{clean_turns[-1][1]}\n\n{u_txt}")
        else:
            clean_turns.append(("user", u_txt))
        can_merge_user = True

    def _record_context_blocks(
        ctx_items: Sequence[str], *, skip_dynamic_reminders: bool = False
    ) -> None:
        nonlocal \
            latest_runtime_context, \
            latest_policy_notice, \
            latest_wd_notice, \
            latest_time_context
        for c_blk in ctx_items:
            cls_blk = _dsh_classify_context_block(c_blk)
            if cls_blk == "runtime_cleared":
                latest_runtime_context = c_blk
                latest_policy_notice = ""
                latest_wd_notice = ""
                continue
            if cls_blk == "policy_snapshot":
                if _dsh_snapshot_has_valid_wd(c_blk):
                    latest_wd_notice = ""
                elif not latest_wd_notice:
                    prev_wd = (
                        _dsh_extract_valid_wd_lines(latest_policy_notice)
                        if latest_policy_notice
                        else ""
                    ) or (
                        _dsh_extract_valid_wd_lines(latest_runtime_context)
                        if latest_runtime_context
                        else ""
                    )
                    if prev_wd:
                        latest_wd_notice = prev_wd
                latest_runtime_context = c_blk
                latest_policy_notice = ""
            elif cls_blk == "policy_notice":
                if _dsh_snapshot_has_valid_wd(c_blk):
                    latest_wd_notice = ""
                elif not latest_wd_notice and latest_policy_notice:
                    prev_wd = _dsh_extract_valid_wd_lines(latest_policy_notice)
                    if prev_wd:
                        latest_wd_notice = prev_wd
                latest_policy_notice = c_blk
            elif cls_blk == "wd_notice":
                latest_wd_notice = c_blk
            elif cls_blk == "time_ctx":
                latest_time_context = c_blk
            elif (
                skip_dynamic_reminders
                and _dsh_split_user_text_and_context(
                    c_blk, preserve_dynamic_reminders=True
                )[0].strip()
                != ""
            ):
                continue
            else:
                _dsh_upsert_reminder_block(reminder_blocks, c_blk)

    has_mid_turn_indices = mid_turn_user_indices is not None
    if mid_turn_user_indices is None:
        mid_turn_user_indices = set()
    in_tool_hop: bool = False
    for msg_idx, msg in enumerate(messages):
        if not isinstance(msg, dict):
            continue
        role = str(msg.get("role") or "")
        if role == "tool":
            if not _dsh_extract_ve_fork_choice_from_tool_msg(msg)[0]:
                can_merge_user = False
                in_tool_hop = True
                _flush_assistant_group()
            continue
        if role == "assistant" and _dsh_is_ve_fork_assistant_msg(msg):
            continue
        # Record raw-role group boundaries before text extraction or content filtering so
        # non-empty `thinking`, empty `assistant`, and compaction-duplicate `assistant`
        # messages advance `in_assistant_group` / `seen_first_assistant_turn` identically to Continue `sessionHistory.ts`.
        if role in ("assistant", "thinking"):
            if role == "assistant" and not _dsh_is_empty_assistant_stub(msg):
                in_tool_hop = False
            in_assistant_group = True
            if msg.get("tool_calls") or msg.get("reasoning_content"):
                can_merge_user = False
            if role == "thinking":
                continue
        elif role == "user":
            _flush_assistant_group()
        raw_txt = _dsh_extract_message_plain_text(msg)
        if not raw_txt:
            if role == "user":
                if not _m_ve_gemini_common_models._dsh_user_msg_has_media_blocks(msg):
                    continue
            else:
                continue
        if role == "system":
            system_blocks.append(raw_txt.strip())
            continue
        if role == "user":
            clean_u, ctx_list = _dsh_split_user_text_and_context(raw_txt)
            is_turn_boundary = any(
                _dsh_is_turn_boundary_context_block(
                    c, allow_turn1_step1=bool(clean_turns)
                )
                for c in ctx_list
            )
            if is_turn_boundary:
                can_merge_user = False
            if in_tool_hop:
                has_human_or_media = bool(
                    clean_u and not _dsh_is_job_notice_text(clean_u)
                ) or _m_ve_gemini_common_models._dsh_user_msg_has_media_blocks(msg)
                if is_turn_boundary or (
                    has_mid_turn_indices
                    and msg_idx not in mid_turn_user_indices
                    and has_human_or_media
                ):
                    in_tool_hop = False
            skip_dyn = in_tool_hop or (
                has_mid_turn_indices and msg_idx in mid_turn_user_indices
            )
            _record_context_blocks(ctx_list, skip_dynamic_reminders=skip_dyn)
            if (
                not clean_u
                and msg_idx not in mid_turn_user_indices
                and _m_ve_gemini_common_models._dsh_user_msg_has_media_blocks(msg)
            ):
                att_specs = _robin_extract_message_attachments(msg)
                clean_u = att_specs[0].file_name if att_specs else "[attachment]"
            clean_u_s = clean_u.strip()
            if (
                not clean_u
                or msg_idx in mid_turn_user_indices
                or _dsh_is_job_notice_text(clean_u_s)
            ):
                continue
            clean_u = _dsh_strip_job_notice_prefix(clean_u)
            if not clean_u:
                continue
            is_comp, comp_blk, sum_inner, trailing_u = _dsh_parse_compaction_user_text(
                clean_u
            )
            if is_comp:
                if trailing_u:
                    clean_trailing, extra_ctx = _dsh_split_user_text_and_context(
                        trailing_u
                    )
                    _record_context_blocks(extra_ctx, skip_dynamic_reminders=skip_dyn)
                    if _dsh_is_job_notice_text(clean_trailing):
                        clean_trailing = ""
                    else:
                        clean_trailing = _dsh_strip_job_notice_prefix(clean_trailing)
                    combined_u = (
                        f"{comp_blk}\n\n{clean_trailing}"
                        if clean_trailing
                        else comp_blk
                    )
                    _append_user_turn(combined_u)
                    pending_compaction_block = ""
                    pending_compaction_summary = ""
                else:
                    pending_compaction_block = comp_blk
                    pending_compaction_summary = sum_inner
                continue
            if pending_compaction_block:
                _append_user_turn(f"{pending_compaction_block}\n\n{clean_u}")
                pending_compaction_block = ""
                pending_compaction_summary = ""
            else:
                _append_user_turn(clean_u)
        elif role == "assistant":
            clean_a = _m_ve_gemini_common_models._robin_strip_action_card_markers(
                raw_txt
            )[0].strip()
            if pending_compaction_summary and _dsh_is_compaction_duplicate_assistant(
                clean_a, pending_compaction_summary
            ):
                pending_compaction_summary = ""
                continue
            if pending_compaction_block:
                _append_user_turn(pending_compaction_block)
                pending_compaction_block = ""
                pending_compaction_summary = ""
            can_merge_user = False
            in_assistant_group = True
            if (
                clean_turns
                and clean_turns[-1][0] == "assistant"
                and can_merge_assistant
                and seen_first_assistant_turn
            ):
                clean_turns[-1] = ("assistant", f"{clean_turns[-1][1]}{clean_a}")
            else:
                clean_turns.append(("assistant", clean_a))
            can_merge_assistant = True

    if pending_compaction_block:
        _append_user_turn(pending_compaction_block)

    prompt_blocks: list[str] = []
    for sb in system_blocks:
        if sb and sb not in prompt_blocks:
            prompt_blocks.append(sb)
    for rb in reminder_blocks:
        if rb and rb not in prompt_blocks:
            prompt_blocks.append(rb)
    if latest_runtime_context and latest_runtime_context not in prompt_blocks:
        prompt_blocks.append(latest_runtime_context)
    if latest_policy_notice and latest_policy_notice not in prompt_blocks:
        prompt_blocks.append(latest_policy_notice)
    if latest_wd_notice and latest_wd_notice not in prompt_blocks:
        prompt_blocks.append(latest_wd_notice)
    if latest_time_context and latest_time_context not in prompt_blocks:
        prompt_blocks.append(latest_time_context)
    return clean_turns, prompt_blocks


def _robin_partition_dsh_messages(
    messages: Sequence[Any],
) -> tuple[list[tuple[str, str]], list[str]]:
    """Separate DSH conversation messages into `(clean_user_assistant_turns, prompt_context_blocks)` for Robin."""
    return _dsh_partition_messages(
        messages,
        mid_turn_user_indices=_robin_identify_mid_turn_user_indices(messages),
    )


_DSH_CRASHED_TOOL_OUTPUT_RE = re.compile(
    r"\A\s*(?:"
    r"(?:error:\s*)?tool\s+execution\s+interrupted\s+because\s+the\s+(?:client|harness)\s+crashed[^\r\n]*"
    r"|the\s+tool\s+call\s+was\s+interrupted\s+after\s+it\s+was\s+recorded[^\r\n]*"
    r"|the\s+tool\s+call\s+was\s+interrupted\s+before\s+the\s+harness\s+recorded\s+it\s+as\s+started[^\r\n]*"
    r"|(?:(?:error:\s*)?(?:command|tool(?:\s+call)?)\s+was\s+(?:interrupted|aborted)\s+(?:after\s+it\s+was\s+recorded|before\s+the\s+tool\s+finished)[^\r\n]*)"
    r"|[^\r\n]*?\bwas\s+aborted\s+before\s+the\s+tool\s+finished\.?"
    r"|[^\r\n]*?\btool\s+outcome\s+unknown\.?"
    r"|[^\r\n]*?\bterminated\s+unexpectedly\s+while\s+running\b[^\r\n]*"
    r")(?:\s*\r?\n\s*\[(?:exit\s+code|status):[^\]]*\])?\s*\Z",
    flags=re.IGNORECASE,
)

_DSH_ABORTED_TOOL_OUTPUT_RE = re.compile(
    r"\A\s*(?:"
    r"error:\s*tool\s+call\s+aborted(?:\s+before\s+dispatch)?\.?"
    r"|the\s+user\s+cancelled\s+this\s+tool\s+call\.?"
    r")(?:\s*\r?\n\s*\[(?:exit\s+code|status):[^\]]*\])?\s*\Z",
    flags=re.IGNORECASE,
)


def _dsh_is_crashed_tool_output(text: str) -> bool:
    """Return True when `text` matches a synthetic crash/interrupted tool closer."""
    s = str(text or "").strip()
    return bool(s and _DSH_CRASHED_TOOL_OUTPUT_RE.match(s))


def _dsh_is_aborted_tool_output(text: str) -> bool:
    """Return True when `text` matches a user-aborted tool result from manual stop."""
    s = str(text or "").strip()
    return bool(s and _DSH_ABORTED_TOOL_OUTPUT_RE.match(s))


def _dsh_extract_crash_recovery_context(messages: Sequence[Any]) -> str:
    """Extract `<crash_recovery_context>` when the immediately preceding turn was interrupted by a client harness crash."""
    msg_list = list(messages or [])
    if not msg_list:
        return ""
    last_non_sys = _dsh_last_effective_non_sys_msg(msg_list)
    if (
        not isinstance(last_non_sys, dict)
        or str(last_non_sys.get("role") or "") != "user"
    ):
        return ""
    crashed_items: list[str] = []
    seen_trailing_user = False
    seen_tool = False
    for msg in reversed(msg_list):
        if not isinstance(msg, dict):
            continue
        role = str(msg.get("role") or "")
        if role in ("system", "developer", "thinking"):
            continue
        if (
            _dsh_is_ve_fork_assistant_msg(msg)
            or _dsh_extract_ve_fork_choice_from_tool_msg(msg)[0]
        ):
            continue
        if role == "user":
            u_clean, _ = _dsh_split_user_text_and_context(
                _dsh_extract_message_plain_text(msg)
            )
            if (
                not u_clean.strip()
                and not _m_ve_gemini_common_models._dsh_user_msg_has_media_blocks(msg)
            ):
                continue
            if not seen_trailing_user or not seen_tool:
                seen_trailing_user = True
                continue
            if crashed_items:
                break
            return ""
        if role == "tool":
            seen_tool = True
            t_out = _m_ve_gemini_common_models._dsh_stringify_tool_output(
                msg.get("content")
            ).strip()
            if t_out and _DSH_CRASHED_TOOL_OUTPUT_RE.search(t_out):
                tc_id = str(msg.get("tool_call_id") or msg.get("id") or "").strip()
                t_name = str(msg.get("name") or "tool").strip()
                snippet = re.sub(r"\s+", " ", t_out)[:240]
                label = f"{t_name} ({tc_id})" if tc_id else t_name
                crashed_items.append(f"- {label}: {snippet}")
            continue
        if role == "assistant":
            if _dsh_is_empty_assistant_stub(msg):
                continue
            break
    if not crashed_items:
        return ""
    crashed_items.reverse()
    lines = [
        "<crash_recovery_context>",
        "The previous turn was interrupted because the client harness crashed or restarted while executing tool call(s):",
        *crashed_items,
        "</crash_recovery_context>",
    ]
    return "\n".join(lines)


def _robin_extract_dsh_prompt_context(messages: Sequence[Any]) -> str:
    """Return the combined system instructions, `<system-reminder>`, and DSH runtime policy blocks for Robin."""
    _, prompt_blocks = _robin_partition_dsh_messages(messages)
    crash_ctx = _dsh_extract_crash_recovery_context(messages)
    if crash_ctx and crash_ctx not in prompt_blocks:
        prompt_blocks.append(crash_ctx)
    return "\n\n".join(prompt_blocks).strip()


_CONTINUE_CHAT_DESCRIBER_RE = re.compile(
    r"^\s*given\s+the\s+following\.\.\.\s*please\s+reply\s+with\s+a\s+title\s+for\s+the\s+chat\s+that\s+is\s+3-4\s+words\s+in\s+length[^\n]*\n*",
    flags=re.IGNORECASE,
)


def _is_chat_describer_prompt_text(text: str) -> bool:
    """Return True when `text` starts with Continue's `ChatDescriber.prompt`."""
    return bool(_CONTINUE_CHAT_DESCRIBER_RE.match(str(text or "")))


def _strip_chat_describer_prompt(text: str) -> str:
    """Strip Continue's `ChatDescriber.prompt` prefix from `text`."""
    return _CONTINUE_CHAT_DESCRIBER_RE.sub("", str(text or ""), count=1).strip()


def _is_gemini_title_generation_request(
    messages: Sequence[Any], tools: Sequence[Any] | None = None
) -> bool:
    """Return True when the request is a DSH or Continue session title generation call."""
    if not messages:
        return False
    for msg in reversed(messages):
        if not isinstance(msg, dict):
            continue
        if str(msg.get("role") or "") == "user":
            txt = _dsh_extract_message_plain_text(msg)
            if _is_chat_describer_prompt_text(txt):
                return True
            break
    if tools:
        return False
    if len(messages) > 6:
        return False
    combined_sys = ""
    combined_user = ""
    for msg in messages:
        if not isinstance(msg, dict):
            continue
        role = str(msg.get("role") or "")
        txt = _dsh_extract_message_plain_text(msg)
        if role == "system":
            combined_sys += "\n" + txt
        elif role == "user":
            combined_user += "\n" + txt
    low_sys = combined_sys.lower()
    low_user = combined_user.lower()
    if "generate the session title from this json array of human messages" in low_user:
        return True
    if "create a concise title for an ai coding-assistant session" in low_sys:
        return True
    if ("generate a concise" in low_sys or "generate a concise" in low_user) and (
        "session title" in low_sys
        or "session title" in low_user
        or "title for this" in low_sys
    ):
        return True
    return False


def _dsh_is_compaction_engine_prompt(text: str) -> bool:
    """Return True when `text` is a standalone DSH or Continue compaction / checkpoint summarization instruction."""
    low_strip = str(text or "").strip().lower()
    if not low_strip:
        return False
    if (
        "# resuming from a compaction" in low_strip
        or "notifying the user that the remote context has been compacted by google"
        in low_strip
    ):
        return False
    if re.match(
        r"^\s*you are now acting as a compaction engine\b",
        low_strip,
    ):
        return True
    if (
        re.match(
            r"^\s*you are performing context compaction\b",
            low_strip,
        )
        and "<compacted-summary>" in low_strip
        and (
            "produce a" in low_strip
            or "write a" in low_strip
            or "generate a" in low_strip
            or "structured checkpoint" in low_strip
        )
    ):
        return True
    if (
        low_strip.startswith(
            "create a comprehensive summary of this conversation that captures all essential information needed to continue the work seamlessly"
        )
        and "conversation overview" in low_strip
    ):
        return True
    return False


_VE_UNCOMPACT_MARKER = "[VE_UNCOMPACT_SESSION]"


def _is_gemini_uncompact_request(
    messages: Sequence[Any], body: dict[str, Any] | None = None
) -> bool:
    """Return True when the request is a Continue `conversation/uncompact` control call."""
    if isinstance(body, dict) and bool(body.get("_ve_uncompact")):
        return True
    if not messages:
        return False
    for msg in reversed(messages):
        if not isinstance(msg, dict):
            continue
        r = str(msg.get("role") or "")
        if r in ("system", "developer", "thinking"):
            continue
        if r == "user":
            txt = _dsh_extract_message_plain_text(msg).strip()
            return txt == _VE_UNCOMPACT_MARKER
        return False
    return False


def _is_gemini_compaction_summary_request(
    messages: Sequence[Any], tools: Sequence[Any] | None = None
) -> bool:
    """Return True when the request is an internal conversation compaction / checkpoint summary call."""
    _ = tools
    if not messages:
        return False
    last_dict_msg: dict[str, Any] | None = None
    for msg in reversed(messages):
        if not isinstance(msg, dict):
            continue
        r_chk = str(msg.get("role") or "")
        if r_chk in ("system", "developer", "thinking"):
            continue
        if (
            _dsh_is_ve_fork_assistant_msg(msg)
            or _dsh_extract_ve_fork_choice_from_tool_msg(msg)[0]
            or _dsh_is_empty_assistant_stub(msg)
        ):
            continue
        last_dict_msg = msg
        break
    if last_dict_msg is None or str(last_dict_msg.get("role") or "") != "user":
        return False
    for msg in messages:
        if not isinstance(msg, dict):
            continue
        if str(msg.get("role") or "") == "system":
            sys_txt = _dsh_extract_message_plain_text(msg)
            if _dsh_is_compaction_engine_prompt(sys_txt):
                return True
    last_raw = _dsh_extract_message_plain_text(last_dict_msg)
    clean_u, _ = _dsh_split_user_text_and_context(last_raw)
    cand_u = (clean_u or last_raw).strip()
    if not cand_u:
        return False
    is_comp, _, _, _ = _dsh_parse_compaction_user_text(cand_u)
    if is_comp:
        return False
    return _dsh_is_compaction_engine_prompt(cand_u)


_VE_RELAY_VEH_MENTION_SUFFIX = "\n\n(提示：如需操作用户端工作区、文件，可以在本会话使用 @VEH MCP Server 提供的工具。)"


def _dsh_normalize_title_text(text: str) -> str:
    """Collapse whitespace and normalize `<file_content>` blocks so server titles and turn hashes compare reliably."""
    s = _dsh_canonicalize_file_content_for_identity(str(text or ""))
    return re.sub(r"\s+", " ", s).strip()


def _dsh_title_is_provisional(title: str, query_text: str) -> bool:
    """Return True when `title` is only the provisional echo (full or server-truncated prefix) of the user query."""
    raw_title_s = str(title or "").strip()
    title_norm = _dsh_normalize_title_text(raw_title_s)
    if not title_norm:
        return True
    if (
        len(title_norm) > 200
        or "\n" in raw_title_s
        or "\r" in raw_title_s
        or title_norm.startswith("```")
    ):
        return True
    if title_norm.lower() in ("@dsh mcp server", "@veh mcp server"):
        return True
    if title_norm.startswith('[File "') or title_norm.startswith('Image "'):
        return True
    stripped_title_norm = re.sub(
        r"^@(?:dsh|veh)\s+mcp\s+server\b\s*",
        "",
        title_norm,
        flags=re.IGNORECASE,
    ).strip()
    title_variants = [title_norm]
    if stripped_title_norm and stripped_title_norm != title_norm:
        title_variants.append(stripped_title_norm)
    raw_query = str(query_text or "")
    stripped_query = _DSH_IMAGE_HANDLE_INLINE_RE.sub(
        "",
        _m_ve_gemini_common_models._DSH_FILE_HANDLE_RE.sub(
            "", _DSH_FILE_HANDLE_PREFIX_RE.sub("", raw_query)
        ),
    ).strip()
    base_candidates = [raw_query]
    if stripped_query and stripped_query not in base_candidates:
        base_candidates.append(stripped_query)
    candidates: list[str] = []
    for base_q in base_candidates:
        if base_q not in candidates:
            candidates.append(base_q)
        for pfx in ("@DSH MCP Server", "@VEH MCP Server"):
            prefixed_q = f"{pfx}\n{base_q}" if base_q else pfx
            if prefixed_q not in candidates:
                candidates.append(prefixed_q)
            suffixed_q = (
                f"{base_q}{_VE_RELAY_VEH_MENTION_SUFFIX}"
                if base_q
                else _VE_RELAY_VEH_MENTION_SUFFIX.strip()
            )
            if suffixed_q not in candidates:
                candidates.append(suffixed_q)
    for t_var in title_variants:
        stem = re.sub(r"(?:\.{2,}|…+)\s*$", "", t_var).strip()
        for cand_q in candidates:
            query_norm = _dsh_normalize_title_text(cand_q)
            if not query_norm:
                continue
            if t_var == query_norm:
                return True
            raw_prefix_norm = _dsh_normalize_title_text(cand_q.strip()[:100])
            if raw_prefix_norm and t_var == raw_prefix_norm:
                return True
            if len(t_var) >= 24 and query_norm.startswith(t_var):
                return True
            if (
                stem
                and stem != t_var
                and len(stem) >= 4
                and query_norm.startswith(stem)
            ):
                return True
    return False


def _dsh_extract_title_request_boot_key(
    messages: Sequence[Any], principal_id: str = "default"
) -> tuple[str, str]:
    """Extract `(boot_key, first_human_text)` from a DSH or Continue title generation request."""
    principal = str(principal_id or "default").strip() or "default"
    first_human_text = ""
    for msg in messages:
        if not isinstance(msg, dict) or str(msg.get("role") or "") != "user":
            continue
        raw = _dsh_extract_message_plain_text(msg)
        if not raw:
            continue
        if _is_chat_describer_prompt_text(raw):
            stripped_cd = _strip_chat_describer_prompt(raw)
            if stripped_cd:
                first_part = stripped_cd.split("\n\n", 1)[0].strip()
                clean_cd, _ = _dsh_split_user_text_and_context(
                    first_part or stripped_cd
                )
                if clean_cd and not _dsh_is_job_notice_text(clean_cd):
                    first_human_text = clean_cd
                    break
            continue
        idx_arr = raw.find("[")
        ridx_arr = raw.rfind("]")
        if idx_arr != -1 and ridx_arr > idx_arr:
            try:
                arr = json.loads(raw[idx_arr : ridx_arr + 1])
                if isinstance(arr, list):
                    for item in reversed(arr):
                        cand_txt = ""
                        if isinstance(item, dict) and isinstance(item.get("text"), str):
                            cand_txt = item["text"]
                        elif isinstance(item, str):
                            cand_txt = item
                        clean_u, _ = _dsh_split_user_text_and_context(cand_txt)
                        if not clean_u or _dsh_is_job_notice_text(clean_u):
                            continue
                        is_comp, _, _, trailing_u = _dsh_parse_compaction_user_text(
                            clean_u
                        )
                        if is_comp:
                            if trailing_u:
                                clean_t, _ = _dsh_split_user_text_and_context(
                                    trailing_u
                                )
                                if clean_t and not _dsh_is_job_notice_text(clean_t):
                                    first_human_text = clean_t
                                    break
                            continue
                        first_human_text = clean_u
                        break
            except (json.JSONDecodeError, TypeError, ValueError):
                pass
        if not first_human_text:
            clean_u, _ = _dsh_split_user_text_and_context(raw)
            if clean_u and not _dsh_is_job_notice_text(clean_u):
                first_human_text = clean_u
        if first_human_text:
            break

    return _dsh_boot_key(principal, first_human_text), first_human_text


def _robin_compute_turns_hash(turns: Sequence[tuple[str, str]]) -> str:
    """Compute a deterministic hash over clean `(role, text)` turn pairs."""
    if not turns:
        return ""
    parts = [f"{r}:{_dsh_normalize_title_text(t)}" for r, t in turns]
    joined = "\x1e".join(parts)
    return hashlib.sha256(joined.encode("utf-8")).hexdigest()[:16]


def _robin_extract_aligned_user_query(
    messages: Sequence[Any],
    *,
    has_remote_parent: bool,
    synced_turn_count: int = 0,
    empty_on_post_turn_notice: bool = False,
    transcript: Any = None,
) -> str:
    """Extract the clean user query text aligned with Gemini.app's native ProcessQuery framing."""
    if transcript is not None and hasattr(transcript, "clean_turns"):
        user_assistant_turns = list(transcript.clean_turns)
    else:
        user_assistant_turns, _ = _robin_partition_dsh_messages(messages)
    user_only = [t for r, t in user_assistant_turns if r == "user" and t.strip()]
    has_assistant = any(r == "assistant" for r, _ in user_assistant_turns)
    last_assistant_has_tool_calls = False
    trailing_user_has_runtime_ctx = False
    trailing_has_crashed_or_aborted_tool = False
    for msg in reversed(list(messages)):
        if not isinstance(msg, dict):
            continue
        r = str(msg.get("role") or "")
        if r == "user":
            _, u_ctx = _dsh_split_user_text_and_context(
                _dsh_extract_message_plain_text(msg)
            )
            if any(
                _dsh_is_turn_boundary_context_block(c, allow_turn1_step1=True)
                for c in u_ctx
            ):
                trailing_user_has_runtime_ctx = True
        elif r == "tool":
            t_out_s = _m_ve_gemini_common_models._dsh_stringify_tool_output(
                msg.get("content")
            )
            if _dsh_is_crashed_tool_output(t_out_s) or _dsh_is_aborted_tool_output(
                t_out_s
            ):
                trailing_has_crashed_or_aborted_tool = True
        elif r == "assistant":
            if _dsh_is_ve_fork_assistant_msg(msg) or _dsh_is_empty_assistant_stub(msg):
                continue
            last_assistant_has_tool_calls = bool(
                isinstance(msg.get("tool_calls"), list) and msg.get("tool_calls")
            )
            break

    is_post_notice = (
        bool(transcript.is_post_turn_notice_only)
        if (transcript is not None and hasattr(transcript, "is_post_turn_notice_only"))
        else _dsh_has_trailing_post_turn_job_notice_only(messages)
    )
    if empty_on_post_turn_notice and is_post_notice:
        return ""

    if has_remote_parent:
        if 0 < synced_turn_count < len(user_assistant_turns) - 1:
            raw_unsynced = user_assistant_turns[synced_turn_count:]
            unsynced: list[tuple[str, str]] = []
            for idx_u, (role_u, txt_u) in enumerate(raw_unsynced):
                if (
                    idx_u < len(raw_unsynced) - 1
                    and role_u == "assistant"
                    and _m_ve_gemini_common_models._VE_CHAINED_TURN_SEP in txt_u
                ):
                    after_sep = txt_u.split(
                        _m_ve_gemini_common_models._VE_CHAINED_TURN_SEP, 1
                    )[1].strip()
                    if after_sep.startswith("> ⚠️ 串联追问未完成："):
                        continue
                unsynced.append((role_u, txt_u))
            if len(unsynced) > 1 and any(
                role == "assistant" for role, _ in unsynced[:-1]
            ):
                formatted_delta: list[str] = []
                for role, txt in unsynced[:-1]:
                    label = "User" if role == "user" else "Assistant"
                    formatted_delta.append(f"{label}: {txt}")
                formatted_delta.append(unsynced[-1][1])
                return "\n\n".join(formatted_delta)
        return user_only[-1] if user_only else "Continue"

    if not user_only:
        return "Hello"

    is_compaction_req = (
        bool(transcript.is_compaction_req)
        if (transcript is not None and hasattr(transcript, "is_compaction_req"))
        else _is_gemini_compaction_summary_request(messages)
    )
    is_first_compaction, comp_blk, _, post_comp_u0 = _dsh_parse_compaction_user_text(
        user_only[0]
    )
    _, first_a_norm = _dsh_extract_first_turn_identity(messages)
    turn1_completed = bool(first_a_norm)
    assistant_turn_count = sum(
        1 for r_turn, _ in user_assistant_turns if r_turn == "assistant"
    )
    if not is_compaction_req and (
        (not has_assistant and len(user_only) == 1)
        or (
            not is_first_compaction
            and (
                not has_assistant
                or (
                    last_assistant_has_tool_calls
                    and not turn1_completed
                    and assistant_turn_count <= 1
                    and len(user_only) <= 2
                    and not trailing_user_has_runtime_ctx
                    and not trailing_has_crashed_or_aborted_tool
                )
            )
        )
    ):
        if (
            trailing_user_has_runtime_ctx or trailing_has_crashed_or_aborted_tool
        ) and len(user_only) > 1:
            return user_only[-1]
        return user_only[0]

    formatted: list[str] = []
    for idx, (role, txt) in enumerate(user_assistant_turns[:-1]):
        if idx == 0 and is_first_compaction and role == "user" and comp_blk:
            formatted.append(comp_blk)
            if post_comp_u0.strip():
                formatted.append(f"User: {post_comp_u0.strip()}")
            continue
        label = "User" if role == "user" else "Assistant"
        formatted.append(f"{label}: {txt}")
    formatted.append(user_assistant_turns[-1][1])
    return "\n\n".join(formatted)


_ROBIN_SENT_TOOL_TOKENS_LOCK = threading.RLock()

_ROBIN_SENT_TOOL_TOKENS: OrderedDict[str, int] = OrderedDict()


def _robin_record_sent_tool_tokens(tool_call_id: str, token_count: int) -> None:
    """Record the ERT-delivered token count for `tool_call_id` so subsequent DSH pruning never drops usage."""
    tc_id = str(tool_call_id or "").strip()
    if not tc_id or token_count <= 0:
        return
    with _ROBIN_SENT_TOOL_TOKENS_LOCK:
        prev = _ROBIN_SENT_TOOL_TOKENS.get(tc_id, 0)
        _ROBIN_SENT_TOOL_TOKENS[tc_id] = max(prev, int(token_count))
        _ROBIN_SENT_TOOL_TOKENS.move_to_end(tc_id)
        while len(_ROBIN_SENT_TOOL_TOKENS) > 4096:
            _ROBIN_SENT_TOOL_TOKENS.popitem(last=False)


def _robin_estimate_ert_tool_output_tokens(
    raw_text: str,
    tool_name: str = "",
    *,
    tool_call_id: str = "",
) -> int:
    """Estimate the token count of a tool output as actually delivered over `ExecuteRemoteTools`."""
    tc_id = str(tool_call_id or "").strip()
    db_looked_up = False
    if tc_id:
        with _ROBIN_SENT_TOOL_TOKENS_LOCK:
            recorded = _ROBIN_SENT_TOOL_TOKENS.get(tc_id)
            if recorded is not None and recorded >= 0:
                _ROBIN_SENT_TOOL_TOKENS.move_to_end(tc_id)
                return recorded
        if "[... tool result middle pruned ...]" in str(raw_text or ""):
            try:
                db_inv = get_dsh_store().get_invocation_result_by_public_id(tc_id)
                db_looked_up = True
            except Exception:
                db_inv = None
            if db_inv is not None:
                db_tool, db_res = db_inv
                if len(db_res) > len(str(raw_text or "")):
                    raw_text = db_res
                    if not tool_name and db_tool:
                        tool_name = db_tool

    def _cache_est(val: int) -> int:
        est_val = max(0, int(val))
        if tc_id and db_looked_up:
            with _ROBIN_SENT_TOOL_TOKENS_LOCK:
                if tc_id not in _ROBIN_SENT_TOOL_TOKENS:
                    _ROBIN_SENT_TOOL_TOKENS[tc_id] = est_val
                    _ROBIN_SENT_TOOL_TOKENS.move_to_end(tc_id)
                    while len(_ROBIN_SENT_TOOL_TOKENS) > 4096:
                        _ROBIN_SENT_TOOL_TOKENS.popitem(last=False)
        return est_val

    s = str(raw_text or "")
    if not s.strip():
        return _cache_est(0)

    clean_tool = str(tool_name or "").strip().lower()
    for prefix in ("client:", "dsh:", "veh:", "client/", "dsh/", "veh/"):
        if clean_tool.startswith(prefix):
            clean_tool = clean_tool[len(prefix) :].strip()
            break

    is_err = _m_ve_gemini_common_models._dsh_is_tool_error(s)
    if (
        clean_tool
        in (
            "write",
            "write_to_file",
            "edit",
            "replace_file_content",
            "multi_replace_file_content",
        )
        and not is_err
        and "not found" not in s.lower()
    ):
        return _cache_est(16)

    if clean_tool in ("grep", "grep_search", "find_by_name", "glob", "list_dir"):
        lines = [ln for ln in s.splitlines() if ln.strip()][:50]
        capped_s = "\n".join(lines)
        return _cache_est(max(1, (len(capped_s) + 3) // 4) if capped_s else 1)

    max_chars = (
        _m_ve_gemini_common_models.GEMINI_ROBIN_COMMAND_OUTPUT_MAX_CHARS
        if clean_tool in ("bash", "run_command", "command_status", "job_output")
        else 120000
    )
    eff_len = min(len(s), max_chars)
    return _cache_est(max(1, (eff_len + 3) // 4))


def _robin_synced_turns_end_msg_index(
    messages: Sequence[Any],
    synced_turn_count: int,
    default_end_idx: int,
) -> int:
    """Return the message index in `messages` where the first `synced_turn_count` clean turns end."""
    if synced_turn_count <= 0:
        return default_end_idx
    msg_list = list(messages or [])
    if not msg_list:
        return 0
    mid_turn_user_indices = _robin_identify_mid_turn_user_indices(msg_list)
    clean_turns: list[tuple[str, str]] = []
    pending_compaction_block: str = ""
    pending_compaction_summary: str = ""
    can_merge_user: bool = False

    def _would_exceed_on_user(u_txt: str) -> bool:
        if not u_txt:
            return False
        if clean_turns and clean_turns[-1][0] == "user" and can_merge_user:
            return False
        return len(clean_turns) >= synced_turn_count

    def _append_user_turn(u_txt: str) -> None:
        nonlocal can_merge_user
        if not u_txt:
            return
        if clean_turns and clean_turns[-1][0] == "user" and can_merge_user:
            clean_turns[-1] = ("user", f"{clean_turns[-1][1]}\n\n{u_txt}")
        else:
            clean_turns.append(("user", u_txt))
        can_merge_user = True

    for msg_idx, msg in enumerate(msg_list):
        if msg_idx >= default_end_idx:
            break
        if not isinstance(msg, dict):
            continue
        role = str(msg.get("role") or "")
        if role == "tool":
            if not _dsh_extract_ve_fork_choice_from_tool_msg(msg)[0]:
                can_merge_user = False
            continue
        if role == "assistant" and _dsh_is_ve_fork_assistant_msg(msg):
            continue
        raw_txt = _dsh_extract_message_plain_text(msg)
        if not raw_txt:
            if role == "assistant" and (
                msg.get("tool_calls") or msg.get("reasoning_content")
            ):
                can_merge_user = False
            continue
        if role == "system":
            continue
        if role == "user":
            clean_u, ctx_list = _dsh_split_user_text_and_context(raw_txt)
            if any(_dsh_is_turn_boundary_context_block(c) for c in ctx_list):
                can_merge_user = False
            clean_u_s = clean_u.strip()
            if (
                not clean_u
                or msg_idx in mid_turn_user_indices
                or _dsh_is_job_notice_text(clean_u_s)
            ):
                continue
            clean_u = _dsh_strip_job_notice_prefix(clean_u)
            if not clean_u:
                continue
            is_comp, comp_blk, sum_inner, trailing_u = _dsh_parse_compaction_user_text(
                clean_u
            )
            if is_comp:
                if trailing_u:
                    clean_trailing, _ = _dsh_split_user_text_and_context(trailing_u)
                    if _dsh_is_job_notice_text(clean_trailing):
                        clean_trailing = ""
                    else:
                        clean_trailing = _dsh_strip_job_notice_prefix(clean_trailing)
                    combined_u = (
                        f"{comp_blk}\n\n{clean_trailing}"
                        if clean_trailing
                        else comp_blk
                    )
                    if _would_exceed_on_user(combined_u):
                        return msg_idx
                    _append_user_turn(combined_u)
                    pending_compaction_block = ""
                    pending_compaction_summary = ""
                else:
                    pending_compaction_block = comp_blk
                    pending_compaction_summary = sum_inner
                continue
            eff_u = (
                f"{pending_compaction_block}\n\n{clean_u}"
                if pending_compaction_block
                else clean_u
            )
            if _would_exceed_on_user(eff_u):
                return msg_idx
            _append_user_turn(eff_u)
            pending_compaction_block = ""
            pending_compaction_summary = ""
        elif role == "assistant":
            clean_a = _m_ve_gemini_common_models._robin_strip_action_card_markers(
                raw_txt
            )[0].strip()
            if pending_compaction_summary and _dsh_is_compaction_duplicate_assistant(
                clean_a, pending_compaction_summary
            ):
                pending_compaction_summary = ""
                continue
            if pending_compaction_block:
                if _would_exceed_on_user(pending_compaction_block):
                    return msg_idx
                _append_user_turn(pending_compaction_block)
                pending_compaction_block = ""
                pending_compaction_summary = ""
            if len(clean_turns) >= synced_turn_count:
                return msg_idx
            can_merge_user = False
            clean_turns.append(("assistant", clean_a))
    return default_end_idx


def _robin_estimate_session_usage(
    messages: Sequence[Any],
    prompt_context: str,
    query_text: str,
    *,
    has_remote_parent: bool,
    is_tool_continuation: bool,
    conv_base_msg_idx: int = 0,
    synced_turn_count: int = 0,
    base_context_tokens: int = 0,
    tools: Sequence[Any] | None = None,
    mid_turn_compacted: bool = False,
) -> tuple[int, int]:
    """Estimate `(prompt_tokens, cached_tokens)` for the active remote Gemini conversation.

    1. When a brand-new conversation (`not has_remote_parent`) is opened after a fork, account switch,
       or compaction at `conv_base_msg_idx > 0`, raw `role == "tool"` outputs and intermediate
       `tool_calls` before `conv_base_msg_idx` were not sent to the new conversation and are excluded.
    2. When an existing conversation (`has_remote_parent == True`) is continued—including after switching
       back to an account that has an older session and bridging the missing turns in `query_text`—the
       account's old session context (`base_context_tokens` or reconstructed `messages[:synced_end_idx]`)
       is preserved in full, the bridged intermediate turns are counted via `query_text` (excluding the
       other account's intermediate tool outputs), and the current turn's active tool steps are added.
    """
    msg_list = list(messages)
    last_comp_idx = -1
    for idx, m_item in enumerate(msg_list):
        if isinstance(m_item, dict) and str(m_item.get("role") or "") == "user":
            u_txt = _dsh_extract_message_plain_text(m_item)
            is_comp, _, _, _ = _dsh_parse_compaction_user_text(u_txt)
            if is_comp:
                last_comp_idx = idx
    if last_comp_idx > 0:
        msg_list = msg_list[last_comp_idx:]
        conv_base_msg_idx = max(0, int(conv_base_msg_idx or 0) - last_comp_idx)

    tools_tokens = 0
    if isinstance(tools, Sequence) and tools:
        try:
            tools_tokens = (
                len(json.dumps(list(tools), ensure_ascii=False)) + 3
            ) // 4 + 4
        except Exception:
            tools_tokens = 0
    prompt_ctx_tokens = (
        _robin_estimate_tokens(prompt_context) if prompt_context.strip() else 0
    )
    sys_and_tools_tokens = prompt_ctx_tokens + tools_tokens

    tc_id_to_name: dict[str, str] = {}
    for m_scan in msg_list:
        if isinstance(m_scan, dict) and str(m_scan.get("role") or "") == "assistant":
            for tc in m_scan.get("tool_calls") or []:
                if isinstance(tc, dict):
                    tc_id = str(tc.get("id") or "").strip()
                    fn = tc.get("function") or {}
                    if isinstance(fn, dict):
                        fn_name = str(fn.get("name") or "")
                        if tc_id and fn_name:
                            tc_id_to_name[tc_id] = fn_name

    def _estimate_slice_history_tokens(
        slice_msgs: Sequence[Any],
        slice_base_idx: int,
        *,
        fallback_query_text: str = "",
    ) -> int:
        s_list = list(slice_msgs)
        b_idx = max(0, min(int(slice_base_idx or 0), len(s_list)))
        pre_parts: list[str] = []
        if b_idx > 0:
            pre_turns, _ = _robin_partition_dsh_messages(s_list[:b_idx])
            for r, t in pre_turns:
                if t.strip():
                    label = "User" if r == "user" else "Assistant"
                    pre_parts.append(f"{label}: {t}")
        active_slice = s_list[b_idx:]
        active_turns, _ = _robin_partition_dsh_messages(active_slice)
        active_parts: list[str] = [t for _, t in active_turns if t.strip()]
        tool_tok_sum = 0
        for m_item in active_slice:
            if not isinstance(m_item, dict):
                continue
            r = str(m_item.get("role") or "")
            if r == "assistant":
                r_txt = str(m_item.get("reasoning_content") or "").strip()
                if r_txt:
                    active_parts.append(r_txt)
                for tc in m_item.get("tool_calls") or []:
                    if isinstance(tc, dict):
                        fn = tc.get("function") or {}
                        if isinstance(fn, dict):
                            fn_name = str(fn.get("name") or "")
                            fn_args = str(fn.get("arguments") or "")
                            if fn_name or fn_args:
                                active_parts.append(f"{fn_name}({fn_args})")
            elif r == "tool":
                tc_id = str(
                    m_item.get("tool_call_id") or m_item.get("id") or ""
                ).strip()
                t_name = str(m_item.get("name") or tc_id_to_name.get(tc_id, "") or "")
                t_out = _m_ve_gemini_common_models._dsh_stringify_tool_output(
                    m_item.get("content")
                )
                if t_out:
                    tool_tok_sum += _robin_estimate_ert_tool_output_tokens(
                        t_out, t_name, tool_call_id=tc_id
                    )
        if (
            not pre_parts
            and not active_parts
            and tool_tok_sum == 0
            and fallback_query_text
        ):
            active_parts.append(fallback_query_text)
        joined_txt = "\n".join(p for p in (*pre_parts, *active_parts) if p)
        txt_tok = _robin_estimate_tokens(joined_txt) if joined_txt.strip() else 0
        return txt_tok + tool_tok_sum

    base_idx = max(0, min(int(conv_base_msg_idx or 0), len(msg_list)))
    compacted_surface = bool(last_comp_idx >= 0 or mid_turn_compacted)
    if not has_remote_parent or compacted_surface:
        eff_slice_base_idx = 0 if compacted_surface else base_idx
        eff_fallback_q = "" if compacted_surface else query_text
        hist_tokens = _estimate_slice_history_tokens(
            msg_list, eff_slice_base_idx, fallback_query_text=eff_fallback_q
        )
        prompt_tokens = max(1, sys_and_tools_tokens + hist_tokens)
        if not is_tool_continuation:
            return prompt_tokens, 0
    else:
        trailing_idx = _robin_trailing_user_start_index(msg_list)
        eff_synced_cnt = int(synced_turn_count or 0)
        if eff_synced_cnt <= 0 and query_text.startswith("User: "):
            bridged_pairs = query_text.count("\n\nAssistant: ")
            if bridged_pairs > 0:
                _, prior_turns_inf, _ = _robin_extract_turn_anchors(msg_list)
                eff_synced_cnt = max(0, len(prior_turns_inf) - bridged_pairs * 2)
        synced_end_idx = _robin_synced_turns_end_msg_index(
            msg_list, eff_synced_cnt, default_end_idx=trailing_idx
        )
        orig_base_idx = base_idx if 0 <= base_idx < synced_end_idx else 0
        reconstructed_old_hist = (
            _estimate_slice_history_tokens(
                msg_list[:synced_end_idx], orig_base_idx, fallback_query_text=""
            )
            if synced_end_idx > 0
            else 0
        )
        old_history_tokens = (
            int(base_context_tokens)
            if int(base_context_tokens or 0) > 0
            else reconstructed_old_hist
        )
        if query_text.strip():
            turn_query_tokens = _robin_estimate_tokens(query_text)
        else:
            bridged_and_cur, _ = _robin_partition_dsh_messages(
                msg_list[synced_end_idx:]
            )
            joined_q = "\n\n".join(t for _, t in bridged_and_cur if t.strip())
            turn_query_tokens = (
                _robin_estimate_tokens(joined_q) if joined_q.strip() else 0
            )
        step_asst_parts: list[str] = []
        step_tool_tokens = 0
        for m_item in msg_list[trailing_idx:]:
            if not isinstance(m_item, dict):
                continue
            r = str(m_item.get("role") or "")
            if r == "assistant":
                if _dsh_is_ve_fork_assistant_msg(m_item):
                    continue
                r_txt = str(m_item.get("reasoning_content") or "").strip()
                if r_txt:
                    step_asst_parts.append(r_txt)
                a_txt = _m_ve_gemini_common_models._robin_strip_action_card_markers(
                    _dsh_extract_message_plain_text(m_item)
                )[0].strip()
                if a_txt:
                    step_asst_parts.append(a_txt)
                for tc in m_item.get("tool_calls") or []:
                    if isinstance(tc, dict):
                        fn = tc.get("function") or {}
                        if isinstance(fn, dict):
                            fn_name = str(fn.get("name") or "")
                            fn_args = str(fn.get("arguments") or "")
                            if fn_name or fn_args:
                                step_asst_parts.append(f"{fn_name}({fn_args})")
            elif r == "tool":
                if _dsh_extract_ve_fork_choice_from_tool_msg(m_item)[0]:
                    continue
                tc_id = str(
                    m_item.get("tool_call_id") or m_item.get("id") or ""
                ).strip()
                t_name = str(m_item.get("name") or tc_id_to_name.get(tc_id, "") or "")
                t_out = _m_ve_gemini_common_models._dsh_stringify_tool_output(
                    m_item.get("content")
                )
                if t_out:
                    step_tool_tokens += _robin_estimate_ert_tool_output_tokens(
                        t_out, t_name, tool_call_id=tc_id
                    )
        step_asst_joined = "\n".join(p for p in step_asst_parts if p)
        step_asst_tokens = (
            _robin_estimate_tokens(step_asst_joined) if step_asst_joined.strip() else 0
        )
        current_turn_step_tokens = step_asst_tokens + step_tool_tokens
        prompt_tokens = max(
            1,
            sys_and_tools_tokens
            + old_history_tokens
            + turn_query_tokens
            + current_turn_step_tokens,
        )

    if is_tool_continuation:
        delta_tokens = 0
        for rev_m in reversed(msg_list):
            if not isinstance(rev_m, dict):
                continue
            r = str(rev_m.get("role") or "")
            if r == "tool":
                tc_id = str(rev_m.get("tool_call_id") or rev_m.get("id") or "").strip()
                t_name = str(rev_m.get("name") or tc_id_to_name.get(tc_id, "") or "")
                t_out = _m_ve_gemini_common_models._dsh_stringify_tool_output(
                    rev_m.get("content")
                )
                if t_out:
                    delta_tokens += _robin_estimate_ert_tool_output_tokens(
                        t_out, t_name, tool_call_id=tc_id
                    )
            elif r == "user":
                u_clean, _ = _dsh_split_user_text_and_context(
                    _dsh_extract_message_plain_text(rev_m)
                )
                if u_clean:
                    delta_tokens += _robin_estimate_tokens(u_clean)
            elif r == "assistant":
                if _dsh_is_ve_fork_assistant_msg(rev_m) or _dsh_is_empty_assistant_stub(
                    rev_m
                ):
                    continue
                break
        uncached_delta = max(1, delta_tokens)
    else:
        uncached_delta = max(1, _robin_estimate_tokens(query_text))

    cached_tokens = max(0, prompt_tokens - uncached_delta)
    return prompt_tokens, cached_tokens


def _robin_flatten_messages_to_query(
    messages: Sequence[Any],
    *,
    start_index: int = 0,
    tools: Sequence[Any] | None = None,
) -> str:
    """Return aligned user query text without injecting system prompts or text tool instructions."""
    _ = tools
    sliced = list(messages[start_index:]) if start_index > 0 else list(messages)
    return _robin_extract_aligned_user_query(
        sliced, has_remote_parent=(start_index > 0)
    )


def _robin_strip_resolvable_dsh_file_handles(text: str) -> str:
    """Strip DSH `[File "..." (... bytes, sha256:...): ...]` and `Image "..." (sha256:...); ... before editing.` handles whose attachment is sent natively via `UserQuery.f3`."""
    if not text or ("[File " not in text and 'Image "' not in text):
        return text

    def _replace_file(match: re.Match[str]) -> str:
        saved_path_str = (match.group(4) or "").strip()
        if not saved_path_str:
            return match.group(0)
        try:
            p = Path(saved_path_str)
            if p.is_file():
                size = p.stat().st_size
                if 0 < size <= _m_ve_gemini_common_models.GEMINI_ROBIN_UPLOAD_MAX_BYTES:
                    return ""
        except OSError:
            pass
        return match.group(0)

    cleaned = _m_ve_gemini_common_models._DSH_FILE_HANDLE_RE.sub(_replace_file, text)
    cleaned = _DSH_IMAGE_HANDLE_INLINE_RE.sub("", cleaned)
    cleaned = re.sub(r"\n{3,}", "\n\n", cleaned).strip()
    return cleaned


def _robin_extract_message_attachments(
    msg: Any,
) -> list[_m_ve_gemini_common_models._RobinAttachmentSpec]:
    """Extract file/media attachments from one `role == "user"` message (including DSH `[File ...]`, `Image "..."` handles, and OpenAI multimodal blocks)."""
    if (
        not isinstance(msg, dict)
        or str(msg.get("role") or "").strip().lower() != "user"
    ):
        return []
    out: list[_m_ve_gemini_common_models._RobinAttachmentSpec] = []
    seen_keys: set[tuple[str, str]] = set()
    seen_sha256: set[str] = set()
    pending_img_handles: list[tuple[str, str, str]] = []

    def _add_spec(spec: _m_ve_gemini_common_models._RobinAttachmentSpec) -> None:
        resolved_type = int(
            spec.file_type
            or _m_ve_gemini_common_protobuf._robin_infer_attachment_file_type(
                spec.mime_type, spec.file_name
            )
        )
        if resolved_type != spec.file_type:
            spec = replace(spec, file_type=resolved_type)
        dedup_key = (spec.sha256 or spec.blob_id, spec.file_name)
        if (spec.raw_bytes or spec.blob_id) and dedup_key not in seen_keys:
            if spec.sha256 and spec.sha256 in seen_sha256:
                return
            seen_keys.add(dedup_key)
            if spec.sha256:
                seen_sha256.add(spec.sha256)
            out.append(spec)

    def _scan_dsh_handles_in_text(raw_t: str) -> None:
        if not raw_t or ("[File " not in raw_t and 'Image "' not in raw_t):
            return
        clean_t, _ = _dsh_split_user_text_and_context(raw_t)
        target_t = clean_t or raw_t
        for m_img in _DSH_IMAGE_HANDLE_INLINE_RE.finditer(target_t):
            img_name = (m_img.group(1) or "").strip()
            img_sha = (m_img.group(2) or "").strip().lower()
            img_path = (m_img.group(3) or "").strip()
            pending_img_handles.append((img_name, img_sha, img_path))
        for m in _m_ve_gemini_common_models._DSH_FILE_HANDLE_RE.finditer(target_t):
            file_name = (m.group(1) or "").strip()
            saved_path_str = (m.group(4) or "").strip()
            if not saved_path_str:
                continue
            try:
                p = Path(saved_path_str)
                if not p.is_file():
                    continue
                size = p.stat().st_size
                if (
                    size <= 0
                    or size > _m_ve_gemini_common_models.GEMINI_ROBIN_UPLOAD_MAX_BYTES
                ):
                    continue
                raw_bytes = p.read_bytes()
            except OSError:
                continue
            resolved_name = file_name or p.name or "attachment.pdf"
            mime = _m_ve_gemini_common_models._gemini_guess_file_mime(
                resolved_name or saved_path_str, "application/pdf"
            )
            digest = hashlib.sha256(raw_bytes).hexdigest()
            _add_spec(
                _m_ve_gemini_common_models._RobinAttachmentSpec(
                    file_name=resolved_name,
                    mime_type=mime,
                    raw_bytes=raw_bytes,
                    sha256=digest,
                    file_type=_m_ve_gemini_common_protobuf._robin_infer_attachment_file_type(
                        mime, resolved_name
                    ),
                )
            )

    def _flush_unconsumed_img_handles() -> None:
        for img_name, _img_sha, img_path in pending_img_handles:
            if not img_path:
                continue
            try:
                p = Path(img_path)
                if not p.is_file():
                    continue
                size = p.stat().st_size
                if (
                    size <= 0
                    or size > _m_ve_gemini_common_models.GEMINI_ROBIN_UPLOAD_MAX_BYTES
                ):
                    continue
                raw_bytes = p.read_bytes()
            except OSError:
                continue
            digest = hashlib.sha256(raw_bytes).hexdigest()
            if digest in seen_sha256:
                continue
            resolved_name = img_name or p.name or "image.webp"
            mime = _m_ve_gemini_common_models._gemini_guess_file_mime(
                resolved_name, "image/webp"
            )
            if raw_bytes[:4] == b"RIFF" and raw_bytes[8:12] == b"WEBP":
                mime = "image/webp"
            elif raw_bytes.startswith(b"\x89PNG\r\n\x1a\n"):
                mime = "image/png"
            elif raw_bytes.startswith(b"\xff\xd8\xff"):
                mime = "image/jpeg"
            elif raw_bytes.startswith((b"GIF87a", b"GIF89a")):
                mime = "image/gif"
            _add_spec(
                _m_ve_gemini_common_models._RobinAttachmentSpec(
                    file_name=resolved_name,
                    mime_type=mime,
                    raw_bytes=raw_bytes,
                    sha256=digest,
                    file_type=1,
                )
            )
        pending_img_handles.clear()

    def _consume_matching_img_handle_name(digest: str) -> str:
        for idx_h, (h_name, h_sha, _h_path) in enumerate(pending_img_handles):
            if h_sha and digest and h_sha == digest.lower():
                pending_img_handles.pop(idx_h)
                return h_name
        if pending_img_handles:
            h_name, _, _ = pending_img_handles.pop(0)
            return h_name
        return ""

    content = msg.get("content")
    if isinstance(content, str):
        _scan_dsh_handles_in_text(content)
        _flush_unconsumed_img_handles()
        return out
    if not isinstance(content, list):
        return out

    # Pre-scan all text blocks so `Image "<name>" (sha256:...)` handles can supply original filenames regardless of block ordering.
    for block in content:
        if isinstance(block, str):
            _scan_dsh_handles_in_text(block)
        elif isinstance(block, dict):
            btype_pre = str(block.get("type") or "text").strip().lower()
            if btype_pre in ("text", "input_text"):
                txt_pre = str(block.get("text") or block.get("content") or "")
                _scan_dsh_handles_in_text(txt_pre)

    for block in content:
        if not isinstance(block, dict):
            continue
        btype = str(block.get("type") or "text").strip().lower()
        if btype in ("text", "input_text"):
            continue
        elif btype in ("image_url", "input_image"):
            img_val = block.get("image_url")
            url_str = (
                str(img_val.get("url") or "").strip()
                if isinstance(img_val, dict)
                else str(img_val or block.get("url") or "").strip()
            )
            parsed = _m_ve_gemini_common_models._gemini_parse_data_uri(url_str)
            if parsed is not None:
                mime, b64 = parsed
                try:
                    raw_bytes = base64.b64decode(b64)
                except Exception:
                    raw_bytes = b""
                if (
                    0
                    < len(raw_bytes)
                    <= _m_ve_gemini_common_models.GEMINI_ROBIN_UPLOAD_MAX_BYTES
                ):
                    digest = hashlib.sha256(raw_bytes).hexdigest()
                    handle_fname = _consume_matching_img_handle_name(digest)
                    ext = ".png"
                    if "jpeg" in mime or "jpg" in mime:
                        ext = ".jpg"
                    elif "webp" in mime:
                        ext = ".webp"
                    elif "gif" in mime:
                        ext = ".gif"
                    fname = str(
                        block.get("filename")
                        or block.get("name")
                        or (
                            img_val.get("filename") if isinstance(img_val, dict) else ""
                        )
                        or handle_fname
                        or f"image{ext}"
                    ).strip()
                    _add_spec(
                        _m_ve_gemini_common_models._RobinAttachmentSpec(
                            file_name=fname,
                            mime_type=mime,
                            raw_bytes=raw_bytes,
                            sha256=digest,
                            file_type=1,
                        )
                    )
            elif url_str.startswith(("file://", "/")):
                local_path_str = (
                    urllib.parse.unquote(urllib.parse.urlsplit(url_str).path)
                    if url_str.startswith("file://")
                    else url_str
                )
                try:
                    p = Path(local_path_str)
                    if (
                        p.is_file()
                        and 0
                        < p.stat().st_size
                        <= _m_ve_gemini_common_models.GEMINI_ROBIN_UPLOAD_MAX_BYTES
                    ):
                        raw_bytes = p.read_bytes()
                        digest = hashlib.sha256(raw_bytes).hexdigest()
                        handle_fname = _consume_matching_img_handle_name(digest)
                        resolved_name = handle_fname or p.name
                        mime = _m_ve_gemini_common_models._gemini_guess_file_mime(
                            resolved_name, "image/png"
                        )
                        _add_spec(
                            _m_ve_gemini_common_models._RobinAttachmentSpec(
                                file_name=resolved_name,
                                mime_type=mime,
                                raw_bytes=raw_bytes,
                                sha256=digest,
                                file_type=1,
                            )
                        )
                except OSError:
                    pass
        elif btype == "input_audio":
            aud = block.get("input_audio")
            if isinstance(aud, dict):
                b64 = re.sub(r"\s+", "", str(aud.get("data") or ""))
                fmt = str(aud.get("format") or "wav").strip().lower()
                mime = "audio/mpeg" if fmt == "mp3" else f"audio/{fmt}"
                try:
                    raw_bytes = base64.b64decode(b64) if b64 else b""
                except Exception:
                    raw_bytes = b""
                if (
                    0
                    < len(raw_bytes)
                    <= _m_ve_gemini_common_models.GEMINI_ROBIN_UPLOAD_MAX_BYTES
                ):
                    fname = str(
                        aud.get("filename") or block.get("filename") or f"audio.{fmt}"
                    ).strip()
                    _add_spec(
                        _m_ve_gemini_common_models._RobinAttachmentSpec(
                            file_name=fname,
                            mime_type=mime,
                            raw_bytes=raw_bytes,
                            sha256=hashlib.sha256(raw_bytes).hexdigest(),
                            file_type=4,
                        )
                    )
        elif btype in ("file", "input_file"):
            raw_file = block.get("file")
            fobj: dict[str, Any] = raw_file if isinstance(raw_file, dict) else block
            fname = str(
                fobj.get("filename")
                or fobj.get("file_name")
                or fobj.get("name")
                or block.get("filename")
                or ""
            ).strip()
            blob_id = str(fobj.get("blob_id") or "").strip()
            cache_key = str(fobj.get("cache_key") or "").strip()
            fdata = str(fobj.get("file_data") or fobj.get("data") or "").strip()
            fpath = str(fobj.get("file_path") or fobj.get("path") or "").strip()
            if blob_id:
                mime = str(
                    fobj.get("mime_type")
                    or _m_ve_gemini_common_models._gemini_guess_file_mime(
                        fname, "application/pdf"
                    )
                ).strip()
                resolved_name = fname or "attachment.pdf"
                _add_spec(
                    _m_ve_gemini_common_models._RobinAttachmentSpec(
                        file_name=resolved_name,
                        mime_type=mime,
                        blob_id=blob_id,
                        cache_key=cache_key,
                        file_type=int(
                            fobj.get("file_type")
                            or _m_ve_gemini_common_protobuf._robin_infer_attachment_file_type(
                                mime, resolved_name
                            )
                        ),
                    )
                )
            elif fdata:
                parsed = _m_ve_gemini_common_models._gemini_parse_data_uri(fdata)
                if parsed is not None:
                    mime, b64 = parsed
                else:
                    mime = str(
                        fobj.get("mime_type")
                        or _m_ve_gemini_common_models._gemini_guess_file_mime(
                            fname, "application/pdf"
                        )
                    ).strip()
                    b64 = re.sub(r"\s+", "", fdata)
                try:
                    raw_bytes = base64.b64decode(b64) if b64 else b""
                except Exception:
                    raw_bytes = b""
                if (
                    0
                    < len(raw_bytes)
                    <= _m_ve_gemini_common_models.GEMINI_ROBIN_UPLOAD_MAX_BYTES
                ):
                    resolved_name = fname or (
                        "attachment.pdf" if mime == "application/pdf" else "attachment"
                    )
                    _add_spec(
                        _m_ve_gemini_common_models._RobinAttachmentSpec(
                            file_name=resolved_name,
                            mime_type=mime,
                            raw_bytes=raw_bytes,
                            sha256=hashlib.sha256(raw_bytes).hexdigest(),
                            file_type=int(
                                fobj.get("file_type")
                                or _m_ve_gemini_common_protobuf._robin_infer_attachment_file_type(
                                    mime, resolved_name
                                )
                            ),
                        )
                    )
            elif fpath:
                try:
                    p = Path(fpath)
                    if (
                        p.is_file()
                        and 0
                        < p.stat().st_size
                        <= _m_ve_gemini_common_models.GEMINI_ROBIN_UPLOAD_MAX_BYTES
                    ):
                        raw_bytes = p.read_bytes()
                        resolved_name = fname or p.name or "attachment.pdf"
                        mime = str(
                            fobj.get("mime_type")
                            or _m_ve_gemini_common_models._gemini_guess_file_mime(
                                resolved_name or fpath, "application/pdf"
                            )
                        ).strip()
                        _add_spec(
                            _m_ve_gemini_common_models._RobinAttachmentSpec(
                                file_name=resolved_name,
                                mime_type=mime,
                                raw_bytes=raw_bytes,
                                sha256=hashlib.sha256(raw_bytes).hexdigest(),
                                file_type=int(
                                    fobj.get("file_type")
                                    or _m_ve_gemini_common_protobuf._robin_infer_attachment_file_type(
                                        mime, resolved_name
                                    )
                                ),
                            )
                        )
                except OSError:
                    pass
    _flush_unconsumed_img_handles()
    return out


def _robin_extract_turn_attachments(
    messages: Sequence[Any],
    *,
    has_remote_parent: bool,
    trailing_user_start_idx: int = 0,
    conv_base_msg_idx: int = 0,
) -> list[_m_ve_gemini_common_models._RobinAttachmentSpec]:
    """Extract deduplicated `_RobinAttachmentSpec` items for the active Robin turn."""
    msg_list = list(messages or [])
    if not msg_list:
        return []
    mid_turn_indices = _robin_identify_mid_turn_user_indices(msg_list)
    last_non_user_idx = -1
    has_trailing_human_user = False
    for idx in range(len(msg_list) - 1, -1, -1):
        m = msg_list[idx]
        if not isinstance(m, dict):
            continue
        r = str(m.get("role") or "").strip().lower()
        if r in ("system", "developer"):
            continue
        if r == "tool" and _dsh_extract_ve_fork_choice_from_tool_msg(m)[0]:
            continue
        if r == "assistant" and (
            _dsh_is_ve_fork_assistant_msg(m) or _dsh_is_empty_assistant_stub(m)
        ):
            continue
        if r in ("assistant", "tool", "function"):
            last_non_user_idx = idx
            break
        if r == "user":
            if idx in mid_turn_indices:
                continue
            raw_u = _dsh_extract_message_plain_text(m)
            clean_u, _ = _dsh_split_user_text_and_context(raw_u)
            if (
                clean_u.strip() and not _dsh_is_job_notice_text(clean_u)
            ) or _m_ve_gemini_common_models._dsh_user_msg_has_media_blocks(m):
                has_trailing_human_user = True
    if last_non_user_idx >= 0 and not has_trailing_human_user:
        return []
    if has_remote_parent:
        start_idx = max(
            last_non_user_idx + 1,
            min(int(trailing_user_start_idx or 0), len(msg_list)),
        )
    else:
        start_idx = max(0, min(int(conv_base_msg_idx or 0), len(msg_list)))

    out: list[_m_ve_gemini_common_models._RobinAttachmentSpec] = []
    seen_keys: set[tuple[str, str]] = set()
    for idx in range(start_idx, len(msg_list)):
        if idx in mid_turn_indices:
            continue
        msg = msg_list[idx]
        if (
            not isinstance(msg, dict)
            or str(msg.get("role") or "").strip().lower() != "user"
        ):
            continue
        for spec in _robin_extract_message_attachments(msg):
            dedup_key = (spec.sha256 or spec.blob_id, spec.file_name)
            if dedup_key not in seen_keys:
                seen_keys.add(dedup_key)
                out.append(spec)
    return out


def _gemini_derive_session_id(
    body: dict[str, Any], messages: Sequence[Any]
) -> tuple[str, int]:

    client_sid, _ = _gemini_derive_session_identity(body, messages)
    return client_sid, len(messages)


def _robin_record_tool_hop_user_count(hop_key: str, count: int) -> None:
    """Record the mid-turn `user` message count for `hop_key` in a Robin session."""
    if not hop_key:
        return
    max_entries = _GeminiDshStore._TOOL_HOP_USER_COUNTS_MAX_ENTRIES
    with _GeminiDshStore._TOOL_HOP_RAM_LOCK:
        _ROBIN_TOOL_HOP_USER_COUNTS[hop_key] = count
        try:
            _ROBIN_TOOL_HOP_USER_COUNTS.move_to_end(hop_key)
        except KeyError:
            pass
        while len(_ROBIN_TOOL_HOP_USER_COUNTS) > max_entries:
            try:
                _ROBIN_TOOL_HOP_USER_COUNTS.popitem(last=False)
            except KeyError:
                break
    try:
        get_dsh_store().upsert_tool_hop_user_count(hop_key, count)
    except Exception:
        pass


def _robin_get_tool_hop_user_count(hop_key: str) -> int | None:
    """Look up a previously recorded mid-turn `user` message count for `hop_key` in a Robin session."""
    if not hop_key:
        return None
    with _GeminiDshStore._TOOL_HOP_RAM_LOCK:
        cached = _ROBIN_TOOL_HOP_USER_COUNTS.get(hop_key)
        if cached is not None:
            try:
                _ROBIN_TOOL_HOP_USER_COUNTS.move_to_end(hop_key)
            except KeyError:
                pass
            return cached
    try:
        persisted = get_dsh_store().get_tool_hop_user_count(hop_key)
    except Exception:
        persisted = None
    if persisted is not None:
        max_entries = _GeminiDshStore._TOOL_HOP_USER_COUNTS_MAX_ENTRIES
        with _GeminiDshStore._TOOL_HOP_RAM_LOCK:
            if hop_key in _ROBIN_TOOL_HOP_USER_COUNTS:
                fresher = _ROBIN_TOOL_HOP_USER_COUNTS[hop_key]
                try:
                    _ROBIN_TOOL_HOP_USER_COUNTS.move_to_end(hop_key)
                except KeyError:
                    pass
                return fresher
            _ROBIN_TOOL_HOP_USER_COUNTS[hop_key] = persisted
            try:
                _ROBIN_TOOL_HOP_USER_COUNTS.move_to_end(hop_key)
            except KeyError:
                pass
            while len(_ROBIN_TOOL_HOP_USER_COUNTS) > max_entries:
                try:
                    _ROBIN_TOOL_HOP_USER_COUNTS.popitem(last=False)
                except KeyError:
                    break
    return persisted


def _ais_record_tool_hop_user_count(
    hop_key: str,
    count: int,
    sess_state: AisToolHopSessionProtocol | None = None,
) -> None:
    """Record the mid-turn `user` message count for `hop_key` in an AI Studio session."""
    if not hop_key:
        return
    if sess_state is not None:
        sess_state.tool_hop_user_counts[hop_key] = count
    max_entries = _GeminiDshStore._TOOL_HOP_USER_COUNTS_MAX_ENTRIES
    with _GeminiDshStore._TOOL_HOP_RAM_LOCK:
        _AIS_TOOL_HOP_USER_COUNTS[hop_key] = count
        try:
            _AIS_TOOL_HOP_USER_COUNTS.move_to_end(hop_key)
        except KeyError:
            pass
        while len(_AIS_TOOL_HOP_USER_COUNTS) > max_entries:
            try:
                _AIS_TOOL_HOP_USER_COUNTS.popitem(last=False)
            except KeyError:
                break


def _ais_get_tool_hop_user_count(
    hop_key: str,
    sess_state: AisToolHopSessionProtocol | None = None,
) -> int | None:
    """Look up a previously recorded mid-turn `user` message count for `hop_key` in an AI Studio session."""
    if not hop_key:
        return None
    if sess_state is not None and hop_key in sess_state.tool_hop_user_counts:
        return sess_state.tool_hop_user_counts[hop_key]
    with _GeminiDshStore._TOOL_HOP_RAM_LOCK:
        cached = _AIS_TOOL_HOP_USER_COUNTS.get(hop_key)
        if cached is not None:
            try:
                _AIS_TOOL_HOP_USER_COUNTS.move_to_end(hop_key)
            except KeyError:
                pass
        return cached


def _robin_tool_hop_has_live_run(
    messages: Sequence[Any],
    assistant_msg: dict[str, Any],
) -> bool:
    """Return False when `assistant_msg` belongs to a Robin session whose tool hop is no longer active."""
    _ = messages
    tc_ids = {
        str(tc.get("id") or "").strip()
        for tc in (assistant_msg.get("tool_calls") or [])
        if isinstance(tc, dict) and str(tc.get("id") or "").strip()
    }
    if not tc_ids:
        return True
    finished_parked_run_ids: set[str] = set()

    _parked_fn = get_port_hook("robin_parked_streams_snapshot")
    for parked in _parked_fn() if _parked_fn is not None else []:
        has_live_relay_pending = bool(
            parked.decoder._relay_pending_tool_calls()
            and not getattr(parked.decoder, "is_completed", False)
            and not getattr(parked, "resume_turn_already_finished", False)
            and parked.run.execution_state != "TERMINAL"
        )
        if not has_live_relay_pending and (
            parked.run.execution_state == "TERMINAL"
            or getattr(parked.decoder, "ert_session_complete", False)
            or getattr(parked.decoder, "is_completed", False)
            or getattr(parked, "resume_turn_already_finished", False)
            or parked.run.ert_transport_state == "ENDED"
        ):
            finished_parked_run_ids.add(parked.run.run_id)
            continue
        p_ids = {
            str(tc.get("id") or "").strip()
            for tc in (
                parked.pending_tool_calls or parked.decoder.pending_tool_calls or []
            )
            if isinstance(tc, dict) and str(tc.get("id") or "").strip()
        }
        if tc_ids & p_ids:
            return True
    for run in list(_m_ve_gemini_common_models._ROBIN_ACTIVE_RUNS.values()):
        if run.run_id in finished_parked_run_ids or run.execution_state == "TERMINAL":
            continue
        ledger = getattr(run, "tool_ledger", None)
        by_pub = getattr(ledger, "by_public_id", None) if ledger is not None else None
        if not isinstance(by_pub, dict):
            continue
        has_live_relay_in_run = any(
            getattr(inv_obj, "source", "") == "relay"
            and getattr(inv_obj, "status", "") not in ("REPORTED", "CANCELLED")
            for inv_obj in by_pub.values()
        )
        if run.ert_transport_state == "ENDED" and not has_live_relay_in_run:
            continue
        common = tc_ids & set(by_pub.keys())
        if not common:
            continue
        if any(
            getattr(by_pub.get(cid), "status", "") not in ("REPORTED", "CANCELLED")
            for cid in common
        ):
            return True
    return False


def _dsh_scan_tool_hop_mid_turn_indices(
    msg_list: list[Any],
    idx: int,
    next_a_idx: int,
) -> tuple[list[int], list[int], list[int], set[int]]:
    """Scan `msg_list[idx+1:next_a_idx]` for `tool` and `user` indices and structural mid-turn candidates."""
    t_indices: list[int] = []
    u_indices: list[int] = []
    mid_turn: set[int] = set()
    for s_idx in range(idx + 1, next_a_idx):
        sm = msg_list[s_idx]
        if not isinstance(sm, dict):
            continue
        s_role = str(sm.get("role") or "").strip().lower()
        if s_role in ("tool", "function"):
            if _dsh_extract_ve_fork_choice_from_tool_msg(sm)[0]:
                continue
            t_indices.append(s_idx)
        elif s_role == "user":
            raw_u = _dsh_extract_message_plain_text(sm)
            clean_u, _ = _dsh_split_user_text_and_context(raw_u)
            if clean_u.strip() or _dsh_user_msg_has_media_blocks(sm):
                u_indices.append(s_idx)

    asst_m = msg_list[idx] if isinstance(msg_list[idx], dict) else {}
    hop_tool_msgs = [
        msg_list[t_i] for t_i in t_indices if isinstance(msg_list[t_i], dict)
    ]
    media_quota_rem = _dsh_count_tool_injected_media_quota(asst_m, hop_tool_msgs)
    last_t_idx = t_indices[-1] if t_indices else -1
    for u_i in u_indices:
        if u_i < last_t_idx:
            um_pre = msg_list[u_i]
            if (
                media_quota_rem > 0
                and isinstance(um_pre, dict)
                and _dsh_is_tool_injected_media_user_msg(um_pre, asst_m)
            ):
                media_quota_rem -= 1
                mid_turn.add(u_i)
            elif isinstance(um_pre, dict) and (
                _dsh_user_msg_has_media_blocks(um_pre)
                or bool(_robin_extract_message_attachments(um_pre))
            ):
                continue
            else:
                mid_turn.add(u_i)

    has_crashed_or_aborted_tool_output = any(
        _dsh_is_crashed_tool_output(
            _m_ve_gemini_common_models._dsh_stringify_tool_output(
                msg_list[t_i].get("content")
            )
        )
        or _dsh_is_aborted_tool_output(
            _m_ve_gemini_common_models._dsh_stringify_tool_output(
                msg_list[t_i].get("content")
            )
        )
        for t_i in t_indices
        if isinstance(msg_list[t_i], dict)
    )
    first_post_tool_turn_boundary_idx: int | None = None
    if last_t_idx >= 0:
        for s_idx in range(last_t_idx + 1, next_a_idx):
            sm = msg_list[s_idx]
            if not isinstance(sm, dict):
                continue
            if str(sm.get("role") or "").strip().lower() != "user":
                continue
            raw_u_s = _dsh_extract_message_plain_text(sm)
            _, u_ctx_s = _dsh_split_user_text_and_context(raw_u_s)
            if any(
                _dsh_is_turn_boundary_context_block(c, allow_turn1_step1=True)
                for c in u_ctx_s
            ):
                first_post_tool_turn_boundary_idx = s_idx
                break

    candidate_u: list[int] = []
    for u_i in u_indices:
        if u_i < last_t_idx:
            continue
        if (
            first_post_tool_turn_boundary_idx is not None
            and u_i >= first_post_tool_turn_boundary_idx
        ):
            break
        um = msg_list[u_i]
        is_injected_media = bool(
            media_quota_rem > 0
            and isinstance(um, dict)
            and _dsh_is_tool_injected_media_user_msg(um, asst_m)
        )
        if is_injected_media:
            media_quota_rem -= 1
        raw_u = _dsh_extract_message_plain_text(um)
        clean_u, u_ctx = _dsh_split_user_text_and_context(raw_u)
        has_new_turn_snapshot = any(
            _dsh_is_turn_boundary_context_block(c, allow_turn1_step1=True)
            for c in u_ctx
        )
        has_file_handle = bool(_DSH_FILE_HANDLE_RE.search(raw_u))
        has_user_attachment = not is_injected_media and (
            has_file_handle
            or _dsh_user_msg_has_media_blocks(um)
            or bool(_robin_extract_message_attachments(um))
        )
        is_comp, _, _, _ = _dsh_parse_compaction_user_text(clean_u)
        is_comp_engine = _dsh_is_compaction_engine_prompt(clean_u)
        if has_new_turn_snapshot or has_user_attachment or is_comp or is_comp_engine:
            break
        clean_u_4639_s = clean_u.strip()
        if (
            has_crashed_or_aborted_tool_output
            and not _dsh_is_job_notice_text(clean_u_4639_s)
            and not is_injected_media
        ):
            break
        candidate_u.append(u_i)
    return t_indices, u_indices, candidate_u, mid_turn


def _dsh_is_tool_injected_media_user_msg(
    user_msg: dict[str, Any], asst_msg: dict[str, Any] | None
) -> bool:
    """Return True when `user_msg` is a synthetic image-carrier message injected after `read_image`/`view_file`/`run_code`/`office_render` rather than a human attachment turn."""
    if not isinstance(user_msg, dict) or not _dsh_user_msg_has_media_blocks(user_msg):
        return False
    if not isinstance(asst_msg, dict):
        return False
    has_img_tool = False
    has_ptc_tool = False
    for tc in asst_msg.get("tool_calls") or []:
        if not isinstance(tc, dict):
            continue
        fn_obj = tc.get("function")
        fn_name = str(
            (fn_obj.get("name") if isinstance(fn_obj, dict) else None)
            or tc.get("name")
            or ""
        )
        raw_args = (
            fn_obj.get("arguments") if isinstance(fn_obj, dict) else tc.get("arguments")
        )
        eff_name = _m_ve_gemini_common_models._dsh_resolve_effective_tool_name(
            fn_name, raw_args
        )
        if "read_image" in eff_name or "view_file" in eff_name:
            has_img_tool = True
        if "run_code" in eff_name or "office_render" in eff_name:
            has_ptc_tool = True
    if not has_img_tool and not has_ptc_tool:
        return False
    raw_u = _dsh_extract_message_plain_text(user_msg)
    u_clean, u_ctx = _dsh_split_user_text_and_context(raw_u)
    u_clean_s = u_clean.strip()
    if u_clean_s:
        if not _DSH_TOOL_INJECTED_IMAGE_CAPTION_RE.match(u_clean_s) and not (
            has_ptc_tool and _DSH_PTC_RENDERED_IMAGE_CAPTION_RE.match(u_clean_s)
        ):
            return False
    if any(_dsh_is_turn_boundary_context_block(c) for c in u_ctx):
        return False
    raw_c = user_msg.get("content")
    if isinstance(raw_c, list):
        for b in raw_c:
            if isinstance(b, dict):
                btype = str(b.get("type") or "").strip().lower()
                if btype in ("file", "input_file", "input_audio"):
                    return False
    return True


def _robin_identify_mid_turn_user_indices(messages: Sequence[Any]) -> set[int]:
    """Identify `role == "user"` message indices inside a Robin `assistant(tool_calls)` tool hop.

    Uses Robin-dedicated state (`_ROBIN_TOOL_HOP_USER_COUNTS` and `_robin_tool_hop_has_live_run`)
    and never reads or writes AI Studio session state.
    """
    msg_list = list(messages or [])
    if not msg_list:
        return set()
    mid_turn: set[int] = set()
    touched_hops: list[tuple[str, int]] = []
    n = len(msg_list)
    idx = 0
    turn_seen_attribution = False

    def _strip_rem_rob(s: str) -> tuple[str, bool]:
        s_s = s.strip()
        cands_r, _ = _dsh_scan_boundary_system_reminder_blocks(s_s)
        if not cands_r:
            return s_s, False
        parts_r: list[str] = []
        cur_r = 0
        for cs_r, ce_r, _ in cands_r:
            parts_r.append(s_s[cur_r:cs_r])
            cur_r = ce_r
        parts_r.append(s_s[cur_r:])
        return "\n\n".join(parts_r).strip(), True

    while idx < n:
        m = msg_list[idx]
        if not isinstance(m, dict):
            idx += 1
            continue
        role = str(m.get("role") or "").strip().lower()
        if (
            role != "assistant"
            or _dsh_is_ve_fork_assistant_msg(m)
            or _dsh_is_empty_assistant_stub(m)
        ):
            if role == "user":
                u_clean_outer, _ = _dsh_split_user_text_and_context(
                    _dsh_extract_message_plain_text(m)
                )
                u_outer_no_rem, _ = _strip_rem_rob(u_clean_outer)
                if (
                    bool(u_outer_no_rem) and not _dsh_is_job_notice_text(u_outer_no_rem)
                ) or _dsh_user_msg_has_media_blocks(m):
                    turn_seen_attribution = False
            idx += 1
            continue
        if _GEMINI_ANY_ATTRIBUTION_BANNER_RE.search(
            str(m.get("reasoning_content") or "")
        ):
            turn_seen_attribution = True
        hop_key = _dsh_assistant_hop_key(m, idx)
        next_a_idx = idx + 1
        while next_a_idx < n:
            nm = msg_list[next_a_idx]
            if (
                isinstance(nm, dict)
                and str(nm.get("role") or "").strip().lower() == "assistant"
                and not _dsh_is_empty_assistant_stub(nm)
            ):
                break
            next_a_idx += 1
        if not hop_key:
            turn_seen_attribution = False
            idx = next_a_idx
            continue

        t_indices, u_indices, candidate_u, hop_mid = (
            _dsh_scan_tool_hop_mid_turn_indices(msg_list, idx, next_a_idx)
        )
        mid_turn.update(hop_mid)
        recorded_cnt = _robin_get_tool_hop_user_count(hop_key)
        if not u_indices:
            if recorded_cnt is not None:
                touched_hops.append((hop_key, recorded_cnt))
            elif next_a_idx == n and bool(t_indices):
                _robin_record_tool_hop_user_count(hop_key, 0)
            idx = next_a_idx
            continue

        hop_tool_msgs = [msg_list[t_i] for t_i in t_indices]
        media_quota = _dsh_count_tool_injected_media_quota(m, hop_tool_msgs)
        if (
            next_a_idx == n
            and bool(t_indices)
            and _robin_tool_hop_has_live_run(msg_list, m)
        ):
            _robin_record_tool_hop_user_count(hop_key, len(candidate_u))
            for u_i in candidate_u:
                mid_turn.add(u_i)
        elif recorded_cnt is not None:
            touched_hops.append((hop_key, recorded_cnt))
            for u_i in candidate_u[:recorded_cnt]:
                mid_turn.add(u_i)
        elif next_a_idx == n:
            if bool(t_indices):
                notice_prefix_cnt = 0
                rem_quota = media_quota
                for u_i in candidate_u:
                    um_c = msg_list[u_i]
                    u_c_clean, _ = _dsh_split_user_text_and_context(
                        _dsh_extract_message_plain_text(um_c)
                    )
                    u_c_clean_s = u_c_clean.strip()
                    u_c_no_rem, has_cands_c = _strip_rem_rob(u_c_clean_s)
                    has_media_c = _dsh_user_msg_has_media_blocks(um_c)
                    if rem_quota > 0 and _dsh_is_tool_injected_media_user_msg(um_c, m):
                        rem_quota -= 1
                        mid_turn.add(u_i)
                        notice_prefix_cnt += 1
                    elif (
                        bool(u_c_no_rem)
                        and _dsh_is_job_notice_text(u_c_no_rem)
                        and not has_media_c
                    ):
                        mid_turn.add(u_i)
                        notice_prefix_cnt += 1
                    elif not u_c_clean_s and not has_media_c:
                        mid_turn.add(u_i)
                        notice_prefix_cnt += 1
                    elif not u_c_no_rem and has_cands_c and not has_media_c:
                        mid_turn.add(u_i)
                        notice_prefix_cnt += 1
                    else:
                        break
                _robin_record_tool_hop_user_count(hop_key, notice_prefix_cnt)
        elif candidate_u and t_indices:
            next_asst = msg_list[next_a_idx]
            next_reasoning = str(next_asst.get("reasoning_content") or "")
            next_plain = _dsh_extract_message_plain_text(next_asst)
            chain_has_sep = _VE_CHAINED_TURN_SEP in next_plain
            if not chain_has_sep:
                for scan_i in range(next_a_idx + 1, n):
                    scan_m = msg_list[scan_i]
                    if not isinstance(scan_m, dict):
                        continue
                    scan_r = str(scan_m.get("role") or "").strip().lower()
                    if scan_r == "user":
                        scan_u_clean, _ = _dsh_split_user_text_and_context(
                            _dsh_extract_message_plain_text(scan_m)
                        )
                        scan_u_no_rem, _ = _strip_rem_rob(scan_u_clean)
                        if (
                            bool(scan_u_no_rem)
                            and not _dsh_is_job_notice_text(scan_u_no_rem)
                        ) or _dsh_user_msg_has_media_blocks(scan_m):
                            break
                    elif scan_r == "assistant":
                        if _VE_CHAINED_TURN_SEP in _dsh_extract_message_plain_text(
                            scan_m
                        ):
                            chain_has_sep = True
                            break
            next_has_attr = bool(
                _GEMINI_ANY_ATTRIBUTION_BANNER_RE.search(next_reasoning)
            )
            next_started_new_turn = bool(
                (turn_seen_attribution and next_has_attr)
                or _dsh_is_ve_fork_assistant_msg(next_asst)
                or chain_has_sep
            )
            last_um = msg_list[candidate_u[-1]]
            last_u_clean, _ = _dsh_split_user_text_and_context(
                _dsh_extract_message_plain_text(last_um)
            )
            last_u_no_rem, last_has_cands = _strip_rem_rob(last_u_clean)
            last_has_media = _dsh_user_msg_has_media_blocks(last_um)
            last_is_notice_or_pure_rem = not last_has_media and (
                (not last_u_no_rem and (not last_u_clean.strip() or last_has_cands))
                or (bool(last_u_no_rem) and _dsh_is_job_notice_text(last_u_no_rem))
            )
            injected_before_last = sum(
                1
                for prev_u_i in candidate_u[:-1]
                if _dsh_is_tool_injected_media_user_msg(msg_list[prev_u_i], m)
            )
            last_is_injected_media = (
                injected_before_last < media_quota
                and _dsh_is_tool_injected_media_user_msg(last_um, m)
            )
            if (
                next_started_new_turn
                and not last_is_injected_media
                and not last_is_notice_or_pure_rem
            ):
                for u_i in candidate_u[:-1]:
                    mid_turn.add(u_i)
                turn_seen_attribution = False
            else:
                for u_i in candidate_u:
                    mid_turn.add(u_i)

        idx = next_a_idx
    if touched_hops:
        try:
            get_dsh_store().touch_tool_hop_user_counts(touched_hops)
        except Exception:
            pass
    return mid_turn


def _ais_identify_mid_turn_user_indices(
    messages: Sequence[Any],
    sess_state: AisToolHopSessionProtocol | None = None,
) -> set[int]:
    """Structurally identify `role == "user"` message indices inside an AI Studio `assistant(tool_calls)` tool hop.

    Uses AI Studio-dedicated state (`tool_hop_user_counts` / `_AIS_TOOL_HOP_USER_COUNTS`)
    and never inspects Robin streams or `_ROBIN_TOOL_HOP_USER_COUNTS`.
    """
    msg_list = list(messages or [])
    if not msg_list:
        return set()
    if sess_state is None:
        _find_ais_fn = get_port_hook("ais_find_existing_session")
        sess_state = _find_ais_fn(msg_list) if _find_ais_fn is not None else None

    mid_turn: set[int] = set()
    n = len(msg_list)
    idx = 0
    turn_seen_attribution = False

    def _strip_rem_ais(s: str) -> tuple[str, bool]:
        s_s = s.strip()
        cands_r, _ = _dsh_scan_boundary_system_reminder_blocks(s_s)
        if not cands_r:
            return s_s, False
        parts_r: list[str] = []
        cur_r = 0
        for cs_r, ce_r, _ in cands_r:
            parts_r.append(s_s[cur_r:cs_r])
            cur_r = ce_r
        parts_r.append(s_s[cur_r:])
        return "\n\n".join(parts_r).strip(), True

    while idx < n:
        m = msg_list[idx]
        if not isinstance(m, dict):
            idx += 1
            continue
        role = str(m.get("role") or "").strip().lower()
        if (
            role != "assistant"
            or _dsh_is_ve_fork_assistant_msg(m)
            or _dsh_is_empty_assistant_stub(m)
        ):
            if role == "user":
                u_clean_outer, _ = _dsh_split_user_text_and_context(
                    _dsh_extract_message_plain_text(m)
                )
                u_outer_no_rem, _ = _strip_rem_ais(u_clean_outer)
                if (
                    bool(u_outer_no_rem) and not _dsh_is_job_notice_text(u_outer_no_rem)
                ) or _dsh_user_msg_has_media_blocks(m):
                    turn_seen_attribution = False
            idx += 1
            continue
        if _GEMINI_ANY_ATTRIBUTION_BANNER_RE.search(
            str(m.get("reasoning_content") or "")
        ):
            turn_seen_attribution = True
        hop_key = _dsh_assistant_hop_key(m, idx)
        next_a_idx = idx + 1
        while next_a_idx < n:
            nm = msg_list[next_a_idx]
            if (
                isinstance(nm, dict)
                and str(nm.get("role") or "").strip().lower() == "assistant"
                and not _dsh_is_empty_assistant_stub(nm)
            ):
                break
            next_a_idx += 1
        if not hop_key:
            turn_seen_attribution = False
            idx = next_a_idx
            continue

        t_indices, u_indices, candidate_u, hop_mid = (
            _dsh_scan_tool_hop_mid_turn_indices(msg_list, idx, next_a_idx)
        )
        mid_turn.update(hop_mid)
        recorded_cnt = _ais_get_tool_hop_user_count(hop_key, sess_state)
        if not u_indices:
            if (
                next_a_idx == n
                and recorded_cnt is None
                and (
                    bool(t_indices)
                    or (
                        sess_state is not None
                        and sess_state.active_pending_hop_key == hop_key
                    )
                )
            ):
                _ais_record_tool_hop_user_count(hop_key, 0, sess_state)
            idx = next_a_idx
            continue

        hop_tool_msgs = [msg_list[t_i] for t_i in t_indices]
        media_quota = _dsh_count_tool_injected_media_quota(m, hop_tool_msgs)
        if recorded_cnt is not None:
            for u_i in candidate_u[:recorded_cnt]:
                mid_turn.add(u_i)
        elif next_a_idx == n:
            if bool(t_indices) or (
                sess_state is not None and sess_state.active_pending_hop_key == hop_key
            ):
                _ais_record_tool_hop_user_count(hop_key, len(candidate_u), sess_state)
                for u_i in candidate_u:
                    mid_turn.add(u_i)
        elif candidate_u and t_indices:
            next_asst = msg_list[next_a_idx]
            next_reasoning = str(next_asst.get("reasoning_content") or "")
            next_plain = _dsh_extract_message_plain_text(next_asst)
            chain_has_sep = _VE_CHAINED_TURN_SEP in next_plain
            if not chain_has_sep:
                for scan_i in range(next_a_idx + 1, n):
                    scan_m = msg_list[scan_i]
                    if not isinstance(scan_m, dict):
                        continue
                    scan_r = str(scan_m.get("role") or "").strip().lower()
                    if scan_r == "user":
                        scan_u_clean, _ = _dsh_split_user_text_and_context(
                            _dsh_extract_message_plain_text(scan_m)
                        )
                        scan_u_no_rem, _ = _strip_rem_ais(scan_u_clean)
                        if (
                            bool(scan_u_no_rem)
                            and not _dsh_is_job_notice_text(scan_u_no_rem)
                        ) or _dsh_user_msg_has_media_blocks(scan_m):
                            break
                    elif scan_r == "assistant":
                        if _VE_CHAINED_TURN_SEP in _dsh_extract_message_plain_text(
                            scan_m
                        ):
                            chain_has_sep = True
                            break
            next_has_attr = bool(
                _GEMINI_ANY_ATTRIBUTION_BANNER_RE.search(next_reasoning)
            )
            next_started_new_turn = bool(
                (turn_seen_attribution and next_has_attr)
                or _dsh_is_ve_fork_assistant_msg(next_asst)
                or chain_has_sep
            )
            last_um = msg_list[candidate_u[-1]]
            last_u_clean, _ = _dsh_split_user_text_and_context(
                _dsh_extract_message_plain_text(last_um)
            )
            last_u_no_rem, last_has_cands = _strip_rem_ais(last_u_clean)
            last_has_media = _dsh_user_msg_has_media_blocks(last_um)
            last_is_notice_or_pure_rem = not last_has_media and (
                (not last_u_no_rem and (not last_u_clean.strip() or last_has_cands))
                or (bool(last_u_no_rem) and _dsh_is_job_notice_text(last_u_no_rem))
            )
            injected_before_last = sum(
                1
                for prev_u_i in candidate_u[:-1]
                if _dsh_is_tool_injected_media_user_msg(msg_list[prev_u_i], m)
            )
            last_is_injected_media = (
                injected_before_last < media_quota
                and _dsh_is_tool_injected_media_user_msg(last_um, m)
            )
            if (
                next_started_new_turn
                and not last_is_injected_media
                and not last_is_notice_or_pure_rem
            ):
                for u_i in candidate_u[:-1]:
                    mid_turn.add(u_i)
                turn_seen_attribution = False
            else:
                for u_i in candidate_u:
                    mid_turn.add(u_i)

        idx = next_a_idx
    return mid_turn


def _robin_trailing_user_start_index(messages: Sequence[Any]) -> int:
    """Return the index of the first message in the active/trailing `role == 'user'` turn segment."""
    msg_list = list(messages or [])
    mid_turn_indices = _robin_identify_mid_turn_user_indices(msg_list)
    trailing_user_start_idx: int | None = None
    seen_non_user_since_start = False
    for i, m in enumerate(msg_list):
        if not isinstance(m, dict):
            continue
        r = str(m.get("role") or "")
        if r == "tool" and _dsh_extract_ve_fork_choice_from_tool_msg(m)[0]:
            continue
        if r == "assistant" and (
            _dsh_is_ve_fork_assistant_msg(m) or _dsh_is_empty_assistant_stub(m)
        ):
            continue
        if r in ("assistant", "tool"):
            if trailing_user_start_idx is not None:
                seen_non_user_since_start = True
            continue
        if r != "user" or i in mid_turn_indices:
            continue
        u_clean, u_ctx = _dsh_split_user_text_and_context(
            _dsh_extract_message_plain_text(m)
        )
        if trailing_user_start_idx is not None and any(
            _dsh_is_turn_boundary_context_block(c, allow_turn1_step1=True)
            for c in u_ctx
        ):
            seen_non_user_since_start = True
        if (
            u_clean.strip() and not _dsh_is_job_notice_text(u_clean)
        ) or _dsh_user_msg_has_media_blocks(m):
            if trailing_user_start_idx is None or seen_non_user_since_start:
                trailing_user_start_idx = i
                seen_non_user_since_start = False
    return trailing_user_start_idx if trailing_user_start_idx is not None else 0


def _dsh_last_effective_non_sys_msg(
    messages: Sequence[Any],
) -> dict[str, Any] | None:
    """Return the last effective message in `messages`, skipping system/meta, empty assistant stubs, and background job notices."""
    for m in reversed(list(messages)):
        if not isinstance(m, dict):
            continue
        r = str(m.get("role") or "")
        if r in ("system", "developer", "thinking"):
            continue
        if _dsh_is_ve_fork_assistant_msg(m):
            continue
        if _dsh_extract_ve_fork_choice_from_tool_msg(m)[0]:
            continue
        if r == "assistant":
            if (
                not m.get("tool_calls")
                and not m.get("reasoning_content")
                and not _robin_strip_action_card_markers(
                    _dsh_extract_message_plain_text(m)
                )[0].strip()
            ):
                continue
            return m
        if r == "user":
            if _dsh_user_msg_has_media_blocks(m):
                return m
            u_clean, _ = _dsh_split_user_text_and_context(
                _dsh_extract_message_plain_text(m)
            )
            u_clean = u_clean.strip()
            if not u_clean or _dsh_is_job_notice_text(u_clean):
                continue
            return m
        return m
    return None


def _dsh_has_trailing_post_turn_job_notice_only(messages: Sequence[Any]) -> bool:
    """Return True when `messages` ends with background job completion notice(s) after a completed terminal assistant turn."""
    seen_trailing_job_notice = False
    for m in reversed(list(messages)):
        if not isinstance(m, dict):
            continue
        r = str(m.get("role") or "")
        if r in ("system", "developer", "thinking"):
            continue
        if _dsh_is_ve_fork_assistant_msg(m):
            continue
        if _dsh_extract_ve_fork_choice_from_tool_msg(m)[0]:
            continue
        if r == "user":
            if _dsh_user_msg_has_media_blocks(m):
                return False
            u_clean, _ = _dsh_split_user_text_and_context(
                _dsh_extract_message_plain_text(m)
            )
            u_clean = u_clean.strip()
            if not u_clean:
                continue
            if _dsh_is_job_notice_text(u_clean):
                seen_trailing_job_notice = True
                continue
            return False
        if r == "assistant":
            if m.get("tool_calls"):
                return False
            if (
                not m.get("reasoning_content")
                and not _robin_strip_action_card_markers(
                    _dsh_extract_message_plain_text(m)
                )[0].strip()
            ):
                continue
            return seen_trailing_job_notice
        return False
    return False


def _robin_extract_turn_anchors(
    messages: Sequence[Any],
    *,
    transcript: Any = None,
) -> tuple[list[tuple[str, str]], list[tuple[str, str]], list[tuple[str, str]]]:
    """Return `(cur_turns, prior_turns, turns_through_user)` for branch matching and fork key derivation.

    - `prior_turns`: all completed `(user, assistant)` pairs strictly before the active turn's `user` message.
    - `turns_through_user`: `[*prior_turns, ("user", active_user_text)]` (invariant across initial turn and all tool hops).
    """
    if (
        transcript is not None
        and hasattr(transcript, "clean_turns")
        and hasattr(transcript, "prior_turns")
        and hasattr(transcript, "turns_through_user")
    ):
        return (
            list(transcript.clean_turns),
            list(transcript.prior_turns),
            list(transcript.turns_through_user),
        )
    cur_turns, _ = _robin_partition_dsh_messages(messages)
    if not cur_turns:
        return [], [], []
    last_non_sys_msg = _dsh_last_effective_non_sys_msg(messages)
    last_is_terminal_assistant = bool(
        isinstance(last_non_sys_msg, dict)
        and str(last_non_sys_msg.get("role") or "") == "assistant"
        and not last_non_sys_msg.get("tool_calls")
    )
    if last_is_terminal_assistant:
        return list(cur_turns), list(cur_turns), list(cur_turns)
    last_user_idx = max(
        (i for i, (r, _) in enumerate(cur_turns) if r == "user"),
        default=-1,
    )
    if last_user_idx < 0:
        return list(cur_turns), list(cur_turns), list(cur_turns)
    prior_turns = list(cur_turns[:last_user_idx])
    turns_through_user = list(cur_turns[: last_user_idx + 1])
    return list(cur_turns), prior_turns, turns_through_user


def _gemini_detect_client_dialect(
    messages: Sequence[Any],
    body: dict[str, Any] | None = None,
    tools: Sequence[Any] | None = None,
) -> str:
    """Detect the caller client dialect (`'veh'` | `'continue'` | `'generic'`)."""
    eff_tools = tools
    if eff_tools is None and isinstance(body, dict):
        raw_t = body.get("tools")
        if isinstance(raw_t, Sequence):
            eff_tools = raw_t
    t_names: set[str] = set()
    t_descs: dict[str, str] = {}
    t_params: dict[str, frozenset[str]] = {}
    if isinstance(eff_tools, Sequence):
        for item in eff_tools:
            if not isinstance(item, dict):
                continue
            fn_obj = item.get("function")
            src_fn = fn_obj if isinstance(fn_obj, dict) else item
            nm = str(src_fn.get("name") or "").strip()
            if nm:
                t_names.add(nm)
                desc_val = str(src_fn.get("description") or "")
                if desc_val and nm not in t_descs:
                    t_descs[nm] = desc_val
                p_obj = src_fn.get("parameters") or src_fn.get("inputSchema")
                props = p_obj.get("properties") if isinstance(p_obj, dict) else None
                if isinstance(props, dict) and nm not in t_params:
                    t_params[nm] = frozenset(str(k) for k in props.keys())
        if t_names & _CONTINUE_DIALECT_TOOL_NAMES:
            return "continue"
        if t_names & _VEH_DIALECT_TOOL_NAMES:
            return "veh"
        if {"pwsh", "read_image"} <= t_names:
            return "veh"
        if (
            "pwsh" in t_names
            and "state is persistent across command calls"
            in t_descs.get("pwsh", "").lower()
        ):
            return "veh"
        if "run_code" in t_names:
            rc_desc = t_descs.get("run_code", "").lower()
            rc_params = t_params.get("run_code", frozenset())
            if (
                ("code" in rc_params and "description" in rc_params)
                or "await tools." in rc_desc
                or "declarations in the system prompt" in rc_desc
            ):
                return "veh"
    if isinstance(body, dict) and body.get("_ve_uncompact"):
        return "continue"
    saw_veh = False
    hist_tool_names: set[str] = set()
    for msg in messages or ():
        if not isinstance(msg, dict):
            continue
        r = str(msg.get("role") or "")
        txt = _dsh_extract_message_plain_text(msg)
        if r == "user":
            if (
                txt.strip() == _VE_UNCOMPACT_MARKER
                or _is_chat_describer_prompt_text(txt)
                or '<file_content path="' in txt
            ):
                return "continue"
            if (
                "<system-reminder>" in txt
                or "Current runtime context." in txt
                or "Time sampled while preparing turn" in txt
                or "generate the session title from this json array of human messages"
                in txt.lower()
            ):
                saw_veh = True
        elif r == "system":
            if "Previous conversation summary:" in txt or "<important_rules>" in txt:
                return "continue"
            if (
                "VoiceEdge Harness" in txt
                or "DeepSeek Harness" in txt
                or "Current VEH file policy:" in txt
                or "<system-reminder>" in txt
                or "`run_code` is the only tool you can call directly" in txt
                or "## Writing code for run_code" in txt
                or "create a concise title for an ai coding-assistant session"
                in txt.lower()
                or (
                    "read_image" in t_names
                    and txt.strip() == "You are a helpful software engineer assistant."
                )
            ):
                saw_veh = True
        elif r == "assistant":
            for tc in msg.get("tool_calls") or ():
                if not isinstance(tc, dict):
                    continue
                fn_obj = tc.get("function")
                tc_nm = str(
                    (fn_obj.get("name") if isinstance(fn_obj, dict) else None)
                    or tc.get("name")
                    or ""
                ).strip()
                if tc_nm:
                    hist_tool_names.add(tc_nm)
                if tc_nm in _CONTINUE_DIALECT_TOOL_NAMES:
                    return "continue"
                if tc_nm in _VEH_DIALECT_TOOL_NAMES:
                    saw_veh = True
                elif tc_nm == "run_code":
                    raw_tc_args = (
                        fn_obj.get("arguments")
                        if isinstance(fn_obj, dict)
                        else tc.get("arguments")
                    )
                    parsed_tc_args: dict[str, Any] = {}
                    if isinstance(raw_tc_args, dict):
                        parsed_tc_args = raw_tc_args
                    elif isinstance(raw_tc_args, str) and raw_tc_args.strip():
                        try:
                            loaded_tc_args = json.loads(raw_tc_args)
                            if isinstance(loaded_tc_args, dict):
                                parsed_tc_args = loaded_tc_args
                        except (TypeError, ValueError):
                            parsed_tc_args = {}
                    if "code" in parsed_tc_args and "description" in parsed_tc_args:
                        saw_veh = True
    if {"pwsh", "read_image"} <= hist_tool_names:
        saw_veh = True
    return "veh" if saw_veh else "generic"

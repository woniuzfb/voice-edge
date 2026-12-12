from __future__ import annotations
from ve.core.ports import require_port_hook
import ve.gemini.robin.actor as _m_ve_gemini_robin_actor

from typing import (
    Any,
    Iterable,
    Sequence,
)
from pathlib import Path
import asyncio
import base64
from dataclasses import dataclass, field
import hashlib
import json
import re
import threading
import time
import uuid

import ve.gemini.aistudio.common as _m_ve_gemini_aistudio_common
import ve.gemini.common.flight_recorder as _m_ve_gemini_common_flight_recorder
import ve.gemini.common.models as _m_ve_gemini_common_models
import ve.gemini.common.store as _m_ve_gemini_common_store
import ve.gemini.robin.payload as _m_ve_gemini_robin_payload
import ve.gemini.robin.tool_ledger as _m_ve_gemini_robin_tool_ledger
from ve.core.config import (
    GEMINI_TITLE_RECENT_WINDOW_SECONDS,
    GEMINI_TITLE_SESSION_WAIT_SECONDS,
    GEMINI_TITLE_WAIT_SECONDS,
    _ve_env_flag,
)


@dataclass
class _AisBuildLink:
    end: int
    model: bool
    digest: str


@dataclass
class _AisBuildSession:
    applet_id: str
    auth_key: str
    session_id: str = ""
    tip_digest: str = ""
    history_group_count: int = 0
    title: str = ""
    boot_key: str = ""
    full_key: str = ""
    updated_at: float = field(default_factory=time.monotonic)
    searches_by_reply_digest: dict[str, list[str]] = field(default_factory=dict)
    stale_retried_call_ids: set[str] = field(default_factory=set)
    tool_hop_user_counts: dict[str, int] = field(default_factory=dict)
    active_pending_hop_key: str = ""
    last_prompt_tokens: int = 0
    remote_compaction_pending_notice: bool = False
    applet_ready_event: asyncio.Event | None = None
    title_ready_event: asyncio.Event | None = None


class _AisBuildSessionStore:
    """In-memory and SQLite-backed store for AI Studio Build (`B2`) Applet sessions and `/_/upload` cache."""

    def __init__(self) -> None:
        self._lock = threading.RLock()
        self.tips: dict[tuple[str, str], _AisBuildSession] = {}
        self.sessions_by_key: dict[str, _AisBuildSession] = {}
        self.applets: dict[str, _AisBuildSession] = {}
        self.upload_cache: dict[tuple[str, str], str] = {}
        self.last_applet_id: str = ""
        self.last_title: str = ""

    def clear(self) -> None:
        with self._lock:
            self.tips.clear()
            self.sessions_by_key.clear()
            self.applets.clear()
            self.upload_cache.clear()
            self.last_applet_id = ""
            self.last_title = ""

    def summary(self) -> dict[str, Any]:
        with self._lock:
            unique_applets = {
                s.applet_id: s for s in self.applets.values() if s.applet_id
            }
            for s in self.sessions_by_key.values():
                if s.applet_id:
                    unique_applets[s.applet_id] = s
            latest_applet = self.last_applet_id
            latest_title = self.last_title
            if unique_applets and not latest_applet:
                newest = max(unique_applets.values(), key=lambda x: x.updated_at)
                latest_applet = newest.applet_id
                latest_title = newest.title or latest_title
            return {
                "build_session_count": len(self.tips),
                "build_applet_count": len(unique_applets),
                "last_build_applet_id": latest_applet,
                "last_build_title": latest_title,
            }

    def resolve_or_create_tracker(
        self,
        messages: Sequence[Any],
        body: dict[str, Any] | None = None,
    ) -> tuple[_AisBuildSession, str, str, str]:
        """Resolve or create a Build (`B2`)-dedicated session tracker without touching Playground `_AIS_SESSIONS_BY_KEY`."""
        client_sid, boot_key, full_key = (
            _m_ve_gemini_common_store._dsh_conversation_keys(
                "aistudio", messages, body=body
            )
        )
        first_u, _ = _m_ve_gemini_common_store._dsh_extract_first_turn_identity(
            messages
        )
        msg_boot_key = (
            _m_ve_gemini_common_store._dsh_boot_key("aistudio", first_u)
            if first_u and first_u != "empty_user_message"
            else ""
        )
        has_prior = _m_ve_gemini_common_store._dsh_has_prior_turn(messages)
        stable_sid = boot_key or client_sid
        with self._lock:
            if has_prior:
                for k in (full_key, boot_key, msg_boot_key, client_sid):
                    if k and k in self.sessions_by_key:
                        existing = self.sessions_by_key[k]
                        if full_key and not existing.full_key:
                            existing.full_key = full_key
                            self.sessions_by_key[full_key] = existing
                        if msg_boot_key and msg_boot_key not in self.sessions_by_key:
                            self.sessions_by_key[msg_boot_key] = existing
                        return (
                            existing,
                            existing.session_id or stable_sid,
                            boot_key,
                            full_key,
                        )
                row = _m_ve_gemini_common_store.get_dsh_store().find_session(
                    full_key=full_key,
                    boot_key=boot_key,
                    session_key=f"build::{full_key or boot_key}",
                )
                if row is not None and str(row.get("conversation_id") or "").startswith(
                    "applets/"
                ):
                    restored_applet = (
                        str(row.get("conversation_id") or "")
                        .strip()
                        .removeprefix("applets/")
                    )
                    restored_title = str(row.get("title") or "").strip()
                    raw_princ = str(row.get("principal_id") or "").strip()
                    restored_auth = raw_princ.removeprefix("aistudio_build::")
                    a_ev = asyncio.Event()
                    t_ev = asyncio.Event()
                    if restored_applet:
                        a_ev.set()
                    if restored_title:
                        t_ev.set()
                    restored = _AisBuildSession(
                        applet_id=restored_applet,
                        auth_key=restored_auth,
                        session_id=str(row.get("client_session_id") or stable_sid),
                        title=restored_title,
                        boot_key=boot_key or str(row.get("boot_key") or ""),
                        full_key=full_key or str(row.get("full_key") or ""),
                        updated_at=time.monotonic(),
                        applet_ready_event=a_ev,
                        title_ready_event=t_ev,
                    )
                    for k_r in (
                        restored.boot_key,
                        msg_boot_key,
                        restored.session_id,
                        restored.full_key,
                    ):
                        if k_r:
                            self.sessions_by_key[k_r] = restored
                    if restored.applet_id:
                        self.applets[restored.applet_id] = restored
                    return restored, restored.session_id, boot_key, full_key

            tracker = _AisBuildSession(
                applet_id="",
                auth_key="",
                session_id=stable_sid,
                boot_key=boot_key,
                full_key=full_key if has_prior else "",
                updated_at=time.monotonic(),
                applet_ready_event=asyncio.Event(),
                title_ready_event=asyncio.Event(),
            )
            if boot_key:
                self.sessions_by_key[boot_key] = tracker
            if msg_boot_key:
                self.sessions_by_key[msg_boot_key] = tracker
            if client_sid:
                self.sessions_by_key[client_sid] = tracker
            if has_prior and full_key:
                self.sessions_by_key[full_key] = tracker
            return tracker, tracker.session_id, boot_key, full_key

    def find_by_boot_key(
        self, boot_key: str, *, min_updated_at: float = 0.0
    ) -> _AisBuildSession | None:
        if not boot_key:
            return None
        with self._lock:
            cand = self.sessions_by_key.get(boot_key)
            if cand is not None and cand.updated_at >= min_updated_at:
                return cand
            best: _AisBuildSession | None = None
            for s in self.sessions_by_key.values():
                if s.boot_key == boot_key and s.updated_at >= min_updated_at:
                    if best is None or s.updated_at > best.updated_at:
                        best = s
            return best

    def claim(
        self,
        auth_key: str,
        raw_turns: Sequence[list[Any]],
        links: Sequence[_AisBuildLink],
        *,
        boot_key: str = "",
        full_key: str = "",
    ) -> tuple[_AisBuildSession | None, int, bool, int]:
        """Match an existing continuable Applet session or compute fresh transcription boundaries."""
        if not links:
            return None, 0, False, 0
        last_link = links[-1]
        prev_end = links[-2].end if len(links) >= 2 else 0
        last_group_chars = 0
        for turn in raw_turns[prev_end : last_link.end]:
            if isinstance(turn, list) and turn and isinstance(turn[0], list):
                for part in turn[0]:
                    if (
                        isinstance(part, list)
                        and len(part) > 1
                        and isinstance(part[1], str)
                    ):
                        last_group_chars += len(part[1])
        latest = bool(
            last_link.model
            or ((last_group_chars + 3) // 4) > _AIS_BUILD_TURN_TOKEN_LIMIT
        )
        eff_auth = auth_key or "default"
        with self._lock:
            cand_sess = (self.sessions_by_key.get(full_key) if full_key else None) or (
                self.sessions_by_key.get(boot_key) if boot_key else None
            )
            valid_cand = (
                cand_sess
                if (
                    cand_sess is not None
                    and cand_sess.applet_id
                    and (cand_sess.auth_key or "default") == eff_auth
                )
                else None
            )
            if not last_link.model and len(links) >= 2:
                model_link = links[-2]
                if model_link.model:
                    claimed = self.tips.pop((eff_auth, model_link.digest), None)
                    if claimed is None and valid_cand is not None:
                        claimed = valid_cand
                    if claimed is not None and claimed.applet_id:
                        claimed.updated_at = time.monotonic()
                        return (
                            claimed,
                            model_link.end,
                            True,
                            claimed.history_group_count,
                        )
            if valid_cand is not None:
                valid_cand.updated_at = time.monotonic()
                if valid_cand.tip_digest and len(links) >= 2:
                    return (
                        valid_cand,
                        links[-2].end,
                        True,
                        valid_cand.history_group_count,
                    )
                start_idx_c = links[-2].end if len(links) >= 2 else 0
                groups_cnt_c = max(0, len(links) - 1)
                return valid_cand, start_idx_c, False, groups_cnt_c
            if latest:
                return None, len(raw_turns), False, len(links)
            start_idx = links[-2].end if len(links) >= 2 else 0
            groups_cnt = max(0, len(links) - 1)
            return None, start_idx, False, groups_cnt

    def register_created(
        self,
        sess: _AisBuildSession,
        *,
        boot_key: str = "",
        full_key: str = "",
    ) -> None:
        with self._lock:
            sess.updated_at = time.monotonic()
            if boot_key:
                sess.boot_key = boot_key
                self.sessions_by_key[boot_key] = sess
            if full_key:
                sess.full_key = full_key
                self.sessions_by_key[full_key] = sess
            if sess.title:
                self.last_title = sess.title
                if sess.title_ready_event is not None:
                    sess.title_ready_event.set()
            if sess.applet_id:
                self.applets[sess.applet_id] = sess
                self.last_applet_id = sess.applet_id
                if sess.applet_ready_event is not None:
                    sess.applet_ready_event.set()

    def save_completed(
        self,
        sess: _AisBuildSession,
        *,
        tip_digest: str,
        boot_key: str = "",
        full_key: str = "",
        title: str = "",
    ) -> None:
        eff_auth = sess.auth_key or "default"
        with self._lock:
            sess.tip_digest = tip_digest
            sess.updated_at = time.monotonic()
            if boot_key:
                sess.boot_key = boot_key
                self.sessions_by_key[boot_key] = sess
            if full_key:
                sess.full_key = full_key
                self.sessions_by_key[full_key] = sess
            if title:
                sess.title = title
                self.last_title = title
                if sess.title_ready_event is not None:
                    sess.title_ready_event.set()
            if sess.applet_id:
                self.applets[sess.applet_id] = sess
                self.last_applet_id = sess.applet_id
                if sess.applet_ready_event is not None:
                    sess.applet_ready_event.set()
            if tip_digest and sess.applet_id:
                self.tips[(eff_auth, tip_digest)] = sess
        if sess.applet_id and (boot_key or full_key):
            try:
                _m_ve_gemini_common_store.get_dsh_store().upsert_session(
                    session_key=f"build::{full_key or boot_key}",
                    client_session_id=boot_key or full_key,
                    principal_id=f"aistudio_build::{eff_auth}",
                    boot_key=boot_key,
                    full_key=full_key,
                    conversation_id=f"applets/{sess.applet_id}",
                    title=sess.title,
                )
            except Exception:
                pass

    def discard_applet(self, applet_id: str) -> None:
        if not applet_id:
            return
        with self._lock:
            self.applets.pop(applet_id, None)
            dead_tips = [k for k, v in self.tips.items() if v.applet_id == applet_id]
            for k in dead_tips:
                self.tips.pop(k, None)
            for v in self.sessions_by_key.values():
                if v.applet_id == applet_id:
                    v.applet_id = ""
                    v.tip_digest = ""
                    v.last_prompt_tokens = 0
                    v.remote_compaction_pending_notice = False
            if self.last_applet_id == applet_id:
                remaining = list(self.applets.values())
                self.last_applet_id = (
                    max(remaining, key=lambda x: x.updated_at).applet_id
                    if remaining
                    else ""
                )


_AIS_BUILD_SESSION_STORE = _AisBuildSessionStore()


def _ais_extract_title_from_applet_payload(
    payload: Any, *, target_applet_id: str = ""
) -> str:
    """Extract the Applet title from a `CreateApplet`, `GetApplet`, or `ListApplets` response array."""
    if not isinstance(payload, list) or not payload:
        return ""
    # 1. `CreateApplet` shape: `[applet_id, [applet_id, create_ts, update_ts, [title, desc, seed_prompt, ...]]]`
    if (
        len(payload) > 1
        and isinstance(payload[0], str)
        and isinstance(payload[1], list)
        and len(payload[1]) > 3
        and isinstance(payload[1][3], list)
        and payload[1][3]
    ):
        cand = str(payload[1][3][0] or "").strip()
        if cand and cand.lower() != "untitled":
            return cand
    # 2. `GetApplet` shape: `[applet_id, create_ts, update_ts, [title, desc, seed_prompt, ...]]`
    if (
        len(payload) > 3
        and isinstance(payload[0], str)
        and isinstance(payload[3], list)
        and payload[3]
    ):
        cand = str(payload[3][0] or "").strip()
        if cand and cand.lower() != "untitled":
            return cand
    # 3. `ListApplets` shape: `[[[applet_id, create_ts, update_ts, [title, ...]], ...]]`
    rows = payload[0] if isinstance(payload[0], list) else payload
    if isinstance(rows, list):
        clean_target = str(target_applet_id or "").strip().removeprefix("applets/")
        for item in rows:
            if (
                isinstance(item, list)
                and len(item) > 3
                and isinstance(item[0], str)
                and isinstance(item[3], list)
                and item[3]
            ):
                item_id = item[0].strip().removeprefix("applets/")
                if clean_target and item_id != clean_target:
                    continue
                cand = str(item[3][0] or "").strip()
                if cand and cand.lower() != "untitled":
                    return cand
    return ""


async def _ais_resolve_build_history_title(
    messages: Sequence[Any],
    *,
    wait_seconds: float | None = None,
) -> str:
    """Resolve DSH session title directly from AI Studio Build (`B2` Applet / `GetApplet`) without touching Playground History."""
    title_boot_key, first_human_text = (
        _m_ve_gemini_common_store._dsh_extract_title_request_boot_key(
            messages, principal_id="aistudio"
        )
    )
    query_norm = _m_ve_gemini_common_store._dsh_normalize_title_text(first_human_text)
    budget = (
        float(wait_seconds)
        if wait_seconds is not None
        else float(GEMINI_TITLE_WAIT_SECONDS)
    )
    arrived_at = time.monotonic()
    deadline = arrived_at + max(0.2, budget)

    def _valid_title(cand_title: str) -> str:
        norm = _m_ve_gemini_common_store._dsh_normalize_title_text(cand_title)
        if (
            not norm
            or norm.lower() in ("untitled", "untitled prompt")
            or _m_ve_gemini_common_store._dsh_title_is_provisional(norm, query_norm)
        ):
            return ""
        return norm

    build_sess = _AIS_BUILD_SESSION_STORE.find_by_boot_key(
        title_boot_key,
        min_updated_at=arrived_at - GEMINI_TITLE_RECENT_WINDOW_SECONDS,
    )
    if build_sess is None:
        session_wait_deadline = min(
            deadline, time.monotonic() + GEMINI_TITLE_SESSION_WAIT_SECONDS
        )
        while build_sess is None and time.monotonic() < session_wait_deadline:
            await asyncio.sleep(0.05)
            build_sess = _AIS_BUILD_SESSION_STORE.find_by_boot_key(
                title_boot_key, min_updated_at=arrived_at - 0.5
            )

    while (
        build_sess is not None
        and not build_sess.title
        and not build_sess.applet_id
        and time.monotonic() < deadline
    ):
        wait_ev = build_sess.title_ready_event or build_sess.applet_ready_event
        if wait_ev is not None and not wait_ev.is_set():
            try:
                await asyncio.wait_for(
                    wait_ev.wait(),
                    timeout=min(1.0, max(0.05, deadline - time.monotonic())),
                )
            except Exception:
                pass
        else:
            await asyncio.sleep(min(0.1, max(0.01, deadline - time.monotonic())))
        latest = _AIS_BUILD_SESSION_STORE.find_by_boot_key(
            title_boot_key,
            min_updated_at=arrived_at - GEMINI_TITLE_RECENT_WINDOW_SECONDS,
        )
        if latest is not None:
            build_sess = latest
        if build_sess is not None and (build_sess.title or build_sess.applet_id):
            break

    poll_interval = 0.25
    next_poll_at = time.monotonic()
    while True:
        latest = _AIS_BUILD_SESSION_STORE.find_by_boot_key(
            title_boot_key,
            min_updated_at=arrived_at - GEMINI_TITLE_RECENT_WINDOW_SECONDS,
        )
        if latest is not None:
            build_sess = latest

        if build_sess is not None:
            ready_mem = _valid_title(build_sess.title)
            if ready_mem:
                _m_ve_gemini_common_flight_recorder._gemini_debug_log_event(
                    title_boot_key,
                    "title_fetched",
                    {
                        "source": "aistudio_build_applet",
                        "applet_id": build_sess.applet_id,
                        "title": ready_mem,
                    },
                )
                return ready_mem

        target_aid = build_sess.applet_id if build_sess is not None else ""
        now = time.monotonic()
        if target_aid and now >= next_poll_at:
            next_poll_at = now + poll_interval
            poll_interval = min(2.0, poll_interval * 1.6)
            try:
                get_resp = await require_port_hook("ais_browser_runtime")().call_rpc(
                    url=_m_ve_gemini_aistudio_common.AISTUDIO_GET_APPLET_URL,
                    body_wire=[target_aid],
                    proof_field=0,
                    timeout_sec=min(8.0, max(0.5, deadline - time.monotonic())),
                )
                fetched_title = _ais_extract_title_from_applet_payload(
                    get_resp, target_applet_id=target_aid
                )
                ready = _valid_title(fetched_title)
                if ready:
                    with _AIS_BUILD_SESSION_STORE._lock:
                        _AIS_BUILD_SESSION_STORE.last_title = ready
                        if build_sess is not None:
                            build_sess.title = ready
                            if build_sess.title_ready_event is not None:
                                build_sess.title_ready_event.set()
                    if (
                        build_sess is not None
                        and build_sess.applet_id
                        and (build_sess.boot_key or build_sess.full_key)
                    ):
                        try:
                            eff_auth = build_sess.auth_key or "default"
                            _m_ve_gemini_common_store.get_dsh_store().upsert_session(
                                session_key=f"build::{build_sess.full_key or build_sess.boot_key}",
                                client_session_id=build_sess.boot_key
                                or build_sess.full_key,
                                principal_id=f"aistudio_build::{eff_auth}",
                                boot_key=build_sess.boot_key,
                                full_key=build_sess.full_key,
                                conversation_id=f"applets/{build_sess.applet_id}",
                                title=ready,
                            )
                        except Exception:
                            pass
                    _m_ve_gemini_common_flight_recorder._gemini_debug_log_event(
                        title_boot_key,
                        "title_fetched",
                        {
                            "source": "aistudio_get_applet",
                            "applet_id": target_aid,
                            "title": ready,
                        },
                    )
                    return ready
            except Exception as exc:
                _m_ve_gemini_common_flight_recorder._gemini_debug_log_event(
                    title_boot_key,
                    "title_fetch_error",
                    {"error": str(exc)},
                )

        remaining = deadline - time.monotonic()
        if remaining <= 0:
            break
        await asyncio.sleep(min(0.1, remaining))

    fallback = (
        _m_ve_gemini_common_store._dsh_normalize_title_text(build_sess.title)
        if build_sess is not None and build_sess.title
        else ""
    )
    if fallback and fallback.lower() not in ("untitled", "untitled prompt"):
        return fallback
    return query_norm if query_norm else "新会话"


def _ais_build_status_summary() -> dict[str, Any]:
    return _AIS_BUILD_SESSION_STORE.summary()


def _ais_clear_build_sessions() -> None:
    """Clear stored AI Studio Build (`B2`) sessions and Applet mappings."""
    _AIS_BUILD_SESSION_STORE.clear()
    default_live_db = (
        Path("~/.voice-edge/gemini_dsh_state.sqlite3").expanduser().resolve()
    )
    try:
        if (
            _m_ve_gemini_common_store.get_dsh_store().db_path.resolve()
            == default_live_db
            and not _ve_env_flag("VE_ALLOW_STATE_DB_RESET")
        ):
            return
        with _m_ve_gemini_common_store.get_dsh_store()._lock:
            conn = _m_ve_gemini_common_store.get_dsh_store()._ensure_conn()
            conn.execute(
                "DELETE FROM sessions WHERE conversation_id LIKE 'applets/%' OR principal_id LIKE 'aistudio_build%'"
            )
            conn.commit()
    except Exception:
        pass


async def _ais_build_delete_applet(applet_id: str) -> bool:
    """Delete a remote Applet via `AppletService/DeleteApplet` with retry on transient HTTP 500."""
    clean_id = str(applet_id or "").strip().removeprefix("applets/")
    if not clean_id:
        return False
    _AIS_BUILD_SESSION_STORE.discard_applet(clean_id)
    for attempt in range(5):
        try:
            await require_port_hook("ais_browser_runtime")().call_rpc(
                url=_m_ve_gemini_aistudio_common.AISTUDIO_DELETE_APPLET_URL,
                body_wire=[clean_id],
                proof_field=0,
                timeout_sec=10.0,
            )
            return True
        except Exception as exc:
            err_s = str(exc)
            if "404" in err_s or "NOT_FOUND" in err_s:
                return True
            if "500" in err_s and attempt < 4:
                await asyncio.sleep(0.8)
                continue
            return False
    return False


def _ais_build_canonical_json(val: Any) -> str:
    try:
        return json.dumps(
            val, ensure_ascii=False, sort_keys=True, separators=(",", ":")
        )
    except Exception:
        return str(val)


def _ais_build_part_digest_items(
    parts: Sequence[Any],
) -> tuple[str, list[Any]]:
    """Extract normalized text and structured items from a group of Parts for `assistantLinkDigest`."""
    texts: list[str] = []
    items: list[Any] = []
    for part in parts:
        if not isinstance(part, list):
            continue
        is_thought = len(part) > 12 and bool(part[12])
        if is_thought:
            continue
        if len(part) > 1 and isinstance(part[1], str) and part[1]:
            texts.append(
                _m_ve_gemini_common_store._dsh_canonicalize_file_content_for_identity(
                    part[1]
                )
            )
        elif len(part) > 2 and isinstance(part[2], list) and len(part[2]) >= 2:
            b64_data = str(part[2][1] or "")
            h = hashlib.sha256(b64_data.encode("utf-8")).hexdigest()
            items.append(["inline", str(part[2][0] or ""), h])
        elif len(part) > 6 and isinstance(part[6], list) and len(part[6]) >= 2:
            items.append(["media", str(part[6][0] or ""), str(part[6][1] or "")])
        elif len(part) > 10 and isinstance(part[10], list) and part[10]:
            fn_name = str(part[10][0] or "")
            fn_args = (
                _m_ve_gemini_aistudio_common._ais_decode_struct(part[10][1])
                if len(part[10]) > 1 and isinstance(part[10][1], list)
                else {}
            )
            items.append(["call", fn_name, _ais_build_canonical_json(fn_args)])
        elif len(part) > 11 and isinstance(part[11], list) and part[11]:
            res_obj = (
                _m_ve_gemini_aistudio_common._ais_decode_struct(part[11][1])
                if len(part[11]) > 1 and isinstance(part[11][1], list)
                else {}
            )
            if set(res_obj.keys()) == {"result"} and isinstance(
                res_obj.get("result"), str
            ):
                norm_res = res_obj["result"].strip()
            else:
                norm_res = _ais_build_canonical_json(res_obj)
            items.append(["result", norm_res])
    return "".join(texts).strip(), items


def _ais_build_link_digest(
    previous_digest: str, is_model: bool, parts: Sequence[Any]
) -> str:
    joined_text, items = _ais_build_part_digest_items(parts)
    payload = json.dumps(
        [previous_digest, bool(is_model), joined_text, items],
        ensure_ascii=False,
        separators=(",", ":"),
    )
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


def _ais_build_links(raw_turns: Sequence[list[Any]]) -> list[_AisBuildLink]:
    """Group consecutive model vs non-model turns and compute cumulative SHA-256 link digests."""
    links: list[_AisBuildLink] = []
    prev_digest = ""
    i = 0
    n = len(raw_turns)
    while i < n:
        turn = raw_turns[i]
        role = str(turn[1] if isinstance(turn, list) and len(turn) > 1 else "user")
        is_model = role == "model"
        group_parts: list[Any] = []
        while i < n:
            t_cur = raw_turns[i]
            r_cur = str(
                t_cur[1] if isinstance(t_cur, list) and len(t_cur) > 1 else "user"
            )
            if (r_cur == "model") != is_model:
                break
            if isinstance(t_cur, list) and t_cur and isinstance(t_cur[0], list):
                group_parts.extend(t_cur[0])
            i += 1
        digest = _ais_build_link_digest(prev_digest, is_model, group_parts)
        links.append(_AisBuildLink(end=i, model=is_model, digest=digest))
        prev_digest = digest
    return links


def _ais_build_strip_dsh_attachment_handles(
    text: str,
) -> tuple[str, list[str]]:
    """Strip DSH `[File ...]` and `Image ...` local-path blocks from visible user bubble text, returning `(clean_text, extracted_notices)`."""
    if not text:
        return "", []
    notices: list[str] = []

    def _sub_file(m: re.Match[str]) -> str:
        notices.append(m.group(0).strip())
        return ""

    def _sub_img(m: re.Match[str]) -> str:
        notices.append(m.group(0).strip())
        return ""

    cleaned = _m_ve_gemini_common_models._DSH_FILE_HANDLE_RE.sub(_sub_file, text)
    cleaned = _m_ve_gemini_aistudio_common._DSH_IMAGE_HANDLE_RE.sub(_sub_img, cleaned)
    cleaned = re.sub(r"\n{3,}", "\n\n", cleaned).strip()
    return cleaned, notices


def _ais_build_transcribe_turn_parts(
    parts: Sequence[Any],
    *,
    extracted_notices: list[str] | None = None,
) -> list[list[Any]]:
    """Convert `part[10]` (`FunctionCall`) and `part[11]` (`FunctionResult`) into fenced code block text parts, stripping DSH file/image path blocks from user text."""
    out_parts: list[list[Any]] = []
    pending_calls: list[dict[str, Any]] = []
    pending_results: list[dict[str, Any]] = []

    def _flush_calls() -> None:
        nonlocal pending_calls
        if not pending_calls:
            return
        serialized = json.dumps(
            pending_calls, ensure_ascii=False, separators=(",", ":")
        )
        out_parts.append([None, f"```function_calls\n{serialized}\n```"])
        pending_calls = []

    def _flush_results() -> None:
        nonlocal pending_results
        if not pending_results:
            return
        serialized = json.dumps(
            pending_results, ensure_ascii=False, separators=(",", ":")
        )
        out_parts.append([None, f"```function_results\n{serialized}\n```"])
        pending_results = []

    for part in parts:
        if not isinstance(part, list):
            continue
        is_thought = len(part) > 12 and bool(part[12])
        if is_thought:
            continue
        if len(part) > 10 and isinstance(part[10], list) and part[10]:
            _flush_results()
            fn_name = str(part[10][0] or "")
            fn_args = (
                _m_ve_gemini_aistudio_common._ais_decode_struct(part[10][1])
                if len(part[10]) > 1 and isinstance(part[10][1], list)
                else {}
            )
            pending_calls.append({"name": fn_name, "arguments": fn_args})
            continue
        if len(part) > 11 and isinstance(part[11], list) and part[11]:
            _flush_calls()
            fn_name = str(part[11][0] or "")
            res_obj = (
                _m_ve_gemini_aistudio_common._ais_decode_struct(part[11][1])
                if len(part[11]) > 1 and isinstance(part[11][1], list)
                else {}
            )
            resp_val: Any = res_obj
            if set(res_obj.keys()) == {"result"} and isinstance(
                res_obj.get("result"), str
            ):
                raw_s = res_obj["result"].strip()
                if raw_s.startswith(("{", "[")):
                    try:
                        resp_val = json.loads(raw_s)
                    except Exception:
                        resp_val = res_obj
            pending_results.append({"name": fn_name, "response": resp_val})
            continue
        if (
            len(part) > 14
            and part[14]
            and (len(part) <= 1 or not part[1])
            and (len(part) <= 2 or not part[2])
        ):
            # Standalone thought signature part
            continue
        _flush_calls()
        _flush_results()
        if (
            len(part) > 1
            and isinstance(part[1], str)
            and (len(part) <= 2 or part[2] is None)
        ):
            clean_txt, found_notices = _ais_build_strip_dsh_attachment_handles(part[1])
            if found_notices and extracted_notices is not None:
                for fn_notice in found_notices:
                    if fn_notice not in extracted_notices:
                        extracted_notices.append(fn_notice)
            if clean_txt:
                new_p = list(part)
                new_p[1] = clean_txt
                out_parts.append(new_p)
            continue
        out_parts.append(list(part))

    _flush_calls()
    _flush_results()
    return out_parts


def _ais_build_format_conversation_history(
    transcribed_turns: Sequence[list[Any]],
) -> tuple[str, list[list[Any]]]:
    """Render `transcribed_turns` into `<conversation_history>` XML and collect numbered attachment parts."""
    if not transcribed_turns:
        return "", []
    blocks: list[str] = ["<conversation_history>"]
    collected_attachments: list[list[Any]] = []
    att_counter = 0
    idx = 0
    total = len(transcribed_turns)
    while idx < total:
        turn = transcribed_turns[idx]
        role = str(turn[1] if isinstance(turn, list) and len(turn) > 1 else "user")
        is_model = role == "model"
        tag = "assistant_turn" if is_model else "user_turn"
        chunks: list[str] = []
        while idx < total:
            t_cur = transcribed_turns[idx]
            r_cur = str(
                t_cur[1] if isinstance(t_cur, list) and len(t_cur) > 1 else "user"
            )
            if (r_cur == "model") != is_model:
                break
            parts_cur = (
                t_cur[0]
                if isinstance(t_cur, list) and t_cur and isinstance(t_cur[0], list)
                else []
            )
            for p in parts_cur:
                if not isinstance(p, list):
                    continue
                if len(p) > 1 and isinstance(p[1], str) and p[1].strip():
                    chunks.append(p[1].strip())
                elif (len(p) > 2 and isinstance(p[2], list)) or (
                    len(p) > 6 and isinstance(p[6], list)
                ):
                    att_counter += 1
                    label = f"[attachment {att_counter}]"
                    chunks.append(label)
                    collected_attachments.append(list(p))
            idx += 1
        body_txt = "\n\n".join(chunks).strip()
        if body_txt:
            blocks.append(f"<{tag}>\n{body_txt}\n</{tag}>")
    if len(blocks) == 1:
        return "", []
    blocks.append("</conversation_history>")
    return "\n".join(blocks), collected_attachments


async def _ais_build_upload_submit_attachments(
    submit_turns: list[list[Any]],
    auth_key: str,
) -> list[list[Any]]:
    """Upload inline media parts (`part[2]`) in `submit_turns` via `/_/upload` and replace them with `part[17]` (`UploadRef`), placing uploads before a single merged text part."""
    eff_auth = auth_key or "default"
    att_num = 0
    out_turns: list[list[Any]] = []
    for turn in submit_turns:
        if not isinstance(turn, list) or not turn or not isinstance(turn[0], list):
            out_turns.append(turn)
            continue
        text_segments: list[str] = []
        upload_parts: list[list[Any]] = []
        other_parts: list[list[Any]] = []
        for part in turn[0]:
            if (
                isinstance(part, list)
                and len(part) > 2
                and isinstance(part[2], list)
                and len(part[2]) >= 2
            ):
                mime_type = str(part[2][0] or "application/octet-stream").strip()
                b64_data = str(part[2][1] or "").strip()
                raw_bytes = base64.b64decode(b64_data) if b64_data else b""
                sha_hex = hashlib.sha256(raw_bytes).hexdigest()
                att_num += 1
                file_name = (
                    _m_ve_gemini_aistudio_common._AIS_ATTACHMENT_FILENAMES.get(sha_hex)
                    or f"attachment-{att_num}"
                )
                cache_key = (eff_auth, sha_hex)
                with _AIS_BUILD_SESSION_STORE._lock:
                    cached_path = _AIS_BUILD_SESSION_STORE.upload_cache.get(
                        cache_key, ""
                    )
                if not cached_path:
                    cached_path = await require_port_hook(
                        "ais_browser_runtime"
                    )().upload_attachment(
                        data_b64=b64_data,
                        mime_type=mime_type,
                        file_name=file_name,
                    )
                    if cached_path:
                        with _AIS_BUILD_SESSION_STORE._lock:
                            _AIS_BUILD_SESSION_STORE.upload_cache[cache_key] = (
                                cached_path
                            )
                upload_part: list[Any] = [None] * 18
                upload_part[17] = [
                    mime_type,
                    cached_path,
                    file_name,
                    len(raw_bytes),
                ]
                upload_parts.append(upload_part)
            elif (
                isinstance(part, list)
                and len(part) > 1
                and isinstance(part[1], str)
                and (len(part) <= 2 or part[2] is None)
            ):
                if part[1]:
                    text_segments.append(part[1])
            elif isinstance(part, list):
                other_parts.append(part)
        merged_txt = ""
        for seg in text_segments:
            if not merged_txt:
                merged_txt = seg
            elif merged_txt.endswith("\n") or seg.startswith("\n"):
                merged_txt += seg
            else:
                merged_txt += "\n" + seg
        combined_parts: list[list[Any]] = [*upload_parts, *other_parts]
        if merged_txt or not combined_parts:
            combined_parts.append([None, merged_txt])
        out_turns.append([combined_parts, "user"])
    return out_turns


def _ais_build_extract_client_declarations(
    body: dict[str, Any],
) -> tuple[list[dict[str, Any]], _m_ve_gemini_aistudio_common._AisToolContract, bool]:
    """Extract normalized client function declarations, tool contract, and google_search flag for Build (`B2`)."""
    raw_tools = body.get("tools")
    raw_functions = body.get("functions")
    tool_choice = body.get("tool_choice")
    if tool_choice is None and body.get("function_call") is not None:
        fc_legacy = body.get("function_call")
        if isinstance(fc_legacy, str):
            tool_choice = fc_legacy
        elif isinstance(fc_legacy, dict) and fc_legacy.get("name"):
            tool_choice = {"type": "function", "function": {"name": fc_legacy["name"]}}

    parallel_flag = body.get("parallel_tool_calls")
    if parallel_flag is False or (
        isinstance(raw_functions, list) and not isinstance(raw_tools, list)
    ):
        max_calls: int | None = 1
    else:
        max_calls = None

    choice_none = False
    require_call = False
    allowed_set: set[str] | None = None

    if isinstance(tool_choice, str):
        tc_low = tool_choice.strip().lower()
        if tc_low == "none":
            choice_none = True
        elif tc_low in ("required", "any"):
            require_call = True
    elif isinstance(tool_choice, dict):
        tc_type = str(tool_choice.get("type") or "").strip().lower()
        if tc_type == "none":
            choice_none = True
        elif tc_type in ("required", "any"):
            require_call = True
        elif tc_type == "function":
            fn_sub = tool_choice.get("function")
            fn_name = (
                str(fn_sub.get("name") or "").strip()
                if isinstance(fn_sub, dict)
                else str(tool_choice.get("name") or "").strip()
            )
            if fn_name:
                require_call = True
                allowed_set = {fn_name}
        elif tc_type == "allowed_tools":
            at_sub = tool_choice.get("allowed_tools") or tool_choice
            if isinstance(at_sub, dict):
                if str(at_sub.get("mode") or "").strip().lower() in ("required", "any"):
                    require_call = True
                raw_tlist = at_sub.get("tools")
                if isinstance(raw_tlist, list):
                    names_found: set[str] = set()
                    for item in raw_tlist:
                        if isinstance(item, dict):
                            f_obj = item.get("function")
                            n_str = (
                                str(f_obj.get("name") or "").strip()
                                if isinstance(f_obj, dict)
                                else str(item.get("name") or "").strip()
                            )
                            if n_str:
                                names_found.add(n_str)
                    if names_found:
                        allowed_set = names_found

    fn_entries: list[dict[str, Any]] = []
    has_google_search = False
    if isinstance(body.get("web_search_options"), dict):
        has_google_search = True
    if isinstance(raw_tools, list):
        for t in raw_tools:
            if not isinstance(t, dict):
                continue
            ttype = str(t.get("type") or "function").strip().lower()
            if ttype == "function":
                f_def = t.get("function")
                if isinstance(f_def, dict):
                    fn_entries.append(f_def)
            elif ttype in ("google_search", "web_search", "web_search_preview"):
                has_google_search = True
    elif isinstance(raw_functions, list):
        for f_def in raw_functions:
            if isinstance(f_def, dict):
                fn_entries.append(f_def)

    if choice_none:
        return (
            [],
            _m_ve_gemini_aistudio_common._AisToolContract(
                tools_wire=None, explicit_tools=True
            ),
            has_google_search,
        )

    declarations: list[dict[str, Any]] = []
    declared_names: list[str] = []
    for f_def in fn_entries:
        name = str(f_def.get("name") or "").strip()
        if not name:
            continue
        if allowed_set is not None and name not in allowed_set:
            continue
        desc = str(f_def.get("description") or "").strip()
        raw_params = f_def.get("parameters") or f_def.get(" parametersJsonSchema")
        cleaned = _m_ve_gemini_aistudio_common._ais_clean_schema_input(raw_params)
        normed = _m_ve_gemini_aistudio_common._ais_normalize_function_parameters(
            cleaned
        )
        if not isinstance(normed, dict):
            normed = {"type": "object"}
        inlined = _m_ve_gemini_aistudio_common._ais_inline_schema_refs(normed)
        decl_item: dict[str, Any] = {"name": name}
        if desc:
            decl_item["description"] = desc
        decl_item["parameters"] = inlined
        declarations.append(decl_item)
        declared_names.append(name)

    if allowed_set is not None and not declared_names:
        raise ValueError(
            f"tool_choice references undeclared function(s): {sorted(allowed_set)}"
        )

    sys_suffix_parts: list[str] = []
    if require_call and declared_names:
        sys_suffix_parts.append(
            f"Use one of these tools in this response: {', '.join(declared_names)}. Use the tool before answering."
        )
    if max_calls == 1 and declared_names:
        sys_suffix_parts.append("Call at most one function in this response.")

    contract = _m_ve_gemini_aistudio_common._AisToolContract(
        tools_wire=None,
        explicit_tools=bool(declarations),
        system_suffix="\n".join(sys_suffix_parts),
        require_call=bool(require_call and declared_names),
        allowed_names=frozenset(declared_names) if allowed_set is not None else None,
        max_calls=max_calls if declared_names else None,
    )
    return declarations, contract, has_google_search


def _ais_encode_build_request(
    spec: _m_ve_gemini_common_models.GeminiModelSpec,
    body: dict[str, Any],
    submit_turns: list[list[Any]],
    custom_instructions: str,
    applet_id: str,
    *,
    continued: bool,
) -> tuple[list[Any], str, str]:
    """Encode a 29-slot `MakerSuiteService/CodeAssistantOffline` request array and compute `(digest, page_prompt)`."""
    model_info = _m_ve_gemini_aistudio_common._ais_get_model_info(spec.upstream_id)
    req_level_str = spec.thinking_level
    if not req_level_str:
        effort = str(body.get("reasoning_effort") or "").strip().lower()
        if effort in ("high", "xhigh", "max"):
            req_level_str = "HIGH"
        elif effort == "medium":
            req_level_str = "MEDIUM"
        elif effort == "low":
            req_level_str = "LOW"
        elif effort in ("minimal", "none"):
            req_level_str = "MINIMAL"
    if (
        req_level_str
        and req_level_str in _m_ve_gemini_aistudio_common._AIS_THINKING_LEVEL_CODES
    ):
        target_lvl = _m_ve_gemini_aistudio_common._AIS_THINKING_LEVEL_CODES[
            req_level_str
        ]
    elif spec.thinking_budget is not None:
        b_val = int(spec.thinking_budget)
        target_lvl = (
            4 if b_val <= 0 else 1 if b_val <= 1024 else 2 if b_val <= 8192 else 3
        )
    else:
        target_lvl = 3  # Default HIGH=3 for Build mode
    eff_level = _m_ve_gemini_aistudio_common._ais_closest_supported_thinking_level(
        target_lvl, model_info.supported_thinking_levels
    )

    wire: list[Any] = [None] * 29
    wire[0] = submit_turns
    wire[1] = None  # WAA proof slot (proofField = 2)
    wire[5] = 2 if continued else 1
    wire[7] = (
        spec.upstream_id
        if spec.upstream_id.startswith("models/")
        else f"models/{spec.upstream_id}"
    )
    wire[8] = custom_instructions if custom_instructions else None
    wire[11] = applet_id
    wire[13] = [2] if continued else [2, None, 2]
    wire[15] = 1
    wire[18] = [1, None, None, eff_level]
    wire[20] = applet_id if continued else None
    wire[28] = str(uuid.uuid4()).upper()

    _, digest, page_prompt = _m_ve_gemini_aistudio_common._ais_binding_and_page_prompt(
        submit_turns
    )
    return wire, digest, page_prompt


def _ais_repair_json_strings(raw: str) -> str:
    """Repair invalid escape sequences, unescaped control characters (< 0x20), trailing commas, and missing closing brackets in JSON payloads."""
    out: list[str] = []
    in_string = False
    stack: list[str] = []
    i = 0
    n = len(raw)
    while i < n:
        ch = raw[i]
        if not in_string:
            if ch == '"':
                in_string = True
                out.append(ch)
                i += 1
                continue
            if ch == ",":
                j = i + 1
                while j < n and raw[j] in (" ", "\t", "\r", "\n"):
                    j += 1
                if j < n and raw[j] in ("}", "]"):
                    i += 1
                    continue
            if ch == "{":
                stack.append("}")
            elif ch == "[":
                stack.append("]")
            elif ch in ("}", "]") and stack and stack[-1] == ch:
                stack.pop()
            out.append(ch)
            i += 1
            continue
        if ch == '"':
            in_string = False
            out.append(ch)
            i += 1
            continue
        if ch == "\\":
            if i + 1 >= n:
                out.append("\\\\")
                i += 1
                continue
            nxt = raw[i + 1]
            if nxt in ('"', "\\", "/", "b", "f", "n", "r", "t"):
                out.append("\\")
                out.append(nxt)
                i += 2
                continue
            if nxt == "u" and i + 5 < n:
                hex_part = raw[i + 2 : i + 6]
                if all(c in "0123456789abcdefABCDEF" for c in hex_part):
                    out.append("\\u")
                    out.append(hex_part)
                    i += 6
                    continue
            out.append("\\\\")
            i += 1
            continue
        code = ord(ch)
        if code < 0x20:
            if ch == "\n":
                out.append("\\n")
            elif ch == "\r":
                out.append("\\r")
            elif ch == "\t":
                out.append("\\t")
            else:
                out.append(f"\\u{code:04x}")
            i += 1
            continue
        out.append(ch)
        i += 1
    if in_string:
        out.append('"')
    if stack:
        out.extend(reversed(stack))
    return "".join(out)


_AIS_BUILD_CLOSING_FENCE_RE = re.compile(r"\n[ \t]*```(?:[ \t]*(?:\r?\n|$))")

_AIS_BUILD_TRAILING_PARTIAL_FENCE_RE = re.compile(r"\n[ \t]*`{0,2}$")

_AIS_BUILD_TOOL_CALL_ALLOWED_KEYS: frozenset[str] = frozenset(
    {"name", "function", "tool", "arguments", "args", "parameters", "id", "type"}
)


def _ais_build_parse_function_calls_json(
    raw_body: str,
    *,
    any_name: bool,
    declared_names: set[str],
    require_args_key: bool = False,
    invalid_names_out: list[str] | None = None,
) -> list[dict[str, Any]] | None:
    """Parse one or more JSON arrays or objects of function calls from a fenced block, applying `_ais_repair_json_strings` on syntax errors."""
    text = str(raw_body or "").strip()
    if not text:
        return None
    start_idx = -1
    for idx, ch in enumerate(text):
        if ch in ("[", "{"):
            start_idx = idx
            break
    if start_idx < 0:
        return None
    candidate = text[start_idx:]
    items: list[Any] = []
    for attempt_str in (candidate, _ais_repair_json_strings(candidate)):
        try:
            dec = json.JSONDecoder()
            pos = 0
            n_len = len(attempt_str)
            collected: list[Any] = []
            while pos < n_len:
                while pos < n_len and attempt_str[pos] in (" ", "\t", "\r", "\n", ","):
                    pos += 1
                if pos >= n_len or attempt_str[pos] not in ("[", "{"):
                    break
                val, next_pos = dec.raw_decode(attempt_str, pos)
                if isinstance(val, dict):
                    collected.append(val)
                elif isinstance(val, list):
                    collected.extend(val)
                else:
                    collected = []
                    break
                pos = next_pos
            if collected:
                items = collected
                break
        except Exception:
            continue
    if not items:
        return None
    calls_out: list[dict[str, Any]] = []
    found_invalid_names: list[str] = []
    for item in items:
        if not isinstance(item, dict):
            return None
        if require_args_key:
            if not any(k in item for k in ("arguments", "args", "parameters")):
                return None
            if not set(item.keys()).issubset(_AIS_BUILD_TOOL_CALL_ALLOWED_KEYS):
                return None
        fn_name = str(
            item.get("name") or item.get("function") or item.get("tool") or ""
        ).strip()
        if not fn_name:
            return None
        for pfx in ("client:", "dsh:", "veh:", "default_api:"):
            if fn_name.startswith(pfx):
                fn_name = fn_name[len(pfx) :].strip()
                break
        if declared_names and fn_name not in declared_names:
            if fn_name not in found_invalid_names:
                found_invalid_names.append(fn_name)
            if not any_name:
                if invalid_names_out is not None and (
                    not require_args_key or fn_name in _AIS_BUILD_WORKSPACE_TOOLS
                ):
                    for bad_n in found_invalid_names:
                        if bad_n not in invalid_names_out:
                            invalid_names_out.append(bad_n)
                return None
        raw_args = (
            item.get("arguments")
            if "arguments" in item
            else item.get("args")
            if "args" in item
            else item.get("parameters")
            if "parameters" in item
            else {}
        )
        if isinstance(raw_args, str):
            try:
                raw_args = json.loads(raw_args)
            except Exception:
                try:
                    raw_args = json.loads(_ais_repair_json_strings(raw_args))
                except Exception:
                    raw_args = {"raw": raw_args}
        if not isinstance(raw_args, dict):
            raw_args = {"value": raw_args}
        args_dict = dict(raw_args)
        if fn_name in ("bash", "run_command"):
            args_dict["timeoutMs"] = (
                _m_ve_gemini_robin_tool_ledger._dsh_coerce_bash_timeout_ms(args_dict)
            )
        calls_out.append(
            {
                "id": f"call_{uuid.uuid4().hex[:24]}",
                "type": "function",
                "function": {
                    "name": fn_name,
                    "arguments": json.dumps(args_dict, ensure_ascii=False),
                },
            }
        )
    if found_invalid_names and invalid_names_out is not None:
        for bad_n in found_invalid_names:
            if bad_n not in invalid_names_out:
                invalid_names_out.append(bad_n)
    return calls_out if calls_out else None


class _AisBuildStreamDecoder:
    """Stateful incremental stream decoder for `StreamCodeAssistantOfflineGeneration`."""

    def __init__(self, declared_names: Iterable[str] = ()) -> None:
        self.declared_names: set[str] = {str(n) for n in declared_names if n}
        self._in_str = False
        self._esc = False
        self._depth = 0
        self._frame_buf: list[str] = []
        self._root_closed = False

        self.emitted: dict[int, dict[int, str]] = {}
        self.usage_by_step: dict[int, tuple[int, int, int]] = {}
        self.searched_steps: set[int] = set()
        self.searches: list[str] = []
        self.grounding: list[dict[str, str]] = []

        self.wrote_text = False
        self.last_step = -1
        self.step_finished = False
        self.called = False
        self.overran = False
        self.step_failed_after_call = False
        self.malformed = False
        self.invalid_tool_names: list[str] = []
        self.fallback_question_text: str = ""
        self.answered = False
        self.failed = False
        self.quota_exceeded = False
        self.error_message = ""

        self.held = ""
        self.block = False
        self.other = False
        self.info = ""

    @property
    def finished(self) -> bool:
        return bool(self.step_finished or self.answered or self.called or self.overran)

    @property
    def usage(self) -> dict[str, Any] | None:
        if not self.usage_by_step:
            return None
        total_in = 0
        total_out = 0
        total_cached = 0
        for unhit_in, out_tok, cached_tok in self.usage_by_step.values():
            total_in += unhit_in + cached_tok
            total_out += out_tok
            total_cached += cached_tok
        return {
            "prompt_tokens": total_in,
            "completion_tokens": total_out,
            "total_tokens": total_in + total_out,
            "prompt_tokens_details": {"cached_tokens": total_cached},
            "completion_tokens_details": {"reasoning_tokens": 0},
        }

    def reset_stream_framer(self) -> None:
        """Reset per-HTTP-stream JSON array framing state while preserving step/part deduplication across Reopen."""
        self._in_str = False
        self._esc = False
        self._depth = 0
        self._frame_buf = []
        self._root_closed = False

    def feed(self, chunk: str) -> list[dict[str, Any]]:
        """Feed raw UTF-8 stream text and return decoded events (`reasoning`, `text`, `tool_call`)."""
        events: list[dict[str, Any]] = []
        for ch in chunk:
            if self._depth >= 3:
                self._frame_buf.append(ch)
            if self._in_str:
                if self._esc:
                    self._esc = False
                elif ch == "\\":
                    self._esc = True
                elif ch == '"':
                    self._in_str = False
                continue
            if ch == '"':
                self._in_str = True
            elif ch == "[":
                self._depth += 1
                if self._depth == 3:
                    self._frame_buf = ["["]
            elif ch == "]":
                if self._depth == 3 and self._frame_buf:
                    raw_frame = "".join(self._frame_buf)
                    self._frame_buf = []
                    self._depth -= 1
                    events.extend(self._decode_message_str(raw_frame))
                else:
                    self._depth = max(0, self._depth - 1)
                    if self._depth == 0:
                        self._root_closed = True
        return events

    def flush(self) -> list[dict[str, Any]]:
        """Flush any buffered text or unclosed fenced call block at end of stream."""
        events: list[dict[str, Any]] = []
        if not self.declared_names:
            if self.held:
                txt = self.held
                self.held = ""
                events.append({"type": "text", "text": txt})
            return events
        if self.called:
            self.held = ""
            return events
        if self.block:
            events.extend(self._consume_call_block(self.held + "\n```"))
            self.held = ""
            self.block = False
            self.info = ""
            return events
        if self.held:
            txt = self.held
            self.held = ""
            self.other = False
            events.append({"type": "text", "text": txt})
        return events

    def _decode_message_str(self, raw_frame: str) -> list[dict[str, Any]]:
        norm = _m_ve_gemini_aistudio_common._ais_sparse_json_normalize(raw_frame)
        try:
            msg = json.loads(norm)
        except Exception:
            return []
        if not isinstance(msg, list):
            return []
        if len(msg) >= 2 and isinstance(msg[0], int) and isinstance(msg[1], str):
            return []
        steps = msg[2] if len(msg) > 2 and isinstance(msg[2], list) else None
        if not isinstance(steps, list) or not steps:
            return []
        out: list[dict[str, Any]] = []
        last_model_step_status = 0
        last_model_step_has_action = False
        last_model_step_num = -1
        for step in steps:
            if not isinstance(step, list):
                continue
            step_num = (
                int(step[11]) if len(step) > 11 and isinstance(step[11], int) else 0
            )
            step_status = (
                int(step[12]) if len(step) > 12 and isinstance(step[12], int) else 0
            )
            turns = step[0] if len(step) > 0 and isinstance(step[0], list) else []
            has_model_turn = any(
                isinstance(t, list) and len(t) >= 2 and str(t[1] or "") == "model"
                for t in turns
            )
            has_action = bool(len(step) > 9 and step[9] is not None)
            if has_model_turn or has_action:
                last_model_step_num = step_num
                last_model_step_status = step_status
                last_model_step_has_action = has_action
            out.extend(self._decode_step(step, step_num, step_status))
            if self.overran or self.failed:
                break
        if last_model_step_status == 2:
            self.step_finished = False
        elif not self.failed and last_model_step_status == 1:
            if self.block and self.last_step == last_model_step_num:
                out.extend(self.flush())
            if self.called:
                self.answered = True
                self.step_finished = True
            elif not last_model_step_has_action:
                self.step_finished = True
                if self.wrote_text and self.last_step == last_model_step_num:
                    self.answered = True
        return out

    def _decode_step(
        self, step: list[Any], step_num: int, step_status: int
    ) -> list[dict[str, Any]]:
        out: list[dict[str, Any]] = []
        # 1. Step usage (`step[15]`) whenever present
        if len(step) > 15 and isinstance(step[15], list) and step[15]:
            u_arr = step[15]
            try:
                unhit_in = (
                    int(str(u_arr[0] or "0"))
                    if len(u_arr) > 0 and u_arr[0] is not None
                    else 0
                )
                out_tok = (
                    int(str(u_arr[1] or "0"))
                    if len(u_arr) > 1 and u_arr[1] is not None
                    else 0
                )
                cached_tok = (
                    int(str(u_arr[2] or "0"))
                    if len(u_arr) > 2 and u_arr[2] is not None
                    else 0
                )
                if (
                    unhit_in
                    or out_tok
                    or cached_tok
                    or step_num not in self.usage_by_step
                ):
                    self.usage_by_step[step_num] = (unhit_in, out_tok, cached_tok)
            except (TypeError, ValueError):
                pass

        # 2. Step turns & parts (`step[0]`) — ALWAYS decode model turns BEFORE checking `step[5]`
        # so that a `function_calls` block arriving in the same snapshot as a trailing step failure
        # is never discarded!
        turns = step[0] if len(step) > 0 and isinstance(step[0], list) else []
        part_counter = 0
        for turn in turns:
            if not isinstance(turn, list) or len(turn) < 2:
                continue
            role = str(turn[1] or "")
            if role != "model":
                continue
            parts = turn[0] if isinstance(turn[0], list) else []
            for part in parts:
                if not isinstance(part, list):
                    continue
                p_idx = part_counter
                part_counter += 1
                txt = str(part[1]) if len(part) > 1 and isinstance(part[1], str) else ""
                if not txt:
                    continue
                step_map = self.emitted.setdefault(step_num, {})
                prev_txt = step_map.get(p_idx, "")
                if txt.startswith(prev_txt):
                    delta = txt[len(prev_txt) :]
                else:
                    delta = txt
                step_map[p_idx] = txt
                if not delta:
                    continue
                self.answered = False
                is_thought = len(part) > 12 and bool(part[12])
                if is_thought:
                    out.append({"type": "reasoning", "text": delta})
                else:
                    if (
                        self.wrote_text
                        and not prev_txt
                        and self.last_step != -1
                        and step_num != self.last_step
                    ):
                        delta = "\n\n" + delta
                    self.wrote_text = True
                    self.last_step = step_num
                    out.extend(self._feed_text_delta(delta))

        # 3. Server tool action (`step[9]`) and remote workspace file edits (`step[2]`) when `step_status == 1`
        if step_status == 1 and step_num not in self.searched_steps:
            has_file_mods = bool(
                len(step) > 2 and isinstance(step[2], list) and step[2]
            )
            has_server_action = bool(
                len(step) > 9 and isinstance(step[9], list) and step[9]
            )
            if has_file_mods or has_server_action:
                self.searched_steps.add(step_num)
            if has_file_mods and self.declared_names and not self.called:
                if "write_to_file" not in self.invalid_tool_names:
                    self.invalid_tool_names.append("write_to_file")
                self.malformed = True
                self.step_finished = True
            if has_server_action:
                action = step[9]
                handled_server_action = False
                # search_web (`action[18]`)
                if len(action) > 18 and isinstance(action[18], list) and action[18]:
                    handled_server_action = True
                    s_info = action[18]
                    q_str = (
                        str(s_info[0] or "").strip()
                        if len(s_info) > 0 and s_info[0]
                        else ""
                    )
                    sum_str = (
                        str(s_info[2] or "").strip()
                        if len(s_info) > 2 and s_info[2]
                        else ""
                    )
                    if q_str and sum_str:
                        self.searches.append(
                            f'search_web results for "{q_str}":\n{sum_str}'
                        )
                    if len(s_info) > 3 and isinstance(s_info[3], list):
                        for link_item in s_info[3]:
                            if isinstance(link_item, list) and len(link_item) >= 2:
                                self.grounding.append(
                                    {
                                        "title": str(link_item[0] or ""),
                                        "uri": str(link_item[1] or ""),
                                    }
                                )
                # ask_question (`action[21]`)
                if len(action) > 21 and isinstance(action[21], list) and action[21]:
                    handled_server_action = True
                    q_tool = action[21]
                    kv_list = (
                        q_tool[3]
                        if len(q_tool) > 3 and isinstance(q_tool[3], list)
                        else []
                    )
                    kv_map: dict[str, str] = {}
                    for kv in kv_list:
                        if (
                            isinstance(kv, list)
                            and len(kv) >= 2
                            and isinstance(kv[0], str)
                        ):
                            kv_map[kv[0]] = str(kv[1] or "")
                    tag_name = str(kv_map.get("tag") or "").strip()
                    if tag_name == "ask_question" and kv_map.get("questions"):
                        if self.block:
                            out.extend(self.flush())
                        if self.called:
                            self.answered = True
                            self.step_finished = True
                            return out
                        try:
                            q_parsed = json.loads(kv_map["questions"])
                        except Exception:
                            q_parsed = []
                        if isinstance(q_parsed, list):
                            q_lines: list[str] = []
                            for q_item in q_parsed:
                                if not isinstance(q_item, dict):
                                    continue
                                q_text = str(q_item.get("question") or "").strip()
                                if q_text == _AIS_BUILD_CALL_QUESTION:
                                    self.malformed = True
                                    self.answered = True
                                    self.step_finished = True
                                    return out
                                if q_text:
                                    opts = q_item.get("options")
                                    if isinstance(opts, list) and opts:
                                        opt_str = "\n".join(
                                            f"- {o.get('label') if isinstance(o, dict) else o!s}"
                                            for o in opts
                                            if o
                                        )
                                        q_lines.append(
                                            f"{q_text}\n{opt_str}"
                                            if opt_str
                                            else q_text
                                        )
                                    else:
                                        q_lines.append(q_text)
                            if self.malformed:
                                self.answered = True
                                self.step_finished = True
                                return out
                            if q_lines:
                                joined_q = "\n\n".join(q_lines)
                                if self.declared_names:
                                    if "ask_question" not in self.invalid_tool_names:
                                        self.invalid_tool_names.append("ask_question")
                                    self.fallback_question_text = joined_q
                                    self.malformed = True
                                    self.answered = True
                                    self.step_finished = True
                                    return out
                                if self.wrote_text:
                                    joined_q = "\n\n" + joined_q
                                self.wrote_text = True
                                self.last_step = step_num
                                self.answered = True
                                self.step_finished = True
                                out.append({"type": "text", "text": joined_q})
                    elif self.declared_names and not self.called:
                        bad_tag = tag_name or "workspace_ui_tool"
                        if bad_tag not in self.invalid_tool_names:
                            self.invalid_tool_names.append(bad_tag)
                        self.malformed = True
                        self.step_finished = True
                if (
                    not handled_server_action
                    and self.declared_names
                    and not self.called
                ):
                    if "workspace_tool" not in self.invalid_tool_names:
                        self.invalid_tool_names.append("workspace_tool")
                    self.malformed = True
                    self.step_finished = True

        # 4. Step failure check (`step[5]`)
        if len(step) > 5 and isinstance(step[5], list) and step[5]:
            if step_status == 3:
                return out
            if self.block:
                out.extend(self.flush())
            if not self.called and self.declared_names and self.held.strip():
                fallback_calls = _ais_build_parse_function_calls_json(
                    self.held,
                    any_name=False,
                    declared_names=self.declared_names,
                    require_args_key=True,
                )
                if fallback_calls:
                    self.called = True
                    self.malformed = False
                    self.held = ""
                    out.extend(
                        [
                            {"type": "tool_call", "tool_call": tc}
                            for tc in fallback_calls
                        ]
                    )
            if self.called:
                self.overran = True
                self.step_failed_after_call = True
                return out
            self.failed = True
            err_main = str(step[5][0] or "").strip()
            detail = (
                step[5][1] if len(step[5]) > 1 and isinstance(step[5][1], list) else []
            )
            detail_msg = (
                str(detail[0] or "").strip() if len(detail) > 0 and detail[0] else ""
            )
            is_quota = bool(
                (len(detail) > 3 and detail[3]) or (len(detail) > 4 and detail[4])
            )
            self.quota_exceeded = is_quota
            self.error_message = (
                detail_msg
                or err_main
                or (
                    "AI Studio Build quota exceeded"
                    if is_quota
                    else "AI Studio Build step failed"
                )
            )
            return out
        return out

    def _feed_text_delta(self, delta: str) -> list[dict[str, Any]]:
        if not self.declared_names:
            return [{"type": "text", "text": delta}]
        if self.called:
            if delta.strip():
                self.overran = True
            return []
        self.held += delta
        out: list[dict[str, Any]] = []
        while self.held and not self.called:
            if self.block:
                matches = list(_AIS_BUILD_CLOSING_FENCE_RE.finditer(self.held))
                if not matches:
                    break
                info_tag_cur = self.info or ""
                if info_tag_cur == "function_results":
                    m_first = matches[0]
                    self.held = self.held[m_first.end() :]
                    self.block = False
                    self.info = ""
                    continue
                consumed_match = False
                for m_cand in matches:
                    close_end_c = m_cand.end()
                    fence_end_c = (
                        m_cand.start()
                        + self.held[m_cand.start() : close_end_c].find("```")
                        + 3
                    )
                    block_str_c = self.held[:fence_end_c]
                    nl_c = block_str_c.find("\n")
                    body_c = block_str_c[nl_c + 1 :] if nl_c >= 0 else ""
                    if body_c.endswith("```"):
                        body_c = body_c[:-3].rstrip(" \t\r\n")
                    cand_calls = _ais_build_parse_function_calls_json(
                        body_c,
                        any_name=info_tag_cur
                        in (
                            "function_calls",
                            "function_call",
                            "tool_calls",
                            "tool_call",
                            "tool_code",
                        ),
                        declared_names=self.declared_names,
                        require_args_key=info_tag_cur in ("json", ""),
                    )
                    if cand_calls is not None:
                        self.held = self.held[close_end_c:]
                        self.block = False
                        out.extend(self._consume_call_block(block_str_c))
                        self.info = ""
                        consumed_match = True
                        break
                if consumed_match:
                    continue
                break
            if self.other:
                if self.held.startswith("```"):
                    nl_close = self.held.find("\n")
                    close_pos = 3 if nl_close < 0 else min(3, nl_close)
                    out.append({"type": "text", "text": self.held[:close_pos]})
                    self.held = self.held[close_pos:]
                    self.other = False
                    continue
                end_idx = self.held.find("\n```")
                if end_idx < 0:
                    m_tail = _AIS_BUILD_TRAILING_PARTIAL_FENCE_RE.search(self.held)
                    emit_end = m_tail.start() if m_tail is not None else len(self.held)
                    if emit_end > 0:
                        out.append({"type": "text", "text": self.held[:emit_end]})
                        self.held = self.held[emit_end:]
                    break
                close_pos = end_idx + 4
                out.append({"type": "text", "text": self.held[:close_pos]})
                self.held = self.held[close_pos:]
                self.other = False
                continue
            fence_idx = self.held.find("```")
            if fence_idx < 0:
                keep = 0
                if self.held.endswith("``"):
                    keep = 2
                elif self.held.endswith("`"):
                    keep = 1
                emit_len = len(self.held) - keep
                if emit_len > 0:
                    out.append({"type": "text", "text": self.held[:emit_len]})
                    self.held = self.held[emit_len:]
                break
            if fence_idx > 0:
                out.append({"type": "text", "text": self.held[:fence_idx]})
                self.held = self.held[fence_idx:]
            nl_idx = self.held.find("\n")
            if nl_idx < 0:
                break
            info_tag = self.held[3:nl_idx].strip().lower()
            if info_tag in _AIS_BUILD_FENCE_CANDIDATES:
                self.block = True
                self.info = info_tag
            else:
                self.other = True
                out.append({"type": "text", "text": self.held[: nl_idx + 1]})
                self.held = self.held[nl_idx + 1 :]
        return out

    def _consume_call_block(self, block_str: str) -> list[dict[str, Any]]:
        nl_idx = block_str.find("\n")
        if nl_idx < 0:
            return [{"type": "text", "text": block_str}]
        info_tag = (
            self.info if self.info is not None else block_str[3:nl_idx].strip().lower()
        )
        body_part = block_str[nl_idx + 1 :]
        if body_part.endswith("```"):
            body_part = body_part[:-3].rstrip(" \t\r\n")
        if info_tag == "function_results":
            return []
        is_explicit_call_fence = info_tag in (
            "function_calls",
            "function_call",
            "tool_calls",
            "tool_call",
            "tool_code",
        )
        require_args_key = info_tag in ("json", "")
        calls = _ais_build_parse_function_calls_json(
            body_part,
            any_name=is_explicit_call_fence,
            declared_names=self.declared_names,
            require_args_key=require_args_key,
            invalid_names_out=self.invalid_tool_names,
        )
        if calls:
            undeclared_in_calls = [
                str(((tc.get("function") or {}).get("name")) or "").strip()
                for tc in calls
                if self.declared_names
                and str(((tc.get("function") or {}).get("name")) or "").strip()
                not in self.declared_names
            ]
            if undeclared_in_calls:
                for u_name in undeclared_in_calls:
                    if u_name and u_name not in self.invalid_tool_names:
                        self.invalid_tool_names.append(u_name)
                self.malformed = True
                return []
            self.called = True
            self.malformed = False
            if self.held.strip():
                self.overran = True
            self.held = ""
            return [{"type": "tool_call", "tool_call": tc} for tc in calls]
        if is_explicit_call_fence or self.invalid_tool_names:
            self.malformed = True
            return []
        return [{"type": "text", "text": block_str}]


def _ais_merge_continued_usage(
    prev_usage: dict[str, Any] | None, cur_usage: dict[str, Any] | None
) -> dict[str, Any] | None:
    if cur_usage is None:
        return prev_usage
    if prev_usage is None:
        return dict(cur_usage)
    prev_comp = int(prev_usage.get("completion_tokens") or 0)
    cur_prompt = int(cur_usage.get("prompt_tokens") or 0)
    cur_comp = int(cur_usage.get("completion_tokens") or 0)
    cur_cached = int(
        (cur_usage.get("prompt_tokens_details") or {}).get("cached_tokens") or 0
    )
    merged_comp = prev_comp + cur_comp
    return {
        "prompt_tokens": cur_prompt,
        "completion_tokens": merged_comp,
        "total_tokens": cur_prompt + merged_comp,
        "prompt_tokens_details": {"cached_tokens": cur_cached},
        "completion_tokens_details": {"reasoning_tokens": 0},
    }


_AIS_AUTH_EXPIRED_MESSAGE = "认证失效, 需要重新登录 AI Studio"


def _ais_normalize_auth_error(
    err_msg: str, http_status: int = 0, err_code: str = ""
) -> tuple[str, int, bool]:
    """Normalize AI Studio auth/permission/account-switch errors into a clear user-facing prompt without raw 401/403 codes that trigger DSH's 'API 密钥无效' mapping."""
    raw = str(err_msg or "").strip()
    low = raw.lower()
    code_low = str(err_code or "").strip().lower()
    if "region not supported" in low or code_low == "region_not_supported":
        return raw, (http_status if http_status >= 400 else 403), False
    is_auth = bool(
        http_status in (401, 403)
        or code_low in ("auth_required", "unauthenticated", "permission_denied")
        or "http 401" in low
        or "http 403" in low
        or "the caller does not have permission" in low
        or "permission denied" in low
        or "permission_denied" in low
        or "unauthenticated" in low
        or "auth_required" in low
        or "authentication required" in low
        or "api key not valid" in low
        or "api_key_invalid" in low
        or "failed to list api keys" in low
        or "failed to initialize applet" in low
    )
    if is_auth:
        return _AIS_AUTH_EXPIRED_MESSAGE, 401, True
    eff_status = (
        429
        if ("429" in low or http_status == 429)
        else (http_status if http_status >= 400 else 502)
    )
    return raw, eff_status, False


async def _ais_bg_cancel_code_assistant(generation_id: str, applet_id: str) -> None:
    """Best-effort background cancellation for an unfinished Build generation step."""
    if not generation_id or not applet_id:
        return
    try:
        await require_port_hook("ais_browser_runtime")().call_rpc(
            url=_m_ve_gemini_aistudio_common.AISTUDIO_CANCEL_CODE_ASSISTANT_URL,
            body_wire=[generation_id, applet_id],
            proof_field=0,
            timeout_sec=10.0,
        )
    except Exception:
        pass


async def _ais_bg_cleanup_uninitialized_applet(applet_id: str) -> None:
    """Best-effort background deletion for an Applet that failed to initialize on Turn 1."""
    if not applet_id:
        return
    try:
        await _ais_build_delete_applet(applet_id)
    except Exception:
        pass


def _gemini_resolve_aistudio_turn_plan(
    messages: list[Any],
    *,
    body: dict[str, Any] | None = None,
    tools: list[Any] | None = None,
    session_id: str = "default",
    boot_key: str = "",
    full_key: str = "",
    query_text: str = "",
    prompt_context: str = "",
    stale_edit_retries: list[tuple[str, dict[str, Any]]] | None = None,
    ais_session: "_m_ve_gemini_aistudio_common._AisSessionState | _AisBuildSession | None" = None,
    transcript: _m_ve_gemini_robin_payload.GeminiTranscriptView | None = None,
) -> _m_ve_gemini_robin_actor.GeminiTurnPlan:
    """Resolve a unified `GeminiTurnPlan` for AI Studio (`Playground` and `Build` modes)."""
    view = transcript or _m_ve_gemini_robin_payload._gemini_parse_transcript(
        messages,
        body=body,
        tools=tools,
        backend="aistudio",
        ais_session=ais_session,
    )
    if view.is_uncompact_req:
        req_kind = _m_ve_gemini_common_models.TurnRequestKind.AUX_UNCOMPACT
    elif view.is_title_req:
        req_kind = _m_ve_gemini_common_models.TurnRequestKind.AUX_TITLE
    elif not view.is_compaction_req and view.is_post_turn_notice_only:
        req_kind = _m_ve_gemini_common_models.TurnRequestKind.SHORT_CIRCUIT_POST_NOTICE
    elif stale_edit_retries:
        req_kind = _m_ve_gemini_common_models.TurnRequestKind.SHORT_CIRCUIT_STALE_EDIT
    elif view.is_compaction_req:
        req_kind = _m_ve_gemini_common_models.TurnRequestKind.AUX_COMPACTION
    elif view.is_tool_continuation:
        req_kind = (
            _m_ve_gemini_common_models.TurnRequestKind.IN_FLIGHT_TOOL_CONTINUATION
        )
    else:
        req_kind = _m_ve_gemini_common_models.TurnRequestKind.NEW_CONVERSATION_TURN
    plan = _m_ve_gemini_robin_actor.GeminiTurnPlan(
        request_kind=req_kind,
        transcript=view,
        session_id=session_id,
        session_key=full_key or boot_key or session_id,
        boot_key=boot_key,
        full_key=full_key,
        has_remote_parent=bool(full_key),
        query_text=query_text,
        prompt_context=prompt_context,
        dsh_sandbox_mode=view.policy["sandbox_mode"],
        dsh_approval_policy=view.policy["approval_policy"],
        connected_folders=_m_ve_gemini_common_store._robin_extract_connected_folders(
            messages, body
        ),
    )
    if isinstance(body, dict):
        body["_ve_turn_plan"] = plan
        body["_ve_request_kind"] = req_kind
    return plan


_AIS_BUILD_WORKSPACE_TOOLS: tuple[str, ...] = (
    "run_command",
    "manage_task",
    "schedule",
    "write_to_file",
    "replace_file_content",
    "multi_replace_file_content",
    "view_file",
    "delete_file",
    "list_dir",
    "delete_dir",
    "move",
    "compile_applet",
    "lint_applet",
    "install_applet_dependencies",
    "install_applet_package",
    "restart_dev_server",
    "ask_question",
    "show_aistudio_ui",
    "set_up_firebase",
    "deploy_firebase",
    "rpc_action",
    "generate_image",
    "set_up_oauth",
    "remove_oauth",
    "search_web",
)

_AIS_BUILD_CALL_QUESTION = "Run these function calls and send me their results."

_AIS_BUILD_TURN_TOKEN_LIMIT = 24576

_AIS_BUILD_FENCE_CANDIDATES: frozenset[str] = frozenset(
    {
        "function_calls",
        "function_results",
        "function_call",
        "tool_calls",
        "tool_call",
        "tool_code",
        "json",
        "",
    }
)

from __future__ import annotations

from pathlib import Path
import json
import os
import secrets
import threading
import time

VOICE_EDGE_BROWSER_STATE_PATH = Path(
    os.path.realpath(
        os.path.expanduser(
            os.getenv(
                "VOICE_EDGE_BROWSER_STATE_PATH",
                "~/.voice-edge/browser-provider-state.json",
            )
        )
    )
)

# Authentication precedence is intentionally frozen at process startup.
# Changing the environment after import does not alter the active policy.
VOICE_EDGE_BROWSER_AUTH_ENV_PRIORITY = os.getenv(
    "VOICE_EDGE_BROWSER_AUTH_ENV_PRIORITY", "0"
).strip().lower() in {"1", "true", "yes", "on"}

_BROWSER_STATE_LOCK = threading.RLock()


def _env_flag(name: str, default: bool) -> bool:
    raw = os.getenv(name, "1" if default else "0").strip().lower()
    return raw in {"1", "true", "yes", "on"}


# Restore the last browser conversation after a service restart by default.
# This controls automatic selection only; persisted mode metadata remains
# available for validating an explicitly supplied DeepSeek conversation_id.
VOICE_EDGE_RESTORE_LAST_CONVERSATION = _env_flag(
    "VOICE_EDGE_RESTORE_LAST_CONVERSATION", True
)

# When enabled, conversation IDs and mode mappings stay in memory only.
# Authentication state remains persistent and is unaffected by this switch.
VOICE_EDGE_DISABLE_CONVERSATION_PERSISTENCE = _env_flag(
    "VOICE_EDGE_DISABLE_CONVERSATION_PERSISTENCE", False
)


def _browser_state_empty() -> dict:
    return {
        "version": 1,
        "updated_at": 0.0,
        "providers": {
            name: {"auth": {}, "conversation": {}}
            for name in ("deepseek", "qwen", "doubao", "m365")
        },
    }


def _browser_state_read_unlocked() -> dict:
    try:
        value = json.loads(VOICE_EDGE_BROWSER_STATE_PATH.read_text("utf-8"))
    except (FileNotFoundError, json.JSONDecodeError, OSError):
        return _browser_state_empty()
    if not isinstance(value, dict):
        return _browser_state_empty()
    providers = value.setdefault("providers", {})
    for name in ("deepseek", "qwen", "doubao", "m365"):
        provider = providers.setdefault(name, {})
        provider.setdefault("auth", {})
        provider.setdefault("conversation", {})
    return value


def _browser_state_read() -> dict:
    with _BROWSER_STATE_LOCK:
        return _browser_state_read_unlocked()


def _browser_state_write_unlocked(value: dict) -> None:
    path = VOICE_EDGE_BROWSER_STATE_PATH
    try:
        path.parent.mkdir(parents=True, exist_ok=False, mode=0o700)
    except FileExistsError:
        pass
    value["version"] = 1
    value["updated_at"] = time.time()
    payload = json.dumps(value, ensure_ascii=False, indent=2).encode("utf-8")
    temp = path.with_name(f".{path.name}.{os.getpid()}.{secrets.token_hex(4)}.tmp")
    try:
        with open(temp, "wb") as handle:
            handle.write(payload)
            handle.flush()
            os.fsync(handle.fileno())
        os.chmod(temp, 0o600)
        os.replace(temp, path)
    finally:
        try:
            temp.unlink()
        except FileNotFoundError:
            pass


def _browser_state_update(provider: str, section: str, values: dict) -> None:
    if section == "conversation" and VOICE_EDGE_DISABLE_CONVERSATION_PERSISTENCE:
        return
    with _BROWSER_STATE_LOCK:
        state = _browser_state_read_unlocked()
        target = state["providers"][provider].setdefault(section, {})
        target.update(dict(values or {}))
        _browser_state_write_unlocked(state)


def _browser_state_remove_conversation_values(
    provider: str, keys: tuple[str, ...]
) -> None:
    if VOICE_EDGE_DISABLE_CONVERSATION_PERSISTENCE:
        return
    with _BROWSER_STATE_LOCK:
        state = _browser_state_read_unlocked()
        target = state["providers"][provider].setdefault("conversation", {})
        for key in keys:
            target.pop(key, None)
        _browser_state_write_unlocked(state)


def _browser_error_is_stale_conversation(
    provider: str, status: int, message: str
) -> bool:
    status = int(status or 0)
    text = str(message or "").lower()
    # Only explicit not-found/invalid-session signals qualify. Authentication,
    # throttling, network failures and generic server errors must never create
    # a replacement conversation.
    if status in {404, 410}:
        return True
    provider_markers = {
        "qwen": (
            "chat not found",
            "conversation not found",
            "invalid chat_id",
            "chat has been deleted",
        ),
        "deepseek": (
            "session not found",
            "conversation not found",
            "invalid session",
            "chat has been deleted",
        ),
        "doubao": (
            "conversation not found",
            "conversation deleted",
            "invalid conversation",
            "conversation_id not exist",
        ),
    }
    return any(marker in text for marker in provider_markers.get(provider, ()))


def _browser_nav_landed_on_root(actual_path: str) -> bool:
    """Return whether an SPA navigation to a specific conversation URL was
    bounced back to the site root.

    All browser providers signal a deleted/invalid conversation the same
    way: the specific conversation route is redirected to the bare root,
    often with a transient, UI-dependent toast (e.g. "该对话不存在" /
    "此对话已删除。3 秒后将重定向到首页。"). The toast text must never be
    pattern-matched; the redirect to root is the reliable,
    language-independent stale signal.

    Note: this helper recognizes the Qwen/DeepSeek root ('/'). Doubao's
    new-chat root is '/chat' and is handled by its own navigation guard.
    """
    path = str(actual_path or "").strip().rstrip("/")
    return path in {"", "/"}


def _browser_persisted_conversation(provider: str) -> dict:
    """Read persisted conversation metadata without auto-restore policy."""
    if VOICE_EDGE_DISABLE_CONVERSATION_PERSISTENCE:
        return {}
    state = _browser_state_read()
    value = state["providers"][provider].get("conversation", {})
    return dict(value) if isinstance(value, dict) else {}

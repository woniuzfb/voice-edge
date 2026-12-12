from __future__ import annotations

from pathlib import Path
import os


# =============================================================================
# Layer 3: SQLite Store (_GeminiDshStore), Session Identity & Prompt Alignment
# =============================================================================
def _gemini_state_db_path() -> Path:
    raw = os.getenv(
        "VE_GEMINI_STATE_DB", "~/.voice-edge/gemini_dsh_state.sqlite3"
    ).strip()
    return Path(raw or "~/.voice-edge/gemini_dsh_state.sqlite3").expanduser()

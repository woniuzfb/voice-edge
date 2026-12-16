from __future__ import annotations

from pathlib import Path
import tempfile

from ve.testing.registry import selftest
import ve.protocol.browser_state_store as _m_ve_protocol_browser_state_store
from ve.core.config import (
    BROWSER_MODEL_ALIASES,
    BROWSER_MODEL_METADATA,
    DEEPSEEK_BROWSER_MODEL_TYPES,
    LLM_MODEL_ALIASES,
    LLM_MODEL_BACKENDS,
)
from ve.gateway.routes.models_debug import _validated_browser_model_metadata
from ve.protocol.browser_state_store import (
    _browser_persisted_conversation,
    _browser_state_remove_conversation_values,
    _browser_state_update,
)


@selftest(domain="protocol.browser_state_store", inline=True)
def test_browser_model_metadata_is_defined_and_consistent():
    assert not (BROWSER_MODEL_ALIASES & set(LLM_MODEL_ALIASES))
    assert not (BROWSER_MODEL_ALIASES & set(LLM_MODEL_BACKENDS))
    assert {
        "LLM:doubao",
        "LLM:qwen",
        *DEEPSEEK_BROWSER_MODEL_TYPES,
    } <= BROWSER_MODEL_ALIASES
    assert set(BROWSER_MODEL_METADATA) == set(BROWSER_MODEL_ALIASES)
    assert "doubao" not in BROWSER_MODEL_ALIASES
    assert "doubao-pro" not in BROWSER_MODEL_ALIASES
    assert "deepseek" not in BROWSER_MODEL_ALIASES

    metadata = _validated_browser_model_metadata()
    assert set(metadata) == set(BROWSER_MODEL_ALIASES)
    assert metadata["LLM:doubao"] == {
        "owned_by": "doubao-browser",
        "root": "doubao-web",
        "capabilities": ["chat"],
        "supports_tools": False,
        "relay_prompt": False,
    }
    assert metadata["LLM:qwen"] == {
        "owned_by": "qwen-browser",
        "root": "qwen3.6-plus-web",
        "capabilities": ["chat"],
        "supports_tools": False,
        "relay_prompt": False,
    }
    assert metadata["LLM:deepseek"]["supports_tools"] is True
    assert "reasoning" in metadata["LLM:deepseek"]["capabilities"]
    assert "search" in metadata["LLM:deepseek"]["capabilities"]
    assert "vision" in metadata["LLM:deepseek-vision"]["capabilities"]
    assert "files" not in metadata["LLM:deepseek-expert"]["capabilities"]


@selftest(domain="protocol.browser_state_store", inline=True)
def test_browser_state_remove_conversation_values():
    pass
    old_path = _m_ve_protocol_browser_state_store.VOICE_EDGE_BROWSER_STATE_PATH
    with tempfile.TemporaryDirectory() as directory:
        _m_ve_protocol_browser_state_store.VOICE_EDGE_BROWSER_STATE_PATH = (
            Path(directory) / "state.json"
        )
        try:
            _browser_state_update(
                "qwen", "conversation", {"conversation_id": "gone", "keep": "yes"}
            )
            _browser_state_remove_conversation_values("qwen", ("conversation_id",))
            value = _browser_persisted_conversation("qwen")
            assert "conversation_id" not in value
            assert value["keep"] == "yes"
        finally:
            _m_ve_protocol_browser_state_store.VOICE_EDGE_BROWSER_STATE_PATH = old_path

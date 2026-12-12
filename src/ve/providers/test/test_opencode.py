from __future__ import annotations
from ve.providers.opencode import _rebuild_opencode_derived_catalogs
from ve.providers.opencode import _initialize_opencode_catalog
from ve.providers.opencode import OPENCODE_MODELS

import json
import logging
import shutil
import tempfile

from ve.testing.registry import selftest
from ve.core.config import (
    OPENCODE_GO_ENDPOINT,
    OPENCODE_PROTOCOL_CHAT,
    OPENCODE_PROTOCOL_GOOGLE,
    OPENCODE_PROTOCOL_MESSAGES,
    OPENCODE_PROTOCOL_RESPONSES,
    OPENCODE_PROTOCOL_SYSTEMONE,
    OPENCODE_ZEN_ENDPOINT,
    _clean_opencode_remote_entry,
    _http_log,
    _infer_opencode_protocol,
    _parse_opencode_doc_protocols,
)


@selftest(domain="providers.opencode", inline=True)
def test_opencode_catalog_protocol_resolution():
    en_html = """
    <table>
      <tr><th>Model</th><th>Model ID</th><th>Endpoint</th><th>AI SDK Package</th></tr>
      <tr><td>Claude Sonnet 5</td><td>claude-sonnet-5</td><td>https://opencode.ai/inference/anthropic/v1/messages</td><td>@ai-sdk/anthropic</td></tr>
      <tr><td>GPT 6 Sol</td><td>gpt-6-sol</td><td>https://opencode.ai/inference/openai/v1/responses</td><td>@ai-sdk/openai</td></tr>
      <tr><td>DeepSeek Flash</td><td>deepseek-v4.1-flash</td><td>https://opencode.ai/inference/openai/v1/chat/completions</td><td>@ai-sdk/openai-compatible</td></tr>
      <tr><td>Gemini Argon</td><td>gemini-4-argon</td><td>https://opencode.ai/inference/google/v1beta/models/gemini-4-argon:streamGenerateContent</td><td>@ai-sdk/google</td></tr>
    </table>
    """
    en_map = _parse_opencode_doc_protocols(en_html)
    assert en_map.get("claude-sonnet-5") == OPENCODE_PROTOCOL_MESSAGES
    assert en_map.get("gpt-6-sol") == OPENCODE_PROTOCOL_RESPONSES
    assert en_map.get("deepseek-v4.1-flash") == OPENCODE_PROTOCOL_CHAT
    assert en_map.get("gemini-4-argon") == OPENCODE_PROTOCOL_GOOGLE

    zh_html = """
    <table>
      <tr><th>模型名称</th><th>模型 ID</th><th>端点</th></tr>
      <tr><td>Jev</td><td>jev-1.13</td><td>https://opencode.ai/zen/v1/systemone</td></tr>
      <tr><td>Claude</td><td>claude-opus-5</td><td>https://opencode.ai/zen/v1/messages</td></tr>
    </table>
    """
    zh_map = _parse_opencode_doc_protocols(zh_html)
    assert zh_map.get("jev-1.13") == OPENCODE_PROTOCOL_SYSTEMONE
    assert zh_map.get("claude-opus-5") == OPENCODE_PROTOCOL_MESSAGES

    assert _infer_opencode_protocol("claude-sonnet-5-5") == OPENCODE_PROTOCOL_MESSAGES
    assert _infer_opencode_protocol("gemini-4-argon") == OPENCODE_PROTOCOL_GOOGLE
    assert _infer_opencode_protocol("gpt-6-luna") == OPENCODE_PROTOCOL_RESPONSES
    assert _infer_opencode_protocol("grok-4.7") == OPENCODE_PROTOCOL_RESPONSES
    assert _infer_opencode_protocol("jev-1.14") == OPENCODE_PROTOCOL_SYSTEMONE
    assert (
        _infer_opencode_protocol("deepseek-v4.1-flash-free") == OPENCODE_PROTOCOL_CHAT
    )
    assert (
        _infer_opencode_protocol("qwen3.8-flash", OPENCODE_ZEN_ENDPOINT)
        == OPENCODE_PROTOCOL_MESSAGES
    )
    assert (
        _infer_opencode_protocol("qwen3.8-max", OPENCODE_GO_ENDPOINT)
        == OPENCODE_PROTOCOL_MESSAGES
    )
    assert (
        _infer_opencode_protocol("minimax-m3", OPENCODE_GO_ENDPOINT)
        == OPENCODE_PROTOCOL_MESSAGES
    )
    assert (
        _infer_opencode_protocol("minimax-m3.1-flash", OPENCODE_GO_ENDPOINT)
        == OPENCODE_PROTOCOL_CHAT
    )
    assert _infer_opencode_protocol("test") is None

    # Verify inferred flag round-tripping through remote entry sanitization
    inferred_entry = _clean_opencode_remote_entry(
        "zen/custom-agent",
        {"protocol": OPENCODE_PROTOCOL_CHAT, "inferred": True},
    )
    assert inferred_entry is not None
    assert inferred_entry.get("inferred") is True

    # Drive real _initialize_opencode_catalog execution path to verify protocol
    # hierarchy (doc > baseline > confirmed cache > inferred), "test" skipping,
    # and warning emission when a remote model relies on inferred protocol.
    import urllib.request

    class _CaptureHandler(logging.Handler):
        def __init__(self):
            super().__init__()
            self.warnings: list[str] = []

        def emit(self, record: logging.LogRecord):
            if record.levelno >= logging.WARNING:
                self.warnings.append(record.getMessage())

    class _FakeHttpResponse:
        def __init__(self, payload: bytes):
            self._payload = payload

        def read(self) -> bytes:
            return self._payload

        def __enter__(self):
            return self

        def __exit__(self, exc_type, exc, tb):
            return False

    fake_zen_models = json.dumps(
        {
            "data": [
                {"id": "claude-sonnet-5"},
                {"id": "future-agent-free"},
                {"id": "test"},
            ]
        }
    ).encode("utf-8")
    fake_go_models = json.dumps(
        {
            "data": [
                {"id": "minimax-m3"},
                {"id": "minimax-m3.1-flash"},
            ]
        }
    ).encode("utf-8")

    def _fake_urlopen(req, timeout=None):
        url = req.full_url if hasattr(req, "full_url") else str(req)
        if url.endswith("/zen/v1/models"):
            return _FakeHttpResponse(fake_zen_models)
        if url.endswith("/zen/go/v1/models"):
            return _FakeHttpResponse(fake_go_models)
        if "/docs/zh-cn/zen/" in url:
            return _FakeHttpResponse(en_html.encode("utf-8"))
        return _FakeHttpResponse(b"")

    orig_urlopen = urllib.request.urlopen
    orig_gettempdir = tempfile.gettempdir
    orig_models = {k: dict(v) for k, v in OPENCODE_MODELS.items()}
    tmp_dir = tempfile.mkdtemp(prefix="ve_opencode_test_")
    handler = _CaptureHandler()
    _http_log.addHandler(handler)
    try:
        urllib.request.urlopen = _fake_urlopen
        tempfile.gettempdir = lambda: tmp_dir
        _initialize_opencode_catalog(timeout=1.0)

        assert OPENCODE_MODELS.get("zen/claude-sonnet-5") == {
            "protocol": OPENCODE_PROTOCOL_MESSAGES
        }
        assert OPENCODE_MODELS.get("zen/future-agent-free") == {
            "protocol": OPENCODE_PROTOCOL_CHAT,
            "inferred": True,
        }
        assert "zen/test" not in OPENCODE_MODELS
        assert OPENCODE_MODELS.get("go/minimax-m3") == {
            "protocol": OPENCODE_PROTOCOL_MESSAGES
        }
        assert OPENCODE_MODELS.get("go/minimax-m3.1-flash") == {
            "protocol": OPENCODE_PROTOCOL_CHAT
        }
        assert any(
            "zen/future-agent-free protocol unspecified; inferred chat" in w
            for w in handler.warnings
        )
        assert not any("zen/test" in w for w in handler.warnings)
    finally:
        urllib.request.urlopen = orig_urlopen
        tempfile.gettempdir = orig_gettempdir
        _http_log.removeHandler(handler)
        OPENCODE_MODELS.clear()
        OPENCODE_MODELS.update(orig_models)
        _rebuild_opencode_derived_catalogs()
        shutil.rmtree(tmp_dir, ignore_errors=True)

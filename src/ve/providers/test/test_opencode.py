from __future__ import annotations
from ve.providers.opencode import (
    OPENCODE_MODELS,
    OpenCodeModelSpec,
    _initialize_opencode_catalog,
    _opencode_anthropic_payload,
    _opencode_chat_payload,
    _opencode_google_payload,
    _opencode_responses_payload,
    _rebuild_opencode_derived_catalogs,
)
from ve.providers.openrouter import _openrouter_request_payload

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


@selftest(domain="providers.opencode", inline=True)
def test_openrouter_and_opencode_reasoning_effort_mapping():
    msgs = [{"role": "user", "content": "hello"}]

    # --- OpenRouter ---
    or_off = _openrouter_request_payload(
        {
            "model": "openrouter:openai/gpt-5",
            "reasoning_effort": "OFF",
            "reasoning": {"effort": "high"},
        },
        msgs,
        stream=True,
    )
    assert "reasoning_effort" not in or_off
    assert or_off["reasoning"] == {"effort": "none"}

    or_merge = _openrouter_request_payload(
        {
            "model": "openrouter:openai/gpt-5",
            "reasoning_effort": "high",
            "reasoning": {"exclude": True, "effort": "low"},
        },
        msgs,
        stream=True,
    )
    assert "reasoning_effort" not in or_merge
    assert or_merge["reasoning"] == {"exclude": True, "effort": "high"}

    or_max = _openrouter_request_payload(
        {"model": "openrouter:openai/gpt-5", "reasoning_effort": "max"},
        msgs,
        stream=False,
    )
    assert "reasoning_effort" not in or_max
    assert or_max["reasoning"] == {"effort": "xhigh"}

    or_med = _openrouter_request_payload(
        {"model": "openrouter:openai/gpt-5", "reasoning_effort": "medium"},
        None,  # /v1/completions path
        stream=False,
    )
    assert "reasoning_effort" not in or_med
    assert "messages" not in or_med
    assert or_med["reasoning"] == {"effort": "medium"}

    or_invalid = _openrouter_request_payload(
        {
            "model": "openrouter:openai/gpt-5",
            "reasoning_effort": "bogus",
            "reasoning": {"effort": "low"},
        },
        None,
        stream=False,
    )
    assert "reasoning_effort" not in or_invalid
    assert or_invalid["reasoning"] == {"effort": "low"}

    or_omitted = _openrouter_request_payload(
        {"model": "openrouter:openai/gpt-5", "reasoning": {"effort": "low"}},
        msgs,
        stream=False,
    )
    assert or_omitted["reasoning"] == {"effort": "low"}

    # --- OpenCode Chat ---
    chat_spec = OpenCodeModelSpec(
        public_id="opencode:zen/deepseek-v4",
        endpoint=OPENCODE_ZEN_ENDPOINT,
        upstream_id="deepseek-v4",
        protocol=OPENCODE_PROTOCOL_CHAT,
    )
    assert (
        _opencode_chat_payload(chat_spec, {"reasoning_effort": "OFF"}, msgs, False)[
            "reasoning_effort"
        ]
        == "none"
    )
    assert (
        _opencode_chat_payload(chat_spec, {"reasoning_effort": "max"}, msgs, False)[
            "reasoning_effort"
        ]
        == "xhigh"
    )
    assert (
        _opencode_chat_payload(chat_spec, {"reasoning_effort": " High "}, msgs, False)[
            "reasoning_effort"
        ]
        == "high"
    )
    assert "reasoning_effort" not in _opencode_chat_payload(
        chat_spec, {"reasoning_effort": "   "}, msgs, False
    )

    # --- OpenCode Responses ---
    resp_spec = OpenCodeModelSpec(
        public_id="opencode:zen/gpt-6",
        endpoint=OPENCODE_ZEN_ENDPOINT,
        upstream_id="gpt-6",
        protocol=OPENCODE_PROTOCOL_RESPONSES,
    )
    resp_off = _opencode_responses_payload(
        resp_spec,
        {"reasoning_effort": "off", "reasoning": {"effort": "high"}},
        msgs,
        False,
    )
    assert resp_off["reasoning"] == {"effort": "none"}
    resp_max = _opencode_responses_payload(
        resp_spec, {"reasoning_effort": "max"}, msgs, False
    )
    assert resp_max["reasoning"] == {"effort": "xhigh"}
    resp_merge = _opencode_responses_payload(
        resp_spec,
        {
            "reasoning_effort": "medium",
            "reasoning": {"summary": "auto", "effort": "low"},
        },
        msgs,
        False,
    )
    assert resp_merge["reasoning"] == {"summary": "auto", "effort": "medium"}
    resp_passthrough = _opencode_responses_payload(
        resp_spec, {"reasoning": {"effort": "low", "summary": "auto"}}, msgs, False
    )
    assert resp_passthrough["reasoning"] == {"effort": "low", "summary": "auto"}

    # --- OpenCode Anthropic Messages ---
    anth_spec = OpenCodeModelSpec(
        public_id="opencode:zen/claude-sonnet-5",
        endpoint=OPENCODE_ZEN_ENDPOINT,
        upstream_id="claude-sonnet-5",
        protocol=OPENCODE_PROTOCOL_MESSAGES,
    )
    anth_off = _opencode_anthropic_payload(
        anth_spec,
        {"reasoning_effort": "none", "temperature": 0.5, "top_p": 0.9},
        msgs,
        False,
    )
    assert anth_off["thinking"] == {"type": "disabled"}
    assert anth_off["temperature"] == 0.5
    assert anth_off["top_p"] == 0.9

    anth_high = _opencode_anthropic_payload(
        anth_spec,
        {
            "reasoning_effort": "high",
            "max_tokens": 20000,
            "temperature": 0.7,
            "top_p": 0.9,
        },
        msgs,
        False,
    )
    assert anth_high["thinking"] == {"type": "enabled", "budget_tokens": 16384}
    assert "temperature" not in anth_high
    assert "top_p" not in anth_high

    anth_small = _opencode_anthropic_payload(
        anth_spec,
        {
            "reasoning_effort": "high",
            "max_tokens": 512,
            "temperature": 1.0,
            "top_p": 0.8,
        },
        msgs,
        False,
    )
    assert anth_small["max_tokens"] == 2048
    assert anth_small["thinking"] == {"type": "enabled", "budget_tokens": 1024}
    assert anth_small["temperature"] == 1.0
    assert "top_p" not in anth_small

    anth_passthrough = _opencode_anthropic_payload(
        anth_spec,
        {
            "thinking": {"type": "enabled", "budget_tokens": 4096},
            "temperature": 0.3,
            "top_p": 0.9,
        },
        msgs,
        False,
    )
    assert anth_passthrough["thinking"] == {"type": "enabled", "budget_tokens": 4096}
    assert "temperature" not in anth_passthrough
    assert "top_p" not in anth_passthrough

    # --- OpenCode Google ---
    goog_spec = OpenCodeModelSpec(
        public_id="opencode:zen/gemini-4-argon",
        endpoint=OPENCODE_ZEN_ENDPOINT,
        upstream_id="gemini-4-argon",
        protocol=OPENCODE_PROTOCOL_GOOGLE,
    )
    goog_off = _opencode_google_payload(
        goog_spec, {"reasoning_effort": "off"}, msgs, False
    )
    assert goog_off["generationConfig"]["thinkingConfig"] == {"thinkingBudget": 0}
    goog_med = _opencode_google_payload(
        goog_spec, {"reasoning_effort": "medium"}, msgs, False
    )
    assert goog_med["generationConfig"]["thinkingConfig"] == {
        "thinkingLevel": "MEDIUM",
        "includeThoughts": True,
    }
    goog_max = _opencode_google_payload(
        goog_spec, {"reasoning_effort": "max"}, msgs, False
    )
    assert goog_max["generationConfig"]["thinkingConfig"] == {
        "thinkingLevel": "HIGH",
        "includeThoughts": True,
    }
    goog_omitted = _opencode_google_payload(goog_spec, {}, msgs, False)
    assert "thinkingConfig" not in goog_omitted.get("generationConfig", {})

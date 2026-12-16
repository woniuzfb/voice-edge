from __future__ import annotations

import asyncio
import json

from ve.testing.registry import selftest
from ve.core.paths import _ve_patch_global
import ve.gateway.routes.chat as _m_ve_gateway_routes_chat
from ve.local_llm.vlm_engine import _get_job_thinking_options
from ve.protocol.sse import _resolve_chat_completion_max_tokens


@selftest(domain="gateway.routes.chat", inline=True)
def test_chat_max_completion_tokens_precedence_and_validation():
    assert _resolve_chat_completion_max_tokens({}) == 500
    assert _resolve_chat_completion_max_tokens({"max_tokens": 700}) == 700
    assert (
        _resolve_chat_completion_max_tokens(
            {"max_tokens": 700, "max_completion_tokens": 900}
        )
        == 900
    )
    assert (
        _resolve_chat_completion_max_tokens(
            {"max_tokens": 700, "max_completion_tokens": None}
        )
        == 700
    )

    for invalid in (0, -1, "not-an-integer"):
        try:
            _resolve_chat_completion_max_tokens({"max_completion_tokens": invalid})
        except ValueError:
            pass
        else:
            raise AssertionError("invalid max_completion_tokens value was accepted")

    # max_output_tokens belongs to /v1/responses and is not a Chat
    # Completions alias. Until that endpoint exists, it must not affect this
    # route's output budget.
    assert _resolve_chat_completion_max_tokens({"max_output_tokens": 1234}) == 500


@selftest(domain="gateway.routes.chat", inline=True)
def test_chat_api_reasoning_effort_validation_and_local_mlx_options():
    class _FakeRequest:
        def __init__(self, payload: dict[str, object]) -> None:
            self._payload = payload

        async def json(self) -> dict[str, object]:
            return dict(self._payload)

    async def scenario() -> None:
        # Invalid reasoning_effort types and unknown values must fail closed with HTTP 400
        for bad_value in (True, False, 123, ["high"], {"effort": "high"}, "ultra"):
            req = _FakeRequest(
                {
                    "model": "qwen3.5",
                    "messages": [{"role": "user", "content": "hi"}],
                    "reasoning_effort": bad_value,
                }
            )
            resp = await _m_ve_gateway_routes_chat.chat_api(req)
            assert resp.status_code == 400
            err_body = json.loads(bytes(resp.body).decode("utf-8"))
            assert "error" in err_body

        # Verify chat_api derives enable_thinking and thinking_budget before
        # apply_thinking_policy_to_messages and local worker dispatch.
        # 1) reasoning_effort="high" without enable_thinking enables thinking
        #    and does NOT inject disable-thinking instruction into system prompt.
        resp_high = await _m_ve_gateway_routes_chat.chat_api(
            _FakeRequest(
                {
                    "model": "qwen3.5",
                    "messages": [{"role": "user", "content": "solve this"}],
                    "reasoning_effort": "HIGH",
                }
            )
        )
        assert resp_high.status_code == 200
        job_high = captured_jobs[-1]
        assert job_high["enable_thinking"] is True
        assert job_high["thinking_budget"] is None
        msgs_high = job_high["messages"]
        assert isinstance(msgs_high, list)
        assert not any(
            isinstance(m, dict)
            and m.get("role") == "system"
            and "Do not expose internal reasoning" in str(m.get("content") or "")
            for m in msgs_high
        )

        # 2) reasoning_effort="high" with explicit positive thinking_budget preserves it.
        resp_budget = await _m_ve_gateway_routes_chat.chat_api(
            _FakeRequest(
                {
                    "model": "qwen3.5",
                    "messages": [{"role": "user", "content": "solve this"}],
                    "reasoning_effort": "high",
                    "thinking_budget": 2048,
                }
            )
        )
        assert resp_budget.status_code == 200
        job_budget = captured_jobs[-1]
        assert job_budget["enable_thinking"] is True
        assert job_budget["thinking_budget"] == 2048

        # 3) reasoning_effort="off" overrides enable_thinking=True and zeroes budget.
        resp_off = await _m_ve_gateway_routes_chat.chat_api(
            _FakeRequest(
                {
                    "model": "qwen3.5",
                    "messages": [{"role": "user", "content": "hi"}],
                    "enable_thinking": True,
                    "thinking_budget": 2048,
                    "reasoning_effort": "off",
                }
            )
        )
        assert resp_off.status_code == 200
        job_off = captured_jobs[-1]
        assert job_off["enable_thinking"] is False
        assert job_off["thinking_budget"] == 0

        # 4) Omitted reasoning_effort preserves existing enable_thinking=True behavior.
        resp_legacy = await _m_ve_gateway_routes_chat.chat_api(
            _FakeRequest(
                {
                    "model": "qwen3.5",
                    "messages": [{"role": "user", "content": "hi"}],
                    "enable_thinking": True,
                }
            )
        )
        assert resp_legacy.status_code == 200
        job_legacy = captured_jobs[-1]
        assert job_legacy["enable_thinking"] is True
        assert job_legacy["thinking_budget"] is None

        # 5) Browser policy_enable_thinking: LLM:qwen omitted & Browser thinking={"type":"enabled"}
        #    must NOT inject disable-thinking instruction; explicit reasoning_effort="off" DOES.
        resp_qwen_default = await _m_ve_gateway_routes_chat.chat_api(
            _FakeRequest(
                {
                    "model": "LLM:qwen",
                    "messages": [{"role": "user", "content": "hi"}],
                }
            )
        )
        assert resp_qwen_default.status_code == 200
        qwen_default_msgs = captured_browser_msgs[-1]
        assert not any(
            isinstance(m, dict)
            and m.get("role") == "system"
            and "Do not expose internal reasoning" in str(m.get("content") or "")
            for m in qwen_default_msgs
        )

        resp_ds_thinking = await _m_ve_gateway_routes_chat.chat_api(
            _FakeRequest(
                {
                    "model": "LLM:deepseek",
                    "messages": [{"role": "user", "content": "hi"}],
                    "thinking": {"type": "enabled"},
                }
            )
        )
        assert resp_ds_thinking.status_code == 200
        ds_thinking_msgs = captured_browser_msgs[-1]
        assert not any(
            isinstance(m, dict)
            and m.get("role") == "system"
            and "Do not expose internal reasoning" in str(m.get("content") or "")
            for m in ds_thinking_msgs
        )

        resp_qwen_off = await _m_ve_gateway_routes_chat.chat_api(
            _FakeRequest(
                {
                    "model": "LLM:qwen",
                    "messages": [{"role": "user", "content": "hi"}],
                    "reasoning_effort": "off",
                }
            )
        )
        assert resp_qwen_off.status_code == 200
        qwen_off_msgs = captured_browser_msgs[-1]
        assert any(
            isinstance(m, dict)
            and m.get("role") == "system"
            and "Do not expose internal reasoning" in str(m.get("content") or "")
            for m in qwen_off_msgs
        )

    captured_jobs: list[dict[str, object]] = []
    captured_browser_msgs: list[list[dict[str, object]]] = []

    def _fake_generate(**kwargs: object) -> str:
        captured_jobs.append(dict(kwargs))
        return "ok"

    def _fake_start_worker() -> None:
        return None

    async def _fake_dispatch_browser(
        requested_model: str,
        body: dict[str, object],
        messages: list[dict[str, object]],
        stream_mode: bool,
    ):
        del requested_model, body, stream_mode
        captured_browser_msgs.append(list(messages))
        return _m_ve_gateway_routes_chat.JSONResponse({"ok": True})

    orig_generate = _m_ve_gateway_routes_chat._generate_llm_text_via_worker
    orig_start_worker = _m_ve_gateway_routes_chat.start_llm_worker
    orig_dispatch_browser = _m_ve_gateway_routes_chat.dispatch_browser_chat_model
    _ve_patch_global("_generate_llm_text_via_worker", _fake_generate)
    _ve_patch_global("start_llm_worker", _fake_start_worker)
    _ve_patch_global("dispatch_browser_chat_model", _fake_dispatch_browser)
    try:
        asyncio.run(scenario())
    finally:
        _ve_patch_global("_generate_llm_text_via_worker", orig_generate)
        _ve_patch_global("start_llm_worker", orig_start_worker)
        _ve_patch_global("dispatch_browser_chat_model", orig_dispatch_browser)

    # Direct unit checks for _get_job_thinking_options
    assert _get_job_thinking_options(
        {"reasoning_effort": "off", "enable_thinking": True, "thinking_budget": 4096}
    ) == (False, 0)
    assert _get_job_thinking_options(
        {"reasoning_effort": "none", "enable_thinking": True}
    ) == (False, 0)
    assert _get_job_thinking_options({"reasoning_effort": "high"}) == (True, None)
    assert _get_job_thinking_options(
        {"reasoning_effort": "medium", "thinking_budget": 1024}
    ) == (True, 1024)
    assert _get_job_thinking_options({"enable_thinking": True}) == (True, None)
    assert _get_job_thinking_options({"enable_thinking": False}) == (False, None)

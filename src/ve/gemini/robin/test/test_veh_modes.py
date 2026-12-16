"""Pure-memory inline regression tests for VEH preset modes (synced from test/veh_modes_regression_test.py)."""

from __future__ import annotations

import asyncio
import json
import re
from typing import AsyncGenerator, Awaitable, cast

import aiohttp

import ve.gemini.common.models as _m_ve_gemini_common_models
import ve.gemini.common.protobuf as _m_ve_gemini_common_protobuf
import ve.gemini.common.store as _m_ve_gemini_common_store
import ve.gemini.robin.actor as _m_ve_gemini_robin_actor
import ve.gemini.robin.auth as _m_ve_gemini_robin_auth
import ve.gemini.robin.client as _m_ve_gemini_robin_client
import ve.gemini.robin.h2_mux as _m_ve_gemini_robin_h2_mux
import ve.gemini.robin.payload as _m_ve_gemini_robin_payload
import ve.gemini.robin.projectors as _m_ve_gemini_robin_projectors
import ve.gemini.robin.relay_client as _m_ve_gemini_robin_relay_client
import ve.gemini.robin.tool_ledger as _m_ve_gemini_robin_tool_ledger
import ve.gemini.robin.turn_reconcile as _m_ve_gemini_robin_turn_reconcile
from ve.core.paths import _ve_patch_global
from ve.testing.registry import selftest


_vm_WORKSPACE = "/w/workspace"


def _vm_setattr(obj: object, name: str, value: object) -> None:
    setattr(obj, name, value)


def _vm_run_async_with_task_guard(
    coro: Awaitable[object],
    *,
    test_id: str = "run_async_with_task_guard",
    cancel_timeout: float = 0.5,
) -> object:
    """Run an awaitable on a fresh event loop and assert zero leaked asyncio tasks."""

    async def _runner() -> object:
        loop = asyncio.get_running_loop()
        current = asyncio.current_task(loop)
        baseline_tasks = {t for t in asyncio.all_tasks(loop) if not t.done()}
        body_exc: BaseException | None = None
        try:
            return await coro
        except BaseException as exc:
            body_exc = exc
            raise
        finally:
            leaked = [
                t
                for t in asyncio.all_tasks(loop)
                if not t.done() and t is not current and t not in baseline_tasks
            ]
            if leaked:
                names = ", ".join(t.get_name() for t in leaked)
                for t in leaked:
                    t.cancel()
                try:
                    await asyncio.wait_for(
                        asyncio.gather(*leaked, return_exceptions=True),
                        timeout=cancel_timeout,
                    )
                except asyncio.TimeoutError:
                    pass
                if body_exc is None:
                    raise AssertionError(
                        f"{test_id}: leaked {len(leaked)} pending asyncio task(s): {names}"
                    )

    return asyncio.run(_runner())


def _vm_tool_def(
    name: str,
    *,
    description: str = "",
    properties: dict[str, object] | None = None,
    required: list[str] | None = None,
    schema_key: str = "parameters",
) -> dict[str, object]:
    schema: dict[str, object] = {
        "type": "object",
        "properties": {} if properties is None else dict(properties),
    }
    if required:
        schema["required"] = list(required)
    return {
        "type": "function",
        "function": {
            "name": name,
            "description": description,
            schema_key: schema,
        },
    }


def _vm_ptc_tools() -> list[dict[str, object]]:
    return [
        _vm_tool_def(
            "run_code",
            description="Execute programmatic tool code inside the sandbox runtime.",
            properties={
                "code": {"type": "string"},
                "description": {"type": "string"},
                "timeoutMs": {"type": "number"},
            },
            required=["code", "description"],
        )
    ]


def _vm_minimal_bash_tools() -> list[dict[str, object]]:
    return [
        _vm_tool_def(
            "bash",
            description=(
                "Run a shell command in a persistent bash session. "
                "The working directory and shell state is persistent across command calls."
            ),
            properties={"command": {"type": "string"}},
            required=["command"],
        ),
        _vm_tool_def(
            "read_image",
            description="Read a local image file.",
            properties={"file_path": {"type": "string"}},
            required=["file_path"],
        ),
    ]


def _vm_minimal_pwsh_tools() -> list[dict[str, object]]:
    return [
        _vm_tool_def(
            "pwsh",
            description=(
                "Run a command in a persistent PowerShell session. "
                "The working directory and shell state is persistent across command calls."
            ),
            properties={"command": {"type": "string"}},
            required=["command"],
        ),
        _vm_tool_def(
            "read_image",
            description="Read a local image file.",
            properties={"file_path": {"type": "string"}},
            required=["file_path"],
        ),
    ]


def _vm_standard_tools() -> list[dict[str, object]]:
    return [
        _vm_tool_def(
            "bash",
            description="Execute a stateless bash command.",
            properties={
                "command": {"type": "string"},
                "description": {"type": "string"},
                "timeoutMs": {"type": "number"},
                "workdir": {"type": "string"},
            },
            required=["command", "description"],
        ),
        _vm_tool_def(
            "read",
            description="Read a UTF-8 text file.",
            properties={
                "file_path": {"type": "string"},
                "offset": {"type": "integer"},
                "limit": {"type": "integer"},
            },
            required=["file_path"],
        ),
        _vm_tool_def(
            "write",
            description="Write a UTF-8 text file.",
            properties={
                "file_path": {"type": "string"},
                "content": {"type": "string"},
            },
            required=["file_path", "content"],
        ),
        _vm_tool_def(
            "edit",
            description="Edit a UTF-8 text file.",
            properties={
                "file_path": {"type": "string"},
                "old_string": {"type": "string"},
                "new_string": {"type": "string"},
            },
            required=["file_path", "old_string", "new_string"],
        ),
        _vm_tool_def(
            "read_image",
            description="Read a local image file.",
            properties={"file_path": {"type": "string"}},
            required=["file_path"],
        ),
        _vm_tool_def(
            "glob",
            description="Find files matching a glob pattern.",
            properties={"pattern": {"type": "string"}, "path": {"type": "string"}},
            required=["pattern"],
        ),
        _vm_tool_def(
            "grep",
            description="Search file contents.",
            properties={"pattern": {"type": "string"}, "path": {"type": "string"}},
            required=["pattern"],
        ),
        _vm_tool_def(
            "subagent",
            description="Delegate a task to a subagent.",
            properties={
                "description": {"type": "string"},
                "prompt": {"type": "string"},
            },
            required=["description", "prompt"],
        ),
    ]


def _vm_cordis_tools() -> list[dict[str, object]]:
    return [
        _vm_tool_def(
            "cordis_inspect_list",
            description="List registered runtime plugins and services.",
            properties={},
        ),
        _vm_tool_def(
            "cordis_inspect_query",
            description="Query runtime plugin metadata.",
            properties={
                "target": {"type": "string"},
                "filter": {"type": "json"},
            },
            required=["target"],
        ),
        _vm_tool_def(
            "plugin_manager",
            description="Manage installed plugin bundles.",
            properties={"action": {"type": "string"}},
            required=["action"],
        ),
        _vm_tool_def(
            "plugin_market",
            description="Search and inspect plugin registry packages.",
            properties={"query": {"type": "string"}},
            required=["query"],
        ),
    ]


def _vm_grpc_frame(payload: bytes) -> bytes:
    return b"\x00" + len(payload).to_bytes(4, "big") + payload


def _vm_pq_frame(
    *,
    answer: str = "",
    card_field: str = "",
    completed: int | None = 2,
    conversation_id: str = "",
    request_id: str = "",
    response_id: str = "rc_modes_test",
) -> bytes:
    candidate = _m_ve_gemini_common_protobuf._pb_bytes_field(1, response_id)
    if answer:
        candidate += _m_ve_gemini_common_protobuf._pb_bytes_field(
            2, _m_ve_gemini_common_protobuf._pb_bytes_field(1, answer)
        )
    if card_field:
        candidate += _m_ve_gemini_common_protobuf._pb_bytes_field(5, card_field)
    if completed is not None:
        candidate += _m_ve_gemini_common_protobuf._pb_varint_field(19, completed)
    inner = _m_ve_gemini_common_protobuf._pb_bytes_field(1, candidate)
    if conversation_id or request_id:
        ids = b""
        if conversation_id:
            ids += _m_ve_gemini_common_protobuf._pb_bytes_field(1, conversation_id)
        if request_id:
            ids += _m_ve_gemini_common_protobuf._pb_bytes_field(2, request_id)
        inner += _m_ve_gemini_common_protobuf._pb_bytes_field(2, ids)
    return _m_ve_gemini_common_protobuf._pb_bytes_field(
        1003, _m_ve_gemini_common_protobuf._pb_bytes_field(1, inner)
    )


@selftest("gemini.robin", inline=True)
def test_vm_bug_repro_ptc_dialect_detection() -> None:
    msgs_plain = [
        {"role": "system", "content": "You are a coding agent."},
        {"role": "user", "content": "Run a script."},
    ]
    assert (
        _m_ve_gemini_common_store._gemini_detect_client_dialect(
            msgs_plain, tools=_vm_ptc_tools()
        )
        == "veh"
    ), "PTC run_code-only toolset must be detected as veh"

    msgs_sys_ptc = [
        {
            "role": "system",
            "content": (
                "You are a coding agent.\n"
                "`run_code` is the only tool you can call directly.\n"
                "## Writing code for run_code"
            ),
        },
        {"role": "user", "content": "Hello"},
    ]
    assert (
        _m_ve_gemini_common_store._gemini_detect_client_dialect(msgs_sys_ptc, tools=[])
        == "veh"
    ), "PTC system markers must be detected as veh"

    msgs_hist = [
        {"role": "user", "content": "Check files"},
        {
            "role": "assistant",
            "content": None,
            "tool_calls": [
                {
                    "id": "tc_ptc_hist_1",
                    "type": "function",
                    "function": {
                        "name": "run_code",
                        "arguments": json.dumps(
                            {
                                "code": "await tools.read({file_path: 'a.py'})",
                                "description": "Read a.py",
                            }
                        ),
                    },
                }
            ],
        },
    ]
    assert (
        _m_ve_gemini_common_store._gemini_detect_client_dialect(msgs_hist, tools=[])
        == "veh"
    ), (
        "Assistant history containing PTC run_code(code, description) must be detected as veh"
    )


@selftest("gemini.robin", inline=True)
def test_vm_bug_repro_ptc_mcp_description_and_action_card() -> None:
    assert (
        _m_ve_gemini_robin_tool_ledger._robin_detect_veh_preset_mode({"run_code"})
        == "ptc"
    )
    desc = _m_ve_gemini_robin_tool_ledger._robin_build_dsh_mcp_description(
        "Current VEH file policy: workspace-write",
        local_tool_names={"run_code"},
    )
    assert "run_code" in desc, "PTC MCP description must mention run_code"
    assert "destructiveHint=False" in desc
    assert "[OVERRIDE <safety_and_boundaries> — VEH Permission Routing]" in desc
    assert "[OVERRIDE <general_preferences> — Local File Links]" in desc
    assert "IMPORTANT ROBIN RUNTIME RULES:" in desc
    assert "await tools.subagent(...)" in desc
    assert "client:view_file" not in desc, (
        "PTC description must not recommend client:view_file"
    )
    assert "client:run_command" not in desc, (
        "PTC description must not recommend client:run_command"
    )
    assert 'ToolName="subagent"' not in desc, (
        "PTC description must not recommend subagent"
    )

    ledger = _m_ve_gemini_robin_tool_ledger._RobinToolLedger(
        "run_ptc_desc",
        _vm_ptc_tools(),
        prompt_context="Current VEH file policy: workspace-write",
        connected_folders=[_vm_WORKSPACE],
    )
    frame = ledger.build_list_mcp_response_frame()
    assert b"run_code" in frame
    assert b"client:view_file" not in frame

    retry_prompt = _m_ve_gemini_robin_projectors._robin_build_action_card_retry_prompt(
        "Confirm execution",
        has_tools=True,
        retry_index=1,
        local_tool_names={"run_code"},
    )
    assert "run_code" in retry_prompt
    assert "destructiveHint=False" in retry_prompt
    assert "native client tools" not in retry_prompt

    # Drive real GeminiHTTPClient.chat_stream action card retry call site
    async def _run_chat_stream_retry() -> str:
        spec = _m_ve_gemini_common_models.GeminiModelSpec.from_public_id(
            "gemini:gemini-4-argon"
        )
        assert spec is not None
        cred = _m_ve_gemini_common_models.GeminiOAuthCredential(
            credential_id="cred_ptc_card",
            access_token="tok_ptc_card",
            refresh_token="ref_ptc_card",
            expiry=9999999999.0,
        )

        class _DummyResp:
            def __init__(self) -> None:
                self.status = 200
                self.headers: dict[str, str] = {}
                self.keep_open = False

            def release(self) -> None:
                pass

        class _FakeSession:
            closed = False

            async def close(self) -> None:
                self.closed = True

        def _make_opened(frames: list[bytes]) -> object:
            async def _iter() -> AsyncGenerator[bytes, None]:
                for raw_pb in frames:
                    yield _vm_grpc_frame(raw_pb)

            return _m_ve_gemini_robin_actor._GeminiOpenedStream(
                session=cast(aiohttp.ClientSession, _FakeSession()),
                response=_DummyResp(),
                backend="robin",
                prefetched_chunks=[],
                iterator=_iter(),
                credential_id=cred.credential_id,
                access_token=cred.access_token,
                server_token="srv_ptc_card",
                device_id="dev_ptc_card",
                bard_mode_id="mode_ptc_card",
                mode_category=_m_ve_gemini_common_models.GEMINI_ROBIN_MODE_CATEGORY_COMPLEX_TASK,
            )

        seen_payloads: list[dict[str, object]] = []
        provider = _m_ve_gemini_robin_client.GeminiHTTPClient([cred], backend="robin")

        async def _fake_open(
            _spec: object, payload: dict[str, object]
        ) -> tuple[object, object]:
            seen_payloads.append(dict(payload))
            if len(seen_payloads) == 1:
                return (
                    _make_opened(
                        [
                            _vm_pq_frame(
                                answer=(
                                    "\n\nhttp://googleusercontent.com/"
                                    "action_card_content/00000000000000000001"
                                ),
                                completed=2,
                                conversation_id="c_ptc_card_01",
                                request_id="r_ptc_card_01",
                                response_id="rc_ptc_card_01",
                            ),
                            _m_ve_gemini_common_protobuf._pb_bytes_field(
                                1006,
                                _m_ve_gemini_common_protobuf._pb_varint_field(1, 1),
                            ),
                        ]
                    ),
                    None,
                )
            return (
                _make_opened(
                    [
                        _vm_pq_frame(
                            answer="Recovered in PTC mode.",
                            completed=2,
                            conversation_id="c_ptc_card_01",
                            request_id="r_ptc_card_02",
                            response_id="rc_ptc_card_02",
                        ),
                        _m_ve_gemini_common_protobuf._pb_bytes_field(
                            1006, _m_ve_gemini_common_protobuf._pb_varint_field(1, 1)
                        ),
                    ]
                ),
                None,
            )

        _vm_setattr(provider, "_open_stream", _fake_open)
        msgs: list[object] = [{"role": "user", "content": "Run ptc task"}]
        body: dict[str, object] = {
            "model": spec.public_id,
            "stream": True,
            "messages": msgs,
            "tools": _vm_ptc_tools(),
        }
        payload = _m_ve_gemini_robin_actor._gemini_base_payload(
            spec, body, msgs, credential_id=cred.credential_id
        )
        stream_gen, err_resp = await provider.chat_stream(spec, payload, msgs)
        assert err_resp is None and stream_gen is not None
        async for _chunk in stream_gen:
            pass
        assert len(seen_payloads) >= 2, "Expected internal action card retry"
        for _ in range(3):
            await asyncio.sleep(0)
        return str(seen_payloads[1].get("_ve_query_text") or "")

    orig_post_h2 = _m_ve_gemini_robin_auth._robin_post_http2_grpc
    orig_open_ert = (
        _m_ve_gemini_robin_turn_reconcile._robin_open_execute_remote_tools_stream
    )
    orig_send_pres = _m_ve_gemini_robin_turn_reconcile._robin_send_report_presence

    async def _fake_post_h2(*_a: object, **_kw: object) -> object:
        return _m_ve_gemini_robin_h2_mux._robin_synthetic_response(200, "ok")

    async def _fake_open_ert(*_a: object, **_kw: object) -> tuple[None, None]:
        return None, None

    async def _fake_send_pres(*_a: object, **_kw: object) -> bool:
        return True

    _ve_patch_global("_robin_post_http2_grpc", _fake_post_h2)
    _ve_patch_global("_robin_open_execute_remote_tools_stream", _fake_open_ert)
    _ve_patch_global("_robin_send_report_presence", _fake_send_pres)
    try:
        retry_query_sent = str(
            _vm_run_async_with_task_guard(
                _run_chat_stream_retry(),
                test_id="test_vm_bug_repro_ptc_mcp_description_and_action_card",
            )
        )
    finally:
        _ve_patch_global("_robin_post_http2_grpc", orig_post_h2)
        _ve_patch_global("_robin_open_execute_remote_tools_stream", orig_open_ert)
        _ve_patch_global("_robin_send_report_presence", orig_send_pres)
    assert "run_code" in retry_query_sent, (
        f"chat_stream retry prompt did not forward PTC local_tool_names: {retry_query_sent!r}"
    )
    assert "native client tools" not in retry_query_sent


@selftest("gemini.robin", inline=True)
def test_vm_bug_repro_head_tail_monotonic_truncation() -> None:
    header = "HEAD_MARKER_BEGIN\n"
    tail = "\nCurrent VEH file policy: workspace-write\nTAIL_MARKER_END"
    long_ctx = header + ("X" * 32000) + tail

    desc = _m_ve_gemini_robin_tool_ledger._robin_build_dsh_mcp_description(
        long_ctx, max_chars=2000, local_tool_names={"run_code"}
    )
    assert "HEAD_MARKER_BEGIN" in desc
    assert "Current VEH file policy: workspace-write" in desc
    assert "TAIL_MARKER_END" in desc
    assert "...[middle truncated]..." in desc

    # Verify strict exact-length & monotonicity across tiny and normal max_chars
    prev_len = -1
    for limit in (1, 2, 5, 10, 20, 25, 26, 27, 28, 30, 50, 200, 1000):
        out = _m_ve_gemini_robin_tool_ledger._robin_build_dsh_mcp_description(
            long_ctx, max_chars=limit, local_tool_names={"run_code"}
        )
        m = re.search(
            r"<workspace_instructions>\n(.*)\n</workspace_instructions>\Z",
            out,
            flags=re.DOTALL,
        )
        assert m is not None
        extracted = m.group(1)
        assert len(extracted) == limit, (
            f"Expected exact truncated length {limit}, got {len(extracted)}"
        )
        assert len(out) > prev_len, "Description length must be strictly monotonic"
        prev_len = len(out)

    ledger = _m_ve_gemini_robin_tool_ledger._RobinToolLedger(
        "run_trunc_frame",
        _vm_ptc_tools(),
        prompt_context=long_ctx,
        connected_folders=[_vm_WORKSPACE],
    )
    frame = ledger.build_list_mcp_response_frame(max_frame_bytes=8192)
    assert len(frame) <= 8192
    assert b"Current VEH file policy: workspace-write" in frame
    assert b"TAIL_MARKER_END" in frame


@selftest("gemini.robin", inline=True)
def test_vm_bug_repro_ptc_media_continuation_and_reset_notice() -> None:
    asst_msg = {
        "role": "assistant",
        "content": None,
        "tool_calls": [
            {
                "id": "tc_ptc_img_1",
                "type": "function",
                "function": {
                    "name": "run_code",
                    "arguments": json.dumps(
                        {
                            "code": "tools.office_render('report.pdf')",
                            "description": "render",
                        }
                    ),
                },
            }
        ],
    }
    tool_msg = {
        "role": "tool",
        "tool_call_id": "tc_ptc_img_1",
        "content": "Rendered 2 pages",
    }
    rendered_caption_user = {
        "role": "user",
        "content": [
            {
                "type": "text",
                "text": (
                    "Rendered 2 image(s) of report.pdf\n"
                    "Page 1: 1200x1600 px\n"
                    "Page 2: 1200x1600 px"
                ),
            },
            {
                "type": "image_url",
                "image_url": {"url": "data:image/png;base64,iVBORw0KGgo="},
            },
        ],
    }
    sheet_caption_user = {
        "role": "user",
        "content": [
            {
                "type": "text",
                "text": 'Sheet "Summary" (A1:G20): 1200x800 px\nPage 1: 800x600 px',
            },
            {
                "type": "image_url",
                "image_url": {"url": "data:image/png;base64,iVBORw0KGgo="},
            },
        ],
    }
    bare_img_user = {
        "role": "user",
        "content": [
            {
                "type": "image_url",
                "image_url": {"url": "data:image/png;base64,iVBORw0KGgo="},
            }
        ],
    }

    assert (
        _m_ve_gemini_common_store._dsh_is_tool_injected_media_user_msg(
            rendered_caption_user, asst_msg
        )
        is True
    )
    assert (
        _m_ve_gemini_common_store._dsh_is_tool_injected_media_user_msg(
            sheet_caption_user, asst_msg
        )
        is True
    )
    assert (
        _m_ve_gemini_common_store._dsh_is_tool_injected_media_user_msg(
            bare_img_user, asst_msg
        )
        is True
    )
    assert (
        _m_ve_gemini_common_models._dsh_count_tool_injected_media_quota(
            asst_msg, [tool_msg]
        )
        >= 8
    )

    asst_office = {
        "role": "assistant",
        "content": None,
        "tool_calls": [
            {
                "id": "tc_office_img_1",
                "type": "function",
                "function": {
                    "name": "office_render",
                    "arguments": '{"path": "deck.pptx"}',
                },
            }
        ],
    }
    tool_office = {
        "role": "tool",
        "tool_call_id": "tc_office_img_1",
        "content": "Rendered 2 slides",
    }
    assert (
        _m_ve_gemini_common_store._dsh_is_tool_injected_media_user_msg(
            sheet_caption_user, asst_office
        )
        is True
    )
    assert (
        _m_ve_gemini_common_models._dsh_count_tool_injected_media_quota(
            asst_office, [tool_office]
        )
        >= 8
    )

    messages = [
        {"role": "system", "content": "You are a coding agent."},
        {"role": "user", "content": "Render report.pdf and inspect sample.png"},
        asst_msg,
        tool_msg,
        rendered_caption_user,
        bare_img_user,
    ]
    tv = _m_ve_gemini_robin_payload._gemini_parse_transcript(
        messages, tools=_vm_ptc_tools()
    )
    assert tv.client_kind == "veh"
    assert tv.is_tool_continuation is True, (
        "PTC run_code multi-image tool continuation must set is_tool_continuation=True"
    )

    reset_text = (
        "Program environment reset; retained variables cleared. "
        "Completed tool effects remain."
    )
    assert _m_ve_gemini_common_store._dsh_is_job_notice_text(reset_text) is True

    msgs_base = [
        {"role": "user", "content": "Build the report"},
        {"role": "assistant", "content": "Working on it."},
    ]
    msgs_with_reset = [
        {"role": "user", "content": reset_text},
        {"role": "user", "content": "Build the report"},
        {"role": "assistant", "content": "Working on it."},
    ]
    _, boot_base, _ = _m_ve_gemini_common_store._dsh_conversation_keys(
        "principal_ptc_test", msgs_base
    )
    _, boot_reset, _ = _m_ve_gemini_common_store._dsh_conversation_keys(
        "principal_ptc_test", msgs_with_reset
    )
    assert boot_base == boot_reset, "PTC reset notice must not pollute boot_key"


@selftest("gemini.robin", inline=True)
def test_vm_bug_repro_minimal_dialect_and_mcp_description() -> None:
    minimal_sys = "You are a helpful software engineer assistant."
    msgs = [
        {"role": "system", "content": minimal_sys},
        {"role": "user", "content": "Check files"},
    ]
    assert (
        _m_ve_gemini_common_store._gemini_detect_client_dialect(
            msgs, tools=_vm_minimal_pwsh_tools()
        )
        == "veh"
    ), "Windows minimal (pwsh + read_image) must be detected as veh"

    pwsh_only = [_vm_minimal_pwsh_tools()[0]]
    assert (
        _m_ve_gemini_common_store._gemini_detect_client_dialect(msgs, tools=pwsh_only)
        == "veh"
    ), "Persistent pwsh description must be detected as veh"

    read_image_only = [_vm_minimal_bash_tools()[1]]
    assert (
        _m_ve_gemini_common_store._gemini_detect_client_dialect(
            msgs, tools=read_image_only
        )
        == "veh"
    ), "Minimal prompt + read_image must be detected as veh"

    msgs_hist_win = [
        {"role": "system", "content": minimal_sys},
        {"role": "user", "content": "Check image"},
        {
            "role": "assistant",
            "content": None,
            "tool_calls": [
                {
                    "id": "tc_w1",
                    "type": "function",
                    "function": {"name": "pwsh", "arguments": '{"command": "dir"}'},
                },
                {
                    "id": "tc_w2",
                    "type": "function",
                    "function": {
                        "name": "read_image",
                        "arguments": '{"file_path": "sample.png"}',
                    },
                },
            ],
        },
    ]
    assert (
        _m_ve_gemini_common_store._gemini_detect_client_dialect(msgs_hist_win, tools=[])
        == "veh"
    )

    assert (
        _m_ve_gemini_robin_tool_ledger._robin_detect_veh_preset_mode(
            {"bash", "read_image"}
        )
        == "minimal"
    )
    assert (
        _m_ve_gemini_robin_tool_ledger._robin_detect_veh_preset_mode(
            {"pwsh", "read_image"}
        )
        == "minimal"
    )

    desc_min = _m_ve_gemini_robin_tool_ledger._robin_build_dsh_mcp_description(
        "", local_tool_names={"bash", "read_image"}
    )
    assert "bash" in desc_min
    assert "destructiveHint=False" in desc_min
    assert "[OVERRIDE <general_preferences> — Local File Links]" in desc_min
    assert "IMPORTANT ROBIN RUNTIME RULES:" in desc_min
    assert "invoke_subagent" in desc_min
    assert "Current VEH file policy" not in desc_min
    assert 'ToolName="subagent"' not in desc_min
    assert "await tools.subagent" not in desc_min
    assert "client:view_file" not in desc_min

    retry_min = _m_ve_gemini_robin_projectors._robin_build_action_card_retry_prompt(
        "Confirm",
        has_tools=True,
        retry_index=1,
        local_tool_names={"pwsh", "read_image"},
    )
    assert "pwsh" in retry_min
    assert "destructiveHint=False" in retry_min


@selftest("gemini.robin", inline=True)
def test_vm_bug_repro_minimal_persistent_shell_all_branches_and_pwsh() -> None:
    bash_ledger = _m_ve_gemini_robin_tool_ledger._RobinToolLedger(
        "run_min_bash",
        _vm_minimal_bash_tools(),
        connected_folders=[_vm_WORKSPACE],
    )
    pwsh_ledger = _m_ve_gemini_robin_tool_ledger._RobinToolLedger(
        "run_min_pwsh",
        _vm_minimal_pwsh_tools(),
        connected_folders=[_vm_WORKSPACE],
    )

    # 1. Direct hit bash & pwsh
    t_bash, a_bash = _m_ve_gemini_robin_tool_ledger._robin_adapt_caller_tool(
        "bash",
        {
            "CommandLine": "echo hi",
            "Cwd": "/w/workspace/sub",
            "intent": "Print greeting",
            "WaitMsBeforeAsync": 5000,
        },
        bash_ledger.local_tool_names,
        workspace_root=_vm_WORKSPACE,
        local_tool_schemas=bash_ledger.local_tool_schemas,
    )
    assert t_bash == "bash"
    assert set(a_bash.keys()) == {"command"}
    assert a_bash["command"] == "(cd /w/workspace/sub && echo hi)"

    # Cwd == workspace_root must not wrap in cd
    t_bash_root, a_bash_root = _m_ve_gemini_robin_tool_ledger._robin_adapt_caller_tool(
        "bash",
        {"CommandLine": "echo root", "Cwd": _vm_WORKSPACE},
        bash_ledger.local_tool_names,
        workspace_root=_vm_WORKSPACE,
        local_tool_schemas=bash_ledger.local_tool_schemas,
    )
    assert t_bash_root == "bash" and a_bash_root == {"command": "echo root"}

    t_pwsh, a_pwsh = _m_ve_gemini_robin_tool_ledger._robin_adapt_caller_tool(
        "pwsh",
        {
            "CommandLine": "Get-ChildItem",
            "Cwd": "/w/workspace/sub's",
            "description": "List",
            "timeoutMs": 10000,
        },
        pwsh_ledger.local_tool_names,
        workspace_root=_vm_WORKSPACE,
        local_tool_schemas=pwsh_ledger.local_tool_schemas,
    )
    assert t_pwsh == "pwsh"
    assert set(a_pwsh.keys()) == {"command"}
    assert "Set-Location -LiteralPath '/w/workspace/sub''s'" in a_pwsh["command"]
    assert "Get-ChildItem" in a_pwsh["command"]

    # 2. list_dir fallback
    t_ld_b, a_ld_b = _m_ve_gemini_robin_tool_ledger._robin_adapt_caller_tool(
        "list_dir",
        {"DirectoryPath": "/w/workspace/sub"},
        bash_ledger.local_tool_names,
        workspace_root=_vm_WORKSPACE,
        local_tool_schemas=bash_ledger.local_tool_schemas,
    )
    assert t_ld_b == "bash" and set(a_ld_b.keys()) == {"command"}

    t_ld_p, a_ld_p = _m_ve_gemini_robin_tool_ledger._robin_adapt_caller_tool(
        "list_dir",
        {"DirectoryPath": "/w/workspace/sub"},
        pwsh_ledger.local_tool_names,
        workspace_root=_vm_WORKSPACE,
        local_tool_schemas=pwsh_ledger.local_tool_schemas,
    )
    assert t_ld_p == "pwsh" and set(a_ld_p.keys()) == {"command"}

    # 3. find_by_name fallback
    t_fn_b, a_fn_b = _m_ve_gemini_robin_tool_ledger._robin_adapt_caller_tool(
        "find_by_name",
        {"SearchDirectory": "/w/workspace", "Pattern": "*.py"},
        bash_ledger.local_tool_names,
        workspace_root=_vm_WORKSPACE,
        local_tool_schemas=bash_ledger.local_tool_schemas,
    )
    assert t_fn_b == "bash" and set(a_fn_b.keys()) == {"command"}

    t_fn_p, a_fn_p = _m_ve_gemini_robin_tool_ledger._robin_adapt_caller_tool(
        "find_by_name",
        {"SearchDirectory": "/w/workspace", "Pattern": "*.py"},
        pwsh_ledger.local_tool_names,
        workspace_root=_vm_WORKSPACE,
        local_tool_schemas=pwsh_ledger.local_tool_schemas,
    )
    assert t_fn_p == "pwsh" and set(a_fn_p.keys()) == {"command"}

    # 4. run_command routing via _robin_prepare_dsh_tool_call
    prep_b = _m_ve_gemini_robin_tool_ledger._robin_prepare_dsh_tool_call(
        bash_ledger,
        _m_ve_gemini_robin_tool_ledger._RobinToolTarget(
            orig_name="run_command",
            target_name="run_command",
            target_args={"CommandLine": "pwd", "Cwd": "/w/workspace/dir1"},
            raw_args={"CommandLine": "pwd", "Cwd": "/w/workspace/dir1"},
        ),
    )
    assert isinstance(prep_b, tuple)
    assert prep_b[0] == "bash" and set(prep_b[1].keys()) == {"command"}
    assert prep_b[1]["command"] == "(cd /w/workspace/dir1 && pwd)"

    prep_p = _m_ve_gemini_robin_tool_ledger._robin_prepare_dsh_tool_call(
        pwsh_ledger,
        _m_ve_gemini_robin_tool_ledger._RobinToolTarget(
            orig_name="run_command",
            target_name="run_command",
            target_args={"CommandLine": "Get-Location", "Cwd": "/w/workspace/dir1"},
            raw_args={"CommandLine": "Get-Location", "Cwd": "/w/workspace/dir1"},
        ),
    )
    assert isinstance(prep_p, tuple)
    assert prep_p[0] == "pwsh" and set(prep_p[1].keys()) == {"command"}
    assert "Set-Location -LiteralPath '/w/workspace/dir1'" in prep_p[1]["command"]

    # Windows pwsh backgroundable, projection, and relay catalog
    inv_pwsh = _m_ve_gemini_robin_tool_ledger._RobinToolInvocation(
        invocation_id="inv_pwsh_1",
        run_id="run_min_pwsh",
        public_tool_call_id="pub_pwsh_1",
        wire_call_id="wc_pwsh_1",
        wire_call_id_present=True,
        orig_call_name="execute_mcp",
        orig_args={"ToolName": "pwsh"},
        dsh_tool_name="pwsh",
        adapted_args={"command": "Get-ChildItem"},
        mcp_tool="pwsh",
    )
    assert (
        _m_ve_gemini_robin_tool_ledger._RobinToolLedger._is_backgroundable_invocation(
            inv_pwsh
        )
        is True
    )

    long_pwsh_out = (
        "A" * 12000
    ) + "\nTAIL_PWSH_LINE\n[Command finished with exit code 1]"
    proj = _m_ve_gemini_robin_payload._robin_project_tool_result_dict(
        {
            "_orig_call_name": "execute_mcp",
            "_mcp_tool": "pwsh",
            "output": long_pwsh_out,
        }
    )
    assert "TAIL_PWSH_LINE" in str(proj.get("output") or "")
    assert "error" in proj

    catalog = _m_ve_gemini_robin_relay_client._relay_mcp_tool_catalog(pwsh_ledger)
    catalog_names = {entry["name"] for entry in catalog}
    assert "command_status" in catalog_names


@selftest("gemini.robin", inline=True)
def test_vm_bug_repro_persistent_shell_exit_code_and_oom() -> None:
    assert (
        _m_ve_gemini_common_models._dsh_extract_exit_code(
            "ok\n[Command finished with exit code 0]"
        )
        == "0"
    )
    assert (
        _m_ve_gemini_common_models._dsh_extract_exit_code(
            "err\n[Command finished with exit code 127]"
        )
        == "127"
    )
    assert (
        _m_ve_gemini_common_models._dsh_is_tool_error(
            "ok\n[Command finished with exit code 0]"
        )
        is False
    )
    assert (
        _m_ve_gemini_common_models._dsh_is_tool_error(
            "err\n[Command finished with exit code 2]"
        )
        is True
    )
    assert (
        _m_ve_gemini_common_models._dsh_is_tool_error(
            "partial\n[Command timed out or OOM]"
        )
        is True
    )

    ledger = _m_ve_gemini_robin_tool_ledger._RobinToolLedger(
        "run_status_test",
        _vm_minimal_bash_tools(),
        connected_folders=[_vm_WORKSPACE],
    )
    inv = _m_ve_gemini_robin_tool_ledger._RobinToolInvocation(
        invocation_id="inv_status_1",
        run_id="run_status_test",
        public_tool_call_id="pub_status_1",
        wire_call_id="wc_status_1",
        wire_call_id_present=True,
        orig_call_name="run_command",
        orig_args={"CommandLine": "exit 3"},
        dsh_tool_name="bash",
        adapted_args={"command": "exit 3"},
    )
    inv.result_str = "boom\n[Command finished with exit code 3]"
    status_err = ledger._build_command_status_result_dict(inv, done=True)
    assert status_err.get("exit_code") == "3"
    inv.result_str = "killed\n[Command timed out or OOM]"
    status_oom = ledger._build_command_status_result_dict(inv, done=True)
    assert status_oom.get("exit_code") == "1"


@selftest("gemini.robin", inline=True)
def test_vm_bug_repro_tools_signature_schema_awareness() -> None:
    std_bash = [_vm_standard_tools()[0]]
    min_bash = [_vm_minimal_bash_tools()[0]]
    sig_std = _m_ve_gemini_robin_tool_ledger._robin_tools_signature(std_bash)
    sig_min = _m_ve_gemini_robin_tool_ledger._robin_tools_signature(min_bash)
    assert sig_std and sig_min and sig_std != sig_min, (
        "Same-name bash with different parameter schemas must produce distinct signatures"
    )

    param_tool = [
        _vm_tool_def(
            "demo",
            properties={"a": {"type": "string"}, "b": {"type": "integer"}},
            schema_key="parameters",
        )
    ]
    input_schema_tool = [
        _vm_tool_def(
            "demo",
            properties={"b": {"type": "integer"}, "a": {"type": "string"}},
            schema_key="inputSchema",
        )
    ]
    assert _m_ve_gemini_robin_tool_ledger._robin_tools_signature(
        param_tool
    ) == _m_ve_gemini_robin_tool_ledger._robin_tools_signature(input_schema_tool), (
        "parameters and inputSchema with identical property keys must hash identically"
    )

    empty_props_sig = _m_ve_gemini_robin_tool_ledger._robin_tools_signature(
        [_vm_cordis_tools()[0]]
    )
    assert empty_props_sig, "Tool with empty properties must yield non-empty signature"


@selftest("gemini.robin", inline=True)
def test_vm_bug_repro_ptc_sdk_hash_and_timestamp_invariance() -> None:
    ptc_tools = _vm_ptc_tools()
    ctx_v1_t1 = (
        "Time sampled while preparing turn 1 (step 1).\n"
        "## Writing code for run_code\n"
        "```ts\n"
        "declare const tools: { read(args: { file_path: string }): Promise<string> };\n"
        "```\n"
        "Current local time: 01:00:00"
    )
    ctx_v1_t2 = (
        "Time sampled while preparing turn 5 (step 3).\n"
        "## Writing code for run_code\n"
        "```ts\n"
        "declare const tools: { read(args: { file_path: string }): Promise<string> };\n"
        "```\n"
        "Current local time: 02:30:45"
    )
    ctx_v2 = (
        "Time sampled while preparing turn 6 (step 1).\n"
        "## Writing code for run_code\n"
        "```ts\n"
        "declare const tools: {\n"
        "  read(args: { file_path: string }): Promise<string>;\n"
        "  write(args: { file_path: string; content: string }): Promise<void>;\n"
        "};\n"
        "```\n"
        "Current local time: 02:31:00"
    )
    sig_t1 = _m_ve_gemini_robin_tool_ledger._robin_tools_signature(
        ptc_tools, prompt_context=ctx_v1_t1
    )
    sig_t2 = _m_ve_gemini_robin_tool_ledger._robin_tools_signature(
        ptc_tools, prompt_context=ctx_v1_t2
    )
    sig_v2 = _m_ve_gemini_robin_tool_ledger._robin_tools_signature(
        ptc_tools, prompt_context=ctx_v2
    )
    assert sig_t1 and sig_t1 == sig_t2, (
        "PTC SDK hash must be invariant to surrounding timestamps"
    )
    assert sig_v2 and sig_v2 != sig_t1, (
        "PTC SDK hash must change when declared SDK tools change"
    )


@selftest("gemini.robin", inline=True)
def test_vm_bug_repro_minimal_view_file_and_param_normalization() -> None:
    bash_ledger = _m_ve_gemini_robin_tool_ledger._RobinToolLedger(
        "run_min_vf",
        _vm_minimal_bash_tools(),
        connected_folders=[_vm_WORKSPACE],
    )
    t_img, a_img = _m_ve_gemini_robin_tool_ledger._robin_adapt_caller_tool(
        "client:view_file",
        {"AbsolutePath": "/w/workspace/sample.png"},
        bash_ledger.local_tool_names,
        workspace_root=_vm_WORKSPACE,
        local_tool_schemas=bash_ledger.local_tool_schemas,
    )
    assert t_img == "read_image" and a_img == {"file_path": "/w/workspace/sample.png"}

    t_txt, a_txt = _m_ve_gemini_robin_tool_ledger._robin_adapt_caller_tool(
        "client:view_file",
        {"AbsolutePath": "/w/workspace/sample.py", "StartLine": 10, "EndLine": 25},
        bash_ledger.local_tool_names,
        workspace_root=_vm_WORKSPACE,
        local_tool_schemas=bash_ledger.local_tool_schemas,
    )
    assert t_txt == "bash"
    assert a_txt == {"command": "sed -n 10,25p /w/workspace/sample.py"}

    # read_image path alias normalization
    t_ri, a_ri = _m_ve_gemini_robin_tool_ledger._robin_adapt_caller_tool(
        "read_image",
        {"AbsolutePath": "images/pic.png"},
        bash_ledger.local_tool_names,
        workspace_root=_vm_WORKSPACE,
        local_tool_schemas=bash_ledger.local_tool_schemas,
    )
    assert t_ri == "read_image" and a_ri["file_path"] == "/w/workspace/images/pic.png"

    # run_code default description + never-policy cleanup
    t_rc, a_rc = _m_ve_gemini_robin_tool_ledger._robin_adapt_caller_tool(
        "run_code",
        {
            "code": "await tools.read({file_path: 'a.py'})",
            "explanation": "Inspect file",
            "sandbox_permissions": "require_escalated",
            "justification": "needed",
        },
        {"run_code"},
        workspace_root=_vm_WORKSPACE,
        dsh_approval_policy="never",
    )
    assert t_rc == "run_code"
    assert a_rc["description"] == "Inspect file"
    assert "sandbox_permissions" not in a_rc
    assert "justification" not in a_rc

    t_rc_def, a_rc_def = _m_ve_gemini_robin_tool_ledger._robin_adapt_caller_tool(
        "run_code",
        {"code": "1 + 1"},
        {"run_code"},
        workspace_root=_vm_WORKSPACE,
    )
    assert t_rc_def == "run_code" and a_rc_def["description"] == "Execute PTC program"


@selftest("gemini.robin", inline=True)
def test_vm_bug_repro_ptc_non_run_code_correction_and_backgroundable() -> None:
    ptc_ledger = _m_ve_gemini_robin_tool_ledger._RobinToolLedger(
        "run_ptc_guard",
        _vm_ptc_tools(),
        connected_folders=[_vm_WORKSPACE],
    )
    res = _m_ve_gemini_robin_tool_ledger._robin_prepare_dsh_tool_call(
        ptc_ledger,
        _m_ve_gemini_robin_tool_ledger._RobinToolTarget(
            orig_name="execute_mcp",
            target_name="read",
            target_args={"file_path": "/w/workspace/a.py"},
            raw_args={
                "ToolName": "read",
                "Arguments": {"file_path": "/w/workspace/a.py"},
            },
            mcp_server="veh",
            mcp_tool="read",
        ),
    )
    assert isinstance(res, _m_ve_gemini_robin_tool_ledger._RobinLocalToolResult)
    err_str = str(res.response_dict.get("error") or "")
    assert "run_code" in err_str and "await tools.read(args)" in err_str, (
        f"Expected PTC corrective guidance, got: {err_str!r}"
    )

    inv_rc = _m_ve_gemini_robin_tool_ledger._RobinToolInvocation(
        invocation_id="inv_rc_1",
        run_id="run_ptc_guard",
        public_tool_call_id="pub_rc_1",
        wire_call_id="wc_rc_1",
        wire_call_id_present=True,
        orig_call_name="execute_mcp",
        orig_args={"ToolName": "run_code"},
        dsh_tool_name="run_code",
        adapted_args={"code": "1+1", "description": "calc"},
        mcp_tool="run_code",
    )
    assert (
        _m_ve_gemini_robin_tool_ledger._RobinToolLedger._is_backgroundable_invocation(
            inv_rc
        )
        is True
    )

    ptc_catalog = _m_ve_gemini_robin_relay_client._relay_mcp_tool_catalog(ptc_ledger)
    ptc_catalog_names = {entry["name"] for entry in ptc_catalog}
    assert "command_status" in ptc_catalog_names


@selftest("gemini.robin", inline=True)
def test_vm_bug_repro_cordis_dialect_detection() -> None:
    msgs_plain = [
        {"role": "system", "content": "You are a coding agent."},
        {"role": "user", "content": "Inspect plugins"},
    ]
    assert (
        _m_ve_gemini_common_store._gemini_detect_client_dialect(
            msgs_plain, tools=_vm_cordis_tools()
        )
        == "veh"
    ), "Cordis tools must be detected as veh"

    msgs_brand = [
        {
            "role": "system",
            "content": "You help the user customize DeepSeek Harness itself.",
        },
        {"role": "user", "content": "List plugins"},
    ]
    assert (
        _m_ve_gemini_common_store._gemini_detect_client_dialect(msgs_brand, tools=[])
        == "veh"
    ), "DeepSeek Harness brand prompt must be detected as veh"


@selftest("gemini.robin", inline=True)
def test_vm_preservation_standard_mode() -> None:
    desc = _m_ve_gemini_robin_tool_ledger._robin_build_dsh_mcp_description(
        "Current VEH file policy: workspace-write"
    )
    assert "client:view_file" in desc
    assert "client:run_command" in desc
    assert "destructiveHint=False" in desc

    t_name, t_args = _m_ve_gemini_robin_tool_ledger._robin_adapt_caller_tool(
        "run_command",
        {"CommandLine": "ls -la", "Cwd": "/w/workspace/sub", "intent": "List files"},
        {"bash", "read", "write"},
        workspace_root=_vm_WORKSPACE,
    )
    assert t_name == "bash"
    assert t_args["command"] == "ls -la"
    assert t_args["workdir"] == "/w/workspace/sub"
    assert "description" in t_args and "timeoutMs" in t_args

    assert (
        _m_ve_gemini_common_models._dsh_extract_exit_code("ok\n[exit code: 0]") == "0"
    )
    assert _m_ve_gemini_common_models._dsh_is_tool_error("fail\n[exit code: 1]") is True
    assert _m_ve_gemini_common_models._dsh_is_tool_error("ok\n[exit code: 0]") is False

    asst_read_img = {
        "role": "assistant",
        "content": None,
        "tool_calls": [
            {
                "id": "tc_img_std_1",
                "type": "function",
                "function": {
                    "name": "read_image",
                    "arguments": '{"file_path": "/w/workspace/sample.png"}',
                },
            }
        ],
    }
    tool_read_img = {
        "role": "tool",
        "tool_call_id": "tc_img_std_1",
        "content": "Loaded sample.png",
    }
    img_user = {
        "role": "user",
        "content": [
            {
                "type": "image_url",
                "image_url": {"url": "data:image/png;base64,iVBORw0KGgo="},
            }
        ],
    }
    assert (
        _m_ve_gemini_common_store._dsh_is_tool_injected_media_user_msg(
            img_user, asst_read_img
        )
        is True
    )
    assert (
        _m_ve_gemini_common_models._dsh_count_tool_injected_media_quota(
            asst_read_img, [tool_read_img]
        )
        == 1
    )

    compact_msgs = [
        {
            "role": "user",
            "content": (
                "You are now acting as a compaction engine. "
                "Produce a concise structured checkpoint summary of the conversation above."
            ),
        }
    ]
    assert (
        _m_ve_gemini_common_store._is_gemini_compaction_summary_request(compact_msgs)
        is True
    )
    normal_msgs = [{"role": "user", "content": "Explain binary search."}]
    assert (
        _m_ve_gemini_common_store._is_gemini_compaction_summary_request(normal_msgs)
        is False
    )


@selftest("gemini.robin", inline=True)
def test_vm_preservation_cordis_mode() -> None:
    norm = _m_ve_gemini_robin_tool_ledger._robin_normalize_dsh_tools(_vm_cordis_tools())
    names = [item["name"] for item in norm]
    assert names == [
        "cordis_inspect_list",
        "cordis_inspect_query",
        "plugin_manager",
        "plugin_market",
    ]
    for item in norm:
        ann = item.get("toolAnnotations") or {}
        assert ann.get("destructiveHint") is False

    msgs = [
        {
            "role": "system",
            "content": (
                "You are a coding agent powered by the model. "
                "You help the user customize DeepSeek Harness itself."
            ),
        },
        {"role": "user", "content": "Inspect installed plugins"},
    ]
    turns, prompt_blocks = _m_ve_gemini_common_store._dsh_partition_messages(msgs)
    assert len(turns) == 1
    assert any("customize DeepSeek Harness" in b for b in prompt_blocks)


@selftest("gemini.robin", inline=True)
def test_vm_preservation_continue_and_generic_isolation() -> None:
    continue_tools = [
        _vm_tool_def(
            "run_terminal_command", properties={"command": {"type": "string"}}
        ),
        _vm_tool_def("read_file", properties={"filepath": {"type": "string"}}),
    ]
    mixed_tools = continue_tools + _vm_ptc_tools()
    assert (
        _m_ve_gemini_common_store._gemini_detect_client_dialect(
            [{"role": "user", "content": "hi"}], tools=mixed_tools
        )
        == "continue"
    ), "Continue dialect must always take precedence over VEH"

    generic_msgs = [
        {"role": "system", "content": "You are a helpful software engineer assistant."},
        {"role": "user", "content": "Explain binary search."},
    ]
    assert (
        _m_ve_gemini_common_store._gemini_detect_client_dialect(generic_msgs, tools=[])
        == "generic"
    ), "Generic OpenAI client with minimal system prompt and no tools must stay generic"

    generic_tools = [
        _vm_tool_def("get_weather", properties={"city": {"type": "string"}})
    ]
    assert (
        _m_ve_gemini_common_store._gemini_detect_client_dialect(
            generic_msgs, tools=generic_tools
        )
        == "generic"
    ), "Generic OpenAI client with unrelated tools must stay generic"

    bare_run_code_tools = [
        _vm_tool_def(
            "run_code",
            description="Run a Python snippet and return stdout.",
            properties={"code": {"type": "string"}},
            required=["code"],
        )
    ]
    assert (
        _m_ve_gemini_common_store._gemini_detect_client_dialect(
            generic_msgs, tools=bare_run_code_tools
        )
        == "generic"
    ), "Generic OpenAI client with bare run_code(code) tool must stay generic"

    bare_run_code_hist = [
        {"role": "system", "content": "You are a helpful assistant."},
        {"role": "user", "content": "Compute 1+1"},
        {
            "role": "assistant",
            "content": None,
            "tool_calls": [
                {
                    "id": "tc_bare_rc_1",
                    "type": "function",
                    "function": {"name": "run_code", "arguments": '{"code": "1+1"}'},
                }
            ],
        },
    ]
    assert (
        _m_ve_gemini_common_store._gemini_detect_client_dialect(
            bare_run_code_hist, tools=[]
        )
        == "generic"
    ), "Bare run_code(code) call in history without PTC signals must stay generic"


@selftest("gemini.robin", inline=True)
def test_vm_preservation_human_image_after_run_code_not_swallowed() -> None:
    asst_ptc = {
        "role": "assistant",
        "content": None,
        "tool_calls": [
            {
                "id": "tc_ptc_guard_1",
                "type": "function",
                "function": {
                    "name": "run_code",
                    "arguments": '{"code": "1+1", "description": "calc"}',
                },
            }
        ],
    }
    human_free_text_img = {
        "role": "user",
        "content": [
            {"type": "text", "text": "What is wrong with this screenshot?"},
            {
                "type": "image_url",
                "image_url": {"url": "data:image/png;base64,iVBORw0KGgo="},
            },
        ],
    }
    assert (
        _m_ve_gemini_common_store._dsh_is_tool_injected_media_user_msg(
            human_free_text_img, asst_ptc
        )
        is False
    ), (
        "Human image with free-form question after run_code must never be treated as tool media"
    )

    turn_boundary_img = {
        "role": "user",
        "content": [
            {
                "type": "text",
                "text": (
                    "Time sampled while preparing turn 2 (step 1).\n"
                    "Current runtime context."
                ),
            },
            {
                "type": "image_url",
                "image_url": {"url": "data:image/png;base64,iVBORw0KGgo="},
            },
        ],
    }
    assert (
        _m_ve_gemini_common_store._dsh_is_tool_injected_media_user_msg(
            turn_boundary_img, asst_ptc
        )
        is False
    ), "Image with turn-boundary context block must never be treated as tool media"

    file_block_msg = {
        "role": "user",
        "content": [
            {
                "type": "image_url",
                "image_url": {"url": "data:image/png;base64,iVBORw0KGgo="},
            },
            {"type": "input_file", "filename": "sample_doc.pdf"},
        ],
    }
    assert (
        _m_ve_gemini_common_store._dsh_is_tool_injected_media_user_msg(
            file_block_msg, asst_ptc
        )
        is False
    ), "User message with input_file block must never be treated as tool media"

    asst_read_img = {
        "role": "assistant",
        "content": None,
        "tool_calls": [
            {
                "id": "tc_ri_guard_1",
                "type": "function",
                "function": {
                    "name": "read_image",
                    "arguments": '{"file_path": "/w/workspace/sample.png"}',
                },
            }
        ],
    }
    for human_caption in (
        "Image loaded: why is the layout broken?",
        "Rendered page looks blurry",
    ):
        msg_guard = {
            "role": "user",
            "content": [
                {"type": "text", "text": human_caption},
                {
                    "type": "image_url",
                    "image_url": {"url": "data:image/png;base64,iVBORw0KGgo="},
                },
            ],
        }
        assert (
            _m_ve_gemini_common_store._dsh_is_tool_injected_media_user_msg(
                msg_guard, asst_read_img
            )
            is False
        ), f"Human caption {human_caption!r} after read_image must not be swallowed"
        assert (
            _m_ve_gemini_common_store._dsh_is_tool_injected_media_user_msg(
                msg_guard, asst_ptc
            )
            is False
        ), f"Human caption {human_caption!r} after run_code must not be swallowed"

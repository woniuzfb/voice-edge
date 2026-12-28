"""Deterministic offline tests for read_image delta extraction, relay pipeline, and dual-path cache."""

from __future__ import annotations

import asyncio
import base64
import hashlib
import json
import re
import time
from collections.abc import Iterable
from typing import cast

import aiohttp

import ve.gemini.common.models as _m_ve_gemini_common_models
import ve.gemini.common.store as _m_ve_gemini_common_store
import ve.gemini.robin.actor as _m_ve_gemini_robin_actor
import ve.gemini.robin.auth as _m_ve_gemini_robin_auth
import ve.gemini.robin.payload as _m_ve_gemini_robin_payload
import ve.gemini.robin.projectors as _m_ve_gemini_robin_projectors
import ve.gemini.robin.relay_client as _m_ve_gemini_robin_relay_client
import ve.gemini.robin.state as _m_ve_gemini_robin_state
import ve.gemini.robin.stream_decoder as _m_ve_gemini_robin_stream_decoder
import ve.gemini.robin.tool_ledger as _m_ve_gemini_robin_tool_ledger
from ve.core.paths import _ve_get_global, _ve_patch_global
from ve.testing.registry import selftest

_RRI_PIPE_PNG_1X1_B64 = "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mNk+A8AAQUBAScY42YAAAAASUVORK5CYII="
_RRI_PIPE_PNG_DATA_URL = f"data:image/png;base64,{_RRI_PIPE_PNG_1X1_B64}"
_RRI_PIPE_EPOCH = 1700000000
_RRI_PIPE_CRED_ID = "cred_selftest_pipe_img_01"


@selftest("gemini.robin", inline=True)
def test_robin_read_image_extract_delta_attaches_images() -> None:
    """BUG_REPRO: read_image synthetic user messages attach to _ve_mcp_images cleanly without notice pollution."""
    asst_msg: dict[str, object] = {
        "role": "assistant",
        "tool_calls": [
            {
                "id": "call_img_1",
                "type": "function",
                "function": {
                    "name": "read_image",
                    "arguments": json.dumps({"file_path": "/w/workspace/sample_a.png"}),
                },
            },
            {
                "id": "call_img_2",
                "type": "function",
                "function": {
                    "name": "read_image",
                    "arguments": json.dumps({"file_path": "/w/workspace/sample_b.png"}),
                },
            },
        ],
    }
    tool_msg_1: dict[str, object] = {
        "role": "tool",
        "tool_call_id": "call_img_1",
        "name": "read_image",
        "content": "<image_read>sample_a.png 1x1</image_read>",
    }
    tool_msg_2: dict[str, object] = {
        "role": "tool",
        "tool_call_id": "call_img_2",
        "name": "read_image",
        "content": "<image_read>sample_b.png 1x1</image_read>",
    }
    synth_user_1: dict[str, object] = {
        "role": "user",
        "content": [
            {"type": "text", "text": "Attached image(s) from tool result:"},
            {"type": "image_url", "image_url": {"url": _RRI_PIPE_PNG_DATA_URL}},
        ],
    }
    synth_user_2: dict[str, object] = {
        "role": "user",
        "content": [
            {"type": "text", "text": "Attached image(s) from tool result:"},
            {"type": "image_url", "image_url": {"url": _RRI_PIPE_PNG_DATA_URL}},
            {"type": "image_url", "image_url": {"url": _RRI_PIPE_PNG_DATA_URL}},
        ],
    }
    job_notice_user: dict[str, object] = {
        "role": "user",
        "content": "[Background job job_001 finished with exit code 0]",
    }
    messages: list[dict[str, object]] = [
        {"role": "user", "content": "Inspect both images"},
        asst_msg,
        tool_msg_1,
        synth_user_1,
        tool_msg_2,
        synth_user_2,
        job_notice_user,
    ]
    pending_calls: list[dict[str, object]] = [
        {"id": "call_img_1", "name": "read_image"},
        {"id": "call_img_2", "name": "read_image"},
    ]
    extracted = _m_ve_gemini_robin_actor._robin_extract_delta_tool_outputs(
        messages, pending_tool_calls=pending_calls
    )
    assert len(extracted) == 2
    imgs_1 = extracted[0].get("_ve_mcp_images")
    imgs_2 = extracted[1].get("_ve_mcp_images")
    assert isinstance(imgs_1, list) and len(imgs_1) == 1
    assert isinstance(imgs_2, list) and len(imgs_2) == 2
    assert imgs_1[0]["mime_type"] == "image/png"
    assert imgs_1[0]["data_b64"] == _RRI_PIPE_PNG_1X1_B64
    for item in extracted:
        notice_str = str(item.get("_spliced_user_notice") or "")
        assert "Attached image(s) from tool result:" not in notice_str

    tv = _m_ve_gemini_robin_payload._gemini_parse_transcript(messages)
    assert all(
        "Attached image(s) from tool result:" not in t
        for t in tv.tail_spliced_user_texts
    )
    assert any("Background job job_001" in t for t in tv.tail_spliced_user_texts)
    assert tv.tail_human_attachments == []

    # Mixed view_file(text.py) + view_file(pic.png) in same batch: image binds ONLY to pic.png
    mixed_asst: dict[str, object] = {
        "role": "assistant",
        "tool_calls": [
            {
                "id": "call_vf_text",
                "type": "function",
                "function": {
                    "name": "client:view_file",
                    "arguments": json.dumps({"AbsolutePath": "/w/workspace/main.py"}),
                },
            },
            {
                "id": "call_vf_img",
                "type": "function",
                "function": {
                    "name": "client:view_file",
                    "arguments": json.dumps({"AbsolutePath": "/w/workspace/pic.png"}),
                },
            },
        ],
    }
    mixed_msgs: list[dict[str, object]] = [
        {"role": "user", "content": "Read text and image"},
        mixed_asst,
        {
            "role": "tool",
            "tool_call_id": "call_vf_text",
            "name": "client:view_file",
            "content": "print('hello')",
        },
        {
            "role": "tool",
            "tool_call_id": "call_vf_img",
            "name": "client:view_file",
            "content": "Image loaded: pic.png",
        },
        {
            "role": "user",
            "content": [
                {"type": "text", "text": "Attached image(s) from tool result:"},
                {"type": "image_url", "image_url": {"url": _RRI_PIPE_PNG_DATA_URL}},
            ],
        },
    ]
    mixed_ext = _m_ve_gemini_robin_actor._robin_extract_delta_tool_outputs(
        mixed_msgs, pending_tool_calls=None
    )
    assert len(mixed_ext) == 2
    assert mixed_ext[0].get("_ve_mcp_images") is None
    assert isinstance(mixed_ext[1].get("_ve_mcp_images"), list)
    assert len(mixed_ext[1]["_ve_mcp_images"]) == 1

    # Failed read_image (is_error=True and JSON {"error": ...}) + successful read_image(ok.png)
    fail_asst: dict[str, object] = {
        "role": "assistant",
        "tool_calls": [
            {
                "id": "call_fail_1",
                "type": "function",
                "function": {
                    "name": "read_image",
                    "arguments": json.dumps({"file_path": "/w/workspace/missing1.png"}),
                },
            },
            {
                "id": "call_fail_2",
                "type": "function",
                "function": {
                    "name": "read_image",
                    "arguments": json.dumps({"file_path": "/w/workspace/missing2.png"}),
                },
            },
            {
                "id": "call_ok_3",
                "type": "function",
                "function": {
                    "name": "read_image",
                    "arguments": json.dumps({"file_path": "/w/workspace/ok.png"}),
                },
            },
        ],
    }
    fail_tool_msgs: list[dict[str, object]] = [
        {
            "role": "tool",
            "tool_call_id": "call_fail_1",
            "name": "read_image",
            "is_error": True,
            "content": "failed to read image",
        },
        {
            "role": "tool",
            "tool_call_id": "call_fail_2",
            "name": "read_image",
            "content": json.dumps({"error": "file not accessible"}),
        },
        {
            "role": "tool",
            "tool_call_id": "call_ok_3",
            "name": "read_image",
            "content": "Image loaded: ok.png",
        },
    ]
    assert (
        _m_ve_gemini_common_models._dsh_count_tool_injected_media_quota(
            fail_asst, fail_tool_msgs
        )
        == 1
    )
    fail_msgs: list[dict[str, object]] = [
        {"role": "user", "content": "Read three images"},
        fail_asst,
        *fail_tool_msgs,
        {
            "role": "user",
            "content": [
                {"type": "text", "text": "Attached image(s) from tool result:"},
                {"type": "image_url", "image_url": {"url": _RRI_PIPE_PNG_DATA_URL}},
            ],
        },
    ]
    fail_ext = _m_ve_gemini_robin_actor._robin_extract_delta_tool_outputs(
        fail_msgs, pending_tool_calls=None
    )
    assert len(fail_ext) == 3
    assert fail_ext[0].get("_ve_mcp_images") is None
    assert fail_ext[1].get("_ve_mcp_images") is None
    assert isinstance(fail_ext[2].get("_ve_mcp_images"), list)
    assert len(fail_ext[2]["_ve_mcp_images"]) == 1

    # client:execute_mcp(ToolName="read_image") end-to-end across models, store, and actor
    mcp_asst: dict[str, object] = {
        "role": "assistant",
        "tool_calls": [
            {
                "id": "call_mcp_other",
                "type": "function",
                "function": {
                    "name": "client:execute_mcp",
                    "arguments": json.dumps(
                        {"ServerName": "veh", "ToolName": "read", "Arguments": {}}
                    ),
                },
            },
            {
                "id": "call_mcp_read_img",
                "type": "function",
                "function": {
                    "name": "client:execute_mcp",
                    "arguments": json.dumps(
                        {
                            "ServerName": "veh",
                            "ToolName": "read_image",
                            "Arguments": {"file_path": "/w/workspace/pic.png"},
                        }
                    ),
                },
            },
        ],
    }
    mcp_tool_msgs: list[dict[str, object]] = [
        {
            "role": "tool",
            "tool_call_id": "call_mcp_other",
            "name": "client:execute_mcp",
            "content": "plain text",
        },
        {
            "role": "tool",
            "tool_call_id": "call_mcp_read_img",
            "name": "client:execute_mcp",
            "content": "Image loaded: pic.png",
        },
    ]
    mcp_synth_user: dict[str, object] = {
        "role": "user",
        "content": [
            {"type": "text", "text": "Attached image(s) from tool result:"},
            {"type": "image_url", "image_url": {"url": _RRI_PIPE_PNG_DATA_URL}},
        ],
    }
    assert (
        _m_ve_gemini_common_models._dsh_count_tool_injected_media_quota(
            mcp_asst, mcp_tool_msgs
        )
        == 1
    )
    assert (
        _m_ve_gemini_common_store._dsh_is_tool_injected_media_user_msg(
            mcp_synth_user, mcp_asst
        )
        is True
    )
    mcp_msgs: list[dict[str, object]] = [
        {"role": "user", "content": "Inspect via execute_mcp"},
        mcp_asst,
        *mcp_tool_msgs,
        mcp_synth_user,
    ]
    mcp_ext = _m_ve_gemini_robin_actor._robin_extract_delta_tool_outputs(
        mcp_msgs,
        pending_tool_calls=[
            {
                "id": "call_mcp_other",
                "name": "client:execute_mcp",
                "_mcp_tool": "read",
            },
            {
                "id": "call_mcp_read_img",
                "name": "client:execute_mcp",
                "_mcp_tool": "read_image",
            },
        ],
    )
    assert len(mcp_ext) == 2
    assert mcp_ext[0].get("_ve_mcp_images") is None
    assert isinstance(mcp_ext[1].get("_ve_mcp_images"), list)
    assert len(mcp_ext[1]["_ve_mcp_images"]) == 1


@selftest("gemini.robin", inline=True)
def test_robin_read_image_mcp_content_blocks() -> None:
    """BUG_REPRO & PRESERVATION: MCP relay emits ImageContent without polluting projected_dict or ERT frames."""
    item_with_img: dict[str, object] = {
        "tool_call_id": "call_img_mcp",
        "name": "read_image",
        "_orig_call_name": "execute_mcp",
        "_mcp_server": "veh",
        "_mcp_tool": "read_image",
        "output": "<image_read>sample.png 1x1</image_read>",
        "_ve_mcp_images": [
            {"mime_type": "image/png", "data_b64": _RRI_PIPE_PNG_1X1_B64}
        ],
    }
    projected = _m_ve_gemini_robin_payload._robin_project_tool_result_dict(
        item_with_img
    )
    assert "_ve_mcp_images" not in projected
    assert _RRI_PIPE_PNG_1X1_B64 not in json.dumps(projected, ensure_ascii=False)

    ert_frame = (
        _m_ve_gemini_robin_payload._robin_build_execute_remote_tools_result_frame(
            name="read_image",
            call_id="call_img_mcp",
            response_dict={
                "output": "ok",
                "_ve_mcp_images": [
                    {"mime_type": "image/png", "data_b64": _RRI_PIPE_PNG_1X1_B64}
                ],
            },
        )
    )
    assert _RRI_PIPE_PNG_1X1_B64.encode("ascii") not in ert_frame

    plain_mcp = _m_ve_gemini_robin_relay_client._relay_mcp_tool_result(projected)
    assert plain_mcp["isError"] is False
    assert len(plain_mcp["content"]) == 1
    assert plain_mcp["content"][0]["type"] == "text"

    img_mcp = _m_ve_gemini_robin_relay_client._relay_mcp_tool_result(
        projected,
        images=[{"mime_type": "image/png", "data_b64": _RRI_PIPE_PNG_1X1_B64}],
    )
    assert len(img_mcp["content"]) == 2
    assert img_mcp["content"][0]["type"] == "text"
    assert img_mcp["content"][1] == {
        "type": "image",
        "data": _RRI_PIPE_PNG_1X1_B64,
        "mimeType": "image/png",
    }

    async def _check_settle() -> None:
        fut = _m_ve_gemini_robin_relay_client._relay_open_waiter("job_selftest_img_1")
        try:
            assert fut is not None
            ok = _m_ve_gemini_robin_relay_client._relay_settle(
                "job_selftest_img_1",
                projected,
                is_error=False,
                images=[{"mime_type": "image/png", "data_b64": _RRI_PIPE_PNG_1X1_B64}],
            )
            assert ok is True
            settled = await fut
            assert "_ve_mcp_images" not in settled["result"]
            assert settled["images"] == [
                {"mime_type": "image/png", "data_b64": _RRI_PIPE_PNG_1X1_B64}
            ]
        finally:
            _m_ve_gemini_robin_relay_client._relay_drop_waiter("job_selftest_img_1")

    asyncio.run(_check_settle())


@selftest("gemini.robin", inline=True)
def test_robin_read_image_preservation_malformed_and_human_image() -> None:
    """PRESERVATION: malformed data URLs are skipped and human images after errored read_image are preserved."""
    bad_msg: dict[str, object] = {
        "role": "user",
        "content": [
            {
                "type": "image_url",
                "image_url": {"url": "https://example.invalid/a.png"},
            },
            {
                "type": "image_url",
                "image_url": {"url": "data:text/plain;base64,SGVsbG8="},
            },
            {
                "type": "image_url",
                "image_url": {"url": "data:image/png;base64,%%%NOT_B64%%%"},
            },
            {"type": "image_url", "image_url": {"url": "data:image/png;base64,"}},
            {"type": "image_url", "image_url": {"url": _RRI_PIPE_PNG_DATA_URL}},
        ],
    }
    extracted_imgs = _m_ve_gemini_robin_payload._dsh_extract_message_data_url_images(
        bad_msg
    )
    assert extracted_imgs == [
        {"mime_type": "image/png", "data_b64": _RRI_PIPE_PNG_1X1_B64}
    ]

    errored_messages: list[dict[str, object]] = [
        {"role": "user", "content": "Read image"},
        {
            "role": "assistant",
            "tool_calls": [
                {
                    "id": "call_err_1",
                    "type": "function",
                    "function": {
                        "name": "read_image",
                        "arguments": json.dumps(
                            {"file_path": "/w/workspace/missing.png"}
                        ),
                    },
                }
            ],
        },
        {
            "role": "tool",
            "tool_call_id": "call_err_1",
            "name": "read_image",
            "content": "Error: file not found",
        },
        {
            "role": "user",
            "content": [
                {"type": "image_url", "image_url": {"url": _RRI_PIPE_PNG_DATA_URL}},
            ],
        },
    ]
    tv = _m_ve_gemini_robin_payload._gemini_parse_transcript(errored_messages)
    assert len(tv.tail_human_attachments) == 1
    assert "[attachment]" in tv.tail_spliced_user_texts


@selftest("gemini.robin", inline=True)
def test_robin_read_image_relay_end_to_end_pipeline() -> None:
    """BUG_REPRO: _reconcile_regular_tool_output -> _RobinRelayDelivery.images -> _relay_finalize_tool_submit -> _relay_mcp_tools_call."""
    recorded_payload_lens: list[int] = []
    orig_emit = _ve_get_global("_emit_tool_call_event")

    def _spy_emit(
        session_id: str,
        *,
        phase: str,
        **kwargs: object,
    ) -> None:
        _ = session_id
        if phase == "relay_http_done":
            pl = kwargs.get("payload_len")
            if isinstance(pl, int):
                recorded_payload_lens.append(pl)

    async def _scenario() -> None:
        run = _m_ve_gemini_robin_projectors._RobinRunState(
            run_id="run_riug_relay_e2e",
            session_key="sk_riug_relay_e2e",
            client_session_id="sid_riug_relay_e2e",
            principal_id=_RRI_PIPE_CRED_ID,
            execution_state="RUNNING",
            dsh_tools=[
                {
                    "type": "function",
                    "function": {
                        "name": "read_image",
                        "description": "Read image",
                        "parameters": {
                            "type": "object",
                            "properties": {"file_path": {"type": "string"}},
                            "required": ["file_path"],
                        },
                    },
                }
            ],
        )
        dec = _m_ve_gemini_robin_stream_decoder._RobinStreamDecoder(
            "chatcmpl-riug-relay",
            1700000000,
            "gemini-3-pro",
            run=run,
            dsh_tools=run.dsh_tools,
        )

        class _FakeSess:
            closed = False

            async def close(self) -> None:
                self.closed = True

        class _FakeResp:
            keep_open = True

            def release(self) -> None:
                pass

        actor = _m_ve_gemini_robin_actor._RobinRunActor(
            session_id="sid_riug_relay_e2e",
            session_key="sk_riug_relay_e2e",
            boot_key="bk_riug_relay_e2e",
            full_key="fk_riug_relay_e2e",
            http_session=cast(aiohttp.ClientSession, _FakeSess()),
            response=_FakeResp(),
            iterator=None,
            decoder=dec,
            run=run,
            conversation_id="c_riug_relay_e2e",
            request_id="r_riug_relay_e2e",
            response_id="",
            op_id="",
            mux_queue=asyncio.Queue(),
            credential_id=_RRI_PIPE_CRED_ID,
            access_token="tok_selftest_usage_01",
            has_robin_tools=True,
        )
        _m_ve_gemini_robin_state._robin_register_active_run(run)
        with _m_ve_gemini_robin_relay_client._RELAY_REGISTRY_LOCK:
            saved_relay_runs = dict(_m_ve_gemini_robin_relay_client._RELAY_ACTIVE_RUNS)
            saved_relay_actors = dict(
                _m_ve_gemini_robin_relay_client._RELAY_ACTIVE_ACTORS
            )
            _m_ve_gemini_robin_relay_client._RELAY_ACTIVE_RUNS.clear()
            _m_ve_gemini_robin_relay_client._RELAY_ACTIVE_ACTORS.clear()
        _m_ve_gemini_robin_relay_client._relay_bind_active_run(run, actor)
        try:
            call_task = asyncio.create_task(
                _m_ve_gemini_robin_relay_client._relay_mcp_tools_call(
                    "read_image",
                    {"file_path": "/w/workspace/sample.png"},
                    rpc_id=42,
                    http_id="http_riug_1",
                    connection_id="conn_riug_1",
                    abort_evt=None,
                )
            )
            # Wait until actor receives the dispatched tool call
            for _ in range(50):
                if actor.pending_tool_calls or call_task.done():
                    break
                await asyncio.sleep(0.01)
            assert actor.pending_tool_calls, (
                f"expected pending_tool_calls, task_done={call_task.done()} "
                f"res={call_task.result() if call_task.done() else None!r}"
            )
            tc_id = str(actor.pending_tool_calls[0]["id"])
            inv = run.tool_ledger.by_public_id[tc_id]

            # Build real delta output with synthetic image message and reconcile through actor
            msgs: list[dict[str, object]] = [
                {"role": "user", "content": "Inspect image"},
                {
                    "role": "assistant",
                    "tool_calls": [
                        {
                            "id": tc_id,
                            "type": "function",
                            "function": {
                                "name": "read_image",
                                "arguments": json.dumps(
                                    {"file_path": "/w/workspace/sample.png"}
                                ),
                            },
                        }
                    ],
                },
                {
                    "role": "tool",
                    "tool_call_id": tc_id,
                    "name": "read_image",
                    "content": "<image_read>sample.png 1x1</image_read>",
                },
                {
                    "role": "user",
                    "content": [
                        {"type": "text", "text": "Attached image(s) from tool result:"},
                        {
                            "type": "image_url",
                            "image_url": {"url": _RRI_PIPE_PNG_DATA_URL},
                        },
                    ],
                },
            ]
            extracted = _m_ve_gemini_robin_actor._robin_extract_delta_tool_outputs(
                msgs, pending_tool_calls=actor.pending_tool_calls
            )
            assert len(extracted) == 1
            rec_state = _m_ve_gemini_robin_actor._RobinRunActor._ReconcileDshState(
                pending=list(actor.pending_tool_calls),
                ledger=run.tool_ledger,
                rec=_m_ve_gemini_robin_tool_ledger._RobinToolOutputReconcile(),
            )
            actor._reconcile_regular_tool_output(
                rec_state,
                tc_id,
                "",
                str(extracted[0].get("output") or ""),
                extracted[0],
                inv,
                is_relay=True,
            )
            assert len(rec_state.rec.relay_deliveries) == 1
            assert rec_state.rec.relay_deliveries[0].images == [
                {"mime_type": "image/png", "data_b64": _RRI_PIPE_PNG_1X1_B64}
            ]
            actor._relay_finalize_tool_submit(rec_state.rec)
            status_code, _hdrs, raw_json = await call_task
            assert status_code == 200
            parsed_rpc = json.loads(raw_json.decode("utf-8"))
            content_blocks = parsed_rpc["result"]["content"]
            assert len(content_blocks) == 2
            assert content_blocks[0]["type"] == "text"
            assert _RRI_PIPE_PNG_1X1_B64 not in content_blocks[0]["text"]
            assert content_blocks[1] == {
                "type": "image",
                "data": _RRI_PIPE_PNG_1X1_B64,
                "mimeType": "image/png",
            }
            assert recorded_payload_lens
            assert recorded_payload_lens[-1] < len(content_blocks[0]["text"]) + 10
        finally:
            _m_ve_gemini_robin_state._robin_unregister_active_run(
                run.run_id, record_ended=False
            )
            _m_ve_gemini_robin_relay_client._relay_clear_active_run(run)
            with _m_ve_gemini_robin_relay_client._RELAY_REGISTRY_LOCK:
                _m_ve_gemini_robin_relay_client._RELAY_ACTIVE_RUNS.clear()
                _m_ve_gemini_robin_relay_client._RELAY_ACTIVE_RUNS.update(
                    saved_relay_runs
                )
                _m_ve_gemini_robin_relay_client._RELAY_ACTIVE_ACTORS.clear()
                _m_ve_gemini_robin_relay_client._RELAY_ACTIVE_ACTORS.update(
                    saved_relay_actors
                )

    _ve_patch_global("_emit_tool_call_event", _spy_emit)
    try:
        asyncio.run(_scenario())
    finally:
        _ve_patch_global("_emit_tool_call_event", orig_emit)


@selftest("gemini.robin", inline=True)
def test_robin_dual_path_upload_cache_orthogonality() -> None:
    """BUG_REPRO + PRESERVATION: Path 1 (human ProcessFile) and Path 2 (ERT upload-only) never pollute _ROBIN_UPLOADED_FILE_CACHE."""
    orig_process_file = _ve_get_global("_robin_call_process_file")
    tok_orth = "tok_selftest_dual_path_orth_01"
    acct_key = _m_ve_gemini_robin_auth._robin_account_key(tok_orth)
    raw_png = base64.b64decode(_RRI_PIPE_PNG_1X1_B64)
    digest_png = hashlib.sha256(raw_png).hexdigest()
    raw_png_2 = raw_png + b"\x00"
    digest_png_2 = hashlib.sha256(raw_png_2).hexdigest()
    raw_png_3 = raw_png + b"\x01"
    digest_png_3 = hashlib.sha256(raw_png_3).hexdigest()

    class _FakeRespCtx:
        def __init__(
            self,
            status: int,
            body: bytes,
            headers: dict[str, str],
            *,
            on_aenter: asyncio.Event | None = None,
            wait_gate: asyncio.Event | None = None,
        ) -> None:
            self.status = status
            self._body = body
            self.headers = headers
            self._on_aenter = on_aenter
            self._wait_gate = wait_gate

        async def __aenter__(self) -> _FakeRespCtx:
            if self._on_aenter is not None:
                self._on_aenter.set()
            if self._wait_gate is not None:
                await self._wait_gate.wait()
            return self

        async def __aexit__(self, *_exc: object) -> None:
            return None

        async def read(self) -> bytes:
            return self._body

    class _FakeUploadSession:
        def __init__(self) -> None:
            self.post_count = 0
            self.put_count = 0
            self.closed = False
            self.next_put_entered: asyncio.Event | None = None
            self.next_put_gate: asyncio.Event | None = None

        def post(
            self,
            url: str,
            *,
            data: bytes = b"",
            headers: dict[str, str] | None = None,
            skip_auto_headers: Iterable[str] | None = None,
            timeout: aiohttp.ClientTimeout | None = None,
        ) -> _FakeRespCtx:
            _ = (url, data, headers, skip_auto_headers, timeout)
            self.post_count += 1
            return _FakeRespCtx(
                200,
                b"",
                {"x-goog-upload-url": "https://upload.example.invalid/?upload_id=u1"},
            )

        def put(
            self,
            url: str,
            *,
            data: bytes = b"",
            headers: dict[str, str] | None = None,
            skip_auto_headers: Iterable[str] | None = None,
            timeout: aiohttp.ClientTimeout | None = None,
        ) -> _FakeRespCtx:
            _ = (url, data, headers, skip_auto_headers, timeout)
            self.put_count += 1
            on_aenter = self.next_put_entered
            wait_gate = self.next_put_gate
            self.next_put_entered = None
            self.next_put_gate = None
            return _FakeRespCtx(
                200,
                f"/contrib_service/ttl_1d/selftest_orth_{self.put_count:04d}".encode(
                    "utf-8"
                ),
                {},
                on_aenter=on_aenter,
                wait_gate=wait_gate,
            )

    async def _scenario() -> None:
        pf_calls: list[str] = []

        async def _fake_pf(
            session: object,
            access_token: str,
            spec: _m_ve_gemini_common_models._RobinAttachmentSpec,
            *,
            device_id: str,
            bard_mode_id: str | None = None,
            server_token: str = "",
            session_id: str = "default",
        ) -> str:
            _ = (
                session,
                access_token,
                device_id,
                bard_mode_id,
                server_token,
                session_id,
            )
            pf_calls.append(spec.blob_id)
            return f"ck_selftest_{len(pf_calls):04d}"

        _ve_patch_global("_robin_call_process_file", _fake_pf)
        fake_sess = _FakeUploadSession()
        spec_a = _m_ve_gemini_common_models._RobinAttachmentSpec(
            file_name="sample_image.png",
            mime_type="image/png",
            raw_bytes=raw_png,
            file_type=1,
        )

        # Case A: Path 2 first (run_process_file=False) -> writes (blob_id, "", ts); then Path 1 reuses blob_id and MUST call ProcessFile
        res_p2 = await _m_ve_gemini_robin_auth._robin_upload_and_process_single_file(
            cast(aiohttp.ClientSession, fake_sess),
            tok_orth,
            spec_a,
            device_id="dev_orth",
            run_process_file=False,
        )
        assert res_p2.blob_id == "/contrib_service/ttl_1d/selftest_orth_0001"
        assert res_p2.cache_key == ""
        assert fake_sess.post_count == 1 and fake_sess.put_count == 1
        assert len(pf_calls) == 0

        res_p1 = await _m_ve_gemini_robin_auth._robin_upload_and_process_single_file(
            cast(aiohttp.ClientSession, fake_sess),
            tok_orth,
            spec_a,
            device_id="dev_orth",
            run_process_file=True,
        )
        assert res_p1.blob_id == res_p2.blob_id
        assert res_p1.cache_key == "ck_selftest_0001"
        assert fake_sess.post_count == 1 and fake_sess.put_count == 1
        assert pf_calls == [res_p2.blob_id]

        # Case B: Reverse order (Path 1 already cached with non-empty cache_key) -> Path 2 hits cache (0 network) & preserves cache_key
        res_p2_again = (
            await _m_ve_gemini_robin_auth._robin_upload_and_process_single_file(
                cast(aiohttp.ClientSession, fake_sess),
                tok_orth,
                spec_a,
                device_id="dev_orth",
                run_process_file=False,
            )
        )
        assert res_p2_again.blob_id == res_p2.blob_id
        assert fake_sess.post_count == 1 and fake_sess.put_count == 1
        assert len(pf_calls) == 1
        with _m_ve_gemini_robin_auth._ROBIN_UPLOADED_FILE_CACHE_LOCK:
            cached_after = _m_ve_gemini_robin_auth._ROBIN_UPLOADED_FILE_CACHE.get(
                (acct_key, digest_png)
            )
        assert cached_after is not None and cached_after[1] == "ck_selftest_0001"

        # Case C1: Real concurrent interleaving — Path 2 misses empty cache, pauses inside PUT while Path 1 populates non-expired non-empty cache_key, then Path 2 finishes PUT and enters write-back guard without overwriting Path 1 entry
        spec_b_p2 = _m_ve_gemini_common_models._RobinAttachmentSpec(
            file_name="sample_image_2.png",
            mime_type="image/png",
            raw_bytes=raw_png_2,
            file_type=1,
        )
        spec_b_p1 = _m_ve_gemini_common_models._RobinAttachmentSpec(
            file_name="sample_image_2.png",
            mime_type="image/png",
            raw_bytes=raw_png_2,
            file_type=1,
        )
        put_entered_c1 = asyncio.Event()
        allow_put_finish_c1 = asyncio.Event()
        fake_sess.next_put_entered = put_entered_c1
        fake_sess.next_put_gate = allow_put_finish_c1
        put_before_c1 = fake_sess.put_count
        task_p2_race = asyncio.create_task(
            _m_ve_gemini_robin_auth._robin_upload_and_process_single_file(
                cast(aiohttp.ClientSession, fake_sess),
                tok_orth,
                spec_b_p2,
                device_id="dev_orth",
                run_process_file=False,
            )
        )
        await put_entered_c1.wait()
        assert fake_sess.put_count == put_before_c1 + 1
        res_b_p1 = await _m_ve_gemini_robin_auth._robin_upload_and_process_single_file(
            cast(aiohttp.ClientSession, fake_sess),
            tok_orth,
            spec_b_p1,
            device_id="dev_orth",
            run_process_file=True,
        )
        assert res_b_p1.cache_key == "ck_selftest_0002"
        assert fake_sess.put_count == put_before_c1 + 2
        allow_put_finish_c1.set()
        res_b_p2 = await task_p2_race
        assert res_b_p2.blob_id == "/contrib_service/ttl_1d/selftest_orth_0002"
        assert res_b_p2.blob_id != res_b_p1.blob_id
        assert res_b_p2.cache_key == ""
        with _m_ve_gemini_robin_auth._ROBIN_UPLOADED_FILE_CACHE_LOCK:
            cached_b = _m_ve_gemini_robin_auth._ROBIN_UPLOADED_FILE_CACHE.get(
                (acct_key, digest_png_2)
            )
        assert (
            cached_b is not None
            and cached_b[0] == res_b_p1.blob_id
            and cached_b[1] == "ck_selftest_0002"
        )

        # Case C2: Positive control on write-back TTL check — expired non-empty cache_key entry MUST be overwritten by Path 2 write-back
        limits_c2 = _m_ve_gemini_robin_auth._robin_account_upload_limits(tok_orth)
        cache_ttl_c2 = float(
            limits_c2.get("cache_ttl_seconds")
            or _m_ve_gemini_common_models.GEMINI_ROBIN_UPLOAD_CACHE_TTL_SECONDS
        )
        spec_c_p2 = _m_ve_gemini_common_models._RobinAttachmentSpec(
            file_name="sample_image_3.png",
            mime_type="image/png",
            raw_bytes=raw_png_3,
            file_type=1,
        )
        put_entered_c2 = asyncio.Event()
        allow_put_finish_c2 = asyncio.Event()
        fake_sess.next_put_entered = put_entered_c2
        fake_sess.next_put_gate = allow_put_finish_c2
        put_before_c2 = fake_sess.put_count
        task_p2_expired = asyncio.create_task(
            _m_ve_gemini_robin_auth._robin_upload_and_process_single_file(
                cast(aiohttp.ClientSession, fake_sess),
                tok_orth,
                spec_c_p2,
                device_id="dev_orth",
                run_process_file=False,
            )
        )
        await put_entered_c2.wait()
        expired_ts = time.monotonic() - cache_ttl_c2 - 10.0
        with _m_ve_gemini_robin_auth._ROBIN_UPLOADED_FILE_CACHE_LOCK:
            _m_ve_gemini_robin_auth._ROBIN_UPLOADED_FILE_CACHE[
                (acct_key, digest_png_3)
            ] = (
                "/contrib_service/ttl_1d/selftest_expired_0001",
                "ck_selftest_expired_0001",
                expired_ts,
            )
        allow_put_finish_c2.set()
        res_c_p2 = await task_p2_expired
        assert fake_sess.put_count == put_before_c2 + 1
        assert res_c_p2.blob_id == "/contrib_service/ttl_1d/selftest_orth_0004"
        assert res_c_p2.cache_key == ""
        with _m_ve_gemini_robin_auth._ROBIN_UPLOADED_FILE_CACHE_LOCK:
            cached_c = _m_ve_gemini_robin_auth._ROBIN_UPLOADED_FILE_CACHE.get(
                (acct_key, digest_png_3)
            )
        assert (
            cached_c is not None
            and cached_c[0] == res_c_p2.blob_id
            and cached_c[1] == ""
            and cached_c[2] > expired_ts
        )

        # Case D: Mixed 3-turn session transcript orthogonality (Human image -> tool read_image -> Human image)
        mixed_msgs: list[dict[str, object]] = [
            {
                "role": "user",
                "content": [
                    {"type": "text", "text": "Look at my upload"},
                    {"type": "image_url", "image_url": {"url": _RRI_PIPE_PNG_DATA_URL}},
                ],
            },
            {
                "role": "assistant",
                "content": "",
                "tool_calls": [
                    {
                        "id": "call_mix_t2",
                        "type": "function",
                        "function": {"name": "read_image", "arguments": "{}"},
                    }
                ],
            },
            {
                "role": "tool",
                "tool_call_id": "call_mix_t2",
                "name": "read_image",
                "content": "Loaded sample_image.png",
            },
            {
                "role": "user",
                "content": [
                    {"type": "image_url", "image_url": {"url": _RRI_PIPE_PNG_DATA_URL}}
                ],
            },
            {
                "role": "user",
                "content": [
                    {"type": "text", "text": "And compare with this human image"},
                    {"type": "image_url", "image_url": {"url": _RRI_PIPE_PNG_DATA_URL}},
                ],
            },
        ]
        parsed_mix = _m_ve_gemini_robin_payload._gemini_parse_transcript(mixed_msgs)
        # Only the final human image enters tail_human_attachments; tool-injected image is excluded
        assert len(parsed_mix.tail_human_attachments) == 1
        assert "compare with this human image" in " ".join(
            parsed_mix.tail_human_user_texts
        )

    try:
        with _m_ve_gemini_robin_auth._ROBIN_UPLOADED_FILE_CACHE_LOCK:
            _m_ve_gemini_robin_auth._ROBIN_UPLOADED_FILE_CACHE.pop(
                (acct_key, digest_png), None
            )
            _m_ve_gemini_robin_auth._ROBIN_UPLOADED_FILE_CACHE.pop(
                (acct_key, digest_png_2), None
            )
            _m_ve_gemini_robin_auth._ROBIN_UPLOADED_FILE_CACHE.pop(
                (acct_key, digest_png_3), None
            )
        asyncio.run(_scenario())
    finally:
        with _m_ve_gemini_robin_auth._ROBIN_UPLOADED_FILE_CACHE_LOCK:
            _m_ve_gemini_robin_auth._ROBIN_UPLOADED_FILE_CACHE.pop(
                (acct_key, digest_png), None
            )
            _m_ve_gemini_robin_auth._ROBIN_UPLOADED_FILE_CACHE.pop(
                (acct_key, digest_png_2), None
            )
            _m_ve_gemini_robin_auth._ROBIN_UPLOADED_FILE_CACHE.pop(
                (acct_key, digest_png_3), None
            )
        _ve_patch_global("_robin_call_process_file", orig_process_file)


@selftest("gemini.robin", inline=True)
def test_robin_relay_read_image_clean_result_and_telemetry() -> None:
    """BUG_REPRO + PRESERVATION: relay instructions/catalog/result stay clean without client:view_file or visual_delivery_note, while preserving ImageContent and sanitized telemetry."""
    # 1. VE_RELAY_MCP_INSTRUCTIONS has no client:view_file guidance and stays lexically clean
    instr = _m_ve_gemini_robin_relay_client.VE_RELAY_MCP_INSTRUCTIONS
    assert "client:view_file" not in instr
    assert re.search(r"\bveh\b", instr, re.IGNORECASE) is None
    assert re.search(r"\b(?:do\s+not|avoid)\b", instr, re.IGNORECASE) is None

    # 2. _relay_mcp_tool_catalog keeps original read_image description untouched
    ledger = _m_ve_gemini_robin_tool_ledger._RobinToolLedger(run_id="run_rel_tel_01")
    ledger.dsh_tools = [
        {
            "type": "function",
            "function": {
                "name": "read_image",
                "description": "Read a local raster image.",
                "parameters": {
                    "type": "object",
                    "properties": {"file_path": {"type": "string"}},
                    "required": ["file_path"],
                },
            },
        }
    ]
    ledger.normalized_mcp_tools = [
        {"name": "read_image", "description": "Read a local raster image."}
    ]
    catalog = _m_ve_gemini_robin_relay_client._relay_mcp_tool_catalog(ledger)
    read_img_entries = [t for t in catalog if t["name"] == "read_image"]
    assert len(read_img_entries) == 1
    assert str(read_img_entries[0]["description"]) == "Read a local raster image."
    assert "client:view_file" not in str(read_img_entries[0]["description"])

    # 3. _relay_mcp_tool_result returns clean JSON without visual_delivery_note and appends ImageContent
    caller_dict: dict[str, object] = {"output": "Loaded sample_image.png"}
    res_with_img = _m_ve_gemini_robin_relay_client._relay_mcp_tool_result(
        caller_dict,
        is_error=False,
        images=[{"mime_type": "image/png", "data_b64": _RRI_PIPE_PNG_1X1_B64}],
    )
    assert "visual_delivery_note" not in caller_dict
    assert len(res_with_img["content"]) == 2
    assert res_with_img["content"][1]["type"] == "image"
    assert res_with_img["content"][1]["data"] == _RRI_PIPE_PNG_1X1_B64
    parsed_text = json.loads(res_with_img["content"][0]["text"])
    assert parsed_text == {"output": "Loaded sample_image.png"}
    assert "visual_delivery_note" not in parsed_text

    # 4. _emit_relay_done records integer image_count & image_b64_bytes with zero base64 leakage
    orig_emit = _ve_get_global("_emit_tool_call_event")
    emitted_events: list[dict[str, object]] = []

    def _capture_emit(*args: object, **kwargs: object) -> None:
        _ = args
        emitted_events.append(dict(kwargs))

    async def _run_relay_done_check() -> None:
        run = _m_ve_gemini_robin_projectors._RobinRunState(
            run_id="run_rel_tel_01",
            session_key="sk_rel_tel",
            client_session_id="sid_rel_tel_01",
            principal_id=_RRI_PIPE_CRED_ID,
            execution_state="RUNNING",
            dsh_tools=[
                {
                    "type": "function",
                    "function": {
                        "name": "read_image",
                        "description": "Read image",
                        "parameters": {
                            "type": "object",
                            "properties": {"file_path": {"type": "string"}},
                        },
                    },
                }
            ],
        )
        dec = _m_ve_gemini_robin_stream_decoder._RobinStreamDecoder(
            run.run_id,
            _RRI_PIPE_EPOCH,
            "gemini-3-pro",
            run=run,
            dsh_tools=run.dsh_tools,
        )

        class _FakeRelaySess:
            closed = False

            async def close(self) -> None:
                self.closed = True

        actor = _m_ve_gemini_robin_actor._RobinRunActor(
            session_id="sid_rel_tel_01",
            session_key="sk_rel_tel",
            boot_key="bk_rel_tel",
            full_key="fk_rel_tel",
            http_session=cast(aiohttp.ClientSession, _FakeRelaySess()),
            response=object(),
            iterator=None,
            decoder=dec,
            run=run,
            conversation_id="c_rel_tel_01",
            request_id="r_rel_tel_01",
            response_id="",
            op_id="",
            mux_queue=asyncio.Queue(),
            credential_id=_RRI_PIPE_CRED_ID,
            access_token="tok_rel_tel_01",
            has_robin_tools=True,
        )
        _m_ve_gemini_robin_state._robin_register_active_run(run)
        with _m_ve_gemini_robin_relay_client._RELAY_REGISTRY_LOCK:
            saved_relay_runs = dict(_m_ve_gemini_robin_relay_client._RELAY_ACTIVE_RUNS)
            saved_relay_actors = dict(
                _m_ve_gemini_robin_relay_client._RELAY_ACTIVE_ACTORS
            )
            _m_ve_gemini_robin_relay_client._RELAY_ACTIVE_RUNS.clear()
            _m_ve_gemini_robin_relay_client._RELAY_ACTIVE_ACTORS.clear()
        _m_ve_gemini_robin_relay_client._relay_bind_active_run(run, actor)
        call_task: asyncio.Task[tuple[int, dict[str, str], bytes]] | None = None
        try:
            call_task = asyncio.create_task(
                _m_ve_gemini_robin_relay_client._relay_mcp_tools_call(
                    "read_image",
                    {"file_path": "/w/workspace/sample_image.png"},
                    rpc_id=99,
                    http_id="http_rel_tel_1",
                    connection_id="conn_rel_tel_1",
                    abort_evt=None,
                )
            )
            for _ in range(50):
                if actor.pending_tool_calls or call_task.done():
                    break
                await asyncio.sleep(0.01)
            assert actor.pending_tool_calls
            tc_id = str(actor.pending_tool_calls[0]["id"])
            inv = run.tool_ledger.by_public_id[tc_id]
            job_id = str((inv.relay_ctx or {}).get("relay_job_id") or "")
            assert job_id
            _m_ve_gemini_robin_relay_client._relay_settle(
                job_id,
                {"output": "Loaded sample_image.png"},
                is_error=False,
                images=[{"mime_type": "image/png", "data_b64": _RRI_PIPE_PNG_1X1_B64}],
            )
            status_code, _hdrs, body_bytes = await call_task
            assert status_code == 200
            rpc_resp = json.loads(body_bytes.decode("utf-8"))
            assert rpc_resp["result"]["isError"] is False
            done_events = [
                ev for ev in emitted_events if ev.get("phase") == "relay_http_done"
            ]
            assert len(done_events) == 1
            extra = done_events[0].get("extra")
            assert isinstance(extra, dict)
            assert extra.get("image_count") == 1
            assert extra.get("image_b64_bytes") == len(_RRI_PIPE_PNG_1X1_B64)
            assert _RRI_PIPE_PNG_1X1_B64 not in json.dumps(done_events[0], default=str)
        finally:
            if call_task is not None and not call_task.done():
                call_task.cancel()
            _m_ve_gemini_robin_state._robin_unregister_active_run(
                run.run_id, record_ended=False
            )
            _m_ve_gemini_robin_relay_client._relay_clear_active_run(run)
            with _m_ve_gemini_robin_relay_client._RELAY_REGISTRY_LOCK:
                _m_ve_gemini_robin_relay_client._RELAY_ACTIVE_RUNS.clear()
                _m_ve_gemini_robin_relay_client._RELAY_ACTIVE_RUNS.update(
                    saved_relay_runs
                )
                _m_ve_gemini_robin_relay_client._RELAY_ACTIVE_ACTORS.clear()
                _m_ve_gemini_robin_relay_client._RELAY_ACTIVE_ACTORS.update(
                    saved_relay_actors
                )

    _ve_patch_global("_emit_tool_call_event", _capture_emit)
    try:
        asyncio.run(_run_relay_done_check())
    finally:
        _ve_patch_global("_emit_tool_call_event", orig_emit)

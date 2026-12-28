"""Deterministic offline tests for ERT image routing, f4 wire encoding, and ERT image uploads."""

from __future__ import annotations

import asyncio
import base64
import json
from collections.abc import Iterable
from typing import cast

import aiohttp

import ve.core.config as _m_ve_core_config
import ve.gemini.common.models as _m_ve_gemini_common_models
import ve.gemini.common.protobuf as _m_ve_gemini_common_protobuf
import ve.gemini.robin.actor as _m_ve_gemini_robin_actor
import ve.gemini.robin.auth as _m_ve_gemini_robin_auth
import ve.gemini.robin.payload as _m_ve_gemini_robin_payload
import ve.gemini.robin.projectors as _m_ve_gemini_robin_projectors
import ve.gemini.robin.relay_client as _m_ve_gemini_robin_relay_client
import ve.gemini.robin.stream_decoder as _m_ve_gemini_robin_stream_decoder
import ve.gemini.robin.tool_ledger as _m_ve_gemini_robin_tool_ledger
from ve.core.paths import _ve_get_global, _ve_patch_global
from ve.testing.registry import selftest

_RRI_ERT_PNG_1X1_B64 = "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mNk+A8AAQUBAScY42YAAAAASUVORK5CYII="
_RRI_ERT_PNG_DATA_URL = f"data:image/png;base64,{_RRI_ERT_PNG_1X1_B64}"
_RRI_ERT_EPOCH = 1700000000
_RRI_ERT_CRED_ID = "cred_selftest_ert_img_01"


@selftest("gemini.robin", inline=True)
def test_robin_view_file_raster_image_routing_and_preservation() -> None:
    """BUG_REPRO + PRESERVATION: view_file routes raster images to read_image ahead of read, excluding .svg and ranged calls."""
    full_tools = {"read", "read_image", "read_file", "read_file_range", "bash"}
    ws_root = "/w/workspace"

    # Raster images under full toolset route to read_image
    for raw_path, expected_path in (
        ("/w/workspace/sample_image.png", "/w/workspace/sample_image.png"),
        ("/w/workspace/photo.JPG", "/w/workspace/photo.JPG"),
        ("/w/workspace/pic.webp", "/w/workspace/pic.webp"),
        ("assets/chart.gif", "/w/workspace/assets/chart.gif"),
        (
            "/w/workspace/my folder/snap shot.png",
            "/w/workspace/my folder/snap shot.png",
        ),
    ):
        tool_name, adapted = _m_ve_gemini_robin_tool_ledger._robin_adapt_caller_tool(
            "view_file",
            {"AbsolutePath": raw_path},
            full_tools,
            workspace_root=ws_root,
        )
        assert tool_name == "read_image", (raw_path, tool_name, adapted)
        assert adapted == {"file_path": expected_path}, (raw_path, adapted)

    # Preservation: non-image text file, XML .svg, and ranged image calls stay on text read
    for args_case in (
        {"AbsolutePath": "/w/workspace/sample_doc.py"},
        {"AbsolutePath": "/w/workspace/diagram.svg"},
        {
            "AbsolutePath": "/w/workspace/sample_image.png",
            "StartLine": 1,
            "EndLine": 10,
        },
        {"AbsolutePath": "/w/workspace/sample_image.png", "offset": 1, "limit": 20},
    ):
        tool_name, adapted = _m_ve_gemini_robin_tool_ledger._robin_adapt_caller_tool(
            "view_file",
            args_case,
            full_tools,
            workspace_root=ws_root,
        )
        assert tool_name == "read", (args_case, tool_name, adapted)

    # Preservation: under minimal toolset (read_image + bash, no read), dead _IMAGE_PATH_EXT_RE branch is gone
    minimal_tools = {"read_image", "bash"}
    svg_tool, _ = _m_ve_gemini_robin_tool_ledger._robin_adapt_caller_tool(
        "view_file",
        {"AbsolutePath": "/w/workspace/diagram.svg"},
        minimal_tools,
        workspace_root=ws_root,
    )
    assert svg_tool == "bash", svg_tool
    ranged_tool, _ = _m_ve_gemini_robin_tool_ledger._robin_adapt_caller_tool(
        "view_file",
        {
            "AbsolutePath": "/w/workspace/sample_image.png",
            "StartLine": 1,
            "EndLine": 5,
        },
        minimal_tools,
        workspace_root=ws_root,
    )
    assert ranged_tool == "bash", ranged_tool


@selftest("gemini.robin", inline=True)
def test_robin_ert_function_response_f4_wire_encoding() -> None:
    """BUG_REPRO: ERT FunctionResponse encodes f4 repeated UserQueryAttachment without f1.f5 and strips internal keys from f3."""
    base_item: dict[str, object] = {
        "id": "call_f4_wire_01",
        "wire_call_id": "wire_f4_01",
        "wire_call_id_present": True,
        "name": "read_image",
        "_orig_call_name": "client:view_file",
        "output": "Loaded image sample_image.png (1x1).",
    }
    plain_frames = (
        _m_ve_gemini_robin_payload._robin_build_execute_remote_tools_result_frames(
            [base_item]
        )
    )
    plain_direct = (
        _m_ve_gemini_robin_payload._robin_build_execute_remote_tools_result_frame(
            name="view_file",
            call_id="wire_f4_01",
            response_dict=_m_ve_gemini_robin_payload._robin_project_tool_result_dict(
                base_item
            ),
            call_id_present=True,
            attachments=None,
        )
    )
    assert plain_frames == [plain_direct]

    rich_item: dict[str, object] = dict(base_item)
    rich_item["_ve_mcp_images"] = [
        {"mime_type": "image/png", "data_b64": _RRI_ERT_PNG_1X1_B64}
    ]
    rich_item["_robin_ert_attachments"] = [
        {
            "blob_id": "/contrib_service/ttl_1d/selftest_blob_0001",
            "mime_type": "image/png",
            "file_name": "sample_image.png",
        }
    ]
    rich_item["_robin_image_upload_note"] = "Skipped 1 oversized image."
    rich_item["_robin_harness_notice"] = "[Step Budget Notice] test notice"

    rich_frames = (
        _m_ve_gemini_robin_payload._robin_build_execute_remote_tools_result_frames(
            [rich_item]
        )
    )

    def _parse_pb(raw: bytes) -> dict[int, list[tuple[int, object]]]:
        out: dict[int, list[tuple[int, object]]] = {}
        for fnum, wtype, val in _m_ve_gemini_common_protobuf._pb_iter_fields(raw):
            out.setdefault(fnum, []).append((wtype, val))
        return out

    assert len(rich_frames) == 1
    top_fields = _parse_pb(rich_frames[0])
    f2_list = top_fields.get(2, [])
    assert len(f2_list) == 1 and isinstance(f2_list[0][1], bytes)
    inner_f2 = _parse_pb(f2_list[0][1])
    fn_resp_raw = inner_f2[1][0][1]
    assert isinstance(fn_resp_raw, bytes)
    fn_resp = _parse_pb(fn_resp_raw)

    assert fn_resp[1][0][1] == b"view_file"
    assert fn_resp[2][0][1] == b"wire_f4_01"

    # f3 Struct must contain projected note & harness_notice, never raw internal keys
    f3_raw = fn_resp[3][0][1]
    assert isinstance(f3_raw, bytes)
    assert b"_ve_mcp_images" not in f3_raw
    assert b"_robin_ert_attachments" not in f3_raw
    assert b"_robin_image_upload_note" not in f3_raw
    assert b"image_upload_note" in f3_raw
    assert b"Skipped 1 oversized image." in f3_raw
    assert b"harness_notice" in f3_raw
    assert _RRI_ERT_PNG_1X1_B64.encode("ascii") not in f3_raw

    # f4 repeated UserQueryAttachment wire shape: f1.f1=blob_id, f1.f2=1, f1.f3=mime_type, f1.f4=1, NO f1.f5, f2=file_name
    f4_list = fn_resp.get(4, [])
    assert len(f4_list) == 1 and isinstance(f4_list[0][1], bytes)
    att_msg = _parse_pb(f4_list[0][1])
    assert att_msg[2][0][1] == b"sample_image.png"
    file_att_raw = att_msg[1][0][1]
    assert isinstance(file_att_raw, bytes)
    file_att = _parse_pb(file_att_raw)
    assert file_att[1][0][1] == b"/contrib_service/ttl_1d/selftest_blob_0001"
    assert file_att[2][0][1] == 1
    assert file_att[3][0][1] == b"image/png"
    assert file_att[4][0][1] == 1
    assert 5 not in file_att


def _rri_ert_parse_pb(raw: bytes) -> dict[int, list[tuple[int, object]]]:
    out: dict[int, list[tuple[int, object]]] = {}
    for fnum, wtype, val in _m_ve_gemini_common_protobuf._pb_iter_fields(raw):
        out.setdefault(fnum, []).append((wtype, val))
    return out


def _rri_ert_decode_fn_resp(frame: bytes) -> dict[int, list[tuple[int, object]]]:
    top = _rri_ert_parse_pb(frame)
    f2_raw = top[2][0][1]
    assert isinstance(f2_raw, bytes)
    inner = _rri_ert_parse_pb(f2_raw)
    fn_raw = inner[1][0][1]
    assert isinstance(fn_raw, bytes)
    return _rri_ert_parse_pb(fn_raw)


def _rri_ert_make_actor(
    *,
    session_id: str,
    http_session: object,
    access_token: str = "tok_ert_initial",
    tool_calls: list[dict[str, object]],
    invocations: list[_m_ve_gemini_robin_tool_ledger._RobinToolInvocation],
    step_count: int = 0,
    token_refresher: object = None,
    credential: object = None,
) -> _m_ve_gemini_robin_actor._RobinRunActor:
    class _DummyResp:
        def __init__(self) -> None:
            self.keep_open = True

    run = _m_ve_gemini_robin_projectors._RobinRunState(
        run_id=f"run_{session_id}",
        session_key=f"sk_{session_id}",
        client_session_id=session_id,
        principal_id=_RRI_ERT_CRED_ID,
    )
    run.robin_step_count = step_count
    ledger = _m_ve_gemini_robin_tool_ledger._RobinToolLedger(run_id=run.run_id)
    for inv in invocations:
        ledger.by_public_id[inv.public_tool_call_id] = inv
    run.tool_ledger = ledger
    dec = _m_ve_gemini_robin_stream_decoder._RobinStreamDecoder(
        run.run_id, _RRI_ERT_EPOCH, "gemini-3-pro", run=run
    )
    dec.pending_tool_calls = list(tool_calls)
    return _m_ve_gemini_robin_actor._RobinRunActor(
        session_id=session_id,
        session_key=f"sk_{session_id}",
        boot_key=f"bk_{session_id}",
        full_key=f"fk_{session_id}",
        http_session=cast(aiohttp.ClientSession, http_session),
        response=_DummyResp(),
        iterator=None,
        decoder=dec,
        run=run,
        access_token=access_token,
        device_id="dev_selftest_ert",
        credential=credential,
        token_refresher=token_refresher,
    )


@selftest("gemini.robin", inline=True)
def test_robin_ert_image_upload_end_to_end_and_harness_notice() -> None:
    """BUG_REPRO: end-to-end ERT image upload preserves harness_notice, records telemetry, and settles Relay before slow ERT uploads."""

    class _FakeHttpSession:
        def __init__(self, *, closed: bool = False) -> None:
            self.closed = closed

    orig_upload = _ve_get_global("_robin_upload_and_process_single_file")
    orig_process_file = _ve_get_global("_robin_call_process_file")
    orig_debug_log = _ve_get_global("_gemini_debug_log_event")

    async def _scenario() -> None:
        fr_events: list[tuple[str, str, dict[str, object]]] = []

        def _capture_fr(sid: str, event_type: str, data: dict[str, object]) -> None:
            fr_events.append((sid, event_type, dict(data)))

        _ve_patch_global("_gemini_debug_log_event", _capture_fr)

        process_file_calls = 0

        async def _forbid_process_file(*_args: object, **_kwargs: object) -> str:
            nonlocal process_file_calls
            process_file_calls += 1
            raise AssertionError("ERT image upload must never call ProcessFile")

        _ve_patch_global("_robin_call_process_file", _forbid_process_file)

        sent_frames_s1: list[bytes] = []
        upload_calls_s1: list[tuple[str, bool, str]] = []

        async def _fake_upload_s1(
            session: object,
            access_token: str,
            spec: _m_ve_gemini_common_models._RobinAttachmentSpec,
            *,
            device_id: str,
            bard_mode_id: str | None = None,
            server_token: str = "",
            session_id: str = "default",
            run_process_file: bool = True,
        ) -> _m_ve_gemini_common_models._RobinAttachmentSpec:
            _ = (session, device_id, bard_mode_id, server_token, session_id)
            upload_calls_s1.append((access_token, run_process_file, spec.file_name))
            return _m_ve_gemini_common_models._RobinAttachmentSpec(
                file_name=spec.file_name,
                mime_type=spec.mime_type,
                raw_bytes=spec.raw_bytes,
                file_type=spec.file_type,
                blob_id=f"/contrib_service/ttl_1d/selftest_blob_{len(upload_calls_s1):04d}",
                cache_key="",
            )

        _ve_patch_global("_robin_upload_and_process_single_file", _fake_upload_s1)

        inv_vf = _m_ve_gemini_robin_tool_ledger._RobinToolInvocation(
            invocation_id="inv_vf_1",
            run_id="run_s1",
            wire_call_id="wire_vf_1",
            wire_call_id_present=True,
            public_tool_call_id="call_vf_1",
            orig_call_name="client:view_file",
            dsh_tool_name="read_image",
            orig_args={"AbsolutePath": "/w/workspace/sample_image.png"},
            adapted_args={"file_path": "/w/workspace/sample_image.png"},
            source="ert",
        )
        inv_mcp = _m_ve_gemini_robin_tool_ledger._RobinToolInvocation(
            invocation_id="inv_mcp_1",
            run_id="run_s1",
            wire_call_id="wire_mcp_1",
            wire_call_id_present=True,
            public_tool_call_id="call_mcp_1",
            orig_call_name="client:execute_mcp",
            dsh_tool_name="read_image",
            orig_args={
                "ServerName": "veh",
                "ToolName": "read_image",
                "Arguments": {"file_path": "/w/workspace/chart.png"},
            },
            adapted_args={"file_path": "/w/workspace/chart.png"},
            mcp_server="veh",
            mcp_tool="read_image",
            source="ert",
        )
        actor_s1 = _rri_ert_make_actor(
            session_id="ert_img_s1",
            http_session=_FakeHttpSession(),
            tool_calls=[
                {
                    "id": "call_vf_1",
                    "type": "function",
                    "function": {"name": "read_image", "arguments": "{}"},
                },
                {
                    "id": "call_mcp_1",
                    "type": "function",
                    "function": {"name": "read_image", "arguments": "{}"},
                },
            ],
            invocations=[inv_vf, inv_mcp],
            step_count=104,
        )

        async def _fake_finalize_ert_s1(
            rec: _m_ve_gemini_robin_tool_ledger._RobinToolOutputReconcile,
        ) -> str:
            sent_frames_s1.extend(rec.frames)
            return "ok"

        actor_s1.__dict__["_finalize_ert_tool_submit"] = _fake_finalize_ert_s1

        msgs_s1: list[dict[str, object]] = [
            {
                "role": "assistant",
                "content": "",
                "tool_calls": [
                    {
                        "id": "call_vf_1",
                        "type": "function",
                        "function": {"name": "read_image", "arguments": "{}"},
                    },
                    {
                        "id": "call_mcp_1",
                        "type": "function",
                        "function": {"name": "read_image", "arguments": "{}"},
                    },
                ],
            },
            {
                "role": "tool",
                "tool_call_id": "call_vf_1",
                "name": "read_image",
                "content": "Image loaded: sample_image.png",
            },
            {
                "role": "tool",
                "tool_call_id": "call_mcp_1",
                "name": "read_image",
                "content": "Image loaded: chart.png",
            },
            {
                "role": "user",
                "content": [
                    {"type": "image_url", "image_url": {"url": _RRI_ERT_PNG_DATA_URL}}
                ],
            },
            {
                "role": "user",
                "content": [
                    {"type": "image_url", "image_url": {"url": _RRI_ERT_PNG_DATA_URL}}
                ],
            },
        ]
        st_s1 = await actor_s1.submit_tool_results(msgs_s1)
        assert st_s1 == "ok"
        assert process_file_calls == 0
        assert len(upload_calls_s1) == 2
        assert all(run_pf is False for _, run_pf, _ in upload_calls_s1)
        assert len(sent_frames_s1) == 2
        fn_vf = _rri_ert_decode_fn_resp(sent_frames_s1[0])
        fn_mcp = _rri_ert_decode_fn_resp(sent_frames_s1[1])
        assert len(fn_vf.get(4, [])) == 1
        assert len(fn_mcp.get(4, [])) == 1
        f3_blobs = [
            fn_vf[3][0][1] if isinstance(fn_vf[3][0][1], bytes) else b"",
            fn_mcp[3][0][1] if isinstance(fn_mcp[3][0][1], bytes) else b"",
        ]
        assert any(
            b"harness_notice" in b and b"Step Budget Warning" in b for b in f3_blobs
        )
        assert inv_vf.last_response_frame == sent_frames_s1[0]
        assert inv_mcp.last_response_frame == sent_frames_s1[1]

        ert_fr = [ev for ev in fr_events if ev[1] == "ert_image_upload"]
        assert len(ert_fr) == 1
        assert ert_fr[0][2]["image_count"] == 2
        assert ert_fr[0][2]["ert_attached_count"] == 2
        assert ert_fr[0][2]["upload_failed_count"] == 0
        assert _RRI_ERT_PNG_1X1_B64 not in json.dumps(ert_fr[0][2])

        # Mixed Relay + ERT batch settles Relay before slow ERT upload starts
        order_log: list[str] = []

        async def _slow_ert_upload(
            session: object,
            access_token: str,
            spec: _m_ve_gemini_common_models._RobinAttachmentSpec,
            *,
            device_id: str,
            bard_mode_id: str | None = None,
            server_token: str = "",
            session_id: str = "default",
            run_process_file: bool = True,
        ) -> _m_ve_gemini_common_models._RobinAttachmentSpec:
            _ = (
                session,
                access_token,
                device_id,
                bard_mode_id,
                server_token,
                session_id,
                run_process_file,
            )
            order_log.append("ert_upload_start")
            await asyncio.sleep(0.02)
            return _m_ve_gemini_common_models._RobinAttachmentSpec(
                file_name=spec.file_name,
                mime_type=spec.mime_type,
                raw_bytes=spec.raw_bytes,
                file_type=1,
                blob_id="/contrib_service/ttl_1d/selftest_mixed_ok",
                cache_key="",
            )

        inv_relay = _m_ve_gemini_robin_tool_ledger._RobinToolInvocation(
            invocation_id="inv_rel_mix",
            run_id="run_mix",
            wire_call_id="wire_rel_mix",
            wire_call_id_present=True,
            public_tool_call_id="job_mix_relay_01",
            orig_call_name="read",
            dsh_tool_name="read",
            orig_args={},
            adapted_args={},
            source="relay",
            relay_ctx={"relay_job_id": "job_mix_relay_01"},
        )
        inv_ert_mix = _m_ve_gemini_robin_tool_ledger._RobinToolInvocation(
            invocation_id="inv_ert_mix",
            run_id="run_mix",
            wire_call_id="wire_ert_mix",
            wire_call_id_present=True,
            public_tool_call_id="call_mix_ert_01",
            orig_call_name="client:view_file",
            dsh_tool_name="read_image",
            orig_args={"AbsolutePath": "/w/workspace/sample_image.png"},
            adapted_args={"file_path": "/w/workspace/sample_image.png"},
            source="ert",
        )
        actor_mix = _rri_ert_make_actor(
            session_id="ert_img_mix",
            http_session=_FakeHttpSession(),
            tool_calls=[
                {
                    "id": "job_mix_relay_01",
                    "type": "function",
                    "function": {"name": "read", "arguments": "{}"},
                },
                {
                    "id": "call_mix_ert_01",
                    "type": "function",
                    "function": {"name": "read_image", "arguments": "{}"},
                },
            ],
            invocations=[inv_relay, inv_ert_mix],
        )

        async def _fake_finalize_mix(
            rec: _m_ve_gemini_robin_tool_ledger._RobinToolOutputReconcile,
        ) -> str:
            _ = rec
            order_log.append("ert_finalize")
            return "ok"

        actor_mix.__dict__["_finalize_ert_tool_submit"] = _fake_finalize_mix
        fut_mix = _m_ve_gemini_robin_relay_client._relay_open_waiter("job_mix_relay_01")
        try:
            assert fut_mix is not None
            relay_settled_before_ert: list[bool] = []

            async def _slow_ert_upload_check(
                session: object,
                access_token: str,
                spec: _m_ve_gemini_common_models._RobinAttachmentSpec,
                *,
                device_id: str,
                bard_mode_id: str | None = None,
                server_token: str = "",
                session_id: str = "default",
                run_process_file: bool = True,
            ) -> _m_ve_gemini_common_models._RobinAttachmentSpec:
                relay_settled_before_ert.append(fut_mix.done())
                return await _slow_ert_upload(
                    session,
                    access_token,
                    spec,
                    device_id=device_id,
                    bard_mode_id=bard_mode_id,
                    server_token=server_token,
                    session_id=session_id,
                    run_process_file=run_process_file,
                )

            _ve_patch_global(
                "_robin_upload_and_process_single_file", _slow_ert_upload_check
            )
            msgs_mix: list[dict[str, object]] = [
                {
                    "role": "assistant",
                    "content": "",
                    "tool_calls": [
                        {
                            "id": "job_mix_relay_01",
                            "type": "function",
                            "function": {"name": "read", "arguments": "{}"},
                        },
                        {
                            "id": "call_mix_ert_01",
                            "type": "function",
                            "function": {"name": "read_image", "arguments": "{}"},
                        },
                    ],
                },
                {
                    "role": "tool",
                    "tool_call_id": "job_mix_relay_01",
                    "name": "read",
                    "content": "hello text",
                },
                {
                    "role": "tool",
                    "tool_call_id": "call_mix_ert_01",
                    "name": "read_image",
                    "content": "Loaded sample_image.png",
                },
                {
                    "role": "user",
                    "content": [
                        {
                            "type": "image_url",
                            "image_url": {"url": _RRI_ERT_PNG_DATA_URL},
                        }
                    ],
                },
            ]
            st_mix = await actor_mix.submit_tool_results(msgs_mix)
            assert st_mix == "ok"
            assert relay_settled_before_ert == [True]
            assert order_log.index("ert_upload_start") < order_log.index("ert_finalize")
        finally:
            _m_ve_gemini_robin_relay_client._relay_drop_waiter("job_mix_relay_01")

    try:
        asyncio.run(_scenario())
    finally:
        _ve_patch_global("_robin_upload_and_process_single_file", orig_upload)
        _ve_patch_global("_robin_call_process_file", orig_process_file)
        _ve_patch_global("_gemini_debug_log_event", orig_debug_log)


@selftest("gemini.robin", inline=True)
def test_robin_ert_image_upload_401_single_flight_and_cancel() -> None:
    """BUG_REPRO: concurrent 401 triggers single-flight refresh, empty refresh avoids stale retry, and CancelledError propagates."""

    class _FakeHttpSession:
        def __init__(self, *, closed: bool = False) -> None:
            self.closed = closed

    orig_upload = _ve_get_global("_robin_upload_and_process_single_file")

    async def _scenario() -> None:
        refresh_calls = 0
        upload_attempts: list[tuple[str, str]] = []
        first_401_seen = asyncio.Event()

        async def _fake_refresher(*_args: object, **_kwargs: object) -> str:
            nonlocal refresh_calls
            refresh_calls += 1
            await asyncio.sleep(0.01)
            return "tok_ert_refreshed_02"

        async def _fake_upload_401(
            session: object,
            access_token: str,
            spec: _m_ve_gemini_common_models._RobinAttachmentSpec,
            *,
            device_id: str,
            bard_mode_id: str | None = None,
            server_token: str = "",
            session_id: str = "default",
            run_process_file: bool = True,
        ) -> _m_ve_gemini_common_models._RobinAttachmentSpec:
            _ = (session, device_id, bard_mode_id, server_token, session_id)
            assert run_process_file is False
            upload_attempts.append((access_token, spec.file_name))
            if access_token == "tok_ert_stale":
                if not first_401_seen.is_set():
                    first_401_seen.set()
                    raise _m_ve_gemini_common_models._RobinUploadHttpError(
                        "Resumable upload start failed with HTTP status=401",
                        status_code=401,
                    )
                await asyncio.sleep(0.02)
                raise _m_ve_gemini_common_models._RobinUploadHttpError(
                    "Resumable upload finalize failed with HTTP status=401",
                    status_code=401,
                )
            return _m_ve_gemini_common_models._RobinAttachmentSpec(
                file_name=spec.file_name,
                mime_type=spec.mime_type,
                raw_bytes=spec.raw_bytes,
                file_type=1,
                blob_id=f"/contrib_service/ttl_1d/selftest_401_{len(upload_attempts):02d}",
                cache_key="",
            )

        _ve_patch_global("_robin_upload_and_process_single_file", _fake_upload_401)
        inv_401 = _m_ve_gemini_robin_tool_ledger._RobinToolInvocation(
            invocation_id="inv_401",
            run_id="run_s2",
            wire_call_id="wire_401",
            wire_call_id_present=True,
            public_tool_call_id="call_401",
            orig_call_name="client:view_file",
            dsh_tool_name="read_image",
            orig_args={"AbsolutePath": "/w/workspace/sample_image.png"},
            adapted_args={"file_path": "/w/workspace/sample_image.png"},
            source="ert",
        )
        actor_s2 = _rri_ert_make_actor(
            session_id="ert_img_s2",
            http_session=_FakeHttpSession(),
            access_token="tok_ert_stale",
            tool_calls=[
                {
                    "id": "call_401",
                    "type": "function",
                    "function": {"name": "read_image", "arguments": "{}"},
                }
            ],
            invocations=[inv_401],
            credential=object(),
            token_refresher=_fake_refresher,
        )
        rec_s2 = _m_ve_gemini_robin_tool_ledger._RobinToolOutputReconcile()
        out_401: dict[str, object] = {
            "id": "call_401",
            "wire_call_id": "wire_401",
            "wire_call_id_present": True,
            "name": "read_image",
            "_orig_call_name": "client:view_file",
            "output": "Loaded 2 images",
        }
        init_f2 = (
            _m_ve_gemini_robin_payload._robin_build_execute_remote_tools_result_frames(
                [out_401]
            )[0]
        )
        rec_s2.frames = [init_f2]
        rec_s2.frame_records = [("call_401", inv_401, "DISPATCHED", "", init_f2)]
        rec_s2.ert_image_frame_items = [
            (
                0,
                out_401,
                [
                    {"mime_type": "image/png", "data_b64": _RRI_ERT_PNG_1X1_B64},
                    {"mime_type": "image/png", "data_b64": _RRI_ERT_PNG_1X1_B64},
                ],
            )
        ]
        await actor_s2._upload_and_patch_ert_image_frames(rec_s2)
        assert refresh_calls == 1
        fn_s2 = _rri_ert_decode_fn_resp(rec_s2.frames[0])
        assert len(fn_s2.get(4, [])) == 1
        assert inv_401.last_response_frame == rec_s2.frames[0]

        # Empty refresh never retries with stale token
        stale_retry_attempts = 0

        async def _empty_refresher(*_args: object, **_kwargs: object) -> str:
            return ""

        async def _always_401_upload(
            *_args: object, **_kwargs: object
        ) -> _m_ve_gemini_common_models._RobinAttachmentSpec:
            nonlocal stale_retry_attempts
            stale_retry_attempts += 1
            raise _m_ve_gemini_common_models._RobinUploadHttpError(
                "Resumable upload start failed with HTTP status=401",
                status_code=401,
            )

        _ve_patch_global("_robin_upload_and_process_single_file", _always_401_upload)
        actor_s3 = _rri_ert_make_actor(
            session_id="ert_img_s3",
            http_session=_FakeHttpSession(),
            access_token="tok_ert_expired",
            tool_calls=[],
            invocations=[inv_401],
            credential=object(),
            token_refresher=_empty_refresher,
        )
        rec_s3 = _m_ve_gemini_robin_tool_ledger._RobinToolOutputReconcile()
        rec_s3.frames = [init_f2]
        rec_s3.frame_records = [("call_401", inv_401, "DISPATCHED", "", init_f2)]
        rec_s3.ert_image_frame_items = [
            (
                0,
                out_401,
                [{"mime_type": "image/png", "data_b64": _RRI_ERT_PNG_1X1_B64}],
            )
        ]
        await actor_s3._upload_and_patch_ert_image_frames(rec_s3)
        assert stale_retry_attempts == 1
        fn_s3 = _rri_ert_decode_fn_resp(rec_s3.frames[0])
        assert 4 not in fn_s3
        assert (
            isinstance(fn_s3[3][0][1], bytes) and b"image_upload_note" in fn_s3[3][0][1]
        )

        # CancelledError propagates untouched
        async def _cancel_upload(
            *_args: object, **_kwargs: object
        ) -> _m_ve_gemini_common_models._RobinAttachmentSpec:
            raise asyncio.CancelledError()

        _ve_patch_global("_robin_upload_and_process_single_file", _cancel_upload)
        rec_cancel = _m_ve_gemini_robin_tool_ledger._RobinToolOutputReconcile()
        rec_cancel.frames = [init_f2]
        rec_cancel.frame_records = [("call_401", inv_401, "DISPATCHED", "", init_f2)]
        rec_cancel.ert_image_frame_items = [
            (
                0,
                out_401,
                [{"mime_type": "image/png", "data_b64": _RRI_ERT_PNG_1X1_B64}],
            )
        ]
        cancelled_raised = False
        try:
            await actor_s3._upload_and_patch_ert_image_frames(rec_cancel)
        except asyncio.CancelledError:
            cancelled_raised = True
        assert cancelled_raised is True

    try:
        asyncio.run(_scenario())
    finally:
        _ve_patch_global("_robin_upload_and_process_single_file", orig_upload)


@selftest("gemini.robin", inline=True)
def test_robin_ert_image_upload_limits_and_degradation() -> None:
    """BUG_REPRO: partial failure degradation, closed session safety, max_files truncation, and exact Base64 padding boundary at max_file_bytes=128."""

    class _FakeHttpSession:
        def __init__(self, *, closed: bool = False) -> None:
            self.closed = closed

    orig_upload = _ve_get_global("_robin_upload_and_process_single_file")
    orig_upload_limits = _ve_get_global("_robin_account_upload_limits")
    orig_debug_log = _ve_get_global("_gemini_debug_log_event")

    async def _scenario() -> None:
        fr_events: list[tuple[str, str, dict[str, object]]] = []

        def _capture_fr(sid: str, event_type: str, data: dict[str, object]) -> None:
            fr_events.append((sid, event_type, dict(data)))

        _ve_patch_global("_gemini_debug_log_event", _capture_fr)

        inv_lim = _m_ve_gemini_robin_tool_ledger._RobinToolInvocation(
            invocation_id="inv_lim",
            run_id="run_lim",
            wire_call_id="wire_lim",
            wire_call_id_present=True,
            public_tool_call_id="call_lim",
            orig_call_name="client:view_file",
            dsh_tool_name="read_image",
            orig_args={"AbsolutePath": "/w/workspace/sample_image.png"},
            adapted_args={"file_path": "/w/workspace/sample_image.png"},
            source="ert",
        )
        out_lim: dict[str, object] = {
            "id": "call_lim",
            "wire_call_id": "wire_lim",
            "wire_call_id_present": True,
            "name": "read_image",
            "_orig_call_name": "client:view_file",
            "output": "Loaded images",
        }
        init_frame = (
            _m_ve_gemini_robin_payload._robin_build_execute_remote_tools_result_frames(
                [out_lim]
            )[0]
        )
        actor_ok = _rri_ert_make_actor(
            session_id="ert_img_lim",
            http_session=_FakeHttpSession(),
            access_token="tok_lim_ok",
            tool_calls=[],
            invocations=[inv_lim],
        )

        # 1. Partial failure: 1 valid + 1 malformed base64 + 1 timeout
        async def _timeout_second_upload(
            session: object,
            access_token: str,
            spec: _m_ve_gemini_common_models._RobinAttachmentSpec,
            *,
            device_id: str,
            bard_mode_id: str | None = None,
            server_token: str = "",
            session_id: str = "default",
            run_process_file: bool = True,
        ) -> _m_ve_gemini_common_models._RobinAttachmentSpec:
            _ = (
                session,
                access_token,
                device_id,
                bard_mode_id,
                server_token,
                session_id,
                run_process_file,
            )
            if spec.mime_type == "image/webp":
                raise asyncio.TimeoutError()
            return _m_ve_gemini_common_models._RobinAttachmentSpec(
                file_name=spec.file_name,
                mime_type=spec.mime_type,
                raw_bytes=spec.raw_bytes,
                file_type=1,
                blob_id="/contrib_service/ttl_1d/selftest_partial_ok",
                cache_key="",
            )

        _ve_patch_global(
            "_robin_upload_and_process_single_file", _timeout_second_upload
        )
        rec_partial = _m_ve_gemini_robin_tool_ledger._RobinToolOutputReconcile()
        rec_partial.frames = [init_frame]
        rec_partial.frame_records = [
            ("call_lim", inv_lim, "DISPATCHED", "", init_frame)
        ]
        rec_partial.ert_image_frame_items = [
            (
                0,
                out_lim,
                [
                    {"mime_type": "image/png", "data_b64": _RRI_ERT_PNG_1X1_B64},
                    {"mime_type": "image/png", "data_b64": "%%%CORRUPT%%%"},
                    {"mime_type": "image/webp", "data_b64": _RRI_ERT_PNG_1X1_B64},
                ],
            )
        ]
        await actor_ok._upload_and_patch_ert_image_frames(rec_partial)
        fn_partial = _rri_ert_decode_fn_resp(rec_partial.frames[0])
        assert len(fn_partial.get(4, [])) == 1
        assert (
            isinstance(fn_partial[3][0][1], bytes)
            and b"image_upload_note" in fn_partial[3][0][1]
        )

        # 2. max_files truncation + exact O(1) Base64 padding boundary at max_file_bytes=128
        uploaded_sizes: list[int] = []

        def _tight_limits(_access_token: str) -> dict[str, int]:
            return {"max_attachments": 3, "max_file_bytes": 128}

        async def _count_limit_upload(
            session: object,
            access_token: str,
            spec: _m_ve_gemini_common_models._RobinAttachmentSpec,
            *,
            device_id: str,
            bard_mode_id: str | None = None,
            server_token: str = "",
            session_id: str = "default",
            run_process_file: bool = True,
        ) -> _m_ve_gemini_common_models._RobinAttachmentSpec:
            _ = (
                session,
                access_token,
                device_id,
                bard_mode_id,
                server_token,
                session_id,
                run_process_file,
            )
            uploaded_sizes.append(len(spec.raw_bytes))
            return _m_ve_gemini_common_models._RobinAttachmentSpec(
                file_name=spec.file_name,
                mime_type=spec.mime_type,
                raw_bytes=spec.raw_bytes,
                file_type=1,
                blob_id=f"/contrib_service/ttl_1d/selftest_limit_ok_{len(uploaded_sizes):02d}",
                cache_key="",
            )

        b64_127 = base64.b64encode(b"a" * 127).decode("ascii")
        b64_128 = base64.b64encode(b"b" * 128).decode("ascii")
        b64_129 = base64.b64encode(b"c" * 129).decode("ascii")
        assert len(b64_127) == 172 and b64_127.endswith("==")
        assert (
            len(b64_128) == 172 and b64_128.endswith("=") and not b64_128.endswith("==")
        )
        assert len(b64_129) == 172 and not b64_129.endswith("=")

        _ve_patch_global("_robin_account_upload_limits", _tight_limits)
        _ve_patch_global("_robin_upload_and_process_single_file", _count_limit_upload)
        fr_before = len(fr_events)
        rec_lim = _m_ve_gemini_robin_tool_ledger._RobinToolOutputReconcile()
        rec_lim.frames = [init_frame]
        rec_lim.frame_records = [("call_lim", inv_lim, "DISPATCHED", "", init_frame)]
        rec_lim.ert_image_frame_items = [
            (
                0,
                out_lim,
                [
                    {"mime_type": "image/png", "data_b64": b64_127},
                    {"mime_type": "image/png", "data_b64": b64_128},
                    {"mime_type": "image/png", "data_b64": b64_129},
                    {"mime_type": "image/png", "data_b64": _RRI_ERT_PNG_1X1_B64},
                ],
            )
        ]
        await actor_ok._upload_and_patch_ert_image_frames(rec_lim)
        # 127B ("==") and 128B ("=") pass; 129B (no "=") is O(1) rejected; 4th image is truncated by max_attachments=3
        assert sorted(uploaded_sizes) == [127, 128]
        fn_lim = _rri_ert_decode_fn_resp(rec_lim.frames[0])
        assert len(fn_lim.get(4, [])) == 1
        f3_lim = fn_lim[3][0][1]
        assert isinstance(f3_lim, bytes)
        assert b"image_upload_note" in f3_lim
        assert b"exceeding account attachment limit (3)" in f3_lim
        assert b"exceeding 128 bytes" in f3_lim
        fr_lim = [ev for ev in fr_events[fr_before:] if ev[1] == "ert_image_upload"]
        assert len(fr_lim) == 1
        assert fr_lim[0][2]["image_count"] == 4
        assert fr_lim[0][2]["ert_attached_count"] == 2
        assert fr_lim[0][2]["upload_failed_count"] == 2

        # 3. Closed http_session degrades safely while preserving harness_notice & 5-tuple/last_response_frame
        actor_closed = _rri_ert_make_actor(
            session_id="ert_img_closed",
            http_session=_FakeHttpSession(closed=True),
            access_token="tok_ok",
            tool_calls=[],
            invocations=[inv_lim],
        )
        rec_closed = _m_ve_gemini_robin_tool_ledger._RobinToolOutputReconcile()
        rec_closed.frames = [init_frame]
        rec_closed.frame_records = [("call_lim", inv_lim, "DISPATCHED", "", init_frame)]
        rec_closed.ert_harness_notice_by_frame_idx[0] = "[Step Budget Notice] keep me"
        rec_closed.ert_image_frame_items = [
            (
                0,
                out_lim,
                [{"mime_type": "image/png", "data_b64": _RRI_ERT_PNG_1X1_B64}],
            )
        ]
        await actor_closed._upload_and_patch_ert_image_frames(rec_closed)
        fn_closed = _rri_ert_decode_fn_resp(rec_closed.frames[0])
        assert isinstance(fn_closed[3][0][1], bytes)
        assert b"keep me" in fn_closed[3][0][1]
        assert b"image_upload_note" in fn_closed[3][0][1]
        assert len(rec_closed.frame_records[0]) == 5
        assert rec_closed.frame_records[0][4] == rec_closed.frames[0]
        assert inv_lim.last_response_frame == rec_closed.frames[0]

    try:
        asyncio.run(_scenario())
    finally:
        _ve_patch_global("_robin_upload_and_process_single_file", orig_upload)
        _ve_patch_global("_robin_account_upload_limits", orig_upload_limits)
        _ve_patch_global("_gemini_debug_log_event", orig_debug_log)


@selftest("gemini.robin", inline=True)
def test_robin_ert_view_file_f3_f4_path_alignment_and_upload_wire_headers() -> None:
    """BUG_REPRO: ERT view_file aligns f3.content == f4[0].f2 full path, preserves note/fallback/isolation, and strips Content-Type on upload wire."""
    # 1. Direct payload.py contract: view_file with attachment aligns f3["content"] == f4[0].f2
    item_ok: dict[str, object] = {
        "id": "call_vf_align_1",
        "wire_call_id": "wire_vf_align_1",
        "wire_call_id_present": True,
        "name": "read_image",
        "_orig_call_name": "client:view_file",
        "output": "Image loaded: sample_image.png",
        "_robin_ert_attachments": [
            {
                "blob_id": "/contrib_service/ttl_1d/selftest_align_01",
                "mime_type": "image/png",
                "file_name": "/w/workspace/sample_image.png",
            }
        ],
        "_spliced_user_notice": "keep user notice",
        "_robin_image_upload_note": "keep upload note",
    }
    proj_ok = _m_ve_gemini_robin_payload._robin_project_tool_result_dict(item_ok)
    assert proj_ok["status"] == "success"
    assert proj_ok["content"] == "/w/workspace/sample_image.png"
    assert proj_ok["note"] == "Image loaded: sample_image.png"
    assert "keep user notice" in str(proj_ok["harness_user_notice"])
    assert proj_ok["image_upload_note"] == "keep upload note"

    # Encoded wire frame: f1 == b"view_file", f4[0].f2 == b"/w/workspace/sample_image.png"
    frame_ok = (
        _m_ve_gemini_robin_payload._robin_build_execute_remote_tools_result_frames(
            [item_ok]
        )[0]
    )
    fn_ok = _rri_ert_decode_fn_resp(frame_ok)
    assert fn_ok[1][0][1] == b"view_file"
    att0_pb = _rri_ert_parse_pb(cast(bytes, fn_ok[4][0][1]))
    assert att0_pb[2][0][1] == b"/w/workspace/sample_image.png"

    # Whitespace-only output must NOT create an empty note key
    item_ws = dict(item_ok)
    item_ws["output"] = "   \n\t  "
    proj_ws = _m_ve_gemini_robin_payload._robin_project_tool_result_dict(item_ws)
    assert proj_ws["content"] == "/w/workspace/sample_image.png"
    assert "note" not in proj_ws

    # Empty file_name falls back to "image.png" identically in f3 and f4
    item_empty_fn: dict[str, object] = {
        "id": "call_vf_empty_fn",
        "wire_call_id": "wire_vf_empty_fn",
        "wire_call_id_present": True,
        "name": "read_image",
        "_orig_call_name": "client:view_file",
        "output": "ok",
        "_robin_ert_attachments": [
            {
                "blob_id": "/contrib_service/ttl_1d/selftest_empty_fn",
                "mime_type": "image/png",
                "file_name": "",
            }
        ],
    }
    proj_empty_fn = _m_ve_gemini_robin_payload._robin_project_tool_result_dict(
        item_empty_fn
    )
    assert proj_empty_fn["content"] == "image.png"
    frame_empty_fn = (
        _m_ve_gemini_robin_payload._robin_build_execute_remote_tools_result_frames(
            [item_empty_fn]
        )[0]
    )
    fn_empty_fn = _rri_ert_decode_fn_resp(frame_empty_fn)
    att_empty_pb = _rri_ert_parse_pb(cast(bytes, fn_empty_fn[4][0][1]))
    assert att_empty_pb[2][0][1] == b"image.png"

    # Non-image view_file and execute_mcp(read_image) keep original projection
    item_text_vf: dict[str, object] = {
        "id": "call_vf_txt",
        "name": "view_file",
        "_orig_call_name": "client:view_file",
        "output": "line 1\nline 2",
    }
    proj_txt = _m_ve_gemini_robin_payload._robin_project_tool_result_dict(item_text_vf)
    assert proj_txt["status"] == "success"
    assert proj_txt["content"] == "line 1\nline 2"
    assert "note" not in proj_txt

    item_mcp_img: dict[str, object] = {
        "id": "call_mcp_img",
        "name": "read_image",
        "_orig_call_name": "client:execute_mcp",
        "_mcp_server": "veh",
        "_mcp_tool": "read_image",
        "output": "Image loaded via MCP",
        "_robin_ert_attachments": item_ok["_robin_ert_attachments"],
    }
    proj_mcp = _m_ve_gemini_robin_payload._robin_project_tool_result_dict(item_mcp_img)
    assert proj_mcp["tool"] == "read_image"
    assert proj_mcp["output"] == "Image loaded via MCP"
    assert "content" not in proj_mcp

    # 2. End-to-end actor path priority, multi-image fallback, partial batch isolation, DSH XML <path>, and telemetry
    class _FakeHttpSession:
        closed = False

    orig_upload = _ve_get_global("_robin_upload_and_process_single_file")
    orig_dbg = _ve_get_global("_gemini_debug_log_event")

    async def _run_actor_checks() -> None:
        fr_events: list[tuple[str, str, dict[str, object]]] = []

        def _cap_dbg(sid: str, ev: str, data: dict[str, object]) -> None:
            fr_events.append((sid, ev, dict(data)))

        _ve_patch_global("_gemini_debug_log_event", _cap_dbg)
        uploaded_names: list[str] = []

        async def _fake_up(
            session: object,
            access_token: str,
            spec: _m_ve_gemini_common_models._RobinAttachmentSpec,
            *,
            device_id: str,
            bard_mode_id: str | None = None,
            server_token: str = "",
            session_id: str = "default",
            run_process_file: bool = True,
        ) -> _m_ve_gemini_common_models._RobinAttachmentSpec:
            _ = (
                session,
                access_token,
                device_id,
                bard_mode_id,
                server_token,
                session_id,
                run_process_file,
            )
            if spec.file_name == "/w/workspace/fail_me.png":
                raise RuntimeError("simulated upload error")
            uploaded_names.append(spec.file_name)
            return _m_ve_gemini_common_models._RobinAttachmentSpec(
                file_name=spec.file_name,
                mime_type=spec.mime_type,
                raw_bytes=spec.raw_bytes,
                file_type=1,
                blob_id=f"/contrib_service/ttl_1d/selftest_path_{len(uploaded_names):02d}",
                cache_key="",
            )

        _ve_patch_global("_robin_upload_and_process_single_file", _fake_up)

        # (a) Relative orig_args + absolute adapted_args -> prefers absolute path;
        #     partial failure on frame 1 leaves frame 1 text intact
        inv_rel = _m_ve_gemini_robin_tool_ledger._RobinToolInvocation(
            invocation_id="inv_rel",
            run_id="run_path",
            wire_call_id="wire_rel",
            wire_call_id_present=True,
            public_tool_call_id="call_rel",
            orig_call_name="client:view_file",
            dsh_tool_name="read_image",
            orig_args={"AbsolutePath": "./pic.png"},
            adapted_args={"file_path": "/w/workspace/pic.png"},
            source="ert",
        )
        inv_fail = _m_ve_gemini_robin_tool_ledger._RobinToolInvocation(
            invocation_id="inv_fail",
            run_id="run_path",
            wire_call_id="wire_fail",
            wire_call_id_present=True,
            public_tool_call_id="call_fail",
            orig_call_name="client:view_file",
            dsh_tool_name="read_image",
            orig_args={"AbsolutePath": "/w/workspace/fail_me.png"},
            adapted_args={"file_path": "/w/workspace/fail_me.png"},
            source="ert",
        )
        actor_p = _rri_ert_make_actor(
            session_id="ert_path_align",
            http_session=_FakeHttpSession(),
            tool_calls=[],
            invocations=[inv_rel, inv_fail],
        )
        out_0: dict[str, object] = {
            "id": "call_rel",
            "wire_call_id": "wire_rel",
            "wire_call_id_present": True,
            "name": "read_image",
            "_orig_call_name": "client:view_file",
            "output": "<path>/w/workspace/pic.png</path>\n<type>image</type>\nNormalized copy at /tmp/norm_copy.webp",
        }
        out_1: dict[str, object] = {
            "id": "call_fail",
            "wire_call_id": "wire_fail",
            "wire_call_id_present": True,
            "name": "read_image",
            "_orig_call_name": "client:view_file",
            "output": "Fallback text for failed image",
        }
        f0 = _m_ve_gemini_robin_payload._robin_build_execute_remote_tools_result_frames(
            [out_0]
        )[0]
        f1 = _m_ve_gemini_robin_payload._robin_build_execute_remote_tools_result_frames(
            [out_1]
        )[0]
        rec_p = _m_ve_gemini_robin_tool_ledger._RobinToolOutputReconcile()
        rec_p.frames = [f0, f1]
        rec_p.frame_records = [
            ("call_rel", inv_rel, "DISPATCHED", "", f0),
            ("call_fail", inv_fail, "DISPATCHED", "", f1),
        ]
        rec_p.ert_image_frame_items = [
            (0, out_0, [{"mime_type": "image/webp", "data_b64": _RRI_ERT_PNG_1X1_B64}]),
            (1, out_1, [{"mime_type": "image/png", "data_b64": _RRI_ERT_PNG_1X1_B64}]),
        ]
        await actor_p._upload_and_patch_ert_image_frames(rec_p)
        assert uploaded_names == ["/w/workspace/pic.png"]
        fn_0 = _rri_ert_decode_fn_resp(rec_p.frames[0])
        fn_1 = _rri_ert_decode_fn_resp(rec_p.frames[1])
        att_0 = _rri_ert_parse_pb(cast(bytes, fn_0[4][0][1]))
        assert att_0[2][0][1] == b"/w/workspace/pic.png"
        assert b"/w/workspace/pic.png" in cast(bytes, fn_0[3][0][1])
        assert 4 not in fn_1
        assert b"Fallback text for failed image" in cast(bytes, fn_1[3][0][1])
        ert_fr = [ev for ev in fr_events if ev[1] == "ert_image_upload"][-1][2]
        assert ert_fr["f4_mime_types"] == ["image/webp"]
        assert ert_fr["f4_file_exts"] == [".png"]
        assert ert_fr["f4_file_name_is_abs"] is True
        assert ert_fr["f3_content_matches_f4"] is True
        assert "content" in cast(list[str], ert_fr["f3_keys"])
        assert "/w/workspace/pic.png" not in json.dumps(ert_fr)

        # (b) Multi-image single frame without path -> image_1.png, image_2.png fallback & DSH XML <path> without Normalized copy
        uploaded_names.clear()
        inv_no_path = _m_ve_gemini_robin_tool_ledger._RobinToolInvocation(
            invocation_id="inv_np",
            run_id="run_np",
            wire_call_id="wire_np",
            wire_call_id_present=True,
            public_tool_call_id="call_np",
            orig_call_name="client:view_file",
            dsh_tool_name="read_image",
            orig_args={},
            adapted_args={},
            source="ert",
        )
        out_np: dict[str, object] = {
            "id": "call_np",
            "wire_call_id": "wire_np",
            "wire_call_id_present": True,
            "name": "read_image",
            "_orig_call_name": "client:view_file",
            "output": "Normalized copy at /tmp/should_not_grab.webp",
        }
        f_np = (
            _m_ve_gemini_robin_payload._robin_build_execute_remote_tools_result_frames(
                [out_np]
            )[0]
        )
        rec_np = _m_ve_gemini_robin_tool_ledger._RobinToolOutputReconcile()
        rec_np.frames = [f_np]
        rec_np.frame_records = [("call_np", inv_no_path, "DISPATCHED", "", f_np)]
        rec_np.ert_image_frame_items = [
            (
                0,
                out_np,
                [
                    {"mime_type": "image/png", "data_b64": _RRI_ERT_PNG_1X1_B64},
                    {"mime_type": "image/png", "data_b64": _RRI_ERT_PNG_1X1_B64},
                ],
            )
        ]
        await actor_p._upload_and_patch_ert_image_frames(rec_np)
        assert uploaded_names == ["image_1.png", "image_2.png"]

        # (b2) Positive control: orig_args={} & adapted_args={} with DSH XML <path> -> extracts <path> and ignores Normalized copy
        uploaded_names.clear()
        out_xml: dict[str, object] = {
            "id": "call_np",
            "wire_call_id": "wire_np",
            "wire_call_id_present": True,
            "name": "read_image",
            "_orig_call_name": "client:view_file",
            "output": "<path>/w/workspace/from_xml.png</path>\nNormalized copy at /tmp/norm.webp",
        }
        f_xml = (
            _m_ve_gemini_robin_payload._robin_build_execute_remote_tools_result_frames(
                [out_xml]
            )[0]
        )
        rec_xml = _m_ve_gemini_robin_tool_ledger._RobinToolOutputReconcile()
        rec_xml.frames = [f_xml]
        rec_xml.frame_records = [("call_np", inv_no_path, "DISPATCHED", "", f_xml)]
        rec_xml.ert_image_frame_items = [
            (
                0,
                out_xml,
                [{"mime_type": "image/png", "data_b64": _RRI_ERT_PNG_1X1_B64}],
            )
        ]
        await actor_p._upload_and_patch_ert_image_frames(rec_xml)
        assert uploaded_names == ["/w/workspace/from_xml.png"]

        # (c) Real aiohttp.ClientRequest + _robin_upload_and_process_single_file wire header verification
        import aiohttp.client_reqrep
        import yarl

        req_start = aiohttp.client_reqrep.ClientRequest(
            "POST",
            yarl.URL("https://upload.example.invalid/upload/"),
            data=b"",
            headers={"X-Goog-Upload-Command": "start"},
            skip_auto_headers={"Content-Type"},
        )
        assert "Content-Type" not in req_start.headers
        req_put = aiohttp.client_reqrep.ClientRequest(
            "PUT",
            yarl.URL("https://upload.example.invalid/upload/?upload_id=u1"),
            data=b"abc",
            headers={"X-Goog-Upload-Command": "upload, finalize"},
            skip_auto_headers={"Content-Type"},
        )
        assert "Content-Type" not in req_put.headers

        recorded_calls: list[tuple[str, dict[str, str], set[str]]] = []

        class _WireResp:
            def __init__(self, body: bytes, hdrs: dict[str, str]) -> None:
                self.status = 200
                self.headers = hdrs
                self._body = body

            async def __aenter__(self) -> _WireResp:
                return self

            async def __aexit__(self, *_a: object) -> None:
                return None

            async def read(self) -> bytes:
                return self._body

        recorded_timeouts: list[aiohttp.ClientTimeout | None] = []

        class _WireSession:
            def post(
                self,
                url: str,
                *,
                data: bytes = b"",
                headers: dict[str, str] | None = None,
                skip_auto_headers: Iterable[str] | None = None,
                timeout: aiohttp.ClientTimeout | None = None,
            ) -> _WireResp:
                _ = (url, data)
                recorded_calls.append(
                    ("POST", dict(headers or {}), set(skip_auto_headers or ()))
                )
                recorded_timeouts.append(timeout)
                return _WireResp(
                    b"", {"x-goog-upload-url": "https://upload.example.invalid/?u=1"}
                )

            def put(
                self,
                url: str,
                *,
                data: bytes = b"",
                headers: dict[str, str] | None = None,
                skip_auto_headers: Iterable[str] | None = None,
                timeout: aiohttp.ClientTimeout | None = None,
            ) -> _WireResp:
                _ = (url, data)
                recorded_calls.append(
                    ("PUT", dict(headers or {}), set(skip_auto_headers or ()))
                )
                recorded_timeouts.append(timeout)
                return _WireResp(b"/contrib_service/ttl_1d/selftest_wire_01", {})

        spec_wire = _m_ve_gemini_common_models._RobinAttachmentSpec(
            file_name="/w/workspace/wire_test.png",
            mime_type="image/png",
            raw_bytes=base64.b64decode(_RRI_ERT_PNG_1X1_B64),
            file_type=1,
        )
        _ve_patch_global("_robin_upload_and_process_single_file", orig_upload)
        up_res = await _m_ve_gemini_robin_auth._robin_upload_and_process_single_file(
            cast(aiohttp.ClientSession, _WireSession()),
            "tok_wire_unique_01",
            spec_wire,
            device_id="dev_wire_01",
            run_process_file=False,
        )
        assert up_res.blob_id == "/contrib_service/ttl_1d/selftest_wire_01"
        assert len(recorded_calls) == 2
        assert recorded_calls[0][0] == "POST"
        assert "Content-Type" in recorded_calls[0][2]
        assert recorded_calls[1][0] == "PUT"
        assert "Content-Type" not in recorded_calls[1][1]
        assert "X-Goog-Upload-Content-Length" not in recorded_calls[1][1]
        assert "Content-Type" in recorded_calls[1][2]
        for rec_to in recorded_timeouts:
            assert isinstance(rec_to, aiohttp.ClientTimeout)
            assert rec_to.total == _m_ve_core_config.GEMINI_FIRST_EVENT_TIMEOUT_SECONDS
            assert rec_to.connect == _m_ve_core_config.GEMINI_CONNECT_TIMEOUT_SECONDS
            assert (
                rec_to.sock_connect == _m_ve_core_config.GEMINI_CONNECT_TIMEOUT_SECONDS
            )
            assert (
                rec_to.sock_read == _m_ve_core_config.GEMINI_FIRST_EVENT_TIMEOUT_SECONDS
            )
        # file_uploaded debug log uses basename only (desensitized)
        fu_evts = [ev[2] for ev in fr_events if ev[1] == "file_uploaded"]
        assert fu_evts and fu_evts[-1]["file_name"] == "wire_test.png"

        # (d) X-Http-Method-Override: PUT fallback branch (custom post, non-custom put)
        override_calls: list[tuple[dict[str, str], set[str]]] = []
        override_timeouts: list[aiohttp.ClientTimeout | None] = []

        class _WirePostOnlySession:
            def post(
                self,
                url: str,
                *,
                data: bytes = b"",
                headers: dict[str, str] | None = None,
                skip_auto_headers: Iterable[str] | None = None,
                timeout: aiohttp.ClientTimeout | None = None,
            ) -> _WireResp:
                _ = (url, data)
                hdrs = dict(headers or {})
                override_calls.append((hdrs, set(skip_auto_headers or ())))
                override_timeouts.append(timeout)
                if hdrs.get("X-Http-Method-Override") == "PUT":
                    return _WireResp(
                        b"/contrib_service/ttl_1d/selftest_override_01", {}
                    )
                return _WireResp(
                    b"", {"x-goog-upload-url": "https://upload.example.invalid/?u=2"}
                )

        spec_override = _m_ve_gemini_common_models._RobinAttachmentSpec(
            file_name="/w/workspace/override_test.png",
            mime_type="image/png",
            raw_bytes=base64.b64decode(_RRI_ERT_PNG_1X1_B64) + b"\x02",
            file_type=1,
        )
        up_ov = await _m_ve_gemini_robin_auth._robin_upload_and_process_single_file(
            cast(aiohttp.ClientSession, _WirePostOnlySession()),
            "tok_wire_unique_02",
            spec_override,
            device_id="dev_wire_02",
            run_process_file=False,
        )
        assert up_ov.blob_id == "/contrib_service/ttl_1d/selftest_override_01"
        assert len(override_calls) == 2
        assert "Content-Type" in override_calls[0][1]
        assert override_calls[1][0].get("X-Http-Method-Override") == "PUT"
        assert "Content-Type" not in override_calls[1][0]
        assert "X-Goog-Upload-Content-Length" not in override_calls[1][0]
        assert "Content-Type" in override_calls[1][1]
        for ov_to in override_timeouts:
            assert isinstance(ov_to, aiohttp.ClientTimeout)
            assert ov_to.total == _m_ve_core_config.GEMINI_FIRST_EVENT_TIMEOUT_SECONDS
            assert ov_to.connect == _m_ve_core_config.GEMINI_CONNECT_TIMEOUT_SECONDS
            assert (
                ov_to.sock_connect == _m_ve_core_config.GEMINI_CONNECT_TIMEOUT_SECONDS
            )
            assert (
                ov_to.sock_read == _m_ve_core_config.GEMINI_FIRST_EVENT_TIMEOUT_SECONDS
            )

    try:
        asyncio.run(_run_actor_checks())
    finally:
        _ve_patch_global("_robin_upload_and_process_single_file", orig_upload)
        _ve_patch_global("_gemini_debug_log_event", orig_dbg)

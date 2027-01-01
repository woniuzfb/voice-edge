from __future__ import annotations
from ve.gemini.common.contracts import RobinRunStateProtocol
from ve.gemini.common.models import _robin_row_to_session_state
from ve.gemini.common.models import _dsh_extract_exit_code
from ve.gemini.common.models import _RobinSessionState
from ve.gemini.common.models import _ROBIN_SESSION_STATE_CACHE
from ve.gemini.common.store import _robin_trailing_user_start_index
from ve.gemini.common.models import _dsh_stringify_tool_output
from ve.gemini.common.models import _dsh_is_tool_error
from ve.gemini.common.models import _RobinAttachmentSpec

from collections.abc import Mapping
from typing import (
    Any,
    Sequence,
)
import asyncio
import base64
from dataclasses import dataclass, field
import hashlib
import json
import math
import os
import struct
import time
import uuid

import ve.core.config as _m_ve_core_config
import ve.gemini.common.models as _m_ve_gemini_common_models
import ve.gemini.common.protobuf as _m_ve_gemini_common_protobuf
import ve.gemini.common.store as _m_ve_gemini_common_store


def _robin_build_file_attachment_pb(
    blob_id: str,
    mime_type: str,
    file_name: str,
    *,
    file_type: int = 0,
    cache_key: str = "",
    storage_type: int = 1,
) -> bytes:
    """Encode a UserQueryAttachment protobuf message (`{ 1: FileAttachment, 2: file_name }`).

    Wire layout:
      - field 1: FileAttachment
        - field 1: blob_id (bard-storage path)
        - field 2: file_type (omitted in ProcessFileRequest; Assistant_Lamda_FileType in UserQuery.f3, e.g. 1=IMAGE, 11=PDF)
        - field 3: mime_type
        - field 4: storage_type (1)
        - field 5: cache_key (returned by ProcessFileResponse.f3.f1)
      - field 2: file_name
    """
    inner = _m_ve_gemini_common_protobuf._pb_bytes_field(1, blob_id)
    if file_type > 0:
        inner += _m_ve_gemini_common_protobuf._pb_varint_field(2, file_type)
    if mime_type:
        inner += _m_ve_gemini_common_protobuf._pb_bytes_field(3, mime_type)
    if storage_type > 0:
        inner += _m_ve_gemini_common_protobuf._pb_varint_field(4, storage_type)
    if cache_key:
        inner += _m_ve_gemini_common_protobuf._pb_bytes_field(5, cache_key)
    out = _m_ve_gemini_common_protobuf._pb_bytes_field(1, inner)
    if file_name:
        out += _m_ve_gemini_common_protobuf._pb_bytes_field(2, file_name)
    return out


def _robin_build_process_file_request(
    blob_id: str,
    mime_type: str,
    file_name: str,
    *,
    storage_type: int = 1,
    locale: str = _m_ve_gemini_common_models._ROBIN_DEFAULT_LOCALE,
    device_id: str = "",
    bard_mode_id: str | None = None,
) -> bytes:
    """Build ProcessFileRequest (`{ 1: UserQueryAttachment, 2: RequestMetadata }`)."""
    att_pb = _robin_build_file_attachment_pb(
        blob_id=blob_id,
        mime_type=mime_type,
        file_name=file_name,
        file_type=0,
        cache_key="",
        storage_type=storage_type,
    )
    req_meta = _m_ve_gemini_common_protobuf._robin_build_request_metadata(
        locale=locale, device_id=device_id, bard_mode_id=bard_mode_id
    )
    return _m_ve_gemini_common_protobuf._pb_bytes_field(
        1, att_pb
    ) + _m_ve_gemini_common_protobuf._pb_bytes_field(2, req_meta)


def _robin_parse_process_file_response(payload_bytes: bytes) -> dict[str, Any]:
    """Parse ProcessFileResponse (`{ 2: processing_status, 3: { 1: cache_key } }`)."""
    out: dict[str, Any] = {
        "processing_status": 0,
        "cache_key": "",
    }
    frames = _m_ve_gemini_common_protobuf._robin_unpack_grpc_frames(
        bytearray(payload_bytes)
    ) or [payload_bytes]
    for frame in frames:
        for fno, wtype, val in _m_ve_gemini_common_protobuf._pb_iter_fields(frame):
            if fno == 2 and wtype == 0 and isinstance(val, int):
                out["processing_status"] = int(val)
            elif fno == 3 and wtype == 2 and isinstance(val, (bytes, bytearray)):
                for sfno, swtype, sval in _m_ve_gemini_common_protobuf._pb_iter_fields(
                    bytes(val)
                ):
                    if (
                        sfno == 1
                        and swtype == 2
                        and isinstance(sval, (bytes, bytearray))
                    ):
                        key_str = bytes(sval).decode("utf-8", errors="replace").strip()
                        if key_str:
                            out["cache_key"] = key_str
    return out


def _robin_encode_query_attachment(
    att: _RobinAttachmentSpec | dict[str, Any],
) -> bytes:
    """Encode an uploaded attachment into a `UserQuery.f3` (`UserQueryAttachment`) protobuf message."""
    if isinstance(att, _RobinAttachmentSpec):
        blob_id = att.blob_id.strip()
        mime_type = att.mime_type.strip()
        file_name = att.file_name.strip()
        file_type = int(
            att.file_type
            or _m_ve_gemini_common_protobuf._robin_infer_attachment_file_type(
                mime_type, file_name
            )
        )
        cache_key = att.cache_key.strip()
        storage_type = int(att.storage_type or 1)
    elif isinstance(att, dict):
        blob_id = str(att.get("blob_id") or "").strip()
        mime_type = str(att.get("mime_type") or "application/pdf").strip()
        file_name = str(att.get("file_name") or att.get("filename") or "").strip()
        file_type = int(
            att.get("file_type")
            or _m_ve_gemini_common_protobuf._robin_infer_attachment_file_type(
                mime_type, file_name
            )
        )
        cache_key = str(att.get("cache_key") or "").strip()
        storage_type = int(att.get("storage_type") or 1)
    else:
        return b""
    if not blob_id:
        return b""
    return _robin_build_file_attachment_pb(
        blob_id=blob_id,
        mime_type=mime_type,
        file_name=file_name,
        file_type=file_type,
        cache_key=cache_key,
        storage_type=storage_type,
    )


def _robin_build_client_generate_request(
    query_text: str,
    conversation_id: str = "",
    thinking_level: str | None = None,
    remy_settings: dict[str, Any] | None = None,
    parent_request_id: str = "",
    parent_response_id: str = "",
    device_id: str = "",
    device_name: str | None = None,
    connected_folders: Sequence[str] | None = None,
    tools: Sequence[Any] | None = None,
    *,
    include_thinking_field_48: bool = False,
    dsh_sandbox_mode: str = "workspace-write",
    attachments: Sequence[_RobinAttachmentSpec | dict[str, Any]] | None = None,
    mode_category: int = _m_ve_gemini_common_models.GEMINI_ROBIN_MODE_CATEGORY_COMPLEX_TASK,
    mode_variant_id: str = "",
    steer_active_request_id: str = "",
) -> bytes:
    """Build ClientGenerateRequest (`[1000].[1001].f1`)."""
    _ = remy_settings
    clean_conv_id = str(conversation_id or "").strip()
    clean_steer_req_id = str(steer_active_request_id or "").strip()
    if clean_steer_req_id and not clean_conv_id:
        raise ValueError("steer_active_request_id requires a non-empty conversation_id")
    is_concurrent_steer = bool(clean_conv_id and clean_steer_req_id)

    user_query = _m_ve_gemini_common_protobuf._pb_bytes_field(
        1, query_text.encode("utf-8")
    )
    for att in attachments or ():
        att_pb = _robin_encode_query_attachment(att)
        if att_pb:
            user_query += _m_ve_gemini_common_protobuf._pb_bytes_field(3, att_pb)
    has_continuation = bool(
        conversation_id and parent_request_id and parent_response_id
    )
    if has_continuation:
        identifiers = (
            _m_ve_gemini_common_protobuf._pb_bytes_field(1, conversation_id)
            + _m_ve_gemini_common_protobuf._pb_bytes_field(2, parent_request_id)
            + _m_ve_gemini_common_protobuf._pb_bytes_field(3, parent_response_id)
        )
    else:
        # Turn 1 explicitly encodes three present-empty string fields: 0a 00 12 00 1a 00.
        identifiers = (
            _m_ve_gemini_common_protobuf._pb_bytes_field(1, b"")
            + _m_ve_gemini_common_protobuf._pb_bytes_field(2, b"")
            + _m_ve_gemini_common_protobuf._pb_bytes_field(3, b"")
        )

    dev_settings = _m_ve_gemini_common_protobuf._pb_bytes_field(
        4,
        _m_ve_gemini_common_protobuf._pb_bytes_field(
            1, _m_ve_gemini_common_models._robin_desktop_identity().time_zone
        ),
    )
    if device_id:
        dev_settings += _m_ve_gemini_common_protobuf._pb_bytes_field(
            12, _m_ve_gemini_common_protobuf._pb_bytes_field(1, device_id)
        )
    device_context = _m_ve_gemini_common_protobuf._pb_bytes_field(1004, dev_settings)

    eff_category = int(
        mode_category
        or _m_ve_gemini_common_models.GEMINI_ROBIN_MODE_CATEGORY_COMPLEX_TASK
    )
    cgr = _m_ve_gemini_common_protobuf._pb_bytes_field(1, user_query)
    if not is_concurrent_steer:
        cgr += _m_ve_gemini_common_protobuf._pb_bytes_field(4, identifiers)
    cgr += (
        _m_ve_gemini_common_protobuf._pb_varint_field(5, 1)
        + _m_ve_gemini_common_protobuf._pb_bytes_field(
            6, _m_ve_gemini_common_protobuf._pb_varint_field(1, 1)
        )
        + _m_ve_gemini_common_protobuf._pb_bytes_field(
            8, _m_ve_gemini_common_protobuf._pb_varint_field(1, 1)
        )
        + _m_ve_gemini_common_protobuf._pb_bytes_field(16, device_context)
        + _m_ve_gemini_common_protobuf._pb_varint_field(17, 2)
        + _m_ve_gemini_common_protobuf._pb_varint_field(18, 1)
        + _m_ve_gemini_common_protobuf._pb_varint_field(26, 41)
    )
    if is_concurrent_steer:
        steer_f46 = _m_ve_gemini_common_protobuf._pb_bytes_field(
            1, clean_conv_id
        ) + _m_ve_gemini_common_protobuf._pb_bytes_field(
            4,
            _m_ve_gemini_common_protobuf._pb_bytes_field(
                1,
                _m_ve_gemini_common_protobuf._pb_bytes_field(1, clean_steer_req_id),
            ),
        )
        cgr += _m_ve_gemini_common_protobuf._pb_bytes_field(46, steer_f46)
    cgr += _m_ve_gemini_common_protobuf._pb_varint_field(47, eff_category)

    if include_thinking_field_48 and thinking_level:
        level_enum = _m_ve_gemini_common_models.GEMINI_ROBIN_ThinkingLevel_Map.get(
            str(thinking_level).upper(), 0
        )
        if level_enum:
            cgr += _m_ve_gemini_common_protobuf._pb_varint_field(48, level_enum)

    cgr += _m_ve_gemini_common_protobuf._pb_varint_field(49, 1)

    if device_id:
        resolved_name = (
            device_name or ""
        ).strip() or _m_ve_gemini_common_protobuf._robin_local_device_name()
        folders = (
            list(connected_folders) if connected_folders is not None else [os.getcwd()]
        )
        folder_entries = b"".join(
            _m_ve_gemini_common_protobuf._pb_bytes_field(
                3, _m_ve_gemini_common_protobuf._pb_bytes_field(1, str(f))
            )
            for f in folders
            if str(f).strip()
        )
        packed_reg_caps = b"".join(
            _m_ve_gemini_common_protobuf._pb_encode_varint(c)
            for c in _m_ve_gemini_common_models.GEMINI_ROBIN_REGISTER_CAPABILITIES
        )
        consent_pb = (
            _m_ve_gemini_common_protobuf._pb_varint_field_always(1, 1)
            + _m_ve_gemini_common_protobuf._pb_varint_field(2, 1)
            if dsh_sandbox_mode == "danger-full-access"
            else _m_ve_gemini_common_protobuf._pb_varint_field_always(1, 0)
            + _m_ve_gemini_common_protobuf._pb_varint_field(2, 2)
        )
        mcp_entry = _m_ve_gemini_common_protobuf._robin_build_bundled_mcp_servers_pb(
            tools
        )
        desktop_info = (
            _m_ve_gemini_common_protobuf._pb_bytes_field(1, resolved_name)
            + folder_entries
            + _m_ve_gemini_common_protobuf._pb_bytes_field(6, device_id)
            + _m_ve_gemini_common_protobuf._pb_bytes_field(7, packed_reg_caps)
            + _m_ve_gemini_common_protobuf._pb_bytes_field(9, consent_pb)
            + (
                _m_ve_gemini_common_protobuf._pb_bytes_field(10, mcp_entry)
                if mcp_entry
                else b""
            )
        )
        remote_target = (
            _m_ve_gemini_common_protobuf._pb_bytes_field(1, device_id)
            + _m_ve_gemini_common_protobuf._pb_bytes_field(2, resolved_name)
            + _m_ve_gemini_common_protobuf._pb_bytes_field(3, desktop_info)
            + _m_ve_gemini_common_protobuf._pb_varint_field(5, 1)
        )
        cgr += _m_ve_gemini_common_protobuf._pb_bytes_field(51, remote_target)

    cgr += _m_ve_gemini_common_protobuf._pb_varint_field_always(56, 0)
    clean_variant = str(mode_variant_id or "").strip()
    if clean_variant:
        cgr += _m_ve_gemini_common_protobuf._pb_bytes_field(66, clean_variant)
    return cgr


def _robin_build_process_query_frames(
    query_text: str,
    conversation_id: str = "",
    thinking_level: str | None = None,
    remy_settings: dict[str, Any] | None = None,
    parent_request_id: str = "",
    parent_response_id: str = "",
    device_id: str = "",
    device_name: str | None = None,
    connected_folders: Sequence[str] | None = None,
    tools: Sequence[Any] | None = None,
    locale: str = _m_ve_gemini_common_models._ROBIN_DEFAULT_LOCALE,
    *,
    include_thinking_field_48: bool = False,
    dsh_sandbox_mode: str = "workspace-write",
    bard_mode_id: str | None = None,
    attachments: Sequence[_RobinAttachmentSpec | dict[str, Any]] | None = None,
    mode_category: int = _m_ve_gemini_common_models.GEMINI_ROBIN_MODE_CATEGORY_COMPLEX_TASK,
    mode_variant_id: str = "",
    steer_active_request_id: str = "",
) -> list[bytes]:
    """Build the ProcessQuery outbound gRPC frame sequence (4 frames when device_id is set)."""
    req_meta = _m_ve_gemini_common_protobuf._robin_build_request_metadata(
        locale=locale, device_id=device_id, bard_mode_id=bard_mode_id
    )
    req_uuid = _m_ve_gemini_common_protobuf._pb_bytes_field(
        1, str(uuid.uuid4()).upper()
    )
    cgr = _robin_build_client_generate_request(
        query_text=query_text,
        conversation_id=conversation_id,
        thinking_level=thinking_level,
        remy_settings=remy_settings,
        parent_request_id=parent_request_id,
        parent_response_id=parent_response_id,
        device_id=device_id,
        device_name=device_name,
        connected_folders=connected_folders,
        tools=tools,
        include_thinking_field_48=include_thinking_field_48,
        dsh_sandbox_mode=dsh_sandbox_mode,
        attachments=attachments,
        mode_category=mode_category,
        mode_variant_id=mode_variant_id,
        steer_active_request_id=steer_active_request_id,
    )
    init_req = (
        _m_ve_gemini_common_protobuf._pb_bytes_field(1, req_meta)
        + _m_ve_gemini_common_protobuf._pb_bytes_field(2, req_uuid)
        + _m_ve_gemini_common_protobuf._pb_bytes_field(
            1001, _m_ve_gemini_common_protobuf._pb_bytes_field(1, cgr)
        )
        + _m_ve_gemini_common_protobuf._pb_bytes_field(1004, b"")
    )
    if device_id:
        init_req += _m_ve_gemini_common_protobuf._pb_bytes_field(1007, b"")
    init_req += _m_ve_gemini_common_protobuf._pb_bytes_field(1013, b"")

    frame0 = _m_ve_gemini_common_protobuf._pb_bytes_field(1000, init_req)
    frame_user_input = _m_ve_gemini_common_protobuf._pb_bytes_field(
        1007,
        _m_ve_gemini_common_protobuf._pb_bytes_field(1, query_text.encode("utf-8")),
    )
    frame_commit = _m_ve_gemini_common_protobuf._pb_bytes_field(
        1007, _m_ve_gemini_common_protobuf._pb_bytes_field(2, b"")
    )

    if device_id:
        frame1 = _m_ve_gemini_common_protobuf._robin_build_device_context_frame(
            device_id=device_id,
            connected_folders=connected_folders,
            tools=tools,
            dsh_sandbox_mode=dsh_sandbox_mode,
        )
        return [frame0, frame1, frame_user_input, frame_commit]
    return [frame0, frame_user_input, frame_commit]


def _robin_build_resume_turn_frames(
    conversation_id: str,
    request_id: str,
    device_id: str = "",
    locale: str = _m_ve_gemini_common_models._ROBIN_DEFAULT_LOCALE,
    *,
    device_name: str | None = None,
    connected_folders: Sequence[str] | None = None,
    tools: Sequence[Any] | None = None,
    dsh_sandbox_mode: str = "workspace-write",
    bard_mode_id: str | None = None,
) -> list[bytes]:
    """Build the 3-frame `resumeTurn` ProcessQuery rollover sequence (`[1000]`, `[1007].1`, `[1007].2`)."""
    _ = (device_name, connected_folders, tools, dsh_sandbox_mode)
    req_meta = _m_ve_gemini_common_protobuf._robin_build_request_metadata(
        locale=locale, device_id=device_id, bard_mode_id=bard_mode_id
    )
    req_uuid = _m_ve_gemini_common_protobuf._pb_bytes_field(
        1, str(uuid.uuid4()).upper()
    )
    dev_settings = _m_ve_gemini_common_protobuf._pb_bytes_field(
        4,
        _m_ve_gemini_common_protobuf._pb_bytes_field(
            1, _m_ve_gemini_common_models._robin_desktop_identity().time_zone
        ),
    )
    if device_id:
        dev_settings += _m_ve_gemini_common_protobuf._pb_bytes_field(
            12, _m_ve_gemini_common_protobuf._pb_bytes_field(1, device_id)
        )
    resume_spec = _m_ve_gemini_common_protobuf._pb_bytes_field(
        1, conversation_id
    ) + _m_ve_gemini_common_protobuf._pb_bytes_field(
        6,
        _m_ve_gemini_common_protobuf._pb_bytes_field(
            1, _m_ve_gemini_common_protobuf._pb_bytes_field(1, request_id)
        ),
    )
    cgr = (
        _m_ve_gemini_common_protobuf._pb_bytes_field(
            1, _m_ve_gemini_common_protobuf._pb_bytes_field(1, b"")
        )
        + _m_ve_gemini_common_protobuf._pb_bytes_field(
            4, _m_ve_gemini_common_protobuf._pb_bytes_field(1, conversation_id)
        )
        + _m_ve_gemini_common_protobuf._pb_varint_field(5, 1)
        + _m_ve_gemini_common_protobuf._pb_bytes_field(
            6, _m_ve_gemini_common_protobuf._pb_varint_field(1, 1)
        )
        + _m_ve_gemini_common_protobuf._pb_bytes_field(
            8, _m_ve_gemini_common_protobuf._pb_varint_field(1, 1)
        )
        + _m_ve_gemini_common_protobuf._pb_bytes_field(
            16, _m_ve_gemini_common_protobuf._pb_bytes_field(1004, dev_settings)
        )
        + _m_ve_gemini_common_protobuf._pb_varint_field(17, 2)
        + _m_ve_gemini_common_protobuf._pb_varint_field(18, 1)
        + _m_ve_gemini_common_protobuf._pb_varint_field(26, 41)
        + _m_ve_gemini_common_protobuf._pb_bytes_field(46, resume_spec)
        + _m_ve_gemini_common_protobuf._pb_varint_field(49, 1)
    )
    init_req = (
        _m_ve_gemini_common_protobuf._pb_bytes_field(1, req_meta)
        + _m_ve_gemini_common_protobuf._pb_bytes_field(2, req_uuid)
        + _m_ve_gemini_common_protobuf._pb_bytes_field(
            1001, _m_ve_gemini_common_protobuf._pb_bytes_field(1, cgr)
        )
        + _m_ve_gemini_common_protobuf._pb_bytes_field(1004, b"")
    )
    if device_id:
        init_req += _m_ve_gemini_common_protobuf._pb_bytes_field(1007, b"")
    init_req += _m_ve_gemini_common_protobuf._pb_bytes_field(1013, b"")

    frame0 = _m_ve_gemini_common_protobuf._pb_bytes_field(1000, init_req)
    frame_user_input = _m_ve_gemini_common_protobuf._pb_bytes_field(
        1007, _m_ve_gemini_common_protobuf._pb_bytes_field(1, b"")
    )
    frame_commit = _m_ve_gemini_common_protobuf._pb_bytes_field(
        1007, _m_ve_gemini_common_protobuf._pb_bytes_field(2, b"")
    )
    return [frame0, frame_user_input, frame_commit]


def _robin_build_half_close_frame() -> bytes:
    """Build Ext 1010 HalfCloseRequest (`d2 3e 00`)."""
    return _m_ve_gemini_common_protobuf._pb_bytes_field(1010, b"")


def _robin_build_execute_remote_tools_connect_frame(conversation_id: str) -> bytes:
    """Build ExecuteRemoteToolsRequest connect frame (`{ 1: { 1: conversation_id } }`)."""
    return _m_ve_gemini_common_protobuf._pb_bytes_field(
        1, _m_ve_gemini_common_protobuf._pb_bytes_field(1, conversation_id)
    )


def _robin_build_execute_remote_tools_result_frame(
    name: str,
    call_id: str,
    response_dict: dict[str, Any],
    *,
    call_id_present: bool = True,
    attachments: Sequence[Mapping[str, str]] | None = None,
) -> bytes:
    """Build ExecuteRemoteToolsRequest FunctionResponse frame."""
    clean_name = str(name or "").strip()
    for prefix in ("client:", "dsh:", "veh:", "client/", "dsh/", "veh/"):
        if clean_name.startswith(prefix):
            clean_name = clean_name[len(prefix) :].strip()
            break
    fn_resp = _m_ve_gemini_common_protobuf._pb_bytes_field(1, clean_name)
    if call_id_present or call_id:
        fn_resp += _m_ve_gemini_common_protobuf._pb_bytes_field(2, str(call_id or ""))
    _internal_keys = (
        "_ve_mcp_images",
        "_robin_ert_attachments",
        "_robin_image_upload_note",
    )
    safe_response_dict = (
        {k: v for k, v in response_dict.items() if k not in _internal_keys}
        if isinstance(response_dict, dict)
        and any(k in response_dict for k in _internal_keys)
        else response_dict
    )
    first_valid_att: tuple[str, str, str] | None = None
    if attachments:
        for att in attachments:
            if not isinstance(att, Mapping):
                continue
            blob_id = str(att.get("blob_id") or "").strip()
            mime_type = str(att.get("mime_type") or "").strip()
            file_name = str(att.get("file_name") or "").strip() or "image.png"
            if not blob_id or not mime_type:
                continue
            first_valid_att = (blob_id, mime_type, file_name)
            break
    if (
        first_valid_att is not None
        and isinstance(safe_response_dict, dict)
        and "content" in safe_response_dict
        and safe_response_dict["content"] != first_valid_att[2]
    ):
        safe_response_dict = dict(safe_response_dict)
        prev_content = str(safe_response_dict["content"] or "").strip()
        if prev_content:
            existing_note = str(safe_response_dict.get("note") or "").strip()
            safe_response_dict["note"] = (
                f"{existing_note}\n{prev_content}" if existing_note else prev_content
            )
        is_err_status = str(
            safe_response_dict.get("status") or ""
        ).strip().lower() == "error" or bool(safe_response_dict.get("error"))
        if clean_name in ("view_file", "read_image") and not is_err_status:
            safe_response_dict["content"] = first_valid_att[2]
        else:
            safe_response_dict.pop("content", None)
    fn_resp += _m_ve_gemini_common_protobuf._pb_bytes_field(
        3, _m_ve_gemini_common_protobuf._pb_encode_struct(safe_response_dict)
    )
    if first_valid_att is not None:
        att_pb = _robin_build_file_attachment_pb(
            blob_id=first_valid_att[0],
            mime_type=first_valid_att[1],
            file_name=first_valid_att[2],
            file_type=1,
            cache_key="",
            storage_type=1,
        )
        fn_resp += _m_ve_gemini_common_protobuf._pb_bytes_field(4, att_pb)
    return _m_ve_gemini_common_protobuf._pb_bytes_field(
        2, _m_ve_gemini_common_protobuf._pb_bytes_field(1, fn_resp)
    )


def _robin_build_execute_remote_tools_failure_frame(
    call_id: str, error_message: str, *, name: str = "execute_mcp"
) -> bytes:
    """Build an ERT FunctionResponse frame reporting a structured tool error."""
    return _robin_build_execute_remote_tools_result_frame(
        name=name,
        call_id=call_id,
        response_dict={"error": str(error_message or "Tool execution failed")},
        call_id_present=True,
    )


def _robin_truncate_tool_output(text: str, max_chars: int | None = None) -> str:
    """Truncate oversized tool output (90,000 head + 20,000 tail at 120,000 limit) so ERT frames stay within server limits."""
    eff_max = (
        _m_ve_core_config._ROBIN_TOOL_OUTPUT_MAX_CHARS
        if max_chars is None
        else int(max_chars)
    )
    s = str(text or "")
    if len(s) <= eff_max:
        return s
    if eff_max == 120000:
        head_len = 90000
        tail_len = 20000
    else:
        head_len = int(eff_max * 0.75)
        tail_len = max(0, int(eff_max / 6))
    if tail_len < 100 or head_len + tail_len >= len(s):
        return s[:eff_max]
    omitted = len(s) - head_len - tail_len
    return (
        f"{s[:head_len]}\n"
        f"...[TRUNCATED {omitted} chars by voice_edge relay]...\n"
        f"{s[-tail_len:]}"
    )


GEMINI_ROBIN_COMMAND_TRUNCATION_SUFFIX = "\n[...truncated]"


def _robin_truncate_command_output(
    text: str,
    max_chars: int | None = None,
) -> str:
    """Truncate `run_command` / `command_status` output while preserving the tail traceback and exit status."""
    eff_max = (
        _m_ve_core_config.GEMINI_ROBIN_COMMAND_OUTPUT_MAX_CHARS
        if max_chars is None
        else int(max_chars)
    )
    s = str(text or "")
    if len(s) <= eff_max:
        return s
    marker = "\n[...truncated...]\n"
    if eff_max <= len(marker) + 32:
        return s[:eff_max] + GEMINI_ROBIN_COMMAND_TRUNCATION_SUFFIX
    budget = eff_max - len(marker)
    tail_len = min(4000, budget // 2)
    head_len = budget - tail_len
    return f"{s[:head_len]}{marker}{s[-tail_len:]}"


def _robin_normalize_ert_attachments(raw_atts: object) -> list[dict[str, str]]:
    """Normalize valid ERT attachment dicts so f3 Struct and f4 wire entries stay identical."""
    if not isinstance(raw_atts, list):
        return []
    valid_atts: list[dict[str, str]] = []
    for raw_att in raw_atts:
        if not isinstance(raw_att, dict):
            continue
        b_id = str(raw_att.get("blob_id") or "").strip()
        m_type = str(raw_att.get("mime_type") or "").strip()
        f_name = str(raw_att.get("file_name") or "").strip()
        if b_id and m_type:
            valid_atts.append(
                {
                    "blob_id": b_id,
                    "mime_type": m_type,
                    "file_name": f_name or "image.png",
                }
            )
    return valid_atts


def _robin_project_tool_result_dict(item: dict[str, Any]) -> dict[str, Any]:
    """Project one reconciled tool output into the per-tool result dictionary.

    Source-neutral: the ERT adapter encodes the returned dict as a `FunctionResponse`
    frame, and the Relay adapter carries the very same dict as MCP `content` text, so
    field names, truncation and error semantics can never drift between channels.
    """
    orig_name = str(
        item.get("_orig_call_name") or item.get("name") or "execute_mcp"
    ).strip()
    for prefix in ("client:", "dsh:", "veh:", "client/", "dsh/", "veh/"):
        if orig_name.startswith(prefix):
            orig_name = orig_name[len(prefix) :].strip()
            break
    raw_out = item.get("output")
    out_str = _robin_truncate_tool_output(_dsh_stringify_tool_output(raw_out))
    is_err = _dsh_is_tool_error(out_str)
    spliced_notice = str(item.get("_spliced_user_notice") or "").strip()
    raw_orig_args = item.get("_orig_args")
    orig_args: dict[str, Any] = raw_orig_args if isinstance(raw_orig_args, dict) else {}
    mcp_server = str(item.get("_mcp_server") or "").strip()
    mcp_tool = str(item.get("_mcp_tool") or "").strip()
    notice_embedded_in_output = False

    if orig_name == "execute_mcp" or mcp_tool:
        eff_mcp_tool = mcp_tool or str(item.get("name") or "").strip()
        eff_mcp_tool_norm = eff_mcp_tool
        if (
            eff_mcp_tool_norm.lower().startswith("custom_mcp__")
            and ":" in eff_mcp_tool_norm
        ):
            eff_mcp_tool_norm = eff_mcp_tool_norm.split(":", 1)[1].strip()
        for prefix in ("client:", "dsh:", "veh:", "client/", "dsh/", "veh/"):
            if eff_mcp_tool_norm.lower().startswith(prefix):
                eff_mcp_tool_norm = eff_mcp_tool_norm[len(prefix) :].strip()
                break
        is_shell_mcp = eff_mcp_tool_norm.lower() in (
            "bash",
            "pwsh",
            "run_command",
            "command_status",
        )
        mcp_out_str = (
            _robin_truncate_command_output(out_str) if is_shell_mcp else out_str
        )
        if not is_shell_mcp and spliced_notice:
            notice_block = f"--- [Harness Notice] ---\n{spliced_notice}"
            mcp_out_str = (
                f"{mcp_out_str}\n\n{notice_block}"
                if mcp_out_str.strip()
                else notice_block
            )
            notice_embedded_in_output = True
        struct_dict: dict[str, Any] = {
            "server": mcp_server
            or _m_ve_gemini_common_models.GEMINI_ROBIN_MCP_SERVER_NAME,
            "tool": eff_mcp_tool,
            "output": mcp_out_str,
        }
        if is_err:
            struct_dict["error"] = mcp_out_str if is_shell_mcp else out_str
    elif orig_name == "list_mcp":
        if isinstance(raw_out, dict):
            struct_dict = dict(raw_out)
        else:
            struct_dict = {"servers": []}
    else:
        struct_dict = {}
        if isinstance(raw_out, dict):
            struct_dict.update(raw_out)
        elif orig_name in ("view_file", "read_image"):
            if is_err:
                struct_dict["status"] = "error"
                struct_dict["error"] = out_str
                struct_dict["content"] = ""
            else:
                valid_atts = _robin_normalize_ert_attachments(
                    item.get("_robin_ert_attachments")
                )
                struct_dict["status"] = "success"
                if valid_atts:
                    struct_dict["content"] = valid_atts[0]["file_name"]
                    stripped_out = out_str.strip()
                    if stripped_out and stripped_out != struct_dict["content"]:
                        struct_dict["note"] = out_str
                else:
                    struct_dict["content"] = out_str
        elif orig_name == "list_dir":
            dir_path = str(
                orig_args.get("DirectoryPath") or orig_args.get("path") or "."
            )
            lines = [ln for ln in out_str.splitlines() if ln.strip()][:50]
            struct_dict = {
                "path": dir_path,
                "count": str(len(lines)),
                "entries": lines,
                "status": "error" if is_err else "success",
            }
            if is_err:
                struct_dict["error"] = out_str
        elif orig_name == "find_by_name":
            search_dir = str(
                orig_args.get("SearchDirectory")
                or orig_args.get("DirectoryPath")
                or orig_args.get("path")
                or "."
            )
            pat_q = str(
                orig_args.get("Pattern")
                or orig_args.get("FilePattern")
                or orig_args.get("pattern")
                or "*"
            )
            lines = [ln for ln in out_str.splitlines() if ln.strip()][:50]
            struct_dict = {
                "path": search_dir,
                "query": pat_q,
                "count": str(len(lines)),
                "matches": lines,
                "status": "error" if is_err else "success",
            }
            if is_err:
                struct_dict["error"] = out_str
        elif orig_name == "grep_search":
            search_path = str(
                orig_args.get("SearchPath") or orig_args.get("path") or "."
            )
            query_q = str(orig_args.get("Query") or orig_args.get("pattern") or "")
            lines = [ln for ln in out_str.splitlines() if ln.strip()][:50]
            struct_dict = {
                "path": search_path,
                "query": query_q,
                "match_count": str(len(lines)),
                "results": lines,
                "status": "error" if is_err else "success",
            }
            if is_err:
                struct_dict["error"] = out_str
        elif orig_name == "write_to_file":
            target_path = str(
                orig_args.get("TargetFile")
                or orig_args.get("FilePath")
                or orig_args.get("file_path")
                or orig_args.get("path")
                or ""
            )
            content_val = str(
                orig_args.get("Content") or orig_args.get("content") or ""
            )
            struct_dict["path"] = target_path
            struct_dict["size"] = str(len(content_val.encode("utf-8")))
            if is_err or "not found" in out_str.lower():
                struct_dict["success"] = "false"
                struct_dict["error"] = out_str
            else:
                struct_dict["success"] = "true"
        elif orig_name in (
            "replace_file_content",
            "multi_replace_file_content",
        ):
            target_path = str(
                orig_args.get("TargetFile")
                or orig_args.get("FilePath")
                or orig_args.get("file_path")
                or orig_args.get("path")
                or ""
            )
            struct_dict["path"] = target_path
            if is_err or "not found" in out_str.lower():
                struct_dict["success"] = "false"
                struct_dict["total_replacements"] = "0"
                struct_dict["error"] = out_str
            else:
                struct_dict["success"] = "true"
                struct_dict["total_replacements"] = "1"
        elif orig_name == "run_command":
            cmd_str = str(
                orig_args.get("CommandLine") or orig_args.get("command") or ""
            )
            cwd_str = str(orig_args.get("Cwd") or orig_args.get("workdir") or "")
            exit_code_m = _dsh_extract_exit_code(out_str)
            exit_code_str = (
                exit_code_m if exit_code_m is not None else ("1" if is_err else "0")
            )
            cmd_stdout = _robin_truncate_command_output(out_str)
            struct_dict = {
                "command": cmd_str,
                "working_directory": cwd_str,
                "exit_code": exit_code_str,
                "stdout": cmd_stdout,
                "status": "done",
            }
            if exit_code_str != "0" or is_err:
                struct_dict["stderr"] = cmd_stdout
        else:
            struct_dict["output"] = out_str
            if is_err:
                struct_dict["error"] = out_str
    if spliced_notice and orig_name != "list_mcp" and not notice_embedded_in_output:
        struct_dict["harness_user_notice"] = (
            f"--- [Harness Notice] ---\n{spliced_notice}"
        )
    harness_notice = str(item.get("_robin_harness_notice") or "").strip()
    if harness_notice:
        struct_dict["harness_notice"] = harness_notice
    img_note = str(item.get("_robin_image_upload_note") or "").strip()
    if img_note:
        struct_dict["image_upload_note"] = img_note
    valid_atts_guard = _robin_normalize_ert_attachments(
        item.get("_robin_ert_attachments")
    )
    if valid_atts_guard:
        first_att_name = valid_atts_guard[0]["file_name"]
        if "content" in struct_dict and struct_dict["content"] != first_att_name:
            prev_content = str(struct_dict["content"] or "").strip()
            if prev_content:
                existing_note = str(struct_dict.get("note") or "").strip()
                struct_dict["note"] = (
                    f"{existing_note}\n{prev_content}"
                    if existing_note
                    else prev_content
                )
            is_err_status = (
                is_err
                or str(struct_dict.get("status") or "").strip().lower() == "error"
                or bool(struct_dict.get("error"))
            )
            if orig_name in ("view_file", "read_image") and not is_err_status:
                struct_dict["content"] = first_att_name
            else:
                struct_dict.pop("content", None)
    return struct_dict


_ROBIN_WAIT_AGENT_TOOL_DESC_SUFFIX = (
    "Note: wait_agent blocks local tool execution until it finishes; please wait "
    "patiently for it to return rather than treating it as unresponsive."
)

_ROBIN_WAIT_AGENT_RUNTIME_RULE = (
    "(5) `wait_agent` blocks local tool execution while waiting; other local tool "
    "calls issued while it is waiting will be delayed until it finishes, so please "
    "wait patiently for `wait_agent` to return rather than treating tools as "
    "unresponsive."
)


def _robin_parse_env_int(
    raw: str | None,
    *,
    default: int,
    allow_zero_disable: bool = False,
    min_value: int = 1,
) -> int:
    """Parse an integer environment override with safe fallback and clamping."""
    if raw is None:
        return default
    stripped = str(raw).strip()
    if not stripped:
        return default
    try:
        val = int(stripped)
    except ValueError:
        return default
    if allow_zero_disable and val <= 0:
        return 0
    if val < min_value:
        return default
    return val


def _robin_step_config() -> tuple[int, int, int, int]:
    """Dynamically read Robin step governance thresholds from environment variables."""
    limit_default = int(_m_ve_core_config._ROBIN_STEP_LIMIT_DEFAULT)
    wait_warn_default = int(_m_ve_core_config._ROBIN_STEP_WAIT_AGENT_WARN_DEFAULT)
    high_warn_default = int(_m_ve_core_config._ROBIN_STEP_HIGH_WATERMARK_WARN_DEFAULT)
    interval_default = int(_m_ve_core_config._ROBIN_STEP_WARN_INTERVAL_DEFAULT)
    limit = _robin_parse_env_int(
        os.getenv("GEMINI_ROBIN_STEP_LIMIT", str(limit_default)),
        default=limit_default,
        min_value=1,
    )
    wait_warn = _robin_parse_env_int(
        os.getenv("GEMINI_ROBIN_STEP_WAIT_AGENT_WARN", str(wait_warn_default)),
        default=wait_warn_default,
        allow_zero_disable=True,
        min_value=1,
    )
    high_warn = _robin_parse_env_int(
        os.getenv("GEMINI_ROBIN_STEP_HIGH_WATERMARK_WARN", str(high_warn_default)),
        default=high_warn_default,
        allow_zero_disable=True,
        min_value=1,
    )
    interval = _robin_parse_env_int(
        os.getenv("GEMINI_ROBIN_STEP_WARN_INTERVAL", str(interval_default)),
        default=interval_default,
        min_value=1,
    )
    return limit, wait_warn, high_warn, interval


def _robin_is_wait_agent_timed_out(raw_output: Any) -> bool:
    """Return True if and only if a wait_agent output payload parses as a JSON object with timedOut=true."""
    if isinstance(raw_output, dict):
        return raw_output.get("timedOut") is True
    text = _dsh_stringify_tool_output(raw_output).strip()
    if not text or not text.startswith("{"):
        return False
    try:
        parsed = json.loads(text)
    except Exception:
        return False
    return isinstance(parsed, dict) and parsed.get("timedOut") is True


def _robin_build_wait_agent_blocking_dict(
    *,
    orig_name: str,
    mcp_server: str = "",
    mcp_tool: str = "",
) -> dict[str, Any]:
    """Build the non-error structured notice returned when another tool arrives during wait_agent."""
    msg = (
        "wait_agent is currently blocking local tool execution while waiting for "
        "subagent/input events. Please wait patiently for wait_agent to finish — "
        "tools are not unresponsive."
    )
    resp: dict[str, Any] = {
        "status": "wait_agent_blocking",
        "output": msg,
        "harness_notice": msg,
    }
    if orig_name == "execute_mcp":
        resp["server"] = (
            mcp_server or _m_ve_gemini_common_models.GEMINI_ROBIN_MCP_SERVER_NAME
        )
        resp["tool"] = mcp_tool or orig_name
    return resp


def _robin_evaluate_step_notice(
    run: RobinRunStateProtocol,
    candidate_step: int,
    *,
    had_wait_agent: bool,
    wait_agent_timed_out: bool = False,
    had_other_tool: bool = False,
) -> tuple[str, bool, bool]:
    """Evaluate tiered step budget and parallel wait_agent notices for a completed Robin step."""
    limit, wait_warn, high_warn, interval = _robin_step_config()
    remaining = max(0, limit - candidate_step)
    urgent_threshold = max(1, limit - 10)
    parts: list[str] = []
    tier1_triggered = False
    tier2_triggered = False

    if wait_warn > 0 and candidate_step >= wait_warn and had_wait_agent:
        wait_interval = min(interval, 5) if wait_agent_timed_out else interval
        if (
            run.last_wait_agent_warn_step == 0
            or candidate_step - run.last_wait_agent_warn_step >= wait_interval
        ):
            tier1_triggered = True
            parts.append(
                f"[Step Budget Notice] Current turn step {candidate_step}/{limit} "
                f"({remaining} remaining). For THIS turn only (because step usage is "
                "already high), if you are only waiting on running subagents, you may "
                "end this turn now to reset the step budget — the host runtime will "
                "automatically wake you in a fresh turn when subagents finish or send "
                "messages. Once woken in the new turn, step usage resets to 0 and normal "
                "turn handling applies."
            )

    if high_warn > 0 and candidate_step >= high_warn:
        high_interval = (
            min(interval, 5) if candidate_step >= urgent_threshold else interval
        )
        if (
            run.last_high_watermark_warn_step == 0
            or candidate_step - run.last_high_watermark_warn_step >= high_interval
        ):
            tier2_triggered = True
            parts.append(
                f"[Step Budget Warning] Current turn step {candidate_step}/{limit} "
                f"({remaining} remaining before the upstream hard cutoff). Plan to "
                "checkpoint progress and wrap up cleanly at a safe boundary."
            )

    if had_wait_agent and had_other_tool:
        parts.append(
            "[wait_agent Notice] wait_agent blocks local tool execution while waiting; "
            "other local tools invoked alongside it wait until wait_agent finishes. "
            "Please wait patiently for wait_agent to return."
        )

    if not parts:
        return "", False, False
    return "\n".join(parts), tier1_triggered, tier2_triggered


def _robin_build_execute_remote_tools_result_frames(
    tool_outputs: Sequence[dict[str, Any]],
) -> list[bytes]:
    """Encode reconciled tool results into independent ERT FunctionResponse frames."""
    frames: list[bytes] = []
    for item in tool_outputs:
        orig_name = str(
            item.get("_orig_call_name") or item.get("name") or "execute_mcp"
        ).strip()
        for prefix in ("client:", "dsh:", "veh:", "client/", "dsh/", "veh/"):
            if orig_name.startswith(prefix):
                orig_name = orig_name[len(prefix) :].strip()
                break
        wire_call_id = str(
            item.get("wire_call_id")
            if "wire_call_id" in item
            else item.get("id")
            if "id" in item
            else ""
        )
        wire_id_present = bool(item.get("wire_call_id_present", True))
        valid_atts = _robin_normalize_ert_attachments(
            item.get("_robin_ert_attachments")
        )
        ert_atts: list[dict[str, str]] | None = valid_atts or None
        frames.append(
            _robin_build_execute_remote_tools_result_frame(
                name=orig_name,
                call_id=wire_call_id,
                response_dict=_robin_project_tool_result_dict(item),
                call_id_present=wire_id_present,
                attachments=ert_atts,
            )
        )
    return frames


def _robin_build_robin_op_result_frames(
    op_id: str, tool_outputs: Sequence[dict[str, Any]]
) -> list[bytes]:
    """Build legacy Ext 1008 RobinOpResultStream frames when an inline op_id is used."""
    _ = op_id
    return _robin_build_execute_remote_tools_result_frames(tool_outputs)


def _robin_build_report_presence_frame(
    conversation_id: str,
    device_id: str = "",
    locale: str = _m_ve_gemini_common_models._ROBIN_DEFAULT_LOCALE,
    *,
    is_active: bool = True,
    bard_mode_id: str | None = None,
) -> bytes:
    """Build ReportClientPresenceRequest (`{ 1: conv_id, 2: is_active, 3: RequestMetadata }`)."""
    req_meta = _m_ve_gemini_common_protobuf._robin_build_request_metadata(
        locale=locale, device_id=device_id, bard_mode_id=bard_mode_id
    )
    return (
        _m_ve_gemini_common_protobuf._pb_bytes_field(1, conversation_id)
        + _m_ve_gemini_common_protobuf._pb_varint_field_always(2, 1 if is_active else 0)
        + _m_ve_gemini_common_protobuf._pb_bytes_field(3, req_meta)
    )


def _robin_build_abort_generation_frame(
    conversation_id: str,
    request_id: str,
    device_id: str = "",
    locale: str = _m_ve_gemini_common_models._ROBIN_DEFAULT_LOCALE,
    *,
    bard_mode_id: str | None = None,
) -> bytes:
    """Build AbortGenerationRequest (`{ 1: { 1: conv_id, 2: req_id }, 3: 0, 4: RequestMetadata }`)."""
    req_meta = _m_ve_gemini_common_protobuf._robin_build_request_metadata(
        locale=locale, device_id=device_id, bard_mode_id=bard_mode_id
    )
    target_ids = _m_ve_gemini_common_protobuf._pb_bytes_field(
        1, conversation_id
    ) + _m_ve_gemini_common_protobuf._pb_bytes_field(2, request_id)
    return (
        _m_ve_gemini_common_protobuf._pb_bytes_field(1, target_ids)
        + _m_ve_gemini_common_protobuf._pb_varint_field_always(3, 0)
        + _m_ve_gemini_common_protobuf._pb_bytes_field(4, req_meta)
    )


def _robin_build_list_turns_frame(
    conversation_id: str,
    device_id: str = "",
    locale: str = _m_ve_gemini_common_models._ROBIN_DEFAULT_LOCALE,
    limit: int | None = None,
    *,
    bard_mode_id: str | None = None,
) -> bytes:
    """Build ListConversationTurnsRequest (`{ 1: conv_id, 2: limit, 4: { 1: 1 }, 6: RequestMetadata, 7: DeviceContext }`)."""
    eff_limit = (
        _m_ve_core_config._ROBIN_LIST_TURNS_DEFAULT_LIMIT
        if limit is None
        else int(limit)
    )
    req_meta = _m_ve_gemini_common_protobuf._robin_build_request_metadata(
        locale=locale, device_id=device_id, bard_mode_id=bard_mode_id
    )
    dev_ctx = _m_ve_gemini_common_protobuf._pb_bytes_field(
        1004,
        _m_ve_gemini_common_protobuf._pb_bytes_field(
            4,
            _m_ve_gemini_common_protobuf._pb_bytes_field(
                1, _m_ve_gemini_common_models._robin_desktop_identity().time_zone
            ),
        ),
    )
    return (
        _m_ve_gemini_common_protobuf._pb_bytes_field(1, conversation_id)
        + _m_ve_gemini_common_protobuf._pb_varint_field(2, max(1, eff_limit))
        + _m_ve_gemini_common_protobuf._pb_bytes_field(
            4, _m_ve_gemini_common_protobuf._pb_varint_field(1, 1)
        )
        + _m_ve_gemini_common_protobuf._pb_bytes_field(6, req_meta)
        + _m_ve_gemini_common_protobuf._pb_bytes_field(7, dev_ctx)
    )


def _robin_build_list_conversations_request(
    limit: int | None = None,
    device_id: str = "",
    locale: str = _m_ve_gemini_common_models._ROBIN_DEFAULT_LOCALE,
    *,
    bard_mode_id: str | None = None,
) -> bytes:
    """Build ListConversationsRequest (`{ 1: limit, 3: { 1: 0, 4: 0 }, 4: RequestMetadata }`) matching Gemini.app."""
    eff_limit = (
        _m_ve_core_config._ROBIN_LIST_CONVERSATIONS_DEFAULT_LIMIT
        if limit is None
        else int(limit)
    )
    req_meta = _m_ve_gemini_common_protobuf._robin_build_request_metadata(
        locale=locale, device_id=device_id, bard_mode_id=bard_mode_id
    )
    filter_spec = _m_ve_gemini_common_protobuf._pb_varint_field_always(
        1, 0
    ) + _m_ve_gemini_common_protobuf._pb_varint_field_always(4, 0)
    return (
        _m_ve_gemini_common_protobuf._pb_varint_field(1, max(1, eff_limit))
        + _m_ve_gemini_common_protobuf._pb_bytes_field(3, filter_spec)
        + _m_ve_gemini_common_protobuf._pb_bytes_field(4, req_meta)
    )


def _robin_parse_list_conversations_response(raw: bytes) -> dict[str, str]:
    """Parse ListConversationsResponse into `{conversation_id: title}`."""
    titles: dict[str, str] = {}
    buf = bytearray(raw)
    frames = _m_ve_gemini_common_protobuf._robin_unpack_grpc_frames(buf)
    if not frames and raw:
        frames = [bytes(raw)]
    for frame in frames:
        for fno, wtype, val in _m_ve_gemini_common_protobuf._pb_iter_fields(frame):
            # Conversations repeat at the top level as field 1 in the live service
            # (`f1 { 1: conversation_id, 2: title }`); field 2 is kept for older shapes.
            if (
                fno not in (1, 2)
                or wtype != 2
                or not isinstance(val, (bytes, bytearray))
            ):
                continue
            if not val:
                continue
            conv_id = ""
            title = ""
            for cfno, cwtype, cval in _m_ve_gemini_common_protobuf._pb_iter_fields(
                bytes(val)
            ):
                if cfno == 1 and cwtype == 2 and isinstance(cval, (bytes, bytearray)):
                    conv_id = bytes(cval).decode("utf-8", errors="replace").strip()
                elif cfno == 2 and cwtype == 2 and isinstance(cval, (bytes, bytearray)):
                    title = bytes(cval).decode("utf-8", errors="replace").strip()
            if conv_id and title:
                titles[conv_id] = title
    return titles


def _robin_pb_payload_is_struct(payload: bytes) -> bool:
    """Return True when `payload` is a protobuf `Struct` (map<string, Value>)."""
    if not payload:
        return False
    try:
        entries = list(_m_ve_gemini_common_protobuf._pb_iter_fields(payload))
    except Exception:
        return False
    if not entries:
        return False
    for fno, wtype, entry in entries:
        if fno != 1 or wtype != 2 or not isinstance(entry, (bytes, bytearray)):
            return False
        try:
            kv = list(_m_ve_gemini_common_protobuf._pb_iter_fields(bytes(entry)))
        except Exception:
            return False
        if not kv or kv[0][0] != 1 or kv[0][1] != 2:
            return False
    return True


def _robin_parse_function_call_message(payload: bytes) -> dict[str, Any] | None:
    """Decode an ERT `FunctionCall` (`{1: name, 2: id, 3: Struct args}`).

    Returns None when `payload` is not a plain FunctionCall: the legacy wrapper
    (`RobinOp` carrying extension 1082) and non-message payloads are rejected so the
    caller can fall back to the legacy extraction path.
    """
    if not payload:
        return None
    try:
        fields = list(_m_ve_gemini_common_protobuf._pb_iter_fields(payload))
    except Exception:
        return None
    if not fields or any(fno == 1082 for fno, _w, _v in fields):
        return None
    name = ""
    raw_id = b""
    raw_args = b""
    id_present = False
    for fno, wtype, val in fields:
        if wtype != 2 or not isinstance(val, (bytes, bytearray)):
            return None
        if fno == 1:
            name = bytes(val).decode("utf-8", errors="replace").strip()
        elif fno == 2:
            raw_id = bytes(val)
            id_present = True
        elif fno == 3:
            raw_args = bytes(val)
        else:
            return None
    if not name:
        return None
    if _robin_pb_payload_is_struct(raw_id) and not _robin_pb_payload_is_struct(
        raw_args
    ):
        call_id = raw_args.decode("utf-8", errors="replace").strip()
        args = _m_ve_gemini_common_protobuf._pb_decode_struct(raw_id)
        id_present = True
    else:
        call_id = raw_id.decode("utf-8", errors="replace").strip()
        args = (
            _m_ve_gemini_common_protobuf._pb_decode_struct(raw_args) if raw_args else {}
        )
    return {
        "name": name,
        "id": call_id,
        "id_present": id_present,
        "args": args,
    }


def _robin_parse_function_call_args_message(payload: bytes) -> list[dict[str, Any]]:
    """Decode ClientFunctionCallArgs (`[1082] { 1: repeated FunctionCall }`)."""
    calls: list[dict[str, Any]] = []
    for fno, wtype, val in _m_ve_gemini_common_protobuf._pb_iter_fields(payload):
        if fno != 1 or wtype != 2 or not isinstance(val, (bytes, bytearray)):
            continue
        parsed_fc = _robin_parse_function_call_message(bytes(val))
        if parsed_fc is not None:
            calls.append(parsed_fc)
            continue
        call_name = ""
        call_id = ""
        call_id_present = False
        call_args: dict[str, Any] = {}
        for cfno, cwtype, cval in _m_ve_gemini_common_protobuf._pb_iter_fields(
            bytes(val)
        ):
            if cfno == 1 and cwtype == 2 and isinstance(cval, (bytes, bytearray)):
                call_name = bytes(cval).decode("utf-8", errors="replace").strip()
            elif cfno == 2 and cwtype == 2 and isinstance(cval, (bytes, bytearray)):
                call_args = _m_ve_gemini_common_protobuf._pb_decode_struct(bytes(cval))
            elif cfno == 3 and cwtype == 2 and isinstance(cval, (bytes, bytearray)):
                call_id = bytes(cval).decode("utf-8", errors="replace").strip()
                call_id_present = True
        if call_name:
            calls.append(
                {
                    "name": call_name,
                    "id": call_id,
                    "id_present": call_id_present,
                    "args": call_args,
                }
            )
    return calls


def _robin_extract_function_calls_from_robin_op(
    robin_op: bytes,
) -> list[dict[str, Any]]:
    """Extract executable FunctionCalls from a RobinOp payload (`[1082]` extension)."""
    calls: list[dict[str, Any]] = []
    for fno, wtype, val in _m_ve_gemini_common_protobuf._pb_iter_fields(robin_op):
        if fno == 1082 and wtype == 2 and isinstance(val, (bytes, bytearray)):
            calls.extend(_robin_parse_function_call_args_message(bytes(val)))
        elif fno in (1, 2, 3, 5) and wtype == 2 and isinstance(val, (bytes, bytearray)):
            for sfno, swtype, sval in _m_ve_gemini_common_protobuf._pb_iter_fields(
                bytes(val)
            ):
                if (
                    sfno == 1082
                    and swtype == 2
                    and isinstance(sval, (bytes, bytearray))
                ):
                    calls.extend(_robin_parse_function_call_args_message(bytes(sval)))
    return calls


def _robin_parse_execute_remote_tools_response(frame_bytes: bytes) -> dict[str, Any]:
    """Decode one ExecuteRemoteToolsResponse gRPC frame.

    Wire layout (verified against live task-mode traffic):
      - field 1: RemoteToolConnectResponse { 1: connected(bool), 2: session_id(str) }
      - field 2: DispatchRemoteToolRequest { 1: FunctionCall{1:name, 2:id, 3:Struct},
                                             5: conversation_id }
      - field 3: RemoteToolSessionComplete

    `field 2.1` is a plain FunctionCall, not a RobinOp wrapper: real `list_mcp` arrives
    as `12 10 0a 0e 0a 08 "list_mcp" 12 00 1a 00` with an empty id and empty args Struct.
    The extension-1082 shape is kept only as a legacy fallback.
    """
    out: dict[str, Any] = {
        "connected": False,
        "connect_ack_present": False,
        "session_id": "",
        "conversation_id": "",
        "session_complete": False,
        "tool_calls": [],
        "unexpected_confirm_ops": [],
        "op_id": "",
    }
    for fno, wtype, val in _m_ve_gemini_common_protobuf._pb_iter_fields(frame_bytes):
        if fno == 1 and wtype == 2 and isinstance(val, (bytes, bytearray)):
            out["connect_ack_present"] = True
            inner_bytes = bytes(val)
            if not inner_bytes:
                out["connected"] = True
            else:
                for cfno, cwtype, cval in _m_ve_gemini_common_protobuf._pb_iter_fields(
                    inner_bytes
                ):
                    if cfno == 1 and cwtype == 0:
                        out["connected"] = bool(int(cval))
                    elif (
                        cfno == 2
                        and cwtype == 2
                        and isinstance(cval, (bytes, bytearray))
                    ):
                        out["session_id"] = (
                            bytes(cval).decode("utf-8", errors="replace").strip()
                        )
        elif fno == 3 and wtype == 2:
            out["session_complete"] = True
        elif fno == 5 and wtype == 2 and isinstance(val, (bytes, bytearray)):
            out["conversation_id"] = (
                bytes(val).decode("utf-8", errors="replace").strip()
            )
        elif fno == 2 and wtype == 2 and isinstance(val, (bytes, bytearray)):
            dispatch = bytes(val)
            for dfno, dwtype, dval in _m_ve_gemini_common_protobuf._pb_iter_fields(
                dispatch
            ):
                if dfno == 1 and dwtype == 2 and isinstance(dval, (bytes, bytearray)):
                    direct_call = _robin_parse_function_call_message(bytes(dval))
                    if direct_call is not None:
                        out["tool_calls"].append(direct_call)
                        continue
                    robin_op = bytes(dval)
                    op_name = ""
                    for (
                        ofno,
                        owtype,
                        oval,
                    ) in _m_ve_gemini_common_protobuf._pb_iter_fields(robin_op):
                        if (
                            ofno == 1
                            and owtype == 2
                            and isinstance(oval, (bytes, bytearray))
                        ):
                            out["op_id"] = (
                                bytes(oval).decode("utf-8", errors="replace").strip()
                            )
                        elif (
                            ofno == 2
                            and owtype == 2
                            and isinstance(oval, (bytes, bytearray))
                        ):
                            op_name = (
                                bytes(oval).decode("utf-8", errors="replace").strip()
                            )
                    extracted_calls = _robin_extract_function_calls_from_robin_op(
                        robin_op
                    )
                    if extracted_calls:
                        if (
                            out["op_id"]
                            and len(extracted_calls) == 1
                            and not extracted_calls[0].get("id")
                        ):
                            extracted_calls[0]["id"] = out["op_id"]
                            extracted_calls[0]["id_present"] = True
                        out["tool_calls"].extend(extracted_calls)
                    elif out["op_id"] or op_name:
                        out["unexpected_confirm_ops"].append(
                            {
                                "name": op_name or "confirm_action",
                                "id": out["op_id"],
                            }
                        )
                elif (
                    dfno == 1082
                    and dwtype == 2
                    and isinstance(dval, (bytes, bytearray))
                ):
                    out["tool_calls"].extend(
                        _robin_parse_function_call_args_message(bytes(dval))
                    )
    return out


class TranscriptMsgTag:
    """Message-level classification tags produced by `_gemini_parse_transcript`."""

    SYSTEM_PROMPT = "SYSTEM_PROMPT"
    HUMAN_TURN = "HUMAN_TURN"
    RUNTIME_POLICY_OR_TIME_CTX = "RUNTIME_POLICY_OR_TIME_CTX"
    MID_TURN_SPLICED_USER = "MID_TURN_SPLICED_USER"
    TOOL_INJECTED_MEDIA = "TOOL_INJECTED_MEDIA"
    BG_JOB_NOTICE = "BG_JOB_NOTICE"
    COMPACTION_CHECKPOINT = "COMPACTION_CHECKPOINT"
    COMPACTION_DUP_ASSISTANT = "COMPACTION_DUP_ASSISTANT"
    SYNTHETIC_FORK_PROMPT = "SYNTHETIC_FORK_PROMPT"
    SYNTHETIC_FORK_REPLY = "SYNTHETIC_FORK_REPLY"
    EMPTY_ASSISTANT_STUB = "EMPTY_ASSISTANT_STUB"
    MODEL_STEP = "MODEL_STEP"
    TOOL_OUTPUT = "TOOL_OUTPUT"
    UNCOMPACT_MARKER = "UNCOMPACT_MARKER"
    IGNORED = "IGNORED"


@dataclass
class GeminiTranscriptView:
    """Immutable single-pass parsed representation of an OpenAI `messages` list."""

    client_kind: str
    msg_count: int
    msg_tags: tuple[str, ...]
    is_title_req: bool
    is_compaction_req: bool
    is_uncompact_req: bool
    is_auxiliary_req: bool
    is_post_turn_notice_only: bool
    has_prior_turn: bool
    fork_id: str
    fork_choice: str
    is_immediate_fork_answer: bool
    mid_turn_user_indices: frozenset[int]
    clean_turns: list[tuple[str, str]]
    prior_turns: list[tuple[str, str]]
    turns_through_user: list[tuple[str, str]]
    prompt_blocks: list[str]
    prompt_context: str
    policy: dict[str, str]
    has_explicit_policy: bool
    compaction_signature: str
    effective_last_role: str
    last_asst_msg_for_hop: dict[str, Any] | None
    last_asst_hop_key: str
    last_asst_tc_ids: frozenset[str]
    tail_tool_outputs: list[dict[str, Any]]
    tail_tool_ids: frozenset[str]
    tail_user_msgs: list[dict[str, Any]]
    tail_spliced_user_texts: list[str]
    tail_human_user_texts: list[str]
    tail_human_attachments: list[_RobinAttachmentSpec]
    tail_notice_user_count: int
    saw_ve_fork_tool_reply: bool
    is_ve_fork_tool_reply: bool
    is_tool_continuation: bool
    first_user_norm: str = ""
    first_assistant_norm: str = ""
    trailing_user_start_idx: int = 0
    tail_has_crashed_tool: bool = False
    tail_has_aborted_tool: bool = False
    tail_aborted_tool_ids: frozenset[str] = field(default_factory=frozenset)
    tail_steer_user_texts: list[str] = field(default_factory=list)
    tail_seen_turn_boundary: bool = False

    def summary_dict(self) -> dict[str, Any]:
        """Return a compact JSON-serializable summary of this `GeminiTranscriptView`."""
        tag_counts: dict[str, int] = {}
        for tg in self.msg_tags:
            tag_counts[tg] = tag_counts.get(tg, 0) + 1
        return {
            "client_kind": self.client_kind,
            "msg_count": self.msg_count,
            "tag_counts": tag_counts,
            "clean_turns_count": len(self.clean_turns),
            "prior_turns_count": len(self.prior_turns),
            "effective_last_role": self.effective_last_role,
            "is_tool_continuation": self.is_tool_continuation,
            "has_prior_turn": self.has_prior_turn,
            "compacted": bool(self.compaction_signature),
            "tail_tool_ids": sorted(self.tail_tool_ids),
            "last_asst_tc_ids": sorted(self.last_asst_tc_ids),
            "tail_has_crashed_tool": self.tail_has_crashed_tool,
            "tail_has_aborted_tool": self.tail_has_aborted_tool,
            "tail_aborted_tool_ids": sorted(self.tail_aborted_tool_ids),
            "tail_steer_count": len(self.tail_steer_user_texts),
        }


def _gemini_parse_transcript(
    messages: Sequence[Any],
    *,
    body: dict[str, Any] | None = None,
    tools: Sequence[Any] | None = None,
    backend: str = "robin",
    ais_session: Any = None,
) -> GeminiTranscriptView:
    """Parse `messages` in one unified pass into a `GeminiTranscriptView`."""
    msg_list = list(messages or ())
    eff_tools = tools
    if eff_tools is None and isinstance(body, dict):
        raw_t = body.get("tools")
        if isinstance(raw_t, Sequence):
            eff_tools = raw_t
    client_kind = _m_ve_gemini_common_store._gemini_detect_client_dialect(
        msg_list, body=body, tools=eff_tools
    )
    is_uncompact_req = _m_ve_gemini_common_store._is_gemini_uncompact_request(
        msg_list, body=body
    )
    is_title_req = (
        False
        if is_uncompact_req
        else _m_ve_gemini_common_store._is_gemini_title_generation_request(
            msg_list, eff_tools
        )
    )
    is_compaction_req = (
        False
        if (is_uncompact_req or is_title_req)
        else _m_ve_gemini_common_store._is_gemini_compaction_summary_request(
            msg_list, eff_tools
        )
    )
    is_auxiliary_req = bool(is_title_req or is_compaction_req or is_uncompact_req)
    fork_id, fork_choice, is_immediate_fork_answer = (
        _m_ve_gemini_common_store._dsh_extract_latest_fork_decision(msg_list)
    )
    mid_turn_indices = (
        _m_ve_gemini_common_store._ais_identify_mid_turn_user_indices(
            msg_list, ais_session
        )
        if backend == "aistudio"
        else _m_ve_gemini_common_store._robin_identify_mid_turn_user_indices(msg_list)
    )
    clean_turns, prompt_blocks = _m_ve_gemini_common_store._dsh_partition_messages(
        msg_list, mid_turn_user_indices=mid_turn_indices
    )
    crash_ctx = _m_ve_gemini_common_store._dsh_extract_crash_recovery_context(msg_list)
    if crash_ctx and crash_ctx not in prompt_blocks:
        prompt_blocks = [*prompt_blocks, crash_ctx]
    prompt_context = "\n\n".join(prompt_blocks).strip()

    # Derive turn anchors (`prior_turns`, `turns_through_user`) directly from `clean_turns`
    if not clean_turns:
        prior_turns: list[tuple[str, str]] = []
        turns_through_user: list[tuple[str, str]] = []
    else:
        last_non_sys_msg = _m_ve_gemini_common_store._dsh_last_effective_non_sys_msg(
            msg_list
        )
        last_is_terminal_assistant = bool(
            isinstance(last_non_sys_msg, dict)
            and str(last_non_sys_msg.get("role") or "") == "assistant"
            and not last_non_sys_msg.get("tool_calls")
        )
        if last_is_terminal_assistant:
            prior_turns = list(clean_turns)
            turns_through_user = list(clean_turns)
        else:
            last_user_idx = max(
                (i for i, (r, _) in enumerate(clean_turns) if r == "user"),
                default=-1,
            )
            if last_user_idx < 0:
                prior_turns = list(clean_turns)
                turns_through_user = list(clean_turns)
            else:
                prior_turns = list(clean_turns[:last_user_idx])
                turns_through_user = list(clean_turns[: last_user_idx + 1])

    policy = _m_ve_gemini_common_store._dsh_extract_policy(msg_list)
    has_explicit_policy = _m_ve_gemini_common_store._dsh_messages_has_explicit_policy(
        msg_list
    )
    compaction_sig = _m_ve_gemini_common_store._dsh_latest_compaction_signature(
        msg_list
    )
    is_post_turn_notice_only = (
        not is_auxiliary_req
        and _m_ve_gemini_common_store._dsh_has_trailing_post_turn_job_notice_only(
            msg_list
        )
    )
    has_prior_turn = _m_ve_gemini_common_store._dsh_has_prior_turn(msg_list)
    first_user_norm, first_assistant_norm = (
        _m_ve_gemini_common_store._dsh_extract_first_turn_identity(
            msg_list, strip_compaction=True
        )
    )
    trailing_user_start_idx = _robin_trailing_user_start_index(msg_list)

    # Classify each message with a diagnostic tag
    tags: list[str] = []
    pending_comp_sum = ""
    for idx, m in enumerate(msg_list):
        if not isinstance(m, dict):
            tags.append(TranscriptMsgTag.IGNORED)
            continue
        r = str(m.get("role") or "")
        if r == "system":
            tags.append(TranscriptMsgTag.SYSTEM_PROMPT)
        elif r == "tool":
            if _m_ve_gemini_common_store._dsh_extract_ve_fork_choice_from_tool_msg(m)[
                0
            ]:
                tags.append(TranscriptMsgTag.SYNTHETIC_FORK_REPLY)
            else:
                tags.append(TranscriptMsgTag.TOOL_OUTPUT)
        elif r == "assistant":
            if _m_ve_gemini_common_store._dsh_is_ve_fork_assistant_msg(m):
                tags.append(TranscriptMsgTag.SYNTHETIC_FORK_PROMPT)
            elif _m_ve_gemini_common_store._dsh_is_empty_assistant_stub(m):
                tags.append(TranscriptMsgTag.EMPTY_ASSISTANT_STUB)
            else:
                raw_a = _m_ve_gemini_common_store._dsh_extract_message_plain_text(m)
                has_tcs = bool(
                    isinstance(m.get("tool_calls"), list) and m.get("tool_calls")
                )
                if (
                    pending_comp_sum
                    and not has_tcs
                    and _m_ve_gemini_common_store._dsh_is_compaction_duplicate_assistant(
                        raw_a, pending_comp_sum
                    )
                ):
                    pending_comp_sum = ""
                    tags.append(TranscriptMsgTag.COMPACTION_DUP_ASSISTANT)
                else:
                    pending_comp_sum = ""
                    tags.append(TranscriptMsgTag.MODEL_STEP)
        elif r == "user":
            raw_u = _m_ve_gemini_common_store._dsh_extract_message_plain_text(m)
            if raw_u.strip() == _m_ve_gemini_common_store._VE_UNCOMPACT_MARKER:
                tags.append(TranscriptMsgTag.UNCOMPACT_MARKER)
                continue
            clean_u, _ = _m_ve_gemini_common_store._dsh_split_user_text_and_context(
                raw_u
            )
            clean_u_s = clean_u.strip()
            is_comp, _, sum_in, trail_u = (
                _m_ve_gemini_common_store._dsh_parse_compaction_user_text(clean_u)
            )
            if is_comp:
                pending_comp_sum = "" if trail_u else sum_in
                tags.append(TranscriptMsgTag.COMPACTION_CHECKPOINT)
            elif idx in mid_turn_indices:
                tags.append(TranscriptMsgTag.MID_TURN_SPLICED_USER)
            elif _m_ve_gemini_common_store._dsh_is_job_notice_text(
                clean_u_s
            ) and not _m_ve_gemini_common_models._dsh_user_msg_has_media_blocks(m):
                tags.append(TranscriptMsgTag.BG_JOB_NOTICE)
            elif (
                not clean_u.strip()
                and not _m_ve_gemini_common_models._dsh_user_msg_has_media_blocks(m)
            ):
                tags.append(TranscriptMsgTag.RUNTIME_POLICY_OR_TIME_CTX)
            else:
                tags.append(TranscriptMsgTag.HUMAN_TURN)
        else:
            tags.append(TranscriptMsgTag.IGNORED)

    # Reverse tail scan for tool continuation / hop binding
    last_role = (
        str(msg_list[-1].get("role") or "")
        if msg_list and isinstance(msg_list[-1], dict)
        else ""
    )
    effective_last_role = ""
    pending_pure_rem_tail_user = False
    saw_ve_fork_tool_reply = False
    last_asst_msg_for_hop: dict[str, Any] | None = None
    last_asst_hop_key = ""
    last_asst_tc_ids: set[str] = set()
    tail_tool_ids: set[str] = set()
    tail_tool_outputs: list[dict[str, Any]] = []
    tail_user_msgs: list[dict[str, Any]] = []
    tail_user_msg_indices: list[int] = []
    tail_spliced_user_texts: list[str] = []
    for rev_idx in range(len(msg_list) - 1, -1, -1):
        rev_m = msg_list[rev_idx]
        if not isinstance(rev_m, dict):
            continue
        r = str(rev_m.get("role") or "")
        if r == "tool":
            if _m_ve_gemini_common_store._dsh_extract_ve_fork_choice_from_tool_msg(
                rev_m
            )[0]:
                saw_ve_fork_tool_reply = True
                continue
            if not effective_last_role:
                effective_last_role = r
            if saw_ve_fork_tool_reply or is_immediate_fork_answer:
                continue
            tail_tool_outputs.append(rev_m)
            tid = str(rev_m.get("tool_call_id") or rev_m.get("id") or "").strip()
            if tid:
                tail_tool_ids.add(tid)
        elif r == "user":
            tail_user_msgs.append(rev_m)
            tail_user_msg_indices.append(rev_idx)
            raw_u = _m_ve_gemini_common_store._dsh_extract_message_plain_text(rev_m)
            u_clean, _ = _m_ve_gemini_common_store._dsh_split_user_text_and_context(
                raw_u
            )
            u_clean_s = u_clean.strip()
            has_u_media = _m_ve_gemini_common_models._dsh_user_msg_has_media_blocks(
                rev_m
            )
            if not effective_last_role and (u_clean_s or has_u_media):
                is_pure_rem_u = False
                if not has_u_media and u_clean_s:
                    cands_rev, _ = (
                        _m_ve_gemini_common_store._dsh_scan_boundary_system_reminder_blocks(
                            u_clean_s
                        )
                    )
                    if cands_rev:
                        parts_rev: list[str] = []
                        cur_rev = 0
                        for cs_rv, ce_rv, _ in cands_rev:
                            parts_rev.append(u_clean_s[cur_rev:cs_rv])
                            cur_rev = ce_rv
                        parts_rev.append(u_clean_s[cur_rev:])
                        if not "\n\n".join(parts_rev).strip():
                            is_pure_rem_u = True
                if is_pure_rem_u:
                    pending_pure_rem_tail_user = True
                else:
                    effective_last_role = r
        elif r == "assistant":
            if _m_ve_gemini_common_store._dsh_is_ve_fork_assistant_msg(
                rev_m
            ) or _m_ve_gemini_common_store._dsh_is_empty_assistant_stub(rev_m):
                continue
            if not effective_last_role:
                effective_last_role = r
            last_asst_msg_for_hop = rev_m
            last_asst_hop_key = _m_ve_gemini_common_models._dsh_assistant_hop_key(
                rev_m, rev_idx
            )
            for tc in rev_m.get("tool_calls") or []:
                if isinstance(tc, dict):
                    tid = str(tc.get("id") or "").strip()
                    if tid:
                        last_asst_tc_ids.add(tid)
            break
    is_tool_cont_ctx = bool(tail_tool_outputs) or (
        backend == "aistudio" and bool(last_asst_tc_ids)
    )
    if pending_pure_rem_tail_user and not is_tool_cont_ctx:
        effective_last_role = "user"
    if not effective_last_role:
        effective_last_role = last_role
    tail_tool_outputs.reverse()
    tail_user_msgs.reverse()
    tail_user_msg_indices.reverse()

    tail_has_crashed_tool = any(
        _m_ve_gemini_common_store._dsh_is_crashed_tool_output(
            _dsh_stringify_tool_output(tm.get("content"))
        )
        for tm in tail_tool_outputs
        if isinstance(tm, dict)
    )
    tail_aborted_tool_ids: set[str] = set()
    for tm in tail_tool_outputs:
        if not isinstance(tm, dict):
            continue
        if _m_ve_gemini_common_store._dsh_is_aborted_tool_output(
            _dsh_stringify_tool_output(tm.get("content"))
        ):
            tid_ab = str(tm.get("tool_call_id") or tm.get("id") or "").strip()
            if tid_ab and (not last_asst_tc_ids or tid_ab in last_asst_tc_ids):
                tail_aborted_tool_ids.add(tid_ab)
    tail_has_aborted_tool = bool(tail_aborted_tool_ids)
    tail_human_user_texts: list[str] = []
    tail_human_attachments: list[_RobinAttachmentSpec] = []
    tail_steer_user_texts: list[str] = []
    seen_att_keys: set[tuple[str, str]] = set()
    tail_notice_user_count = 0
    seen_turn_boundary = False
    injected_media_rem = (
        _m_ve_gemini_common_models._dsh_count_tool_injected_media_quota(
            last_asst_msg_for_hop, tail_tool_outputs
        )
    )
    for u_idx, um in zip(tail_user_msg_indices, tail_user_msgs, strict=False):
        raw_u_m = _m_ve_gemini_common_store._dsh_extract_message_plain_text(um)
        u_clean_m, u_ctx_m = _m_ve_gemini_common_store._dsh_split_user_text_and_context(
            raw_u_m
        )
        u_clean_m = u_clean_m.strip()
        cands_m, _ = (
            _m_ve_gemini_common_store._dsh_scan_boundary_system_reminder_blocks(
                u_clean_m
            )
        )
        if cands_m:
            rem_parts_m: list[str] = []
            rem_cur_m = 0
            for cs_m, ce_m, _ in cands_m:
                rem_parts_m.append(u_clean_m[rem_cur_m:cs_m])
                rem_cur_m = ce_m
            rem_parts_m.append(u_clean_m[rem_cur_m:])
            u_no_rem_m = "\n\n".join(rem_parts_m).strip()
        else:
            u_no_rem_m = u_clean_m
        has_u_media_m = _m_ve_gemini_common_models._dsh_user_msg_has_media_blocks(um)
        if any(
            _m_ve_gemini_common_store._dsh_is_turn_boundary_context_block(
                c, allow_turn1_step1=(has_prior_turn or bool(last_asst_tc_ids))
            )
            for c in u_ctx_m
        ):
            seen_turn_boundary = True
        if not u_clean_m and not has_u_media_m:
            if (
                not seen_turn_boundary
                and not tail_human_user_texts
                and not tail_human_attachments
            ):
                tail_notice_user_count += 1
            continue
        elif (
            is_tool_cont_ctx
            and not tail_has_aborted_tool
            and not tail_has_crashed_tool
            and not has_u_media_m
            and not seen_turn_boundary
            and not tail_human_user_texts
            and not tail_human_attachments
            and not u_no_rem_m
            and bool(cands_m)
        ):
            tail_notice_user_count += 1
            continue
        if (
            bool(u_no_rem_m)
            and _m_ve_gemini_common_store._dsh_is_job_notice_text(u_no_rem_m)
            and not has_u_media_m
        ):
            tail_spliced_user_texts.append(
                u_no_rem_m
                if (
                    seen_turn_boundary or tail_has_crashed_tool or tail_has_aborted_tool
                )
                else u_clean_m
            )
            tail_notice_user_count += 1
            continue
        if (
            injected_media_rem > 0
            and not seen_turn_boundary
            and _m_ve_gemini_common_store._dsh_is_tool_injected_media_user_msg(
                um, last_asst_msg_for_hop
            )
        ):
            injected_media_rem -= 1
            tail_notice_user_count += 1
            continue
        if u_clean_m:
            tail_spliced_user_texts.append(u_clean_m)
        elif has_u_media_m:
            tail_spliced_user_texts.append("[attachment]")
        u_after_notice = _m_ve_gemini_common_store._dsh_strip_job_notice_prefix(
            u_clean_m
        )
        msg_specs = _m_ve_gemini_common_store._robin_extract_message_attachments(um)
        if (
            u_idx in mid_turn_indices
            and not seen_turn_boundary
            and not tail_has_crashed_tool
            and not tail_has_aborted_tool
            and not msg_specs
            and not _m_ve_gemini_common_models._dsh_user_msg_has_media_blocks(um)
        ):
            if u_after_notice:
                tail_steer_user_texts.append(u_after_notice)
            continue
        for sp in msg_specs:
            dk = (sp.sha256 or sp.blob_id, sp.file_name)
            if dk not in seen_att_keys:
                seen_att_keys.add(dk)
                tail_human_attachments.append(sp)
        if u_after_notice:
            tail_human_user_texts.append(u_after_notice)
        elif (
            not msg_specs
            and _m_ve_gemini_common_models._dsh_user_msg_has_media_blocks(um)
        ):
            tail_human_user_texts.append("[attachment]")

    if pending_pure_rem_tail_user and (
        bool(tail_human_user_texts)
        or bool(tail_human_attachments)
        or seen_turn_boundary
    ):
        effective_last_role = "user"

    is_ve_fork_tool_reply = bool(
        (fork_id and is_immediate_fork_answer)
        or saw_ve_fork_tool_reply
        or (
            tail_tool_ids
            and all(
                tid.startswith(_m_ve_gemini_common_store._VE_FORK_CALL_ID_PREFIX)
                for tid in tail_tool_ids
            )
        )
    )
    all_tail_users_mid_turn = bool(
        last_asst_tc_ids
        and tail_user_msg_indices
        and not tail_has_crashed_tool
        and not tail_has_aborted_tool
        and not seen_turn_boundary
        and not tail_human_attachments
        and all(u_idx in mid_turn_indices for u_idx in tail_user_msg_indices)
    )
    is_tool_continuation = bool(
        not is_auxiliary_req
        and not is_ve_fork_tool_reply
        and not is_post_turn_notice_only
        and not tail_has_aborted_tool
        and (
            all_tail_users_mid_turn
            or (
                not bool(tail_human_user_texts)
                and not bool(tail_human_attachments)
                and (
                    bool(tail_tool_outputs)
                    or effective_last_role == "tool"
                    or (
                        backend == "aistudio"
                        and effective_last_role == "assistant"
                        and bool(last_asst_tc_ids)
                    )
                )
            )
        )
    )
    return GeminiTranscriptView(
        client_kind=client_kind,
        msg_count=len(msg_list),
        msg_tags=tuple(tags),
        is_title_req=is_title_req,
        is_compaction_req=is_compaction_req,
        is_uncompact_req=is_uncompact_req,
        is_auxiliary_req=is_auxiliary_req,
        is_post_turn_notice_only=is_post_turn_notice_only,
        has_prior_turn=has_prior_turn,
        fork_id=fork_id,
        fork_choice=fork_choice,
        is_immediate_fork_answer=is_immediate_fork_answer,
        mid_turn_user_indices=frozenset(mid_turn_indices),
        clean_turns=clean_turns,
        prior_turns=prior_turns,
        turns_through_user=turns_through_user,
        prompt_blocks=prompt_blocks,
        prompt_context=prompt_context,
        policy=policy,
        has_explicit_policy=has_explicit_policy,
        compaction_signature=compaction_sig,
        effective_last_role=effective_last_role,
        last_asst_msg_for_hop=last_asst_msg_for_hop,
        last_asst_hop_key=last_asst_hop_key,
        last_asst_tc_ids=frozenset(last_asst_tc_ids),
        tail_tool_outputs=tail_tool_outputs,
        tail_tool_ids=frozenset(tail_tool_ids),
        tail_user_msgs=tail_user_msgs,
        tail_spliced_user_texts=tail_spliced_user_texts,
        tail_human_user_texts=tail_human_user_texts,
        tail_human_attachments=tail_human_attachments,
        tail_notice_user_count=tail_notice_user_count,
        saw_ve_fork_tool_reply=saw_ve_fork_tool_reply,
        is_ve_fork_tool_reply=is_ve_fork_tool_reply,
        is_tool_continuation=is_tool_continuation,
        first_user_norm=first_user_norm,
        first_assistant_norm=first_assistant_norm,
        trailing_user_start_idx=trailing_user_start_idx,
        tail_has_crashed_tool=tail_has_crashed_tool,
        tail_has_aborted_tool=tail_has_aborted_tool,
        tail_aborted_tool_ids=frozenset(tail_aborted_tool_ids),
        tail_steer_user_texts=tail_steer_user_texts,
        tail_seen_turn_boundary=seen_turn_boundary,
    )


def _robin_effective_human_user_indices(msg_list: Sequence[object]) -> list[int]:
    """Return indices of effective human user messages, excluding `tool_injected_media` messages."""
    norm_msgs: list[tuple[int, dict[str, object]]] = []
    for orig_idx, raw_m in enumerate(msg_list):
        if isinstance(raw_m, Mapping):
            norm_msgs.append(
                (orig_idx, raw_m if isinstance(raw_m, dict) else dict(raw_m))
            )

    human_indices: list[int] = []
    last_asst_msg: dict[str, object] | None = None
    injected_media_rem = 0
    seg_has_tool_outputs = False
    seg_has_crashed_or_aborted_tool = False
    seg_seen_human = False
    seen_turn_boundary = False
    has_prior_turn = False
    for pos, (orig_idx, m) in enumerate(norm_msgs):
        role = str(m.get("role") or "")
        if role == "assistant":
            if _m_ve_gemini_common_store._dsh_is_ve_fork_assistant_msg(
                m
            ) or _m_ve_gemini_common_store._dsh_is_empty_assistant_stub(m):
                continue
            last_asst_msg = m
            has_prior_turn = True
            seen_turn_boundary = False
            seg_seen_human = False
            seg_tool_outputs: list[dict[str, object]] = []
            for _, next_m in norm_msgs[pos + 1 :]:
                next_role = str(next_m.get("role") or "")
                if next_role == "assistant":
                    if _m_ve_gemini_common_store._dsh_is_ve_fork_assistant_msg(
                        next_m
                    ) or _m_ve_gemini_common_store._dsh_is_empty_assistant_stub(next_m):
                        continue
                    break
                if next_role != "tool":
                    continue
                if _m_ve_gemini_common_store._dsh_extract_ve_fork_choice_from_tool_msg(
                    next_m
                )[0]:
                    continue
                seg_tool_outputs.append(next_m)
            seg_has_tool_outputs = bool(seg_tool_outputs)
            seg_has_crashed_or_aborted_tool = any(
                _m_ve_gemini_common_store._dsh_is_crashed_tool_output(
                    _dsh_stringify_tool_output(tm.get("content"))
                )
                or _m_ve_gemini_common_store._dsh_is_aborted_tool_output(
                    _dsh_stringify_tool_output(tm.get("content"))
                )
                for tm in seg_tool_outputs
            )
            injected_media_rem = (
                _m_ve_gemini_common_models._dsh_count_tool_injected_media_quota(
                    last_asst_msg, seg_tool_outputs
                )
            )
            continue
        if role != "user":
            continue
        raw_u = _m_ve_gemini_common_store._dsh_extract_message_plain_text(m)
        u_clean, u_ctx = _m_ve_gemini_common_store._dsh_split_user_text_and_context(
            raw_u
        )
        u_clean = u_clean.strip()
        cands_u, _ = (
            _m_ve_gemini_common_store._dsh_scan_boundary_system_reminder_blocks(u_clean)
        )
        if cands_u:
            rem_parts_u: list[str] = []
            rem_cur_u = 0
            for cs_u, ce_u, _ in cands_u:
                rem_parts_u.append(u_clean[rem_cur_u:cs_u])
                rem_cur_u = ce_u
            rem_parts_u.append(u_clean[rem_cur_u:])
            u_no_rem = "\n\n".join(rem_parts_u).strip()
        else:
            u_no_rem = u_clean
        has_media = _m_ve_gemini_common_models._dsh_user_msg_has_media_blocks(m)
        if any(
            _m_ve_gemini_common_store._dsh_is_turn_boundary_context_block(
                c, allow_turn1_step1=has_prior_turn
            )
            for c in u_ctx
        ):
            seen_turn_boundary = True
        if not u_clean and not has_media:
            continue
        if (
            bool(u_no_rem)
            and _m_ve_gemini_common_store._dsh_is_job_notice_text(u_no_rem)
            and not has_media
        ):
            continue
        if (
            seg_has_tool_outputs
            and not seg_has_crashed_or_aborted_tool
            and not has_media
            and not seen_turn_boundary
            and not seg_seen_human
            and not u_no_rem
            and bool(cands_u)
        ):
            continue
        if (
            injected_media_rem > 0
            and not seen_turn_boundary
            and _m_ve_gemini_common_store._dsh_is_tool_injected_media_user_msg(
                m, last_asst_msg
            )
        ):
            injected_media_rem -= 1
            continue
        seg_seen_human = True
        human_indices.append(orig_idx)
    return human_indices


def _robin_extract_concurrent_steer_delta(
    messages: Sequence[object],
    transcript: GeminiTranscriptView,
    steer_src_run: RobinRunStateProtocol | None,
) -> tuple[str, list[_RobinAttachmentSpec]]:
    """Extract only newly appended steer user text and attachments relative to `steer_src_run.initial_messages`."""
    cur_msgs = [
        m if isinstance(m, dict) else dict(m)
        for m in messages
        if isinstance(m, Mapping)
    ]
    src_msgs_raw = steer_src_run.initial_messages if steer_src_run is not None else ()
    src_msgs = [
        m if isinstance(m, dict) else dict(m)
        for m in src_msgs_raw
        if isinstance(m, Mapping)
    ]

    last_asst_idx = -1
    for rev_idx in range(len(cur_msgs) - 1, -1, -1):
        rev_m = cur_msgs[rev_idx]
        if str(rev_m.get("role") or "") != "assistant":
            continue
        if _m_ve_gemini_common_store._dsh_is_ve_fork_assistant_msg(
            rev_m
        ) or _m_ve_gemini_common_store._dsh_is_empty_assistant_stub(rev_m):
            continue
        last_asst_idx = rev_idx
        break

    delta_start: int | None = None
    if src_msgs:
        src_human_indices = _robin_effective_human_user_indices(src_msgs)
        cur_human_indices = _robin_effective_human_user_indices(cur_msgs)
        src_human_set = set(src_human_indices)
        cur_human_set = set(cur_human_indices)
        prefix_end: int | None = None
        if len(cur_msgs) > len(src_msgs) and [
            (str(m.get("role") or ""), i in src_human_set)
            for i, m in enumerate(src_msgs)
        ] == [
            (str(m.get("role") or ""), i in cur_human_set)
            for i, m in enumerate(cur_msgs[: len(src_msgs)])
        ]:
            prefix_end = len(src_msgs)
        else:
            src_human_user_count = len(src_human_indices)
            if src_human_user_count > 0:
                if len(cur_human_indices) > src_human_user_count:
                    prefix_end = cur_human_indices[src_human_user_count - 1] + 1
        if prefix_end is not None:
            delta_start = max(prefix_end, last_asst_idx + 1)

    if delta_start is not None:
        last_asst_msg = cur_msgs[last_asst_idx] if last_asst_idx >= 0 else None
        has_tail_tools = False
        has_tail_crashed_or_aborted_tool = False
        if last_asst_idx >= 0:
            tail_tool_outputs = []
            for tm in cur_msgs[last_asst_idx + 1 :]:
                if str(tm.get("role") or "") != "tool":
                    continue
                if _m_ve_gemini_common_store._dsh_extract_ve_fork_choice_from_tool_msg(
                    tm
                )[0]:
                    continue
                tail_tool_outputs.append(tm)
            has_tail_tools = bool(tail_tool_outputs)
            has_tail_crashed_or_aborted_tool = any(
                _m_ve_gemini_common_store._dsh_is_crashed_tool_output(
                    _dsh_stringify_tool_output(tm.get("content"))
                )
                or _m_ve_gemini_common_store._dsh_is_aborted_tool_output(
                    _dsh_stringify_tool_output(tm.get("content"))
                )
                for tm in tail_tool_outputs
            )
            injected_media_rem = (
                _m_ve_gemini_common_models._dsh_count_tool_injected_media_quota(
                    last_asst_msg, tail_tool_outputs
                )
            )
            scan_start = last_asst_idx + 1
        else:
            injected_media_rem = 0
            scan_start = delta_start

        delta_texts: list[str] = []
        delta_attachments: list[_RobinAttachmentSpec] = []
        seen_att_keys: set[tuple[str, str]] = set()
        seen_turn_boundary = False
        seen_human_in_tail = False
        allow_turn1_step1 = bool(
            transcript.has_prior_turn or bool(transcript.last_asst_tc_ids)
        )
        for idx in range(scan_start, len(cur_msgs)):
            um = cur_msgs[idx]
            if str(um.get("role") or "") != "user":
                continue
            raw_u_m = _m_ve_gemini_common_store._dsh_extract_message_plain_text(um)
            u_clean_m, u_ctx_m = (
                _m_ve_gemini_common_store._dsh_split_user_text_and_context(raw_u_m)
            )
            u_clean_m = u_clean_m.strip()
            cands_m, _ = (
                _m_ve_gemini_common_store._dsh_scan_boundary_system_reminder_blocks(
                    u_clean_m
                )
            )
            if cands_m:
                rem_parts_m: list[str] = []
                rem_cur_m = 0
                for cs_m, ce_m, _ in cands_m:
                    rem_parts_m.append(u_clean_m[rem_cur_m:cs_m])
                    rem_cur_m = ce_m
                rem_parts_m.append(u_clean_m[rem_cur_m:])
                u_no_rem_m = "\n\n".join(rem_parts_m).strip()
            else:
                u_no_rem_m = u_clean_m
            has_u_media_m = _m_ve_gemini_common_models._dsh_user_msg_has_media_blocks(
                um
            )
            if any(
                _m_ve_gemini_common_store._dsh_is_turn_boundary_context_block(
                    c, allow_turn1_step1=allow_turn1_step1
                )
                for c in u_ctx_m
            ):
                seen_turn_boundary = True
            if not u_clean_m and not has_u_media_m:
                continue
            if (
                bool(u_no_rem_m)
                and _m_ve_gemini_common_store._dsh_is_job_notice_text(u_no_rem_m)
                and not has_u_media_m
            ):
                continue
            if (
                has_tail_tools
                and not has_tail_crashed_or_aborted_tool
                and not has_u_media_m
                and not seen_turn_boundary
                and not seen_human_in_tail
                and not u_no_rem_m
                and bool(cands_m)
            ):
                continue
            if (
                injected_media_rem > 0
                and not seen_turn_boundary
                and _m_ve_gemini_common_store._dsh_is_tool_injected_media_user_msg(
                    um, last_asst_msg
                )
            ):
                injected_media_rem -= 1
                continue
            seen_human_in_tail = True
            if idx < delta_start:
                continue
            u_after_notice = _m_ve_gemini_common_store._dsh_strip_job_notice_prefix(
                u_clean_m
            )
            msg_specs = _m_ve_gemini_common_store._robin_extract_message_attachments(um)
            for sp in msg_specs:
                dk = (sp.sha256 or sp.blob_id, sp.file_name)
                if dk not in seen_att_keys:
                    seen_att_keys.add(dk)
                    delta_attachments.append(sp)
            if u_after_notice:
                delta_texts.append(u_after_notice)
            elif not msg_specs and has_u_media_m:
                delta_texts.append("[attachment]")

        if delta_texts or delta_attachments:
            steer_query_text = "\n\n".join(delta_texts)
            if delta_attachments:
                if steer_query_text:
                    steer_query_text = _m_ve_gemini_common_store._robin_strip_resolvable_dsh_file_handles(
                        steer_query_text
                    )
                if not steer_query_text:
                    steer_query_text = str(delta_attachments[0].file_name or "").strip()
            return steer_query_text, delta_attachments

    fallback_parts: list[str] = []
    for txt_item in (
        *transcript.tail_steer_user_texts,
        *transcript.tail_human_user_texts,
    ):
        cleaned_txt = str(txt_item or "").strip()
        if cleaned_txt and cleaned_txt not in fallback_parts:
            fallback_parts.append(cleaned_txt)
    fallback_text = "\n\n".join(fallback_parts)
    fallback_attachments = list(transcript.tail_human_attachments)
    if fallback_attachments:
        if fallback_text:
            fallback_text = (
                _m_ve_gemini_common_store._robin_strip_resolvable_dsh_file_handles(
                    fallback_text
                )
            )
        if not fallback_text:
            fallback_text = str(fallback_attachments[0].file_name or "").strip()
    return fallback_text, fallback_attachments


def _robin_bind_session_in_cache(
    state: _m_ve_gemini_common_models._RobinSessionState,
) -> None:
    """Index `state` under its `session_key` (and `boot_key`/`full_key` for non-fork root sessions) in memory."""
    with _m_ve_gemini_common_models._ROBIN_SESSION_STATE_LOCK:
        if state.session_key:
            _m_ve_gemini_common_models._ROBIN_SESSION_STATE_CACHE[state.session_key] = (
                state
            )
        if "::fork::" not in state.session_key:
            for k in (state.boot_key, state.full_key):
                if k:
                    _m_ve_gemini_common_models._ROBIN_SESSION_STATE_CACHE[k] = state


def _robin_find_session_by_boot_key(
    boot_key: str,
    principal_id: str = "default",
    created_after: float = 0.0,
) -> _m_ve_gemini_common_models._RobinSessionState | None:
    """Locate the newest `_RobinSessionState` matching `boot_key` and creation time."""
    if not boot_key:
        return None
    with _m_ve_gemini_common_models._ROBIN_SESSION_STATE_LOCK:
        candidates: list[_m_ve_gemini_common_models._RobinSessionState] = []
        seen: set[int] = set()
        for cand in _m_ve_gemini_common_models._ROBIN_SESSION_STATE_CACHE.values():
            if id(cand) in seen or cand.boot_key != boot_key:
                continue
            if principal_id and cand.principal_id != principal_id:
                continue
            if created_after and cand.updated_at < created_after:
                continue
            seen.add(id(cand))
            candidates.append(cand)
        if not candidates:
            return None
        return max(candidates, key=lambda c: c.updated_at)


def _robin_messages_prefix_hash(messages: Sequence[Any], count: int) -> str:
    """Compute a stable fingerprint derived from the first user message."""
    _ = count
    first_u, _ = _m_ve_gemini_common_store._dsh_extract_first_turn_identity(messages)
    return hashlib.sha256(first_u.encode("utf-8")).hexdigest()[:16]


def _robin_session_history_diverged(
    state: _m_ve_gemini_common_models._RobinSessionState, messages: Sequence[Any]
) -> bool:
    """Return True when `messages` branched at an earlier turn or diverged from `state`'s synced turns."""
    if state.synced_turn_count <= 0 or not state.synced_turns_hash:
        return False
    cur_turns, prior_turns, turns_through_user = (
        _m_ve_gemini_common_store._robin_extract_turn_anchors(messages)
    )
    if (
        state.binding_state == "provisional"
        and len(turns_through_user) == state.synced_turn_count
    ):
        return (
            _m_ve_gemini_common_store._robin_compute_turns_hash(turns_through_user)
            != state.synced_turns_hash
        )
    if not prior_turns:
        # Still inside Turn 1 (e.g., Turn 1 tool hops): not diverged unless Turn 1 already completed
        # and `cur_turns` has >= state.synced_turn_count turns with a mismatched hash.
        if len(cur_turns) >= state.synced_turn_count:
            return (
                _m_ve_gemini_common_store._robin_compute_turns_hash(
                    cur_turns[: state.synced_turn_count]
                )
                != state.synced_turns_hash
            )
        return False
    if len(prior_turns) < state.synced_turn_count:
        return True
    if (
        _m_ve_gemini_common_store._robin_compute_turns_hash(
            prior_turns[: state.synced_turn_count]
        )
        != state.synced_turns_hash
    ):
        return True
    return False


def _robin_load_session_by_keys(
    *,
    session_key: str,
    full_key: str,
    boot_key: str,
    client_sid: str,
    principal: str,
    credential_id: str,
    effective_body: dict[str, Any],
    messages: Sequence[Any],
) -> _m_ve_gemini_common_models._RobinSessionState | None:
    """Load `_RobinSessionState` from memory cache or SQLite for `session_key` / `full_key` / `boot_key`."""
    state: _m_ve_gemini_common_models._RobinSessionState | None = None
    if "::fork::" in session_key:
        cand_f = _m_ve_gemini_common_models._ROBIN_SESSION_STATE_CACHE.get(session_key)
        if cand_f is not None and (
            not credential_id or cand_f.principal_id == principal
        ):
            state = cand_f
        if state is None:
            row_f = _m_ve_gemini_common_store.get_dsh_store().find_session(
                session_key=session_key,
                principal_id=principal if credential_id else "",
            )
            if row_f is not None and row_f.get("conversation_id"):
                state = _m_ve_gemini_common_models._robin_row_to_session_state(
                    row_f,
                    default_session_key=session_key,
                    default_client_sid=session_key,
                    default_principal=principal,
                    default_boot_key=boot_key,
                    default_full_key=full_key,
                )
        return state

    candidates = _robin_load_lineage_sessions(
        full_key=full_key,
        boot_key=boot_key,
        client_sid=client_sid,
        principal=principal,
        credential_id=credential_id,
        effective_body=effective_body,
        messages=messages,
    )
    for c in candidates:
        if "::fork::" not in c.session_key:
            return c
    return None


def _robin_derive_unprompted_fork_session_key(
    base_key: str,
    messages: Sequence[Any],
    candidates: Sequence[_m_ve_gemini_common_models._RobinSessionState],
    *,
    transcript: Any = None,
) -> str:
    """Derive a deterministic `f"{base_key}::fork::br_<12hex>"` key for an uncompacted fork branch."""
    if not base_key:
        return ""
    _, _, turns_through_user = _m_ve_gemini_common_store._robin_extract_turn_anchors(
        messages, transcript=transcript
    )
    if not turns_through_user:
        return base_key
    through_cnt = len(turns_through_user)
    through_hash = _m_ve_gemini_common_store._robin_compute_turns_hash(
        turns_through_user
    )
    br_id = through_hash[:12]
    cand_key = f"{base_key}::fork::br_{br_id}"
    by_sk = {c.session_key: c for c in candidates if c.session_key}
    existing = by_sk.get(cand_key)
    if existing is None:
        return cand_key
    if (
        existing.binding_state == "provisional"
        and existing.synced_turn_count == through_cnt
        and existing.synced_turns_hash == through_hash
    ):
        return cand_key
    # If an earlier fork already used `cand_key` and progressed beyond `through_cnt`, append a suffix
    suffix = 2
    while f"{cand_key}_{suffix}" in by_sk:
        ex_s = by_sk[f"{cand_key}_{suffix}"]
        if (
            ex_s.binding_state == "provisional"
            and ex_s.synced_turn_count == through_cnt
            and ex_s.synced_turns_hash == through_hash
        ):
            return f"{cand_key}_{suffix}"
        suffix += 1
    return f"{cand_key}_{suffix}"


def _robin_lookup_continuation(
    session_id: str,
    messages: Sequence[Any],
    *,
    credential_id: str = "",
    body: dict[str, Any] | None = None,
    transcript: Any = None,
) -> tuple[_m_ve_gemini_common_models._RobinSessionState | None, int, bool]:
    """Look up an existing Robin branch session for `principal` and return `(session_state, start_idx, needs_fork_prompt)`.

    - Uncompacted forks (`compacted == False` and history diverged): return `(None, trailing_idx, False)` so a new
      remote conversation starts automatically without popping up `ask_user_question`.
    - Compacted sessions (`compacted == True`): return `(compacted_state, trailing_idx, True)` so `chat_stream`
      prompts the user via `ask_user_question` ("继续原远端会话" vs "新建独立远端会话").
    """
    principal = credential_id or "default"
    effective_body = (
        body
        if isinstance(body, dict)
        else (
            {"session_id": session_id}
            if session_id
            and not session_id.startswith(("boot_", "full_", "dsh_", "veh_"))
            else {}
        )
    )
    client_sid, boot_key, full_key = _m_ve_gemini_common_store._dsh_conversation_keys(
        principal, messages, body=effective_body, transcript=transcript
    )

    has_prior = (
        bool(transcript.has_prior_turn)
        if (transcript is not None and hasattr(transcript, "has_prior_turn"))
        else _m_ve_gemini_common_store._dsh_has_prior_turn(messages)
    )
    if not has_prior:
        return None, 0, False

    trailing_idx = (
        int(transcript.trailing_user_start_idx)
        if (transcript is not None and hasattr(transcript, "trailing_user_start_idx"))
        else _robin_trailing_user_start_index(messages)
    )
    if (
        transcript is not None
        and hasattr(transcript, "fork_id")
        and hasattr(transcript, "fork_choice")
        and hasattr(transcript, "is_immediate_fork_answer")
    ):
        fork_id = str(transcript.fork_id or "")
        fork_choice = str(transcript.fork_choice or "")
        is_immediate_fork_answer = bool(transcript.is_immediate_fork_answer)
    else:
        fork_id, fork_choice, is_immediate_fork_answer = (
            _m_ve_gemini_common_store._dsh_extract_latest_fork_decision(messages)
        )
    if fork_id and fork_choice == "cancelled" and is_immediate_fork_answer:
        return None, trailing_idx, False
    base_key = full_key or boot_key
    explicit_fork_key = f"{base_key}::fork::{fork_id}" if (fork_id and base_key) else ""
    _, prior_turns, turns_through_user = (
        _m_ve_gemini_common_store._robin_extract_turn_anchors(
            messages, transcript=transcript
        )
    )
    prior_cnt = len(prior_turns)
    prior_hash = (
        _m_ve_gemini_common_store._robin_compute_turns_hash(prior_turns)
        if prior_turns
        else ""
    )
    through_cnt = len(turns_through_user)
    through_hash = (
        _m_ve_gemini_common_store._robin_compute_turns_hash(turns_through_user)
        if turns_through_user
        else ""
    )

    with _m_ve_gemini_common_models._ROBIN_SESSION_STATE_LOCK:
        candidates = _robin_load_lineage_sessions(
            full_key=full_key,
            boot_key=boot_key,
            client_sid=client_sid,
            principal=principal,
            credential_id=credential_id,
            effective_body=effective_body,
            messages=messages,
        )

        def _cand_matches_interrupted_turn(
            c: _m_ve_gemini_common_models._RobinSessionState,
        ) -> bool:
            if not (
                c.conversation_id
                and c.interrupted_req_id
                and c.interrupted_resp_id
                and c.interrupted_turn_count > 0
                and c.interrupted_turns_hash
                and prior_cnt > 0
            ):
                return False
            if (
                prior_cnt == c.interrupted_turn_count
                and prior_hash == c.interrupted_turns_hash
            ):
                return True
            if (
                prior_cnt == c.interrupted_turn_count + 1
                and prior_turns[-1][0] == "assistant"
                and _m_ve_gemini_common_store._robin_compute_turns_hash(
                    prior_turns[: c.interrupted_turn_count]
                )
                == c.interrupted_turns_hash
            ):
                return True
            return False

        def _promote_interrupted_turn(
            c: _m_ve_gemini_common_models._RobinSessionState,
        ) -> _m_ve_gemini_common_models._RobinSessionState:
            c.parent_request_id = c.interrupted_req_id
            c.parent_response_id = c.interrupted_resp_id
            c.binding_state = "committed"
            c.synced_turn_count = prior_cnt
            c.synced_turns_hash = prior_hash
            c.interrupted_req_id = ""
            c.interrupted_resp_id = ""
            c.interrupted_turn_count = 0
            c.interrupted_turns_hash = ""
            c.updated_at = time.time()
            _m_ve_gemini_common_store.get_dsh_store().upsert_session(
                session_key=c.session_key,
                client_session_id=c.client_session_id,
                principal_id=c.principal_id,
                boot_key=c.boot_key,
                full_key=c.full_key,
                conversation_id=c.conversation_id,
                parent_req_id=c.parent_request_id,
                parent_resp_id=c.parent_response_id,
                title=c.title,
                dsh_sandbox_mode=c.dsh_sandbox_mode,
                dsh_approval_policy=c.dsh_approval_policy,
                connected_folders=c.connected_folders,
                active_run_id=c.active_run_id,
                owner_epoch=c.owner_epoch,
                binding_state=c.binding_state,
                synced_turn_count=c.synced_turn_count,
                synced_turns_hash=c.synced_turns_hash,
                conv_base_msg_idx=c.conv_base_msg_idx,
                context_tokens=c.context_tokens,
                compacted=c.compacted,
            )
            return c

        if fork_id and is_immediate_fork_answer:
            # The user just answered `ask_user_question` for a fork!
            if fork_choice == "new":
                return None, trailing_idx, False
            # `fork_choice == "continue"` or `"continue:<target_sk>"`: inherit the selected parent session
            target_sk = (
                fork_choice.split(":", 1)[1].strip() if ":" in fork_choice else ""
            )
            parent_state: _m_ve_gemini_common_models._RobinSessionState | None = None
            if target_sk:
                parent_state = next(
                    (
                        c
                        for c in candidates
                        if c.conversation_id
                        and (
                            c.session_key == target_sk
                            or c.session_key.endswith(target_sk)
                            or c.conversation_id == target_sk
                        )
                    ),
                    None,
                )
            if parent_state is None:
                prev_fork_id = _m_ve_gemini_common_store._dsh_extract_parent_fork_id(
                    messages, fork_id
                )
                parent_lookup_key = (
                    f"{base_key}::fork::{prev_fork_id}"
                    if (prev_fork_id and base_key)
                    else base_key
                )
                parent_state = next(
                    (
                        c
                        for c in candidates
                        if c.session_key == parent_lookup_key and c.conversation_id
                    ),
                    None,
                )
            if parent_state is None and prior_cnt > 0:
                parent_state = next(
                    (
                        c
                        for c in candidates
                        if c.conversation_id
                        and (
                            (
                                c.synced_turn_count == prior_cnt
                                and c.synced_turns_hash == prior_hash
                            )
                            or _cand_matches_interrupted_turn(c)
                        )
                    ),
                    None,
                )
            if parent_state is None:
                parent_state = next(
                    (c for c in candidates if c.conversation_id and c.compacted),
                    next(
                        (
                            c
                            for c in candidates
                            if c.conversation_id and "::fork::" not in c.session_key
                        ),
                        candidates[0] if candidates else None,
                    ),
                )
            if parent_state is not None and parent_state.conversation_id:
                if _cand_matches_interrupted_turn(parent_state):
                    _promote_interrupted_turn(parent_state)
                eff_parent_req_id = parent_state.parent_request_id
                eff_parent_resp_id = parent_state.parent_response_id
                eff_binding_state = parent_state.binding_state
                if parent_state.interrupted_req_id and parent_state.interrupted_resp_id:
                    eff_parent_req_id = parent_state.interrupted_req_id
                    eff_parent_resp_id = parent_state.interrupted_resp_id
                    eff_binding_state = "committed"
                if (
                    0 < prior_cnt <= parent_state.synced_turn_count
                    or parent_state.synced_turn_count <= 0
                ):
                    eff_synced_cnt = prior_cnt
                    eff_synced_hash = prior_hash or parent_state.synced_turns_hash
                else:
                    eff_synced_cnt = parent_state.synced_turn_count
                    eff_synced_hash = parent_state.synced_turns_hash
                fork_ctx_tokens = (
                    parent_state.context_tokens
                    if (
                        eff_synced_cnt == parent_state.synced_turn_count
                        and eff_synced_hash == parent_state.synced_turns_hash
                    )
                    else 0
                )
                fork_state = _m_ve_gemini_common_models._RobinSessionState(
                    session_key=explicit_fork_key or base_key,
                    client_session_id=explicit_fork_key or base_key,
                    principal_id=parent_state.principal_id,
                    boot_key=boot_key or parent_state.boot_key,
                    full_key=full_key or parent_state.full_key,
                    conversation_id=parent_state.conversation_id,
                    parent_request_id=eff_parent_req_id,
                    parent_response_id=eff_parent_resp_id,
                    binding_state=eff_binding_state,
                    title=parent_state.title,
                    dsh_sandbox_mode=parent_state.dsh_sandbox_mode,
                    dsh_approval_policy=parent_state.dsh_approval_policy,
                    connected_folders=list(parent_state.connected_folders),
                    owner_epoch=parent_state.owner_epoch,
                    synced_turn_count=eff_synced_cnt,
                    synced_turns_hash=eff_synced_hash,
                    conv_base_msg_idx=parent_state.conv_base_msg_idx,
                    context_tokens=fork_ctx_tokens,
                    compacted=False,
                    veh_mcp_tools_hash=parent_state.veh_mcp_tools_hash,
                )
                _robin_bind_session_in_cache(fork_state)
                _m_ve_gemini_common_store.get_dsh_store().upsert_session(
                    session_key=fork_state.session_key,
                    client_session_id=fork_state.client_session_id,
                    principal_id=fork_state.principal_id,
                    boot_key=fork_state.boot_key,
                    full_key=fork_state.full_key,
                    conversation_id=fork_state.conversation_id,
                    parent_req_id=fork_state.parent_request_id,
                    parent_resp_id=fork_state.parent_response_id,
                    title=fork_state.title,
                    dsh_sandbox_mode=fork_state.dsh_sandbox_mode,
                    dsh_approval_policy=fork_state.dsh_approval_policy,
                    connected_folders=fork_state.connected_folders,
                    active_run_id="",
                    owner_epoch=fork_state.owner_epoch,
                    binding_state=fork_state.binding_state,
                    synced_turn_count=fork_state.synced_turn_count,
                    synced_turns_hash=fork_state.synced_turns_hash,
                    conv_base_msg_idx=fork_state.conv_base_msg_idx,
                    context_tokens=fork_state.context_tokens,
                    compacted=False,
                    veh_mcp_tools_hash=fork_state.veh_mcp_tools_hash,
                )
                return fork_state, trailing_idx, False
            return None, trailing_idx, False

        if not candidates:
            return None, trailing_idx, False

        def _finalize_matched_branch(
            matched: _m_ve_gemini_common_models._RobinSessionState,
        ) -> _m_ve_gemini_common_models._RobinSessionState:
            if boot_key and matched.boot_key != boot_key:
                matched.boot_key = boot_key
            if full_key and matched.full_key != full_key:
                matched.full_key = full_key
                if "::fork::" not in matched.session_key:
                    matched.session_key = full_key
                    matched.client_session_id = client_sid
            if (
                "::fork::call_ve_fork_" in matched.session_key
                and matched.conversation_id
                and matched.conv_base_msg_idx > 0
            ):
                same_conv_bases = [
                    c.conv_base_msg_idx
                    for c in candidates
                    if c.conversation_id == matched.conversation_id
                    and 0 <= c.conv_base_msg_idx < matched.conv_base_msg_idx
                ]
                if same_conv_bases:
                    matched.conv_base_msg_idx = min(same_conv_bases)
                    matched.context_tokens = 0
                    _m_ve_gemini_common_store.get_dsh_store().upsert_session(
                        session_key=matched.session_key,
                        client_session_id=matched.client_session_id,
                        principal_id=matched.principal_id,
                        boot_key=matched.boot_key,
                        full_key=matched.full_key,
                        conversation_id=matched.conversation_id,
                        parent_req_id=matched.parent_request_id,
                        parent_resp_id=matched.parent_response_id,
                        title=matched.title,
                        dsh_sandbox_mode=matched.dsh_sandbox_mode,
                        dsh_approval_policy=matched.dsh_approval_policy,
                        connected_folders=matched.connected_folders,
                        active_run_id=matched.active_run_id,
                        owner_epoch=matched.owner_epoch,
                        binding_state=matched.binding_state,
                        synced_turn_count=matched.synced_turn_count,
                        synced_turns_hash=matched.synced_turns_hash,
                        interrupted_req_id=matched.interrupted_req_id,
                        interrupted_resp_id=matched.interrupted_resp_id,
                        interrupted_turn_count=matched.interrupted_turn_count,
                        interrupted_turns_hash=matched.interrupted_turns_hash,
                        conv_base_msg_idx=matched.conv_base_msg_idx,
                        context_tokens=matched.context_tokens,
                        compacted=matched.compacted,
                    )
            _robin_bind_session_in_cache(matched)
            return matched

        # 1. In-flight provisional branch match (e.g., tool hops during Turn 1 or the 1st turn of a fork)
        for cand in candidates:
            if cand.binding_state == "provisional" and cand.conversation_id:
                if (
                    (
                        through_cnt > 0
                        and cand.synced_turn_count == through_cnt
                        and cand.synced_turns_hash == through_hash
                    )
                    or (
                        prior_cnt > 0
                        and cand.synced_turn_count == prior_cnt
                        and cand.synced_turns_hash == prior_hash
                    )
                    or (
                        cand.synced_turn_count == 0
                        and (
                            cand.session_key == (explicit_fork_key or base_key)
                            or "::fork::" not in cand.session_key
                        )
                    )
                ):
                    return _finalize_matched_branch(cand), trailing_idx, False

        # 2. Exact branch head match (`synced_turn_count == prior_cnt` and `synced_turns_hash == prior_hash`)
        exact_matches = [
            c
            for c in candidates
            if c.conversation_id
            and c.synced_turn_count > 0
            and c.synced_turn_count == prior_cnt
            and c.synced_turns_hash == prior_hash
        ]
        if exact_matches:
            chosen_exact: _m_ve_gemini_common_models._RobinSessionState | None = None
            if explicit_fork_key:
                chosen_exact = next(
                    (c for c in exact_matches if c.session_key == explicit_fork_key),
                    None,
                )
            if chosen_exact is None:
                chosen_exact = next(
                    (c for c in exact_matches if not c.compacted),
                    exact_matches[0],
                )
            if chosen_exact.interrupted_req_id:
                chosen_exact.interrupted_req_id = ""
                chosen_exact.interrupted_resp_id = ""
                chosen_exact.interrupted_turn_count = 0
                chosen_exact.interrupted_turns_hash = ""
            if chosen_exact.compacted and (
                not explicit_fork_key or chosen_exact.session_key != explicit_fork_key
            ):
                return chosen_exact, trailing_idx, True
            return _finalize_matched_branch(chosen_exact), trailing_idx, False

        # 2b. Interrupted turn continuation match (`interrupted_req_id` / `interrupted_resp_id`):
        #     When Turn K was interrupted/aborted after obtaining `(c_, r_K, rc_K)` on the remote server
        #     and `prior_turns` of Turn K+1 retains Turn K, promote `(r_K, rc_K)` as the parent cursor
        #     so Turn K+1 chains directly after Turn K instead of overwriting Turn K's slot.
        interrupted_matches = [
            c for c in candidates if _cand_matches_interrupted_turn(c)
        ]
        if interrupted_matches:
            chosen_int: _m_ve_gemini_common_models._RobinSessionState | None = None
            if explicit_fork_key:
                chosen_int = next(
                    (
                        c
                        for c in interrupted_matches
                        if c.session_key == explicit_fork_key
                    ),
                    None,
                )
            if chosen_int is None:
                chosen_int = next(
                    (c for c in interrupted_matches if not c.compacted),
                    interrupted_matches[0],
                )
            if chosen_int.compacted and (
                not explicit_fork_key or chosen_int.session_key != explicit_fork_key
            ):
                return chosen_int, trailing_idx, True
            _promote_interrupted_turn(chosen_int)
            return _finalize_matched_branch(chosen_int), trailing_idx, False

        # 2c. Same explicit fork branch recovery (`session_key == explicit_fork_key` and `synced_turn_count == prior_cnt`):
        #     When `explicit_fork_key` (`::fork::call_ve_fork_*`) already resolved its fork choice and is
        #     continuing the exact same branch at the same turn count, recover it directly even if
        #     `synced_turns_hash` drifted across a script update/restart (e.g., canonicalization or
        #     `search?q=` redirect-stripping rules changed on historical assistant text), before Step 4
        #     prefix matching can fall back to the compacted root session (`compacted=True`).
        if explicit_fork_key and prior_cnt > 0:
            same_fork_cand = next(
                (
                    c
                    for c in candidates
                    if c.session_key == explicit_fork_key
                    and c.conversation_id
                    and c.synced_turn_count == prior_cnt
                ),
                None,
            )
            if same_fork_cand is not None:
                same_fork_cand.synced_turns_hash = prior_hash
                _m_ve_gemini_common_store.get_dsh_store().upsert_session(
                    session_key=same_fork_cand.session_key,
                    client_session_id=same_fork_cand.client_session_id,
                    principal_id=same_fork_cand.principal_id,
                    boot_key=same_fork_cand.boot_key,
                    full_key=same_fork_cand.full_key,
                    conversation_id=same_fork_cand.conversation_id,
                    parent_req_id=same_fork_cand.parent_request_id,
                    parent_resp_id=same_fork_cand.parent_response_id,
                    title=same_fork_cand.title,
                    dsh_sandbox_mode=same_fork_cand.dsh_sandbox_mode,
                    dsh_approval_policy=same_fork_cand.dsh_approval_policy,
                    connected_folders=same_fork_cand.connected_folders,
                    active_run_id=same_fork_cand.active_run_id,
                    owner_epoch=same_fork_cand.owner_epoch,
                    binding_state=same_fork_cand.binding_state,
                    synced_turn_count=same_fork_cand.synced_turn_count,
                    synced_turns_hash=same_fork_cand.synced_turns_hash,
                    interrupted_req_id=same_fork_cand.interrupted_req_id,
                    interrupted_resp_id=same_fork_cand.interrupted_resp_id,
                    interrupted_turn_count=same_fork_cand.interrupted_turn_count,
                    interrupted_turns_hash=same_fork_cand.interrupted_turns_hash,
                    conv_base_msg_idx=same_fork_cand.conv_base_msg_idx,
                    context_tokens=same_fork_cand.context_tokens,
                    compacted=same_fork_cand.compacted,
                )
                return _finalize_matched_branch(same_fork_cand), trailing_idx, False

        # 3. Legacy fallback when no branch in the lineage has `synced_turn_count > 0` yet
        if all(c.synced_turn_count <= 0 for c in candidates):
            leg_cand = next(
                (c for c in candidates if "::fork::" not in c.session_key),
                candidates[0],
            )
            if leg_cand.compacted:
                return leg_cand, trailing_idx, True
            return _finalize_matched_branch(leg_cand), trailing_idx, False

        # 4. Cross-account switch-back prefix match (`0 < cand.synced_turn_count < prior_cnt`)
        #    Valid only if NO branch along `prior_turns` on this account has already progressed past `prior_cnt`.
        path_branch_keys: set[str] = {k for k in (base_key, full_key, boot_key) if k}
        if explicit_fork_key:
            path_branch_keys.add(explicit_fork_key)
        for k_idx in range(1, prior_cnt + 1):
            if prior_turns[k_idx - 1][0] == "user" and base_key:
                p_hash = _m_ve_gemini_common_store._robin_compute_turns_hash(
                    prior_turns[:k_idx]
                )[:12]
                path_branch_keys.add(f"{base_key}::fork::br_{p_hash}")
        has_advanced_branch_on_path = any(
            c.synced_turn_count > prior_cnt
            and (
                c.session_key in path_branch_keys
                or any(
                    c.session_key.startswith(f"{pk}_")
                    for pk in path_branch_keys
                    if "::fork::br_" in pk
                )
            )
            for c in candidates
        )
        if not has_advanced_branch_on_path:
            prefix_matches = [
                c
                for c in candidates
                if c.conversation_id
                and 0 < c.synced_turn_count < prior_cnt
                and _m_ve_gemini_common_store._robin_compute_turns_hash(
                    prior_turns[: c.synced_turn_count]
                )
                == c.synced_turns_hash
            ]
            if prefix_matches:
                best_prefix = max(
                    prefix_matches, key=lambda c: (c.synced_turn_count, c.updated_at)
                )
                if best_prefix.compacted:
                    return best_prefix, trailing_idx, True
                return _finalize_matched_branch(best_prefix), trailing_idx, False

        # 4b. Interrupted Turn-1 tool-hop recovery: when Turn 1 in `messages` executed tools
        #     that were interrupted before recording Turn 1's final assistant reply in the client
        #     (`prior_turns` has no assistant turn after `prior_turns[0]`), while the remote root
        #     session already committed Turn 1 (`c.synced_turn_count == 2`), realign `c` to
        #     `prior_turns[:1]` instead of misclassifying the session as a history rewind/fork.
        if (
            prior_cnt >= 1
            and prior_turns[0][0] == "user"
            and (prior_cnt == 1 or prior_turns[1][0] == "user")
            and any(
                isinstance(m, dict)
                and str(m.get("role") or "") == "tool"
                and not _m_ve_gemini_common_store._dsh_extract_ve_fork_choice_from_tool_msg(
                    m
                )[0]
                for m in list(messages)[: (trailing_idx or len(messages))]
            )
        ):
            interrupted_t1_cands = [
                c
                for c in candidates
                if c.conversation_id
                and "::fork::" not in c.session_key
                and c.synced_turn_count == 2
            ]
            if interrupted_t1_cands:
                rec_cand = max(interrupted_t1_cands, key=lambda c: c.updated_at)
                rec_cand.synced_turn_count = 1
                rec_cand.synced_turns_hash = (
                    _m_ve_gemini_common_store._robin_compute_turns_hash(prior_turns[:1])
                )
                if rec_cand.compacted:
                    return rec_cand, trailing_idx, True
                return _finalize_matched_branch(rec_cand), trailing_idx, False

        # 5. History diverged / earlier-turn fork (`prior_cnt < synced_turn_count` or hash mismatch):
        #    - If the parent session was compacted (`compacted == True`), prompt via `ask_user_question`;
        #    - If the session has NOT been compacted (`compacted == False`), do NOT prompt and start a new branch!
        compacted_cand = next(
            (c for c in candidates if c.compacted and c.conversation_id), None
        )
        if compacted_cand is not None:
            return compacted_cand, trailing_idx, True
    return None, trailing_idx, False


def _robin_store_continuation(
    session_id: str,
    messages: Sequence[Any],
    conversation_id: str,
    request_id: str,
    response_id: str,
    *,
    credential_id: str = "",
    connected_folders: Sequence[str] | None = None,
    body: dict[str, Any] | None = None,
    title: str = "",
    first_assistant_override: str = "",
    binding_state: str = "committed",
    parent_conv_id: str = "",
    committed_answer: str = "",
    conv_base_msg_idx: int | None = None,
    context_tokens: int | None = None,
    pin_checkpoint: bool = False,
    expected_request_ids: Sequence[str] | None = None,
    expected_owner_epochs: Sequence[int] | None = None,
    expected_owner_pairs: Sequence[tuple[str, int]] | None = None,
    interrupted_req_id: str = "",
    interrupted_resp_id: str = "",
    interrupted_turn_count: int = 0,
    interrupted_turns_hash: str = "",
    veh_mcp_tools_hash: str = "",
) -> _m_ve_gemini_common_models._RobinSessionState | None:
    """Persist `(c_, r_, rc_)` parent and `(boot_key, full_key)` as `provisional` or `committed`."""
    _ = pin_checkpoint
    has_cas_expectation = (
        expected_request_ids is not None
        or expected_owner_epochs is not None
        or expected_owner_pairs is not None
    )
    exp_req_set = {
        str(r).strip() for r in (expected_request_ids or ()) if str(r or "").strip()
    }
    exp_epoch_set = {
        int(ep)
        for ep in (expected_owner_epochs or ())
        if isinstance(ep, (int, float)) and int(ep) > 0
    }
    exp_pair_set = {
        (str(pair_r or "").strip(), int(pair_ep))
        for pair_r, pair_ep in (expected_owner_pairs or ())
        if str(pair_r or "").strip()
        and isinstance(pair_ep, (int, float))
        and int(pair_ep) > 0
    }
    norm_binding = (
        "provisional"
        if str(binding_state or "").strip().lower() == "provisional"
        else "committed"
    )
    if norm_binding == "committed":
        if not (conversation_id and request_id and response_id):
            return None
    else:
        if not (conversation_id and request_id):
            return None
    principal = credential_id or "default"
    effective_body = (
        body
        if isinstance(body, dict)
        else (
            {"session_id": session_id}
            if session_id
            and not session_id.startswith(("boot_", "full_", "dsh_", "veh_"))
            and "::fork::" not in session_id
            else {}
        )
    )
    client_sid, boot_key, full_key = _m_ve_gemini_common_store._dsh_conversation_keys(
        principal, messages, body=effective_body
    )
    if not full_key and (first_assistant_override or committed_answer):
        clean_first_a = _m_ve_gemini_common_models._robin_strip_action_card_markers(
            first_assistant_override or committed_answer
        )[0].strip()
        if clean_first_a:
            _, _, full_key = _m_ve_gemini_common_store._dsh_conversation_keys(
                principal,
                [*messages, {"role": "assistant", "content": clean_first_a}],
                body=effective_body,
            )
            if full_key:
                client_sid = full_key
    fork_id, _, _ = _m_ve_gemini_common_store._dsh_extract_latest_fork_decision(
        messages
    )
    base_key = full_key or boot_key
    cur_turns, prior_turns, turns_through_user = (
        _m_ve_gemini_common_store._robin_extract_turn_anchors(messages)
    )
    prior_cnt = len(prior_turns)
    prior_hash = (
        _m_ve_gemini_common_store._robin_compute_turns_hash(prior_turns)
        if prior_turns
        else ""
    )
    through_cnt = len(turns_through_user)
    through_hash = (
        _m_ve_gemini_common_store._robin_compute_turns_hash(turns_through_user)
        if turns_through_user
        else ""
    )

    policy = _m_ve_gemini_common_store._dsh_extract_policy(messages)
    folders = (
        list(connected_folders)
        if connected_folders is not None
        else _m_ve_gemini_common_store._robin_extract_connected_folders(messages, body)
    )
    trailing_idx = _robin_trailing_user_start_index(messages)
    with _m_ve_gemini_common_models._ROBIN_SESSION_STATE_LOCK:
        candidates = _robin_load_lineage_sessions(
            full_key=full_key,
            boot_key=boot_key,
            client_sid=client_sid,
            principal=principal,
            credential_id=credential_id,
            effective_body=effective_body,
            messages=messages,
        )
        if session_id and "::fork::" in session_id:
            primary_key = session_id
        elif fork_id and base_key:
            primary_key = f"{base_key}::fork::{fork_id}"
        else:
            matched_existing: _m_ve_gemini_common_models._RobinSessionState | None = (
                None
            )
            for cand in candidates:
                if (
                    cand.binding_state == "provisional"
                    and through_cnt > 0
                    and cand.synced_turn_count == through_cnt
                    and cand.synced_turns_hash == through_hash
                ):
                    matched_existing = cand
                    break
            if matched_existing is None and prior_cnt > 0:
                matched_existing = next(
                    (
                        c
                        for c in candidates
                        if (
                            c.synced_turn_count == prior_cnt
                            and c.synced_turns_hash == prior_hash
                        )
                        or (
                            c.interrupted_turn_count > 0
                            and c.interrupted_turns_hash
                            and (
                                (
                                    prior_cnt == c.interrupted_turn_count
                                    and prior_hash == c.interrupted_turns_hash
                                )
                                or (
                                    prior_cnt == c.interrupted_turn_count + 1
                                    and prior_turns[-1][0] == "assistant"
                                    and _m_ve_gemini_common_store._robin_compute_turns_hash(
                                        prior_turns[: c.interrupted_turn_count]
                                    )
                                    == c.interrupted_turns_hash
                                )
                            )
                        )
                    ),
                    None,
                )
            if matched_existing is not None:
                primary_key = (
                    matched_existing.session_key
                    if "::fork::" in matched_existing.session_key
                    else base_key
                )
            elif (
                _m_ve_gemini_common_store._dsh_has_prior_turn(messages)
                and not _m_ve_gemini_common_store._dsh_has_trailing_post_turn_job_notice_only(
                    messages
                )
                and prior_cnt > 0
                and any(
                    c.conversation_id and c.binding_state == "committed"
                    for c in candidates
                )
                and not parent_conv_id
            ):
                primary_key = _robin_derive_unprompted_fork_session_key(
                    base_key, messages, candidates
                )
            else:
                primary_key = base_key

        if "::fork::" in primary_key:
            client_sid = primary_key

        existing = next(
            (c for c in candidates if c.session_key == primary_key),
            None,
        )

        def _is_unrelated_sibling_slot(
            st_skey: str,
            st_fk: str,
            st_conv: str,
            st_synced: int,
        ) -> bool:
            if "::fork::" in primary_key:
                return st_skey != primary_key
            if bool(conversation_id) and bool(st_conv) and st_conv == conversation_id:
                return False
            if full_key:
                if st_skey == primary_key or (
                    st_fk == full_key
                    and (
                        not conversation_id
                        or not st_conv
                        or st_conv == conversation_id
                        or (bool(parent_conv_id) and st_conv == parent_conv_id)
                    )
                ):
                    return False
                if not st_fk and (
                    not conversation_id or not st_conv or st_conv == conversation_id
                ):
                    return False
                return True
            if (
                bool(st_conv)
                and bool(conversation_id)
                and st_conv != conversation_id
                and (not parent_conv_id or st_conv != parent_conv_id)
                and (
                    bool(st_fk)
                    or st_synced >= 2
                    or (bool(primary_key) and st_skey != primary_key)
                    or bool(parent_conv_id)
                )
            ):
                return True
            return False

        def _is_forbidden_cross_session_existing(
            cand_st: _m_ve_gemini_common_models._RobinSessionState,
        ) -> bool:
            if bool(cand_st.full_key) and (
                primary_key == cand_st.full_key or session_id == cand_st.full_key
            ):
                return False
            if _is_unrelated_sibling_slot(
                cand_st.session_key,
                cand_st.full_key,
                cand_st.conversation_id,
                int(cand_st.synced_turn_count or 0),
            ):
                return True
            if (
                prior_cnt == 0
                and not parent_conv_id
                and bool(cand_st.conversation_id)
                and cand_st.conversation_id != conversation_id
            ):
                return True
            return False

        if existing is not None and _is_forbidden_cross_session_existing(existing):
            existing = None

        if existing is None and "::fork::" not in primary_key:
            non_fork_cands = [
                c
                for c in candidates
                if "::fork::" not in c.session_key
                and not _is_forbidden_cross_session_existing(c)
                and not (
                    bool(c.full_key)
                    and bool(full_key)
                    and c.full_key != full_key
                    and not (
                        bool(conversation_id) and c.conversation_id == conversation_id
                    )
                )
            ]
            existing = next(
                (
                    c
                    for c in non_fork_cands
                    if conversation_id and c.conversation_id == conversation_id
                ),
                None,
            )
            if existing is None:
                existing = next(
                    (c for c in non_fork_cands if not c.full_key),
                    None,
                )
            if existing is None and non_fork_cands:
                existing = non_fork_cands[0]
        if existing is None:
            for k_cache in (
                (primary_key,)
                if "::fork::" in primary_key
                else (primary_key, full_key, boot_key)
            ):
                if not k_cache:
                    continue
                cand_mem = _m_ve_gemini_common_models._ROBIN_SESSION_STATE_CACHE.get(
                    k_cache
                )
                if (
                    cand_mem is not None
                    and (not credential_id or cand_mem.principal_id == principal)
                    and not _is_forbidden_cross_session_existing(cand_mem)
                    and not (
                        bool(cand_mem.full_key)
                        and bool(full_key)
                        and cand_mem.full_key != full_key
                        and not (
                            bool(conversation_id)
                            and cand_mem.conversation_id == conversation_id
                        )
                    )
                ):
                    existing = cand_mem
                    break

        if has_cas_expectation:
            cas_mem_states: list[_m_ve_gemini_common_models._RobinSessionState] = []
            if existing is not None and not _is_unrelated_sibling_slot(
                existing.session_key,
                existing.full_key,
                existing.conversation_id,
                int(existing.synced_turn_count or 0),
            ):
                cas_mem_states.append(existing)
            for c_cand in candidates:
                if "::fork::" in primary_key:
                    if c_cand.session_key != primary_key:
                        continue
                elif "::fork::" in c_cand.session_key:
                    continue
                if _is_unrelated_sibling_slot(
                    c_cand.session_key,
                    c_cand.full_key,
                    c_cand.conversation_id,
                    int(c_cand.synced_turn_count or 0),
                ):
                    continue
                if all(c_cand is not m for m in cas_mem_states):
                    cas_mem_states.append(c_cand)
            for k_chk in (
                (primary_key,)
                if "::fork::" in primary_key
                else (session_id, primary_key, full_key, boot_key, client_sid)
            ):
                k_s = str(k_chk or "").strip()
                if not k_s:
                    continue
                c_mem = _m_ve_gemini_common_models._ROBIN_SESSION_STATE_CACHE.get(k_s)
                if (
                    c_mem is not None
                    and (not credential_id or c_mem.principal_id == principal)
                    and not _is_unrelated_sibling_slot(
                        c_mem.session_key,
                        c_mem.full_key,
                        c_mem.conversation_id,
                        int(c_mem.synced_turn_count or 0),
                    )
                    and all(c_mem is not m for m in cas_mem_states)
                ):
                    cas_mem_states.append(c_mem)
            cas_db_rows: list[dict[str, Any]] = []
            for db_q in (
                {"session_key": primary_key, "principal_id": principal},
                *(
                    [
                        {"boot_key": boot_key, "principal_id": principal},
                        {"full_key": full_key, "principal_id": principal},
                    ]
                    if "::fork::" not in primary_key
                    else []
                ),
            ):
                if not any(v for k, v in db_q.items() if k != "principal_id"):
                    continue
                r_found = _m_ve_gemini_common_store.get_dsh_store().find_session(**db_q)
                if (
                    r_found is not None
                    and not _is_unrelated_sibling_slot(
                        str(r_found.get("session_key") or ""),
                        str(r_found.get("full_key") or ""),
                        str(r_found.get("conversation_id") or ""),
                        int(r_found.get("synced_turn_count") or 0),
                    )
                    and all(
                        r_found.get("session_key") != r_prev.get("session_key")
                        for r_prev in cas_db_rows
                    )
                ):
                    cas_db_rows.append(r_found)
            if not cas_mem_states and not cas_db_rows:
                return None
            for st_chk in cas_mem_states:
                st_req = str(st_chk.parent_request_id or "").strip()
                st_ep = int(st_chk.owner_epoch or 0)
                if (
                    exp_pair_set
                    and st_req
                    and st_ep > 0
                    and (st_req, st_ep) not in exp_pair_set
                ):
                    return None
                if exp_req_set and st_req and st_req not in exp_req_set:
                    return None
                if exp_epoch_set and st_ep > 0 and st_ep not in exp_epoch_set:
                    return None
            for row_chk in cas_db_rows:
                r_req = str(row_chk.get("parent_req_id") or "").strip()
                r_ep = int(row_chk.get("owner_epoch") or 0)
                if (
                    exp_pair_set
                    and r_req
                    and r_ep > 0
                    and (r_req, r_ep) not in exp_pair_set
                ):
                    return None
                if exp_req_set and r_req and r_req not in exp_req_set:
                    return None
                if exp_epoch_set and r_ep > 0 and r_ep not in exp_epoch_set:
                    return None

        diverged_from_existing = (
            _robin_session_history_diverged(existing, messages)
            if existing is not None
            else False
        )
        if (
            existing is not None
            and existing.conversation_id
            and not parent_conv_id
            and not diverged_from_existing
            and _m_ve_gemini_common_store._dsh_has_prior_turn(messages)
            and conversation_id != existing.conversation_id
        ):
            return existing
        has_existing_committed_parent = bool(
            existing is not None
            and (not diverged_from_existing or norm_binding == "provisional")
            and (
                _m_ve_gemini_common_store._dsh_has_prior_turn(messages)
                or bool(parent_conv_id)
            )
            and existing.binding_state == "committed"
            and existing.conversation_id
            and (
                existing.conversation_id == conversation_id
                or (bool(parent_conv_id) and existing.conversation_id == parent_conv_id)
            )
            and existing.parent_request_id
            and existing.parent_response_id
        )
        if (
            norm_binding == "provisional"
            and has_existing_committed_parent
            and existing is not None
        ):
            # Never overwrite an already-committed complete parent from a prior turn (§10.2),
            # but advance `owner_epoch` and record the in-flight `(request_id, response_id)` on
            # `interrupted_*` so if this turn is interrupted/stopped after creating a remote turn,
            # the next turn can chain directly onto it instead of overwriting this turn's slot.
            existing.owner_epoch += 1
            if request_id and request_id != existing.parent_request_id:
                prev_int_req = existing.interrupted_req_id
                existing.interrupted_req_id = request_id
                if response_id:
                    existing.interrupted_resp_id = response_id
                elif prev_int_req != request_id:
                    existing.interrupted_resp_id = ""
                if through_cnt > 0:
                    existing.interrupted_turn_count = through_cnt
                    existing.interrupted_turns_hash = through_hash
            existing.updated_at = time.time()
            _robin_bind_session_in_cache(existing)
            _m_ve_gemini_common_store.get_dsh_store().upsert_session(
                session_key=existing.session_key,
                client_session_id=existing.client_session_id,
                principal_id=existing.principal_id,
                boot_key=existing.boot_key,
                full_key=existing.full_key,
                conversation_id=existing.conversation_id,
                parent_req_id=existing.parent_request_id,
                parent_resp_id=existing.parent_response_id,
                title=existing.title,
                dsh_sandbox_mode=existing.dsh_sandbox_mode,
                dsh_approval_policy=existing.dsh_approval_policy,
                connected_folders=existing.connected_folders,
                active_run_id=existing.active_run_id,
                owner_epoch=existing.owner_epoch,
                binding_state=existing.binding_state,
                synced_turn_count=existing.synced_turn_count,
                synced_turns_hash=existing.synced_turns_hash,
                interrupted_req_id=existing.interrupted_req_id,
                interrupted_resp_id=existing.interrupted_resp_id,
                interrupted_turn_count=existing.interrupted_turn_count,
                interrupted_turns_hash=existing.interrupted_turns_hash,
                conv_base_msg_idx=existing.conv_base_msg_idx,
                context_tokens=existing.context_tokens,
                compacted=existing.compacted,
                veh_mcp_tools_hash=existing.veh_mcp_tools_hash,
            )
            return existing

        epoch = (existing.owner_epoch + 1) if existing is not None else 1
        first_u_for_title, _ = (
            _m_ve_gemini_common_store._dsh_extract_first_turn_identity(messages)
        )
        cand_title = title or (existing.title if existing is not None else "")
        resolved_title = (
            ""
            if (
                cand_title
                and first_u_for_title
                and _m_ve_gemini_common_store._dsh_title_is_provisional(
                    cand_title, first_u_for_title
                )
            )
            else cand_title
        )
        resolved_resp_id = response_id or (
            existing.parent_response_id
            if existing is not None and existing.parent_request_id == request_id
            else ""
        )
        eff_binding = (
            "committed"
            if (
                (norm_binding == "committed" and bool(resolved_resp_id))
                or has_existing_committed_parent
            )
            else "provisional"
        )
        has_existing_same_conv = bool(
            existing is not None
            and not diverged_from_existing
            and (existing.conversation_id == conversation_id or bool(parent_conv_id))
        )
        if conv_base_msg_idx is not None:
            resolved_base_idx = max(0, int(conv_base_msg_idx))
        elif has_existing_same_conv and existing is not None:
            resolved_base_idx = existing.conv_base_msg_idx
        else:
            resolved_base_idx = trailing_idx

        prev_synced_cnt = (
            existing.synced_turn_count
            if (has_existing_same_conv and existing is not None)
            else 0
        )
        prev_context_tokens = (
            existing.context_tokens
            if (has_existing_same_conv and existing is not None)
            else 0
        )

        if norm_binding == "committed" and bool(resolved_resp_id):
            raw_ans = (committed_answer or first_assistant_override or "").strip()
            ans_clean = _m_ve_gemini_common_models._robin_strip_action_card_markers(
                raw_ans
            )[0].strip()
            last_non_sys_msg = (
                _m_ve_gemini_common_store._dsh_last_effective_non_sys_msg(messages)
            )
            last_is_terminal_assistant = bool(
                isinstance(last_non_sys_msg, dict)
                and str(last_non_sys_msg.get("role") or "") == "assistant"
                and not last_non_sys_msg.get("tool_calls")
            )
            if ans_clean and not last_is_terminal_assistant:
                synced_turns = [*cur_turns, ("assistant", ans_clean)]
                effective_committed_msgs = [
                    *messages,
                    {"role": "assistant", "content": ans_clean},
                ]
            else:
                synced_turns = list(cur_turns)
                effective_committed_msgs = list(messages)
            resolved_synced_count = len(synced_turns)
            resolved_synced_hash = _m_ve_gemini_common_store._robin_compute_turns_hash(
                synced_turns
            )
            if context_tokens is not None and int(context_tokens) > 0:
                resolved_context_tokens = int(context_tokens)
            else:
                est_q = _m_ve_gemini_common_store._robin_extract_aligned_user_query(
                    messages,
                    has_remote_parent=bool(
                        has_existing_same_conv and prev_synced_cnt > 0
                    ),
                    synced_turn_count=prev_synced_cnt,
                )
                resolved_context_tokens, _ = (
                    _m_ve_gemini_common_store._robin_estimate_session_usage(
                        effective_committed_msgs,
                        "",
                        est_q,
                        has_remote_parent=bool(
                            has_existing_same_conv and prev_synced_cnt > 0
                        ),
                        is_tool_continuation=False,
                        conv_base_msg_idx=resolved_base_idx,
                        synced_turn_count=prev_synced_cnt,
                        base_context_tokens=prev_context_tokens,
                        tools=None,
                    )
                )
        elif (
            existing is not None
            and not diverged_from_existing
            and existing.conversation_id == conversation_id
            and existing.synced_turn_count > 0
        ):
            resolved_synced_count = existing.synced_turn_count
            resolved_synced_hash = existing.synced_turns_hash
            resolved_context_tokens = (
                int(context_tokens)
                if (context_tokens is not None and int(context_tokens) > 0)
                else existing.context_tokens
            )
        elif through_cnt > 0:
            resolved_synced_count = through_cnt
            resolved_synced_hash = through_hash
            resolved_context_tokens = int(context_tokens or 0)
        else:
            resolved_synced_count = 0
            resolved_synced_hash = ""
            resolved_context_tokens = int(context_tokens or 0)

        preserved_compacted = (
            bool(existing.compacted)
            if (existing is not None and "::fork::" not in primary_key)
            else False
        )
        resolved_veh_mcp_tools_hash = str(veh_mcp_tools_hash or "").strip() or (
            existing.veh_mcp_tools_hash
            if (has_existing_same_conv and existing is not None)
            else ""
        )
        if interrupted_req_id and interrupted_resp_id:
            resolved_int_req = str(interrupted_req_id).strip()
            resolved_int_resp = str(interrupted_resp_id).strip()
            resolved_int_cnt = int(interrupted_turn_count or 0)
            resolved_int_hash = str(interrupted_turns_hash or "")
        elif (
            norm_binding == "provisional"
            and request_id
            and resolved_resp_id
            and through_cnt > 0
        ):
            resolved_int_req = str(request_id).strip()
            resolved_int_resp = str(resolved_resp_id).strip()
            resolved_int_cnt = through_cnt
            resolved_int_hash = through_hash
        else:
            resolved_int_req = ""
            resolved_int_resp = ""
            resolved_int_cnt = 0
            resolved_int_hash = ""
        if existing is not None and (
            (
                bool(existing.full_key)
                and bool(full_key)
                and existing.full_key != full_key
                and not (
                    bool(conversation_id)
                    and existing.conversation_id == conversation_id
                )
            )
            or (
                prior_cnt == 0
                and not parent_conv_id
                and bool(existing.conversation_id)
                and existing.conversation_id != conversation_id
            )
        ):
            existing = None
        if existing is not None:
            existing.session_key = primary_key
            existing.client_session_id = client_sid
            existing.principal_id = principal
            existing.boot_key = boot_key or existing.boot_key
            existing.full_key = full_key or existing.full_key
            existing.conversation_id = conversation_id
            existing.parent_request_id = request_id
            existing.parent_response_id = resolved_resp_id
            existing.binding_state = eff_binding
            if resolved_title:
                existing.title = resolved_title
            existing.dsh_sandbox_mode = policy["sandbox_mode"]
            existing.dsh_approval_policy = policy["approval_policy"]
            existing.connected_folders = folders
            existing.active_run_id = ""
            existing.owner_epoch = epoch
            existing.message_count = len(messages)
            existing.prefix_hash = _robin_messages_prefix_hash(messages, len(messages))
            existing.synced_turn_count = resolved_synced_count
            existing.synced_turns_hash = resolved_synced_hash
            existing.interrupted_req_id = resolved_int_req
            existing.interrupted_resp_id = resolved_int_resp
            existing.interrupted_turn_count = resolved_int_cnt
            existing.interrupted_turns_hash = resolved_int_hash
            existing.conv_base_msg_idx = resolved_base_idx
            existing.context_tokens = resolved_context_tokens
            existing.compacted = preserved_compacted
            existing.veh_mcp_tools_hash = resolved_veh_mcp_tools_hash
            existing.updated_at = time.time()
            state = existing
        else:
            state = _m_ve_gemini_common_models._RobinSessionState(
                session_key=primary_key,
                client_session_id=client_sid,
                principal_id=principal,
                boot_key=boot_key,
                full_key=full_key,
                conversation_id=conversation_id,
                parent_request_id=request_id,
                parent_response_id=resolved_resp_id,
                binding_state=eff_binding,
                title=resolved_title,
                dsh_sandbox_mode=policy["sandbox_mode"],
                dsh_approval_policy=policy["approval_policy"],
                connected_folders=folders,
                active_run_id="",
                owner_epoch=epoch,
                message_count=len(messages),
                prefix_hash=_robin_messages_prefix_hash(messages, len(messages)),
                synced_turn_count=resolved_synced_count,
                synced_turns_hash=resolved_synced_hash,
                interrupted_req_id=resolved_int_req,
                interrupted_resp_id=resolved_int_resp,
                interrupted_turn_count=resolved_int_cnt,
                interrupted_turns_hash=resolved_int_hash,
                conv_base_msg_idx=resolved_base_idx,
                context_tokens=resolved_context_tokens,
                compacted=preserved_compacted,
                veh_mcp_tools_hash=resolved_veh_mcp_tools_hash,
                updated_at=time.time(),
            )
        if state.conversation_ready_event is not None:
            state.conversation_ready_event.set()
        if resolved_title and state.title_ready_event is not None:
            state.title_ready_event.set()
        _robin_bind_session_in_cache(state)
        _m_ve_gemini_common_store.get_dsh_store().upsert_session(
            session_key=primary_key,
            client_session_id=client_sid,
            principal_id=principal,
            boot_key=boot_key,
            full_key=full_key,
            conversation_id=conversation_id,
            parent_req_id=request_id,
            parent_resp_id=resolved_resp_id,
            title=resolved_title,
            dsh_sandbox_mode=policy["sandbox_mode"],
            dsh_approval_policy=policy["approval_policy"],
            connected_folders=folders,
            active_run_id="",
            owner_epoch=epoch,
            binding_state=eff_binding,
            synced_turn_count=resolved_synced_count,
            synced_turns_hash=resolved_synced_hash,
            interrupted_req_id=resolved_int_req,
            interrupted_resp_id=resolved_int_resp,
            interrupted_turn_count=resolved_int_cnt,
            interrupted_turns_hash=resolved_int_hash,
            conv_base_msg_idx=resolved_base_idx,
            context_tokens=resolved_context_tokens,
            compacted=preserved_compacted,
            veh_mcp_tools_hash=resolved_veh_mcp_tools_hash,
        )
        return state


def _robin_resolve_or_create_session(
    session_id: str,
    messages: Sequence[Any],
    *,
    credential_id: str = "",
    body: dict[str, Any] | None = None,
    connected_folders: Sequence[str] | None = None,
) -> _m_ve_gemini_common_models._RobinSessionState:
    """Resolve an existing `_RobinSession` for Turn 2+ or create an isolated fresh `_RobinSession` for Turn 1 / Fork."""
    principal = credential_id or "default"
    effective_body = (
        body
        if isinstance(body, dict)
        else (
            {"session_id": session_id}
            if session_id
            and not session_id.startswith(("boot_", "full_", "dsh_", "veh_"))
            and "::fork::" not in session_id
            else {}
        )
    )
    client_sid, boot_key, full_key = _m_ve_gemini_common_store._dsh_conversation_keys(
        principal, messages, body=effective_body
    )
    fork_id, _, _ = _m_ve_gemini_common_store._dsh_extract_latest_fork_decision(
        messages
    )
    base_key = full_key or boot_key
    policy = _m_ve_gemini_common_store._dsh_extract_policy(messages)
    folders = (
        list(connected_folders)
        if connected_folders is not None
        else _m_ve_gemini_common_store._robin_extract_connected_folders(
            messages, effective_body
        )
    )
    if _m_ve_gemini_common_store._dsh_has_prior_turn(messages):
        cont_state, _, needs_fork_prompt = _robin_lookup_continuation(
            client_sid, messages, credential_id=credential_id, body=effective_body
        )
        if cont_state is not None and not needs_fork_prompt:
            cont_state.dsh_sandbox_mode = policy["sandbox_mode"]
            cont_state.dsh_approval_policy = policy["approval_policy"]
            if folders:
                cont_state.connected_folders = folders
            _robin_bind_session_in_cache(cont_state)
            return cont_state

    with _m_ve_gemini_common_models._ROBIN_SESSION_STATE_LOCK:
        candidates = _robin_load_lineage_sessions(
            full_key=full_key,
            boot_key=boot_key,
            client_sid=client_sid,
            principal=principal,
            credential_id=credential_id,
            effective_body=effective_body,
            messages=messages,
        )
        if session_id and "::fork::" in session_id:
            primary_key = session_id
        elif fork_id and base_key:
            primary_key = f"{base_key}::fork::{fork_id}"
        elif (
            _m_ve_gemini_common_store._dsh_has_prior_turn(messages)
            and not _m_ve_gemini_common_store._dsh_has_trailing_post_turn_job_notice_only(
                messages
            )
            and any(
                c.conversation_id and c.binding_state == "committed" for c in candidates
            )
        ):
            primary_key = _robin_derive_unprompted_fork_session_key(
                base_key, messages, candidates
            )
        else:
            primary_key = base_key
        if "::fork::" in primary_key:
            client_sid = primary_key

        existing_cached = (
            (
                _m_ve_gemini_common_models._ROBIN_SESSION_STATE_CACHE.get(primary_key)
                if primary_key
                else None
            )
            or (
                _m_ve_gemini_common_models._ROBIN_SESSION_STATE_CACHE.get(full_key)
                if (full_key and "::fork::" not in primary_key)
                else None
            )
            or (
                _m_ve_gemini_common_models._ROBIN_SESSION_STATE_CACHE.get(boot_key)
                if "::fork::" not in primary_key
                else None
            )
        )
        if (
            existing_cached is not None
            and credential_id
            and existing_cached.principal_id != principal
        ):
            existing_cached = None
        if (
            existing_cached is not None
            and existing_cached.binding_state == "committed"
            and existing_cached.conversation_id
            and existing_cached.parent_request_id
            and existing_cached.parent_response_id
        ):
            # Do not wipe out an already-committed session in cache when starting a divergent branch
            return existing_cached

    state = _m_ve_gemini_common_models._RobinSessionState(
        session_key=primary_key,
        client_session_id=client_sid,
        principal_id=principal,
        boot_key=boot_key,
        full_key=full_key,
        binding_state="provisional",
        dsh_sandbox_mode=policy["sandbox_mode"],
        dsh_approval_policy=policy["approval_policy"],
        connected_folders=folders,
        conv_base_msg_idx=_robin_trailing_user_start_index(messages),
        conversation_ready_event=asyncio.Event(),
        title_ready_event=asyncio.Event(),
    )
    _robin_bind_session_in_cache(state)
    return state


def _robin_silence_anext_done_callback(fut: asyncio.Future[Any]) -> None:
    """Retrieve exception from a finished `__anext__()` future so GC never logs unretrieved StopAsyncIteration."""
    if fut.done() and not fut.cancelled():
        try:
            _ = fut.exception()
        except (BaseException, asyncio.CancelledError):
            pass


def _robin_start_anext_future(iterator: Any) -> asyncio.Task[bytes]:
    """Schedule `iterator.__anext__()` as a Task with an unretrieved-exception guard."""
    task: asyncio.Task[bytes] = asyncio.create_task(iterator.__anext__())
    task.add_done_callback(_robin_silence_anext_done_callback)
    return task


async def _robin_cleanup_anext_future(fut: asyncio.Future[Any] | None) -> None:
    """Cancel a pending `__anext__()` future or retrieve its exception if already completed."""
    if fut is None:
        return
    if not fut.done():
        fut.cancel()
        try:
            await fut
        except (BaseException, asyncio.CancelledError):
            pass
    elif not fut.cancelled():
        try:
            _ = fut.exception()
        except (BaseException, asyncio.CancelledError):
            pass


def _robin_load_lineage_sessions(
    *,
    full_key: str,
    boot_key: str,
    client_sid: str,
    principal: str,
    credential_id: str,
    effective_body: dict[str, Any],
    messages: Sequence[Any],
) -> list[_RobinSessionState]:
    """Load all root and `::fork::` branch sessions sharing `(principal, full_key / boot_key)`."""
    by_sk: dict[str, _RobinSessionState] = {}
    base_key = full_key or boot_key
    for cand in list(_ROBIN_SESSION_STATE_CACHE.values()):
        if cand is None or not cand.session_key or not cand.conversation_id:
            continue
        if credential_id and cand.principal_id != principal:
            continue
        if (
            full_key
            and (
                cand.full_key == full_key
                or cand.session_key == full_key
                or cand.session_key.startswith(f"{full_key}::fork::")
            )
        ) or (
            boot_key
            and (
                cand.boot_key == boot_key
                or cand.session_key == boot_key
                or cand.session_key.startswith(f"{boot_key}::fork::")
            )
        ):
            by_sk[cand.session_key] = cand

    db_rows = _m_ve_gemini_common_store.get_dsh_store().list_sessions_by_lineage(
        full_key=full_key,
        boot_key=boot_key,
        principal_id=principal if credential_id else "",
    )
    for r in db_rows:
        sk = str(r.get("session_key") or "")
        if not sk or not r.get("conversation_id") or sk in by_sk:
            continue
        by_sk[sk] = _robin_row_to_session_state(
            r,
            default_session_key=sk,
            default_client_sid=client_sid,
            default_principal=principal,
            default_boot_key=boot_key,
            default_full_key=full_key,
        )

    if not by_sk:
        _, legacy_boot_key, legacy_full_key = (
            _m_ve_gemini_common_store._dsh_conversation_keys(
                principal,
                messages,
                body=effective_body,
                strip_compaction=False,
            )
        )
        if legacy_boot_key != boot_key or legacy_full_key != full_key:
            cand_legacy = (
                _ROBIN_SESSION_STATE_CACHE.get(legacy_full_key)
                if legacy_full_key
                else None
            ) or _ROBIN_SESSION_STATE_CACHE.get(legacy_boot_key)
            if (
                cand_legacy is not None
                and cand_legacy.conversation_id
                and (not credential_id or cand_legacy.principal_id == principal)
            ):
                by_sk[cand_legacy.session_key] = cand_legacy
            else:
                row_leg = _m_ve_gemini_common_store.get_dsh_store().find_session(
                    full_key=legacy_full_key,
                    boot_key=legacy_boot_key,
                    session_key=legacy_full_key or legacy_boot_key,
                    principal_id=principal if credential_id else "",
                )
                if row_leg is not None and row_leg.get("conversation_id"):
                    leg_state = _robin_row_to_session_state(
                        row_leg,
                        default_session_key=base_key,
                        default_client_sid=client_sid,
                        default_principal=principal,
                        default_boot_key=boot_key,
                        default_full_key=full_key,
                    )
                    leg_state.session_key = base_key
                    leg_state.boot_key = boot_key
                    leg_state.full_key = full_key
                    _m_ve_gemini_common_store.get_dsh_store().upsert_session(
                        session_key=base_key,
                        client_session_id=client_sid,
                        principal_id=leg_state.principal_id,
                        boot_key=boot_key,
                        full_key=full_key,
                        conversation_id=leg_state.conversation_id,
                        parent_req_id=leg_state.parent_request_id,
                        parent_resp_id=leg_state.parent_response_id,
                        title=leg_state.title,
                        dsh_sandbox_mode=leg_state.dsh_sandbox_mode,
                        dsh_approval_policy=leg_state.dsh_approval_policy,
                        connected_folders=leg_state.connected_folders,
                        active_run_id=leg_state.active_run_id,
                        owner_epoch=leg_state.owner_epoch,
                        binding_state=leg_state.binding_state,
                        synced_turn_count=leg_state.synced_turn_count,
                        synced_turns_hash=leg_state.synced_turns_hash,
                        conv_base_msg_idx=leg_state.conv_base_msg_idx,
                        context_tokens=leg_state.context_tokens,
                        compacted=leg_state.compacted,
                    )
                    by_sk[base_key] = leg_state

    return sorted(by_sk.values(), key=lambda s: s.updated_at, reverse=True)


def _dsh_extract_message_data_url_images(
    msg: dict[str, object],
) -> list[dict[str, str]]:
    """Extract validated `data:image/<subtype>;base64,<b64>` images from a chat message."""
    if not isinstance(msg, dict):
        return []
    raw_content = msg.get("content")
    if not isinstance(raw_content, list):
        return []
    out: list[dict[str, str]] = []
    for block in raw_content:
        if not isinstance(block, dict):
            continue
        btype = str(block.get("type") or "").strip().lower()
        raw_url = ""
        if btype == "image_url":
            img_obj = block.get("image_url")
            if isinstance(img_obj, dict):
                raw_url = str(img_obj.get("url") or "").strip()
            elif isinstance(img_obj, str):
                raw_url = img_obj.strip()
        elif btype == "input_image":
            img_obj = block.get("image_url")
            if isinstance(img_obj, dict):
                raw_url = str(img_obj.get("url") or "").strip()
            elif isinstance(img_obj, str):
                raw_url = img_obj.strip()
            elif isinstance(block.get("url"), str):
                raw_url = str(block.get("url") or "").strip()
        else:
            continue
        if not raw_url or not raw_url.lower().startswith("data:"):
            continue
        comma_idx = raw_url.find(",")
        if comma_idx <= 5:
            continue
        header_part = raw_url[5:comma_idx]
        b64_raw = raw_url[comma_idx + 1 :]
        header_tokens = [
            tok.strip().lower() for tok in header_part.split(";") if tok.strip()
        ]
        if not header_tokens or "base64" not in header_tokens[1:]:
            continue
        mime_type = header_tokens[0]
        if (
            not mime_type.startswith("image/")
            or len(mime_type) <= 6
            or any(ch.isspace() for ch in mime_type)
        ):
            continue
        b64_clean = "".join(b64_raw.split())
        if not b64_clean:
            continue
        try:
            decoded = base64.b64decode(b64_clean, validate=True)
        except Exception:
            continue
        if not decoded:
            continue
        out.append({"mime_type": mime_type, "data_b64": b64_clean})
    return out


def _robin_parse_usage_info_response(
    raw_bytes: bytes,
    *,
    fetched_mono: float = 0.0,
    fetched_epoch: float = 0.0,
) -> _m_ve_gemini_common_models._RobinUsageSnapshot | None:
    """Parse `RobinService/GetUsageInfo` gRPC or raw protobuf payload into a usage snapshot.

    Matches buckets by `f3.f1` enum (`1` = 5h current usage, `2` = weekly limit,
    `3` = ignored) and handles Proto3 zero-value omission (`f2.f2` absent -> `0.0`,
    `total > 0` with `f2.f5` absent -> `remaining = 0`).
    """
    if not raw_bytes:
        return None
    frames = _m_ve_gemini_common_protobuf._robin_unpack_grpc_frames(
        bytearray(raw_bytes)
    ) or [raw_bytes]
    current_usage: _m_ve_gemini_common_models._RobinUsageWindow | None = None
    weekly_limit: _m_ve_gemini_common_models._RobinUsageWindow | None = None
    for frame in frames:
        if not frame:
            continue
        for fno, wtype, val in _m_ve_gemini_common_protobuf._pb_iter_fields(frame):
            if fno != 3 or wtype != 2 or not isinstance(val, (bytes, bytearray)):
                continue
            bucket_id = 0
            detail_bytes: bytes | None = None
            for efno, ewtype, eval_ in _m_ve_gemini_common_protobuf._pb_iter_fields(
                bytes(val)
            ):
                if efno == 1 and ewtype == 0 and isinstance(eval_, int):
                    bucket_id = eval_
                elif (
                    efno == 2 and ewtype == 2 and isinstance(eval_, (bytes, bytearray))
                ):
                    detail_bytes = bytes(eval_)
            if bucket_id not in (1, 2) or detail_bytes is None:
                continue
            ratio = 0.0
            ratio_malformed = False
            reset_at_epoch = 0.0
            remaining: int | None = None
            total: int | None = None
            for dfno, dwtype, dval in _m_ve_gemini_common_protobuf._pb_iter_fields(
                detail_bytes
            ):
                if dfno == 1 and dwtype == 2 and isinstance(dval, (bytes, bytearray)):
                    ts_sec = 0
                    ts_nanos = 0
                    for (
                        tfno,
                        twtype,
                        tval,
                    ) in _m_ve_gemini_common_protobuf._pb_iter_fields(bytes(dval)):
                        if tfno == 1 and twtype == 0 and isinstance(tval, int):
                            ts_sec = tval
                        elif tfno == 2 and twtype == 0 and isinstance(tval, int):
                            ts_nanos = tval
                    if ts_sec > 0:
                        frac = (
                            float(ts_nanos) / 1e9
                            if 0 <= ts_nanos < 1_000_000_000
                            else 0.0
                        )
                        reset_at_epoch = float(ts_sec) + frac
                elif dfno == 2:
                    if (
                        dwtype != 5
                        or not isinstance(dval, (bytes, bytearray))
                        or len(dval) != 4
                    ):
                        ratio_malformed = True
                        break
                    parsed_ratio = float(struct.unpack("<f", bytes(dval))[0])
                    if not math.isfinite(parsed_ratio) or parsed_ratio < 0.0:
                        ratio_malformed = True
                        break
                    ratio = parsed_ratio
                elif dfno == 5 and dwtype == 0 and isinstance(dval, int):
                    remaining = dval
                elif dfno == 6 and dwtype == 0 and isinstance(dval, int):
                    total = dval
            if ratio_malformed:
                continue
            if total is not None and total > 0 and remaining is None:
                remaining = 0
            label = "current_usage" if bucket_id == 1 else "weekly_limit"
            win = _m_ve_gemini_common_models._RobinUsageWindow(
                bucket_id=bucket_id,
                ratio=ratio,
                reset_at_epoch=reset_at_epoch,
                remaining=remaining,
                total=total,
                label=label,
            )
            if bucket_id == 1:
                current_usage = win
            else:
                weekly_limit = win
    if current_usage is None and weekly_limit is None:
        return None
    return _m_ve_gemini_common_models._RobinUsageSnapshot(
        current_usage=current_usage,
        weekly_limit=weekly_limit,
        fetched_mono=float(fetched_mono),
        fetched_epoch=float(fetched_epoch),
    )

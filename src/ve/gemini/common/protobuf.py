from __future__ import annotations

from typing import (
    Any,
    Sequence,
)
from pathlib import Path
import base64
import os
import socket
import struct
import uuid

import ve.gemini.common.models as _m_ve_gemini_common_models


def _robin_local_device_name() -> str:
    """Return local Mac hostname matching DesktopDeviceInfo.device_name."""
    name = socket.gethostname().removesuffix(".local").strip()
    return name or "Mac"


def _pb_encode_varint(value: int) -> bytes:
    """Encode an integer as a Protobuf base-128 varint."""
    if value < 0:
        value &= (1 << 64) - 1
    out = bytearray()
    while value > 0x7F:
        out.append((value & 0x7F) | 0x80)
        value >>= 7
    out.append(value & 0x7F)
    return bytes(out)


def _pb_tag(field_number: int, wire_type: int) -> bytes:
    return _pb_encode_varint((field_number << 3) | wire_type)


def _pb_varint_field(field_number: int, value: int | bool | None) -> bytes:
    if value is None:
        return b""
    int_val = int(value)
    if int_val == 0:
        return b""
    return _pb_tag(field_number, 0) + _pb_encode_varint(int_val)


def _pb_varint_field_always(field_number: int, value: int | bool) -> bytes:
    """Encode a varint field even when value is 0 (explicit presence on the wire)."""
    return _pb_tag(field_number, 0) + _pb_encode_varint(int(value))


def _pb_bytes_field(field_number: int, data: bytes | str | None) -> bytes:
    if data is None:
        return b""
    raw = data.encode("utf-8") if isinstance(data, str) else bytes(data)
    return _pb_tag(field_number, 2) + _pb_encode_varint(len(raw)) + raw


def _pb_double_field(field_number: int, value: float) -> bytes:
    return _pb_tag(field_number, 1) + struct.pack("<d", float(value))


def _pb_encode_value(val: Any) -> bytes:
    """Encode a Python value into a google.protobuf.Value wire payload."""
    if val is None:
        return _pb_tag(1, 0) + _pb_encode_varint(0)
    if isinstance(val, bool):
        return _pb_tag(4, 0) + _pb_encode_varint(1 if val else 0)
    if isinstance(val, (int, float)):
        return _pb_double_field(2, float(val))
    if isinstance(val, str):
        return _pb_bytes_field(3, val.encode("utf-8"))
    if isinstance(val, dict):
        return _pb_bytes_field(5, _pb_encode_struct(val))
    if isinstance(val, (list, tuple)):
        items = b"".join(_pb_bytes_field(1, _pb_encode_value(item)) for item in val)
        return _pb_bytes_field(6, items)
    return _pb_bytes_field(3, str(val).encode("utf-8"))


def _pb_encode_struct(mapping: dict[str, Any]) -> bytes:
    """Encode a Python dict into a google.protobuf.Struct wire payload."""
    out = bytearray()
    for k, v in mapping.items():
        entry = _pb_bytes_field(1, str(k).encode("utf-8")) + _pb_bytes_field(
            2, _pb_encode_value(v)
        )
        out.extend(_pb_bytes_field(1, entry))
    return bytes(out)


def _gemini_pb_read_varint(buf: bytes, idx: int) -> tuple[int, int]:
    result = 0
    shift = 0
    n = len(buf)
    while idx < n:
        b = buf[idx]
        idx += 1
        result |= (b & 0x7F) << shift
        if not (b & 0x80):
            return result, idx
        shift += 7
        if shift >= 64:
            break
    raise ValueError("Truncated protobuf varint")


def _pb_iter_fields(buf: bytes):
    """Yield (field_number, wire_type, value) tuples from a raw protobuf buffer."""
    idx = 0
    n = len(buf)
    while idx < n:
        try:
            tag, idx = _gemini_pb_read_varint(buf, idx)
        except ValueError:
            break
        field_number = tag >> 3
        wire_type = tag & 0x07
        if field_number <= 0:
            break
        if wire_type == 0:
            try:
                val, idx = _gemini_pb_read_varint(buf, idx)
            except ValueError:
                break
            yield field_number, wire_type, val
        elif wire_type == 1:
            if idx + 8 > n:
                break
            yield field_number, wire_type, buf[idx : idx + 8]
            idx += 8
        elif wire_type == 2:
            try:
                length, idx = _gemini_pb_read_varint(buf, idx)
            except ValueError:
                break
            if length < 0 or idx + length > n:
                break
            yield field_number, wire_type, buf[idx : idx + length]
            idx += length
        elif wire_type == 5:
            if idx + 4 > n:
                break
            yield field_number, wire_type, buf[idx : idx + 4]
            idx += 4
        else:
            break


def _gemini_pb_iter_fields(buf: bytes) -> list[tuple[int, int, int | bytes]]:
    """Decode wire fields from a Protobuf message into a list."""
    return list(_pb_iter_fields(buf))


def _pb_decode_value(raw: bytes) -> Any:
    """Decode a google.protobuf.Value payload into a Python object."""
    for fno, wtype, val in _pb_iter_fields(raw):
        if fno == 1 and wtype == 0:
            return None
        if (
            fno == 2
            and wtype == 1
            and isinstance(val, (bytes, bytearray))
            and len(val) == 8
        ):
            num = struct.unpack("<d", bytes(val))[0]
            if num.is_integer():
                return int(num)
            return num
        if fno == 3 and wtype == 2 and isinstance(val, (bytes, bytearray)):
            return bytes(val).decode("utf-8", errors="replace")
        if fno == 4 and wtype == 0:
            return bool(val)
        if fno == 5 and wtype == 2 and isinstance(val, (bytes, bytearray)):
            return _pb_decode_struct(bytes(val))
        if fno == 6 and wtype == 2 and isinstance(val, (bytes, bytearray)):
            items: list[Any] = []
            for lfno, lwtype, lval in _pb_iter_fields(bytes(val)):
                if lfno == 1 and lwtype == 2 and isinstance(lval, (bytes, bytearray)):
                    items.append(_pb_decode_value(bytes(lval)))
            return items
    return None


def _pb_decode_struct(raw: bytes) -> dict[str, Any]:
    """Decode a google.protobuf.Struct payload into a Python dict."""
    out: dict[str, Any] = {}
    for fno, wtype, val in _pb_iter_fields(raw):
        if fno == 1 and wtype == 2 and isinstance(val, (bytes, bytearray)):
            entry_key = ""
            entry_val: Any = None
            for efno, ewtype, eval_ in _pb_iter_fields(bytes(val)):
                if efno == 1 and ewtype == 2 and isinstance(eval_, (bytes, bytearray)):
                    entry_key = bytes(eval_).decode("utf-8", errors="replace")
                elif (
                    efno == 2 and ewtype == 2 and isinstance(eval_, (bytes, bytearray))
                ):
                    entry_val = _pb_decode_value(bytes(eval_))
            if entry_key:
                out[entry_key] = entry_val
    return out


def _robin_pack_grpc_frames(messages: list[bytes], *, compress: bool = False) -> bytes:
    """Pack one or more serialized protobuf messages into length-prefixed gRPC frames."""
    import gzip

    out = bytearray()
    for msg in messages:
        raw = bytes(msg)
        if compress:
            payload = gzip.compress(raw)
            out.extend(struct.pack(">BI", 1, len(payload)))
            out.extend(payload)
        else:
            out.extend(struct.pack(">BI", 0, len(raw)))
            out.extend(raw)
    return bytes(out)


_ROBIN_DEFAULT_EXT_EXPERIMENTS_OVERLONG_INDICES: frozenset[int] = frozenset(
    {12, 50, 116}
)


def _robin_encode_default_ext_experiments_bytes() -> bytes:
    """Encode `_ROBIN_DEFAULT_EXT_EXPERIMENTS_IDS` as `f1 { f1=3, f2=<packed varints> }` (278B wire-exact)."""
    parts: list[bytes] = []
    for idx, val in enumerate(
        _m_ve_gemini_common_models._ROBIN_DEFAULT_EXT_EXPERIMENTS_IDS
    ):
        raw_v = bytearray(_pb_encode_varint(val))
        if idx in _ROBIN_DEFAULT_EXT_EXPERIMENTS_OVERLONG_INDICES:
            raw_v[-1] |= 0x80
            raw_v.append(0)
        parts.append(bytes(raw_v))
    packed = b"".join(parts)
    inner = _pb_varint_field(1, 3) + _pb_bytes_field(2, packed)
    return _pb_bytes_field(1, inner)


_ROBIN_DEFAULT_EXT_EXPERIMENTS_B64_CACHE: str = ""


def _robin_ext_experiments_header_b64() -> str:
    """Return Base64 metadata value for `x-goog-ext-202964622-bin`, or `""` when disabled."""
    global _ROBIN_DEFAULT_EXT_EXPERIMENTS_B64_CACHE
    raw_override = os.environ.get("GEMINI_ROBIN_EXT_EXPERIMENTS_B64", "").strip()
    if raw_override:
        if raw_override.lower() in ("off", "none", "0", "false"):
            return ""
        return raw_override
    if not _ROBIN_DEFAULT_EXT_EXPERIMENTS_B64_CACHE:
        _ROBIN_DEFAULT_EXT_EXPERIMENTS_B64_CACHE = base64.b64encode(
            _robin_encode_default_ext_experiments_bytes()
        ).decode("ascii")
    return _ROBIN_DEFAULT_EXT_EXPERIMENTS_B64_CACHE


def _robin_apply_standard_grpc_headers(
    headers: dict[str, str], *, compressed: bool
) -> dict[str, str]:
    """Attach standard Robin gRPC compression and experiment metadata headers in place."""
    if compressed:
        headers["grpc-encoding"] = "gzip"
    ext_b64 = _robin_ext_experiments_header_b64()
    if ext_b64:
        headers["x-goog-ext-202964622-bin"] = ext_b64
    return headers


_ROBIN_GRPC_MAX_FRAME_BYTES: int = 32 * 1024 * 1024


class _RobinGrpcFrameDesyncError(ValueError):
    """Raised when a strict gRPC byte buffer encounters an impossible frame header."""

    def __init__(self, *, flag: int, length: int, buf_len: int) -> None:
        self.flag = flag
        self.length = length
        self.buf_len = buf_len
        super().__init__(
            f"Invalid gRPC frame header (flag={flag}, length={length}, buf_len={buf_len})"
        )


def _robin_unpack_grpc_frames(
    buf: bytearray,
    *,
    strict: bool = False,
    max_frame_bytes: int = _ROBIN_GRPC_MAX_FRAME_BYTES,
) -> list[bytes]:
    """Extract complete gRPC frames from a streaming byte buffer (decompressing gzip when flagged)."""
    import gzip

    frames: list[bytes] = []
    while len(buf) >= 5:
        flag, length = struct.unpack(">BI", bytes(buf[:5]))
        if strict and (flag not in (0, 1) or length > max_frame_bytes):
            raise _RobinGrpcFrameDesyncError(flag=flag, length=length, buf_len=len(buf))
        if len(buf) < 5 + length:
            break
        raw_frame = bytes(buf[5 : 5 + length])
        del buf[: 5 + length]
        if flag == 1 or raw_frame[:2] == b"\x1f\x8b":
            try:
                raw_frame = gzip.decompress(raw_frame)
            except OSError:
                pass
        frames.append(raw_frame)
    return frames


def _robin_load_local_remy_settings(app_dir: Path | None = None) -> dict[str, Any]:
    """Return empty settings dict so voice_edge never reads or shares Gemini.app's local device_id."""
    _ = app_dir
    return {}


_ROBIN_DEVICE_ID_CACHE: dict[str, str] = {}


def _robin_get_device_id(
    credential_id: str = "", remy_settings: dict[str, Any] | None = None
) -> str:
    """Return a deterministic uppercase UUID device_id per account strictly isolated from Gemini.app."""
    _ = remy_settings
    key = credential_id or "default"
    cached = _ROBIN_DEVICE_ID_CACHE.get(key)
    if cached:
        return cached
    dev_id = str(uuid.uuid5(uuid.NAMESPACE_DNS, f"gemini-macos-device:{key}")).upper()
    _ROBIN_DEVICE_ID_CACHE[key] = dev_id
    return dev_id


def _robin_build_request_metadata(
    locale: str = "en",
    *,
    device_id: str = "",
    bard_mode_id: str | None = None,
) -> bytes:
    """Build RequestMetadata (field 1 of ProcessQuery / RegisterDevice / ReportClientPresence)."""
    identity = _m_ve_gemini_common_models._robin_desktop_identity()
    effective_mode_id = (
        identity.bard_mode_id if bard_mode_id is None else str(bard_mode_id).strip()
    )
    macos_major = identity.macos_version.split(".", 1)[0]
    mac_client_info = (
        _pb_bytes_field(1, macos_major)
        + _pb_bytes_field(2, identity.macos_version)
        + _pb_bytes_field(3, identity.app_version)
        + _pb_bytes_field(4, "CN")
        + _pb_bytes_field(7, "com.google.GeminiMacOS")
        + _pb_bytes_field(8, identity.app_build_variant)
    )
    client_info = _pb_varint_field(1, 12) + _pb_bytes_field(13, mac_client_info)
    logging_metadata = (
        _pb_bytes_field(1, identity.app_version)
        + _pb_bytes_field(2, client_info)
        + _pb_varint_field_always(6, 0)
        + _pb_bytes_field(9, identity.app_build_variant)
    )
    if device_id:
        logging_metadata += _pb_bytes_field(17, device_id)
    packed_caps = b"".join(
        _pb_encode_varint(cap)
        for cap in _m_ve_gemini_common_models.GEMINI_ROBIN_CLIENT_CAPABILITIES
    )
    client_caps_msg = _pb_bytes_field(2, packed_caps)
    return (
        _pb_bytes_field(3, logging_metadata)
        + _pb_varint_field(4, 21)
        + _pb_varint_field(5, 1)
        + _pb_bytes_field(6, client_caps_msg)
        + _pb_bytes_field(7, locale)
        + _pb_bytes_field(10, _pb_varint_field(1, 4))
        + (_pb_bytes_field(16, effective_mode_id) if effective_mode_id else b"")
        + _pb_bytes_field(19, _pb_bytes_field(1, identity.time_zone))
        + _pb_varint_field(20, 2)
    )


def _robin_build_get_user_status_request(
    locale: str = "en",
) -> bytes:
    """Build GetUserStatusRequest."""
    return _pb_bytes_field(1, _robin_build_request_metadata(locale=locale))


def _robin_parse_mode_option(payload: bytes) -> dict[str, Any]:
    """Decode one `GetUserStatusResponse.f17` selectable-mode option.

    Wire layout: `{ 1: mode_id, 2: family, 12: attachment_limits, 16: variant,
    19: display name, 21: default flag, 23: mode category }`.
    """
    mode: dict[str, Any] = {
        "mode_id": "",
        "family": "",
        "variant": "",
        "display_name": "",
        "category": 0,
        "selected": False,
        "attachment_limits": {},
    }
    for fno, wtype, val in _pb_iter_fields(payload):
        if wtype == 0:
            if fno == 21:
                mode["selected"] = bool(int(val))
            elif fno == 23:
                mode["category"] = int(val)
            continue
        if wtype != 2 or not isinstance(val, (bytes, bytearray)):
            continue
        if fno == 12:
            limits: dict[str, int | float] = {}
            for lfno, lwtype, lval in _pb_iter_fields(bytes(val)):
                if lfno == 1 and lwtype == 0 and isinstance(lval, int) and lval > 0:
                    limits["max_attachments"] = int(lval)
                elif (
                    lfno in (2, 3, 4)
                    and lwtype == 2
                    and isinstance(lval, (bytes, bytearray))
                ):
                    for sfno, swtype, sval in _pb_iter_fields(bytes(lval)):
                        if (
                            sfno == 1
                            and swtype == 0
                            and isinstance(sval, int)
                            and sval > 0
                        ):
                            if lfno == 2:
                                limits["cache_ttl_seconds"] = float(sval)
                            elif lfno == 3:
                                limits["max_file_bytes"] = int(sval)
                            elif lfno == 4:
                                limits["max_total_bytes"] = int(sval)
            if limits:
                mode["attachment_limits"] = limits
            continue
        text = bytes(val).decode("utf-8", errors="replace").strip()
        if fno == 1:
            mode["mode_id"] = text
        elif fno == 2:
            mode["family"] = text
        elif fno == 16:
            mode["variant"] = text
        elif fno in (19, 26) and not mode["display_name"]:
            mode["display_name"] = text
    return mode


def _robin_parse_policy_config(payload: bytes) -> dict[str, Any]:
    """Decode one `GetUserStatusResponse.f34.f2` (`RobinGeminiModePolicy.Configs`) entry.

    Wire layout:
      - `f1` (`RobinGeminiModeConfig`): `{ 3: mode_category, 4: is_disabled, 5: mode_variant_id,
        6: picker_button_primary_text, 7: picker_button_secondary_text, 14: title_for_picker,
        16: upsell_config { 1: leading_icon, 2: vertex_model_id }, 17: thinking_level_menu_display_style,
        18: thinking_level_menu_header_title }`
      - `f2` (repeated `RobinThinkingLevelConfig`): `{ 2: title, 3: description, 4: thinking_level,
        5: is_disabled, 6: picker_button_primary_text, 7: picker_button_secondary_text, 8: routing_variant_id }`
      - `f3`: `implicit_thinking_level` (`varint`)
      - `f4`: `mode_picker_display_config` (packed varint surfaces: `1` = chat, `2` = task)
    """
    cfg: dict[str, Any] = {
        "category": 0,
        "disabled": False,
        "mode_variant_id": "",
        "family": "",
        "model_name": "",
        "display_name": "",
        "upsell_model_id": "",
        "locked": False,
        "thinking_menu_style": 0,
        "thinking_levels": [],
        "surfaces": [],
    }
    for fno, wtype, val in _pb_iter_fields(payload):
        if fno == 1 and wtype == 2 and isinstance(val, (bytes, bytearray)):
            for mfno, mwtype, mval in _pb_iter_fields(bytes(val)):
                if mwtype == 0:
                    if mfno == 3:
                        cfg["category"] = int(mval)
                    elif mfno == 4:
                        cfg["disabled"] = bool(int(mval))
                    elif mfno == 17:
                        cfg["thinking_menu_style"] = int(mval)
                elif mwtype == 2 and isinstance(mval, (bytes, bytearray)):
                    if mfno == 16:
                        cfg["locked"] = True
                        for ufno, uwtype, uval in _pb_iter_fields(bytes(mval)):
                            if (
                                ufno == 2
                                and uwtype == 2
                                and isinstance(uval, (bytes, bytearray))
                            ):
                                cfg["upsell_model_id"] = (
                                    bytes(uval)
                                    .decode("utf-8", errors="replace")
                                    .strip()
                                )
                        continue
                    mtext = bytes(mval).decode("utf-8", errors="replace").strip()
                    if mfno == 5:
                        cfg["mode_variant_id"] = mtext
                    elif mfno == 6:
                        cfg["family"] = mtext
                    elif mfno == 7:
                        cfg["model_name"] = mtext
                    elif mfno == 14:
                        cfg["display_name"] = mtext
        elif fno == 2 and wtype == 2 and isinstance(val, (bytes, bytearray)):
            lvl: dict[str, Any] = {
                "title": "",
                "description": "",
                "thinking_level": 0,
                "routing_variant_id": "",
            }
            for lfno, lwtype, lval in _pb_iter_fields(bytes(val)):
                if lwtype == 0 and lfno == 4:
                    lvl["thinking_level"] = int(lval)
                elif lwtype == 2 and isinstance(lval, (bytes, bytearray)):
                    ltext = bytes(lval).decode("utf-8", errors="replace").strip()
                    if lfno == 2:
                        lvl["title"] = ltext
                    elif lfno == 3:
                        lvl["description"] = ltext
                    elif lfno == 8:
                        lvl["routing_variant_id"] = ltext
            cfg["thinking_levels"].append(lvl)
        elif fno == 4 and wtype == 2 and isinstance(val, (bytes, bytearray)):
            cfg["surfaces"].extend(int(b) for b in bytes(val) if int(b) > 0)
        elif fno == 4 and wtype == 0:
            if int(val) > 0:
                cfg["surfaces"].append(int(val))
    return cfg


def _robin_select_bard_mode(
    modes: Sequence[dict[str, Any]],
    *,
    category: int = _m_ve_gemini_common_models.GEMINI_ROBIN_MODE_CATEGORY_COMPLEX_TASK,
) -> str:
    """Pick the server-assigned `mode_id` matching `category` (falling back to category 8 or default)."""
    target_cat = int(
        category or _m_ve_gemini_common_models.GEMINI_ROBIN_MODE_CATEGORY_COMPLEX_TASK
    )
    for mode in modes:
        if (
            int(mode.get("category") or 0) == target_cat
            and str(mode.get("mode_id") or "").strip()
        ):
            return str(mode["mode_id"]).strip()
    if target_cat != _m_ve_gemini_common_models.GEMINI_ROBIN_MODE_CATEGORY_COMPLEX_TASK:
        for mode in modes:
            if (
                int(mode.get("category") or 0)
                == _m_ve_gemini_common_models.GEMINI_ROBIN_MODE_CATEGORY_COMPLEX_TASK
                and str(mode.get("mode_id") or "").strip()
            ):
                return str(mode["mode_id"]).strip()
    for mode in modes:
        if mode.get("selected") and str(mode.get("mode_id") or "").strip():
            return str(mode["mode_id"]).strip()
    return ""


def _robin_parse_get_user_status_response(payload_bytes: bytes) -> dict[str, Any]:
    """Parse GetUserStatusResponse (`f17` mode configs, `f18` selected ids, and `f34` `RobinGeminiModePolicy`)."""
    out: dict[str, Any] = {
        "requested_mode_category": _m_ve_gemini_common_models.GEMINI_ROBIN_MODE_CATEGORY_COMPLEX_TASK,
        "modes": [],
        "selected_mode_ids": [],
        "policy_name": "",
        "policy_configs": [],
    }
    frames = _robin_unpack_grpc_frames(bytearray(payload_bytes)) or [payload_bytes]
    for frame in frames:
        for fno, wtype, val in _pb_iter_fields(frame):
            if wtype != 2 or not isinstance(val, (bytes, bytearray)):
                continue
            if fno == 1:
                out["raw_status_len"] = len(val)
            elif fno == 17:
                mode = _robin_parse_mode_option(bytes(val))
                if mode["mode_id"]:
                    out["modes"].append(mode)
            elif fno == 18:
                for sfno, swtype, sval in _pb_iter_fields(bytes(val)):
                    if (
                        sfno == 1
                        and swtype == 2
                        and isinstance(sval, (bytes, bytearray))
                    ):
                        text = bytes(sval).decode("utf-8", errors="replace").strip()
                        if text:
                            out["selected_mode_ids"].append(text)
            elif fno == 34:
                for pfno, pwtype, pval in _pb_iter_fields(bytes(val)):
                    if pwtype != 2 or not isinstance(pval, (bytes, bytearray)):
                        continue
                    if pfno == 1:
                        out["policy_name"] = (
                            bytes(pval).decode("utf-8", errors="replace").strip()
                        )
                    elif pfno == 2:
                        cfg = _robin_parse_policy_config(bytes(pval))
                        if cfg["category"] > 0 or cfg["model_name"]:
                            out["policy_configs"].append(cfg)
    return out


def _robin_build_schema_pb(schema: dict[str, Any] | None) -> bytes:
    """Encode a JSON Schema dict into a FunctionDeclaration parameter Schema protobuf message."""
    if not isinstance(schema, dict):
        return _pb_varint_field(1, 6)
    type_map = {
        "string": 1,
        "integer": 2,
        "number": 3,
        "boolean": 4,
        "array": 5,
        "object": 6,
    }
    raw_t = schema.get("type")
    nullable = bool(schema.get("nullable"))
    if isinstance(raw_t, list):
        if "null" in raw_t:
            nullable = True
        raw_t = next((x for x in raw_t if x != "null"), "string")
    t_enum = type_map.get(str(raw_t or "object").strip().lower(), 6)
    out = bytearray()
    out += _pb_varint_field(1, t_enum)
    desc = str(schema.get("description") or "").strip()
    if desc:
        out += _pb_bytes_field(2, desc)
    if nullable:
        out += _pb_varint_field(3, 1)
    for enum_val in schema.get("enum") or []:
        out += _pb_bytes_field(4, str(enum_val))
    if isinstance(schema.get("items"), dict):
        out += _pb_bytes_field(5, _robin_build_schema_pb(schema["items"]))
    props = schema.get("properties")
    if isinstance(props, dict):
        for prop_name, prop_schema in props.items():
            if not isinstance(prop_schema, dict):
                continue
            entry = _pb_bytes_field(1, str(prop_name)) + _pb_bytes_field(
                2, _robin_build_schema_pb(prop_schema)
            )
            out += _pb_bytes_field(6, entry)
    for ord_name in (
        schema.get("propertyOrdering") or schema.get("property_ordering") or []
    ):
        out += _pb_bytes_field(7, str(ord_name))
    for req_name in schema.get("required") or []:
        out += _pb_bytes_field(8, str(req_name))
    title = str(schema.get("title") or "").strip()
    if title:
        out += _pb_bytes_field(13, title)
    for any_sub in schema.get("anyOf") or schema.get("any_of") or []:
        if isinstance(any_sub, dict):
            out += _pb_bytes_field(14, _robin_build_schema_pb(any_sub))
    fmt = str(schema.get("format") or "").strip()
    if fmt:
        out += _pb_bytes_field(15, fmt)
    return bytes(out)


def _robin_build_function_declaration_pb(tool: dict[str, Any]) -> bytes:
    """Encode an OpenAI tool or functionDeclaration into a FunctionDeclaration protobuf message."""
    raw_fn = tool.get("function")
    fn: dict[str, Any] = raw_fn if isinstance(raw_fn, dict) else tool
    name = str(fn.get("name") or "tool").strip() or "tool"
    desc = str(fn.get("description") or "").strip()
    raw_params = fn.get("parameters")
    params: dict[str, Any] = (
        raw_params
        if isinstance(raw_params, dict)
        else {"type": "object", "properties": {}}
    )
    out = bytearray()
    out += _pb_bytes_field(1, name)
    if desc:
        out += _pb_bytes_field(2, desc)
    out += _pb_bytes_field(3, _robin_build_schema_pb(params))
    return bytes(out)


def _robin_build_bundled_mcp_servers_pb(
    tools: Sequence[Any] | None = None,
    *,
    force_include: bool = False,
) -> bytes:
    """Encode DesktopDeviceInfo.f10 / DesktopDeviceContext.f4 `bundled_mcp_servers` (`{ 1: name, 2: 1 }`).

    Active MCP servers are declared in:
      - `RegisterDeviceRequest.f5.f10`
      - `ClientGenerateRequest.f51.f3.f10`
      - `deviceContextRequest.[1008].f2.f2.[1033].f4`
    """
    has_tools = force_include or any(isinstance(t, dict) for t in (tools or []))
    if not has_tools:
        return b""
    return _pb_bytes_field(
        1, _m_ve_gemini_common_models.GEMINI_ROBIN_MCP_SERVER_NAME
    ) + _pb_varint_field(2, 1)


def _robin_build_register_device_request(
    device_id: str,
    device_name: str | None = None,
    connected_folders: Sequence[str] | None = None,
    locale: str = "en",
    tools: Sequence[Any] | None = None,
    *,
    dsh_sandbox_mode: str = "workspace-write",
    bard_mode_id: str | None = None,
) -> bytes:
    """Build RegisterDeviceRequest matching the native desktop wire layout.

    Wire layout:
      - field 1: RequestMetadata
      - field 4: DeviceInfo { 1: app_version }
      - field 5: DesktopDeviceInfo
        - field 1: device_name
        - field 2: repeated FunctionDeclaration (when tools provided)
        - field 3: repeated ConnectedFolder { 1: folder_path }
        - field 6: device_id
        - field 7: packed repeated CapabilityType [379, 467, 451, 506, 524, 453]
        - field 8: 0 (enable_remote_command = false, explicitly encoded)
        - field 9: Consent (aligned with DSH sandbox mode)
        - field 10: repeated BundledMcpServer { 1: server_name, 2: 1 } (when tools provided)
    """
    resolved_name = (device_name or "").strip() or _robin_local_device_name()
    folders = (
        list(connected_folders) if connected_folders is not None else [os.getcwd()]
    )
    tool_entries = b"".join(
        _pb_bytes_field(2, _robin_build_function_declaration_pb(t))
        for t in (tools or [])
        if isinstance(t, dict)
    )
    folder_entries = b"".join(
        _pb_bytes_field(3, _pb_bytes_field(1, str(f)))
        for f in folders
        if str(f).strip()
    )
    packed_reg_caps = b"".join(
        _pb_encode_varint(c)
        for c in _m_ve_gemini_common_models.GEMINI_ROBIN_REGISTER_CAPABILITIES
    )
    consent_pb = (
        _pb_varint_field_always(1, 1) + _pb_varint_field(2, 1)
        if dsh_sandbox_mode == "danger-full-access"
        else _pb_varint_field_always(1, 0) + _pb_varint_field(2, 2)
    )
    mcp_entry = _robin_build_bundled_mcp_servers_pb(tools)
    desktop_info = (
        _pb_bytes_field(1, resolved_name)
        + tool_entries
        + folder_entries
        + _pb_bytes_field(6, device_id)
        + _pb_bytes_field(7, packed_reg_caps)
        + _pb_varint_field_always(8, 0)
        + _pb_bytes_field(9, consent_pb)
        + (_pb_bytes_field(10, mcp_entry) if mcp_entry else b"")
    )
    req_meta = _robin_build_request_metadata(
        locale=locale, device_id=device_id, bard_mode_id=bard_mode_id
    )
    device_info = _pb_bytes_field(
        1, _m_ve_gemini_common_models._robin_desktop_identity().app_version
    )
    return (
        _pb_bytes_field(1, req_meta)
        + _pb_bytes_field(4, device_info)
        + _pb_bytes_field(5, desktop_info)
    )


def _robin_build_device_context_frame(
    device_id: str,
    connected_folders: Sequence[str] | None = None,
    *,
    tools: Sequence[Any] | None = None,
    dsh_sandbox_mode: str = "workspace-write",
) -> bytes:
    """Build ProcessQuery Frame 1 (deviceContextRequest `[1008].f2.f2`).

    Wire layout:
      - [1008]: RobinOpResultStream
        - field 2:
          - field 2:
            - [1004] DeviceSettingsContext: { 4: { 1: "Asia/Shanghai" }, 12: { 1: device_id } }
            - [1033] DesktopDeviceContext:
              - field 1: repeated ConnectedFolder { 1: folder_path }
              - field 3: { 1: 0 } (or { 1: 1 } in danger-full-access)
              - field 4: repeated BundledMcpServer { 1: server_name, 2: 1 } (when tools provided)
    """
    folders = (
        list(connected_folders) if connected_folders is not None else [os.getcwd()]
    )
    dev_settings = _pb_bytes_field(
        4,
        _pb_bytes_field(
            1, _m_ve_gemini_common_models._robin_desktop_identity().time_zone
        ),
    ) + _pb_bytes_field(12, _pb_bytes_field(1, device_id))
    folder_entries = b"".join(
        _pb_bytes_field(1, _pb_bytes_field(1, str(f)))
        for f in folders
        if str(f).strip()
    )
    ctx_consent_val = 1 if dsh_sandbox_mode == "danger-full-access" else 0
    mcp_entry = _robin_build_bundled_mcp_servers_pb(tools)
    desktop_ctx = (
        folder_entries
        + _pb_bytes_field(3, _pb_varint_field_always(1, ctx_consent_val))
        + (_pb_bytes_field(4, mcp_entry) if mcp_entry else b"")
    )
    inner_ext = _pb_bytes_field(1004, dev_settings) + _pb_bytes_field(1033, desktop_ctx)
    return _pb_bytes_field(1008, _pb_bytes_field(2, _pb_bytes_field(2, inner_ext)))


def _robin_infer_attachment_file_type(
    mime_type: str,
    file_name: str = "",
) -> int:
    """Resolve `Assistant_Lamda_FileType` enum value for `UserQuery.f3.f1.f2`."""
    mime_low = str(mime_type or "").strip().lower()
    ext = Path(str(file_name or "")).suffix.lower()
    if mime_low.startswith("image/") or ext in (
        ".png",
        ".jpg",
        ".jpeg",
        ".webp",
        ".gif",
        ".bmp",
        ".heic",
        ".heif",
        ".svg",
    ):
        return 1  # FILE_TYPE_IMAGE
    if mime_low.startswith("video/") or ext in (
        ".mp4",
        ".mov",
        ".webm",
        ".avi",
        ".mkv",
    ):
        return 2  # FILE_TYPE_VIDEO
    if mime_low.startswith("audio/") or ext in (
        ".wav",
        ".mp3",
        ".ogg",
        ".m4a",
        ".flac",
        ".aac",
    ):
        return 4  # FILE_TYPE_AUDIO
    if mime_low == "application/json" or ext == ".json":
        return 5  # FILE_TYPE_JSON
    if mime_low in (
        "text/csv",
        "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
        "application/vnd.ms-excel",
    ) or ext in (".csv", ".xls", ".xlsx"):
        return 7  # FILE_TYPE_EXCEL
    if mime_low == "application/zip" or ext == ".zip":
        return 9  # FILE_TYPE_ZIP
    if mime_low in (
        "application/msword",
        "application/vnd.openxmlformats-officedocument.wordprocessingml.document",
    ) or ext in (".doc", ".docx"):
        return 10  # FILE_TYPE_WORD
    if mime_low == "application/pdf" or ext == ".pdf":
        return 11  # FILE_TYPE_PDF
    if mime_low in (
        "application/vnd.ms-powerpoint",
        "application/vnd.openxmlformats-officedocument.presentationml.presentation",
    ) or ext in (".ppt", ".pptx"):
        return 12  # FILE_TYPE_POWERPOINT
    if ext == ".odt":
        return 14  # FILE_TYPE_ODT
    if ext == ".hwp":
        return 15  # FILE_TYPE_HWP
    if ext in (
        ".py",
        ".js",
        ".ts",
        ".tsx",
        ".jsx",
        ".rs",
        ".go",
        ".java",
        ".c",
        ".cc",
        ".cpp",
        ".h",
        ".hpp",
        ".swift",
        ".kt",
        ".rb",
        ".php",
        ".sh",
        ".sql",
    ):
        return 16  # FILE_TYPE_CODE
    if mime_low.startswith("text/") or ext in (".txt", ".md", ".rtf", ".html", ".xml"):
        return 3  # FILE_TYPE_TEXT
    return 11  # FILE_TYPE_PDF default

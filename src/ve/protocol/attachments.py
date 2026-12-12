from __future__ import annotations

import base64
import binascii
import re
import urllib.parse


def _deepseek_decode_data_uri(value: str) -> tuple[bytes, str] | None:
    match = re.fullmatch(r"data:([^;,]+)?(;base64)?,(.*)", value, re.DOTALL)
    if match is None:
        return None
    mime = str(match.group(1) or "application/octet-stream")
    payload = match.group(3)
    try:
        data = (
            base64.b64decode(payload, validate=True)
            if match.group(2)
            else urllib.parse.unquote_to_bytes(payload)
        )
    except (ValueError, binascii.Error):
        return None
    return data, mime

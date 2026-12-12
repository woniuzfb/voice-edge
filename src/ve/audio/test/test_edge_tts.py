from __future__ import annotations

from ve.testing.registry import selftest
from ve.audio.edge_tts_engine import _patch_edge_tts_endpoint


@selftest(domain="audio.edge_tts_engine", inline=True)
def test_edge_tts_endpoint_patch():
    import edge_tts.communicate
    import edge_tts.constants
    import edge_tts.drm
    import edge_tts.voices

    # Verify canonical synthesis endpoint and consistency across module namespaces
    assert "speech.platform.bing.com" in edge_tts.constants.WSS_URL
    assert "TrustedClientToken" in edge_tts.constants.WSS_URL
    assert getattr(edge_tts.communicate, "WSS_URL", "") == edge_tts.constants.WSS_URL

    # Verify Sec-MS-GEC v2 protocol version declaration across all consuming modules
    assert edge_tts.constants.SEC_MS_GEC_VERSION.startswith("2-")
    assert str(getattr(edge_tts.communicate, "SEC_MS_GEC_VERSION", "")).startswith("2-")
    assert str(getattr(edge_tts.voices, "SEC_MS_GEC_VERSION", "")).startswith("2-")

    # Verify Sec-MS-GEC token format (16 hex CS64 + '-' + 64 hex SHA256)
    token = edge_tts.drm.DRM.generate_sec_ms_gec()
    assert len(token) == 81
    assert token[16] == "-"

    # Verify deterministic test vector for v2 token generation
    assert edge_tts.drm.generate_sec_ms_gec_v2(1791888000) == (
        "492D7694A183A45E-56E821F95D4579C5B7C7E33DC7303FF379EC36D510213555BBBB9EB17EF15876"
    )

    # Verify idempotency when re-invoked
    _patch_edge_tts_endpoint()
    assert "speech.platform.bing.com" in edge_tts.constants.WSS_URL
    assert getattr(edge_tts.communicate, "WSS_URL", "") == edge_tts.constants.WSS_URL
    assert edge_tts.constants.SEC_MS_GEC_VERSION.startswith("2-")

    # Verify date parser works across formats including GMT and numeric zone
    timestamp1 = edge_tts.drm.DRM.parse_rfc2616_date("Mon, 12 Oct 2026 03:16:09 GMT")
    assert timestamp1 is not None and timestamp1 > 0
    timestamp2 = edge_tts.drm.DRM.parse_rfc2616_date("Mon, 12 Oct 2026 03:16:09 +0000")
    assert timestamp2 == timestamp1
    assert edge_tts.drm.DRM.parse_rfc2616_date("invalid-date") is None

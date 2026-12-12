from __future__ import annotations

from ve.testing.registry import selftest
from ve.protocol.sse import _SSE_DONE_FRAME


@selftest(domain="protocol.sse", inline=True)
def test_sse_done_frame_uses_real_newlines():
    assert _SSE_DONE_FRAME == "data: [DONE]\n\n"
    assert _SSE_DONE_FRAME.endswith("\n\n")
    assert "\\n" not in _SSE_DONE_FRAME

from __future__ import annotations

import json
from pathlib import Path

from ve.gemini.robin.projectors import (
    _RobinActionCardFilter,
    _RobinAnswerProjector,
    _RobinThoughtProjector,
    _RobinThoughtRow,
    _robin_thought_text_separator,
)
from ve.testing.registry import selftest

_FIXTURE_PATH = (
    Path(__file__).resolve().parent / "fixtures" / "sanitized_wire_samples.json"
)


def _stream_answer_with_cuts(text: str, step: int) -> str:
    proj = _RobinAnswerProjector()
    filt = _RobinActionCardFilter()
    out: list[str] = []
    n = len(text)
    for cut in range(step, n, step):
        delta = proj.update_snapshot(text[:cut])
        if delta:
            vis = filt.feed(delta)
            if vis:
                out.append(vis)
    delta = proj.update_snapshot(text)
    if delta:
        vis = filt.feed(delta)
        if vis:
            out.append(vis)
    tail = proj.flush()
    if tail:
        vis = filt.feed(tail)
        if vis:
            out.append(vis)
    end_vis = filt.flush()
    if end_vis:
        out.append(end_vis)
    return "".join(out)


@selftest("gemini.robin", inline=False)
def test_har_sanitized_invalid_url_and_action_card_regression() -> None:
    payload = json.loads(_FIXTURE_PATH.read_text(encoding="utf-8"))
    cases = payload["invalid_url_cases"]
    assert len(cases) >= 3
    for case in cases:
        snapshot = str(case["snapshot"])
        baseline = _stream_answer_with_cuts(snapshot, max(1, len(snapshot)))
        for step in (3, 7, 17):
            streamed = _stream_answer_with_cuts(snapshot, step)
            assert streamed == baseline, (
                f"{case['name']}: chunk-cut drift at step={step}: {streamed!r} != {baseline!r}"
            )
            for expected in case["expected_contains"]:
                assert expected in streamed, (
                    f"{case['name']}: missing expected substring {expected!r} in {streamed!r}"
                )
            for forbidden in case["forbidden_substrings"]:
                assert forbidden not in streamed, (
                    f"{case['name']}: forbidden substring {forbidden!r} leaked into {streamed!r}"
                )


@selftest("gemini.robin", inline=False)
def test_har_sanitized_thought_segmentation_regression() -> None:
    payload = json.loads(_FIXTURE_PATH.read_text(encoding="utf-8"))
    for case in payload["thought_separator_cases"]:
        prev_text = str(case["prev_text"])
        expected_sep = str(case["expected_sep"])
        actual_sep = _robin_thought_text_separator(prev_text)
        assert actual_sep == expected_sep, (
            f"separator mismatch for {prev_text!r}: {actual_sep!r} != {expected_sep!r}"
        )

    proj = _RobinThoughtProjector()
    proj.rows.append(
        _RobinThoughtRow(
            row_idx=0,
            state_seq=1,
            kind="text",
            call_id="",
            text="先检查配置",
            raw_status=0,
            revision=1,
        )
    )
    proj.rows.append(
        _RobinThoughtRow(
            row_idx=1,
            state_seq=2,
            kind="text",
            call_id="",
            text="再验证结果",
            raw_status=0,
            revision=1,
        )
    )
    proj.rows.append(
        _RobinThoughtRow(
            row_idx=2,
            state_seq=3,
            kind="tool",
            call_id="call_0001",
            text="read sample_doc.py",
            raw_status=1,
            revision=1,
        )
    )
    rendered = proj.full_text()
    assert "先检查配置。再验证结果" in rendered, rendered
    assert "  \nread sample_doc.py" in rendered, rendered

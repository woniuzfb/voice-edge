from __future__ import annotations

import time

from ve.testing.registry import selftest
from ve.core.config import (
    ESC_DOUBLE_TAP_WINDOW,
    QUESTION_RECORDING_CANCEL_ALL,
    QUESTION_RECORDING_SKIP,
    QUESTION_RECORDING_STOP,
)
from ve.speech.dictation import (
    _begin_question_recording_session,
    _end_question_recording_session,
    _handle_enter_during_question_recording,
    _handle_escape_during_question_recording,
)


@selftest(domain="speech.dictation", inline=True)
def test_question_recording_single_escape_skips():
    generation = _begin_question_recording_session()

    try:
        assert _handle_escape_during_question_recording()

        time.sleep(ESC_DOUBLE_TAP_WINDOW + 0.1)

        assert QUESTION_RECORDING_SKIP.is_set()
        assert not QUESTION_RECORDING_CANCEL_ALL.is_set()

    finally:
        _end_question_recording_session(generation)


@selftest(domain="speech.dictation", inline=True)
def test_question_recording_double_escape_cancels_all():
    generation = _begin_question_recording_session()

    try:
        assert _handle_escape_during_question_recording()

        time.sleep(0.05)

        assert _handle_escape_during_question_recording()

        assert QUESTION_RECORDING_CANCEL_ALL.is_set()
        assert not QUESTION_RECORDING_SKIP.is_set()

        time.sleep(ESC_DOUBLE_TAP_WINDOW + 0.1)

        # Pending single-ESC timer must remain cancelled.
        assert not QUESTION_RECORDING_SKIP.is_set()

    finally:
        _end_question_recording_session(generation)


@selftest(domain="speech.dictation", inline=True)
def test_question_recording_enter_stops():
    generation = _begin_question_recording_session()

    try:
        assert _handle_enter_during_question_recording()

        assert QUESTION_RECORDING_STOP.is_set()
        assert not QUESTION_RECORDING_SKIP.is_set()
        assert not QUESTION_RECORDING_CANCEL_ALL.is_set()

    finally:
        _end_question_recording_session(generation)

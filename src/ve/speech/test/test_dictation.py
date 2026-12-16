from __future__ import annotations

import time

from ve.testing.registry import selftest
from ve.core.paths import _ve_patch_global
import ve.core.config as _m_ve_core_config
from ve.core.config import (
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
    orig_window = _m_ve_core_config.ESC_DOUBLE_TAP_WINDOW
    _ve_patch_global("ESC_DOUBLE_TAP_WINDOW", 0.08)
    generation = _begin_question_recording_session()

    try:
        assert _handle_escape_during_question_recording()

        assert QUESTION_RECORDING_SKIP.wait(timeout=0.5)
        assert not QUESTION_RECORDING_CANCEL_ALL.is_set()

    finally:
        _end_question_recording_session(generation)
        _ve_patch_global("ESC_DOUBLE_TAP_WINDOW", orig_window)


@selftest(domain="speech.dictation", inline=True)
def test_question_recording_double_escape_cancels_all():
    orig_window = _m_ve_core_config.ESC_DOUBLE_TAP_WINDOW
    _ve_patch_global("ESC_DOUBLE_TAP_WINDOW", 0.08)
    generation = _begin_question_recording_session()

    try:
        assert _handle_escape_during_question_recording()

        time.sleep(0.01)

        assert _handle_escape_during_question_recording()

        assert QUESTION_RECORDING_CANCEL_ALL.is_set()
        assert not QUESTION_RECORDING_SKIP.is_set()

        time.sleep(0.08 + 0.04)

        # Pending single-ESC timer must remain cancelled.
        assert not QUESTION_RECORDING_SKIP.is_set()

    finally:
        _end_question_recording_session(generation)
        _ve_patch_global("ESC_DOUBLE_TAP_WINDOW", orig_window)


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

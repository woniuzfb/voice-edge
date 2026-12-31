"""Deterministic offline tests for Robin GetUsageInfo wire contract and UsageGuard state machine."""

from __future__ import annotations

import asyncio
import json
import os
import struct
import tempfile
import time
from collections.abc import Callable
from pathlib import Path
from typing import cast

import aiohttp

import ve.core.config as _m_ve_core_config
import ve.gemini.common.models as _m_ve_gemini_common_models
import ve.gemini.common.protobuf as _m_ve_gemini_common_protobuf
import ve.gemini.robin.actor as _m_ve_gemini_robin_actor
import ve.gemini.robin.client as _m_ve_gemini_robin_client
import ve.gemini.robin.payload as _m_ve_gemini_robin_payload
import ve.gemini.robin.projectors as _m_ve_gemini_robin_projectors
import ve.gemini.robin.state as _m_ve_gemini_robin_state
import ve.gemini.robin.stream_decoder as _m_ve_gemini_robin_stream_decoder
from ve.core.paths import _ve_get_global, _ve_patch_global
from ve.testing.registry import selftest

_RUG_EPOCH = 1700000000
_RUG_CRED_ID = "cred_selftest_usage_01"
_RUG_CRED_ID_B = "cred_selftest_usage_02"
_RUG_USAGE_ENV_KEYS: tuple[str, ...] = (
    "GEMINI_ROBIN_USAGE_5H_SAFE_ZONE_RATIO",
    "GEMINI_ROBIN_USAGE_WEEKLY_SAFE_ZONE_RATIO",
)


class _RugIsolatedUsageEnv:
    def __init__(self, overrides: dict[str, str | None] | None = None) -> None:
        self._overrides = overrides
        self._saved: dict[str, str | None] = {}

    def __enter__(self) -> None:
        self._saved = {k: os.environ.get(k) for k in _RUG_USAGE_ENV_KEYS}
        for k in _RUG_USAGE_ENV_KEYS:
            os.environ.pop(k, None)
        if self._overrides:
            for k, v in self._overrides.items():
                if v is None:
                    os.environ.pop(k, None)
                else:
                    os.environ[k] = v

    def __exit__(self, _exc_type: object, _exc: object, _tb: object) -> None:
        for k, prev in self._saved.items():
            if prev is None:
                os.environ.pop(k, None)
            else:
                os.environ[k] = prev


def _rug_isolated_usage_env(
    overrides: dict[str, str | None] | None = None,
) -> _RugIsolatedUsageEnv:
    return _RugIsolatedUsageEnv(overrides)


def _rug_with_clean_usage_env(fn: Callable[[], None]) -> Callable[[], None]:
    def _wrapped() -> None:
        with _rug_isolated_usage_env():
            fn()

    _wrapped.__name__ = fn.__name__
    _wrapped.__doc__ = fn.__doc__
    return _wrapped


def _rug_pb_float32_field(field_number: int, value: float) -> bytes:
    return _m_ve_gemini_common_protobuf._pb_tag(field_number, 5) + struct.pack(
        "<f", value
    )


def _rug_build_usage_bucket_pb(
    bucket_id: int,
    *,
    ratio: float | None = None,
    reset_epoch: int = 0,
    remaining: int | None = None,
    total: int | None = None,
    omit_detail: bool = False,
) -> bytes:
    entry = _m_ve_gemini_common_protobuf._pb_varint_field(1, bucket_id)
    if not omit_detail:
        detail = b""
        if reset_epoch > 0:
            ts = _m_ve_gemini_common_protobuf._pb_varint_field(1, reset_epoch)
            detail += _m_ve_gemini_common_protobuf._pb_bytes_field(1, ts)
        if ratio is not None:
            detail += _rug_pb_float32_field(2, ratio)
        if remaining is not None:
            detail += _m_ve_gemini_common_protobuf._pb_varint_field(5, remaining)
        if total is not None:
            detail += _m_ve_gemini_common_protobuf._pb_varint_field(6, total)
        entry += _m_ve_gemini_common_protobuf._pb_bytes_field(2, detail)
    return _m_ve_gemini_common_protobuf._pb_bytes_field(3, entry)


def _rug_make_usage_client(
    *,
    cred_id: str = _RUG_CRED_ID,
    access_token: str = "tok_selftest_usage_01",
) -> tuple[
    _m_ve_gemini_robin_client.GeminiHTTPClient,
    _m_ve_gemini_common_models.GeminiModelSpec,
]:
    cred = _m_ve_gemini_common_models.GeminiOAuthCredential(
        credential_id=cred_id,
        access_token=access_token,
        refresh_token="ref_selftest_usage_01" if access_token else "",
        auth_method="gemini_app",
    )
    client = _m_ve_gemini_robin_client.GeminiHTTPClient(
        credentials=[cred],
        backend=_m_ve_gemini_robin_client.GEMINI_BACKEND_ROBIN,
    )
    spec = _m_ve_gemini_common_models.GeminiModelSpec(
        public_id="gemini-3-pro",
        upstream_id="gemini-3-pro",
        model_slug="gemini-3-pro",
    )
    return client, spec


@selftest("gemini.robin", inline=True)
@_rug_with_clean_usage_env
def test_robin_parse_usage_info_response_order_independent() -> None:
    """BUG_REPRO: GetUsageInfo parses out-of-order buckets, Proto3 zero omissions, and rejects NaN/Inf."""
    b1 = _rug_build_usage_bucket_pb(
        1, ratio=0.45, reset_epoch=_RUG_EPOCH + 3600, remaining=55, total=100
    )
    b2 = _rug_build_usage_bucket_pb(
        2, ratio=0.92, reset_epoch=_RUG_EPOCH + 86400, remaining=8, total=100
    )
    b3 = _rug_build_usage_bucket_pb(3, omit_detail=True)

    raw_123 = _m_ve_gemini_common_protobuf._robin_pack_grpc_frames(
        [b1 + b2 + b3], compress=True
    )
    raw_213 = _m_ve_gemini_common_protobuf._robin_pack_grpc_frames(
        [b2 + b1 + b3], compress=True
    )
    snap_123 = _m_ve_gemini_robin_payload._robin_parse_usage_info_response(
        raw_123, fetched_mono=10.0, fetched_epoch=float(_RUG_EPOCH)
    )
    snap_213 = _m_ve_gemini_robin_payload._robin_parse_usage_info_response(
        raw_213, fetched_mono=10.0, fetched_epoch=float(_RUG_EPOCH)
    )
    assert snap_123 is not None and snap_213 is not None
    assert snap_123.current_usage is not None and snap_213.current_usage is not None
    assert snap_123.weekly_limit is not None and snap_213.weekly_limit is not None
    assert abs(snap_123.current_usage.ratio - 0.45) < 1e-5
    assert abs(snap_213.current_usage.ratio - 0.45) < 1e-5
    assert abs(snap_123.weekly_limit.ratio - 0.92) < 1e-5
    assert snap_123.weekly_limit.is_safe_zone is True
    assert snap_123.current_usage.is_safe_zone is False

    # Proto3 zero-value omission: missing f2.f2 -> ratio=0.0; total>0 & missing f2.f5 -> remaining=0
    b_zero_ratio = _rug_build_usage_bucket_pb(
        1, ratio=None, reset_epoch=_RUG_EPOCH + 3600, remaining=100, total=100
    )
    b_zero_rem = _rug_build_usage_bucket_pb(
        2, ratio=1.0, reset_epoch=_RUG_EPOCH + 7200, remaining=None, total=100
    )
    snap_zero = _m_ve_gemini_robin_payload._robin_parse_usage_info_response(
        b_zero_ratio + b_zero_rem
    )
    assert snap_zero is not None
    assert snap_zero.current_usage is not None and snap_zero.current_usage.ratio == 0.0
    assert snap_zero.weekly_limit is not None
    assert snap_zero.weekly_limit.remaining == 0
    assert snap_zero.weekly_limit.is_exhausted is True

    # Non-finite float32 rejected
    b_nan = _rug_build_usage_bucket_pb(1, ratio=float("nan"), reset_epoch=_RUG_EPOCH)
    b_inf = _rug_build_usage_bucket_pb(2, ratio=float("inf"), reset_epoch=_RUG_EPOCH)
    assert (
        _m_ve_gemini_robin_payload._robin_parse_usage_info_response(b_nan + b_inf)
        is None
    )


@selftest("gemini.robin", inline=True)
@_rug_with_clean_usage_env
def test_robin_usage_guard_throttle_single_flight_and_retries() -> None:
    """BUG_REPRO & PRESERVATION: adaptive turn throttling, single-flight, bounded retries, and no-token skip."""
    guard = _m_ve_gemini_robin_state._ROBIN_USAGE_GUARD
    guard.reset()

    async def _scenario() -> None:
        # Adaptive required_gap_turns boundaries: 0.00->2, 0.22->2, 0.46->1, 0.70->1
        for ratio_val, expected_gap in (
            (0.00, 2),
            (0.22, 2),
            (0.46, 1),
            (0.70, 1),
        ):
            snap = _m_ve_gemini_common_models._RobinUsageSnapshot(
                current_usage=_m_ve_gemini_common_models._RobinUsageWindow(
                    bucket_id=1, ratio=ratio_val, label="current_usage"
                )
            )
            guard._apply_snapshot(
                _RUG_CRED_ID,
                snap,
                query_anchor_mono=1.0,
                query_anchor_turn_seq=0,
                done_mono=1.1,
            )
            assert guard.required_gap_turns(_RUG_CRED_ID) == expected_gap, (
                f"ratio={ratio_val} expected gap={expected_gap}"
            )

        # Single-flight + in-flight concurrent turns preserved
        guard.reset()
        gate = asyncio.Event()
        fetch_calls = 0

        async def _slow_fetch() -> (
            _m_ve_gemini_common_models._RobinUsageSnapshot | None
        ):
            nonlocal fetch_calls
            fetch_calls += 1
            await gate.wait()
            return _m_ve_gemini_common_models._RobinUsageSnapshot(
                current_usage=_m_ve_gemini_common_models._RobinUsageWindow(
                    bucket_id=1, ratio=0.10, label="current_usage"
                )
            )

        guard.record_turn_opened(_RUG_CRED_ID)
        t1 = guard.maybe_trigger_query(_RUG_CRED_ID, _slow_fetch)
        assert t1 is not None
        # Concurrent turn opened while query is in flight
        guard.record_turn_opened(_RUG_CRED_ID)
        t2 = guard.maybe_trigger_query(_RUG_CRED_ID, _slow_fetch)
        assert t2 is None
        gate.set()
        await t1
        assert fetch_calls == 1
        st = guard._get_state(_RUG_CRED_ID)
        assert st.opened_turn_seq == 2
        assert st.last_query_anchor_turn_seq == 1

        # Bounded retries (1 + 2 = 3 attempts) do not block/abort and release inflight_task
        guard.reset()
        fail_attempts = 0
        orig_delay = _m_ve_core_config._ROBIN_USAGE_RETRY_BASE_DELAY_S
        _m_ve_core_config._ROBIN_USAGE_RETRY_BASE_DELAY_S = 0.001
        try:

            async def _always_fail() -> (
                _m_ve_gemini_common_models._RobinUsageSnapshot | None
            ):
                nonlocal fail_attempts
                fail_attempts += 1
                return None

            guard.record_turn_opened(_RUG_CRED_ID)
            tf = guard.maybe_trigger_query(_RUG_CRED_ID, _always_fail)
            assert tf is not None
            await tf
            assert fail_attempts == 3
            st_fail = guard._get_state(_RUG_CRED_ID)
            assert st_fail.inflight_task is None
            assert st_fail.last_query_anchor_turn_seq == 0
        finally:
            _m_ve_core_config._ROBIN_USAGE_RETRY_BASE_DELAY_S = orig_delay

        # Missing access_token skips HTTP / task creation
        no_tok_client, _ = _rug_make_usage_client(access_token="")
        guard.record_turn_opened(_RUG_CRED_ID)
        assert (
            no_tok_client._maybe_trigger_usage_query(_RUG_CRED_ID, force=True) is None
        )

    try:
        asyncio.run(_scenario())
    finally:
        guard.reset()


@selftest("gemini.robin", inline=True)
@_rug_with_clean_usage_env
def test_robin_usage_guard_safe_zone_blocks_new_turn() -> None:
    """BUG_REPRO: >=90% safe zone blocks new turns, force-refreshes when reset_at<=0, and clears after reset."""
    guard = _m_ve_gemini_robin_state._ROBIN_USAGE_GUARD
    guard.reset()

    async def _scenario() -> None:
        # Future reset -> blocked, no force refresh
        snap_future = _m_ve_gemini_common_models._RobinUsageSnapshot(
            current_usage=_m_ve_gemini_common_models._RobinUsageWindow(
                bucket_id=1,
                ratio=0.92,
                reset_at_epoch=float(_RUG_EPOCH + 3600),
                label="current_usage",
            )
        )
        guard._apply_snapshot(
            _RUG_CRED_ID,
            snap_future,
            query_anchor_mono=5.0,
            query_anchor_turn_seq=1,
            done_mono=5.1,
        )
        allowed, reason, needs_refresh = guard.check_new_turn_allowed(
            _RUG_CRED_ID, now_epoch=float(_RUG_EPOCH)
        )
        assert allowed is False
        assert "quota" in reason.lower()
        assert needs_refresh is False

        # Missing reset_at_epoch (<=0) -> blocked AND needs_refresh=True, force=True recovers
        snap_no_reset = _m_ve_gemini_common_models._RobinUsageSnapshot(
            current_usage=_m_ve_gemini_common_models._RobinUsageWindow(
                bucket_id=1, ratio=0.95, reset_at_epoch=0.0, label="current_usage"
            )
        )
        guard._apply_snapshot(
            _RUG_CRED_ID,
            snap_no_reset,
            query_anchor_mono=6.0,
            query_anchor_turn_seq=1,
            done_mono=6.1,
        )
        allowed2, reason2, needs_refresh2 = guard.check_new_turn_allowed(
            _RUG_CRED_ID, now_epoch=float(_RUG_EPOCH)
        )
        assert allowed2 is False
        assert "quota" in reason2.lower()
        assert needs_refresh2 is True

        async def _recover_fetch() -> (
            _m_ve_gemini_common_models._RobinUsageSnapshot | None
        ):
            return _m_ve_gemini_common_models._RobinUsageSnapshot(
                current_usage=_m_ve_gemini_common_models._RobinUsageWindow(
                    bucket_id=1, ratio=0.20, reset_at_epoch=float(_RUG_EPOCH + 7200)
                )
            )

        t_rec = guard.maybe_trigger_query(_RUG_CRED_ID, _recover_fetch, force=True)
        assert t_rec is not None
        await t_rec
        allowed3, _, _ = guard.check_new_turn_allowed(
            _RUG_CRED_ID, now_epoch=float(_RUG_EPOCH)
        )
        assert allowed3 is True

        # Past reset_at_epoch -> clears safe zone AND clears last_exhausted_cutoff_mono
        snap_past = _m_ve_gemini_common_models._RobinUsageSnapshot(
            weekly_limit=_m_ve_gemini_common_models._RobinUsageWindow(
                bucket_id=2,
                ratio=1.0,
                reset_at_epoch=float(_RUG_EPOCH - 10),
                label="weekly_limit",
            )
        )
        guard._apply_snapshot(
            _RUG_CRED_ID,
            snap_past,
            query_anchor_mono=10.0,
            query_anchor_turn_seq=2,
            done_mono=10.1,
        )
        assert guard._get_state(_RUG_CRED_ID).last_exhausted_cutoff_mono is not None
        allowed4, _, needs_refresh4 = guard.check_new_turn_allowed(
            _RUG_CRED_ID, now_epoch=float(_RUG_EPOCH)
        )
        assert allowed4 is True
        assert needs_refresh4 is True
        assert guard._get_state(_RUG_CRED_ID).last_exhausted_cutoff_mono is None

        # chat_stream returns 429 JSONResponse without calling _open_stream
        snap_live_future = _m_ve_gemini_common_models._RobinUsageSnapshot(
            current_usage=_m_ve_gemini_common_models._RobinUsageWindow(
                bucket_id=1,
                ratio=0.92,
                reset_at_epoch=float(time.time() + 3600),
                label="current_usage",
            )
        )
        guard._apply_snapshot(
            _RUG_CRED_ID,
            snap_live_future,
            query_anchor_mono=20.0,
            query_anchor_turn_seq=3,
            done_mono=20.1,
        )
        client, spec = _rug_make_usage_client()
        open_called = 0

        async def _forbid_open(
            s: _m_ve_gemini_common_models.GeminiModelSpec,
            p: dict[str, object],
        ) -> tuple[object, object]:
            nonlocal open_called
            _ = (s, p)
            open_called += 1
            return None, None

        client.__dict__["_open_stream"] = _forbid_open
        gen, err_resp = await client.chat_stream(
            spec,
            {
                "_ve_session_id": "sess_safe_zone_01",
                "_ve_query_text": "hello",
                "_ve_robin_connected_folders": ["/w/workspace"],
            },
            [{"role": "user", "content": "hello"}],
        )
        assert gen is None and err_resp is not None
        assert err_resp.status_code == 429
        raw_body = bytes(getattr(err_resp, "body", b"")).decode("utf-8")
        assert "robin_usage_limit_safe_zone" in raw_body
        assert "quota" in raw_body.lower()
        assert open_called == 0

    try:
        asyncio.run(_scenario())
    finally:
        guard.reset()


@selftest("gemini.robin", inline=True)
@_rug_with_clean_usage_env
def test_robin_usage_guard_100pct_aborts_post_cutoff_run() -> None:
    """BUG_REPRO: 100% exhaustion computes conservative T_cutoff and only aborts runs with opened_mono > T_cutoff."""
    guard = _m_ve_gemini_robin_state._ROBIN_USAGE_GUARD
    guard.reset()
    saved_active = dict(_m_ve_gemini_common_models._ROBIN_ACTIVE_RUNS)
    _m_ve_gemini_common_models._ROBIN_ACTIVE_RUNS.clear()

    async def _scenario() -> None:
        ev_pre = asyncio.Event()
        ev_settle = asyncio.Event()
        ev_post = asyncio.Event()
        run_pre = _m_ve_gemini_robin_projectors._RobinRunState(
            run_id="run_usage_pre",
            session_key="sk_pre",
            client_session_id="sid_pre",
            principal_id=_RUG_CRED_ID,
            opened_mono=100.0,
            usage_account_key=_RUG_CRED_ID,
            usage_abort_event=ev_pre,
        )
        run_settle = _m_ve_gemini_robin_projectors._RobinRunState(
            run_id="run_usage_settle",
            session_key="sk_settle",
            client_session_id="sid_settle",
            principal_id=_RUG_CRED_ID,
            opened_mono=102.5,
            usage_account_key=_RUG_CRED_ID,
            usage_abort_event=ev_settle,
        )
        run_post = _m_ve_gemini_robin_projectors._RobinRunState(
            run_id="run_usage_post",
            session_key="sk_post",
            client_session_id="sid_post",
            principal_id=_RUG_CRED_ID,
            opened_mono=104.0,
            usage_account_key=_RUG_CRED_ID,
            usage_abort_event=ev_post,
        )
        _m_ve_gemini_robin_state._robin_register_active_run(run_pre)
        _m_ve_gemini_robin_state._robin_register_active_run(run_settle)
        _m_ve_gemini_robin_state._robin_register_active_run(run_post)

        # Record a terminal run end at t_end=101.0 (inside [100.0 - 2.0, 105.0]) -> T_cutoff = 103.0
        guard.record_run_ended(_RUG_CRED_ID, ended_mono=101.0)
        # Verify record_ended=False does NOT record end time
        run_tmp = _m_ve_gemini_robin_projectors._RobinRunState(
            run_id="run_usage_tmp",
            session_key="sk_tmp",
            client_session_id="sid_tmp",
            principal_id=_RUG_CRED_ID,
            opened_mono=100.0,
            usage_account_key=_RUG_CRED_ID,
        )
        _m_ve_gemini_robin_state._robin_register_active_run(run_tmp)
        before_ends = list(guard._get_state(_RUG_CRED_ID).ended_run_monos)
        _m_ve_gemini_robin_state._robin_unregister_active_run(
            run_tmp.run_id, record_ended=False
        )
        assert guard._get_state(_RUG_CRED_ID).ended_run_monos == before_ends

        snap_100 = _m_ve_gemini_common_models._RobinUsageSnapshot(
            current_usage=_m_ve_gemini_common_models._RobinUsageWindow(
                bucket_id=1,
                ratio=1.0,
                reset_at_epoch=float(_RUG_EPOCH + 3600),
                remaining=0,
                total=100,
                label="current_usage",
            )
        )
        guard._apply_snapshot(
            _RUG_CRED_ID,
            snap_100,
            query_anchor_mono=100.0,
            query_anchor_turn_seq=1,
            done_mono=105.0,
        )
        assert guard._get_state(_RUG_CRED_ID).last_exhausted_cutoff_mono == 103.0
        assert ev_pre.is_set() is False
        assert ev_settle.is_set() is False
        assert ev_post.is_set() is True
        assert "quota" in run_post.usage_abort_reason.lower()

    try:
        asyncio.run(_scenario())
    finally:
        guard.reset()
        _m_ve_gemini_common_models._ROBIN_ACTIVE_RUNS.clear()
        _m_ve_gemini_common_models._ROBIN_ACTIVE_RUNS.update(saved_active)


@selftest("gemini.robin", inline=True)
@_rug_with_clean_usage_env
def test_robin_usage_guard_fallback_non_streaming_and_shutdown() -> None:
    """BUG_REPRO & PRESERVATION: fallback bidirectional re-check, chat_completion 429, and shutdown cleanup."""
    guard = _m_ve_gemini_robin_state._ROBIN_USAGE_GUARD
    guard.reset()

    async def _scenario() -> None:
        client, spec = _rug_make_usage_client()

        # 1. Credential fallback from A (aborted) to healthy B clears abort event
        ev_a = asyncio.Event()
        ev_a.set()
        run_fb = _m_ve_gemini_robin_projectors._RobinRunState(
            run_id="run_fb_healthy",
            session_key="sk_fb",
            client_session_id="sid_fb",
            principal_id=_RUG_CRED_ID_B,
            opened_mono=50.0,
            usage_account_key=_RUG_CRED_ID,
            usage_abort_event=ev_a,
            usage_abort_reason="stale abort from A",
        )
        client._reconcile_post_open_usage_guard(
            run_fb,
            initial_account_key=_RUG_CRED_ID,
            final_account_key=_RUG_CRED_ID_B,
            opened_mono=50.0,
            is_controlled_turn=True,
        )
        assert ev_a.is_set() is False
        assert run_fb.usage_abort_reason == ""
        assert run_fb.usage_account_key == _RUG_CRED_ID_B

        # 2. Credential fallback from healthy A to safe-zone B sets abort event (zero session leak)
        snap_b_safe = _m_ve_gemini_common_models._RobinUsageSnapshot(
            current_usage=_m_ve_gemini_common_models._RobinUsageWindow(
                bucket_id=1,
                ratio=0.95,
                reset_at_epoch=float(time.time() + 3600),
                label="current_usage",
            )
        )
        guard._apply_snapshot(
            _RUG_CRED_ID_B,
            snap_b_safe,
            query_anchor_mono=10.0,
            query_anchor_turn_seq=1,
            done_mono=10.1,
        )
        ev_b = asyncio.Event()
        run_fb_b = _m_ve_gemini_robin_projectors._RobinRunState(
            run_id="run_fb_safe_b",
            session_key="sk_fb_b",
            client_session_id="sid_fb_b",
            principal_id=_RUG_CRED_ID_B,
            opened_mono=60.0,
            usage_account_key=_RUG_CRED_ID,
            usage_abort_event=ev_b,
        )
        client._reconcile_post_open_usage_guard(
            run_fb_b,
            initial_account_key=_RUG_CRED_ID,
            final_account_key=_RUG_CRED_ID_B,
            opened_mono=60.0,
            is_controlled_turn=True,
        )
        assert ev_b.is_set() is True
        assert "quota" in run_fb_b.usage_abort_reason.lower()

        # 3. chat_completion maps robin_usage_limit_exhausted SSE error to HTTP 429
        async def _fake_chat_stream(
            s: _m_ve_gemini_common_models.GeminiModelSpec,
            p: dict[str, object],
            msgs: list[object],
            *,
            request: object = None,
        ) -> tuple[object, object]:
            _ = (s, p, msgs, request)

            async def _gen() -> object:
                err_ev = {
                    "error": {
                        "message": "Usage limit reached",
                        "type": "gemini_upstream_error",
                        "code": "robin_usage_limit_exhausted",
                    }
                }
                yield f"data: {json.dumps(err_ev)}\n\n".encode("utf-8")
                yield b"data: [DONE]\n\n"

            return _gen(), None

        client.__dict__["chat_stream"] = _fake_chat_stream
        resp_429 = await client.chat_completion(spec, {}, [])
        assert resp_429.status_code == 429

        # 4. Shutdown cleanly cancels in-flight usage query with CancelledError propagated
        cancelled_seen = False
        started_ev = asyncio.Event()

        async def _blocking_fetch() -> (
            _m_ve_gemini_common_models._RobinUsageSnapshot | None
        ):
            nonlocal cancelled_seen
            started_ev.set()
            try:
                await asyncio.sleep(30.0)
            except asyncio.CancelledError:
                cancelled_seen = True
                raise
            return None

        guard.reset()
        guard.record_turn_opened(_RUG_CRED_ID)
        t_bg = guard.maybe_trigger_query(_RUG_CRED_ID, _blocking_fetch)
        assert t_bg is not None
        await started_ev.wait()
        await _m_ve_gemini_robin_state._robin_shutdown_close_all_async()
        assert t_bg.done() is True
        assert cancelled_seen is True

    import warnings

    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always", ResourceWarning)
        try:
            asyncio.run(_scenario())
        finally:
            guard.reset()
    res_warns = [w for w in caught if issubclass(w.category, ResourceWarning)]
    assert not res_warns, f"unexpected ResourceWarning(s): {res_warns!r}"


def _rug_build_pq_frame(
    *,
    answer: str,
    completed: int = 2,
    conversation_id: str = "c_riug_01",
    request_id: str = "r_riug_01",
    response_id: str = "rc_riug_01",
) -> bytes:
    _pb_b = _m_ve_gemini_common_protobuf._pb_bytes_field
    _pb_v = _m_ve_gemini_common_protobuf._pb_varint_field
    cand = _pb_b(1, response_id) + _pb_b(2, _pb_b(1, answer)) + _pb_v(19, completed)
    ids = _pb_b(1, conversation_id) + _pb_b(2, request_id)
    inner = _pb_b(1, cand) + _pb_b(2, ids)
    return _pb_b(1003, _pb_b(1, inner))


@selftest("gemini.robin", inline=True)
@_rug_with_clean_usage_env
def test_robin_usage_guard_poll_coalesce_and_cleanup_abort() -> None:
    """BUG_REPRO: _poll_robin_mux_event, _handle_mux_pq_event coalesce, and _cleanup_robin_attempt abort path."""
    guard = _m_ve_gemini_robin_state._ROBIN_USAGE_GUARD
    guard.reset()
    orig_abort_fn = _ve_get_global("_robin_send_abort_generation")
    orig_dbg_fn = _ve_get_global("_gemini_debug_log_event")
    orig_resolve_rc = _ve_get_global("_robin_resolve_response_id_via_list_turns")
    abort_calls: list[tuple[str, str]] = []
    dbg_events: list[tuple[str, dict[str, object]]] = []

    async def _fake_send_abort(
        session: object,
        access_token: str,
        conv_id: str,
        req_id: str,
        *,
        device_id: str = "",
        server_token: str = "",
        run: object = None,
        timeout_s: float | None = None,
    ) -> bool:
        _ = (session, access_token, device_id, server_token, run, timeout_s)
        abort_calls.append((conv_id, req_id))
        return True

    async def _fake_resolve_rc(*_a: object, **_kw: object) -> str:
        return ""

    def _fake_dbg(
        session_id: str, event_name: str, payload: dict[str, object] | None = None
    ) -> None:
        _ = session_id
        dbg_events.append((event_name, dict(payload or {})))

    async def _scenario() -> None:
        client, spec = _rug_make_usage_client()
        abort_ev = asyncio.Event()
        run = _m_ve_gemini_robin_projectors._RobinRunState(
            run_id="run_riug_poll_01",
            session_key="sk_riug_poll_01",
            client_session_id="sid_riug_poll_01",
            principal_id=_RUG_CRED_ID,
            conversation_id="c_riug_poll_01",
            request_id="r_riug_poll_01",
            opened_mono=time.monotonic(),
            usage_account_key=_RUG_CRED_ID,
            usage_abort_event=abort_ev,
        )
        decoder = _m_ve_gemini_robin_stream_decoder._RobinStreamDecoder(
            "chatcmpl-riug-poll", 1700000000, spec.public_id, run=run
        )
        mux_q: asyncio.Queue[tuple[str, object]] = asyncio.Queue()

        class _FakeSess:
            closed = False

            async def close(self) -> None:
                self.closed = True

        class _FakeResp:
            keep_open = True
            released = False

            def release(self) -> None:
                self.released = True

        cancel_reasons: list[str] = []
        actor = _m_ve_gemini_robin_actor._RobinRunActor(
            session_id="sid_riug_poll_01",
            session_key="sk_riug_poll_01",
            boot_key="bk_riug_poll_01",
            full_key="fk_riug_poll_01",
            http_session=cast(aiohttp.ClientSession, _FakeSess()),
            response=_FakeResp(),
            iterator=None,
            decoder=decoder,
            run=run,
            conversation_id="c_riug_poll_01",
            request_id="r_riug_poll_01",
            response_id="",
            op_id="",
            mux_queue=mux_q,
            credential_id=_RUG_CRED_ID,
            access_token="tok_selftest_usage_01",
            server_token="",
            device_id="dev_riug_01",
        )

        def _spy_relay_cancel(reason: str) -> None:
            cancel_reasons.append(reason)

        actor.__dict__["_relay_cancel_pending"] = _spy_relay_cancel
        loop_state = _m_ve_gemini_robin_client.GeminiHTTPClient._StreamLoopState(
            spec=spec,
            base_payload={"_ve_session_id": "sid_riug_poll_01"},
            messages=[{"role": "user", "content": "hi"}],
            request=None,
            session_key="sk_riug_poll_01",
            boot_key="bk_riug_poll_01",
            full_key="fk_riug_poll_01",
            active_principal=_RUG_CRED_ID,
            prompt_context="",
            tail_human_user_texts=[],
            tail_human_attachments=[],
            dsh_sandbox_mode="workspace-write",
            dsh_approval_policy="ask",
            robin_tools=None,
            has_robin_tools=False,
            is_auxiliary_req=False,
            is_compaction_req=False,
            mid_turn_compacted=False,
            completion_id="chatcmpl-riug-poll",
            created_ts=1700000000,
            run_sys_and_tools_tok=0,
            poll_wait_timeout=5.0,
            idle_reminder_interval=30.0,
            pre_identity_timeout=30.0,
            attempt_started_monotonic=time.monotonic(),
            last_sse_yield_monotonic=time.monotonic(),
            last_visible_progress_monotonic=time.monotonic(),
        )
        attempt = _m_ve_gemini_robin_state._RobinAttemptContext(
            attempt_index=0,
            actor=actor,
            decoder=decoder,
            run=run,
            session_id="sid_riug_poll_01",
            session_key="sk_riug_poll_01",
            boot_key="bk_riug_poll_01",
            full_key="fk_riug_poll_01",
        )

        # 1. _poll_robin_mux_event live abort while waiting on mux_q.get()
        async def _trigger_abort() -> None:
            await asyncio.sleep(0.02)
            run.usage_abort_reason = "Robin usage quota exhausted (100%); aborting."
            abort_ev.set()

        trig_t = asyncio.create_task(_trigger_abort())
        polled_chunks: list[bytes] = []
        async for raw_c in client._poll_robin_mux_event(loop_state, attempt):
            polled_chunks.append(raw_c)
        await trig_t
        assert loop_state.event_loop_break is True
        assert attempt.upstream_failed is False
        assert polled_chunks.count(b"data: [DONE]\n\n") == 1
        joined_poll = b"".join(polled_chunks).decode("utf-8")
        assert "robin_usage_limit_exhausted" in joined_poll
        assert "quota" in joined_poll.lower()

        # 1b. _poll_robin_mux_event maps fallback safe-zone reason to robin_usage_limit_safe_zone
        loop_state.event_loop_break = False
        run.usage_abort_reason = "Robin usage quota reached safe zone (95.0%)."
        safe_poll_chunks: list[bytes] = []
        async for raw_c in client._poll_robin_mux_event(loop_state, attempt):
            safe_poll_chunks.append(raw_c)
        assert loop_state.event_loop_break is True
        assert safe_poll_chunks.count(b"data: [DONE]\n\n") == 1
        safe_err_obj = json.loads(
            safe_poll_chunks[0].decode("utf-8").removeprefix("data: ").strip()
        )
        assert safe_err_obj["error"]["code"] == "robin_usage_limit_safe_zone"
        run.usage_abort_reason = "Robin usage quota exhausted (100%); aborting."

        # 2. _cleanup_robin_attempt emits usage_limit_exhausted and sends AbortGeneration
        _m_ve_gemini_robin_state._robin_register_active_run(run)
        await client._cleanup_robin_attempt(loop_state, attempt)
        assert cancel_reasons and "quota" in cancel_reasons[0].lower()
        assert abort_calls == [("c_riug_poll_01", "r_riug_poll_01")]
        cleanup_evts = [p for n, p in dbg_events if n == "robin_abort_cleanup"]
        assert (
            cleanup_evts and cleanup_evts[-1].get("trigger") == "usage_limit_exhausted"
        )

        # 3. _handle_mux_pq_event coalesce breaks on usage_abort_event without clobbering decoder.is_completed
        ev_coal = asyncio.Event()
        ev_coal.set()
        run_c = _m_ve_gemini_robin_projectors._RobinRunState(
            run_id="run_riug_coal_01",
            session_key="sk_riug_coal_01",
            client_session_id="sid_riug_coal_01",
            principal_id=_RUG_CRED_ID,
            opened_mono=time.monotonic(),
            usage_account_key=_RUG_CRED_ID,
            usage_abort_event=ev_coal,
        )
        dec_c = _m_ve_gemini_robin_stream_decoder._RobinStreamDecoder(
            "chatcmpl-riug-coal", 1700000000, spec.public_id, run=run_c
        )
        act_c = _m_ve_gemini_robin_actor._RobinRunActor(
            session_id="sid_riug_coal_01",
            session_key="sk_riug_coal_01",
            boot_key="bk_riug_coal_01",
            full_key="fk_riug_coal_01",
            http_session=cast(aiohttp.ClientSession, _FakeSess()),
            response=_FakeResp(),
            iterator=None,
            decoder=dec_c,
            run=run_c,
            conversation_id="",
            request_id="",
            response_id="",
            op_id="",
            mux_queue=asyncio.Queue(),
            credential_id=_RUG_CRED_ID,
            access_token="tok_selftest_usage_01",
        )
        att_c = _m_ve_gemini_robin_state._RobinAttemptContext(
            attempt_index=0,
            actor=act_c,
            decoder=dec_c,
            run=run_c,
            session_id="sid_riug_coal_01",
            session_key="sk_riug_coal_01",
            boot_key="bk_riug_coal_01",
            full_key="fk_riug_coal_01",
        )
        frame_done = _m_ve_gemini_common_protobuf._robin_pack_grpc_frames(
            [
                _rug_build_pq_frame(answer="Final answer.", completed=2),
                _m_ve_gemini_common_protobuf._pb_bytes_field(
                    1006, _m_ve_gemini_common_protobuf._pb_varint_field(1, 1)
                ),
            ]
        )
        async for _c in client._handle_mux_pq_event(loop_state, att_c, frame_done):
            pass
        assert dec_c.is_completed is True

    _ve_patch_global("_robin_send_abort_generation", _fake_send_abort)
    _ve_patch_global("_gemini_debug_log_event", _fake_dbg)
    _ve_patch_global("_robin_resolve_response_id_via_list_turns", _fake_resolve_rc)
    try:
        asyncio.run(_scenario())
    finally:
        _ve_patch_global("_robin_send_abort_generation", orig_abort_fn)
        _ve_patch_global("_gemini_debug_log_event", orig_dbg_fn)
        _ve_patch_global("_robin_resolve_response_id_via_list_turns", orig_resolve_rc)
        guard.reset()


@selftest("gemini.robin", inline=True)
@_rug_with_clean_usage_env
def test_robin_usage_guard_retry_preserves_anchor_and_record_ended() -> None:
    """BUG_REPRO: retry 1-2 fail -> retry 3 100% keeps original query_anchor_mono; unregister(record_ended=True) writes ended_run_monos."""
    guard = _m_ve_gemini_robin_state._ROBIN_USAGE_GUARD
    guard.reset()
    orig_delay = _m_ve_core_config._ROBIN_USAGE_RETRY_BASE_DELAY_S
    _m_ve_core_config._ROBIN_USAGE_RETRY_BASE_DELAY_S = 0.01

    async def _scenario() -> None:
        attempts = 0
        attempt3_start_mono = 0.0

        async def _flaky_then_100() -> (
            _m_ve_gemini_common_models._RobinUsageSnapshot | None
        ):
            nonlocal attempts, attempt3_start_mono
            attempts += 1
            if attempts < 3:
                return None
            attempt3_start_mono = time.monotonic()
            return _m_ve_gemini_common_models._RobinUsageSnapshot(
                current_usage=_m_ve_gemini_common_models._RobinUsageWindow(
                    bucket_id=1,
                    ratio=1.0,
                    reset_at_epoch=float(time.time() + 3600),
                    remaining=0,
                    total=100,
                    label="current_usage",
                )
            )

        guard.record_turn_opened(_RUG_CRED_ID)
        t_before = time.monotonic()
        task = guard.maybe_trigger_query(_RUG_CRED_ID, _flaky_then_100)
        t_after_spawn = time.monotonic()
        assert task is not None
        await task
        assert attempts == 3
        cutoff = guard._get_state(_RUG_CRED_ID).last_exhausted_cutoff_mono
        assert cutoff is not None
        assert t_before <= cutoff <= t_after_spawn
        assert cutoff < attempt3_start_mono

        # Direct verification: _robin_unregister_active_run(..., record_ended=True) writes ended_run_monos via usage_account_key
        run_end = _m_ve_gemini_robin_projectors._RobinRunState(
            run_id="run_riug_rec_end",
            session_key="sk_rec_end",
            client_session_id="sid_rec_end",
            principal_id="other_principal",
            usage_account_key=_RUG_CRED_ID_B,
        )
        _m_ve_gemini_robin_state._robin_register_active_run(run_end)
        assert guard._get_state(_RUG_CRED_ID_B).ended_run_monos == []
        _m_ve_gemini_robin_state._robin_unregister_active_run(
            run_end.run_id, record_ended=True
        )
        assert len(guard._get_state(_RUG_CRED_ID_B).ended_run_monos) == 1

    try:
        asyncio.run(_scenario())
    finally:
        _m_ve_core_config._ROBIN_USAGE_RETRY_BASE_DELAY_S = orig_delay
        guard.reset()


@selftest("gemini.robin", inline=True)
@_rug_with_clean_usage_env
def test_robin_usage_guard_nonblocking_slow_fetch_and_aux_exempt() -> None:
    """PRESERVATION: slow _fetch_usage_info never blocks chat_stream first chunk; AUX requests are exempt from safe-zone and 100% abort."""
    guard = _m_ve_gemini_robin_state._ROBIN_USAGE_GUARD
    guard.reset()

    async def _scenario() -> None:
        client, spec = _rug_make_usage_client()
        release_fetch = asyncio.Event()
        fetch_started = asyncio.Event()

        async def _slow_fetch(
            account_key: str,
        ) -> _m_ve_gemini_common_models._RobinUsageSnapshot | None:
            _ = account_key
            fetch_started.set()
            await release_fetch.wait()
            return _m_ve_gemini_common_models._RobinUsageSnapshot(
                current_usage=_m_ve_gemini_common_models._RobinUsageWindow(
                    bucket_id=1, ratio=0.10, label="current_usage"
                )
            )

        class _FakeSess:
            closed = False

            async def close(self) -> None:
                self.closed = True

        class _FakeResp:
            keep_open = True
            released = False

            def release(self) -> None:
                self.released = True

        def _make_opened_stream(
            answer: str,
        ) -> _m_ve_gemini_robin_actor._GeminiOpenedStream:
            packed = _m_ve_gemini_common_protobuf._robin_pack_grpc_frames(
                [
                    _rug_build_pq_frame(answer=answer, completed=2),
                    _m_ve_gemini_common_protobuf._pb_bytes_field(
                        1006, _m_ve_gemini_common_protobuf._pb_varint_field(1, 1)
                    ),
                ]
            )

            async def _iter_chunks() -> object:
                yield packed

            return _m_ve_gemini_robin_actor._GeminiOpenedStream(
                session=cast(aiohttp.ClientSession, _FakeSess()),
                response=_FakeResp(),
                backend=_m_ve_gemini_robin_client.GEMINI_BACKEND_ROBIN,
                prefetched_chunks=[],
                iterator=_iter_chunks(),
                credential_id=_RUG_CRED_ID,
                access_token="tok_selftest_usage_01",
            )

        async def _fake_open(
            s: _m_ve_gemini_common_models.GeminiModelSpec,
            p: dict[str, object],
        ) -> tuple[object, object]:
            _ = (s, p)
            return _make_opened_stream("Fast first chunk!"), None

        client.__dict__["_fetch_usage_info"] = _slow_fetch
        client.__dict__["_open_stream"] = _fake_open

        t0 = time.monotonic()
        gen, err_resp = await client.chat_stream(
            spec,
            {
                "_ve_session_id": "sess_riug_nonblock_01",
                "_ve_query_text": "hello",
                "_ve_robin_connected_folders": ["/w/workspace"],
            },
            [{"role": "user", "content": "hello"}],
        )
        assert err_resp is None and gen is not None
        chunks: list[bytes] = []
        async for raw_c in gen:
            chunks.append(raw_c)
        elapsed = time.monotonic() - t0
        assert elapsed < 1.0
        assert b"Fast first chunk!" in b"".join(chunks)
        assert fetch_started.is_set() is True
        release_fetch.set()
        await guard.aclose()

        # AUX_COMPACTION (is_auxiliary_req=True) bypasses >=90% safe zone AND has opened_mono=0.0, usage_abort_event=None
        snap_100 = _m_ve_gemini_common_models._RobinUsageSnapshot(
            current_usage=_m_ve_gemini_common_models._RobinUsageWindow(
                bucket_id=1,
                ratio=1.0,
                reset_at_epoch=float(time.time() + 3600),
                remaining=0,
                total=100,
                label="current_usage",
            )
        )
        guard._apply_snapshot(
            _RUG_CRED_ID,
            snap_100,
            query_anchor_mono=time.monotonic() - 10.0,
            query_anchor_turn_seq=1,
            done_mono=time.monotonic() - 9.9,
        )
        aux_opened_runs: list[_m_ve_gemini_robin_projectors._RobinRunState] = []

        async def _fake_open_aux(
            s: _m_ve_gemini_common_models.GeminiModelSpec,
            p: dict[str, object],
        ) -> tuple[object, object]:
            _ = (s, p)
            opened_aux = _make_opened_stream("Compaction summary ok")
            return opened_aux, None

        client.__dict__["_open_stream"] = _fake_open_aux
        orig_reg = _ve_get_global("_robin_register_active_run")

        def _spy_reg(run_obj: _m_ve_gemini_robin_projectors._RobinRunState) -> None:
            aux_opened_runs.append(run_obj)
            orig_reg(run_obj)

        _ve_patch_global("_robin_register_active_run", _spy_reg)
        try:
            comp_msgs: list[dict[str, object]] = [
                {
                    "role": "system",
                    "content": "You are now acting as a compaction engine. Summarize the conversation into <compacted-summary>.",
                },
                {"role": "user", "content": "Please compact the conversation history."},
            ]
            gen_aux, err_aux = await client.chat_stream(
                spec,
                {
                    "_ve_session_id": "sess_riug_aux_01",
                    "_ve_query_text": "Please compact",
                    "_ve_robin_connected_folders": ["/w/workspace"],
                },
                comp_msgs,
            )
            assert err_aux is None and gen_aux is not None
            aux_chunks: list[bytes] = []
            async for raw_c in gen_aux:
                aux_chunks.append(raw_c)
            assert b"Compaction summary ok" in b"".join(aux_chunks)
            assert aux_opened_runs
            assert aux_opened_runs[-1].opened_mono == 0.0
            assert aux_opened_runs[-1].usage_abort_event is None
        finally:
            _ve_patch_global("_robin_register_active_run", orig_reg)

    try:
        asyncio.run(_scenario())
    finally:
        guard.reset()


@selftest("gemini.robin", inline=True)
@_rug_with_clean_usage_env
def test_robin_usage_guard_parked_actor_and_chained_followup_safe_zone() -> None:
    """BUG_REPRO: parked actor pre-check skips submit_tool_results with 429; chained followup safe-zone emits single [DONE]."""
    guard = _m_ve_gemini_robin_state._ROBIN_USAGE_GUARD
    guard.reset()

    async def _scenario() -> None:
        client, spec = _rug_make_usage_client()

        class _FakeSess:
            closed = False

            async def close(self) -> None:
                self.closed = True

        class _FakeResp:
            keep_open = True
            released = False

            def release(self) -> None:
                self.released = True

        # 1. Parked actor with usage_abort_event.set() returns 429 before submit_tool_results
        abort_ev = asyncio.Event()
        abort_ev.set()
        run_parked = _m_ve_gemini_robin_projectors._RobinRunState(
            run_id="run_riug_parked_01",
            session_key="sess_riug_parked_01",
            client_session_id="sess_riug_parked_01",
            principal_id=_RUG_CRED_ID,
            opened_mono=10.0,
            usage_account_key=_RUG_CRED_ID,
            usage_abort_event=abort_ev,
            usage_abort_reason="Robin usage quota exhausted (100%); aborting parked turn.",
        )
        dec_parked = _m_ve_gemini_robin_stream_decoder._RobinStreamDecoder(
            "chatcmpl-riug-parked", 1700000000, spec.public_id, run=run_parked
        )
        dec_parked.pending_tool_calls.append(
            {"id": "call_parked_01", "name": "read", "arguments": "{}"}
        )
        actor_parked = _m_ve_gemini_robin_actor._RobinRunActor(
            session_id="sess_riug_parked_01",
            session_key="sess_riug_parked_01",
            boot_key="sess_riug_parked_01",
            full_key="",
            http_session=cast(aiohttp.ClientSession, _FakeSess()),
            response=_FakeResp(),
            iterator=None,
            decoder=dec_parked,
            run=run_parked,
            conversation_id="c_parked_01",
            request_id="r_parked_01",
            response_id="",
            op_id="",
            mux_queue=asyncio.Queue(),
            credential_id=_RUG_CRED_ID,
            access_token="tok_selftest_usage_01",
        )
        actor_parked.pending_tool_calls.append(
            {"id": "call_parked_01", "name": "read", "arguments": "{}"}
        )
        submit_calls = 0

        async def _forbid_submit(*_a: object, **_kw: object) -> str:
            nonlocal submit_calls
            submit_calls += 1
            return "ok"

        actor_parked.__dict__["submit_tool_results"] = _forbid_submit
        _m_ve_gemini_robin_state._robin_park_stream("sess_riug_parked_01", actor_parked)
        release_calls: list[bool] = []
        orig_release = _ve_get_global("_robin_release_parked_stream_sync")

        def _spy_release(
            item: object,
            *,
            abort_remote: bool = False,
            restore_parent_continuation: bool = False,
            interrupted_turn_anchors: object = None,
        ) -> None:
            release_calls.append(bool(abort_remote))
            orig_release(
                item,
                abort_remote=abort_remote,
                restore_parent_continuation=restore_parent_continuation,
                interrupted_turn_anchors=interrupted_turn_anchors,
            )

        _ve_patch_global("_robin_release_parked_stream_sync", _spy_release)
        try:
            cont_msgs: list[dict[str, object]] = [
                {"role": "user", "content": "Read file"},
                {
                    "role": "assistant",
                    "tool_calls": [
                        {
                            "id": "call_parked_01",
                            "type": "function",
                            "function": {"name": "read", "arguments": "{}"},
                        }
                    ],
                },
                {
                    "role": "tool",
                    "tool_call_id": "call_parked_01",
                    "name": "read",
                    "content": "file content",
                },
            ]
            gen_p, err_p = await client.chat_stream(
                spec,
                {
                    "_ve_session_id": "sess_riug_parked_01",
                    "_ve_session_key": "sess_riug_parked_01",
                    "_ve_boot_key": "sess_riug_parked_01",
                    "_ve_robin_connected_folders": ["/w/workspace"],
                },
                cont_msgs,
            )
            assert gen_p is None and err_p is not None
            assert err_p.status_code == 429
            body_p = bytes(getattr(err_p, "body", b"")).decode("utf-8")
            assert "robin_usage_limit_exhausted" in body_p
            assert "quota" in body_p.lower()
            assert submit_calls == 0
            assert release_calls == [True]
        finally:
            _ve_patch_global("_robin_release_parked_stream_sync", orig_release)

        # 2. Chained followup safe-zone yields error + single [DONE] and sets outcome_break=True
        snap_safe = _m_ve_gemini_common_models._RobinUsageSnapshot(
            current_usage=_m_ve_gemini_common_models._RobinUsageWindow(
                bucket_id=1,
                ratio=0.95,
                reset_at_epoch=float(time.time() + 3600),
                label="current_usage",
            )
        )
        guard._apply_snapshot(
            _RUG_CRED_ID,
            snap_safe,
            query_anchor_mono=1.0,
            query_anchor_turn_seq=1,
            done_mono=1.1,
        )
        run_ch = _m_ve_gemini_robin_projectors._RobinRunState(
            run_id="run_riug_chain_01",
            session_key="sk_chain_01",
            client_session_id="sid_chain_01",
            principal_id=_RUG_CRED_ID,
            conversation_id="c_chain_01",
            request_id="r_chain_01",
            response_id="rc_chain_01",
            pending_chained_followup_texts=["Next question"],
        )
        dec_ch = _m_ve_gemini_robin_stream_decoder._RobinStreamDecoder(
            "chatcmpl-riug-chain", 1700000000, spec.public_id, run=run_ch
        )
        dec_ch.conversation_id = "c_chain_01"
        dec_ch.request_id = "r_chain_01"
        dec_ch.response_id = "rc_chain_01"
        dec_ch.is_completed = True
        act_ch = _m_ve_gemini_robin_actor._RobinRunActor(
            session_id="sid_chain_01",
            session_key="sk_chain_01",
            boot_key="bk_chain_01",
            full_key="fk_chain_01",
            http_session=cast(aiohttp.ClientSession, _FakeSess()),
            response=_FakeResp(),
            iterator=None,
            decoder=dec_ch,
            run=run_ch,
            conversation_id="c_chain_01",
            request_id="r_chain_01",
            response_id="rc_chain_01",
            op_id="",
            mux_queue=asyncio.Queue(),
            credential_id=_RUG_CRED_ID,
            access_token="tok_selftest_usage_01",
        )
        loop_st = _m_ve_gemini_robin_client.GeminiHTTPClient._StreamLoopState(
            spec=spec,
            base_payload={"_ve_session_id": "sid_chain_01"},
            messages=[{"role": "user", "content": "first"}],
            request=None,
            session_key="sk_chain_01",
            boot_key="bk_chain_01",
            full_key="fk_chain_01",
            active_principal=_RUG_CRED_ID,
            prompt_context="",
            tail_human_user_texts=[],
            tail_human_attachments=[],
            dsh_sandbox_mode="workspace-write",
            dsh_approval_policy="ask",
            robin_tools=None,
            has_robin_tools=False,
            is_auxiliary_req=False,
            is_compaction_req=False,
            mid_turn_compacted=False,
            completion_id="chatcmpl-riug-chain",
            created_ts=1700000000,
            run_sys_and_tools_tok=0,
            poll_wait_timeout=1.0,
            idle_reminder_interval=30.0,
            pre_identity_timeout=30.0,
            attempt_started_monotonic=time.monotonic(),
            last_sse_yield_monotonic=time.monotonic(),
            last_visible_progress_monotonic=time.monotonic(),
        )
        att_ch = _m_ve_gemini_robin_state._RobinAttemptContext(
            attempt_index=0,
            actor=act_ch,
            decoder=dec_ch,
            run=run_ch,
            session_id="sid_chain_01",
            session_key="sk_chain_01",
            boot_key="bk_chain_01",
            full_key="fk_chain_01",
            flush_cached_actor_only=True,
        )
        chain_chunks: list[bytes] = []
        async for raw_c in client._try_start_chained_followup(loop_st, att_ch):
            chain_chunks.append(raw_c)
        assert loop_st.outcome_break is True
        assert chain_chunks.count(b"data: [DONE]\n\n") == 1
        joined_ch = b"".join(chain_chunks).decode("utf-8")
        assert "robin_usage_limit_safe_zone" in joined_ch
        assert "quota" in joined_ch.lower()

    try:
        asyncio.run(_scenario())
    finally:
        guard.reset()


@selftest("gemini.robin", inline=True)
@_rug_with_clean_usage_env
def test_robin_fetch_usage_info_wire_contract() -> None:
    """BUG_REPRO: GeminiHTTPClient._fetch_usage_info verifies URL, headers, 25B body, grpc-status, and release()."""
    orig_post = _ve_get_global("_robin_post_http2_grpc")

    async def _scenario() -> None:
        cred = _m_ve_gemini_common_models.GeminiOAuthCredential(
            credential_id=_RUG_CRED_ID,
            access_token="tok_wire_usage_01",
            refresh_token="ref_wire_usage_01",
            auth_method="gemini_app",
        )
        with _m_ve_gemini_robin_client._GEMINI_RUNTIME_TOKEN_LOCK:
            prev_cached = _m_ve_gemini_robin_client._GEMINI_RUNTIME_TOKEN_CACHE.get(
                _RUG_CRED_ID
            )
            _m_ve_gemini_robin_client._GEMINI_RUNTIME_TOKEN_CACHE[_RUG_CRED_ID] = (
                "tok_wire_usage_01",
                time.time() + 3600.0,
                "proj_wire_01",
                "standard-tier",
            )
        try:
            client = _m_ve_gemini_robin_client.GeminiHTTPClient(
                credentials=[cred],
                backend=_m_ve_gemini_robin_client.GEMINI_BACKEND_ROBIN,
            )
            valid_body = _m_ve_gemini_common_protobuf._robin_pack_grpc_frames(
                [
                    _rug_build_usage_bucket_pb(
                        1,
                        ratio=0.35,
                        reset_epoch=_RUG_EPOCH + 3600,
                        remaining=65,
                        total=100,
                    )
                ],
                compress=True,
            )

            class _WireFakeResp:
                def __init__(
                    self,
                    status: int,
                    body: bytes,
                    headers: dict[str, str],
                    trailers: dict[str, str],
                ) -> None:
                    self.status = status
                    self._body = body
                    self.headers = headers
                    self.trailers = trailers
                    self.released = False

                async def read(self) -> bytes:
                    return self._body

                def release(self) -> None:
                    self.released = True

            captured_reqs: list[tuple[str, dict[str, str], bytes]] = []
            responses_queue: list[_WireFakeResp] = [
                _WireFakeResp(200, valid_body, {"grpc-status": "0"}, {}),
                _WireFakeResp(200, valid_body, {"grpc-status": "0"}, {}),
                _WireFakeResp(503, valid_body, {}, {}),
                _WireFakeResp(200, valid_body, {"grpc-status": "7"}, {}),
                _WireFakeResp(200, valid_body, {}, {"grpc-status": "14"}),
            ]
            used_resps: list[_WireFakeResp] = []

            async def _fake_post(
                url: str,
                headers: dict[str, str],
                payload: bytes,
                *,
                end_stream: bool = True,
                timeout_s: float | None = None,
            ) -> _WireFakeResp:
                _ = (end_stream, timeout_s)
                captured_reqs.append((url, dict(headers), bytes(payload)))
                r = responses_queue.pop(0)
                used_resps.append(r)
                return r

            _ve_patch_global("_robin_post_http2_grpc", _fake_post)

            # Case 1: valid 200 + grpc-status 0; user_tier in cache slot 3 must NEVER leak into X-Server-Token
            snap_ok = await client._fetch_usage_info(_RUG_CRED_ID)
            assert snap_ok is not None and snap_ok.current_usage is not None
            assert abs(snap_ok.current_usage.ratio - 0.35) < 1e-5
            url_sent, hdrs_sent, body_sent = captured_reqs[0]
            assert (
                url_sent == _m_ve_gemini_common_models.GEMINI_ROBIN_GET_USAGE_INFO_URL
            )
            assert hdrs_sent.get("Authorization") == "Bearer tok_wire_usage_01"
            assert hdrs_sent.get("Content-Type") == "application/grpc"
            assert hdrs_sent.get("TE") == "trailers"
            assert hdrs_sent.get("grpc-encoding") == "gzip"
            assert "X-Server-Token" not in hdrs_sent
            assert "x-goog-ext-202964622-bin" in hdrs_sent
            assert len(body_sent) == 25
            assert body_sent == _m_ve_gemini_common_protobuf._robin_pack_grpc_frames(
                [b""], compress=True
            )

            # Case 1b: explicit server_token attaches X-Server-Token
            snap_srv = await client._fetch_usage_info(
                _RUG_CRED_ID, server_token="srv_tok_explicit_01"
            )
            assert snap_srv is not None and snap_srv.current_usage is not None
            assert captured_reqs[1][1].get("X-Server-Token") == "srv_tok_explicit_01"

            # Case 1c: non-Robin OAuth credentials are filtered out without sending HTTP/2 requests
            non_robin_cred = _m_ve_gemini_common_models.GeminiOAuthCredential(
                credential_id="cred_selftest_gcp_01",
                access_token="tok_gcp_usage_01",
                refresh_token="ref_gcp_usage_01",
                auth_method="oauth_personal",
            )
            non_robin_client = _m_ve_gemini_robin_client.GeminiHTTPClient(
                credentials=[non_robin_cred],
                backend=_m_ve_gemini_robin_client.GEMINI_BACKEND_AUTO,
            )
            assert non_robin_client._resolve_usage_auth_tokens(
                "cred_selftest_gcp_01"
            ) == ("", "")
            assert (
                await non_robin_client._fetch_usage_info("cred_selftest_gcp_01") is None
            )
            assert len(captured_reqs) == 2

            # Case 2: non-200 -> None
            assert await client._fetch_usage_info(_RUG_CRED_ID) is None
            # Case 3: non-0 grpc-status in headers -> None
            assert await client._fetch_usage_info(_RUG_CRED_ID) is None
            # Case 4: non-0 grpc-status in trailers -> None
            assert await client._fetch_usage_info(_RUG_CRED_ID) is None
            # All responses released
            assert len(used_resps) == 5 and all(r.released for r in used_resps)
        finally:
            with _m_ve_gemini_robin_client._GEMINI_RUNTIME_TOKEN_LOCK:
                if prev_cached is None:
                    _m_ve_gemini_robin_client._GEMINI_RUNTIME_TOKEN_CACHE.pop(
                        _RUG_CRED_ID, None
                    )
                else:
                    _m_ve_gemini_robin_client._GEMINI_RUNTIME_TOKEN_CACHE[
                        _RUG_CRED_ID
                    ] = prev_cached

    try:
        asyncio.run(_scenario())
    finally:
        _ve_patch_global("_robin_post_http2_grpc", orig_post)


@selftest("gemini.robin", inline=True)
@_rug_with_clean_usage_env
def test_robin_usage_guard_reset_concurrent_runner_no_ghost_state() -> None:
    """BUG_REPRO: reset() while _runner is in-flight prevents stale snapshots or retry failures from writing ghost state."""
    guard = _m_ve_gemini_robin_state._RobinUsageGuard()

    async def _scenario() -> None:
        async def _racy_100pct_fetch() -> (
            _m_ve_gemini_common_models._RobinUsageSnapshot | None
        ):
            # Simulate reset() occurring concurrently just before fetch_fn returns snap
            guard.reset()
            return _m_ve_gemini_common_models._RobinUsageSnapshot(
                current_usage=_m_ve_gemini_common_models._RobinUsageWindow(
                    bucket_id=2,
                    ratio=1.0,
                    reset_at_epoch=int(time.time()) + 3600,
                    remaining=0,
                    total=100,
                ),
                fetched_mono=time.monotonic(),
                fetched_epoch=time.time(),
            )

        task = guard.maybe_trigger_query(_RUG_CRED_ID, _racy_100pct_fetch, force=True)
        assert task is not None
        await asyncio.gather(task, return_exceptions=True)
        # Stale runner must NOT write back a ghost account entry or exhausted state
        assert guard._accounts == {}
        allowed, _reason, _needs_refresh = guard.check_new_turn_allowed(
            _RUG_CRED_ID, now_epoch=time.time()
        )
        assert allowed is True

        # Also verify reset() right before returning None stops runner before sleep/retry
        attempt_count = 0

        async def _racy_failing_fetch() -> (
            _m_ve_gemini_common_models._RobinUsageSnapshot | None
        ):
            nonlocal attempt_count
            attempt_count += 1
            guard.reset()
            return None

        task2 = guard.maybe_trigger_query(_RUG_CRED_ID, _racy_failing_fetch, force=True)
        assert task2 is not None
        await asyncio.gather(task2, return_exceptions=True)
        assert attempt_count == 1
        assert guard._accounts == {}

    asyncio.run(_scenario())


@selftest("gemini.robin", inline=True)
@_rug_with_clean_usage_env
def test_robin_usage_guard_coalesce_live_abort_single_done() -> None:
    """BUG_REPRO: usage_abort_event firing mid-coalesce wakes immediately, resets completion flags, and emits exactly 1 error SSE + 1 [DONE]."""
    guard = _m_ve_gemini_robin_state._ROBIN_USAGE_GUARD
    guard.reset()

    async def _scenario() -> None:
        client, spec = _rug_make_usage_client()
        abort_ev = asyncio.Event()
        run = _m_ve_gemini_robin_projectors._RobinRunState(
            run_id="run_rug_coal_01",
            session_key="sk_rug_coal_01",
            client_session_id="sid_rug_coal_01",
            principal_id=_RUG_CRED_ID,
            conversation_id="c_rug_coal_01",
            request_id="r_rug_coal_01",
            opened_mono=time.monotonic(),
            usage_account_key=_RUG_CRED_ID,
            usage_abort_event=abort_ev,
        )
        run.relay_mode = True
        decoder = _m_ve_gemini_robin_stream_decoder._RobinStreamDecoder(
            "chatcmpl-rug-coal", _RUG_EPOCH, spec.public_id, run=run
        )
        decoder.is_completed = True
        decoder.eod = True
        mux_q: asyncio.Queue[tuple[str, object]] = asyncio.Queue()

        class _FakeSess:
            closed = False

            async def close(self) -> None:
                self.closed = True

        class _FakeResp(_m_ve_gemini_robin_client._RobinMuxResponse):
            def __init__(self) -> None:
                self.keep_open = True
                self.released = False

            def release(self) -> None:
                self.released = True

        actor = _m_ve_gemini_robin_actor._RobinRunActor(
            session_id="sid_rug_coal_01",
            session_key="sk_rug_coal_01",
            boot_key="bk_rug_coal_01",
            full_key="fk_rug_coal_01",
            http_session=cast(aiohttp.ClientSession, _FakeSess()),
            response=_FakeResp(),
            iterator=None,
            decoder=decoder,
            run=run,
            conversation_id="c_rug_coal_01",
            request_id="r_rug_coal_01",
            response_id="rc_rug_coal_01",
            op_id="",
            mux_queue=mux_q,
            credential_id=_RUG_CRED_ID,
            access_token="tok_selftest_usage_01",
            server_token="",
            device_id="dev_rug_coal_01",
        )
        loop_state = _m_ve_gemini_robin_client.GeminiHTTPClient._StreamLoopState(
            spec=spec,
            base_payload={"_ve_session_id": "sid_rug_coal_01"},
            messages=[{"role": "user", "content": "hi"}],
            request=None,
            session_key="sk_rug_coal_01",
            boot_key="bk_rug_coal_01",
            full_key="fk_rug_coal_01",
            active_principal=_RUG_CRED_ID,
            prompt_context="",
            tail_human_user_texts=[],
            tail_human_attachments=[],
            dsh_sandbox_mode="workspace-write",
            dsh_approval_policy="ask",
            robin_tools=None,
            has_robin_tools=False,
            is_auxiliary_req=False,
            is_compaction_req=False,
            mid_turn_compacted=False,
            completion_id="chatcmpl-rug-coal",
            created_ts=_RUG_EPOCH,
            run_sys_and_tools_tok=0,
            poll_wait_timeout=5.0,
            idle_reminder_interval=30.0,
            pre_identity_timeout=30.0,
            attempt_started_monotonic=time.monotonic(),
        )
        attempt = _m_ve_gemini_robin_state._RobinAttemptContext(
            attempt_index=0,
            actor=actor,
            decoder=decoder,
            run=run,
            session_id="sid_rug_coal_01",
            session_key="sk_rug_coal_01",
            boot_key="bk_rug_coal_01",
            full_key="fk_rug_coal_01",
            flush_cached_actor_only=False,
            prompt_context="",
            provisional_stored=False,
            normal_completion_or_handoff=True,
        )

        async def _noop_ert(_conv_id: str) -> None:
            return None

        actor.__dict__["ensure_ert_and_presence"] = _noop_ert

        # Fire usage_abort_event shortly after _handle_mux_pq_event enters coalesce wait
        async def _trigger_abort() -> None:
            await asyncio.sleep(0.01)
            run.usage_abort_reason = (
                "Robin usage quota exhausted (100%); aborting newly opened turn."
            )
            abort_ev.set()

        trigger_task = asyncio.create_task(_trigger_abort())
        try:
            t_start = time.monotonic()
            coal_chunks: list[bytes] = []
            async for chunk in client._handle_mux_ert_chunks(loop_state, attempt, []):
                coal_chunks.append(chunk)
            elapsed_coal = time.monotonic() - t_start
            await trigger_task
            assert abort_ev.is_set()
            assert elapsed_coal < 0.15
            # Must NOT mark normal_completion_or_handoff or upstream_failed or event_loop_break
            assert attempt.normal_completion_or_handoff is False
            assert attempt.upstream_failed is False
            assert loop_state.event_loop_break is False
            assert not any(b"[DONE]" in c for c in coal_chunks)

            # Outer _poll_robin_mux_event is the single exit emitting 1 error SSE + 1 [DONE]
            poll_chunks: list[bytes] = []
            async for chunk in client._poll_robin_mux_event(loop_state, attempt):
                poll_chunks.append(chunk)
            assert loop_state.event_loop_break is True
            done_count = sum(1 for c in poll_chunks if c == b"data: [DONE]\n\n")
            assert done_count == 1
            err_chunks = [c for c in poll_chunks if b"robin_usage_limit_exhausted" in c]
            assert len(err_chunks) == 1
        finally:
            if not trigger_task.done():
                trigger_task.cancel()

    try:
        asyncio.run(_scenario())
    finally:
        guard.reset()


@selftest("gemini.robin", inline=True)
@_rug_with_clean_usage_env
def test_robin_usage_guard_action_card_fallback_reconciliation() -> None:
    """BUG_REPRO: Action Card retry reconciles fallback account with UsageGuard, cleans up blocked streams, and isolates new runs."""
    guard = _m_ve_gemini_robin_state._ROBIN_USAGE_GUARD
    guard.reset()

    class _FakeCardSess:
        def __init__(self) -> None:
            self.closed = False

        async def close(self) -> None:
            self.closed = True

    class _FakeCardResp:
        def __init__(self) -> None:
            self.keep_open = True
            self.released = False

        def release(self) -> None:
            self.released = True

    async def _scenario() -> None:
        # Case A: Fallback account B is in safe zone (95%) -> retry aborts cleanly, releases resources, rolls back, emits single [DONE]
        now_e = time.time()
        guard._apply_snapshot(
            _RUG_CRED_ID_B,
            _m_ve_gemini_common_models._RobinUsageSnapshot(
                current_usage=_m_ve_gemini_common_models._RobinUsageWindow(
                    bucket_id=2,
                    ratio=0.95,
                    reset_at_epoch=int(now_e) + 1800,
                    remaining=5,
                    total=100,
                ),
                fetched_mono=time.monotonic(),
                fetched_epoch=now_e,
            ),
            query_anchor_mono=time.monotonic(),
            query_anchor_turn_seq=0,
            done_mono=time.monotonic(),
        )
        client, spec = _rug_make_usage_client(cred_id=_RUG_CRED_ID)
        old_abort_ev = asyncio.Event()
        old_run = _m_ve_gemini_robin_projectors._RobinRunState(
            run_id="run_card_old_a",
            session_key="sk_card_a",
            client_session_id="sid_card_a",
            principal_id=_RUG_CRED_ID,
            conversation_id="c_card_a",
            request_id="r_card_a",
            response_id="rc_card_a",
            opened_mono=time.monotonic(),
            usage_account_key=_RUG_CRED_ID,
            usage_abort_event=old_abort_ev,
        )
        old_dec = _m_ve_gemini_robin_stream_decoder._RobinStreamDecoder(
            "chatcmpl-card-a", _RUG_EPOCH, spec.public_id, run=old_run
        )
        old_dec.conversation_id = "c_card_a"
        old_dec.request_id = "r_card_a"
        old_dec.response_id = "rc_card_a"
        old_dec.action_card_clean_text = "Confirm action"
        old_actor = _m_ve_gemini_robin_actor._RobinRunActor(
            session_id="sid_card_a",
            session_key="sk_card_a",
            boot_key="bk_card_a",
            full_key="fk_card_a",
            http_session=cast(aiohttp.ClientSession, _FakeCardSess()),
            response=_FakeCardResp(),
            iterator=None,
            decoder=old_dec,
            run=old_run,
            conversation_id="c_card_a",
            request_id="r_card_a",
            response_id="rc_card_a",
            op_id="",
            mux_queue=asyncio.Queue(),
            credential_id=_RUG_CRED_ID,
            access_token="tok_card_a",
        )
        loop_state = _m_ve_gemini_robin_client.GeminiHTTPClient._StreamLoopState(
            spec=spec,
            base_payload={"_ve_session_id": "sid_card_a", "_ve_query_text": "do it"},
            messages=[{"role": "user", "content": "do it"}],
            request=None,
            session_key="sk_card_a",
            boot_key="bk_card_a",
            full_key="fk_card_a",
            active_principal=_RUG_CRED_ID,
            prompt_context="",
            tail_human_user_texts=[],
            tail_human_attachments=[],
            dsh_sandbox_mode="workspace-write",
            dsh_approval_policy="ask",
            robin_tools=None,
            has_robin_tools=False,
            is_auxiliary_req=False,
            is_compaction_req=False,
            mid_turn_compacted=False,
            completion_id="chatcmpl-card-a",
            created_ts=_RUG_EPOCH,
            run_sys_and_tools_tok=0,
            poll_wait_timeout=5.0,
            idle_reminder_interval=30.0,
            pre_identity_timeout=30.0,
            attempt_started_monotonic=time.monotonic(),
        )
        attempt = _m_ve_gemini_robin_state._RobinAttemptContext(
            attempt_index=0,
            actor=old_actor,
            decoder=old_dec,
            run=old_run,
            session_id="sid_card_a",
            session_key="sk_card_a",
            boot_key="bk_card_a",
            full_key="fk_card_a",
            flush_cached_actor_only=False,
            prompt_context="",
            provisional_stored=False,
            normal_completion_or_handoff=True,
        )

        new_sess_a = _FakeCardSess()
        new_resp_a = _FakeCardResp()
        new_pump_a: asyncio.Task[None] = asyncio.create_task(asyncio.sleep(10.0))

        async def _fake_open_fallback_blocked(
            _spec: object, _payload: object
        ) -> tuple[_m_ve_gemini_robin_client._GeminiOpenedStream, None]:
            return (
                _m_ve_gemini_robin_client._GeminiOpenedStream(
                    backend=_m_ve_gemini_robin_client.GEMINI_BACKEND_ROBIN,
                    prefetched_chunks=[],
                    session=cast(aiohttp.ClientSession, new_sess_a),
                    response=new_resp_a,
                    iterator=None,
                    ert_response=None,
                    ert_iterator=None,
                    mux_queue=asyncio.Queue(),
                    pq_pump_task=new_pump_a,
                    ert_pump_task=None,
                    presence_task=None,
                    credential_id=_RUG_CRED_ID_B,
                    access_token="tok_card_b",
                    server_token="",
                    device_id="dev_card_b",
                    bard_mode_id="",
                    mode_category=8,
                ),
                None,
            )

        client.__dict__["_open_stream"] = _fake_open_fallback_blocked
        emitted_a: list[bytes] = []
        async for chunk in client._try_action_card_retry_or_exhausted(
            loop_state, attempt
        ):
            emitted_a.append(chunk)
        await asyncio.gather(new_pump_a, return_exceptions=True)
        assert loop_state.outcome_break is True
        assert attempt.normal_completion_or_handoff is False
        assert new_pump_a.cancelled()
        assert new_resp_a.released is True
        assert new_sess_a.closed is True
        assert sum(1 for c in emitted_a if c == b"data: [DONE]\n\n") == 1
        assert any(b"robin_usage_limit_safe_zone" in c for c in emitted_a)

        # Case B: Fallback account B is healthy -> next_run_card gets account B + independent usage_abort_event
        guard.reset()
        old_run_b = _m_ve_gemini_robin_projectors._RobinRunState(
            run_id="run_card_old_b",
            session_key="sk_card_b",
            client_session_id="sid_card_b",
            principal_id=_RUG_CRED_ID,
            conversation_id="c_card_b",
            request_id="r_card_b",
            response_id="rc_card_b",
            opened_mono=time.monotonic(),
            usage_account_key=_RUG_CRED_ID,
            usage_abort_event=asyncio.Event(),
        )
        old_dec_b = _m_ve_gemini_robin_stream_decoder._RobinStreamDecoder(
            "chatcmpl-card-b", _RUG_EPOCH, spec.public_id, run=old_run_b
        )
        old_dec_b.conversation_id = "c_card_b"
        old_dec_b.request_id = "r_card_b"
        old_dec_b.response_id = "rc_card_b"
        old_dec_b.action_card_clean_text = "Confirm action"
        old_actor_b = _m_ve_gemini_robin_actor._RobinRunActor(
            session_id="sid_card_b",
            session_key="sk_card_b",
            boot_key="bk_card_b",
            full_key="fk_card_b",
            http_session=cast(aiohttp.ClientSession, _FakeCardSess()),
            response=_FakeCardResp(),
            iterator=None,
            decoder=old_dec_b,
            run=old_run_b,
            conversation_id="c_card_b",
            request_id="r_card_b",
            response_id="rc_card_b",
            op_id="",
            mux_queue=asyncio.Queue(),
            credential_id=_RUG_CRED_ID,
            access_token="tok_card_a",
        )
        loop_state_b = _m_ve_gemini_robin_client.GeminiHTTPClient._StreamLoopState(
            spec=spec,
            base_payload={"_ve_session_id": "sid_card_b", "_ve_query_text": "do it"},
            messages=[{"role": "user", "content": "do it"}],
            request=None,
            session_key="sk_card_b",
            boot_key="bk_card_b",
            full_key="fk_card_b",
            active_principal=_RUG_CRED_ID,
            prompt_context="",
            tail_human_user_texts=[],
            tail_human_attachments=[],
            dsh_sandbox_mode="workspace-write",
            dsh_approval_policy="ask",
            robin_tools=None,
            has_robin_tools=False,
            is_auxiliary_req=False,
            is_compaction_req=False,
            mid_turn_compacted=False,
            completion_id="chatcmpl-card-b",
            created_ts=_RUG_EPOCH,
            run_sys_and_tools_tok=0,
            poll_wait_timeout=5.0,
            idle_reminder_interval=30.0,
            pre_identity_timeout=30.0,
            attempt_started_monotonic=time.monotonic(),
        )
        attempt_b = _m_ve_gemini_robin_state._RobinAttemptContext(
            attempt_index=0,
            actor=old_actor_b,
            decoder=old_dec_b,
            run=old_run_b,
            session_id="sid_card_b",
            session_key="sk_card_b",
            boot_key="bk_card_b",
            full_key="fk_card_b",
            flush_cached_actor_only=False,
            prompt_context="",
            provisional_stored=False,
            normal_completion_or_handoff=True,
        )

        async def _fake_open_fallback_ok(
            _spec: object, _payload: object
        ) -> tuple[_m_ve_gemini_robin_client._GeminiOpenedStream, None]:
            return (
                _m_ve_gemini_robin_client._GeminiOpenedStream(
                    backend=_m_ve_gemini_robin_client.GEMINI_BACKEND_ROBIN,
                    prefetched_chunks=[],
                    session=cast(aiohttp.ClientSession, _FakeCardSess()),
                    response=_FakeCardResp(),
                    iterator=None,
                    ert_response=None,
                    ert_iterator=None,
                    mux_queue=asyncio.Queue(),
                    pq_pump_task=None,
                    ert_pump_task=None,
                    presence_task=None,
                    credential_id=_RUG_CRED_ID_B,
                    access_token="tok_card_b",
                    server_token="",
                    device_id="dev_card_b",
                    bard_mode_id="",
                    mode_category=8,
                ),
                None,
            )

        client.__dict__["_open_stream"] = _fake_open_fallback_ok
        emitted_b: list[bytes] = []
        async for chunk in client._try_action_card_retry_or_exhausted(
            loop_state_b, attempt_b
        ):
            emitted_b.append(chunk)
        assert emitted_b == []
        assert loop_state_b.next_attempt is not None
        new_run_b = loop_state_b.next_attempt.run
        assert new_run_b is not old_run_b
        assert new_run_b.usage_account_key == _RUG_CRED_ID_B
        assert new_run_b.usage_abort_event is not None
        assert new_run_b.usage_abort_event is not old_run_b.usage_abort_event
        assert guard._get_state(_RUG_CRED_ID_B).opened_turn_seq == 1
        _m_ve_gemini_robin_state._robin_unregister_active_run(
            new_run_b.run_id, record_ended=False
        )

    try:
        asyncio.run(_scenario())
    finally:
        guard.reset()


@selftest("gemini.robin", inline=True)
def test_robin_usage_safe_zone_env_thresholds_and_telemetry() -> None:
    """P5: independent 5h/weekly thresholds, NaN/Inf fallback, low-threshold required_gap_turns, dual-window text, and JSONL telemetry."""
    guard = _m_ve_gemini_robin_state._ROBIN_USAGE_GUARD
    guard.reset()
    try:
        # 1. Independent 5h vs weekly thresholds + invalid NaN/Inf fallback + low-threshold required_gap_turns
        with _rug_isolated_usage_env(
            {
                "GEMINI_ROBIN_USAGE_5H_SAFE_ZONE_RATIO": "0.50",
                "GEMINI_ROBIN_USAGE_WEEKLY_SAFE_ZONE_RATIO": "0.85",
            }
        ):
            assert _m_ve_core_config._robin_usage_5h_safe_zone_ratio() == 0.50
            assert _m_ve_core_config._robin_usage_weekly_safe_zone_ratio() == 0.85
            w_5h = _m_ve_gemini_common_models._RobinUsageWindow(
                bucket_id=1,
                ratio=0.52,
                reset_at_epoch=float(_RUG_EPOCH + 3600),
                label="current_usage",
            )
            w_wk = _m_ve_gemini_common_models._RobinUsageWindow(
                bucket_id=2,
                ratio=0.40,
                reset_at_epoch=float(_RUG_EPOCH + 86400),
                label="weekly_limit",
            )
            assert w_5h.is_safe_zone is True
            assert w_wk.is_safe_zone is False
            snap_low = _m_ve_gemini_common_models._RobinUsageSnapshot(
                current_usage=_m_ve_gemini_common_models._RobinUsageWindow(
                    bucket_id=1, ratio=0.48, label="current_usage"
                ),
                weekly_limit=w_wk,
                fetched_mono=1.0,
                fetched_epoch=float(_RUG_EPOCH),
            )
            guard._apply_snapshot(
                _RUG_CRED_ID,
                snap_low,
                query_anchor_mono=1.0,
                query_anchor_turn_seq=1,
                done_mono=1.1,
            )
            assert guard.required_gap_turns(_RUG_CRED_ID) == 1

            # Weekly-only snapshot (not has_5h) uses weekly threshold for required_gap_turns
            snap_wk_only_gap = _m_ve_gemini_common_models._RobinUsageSnapshot(
                current_usage=None,
                weekly_limit=_m_ve_gemini_common_models._RobinUsageWindow(
                    bucket_id=2, ratio=0.40, label="weekly_limit"
                ),
                fetched_mono=1.2,
                fetched_epoch=float(_RUG_EPOCH),
            )
            guard._apply_snapshot(
                _RUG_CRED_ID,
                snap_wk_only_gap,
                query_anchor_mono=1.2,
                query_anchor_turn_seq=1,
                done_mono=1.3,
            )
            assert guard.required_gap_turns(_RUG_CRED_ID) == 1

        for bad_val in ("NaN", "inf", "-inf", "not_a_float", ""):
            with _rug_isolated_usage_env(
                {
                    "GEMINI_ROBIN_USAGE_5H_SAFE_ZONE_RATIO": bad_val,
                    "GEMINI_ROBIN_USAGE_WEEKLY_SAFE_ZONE_RATIO": bad_val,
                }
            ):
                assert (
                    _m_ve_core_config._robin_usage_5h_safe_zone_ratio()
                    == _m_ve_core_config._ROBIN_USAGE_SAFE_ZONE_RATIO
                )
                assert (
                    _m_ve_core_config._robin_usage_weekly_safe_zone_ratio()
                    == _m_ve_core_config._ROBIN_USAGE_SAFE_ZONE_RATIO
                )

        # 2. Dual-window error message + independent weekly threshold & reset auto-refresh
        with _rug_isolated_usage_env(
            {
                "GEMINI_ROBIN_USAGE_5H_SAFE_ZONE_RATIO": "0.90",
                "GEMINI_ROBIN_USAGE_WEEKLY_SAFE_ZONE_RATIO": "0.95",
            }
        ):
            # Weekly 92% below custom 0.95 threshold + 5h 25% -> allowed
            snap_under_custom_wk = _m_ve_gemini_common_models._RobinUsageSnapshot(
                current_usage=_m_ve_gemini_common_models._RobinUsageWindow(
                    bucket_id=1,
                    ratio=0.25,
                    reset_at_epoch=float(_RUG_EPOCH + 3600),
                    label="current_usage",
                ),
                weekly_limit=_m_ve_gemini_common_models._RobinUsageWindow(
                    bucket_id=2,
                    ratio=0.92,
                    reset_at_epoch=float(_RUG_EPOCH + 86400),
                    label="weekly_limit",
                ),
                fetched_mono=2.0,
                fetched_epoch=float(_RUG_EPOCH),
            )
            assert snap_under_custom_wk.blocking_safe_zone_windows == ()
            assert snap_under_custom_wk.is_safe_zone is False

            # 5h 95% exceeds 0.90 + weekly 92% below 0.95 -> blocked with dual-window text, auto-clears after 5h reset
            snap_5h_hit = _m_ve_gemini_common_models._RobinUsageSnapshot(
                current_usage=_m_ve_gemini_common_models._RobinUsageWindow(
                    bucket_id=1,
                    ratio=0.95,
                    reset_at_epoch=float(_RUG_EPOCH + 1800),
                    label="current_usage",
                ),
                weekly_limit=_m_ve_gemini_common_models._RobinUsageWindow(
                    bucket_id=2,
                    ratio=0.92,
                    reset_at_epoch=float(_RUG_EPOCH + 86400),
                    label="weekly_limit",
                ),
                fetched_mono=2.0,
                fetched_epoch=float(_RUG_EPOCH),
            )
            assert len(snap_5h_hit.blocking_safe_zone_windows) == 1
            assert snap_5h_hit.blocking_safe_zone_windows[0].bucket_id == 1
            guard._apply_snapshot(
                _RUG_CRED_ID,
                snap_5h_hit,
                query_anchor_mono=2.0,
                query_anchor_turn_seq=2,
                done_mono=2.1,
            )
            ok_before, reason_before, refresh_before = guard.check_new_turn_allowed(
                _RUG_CRED_ID, now_epoch=float(_RUG_EPOCH + 100)
            )
            assert ok_before is False
            assert refresh_before is False
            assert "safe zone" in reason_before.lower()
            assert "quota" in reason_before.lower()
            assert "current_usage: 95.0%" in reason_before
            assert "weekly_limit: 92.0%" in reason_before
            assert "resets at" in reason_before

            ok_after, reason_after, refresh_after = guard.check_new_turn_allowed(
                _RUG_CRED_ID, now_epoch=float(_RUG_EPOCH + 1801)
            )
            assert ok_after is True
            assert reason_after == ""
            assert refresh_after is True

            # R7 P2-1: when both 5h and weekly windows exceed thresholds, resets at must show the latest reset time
            snap_both_hit = _m_ve_gemini_common_models._RobinUsageSnapshot(
                current_usage=_m_ve_gemini_common_models._RobinUsageWindow(
                    bucket_id=1,
                    ratio=0.95,
                    reset_at_epoch=float(_RUG_EPOCH + 1800),
                    label="current_usage",
                ),
                weekly_limit=_m_ve_gemini_common_models._RobinUsageWindow(
                    bucket_id=2,
                    ratio=0.96,
                    reset_at_epoch=float(_RUG_EPOCH + 86400),
                    label="weekly_limit",
                ),
                fetched_mono=2.5,
                fetched_epoch=float(_RUG_EPOCH),
            )
            guard._apply_snapshot(
                _RUG_CRED_ID,
                snap_both_hit,
                query_anchor_mono=2.5,
                query_anchor_turn_seq=2,
                done_mono=2.6,
            )
            ok_both, reason_both, refresh_both = guard.check_new_turn_allowed(
                _RUG_CRED_ID, now_epoch=float(_RUG_EPOCH + 100)
            )
            assert ok_both is False
            assert refresh_both is False
            expected_latest_reset = time.strftime(
                "%Y-%m-%dT%H:%M:%SZ", time.gmtime(float(_RUG_EPOCH + 86400))
            )
            assert f"resets at {expected_latest_reset}" in reason_both

        # 3. Real JSONL debug telemetry for snapshot applied & 429 safe-zone block (dual-mode)
        orig_dbg_dir = _ve_get_global("_GEMINI_DEBUG_DIR_PATH")
        orig_log_dbg = os.environ.get("VE_GEMINI_LOG_DEBUG")
        with tempfile.TemporaryDirectory(prefix="ve_rug_telemetry_") as td:
            dbg_path = Path(td)
            _ve_patch_global("_GEMINI_DEBUG_DIR_PATH", dbg_path)
            os.environ["VE_GEMINI_LOG_DEBUG"] = "1"
            try:
                with _rug_isolated_usage_env(
                    {
                        "GEMINI_ROBIN_USAGE_5H_SAFE_ZONE_RATIO": "0.80",
                        "GEMINI_ROBIN_USAGE_WEEKLY_SAFE_ZONE_RATIO": "0.88",
                    }
                ):
                    now_tel = time.time()
                    snap_tel = _m_ve_gemini_common_models._RobinUsageSnapshot(
                        current_usage=_m_ve_gemini_common_models._RobinUsageWindow(
                            bucket_id=1,
                            ratio=0.35,
                            reset_at_epoch=float(now_tel + 3600.0),
                            remaining=65,
                            total=100,
                            label="current_usage",
                        ),
                        weekly_limit=_m_ve_gemini_common_models._RobinUsageWindow(
                            bucket_id=2,
                            ratio=0.91,
                            reset_at_epoch=float(now_tel + 86400.0),
                            remaining=9,
                            total=100,
                            label="weekly_limit",
                        ),
                        fetched_mono=3.0,
                        fetched_epoch=float(now_tel),
                    )
                    guard._apply_snapshot(
                        _RUG_CRED_ID,
                        snap_tel,
                        query_anchor_mono=3.0,
                        query_anchor_turn_seq=3,
                        done_mono=3.1,
                    )
                    client, spec_tel = _rug_make_usage_client()
                    open_called_tel = 0

                    async def _forbid_open_tel(
                        s: _m_ve_gemini_common_models.GeminiModelSpec,
                        p: dict[str, object],
                    ) -> tuple[object, object]:
                        nonlocal open_called_tel
                        _ = (s, p)
                        open_called_tel += 1
                        return None, None

                    client.__dict__["_open_stream"] = _forbid_open_tel

                    async def _invoke_new_turn_429() -> tuple[
                        object | None, object | None
                    ]:
                        return await client.chat_stream(
                            spec_tel,
                            {
                                "_ve_session_id": "sess_rug_tel",
                                "_ve_query_text": "hello telemetry",
                                "_ve_robin_connected_folders": ["/w/workspace"],
                            },
                            [{"role": "user", "content": "hello telemetry"}],
                        )

                    gen_tel, err_tel = asyncio.run(_invoke_new_turn_429())
                    assert gen_tel is None and err_tel is not None
                    assert getattr(err_tel, "status_code", None) == 429
                    raw_tel_body = bytes(getattr(err_tel, "body", b"")).decode("utf-8")
                    assert "robin_usage_limit_safe_zone" in raw_tel_body
                    assert open_called_tel == 0
                    # Verify real JSONL events were persisted on disk
                    events: list[dict[str, object]] = []
                    for jl in sorted(dbg_path.glob("*.jsonl")):
                        for line in jl.read_text(encoding="utf-8").splitlines():
                            line_s = line.strip()
                            if line_s:
                                events.append(
                                    cast(dict[str, object], json.loads(line_s))
                                )
                    snap_evs = [
                        e
                        for e in events
                        if e.get("event") == "robin_usage_snapshot_applied"
                    ]
                    blk_evs = [
                        e
                        for e in events
                        if e.get("event") == "robin_usage_safe_zone_blocked"
                    ]
                    assert len(snap_evs) >= 1, events
                    snap_data = cast(dict[str, object], snap_evs[-1].get("data") or {})
                    assert snap_data.get("safe_zone_5h_ratio") == 0.80
                    assert snap_data.get("safe_zone_weekly_ratio") == 0.88
                    assert snap_data.get("snapshot_in_safe_zone") is True
                    assert snap_data.get("snapshot_exhausted") is False
                    assert len(blk_evs) >= 1, events
                    blk_data = cast(dict[str, object], blk_evs[-1].get("data") or {})
                    assert blk_data.get("site") == "new_turn_entry"
                    assert blk_data.get("code") == "robin_usage_limit_safe_zone"
                    assert blk_data.get("safe_zone_weekly_ratio") == 0.88
            finally:
                if orig_log_dbg is None:
                    os.environ.pop("VE_GEMINI_LOG_DEBUG", None)
                else:
                    os.environ["VE_GEMINI_LOG_DEBUG"] = orig_log_dbg
                _ve_patch_global("_GEMINI_DEBUG_DIR_PATH", orig_dbg_dir)
    finally:
        guard.reset()

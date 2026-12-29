from __future__ import annotations
from Crypto.Cipher import AES
import struct
from ve.core.config import GEMINI_ARGO_KEYSTORE_MAGIC

from collections.abc import Mapping
from typing import (
    Any,
    Iterable,
    Sequence,
)
from h2.exceptions import H2Error
from pathlib import Path
import aiohttp
import asyncio
import base64
import binascii
import h2.connection
import h2.events
import hashlib
import inspect
import json
import math
import os
import random
import re
from dataclasses import replace
import ssl
import subprocess
import sys
import threading
import time
import urllib.parse

import ve.core.config as _m_ve_core_config
import ve.gemini.common.flight_recorder as _m_ve_gemini_common_flight_recorder
import ve.gemini.common.models as _m_ve_gemini_common_models
import ve.gemini.common.protobuf as _m_ve_gemini_common_protobuf
import ve.gemini.common.store as _m_ve_gemini_common_store
import ve.gemini.robin.h2_mux as _m_ve_gemini_robin_h2_mux
import ve.gemini.robin.payload as _m_ve_gemini_robin_payload
from ve.core.config import (
    GEMINI_AGY_CLI_CLIENT_ID,
    GEMINI_AGY_CLI_CLIENT_SECRET,
    GEMINI_AGY_HUB_CLIENT_ID,
    GEMINI_AGY_HUB_CLIENT_SECRET,
    GEMINI_APP_CLIENT_ID,
    GEMINI_APP_CLIENT_SECRET,
    GEMINI_APP_DATA_DIR,
    GEMINI_APP_DIR,
    GEMINI_APP_KEYCHAIN_ACCOUNT,
    GEMINI_APP_KEYCHAIN_SERVICE,
    GEMINI_ARGO_CONTAINER_MAGIC,
    GEMINI_CLI_TOKEN_FILE_PATHS,
    GEMINI_HUB_TOKEN_FILE_PATHS,
    GEMINI_KEYRING_ACCOUNTS,
    GEMINI_KEYRING_SERVICES,
    GEMINI_TOKEN_FILE_PATHS,
    _llm_log,
)


def _robin_h2_mux_cooldown_remaining_s(
    host: str, headers: dict[str, str] | None = None
) -> float:
    """Return remaining failure-backoff cooldown seconds for `(host, Authorization)` on the running loop."""
    try:
        cur_loop = asyncio.get_running_loop()
    except RuntimeError:
        return 0.0
    loop_coords = _m_ve_gemini_robin_h2_mux._ROBIN_HTTP2_DIAL_COORDS.get(cur_loop)
    if not loop_coords:
        return 0.0
    auth_val = (headers or {}).get("Authorization") or ""
    coord = loop_coords.get((host, auth_val))
    if coord is None:
        return 0.0
    return max(0.0, coord.backoff_until_monotonic - time.monotonic())


def _robin_mux_compute_backoff_s(consecutive_failures: int) -> float:
    """Compute bounded exponential backoff with jitter for shared H2 Mux dial failures."""
    base_s = max(0.0, float(_m_ve_core_config._ROBIN_MUX_BACKOFF_BASE_SECONDS))
    max_s = max(base_s, float(_m_ve_core_config._ROBIN_MUX_BACKOFF_MAX_SECONDS))
    jitter = max(
        0.0, min(0.95, float(_m_ve_core_config._ROBIN_MUX_BACKOFF_JITTER_RATIO))
    )
    raw = min(max_s, base_s * (2 ** max(0, int(consecutive_failures) - 1)))
    if jitter > 0.0 and raw > 0.0:
        raw *= 1.0 + random.uniform(-jitter, jitter)
    return max(0.0, min(max_s, raw))


async def _robin_get_http2_mux(
    host: str,
    headers: dict[str, str],
    *,
    avoid_mux: object | None = None,
    timeout_s: float | None = None,
    force_overflow: bool = False,
) -> _m_ve_gemini_robin_h2_mux._RobinHTTP2Mux:
    key = (host, headers.get("Authorization") or "")
    cur_loop = asyncio.get_running_loop()
    mux_lock = _m_ve_gemini_robin_h2_mux._ROBIN_HTTP2_MUX_LOCKS.get(cur_loop)
    if mux_lock is None:
        mux_lock = asyncio.Lock()
        _m_ve_gemini_robin_h2_mux._ROBIN_HTTP2_MUX_LOCKS[cur_loop] = mux_lock
    loop_coords = _m_ve_gemini_robin_h2_mux._ROBIN_HTTP2_DIAL_COORDS.get(cur_loop)
    if loop_coords is None:
        loop_coords = {}
        _m_ve_gemini_robin_h2_mux._ROBIN_HTTP2_DIAL_COORDS[cur_loop] = loop_coords
    coord = loop_coords.get(key)
    if coord is None:
        coord = _m_ve_gemini_robin_h2_mux._RobinMuxDialState()
        loop_coords[key] = coord

    lock_min = max(0.01, float(_m_ve_core_config._ROBIN_MUX_LOCK_WAIT_MIN_SECONDS))
    connect_budget = max(
        lock_min, float(_m_ve_core_config.GEMINI_CONNECT_TIMEOUT_SECONDS)
    )
    eff_dial_timeout = (
        min(connect_budget, max(lock_min, float(timeout_s)))
        if timeout_s is not None
        else connect_budget
    )
    dial_deadline = time.monotonic() + eff_dial_timeout

    async def _dial_raw_h2_connection(
        *, budget_s: float
    ) -> tuple[asyncio.StreamReader, asyncio.StreamWriter, h2.connection.H2Connection]:
        dl = time.monotonic() + max(lock_min, float(budget_s))
        context = ssl.create_default_context()
        context.set_alpn_protocols(["h2"])
        rem = max(lock_min, dl - time.monotonic())
        reader, writer = await asyncio.wait_for(
            asyncio.open_connection(host, 443, ssl=context, server_hostname=host),
            timeout=rem,
        )
        writer_owned = True
        try:
            ssl_object = writer.get_extra_info("ssl_object")
            if ssl_object is None or ssl_object.selected_alpn_protocol() != "h2":
                raise _m_ve_gemini_common_models.GeminiStreamError(
                    "RobinService requires HTTP/2 but ALPN negotiated something else"
                )
            conn = h2.connection.H2Connection()
            conn.initiate_connection()
            outbound = conn.data_to_send()
            if outbound:
                writer.write(outbound)
                rem = max(lock_min, dl - time.monotonic())
                await asyncio.wait_for(writer.drain(), timeout=rem)
            writer_owned = False
            return reader, writer, conn
        finally:
            if writer_owned:
                try:
                    writer.close()
                except Exception:
                    pass

    async def _dial_overflow_mux() -> _m_ve_gemini_robin_h2_mux._RobinHTTP2Mux:
        rem_ov = max(lock_min, dial_deadline - time.monotonic())
        reader, writer, conn = await _dial_raw_h2_connection(budget_s=rem_ov)
        # One-shot unpooled overflow mux: intentionally not registered in
        # _ROBIN_HTTP2_MUXES; keeping pool_key=key lets _release_stream
        # auto-close it once its last stream finishes.
        ov_mux = _m_ve_gemini_robin_h2_mux._RobinHTTP2Mux(
            host, reader, writer, conn, pool_key=key
        )
        if avoid_mux is not None and avoid_mux is not ov_mux:
            enter_draining_fn = getattr(avoid_mux, "enter_draining", None)
            if callable(enter_draining_fn):
                enter_draining_fn()
        return ov_mux

    if force_overflow:
        return await _dial_overflow_mux()

    while True:
        sleep_cooldown_s = 0.0
        overflow_needed = False
        attempt: _m_ve_gemini_robin_h2_mux._RobinMuxDialAttempt | None = None
        async with mux_lock:
            existing = _m_ve_gemini_robin_h2_mux._ROBIN_HTTP2_MUXES.get(key)
            if existing is not None:
                existing_draining = bool(getattr(existing, "draining", False))
                has_cap_fn = getattr(existing, "has_stream_capacity", None)
                existing_has_cap = not callable(has_cap_fn) or bool(has_cap_fn())
                existing_healthy = (
                    existing is not avoid_mux
                    and not existing.closed
                    and not existing_draining
                    and existing._loop is cur_loop
                    and not existing._reader_task.done()
                )
                if existing_healthy and existing_has_cap:
                    return existing
                if existing_healthy and not existing_has_cap:
                    overflow_needed = True
                elif existing._loop is not cur_loop or (
                    (existing.closed or existing._reader_task.done())
                    and not existing.streams
                ):
                    existing.close_nowait()
                    existing = _m_ve_gemini_robin_h2_mux._ROBIN_HTTP2_MUXES.get(key)

            if not overflow_needed:
                inflight = coord.inflight
                if inflight is None or inflight.task.done():
                    cool_rem = coord.backoff_until_monotonic - time.monotonic()
                    if cool_rem > 0.0:
                        sleep_cooldown_s = cool_rem
                    else:
                        displaced_ids: set[int] = set()
                        if existing is not None:
                            displaced_ids.add(id(existing))
                        if avoid_mux is not None:
                            displaced_ids.add(id(avoid_mux))
                        started_mono = time.monotonic()
                        attempt_holder: list[
                            _m_ve_gemini_robin_h2_mux._RobinMuxDialAttempt
                        ] = []

                        async def _do_shared_dial(
                            bound_holder: list[
                                _m_ve_gemini_robin_h2_mux._RobinMuxDialAttempt
                            ] = attempt_holder,
                            bound_displaced: set[int] = displaced_ids,
                        ) -> _m_ve_gemini_robin_h2_mux._RobinHTTP2Mux:
                            writer_ref: asyncio.StreamWriter | None = None
                            pooled = False
                            try:
                                reader, writer, conn = await _dial_raw_h2_connection(
                                    budget_s=connect_budget
                                )
                                writer_ref = writer
                                bound_attempt = (
                                    bound_holder[0] if bound_holder else None
                                )
                                displaced_ref = (
                                    bound_attempt.displaced_mux_ids
                                    if bound_attempt is not None
                                    else bound_displaced
                                )
                                async with mux_lock:
                                    prev = _m_ve_gemini_robin_h2_mux._ROBIN_HTTP2_MUXES.get(
                                        key
                                    )
                                    prev_healthy = (
                                        prev is not None
                                        and id(prev) not in displaced_ref
                                        and not prev.closed
                                        and not bool(getattr(prev, "draining", False))
                                        and prev._loop is cur_loop
                                        and not prev._reader_task.done()
                                    )
                                    if prev_healthy:
                                        assert prev is not None
                                        prev_has_cap_fn = getattr(
                                            prev, "has_stream_capacity", None
                                        )
                                        prev_has_cap = not callable(
                                            prev_has_cap_fn
                                        ) or bool(prev_has_cap_fn())
                                        if prev_has_cap:
                                            if (
                                                bound_attempt is not None
                                                and coord.inflight is bound_attempt
                                            ):
                                                bound_attempt.round_settled = True
                                                coord.consecutive_failures = 0
                                                coord.backoff_until_monotonic = 0.0
                                                coord.inflight = None
                                            return prev
                                    new_mux = _m_ve_gemini_robin_h2_mux._RobinHTTP2Mux(
                                        host, reader, writer, conn, pool_key=key
                                    )
                                    pooled = True
                                    _m_ve_gemini_robin_h2_mux._ROBIN_HTTP2_MUXES[
                                        key
                                    ] = new_mux
                                    if prev is not None and prev is not new_mux:
                                        enter_draining_fn = getattr(
                                            prev, "enter_draining", None
                                        )
                                        if callable(enter_draining_fn):
                                            enter_draining_fn()
                                    if (
                                        bound_attempt is not None
                                        and coord.inflight is bound_attempt
                                    ):
                                        bound_attempt.round_settled = True
                                        coord.consecutive_failures = 0
                                        coord.backoff_until_monotonic = 0.0
                                        coord.inflight = None
                                    return new_mux
                            except asyncio.CancelledError:
                                bound_attempt = (
                                    bound_holder[0] if bound_holder else None
                                )
                                if (
                                    bound_attempt is not None
                                    and coord.inflight is bound_attempt
                                ):
                                    coord.inflight = None
                                raise
                            except BaseException:
                                bound_attempt = (
                                    bound_holder[0] if bound_holder else None
                                )
                                if (
                                    bound_attempt is not None
                                    and coord.inflight is bound_attempt
                                ):
                                    if not bound_attempt.round_settled:
                                        bound_attempt.round_settled = True
                                        coord.consecutive_failures += 1
                                        coord.backoff_until_monotonic = (
                                            time.monotonic()
                                            + _robin_mux_compute_backoff_s(
                                                coord.consecutive_failures
                                            )
                                        )
                                    coord.inflight = None
                                raise
                            finally:
                                if writer_ref is not None and not pooled:
                                    try:
                                        writer_ref.close()
                                    except Exception:
                                        pass

                        new_task = asyncio.create_task(_do_shared_dial())
                        new_attempt = _m_ve_gemini_robin_h2_mux._RobinMuxDialAttempt(
                            task=new_task,
                            dial_started_monotonic=started_mono,
                            displaced_mux_ids=displaced_ids,
                        )
                        attempt_holder.append(new_attempt)

                        def _consume_dial_task(
                            done_task: asyncio.Task[
                                _m_ve_gemini_robin_h2_mux._RobinHTTP2Mux
                            ],
                            bound_attempt: _m_ve_gemini_robin_h2_mux._RobinMuxDialAttempt = new_attempt,
                        ) -> None:
                            if coord.inflight is bound_attempt:
                                coord.inflight = None
                            if done_task.cancelled():
                                return
                            try:
                                exc = done_task.exception()
                            except asyncio.CancelledError:
                                return
                            if exc is not None:
                                return
                            res_mux = done_task.result()
                            if (
                                res_mux.pool_key is not None
                                and not res_mux.closed
                                and not res_mux.streams
                                and _m_ve_gemini_robin_h2_mux._ROBIN_HTTP2_MUXES.get(
                                    res_mux.pool_key
                                )
                                is not res_mux
                            ):
                                res_mux.close_nowait()

                        new_task.add_done_callback(_consume_dial_task)
                        coord.inflight = new_attempt
                        attempt = new_attempt
                else:
                    if avoid_mux is not None:
                        inflight.displaced_mux_ids.add(id(avoid_mux))
                    attempt = inflight

                if attempt is not None:
                    attempt.waiter_count += 1

        if overflow_needed:
            return await _dial_overflow_mux()

        if sleep_cooldown_s > 0.0:
            rem_before_sleep = dial_deadline - time.monotonic()
            if rem_before_sleep <= sleep_cooldown_s + lock_min:
                raise asyncio.TimeoutError(
                    "RobinService HTTP/2 dial in failure backoff"
                )
            await asyncio.sleep(sleep_cooldown_s)
            continue

        assert attempt is not None
        try:
            rem_wait = dial_deadline - time.monotonic()
            if rem_wait <= 0.0:
                raise asyncio.TimeoutError("RobinService HTTP/2 dial timed out")
            mux = await asyncio.wait_for(asyncio.shield(attempt.task), timeout=rem_wait)
        except asyncio.TimeoutError:
            attempt.timed_out_waiters += 1
            raise
        finally:
            attempt.waiter_count = max(0, attempt.waiter_count - 1)
            if attempt.waiter_count == 0:
                was_active_inflight = (
                    coord.inflight is attempt
                ) and not attempt.task.done()
                if was_active_inflight:
                    coord.inflight = None
                    dial_elapsed_s = max(
                        0.0, time.monotonic() - attempt.dial_started_monotonic
                    )
                    min_backoff_elapsed_s = max(lock_min, connect_budget * 0.5)
                    if (
                        attempt.timed_out_waiters > 0
                        and not attempt.round_settled
                        and dial_elapsed_s >= min_backoff_elapsed_s
                    ):
                        attempt.round_settled = True
                        coord.consecutive_failures += 1
                        coord.backoff_until_monotonic = (
                            time.monotonic()
                            + _robin_mux_compute_backoff_s(coord.consecutive_failures)
                        )
                    attempt.task.cancel()
                elif not attempt.task.done():
                    attempt.task.cancel()

        if avoid_mux is not None and avoid_mux is not mux:
            enter_draining_fn = getattr(avoid_mux, "enter_draining", None)
            if callable(enter_draining_fn):
                enter_draining_fn()

        if (
            mux is not avoid_mux
            and not mux.closed
            and not bool(getattr(mux, "draining", False))
        ):
            return mux
        if dial_deadline - time.monotonic() <= 0.0:
            raise asyncio.TimeoutError("RobinService HTTP/2 dial timed out")


async def _robin_post_http2_grpc(
    url: str,
    headers: dict[str, str],
    payload: bytes,
    *,
    end_stream: bool = True,
    mux: _m_ve_gemini_robin_h2_mux._RobinHTTP2Mux | None = None,
    timeout_s: float | None = None,
    avoid_mux: object | None = None,
    err_out: dict[str, object] | None = None,
) -> _m_ve_gemini_robin_h2_mux._RobinHTTP2Response:
    parsed = urllib.parse.urlsplit(url)
    host = parsed.hostname or ""
    path = parsed.path or "/"
    if parsed.query:
        path = f"{path}?{parsed.query}"
    lock_min = max(0.01, float(_m_ve_core_config._ROBIN_MUX_LOCK_WAIT_MIN_SECONDS))
    raw_timeout = (
        _m_ve_core_config._ROBIN_HTTP2_OPEN_TIMEOUT_SECONDS
        if timeout_s is None
        else float(timeout_s)
    )
    eff_timeout = max(lock_min, raw_timeout)
    deadline = time.monotonic() + eff_timeout
    attempted_mux: object | None = None
    owned_muxes: list[object] = []

    def _supports_kwarg(fn: object, name: str) -> bool:
        if not callable(fn):
            return False
        try:
            params = inspect.signature(fn).parameters
        except (TypeError, ValueError):
            return False
        return name in params or any(
            p.kind == inspect.Parameter.VAR_KEYWORD for p in params.values()
        )

    def _close_if_unpooled_empty(candidate: object) -> None:
        pool_key = getattr(candidate, "pool_key", None)
        if (
            pool_key is not None
            and not getattr(candidate, "closed", True)
            and not getattr(candidate, "streams", None)
            and _m_ve_gemini_robin_h2_mux._ROBIN_HTTP2_MUXES.get(pool_key)
            is not candidate
        ):
            close_fn = getattr(candidate, "close_nowait", None)
            if callable(close_fn):
                close_fn()

    async def _acquire_mux(
        *, rem_s: float, use_force_overflow: bool = False
    ) -> _m_ve_gemini_robin_h2_mux._RobinHTTP2Mux:
        supports_fo = _supports_kwarg(_robin_get_http2_mux, "force_overflow")
        if avoid_mux is not None:
            if use_force_overflow and supports_fo:
                coro = _robin_get_http2_mux(
                    host,
                    headers,
                    avoid_mux=avoid_mux,
                    timeout_s=rem_s,
                    force_overflow=True,
                )
            else:
                coro = _robin_get_http2_mux(
                    host, headers, avoid_mux=avoid_mux, timeout_s=rem_s
                )
        else:
            if use_force_overflow and supports_fo:
                coro = _robin_get_http2_mux(
                    host, headers, timeout_s=rem_s, force_overflow=True
                )
            else:
                coro = _robin_get_http2_mux(host, headers, timeout_s=rem_s)
        acq_task = asyncio.create_task(coro)
        try:
            acquired = await asyncio.wait_for(acq_task, timeout=rem_s)
        except (asyncio.TimeoutError, asyncio.CancelledError):
            if acq_task.done():
                if not acq_task.cancelled() and acq_task.exception() is None:
                    owned_muxes.append(acq_task.result())
            else:

                def _reclaim_late_mux(
                    done_task: asyncio.Task[_m_ve_gemini_robin_h2_mux._RobinHTTP2Mux],
                ) -> None:
                    if done_task.cancelled():
                        return
                    try:
                        exc = done_task.exception()
                    except asyncio.CancelledError:
                        return
                    if exc is not None:
                        return
                    _close_if_unpooled_empty(done_task.result())

                acq_task.add_done_callback(_reclaim_late_mux)
                acq_task.cancel()
            raise
        owned_muxes.append(acquired)
        return acquired

    try:
        has_cap_fn = (
            getattr(mux, "has_stream_capacity", None) if mux is not None else None
        )
        mux_at_capacity = callable(has_cap_fn) and not bool(has_cap_fn())
        mux_unusable = (
            mux is None
            or mux.closed
            or bool(getattr(mux, "draining", False))
            or (avoid_mux is not None and mux is avoid_mux)
            or mux_at_capacity
        )
        if mux_unusable:
            if err_out is not None:
                err_out["phase"] = "get_mux"
            rem = max(lock_min, deadline - time.monotonic())
            mux = await _acquire_mux(rem_s=rem, use_force_overflow=False)
            if deadline - time.monotonic() <= 0.0:
                if err_out is not None:
                    err_out["error_kind"] = "get_mux_timeout"
                    err_out["attempted_mux"] = None
                    err_out["phase"] = "get_mux"
                return _m_ve_gemini_robin_h2_mux._robin_synthetic_response(
                    504,
                    f"RobinService HTTP/2 timed out after {eff_timeout:.1f}s",
                    error_kind="get_mux_timeout",
                    mux=None,
                )
        assert mux is not None
        overflow_max_tries = max(
            1, int(_m_ve_core_config._ROBIN_MUX_OVERFLOW_MAX_TRIES)
        )
        for overflow_attempt in range(overflow_max_tries):
            attempted_mux = mux
            if err_out is not None:
                err_out["phase"] = "open_stream"
                err_out["attempted_mux"] = mux
            rem = max(lock_min, deadline - time.monotonic())
            supports_timeout_s = _supports_kwarg(mux.open_stream, "timeout_s")
            if supports_timeout_s:
                inner_timeout = max(
                    lock_min,
                    rem
                    - min(
                        _m_ve_core_config._ROBIN_MUX_OPEN_STREAM_INNER_RESERVE_S,
                        rem
                        * _m_ve_core_config._ROBIN_MUX_OPEN_STREAM_INNER_RESERVE_RATIO,
                    ),
                )
                open_coro = mux.open_stream(
                    path,
                    headers,
                    payload,
                    end_stream=end_stream,
                    timeout_s=inner_timeout,
                )
            else:
                open_coro = mux.open_stream(
                    path, headers, payload, end_stream=end_stream
                )
            resp = await asyncio.wait_for(open_coro, timeout=rem)
            if resp.status >= 400 and getattr(resp, "_mux", None) is None:
                resp._mux = mux
            synth_kind = str(getattr(resp, "_synthetic_error_kind", "") or "")
            if (
                overflow_attempt + 1 < overflow_max_tries
                and resp.status >= 400
                and synth_kind == "mux_capacity_exhausted"
            ):
                remaining = deadline - time.monotonic()
                if remaining <= 0.05:
                    if err_out is not None:
                        err_out["error_kind"] = synth_kind
                        err_out["attempted_mux"] = getattr(resp, "_mux", None) or mux
                    return resp
                attempted_mux = None
                if err_out is not None:
                    err_out.pop("error_kind", None)
                    err_out.pop("attempted_mux", None)
                    err_out["phase"] = "get_mux"
                mux = await _acquire_mux(rem_s=remaining, use_force_overflow=True)
                if deadline - time.monotonic() <= 0.0:
                    if err_out is not None:
                        err_out["error_kind"] = "get_mux_timeout"
                        err_out["attempted_mux"] = None
                        err_out["phase"] = "get_mux"
                    return _m_ve_gemini_robin_h2_mux._robin_synthetic_response(
                        504,
                        f"RobinService HTTP/2 timed out after {eff_timeout:.1f}s",
                        error_kind="get_mux_timeout",
                        mux=None,
                    )
                continue
            if err_out is not None and resp.status >= 400:
                if synth_kind:
                    err_out["error_kind"] = synth_kind
                err_out["attempted_mux"] = getattr(resp, "_mux", None) or mux
            return resp
        raise AssertionError("unreachable")
    except asyncio.CancelledError:
        if err_out is not None:
            if "error_kind" not in err_out:
                err_out["error_kind"] = "cancelled"
            if "phase" not in err_out:
                err_out["phase"] = "get_mux" if attempted_mux is None else "open_stream"
            err_out["attempted_mux"] = attempted_mux
        raise
    except asyncio.TimeoutError:
        err_kind = "get_mux_timeout" if attempted_mux is None else "open_timeout"
        if err_out is not None:
            err_out["error_kind"] = err_kind
            err_out["attempted_mux"] = attempted_mux
        return _m_ve_gemini_robin_h2_mux._robin_synthetic_response(
            504,
            f"RobinService HTTP/2 timed out after {eff_timeout:.1f}s",
            error_kind=err_kind,
            mux=attempted_mux,
        )
    except (OSError, H2Error, _m_ve_gemini_common_models.GeminiStreamError) as exc:
        if err_out is not None:
            err_out["error_kind"] = "transport_error"
            err_out["attempted_mux"] = attempted_mux
        return _m_ve_gemini_robin_h2_mux._robin_synthetic_response(
            502,
            f"RobinService HTTP/2 error: {exc}",
            error_kind="transport_error",
            mux=attempted_mux,
        )
    finally:
        for owned_m in owned_muxes:
            _close_if_unpooled_empty(owned_m)


_ROBIN_REGISTERED_DEVICES: dict[str, tuple[str, ...]] = {}

_ROBIN_UPLOADED_FILE_CACHE_LOCK = threading.Lock()

_ROBIN_UPLOADED_FILE_CACHE: dict[tuple[str, str], tuple[str, str, float]] = {}


def _robin_account_key(access_token: str) -> str:
    """Stable per-account key for values the service scopes to one signed-in user."""
    return hashlib.sha256(access_token.encode("utf-8", "replace")).hexdigest()[:16]


def _robin_mode_store_scope_keys(access_token: str, device_id: str = "") -> list[str]:
    """Return ordered SQLite persistence keys (`acct:<hash>`, `dev:<device_id>`) for account mode cache."""
    keys: list[str] = []
    if access_token:
        keys.append(f"acct:{_robin_account_key(access_token)}")
    clean_dev = str(device_id or "").strip()
    if clean_dev and clean_dev != "default":
        keys.append(f"dev:{clean_dev}")
    return keys


def _robin_migrate_account_caches(
    old_token: str, new_token: str, *, device_id: str = ""
) -> None:
    """Copy per-account Robin mode/policy/upload/device caches when an OAuth access_token rotates."""
    if not old_token or not new_token or old_token == new_token:
        return
    old_acct_key = _robin_account_key(old_token)
    new_acct_key = _robin_account_key(new_token)
    with _m_ve_gemini_common_models._ROBIN_IDENTITY_LOCK:
        old_mode = _m_ve_gemini_common_models._ROBIN_BARD_MODE_BY_ACCOUNT.get(
            old_acct_key
        )
        if old_mode is not None:
            _m_ve_gemini_common_models._ROBIN_BARD_MODE_BY_ACCOUNT[new_acct_key] = (
                old_mode
            )
        old_modes_map = _m_ve_gemini_common_models._ROBIN_BARD_MODES_BY_ACCOUNT.get(
            old_acct_key
        )
        if old_modes_map is not None:
            _m_ve_gemini_common_models._ROBIN_BARD_MODES_BY_ACCOUNT[new_acct_key] = (
                dict(old_modes_map)
            )
        if old_acct_key in _m_ve_gemini_common_models._ROBIN_BARD_MODES_FROM_FALLBACK:
            _m_ve_gemini_common_models._ROBIN_BARD_MODES_FROM_FALLBACK.add(new_acct_key)
        old_pol = _m_ve_gemini_common_models._ROBIN_MODE_POLICY_BY_ACCOUNT.get(
            old_acct_key
        )
        if old_pol is not None:
            _m_ve_gemini_common_models._ROBIN_MODE_POLICY_BY_ACCOUNT[new_acct_key] = (
                list(old_pol)
            )
        old_lim = _m_ve_gemini_common_models._ROBIN_UPLOAD_LIMITS_BY_ACCOUNT.get(
            old_acct_key
        )
        if old_lim is not None:
            _m_ve_gemini_common_models._ROBIN_UPLOAD_LIMITS_BY_ACCOUNT[new_acct_key] = (
                dict(old_lim)
            )
    if device_id:
        old_reg = _ROBIN_REGISTERED_DEVICES.get(f"{old_token[:24]}:{device_id}")
        if old_reg is not None:
            _ROBIN_REGISTERED_DEVICES[f"{new_token[:24]}:{device_id}"] = old_reg


def _robin_account_bard_mode_id(
    access_token: str, *, category: int | None = None
) -> str:
    """Return the cached `bard_mode_id` for `access_token` (and optional `category`), or the current identity's mode id."""
    identity = _m_ve_gemini_common_models._robin_desktop_identity()
    if not access_token:
        return identity.bard_mode_id
    account_key = _robin_account_key(access_token)
    with _m_ve_gemini_common_models._ROBIN_IDENTITY_LOCK:
        if category is not None and category > 0:
            by_cat = _m_ve_gemini_common_models._ROBIN_BARD_MODES_BY_ACCOUNT.get(
                account_key
            )
            if by_cat and int(category) in by_cat:
                return by_cat[int(category)]
        cached = _m_ve_gemini_common_models._ROBIN_BARD_MODE_BY_ACCOUNT.get(account_key)
    return cached if cached is not None else identity.bard_mode_id


def _robin_account_upload_limits(access_token: str = "") -> dict[str, int | float]:
    """Return server-assigned attachment limits from `GetUserStatusResponse.f17.f12` for `access_token`."""
    defaults: dict[str, int | float] = {
        "max_attachments": _m_ve_gemini_common_models.GEMINI_ROBIN_UPLOAD_MAX_FILES,
        "cache_ttl_seconds": _m_ve_gemini_common_models.GEMINI_ROBIN_UPLOAD_CACHE_TTL_SECONDS,
        "max_file_bytes": _m_ve_gemini_common_models.GEMINI_ROBIN_UPLOAD_MAX_BYTES,
        "max_total_bytes": _m_ve_gemini_common_models.GEMINI_ROBIN_UPLOAD_MAX_BYTES,
    }
    if not access_token:
        return defaults
    account_key = _robin_account_key(access_token)
    with _m_ve_gemini_common_models._ROBIN_IDENTITY_LOCK:
        cached = _m_ve_gemini_common_models._ROBIN_UPLOAD_LIMITS_BY_ACCOUNT.get(
            account_key
        )
    if not cached:
        return defaults
    merged = dict(defaults)
    for k, v in cached.items():
        if v and v > 0:
            merged[k] = v
    return merged


def _robin_upload_user_agent() -> str:
    """Build the HTTP User-Agent string for resumable file uploads."""
    identity = _m_ve_gemini_common_models._robin_desktop_identity()
    app_ver = identity.app_version or "1.0"
    macos_ver = identity.macos_version or _m_ve_core_config._ROBIN_DEFAULT_MACOS_VERSION
    return f"com.google.GeminiMacOS/{app_ver} MacOSX/{macos_ver} (GTMSUF/1)"


async def _robin_call_process_file(
    session: aiohttp.ClientSession | None,
    access_token: str,
    spec: _m_ve_gemini_common_models._RobinAttachmentSpec,
    *,
    device_id: str,
    bard_mode_id: str | None = None,
    server_token: str = "",
    session_id: str = "default",
) -> str:
    """Invoke `RobinService/ProcessFile` for an uploaded `bard-storage` blob and return `cache_key`."""
    if not spec.blob_id:
        raise RuntimeError("ProcessFile requires a non-empty blob_id")
    req_pb = _m_ve_gemini_robin_payload._robin_build_process_file_request(
        blob_id=spec.blob_id,
        file_name=spec.file_name,
        mime_type=spec.mime_type,
        storage_type=spec.storage_type,
        device_id=device_id,
        bard_mode_id=bard_mode_id,
    )
    payload = _m_ve_gemini_common_protobuf._robin_pack_grpc_frames([req_pb])
    headers = {
        "Authorization": f"Bearer {access_token}",
        "Content-Type": "application/grpc",
        "TE": "trailers",
        "grpc-accept-encoding": "identity,deflate,gzip",
        "accept-encoding": "identity,gzip",
        "User-Agent": _m_ve_gemini_common_models.GEMINI_ROBIN_GRPC_USER_AGENT,
        "x-ios-bundle-identifier": "com.google.GeminiMacOS",
        "accept-language": "en",
    }
    if server_token:
        headers["X-Server-Token"] = server_token

    last_status = 0
    parsed: dict[str, Any] = {"processing_status": 0, "cache_key": ""}
    max_retries = max(1, int(_m_ve_core_config._ROBIN_AUTH_PROCESS_FILE_MAX_RETRIES))
    backoff_step = max(
        0.0, float(_m_ve_core_config._ROBIN_AUTH_PROCESS_FILE_BACKOFF_STEP_SECONDS)
    )
    for attempt in range(max_retries):
        if (
            session is not None
            and _m_ve_gemini_robin_h2_mux._robin_session_post_is_custom(session)
        ):
            resp = await session.post(
                _m_ve_gemini_common_models.GEMINI_ROBIN_PROCESS_FILE_URL,
                data=payload,
                headers=headers,
            )
            try:
                raw = await resp.read() if hasattr(resp, "read") else b""
            finally:
                if hasattr(resp, "release"):
                    resp.release()
            last_status = int(getattr(resp, "status", 200) or 0)
        else:
            resp = await _robin_post_http2_grpc(
                _m_ve_gemini_common_models.GEMINI_ROBIN_PROCESS_FILE_URL,
                headers,
                payload,
                end_stream=True,
            )
            try:
                raw = await resp.read()
            finally:
                resp.release()
            last_status = int(getattr(resp, "status", 0) or 0)

        if last_status == 401:
            raise RuntimeError("RobinService/ProcessFile failed with HTTP status=401")
        if last_status >= 400:
            raise RuntimeError(
                f"RobinService/ProcessFile failed with HTTP status={last_status}"
            )
        parsed = _m_ve_gemini_robin_payload._robin_parse_process_file_response(raw)
        cache_key = str(parsed.get("cache_key") or "").strip()
        proc_status = int(parsed.get("processing_status") or 0)
        if cache_key and proc_status in (0, 1):
            break
        if proc_status == 2 and attempt + 1 < max_retries:
            await asyncio.sleep(backoff_step * (attempt + 1))
            continue
        break

    cache_key = str(parsed.get("cache_key") or "").strip()
    _m_ve_gemini_common_flight_recorder._gemini_debug_log_event(
        session_id,
        "process_file",
        {
            "file_name": os.path.basename(spec.file_name) or spec.file_name,
            "mime_type": spec.mime_type,
            "blob_id": spec.blob_id,
            "processing_status": parsed.get("processing_status", 0),
            "cache_key": cache_key,
            "http_status": last_status,
        },
    )
    return cache_key


def _robin_parse_retry_after(
    hdrs: Mapping[str, str],
    *,
    max_seconds: float | None = None,
) -> float | None:
    """Parse an HTTP Retry-After header (numeric seconds or RFC HTTP-date) with UTC normalization and bounded cap."""
    raw_max = (
        float(_m_ve_core_config.GEMINI_TOTAL_TIMEOUT_SECONDS)
        if max_seconds is None
        else float(max_seconds)
    )
    if not math.isfinite(raw_max) or raw_max < 0.0:
        return None
    max_retry_after_s = raw_max
    raw_ra = ""
    for k, v in hdrs.items():
        if str(k).lower() == "retry-after":
            raw_ra = str(v).strip()
            break
    if not raw_ra:
        return None
    try:
        sec = float(raw_ra)
        if math.isfinite(sec) and sec >= 0.0:
            return min(sec, max_retry_after_s)
        return None
    except ValueError:
        pass
    try:
        from datetime import timezone
        from email.utils import parsedate_to_datetime

        dt = parsedate_to_datetime(raw_ra)
        if dt is not None:
            if dt.tzinfo is None:
                dt = dt.replace(tzinfo=timezone.utc)
            delta = dt.timestamp() - time.time()
            if math.isfinite(delta) and delta >= 0.0:
                return min(delta, max_retry_after_s)
    except Exception:
        pass
    return None


async def _robin_upload_and_process_single_file(
    session: aiohttp.ClientSession,
    access_token: str,
    spec: _m_ve_gemini_common_models._RobinAttachmentSpec,
    *,
    device_id: str,
    bard_mode_id: str | None = None,
    server_token: str = "",
    session_id: str = "default",
    run_process_file: bool = True,
) -> _m_ve_gemini_common_models._RobinAttachmentSpec:
    """Upload a single file to `bard-storage` and optionally preprocess via `ProcessFile`."""
    if spec.blob_id and (not run_process_file or spec.cache_key):
        return spec
    account_key = _robin_account_key(access_token) if access_token else "default"
    limits = _robin_account_upload_limits(access_token)
    cache_ttl = float(
        limits.get("cache_ttl_seconds")
        or _m_ve_gemini_common_models.GEMINI_ROBIN_UPLOAD_CACHE_TTL_SECONDS
    )
    max_file_bytes = int(
        limits.get("max_file_bytes")
        or _m_ve_gemini_common_models.GEMINI_ROBIN_UPLOAD_MAX_BYTES
    )
    digest = spec.sha256 or (
        hashlib.sha256(spec.raw_bytes).hexdigest() if spec.raw_bytes else ""
    )
    now = time.monotonic()
    reused_cached_blob = ""
    if digest and not spec.blob_id:
        with _ROBIN_UPLOADED_FILE_CACHE_LOCK:
            cached_entry = _ROBIN_UPLOADED_FILE_CACHE.get((account_key, digest))
        if cached_entry is not None:
            c_blob, c_cache_key, c_ts = cached_entry
            if c_blob and (now - c_ts) < cache_ttl:
                if not run_process_file:
                    return replace(
                        spec,
                        sha256=digest,
                        blob_id=c_blob,
                        cache_key=c_cache_key,
                    )
                if c_cache_key:
                    return replace(
                        spec,
                        sha256=digest,
                        blob_id=c_blob,
                        cache_key=c_cache_key,
                    )
                reused_cached_blob = c_blob

    blob_id = spec.blob_id or reused_cached_blob
    if not blob_id:
        safe_file_name = os.path.basename(spec.file_name) or spec.file_name
        raw_bytes = spec.raw_bytes
        if not raw_bytes:
            raise RuntimeError(
                f"Attachment '{safe_file_name}' has neither raw_bytes nor blob_id"
            )
        if len(raw_bytes) > max_file_bytes:
            raise RuntimeError(
                f"Attachment '{safe_file_name}' ({len(raw_bytes)} bytes) exceeds account limit ({max_file_bytes} bytes)"
            )
        content_len = str(len(raw_bytes))
        ua = _robin_upload_user_agent()
        start_headers = {
            "Authorization": f"Bearer {access_token}",
            "X-Client-Pctx": _m_ve_gemini_common_models.GEMINI_ROBIN_UPLOAD_CLIENT_PCTX,
            "Accept": "*/*",
            "X-Goog-Upload-Protocol": "resumable",
            "X-Goog-Upload-Command": "start",
            "X-Tenant-Id": _m_ve_gemini_common_models.GEMINI_ROBIN_UPLOAD_TENANT_ID,
            "X-Goog-Upload-Content-Length": content_len,
            "X-Goog-Upload-Content-Type": spec.mime_type or "application/octet-stream",
            "Push-Id": _m_ve_gemini_common_models.GEMINI_ROBIN_UPLOAD_PUSH_ID,
            "User-Agent": ua,
            "Accept-Language": "en-US;q=0.9",
        }
        upload_timeout = aiohttp.ClientTimeout(
            total=_m_ve_core_config.GEMINI_FIRST_EVENT_TIMEOUT_SECONDS,
            connect=_m_ve_core_config.GEMINI_CONNECT_TIMEOUT_SECONDS,
            sock_connect=_m_ve_core_config.GEMINI_CONNECT_TIMEOUT_SECONDS,
            sock_read=_m_ve_core_config.GEMINI_FIRST_EVENT_TIMEOUT_SECONDS,
        )
        async with session.post(
            _m_ve_gemini_common_models.GEMINI_ROBIN_UPLOAD_URL,
            data=b"",
            headers=start_headers,
            skip_auto_headers={"Content-Type"},
            timeout=upload_timeout,
        ) as start_resp:
            start_body = await start_resp.read()
            start_status = int(getattr(start_resp, "status", 200) or 0)
            resp_headers = getattr(start_resp, "headers", {}) or {}
            lower_hdrs = {
                str(k).lower(): str(v).strip() for k, v in resp_headers.items()
            }

        if start_status >= 400:
            ra_start = _robin_parse_retry_after(lower_hdrs)
            if start_status == 401:
                raise _m_ve_gemini_common_models._RobinUploadHttpError(
                    "Resumable upload start failed with HTTP status=401",
                    status_code=401,
                    retry_after_s=ra_start,
                )
            err_txt = start_body.decode("utf-8", errors="replace")[:200]
            raise _m_ve_gemini_common_models._RobinUploadHttpError(
                f"Resumable upload start failed with HTTP status={start_status}: {err_txt}",
                status_code=start_status,
                retry_after_s=ra_start,
            )

        upload_url = (
            lower_hdrs.get("x-goog-upload-url")
            or lower_hdrs.get("x-goog-upload-control-url")
            or lower_hdrs.get("location")
            or ""
        )
        if not upload_url:
            upload_id = lower_hdrs.get("x-guploader-uploadid") or ""
            if upload_id:
                upload_url = (
                    f"{_m_ve_gemini_common_models.GEMINI_ROBIN_UPLOAD_URL}?upload_id={urllib.parse.quote(upload_id)}"
                    "&upload_protocol=resumable"
                )
        if not upload_url:
            raise RuntimeError(
                f"Resumable upload start for '{safe_file_name}' did not return x-goog-upload-url"
            )

        put_headers = {
            "Accept": "*/*",
            "X-Goog-Upload-Protocol": "resumable",
            "X-Goog-Upload-Offset": "0",
            "X-Goog-Upload-Command": "upload, finalize",
            "Upload-Draft-Interop-Version": "6",
            "Upload-Complete": "?1",
            "User-Agent": ua,
            "Accept-Language": "en-US;q=0.9",
        }
        put_lower_hdrs: dict[str, str] = {}
        if _m_ve_gemini_robin_h2_mux._robin_session_post_is_custom(
            session
        ) and not _m_ve_gemini_robin_h2_mux._robin_session_put_is_custom(session):
            async with session.post(
                upload_url,
                data=raw_bytes,
                headers={**put_headers, "X-Http-Method-Override": "PUT"},
                skip_auto_headers={"Content-Type"},
                timeout=upload_timeout,
            ) as put_resp:
                put_body = await put_resp.read()
                put_status = int(getattr(put_resp, "status", 200) or 0)
                p_hdrs = getattr(put_resp, "headers", {}) or {}
                put_lower_hdrs = {
                    str(k).lower(): str(v).strip() for k, v in p_hdrs.items()
                }
        else:
            async with session.put(
                upload_url,
                data=raw_bytes,
                headers=put_headers,
                skip_auto_headers={"Content-Type"},
                timeout=upload_timeout,
            ) as put_resp:
                put_body = await put_resp.read()
                put_status = int(getattr(put_resp, "status", 200) or 0)
                p_hdrs = getattr(put_resp, "headers", {}) or {}
                put_lower_hdrs = {
                    str(k).lower(): str(v).strip() for k, v in p_hdrs.items()
                }

        if put_status >= 400:
            ra_put = _robin_parse_retry_after(put_lower_hdrs)
            if put_status == 401:
                raise _m_ve_gemini_common_models._RobinUploadHttpError(
                    "Resumable upload finalize failed with HTTP status=401",
                    status_code=401,
                    retry_after_s=ra_put,
                )
            err_txt = put_body.decode("utf-8", errors="replace")[:200]
            raise _m_ve_gemini_common_models._RobinUploadHttpError(
                f"Resumable upload finalize failed with HTTP status={put_status}: {err_txt}",
                status_code=put_status,
                retry_after_s=ra_put,
            )
        blob_id = put_body.decode("utf-8", errors="replace").strip()
        if not blob_id:
            raise _m_ve_gemini_common_models._RobinEmptyBlobIdError(
                f"Resumable upload finalize for '{safe_file_name}' returned an empty blob_id"
            )
        _m_ve_gemini_common_flight_recorder._gemini_debug_log_event(
            session_id,
            "file_uploaded",
            {
                "file_name": safe_file_name,
                "mime_type": spec.mime_type,
                "size_bytes": len(raw_bytes),
                "blob_id": blob_id,
            },
        )

    spec_with_blob = replace(spec, sha256=digest, blob_id=blob_id)
    if not run_process_file:
        if digest and blob_id:
            with _ROBIN_UPLOADED_FILE_CACHE_LOCK:
                write_now = time.monotonic()
                existing = _ROBIN_UPLOADED_FILE_CACHE.get((account_key, digest))
                if not (
                    existing is not None
                    and existing[1]
                    and (write_now - existing[2]) < cache_ttl
                ):
                    _ROBIN_UPLOADED_FILE_CACHE[(account_key, digest)] = (
                        blob_id,
                        "",
                        write_now,
                    )
        return spec_with_blob

    cache_key = spec_with_blob.cache_key
    if not cache_key:
        cache_key = await _robin_call_process_file(
            session,
            access_token,
            spec_with_blob,
            device_id=device_id,
            bard_mode_id=bard_mode_id,
            server_token=server_token,
            session_id=session_id,
        )
    completed = replace(spec_with_blob, cache_key=cache_key)
    if digest and blob_id and cache_key:
        with _ROBIN_UPLOADED_FILE_CACHE_LOCK:
            _ROBIN_UPLOADED_FILE_CACHE[(account_key, digest)] = (
                blob_id,
                cache_key,
                time.monotonic(),
            )
    return completed


async def _robin_upload_and_process_attachments(
    session: aiohttp.ClientSession,
    access_token: str,
    attachments: Sequence[_m_ve_gemini_common_models._RobinAttachmentSpec],
    *,
    device_id: str,
    bard_mode_id: str | None = None,
    server_token: str = "",
    session_id: str = "default",
) -> list[_m_ve_gemini_common_models._RobinAttachmentSpec]:
    """Upload and preprocess all `_RobinAttachmentSpec` items in order for the current turn."""
    limits = _robin_account_upload_limits(access_token)
    max_atts = int(
        limits.get("max_attachments")
        or _m_ve_gemini_common_models.GEMINI_ROBIN_UPLOAD_MAX_FILES
    )
    out: list[_m_ve_gemini_common_models._RobinAttachmentSpec] = []
    for spec in list(attachments)[: max(1, max_atts)]:
        uploaded = await _robin_upload_and_process_single_file(
            session,
            access_token,
            spec,
            device_id=device_id,
            bard_mode_id=bard_mode_id,
            server_token=server_token,
            session_id=session_id,
        )
        out.append(uploaded)
    return out


async def _robin_resolve_bard_mode_id(
    session: aiohttp.ClientSession | None,
    access_token: str,
    device_id: str,
    *,
    server_token: str = "",
    session_id: str = "default",
    category: int | None = None,
) -> str:
    """Resolve `RequestMetadata.bard_mode_id`, per-category mode map, and upload limits from `GetUserStatus`."""
    identity = _m_ve_gemini_common_models._robin_desktop_identity()
    if not access_token or identity.missing_fields():
        return identity.bard_mode_id
    target_cat = (
        int(category)
        if category is not None and int(category) > 0
        else _m_ve_gemini_common_models.GEMINI_ROBIN_MODE_CATEGORY_COMPLEX_TASK
    )
    account_key = _robin_account_key(access_token)
    cached_cat = ""
    is_fallback_cached = False
    with _m_ve_gemini_common_models._ROBIN_IDENTITY_LOCK:
        is_fallback_cached = (
            account_key in _m_ve_gemini_common_models._ROBIN_BARD_MODES_FROM_FALLBACK
        )
        by_cat = _m_ve_gemini_common_models._ROBIN_BARD_MODES_BY_ACCOUNT.get(
            account_key
        )
        if by_cat and target_cat in by_cat:
            cached_cat = by_cat[target_cat]
        cached = _m_ve_gemini_common_models._ROBIN_BARD_MODE_BY_ACCOUNT.get(account_key)
    if not is_fallback_cached:
        if cached_cat:
            _m_ve_gemini_common_models._robin_apply_bard_mode_id(cached_cat)
            return cached_cat
        if cached and category is None:
            _m_ve_gemini_common_models._robin_apply_bard_mode_id(cached)
            return cached

    payload = _m_ve_gemini_common_protobuf._robin_pack_grpc_frames(
        [_m_ve_gemini_common_protobuf._robin_build_get_user_status_request()]
    )
    headers = {
        "Authorization": f"Bearer {access_token}",
        "Content-Type": "application/grpc",
        "TE": "trailers",
        "grpc-accept-encoding": "identity,deflate,gzip",
        "User-Agent": _m_ve_gemini_common_models.GEMINI_ROBIN_GRPC_USER_AGENT,
        "x-ios-bundle-identifier": "com.google.GeminiMacOS",
        "accept-language": "en",
    }
    if server_token:
        headers["X-Server-Token"] = server_token
    parsed: dict[str, Any] = {
        "modes": [],
        "selected_mode_ids": [],
        "policy_name": "",
        "policy_configs": [],
    }
    resolved = ""
    resolved_default = ""
    modes_by_cat: dict[int, str] = {}
    resolved_limits: dict[str, int | float] = {}
    is_custom_session = (
        session is not None
        and _m_ve_gemini_robin_h2_mux._robin_session_post_is_custom(session)
    )
    max_attempts = max(1, int(_m_ve_core_config._ROBIN_AUTH_USER_STATUS_MAX_ATTEMPTS))
    last_status = 0
    raw_len = 0
    last_rpc_error: Exception | None = None
    attempts_used = 0
    for attempt in range(max_attempts):
        attempts_used = attempt + 1
        rpc_exc: Exception | None = None
        raw = b""
        status = 0
        try:
            if is_custom_session and session is not None:
                resp = await session.post(
                    _m_ve_gemini_common_models.GEMINI_ROBIN_USER_STATUS_URL,
                    data=payload,
                    headers=headers,
                )
                try:
                    raw = await resp.read() if hasattr(resp, "read") else b""
                finally:
                    if hasattr(resp, "release"):
                        resp.release()
                status = int(getattr(resp, "status", 200) or 0)
            else:
                resp = await _robin_post_http2_grpc(
                    _m_ve_gemini_common_models.GEMINI_ROBIN_USER_STATUS_URL,
                    headers,
                    payload,
                    end_stream=True,
                )
                try:
                    raw = await resp.read()
                finally:
                    resp.release()
                status = int(getattr(resp, "status", 0) or 0)
            last_status = status
            raw_len = len(raw)
            if status < 400 and raw:
                parsed = (
                    _m_ve_gemini_common_protobuf._robin_parse_get_user_status_response(
                        raw
                    )
                )
                for m_opt in parsed.get("modes") or []:
                    if not isinstance(m_opt, dict):
                        continue
                    m_cat = int(m_opt.get("category") or 0)
                    m_id = str(m_opt.get("mode_id") or "").strip()
                    if m_cat > 0 and m_id and m_cat not in modes_by_cat:
                        modes_by_cat[m_cat] = m_id
                resolved_default = _m_ve_gemini_common_protobuf._robin_select_bard_mode(
                    parsed["modes"],
                    category=_m_ve_gemini_common_models.GEMINI_ROBIN_MODE_CATEGORY_COMPLEX_TASK,
                )
                resolved = (
                    _m_ve_gemini_common_protobuf._robin_select_bard_mode(
                        parsed["modes"], category=target_cat
                    )
                    or resolved_default
                )
                for m_opt in parsed.get("modes") or []:
                    if isinstance(m_opt, dict) and (
                        m_opt.get("mode_id") == resolved or not resolved_limits
                    ):
                        raw_lim = m_opt.get("attachment_limits")
                        if isinstance(raw_lim, dict) and raw_lim:
                            resolved_limits = dict(raw_lim)
                            if m_opt.get("mode_id") == resolved:
                                break
        except Exception as exc:
            rpc_exc = exc
            last_rpc_error = exc
            _llm_log.debug(
                "GetUserStatus attempt %d/%d bard_mode_id resolve failed: %s",
                attempt + 1,
                max_attempts,
                exc,
            )

        if resolved or modes_by_cat:
            last_rpc_error = None
            break
        if attempt + 1 < max_attempts:
            should_retry = (
                rpc_exc is not None
                or status >= 500
                or status == 429
                or status == 0
                or (not is_custom_session and status < 400 and not raw)
            )
            if not should_retry:
                break
            if not is_custom_session:
                await asyncio.sleep(
                    _m_ve_core_config._ROBIN_AUTH_USER_STATUS_BACKOFF_SECONDS
                )

    scope_keys = _robin_mode_store_scope_keys(access_token, device_id)
    used_store_fallback = False
    err_desc = (
        f"{type(last_rpc_error).__name__}: {last_rpc_error}"
        if last_rpc_error is not None and str(last_rpc_error)
        else (type(last_rpc_error).__name__ if last_rpc_error is not None else "")
    )
    if resolved or modes_by_cat:
        with _m_ve_gemini_common_models._ROBIN_IDENTITY_LOCK:
            _m_ve_gemini_common_models._ROBIN_BARD_MODES_FROM_FALLBACK.discard(
                account_key
            )
            if resolved_default or resolved:
                _m_ve_gemini_common_models._ROBIN_BARD_MODE_BY_ACCOUNT[account_key] = (
                    resolved_default or resolved
                )
            if modes_by_cat:
                existing_map = dict(
                    _m_ve_gemini_common_models._ROBIN_BARD_MODES_BY_ACCOUNT.get(
                        account_key
                    )
                    or {}
                )
                existing_map.update(modes_by_cat)
                _m_ve_gemini_common_models._ROBIN_BARD_MODES_BY_ACCOUNT[account_key] = (
                    existing_map
                )
            pol_cfgs = parsed.get("policy_configs")
            if isinstance(pol_cfgs, list) and pol_cfgs:
                _m_ve_gemini_common_models._ROBIN_MODE_POLICY_BY_ACCOUNT[
                    account_key
                ] = list(pol_cfgs)
            if resolved_limits:
                _m_ve_gemini_common_models._ROBIN_UPLOAD_LIMITS_BY_ACCOUNT[
                    account_key
                ] = resolved_limits
        _m_ve_gemini_common_store.get_dsh_store().save_account_modes(
            scope_keys=scope_keys,
            default_mode_id=resolved_default or resolved,
            modes_by_category=modes_by_cat,
            policy_name=str(parsed.get("policy_name") or ""),
            policy_configs=(
                parsed.get("policy_configs")
                if isinstance(parsed.get("policy_configs"), list)
                else None
            ),
            attachment_limits=resolved_limits or None,
        )
        if resolved:
            _m_ve_gemini_common_models._robin_apply_bard_mode_id(resolved)
    else:
        server_modes_list = parsed.get("modes") or []
        if not server_modes_list:
            persisted = _m_ve_gemini_common_store.get_dsh_store().load_account_modes(
                scope_keys=scope_keys
            )
            if persisted:
                p_modes = dict(persisted.get("modes_by_category") or {})
                p_default = str(persisted.get("default_mode_id") or "").strip()
                p_resolved = (
                    p_modes.get(target_cat)
                    or p_modes.get(
                        _m_ve_gemini_common_models.GEMINI_ROBIN_MODE_CATEGORY_COMPLEX_TASK
                    )
                    or p_default
                )
                if p_resolved or p_modes:
                    used_store_fallback = True
                    modes_by_cat = p_modes
                    resolved_default = (
                        p_modes.get(
                            _m_ve_gemini_common_models.GEMINI_ROBIN_MODE_CATEGORY_COMPLEX_TASK
                        )
                        or p_default
                        or p_resolved
                    )
                    resolved = p_resolved
                    p_pol_cfgs = persisted.get("policy_configs")
                    p_limits = persisted.get("attachment_limits")
                    if isinstance(p_limits, dict) and p_limits:
                        resolved_limits = dict(p_limits)
                    if not parsed.get("policy_name") and persisted.get("policy_name"):
                        parsed["policy_name"] = persisted["policy_name"]
                    if not parsed.get("policy_configs") and isinstance(
                        p_pol_cfgs, list
                    ):
                        parsed["policy_configs"] = p_pol_cfgs
                    with _m_ve_gemini_common_models._ROBIN_IDENTITY_LOCK:
                        _m_ve_gemini_common_models._ROBIN_BARD_MODES_FROM_FALLBACK.add(
                            account_key
                        )
                        if resolved_default or resolved:
                            _m_ve_gemini_common_models._ROBIN_BARD_MODE_BY_ACCOUNT[
                                account_key
                            ] = resolved_default or resolved
                        if modes_by_cat:
                            existing_map = dict(
                                _m_ve_gemini_common_models._ROBIN_BARD_MODES_BY_ACCOUNT.get(
                                    account_key
                                )
                                or {}
                            )
                            existing_map.update(modes_by_cat)
                            _m_ve_gemini_common_models._ROBIN_BARD_MODES_BY_ACCOUNT[
                                account_key
                            ] = existing_map
                        if isinstance(p_pol_cfgs, list) and p_pol_cfgs:
                            _m_ve_gemini_common_models._ROBIN_MODE_POLICY_BY_ACCOUNT[
                                account_key
                            ] = list(p_pol_cfgs)
                        if resolved_limits:
                            _m_ve_gemini_common_models._ROBIN_UPLOAD_LIMITS_BY_ACCOUNT[
                                account_key
                            ] = resolved_limits
                    if resolved:
                        _m_ve_gemini_common_models._robin_apply_bard_mode_id(resolved)
                    _llm_log.warning(
                        "GetUserStatus failed or returned empty modes for category=%d "
                        "(attempts=%d, status=%d, err=%s); falling back to persisted bard_mode_id=%s",
                        target_cat,
                        attempts_used,
                        last_status,
                        err_desc or "empty_response",
                        resolved,
                    )
        if not used_store_fallback:
            if last_rpc_error is not None or last_status >= 400:
                _llm_log.warning(
                    "GetUserStatus RPC failed for category=%d (attempts=%d, status=%d, err=%s); "
                    "sending RequestMetadata without bard_mode_id",
                    target_cat,
                    attempts_used,
                    last_status,
                    err_desc or f"http_{last_status}",
                )
            elif not server_modes_list:
                if is_custom_session and last_status == 200 and raw_len == 0:
                    _llm_log.debug(
                        "GetUserStatus custom session returned empty payload for category=%d",
                        target_cat,
                    )
                else:
                    _llm_log.warning(
                        "GetUserStatus returned empty modes list for category=%d "
                        "(attempts=%d, status=%d, bytes=%d); sending RequestMetadata without bard_mode_id",
                        target_cat,
                        attempts_used,
                        last_status,
                        raw_len,
                    )
            else:
                _llm_log.warning(
                    "GetUserStatus carried no matching mode for category=%d (modes_count=%d); "
                    "sending RequestMetadata without bard_mode_id instead of guessing one",
                    target_cat,
                    len(server_modes_list),
                )
    _m_ve_gemini_common_flight_recorder._gemini_debug_log_event(
        session_id,
        "user_status",
        {
            "requested_category": target_cat,
            "resolved_bard_mode_id": resolved,
            "modes_by_category": modes_by_cat,
            "policy_name": parsed.get("policy_name", ""),
            "policy_configs_count": len(parsed.get("policy_configs") or []),
            "attachment_limits": resolved_limits,
            "modes_count": len(parsed.get("modes") or []),
            "selected_mode_ids": parsed.get("selected_mode_ids") or [],
            "http_status": last_status,
            "attempts": attempts_used,
            "rpc_error": err_desc,
            "fallback_from_store": used_store_fallback,
            "identity": _m_ve_gemini_common_models._robin_desktop_identity().describe(),
        },
    )
    return resolved


async def _robin_ensure_device_registered(
    session: aiohttp.ClientSession,
    access_token: str,
    device_id: str,
    *,
    bard_mode_id: str | None = None,
    server_token: str = "",
    connected_folders: Sequence[str] | None = None,
    tools: Sequence[Any] | None = None,
    session_id: str = "default",
    dsh_sandbox_mode: str = "workspace-write",
    mux: _m_ve_gemini_robin_h2_mux._RobinHTTP2Mux | None = None,
) -> bool:
    """Register or update local device capabilities, tool schemas, and `connected_folders` via `RegisterDevice`."""
    if not device_id or not access_token:
        return False
    identity = _m_ve_gemini_common_models._robin_desktop_identity()
    if identity.missing_fields():
        _llm_log.error(
            "RegisterDevice refused: local identity is incomplete (%s), so the relay "
            "cannot claim to be this app",
            ", ".join(identity.missing_fields()),
        )
        return False
    folders_tuple = tuple(connected_folders or [os.getcwd()])
    tools_names = tuple(
        str((t.get("function") or t).get("name") or "")
        for t in (tools or [])
        if isinstance(t, dict)
    )
    cache_val = (
        *folders_tuple,
        *tools_names,
        dsh_sandbox_mode,
        identity.app_version,
        identity.app_build_variant,
        identity.macos_version,
        identity.time_zone,
    )
    cache_key = f"{access_token[:24]}:{device_id}"
    if _ROBIN_REGISTERED_DEVICES.get(cache_key) == cache_val:
        return True
    account_mode_id = bard_mode_id or _robin_account_bard_mode_id(access_token)
    req_pb = _m_ve_gemini_common_protobuf._robin_build_register_device_request(
        device_id=device_id,
        connected_folders=folders_tuple,
        tools=tools,
        dsh_sandbox_mode=dsh_sandbox_mode,
        bard_mode_id=account_mode_id or None,
    )
    payload = _m_ve_gemini_common_protobuf._robin_pack_grpc_frames([req_pb])
    headers = {
        "Authorization": f"Bearer {access_token}",
        "Content-Type": "application/grpc",
        "TE": "trailers",
        "grpc-accept-encoding": "identity,deflate,gzip",
        "User-Agent": _m_ve_gemini_common_models.GEMINI_ROBIN_GRPC_USER_AGENT,
        "x-ios-bundle-identifier": "com.google.GeminiMacOS",
        "accept-language": "en",
    }
    if server_token:
        headers["X-Server-Token"] = server_token
    try:
        if _m_ve_gemini_robin_h2_mux._robin_session_post_is_custom(session):
            resp = await session.post(
                _m_ve_gemini_common_models.GEMINI_ROBIN_REGISTER_DEVICE_URL,
                data=payload,
                headers=headers,
            )
            status = getattr(resp, "status", 200)
            if hasattr(resp, "release"):
                resp.release()
            if status < 400:
                _ROBIN_REGISTERED_DEVICES[cache_key] = cache_val
                _m_ve_gemini_common_flight_recorder._gemini_debug_log_event(
                    session_id,
                    "register_device",
                    {
                        "device_id": device_id,
                        "folders": list(folders_tuple),
                        "dsh_sandbox_mode": dsh_sandbox_mode,
                        "tools_count": len(tools_names),
                        "status": 200,
                    },
                )
                return True
            return False
        resp = await _robin_post_http2_grpc(
            _m_ve_gemini_common_models.GEMINI_ROBIN_REGISTER_DEVICE_URL,
            headers,
            payload,
            end_stream=True,
            mux=mux,
        )
        try:
            await resp.read()
        finally:
            resp.release()
        if resp.status < 400:
            _ROBIN_REGISTERED_DEVICES[cache_key] = cache_val
            _m_ve_gemini_common_flight_recorder._gemini_debug_log_event(
                session_id,
                "register_device",
                {
                    "device_id": device_id,
                    "folders": list(folders_tuple),
                    "dsh_sandbox_mode": dsh_sandbox_mode,
                    "tools_count": len(tools_names),
                    "status": 200,
                },
            )
            return True
    except Exception as exc:
        _llm_log.debug("RegisterDevice ignored error: %s", exc)
    return False


async def _robin_fetch_conversation_title(
    session: aiohttp.ClientSession | None,
    access_token: str,
    conversation_id: str,
    *,
    device_id: str = "",
    server_token: str = "",
    limit: int | None = None,
) -> str:
    """Query `RobinService/ListConversations` for the server-generated title of `conversation_id`."""
    if not access_token or not conversation_id:
        return ""
    eff_limit = (
        _m_ve_core_config._ROBIN_LIST_CONVERSATIONS_DEFAULT_LIMIT
        if limit is None
        else limit
    )
    account_mode_id = _robin_account_bard_mode_id(access_token)
    req_pb = _m_ve_gemini_robin_payload._robin_build_list_conversations_request(
        limit=eff_limit, device_id=device_id, bard_mode_id=account_mode_id
    )
    payload = _m_ve_gemini_common_protobuf._robin_pack_grpc_frames([req_pb])
    headers = {
        "Authorization": f"Bearer {access_token}",
        "Content-Type": "application/grpc",
        "TE": "trailers",
        "grpc-accept-encoding": "identity,deflate,gzip",
        "User-Agent": _m_ve_gemini_common_models.GEMINI_ROBIN_GRPC_USER_AGENT,
        "x-ios-bundle-identifier": "com.google.GeminiMacOS",
        "accept-language": "en",
    }
    if server_token:
        headers["X-Server-Token"] = server_token
    try:
        if session is not None:
            if _m_ve_gemini_robin_h2_mux._robin_session_post_is_custom(session):
                resp = await session.post(
                    _m_ve_gemini_common_models.GEMINI_ROBIN_LIST_CONVERSATIONS_URL,
                    data=payload,
                    headers=headers,
                )
                try:
                    raw = await resp.read() if hasattr(resp, "read") else b""
                finally:
                    if hasattr(resp, "release"):
                        resp.release()
                titles = (
                    _m_ve_gemini_robin_payload._robin_parse_list_conversations_response(
                        raw
                    )
                )
                return str(titles.get(conversation_id) or "").strip()
        resp = await _robin_post_http2_grpc(
            _m_ve_gemini_common_models.GEMINI_ROBIN_LIST_CONVERSATIONS_URL,
            headers,
            payload,
            end_stream=True,
        )
        try:
            raw = await resp.read()
        finally:
            resp.release()
        if resp.status < 400 and raw:
            titles = (
                _m_ve_gemini_robin_payload._robin_parse_list_conversations_response(raw)
            )
            return str(titles.get(conversation_id) or "").strip()
    except Exception as exc:
        _llm_log.debug("ListConversations title lookup failed: %s", exc)
    return ""


def _robin_build_list_remy_goals_request(
    device_id: str = "",
    locale: str = _m_ve_gemini_common_models._ROBIN_DEFAULT_LOCALE,
    *,
    bard_mode_id: str | None = None,
) -> bytes:
    """Build `ListRemyGoalsRequest` (`{ 1: RequestMetadata }`)."""
    return _m_ve_gemini_common_protobuf._pb_bytes_field(
        1,
        _m_ve_gemini_common_protobuf._robin_build_request_metadata(
            locale=locale, device_id=device_id, bard_mode_id=bard_mode_id
        ),
    )


def _robin_parse_remy_goal_titles(raw: bytes) -> dict[str, str]:
    """Parse `ListRemyGoalsResponse` into `{conversation_id: title}`.

    Recent Gemini Task conversations (the ones DSH creates) live here, not in
    `ListConversations`: each goal entry carries `f3 = title` and `f8 { 2: conv_id }`.
    """
    titles: dict[str, str] = {}
    frames = _m_ve_gemini_common_protobuf._robin_unpack_grpc_frames(bytearray(raw))
    if not frames and raw:
        frames = [bytes(raw)]
    for frame in frames:
        for fno, wtype, val in _m_ve_gemini_common_protobuf._pb_iter_fields(frame):
            if fno != 1 or wtype != 2 or not isinstance(val, (bytes, bytearray)):
                continue
            title = ""
            conv_id = ""
            fallback_conv_id = ""
            for sfno, swtype, sval in _m_ve_gemini_common_protobuf._pb_iter_fields(
                bytes(val)
            ):
                if sfno == 1 and swtype == 2 and isinstance(sval, (bytes, bytearray)):
                    cand_id = bytes(sval).decode("utf-8", errors="replace").strip()
                    if cand_id.startswith("c_"):
                        fallback_conv_id = cand_id
                elif sfno == 3 and swtype == 2 and isinstance(sval, (bytes, bytearray)):
                    title = bytes(sval).decode("utf-8", errors="replace").strip()
                elif sfno == 8 and swtype == 2 and isinstance(sval, (bytes, bytearray)):
                    for (
                        gfno,
                        gwtype,
                        gval,
                    ) in _m_ve_gemini_common_protobuf._pb_iter_fields(bytes(sval)):
                        if (
                            gfno == 2
                            and gwtype == 2
                            and isinstance(gval, (bytes, bytearray))
                        ):
                            conv_id = (
                                bytes(gval).decode("utf-8", errors="replace").strip()
                            )
            effective_conv_id = conv_id or fallback_conv_id
            if effective_conv_id and title:
                titles[effective_conv_id] = title
    return titles


async def _robin_fetch_recent_goal_titles(
    access_token: str,
    *,
    device_id: str = "",
    server_token: str = "",
) -> dict[str, str]:
    """Fetch `{conversation_id: title}` for recent task conversations via ListRemyGoals."""
    if not access_token:
        return {}
    account_mode_id = _robin_account_bard_mode_id(access_token)
    payload = _m_ve_gemini_common_protobuf._robin_pack_grpc_frames(
        [
            _robin_build_list_remy_goals_request(
                device_id=device_id, bard_mode_id=account_mode_id
            )
        ]
    )
    headers = {
        "Authorization": f"Bearer {access_token}",
        "Content-Type": "application/grpc",
        "TE": "trailers",
        "grpc-accept-encoding": "identity,deflate,gzip",
        "User-Agent": _m_ve_gemini_common_models.GEMINI_ROBIN_GRPC_USER_AGENT,
        "x-ios-bundle-identifier": "com.google.GeminiMacOS",
        "accept-language": "en",
    }
    if server_token:
        headers["X-Server-Token"] = server_token
    url = (
        _m_ve_gemini_common_models.GEMINI_ROBIN_LIST_CONVERSATIONS_URL.rsplit("/", 1)[0]
        + "/ListRemyGoals"
    )
    try:
        resp = await _robin_post_http2_grpc(url, headers, payload, end_stream=True)
        try:
            raw = await resp.read()
        finally:
            resp.release()
        if resp.status < 400 and raw:
            return _robin_parse_remy_goal_titles(raw)
    except Exception as exc:
        _llm_log.debug("ListRemyGoals title lookup failed: %s", exc)
    return {}


async def _robin_fetch_server_title(
    session: aiohttp.ClientSession | None,
    access_token: str,
    conversation_id: str,
    *,
    device_id: str = "",
    server_token: str = "",
) -> tuple[str, str]:
    """Resolve a server title for `conversation_id`, returning `(title, source)`.

    Task conversations are listed by `ListRemyGoals`; `ListConversations` only carries
    older plain chats, so it is queried second as a best-effort fallback.
    """
    if not conversation_id:
        return "", ""
    goals = await _robin_fetch_recent_goal_titles(
        access_token, device_id=device_id, server_token=server_token
    )
    title = str(goals.get(conversation_id) or "").strip()
    if title:
        return title, "list_remy_goals"
    legacy = await _robin_fetch_conversation_title(
        session,
        access_token,
        conversation_id,
        device_id=device_id,
        server_token=server_token,
    )
    return str(legacy or "").strip(), ("list_conversations" if legacy else "")


def _gemini_parse_stored_token_obj(
    data: dict[str, Any], *, source_path: str = ""
) -> _m_ve_gemini_common_models.GeminiOAuthCredential | None:
    if not isinstance(data, dict):
        return None
    token_obj = data.get("token")
    if isinstance(token_obj, dict):
        access_token = str(
            token_obj.get("access_token") or data.get("access_token") or ""
        ).strip()
        refresh_token = str(
            token_obj.get("refresh_token") or data.get("refresh_token") or ""
        ).strip()
        expiry = _m_ve_gemini_common_models._gemini_parse_expiry_epoch(
            token_obj.get("expiry")
            or token_obj.get("expiry_date")
            or data.get("expiry")
        )
    else:
        access_token = str(
            data.get("access_token") or data.get("accessToken") or ""
        ).strip()
        refresh_token = str(
            data.get("refresh_token") or data.get("refreshToken") or ""
        ).strip()
        expiry = _m_ve_gemini_common_models._gemini_parse_expiry_epoch(
            data.get("expiry") or data.get("expiry_date") or data.get("expires_at")
        )
    api_key = str(data.get("api_key") or data.get("apiKey") or "").strip()
    if not access_token and not refresh_token and not api_key:
        return None
    auth_method_raw = str(
        data.get("auth_method") or data.get("authMethod") or ""
    ).strip()
    auth_method, default_cid, default_csecret = (
        _m_ve_gemini_common_models._gemini_client_for_auth_method(auth_method_raw)
    )
    client_id = str(
        data.get("client_id") or data.get("clientId") or default_cid
    ).strip()
    if "client_secret" in data or "clientSecret" in data:
        client_secret = str(
            data.get("client_secret") or data.get("clientSecret") or ""
        ).strip()
    else:
        client_secret = default_csecret
    if client_id == GEMINI_APP_CLIENT_ID:
        client_secret = GEMINI_APP_CLIENT_SECRET
        auth_method = "gemini_app"
    elif client_id == GEMINI_AGY_CLI_CLIENT_ID and not data.get("client_secret"):
        client_secret = GEMINI_AGY_CLI_CLIENT_SECRET
        auth_method = "consumer"
    elif client_id == GEMINI_AGY_HUB_CLIENT_ID and not data.get("client_secret"):
        client_secret = GEMINI_AGY_HUB_CLIENT_SECRET
        auth_method = "gcp"

    project_id = str(
        data.get("project_id")
        or data.get("projectId")
        or data.get("cloudaicompanion_project")
        or data.get("quota_project_id")
        or ""
    ).strip()
    region = str(data.get("region") or data.get("location") or "").strip()
    user_tier = str(data.get("user_tier") or data.get("userTier") or "").strip()
    tier_display_name = str(
        data.get("tier_display_name") or data.get("tierDisplayName") or ""
    ).strip()
    seed = f"{client_id}:{refresh_token or access_token or api_key}"
    cred_id = hashlib.sha256(seed.encode("utf-8")).hexdigest()[:10]
    return _m_ve_gemini_common_models.GeminiOAuthCredential(
        credential_id=cred_id,
        access_token=access_token,
        refresh_token=refresh_token,
        expiry=expiry,
        auth_method=auth_method,
        client_id=client_id,
        client_secret=client_secret,
        project_id=project_id,
        region=region,
        user_tier=user_tier,
        tier_display_name=tier_display_name,
        api_key=api_key,
        source_path=source_path,
    )


def _gemini_decode_keychain_binary(raw_bytes: bytes) -> bytes:
    if not raw_bytes:
        return b""
    if raw_bytes.startswith(b"\x08\xee\xfd\xeb\xf5\x0d"):
        if len(raw_bytes) > 40 and raw_bytes.endswith(b"\r\n"):
            return raw_bytes[:-2]
        if len(raw_bytes) > 40 and raw_bytes.endswith(b"\n"):
            return raw_bytes[:-1]
        return raw_bytes
    stripped = raw_bytes.strip()
    if not stripped:
        return b""
    if stripped.startswith(b"\x08"):
        return stripped
    try:
        text = stripped.decode("ascii").strip()
    except UnicodeDecodeError:
        return raw_bytes
    if text.startswith("go-keyring-base64:"):
        text = text[len("go-keyring-base64:") :].strip()
    hex_compact = "".join(text.split())
    if (
        len(hex_compact) >= 16
        and len(hex_compact) % 2 == 0
        and all(c in "0123456789abcdefABCDEF" for c in hex_compact)
    ):
        try:
            unhexed = bytes.fromhex(hex_compact)
            if unhexed.startswith(b"\x08"):
                return unhexed
        except ValueError:
            pass
    try:
        unb64 = base64.b64decode(text, validate=True)
        if unb64.startswith(b"\x08"):
            return unb64
    except (binascii.Error, ValueError):
        pass
    return stripped


def _gemini_parse_argo_stored_credential(
    buf: bytes, *, source_path: str = ""
) -> _m_ve_gemini_common_models.GeminiOAuthCredential | None:
    refresh_token = ""
    for fnum, wtype, val in _m_ve_gemini_common_protobuf._gemini_pb_iter_fields(buf):
        if fnum == 4 and wtype == 2 and isinstance(val, bytes):
            refresh_token = val.decode("utf-8", errors="replace").strip()
    if not refresh_token:
        return None
    return _gemini_parse_stored_token_obj(
        {
            "refresh_token": refresh_token,
            "auth_method": "gemini_app",
            "client_id": GEMINI_APP_CLIENT_ID,
            "client_secret": GEMINI_APP_CLIENT_SECRET,
        },
        source_path=source_path,
    )


def _gemini_read_gemini_app_credentials(
    *,
    allow_subprocess: bool = True,
    data_dir: Path | None = None,
    keystore_bytes: bytes | None = None,
) -> list[_m_ve_gemini_common_models.GeminiOAuthCredential]:
    pass
    use_cache = data_dir is None and keystore_bytes is None
    now = time.monotonic()

    if data_dir is not None:
        if data_dir.name == "Data":
            app_dir = data_dir.parent
            data_subdir = data_dir
        elif (data_dir / "Data").is_dir():
            app_dir = data_dir
            data_subdir = data_dir / "Data"
        else:
            app_dir = data_dir
            data_subdir = data_dir
    else:
        app_dir = Path(GEMINI_APP_DIR).expanduser()
        data_subdir = Path(GEMINI_APP_DATA_DIR).expanduser()

    try:
        if not app_dir.is_dir() and not data_subdir.is_dir():
            return []
    except OSError:
        return []

    current_files_sig = (
        _m_ve_gemini_common_models._gemini_app_files_signature(app_dir, data_subdir)
        if use_cache
        else ()
    )
    if use_cache:
        with _m_ve_gemini_common_models._GEMINI_APP_CRED_LOCK:
            cached_at, cached_creds = _m_ve_gemini_common_models._GEMINI_APP_CRED_CACHE
            if (
                cached_at > 0
                and cached_creds
                and (now - cached_at)
                < _m_ve_core_config.GEMINI_CREDENTIAL_CACHE_TTL_SECONDS
                and current_files_sig
                == _m_ve_gemini_common_models._GEMINI_APP_CRED_FILES_SIG
            ):
                return [replace(c) for c in cached_creds]

    raw_ks = keystore_bytes
    if raw_ks is None and use_cache:
        with _m_ve_gemini_common_models._GEMINI_APP_CRED_LOCK:
            raw_ks = _m_ve_gemini_common_models._GEMINI_APP_KEYSTORE_CACHE
    if raw_ks is None:
        if not allow_subprocess or sys.platform != "darwin":
            return []
        security_bin = "/usr/bin/security"
        if not os.path.exists(security_bin):
            return []
        try:
            proc = subprocess.run(
                [
                    security_bin,
                    "find-generic-password",
                    "-s",
                    GEMINI_APP_KEYCHAIN_SERVICE,
                    "-a",
                    GEMINI_APP_KEYCHAIN_ACCOUNT,
                    "-w",
                ],
                capture_output=True,
                timeout=_m_ve_core_config._ROBIN_KEYCHAIN_SUBPROCESS_TIMEOUT_SECONDS,
                check=False,
            )
        except (OSError, subprocess.SubprocessError):
            return []
        if proc.returncode != 0 or not proc.stdout:
            return []
        raw_ks = proc.stdout
        if use_cache and raw_ks:
            with _m_ve_gemini_common_models._GEMINI_APP_CRED_LOCK:
                _m_ve_gemini_common_models._GEMINI_APP_KEYSTORE_CACHE = raw_ks

    keystore = _gemini_parse_argo_keystore(raw_ks)
    if not keystore:
        return []

    active_alias = ""
    stored_aliases: list[str] = []
    for cfg_candidate in (
        app_dir / "account_config",
        data_subdir / "account_config",
    ):
        try:
            if not cfg_candidate.is_file():
                continue
            raw_cfg = cfg_candidate.read_bytes()
        except OSError:
            continue
        if not raw_cfg:
            continue
        if raw_cfg.startswith(GEMINI_ARGO_CONTAINER_MAGIC):
            cfg_plain = _gemini_decrypt_argo_container(raw_cfg, keystore) or b""
        else:
            cfg_plain = raw_cfg
        act, aliases = _gemini_parse_argo_account_config(cfg_plain)
        if act or aliases:
            active_alias = act
            stored_aliases = aliases
            break

    def _decrypt_first_valid(
        candidates: Iterable[Path],
    ) -> list[_m_ve_gemini_common_models.GeminiOAuthCredential]:
        for auth_file in candidates:
            try:
                if not auth_file.is_file():
                    continue
                plain = _gemini_decrypt_argo_container(auth_file.read_bytes(), keystore)
            except OSError:
                continue
            if not plain:
                continue
            cred = _gemini_parse_argo_stored_credential(
                plain, source_path=f"gemini_app:{auth_file}"
            )
            if cred is not None:
                return [cred]
        return []

    def _alias_paths(alias: str) -> list[Path]:
        return [
            data_subdir / alias / "auth",
            app_dir / alias / "auth",
            data_subdir / "auth" / f"auth_{alias}",
            app_dir / "auth" / f"auth_{alias}",
        ]

    discovered: list[_m_ve_gemini_common_models.GeminiOAuthCredential] = []
    if active_alias:
        discovered = _decrypt_first_valid(_alias_paths(active_alias))

    if not discovered:
        fallback_files: list[Path] = []
        seen_paths: set[Path] = set()

        def _push_candidate(path: Path) -> None:
            try:
                if path not in seen_paths and path.is_file():
                    seen_paths.add(path)
                    fallback_files.append(path)
            except OSError:
                pass

        for alias in stored_aliases:
            for p in _alias_paths(alias):
                _push_candidate(p)
        for search_root in (data_subdir, app_dir):
            try:
                if not search_root.is_dir():
                    continue
                user_auth_files: list[tuple[float, Path]] = []
                for entry in search_root.iterdir():
                    if not entry.is_dir() or entry.name in {"Data", "auth"}:
                        continue
                    candidate = entry / "auth"
                    if candidate.is_file():
                        try:
                            mtime = candidate.stat().st_mtime
                        except OSError:
                            mtime = 0.0
                        user_auth_files.append((mtime, candidate))
                for _mtime, candidate in sorted(
                    user_auth_files, key=lambda item: (-item[0], str(item[1]))
                ):
                    _push_candidate(candidate)
            except OSError:
                pass
        discovered = _decrypt_first_valid(fallback_files)

    if use_cache and discovered:
        with _m_ve_gemini_common_models._GEMINI_APP_CRED_LOCK:
            _m_ve_gemini_common_models._GEMINI_APP_CRED_CACHE = (
                now,
                [replace(c) for c in discovered],
            )
            _m_ve_gemini_common_models._GEMINI_APP_CRED_FILES_SIG = current_files_sig
    return discovered


def _gemini_parse_token_string(
    raw: str, *, source_path: str = ""
) -> list[_m_ve_gemini_common_models.GeminiOAuthCredential]:
    decoded_secret = _m_ve_gemini_common_models._gemini_decode_keyring_secret(raw)
    if not decoded_secret:
        return []
    if decoded_secret.startswith("{"):
        try:
            obj = json.loads(decoded_secret)
        except json.JSONDecodeError:
            obj = None
        if isinstance(obj, dict):
            cred = _gemini_parse_stored_token_obj(obj, source_path=source_path)
            return [cred] if cred is not None else []
    if decoded_secret.startswith("["):
        try:
            arr = json.loads(decoded_secret)
        except json.JSONDecodeError:
            arr = None
        if isinstance(arr, list):
            creds: list[_m_ve_gemini_common_models.GeminiOAuthCredential] = []
            for item in arr:
                if isinstance(item, dict):
                    cred = _gemini_parse_stored_token_obj(item, source_path=source_path)
                    if cred is not None:
                        creds.append(cred)
                elif isinstance(item, str) and item.strip():
                    creds.extend(
                        _gemini_parse_token_string(
                            item.strip(), source_path=source_path
                        )
                    )
            return creds
    expanded = Path(decoded_secret).expanduser()
    try:
        is_existing_file = (
            ("\n" not in decoded_secret)
            and (
                decoded_secret.startswith(("~", "/", "./"))
                or expanded.suffix == ".json"
            )
            and expanded.is_file()
        )
    except OSError:
        is_existing_file = False
    if is_existing_file:
        try:
            return _gemini_parse_token_string(
                expanded.read_text(encoding="utf-8"), source_path=str(expanded)
            )
        except OSError:
            return []
    creds = []
    for part in re.split(r"[,\r\n]+", decoded_secret):
        token_str = part.strip()
        if not token_str:
            continue
        if token_str.startswith("1//"):
            cred = _gemini_parse_stored_token_obj(
                {"refresh_token": token_str, "auth_method": "gcp"},
                source_path=source_path,
            )
        elif token_str.startswith("AIza"):
            cred = _gemini_parse_stored_token_obj(
                {"api_key": token_str},
                source_path=source_path,
            )
        else:
            cred = _gemini_parse_stored_token_obj(
                {"access_token": token_str, "auth_method": "gcp"},
                source_path=source_path,
            )
        if cred is not None:
            creds.append(cred)
    return creds


def _gemini_env_oauth_tokens_raw() -> str:
    return os.getenv("VE_GEMINI_OAUTH_TOKENS", "").strip()


_GEMINI_KEYCHAIN_CACHE: tuple[
    float, list[_m_ve_gemini_common_models.GeminiOAuthCredential]
] = (0.0, [])

_GEMINI_KEYCHAIN_LOCK = threading.Lock()


def _gemini_read_keychain_credentials(
    *, allow_subprocess: bool = True
) -> list[_m_ve_gemini_common_models.GeminiOAuthCredential]:
    global _GEMINI_KEYCHAIN_CACHE
    now = time.monotonic()
    with _GEMINI_KEYCHAIN_LOCK:
        cached_at, cached_creds = _GEMINI_KEYCHAIN_CACHE
        if (
            cached_at > 0
            and (now - cached_at)
            < _m_ve_core_config.GEMINI_CREDENTIAL_CACHE_TTL_SECONDS
        ):
            return [replace(c) for c in cached_creds]
    if not allow_subprocess or sys.platform != "darwin":
        return []
    security_bin = "/usr/bin/security"
    if not os.path.exists(security_bin):
        return []
    discovered: list[_m_ve_gemini_common_models.GeminiOAuthCredential] = []
    seen_ids: set[str] = set()
    for service in GEMINI_KEYRING_SERVICES:
        for account in GEMINI_KEYRING_ACCOUNTS:
            cmd = [security_bin, "find-generic-password", "-s", service]
            if account:
                cmd.extend(["-a", account])
            cmd.append("-w")
            try:
                proc = subprocess.run(
                    cmd,
                    capture_output=True,
                    text=True,
                    timeout=_m_ve_core_config._ROBIN_KEYCHAIN_CRED_SUBPROCESS_TIMEOUT_SECONDS,
                    check=False,
                )
            except (OSError, subprocess.SubprocessError):
                continue
            if proc.returncode != 0 or not proc.stdout.strip():
                continue
            for cred in _gemini_parse_token_string(
                proc.stdout.strip(),
                source_path=f"keychain:{service}:{account or '*'}",
            ):
                if cred.credential_id not in seen_ids:
                    seen_ids.add(cred.credential_id)
                    discovered.append(cred)
    with _GEMINI_KEYCHAIN_LOCK:
        _GEMINI_KEYCHAIN_CACHE = (now, [replace(c) for c in discovered])
    return discovered


def _gemini_discover_credentials(
    *, allow_keychain: bool = True
) -> list[_m_ve_gemini_common_models.GeminiOAuthCredential]:
    creds: list[_m_ve_gemini_common_models.GeminiOAuthCredential] = []
    seen: set[str] = set()
    env_project = _m_ve_gemini_common_models._gemini_env_project_id()

    def _add(items: Iterable[_m_ve_gemini_common_models.GeminiOAuthCredential]) -> None:
        for item in items:
            if env_project and not item.project_id:
                item.project_id = env_project
            if item.credential_id not in seen:
                seen.add(item.credential_id)
                creds.append(item)

    raw_oauth = _gemini_env_oauth_tokens_raw()
    if raw_oauth:
        _add(
            _gemini_parse_token_string(
                raw_oauth, source_path="env:VE_GEMINI_OAUTH_TOKENS"
            )
        )
        if creds:
            return creds

    if allow_keychain:
        _add(_gemini_read_gemini_app_credentials(allow_subprocess=True))
        if creds:
            return creds[:1]

    for file_template in GEMINI_HUB_TOKEN_FILE_PATHS:
        candidate_path = Path(file_template).expanduser()
        try:
            if candidate_path.is_file():
                raw_file = candidate_path.read_text(encoding="utf-8")
                _add(
                    _gemini_parse_token_string(
                        raw_file, source_path=str(candidate_path)
                    )
                )
        except OSError:
            continue

    keychain_creds = (
        _gemini_read_keychain_credentials(allow_subprocess=True)
        if allow_keychain
        else []
    )
    _add(
        c
        for c in keychain_creds
        if c.source_path.startswith("keychain:antigravity-oauth-token:")
    )
    if creds:
        return creds[:1]

    for file_template in GEMINI_CLI_TOKEN_FILE_PATHS:
        candidate_path = Path(file_template).expanduser()
        try:
            if candidate_path.is_file():
                raw_file = candidate_path.read_text(encoding="utf-8")
                _add(
                    _gemini_parse_token_string(
                        raw_file, source_path=str(candidate_path)
                    )
                )
        except OSError:
            continue

    _add(
        c
        for c in keychain_creds
        if not c.source_path.startswith("keychain:antigravity-oauth-token:")
    )
    if creds:
        return creds[:1]

    for api_key in _m_ve_gemini_common_models._gemini_env_api_keys():
        _add(_gemini_parse_token_string(api_key, source_path="env:VE_GEMINI_API_KEYS"))
    return creds


def _gemini_has_credentials() -> bool:
    if (
        _gemini_env_oauth_tokens_raw()
        or _m_ve_gemini_common_models._gemini_env_api_keys()
    ):
        return True
    if _gemini_read_gemini_app_credentials(allow_subprocess=True):
        return True
    for file_template in GEMINI_TOKEN_FILE_PATHS:
        try:
            if Path(file_template).expanduser().is_file():
                return True
        except OSError:
            continue
    return bool(_gemini_read_keychain_credentials(allow_subprocess=True))


_GEMINI_RUNTIME_TOKEN_LOCK = threading.Lock()

_GEMINI_RUNTIME_TOKEN_CACHE: dict[str, tuple[str, float, str, str]] = {}


def _gemini_parse_argo_keystore(
    raw_bytes: bytes,
) -> dict[tuple[int, int], bytes]:
    blob = _gemini_decode_keychain_binary(raw_bytes)
    if not blob:
        return {}
    fields = _m_ve_gemini_common_protobuf._gemini_pb_iter_fields(blob)
    magic_ok = False
    keys: dict[tuple[int, int], bytes] = {}
    for fnum, wtype, val in fields:
        if fnum == 1 and wtype == 0 and isinstance(val, int):
            if (val & 0xFFFFFFFF) == GEMINI_ARGO_KEYSTORE_MAGIC:
                magic_ok = True
        elif fnum == 2 and wtype == 2 and isinstance(val, bytes):
            key_id = 0
            version = 0
            payload = b""
            for (
                kfnum,
                kwtype,
                kval,
            ) in _m_ve_gemini_common_protobuf._gemini_pb_iter_fields(val):
                if kfnum == 1 and kwtype == 0 and isinstance(kval, int):
                    key_id = kval & 0xFFFFFFFF
                elif kfnum == 2 and kwtype == 0 and isinstance(kval, int):
                    version = kval & 0xFFFFFFFF
                elif kfnum == 4 and kwtype == 2 and isinstance(kval, bytes):
                    payload = kval
            if key_id > 0 and len(payload) == 32:
                keys[(key_id, version)] = payload
                keys[(key_id, 0)] = payload
    return keys if magic_ok else {}


def _gemini_decrypt_argo_container(
    container_bytes: bytes, keystore: dict[tuple[int, int], bytes]
) -> bytes | None:
    if (
        len(container_bytes) <= 28
        or container_bytes[:8] != GEMINI_ARGO_CONTAINER_MAGIC
        or not keystore
    ):
        return None
    preamble_len = struct.unpack("<I", container_bytes[8:12])[0]
    if (
        preamble_len == 0
        or preamble_len > 1024
        or 12 + preamble_len >= len(container_bytes)
    ):
        return None
    preamble_bytes = container_bytes[12 : 12 + preamble_len]
    key_id = 1
    key_version = 0
    nonce = b""
    ciphertext_len = 0
    for fnum, wtype, val in _m_ve_gemini_common_protobuf._gemini_pb_iter_fields(
        preamble_bytes
    ):
        if fnum == 1 and wtype == 0 and isinstance(val, int):
            key_id = val & 0xFFFFFFFF
        elif fnum == 2 and wtype == 0 and isinstance(val, int):
            key_version = val & 0xFFFFFFFF
        elif fnum == 4 and wtype == 2 and isinstance(val, bytes):
            nonce = val
        elif fnum == 5 and wtype == 0 and isinstance(val, int):
            ciphertext_len = val
    aes_key = keystore.get((key_id, key_version)) or keystore.get((key_id, 0))
    if not aes_key or len(aes_key) != 32 or len(nonce) != 12:
        return None
    ciphertext_and_tag = container_bytes[12 + preamble_len :]
    if 16 <= ciphertext_len <= len(ciphertext_and_tag):
        ciphertext_and_tag = ciphertext_and_tag[:ciphertext_len]
    if len(ciphertext_and_tag) < 16:
        return None
    ct, tag = ciphertext_and_tag[:-16], ciphertext_and_tag[-16:]
    try:
        cipher = AES.new(aes_key, AES.MODE_GCM, nonce=nonce)
        return cipher.decrypt_and_verify(ct, tag)
    except (ValueError, KeyError):
        return None


def _gemini_parse_argo_account_config(buf: bytes) -> tuple[str, list[str]]:
    active_alias = ""
    aliases: list[str] = []
    for fnum, wtype, val in _m_ve_gemini_common_protobuf._gemini_pb_iter_fields(buf):
        if fnum in (1, 4) and wtype == 2 and isinstance(val, bytes):
            decoded = val.decode("utf-8", errors="replace").strip()
            if decoded and (fnum == 4 or not active_alias):
                active_alias = decoded
        elif fnum in (2, 6) and wtype == 2 and isinstance(val, bytes):
            for (
                afnum,
                awtype,
                aval,
            ) in _m_ve_gemini_common_protobuf._gemini_pb_iter_fields(val):
                if afnum == 1 and awtype == 2 and isinstance(aval, bytes):
                    alias = aval.decode("utf-8", errors="replace").strip()
                    if alias and alias not in aliases:
                        aliases.append(alias)
    return active_alias, aliases

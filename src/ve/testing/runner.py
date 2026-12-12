from __future__ import annotations

import logging
import os
from typing import Any, Callable, Sequence

from ve.testing.registry import _SELFTEST_REGISTRY, SelfTestSpec

_runner_log = logging.getLogger("voice_edge")

_DEFAULT_SUITE_HOOKS: dict[str, Callable[..., Any] | None] = {
    "on_suite_start": None,
    "on_suite_end": None,
    "on_case_start": None,
    "on_case_end": None,
}


def register_default_suite_hooks(
    *,
    on_suite_start: Callable[[], Any] | None = None,
    on_suite_end: Callable[[Any], None] | None = None,
    on_case_start: Callable[[SelfTestSpec], Any] | None = None,
    on_case_end: Callable[[SelfTestSpec, Any, BaseException | None], None]
    | None = None,
) -> None:
    """Bind default suite/case isolation hooks for bundled compatibility."""
    _DEFAULT_SUITE_HOOKS["on_suite_start"] = on_suite_start
    _DEFAULT_SUITE_HOOKS["on_suite_end"] = on_suite_end
    _DEFAULT_SUITE_HOOKS["on_case_start"] = on_case_start
    _DEFAULT_SUITE_HOOKS["on_case_end"] = on_case_end


def run_self_tests(
    cases: Sequence[SelfTestSpec] | None = None,
    *,
    on_suite_start: Callable[[], Any] | None = None,
    on_suite_end: Callable[[Any], None] | None = None,
    on_case_start: Callable[[SelfTestSpec], Any] | None = None,
    on_case_end: Callable[[SelfTestSpec, Any, BaseException | None], None]
    | None = None,
) -> int:
    """Execute registered self-tests with fail-closed empty guard and env restoration."""
    selected = list(_SELFTEST_REGISTRY) if cases is None else list(cases)
    if not selected:
        raise RuntimeError(
            "Self-test registry is empty. In split mode run: uv run test"
        )

    # Self-tests must never touch the developer's live session store: point the store at
    # a temp database so `reset_for_tests()` cannot wipe real `parent` triples.
    eff_suite_start = (
        on_suite_start
        if on_suite_start is not None
        else _DEFAULT_SUITE_HOOKS["on_suite_start"]
    )
    eff_suite_end = (
        on_suite_end
        if on_suite_end is not None
        else _DEFAULT_SUITE_HOOKS["on_suite_end"]
    )
    eff_case_start = (
        on_case_start
        if on_case_start is not None
        else _DEFAULT_SUITE_HOOKS["on_case_start"]
    )
    eff_case_end = (
        on_case_end if on_case_end is not None else _DEFAULT_SUITE_HOOKS["on_case_end"]
    )

    passed = 0
    suite_token = eff_suite_start() if eff_suite_start is not None else None
    try:
        for spec in selected:
            env_snapshot = os.environ.copy()
            case_token = eff_case_start(spec) if eff_case_start is not None else None
            caught_exc: BaseException | None = None
            try:
                spec.func()
            except BaseException as exc:
                caught_exc = exc
                _runner_log.exception("❌ Self-test failed: %s", spec.test_id)
                raise
            else:
                passed += 1
                _runner_log.info("✅ Self-test passed: %s", spec.test_id)
            finally:
                try:
                    if eff_case_end is not None:
                        eff_case_end(spec, case_token, caught_exc)
                finally:
                    os.environ.clear()
                    os.environ.update(env_snapshot)
    finally:
        if eff_suite_end is not None:
            eff_suite_end(suite_token)

    _runner_log.info("Self-tests complete: %d/%d passed", passed, len(selected))
    return passed

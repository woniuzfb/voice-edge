"""Gate 4 tests: pure actor state machine closure, port injection, race interleaving, and negative controls."""

from __future__ import annotations

import ast
import asyncio
from pathlib import Path
from typing import Any

from ve.core.paths import project_root
from ve.core.ports import (
    Clock,
    CredentialProvider,
    HTTPTransport,
    RelayTransport,
    RobinStreamTransport,
)
from ve.gemini.robin.actor import _RobinRunActor
from ve.gemini.robin.actor_effects import RobinActorEffects
from ve.gemini.robin.actor_state_machine import (
    RobinActorBudgetPolicy,
    robin_sm_begin_run,
    robin_sm_register_pending_tool,
    robin_sm_request_cancel,
    robin_sm_request_pq_recovery,
    robin_sm_retire_tool_and_commit_step,
    robin_sm_validate_invariants,
)
from ve.gemini.robin.client import GeminiHTTPClient
from ve.gemini.robin.client_stream import GeminiClientStreamCoordinator
from ve.testing.registry import register_test

_FORBIDDEN_IO_MODULES: frozenset[str] = frozenset(
    {
        "aiohttp",
        "h2",
        "http",
        "httpx",
        "socket",
        "sqlite3",
        "ssl",
        "urllib",
        "websockets",
        "ve.gemini.common.store",
        "ve.gemini.robin.auth",
        "ve.gemini.robin.h2_mux",
        "ve.gemini.robin.relay_client",
    }
)


class _FakeClock:
    def __init__(self, start_mono: float = 100.0, start_wall: float = 1700000000.0):
        self._mono = start_mono
        self._wall = start_wall

    def advance(self, seconds: float) -> None:
        self._mono += seconds
        self._wall += seconds

    def monotonic(self) -> float:
        return self._mono

    def time(self) -> float:
        return self._wall


class _FakeCredentialProvider:
    def __init__(self, tokens: list[str]):
        self._tokens = list(tokens)
        self.calls: list[bool] = []

    async def get_access_token(self, *, force_refresh: bool = False) -> str:
        self.calls.append(force_refresh)
        if not self._tokens:
            return ""
        return self._tokens.pop(0) if len(self._tokens) > 1 else self._tokens[0]


class _FakeStreamTransport:
    def __init__(self) -> None:
        self.opened: list[dict[str, Any]] = []

    async def open_stream(
        self,
        url: str,
        *,
        headers: dict[str, str],
        body: bytes,
        timeout_seconds: float | None = None,
    ) -> dict[str, Any]:
        entry = {
            "url": url,
            "headers": dict(headers),
            "body": body,
            "timeout_seconds": timeout_seconds,
        }
        self.opened.append(entry)
        return {"status": 200, "url": url}


class _FakeRelayTransport:
    def __init__(self) -> None:
        self.dispatched: list[tuple[str, str, str, dict[str, Any]]] = []
        self.cancelled: list[tuple[str, str]] = []

    async def dispatch_tool(
        self,
        run_id: str,
        call_id: str,
        tool_name: str,
        arguments: dict[str, Any],
    ) -> dict[str, Any]:
        self.dispatched.append((run_id, call_id, tool_name, dict(arguments)))
        return {"ok": True, "call_id": call_id}

    async def cancel_pending(self, run_id: str, reason: str = "") -> int:
        self.cancelled.append((run_id, reason))
        return len(self.dispatched)


def _expand_transitive_imports(src_root: Path, root_module: str) -> set[str]:
    """Return full transitive import closure (expanding wildcard imports) for `root_module`."""
    visited: set[str] = set()
    closure: set[str] = set()
    queue = [root_module]
    while queue:
        mod = queue.pop()
        if mod in visited:
            continue
        visited.add(mod)
        mod_path = src_root.joinpath(*mod.split(".")).with_suffix(".py")
        if not mod_path.is_file():
            continue
        tree = ast.parse(mod_path.read_text(encoding="utf-8"))
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                for alias in node.names:
                    name = alias.name
                    closure.add(name)
                    closure.add(name.split(".", 1)[0])
                    if name.startswith("ve.") and name not in visited:
                        queue.append(name)
            elif isinstance(node, ast.ImportFrom) and node.module:
                target = node.module
                closure.add(target)
                closure.add(target.split(".", 1)[0])
                if target.startswith("ve.") and target not in visited:
                    queue.append(target)
                # Expand wildcard or submodule references conservatively
                for alias in node.names:
                    if alias.name == "*":
                        pkg_dir = src_root.joinpath(*target.split("."))
                        if pkg_dir.is_dir():
                            for child in sorted(pkg_dir.glob("*.py")):
                                if child.stem != "__init__":
                                    sub = f"{target}.{child.stem}"
                                    closure.add(sub)
                                    if sub not in visited:
                                        queue.append(sub)
    return closure


@register_test(
    domain="gemini.robin",
    inline=False,
)
def test_actor_state_machine_transitive_closure_zero_io() -> None:
    src_root = project_root() / "src"
    closure = _expand_transitive_imports(
        src_root, "ve.gemini.robin.actor_state_machine"
    )
    overlap = closure & _FORBIDDEN_IO_MODULES
    assert overlap == set(), (
        f"Pure actor_state_machine leaked forbidden I/O modules: {sorted(overlap)}"
    )
    assert "ve.core.ports" in closure


@register_test(
    domain="gemini.robin",
    inline=False,
)
def test_robin_ports_injection_and_host_delegation() -> None:
    clock = _FakeClock(start_mono=10.0)
    creds = _FakeCredentialProvider(["tok-1", "tok-2"])
    stream = _FakeStreamTransport()
    relay = _FakeRelayTransport()
    seq = iter(["id-001", "id-002", "id-003"])

    assert isinstance(clock, Clock)
    assert isinstance(creds, CredentialProvider)
    assert isinstance(stream, RobinStreamTransport)
    assert isinstance(relay, RelayTransport)
    assert HTTPTransport is not None

    effects = RobinActorEffects(
        clock=clock,
        credential_provider=creds,
        stream_transport=stream,
        relay_transport=relay,
        id_generator=lambda: next(seq),
    )

    async def _run() -> None:
        t1 = await effects.resolve_access_token(force_refresh=False)
        t2 = await effects.resolve_access_token(force_refresh=True)
        assert t1 == "tok-1" and t2 == "tok-2"
        assert creds.calls == [False, True]

        resp = await effects.open_stream(
            "https://robin.example.invalid/pq",
            headers={"Authorization": "Bearer tok-2"},
            body=b"frame",
            timeout_seconds=5.0,
        )
        assert resp["status"] == 200
        assert len(stream.opened) == 1

        res = await effects.dispatch_relay_tool(
            "run-1", "call-1", "read_file", {"path": "a.py"}
        )
        assert res["ok"] is True
        cancelled = await effects.cancel_relay_pending("run-1", reason="test")
        assert cancelled == 1

        # Verify host delegation chain on GeminiHTTPClient._open_stream
        client = GeminiHTTPClient([], backend="robin")
        assert isinstance(client.stream_coordinator, GeminiClientStreamCoordinator)
        intercepted: list[tuple[Any, ...]] = []

        async def _patched_open_stream(*args: Any, **kwargs: Any) -> dict[str, Any]:
            intercepted.append((args, kwargs))
            return {"patched": True}

        client.__dict__["_open_stream"] = _patched_open_stream
        out = await client.stream_coordinator.open_stream_via_host(
            client, "arg1", flag=True
        )
        assert out == {"patched": True}
        assert len(intercepted) == 1

        # Verify all 4 legacy patch target methods remain present on _RobinRunActor
        for method_name in (
            "ensure_ert_and_presence",
            "_ensure_fresh_access_token",
            "submit_tool_results",
            "flush_pending_ert_outbound",
        ):
            assert callable(getattr(_RobinRunActor, method_name)), (
                f"Missing host delegation method on _RobinRunActor: {method_name}"
            )

    asyncio.run(_run())


@register_test(
    domain="gemini.robin",
    inline=False,
)
def test_robin_actor_deterministic_race_interleaving() -> None:
    clock = _FakeClock(start_mono=50.0)
    ids = iter(["ev-1", "ev-2", "ev-3"])
    state = robin_sm_begin_run("run-race", clock=clock, max_recovery_attempts=2)
    policy = RobinActorBudgetPolicy(pq_recovery_budget_default=10.0)

    t_reg_a = robin_sm_register_pending_tool(state, "call-a", clock=clock)
    t_reg_b = robin_sm_register_pending_tool(state, "call-b", clock=clock)
    assert t_reg_a.accepted and t_reg_b.accepted
    assert state.execution_state == "WAITING_TOOLS"

    async def _interleave() -> None:
        gate_retire_a = asyncio.Event()
        gate_recover = asyncio.Event()
        gate_retire_b = asyncio.Event()

        async def _worker_a() -> None:
            await gate_retire_a.wait()
            clock.advance(1.0)
            tr = robin_sm_retire_tool_and_commit_step(
                state, "call-a", clock=clock, id_generator=lambda: next(ids)
            )
            assert tr.accepted and not tr.step_committed and tr.event_id == "ev-1"
            gate_recover.set()

        async def _worker_recovery() -> None:
            await gate_recover.wait()
            clock.advance(2.0)
            tr = robin_sm_request_pq_recovery(
                state, reason="h2_reset", policy=policy, clock=clock
            )
            assert tr.accepted and tr.next_execution_state == "RECOVERING"
            gate_retire_b.set()

        async def _worker_b() -> None:
            await gate_retire_b.wait()
            clock.advance(1.0)
            tr = robin_sm_retire_tool_and_commit_step(
                state, "call-b", clock=clock, id_generator=lambda: next(ids)
            )
            assert tr.accepted and tr.step_committed and tr.event_id == "ev-2"

        t1 = asyncio.create_task(_worker_a())
        t2 = asyncio.create_task(_worker_recovery())
        t3 = asyncio.create_task(_worker_b())
        gate_retire_a.set()
        await asyncio.gather(t1, t2, t3)

    asyncio.run(_interleave())

    assert state.robin_step_count == 1
    assert state.pending_tool_calls == set()
    assert state.retired_tool_calls == {"call-a", "call-b"}
    assert state.step_events == [
        "dispatch:call-a",
        "dispatch:call-b",
        "retire:call-a",
        "recover:1:h2_reset",
        "commit_step:1:call-b",
    ]
    assert robin_sm_validate_invariants(state) == []

    # Cancel transitions cleanly to TERMINAL and rejects further recovery/dispatches
    tr_cancel = robin_sm_request_cancel(state, reason="client_abort")
    assert tr_cancel.accepted and state.execution_state == "TERMINAL"
    assert not robin_sm_request_pq_recovery(state, clock=clock).accepted
    assert not robin_sm_register_pending_tool(state, "call-c", clock=clock).accepted
    assert robin_sm_validate_invariants(state) == []


@register_test(
    domain="gemini.robin",
    inline=False,
)
def test_robin_actor_negative_controls() -> None:
    clock = _FakeClock(start_mono=100.0)
    policy = RobinActorBudgetPolicy(pq_recovery_budget_default=5.0)
    state = robin_sm_begin_run("run-neg", clock=clock, max_recovery_attempts=1)

    # 1. Negative control: recovery after budget elapsed MUST fail to TERMINAL
    clock.advance(10.0)
    tr_budget = robin_sm_request_pq_recovery(
        state, reason="late_fault", policy=policy, clock=clock
    )
    assert not tr_budget.accepted
    assert tr_budget.reason == "recovery_budget_exhausted"
    assert state.execution_state == "TERMINAL"

    # 2. Negative control: corrupted state invariants MUST be flagged
    state.pending_tool_calls.add("corrupt-call")
    state.retired_tool_calls.add("corrupt-call")
    state.recovery_attempts = 99
    violations = robin_sm_validate_invariants(state)
    assert "terminal_with_pending_tools" in violations
    assert "pending_and_retired_overlap" in violations
    assert "recovery_attempts_exceeded_max" in violations

    # 3. Negative control: empty credential token and unconfigured transports MUST raise RuntimeError
    async def _check_effect_errors() -> None:
        empty_creds = _FakeCredentialProvider([""])
        effects = RobinActorEffects(credential_provider=empty_creds)
        raised_token = False
        try:
            await effects.resolve_access_token()
        except RuntimeError:
            raised_token = True
        assert raised_token, "Expected RuntimeError on empty access token"

        raised_stream = False
        try:
            await effects.open_stream("https://example.invalid", headers={}, body=b"")
        except RuntimeError:
            raised_stream = True
        assert raised_stream, "Expected RuntimeError when stream_transport is unset"

        raised_relay = False
        try:
            await effects.dispatch_relay_tool("r", "c", "t", {})
        except RuntimeError:
            raised_relay = True
        assert raised_relay, "Expected RuntimeError when relay_transport is unset"

    asyncio.run(_check_effect_errors())


@register_test(
    domain="gemini.robin",
    inline=False,
)
def test_structural_contracts_match_concrete_implementations() -> None:
    """Verify concrete Robin and AI Studio classes satisfy their structural Protocols."""
    import dataclasses
    import inspect

    from ve.gemini.aistudio.build_store import _AisBuildSession
    from ve.gemini.aistudio.common import _AisSessionState
    from ve.gemini.common.contracts import (
        AisToolHopSessionProtocol,
        RobinRunActorProtocol,
        RobinRunStateProtocol,
    )
    from ve.gemini.robin.projectors import _RobinRunState

    def _assert_protocol_alignment(
        proto_cls: type,
        concrete_cls: type,
        sample_instance: Any = None,
    ) -> None:
        dc_fields = (
            {f.name for f in dataclasses.fields(concrete_cls)}
            if dataclasses.is_dataclass(concrete_cls)
            else set()
        )
        proto_annotations = dict(getattr(proto_cls, "__annotations__", {}))
        proto_dict = vars(proto_cls)
        data_and_prop_names = set(proto_annotations.keys()) | {
            k for k, v in proto_dict.items() if isinstance(v, property)
        }
        for attr in sorted(data_and_prop_names):
            has_attr = attr in dc_fields or hasattr(concrete_cls, attr)
            assert has_attr, (
                f"{concrete_cls.__name__} missing attribute/property {attr!r} "
                f"required by {proto_cls.__name__}"
            )
            if sample_instance is not None:
                assert hasattr(sample_instance, attr), (
                    f"{concrete_cls.__name__} instance missing {attr!r} "
                    f"required by {proto_cls.__name__}"
                )

        for name, member in proto_dict.items():
            if name.startswith("__") or isinstance(member, property):
                continue
            if not callable(member):
                continue
            concrete_member = getattr(concrete_cls, name, None)
            assert callable(concrete_member), (
                f"{concrete_cls.__name__} missing callable method {name!r} "
                f"required by {proto_cls.__name__}"
            )
            assert inspect.iscoroutinefunction(
                concrete_member
            ) == inspect.iscoroutinefunction(member), (
                f"{concrete_cls.__name__}.{name} async/sync mismatch with "
                f"{proto_cls.__name__}.{name}"
            )

    def _check_actor(actor: _RobinRunActor) -> RobinRunActorProtocol:
        return actor

    def _check_run_state(run: _RobinRunState) -> RobinRunStateProtocol:
        return run

    def _check_ais_session(sess: _AisSessionState) -> AisToolHopSessionProtocol:
        return sess

    def _check_ais_build(sess: _AisBuildSession) -> AisToolHopSessionProtocol:
        return sess

    assert callable(_check_actor)
    assert callable(_check_run_state)
    assert callable(_check_ais_session)
    assert callable(_check_ais_build)

    def _make_minimal_dc(cls: type) -> Any:
        kwargs = {
            f.name: ""
            for f in dataclasses.fields(cls)
            if f.init
            and f.default is dataclasses.MISSING
            and f.default_factory is dataclasses.MISSING
        }
        return cls(**kwargs)

    from typing import cast

    import aiohttp

    from ve.gemini.robin.stream_decoder import _RobinStreamDecoder

    sample_run = _make_minimal_dc(_RobinRunState)
    sample_actor = _RobinRunActor(
        session_id="s",
        session_key="sk",
        boot_key="bk",
        full_key="fk",
        http_session=cast(aiohttp.ClientSession, None),
        response=None,
        iterator=None,
        decoder=_RobinStreamDecoder("cmp_test", 0, "gemini-test", run=sample_run),
        run=sample_run,
    )
    _assert_protocol_alignment(
        RobinRunActorProtocol,
        _RobinRunActor,
        sample_instance=sample_actor,
    )
    _assert_protocol_alignment(
        RobinRunStateProtocol,
        _RobinRunState,
        sample_instance=sample_run,
    )
    _assert_protocol_alignment(
        AisToolHopSessionProtocol,
        _AisSessionState,
        sample_instance=_make_minimal_dc(_AisSessionState),
    )
    _assert_protocol_alignment(
        AisToolHopSessionProtocol,
        _AisBuildSession,
        sample_instance=_make_minimal_dc(_AisBuildSession),
    )

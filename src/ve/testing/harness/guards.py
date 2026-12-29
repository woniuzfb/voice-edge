from __future__ import annotations

import asyncio
import ipaddress
import multiprocessing
import socket
import subprocess
import sys
import threading
import time
from collections.abc import AsyncIterator, Coroutine, Iterator
from contextlib import asynccontextmanager, contextmanager
from dataclasses import dataclass, field
from typing import Any, TypeVar

_T = TypeVar("_T")

_SUBPROCESS_GUARD_LOCK = threading.RLock()
_SUBPROCESS_GUARD_STACK: list[list[subprocess.Popen[Any]]] = []
_SUBPROCESS_GUARD_OWNER_TID: int | None = None
_SUBPROCESS_ORIG_POPEN_INIT: Any = None


def _is_allowed_host(host: Any) -> bool:
    if host is None or host == "":
        return True
    if isinstance(host, bytes):
        try:
            host = host.decode("ascii")
        except Exception:
            return False
    if not isinstance(host, str):
        return False
    cleaned = host.strip().lower()
    if cleaned in {"", "localhost", "localhost.localdomain"}:
        return True
    if "%" in cleaned:
        cleaned = cleaned.split("%", 1)[0]
    try:
        ip = ipaddress.ip_address(cleaned)
    except ValueError:
        return False
    if ip.is_loopback:
        return True
    if isinstance(ip, ipaddress.IPv6Address) and ip.ipv4_mapped is not None:
        return ip.ipv4_mapped.is_loopback
    return False


class NonLoopbackNetworkGuard:
    """Blocks non-loopback outbound connections and external DNS when network is not granted."""

    def __init__(self) -> None:
        self._active = False
        self._orig_create_connection: Any = None
        self._orig_connect: Any = None
        self._orig_connect_ex: Any = None
        self._orig_getaddrinfo: Any = None

    def __enter__(self) -> NonLoopbackNetworkGuard:
        if self._active:
            return self
        self._orig_create_connection = socket.create_connection
        self._orig_connect = socket.socket.connect
        self._orig_connect_ex = socket.socket.connect_ex
        self._orig_getaddrinfo = socket.getaddrinfo

        orig_create = self._orig_create_connection
        orig_connect = self._orig_connect
        orig_connect_ex = self._orig_connect_ex
        orig_getaddrinfo = self._orig_getaddrinfo

        def _guarded_create_connection(address: Any, *args: Any, **kwargs: Any) -> Any:
            host = address[0] if isinstance(address, tuple) and address else None
            if not _is_allowed_host(host):
                raise PermissionError(
                    f"Blocked non-loopback outbound connection to {address!r} "
                    "(test did not declare capabilities=('network',))"
                )
            return orig_create(address, *args, **kwargs)

        def _guarded_connect(sock: socket.socket, address: Any) -> Any:
            if sock.family == getattr(socket, "AF_UNIX", -1):
                return orig_connect(sock, address)
            if sock.family in (socket.AF_INET, socket.AF_INET6):
                host = address[0] if isinstance(address, tuple) and address else None
                if not _is_allowed_host(host):
                    raise PermissionError(
                        f"Blocked non-loopback socket.connect to {address!r} "
                        "(test did not declare capabilities=('network',))"
                    )
            return orig_connect(sock, address)

        def _guarded_connect_ex(sock: socket.socket, address: Any) -> Any:
            if sock.family == getattr(socket, "AF_UNIX", -1):
                return orig_connect_ex(sock, address)
            if sock.family in (socket.AF_INET, socket.AF_INET6):
                host = address[0] if isinstance(address, tuple) and address else None
                if not _is_allowed_host(host):
                    raise PermissionError(
                        f"Blocked non-loopback socket.connect_ex to {address!r} "
                        "(test did not declare capabilities=('network',))"
                    )
            return orig_connect_ex(sock, address)

        def _guarded_getaddrinfo(
            host: Any, port: Any, *args: Any, **kwargs: Any
        ) -> Any:
            if not _is_allowed_host(host):
                raise PermissionError(
                    f"Blocked external DNS lookup via getaddrinfo({host!r}, {port!r}) "
                    "(test did not declare capabilities=('network',))"
                )
            return orig_getaddrinfo(host, port, *args, **kwargs)

        for target, attr, replacement in (
            (socket, "create_connection", _guarded_create_connection),
            (socket.socket, "connect", _guarded_connect),
            (socket.socket, "connect_ex", _guarded_connect_ex),
            (socket, "getaddrinfo", _guarded_getaddrinfo),
        ):
            setattr(target, attr, replacement)
        self._active = True
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        if not self._active:
            return
        for target, attr, original in (
            (socket, "create_connection", self._orig_create_connection),
            (socket.socket, "connect", self._orig_connect),
            (socket.socket, "connect_ex", self._orig_connect_ex),
            (socket, "getaddrinfo", self._orig_getaddrinfo),
        ):
            setattr(target, attr, original)
        self._active = False


@dataclass(frozen=True)
class ResourceSnapshot:
    """Baseline resource snapshot captured immediately before a test case."""

    thread_idents: frozenset[int]
    thread_names: dict[int, str]
    mp_child_pids: frozenset[int] = frozenset()
    mp_child_names: dict[int, str] = field(default_factory=dict)


def capture_resource_snapshot() -> ResourceSnapshot:
    """Capture live threads and multiprocessing children before a test case runs."""
    threads = [t for t in threading.enumerate() if t.is_alive()]
    idents = frozenset(t.ident for t in threads if t.ident is not None)
    names = {t.ident: t.name for t in threads if t.ident is not None}

    mp_children = [
        p
        for p in multiprocessing.active_children()
        if p.is_alive() and p.pid is not None
    ]
    mp_pids = frozenset(p.pid for p in mp_children if p.pid is not None)
    mp_names = {p.pid: p.name for p in mp_children if p.pid is not None}
    return ResourceSnapshot(
        thread_idents=idents,
        thread_names=names,
        mp_child_pids=mp_pids,
        mp_child_names=mp_names,
    )


def assert_resource_delta_zero(
    baseline: ResourceSnapshot,
    *,
    test_id: str,
    grace_seconds: float = 0.25,
) -> None:
    """Assert no new live threads or multiprocessing children leaked past the case boundary."""
    deadline = time.monotonic() + grace_seconds
    while True:
        leaked_threads = [
            t
            for t in threading.enumerate()
            if t.is_alive()
            and t.ident is not None
            and t.ident not in baseline.thread_idents
        ]
        leaked_children = [
            p
            for p in multiprocessing.active_children()
            if p.is_alive()
            and p.pid is not None
            and p.pid not in baseline.mp_child_pids
        ]
        if not leaked_threads and not leaked_children:
            return
        if time.monotonic() >= deadline:
            problems: list[str] = []
            if leaked_threads:
                tdesc = ", ".join(
                    f"{t.name}(daemon={t.daemon})" for t in leaked_threads
                )
                problems.append(f"leaked {len(leaked_threads)} thread(s): {tdesc}")
            if leaked_children:
                pdesc = ", ".join(
                    f"{p.name}(pid={p.pid}, daemon={p.daemon})" for p in leaked_children
                )
                problems.append(
                    f"leaked {len(leaked_children)} multiprocessing child process(es): {pdesc}"
                )
                for p in leaked_children:
                    try:
                        p.terminate()
                    except Exception:
                        pass
                    try:
                        p.join(timeout=1.0)
                    except Exception:
                        pass
                    try:
                        still_alive = p.is_alive()
                    except Exception:
                        still_alive = False
                    if still_alive:
                        try:
                            p.kill()
                        except Exception:
                            pass
                        try:
                            p.join(timeout=1.0)
                        except Exception:
                            pass
            raise AssertionError(
                f"{test_id}: resource delta != 0 ({'; '.join(problems)})"
            )
        for t in leaked_threads:
            t.join(timeout=0.02)
        for p in leaked_children:
            p.join(timeout=0.02)


def _tracked_popen_init(self: subprocess.Popen[Any], *args: Any, **kwargs: Any) -> None:
    orig = _SUBPROCESS_ORIG_POPEN_INIT
    orig(self, *args, **kwargs)
    with _SUBPROCESS_GUARD_LOCK:
        if _SUBPROCESS_GUARD_STACK:
            _SUBPROCESS_GUARD_STACK[-1].append(self)


def _terminate_leaked_popen(proc: subprocess.Popen[Any]) -> None:
    try:
        proc.terminate()
    except Exception:
        pass
    try:
        proc.wait(timeout=1.0)
        return
    except Exception:
        pass
    try:
        proc.kill()
    except Exception:
        pass
    try:
        proc.wait(timeout=1.0)
    except Exception:
        pass


@contextmanager
def tracked_subprocess_guard(
    *, test_id: str = "tracked_subprocess_guard"
) -> Iterator[None]:
    """Track subprocess.Popen instances spawned inside the block and fail on leaked children.

    Contract:
        This guard patches ``subprocess.Popen.__init__`` globally and therefore
        requires a single-process serial test runner (matching ``ve.testing.runner``,
        ``ve.testing.cli``, ``--self-test``, and ``NonLoopbackNetworkGuard``).
        Same-thread nested reentrancy is supported via a module-level ``RLock``
        and active guard stack; concurrent entry from a different thread fails
        fast with ``RuntimeError``. Does not call ``os.waitpid(-1, os.WNOHANG)``.
    """
    global _SUBPROCESS_GUARD_OWNER_TID, _SUBPROCESS_ORIG_POPEN_INIT

    cur_tid = threading.get_ident()
    frame: list[subprocess.Popen[Any]] = []
    with _SUBPROCESS_GUARD_LOCK:
        if (
            _SUBPROCESS_GUARD_OWNER_TID is not None
            and _SUBPROCESS_GUARD_OWNER_TID != cur_tid
        ):
            raise RuntimeError(
                "tracked_subprocess_guard requires serial test execution "
                f"(held by thread {_SUBPROCESS_GUARD_OWNER_TID}, attempted by {cur_tid})"
            )
        if not _SUBPROCESS_GUARD_STACK:
            popen_cls: Any = subprocess.Popen
            _SUBPROCESS_ORIG_POPEN_INIT = popen_cls.__init__
            _SUBPROCESS_GUARD_OWNER_TID = cur_tid
            popen_cls.__init__ = _tracked_popen_init
        _SUBPROCESS_GUARD_STACK.append(frame)

    body_exc: BaseException | None = None
    try:
        yield
    except BaseException as exc:
        body_exc = exc
        raise
    finally:
        with _SUBPROCESS_GUARD_LOCK:
            if _SUBPROCESS_GUARD_STACK and _SUBPROCESS_GUARD_STACK[-1] is frame:
                _SUBPROCESS_GUARD_STACK.pop()
            elif frame in _SUBPROCESS_GUARD_STACK:
                _SUBPROCESS_GUARD_STACK.remove(frame)
            if not _SUBPROCESS_GUARD_STACK:
                if _SUBPROCESS_ORIG_POPEN_INIT is not None:
                    popen_cls_restore: Any = subprocess.Popen
                    popen_cls_restore.__init__ = _SUBPROCESS_ORIG_POPEN_INIT
                _SUBPROCESS_ORIG_POPEN_INIT = None
                _SUBPROCESS_GUARD_OWNER_TID = None

        leaked = [p for p in frame if p.poll() is None]
        leaked_descs: list[str] = []
        for proc in leaked:
            leaked_descs.append(f"pid={proc.pid} args={getattr(proc, 'args', None)!r}")
            _terminate_leaked_popen(proc)

        if leaked and body_exc is None:
            raise AssertionError(
                f"{test_id}: leaked {len(leaked)} subprocess(es): {'; '.join(leaked_descs)}"
            )


def _format_leaked_task_diagnostics(tasks: list[asyncio.Task[Any]]) -> str:
    parts: list[str] = []
    for task in tasks:
        frames = task.get_stack(limit=5)
        if frames:
            stack_summary = " -> ".join(
                f"{f.f_code.co_name}({f.f_code.co_filename}:{f.f_lineno})"
                for f in frames
            )
        else:
            stack_summary = "<no stack>"
        parts.append(f"{task.get_name()}[{stack_summary}]")
    return "; ".join(parts)


@asynccontextmanager
async def async_task_guard(
    *,
    test_id: str = "async_task_guard",
    cancel_timeout: float = 0.5,
) -> AsyncIterator[None]:
    """Assert no newly created asyncio tasks remain pending when exiting the block.

    Captures baseline pending tasks on entry and only flags delta tasks created
    within the guarded scope. Before raising ``AssertionError``, collects stack
    diagnostics, cancels all leaked tasks, and awaits bounded cleanup.
    """
    loop = asyncio.get_running_loop()
    current = asyncio.current_task(loop)
    baseline_tasks = {t for t in asyncio.all_tasks(loop) if not t.done()}
    body_exc: BaseException | None = None
    try:
        yield
    except BaseException as exc:
        body_exc = exc
        raise
    finally:
        leaked = [
            t
            for t in asyncio.all_tasks(loop)
            if not t.done() and t is not current and t not in baseline_tasks
        ]
        if leaked:
            diag = _format_leaked_task_diagnostics(leaked)
            for t in leaked:
                t.cancel()
            try:
                await asyncio.wait_for(
                    asyncio.gather(*leaked, return_exceptions=True),
                    timeout=cancel_timeout,
                )
            except asyncio.TimeoutError:
                pass
            if body_exc is None:
                raise AssertionError(
                    f"{test_id}: leaked {len(leaked)} pending asyncio task(s): {diag}"
                )


def run_async_with_task_guard(
    coro: Coroutine[Any, Any, _T],
    *,
    test_id: str = "run_async_with_task_guard",
    cancel_timeout: float = 0.5,
) -> _T:
    """Run a coroutine on a fresh event loop under ``async_task_guard``."""

    async def _runner() -> _T:
        async with async_task_guard(test_id=test_id, cancel_timeout=cancel_timeout):
            return await coro

    return asyncio.run(_runner())


def _cancel_and_clear_task_collection(coll: Any) -> None:
    if isinstance(coll, (set, list)):
        for task in list(coll):
            done_fn = getattr(task, "done", None)
            cancel_fn = getattr(task, "cancel", None)
            try:
                if callable(cancel_fn) and (not callable(done_fn) or not done_fn()):
                    cancel_fn()
            except Exception:
                pass
        coll.clear()


def cleanup_loaded_business_state() -> None:
    """Lazily clean up global registries on already-imported business modules only."""
    state_mod = sys.modules.get("ve.gemini.robin.state")
    if state_mod is not None:
        parked = getattr(state_mod, "_ROBIN_PARKED_STREAMS", None)
        if parked is not None and callable(getattr(parked, "clear", None)):
            parked.clear()
        active = getattr(state_mod, "_ROBIN_ACTIVE_RUNS", None)
        if isinstance(active, dict):
            active.clear()
        cache = getattr(state_mod, "_ROBIN_SESSION_STATE_CACHE", None)
        if isinstance(cache, dict):
            cache.clear()

    h2_mod = sys.modules.get("ve.gemini.robin.h2_mux")
    if h2_mod is not None:
        mux_cls = getattr(h2_mod, "_RobinHTTP2Mux", None)
        if mux_cls is not None:
            close_all = getattr(mux_cls, "close_all_live_nowait", None)
            if callable(close_all):
                try:
                    close_all()
                except Exception:
                    pass
            live_muxes = getattr(mux_cls, "_LIVE_MUXES", None)
            if isinstance(live_muxes, (set, list, dict)):
                live_muxes.clear()
            _cancel_and_clear_task_collection(
                getattr(mux_cls, "_LIVE_RELEASE_TASKS", None)
            )
        muxes = getattr(h2_mod, "_ROBIN_HTTP2_MUXES", None)
        if isinstance(muxes, dict):
            muxes.clear()

    actor_mod = sys.modules.get("ve.gemini.robin.actor")
    if actor_mod is not None:
        actor_cls = getattr(actor_mod, "_RobinRunActor", None)
        if actor_cls is not None:
            _cancel_and_clear_task_collection(
                getattr(actor_cls, "_LIVE_ERT_CLEANUP_TASKS", None)
            )

    relay_mod = sys.modules.get("ve.gemini.robin.relay_client")
    if relay_mod is not None:
        waiters = getattr(relay_mod, "_RELAY_HTTP_WAITERS", None)
        if isinstance(waiters, dict):
            waiters.clear()

    store_mod = sys.modules.get("ve.gemini.common.store")
    if store_mod is not None:
        dsh_store = getattr(store_mod, "_GEMINI_DSH_STORE", None)
        reset_fn = getattr(dsh_store, "reset_for_tests", None)
        if callable(reset_fn):
            try:
                reset_fn()
            except Exception:
                pass

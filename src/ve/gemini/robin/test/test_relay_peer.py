"""Deterministic offline tests for the local UDS Relay Peer Broker and RelayPeerClient."""

from __future__ import annotations

import asyncio
import base64
import json
import os
import shutil
import socket
import stat
import threading
import time
import uuid
from typing import cast

import ve.gemini.common.models as _m_ve_gemini_common_models
import ve.gemini.robin.projectors as _m_ve_gemini_robin_projectors
import ve.gemini.robin.relay_client as _m_ve_gemini_robin_relay_client
import ve.gemini.robin.relay_peer as _m_ve_gemini_robin_relay_peer
from ve.core.paths import _ve_patch_global
from ve.gemini.common.contracts import RobinRunActorProtocol
from ve.testing.registry import selftest


def _trp_setattr(obj: object, name: str, value: object) -> None:
    setattr(obj, name, value)


def _trp_path_exists(path: str) -> bool:
    return os.path.exists(path)


def _trp_is_symlink(path: str) -> bool:
    return os.path.islink(path)


def _trp_write_bytes(path: str, data: bytes) -> None:
    with open(path, "wb") as fp:
        fp.write(data)


def _trp_make_temp_dir(prefix: str = "vrp_") -> str:
    path = f"/tmp/{prefix}{uuid.uuid4().hex[:8]}"
    os.mkdir(path, 0o700)
    os.chmod(path, 0o700)
    return path


def _trp_save_env(keys: tuple[str, ...]) -> dict[str, str | None]:
    return {k: os.environ.get(k) for k in keys}


def _trp_restore_env(saved: dict[str, str | None]) -> None:
    for k, v in saved.items():
        if v is None:
            os.environ.pop(k, None)
        else:
            os.environ[k] = v


def _trp_reset_relay_state(local_run_ids: list[str] | None = None) -> None:
    _m_ve_gemini_robin_relay_client._relay_clear_active_run(None)
    _m_ve_gemini_robin_relay_client._RELAY_HTTP_WAITERS.clear()
    for rid in local_run_ids or []:
        _m_ve_gemini_common_models._ROBIN_ACTIVE_RUNS.pop(rid, None)


def _trp_sample_dsh_tools(desc_tag: str = "prod") -> list[dict[str, object]]:
    return [
        {
            "type": "function",
            "function": {
                "name": "read_image",
                "description": f"Read image ({desc_tag})",
                "parameters": {
                    "type": "object",
                    "properties": {"path": {"type": "string"}},
                    "required": ["path"],
                    "additionalProperties": False,
                },
            },
        },
        {
            "type": "function",
            "function": {
                "name": "read",
                "description": f"Read text ({desc_tag})",
                "parameters": {
                    "type": "object",
                    "properties": {"file": {"type": "string"}},
                    "required": ["file"],
                },
            },
        },
        {
            "type": "function",
            "function": {
                "name": "bash",
                "description": f"Run shell ({desc_tag})",
                "parameters": {
                    "type": "object",
                    "properties": {"cmd": {"type": "string"}},
                    "required": ["cmd"],
                },
            },
        },
    ]


def _trp_sample_mcp_tools(desc_tag: str = "peer") -> list[dict[str, object]]:
    return [
        {
            "name": "read_image",
            "description": f"Read image ({desc_tag})",
            "inputSchema": {
                "type": "object",
                "properties": {"path": {"type": "string"}},
                "required": ["path"],
                "additionalProperties": False,
            },
        },
        {
            "name": "read",
            "description": f"Read text ({desc_tag})",
            "inputSchema": {
                "type": "object",
                "properties": {"file": {"type": "string"}},
                "required": ["file"],
            },
        },
        {
            "name": "bash",
            "description": f"Run shell ({desc_tag})",
            "inputSchema": {
                "type": "object",
                "properties": {"cmd": {"type": "string"}},
                "required": ["cmd"],
            },
        },
    ]


class _trp_DummyDecoder:
    def __init__(self) -> None:
        self.is_completed = False
        self.announced_client_tool_ids: set[str] = set()
        self.pending_tool_calls: list[dict[str, object]] = []


class _trp_LocalResult:
    def __init__(self, response_dict: dict[str, object]) -> None:
        self.response_dict = response_dict


class _trp_FakeActor:
    def __init__(
        self,
        run: _m_ve_gemini_robin_projectors._RobinRunState,
        loop: asyncio.AbstractEventLoop,
        *,
        owner_tag: str = "prod",
    ) -> None:
        self.run = run
        self.loop = loop
        self.decoder = _trp_DummyDecoder()
        self.owner_tag = owner_tag
        self.calls: list[tuple[str, dict[str, object]]] = []
        self.command_status_calls: list[dict[str, object]] = []

    async def _relay_dispatch_tool_call(
        self,
        tool_name: str,
        tool_args: dict[str, object],
        job_id: str,
        ctx: dict[str, object],
    ) -> tuple[object | None, _trp_LocalResult]:
        _ = (job_id, ctx)
        self.calls.append((tool_name, dict(tool_args)))
        return None, _trp_LocalResult(
            {
                "owner": self.owner_tag,
                "tool": tool_name,
                "args": dict(tool_args),
            }
        )

    async def _relay_dispatch_command_status(
        self,
        tool_args: dict[str, object],
        job_id: str,
        ctx: dict[str, object],
    ) -> tuple[dict[str, object], str]:
        _ = (job_id, ctx)
        self.command_status_calls.append(dict(tool_args))
        return {"owner": self.owner_tag, "status": "done", "output": "ok"}, "done"

    async def _relay_release_carrier(
        self, job_id: str, *, build_snapshot: bool = False
    ) -> dict[str, object]:
        _ = (job_id, build_snapshot)
        return {"status": "done"}

    async def _relay_abort_tool_call(self, job_id: str) -> None:
        _ = job_id

    async def _relay_try_background(self, inv: object) -> dict[str, object] | None:
        _ = inv
        return None


def _trp_make_local_run(
    run_id: str,
    loop: asyncio.AbstractEventLoop,
    *,
    desc_tag: str = "prod",
) -> tuple[_m_ve_gemini_robin_projectors._RobinRunState, _trp_FakeActor]:
    dsh_tools = _trp_sample_dsh_tools(desc_tag)
    run = _m_ve_gemini_robin_projectors._RobinRunState(
        run_id=run_id,
        session_key=f"sess_{run_id}",
        client_session_id=f"csid_{run_id}",
        principal_id="principal_selftest",
        boot_key=f"boot_{run_id}",
        full_key=f"full_{run_id}",
        dsh_tools=dsh_tools,
    )
    actor = _trp_FakeActor(run, loop, owner_tag=desc_tag)
    _m_ve_gemini_common_models._ROBIN_ACTIVE_RUNS[run_id] = run
    _m_ve_gemini_robin_relay_client._relay_bind_active_run(
        run, cast(RobinRunActorProtocol, actor)
    )
    return run, actor


def _trp_parse_mcp_call_body(body: bytes) -> dict[str, object]:
    data = json.loads(body.decode("utf-8"))
    assert isinstance(data, dict)
    return data


@selftest("gemini.robin", inline=True)
def test_relay_peer_default_disabled_no_socket_created() -> None:
    """BUG_REPRO: Peer Broker is strictly disabled by default and creates 0700/0600 UDS only when enabled."""
    env_keys = (
        "VE_RELAY_PEER_ENABLED",
        "VE_RELAY_PEER_SOCKET_PATH",
        "VE_USER_TOOL_RELAY_ENABLED",
        "VE_USER_TOOL_RELAY_URL",
        "VE_USER_TOOL_RELAY_TOKEN",
    )
    saved = _trp_save_env(env_keys)
    tmp_root = f"/tmp/vrp_dis_{uuid.uuid4().hex[:8]}"
    sock_path = f"{tmp_root}/broker.sock"
    try:
        os.environ.pop("VE_RELAY_PEER_ENABLED", None)
        assert _m_ve_gemini_robin_relay_peer._relay_peer_enabled() is False
        os.environ["VE_RELAY_PEER_ENABLED"] = "0"
        assert _m_ve_gemini_robin_relay_peer._relay_peer_enabled() is False
        os.environ["VE_RELAY_PEER_SOCKET_PATH"] = sock_path
        os.environ["VE_USER_TOOL_RELAY_ENABLED"] = "1"
        os.environ["VE_USER_TOOL_RELAY_URL"] = "wss://127.0.0.1:9/ws"
        os.environ["VE_USER_TOOL_RELAY_TOKEN"] = "tok_test_disabled"

        async def _run() -> None:
            client = _m_ve_gemini_robin_relay_client._VoiceEdgeRelayClient()

            async def _fake_session_once(_url: str) -> None:
                assert not _trp_path_exists(tmp_root)
                assert not _trp_path_exists(sock_path)
                client._stop.set()

            _trp_setattr(client, "_session_once", _fake_session_once)
            await client._run_forever()
            assert client._peer_broker is None
            assert not _trp_path_exists(tmp_root)
            assert not _trp_path_exists(sock_path)

            os.environ["VE_RELAY_PEER_ENABLED"] = "1"
            assert _m_ve_gemini_robin_relay_peer._relay_peer_enabled() is True
            client2 = _m_ve_gemini_robin_relay_client._VoiceEdgeRelayClient()
            observed_serving = False

            async def _fake_session_enabled(_url: str) -> None:
                nonlocal observed_serving
                assert client2._peer_broker is not None
                observed_serving = client2._peer_broker.is_serving
                dir_st = os.lstat(tmp_root)
                sock_st = os.lstat(sock_path)
                assert stat.S_ISDIR(dir_st.st_mode)
                assert not stat.S_ISLNK(dir_st.st_mode)
                assert dir_st.st_uid == os.getuid()
                assert stat.S_IMODE(dir_st.st_mode) == 0o700
                assert stat.S_ISSOCK(sock_st.st_mode)
                assert not stat.S_ISLNK(sock_st.st_mode)
                assert sock_st.st_uid == os.getuid()
                assert stat.S_IMODE(sock_st.st_mode) == 0o600
                client2._stop.set()

            _trp_setattr(client2, "_session_once", _fake_session_enabled)
            await client2._run_forever()
            assert observed_serving is True
            assert client2._peer_broker is None
            assert not _trp_path_exists(sock_path)

        asyncio.run(_run())
    finally:
        _trp_restore_env(saved)
        _trp_reset_relay_state()
        shutil.rmtree(tmp_root, ignore_errors=True)


@selftest("gemini.robin", inline=True)
def test_relay_peer_uds_security_symlink_and_length_guard() -> None:
    """BUG_REPRO: Enforce UDS symlink/file/length/wide-parent guards, stale cleanup, and client checks."""
    tmp_priv = _trp_make_temp_dir("vrp_sec_")
    tmp_wide = f"/tmp/vrp_w_{uuid.uuid4().hex[:8]}"
    os.mkdir(tmp_wide, 0o755)
    os.chmod(tmp_wide, 0o755)
    try:

        async def _run() -> None:
            client = _m_ve_gemini_robin_relay_client._VoiceEdgeRelayClient()

            # 1. Relative path rejected
            b_rel = client._build_peer_broker("relative/broker.sock")
            try:
                await b_rel.start()
                raise AssertionError("expected ValueError for relative path")
            except ValueError:
                pass

            # 2. >103 byte path rejected
            overlong = f"{tmp_priv}/" + ("a" * 100) + ".sock"
            assert len(os.fsencode(overlong)) > 103
            b_long = client._build_peer_broker(overlong)
            try:
                await b_long.start()
                raise AssertionError("expected ValueError for overlong path")
            except ValueError:
                pass

            # 3. Wide-permission existing parent (/tmp or 0755 dir) rejected without chmod
            wide_sock = f"{tmp_wide}/b.sock"
            b_wide = client._build_peer_broker(wide_sock)
            try:
                await b_wide.start()
                raise AssertionError("expected PermissionError for 0755 parent")
            except PermissionError:
                pass
            assert stat.S_IMODE(os.lstat(tmp_wide).st_mode) == 0o755

            b_tmp_root = client._build_peer_broker(
                f"/tmp/vrp_root_{uuid.uuid4().hex[:6]}.sock"
            )
            try:
                await b_tmp_root.start()
                raise AssertionError("expected PermissionError for /tmp root parent")
            except PermissionError:
                pass

            # 4. Symlink target rejected
            link_target = f"{tmp_priv}/real.sock"
            sym_sock = f"{tmp_priv}/sym.sock"
            os.symlink(link_target, sym_sock)
            b_sym = client._build_peer_broker(sym_sock)
            try:
                await b_sym.start()
                raise AssertionError("expected PermissionError for symlink target")
            except PermissionError:
                pass
            assert _trp_is_symlink(sym_sock)

            # Client-side check also rejects symlink and regular file
            peer_sym = _m_ve_gemini_robin_relay_peer.RelayPeerClient(
                socket_path=sym_sock
            )
            try:
                await peer_sym.connect()
                raise AssertionError(
                    "expected PermissionError on client symlink connect"
                )
            except PermissionError:
                pass

            # 5. Regular file target rejected
            reg_file = f"{tmp_priv}/plain.sock"
            _trp_write_bytes(reg_file, b"not a socket")
            b_reg = client._build_peer_broker(reg_file)
            try:
                await b_reg.start()
                raise AssertionError("expected PermissionError for regular file target")
            except PermissionError:
                pass
            peer_reg = _m_ve_gemini_robin_relay_peer.RelayPeerClient(
                socket_path=reg_file
            )
            try:
                await peer_reg.connect()
                raise AssertionError(
                    "expected PermissionError on client regular file connect"
                )
            except PermissionError:
                pass

            # 6. Stale socket safely unlinked and taken over; active broker refuses hijack without unlinking
            stale_path = f"{tmp_priv}/live.sock"
            stale_sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
            stale_sock.bind(stale_path)
            stale_sock.close()
            assert _trp_path_exists(stale_path)

            b_live = client._build_peer_broker(stale_path)
            await b_live.start()
            try:
                assert b_live.is_serving
                st_live = os.lstat(stale_path)
                assert stat.S_IMODE(st_live.st_mode) == 0o600
                assert b_live._bound_inode == (st_live.st_dev, st_live.st_ino)
                b_dup = client._build_peer_broker(stale_path)
                try:
                    await b_dup.start()
                    raise AssertionError(
                        "expected OSError when hijacking active broker"
                    )
                except OSError:
                    pass
                assert _trp_path_exists(stale_path)
            finally:
                await b_live.close()
            assert not _trp_path_exists(stale_path)
            assert b_live._bound_inode is None
            assert b_live._bound_path == ""

            # 7. close() inode guard prevents unlinking replaced socket / regular file / symlink
            rep_sock_path = f"{tmp_priv}/rep_sock.sock"
            b_rep_sock = client._build_peer_broker(rep_sock_path)
            await b_rep_sock.start()
            st_orig_sock = os.lstat(rep_sock_path)
            orig_sock_inode = (st_orig_sock.st_dev, st_orig_sock.st_ino)
            assert b_rep_sock._bound_inode == orig_sock_inode
            other_sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
            try:
                os.unlink(rep_sock_path)
                other_sock.bind(rep_sock_path)
                st_new_sock = os.lstat(rep_sock_path)
                new_sock_inode = (st_new_sock.st_dev, st_new_sock.st_ino)
                assert new_sock_inode != orig_sock_inode
                await b_rep_sock.close()
                assert b_rep_sock._bound_inode is None
                assert b_rep_sock._bound_path == ""
                st_after_sock = os.lstat(rep_sock_path)
                assert stat.S_ISSOCK(st_after_sock.st_mode)
                assert (st_after_sock.st_dev, st_after_sock.st_ino) == new_sock_inode
            finally:
                other_sock.close()

            rep_file_path = f"{tmp_priv}/rep_file.sock"
            b_rep_file = client._build_peer_broker(rep_file_path)
            await b_rep_file.start()
            st_orig_file = os.lstat(rep_file_path)
            assert b_rep_file._bound_inode == (
                st_orig_file.st_dev,
                st_orig_file.st_ino,
            )
            os.unlink(rep_file_path)
            _trp_write_bytes(rep_file_path, b"replaced_regular_file")
            await b_rep_file.close()
            assert b_rep_file._bound_inode is None
            assert stat.S_ISREG(os.lstat(rep_file_path).st_mode)

            rep_sym_path = f"{tmp_priv}/rep_sym.sock"
            b_rep_sym = client._build_peer_broker(rep_sym_path)
            await b_rep_sym.start()
            st_orig_sym = os.lstat(rep_sym_path)
            assert b_rep_sym._bound_inode == (st_orig_sym.st_dev, st_orig_sym.st_ino)
            os.unlink(rep_sym_path)
            os.symlink(f"{tmp_priv}/nonexistent_target", rep_sym_path)
            await b_rep_sym.close()
            assert b_rep_sym._bound_inode is None
            assert _trp_is_symlink(rep_sym_path)

            # 8. _unlink_socket_safely(path, None) fail-safe skips symlink, regular file, and socket
            _m_ve_gemini_robin_relay_peer._RelayPeerBroker._unlink_socket_safely(
                rep_sym_path, None
            )
            assert _trp_is_symlink(rep_sym_path)
            _m_ve_gemini_robin_relay_peer._RelayPeerBroker._unlink_socket_safely(
                rep_file_path, None
            )
            assert stat.S_ISREG(os.lstat(rep_file_path).st_mode)
            fs_sock_path = f"{tmp_priv}/fs_none.sock"
            fs_sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
            try:
                fs_sock.bind(fs_sock_path)
                _m_ve_gemini_robin_relay_peer._RelayPeerBroker._unlink_socket_safely(
                    fs_sock_path, None
                )
                assert stat.S_ISSOCK(os.lstat(fs_sock_path).st_mode)
            finally:
                fs_sock.close()

            # 9. start() rollback symmetric guard: replaced target preserved, unreplaced socket cleaned
            orig_start_unix = asyncio.start_unix_server
            rb_neg_path = f"{tmp_priv}/rb_neg.sock"
            rb_pos_path = f"{tmp_priv}/rb_pos.sock"

            async def _fail_after_replace(*_args: object, **_kwargs: object) -> object:
                os.unlink(rb_neg_path)
                _trp_write_bytes(rb_neg_path, b"replaced_during_start")
                raise RuntimeError("injected start_unix_server failure (replaced)")

            async def _fail_without_replace(
                *_args: object, **_kwargs: object
            ) -> object:
                raise RuntimeError("injected start_unix_server failure (unreplaced)")

            try:
                _trp_setattr(asyncio, "start_unix_server", _fail_after_replace)
                b_rb_neg = client._build_peer_broker(rb_neg_path)
                try:
                    await b_rb_neg.start()
                    raise AssertionError("expected RuntimeError on start rollback neg")
                except RuntimeError:
                    pass
                assert b_rb_neg._bound_inode is None
                assert b_rb_neg._bound_path == ""
                assert stat.S_ISREG(os.lstat(rb_neg_path).st_mode)

                _trp_setattr(asyncio, "start_unix_server", _fail_without_replace)
                b_rb_pos = client._build_peer_broker(rb_pos_path)
                try:
                    await b_rb_pos.start()
                    raise AssertionError("expected RuntimeError on start rollback pos")
                except RuntimeError:
                    pass
                assert b_rb_pos._bound_inode is None
                assert b_rb_pos._bound_path == ""
                assert not _trp_path_exists(rb_pos_path)
            finally:
                _trp_setattr(asyncio, "start_unix_server", orig_start_unix)

        asyncio.run(_run())
    finally:
        _trp_reset_relay_state()
        shutil.rmtree(tmp_priv, ignore_errors=True)
        shutil.rmtree(tmp_wide, ignore_errors=True)


@selftest("gemini.robin", inline=True)
def test_relay_peer_multi_peer_and_prod_same_tool_zero_crosstalk() -> None:
    """BUG_REPRO: Prod + 2 peers with identical tools route with zero crosstalk, prod-first schema, and strict auth."""
    tmp_dir = _trp_make_temp_dir("vrp_mp_")
    sock_path = f"{tmp_dir}/b.sock"
    local_rids: list[str] = []
    orig_pq_wait = _m_ve_gemini_robin_relay_client._RELAY_PQ_WAIT_SECONDS
    try:
        _ve_patch_global("_RELAY_PQ_WAIT_SECONDS", 0.12)

        async def _run() -> None:
            loop = asyncio.get_running_loop()
            prod_run, prod_actor = _trp_make_local_run(
                "run_prod_mp", loop, desc_tag="prod_primary"
            )
            local_rids.append(prod_run.run_id)
            client = _m_ve_gemini_robin_relay_client._VoiceEdgeRelayClient()
            broker = client._build_peer_broker(sock_path)
            await broker.start()

            peer_a_calls: list[tuple[str, dict[str, object]]] = []
            peer_b_calls: list[tuple[str, dict[str, object]]] = []
            a_hold_started = asyncio.Event()
            a_hold_release = asyncio.Event()

            async def _handler_a(
                tool_name: str,
                arguments: dict[str, object],
                _cancel: asyncio.Event,
            ) -> tuple[dict[str, object], bool, list[dict[str, str]] | None]:
                peer_a_calls.append((tool_name, dict(arguments)))
                if arguments.get("path") == "/p/hold_forge.png":
                    a_hold_started.set()
                    await a_hold_release.wait()
                return (
                    {"owner": "peer_a", "tool": tool_name, "args": dict(arguments)},
                    False,
                    None,
                )

            async def _handler_b(
                tool_name: str,
                arguments: dict[str, object],
                _cancel: asyncio.Event,
            ) -> tuple[dict[str, object], bool, list[dict[str, str]] | None]:
                peer_b_calls.append((tool_name, dict(arguments)))
                return (
                    {"owner": "peer_b", "tool": tool_name, "args": dict(arguments)},
                    False,
                    None,
                )

            try:
                async with (
                    _m_ve_gemini_robin_relay_peer.RelayPeerClient(
                        socket_path=sock_path, peer_name="peer_a"
                    ) as peer_a,
                    _m_ve_gemini_robin_relay_peer.RelayPeerClient(
                        socket_path=sock_path, peer_name="peer_b"
                    ) as peer_b,
                ):
                    await peer_a.register_run(
                        "run_peer_a",
                        _trp_sample_mcp_tools("peer_a"),
                        _handler_a,
                        session_id="sess_peer_a",
                    )
                    await peer_b.register_run(
                        "run_peer_b",
                        _trp_sample_mcp_tools("peer_b"),
                        _handler_b,
                        session_id="sess_peer_b",
                    )

                    # 1. Merged catalog deduplicates with prod schema first + monotonic _ve_tl_id
                    merged = (
                        _m_ve_gemini_robin_relay_client._relay_merged_tool_catalog()
                    )
                    by_name = {str(t["name"]): t for t in merged}
                    assert "read_image" in by_name
                    assert "prod_primary" in str(by_name["read_image"]["description"])
                    tl1 = _m_ve_gemini_robin_relay_client._relay_alloc_tl_id()
                    tl2 = _m_ve_gemini_robin_relay_client._relay_alloc_tl_id()
                    tl3 = _m_ve_gemini_robin_relay_client._relay_alloc_tl_id()
                    assert (
                        tl1
                        and tl2
                        and tl3
                        and int(tl1[3:]) < int(tl2[3:]) < int(tl3[3:])
                    )

                    # 2. Announce PQ wire_call_ids for all three runs and call concurrently
                    prod_actor.decoder.announced_client_tool_ids.add("wid_prod_1")
                    await peer_a.announce_pq(
                        "run_peer_a",
                        tool_name="read_image",
                        call_id="wid_peer_a_1",
                        wait_ack=True,
                    )
                    await peer_b.announce_pq(
                        "run_peer_b",
                        tool_name="read_image",
                        call_id="wid_peer_b_1",
                        wait_ack=True,
                    )

                    meta_prod: dict[str, str] = {}
                    meta_a: dict[str, str] = {}
                    meta_b: dict[str, str] = {}
                    r_prod, r_a, r_b = await asyncio.gather(
                        _m_ve_gemini_robin_relay_client._relay_mcp_tools_call(
                            "read_image",
                            {
                                "path": "/p/prod.png",
                                "_ve_tl_id": tl1,
                                "_ve_wire_call_id": "wid_prod_1",
                            },
                            1,
                            http_id="h1",
                            connection_id="c1",
                            abort_evt=None,
                            route_meta=meta_prod,
                        ),
                        _m_ve_gemini_robin_relay_client._relay_mcp_tools_call(
                            "read_image",
                            {
                                "path": "/p/a.png",
                                "_ve_tl_id": tl2,
                                "_ve_wire_call_id": "wid_peer_a_1",
                            },
                            2,
                            http_id="h2",
                            connection_id="c2",
                            abort_evt=None,
                            route_meta=meta_a,
                        ),
                        _m_ve_gemini_robin_relay_client._relay_mcp_tools_call(
                            "read_image",
                            {
                                "path": "/p/b.png",
                                "_ve_tl_id": tl3,
                                "_ve_wire_call_id": "wid_peer_b_1",
                            },
                            3,
                            http_id="h3",
                            connection_id="c3",
                            abort_evt=None,
                            route_meta=meta_b,
                        ),
                    )
                    res_prod = _trp_parse_mcp_call_body(r_prod[2])["result"]
                    res_a = _trp_parse_mcp_call_body(r_a[2])["result"]
                    res_b = _trp_parse_mcp_call_body(r_b[2])["result"]
                    assert isinstance(res_prod, dict) and res_prod["isError"] is False
                    assert isinstance(res_a, dict) and res_a["isError"] is False
                    assert isinstance(res_b, dict) and res_b["isError"] is False
                    assert (
                        json.loads(res_prod["content"][0]["text"])["owner"]
                        == "prod_primary"
                    )
                    assert json.loads(res_a["content"][0]["text"])["owner"] == "peer_a"
                    assert json.loads(res_b["content"][0]["text"])["owner"] == "peer_b"
                    assert meta_a.get("session_id") == "sess_peer_a"
                    assert meta_b.get("session_id") == "sess_peer_b"
                    assert len(prod_actor.calls) == 1
                    assert len(peer_a_calls) == 1
                    assert len(peer_b_calls) == 1

                    # 3. command_status routes strictly to prod (never polluted by peers)
                    st_cs = await _m_ve_gemini_robin_relay_client._relay_mcp_tools_call(
                        "command_status",
                        {"CommandId": "cmd_1"},
                        4,
                        http_id="h4",
                        connection_id="c4",
                        abort_evt=None,
                    )
                    cs_res = _trp_parse_mcp_call_body(st_cs[2])["result"]
                    assert isinstance(cs_res, dict) and cs_res["isError"] is False
                    assert (
                        json.loads(cs_res["content"][0]["text"])["owner"]
                        == "prod_primary"
                    )

                    # 4. Ambiguous call without disambiguation fails closed (isError=True)
                    st_amb = (
                        await _m_ve_gemini_robin_relay_client._relay_mcp_tools_call(
                            "read_image",
                            {"path": "/p/amb.png"},
                            5,
                            http_id="h5",
                            connection_id="c5",
                            abort_evt=None,
                        )
                    )
                    amb_res = _trp_parse_mcp_call_body(st_amb[2])["result"]
                    assert isinstance(amb_res, dict) and amb_res["isError"] is True

                    # 5. Cross-peer ownership violation rejected
                    try:
                        await peer_b.update_tools(
                            "run_peer_a", _trp_sample_mcp_tools("hijack")
                        )
                        raise AssertionError(
                            "expected PermissionError on cross-peer update_tools"
                        )
                    except PermissionError:
                        pass
                    try:
                        await peer_b.unregister_run("run_peer_a")
                        raise AssertionError(
                            "expected PermissionError on cross-peer unregister_run"
                        )
                    except PermissionError:
                        pass

                    # 6. Cross-peer forged tools_result for a live inflight call is ignored
                    forge_task = asyncio.create_task(
                        _m_ve_gemini_robin_relay_client._relay_mcp_tools_call(
                            "read_image",
                            {"path": "/p/hold_forge.png", "_ve_tl_id": tl2},
                            60,
                            http_id="hf1",
                            connection_id="cf1",
                            abort_evt=None,
                        )
                    )
                    try:
                        await asyncio.wait_for(a_hold_started.wait(), timeout=2.0)
                        conn_a = broker._conns[peer_a.peer_id]
                        inflight_tokens = list(conn_a.inflight_calls.keys())
                        assert len(inflight_tokens) == 1
                        real_call_token = inflight_tokens[0]
                        assert (
                            real_call_token
                            in _m_ve_gemini_robin_relay_client._RELAY_HTTP_WAITERS
                        )
                        await peer_b._send_frame(
                            {
                                "type": "tools_result",
                                "call_token": real_call_token,
                                "result": {"owner": "forged"},
                                "is_error": False,
                            }
                        )
                        await peer_b.announce_pq(
                            "run_peer_b",
                            tool_name="read_image",
                            call_id="wid_forge_barrier",
                            wait_ack=True,
                        )
                        assert not forge_task.done()
                        assert (
                            real_call_token
                            in _m_ve_gemini_robin_relay_client._RELAY_HTTP_WAITERS
                        )
                        a_hold_release.set()
                        _st_fg, _h_fg, body_fg = await asyncio.wait_for(
                            forge_task, timeout=2.0
                        )
                        res_fg = _trp_parse_mcp_call_body(body_fg)["result"]
                        assert isinstance(res_fg, dict) and res_fg["isError"] is False
                        assert (
                            json.loads(res_fg["content"][0]["text"])["owner"]
                            == "peer_a"
                        )
                    finally:
                        a_hold_release.set()
                        if not forge_task.done():
                            forge_task.cancel()
                            await asyncio.gather(forge_task, return_exceptions=True)

                    # 7. Invalid params on peer run return JSON-RPC -32602
                    st_bad = (
                        await _m_ve_gemini_robin_relay_client._relay_mcp_tools_call(
                            "read_image",
                            {"_ve_tl_id": tl2},
                            6,
                            http_id="h6",
                            connection_id="c6",
                            abort_evt=None,
                        )
                    )
                    bad_body = _trp_parse_mcp_call_body(st_bad[2])
                    bad_err = bad_body.get("error")
                    assert isinstance(bad_err, dict)
                    assert bad_err["code"] == -32602
            finally:
                await broker.close()

        asyncio.run(_run())
    finally:
        _ve_patch_global("_RELAY_PQ_WAIT_SECONDS", orig_pq_wait)
        _trp_reset_relay_state(local_rids)
        shutil.rmtree(tmp_dir, ignore_errors=True)


@selftest("gemini.robin", inline=True)
def test_relay_peer_cancel_propagation_and_timeout_cleanup() -> None:
    """BUG_REPRO: Both abort_evt and tool timeout propagate cancel to peer and free all waiter slots."""
    tmp_dir = _trp_make_temp_dir("vrp_can_")
    sock_path = f"{tmp_dir}/b.sock"
    orig_wait_max = _m_ve_gemini_robin_relay_client.VE_RELAY_TOOL_WAIT_MAX_SECONDS
    try:

        async def _run() -> None:
            client = _m_ve_gemini_robin_relay_client._VoiceEdgeRelayClient()
            broker = client._build_peer_broker(sock_path)
            await broker.start()
            started_evt = asyncio.Event()
            cancel_observed = asyncio.Event()

            async def _blocking_handler(
                _tool_name: str,
                _arguments: dict[str, object],
                cancel_evt: asyncio.Event,
            ) -> tuple[dict[str, object], bool, list[dict[str, str]] | None]:
                started_evt.set()
                try:
                    await cancel_evt.wait()
                except asyncio.CancelledError:
                    cancel_observed.set()
                    raise
                cancel_observed.set()
                return {"status": "cancelled"}, True, None

            try:
                async with _m_ve_gemini_robin_relay_peer.RelayPeerClient(
                    socket_path=sock_path, peer_name="peer_cancel"
                ) as peer:
                    await peer.register_run(
                        "run_cancel",
                        _trp_sample_mcp_tools("peer_cancel"),
                        _blocking_handler,
                    )
                    # A. abort_evt propagation
                    abort_evt = asyncio.Event()
                    call_task = asyncio.create_task(
                        _m_ve_gemini_robin_relay_client._relay_mcp_tools_call(
                            "read_image",
                            {"path": "/p/slow.png"},
                            10,
                            http_id="hc1",
                            connection_id="cc1",
                            abort_evt=abort_evt,
                        )
                    )
                    await asyncio.wait_for(started_evt.wait(), timeout=2.0)
                    abort_evt.set()
                    status_code, _hdrs, body = await asyncio.wait_for(
                        call_task, timeout=2.0
                    )
                    assert status_code == 200
                    res = _trp_parse_mcp_call_body(body)["result"]
                    assert isinstance(res, dict) and res["isError"] is True
                    await asyncio.wait_for(cancel_observed.wait(), timeout=2.0)
                    assert len(_m_ve_gemini_robin_relay_client._RELAY_HTTP_WAITERS) == 0
                    for conn in broker._conns.values():
                        assert len(conn.inflight_calls) == 0

                    # B. Timeout propagation
                    started_evt.clear()
                    cancel_observed.clear()
                    _ve_patch_global("VE_RELAY_TOOL_WAIT_MAX_SECONDS", 0.12)
                    (
                        status_to,
                        _hdrs_to,
                        body_to,
                    ) = await _m_ve_gemini_robin_relay_client._relay_mcp_tools_call(
                        "read_image",
                        {"path": "/p/timeout.png"},
                        11,
                        http_id="hc2",
                        connection_id="cc2",
                        abort_evt=None,
                    )
                    assert status_to == 200
                    res_to = _trp_parse_mcp_call_body(body_to)["result"]
                    assert isinstance(res_to, dict) and res_to["isError"] is True
                    assert (
                        json.loads(res_to["content"][0]["text"])["status"] == "timeout"
                    )
                    await asyncio.wait_for(cancel_observed.wait(), timeout=2.0)
                    assert len(_m_ve_gemini_robin_relay_client._RELAY_HTTP_WAITERS) == 0
                    for conn in broker._conns.values():
                        assert len(conn.inflight_calls) == 0

                    # C. Hanging cancel_cb bounded timeout (timeout, http_abort, and CancelledError penetration)
                    peer_run = _m_ve_gemini_robin_relay_client._RELAY_PEER_RUNS[
                        "run_cancel"
                    ]
                    orig_cancel_cb = peer_run.cancel_cb
                    recorded_cancels: list[tuple[str, str, bool]] = []
                    all_hang_tokens: list[str] = []
                    cancel_entered = asyncio.Event()

                    async def _hanging_cancel_cb(call_token: str, reason: str) -> None:
                        in_waiters = (
                            call_token
                            in _m_ve_gemini_robin_relay_client._RELAY_HTTP_WAITERS
                        )
                        recorded_cancels.append((call_token, reason, in_waiters))
                        all_hang_tokens.append(call_token)
                        cancel_entered.set()
                        await asyncio.Event().wait()

                    _trp_setattr(peer_run, "cancel_cb", _hanging_cancel_cb)
                    try:
                        # C1. timeout path with hanging cancel_cb
                        started_evt.clear()
                        cancel_entered.clear()
                        recorded_cancels.clear()
                        _ve_patch_global("VE_RELAY_TOOL_WAIT_MAX_SECONDS", 0.08)
                        t0 = time.monotonic()
                        (
                            status_hto,
                            _hdrs_hto,
                            body_hto,
                        ) = await _m_ve_gemini_robin_relay_client._relay_mcp_tools_call(
                            "read_image",
                            {"path": "/p/hang_timeout.png"},
                            12,
                            http_id="hc3",
                            connection_id="cc3",
                            abort_evt=None,
                        )
                        elapsed_hto = time.monotonic() - t0
                        assert status_hto == 200
                        res_hto = _trp_parse_mcp_call_body(body_hto)["result"]
                        assert isinstance(res_hto, dict) and res_hto["isError"] is True
                        assert (
                            json.loads(res_hto["content"][0]["text"])["status"]
                            == "timeout"
                        )
                        assert len(recorded_cancels) == 1
                        assert recorded_cancels[0][1] == "timeout"
                        assert recorded_cancels[0][2] is False
                        assert 0.4 <= elapsed_hto < 1.5
                        assert (
                            len(_m_ve_gemini_robin_relay_client._RELAY_HTTP_WAITERS)
                            == 0
                        )

                        # C2. http_abort path with hanging cancel_cb (restore long timeout first)
                        _ve_patch_global(
                            "VE_RELAY_TOOL_WAIT_MAX_SECONDS", orig_wait_max
                        )
                        started_evt.clear()
                        cancel_entered.clear()
                        recorded_cancels.clear()
                        abort_evt_c2 = asyncio.Event()
                        task_c2 = asyncio.create_task(
                            _m_ve_gemini_robin_relay_client._relay_mcp_tools_call(
                                "read_image",
                                {"path": "/p/hang_abort.png"},
                                13,
                                http_id="hc4",
                                connection_id="cc4",
                                abort_evt=abort_evt_c2,
                            )
                        )
                        await asyncio.wait_for(started_evt.wait(), timeout=2.0)
                        t1 = time.monotonic()
                        abort_evt_c2.set()
                        status_hab, _hdrs_hab, body_hab = await asyncio.wait_for(
                            task_c2, timeout=2.0
                        )
                        elapsed_hab = time.monotonic() - t1
                        assert status_hab == 200
                        res_hab = _trp_parse_mcp_call_body(body_hab)["result"]
                        assert isinstance(res_hab, dict) and res_hab["isError"] is True
                        payload_hab = json.loads(res_hab["content"][0]["text"])
                        assert payload_hab["status"] == "cancelled"
                        assert "aborted" in str(payload_hab.get("error", "")).lower()
                        assert len(recorded_cancels) == 1
                        assert recorded_cancels[0][1] == "http_abort"
                        assert recorded_cancels[0][2] is False
                        assert 0.4 <= elapsed_hab < 1.5
                        assert (
                            len(_m_ve_gemini_robin_relay_client._RELAY_HTTP_WAITERS)
                            == 0
                        )

                        # C3. External CancelledError penetration while inside hanging cancel_cb
                        started_evt.clear()
                        cancel_entered.clear()
                        recorded_cancels.clear()
                        abort_evt_c3 = asyncio.Event()
                        task_c3 = asyncio.create_task(
                            _m_ve_gemini_robin_relay_client._relay_mcp_tools_call(
                                "read_image",
                                {"path": "/p/hang_pen.png"},
                                14,
                                http_id="hc5",
                                connection_id="cc5",
                                abort_evt=abort_evt_c3,
                            )
                        )
                        await asyncio.wait_for(started_evt.wait(), timeout=2.0)
                        abort_evt_c3.set()
                        await asyncio.wait_for(cancel_entered.wait(), timeout=2.0)
                        task_c3.cancel()
                        try:
                            await task_c3
                            raise AssertionError(
                                "expected CancelledError penetration from cancel_cb"
                            )
                        except asyncio.CancelledError:
                            pass
                        assert len(recorded_cancels) == 1
                        assert recorded_cancels[0][1] == "http_abort"
                        assert recorded_cancels[0][2] is False
                        assert (
                            len(_m_ve_gemini_robin_relay_client._RELAY_HTTP_WAITERS)
                            == 0
                        )
                    finally:
                        _trp_setattr(peer_run, "cancel_cb", orig_cancel_cb)
                        for hang_tok in all_hang_tokens:
                            await orig_cancel_cb(hang_tok, "test_cleanup")
                        deadline = time.monotonic() + 2.0
                        while time.monotonic() < deadline:
                            if all(
                                len(c.inflight_calls) == 0
                                for c in broker._conns.values()
                            ):
                                break
                            await asyncio.sleep(0.02)
                        for conn in broker._conns.values():
                            assert len(conn.inflight_calls) == 0

                    # D. Fix 1 tests: hanging dispatch_cb interrupted by abort_evt / timeout + UDS write lock timeout
                    orig_dispatch_cb = peer_run.dispatch_cb
                    dispatch_entered = asyncio.Event()

                    async def _hanging_dispatch_cb(
                        _call_token: str,
                        _run_id: str,
                        _tool_name: str,
                        _arguments: dict[str, object],
                        _wire_call_id: str,
                        _routed_by: str,
                        _timeout_s: float,
                    ) -> None:
                        dispatch_entered.set()
                        await asyncio.Event().wait()

                    _trp_setattr(peer_run, "dispatch_cb", _hanging_dispatch_cb)
                    try:
                        # D1. abort_evt interrupts hanging dispatch_cb promptly
                        _ve_patch_global(
                            "VE_RELAY_TOOL_WAIT_MAX_SECONDS", orig_wait_max
                        )
                        dispatch_entered.clear()
                        abort_d1 = asyncio.Event()
                        task_d1 = asyncio.create_task(
                            _m_ve_gemini_robin_relay_client._relay_mcp_tools_call(
                                "read_image",
                                {"path": "/p/hang_dispatch_abort.png"},
                                15,
                                http_id="hc6",
                                connection_id="cc6",
                                abort_evt=abort_d1,
                            )
                        )
                        await asyncio.wait_for(dispatch_entered.wait(), timeout=2.0)
                        t_d1 = time.monotonic()
                        abort_d1.set()
                        st_d1, _h_d1, body_d1 = await asyncio.wait_for(
                            task_d1, timeout=2.0
                        )
                        assert time.monotonic() - t_d1 < 1.0
                        assert st_d1 == 200
                        res_d1 = _trp_parse_mcp_call_body(body_d1)["result"]
                        assert isinstance(res_d1, dict) and res_d1["isError"] is True
                        assert (
                            json.loads(res_d1["content"][0]["text"])["status"]
                            == "cancelled"
                        )
                        assert (
                            len(_m_ve_gemini_robin_relay_client._RELAY_HTTP_WAITERS)
                            == 0
                        )

                        # D2. bounded timeout interrupts hanging dispatch_cb promptly
                        dispatch_entered.clear()
                        _ve_patch_global("VE_RELAY_TOOL_WAIT_MAX_SECONDS", 0.15)
                        t_d2 = time.monotonic()
                        (
                            st_d2,
                            _h_d2,
                            body_d2,
                        ) = await _m_ve_gemini_robin_relay_client._relay_mcp_tools_call(
                            "read_image",
                            {"path": "/p/hang_dispatch_timeout.png"},
                            16,
                            http_id="hc7",
                            connection_id="cc7",
                            abort_evt=None,
                        )
                        assert time.monotonic() - t_d2 < 1.0
                        assert st_d2 == 200
                        res_d2 = _trp_parse_mcp_call_body(body_d2)["result"]
                        assert isinstance(res_d2, dict) and res_d2["isError"] is True
                        assert (
                            json.loads(res_d2["content"][0]["text"])["status"]
                            == "timeout"
                        )
                        assert (
                            len(_m_ve_gemini_robin_relay_client._RELAY_HTTP_WAITERS)
                            == 0
                        )
                    finally:
                        _trp_setattr(peer_run, "dispatch_cb", orig_dispatch_cb)
                        _ve_patch_global(
                            "VE_RELAY_TOOL_WAIT_MAX_SECONDS", orig_wait_max
                        )

                    # D3. _relay_peer_write_frame write_lock timeout closes wedged writer, aborts transport, and raises ConnectionError
                    class _FakeTransport:
                        def __init__(self) -> None:
                            self.aborted = False

                        def abort(self) -> None:
                            self.aborted = True

                    class _FakeWedgedWriter:
                        def __init__(self) -> None:
                            self.closed = False
                            self.transport = _FakeTransport()

                        def is_closing(self) -> bool:
                            return self.closed

                        def close(self) -> None:
                            self.closed = True

                        def write(self, _data: bytes) -> None:
                            return None

                        async def drain(self) -> None:
                            await asyncio.Event().wait()

                    wedged_writer = _FakeWedgedWriter()
                    held_lock = asyncio.Lock()
                    await held_lock.acquire()
                    try:
                        try:
                            await _m_ve_gemini_robin_relay_peer._relay_peer_write_frame(
                                cast(asyncio.StreamWriter, wedged_writer),
                                held_lock,
                                {"type": "ping", "ts": 1.0},
                                65536,
                                write_timeout_s=0.05,
                            )
                            raise AssertionError(
                                "expected ConnectionError on write lock timeout"
                            )
                        except ConnectionError:
                            pass
                        assert wedged_writer.is_closing() is True
                        assert wedged_writer.transport.aborted is True
                    finally:
                        held_lock.release()

                    # R2-4 & R3-5: unlocked write_lock + wedged writer.drain() hits drain timeout branch, aborts transport, and releases lock
                    drain_writer = _FakeWedgedWriter()
                    free_lock = asyncio.Lock()
                    try:
                        await _m_ve_gemini_robin_relay_peer._relay_peer_write_frame(
                            cast(asyncio.StreamWriter, drain_writer),
                            free_lock,
                            {"type": "ping", "ts": 2.0},
                            65536,
                            write_timeout_s=0.05,
                        )
                        raise AssertionError(
                            "expected ConnectionError on writer.drain() timeout"
                        )
                    except ConnectionError as drain_exc:
                        assert "drain timed out" in str(drain_exc)
                    assert drain_writer.is_closing() is True
                    assert drain_writer.transport.aborted is True
                    assert free_lock.locked() is False

                    # R3-5: _relay_peer_write_frame rejects frames exceeding max_line_bytes (4096)
                    try:
                        await _m_ve_gemini_robin_relay_peer._relay_peer_write_frame(
                            cast(asyncio.StreamWriter, _FakeWedgedWriter()),
                            free_lock,
                            {"type": "ping", "pad": "z" * 5000},
                            4096,
                            write_timeout_s=0.05,
                        )
                        raise AssertionError(
                            "expected ValueError for frame exceeding max_line_bytes"
                        )
                    except ValueError as max_exc:
                        assert "exceeds max_line_bytes" in str(max_exc)
            finally:
                await broker.close()

        asyncio.run(_run())
    finally:
        _ve_patch_global("VE_RELAY_TOOL_WAIT_MAX_SECONDS", orig_wait_max)
        _trp_reset_relay_state()
        shutil.rmtree(tmp_dir, ignore_errors=True)


@selftest("gemini.robin", inline=True)
def test_relay_peer_disconnect_isolation_preserves_prod_and_other_peer() -> None:
    """BUG_REPRO: Peer A EOF cleans only Peer A and unblocks inflight calls; prod, Peer B, and write-fail short-circuit stay healthy."""
    tmp_dir = _trp_make_temp_dir("vrp_iso_")
    sock_path = f"{tmp_dir}/b.sock"
    local_rids: list[str] = []
    try:

        async def _run() -> None:
            loop = asyncio.get_running_loop()
            prod_run, prod_actor = _trp_make_local_run(
                "run_prod_iso", loop, desc_tag="prod_iso"
            )
            local_rids.append(prod_run.run_id)
            client = _m_ve_gemini_robin_relay_client._VoiceEdgeRelayClient()
            broker = client._build_peer_broker(sock_path)
            await broker.start()

            a_started = asyncio.Event()

            async def _handler_a(
                _tool_name: str,
                _arguments: dict[str, object],
                cancel_evt: asyncio.Event,
            ) -> tuple[dict[str, object], bool, list[dict[str, str]] | None]:
                a_started.set()
                await cancel_evt.wait()
                return {"owner": "peer_a"}, False, None

            async def _handler_b(
                tool_name: str,
                arguments: dict[str, object],
                _cancel_evt: asyncio.Event,
            ) -> tuple[dict[str, object], bool, list[dict[str, str]] | None]:
                return (
                    {"owner": "peer_b", "tool": tool_name, "args": dict(arguments)},
                    False,
                    None,
                )

            peer_a = _m_ve_gemini_robin_relay_peer.RelayPeerClient(
                socket_path=sock_path, peer_name="peer_a"
            )
            peer_b = _m_ve_gemini_robin_relay_peer.RelayPeerClient(
                socket_path=sock_path, peer_name="peer_b"
            )
            try:
                await peer_a.connect()
                await peer_b.connect()
                await peer_a.register_run(
                    "run_a_iso", _trp_sample_mcp_tools("a"), _handler_a
                )
                await peer_b.register_run(
                    "run_b_iso", _trp_sample_mcp_tools("b"), _handler_b
                )
                tl_a = _m_ve_gemini_robin_relay_client._relay_alloc_tl_id()
                tl_b = _m_ve_gemini_robin_relay_client._relay_alloc_tl_id()
                await peer_a.announce_pq(
                    "run_a_iso",
                    tool_name="read_image",
                    call_id="wid_a_iso",
                    wait_ack=True,
                )
                await peer_b.announce_pq(
                    "run_b_iso",
                    tool_name="read_image",
                    call_id="wid_b_iso",
                    wait_ack=True,
                )

                inflight_a = asyncio.create_task(
                    _m_ve_gemini_robin_relay_client._relay_mcp_tools_call(
                        "read_image",
                        {
                            "path": "/p/a.png",
                            "_ve_tl_id": tl_a,
                            "_ve_wire_call_id": "wid_a_iso",
                        },
                        20,
                        http_id="hi1",
                        connection_id="ci1",
                        abort_evt=None,
                    )
                )
                await asyncio.wait_for(a_started.wait(), timeout=2.0)

                # Abruptly close Peer A transport (EOF)
                await peer_a.close()
                _st_a, _h_a, body_a = await asyncio.wait_for(inflight_a, timeout=2.0)
                res_a = _trp_parse_mcp_call_body(body_a)["result"]
                assert isinstance(res_a, dict) and res_a["isError"] is True
                assert (
                    "disconnected" in json.loads(res_a["content"][0]["text"])["error"]
                )

                # Wait briefly for broker disconnect cleanup
                for _ in range(40):
                    if (
                        "run_a_iso"
                        not in _m_ve_gemini_robin_relay_client._RELAY_PEER_RUNS
                    ):
                        break
                    await asyncio.sleep(0.02)
                assert (
                    "run_a_iso" not in _m_ve_gemini_robin_relay_client._RELAY_PEER_RUNS
                )
                assert "run_b_iso" in _m_ve_gemini_robin_relay_client._RELAY_PEER_RUNS
                assert (
                    prod_run.run_id
                    in _m_ve_gemini_robin_relay_client._RELAY_ACTIVE_RUNS
                )
                assert tl_a not in _m_ve_gemini_robin_relay_client._RELAY_TL_TO_RUN

                # Peer B and Prod still work cleanly
                (
                    _st_b,
                    _h_b,
                    body_b,
                ) = await _m_ve_gemini_robin_relay_client._relay_mcp_tools_call(
                    "read_image",
                    {
                        "path": "/p/b.png",
                        "_ve_tl_id": tl_b,
                        "_ve_wire_call_id": "wid_b_iso",
                    },
                    21,
                    http_id="hi2",
                    connection_id="ci2",
                    abort_evt=None,
                )
                res_b = _trp_parse_mcp_call_body(body_b)["result"]
                assert isinstance(res_b, dict) and res_b["isError"] is False
                assert json.loads(res_b["content"][0]["text"])["owner"] == "peer_b"

                prod_actor.decoder.announced_client_tool_ids.add("wid_prod_iso")
                (
                    _st_p,
                    _h_p,
                    body_p,
                ) = await _m_ve_gemini_robin_relay_client._relay_mcp_tools_call(
                    "read_image",
                    {
                        "path": "/p/prod_after_eof.png",
                        "_ve_wire_call_id": "wid_prod_iso",
                    },
                    23,
                    http_id="hi_prod",
                    connection_id="ci_prod",
                    abort_evt=None,
                )
                res_p = _trp_parse_mcp_call_body(body_p)["result"]
                assert isinstance(res_p, dict) and res_p["isError"] is False
                assert json.loads(res_p["content"][0]["text"])["owner"] == "prod_iso"

                # Write-failure short-circuit: dispatch_cb raising ConnectionError returns immediately
                async def _failing_dispatch(
                    _tok: str,
                    _rid: str,
                    _tn: str,
                    _args: dict[str, object],
                    _wid: str,
                    _rb: str,
                    _to: float,
                ) -> None:
                    raise ConnectionError("broken pipe simulated")

                peer_b_state = _m_ve_gemini_robin_relay_client._RELAY_PEER_RUNS[
                    "run_b_iso"
                ]
                orig_b_dispatch = peer_b_state.dispatch_cb
                peer_b_state.dispatch_cb = _failing_dispatch
                t0 = time.monotonic()
                (
                    _st_wf,
                    _h_wf,
                    body_wf,
                ) = await _m_ve_gemini_robin_relay_client._relay_mcp_tools_call(
                    "read_image",
                    {"path": "/p/wf.png", "_ve_tl_id": tl_b},
                    22,
                    http_id="hi3",
                    connection_id="ci3",
                    abort_evt=None,
                )
                elapsed = time.monotonic() - t0
                assert elapsed < 1.0
                res_wf = _trp_parse_mcp_call_body(body_wf)["result"]
                assert isinstance(res_wf, dict) and res_wf["isError"] is True
                assert len(_m_ve_gemini_robin_relay_client._RELAY_HTTP_WAITERS) == 0

                # Fix 2 test: Broker EOF causes RelayPeerClient._read_loop to set _closed=True,
                # set inflight cancel_evt, clear _writer, and fail-fast subsequent control calls.
                peer_b_state.dispatch_cb = orig_b_dispatch
                b_eof_started = asyncio.Event()
                b_eof_cancelled = asyncio.Event()

                async def _handler_b_blocking(
                    _tool_name: str,
                    _arguments: dict[str, object],
                    cancel_evt: asyncio.Event,
                ) -> tuple[dict[str, object], bool, list[dict[str, str]] | None]:
                    b_eof_started.set()
                    try:
                        await cancel_evt.wait()
                    finally:
                        if cancel_evt.is_set():
                            b_eof_cancelled.set()
                    return {"owner": "peer_b_eof"}, True, None

                await peer_b.register_run(
                    "run_b_eof", _trp_sample_mcp_tools("b_eof"), _handler_b_blocking
                )
                tl_b_eof = _m_ve_gemini_robin_relay_client._relay_alloc_tl_id()
                await peer_b.announce_pq(
                    "run_b_eof",
                    tool_name="read_image",
                    call_id="wid_b_eof",
                    wait_ack=True,
                )
                inflight_b_eof = asyncio.create_task(
                    _m_ve_gemini_robin_relay_client._relay_mcp_tools_call(
                        "read_image",
                        {
                            "path": "/p/b_eof.png",
                            "_ve_tl_id": tl_b_eof,
                            "_ve_wire_call_id": "wid_b_eof",
                        },
                        23,
                        http_id="hi4",
                        connection_id="ci4",
                        abort_evt=None,
                    )
                )
                await asyncio.wait_for(b_eof_started.wait(), timeout=2.0)

                # Close broker so peer_b._read_loop receives EOF
                await broker.close()
                await asyncio.wait_for(b_eof_cancelled.wait(), timeout=2.0)
                await asyncio.wait_for(inflight_b_eof, timeout=2.0)
                for _ in range(40):
                    if peer_b._closed and peer_b._writer is None:
                        break
                    await asyncio.sleep(0.02)
                assert peer_b._closed is True
                assert peer_b._writer is None
                t_ff = time.monotonic()
                try:
                    await peer_b.unregister_run("run_b_eof")
                    raise AssertionError("expected ConnectionError after broker EOF")
                except ConnectionError:
                    pass
                assert time.monotonic() - t_ff < 0.5
            finally:
                await peer_a.close()
                await peer_b.close()
                await broker.close()

        asyncio.run(_run())
    finally:
        _trp_reset_relay_state(local_rids)
        shutil.rmtree(tmp_dir, ignore_errors=True)


@selftest("gemini.robin", inline=True)
def test_relay_peer_only_peer_and_prod_evict_preserves_peer_tl() -> None:
    """BUG_REPRO: Peer-only tools/list issues _ve_tl_id, and evicting the last prod run keeps peer _ve_tl_id alive."""
    tmp_dir = _trp_make_temp_dir("vrp_only_")
    sock_path = f"{tmp_dir}/b.sock"
    local_rids: list[str] = []
    try:

        async def _run() -> None:
            loop = asyncio.get_running_loop()
            client = _m_ve_gemini_robin_relay_client._VoiceEdgeRelayClient()
            broker = client._build_peer_broker(sock_path)
            await broker.start()

            unreg_call_started = asyncio.Event()
            unreg_call_release = asyncio.Event()

            async def _peer_handler(
                tool_name: str,
                arguments: dict[str, object],
                _cancel: asyncio.Event,
            ) -> tuple[dict[str, object], bool, list[dict[str, str]] | None]:
                req_path = arguments.get("path")
                if req_path == "/p/raise_exc.png":
                    raise RuntimeError("peer handler boom")
                if req_path == "/p/oversized.png":
                    return {"blob": "x" * 8192}, False, None
                if req_path == "/p/unserializable.png":
                    return {"bad": object()}, False, None
                if req_path == "/p/block_unreg.png":
                    unreg_call_started.set()
                    await unreg_call_release.wait()
                return (
                    {
                        "owner": "only_peer",
                        "tool": tool_name,
                        "path": req_path,
                    },
                    False,
                    None,
                )

            orig_oauth = _m_ve_gemini_robin_relay_client._RELAY_OAUTH_STORE

            class _FakeOAuthStore:
                def is_token_valid(self, token: str) -> bool:
                    return token == "tok_trp_tools_list"

            mcp_headers = {
                "content-type": "application/json",
                "accept": "application/json, text/event-stream",
                "authorization": "Bearer tok_trp_tools_list",
            }
            tools_list_body = json.dumps(
                {"jsonrpc": "2.0", "id": 100, "method": "tools/list"}
            ).encode("utf-8")

            _ve_patch_global("_RELAY_OAUTH_STORE", _FakeOAuthStore())
            try:
                # Item 5a: _relay_mcp_post tools/list with no active runs -> empty tools
                (
                    st_e,
                    _he,
                    raw_e,
                ) = await _m_ve_gemini_robin_relay_client._relay_mcp_post(
                    mcp_headers,
                    tools_list_body,
                    http_id="htl_empty",
                    connection_id="ctl_empty",
                    abort_evt=None,
                )
                assert st_e == 200
                res_e = json.loads(raw_e)["result"]
                assert res_e["tools"] == []

                async with _m_ve_gemini_robin_relay_peer.RelayPeerClient(
                    socket_path=sock_path, peer_name="only_peer"
                ) as peer:
                    await peer.register_run(
                        "run_only_peer",
                        _trp_sample_mcp_tools("only_peer"),
                        _peer_handler,
                    )
                    # Item 5b: _relay_mcp_post tools/list with peer-only run
                    (
                        st_p,
                        _hp,
                        raw_p,
                    ) = await _m_ve_gemini_robin_relay_client._relay_mcp_post(
                        mcp_headers,
                        tools_list_body,
                        http_id="htl_peer",
                        connection_id="ctl_peer",
                        abort_evt=None,
                    )
                    assert st_p == 200
                    tools_p = json.loads(raw_p)["result"]["tools"]
                    assert all(t.get("name") != "read_image" for t in tools_p)
                    rd_p = [t for t in tools_p if t.get("name") == "read"]
                    assert len(rd_p) == 1
                    tl_prop_p = rd_p[0]["inputSchema"]["properties"]["_ve_tl_id"]
                    assert isinstance(tl_prop_p.get("enum"), list)
                    assert len(tl_prop_p["enum"]) == 1
                    tl_peer = str(tl_prop_p["enum"][0])
                    assert tl_peer.startswith("tl_")
                    # Original registered peer tool dict must NOT be mutated with _ve_tl_id
                    orig_peer_rd = next(
                        t
                        for t in _m_ve_gemini_robin_relay_client._RELAY_PEER_RUNS[
                            "run_only_peer"
                        ].mcp_tools
                        if t.get("name") == "read"
                    )
                    orig_peer_schema = orig_peer_rd["inputSchema"]
                    assert isinstance(orig_peer_schema, dict)
                    orig_peer_props = orig_peer_schema.get("properties")
                    assert isinstance(orig_peer_props, dict)
                    assert "_ve_tl_id" not in orig_peer_props

                    (
                        _st1,
                        _h1,
                        b1,
                    ) = await _m_ve_gemini_robin_relay_client._relay_mcp_tools_call(
                        "read",
                        {"file": "/p/first.txt", "_ve_tl_id": tl_peer},
                        30,
                        http_id="ho1",
                        connection_id="co1",
                        abort_evt=None,
                    )
                    r1 = _trp_parse_mcp_call_body(b1)["result"]
                    assert isinstance(r1, dict) and r1["isError"] is False
                    assert json.loads(r1["content"][0]["text"])["owner"] == "only_peer"
                    assert (
                        _m_ve_gemini_robin_relay_client._RELAY_TL_TO_RUN.get(tl_peer)
                        == "run_only_peer"
                    )

                    # Add a local prod run: test Item 5c (prod+peer dedup via _relay_mcp_post) + Item 7a (register_run negative boundaries)
                    prod_run, _ = _trp_make_local_run(
                        "run_prod_tmp", loop, desc_tag="prod_tmp"
                    )
                    local_rids.append(prod_run.run_id)
                    (
                        st_pp,
                        _hpp,
                        raw_pp,
                    ) = await _m_ve_gemini_robin_relay_client._relay_mcp_post(
                        mcp_headers,
                        tools_list_body,
                        http_id="htl_pp",
                        connection_id="ctl_pp",
                        abort_evt=None,
                    )
                    assert st_pp == 200
                    tools_pp = json.loads(raw_pp)["result"]["tools"]
                    assert all(t.get("name") != "read_image" for t in tools_pp)
                    rd_pp = [t for t in tools_pp if t.get("name") == "read"]
                    assert len(rd_pp) == 1
                    assert "Read text (prod_tmp)" in str(rd_pp[0]["description"])
                    assert "only_peer" not in str(rd_pp[0]["description"])
                    tl_prop_pp = rd_pp[0]["inputSchema"]["properties"]["_ve_tl_id"]
                    assert (
                        isinstance(tl_prop_pp.get("enum"), list)
                        and len(tl_prop_pp["enum"]) == 1
                    )
                    assert "_ve_tl_id" not in orig_peer_props

                    # Item 7a: register_run negative boundaries (reserved list_mcp, _ve_tl_id in schema, prod/peer run_id collision)
                    try:
                        await peer.register_run(
                            "run_bad_list_mcp",
                            [
                                {
                                    "name": "list_mcp",
                                    "description": "bad",
                                    "inputSchema": {"type": "object", "properties": {}},
                                }
                            ],
                            _peer_handler,
                        )
                        raise AssertionError("expected ValueError for list_mcp tool")
                    except ValueError:
                        pass
                    assert (
                        "run_bad_list_mcp"
                        not in _m_ve_gemini_robin_relay_client._RELAY_PEER_RUNS
                    )

                    try:
                        await peer.register_run(
                            "run_bad_tl_schema",
                            [
                                {
                                    "name": "custom_tool",
                                    "description": "bad schema",
                                    "inputSchema": {
                                        "type": "object",
                                        "properties": {"_ve_tl_id": {"type": "string"}},
                                    },
                                }
                            ],
                            _peer_handler,
                        )
                        raise AssertionError("expected ValueError for _ve_tl_id schema")
                    except ValueError:
                        pass
                    assert (
                        "run_bad_tl_schema"
                        not in _m_ve_gemini_robin_relay_client._RELAY_PEER_RUNS
                    )

                    try:
                        await peer.register_run(
                            "run_prod_tmp",
                            _trp_sample_mcp_tools("collide_prod"),
                            _peer_handler,
                        )
                        raise AssertionError(
                            "expected ValueError for prod run_id collision"
                        )
                    except ValueError:
                        pass
                    assert (
                        "run_prod_tmp"
                        in _m_ve_gemini_robin_relay_client._RELAY_ACTIVE_RUNS
                    )
                    assert (
                        "run_prod_tmp"
                        not in _m_ve_gemini_robin_relay_client._RELAY_PEER_RUNS
                    )

                    async with _m_ve_gemini_robin_relay_peer.RelayPeerClient(
                        socket_path=sock_path, peer_name="peer_intruder"
                    ) as peer2:
                        try:
                            await peer2.register_run(
                                "run_only_peer",
                                _trp_sample_mcp_tools("collide_peer"),
                                _peer_handler,
                            )
                            raise AssertionError(
                                "expected PermissionError for peer run_id collision"
                            )
                        except PermissionError:
                            pass
                        assert (
                            _m_ve_gemini_robin_relay_client._RELAY_PEER_RUNS[
                                "run_only_peer"
                            ].peer_id
                            == peer.peer_id
                        )

                        # R2-6: cross-peer announce_pq rejection without polluting _RELAY_PQ_ANNOUNCEMENTS
                        try:
                            await peer2.announce_pq(
                                "run_only_peer",
                                tool_name="read_image",
                                call_id="wid_forged_pq",
                                wait_ack=True,
                            )
                            raise AssertionError(
                                "expected PermissionError for cross-peer announce_pq"
                            )
                        except PermissionError:
                            pass
                        assert not any(
                            a.call_id == "wid_forged_pq"
                            for a in _m_ve_gemini_robin_relay_client._RELAY_PQ_ANNOUNCEMENTS
                        )

                        # Item 6: retire_pq cross-peer rejection & positive retirement
                        await peer.announce_pq(
                            "run_only_peer",
                            tool_name="read_image",
                            call_id="wid_retire_1",
                            wait_ack=True,
                        )
                        assert any(
                            a.call_id == "wid_retire_1"
                            for a in _m_ve_gemini_robin_relay_client._RELAY_PQ_ANNOUNCEMENTS
                        )
                        try:
                            await peer2.retire_pq(
                                "run_only_peer",
                                call_id="wid_retire_1",
                                wait_ack=True,
                            )
                            raise AssertionError(
                                "expected PermissionError for cross-peer retire_pq"
                            )
                        except PermissionError:
                            pass
                        assert any(
                            a.call_id == "wid_retire_1"
                            for a in _m_ve_gemini_robin_relay_client._RELAY_PQ_ANNOUNCEMENTS
                        )
                        await peer.retire_pq(
                            "run_only_peer",
                            call_id="wid_retire_1",
                            wait_ack=True,
                        )
                        assert not any(
                            a.call_id == "wid_retire_1"
                            for a in _m_ve_gemini_robin_relay_client._RELAY_PQ_ANNOUNCEMENTS
                        )

                    # Evict local prod run: peer's _ve_tl_id must remain intact
                    _m_ve_gemini_robin_relay_client._relay_clear_active_run(prod_run)
                    assert (
                        tl_peer in _m_ve_gemini_robin_relay_client._RELAY_ISSUED_TL_IDS
                    )
                    assert (
                        _m_ve_gemini_robin_relay_client._RELAY_TL_TO_RUN.get(tl_peer)
                        == "run_only_peer"
                    )

                    (
                        _st2,
                        _h2,
                        b2,
                    ) = await _m_ve_gemini_robin_relay_client._relay_mcp_tools_call(
                        "read_image",
                        {"path": "/p/second.png", "_ve_tl_id": tl_peer},
                        31,
                        http_id="ho2",
                        connection_id="co2",
                        abort_evt=None,
                    )
                    r2 = _trp_parse_mcp_call_body(b2)["result"]
                    assert isinstance(r2, dict) and r2["isError"] is False
                    assert (
                        json.loads(r2["content"][0]["text"])["path"] == "/p/second.png"
                    )

                    # Item 6: update_tools positive add (echo_peer) & remove (bash)
                    updated_tools: list[dict[str, object]] = [
                        {
                            "name": "read_image",
                            "description": "Read image (updated)",
                            "inputSchema": {
                                "type": "object",
                                "properties": {"path": {"type": "string"}},
                                "required": ["path"],
                            },
                        },
                        {
                            "name": "echo_peer",
                            "description": "Echo tool added via update_tools",
                            "inputSchema": {
                                "type": "object",
                                "properties": {"path": {"type": "string"}},
                                "required": ["path"],
                            },
                        },
                    ]
                    await peer.update_tools("run_only_peer", updated_tools)
                    cat_u = _m_ve_gemini_robin_relay_client._relay_merged_tool_catalog()
                    cat_names = {str(t.get("name") or "") for t in cat_u}
                    assert "echo_peer" in cat_names and "bash" not in cat_names

                    (
                        _st_echo,
                        _h_echo,
                        b_echo,
                    ) = await _m_ve_gemini_robin_relay_client._relay_mcp_tools_call(
                        "echo_peer",
                        {"path": "/p/echo.txt", "_ve_tl_id": tl_peer},
                        32,
                        http_id="ho3",
                        connection_id="co3",
                        abort_evt=None,
                    )
                    r_echo = _trp_parse_mcp_call_body(b_echo)["result"]
                    assert isinstance(r_echo, dict) and r_echo["isError"] is False
                    assert (
                        json.loads(r_echo["content"][0]["text"])["tool"] == "echo_peer"
                    )

                    (
                        _st_rm,
                        _h_rm,
                        b_rm,
                    ) = await _m_ve_gemini_robin_relay_client._relay_mcp_tools_call(
                        "bash",
                        {"cmd": "echo hi", "_ve_tl_id": tl_peer},
                        33,
                        http_id="ho4",
                        connection_id="co4",
                        abort_evt=None,
                    )
                    err_rm = _trp_parse_mcp_call_body(b_rm).get("error")
                    assert isinstance(err_rm, dict) and err_rm["code"] == -32602

                    # R2-8a: update_tools rejects reserved tool name (list_mcp) & reserved schema field (_ve_tl_id)
                    try:
                        await peer.update_tools(
                            "run_only_peer",
                            [
                                {
                                    "name": "list_mcp",
                                    "description": "Reserved name",
                                    "inputSchema": {"type": "object", "properties": {}},
                                }
                            ],
                        )
                        raise AssertionError(
                            "expected ValueError for reserved tool name list_mcp in update_tools"
                        )
                    except ValueError:
                        pass
                    try:
                        await peer.update_tools(
                            "run_only_peer",
                            [
                                {
                                    "name": "bad_schema_tool",
                                    "description": "Reserved schema field",
                                    "inputSchema": {
                                        "type": "object",
                                        "properties": {
                                            "_ve_tl_id": {"type": "string"},
                                        },
                                    },
                                }
                            ],
                        )
                        raise AssertionError(
                            "expected ValueError for reserved _ve_tl_id field in update_tools"
                        )
                    except ValueError:
                        pass
                    cat_after_bad = (
                        _m_ve_gemini_robin_relay_client._relay_merged_tool_catalog()
                    )
                    cat_after_bad_names = {
                        str(t.get("name") or "") for t in cat_after_bad
                    }
                    assert cat_after_bad_names == {"read_image", "echo_peer"}

                    # R2-8b: uncaught handler exception returns isError=True and preserves connection
                    (
                        _st_exc,
                        _h_exc,
                        b_exc,
                    ) = await _m_ve_gemini_robin_relay_client._relay_mcp_tools_call(
                        "read_image",
                        {"path": "/p/raise_exc.png", "_ve_tl_id": tl_peer},
                        331,
                        http_id="ho_exc",
                        connection_id="co_exc",
                        abort_evt=None,
                    )
                    r_exc = _trp_parse_mcp_call_body(b_exc)["result"]
                    assert isinstance(r_exc, dict) and r_exc["isError"] is True
                    assert "peer handler boom" in str(r_exc["content"][0]["text"])

                    (
                        _st_ok_after,
                        _h_ok_after,
                        b_ok_after,
                    ) = await _m_ve_gemini_robin_relay_client._relay_mcp_tools_call(
                        "read_image",
                        {"path": "/p/after_exc.png", "_ve_tl_id": tl_peer},
                        332,
                        http_id="ho_after_exc",
                        connection_id="co_after_exc",
                        abort_evt=None,
                    )
                    r_ok_after = _trp_parse_mcp_call_body(b_ok_after)["result"]
                    assert (
                        isinstance(r_ok_after, dict) and r_ok_after["isError"] is False
                    )
                    assert (
                        json.loads(r_ok_after["content"][0]["text"])["path"]
                        == "/p/after_exc.png"
                    )

                    # R3-5 Group 2: _run_tool_call oversized (ValueError) & unserializable (TypeError) fallback (<1s) + connection stays alive
                    orig_peer_max = peer._max_line_bytes
                    peer._max_line_bytes = 4096
                    try:
                        t_ov = time.monotonic()
                        (
                            _st_ov,
                            _h_ov,
                            b_ov,
                        ) = await _m_ve_gemini_robin_relay_client._relay_mcp_tools_call(
                            "read_image",
                            {"path": "/p/oversized.png", "_ve_tl_id": tl_peer},
                            334,
                            http_id="ho_ov",
                            connection_id="co_ov",
                            abort_evt=None,
                        )
                        assert time.monotonic() - t_ov < 1.0
                        r_ov = _trp_parse_mcp_call_body(b_ov)["result"]
                        assert isinstance(r_ov, dict) and r_ov["isError"] is True
                        assert "peer tool result encode error" in str(
                            r_ov["content"][0]["text"]
                        )

                        t_uns = time.monotonic()
                        (
                            _st_uns,
                            _h_uns,
                            b_uns,
                        ) = await _m_ve_gemini_robin_relay_client._relay_mcp_tools_call(
                            "read_image",
                            {"path": "/p/unserializable.png", "_ve_tl_id": tl_peer},
                            335,
                            http_id="ho_uns",
                            connection_id="co_uns",
                            abort_evt=None,
                        )
                        assert time.monotonic() - t_uns < 1.0
                        r_uns = _trp_parse_mcp_call_body(b_uns)["result"]
                        assert isinstance(r_uns, dict) and r_uns["isError"] is True
                        assert "peer tool result encode error" in str(
                            r_uns["content"][0]["text"]
                        )
                    finally:
                        peer._max_line_bytes = orig_peer_max

                    # Same connection remains alive after encode errors
                    (
                        _st_alive,
                        _h_alive,
                        b_alive,
                    ) = await _m_ve_gemini_robin_relay_client._relay_mcp_tools_call(
                        "read_image",
                        {"path": "/p/after_encode_err.png", "_ve_tl_id": tl_peer},
                        336,
                        http_id="ho_alive",
                        connection_id="co_alive",
                        abort_evt=None,
                    )
                    r_alive = _trp_parse_mcp_call_body(b_alive)["result"]
                    assert isinstance(r_alive, dict) and r_alive["isError"] is False
                    assert (
                        json.loads(r_alive["content"][0]["text"])["path"]
                        == "/p/after_encode_err.png"
                    )

                    # R3-5 Group 3: raw UDS protocol violations (pre-hello business frame, malformed JSON, oversized line)
                    raw_r1, raw_w1 = await asyncio.open_unix_connection(sock_path)
                    try:
                        raw_w1.write(
                            b'{"type":"register_run","req_id":"r_bad","run_id":"rogue","tools":[]}\n'
                        )
                        await raw_w1.drain()
                        assert (
                            await asyncio.wait_for(raw_r1.readline(), timeout=2.0)
                            == b""
                        )
                    finally:
                        raw_w1.close()
                        await raw_w1.wait_closed()

                    raw_r2, raw_w2 = await asyncio.open_unix_connection(sock_path)
                    try:
                        raw_w2.write(b"not-valid-json{{{\n")
                        await raw_w2.drain()
                        assert (
                            await asyncio.wait_for(raw_r2.readline(), timeout=2.0)
                            == b""
                        )
                    finally:
                        raw_w2.close()
                        await raw_w2.wait_closed()

                    orig_broker_max = broker._max_line_bytes
                    broker._max_line_bytes = 4096
                    try:
                        raw_r3, raw_w3 = await asyncio.open_unix_connection(sock_path)
                        try:
                            raw_w3.write(
                                b'{"type":"hello","protocol":1,"peer_name":"'
                                + b"x" * 5000
                                + b'"}\n'
                            )
                            await raw_w3.drain()
                            assert (
                                await asyncio.wait_for(raw_r3.readline(), timeout=2.0)
                                == b""
                            )
                        finally:
                            raw_w3.close()
                            await raw_w3.wait_closed()
                    finally:
                        broker._max_line_bytes = orig_broker_max

                    # Healthy peer remains completely unaffected after rogue UDS connections
                    (
                        _st_h,
                        _h_h,
                        b_h,
                    ) = await _m_ve_gemini_robin_relay_client._relay_mcp_tools_call(
                        "read_image",
                        {"path": "/p/after_rogue.png", "_ve_tl_id": tl_peer},
                        337,
                        http_id="ho_h",
                        connection_id="co_h",
                        abort_evt=None,
                    )
                    r_h = _trp_parse_mcp_call_body(b_h)["result"]
                    assert isinstance(r_h, dict) and r_h["isError"] is False
                    assert (
                        json.loads(r_h["content"][0]["text"])["path"]
                        == "/p/after_rogue.png"
                    )

                    # Item 6 & R2-5: unregister_run positive cleanup (incl. in-flight call) + connection reuse
                    await peer.announce_pq(
                        "run_only_peer",
                        tool_name="read_image",
                        call_id="wid_unreg_1",
                        wait_ack=True,
                    )
                    inflight_unreg_task = asyncio.create_task(
                        _m_ve_gemini_robin_relay_client._relay_mcp_tools_call(
                            "read_image",
                            {"path": "/p/block_unreg.png", "_ve_tl_id": tl_peer},
                            333,
                            http_id="ho_unreg_inflight",
                            connection_id="co_unreg_inflight",
                            abort_evt=None,
                        )
                    )
                    try:
                        await asyncio.wait_for(unreg_call_started.wait(), timeout=2.0)
                        await peer.unregister_run("run_only_peer")
                        (
                            _st_unreg,
                            _h_unreg,
                            b_unreg,
                        ) = await asyncio.wait_for(inflight_unreg_task, timeout=2.0)
                    finally:
                        unreg_call_release.set()
                        if not inflight_unreg_task.done():
                            inflight_unreg_task.cancel()
                            try:
                                await inflight_unreg_task
                            except BaseException:
                                pass
                    r_unreg = _trp_parse_mcp_call_body(b_unreg)["result"]
                    assert isinstance(r_unreg, dict) and r_unreg["isError"] is True
                    assert "unregistered" in str(r_unreg["content"][0]["text"]).lower()
                    assert len(_m_ve_gemini_robin_relay_client._RELAY_HTTP_WAITERS) == 0
                    assert all(
                        len(conn.inflight_calls) == 0 for conn in broker._conns.values()
                    )
                    assert (
                        "run_only_peer"
                        not in _m_ve_gemini_robin_relay_client._RELAY_PEER_RUNS
                    )
                    assert (
                        tl_peer not in _m_ve_gemini_robin_relay_client._RELAY_TL_TO_RUN
                    )
                    assert not any(
                        a.call_id == "wid_unreg_1"
                        for a in _m_ve_gemini_robin_relay_client._RELAY_PQ_ANNOUNCEMENTS
                    )
                    await peer.register_run(
                        "run_only_peer_reused",
                        _trp_sample_mcp_tools("reused"),
                        _peer_handler,
                    )
                    tl_reused = _m_ve_gemini_robin_relay_client._relay_alloc_tl_id()
                    (
                        _st_re,
                        _h_re,
                        b_re,
                    ) = await _m_ve_gemini_robin_relay_client._relay_mcp_tools_call(
                        "read_image",
                        {"path": "/p/reused.png", "_ve_tl_id": tl_reused},
                        34,
                        http_id="ho5",
                        connection_id="co5",
                        abort_evt=None,
                    )
                    r_re = _trp_parse_mcp_call_body(b_re)["result"]
                    assert isinstance(r_re, dict) and r_re["isError"] is False
                    assert (
                        json.loads(r_re["content"][0]["text"])["path"]
                        == "/p/reused.png"
                    )
            finally:
                _ve_patch_global("_RELAY_OAUTH_STORE", orig_oauth)
                await broker.close()

        asyncio.run(_run())
    finally:
        _trp_reset_relay_state(local_rids)
        shutil.rmtree(tmp_dir, ignore_errors=True)


@selftest("gemini.robin", inline=True)
def test_relay_peer_absent_zero_regression() -> None:
    """PRESERVATION: Without any peer APIs or peer runs, baseline local Relay routing and errors are unchanged."""
    local_rids: list[str] = []
    try:

        async def _run() -> None:
            loop = asyncio.get_running_loop()
            # No active runs: tools/list empty and tools/call returns isError=True
            assert _m_ve_gemini_robin_relay_client._relay_merged_tool_catalog() == []
            assert _m_ve_gemini_robin_relay_client._relay_alloc_tl_id() == ""
            _s0, _h0, b0 = await _m_ve_gemini_robin_relay_client._relay_mcp_tools_call(
                "read_image",
                {"path": "/p/none.png"},
                40,
                http_id="hz0",
                connection_id="cz0",
                abort_evt=None,
            )
            r0 = _trp_parse_mcp_call_body(b0)["result"]
            assert isinstance(r0, dict) and r0["isError"] is True

            # Single local run: catalog, _ve_tl_id, call, and unknown tool -32602
            prod_run, prod_actor = _trp_make_local_run(
                "run_pres_only", loop, desc_tag="pres"
            )
            local_rids.append(prod_run.run_id)
            cat = _m_ve_gemini_robin_relay_client._relay_merged_tool_catalog()
            assert any(t.get("name") == "read_image" for t in cat)
            tl = _m_ve_gemini_robin_relay_client._relay_alloc_tl_id()
            assert tl.startswith("tl_")

            _s1, _h1, b1 = await _m_ve_gemini_robin_relay_client._relay_mcp_tools_call(
                "read_image",
                {"path": "/p/ok.png", "_ve_tl_id": tl},
                41,
                http_id="hz1",
                connection_id="cz1",
                abort_evt=None,
            )
            r1 = _trp_parse_mcp_call_body(b1)["result"]
            assert isinstance(r1, dict) and r1["isError"] is False
            assert json.loads(r1["content"][0]["text"])["owner"] == "pres"
            assert len(prod_actor.calls) == 1

            _s2, _h2, b2 = await _m_ve_gemini_robin_relay_client._relay_mcp_tools_call(
                "nonexistent_tool",
                {"_ve_tl_id": tl},
                42,
                http_id="hz2",
                connection_id="cz2",
                abort_evt=None,
            )
            err2 = _trp_parse_mcp_call_body(b2).get("error")
            assert isinstance(err2, dict) and err2["code"] == -32602

            _m_ve_gemini_robin_relay_client._relay_clear_active_run(prod_run)
            assert _m_ve_gemini_robin_relay_client._relay_alloc_tl_id() == ""

        asyncio.run(_run())
    finally:
        _trp_reset_relay_state(local_rids)


@selftest("gemini.robin", inline=True)
def test_relay_peer_image_payload_roundtrip_and_zero_task_leak() -> None:
    """REGRESSION: >64 KiB base64 image roundtrip, WSS reconnect survival, bounded _relay_stop_client, zero task leak."""
    env_keys = (
        "VE_RELAY_PEER_ENABLED",
        "VE_RELAY_PEER_SOCKET_PATH",
        "VE_USER_TOOL_RELAY_ENABLED",
        "VE_USER_TOOL_RELAY_URL",
        "VE_USER_TOOL_RELAY_TOKEN",
    )
    saved = _trp_save_env(env_keys)
    tmp_dir = _trp_make_temp_dir("vrp_img_")
    sock_path = f"{tmp_dir}/b.sock"
    orig_reconnect_init = (
        _m_ve_gemini_robin_relay_client._VE_RELAY_RECONNECT_INITIAL_SECONDS
    )
    try:
        big_raw = b"\x89PNG\r\n\x1a\n" + (b"A" * 70000)
        big_b64 = base64.b64encode(big_raw).decode("ascii")
        assert len(big_b64) > 65536

        # Part 1: >64 KiB image payload roundtrip + zero asyncio task leak
        async def _run_roundtrip() -> None:
            loop = asyncio.get_running_loop()
            current = asyncio.current_task(loop)
            baseline_tasks = {t for t in asyncio.all_tasks(loop) if not t.done()}
            client = _m_ve_gemini_robin_relay_client._VoiceEdgeRelayClient()
            broker = client._build_peer_broker(sock_path)
            await broker.start()

            async def _img_handler(
                tool_name: str,
                arguments: dict[str, object],
                _cancel: asyncio.Event,
            ) -> tuple[dict[str, object], bool, list[dict[str, str]] | None]:
                return (
                    {"status": "ok", "tool": tool_name, "path": arguments.get("path")},
                    False,
                    [{"mime_type": "image/png", "data_b64": big_b64}],
                )

            try:
                async with _m_ve_gemini_robin_relay_peer.RelayPeerClient(
                    socket_path=sock_path, peer_name="img_peer"
                ) as peer:
                    await peer.register_run(
                        "run_img_rt", _trp_sample_mcp_tools("img"), _img_handler
                    )
                    (
                        _st,
                        _hdrs,
                        body,
                    ) = await _m_ve_gemini_robin_relay_client._relay_mcp_tools_call(
                        "read_image",
                        {"path": "/p/big.png"},
                        50,
                        http_id="hm1",
                        connection_id="cm1",
                        abort_evt=None,
                    )
                    res = _trp_parse_mcp_call_body(body)["result"]
                    assert isinstance(res, dict) and res["isError"] is False
                    content = res["content"]
                    assert isinstance(content, list) and len(content) == 2
                    assert set(content[0].keys()) == {"type", "text"}
                    assert content[1] == {
                        "type": "image",
                        "data": big_b64,
                        "mimeType": "image/png",
                    }
            finally:
                await broker.close()

            leaked = [
                t
                for t in asyncio.all_tasks(loop)
                if not t.done() and t is not current and t not in baseline_tasks
            ]
            assert not leaked, f"leaked tasks: {leaked}"

        asyncio.run(_run_roundtrip())

        # Part 2: Broker survives _session_once reconnects + _relay_stop_client bounded join unlinks UDS
        os.environ["VE_RELAY_PEER_ENABLED"] = "1"
        os.environ["VE_RELAY_PEER_SOCKET_PATH"] = sock_path
        os.environ["VE_USER_TOOL_RELAY_ENABLED"] = "1"
        os.environ["VE_USER_TOOL_RELAY_URL"] = "wss://127.0.0.1:9/ws"
        os.environ["VE_USER_TOOL_RELAY_TOKEN"] = "tok_test_reconnect"
        _ve_patch_global("_VE_RELAY_RECONNECT_INITIAL_SECONDS", 0.02)

        temp_client = _m_ve_gemini_robin_relay_client._VoiceEdgeRelayClient()
        orig_relay_client = _m_ve_gemini_robin_relay_client._RELAY_CLIENT
        _ve_patch_global("_RELAY_CLIENT", temp_client)
        session_attempts = 0
        reconnected_evt = threading.Event()

        async def _flaky_session(_url: str) -> None:
            nonlocal session_attempts
            session_attempts += 1
            if session_attempts == 1:
                await asyncio.sleep(0.05)
                raise OSError("simulated wss disconnect")
            temp_client._ready.set()
            reconnected_evt.set()
            stop_evt = temp_client._async_stop
            if stop_evt is not None:
                await stop_evt.wait()

        _trp_setattr(temp_client, "_session_once", _flaky_session)
        try:
            temp_client.start()
            deadline = time.monotonic() + 3.0
            while time.monotonic() < deadline and not os.path.exists(sock_path):
                time.sleep(0.02)
            assert os.path.exists(sock_path)

            async def _verify_peer_across_reconnect() -> None:
                async with _m_ve_gemini_robin_relay_peer.RelayPeerClient(
                    socket_path=sock_path, peer_name="survive_peer"
                ) as peer:

                    async def _echo(
                        tool_name: str,
                        arguments: dict[str, object],
                        _cancel: asyncio.Event,
                    ) -> tuple[dict[str, object], bool, list[dict[str, str]] | None]:
                        return (
                            {"ok": True, "tool": tool_name, "args": dict(arguments)},
                            False,
                            None,
                        )

                    await peer.register_run(
                        "run_survive", _trp_sample_mcp_tools("s"), _echo
                    )
                    ok_reconn = await asyncio.to_thread(reconnected_evt.wait, 3.0)
                    assert ok_reconn and session_attempts >= 2
                    # Peer still registered and callable after WSS reconnect
                    (
                        _st,
                        _h,
                        body,
                    ) = await _m_ve_gemini_robin_relay_client._relay_mcp_tools_call(
                        "read_image",
                        {"path": "/p/after_reconnect.png"},
                        51,
                        http_id="hm2",
                        connection_id="cm2",
                        abort_evt=None,
                    )
                    res = _trp_parse_mcp_call_body(body)["result"]
                    assert isinstance(res, dict) and res["isError"] is False
                    assert json.loads(res["content"][0]["text"])["ok"] is True

                    # Stop client while peer is still connected: must not hang and must unlink UDS
                    t0 = time.monotonic()
                    await asyncio.to_thread(
                        _m_ve_gemini_robin_relay_client._relay_stop_client, 2.0
                    )
                    assert (time.monotonic() - t0) < 2.0
                    assert not _trp_path_exists(sock_path)

            asyncio.run(_verify_peer_across_reconnect())
        finally:
            _m_ve_gemini_robin_relay_client._relay_stop_client(2.0)
            _ve_patch_global("_RELAY_CLIENT", orig_relay_client)
    finally:
        _ve_patch_global("_VE_RELAY_RECONNECT_INITIAL_SECONDS", orig_reconnect_init)
        _trp_restore_env(saved)
        _trp_reset_relay_state()
        shutil.rmtree(tmp_dir, ignore_errors=True)

"""Deterministic offline tests for Robin multi-subagent parked registry and concurrent boot_key isolation."""

from __future__ import annotations

import asyncio
from typing import cast

import aiohttp

import ve.core.config as _m_ve_core_config
import ve.gemini.common.contracts as _m_ve_gemini_common_contracts
import ve.gemini.common.models as _m_ve_gemini_common_models
import ve.gemini.common.store as _m_ve_gemini_common_store
import ve.gemini.robin.actor as _m_ve_gemini_robin_actor
import ve.gemini.robin.client as _m_ve_gemini_robin_client
import ve.gemini.robin.payload as _m_ve_gemini_robin_payload
import ve.gemini.robin.projectors as _m_ve_gemini_robin_projectors
import ve.gemini.robin.state as _m_ve_gemini_robin_state
import ve.gemini.robin.stream_decoder as _m_ve_gemini_robin_stream_decoder
import ve.gemini.robin.tool_ledger as _m_ve_gemini_robin_tool_ledger
from ve.core.paths import _ve_patch_global
from ve.gemini.robin.test._robin_steer_fakes import (
    _SF46_CRED_ID,
    _RobinSteerFakeErtResp,
    _RobinSteerFakeRunActor,
    _Sf46DummyResp,
    _Sf46DummySession,
    _Sf46GateIter,
)
from ve.testing.registry import selftest


@selftest("gemini.robin", inline=True)
def test_robin_same_boot_key_concurrent_subagents_no_409() -> None:
    """Verify concurrent anonymous subagents sharing the same boot_key do not collide or evict each other, while single-session steer/recovery is preserved."""
    spec = _m_ve_gemini_common_models.GeminiModelSpec.from_public_id(
        "gemini:app/gemini-4-neon"
    )
    assert spec is not None
    bk = "bk_anon_concurrent_subagent_01"
    init_prompt: list[dict[str, object]] = [
        {"role": "system", "content": "Subagent system prompt"},
        {"role": "user", "content": "Run identical first turn prompt"},
    ]

    def _make_subagent_actor(
        run_id: str, conv_id: str, req_id: str, tc_id: str
    ) -> _m_ve_gemini_robin_actor._RobinRunActor:
        run_s = _m_ve_gemini_robin_projectors._RobinRunState(
            run_id=run_id,
            session_key=bk,
            client_session_id=bk,
            principal_id=_SF46_CRED_ID,
            boot_key=bk,
            full_key="",
            conversation_id=conv_id,
            request_id=req_id,
            initial_messages=list(init_prompt),
            execution_state="WAITING_TOOLS",
        )
        dec_s = _m_ve_gemini_robin_stream_decoder._RobinStreamDecoder(
            f"cmpl_{run_id}", 1, spec.public_id, run=run_s
        )
        dec_s.conversation_id = conv_id
        dec_s.request_id = req_id
        tc_obj: dict[str, object] = {
            "id": tc_id,
            "type": "function",
            "function": {"name": "bash", "arguments": '{"command": "echo ok"}'},
        }
        dec_s.pending_tool_calls.append(tc_obj)
        return _m_ve_gemini_robin_actor._RobinRunActor(
            session_id=bk,
            session_key=bk,
            boot_key=bk,
            full_key="",
            http_session=cast(aiohttp.ClientSession, _Sf46DummySession()),
            response=_Sf46DummyResp(),
            iterator=_Sf46GateIter(b""),
            decoder=dec_s,
            run=run_s,
            conversation_id=conv_id,
            request_id=req_id,
            pending_tool_calls=[tc_obj],
            mux_queue=asyncio.Queue(),
        )

    actor_a = _make_subagent_actor("run_sub_a", "c_sub_a", "r_sub_a", "tc_sub_a_1")
    actor_b = _make_subagent_actor("run_sub_b", "c_sub_b", "r_sub_b", "tc_sub_b_1")
    saved_deferred_aborts = list(
        _m_ve_gemini_robin_state._ROBIN_DEFERRED_ABORT_CALLBACKS
    )
    try:
        # 1. While A is active in-flight, B sending identical first-turn prompt is NOT misclassified as steer
        _m_ve_gemini_robin_state._robin_register_active_run(actor_a.run)
        tv_b1 = _m_ve_gemini_robin_payload._gemini_parse_transcript(init_prompt)
        plan_b1 = _m_ve_gemini_robin_actor._gemini_refresh_robin_turn_plan(
            {},
            tv_b1,
            session_id=bk,
            session_key=bk,
            boot_key=bk,
            full_key="",
            messages=init_prompt,
        )
        assert (
            plan_b1.request_kind
            == _m_ve_gemini_common_models.TurnRequestKind.NEW_CONVERSATION_TURN
        )
        assert plan_b1.superseded_run is None

        # 2. A and B park sequentially without evicting or closing each other
        _m_ve_gemini_robin_state._robin_park_stream(bk, actor_a)
        _m_ve_gemini_robin_state._robin_park_stream(bk, actor_b)
        assert (
            _m_ve_gemini_robin_state._robin_peek_parked_stream("run::run_sub_a")
            is actor_a
        )
        assert (
            _m_ve_gemini_robin_state._robin_peek_parked_stream("run::run_sub_b")
            is actor_b
        )

        # 3. Tool continuation for A and B each hits its own actor (zero 409)
        for tc_id, expected_actor in (("tc_sub_a_1", actor_a), ("tc_sub_b_1", actor_b)):
            cont_msgs: list[dict[str, object]] = [
                *init_prompt,
                {
                    "role": "assistant",
                    "content": "",
                    "tool_calls": [
                        {
                            "id": tc_id,
                            "type": "function",
                            "function": {
                                "name": "bash",
                                "arguments": '{"command": "echo ok"}',
                            },
                        }
                    ],
                },
                {"role": "tool", "tool_call_id": tc_id, "content": "done"},
            ]
            tv_c = _m_ve_gemini_robin_payload._gemini_parse_transcript(cont_msgs)
            matched, kind, _ = (
                _m_ve_gemini_robin_state._robin_resolve_parked_actor_for_turn(
                    tv_c,
                    session_id=bk,
                    session_key=bk,
                    boot_key=bk,
                    full_key="",
                    pop_matched=False,
                    messages=cont_msgs,
                )
            )
            assert matched is expected_actor
            assert kind == "IN_FLIGHT_TOOL_CONTINUATION"

        # 4. PRESERVATION: single anonymous session appending a new human user message still steers
        steer_msgs: list[dict[str, object]] = [
            *init_prompt,
            {"role": "user", "content": "Actually change course now"},
        ]
        tv_st = _m_ve_gemini_robin_payload._gemini_parse_transcript(steer_msgs)
        st_actor, st_kind, _ = (
            _m_ve_gemini_robin_state._robin_resolve_parked_actor_for_turn(
                tv_st,
                session_id=bk,
                session_key=bk,
                boot_key=bk,
                full_key="",
                pop_matched=False,
                messages=steer_msgs,
            )
        )
        assert st_actor is not None
        assert st_kind == "CONCURRENT_MID_TURN_STEER"

        # 5. Subagent B's Turn-2 (with full_key or assistant reply) must NOT hijack Subagent A's in-flight Turn-1
        turn2_msgs: list[dict[str, object]] = [
            *init_prompt,
            {"role": "assistant", "content": "Subagent B finished turn 1"},
            {"role": "user", "content": "Subagent B turn 2 prompt"},
        ]
        assert (
            _m_ve_gemini_robin_state._robin_find_active_steer_run_for_keys(
                [bk, "full_subagent_b_turn2"],
                messages=turn2_msgs,
                caller_full_key="full_subagent_b_turn2",
            )
            is None
        )
        assert (
            _m_ve_gemini_robin_state._robin_find_active_steer_run_for_keys(
                [bk], messages=turn2_msgs
            )
            is None
        )
        # Even when an anonymous boot-only run already has an assistant message in
        # initial_messages, a caller carrying a distinct full_key must not match it.
        prev_init_a = list(actor_a.run.initial_messages)
        try:
            actor_a.run.initial_messages = [
                *init_prompt,
                {"role": "assistant", "content": "prior assistant reply"},
            ]
            assert (
                _m_ve_gemini_robin_state._robin_find_active_steer_run_for_keys(
                    [bk, "full_distinct_caller"],
                    messages=turn2_msgs,
                    caller_full_key="full_distinct_caller",
                )
                is None
            )
        finally:
            actor_a.run.initial_messages = prev_init_a

        # 6. First steer_pending candidate in lookup slots must not shadow a subsequent eligible candidate
        fk_first = "full_subagent_first_pending"
        with _m_ve_gemini_robin_state._ROBIN_PARKED_STREAMS_LOCK:
            _m_ve_gemini_robin_state._ROBIN_PARKED_STREAMS[fk_first] = actor_b
            _m_ve_gemini_robin_state._ROBIN_PARKED_STREAMS[bk] = actor_a
        actor_b.run.steer_pending = True
        try:
            st_actor2, st_kind2, _ = (
                _m_ve_gemini_robin_state._robin_resolve_parked_actor_for_turn(
                    tv_st,
                    session_id=bk,
                    session_key=bk,
                    boot_key=bk,
                    full_key=fk_first,
                    pop_matched=False,
                    messages=steer_msgs,
                )
            )
            assert st_actor2 is actor_a
            assert st_kind2 == "CONCURRENT_MID_TURN_STEER"
        finally:
            actor_b.run.steer_pending = False

        # 7. Same anonymous boot_key advancing to a new turn (full_key + extra user turn)
        #    evicts old parked actor instead of preserving it as an independent subagent.
        fk_new_turn = "full_subagent_turn2_evict"
        run_c = _m_ve_gemini_robin_projectors._RobinRunState(
            run_id="run_sub_c_turn2",
            session_key=bk,
            client_session_id=bk,
            principal_id=_SF46_CRED_ID,
            boot_key=bk,
            full_key=fk_new_turn,
            conversation_id="c_sub_c",
            request_id="r_sub_c",
            initial_messages=turn2_msgs,
        )
        dec_c = _m_ve_gemini_robin_stream_decoder._RobinStreamDecoder(
            "cmpl_sub_c", 1, spec.public_id, run=run_c
        )
        actor_c = _m_ve_gemini_robin_actor._RobinRunActor(
            session_id=bk,
            session_key=bk,
            boot_key=bk,
            full_key=fk_new_turn,
            http_session=cast(aiohttp.ClientSession, _Sf46DummySession()),
            response=_Sf46DummyResp(),
            iterator=_Sf46GateIter(b""),
            decoder=dec_c,
            run=run_c,
            conversation_id="c_sub_c",
            request_id="r_sub_c",
            mux_queue=asyncio.Queue(),
        )
        with _m_ve_gemini_robin_state._ROBIN_PARKED_STREAMS_LOCK:
            _m_ve_gemini_robin_state._ROBIN_PARKED_STREAMS.pop("run::run_sub_a", None)
            _m_ve_gemini_robin_state._ROBIN_PARKED_STREAMS[bk] = actor_a
        _m_ve_gemini_robin_state._robin_park_stream(bk, actor_c)
        assert _m_ve_gemini_robin_state._robin_peek_parked_stream(bk) is actor_c
        assert (
            _m_ve_gemini_robin_state._robin_peek_parked_stream("run::run_sub_a") is None
        )

        # 8. Anonymous Turn 1 resuming via IN_FLIGHT_TOOL_CONTINUATION through real
        #    _gemini_base_payload keeps full_key == "" and allows subsequent mid-turn
        #    concurrent Steer on the same active tool-hop run without hijacking Turn 2.
        async def _verify_tool_hop_run_identity_sync() -> None:
            init_bp = _m_ve_gemini_robin_actor._gemini_base_payload(
                spec,
                {"model": spec.public_id, "messages": init_prompt, "stream": True},
                init_prompt,
                credential_id=_SF46_CRED_ID,
            )
            bk_sync = str(init_bp.get("_ve_boot_key") or "")
            assert bk_sync
            assert str(init_bp.get("_ve_full_key") or "") == ""
            tc_sync = "tc_sync_hop_1"
            run_s = _m_ve_gemini_robin_projectors._RobinRunState(
                run_id="run_sync_hop_1",
                session_key=bk_sync,
                client_session_id=bk_sync,
                principal_id=_SF46_CRED_ID,
                boot_key=bk_sync,
                full_key="",
                conversation_id="c_sync_hop_1",
                request_id="r_sync_hop_1",
                execution_state="RUNNING",
                initial_messages=list(init_prompt),
                dsh_tools=[
                    {
                        "type": "function",
                        "function": {
                            "name": "bash",
                            "parameters": {"type": "object"},
                        },
                    }
                ],
            )
            _m_ve_gemini_robin_tool_ledger._robin_register_dsh_tool_call(
                run_s.tool_ledger,
                source="ert",
                public_id=tc_sync,
                orig_name="bash",
                raw_args={"command": "echo hi"},
                wire_call_id="wire_sync_hop_1",
                wire_call_id_present=True,
            )
            dec_s = _m_ve_gemini_robin_stream_decoder._RobinStreamDecoder(
                "cmpl_sync_hop", 1, spec.public_id, run=run_s
            )
            dec_s.conversation_id = "c_sync_hop_1"
            dec_s.request_id = "r_sync_hop_1"
            dec_s.pending_tool_calls = [
                {
                    "id": tc_sync,
                    "type": "function",
                    "function": {"name": "bash", "arguments": '{"command": "echo hi"}'},
                }
            ]
            mux_q_s: asyncio.Queue[tuple[str, object]] = asyncio.Queue()
            await mux_q_s.put(("pq_eof", None))

            actor_s = _m_ve_gemini_robin_actor._RobinRunActor(
                session_id=bk_sync,
                session_key=bk_sync,
                boot_key=bk_sync,
                full_key="",
                http_session=cast(aiohttp.ClientSession, _Sf46DummySession()),
                response=_Sf46DummyResp(),
                iterator=_Sf46GateIter(b""),
                decoder=dec_s,
                run=run_s,
                conversation_id="c_sync_hop_1",
                request_id="r_sync_hop_1",
                ert_response=_RobinSteerFakeErtResp(),
                pending_tool_calls=list(dec_s.pending_tool_calls),
                mux_queue=mux_q_s,
            )
            _m_ve_gemini_robin_state._robin_register_active_run(run_s)
            _m_ve_gemini_robin_state._robin_park_stream(bk_sync, actor_s)
            try:
                cont_sync_msgs: list[dict[str, object]] = [
                    *init_prompt,
                    {
                        "role": "assistant",
                        "content": "",
                        "tool_calls": [
                            {
                                "id": tc_sync,
                                "type": "function",
                                "function": {
                                    "name": "bash",
                                    "arguments": '{"command": "echo hi"}',
                                },
                            }
                        ],
                    },
                    {"role": "tool", "tool_call_id": tc_sync, "content": "ok"},
                ]
                cont_bp = _m_ve_gemini_robin_actor._gemini_base_payload(
                    spec,
                    {
                        "model": spec.public_id,
                        "messages": cont_sync_msgs,
                        "stream": True,
                    },
                    cont_sync_msgs,
                    credential_id=_SF46_CRED_ID,
                )
                assert str(cont_bp.get("_ve_boot_key") or "") == bk_sync
                assert str(cont_bp.get("_ve_full_key") or "") == ""
                cred_s = _m_ve_gemini_common_models.GeminiOAuthCredential(
                    credential_id=_SF46_CRED_ID,
                    auth_method="gemini_app",
                    access_token="tok_sync",
                )
                client_s = _m_ve_gemini_robin_client.GeminiHTTPClient(
                    credentials=[cred_s],
                    backend=_m_ve_core_config.GEMINI_BACKEND_ROBIN,
                )
                st_s, err_s = await client_s.chat_stream(
                    spec,
                    cont_bp,
                    cont_sync_msgs,
                )
                assert err_s is None and st_s is not None
                steer_after_hop: list[dict[str, object]] = [
                    *cont_sync_msgs,
                    {"role": "user", "content": "Steer mid-stream after tool hop"},
                ]
                steer_bp = _m_ve_gemini_robin_actor._gemini_base_payload(
                    spec,
                    {
                        "model": spec.public_id,
                        "messages": steer_after_hop,
                        "stream": True,
                    },
                    steer_after_hop,
                    credential_id=_SF46_CRED_ID,
                )
                assert str(steer_bp.get("_ve_boot_key") or "") == bk_sync
                assert str(steer_bp.get("_ve_full_key") or "") == ""
                assert (
                    str(steer_bp.get("_ve_robin_steer_active_req_id") or "")
                    == "r_sync_hop_1"
                )
                assert str(steer_bp.get("_ve_robin_conv_id") or "") == "c_sync_hop_1"
                # Negative control: completed Turn 1 assistant reply (no tool_calls)
                # must NOT match the active Turn 1 tool-hop run.
                turn2_after_hop: list[dict[str, object]] = [
                    *init_prompt,
                    {"role": "assistant", "content": "Finished Turn 1 answer"},
                    {"role": "user", "content": "Turn 2 follow-up"},
                ]
                assert (
                    _m_ve_gemini_robin_state._robin_find_active_steer_run_for_keys(
                        [bk_sync],
                        messages=turn2_after_hop,
                        caller_full_key="",
                    )
                    is None
                )
                await st_s.aclose()
            finally:
                _m_ve_gemini_robin_state._robin_unregister_active_run(
                    run_s.run_id, record_ended=False
                )
                with _m_ve_gemini_robin_state._ROBIN_PARKED_STREAMS_LOCK:
                    for ks in (bk_sync, "run::run_sync_hop_1"):
                        _m_ve_gemini_robin_state._ROBIN_PARKED_STREAMS.pop(ks, None)

        asyncio.run(_verify_tool_hop_run_identity_sync())
    finally:
        _m_ve_gemini_robin_state._robin_unregister_active_run(
            actor_a.run.run_id, record_ended=False
        )
        with _m_ve_gemini_robin_state._ROBIN_PARKED_STREAMS_LOCK:
            for k in (
                bk,
                "full_subagent_first_pending",
                "full_subagent_turn2_evict",
                "run::run_sub_a",
                "run::run_sub_b",
                "run::run_sub_c_turn2",
            ):
                _m_ve_gemini_robin_state._ROBIN_PARKED_STREAMS.pop(k, None)
        _m_ve_gemini_robin_state._ROBIN_DEFERRED_ABORT_CALLBACKS[:] = (
            saved_deferred_aborts
        )


@selftest("gemini.robin", inline=True)
def test_robin_parked_registry_multi_subagent_and_compat_drain() -> None:
    """BUG_REPRO (Scheme 4): _RobinParkedRegistry indexes concurrent same-boot_key subagents, isolates run:: keys, drains via __iter__, and preserves lineage polarity."""
    reg = _m_ve_gemini_common_models._RobinParkedRegistry()
    shared_bk = "bk_shared_multi_subagent_01"
    actor_a = _RobinSteerFakeRunActor(
        run_id="run_reg_sub_a",
        session_id="sid_reg_sub_a",
        session_key="sk_reg_sub_a",
        boot_key=shared_bk,
    )
    actor_b = _RobinSteerFakeRunActor(
        run_id="run_reg_sub_b",
        session_id="sid_reg_sub_b",
        session_key="sk_reg_sub_b",
        boot_key=shared_bk,
    )

    reg.park(
        cast(_m_ve_gemini_common_contracts.RobinRunActorProtocol, actor_a),
        (shared_bk, "sid_reg_sub_a", "run::run_reg_sub_a"),
        multi_keys=(shared_bk,),
    )
    reg.park(
        cast(_m_ve_gemini_common_contracts.RobinRunActorProtocol, actor_b),
        (shared_bk, "sid_reg_sub_b", "run::run_reg_sub_b"),
        multi_keys=(shared_bk,),
    )

    # Multi-subagent visibility under the same boot_key
    cands = reg.find_candidates((shared_bk,), expand_keys=(shared_bk,))
    assert len(cands) == 2
    assert actor_a in cands and actor_b in cands

    # run:: keys route strictly to _by_run_id and never pollute _by_key
    assert "run::run_reg_sub_a" not in reg._by_key
    assert "run::run_reg_sub_b" not in reg._by_key
    assert reg.get("run::run_reg_sub_a") is actor_a
    assert reg.get("run::run_reg_sub_b") is actor_b

    # pop(secondary_key) only unbinds latest slot for that key without evicting remaining sibling
    popped = reg.pop(shared_bk, None)
    assert popped is actor_b
    assert reg.get(shared_bk) is actor_a
    assert reg.get("run::run_reg_sub_b") is actor_b

    # Re-park actor_b on shared_bk and verify compat drain via list(reg) drains 100% of actors
    reg.park(
        cast(_m_ve_gemini_common_contracts.RobinRunActorProtocol, actor_b),
        (shared_bk,),
        multi_keys=(shared_bk,),
    )
    iter_keys = list(reg)
    assert "run::run_reg_sub_a" in iter_keys
    assert "run::run_reg_sub_b" in iter_keys
    for k in iter_keys:
        if k.startswith("run::"):
            reg.pop(k, None)
        else:
            item = reg.pop(k, None)
            if item is not None:
                reg.evict(item)
    assert len(reg) == 0
    assert reg.unique_actors() == []

    # Direct production compat drain loop through _ROBIN_PARKED_STREAMS + _robin_pop_parked_stream
    # matching the exact external live-harness teardown pattern under multi-subagent shared boot_key.
    prod_bk = "bk_prod_compat_drain_01"
    prod_resp_a = _Sf46DummyResp()
    prod_resp_b = _Sf46DummyResp()
    prod_actor_a = _RobinSteerFakeRunActor(
        run_id="run_prod_drain_a",
        session_id="sid_prod_drain_a",
        session_key=prod_bk,
        boot_key=prod_bk,
        response=prod_resp_a,
    )
    prod_actor_a.pending_tool_calls = [{"id": "call_prod_drain_a", "type": "function"}]
    prod_actor_b = _RobinSteerFakeRunActor(
        run_id="run_prod_drain_b",
        session_id="sid_prod_drain_b",
        session_key=prod_bk,
        boot_key=prod_bk,
        response=prod_resp_b,
    )
    prod_actor_b.pending_tool_calls = [{"id": "call_prod_drain_b", "type": "function"}]
    prior_parked = list(_m_ve_gemini_robin_state._ROBIN_PARKED_STREAMS.unique_actors())
    assert not prior_parked
    try:
        _m_ve_gemini_robin_state._robin_park_stream(
            prod_bk,
            cast(_m_ve_gemini_common_contracts.RobinRunActorProtocol, prod_actor_a),
        )
        _m_ve_gemini_robin_state._robin_park_stream(
            prod_bk,
            cast(_m_ve_gemini_common_contracts.RobinRunActorProtocol, prod_actor_b),
        )
        assert (
            len(
                _m_ve_gemini_robin_state._ROBIN_PARKED_STREAMS.find_candidates(
                    (prod_bk,), expand_keys=(prod_bk,)
                )
            )
            == 2
        )
        for key in list(_m_ve_gemini_robin_state._ROBIN_PARKED_STREAMS):
            _m_ve_gemini_robin_state._robin_release_parked_stream_sync(
                _m_ve_gemini_robin_state._robin_pop_parked_stream(key)
            )
        assert len(_m_ve_gemini_robin_state._ROBIN_PARKED_STREAMS) == 0
        assert _m_ve_gemini_robin_state._ROBIN_PARKED_STREAMS.unique_actors() == []
        assert prod_resp_a.released is True
        assert prod_resp_b.released is True
    finally:
        _m_ve_gemini_robin_state._robin_evict_specific_parked_actor(
            cast(_m_ve_gemini_common_contracts.RobinRunActorProtocol, prod_actor_a),
            prod_bk,
        )
        _m_ve_gemini_robin_state._robin_evict_specific_parked_actor(
            cast(_m_ve_gemini_common_contracts.RobinRunActorProtocol, prod_actor_b),
            prod_bk,
        )

    # Verify _is_same_anon_boot_lineage default_same_when_unverifiable polarity
    anon_bk = "bk_anon_polarity_01"
    anon_run = _m_ve_gemini_robin_projectors._RobinRunState(
        run_id="run_anon_pol_01",
        session_key=anon_bk,
        client_session_id=anon_bk,
        principal_id=_SF46_CRED_ID,
        boot_key=anon_bk,
        full_key="",
        initial_messages=[],
    )
    empty_sig = _m_ve_gemini_robin_state._build_robin_caller_lineage_sig(None)
    assert (
        _m_ve_gemini_robin_state._is_same_anon_boot_lineage(
            anon_run,
            caller_boot_key=anon_bk,
            caller_full_key="",
            caller_session_id=anon_bk,
            caller_session_key=anon_bk,
            caller_sig=empty_sig,
            require_both_anon=True,
            default_same_when_unverifiable=False,
        )
        is False
    )
    assert (
        _m_ve_gemini_robin_state._is_same_anon_boot_lineage(
            anon_run,
            caller_boot_key=anon_bk,
            caller_full_key="",
            caller_session_id=anon_bk,
            caller_session_key=anon_bk,
            caller_sig=empty_sig,
            require_both_anon=True,
            default_same_when_unverifiable=True,
        )
        is True
    )


@selftest("gemini.robin", inline=True)
def test_robin_parked_registry_expand_resolve_and_caller_boot_key() -> None:
    """BUG_REPRO (Rework r1 items 4 & 5): explicit expand_keys isolation, purge_dead non-latest eviction, _resolve_latest_rid symmetry, and caller_boot_key propagation."""
    # Item 4A: Multi-bucket key expand_keys isolation vs non-multi-bucket single-slot overwrite/clear.
    reg_iso = _m_ve_gemini_common_models._RobinParkedRegistry()
    shared_multi_key = "bk_shared_multi_iso_01"
    shared_single_sid = "sid_shared_single_iso_01"
    actor_old = _RobinSteerFakeRunActor(
        run_id="run_iso_old",
        session_id=shared_single_sid,
        session_key="sk_iso_old",
        boot_key=shared_multi_key,
    )
    actor_new = _RobinSteerFakeRunActor(
        run_id="run_iso_new",
        session_id=shared_single_sid,
        session_key="sk_iso_new",
        boot_key=shared_multi_key,
    )
    reg_iso.park(
        cast(_m_ve_gemini_common_contracts.RobinRunActorProtocol, actor_old),
        (shared_multi_key, shared_single_sid, "run::run_iso_old"),
        multi_keys=(shared_multi_key,),
    )
    reg_iso.park(
        cast(_m_ve_gemini_common_contracts.RobinRunActorProtocol, actor_new),
        (shared_multi_key, shared_single_sid, "run::run_iso_new"),
        multi_keys=(shared_multi_key,),
    )
    no_expand = reg_iso.find_candidates((shared_multi_key,))
    assert no_expand == [actor_new]
    with_expand = reg_iso.find_candidates(
        (shared_multi_key,), expand_keys=(shared_multi_key,)
    )
    assert len(with_expand) == 2
    assert actor_old in with_expand and actor_new in with_expand
    # Non-multi-bucket single-slot key overwrites in place and never falls back to actor_old after pop
    assert reg_iso.find_candidates(
        (shared_single_sid,), expand_keys=(shared_single_sid,)
    ) == [actor_new]
    assert reg_iso.pop(shared_single_sid, None) is actor_new
    assert reg_iso.get(shared_single_sid) is None
    assert shared_single_sid not in reg_iso
    assert reg_iso.get("run::run_iso_old") is actor_old

    # Item 4B: purge_dead removes non-latest dead actor from same multi-bucket while keeping latest live.
    reg_purge = _m_ve_gemini_common_models._RobinParkedRegistry()
    purge_bk = "bk_purge_non_latest_01"
    dead_resp = _Sf46DummyResp()
    live_resp = _Sf46DummyResp()
    dead_old = _RobinSteerFakeRunActor(
        run_id="run_purge_dead_old",
        session_id="sid_purge_old",
        session_key="sk_purge_old",
        boot_key=purge_bk,
        response=dead_resp,
    )
    live_new = _RobinSteerFakeRunActor(
        run_id="run_purge_live_new",
        session_id="sid_purge_new",
        session_key="sk_purge_new",
        boot_key=purge_bk,
        response=live_resp,
    )
    reg_purge.park(
        cast(_m_ve_gemini_common_contracts.RobinRunActorProtocol, dead_old),
        (purge_bk, "run::run_purge_dead_old"),
        multi_keys=(purge_bk,),
    )
    reg_purge.park(
        cast(_m_ve_gemini_common_contracts.RobinRunActorProtocol, live_new),
        (purge_bk, "run::run_purge_live_new"),
        multi_keys=(purge_bk,),
    )
    purged = reg_purge.purge_dead(
        is_dead=lambda item: item is dead_old, keys=(purge_bk,)
    )
    assert purged == [dead_old]
    assert reg_purge.get("run::run_purge_dead_old") is None
    assert reg_purge.get("run::run_purge_live_new") is live_new
    assert reg_purge.get(purge_bk) is live_new
    assert reg_purge.find_candidates((purge_bk,), expand_keys=(purge_bk,)) == [live_new]

    # Item 4C: _resolve_latest_rid multi-bucket fallback symmetry across get/pop/__contains__/__getitem__/items/__iter__/find_candidates.
    reg_sym = _m_ve_gemini_common_models._RobinParkedRegistry()
    sym_key = "bk_resolve_latest_sym_01"
    sym_a = _RobinSteerFakeRunActor(
        run_id="run_sym_a",
        session_id="sid_sym_a",
        session_key="sk_sym_a",
        boot_key=sym_key,
    )
    sym_b = _RobinSteerFakeRunActor(
        run_id="run_sym_b",
        session_id="sid_sym_b",
        session_key="sk_sym_b",
        boot_key=sym_key,
    )
    reg_sym.park(
        cast(_m_ve_gemini_common_contracts.RobinRunActorProtocol, sym_a),
        (sym_key, "run::run_sym_a"),
        multi_keys=(sym_key,),
    )
    reg_sym.park(
        cast(_m_ve_gemini_common_contracts.RobinRunActorProtocol, sym_b),
        (sym_key, "run::run_sym_b"),
        multi_keys=(sym_key,),
    )
    # Invalidate the latest slot directly without touching sym_a in _by_run_id / _by_key.
    # Re-poison _latest_for_key before each operation so every interface independently exercises _resolve_latest_rid fallback.
    reg_sym._by_run_id.pop("run_sym_b", None)
    reg_sym._latest_for_key[sym_key] = "run_sym_b"
    assert sym_key in reg_sym
    reg_sym._latest_for_key[sym_key] = "run_sym_b"
    assert reg_sym[sym_key] is sym_a
    reg_sym._latest_for_key[sym_key] = "run_sym_b"
    assert reg_sym.get(sym_key) is sym_a
    reg_sym._latest_for_key[sym_key] = "run_sym_b"
    assert reg_sym.find_candidates((sym_key,)) == [sym_a]
    reg_sym._latest_for_key[sym_key] = "run_sym_b"
    assert (sym_key, sym_a) in list(reg_sym.items())
    reg_sym._latest_for_key[sym_key] = "run_sym_b"
    assert sym_key in list(reg_sym)
    reg_sym._latest_for_key[sym_key] = "run_sym_b"
    assert reg_sym.pop(sym_key, None) is sym_a
    assert sym_key not in reg_sym

    # Item 5: dual-path caller_boot_key propagation regression (mutation-fail).
    target_bk = "bk_run_target"
    distinct_caller_bk = "bk_caller_distinct"
    run_target = _m_ve_gemini_robin_projectors._RobinRunState(
        run_id="run_caller_bk_target_01",
        session_key="",
        client_session_id="",
        principal_id=_SF46_CRED_ID,
        boot_key=target_bk,
        full_key="",
        conversation_id="conv_caller_bk_01",
        request_id="req_caller_bk_01",
        initial_messages=[],
    )
    captured_caller_bks: list[str] = []
    orig_lineage_fn = _m_ve_gemini_robin_state._is_same_anon_boot_lineage

    def _spy_lineage(
        cand_run: _m_ve_gemini_common_contracts.RobinRunStateProtocol,
        *,
        caller_boot_key: str = "",
        caller_full_key: str = "",
        caller_session_id: str = "",
        caller_session_key: str = "",
        caller_sig: _m_ve_gemini_robin_state._RobinCallerLineageSig | None = None,
        require_both_anon: bool = True,
        default_same_when_unverifiable: bool = True,
        cand_boot_key: str = "",
        cand_full_key: str = "",
        cand_session_id: str = "",
        cand_session_key: str = "",
    ) -> bool:
        captured_caller_bks.append(caller_boot_key)
        return orig_lineage_fn(
            cand_run,
            caller_boot_key=caller_boot_key,
            caller_full_key=caller_full_key,
            caller_session_id=caller_session_id,
            caller_session_key=caller_session_key,
            caller_sig=caller_sig,
            require_both_anon=require_both_anon,
            default_same_when_unverifiable=default_same_when_unverifiable,
            cand_boot_key=cand_boot_key,
            cand_full_key=cand_full_key,
            cand_session_id=cand_session_id,
            cand_session_key=cand_session_key,
        )

    _m_ve_gemini_robin_state._ROBIN_ACTIVE_RUNS[run_target.run_id] = run_target
    _ve_patch_global("_is_same_anon_boot_lineage", _spy_lineage)
    try:
        # Path (a): direct _robin_find_active_steer_run_for_keys call.
        found_direct = _m_ve_gemini_robin_state._robin_find_active_steer_run_for_keys(
            (target_bk,),
            caller_boot_key=distinct_caller_bk,
        )
        assert found_direct is run_target
        assert captured_caller_bks[-1] == distinct_caller_bk

        # Path (b): production _gemini_resolve_turn_steer_match call.
        transcript_view = _m_ve_gemini_robin_payload._gemini_parse_transcript(
            [{"role": "user", "content": "steer ping"}]
        )
        _matched, resolved_kind, resolved_run = (
            _m_ve_gemini_robin_actor._gemini_resolve_turn_steer_match(
                transcript_view,
                matched_actor=None,
                actor_kind="",
                lookup_keys=(target_bk,),
                boot_key=distinct_caller_bk,
                full_key="",
                fork_prompt_needed=False,
                fork_cancelled=False,
                post_notice_only=False,
            )
        )
        assert resolved_run is run_target
        assert (
            resolved_kind
            == _m_ve_gemini_robin_actor.TurnRequestKind.CONCURRENT_MID_TURN_STEER
        )
        assert len(captured_caller_bks) == 2
        assert captured_caller_bks[-1] == distinct_caller_bk
    finally:
        _ve_patch_global("_is_same_anon_boot_lineage", orig_lineage_fn)
        _m_ve_gemini_robin_state._ROBIN_ACTIVE_RUNS.pop(run_target.run_id, None)

    # Rework r2 Group 1: White-box single-slot _resolve_latest_rid no-fallback across all 8 read APIs (independent re-poisoning).
    def _make_poisoned_single_slot() -> tuple[
        _m_ve_gemini_common_models._RobinParkedRegistry,
        str,
        _RobinSteerFakeRunActor,
    ]:
        reg_p = _m_ve_gemini_common_models._RobinParkedRegistry()
        key_p = "sk_single_slot_poison_01"
        old_p = _RobinSteerFakeRunActor(
            run_id="run_poison_old",
            session_id="sid_poison_old",
            session_key=key_p,
            boot_key="bk_poison_old",
        )
        new_p = _RobinSteerFakeRunActor(
            run_id="run_poison_new",
            session_id="sid_poison_new",
            session_key=key_p,
            boot_key="bk_poison_new",
        )
        reg_p.park(
            cast(_m_ve_gemini_common_contracts.RobinRunActorProtocol, old_p),
            (key_p, "run::run_poison_old"),
        )
        reg_p.park(
            cast(_m_ve_gemini_common_contracts.RobinRunActorProtocol, new_p),
            (key_p, "run::run_poison_new"),
        )
        # Poison: non-multi-bucket key holds both rids in _by_key while latest rid is evicted from _by_run_id
        reg_p._by_key[key_p] = {"run_poison_old", "run_poison_new"}
        reg_p._latest_for_key[key_p] = "run_poison_new"
        reg_p._by_run_id.pop("run_poison_new", None)
        assert key_p not in reg_p._multi_bucket_keys
        return reg_p, key_p, old_p

    # 1) get(k)
    reg_p1, k_p1, old_p1 = _make_poisoned_single_slot()
    assert reg_p1.get(k_p1) is None
    assert k_p1 not in reg_p1._by_key and k_p1 not in reg_p1._latest_for_key
    assert reg_p1.get("run::run_poison_old") is old_p1

    # 2) k in reg
    reg_p2, k_p2, old_p2 = _make_poisoned_single_slot()
    assert (k_p2 in reg_p2) is False
    assert k_p2 not in reg_p2._by_key and k_p2 not in reg_p2._latest_for_key
    assert reg_p2.get("run::run_poison_old") is old_p2

    # 3) reg[k] -> KeyError
    reg_p3, k_p3, old_p3 = _make_poisoned_single_slot()
    got_key_err = False
    try:
        _ = reg_p3[k_p3]
    except KeyError:
        got_key_err = True
    assert got_key_err is True
    assert k_p3 not in reg_p3._by_key and k_p3 not in reg_p3._latest_for_key
    assert reg_p3.get("run::run_poison_old") is old_p3

    # 4) pop(k, None)
    reg_p4, k_p4, old_p4 = _make_poisoned_single_slot()
    assert reg_p4.pop(k_p4, None) is None
    assert k_p4 not in reg_p4._by_key and k_p4 not in reg_p4._latest_for_key
    assert reg_p4.get("run::run_poison_old") is old_p4

    # 5) items()
    reg_p5, k_p5, old_p5 = _make_poisoned_single_slot()
    items_p5 = list(reg_p5.items())
    assert all(k != k_p5 for k, _ in items_p5)
    assert k_p5 not in reg_p5._by_key and k_p5 not in reg_p5._latest_for_key
    assert reg_p5.get("run::run_poison_old") is old_p5

    # 6) list(reg) (__iter__)
    reg_p6, k_p6, old_p6 = _make_poisoned_single_slot()
    iter_p6 = list(reg_p6)
    assert k_p6 not in iter_p6
    assert "run::run_poison_old" in iter_p6
    assert k_p6 not in reg_p6._by_key and k_p6 not in reg_p6._latest_for_key
    assert reg_p6.get("run::run_poison_old") is old_p6

    # 7) keys()
    reg_p7, k_p7, old_p7 = _make_poisoned_single_slot()
    keys_p7 = reg_p7.keys()
    assert k_p7 not in keys_p7
    assert "run::run_poison_old" in keys_p7
    assert k_p7 not in reg_p7._by_key and k_p7 not in reg_p7._latest_for_key
    assert reg_p7.get("run::run_poison_old") is old_p7

    # 8) find_candidates((k,), expand_keys=(k,))
    reg_p8, k_p8, old_p8 = _make_poisoned_single_slot()
    assert reg_p8.find_candidates((k_p8,), expand_keys=(k_p8,)) == []
    assert k_p8 not in reg_p8._by_key and k_p8 not in reg_p8._latest_for_key
    assert reg_p8.get("run::run_poison_old") is old_p8

    # Rework r2 Group 2: Explicit-ID session single-slot protection + reverse evict(old_actor) protection.
    exp_sid, exp_bk, exp_fk = _m_ve_gemini_common_store._dsh_conversation_keys(
        _SF46_CRED_ID,
        [{"role": "user", "content": "explicit session hello"}],
        body={"session_id": "sid_explicit_single_slot_01"},
    )
    assert exp_bk == exp_fk and bool(exp_bk)
    assert (
        _m_ve_gemini_robin_state._robin_anon_multi_boot_keys(exp_bk, exp_fk, exp_bk)
        == ()
    )

    # Group 2A: reverse evict(old_actor) must not disturb new_actor's single-slot bindings
    exp_old_a = _RobinSteerFakeRunActor(
        run_id="run_exp_rev_old",
        session_id=exp_sid,
        session_key=exp_bk,
        boot_key=exp_bk,
        full_key=exp_fk,
        response=_Sf46DummyResp(),
    )
    exp_old_a.run.steer_pending = True
    exp_new_a = _RobinSteerFakeRunActor(
        run_id="run_exp_rev_new",
        session_id=exp_sid,
        session_key=exp_bk,
        boot_key=exp_bk,
        full_key=exp_fk,
        response=_Sf46DummyResp(),
    )
    try:
        _m_ve_gemini_robin_state._robin_park_stream(
            exp_sid,
            cast(_m_ve_gemini_common_contracts.RobinRunActorProtocol, exp_old_a),
        )
        _m_ve_gemini_robin_state._robin_park_stream(
            exp_sid,
            cast(_m_ve_gemini_common_contracts.RobinRunActorProtocol, exp_new_a),
        )
        _m_ve_gemini_robin_state._ROBIN_PARKED_STREAMS.evict(
            cast(_m_ve_gemini_common_contracts.RobinRunActorProtocol, exp_old_a),
            extra_keys=(exp_sid, exp_bk),
        )
        assert _m_ve_gemini_robin_state._ROBIN_PARKED_STREAMS.get(exp_sid) is exp_new_a
        assert _m_ve_gemini_robin_state._ROBIN_PARKED_STREAMS.get(exp_bk) is exp_new_a
        assert _m_ve_gemini_robin_state._ROBIN_PARKED_STREAMS.get(exp_fk) is exp_new_a
        assert (
            _m_ve_gemini_robin_state._ROBIN_PARKED_STREAMS.get("run::run_exp_rev_new")
            is exp_new_a
        )
    finally:
        _m_ve_gemini_robin_state._robin_evict_specific_parked_actor(
            cast(_m_ve_gemini_common_contracts.RobinRunActorProtocol, exp_old_a),
            exp_sid,
        )
        _m_ve_gemini_robin_state._robin_evict_specific_parked_actor(
            cast(_m_ve_gemini_common_contracts.RobinRunActorProtocol, exp_new_a),
            exp_sid,
        )

    # Group 2B: pop/evict(new_actor) clears all four single-slot keys while old_actor survives via run::rid & unique_actors()
    exp_old_b = _RobinSteerFakeRunActor(
        run_id="run_exp_fwd_old",
        session_id=exp_sid,
        session_key=exp_bk,
        boot_key=exp_bk,
        full_key=exp_fk,
        response=_Sf46DummyResp(),
    )
    exp_old_b.run.steer_pending = True
    exp_new_b = _RobinSteerFakeRunActor(
        run_id="run_exp_fwd_new",
        session_id=exp_sid,
        session_key=exp_bk,
        boot_key=exp_bk,
        full_key=exp_fk,
        response=_Sf46DummyResp(),
    )
    try:
        _m_ve_gemini_robin_state._robin_park_stream(
            exp_sid,
            cast(_m_ve_gemini_common_contracts.RobinRunActorProtocol, exp_old_b),
        )
        _m_ve_gemini_robin_state._robin_park_stream(
            exp_sid,
            cast(_m_ve_gemini_common_contracts.RobinRunActorProtocol, exp_new_b),
        )
        popped_new = _m_ve_gemini_robin_state._robin_pop_parked_stream(exp_sid)
        assert popped_new is exp_new_b
        _m_ve_gemini_robin_state._ROBIN_PARKED_STREAMS.evict(
            cast(_m_ve_gemini_common_contracts.RobinRunActorProtocol, exp_new_b),
            extra_keys=(exp_sid, exp_bk, exp_fk),
        )
        for check_k in (exp_sid, exp_bk, exp_fk):
            assert _m_ve_gemini_robin_state._ROBIN_PARKED_STREAMS.get(check_k) is None
            assert check_k not in _m_ve_gemini_robin_state._ROBIN_PARKED_STREAMS
            assert (
                _m_ve_gemini_robin_state._ROBIN_PARKED_STREAMS.find_candidates(
                    (check_k,), expand_keys=(check_k,)
                )
                == []
            )
        assert (
            _m_ve_gemini_robin_state._ROBIN_PARKED_STREAMS.get("run::run_exp_fwd_old")
            is exp_old_b
        )
        assert (
            exp_old_b in _m_ve_gemini_robin_state._ROBIN_PARKED_STREAMS.unique_actors()
        )
    finally:
        _m_ve_gemini_robin_state._robin_evict_specific_parked_actor(
            cast(_m_ve_gemini_common_contracts.RobinRunActorProtocol, exp_old_b),
            exp_sid,
        )
        _m_ve_gemini_robin_state._robin_evict_specific_parked_actor(
            cast(_m_ve_gemini_common_contracts.RobinRunActorProtocol, exp_new_b),
            exp_sid,
        )

    # Rework r2 Group 3: Anonymous Turn 1 (B) + Turn 2 (A) sibling coexistence + dual _robin_resolve_parked_actor_for_turn + ::fork:: negative.
    anon_shared_bk = "bk_anon_r2_coexist_01"
    anon_full_a = "full_anon_r2_sub_a_01"
    tc_sub_b = "call_r2_coexist_sub_b"
    tc_sub_a = "call_r2_coexist_sub_a"
    actor_sub_b = _RobinSteerFakeRunActor(
        run_id="run_r2_coexist_sub_b",
        session_id=anon_shared_bk,
        session_key=anon_shared_bk,
        boot_key=anon_shared_bk,
        full_key="",
        response=_Sf46DummyResp(),
    )
    actor_sub_b.run.execution_state = "WAITING_TOOLS"
    actor_sub_b.pending_tool_calls = [{"id": tc_sub_b, "type": "function"}]
    actor_sub_a = _RobinSteerFakeRunActor(
        run_id="run_r2_coexist_sub_a",
        session_id=anon_full_a,
        session_key=anon_full_a,
        boot_key=anon_shared_bk,
        full_key=anon_full_a,
        response=_Sf46DummyResp(),
    )
    actor_sub_a.run.execution_state = "WAITING_TOOLS"
    actor_sub_a.pending_tool_calls = [{"id": tc_sub_a, "type": "function"}]
    try:
        _m_ve_gemini_robin_state._robin_park_stream(
            anon_shared_bk,
            cast(_m_ve_gemini_common_contracts.RobinRunActorProtocol, actor_sub_b),
        )
        _m_ve_gemini_robin_state._robin_park_stream(
            anon_full_a,
            cast(_m_ve_gemini_common_contracts.RobinRunActorProtocol, actor_sub_a),
        )
        coexist_cands = _m_ve_gemini_robin_state._ROBIN_PARKED_STREAMS.find_candidates(
            (anon_shared_bk,), expand_keys=(anon_shared_bk,)
        )
        assert actor_sub_b in coexist_cands and actor_sub_a in coexist_cands

        msgs_b: list[dict[str, object]] = [
            {"role": "user", "content": "shared subagent prompt"},
            {
                "role": "assistant",
                "content": "",
                "tool_calls": [
                    {
                        "id": tc_sub_b,
                        "type": "function",
                        "function": {"name": "read", "arguments": "{}"},
                    }
                ],
            },
            {"role": "tool", "tool_call_id": tc_sub_b, "content": "ok_b"},
        ]
        tv_b = _m_ve_gemini_robin_payload._gemini_parse_transcript(msgs_b)
        matched_b, kind_b, _ = (
            _m_ve_gemini_robin_state._robin_resolve_parked_actor_for_turn(
                tv_b,
                session_id=anon_shared_bk,
                session_key=anon_shared_bk,
                boot_key=anon_shared_bk,
                full_key="",
                pop_matched=False,
                messages=msgs_b,
            )
        )
        assert matched_b is actor_sub_b
        assert kind_b == "IN_FLIGHT_TOOL_CONTINUATION"

        msgs_a: list[dict[str, object]] = [
            {"role": "user", "content": "shared subagent prompt"},
            {"role": "assistant", "content": "turn 1 done"},
            {"role": "user", "content": "turn 2 work"},
            {
                "role": "assistant",
                "content": "",
                "tool_calls": [
                    {
                        "id": tc_sub_a,
                        "type": "function",
                        "function": {"name": "read", "arguments": "{}"},
                    }
                ],
            },
            {"role": "tool", "tool_call_id": tc_sub_a, "content": "ok_a"},
        ]
        tv_a = _m_ve_gemini_robin_payload._gemini_parse_transcript(msgs_a)
        matched_a, kind_a, _ = (
            _m_ve_gemini_robin_state._robin_resolve_parked_actor_for_turn(
                tv_a,
                session_id=anon_full_a,
                session_key=anon_full_a,
                boot_key=anon_shared_bk,
                full_key=anon_full_a,
                pop_matched=False,
                messages=msgs_a,
            )
        )
        assert matched_a is actor_sub_a
        assert kind_a == "IN_FLIGHT_TOOL_CONTINUATION"

        # Evict A: A's single-slot keys clear to None while shared boot_key falls back to B
        _m_ve_gemini_robin_state._ROBIN_PARKED_STREAMS.evict(
            cast(_m_ve_gemini_common_contracts.RobinRunActorProtocol, actor_sub_a),
            extra_keys=(anon_full_a, anon_shared_bk),
        )
        assert _m_ve_gemini_robin_state._ROBIN_PARKED_STREAMS.get(anon_full_a) is None
        assert anon_full_a not in _m_ve_gemini_robin_state._ROBIN_PARKED_STREAMS
        assert (
            _m_ve_gemini_robin_state._ROBIN_PARKED_STREAMS.get(anon_shared_bk)
            is actor_sub_b
        )
    finally:
        _m_ve_gemini_robin_state._robin_evict_specific_parked_actor(
            cast(_m_ve_gemini_common_contracts.RobinRunActorProtocol, actor_sub_b),
            anon_shared_bk,
        )
        _m_ve_gemini_robin_state._robin_evict_specific_parked_actor(
            cast(_m_ve_gemini_common_contracts.RobinRunActorProtocol, actor_sub_a),
            anon_full_a,
        )

    # ::fork:: negative check: even when boot_key != full_key, fork returns ()
    assert (
        _m_ve_gemini_robin_state._robin_anon_multi_boot_keys(
            "bk_fork_neg_01", "fk_fork_neg_01", "sk_parent::fork::f1"
        )
        == ()
    )
    assert (
        _m_ve_gemini_robin_state._robin_anon_multi_boot_keys(
            "bk_fork_neg_01", "", "sk_parent::fork::f2"
        )
        == ()
    )

    # Rework r2 Group 4: __setitem__ / clear() / multi_keys intersection filtering & empty-bucket cleanup.
    reg_g4 = _m_ve_gemini_common_models._RobinParkedRegistry()
    g4_single_k = "sk_r2_g4_single"
    g4_multi_k = "bk_r2_g4_multi"
    g4_a = _RobinSteerFakeRunActor(
        run_id="run_r2_g4_a",
        session_id="sid_r2_g4_a",
        session_key=g4_single_k,
        boot_key=g4_multi_k,
    )
    g4_b = _RobinSteerFakeRunActor(
        run_id="run_r2_g4_b",
        session_id="sid_r2_g4_b",
        session_key=g4_single_k,
        boot_key=g4_multi_k,
    )
    # park multi_keys filtering: only keys ∩ multi_set (non-empty, non-run::) enter _multi_bucket_keys
    reg_g4.park(
        cast(_m_ve_gemini_common_contracts.RobinRunActorProtocol, g4_a),
        (g4_multi_k, "run::run_r2_g4_a"),
        multi_keys=(g4_multi_k, "unlisted_key", "run::run_r2_g4_a"),
    )
    assert g4_multi_k in reg_g4._multi_bucket_keys
    assert "unlisted_key" not in reg_g4._multi_bucket_keys
    assert "run::run_r2_g4_a" not in reg_g4._multi_bucket_keys

    # __setitem__ ignores empty key and bare "run::"
    reg_g4[""] = cast(_m_ve_gemini_common_contracts.RobinRunActorProtocol, g4_a)
    reg_g4["run::"] = cast(_m_ve_gemini_common_contracts.RobinRunActorProtocol, g4_a)
    assert "" not in reg_g4._by_key
    assert "run::" not in reg_g4._by_key

    # __setitem__ on single-slot key overwrites in place without removing old rid from _by_run_id
    reg_g4[g4_single_k] = cast(
        _m_ve_gemini_common_contracts.RobinRunActorProtocol, g4_a
    )
    reg_g4[g4_single_k] = cast(
        _m_ve_gemini_common_contracts.RobinRunActorProtocol, g4_b
    )
    assert reg_g4._by_key[g4_single_k] == {"run_r2_g4_b"}
    assert reg_g4.get("run::run_r2_g4_a") is g4_a

    # __setitem__ on registered multi-bucket key appends (preserves multi-bucket tier)
    reg_g4[g4_multi_k] = cast(_m_ve_gemini_common_contracts.RobinRunActorProtocol, g4_b)
    assert reg_g4._by_key[g4_multi_k] == {"run_r2_g4_a", "run_r2_g4_b"}
    assert len(reg_g4.find_candidates((g4_multi_k,), expand_keys=(g4_multi_k,))) == 2

    # Empty bucket clears _multi_bucket_keys
    reg_g4.evict(cast(_m_ve_gemini_common_contracts.RobinRunActorProtocol, g4_a))
    reg_g4.evict(cast(_m_ve_gemini_common_contracts.RobinRunActorProtocol, g4_b))
    assert g4_multi_k not in reg_g4._multi_bucket_keys

    # clear() wipes _multi_bucket_keys and reusing same key without multi_keys reverts to single-slot
    reg_g4.park(
        cast(_m_ve_gemini_common_contracts.RobinRunActorProtocol, g4_a),
        (g4_multi_k, "run::run_r2_g4_a"),
        multi_keys=(g4_multi_k,),
    )
    assert g4_multi_k in reg_g4._multi_bucket_keys
    reg_g4.clear()
    assert not reg_g4._multi_bucket_keys
    reg_g4.park(
        cast(_m_ve_gemini_common_contracts.RobinRunActorProtocol, g4_a),
        (g4_multi_k, "run::run_r2_g4_a"),
    )
    reg_g4.park(
        cast(_m_ve_gemini_common_contracts.RobinRunActorProtocol, g4_b),
        (g4_multi_k, "run::run_r2_g4_b"),
    )
    assert g4_multi_k not in reg_g4._multi_bucket_keys
    assert reg_g4._by_key[g4_multi_k] == {"run_r2_g4_b"}
    assert reg_g4.pop(g4_multi_k, None) is g4_b
    assert reg_g4.get(g4_multi_k) is None

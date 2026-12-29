"""Deterministic offline tests for Robin multi-subagent parked registry and concurrent boot_key isolation."""

from __future__ import annotations

import asyncio
from typing import cast

import aiohttp

import ve.core.config as _m_ve_core_config
import ve.gemini.common.contracts as _m_ve_gemini_common_contracts
import ve.gemini.common.models as _m_ve_gemini_common_models
import ve.gemini.robin.actor as _m_ve_gemini_robin_actor
import ve.gemini.robin.client as _m_ve_gemini_robin_client
import ve.gemini.robin.payload as _m_ve_gemini_robin_payload
import ve.gemini.robin.projectors as _m_ve_gemini_robin_projectors
import ve.gemini.robin.state as _m_ve_gemini_robin_state
import ve.gemini.robin.stream_decoder as _m_ve_gemini_robin_stream_decoder
import ve.gemini.robin.tool_ledger as _m_ve_gemini_robin_tool_ledger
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
    )
    reg.park(
        cast(_m_ve_gemini_common_contracts.RobinRunActorProtocol, actor_b),
        (shared_bk, "sid_reg_sub_b", "run::run_reg_sub_b"),
    )

    # Multi-subagent visibility under the same boot_key
    cands = reg.find_candidates((shared_bk,))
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
                    (prod_bk,)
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

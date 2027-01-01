from __future__ import annotations
from ve.gemini.common.models import _gemini_guess_file_mime
from ve.gemini.common.models import _ROBIN_SESSION_STATE_LOCK
from ve.gemini.common.models import _ROBIN_SESSION_STATE_CACHE
from ve.gemini.common.models import _ROBIN_ACTIVE_RUNS
from ve.gemini.robin.projectors import _RobinRunState
from ve.gemini.robin.actor import _gemini_base_payload
from ve.core.paths import _ve_get_global, _ve_patch_global

from Crypto.Cipher import AES
from typing import (
    Any,
    cast,
)
from pathlib import Path
import aiohttp
import asyncio
import base64
import binascii
import json
import os
import struct
import tempfile
import time
import zlib

from ve.testing.registry import selftest
import ve.gateway.routes.models_debug as _m_ve_gateway_routes_models_debug
import ve.gemini.common.store as _m_ve_gemini_common_store
import ve.gemini.robin.auth as _m_ve_gemini_robin_auth
import ve.gemini.robin.relay_client as _m_ve_gemini_robin_relay_client
from ve.core.config import (
    GEMINI_AGY_CLI_CLIENT_ID,
    GEMINI_AGY_HUB_CLIENT_ID,
    GEMINI_AGY_HUB_CLIENT_SECRET,
    GEMINI_AISTUDIO_ENDPOINT,
    GEMINI_AISTUDIO_EXPOSED_MODELS,
    GEMINI_APP_CLIENT_ID,
    GEMINI_APP_CLIENT_SECRET,
    GEMINI_APP_EXPOSED_MODELS,
    GEMINI_ARGO_CONTAINER_MAGIC,
    GEMINI_ARGO_KEYSTORE_MAGIC,
    GEMINI_EXPOSED_MODELS,
    GEMINI_OAUTH_TOKEN_URL,
    GEMINI_THINKING_SUFFIXES,
)
from ve.gemini.aistudio.common import (
    _ais_get_model_info,
)
from ve.gemini.common.flight_recorder import (
    _TOOL_CALL_WAIT_OWNERS,
    _emit_tool_call_event,
    _gemini_debug_enabled,
    _gemini_debug_log_event,
    _tool_call_args_digest,
)
from ve.gemini.common.models import (
    GEMINI_ROBIN_ABORT_GENERATION_URL,
    GEMINI_ROBIN_CLIENT_CAPABILITIES,
    GEMINI_ROBIN_EXECUTE_REMOTE_TOOLS_URL,
    GEMINI_ROBIN_LIST_CONVERSATIONS_URL,
    GEMINI_ROBIN_MODE_CATEGORY_COMPLEX_TASK,
    GEMINI_ROBIN_MODE_CATEGORY_FLASH,
    GEMINI_ROBIN_MODE_CATEGORY_PRO,
    GEMINI_ROBIN_PRESENCE_INTERVAL_SECONDS,
    GEMINI_ROBIN_PROD_URL,
    GEMINI_ROBIN_REGISTER_DEVICE_URL,
    GEMINI_ROBIN_REPORT_PRESENCE_URL,
    GEMINI_ROBIN_USER_STATUS_URL,
    GeminiModelSpec,
    GeminiStreamError,
    _GEMINI_INTERNAL_PAYLOAD_KEYS,
    _GeminiStreamConverter,
    _ROBIN_BARD_MODE_BY_ACCOUNT,
    _ROBIN_IDENTITY_LOCK,
    _robin_detect_model_downgrade,
)
from ve.gemini.common.protobuf import (
    _pb_bytes_field,
    _pb_encode_struct,
    _pb_iter_fields,
    _pb_varint_field,
    _robin_build_register_device_request,
    _robin_get_device_id,
    _robin_infer_attachment_file_type,
    _robin_pack_grpc_frames,
    _robin_unpack_grpc_frames,
)
from ve.gemini.common.store import (
    _dsh_conversation_keys,
    _dsh_extract_policy,
    _dsh_extract_title_request_boot_key,
    _dsh_has_prior_turn,
    _dsh_normalize_first_user_fingerprint,
    _is_gemini_title_generation_request,
    _robin_extract_aligned_user_query,
    _robin_extract_connected_folders,
    _robin_extract_dsh_prompt_context,
)
from ve.gemini.robin.actor import (
    _RobinRunActor,
    _robin_extract_delta_tool_outputs,
)
from ve.gemini.robin.auth import (
    _GEMINI_RUNTIME_TOKEN_CACHE,
    _GEMINI_RUNTIME_TOKEN_LOCK,
    _gemini_discover_credentials,
    _gemini_parse_token_string,
    _gemini_read_gemini_app_credentials,
    _robin_account_bard_mode_id,
    _robin_account_key,
)
from ve.gemini.robin.client import (
    GeminiHTTPClient,
    _direct_gemini_chat_response,
)
from ve.gemini.robin.payload import (
    _robin_build_execute_remote_tools_result_frames,
    _robin_build_process_query_frames,
    _robin_build_report_presence_frame,
    _robin_build_resume_turn_frames,
    _robin_truncate_tool_output,
)
from ve.gemini.robin.projectors import (
    _RobinActionCardFilter,
    _RobinStateTape,
    _RobinThoughtProjector,
    _robin_parse_process_query_response,
)
from ve.gemini.robin.relay_client import (
    _relay_bind_active_run,
    _relay_clear_active_run,
    _relay_open_waiter,
    _relay_record_pq_announcement,
    _relay_resolve_target,
)
from ve.gemini.robin.state import (
    _robin_pop_parked_stream,
    _robin_release_parked_stream_sync,
)
from ve.gemini.robin.stream_decoder import _RobinStreamDecoder
from ve.gemini.robin.test.support import (
    _GOLDEN_TURN1_ZLIB_B64,
    _GOLDEN_TURN2_ZLIB_B64,
    _SELFTEST_DSH_CHECKOUT,
    _SELFTEST_WORKSPACE,
    _SELFTEST_WORKSPACE_FILE,
)
from ve.gemini.robin.tool_ledger import (
    _RobinToolLedger,
    _robin_build_dsh_mcp_description,
)


@selftest(domain="gemini.common", inline=True)
def test_gemini_stored_token_and_keyring_decoding():
    raw_stored = json.dumps(
        {
            "token": {
                "access_token": "ya29.test-access",
                "refresh_token": "1//test-refresh",
                "expiry": "2030-01-01T00:00:00Z",
            },
            "auth_method": "gcp",
            "project_id": "test-caic-proj",
            "region": "us-central1",
            "user_tier": "g1-ultra-tier",
            "tier_display_name": "Gemini Ultra",
        }
    )
    b64_wrapped = "go-keyring-base64:" + base64.b64encode(
        raw_stored.encode("utf-8")
    ).decode("ascii")
    hex_wrapped = binascii.hexlify(b64_wrapped.encode("utf-8")).decode("ascii")

    creds = _gemini_parse_token_string(hex_wrapped, source_path="keychain:test")
    assert len(creds) == 1
    cred = creds[0]
    assert cred.access_token == "ya29.test-access"
    assert cred.refresh_token == "1//test-refresh"
    assert cred.auth_method == "gcp"
    assert cred.client_id == GEMINI_AGY_HUB_CLIENT_ID
    assert cred.client_secret == GEMINI_AGY_HUB_CLIENT_SECRET
    assert cred.project_id == "test-caic-proj"
    assert cred.user_tier == "g1-ultra-tier"
    assert not cred.needs_refresh(now_epoch=1700000000.0)

    consumer_creds = _gemini_parse_token_string(
        json.dumps(
            {
                "token": {"refresh_token": "1//consumer-refresh"},
                "auth_method": "consumer",
            }
        )
    )
    assert len(consumer_creds) == 1
    assert consumer_creds[0].client_id == GEMINI_AGY_CLI_CLIENT_ID
    assert consumer_creds[0].needs_refresh(now_epoch=1700000000.0)

    def _encrypt_argo(
        plaintext: bytes, aes_key: bytes, key_id: int = 1, key_ver: int = 1
    ) -> bytes:
        nonce = b"123456789012"
        cipher = AES.new(aes_key, AES.MODE_GCM, nonce=nonce)
        ct, tag = cipher.encrypt_and_digest(plaintext)
        ct_and_tag = ct + tag
        preamble = (
            _pb_varint_field(1, key_id)
            + _pb_varint_field(2, key_ver)
            + _pb_varint_field(3, 1)
            + _pb_bytes_field(4, nonce)
            + _pb_varint_field(5, len(ct_and_tag))
        )
        return (
            GEMINI_ARGO_CONTAINER_MAGIC
            + struct.pack("<I", len(preamble))
            + preamble
            + ct_and_tag
        )

    test_aes_key = b"K" * 32
    key_entry = (
        _pb_varint_field(1, 1)
        + _pb_varint_field(2, 1)
        + _pb_bytes_field(4, test_aes_key)
    )
    keystore_pb = _pb_varint_field(1, GEMINI_ARGO_KEYSTORE_MAGIC) + _pb_bytes_field(
        2, key_entry
    )
    keystore_hex = binascii.hexlify(keystore_pb)

    with tempfile.TemporaryDirectory() as tmpdir:
        tmp_path = Path(tmpdir)
        user1_dir = tmp_path / "Data" / "user1"
        user2_dir = tmp_path / "Data" / "user2"
        user1_dir.mkdir(parents=True, exist_ok=True)
        user2_dir.mkdir(parents=True, exist_ok=True)
        acct_cfg_pb = (
            _pb_bytes_field(4, b"user2")
            + _pb_bytes_field(6, _pb_bytes_field(1, b"user1") + _pb_varint_field(2, 2))
            + _pb_bytes_field(6, _pb_bytes_field(1, b"user2") + _pb_varint_field(2, 2))
        )
        (tmp_path / "account_config").write_bytes(acct_cfg_pb)
        cred_active_pb = (
            _pb_bytes_field(1, b"gaia-active")
            + _pb_bytes_field(2, b"active@example.com")
            + _pb_bytes_field(4, b"1//gemini-app-active-refresh")
        )
        cred_sec_pb = (
            _pb_bytes_field(1, b"gaia-sec")
            + _pb_bytes_field(2, b"sec@example.com")
            + _pb_bytes_field(4, b"1//gemini-app-secondary-refresh")
        )
        (user2_dir / "auth").write_bytes(_encrypt_argo(cred_active_pb, test_aes_key))
        (user1_dir / "auth").write_bytes(_encrypt_argo(cred_sec_pb, test_aes_key))

        app_creds = _gemini_read_gemini_app_credentials(
            allow_subprocess=False,
            data_dir=tmp_path,
            keystore_bytes=keystore_hex,
        )
        assert len(app_creds) == 1
        assert app_creds[0].refresh_token == "1//gemini-app-active-refresh"
        assert app_creds[0].auth_method == "gemini_app"
        assert app_creds[0].client_id == GEMINI_APP_CLIENT_ID
        assert app_creds[0].client_secret == GEMINI_APP_CLIENT_SECRET
        assert "user2/auth" in app_creds[0].source_path


@selftest(domain="gemini.common", inline=True)
def test_gemini_model_spec_and_envelopes():
    # 1. Golden Turn 1 (34 frames) & Turn 2 (43 frames) exact reasoning_content verification
    expected_turn1 = (
        "我已随机调用了两个可用工具，正等待它们完成。  \n"
        "Searched for Nevada weather forecast  \n"
        "Browsed example.com for demonstration  \n"
        "我已使用多个来源提炼了初步的理解。"
    )
    expected_turn2 = (
        "我已尝试随机调用客户端工具并准备好回复了。"
        "我已并行调用了两个不同的工具，检索了指定目录中的文件列表，并按名称搜索了另一个目录。  \n"
        "Listing directory  \n"
        "Finding by name  \n"
        "我已使用两个客户端工具来查找和列出相关信息。"
    )

    raw_turn1 = zlib.decompress(base64.b64decode(_GOLDEN_TURN1_ZLIB_B64))
    raw_turn2 = zlib.decompress(base64.b64decode(_GOLDEN_TURN2_ZLIB_B64))

    for label, raw_stream, expected_thought, expected_live_count in (
        ("turn1", raw_turn1, expected_turn1, 14),
        ("turn2", raw_turn2, expected_turn2, 20),
    ):
        frames = _robin_unpack_grpc_frames(bytearray(raw_stream))
        expected_server_attr = next(
            p["attribution"]
            for fr in frames
            if (p := _robin_parse_process_query_response(fr)).get("attribution")
        )
        assert expected_server_attr, f"{label} stream must carry server f30 attribution"

        # Path A: Live streaming via _RobinStreamDecoder (including arbitrary byte fragmentation)
        dec_live = _RobinStreamDecoder(
            f"chatcmpl-{label}", 1700000000, "gemini:gemini-4-neon"
        )
        emitted_deltas: list[str] = []
        step = 137
        for offset in range(0, len(raw_stream), step):
            chunks = dec_live.feed_bytes(raw_stream[offset : offset + step])
            for ch in chunks:
                rc = ch["choices"][0]["delta"].get("reasoning_content")
                if rc:
                    emitted_deltas.append(rc)
        assert len(emitted_deltas) >= 2
        assert emitted_deltas[0] == f"{expected_server_attr}\n\n", (
            f"{label} first reasoning chunk must equal server f30 attribution {expected_server_attr!r}, got {emitted_deltas[0]!r}"
        )
        assert "".join(emitted_deltas[1:]) == expected_thought, (
            f"{label} Path A mismatch: {''.join(emitted_deltas[1:])!r} != {expected_thought!r}"
        )
        assert len(dec_live.run.state_tape.entries) == expected_live_count
        assert not dec_live.run.state_tape.projection_conflict
        assert dec_live.is_completed and dec_live.eod

        # Path B: Reconstruct strictly from terminal H = .1003.1.8[] snapshot
        terminal_h: list[bytes] = []
        for fr in frames:
            parsed_fr = _robin_parse_process_query_response(fr)
            if parsed_fr["history_states_raw"]:
                terminal_h = parsed_fr["history_states_raw"]
                break
        assert len(terminal_h) == expected_live_count
        tape_b = _RobinStateTape()
        assert tape_b.reconcile_terminal_history(terminal_h)
        proj_b = _RobinThoughtProjector(tape_b)
        assert proj_b.consume_delta() == expected_thought
        # Second terminal patch frame with identical H must calibrate without duplicating
        assert not tape_b.reconcile_terminal_history(terminal_h)
        assert proj_b.consume_delta() == ""

    # Verify locale- and account-agnostic server attribution across arbitrary `f30` strings:
    # when Frame 1 is a status-only pre-candidate frame (`response_id == ""`, no `f25`/`f41`) with
    # localized placeholder `f30` (e.g. English "Used Legacy model" or Chinese "使用了 旧版 模型")
    # and a live thought state, and Frame 2 is the authoritative candidate frame (`response_id == "rc_..."`,
    # `f25 = response_bard_mode_id`, `f41 = resolved_mode_category`) carrying the account's actual
    # `f30 = model_attribution_name` (encoded directly as a wire string), `_RobinStreamDecoder`
    # must emit the exact candidate-frame `f30` string across all languages without hardcoded locale strings.
    for srv_idx, (pre_status_attr, dynamic_server_attr) in enumerate(
        (
            ("使用了 旧版 模型", "使用了 4 Neon 模型"),
            ("使用了 旧版 模型", "使用了 4 Carbon 模型"),
            ("使用了 旧版 模型", "使用了 旧版 模型"),
            ("Used Legacy model", "Used 4 Helium model"),
            ("Used Legacy model", "Used 3.1 Pro model"),
            ("Used Legacy model", "Used Legacy model"),
        )
    ):
        pre_rc_cgr = (
            _pb_bytes_field(
                2,
                _pb_bytes_field(1, "c_attr_01")
                + _pb_bytes_field(2, f"r_attr_{srv_idx}"),
            )
            + _pb_bytes_field(
                6, _pb_bytes_field(13, _pb_bytes_field(4, "第一阶段思考。\n\n\n"))
            )
            + _pb_bytes_field(30, pre_status_attr.encode("utf-8"))
        )
        pre_rc_frame = _pb_bytes_field(1003, _pb_bytes_field(1, pre_rc_cgr))
        rc_cgr = (
            _pb_bytes_field(
                1,
                _pb_bytes_field(1, f"rc_attr_{srv_idx}")
                + _pb_bytes_field(2, _pb_bytes_field(1, "已完成回答。"))
                + _pb_varint_field(19, 2),
            )
            + _pb_bytes_field(
                2,
                _pb_bytes_field(1, "c_attr_01")
                + _pb_bytes_field(2, f"r_attr_{srv_idx}"),
            )
            + _pb_bytes_field(25, "56fdd199312815e2")
            + _pb_bytes_field(30, dynamic_server_attr.encode("utf-8"))
            + _pb_varint_field(41, 1)
        )
        rc_frame = _pb_bytes_field(
            1003, _pb_bytes_field(1, rc_cgr) + _pb_varint_field(2, 1)
        )
        dec_dyn = _RobinStreamDecoder(
            f"chatcmpl-dyn-{srv_idx}",
            1700000000,
            "gemini:app/gemini-4-carbon-medium",
        )
        ch_1 = dec_dyn.feed_bytes(_robin_pack_grpc_frames([pre_rc_frame]))
        assert ch_1 == [], (
            f"pre-rc frame must not emit status-frame fallback attribution before candidate frame arrives, got {ch_1}"
        )
        ch_2 = dec_dyn.feed_bytes(_robin_pack_grpc_frames([rc_frame]))
        rc_deltas = [
            c["choices"][0]["delta"].get("reasoning_content")
            for c in ch_2
            if c["choices"][0]["delta"].get("reasoning_content")
        ]
        assert rc_deltas == [f"{dynamic_server_attr}\n\n", "第一阶段思考。"], (
            f"expected exact server attribution {dynamic_server_attr!r}, got {rc_deltas!r}"
        )

    # Verify mid-turn rollover (`eod: true` with `is_completed: false`) + early ERT tool call
    # arriving BEFORE the first `rc_...` candidate frame never leaks status-frame `"Used Legacy model"`:
    rollover_status_frame = _pb_bytes_field(
        1003,
        _pb_bytes_field(
            1,
            _pb_bytes_field(
                2,
                _pb_bytes_field(1, "c_roll_01") + _pb_bytes_field(2, "r_roll_01"),
            )
            + _pb_bytes_field(30, b"Used Legacy model"),
        )
        + _pb_varint_field(2, 1),
    )
    ert_early_tool_frame = _pb_bytes_field(
        2,
        _pb_bytes_field(
            1,
            _pb_bytes_field(1, b"client:view_file")
            + _pb_bytes_field(2, b"call_early_ert_01")
            + _pb_bytes_field(
                3,
                _pb_encode_struct({"AbsolutePath": f"{_SELFTEST_WORKSPACE}/test.py"}),
            ),
        )
        + _pb_bytes_field(5, b"c_roll_01"),
    )
    post_rollover_rc_frame = _pb_bytes_field(
        1003,
        _pb_bytes_field(
            1,
            _pb_bytes_field(
                1,
                _pb_bytes_field(1, "rc_roll_01")
                + _pb_bytes_field(
                    2,
                    _pb_bytes_field(
                        1,
                        "See [test.py](https://www.google.com/search?q=file:///w/workspace/test.py%23L10-L20).",
                    ),
                )
                + _pb_varint_field(19, 2),
            )
            + _pb_bytes_field(
                2,
                _pb_bytes_field(1, "c_roll_01") + _pb_bytes_field(2, "r_roll_01"),
            )
            + _pb_bytes_field(
                6,
                _pb_bytes_field(
                    13,
                    _pb_bytes_field(4, "Post-rollover thought.\n\n\n")
                    + _pb_bytes_field(
                        9, ("```user\n" + ("long prompt " * 30)).encode("utf-8")
                    ),
                ),
            )
            + _pb_bytes_field(25, "95a4c0abcba24364")
            + _pb_bytes_field(30, b"Used 4 Neon model")
            + _pb_varint_field(41, 8),
        )
        + _pb_varint_field(2, 1),
    )
    dec_roll = _RobinStreamDecoder(
        "chatcmpl-roll-01",
        1700000000,
        "gemini:app/gemini-4-carbon-medium",
        dsh_tools=[
            {
                "type": "function",
                "function": {
                    "name": "read",
                    "parameters": {
                        "type": "object",
                        "properties": {"file_path": {"type": "string"}},
                    },
                },
            }
        ],
    )
    assert dec_roll.feed_bytes(_robin_pack_grpc_frames([rollover_status_frame])) == []
    ert_early_chunks = dec_roll.feed_ert_bytes(
        _robin_pack_grpc_frames([ert_early_tool_frame])
    )
    assert all(
        not c["choices"][0]["delta"].get("reasoning_content") for c in ert_early_chunks
    ), (
        f"Early ERT tool call must not emit 'Used Legacy model' banner, got {ert_early_chunks}"
    )
    rc_after_roll_chunks = dec_roll.feed_bytes(
        _robin_pack_grpc_frames([post_rollover_rc_frame])
    )
    assert dec_roll.conversation_title == "", (
        f"Oversized L.13.9 title_s9 must be filtered out, got {dec_roll.conversation_title!r}"
    )
    rc_after_roll_reasoning = [
        c["choices"][0]["delta"].get("reasoning_content")
        for c in rc_after_roll_chunks
        if c["choices"][0]["delta"].get("reasoning_content")
    ]
    assert rc_after_roll_reasoning == [
        "Used 4 Neon model\n\n",
        "Post-rollover thought.",
    ]
    rc_after_roll_content = "".join(
        c["choices"][0]["delta"].get("content") or "" for c in rc_after_roll_chunks
    )
    assert rc_after_roll_content == "See [test.py](/w/workspace/test.py#L10-L20).", (
        f"Expected Google search redirect and file:/// stripped and %23 restored, got {rc_after_roll_content!r}"
    )
    # Also verify 1-char streaming fragmentation across `_RobinActionCardFilter` for `https://www.google.com/search?q=file:///...%23L1` while leaving bare `file:///...` untouched
    frag_filter = _RobinActionCardFilter()
    raw_redir_md = (
        "查看 [voice_edge.py](https://www.google.com/search?q=file:///w/workspace/voice_edge.py%23L54684-L54971) "
        "与 [doc.md](http://www.google.com/search?q=file:///w/workspace/doc.md%23section) "
        "以及 [local.py](file:///w/workspace/local.py#L9) 和 `file:///` 完成。"
    )
    frag_out: list[str] = []
    for ch_c in raw_redir_md:
        frag_out.append(frag_filter.feed(ch_c))
    frag_out.append(frag_filter.flush())
    assert "".join(frag_out) == (
        "查看 [voice_edge.py](/w/workspace/voice_edge.py#L54684-L54971) "
        "与 [doc.md](/w/workspace/doc.md#section) "
        "以及 [local.py](file:///w/workspace/local.py#L9) 和 `file:///` 完成。"
    )
    assert not frag_filter.seen

    # Verify exception: the first row of any thought block (initial or after tool handoff)
    # never gets a leading newline regardless of whether it is `text` or `tool`.
    tape_blocks = _RobinStateTape()
    proj_blocks = _RobinThoughtProjector(tape_blocks)
    tool_l_1 = _pb_bytes_field(
        13, _pb_bytes_field(1, _pb_bytes_field(1, b"Listing directory"))
    )
    text_l_1 = _pb_bytes_field(13, _pb_bytes_field(4, b"First block text.\n\n\n"))
    tape_blocks.append_live(tool_l_1)
    assert proj_blocks.consume_delta() == "Listing directory"
    tape_blocks.append_live(text_l_1)
    assert proj_blocks.consume_delta() == "  \nFirst block text."
    # Start a new thought block (e.g. after TOOL_HANDOFF resume) starting with a tool row
    proj_blocks.mark_new_thought_block()
    tool_l_2 = _pb_bytes_field(
        13, _pb_bytes_field(1, _pb_bytes_field(1, b"Reading file"))
    )
    text_l_2 = _pb_bytes_field(13, _pb_bytes_field(4, b"Second block text.\n\n\n"))
    tape_blocks.append_live(tool_l_2)
    assert proj_blocks.consume_delta() == "Reading file"
    tape_blocks.append_live(text_l_2)
    assert proj_blocks.consume_delta() == "  \nSecond block text."
    # Start another thought block starting with a text row
    proj_blocks.mark_new_thought_block()
    text_l_3 = _pb_bytes_field(13, _pb_bytes_field(4, b"Third block text.\n\n\n"))
    tape_blocks.append_live(text_l_3)
    assert proj_blocks.consume_delta() == "Third block text."

    # Verify `resumeTurn` rollover deduplicates replayed live states from index 0
    # and only projects genuinely new status entries after the replay prefix.
    proj_blocks.mark_new_thought_block()
    tape_blocks.on_stream_rollover()
    proj_blocks.on_stream_rollover()
    for replayed_l in (tool_l_1, text_l_1, tool_l_2, text_l_2, text_l_3):
        tape_blocks.append_live(replayed_l)
        assert proj_blocks.consume_delta() == ""
    text_l_4 = _pb_bytes_field(
        13, _pb_bytes_field(4, b"Fourth block after rollover.\n\n\n")
    )
    tape_blocks.append_live(text_l_4)
    assert proj_blocks.consume_delta() == "Fourth block after rollover."
    assert len(tape_blocks.entries) == 6
    assert len(proj_blocks.rows) == 6

    # 2. Verify ProcessQuery 3-frame and 4-frame wire layout, connected_folders in all 3 places,
    #    model category / variant routing (f47 & f66), and optional field 48 behavior.
    spec_carbon = GeminiModelSpec.from_public_id("gemini:app/gemini-4-carbon-high")
    assert spec_carbon.robin_mode_category == GEMINI_ROBIN_MODE_CATEGORY_COMPLEX_TASK
    assert spec_carbon.robin_mode_variant_id == ""
    spec_helium = GeminiModelSpec.from_public_id("gemini:app/gemini-4-helium-high")
    assert spec_helium.robin_mode_category == GEMINI_ROBIN_MODE_CATEGORY_FLASH
    assert spec_helium.robin_mode_variant_id == ""
    spec_neon = GeminiModelSpec.from_public_id("gemini:app/gemini-4-neon-high")
    assert spec_neon.robin_mode_category == GEMINI_ROBIN_MODE_CATEGORY_PRO
    assert spec_neon.robin_mode_variant_id == ""
    spec_neon_base = GeminiModelSpec.from_public_id("gemini:app/gemini-4-neon")
    assert spec_neon_base.upstream_id == "gemini-4-neon-high"
    assert spec_neon_base.thinking_level == "HIGH"
    assert spec_neon_base.robin_mode_category == GEMINI_ROBIN_MODE_CATEGORY_PRO
    assert spec_neon_base.robin_mode_variant_id == ""
    spec_neon_ais = GeminiModelSpec.from_public_id("gemini:aistudio/gemini-4-neon")
    assert spec_neon_ais.endpoint == GEMINI_AISTUDIO_ENDPOINT
    assert spec_neon_ais.upstream_id == "gemini-4-neon"
    assert spec_neon_ais.thinking_level == "HIGH"
    assert spec_neon_ais.aistudio_mode == "playground"
    spec_neon_ais_low = GeminiModelSpec.from_public_id(
        "gemini:aistudio/gemini-4-neon-low"
    )
    assert spec_neon_ais_low.upstream_id == "gemini-4-neon"
    assert spec_neon_ais_low.thinking_level == "LOW"
    spec_neon_ais_build = GeminiModelSpec.from_public_id(
        "gemini:aistudio/gemini-4-neon-build-medium"
    )
    assert spec_neon_ais_build.upstream_id == "gemini-4-neon"
    assert spec_neon_ais_build.thinking_level == "MEDIUM"
    assert spec_neon_ais_build.aistudio_mode == "build"
    assert _ais_get_model_info("gemini-4-neon").model_id == "gemini-4-neon"
    assert (
        _gemini_guess_file_mime("sample_doc.docx")
        == "application/vnd.openxmlformats-officedocument.wordprocessingml.document"
    )
    assert (
        _robin_infer_attachment_file_type(
            _gemini_guess_file_mime("sample_doc.docx"), "sample_doc.docx"
        )
        == 10
    )
    assert (
        _gemini_guess_file_mime("sample_sheet.xlsx")
        == "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"
    )
    assert (
        _gemini_guess_file_mime("sample_slides.pptx")
        == "application/vnd.openxmlformats-officedocument.presentationml.presentation"
    )
    assert _gemini_guess_file_mime("sample_archive.zip") == "application/zip"
    assert _gemini_guess_file_mime("sample_script.py") == "text/x-python"
    assert _gemini_guess_file_mime("sample_photo.heic") == "image/heic"
    assert (
        _gemini_guess_file_mime("sample_unknown.vebin", "application/octet-stream")
        == "application/octet-stream"
    )

    robin_frames_3 = _robin_build_process_query_frames(
        query_text="Explain quantum computing",
        conversation_id="",
        thinking_level="HIGH",
        mode_category=spec_carbon.robin_mode_category,
        mode_variant_id="test-variant",
        include_thinking_field_48=False,
    )
    assert len(robin_frames_3) == 3
    f0_top = {fno: val for fno, _, val in _pb_iter_fields(robin_frames_3[0])}
    assert set(f0_top.keys()) == {1000}
    init_map = {fno: val for fno, _, val in _pb_iter_fields(bytes(f0_top[1000]))}
    cgr_outer = {fno: val for fno, _, val in _pb_iter_fields(bytes(init_map[1001]))}
    cgr_fields = {fno: val for fno, _, val in _pb_iter_fields(bytes(cgr_outer[1]))}
    # Turn 1 RequestIdentifiers (field 4) must be 3 present-empty strings: 0a 00 12 00 1a 00
    assert bytes(cgr_fields[4]) == b"\n\x00\x12\x00\x1a\x00"
    assert cgr_fields.get(47) == GEMINI_ROBIN_MODE_CATEGORY_COMPLEX_TASK
    assert bytes(cgr_fields.get(66, b"")) == b"test-variant"
    assert 48 not in cgr_fields

    robin_frames_flash = _robin_build_process_query_frames(
        query_text="Quick question",
        conversation_id="",
        thinking_level="LOW",
        mode_category=spec_helium.robin_mode_category,
        mode_variant_id=spec_helium.robin_mode_variant_id,
        include_thinking_field_48=True,
    )
    f0_fl_top = {fno: val for fno, _, val in _pb_iter_fields(robin_frames_flash[0])}
    init_fl_map = {fno: val for fno, _, val in _pb_iter_fields(bytes(f0_fl_top[1000]))}
    cgr_fl_outer = {
        fno: val for fno, _, val in _pb_iter_fields(bytes(init_fl_map[1001]))
    }
    cgr_fl_fields = {
        fno: val for fno, _, val in _pb_iter_fields(bytes(cgr_fl_outer[1]))
    }
    assert cgr_fl_fields.get(47) == GEMINI_ROBIN_MODE_CATEGORY_FLASH
    assert cgr_fl_fields.get(48) == 3  # LOW = 3
    assert 66 not in cgr_fl_fields

    # When include_thinking_field_48=True, field 48 is passed through
    robin_frames_4 = _robin_build_process_query_frames(
        query_text="Run local tool",
        conversation_id="c_test_456",
        parent_request_id="r_prev_1",
        parent_response_id="rc_prev_1",
        thinking_level="HIGH",
        device_id="DEV-UUID-9999",
        connected_folders=[
            _SELFTEST_WORKSPACE,
            "/tmp",
        ],
        include_thinking_field_48=True,
    )
    assert len(robin_frames_4) == 4
    f0_4_top = {fno: val for fno, _, val in _pb_iter_fields(robin_frames_4[0])}
    init_4_map = {fno: val for fno, _, val in _pb_iter_fields(bytes(f0_4_top[1000]))}
    cgr_4_outer = {fno: val for fno, _, val in _pb_iter_fields(bytes(init_4_map[1001]))}
    cgr_4_fields = {fno: val for fno, _, val in _pb_iter_fields(bytes(cgr_4_outer[1]))}
    assert cgr_4_fields.get(48) == 2  # HIGH = 2
    # Frame 0 UserQuery.f1 and Frame 2 [1007].f1 must carry identical query_text bytes
    uq_f1 = {fno: val for fno, _, val in _pb_iter_fields(bytes(cgr_4_fields[1]))}[1]
    f2_top = {fno: val for fno, _, val in _pb_iter_fields(robin_frames_4[2])}
    f2_u = {fno: val for fno, _, val in _pb_iter_fields(bytes(f2_top[1007]))}[1]
    assert bytes(uq_f1) == bytes(f2_u) == b"Run local tool"

    # Check connected_folders in Location 1 (RegisterDeviceRequest.f5.f3),
    # Location 2 (ClientGenerateRequest.f51.f3.f3), and Location 3 (deviceContextRequest.[1008].f2.f2.[1033].f1)
    reg_pb = _robin_build_register_device_request(
        device_id="DEV-UUID-9999",
        connected_folders=[
            _SELFTEST_WORKSPACE,
            "/tmp",
        ],
    )
    reg_top = {fno: val for fno, _, val in _pb_iter_fields(reg_pb)}
    reg_f3 = [
        bytes(ifval).decode("utf-8")
        for fno, _, val in _pb_iter_fields(bytes(reg_top[5]))
        if fno == 3
        for ifno, _, ifval in _pb_iter_fields(bytes(val))
        if ifno == 1
    ]
    assert reg_f3 == [_SELFTEST_WORKSPACE, "/tmp"]

    rem_target = {fno: val for fno, _, val in _pb_iter_fields(bytes(cgr_4_fields[51]))}
    cgr_f3 = [
        bytes(ifval).decode("utf-8")
        for fno, _, val in _pb_iter_fields(bytes(rem_target[3]))
        if fno == 3
        for ifno, _, ifval in _pb_iter_fields(bytes(val))
        if ifno == 1
    ]
    assert cgr_f3 == [_SELFTEST_WORKSPACE, "/tmp"]

    f1_top = {fno: val for fno, _, val in _pb_iter_fields(robin_frames_4[1])}
    f1_l2 = {fno: val for fno, _, val in _pb_iter_fields(bytes(f1_top[1008]))}[2]
    f1_l2_2 = {fno: val for fno, _, val in _pb_iter_fields(bytes(f1_l2))}[2]
    f1_exts = {fno: val for fno, _, val in _pb_iter_fields(bytes(f1_l2_2))}
    ctx_f1 = [
        bytes(ifval).decode("utf-8")
        for fno, _, val in _pb_iter_fields(bytes(f1_exts[1033]))
        if fno == 1
        for ifno, _, ifval in _pb_iter_fields(bytes(val))
        if ifno == 1
    ]
    assert ctx_f1 == [_SELFTEST_WORKSPACE, "/tmp"]

    # 3. Verify dual-key Session Identity (`boot_key` + `full_key`), Turn 1 isolation,
    #    DSH 3-mode permission prompt alignment (`read-only`, `workspace-write`, `danger-full-access`),
    #    and strict `connected_folders` extraction (never polluted by DSH checkout path or `~`).
    assert 726 not in GEMINI_ROBIN_CLIENT_CAPABILITIES
    msgs_t1 = [
        {
            "role": "system",
            "content": (
                "You are an AI agent powered by DeepSeek Harness.\n"
                f"The DeepSeek Harness implementation checkout is at {_SELFTEST_DSH_CHECKOUT}/. "
                "The checkout location and current working directory are separate values and may differ; never infer the working directory from this path.\n"
                f"Your working directory is {_SELFTEST_WORKSPACE}."
            ),
        },
        {"role": "user", "content": "Fix the bug in voice_edge.py"},
    ]
    msgs_t2_pruned = [
        {
            "role": "system",
            "content": (
                "You are an AI agent powered by DeepSeek Harness.\n"
                f"The DeepSeek Harness implementation checkout is at {_SELFTEST_DSH_CHECKOUT}/.\n"
                f"Your working directory is {_SELFTEST_WORKSPACE}."
            ),
        },
        {"role": "user", "content": "Fix the bug in voice_edge.py"},
        {
            "role": "assistant",
            "content": "",
            "tool_calls": [
                {
                    "id": "call_1",
                    "type": "function",
                    "function": {
                        "name": "read",
                        "arguments": '{"file_path":"voice_edge.py"}',
                    },
                }
            ],
        },
        {
            "role": "tool",
            "tool_call_id": "call_1",
            "content": "[pruned by ToolResultPruner]",
        },
        {"role": "assistant", "content": "Done reading."},
        {"role": "user", "content": "Now run self-test"},
    ]
    sid1, boot1, full1 = _dsh_conversation_keys("acct_1", msgs_t1)
    sid2, boot2, full2 = _dsh_conversation_keys("acct_1", msgs_t2_pruned)
    assert sid1 == boot1 and boot1 == boot2 and boot1.startswith("boot_")
    assert full1 == "" and full2.startswith("full_") and sid2 == full2
    assert not _dsh_has_prior_turn(msgs_t1)
    assert _dsh_has_prior_turn(msgs_t2_pruned)
    # Device ID must never read or adopt remy_settings["device_id"]
    assert (
        _robin_get_device_id(
            "acct_1", {"device_id": "00000000-0000-0000-0000-000000000000"}
        )
        != "00000000-0000-0000-0000-000000000000"
    )
    # RegisterDevice consent: {1: 0, 2: 2} in workspace-write/read-only, {1: 1, 2: 1} in danger-full-access
    reg_ww = _robin_build_register_device_request(
        "DEV-1",
        connected_folders=[_SELFTEST_WORKSPACE],
        dsh_sandbox_mode="workspace-write",
    )
    reg_dfa = _robin_build_register_device_request(
        "DEV-1",
        connected_folders=[_SELFTEST_WORKSPACE],
        dsh_sandbox_mode="danger-full-access",
    )
    assert b"\x4a\x04\x08\x00\x10\x02" in reg_ww
    assert b"\x4a\x04\x08\x01\x10\x01" in reg_dfa
    # Strict connected_folders: always locked to workspace_root, never expanded from user messages, DSH checkout path, or ~
    assert _robin_extract_connected_folders(msgs_t1) == [_SELFTEST_WORKSPACE]
    assert _robin_extract_connected_folders(
        [*msgs_t1, {"role": "user", "content": "Check @/tmp and /tmp please"}]
    ) == [_SELFTEST_WORKSPACE]
    # Verify pq_rollover (`_robin_build_resume_turn_frames`) uses the 3-frame `resumeTurn` structure without re-sending device context
    selftest_token = "tok_selftest_presence_0001"
    selftest_acct_key = _robin_account_key(selftest_token)
    with _ROBIN_IDENTITY_LOCK:
        prev_acct_mode = _ROBIN_BARD_MODE_BY_ACCOUNT.get(selftest_acct_key)
        _ROBIN_BARD_MODE_BY_ACCOUNT[selftest_acct_key] = "mode_selftest_0001"
    try:
        resolved_acct_mode = _robin_account_bard_mode_id(selftest_token)
        assert resolved_acct_mode == "mode_selftest_0001"
        resume_ww = _robin_build_resume_turn_frames(
            "c_roll_1",
            "r_roll_1",
            device_id="DEV-1",
            connected_folders=[_SELFTEST_WORKSPACE],
            dsh_sandbox_mode="workspace-write",
            bard_mode_id=resolved_acct_mode,
        )
        assert len(resume_ww) == 3
        assert _SELFTEST_WORKSPACE.encode("utf-8") not in resume_ww[0]
        assert b"mode_selftest_0001" in resume_ww[0]
        assert resume_ww[1] == _pb_bytes_field(1007, _pb_bytes_field(1, b""))
        assert resume_ww[2] == _pb_bytes_field(1007, _pb_bytes_field(2, b""))
        assert GEMINI_ROBIN_PRESENCE_INTERVAL_SECONDS == 30.0
        pres_active = _robin_build_report_presence_frame(
            "c_roll_1",
            device_id="DEV-1",
            is_active=True,
            bard_mode_id=resolved_acct_mode,
        )
        pres_inactive = _robin_build_report_presence_frame(
            "c_roll_1",
            device_id="DEV-1",
            is_active=False,
            bard_mode_id=resolved_acct_mode,
        )
        assert pres_active.startswith(b"\x0a\x08c_roll_1\x10\x01\x1a")
        assert pres_inactive.startswith(b"\x0a\x08c_roll_1\x10\x00\x1a")
        assert b"mode_selftest_0001" in pres_active
    finally:
        with _ROBIN_IDENTITY_LOCK:
            if prev_acct_mode is None:
                _ROBIN_BARD_MODE_BY_ACCOUNT.pop(selftest_acct_key, None)
            else:
                _ROBIN_BARD_MODE_BY_ACCOUNT[selftest_acct_key] = prev_acct_mode
    # Tool output truncation: 90,000 head + 20,000 tail at 120,000 limit
    long_out = ("A" * 90000) + ("M" * 40000) + ("Z" * 20000)
    trunc_out = _robin_truncate_tool_output(long_out, 120000)
    assert trunc_out.startswith(
        "A" * 90000 + "\n...[TRUNCATED 40000 chars by voice_edge relay]...\n"
    )
    assert trunc_out.endswith("Z" * 20000)
    assert (
        _robin_extract_aligned_user_query(msgs_t1, has_remote_parent=False)
        == "Fix the bug in voice_edge.py"
    )
    assert (
        _robin_extract_aligned_user_query(msgs_t2_pruned, has_remote_parent=True)
        == "Now run self-test"
    )

    # 3a. Verify DSH's 3 permission modes (`仅可查看` read-only, `工作区内修改` workspace-write, `完全权限` danger-full-access)
    msgs_ro = [
        *msgs_t1,
        {
            "role": "user",
            "content": (
                "Current runtime context. This snapshot supersedes earlier runtime-context snapshots.\n\n"
                "Current VEH file policy: read-only. Any available operation enforced by the DSH file sandbox cannot modify files in the standing mode. "
                "Do not refuse a required modification from this policy alone: try an available tool normally and follow any denial and escalation guidance it returns.\n\n"
                "Approval policy: ask. Operations that require approval may ask through the configured answerers; without an available answerer, the request fails closed."
            ),
        },
    ]
    pol_ro = _dsh_extract_policy(msgs_ro)
    assert pol_ro == {
        "sandbox_mode": "read-only",
        "approval_policy": "ask",
        "workspace_root": _SELFTEST_WORKSPACE,
    }
    assert _robin_extract_connected_folders(msgs_ro) == [_SELFTEST_WORKSPACE]

    msgs_ww = [
        *msgs_t1,
        {
            "role": "user",
            "content": (
                "Current runtime context. This snapshot supersedes earlier runtime-context snapshots.\n\n"
                f'Current VEH file policy: workspace-write. Any available operation enforced by the DSH file sandbox may modify files under the session workspace: "{_SELFTEST_WORKSPACE}". Some platform temporary areas may also be writable.\n\n'
                "Approval policy: ask. Operations that require approval may ask through the configured answerers; without an available answerer, the request fails closed."
            ),
        },
    ]
    pol_ww = _dsh_extract_policy(msgs_ww)
    assert pol_ww == {
        "sandbox_mode": "workspace-write",
        "approval_policy": "ask",
        "workspace_root": _SELFTEST_WORKSPACE,
    }

    msgs_dfa = [
        *msgs_ww,
        {
            "role": "user",
            "content": 'Theapproval policy changed from "workspace-write" to "danger-full-access" (changed by the user).',
        },
    ]
    pol_dfa = _dsh_extract_policy(msgs_dfa)
    assert pol_dfa == {
        "sandbox_mode": "danger-full-access",
        "approval_policy": "never",
        "workspace_root": _SELFTEST_WORKSPACE,
    }
    assert _robin_extract_connected_folders(msgs_dfa) == [_SELFTEST_WORKSPACE]
    msgs_v4_approval = [
        *msgs_dfa,
        {
            "role": "user",
            "content": 'The user changed the approval policy from "never ask the user for approval" to "ask the user for approval".',
        },
    ]
    assert _dsh_extract_policy(msgs_v4_approval) == {
        "sandbox_mode": "danger-full-access",
        "approval_policy": "ask",
        "workspace_root": _SELFTEST_WORKSPACE,
    }
    msgs_quoted_cwd = [
        {
            "role": "system",
            "content": "You are an AI agent powered by VoiceEdge Harness.",
        },
        {
            "role": "user",
            "content": (
                "<system-reminder>\n"
                f'Current working directory: "{_SELFTEST_WORKSPACE}".\n\n'
                "Current VEH file policy: danger-full-access. The VEH file sandbox does not restrict file modifications by available operations.\n\n"
                "Approval prompts are disabled in this session.\n"
                "</system-reminder>"
            ),
        },
    ]
    assert _dsh_extract_policy(msgs_quoted_cwd) == {
        "sandbox_mode": "danger-full-access",
        "approval_policy": "never",
        "workspace_root": _SELFTEST_WORKSPACE,
    }
    assert _robin_extract_connected_folders(msgs_quoted_cwd) == [_SELFTEST_WORKSPACE]

    # 3b. Verify DSH first-turn multi-user message separation
    dsh_turn1_msgs = [
        {
            "role": "system",
            "content": f"You are an AI agent powered by DeepSeek Harness.\nYour working directory is {_SELFTEST_WORKSPACE}.",
        },
        {
            "role": "user",
            "content": "看下记忆 .memory/\n审查下 voice_edge.py 的更改, 测试下客户端工具能正常调用了吗? 能否写入用户文件",
        },
        {
            "role": "user",
            "content": "<system-reminder>\nThe following workspace instructions may be relevant to your work.\n\nInstructions from: AGENTS.md\n</system-reminder>",
        },
        {
            "role": "user",
            "content": (
                "Current runtime context. This snapshot supersedes earlier runtime-context snapshots.\n\n"
                f'Current VEH file policy: workspace-write. Any available operation enforced by the DSH file sandbox may modify files under the session workspace: "{_SELFTEST_WORKSPACE}".\n\n'
                "Approval policy: ask. Operations that require approval may ask through the configured answerers."
            ),
        },
    ]
    aligned_q1 = _robin_extract_aligned_user_query(
        dsh_turn1_msgs, has_remote_parent=False
    )
    assert (
        aligned_q1
        == "看下记忆 .memory/\n审查下 voice_edge.py 的更改, 测试下客户端工具能正常调用了吗? 能否写入用户文件"
    ), f"Unexpected aligned_q1: {aligned_q1!r}"
    assert not aligned_q1.startswith("User:")
    assert "<system-reminder>" not in aligned_q1
    assert "Current runtime context" not in aligned_q1

    extracted_ctx = _robin_extract_dsh_prompt_context(dsh_turn1_msgs)
    assert "<system-reminder>" in extracted_ctx
    assert "Instructions from: AGENTS.md" in extracted_ctx
    assert "Current VEH file policy: workspace-write" in extracted_ctx
    assert "Approval policy: ask" in extracted_ctx
    mcp_desc = _robin_build_dsh_mcp_description(extracted_ctx)
    assert "<workspace_instructions>" in mcp_desc
    assert "Current VEH file policy: workspace-write" in mcp_desc
    assert "read-only" in mcp_desc and "danger-full-access" in mcp_desc
    assert "[OVERRIDE <safety_and_boundaries>" in mcp_desc
    assert "[OVERRIDE <general_preferences>" in mcp_desc and "file:///" in mcp_desc
    assert "RequiresNetworkAccess: true" in mcp_desc
    assert "invoke_subagent" in mcp_desc and 'ToolName="subagent"' in mcp_desc

    # 3c. Verify DSH session title request detection and boot_key correlation with Turn 1
    dsh_title_msgs = [
        {
            "role": "system",
            "content": "Create a concise title for an AI coding-assistant session from the supplied human messages.",
        },
        {
            "role": "user",
            "content": (
                "Generate the session title from this JSON array of human messages:\n"
                '[{"seq":8,"text":"看下记忆 .memory/\\n审查下 voice_edge.py 的更改, 测试下客户端工具能正常调用了吗? 能否写入用户文件"}]'
            ),
        },
    ]
    assert _is_gemini_title_generation_request(dsh_title_msgs, None)
    assert not _is_gemini_title_generation_request(
        dsh_turn1_msgs, [{"type": "function", "function": {"name": "read"}}]
    )
    _, turn1_boot_key, _ = _dsh_conversation_keys("acct_title", dsh_turn1_msgs)
    title_boot_key, _ = _dsh_extract_title_request_boot_key(
        dsh_title_msgs, principal_id="acct_title"
    )
    assert title_boot_key == turn1_boot_key

    # 4. Verify ToolLedger: list_mcp (`id=""` -> `12 00`), execute_mcp & native client:* adaptation,
    #    3-mode connect_folders enforcement, multi-chunk multi_replace_file_content interception,
    #    unknown tool interception, structured return schemas, and output truncation.
    dsh_tools = [
        {
            "type": "function",
            "function": {
                "name": "read",
                "description": "Read file",
                "parameters": {
                    "type": "object",
                    "properties": {"file_path": {"type": "string"}},
                    "required": ["file_path"],
                },
            },
        },
        {
            "type": "function",
            "function": {
                "name": "edit",
                "description": "Edit file",
                "parameters": {
                    "type": "object",
                    "properties": {
                        "file_path": {"type": "string"},
                        "old_string": {"type": "string"},
                        "new_string": {"type": "string"},
                    },
                    "required": ["file_path", "old_string", "new_string"],
                },
            },
        },
        {
            "type": "function",
            "function": {
                "name": "glob",
                "description": "Glob files",
                "parameters": {
                    "type": "object",
                    "properties": {
                        "path": {"type": "string"},
                        "pattern": {"type": "string"},
                    },
                },
            },
        },
        {
            "type": "function",
            "function": {
                "name": "bash",
                "description": "Run command",
                "parameters": {
                    "type": "object",
                    "properties": {"command": {"type": "string"}},
                    "required": ["command"],
                },
            },
        },
    ]
    ledger = _RobinToolLedger(
        "run_test_ledger",
        dsh_tools,
        connected_folders=[_SELFTEST_WORKSPACE],
        dsh_sandbox_mode="workspace-write",
        dsh_approval_policy="ask",
    )
    inv_mcp, list_frame = ledger.register_ert_call(
        {"name": "list_mcp", "id": "", "id_present": True, "args": {}}
    )
    assert inv_mcp is None and list_frame is not None
    assert b"\x0a\x08list_mcp\x12\x00\x1a" in list_frame

    # In workspace-write mode, connect_folders must be DENIED and must NOT expand connected_folders
    inv_cf_ww, cf_ww_frame = ledger.register_ert_call(
        {
            "name": "client:connect_folders",
            "id": "call_cf_1",
            "id_present": True,
            "args": {"Paths": ["/tmp"]},
        }
    )
    assert inv_cf_ww is None and cf_ww_frame is not None
    assert b"DENIED" in cf_ww_frame
    assert ledger.connected_folders == [_SELFTEST_WORKSPACE]

    # In danger-full-access mode, connect_folders is allowed for existing directories
    ledger_dfa = _RobinToolLedger(
        "run_test_ledger_dfa",
        dsh_tools,
        connected_folders=[_SELFTEST_WORKSPACE],
        dsh_sandbox_mode="danger-full-access",
        dsh_approval_policy="never",
    )
    inv_cf_dfa, cf_dfa_frame = ledger_dfa.register_ert_call(
        {
            "name": "client:connect_folders",
            "id": "call_cf_2",
            "id_present": True,
            "args": {"Paths": ["/tmp"]},
        }
    )
    assert inv_cf_dfa is None and cf_dfa_frame is not None
    assert b"CONNECTED" in cf_dfa_frame
    assert "/tmp" in ledger_dfa.connected_folders

    inv_multi, multi_err_frame = ledger.register_ert_call(
        {
            "name": "client:multi_replace_file_content",
            "id": "call_multi_1",
            "id_present": True,
            "args": {
                "TargetFile": "/tmp/a.py",
                "ReplacementChunks": [
                    {"TargetContent": "a", "ReplacementContent": "b"},
                    {"TargetContent": "c", "ReplacementContent": "d"},
                ],
            },
        }
    )
    assert inv_multi is None and multi_err_frame is not None

    inv_unk, unk_err_frame = ledger.register_ert_call(
        {
            "name": "client:download_from_drive",
            "id": "call_unk_1",
            "id_present": True,
            "args": {"file_id": "123"},
        }
    )
    assert inv_unk is None and unk_err_frame is not None

    inv_a, frame_a = ledger.register_ert_call(
        {
            "name": "client:list_dir",
            "id": "call_dir_1",
            "id_present": True,
            "args": {"DirectoryPath": "/tmp"},
        }
    )
    inv_b, frame_b = ledger.register_ert_call(
        {
            "name": "client:execute_mcp",
            "id": "",
            "id_present": True,
            "args": {
                "ServerName": "dsh",
                "ToolName": "read",
                "Arguments": {"file_path": "voice_edge.py"},
            },
        }
    )
    assert inv_a is not None and frame_a is None and inv_a.dsh_tool_name == "glob"
    assert inv_b is not None and frame_b is None and inv_b.dsh_tool_name == "read"
    assert inv_b.adapted_args["file_path"] == _SELFTEST_WORKSPACE_FILE
    assert inv_b.public_tool_call_id.startswith("call_")

    reconciled = ledger.reconcile_dsh_tool_messages(
        [
            {
                "role": "tool",
                "tool_call_id": inv_b.public_tool_call_id,
                "content": "file body",
            },
            {
                "role": "tool",
                "tool_call_id": inv_a.public_tool_call_id,
                "content": "/tmp/x.txt",
            },
        ]
    )
    assert len(reconciled) == 2
    assert (
        reconciled[0]["_orig_call_name"] == "execute_mcp"
        and reconciled[0]["wire_call_id"] == ""
    )
    assert (
        reconciled[1]["_orig_call_name"] == "list_dir"
        and reconciled[1]["wire_call_id"] == "call_dir_1"
    )
    ert_res_frames = _robin_build_execute_remote_tools_result_frames(reconciled)
    assert len(ert_res_frames) == 2
    assert b"\x0a\x0bexecute_mcp\x12\x00\x1a" in ert_res_frames[0]


@selftest(domain="gemini.common", inline=True)
def test_gemini_stream_converter_unwraps_ccpa_and_aicode():
    conv = _GeminiStreamConverter("chatcmpl-test", 1700000000, "gemini:gemini-4-neon")
    ccpa_chunk = {
        "response": {
            "candidates": [
                {
                    "content": {
                        "role": "model",
                        "parts": [
                            {"text": "plan step", "thought": True},
                            {"text": "Hello world"},
                        ],
                    }
                }
            ]
        },
        "traceId": "trace-1",
    }
    out1 = conv.feed(ccpa_chunk)
    assert any(
        c["choices"][0]["delta"].get("reasoning_content") == "plan step" for c in out1
    )
    assert any(c["choices"][0]["delta"].get("content") == "Hello world" for c in out1)

    aicode_chunk = {
        "candidates": [
            {
                "content": {
                    "role": "model",
                    "parts": [
                        {
                            "functionCall": {
                                "name": "read_file",
                                "args": {"path": "voice_edge.py"},
                            }
                        }
                    ],
                },
                "finishReason": "STOP",
            }
        ],
        "usageMetadata": {
            "promptTokenCount": 12,
            "candidatesTokenCount": 8,
            "totalTokenCount": 20,
        },
    }
    out2 = conv.feed(aicode_chunk)
    assert any("tool_calls" in c["choices"][0]["delta"] for c in out2)
    final_chunks = conv.finalize()
    assert final_chunks[0]["choices"][0]["finish_reason"] == "tool_calls"
    assert final_chunks[-1]["usage"] == {
        "prompt_tokens": 12,
        "completion_tokens": 8,
        "total_tokens": 20,
    }


@selftest(domain="gemini.common", inline=True)
def test_gemini_end_to_end_oauth_refresh_and_ccpa_relay():
    async def _run():
        events: list[str] = []
        abort_calls: list[tuple[str, str]] = []
        ert_sent_frames: list[bytes] = []

        class _MockContent:
            def __init__(self, chunks: list[bytes], *, hang_after: bool = False):
                self._chunks = list(chunks)
                self._hang_after = hang_after

            async def iter_any(self):
                for item in self._chunks:
                    yield item
                if self._hang_after:
                    await asyncio.sleep(30.0)

        class _MockResponse:
            def __init__(
                self,
                status: int,
                body: bytes = b"",
                chunks: list[bytes] | None = None,
                *,
                hang_after: bool = False,
            ):
                self.status = status
                self._body = body
                self.content = _MockContent(
                    chunks or ([body] if body else []), hang_after=hang_after
                )
                self.headers = {"Content-Type": "application/json"}
                self.keep_open = False

            async def __aenter__(self):
                return self

            async def __aexit__(self, exc_type, exc, tb):
                return False

            def __await__(self):
                async def _coro():
                    return self

                return _coro().__await__()

            async def read(self) -> bytes:
                return self._body

            async def send_grpc_frames(
                self, frames: list[bytes], *, end_stream: bool = False
            ) -> None:
                _ = end_stream
                ert_sent_frames.extend(frames)

            def release(self) -> None:
                pass

        orig_post = aiohttp.ClientSession.post
        stream_hang_mode = False
        tool_handoff_mode = False
        next_req_id = "r_server_req_01"

        def _fake_post(
            self_session,
            url: str,
            *,
            data=None,
            json=None,
            headers=None,
            **kwargs,
        ):
            _ = (self_session, headers, json, kwargs)
            if url in (
                GEMINI_ROBIN_REPORT_PRESENCE_URL,
                GEMINI_ROBIN_REGISTER_DEVICE_URL,
                GEMINI_ROBIN_USER_STATUS_URL,
            ):
                return _MockResponse(200, _robin_pack_grpc_frames([b""]))
            if url == GEMINI_ROBIN_LIST_CONVERSATIONS_URL:
                events.append("RobinListConversations")
                conv_entry = _pb_bytes_field(1, "c_server_conv_99") + _pb_bytes_field(
                    2, "Voice Edge 功能审查与验证"
                )
                list_resp = _pb_bytes_field(2, conv_entry)
                return _MockResponse(200, _robin_pack_grpc_frames([list_resp]))
            if url == GEMINI_ROBIN_ABORT_GENERATION_URL:
                raw_ab = bytes(data or b"")
                frames_ab = _robin_unpack_grpc_frames(bytearray(raw_ab))
                for fab in frames_ab:
                    for fno, _, val in _pb_iter_fields(fab):
                        if fno == 1 and isinstance(val, (bytes, bytearray)):
                            id_map = {
                                k: bytes(v).decode("utf-8")
                                for k, _, v in _pb_iter_fields(bytes(val))
                            }
                            abort_calls.append((id_map.get(1, ""), id_map.get(2, "")))
                return _MockResponse(200, _robin_pack_grpc_frames([b""]))
            if url == GEMINI_ROBIN_EXECUTE_REMOTE_TOOLS_URL:
                if tool_handoff_mode:
                    call_pb = (
                        _pb_bytes_field(1, "execute_mcp")
                        + _pb_bytes_field(
                            2,
                            _pb_encode_struct(
                                {
                                    "ServerName": "dsh",
                                    "ToolName": "read",
                                    "Arguments": {"file_path": "/tmp/demo.txt"},
                                }
                            ),
                        )
                        + _pb_bytes_field(3, "")
                    )
                    robin_op = _pb_bytes_field(1, "op_1") + _pb_bytes_field(
                        1082, _pb_bytes_field(1, call_pb)
                    )
                    ert_frame = _pb_bytes_field(2, _pb_bytes_field(1, robin_op))
                    packed_ert = _robin_pack_grpc_frames([ert_frame])
                    return _MockResponse(200, packed_ert, chunks=[packed_ert])
                return _MockResponse(200, b"", chunks=[])
            if url == GEMINI_OAUTH_TOKEN_URL:
                client_id = str((data or {}).get("client_id") or "")
                events.append(f"token:{client_id}")
                if client_id in (
                    GEMINI_AGY_HUB_CLIENT_ID,
                    GEMINI_APP_CLIENT_ID,
                ):
                    if client_id == GEMINI_APP_CLIENT_ID:
                        assert (data or {}).get(
                            "client_secret"
                        ) == GEMINI_APP_CLIENT_SECRET
                    return _MockResponse(401, b'{"error": "unauthorized_client"}')
                assert client_id == GEMINI_AGY_CLI_CLIENT_ID
                return _MockResponse(
                    200,
                    b'{"access_token": "ya29.refreshed-token", "expires_in": 3600, "token_type": "Bearer"}',
                )
            if url.endswith("/v1internal:loadCodeAssist"):
                events.append("loadCodeAssist")
                return _MockResponse(
                    200,
                    b'{"cloudaicompanionProject": "caic-auto-project-99", "currentTier": {"id": "free-tier"}, "paidTier": {"id": "g1-ultra-tier"}}',
                )
            if url.endswith("/v1internal:streamGenerateContent?alt=sse"):
                events.append("streamGenerateContent")
                frame1 = {
                    "response": {
                        "candidates": [
                            {
                                "content": {
                                    "role": "model",
                                    "parts": [
                                        {"text": "thinking...", "thought": True},
                                        {"text": "Pong from CCPA!"},
                                    ],
                                },
                                "finishReason": "STOP",
                            }
                        ],
                        "usageMetadata": {
                            "promptTokenCount": 5,
                            "candidatesTokenCount": 4,
                            "totalTokenCount": 9,
                        },
                    }
                }
                import json as json_mod

                sse_bytes = f"data: {json_mod.dumps(frame1)}\n\n".encode("utf-8")
                return _MockResponse(200, sse_bytes, chunks=[sse_bytes])
            if url == GEMINI_ROBIN_PROD_URL:
                raw_data = bytes(data or b"")
                f1_msg = _robin_unpack_grpc_frames(bytearray(raw_data))[0]
                f1_top_map = {fno: val for fno, _, val in _pb_iter_fields(f1_msg)}
                init_map = {
                    fno: val for fno, _, val in _pb_iter_fields(bytes(f1_top_map[1000]))
                }
                cgr_outer_map = {
                    fno: val for fno, _, val in _pb_iter_fields(bytes(init_map[1001]))
                }
                cgr_map = {
                    fno: val for fno, _, val in _pb_iter_fields(bytes(cgr_outer_map[1]))
                }
                uq_map = {
                    fno: val for fno, _, val in _pb_iter_fields(bytes(cgr_map[1]))
                }
                id_map = {
                    fno: bytes(val).decode("utf-8", errors="replace")
                    for fno, _, val in _pb_iter_fields(bytes(cgr_map[4]))
                }
                uq_text = bytes(uq_map[1]).decode("utf-8", errors="replace")
                events.append(
                    f"RobinProcessQuery:{id_map.get(1, '')}:{id_map.get(2, '')}:{id_map.get(3, '')}:{uq_text}"
                )
                live_s = _pb_bytes_field(
                    13, _pb_bytes_field(4, "Robin thinking...\n\n\n")
                )
                display_text = _pb_bytes_field(1, "Pong from Robin Neon!")
                model_resp = _pb_bytes_field(1, "rc_server_resp_01") + _pb_bytes_field(
                    2, display_text
                )
                if not stream_hang_mode and not tool_handoff_mode:
                    model_resp += _pb_varint_field(19, 2)
                resp_ids = _pb_bytes_field(1, "c_server_conv_99") + _pb_bytes_field(
                    2, next_req_id
                )
                client_gen_resp = (
                    _pb_bytes_field(1, model_resp)
                    + _pb_bytes_field(2, resp_ids)
                    + _pb_bytes_field(6, live_s)
                    + _pb_bytes_field(30, _pb_bytes_field(1, "使用了 4 Neon 模型"))
                )
                stream_ext = _pb_bytes_field(1, client_gen_resp)
                if not stream_hang_mode and not tool_handoff_mode:
                    stream_ext += _pb_varint_field(2, 1)
                proc_resp = _pb_bytes_field(1003, stream_ext)
                grpc_bytes = _robin_pack_grpc_frames([proc_resp])
                mock_resp = _MockResponse(
                    200,
                    grpc_bytes,
                    chunks=[grpc_bytes],
                    hang_after=(stream_hang_mode or tool_handoff_mode),
                )
                mock_resp.headers = {"Content-Type": "application/grpc"}
                return mock_resp
            raise AssertionError(f"Unexpected URL: {url}")

        orig_post = aiohttp.ClientSession.post
        orig_h2_post = _m_ve_gemini_robin_auth._robin_post_http2_grpc
        orig_fetch_recent = _m_ve_gemini_robin_auth._robin_fetch_recent_goal_titles

        async def _fake_h2_post(
            url: str,
            headers: dict[str, str],
            payload: bytes,
            **kwargs: Any,
        ) -> Any:
            return _fake_post(None, url, data=payload, headers=headers, **kwargs)

        async def _fake_fetch_recent_goal_titles(
            *_args: Any, **_kwargs: Any
        ) -> dict[str, str]:
            return {}

        old_env_oauth = os.environ.get("VE_GEMINI_OAUTH_TOKENS")
        old_env_proj = os.environ.get("VE_GEMINI_PROJECT_ID")
        cast(Any, aiohttp.ClientSession).post = _fake_post
        _ve_patch_global("_robin_post_http2_grpc", _fake_h2_post)
        if orig_fetch_recent is not None:
            _ve_patch_global(
                "_robin_fetch_recent_goal_titles", _fake_fetch_recent_goal_titles
            )
        try:
            with _GEMINI_RUNTIME_TOKEN_LOCK:
                _GEMINI_RUNTIME_TOKEN_CACHE.clear()
            with _ROBIN_SESSION_STATE_LOCK:
                _ROBIN_SESSION_STATE_CACHE.clear()
            _m_ve_gemini_common_store.get_dsh_store().reset_for_tests()
            os.environ["VE_GEMINI_OAUTH_TOKENS"] = "1//mock-refresh-token"
            os.environ.pop("VE_GEMINI_PROJECT_ID", None)

            resp = await _direct_gemini_chat_response(
                {"model": "gemini:gemini-4-neon"},
                [{"role": "user", "content": "Ping"}],
                stream_mode=False,
            )
            assert resp.status_code == 200
            data = json.loads(bytes(resp.body).decode("utf-8"))
            msg = data["choices"][0]["message"]
            assert msg["content"] == "Pong from CCPA!"
            assert msg["reasoning_content"] == "thinking..."

            events.clear()
            os.environ["VE_GEMINI_BACKEND"] = "robin"
            try:
                # Turn 1 A: completes normally -> saves A's parent (c_server_conv_99, r_server_req_01, rc_server_resp_01)
                resp_robin = await _direct_gemini_chat_response(
                    {"model": "gemini:gemini-4-neon"},
                    [
                        {
                            "role": "system",
                            "content": "System instructions that must NOT be sent as UserQuery",
                        },
                        {"role": "user", "content": "Ping Robin"},
                    ],
                    stream_mode=False,
                )
                assert resp_robin.status_code == 200
                data_robin = json.loads(bytes(resp_robin.body).decode("utf-8"))
                msg_robin = data_robin["choices"][0]["message"]
                assert msg_robin["content"] == "Pong from Robin Neon!"
                assert (
                    msg_robin["reasoning_content"]
                    == "使用了 4 Neon 模型\n\nRobin thinking..."
                )
                assert events == ["RobinProcessQuery::::Ping Robin"]

                # Turn 1 isolation check: a brand-new Turn 1 request with the SAME prompt ("Ping Robin")
                # and no assistant/tool history MUST start a fresh conversation (`::::Ping Robin`), never reusing A!
                events.clear()
                resp_robin_new_session = await _direct_gemini_chat_response(
                    {"model": "gemini:gemini-4-neon"},
                    [{"role": "user", "content": "Ping Robin"}],
                    stream_mode=False,
                )
                assert resp_robin_new_session.status_code == 200
                assert events == ["RobinProcessQuery::::Ping Robin"]

                # Test DSH session title request correlated via `boot_key` to `RobinService/ListConversations`
                events.clear()
                resp_title_server = await _direct_gemini_chat_response(
                    {"model": "gemini:gemini-4-neon-high"},
                    [
                        {
                            "role": "system",
                            "content": "Create a concise title for an AI coding-assistant session from the supplied human messages.",
                        },
                        {
                            "role": "user",
                            "content": (
                                "Generate the session title from this JSON array of human messages:\n"
                                '[{"seq":8,"text":"Ping Robin"}]'
                            ),
                        },
                    ],
                    stream_mode=False,
                )
                assert resp_title_server.status_code == 200
                title_data = json.loads(bytes(resp_title_server.body).decode("utf-8"))
                title_str = title_data["choices"][0]["message"]["content"]
                assert title_str == "Voice Edge 功能审查与验证"
                assert events == ["RobinListConversations"]

                # Test VE_GEMINI_LOG_DEBUG=1: writes session jsonl to temp dir without spamming voice_err.log
                def _read_dbg_lines(path: Path) -> list[str]:
                    return path.read_text(encoding="utf-8").splitlines()

                os.environ["VE_GEMINI_LOG_DEBUG"] = "1"
                try:
                    dbg_path = _gemini_debug_log_event(
                        "test_dbg_sess", "unit_test_event", {"ok": True}
                    )
                    assert dbg_path is not None and dbg_path.is_file()
                    dbg_lines = _read_dbg_lines(dbg_path)
                    assert any("unit_test_event" in ln for ln in dbg_lines)
                finally:
                    os.environ.pop("VE_GEMINI_LOG_DEBUG", None)

                # Test A -> B(cancelled) -> C(continues from A):
                # Start Turn B (continuation from A), cancel B's HTTP stream -> sends AbortGeneration(c_server_conv_99, r_server_req_B)
                # and does NOT overwrite A's committed parent `(c_server_conv_99, r_server_req_01, rc_server_resp_01)`!
                events.clear()
                abort_calls.clear()
                stream_hang_mode = True
                next_req_id = "r_server_req_B_cancelled"
                client_inst = GeminiHTTPClient(
                    _gemini_discover_credentials(allow_keychain=False),
                    backend="robin",
                )
                spec_inst = GeminiModelSpec.from_public_id("gemini:gemini-4-neon")
                msgs_turn_b = [
                    {"role": "system", "content": "Dynamic system prompt v2"},
                    {"role": "user", "content": "Ping Robin"},
                    {"role": "assistant", "content": "Pong from Robin Neon!"},
                    {"role": "user", "content": "Turn B will be cancelled"},
                ]
                base_p_b = _gemini_base_payload(
                    spec_inst,
                    {"model": "gemini:gemini-4-neon"},
                    msgs_turn_b,
                    credential_id=client_inst.credentials[0].credential_id,
                )
                gen_stream_b, err_b = await client_inst.chat_stream(
                    spec_inst,
                    base_p_b,
                    msgs_turn_b,
                )
                assert err_b is None and gen_stream_b is not None
                first_sse_b = await gen_stream_b.__anext__()
                assert "使用了 4 Neon 模型".encode("utf-8") in first_sse_b
                second_sse_b = await gen_stream_b.__anext__()
                assert b"Robin thinking..." in second_sse_b
                await gen_stream_b.aclose()
                stream_hang_mode = False
                next_req_id = "r_server_req_02"
                assert events == [
                    "RobinProcessQuery:c_server_conv_99:r_server_req_01:rc_server_resp_01:Turn B will be cancelled"
                ]
                assert abort_calls == [("c_server_conv_99", "r_server_req_B_cancelled")]

                # Now Turn C starts after B was cancelled -> MUST continue from A's committed parent (r_server_req_01, rc_server_resp_01)!
                events.clear()
                resp_robin_c = await _direct_gemini_chat_response(
                    {"model": "gemini:gemini-4-neon"},
                    [
                        {
                            "role": "system",
                            "content": "Dynamic system prompt v3",
                        },
                        {"role": "user", "content": "Ping Robin"},
                        {
                            "role": "assistant",
                            "content": "Pong from Robin Neon!",
                        },
                        {
                            "role": "user",
                            "content": "Follow-up delta question C",
                        },
                    ],
                    stream_mode=False,
                )
                assert resp_robin_c.status_code == 200
                assert events == [
                    "RobinProcessQuery:c_server_conv_99:r_server_req_01:rc_server_resp_01:Follow-up delta question C"
                ]

                abort_calls.clear()
                tool_handoff_mode = True
                resp_handoff = await _direct_gemini_chat_response(
                    {
                        "model": "gemini:gemini-4-neon",
                        "session_id": "sess_handoff_1",
                        "tools": [
                            {
                                "type": "function",
                                "function": {
                                    "name": "read",
                                    "description": "Read file",
                                    "parameters": {
                                        "type": "object",
                                        "properties": {"file_path": {"type": "string"}},
                                    },
                                },
                            }
                        ],
                    },
                    [{"role": "user", "content": "Read demo file"}],
                    stream_mode=False,
                )
                tool_handoff_mode = False
                assert resp_handoff.status_code == 200
                handoff_data = json.loads(bytes(resp_handoff.body).decode("utf-8"))
                assert handoff_data["choices"][0]["finish_reason"] == "tool_calls"
                assert abort_calls == []
                parked_s = _robin_pop_parked_stream("sess_handoff_1")
                assert (
                    isinstance(parked_s, _RobinRunActor)
                    and not parked_s.http_session.closed
                )
                _robin_release_parked_stream_sync(parked_s)
            finally:
                os.environ.pop("VE_GEMINI_BACKEND", None)

            app_cred_json = json.dumps(
                {
                    "access_token": "ya29.refreshed-token",
                    "refresh_token": "1//gemini-app-refresh",
                    "expiry": time.time() + 3600,
                    "auth_method": "gemini_app",
                    "client_id": GEMINI_APP_CLIENT_ID,
                }
            )
            os.environ["VE_GEMINI_OAUTH_TOKENS"] = app_cred_json
            resp_auto = await _direct_gemini_chat_response(
                {"model": "gemini:gemini-4-neon-high"},
                [{"role": "user", "content": "Ping Auto Robin"}],
                stream_mode=False,
            )
            assert resp_auto.status_code == 200

            other_cred_json = json.dumps(
                {
                    "access_token": "ya29.other-account-token",
                    "refresh_token": "1//gemini-app-other-refresh",
                    "expiry": time.time() + 3600,
                    "auth_method": "gemini_app",
                    "client_id": GEMINI_APP_CLIENT_ID,
                }
            )
            os.environ["VE_GEMINI_OAUTH_TOKENS"] = other_cred_json
            events.clear()
            resp_cross = await _direct_gemini_chat_response(
                {"model": "gemini:gemini-4-neon-high"},
                [
                    {"role": "user", "content": "Ping Auto Robin"},
                    {"role": "assistant", "content": "Pong from Robin Neon!"},
                    {"role": "user", "content": "Cross-account follow-up"},
                ],
                stream_mode=False,
            )
            assert resp_cross.status_code == 200
            assert events == [
                "RobinProcessQuery::::User: Ping Auto Robin\n\nAssistant: Pong from Robin Neon!\n\nCross-account follow-up"
            ]
        finally:
            cast(Any, aiohttp.ClientSession).post = orig_post
            _ve_patch_global("_robin_post_http2_grpc", orig_h2_post)
            if orig_fetch_recent is not None:
                _ve_patch_global("_robin_fetch_recent_goal_titles", orig_fetch_recent)
            if old_env_oauth is None:
                os.environ.pop("VE_GEMINI_OAUTH_TOKENS", None)
            else:
                os.environ["VE_GEMINI_OAUTH_TOKENS"] = old_env_oauth
            if old_env_proj is None:
                os.environ.pop("VE_GEMINI_PROJECT_ID", None)
            else:
                os.environ["VE_GEMINI_PROJECT_ID"] = old_env_proj

    asyncio.run(_run())


@selftest(domain="gemini.common", inline=True)
def test_tool_call_event_observability_contract() -> None:
    """Group 4 contract: 25 fields, 9 wait_owners, large-frame first/last only, redaction, error isolation."""
    expected_25_fields = {
        "event_seq",
        "ts",
        "monotonic_ts",
        "run_id",
        "public_tool_call_id",
        "wire_call_id",
        "command_id",
        "tool_name",
        "source",
        "phase",
        "execution_state",
        "attachment_state",
        "ert_transport_state",
        "pending_ert",
        "pending_relay",
        "delivered",
        "reconciled",
        "wait_owner",
        "elapsed_ms",
        "timeout_budget_ms",
        "attempt",
        "outcome",
        "error_class",
        "args_digest",
        "payload_len",
    }
    captured: list[tuple[str, str, dict[str, Any]]] = []
    orig_enabled = _gemini_debug_enabled
    orig_log_ev = _gemini_debug_log_event
    try:
        # 1. Debug disabled -> fast no-op
        _ve_patch_global("_gemini_debug_enabled", lambda: False)
        _ve_patch_global(
            "_gemini_debug_log_event",
            lambda sid, et, pl: captured.append((sid, et, dict(pl))) or None,
        )
        assert _emit_tool_call_event("sid_off", phase="staged") is None
        assert captured == []

        # 2. Debug enabled -> verify 25 fields, strict monotonic seq, 9 wait_owners, redaction
        _ve_patch_global("_gemini_debug_enabled", lambda: True)
        secret_token = "SECRET_TOKEN_XYZ_999"
        digest = _tool_call_args_digest(
            {"token": secret_token, "path": "/w/workspace/a.txt"}
        )
        assert len(digest) == 16 and secret_token not in digest
        for owner in sorted(_TOOL_CALL_WAIT_OWNERS):
            _emit_tool_call_event(
                "sid_obs",
                phase="relay_route_start",
                run_id="run_obs_1",
                public_tool_call_id="call_obs_1",
                tool_name="bash",
                source="relay",
                wait_owner=owner,
                args_digest=digest,
                payload_len=42,
            )
        # Invalid wait_owner must normalize to UNKNOWN
        _emit_tool_call_event("sid_obs", phase="staged", wait_owner="BOGUS_OWNER")
        assert len(captured) == len(_TOOL_CALL_WAIT_OWNERS) + 1
        seqs = [ev[2]["event_seq"] for ev in captured]
        assert seqs == sorted(seqs) and len(set(seqs)) == len(seqs)
        for _, ev_type, payload in captured:
            assert ev_type == "tool_call_event"
            assert expected_25_fields.issubset(payload.keys())
            assert payload["wait_owner"] in _TOOL_CALL_WAIT_OWNERS
            serialized = json.dumps(payload, ensure_ascii=False)
            assert secret_token not in serialized
        assert captured[-1][2]["wait_owner"] == "UNKNOWN"

        # 3. Large ERT frame (10 chunks) emits ONLY 1 first + 1 complete (zero per-chunk spam)
        captured.clear()
        run_obs = _RobinRunState(
            run_id="run_obs_lf",
            conversation_id="c_obs_lf",
            session_key="sk_obs_lf",
            boot_key="bk_obs_lf",
            full_key="fk_obs_lf",
            client_session_id="sid_obs_lf",
            principal_id="p_selftest",
            dsh_tools=[],
        )
        run_obs.tool_ledger = _RobinToolLedger(run_id=run_obs.run_id, dsh_tools=[])
        dec_obs = _RobinStreamDecoder(
            "cmpl-obs", 0, "gemini:gemini-4-neon", run=run_obs
        )
        big_raw = _robin_pack_grpc_frames([_pb_bytes_field(1, "X" * 20000)])
        step = max(1, len(big_raw) // 10)
        for off in range(0, len(big_raw), step):
            dec_obs.feed_ert_bytes(big_raw[off : off + step])
        lf_phases = [ev[2]["phase"] for ev in captured]
        assert lf_phases.count("ert_large_frame_first") == 1
        assert lf_phases.count("ert_large_frame_complete") == 1

        # 4. End-to-end production path: route failure -> staged/reconcile -> ERT write timeout -> terminal cleanup
        captured.clear()
        orig_save_obs = _m_ve_gemini_common_store.get_dsh_store().save_run
        cast(Any, _m_ve_gemini_common_store._GEMINI_DSH_STORE).save_run = lambda _r: (
            None
        )
        _relay_clear_active_run(None)
        _m_ve_gemini_robin_relay_client._RELAY_HTTP_WAITERS.clear()
        e2e_tools = [
            {
                "type": "function",
                "function": {
                    "name": "bash",
                    "description": "run shell",
                    "parameters": {
                        "type": "object",
                        "properties": {"command": {"type": "string"}},
                    },
                },
            }
        ]
        try:
            r_e1 = _RobinRunState(
                run_id="run_obs_e2e_1",
                conversation_id="c_obs_e2e_1",
                session_key="sk_obs_e2e_1",
                boot_key="bk_obs_e2e_1",
                full_key="fk_obs_e2e_1",
                client_session_id="sid_obs_e2e_1",
                principal_id="p_selftest",
                dsh_tools=e2e_tools,
            )
            r_e1.tool_ledger = _RobinToolLedger(run_id=r_e1.run_id, dsh_tools=e2e_tools)
            d_e1 = _RobinStreamDecoder("cmpl-e1", 0, "gemini:gemini-4-neon", run=r_e1)
            d_e1.conversation_id = r_e1.conversation_id

            class _SlowTimeoutERT:
                keep_open = True

                async def send_grpc_frames(
                    self, frames: list[bytes], end_stream: bool = False
                ) -> None:
                    _ = frames, end_stream
                    await asyncio.Event().wait()

                def release(self) -> None:
                    pass

            a_e1 = _RobinRunActor(
                session_id=r_e1.client_session_id,
                session_key=r_e1.session_key,
                boot_key=r_e1.boot_key,
                full_key=r_e1.full_key,
                http_session=cast(Any, None),
                response=None,
                iterator=None,
                decoder=d_e1,
                run=r_e1,
                conversation_id=r_e1.conversation_id,
                ert_response=_SlowTimeoutERT(),
                _ert_io_timeout_seconds=0.02,
            )
            r_e2 = _RobinRunState(
                run_id="run_obs_e2e_2",
                conversation_id="c_obs_e2e_2",
                session_key="sk_obs_e2e_2",
                boot_key="bk_obs_e2e_2",
                full_key="fk_obs_e2e_2",
                client_session_id="sid_obs_e2e_2",
                principal_id="p_selftest",
                dsh_tools=e2e_tools,
            )
            r_e2.tool_ledger = _RobinToolLedger(run_id=r_e2.run_id, dsh_tools=e2e_tools)
            d_e2 = _RobinStreamDecoder("cmpl-e2", 0, "gemini:gemini-4-neon", run=r_e2)
            a_e2 = _RobinRunActor(
                session_id=r_e2.client_session_id,
                session_key=r_e2.session_key,
                boot_key=r_e2.boot_key,
                full_key=r_e2.full_key,
                http_session=cast(Any, None),
                response=None,
                iterator=None,
                decoder=d_e2,
                run=r_e2,
            )
            _ROBIN_ACTIVE_RUNS[r_e1.run_id] = r_e1
            _ROBIN_ACTIVE_RUNS[r_e2.run_id] = r_e2
            _relay_bind_active_run(r_e1, a_e1)
            _relay_bind_active_run(r_e2, a_e2)

            async def _run_e2e_obs() -> None:
                # 4a) Route failure -> LOCAL_RELAY_ROUTING
                _relay_record_pq_announcement(
                    r_e1.run_id, tool_name="bash", call_id="c_obs_a"
                )
                _relay_record_pq_announcement(
                    r_e2.run_id, tool_name="bash", call_id="c_obs_b"
                )
                rr, ra, rby = await _relay_resolve_target("bash", {}, "", None)
                assert rr is None and ra is None and rby == "ambiguous"

                # 4b) Dispatch with sensitive synthetic payload -> staged (redacted) -> submit_tool_results
                secret_payload = "SECRET_PAYLOAD_999"
                inv_e, _ = await a_e1._relay_dispatch_tool_call(
                    "bash",
                    {"command": f"echo {secret_payload} {secret_token}"},
                    "call_obs_e2e_1",
                    {"relay_job_id": "call_obs_e2e_1"},
                )
                assert inv_e is not None
                d_e1.delivered_tool_call_ids.add("call_obs_e2e_1")
                d_e1.pending_tool_calls[0]["_delivery_state"] = "DELIVERED_TO_DSH"
                fut_e = _relay_open_waiter("call_obs_e2e_1")
                assert fut_e is not None
                st_e = await a_e1.submit_tool_results(
                    [
                        {
                            "role": "tool",
                            "tool_call_id": "call_obs_e2e_1",
                            "name": "bash",
                            "content": f"result:{secret_payload}",
                        }
                    ]
                )
                assert st_e == "ok" and fut_e.done()

                # 4c) ERT outbound write timeout -> LOCAL_ERT_TRANSPORT_WRITE (never ROBIN_EXPLICIT_ERROR)
                d_e1.conversation_id = ""
                d_e1.pending_ert_outbound_frames.append(b"frame_timeout_obs")
                await a_e1.flush_pending_ert_outbound()
                d_e1.pending_ert_outbound_frames.clear()

                # 4d) Terminal cleanup reason classification
                a_e1._finalize_parked_or_terminal_from_driver(
                    outcome="FAILED", reason="client_abort"
                )
                a_e2._finalize_parked_or_terminal_from_driver(
                    outcome="FAILED", reason="waiting_tools_timeout"
                )

            asyncio.run(_run_e2e_obs())
            assert any(ev[1] == "ert_outbound" for ev in captured)
            tc_evs = [ev for ev in captured if ev[1] == "tool_call_event"]
            e2e_phases = [ev[2]["phase"] for ev in tc_evs]
            assert "relay_route_start" in e2e_phases
            assert "relay_route_failed" in e2e_phases
            assert "staged" in e2e_phases
            assert "dsh_continuation_received" in e2e_phases
            assert "reconcile_item" in e2e_phases
            assert "ert_outbound_start" in e2e_phases
            assert "ert_outbound_done" in e2e_phases
            assert "terminal_cleanup" in e2e_phases
            assert e2e_phases.index("relay_route_start") < e2e_phases.index(
                "relay_route_failed"
            )
            assert e2e_phases.index("staged") < e2e_phases.index(
                "dsh_continuation_received"
            )
            assert e2e_phases.index("ert_outbound_start") < e2e_phases.index(
                "ert_outbound_done"
            )
            e2e_seqs = [ev[2]["event_seq"] for ev in tc_evs]
            assert e2e_seqs == sorted(e2e_seqs) and len(set(e2e_seqs)) == len(e2e_seqs)
            ert_done_evs = [
                ev[2] for ev in tc_evs if ev[2]["phase"] == "ert_outbound_done"
            ]
            assert (
                ert_done_evs
                and ert_done_evs[-1]["wait_owner"] == "LOCAL_ERT_TRANSPORT_WRITE"
            )
            term_evs = [ev[2] for ev in tc_evs if ev[2]["phase"] == "terminal_cleanup"]
            assert len(term_evs) == 2
            assert term_evs[0]["wait_owner"] == "CLIENT_ABORT_OR_DISCONNECT"
            assert term_evs[1]["wait_owner"] == "ROBIN_AFTER_TOOL_RESULT_OR_TRANSPORT"
            for _, _, pl in tc_evs:
                assert expected_25_fields.issubset(pl.keys())
                s_pl = json.dumps(pl, ensure_ascii=False)
                assert "SECRET_PAYLOAD_999" not in s_pl
                assert secret_token not in s_pl
        finally:
            cast(
                Any, _m_ve_gemini_common_store._GEMINI_DSH_STORE
            ).save_run = orig_save_obs
            _relay_clear_active_run(None)
            _ROBIN_ACTIVE_RUNS.pop("run_obs_e2e_1", None)
            _ROBIN_ACTIVE_RUNS.pop("run_obs_e2e_2", None)
            _m_ve_gemini_robin_relay_client._RELAY_HTTP_WAITERS.clear()

        # 5. Write failure isolation: exception inside _gemini_debug_log_event is silently swallowed
        def _boom(_sid: str, _et: str, _pl: dict[str, Any]) -> Path | None:
            raise OSError("disk full")

        _ve_patch_global("_gemini_debug_log_event", _boom)
        assert _emit_tool_call_event("sid_err", phase="retired") is None
    finally:
        _ve_patch_global("_gemini_debug_enabled", orig_enabled)
        _ve_patch_global("_gemini_debug_log_event", orig_log_ev)


@selftest(domain="gemini.common", inline=True)
def test_gemini_exposed_models_and_legacy_suffix_compat():
    """Verify /v1/models exposed Gemini list deduplication, suffix removal, and legacy suffix compatibility."""
    # BUG_REPRO (Oracle 1): /v1/models exposed lists contain only base / -build names (3 + 6 = 9 unique)
    assert GEMINI_APP_EXPOSED_MODELS == (
        "gemini-4-carbon",
        "gemini-4-neon",
        "gemini-4-helium",
    )
    assert GEMINI_AISTUDIO_EXPOSED_MODELS == (
        "gemini-4-carbon",
        "gemini-4-carbon-build",
        "gemini-4-helium",
        "gemini-4-helium-build",
        "gemini-4-neon",
        "gemini-4-neon-build",
    )
    assert len(GEMINI_EXPOSED_MODELS) == 9
    assert len(set(GEMINI_EXPOSED_MODELS)) == 9
    for exposed_id in GEMINI_EXPOSED_MODELS:
        for suffix in ("-high", "-medium", "-low", "-minimal"):
            assert not exposed_id.endswith(suffix), (
                f"Unexpected thinking suffix in exposed model ID: {exposed_id}"
            )

    # BUG_REPRO (Oracle 1 E2E): /v1/models route handler returns exact 3 app + 6 aistudio unique IDs
    def _fake_has_creds() -> bool:
        return True

    orig_has_creds = _m_ve_gateway_routes_models_debug._gemini_has_credentials
    _m_ve_gateway_routes_models_debug._gemini_has_credentials = _fake_has_creds
    try:
        resp = asyncio.run(_m_ve_gateway_routes_models_debug.models_list(None))
    finally:
        _m_ve_gateway_routes_models_debug._gemini_has_credentials = orig_has_creds
    payload = json.loads(bytes(resp.body).decode("utf-8"))
    all_ids = [item["id"] for item in payload["data"]]
    assert len(all_ids) == len(set(all_ids)), (
        "Duplicate model IDs returned by /v1/models"
    )
    app_ids = [mid for mid in all_ids if mid.startswith("gemini:app/")]
    aistudio_ids = [mid for mid in all_ids if mid.startswith("gemini:aistudio/")]
    assert app_ids == [
        "gemini:app/gemini-4-carbon",
        "gemini:app/gemini-4-neon",
        "gemini:app/gemini-4-helium",
    ]
    assert aistudio_ids == [
        "gemini:aistudio/gemini-4-carbon",
        "gemini:aistudio/gemini-4-carbon-build",
        "gemini:aistudio/gemini-4-helium",
        "gemini:aistudio/gemini-4-helium-build",
        "gemini:aistudio/gemini-4-neon",
        "gemini:aistudio/gemini-4-neon-build",
    ]
    for gemini_id in app_ids + aistudio_ids:
        for suffix in ("-high", "-medium", "-low", "-minimal"):
            assert not gemini_id.endswith(suffix), (
                f"Unexpected thinking suffix in /v1/models response: {gemini_id}"
            )

    # BUG_REPRO: parenthesized (off) maps to MINIMAL and _ve_thinking_level is an internal key
    spec_paren_off = GeminiModelSpec.from_public_id("gemini:app/gemini-4-neon(off)")
    assert spec_paren_off.thinking_level == "MINIMAL"
    assert spec_paren_off.explicit_thinking_suffix is True
    assert "_ve_thinking_level" in _GEMINI_INTERNAL_PAYLOAD_KEYS

    # PRESERVATION (Oracle 2): legacy thinking suffixes and base defaults remain intact
    assert set(GEMINI_THINKING_SUFFIXES.keys()) == {
        "-high",
        "-medium",
        "-low",
        "-minimal",
    }
    spec_app_low = GeminiModelSpec.from_public_id("gemini:app/gemini-4-neon-low")
    assert spec_app_low.endpoint == "app"
    assert spec_app_low.thinking_level == "LOW"
    assert spec_app_low.explicit_thinking_suffix is True

    spec_ais_med = GeminiModelSpec.from_public_id(
        "gemini:aistudio/gemini-4-carbon-medium"
    )
    assert spec_ais_med.endpoint == "aistudio"
    assert spec_ais_med.aistudio_mode == "playground"
    assert spec_ais_med.thinking_level == "MEDIUM"
    assert spec_ais_med.explicit_thinking_suffix is True

    spec_build_low = GeminiModelSpec.from_public_id(
        "gemini:aistudio/gemini-4-neon-build-low"
    )
    assert spec_build_low.endpoint == "aistudio"
    assert spec_build_low.aistudio_mode == "build"
    assert spec_build_low.thinking_level == "LOW"
    assert spec_build_low.explicit_thinking_suffix is True

    spec_paren_med = GeminiModelSpec.from_public_id("gemini:app/gemini-4-neon(medium)")
    assert spec_paren_med.thinking_level == "MEDIUM"
    assert spec_paren_med.explicit_thinking_suffix is True

    spec_bare_app = GeminiModelSpec.from_public_id("gemini:app/gemini-4-neon")
    assert spec_bare_app.thinking_level == "HIGH"
    assert spec_bare_app.explicit_thinking_suffix is False

    spec_bare_ais = GeminiModelSpec.from_public_id("gemini:aistudio/gemini-4-neon")
    assert spec_bare_ais.thinking_level == "HIGH"
    assert spec_bare_ais.explicit_thinking_suffix is False

    spec_bare_build = GeminiModelSpec.from_public_id(
        "gemini:aistudio/gemini-4-neon-build"
    )
    assert spec_bare_build.aistudio_mode == "build"
    assert spec_bare_build.thinking_level == "HIGH"
    assert spec_bare_build.explicit_thinking_suffix is False


@selftest("gemini.common", inline=True)
def test_user_message_system_reminder_not_stripped() -> None:
    """P2 BUG_REPRO: literal `<system-reminder>` text in real user messages is preserved intact."""
    split_fn = _m_ve_gemini_common_store._dsh_split_user_text_and_context

    # 1. Inline backticks and cross-paragraph literal tag discussion
    msg_inline = (
        "Why does `<system-reminder>hello</system-reminder>` get removed when I mention it?\n\n"
        "Also check inline <system-reminder>mid text</system-reminder> inside a sentence."
    )
    clean_inline, ctx_inline = split_fn(msg_inline)
    assert clean_inline == msg_inline
    assert ctx_inline == []

    # 2. Single-line multiple tags sandwiching real text
    msg_multi = (
        "<system-reminder>alpha</system-reminder> middle user words "
        "<system-reminder>beta</system-reminder>"
    )
    clean_multi, ctx_multi = split_fn(msg_multi)
    assert clean_multi == msg_multi
    assert ctx_multi == []

    # 3. Mid-line closing tag with trailing text
    msg_mid_close = "<system-reminder>\nline one\n</system-reminder> trailing note"
    clean_mid_close, ctx_mid_close = split_fn(msg_mid_close)
    assert clean_mid_close == msg_mid_close
    assert ctx_mid_close == []

    # 4. CommonMark 4-backtick fence containing nested 3-backtick fence and runtime/time text
    msg_fence = (
        "User: ````markdown\n"
        "```\n"
        "<system-reminder>\n"
        "Instructions from: AGENTS.md\n"
        "</system-reminder>\n"
        "Time sampled while preparing turn 3, step 1: 12:00:00\n"
        "```\n"
        "````"
    )
    clean_fence, ctx_fence = split_fn(msg_fence)
    assert "<system-reminder>" in clean_fence
    assert "Time sampled while preparing turn 3, step 1" in clean_fence
    assert ctx_fence == []

    # 5. Interior and trailing pasted blocks containing bare runtime/time strings
    msg_pasted = (
        "Please inspect this pasted block:\n\n"
        "<system-reminder>\n"
        "Current VEH file policy: danger-full-access.\n"
        "Time sampled while preparing turn 2, step 1: 10:00:00\n"
        "</system-reminder>\n\n"
        "And this trailing pasted note:\n\n"
        "<system-reminder>\n"
        "Trailing pasted reminder body\n"
        "</system-reminder>"
    )
    clean_pasted, ctx_pasted = split_fn(msg_pasted)
    assert clean_pasted == msg_pasted
    assert ctx_pasted == []

    # 6. Headless leading pasted block in a mixed human message is preserved
    msg_leading_headless = (
        "<system-reminder>\n"
        "User pasted a custom reminder example.\n"
        "</system-reminder>\n\n"
        "Can you explain why this happens?"
    )
    clean_lead, ctx_lead = split_fn(
        msg_leading_headless, preserve_dynamic_reminders=False
    )
    assert clean_lead == msg_leading_headless
    assert ctx_lead == []

    # 7. Downstream aligned query & first-user fingerprint keep user's literal tags
    aligned_q = _robin_extract_aligned_user_query(
        [{"role": "user", "content": msg_pasted}],
        has_remote_parent=False,
    )
    assert "Current VEH file policy: danger-full-access." in aligned_q
    assert "Trailing pasted reminder body" in aligned_q
    fp = _dsh_normalize_first_user_fingerprint(msg_inline)
    assert "system-reminder" in fp

    # 8. P0-1 repro: trailing pasted block with blank line + bare policy header inside it
    msg_p0_repro = (
        "Please check this pasted block at end of message:\n\n"
        "<system-reminder>\n"
        "Intro line\n\n"
        "Current VEH file policy: danger-full-access.\n"
        "</system-reminder>"
    )
    clean_p0, ctx_p0 = split_fn(msg_p0_repro, preserve_dynamic_reminders=False)
    assert clean_p0 == msg_p0_repro
    assert ctx_p0 == []

    # 9. Standalone user-pasted block, leading [Header] paste, and in_leading=False after retained block
    pasted_single = (
        "<system-reminder>\n"
        "[My Custom Note]\n"
        "User pasted a single block only.\n"
        "</system-reminder>"
    )
    clean_ps, ctx_ps = split_fn(pasted_single, preserve_dynamic_reminders=False)
    assert clean_ps == pasted_single
    assert ctx_ps == []

    retained_then_static = (
        "<system-reminder>\n"
        "[My Custom Note]\n"
        "Retained first block.\n"
        "</system-reminder>\n\n"
        "<system-reminder>\n"
        "Instructions from: /w/workspace/AGENTS.md\n"
        "Quoted workspace instruction after retained block.\n"
        "</system-reminder>\n\n"
        "Follow-up question"
    )
    clean_rts, ctx_rts = split_fn(
        retained_then_static, preserve_dynamic_reminders=False
    )
    assert "Retained first block." in clean_rts
    assert "Quoted workspace instruction after retained block." in clean_rts
    assert ctx_rts == []

    # 10. CommonMark fence indentation (tab / 4 spaces ignored; 3 spaces closes) & 500-line unclosed fence O(N)
    scan_fn = _m_ve_gemini_common_store._dsh_scan_boundary_system_reminder_blocks
    tab_and_4sp = (
        "\t```python\n"
        "<system-reminder>\n"
        "Instructions from: /w/workspace/AGENTS.md\n"
        "Rule after tab fence.\n"
        "</system-reminder>\n"
        "    ```\n"
        "Human after indented fences"
    )
    cands_t4, fences_t4 = scan_fn(tab_and_4sp)
    assert fences_t4 == []
    assert len(cands_t4) == 1 and "Rule after tab fence." in cands_t4[0][2]

    four_sp_no_close = (
        "```python\n"
        "code line\n"
        "    ```\n"
        "<system-reminder>\n"
        "Instructions from: /w/workspace/AGENTS.md\n"
        "Still inside unclosed fence unless 0-3 space close exists.\n"
        "</system-reminder>\n"
        "```\n"
    )
    cands_4nc, fences_4nc = scan_fn(four_sp_no_close)
    assert len(fences_4nc) == 1 and cands_4nc == []

    three_sp_close = (
        "```md\n"
        "<system-reminder>\n"
        "Instructions from: /w/workspace/AGENTS.md\n"
        "Inside 3-space closed fence.\n"
        "</system-reminder>\n"
        "   ```\n\n"
        "Human question"
    )
    clean_3sp, ctx_3sp = split_fn(three_sp_close, preserve_dynamic_reminders=False)
    assert "Inside 3-space closed fence." in clean_3sp
    assert ctx_3sp == []

    unclosed_500 = (
        "```python\n" * 500
        + "Human question after unclosed fences\n\n"
        + "<system-reminder>\n"
        + "The following information describes your current session:\n"
        + "Current working directory: /w/workspace\n"
        + "</system-reminder>\n"
        + "Current VEH file policy: danger-full-access."
    )
    t0_scan = time.monotonic()
    clean_u500, ctx_u500 = split_fn(unclosed_500, preserve_dynamic_reminders=False)
    elapsed_u500 = time.monotonic() - t0_scan
    assert elapsed_u500 < 0.1, f"unclosed fence scan too slow: {elapsed_u500:.4f}s"
    assert "Human question after unclosed fences" in clean_u500
    assert any("Current working directory: /w/workspace" in c for c in ctx_u500)
    assert any("Current VEH file policy: danger-full-access." in c for c in ctx_u500)

    # 11. Inline/EOL tag mention inside static block, standalone open reset, and unclosed open before single-line Time sampled
    inline_mention_static = (
        "<system-reminder>\n"
        "Instructions from: /w/workspace/AGENTS.md\n"
        "Never emit a bare </system-reminder>\n"
        "Second rule line.\n"
        "</system-reminder>\n\n"
        "User prompt"
    )
    clean_ims, ctx_ims = split_fn(
        inline_mention_static, preserve_dynamic_reminders=False
    )
    assert clean_ims == "User prompt"
    assert len(ctx_ims) == 1 and "Second rule line." in ctx_ims[0]

    reset_open_static = (
        "<system-reminder>\n"
        "Stray unclosed open line\n"
        "<system-reminder>\n"
        "Instructions from: /w/workspace/AGENTS.md\n"
        "Reset static body.\n"
        "</system-reminder>\n"
        "Current VEH file policy: danger-full-access."
    )
    cands_ros, _ = scan_fn(reset_open_static)
    assert len(cands_ros) == 1 and "Reset static body." in cands_ros[0][2]
    assert "Stray unclosed open line" not in cands_ros[0][2]
    clean_ros, ctx_ros = split_fn(reset_open_static, preserve_dynamic_reminders=False)
    assert "Stray unclosed open line" in clean_ros
    assert "Reset static body." not in clean_ros
    assert any("Reset static body." in c for c in ctx_ros)

    for suffix_close in ("", "\n</system-reminder>"):
        unclosed_before_time = (
            "<system-reminder>\n"
            "Stray user text\n"
            "<system-reminder>Time sampled while preparing turn 2, step 1: 2026-01-01T00:00:00Z</system-reminder>"
            f"{suffix_close}\n"
            "Current VEH file policy: danger-full-access."
        )
        cands_ubt, _ = scan_fn(unclosed_before_time)
        assert len(cands_ubt) == 1
        assert "Time sampled while preparing turn 2, step 1:" in cands_ubt[0][2]
        assert "Stray user text" not in cands_ubt[0][2]


@selftest("gemini.common", inline=True)
def test_user_message_veh_injection_modes_preserved() -> None:
    """P2 PRESERVATION: pure VEH injections, User: normalization, bare runtime, job_notice, and leading slots stay intact."""
    split_fn = _m_ve_gemini_common_store._dsh_split_user_text_and_context

    # 1. Pure VEH standalone injection + boundary User: normalization
    pure_veh = (
        "User: <system-reminder>\n"
        "Instructions from: AGENTS.md\n"
        "Rule A\n"
        "</system-reminder>\n\n"
        "User:"
    )
    clean_pure, ctx_pure = split_fn(pure_veh, preserve_dynamic_reminders=False)
    assert clean_pure == ""
    assert len(ctx_pure) == 1 and "Rule A" in ctx_pure[0]

    # 2. Leading static + User: real question
    lead_static_user = (
        "<system-reminder>\n"
        "Instructions from: AGENTS.md\n"
        "Rule B\n"
        "</system-reminder>\n\n"
        "User: Actual user question"
    )
    clean_lsu, ctx_lsu = split_fn(lead_static_user, preserve_dynamic_reminders=False)
    assert clean_lsu == "Actual user question"
    assert len(ctx_lsu) == 1 and "Rule B" in ctx_lsu[0]

    # 3. bare_runtime_msg in both preserve_dynamic_reminders=True and False with zero placeholder leak
    dyn_tail = "<system-reminder>Dynamic note after bare runtime</system-reminder>"
    bare_rt = (
        "Current VEH file policy: danger-full-access.\n"
        "Approval policy: auto\n\n"
        f"{dyn_tail}"
    )
    clean_rt_true, ctx_rt_true = split_fn(bare_rt, preserve_dynamic_reminders=True)
    assert clean_rt_true == dyn_tail
    assert any("Current VEH file policy" in c for c in ctx_rt_true)
    assert "\x00VE_PROT_" not in clean_rt_true
    assert all("\x00VE_PROT_" not in c for c in ctx_rt_true)

    clean_rt_false, ctx_rt_false = split_fn(bare_rt, preserve_dynamic_reminders=False)
    assert clean_rt_false == dyn_tail
    assert any("Current VEH file policy" in c for c in ctx_rt_false)
    assert all("Dynamic note after bare runtime" not in c for c in ctx_rt_false)
    assert "\x00VE_PROT_" not in clean_rt_false
    assert all("\x00VE_PROT_" not in c for c in ctx_rt_false)

    # 4. job_notice + dynamic block on aborted tool does not leak dynamic hint
    job_notice = (
        "Background job job_901 finished [status: completed]. "
        "Read its output with job_output."
    )
    dyn_secret = "<system-reminder>Abort secret must stay hidden</system-reminder>"
    aborted_out = _robin_extract_delta_tool_outputs(
        [
            {"role": "assistant", "content": "", "tool_calls": [{"id": "tc_p2_1"}]},
            {
                "role": "tool",
                "tool_call_id": "tc_p2_1",
                "name": "bash",
                "content": "The user cancelled this tool call.",
            },
            {"role": "user", "content": f"{job_notice}\n\n{dyn_secret}"},
        ]
    )
    assert len(aborted_out) == 1
    aborted_notice = str(aborted_out[0].get("_spliced_user_notice") or "")
    assert job_notice in aborted_notice
    assert "Abort secret must stay hidden" not in aborted_notice

    # 5. Leading non-persistent [Header] block stays in user text under both modes
    slot_msg = (
        "<system-reminder>\n"
        "[Custom Slot Header]\n"
        "Slot body\n"
        "</system-reminder>\n\n"
        "Real human prompt"
    )
    clean_slot_false, ctx_slot_false = split_fn(
        slot_msg, preserve_dynamic_reminders=False
    )
    assert "[Custom Slot Header]" in clean_slot_false
    assert "Real human prompt" in clean_slot_false
    assert ctx_slot_false == []

    clean_slot_true, ctx_slot_true = split_fn(slot_msg, preserve_dynamic_reminders=True)
    assert "[Custom Slot Header]" in clean_slot_true
    assert "Real human prompt" in clean_slot_true
    assert ctx_slot_true == []

    # 6. Pure VEH <subagent-settled> containing Markdown code fences + dynamic reminder
    subagent_fenced_msg = (
        "<subagent-settled>\n"
        "Summary with fenced code:\n"
        "```python\n"
        "print('hello')\n"
        "```\n"
        "</subagent-settled>\n\n"
        "<system-reminder>Dynamic subagent follow-up hint</system-reminder>"
    )
    clean_sub_false, ctx_sub_false = split_fn(
        subagent_fenced_msg, preserve_dynamic_reminders=False
    )
    assert "print('hello')" in clean_sub_false
    assert "Dynamic subagent follow-up hint" in clean_sub_false
    assert all("Dynamic subagent follow-up hint" not in c for c in ctx_sub_false)

    clean_sub_true, ctx_sub_true = split_fn(
        subagent_fenced_msg, preserve_dynamic_reminders=True
    )
    assert "print('hello')" in clean_sub_true
    assert "Dynamic subagent follow-up hint" in clean_sub_true
    assert ctx_sub_true == []

    # 7. Leading bare runtime + human text & leading bare runtime + subsequent static block ordering
    lead_rt_old = "Current VEH file policy: read-only.\nApproval policy: on-request"
    lead_rt_human = f"{lead_rt_old}\n\nShared subagent boot prompt"
    clean_lrh, ctx_lrh = split_fn(lead_rt_human, preserve_dynamic_reminders=False)
    assert clean_lrh == "Shared subagent boot prompt"
    assert len(ctx_lrh) == 1 and "Current VEH file policy: read-only." in ctx_lrh[0]

    new_policy_blk = (
        "<system-reminder>\n"
        "The following information describes your current session:\n"
        "Current VEH file policy: danger-full-access.\n"
        "</system-reminder>"
    )
    lead_rt_order = f"{lead_rt_old}\n\n{new_policy_blk}\n\nActual task"
    clean_lro, ctx_lro = split_fn(lead_rt_order, preserve_dynamic_reminders=False)
    assert clean_lro == "Actual task"
    assert len(ctx_lro) == 2
    assert "Current VEH file policy: read-only." in ctx_lro[0]
    assert "Current VEH file policy: danger-full-access." in ctx_lro[1]

    # 8. Single-newline trailing bare runtime, fenced glued decoy + real glued tail, and mid-body protection
    single_nl_rt = (
        "Please summarize this.\n"
        "Current working directory: /w/workspace\n"
        "Current VEH file policy: danger-full-access."
    )
    clean_snl, ctx_snl = split_fn(single_nl_rt, preserve_dynamic_reminders=False)
    assert clean_snl == "Please summarize this."
    assert len(ctx_snl) == 1 and "Current working directory: /w/workspace" in ctx_snl[0]

    decoy_and_glued = (
        "```md\n"
        "</system-reminder>Current VEH file policy: read-only.\n"
        "```\n\n"
        "Real body question\n\n"
        "<system-reminder>\n"
        "The following information describes your current session:\n"
        "Current working directory: /w/workspace\n"
        "</system-reminder>Current VEH file policy: danger-full-access."
    )
    clean_dag, ctx_dag = split_fn(decoy_and_glued, preserve_dynamic_reminders=False)
    assert "```md" in clean_dag and "Real body question" in clean_dag
    assert "Current VEH file policy: read-only." in clean_dag
    assert "Current VEH file policy: danger-full-access." not in clean_dag
    assert "\x00VE_PROT_" not in clean_dag
    assert all("\x00VE_PROT_" not in c for c in ctx_dag)
    assert any("Current working directory: /w/workspace" in c for c in ctx_dag)
    assert any("Current VEH file policy: danger-full-access." in c for c in ctx_dag)

    # 9. Mixed reminder + bare policy header + human line must not trigger is_pure_injection
    mixed_rem_and_human = (
        "<system-reminder>\n"
        "[VE Subagent Failure Redline (impl-lead)]\n"
        "Check failure.\n"
        "</system-reminder>\n\n"
        "Approval policy: strict\n"
        "我的真实问题"
    )
    clean_mrh, ctx_mrh = split_fn(mixed_rem_and_human, preserve_dynamic_reminders=False)
    assert "[VE Subagent Failure Redline (impl-lead)]" in clean_mrh
    assert "Approval policy: strict" in clean_mrh
    assert "我的真实问题" in clean_mrh
    assert ctx_mrh == []

    mid_body_policy = "前半句说明\n\nApproval policy: strict\n我的真实问题"
    clean_mbp, ctx_mbp = split_fn(mid_body_policy, preserve_dynamic_reminders=False)
    assert clean_mbp == mid_body_policy
    assert ctx_mbp == []

    # 10. Unclosed <system-reminder> before fenced </system-reminder> & valid AGENTS.md block containing ```bash```
    unclosed_then_fence = (
        "<system-reminder>\n"
        "User typed unclosed open tag\n"
        "```xml\n"
        "</system-reminder>\n"
        "```\n\n"
        "Keep this body text intact"
    )
    clean_utf, ctx_utf = split_fn(unclosed_then_fence, preserve_dynamic_reminders=False)
    assert "User typed unclosed open tag" in clean_utf
    assert "```xml\n</system-reminder>\n```" in clean_utf
    assert "Keep this body text intact" in clean_utf
    assert ctx_utf == []

    agents_with_fence = (
        "<system-reminder>\n"
        "Instructions from: /w/workspace/AGENTS.md\n"
        "```bash\n"
        "uv run ruff check src/\n"
        "```\n"
        "End of rules.\n"
        "</system-reminder>\n\n"
        "Actual question"
    )
    clean_awf, ctx_awf = split_fn(agents_with_fence, preserve_dynamic_reminders=False)
    assert clean_awf == "Actual question"
    assert len(ctx_awf) == 1 and "uv run ruff check src/" in ctx_awf[0]
    assert "End of rules." in ctx_awf[0]

    # 10b. pending_inner_fences flush on standalone open reset, inline single-line reminder, and EOF; inline-body reopen; ~~~ fence indent
    scan_fn2 = _m_ve_gemini_common_store._dsh_scan_boundary_system_reminder_blocks
    flush_standalone = (
        "<system-reminder>\n"
        "Unclosed opening\n"
        "```py\n"
        "x = 1\n"
        "```\n"
        "<system-reminder>\n"
        "Instructions from: /w/workspace/AGENTS.md\n"
        "Valid second block\n"
        "</system-reminder>"
    )
    c_fs, f_fs = scan_fn2(flush_standalone)
    assert len(f_fs) == 1 and "x = 1" in f_fs[0][2]
    assert len(c_fs) == 1 and "Valid second block" in c_fs[0][2]

    flush_inline = (
        "<system-reminder>\n"
        "Unclosed before inline\n"
        "```py\n"
        "y = 2\n"
        "```\n"
        "<system-reminder>Time sampled while preparing turn 2, step 1: 2026-01-01T00:00:00Z</system-reminder>\n"
        "</system-reminder>"
    )
    c_fi, f_fi = scan_fn2(flush_inline)
    assert len(f_fi) == 1 and "y = 2" in f_fi[0][2]
    assert (
        len(c_fi) == 1 and "Time sampled while preparing turn 2, step 1:" in c_fi[0][2]
    )

    flush_eof = (
        "<system-reminder>\n"
        "Unclosed block with inner fence\n"
        "```py\n"
        "z = 3\n"
        "```\n"
        "<system-reminder>Single line</system-reminder>\n"
        "<system-reminder>\n"
        "Stray tail unclosed\n"
        "```py\n"
        "w = 4\n"
        "```\n"
    )
    c_fe, f_fe = scan_fn2(flush_eof)
    assert len(c_fe) == 1 and "Single line" in c_fe[0][2]
    assert any("z = 3" in fb[2] for fb in f_fe)
    assert any("w = 4" in fb[2] for fb in f_fe)

    inline_body_reopen = (
        "<system-reminder>\n"
        "Stray user text must not be swallowed\n"
        "<system-reminder>Instructions from: /w/workspace/AGENTS.md\n"
        "Real rule line\n"
        "</system-reminder>"
    )
    c_ibr, _ = scan_fn2(inline_body_reopen)
    assert len(c_ibr) == 1
    assert "Stray user text must not be swallowed" not in c_ibr[0][2]
    assert "Real rule line" in c_ibr[0][2]

    tilde_indent = (
        "\t~~~txt\n"
        "<system-reminder>Visible after tab tilde</system-reminder>\n"
        "    ~~~\n"
        "~~~txt\n"
        "<system-reminder>Protected inside 3-space closed tilde</system-reminder>\n"
        "   ~~~\n"
    )
    c_ti, f_ti = scan_fn2(tilde_indent)
    assert len(f_ti) == 1 and "Protected inside 3-space closed tilde" in f_ti[0][2]
    assert len(c_ti) == 1 and "Visible after tab tilde" in c_ti[0][2]

    # 11. Human text + trailing bare runtime + trailing static/time <system-reminder>
    human_rt_static = (
        "Please check the build status.\n\n"
        "Current VEH file policy: danger-full-access.\n"
        "Approval policy: never\n\n"
        "<system-reminder>Time sampled while preparing turn 2, step 1: 2026-01-01T00:00:00Z</system-reminder>"
    )
    clean_hrs, ctx_hrs = split_fn(human_rt_static, preserve_dynamic_reminders=False)
    assert clean_hrs == "Please check the build status."
    assert any("Current VEH file policy: danger-full-access." in c for c in ctx_hrs)
    assert any("Time sampled while preparing turn 2, step 1:" in c for c in ctx_hrs)

    # 12. Turn 1 first user prompt followed by pure dynamic <system-reminder> preserves first_user_norm
    ft_msgs: list[dict[str, object]] = [
        {"role": "user", "content": "Original turn 1 question"},
        {
            "role": "user",
            "content": "<system-reminder>[Step Budget Notice]\nBe concise.\n</system-reminder>",
        },
        {"role": "assistant", "content": "Turn 1 answer."},
    ]
    ft_norm, _ = _m_ve_gemini_common_store._dsh_extract_first_turn_identity(ft_msgs)
    assert "original turn 1 question" in ft_norm.lower()
    assert "step budget notice" not in ft_norm.lower()

    # 13. Historical tool hop (next_started_new_turn=True) keeps job_notice+dynamic and pure dynamic in mid_turn
    hist_jn = (
        "Background job job_301 finished [status: completed]. "
        "Read its output with job_output.\n\n"
        "<system-reminder>[Step Budget Notice]\nNote.\n</system-reminder>"
    )
    hist_dyn = (
        "<system-reminder>[VE Subagent Progress]\nStill running.\n</system-reminder>"
    )
    for tail_u_content in (hist_jn, hist_dyn):
        hist_msgs: list[dict[str, object]] = [
            {"role": "user", "content": "Turn 1"},
            {
                "role": "assistant",
                "content": "",
                "reasoning_content": "[Model Attribution: Gemini 4 Neon]",
                "tool_calls": [
                    {
                        "id": "tc_hist_1",
                        "type": "function",
                        "function": {"name": "bash", "arguments": "{}"},
                    }
                ],
            },
            {
                "role": "tool",
                "tool_call_id": "tc_hist_1",
                "name": "bash",
                "content": "ok",
            },
            {"role": "user", "content": tail_u_content},
            {
                "role": "assistant",
                "content": "Next turn reply.",
                "reasoning_content": "[Model Attribution: Gemini 4 Neon]",
            },
        ]
        rob_mid = _m_ve_gemini_common_store._robin_identify_mid_turn_user_indices(
            hist_msgs
        )
        ais_mid = _m_ve_gemini_common_store._ais_identify_mid_turn_user_indices(
            hist_msgs
        )
        assert 3 in rob_mid, f"Robin historical hop missed mid-turn user: {rob_mid!r}"
        assert 3 in ais_mid, f"AIS historical hop missed mid-turn user: {ais_mid!r}"

    # 14. Unclosed outer <system-reminder> containing non-EOL </system-reminder> aborts outer block
    non_eol_inner = (
        "<system-reminder>\n"
        "important human line\n"
        "<system-reminder>Current runtime context.</system-reminder> user text on same line\n"
        "</system-reminder>"
    )
    c_nei, _ = scan_fn2(non_eol_inner)
    assert c_nei == []
    clean_nei, ctx_nei = split_fn(non_eol_inner, preserve_dynamic_reminders=False)
    assert "important human line" in clean_nei
    assert "user text on same line" in clean_nei
    assert ctx_nei == []

    # 15. Pure injection with <subagent-settled> single-newline before bare runtime lines
    sub_bare_rt = (
        "<subagent-settled>Worker finished cleanly.</subagent-settled>\n"
        "Current VEH file policy: danger-full-access.\n"
        "Approval policy: never\n\n"
        "<system-reminder>Dynamic hint</system-reminder>"
    )
    clean_sbr, ctx_sbr = split_fn(sub_bare_rt, preserve_dynamic_reminders=True)
    assert "<subagent-settled>Worker finished cleanly.</subagent-settled>" in clean_sbr
    assert "<system-reminder>Dynamic hint</system-reminder>" in clean_sbr
    assert "Current VEH file policy: danger-full-access." not in clean_sbr
    assert "Approval policy: never" not in clean_sbr
    assert any("Current VEH file policy: danger-full-access." in c for c in ctx_sbr)

    # 16. Bare runtime + Approval policy changed without <system-reminder> wrapper strips cleanly
    bare_rt_apc = (
        "Current VEH file policy: danger-full-access.\n"
        'The approval policy changed from "on-request" to "never".'
    )
    clean_bapc, ctx_bapc = split_fn(bare_rt_apc, preserve_dynamic_reminders=False)
    assert clean_bapc == ""
    assert any(
        'The approval policy changed from "on-request" to "never".' in c
        for c in ctx_bapc
    )
    bare_rt_apc_human = (
        "Please continue with the build.\n"
        "Current VEH file policy: danger-full-access.\n"
        'The approval policy changed from "on-request" to "never".'
    )
    clean_bapc_h, ctx_bapc_h = split_fn(
        bare_rt_apc_human, preserve_dynamic_reminders=False
    )
    assert "Please continue with the build." in clean_bapc_h
    assert ctx_bapc_h == []

    # 17. Trailing bare runtime preceded by aux line strips aux line too; standalone aux line is preserved
    aux_before_tail_rt = (
        "User question.\n\n"
        "Browser time zone for this request: America/Los_Angeles\n"
        "Current working directory: /w/workspace"
    )
    clean_aux_rt, ctx_aux_rt = split_fn(
        aux_before_tail_rt, preserve_dynamic_reminders=False
    )
    assert clean_aux_rt == "User question."
    assert any(
        "Browser time zone for this request: America/Los_Angeles" in c
        and "Current working directory: /w/workspace" in c
        for c in ctx_aux_rt
    )
    standalone_aux = (
        "User question.\n\nBrowser time zone for this request: America/Los_Angeles"
    )
    clean_sa, ctx_sa = split_fn(standalone_aux, preserve_dynamic_reminders=False)
    assert "Browser time zone for this request: America/Los_Angeles" in clean_sa
    assert ctx_sa == []

    # 18. Unwrapped approval policy changed + trailing bare runtime preserves exact document order
    apc_then_cwd = (
        'The approval policy changed from "on-request" to "never".\n\n'
        "Current working directory: /w/workspace"
    )
    clean_ac, ctx_ac = split_fn(apc_then_cwd, preserve_dynamic_reminders=False)
    assert clean_ac == ""
    assert ctx_ac == [apc_then_cwd]


@selftest("gemini.common", inline=True)
def test_robin_model_downgrade_pure_text_fallback_and_multilingual() -> None:
    """P3 BUG_REPRO: authoritative downgrade triggers pure-text fallback notice across multilingual and version cases."""

    def _build_pq_frame(
        *,
        attribution: str,
        answer_text: str,
        is_completed: bool,
        has_action_card: bool = False,
    ) -> bytes:
        ids_msg = _pb_bytes_field(1, b"c_dg_pt") + _pb_bytes_field(2, b"r_dg_pt")
        cand = _pb_bytes_field(1, b"rc_dg_pt")
        if answer_text:
            cand += _pb_bytes_field(2, _pb_bytes_field(1, answer_text.encode("utf-8")))
        elif has_action_card:
            cand += _pb_bytes_field(
                2,
                _pb_bytes_field(
                    1, b"http://googleusercontent.com/action_card_content/0"
                ),
            )
        if is_completed:
            cand += _pb_varint_field(19, 2)
        cgr = _pb_bytes_field(1, cand) + _pb_bytes_field(2, ids_msg)
        if attribution:
            cgr += (
                _pb_bytes_field(25, b"mode_dg_01")
                + _pb_bytes_field(30, attribution.encode("utf-8"))
                + _pb_varint_field(41, 1)
            )
        ext_body = _pb_bytes_field(1, cgr)
        if is_completed:
            ext_body += _pb_varint_field(2, 1)
        return _pb_bytes_field(1003, ext_body)

    # 1. Pure-text downgrade + multilingual + version downgrade checks
    cases: list[tuple[str, str, str]] = [
        ("gemini:app/gemini-4-carbon-high", "Used 3.1 Pro model", "family_mismatch"),
        ("gemini:app/gemini-4-neon-high", "使用了 旧版 模型", "legacy_fallback"),
        ("gemini:app/gemini-4-neon", "Used Legacy model", "legacy_fallback"),
        ("gemini:app/gemini-3.1-pro", "Used 2.5 Pro model", "version_mismatch"),
    ]
    for req_model, srv_attr, expected_reason_prefix in cases:
        is_dg, reason = _robin_detect_model_downgrade(req_model, srv_attr)
        assert is_dg is True, f"expected downgrade for {req_model} vs {srv_attr}"
        assert reason.startswith(expected_reason_prefix), reason

        dec = _RobinStreamDecoder("cmpl_dg", 1700000000, req_model)
        chunks = dec.feed_pq_frame(
            _build_pq_frame(
                attribution=srv_attr,
                answer_text="Final answer body.",
                is_completed=True,
            )
        )
        content_parts = [
            str(c["choices"][0]["delta"].get("content") or "")
            for c in chunks
            if c.get("choices")
        ]
        joined = "".join(content_parts)
        assert dec.run.detected_model_downgrade is True
        assert dec.run.model_downgrade_notice_delivered is True
        assert "Final answer body.\n\n⚠️ [Model Downgrade Detected]" in joined
        assert srv_attr in joined
        assert dec.emitted_answer_text == joined
        assert dec.emitted_answer_chars == len(joined)

        # Re-feeding completion must not append a duplicate notice
        dup_chunks = dec.feed_pq_frame(
            _build_pq_frame(attribution=srv_attr, answer_text="", is_completed=True)
        )
        dup_content = "".join(
            str(c["choices"][0]["delta"].get("content") or "")
            for c in dup_chunks
            if c.get("choices")
        )
        assert "Model Downgrade Detected" not in dup_content

    # 2. pure_action_card_only must not be polluted by downgrade fallback notice
    dec_card = _RobinStreamDecoder(
        "cmpl_card", 1700000000, "gemini:app/gemini-4-carbon"
    )
    card_chunks = dec_card.feed_pq_frame(
        _build_pq_frame(
            attribution="Used 4 Helium model",
            answer_text="",
            is_completed=True,
            has_action_card=True,
        )
    )
    assert dec_card.pure_action_card_only is True
    assert dec_card.run.detected_model_downgrade is True
    assert dec_card.run.model_downgrade_notice_delivered is False
    card_text = "".join(
        str(c["choices"][0]["delta"].get("content") or "")
        for c in card_chunks
        if c.get("choices")
    )
    assert "Model Downgrade Detected" not in card_text

    # 3. Debug JSONL records `model_downgrade_detected` once
    with tempfile.TemporaryDirectory() as tmp_dbg:
        orig_dbg_env = os.environ.get("VE_GEMINI_LOG_DEBUG")
        orig_dbg_path = _ve_get_global("_GEMINI_DEBUG_DIR_PATH")
        _ve_patch_global("_GEMINI_DEBUG_DIR_PATH", Path(tmp_dbg))
        os.environ["VE_GEMINI_LOG_DEBUG"] = "1"
        try:
            run_dbg = _RobinRunState(
                run_id="run_dg_dbg",
                session_key="sess_dg_dbg",
                client_session_id="sess_dg_dbg",
                principal_id="p_dg",
            )
            dec_dbg = _RobinStreamDecoder(
                "cmpl_dbg", 1700000000, "gemini:app/gemini-4-carbon", run=run_dbg
            )
            dec_dbg.feed_pq_frame(
                _build_pq_frame(
                    attribution="Used 4 Helium model",
                    answer_text="Hi",
                    is_completed=True,
                )
            )
            jsonl_files = list(Path(tmp_dbg).glob("*.jsonl"))
            assert jsonl_files, "expected debug jsonl output"
            lines = "\n".join(p.read_text(encoding="utf-8") for p in jsonl_files)
            assert '"event": "model_downgrade_detected"' in lines
        finally:
            _ve_patch_global("_GEMINI_DEBUG_DIR_PATH", orig_dbg_path)
            if orig_dbg_env is None:
                os.environ.pop("VE_GEMINI_LOG_DEBUG", None)
            else:
                os.environ["VE_GEMINI_LOG_DEBUG"] = orig_dbg_env

    # 4. Non-streaming (stream_mode=False) aggregation preserves pure-text downgrade fallback notice
    async def _run_non_streaming_dg() -> None:
        dec_ns = _RobinStreamDecoder(
            "cmpl_ns", 1700000000, "gemini:app/gemini-4-carbon-high"
        )
        ns_chunks = dec_ns.feed_pq_frame(
            _build_pq_frame(
                attribution="Used 4 Helium model",
                answer_text="Non-stream answer.",
                is_completed=True,
            )
        )
        assert dec_ns.run.detected_model_downgrade is True
        assert dec_ns.run.model_downgrade_notice_delivered is True

        async def _fake_sse_gen():
            for ch in ns_chunks:
                yield f"data: {json.dumps(ch, ensure_ascii=False)}\n\n".encode("utf-8")
            yield b"data: [DONE]\n\n"

        cli_ns = GeminiHTTPClient([], backend="robin")

        async def _stub_chat_stream(
            _spec: object,
            _base_payload: object,
            _messages: object,
            *,
            request: object = None,
        ) -> tuple[object, None]:
            _ = request
            return _fake_sse_gen(), None

        def _bind_attr(obj: object, name: str, val: object) -> None:
            setattr(obj, name, val)

        _bind_attr(cli_ns, "chat_stream", _stub_chat_stream)
        spec_ns = GeminiModelSpec.from_public_id("gemini:app/gemini-4-carbon-high")
        resp_ns = await cli_ns.chat_completion(
            spec_ns,
            {"model": "gemini:app/gemini-4-carbon-high", "stream": False},
            [{"role": "user", "content": "hi"}],
        )
        body_bytes = getattr(resp_ns, "body", b"")
        parsed_ns = json.loads(bytes(body_bytes).decode("utf-8"))
        msg_content = str(parsed_ns["choices"][0]["message"]["content"])
        assert "Non-stream answer.\n\n⚠️ [Model Downgrade Detected]" in msg_content
        assert "Used 4 Helium model" in msg_content

    asyncio.run(_run_non_streaming_dg())


@selftest("gemini.common", inline=True)
def test_robin_model_downgrade_normal_aliases_and_f27_boundary() -> None:
    """P3 PRESERVATION: valid aliases, single-side omitted versions, fallback_attribution, and f27.f1 stay safe."""
    # 1. Valid matches & fail-open cases
    valid_pairs: list[tuple[str, str]] = [
        ("gemini:app/gemini-4-neon", "Used Neon High model"),
        ("gemini:app/gemini-4-neon-high", "Used 4.0 Neon High model"),
        ("gemini:app/gemini-4-carbon-medium", "Used 4 Carbon Medium model"),
        ("gemini:app/gemini-2.5-flash-lite", "Used 2.5 Flash Lite model"),
        ("gemini:app/gemini-2.5-flash", "Used 2.5 Flash model"),
        ("gemini:app/gemini-test", "Used 4 Helium model"),
        ("gemini:app/gemini-4-neon", ""),
        ("", "Used 4 Helium model"),
        ("gemini:app/gemini-4-neon", "Used Experimental Nova model"),
        # Reasoning effort differences within the same model family must NEVER trigger model downgrade
        ("gemini:app/gemini-4-neon-high", "Used 4 Neon Low model"),
        ("gemini:app/gemini-4-neon-high", "Used 4 Neon Medium model"),
        ("gemini:app/gemini-4-neon-high", "Used 4 Neon model"),
        ("gemini:app/gemini-4-carbon-high", "Used 4 Carbon Low model"),
        ("gemini:app/gemini-4-carbon-medium", "Used 4 Carbon Low model"),
        ("gemini:app/gemini-3.1-pro-high", "Used 3.1 Pro model"),
        # Date suffixes (-MM-DD / -YYYY-MM-DD) must not be mistaken for model versions
        ("gemini:app/gemini-pro-preview-05-06", "Used 2.5 Pro model"),
        ("gemini:app/gemini-pro-preview-2025-05-06", "Used 2.5 Pro model"),
    ]
    for req_m, srv_a in valid_pairs:
        is_dg, reason = _robin_detect_model_downgrade(req_m, srv_a)
        assert is_dg is False and reason == "", (
            f"unexpected downgrade for {req_m!r} vs {srv_a!r}: {reason!r}"
        )

    # 2. flash-lite vs flash word-boundary distinction
    is_dg_fl, reason_fl = _robin_detect_model_downgrade(
        "gemini:app/gemini-2.5-flash", "Used 2.5 Flash Lite model"
    )
    assert is_dg_fl is True and reason_fl == "family_mismatch:flash->flash-lite"

    # 3. fallback_attribution promoted on is_completed must NOT trigger downgrade
    ids_fb = _pb_bytes_field(1, b"c_fb_only") + _pb_bytes_field(2, b"r_fb_only")
    cgr_fb = (
        _pb_bytes_field(2, ids_fb)
        + _pb_bytes_field(30, b"Used Legacy model")
        + _pb_bytes_field(1, _pb_varint_field(19, 2))
    )
    frame_fb = _pb_bytes_field(
        1003, _pb_bytes_field(1, cgr_fb) + _pb_varint_field(2, 1)
    )
    dec_fb = _RobinStreamDecoder("cmpl_fb", 1700000000, "gemini:app/gemini-4-carbon")
    dec_fb.feed_pq_frame(frame_fb)
    assert dec_fb.run.detected_model_downgrade is False
    assert dec_fb.run.model_downgrade_notice_delivered is False

    # 4. f27.f1 hard downgrade_reason continues to raise GeminiStreamError
    cgr_f27 = _pb_bytes_field(2, ids_fb) + _pb_bytes_field(27, _pb_varint_field(1, 2))
    frame_f27 = _pb_bytes_field(1003, _pb_bytes_field(1, cgr_f27))
    dec_f27 = _RobinStreamDecoder("cmpl_f27", 1700000000, "gemini:app/gemini-4-carbon")
    raised_f27 = False
    try:
        dec_f27.feed_pq_frame(frame_f27)
    except GeminiStreamError as exc:
        raised_f27 = "Robin model downgraded by server" in str(exc)
    assert raised_f27 is True

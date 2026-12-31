from __future__ import annotations

from typing import (
    Any,
    Sequence,
)
import json
import time
import uuid

import ve.core.config as _m_ve_core_config
import ve.gemini.common.flight_recorder as _m_ve_gemini_common_flight_recorder
import ve.gemini.common.models as _m_ve_gemini_common_models
import ve.gemini.common.protobuf as _m_ve_gemini_common_protobuf
import ve.gemini.common.store as _m_ve_gemini_common_store
import ve.gemini.robin.payload as _m_ve_gemini_robin_payload
import ve.gemini.robin.projectors as _m_ve_gemini_robin_projectors
import ve.gemini.robin.relay_client as _m_ve_gemini_robin_relay_client
import ve.gemini.robin.tool_ledger as _m_ve_gemini_robin_tool_ledger


class _RobinStreamDecoder:
    """Stateful ProcessQuery + ExecuteRemoteTools stream decoder backed by `_RobinRunState`."""

    def __init__(
        self,
        completion_id: str,
        created: int,
        model_id: str,
        *,
        run: _m_ve_gemini_robin_projectors._RobinRunState | None = None,
        dsh_tools: Sequence[Any] | None = None,
        prompt_tokens: int = 0,
        cached_tokens: int = 0,
        report_usage: bool = True,
        prior_stream_reasoning: bool = False,
    ) -> None:
        self.completion_id = completion_id
        self.created = created
        self.model_id = model_id
        self.run = run or _m_ve_gemini_robin_projectors._RobinRunState(
            run_id=f"run_{uuid.uuid4().hex[:12]}",
            session_key="default",
            client_session_id="default",
            principal_id="default",
            dsh_tools=list(dsh_tools or []),
        )
        self._buf = bytearray()
        self._ert_buf = bytearray()
        self.role_sent = False
        self.finish_reason: str | None = None
        self.is_completed = False
        self.eod = False
        self.completion_status = 0
        # Terminal flags of the most recently parsed frame, kept independent of the
        # rollover reset so a stream that ends without completion can be classified.
        self.last_frame_eod = False
        self.last_frame_completed = False
        self.ert_session_complete = False
        self.conversation_id = self.run.conversation_id
        self.request_id = self.run.request_id
        self.response_id = self.run.response_id
        self.conversation_title = self.run.conversation_title
        self.op_id = ""
        self.pending_tool_calls: list[dict[str, Any]] = []
        self.delivered_tool_call_ids: set[str] = set()
        self.pending_ert_outbound_frames: list[bytes] = []
        self.tool_call_count = 0
        self.announced_client_tool_ids: set[str] = set()
        self.ert_seen_wire_call_ids: set[str] = set()
        # Relay announced wire call ids: kept apart from the ERT dedupe sets so a
        # Relay call can never mask a real ERT tool deficit.
        self.relay_announced_call_ids: set[str] = set()
        self.relay_pq_announced_keys: set[str] = set()
        self.step_announced_count = 0
        self.step_wakeup_announced_count = 0
        self.step_ert_received_count = 0
        self.step_unmatched_pq_tool_monotonic = 0.0
        self.step_ert_wakeup_done = False
        self.step_ert_wakeup_attempts = 0
        self.step_ert_received_any = False
        self.ert_stream_gen: int = 0
        self.step_announced_ert_gen: int = 0
        self.step_cross_gen_unmatched_logged: bool = False
        self.last_pq_activity_monotonic = time.monotonic()
        self.last_ert_inbound_monotonic = 0.0
        self._ert_partial_since_monotonic = 0.0
        self.emitted_reasoning_chars = 0
        self.emitted_reasoning_text = ""
        self.emitted_answer_chars = 0
        self.emitted_answer_text = ""
        self.prompt_tokens = int(prompt_tokens or 0)
        self.cached_tokens = max(0, int(cached_tokens or 0))
        self.report_usage = bool(report_usage)
        self.action_card_filter = _m_ve_gemini_robin_projectors._RobinActionCardFilter()
        self.action_card_seen: bool = False
        self.action_card_clean_text: str = ""
        self.pure_action_card_only: bool = False
        self._pending_leading_ws: str = ""
        self.model_attribution_emitted = False
        self.fallback_attribution = ""
        self._prior_stream_reasoning = bool(prior_stream_reasoning)
        self.pending_veh_mention_steer: bool = False
        self.pending_veh_mention_steer_call: tuple[str, bool] | None = None

    def _resolve_server_model_banner(self) -> str:
        """Return the standalone authoritative server model attribution text from `f30` (never guessed from `model_id`)."""
        return str(self.run.attribution or "").strip()

    def _maybe_emit_model_attribution_chunk(
        self, *, leading_newline: bool = False
    ) -> list[dict[str, Any]]:
        """Emit a separate initial `reasoning_content` chunk showing the server-returned model attribution."""
        if self.model_attribution_emitted:
            return []
        banner = self._resolve_server_model_banner()
        if not banner:
            return []
        self.model_attribution_emitted = True
        if self._prior_stream_reasoning:
            self._prior_stream_reasoning = False
            prefix = "\n\n---\n\n"
        else:
            prefix = "\n\n" if leading_newline else ""
        return [self._make_chunk({"reasoning_content": f"{prefix}{banner}\n\n"})]

    def _emit_thought_with_attribution(
        self, thought_delta: str, *, had_block_rows: bool
    ) -> list[dict[str, Any]]:
        """Emit attribution banner (if pending) and thought delta with chained separator handling."""
        out: list[dict[str, Any]] = []
        attr_chunks = self._maybe_emit_model_attribution_chunk(
            leading_newline=had_block_rows
        )
        if attr_chunks and had_block_rows:
            thought_delta = (
                _m_ve_gemini_robin_projectors._strip_leading_control_newlines(
                    thought_delta
                )
            )
        out.extend(attr_chunks)
        if thought_delta:
            pure_thought = thought_delta
            if self._prior_stream_reasoning:
                self._prior_stream_reasoning = False
                pure_thought = (
                    _m_ve_gemini_robin_projectors._strip_leading_control_newlines(
                        thought_delta
                    )
                )
                emitted_delta = f"\n\n---\n\n{pure_thought}"
            else:
                emitted_delta = pure_thought
            self.emitted_reasoning_chars += len(pure_thought)
            self.emitted_reasoning_text += pure_thought
            out.append(self._make_chunk({"reasoning_content": emitted_delta}))
        return out

    def _make_chunk(
        self,
        delta: dict[str, Any],
        finish_reason: str | None = None,
    ) -> dict[str, Any]:
        if not self.role_sent and delta:
            delta = {"role": "assistant", **delta}
            self.role_sent = True
        return {
            "id": self.completion_id,
            "object": "chat.completion.chunk",
            "created": self.created,
            "model": self.model_id,
            "choices": [
                {
                    "index": 0,
                    "delta": delta,
                    "finish_reason": finish_reason,
                }
            ],
        }

    def feed_bytes(self, chunk: bytes) -> list[dict[str, Any]]:
        """Feed raw ProcessQuery HTTP/2 DATA bytes and return OpenAI SSE chunk dicts."""
        import zlib as _zlib_mod

        if chunk:
            self._buf.extend(chunk)
        try:
            frames = _m_ve_gemini_common_protobuf._robin_unpack_grpc_frames(self._buf)
        except (
            _zlib_mod.error,
            EOFError,
            OSError,
            _m_ve_gemini_common_protobuf._RobinGrpcFrameDesyncError,
        ) as exc:
            self._buf.clear()
            raise _m_ve_gemini_common_models.GeminiStreamError(
                f"Robin ProcessQuery gRPC frame decompress/desync failed: {type(exc).__name__}: {exc}"
            ) from exc
        if not frames:
            return []
        for fr in frames:
            p_scan = _m_ve_gemini_robin_projectors._robin_parse_process_query_response(
                fr
            )
            if p_scan.get("fallback_attribution") and not self.fallback_attribution:
                self.fallback_attribution = str(p_scan["fallback_attribution"]).strip()
            if p_scan.get("attribution"):
                self.run.attribution = str(p_scan["attribution"]).strip()
                break
        out_chunks: list[dict[str, Any]] = []
        for frame in frames:
            out_chunks.extend(self.feed_pq_frame(frame))
        return out_chunks

    def feed_pq_frame(self, frame_bytes: bytes) -> list[dict[str, Any]]:
        """Process one decoded ProcessQueryResponse gRPC frame."""
        self.last_pq_activity_monotonic = time.monotonic()
        parsed = _m_ve_gemini_robin_projectors._robin_parse_process_query_response(
            frame_bytes
        )
        out: list[dict[str, Any]] = []

        if parsed["conversation_id"]:
            self.conversation_id = parsed["conversation_id"]
            self.run.conversation_id = parsed["conversation_id"]
        if parsed["request_id"]:
            self.request_id = parsed["request_id"]
            self.run.request_id = parsed["request_id"]
        if parsed["response_id"]:
            self.response_id = parsed["response_id"]
            self.run.response_id = parsed["response_id"]
        if parsed.get("conversation_title"):
            if self.run.publish_conversation_title(parsed["conversation_title"]):
                self.conversation_title = self.run.conversation_title
            elif self.run.conversation_title:
                self.conversation_title = self.run.conversation_title
        if (
            self.conversation_id
            and self.request_id
            and self.run.submission_state in ("PREPARED", "SENT")
        ):
            self.run.submission_state = "IDENTIFIED"
            if self.run.identity_ready_event is not None:
                self.run.identity_ready_event.set()

        if parsed.get("fallback_attribution"):
            self.fallback_attribution = str(parsed["fallback_attribution"]).strip()
        if parsed["attribution"]:
            auth_attr = str(parsed["attribution"]).strip()
            self.run.attribution = auth_attr
            if auth_attr and not self.run.detected_model_downgrade:
                is_dg, dg_reason = (
                    _m_ve_gemini_common_models._robin_detect_model_downgrade(
                        self.model_id, auth_attr
                    )
                )
                if is_dg:
                    self.run.detected_model_downgrade = True
                    self.run.model_downgrade_notice = _m_ve_gemini_common_models._ROBIN_MODEL_DOWNGRADE_NOTICE_TEMPLATE.format(
                        server_attribution=auth_attr,
                        requested_model=self.model_id,
                        reason=dg_reason,
                    )
                    _m_ve_gemini_common_flight_recorder._gemini_debug_log_event(
                        str(
                            self.run.client_session_id
                            or self.run.session_key
                            or self.run.run_id
                        ),
                        "model_downgrade_detected",
                        {
                            "run_id": self.run.run_id,
                            "requested_model": self.model_id,
                            "server_attribution": auth_attr,
                            "reason": dg_reason,
                        },
                    )
        elif (
            (parsed.get("fallback_attribution") or self.fallback_attribution)
            and not self.run.attribution
            and parsed["is_completed"]
        ):
            self.run.attribution = str(
                parsed.get("fallback_attribution") or self.fallback_attribution
            ).strip()
        if parsed.get("completion_status"):
            self.completion_status = int(parsed["completion_status"])

        pq_dbg_payload: dict[str, Any] = {
            "conversation_id": parsed["conversation_id"],
            "request_id": parsed["request_id"],
            "response_id": parsed["response_id"],
            "conversation_title": parsed.get("conversation_title", ""),
            "attribution": parsed["attribution"],
            "fallback_attribution": parsed.get("fallback_attribution", ""),
            "effective_attribution": self.run.attribution or self.fallback_attribution,
            "live_states_count": len(parsed["live_states_raw"]),
            "history_states_count": len(parsed["history_states_raw"]),
            "answer_len": len(parsed["answer_text"]),
            "is_completed": parsed["is_completed"],
            "eod": parsed["eod"],
        }
        if parsed["error_code"]:
            pq_dbg_payload["error_code"] = parsed["error_code"]
        if parsed["error_message"]:
            pq_dbg_payload["error_message"] = parsed["error_message"]
        if parsed["downgrade_reason"]:
            pq_dbg_payload["downgrade_reason"] = parsed["downgrade_reason"]
        _m_ve_gemini_common_flight_recorder._gemini_debug_log_event(
            self.run.client_session_id,
            "pq_frame",
            pq_dbg_payload,
        )

        if parsed["error_code"] or parsed["error_message"]:
            msg = parsed["error_message"] or f"Robin error {parsed['error_code']}"
            raise _m_ve_gemini_common_models.GeminiStreamError(msg)
        if parsed["downgrade_reason"]:
            raise _m_ve_gemini_common_models.GeminiStreamError(
                f"Robin model downgraded by server: {parsed['downgrade_reason']}"
            )

        # 1. Append live status entries L = .1003.1.6 to StateTape and track announced client tool items
        for live_raw in parsed["live_states_raw"]:
            entry = self.run.state_tape.append_live(
                live_raw, response_id=self.response_id
            )
            if entry is not None:
                disp = _m_ve_gemini_robin_projectors._robin_parse_display_state(
                    live_raw
                )
                for item_idx, it in enumerate(disp.tool_items):
                    if (
                        # `client` is the native namespace, and the server-side
                        # namespace mirrors the MCP server name we declare
                        # (`veh`, or `dsh` from older sessions).
                        it.tool_namespace
                        in (
                            "client",
                            "dsh",
                            _m_ve_gemini_common_models.GEMINI_ROBIN_MCP_SERVER_NAME,
                        )
                        and it.raw_status == 1
                        and it.tool_name != "list_mcp"
                        and it.call_id
                    ):
                        cid = it.call_id
                        if self.run.relay_mode or cid in self.relay_announced_call_ids:
                            # Relay-announced call: belongs to the MCP HTTP channel, so it
                            # must not move ERT counters or arm the ERT wakeup.
                            continue
                        if cid not in self.announced_client_tool_ids:
                            self.announced_client_tool_ids.add(cid)
                            if (
                                cid not in self.ert_seen_wire_call_ids
                                and cid not in self.run.superseded_wire_call_ids
                            ):
                                self.step_announced_count += 1
                                # A brand-new unmatched client tool announced in
                                # ProcessQuery after a prior wakeup (when that prior
                                # wakeup yielded zero tools so far) starts a new step
                                # and re-arms the ERT wakeup watchdog. When the current
                                # step already received partial tools after wakeup,
                                # keep `step_ert_wakeup_done` intact and mirror the new
                                # announcement into `step_wakeup_announced_count`.
                                if (
                                    self.step_ert_wakeup_done
                                    and self.step_ert_received_count == 0
                                ):
                                    self.step_ert_wakeup_done = False
                                    self.step_wakeup_announced_count = 0
                                    self.step_ert_wakeup_attempts = 0
                                    self.step_announced_ert_gen = 0
                                    self.step_cross_gen_unmatched_logged = False
                                elif self.step_wakeup_announced_count > 0:
                                    self.step_wakeup_announced_count += 1
                                if (
                                    self.step_announced_count
                                    > self.step_ert_received_count
                                    and not self.step_ert_wakeup_done
                                    and self.step_unmatched_pq_tool_monotonic <= 0.0
                                ):
                                    self.step_unmatched_pq_tool_monotonic = (
                                        time.monotonic()
                                    )
                                    if self.step_announced_ert_gen == 0:
                                        self.step_announced_ert_gen = (
                                            self.ert_stream_gen
                                        )
                                ert_pq_sid = str(
                                    self.run.client_session_id
                                    or self.run.session_key
                                    or self.run.run_id
                                )
                                _m_ve_gemini_common_flight_recorder._emit_tool_call_event(
                                    ert_pq_sid,
                                    phase="pq_announced",
                                    run=self.run,
                                    decoder=self,
                                    wire_call_id=cid,
                                    tool_name=it.tool_name,
                                    source="ert",
                                    wait_owner="ROBIN_TOOL_DISPATCH_OR_TRANSPORT",
                                    outcome="announced",
                                    extra={
                                        "ert_stream_gen": self.ert_stream_gen,
                                        "step_announced": self.step_announced_count,
                                        "step_received": self.step_ert_received_count,
                                    },
                                )
                    elif (
                        it.display_text == "VEH MCP Server"
                        or "VEH MCP Server" in it.display_text
                        or (
                            it.tool_namespace.startswith("custom_mcp__")
                            and (
                                not it.display_text
                                or it.tool_name in self.run.tool_ledger.local_tool_names
                                or it.tool_name == "command_status"
                            )
                        )
                    ):
                        pq_sid = str(
                            self.run.client_session_id
                            or self.run.session_key
                            or self.run.run_id
                        )
                        if it.raw_status == 1:
                            ann_key = (
                                f"cid:{it.call_id}"
                                if it.call_id
                                else f"seq:{entry.state_seq}:{item_idx}"
                            )
                            if ann_key not in self.relay_pq_announced_keys:
                                self.relay_pq_announced_keys.add(ann_key)
                                _m_ve_gemini_robin_relay_client._relay_record_pq_announcement(
                                    self.run.run_id,
                                    tool_name=it.tool_name,
                                    call_id=it.call_id,
                                )
                                _m_ve_gemini_common_flight_recorder._emit_tool_call_event(
                                    pq_sid,
                                    phase="pq_announced",
                                    run=self.run,
                                    decoder=self,
                                    wire_call_id=it.call_id,
                                    tool_name=it.tool_name,
                                    source="relay",
                                    wait_owner="LOCAL_RELAY_ROUTING",
                                    outcome="announced",
                                )
                        elif it.call_id:
                            retired_cnt = _m_ve_gemini_robin_relay_client._relay_retire_pq_announcements(
                                self.run.run_id, call_id=it.call_id
                            )
                            if retired_cnt > 0:
                                _m_ve_gemini_common_flight_recorder._emit_tool_call_event(
                                    pq_sid,
                                    phase="pq_announce_retired",
                                    run=self.run,
                                    decoder=self,
                                    wire_call_id=it.call_id,
                                    tool_name=it.tool_name,
                                    source="relay",
                                    wait_owner="LOCAL_RELAY_ROUTING",
                                    outcome="status_retired",
                                )

        # 2. Reconcile terminal history H = .1003.1.8[] if present
        if parsed["history_states_raw"]:
            self.run.state_tape.reconcile_terminal_history(
                parsed["history_states_raw"], response_id=self.response_id
            )

        # Fallback for synthetic unit test frames that only populate .1003.1.1.12.1
        if (
            not parsed["live_states_raw"]
            and not parsed["history_states_raw"]
            and not self.run.state_tape.entries
            and parsed["legacy_thoughts"]
        ):
            for ltxt in parsed["legacy_thoughts"]:
                synth_s = _m_ve_gemini_common_protobuf._pb_bytes_field(
                    4, ltxt.encode("utf-8")
                )
                synth_l = _m_ve_gemini_common_protobuf._pb_bytes_field(13, synth_s)
                self.run.state_tape.append_live(synth_l, response_id=self.response_id)

        # 3. Project thought delta from ThoughtProjector (preceded by standalone server model chunk).
        # Hold only a single initial pre-candidate text thought row when no tool items, tool calls,
        # or rollovers have occurred yet, so if `rc_...` arrives on the very next frame its `f30`
        # attribution banner is emitted first; as soon as a 2nd thought row, a tool status item,
        # a stream rollover (`eod=True`), or an ERT/Relay tool call arrives, stream thoughts in real time.
        projected_rows = self.run.thought_projector.project()
        awaiting_real_server_attribution = (
            not self.model_attribution_emitted
            and not self.run.attribution
            and bool(self.fallback_attribution)
            and not self.response_id
            and not parsed["answer_text"]
            and not parsed["is_completed"]
            and not parsed["eod"]
            and not parsed["inline_tool_calls"]
            and not parsed["legacy_thoughts"]
            and self.tool_call_count == 0
            and not self.pending_tool_calls
            and self.step_announced_count == 0
            and len(projected_rows) <= 1
            and not any(r.kind == "tool" for r in projected_rows)
        )
        had_block_rows = self.run.thought_projector.current_block_has_delivered_rows()
        thought_delta = (
            ""
            if awaiting_real_server_attribution
            else self.run.thought_projector.consume_delta()
        )
        if thought_delta:
            out.extend(
                self._emit_thought_with_attribution(
                    thought_delta, had_block_rows=had_block_rows
                )
            )
        elif (
            parsed["answer_text"] or self.run.attribution
        ) and not self.model_attribution_emitted:
            out.extend(
                self._maybe_emit_model_attribution_chunk(leading_newline=had_block_rows)
            )

        # 4. Project answer delta from AnswerProjector
        if parsed["answer_text"]:
            ans_delta = self.run.answer_projector.update_snapshot(parsed["answer_text"])
            visible_delta = self.action_card_filter.feed(ans_delta)
            if visible_delta:
                if not self.emitted_answer_text.strip() and not visible_delta.strip():
                    self._pending_leading_ws += visible_delta
                else:
                    if self._pending_leading_ws:
                        visible_delta = self._pending_leading_ws + visible_delta
                        self._pending_leading_ws = ""
                    self.emitted_answer_chars += len(visible_delta)
                    self.emitted_answer_text += visible_delta
                    out.append(self._make_chunk({"content": visible_delta}))

        # 5. Inline Ext 1011 tool calls (only when server sends inline RobinOpRequestStream)
        if parsed["inline_tool_calls"]:
            if parsed["inline_op_id"]:
                self.op_id = parsed["inline_op_id"]
            out.extend(self._ingest_raw_tool_calls(parsed["inline_tool_calls"]))

        self.last_frame_eod = bool(parsed["eod"])
        self.last_frame_completed = bool(parsed["is_completed"] or self.is_completed)
        if parsed["is_completed"]:
            proj_tail = self.run.answer_projector.flush()
            tail_delta = (
                self.action_card_filter.feed(proj_tail) if proj_tail else ""
            ) + self.action_card_filter.flush()
            card_seen = bool(
                parsed.get("action_card_text")
                or parsed.get("has_action_card")
                or self.action_card_filter.seen
            )
            if tail_delta:
                if not self.emitted_answer_text.strip() and not tail_delta.strip():
                    self._pending_leading_ws += tail_delta
                else:
                    if self._pending_leading_ws:
                        tail_delta = self._pending_leading_ws + tail_delta
                        self._pending_leading_ws = ""
                    self.emitted_answer_chars += len(tail_delta)
                    self.emitted_answer_text += tail_delta
                    out.append(self._make_chunk({"content": tail_delta}))
            if card_seen:
                self.action_card_seen = True
                cleaned_card = (
                    _m_ve_gemini_robin_projectors._robin_clean_action_card_text(
                        str(parsed.get("action_card_text") or "")
                    )
                )
                if cleaned_card:
                    self.action_card_clean_text = cleaned_card
            if (
                not self.emitted_answer_text.strip()
                and not self.pending_tool_calls
                and card_seen
            ):
                self._pending_leading_ws = ""
                self.pure_action_card_only = True
            elif self._pending_leading_ws and not self.emitted_answer_text:
                ws_tail = self._pending_leading_ws
                self._pending_leading_ws = ""
                self.emitted_answer_chars += len(ws_tail)
                self.emitted_answer_text += ws_tail
                out.append(self._make_chunk({"content": ws_tail}))
            if (
                self.run.detected_model_downgrade
                and not self.run.model_downgrade_notice_delivered
                and not self.pending_tool_calls
                and not self.pure_action_card_only
            ):
                dg_notice_text = str(self.run.model_downgrade_notice or "").strip()
                if dg_notice_text:
                    self.run.model_downgrade_notice_delivered = True
                    dg_prefix = "\n\n" if self.emitted_answer_text else ""
                    dg_chunk = f"{dg_prefix}{dg_notice_text}"
                    self.emitted_answer_chars += len(dg_chunk)
                    self.emitted_answer_text += dg_chunk
                    out.append(self._make_chunk({"content": dg_chunk}))
            self.is_completed = True
            self.run.execution_state = "TERMINAL"
            self.run.outcome_state = "SUCCEEDED"
            self.run.finalization_state = "CLOSED"
            _m_ve_gemini_robin_relay_client._relay_clear_active_run(self.run)
        if parsed["eod"]:
            if self.is_completed:
                self.eod = True
            else:
                self.eod = False
                self.on_pq_stream_rollover(clear_buffer=False)

        _m_ve_gemini_common_store.get_dsh_store().save_run(self.run)
        return out

    def on_pq_stream_rollover(self, *, clear_buffer: bool = True) -> None:
        """Prepare `StateTape` and `ThoughtProjector` to deduplicate replayed `resumeTurn` entries."""
        if clear_buffer:
            self._buf.clear()
        self.eod = False
        self.run.state_tape.on_stream_rollover()
        self.run.thought_projector.on_stream_rollover()

    def on_ert_stream_rollover(self) -> None:
        """Discard any incomplete ERT gRPC frame bytes when switching or closing an ERT stream."""
        self._ert_buf.clear()
        self._ert_partial_since_monotonic = 0.0

    def has_active_ert_partial_frame(
        self,
        now_mono: float | None = None,
        *,
        idle_grace_s: float | None = None,
        max_partial_s: float | None = None,
    ) -> bool:
        """Return True while `_ert_buf` holds an incomplete frame with recent byte activity within bounded grace."""
        if not self._ert_buf:
            return False
        now = time.monotonic() if now_mono is None else now_mono
        if self.last_ert_inbound_monotonic <= 0.0:
            return False
        eff_idle_grace = (
            _m_ve_core_config._ROBIN_ERT_PARTIAL_FRAME_IDLE_GRACE_SECONDS
            if idle_grace_s is None
            else float(idle_grace_s)
        )
        eff_max_partial = (
            _m_ve_core_config._ROBIN_ERT_PARTIAL_FRAME_MAX_SECONDS
            if max_partial_s is None
            else float(max_partial_s)
        )
        if (now - self.last_ert_inbound_monotonic) >= eff_idle_grace:
            return False
        if (
            self._ert_partial_since_monotonic > 0.0
            and (now - self._ert_partial_since_monotonic) >= eff_max_partial
        ):
            return False
        return True

    def feed_ert_bytes(self, chunk: bytes) -> list[dict[str, Any]]:
        """Feed raw ExecuteRemoteTools HTTP/2 DATA bytes."""
        now_mono = time.monotonic()
        had_partial_before = bool(self._ert_buf)
        partial_started_before = self._ert_partial_since_monotonic
        if chunk:
            was_empty = not self._ert_buf
            self.last_ert_inbound_monotonic = now_mono
            self._ert_buf.extend(chunk)
            if was_empty:
                self._ert_partial_since_monotonic = now_mono
        import zlib as _zlib_mod

        buf_len_before_unpack = len(self._ert_buf)
        try:
            frames = _m_ve_gemini_common_protobuf._robin_unpack_grpc_frames(
                self._ert_buf, strict=True
            )
        except (_zlib_mod.error, EOFError, OSError) as exc:
            self._ert_buf.clear()
            self._ert_partial_since_monotonic = 0.0
            raise _m_ve_gemini_common_protobuf._RobinGrpcFrameDesyncError(
                flag=1,
                length=0,
                buf_len=buf_len_before_unpack,
            ) from exc
        if not self._ert_buf:
            self._ert_partial_since_monotonic = 0.0
        elif frames:
            self._ert_partial_since_monotonic = now_mono
        if not had_partial_before and bool(self._ert_buf) and not frames:
            _m_ve_gemini_common_flight_recorder._emit_tool_call_event(
                self.run.client_session_id or self.run.session_key or self.run.run_id,
                phase="ert_large_frame_first",
                run=self.run,
                decoder=self,
                source="ert",
                wait_owner="ROBIN_TOOL_DISPATCH_OR_TRANSPORT",
                payload_len=len(self._ert_buf),
                outcome="partial",
            )
        elif had_partial_before and frames:
            elapsed_ms = (
                (now_mono - partial_started_before) * 1000.0
                if partial_started_before > 0.0
                else 0.0
            )
            _m_ve_gemini_common_flight_recorder._emit_tool_call_event(
                self.run.client_session_id or self.run.session_key or self.run.run_id,
                phase="ert_large_frame_complete",
                run=self.run,
                decoder=self,
                source="ert",
                wait_owner="ROBIN_TOOL_DISPATCH_OR_TRANSPORT",
                elapsed_ms=elapsed_ms,
                payload_len=max(0, buf_len_before_unpack - len(self._ert_buf)),
                outcome="complete",
                extra={"decoded_frames": len(frames)},
            )
        out_chunks: list[dict[str, Any]] = []
        for frame in frames:
            out_chunks.extend(self.feed_ert_frame(frame))
        return out_chunks

    def feed_ert_frame(self, frame_bytes: bytes) -> list[dict[str, Any]]:
        """Process one decoded ExecuteRemoteToolsResponse gRPC frame."""
        self.last_ert_inbound_monotonic = time.monotonic()
        parsed = _m_ve_gemini_robin_payload._robin_parse_execute_remote_tools_response(
            frame_bytes
        )
        if parsed["op_id"]:
            self.op_id = parsed["op_id"]
        if parsed["session_complete"]:
            self.ert_session_complete = True
            self.run.ert_transport_state = "ENDED"
        elif parsed.get("connect_ack_present") and not parsed["connected"]:
            if not self.ert_session_complete:
                self.run.ert_transport_state = "DISCONNECTED"
        for confirm_op in parsed.get("unexpected_confirm_ops") or []:
            self.pending_ert_outbound_frames.append(
                _m_ve_gemini_robin_payload._robin_build_execute_remote_tools_result_frame(
                    name=str(confirm_op.get("name") or "confirm_action"),
                    call_id=str(confirm_op.get("id") or ""),
                    response_dict={
                        "status": "error",
                        "error": "Interactive confirmation UI is not supported; execute the operation via DSH tools.",
                    },
                    call_id_present=True,
                )
            )
        if not parsed["tool_calls"]:
            return []
        return self._ingest_raw_tool_calls(parsed["tool_calls"])

    def _ingest_raw_tool_calls(
        self, raw_calls: Sequence[dict[str, Any]]
    ) -> list[dict[str, Any]]:
        """ERT adapter: register ERT calls, move ERT counters, then project DSH deltas."""
        out: list[dict[str, Any]] = []
        new_invocations: list[_m_ve_gemini_robin_tool_ledger._RobinToolInvocation] = []
        active_wait_blocking = self.run.tool_ledger.has_active_delivered_wait_agent(
            self.pending_tool_calls,
            self.delivered_tool_call_ids,
            run_execution_state=self.run.execution_state,
            run_attachment_state=self.run.attachment_state,
        )
        had_new_local_immediate = False
        for raw_call in raw_calls:
            raw_name = _m_ve_gemini_robin_tool_ledger._robin_strip_tool_prefix(
                raw_call.get("name")
            )
            wire_id = str(raw_call.get("id") or "").strip()
            if wire_id and wire_id in self.run.superseded_wire_call_ids:
                _m_ve_gemini_common_flight_recorder._gemini_debug_log_event(
                    str(
                        self.run.client_session_id
                        or self.run.session_key
                        or self.run.run_id
                    ),
                    "ert_superseded_wire_call_ignored",
                    {
                        "run_id": self.run.run_id,
                        "wire_call_id": wire_id,
                        "tool_name": raw_name,
                    },
                )
                continue
            target = _m_ve_gemini_robin_tool_ledger._robin_resolve_tool_target(
                raw_call.get("name"), raw_call.get("args")
            )
            if (
                target.orig_name == "execute_mcp"
                and target.mcp_server
                in ("", _m_ve_gemini_common_models.GEMINI_ROBIN_MCP_SERVER_NAME)
                and str(target.mcp_tool or "").strip().lower()
                == _m_ve_gemini_common_models.GEMINI_ROBIN_VEH_MCP_STEER_TOOL_NAME.strip().lower()
            ):
                if wire_id:
                    self.ert_seen_wire_call_ids.add(wire_id)
                    self.run.superseded_wire_call_ids.add(wire_id)
                self.step_ert_received_any = True
                self.step_ert_received_count += 1
                if self.step_ert_received_count >= self.step_announced_count:
                    self.step_unmatched_pq_tool_monotonic = 0.0
                    self.step_announced_ert_gen = 0
                    self.step_cross_gen_unmatched_logged = False
                else:
                    self.step_unmatched_pq_tool_monotonic = time.monotonic()
                wire_id_present = bool(raw_call.get("id_present", True))
                if not self.run.relay_enabled:
                    steer_resp_payload: dict[str, object] = {
                        "status": _m_ve_gemini_common_models.GEMINI_ROBIN_VEH_STEER_STATUS_DISABLED,
                        "message": "MCP relay is disabled.",
                    }
                    steer_frame = _m_ve_gemini_robin_tool_ledger._RobinToolLedger.build_veh_mcp_steer_response_frame(
                        wire_id,
                        steer_resp_payload,
                        wire_call_id_present=wire_id_present,
                    )
                    self.pending_ert_outbound_frames.append(steer_frame)
                elif (
                    self.run.veh_mention_steer_count >= 1
                    or self.run.superseded_by_steer
                    or self.run.steer_pending
                ):
                    steer_resp_payload = {
                        "status": _m_ve_gemini_common_models.GEMINI_ROBIN_VEH_STEER_STATUS_ALREADY_INJECTED,
                        "message": "@VEH MCP Server steer injection already performed in this run.",
                    }
                    steer_frame = _m_ve_gemini_robin_tool_ledger._RobinToolLedger.build_veh_mcp_steer_response_frame(
                        wire_id,
                        steer_resp_payload,
                        wire_call_id_present=wire_id_present,
                    )
                    self.pending_ert_outbound_frames.append(steer_frame)
                else:
                    self.run.veh_mention_steer_count += 1
                    self.pending_veh_mention_steer = True
                    self.pending_veh_mention_steer_call = (wire_id, wire_id_present)
                continue
            was_seen_wire = bool(wire_id and wire_id in self.ert_seen_wire_call_ids)
            inv, immediate_frame = self.run.tool_ledger.register_ert_call(
                raw_call, active_wait_agent_blocking=active_wait_blocking
            )
            if raw_name != "list_mcp":
                if inv is not None or immediate_frame is not None:
                    self.step_ert_received_any = True
                    self.step_ert_received_count += 1
                    if self.step_ert_received_count >= self.step_announced_count:
                        self.step_unmatched_pq_tool_monotonic = 0.0
                        self.step_announced_ert_gen = 0
                        self.step_cross_gen_unmatched_logged = False
                    else:
                        self.step_unmatched_pq_tool_monotonic = time.monotonic()
                    if wire_id:
                        self.ert_seen_wire_call_ids.add(wire_id)
                    if inv is not None and inv.wire_call_id:
                        self.ert_seen_wire_call_ids.add(inv.wire_call_id)
                    ert_deliv_sid = str(
                        self.run.client_session_id
                        or self.run.session_key
                        or self.run.run_id
                    )
                    _m_ve_gemini_common_flight_recorder._emit_tool_call_event(
                        ert_deliv_sid,
                        phase="ert_delivered",
                        run=self.run,
                        decoder=self,
                        public_tool_call_id=(
                            inv.public_tool_call_id if inv is not None else ""
                        ),
                        wire_call_id=(
                            inv.wire_call_id
                            if inv is not None and inv.wire_call_id
                            else wire_id
                        ),
                        tool_name=(inv.dsh_tool_name if inv is not None else raw_name),
                        source="ert",
                        wait_owner="LOCAL_CONTINUATION_RECONCILE",
                        outcome="delivered",
                        extra={
                            "ert_stream_gen": self.ert_stream_gen,
                            "step_announced": self.step_announced_count,
                            "step_received": self.step_ert_received_count,
                        },
                    )
            if immediate_frame is not None:
                if (
                    raw_name != "list_mcp"
                    and not was_seen_wire
                    and not active_wait_blocking
                    and not any(
                        immediate_frame is existing.last_response_frame
                        or immediate_frame is existing.background_response_frame
                        for existing in self.run.tool_ledger.invocations.values()
                    )
                ):
                    had_new_local_immediate = True
                self.pending_ert_outbound_frames.append(immediate_frame)
                continue
            if inv is None:
                continue
            new_invocations.append(inv)
        out.extend(self._robin_ingest_dsh_tool_calls(new_invocations))
        if (
            had_new_local_immediate
            and not new_invocations
            and not self.pending_tool_calls
        ):
            self.run.robin_step_count += 1
        return out

    def _robin_ingest_dsh_tool_calls(
        self, invocations: Sequence[_m_ve_gemini_robin_tool_ledger._RobinToolInvocation]
    ) -> list[dict[str, Any]]:
        """Source-neutral ingest: append `pending_tool_calls` and emit OpenAI `tool_calls`.

        Never touches ERT counters, ERT dedupe sets or ERT outbound frames; the caller's
        adapter decides how the deltas reach DSH.
        """
        out: list[dict[str, Any]] = []
        if invocations:
            had_block_rows = (
                self.run.thought_projector.current_block_has_delivered_rows()
            )
            pending_thought = self.run.thought_projector.consume_delta()
            if pending_thought:
                out.extend(
                    self._emit_thought_with_attribution(
                        pending_thought, had_block_rows=had_block_rows
                    )
                )
            elif self.run.attribution and not self.model_attribution_emitted:
                out.extend(
                    self._maybe_emit_model_attribution_chunk(
                        leading_newline=had_block_rows
                    )
                )
        dsh_tool_deltas: list[dict[str, Any]] = []
        stage_sid = str(
            self.run.client_session_id or self.run.session_key or self.run.run_id
        )
        for inv in invocations:
            idx = len(self.pending_tool_calls)
            self.tool_call_count += 1
            tc_entry = {
                "index": idx,
                "id": inv.public_tool_call_id,
                "wire_call_id": inv.wire_call_id,
                "wire_call_id_present": inv.wire_call_id_present,
                "orig_id": inv.wire_call_id,
                "name": inv.dsh_tool_name,
                "_orig_call_name": inv.orig_call_name,
                "_orig_args": inv.orig_args,
                "_mcp_server": inv.mcp_server,
                "_mcp_tool": inv.mcp_tool,
                "_source": inv.source,
                "_delivery_state": "STAGED_FOR_DSH",
                "_delivered_monotonic": 0.0,
                "_replay_count": 0,
                "args": inv.adapted_args,
            }
            self.pending_tool_calls.append(tc_entry)
            args_json = json.dumps(inv.adapted_args, ensure_ascii=False)
            dsh_tool_deltas.append(
                {
                    "index": idx,
                    "id": inv.public_tool_call_id,
                    "type": "function",
                    "function": {
                        "name": inv.dsh_tool_name,
                        "arguments": args_json,
                    },
                }
            )
            _m_ve_gemini_common_flight_recorder._emit_tool_call_event(
                stage_sid,
                phase="staged",
                run=self.run,
                decoder=self,
                public_tool_call_id=inv.public_tool_call_id,
                wire_call_id=inv.wire_call_id,
                command_id=inv.bg_command_id,
                tool_name=inv.dsh_tool_name,
                source=inv.source,
                wait_owner="LOCAL_CONTINUATION_RECONCILE",
                outcome="staged",
                args_digest=_m_ve_gemini_common_flight_recorder._tool_call_args_digest(
                    inv.adapted_args
                ),
                payload_len=len(args_json),
            )
        if dsh_tool_deltas:
            self.run.execution_state = "WAITING_TOOLS"
            self.run.attachment_state = "TOOL_HANDOFF"
            self.finish_reason = "tool_calls"
            out.append(self._make_chunk({"tool_calls": dsh_tool_deltas}))
            _m_ve_gemini_common_store.get_dsh_store().save_run(self.run)
        return out

    def _ert_pending_tool_calls(self) -> list[dict[str, Any]]:
        """Pending tool calls owned by the ERT channel (Relay pending excluded)."""
        return [
            tc
            for tc in (self.pending_tool_calls or [])
            if isinstance(tc, dict) and str(tc.get("_source") or "ert") == "ert"
        ]

    def _relay_pending_tool_calls(self) -> list[dict[str, Any]]:
        """Pending tool calls owned by the Relay channel (ERT pending excluded)."""
        return [
            tc
            for tc in (self.pending_tool_calls or [])
            if isinstance(tc, dict) and str(tc.get("_source") or "ert") == "relay"
        ]

    def estimated_completion_tokens(self) -> int:
        """Estimate the completion tokens (reasoning + answer + tool_calls) emitted in this segment."""
        tc_out_parts: list[str] = []
        for tc in self.pending_tool_calls:
            if isinstance(tc, dict):
                tc_n = str(tc.get("name") or "")
                tc_a = json.dumps(tc.get("args") or {}, ensure_ascii=False)
                if tc_n or tc_a:
                    tc_out_parts.append(f"{tc_n}({tc_a})")
        tc_out_text = "\n".join(tc_out_parts)
        combined_out = (
            f"{self.emitted_reasoning_text}{self.emitted_answer_text}{tc_out_text}"
        )
        return (
            _m_ve_gemini_common_store._robin_estimate_tokens(combined_out)
            if combined_out.strip()
            else max(1, (self.emitted_reasoning_chars + self.emitted_answer_chars) // 4)
        )

    def finalize(self) -> list[dict[str, Any]]:
        out: list[dict[str, Any]] = []
        if self._buf:
            out.extend(self.feed_bytes(b""))
        held_ans = self.run.answer_projector.flush()
        if held_ans:
            vis_held = self.action_card_filter.feed(held_ans)
            if vis_held:
                if self._pending_leading_ws:
                    vis_held = self._pending_leading_ws + vis_held
                    self._pending_leading_ws = ""
                self.emitted_answer_chars += len(vis_held)
                self.emitted_answer_text += vis_held
                out.append(self._make_chunk({"content": vis_held}))
        tail_ac = self.action_card_filter.flush()
        if tail_ac:
            if self._pending_leading_ws:
                tail_ac = self._pending_leading_ws + tail_ac
                self._pending_leading_ws = ""
            self.emitted_answer_chars += len(tail_ac)
            self.emitted_answer_text += tail_ac
            out.append(self._make_chunk({"content": tail_ac}))
        if not self.emitted_answer_text.strip():
            self._pending_leading_ws = ""
        reason = self.finish_reason or (
            "tool_calls" if self.pending_tool_calls else "stop"
        )
        if reason == "tool_calls" and not self.pending_tool_calls:
            reason = "stop"
        self.finish_reason = reason
        if not self.role_sent:
            out.append(self._make_chunk({"content": ""}, finish_reason=reason))
        else:
            out.append(self._make_chunk({}, finish_reason=reason))
        if self.report_usage:
            p_tok = (
                self.prompt_tokens
                if self.prompt_tokens > 0
                else max(
                    1,
                    _m_ve_gemini_common_store._robin_estimate_tokens(
                        f"{self.run.prompt_context}\n{self.run.query_text}"
                    ),
                )
            )
            cached_tok = min(max(0, int(self.cached_tokens or 0)), max(0, p_tok - 1))
            r_tok = (
                _m_ve_gemini_common_store._robin_estimate_tokens(
                    self.emitted_reasoning_text
                )
                if self.emitted_reasoning_text.strip()
                else 0
            )
            c_tok = self.estimated_completion_tokens()
            usage_payload: dict[str, Any] = {
                "prompt_tokens": p_tok,
                "completion_tokens": c_tok,
                "total_tokens": p_tok + c_tok,
                "prompt_tokens_details": {"cached_tokens": cached_tok},
            }
            if r_tok > 0:
                usage_payload["completion_tokens_details"] = {
                    "reasoning_tokens": min(r_tok, c_tok)
                }
            out.append(
                {
                    "id": self.completion_id,
                    "object": "chat.completion.chunk",
                    "created": self.created,
                    "model": self.model_id,
                    "choices": [],
                    "usage": usage_payload,
                }
            )
        return out

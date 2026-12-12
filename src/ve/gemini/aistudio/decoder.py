from __future__ import annotations

from typing import (
    Any,
)
import json
import uuid

from ve.gemini.aistudio.common import (
    _AIS_THOUGHT_SIG_STORE,
    _ais_decode_struct,
    _ais_sparse_json_normalize,
)
from ve.gemini.robin.tool_ledger import (
    GEMINI_ROBIN_DSH_BASH_MAX_TIMEOUT_MS,
    _dsh_coerce_bash_timeout_ms,
)


class _AisSparseStreamDecoder:
    """Incremental parser for MakerSuiteService/GenerateContent streaming JSON array responses."""

    def __init__(self, *, has_system: bool = False):
        self.has_system = has_system
        self._depth = 0
        self._in_string = False
        self._escaped = False
        self._frame_chars: list[str] = []
        self._raw_prefix: list[str] = []
        self._entered_frames_array = False
        self._root_first_done = False

        self.finished = False
        self.finish_code: int | None = None
        self.finish_reason: str = "stop"
        self.continuation_token: str = ""
        self.turn_token: str = ""
        self.last_thought_signature: str = ""
        self.tool_calls: list[dict[str, Any]] = []
        self.usage: dict[str, Any] | None = None
        self._output_missing = False
        self._raw_usage: dict[str, int] = {}

    def feed(self, chunk: str) -> list[dict[str, Any]]:
        events: list[dict[str, Any]] = []
        for ch in chunk:
            if len(self._raw_prefix) < 4096:
                self._raw_prefix.append(ch)
            if self._in_string:
                if self._depth >= 2 and not self._root_first_done:
                    self._frame_chars.append(ch)
                if self._escaped:
                    self._escaped = False
                elif ch == "\\":
                    self._escaped = True
                elif ch == '"':
                    self._in_string = False
                continue

            if ch == '"':
                self._in_string = True
                if self._depth >= 2 and not self._root_first_done:
                    self._frame_chars.append(ch)
                continue

            if ch == "[":
                self._depth += 1
                if self._depth == 2 and not self._root_first_done:
                    self._entered_frames_array = True
                    continue
                if self._depth >= 2 and not self._root_first_done:
                    self._frame_chars.append(ch)
                continue

            if ch == "]":
                if self._depth >= 3 and not self._root_first_done:
                    self._frame_chars.append(ch)
                elif self._depth == 2 and not self._root_first_done:
                    if self._frame_chars:
                        frame_str = "".join(self._frame_chars).strip()
                        self._frame_chars.clear()
                        if frame_str:
                            events.extend(self._decode_frame_str(frame_str))
                    self._root_first_done = True
                self._depth = max(0, self._depth - 1)
                continue

            if ch == "," and self._depth == 2 and not self._root_first_done:
                frame_str = "".join(self._frame_chars).strip()
                self._frame_chars.clear()
                if frame_str:
                    events.extend(self._decode_frame_str(frame_str))
                continue

            if self._depth >= 2 and not self._root_first_done:
                self._frame_chars.append(ch)

        return events

    def check_rpc_error_from_raw(self, full_raw: str) -> tuple[int, str] | None:
        txt = (full_raw or "".join(self._raw_prefix)).strip()
        if not txt:
            return None
        try:
            norm = _ais_sparse_json_normalize(txt)
            parsed = json.loads(norm)
            if isinstance(parsed, list):
                if (
                    len(parsed) >= 2
                    and parsed[0] is None
                    and isinstance(parsed[1], list)
                    and len(parsed[1]) >= 2
                ):
                    code = int(parsed[1][0] or 500)
                    msg = str(parsed[1][1] or "Upstream RPC error")
                    return code, msg
                if (
                    len(parsed) >= 2
                    and isinstance(parsed[0], int)
                    and isinstance(parsed[1], str)
                ):
                    return int(parsed[0]), str(parsed[1])
        except Exception:
            pass
        return None

    def _decode_frame_str(self, raw_frame: str) -> list[dict[str, Any]]:
        norm = _ais_sparse_json_normalize(raw_frame)
        frame = json.loads(norm)
        if not isinstance(frame, list):
            return []
        out: list[dict[str, Any]] = []

        # PromptFeedback block check (frame[0] is None and frame[1] is non-empty)
        candidates = frame[0] if len(frame) > 0 else None
        if (
            not candidates
            and len(frame) > 1
            and isinstance(frame[1], list)
            and frame[1]
        ):
            block_code = frame[1][0] if len(frame[1]) > 0 else "UNKNOWN"
            block_msg = (
                frame[1][2]
                if len(frame[1]) > 2 and frame[1][2]
                else f"Prompt blocked by safety filter (code={block_code})"
            )
            raise ValueError(f"AI Studio prompt blocked: {block_msg}")

        if (
            isinstance(candidates, list)
            and candidates
            and isinstance(candidates[0], list)
        ):
            cand = candidates[0]
            content = cand[0] if len(cand) > 0 and isinstance(cand[0], list) else None
            parts = (
                content[0]
                if isinstance(content, list)
                and len(content) > 0
                and isinstance(content[0], list)
                else []
            )
            for part in parts:
                if not isinstance(part, list):
                    continue
                is_thought = bool(len(part) > 12 and part[12])
                part_sig = (
                    str(part[14]).strip()
                    if len(part) > 14 and isinstance(part[14], str) and part[14]
                    else ""
                )
                if part_sig:
                    self.last_thought_signature = part_sig

                # Text / Thought part (part[1])
                if len(part) > 1 and part[1] is not None and str(part[1]) != "":
                    txt = str(part[1])
                    if is_thought:
                        out.append({"type": "reasoning", "text": txt})
                    else:
                        out.append({"type": "text", "text": txt})

                # Inline media part (part[2])
                if (
                    len(part) > 2
                    and isinstance(part[2], list)
                    and len(part[2]) >= 2
                    and part[2][1]
                    and not is_thought
                ):
                    mime = str(part[2][0] or "image/png")
                    b64 = str(part[2][1])
                    out.append(
                        {
                            "type": "text",
                            "text": f"\n![image](data:{mime};base64,{b64})\n",
                        }
                    )

                # Executable code (part[7])
                if (
                    len(part) > 7
                    and isinstance(part[7], list)
                    and len(part[7]) >= 2
                    and part[7][1]
                ):
                    code_str = str(part[7][1])
                    out.append(
                        {"type": "text", "text": f"\n```python\n{code_str}\n```\n"}
                    )

                # Code execution result (part[8])
                if (
                    len(part) > 8
                    and isinstance(part[8], list)
                    and len(part[8]) >= 2
                    and part[8][1]
                ):
                    res_str = str(part[8][1])
                    out.append({"type": "text", "text": f"\n```text\n{res_str}\n```\n"})

                # FunctionCall (part[10])
                if (
                    len(part) > 10
                    and isinstance(part[10], list)
                    and len(part[10]) >= 1
                    and part[10][0]
                ):
                    fn_arr = part[10]
                    fn_name = str(fn_arr[0])
                    raw_args_obj = (
                        _ais_decode_struct(fn_arr[1])
                        if len(fn_arr) > 1 and fn_arr[1] is not None
                        else {}
                    )
                    args_obj: dict[str, Any] = (
                        dict(raw_args_obj) if isinstance(raw_args_obj, dict) else {}
                    )
                    call_id = (
                        str(fn_arr[2]).strip()
                        if len(fn_arr) > 2 and fn_arr[2]
                        else f"call_{uuid.uuid4().hex[:24]}"
                    )
                    raw_args_json = json.dumps(
                        args_obj, ensure_ascii=False, separators=(",", ":")
                    )
                    # Coerce DSH `bash` / `job_output` timeout to <=10s so long commands
                    # automatically cut over (`moved to background job <jobId>`) instead of
                    # blocking the step synchronously.
                    if fn_name in ("bash", "run_command"):
                        args_obj["timeoutMs"] = _dsh_coerce_bash_timeout_ms(args_obj)
                    elif fn_name == "job_output":
                        raw_to = args_obj.get("timeout_ms") or args_obj.get("timeoutMs")
                        try:
                            parsed_to = (
                                int(float(raw_to)) if raw_to is not None else 10000
                            )
                        except (TypeError, ValueError):
                            parsed_to = 10000
                        args_obj.pop("timeoutMs", None)
                        args_obj["timeout_ms"] = min(
                            max(500, parsed_to), GEMINI_ROBIN_DSH_BASH_MAX_TIMEOUT_MS
                        )
                    args_json = json.dumps(
                        args_obj, ensure_ascii=False, separators=(",", ":")
                    )
                    tc_entry: dict[str, Any] = {
                        "index": len(self.tool_calls),
                        "id": call_id,
                        "type": "function",
                        "function": {
                            "name": fn_name,
                            "arguments": args_json,
                        },
                    }
                    if part_sig:
                        tc_entry["extra_content"] = {
                            "google": {"thought_signature": part_sig}
                        }
                        _AIS_THOUGHT_SIG_STORE.remember(
                            call_id, fn_name, raw_args_json, part_sig
                        )
                        if args_json != raw_args_json:
                            _AIS_THOUGHT_SIG_STORE.remember(
                                call_id, fn_name, args_json, part_sig
                            )
                    self.tool_calls.append(tc_entry)
                    out.append({"type": "tool_call", "tool_call": tc_entry})

                # Standalone thoughtSignature part (part[1] empty/None and part[14] non-empty)
                if (
                    part_sig
                    and (len(part) <= 1 or not part[1])
                    and not (len(part) > 10 and part[10])
                ):
                    for tc_item in self.tool_calls:
                        if "extra_content" not in tc_item:
                            tc_item["extra_content"] = {
                                "google": {"thought_signature": part_sig}
                            }
                            _AIS_THOUGHT_SIG_STORE.remember(
                                tc_item["id"],
                                tc_item["function"]["name"],
                                tc_item["function"]["arguments"],
                                part_sig,
                            )
                    out.append({"type": "thought_signature", "signature": part_sig})

            # Continuation token (candidate[8])
            if len(cand) > 8 and isinstance(cand[8], str) and cand[8]:
                self.continuation_token = cand[8]

            # Finish reason (candidate[1])
            if len(cand) > 1 and cand[1] is not None:
                self.finished = True
                fcode = int(cand[1])
                self.finish_code = fcode
                if fcode == 1:
                    self.finish_reason = "tool_calls" if self.tool_calls else "stop"
                elif fcode == 2:
                    self.finish_reason = "length"
                elif fcode in (3, 4, 7, 8, 9, 11, 14, 17, 19):
                    self.finish_reason = (
                        "tool_calls" if self.tool_calls else "content_filter"
                    )
                else:
                    self.finish_reason = "tool_calls" if self.tool_calls else "stop"

        # Usage metadata (frame[2])
        if len(frame) > 2 and isinstance(frame[2], list):
            u = frame[2]
            in_tok = u[0] if len(u) > 0 and isinstance(u[0], int) else None
            tot_tok = u[2] if len(u) > 2 and isinstance(u[2], int) else None
            if in_tok is not None and tot_tok is not None:
                out_tok = u[1] if len(u) > 1 and isinstance(u[1], int) else None
                cached_tok = u[3] if len(u) > 3 and isinstance(u[3], int) else 0
                tool_tok = u[7] if len(u) > 7 and isinstance(u[7], int) else 0
                reason_tok = u[9] if len(u) > 9 and isinstance(u[9], int) else 0
                if self.has_system:
                    in_tok = max(0, in_tok - 1)
                    tot_tok = max(0, tot_tok - 1)
                if out_tok is None:
                    out_tok = max(0, tot_tok - in_tok - tool_tok - reason_tok)
                prompt_tok = in_tok + tool_tok
                comp_tok = out_tok + reason_tok
                self.usage = {
                    "prompt_tokens": prompt_tok,
                    "completion_tokens": comp_tok,
                    "total_tokens": tot_tok,
                    "prompt_tokens_details": {"cached_tokens": cached_tok},
                    "completion_tokens_details": {"reasoning_tokens": reason_tok},
                }

        # Turn token (frame[7])
        if len(frame) > 7 and isinstance(frame[7], str) and frame[7]:
            self.turn_token = frame[7]

        return out

from __future__ import annotations
import ve.local_llm.worker as _m_ve_local_llm_worker

from typing import (
    Annotated,
    List,
)
from mcp.server.fastmcp import FastMCP
from pydantic import Field
import json
import os
import time

from ve.audio.edge_tts_engine import (
    _cancel_tts_hud_hide,
    clean_text_for_tts,
    filter_streaming_tts_reasoning,
    speak_local_async,
    speak_local_sync_and_wait,
)
from ve.audio.state_machine import (
    cancel_manager,
    reset_question_recording_state,
    tts_merge_buffer,
)
from ve.audio.whisper import transcribe_file_sync
from ve.core.config import (
    MCP_PORT,
    SERVER_SHUTTING_DOWN,
    TTS_TEXT_QUEUE,
    _app_log,
    _dictation_log,
    _llm_log,
    _tts_log,
)
from ve.local_llm.worker import (
    _generate_llm_text_via_worker,
    correct_text_sync,
)
from ve.protocol.model_parser import strip_llm_artifacts
from ve.speech.dictation import transcribe_question_with_apple_speech
from ve.speech.hud import hud

mcp = FastMCP("STT/TTS MCP Server", host="127.0.0.1", port=MCP_PORT)


@mcp.tool()
def ask_user_dictation(
    questions: Annotated[
        List[str], Field(default=..., description="Questions to display")
    ],
    read_questions: Annotated[
        bool, Field(default=True, description="TTS reads each question first")
    ] = True,
) -> str:
    """
    Voice dictation with HUD. TTS reads question, then auto-records.
    Enter=stop, ESC=skip, 2xESC=cancel ALL remaining.
    """
    if SERVER_SHUTTING_DOWN.is_set():
        return "Server is shutting down"

    if not questions:
        return "No questions provided"

    reset_question_recording_state()

    _dictation_log.debug(f"Dictation: {len(questions)} questions")
    answers = []
    cancel_flag = {"cancel_all": False}

    # 🔧 重置取消管理器状态
    cancel_manager.reset()

    # Avoid stale async TTS blocking question reading.
    # This tool owns the current question/answer interaction, so queued background
    # speech should not run before the questions.
    tts_merge_buffer.clear()
    cancel_manager.clear_queue(TTS_TEXT_QUEUE)
    cancel_manager.kill_all_ffmpeg()

    try:
        for i, question in enumerate(questions):
            # 🔧 在每轮循环开始前检查取消状态
            if cancel_manager.is_cancel_requested():
                _dictation_log.debug("🛑 检测到取消请求，停止所有问题")
                cancel_flag["cancel_all"] = True

            if cancel_flag["cancel_all"]:
                # 消费取消请求
                cancel_manager.consume_cancel()
                answers.append(f"**{question}**\n[CANCELLED]\n")
                # 标记后续所有问题为已取消
                for remaining_q in questions[i + 1 :]:
                    answers.append(f"**{remaining_q}**\n[CANCELLED]\n")
                _dictation_log.debug("所有剩余问题已标记为取消")
                break

            hud.show("reading", f"Question {i + 1}/{len(questions)}", question)

            if read_questions:
                if not speak_local_sync_and_wait(question):
                    _dictation_log.warning(
                        "TTS queue item did not finish "
                        "within the expected time for Q%d",
                        i + 1,
                    )

            # 再次检查取消状态（TTS 播放期间可能触发取消）
            if cancel_manager.is_cancel_requested():
                cancel_flag["cancel_all"] = True

            if cancel_flag["cancel_all"]:
                cancel_manager.consume_cancel()
                answers.append(f"**{question}**\n[CANCELLED]\n")
                for remaining_q in questions[i + 1 :]:
                    answers.append(f"**{remaining_q}**\n[CANCELLED]\n")
                break

            # Question TTS schedules a delayed HUD hide. Cancel it before
            # transferring HUD ownership to the recording phase; otherwise the
            # timer hides the recording HUD about 1.2 seconds after TTS ends.
            _cancel_tts_hud_hide()

            # Preserve the original recording HUD exactly; only the ASR
            # backend changes from PCM+Whisper to Apple Speech.
            hud.show(
                "recording",
                f"Question {i + 1}/{len(questions)}",
                question,
            )
            recognition_status, raw = transcribe_question_with_apple_speech()

            if recognition_status == "cancelled":
                cancel_flag["cancel_all"] = True
                cancel_manager.consume_cancel()
                answers.append(f"**{question}**\n[CANCELLED]\n")
                for remaining_q in questions[i + 1 :]:
                    answers.append(f"**{remaining_q}**\n[CANCELLED]\n")
                break

            if recognition_status == "skipped":
                answers.append(f"**{question}**\n[SKIPPED]\n")
                continue

            if recognition_status == "no_speech" or not raw:
                hud.show(
                    "dictation_nospeech",
                    f"Question {i + 1}/{len(questions)}",
                    question,
                )
                time.sleep(0.8)
                answers.append(f"**{question}**\n[NO SPEECH]\n")
                continue

            hud.show("correcting", f"Question {i + 1}/{len(questions)}", question)
            corrected = strip_llm_artifacts(
                correct_text_sync(raw, question), remove_reasoning=True
            )

            hud.show("answer", f"Question {i + 1}/{len(questions)}", corrected[:100])
            time.sleep(1.5)
            answers.append(f"**{question}**\n{corrected}\n")

    finally:
        reset_question_recording_state()
        cancel_manager.reset()
        hud.hide_visual_only()

    return "\n".join(answers)


@mcp.tool()
def transcribe_file(
    file_path: Annotated[
        str, Field(default=..., description="Absolute path to audio/video file")
    ],
    format: Annotated[
        str, Field(default="text", description="text, json, srt, verbose_json")
    ] = "text",
    speakers: Annotated[
        bool, Field(default=False, description="Include speaker labels")
    ] = False,
) -> str:
    """Transcribe an audio or video file."""
    if SERVER_SHUTTING_DOWN.is_set():
        return "Server is shutting down"

    if not file_path or not os.path.exists(file_path):
        return f"Error: File not found: {file_path}"

    try:
        result = transcribe_file_sync(file_path)
    except RuntimeError as e:
        return f"Error: {e}"
    except Exception as e:
        return f"Error transcribing file: {e}"

    if format == "verbose_json":
        return json.dumps(result, ensure_ascii=False, indent=2)
    elif format == "json":
        return json.dumps(
            {"language": result["language"], "segments": result["segments"]},
            ensure_ascii=False,
            indent=2,
        )
    elif format == "srt":
        lines = []
        for i, seg in enumerate(result["segments"], 1):
            s, e = seg["start"], seg["end"]
            lines.append(
                f"{i}\n"
                f"{int(s // 3600):02d}:{int((s % 3600) // 60):02d}:{int(s % 60):02d},{int((s % 1) * 1000):03d} --> "
                f"{int(e // 3600):02d}:{int((e % 3600) // 60):02d}:{int(e % 60):02d},{int((e % 1) * 1000):03d}\n"
                f"{seg['text']}\n"
            )
        return "\n".join(lines)
    elif speakers:
        return "\n".join(f"[Speaker] {s['text']}" for s in result["segments"])
    else:
        return result["text"]


@mcp.tool()
def speak(
    text: Annotated[str, Field(default=..., description="Text to speak aloud")],
    clean_text: Annotated[
        bool, Field(default=False, description="Use LLM to clean text before speaking")
    ] = False,
    voice: Annotated[str, Field(default="zh", description="Voice alias")] = "zh",
    speed: Annotated[
        float, Field(default=1.0, ge=0.25, le=4.0, description="Speech playback speed")
    ] = 1.0,
) -> str:
    """
    Speak text using Edge-TTS natively. Double-tap ESC to stop speaking.
    Uses intelligent merging to combine rapid successive requests.
    """
    if SERVER_SHUTTING_DOWN.is_set():
        return "Server is shutting down"

    if not text or not text.strip():
        return "Error: No text provided"

    # Cheap deterministic cleanup.
    text = filter_streaming_tts_reasoning(text)

    if not text:
        _tts_log.debug(
            "TTS chunk skipped because it contained only reasoning/artifacts"
        )
        return "Skipped reasoning-only TTS chunk"

    _app_log.debug(
        "Speaking (%s): %s...",
        "cleaned" if clean_text else "sanitized",
        text[:100],
    )

    if clean_text:
        try:
            cleaned_text = _generate_llm_text_via_worker(
                messages=[
                    {
                        "role": "system",
                        "content": (
                            "You are a text cleaner for TTS reading. Your ONLY job is to prepare text for speech synthesis.\n"
                            "CRITICAL RULES:\n"
                            "1. PRESERVE the original language. NEVER translate.\n"
                            "2. Remove all markdown formatting (**, *, `, ```, ##, etc.)\n"
                            "3. Remove all emoji and emoticons\n"
                            "4. Remove URLs and links\n"
                            "5. Remove code blocks and inline code\n"
                            "6. Remove HTML tags\n"
                            "7. Add appropriate punctuation for natural reading\n"
                            "8. Output ONLY the cleaned text, no explanations."
                        ),
                    },
                    {
                        "role": "user",
                        "content": f"Original text: {text}\n\nCleaned text:",
                    },
                ],
                max_tokens=1000,
                temperature=0.1,
            )

            if cleaned_text is not None:
                text = cleaned_text
            text = clean_text_for_tts(text)

        except Exception as e:
            _llm_log.warning(f"LLM clean failed; using sanitized text: {e}")

    if not text or not text.strip():
        return "Skipped empty TTS text after cleaning"

    speak_local_async(text, voice=voice, speed=speed)
    return f"Speaking (queued): {text[:100]}..."


@mcp.tool()
def embed_texts(texts: List[str]) -> str:

    if SERVER_SHUTTING_DOWN.is_set():
        return "Server is shutting down"

    vectors = _m_ve_local_llm_worker._submit_embed_job(texts)
    if vectors is None:
        return "Embedding failed"

    return json.dumps(
        {"embeddings": vectors},
        ensure_ascii=False,
    )


@mcp.tool()
def rerank_documents(query: str, documents: List[str]) -> str:

    if SERVER_SHUTTING_DOWN.is_set():
        return "Server is shutting down"

    payload = _m_ve_local_llm_worker._submit_rerank_job(
        query,
        documents,
    )

    if payload is None:
        return "Rerank failed"

    scores = payload["scores"]
    score_method = payload["score_method"]

    results = [
        {
            "index": index,
            "score": float(score),
            "document": documents[index],
        }
        for index, score in enumerate(scores)
    ]

    results.sort(
        key=lambda item: item["score"],
        reverse=True,
    )

    return json.dumps(
        {
            "score_method": score_method,
            "results": results,
        },
        ensure_ascii=False,
        indent=2,
    )

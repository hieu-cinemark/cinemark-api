"""Tác vụ Trợ lý chat hỏi chung: chuẩn bị lịch sử hội thoại, lọc khối suy luận và gọi LLM qua runtime."""

from __future__ import annotations

import re
from collections.abc import AsyncIterator, Mapping, Sequence

from app.ai.language import pick_text, with_answer_language
from app.ai.prompts.assistant_chat import ASSISTANT_CHAT_FALLBACK_ANSWERS, ASSISTANT_CHAT_SYSTEM_PROMPT
from app.ai.runtime import stream_llm_chat

_CLOSED_THINK_RE = re.compile(r"<think>[\s\S]*?</think>", re.IGNORECASE)
_OPEN_THINK_RE = re.compile(r"<think>[\s\S]*$", re.IGNORECASE)

# Đang thử 3500 (cũ 1500) trong lúc xây agentic AI; chốt lại giá trị khi xong.
ASSISTANT_MAX_TOKENS = 3500
ASSISTANT_TEMPERATURE = 0.4
MAX_HISTORY_TURNS = 12

# Tên task trong runtime AI. Trợ lý tôn trọng công tắc AI chung (Admin › AI): tắt hoặc hết hạn mức thì dừng.
ASSISTANT_TASK_NAME = "assistant_chat"


def strip_thinking(raw: str) -> str:
    """Bỏ các khối `<think>...</think>` hoặc thẻ `<think>` chưa đóng ở cuối chuỗi đang stream.

    Args:
        raw: Giá trị thô từ nguồn dữ liệu.
    """
    without_closed = _CLOSED_THINK_RE.sub("", raw or "")
    without_open = _OPEN_THINK_RE.sub("", without_closed)

    return without_open.lstrip()


def _visible_stream_text(raw: str) -> str:
    """Giữ lại tiền tố thẻ suy luận có thể bị chia giữa hai lần nhận dữ liệu.

    Args:
        raw: Giá trị thô từ nguồn dữ liệu.
    """
    visible = strip_thinking(raw)
    tag_start = visible.rfind("<")

    if tag_start >= 0 and "<think>".startswith(visible[tag_start:].lower()):
        return visible[:tag_start]

    return visible


def build_history_messages(turns: Sequence[Mapping[str, str]]) -> list[dict[str, str]]:
    """Chuyển danh sách lượt hỏi đáp trước thành mảng messages chuẩn OpenAI (user / assistant)."""
    messages: list[dict[str, str]] = []

    for turn in list(turns)[-MAX_HISTORY_TURNS:]:
        question = str(turn.get("question") or "").strip()
        answer = str(turn.get("answer") or "").strip()

        if question and answer:
            messages.append({"role": "user", "content": question})
            messages.append({"role": "assistant", "content": answer})

    return messages


async def open_assistant_stream(
    question: str,
    history: Sequence[Mapping[str, str]] = (),
    lang: str = "vi",
) -> tuple[str, AsyncIterator[tuple[str, str]]]:
    """Mở phiên stream trả lời cho Trợ lý chat.

    Kiểm tra cấu hình provider trong `cinemark-config-db` ngay khi gọi hàm để ném lỗi trước khi mở HTTP stream.
    `lang` ("vi"/"en") là ngôn ngữ câu trả lời, được dặn trong user prompt.
    Bộ phát trả lần lượt các cặp `("delta", phần_chữ_mới)`, `("replace", toàn_bộ_chữ)` và kết thúc bằng `("done", câu_cuối)`.
    """
    history_messages = build_history_messages(history)
    model_name, raw_stream = await stream_llm_chat(
        task=ASSISTANT_TASK_NAME,
        system_prompt=ASSISTANT_CHAT_SYSTEM_PROMPT,
        user_prompt=with_answer_language(question, lang),
        history=history_messages,
        max_tokens=ASSISTANT_MAX_TOKENS,
        temperature=ASSISTANT_TEMPERATURE,
    )

    async def iterator() -> AsyncIterator[tuple[str, str]]:
        """Phát phần trả lời nhìn thấy và đánh dấu khi đã có câu trả lời cuối."""
        raw_buffer = ""
        sent = ""
        async for chunk in raw_stream:
            raw_buffer += chunk
            visible = _visible_stream_text(raw_buffer)
            if not visible or visible == sent:
                continue
            if visible.startswith(sent):
                yield ("delta", visible[len(sent) :])
            else:
                yield ("replace", visible)
            sent = visible
        final_answer = strip_thinking(raw_buffer).strip() or pick_text(ASSISTANT_CHAT_FALLBACK_ANSWERS, lang)
        yield ("done", final_answer)

    return model_name, iterator()


async def ask_assistant_chat(
    question: str,
    history: Sequence[Mapping[str, str]] = (),
    lang: str = "vi",
) -> dict[str, str]:
    """Hỏi Trợ lý chat chế độ trả một lần JSON `{answer, model}`."""
    model_name, events = await open_assistant_stream(question, history, lang)
    final_answer = pick_text(ASSISTANT_CHAT_FALLBACK_ANSWERS, lang)
    async for event_name, text in events:
        if event_name == "done":
            final_answer = text

    return {
        "answer": final_answer,
        "model": model_name,
    }

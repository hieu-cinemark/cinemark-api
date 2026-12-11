"""Ngôn ngữ câu trả lời của các AI tương tác (Trợ lý chat, agent dashboard, hỏi đáp bình luận).

Prompt gửi LLM luôn viết bằng tiếng Việt; chỉ chỉ dẫn ngôn ngữ trả lời thay đổi theo `lang` của request. Chỉ dẫn được chèn vào
USER prompt (không vào system prompt) vì system prompt có thể bị bản tuỳ chỉnh trong DB ghi đè.
"""

from __future__ import annotations

from typing import Literal

AnswerLang = Literal["vi", "en"]
DEFAULT_ANSWER_LANG: AnswerLang = "vi"

ANSWER_LANGUAGE_INSTRUCTIONS: dict[str, str] = {
    "vi": "Trả lời bằng tiếng Việt.",
    "en": "Trả lời bằng tiếng Anh (English).",
}


def answer_language_instruction(lang: str | None) -> str:
    """Câu tiếng Việt dặn model ngôn ngữ trả lời; `lang` lạ hoặc rỗng thì dùng tiếng Việt."""

    if lang in ANSWER_LANGUAGE_INSTRUCTIONS:
        return ANSWER_LANGUAGE_INSTRUCTIONS[str(lang)]

    return ANSWER_LANGUAGE_INSTRUCTIONS[DEFAULT_ANSWER_LANG]


def with_answer_language(user_prompt: str, lang: str | None) -> str:
    """Nối chỉ dẫn ngôn ngữ trả lời vào cuối user prompt."""

    return f"{user_prompt}\n\n{answer_language_instruction(lang)}"


def pick_text(texts: dict[str, str], lang: str | None) -> str:
    """Chọn câu theo ngôn ngữ trong dict {"vi": ..., "en": ...}; không có thì lấy bản tiếng Việt."""

    if lang in texts:
        return texts[str(lang)]

    return texts[DEFAULT_ANSWER_LANG]

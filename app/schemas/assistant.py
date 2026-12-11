"""Schema API Trợ lý chat (`POST /assistant/chat`)."""

from __future__ import annotations

from pydantic import BaseModel, Field

from app.ai.language import AnswerLang


class AssistantChatTurn(BaseModel):
    """Một lượt hội thoại trước (câu hỏi của người dùng và câu trả lời của trợ lý)."""

    question: str = Field(min_length=1, max_length=4000)
    answer: str = Field(min_length=1, max_length=8000)


class AssistantChatRequest(BaseModel):
    """Body request của `POST /assistant/chat`."""

    question: str = Field(default="", max_length=12000)
    history: list[AssistantChatTurn] = Field(default_factory=list, max_length=12)
    stream: bool = False
    # Ngôn ngữ câu trả lời của trợ lý ("vi" mặc định); prompt vẫn tiếng Việt, chỉ chỉ dẫn ngôn ngữ trả lời đổi theo.
    lang: AnswerLang = "vi"

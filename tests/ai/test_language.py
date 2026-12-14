"""Ngôn ngữ câu trả lời của AI tương tác: chỉ dẫn nằm trong USER prompt, câu mặc định có bản vi + en."""

from __future__ import annotations

import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from pydantic import ValidationError

from app.ai.graphs.agentic import DashboardAgentRequest
from app.ai.language import answer_language_instruction, pick_text, with_answer_language
from app.ai.prompts.assistant_chat import ASSISTANT_CHAT_FALLBACK_ANSWERS, ASSISTANT_CHAT_SYSTEM_PROMPT
from app.ai.prompts.comments.ask_comments import ASK_COMMENTS_SYSTEM_PROMPT
from app.ai.tasks import assistant_chat
from app.ai.tasks.comments import ask_comments as ask_task
from app.schemas.assistant import AssistantChatRequest
from app.schemas.scraper import AskCommentsRequest


def test_instruction_per_language():
    assert answer_language_instruction("vi") == "Trả lời bằng tiếng Việt."
    assert answer_language_instruction("en") == "Trả lời bằng tiếng Anh (English)."
    assert answer_language_instruction("fr") == "Trả lời bằng tiếng Việt."
    assert answer_language_instruction(None) == "Trả lời bằng tiếng Việt."
    assert with_answer_language("Hỏi", "en") == "Hỏi\n\nTrả lời bằng tiếng Anh (English)."


def test_pick_text_falls_back_to_vietnamese():
    assert pick_text({"vi": "a", "en": "b"}, "en") == "b"
    assert pick_text({"vi": "a", "en": "b"}, "xx") == "a"


def test_system_prompts_no_longer_force_language():
    assert "tiếng Việt" not in ASK_COMMENTS_SYSTEM_PROMPT.split("QUY TẮC:")[1]
    assert "Tiếng Việt đơn giản" not in ASSISTANT_CHAT_SYSTEM_PROMPT


def test_requests_accept_only_vi_or_en():
    assert AssistantChatRequest(question="x").lang == "vi"
    assert AssistantChatRequest(question="x", lang="en").lang == "en"
    assert AskCommentsRequest(movie_id="m", question="abc", lang="en").lang == "en"

    with pytest.raises(ValidationError):
        AssistantChatRequest(question="x", lang="fr")

    with pytest.raises(ValidationError):
        AskCommentsRequest(movie_id="m", question="abc", lang="fr")


def test_dashboard_agent_request_has_lang():
    base = {"question": "q", "instructions": "i", "evidence": {"social_metrics": {}}}

    assert DashboardAgentRequest(**base).lang == "vi"
    assert DashboardAgentRequest(**base, lang="en").lang == "en"

    with pytest.raises(ValidationError):
        DashboardAgentRequest(**base, lang="fr")


@pytest.mark.parametrize("lang", ["vi", "en"])
def test_assistant_chat_prompt_and_fallback_follow_lang(monkeypatch, lang):
    async def empty_stream():
        if False:
            yield ""

    stream = AsyncMock(return_value=("model-x", empty_stream()))
    monkeypatch.setattr(assistant_chat, "stream_llm_chat", stream)

    result = asyncio.run(assistant_chat.ask_assistant_chat("Câu hỏi", [], lang))

    assert stream.await_args.kwargs["user_prompt"] == f"Câu hỏi\n\n{answer_language_instruction(lang)}"
    assert result["answer"] == ASSISTANT_CHAT_FALLBACK_ANSWERS[lang]
    assert stream.await_args.kwargs["system_prompt"] == ASSISTANT_CHAT_SYSTEM_PROMPT


@pytest.mark.parametrize("lang", ["vi", "en"])
def test_ask_comments_prompt_follows_lang(lang):
    prompt = ask_task.build_user_prompt("Khán giả nghĩ gì?", "[1] hay quá", lang)

    assert prompt.endswith(answer_language_instruction(lang))


def test_ask_comments_no_data_follows_lang(monkeypatch):
    retriever = SimpleNamespace(retrieve=AsyncMock(return_value=[]))
    monkeypatch.setattr(ask_task, "get_retriever", AsyncMock(return_value=retriever))
    monkeypatch.setattr(ask_task, "chat_ai_is_enabled", AsyncMock(return_value=True))

    vi = asyncio.run(ask_task.ask_comments("câu hỏi", movie_id="m1", lang="vi"))
    en = asyncio.run(ask_task.ask_comments("câu hỏi", movie_id="m1", lang="en"))

    assert vi["answer"] == ask_task.NO_DATA_BY_LANG["vi"]
    assert en["answer"] == ask_task.NO_DATA_BY_LANG["en"]
    assert vi["answer"] != en["answer"]

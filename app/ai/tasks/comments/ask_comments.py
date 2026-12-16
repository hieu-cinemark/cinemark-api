"""Hỏi đáp trên bình luận của một phim (route POST /rag/ask-comments): lấy bình luận gần câu hỏi nhất bằng embedding
(app/ai/retrieval/), dựng ngữ cảnh rồi gọi LLM. Đầu file là các hàm thuần (dễ test), cuối file là `ask_comments`."""

from __future__ import annotations

import re
from collections.abc import Sequence
from typing import Any

from app.ai.language import pick_text, with_answer_language
from app.ai.prompts.comments.ask_comments import ASK_COMMENTS_SYSTEM_PROMPT
from app.ai.retrieval.base import ScoredDocument, build_context
from app.ai.retrieval.factory import get_retriever
from app.ai.runtime import call_llm, chat_ai_is_enabled
from app.core.logging import get_logger

# Câu trả lời khi không truy hồi được bình luận nào, theo ngôn ngữ người dùng (NO_DATA là bản tiếng Việt).
NO_DATA_BY_LANG = {
    "vi": "Chưa đủ dữ liệu để trả lời: không tìm thấy bình luận liên quan.",
    "en": "Not enough data to answer: no relevant comments were found.",
}
NO_DATA = NO_DATA_BY_LANG["vi"]
_CITATION = re.compile(r"\[(\d+)\]")


def fit_sources(results: Sequence[ScoredDocument], max_chars: int) -> list[ScoredDocument]:
    """Giữ các nguồn đầu vừa max_chars, tính đúng như build_context, để số [i] trong prompt khớp danh sách nguồn trả về UI."""
    kept, used = [], 0

    for index, item in enumerate(results, start=1):
        size = len(f"[{index}] {item.document.text.strip()}")

        if used + size > max_chars:
            break
        kept.append(item)
        used += size

    return kept


def build_user_prompt(question: str, context: str, lang: str = "vi") -> str:
    """Dựng `user_prompt`."""
    prompt = f"CÂU HỎI: {question.strip()}\n\nBÌNH LUẬN:\n{context}\n\nTrả lời đúng quy tắc, kèm số nguồn."

    return with_answer_language(prompt, lang)


def cited_sources(answer: str, source_count: int) -> list[int]:
    """Ghép mã dẫn chứng trong câu trả lời với các bình luận nguồn."""
    seen: list[int] = []

    for match in _CITATION.finditer(answer):
        number = int(match.group(1))

        if 1 <= number <= source_count and number not in seen:
            seen.append(number)

    return seen


def strip_invalid_citations(answer: str, source_count: int) -> str:
    """Bỏ các [k] ngoài 1..source_count (model bịa số nguồn)."""

    return _CITATION.sub(lambda m: m.group(0) if 1 <= int(m.group(1)) <= source_count else "", answer).strip()


logger = get_logger(__name__)
MIN_SCORE = 0.0  # chỉnh sau khi đo trên dữ liệu thật
CONTEXT_CHARS = 6000
# Câu trả lời tối đa 8 câu (~300 token), phần còn lại là chỗ cho model suy nghĩ: 700 từng làm câu trả lời bị cắt/rỗng.
ANSWER_MAX_TOKENS = 2000


async def ask_comments(
    question: str,
    *,
    movie_id: str,
    platform: str | None = None,
    sentiment: str | None = None,
    limit: int = 8,
    lang: str = "vi",
) -> dict[str, Any]:
    """Truy hồi bình luận gần câu hỏi nhất của phim rồi nhờ LLM trả lời có dẫn nguồn [i]. Trả {"answer", "sources"};
    `lang` ("vi"/"en") là ngôn ngữ câu trả lời (chỉ dẫn nằm trong user prompt, câu "không có dữ liệu" cũng theo lang)."""
    # Hỏi đáp bình luận thuộc công tắc chatbot: tắt thì dừng luôn, không truy hồi dữ liệu.
    if not await chat_ai_is_enabled():
        raise RuntimeError("ai_temporarily_disabled")

    filters = {k: v for k, v in {"movie_id": movie_id, "platform": platform, "sentiment": sentiment}.items() if v}
    retriever = await get_retriever()
    found = [r for r in await retriever.retrieve(question, limit=limit, filters=filters) if r.score >= MIN_SCORE]
    sources = fit_sources(found, CONTEXT_CHARS)

    if not sources:
        return {"answer": pick_text(NO_DATA_BY_LANG, lang), "sources": []}
    raw = await call_llm(
        task="ask_comments",
        system_prompt=ASK_COMMENTS_SYSTEM_PROMPT,
        user_prompt=build_user_prompt(question, build_context(sources, max_chars=CONTEXT_CHARS), lang),
        max_tokens=ANSWER_MAX_TOKENS,
        temperature=0.2,
    )
    answer = strip_invalid_citations((raw or "").strip(), len(sources))

    if not answer:
        logger.warning("rag_empty_answer", movie_id=movie_id, sources=len(sources), raw_chars=len(raw or ""))
        raise RuntimeError("The AI model returned an empty answer")
    logger.info("rag_answered", movie_id=movie_id, sources=len(sources), cited=len(cited_sources(answer, len(sources))))

    return {
        "answer": answer,
        "sources": [
            {
                "index": i,
                "id": s.document.id,
                "text": s.document.text,
                "score": round(s.score, 4),
                "platform": s.document.metadata.get("platform"),
                "sentiment": s.document.metadata.get("sentiment"),
            }
            for i, s in enumerate(sources, start=1)
        ],
    }

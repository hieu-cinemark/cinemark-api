# app/api/routes/rag.py
from __future__ import annotations

from typing import Any

from fastapi import APIRouter

from app.ai.tasks.comments.ask_comments import ask_comments
from app.core.errors import UpstreamError
from app.core.logging import get_logger
from app.schemas.scraper import AskCommentsRequest

logger = get_logger(__name__)
router = APIRouter(prefix="/rag", tags=["rag"])


@router.post("/ask-comments")
async def ask_comments_route(body: AskCommentsRequest) -> dict[str, Any]:
    """Trả câu trả lời kèm dẫn chứng từ kho bình luận.

    Args:
        body: Nội dung yêu cầu.
    """
    try:
        return await ask_comments(
            body.question,
            movie_id=body.movie_id,
            platform=body.platform,
            sentiment=body.sentiment,
            limit=body.limit,
            lang=body.lang,
        )
    except RuntimeError as exc:  # call_llm: AI tắt/cấu hình sai/provider lỗi
        raise UpstreamError(
            f"AI could not answer: {exc}", error_code="ai_answer_failed", params={"detail": str(exc)}
        ) from exc
    except Exception as exc:
        logger.warning("rag_vector_store_failed", error=exc)
        raise UpstreamError("Vector store unavailable", error_code="vector_store_unavailable") from exc

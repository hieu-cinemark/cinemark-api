"""Đánh giá độ liên quan của phụ đề khi lọc bài viết."""

from typing import Any

from app.repositories.d1.posts.transcripts import transcript_text
from app.services.relevance.relevance_rules import has_film_context

# Đoạn đầu đủ cho lọc liên quan: video về phim nói tên phim sớm; video dài (truyện audio) dễ lẫn chữ "phim" ở đâu đó.
CONTEXT_CHARS = 3000


def transcript_has_film_context(draft: dict[str, Any], movie: dict[str, Any] | None) -> bool:
    """Đoạn đầu transcript của bài có tín hiệu gắn đúng phim (relevance_rules.has_film_context)."""

    text = transcript_text(draft.get("transcript"))

    return bool(text) and has_film_context(text[:CONTEXT_CHARS], movie)

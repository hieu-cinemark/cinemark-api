"""Bảng quyết định của AI khám phá nguồn cào (hashtag_ai_decisions): ghi quyết định, danh sách phim/từ khoá đang bật. Dùng chung cho khám phá câu truy vấn (query_discovery).

Tách từ hashtag_discovery.py khi bỏ phần AI duyệt hashtag TikTok (17/11/2026).
"""

from __future__ import annotations

from datetime import UTC, datetime
from typing import Any

from sqlalchemy import select

from app.core.logging import get_logger
from app.repositories.d1.sql import d1_insert_many
from app.repositories.d1.tables import hashtag_ai_decisions as decisions_table
from app.repositories.d1.tables import keywords, movies

logger = get_logger(__name__)


RECHECK_REJECTED_DAYS = 14

# Thông tin phim đưa vào prompt.
ALL_KEYWORDS = select(*(keywords.c[name] for name in ("id", "movie_id", "platform", "keyword", "enabled")))

# Phim đang bật kèm thông tin đưa vào prompt.
ENABLED_MOVIES = select(
    *(
        movies.c[name]
        for name in ("id", "title", "slug", "director", "cast", "distributor", "released_at", "description")
    )
).where(movies.c.enabled == 1)


async def record_decision(
    movie_id: str, cand: dict[str, Any], verdict: dict[str, Any] | None, status: str, keyword_id: str | None
) -> None:
    """Ghi nhận `decision`."""
    verdict = verdict or {}
    await d1_insert_many(
        decisions_table,
        [
            {
                "movie_id": movie_id,
                "tag": cand["tag"],
                "display": cand["display"],
                "source": cand["source"],
                "seen": cand.get("seen", 0),
                "verdict": verdict.get("verdict"),
                "confidence": verdict.get("confidence"),
                "reason": (verdict.get("reason") or "")[:300] or None,
                "status": status,
                "keyword_id": keyword_id,
                "decided_at": datetime.now(tz=UTC).isoformat(),
                "parent_keyword_id": cand.get("parent_keyword_id"),
                "depth": int(cand.get("depth") or 0),
            }
        ],
        conflict=["movie_id", "tag"],
    )

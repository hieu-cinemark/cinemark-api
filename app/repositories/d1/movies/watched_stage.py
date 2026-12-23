"""Mốc "có thể đã xem phim" bằng SQL - bản SQL của app.ai.domain.aspects.watched_from / clamp_stage.

Bình luận/bài đăng trước mốc không thể là của người đã xem phim: 'da_xem' -> 'khac'. Mốc (chuỗi UTC so được với
posted_at 'YYYY-MM-DDTHH:MM:SS+00:00') = 00:00 giờ VN của ngày chiếu sớm (movie_measure_settings.premiere_date, bỏ qua khi
rỗng), không có thì released_at - WATCHED_EARLY_DAYS ngày; phim không có ngày nào -> NULL (không cho 'da_xem'). Cùng ngưỡng
watchedThresholdSql của cinemark (apps/api/src/services/rollup/commentDaily.ts).
"""

from __future__ import annotations

from app.ai.domain.aspects import WATCHED_EARLY_DAYS
from app.core.time import VN_MINUS_HOURS


def watched_from_sql(movie_alias: str = "m", settings_alias: str = "s") -> str:
    """Biểu thức SQL mốc UTC của phim (movies alias + movie_measure_settings alias LEFT JOIN); NULL khi không có ngày.
    Ngày-1 T17:00:00 = 00:00 giờ VN."""

    return (
        "strftime('%Y-%m-%dT%H:%M:%S', COALESCE("
        f"substr(NULLIF({settings_alias}.premiere_date, ''), 1, 10), date({movie_alias}.released_at, '-{WATCHED_EARLY_DAYS} days')"
        f"), '{VN_MINUS_HOURS}')"
    )


def clamped_stage_sql(stage: str, posted_at: str, movie_alias: str = "m", settings_alias: str = "s") -> str:
    """CASE kẹp stage: 'da_xem' đăng trước mốc (hoặc phim không có mốc) -> 'khac'. posted_at NULL -> giữ nguyên."""
    start = watched_from_sql(movie_alias, settings_alias)

    return (
        f"CASE WHEN {stage} = 'da_xem' AND {posted_at} IS NOT NULL AND ({start} IS NULL OR {posted_at} < {start}) "
        f"THEN 'khac' ELSE {stage} END"
    )

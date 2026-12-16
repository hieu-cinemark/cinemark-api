"""Bản chụp hằng ngày quy mô hashtag TikTok (tổng video / lượt xem do TikTok báo) trong D1 dùng chung với Cinemark Worker.

Producer là cinemark-api (job hằng ngày, app/services/hashtags/tiktok_hashtag_stats.py); Worker đọc để vẽ thẻ "Quy mô TikTok" và biểu
đồ tăng trưởng ở Social Topic. Mỗi (ngày, từ khoá) một dòng; chạy lại trong ngày thì ghi đè."""

from sqlalchemy import func, select
from sqlalchemy.dialects.sqlite import insert

from app.repositories.d1.sql import d1_exec
from app.repositories.d1.tables import tiktok_hashtag_stats as hashtag_stats


async def upsert_snapshot(
    *,
    day: str,
    keyword_id: str,
    movie_id: str,
    hashtag: str,
    hashtag_id: str | None,
    video_count: int,
    view_count: int,
    captured_at: str,
) -> None:
    """Thêm mới hoặc cập nhật `snapshot`."""
    stmt = insert(hashtag_stats).values(
        day=day,
        keyword_id=keyword_id,
        movie_id=movie_id,
        hashtag=hashtag,
        hashtag_id=hashtag_id,
        video_count=video_count,
        view_count=view_count,
        captured_at=captured_at,
    )
    await d1_exec(
        stmt.on_conflict_do_update(
            index_elements=["day", "keyword_id"],
            set_={
                "movie_id": stmt.excluded.movie_id,
                "hashtag": stmt.excluded.hashtag,
                "hashtag_id": stmt.excluded.hashtag_id,
                "video_count": stmt.excluded.video_count,
                "view_count": stmt.excluded.view_count,
                "captured_at": stmt.excluded.captured_at,
            },
        )
    )


async def latest_by_keyword() -> dict[str, dict]:
    """keyword_id -> bản chụp mới nhất {day, video_count, view_count}; rỗng khi bảng chưa có."""
    latest = (
        select(hashtag_stats.c.keyword_id, func.max(hashtag_stats.c.day).label("day"))
        .group_by(hashtag_stats.c.keyword_id)
        .subquery()
    )
    rows = await d1_exec(
        select(
            hashtag_stats.c.keyword_id, hashtag_stats.c.day, hashtag_stats.c.video_count, hashtag_stats.c.view_count
        ).join(
            latest,
            (hashtag_stats.c.keyword_id == latest.c.keyword_id) & (hashtag_stats.c.day == latest.c.day),
        ),
        quiet=True,
    )

    return {row["keyword_id"]: row for row in rows or []}

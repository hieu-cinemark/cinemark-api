"""Quy mô hashtag YouTube: mỗi ngày chụp tổng video / số kênh của các hashtag phim (bảng youtube_hashtag_stats) để Social
Topic vẽ thẻ "Quy mô trên nền tảng" cạnh TikTok.

Hashtag lấy từ các từ khoá TikTok dạng "#..." đang bật (bộ hashtag phim đã chọn; từ khoá YouTube là câu tìm thường). Mỗi
hashtag một GET trang youtube.com/hashtag/<tên> (app/clients/connectors/youtube.py), không key, không proxy; giãn nhịp giữa các lần gọi."""

from __future__ import annotations

import asyncio
from datetime import UTC, datetime

import httpx

from app.clients.connectors import youtube
from app.clients.databases.redis import get_redis_client
from app.core.logging import get_logger
from app.core.time import VN_TZ
from app.domain.keywords import is_multi_hashtag
from app.repositories.d1.hashtags import youtube_hashtag_stats
from app.repositories.d1.movies.keywords import get_enabled_keywords
from app.services.hashtags.tiktok_hashtag_stats import clean_name

logger = get_logger(__name__)

TIMEOUT_SECONDS = 20.0
# Nghỉ giữa hai hashtag: vài chục GET mỗi ngày, không cần nhanh.
PAUSE_SECONDS = 2.0
# Cùng giờ với bản chụp TikTok để hai nền tảng chụp cùng mốc.
SNAPSHOT_FROM_HOUR = 6
_DAY_KEY = "youtube_hashtag_stats:day"


async def snapshot_all(now: datetime | None = None, pause_seconds: float = PAUSE_SECONDS) -> dict[str, int]:
    """Chụp tổng video / kênh YouTube của mọi hashtag phim. Hashtag YouTube không có trang (hoặc không đọc được số) thì bỏ qua.

    Args:
        now: Thời điểm dùng làm mốc để tính toán (mặc định `None`).
        pause_seconds: Số giây dùng cho của `pause` (mặc định `PAUSE_SECONDS`).
    """
    moment = (now or datetime.now(tz=UTC)).astimezone(VN_TZ)
    day, captured_at = moment.date().isoformat(), datetime.now(tz=UTC).isoformat()
    keywords = []

    for enabled_keyword in await get_enabled_keywords(platform="tiktok"):
        # Từ khoá nhiều hashtag bị bỏ qua: quy mô của riêng một hashtag (vd. tên diễn viên) không phải quy mô của phim.
        if str(enabled_keyword["keyword"]).startswith("#") and not is_multi_hashtag(enabled_keyword["keyword"]):
            keywords.append(enabled_keyword)
    stats = {"hashtags": len(keywords), "saved": 0, "missing": 0, "failed": 0}
    async with httpx.AsyncClient(timeout=httpx.Timeout(TIMEOUT_SECONDS)) as client:
        for i, kw in enumerate(keywords):
            if i and pause_seconds:
                await asyncio.sleep(pause_seconds)
            name = clean_name(str(kw["keyword"]))
            try:
                counts = await youtube.hashtag_counts(client, name)
            except httpx.HTTPError as exc:
                stats["failed"] += 1
                logger.warning("youtube_hashtag_stats_failed", hashtag=kw["keyword"], error=exc)
                continue
            if counts is None:
                stats["missing"] += 1
                continue
            await youtube_hashtag_stats.upsert_snapshot(
                day=day,
                keyword_id=kw["id"],
                movie_id=kw["movie_id"],
                hashtag=name,
                video_count=counts["video_count"],
                channel_count=counts["channel_count"],
                captured_at=captured_at,
            )
            stats["saved"] += 1
    logger.info("youtube_hashtag_stats_finished", **stats)

    return stats


async def snapshot_due(now: datetime) -> bool:
    """Đến giờ chụp của hôm nay và chưa chụp (khoá Redis theo ngày nên restart không chụp lặp).

    Args:
        now: Thời điểm dùng làm mốc để tính toán.
    """

    if now.hour < SNAPSHOT_FROM_HOUR:
        return False
    redis = get_redis_client()
    day = now.date().isoformat()

    if await redis.get(_DAY_KEY) == day:
        return False
    await redis.set(_DAY_KEY, day, ex=2 * 24 * 3600)

    return True

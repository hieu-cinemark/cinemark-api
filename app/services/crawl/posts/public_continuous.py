"""Tác vụ chạy liên tục khi hàng đợi trống - phần YouTube (16/11/2026) và TikTok (12/12/2026). Bật/tắt: proxy_settings
.youtube_continuous / .tiktok_continuous (dashboard › Settings › Proxy).

Trước đó làn YouTube của spider-hub chỉ có việc ở các khung giờ cào trong ngày (crawl_slots) và lượt bình luận mỗi giờ; hết thì
các làn ngồi không. Mỗi nhịp scheduler: khi hai hàng đợi Redis của spider-hub (crawl_youtube:search / :comments) và job
đang chạy đều trống, xếp tìm kiếm cho settings.youtube_continuous_batch phim chạy lâu nhất - mỗi phim cách lần xếp trước
ít nhất settings.youtube_continuous_min_gap_hours giờ (bài đã thấy không được gửi lại nên lặp lại chỉ tốn request).

TikTok làm y hệt (tiktok_idle_tick): trước đó việc chỉ đến từ các khung giờ cào (crawl_slots) nên giữa hai khung các làn TikTok ngồi
không. Rảnh = hàng đợi crawl_tiktok:queue, MỌI danh sách đang chạy (mỗi tiến trình một danh sách) và mọi khoá job đang chạy
(crawl_job:tiktok*) đều trống; yêu cầu xếp đúng dạng của crawl_slots nên spider-hub xử lý không đổi.

Page Facebook và kênh Threads không đăng nhập đã nạp liên tục trong source_pages.fill_public_pages_queue /
threads_channels.fill_queue (min_gap).
"""

from __future__ import annotations

from datetime import UTC, datetime

from app.clients.databases.redis import REDIS_KEY_PREFIX, get_redis_client
from app.clients.utils import crawl_queues as queues
from app.clients.utils.kafka import publish_crawl_request
from app.core.config import settings
from app.core.logging import get_logger
from app.repositories.d1.movies.keywords import get_enabled_keywords
from app.services.accounts.config_db.proxy_settings import crawl_setting
from app.services.crawl.posts.keyword_yield import plan_crawl as plan_keyword_crawl
from app.services.hashtags.youtube_focus import prefer_hashtag_keywords

logger = get_logger(__name__)

# Khoá của spider-hub (social_crawler/consumer/jobs/youtube.py), cùng prefix Redis.
YOUTUBE_QUEUE_KEYS = queues.YOUTUBE_QUEUE_KEYS
# Hash {keyword_id: thời điểm (epoch) xếp gần nhất bởi nhịp này}.
LAST_KEY = f"{REDIS_KEY_PREFIX}youtube_continuous:last"
TIKTOK_LAST_KEY = f"{REDIS_KEY_PREFIX}tiktok_continuous:last"
# Khoá "job đang chạy" của TikTok (mỗi làn một khoá crawl_job:tiktok:lane<N>, cộng khoá cũ không hậu tố).
TIKTOK_RUNNING_PATTERN = f"{REDIS_KEY_PREFIX}crawl_job:tiktok*"
# SCAN mặc định lấy 10 key mỗi lượt - đặt lớn để quét cả Redis chỉ vài lượt đi về (như crawl_jobs._SCAN_COUNT).
SCAN_COUNT = 5000


async def youtube_idle_tick(now: datetime | None = None) -> int:
    """Xếp tìm kiếm YouTube khi làn rảnh. Trả số phim đã xếp.

    Args:
        now: Thời điểm dùng làm mốc để tính toán (mặc định `None`).
    """

    if not await crawl_setting("youtube_continuous"):
        return 0
    redis = get_redis_client()

    for key in YOUTUBE_QUEUE_KEYS:
        if await redis.llen(key):
            return 0
    from app.workers.scheduler.crawl_slots import ensure_youtube_keywords

    await ensure_youtube_keywords()
    keywords = await prefer_hashtag_keywords(await get_enabled_keywords(platform="youtube"))

    if not keywords:
        return 0
    now_ts = (now or datetime.now(tz=UTC)).timestamp()
    last = {
        (k.decode() if isinstance(k, bytes) else k): float(v) for k, v in (await redis.hgetall(LAST_KEY) or {}).items()
    }
    min_gap = settings.youtube_continuous_min_gap_hours * 3600
    ready = sorted(
        (kw for kw in keywords if now_ts - last.get(kw["id"], 0.0) >= min_gap),
        key=lambda kw: last.get(kw["id"], 0.0),
    )
    queued = 0

    for kw in ready[: settings.youtube_continuous_batch]:
        if await publish_crawl_request(platform="youtube", keyword=kw["keyword"], keyword_id=kw["id"]):
            await redis.hset(LAST_KEY, kw["id"], str(now_ts))
            queued += 1

    if queued:
        logger.info("youtube_continuous_queued", queued=queued, ready=len(ready), keywords=len(keywords))

    return queued


async def _tiktok_busy(redis) -> bool:
    """True khi TikTok còn việc: hàng chờ, một danh sách đang chạy nào đó, hoặc một khoá "job đang chạy" của làn.

    Args:
        redis: Client Redis dùng cho thao tác.
    """

    if await redis.llen(queues.TIKTOK_QUEUE):
        return True

    async for key in redis.scan_iter(match=queues.TIKTOK_PROCESSING_PATTERN, count=SCAN_COUNT):
        if await redis.llen(key):
            return True

    async for _key in redis.scan_iter(match=TIKTOK_RUNNING_PATTERN, count=SCAN_COUNT):
        return True

    return False


async def tiktok_idle_tick(now: datetime | None = None) -> int:
    """Xếp tìm kiếm TikTok khi các làn rảnh. Trả số từ khoá đã xếp (0 khi tắt, đang bận, hoặc mọi từ khoá còn trong khoảng nghỉ).

    Args:
        now: Thời điểm dùng làm mốc để tính toán (mặc định `None`).
    """

    if not await crawl_setting("tiktok_continuous"):
        return 0
    redis = get_redis_client()

    if await _tiktok_busy(redis):
        return 0
    keywords = await get_enabled_keywords(platform="tiktok")

    if not keywords:
        return 0
    # Cùng bộ lọc từ khoá rác / giảm trang với lượt theo lịch (crawl_slots.trigger_platform).
    keywords, low_pages = await plan_keyword_crawl("tiktok", keywords)
    now_ts = (now or datetime.now(tz=UTC)).timestamp()
    last = {
        (k.decode() if isinstance(k, bytes) else k): float(v)
        for k, v in (await redis.hgetall(TIKTOK_LAST_KEY) or {}).items()
    }
    min_gap = settings.tiktok_continuous_min_gap_hours * 3600
    ready = sorted(
        (kw for kw in keywords if now_ts - last.get(kw["id"], 0.0) >= min_gap),
        key=lambda kw: last.get(kw["id"], 0.0),
    )
    queued = 0

    for kw in ready[: settings.tiktok_continuous_batch]:
        published = await publish_crawl_request(
            platform="tiktok", keyword=kw["keyword"], keyword_id=kw["id"], max_pages=low_pages.get(kw["id"])
        )

        if published:
            await redis.hset(TIKTOK_LAST_KEY, kw["id"], str(now_ts))
            queued += 1

    if queued:
        logger.info("tiktok_continuous_queued", queued=queued, ready=len(ready), keywords=len(keywords))

    return queued

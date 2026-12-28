"""Làm mới định kỳ bài và kênh: bài hưởng ứng trend, page phim đang chiếu, bài booking đang theo dõi, follower kênh."""

from __future__ import annotations

from app.clients.databases.redis import get_redis_client
from app.core.config import settings
from app.core.logging import get_logger
from app.core.time import DAY_SECONDS, now_vn
from app.services.crawl.posts import tracked_posts
from app.services.crawl.sources import channel_profiles, priority_channels, watch_pages
from app.services.hashtags import youtube_hashtag_stats
from app.services.omar.pause import get_pause as get_omar_pause
from app.services.relevance.trend_posts import mark_showing_movies
from app.workers.scheduler.core import KEY_PREFIX, claim, cycle_ttl, spawn

logger = get_logger(__name__)

TREND_POSTS_INTERVAL_SECONDS = 3 * 3600
# Bài booking (tracked_posts), giờ Việt Nam. Facebook (không đăng nhập) 3 lượt cách nhau 8 giờ; TikTok (Omar tốn quota) và
# page_feed Facebook (dùng tài khoản) mỗi ngày một lần từ TRACKED_DAILY_HOUR.
TRACKED_FACEBOOK_HOURS = (6, 14, 22)
TRACKED_DAILY_HOUR = 6
_WATCH_PAGES_KEY = f"{KEY_PREFIX}facebook_watch_pages:last_run"
_threads_collecting = False


async def _run_trend_posts() -> None:
    """Chạy `trend_posts`."""
    try:
        logger.info("trend_posts_marked", changed=await mark_showing_movies())
    except Exception as exc:  # noqa: BLE001 - lượt lỗi chỉ để lượt sau chạy lại
        logger.error("trend_posts_failed", error=exc)


async def trend_posts_tick() -> None:
    """Đánh dấu bài hưởng ứng trend của phim đang chiếu (app/services/relevance/trend_posts.py)."""

    if await claim("trend_posts:last_run", TREND_POSTS_INTERVAL_SECONDS, now_vn().isoformat()):
        spawn(_run_trend_posts())


async def watch_pages_tick() -> None:
    """Quét lại page của phim đang chiếu (watch_pages). Lượt không xếp được gì (giờ yên lặng, chưa bật tài khoản) thì nhả khoá
    để nhịp sau thử lại, thay vì mất trọn một chu kỳ."""

    if not settings.facebook_watch_pages_enabled:
        return
    now = now_vn()

    if not await claim(
        "facebook_watch_pages:last_run", cycle_ttl(settings.facebook_watch_pages_interval_hours), now.isoformat()
    ):
        return

    if not await watch_pages.queue_round(now):
        await get_redis_client().delete(_WATCH_PAGES_KEY)


async def _run_tracked_posts(daily: bool) -> None:
    """Chạy `tracked_posts`."""
    try:
        await tracked_posts.run_refresh(daily=daily)
    except Exception as exc:  # noqa: BLE001 - lượt lỗi: lượt 8 giờ sau chạy lại
        logger.error("tracked_posts_failed", error=exc)


async def tracked_posts_tick() -> None:
    """Lên lịch làm mới bài đang theo dõi: mỗi mốc giờ Facebook chạy đúng một lượt, phần chỉ chạy mỗi ngày đi kèm lượt đầu
    tiên từ TRACKED_DAILY_HOUR (restart muộn vẫn chạy bù trong ngày)."""
    now = now_vn()
    slot = None

    for hour in TRACKED_FACEBOOK_HOURS:
        if now.hour >= hour:
            slot = hour

    if slot is None or tracked_posts.is_running():
        return
    day = now.date().isoformat()
    daily = False

    if now.hour >= TRACKED_DAILY_HOUR:
        daily = await claim(f"tracked_posts:{day}", 2 * DAY_SECONDS, now.isoformat())
    slot_claimed = await claim(f"tracked_posts:{day}:{slot:02d}", 2 * DAY_SECONDS, now.isoformat())

    if daily or slot_claimed:
        logger.info("tracked_posts_firing", daily=daily, slot=slot)
        spawn(_run_tracked_posts(daily))


async def _collect_threads_profiles() -> None:
    """Thu thập `threads_profiles`."""
    global _threads_collecting

    try:
        await channel_profiles.collect_threads_results()
    except Exception as exc:  # noqa: BLE001 - kết quả còn trong Redis, vòng sau gom lại
        logger.error("channel_profiles_threads_collect_failed", error=exc)
    finally:
        _threads_collecting = False


async def channel_profiles_tick() -> None:
    """Follower kênh (channel_profiles) mỗi settings.channel_profiles_interval_hours giờ; chạy nền vì một lượt mất vài phút.

    - Kênh ưu tiên (danh sách booking chưa có bài): crawl ngay, mỗi vòng (priority_channels).
    - Facebook / Threads: không tự crawl (spider-hub lo); kết quả spider-hub ghi vào Redis được gom mỗi vòng.
    - TikTok (Omar): Omar hết hạn mức thì chờ."""
    global _threads_collecting

    if not priority_channels.is_running():
        spawn(priority_channels.process_pending())

    if settings.channel_profiles_interval_hours <= 0:
        return

    if not _threads_collecting and await get_redis_client().hlen(channel_profiles.THREADS_RESULTS_KEY):
        _threads_collecting = True
        spawn(_collect_threads_profiles())

    if channel_profiles.is_running() or await get_omar_pause():
        return
    ttl = cycle_ttl(settings.channel_profiles_interval_hours)

    if await claim("channel_profiles", ttl, now_vn().isoformat()):
        spawn(channel_profiles.refresh_followers())


async def _run_youtube_hashtag_stats() -> None:
    """Chạy `youtube_hashtag_stats`."""
    try:
        await youtube_hashtag_stats.snapshot_all()
    except Exception as exc:  # noqa: BLE001 - bản chụp hôm nay hỏng thì ngày mai chụp lại
        logger.error("youtube_hashtag_stats_job_failed", error=exc)


async def youtube_hashtag_stats_tick() -> None:
    """Mỗi ngày một lần (từ 06:00 giờ Việt Nam): chụp tổng video / kênh YouTube của các hashtag phim cho thẻ "Quy mô trên nền
    tảng" ở Social Topic. Chạy nền để không chiếm nhịp."""

    if await youtube_hashtag_stats.snapshot_due(now_vn()):
        spawn(_run_youtube_hashtag_stats())

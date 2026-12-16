"""AI tự thêm nguồn cào mỗi ngày một lần ở settings.hashtag_discovery_time: câu tìm Facebook/Threads, trang
nguồn gợi ý (app/services/discovery/*, app/services/crawl/sources/source_pages.py)."""

from __future__ import annotations

from app.clients.databases.redis import get_redis_client
from app.core.config import settings
from app.core.logging import get_logger
from app.core.time import now_vn
from app.services.accounts.config_db.omar import get_discovery_settings
from app.services.crawl.sources import threads_channels
from app.services.crawl.sources.source_pages import review_suggestions as review_source_pages
from app.services.discovery.query_discovery import run_query_discovery
from app.workers.scheduler.core import KEY_PREFIX, is_due, spawn

logger = get_logger(__name__)

_DISCOVERY_KEY = (
    f"{KEY_PREFIX}hashtag_discovery:last_run"  # tên khoá giữ nguyên để không chạy lặp trong ngày triển khai
)


async def discovery_enabled() -> bool:
    """Công tắc "AI tự thêm nguồn cào" trên dashboard (bảng discovery_settings). Tắt -> không chạy
    query_discovery và duyệt trang nguồn gợi ý: chỉ cào từ khoá / trang đang có. Đọc lỗi thì
    coi như bật (hành vi trước khi có công tắc)."""

    try:
        return bool((await get_discovery_settings()).get("enabled", True))
    except Exception as exc:  # noqa: BLE001
        logger.warning("discovery_settings_read_failed", error=exc)

        return True


async def _run_discovery(*, everything: bool) -> None:
    # Kênh Threads tự thêm theo số bài liên quan, không dùng AI - chạy cả khi công tắc chung tắt. Lỗi một phần không chặn phần kia.
    """Chạy `discovery`."""
    jobs = [("threads_channels_auto_add", threads_channels.auto_add_authors)]

    if everything:
        jobs += [("query_discovery", run_query_discovery), ("source_page_review", review_source_pages)]

    for name, job in jobs:
        try:
            await job()
        except Exception as exc:  # noqa: BLE001 - một lượt lỗi chỉ để mai chạy lại
            logger.error("discovery_job_failed", job=name, error=exc)


async def hashtag_tick() -> None:
    """Cập nhật dữ liệu theo dõi hashtag đến hạn."""
    run_time = (settings.hashtag_discovery_time or "").strip()
    now = now_vn()

    if not run_time or not is_due(run_time, now):
        return
    today = now.date().isoformat()
    redis = get_redis_client()

    if await redis.get(_DISCOVERY_KEY) == today:
        return
    await redis.set(_DISCOVERY_KEY, today, ex=3 * 24 * 3600)
    everything = await discovery_enabled()
    logger.info("discovery_firing", run_time=run_time, everything=everything)
    spawn(_run_discovery(everything=everything))

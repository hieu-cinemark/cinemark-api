"""Job AI nền (app/services/authors, app/services/review_angles): gắn nhãn tác giả mỗi 2 phút, niche kênh mỗi giờ, Review Angles mỗi ~3 phút (mỗi phút khi
đang ưu tiên một phim). Mỗi job chạy nền, không chồng lượt."""

from __future__ import annotations

import time
import uuid

from app.clients.databases.redis import get_redis_client
from app.core.config import settings
from app.core.locks import is_running, leave, try_enter
from app.core.logging import get_logger
from app.services.authors import author_classify, channel_niches
from app.services.review_angles import review_angles
from app.workers.scheduler.core import claim, release, spawn

logger = get_logger(__name__)

AI_JOB_EVERY = {"author_classify": 120, "review_angles": 200, "review_angles_focus": 60, "channel_niches": 3600}
# Khoá Redis chống hai tiến trình (hai scheduler, web + scheduler) chạy cùng một job; tự hết hạn nếu tiến trình chết giữa chừng.
AI_JOB_LOCK_SECONDS = 1800
_last_run: dict[str, float] = {}


async def _run(name: str, coro_factory) -> None:
    """Chạy job `name` nền nếu chưa chạy ở tiến trình này và giành được khoá Redis (không tiến trình nào khác đang chạy nó)."""
    flight = f"ai_job:{name}"

    if is_running(flight):
        return
    _last_run[name] = time.monotonic()
    lock_name = f"ai_job_lock:{name}"
    token = uuid.uuid4().hex

    if not await claim(lock_name, AI_JOB_LOCK_SECONDS, token):
        logger.debug("ai_job_lock_busy", job=name)
        return
    try_enter(flight)

    async def runner() -> None:
        try:
            if result := await coro_factory():
                logger.info("ai_job_finished", job=name, result=result)
        except Exception as exc:  # noqa: BLE001 - lượt sau thử lại
            logger.warning("ai_job_failed", job=name, error=exc)
        finally:
            leave(flight)

            try:
                await release(lock_name, token)
            except Exception as exc:  # noqa: BLE001 - khoá tự hết hạn sau AI_JOB_LOCK_SECONDS
                logger.warning("ai_job_failed", job=name, error=exc)

    spawn(runner())


async def ai_jobs_tick() -> None:
    """Xử lý các tác vụ AI đủ điều kiện chạy trong nhịp này."""
    if not settings.ai_jobs_enabled:
        return
    now = time.monotonic()

    def due(key: str) -> bool:
        return now - _last_run.get(key, 0.0) >= AI_JOB_EVERY[key]

    if due("author_classify"):
        await _run("author_classify", author_classify.process_author_queue)
    focus = await get_redis_client().exists(review_angles.REVIEW_FOCUS_KEY)

    if due("review_angles_focus" if focus else "review_angles"):
        await _run("review_angles", review_angles.run_tick)

    if await claim("channel_niches", AI_JOB_EVERY["channel_niches"]):
        await _run("channel_niches", channel_niches.process_channel_niches)

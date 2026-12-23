"""Job gom mặt Media Assets (app/services/media_faces): quét + gán mỗi 10 phút, gom người mới mỗi đêm (2-4 giờ)."""

from __future__ import annotations

import time

from app.clients.connectors import google_drive
from app.core.config import settings
from app.core.locks import leave, try_enter
from app.core.logging import get_logger
from app.core.time import DAY_SECONDS, now_vn
from app.services.media_faces import job
from app.workers.scheduler.core import claim, spawn

logger = get_logger(__name__)

TICK_EVERY = 600

# Còn backlog (lượt trước có file) thì chỉ nghỉ ngắn rồi chạy tiếp.
BACKLOG_PAUSE = 5

# Thời điểm lượt trước XONG, và lượt đó còn làm được việc hay không.
_finished_at: dict[str, float] = {}
_backlog: dict[str, bool] = {}


def _run(name: str, coro_factory) -> None:
    """Chạy nền, không chồng lượt."""

    flight = f"media_faces:{name}"

    if not try_enter(flight):
        return

    async def runner() -> None:
        _backlog[name] = False

        try:
            result = await coro_factory()

            if result:
                logger.info("media_faces_job_finished", job=name, result=result)
                _backlog[name] = result.get("files", 0) > 0
        except Exception as exc:  # noqa: BLE001 - lượt sau thử lại
            logger.warning("media_faces_job_failed", job=name, error=exc)
            _backlog[name] = False
        finally:
            _finished_at[name] = time.monotonic()
            leave(flight)

    spawn(runner())


async def media_faces_tick() -> None:
    """Gọi từ vòng scheduler."""

    if not settings.media_faces_enabled or not google_drive.configured():
        return

    if _backlog.get("scan", False):
        wait = BACKLOG_PAUSE
    else:
        wait = TICK_EVERY

    if time.monotonic() - _finished_at.get("scan", float("-inf")) >= wait:
        _run("scan", job.run_tick)

    hour = now_vn().hour

    if 2 <= hour < 4 and await claim("media_faces_nightly", DAY_SECONDS):
        _run("nightly", job.run_nightly)

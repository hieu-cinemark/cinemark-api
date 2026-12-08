"""Job gom mặt Media Assets (app/services/media_faces): quét + gán mỗi 10 phút, gom người mới mỗi đêm (2-4 giờ)."""

from __future__ import annotations

import time

from app.clients import google_drive
from app.core.config import settings
from app.core.logging import get_logger
from app.core.time import now_vn
from app.services.crawl.scheduler.core import claim, spawn
from app.services.media_faces import job

logger = get_logger(__name__)

TICK_EVERY = 600
_running: set[str] = set()
_last_run: dict[str, float] = {}


def _run(name: str, coro_factory) -> None:
    """Chạy nền, không chồng lượt."""
    if name in _running:
        return

    _running.add(name)
    _last_run[name] = time.monotonic()

    async def runner() -> None:
        try:
            if result := await coro_factory():
                logger.info("media_faces_job_finished", job=name, result=result)
        except Exception as exc:  # noqa: BLE001 - lượt sau thử lại
            logger.warning("media_faces_job_failed", job=name, error=exc)
        finally:
            _running.discard(name)

    spawn(runner())


async def media_faces_tick() -> None:
    """Gọi từ vòng scheduler."""
    if not settings.media_faces_enabled or not google_drive.configured():
        return

    if time.monotonic() - _last_run.get("scan", 0.0) >= TICK_EVERY:
        _run("scan", job.run_tick)

    hour = now_vn().hour

    if 2 <= hour < 4 and await claim("media_faces_nightly", 86400):
        _run("nightly", job.run_nightly)

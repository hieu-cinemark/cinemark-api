"""Nhịp lưu ảnh bài viết lên R2 (app/services/post_images): mỗi 10 phút một lượt, tắt mặc định."""

from __future__ import annotations

from app.clients.databases.lake import lake_configured
from app.core.config import settings
from app.core.locks import leave, try_enter
from app.core.logging import get_logger
from app.services.post_images import archive
from app.workers.scheduler.core import claim, spawn

logger = get_logger(__name__)

TICK_EVERY = 600
FLIGHT = "post_image_archive"


async def _run() -> None:
    """Chạy một lượt ở nền, lỗi chỉ log (lượt sau tự đọc tiếp từ cursor)."""

    try:
        stats = await archive.run_once()
        logger.info("post_image_archive_done", **stats)
    except Exception as exc:  # noqa: BLE001 - lượt sau thử lại
        logger.warning("post_image_archive_failed", error=exc)
    finally:
        leave(FLIGHT)


async def post_image_archive_tick() -> None:
    """Gọi từ vòng scheduler: cờ tắt hoặc chưa cấu hình R2 thì bỏ qua; mỗi TICK_EVERY giây một lượt (khoá Redis chống chạy lặp)."""

    if not settings.post_image_archive_enabled or not lake_configured():
        return

    if not await claim(FLIGHT, TICK_EVERY - 60):
        return

    if not try_enter(FLIGHT):
        return

    spawn(_run())

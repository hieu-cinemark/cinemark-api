"""Gợi ý phim sắp chiếu: mỗi ngày một lần ở settings.movie_suggestions_time (giờ VN), chạy nền vì lượt có thể gọi TMDB
hàng trăm lần (nhịp scheduler chỉ có 25 giây). Tắt mặc định (movie_suggestions_enabled)."""

from __future__ import annotations

from app.core.config import settings
from app.core.logging import get_logger
from app.core.time import now_vn
from app.services.movies import movie_suggestions
from app.workers.scheduler.core import claim, is_due, spawn

logger = get_logger(__name__)

CLAIM_SECONDS = 2 * 24 * 3600


async def _run_job() -> None:
    """Chạy một lượt; lỗi chỉ log, mai chạy lại."""

    try:
        await movie_suggestions.run_once()
    except Exception as exc:  # noqa: BLE001
        logger.error("movie_suggestions_failed", error=exc)


async def movie_suggestions_tick() -> None:
    """Đến giờ và hôm nay chưa chạy thì chạy nền một lượt gợi ý phim."""

    if not settings.movie_suggestions_enabled:
        return
    run_time = (settings.movie_suggestions_time or "").strip()
    now = now_vn()

    if not run_time or not is_due(run_time, now):
        return
    today = now.date().isoformat()

    # Giành khoá nguyên tử theo ngày (SET NX): hai tiến trình scheduler cùng đến giờ thì chỉ một bên chạy.
    if not await claim(f"movie_suggestions:{today}", CLAIM_SECONDS):
        return
    logger.info("movie_suggestions_firing", run_time=run_time)
    spawn(_run_job())

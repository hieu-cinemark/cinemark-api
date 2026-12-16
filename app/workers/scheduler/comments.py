"""Lượt cào bình luận mỗi giờ (bảng `comment_crawl_schedules`, app/services/crawl/posts/comment_planner.py)."""

from __future__ import annotations

from datetime import datetime

from app.core.logging import get_logger
from app.core.time import now_vn
from app.domain.platforms import COMMENT_CRAWL_PLATFORMS
from app.services.accounts.config_db.schedules import (
    list_comment_crawl_schedules,
    mark_comment_crawl_schedule_triggered,
)
from app.services.crawl.posts.comment_planner import run_comment_round, run_youtube_comment_round
from app.workers.scheduler.core import spawn

logger = get_logger(__name__)

# Chạy từ phút này (cho lượt crawl bài đầu giờ kịp đổ bài mới về). Giờ đã chạy của mỗi nền tảng mất khi khởi động lại: tệ
# nhất chạy thêm một lượt, các bài vừa xếp hàng đã có lease comments_queued_at nên không bị quét trùng.
COMMENT_ROUND_MINUTE = 5
comment_round_done: dict[str, str] = {}
# Số bài nóng mỗi phim = top_n của lịch, kẹp (clamp) vào khoảng này; để trống/0 thì dùng mặc định. Threads dùng tài khoản đăng
# nhập nên bị trần riêng thấp hơn để không tăng áp lực quá mạnh.
_HOT_PER_MOVIE_RANGE = (3, 100)
_HOT_PER_MOVIE_DEFAULT = 15
_HOT_PER_MOVIE_MAX_BY_PLATFORM = {"threads": 50}


def sample_hours(run_time: str) -> set[int]:
    """Giờ chạy lượt mẫu phân tầng: giờ của run_time và 12 tiếng sau đó."""

    try:
        hour = int(run_time.split(":")[0]) % 24
    except ValueError, AttributeError:
        hour = 8

    return {hour, (hour + 12) % 24}


def hot_per_movie(top_n: int | None, platform: str | None = None) -> int:
    """Số bài nóng mỗi phim: top_n kẹp vào _HOT_PER_MOVIE_RANGE, và vào trần riêng của nền tảng (Threads 50)."""
    low, high = _HOT_PER_MOVIE_RANGE
    high = min(high, _HOT_PER_MOVIE_MAX_BY_PLATFORM.get(platform or "", high))
    value = int(top_n or _HOT_PER_MOVIE_DEFAULT)

    return min(max(value, low), high)


async def _mark_triggered(platform: str, now: datetime) -> None:
    """Ghi lần chạy gần nhất (giờ VN, ISO đến phút) cho dashboard; lỗi chỉ ghi log, không làm hỏng nhịp.

    Args:
        platform: Nền tảng có dữ liệu cần xử lý.
        now: Thời điểm dùng làm mốc để tính toán.
    """

    try:
        await mark_comment_crawl_schedule_triggered(platform, now.strftime("%Y-%m-%dT%H:%M"))
    except Exception as exc:  # noqa: BLE001 - chỉ là thông tin hiển thị
        logger.warning("comment_schedule_mark_failed", platform=platform, error=exc)


async def comments_tick() -> None:
    """Chọn và xếp hàng các lượt thu thập bình luận đến hạn."""
    now = now_vn()

    if now.minute < COMMENT_ROUND_MINUTE:
        return
    hour_key = now.strftime("%Y-%m-%dT%H")

    for sched in await list_comment_crawl_schedules():
        platform = sched["platform"]

        if (
            not sched["enabled"]
            or platform not in COMMENT_CRAWL_PLATFORMS
            or comment_round_done.get(platform) == hour_key
        ):
            continue
        # Facebook không phụ thuộc công tắc lịch cào: comment theo lịch mặc định ẩn danh, không dùng tài khoản.
        comment_round_done[platform] = hour_key
        per_movie = hot_per_movie(sched.get("top_n"), platform)
        with_sample = now.hour in sample_hours(sched.get("run_time") or "08:00")
        logger.info(
            "scheduled_comments_firing",
            platform=platform,
            hour=hour_key,
            hot_per_movie=per_movie,
            with_sample=with_sample,
        )
        await _mark_triggered(platform, now)
        # Không await tại chỗ - một lượt chọn bài chậm cho một nền tảng không được làm trễ lịch của nền tảng khác.
        if platform == "youtube":
            spawn(run_youtube_comment_round())
        else:
            spawn(run_comment_round(platform, hot_per_movie=per_movie, with_sample=with_sample))

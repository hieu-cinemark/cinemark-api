"""Lịch cào và lịch bình luận (schema API cài đặt)."""

from __future__ import annotations

import re
from datetime import date, datetime
from itertools import pairwise

from pydantic import BaseModel, Field, model_validator

MAX_CRAWL_RUNS_PER_DAY = 8  # 3 -> 8: lượt sau trong ngày của FB/Threads chỉ lấy bài mới nhất, nhẹ
# Hai giờ chạy cách nhau ít nhất chừng này phút: scheduler.py còn bắn bù một lượt bị lỡ tới 30 phút sau giờ của nó.
MIN_CRAWL_RUN_GAP_MINUTES = 60
_HHMM = r"^([01]\d|2[0-3]):[0-5]\d$"


def parse_run_times(value: str | None) -> list[str]:
    """Cột crawl_schedules.run_time: một hoặc tối đa MAX_CRAWL_RUNS_PER_DAY giờ "HH:MM" cách nhau bằng dấu phẩy
    (từ 2026-10-09 - trước đó chỉ một giờ), đã sắp xếp."""

    return sorted({part.strip() for part in (value or "").split(",") if part.strip()})


# Cấu hình lịch thu thập bài viết trả về cho client.
class CrawlScheduleOut(BaseModel):
    platform: str
    # Giờ chạy đầu tiên trong ngày (giữ cho client cũ) - đủ danh sách ở run_times.
    run_time: str
    run_times: list[str] = []
    enabled: bool
    last_triggered_date: date | None = None
    nurture_before: bool = False
    nurture_after: bool = False
    updated_at: datetime


# Các thay đổi client muốn áp dụng cho lịch thu thập bài viết.
class CrawlScheduleUpdate(BaseModel):
    # "HH:MM", 24 giờ, được app/workers/scheduler/ hiểu theo giờ Asia/Ho_Chi_Minh - xem
    # module đó để biết vì sao một múi giờ cố định là đủ (một người vận hành, không cần múi
    # giờ riêng theo nền tảng).
    # Client cũ gửi một giờ ở run_time; mới gửi run_times (1-3 giờ). Validator gộp về run_times.
    run_time: str | None = Field(default=None, pattern=_HHMM)
    run_times: list[str] | None = None
    enabled: bool = True
    nurture_before: bool = False
    nurture_after: bool = False

    @model_validator(mode="after")
    def _merge_run_times(self) -> CrawlScheduleUpdate:
        """Gộp `run_times`."""
        times = sorted(set(self.run_times or ([self.run_time] if self.run_time else [])))

        if not times:
            raise ValueError("At least one run time is required")

        if len(times) > MAX_CRAWL_RUNS_PER_DAY:
            raise ValueError(f"At most {MAX_CRAWL_RUNS_PER_DAY} run times per day")

        if any(not re.match(_HHMM, t) for t in times):
            raise ValueError("Run times must use the HH:MM format")
        minutes = [int(t[:2]) * 60 + int(t[3:]) for t in times]
        gaps = [b - a for a, b in pairwise(minutes)] + [minutes[0] + 1440 - minutes[-1]]

        if len(times) > 1 and min(gaps) < MIN_CRAWL_RUN_GAP_MINUTES:
            raise ValueError(f"Run times must be at least {MIN_CRAWL_RUN_GAP_MINUTES} minutes apart")
        self.run_times = times
        self.run_time = times[0]

        return self


# Cấu hình lịch thu thập bình luận trả về cho client.
class CommentScheduleOut(BaseModel):
    platform: str
    run_time: str
    enabled: bool
    top_n: int
    # Giờ VN của lượt bắn gần nhất (đến phút); dữ liệu cũ chỉ có ngày thì thành 00:00.
    last_triggered_date: datetime | None = None
    updated_at: datetime


# Các thay đổi client muốn áp dụng cho lịch thu thập bình luận.
class CommentScheduleUpdate(BaseModel):
    run_time: str = Field(pattern=r"^([01]\d|2[0-3]):[0-5]\d$")
    enabled: bool = True
    # Từ số bài NÓNG mỗi phim được theo dõi comment mỗi giờ (3-30); run_time là giờ chạy lượt mẫu
    # phân tầng (và 12 tiếng sau) - xem app/services/crawl/posts/comment_planner.py.
    top_n: int = Field(default=15, ge=1, le=500)

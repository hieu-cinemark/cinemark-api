"""Ngày hẹn tạo report Social Topic: người xem trang Social Topic của cinemark chọn "ngày muốn nhận báo cáo
tiếp theo" + giờ (Worker ghi D1 bảng report_schedules - cinemark api/lib/reportSchedule.ts). Scheduler (app/services/crawl/scheduler/)
mỗi REPORT_SCHEDULE_CHECK_SECONDS kiểm tra: tới ngày hẹn và đã qua giờ hẹn (giờ VN, mặc định DEFAULT_REPORT_TIME) thì tạo report cho phim
đó (cùng generate_report_for_movie với nút "Tạo report" / cron), ghi last_run_for / last_run_at / last_result và xoá
ngày hẹn. Lượt report hằng ngày (scripts/jobs/generate_social_topic_reports.py) bỏ qua phim có ngày hẹn ở tương lai.
"""

from __future__ import annotations

from datetime import UTC, datetime

from sqlalchemy import func, or_, select, update

from app.core.logging import get_logger
from app.core.time import now_vn, today_vn
from app.repositories.d1.sql import d1_exec
from app.repositories.d1.tables import report_schedules as schedules

logger = get_logger(__name__)

DEFAULT_REPORT_TIME = "06:00"


async def future_scheduled_movie_ids() -> set[str]:
    """Phim đang có ngày hẹn sau hôm nay - lượt report hằng ngày không đè report của chúng."""
    today = today_vn().isoformat()
    rows = await d1_exec(select(schedules.c.movie_id).where(schedules.c.next_report_date > today), quiet=True)

    return {row["movie_id"] for row in rows or []}


async def run_due_reports() -> int:
    """Tạo report cho mọi phim tới ngày hẹn. Nhận việc bằng UPDATE ... RETURNING (xoá ngày hẹn, ghi last_run_for) trước khi
    chạy nên hai tiến trình / hai lượt không tạo trùng. Số phim đã nhận."""
    now = now_vn()
    today, clock = now.date().isoformat(), now.strftime("%H:%M")
    s = schedules.c
    due = or_(
        s.next_report_date < today,
        (s.next_report_date == today) & (func.coalesce(s.next_report_time, DEFAULT_REPORT_TIME) <= clock),
    )
    claimed = await d1_exec(
        update(schedules)
        .where(s.next_report_date.is_not(None), due)
        .values(
            last_run_for=s.next_report_date,
            next_report_date=None,
            last_run_at=datetime.now(tz=UTC).isoformat(),
            last_result="running",
        )
        .returning(s.movie_id, s.last_run_for)
    )
    from app.services.reports.social_topic import generate_report_for_movie, get_movie_for_report

    for row in claimed or []:
        movie_id = row["movie_id"]
        result = "movie_not_found"

        try:
            movie = await get_movie_for_report(movie_id)
            if movie is not None:
                result = await generate_report_for_movie(movie)
        except Exception as exc:  # noqa: BLE001 - phim lỗi không chặn phim khác; ghi lỗi để trang hiện ra
            logger.error("scheduled_report_failed", movie_id=movie_id, error=exc)
            result = f"error: {str(exc)[:150]}"
        await d1_exec(
            update(schedules)
            .where(schedules.c.movie_id == movie_id)
            .values(last_result=result, last_run_at=datetime.now(tz=UTC).isoformat())
        )
        logger.info("scheduled_report_done", movie_id=movie_id, scheduled_for=row.get("last_run_for"), result=result)

    return len(claimed or [])

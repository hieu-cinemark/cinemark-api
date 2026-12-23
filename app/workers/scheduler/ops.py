"""Việc vận hành: cảnh báo Telegram, sức khoẻ tài khoản, đối soát thống kê, report theo lịch, đồng bộ cấu hình AI sang D1."""

from __future__ import annotations

from datetime import UTC, datetime

from app.core.config import settings
from app.core.locks import is_running, leave, try_enter
from app.core.logging import get_logger
from app.core.time import now_vn
from app.domain.rollup import helper
from app.domain.rollup.constant import NIGHTLY_HOUR
from app.services.accounts import public_proxy_check
from app.services.ops import health_checks, ops_alerts
from app.services.stats.reconcile import reconcile_recent_days
from app.services.stats.rollup.comments import comment_rollup
from app.workers.scheduler.core import POLL_INTERVAL_SECONDS, claim, spawn

logger = get_logger(__name__)

# Sản lượng bất thường kiểm tra mỗi ngày lúc 23:xx giờ VN = gần cuối ngày VN của stats_platform_daily.
_VOLUME_CHECK_VN_HOUR = 23
# Đối soát bảng tổng hợp (nguồn DUY NHẤT của bảng tổng hợp - ingest không cộng từng bài) mỗi 10 phút: lượt thường chỉ tính
# hôm nay; lượt slot FULL mỗi giờ (phút :40-:49) tính cả hôm qua (bài về trễ sau nửa đêm).
_STATS_RECONCILE_EVERY_MINUTES = 10
_STATS_RECONCILE_FULL_SLOT = 4
# Lưu ở dashboard thì đã chép ngay; vòng này bắt cả thay đổi sửa thẳng trên D1.
AI_RUNTIME_SYNC_SECONDS = 600
REPORT_SCHEDULE_CHECK_SECONDS = 600
# Khoá runner của hàng đợi report: ngắn hơn POLL_INTERVAL_SECONDS để mỗi vòng lặp đều lấy được, nhưng hai scheduler chạy
# song song không cùng lấy job một lúc.
REPORT_JOBS_CLAIM_SECONDS = 25
# Tên cờ single_flight của lượt report theo lịch.
_REPORT_SCHEDULE_FLIGHT = "ops:report_schedule"


def _spawn_once(name: str, job) -> None:
    """Chạy `job()` nền, bỏ qua nếu lượt trước cùng tên còn chạy (D1 chậm không dồn việc). `job` là hàm không tham số trả về coroutine."""

    if not try_enter(name):
        logger.debug("ops_job_skipped_running", job=name)
        return

    async def runner() -> None:
        try:
            await job()
        finally:
            leave(name)

    spawn(runner())


async def _guarded(name: str, job) -> None:
    try:
        await job()
    except Exception as exc:  # noqa: BLE001 - lượt sau thử lại
        logger.error("ops_job_failed", job=name, error=exc)


async def ops_alerts_tick() -> None:
    """Cảnh báo vận hành (ops_alerts) mỗi settings.ops_alerts_interval_minutes phút; chạy nền vì /usage của Omar và D1 có
    thể chậm. Trừ một nhịp kiểm tra để lượt kế tiếp không trễ thêm 30 giây mỗi lần."""

    if not settings.ops_alerts_enabled:
        return

    if await claim("ops_alerts:last_run", max(60, settings.ops_alerts_interval_minutes * 60 - POLL_INTERVAL_SECONDS)):
        spawn(_guarded("ops_alerts", ops_alerts.run_checks))


# Chống gửi lặp cảnh báo proxy công khai: mỗi tập vấn đề tối đa một lần / 6 giờ; kiểm tra mỗi giờ.
_PUBLIC_PROXY_ALERT_SECONDS = 6 * 3600


async def _check_public_proxies() -> None:
    problems = await public_proxy_check.current_problems()

    if not problems:
        return

    if await claim(f"public_proxy_alert:{public_proxy_check.problem_signature(problems)}", _PUBLIC_PROXY_ALERT_SECONDS):
        await public_proxy_check.alert(problems)


async def health_checks_tick() -> None:
    """Sức khoẻ tài khoản mỗi 6 giờ + proxy công khai mỗi giờ + sản lượng bất thường mỗi ngày (health_checks)."""
    now = datetime.now(UTC)

    if await claim(f"account_health:{now:%Y-%m-%d}:{now.hour // 6}", 7 * 3600):
        spawn(_guarded("account_health_check", health_checks.check_account_health))

    if await claim(f"public_proxy_check:{now:%Y-%m-%d}:{now.hour}", 3600):
        spawn(_guarded("public_proxy_check", _check_public_proxies))

    now_local = now_vn()

    if now_local.hour == _VOLUME_CHECK_VN_HOUR and await claim(f"volume_anomaly:{now_local:%Y-%m-%d}", 26 * 3600):
        spawn(_guarded("volume_anomaly_check", health_checks.check_volume_anomaly))


async def stats_reconcile_tick() -> None:
    """Đối soát số liệu gần đây trong nhịp bảo trì."""
    now = now_vn()
    slot = now.minute // _STATS_RECONCILE_EVERY_MINUTES

    if not await claim(f"stats_reconcile:{now:%Y-%m-%dT%H}:{slot}", 2 * 3600):
        return
    # Mỗi câu tổng hợp có thể tới vài chục giây khi D1 bận - chạy nền, không giữ vòng lặp lịch.
    days = 2 if slot == _STATS_RECONCILE_FULL_SLOT else 1
    _spawn_once("reconcile_recent_days", lambda: reconcile_recent_days(days))
    # Bảng tổng hợp bình luận theo phim x ngày (Social Topic / Social Buzz) cùng nhịp; lượt đêm tính lại NIGHTLY_DAYS ngày.
    if now.hour == NIGHTLY_HOUR and slot == 3:
        _spawn_once("refresh_nightly", lambda: helper.refresh_nightly(comment_rollup.rebuild_days))
    else:
        include_yesterday = slot == _STATS_RECONCILE_FULL_SLOT
        _spawn_once(
            "refresh_recent",
            lambda: helper.refresh_recent(comment_rollup.rebuild_days, include_yesterday=include_yesterday),
        )


async def _run_report_schedule() -> None:
    """Chạy `report_schedule` (cờ single_flight đã được report_schedule_tick chiếm, nhả ở đây)."""
    from app.services.reports.report_schedule import run_due_reports

    try:
        await run_due_reports()
    except Exception as exc:  # noqa: BLE001 - lượt sau thử lại
        logger.error("scheduler_report_schedule_failed", error=exc)
    finally:
        leave(_REPORT_SCHEDULE_FLIGHT)


async def report_schedule_tick() -> None:
    """Report Social Topic theo ngày hẹn (app/services/reports/report_schedule.py)."""

    if is_running(_REPORT_SCHEDULE_FLIGHT):
        return

    if await claim("report_schedule", REPORT_SCHEDULE_CHECK_SECONDS, now_vn().isoformat()) and try_enter(
        _REPORT_SCHEDULE_FLIGHT
    ):
        spawn(_run_report_schedule())


async def _run_report_job(movie_id: str, run_id: str) -> None:
    """Chạy `report_job`.

    Args:
        movie_id: Mã định danh phim.
        run_id: Mã định danh lượt chạy.
    """
    from app.services.reports.report_queue import run_report_job

    await run_report_job(movie_id, run_id)


async def report_jobs_tick() -> None:
    """Chạy job tạo report bấm tay từ hàng đợi Redis (app/services/reports/report_queue.py), tối đa một job mỗi lúc.

    Nhịp chỉ lấy job rồi chạy nền (`spawn`) vì một lượt tạo report mất cỡ 13 phút, vượt timeout của nhịp."""
    from app.services.reports.report_queue import take_next_job

    if not await claim("report_jobs_runner", REPORT_JOBS_CLAIM_SECONDS):
        return

    taken = await take_next_job()

    if taken is not None:
        movie_id, run_id = taken
        spawn(_run_report_job(movie_id, run_id))


async def ai_runtime_tick() -> None:
    """Chép cấu hình AI sang D1 cho Worker cinemark (app/services/ops/ai_runtime_sync.py)."""
    from app.services.ops.ai_runtime_sync import sync_ai_runtime

    if await claim("ai_runtime_sync", AI_RUNTIME_SYNC_SECONDS, now_vn().isoformat()):
        spawn(sync_ai_runtime())


async def d1_backup_tick() -> None:
    """Backup D1 hằng đêm lên R2 khi đã cấu hình data lake (app/clients/databases/lake.py)."""
    from app.clients.databases.lake import lake_configured
    from scripts.jobs.d1_backup import run_backup

    if not lake_configured():
        return
    now = now_vn()
    if now.hour == NIGHTLY_HOUR and await claim(f"d1_backup:{now:%Y-%m-%d}", 26 * 3600):
        spawn(_guarded("d1_backup", run_backup))

"""Bảng thống kê theo ngày (platform_daily, keyword_daily) và các hàm dùng chung: truy vấn, cảnh báo khi rollup lỗi liên tiếp."""

from __future__ import annotations

from typing import Any

from sqlalchemy import func
from sqlalchemy.sql import ClauseElement

from app.clients.databases.redis import REDIS_KEY_PREFIX, get_redis_client
from app.clients.utils.telegram import send_telegram_message
from app.core.logging import get_logger
from app.repositories.d1.sql import compile_sql
from app.repositories.d1.tables import stats_keyword_daily, stats_platform_daily

logger = get_logger(__name__)

# Lượt đối soát lỗi (D1 quá tải) để số liệu trên trang Overview đứng yên - báo Telegram một lần khi lỗi lặp lại trong cửa
# sổ trượt, để D1 sập kéo dài không spam kênh sau khi đã báo một lần.
_ROLLUP_FAILURE_ALERT_THRESHOLD = 5

_ROLLUP_FAILURE_WINDOW_SECONDS = 3600


async def note_rollup_failure(table: str, **context: Any) -> None:
    """Ghi nhận lần tổng hợp thất bại để theo dõi tình trạng bảng thống kê."""
    logger.error("stats_rollup_write_failed", table=table, **context)

    try:
        client = get_redis_client()
        key = f"{REDIS_KEY_PREFIX}stats_rollup_failed:{table}"
        count = await client.incr(key)

        if count == 1:
            await client.expire(key, _ROLLUP_FAILURE_WINDOW_SECONDS)
    except Exception as exc:  # noqa: BLE001 - chỉ là bộ đếm cảnh báo, không được làm hỏng lượt đối soát
        logger.warning("stats_rollup_failure_count_failed", error=exc)
        return

    if count == _ROLLUP_FAILURE_ALERT_THRESHOLD:
        details = " | ".join(f"{k}={v}" for k, v in context.items())
        await send_telegram_message(
            f"🚨 Stats rollup write failing: {table}\n"
            f"{count} failures in the last {_ROLLUP_FAILURE_WINDOW_SECONDS // 60}m - dashboard counts are "
            f"drifting.\nNext reconcile retries in 10 minutes.\n{details}"
        )


def _as_int(value: Any) -> int:
    try:
        return int(value or 0)
    except TypeError, ValueError:
        return 0


async def run_stats_query(
    sql: str | ClauseElement, params: list[Any] | None = None, *, quiet: bool = False, timeout: float = 10.0
) -> list[dict[str, Any]] | None:
    """Mọi câu của module đi qua đây (test vá hàm này). Nhận chuỗi SQL hoặc câu dựng bằng SQLAlchemy."""
    # Import lười: repositories gọi vào module này từ persist_*/get_*.
    from app.clients.databases.d1 import d1_query

    if not isinstance(sql, str):
        sql, params = compile_sql(sql)

    return await d1_query(sql, params, quiet=quiet, timeout=timeout)


# Bảng tổng hợp theo ngày (ngày VN, UTC+7) cho dashboard: theo nền tảng và theo từ khoá (khai ở generated_tables, Drizzle quản lý).
platform_daily = stats_platform_daily

keyword_daily = stats_keyword_daily

# Hôm nay / hôm qua theo giờ VN (D1 chạy giờ UTC nên cộng 7 giờ trước khi lấy ngày).
SQL_TODAY = func.date("now", "+7 hours")

SQL_YESTERDAY = func.date("now", "+7 hours", "-1 day")

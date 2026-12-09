"""Giờ và ngày Việt Nam dùng chung: một múi giờ duy nhất (VN_TZ) và vài hàm nhỏ tính ngày/giờ VN.

Ngày VN là chuỗi 'YYYY-MM-DD' theo giờ Việt Nam (UTC+7, không có giờ mùa hè). Giờ VN là chuỗi 'YYYY-MM-DDTHH'.
Các hàm theo mili giây của Worker (day_start, day_label...) nằm ở app/services/stats/rollup/helper.py, không ở đây.
"""

from __future__ import annotations

from datetime import UTC, date, datetime, timedelta
from typing import Any
from zoneinfo import ZoneInfo

VN_TZ = ZoneInfo("Asia/Ho_Chi_Minh")
DAY_SECONDS = 86_400
DAY_MS = 86_400_000


def now_vn() -> datetime:
    """Thời điểm hiện tại theo giờ VN (datetime có múi giờ VN_TZ)."""

    return datetime.now(VN_TZ)


def today_vn() -> date:
    """Ngày hiện tại theo giờ VN."""

    return datetime.now(VN_TZ).date()


def vn_day(moment: datetime | None = None) -> str:
    """Ngày VN ('YYYY-MM-DD') của một thời điểm có múi giờ; không truyền thì lấy hiện tại."""

    if moment is None:
        moment = datetime.now(UTC)

    return moment.astimezone(VN_TZ).date().isoformat()


def vn_hour(moment: datetime) -> str:
    """Giờ VN ('YYYY-MM-DDTHH') của một thời điểm có múi giờ - cùng dạng cột hour của bảng bình luận theo giờ."""

    return moment.astimezone(VN_TZ).strftime("%Y-%m-%dT%H")


def vn_midnight_utc(day: date) -> datetime:
    """00:00 giờ VN của ngày `day`, đổi sang UTC."""

    return datetime(day.year, day.month, day.day, tzinfo=VN_TZ).astimezone(UTC)


def parse_day(value: Any) -> date | None:
    """Đọc 10 ký tự đầu của giá trị (str/datetime-text) thành ngày; rỗng hoặc hỏng thì trả None."""
    text = str(value or "").strip()[:10]

    try:
        return date.fromisoformat(text)
    except ValueError:
        return None


def add_days(day: str, days: int) -> str:
    """Cộng (hoặc trừ, khi âm) `days` ngày vào một ngày 'YYYY-MM-DD'. Ngày sai định dạng thì ném ValueError."""

    return (date.fromisoformat(day) + timedelta(days=days)).isoformat()

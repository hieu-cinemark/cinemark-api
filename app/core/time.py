"""Giờ và ngày Việt Nam dùng chung: một múi giờ duy nhất (VN_TZ) và vài hàm nhỏ tính ngày/giờ VN.

Ngày VN là chuỗi 'YYYY-MM-DD' theo giờ Việt Nam (UTC+7, không có giờ mùa hè). Giờ VN là chuỗi 'YYYY-MM-DDTHH'.
Các hàm theo mili giây của Worker (day_start, day_label...) nằm ở app/domain/rollup/helper.py, không ở đây.
"""

from __future__ import annotations

from datetime import UTC, date, datetime, timedelta
from typing import Any
from zoneinfo import ZoneInfo

from sqlalchemy import func

VN_TZ = ZoneInfo("Asia/Ho_Chi_Minh")
DAY_SECONDS = 86_400
DAY_MS = 86_400_000
# Độ lệch giờ VN so với UTC dạng modifier của SQLite/D1 (D1 lưu và chạy theo UTC).
VN_PLUS_HOURS = "+7 hours"
VN_MINUS_HOURS = "-7 hours"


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


def vn_day_key(value: datetime | str | float | None = None) -> str:
    """Ngày VN ('YYYY-MM-DD') của một mốc thời gian: datetime, chuỗi ISO hoặc mili giây epoch (số). Không truyền thì lấy hiện tại.

    Chuỗi/datetime không có múi giờ được coi là UTC (cùng quy ước các cột timestamp lưu ở D1). Giá trị không đọc được
    thì ném ValueError.
    """

    if value is None:
        return vn_day()

    if isinstance(value, datetime):
        moment = value
    elif isinstance(value, (int, float)):
        moment = datetime.fromtimestamp(value / 1000, UTC)
    else:
        text = str(value).strip()

        if text.endswith(("Z", "z")):
            text = text[:-1] + "+00:00"
        moment = datetime.fromisoformat(text)

    if moment.tzinfo is None:
        moment = moment.replace(tzinfo=UTC)

    return moment.astimezone(VN_TZ).date().isoformat()


def vn_day_range_utc(from_day: str, to_day: str | None = None) -> tuple[str, str]:
    """Khoảng UTC [bắt đầu, kết thúc loại trừ) phủ các ngày VN từ `from_day` đến `to_day` (gồm cả hai đầu).

    Trả về hai chuỗi 'YYYY-MM-DDTHH:MM:SS' (UTC) để so sánh thẳng với cột timestamp (`col >= start AND col < end`) -
    không bọc cột trong hàm nên dùng được index. Không truyền `to_day` thì chỉ một ngày.
    """

    first = date.fromisoformat(from_day)
    last = date.fromisoformat(to_day or from_day)
    start = vn_midnight_utc(first)
    end = vn_midnight_utc(last + timedelta(days=1))

    return start.strftime("%Y-%m-%dT%H:%M:%S"), end.strftime("%Y-%m-%dT%H:%M:%S")


def vn_day_sql(expr: Any) -> Any:
    """Biểu thức SQL (SQLite/D1) trả ngày VN 'YYYY-MM-DD' của một cột timestamp UTC: substr(datetime(expr, VN_PLUS_HOURS), 1, 10).

    Chỉ dùng cho SELECT / GROUP BY. Lọc theo khoảng thì so cột với mốc UTC của vn_day_range_utc, đừng bọc cột trong WHERE.
    """

    return func.substr(func.datetime(expr, VN_PLUS_HOURS), 1, 10)


def vn_today_sql(offset_days: int = 0) -> Any:
    """Biểu thức SQL (SQLite/D1) trả ngày VN hôm nay 'YYYY-MM-DD' (D1 chạy giờ UTC nên cộng 7 giờ trước khi lấy ngày).
    `offset_days` lệch theo ngày: -1 là hôm qua, -7 là bảy ngày trước."""

    if offset_days == 0:
        return func.date("now", VN_PLUS_HOURS)

    return func.date("now", VN_PLUS_HOURS, f"{offset_days} days")


def vn_hour_sql(expr: Any) -> Any:
    """Biểu thức SQL (SQLite/D1) trả giờ VN 'YYYY-MM-DDTHH' của một cột timestamp UTC - cùng dạng cột hour của bảng bình luận theo giờ."""

    return func.strftime("%Y-%m-%dT%H", expr, VN_PLUS_HOURS)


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

"""Phần dùng chung của các bảng tổng hợp theo ngày (bình luận, prefix sum): ngày giờ Việt Nam và lịch tính lại.

Ngày "VN" là ngày theo giờ Việt Nam (UTC+7), dạng 'YYYY-MM-DD'. Các hàm theo mili giây (day_start, day_label)
giữ đúng cách tính của Worker để prefix sum khớp bảng tổng hợp bài do Worker ghi.
"""

from __future__ import annotations

import math
from collections.abc import Awaitable, Callable
from datetime import UTC, datetime, timedelta

from app.core.time import VN_TZ, now_vn
from app.domain.rollup.constant import NIGHTLY_DAYS, RECENT_DAYS

_VN_OFFSET_MS = 7 * 60 * 60_000
_EPOCH = datetime(1970, 1, 1, tzinfo=UTC)

RebuildDays = Callable[[list[str]], Awaitable[dict[str, int]]]


def day_start(day: str) -> int:
    """00:00 giờ VN của ngày `day`, mili giây UTC."""

    return math.floor(datetime.fromisoformat(f"{day}T00:00:00+07:00").timestamp() * 1000)


def day_label(ms: int) -> str:
    """Ngày VN của một thời điểm mili giây."""

    return (_EPOCH + timedelta(milliseconds=ms + _VN_OFFSET_MS)).date().isoformat()


def vn_days(count: int, now: datetime | None = None) -> list[str]:
    """`count` ngày VN gần nhất, mới nhất trước."""
    today = (now or now_vn()).astimezone(VN_TZ).date()

    return [(today - timedelta(days=i)).isoformat() for i in range(count)]


async def refresh_recent(rebuild_days: RebuildDays, include_yesterday: bool = True) -> dict[str, int]:
    """Lượt thường: hôm nay, thêm hôm qua khi `include_yesterday` (bài/bình luận về trễ sau nửa đêm)."""

    return await rebuild_days(vn_days(RECENT_DAYS if include_yesterday else 1))


async def refresh_nightly(rebuild_days: RebuildDays) -> dict[str, int]:
    """Lượt đêm: NIGHTLY_DAYS ngày gần nhất (nhãn liên quan gán lại muộn, dữ liệu cũ cào thêm)."""

    return await rebuild_days(vn_days(NIGHTLY_DAYS))

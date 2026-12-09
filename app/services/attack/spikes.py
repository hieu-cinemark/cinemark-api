"""Dấu hiệu A: số bình luận chê của một giờ cao bất thường so với cùng giờ đó trong 14 ngày trước.

Bất thường khi đủ cả ba (docs mục 2.4 A): chê >= ratio x trung vị cùng giờ-trong-ngày 14 ngày trước VÀ >= min_count; tỷ lệ
chê >= share_ratio x tỷ lệ chê thường (chỉ tổng tăng - bài viral - không tính). Trong ±6 giờ quanh một mốc sự kiện (premiere,
khởi chiếu...) thì vẫn ghi nhưng không "mạnh".
"""

from __future__ import annotations

from datetime import datetime, timedelta
from statistics import median
from typing import Any

from app.services.attack.signals import Signal

BASELINE_DAYS = 14
EVENT_WINDOW = timedelta(hours=6)
MIN_COUNT = 30
RATIO = 3.0
SHARE_RATIO = 1.5


def find_spikes(
    hours: list[dict[str, Any]],
    events: list[str],
    *,
    min_count: int = MIN_COUNT,
    ratio: float = RATIO,
    share_ratio: float = SHARE_RATIO,
) -> list[dict[str, Any]]:
    """hours: [{"hour": "YYYY-MM-DDTHH" giờ VN, "total", "negative"}] liên tục từng giờ (giờ trống = 0), cũ -> mới.
    events: các mốc 'YYYY-MM-DDTHH' giờ VN. Trả về list giờ tăng bất thường (kèm baseline, multiple, share, near_event,
    strong)."""
    marks = []

    for event in events:
        marks.append(datetime.fromisoformat(event))

    spikes = []

    for index in range(BASELINE_DAYS * 24, len(hours)):
        current = hours[index]
        past_hours = []  # cùng giờ-trong-ngày của 14 ngày trước

        for days_back in range(1, BASELINE_DAYS + 1):
            past_hours.append(hours[index - 24 * days_back])

        past_negatives = []
        past_total = 0

        for past in past_hours:
            past_negatives.append(past["negative"])
            past_total += past["total"]
        baseline = median(past_negatives)
        base_share = sum(past_negatives) / max(1, past_total)
        share = current["negative"] / max(1, current["total"])

        if current["negative"] < min_count or current["negative"] < ratio * max(baseline, 1):
            continue

        if share < share_ratio * base_share:
            continue

        spike_time = datetime.fromisoformat(current["hour"])
        near_event = False

        for mark in marks:
            if abs(spike_time - mark) <= EVENT_WINDOW:
                near_event = True
                break
        spikes.append(
            {
                **current,
                "baseline": baseline,
                "multiple": round(current["negative"] / max(baseline, 1), 1),
                "share": round(share, 3),
                "base_share": round(base_share, 3),
                "near_event": near_event,
                "strong": not near_event,
            }
        )

    return spikes


def spike_signal(hours: list[dict[str, Any]], events: list[str], *, since_hour: str | None = None) -> Signal:
    """Dấu hiệu A cho cửa sổ đang xét: chỉ các đợt tăng từ `since_hour` (giờ VN) trở đi. window = (giờ đầu, giờ cuối + 1) VN.
    Trả về Signal (fired=False khi không có đợt tăng nào)."""
    spikes = []

    for spike in find_spikes(hours, events):
        if not since_hour or spike["hour"] >= since_hour:
            spikes.append(spike)

    if not spikes:
        return Signal(key="spike", fired=False, strong=False, score=0.0)

    top = max(spikes, key=lambda spike: spike["multiple"])
    last = datetime.fromisoformat(max(spike["hour"] for spike in spikes)) + timedelta(hours=1)
    any_strong = False

    for spike in spikes:
        if spike["strong"]:
            any_strong = True
            break

    return Signal(
        key="spike",
        fired=True,
        strong=any_strong,
        score=top["multiple"],
        window=(min(spike["hour"] for spike in spikes), last.strftime("%Y-%m-%dT%H")),
        detail={"spikes": spikes[-24:], "series": hours[-72:]},
    )

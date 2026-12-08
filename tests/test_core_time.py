"""Kiểm tra app/core/time.py: giờ và ngày Việt Nam dùng chung."""

from __future__ import annotations

from datetime import UTC, date, datetime, timedelta

import pytest

from app.core import time as vn_time
from app.core.time import VN_TZ, add_days, now_vn, parse_day, today_vn, vn_day, vn_hour, vn_midnight_utc


def test_vn_tz_is_utc_plus_7():
    assert datetime(2026, 12, 7, 0, 0, tzinfo=UTC).astimezone(VN_TZ).utcoffset() == timedelta(hours=7)


def test_now_vn_and_today_vn_use_vn_timezone():
    assert now_vn().tzinfo is VN_TZ
    assert isinstance(today_vn(), date)


def test_today_vn_follows_vn_midnight(monkeypatch):
    class FakeDatetime(datetime):
        @classmethod
        def now(cls, tz=None):
            return datetime(2026, 12, 6, 17, 30, tzinfo=UTC).astimezone(tz)

    monkeypatch.setattr(vn_time, "datetime", FakeDatetime)
    assert vn_time.today_vn() == date(2026, 12, 7)
    assert vn_time.vn_day() == "2026-12-07"


def test_vn_day_rolls_at_vn_midnight():
    assert vn_day(datetime(2026, 10, 13, 16, 59, tzinfo=UTC)) == "2026-10-13"
    assert vn_day(datetime(2026, 10, 13, 17, 0, tzinfo=UTC)) == "2026-10-14"


def test_vn_day_accepts_any_timezone():
    assert vn_day(datetime(2026, 10, 14, 0, 30, tzinfo=VN_TZ)) == "2026-10-14"


def test_vn_hour_shifts_by_seven_hours():
    assert vn_hour(datetime(2026, 11, 17, 5, tzinfo=UTC)) == "2026-11-17T12"
    assert vn_hour(datetime(2026, 11, 17, 18, 59, tzinfo=UTC)) == "2026-11-18T01"


def test_vn_midnight_utc_is_17h_of_the_previous_day():
    assert vn_midnight_utc(date(2026, 12, 28)) == datetime(2026, 12, 27, 17, tzinfo=UTC)


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        ("2026-12-07", date(2026, 12, 7)),
        ("2026-12-07T10:00:00+00:00", date(2026, 12, 7)),
        ("  2026-12-07  ", date(2026, 12, 7)),
        (None, None),
        ("", None),
        ("không phải ngày", None),
        ("2026-13-45", None),
        (0, None),
    ],
)
def test_parse_day(value, expected):
    assert parse_day(value) == expected


def test_add_days_moves_across_month_and_year():
    assert add_days("2026-12-31", 1) == "2027-01-01"
    assert add_days("2026-03-01", -1) == "2026-02-28"
    assert add_days("2026-12-07", 0) == "2026-12-07"


def test_add_days_rejects_bad_day():
    with pytest.raises(ValueError):
        add_days("07/12/2026", 1)

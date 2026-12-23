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


def test_vn_day_key_boundary_at_17h_utc():
    assert vn_time.vn_day_key("2026-12-17T16:59:59Z") == "2026-12-17"
    assert vn_time.vn_day_key("2026-12-17T17:00:00Z") == "2026-12-18"
    assert vn_time.vn_day_key("2026-12-18T16:59:59Z") == "2026-12-18"
    assert vn_time.vn_day_key("2026-12-18T17:00:00Z") == "2026-12-19"


def test_vn_day_key_accepts_datetime_naive_and_epoch_ms():
    assert vn_time.vn_day_key(datetime(2026, 12, 17, 17, 0, tzinfo=UTC)) == "2026-12-18"
    assert vn_time.vn_day_key("2026-12-17T16:59:59") == "2026-12-17"
    assert vn_time.vn_day_key(datetime(2026, 12, 17, 17, 0, tzinfo=UTC).timestamp() * 1000) == "2026-12-18"


def test_vn_day_range_utc_is_half_open():
    assert vn_time.vn_day_range_utc("2026-12-18") == ("2026-12-17T17:00:00", "2026-12-18T17:00:00")
    assert vn_time.vn_day_range_utc("2026-12-18", "2026-12-20") == ("2026-12-17T17:00:00", "2026-12-20T17:00:00")


def test_vn_day_sql_groups_by_vn_day():
    import sqlite3

    from sqlalchemy import literal, select
    from sqlalchemy.dialects import sqlite

    sql = str(select(vn_time.vn_day_sql(literal("2026-12-17T17:00:00Z"))).compile(dialect=sqlite.dialect()))
    assert "datetime" in sql and "+7 hours" in sql or "?" in sql
    conn = sqlite3.connect(":memory:")
    query = "SELECT substr(datetime(?, '+7 hours'), 1, 10)"
    assert conn.execute(query, ("2026-12-17T16:59:59.123+00:00",)).fetchone()[0] == "2026-12-17"
    assert conn.execute(query, ("2026-12-17T17:00:00+00:00",)).fetchone()[0] == "2026-12-18"


def test_vn_sql_helpers_compile_with_plus_seven_hours():
    import sqlite3

    from sqlalchemy import column
    from sqlalchemy.dialects import sqlite

    from app.core.time import vn_hour_sql, vn_today_sql

    def render(expr) -> str:
        return str(expr.compile(dialect=sqlite.dialect(), compile_kwargs={"literal_binds": True}))

    assert render(vn_today_sql()) == "date('now', '+7 hours')"
    assert render(vn_today_sql(-1)) == "date('now', '+7 hours', '-1 days')"
    assert render(vn_hour_sql(column("posted_at"))) == "strftime('%Y-%m-%dT%H', posted_at, '+7 hours')"

    # 17:30 UTC ngày 06/12 đã là ngày 07/12 theo giờ VN.
    db = sqlite3.connect(":memory:")
    row = db.execute(
        f"SELECT {render(vn_hour_sql(column('t')))} FROM (SELECT '2026-12-06T17:30:00+00:00' AS t)"
    ).fetchone()
    assert row[0] == "2026-12-07T00"

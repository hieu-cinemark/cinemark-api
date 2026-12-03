"""Mốc "có thể đã xem phim": helper, ghi nhãn, mẫu/thống kê báo cáo và script sửa dữ liệu cũ."""

from __future__ import annotations

import argparse
import asyncio
import sqlite3
from datetime import UTC, datetime

import pytest

from app.ai.domain.aspects import clamp_stage, watched_from
from app.repositories.d1 import report_data
from app.repositories.d1 import sql as d1_sql
from app.repositories.d1.watched_stage import clamped_stage_sql
from app.workers.ingest_consumer import sentiment_sweep
from scripts.jobs import fix_watched_before_release as fix


def test_watched_from_premiere_released_or_none() -> None:
    assert watched_from("2026-12-28", "2026-12-31") == datetime(2026, 12, 27, 17, tzinfo=UTC)  # premiere thắng
    assert watched_from(None, "2026-12-31") == datetime(2026, 12, 27, 17, tzinfo=UTC)  # 31/12 - 3 ngày = 28/12 VN
    assert watched_from("", "2026-12-31T00:00:00") == datetime(2026, 12, 27, 17, tzinfo=UTC)  # premiere rỗng
    assert watched_from(None, None) is None


def test_clamp_stage() -> None:
    start = watched_from(None, "2026-12-31")
    assert clamp_stage("da_xem", "2026-12-27T16:59:59+00:00", start) == "khac"
    assert clamp_stage("da_xem", "2026-12-27T17:00:00+00:00", start) == "da_xem"
    assert clamp_stage("hong", "2026-10-01T00:00:00+00:00", start) == "hong"
    assert clamp_stage("da_xem", None, start) == "da_xem"  # posted_at NULL giữ nguyên
    assert clamp_stage("da_xem", "2026-12-30T00:00:00+00:00", None) == "khac"  # phim không có ngày
    assert clamp_stage("da_xem", datetime(2026, 12, 1, tzinfo=UTC), start) == "khac"


def test_clamped_stage_sql_matches_python() -> None:
    conn = sqlite3.connect(":memory:")
    conn.executescript("CREATE TABLE m (released_at TEXT); CREATE TABLE s (premiere_date TEXT);")
    for premiere, released in ((None, "2026-12-31"), ("2026-12-28", "2026-12-31"), ("", "2026-12-31"), (None, None)):
        conn.execute("DELETE FROM m")
        conn.execute("DELETE FROM s")
        conn.execute("INSERT INTO m VALUES (?)", [released])
        conn.execute("INSERT INTO s VALUES (?)", [premiere])
        start = watched_from(premiere, released)
        for posted in ("2026-12-27T16:59:59+00:00", "2026-12-27T17:00:00+00:00", "2026-12-28T10:00:00+00:00", None):
            got = conn.execute(f"SELECT {clamped_stage_sql('?1', '?2')} FROM m, s", ["da_xem", posted]).fetchone()[0]
            assert got == clamp_stage("da_xem", posted, start), (premiere, released, posted)


@pytest.fixture
def d1(monkeypatch: pytest.MonkeyPatch) -> list[tuple[str, list]]:
    calls: list[tuple[str, list]] = []
    rows = [
        {
            "id": "c0",
            "message": "phim hay quá",
            "posted_at": "2026-10-05T01:00:00+00:00",
            "title": "Mẹ",
            "released_at": "2026-12-31",
        },
        {
            "id": "c1",
            "message": "xem rồi hay",
            "posted_at": "2026-12-30T01:00:00+00:00",
            "title": "Mẹ",
            "released_at": "2026-12-31",
        },
        {"id": "c2", "message": "không rõ ngày", "posted_at": None, "title": "Mẹ", "released_at": "2026-12-31"},
        {"id": "c3", "message": "phim vô chủ", "posted_at": "2026-10-05T01:00:00+00:00", "title": None},
    ]

    async def fake_d1_query(sql: str, params: list | None = None, **_):
        calls.append((sql, params or []))
        return rows if sql.startswith("SELECT") else []

    async def columns_ready() -> None:
        return None

    monkeypatch.setattr(sentiment_sweep, "d1_query", fake_d1_query)
    monkeypatch.setattr(d1_sql, "d1_query", fake_d1_query)
    monkeypatch.setattr(sentiment_sweep, "ensure_comment_insight_columns", columns_ready)

    async def fake_classify(messages, films=None, **_):
        return [{"sentiment": "positive", "aspects": [], "stage": "da_xem"} for _ in messages]

    monkeypatch.setattr(sentiment_sweep, "classify_comments", fake_classify)
    return calls


async def test_sweep_save_clamps_stage(d1) -> None:
    await sentiment_sweep.classify_pending(limit=10)
    select_sql = d1[0][0]
    assert "movie_measure_settings" in select_sql and "posted_at" in select_sql
    update_params = d1[1][1]
    # aspects (4 cặp), rồi audience_stage: c0 (trước mốc) -> khac, c1 (sau mốc) giữ, c2 (posted_at NULL) giữ, c3 (không phim) giữ.
    stage_pairs = update_params[8:16]
    assert stage_pairs == ["c0", "khac", "c1", "da_xem", "c2", "da_xem", "c3", "da_xem"]


def test_aspect_stats_and_sample_clamp_stage(monkeypatch: pytest.MonkeyPatch) -> None:
    async def fake_exec(stmt, **_):
        return [{"premiere_date": None, "released_at": "2026-12-31"}]

    monkeypatch.setattr(report_data, "d1_exec", fake_exec)
    rows = [
        {"id": "a", "audience_stage": "da_xem", "posted_at": "2026-10-01T00:00:00+00:00"},
        {"id": "b", "audience_stage": "da_xem", "posted_at": "2026-12-30T00:00:00+00:00"},
        {"id": "c", "audience_stage": "hong", "posted_at": "2026-10-01T00:00:00+00:00"},
        {"id": "d", "audience_stage": None, "posted_at": None},
    ]
    asyncio.run(report_data._clamp_comment_stages("m1", rows))
    assert [r["audience_stage"] for r in rows] == ["khac", "da_xem", "hong", None]


def test_prompt_has_no_watched_line_when_nobody_watched() -> None:
    from app.ai.tasks.report import _aspect_prompt_lines

    stats = {"aspects": [], "stage": {"da_xem": 0, "hong": 12, "khac": 3}, "expectation": None, "trend_days": 7}
    _, stage = _aspect_prompt_lines(stats)
    assert "Has watched" not in stage and "12" in stage


def test_fix_script_dry_run_only_counts(monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]) -> None:
    calls: list[tuple[str, list]] = []

    async def fake_movies(movie_id):
        return [
            {"id": "m1", "title": "Mẹ", "released_at": "2026-12-31", "premiere_date": None},
            {"id": "m2", "title": "Không ngày", "released_at": None, "premiere_date": None},
        ]

    async def fake_query(sql, params=None, **_):
        calls.append((sql, params))
        return [{"n": 77}]

    monkeypatch.setattr(fix, "_movies", fake_movies)
    monkeypatch.setattr(fix, "d1_query", fake_query)
    asyncio.run(fix.main(argparse.Namespace(dry_run=True, movie_id=None)))
    assert all(sql.startswith("SELECT") for sql, _ in calls) and len(calls) == 2
    assert calls[0][1] == ["m1", "2026-12-27T17:00:00+00:00"]  # phim không có ngày bị bỏ qua
    assert "comments 77, posts 77" in capsys.readouterr().out

    calls.clear()
    asyncio.run(fix.main(argparse.Namespace(dry_run=False, movie_id=None)))
    assert [sql.split()[0] for sql, _ in calls] == ["SELECT", "SELECT", "UPDATE", "UPDATE"]
    assert all(len(params) <= 100 for _, params in calls)

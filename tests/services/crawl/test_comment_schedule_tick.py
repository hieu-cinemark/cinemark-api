"""comments_tick: số bài nóng mỗi phim kẹp theo nền tảng, và ghi lần chạy gần nhất của lịch."""

from __future__ import annotations

import asyncio
from datetime import datetime
from unittest.mock import AsyncMock

import pytest

from app.core.time import VN_TZ
from app.services.crawl.scheduler import comments as scheduler


@pytest.mark.parametrize(
    "top_n,platform,expected",
    [
        (None, "tiktok", 15),
        (0, "tiktok", 15),
        (1, "tiktok", 3),
        (60, "tiktok", 60),
        (100, "tiktok", 100),
        (500, "tiktok", 100),  # vượt trần thì kẹp, không còn quay về mặc định
        (100, "threads", 50),
        (500, "threads", 50),
        (20, "threads", 20),
        (1, "threads", 3),
    ],
)
def test_hot_per_movie_clamps(top_n, platform, expected):
    assert scheduler.hot_per_movie(top_n, platform) == expected


class _At(datetime):
    @classmethod
    def now(cls, tz=None):
        return datetime(2026, 12, 4, 10, 10, tzinfo=tz)


def _tick(monkeypatch, rows, mark):
    monkeypatch.setattr(scheduler, "comment_round_done", {})
    monkeypatch.setattr(scheduler, "list_comment_crawl_schedules", AsyncMock(return_value=rows))
    monkeypatch.setattr(scheduler, "mark_comment_crawl_schedule_triggered", mark)
    spawned = []
    monkeypatch.setattr(scheduler, "spawn", lambda coro: (spawned.append(coro), coro.close()))
    monkeypatch.setattr(scheduler, "now_vn", lambda: _At.now(VN_TZ))
    asyncio.run(scheduler.comments_tick())
    return spawned


def test_tick_writes_last_triggered(monkeypatch):
    mark = AsyncMock()
    rows = [
        {"platform": "tiktok", "enabled": True, "top_n": 40, "run_time": "08:00"},
        {"platform": "threads", "enabled": False, "top_n": 40, "run_time": "08:00"},
    ]
    spawned = _tick(monkeypatch, rows, mark)
    assert len(spawned) == 1
    mark.assert_awaited_once()
    assert mark.await_args.args[0] == "tiktok"
    assert mark.await_args.args[1].startswith("2026-12-04T") and len(mark.await_args.args[1]) == 16


def test_tick_survives_mark_failure(monkeypatch):
    rows = [{"platform": "tiktok", "enabled": True, "top_n": 40, "run_time": "08:00"}]
    spawned = _tick(monkeypatch, rows, AsyncMock(side_effect=RuntimeError("db down")))
    assert len(spawned) == 1

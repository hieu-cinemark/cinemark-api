"""Kênh Threads trong source_pages: chuẩn hoá đường dẫn, lịch giãn cách, nạp hàng đợi spider-hub."""

import asyncio
import json
import time
from datetime import UTC, datetime, timedelta

import pytest

from app.core.errors import ValidationError
from app.services.crawl.sources import source_pages, threads_channels

NOW = datetime(2026, 11, 13, 12, tzinfo=UTC)


def test_threads_url_normalised():
    assert source_pages.is_threads_url("https://www.threads.net/@Kenh.Phim/post/ABC?x=1")
    assert source_pages.normalize_threads_url("threads.com/@Kenh.Phim/post/ABC") == "https://www.threads.com/@kenh.phim"
    assert not source_pages.is_threads_url("https://www.facebook.com/kenh")
    with pytest.raises(ValidationError):
        source_pages.normalize_threads_url("https://www.threads.com/kenh")


def test_handle_from_post_url():
    assert threads_channels.handle_from_post_url("https://www.threads.com/@Ab.c/post/XYZ") == "ab.c"
    assert threads_channels.handle_from_post_url("https://www.threads.com/@abc") is None


def test_quiet_channels_back_off():
    film = {"movie_id": "m", "last_queued_at": (NOW - timedelta(hours=7)).isoformat(), "quiet_runs": 0}
    shared = {**film, "movie_id": None}
    assert threads_channels._due(film, NOW)
    assert not threads_channels._due(shared, NOW)  # kênh chung: gấp đôi
    assert not threads_channels._due({**film, "quiet_runs": 1}, NOW)
    assert threads_channels._due({"last_queued_at": None}, NOW)


class FakeRedis:
    def __init__(self, queued=0, last=None):
        self.list = ["x"] * queued
        self.last = last or {}

    async def llen(self, key):
        return len(self.list)

    async def lpush(self, key, value):
        self.list.insert(0, value)

    async def get(self, key):
        url = key.split("threads_channel_last:", 1)[1]
        return json.dumps(self.last[url]) if url in self.last else None


@pytest.fixture
def world(monkeypatch):
    redis = FakeRedis(
        last={
            "https://www.threads.com/@b": {
                "status": "ok",
                "stop_reason": "since",
                "at": NOW.timestamp() - 86400,
                "new": 3,
            }
        }
    )
    rows = [
        {"id": "a", "url": "https://www.threads.com/@a", "movie_id": None, "last_queued_at": None, "quiet_runs": 0},
        {"id": "b", "url": "https://www.threads.com/@b", "movie_id": None, "last_queued_at": None, "quiet_runs": 2},
        {
            "id": "c",
            "url": "https://www.threads.com/@c",
            "movie_id": None,
            "last_queued_at": NOW.isoformat(),
            "quiet_runs": 0,
        },
    ]
    updates: list[tuple] = []

    async def fake_exec(stmt, **_):
        return [dict(r) for r in rows]

    async def fake_set(column, values):
        for source_id, value in values.items():
            updates.append((source_id, {column: value}))

        return True

    async def noop(*a, **k):
        return None

    monkeypatch.setattr(threads_channels, "get_redis_client", lambda: redis)
    monkeypatch.setattr(threads_channels, "d1_exec", fake_exec)
    monkeypatch.setattr(threads_channels, "_set_column_batch", fake_set)
    monkeypatch.setattr(threads_channels, "enqueue_published", noop)
    monkeypatch.setattr(threads_channels.settings, "threads_channels_enabled", True)

    async def target(name):
        return {"threads_channels_queue_target": 4, "threads_channels_continuous": True}[name]

    monkeypatch.setattr(threads_channels, "crawl_setting", target)
    return redis, updates


def test_fill_queues_due_channels_with_narrow_window(world):
    redis, updates = world
    assert asyncio.run(threads_channels.fill_queue(NOW)) == 2
    requests = [json.loads(raw) for raw in redis.list]
    by_url = {r["page_url"]: r for r in requests}
    assert set(by_url) == {"https://www.threads.com/@a", "https://www.threads.com/@b"}
    assert by_url["https://www.threads.com/@a"]["since_days"] == threads_channels.SINCE_DAYS
    assert by_url["https://www.threads.com/@b"]["since_days"] == 3  # lần trước xong 1 ngày trước + 2
    assert all(r["type"] == "threads_channel" and r["keyword_id"] is None for r in requests)
    # Lần đọc trước của @b có bài mới -> quiet_runs về 0.
    assert ("b", {"quiet_runs": 0}) in updates
    assert ("a", {"last_queued_at": NOW.isoformat()}) in updates
    assert ("b", {"last_queued_at": NOW.isoformat()}) in updates


def test_continuous_mode_reads_oldest_channel_after_due_ones(world, monkeypatch):
    redis, _ = world
    # @c chưa tới hạn (đọc 2 giờ trước, lịch 6 giờ) nhưng đã quá min_gap 60 phút -> chạy liên tục thì đọc tiếp.
    rows_c = {"last_queued_at": (NOW - timedelta(hours=2)).isoformat()}

    async def fake_exec(stmt, **_):
        base = [
            {"id": "a", "url": "https://www.threads.com/@a", "movie_id": None, "last_queued_at": None, "quiet_runs": 0},
            {"id": "c", "url": "https://www.threads.com/@c", "movie_id": None, "quiet_runs": 0, **rows_c},
        ]
        return base

    monkeypatch.setattr(threads_channels, "d1_exec", fake_exec)
    assert asyncio.run(threads_channels.fill_queue(NOW)) == 2
    assert json.loads(redis.list[0])["page_url"] == "https://www.threads.com/@c"  # lpush: xếp sau cùng nằm đầu

    async def switch_off(name):
        return {"threads_channels_queue_target": 4, "threads_channels_continuous": False}[name]

    redis.list.clear()
    monkeypatch.setattr(threads_channels, "crawl_setting", switch_off)
    assert asyncio.run(threads_channels.fill_queue(NOW)) == 1  # tắt: chỉ kênh tới hạn


def test_full_queue_adds_nothing(world, monkeypatch):
    redis, _ = world
    redis.list = ["x"] * 4
    assert asyncio.run(threads_channels.fill_queue(NOW)) == 0


def test_fill_queue_keeps_order_and_limits_per_tick(world, monkeypatch):
    redis, _ = world
    rows = []

    for i in range(30):
        rows.append(
            {
                "id": f"s{i:02d}",
                "url": f"https://www.threads.com/@u{i:02d}",
                "movie_id": None,
                "last_queued_at": f"2026-11-01T00:{i:02d}:00+00:00",
                "quiet_runs": 0,
            }
        )

    async def fake_exec(stmt, **_):
        return [dict(r) for r in rows]

    async def big_target(name):
        return {"threads_channels_queue_target": 100, "threads_channels_continuous": False}[name]

    monkeypatch.setattr(threads_channels, "d1_exec", fake_exec)
    monkeypatch.setattr(threads_channels, "crawl_setting", big_target)
    assert asyncio.run(threads_channels.fill_queue(NOW)) == threads_channels.MAX_QUEUE_PER_TICK
    pages = [json.loads(raw)["page_url"] for raw in reversed(redis.list)]  # lpush: đảo lại thành thứ tự xếp
    assert pages == [f"https://www.threads.com/@u{i:02d}" for i in range(threads_channels.MAX_QUEUE_PER_TICK)]


def test_tick_with_slow_d1_stays_within_budget(monkeypatch):
    """320 kênh, mỗi lần gọi D1 trễ 0.3 s, Redis trễ 0.01 s: nhịp phải xong dưới 10 s và ít lần gọi D1."""
    delay = 0.3
    calls = {"d1": 0, "keyword": 0}
    channels = []

    for i in range(320):
        channels.append(
            {
                "id": f"s{i}",
                "url": f"https://www.threads.com/@u{i}",
                "movie_id": f"m{i % 10}" if i % 2 == 0 else None,
                "last_queued_at": None,
                "quiet_runs": 0,
                "page_id": None,
            }
        )
    last = {}

    for i in range(20):  # 20 kênh có lần đọc trước không bài mới -> cần tăng quiet_runs
        last[f"https://www.threads.com/@u{i}"] = {"status": "ok", "new": 0}

    class SlowRedis(FakeRedis):
        async def get(self, key):
            await asyncio.sleep(0.01)

            return await super().get(key)

    async def slow_exec(stmt, **_):
        calls["d1"] += 1
        await asyncio.sleep(delay)
        text = str(stmt)

        if text.startswith("SELECT source_pages") or "FROM source_pages" in text:
            return [dict(c) for c in channels]

        if "FROM movies" in text:
            return [{"id": f"m{i}", "title": f"Phim {i}"} for i in range(10)]

        return [{}]

    async def slow_keyword(movie_id, platform, title):
        calls["keyword"] += 1
        calls["d1"] += 2
        await asyncio.sleep(delay * 2)

        return {"id": f"kw_{movie_id}"}

    async def noop(*a, **k):
        return None

    async def target(name):
        return {"threads_channels_queue_target": 20, "threads_channels_continuous": False}[name]

    monkeypatch.setattr(threads_channels, "get_redis_client", lambda: SlowRedis(last=last))
    monkeypatch.setattr(threads_channels, "d1_exec", slow_exec)
    monkeypatch.setattr(threads_channels, "get_or_create_keyword", slow_keyword)
    monkeypatch.setattr(threads_channels, "enqueue_published", noop)
    monkeypatch.setattr(threads_channels.settings, "threads_channels_enabled", True)
    monkeypatch.setattr(threads_channels, "crawl_setting", target)

    started = time.monotonic()
    queued = asyncio.run(threads_channels.fill_queue(NOW))
    elapsed = time.monotonic() - started

    assert queued == 20
    assert elapsed < 10
    assert calls["keyword"] <= 10  # mỗi phim 1 lần dù nhiều kênh
    # Cũ: 1 + 20 UPDATE + 20 x (1 tên + 2 từ khoá + 1 last_queued_at) ~ 100 lần. Mới: danh sách + quiet_runs + tên + last_queued_at + từ khoá.
    assert calls["d1"] <= 3 + 3 * calls["keyword"] + 1

"""Job gợi ý phim: giữ trạng thái, điền chỗ trống, giới hạn số lần gọi chi tiết TMDB (mock TMDB và D1, không mạng)."""

import json
from datetime import UTC, date, datetime, timedelta

import pytest

from app.core.config import settings
from app.services.movies import movie_suggestions as job

TODAY = date(2026, 12, 18)


def calendar_item(tmdb_id, title, day="2026-12-25"):
    return {"id": tmdb_id, "title": title, "original_title": title, "release_date": day, "genre_ids": [27]}


DETAIL = {
    "runtime": 100,
    "genres": [{"id": 27}],
    "origin_country": ["VN"],
    "credits": {"cast": [{"name": "A", "order": 0}], "crew": [{"name": "Đạo diễn", "job": "Director"}]},
    "release_dates": {
        "results": [
            {"iso_3166_1": "VN", "release_dates": [{"release_date": "2026-12-25", "type": 3, "certification": "C16"}]}
        ]
    },
}


class FakeWorld:
    def __init__(self, monkeypatch, calendar, existing=None, tracked=None):
        self.calendar = calendar
        self.existing = existing or {}
        self.tracked = tracked or []
        self.detail_calls = []
        self.calendar_args = None
        self.upserted = []
        self.filled = []
        monkeypatch.setattr(job.tmdb, "release_calendar", self.release_calendar)
        monkeypatch.setattr(job.tmdb, "movie_brief", self.movie_brief)
        monkeypatch.setattr(job.repo, "load_existing", self.load_existing)
        monkeypatch.setattr(job.repo, "load_tracked_movies", self.load_tracked)
        monkeypatch.setattr(job.repo, "upsert_suggestions", self.upsert)
        monkeypatch.setattr(job.repo, "fill_movie", self.fill)

    async def release_calendar(self, start, end, **kwargs):
        self.calendar_args = (start, end, kwargs)
        return self.calendar

    async def movie_brief(self, tmdb_id, **_):
        self.detail_calls.append(tmdb_id)
        return DETAIL

    async def load_existing(self, ids):
        return {key: value for key, value in self.existing.items() if key in ids}

    async def load_tracked(self):
        return self.tracked

    async def upsert(self, rows):
        self.upserted.extend(rows)
        return True

    async def fill(self, movie_id, values):
        self.filled.append((movie_id, values))
        return sorted(values)


@pytest.fixture(autouse=True)
def _settings(monkeypatch):
    monkeypatch.setattr(settings, "movie_suggestions_past_days", 30)
    monkeypatch.setattr(settings, "movie_suggestions_future_days", 180)
    monkeypatch.setattr(settings, "movie_suggestions_tmdb_cap", 150)
    monkeypatch.setattr(settings, "movie_suggestions_max_pages", 10)


async def test_window_and_page_cap_are_passed_to_tmdb(monkeypatch):
    world = FakeWorld(monkeypatch, [])
    await job.run_once(today=TODAY)
    start, end, kwargs = world.calendar_args
    assert start == date(2026, 11, 18)
    assert end == date(2027, 6, 16)
    assert kwargs["region"] == "VN"
    assert kwargs["max_pages"] == 10


async def test_new_row_has_tmdb_fields_and_pending_status(monkeypatch):
    world = FakeWorld(monkeypatch, [calendar_item(1, "Phim Mới")])
    summary = await job.run_once(today=TODAY)
    row = world.upserted[0]
    assert row["id"] == "tmdb:1"
    assert row["source"] == "tmdb"
    assert row["source_id"] == "1"
    assert row["tmdb_id"] == 1
    assert row["status"] == "pending"
    assert row["age_rating"] == "T16"
    assert row["distributor"] is None
    assert row["title_key"] == "phimmoi"
    assert row["tmdb_synced_at"] is not None
    assert summary["detail_calls"] == 1


async def test_tmdb_cap_is_respected(monkeypatch):
    monkeypatch.setattr(settings, "movie_suggestions_tmdb_cap", 2)
    calendar = [calendar_item(i, f"Phim {i}") for i in range(1, 6)]
    world = FakeWorld(monkeypatch, calendar)
    summary = await job.run_once(today=TODAY)
    assert world.detail_calls == [1, 2]
    assert summary["detail_calls"] == 2
    assert len(world.upserted) == 5
    assert world.upserted[3]["tmdb_synced_at"] is None


async def test_recent_detail_is_not_refetched_and_is_kept(monkeypatch):
    recent = datetime.now(UTC) - timedelta(days=2)
    old = datetime.now(UTC) - timedelta(days=9)
    existing = {
        "tmdb:1": {
            "id": "tmdb:1",
            "first_seen_at": "t0",
            "tmdb_synced_at": recent.isoformat(),
            "director": "Giữ lại",
            "status": "pending",
        },
        "tmdb:2": {"id": "tmdb:2", "first_seen_at": "t0", "tmdb_synced_at": old.isoformat(), "status": "pending"},
    }
    world = FakeWorld(monkeypatch, [calendar_item(1, "A"), calendar_item(2, "B")], existing=existing)
    await job.run_once(today=TODAY)
    assert world.detail_calls == [2]
    assert world.upserted[0]["director"] == "Giữ lại"
    assert world.upserted[0]["first_seen_at"] == "t0"


async def test_dismissed_and_followed_status_are_kept(monkeypatch):
    existing = {
        "tmdb:1": {"id": "tmdb:1", "first_seen_at": "t0", "status": "dismissed"},
        "tmdb:2": {"id": "tmdb:2", "first_seen_at": "t0", "status": "followed"},
    }
    tracked = [{"id": "m1", "title": "Phim Một", "slug": "phim-mot", "released_at": "2026-12-25"}]
    world = FakeWorld(
        monkeypatch, [calendar_item(1, "Phim Một"), calendar_item(2, "Phim Hai")], existing=existing, tracked=tracked
    )
    await job.run_once(today=TODAY)
    by_id = {row["id"]: row for row in world.upserted}
    assert by_id["tmdb:1"]["status"] == "dismissed"
    assert by_id["tmdb:1"]["movie_id"] == "m1"
    assert by_id["tmdb:2"]["status"] == "followed"


async def test_matched_movie_gets_empty_fields_filled_and_conflicts_recorded(monkeypatch):
    tracked = [
        {
            "id": "m1",
            "title": "Phim Một",
            "slug": "phim-mot",
            "released_at": "2026-12-20",
            "age_rating": "T13",
            "director": "Người đã nhập",
            "origin": None,
            "genre": None,
            "cast": None,
            "poster_url": "",
            "description": None,
        }
    ]
    world = FakeWorld(monkeypatch, [calendar_item(1, "Phim Một")], tracked=tracked)
    summary = await job.run_once(today=TODAY)
    movie_id, values = world.filled[0]
    assert movie_id == "m1"
    assert "director" not in values
    assert "released_at" not in values
    assert "age_rating" not in values
    assert values["origin"] == "vn"
    assert values["genre"] == "horror"
    assert json.loads(values["cast"]) == ["A"]
    row = world.upserted[0]
    assert row["status"] == "followed"
    assert row["movie_id"] == "m1"
    assert summary["items"][0]["filled"] == sorted(values)
    conflicts = json.loads(row["conflicts_json"])
    assert conflicts["released_at"] == {"current": "2026-12-20", "suggested": "2026-12-25"}
    assert conflicts["age_rating"] == {"current": "T13", "suggested": "T16"}
    assert summary["filled_movies"] == 1


async def test_dry_run_writes_nothing(monkeypatch):
    tracked = [{"id": "m1", "title": "Phim Một", "slug": "phim-mot", "released_at": None}]
    world = FakeWorld(monkeypatch, [calendar_item(1, "Phim Một")], tracked=tracked)
    summary = await job.run_once(dry_run=True, today=TODAY)
    assert world.upserted == []
    assert world.filled == []
    assert summary["items"][0]["movie_id"] == "m1"
    assert "origin" in summary["items"][0]["filled"]


async def test_limit_and_one_movie_failing_does_not_stop_others(monkeypatch):
    calendar = [calendar_item(1, "A"), {"id": 2, "title": "B", "release_date": "2026-12-26"}, calendar_item(3, "C")]
    world = FakeWorld(monkeypatch, calendar)
    real = world.movie_brief

    async def failing(tmdb_id, **kwargs):
        if tmdb_id == 1:
            raise RuntimeError("TMDB down")
        return await real(tmdb_id, **kwargs)

    monkeypatch.setattr(job.tmdb, "movie_brief", failing)
    await job.run_once(today=TODAY)
    assert len(world.upserted) == 3
    assert world.upserted[0]["tmdb_synced_at"] is None
    limited = await job.run_once(today=TODAY, limit=1)
    assert limited["processed"] == 1


async def test_items_outside_window_are_dropped(monkeypatch):
    calendar = [
        calendar_item(1, "Quá cũ", "2026-01-01"),
        calendar_item(2, "Quá xa", "2028-01-01"),
        calendar_item(3, "Đúng"),
    ]
    world = FakeWorld(monkeypatch, calendar)
    await job.run_once(today=TODAY)
    assert [row["id"] for row in world.upserted] == ["tmdb:3"]


async def test_unchanged_rows_are_not_written_again(monkeypatch):
    recent = datetime.now(UTC) - timedelta(days=1)
    first = FakeWorld(monkeypatch, [calendar_item(1, "Phim A")])
    await job.run_once(today=TODAY)
    stored = dict(first.upserted[0])
    stored["tmdb_synced_at"] = recent.isoformat()
    stored["updated_at"] = "cũ"
    second = FakeWorld(monkeypatch, [calendar_item(1, "Phim A")], existing={"tmdb:1": stored})
    summary = await job.run_once(today=TODAY)
    assert second.detail_calls == []
    assert second.upserted == []
    assert summary["rows_written"] == 0


async def test_fill_that_changes_nothing_is_not_counted(monkeypatch):
    tracked = [{"id": "m1", "title": "Phim Một", "slug": "phim-mot", "released_at": None}]
    world = FakeWorld(monkeypatch, [calendar_item(1, "Phim Một")], tracked=tracked)

    async def nothing_changed(movie_id, values):
        return []

    monkeypatch.setattr(job.repo, "fill_movie", nothing_changed)
    summary = await job.run_once(today=TODAY)
    assert summary["filled_movies"] == 0
    assert summary["items"][0]["filled"] == []
    assert world.upserted[0]["movie_id"] == "m1"

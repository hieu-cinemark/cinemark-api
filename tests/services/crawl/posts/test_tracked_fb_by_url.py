"""Bài booking Facebook theo link: gửi dòng url + keyword_id, ghi mã bài vào dòng theo dõi, cào bình luận khi số tăng, và
lịch 8 giờ một lượt."""

import asyncio
import json
from datetime import datetime
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from app.core.time import VN_TZ
from app.domain.platforms import get_post_mapper
from app.repositories.d1 import sql as d1_sql
from app.repositories.d1.movies import keywords as keyword_repo
from app.services.crawl.posts import comment_planner, tracked_posts
from app.workers.ingest_consumer import main as ingest
from app.workers.scheduler import refresh

PHOTO_URL = "https://www.facebook.com/photo?fbid=1187956100761306"


def _row(row_id: str, url: str, **extra) -> dict:
    return {
        "id": row_id,
        "platform": "facebook",
        "crawlable": 1,
        "movie_id": "m1",
        "movie_title": "Phim",
        "external_id": None,
        "url": url,
        **extra,
    }


def test_unmatched_rows_join_post_metrics_job(monkeypatch):
    rows = [_row("a", PHOTO_URL), _row("b", PHOTO_URL, movie_id="m1")]
    updates = []

    async def d1(sql, params=None, **kwargs):
        updates.append((sql, params))
        return []

    redis = SimpleNamespace(lpush=AsyncMock(), lrange=AsyncMock(return_value=[]))
    monkeypatch.setattr(tracked_posts, "_active_rows", AsyncMock(return_value=rows))
    monkeypatch.setattr(tracked_posts, "get_redis_client", lambda: redis)
    monkeypatch.setattr(tracked_posts, "_keyword_id", AsyncMock(return_value="kw1"))
    monkeypatch.setattr(tracked_posts, "any_or_disabled_keyword_id", AsyncMock(return_value="kw1"))
    monkeypatch.setattr(tracked_posts, "crawl_setting", AsyncMock(return_value=False))
    monkeypatch.setattr(tracked_posts, "queue_tracked_comments", AsyncMock(return_value=0))
    monkeypatch.setattr(d1_sql, "d1_query", d1)

    stats = asyncio.run(tracked_posts.run_refresh())

    job = json.loads(redis.lpush.await_args.args[1])
    assert job["posts"] == [{"url": PHOTO_URL, "keyword_id": "kw1"}]  # hai dòng cùng link chỉ gửi một lần
    assert stats["facebook_url_posts"] == 1
    assert stats["facebook_unmatched"] == 2
    sql, _ = updates[-1]
    assert sql.startswith("UPDATE tracked_posts SET last_queued_at")
    assert "tracked_posts.id IN" not in sql  # mọi dòng đều đã xếp nên ghi cho cả danh sách


def _post(external_id: str, **extra) -> dict:
    return {
        "id": f"p{external_id}",
        "external_id": external_id,
        "url": f"https://www.facebook.com/x/posts/{external_id}",
        "movie_id": "m1",
        "reply_count": 3,
        "comments_crawled_at": None,
        "comments_crawled_replies": None,
        "comments_queued_at": None,
        **extra,
    }


def _setup_comments(monkeypatch, rows):
    publish = AsyncMock(return_value=True)

    async def d1(sql, params=None, **kwargs):
        if sql.startswith("SELECT"):
            return rows
        return []

    monkeypatch.setattr(d1_sql, "d1_query", d1)
    monkeypatch.setattr(comment_planner, "publish_comments_crawl_request", publish)

    return publish


def test_tracked_comments_only_for_new_or_grown_posts(monkeypatch):
    crawled = "2026-12-20T00:00:00+00:00"
    rows = [
        _post("1"),
        _post("2", reply_count=9, comments_crawled_at=crawled, comments_crawled_replies=9),
        _post("3", reply_count=20, comments_crawled_at=crawled, comments_crawled_replies=9),
        _post("4", comments_queued_at=datetime.now(tz=VN_TZ).isoformat()),
        _post("pfbid0abc"),
    ]
    publish = _setup_comments(monkeypatch, rows)

    assert asyncio.run(comment_planner.queue_tracked_comments(["1", "2", "3", "4"], limit=10)) == 2
    assert [call.kwargs["post_external_id"] for call in publish.await_args_list] == ["3", "1"]
    assert all(call.kwargs["access_mode"] == "anonymous" for call in publish.await_args_list)


def test_tracked_comments_are_capped(monkeypatch):
    publish = _setup_comments(monkeypatch, [_post(str(i)) for i in range(5)])

    assert asyncio.run(comment_planner.queue_tracked_comments(["0"], limit=2)) == 2
    assert publish.await_count == 2


@pytest.mark.parametrize(
    "hour,expected",
    [(5, None), (6, "06"), (13, "06"), (14, "14"), (22, "22"), (23, "22")],
)
def test_tracked_posts_run_once_per_eight_hour_slot(monkeypatch, hour, expected):
    claim, jobs = _tick(monkeypatch, hour, taken=set())

    if expected is None:
        claim.assert_not_awaited()
        assert jobs == []
    else:
        assert claim.await_args.args[0] == f"tracked_posts:2026-12-28:{expected}"
        assert len(jobs) == 1


def _tick(monkeypatch, hour: int, *, taken: set) -> tuple[AsyncMock, list]:
    """Một nhịp scheduler lúc `hour` giờ; `taken` là các khoá đã có lượt giành. Trả về mock claim và cờ daily đã chạy."""

    async def claim_key(name, ttl, value):
        if name in taken:
            return False
        taken.add(name)

        return True

    claim = AsyncMock(side_effect=claim_key)
    jobs = []

    async def run(daily):
        jobs.append(daily)

    monkeypatch.setattr(refresh, "now_vn", lambda: datetime(2026, 12, 28, hour, 30, tzinfo=VN_TZ))
    monkeypatch.setattr(refresh, "claim", claim)
    monkeypatch.setattr(refresh, "_run_tracked_posts", run)
    monkeypatch.setattr(refresh, "spawn", _drive)
    monkeypatch.setattr(tracked_posts, "is_running", lambda: False)

    asyncio.run(refresh.tracked_posts_tick())

    return claim, jobs


def _drive(coro) -> None:
    """Chạy coroutine không có await thật tới hết (thay cho spawn trong test)."""
    with pytest.raises(StopIteration):
        coro.send(None)


def test_daily_part_runs_only_once_a_day(monkeypatch):
    taken: set = set()
    ran = []

    for hour in (6, 7, 14, 22):
        _, jobs = _tick(monkeypatch, hour, taken=taken)
        ran.extend(jobs)

    assert ran == [True, False, False]


def test_daily_part_catches_up_after_late_start(monkeypatch):
    _, jobs = _tick(monkeypatch, 15, taken=set())

    assert jobs == [True]


def test_non_daily_run_includes_tiktok_but_skips_page_feed(monkeypatch):
    rows = [
        _row("a", "https://www.facebook.com/pagea/posts/1"),
        {**_row("t", "https://www.tiktok.com/@x/video/1"), "platform": "tiktok"},
    ]
    updates = []

    async def d1(sql, params=None, **kwargs):
        updates.append((sql, params))
        return []

    tiktok = AsyncMock(return_value=set())
    publish = AsyncMock()
    monkeypatch.setattr(tracked_posts, "_active_rows", AsyncMock(return_value=rows))
    monkeypatch.setattr(
        tracked_posts, "get_redis_client", lambda: SimpleNamespace(lpush=AsyncMock(), lrange=AsyncMock(return_value=[]))
    )
    monkeypatch.setattr(tracked_posts, "_keyword_id", AsyncMock(return_value="kw1"))
    monkeypatch.setattr(tracked_posts, "any_or_disabled_keyword_id", AsyncMock(return_value="kw1"))
    monkeypatch.setattr(tracked_posts, "crawl_setting", AsyncMock(return_value=True))
    monkeypatch.setattr(tracked_posts, "queue_tracked_comments", AsyncMock(return_value=0))
    monkeypatch.setattr(tracked_posts, "_queue_tiktok", tiktok)
    monkeypatch.setattr(tracked_posts, "_queue_facebook_page_feeds", publish)
    monkeypatch.setattr(d1_sql, "d1_query", d1)

    asyncio.run(tracked_posts.run_refresh(daily=False))

    tiktok.assert_awaited_once()
    publish.assert_not_awaited()
    sql, params = updates[-1]
    assert "tracked_posts.id IN" in sql
    assert json.loads(params[-1]) == ["a", "t"]

    asyncio.run(tracked_posts.run_refresh(daily=True))

    assert tiktok.await_count == 2
    publish.assert_awaited_once()


def test_fuzzy_match_is_sent_by_url_instead_of_stored_id(monkeypatch):
    rows = [_row("a", PHOTO_URL, external_id="e1", match_kind="fuzzy")]

    async def d1(sql, params=None, **kwargs):
        if sql.startswith("SELECT posts.external_id"):
            return [{"external_id": "e1", "url": "https://www.facebook.com/x/posts/e1"}]
        return []

    redis = SimpleNamespace(lpush=AsyncMock(), lrange=AsyncMock(return_value=[]))
    comments = AsyncMock(return_value=0)
    monkeypatch.setattr(tracked_posts, "_active_rows", AsyncMock(return_value=rows))
    monkeypatch.setattr(tracked_posts, "get_redis_client", lambda: redis)
    monkeypatch.setattr(tracked_posts, "_keyword_id", AsyncMock(return_value="kw1"))
    monkeypatch.setattr(tracked_posts, "any_or_disabled_keyword_id", AsyncMock(return_value="kw1"))
    monkeypatch.setattr(tracked_posts, "crawl_setting", AsyncMock(return_value=False))
    monkeypatch.setattr(tracked_posts, "queue_tracked_comments", comments)
    monkeypatch.setattr(d1_sql, "d1_query", d1)

    asyncio.run(tracked_posts.run_refresh())

    job = json.loads(redis.lpush.await_args.args[1])
    assert job["posts"] == [{"url": PHOTO_URL, "keyword_id": "kw1"}]
    assert comments.await_args.args[0] == []


def test_link_only_touches_rows_of_the_same_url(monkeypatch):
    calls = []

    async def d1(sql, params=None, **kwargs):
        calls.append((sql, params))
        return []

    monkeypatch.setattr(d1_sql, "d1_query", d1)

    asyncio.run(tracked_posts.link_tracked_post("facebook", PHOTO_URL, "99"))

    ((sql, params),) = calls
    assert "WHERE tracked_posts.platform = ? AND tracked_posts.url = ?" in sql
    assert params == ["99", "exact", "facebook", PHOTO_URL]


def test_tracked_payload_keeps_unknown_counts_as_none():
    mapper = get_post_mapper("facebook")
    payload = {"post_id": "1", "source": "tracked", "comments_count": 1, "shares_count": None}

    assert mapper(payload)["repost_count"] is None
    assert mapper(payload)["reply_count"] == 1
    assert mapper({**payload, "source": "page"})["repost_count"] == 0


def test_ingest_links_new_post_to_tracked_row(monkeypatch):
    link = AsyncMock()
    monkeypatch.setattr(ingest, "_load_keyword", AsyncMock(return_value={"movie_id": "m1", "keyword": "Phim"}))
    monkeypatch.setattr(ingest, "_keep_source_post", AsyncMock())
    monkeypatch.setattr(ingest, "link_tracked_post", link)
    payload = {
        "platform": "facebook",
        "source": "tracked",
        "keyword_id": "kw1",
        "tracked_url": PHOTO_URL,
        "post_id": "1187956744094575",
        "message": "Phim hay quá",
        "timestamp": 1798430806,
    }

    asyncio.run(ingest.handle_post(payload))

    link.assert_awaited_once_with("facebook", PHOTO_URL, "1187956744094575")


def test_pending_metrics_job_is_not_queued_twice(monkeypatch):
    updates = []

    async def d1(sql, params=None, **kwargs):
        updates.append((sql, params))
        return []

    pending = json.dumps({"type": "post_metrics", "priority": "tracked"})
    redis = SimpleNamespace(lpush=AsyncMock(), lrange=AsyncMock(return_value=[pending]))
    monkeypatch.setattr(tracked_posts, "_active_rows", AsyncMock(return_value=[_row("a", PHOTO_URL)]))
    monkeypatch.setattr(tracked_posts, "get_redis_client", lambda: redis)
    monkeypatch.setattr(tracked_posts, "any_or_disabled_keyword_id", AsyncMock(return_value="kw1"))
    monkeypatch.setattr(tracked_posts, "crawl_setting", AsyncMock(return_value=False))
    monkeypatch.setattr(tracked_posts, "queue_tracked_comments", AsyncMock(return_value=0))
    monkeypatch.setattr(d1_sql, "d1_query", d1)

    stats = asyncio.run(tracked_posts.run_refresh(daily=False))

    redis.lpush.assert_not_awaited()
    assert stats["facebook_metrics_skipped_pending"] == 1
    assert "facebook_metrics_posts" not in stats
    assert "facebook_url_posts" not in stats
    _, params = updates[-1]
    assert json.loads(params[-1]) == []  # chưa xếp được nên không ghi last_queued_at


@pytest.mark.parametrize("existing", [[], [{"id": "kw_old"}]])
def test_url_row_keyword_reuses_existing_or_creates_disabled(monkeypatch, existing):
    inserts = []

    async def d1(sql, params=None, **kwargs):
        if sql.startswith("SELECT keywords.id"):
            return existing

        if sql.startswith("SELECT movies.title"):
            return [{"title": "Phim"}]
        inserts.append((sql, params))
        return []

    monkeypatch.setattr(d1_sql, "d1_query", d1)

    keyword_id = asyncio.run(keyword_repo.any_or_disabled_keyword_id("m1", "facebook"))

    if existing:
        assert keyword_id == "kw_old"
        assert inserts == []
    else:
        ((sql, params),) = inserts
        assert sql.startswith("INSERT INTO keywords")
        columns = sql.split("(", 1)[1].split(")", 1)[0].split(", ")
        values = dict(zip(columns, params, strict=True))
        assert values["id"] == keyword_id
        assert values["enabled"] == 0
        assert values["keyword"] == "Phim"


def test_tracked_photo_without_reactions_keeps_stored_likes():
    mapper = get_post_mapper("facebook")

    assert mapper({"post_id": "1", "source": "tracked", "reactions_count": None})["like_count"] is None
    assert mapper({"post_id": "1", "source": "page", "reactions_count": None})["like_count"] == 0

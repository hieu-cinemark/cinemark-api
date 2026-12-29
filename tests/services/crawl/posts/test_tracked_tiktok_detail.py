"""Bài booking TikTok: một job post_detail vào hàng đợi TikTok của spider-hub mỗi lượt, ingest lưu bài tracked và ghi mã bài."""

import asyncio
import json
from types import SimpleNamespace
from unittest.mock import AsyncMock

from app.clients.utils import crawl_queues as queues
from app.domain.platforms import get_post_mapper
from app.repositories.d1 import sql as d1_sql
from app.services.crawl.posts import tracked_posts
from app.workers.ingest_consumer import main as ingest

VIDEO_URL = "https://www.tiktok.com/@khen/video/111"
SHORT_URL = "https://vt.tiktok.com/ZSabc/"


def _row(row_id: str, url: str, **extra) -> dict:
    return {
        "id": row_id,
        "platform": "tiktok",
        "crawlable": 1,
        "movie_id": "m1",
        "movie_title": "Phim",
        "external_id": None,
        "url": url,
        **extra,
    }


def _setup(monkeypatch, rows: list, *, pending: list | None = None, keyword_id: str | None = "kw1"):
    """D1 và Redis giả. Trả về (redis, các câu UPDATE)."""
    updates = []

    async def d1(sql, params=None, **kwargs):
        updates.append((sql, params))

        return []

    redis = SimpleNamespace(lpush=AsyncMock(), lrange=AsyncMock(return_value=pending or []))
    monkeypatch.setattr(tracked_posts, "_active_rows", AsyncMock(return_value=rows))
    monkeypatch.setattr(tracked_posts, "get_redis_client", lambda: redis)
    monkeypatch.setattr(tracked_posts, "any_or_disabled_keyword_id", AsyncMock(return_value=keyword_id))
    monkeypatch.setattr(d1_sql, "d1_query", d1)

    return redis, updates


def test_every_run_queues_one_post_detail_job(monkeypatch):
    rows = [
        _row("a", VIDEO_URL, external_id="111", match_kind="exact"),
        _row("b", SHORT_URL, external_id="999", match_kind="fuzzy"),
        _row("c", SHORT_URL),
    ]
    redis, updates = _setup(monkeypatch, rows)

    stats = asyncio.run(tracked_posts.run_refresh(daily=False))

    redis.lpush.assert_awaited_once()
    key, raw = redis.lpush.await_args.args
    job = json.loads(raw)
    assert key == queues.TIKTOK_QUEUE
    assert (job["platform"], job["type"], job["priority"]) == ("tiktok", "post_detail", "tracked")
    assert job["run_id"]
    assert job["published_at"]
    assert job["posts"] == [
        {"url": VIDEO_URL, "keyword_id": "kw1", "external_id": "111"},
        {"url": SHORT_URL, "keyword_id": "kw1"},  # khớp gần đúng không gửi mã cũ; hai dòng cùng link chỉ gửi một lần
    ]
    assert stats["tiktok_detail_posts"] == 2
    _, params = updates[-1]
    assert json.loads(params[-1]) == ["a", "b", "c"]


def test_pending_post_detail_job_is_not_queued_twice(monkeypatch):
    pending = json.dumps({"type": "post_detail", "priority": "tracked"})
    redis, updates = _setup(monkeypatch, [_row("a", VIDEO_URL)], pending=[pending])

    stats = asyncio.run(tracked_posts.run_refresh(daily=False))

    redis.lpush.assert_not_awaited()
    assert stats["tiktok_detail_skipped_pending"] == 1
    _, params = updates[-1]
    assert json.loads(params[-1]) == []


def test_other_tiktok_jobs_do_not_block(monkeypatch):
    pending = json.dumps({"type": "comments", "platform": "tiktok"})
    redis, _ = _setup(monkeypatch, [_row("a", VIDEO_URL)], pending=[pending])

    asyncio.run(tracked_posts.run_refresh(daily=False))

    redis.lpush.assert_awaited_once()


def test_row_without_keyword_is_not_marked_queued(monkeypatch):
    redis, updates = _setup(monkeypatch, [_row("a", VIDEO_URL)], keyword_id=None)

    asyncio.run(tracked_posts.run_refresh(daily=True))

    redis.lpush.assert_not_awaited()
    _, params = updates[-1]
    assert json.loads(params[-1]) == []


def _payload(**extra) -> dict:
    """Message đúng dạng job post_detail của spider-hub gửi (như bài tìm theo hashtag, thêm source và tracked_url)."""

    return {
        "platform": "tiktok",
        "keyword_id": "kw1",
        "video_id": "111",
        "url": VIDEO_URL,
        "desc": "Phim hay quá mọi người ơi",
        "author_username": "khen",
        "create_time": 1798430806,
        "like_count": 5,
        "comment_count": 2,
        "share_count": 1,
        "play_count": 90,
        "source": "tracked",
        "tracked_url": SHORT_URL,
        **extra,
    }


def test_tracked_mapper_keeps_missing_counts_as_none():
    mapper = get_post_mapper("tiktok")
    missing = _payload(like_count=None, comment_count=None, share_count=None)

    assert (mapper(missing)["like_count"], mapper(missing)["reply_count"], mapper(missing)["repost_count"]) == (
        None,
        None,
        None,
    )
    assert mapper({**missing, "source": "page"})["like_count"] == 0
    assert mapper(_payload())["like_count"] == 5
    assert mapper(_payload(like_count=0))["like_count"] == 0


def test_ingest_keeps_tracked_tiktok_post_and_links_the_row(monkeypatch):
    link = AsyncMock()
    keep = AsyncMock()
    monkeypatch.setattr(ingest, "_load_keyword", AsyncMock(return_value={"movie_id": "m1", "keyword": "Phim"}))
    monkeypatch.setattr(ingest, "_keep_source_post", keep)
    monkeypatch.setattr(ingest, "link_tracked_post", link)

    asyncio.run(ingest.handle_post(_payload()))

    keep.assert_awaited_once()
    assert keep.await_args.args[5]["external_id"] == "111"
    link.assert_awaited_once_with("tiktok", SHORT_URL, "111")


def test_link_updates_the_row_of_that_platform(monkeypatch):
    calls = []

    async def d1(sql, params=None, **kwargs):
        calls.append((sql, params))

        return []

    monkeypatch.setattr(d1_sql, "d1_query", d1)

    asyncio.run(tracked_posts.link_tracked_post("tiktok", SHORT_URL, "111"))

    ((_, params),) = calls
    assert params == ["111", "exact", "tiktok", SHORT_URL]

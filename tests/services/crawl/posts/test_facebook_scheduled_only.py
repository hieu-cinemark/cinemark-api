import asyncio
import json
from datetime import date, datetime
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from app.core.time import VN_TZ
from app.repositories.d1 import sql as d1_sql
from app.services.crawl.posts import tracked_posts
from app.workers.scheduler import core, crawl_slots


@pytest.mark.parametrize(
    "background,enabled,expected",
    [(False, True, False), (False, False, False), (True, False, False), (True, True, True)],
)
def test_background_work_needs_both_switches(monkeypatch, background, enabled, expected):
    monkeypatch.setattr(core.settings, "facebook_background_crawl_enabled", background)
    schedules = AsyncMock(return_value=[{"platform": "facebook", "enabled": enabled}])
    monkeypatch.setattr(core, "list_crawl_schedules", schedules)
    assert asyncio.run(core.facebook_crawl_enabled()) is expected
    assert schedules.call_count == int(background)


def test_disabled_background_does_not_disable_the_explicit_daily_slot(monkeypatch):
    monkeypatch.setattr(core.settings, "facebook_background_crawl_enabled", False)
    monkeypatch.setattr(crawl_slots, "now_vn", lambda: AtSlot.now(VN_TZ))
    monkeypatch.setattr(
        crawl_slots,
        "list_crawl_schedules",
        AsyncMock(
            return_value=[
                {
                    "platform": "facebook",
                    "enabled": True,
                    "run_time": "19:30",
                    "nurture_before": False,
                    "nurture_after": False,
                }
            ]
        ),
    )
    claim = AsyncMock(side_effect=[True, False])
    monkeypatch.setattr(crawl_slots, "claim_crawl_slot", claim)
    jobs = []
    monkeypatch.setattr(crawl_slots, "spawn", lambda coro: (jobs.append(coro), coro.close()))
    asyncio.run(crawl_slots.crawl_tick())
    asyncio.run(crawl_slots.crawl_tick())
    assert len(jobs) == 1
    assert claim.call_args.args == ("facebook", "2026-11-04", "19:30")


def test_tracked_posts_keep_logged_out_metrics_without_background_accounts(monkeypatch):
    rows = [
        {
            "id": "known",
            "platform": "facebook",
            "crawlable": 1,
            "external_id": "e1",
            "match_kind": "exact",
            "page": "A23",
            "url": "https://www.facebook.com/a23/posts/1",
        },
        {
            "id": "new",
            "platform": "facebook",
            "crawlable": 1,
            "external_id": None,
            "page": "B",
            "url": "https://www.facebook.com/b/posts/2",
        },
    ]
    updates = []

    async def d1(sql, params=None, **kwargs):
        if sql.startswith("SELECT posts.external_id"):
            return [{"external_id": "e1", "url": "https://www.facebook.com/a23/posts/1"}]
        updates.append((sql, params))
        return []

    redis = SimpleNamespace(lpush=AsyncMock(), lrange=AsyncMock(return_value=[]))
    monkeypatch.setattr(tracked_posts, "crawl_setting", AsyncMock(return_value=False))
    monkeypatch.setattr(tracked_posts, "queue_tracked_comments", AsyncMock(return_value=0))
    monkeypatch.setattr(tracked_posts, "_active_rows", AsyncMock(return_value=rows))
    monkeypatch.setattr(d1_sql, "d1_query", d1)
    monkeypatch.setattr(tracked_posts, "get_redis_client", lambda: redis)

    stats = asyncio.run(tracked_posts.run_refresh())

    redis.lpush.assert_awaited_once()
    queue, payload = redis.lpush.await_args.args
    job = json.loads(payload)
    assert queue == tracked_posts.IDLE_QUEUE_KEY
    assert job["type"] == "post_metrics"
    assert "fallback_page_feeds" not in job
    assert stats["facebook_unmatched"] == 1
    assert len(updates) == 1
    assert json.loads(updates[0][1][1]) == ["known"]  # bài chưa được xếp lượt nào không ghi last_queued_at


class AtSlot(datetime):
    @classmethod
    def now(cls, tz=None):
        return cls(2026, 11, 4, 19, 30, tzinfo=tz)


def test_facebook_slot_crawls_without_nurture_even_with_old_flags_enabled(monkeypatch):
    keyword = {"id": "movie", "keyword": "Test movie"}
    monkeypatch.setattr(core.settings, "facebook_crawl_lanes", False)
    monkeypatch.setattr(crawl_slots, "get_enabled_keywords", AsyncMock(return_value=[keyword]))
    monkeypatch.setattr(crawl_slots, "plan_keyword_crawl", AsyncMock(return_value=([keyword], {})))
    publish = AsyncMock(return_value=True)
    nurture = AsyncMock(side_effect=AssertionError("Facebook no longer queues nurture jobs"))
    monkeypatch.setattr(crawl_slots, "publish_crawl_request", publish)
    monkeypatch.setattr(crawl_slots, "publish_nurture_request", nurture)

    class Progress(set):
        def run_id(self, identifier):
            return f"test-{identifier}"

        async def add(self, value):
            super().add(value)

    assert asyncio.run(
        crawl_slots.trigger_platform(
            "facebook",
            progress=Progress(),
            nurture_before=True,
            nurture_after=True,
        )
    )
    publish.assert_awaited_once()
    assert publish.await_args.kwargs["keyword"] == "Test movie"
    nurture.assert_not_awaited()


def test_nurture_all_only_queues_threads(monkeypatch):
    from app.api.routes.settings import general as routes

    publish = AsyncMock(return_value=True)
    monkeypatch.setattr(routes, "publish_nurture_request", publish)
    asyncio.run(routes.nurture_accounts(routes.NurtureRequest()))
    publish.assert_awaited_once()
    assert publish.await_args.args[0] == "threads"


def test_nurture_cannot_target_a_facebook_account(monkeypatch):
    from app.api.routes.settings import general as routes

    monkeypatch.setattr(routes.accounts_db, "get_account", AsyncMock(return_value={"id": 1, "platform": "facebook"}))
    publish = AsyncMock()
    monkeypatch.setattr(routes, "publish_nurture_request", publish)
    with pytest.raises(routes.ValidationError):
        asyncio.run(routes.nurture_accounts(routes.NurtureRequest(account_id=1)))
    publish.assert_not_awaited()


def test_saving_facebook_schedule_discards_old_nurture_flags(monkeypatch):
    from app.api.routes.settings import general as routes

    save = AsyncMock(
        return_value={
            "platform": "facebook",
            "run_time": "19:30",
            "enabled": True,
            "updated_at": "2026-11-04T12:30:00Z",
        }
    )
    monkeypatch.setattr(routes.config_ops, "upsert_crawl_schedule", save)
    asyncio.run(
        routes.set_crawl_schedule(
            "facebook",
            routes.CrawlScheduleUpdate(
                run_times=["19:30"],
                enabled=True,
                nurture_before=True,
                nurture_after=True,
            ),
        )
    )
    assert save.await_args.kwargs["nurture_before"] is False
    assert save.await_args.kwargs["nurture_after"] is False


# Bài booking Facebook chưa có trong D1 -> job page_feed qua Kafka


def _page_feed_rows():
    return [
        {
            "id": "new1",
            "platform": "facebook",
            "crawlable": 1,
            "movie_id": "m1",
            "movie_title": "Phim",
            "external_id": None,
            "page": "A",
            "url": "https://www.facebook.com/pagea/posts/1",
            "posted_date": "2026-12-12",
            "released_at": "2026-12-01",
        },
        {
            "id": "new2",
            "platform": "facebook",
            "crawlable": 1,
            "movie_id": "m1",
            "movie_title": "Phim",
            "external_id": None,
            "page": "A",
            "url": "https://www.facebook.com/pagea/posts/2",
            "posted_date": "2026-12-18",
            "released_at": "2026-12-01",
        },
        {
            "id": "new3",
            "platform": "facebook",
            "crawlable": 1,
            "movie_id": "m1",
            "movie_title": "Phim",
            "external_id": None,
            "page": "B",
            "url": "https://www.facebook.com/pageb/posts/3",
            "posted_date": None,
            "created_at": "2026-12-21T08:00:00Z",
            "released_at": "2099-01-01",
        },
        {
            "id": "new4",
            "platform": "facebook",
            "crawlable": 1,
            "movie_id": "m1",
            "movie_title": "Phim",
            "external_id": None,
            "page": "C",
            "url": "https://www.facebook.com/profile.php?id=61580123456789",
            "posted_date": "2026-12-20",
            "released_at": "2026-12-01",
        },
    ]


def _setup_page_feed(monkeypatch, *, enabled, pending, max_age_hours=36):
    rows = _page_feed_rows()
    publish = AsyncMock(return_value=True)

    async def d1(sql, params=None, **kwargs):
        return []

    async def setting(key):
        if key == "facebook_page_feed_max_age_hours":
            return max_age_hours

        return enabled

    monkeypatch.setattr(tracked_posts, "crawl_setting", AsyncMock(side_effect=setting))
    monkeypatch.setattr(tracked_posts, "today_vn", lambda: date(2026, 12, 22))
    monkeypatch.setattr(tracked_posts, "_active_rows", AsyncMock(return_value=rows))
    monkeypatch.setattr(
        tracked_posts, "get_redis_client", lambda: SimpleNamespace(lpush=AsyncMock(), lrange=AsyncMock(return_value=[]))
    )
    monkeypatch.setattr(tracked_posts, "_keyword_id", AsyncMock(return_value="kw1"))
    monkeypatch.setattr(tracked_posts, "any_or_disabled_keyword_id", AsyncMock(return_value="kw1"))
    monkeypatch.setattr(tracked_posts, "publish_action_request", publish)
    monkeypatch.setattr(tracked_posts, "list_pending", AsyncMock(return_value=pending))
    monkeypatch.setattr(tracked_posts, "queue_tracked_comments", AsyncMock(return_value=0))
    monkeypatch.setattr(d1_sql, "d1_query", d1)

    return publish


def test_tracked_page_feed_one_job_per_page(monkeypatch):
    publish = _setup_page_feed(monkeypatch, enabled=True, pending=[])

    stats = asyncio.run(tracked_posts.run_refresh())

    assert publish.await_count == 3
    assert all(call.kwargs["bypass_drain"] is False for call in publish.await_args_list)
    jobs = {call.args[2]["page_url"]: call.args for call in publish.await_args_list}
    platform, action, payload = jobs["https://www.facebook.com/pagea"]
    assert (platform, action) == ("facebook", "page_feed")
    assert payload["since_days"] == 12  # bài cũ nhất 12/12 -> 10 ngày + 2
    assert payload["max_pages"] == 48
    assert payload["keyword_id"] == "kw1"
    assert payload["dedupe"] == "false"
    assert payload["priority"] == "tracked"
    assert payload["page_id"] is None
    # page B: không có ngày bài, phim chưa công chiếu -> bỏ qua released_at, dùng ngày nhập sheet nhưng tối thiểu 30 ngày
    assert jobs["https://www.facebook.com/pageb"][2]["since_days"] == 32
    assert jobs["https://www.facebook.com/pageb"][2]["max_pages"] == 128
    # page kiểu profile.php?id=...: mang sẵn page_id
    profile = jobs["https://www.facebook.com/profile.php?id=61580123456789"][2]
    assert profile["page_id"] == "61580123456789"
    assert profile["since_days"] == 4
    assert stats["facebook_pages_queued"] == 3
    assert stats["facebook_unmatched"] == 4


def test_tracked_page_feed_skips_pending_page(monkeypatch):
    pending = [{"type": "page_feed", "page_url": "https://www.facebook.com/pagea"}]
    publish = _setup_page_feed(monkeypatch, enabled=True, pending=pending)

    stats = asyncio.run(tracked_posts.run_refresh())

    assert publish.await_count == 2
    urls = {call.args[2]["page_url"] for call in publish.await_args_list}
    assert "https://www.facebook.com/pagea" not in urls
    assert stats["facebook_pages_skipped_pending"] == 1
    assert stats["facebook_pages_queued"] == 2


def test_tracked_page_feed_ignores_stale_pending(monkeypatch):
    """Job chờ quá facebook_page_feed_max_age_hours không chặn xếp lại; job mới vẫn chặn."""
    import time

    old = time.time() - 40 * 3600
    pending = [{"type": "page_feed", "page_url": "https://www.facebook.com/pagea", "queued_at": old}]
    publish = _setup_page_feed(monkeypatch, enabled=True, pending=pending, max_age_hours=36)
    stats = asyncio.run(tracked_posts.run_refresh())
    assert publish.await_count == 3
    assert "facebook_pages_skipped_pending" not in stats

    fresh = [{"type": "page_feed", "page_url": "https://www.facebook.com/pagea", "queued_at": time.time() - 3600}]
    publish = _setup_page_feed(monkeypatch, enabled=True, pending=fresh, max_age_hours=36)
    stats = asyncio.run(tracked_posts.run_refresh())
    assert publish.await_count == 2
    assert stats["facebook_pages_skipped_pending"] == 1


def test_tracked_page_feed_disabled_publishes_nothing(monkeypatch):
    publish = _setup_page_feed(monkeypatch, enabled=False, pending=[])

    stats = asyncio.run(tracked_posts.run_refresh())

    publish.assert_not_awaited()
    assert "facebook_pages_queued" not in stats
    assert stats["facebook_unmatched"] == 4


def test_tracked_page_feed_reads_dashboard_switch(monkeypatch):
    """Công tắc đọc từ proxy_settings (dashboard) đúng khoá facebook_page_feed_enabled."""
    publish = _setup_page_feed(monkeypatch, enabled=True, pending=[])
    switch = tracked_posts.crawl_setting

    asyncio.run(tracked_posts.run_refresh())

    switch.assert_any_await("facebook_page_feed_enabled")
    assert publish.await_count == 3


def test_page_feed_proxy_settings_defaults_and_old_row():
    """Mặc định tắt, tối đa 36 giờ; dòng proxy_settings cũ thiếu khoá vẫn được bù mặc định."""
    from app.schemas.settings import ProxySettings
    from app.services.accounts.config_db.proxy_settings import merge_proxy_settings

    defaults = ProxySettings()
    assert defaults.facebook_page_feed_enabled is False
    assert defaults.facebook_page_feed_max_age_hours == 36

    merged = merge_proxy_settings({"fb_run_max_requests": 5})
    assert merged["facebook_page_feed_enabled"] is False
    assert merged["facebook_page_feed_max_age_hours"] == 36

    with pytest.raises(ValueError):
        ProxySettings(facebook_page_feed_max_age_hours=-1)

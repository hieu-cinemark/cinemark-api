"""Phần chọn bài thuần của app/services/crawl/posts/comment_planner.py: độ nóng, hạn quét lại, loại nguồn, lấy mẫu phân tầng."""

from __future__ import annotations

import random
from datetime import UTC, datetime, timedelta

from app.services.crawl.posts import comment_planner as cp

NOW = datetime(2026, 10, 8, 12, 0, tzinfo=UTC)


def _post(i: int, *, movie: str = "m1", hours_ago: float = 2, likes: int = 0, replies: int = 10, **extra):
    return {
        "id": f"p{i}",
        "external_id": f"x{i}",
        "url": f"https://example.com/{i}",
        "platform": "tiktok",
        "movie_id": movie,
        "author": extra.pop("author", f"user{i}"),
        "movie_title": extra.pop("movie_title", "Trại Buôn Người"),
        "posted_at": (NOW - timedelta(hours=hours_ago)).isoformat(),
        "like_count": likes,
        "reply_count": replies,
        "shares": 0,
        **extra,
    }


def test_velocity_prefers_fast_growing_recent_posts():
    fresh = _post(1, hours_ago=2, likes=200, replies=0)  # 100 / giờ
    old = _post(2, hours_ago=48, likes=2000, replies=0)  # ~42 / giờ
    assert cp.velocity(fresh, NOW) > cp.velocity(old, NOW)


def test_refresh_due_by_age_gap_and_growth_facebook():
    crawled = (NOW - timedelta(hours=4)).isoformat()
    young_grown = _post(
        1, platform="facebook", hours_ago=10, replies=40, comments_crawled_at=crawled, comments_crawled_replies=20
    )
    young_flat = _post(
        2, platform="facebook", hours_ago=10, replies=22, comments_crawled_at=crawled, comments_crawled_replies=20
    )
    too_soon = _post(
        3,
        platform="facebook",
        hours_ago=10,
        replies=80,
        comments_crawled_at=(NOW - timedelta(hours=1)).isoformat(),
        comments_crawled_replies=20,
    )
    too_old = _post(
        4,
        platform="facebook",
        hours_ago=100,
        replies=900,
        comments_crawled_at=(NOW - timedelta(hours=30)).isoformat(),
        comments_crawled_replies=20,
    )
    assert cp.refresh_due(_post(5, platform="facebook"), NOW)  # chưa từng quét
    assert cp.refresh_due(young_grown, NOW)
    assert not cp.refresh_due(young_flat, NOW)  # tăng 2 < 5
    assert not cp.refresh_due(too_soon, NOW)  # bài < 24h phải cách 3 giờ
    assert not cp.refresh_due(too_old, NOW)  # quá 72h thì thôi theo dõi


def test_pick_hot_limits_per_movie_and_skips_posts_without_comments():
    rows = (
        [_post(i, likes=100 * i) for i in range(1, 6)]
        + [_post(9, movie="m2", likes=50)]
        + [_post(10, movie="m2", replies=0, likes=999)]
    )
    picks = cp.pick_hot(rows, per_movie=2, now=NOW)
    by_movie = {}
    for pick in picks:
        by_movie.setdefault(pick.movie_id, []).append(pick.post_id)
    assert by_movie["m1"] == ["p5", "p4"]
    assert by_movie["m2"] == ["p9"]  # p10 nhanh nhất nhưng không có comment nào để lấy
    assert all(pick.reason == "hot" and pick.max_pages == cp.HOT_FIRST_PAGES for pick in picks)


def test_pick_hot_refresh_uses_fewer_pages():
    row = _post(
        1,
        hours_ago=10,
        replies=60,
        comments_crawled_at=(NOW - timedelta(hours=5)).isoformat(),
        comments_crawled_replies=20,
    )
    [pick] = cp.pick_hot([row], per_movie=5, now=NOW)
    assert pick.reason == "hot_refresh" and pick.max_pages == cp.HOT_REFRESH_PAGES == 1


def test_source_type():
    reputable = {("tiktok", "tintucphim")}
    assert cp.source_type(_post(1, author="traibuonnguoi.movie"), reputable) == cp.SOURCE_OFFICIAL
    assert cp.source_type(_post(2, author="tintucphim"), reputable) == cp.SOURCE_MEDIA
    assert cp.source_type(_post(3, author="an.nguyen"), reputable) == cp.SOURCE_PERSONAL


def test_pick_sample_spreads_over_slots_and_sources():
    rows = []
    # 4 khung 6 giờ x 2 loại nguồn, mỗi ô 5 bài
    for slot in range(4):
        for k in range(5):
            rows.append(_post(slot * 100 + k, hours_ago=slot * 6 + 1, author=f"fan{slot}{k}"))
            rows.append(_post(slot * 100 + 50 + k, hours_ago=slot * 6 + 1, author="tintucphim"))
    rows.append(_post(999, hours_ago=1, comments_crawled_at=NOW.isoformat()))  # đã quét: không lấy mẫu lại
    picks = cp.pick_sample(rows, now=NOW, reputable={("tiktok", "tintucphim")}, rng=random.Random(1))
    assert len(picks) == 4 * 2 * cp.SAMPLE_PER_CELL
    assert "p999" not in {pick.post_id for pick in picks}
    assert all(pick.reason == "sample" and pick.max_pages == cp.SAMPLE_PAGES for pick in picks)


def test_facebook_young_post_refreshes_every_six_hours_even_without_reply_count_update():
    # reply_count không đổi (lượt crawl bài chưa tìm lại bài này) nhưng bài < 24h, đã 6 giờ từ lần quét trước
    stale = _post(
        1,
        platform="facebook",
        hours_ago=12,
        replies=20,
        comments_crawled_at=(NOW - timedelta(hours=6)).isoformat(),
        comments_crawled_replies=20,
    )
    recent = _post(
        2,
        platform="facebook",
        hours_ago=12,
        replies=20,
        comments_crawled_at=(NOW - timedelta(hours=4)).isoformat(),
        comments_crawled_replies=20,
    )
    older = _post(
        3,
        platform="facebook",
        hours_ago=40,
        replies=20,
        comments_crawled_at=(NOW - timedelta(hours=13)).isoformat(),
        comments_crawled_replies=20,
    )
    assert cp.refresh_due(stale, NOW)
    assert not cp.refresh_due(recent, NOW)  # mới 4 giờ, reply_count không đổi
    assert not cp.refresh_due(older, NOW)  # bài > 24h vẫn cần reply_count tăng


def test_posts_with_fewer_than_min_comments_are_skipped():
    """Bài dưới comments_min_count bình luận không được xếp cào (18/11/2026); 0 = tắt nhưng vẫn cần ít nhất 1."""
    rows = [_post(1, replies=9), _post(2, replies=10), _post(3, replies=250), _post(4, replies=0)]

    assert [r["id"] for r in cp.enough_comments(rows, 10)] == ["p2", "p3"]
    assert [r["id"] for r in cp.enough_comments(rows, 0)] == ["p1", "p2", "p3"]
    assert cp.enough_comments([_post(5, replies=None)], 10) == []


def test_threads_uses_lower_min_comments_than_other_platforms():
    rows = [_post(1, replies=2), _post(2, replies=3), _post(3, replies=10)]

    threads = cp.enough_comments(rows, cp.min_comments_for("threads", 10))
    facebook = cp.enough_comments(rows, cp.min_comments_for("facebook", 10))

    assert [r["id"] for r in threads] == ["p2", "p3"]
    assert [r["id"] for r in facebook] == ["p3"]
    assert cp.min_comments_for("threads", 1) == 1
    assert cp.min_comments_for("tiktok", 10) == cp.min_comments_for("youtube", 10) == 10


def _crawled(hours: float) -> str:
    return (NOW - timedelta(hours=hours)).isoformat()


def test_refresh_intervals_per_platform():
    def due(platform: str, age: float, since: float) -> bool:
        row = _post(
            1,
            platform=platform,
            hours_ago=age,
            replies=20,
            comments_crawled_at=_crawled(since),
            comments_crawled_replies=20,
        )
        return cp.refresh_due(row, NOW)

    # Mặc định (tiktok): <= 24h mỗi 1 giờ, <= 72h mỗi 4 giờ (reply_count không đổi nên chỉ bài trẻ mới quét theo nhịp)
    assert due("tiktok", 10, 1) and not due("tiktok", 10, 0.5)
    assert cp.refresh_due(
        _post(2, hours_ago=40, replies=40, comments_crawled_at=_crawled(4), comments_crawled_replies=20), NOW
    )
    assert not cp.refresh_due(
        _post(3, hours_ago=40, replies=40, comments_crawled_at=_crawled(3), comments_crawled_replies=20), NOW
    )
    # Threads: <= 24h mỗi 2 giờ, <= 72h mỗi 8 giờ
    assert due("threads", 10, 2) and not due("threads", 10, 1.5)
    grown = {"replies": 40, "comments_crawled_replies": 20}
    assert cp.refresh_due(_post(4, platform="threads", hours_ago=40, comments_crawled_at=_crawled(8), **grown), NOW)
    assert not cp.refresh_due(_post(5, platform="threads", hours_ago=40, comments_crawled_at=_crawled(7), **grown), NOW)
    # Facebook giữ nhịp cũ: 3 giờ / 12 giờ, bài trẻ 6 giờ
    assert not due("facebook", 10, 5) and due("facebook", 10, 6)


def test_pages_per_platform():
    def pages(platform: str, **extra) -> int:
        return cp.pick_hot([_post(1, platform=platform, **extra)], per_movie=1, now=NOW)[
            0
        ].max_pages * cp.PAGE_MULTIPLIER.get(platform, 1)

    refreshed = {"comments_crawled_at": _crawled(5), "comments_crawled_replies": 1}
    assert pages("tiktok") == 5 and pages("tiktok", **refreshed) == 1
    assert pages("threads") == 6 and pages("threads", **refreshed) == 2
    assert pages("facebook") == 10 and pages("facebook", **refreshed) == 4


def test_publish_cap_per_platform():
    assert cp.max_publish("threads") == 200
    assert cp.max_publish("tiktok") == cp.max_publish("facebook") == cp.MAX_PUBLISH_PER_ROUND == 600


def test_youtube_refresh_and_max_comments(monkeypatch):
    import asyncio

    assert cp.YOUTUBE_REFRESH[0] == (timedelta(days=3), timedelta(hours=4))
    assert cp.YOUTUBE_MAX_COMMENTS == 400
    row = _post(1, platform="youtube", hours_ago=24, comments_crawled_at=_crawled(4))
    assert cp.youtube_due(row, NOW)
    assert not cp.youtube_due({**row, "comments_crawled_at": _crawled(3)}, NOW)

    published = []

    async def candidates(platform, window, now):
        return [{**_post(1, platform="youtube", hours_ago=24), "like_count": 1}]

    async def publish(**kwargs):
        published.append(kwargs)
        return True

    async def mark(*args, **kwargs):
        return True

    async def setting(name):
        return {"comments_min_count": 1, "youtube_comments_per_round": 10}[name]

    monkeypatch.setattr(cp, "_candidates", candidates)
    monkeypatch.setattr(cp, "publish_comments_crawl_request", publish)
    monkeypatch.setattr(cp, "_mark_queued", mark)
    monkeypatch.setattr(cp, "crawl_setting", setting)
    asyncio.run(cp.run_youtube_comment_round())
    assert [call["max_comments"] for call in published] == [400]

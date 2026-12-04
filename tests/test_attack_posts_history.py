"""Attack Detection: bài đăng công kích, ảnh đính kèm và lịch sử (attack_history)."""

import asyncio
import json
from datetime import UTC, datetime, timedelta

from sqlalchemy import create_engine, select
from sqlalchemy.dialects import sqlite

from app.services.attack import history, posts, store

NOW = datetime(2026, 12, 3, 10, 0, tzinfo=UTC)
FB_IMG = "https://scontent.fbcdn.net/v/a.jpg"
FB_IMG2 = "https://scontent.fbcdn.net/v/b.jpg"

# --- bài công kích ---


def test_post_image_urls_prefers_photo_dedupes_and_caps_at_two():
    media = json.dumps(
        {"media_type": "photo", "media_url": FB_IMG, "cover_url": FB_IMG, "thumbnail_url": FB_IMG2, "image_url": "x"}
    )
    assert posts.post_image_urls(media, "https://scontent.fbcdn.net/v/c.jpg") == [
        FB_IMG,
        "https://scontent.fbcdn.net/v/c.jpg",
    ]


def test_post_image_urls_video_never_uses_media_url():
    media = json.dumps({"media_type": "video", "media_url": "https://cdn.x/v.mp4", "thumbnail_url": FB_IMG})
    assert posts.post_image_urls(media, None) == [FB_IMG]


def test_post_image_urls_bad_json_or_empty():
    assert posts.post_image_urls("not json", None) == []
    assert posts.post_image_urls(None, None) == []


def test_post_evidence_keeps_page_name_and_counts_shares():
    item = posts.post_evidence(
        {
            "id": "p1",
            "author": "Page Phim Hay",
            "platform": "facebook",
            "url": "https://facebook.com/x/posts/1",
            "posted_at": "2026-12-03T08:00:00+00:00",
            "content": "x" * 500,
            "like_count": 12,
            "reply_count": 3,
            "repost_count": 2,
            "reshare_count": 4,
            "media_json": json.dumps({"cover_url": FB_IMG}),
        }
    )
    assert item["author"] == "Page Phim Hay" and item["kind"] == "post" and item["comment_id"] == "p1"
    assert (item["likes"], item["replies"], item["shares"]) == (12, 3, 6)
    assert len(item["text"]) == posts.TEXT_LIMIT and item["attachments"] == [FB_IMG]


def test_posts_signal_dict_is_never_fired():
    signal = posts.posts_signal_dict([{"comment_id": "p1"}])
    assert signal["key"] == "posts" and not signal["fired"] and not signal["strong"] and signal["score"] == 1.0


def test_load_attack_posts_query_filters_negative_and_orders_by_engagement(monkeypatch):
    captured = []

    async def fake_exec(stmt, **_kwargs):
        captured.append(str(stmt.compile(dialect=sqlite.dialect(), compile_kwargs={"literal_binds": True})))
        return [{"id": "p1", "author": "Page", "content": "chê phim", "like_count": 1}]

    monkeypatch.setattr(posts, "d1_exec", fake_exec)
    out = asyncio.run(posts.load_attack_posts("movie_x", NOW))
    sql = captured[0]
    assert "p.movie_id = 'movie_x'" in sql
    assert "p.sentiment = 'negative'" in sql and "p.aspects LIKE '%:-\"%'" in sql
    assert "ORDER BY p.like_count + 3 * p.reply_count" in sql and "LIMIT 20" in sql
    assert "'2026-12-01T10:00:00+00:00'" in sql
    assert out[0]["comment_id"] == "p1"


def test_attach_comment_images_covers_evidence_and_claim_samples(monkeypatch):
    async def fake_exec(stmt, **_kwargs):
        return [{"id": "c1", "url": FB_IMG}, {"id": "c2", "url": "not-a-url"}]

    monkeypatch.setattr(posts, "d1_exec", fake_exec)
    signals = [
        {"key": "similar", "evidence": [{"comment_id": "c1"}, {"comment_id": "c2"}], "detail": {}},
        {"key": "claims", "evidence": [], "detail": {"claims": [{"samples": [{"comment_id": "c1"}]}]}},
        {"key": "posts", "evidence": [{"comment_id": "c1"}], "detail": {}},
    ]
    asyncio.run(posts.attach_comment_images(signals))
    assert signals[0]["evidence"][0]["attachments"] == [FB_IMG]
    assert "attachments" not in signals[0]["evidence"][1]
    assert signals[1]["detail"]["claims"][0]["samples"][0]["attachments"] == [FB_IMG]
    assert "attachments" not in signals[2]["evidence"][0]  # bài đăng tự có ảnh riêng, không tra bảng comments


# --- lịch sử ---


def _result(status="clear", hours=0, movie="m1"):
    at = (NOW + timedelta(hours=hours)).isoformat(timespec="seconds")
    return {
        "movie_id": movie,
        "computed_at": at,
        "window_start": at,
        "window_end": at,
        "status": status,
        "confidence": "high",
        "reasons": ["Lý do"],
        "negatives": 321,
        "signals": [
            {"key": "accounts", "fired": True, "strong": True, "score": 7.0, "evidence": []},
            {"key": "spike", "fired": False, "strong": False, "score": 0.0, "evidence": []},
            posts.posts_signal_dict([{"comment_id": "p1"}]),
        ],
    }


def test_should_record_rules():
    last = {"computed_at": NOW.isoformat(), "status": "clear"}
    assert history.should_record(_result(), None)
    assert not history.should_record(_result("clear", 5), last)  # cùng trạng thái, mới 5 giờ
    assert history.should_record(_result("suspicious", 1), last)  # đổi trạng thái
    assert history.should_record(_result("clear", 24), last)  # mốc mỗi ngày
    alert = {"computed_at": NOW.isoformat(), "status": "suspicious"}
    assert not history.should_record(_result("suspicious", 5), alert)
    assert history.should_record(_result("suspicious", 6), alert)  # cảnh báo kéo dài ghi lại mỗi 6 giờ


def test_pack_roundtrip():
    result = _result("coordinated")
    assert history.unpack(history.pack(result)) == result


def test_history_row_summary_ignores_posts_signal():
    row = history.history_row(_result("suspicious"))
    assert json.loads(row["fired_json"]) == [{"key": "accounts", "strong": True, "score": 7.0}]
    assert row["accounts"] == 7 and row["negatives"] == 321 and row["status"] == "suspicious"


def test_record_and_prune_on_sqlite(monkeypatch):
    engine = create_engine("sqlite://")

    async def fake_exec(stmt, **kwargs):
        with engine.begin() as conn:
            result = conn.execute(stmt)
            return [dict(r._mapping) for r in result] if result.returns_rows else []

    monkeypatch.setattr(history, "d1_exec", fake_exec)
    monkeypatch.setattr(history, "_ready", False)
    assert asyncio.run(history.record(_result("clear", 0)))
    assert not asyncio.run(history.record(_result("clear", 2)))  # chưa tới mốc
    assert asyncio.run(history.record(_result("coordinated", 3)))  # đổi trạng thái
    assert asyncio.run(history.record(_result("clear", -24 * 100)))  # quá 90 ngày: ghi được, rồi bị prune
    asyncio.run(history.prune(NOW + timedelta(hours=3)))
    with engine.connect() as conn:
        rows = conn.execute(
            select(history.attack_history.c.status, history.attack_history.c.payload_gz).order_by(
                history.attack_history.c.computed_at
            )
        ).all()
    assert [r.status for r in rows] == ["clear", "coordinated"]
    assert history.unpack(rows[1].payload_gz)["status"] == "coordinated"


def test_store_save_also_records_history(monkeypatch):
    engine = create_engine("sqlite://")

    async def fake_exec(stmt, **kwargs):
        with engine.begin() as conn:
            result = conn.execute(stmt)
            return [dict(r._mapping) for r in result] if result.returns_rows else []

    monkeypatch.setattr(store, "d1_exec", fake_exec)
    monkeypatch.setattr(history, "d1_exec", fake_exec)
    monkeypatch.setattr(store, "_ready", False)
    monkeypatch.setattr(history, "_ready", False)
    assert asyncio.run(store.save(_result("suspicious")))
    with engine.connect() as conn:
        assert conn.execute(select(history.attack_history.c.movie_id)).all()

import asyncio

from app.repositories.d1 import posts as posts_repo
from app.services.crawl import platforms


def test_youtube_mapper_comment_count():
    mapper = platforms.get_post_mapper("youtube")
    assert mapper({"video_id": "v", "comment_count": 42})["reply_count"] == 42
    assert mapper({"video_id": "v", "comment_count": 0})["reply_count"] == 0
    assert mapper({"video_id": "v"})["reply_count"] is None
    assert mapper({"video_id": "v", "comment_count": None})["reply_count"] is None


def _run_persist(monkeypatch, platform, draft, existing):
    """Chạy persist_post với D1 giả; trả về values của câu UPDATE/INSERT cuối."""
    captured = {}

    async def fake_exec(stmt, **kwargs):
        name = stmt.__class__.__name__
        if name == "Select":
            return [existing] if existing else []
        if name in ("Update", "Insert"):
            captured[name] = {getattr(c, "key", c): getattr(v, "value", v) for c, v in stmt._values.items()}
        return [{}]

    async def noop(*a, **k):
        return None

    monkeypatch.setattr(posts_repo, "d1_exec", fake_exec)
    monkeypatch.setattr(posts_repo, "_configured", lambda: True)
    monkeypatch.setattr(posts_repo, "_ensure_post_indexes", noop)
    monkeypatch.setattr(posts_repo, "ensure_post_voice_columns", noop)
    monkeypatch.setattr(posts_repo, "_snapshot", noop)
    monkeypatch.setattr(posts_repo, "_save_transcript", noop)
    monkeypatch.setattr(posts_repo, "registered_platforms", lambda: {platform})
    monkeypatch.setattr("app.services.stats.stats_summary.record_post", noop)
    repo = posts_repo.post_repo
    ok = asyncio.run(repo.persist_post(movie_id="m", keyword_id="k", keyword="kw", platform=platform, draft=draft))
    assert ok
    return captured


def _draft(reply):
    return {
        "external_id": "v1",
        "content": "Nội dung đủ dài để lưu",
        "like_count": 1,
        "reply_count": reply,
        "view_count": 5,
    }


EXISTING = {
    "id": "post_1",
    "like_count": 1,
    "reply_count": 77,
    "repost_count": 0,
    "quote_count": 0,
    "reshare_count": 0,
    "view_count": 5,
}


def test_persist_keeps_old_reply_count_when_none(monkeypatch):
    got = _run_persist(monkeypatch, "youtube", _draft(None), EXISTING)
    assert got["Update"]["reply_count"] == 77


def test_persist_writes_reply_count_when_number(monkeypatch):
    assert _run_persist(monkeypatch, "youtube", _draft(12), EXISTING)["Update"]["reply_count"] == 12
    assert _run_persist(monkeypatch, "youtube", _draft(0), EXISTING)["Update"]["reply_count"] == 0


def test_persist_insert_none_is_zero(monkeypatch):
    assert _run_persist(monkeypatch, "youtube", _draft(None), None)["Insert"]["reply_count"] == 0


def test_other_platforms_unchanged(monkeypatch):
    # Nền tảng khác gửi 0 thì vẫn ghi 0 như cũ
    assert _run_persist(monkeypatch, "tiktok", _draft(0), EXISTING)["Update"]["reply_count"] == 0

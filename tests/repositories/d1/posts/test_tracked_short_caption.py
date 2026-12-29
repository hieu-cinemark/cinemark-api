"""Bài booking theo dõi (source=tracked) được lưu dù caption ngắn hơn MIN_CONTENT_LENGTH; bài thường vẫn bị bỏ qua."""

import asyncio

import pytest

from app.repositories.d1.posts import posts as posts_module
from app.repositories.d1.sql import compile_sql
from app.repositories.stats import summary


def _persist(monkeypatch, *, source, content, existing):
    """Chạy persist_post với D1 giả, trả về danh sách câu SQL (kèm tham số) đã gửi."""
    statements: list = []
    results = [existing, []]

    async def fake_exec(stmt, **kwargs):
        statements.append(compile_sql(stmt))

        return results.pop(0)

    async def fake_noop(*args, **kwargs):
        return None

    monkeypatch.setattr(posts_module, "d1_exec", fake_exec)
    monkeypatch.setattr(posts_module, "_snapshot", fake_noop)
    monkeypatch.setattr(posts_module, "_configured", lambda: True)
    monkeypatch.setattr(posts_module, "registered_platforms", lambda: ("tiktok",))
    monkeypatch.setattr(summary, "record_post", fake_noop)

    saved = asyncio.run(
        posts_module.post_repo.persist_post(
            movie_id="m1",
            keyword_id="k1",
            keyword="Phim",
            platform="tiktok",
            draft={"external_id": "e1", "content": content, "like_count": 3, "raw": {"source": source}},
        )
    )
    assert saved is True

    return statements


@pytest.mark.parametrize("content", [None, "", "🔥🔥"])
def test_tracked_short_caption_is_inserted(monkeypatch, content):
    statements = _persist(monkeypatch, source="tracked", content=content, existing=[])

    assert len(statements) == 2
    assert statements[1][0].startswith("INSERT INTO posts")


def test_tracked_short_caption_updates_metrics_and_keeps_old_caption(monkeypatch):
    existing = [{"id": "post_old", "like_count": 1}]
    statements = _persist(monkeypatch, source="tracked", content="", existing=existing)
    sql, params = statements[1]

    assert sql.startswith("UPDATE posts")
    assert "content=posts.content" in sql
    assert 3 in params


@pytest.mark.parametrize("source", [None, "page"])
def test_other_short_caption_is_still_skipped(monkeypatch, source):
    assert _persist(monkeypatch, source=source, content="🔥🔥", existing=[]) == []

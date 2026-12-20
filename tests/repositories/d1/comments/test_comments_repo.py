"""Ghim hành vi hiện tại của app/repositories/d1/comments/comments.py (đọc/ghi bảng comments) trước khi dọn lớp repository."""

import asyncio

import pytest

from app.repositories.d1.comments import comments as comments_repo
from app.repositories.d1.sql import compile_sql


@pytest.fixture
def fake_d1(monkeypatch):
    """D1 giả: ghi lại (sql, tham số, kwargs) của mọi câu d1_exec; trả lời theo hàng đợi `answers` (mặc định [{}])."""
    calls: list[tuple[str, list, dict]] = []
    answers: list = []

    async def fake_exec(stmt, **kwargs):
        sql, params = compile_sql(stmt)
        calls.append((sql, params, kwargs))
        if answers:
            return answers.pop(0)
        return [{}]

    monkeypatch.setattr(comments_repo, "d1_exec", fake_exec)
    monkeypatch.setattr(comments_repo, "_configured", lambda: True)

    async def fake_record_comment(**kwargs):
        calls.append(("record_comment", [], kwargs))

    monkeypatch.setattr("app.repositories.stats.summary.record_comment", fake_record_comment)
    return calls, answers


def test_trim_comment_raw_keeps_only_attachment_keys():
    assert comments_repo.trim_comment_raw({"sticker_url": "s", "noise": 1, "gif": ""}) == {"sticker_url": "s"}
    assert comments_repo.trim_comment_raw({"noise": 1}) is None
    assert comments_repo.trim_comment_raw(None) is None
    assert comments_repo.trim_comment_raw("text") is None


def test_list_comments_filters_by_post_and_limits(fake_d1):
    calls, answers = fake_d1
    answers.append(None)
    rows = asyncio.run(comments_repo.comment_repo.list_comments("post_1"))
    assert rows == []
    sql, params, _ = calls[0]
    assert "FROM comments AS c LEFT OUTER JOIN comments AS parent" in sql
    assert "WHERE c.post_id = ?" in sql
    assert "ORDER BY c.scraped_at DESC" in sql
    assert "post_1" in params
    assert params[-2] == comments_repo.MAX_COMMENTS_PER_POST


def test_list_all_comments_with_sentiment_only_estimates_total(fake_d1):
    calls, answers = fake_d1
    answers.append([{"id": "a"}, {"id": "b"}])
    items, total = asyncio.run(comments_repo.comment_repo.list_all_comments(sentiment="negative", limit=2, offset=4))
    assert len(items) == 2
    assert total == 4 + 2 + 2
    assert len(calls) == 1
    sql, params, kwargs = calls[0]
    assert "c.sentiment = ?" in sql
    assert "negative" in params
    assert kwargs["timeout"] == 20.0


def test_list_all_comments_counts_when_movie_filtered(fake_d1):
    calls, answers = fake_d1
    answers.append([{"id": "a"}])
    answers.append([{"total": 7}])
    items, total = asyncio.run(comments_repo.comment_repo.list_all_comments(movie_id="m1", limit=10))
    assert items == [{"id": "a"}]
    assert total == 7
    assert len(calls) == 2
    assert calls[0][2]["timeout"] == 10.0
    assert "count(*) AS total" in calls[1][0]
    assert "p.movie_id = ?" in calls[1][0]


def test_list_all_comments_cursor_builds_keyset_and_next_cursor(fake_d1):
    calls, answers = fake_d1
    answers.append([{"id": "c2", "scraped_at": "2026-01-02"}, {"id": "c1", "scraped_at": "2026-01-01"}])
    items, next_cursor = asyncio.run(
        comments_repo.comment_repo.list_all_comments_cursor(platform="tiktok", cursor="2026-01-03|c9", limit=2)
    )
    assert len(items) == 2
    assert next_cursor == "2026-01-01|c1"
    sql, params, _ = calls[0]
    assert "c.scraped_at < ?" in sql
    assert "c.id < ?" in sql
    assert "ORDER BY c.scraped_at DESC, c.id DESC" in sql
    assert "2026-01-03" in params
    assert "c9" in params

    answers.append([{"id": "c1", "scraped_at": "2026-01-01"}])
    _, last_cursor = asyncio.run(comments_repo.comment_repo.list_all_comments_cursor(limit=5))
    assert last_cursor is None


def test_persist_comment_without_config_or_external_id_returns_false(fake_d1, monkeypatch):
    calls, _ = fake_d1
    assert asyncio.run(comments_repo.comment_repo.persist_comment(post_id="p", platform="tiktok", draft={})) is False
    assert calls == []
    monkeypatch.setattr(comments_repo, "_configured", lambda: False)
    ok = asyncio.run(
        comments_repo.comment_repo.persist_comment(post_id="p", platform="tiktok", draft={"external_id": "e1"})
    )
    assert ok is False
    assert calls == []


def test_persist_comment_inserts_new_comment(fake_d1):
    calls, answers = fake_d1
    answers.append([])  # chưa có comment nào cùng (platform, external_id)
    answers.append([{"id": "comment_new"}])  # INSERT ... WHERE EXISTS chèn được 1 dòng
    answers.append([{"keyword_id": "k1"}])  # bài cha
    draft = {
        "external_id": "e1",
        "message": "hay",
        "author_name": "An",
        "reactions_count": None,
        "replies_count": 3,
        "parent_external_id": "e0",
        "raw": {"gif": "g", "noise": 1},
    }
    ok = asyncio.run(
        comments_repo.comment_repo.persist_comment(post_id="p1", platform="tiktok", draft=draft, sentiment="positive")
    )
    assert ok is True
    insert_sql, insert_params, _ = calls[1]
    assert insert_sql.startswith("INSERT INTO comments")
    assert "WHERE EXISTS (SELECT 1" in insert_sql
    assert "FROM posts" in insert_sql
    assert "RETURNING" in insert_sql
    assert "p1" in insert_params
    assert "e0" in insert_params
    assert "positive" in insert_params
    assert 0 in insert_params
    assert 3 in insert_params
    assert '{"gif": "g"}' in insert_params
    record = calls[3]
    assert record[0] == "record_comment"
    assert record[2]["is_new"] is True
    assert record[2]["keyword_id"] == "k1"
    assert record[2]["platform"] == "tiktok"


def test_persist_comment_updates_existing_with_coalesce(fake_d1):
    calls, answers = fake_d1
    answers.append([{"id": "comment_old"}])
    answers.append([{}])
    answers.append([])  # không tìm thấy bài cha
    ok = asyncio.run(
        comments_repo.comment_repo.persist_comment(
            post_id="p1", platform="tiktok", draft={"external_id": "e1", "message": "m"}, sentiment=None
        )
    )
    assert ok is True
    update_sql, update_params, _ = calls[1]
    assert update_sql.startswith("UPDATE comments SET")
    assert "coalesce(NULL, comments.parent_external_id)" in update_sql
    assert "coalesce(NULL, comments.sentiment)" in update_sql
    assert "coalesce(NULL, comments.sentiment_classified_at)" in update_sql
    assert "first_seen_at" not in update_sql
    assert update_params[-1] == "comment_old"
    record = calls[3]
    assert record[2]["is_new"] is False
    assert record[2]["keyword_id"] is None


def test_persist_comment_returns_false_when_write_fails(fake_d1):
    calls, answers = fake_d1
    answers.append([])
    answers.append(None)  # INSERT lỗi
    ok = asyncio.run(
        comments_repo.comment_repo.persist_comment(post_id="p1", platform="tiktok", draft={"external_id": "e1"})
    )
    assert ok is False
    assert [call[0] for call in calls if call[0] == "record_comment"] == []


def test_persist_comment_raises_when_parent_post_is_gone(fake_d1):
    calls, answers = fake_d1
    answers.append([])  # chưa có comment
    answers.append([])  # INSERT ... WHERE EXISTS không chèn được dòng nào: bài cha đã mất
    with pytest.raises(comments_repo.CommentParentMissing):
        asyncio.run(
            comments_repo.comment_repo.persist_comment(post_id="gone", platform="tiktok", draft={"external_id": "e1"})
        )
    assert [call[0] for call in calls if call[0] == "record_comment"] == []

"""scripts/tools/purge_orphan_comments.py: phân trang theo con trỏ, gom lô, sao lưu TRƯỚC khi xoá, dry-run không ghi gì."""

import argparse
import asyncio
import json

import pytest

from scripts.tools import purge_orphan_comments as tool


@pytest.fixture
def fake_env(monkeypatch):
    """D1 + R2 giả: ghi lại thứ tự mọi câu SQL và mọi lần put_object trong `events`."""
    events: list[tuple] = []
    answers: list = []

    async def fake_run(sql, params):
        events.append(("sql", sql, params))
        if answers:
            return answers.pop(0)
        return []

    async def fake_put(key, body, content_type="application/gzip"):
        events.append(("put", key))

    async def no_sleep(_seconds):
        return None

    monkeypatch.setattr(tool, "_run", fake_run)
    monkeypatch.setattr(tool, "put_object", fake_put)
    monkeypatch.setattr(tool.asyncio, "sleep", no_sleep)
    monkeypatch.setattr(tool, "lake_configured", lambda: True)
    return events, answers


def page_row(post_id, orphan):
    return {"post_id": post_id, "orphan": 1 if orphan else 0}


async def collect(table="comments", batch_posts=2, page_size=3, after=""):
    batches = []
    async for batch in tool.iter_orphan_batches(table, batch_posts, page_size, after):
        batches.append(batch)
    return batches


def test_iter_orphan_batches_uses_cursor_and_groups_orphans(fake_env):
    events, answers = fake_env
    answers.append([page_row("a", True), page_row("b", False), page_row("c", True)])  # trang 1 (đầy)
    answers.append([page_row("d", True), page_row("e", True)])  # trang 2 (ngắn -> hết)
    batches = asyncio.run(collect())
    assert batches == [["a", "c"], ["d", "e"]]
    first_sql, first_params = events[0][1], events[0][2]
    assert "post_id > ?" in first_sql and "ORDER BY post_id LIMIT ?" in first_sql
    assert "NOT EXISTS (SELECT 1 FROM posts" in first_sql
    assert first_params == ["", 3]
    assert events[1][2] == ["c", 3]  # con trỏ = post_id cuối của trang trước


def test_iter_orphan_batches_yields_short_last_batch(fake_env):
    _, answers = fake_env
    answers.append([page_row("a", True)])
    assert asyncio.run(collect()) == [["a"]]


def test_purge_batch_backs_up_before_delete(fake_env):
    events, answers = fake_env
    answers.append([{"id": "c1", "post_id": "p"}, {"id": "c2", "post_id": "p"}])  # SELECT sao lưu
    answers.append([{"x": 1}, {"x": 1}])  # DELETE ... RETURNING
    deleted = asyncio.run(tool.purge_batch("comments", ["p"], "backups/orphan_comments/d/r", 1, 2000))
    assert deleted == 2
    kinds = [(e[0], e[1].split()[0] if e[0] == "sql" else e[1]) for e in events]
    put_index = next(i for i, e in enumerate(events) if e[0] == "put" and e[1].endswith("001-01-comments.jsonl.gz"))
    delete_index = next(i for i, e in enumerate(events) if e[0] == "sql" and e[1].startswith("DELETE"))
    assert put_index < delete_index
    assert kinds[0][1].endswith("001-comments-post_ids.json.gz")
    delete_sql, delete_params = events[delete_index][1], events[delete_index][2]
    assert "NOT EXISTS (SELECT 1 FROM posts" in delete_sql
    assert json.loads(delete_params[0]) == ["c1", "c2"]


def test_purge_batch_does_not_delete_when_backup_fails(fake_env, monkeypatch):
    events, answers = fake_env
    answers.append([{"id": "c1", "post_id": "p"}])

    async def failing_put(key, body, content_type="application/gzip"):
        if "post_ids" in key:
            return
        raise RuntimeError("r2 down")

    monkeypatch.setattr(tool, "put_object", failing_put)
    with pytest.raises(RuntimeError):
        asyncio.run(tool.purge_batch("comments", ["p"], "k", 1, 2000))
    assert not [e for e in events if e[0] == "sql" and e[1].startswith("DELETE")]


def test_purge_batch_splits_into_chunks(fake_env):
    events, answers = fake_env
    answers.append([{"id": "c1", "post_id": "p"}, {"id": "c2", "post_id": "p"}])  # khúc đầy
    answers.append([{"x": 1}, {"x": 1}])
    answers.append([{"id": "c3", "post_id": "p"}])  # khúc cuối
    answers.append([{"x": 1}])
    assert asyncio.run(tool.purge_batch("comments", ["p"], "k", 1, 2)) == 3
    assert len([e for e in events if e[0] == "put" and "jsonl" in e[1]]) == 2


def test_purge_batch_uses_post_id_key_for_post_keyed_tables(fake_env):
    events, answers = fake_env
    answers.append([{"post_id": "p", "score": 1}])
    answers.append([{"x": 1}])
    assert asyncio.run(tool.purge_batch("post_visuals", ["p"], "k", 1, 2000)) == 1
    delete_sql = next(e[1] for e in events if e[0] == "sql" and e[1].startswith("DELETE"))
    assert "t.post_id IN" in delete_sql


def args(**kwargs):
    base = {
        "apply": False,
        "report": False,
        "limit_batches": 0,
        "batch_posts": 2,
        "page_size": 10,
        "chunk_rows": 2000,
        "table": "comments",
        "after": "",
    }
    base.update(kwargs)
    return argparse.Namespace(**base)


def test_dry_run_only_reads(fake_env):
    events, answers = fake_env
    answers.append([page_row("a", True), page_row("b", True)])
    answers.append([{"n": 7}])  # COUNT(*)
    asyncio.run(tool.run(args()))
    assert not [e for e in events if e[0] == "put"]
    assert all(e[1].startswith("SELECT") for e in events if e[0] == "sql")


def test_apply_refuses_without_lake(fake_env, monkeypatch):
    events, _ = fake_env
    monkeypatch.setattr(tool, "lake_configured", lambda: False)
    with pytest.raises(SystemExit):
        asyncio.run(tool.run(args(apply=True)))
    assert events == []


def test_limit_batches_stops_early(fake_env):
    events, answers = fake_env
    answers.append([page_row("a", True), page_row("b", True), page_row("c", True), page_row("d", True)])
    answers.append([{"n": 1}])
    asyncio.run(tool.run(args(limit_batches=1, page_size=4)))
    counts = [e for e in events if e[0] == "sql" and "COUNT(*)" in e[1]]
    assert len(counts) == 1


def test_report_collects_survey(fake_env, capsys):
    _, answers = fake_env
    answers.append([page_row("post_0e8a6a6e-3b1e-4c1f-8f0e-1a2b3c4d5e6f", True), page_row("zzz", True)])
    answers.append([{"n": 5}])  # đếm dòng
    answers.append([{"month": "2026-10", "platform": "tiktok", "n": 5}])  # khảo sát
    asyncio.run(tool.run(args(report=True)))
    out = capsys.readouterr().out
    assert "2026-10: 5" in out
    assert "tiktok: 5" in out
    assert "post_<uuid>: 1" in out
    assert "khác: 1" in out

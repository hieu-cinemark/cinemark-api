"""Backfill posts.reactions_json / collect_count (scripts/tools/backfill_post_reactions.py) và giá trị hai cột lúc ingest, so
với json_extract thật của SQLite trên bảng trong bộ nhớ (không đụng D1)."""

import asyncio
import json
import sqlite3

from app.repositories.d1.posts.post_raw import post_metric_columns, trim_post_raw
from scripts.tools import backfill_post_reactions as backfill_module

RAWS = [
    {"reactions": {"like": 3, "love": 1}, "collect_count": 7},
    {"reactions": {"Thích": 2}},
    {"collect_count": 0},
    {"reactions": {}},
    {"author_name": "a"},
    None,
]


def _database(monkeypatch, failures: int = 0) -> tuple[sqlite3.Connection, list[tuple]]:
    """Bảng posts trong bộ nhớ và d1_query giả; `failures` lần gọi UPDATE/COUNT đầu trả None."""
    connection = sqlite3.connect(":memory:")
    connection.row_factory = sqlite3.Row
    connection.execute("CREATE TABLE posts (raw_json TEXT, reactions_json TEXT, collect_count INTEGER)")

    for raw in RAWS:
        connection.execute("INSERT INTO posts (raw_json) VALUES (?)", (json.dumps(raw) if raw else None,))

    calls: list[tuple] = []
    remaining = {"failures": failures}

    async def fake_query(sql, params=None, **kwargs):
        calls.append((sql, params))

        if params and remaining["failures"] > 0:
            remaining["failures"] -= 1

            return None

        return [dict(row) for row in connection.execute(sql, params or []).fetchall()]

    async def no_sleep(seconds):
        return None

    monkeypatch.setattr(backfill_module, "d1_query", fake_query)
    monkeypatch.setattr(backfill_module.asyncio, "sleep", no_sleep)

    return connection, calls


def _parsed(rows: list[tuple]) -> list[tuple]:
    """reactions_json so theo nội dung: SQLite giữ nguyên escape \\uXXXX của raw_json, ingest ghi chữ có dấu."""
    return [(json.loads(reactions) if reactions is not None else None, collect) for reactions, collect in rows]


def _columns(connection: sqlite3.Connection) -> list[tuple]:
    query = "SELECT reactions_json, collect_count FROM posts ORDER BY rowid"

    return _parsed([tuple(row) for row in connection.execute(query)])


def _expected() -> list[tuple]:
    values = [post_metric_columns(trim_post_raw(raw)) for raw in RAWS]

    return _parsed([(value["reactions_json"], value["collect_count"]) for value in values])


def test_ingest_values_equal_json_extract_text():
    connection = sqlite3.connect(":memory:")
    raw = {"reactions": {"like": 3, "love": 1}, "collect_count": 7}
    extracted = connection.execute(
        "SELECT json_extract(?1, '$.reactions'), json_extract(?1, '$.collect_count')", (json.dumps(raw),)
    ).fetchone()
    values = post_metric_columns(trim_post_raw(raw))

    assert (values["reactions_json"], values["collect_count"]) == extracted


def test_backfill_batches_match_ingest_values(monkeypatch):
    connection, calls = _database(monkeypatch)

    assert asyncio.run(backfill_module.backfill(1, 4, False)) is True
    assert [params for _, params in calls[1:]] == [[1, 4], [5, 8]]
    assert _columns(connection) == _expected()
    assert _expected()[1] == ({"Thích": 2}, None)


def test_backfill_dry_run_writes_nothing(monkeypatch):
    connection, calls = _database(monkeypatch)

    assert asyncio.run(backfill_module.backfill(1, 2000, True)) is True
    assert all("UPDATE" not in sql for sql, _ in calls)
    assert _columns(connection) == [(None, None)] * len(RAWS)


def test_backfill_start_rowid_skips_earlier_rows(monkeypatch):
    connection, _ = _database(monkeypatch)

    assert asyncio.run(backfill_module.backfill(3, 2000, False)) is True
    assert _columns(connection)[:3] == [(None, None), (None, None), (None, 0)]


def test_backfill_retries_then_succeeds(monkeypatch):
    connection, _ = _database(monkeypatch, failures=2)

    assert asyncio.run(backfill_module.backfill(1, 2000, False)) is True
    assert _columns(connection) == _expected()


def test_backfill_stops_after_max_attempts(monkeypatch):
    connection, calls = _database(monkeypatch, failures=backfill_module.MAX_ATTEMPTS)

    assert asyncio.run(backfill_module.backfill(1, 2, False)) is False
    assert len(calls) == 1 + backfill_module.MAX_ATTEMPTS
    assert _columns(connection) == [(None, None)] * len(RAWS)

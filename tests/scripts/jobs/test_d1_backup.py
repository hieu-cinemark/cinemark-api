"""Kiểm thử cảnh báo dung lượng D1 và job sao lưu D1 lên R2/local."""

from __future__ import annotations

import gzip
import json
import sqlite3
from datetime import UTC, datetime
from pathlib import Path

import pytest

from app.services.ops.ops_alerts import D1_MAX_BYTES, d1_size_alert
from scripts.jobs import d1_backup


@pytest.fixture(autouse=True)
def _all_databases_configured(monkeypatch):
    """Mặc định coi mọi database D1 đã cấu hình; test bỏ qua DB chưa cấu hình tự đặt lại."""
    monkeypatch.setattr(d1_backup, "database_configured", lambda database: True)


async def test_backup_skips_unconfigured_database(monkeypatch):
    """DB chưa có database_id thì bỏ qua, không báo lỗi và không gửi Telegram."""
    sent: list[str] = []

    async def _fake_send(text):
        sent.append(text)

    monkeypatch.setattr(d1_backup, "database_configured", lambda database: False)
    monkeypatch.setattr(d1_backup, "send_telegram_message", _fake_send)

    results = await d1_backup.run_backup(db="config", dry_run=False)

    assert results == []
    assert sent == []


def test_d1_size_alert_thresholds() -> None:
    now = datetime(2026, 12, 16, 10, 0, tzinfo=UTC)

    assert d1_size_alert("scraper", None, now) is None
    assert d1_size_alert("scraper", int(D1_MAX_BYTES * 0.5), now) is None

    warn = d1_size_alert("scraper", int(D1_MAX_BYTES * 0.72), now)
    assert warn is not None
    assert warn.key == "d1_size:scraper:70:2026-12-16"
    assert "CẢNH BÁO" in warn.text

    crit = d1_size_alert("scraper", int(D1_MAX_BYTES * 0.88), now)
    assert crit is not None
    assert crit.key == "d1_size:scraper:85:2026-12-16"
    assert "NGUY CẤP" in crit.text


async def test_backup_database_app_full_writes_local_and_manifest(
    monkeypatch,
    tmp_path: Path,
) -> None:
    async def _fake_d1_query(sql: str, params=None, *, database: str = "scraper", **_kw):
        assert database == "app"
        if "sqlite_master" in sql:
            return [{"name": "users"}, {"name": "projects"}]
        if '"users"' in sql and params == [2000]:
            return [{"_backup_rowid": 1, "id": "u1", "email": "a@cinemark.vn"}]
        if '"projects"' in sql and params == [2000]:
            return [{"id": "p1", "name": "Film A"}]
        return []

    async def _fake_size(_db: str) -> int:
        return 12345

    monkeypatch.setattr(d1_backup, "d1_query", _fake_d1_query)
    monkeypatch.setattr(d1_backup, "get_database_size", _fake_size)
    monkeypatch.setattr(d1_backup, "lake_configured", lambda: False)

    manifest = await d1_backup.backup_database(
        "app",
        day="2026-12-16",
        since_iso="2026-12-15T00:00:00+00:00",
        local_dir=tmp_path,
    )

    assert manifest["mode"] == "full"
    assert manifest["total_rows"] == 2
    assert manifest["database_size_bytes"] == 12345

    users_gz = tmp_path / "backups/d1/full/app/2026-12-16/users.ndjson.gz"
    assert users_gz.exists()
    decoded = gzip.decompress(users_gz.read_bytes()).decode().strip()
    assert json.loads(decoded) == {"id": "u1", "email": "a@cinemark.vn"}

    manifest_path = tmp_path / "backups/d1/full/app/2026-12-16/manifest.json"
    assert json.loads(manifest_path.read_text())["tables"]["projects"]["rows"] == 1


async def test_backup_database_scraper_incremental_uploads_to_r2_and_skips_write_on_dry_run(
    monkeypatch,
    tmp_path: Path,
) -> None:
    seen_queries: list[tuple[str, list | None]] = []
    uploaded: list[tuple[str, int]] = []

    async def _fake_d1_query(sql: str, params=None, *, database: str = "scraper", **_kw):
        assert database == "scraper"
        seen_queries.append((sql, params))
        if "sqlite_master" in sql:
            return [{"name": "posts"}, {"name": "comments"}, {"name": "movies"}, {"name": "movie_post_daily_shadow"}]
        if '"posts"' in sql and params == ["2026-12-15T00:00:00+00:00", 2000]:
            return [{"id": "post_1", "scraped_at": "2026-12-16T01:00:00Z"}]
        return []

    async def _fake_put(key: str, body: bytes, content_type: str = "application/gzip") -> None:
        uploaded.append((key, len(body)))

    async def _fake_size(_db: str) -> int:
        return 5_000_000_000

    monkeypatch.setattr(d1_backup, "d1_query", _fake_d1_query)
    monkeypatch.setattr(d1_backup, "get_database_size", _fake_size)
    monkeypatch.setattr(d1_backup, "lake_configured", lambda: True)
    monkeypatch.setattr(d1_backup, "put_object", _fake_put)

    dry_manifest = await d1_backup.backup_database(
        "scraper",
        day="2026-12-16",
        since_iso="2026-12-15T00:00:00+00:00",
        dry_run=True,
        local_dir=tmp_path,
    )
    assert dry_manifest["total_rows"] == 1
    assert uploaded == []
    assert not (tmp_path / "backups").exists()

    live_manifest = await d1_backup.backup_database(
        "scraper",
        day="2026-12-16",
        since_iso="2026-12-15T00:00:00+00:00",
        dry_run=False,
    )
    assert live_manifest["mode"] == "incremental"
    assert any(key == "backups/d1/incremental/scraper/2026-12-16/posts.ndjson.gz" for key, _ in uploaded)
    assert any(key == "backups/d1/incremental/scraper/2026-12-16/manifest.json" for key, _ in uploaded)
    assert any("WHERE scraped_at >= ?" in sql for sql, _ in seen_queries)


def _sqlite_d1(monkeypatch, script: str) -> tuple[sqlite3.Connection, list[str]]:
    """d1_query giả chạy trên SQLite trong bộ nhớ, trang 2 dòng; trả kèm danh sách câu SQL đã chạy."""
    conn = sqlite3.connect(":memory:")
    conn.row_factory = sqlite3.Row
    conn.executescript(script)
    queries: list[str] = []

    async def _fake_d1_query(sql: str, params=None, **_kw):
        queries.append(sql)

        return [dict(row) for row in conn.execute(sql, params or [])]

    monkeypatch.setattr(d1_backup, "d1_query", _fake_d1_query)
    monkeypatch.setattr(d1_backup, "_PAGE_SIZE", 2)

    return conn, queries


async def test_export_rowid_table_pages_by_rowid_without_extra_column(monkeypatch) -> None:
    conn, queries = _sqlite_d1(
        monkeypatch,
        """
        CREATE TABLE t (id TEXT PRIMARY KEY, name TEXT);
        INSERT INTO t (rowid, id, name) VALUES (-3, 'a', 'A'), (0, 'b', 'B'), (4, 'c', 'C'), (9, 'd', 'D'), (10, 'e', 'E');
        """,
    )

    rows = await d1_backup._export_table_rows("app", "t")

    assert rows == [dict(row) for row in conn.execute("SELECT * FROM t ORDER BY rowid")]
    assert not any("OFFSET" in sql for sql in queries)


async def test_export_without_rowid_table_pages_by_composite_primary_key(monkeypatch) -> None:
    conn, queries = _sqlite_d1(
        monkeypatch,
        """
        CREATE TABLE t (note TEXT, b INTEGER, a TEXT, PRIMARY KEY (a, b)) WITHOUT ROWID;
        INSERT INTO t VALUES ('1', 2, 'x'), ('2', 1, 'y'), ('3', 1, 'x'), ('4', 3, 'x'), ('5', 2, 'y'), ('6', 1, 'z');
        """,
    )

    rows = await d1_backup._export_table_rows("app", "t")

    assert rows == [dict(row) for row in conn.execute("SELECT * FROM t ORDER BY a, b")]
    assert any('("a", "b") > (?, ?)' in sql for sql in queries)


async def test_export_incremental_keeps_rows_with_same_scraped_at_across_pages(monkeypatch) -> None:
    conn, queries = _sqlite_d1(
        monkeypatch,
        """
        CREATE TABLE posts (id TEXT PRIMARY KEY, scraped_at TEXT);
        CREATE INDEX idx_posts_scraped_at ON posts (scraped_at DESC);
        INSERT INTO posts VALUES ('old', '2026-12-01'), ('a', '2026-12-16'), ('b', '2026-12-17'), ('c', '2026-12-16'),
            ('d', '2026-12-16'), ('e', '2026-12-15'), ('f', '2026-12-16');
        """,
    )

    rows = await d1_backup._export_table_rows("scraper", "posts", since_iso="2026-12-15")

    assert [row["id"] for row in rows] == ["b", "a", "c", "d", "f", "e"]
    assert set(rows[0]) == {"id", "scraped_at"}
    # Trang sau vẫn đi theo index scraped_at, không phải sắp xếp lại cả khoảng.
    next_page_sql = queries[-1]
    plan = conn.execute(f"EXPLAIN QUERY PLAN {next_page_sql}", ["2026-12-15", "a", "a", 1, 2]).fetchall()
    assert len(plan) == 1
    assert "idx_posts_scraped_at" in plan[0]["detail"]


def _flaky_d1(monkeypatch, failures: int) -> list[str]:
    """Bảng "bad" trả None `failures` lần ở trang thứ hai; bảng "good" luôn đọc được. Trả về các tin Telegram đã gửi."""
    remaining = [failures]
    messages: list[str] = []

    async def _fake_d1_query(sql: str, params=None, **_kw):
        if "SELECT name FROM sqlite_master" in sql:
            return [{"name": "bad"}, {"name": "good"}]

        if "sqlite_master" in sql:
            return []

        if '"good"' in sql:
            return [{"_backup_rowid": 1, "id": "g"}]

        if len(params) == 1:
            return [{"_backup_rowid": 1, "id": "a"}, {"_backup_rowid": 2, "id": "b"}]

        if remaining[0] > 0:
            remaining[0] -= 1
            return None

        return [{"_backup_rowid": 3, "id": "c"}]

    async def _fake_size(_db: str) -> int:
        return 1

    async def _fake_send(text: str) -> None:
        messages.append(text)

    monkeypatch.setattr(d1_backup, "d1_query", _fake_d1_query)
    monkeypatch.setattr(d1_backup, "get_database_size", _fake_size)
    monkeypatch.setattr(d1_backup, "lake_configured", lambda: False)
    monkeypatch.setattr(d1_backup, "send_telegram_message", _fake_send)
    monkeypatch.setattr(d1_backup, "_PAGE_SIZE", 2)
    monkeypatch.setattr(d1_backup, "_RETRY_DELAYS", (0.0, 0.0, 0.0))

    return messages


async def test_backup_retries_a_failed_page(monkeypatch, tmp_path: Path) -> None:
    messages = _flaky_d1(monkeypatch, failures=3)

    results = await d1_backup.run_backup(db="app", local_dir=tmp_path)

    assert results[0]["failed_tables"] == []
    assert results[0]["tables"]["bad"]["rows"] == 3
    assert messages == []


async def test_backup_marks_table_failed_and_writes_no_partial_file(monkeypatch, tmp_path: Path) -> None:
    messages = _flaky_d1(monkeypatch, failures=4)

    results = await d1_backup.run_backup(db="app", local_dir=tmp_path)

    assert results[0]["failed_tables"] == ["bad"]
    assert results[0]["tables"]["bad"]["status"] == "failed"
    assert list(tmp_path.rglob("bad.ndjson.gz")) == []
    assert len(list(tmp_path.rglob("good.ndjson.gz"))) == 1
    assert len(messages) == 1
    assert "app.bad" in messages[0]


def test_main_exits_non_zero_when_a_table_failed(monkeypatch, tmp_path: Path) -> None:
    _flaky_d1(monkeypatch, failures=4)
    monkeypatch.setattr("sys.argv", ["d1_backup", "--db", "app", "--local-dir", str(tmp_path)])

    assert d1_backup.main() == 1

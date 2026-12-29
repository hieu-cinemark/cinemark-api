"""Phim bị tắt trong bộ lọc phim (movies.enabled = 0) thì bài booking của phim không còn được cào lại hay gán ở ingest."""

import asyncio
import sqlite3

from app.repositories.d1 import sql as d1_sql
from app.services.crawl.posts import tracked_posts


def _database(monkeypatch) -> sqlite3.Connection:
    """Hai phim (một đang bật, một đã tắt), mỗi phim một dòng theo dõi Threads."""
    conn = sqlite3.connect(":memory:")
    conn.row_factory = sqlite3.Row
    conn.executescript(
        """
        CREATE TABLE movies (id TEXT PRIMARY KEY, title TEXT, enabled INTEGER, released_at TEXT);
        CREATE TABLE tracked_posts (id TEXT PRIMARY KEY, movie_id TEXT, sheet_url TEXT, platform TEXT, url TEXT, url_key TEXT,
            page TEXT, posted_date TEXT, phase TEXT, grp TEXT, sheet_reacts INTEGER, sheet_comments INTEGER, sheet_shares INTEGER,
            sheet_views INTEGER, crawlable INTEGER, external_id TEXT, match_kind TEXT, status TEXT, created_at TEXT,
            last_queued_at TEXT);
        INSERT INTO movies VALUES ('on', 'Phim bật', 1, NULL), ('off', 'Phim tắt', 0, NULL);
        INSERT INTO tracked_posts (id, movie_id, platform, url, crawlable, external_id, status) VALUES
            ('a', 'on', 'threads', 'https://threads.net/a', 1, '1111111111', 'active'),
            ('b', 'off', 'threads', 'https://threads.net/b', 1, '2222222222', 'active');
        """
    )

    async def d1(sql, params=None, **kwargs):
        rows = [dict(row) for row in conn.execute(sql, params or [])]
        conn.commit()

        return rows

    monkeypatch.setattr(d1_sql, "d1_query", d1)
    monkeypatch.setattr(tracked_posts, "_token_cache", None)

    return conn


def test_recrawl_skips_disabled_movie_and_leaves_its_rows_untouched(monkeypatch):
    conn = _database(monkeypatch)

    stats = asyncio.run(tracked_posts.run_refresh(daily=True))

    assert stats["rows"] == {"threads": 1}
    rows = {row["id"]: row for row in conn.execute("SELECT * FROM tracked_posts")}
    assert rows["a"]["last_queued_at"] is not None
    assert rows["b"]["last_queued_at"] is None
    assert rows["b"]["status"] == "active"


def test_ingest_does_not_attach_posts_of_disabled_movie(monkeypatch):
    _database(monkeypatch)

    tokens = asyncio.run(tracked_posts._tracked_tokens())

    assert tokens == {"1111111111": ("on", "Phim bật")}

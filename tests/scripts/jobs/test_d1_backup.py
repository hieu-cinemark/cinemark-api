"""Kiểm thử cảnh báo dung lượng D1 và job sao lưu D1 lên R2/local."""

from __future__ import annotations

import gzip
import json
from datetime import UTC, datetime
from pathlib import Path

from app.services.ops.ops_alerts import D1_MAX_BYTES, d1_size_alert
from scripts.jobs import d1_backup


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
        if '"users"' in sql and params == [2000, 0]:
            return [{"id": "u1", "email": "a@cinemark.vn"}]
        if '"projects"' in sql and params == [2000, 0]:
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
        if '"posts"' in sql and params and params[1] == 2000 and params[2] == 0:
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

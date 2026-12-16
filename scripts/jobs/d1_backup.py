"""Backup D1 lên R2 (hoặc thư mục local):
- `app` & `config`: export toàn bộ bảng sang `.ndjson.gz` + `manifest.json`.
- `scraper`: export tăng dần `posts`/`comments` theo `scraped_at >= now - since_days` + các bảng danh mục & rollup.

    python -m scripts.jobs.d1_backup --dry-run
    python -m scripts.jobs.d1_backup --db all --since-days 1
    python -m scripts.jobs.d1_backup --db scraper --local-dir backups/d1
"""

from __future__ import annotations

import argparse
import asyncio
import gzip
import hashlib
import json
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

from app.clients.databases.d1 import D1_DATABASES, d1_query, get_database_size
from app.clients.databases.lake import lake_configured, put_object
from app.core.logging import get_logger
from app.core.time import vn_day

logger = get_logger(__name__)

_PAGE_SIZE = 2000
_SCRAPER_INCREMENTAL_TABLES = ("posts", "comments")


def _gzip_ndjson(rows: list[dict[str, Any]]) -> bytes:
    lines = "\n".join(json.dumps(row, ensure_ascii=False, separators=(",", ":")) for row in rows)
    raw = f"{lines}\n".encode() if lines else b""
    return gzip.compress(raw, compresslevel=6)


async def _list_user_tables(database: str) -> list[str]:
    """Liệt kê `user_tables`.

    Args:
        database: Tên cơ sở dữ liệu đích.
    """
    rows = await d1_query(
        "SELECT name FROM sqlite_master WHERE type = 'table' "
        "AND name NOT LIKE 'sqlite_%' AND name NOT LIKE '_cf_%' ORDER BY name",
        database=database,
    )
    if not rows:
        return []
    return [str(row["name"]) for row in rows if row.get("name")]


async def _export_table_rows(
    database: str,
    table: str,
    *,
    since_iso: str | None = None,
) -> list[dict[str, Any]]:
    """Xuất `table_rows`."""
    all_rows: list[dict[str, Any]] = []
    offset = 0
    where = " WHERE scraped_at >= ?" if since_iso is not None else ""
    while True:
        params: list[Any] = [since_iso, _PAGE_SIZE, offset] if since_iso is not None else [_PAGE_SIZE, offset]
        batch = await d1_query(
            f'SELECT * FROM "{table}"{where} LIMIT ? OFFSET ?',
            params=params,
            database=database,
            timeout=30.0,
        )
        if not batch:
            break
        all_rows.extend(batch)
        if len(batch) < _PAGE_SIZE:
            break
        offset += _PAGE_SIZE
    return all_rows


async def _write_artifact(key: str, payload: bytes, *, content_type: str, local_dir: Path | None) -> None:
    """Ghi `artifact`."""
    if lake_configured():
        await put_object(key, payload, content_type=content_type)
    if local_dir is not None:
        target = local_dir / key
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(payload)


async def backup_database(
    database: str,
    *,
    day: str,
    since_iso: str,
    dry_run: bool = False,
    local_dir: Path | None = None,
) -> dict[str, Any]:
    """Backup một database D1 (`app`, `config`, hoặc `scraper`)."""
    size_bytes = await get_database_size(database)
    if database in ("app", "config"):
        mode = "full"
        tables = [(name, None) for name in await _list_user_tables(database)]
    elif database == "scraper":
        mode = "incremental"
        user_tables = await _list_user_tables(database)
        snapshot_tables = [
            name for name in user_tables if name not in _SCRAPER_INCREMENTAL_TABLES and not name.endswith("_shadow")
        ]
        tables = [(name, since_iso) for name in _SCRAPER_INCREMENTAL_TABLES] + [
            (name, None) for name in snapshot_tables
        ]
    else:
        raise ValueError(f"Unsupported database: {database}")

    prefix = f"backups/d1/{mode}/{database}/{day}"
    manifest_tables: dict[str, dict[str, Any]] = {}
    total_rows = 0

    for table, table_since in tables:
        rows = await _export_table_rows(database, table, since_iso=table_since)
        compressed = _gzip_ndjson(rows)
        sha256 = hashlib.sha256(compressed).hexdigest()
        total_rows += len(rows)
        manifest_tables[table] = {
            "rows": len(rows),
            "bytes_gz": len(compressed),
            "sha256": sha256,
            "since": table_since,
        }
        if not dry_run:
            await _write_artifact(
                f"{prefix}/{table}.ndjson.gz",
                compressed,
                content_type="application/gzip",
                local_dir=local_dir,
            )

    manifest = {
        "database": database,
        "mode": mode,
        "day": day,
        "created_at": datetime.now(tz=UTC).isoformat(),
        "database_size_bytes": size_bytes,
        "total_rows": total_rows,
        "tables": manifest_tables,
    }
    if not dry_run:
        await _write_artifact(
            f"{prefix}/manifest.json",
            json.dumps(manifest, ensure_ascii=False, indent=2).encode(),
            content_type="application/json",
            local_dir=local_dir,
        )

    logger.info(
        "d1_backup_done",
        database=database,
        mode=mode,
        day=day,
        tables=len(manifest_tables),
        rows=total_rows,
        size_bytes=size_bytes,
        dry_run=dry_run,
    )
    return manifest


async def run_backup(
    *,
    db: str = "all",
    since_days: int = 1,
    dry_run: bool = False,
    local_dir: Path | None = None,
) -> list[dict[str, Any]]:
    """Chạy `backup`."""
    now = datetime.now(tz=UTC)
    day = vn_day(now)
    since_iso = (now - timedelta(days=since_days)).isoformat()
    targets = list(D1_DATABASES) if db == "all" else [db]

    effective_local = local_dir
    if effective_local is None and not lake_configured():
        effective_local = Path("backups/d1")

    results: list[dict[str, Any]] = []
    for target in targets:
        try:
            results.append(
                await backup_database(
                    target,
                    day=day,
                    since_iso=since_iso,
                    dry_run=dry_run,
                    local_dir=effective_local,
                )
            )
        except Exception as exc:  # noqa: BLE001 - một DB lỗi không chặn các DB còn lại
            logger.error("d1_backup_failed", database=target, error=exc)
    return results


def main() -> int:
    """Chạy điểm vào của công cụ dòng lệnh."""
    parser = argparse.ArgumentParser(
        description="Backup D1 (full cho app/config, incremental cho scraper) lên R2/local."
    )
    parser.add_argument("--db", choices=("all", "scraper", "app", "config"), default="all")
    parser.add_argument("--since-days", type=int, default=1)
    parser.add_argument("--local-dir", type=Path, default=None)
    parser.add_argument("--dry-run", action="store_true")
    args = parser.parse_args()

    asyncio.run(
        run_backup(
            db=args.db,
            since_days=max(1, args.since_days),
            dry_run=args.dry_run,
            local_dir=args.local_dir,
        )
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

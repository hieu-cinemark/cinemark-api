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

from app.clients.databases.d1 import D1_DATABASES, d1_query, database_configured, get_database_size
from app.clients.databases.lake import lake_configured, put_object
from app.clients.utils.telegram import send_telegram_message
from app.core.logging import get_logger
from app.core.time import vn_day

logger = get_logger(__name__)

_PAGE_SIZE = 2000
_SCRAPER_INCREMENTAL_TABLES = ("posts", "comments")
# Số giây chờ trước mỗi lần thử lại một câu đọc D1 bị lỗi.
_RETRY_DELAYS = (2.0, 5.0, 15.0)


class BackupQueryError(Exception):
    """D1 vẫn không trả lời sau khi đã thử lại: dữ liệu đang đọc dở không được coi là đủ."""


async def _query_with_retry(sql: str, params: list[Any] | None = None, *, database: str) -> list[dict[str, Any]]:
    """d1_query trả None khi lỗi (khác [] là hết dòng): thử lại theo _RETRY_DELAYS, hết lượt thì raise BackupQueryError.

    Args:
        sql: Câu lệnh SQL chỉ đọc.
        params: Các tham số kèm theo.
        database: Tên cơ sở dữ liệu đích.
    """
    attempt = 0

    while True:
        rows = await d1_query(sql, params=params, database=database, timeout=30.0)

        if rows is not None:
            return rows

        if attempt >= len(_RETRY_DELAYS):
            raise BackupQueryError(f"D1 query failed after {attempt + 1} attempts on database {database}")
        delay = _RETRY_DELAYS[attempt]
        attempt += 1
        logger.warning("d1_backup_page_retry", database=database, attempt=attempt, sleep_seconds=delay)
        await asyncio.sleep(delay)


def _gzip_ndjson(rows: list[dict[str, Any]]) -> bytes:
    lines = "\n".join(json.dumps(row, ensure_ascii=False, separators=(",", ":")) for row in rows)
    raw = f"{lines}\n".encode() if lines else b""
    return gzip.compress(raw, compresslevel=6)


async def _list_user_tables(database: str) -> list[str]:
    """Liệt kê `user_tables`.

    Args:
        database: Tên cơ sở dữ liệu đích.
    """
    rows = await _query_with_retry(
        "SELECT name FROM sqlite_master WHERE type = 'table' "
        "AND name NOT LIKE 'sqlite_%' AND name NOT LIKE '_cf_%' ORDER BY name",
        database=database,
    )
    return [str(row["name"]) for row in rows if row.get("name")]


async def _key_columns(database: str, table: str) -> list[str]:
    """Cột khoá dùng để phân trang của bảng: rỗng là bảng thường (phân trang theo rowid), bảng WITHOUT ROWID thì trả các cột
    khoá chính theo đúng thứ tự khai báo.

    Args:
        database: Tên cơ sở dữ liệu đích.
        table: Tên bảng.
    """
    rows = await _query_with_retry(
        "SELECT sql FROM sqlite_master WHERE type = 'table' AND name = ?",
        params=[table],
        database=database,
    )
    create_sql = ""

    if rows:
        create_sql = str(rows[0].get("sql") or "")
    # Tuỳ chọn WITHOUT ROWID nằm sau dấu ")" cuối cùng của CREATE TABLE.
    table_options = create_sql[create_sql.rfind(")") + 1 :].upper().split()

    if "WITHOUT" not in table_options:
        return []
    columns = await _query_with_retry(f'PRAGMA table_info("{table}")', database=database)
    primary_key = [column for column in columns if column.get("pk")]
    primary_key.sort(key=lambda column: column["pk"])

    return [str(column["name"]) for column in primary_key]


async def _export_table_rows(
    database: str,
    table: str,
    *,
    since_iso: str | None = None,
) -> list[dict[str, Any]]:
    """Xuất `table_rows`.

    Phân trang theo khoá (keyset), không dùng OFFSET: OFFSET đọc lại mọi dòng phía trước ở mỗi trang, D1 tính tiền theo dòng đọc.
    Bảng xuất tăng dần đi theo index scraped_at (mới trước, cũ sau), khoá của bảng chỉ để tách các dòng trùng scraped_at.

    Args:
        database: Tên cơ sở dữ liệu đích.
        table: Tên bảng.
        since_iso: Chỉ lấy dòng có scraped_at từ mốc này; None là lấy cả bảng.
    """
    primary_key = await _key_columns(database, table)

    if primary_key:
        select_columns = "*"
        key_sql = ", ".join(f'"{column}"' for column in primary_key)
        key_fields = primary_key
    else:
        select_columns = "rowid AS _backup_rowid, *"
        key_sql = "rowid"
        key_fields = ["_backup_rowid"]
    marks = ", ".join("?" for _ in key_fields)

    if len(key_fields) > 1:
        after_key = f"({key_sql}) > ({marks})"
    else:
        after_key = f"{key_sql} > {marks}"
    order_by = key_sql

    if since_iso is not None:
        order_by = f"scraped_at DESC, {key_sql}"

    all_rows: list[dict[str, Any]] = []
    last_key: list[Any] | None = None
    last_scraped_at: str | None = None

    while True:
        conditions: list[str] = []
        params: list[Any] = []

        if since_iso is not None:
            conditions.append("scraped_at >= ?")
            params.append(since_iso)

        if last_key is not None:
            if since_iso is not None:
                # Chặn trên bằng scraped_at của dòng cuối để trang sau bắt đầu đúng chỗ đó trong index.
                conditions.append(f"scraped_at <= ? AND (scraped_at < ? OR {after_key})")
                params.extend([last_scraped_at, last_scraped_at])
            else:
                conditions.append(after_key)
            params.extend(last_key)
        where = ""

        if conditions:
            where = " WHERE " + " AND ".join(conditions)
        params.append(_PAGE_SIZE)
        batch = await _query_with_retry(
            f'SELECT {select_columns} FROM "{table}"{where} ORDER BY {order_by} LIMIT ?',
            params,
            database=database,
        )

        if not batch:
            break
        last_key = [batch[-1].get(field) for field in key_fields]
        last_scraped_at = batch[-1].get("scraped_at")

        for row in batch:
            row.pop("_backup_rowid", None)
        all_rows.extend(batch)

        if len(batch) < _PAGE_SIZE:
            break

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
    failed_tables: list[str] = []
    total_rows = 0

    for table, table_since in tables:
        try:
            rows = await _export_table_rows(database, table, since_iso=table_since)
        except BackupQueryError as exc:
            # Không ghi file cụt: chỉ đánh dấu bảng lỗi trong manifest rồi làm tiếp bảng khác.
            logger.error("d1_backup_table_failed", database=database, table=table, error=exc)
            failed_tables.append(table)
            manifest_tables[table] = {
                "status": "failed",
                "since": table_since,
            }
            continue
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
        "failed_tables": failed_tables,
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
    """Chạy `backup`. DB hoặc bảng nào lỗi thì có trong `failed_tables` của kết quả và được báo qua Telegram."""
    now = datetime.now(tz=UTC)
    day = vn_day(now)
    since_iso = (now - timedelta(days=since_days)).isoformat()
    targets = list(D1_DATABASES) if db == "all" else [db]

    effective_local = local_dir
    if effective_local is None and not lake_configured():
        effective_local = Path("backups/d1")

    results: list[dict[str, Any]] = []
    for target in targets:
        # DB chưa cấu hình (thiếu database_id) thì bỏ qua như trước, không coi là lỗi sao lưu.
        if not database_configured(target):
            logger.info("d1_backup_skipped", database=target)
            continue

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
            results.append({"database": target, "failed_tables": ["*"]})
    failures = _failed_names(results)

    if failures and not dry_run:
        await send_telegram_message(f"Sao lưu D1 ngày {day} thất bại: {', '.join(failures)}")

    return results


def _failed_names(results: list[dict[str, Any]]) -> list[str]:
    """Danh sách "database.bảng" bị lỗi trong một lượt ("database.*" là lỗi cả database)."""
    names: list[str] = []

    for result in results:
        for table in result.get("failed_tables") or []:
            names.append(f"{result['database']}.{table}")

    return names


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

    results = asyncio.run(
        run_backup(
            db=args.db,
            since_days=max(1, args.since_days),
            dry_run=args.dry_run,
            local_dir=args.local_dir,
        )
    )

    if _failed_names(results):
        return 1

    return 0


if __name__ == "__main__":
    raise SystemExit(main())

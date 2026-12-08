"""Dọn raw_json cũ trên D1 (2026-11-05): chép nguyên bản lên R2 trước, kiểm tra đã có trên R2, rồi mới bỏ khỏi D1.

D1 đã dùng ~7,6 GB, trong đó raw_json của comment ~1,65 GB và của bài ~0,65 GB (đo mẫu 05/11). Comment không có chỗ nào đọc
raw_json trừ tệp đính kèm (trim_comment_raw) nên chỉ giữ phần đó; bài chỉ giữ các khoá đang được đọc (app.repositories.d1.posts.RAW_JSON_KEEP). Bản gốc nằm ở
archive/raw_json/<bảng>/ trên bucket lake, mỗi lô một file gzip NDJSON {"id", "raw_json"}.

Chạy giờ vắng vì mỗi lô là vài lệnh D1. Con trỏ lưu ở file local nên dừng rồi chạy lại được; D1 quá tải thì nghỉ rồi thử lại.

    python -m scripts.tools.trim_raw_json --table comments --dry-run
    python -m scripts.tools.trim_raw_json --table comments --max-batches 5
    python -m scripts.tools.trim_raw_json --table posts
"""

from __future__ import annotations

import argparse
import asyncio
import gzip
import json
from pathlib import Path
from typing import Any

import boto3
from sqlalchemy import Update, select

from app.core.config import settings
from app.core.logging import get_logger
from app.repositories.d1.comments import trim_comment_raw
from app.repositories.d1.post_raw import trim_post_raw
from app.repositories.d1.sql import d1_exec
from app.repositories.d1.tables import comments as comments_table
from app.repositories.d1.tables import posts as posts_table

logger = get_logger(__name__)

BATCH_SIZE = 500
UPDATE_CHUNK = 90  # D1 tối đa 100 tham số mỗi câu
PAUSE_SECONDS = 1.0
OVERLOAD_PAUSE_SECONDS = 60.0
ROOT = Path(__file__).resolve().parents[2]


def cursor_file(table: str) -> Path:
    return ROOT / "data" / f"trim_raw_json_{table}.cursor"


def build_updates(table: str, rows: list[dict[str, Any]]) -> list[Update]:
    """Các câu UPDATE cho một lô. Bài đã gọn sẵn thì không cần ghi lại."""
    if table == "comments":
        empty = []
        media = []
        for row in rows:
            kept = trim_comment_raw(json.loads(row["raw_json"]))
            if kept:
                media.append(
                    comments_table.update().where(comments_table.c.id == row["id"]).values(raw_json=json.dumps(kept))
                )
            else:
                empty.append(row["id"])
        return [
            comments_table.update().where(comments_table.c.id.in_(empty[i : i + UPDATE_CHUNK])).values(raw_json=None)
            for i in range(0, len(empty), UPDATE_CHUNK)
        ] + media
    updates = []
    for row in rows:
        trimmed = trim_post_raw(json.loads(row["raw_json"]))
        text = json.dumps(trimmed) if trimmed else None
        if text != row["raw_json"]:
            updates.append(posts_table.update().where(posts_table.c.id == row["id"]).values(raw_json=text))
    return updates


async def archive(client: Any, table: str, rows: list[dict[str, Any]]) -> str:
    """Trả về key đã xác nhận có trên R2. Lỗi thì ném ra, lô này không bị đụng tới."""
    key = f"archive/raw_json/{table}/{rows[0]['id']}__{rows[-1]['id']}.ndjson.gz"
    lines = "".join(
        json.dumps({"id": row["id"], "raw_json": row["raw_json"]}, ensure_ascii=False) + "\n" for row in rows
    )
    body = gzip.compress(lines.encode("utf-8"))
    await asyncio.to_thread(client.put_object, Bucket=settings.lake_bucket, Key=key, Body=body)
    head = await asyncio.to_thread(client.head_object, Bucket=settings.lake_bucket, Key=key)
    if head["ContentLength"] != len(body):
        raise RuntimeError(f"archive_size_mismatch:{key}")
    return key


async def main(args: argparse.Namespace) -> None:
    """Điểm vào dòng lệnh dọn `raw_json` cũ trên D1: chép bản gốc lên R2 (archive/raw_json/), kiểm tra đã có rồi mới
    bỏ phần không còn được đọc khỏi D1."""
    client = boto3.client(
        "s3",
        endpoint_url=settings.r2_endpoint,
        aws_access_key_id=settings.r2_access_key_id,
        aws_secret_access_key=settings.r2_secret_access_key,
    )
    path = cursor_file(args.table)
    last_id = path.read_text().strip() if path.exists() else ""
    batches = rows_done = bytes_seen = 0
    while not args.max_batches or batches < args.max_batches:
        table = comments_table if args.table == "comments" else posts_table
        stmt = (
            select(table.c.id, table.c.raw_json)
            .where(table.c.id > last_id, table.c.raw_json.is_not(None))
            .order_by(table.c.id)
            .limit(BATCH_SIZE)
        )
        rows = await d1_exec(stmt, timeout=60.0, quiet=True)
        if rows is None:
            logger.warning("trim_raw_json_read_failed", pause_seconds=OVERLOAD_PAUSE_SECONDS)
            await asyncio.sleep(OVERLOAD_PAUSE_SECONDS)
            continue
        if not rows:
            break
        bytes_seen += sum(len(row["raw_json"]) for row in rows)
        updates = build_updates(args.table, rows)
        if args.dry_run:
            logger.info(
                "trim_raw_json_dry_run",
                rows=len(rows),
                updates=len(updates),
                megabytes=round(bytes_seen / 1e6, 1),
            )
            return
        await archive(client, args.table, rows)
        for stmt in updates:
            while await d1_exec(stmt, timeout=60.0, quiet=True) is None:
                logger.warning("trim_raw_json_write_failed", pause_seconds=OVERLOAD_PAUSE_SECONDS)
                await asyncio.sleep(OVERLOAD_PAUSE_SECONDS)
        last_id = rows[-1]["id"]
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(last_id)
        batches += 1
        rows_done += len(rows)
        if batches % 20 == 0:
            logger.info("trim_raw_json_progress", rows=rows_done, megabytes=round(bytes_seen / 1e6))
        await asyncio.sleep(PAUSE_SECONDS)
    logger.info("trim_raw_json_finished", rows=rows_done, megabytes=round(bytes_seen / 1e6))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--table", choices=("comments", "posts"), required=True)
    parser.add_argument("--dry-run", action="store_true", help="đọc một lô rồi dừng, không ghi gì")
    parser.add_argument("--max-batches", type=int, default=0)
    asyncio.run(main(parser.parse_args()))

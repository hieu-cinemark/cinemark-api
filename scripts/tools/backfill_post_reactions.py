"""Điền một lần hai cột posts.reactions_json / posts.collect_count từ raw_json cho các bài đã có.

Chỉ chạy SAU khi D1 scraper đã có hai cột và cinemark-api bản mới đã deploy. Chạy lại an toàn: chỉ đụng dòng mà cả hai cột
còn NULL và raw_json có ít nhất một trong hai khoá. Quét theo từng khoảng rowid; D1 lỗi quá số lần thử thì dừng và log
next_rowid để chạy tiếp bằng --start-rowid.

    python -m scripts.tools.backfill_post_reactions --dry-run
    python -m scripts.tools.backfill_post_reactions
    python -m scripts.tools.backfill_post_reactions --start-rowid 120001 --batch-size 1000
"""

from __future__ import annotations

import argparse
import asyncio
from typing import Any

from app.clients.databases.d1 import d1_query
from app.core.logging import get_logger

logger = get_logger(__name__)

BATCH_SIZE = 2000
MAX_ATTEMPTS = 5
RETRY_BASE_SECONDS = 2.0
PAUSE_SECONDS = 0.5
QUERY_TIMEOUT_SECONDS = 60.0

# Điều kiện chung của chạy thử và chạy thật.
PENDING_SQL = """
rowid BETWEEN ? AND ?
AND reactions_json IS NULL
AND collect_count IS NULL
AND (json_extract(raw_json, '$.reactions') IS NOT NULL OR json_extract(raw_json, '$.collect_count') IS NOT NULL)
"""

COUNT_SQL = f"SELECT COUNT(*) AS total FROM posts WHERE {PENDING_SQL}"

UPDATE_SQL = f"""
UPDATE posts
SET reactions_json = json_extract(raw_json, '$.reactions'),
    collect_count = json_extract(raw_json, '$.collect_count')
WHERE {PENDING_SQL}
RETURNING rowid
"""


async def _query_with_retry(sql: str, params: list[Any]) -> list[dict[str, Any]] | None:
    """Chạy một câu D1, lỗi thì chờ lâu dần rồi thử lại. UPDATE ở đây chạy lại không đổi kết quả. None khi hết lượt."""
    for attempt in range(1, MAX_ATTEMPTS + 1):
        rows = await d1_query(sql, params, timeout=QUERY_TIMEOUT_SECONDS)

        if rows is not None:
            return rows

        if attempt < MAX_ATTEMPTS:
            logger.warning("backfill_post_reactions_retry", attempt=attempt, params=params)
            await asyncio.sleep(RETRY_BASE_SECONDS * 2 ** (attempt - 1))

    return None


async def backfill(start_rowid: int, batch_size: int, dry_run: bool) -> bool:
    """Quét bảng posts theo lô rowid. Trả về False khi phải dừng vì D1 lỗi."""
    max_rows = await _query_with_retry("SELECT MAX(rowid) AS max_rowid FROM posts", [])

    if max_rows is None:
        logger.error("backfill_post_reactions_failed", next_rowid=start_rowid)

        return False

    max_rowid = max_rows[0]["max_rowid"] or 0
    total = 0
    logger.info(
        "backfill_post_reactions_started",
        start_rowid=start_rowid,
        max_rowid=max_rowid,
        batch_size=batch_size,
        dry_run=dry_run,
    )

    for first in range(start_rowid, max_rowid + 1, batch_size):
        last = first + batch_size - 1

        if dry_run:
            rows = await _query_with_retry(COUNT_SQL, [first, last])
        else:
            rows = await _query_with_retry(UPDATE_SQL, [first, last])

        if rows is None:
            logger.error("backfill_post_reactions_failed", next_rowid=first, total=total)

            return False

        if dry_run:
            count = rows[0]["total"] if rows else 0
        else:
            count = len(rows)

        total += count
        logger.info("backfill_post_reactions_batch", first_rowid=first, last_rowid=last, rows=count, total=total)

        if not dry_run:
            await asyncio.sleep(PAUSE_SECONDS)

    logger.info("backfill_post_reactions_finished", total=total, dry_run=dry_run)

    return True


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--dry-run", action="store_true", help="only count rows that would be updated, write nothing")
    parser.add_argument("--start-rowid", type=int, default=1, help="resume from this rowid")
    parser.add_argument("--batch-size", type=int, default=BATCH_SIZE, help="rowid range per batch")
    parsed = parser.parse_args()

    if parsed.batch_size < 1:
        parser.error("--batch-size must be >= 1")

    if not asyncio.run(backfill(parsed.start_rowid, parsed.batch_size, parsed.dry_run)):
        raise SystemExit(1)

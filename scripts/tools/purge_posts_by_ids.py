"""Xoá một danh sách bài theo id (kèm bình luận và các bảng con), có sao lưu trước - dùng khi người vận hành đã chốt danh sách bài cần bỏ
(ví dụ bài tiếng nước ngoài của Dune 3 / Avengers, 24/12/2026).

Cùng cơ chế với purge_old_part_posts và app/services/relevance/cleanup.py: SAO LƯU lên R2 (backups/purge_<lý do>/<ngày>/<mã lượt>/) và/hoặc
thư mục cục bộ (jsonl.gz) TRƯỚC khi xoá - không có chỗ sao lưu nào thì từ chối xoá; xoá bảng con rồi mới xoá bài; trừ số thống kê ngày.
Lô xoá co giãn theo số bình luận: tối đa 150 bài và không quá ~5.000 bình luận mỗi lô (đếm trước, lô nào vượt thì chia đôi).
Id không còn trong D1 thì bỏ qua. Mặc định chỉ in kế hoạch (dry-run).

    .venv/bin/python -m scripts.tools.purge_posts_by_ids --ids-file ids.json --reason foreign_language --backup-dir ~/purge_backup/x
    .venv/bin/python -m scripts.tools.purge_posts_by_ids --ids-file ids.json --reason foreign_language --backup-dir ... --apply
"""

from __future__ import annotations

import argparse
import asyncio
import json
import re
import uuid
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from sqlalchemy import func, select

from app.clients.databases.lake import lake_configured
from app.core.logging import get_logger
from app.repositories.d1.sql import json_values
from app.repositories.d1.tables import posts as posts_table
from app.services.relevance.cleanup import (
    _BACKUP_TABLE_OBJECTS,
    _BACKUP_TABLES,
    _back_up_batch,
    _batch_condition,
    _delete_batch,
    _run_stmt,
)
from app.services.stats.reconcile import subtract_deleted

logger = get_logger(__name__)

# Tối đa 150 bài mỗi lô, nghỉ 1,5 giây giữa các lô (cùng purge_old_part_posts) để D1 không quá tải (7429).
BATCH_SIZE = 150
BATCH_PAUSE_SECONDS = 1.5
# Lô nào có nhiều hơn số bình luận này thì chia nhỏ (trừ khi chỉ còn một bài).
MAX_COMMENTS_PER_BATCH = 5000
# Số id tra tồn tại mỗi câu.
LOOKUP_SIZE = 500
SAMPLE_COUNT = 10


def load_ids(path: Path) -> list[str]:
    """Đọc danh sách id từ file JSON (list chuỗi), bỏ trùng và giữ thứ tự.

    Args:
        path: File JSON chứa list id bài.
    """
    data = json.loads(path.read_text(encoding="utf-8"))

    if not isinstance(data, list):
        raise SystemExit("File ids phải là một JSON list các id bài.")
    ids: list[str] = []
    seen: set[str] = set()

    for item in data:
        post_id = str(item)

        if post_id in seen:
            continue
        seen.add(post_id)
        ids.append(post_id)

    return ids


def safe_reason(reason: str) -> str:
    """Lý do dùng trong khoá R2: chỉ giữ chữ, số, gạch dưới, gạch ngang."""
    cleaned = re.sub(r"[^A-Za-z0-9_-]+", "_", reason).strip("_")

    if not cleaned:
        raise SystemExit("--reason không hợp lệ.")

    return cleaned


async def find_existing(ids: list[str]) -> list[dict[str, Any]]:
    """Các bài còn trong D1 (id, nền tảng, phim, ngày đăng, đoạn đầu nội dung); id không còn thì bị bỏ qua."""
    found: list[dict[str, Any]] = []

    for start in range(0, len(ids), LOOKUP_SIZE):
        chunk = ids[start : start + LOOKUP_SIZE]
        rows = await _run_stmt(
            select(
                posts_table.c.id,
                posts_table.c.platform,
                posts_table.c.movie_id,
                posts_table.c.posted_at,
                func.substr(posts_table.c.content, 1, 200).label("content"),
            ).where(posts_table.c.id.in_(json_values(chunk)))
        )
        found.extend(rows)

    return found


async def count_table(table: str, column: str | None, batch: list[str]) -> int:
    """Số dòng của một bảng thuộc lô bài (bảng con đếm theo post_id có index)."""
    obj = _BACKUP_TABLE_OBJECTS[table]
    rows = await _run_stmt(
        select(func.count().label("n")).select_from(obj).where(_batch_condition(table, column, batch))
    )

    return int(rows[0]["n"])


async def plan_batches(ids: list[str]) -> tuple[list[list[str]], dict[str, int]]:
    """Chia id thành các lô co giãn: mỗi lô tối đa BATCH_SIZE bài và không quá MAX_COMMENTS_PER_BATCH bình luận (đếm trước,
    vượt thì chia đôi). Trả về (các lô, tổng số dòng mỗi bảng)."""
    totals: dict[str, int] = {table: 0 for table, _ in _BACKUP_TABLES}
    batches: list[list[str]] = []

    async def settle(batch: list[str]) -> None:
        comments = await count_table("comments", "post_id", batch)

        if comments > MAX_COMMENTS_PER_BATCH and len(batch) > 1:
            middle = len(batch) // 2
            await settle(batch[:middle])
            await settle(batch[middle:])

            return
        totals["comments"] += comments
        batches.append(batch)

    for start in range(0, len(ids), BATCH_SIZE):
        await settle(ids[start : start + BATCH_SIZE])

    for batch in batches:
        for table, column in _BACKUP_TABLES:
            if table in ("posts", "comments"):
                continue
            totals[table] += await count_table(table, column, batch)
    totals["posts"] = len(ids)

    return batches, totals


def summarize(rows: list[dict[str, Any]]) -> dict[str, dict[str, int]]:
    """Đếm bài theo phim và theo nền tảng."""
    by_movie: dict[str, int] = {}
    by_platform: dict[str, int] = {}

    for row in rows:
        movie = str(row.get("movie_id") or "(không có phim)")
        platform = str(row.get("platform") or "(không rõ)")
        by_movie[movie] = by_movie.get(movie, 0) + 1
        by_platform[platform] = by_platform.get(platform, 0) + 1

    return {"by_movie": by_movie, "by_platform": by_platform}


def by_movie_platform(rows: list[dict[str, Any]]) -> dict[str, int]:
    """Đếm bài theo cặp "phim / nền tảng"."""
    counts: dict[str, int] = {}

    for row in rows:
        key = f"{row.get('movie_id') or '(không có phim)'} / {row.get('platform') or '(không rõ)'}"
        counts[key] = counts.get(key, 0) + 1

    return counts


async def delete_all(batches: list[list[str]], run_key: str, local_dir: Path | None) -> dict[str, int]:
    """Sao lưu rồi xoá từng lô; trừ thống kê ngày sau mỗi lô."""
    totals: dict[str, Any] = {"posts": 0, "comments": 0, "snapshots": 0, "transcripts": 0, "batches": 0}
    deleted_ids: list[str] = []

    for number, batch in enumerate(batches):
        backup = await _back_up_batch(batch, run_key, number, local_dir, deleted_ids)
        await _delete_batch(batch, totals)

        try:
            await subtract_deleted(backup["posts"], backup["comments"])
        except Exception as exc:  # noqa: BLE001 - dữ liệu đã xoá; số thống kê lệch chỉ được báo
            logger.warning("purge_posts_by_ids_stats_subtract_failed", error=exc)
        logger.info(
            "purge_posts_by_ids_batch_deleted",
            batch=number,
            batches=len(batches),
            posts=len(batch),
            comments=len(backup["comments"]),
        )
        await asyncio.sleep(BATCH_PAUSE_SECONDS)

    return totals


async def run(ids_file: Path, reason: str, backup_dir: Path | None, apply: bool) -> None:
    """Đọc danh sách id, in kế hoạch; khi apply thì sao lưu rồi xoá.

    Args:
        ids_file: File JSON list id bài.
        reason: Lý do (ghi vào khoá sao lưu và log).
        backup_dir: Thư mục sao lưu cục bộ (jsonl.gz); có thể bỏ khi R2 đã cấu hình.
        apply: True thì xoá thật, False chỉ đếm và log.
    """
    reason = safe_reason(reason)

    if apply and not lake_configured() and backup_dir is None:
        raise SystemExit("Không có chỗ sao lưu (R2 chưa cấu hình, thiếu --backup-dir) - từ chối xoá.")
    ids = load_ids(ids_file)
    rows = await find_existing(ids)
    existing_ids = [row["id"] for row in rows]
    logger.info(
        "purge_posts_by_ids_found",
        reason=reason,
        ids_in_file=len(ids),
        found=len(existing_ids),
        missing=len(ids) - len(existing_ids),
    )
    logger.info("purge_posts_by_ids_groups", by_movie_platform=by_movie_platform(rows), **summarize(rows))

    for row in rows[:: max(1, len(rows) // SAMPLE_COUNT)][:SAMPLE_COUNT]:
        logger.info(
            "purge_posts_by_ids_sample",
            post_id=row["id"],
            platform=row["platform"],
            movie_id=row["movie_id"],
            posted_at=row["posted_at"],
            content=(row["content"] or "")[:100],
        )

    if not existing_ids:
        return
    batches, table_totals = await plan_batches(existing_ids)
    logger.info("purge_posts_by_ids_children", batches=len(batches), **table_totals)

    if not apply:
        logger.info("purge_posts_by_ids_dry_run", hint="thêm --apply để xoá (có sao lưu)")

        return
    run_key = f"backups/purge_{reason}/{datetime.now(UTC):%Y-%m-%d}/{uuid.uuid4().hex[:8]}"
    totals = await delete_all(batches, run_key, backup_dir)
    logger.info("purge_posts_by_ids_done", run_key=run_key, **totals)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--ids-file", type=Path, required=True, help="JSON list id bài cần xoá")
    parser.add_argument("--reason", required=True, help="lý do, ghi vào khoá sao lưu và log")
    parser.add_argument("--backup-dir", type=Path, help="thư mục sao lưu cục bộ (jsonl.gz)")
    parser.add_argument("--apply", action="store_true")
    args = parser.parse_args()
    asyncio.run(run(args.ids_file, args.reason, args.backup_dir, args.apply))

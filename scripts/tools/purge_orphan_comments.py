"""Xoá dữ liệu MỒ CÔI trên D1: dòng của comments / post_engagement_snapshots / post_comment_value / post_visuals có post_id
không còn dòng nào trong posts.id (D1 không có khoá ngoại nên bài bị xoá, hoặc bài chưa từng được lưu, để lại con mồ côi).
Đo 20/12/2026: comments ~7,7 triệu dòng, ~5 triệu mồ côi (chủ yếu TikTok).

Cách tìm (thân thiện index): duyệt từng trang post_id DISTINCT của bảng con bằng con trỏ `post_id > ? ORDER BY post_id LIMIT ?`
(dùng index theo post_id), mỗi post_id kèm cờ `NOT EXISTS (SELECT 1 FROM posts WHERE id = post_id)` (tra khoá chính posts).
Gom đủ `--batch-posts` post_id mồ côi thành một lô rồi xử lý. Mỗi câu D1 đều nhỏ (D1 giới hạn ~30 giây và hay báo 7429).

Mỗi lô khi --apply: lấy từng khúc dòng (`--chunk-rows`, mặc định 2000) -> SAO LƯU gzip jsonl lên R2
(backups/orphan_comments/<ngày>/<mã lượt>/NNN-PP-<bảng>.jsonl.gz + NNN-<bảng>-post_ids.json.gz) -> mới xoá đúng các dòng đó, câu xoá
còn kèm NOT EXISTS để không xoá nhầm nếu bài vừa được lưu lại. Chạy lại là tiếp tục (dòng đã xoá không còn mồ côi). Không cấu hình
R2 thì từ chối --apply. Mặc định là dry-run: chỉ đếm, không ghi gì.

    .venv/bin/python -m scripts.tools.purge_orphan_comments --report --limit-batches 20     # khảo sát mẫu
    .venv/bin/python -m scripts.tools.purge_orphan_comments --limit-batches 20               # dry-run
    .venv/bin/python -m scripts.tools.purge_orphan_comments --apply --limit-batches 5        # xoá thử 5 lô
    .venv/bin/python -m scripts.tools.purge_orphan_comments --apply --table comments
"""

from __future__ import annotations

import argparse
import asyncio
import gzip
import json
import re
import uuid
from collections import Counter
from collections.abc import AsyncIterator
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from app.clients.databases.lake import lake_configured, put_object
from app.core.logging import get_logger
from app.core.time import vn_day
from app.services.relevance.cleanup import _run

logger = get_logger(__name__)

# Các bảng con khoá theo post_id (tên bảng/cột dưới đây là hằng của repo, không phải đầu vào người dùng nên ghép thẳng vào SQL).
TABLES = ("comments", "post_engagement_snapshots", "post_comment_value", "post_visuals")
# Bảng có cột id riêng (một bài nhiều dòng): xoá theo id từng khúc. Bảng còn lại khoá chính chính là post_id (mỗi bài một dòng).
ID_TABLES = ("comments", "post_engagement_snapshots")

PAGE_SIZE = 2000  # số post_id DISTINCT mỗi trang quét
BATCH_POSTS = 300  # số post_id mồ côi mỗi lô
CHUNK_ROWS = 2000  # số dòng tối đa mỗi câu SELECT sao lưu / DELETE
BATCH_PAUSE_SECONDS = 1.5  # nghỉ giữa các câu ghi để D1 khỏi quá tải (7429)

POST_ID_PATTERN = re.compile(r"^post_[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$")
LOCAL_BACKUP_GLOB = "cinemark-ml/purge_backup/*/ids.json"

# Điều kiện "bài cha không còn" dùng chung cho SELECT/DELETE (bí danh bảng con là t).
NO_PARENT_SQL = "NOT EXISTS (SELECT 1 FROM posts WHERE posts.id = t.post_id)"


async def fetch_page(table: str, after: str, page_size: int) -> list[dict[str, Any]]:
    """Một trang post_id DISTINCT lớn hơn `after`, mỗi dòng kèm cờ orphan (1 = posts không có id này).

    Args:
        table: Bảng con cần quét.
        after: Con trỏ - chỉ lấy post_id lớn hơn giá trị này.
        page_size: Số post_id tối đa của trang.
    """
    sql = (
        "SELECT t.post_id AS post_id, " + NO_PARENT_SQL + " AS orphan "
        f"FROM (SELECT DISTINCT post_id FROM {table} WHERE post_id > ? ORDER BY post_id LIMIT ?) AS t"
    )
    rows = await _run(sql, [after, page_size])

    return sorted(rows, key=lambda row: row["post_id"])


async def iter_orphan_batches(table: str, batch_posts: int, page_size: int, after: str) -> AsyncIterator[list[str]]:
    """Duyệt bảng theo trang và nhả từng lô `batch_posts` post_id mồ côi (lô cuối có thể ngắn hơn).

    Args:
        table: Bảng con cần quét.
        batch_posts: Số post_id mồ côi mỗi lô.
        page_size: Số post_id DISTINCT mỗi trang quét.
        after: Con trỏ bắt đầu (chuỗi rỗng = từ đầu bảng).
    """
    pending: list[str] = []
    cursor = after

    while True:
        page = await fetch_page(table, cursor, page_size)

        if not page:
            break

        cursor = page[-1]["post_id"]
        found = 0

        for row in page:
            if row["orphan"]:
                pending.append(row["post_id"])
                found += 1
        logger.info("purge_orphan_page", table=table, scanned=len(page), orphans=found, cursor=cursor)

        while len(pending) >= batch_posts:
            yield pending[:batch_posts]
            pending = pending[batch_posts:]

        if len(page) < page_size:
            break

    if pending:
        yield pending


async def count_rows(table: str, post_ids: list[str]) -> int:
    """Số dòng của bảng con thuộc các post_id này.

    Args:
        table: Bảng con.
        post_ids: Các post_id mồ côi của lô.
    """
    rows = await _run(
        f"SELECT COUNT(*) AS n FROM {table} WHERE post_id IN (SELECT value FROM json_each(?))",
        [json.dumps(post_ids)],
    )

    return rows[0]["n"]


async def back_up_rows(table: str, rows: list[dict[str, Any]], run_key: str, batch_no: int, part_no: int) -> None:
    """Ghi các dòng sắp xoá lên R2 dạng jsonl.gz.

    Args:
        table: Bảng con.
        rows: Các dòng đầy đủ (SELECT *).
        run_key: Tiền tố R2 của lượt chạy.
        batch_no: Số thứ tự lô.
        part_no: Số thứ tự khúc trong lô.
    """
    body = gzip.compress(("\n".join(json.dumps(row, ensure_ascii=False) for row in rows) + "\n").encode())
    await put_object(f"{run_key}/{batch_no:03d}-{part_no:02d}-{table}.jsonl.gz", body)


async def purge_batch(table: str, post_ids: list[str], run_key: str, batch_no: int, chunk_rows: int) -> int:
    """Sao lưu rồi xoá mọi dòng mồ côi của một lô post_id, từng khúc `chunk_rows` dòng; trả số dòng đã xoá.

    Thứ tự bắt buộc: SELECT -> put_object (R2) -> DELETE. Backup lỗi thì ném lỗi và KHÔNG xoá.

    Args:
        table: Bảng con.
        post_ids: Các post_id mồ côi của lô.
        run_key: Tiền tố R2 của lượt chạy.
        batch_no: Số thứ tự lô.
        chunk_rows: Số dòng tối đa mỗi khúc.
    """
    key_column = "id" if table in ID_TABLES else "post_id"
    ids_body = gzip.compress(json.dumps(post_ids).encode())
    await put_object(f"{run_key}/{batch_no:03d}-{table}-post_ids.json.gz", ids_body)

    deleted_total = 0
    part_no = 0

    while True:
        rows = await _run(
            f"SELECT * FROM {table} AS t WHERE t.post_id IN (SELECT value FROM json_each(?)) AND {NO_PARENT_SQL} LIMIT ?",
            [json.dumps(post_ids), chunk_rows],
        )

        if not rows:
            break

        part_no += 1
        await back_up_rows(table, rows, run_key, batch_no, part_no)

        row_keys = [row[key_column] for row in rows]
        deleted = await _run(
            f"DELETE FROM {table} AS t WHERE t.{key_column} IN (SELECT value FROM json_each(?)) AND {NO_PARENT_SQL} "
            "RETURNING 1 AS x",
            [json.dumps(row_keys)],
        )
        deleted_total += len(deleted)
        await asyncio.sleep(BATCH_PAUSE_SECONDS)

        # Khúc cuối (ít hơn chunk_rows) nghĩa là hết dòng mồ côi; xoá được 0 dòng là bài cha vừa xuất hiện lại - dừng, tránh lặp vô hạn.
        if len(rows) < chunk_rows or not deleted:
            break

    return deleted_total


def new_run_key() -> str:
    """Tiền tố R2 của lượt chạy: backups/orphan_comments/<ngày VN>/<mã lượt>."""

    return f"backups/orphan_comments/{vn_day()}/{datetime.now(UTC):%H%M%S}-{uuid.uuid4().hex[:6]}"


def load_local_backup_ids() -> set[str]:
    """Các post_id nằm trong file ids.json của những lượt purge cũ lưu cục bộ (~/cinemark-ml/purge_backup)."""
    ids: set[str] = set()

    for path in sorted(Path.home().glob(LOCAL_BACKUP_GLOB)):
        try:
            data = json.loads(path.read_text())
        except OSError, ValueError:
            continue

        if isinstance(data, list):
            ids.update(str(item) for item in data)

    return ids


async def survey_comment_batch(post_ids: list[str]) -> list[dict[str, Any]]:
    """Số bình luận mồ côi của lô theo tháng (COALESCE(first_seen_at, scraped_at)) và nền tảng.

    Args:
        post_ids: Các post_id mồ côi của lô.
    """

    return await _run(
        "SELECT substr(COALESCE(first_seen_at, scraped_at), 1, 7) AS month, platform, COUNT(*) AS n "
        "FROM comments WHERE post_id IN (SELECT value FROM json_each(?)) GROUP BY month, platform",
        [json.dumps(post_ids)],
    )


def print_report(
    table_totals: dict[str, dict[str, int]],
    by_month: Counter[str],
    by_platform: Counter[str],
    shapes: Counter[str],
    samples: list[str],
    in_local_backup: int,
    local_backup_size: int,
    orphan_ids_seen: int,
) -> None:
    """In bản khảo sát ra màn hình."""
    print("== Mồ côi theo bảng (mẫu đã quét) ==")
    for table, totals in table_totals.items():
        print(f"  {table}: {totals['posts']} post_id mồ côi, {totals['rows']} dòng")

    print("== Bình luận mồ côi theo tháng ==")
    for month in sorted(by_month):
        print(f"  {month}: {by_month[month]}")

    print("== Bình luận mồ côi theo nền tảng ==")
    for platform, count in by_platform.most_common():
        print(f"  {platform}: {count}")

    print("== Dạng post_id mồ côi ==")
    for shape, count in shapes.most_common():
        print(f"  {shape}: {count}")
    print("  10 mẫu:")
    for sample in samples:
        print(f"    {sample}")

    print("== Trùng với sao lưu purge cục bộ ==")
    print(
        f"  ids.json cục bộ có {local_backup_size} id; {in_local_backup}/{orphan_ids_seen} post_id mồ côi nằm trong đó"
    )


async def run(args: argparse.Namespace) -> None:
    """Quét từng bảng con, theo chế độ report / dry-run / apply.

    Args:
        args: Tham số dòng lệnh (apply, report, limit_batches, batch_posts, page_size, chunk_rows, table, after).
    """
    if args.apply and not lake_configured():
        raise SystemExit("Chưa cấu hình R2 - không sao lưu được nên từ chối xoá.")

    tables = TABLES
    if args.table:
        tables = (args.table,)

    run_key = new_run_key()
    table_totals: dict[str, dict[str, int]] = {}
    batch_no = 0
    stop = False

    # Số liệu cho --report.
    by_month: Counter[str] = Counter()
    by_platform: Counter[str] = Counter()
    shapes: Counter[str] = Counter()
    samples: list[str] = []
    local_ids = load_local_backup_ids() if args.report else set()
    in_local_backup = 0
    orphan_ids_seen = 0

    for table in tables:
        if stop:
            break

        totals = {"posts": 0, "rows": 0, "batches": 0}
        table_totals[table] = totals
        logger.info("purge_orphan_table_start", table=table, mode="apply" if args.apply else "dry_run")

        async for post_ids in iter_orphan_batches(table, args.batch_posts, args.page_size, args.after):
            batch_no += 1
            totals["posts"] += len(post_ids)
            totals["batches"] += 1

            if args.apply:
                deleted = await purge_batch(table, post_ids, run_key, batch_no, args.chunk_rows)
                totals["rows"] += deleted
                logger.info(
                    "purge_orphan_batch_deleted", table=table, batch=batch_no, posts=len(post_ids), rows=deleted
                )
            else:
                rows = await count_rows(table, post_ids)
                totals["rows"] += rows
                logger.info("purge_orphan_batch_found", table=table, batch=batch_no, posts=len(post_ids), rows=rows)

            if args.report:
                orphan_ids_seen += len(post_ids)
                for post_id in post_ids:
                    if POST_ID_PATTERN.match(post_id):
                        shapes["post_<uuid>"] += 1
                    else:
                        shapes["khác"] += 1
                    if post_id in local_ids:
                        in_local_backup += 1
                    if len(samples) < 10:
                        samples.append(post_id)

                if table == "comments":
                    for row in await survey_comment_batch(post_ids):
                        by_month[row["month"] or "(không có ngày)"] += row["n"]
                        by_platform[row["platform"] or "(không rõ)"] += row["n"]

            if args.limit_batches and batch_no >= args.limit_batches:
                stop = True
                break

    logger.info("purge_orphan_done", mode="apply" if args.apply else "dry_run", run_key=run_key, totals=table_totals)

    if args.report:
        print_report(
            table_totals, by_month, by_platform, shapes, samples, in_local_backup, len(local_ids), orphan_ids_seen
        )
    elif args.apply:
        print(f"Đã xoá xong (sao lưu ở R2: {run_key}): {table_totals}")
    else:
        print(f"Dry-run (chưa xoá gì): {table_totals} - thêm --apply để sao lưu R2 rồi xoá")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--apply", action="store_true", help="sao lưu R2 rồi xoá thật (mặc định chỉ đếm)")
    parser.add_argument(
        "--report", action="store_true", help="khảo sát: theo tháng, nền tảng, dạng post_id, trùng sao lưu cục bộ"
    )
    parser.add_argument(
        "--limit-batches", type=int, default=0, help="dừng sau N lô (tính chung mọi bảng); 0 = không giới hạn"
    )
    parser.add_argument("--batch-posts", type=int, default=BATCH_POSTS, help="số post_id mồ côi mỗi lô")
    parser.add_argument("--page-size", type=int, default=PAGE_SIZE, help="số post_id DISTINCT mỗi trang quét")
    parser.add_argument("--chunk-rows", type=int, default=CHUNK_ROWS, help="số dòng tối đa mỗi câu sao lưu/xoá")
    parser.add_argument("--table", choices=TABLES, help="chỉ một bảng (mặc định: tất cả)")
    parser.add_argument("--after", default="", help="bắt đầu quét sau post_id này (tiếp từ con trỏ đã log)")
    parsed = parser.parse_args()

    if parsed.report and parsed.apply:
        raise SystemExit("--report chỉ khảo sát, không đi cùng --apply.")

    asyncio.run(run(parsed))

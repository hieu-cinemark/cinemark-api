"""Chạy tay (backfill) việc lưu ảnh bài viết lên R2, dùng cùng mã với nhịp scheduler `post_image_archive`.

python -m scripts.jobs.archive_post_images --days 3 --limit 300 [--dry-run]

Bài đã có ảnh trên R2 (hoặc đã đánh dấu done trong Redis) thì bỏ qua. --dry-run: chỉ liệt kê, không tải / ghi R2 / ghi Redis.
"""

from __future__ import annotations

import argparse
import asyncio

from app.clients.databases.lake import lake_configured
from app.services.post_images import archive


async def main() -> None:
    """Đọc tham số dòng lệnh, chạy một lượt backfill và in thống kê."""

    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument(
        "--days", type=int, default=3, help="Chỉ lấy bài vào hệ thống (first_seen_at) trong số ngày này"
    )
    parser.add_argument("--limit", type=int, default=300, help="Số bài tối đa")
    parser.add_argument("--dry-run", action="store_true", help="Không tải, không ghi")
    args = parser.parse_args()

    if not args.dry_run and not lake_configured():
        raise SystemExit("Thiếu cấu hình R2 (R2_ENDPOINT, R2_ACCESS_KEY_ID, R2_SECRET_ACCESS_KEY, LAKE_BUCKET)")
    stats = await archive.run_once(
        backfill_days=args.days, limit=args.limit, dry_run=args.dry_run, check_r2=not args.dry_run
    )
    print(stats)

    if args.dry_run:
        print(await archive.url_counts_by_platform(args.days, args.limit))


if __name__ == "__main__":
    asyncio.run(main())

"""Chạy tay lượt dọn bài không liên quan hằng ngày - đúng cleanup.run_purge mà scheduler
của API gọi lúc run_time trên dashboard: grace_hours lưu trên dashboard, một dòng
cleanup_run_history, và khoá dùng chung, nên không bao giờ chạy chồng lên lượt theo
lịch.

    .venv/bin/python -m scripts.tools.purge_irrelevant_posts --dry-run
    .venv/bin/python -m scripts.tools.purge_irrelevant_posts
    # Chạy tay nhiều lô hơn mặc định, kèm bản sao lưu cục bộ (jsonl.gz mỗi bảng + ids.json):
    .venv/bin/python -m scripts.tools.purge_irrelevant_posts --max-batches 100 --backup-dir ~/cinemark-ml/purge_backup/20261205

Nhóm bị dọn: not_related, và uncertain + keyword_match=0 của YouTube/TikTok (cleanup.UNCERTAIN_PURGE_PLATFORMS), cùng
comment, snapshot, phụ đề, post_comment_value, post_visuals của chúng. Giữa các lô nghỉ vài giây để tránh D1 7429.
"""

from __future__ import annotations

import argparse
import asyncio
import json

from app.core.logging import get_logger
from app.services.relevance.cleanup import purge_irrelevant_posts, resolve_cleanup_settings, run_purge

logger = get_logger(__name__)


async def _main(dry_run: bool, max_batches: int | None, backup_dir: str | None) -> dict | None:
    if dry_run:
        cfg = await resolve_cleanup_settings()
        return await purge_irrelevant_posts(dry_run=True, grace_hours=cfg["grace_hours"])
    return await run_purge(triggered_by="manual", max_batches=max_batches, backup_dir=backup_dir)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--dry-run", action="store_true", help="chỉ đếm số bài sẽ xoá")
    parser.add_argument(
        "--max-batches", type=int, default=None, help="tối đa số lô 500 bài mỗi lượt (mặc định cleanup.MAX_BATCHES)"
    )
    parser.add_argument(
        "--backup-dir",
        default=None,
        help="ghi thêm jsonl.gz theo bảng + ids.json của các dòng sẽ xoá vào thư mục này trước khi xoá",
    )
    args = parser.parse_args()
    result = asyncio.run(_main(args.dry_run, args.max_batches, args.backup_dir))
    if result is None:
        logger.warning("purge_irrelevant_lock_held")
        return
    logger.info("purge_irrelevant_finished", result=json.dumps(result, ensure_ascii=False))


if __name__ == "__main__":
    main()

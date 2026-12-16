"""Tính lại tay bảng tổng hợp bình luận (movie_comment_daily + movie_comment_daily_v2 + aspect + group) cho N ngày VN gần nhất,
xem app/repositories/d1/comments/comment_rollup.py. Dùng sau khi đổi công thức (vd. dựng v2 lần đầu) - bộ lập lịch chỉ tính lại 60 ngày/đêm.

python -m scripts.jobs.rebuild_comment_rollup --days 90 --dry-run
python -m scripts.jobs.rebuild_comment_rollup --days 90
"""

from __future__ import annotations

import argparse
import asyncio

from app.core.logging import get_logger
from app.domain.rollup.helper import vn_days
from app.services.stats.rollup.comments.comment_rollup import rebuild_days

logger = get_logger(__name__)


async def main(args: argparse.Namespace) -> None:
    """Chạy điểm vào của công cụ dòng lệnh."""
    days = vn_days(args.days)
    if args.dry_run:
        logger.info("comment_rollup_dry_run", days=len(days), from_day=days[-1], to_day=days[0])
        return
    logger.info("comment_rollup_rebuilt", result=await rebuild_days(days))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--days", type=int, required=True, help="số ngày VN gần nhất (mới nhất trước)")
    parser.add_argument("--dry-run", action="store_true", help="chỉ in khoảng ngày, không ghi")
    parsed = parser.parse_args()
    if parsed.days < 1:
        parser.error("--days phải >= 1")
    asyncio.run(main(parsed))

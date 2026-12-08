"""Chạy ngay một lượt chọn bài + xếp crawl comment (app/services/crawl/comment_planner.py) thay vì chờ lượt mỗi giờ của
scheduler - gồm lớp AI chọn bài đáng cào (app/services/crawl/comment_value.py).

Cách dùng:
    python -m scripts.jobs.run_comment_round                     # mọi nền tảng có comment crawl
    python -m scripts.jobs.run_comment_round --platform facebook --sample
"""

from __future__ import annotations

import argparse
import asyncio

from app.core.logging import get_logger
from app.services.crawl.comment_planner import run_comment_round
from app.services.crawl.platforms import COMMENT_CRAWL_PLATFORMS

logger = get_logger(__name__)


async def main(platforms: list[str], hot_per_movie: int, sample: bool) -> None:
    for platform in platforms:
        result = await run_comment_round(platform, hot_per_movie=hot_per_movie, with_sample=sample)
        logger.info("comment_round_finished", platform=platform, result=result)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--platform", choices=sorted(COMMENT_CRAWL_PLATFORMS), help="chỉ một nền tảng")
    parser.add_argument("--hot-per-movie", type=int, default=15)
    parser.add_argument("--sample", action="store_true", help="chạy thêm lớp mẫu phân tầng")
    args = parser.parse_args()
    asyncio.run(
        main([args.platform] if args.platform else sorted(COMMENT_CRAWL_PLATFORMS), args.hot_per_movie, args.sample)
    )

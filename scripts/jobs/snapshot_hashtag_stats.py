"""Chụp ngay quy mô (tổng video / lượt xem) của mọi hashtag TikTok đang theo dõi, không chờ job hằng ngày lúc 06:00.

    python -m scripts.jobs.snapshot_hashtag_stats

Mỗi hashtag một request Omar. Tạo bảng tiktok_hashtag_stats nếu chưa có; chạy lại trong ngày thì ghi đè bản chụp của ngày đó."""

import asyncio

from app.core.logging import get_logger
from app.services.omar.omar_hashtag_stats import snapshot_all

logger = get_logger(__name__)


async def main() -> None:
    logger.info("hashtag_stats_snapshot_finished", result=await snapshot_all())


if __name__ == "__main__":
    asyncio.run(main())

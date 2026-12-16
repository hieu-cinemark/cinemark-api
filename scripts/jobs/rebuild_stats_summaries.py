"""Dựng lại một lần stats_platform_daily / stats_keyword_daily từ posts + comments hiện có
trên D1 đã cấu hình (remote). Chạy sau lần deploy đầu tiên của các bảng tổng hợp, hoặc
bất cứ lúc nào số liệu có vẻ bị lệch:

    cd cinemark-api && source .venv/bin/activate
    python -m scripts.jobs.rebuild_stats_summaries
"""

from __future__ import annotations

import asyncio
import time

from app.core.config import settings
from app.core.logging import get_logger
from app.services.stats.reconcile import rebuild_from_source

logger = get_logger(__name__)


async def main() -> None:
    """Chạy điểm vào của công cụ dòng lệnh."""
    t0 = time.perf_counter()
    counts = await rebuild_from_source()
    elapsed = time.perf_counter() - t0
    logger.info("stats_summaries_rebuilt", db_mode=settings.db_mode, **counts, elapsed_seconds=round(elapsed, 1))


if __name__ == "__main__":
    asyncio.run(main())

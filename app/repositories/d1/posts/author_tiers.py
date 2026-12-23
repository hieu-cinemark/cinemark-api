"""Hạng tác giả (bảng author_classifications của cinemark-db) theo handle."""

from __future__ import annotations

from app.clients.databases.d1 import d1_query

# D1 cho tối đa 100 tham số mỗi câu.
TIER_CHUNK = 90


async def load_author_tiers(handles: list[str]) -> dict[str, str] | None:
    """Hạng tác giả theo handle - như loadTiers của Worker: không lọc theo nền tảng.

    Returns:
        Bản ghi đã xử lý hoặc `None` khi không tạo được kết quả.
    """

    tiers: dict[str, str] = {}

    for i in range(0, len(handles), TIER_CHUNK):
        chunk = handles[i : i + TIER_CHUNK]
        marks = ", ".join("?" for _ in chunk)
        rows = await d1_query(
            f"SELECT handle, tier FROM author_classifications WHERE handle IN ({marks})",
            chunk,
            database="app",
            timeout=30.0,
        )

        if rows is None:
            return None

        for row in rows:
            tiers[row["handle"]] = row["tier"]

    return tiers

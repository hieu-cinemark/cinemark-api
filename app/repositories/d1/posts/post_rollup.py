"""Đọc dữ liệu bài viết và công bố trọn một ngày trong một giao dịch D1.

Chế độ shadow chỉ thay bảng đối chiếu. Chế độ live cần quyền ghi trong CONFIG_DB.
Worker quản lý version, Python giữ nguyên giá trị này khi cập nhật mốc tính.
"""

from __future__ import annotations

import uuid
from typing import Any

from app.clients.databases.d1 import d1_query, d1_scraper_batch
from app.core.logging import get_logger
from app.core.time import DAY_MS
from app.domain.rollup.helper import day_start, utc_iso
from app.domain.rollup.post_rollup_core import RollupRow, rollup_handle
from app.repositories.d1.config.d1_store import get_config_value
from app.repositories.d1.posts.post_filters import RELEVANT_POST_SQL

logger = get_logger(__name__)

TABLES = {
    "shadow": ("movie_post_daily_shadow", "movie_post_rollup_days_shadow"),
    "live": ("movie_post_daily", "movie_post_rollup_days"),
}
_COLUMNS = ("day", "seen_age", "movie_id", "platform", "organic", "posts", "discussions", "shares", "views", "run")
# D1 cho tối đa 100 tham số mỗi câu, mỗi dòng 10 tham số.
ROWS_PER_INSERT = 10
TIER_CHUNK = 90


class ComparisonUnavailable(Exception):
    """Không xác định được độ lệch do truy vấn D1 thất bại."""


async def compare_day(day: str) -> dict[str, int] | None:
    """Đếm các dòng chỉ xuất hiện ở một bên, bỏ qua mã lần ghi.

    Args:
        day: Ngày đăng theo giờ Việt Nam.

    Returns:
        Số dòng khác biệt mỗi bên hoặc None nếu chưa đủ hai mốc tính.

    Raises:
        ComparisonUnavailable: Không đọc được kết quả từ D1.
        Một dòng đổi chỉ số sẽ xuất hiện trong cả hai nhóm.
    """
    columns = ", ".join(name for name in _COLUMNS if name != "run")
    rows = await d1_query(
        f"""WITH live_rows AS (SELECT {columns} FROM movie_post_daily WHERE day = ?1),
                 shadow_rows AS (SELECT {columns} FROM movie_post_daily_shadow WHERE day = ?1)
            SELECT (SELECT COUNT(*) FROM (SELECT * FROM live_rows EXCEPT SELECT * FROM shadow_rows)) AS live_only,
                   (SELECT COUNT(*) FROM (SELECT * FROM shadow_rows EXCEPT SELECT * FROM live_rows)) AS shadow_only
            WHERE EXISTS (SELECT 1 FROM movie_post_rollup_days WHERE day = ?1)
              AND EXISTS (SELECT 1 FROM movie_post_rollup_days_shadow WHERE day = ?1)""",
        [day],
        timeout=30.0,
    )
    if rows is None:
        raise ComparisonUnavailable
    return rows[0] if rows else None


async def load_computed(mode: str) -> dict[str, int] | None:
    """Ngày đăng -> lúc tính gần nhất (mili giây). None khi D1 lỗi."""
    rows = await d1_query(f"SELECT day, computed_at FROM {TABLES[mode][1]}", timeout=30.0)

    if rows is None:
        return None

    return {row["day"]: int(row["computed_at"]) for row in rows}


async def _load_tiers(handles: list[str]) -> dict[str, str] | None:
    """Hạng tác giả (cinemark-db) theo handle - như loadTiers của Worker: không lọc theo nền tảng.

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


async def load_day(day: str) -> tuple[list[dict[str, Any]], list[dict[str, Any]], dict[str, str]] | None:
    """Bài liên quan có ngày đăng (giờ VN) là `day`, các bản chụp của chúng và hạng tác giả. None khi D1 lỗi.

    Cận so chuỗi với posted_at dạng toISOString ('...T17:00:00.000Z') giống hệt Worker - để hai bên cùng tính một bài ở sát mốc."""
    start = utc_iso(day_start(day))
    end = utc_iso(day_start(day) + DAY_MS)
    in_day = f"p.movie_id IS NOT NULL AND p.posted_at >= ?1 AND p.posted_at < ?2 AND {RELEVANT_POST_SQL} AND COALESCE(p.trend_post, 0) = 0"
    posts = await d1_query(
        f"""SELECT p.id, p.movie_id, p.platform, p.author, p.url, p.scraped_at, p.reply_count AS replies,
                   COALESCE(p.repost_count, 0) + COALESCE(p.reshare_count, 0) + COALESCE(p.quote_count, 0) AS shares,
                   p.view_count AS views
            FROM posts p WHERE {in_day}""",
        [start, end],
        timeout=120.0,
    )

    if posts is None:
        return None
    snapshots = await d1_query(
        f"""SELECT s.post_id, s.recorded_at, s.reply_count AS replies,
                   s.repost_count + s.reshare_count + s.quote_count AS shares, s.view_count AS views
            FROM posts p JOIN post_engagement_snapshots s ON s.post_id = p.id WHERE {in_day}""",
        [start, end],
        timeout=120.0,
    )

    if snapshots is None:
        return None
    handles = sorted({h for h in (rollup_handle(p["platform"], p.get("author"), p.get("url")) for p in posts) if h})
    tiers = await _load_tiers(handles)

    if tiers is None:
        return None

    return posts, snapshots, tiers


async def write_day(mode: str, day: str, rows: list[RollupRow], computed_at: int) -> bool:
    """Thay toàn bộ dữ liệu và mốc tính của một ngày trong cùng một batch.

    Args:
        mode: Bảng đích shadow hoặc live.
        day: Ngày đăng theo giờ Việt Nam.
        rows: Dữ liệu mới. Danh sách trống sẽ xóa các dòng cũ của ngày.
        computed_at: Thời điểm bắt đầu tính, tính bằng mili giây Unix.

    Returns:
        False khi mất quyền ghi hoặc chưa xác nhận được giao dịch.
    """
    daily, days = TABLES[mode]
    run = uuid.uuid4().hex
    statements: list[tuple[str, list[Any]]] = [(f"DELETE FROM {daily} WHERE day = ?1", [day])]
    columns = ", ".join(_COLUMNS)

    for i in range(0, len(rows), ROWS_PER_INSERT):
        chunk = rows[i : i + ROWS_PER_INSERT]
        params: list[Any] = []

        for row in chunk:
            params += [
                day,
                row.seen_age,
                row.movie_id,
                row.platform,
                row.organic,
                row.posts,
                row.discussions,
                row.shares,
                row.views,
                run,
            ]
        values = ", ".join("(" + ", ".join("?" for _ in _COLUMNS) + ")" for _ in chunk)
        statements.append((f"INSERT INTO {daily} ({columns}) VALUES {values}", params))

    mark_sql = (
        f"INSERT INTO {days} (day, computed_at) VALUES (?1, ?2) "
        "ON CONFLICT (day) DO UPDATE SET computed_at = excluded.computed_at"
    )
    statements.append((mark_sql, [day, computed_at]))
    if mode == "live" and await get_config_value("post_rollup_writer") != "python":
        logger.warning("post_rollup_day_failed", mode=mode, day=day, step="ownership")
        return False
    if not await d1_scraper_batch(statements):
        logger.warning("post_rollup_day_failed", mode=mode, day=day, step="batch")
        return False
    return True


# đọc chuỗi theo ngày của một phim (prefix sum, app/services/stats/rollup/movie_series.py)

POST_METRICS = ("posts", "replies", "shares", "views", "organic_posts")
COMMENT_METRICS = ("comments", "meaningful", "positive", "negative", "neutral", "watched", "anticipating")


async def load_movie_post_days(movie_id: str) -> list[dict[str, Any]] | None:
    """Số hiện tại (seen_age = -1) theo ngày đăng của một phim, cộng mọi nền tảng. replies = discussions - posts (bảng tính mỗi
    bài 1 + số trả lời).

    Args:
        movie_id: Mã định danh phim.

    Returns:
        Danh sách kết quả hoặc `None` khi không tạo được kết quả.
    """

    return await d1_query(
        """SELECT day, SUM(posts) AS posts, SUM(discussions) - SUM(posts) AS replies, SUM(shares) AS shares,
                  SUM(views) AS views, SUM(CASE WHEN organic = 1 THEN posts ELSE 0 END) AS organic_posts
           FROM movie_post_daily WHERE movie_id = ?1 AND seen_age = -1 GROUP BY day""",
        [movie_id],
        timeout=30.0,
    )


async def load_movie_comment_days(movie_id: str) -> list[dict[str, Any]] | None:
    """Bình luận theo ngày của một phim (movie_comment_daily): tổng, có nghĩa (không phải nhãn quy tắc), theo cảm xúc (chỉ bình
    luận có nghĩa), theo giai đoạn khán giả (đã xem / đang hóng).

    Args:
        movie_id: Mã định danh phim.

    Returns:
        Danh sách kết quả hoặc `None` khi không tạo được kết quả.
    """

    return await d1_query(
        """SELECT day, SUM(n) AS comments, SUM(CASE WHEN meaningful = 1 THEN n ELSE 0 END) AS meaningful,
                  SUM(CASE WHEN meaningful = 1 AND sentiment = 'positive' THEN n ELSE 0 END) AS positive,
                  SUM(CASE WHEN meaningful = 1 AND sentiment = 'negative' THEN n ELSE 0 END) AS negative,
                  SUM(CASE WHEN meaningful = 1 AND sentiment = 'neutral' THEN n ELSE 0 END) AS neutral,
                  SUM(CASE WHEN stage = 'da_xem' THEN n ELSE 0 END) AS watched,
                  SUM(CASE WHEN stage = 'hong' THEN n ELSE 0 END) AS anticipating
           FROM movie_comment_daily WHERE movie_id = ?1 GROUP BY day""",
        [movie_id],
        timeout=30.0,
    )


async def load_computed_post_days(mode: str = "live") -> list[str] | None:
    """Các ngày đăng đã có trong bảng tổng hợp bài - để biết một khoảng ngày đã đủ dữ liệu chưa.

    Returns:
        Danh sách kết quả hoặc `None` khi không tạo được kết quả.
    """
    rows = await d1_query(f"SELECT day FROM {TABLES[mode][1]}", timeout=30.0)

    return None if rows is None else [row["day"] for row in rows]

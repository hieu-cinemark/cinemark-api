"""Đọc chuỗi theo ngày của một phim từ các bảng tổng hợp do Worker cinemark ghi (movie_post_daily, movie_comment_daily_v2).

Python KHÔNG ghi bảng bài (Worker là bên ghi duy nhất); bảng bình luận do app/repositories/d1/comments/comment_rollup.py ghi.
Dùng cho prefix sum (app/services/stats/rollup/movie_series.py).
"""

from __future__ import annotations

from typing import Any

from app.clients.databases.d1 import d1_query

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
    """Bình luận theo ngày của một phim (movie_comment_daily_v2, đã loại bài hưởng ứng trend): tổng, có nghĩa (không phải nhãn
    quy tắc), theo cảm xúc (chỉ bình luận có nghĩa), theo giai đoạn khán giả (đã xem / đang hóng).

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
           FROM movie_comment_daily_v2 WHERE movie_id = ?1 GROUP BY day""",
        [movie_id],
        timeout=30.0,
    )


async def load_computed_post_days() -> list[str] | None:
    """Các ngày đăng đã có trong bảng tổng hợp bài (do Worker ghi) - để biết một khoảng ngày đã đủ dữ liệu chưa.

    Returns:
        Danh sách kết quả hoặc `None` khi không tạo được kết quả.
    """

    rows = await d1_query("SELECT day FROM movie_post_rollup_days", timeout=30.0)

    return None if rows is None else [row["day"] for row in rows]

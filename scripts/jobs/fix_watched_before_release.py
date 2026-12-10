"""Sửa một lần nhãn audience_stage = 'da_xem' của bình luận/bài đăng TRƯỚC mốc có thể đã xem phim (2026-12-03): nhãn LLM
tháng 10 gán da_xem cho "[Ấm lòng]", "phim hay quá" dưới bài về phim chưa chiếu. Mốc = 00:00 giờ VN của ngày chiếu sớm
(movie_measure_settings.premiere_date), không có thì ngày khởi chiếu - 3 ngày (app.ai.domain.aspects.watched_from, cùng quy tắc
Worker của cinemark); da_xem đăng trước mốc -> 'khac'. Phim không có ngày nào bị bỏ qua (script chỉ xét phim có released_at
hoặc premiere_date). posted_at NULL giữ nguyên.

Chạy theo từng phim: một lệnh đếm + một lệnh UPDATE cho comments (qua posts.movie_id) và cho posts, mỗi lệnh 2 tham số (giới hạn
100 của D1). Sau khi sửa, tính lại bảng tổng hợp: python -m scripts.jobs.rebuild_comment_rollup --days <N>.

    python -m scripts.jobs.fix_watched_before_release --dry-run
    python -m scripts.jobs.fix_watched_before_release
    python -m scripts.jobs.fix_watched_before_release --movie-id <id>
"""

from __future__ import annotations

import argparse
import asyncio
from typing import Any

from sqlalchemy import func, select

from app.ai.domain.aspects import watched_from
from app.clients.databases.d1 import d1_query
from app.core.logging import get_logger
from app.repositories.d1.sql import d1_exec
from app.repositories.d1.tables import movie_measure_settings, movies

logger = get_logger(__name__)

# Dấu "+" chặn planner dùng index trên cột nhãn (bẫy full scan của D1): đi theo post_id / movie_id.
_COUNT_COMMENTS = (
    "SELECT COUNT(*) AS n FROM comments WHERE post_id IN (SELECT id FROM posts WHERE movie_id = ?1) "
    "AND +audience_stage = 'da_xem' AND posted_at < ?2"
)
_FIX_COMMENTS = (
    "UPDATE comments SET audience_stage = 'khac' WHERE post_id IN (SELECT id FROM posts WHERE movie_id = ?1) "
    "AND +audience_stage = 'da_xem' AND posted_at < ?2"
)
_COUNT_POSTS = "SELECT COUNT(*) AS n FROM posts WHERE movie_id = ?1 AND +audience_stage = 'da_xem' AND posted_at < ?2"
_FIX_POSTS = (
    "UPDATE posts SET audience_stage = 'khac' WHERE movie_id = ?1 AND +audience_stage = 'da_xem' AND posted_at < ?2"
)


async def _movies(movie_id: str | None) -> list[dict[str, Any]]:
    m, s = movies.alias("m"), movie_measure_settings.alias("s")
    stmt = select(
        m.c.id, m.c.title, m.c.released_at, func.nullif(s.c.premiere_date, "").label("premiere_date")
    ).select_from(m.outerjoin(s, s.c.movie_id == m.c.id))
    if movie_id:
        stmt = stmt.where(m.c.id == movie_id)
    rows = await d1_exec(stmt.order_by(m.c.id), timeout=60.0)
    if rows is None:
        raise SystemExit("đọc danh sách phim lỗi")
    return rows


async def _run(sql: str, params: list[Any]) -> list[dict[str, Any]]:
    rows = await d1_query(sql, params, timeout=120.0)
    if rows is None:
        raise SystemExit(f"D1 lỗi: {sql[:60]}")
    return rows


async def main(args: argparse.Namespace) -> None:
    total_comments = total_posts = 0
    for movie in await _movies(args.movie_id):
        start = watched_from(movie.get("premiere_date"), movie.get("released_at"))
        if start is None:
            continue
        params = [movie["id"], start.isoformat()]  # cùng định dạng posted_at ('...+00:00')
        comments = int((await _run(_COUNT_COMMENTS, params))[0]["n"])
        posts = int((await _run(_COUNT_POSTS, params))[0]["n"])
        if not args.dry_run:
            if comments:
                await _run(_FIX_COMMENTS, params)
            if posts:
                await _run(_FIX_POSTS, params)
        if comments or posts:
            logger.info(
                "watched_fix_movie",
                movie_id=movie["id"],
                title=movie.get("title") or "",
                cutoff=params[1],
                comments=comments,
                posts=posts,
            )
        total_comments += comments
        total_posts += posts
    logger.info("watched_fix_finished", dry_run=args.dry_run, comments=total_comments, posts=total_posts)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--dry-run", action="store_true", help="chỉ đếm, không ghi")
    parser.add_argument("--movie-id", help="chỉ một phim")
    asyncio.run(main(parser.parse_args()))

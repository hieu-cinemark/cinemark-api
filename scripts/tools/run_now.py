"""Chạy ngay một job mà bình thường scheduler tự chạy theo lịch (hoặc chạy tay khi cần), thay cho các script vỏ mỏng trước đây.

    python -m scripts.tools.run_now account_health            # kiểm tra sức khoẻ mọi tài khoản
    python -m scripts.tools.run_now volume_anomaly            # so sản lượng bài hôm nay với 7 ngày trước
    python -m scripts.tools.run_now comment_round             # chọn bài + xếp crawl comment, mọi nền tảng
    python -m scripts.tools.run_now comment_round --platform facebook --sample
    python -m scripts.tools.run_now hashtag_stats             # chụp quy mô hashtag TikTok (Omar)
    python -m scripts.tools.run_now youtube_hashtag_stats     # chụp quy mô hashtag YouTube
    python -m scripts.tools.run_now purge --dry-run           # dọn bài không liên quan (đúng cleanup.run_purge của scheduler)
    python -m scripts.tools.run_now purge --max-batches 100 --backup-dir ~/cinemark-ml/purge_backup/20261205
    python -m scripts.tools.run_now discover --dry-run        # AI tìm thêm câu tìm kiếm Facebook/Threads
    python -m scripts.tools.run_now trend_posts --dry-run --movie-id <id>

Các job ghi vào D1 production (trừ khi có --dry-run ở job hỗ trợ), nên đọc kỹ job trước khi chạy.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import random
from datetime import UTC, datetime

from sqlalchemy import select

from app.core.logging import get_logger
from app.domain.platforms import COMMENT_CRAWL_PLATFORMS
from app.repositories.d1.sql import d1_exec
from app.repositories.d1.tables import movies as movies_table
from app.services.crawl.posts.comment_planner import run_comment_round
from app.services.discovery.query_discovery import run_query_discovery
from app.services.hashtags.tiktok_hashtag_stats import snapshot_all as snapshot_tiktok_hashtags
from app.services.hashtags.youtube_hashtag_stats import snapshot_all as snapshot_youtube_hashtags
from app.services.ops.health_checks import check_account_health, check_volume_anomaly
from app.services.relevance.cleanup import purge_irrelevant_posts, resolve_cleanup_settings, run_purge
from app.services.relevance.trend_posts import mark_movie, showing_movies

logger = get_logger(__name__)


async def job_account_health(args: argparse.Namespace) -> None:
    await check_account_health()


async def job_volume_anomaly(args: argparse.Namespace) -> None:
    await check_volume_anomaly()


async def job_comment_round(args: argparse.Namespace) -> None:
    if args.platform:
        platforms = [args.platform]
    else:
        platforms = sorted(COMMENT_CRAWL_PLATFORMS)

    for platform in platforms:
        result = await run_comment_round(platform, hot_per_movie=args.hot_per_movie, with_sample=args.sample)
        logger.info("comment_round_finished", platform=platform, result=result)


async def job_hashtag_stats(args: argparse.Namespace) -> None:
    result = await snapshot_tiktok_hashtags()
    logger.info("run_now_finished", job="hashtag_stats", result=json.dumps(result, ensure_ascii=False))


async def job_youtube_hashtag_stats(args: argparse.Namespace) -> None:
    result = await snapshot_youtube_hashtags()
    logger.info("run_now_finished", job="youtube_hashtag_stats", result=json.dumps(result, ensure_ascii=False))


async def job_purge(args: argparse.Namespace) -> None:
    if args.dry_run:
        cfg = await resolve_cleanup_settings()
        result = await purge_irrelevant_posts(dry_run=True, grace_hours=cfg["grace_hours"])
    else:
        result = await run_purge(triggered_by="manual", max_batches=args.max_batches, backup_dir=args.backup_dir)

    if result is None:
        logger.warning("purge_irrelevant_lock_held")
        return

    logger.info("purge_irrelevant_finished", result=json.dumps(result, ensure_ascii=False))


async def job_discover(args: argparse.Namespace) -> None:
    result = await run_query_discovery(dry_run=args.dry_run, movie_id=args.movie_id)
    logger.info("run_now_finished", job="discover", result=json.dumps(result, ensure_ascii=False, default=str))


async def job_trend_posts(args: argparse.Namespace) -> None:
    movies = await showing_movies(datetime.now(tz=UTC))

    if args.movie_id:
        rows = await d1_exec(
            select(
                movies_table.c.id,
                movies_table.c.title,
                movies_table.c.cast.label("cast_json"),
            ).where(movies_table.c.id == args.movie_id),
            quiet=True,
        )
        movies = rows or []

    for movie in movies:
        result = await mark_movie(movie, dry_run=args.dry_run)
        logger.info(
            "run_now_finished",
            job="trend_posts",
            result=f"{movie['title']}: {result['posts']} bài, {result['trend']} bài trend, đổi {result['changed']}",
        )

        if not args.dry_run:
            continue

        # Dry-run: log vài bài mẫu mỗi nhóm để người chạy tự đánh giá luật.
        rng = random.Random(7)
        for label, items in (("TREND", result["trend_samples"]), ("KHÔNG", result["other_samples"])):
            for post in rng.sample(items, min(args.samples, len(items))):
                content = " ".join((post["content"] or "").split())[:110]
                logger.info("run_now_trend_sample", label=label, author=post["author"], content=content)


# Tên job -> hàm chạy. Thêm job mới thì thêm vào đây.
JOBS = {
    "account_health": job_account_health,
    "volume_anomaly": job_volume_anomaly,
    "comment_round": job_comment_round,
    "hashtag_stats": job_hashtag_stats,
    "youtube_hashtag_stats": job_youtube_hashtag_stats,
    "purge": job_purge,
    "discover": job_discover,
    "trend_posts": job_trend_posts,
}


def build_parser() -> argparse.ArgumentParser:
    """Dựng `parser`."""
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("job", choices=sorted(JOBS))
    parser.add_argument(
        "--dry-run", action="store_true", help="purge / discover / trend_posts: chỉ đếm hoặc in, không ghi"
    )
    parser.add_argument("--movie-id", help="discover / trend_posts: chỉ một phim")
    parser.add_argument("--platform", choices=sorted(COMMENT_CRAWL_PLATFORMS), help="comment_round: chỉ một nền tảng")
    parser.add_argument("--hot-per-movie", type=int, default=15, help="comment_round: số bài nóng mỗi phim")
    parser.add_argument("--sample", action="store_true", help="comment_round: chạy thêm lớp mẫu phân tầng")
    parser.add_argument(
        "--max-batches", type=int, default=None, help="purge: tối đa số lô 500 bài (mặc định cleanup.MAX_BATCHES)"
    )
    parser.add_argument(
        "--backup-dir",
        default=None,
        help="purge: ghi jsonl.gz + ids.json của các dòng sẽ xoá vào thư mục này trước khi xoá",
    )
    parser.add_argument("--samples", type=int, default=20, help="trend_posts --dry-run: số bài mẫu mỗi nhóm")
    return parser


def main(argv: list[str] | None = None) -> None:
    """Chạy điểm vào của công cụ dòng lệnh.

    Args:
        argv: Danh sách đối số dòng lệnh (mặc định `None`).
    """
    args = build_parser().parse_args(argv)
    asyncio.run(JOBS[args.job](args))


if __name__ == "__main__":
    main()

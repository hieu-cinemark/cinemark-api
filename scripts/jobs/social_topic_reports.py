"""Runner duy nhất cho các job báo cáo Social Topic (gộp từ social_topic_reports, topic_clusters và
generate_social_topic_reports, 08/12/2026). Chọn việc bằng --mode:

  reports     (mặc định) báo cáo nhóm bình luận AI + tên cảnh cho các phim đang / vừa chiếu, chạy hằng đêm trên VPS
              (deploy/systemd/cinemark-reports.timer). Mỗi phim chạy đủ chuỗi, mỗi bước một tiến trình con:
              embed_comments --movie-id -> cluster_film_comments -> name_clusters -> summarize_clusters -> publish_clusters -> name_scenes
              Chọn phim: đang bật, đã khởi chiếu trong WINDOW_DAYS ngày; phim chưa có báo cáo trước, rồi tới báo cáo cũ nhất.
              Báo cáo được làm lại sau FRESH_DAYS_NEW ngày với phim ra rạp chưa quá NEW_FILM_DAYS ngày, sau FRESH_DAYS_OLD ngày
              với phim cũ hơn. Mỗi lượt tối đa --max-films phim (lần đầu trên VPS phải embed toàn bộ bình luận của phim - phim
              lớn mất cả giờ trên CPU).
  clusters    gom nhóm bình luận (gom cụm -> đặt tên -> tổng kết -> đưa lên D1) cho phim đang chiếu, các bước chạy cùng tiến
              trình (timer cinemark-clusters, qua scripts/jobs/topic_clusters.py). Xem scripts/clusters/pipeline.py.
  top-topics  tạo lại report "top 10 topic" bằng AI cho mọi phim đang bật (hoặc một phim qua --movie-id), ghi đè
              social_topic_reports. Job theo lô chạy định kỳ, không tính theo mỗi lượt xem trang; thuật toán theo từng phim nằm ở
              app/services/reports/social_topic.py, dùng chung với nút "Tạo report" trên dashboard.

    python -m scripts.jobs.social_topic_reports --dry-run
    python -m scripts.jobs.social_topic_reports --max-films 2
    python -m scripts.jobs.social_topic_reports --mode clusters --movie-id <id> --force
    python -m scripts.jobs.social_topic_reports --mode top-topics --movie-id <id> --dry-run
"""

from __future__ import annotations

import argparse
import asyncio
import subprocess
import sys
import time
from datetime import UTC, date, datetime, timedelta

from sqlalchemy import func, select

from app.core.logging import get_logger
from app.repositories.d1.movies import list_movies
from app.repositories.d1.sql import d1_exec
from app.repositories.d1.tables import comment_cluster_topics
from app.repositories.d1.tables import movies as movies_table
from app.services.reports.report_schedule import future_scheduled_movie_ids
from app.services.reports.social_topic import generate_report_for_movie, get_movie_for_report
from scripts.clusters.pipeline import DEFAULT_K, run_clusters

logger = get_logger(__name__)

MODES = ("reports", "clusters", "top-topics")
WINDOW_DAYS = 60
NEW_FILM_DAYS = 21
FRESH_DAYS_NEW = 3
FRESH_DAYS_OLD = 7
STEP_TIMEOUT_SECONDS = 2 * 3600


async def pick_films(max_films: int) -> list[dict]:
    """Phim cần làm báo cáo (mode reports): đang bật, khởi chiếu trong WINDOW_DAYS ngày, báo cáo cũ hơn ngưỡng tươi."""
    today = datetime.now(tz=UTC).date()
    m = movies_table.alias("m")
    films = await d1_exec(
        select(m.c.id, m.c.title, func.substr(m.c.released_at, 1, 10).label("released")).where(
            m.c.enabled == 1,
            m.c.released_at.is_not(None),
            func.substr(m.c.released_at, 1, 10).between(
                (today - timedelta(days=WINDOW_DAYS)).isoformat(), today.isoformat()
            ),
        ),
        quiet=True,
    )
    done = (
        await d1_exec(
            select(
                comment_cluster_topics.c.movie_id,
                func.max(comment_cluster_topics.c.generated_at).label("g"),
            ).group_by(comment_cluster_topics.c.movie_id),
            quiet=True,
        )
        or []
    )
    generated = {row["movie_id"]: str(row["g"])[:10] for row in done}
    due = []
    for film in films or []:
        age = (today - date.fromisoformat(film["released"])).days
        fresh = FRESH_DAYS_NEW if age <= NEW_FILM_DAYS else FRESH_DAYS_OLD
        last = generated.get(film["id"])
        if last and (today - date.fromisoformat(last)).days < fresh:
            continue
        due.append({**film, "last": last})
    due.sort(key=lambda film: (film["last"] is not None, film["last"] or ""))
    return due[:max_films]


def run_step(module: str, *args: str) -> bool:
    """Chạy một bước của pipeline thành tiến trình con (python -m <module>), ghi log kết quả; trả True khi mã thoát = 0."""
    started = time.monotonic()
    result = subprocess.run([sys.executable, "-m", module, *args], timeout=STEP_TIMEOUT_SECONDS, check=False)
    logger.info(
        "social_topic_reports_step_finished",
        step=module.rsplit(".", 1)[-1],
        ok=result.returncode == 0,
        return_code=result.returncode,
        seconds=round(time.monotonic() - started),
    )
    return result.returncode == 0


async def run_reports(args: argparse.Namespace) -> int:
    """Mode reports: chọn phim đến hạn rồi chạy đủ chuỗi tiến trình con cho từng phim."""
    films = await pick_films(args.max_films)
    logger.info(
        "social_topic_reports_plan", count=len(films), titles=[film["title"] for film in films], dry_run=args.dry_run
    )
    if args.dry_run:
        return 0
    for film in films:
        logger.info("social_topic_reports_film_started", movie_id=film["id"], title=film["title"])
        steps = [
            ("scripts.jobs.embed_comments", "--movie-id", film["id"]),
            ("scripts.clusters.cluster_film_comments", "--movie-id", film["id"], "--k", "30"),
            ("scripts.clusters.name_clusters", "--movie-id", film["id"], "--title", film["title"]),
            ("scripts.clusters.summarize_clusters", "--movie-id", film["id"], "--title", film["title"]),
            ("scripts.clusters.publish_clusters", "--movie-id", film["id"]),
        ]
        for step in steps:
            if not run_step(*step):
                break
        # Tên cảnh độc lập với nhóm bình luận: chỉ gọi AI cho cảnh mới (cảnh đã có tên thì bỏ qua).
        run_step("scripts.clusters.name_scenes", "--movie-id", film["id"])
    return 0


async def generate(movie_id: str | None, dry_run: bool) -> None:
    """Mode top-topics: tạo lại report top topic cho một phim (--movie-id) hoặc mọi phim đang bật."""
    if movie_id:
        movie = await get_movie_for_report(movie_id)
        if movie is None:
            logger.warning("report_movie_not_found", movie_id=movie_id)
            return
        movies = [movie]
    else:
        movies = await list_movies()
        # Phim có "ngày muốn nhận báo cáo tiếp theo" ở tương lai: giữ report hiện tại tới ngày đó (app/services/reports/report_schedule.py).
        scheduled = await future_scheduled_movie_ids()
        if scheduled:
            logger.info("generate_social_topic_reports_skip_scheduled", count=len(scheduled))
            movies = [movie for movie in movies if movie["id"] not in scheduled]

    logger.info("generate_social_topic_reports_started", count=len(movies), dry_run=dry_run)
    for movie in movies:
        await generate_report_for_movie(movie, dry_run=dry_run)
    logger.info("generate_social_topic_reports_finished")


async def run_top_topics(args: argparse.Namespace) -> int:
    """Mode top-topics: bọc generate() cho CLI."""
    await generate(args.movie_id, args.dry_run)
    return 0


def build_parser(default_mode: str) -> argparse.ArgumentParser:
    """Bộ tham số dùng chung cho cả ba mode (mỗi mode chỉ đọc phần của mình)."""
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--mode", choices=MODES, default=default_mode)
    parser.add_argument("--max-films", type=int, default=3)
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument("--movie-id", help="chỉ một phim (mode clusters và top-topics)")
    parser.add_argument("--title", help="mode clusters: chỉ cần khi --movie-id không nằm trong phim đang chiếu")
    parser.add_argument("--k", type=int, default=DEFAULT_K, help="mode clusters: số cụm")
    parser.add_argument("--min-age-hours", type=float, default=24, help="mode clusters: tuổi tối thiểu của nhóm cũ")
    parser.add_argument("--force", action="store_true", help="mode clusters: làm lại dù nhóm còn mới")
    return parser


def run_cli(default_mode: str = "reports", argv: list[str] | None = None) -> int:
    """Phân tích tham số rồi chạy mode tương ứng; trả mã thoát. Các điểm vào cũ (topic_clusters, generate_social_topic_reports) gọi hàm này."""
    args = build_parser(default_mode).parse_args(argv)
    runners = {"reports": run_reports, "clusters": run_clusters, "top-topics": run_top_topics}
    return asyncio.run(runners[args.mode](args))


def main() -> int:
    """Điểm vào của timer cinemark-reports (mode reports mặc định)."""
    return run_cli("reports")


if __name__ == "__main__":
    raise SystemExit(main())

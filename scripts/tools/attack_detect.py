"""Chạy tay Attack Detection (job hằng giờ nằm ở app/services/attack/attack_detect.py).

Mỗi phim: tính các dấu hiệu A-E rồi ra verdict (xem docs/review-angles-va-attack.md mục 2). Chạy backfill thì ghi thêm
data/attack_backtest/<movieId>.jsonl để thử ngưỡng.

    python -m scripts.tools.attack_detect --backfill-days 30 --step-hours 6   # tính lại quá khứ, GHI D1 (chạy lại không trùng)
    python -m scripts.tools.attack_detect --all                               # mọi phim đang chiếu, GHI D1 (như một nhịp)
    python -m scripts.tools.attack_detect --movie-id <id> --dry-run           # in kết quả, không ghi
    python -m scripts.tools.attack_detect --movie-id <id> --dry-run --at 2026-11-05T14:00:00+00:00   # thử mốc cũ
"""

from __future__ import annotations

import argparse
import asyncio
import json
from datetime import datetime

from app.core.logging import get_logger
from app.services.attack import store
from app.services.attack.attack_detect import backfill, detect, run_tick

logger = get_logger(__name__)

# Độ dài tối đa của kết quả JSON khi ghi vào log (kết quả đầy đủ rất dài)
MAX_RESULT_CHARS = 6000


async def run(args: argparse.Namespace) -> None:
    """Chạy đúng một chế độ theo tham số: backfill, một lượt cho mọi phim, hoặc một phim."""
    if args.backfill_days:
        counts = await backfill(
            args.backfill_days, args.step_hours, args.movie_id, dry_run=args.dry_run, pause=args.pause
        )
        logger.info("attack_cli_backfill_finished", counts=counts)
        return

    if args.all:
        # Đúng một lượt của scheduler: mọi phim đang chiếu, ghi D1
        statuses = await run_tick()
        logger.info("attack_cli_tick_finished", statuses=statuses)
        return

    if args.at:
        now = datetime.fromisoformat(args.at)
    else:
        now = None
    result = await detect(args.movie_id, now)

    if not args.dry_run:
        saved = await store.save(result)
        logger.info("attack_cli_saved", movie_id=args.movie_id, saved=saved)

    for signal in result["signals"]:
        # Chuỗi 72 giờ dài, không in
        signal.get("detail", {}).pop("series", None)
    text = json.dumps(result, ensure_ascii=False, indent=2)
    logger.info("attack_cli_result", movie_id=args.movie_id, result=text[:MAX_RESULT_CHARS])


def main() -> None:
    """Chạy điểm vào của công cụ dòng lệnh."""
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--movie-id", help="một phim (bắt buộc nếu không dùng --all)")
    parser.add_argument("--all", action="store_true", help="chạy ngay một lượt cho MỌI phim đang chiếu và GHI D1")
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument(
        "--backfill-days", type=float, help="tính lại cho N ngày qua (mọi phim đang chiếu ở từng mốc, hoặc --movie-id)"
    )
    parser.add_argument(
        "--step-hours", type=float, default=6.0, help="khoảng cách giữa các mốc khi --backfill-days (mặc định 6)"
    )
    parser.add_argument("--pause", type=float, default=3.0, help="giây nghỉ giữa hai lần tính khi --backfill-days")
    parser.add_argument("--at", help="thời điểm tính (ISO, mặc định bây giờ) - để thử trên dữ liệu cũ")
    args = parser.parse_args()
    if not args.all and not args.movie_id and not args.backfill_days:
        parser.error("cần --movie-id hoặc --all")
    asyncio.run(run(args))


if __name__ == "__main__":
    main()

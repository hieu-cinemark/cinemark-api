"""Gợi ý phim sắp chiếu từ TMDB và tự điền trường còn trống của phim đang theo dõi (cùng logic với tick của scheduler).

    python -m scripts.jobs.movie_suggestions --dry-run --limit 20
    python -m scripts.jobs.movie_suggestions

`--dry-run`: gọi TMDB và đọc D1 nhưng không ghi gì; in ra từng phim sẽ được thêm / điền.
"""

from __future__ import annotations

import argparse
import asyncio

from app.services.movies import movie_suggestions


def _print_summary(summary: dict) -> None:
    for item in summary["items"]:
        line = f"{item['id']} | {item['release_date']} | {item['title']} | {item['status']}"

        if item["movie_id"]:
            line += f" | khớp phim {item['movie_id']}"

        if item["filled"]:
            line += f" | điền {', '.join(item['filled'])}"

        if item["conflicts"]:
            line += f" | lệch {item['conflicts']}"
        print(line)
    totals = {key: value for key, value in summary.items() if key != "items"}
    print(totals)


def main() -> int:
    """Chạy điểm vào của công cụ dòng lệnh."""
    parser = argparse.ArgumentParser(description="Gợi ý phim sắp chiếu từ TMDB.")
    parser.add_argument("--dry-run", action="store_true", help="Không ghi D1, chỉ in kết quả")
    parser.add_argument("--limit", type=int, default=None, help="Chỉ xử lý N phim đầu của lịch chiếu")
    args = parser.parse_args()
    summary = asyncio.run(movie_suggestions.run_once(dry_run=args.dry_run, limit=args.limit))
    _print_summary(summary)

    return 0


if __name__ == "__main__":
    raise SystemExit(main())

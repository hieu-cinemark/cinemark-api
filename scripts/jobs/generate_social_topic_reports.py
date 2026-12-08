"""Điểm vào cũ của job tạo lại report "top 10 topic" - giờ chạy qua scripts/jobs/social_topic_reports.py với --mode top-topics.

python -m scripts.jobs.generate_social_topic_reports
python -m scripts.jobs.generate_social_topic_reports --movie-id abc123
python -m scripts.jobs.generate_social_topic_reports --dry-run
"""

from __future__ import annotations

from scripts.jobs.social_topic_reports import run_cli


def main() -> int:
    """Chạy social_topic_reports ở mode top-topics với tham số dòng lệnh hiện tại."""
    return run_cli("top-topics")


if __name__ == "__main__":
    raise SystemExit(main())

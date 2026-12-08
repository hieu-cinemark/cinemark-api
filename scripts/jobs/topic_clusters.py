"""Điểm vào của timer cinemark-clusters (03:30 hằng đêm): gom nhóm bình luận cho phim đang chiếu.

Phần cài đặt nằm ở scripts/clusters/pipeline.py, chạy qua scripts/jobs/social_topic_reports.py với --mode clusters.
Tham số giữ nguyên như trước: --movie-id, --title, --k, --min-age-hours, --max-films, --force, --dry-run.

    python -m scripts.jobs.topic_clusters                    # mọi phim đang chiếu, theo luật trong pipeline
    python -m scripts.jobs.topic_clusters --movie-id <id> --force
    python -m scripts.jobs.topic_clusters --dry-run          # chỉ log phim nào sẽ được làm
"""

from __future__ import annotations

from scripts.jobs.social_topic_reports import run_cli


def main() -> int:
    """Chạy social_topic_reports ở mode clusters với tham số dòng lệnh hiện tại."""
    return run_cli("clusters")


if __name__ == "__main__":
    raise SystemExit(main())

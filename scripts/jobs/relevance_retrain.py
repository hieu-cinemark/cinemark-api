"""Huấn luyện lại mô hình lọc độ liên quan bài viết (ViSoBERT) định kỳ theo công thức v3 (xem scripts/ml/visobert_relevance_finetune.py).

1. Dữ liệu: bài nhãn LUẬT từ D1 (không dùng nhãn AI cũ) + file `.jsonl` nguồn chỉ có ở máy local (gắn tay, Haiku, hard_junk,
   hard_pos) trong `data/visobert/relevance_v3/` (đổi bằng `--extra-dir`) + ví dụ ghép chéo tự sinh. Ngữ cảnh phim dựng bằng
   `app.ml.visobert_relevance.film_text`, cùng hàm với lúc suy luận. Thư mục extra không có dòng HỢP LỆ nào thì job BỎ QUA
   huấn luyện (exit 0) vì nhãn luật not_related trên production lẫn bài thật; chỉ `--allow-no-extra` mới ép train bằng nhãn luật.
2. Train 2 lớp, lô 16 x cộng dồn 2, max 192 token, giữ checkpoint epoch 1, đo đối chứng với model đang chạy
   (`settings.visobert_relevance_model_dir`) trên cùng phim giữ riêng: chỉ thay khi `macro_f1` và precision not_related (đo ở ngưỡng production trong settings) đạt ngưỡng an toàn.
   Không có model hiện tại để so thì không tự thay (cần chạy finetune với --force).

    python -m scripts.jobs.relevance_retrain [--allow-no-extra] [--extra-dir DIR]
"""

from __future__ import annotations

import argparse
import asyncio
import subprocess
import sys
from pathlib import Path
from typing import Any

from app.core.config import settings
from app.core.jsonutil import read_jsonl
from app.core.logging import get_logger
from app.workers.ingest_consumer.main import tracked_movies
from scripts.ml.visobert_relevance_finetune import normalize_extra_row

ROOT = Path(__file__).resolve().parents[2]
logger = get_logger(__name__)


EXTRA_DIR = ROOT / "data" / "visobert" / "relevance_v3"


def count_valid_extra(extra_dir: Path, movies: dict[str, dict[str, Any]]) -> int:
    """Số dòng HỢP LỆ trong các file .jsonl của thư mục extra (cùng cách kiểm tra như lúc train: nhãn đúng, phim còn trong
    bảng movies, có id và nội dung). File chỉ có dòng rác thì tính 0, không tính theo dung lượng file."""

    if not extra_dir.is_dir():
        return 0
    valid = 0

    for path in sorted(extra_dir.glob("*.jsonl")):
        for item in read_jsonl(path):
            if normalize_extra_row(item, movies, path.stem) is not None:
                valid += 1

    return valid


def main(argv: list[str] | None = None) -> int:
    """Chạy điểm vào của công cụ dòng lệnh. Thiếu dữ liệu extra thì BỎ QUA huấn luyện (exit 0), trừ khi có --allow-no-extra:
    nhãn luật not_related trên production lẫn bài thật (before_campaign...) và cổng thay model đo trên chính nhãn nhiễu đó,
    nên huấn luyện không người giám sát có thể thay model tốt bằng model kém."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--extra-dir", type=Path, default=EXTRA_DIR)
    parser.add_argument(
        "--allow-no-extra", action="store_true", help="vẫn train khi không có dữ liệu extra (chỉ nhãn luật)"
    )
    args = parser.parse_args(argv)

    if not args.allow_no_extra and count_valid_extra(args.extra_dir, asyncio.run(tracked_movies())) == 0:
        logger.warning("relevance_retrain_skipped_no_extra", path=str(args.extra_dir))

        return 0
    target = Path(settings.visobert_relevance_model_dir)
    target_path = target if target.is_absolute() else ROOT / target
    result = subprocess.run(
        [
            sys.executable,
            "-m",
            "scripts.ml.visobert_relevance_finetune",
            "--refresh-data",
            "--extra-dir",
            str(args.extra_dir),
            "--promote-to",
            str(target_path),
        ],
        cwd=ROOT,
        check=False,
    )
    # 0 = đã thay model mới, 2 = model mới kém hơn nên giữ model cũ (không phải lỗi).
    logger.info("relevance_model_retrained", replaced=result.returncode == 0, exit_code=result.returncode)

    return 0 if result.returncode in (0, 2) else result.returncode


if __name__ == "__main__":
    sys.exit(main())

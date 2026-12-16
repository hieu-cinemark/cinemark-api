"""Huấn luyện lại mô hình lọc độ liên quan bài viết (ViSoBERT) theo vòng lặp Active Learning định kỳ.

1. Tải dữ liệu mới nhất từ D1 (các ca khó mà ViSoBERT cũ chưa chắc nên đã đẩy qua LLM chấm, 0 < confidence < 1)
   kèm dữ liệu gắn tay (`data/visobert/relevance_hand.jsonl`) và ngữ cảnh đạo diễn / diễn viên (`film_text`).
2. Train model ứng viên và đo đối chứng với model đang chạy (`models/visobert-relevance-relabel`) trên cùng tập
   phim giữ riêng (hold-out): chỉ thay thế khi `macro_f1` và `not_related@0.95` đạt ngưỡng an toàn.

    python -m scripts.jobs.relevance_retrain
"""

from __future__ import annotations

import subprocess
import sys
from pathlib import Path

from app.core.config import settings
from app.core.logging import get_logger

ROOT = Path(__file__).resolve().parents[2]
logger = get_logger(__name__)


def main() -> int:
    """Chạy điểm vào của công cụ dòng lệnh."""
    target = Path(settings.visobert_relevance_model_dir)
    target_path = target if target.is_absolute() else ROOT / target
    result = subprocess.run(
        [
            sys.executable,
            "-m",
            "scripts.ml.visobert_relevance_finetune",
            "--refresh-data",
            "--two-class",
            "--include-hand",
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

"""Log dùng chung của các script huấn luyện (scripts/ml/*_finetune.py): tiến độ, độ khớp và ma trận nhầm. Mỗi script truyền
`model_name` (tên model đang train) để lọc log theo model."""

from __future__ import annotations

import time
from collections import Counter
from collections.abc import Sequence

from app.core.logging import get_logger

logger = get_logger(__name__)


def log_progress(model_name: str, epoch: int, step: int, steps: int, loss: float, started: float) -> None:
    """Một dòng tiến độ: epoch (đếm từ 0), bước, loss và số phút còn lại ước theo tốc độ từ lúc `started` (time.monotonic)."""
    rate = step / (time.monotonic() - started)
    logger.info(
        "finetune_progress",
        model=model_name,
        epoch=epoch + 1,
        step=step,
        steps=steps,
        loss=round(loss, 3),
        minutes_left=round((steps - step) / rate / 60),
    )


def log_accuracy(model_name: str, accuracy: float, tag: str | None = None) -> None:
    """Độ khớp của model với nhãn chuẩn trên tập kiểm tra (accuracy là tỉ lệ 0..1); `tag` ghi chú model / giai đoạn đang đo."""
    logger.info("finetune_accuracy", model=model_name, tag=tag, accuracy_percent=round(accuracy * 100, 1))


def log_confusion(model_name: str, labels: Sequence[str], matrix: Counter[tuple[str, str]]) -> None:
    """Ma trận nhầm: mỗi hàng (nhãn chuẩn) một dòng log, các cột là số câu model đoán thành từng nhãn."""
    for gold in labels:
        logger.info(
            "finetune_confusion_row", model=model_name, gold=gold, **{label: matrix[(gold, label)] for label in labels}
        )


def log_data(model_name: str, **fields: object) -> None:
    """Thống kê dữ liệu trước khi train (số dòng train / kiểm tra, phân bố nhãn...)."""
    logger.info("finetune_data", model=model_name, **fields)


def log_saved(model_name: str, path: object, **fields: object) -> None:
    """Báo đã lưu model / kết quả ra `path`."""
    logger.info("finetune_saved", model=model_name, path=str(path), **fields)

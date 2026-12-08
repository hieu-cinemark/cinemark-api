"""Nạp InsightFace một lần cho cả tiến trình (tự tải buffalo_l lần đầu)."""

from __future__ import annotations

from functools import cache

from insightface.app import FaceAnalysis

from app.core.config import settings
from app.core.logging import get_logger

logger = get_logger(__name__)

# Chỉ nạp module cần dùng: bỏ genderage và landmark 2D (không dùng, tốn RAM).
_MODULES = ["detection", "recognition", "landmark_3d_68"]


@cache
def analyzer() -> FaceAnalysis:
    """FaceAnalysis chạy CPU. det_size 640 là mặc định của SCRFD; ảnh lớn hơn được thu về cỡ này để tìm mặt."""
    logger.info("face_model_loading", model="buffalo_l")

    app = FaceAnalysis(
        name="buffalo_l",
        root=settings.face_models_dir,
        allowed_modules=_MODULES,
        providers=["CPUExecutionProvider"],
    )
    app.prepare(ctx_id=-1, det_size=(640, 640), det_thresh=0.5)

    return app

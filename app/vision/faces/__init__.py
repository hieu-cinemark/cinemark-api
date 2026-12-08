"""Phát hiện và trích xuất embedding khuôn mặt cho Media Assets bằng model đang cấu hình."""

from app.vision.faces.pipeline import analyze_image
from app.vision.faces.types import MODEL_VERSION, Face, FaceThresholds

__all__ = [
    "MODEL_VERSION",
    "Face",
    "FaceThresholds",
    "analyze_image",
]

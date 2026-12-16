"""Đánh giá chất lượng một khuôn mặt: độ nét, điểm tổng, có dùng để tạo nhóm không."""

from __future__ import annotations

import cv2
import numpy as np

from app.vision.faces.types import FaceThresholds


def face_blur(crop: np.ndarray) -> float:
    """Độ nét = phương sai Laplacian trên ảnh cắt đưa về 112x112 (để mặt to/nhỏ so được với nhau)."""
    small = cv2.resize(crop, (112, 112), interpolation=cv2.INTER_AREA)
    gray = cv2.cvtColor(small, cv2.COLOR_BGR2GRAY)

    return float(cv2.Laplacian(gray, cv2.CV_64F).var())


def is_profile(yaw: float, pitch: float, th: FaceThresholds) -> bool:
    """Mặt quay ngang hoặc cúi/ngẩng quá ngưỡng.

    Returns:
        `True` khi điều kiện được thoả mãn, `False` trong trường hợp còn lại.
    """

    return abs(yaw) > th.max_yaw_deg or abs(pitch) > th.max_pitch_deg


def quality_score(det_score: float, size: float, blur: float, yaw: float, pitch: float) -> float:
    """Điểm 0..1: độ tin cậy phát hiện, cỡ mặt, độ nét, độ nhìn thẳng. Dùng để chọn mặt mẫu và ảnh đại diện."""
    frontal = 1 - min(1.0, (abs(yaw) + abs(pitch)) / 90)

    return float(0.3 * det_score + 0.25 * min(size / 120, 1.0) + 0.25 * min(blur / 300, 1.0) + 0.2 * frontal)


def is_core(size: float, blur: float, profile: bool, th: FaceThresholds) -> bool:
    """Mặt đủ tốt để tạo nhóm: đủ to, đủ nét, nhìn gần thẳng. Mặt không core chỉ được gán vào nhóm có sẵn.

    Returns:
        `True` khi điều kiện được thoả mãn, `False` trong trường hợp còn lại.
    """

    return size >= th.min_core_face and blur >= th.min_blur and not profile

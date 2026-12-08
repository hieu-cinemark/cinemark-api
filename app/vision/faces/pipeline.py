"""Một ảnh -> danh sách khuôn mặt (tìm, lọc, đo chất lượng, lấy vector)."""

from __future__ import annotations

import cv2
import numpy as np

from app.vision.faces.models import analyzer
from app.vision.faces.quality import face_blur, is_core, is_profile, quality_score
from app.vision.faces.types import Face, FaceThresholds

MAX_SIDE = 1600


def _fit(img: np.ndarray) -> np.ndarray:
    """Thu nhỏ để cạnh dài <= MAX_SIDE (ảnh gốc 6000px chỉ làm chậm, không chính xác hơn)."""
    h, w = img.shape[:2]
    scale = MAX_SIDE / max(h, w)

    if scale >= 1:
        return img

    return cv2.resize(img, (int(w * scale), int(h * scale)), interpolation=cv2.INTER_AREA)


def analyze_image(img: np.ndarray, th: FaceThresholds | None = None) -> list[Face]:
    """Ảnh BGR -> các mặt đạt ngưỡng. Hàm đồng bộ, tốn CPU: gọi qua asyncio.to_thread."""
    th = th or FaceThresholds()
    img = _fit(img)
    h, w = img.shape[:2]
    faces: list[Face] = []

    for found in analyzer().get(img):
        x0, y0, x1, y1 = (float(v) for v in found.bbox)
        x0 = max(x0, 0.0)
        y0 = max(y0, 0.0)
        x1 = min(x1, float(w))
        y1 = min(y1, float(h))
        size = min(x1 - x0, y1 - y0)
        score = float(found.det_score)

        if size < th.min_face or score < th.det_score:
            continue

        crop = img[int(y0) : int(y1), int(x0) : int(x1)]

        if crop.size == 0:
            continue

        # pose = [cúi/ngẩng, quay ngang, nghiêng] theo độ; chỉ có khi nạp module landmark_3d_68.
        pitch, yaw = 0.0, 0.0

        if getattr(found, "pose", None) is not None:
            pitch = float(found.pose[0])
            yaw = float(found.pose[1])

        blur = face_blur(crop)
        profile = is_profile(yaw, pitch, th)

        faces.append(
            Face(
                bbox=(x0 / w, y0 / h, (x1 - x0) / w, (y1 - y0) / h),
                det_score=round(score, 4),
                blur=round(blur, 2),
                yaw=round(yaw, 1),
                pitch=round(pitch, 1),
                quality=round(quality_score(score, size, blur, yaw, pitch), 4),
                is_core=is_core(size, blur, profile, th),
                profile=profile,
                embedding=found.normed_embedding.astype(np.float32),
            )
        )

    return faces

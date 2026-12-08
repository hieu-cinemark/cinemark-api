"""Kiểu dữ liệu và ngưỡng dùng chung cho gom mặt. Mọi ngưỡng nằm ở đây, chỉnh một chỗ."""

from __future__ import annotations

from dataclasses import dataclass

import numpy as np

# Đổi khi đổi model hoặc cách căn mặt: file đã quét bằng bản cũ sẽ được quét lại.
MODEL_VERSION = "insightface-buffalo_l-v1"
MODEL_VIDEO_VERSION = MODEL_VERSION + "+video-v2"
EMBEDDING_DIM = 512


@dataclass(frozen=True)
class FaceThresholds:
    """Ngưỡng cho ArcFace. assign/merge lấy từ lượt thử 06/12 (586 ảnh GOSSIP); det_score, góc quay
    và blur là giá trị khởi đầu, phải đo lại bằng script backfill --dry-run trước khi chạy thật."""

    det_score: float = 0.6
    min_face: int = 40
    min_core_face: int = 60
    min_blur: float = 50.0
    # Khung video nhoè do chuyển động + nén nên ngưỡng nét thấp hơn ảnh (đo 08/12 trên video iPhone 4K: 25-33).
    video_min_blur: float = 20.0
    max_yaw_deg: float = 35.0
    max_pitch_deg: float = 30.0
    assign: float = 0.40
    assign_profile: float = 0.45
    suggest: float = 0.30
    merge: float = 0.50
    margin: float = 0.05
    min_cluster: int = 3


@dataclass
class Face:
    """Một khuôn mặt tìm được trong ảnh. bbox theo tỉ lệ 0-1 để UI cắt được trên thumbnail cỡ bất kỳ.
    yaw/pitch theo độ (0 = nhìn thẳng). profile = quay hoặc cúi quá ngưỡng."""

    bbox: tuple[float, float, float, float]
    det_score: float
    blur: float
    yaw: float
    pitch: float
    quality: float
    is_core: bool
    profile: bool
    embedding: np.ndarray
    t_start_ms: int | None = None
    t_end_ms: int | None = None

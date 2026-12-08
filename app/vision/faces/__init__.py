"""Tìm và nhận diện khuôn mặt cho Media Assets.

Model: YuNet (MIT) tìm mặt, SFace (Apache 2.0) tính vector 128 chiều. Cả hai dùng thương mại được.
KHÔNG đưa InsightFace vào đây: model của nó chỉ cho phép dùng phi thương mại.

Thư mục này không biết gì về DB hay Drive: nhận ảnh BGR (numpy), trả danh sách Face.
"""

from app.vision.faces.pipeline import analyze_image
from app.vision.faces.types import MODEL_VERSION, Face, FaceThresholds

__all__ = [
    "MODEL_VERSION",
    "Face",
    "FaceThresholds",
    "analyze_image",
]

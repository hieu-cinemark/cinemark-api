"""Gom ảnh theo khuôn mặt cho Media Assets và khoá Google Drive."""

from __future__ import annotations

from pydantic import BaseModel


class MediaSettings(BaseModel):
    """Gom ảnh theo khuôn mặt cho Media Assets và khoá Google Drive."""

    # Gom ảnh theo khuôn mặt cho Media Assets (app/services/media_faces). Tắt = không chạy ở đâu cả.
    media_faces_enabled: bool = False

    # Thư mục chứa model ONNX (YuNet + SFace), thiếu thì job tự tải từ OpenCV Zoo.
    face_models_dir: str = "data/models/faces"

    # Khóa service account Google Drive (JSON       nguyên chuỗi), chỉ cần quyền drive.readonly.
    google_service_account_json: str | None = None

    # Số file quét mỗi lượt.
    media_faces_batch: int = 200

    # Số video quét mỗi lượt mỗi project.
    media_faces_video_batch: int = 5

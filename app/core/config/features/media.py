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

    # Lưu ảnh bài viết lên R2 (app/services/post_images) vì link ảnh mạng xã hội chết rất nhanh. Tắt mặc định;
    # bật cần cấu hình R2 (r2_endpoint, khoá, lake_bucket).
    post_image_archive_enabled: bool = False

    # Số bài tối đa mỗi lượt (10 phút một lượt).
    post_image_archive_batch: int = 300

    # Số ảnh tải song song.
    post_image_archive_concurrency: int = 4

    # Chỉ lưu ảnh bài thu trong số ngày này (lượt đầu tiên quét ngược tới mốc này).
    post_image_archive_days: int = 3

    # Số ảnh tối đa mỗi bài.
    post_image_archive_max_images: int = 4

    # Ảnh lớn hơn số byte này thì bỏ qua (mặc định 8 MB).
    post_image_archive_max_bytes: int = 8 * 1024 * 1024

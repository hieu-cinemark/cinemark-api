"""Dọn bài không liên quan (schema API cài đặt)."""

from __future__ import annotations

from datetime import datetime
from typing import Any, Literal

from pydantic import BaseModel, Field

# Dọn bài không liên quan (app/services/relevance/cleanup.py)
# Các tham số sửa được trên dashboard cho lượt dọn hằng ngày các bài gắn nhãn
# not_related cùng comment/snapshot của chúng. Cùng kiểu dòng singleton với
# ProxySettings (xem config_db.cleanup.get_cleanup_settings). Giá trị mặc định khớp
# với giá trị dự phòng từ env trong app/core/config/ để khi DB chưa có dòng thì hành
# vi vẫn giống cấu hình trước khi có dashboard.
#
# Ghi chú lịch sử: các dòng dropped_posts cũng từng bị dọn ở đây cho tới khi lake
# writer đảm nhận việc lưu trữ mọi quyết định loại bài qua topic Kafka
# ingest_decisions (xem app/clients/kafka.py:publish_ingest_decision +
# app/workers/lake_writer/main.py). Tham số retention_days đã bỏ vì lý do đó - trong
# D1 không còn gì để xoá theo tuổi nữa.


# Tham số quyết định dữ liệu nào đủ điều kiện dọn.
class CleanupSettings(BaseModel):
    # "HH:MM", 24 giờ, Asia/Ho_Chi_Minh (xem TIMEZONE trong app/workers/scheduler/).
    run_time: str = Field(default="03:00", pattern=r"^([01]\d|2[0-3]):[0-5]\d$")
    enabled: bool = True
    # Bài được giữ chừng này thời gian sau khi bị gắn nhãn not_related rồi mới đủ điều kiện
    # bị xoá - cho cơ hội phát hiện một lần bộ phân loại chạy sai trước khi các nhãn sai
    # của nó biến mất.
    grace_hours: int = Field(default=24, ge=0, le=720)


# Cấu hình dọn dữ liệu đang có hiệu lực cùng thông tin lịch chạy.
class CleanupSettingsOut(BaseModel):
    values: CleanupSettings
    defaults: CleanupSettings
    last_run_at: datetime | None = None
    last_run_summary: dict[str, Any] | None = None
    running: bool = False
    updated_at: datetime | None = None


class CleanupSettingsUpdate(BaseModel):
    run_time: str | None = Field(default=None, pattern=r"^([01]\d|2[0-3]):[0-5]\d$")
    enabled: bool | None = None
    grace_hours: int | None = Field(default=None, ge=0, le=720)


# Một lượt dọn dữ liệu được ghi trong lịch sử.
class CleanupRunHistoryEntry(BaseModel):
    started_at: datetime
    finished_at: datetime | None = None
    dry_run: bool
    triggered_by: Literal["schedule", "manual"]
    posts_deleted: int = 0
    comments_deleted: int = 0
    snapshots_deleted: int = 0
    batches: int = 0
    remaining_posts: int | None = None
    error: str | None = None

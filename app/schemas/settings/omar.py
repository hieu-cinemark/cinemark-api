"""Discovery và cấu hình Omar API (schema API cài đặt)."""

from __future__ import annotations

from datetime import datetime
from typing import Any

from pydantic import BaseModel, Field

# Cấu hình Omar API (dev.omar-thing.site)
# Dùng cho crawl video/hashtag thay vì spider-hub khi toggle bật trên dashboard.
# API key được đọc từ D1 (bảng omar_api_settings), không từ env.


class DiscoverySettings(BaseModel):
    """Công tắc AI tự thêm nguồn cào (hashtag TikTok, câu tìm kiếm FB/Threads, trang nguồn FB) - xem
    app/services/scheduler/discovery.discovery_enabled. Tắt: chỉ cào các từ khoá / trang đang có."""

    enabled: bool
    updated_at: datetime | None = None


class DiscoverySettingsUpdate(BaseModel):
    enabled: bool


# Cấu hình kết nối Omar dành cho trang cài đặt.
class OmarApiSettingsOut(BaseModel):
    # Có api_key hay chưa - không bao giờ trả về key thô.
    api_key_set: bool
    base_url: str
    # Trần request/phút (0 = theo gói).
    requests_per_minute: int = 0
    # Tổng request mỗi ngày người dùng đặt (0 = theo hạn mức ngày của gói) và số request đồng thời (0 = mặc định).
    daily_requests: int = 0
    concurrency: int = 0
    # Chỉ có sau khi PUT đổi key: GET /usage báo key dùng được hay không (None = chưa kiểm tra). Key đúng thì lượt cào chạy liên tục.
    key_valid: bool | None = None
    usage: dict[str, Any] | None = None
    updated_at: datetime | None = None


# Các giá trị client gửi để điều chỉnh kết nối Omar.
class OmarApiSettingsUpdate(BaseModel):
    api_key: str | None = Field(default=None, max_length=500)
    base_url: str | None = Field(default=None, max_length=200)
    # None = giữ nguyên; 0 = theo giới hạn của gói.
    requests_per_minute: int | None = Field(default=None, ge=0, le=10000)
    daily_requests: int | None = Field(default=None, ge=0, le=10_000_000)
    concurrency: int | None = Field(default=None, ge=0, le=64)

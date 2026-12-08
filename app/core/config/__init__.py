"""Cấu hình trung tâm của app - một instance Settings, đọc từ biến môi trường / .env
lúc import. Mọi module khác đọc cấu hình qua `settings`, không gọi thẳng
`os.getenv(...)`, để chỉ có đúng một chỗ biết service này cần những biến môi trường
nào.

Package này tách theo mảng (mỗi file một mixin): core (log/CORS/auth), ops (Telegram, cảnh báo, scheduler), infra (Kafka,
Redis, Qdrant, R2, file log), d1 (Cloudflare D1), ai, relevance (phim tên thông dụng), crawl, omar, search, media.
Đường dẫn import cũ `from app.core.config import settings` giữ nguyên."""

from __future__ import annotations

from app.core.config.model import Settings, get_settings
from app.core.config.paths import _REPO_ROOT

settings = get_settings()

__all__ = ["_REPO_ROOT", "Settings", "get_settings", "settings"]

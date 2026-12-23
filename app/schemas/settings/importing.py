"""Import tài khoản/proxy có AI hỗ trợ (schema API cài đặt)."""

from __future__ import annotations

from typing import Any

from pydantic import BaseModel, Field, field_validator

from app.core.constants import ImportTarget
from app.schemas.settings.accounts import _clean_pool_id
from app.schemas.settings.proxy import ProxySettingWarning

# Import tài khoản/proxy có AI hỗ trợ - xem app/ai/tasks/import_parser.py


class ImportParseRequest(BaseModel):
    target: ImportTarget
    format_hint: str
    content: str


class ImportParseResponse(BaseModel):
    rows: list[dict[str, Any]]


# Các mục đã được chọn để xác nhận nhập vào hệ thống.
class ImportCommitRequest(BaseModel):
    target: ImportTarget
    platform: str
    rows: list[dict[str, Any]]
    # Pool gán cho mọi tài khoản/proxy nhập vào (cùng nền tảng); không gửi = không gán pool.
    pool_id: str | None = None

    @field_validator("pool_id")
    @classmethod
    def _blank_pool_is_none(cls, value):
        return _clean_pool_id(value)


class ImportCommitResponse(BaseModel):
    created: int
    failed: int
    without_pool: int
    # Cảnh báo proxy công khai trong cài đặt sau khi nhập (chỉ khi nhập proxy); không bao giờ làm hỏng việc nhập.
    warnings: list[ProxySettingWarning] = Field(default_factory=list)

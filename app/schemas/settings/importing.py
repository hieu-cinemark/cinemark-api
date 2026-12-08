"""Import tài khoản/proxy có AI hỗ trợ (schema API cài đặt)."""

from __future__ import annotations

from typing import Any

from pydantic import BaseModel

from app.core.constants import ImportTarget

# --- Import tài khoản/proxy có AI hỗ trợ - xem app/ai/tasks/import_parser.py ---


class ImportParseRequest(BaseModel):
    target: ImportTarget
    format_hint: str
    content: str


class ImportParseResponse(BaseModel):
    rows: list[dict[str, Any]]


class ImportCommitRequest(BaseModel):
    target: ImportTarget
    platform: str
    rows: list[dict[str, Any]]


class ImportCommitResponse(BaseModel):
    created: int
    failed: int

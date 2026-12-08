"""Import tài khoản/proxy có AI hỗ trợ (schema API cài đặt)."""

from __future__ import annotations

from typing import Any, Literal

from pydantic import BaseModel

# --- Import tài khoản/proxy có AI hỗ trợ - xem app/ai/tasks/import_parser.py ---


class ImportParseRequest(BaseModel):
    target: Literal["accounts", "proxies"]
    format_hint: str
    content: str


class ImportParseResponse(BaseModel):
    rows: list[dict[str, Any]]


class ImportCommitRequest(BaseModel):
    target: Literal["accounts", "proxies"]
    platform: str
    rows: list[dict[str, Any]]


class ImportCommitResponse(BaseModel):
    created: int
    failed: int

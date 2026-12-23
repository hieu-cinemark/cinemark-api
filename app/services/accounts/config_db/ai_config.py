"""Cấu hình AI có logic: cache ai_settings trong tiến trình và ghép trường khi lưu ai_providers.

Hàm chỉ chuyển tiếp (list/get/delete provider, lịch sử đo độ chính xác) nằm thẳng ở app/repositories/d1/config/d1_store.py."""

from __future__ import annotations

import time
from typing import Any

from app.repositories.d1.config import d1_store

# Cache ngắn trong tiến trình: mọi lời gọi AI đều đọc dòng này (kèm cả prompts). Ghi trong tiến trình này thì xoá cache
# ngay; tiến trình khác (web <-> scheduler) thấy thay đổi trong tối đa _AI_SETTINGS_TTL giây.
_AI_SETTINGS_TTL = 30.0
_ai_settings_cache: tuple[float, dict[str, Any]] | None = None


def _forget_ai_settings() -> None:
    global _ai_settings_cache
    _ai_settings_cache = None


async def get_ai_settings() -> dict[str, Any]:
    """Lấy `ai_settings`."""
    global _ai_settings_cache

    if _ai_settings_cache is not None and time.monotonic() - _ai_settings_cache[0] < _AI_SETTINGS_TTL:
        return _ai_settings_cache[1]
    row = await d1_store.get_ai_settings()

    if row:
        _ai_settings_cache = (time.monotonic(), row)

    return row or {
        "id": 1,
        "enabled": False,
        "prompts": {},
        "active_provider": "",
        "updated_at": None,
    }


async def set_active_ai_provider(key: str) -> None:
    """Đặt `active_ai_provider`."""
    await d1_store.set_active_ai_provider(key)
    _forget_ai_settings()


async def upsert_ai_settings(*, enabled: bool, prompts: dict[str, str]) -> dict[str, Any]:
    """Công tắc AI và prompt theo task. Nhà cung cấp/model ở ai_providers + active_provider."""
    row = await d1_store.upsert_ai_settings(enabled_flag=enabled, prompts=prompts)
    _forget_ai_settings()

    return row


# Thông tin đăng nhập AI provider (list/get/delete/accuracy gọi thẳng d1_store)
# Mỗi LLM provider một dòng (key = "bee", ...): base_url/api_key/model dùng để dựng client tương thích OpenAI của provider
# đó (xem app/ai/providers/client.py). Nằm ở DB (không phải env) để xoay key hoặc thêm provider từ dashboard mà không deploy.


async def upsert_ai_provider(
    key: str, *, base_url: str, api_key: str | None, model: str, reasoning_effort: str | None = None
) -> dict[str, Any]:
    """api_key=None thì giữ nguyên secret đã lưu - cho dashboard đổi base_url/model mà không phải gửi lại secret mỗi lần.
    reasoning_effort=None thì giữ giá trị đã lưu."""
    fields = {"base_url": base_url, "model": model}

    if reasoning_effort is not None:
        fields["reasoning_effort"] = reasoning_effort

    if api_key is not None:
        fields["api_key"] = api_key

    return await d1_store.upsert_ai_provider(key, fields)

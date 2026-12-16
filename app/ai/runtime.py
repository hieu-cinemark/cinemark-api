"""Lớp chính sách cho mọi lời gọi LLM (luôn qua nhà cung cấp đang chọn).

Đọc cấu hình theo task (bật/tắt, system prompt ghi đè) từ bảng `ai_settings`, rồi gọi provider qua
`app.ai.providers.client`. Mọi task trong `app.ai` đi qua `call_llm` / `call_llm_json` để dùng chung cấu hình và retry.
"""

from __future__ import annotations

import time
from collections.abc import AsyncIterator
from typing import Any

from app.ai.prompts.defaults import default_system_prompts
from app.ai.providers.client import (
    ProviderConfig,
    call_ai,
    invalidate_provider_cache,
    parse_json_response,
    resolve_active_provider,
    stream_ai_messages,
)
from app.core.logging import get_logger

__all__ = [
    "CHAT_ENABLED_CONFIG_KEY",
    "CHAT_TASKS",
    "ai_is_enabled",
    "call_llm",
    "chat_ai_is_enabled",
    "invalidate_ai_runtime_cache",
    "load_ai_runtime",
    "parse_json_response",
    "prepare_llm_chat",
    "stream_llm_chat",
]

logger = get_logger(__name__)

# Công tắc 2 "AI chatbot" lưu ở bảng cấu hình key-value (D1 config) với giá trị chuỗi "1" (bật) hoặc "0" (tắt).
# Chưa có key thì theo công tắc 1 (`ai_settings.enabled`) để hành vi cũ không đổi.
CHAT_ENABLED_CONFIG_KEY = "ai:chat_enabled"

# Các task thuộc công tắc 2 (trợ lý chat, agentic, hỏi đáp bình luận); mọi task khác (gán nhãn, nhóm, báo cáo...) theo công tắc 1.
CHAT_TASKS = frozenset({"chat", "assistant_chat", "agentic_heat", "ask_comments"})

_ai_cfg_cache: tuple[float, dict[str, Any]] | None = None
# Đọc ai_settings tốn ~3 giây (một lượt truy vấn D1 cấu hình) nên giữ 60 giây; API tự xoá cache khi lưu cấu hình.
_AI_CFG_TTL_SECONDS = 60.0
_chat_enabled_cache: tuple[float, bool] | None = None


def _normalize_prompts(raw: object) -> dict[str, str]:
    """Chuẩn hoá `prompts`.

    Args:
        raw: Giá trị thô từ nguồn dữ liệu.
    """
    if not isinstance(raw, dict):
        return {}
    out: dict[str, str] = {}

    for key, value in raw.items():
        if isinstance(key, str) and isinstance(value, str) and value.strip():
            out[key] = value

    return out


async def load_ai_runtime() -> dict[str, Any]:
    """Cấu hình AI theo task: `{"enabled", "prompts", "updated_at"}`. Bảng chưa có thì tắt, không ghi đè."""
    global _ai_cfg_cache
    now = time.monotonic()

    if _ai_cfg_cache is not None and now - _ai_cfg_cache[0] < _AI_CFG_TTL_SECONDS:
        return _ai_cfg_cache[1]
    cfg: dict[str, Any] = {"enabled": False, "prompts": {}, "updated_at": None}

    try:
        from app.services.accounts.config_db.ai_config import get_ai_settings

        row = await get_ai_settings()
        cfg = {
            "enabled": bool(row.get("enabled")),
            "prompts": _normalize_prompts(row.get("prompts")),
            "updated_at": row.get("updated_at"),
        }
    except Exception as exc:  # noqa: BLE001 - đọc cài đặt AI lỗi thì dùng bản cache, không làm hỏng lời gọi AI
        logger.warning("ai_settings_load_failed", error=exc)
    _ai_cfg_cache = (now, cfg)

    return cfg


def invalidate_ai_runtime_cache() -> None:
    """Vô hiệu hoá `ai_runtime_cache`."""
    global _ai_cfg_cache, _chat_enabled_cache
    _ai_cfg_cache = None
    _chat_enabled_cache = None
    invalidate_provider_cache()


async def ai_is_enabled() -> bool:
    return bool((await load_ai_runtime())["enabled"])


async def read_chat_switch() -> bool | None:
    """Đọc thẳng công tắc 2 từ cấu hình (không cache). Trả None khi chưa lưu key hoặc giá trị lạ."""
    from app.repositories.d1.config import d1_store

    value = await d1_store.get_config_value(CHAT_ENABLED_CONFIG_KEY)

    if value is None:
        return None

    text = str(value).strip()

    if text == "1":
        return True

    if text == "0":
        return False

    return None


async def chat_ai_is_enabled() -> bool:
    """Công tắc 2 "AI chatbot" (trợ lý chat và agentic). Chưa lưu key thì trả đúng công tắc 1; cache như `load_ai_runtime`."""
    global _chat_enabled_cache
    now = time.monotonic()

    if _chat_enabled_cache is not None and now - _chat_enabled_cache[0] < _AI_CFG_TTL_SECONDS:
        return _chat_enabled_cache[1]

    try:
        stored = await read_chat_switch()
    except Exception as exc:  # noqa: BLE001 - đọc công tắc lỗi thì theo công tắc 1, không làm hỏng lời gọi AI
        logger.warning("ai_settings_load_failed", error=exc)
        stored = None

    if stored is None:
        enabled = await ai_is_enabled()
    else:
        enabled = stored
    _chat_enabled_cache = (now, enabled)

    return enabled


async def _switch_allows(task: str, cfg: dict[str, Any]) -> bool:
    """Task chatbot theo công tắc 2, task còn lại theo công tắc 1 (đã đọc sẵn trong `cfg`)."""
    if task in CHAT_TASKS:
        return await chat_ai_is_enabled()

    return bool(cfg["enabled"])


def resolve_system_prompt(task: str, fallback: str | None, stored: dict[str, str]) -> str:
    """Xác định `system_prompt`."""
    custom = (stored.get(task) or "").strip()

    if custom:
        return custom

    if fallback and fallback.strip():
        return fallback.strip()

    return default_system_prompts().get(task, "")


async def call_llm(
    *,
    system_prompt: str | None = None,
    user_prompt: str,
    max_tokens: int,
    temperature: float = 0.0,
    force: bool = False,
    task: str = "chat",
    platform: str | None = None,
    image: bytes | None = None,
) -> str:
    """Một lần chat completion, trả nội dung trả lời (`image`: ảnh JPEG đính kèm câu hỏi, tuỳ chọn).

    `force=True` chạy cả khi AI đang tắt (thao tác người vận hành bấm, job nền). Raise khi AI tắt, cấu hình sai hoặc
    provider lỗi; bên gọi tự bắt và fail open.
    """
    cfg = await load_ai_runtime()

    if not force and not await _switch_allows(task, cfg):
        raise RuntimeError("ai_temporarily_disabled")
    resolved = resolve_system_prompt(task, system_prompt, cfg["prompts"])

    return await call_ai(
        task=task,
        system_prompt=resolved,
        user_prompt=user_prompt,
        temperature=temperature,
        max_tokens=max_tokens,
        platform=platform,
        image=image,
    )


async def call_llm_json(
    *, system_prompt: str, user_prompt: str, max_tokens: int, task: str, temperature: float = 0.1
) -> tuple[Any, str]:
    """Gọi LLM và parse JSON. Trả (dữ liệu hoặc None, nội dung thô); không raise.

    Dùng cho job nền (app/services/authors, app/services/review_angles): lỗi provider hay JSON hỏng đều coi là một lượt hỏng để bên gọi tự xử lý.
    Chạy cả khi bộ phân loại ingest đang tắt AI (force=True).
    """

    try:
        content = await call_llm(
            system_prompt=system_prompt,
            user_prompt=user_prompt,
            max_tokens=max_tokens,
            temperature=temperature,
            force=True,
            task=task,
        )
    except Exception as exc:  # noqa: BLE001 - provider lỗi: coi là lượt hỏng
        logger.warning("llm_json_call_failed", task=task, error=exc)

        return None, ""

    try:
        return parse_json_response(content), content
    except ValueError:
        logger.warning("llm_json_unparsed", task=task, preview=content[:200])

        return None, content


async def prepare_llm_chat(
    *,
    task: str,
    system_prompt: str | None = None,
    force: bool = False,
    provider: str | None = None,
    model: str | None = None,
) -> tuple[ProviderConfig, str, str]:
    """Chuẩn bị cấu hình provider, tên model và system prompt trước khi mở phiên chat hoặc stream."""
    cfg = await load_ai_runtime()

    if not force and not await _switch_allows(task, cfg):
        raise RuntimeError("ai_temporarily_disabled")
    resolved_prompt = resolve_system_prompt(task, system_prompt, cfg["prompts"])
    provider_cfg, resolved_model = await resolve_active_provider(provider, model)

    return provider_cfg, resolved_model, resolved_prompt


async def stream_llm_chat(
    *,
    task: str = "chat",
    system_prompt: str | None = None,
    user_prompt: str,
    history: list[dict[str, str]] | None = None,
    max_tokens: int = 1500,
    temperature: float = 0.4,
    force: bool = False,
) -> tuple[str, AsyncIterator[str]]:
    """Mở luồng stream chat nhiều lượt; kiểm tra sẵn cấu hình provider trước khi trả về bộ phát chunk."""
    provider_cfg, resolved_model, resolved_prompt = await prepare_llm_chat(
        task=task,
        system_prompt=system_prompt,
        force=force,
    )
    stream = stream_ai_messages(
        provider_cfg,
        task=task,
        model=resolved_model,
        system_prompt=resolved_prompt,
        user_prompt=user_prompt,
        history=history,
        temperature=temperature,
        max_tokens=max_tokens,
    )

    return resolved_model, stream

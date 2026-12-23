"""Route cấu hình AI trong Settings: công tắc và prompt, nhà cung cấp, nhà cung cấp đang chọn, danh sách model."""

from __future__ import annotations

import re

from fastapi import APIRouter

from app.core.errors import NotFoundError, UpstreamError, ValidationError
from app.core.logging import get_logger
from app.repositories.d1.config import d1_store as ai_store
from app.schemas.settings import (
    AiActiveProviderUpdate,
    AiModelsOut,
    AiModelsRequest,
    AiProviderOut,
    AiProviderUpdate,
    AiSettingsOut,
    AiSettingsUpdate,
)
from app.services.accounts.config_db import ai_config as ai_config_db

logger = get_logger(__name__)
router = APIRouter(prefix="/settings", tags=["settings"])


def prompts_to_store(prompts: dict[str, str], defaults: dict[str, str], allowed: set[str]) -> dict[str, str]:
    """Chỉ giữ prompt tuỳ chỉnh: bỏ task lạ, prompt rỗng và prompt trùng nguyên văn (sau strip) với default hiện tại.
    Nhờ vậy khi đổi default trong code thì task chưa tuỳ chỉnh dùng ngay bản mới thay vì bản cũ đã bị đóng băng trong DB."""
    result: dict[str, str] = {}

    for task, value in prompts.items():
        if task not in allowed or not isinstance(value, str):
            continue

        if not value.strip():
            continue

        if value.strip() == defaults.get(task, "").strip():
            continue
        result[task] = value

    return result


async def _ai_settings_out(row: dict) -> AiSettingsOut:
    from app.ai.prompts.defaults import AI_PROMPT_TASKS, default_system_prompts
    from app.ai.providers.client import active_provider_key
    from app.ai.runtime import read_chat_switch

    # Công tắc AI chatbot: chưa lưu riêng thì bằng công tắc gán nhãn & nhóm.
    chat_enabled = await read_chat_switch()

    if chat_enabled is None:
        chat_enabled = bool(row.get("enabled"))

    active = await active_provider_key()
    provider = await ai_store.get_ai_provider(active) if active else None
    defaults = default_system_prompts()
    stored = value if isinstance(value := row.get("prompts"), dict) else {}
    prompts = []

    for task in AI_PROMPT_TASKS:
        default = defaults.get(task, "")
        saved = str(stored.get(task) or "").strip()
        current = saved or default
        prompts.append(
            {
                "task": task,
                "system_prompt": current,
                "default_system_prompt": default,
                "is_custom": bool(saved) and saved != default.strip(),
            }
        )

    return AiSettingsOut(
        enabled=bool(row.get("enabled")),
        chat_enabled=chat_enabled,
        # Lấy thẳng từ ai_providers - rỗng nghĩa là "chưa đặt", không bao giờ đoán.
        model=str((provider or {}).get("model") or ""),
        configured=bool(provider and provider.get("base_url") and provider.get("api_key")),
        prompts=prompts,
        active_provider=active,
        updated_at=row.get("updated_at"),
    )


@router.get("/ai", response_model=AiSettingsOut)
async def get_ai_settings() -> AiSettingsOut:
    """Lấy `ai_settings`."""
    row = await ai_config_db.get_ai_settings()

    return await _ai_settings_out(row)


@router.put("/ai", response_model=AiSettingsOut)
async def set_ai_settings(payload: AiSettingsUpdate) -> AiSettingsOut:
    """Hai công tắc AI (gán nhãn & nhóm `enabled`; chatbot `chat_enabled`, không gửi thì giữ nguyên) và prompt theo từng task (chỉ lưu prompt khác default hiện tại). Nhà cung cấp và model chọn ở /ai/providers.

    Args:
        payload: Dữ liệu được chuyển cho thao tác.
    """
    from app.ai.prompts.defaults import AI_PROMPT_TASKS, default_system_prompts
    from app.ai.runtime import CHAT_ENABLED_CONFIG_KEY, invalidate_ai_runtime_cache
    from app.repositories.d1.config import d1_store

    prompts = prompts_to_store(payload.prompts, default_system_prompts(), set(AI_PROMPT_TASKS))
    row = await ai_config_db.upsert_ai_settings(enabled=payload.enabled, prompts=prompts)

    if payload.chat_enabled is not None:
        if payload.chat_enabled:
            chat_value = "1"
        else:
            chat_value = "0"
        await d1_store.upsert_config_value(CHAT_ENABLED_CONFIG_KEY, chat_value)
    invalidate_ai_runtime_cache()
    logger.info(
        "ai_settings_updated",
        enabled=payload.enabled,
        chat_enabled=payload.chat_enabled,
        prompt_tasks=sorted(prompts),
    )

    return await _ai_settings_out(row)


def _ai_provider_out(row: dict, active: str = "") -> AiProviderOut:
    return AiProviderOut(
        key=row["key"],
        base_url=row.get("base_url") or "",
        api_key_set=bool(row.get("api_key")),
        model=row.get("model") or "",
        reasoning_effort=row.get("reasoning_effort") or "",
        active=bool(active) and row["key"] == active,
        updated_at=row.get("updated_at"),
    )


@router.put("/ai/active", response_model=AiSettingsOut)
async def set_active_ai_provider(payload: AiActiveProviderUpdate) -> AiSettingsOut:
    """Chọn nhà cung cấp cho MỌI lời gọi AI - cinemark-api, spider-hub (đọc D1) và Worker cinemark
    (qua ai_runtime của D1) đều theo trong vòng một phút.

    Args:
        payload: Dữ liệu được chuyển cho thao tác.
    """
    from app.ai.providers.client import invalidate_provider_cache
    from app.ai.runtime import invalidate_ai_runtime_cache
    from app.services.ops.ai_runtime_sync import sync_ai_runtime

    row = await ai_store.get_ai_provider(payload.provider)

    if not row or not row.get("base_url") or not row.get("api_key") or not row.get("model"):
        raise ValidationError(
            f"Provider {payload.provider} is missing base URL / API key / model",
            error_code="ai_provider_incomplete",
            params={"provider": payload.provider},
        )
    await ai_config_db.set_active_ai_provider(payload.provider)
    invalidate_provider_cache()
    invalidate_ai_runtime_cache()
    await sync_ai_runtime()
    logger.info("ai_active_provider_set", provider=payload.provider)

    return await _ai_settings_out(await ai_config_db.get_ai_settings())


@router.get("/ai/providers", response_model=list[AiProviderOut])
async def list_ai_providers() -> list[AiProviderOut]:
    """Mọi nhà cung cấp AI đã thêm ({key, base_url, model, active} - không bao giờ trả về api_key, chỉ cho biết đã đặt hay chưa)."""
    from app.ai.providers.client import active_provider_key

    active = await active_provider_key()

    return [_ai_provider_out(row, active) for row in await ai_store.list_ai_providers()]


@router.put("/ai/providers/{key}", response_model=AiProviderOut)
async def set_ai_provider(key: str, payload: AiProviderUpdate) -> AiProviderOut:
    """Thêm hoặc sửa một nhà cung cấp (`key` mới thì tạo). Bỏ trống api_key thì giữ key đã lưu. Nhà cung cấp đầu tiên đủ thông
    tin khi chưa có nhà cung cấp nào được chọn thì tự được chọn."""
    from app.ai.providers.client import active_provider_key, invalidate_provider_cache
    from app.ai.runtime import invalidate_ai_runtime_cache
    from app.services.ops.ai_runtime_sync import sync_ai_runtime

    if not re.fullmatch(r"[a-z0-9_-]{1,40}", key):
        raise ValidationError(
            "Provider name may only contain lowercase letters, digits, hyphens and underscores (max 40 characters)",
            error_code="ai_provider_name_invalid",
        )
    api_key = payload.api_key.strip() if payload.api_key and payload.api_key.strip() else None
    row = await ai_config_db.upsert_ai_provider(
        key,
        base_url=payload.base_url.strip(),
        api_key=api_key,
        model=payload.model.strip(),
        reasoning_effort=payload.reasoning_effort,
    )
    active = await active_provider_key()

    if not active and row.get("base_url") and row.get("api_key") and row.get("model"):
        await ai_config_db.set_active_ai_provider(key)
        active = key
    invalidate_provider_cache()
    invalidate_ai_runtime_cache()
    await sync_ai_runtime()
    logger.info("ai_provider_updated", key=key, base_url=payload.base_url.strip(), model=payload.model.strip())

    return _ai_provider_out(row, active)


@router.delete("/ai/providers/{key}", status_code=204)
async def delete_ai_provider(key: str) -> None:
    """Xoá một nhà cung cấp. Không xoá được nhà cung cấp đang chọn - chọn nhà cung cấp khác trước."""
    from app.ai.providers.client import active_provider_key, invalidate_provider_cache
    from app.services.ops.ai_runtime_sync import sync_ai_runtime

    if key == await active_provider_key():
        raise ValidationError(
            "This provider is currently in use - select another provider before deleting it",
            error_code="ai_provider_in_use",
        )

    if not await ai_store.delete_ai_provider(key):
        raise NotFoundError(f"Provider {key} not found", error_code="ai_provider_not_found", params={"key": key})
    invalidate_provider_cache()
    await sync_ai_runtime()
    logger.info("ai_provider_deleted", key=key)


@router.post("/ai/models", response_model=AiModelsOut)
async def list_ai_models(payload: AiModelsRequest) -> AiModelsOut:
    """Danh sách model của một nhà cung cấp (GET {base_url}/models) để chọn ở form. api_key trống thì dùng key đã lưu của `key`.

    Args:
        payload: Dữ liệu được chuyển cho thao tác.
    """
    import httpx

    api_key = (payload.api_key or "").strip()
    url = payload.base_url.strip().rstrip("/").removesuffix("/chat/completions")

    if not api_key and payload.key:
        saved = await ai_store.get_ai_provider(payload.key) or {}
        api_key = str(saved.get("api_key") or "")

        if api_key:
            # Khoá đã lưu chỉ được gửi tới base_url đã lưu cùng nhà cung cấp, không bao giờ tới URL do người gọi tự đưa.
            saved_url = str(saved.get("base_url") or "").strip().rstrip("/").removesuffix("/chat/completions")

            if url and url != saved_url:
                raise ValidationError(
                    "The base URL differs from the saved provider's base URL - enter the API key to use a different URL",
                    error_code="ai_models_base_url_mismatch",
                )
            url = saved_url

    if not api_key:
        raise ValidationError(
            "An API key is required (or choose a provider with a saved key) to list models",
            error_code="ai_models_key_required",
        )

    try:
        async with httpx.AsyncClient(timeout=httpx.Timeout(15.0)) as client:
            resp = await client.get(f"{url}/models", headers={"Authorization": f"Bearer {api_key}"})
        resp.raise_for_status()
        data = resp.json()
    except Exception as exc:
        raise UpstreamError(
            f"Could not fetch the model list from {url}/models ({type(exc).__name__})",
            error_code="ai_models_fetch_failed",
            params={"url": url, "error_type": type(exc).__name__},
        ) from exc
    items = data.get("data") if isinstance(data, dict) else data
    ids = sorted({str(item.get("id")) for item in items or [] if isinstance(item, dict) and item.get("id")})

    return AiModelsOut(models=ids)

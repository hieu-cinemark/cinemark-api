"""POST /settings/ai/models: khoá đã lưu chỉ được gửi tới base_url đã lưu, không bao giờ tới URL do người gọi đưa."""

from __future__ import annotations

import asyncio
from typing import ClassVar
from unittest.mock import AsyncMock

import httpx
import pytest

from app.api.routes.settings import ai as settings_ai
from app.core.errors import ValidationError
from app.schemas.settings.ai import AiModelsRequest

SAVED_URL = "https://api.saved.example/v1"


class _FakeClient:
    """httpx.AsyncClient giả: ghi lại URL + header của lời gọi GET."""

    calls: ClassVar[list[tuple[str, dict]]] = []

    def __init__(self, *args, **kwargs) -> None:
        pass

    async def __aenter__(self):
        return self

    async def __aexit__(self, *args) -> None:
        return None

    async def get(self, url, headers=None):
        _FakeClient.calls.append((url, headers or {}))

        return httpx.Response(
            200, json={"data": [{"id": "model-b"}, {"id": "model-a"}]}, request=httpx.Request("GET", url)
        )


def _setup(monkeypatch) -> None:
    _FakeClient.calls = []
    monkeypatch.setattr(httpx, "AsyncClient", _FakeClient)
    monkeypatch.setattr(
        settings_ai.ai_config_db,
        "get_ai_provider",
        AsyncMock(return_value={"base_url": SAVED_URL + "/chat/completions", "api_key": "saved-secret"}),
    )


def test_saved_key_with_foreign_url_is_rejected(monkeypatch):
    _setup(monkeypatch)
    payload = AiModelsRequest(base_url="https://evil.example/v1", key="openai")

    with pytest.raises(ValidationError) as exc_info:
        asyncio.run(settings_ai.list_ai_models(payload))

    assert exc_info.value.error_code == "ai_models_base_url_mismatch"
    assert _FakeClient.calls == []


def test_saved_key_with_same_url_uses_saved_url(monkeypatch):
    _setup(monkeypatch)
    payload = AiModelsRequest(base_url=SAVED_URL + "/", key="openai")
    result = asyncio.run(settings_ai.list_ai_models(payload))

    assert result.models == ["model-a", "model-b"]
    assert _FakeClient.calls[0][0] == f"{SAVED_URL}/models"
    assert _FakeClient.calls[0][1]["Authorization"] == "Bearer saved-secret"


def test_explicit_key_may_use_any_url(monkeypatch):
    _setup(monkeypatch)
    payload = AiModelsRequest(base_url="https://other.example/v1", api_key="typed-key", key="openai")
    asyncio.run(settings_ai.list_ai_models(payload))

    assert _FakeClient.calls[0][0] == "https://other.example/v1/models"
    assert _FakeClient.calls[0][1]["Authorization"] == "Bearer typed-key"

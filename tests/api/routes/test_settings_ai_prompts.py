"""PUT /settings/ai chỉ lưu prompt khác default hiện tại; GET đánh dấu prompt tuỳ chỉnh bằng is_custom."""

from __future__ import annotations

from unittest.mock import AsyncMock

from fastapi import FastAPI
from fastapi.testclient import TestClient

from app.ai.prompts.defaults import AI_PROMPT_TASKS, default_system_prompts
from app.api.routes.settings import ai as settings_ai
from app.core.errors import register_exception_handlers


def _client(monkeypatch, stored_prompts: dict | None = None) -> tuple[TestClient, AsyncMock]:
    upsert = AsyncMock(
        side_effect=lambda enabled, prompts: {"enabled": enabled, "prompts": prompts, "updated_at": None}
    )
    monkeypatch.setattr(settings_ai.ai_config_db, "upsert_ai_settings", upsert)
    monkeypatch.setattr(
        settings_ai.ai_config_db,
        "get_ai_settings",
        AsyncMock(return_value={"enabled": True, "prompts": stored_prompts or {}}),
    )
    monkeypatch.setattr(settings_ai.ai_config_db, "get_ai_provider", AsyncMock(return_value=None))
    monkeypatch.setattr("app.ai.providers.client.active_provider_key", AsyncMock(return_value=""))
    monkeypatch.setattr("app.ai.runtime.invalidate_ai_runtime_cache", lambda: None)
    chat_store: dict = {}

    async def fake_get(key):
        return chat_store.get(key)

    async def fake_upsert(key, value):
        chat_store[key] = value

    monkeypatch.setattr("app.services.accounts.config_db.d1_store.get_config_value", fake_get)
    monkeypatch.setattr("app.services.accounts.config_db.d1_store.upsert_config_value", fake_upsert)
    monkeypatch.setattr(settings_ai, "_test_chat_store", chat_store, raising=False)
    app = FastAPI()
    register_exception_handlers(app)
    app.include_router(settings_ai.router)

    return TestClient(app), upsert


def test_prompts_to_store_drops_defaults_blank_and_unknown():
    defaults = {"a": "Mặc định A", "b": "Mặc định B"}
    prompts = {"a": "  Mặc định A \n", "b": "Bản riêng B", "c": "Task lạ", "d": "   "}

    assert settings_ai.prompts_to_store(prompts, defaults, {"a", "b", "d"}) == {"b": "Bản riêng B"}


def test_put_stores_only_custom_prompts(monkeypatch):
    client, upsert = _client(monkeypatch)
    defaults = default_system_prompts()
    task_default, task_custom = AI_PROMPT_TASKS[0], AI_PROMPT_TASKS[1]

    response = client.put(
        "/settings/ai",
        json={"enabled": True, "prompts": {task_default: defaults[task_default] + "\n", task_custom: "Prompt riêng"}},
    )

    assert response.status_code == 200
    assert upsert.await_args.kwargs["prompts"] == {task_custom: "Prompt riêng"}
    by_task = {item["task"]: item for item in response.json()["prompts"]}
    assert by_task[task_custom]["is_custom"] is True
    assert by_task[task_custom]["system_prompt"] == "Prompt riêng"
    assert by_task[task_default]["is_custom"] is False
    assert by_task[task_default]["system_prompt"] == defaults[task_default]


def test_get_returns_default_when_not_saved(monkeypatch):
    client, _ = _client(monkeypatch, stored_prompts={AI_PROMPT_TASKS[0]: "Bản đã lưu"})

    response = client.get("/settings/ai")

    by_task = {item["task"]: item for item in response.json()["prompts"]}
    assert by_task[AI_PROMPT_TASKS[0]]["system_prompt"] == "Bản đã lưu"
    assert by_task[AI_PROMPT_TASKS[0]]["is_custom"] is True
    assert by_task[AI_PROMPT_TASKS[1]]["is_custom"] is False


def test_chat_enabled_follows_labeling_switch_until_saved(monkeypatch):
    client, _ = _client(monkeypatch)

    assert client.get("/settings/ai").json()["chat_enabled"] is True


def test_put_saves_chat_enabled_only_when_sent(monkeypatch):
    client, _ = _client(monkeypatch)
    store = settings_ai._test_chat_store

    client.put("/settings/ai", json={"enabled": True, "prompts": {}})
    assert store == {}

    response = client.put("/settings/ai", json={"enabled": True, "chat_enabled": False, "prompts": {}})
    assert response.json()["chat_enabled"] is False
    assert store == {"ai:chat_enabled": "0"}
    assert client.get("/settings/ai").json()["chat_enabled"] is False

    client.put("/settings/ai", json={"enabled": True, "prompts": {}})
    assert store == {"ai:chat_enabled": "0"}

    client.put("/settings/ai", json={"enabled": True, "chat_enabled": True, "prompts": {}})
    assert store == {"ai:chat_enabled": "1"}

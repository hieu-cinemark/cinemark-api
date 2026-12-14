"""Hai công tắc AI: công tắc 1 (gán nhãn & nhóm) và công tắc 2 (chatbot) độc lập nhau."""

from __future__ import annotations

from unittest.mock import AsyncMock

import pytest

from app.ai import runtime
from app.services.accounts.config_db import d1_store


@pytest.fixture
def switches(monkeypatch):
    """Giả công tắc 1 (load_ai_runtime) và key công tắc 2 (d1_store); trả hàm đặt giá trị."""
    state = {"labeling": True, "chat": None}

    async def fake_runtime():
        return {"enabled": state["labeling"], "prompts": {}, "updated_at": None}

    async def fake_get(key):
        assert key == "ai:chat_enabled"
        return state["chat"]

    call = AsyncMock(return_value="ok")
    monkeypatch.setattr(runtime, "load_ai_runtime", fake_runtime)
    monkeypatch.setattr(d1_store, "get_config_value", fake_get)
    monkeypatch.setattr(runtime, "call_ai", call)
    runtime.invalidate_ai_runtime_cache()
    state["call"] = call
    yield state
    runtime.invalidate_ai_runtime_cache()


async def test_missing_key_follows_labeling_switch(switches):
    assert await runtime.chat_ai_is_enabled() is True
    switches["labeling"] = False
    runtime.invalidate_ai_runtime_cache()
    assert await runtime.chat_ai_is_enabled() is False


async def test_chat_off_blocks_chat_even_when_labeling_on(switches):
    switches["chat"] = "0"

    with pytest.raises(RuntimeError, match="ai_temporarily_disabled"):
        await runtime.call_llm(user_prompt="x", max_tokens=5, task="assistant_chat")

    with pytest.raises(RuntimeError, match="ai_temporarily_disabled"):
        await runtime.prepare_llm_chat(task="assistant_chat")

    # Gán nhãn vẫn chạy theo công tắc 1.
    assert await runtime.call_llm(user_prompt="x", max_tokens=5, task="post_relevance") == "ok"


async def test_labeling_off_does_not_block_chat_when_chat_on(switches, monkeypatch):
    switches["labeling"] = False
    switches["chat"] = "1"
    provider = AsyncMock(return_value=(object(), "m"))
    monkeypatch.setattr(runtime, "resolve_active_provider", provider)

    assert await runtime.call_llm(user_prompt="x", max_tokens=5, task="chat") == "ok"
    await runtime.prepare_llm_chat(task="assistant_chat")

    with pytest.raises(RuntimeError, match="ai_temporarily_disabled"):
        await runtime.call_llm(user_prompt="x", max_tokens=5, task="post_relevance")


async def test_labeling_off_blocks_labeling_tasks_and_force_bypasses(switches):
    switches["labeling"] = False

    with pytest.raises(RuntimeError, match="ai_temporarily_disabled"):
        await runtime.call_llm(user_prompt="x", max_tokens=5, task="scene_names")

    assert await runtime.call_llm(user_prompt="x", max_tokens=5, task="scene_names", force=True) == "ok"


async def test_call_llm_passes_image_through(switches):
    await runtime.call_llm(user_prompt="x", max_tokens=5, task="scene_names", image=b"img")

    assert switches["call"].await_args.kwargs["image"] == b"img"

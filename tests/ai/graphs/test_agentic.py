"""Kiểm tra đọc cấu hình động và chạy Heat bằng provider được chọn riêng."""

import sqlite3
from contextlib import closing
from unittest.mock import AsyncMock, Mock, call

import pytest
from langchain_core.messages import AIMessage, ToolMessage

from app.ai.graphs import agentic
from app.ai.providers import client as providers
from app.clients.connectors import free_llm
from app.repositories.d1.sql import compile_sql
from app.services.accounts.config_db import d1_store
from tests.support.d1_schema import create_config_schema

REQUEST = agentic.DashboardAgentRequest(
    question="Chỉ số nào tăng mạnh?",
    instructions="Trả lời bằng tiếng Việt.",
    evidence={"chart_metrics": {"peak": 42}, "chart_posts": []},
)


@pytest.fixture
def config_db(monkeypatch):
    """Chạy truy vấn cấu hình thật trên SQLite trong bộ nhớ."""
    with closing(sqlite3.connect(":memory:")) as db:
        db.row_factory = sqlite3.Row
        create_config_schema(db)

        async def execute(statement, *, database, timeout):
            assert database == "config"
            cursor = db.execute(*compile_sql(statement))
            rows = [dict(row) for row in cursor.fetchall()]
            db.commit()
            return rows

        monkeypatch.setattr(d1_store, "d1_exec", execute)
        yield db


async def test_run_applies_updated_agentic_config_without_using_active_provider(config_db, monkeypatch):
    """Cùng đầu vào, lượt sau dùng cấu hình mới và giữ nguyên lựa chọn AI hiện tại."""
    config_db.execute(
        "INSERT INTO ai_settings (id, active_provider, updated_at) VALUES (1, 'current', CURRENT_TIMESTAMP)"
    )
    config_db.commit()
    provider = providers.ProviderConfig(
        key="agentic-provider",
        base_url="https://agentic.example/v1/chat/completions",
        api_key="test-key",
        model="default",
    )
    load_provider = AsyncMock(return_value=provider)
    monkeypatch.setattr(providers, "load_provider", load_provider)
    monkeypatch.setattr(agentic, "chat_ai_is_enabled", AsyncMock(return_value=True))

    request_tool = AIMessage(content="", tool_calls=[{"name": "chart_metrics", "id": "chart", "args": {}}])
    first_model = Mock()
    first_model.bind_tools.return_value.ainvoke = AsyncMock(
        side_effect=[request_tool, AIMessage(content="Phân tích lần một")]
    )
    second_model = Mock()
    second_model.bind_tools.return_value.ainvoke = AsyncMock(
        side_effect=[request_tool, AIMessage(content="<think>ẩn</think>Phân tích lần hai")]
    )
    client = Mock(side_effect=[first_model, second_model])
    monkeypatch.setattr(free_llm, "ChatOpenAI", client)

    await agentic.save_agentic_settings(
        "heat", agentic.AgenticSettings(enabled=True, provider_key="agentic-provider", model="film-v1")
    )
    first_result = await agentic.run_agentic(REQUEST)
    await agentic.save_agentic_settings(
        "heat",
        agentic.AgenticSettings(
            enabled=True,
            provider_key="agentic-provider",
            model="film-v2",
            prompt="Prompt Heat mới",
            max_output_tokens=512,
        ),
    )
    second_result = await agentic.run_agentic(REQUEST)

    assert first_result["answer"] == "Phân tích lần một"
    assert second_result["answer"] == "Phân tích lần hai"
    assert load_provider.await_args_list == [call("agentic-provider"), call("agentic-provider")]
    assert [invocation.kwargs["model"] for invocation in client.call_args_list] == ["film-v1", "film-v2"]
    assert client.call_args.kwargs["base_url"] == "https://agentic.example/v1"
    assert client.call_args.kwargs["max_tokens"] == 512
    messages = second_model.bind_tools.return_value.ainvoke.call_args.args[0]
    assert "Prompt Heat mới" in messages[0].content
    assert isinstance(messages[-1], ToolMessage)
    assert messages[-1].name == "chart_metrics"
    assert messages[-1].content == '{"peak":42}'
    assert [tool.name for tool in second_model.bind_tools.call_args.args[0]] == ["chart_metrics", "chart_posts"]
    assert config_db.execute("SELECT active_provider FROM ai_settings WHERE id = 1").fetchone()[0] == "current"


async def test_run_stops_before_provider_if_missing_or_disabled(config_db, monkeypatch):
    """Dừng trước khi gọi provider nếu workflow chưa được bật."""
    load_provider = AsyncMock()
    monkeypatch.setattr(providers, "load_provider", load_provider)

    with pytest.raises(RuntimeError, match="agentic_not_configured"):
        await agentic.run_agentic(REQUEST)

    await agentic.save_agentic_settings(
        "heat", agentic.AgenticSettings(provider_key="agentic-provider", model="film-v1")
    )
    with pytest.raises(RuntimeError, match="agentic_disabled"):
        await agentic.run_agentic(REQUEST)

    load_provider.assert_not_awaited()


async def test_run_stops_before_provider_when_ai_is_switched_off(config_db, monkeypatch):
    """Công tắc 2 (AI chatbot) tắt thì agent dừng trước khi gọi provider."""
    load_provider = AsyncMock()
    monkeypatch.setattr(providers, "load_provider", load_provider)
    monkeypatch.setattr(agentic, "chat_ai_is_enabled", AsyncMock(return_value=False))
    await agentic.save_agentic_settings(
        "heat", agentic.AgenticSettings(enabled=True, provider_key="agentic-provider", model="film-v1")
    )

    with pytest.raises(RuntimeError, match="ai_temporarily_disabled"):
        await agentic.run_agentic(REQUEST)

    load_provider.assert_not_awaited()


async def test_agentic_follows_chat_switch_not_labeling_switch(config_db, monkeypatch):
    """Key "0" chặn agent dù công tắc 1 bật; công tắc 1 tắt không chặn khi công tắc 2 bật."""
    from app.ai import runtime

    load_provider = AsyncMock()
    monkeypatch.setattr(providers, "load_provider", load_provider)
    await agentic.save_agentic_settings(
        "heat", agentic.AgenticSettings(enabled=True, provider_key="agentic-provider", model="film-v1")
    )
    monkeypatch.setattr(runtime, "load_ai_runtime", AsyncMock(return_value={"enabled": True, "prompts": {}}))
    runtime.invalidate_ai_runtime_cache()
    await d1_store.upsert_config_value("ai:chat_enabled", "0")

    with pytest.raises(RuntimeError, match="ai_temporarily_disabled"):
        await agentic.run_agentic(REQUEST)

    load_provider.assert_not_awaited()
    monkeypatch.setattr(runtime, "load_ai_runtime", AsyncMock(return_value={"enabled": False, "prompts": {}}))
    runtime.invalidate_ai_runtime_cache()
    await d1_store.upsert_config_value("ai:chat_enabled", "1")
    load_provider.return_value = None

    with pytest.raises(RuntimeError, match="ai_provider_not_configured"):
        await agentic.run_agentic(REQUEST)
    runtime.invalidate_ai_runtime_cache()


def test_chat_model_for_uses_provider_timeout(monkeypatch):
    """chat_model_for dùng base_url đã chuẩn hoá và cùng timeout với client_for."""
    from app.core.config import settings

    monkeypatch.setattr(settings, "ai_request_timeout_seconds", 123.0)
    client = Mock()
    monkeypatch.setattr(free_llm, "ChatOpenAI", client)
    cfg = providers.ProviderConfig(key="p", base_url="https://x.example/v1/chat/completions", api_key="k", model="m")

    providers.chat_model_for(cfg, "film-v1", 256)

    assert client.call_args.kwargs["base_url"] == "https://x.example/v1"
    assert client.call_args.kwargs["timeout"] == 123.0
    assert client.call_args.kwargs["max_tokens"] == 256
    assert client.call_args.kwargs["model"] == "film-v1"


def test_sum_usage_adds_every_model_turn():
    """Token của mọi lượt model trong một lần chạy được cộng lại để ghi log."""
    messages = [
        AIMessage(content="", usage_metadata={"input_tokens": 100, "output_tokens": 10, "total_tokens": 110}),
        ToolMessage(content="{}", tool_call_id="chart"),
        AIMessage(content="Trả lời", usage_metadata={"input_tokens": 300, "output_tokens": 50, "total_tokens": 350}),
    ]

    usage = agentic._sum_usage(messages)

    assert usage.prompt_tokens == 400
    assert usage.completion_tokens == 60
    assert usage.total_tokens == 460

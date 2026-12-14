"""Kiểm tra route /assistant/mcp-agent: truyền tool MCP cho agent và đổi lỗi sang mã lỗi chung, không gọi mạng."""

from __future__ import annotations

from contextlib import asynccontextmanager
from unittest.mock import AsyncMock

from fastapi import FastAPI
from fastapi.testclient import TestClient

from app.api.routes.ai import assistant
from app.api.routes.ai.assistant import router as assistant_router
from app.core.auth import ApiKeyMiddleware
from app.core.errors import register_exception_handlers

AUTH = {
    "X-API-Key": "secret-key",
}


def _make_client() -> TestClient:
    """Dựng ứng dụng FastAPI tối thiểu có ApiKeyMiddleware và bộ xử lý lỗi chuẩn."""
    app = FastAPI()
    app.add_middleware(ApiKeyMiddleware, api_key="secret-key")
    register_exception_handlers(app)
    app.include_router(assistant_router)

    return TestClient(app, raise_server_exceptions=False)


def _fake_tools(monkeypatch, tools: list, *, open_error: Exception | None = None) -> dict:
    """Thay cinemark_tools bằng bản giả; trả dict ghi lại phiên đã mở/đóng chưa."""
    state = {
        "opened": False,
        "closed": False,
    }

    @asynccontextmanager
    async def fake_cinemark_tools():
        if open_error is not None:
            raise open_error
        state["opened"] = True
        try:
            yield tools
        finally:
            state["closed"] = True

    monkeypatch.setattr(assistant, "cinemark_tools", fake_cinemark_tools)

    return state


def test_mcp_agent_requires_api_key(monkeypatch):
    _fake_tools(monkeypatch, [])
    res = _make_client().post("/assistant/mcp-agent", json={"question": "Phim nào đang hot?"})

    assert res.status_code == 401


def test_mcp_agent_rejects_unknown_fields(monkeypatch):
    _fake_tools(monkeypatch, [])
    res = _make_client().post(
        "/assistant/mcp-agent",
        headers=AUTH,
        json={
            "question": "Phim nào đang hot?",
            "evidence": {"social_metrics": []},
        },
    )

    assert res.status_code == 422


def test_mcp_agent_passes_tools_by_keyword_while_session_is_open(monkeypatch):
    tools = ["tool-a", "tool-b"]
    state = _fake_tools(monkeypatch, tools)
    seen = {}

    async def fake_run_agentic(request, *, tools):
        seen["question"] = request.question
        seen["tools"] = tools
        seen["closed_during_run"] = state["closed"]

        return {
            "answer": "Bò Sữa Bay",
            "model": "agent-model",
        }

    monkeypatch.setattr(assistant, "run_agentic", fake_run_agentic)
    res = _make_client().post("/assistant/mcp-agent", headers=AUTH, json={"question": "Phim nào đang hot?"})

    assert res.status_code == 200
    assert res.json() == {"answer": "Bò Sữa Bay", "model": "agent-model"}
    assert seen["question"] == "Phim nào đang hot?"
    assert seen["tools"] == tools
    assert seen["closed_during_run"] is False  # agent chạy lúc phiên MCP còn mở
    assert state["closed"] is True  # xong thì đóng phiên


def test_mcp_agent_maps_switch_off_to_temporarily_unavailable(monkeypatch):
    state = _fake_tools(monkeypatch, [])
    monkeypatch.setattr(assistant, "run_agentic", AsyncMock(side_effect=RuntimeError("ai_temporarily_disabled")))
    res = _make_client().post("/assistant/mcp-agent", headers=AUTH, json={"question": "Phim nào đang hot?"})

    assert res.status_code == 502
    assert res.json()["error_code"] == "ai_temporarily_unavailable"
    assert state["closed"] is True


def test_mcp_agent_maps_missing_provider_to_not_configured(monkeypatch):
    _fake_tools(monkeypatch, [])
    monkeypatch.setattr(assistant, "run_agentic", AsyncMock(side_effect=RuntimeError("agentic_not_configured")))
    res = _make_client().post("/assistant/mcp-agent", headers=AUTH, json={"question": "Phim nào đang hot?"})

    assert res.status_code == 502
    assert res.json()["error_code"] == "ai_not_configured"


def test_mcp_agent_maps_mcp_connection_error(monkeypatch):
    """Worker MCP không chạy (lỗi mạng, không phải RuntimeError) vẫn phải trả 502 có mã lỗi, không phải 500."""
    _fake_tools(monkeypatch, [], open_error=ConnectionError("All connection attempts failed"))
    run = AsyncMock()
    monkeypatch.setattr(assistant, "run_agentic", run)
    res = _make_client().post("/assistant/mcp-agent", headers=AUTH, json={"question": "Phim nào đang hot?"})

    assert res.status_code == 502
    assert res.json()["error_code"] == "ai_temporarily_unavailable"
    run.assert_not_called()


def test_mcp_agent_maps_missing_mcp_config_to_not_configured(monkeypatch):
    """Thiếu CINEMARK_MCP_URL/TOKEN là lỗi cấu hình, không phải AI tạm hỏng."""
    _fake_tools(monkeypatch, [], open_error=RuntimeError("cinemark_mcp_not_configured"))
    res = _make_client().post("/assistant/mcp-agent", headers=AUTH, json={"question": "Phim nào đang hot?"})

    assert res.status_code == 502
    assert res.json()["error_code"] == "ai_not_configured"

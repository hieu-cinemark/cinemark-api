"""Kiểm tra cinemark_tools(): trả mọi tool Worker cung cấp và luôn đóng phiên MCP, không gọi mạng."""

from typing import Self
from unittest.mock import AsyncMock

import pytest
from mcp.types import Tool

from app.clients.mcp import adapter

SCHEMA = {
    "type": "object",
    "properties": {},
}


class FakeMcpClient:
    """Giả client fastmcp: dùng được với `async with` và ghi lại lúc đóng phiên."""

    def __init__(self, names: list[str]) -> None:
        tools = []

        for name in names:
            tools.append(Tool(name=name, inputSchema=SCHEMA))
        self.list_tools = AsyncMock(return_value=tools)
        self.call_tool = AsyncMock()
        self.closed = False

    async def __aenter__(self) -> Self:
        return self

    async def __aexit__(self, *exc_info) -> None:
        self.closed = True


def _use_fake_client(monkeypatch, names: list[str]) -> FakeMcpClient:
    """Thay client thật bằng client giả."""
    fake = FakeMcpClient(names)
    monkeypatch.setattr(adapter, "create_mcp_client", lambda: fake)

    return fake


async def test_returns_every_worker_tool_and_closes_session(monkeypatch):
    fake = _use_fake_client(monkeypatch, ["movie_list", "social_get_pulse"])

    async with adapter.cinemark_tools() as tools:
        names = sorted(tool.name for tool in tools)
        assert fake.closed is False  # phiên còn mở trong lúc agent dùng tool

    assert names == ["movie_list", "social_get_pulse"]
    assert fake.closed is True


async def test_session_is_closed_when_agent_fails(monkeypatch):
    fake = _use_fake_client(monkeypatch, ["movie_list"])

    with pytest.raises(RuntimeError, match="agent_failed"):
        async with adapter.cinemark_tools():
            raise RuntimeError("agent_failed")

    assert fake.closed is True

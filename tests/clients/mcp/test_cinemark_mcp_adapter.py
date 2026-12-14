"""Kiểm tra việc chuyển schema MCP và đọc kết quả tool mà không gọi mạng."""

from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from mcp.types import TextContent, Tool

from app.clients.mcp.adapter import load_cinemark_tools
from app.clients.mcp.connect import normalize_tool_result


@pytest.mark.parametrize(
    ("is_error", "text", "expected"),
    [
        (False, '{"ok":true,"data":{"movies":[]}}', {"ok": True, "data": {"movies": []}, "is_error": False}),
        (True, '{"ok":false,"code":"mcp_scope_missing"}', {"ok": False, "code": "mcp_scope_missing", "is_error": True}),
        (False, '{"ok":false}', {"ok": False, "is_error": False}),
    ],
)
def test_normalize_distinguishes_tool_and_business_errors(is_error, text, expected):
    response = SimpleNamespace(
        structured_content=None, content=[TextContent(type="text", text=text)], is_error=is_error
    )

    assert normalize_tool_result(response) == expected


async def test_adapter_preserves_schema_and_invokes_mcp_tool():
    schema = {"type": "object", "properties": {"query": {"type": "string"}}, "required": ["query"]}
    client = SimpleNamespace(
        list_tools=AsyncMock(return_value=[Tool(name="movie_list", inputSchema=schema)]),
        call_tool=AsyncMock(
            return_value=SimpleNamespace(
                structured_content={"ok": True, "data": {"movies": []}}, content=[], is_error=False
            )
        ),
    )

    (tool,) = await load_cinemark_tools(client)
    assert tool.args_schema == schema
    assert await tool.ainvoke({"query": "Bò Sữa Bay"}) == {"ok": True, "data": {"movies": []}, "is_error": False}
    client.call_tool.assert_awaited_once_with("movie_list", {"query": "Bò Sữa Bay"}, raise_on_error=False)

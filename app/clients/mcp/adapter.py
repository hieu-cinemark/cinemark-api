"""Chuyển tool từ Cinemark MCP sang LangChain."""

from typing import Any

from fastmcp import Client
from langchain_core.tools import StructuredTool

from .connect import call_mcp_tool


def create_tool_handler(client: Client, tool_name: str):
    """Tạo hàm gọi một tool qua phiên MCP hiện tại."""

    async def handler(**kwargs: Any) -> dict[str, Any]:
        return await call_mcp_tool(
            client,
            tool_name,
            kwargs,
        )

    return handler


async def load_cinemark_tools(
    client: Client,
) -> list[StructuredTool]:
    """Tải schema thật từ MCP và gắn vào từng công cụ LangChain."""
    mcp_tools = await client.list_tools()

    return [
        StructuredTool.from_function(
            coroutine=create_tool_handler(client, tool.name),
            name=tool.name,
            description=tool.description or tool.name,
            args_schema=tool.input_schema,
            infer_schema=False,
        )
        for tool in mcp_tools
    ]

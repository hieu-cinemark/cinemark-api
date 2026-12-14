"""Kết nối và gọi công cụ MCP của Cinemark Worker."""

import json
from typing import Any

from fastmcp import Client
from fastmcp.client.transports import StreamableHttpTransport

from app.core.config import settings
from app.core.secrets import read_secret

# Lỗi khi thiếu CINEMARK_MCP_URL hoặc CINEMARK_MCP_TOKEN.
MCP_NOT_CONFIGURED_ERROR = "cinemark_mcp_not_configured"


def create_mcp_client():
    """Tạo client MCP theo cấu hình của ứng dụng."""
    url = settings.cinemark_mcp_url.strip()
    token = read_secret(settings.cinemark_mcp_token)

    if not url or not token:
        raise RuntimeError(MCP_NOT_CONFIGURED_ERROR)

    transport = StreamableHttpTransport(
        url,
        headers={
            "Authorization": f"Bearer {token}",
        },
    )

    return Client(transport)


def normalize_tool_result(tool_response) -> dict[str, Any]:
    """Đưa kết quả MCP về cùng dạng và giữ trạng thái lỗi của tool."""
    payload = tool_response.structured_content

    if payload is None:
        contents = []

        for item in tool_response.content:
            if item.type != "text":
                contents.append(item.model_dump(mode="json"))
                continue

            try:
                contents.append(json.loads(item.text))
            except json.JSONDecodeError:
                contents.append(item.text)

        payload = contents[0] if len(contents) == 1 else contents

    if not isinstance(payload, dict):
        payload = {"data": payload}

    is_error = bool(tool_response.is_error)
    business_error = payload.get("ok") is False

    return {
        **payload,
        "ok": not (is_error or business_error),
        "is_error": is_error,
    }


async def call_mcp_tool(
    client: Client,
    name: str,
    arguments: dict[str, Any] | None = None,
):
    """Gọi tool MCP và chuẩn hóa kết quả trả về."""
    result = await client.call_tool(
        name,
        arguments or {},
        raise_on_error=False,
    )

    return normalize_tool_result(result)

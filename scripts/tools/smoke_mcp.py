"""Kiểm tra thủ công Cinemark MCP, tool, LLM gọi tool và agent (cần dịch vụ thật, không chạy trong pytest).

Ví dụ:
    python -m scripts.tools.smoke_mcp connection [--schema]
    python -m scripts.tools.smoke_mcp tool analytics_get_heat --movie-id ID --from 2026-12-01 --to 2026-12-10
    python -m scripts.tools.smoke_mcp tool movie_list --args '{"query": "tên phim"}'
    python -m scripts.tools.smoke_mcp llm --query "tên phim" [--execute]
    python -m scripts.tools.smoke_mcp agent "câu hỏi phân tích"
"""

from __future__ import annotations

import argparse
import asyncio
import json
from typing import Any

from langchain_core.messages import HumanMessage, SystemMessage
from langchain_core.tools import BaseTool
from langgraph.prebuilt import ToolNode
from langgraph.runtime import Runtime

from app.ai.graphs.agentic import AgenticRequest, run_agentic
from app.ai.graphs.prompts import TOOL_CHOICE_REQUIRED
from app.ai.providers.client import chat_model_for, resolve_active_provider
from app.clients.mcp import cinemark_tools

# Tên tool tìm phim mà bước kiểm tra LLM bắt buộc gọi.
LLM_TOOL_NAME = "movie_list"

# System prompt của bước kiểm tra LLM gọi tool, và mẫu câu hỏi tìm phim.
LLM_SYSTEM_PROMPT = (
    "Bạn là trợ lý Cinemark. "
    "Nhiệm vụ hiện tại là tìm kiếm phim. "
    "Bắt buộc sử dụng công cụ movie_list. "
    "Không được tự tạo movieId. "
    "Không được gọi công cụ khác."
)
LLM_QUESTION_TEMPLATE = "Tìm phim {query} trong danh sách phim mà tôi được quyền truy cập."


def load_tool(tools: list[BaseTool], name: str) -> BaseTool:
    """Tìm tool theo tên trong danh sách đã tải từ MCP."""
    for tool in tools:
        if tool.name == name:
            return tool

    raise RuntimeError(f"Tool not found: {name}")


def build_tool_arguments(args: argparse.Namespace) -> dict[str, Any]:
    """Gộp --args (JSON) với các tham số --movie-id, --from, --to thành đối số gọi tool."""
    arguments: dict[str, Any] = {}

    if args.args:
        arguments = json.loads(args.args)

    if args.movie_id:
        arguments["movieIds"] = [args.movie_id]

    if args.from_date:
        arguments["from"] = args.from_date

    if args.to_date:
        arguments["to"] = args.to_date

    return arguments


async def run_connection(args: argparse.Namespace) -> None:
    """Mở phiên MCP, in danh sách công cụ và (tuỳ chọn) schema sau khi chuyển sang LangChain."""
    async with cinemark_tools() as tools:
        print("[1] MCP CONNECTED")
        print(f"Số công cụ: {len(tools)}")

        for tool in tools:
            print(f"- {tool.name}: {tool.description}")

        if args.schema:
            for tool in tools:
                print(f"Schema {tool.name}: {tool.args}")


async def run_tool(args: argparse.Namespace) -> None:
    """Gọi trực tiếp một tool MCP với đối số cho trước và in kết quả."""
    arguments = build_tool_arguments(args)

    async with cinemark_tools() as tools:
        tool = load_tool(tools, args.name)
        result = await tool.ainvoke(arguments)

    print(result)


async def run_llm(args: argparse.Namespace) -> None:
    """Cho LLM bắt buộc gọi movie_list; với --execute thì chạy tool thật qua ToolNode."""
    async with cinemark_tools() as tools:
        movie_tool = load_tool(tools, LLM_TOOL_NAME)

        cfg, model = await resolve_active_provider()
        llm = chat_model_for(cfg, model, None)
        llm_with_tools = llm.bind_tools([movie_tool], tool_choice=TOOL_CHOICE_REQUIRED)
        messages = [
            SystemMessage(content=LLM_SYSTEM_PROMPT),
            HumanMessage(content=LLM_QUESTION_TEMPLATE.format(query=args.query)),
        ]
        ai_message = await llm_with_tools.ainvoke(messages)

        if not ai_message.tool_calls:
            raise RuntimeError("LLM did not call tool")

        for call in ai_message.tool_calls:
            print("Tool:", call["name"])
            print("Args:", call["args"])

            if call["name"] != LLM_TOOL_NAME:
                raise RuntimeError("LLM called the wrong tool")

        if args.execute:
            tool_node = ToolNode([movie_tool])
            result = await tool_node.ainvoke({"messages": [ai_message]}, runtime=Runtime())

            for message in result["messages"]:
                print(message.content)

    print("[PASS] LLM TOOL CALLING")


async def run_agent(args: argparse.Namespace) -> None:
    """Chạy agent với các tool MCP mà token được cấp quyền và in câu trả lời."""
    async with cinemark_tools() as tools:
        result = await run_agentic(AgenticRequest(question=args.question), tools=tools)

    print(json.dumps(result, ensure_ascii=False))


def build_parser() -> argparse.ArgumentParser:
    """Tạo bộ phân tích dòng lệnh với các lệnh con connection, tool, llm, agent."""
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    subparsers = parser.add_subparsers(dest="command", required=True)

    connection = subparsers.add_parser("connection", help="Kiểm tra kết nối và liệt kê công cụ")
    connection.add_argument("--schema", action="store_true", help="In thêm schema từng công cụ")
    connection.set_defaults(handler=run_connection)

    tool = subparsers.add_parser("tool", help="Gọi trực tiếp một công cụ MCP")
    tool.add_argument("name")
    tool.add_argument("--args", help="Đối số dạng JSON")
    tool.add_argument("--movie-id", help="Thêm movieIds=[ID] vào đối số")
    tool.add_argument("--from", dest="from_date", help="Ngày bắt đầu (YYYY-MM-DD)")
    tool.add_argument("--to", dest="to_date", help="Ngày kết thúc (YYYY-MM-DD)")
    tool.set_defaults(handler=run_tool)

    llm = subparsers.add_parser("llm", help="Kiểm tra LLM gọi tool movie_list")
    llm.add_argument("--query", required=True, help="Tên phim cần tìm")
    llm.add_argument("--execute", action="store_true", help="Chạy tool thật sau khi LLM yêu cầu")
    llm.set_defaults(handler=run_llm)

    agent = subparsers.add_parser("agent", help="Chạy agent với các công cụ chỉ đọc")
    agent.add_argument("question")
    agent.set_defaults(handler=run_agent)

    return parser


def main() -> None:
    """Đọc dòng lệnh, chạy lệnh con và báo lỗi cấu hình gọn gàng."""
    parser = build_parser()
    args = parser.parse_args()

    try:
        asyncio.run(args.handler(args))
    except RuntimeError as exc:
        parser.exit(1, f"{exc}\n")


if __name__ == "__main__":
    main()

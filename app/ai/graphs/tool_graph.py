from langgraph.graph import START, MessagesState, StateGraph
from langgraph.prebuilt import ToolNode, tools_condition

from app.ai.graphs.nodes import create_assistant_node


def build_tool_graph(llm, tools, *, prompt: str | None = None, instructions: str = "", require_tool: bool = False):
    """Tạo luồng trợ lý gọi công cụ và tổng hợp kết quả."""

    builder = StateGraph(MessagesState)

    builder.add_node(
        "assistant",
        create_assistant_node(llm, tools, prompt=prompt, instructions=instructions, require_tool=require_tool),
    )

    builder.add_node(
        "tools",
        ToolNode(tools),
    )

    builder.add_edge(
        START,
        "assistant",
    )

    builder.add_conditional_edges(
        "assistant",
        tools_condition,
    )

    builder.add_edge(
        "tools",
        "assistant",
    )

    return builder.compile()

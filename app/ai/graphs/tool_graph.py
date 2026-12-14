from langgraph.graph import START, MessagesState, StateGraph
from langgraph.prebuilt import ToolNode, tools_condition

from app.ai.graphs.nodes import create_assistant_node

# Tên các node trong đồ thị.
ASSISTANT_NODE = "assistant"
TOOLS_NODE = "tools"


def build_tool_graph(llm, tools, *, prompt: str | None = None, instructions: str = "", require_tool: bool = False):
    """Tạo luồng trợ lý gọi công cụ và tổng hợp kết quả."""

    builder = StateGraph(MessagesState)

    builder.add_node(
        ASSISTANT_NODE,
        create_assistant_node(llm, tools, prompt=prompt, instructions=instructions, require_tool=require_tool),
    )

    builder.add_node(
        TOOLS_NODE,
        ToolNode(tools),
    )

    builder.add_edge(
        START,
        ASSISTANT_NODE,
    )

    builder.add_conditional_edges(
        ASSISTANT_NODE,
        tools_condition,
    )

    builder.add_edge(
        TOOLS_NODE,
        ASSISTANT_NODE,
    )

    return builder.compile()

from langchain_core.messages import HumanMessage, SystemMessage
from langgraph.graph import MessagesState

from app.ai.graphs.prompts import SYSTEM_PROMPT, TOOL_CHOICE_REQUIRED


def create_assistant_node(llm, tools, *, prompt: str | None = None, instructions: str = "", require_tool: bool = False):
    """Gắn các công cụ được cấp vào node trợ lý."""

    llm_with_tools = llm.bind_tools(tools) if tools else llm
    first_model = llm.bind_tools(tools, tool_choice=TOOL_CHOICE_REQUIRED) if require_tool else llm_with_tools
    system_prompt = "\n\n".join(part for part in (SYSTEM_PROMPT, prompt, instructions) if part)

    async def assistant(state: MessagesState):
        """Gọi trợ lý với system prompt và lịch sử hiện tại."""

        history = state["messages"]
        model = first_model if isinstance(history[-1], HumanMessage) else llm_with_tools
        response = await model.ainvoke([SystemMessage(content=system_prompt), *history])

        return {"messages": [response]}

    return assistant

"""Chạy workflow Agentic bằng cấu hình riêng trong config DB."""

import json
from typing import Annotated, Any, Literal

from langchain_core.messages import AIMessage, HumanMessage, ToolMessage
from langchain_core.tools import BaseTool, StructuredTool
from langchain_openai import ChatOpenAI
from pydantic import BaseModel, ConfigDict, Field, StringConstraints

from app.ai.graphs.tool_graph import build_tool_graph
from app.ai.language import AnswerLang, with_answer_language
from app.ai.providers.client import resolve_active_provider
from app.ai.tasks.assistant_chat import strip_thinking
from app.schemas.assistant import AssistantChatTurn
from app.services.accounts.config_db import d1_store

AgenticWorkflow = Literal["heat"]
NonEmptyString = Annotated[str, StringConstraints(strip_whitespace=True, min_length=1)]


class AgenticSettings(BaseModel):
    """Chọn nhà cung cấp, model và giới hạn đầu ra của một workflow."""

    model_config = ConfigDict(extra="forbid")

    enabled: bool = False
    provider_key: NonEmptyString
    model: NonEmptyString
    prompt: NonEmptyString | None = None
    max_output_tokens: int = Field(default=2000, gt=0)


class AgenticRequest(BaseModel):
    """Yêu cầu bằng ngôn ngữ tự nhiên cho trợ lý phân tích."""

    model_config = ConfigDict(extra="forbid")

    question: NonEmptyString = Field(max_length=12000)


EvidenceName = Literal["social_metrics", "social_posts_and_comments", "chart_metrics", "chart_posts"]
EVIDENCE_DESCRIPTIONS: dict[EvidenceName, str] = {
    "social_metrics": "Đọc số liệu phim, sức nóng, nền tảng, xu hướng và cảm xúc so với kỳ trước.",
    "social_posts_and_comments": "Đọc bài viết và bình luận nổi bật làm dẫn chứng cho từng phim.",
    "chart_metrics": "Đọc định nghĩa chỉ số, bộ lọc, tổng số và các đỉnh của biểu đồ đang mở.",
    "chart_posts": "Đọc bài viết nổi bật giải thích nguồn đóng góp vào chỉ số đang mở.",
}


class DashboardAgentRequest(AgenticRequest):
    """Yêu cầu nội bộ kèm số liệu mà Worker đã kiểm quyền truy cập."""

    instructions: NonEmptyString = Field(max_length=12000)
    evidence: dict[EvidenceName, Any] = Field(min_length=1, max_length=4)
    history: list[AssistantChatTurn] = Field(default_factory=list, max_length=12)
    # Ngôn ngữ câu trả lời ("vi" mặc định); chỉ dẫn được nối vào câu hỏi gửi model.
    lang: AnswerLang = "vi"


def _evidence_tool(name: EvidenceName, data: Any) -> StructuredTool:
    """Đóng gói một nhóm số liệu thành công cụ chỉ đọc và không nhận tham số."""

    async def read() -> str:
        """Trả về số liệu trong phạm vi Worker đã cấp."""
        return json.dumps(data, ensure_ascii=False, separators=(",", ":"))

    return StructuredTool.from_function(coroutine=read, name=name, description=EVIDENCE_DESCRIPTIONS[name])


async def get_agentic_settings(workflow: AgenticWorkflow) -> AgenticSettings | None:
    """Đọc cấu hình mới nhất để áp dụng từ lượt chạy kế tiếp."""
    value = await d1_store.get_config_value(f"agentic:{workflow}")
    return AgenticSettings.model_validate_json(value) if value is not None else None


async def save_agentic_settings(workflow: AgenticWorkflow, config: AgenticSettings) -> None:
    """Lưu cấu hình workflow để backend quản trị có thể cập nhật lúc chạy."""
    await d1_store.upsert_config_value(f"agentic:{workflow}", config.model_dump_json())


async def run_agentic(request: AgenticRequest, *, tools: list[BaseTool] | None = None) -> dict[str, str]:
    """Chạy trợ lý với cấu hình riêng và bộ công cụ phù hợp với nguồn yêu cầu."""
    config = await get_agentic_settings("heat")

    if config is None:
        raise RuntimeError("agentic_not_configured")
    if not config.enabled:
        raise RuntimeError("agentic_disabled")
    provider, model = await resolve_active_provider(provider=config.provider_key, model=config.model)
    llm = ChatOpenAI(
        base_url=provider.openai_base_url,
        api_key=provider.api_key,
        model=model,
        max_tokens=config.max_output_tokens,
        timeout=60.0,
        max_retries=2,
    )

    async def answer(
        tools: list[BaseTool], *, instructions: str = "", require_evidence: bool = False
    ) -> dict[str, str]:
        """Chạy vòng chọn công cụ và lấy câu trả lời cuối."""
        graph = build_tool_graph(
            llm, tools, prompt=config.prompt, instructions=instructions, require_tool=require_evidence
        )
        history: list[AIMessage | HumanMessage] = []
        if isinstance(request, DashboardAgentRequest):
            for turn in request.history:
                history.extend([HumanMessage(content=turn.question), AIMessage(content=turn.answer)])
        question = request.question
        if isinstance(request, DashboardAgentRequest):
            question = with_answer_language(question, request.lang)
        state = await graph.ainvoke(
            {"messages": [*history, HumanMessage(content=question)]},
            config={"recursion_limit": 9},
        )
        messages = state["messages"]
        response = messages[-1]
        if require_evidence and not any(
            isinstance(message, ToolMessage) and message.status == "success" for message in messages
        ):
            raise RuntimeError("agentic_evidence_not_used")
        visible = strip_thinking(response.text).strip() if isinstance(response, AIMessage) else ""
        if not visible:
            raise RuntimeError("agentic_empty_answer")
        return {"answer": visible, "model": model}

    if isinstance(request, DashboardAgentRequest):
        return await answer(
            [_evidence_tool(name, data) for name, data in request.evidence.items()],
            instructions=request.instructions,
            require_evidence=True,
        )

    return await answer(tools or [])

"""Chạy workflow Agentic bằng cấu hình riêng trong config DB."""

import json
import time
from typing import Annotated, Any, Literal

from langchain_core.messages import AIMessage, HumanMessage, ToolMessage
from langchain_core.tools import BaseTool, StructuredTool
from pydantic import BaseModel, ConfigDict, Field, StringConstraints

from app.ai.graphs.tool_graph import build_tool_graph
from app.ai.language import AnswerLang, with_answer_language
from app.ai.providers.client import AIResponse, AIUsage, provider_slot, resolve_active_provider
from app.ai.runtime import load_ai_runtime
from app.ai.tasks.assistant_chat import strip_thinking
from app.clients.connectors.free_llm import build_chat_model
from app.core.logging import get_logger
from app.schemas.assistant import AssistantChatTurn
from app.services.accounts.config_db import d1_store

logger = get_logger(__name__)
AGENTIC_TASK = "agentic_heat"

AgenticWorkflow = Literal["heat"]

# Workflow dùng cho trợ lý agent (khoá cấu hình `agentic:<workflow>` trong config DB).
AGENTIC_WORKFLOW: AgenticWorkflow = "heat"

# Số token đầu ra mặc định, độ dài tối đa của câu hỏi/chỉ dẫn, số lượt hội thoại cũ và số nhóm số liệu tối đa.
DEFAULT_MAX_OUTPUT_TOKENS = 2000
MAX_QUESTION_LENGTH = 12000
MAX_HISTORY_TURNS = 12
MAX_EVIDENCE_ITEMS = 4

# Giới hạn số bước của đồ thị (gọi tool rồi trả lời) trong một lượt chạy.
AGENT_RECURSION_LIMIT = 9

# Mã lỗi (tiếng Anh) của luồng agent.
ERROR_NOT_CONFIGURED = "agentic_not_configured"
ERROR_DISABLED = "agentic_disabled"
ERROR_EVIDENCE_NOT_USED = "agentic_evidence_not_used"
ERROR_EMPTY_ANSWER = "agentic_empty_answer"
NonEmptyString = Annotated[str, StringConstraints(strip_whitespace=True, min_length=1)]


class AgenticSettings(BaseModel):
    """Chọn nhà cung cấp, model và giới hạn đầu ra của một workflow."""

    model_config = ConfigDict(extra="forbid")

    enabled: bool = False
    provider_key: NonEmptyString
    model: NonEmptyString
    prompt: NonEmptyString | None = None
    max_output_tokens: int = Field(default=DEFAULT_MAX_OUTPUT_TOKENS, gt=0)


class AgenticRequest(BaseModel):
    """Yêu cầu bằng ngôn ngữ tự nhiên cho trợ lý phân tích."""

    model_config = ConfigDict(extra="forbid")

    question: NonEmptyString = Field(max_length=MAX_QUESTION_LENGTH)


EvidenceName = Literal["social_metrics", "social_posts_and_comments", "chart_metrics", "chart_posts"]
EVIDENCE_DESCRIPTIONS: dict[EvidenceName, str] = {
    "social_metrics": "Đọc số liệu phim, sức nóng, nền tảng, xu hướng và cảm xúc so với kỳ trước.",
    "social_posts_and_comments": "Đọc bài viết và bình luận nổi bật làm dẫn chứng cho từng phim.",
    "chart_metrics": "Đọc định nghĩa chỉ số, bộ lọc, tổng số và các đỉnh của biểu đồ đang mở.",
    "chart_posts": "Đọc bài viết nổi bật giải thích nguồn đóng góp vào chỉ số đang mở.",
}


class DashboardAgentRequest(AgenticRequest):
    """Yêu cầu nội bộ kèm số liệu mà Worker đã kiểm quyền truy cập."""

    instructions: NonEmptyString = Field(max_length=MAX_QUESTION_LENGTH)
    evidence: dict[EvidenceName, Any] = Field(min_length=1, max_length=MAX_EVIDENCE_ITEMS)
    history: list[AssistantChatTurn] = Field(default_factory=list, max_length=MAX_HISTORY_TURNS)
    # Ngôn ngữ câu trả lời ("vi" mặc định); chỉ dẫn được nối vào câu hỏi gửi model.
    lang: AnswerLang = "vi"


def _evidence_tool(name: EvidenceName, data: Any) -> StructuredTool:
    """Đóng gói một nhóm số liệu thành công cụ chỉ đọc và không nhận tham số."""

    async def read() -> str:
        """Trả về số liệu trong phạm vi Worker đã cấp."""
        return json.dumps(data, ensure_ascii=False, separators=(",", ":"))

    return StructuredTool.from_function(coroutine=read, name=name, description=EVIDENCE_DESCRIPTIONS[name])


def _sum_usage(messages: list[Any]) -> AIUsage:
    """Cộng token của mọi lượt model trong một lần chạy đồ thị (mỗi AIMessage mang usage_metadata của lượt đó)."""
    prompt_tokens = 0
    completion_tokens = 0
    total_tokens = 0
    for message in messages:
        if not isinstance(message, AIMessage):
            continue
        usage = message.usage_metadata
        if not usage:
            continue
        prompt_tokens += usage.get("input_tokens", 0)
        completion_tokens += usage.get("output_tokens", 0)
        total_tokens += usage.get("total_tokens", 0)
    return AIUsage(prompt_tokens=prompt_tokens, completion_tokens=completion_tokens, total_tokens=total_tokens)


def _log_agent_call(provider_key: str, model: str, messages: list[Any], content: str, latency_ms: int) -> None:
    """Ghi log ai_call_finished cùng định dạng với call_ai để thống kê token gom chung với các tác vụ AI khác."""
    result = AIResponse(
        ok=bool(content),
        provider=provider_key,
        task=AGENTIC_TASK,
        model=model,
        content=content,
        usage=_sum_usage(messages),
        latency_ms=latency_ms,
    )
    logger.info("ai_call_finished", **result.as_log_fields())


async def get_agentic_settings(workflow: AgenticWorkflow) -> AgenticSettings | None:
    """Đọc cấu hình mới nhất để áp dụng từ lượt chạy kế tiếp."""
    value = await d1_store.get_config_value(f"agentic:{workflow}")
    return AgenticSettings.model_validate_json(value) if value is not None else None


async def save_agentic_settings(workflow: AgenticWorkflow, config: AgenticSettings) -> None:
    """Lưu cấu hình workflow để backend quản trị có thể cập nhật lúc chạy."""
    await d1_store.upsert_config_value(f"agentic:{workflow}", config.model_dump_json())


async def run_agentic(request: AgenticRequest, *, tools: list[BaseTool] | None = None) -> dict[str, str]:
    """Chạy trợ lý với cấu hình riêng và bộ công cụ phù hợp với nguồn yêu cầu."""
    config = await get_agentic_settings(AGENTIC_WORKFLOW)

    if config is None:
        raise RuntimeError(ERROR_NOT_CONFIGURED)
    if not config.enabled:
        raise RuntimeError(ERROR_DISABLED)
    # Công tắc AI chung (Admin › AI): tắt hoặc hết hạn mức thì agent cũng dừng như mọi tác vụ AI khác.
    runtime = await load_ai_runtime()
    if not runtime["enabled"]:
        raise RuntimeError("ai_temporarily_disabled")
    provider, model = await resolve_active_provider(provider=config.provider_key, model=config.model)
    llm = build_chat_model(
        base_url=provider.openai_base_url,
        api_key=provider.api_key,
        model=model,
        max_tokens=config.max_output_tokens,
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
        started = time.perf_counter()
        # Dùng chung giới hạn số lời gọi đồng thời của nhà cung cấp với call_ai.
        async with provider_slot(provider.key):
            state = await graph.ainvoke(
                {"messages": [*history, HumanMessage(content=question)]},
                config={"recursion_limit": AGENT_RECURSION_LIMIT},
            )
        latency_ms = int((time.perf_counter() - started) * 1000)
        messages = state["messages"]
        response = messages[-1]
        final_text = response.text if isinstance(response, AIMessage) else ""
        _log_agent_call(provider.key, model, messages, final_text, latency_ms)
        if require_evidence and not any(
            isinstance(message, ToolMessage) and message.status == "success" for message in messages
        ):
            raise RuntimeError(ERROR_EVIDENCE_NOT_USED)
        visible = strip_thinking(response.text).strip() if isinstance(response, AIMessage) else ""
        if not visible:
            raise RuntimeError(ERROR_EMPTY_ANSWER)
        return {"answer": visible, "model": model}

    if isinstance(request, DashboardAgentRequest):
        return await answer(
            [_evidence_tool(name, data) for name, data in request.evidence.items()],
            instructions=request.instructions,
            require_evidence=True,
        )

    return await answer(tools or [])

"""Endpoint `POST /assistant/chat` phục vụ Trợ lý chat hỏi chung cho Worker cinemark."""

from __future__ import annotations

import json
from collections.abc import AsyncIterator
from typing import Any, NoReturn

from fastapi import APIRouter
from fastapi.responses import StreamingResponse

from app.ai.graphs.agentic import AgenticRequest, DashboardAgentRequest, run_agentic
from app.ai.tasks.assistant_chat import ask_assistant_chat, open_assistant_stream
from app.clients.mcp import cinemark_tools
from app.clients.mcp.connect import MCP_NOT_CONFIGURED_ERROR
from app.core.error_messages import translate_error
from app.core.errors import UpstreamError, ValidationError
from app.core.logging import get_logger
from app.schemas.assistant import AssistantChatRequest

logger = get_logger(__name__)
router = APIRouter(prefix="/assistant", tags=["assistant"])


def _format_sse(event: str, payload: dict[str, Any]) -> str:
    """Đóng gói một khung sự kiện Server-Sent Events.

    Args:
        event: Sự kiện cần xử lý.
        payload: Dữ liệu được chuyển cho thao tác.
    """

    return f"event: {event}\ndata: {json.dumps(payload, ensure_ascii=False)}\n\n"


def _is_not_configured_error(exc: BaseException) -> bool:
    """Kiểm tra lỗi RuntimeError có phải do chưa cấu hình provider hoặc thiếu model không.

    Args:
        exc: Ngoại lệ bắt được.

    Returns:
        `True` khi điều kiện được thoả mãn, `False` trong trường hợp còn lại.
    """

    if not isinstance(exc, RuntimeError):
        return False
    text = str(exc)

    return text in {
        "ai_provider_not_configured",
        "agentic_not_configured",
        MCP_NOT_CONFIGURED_ERROR,
    } or text.startswith("ai_provider_model_not_configured:")


def _raise_upstream_ai_error(exc: Exception) -> NoReturn:
    """Chuyển lỗi từ tầng AI runtime/provider thành UpstreamError có mã lỗi song ngữ.

    Args:
        exc: Ngoại lệ bắt được.
    """

    if _is_not_configured_error(exc):
        raise UpstreamError("No active AI provider is configured", error_code="ai_not_configured") from exc
    raise UpstreamError(
        "AI is temporarily unavailable, please try again later",
        error_code="ai_temporarily_unavailable",
    ) from exc


@router.post("/agent")
async def dashboard_agent_route(body: DashboardAgentRequest) -> dict[str, str]:
    """Chạy agent với số liệu mà Worker đã kiểm quyền và gửi kèm.

    Args:
        body: Nội dung yêu cầu.
    """
    try:
        return await run_agentic(body)
    except Exception as exc:  # noqa: BLE001 - Giữ mã lỗi HTTP dùng chung cho Worker.
        logger.warning("dashboard_agent_failed", error_type=type(exc).__name__)
        _raise_upstream_ai_error(exc)


@router.post("/mcp-agent")
async def mcp_agent(body: AgenticRequest) -> dict[str, str]:
    """Trợ lý dùng tool thật của Cinemark qua MCP.

    Args:
        body: Nội dung yêu cầu.
    """
    try:
        async with cinemark_tools() as tools:
            return await run_agentic(body, tools=tools)
    except Exception as exc:  # noqa: BLE001 - lỗi mạng tới Worker MCP cũng trả mã lỗi chung, không thành 500.
        logger.warning("mcp_agent_failed", error_type=type(exc).__name__)
        _raise_upstream_ai_error(exc)


@router.post("/chat", response_model=None)
async def assistant_chat_route(body: AssistantChatRequest) -> dict[str, str] | StreamingResponse:
    """Trả lời câu hỏi chung của Trợ lý Cinemark ở dạng JSON hoặc SSE stream (`stream=true`).

    Args:
        body: Nội dung yêu cầu.
    """
    question = body.question.strip()

    if not question:
        raise ValidationError("A question is required", error_code="assistant_question_required")

    turns = [{"question": turn.question, "answer": turn.answer} for turn in body.history]

    if not body.stream:
        try:
            return await ask_assistant_chat(question, turns, body.lang)
        except Exception as exc:  # noqa: BLE001 - bọc mọi lỗi provider/runtime thành UpstreamError song ngữ
            _raise_upstream_ai_error(exc)

    try:
        model_name, events = await open_assistant_stream(question, turns, body.lang)
    except Exception as exc:  # noqa: BLE001 - bọc mọi lỗi provider/runtime thành UpstreamError song ngữ
        _raise_upstream_ai_error(exc)

    async def sse_stream() -> AsyncIterator[str]:
        """Chuyển sự kiện từ nhà cung cấp thành luồng SSE theo hợp đồng của Worker."""

        try:
            async for kind, text in events:
                if kind in ("delta", "replace"):
                    yield _format_sse(kind, {"t": text})
                elif kind == "done":
                    yield _format_sse("done", {"answer": text, "model": model_name})
        except Exception as exc:  # noqa: BLE001 - lỗi giữa luồng SSE phải gửi khung event: error thay vì đứt kết nối thô
            logger.warning("assistant_stream_failed", error=exc)
            yield _format_sse(
                "error",
                {
                    "error": "AI is temporarily unavailable, please try again later",
                    "code": "upstream_error",
                    "error_code": "ai_temporarily_unavailable",
                    "message_vi": translate_error("ai_temporarily_unavailable", None, "vi"),
                    "message": translate_error("ai_temporarily_unavailable", None, body.lang),
                },
            )

    return StreamingResponse(
        sse_stream(),
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache, no-transform",
            "X-Accel-Buffering": "no",
        },
    )

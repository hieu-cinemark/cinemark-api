"""Cây lỗi tuỳ chỉnh dùng cho cả app + các handler FastAPI biến chúng thành một dạng
JSON phẳng thống nhất với Worker cinemark:
{"error": "<message tiếng Anh>", "code": "...", "error_code": "...", "message_vi": "...", "message": "...",
"request_id": "..."}.
`code` là mã thô theo lớp lỗi (dashboard đọc, tập đóng); `error_code` là mã cụ thể trong app/core/error_messages.py,
`message_vi` là câu tiếng Việt của mã đó, `message` là câu theo ngôn ngữ người dùng (header Accept-Language: "en..." thì
tiếng Anh, còn lại tiếng Việt). `error` và `message_vi` giữ nguyên cho client cũ.

Raise các lỗi này từ bất cứ đâu trong app/services, app/api/routes, v.v. thay cho
HTTPException của FastAPI - một hàm service raise NotFoundError không cần biết nó
đang được gọi từ một route HTTP (một Kafka consumer gọi cùng service đó về sau không
có status_code nào để trả, nhưng vẫn bắt được AppError và log err.code)."""

from __future__ import annotations

from typing import Any

import structlog
from fastapi import FastAPI, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse

from app.core.error_messages import pick_locale, translate_error
from app.core.logging import get_logger

logger = get_logger(__name__)


class AppError(Exception):
    """Lớp cơ sở cho mọi lỗi có tên, đã lường trước trong app này. Exception bất ngờ (bug,
    lỗi của thư viện bên thứ ba) KHÔNG phải AppError - chúng được handler bắt-tất-cả bên
    dưới xử lý riêng và luôn trả về một lỗi 500 chung chung, không bao giờ để lộ chi
    tiết bên trong cho client."""

    status_code = 500
    code = "internal_error"

    def __init__(
        self, message: str | None = None, *, error_code: str | None = None, params: dict[str, Any] | None = None
    ):
        """message là câu tiếng Anh (trường `error` của body). error_code là mã cụ thể trong ERROR_CATALOG
        (mặc định lấy `code` của lớp); params là giá trị chèn vào câu `{tên}` của danh mục."""
        self.message = message or self.__class__.__doc__ or self.code
        self.error_code = error_code or self.code
        self.params = params
        super().__init__(self.message)


class NotFoundError(AppError):
    """Tài nguyên được yêu cầu không tồn tại."""

    status_code = 404
    code = "not_found"


class ValidationError(AppError):
    """Request đúng định dạng nhưng vi phạm một quy tắc nghiệp vụ (khác với lỗi 422 của
    chính FastAPI/Pydantic cho body request sai định dạng)."""

    status_code = 400
    code = "validation_error"


class NoSavedSessionError(ValidationError):
    """Tài khoản này không có storage_state trong Redis và cũng không có trường cookie nào
    để dùng lại."""

    code = "no_saved_session"


class UnprocessableError(AppError):
    """Tham số request hợp lệ về kiểu nhưng tổ hợp giá trị bị từ chối (HTTP 422)."""

    status_code = 422
    code = "request_invalid"


class ConflictError(AppError):
    """Request xung đột với trạng thái hiện có (ví dụ key bị trùng)."""

    status_code = 409
    code = "conflict"


class CookieRefusedError(ValidationError):
    """Cookie không qua kiểm tra lúc nhập. message là các mã lỗi cách nhau bằng dấu phẩy, dashboard dịch từng mã."""

    code = "cookie_refused"


class UpstreamError(AppError):
    """Một phụ thuộc mà app này dựa vào (Kafka, database, một API bên ngoài) bị lỗi hoặc
    không truy cập được."""

    status_code = 502
    code = "upstream_error"


def _error_response(
    status_code: int,
    code: str,
    message: str,
    error_code: str | None = None,
    params: dict[str, Any] | None = None,
    locale: str = "vi",
) -> JSONResponse:
    # Bắt buộc theo đặc tả OAuth2 (và Swagger UI / mọi OAuth2 client đúng chuẩn đều chờ
    # nó) khi trả 401 - thiếu nó thì client không biết phải thử lại với kiểu xác thực nào.
    headers = {"WWW-Authenticate": "Bearer"} if status_code == 401 else None
    content: dict[str, Any] = {"error": message, "code": code}
    specific_code = error_code or code
    content["error_code"] = specific_code
    message_vi = translate_error(specific_code, params, "vi")

    if message_vi is not None:
        content["message_vi"] = message_vi
    localized = translate_error(specific_code, params, locale)
    # Mã không có trong danh mục thì dùng câu tiếng Anh của nơi raise, để `message` luôn có giá trị.
    content["message"] = localized if localized is not None else message

    if params:
        content["params"] = params
    request_id = structlog.contextvars.get_contextvars().get("request_id")

    if isinstance(request_id, str):
        content["request_id"] = request_id

    return JSONResponse(status_code=status_code, content=content, headers=headers)


def register_exception_handlers(app: FastAPI) -> None:
    """Đăng ký `exception_handlers`."""

    @app.exception_handler(AppError)
    async def handle_app_error(request: Request, exc: AppError) -> JSONResponse:
        """Xử lý `app_error`.

        Args:
            request: Yêu cầu cần xử lý.
            exc: Ngoại lệ bắt được.
        """
        logger.warning(
            "app_error",
            error=translate_error(exc.error_code, exc.params) or exc,
            error_type=type(exc).__name__,
            error_code=exc.code,
            path=request.url.path,
        )

        locale = pick_locale(request.headers.get("accept-language"))

        return _error_response(exc.status_code, exc.code, exc.message, exc.error_code, exc.params, locale)

    @app.exception_handler(RequestValidationError)
    async def handle_request_validation_error(request: Request, exc: RequestValidationError) -> JSONResponse:
        # Body sai định dạng: gom "<trường>: <lý do>" của Pydantic vào một câu tiếng Anh, giữ status 422.
        """Xử lý `request_validation_error`.

        Args:
            request: Yêu cầu cần xử lý.
            exc: Ngoại lệ bắt được.
        """
        problems = [
            f"{'.'.join(str(part) for part in err['loc'] if part != 'body') or 'body'}: {err['msg']}"
            for err in exc.errors()[:5]
        ]
        message = "Invalid request: " + "; ".join(problems)
        logger.info("request_validation_failed", path=request.url.path, error=exc)

        locale = pick_locale(request.headers.get("accept-language"))

        return _error_response(422, "request_invalid", message, locale=locale)

    @app.exception_handler(Exception)
    async def handle_unexpected_error(request: Request, exc: Exception) -> JSONResponse:
        """Xử lý `unexpected_error`.

        Args:
            request: Yêu cầu cần xử lý.
            exc: Ngoại lệ bắt được.
        """
        logger.error("unhandled_error", error=exc, error_code="internal_error", path=request.url.path, exc_info=exc)

        locale = pick_locale(request.headers.get("accept-language"))

        return _error_response(500, "internal_error", "Something went wrong.", locale=locale)

"""Xác thực bằng một khoá dùng chung cho toàn bộ API (header X-API-Key, hoặc query
?api_key= cho WebSocket - trình duyệt không gửi được header tuỳ chỉnh khi mở
WebSocket).

Phải đặt API_AUTH_KEY trong .env. Để trống thì API từ chối khởi động (xem ensure_auth_configured), trừ khi đặt tường minh
ALLOW_NO_API_AUTH=true (chỉ cho máy dev). Trước khi có lớp này API hoàn toàn công khai, kể cả
/settings/accounts - nơi từng trả nguyên mật khẩu/2FA/cookie cho bất kỳ ai gọi tới.

WebSocket nhận khoá theo thứ tự: header X-API-Key, subprotocol "x-api-key.<khoá>" (Sec-WebSocket-Protocol, không lọt vào log
truy cập), rồi query ?api_key= (cách cũ - URL có thể bị ghi vào log).

ASGI thuần chứ không phải BaseHTTPMiddleware, để chặn được cả WebSocket.
"""

from __future__ import annotations

import hmac
from urllib.parse import parse_qs

from starlette.responses import JSONResponse
from starlette.types import ASGIApp, Receive, Scope, Send

from app.core.error_messages import pick_locale, translate_error

API_KEY_HEADER = b"x-api-key"
API_KEY_QUERY = "api_key"
API_KEY_SUBPROTOCOL_PREFIX = "x-api-key."

# /auth/check tự kiểm tra khoá (xem routes/auth.py) để dashboard biết API có bật auth
# hay không trước khi đăng nhập.
PUBLIC_PATHS = frozenset({"/health", "/auth/check", "/docs", "/redoc", "/openapi.json"})


def ensure_auth_configured(api_key: str | None, allow_no_auth: bool) -> None:
    """Từ chối khởi động khi chưa đặt API_AUTH_KEY mà cũng không cho phép tường minh chạy không xác thực.

    Raises:
        RuntimeError: API_AUTH_KEY trống và ALLOW_NO_API_AUTH không bật.
    """
    if api_key:
        return

    if allow_no_auth:
        return

    raise RuntimeError(
        "API_AUTH_KEY is empty: set it, or set ALLOW_NO_API_AUTH=true to run without authentication (dev only)"
    )


def websocket_subprotocol_key(scope: Scope) -> tuple[str, str]:
    """Tìm subprotocol dạng "x-api-key.<khoá>" trong Sec-WebSocket-Protocol.

    Returns:
        (subprotocol đầy đủ, khoá); cả hai rỗng nếu client không gửi.
    """
    for name, value in scope.get("headers") or []:
        if name != b"sec-websocket-protocol":
            continue

        for token in value.decode("latin-1").split(","):
            token = token.strip()

            if token.startswith(API_KEY_SUBPROTOCOL_PREFIX):
                return token, token[len(API_KEY_SUBPROTOCOL_PREFIX) :]

    return "", ""


def provided_key(scope: Scope) -> str:
    """Đọc khoá xác thực do client gửi cho middleware ASGI."""
    for name, value in scope.get("headers") or []:
        if name == API_KEY_HEADER:
            return value.decode("latin-1")
    subprotocol_key = websocket_subprotocol_key(scope)[1]

    if subprotocol_key:
        return subprotocol_key
    query = parse_qs((scope.get("query_string") or b"").decode("latin-1"))

    return (query.get(API_KEY_QUERY) or [""])[0]


def key_matches(expected: str, given: str) -> bool:
    return bool(given) and hmac.compare_digest(expected.encode(), given.encode())


class ApiKeyMiddleware:
    """Áp dụng xác thực bằng khoá API cho HTTP và WebSocket.

    Các đường dẫn công khai và yêu cầu CORS preflight đi qua middleware.
    Với HTTP, lỗi xác thực dùng cùng danh mục dịch với các lỗi API.
    """

    def __init__(self, app: ASGIApp, api_key: str | None) -> None:
        """Cấu hình khoá xác thực cho ứng dụng ASGI.

        Args:
            app: Ứng dụng ASGI nhận các yêu cầu hợp lệ.
            api_key: Khoá bắt buộc để truy cập. Giá trị rỗng tắt kiểm tra khoá.
        """
        self.app = app
        self.api_key = api_key or ""

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if (
            not self.api_key
            or scope["type"] not in ("http", "websocket")
            or scope["path"] in PUBLIC_PATHS
            # Preflight CORS không bao giờ mang header tuỳ chỉnh.
            or (scope["type"] == "http" and scope["method"] == "OPTIONS")
            or key_matches(self.api_key, provided_key(scope))
        ):
            await self.app(scope, receive, send)
            return

        if scope["type"] == "websocket":
            await send({"type": "websocket.close", "code": 4401})
            return
        accept_language = ""

        for name, value in scope.get("headers") or []:
            if name == b"accept-language":
                accept_language = value.decode("latin-1")
                break
        locale = pick_locale(accept_language)
        response = JSONResponse(
            status_code=401,
            content={
                "error": "Missing or invalid API key.",
                "code": "unauthorized",
                "error_code": "unauthorized",
                "message_vi": translate_error("unauthorized", None, "vi"),
                "message": translate_error("unauthorized", None, locale),
            },
            headers={"WWW-Authenticate": "Bearer"},
        )
        await response(scope, receive, send)

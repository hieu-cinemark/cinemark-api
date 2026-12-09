"""Log, CORS và khoá xác thực API."""

from __future__ import annotations

from pydantic import BaseModel


class CoreSettings(BaseModel):
    """Log, CORS và khoá xác thực API."""

    log_level: str = "INFO"
    log_format: str = "console"  # "console" (dễ đọc cho người) | "json" (prod, máy đọc được)
    cors_origins: str = "http://localhost:3000"

    # Khoá dùng chung cho mọi request (header X-API-Key) - xem app/core/auth.py. Để trống
    # thì API không yêu cầu xác thực (hành vi cũ).
    api_auth_key: str | None = None

    @property
    def cors_origins_list(self) -> list[str]:
        """CORS origin đã tách theo dấu phẩy (cors_origins)."""

        return [origin.strip() for origin in self.cors_origins.split(",") if origin.strip()]

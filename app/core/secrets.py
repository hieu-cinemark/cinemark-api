"""Đọc giá trị bí mật (SecretStr) từ cấu hình."""

from __future__ import annotations

from pydantic import SecretStr


def read_secret(secret: SecretStr | None) -> str:
    """Trả về chuỗi bí mật đã cắt khoảng trắng, hoặc chuỗi rỗng nếu chưa cấu hình."""
    if secret is None:
        return ""

    return secret.get_secret_value().strip()

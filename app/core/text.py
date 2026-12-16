"""Chuẩn hoá văn bản tiếng Việt dùng chung toàn hệ thống."""

from __future__ import annotations

import unicodedata


def strip_vietnamese(text: str | None) -> str:
    """Bỏ dấu tiếng Việt (NFD) và chuyển đ/Đ -> d/D, giữ nguyên hoa/thường và khoảng trắng.

    Args:
        text: Văn bản đầu vào.
    """

    if not text:
        return ""
    decomposed = unicodedata.normalize("NFD", text)
    without_marks = "".join(ch for ch in decomposed if not unicodedata.combining(ch))

    return without_marks.replace("đ", "d").replace("Đ", "D")


def fold_vietnamese(text: str | None) -> str:
    """Bỏ dấu tiếng Việt và chuyển về chữ thường.

    Args:
        text: Văn bản đầu vào.
    """

    return strip_vietnamese(text).lower()

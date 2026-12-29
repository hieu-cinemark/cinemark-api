"""Tên phim: tên khác (movies.aliases, chuỗi JSON; Cinemark ghi cột này, ở đây chỉ đọc) và khoá so tên."""

from __future__ import annotations

import json
import unicodedata
from typing import Any


def parse_aliases(value: Any) -> list[str]:
    """Danh sách tên trong cột aliases; trống, JSON hỏng hoặc không phải mảng thì danh sách rỗng."""

    try:
        parsed = json.loads(value or "[]")
    except TypeError, ValueError:
        return []

    if not isinstance(parsed, list):
        return []
    names: list[str] = []

    for item in parsed:
        if isinstance(item, str):
            names.append(item)

    return names


def movie_name_key(name: Any) -> str:
    """Khoá so tên: gộp khoảng trắng, NFC, chữ thường. Giữ nguyên dấu và ký tự đặc biệt."""

    normalized = unicodedata.normalize("NFC", str(name or ""))

    return " ".join(normalized.split()).lower()

"""Đọc JSON từ nguồn ngoài (Redis, D1) mà không để một bản ghi hỏng làm hỏng cả danh sách."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

from app.core.logging import get_logger

logger = get_logger(__name__)


def loads_or_none(raw: str | bytes | None, *, source: str) -> Any | None:
    """`json.loads` cho một bản ghi đọc từ Redis/D1. Rỗng hoặc hỏng thì trả None; bản hỏng được log `json_decode_skipped`
    (mức debug, kèm `source`) để chỗ gọi bỏ qua bản ghi đó mà vẫn truy vết được.

    Args:
        raw: Giá trị thô từ nguồn dữ liệu.
        source: Nguồn của dữ liệu hoặc yêu cầu.
    """

    if not raw:
        return None

    try:
        return json.loads(raw)
    except (TypeError, ValueError) as exc:
        logger.debug("json_decode_skipped", source=source, error=exc)

        return None


def read_json_file(path: str | Path) -> Any:
    """Đọc một file .json (UTF-8) thành đối tượng Python. File không có hoặc hỏng thì để lỗi nổi lên cho script biết."""

    return json.loads(Path(path).read_text(encoding="utf-8"))


def read_jsonl(path: str | Path) -> list[Any]:
    """Đọc một file .jsonl (UTF-8, mỗi dòng một JSON) thành danh sách, bỏ qua dòng trống. Dòng hỏng thì để lỗi nổi lên."""
    items: list[Any] = []
    with Path(path).open(encoding="utf-8") as handle:
        for line in handle:
            if not line.strip():
                continue
            items.append(json.loads(line))

    return items

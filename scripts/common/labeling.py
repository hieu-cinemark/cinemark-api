"""Phần dùng chung của các job gán nhãn chạy theo lô (aspect_label, stage_label, visobert_label, author_tier_label)."""

from __future__ import annotations

import argparse
from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from typing import Any

from app.core.logging import get_logger

logger = get_logger(__name__)


def since_iso(days: float | None) -> str | None:
    """Mốc thời gian ISO (UTC) cách bây giờ `days` ngày; None khi không giới hạn ngày.

    Args:
        days: Số ngày áp dụng.
    """
    if not days:
        return None
    return (datetime.now(tz=UTC) - timedelta(days=days)).isoformat()


def chunked[T](items: list[T], size: int) -> Iterator[list[T]]:
    """Chia danh sách thành các khối tối đa `size` phần tử, giữ thứ tự."""
    for start in range(0, len(items), size):
        yield items[start : start + size]


def json_update_sql(table: str, set_sql: str, json_columns: dict[str, str], where_sql: str | None = None) -> str:
    """Câu UPDATE cho cả khối qua json_each, tra từng dòng theo khoá chính: dữ liệu đi qua MỘT tham số JSON (?1) nên không vướng
    giới hạn 100 tham số của D1.

    `json_columns` ánh xạ tên khoá trong JSON -> tên cột tạm của j (ví dụ {"id": "id", "a": "a"}); `set_sql` dùng j.<cột tạm>.
    `where_sql` (nếu có) là điều kiện thêm sau `table.id = j.id`; nên viết với dấu "+" để chặn planner dùng index trên cột nhãn."""
    select_columns = ", ".join(f"value ->> '{key}' AS {alias}" for key, alias in json_columns.items())
    sql = f"UPDATE {table} SET {set_sql} FROM (SELECT {select_columns} FROM json_each(?1)) AS j WHERE {table}.id = j.id"
    if where_sql:
        sql += f" AND {where_sql}"
    return sql


def add_dry_run_argument(parser: argparse.ArgumentParser, help_text: str = "gán thử và log ra, không ghi") -> None:
    """Thêm cờ --dry-run chung."""
    parser.add_argument("--dry-run", action="store_true", help=help_text)


def add_batch_argument(parser: argparse.ArgumentParser, default: int) -> None:
    """Thêm --batch-size (số câu mỗi lần chạy model)."""
    parser.add_argument("--batch-size", type=int, default=default)


def log_preview(job: str, rows: list[dict[str, Any]], *, limit: int = 20) -> None:
    """Log vài dòng xem thử khi --dry-run: mỗi dòng một sự kiện label_preview, kèm tên job và các trường của dòng đó."""
    for row in rows[:limit]:
        logger.info("label_preview", job=job, **row)


def one_line(text: Any, width: int = 100) -> str:
    """Gộp khoảng trắng thành một dòng và cắt còn `width` ký tự (dùng cho nội dung bình luận khi log)."""
    return " ".join(str(text).split())[:width]

"""Đọc phần cuối của hai file log console (structlog) tạo nên pipeline crawl của
spider-hub, để dashboard có chỗ hiển thị "log này kia" mà không cần dựng hệ thống
chuyển log / lưu log vào DB mới:

- crawl_request_consumer.py của spider-hub (consumer.log bên đó) - Kafka consumer
  khởi chạy `scrapy crawl` cho mỗi message crawl_requests.
- ingest_consumer của chính service này (ingest_consumer.log) - Kafka consumer ghi
  bài đã crawl vào D1.

Cả hai đều là output text thường của ConsoleRenderer (có màu bằng mã ANSI, đọc được
trên terminal nhưng không đọc được trên trình duyệt) - _strip_ansi() làm sạch trước
khi trả về. Cố gắng hết mức có thể: file thiếu/không đọc được thì trả về danh sách
rỗng với ok=False thay vì lỗi 500, vì đây chỉ là tiện ích vận hành, không tính năng
nào dành cho người dùng phụ thuộc vào nó."""

from __future__ import annotations

import asyncio
from pathlib import Path

from fastapi import APIRouter, Query

from app.core.config import settings
from app.core.logging import strip_ansi
from app.schemas.ops import LogTailResponse

router = APIRouter(prefix="/logs", tags=["logs"])

_TAIL_CHUNK = 64 * 1024


def _tail(path_str: str, lines: int) -> LogTailResponse | None:
    """Đọc phần cuối của tệp nhật ký theo từng khối để giới hạn lượng dữ liệu phải tải.

    Args:
        path_str: Đường dẫn tệp nhật ký cần đọc.
        lines: Số dòng cuối tối đa trong phản hồi.

    Returns:
        Các dòng đã loại mã ANSI hoặc `None` nếu đường dẫn không trỏ tới một tệp.
    """
    path = Path(path_str)

    if not path.is_file():
        return None
    with path.open("rb") as f:
        f.seek(0, 2)
        pos = f.tell()
        data = b""

        while pos > 0 and data.count(b"\n") <= lines:
            step = min(_TAIL_CHUNK, pos)
            pos -= step
            f.seek(pos)
            data = f.read(step) + data
    last_lines = data.decode("utf-8", errors="replace").splitlines()[-lines:]
    cleaned = [strip_ansi(line) for line in last_lines]

    return LogTailResponse(ok=True, source=str(path), lines=cleaned)


@router.get("/spider-hub", response_model=LogTailResponse)
async def spider_hub_log(lines: int = Query(default=200, ge=1, le=2000)) -> LogTailResponse:
    """Trả phần cuối nhật ký từ tiến trình spider-hub.

    Args:
        lines: Số dòng cuối cần đọc, từ 1 đến 2000.

    Returns:
        Các dòng log hoặc phản hồi rỗng với `ok=False` khi thiếu tệp.
    """
    result = await asyncio.to_thread(_tail, settings.spider_hub_consumer_log_path, lines)

    if result is None:
        return LogTailResponse(ok=False, source=settings.spider_hub_consumer_log_path, lines=[])

    return result


@router.get("/ingest", response_model=LogTailResponse)
async def ingest_log(lines: int = Query(default=200, ge=1, le=2000)) -> LogTailResponse:
    """Trả phần cuối nhật ký từ tiến trình ghi dữ liệu vào kho.

    Args:
        lines: Số dòng cuối cần đọc, từ 1 đến 2000.

    Returns:
        Các dòng log hoặc phản hồi rỗng với `ok=False` khi thiếu tệp.
    """
    result = await asyncio.to_thread(_tail, settings.ingest_consumer_log_path, lines)

    if result is None:
        return LogTailResponse(ok=False, source=settings.ingest_consumer_log_path, lines=[])

    return result

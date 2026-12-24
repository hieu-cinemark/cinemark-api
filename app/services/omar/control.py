"""Omar: cờ điều khiển lượt cào dùng chung giữa các tiến trình qua Redis.

Web (nút Chạy ngay / Dừng / trạng thái) và scheduler (SCHEDULER_IN_WEB=false) là hai tiến trình riêng nên cờ trong bộ nhớ
không thấy nhau. Ba khoá ở đây thay thế chúng:
- omar:running: lượt đang chạy (JSON, TTL ngắn, lượt tự gia hạn định kỳ; hết hạn thì coi như lượt đã chết).
- omar:stop_requested: yêu cầu dừng lượt đang chạy (TTL vài giờ, lượt xoá khi xong).
- omar:run_requested: yêu cầu mở lượt từ web, scheduler lấy ở nhịp tick kế tiếp.
"""

from __future__ import annotations

import json
import os
import socket
from typing import Any

from app.clients.databases.redis import REDIS_KEY_PREFIX, get_redis_client
from app.core.logging import get_logger

logger = get_logger(__name__)

RUNNING_KEY = f"{REDIS_KEY_PREFIX}omar:running"
STOP_KEY = f"{REDIS_KEY_PREFIX}omar:stop_requested"
RUN_REQUEST_KEY = f"{REDIS_KEY_PREFIX}omar:run_requested"

# Khoá "đang chạy" hết hạn sau chừng này giây nếu lượt không gia hạn (tiến trình chết giữa chừng).
RUNNING_TTL_SECONDS = 90
# Lượt gia hạn khoá và đọc cờ dừng mỗi chừng này giây.
HEARTBEAT_SECONDS = 5.0
# Yêu cầu dừng / yêu cầu chạy tự hết hạn nếu không ai nhận.
STOP_TTL_SECONDS = 6 * 3600
RUN_REQUEST_TTL_SECONDS = 10 * 60


def running_payload(trigger: str | None, started_at: str | None) -> dict[str, Any]:
    """Nội dung khoá "đang chạy": lượt bắt đầu khi nào, do ai kích hoạt, ở máy/tiến trình nào.

    Args:
        trigger: Nguồn kích hoạt lượt ("schedule" | "manual").
        started_at: Thời điểm bắt đầu lượt (ISO).
    """

    return {"trigger": trigger, "started_at": started_at, "host": socket.gethostname(), "pid": os.getpid()}


async def write_running(payload: dict[str, Any]) -> None:
    """Ghi (hoặc gia hạn) khoá "đang chạy" với TTL ngắn.

    Args:
        payload: Nội dung khoá, có thể kèm số liệu sống của lượt.
    """
    await get_redis_client().set(RUNNING_KEY, json.dumps(payload, default=str), ex=RUNNING_TTL_SECONDS)


async def clear_running() -> None:
    """Xoá khoá "đang chạy" khi lượt xong."""
    await get_redis_client().delete(RUNNING_KEY)


async def get_running() -> dict[str, Any] | None:
    """Lượt đang chạy ở bất kỳ tiến trình nào (None khi không có hoặc không đọc được Redis)."""
    try:
        raw = await get_redis_client().get(RUNNING_KEY)
    except Exception as exc:  # noqa: BLE001 - không đọc được thì coi như không có lượt nào ở tiến trình khác
        logger.warning("omar_control_failed", action="get_running", error=exc)

        return None

    if not raw:
        return None

    try:
        value = json.loads(raw)
    except ValueError:
        return {}

    if isinstance(value, dict):
        return value

    return {}


async def set_stop_requested() -> None:
    """Đặt cờ yêu cầu dừng lượt đang chạy."""
    await get_redis_client().set(STOP_KEY, "1", ex=STOP_TTL_SECONDS)


async def is_stop_requested() -> bool:
    """Có yêu cầu dừng đang chờ không (False khi không đọc được Redis)."""
    try:
        return bool(await get_redis_client().get(STOP_KEY))
    except Exception as exc:  # noqa: BLE001 - lần kiểm tra sau đọc lại
        logger.warning("omar_control_failed", action="read_stop", error=exc)

        return False


async def clear_stop_requested() -> None:
    """Xoá cờ yêu cầu dừng (đầu và cuối mỗi lượt)."""
    await get_redis_client().delete(STOP_KEY)


async def set_run_requested() -> None:
    """Web yêu cầu scheduler mở lượt Omar."""
    await get_redis_client().set(RUN_REQUEST_KEY, "1", ex=RUN_REQUEST_TTL_SECONDS)


async def take_run_requested() -> bool:
    """Scheduler nhận yêu cầu chạy: True (và xoá yêu cầu) khi có."""
    redis = get_redis_client()

    if not await redis.get(RUN_REQUEST_KEY):
        return False
    await redis.delete(RUN_REQUEST_KEY)

    return True

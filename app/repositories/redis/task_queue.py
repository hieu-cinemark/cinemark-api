"""Hàng đợi thu thập hiển thị trên dashboard: công việc Kafka đang chờ, cộng một lịch sử
ngắn các task đã xong/bỏ qua/thất bại. Được ghi khi cinemark-api publish một message
crawl_requests; spider-hub pop/cập nhật cùng các key đó khi chạy (xem
social_crawler/services/task_queue.py). Dùng Redis, cùng prefix với crawl_job:* để hai
tiến trình dùng chung một danh sách."""

from __future__ import annotations

import json
import time
from typing import Any

from app.clients.databases.redis import REDIS_KEY_PREFIX, get_redis_client
from app.core.constants import ALL_PLATFORMS as PLATFORMS
from app.core.jsonutil import loads_or_none


def _pending_key(platform: str) -> str:
    return f"{REDIS_KEY_PREFIX}task_pending:{platform}"


def history_key() -> str:
    return f"{REDIS_KEY_PREFIX}task_history"


def task_label(request: dict[str, Any]) -> str:
    """Tạo nhãn ngắn cho tác vụ được hiển thị trong hàng đợi.

    Args:
        request: Yêu cầu cần xử lý.
    """
    kind = request.get("type") or "search"

    if kind == "comments":
        return str(request.get("post_id") or "")

    if kind == "channel_videos":
        username = str(request.get("username") or "").lstrip("@")

        return f"@{username}" if username else ""

    if kind == "public_page":
        return str(request.get("page_url") or "")

    if kind == "profiles":
        return f"Follower kênh (tối đa {request.get('max') or 200})"

    if kind == "nurture":
        return str(request.get("account") or "")

    if kind in ("refresh_token", "cookie_import"):
        return str(request.get("account_key") or request.get("account") or "")

    return str(request.get("keyword") or "")


def task_from_request(request: dict[str, Any]) -> dict[str, Any]:
    """Chuyển yêu cầu thu thập thành bản ghi trạng thái trong hàng đợi.

    Args:
        request: Yêu cầu cần xử lý.
    """
    return {
        "id": request.get("run_id") or "",
        "platform": request.get("platform") or "",
        "type": request.get("type") or "search",
        "label": task_label(request),
        "keyword_id": request.get("keyword_id"),
        "post_id": request.get("post_id"),
        "page_url": request.get("page_url"),
        "bypass_drain": bool(request.get("bypass_drain")),
        "queued_at": int(time.time()),
        "status": "queued",
    }


async def enqueue_published(request: dict[str, Any]) -> None:
    """Đưa vào hàng đợi `published`.

    Args:
        request: Yêu cầu cần xử lý.
    """
    platform = request.get("platform")

    if not platform:
        return
    item = task_from_request(request)

    if not item["id"]:
        return
    client = get_redis_client()
    await client.rpush(_pending_key(platform), json.dumps(item, ensure_ascii=False))


async def clear_pending(platform: str) -> None:
    """Giao diện trống ngay khi bấm Dừng; các message Kafka còn sót được consumer bỏ qua nhờ
    platform_drain / comments_drain.

    Args:
        platform: Nền tảng có dữ liệu cần xử lý.
    """
    client = get_redis_client()
    await client.delete(_pending_key(platform))


async def remove_pending(platform: str, run_id: str) -> bool:
    """Chỉ xoá đúng một mục còn đang chờ theo run_id của nó, cho nút Dừng trên từng dòng
    (xem crawl_jobs.cancel_job) - khác với clear_pending, mọi mục đang chờ khác của nền
    tảng này được giữ nguyên. Mục này chỉ là một dấu "hiện là đang chờ" phía dashboard
    (xem enqueue_published); bản thân nó không bao giờ được consume từ một topic Kafka,
    nên xoá nó khỏi list Redis này là đủ - phía spider-hub không còn gì cần được báo để
    bỏ qua nó.

    Args:
        platform: Nền tảng có dữ liệu cần xử lý.
        run_id: Mã định danh lượt chạy.
    """
    client = get_redis_client()
    raw_items = await client.lrange(_pending_key(platform), 0, -1)

    for raw in raw_items or []:
        item = loads_or_none(raw, source="task_queue_pending")

        if item is None:
            continue

        if item.get("id") == run_id:
            removed = await client.lrem(_pending_key(platform), 1, str(raw))
            return removed > 0

    return False


async def list_pending(platform: str) -> list[dict[str, Any]]:
    """Liệt kê `pending`.

    Args:
        platform: Nền tảng có dữ liệu cần xử lý.
    """
    client = get_redis_client()
    raw_items = await client.lrange(_pending_key(platform), 0, -1)
    out: list[dict[str, Any]] = []

    for raw in raw_items or []:
        item = loads_or_none(raw, source="task_queue_pending")

        if item is not None:
            out.append(item)

    return out


async def list_history(limit: int = 100) -> list[dict[str, Any]]:
    """Liệt kê lịch sử.

    Args:
        limit: Số mục tối đa cần lấy hoặc xử lý (mặc định `100`).
    """
    client = get_redis_client()
    raw_items = await client.lrange(history_key(), 0, limit - 1)
    out: list[dict[str, Any]] = []

    for raw in raw_items or []:
        item = loads_or_none(raw, source="task_queue_history")

        if item is not None:
            out.append(item)

    return out


async def snapshot() -> dict[str, list[dict[str, Any]]]:
    """Đọc thông tin tổng hợp về các tác vụ trong hàng đợi."""
    from app.repositories.redis.crawl_jobs import get_running_jobs, is_platform_draining

    running: list[dict[str, Any]] = []
    queued: list[dict[str, Any]] = []

    for platform in PLATFORMS:
        # Job đang chạy vẫn được hiển thị kể cả khi nền tảng đang drain sau khi bấm Dừng: các
        # lần kích hoạt có chủ đích (nurture, comments) vẫn chạy tiếp qua đó. Facebook có thể
        # có nhiều job cùng lúc (mỗi làn một job).
        draining = await is_platform_draining(platform)

        for job in await get_running_jobs(platform):
            running.append(
                {
                    "id": job.get("run_id") or "",
                    "platform": platform,
                    "type": job.get("type") or "search",
                    "label": (
                        job.get("keyword")
                        or (f"@{job['username']}" if job.get("username") else "")
                        or job.get("post_id")
                        or job.get("account")
                        or ""
                    ),
                    "keyword_id": job.get("keyword_id"),
                    "post_id": job.get("post_id"),
                    "started_at": job.get("started_at"),
                    "status": "running",
                }
            )
        # Lần Dừng đã xoá danh sách; mọi thứ xếp hàng sau đó mà không có bypass_drain sẽ bị bỏ
        # qua, nên không hiển thị là đang chờ.
        queued.extend(item for item in await list_pending(platform) if not draining or item.get("bypass_drain"))
    # Tìm kiếm từ khoá lên trước, đúng thứ tự spider-hub ưu tiên; sắp xếp ổn định nên trong từng nhóm vẫn theo thứ tự xếp hàng.
    queued.sort(key=lambda item: 0 if item.get("type") == "search" else 1)

    return {"running": running, "queued": queued, "history": await list_history()}

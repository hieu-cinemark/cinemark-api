"""GET /jobs - các việc thu thập đang chạy, đang chờ và vừa xong gần đây."""

from __future__ import annotations

from typing import Any

from fastapi import APIRouter

from app.clients.utils.kafka import get_consumer_lag
from app.repositories.redis.task_queue import snapshot
from app.schemas.ops import JobsSnapshot, JobTask, KafkaLagEntry

router = APIRouter(prefix="/jobs", tags=["jobs"])


@router.get("", response_model=JobsSnapshot)
async def jobs() -> JobsSnapshot:
    """Trả trạng thái các tác vụ nền để trang vận hành theo dõi."""
    data: dict[str, list[dict[str, Any]]] = await snapshot()

    return JobsSnapshot(
        running=[JobTask(**row) for row in data["running"]],
        queued=[JobTask(**row) for row in data["queued"]],
        history=[JobTask(**row) for row in data["history"]],
    )


@router.get("/kafka-lag", response_model=list[KafkaLagEntry])
async def kafka_lag() -> list[KafkaLagEntry]:
    """Số message tồn đọng thật của từng consumer group, do broker tính
    (app.clients.utils.kafka.get_consumer_lag) - một con số khác và đáng tin hơn so với mảng
    `queued` phía trên, vốn là sổ sách app tự ghi trong Redis và có thể bị kẹt nếu một
    consumer không bao giờ xoá được mục của nó (xem docstring của hàm đó về sự cố đã
    khiến route này được thêm vào)."""
    rows = await get_consumer_lag()

    return [KafkaLagEntry(**row) for row in rows]

"""Kiểm tra sống (liveness) và số đo vận hành (tải máy, hàng đợi job)."""

from __future__ import annotations

from typing import Any

from fastapi import APIRouter

from app.schemas.ops import OpsMetricPoint, OpsMetricsResponse
from app.services.ops.ops_metrics import record_and_list_samples

router = APIRouter(tags=["health"])


@router.get("/health")
async def health() -> dict[str, bool]:
    return {"ok": True}


@router.get("/health/metrics", response_model=OpsMetricsResponse)
async def health_metrics() -> OpsMetricsResponse:
    """Trả các chỉ số sức khoẻ của tiến trình và các dịch vụ phụ thuộc."""
    data: dict[str, Any] = await record_and_list_samples()

    return OpsMetricsResponse(
        current=OpsMetricPoint(**data["current"]),
        series=[OpsMetricPoint(**row) for row in data["series"]],
    )

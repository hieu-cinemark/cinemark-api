"""Schema API giám sát hệ thống (`/health/metrics`, `/jobs/*`, `/logs/*`)."""

from __future__ import annotations

from pydantic import BaseModel


# Một điểm chỉ số theo thời gian cho trang vận hành.
class OpsMetricPoint(BaseModel):
    ts: int
    load_1: float
    load_5: float = 0
    load_15: float = 0
    rss_mb: float
    running: int
    queued: int
    done_15m: int = 0
    failed_15m: int = 0


class OpsMetricsResponse(BaseModel):
    current: OpsMetricPoint
    series: list[OpsMetricPoint]


# Trạng thái của một tác vụ nền cho trang vận hành.
class JobTask(BaseModel):
    id: str = ""
    platform: str
    type: str = "search"
    label: str = ""
    keyword_id: str | None = None
    post_id: str | None = None
    status: str = "queued"
    queued_at: int | None = None
    started_at: int | None = None
    finished_at: int | None = None
    error: str | None = None


class JobsSnapshot(BaseModel):
    running: list[JobTask]
    queued: list[JobTask]
    history: list[JobTask]


# Độ trễ xử lý của một phân vùng Kafka.
class KafkaLagEntry(BaseModel):
    label: str
    topic: str
    group_id: str
    lag: int | None
    # Số consumer đang đọc group; 0 = không ai đọc (nền tảng tắt), None = không hỏi được broker
    members: int | None = None
    error: str | None = None


class LogTailResponse(BaseModel):
    ok: bool
    source: str
    lines: list[str]

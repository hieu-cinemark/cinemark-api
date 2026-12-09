"""Bảng attack_signals (D1 scraper): mỗi lần tính một dòng, giữ KEEP_DAYS ngày (docs mục 2.6). Worker cinemark đọc thẳng
bảng này cho tab Attack Detection (apps/api/src/services/socialTopic/attack.ts) - đổi cột thì sửa cả hai bên."""

from __future__ import annotations

import json
import uuid
from datetime import UTC, datetime, timedelta
from typing import Any

from sqlalchemy import delete, insert

from app.core.logging import get_logger
from app.repositories.d1.sql import d1_exec
from app.repositories.d1.tables import attack_signals
from app.services.attack import history

logger = get_logger(__name__)

KEEP_DAYS = 60


async def save(result: dict[str, Any]) -> bool:
    """result: {movie_id, computed_at, window_start, window_end, status, confidence, reasons, signals}."""
    row = {
        "id": f"atk_{uuid.uuid4().hex}",
        "movie_id": result["movie_id"],
        "computed_at": result["computed_at"],
        "window_start": result["window_start"],
        "window_end": result["window_end"],
        "status": result["status"],
        "confidence": result["confidence"],
        "reasons_json": json.dumps(result["reasons"], ensure_ascii=False),
        "signals_json": json.dumps(result["signals"], ensure_ascii=False),
        "summary": None,
    }
    saved = await d1_exec(insert(attack_signals).values(**row)) is not None

    if saved:
        try:
            await history.record(result)  # lịch sử gọn 90 ngày; lỗi ở đây không làm mất dòng attack_signals đã ghi
        except Exception as exc:  # noqa: BLE001
            logger.warning("attack_history_failed", movie_id=result["movie_id"], error=exc)

    return saved


async def prune(now: datetime | None = None) -> None:
    cutoff = ((now or datetime.now(tz=UTC)) - timedelta(days=KEEP_DAYS)).isoformat(timespec="seconds")
    await d1_exec(delete(attack_signals).where(attack_signals.c.computed_at < cutoff), quiet=True)
    await history.prune(now)

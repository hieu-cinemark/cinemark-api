"""Lịch sử Attack Detection (bảng attack_history, D1 scraper): chỉ giữ các lần ĐÁNG GHI, không phải mọi nhịp hằng giờ.

attack_signals đã lưu mỗi giờ một dòng đầy đủ nhưng giữ có 60 ngày và quá nặng để liệt kê; bảng này là danh sách gọn giữ KEEP_DAYS
ngày để bấm xem lại: một dòng tóm tắt (trạng thái, độ tin cậy, các dấu hiệu nổi bật, số bình luận / tài khoản) + kết quả đầy đủ nén
gzip + base64 (payload_gz, ~10 KB). Ghi khi (xem should_record): lần đầu của phim · đổi trạng thái · đang cảnh báo (suspicious /
coordinated) và đã cách lần ghi trước >= ALERT_GAP_HOURS · hoặc đã cách lần ghi trước >= DAILY_GAP_HOURS (mỗi ngày một mốc).
Worker cinemark đọc thẳng bảng này (apps/api/src/services/socialTopic/attack.ts) - đổi cột thì sửa cả hai bên."""

from __future__ import annotations

import base64
import gzip
import json
import uuid
from datetime import UTC, datetime, timedelta
from typing import Any

from sqlalchemy import delete, insert, select

from app.repositories.d1.sql import d1_exec
from app.repositories.d1.tables import attack_history

KEEP_DAYS = 90
ALERT_STATUSES = ("suspicious", "coordinated")
ALERT_GAP_HOURS = 6
DAILY_GAP_HOURS = 24

# Cột bảng attack_history: fired_json = [{"key", "strong", "score"}, ...] chỉ dấu hiệu đã kích hoạt; negatives = số bình luận chê
# đã xét trong khung 48 giờ; accounts = số tài khoản trong dấu hiệu nhóm tài khoản (C), 0 nếu không có; payload_gz = base64(gzip(JSON)).


def pack(result: dict[str, Any]) -> str:
    """Kết quả đầy đủ -> chuỗi base64 của JSON nén gzip."""
    raw = json.dumps(result, ensure_ascii=False, separators=(",", ":")).encode("utf-8")

    return base64.b64encode(gzip.compress(raw, compresslevel=9)).decode("ascii")


def unpack(payload: str) -> dict[str, Any]:
    return json.loads(gzip.decompress(base64.b64decode(payload)).decode("utf-8"))


def should_record(result: dict[str, Any], last: dict[str, Any] | None) -> bool:
    """Lần tính này có đáng ghi vào lịch sử không. `last`: dòng ghi gần nhất của phim ({"computed_at", "status"}) hoặc None.

    Returns:
        `True` khi điều kiện được thoả mãn, `False` trong trường hợp còn lại.
    """

    if not last:
        return True

    if result["status"] != last["status"]:
        return True
    gap = datetime.fromisoformat(result["computed_at"]) - datetime.fromisoformat(last["computed_at"])

    if result["status"] in ALERT_STATUSES and gap >= timedelta(hours=ALERT_GAP_HOURS):
        return True

    return gap >= timedelta(hours=DAILY_GAP_HOURS)


def history_row(result: dict[str, Any]) -> dict[str, Any]:
    """Dòng bảng từ một kết quả detect(): tóm tắt + payload nén."""
    signals = [s for s in result["signals"] if s.get("key") != "posts"]
    accounts = next((int(s.get("score") or 0) for s in signals if s["key"] == "accounts" and s.get("fired")), 0)

    return {
        "id": f"ath_{uuid.uuid4().hex}",
        "movie_id": result["movie_id"],
        "computed_at": result["computed_at"],
        "status": result["status"],
        "confidence": result["confidence"],
        "fired_json": json.dumps(
            [
                {"key": s["key"], "strong": bool(s.get("strong")), "score": s.get("score") or 0}
                for s in signals
                if s.get("fired")
            ],
            ensure_ascii=False,
        ),
        "negatives": int(result.get("negatives") or 0),
        "accounts": accounts,
        "payload_gz": pack(result),
    }


async def record(result: dict[str, Any]) -> bool:
    """Ghi vào lịch sử nếu đáng ghi. Trả True khi đã ghi dòng mới."""
    t = attack_history
    rows = await d1_exec(
        select(t.c.computed_at, t.c.status)
        .where(t.c.movie_id == result["movie_id"], t.c.computed_at <= result["computed_at"])
        .order_by(t.c.computed_at.desc())
        .limit(1),
        quiet=True,
    )

    if rows is None or not should_record(result, rows[0] if rows else None):
        return False

    return await d1_exec(insert(t).values(**history_row(result))) is not None


async def prune(now: datetime | None = None) -> None:
    cutoff = ((now or datetime.now(tz=UTC)) - timedelta(days=KEEP_DAYS)).isoformat(timespec="seconds")
    await d1_exec(delete(attack_history).where(attack_history.c.computed_at < cutoff), quiet=True)

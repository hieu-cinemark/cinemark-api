"""Công cụ dùng chung cho các test ghim hành vi của đợt refactor 5: ghi vết (trace) các lời gọi rồi so mã băm với bản chụp từ code gốc."""

import hashlib
import json


def digest(value) -> str:
    """Mã băm ngắn của một giá trị JSON-hoá được (khoá sắp xếp, đối tượng lạ thành chuỗi)."""
    text = json.dumps(value, sort_keys=True, ensure_ascii=False, default=repr)
    return hashlib.sha256(text.encode()).hexdigest()[:16]


class FakeLogger:
    """Thay logger của module: ghi (mức, sự kiện, trường) vào danh sách chung để so sánh thứ tự log và tham số."""

    def __init__(self, events: list):
        self.events = events

    def _record(self, level: str, event: str, **fields) -> None:
        self.events.append(["log", level, event, {key: repr(value) for key, value in fields.items()}])

    def info(self, event, **fields):
        self._record("info", event, **fields)

    def warning(self, event, **fields):
        self._record("warning", event, **fields)

    def error(self, event, **fields):
        self._record("error", event, **fields)

    def debug(self, event, **fields):
        self._record("debug", event, **fields)

    def exception(self, event, **fields):
        self._record("exception", event, **fields)

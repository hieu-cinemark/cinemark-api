"""Cấu hình structlog, theo hợp đồng log dùng chung với spider-hub.

- Mỗi dòng có `timestamp` (UTC), `level`, `event`, `service`, `logger` và context đã bind (`request_id`, `run_id`).
- `event` là mã snake_case cố định; dữ liệu thay đổi đặt vào trường key=value. Câu tiếng Việt cho người đọc nằm ở
  core/log_messages.py, logger thêm vào mọi dòng (`msg`; ở console ngay sau mã sự kiện). Log mặc định là tiếng Việt.
- Lỗi dùng `error`, `error_type`, `error_code`; truyền exception vào `error=` tự điền hai trường đầu.
- `LOG_FORMAT=console|json`, `LOG_LEVEL` lọc mức log; chỉ có màu khi ghi ra terminal.

`enable_file_logging(path)` ghi thêm ra file (trang Nhật ký đọc). `bind_request_context` / `clear_request_context`
gắn `request_id` cho mọi dòng trong một request.
"""

from __future__ import annotations

import logging
import os
import re
import sys
import threading
from typing import TextIO, cast

import structlog

from app.core.config import settings
from app.core.log_messages import describe

SERVICE_NAME = "cinemark-api"

_configured = False

ANSI_RE = re.compile(r"\x1b\[[0-9;]*m")


def strip_ansi(text: str) -> str:
    """Loại mã màu ANSI khỏi dòng log để hiển thị dưới dạng văn bản thuần.

    Args:
        text: Văn bản đọc từ luồng console hoặc tệp log.

    Returns:
        Văn bản sau khi loại các mã màu.
    """

    return ANSI_RE.sub("", text)


# Độ dài tối đa của trường `error` trong một dòng log (một mức chung cho mọi chỗ gọi).
_ERROR_MAX_CHARS = 300
# Trang Nhật ký chỉ đọc vài trăm dòng cuối - 20MB là dư, và một bản .1 giữ lượt trước.
_LOG_FILE_MAX_BYTES = 20 * 1024 * 1024


class _TeeStream:
    """Đích ghi của PrintLogger: luôn ghi ra stdout, và thêm vào file (đã bỏ mã màu
    ANSI) sau khi enable_file_logging() được gọi. Xoay file khi vượt
    _LOG_FILE_MAX_BYTES (đổi tên thành <file>.1, ghi đè bản cũ)."""

    def __init__(self) -> None:
        """Khởi tạo `_TeeStream`."""
        self._lock = threading.Lock()
        self._path: str | None = None
        self._file = None

    def attach(self, path: str) -> None:
        """Mở tệp để ghi thêm và thay đích ghi dưới khoá của luồng.

        Args:
            path: Đường dẫn của tệp đích.
        """
        with self._lock:
            if self._file is not None:
                self._file.close()
            os.makedirs(os.path.dirname(os.path.abspath(path)), exist_ok=True)
            self._path = path
            self._file = open(path, "a", encoding="utf-8")  # noqa: SIM115 - sống cùng tiến trình

    def write(self, text: str) -> int:
        """Ghi văn bản ra stdout và tệp nếu đã gắn đích ghi.

        Args:
            text: Dòng log, có thể chứa mã màu ANSI.

        Returns:
            Số ký tự của văn bản đầu vào.
        """
        sys.stdout.write(text)

        if self._file is not None:
            with self._lock:
                self._file.write(strip_ansi(text))

        return len(text)

    def flush(self) -> None:
        """Đẩy bộ đệm ra đích ghi và xoay tệp khi vượt ngưỡng kích thước."""
        sys.stdout.flush()

        if self._file is None:
            return
        with self._lock:
            self._file.flush()
            try:
                if self._path and os.path.getsize(self._path) > _LOG_FILE_MAX_BYTES:
                    self._file.close()
                    os.replace(self._path, f"{self._path}.1")
                    self._file = open(self._path, "a", encoding="utf-8")  # noqa: SIM115
            except OSError:
                pass  # xoay file lỗi thì ghi tiếp file hiện tại; không log được vì chính logger đang chạy


_tee = _TeeStream()


def enable_file_logging(path: str) -> None:
    """Ghi log vào tệp và stdout qua cùng một logger.

    Args:
        path: Đường dẫn tệp nhật ký. Thư mục cha được tạo khi cần.

    Raises:
        OSError: Khi không thể mở tệp hoặc tạo thư mục đích.
    """
    _configure_once()
    _tee.attach(path)


def _add_service_field(_logger, _method_name, event_dict):
    """Gắn tên dịch vụ mặc định vào bản ghi log."""
    event_dict.setdefault("service", SERVICE_NAME)

    return event_dict


def _normalize_error_fields(_logger, _method_name, event_dict):
    """Chuẩn hoá trường lỗi cho mọi dòng log: gộp alias cũ exc=/err= vào error=; truyền exception vào error= thì tự điền
    error (nội dung, hoặc tên class khi rỗng), error_type (tên class) và error_code (thuộc tính `code` kiểu str của lỗi
    ứng dụng, nếu có); cắt error quá dài ở _ERROR_MAX_CHARS. Chỗ gọi chỉ cần viết `error=exc`."""

    for alias in ("exc", "err"):
        if alias in event_dict and "error" not in event_dict:
            event_dict["error"] = event_dict.pop(alias)
    error = event_dict.get("error")

    if isinstance(error, BaseException):
        event_dict.setdefault("error_type", type(error).__name__)
        code = getattr(error, "code", None)

        if isinstance(code, str):
            event_dict.setdefault("error_code", code)
        error = str(error) or type(error).__name__

    if isinstance(error, str):
        event_dict["error"] = error if len(error) <= _ERROR_MAX_CHARS else error[:_ERROR_MAX_CHARS] + "…"

    return event_dict


def _add_vietnamese_message(_logger, _method_name, event_dict):
    """Thêm câu tiếng Việt của sự kiện (danh mục core/log_messages.py) vào trường `msg`. Mã `event` giữ nguyên."""
    event = event_dict.get("event")

    if isinstance(event, str):
        event_dict["msg"] = describe(event)

    return event_dict


def _inline_message_for_console(_logger, _method_name, event_dict):
    """Giữ mã sự kiện ở đầu dòng để bộ đọc nhật ký nhận diện được."""
    msg = event_dict.pop("msg", None)
    event = event_dict.get("event")

    if msg and msg != event:
        event_dict["event"] = f"{event}  ·  {msg}"

    return event_dict


_LEVEL_STYLES = {
    "debug": ("\x1b[36m", "🔍 DEBUG"),
    "info": ("\x1b[32m", "ℹ️ INFO "),
    "warning": ("\x1b[33m", "⚠️ WARN "),
    "error": ("\x1b[31m", "🚨 ERROR"),
    "critical": ("\x1b[1;31m", "🔥 CRIT "),
}
_META_FIELDS = {"service", "logger", "run_id", "request_id"}
_ERROR_FIELDS = {"error", "error_type", "error_code"}


def _use_colors() -> bool:
    """LOG_COLOR=1/0 ép bật/tắt màu; không đặt thì chỉ có màu khi stdout là terminal thật."""
    forced = os.getenv("LOG_COLOR", "").strip().lower()

    if forced in ("1", "true", "yes"):
        return True

    if forced in ("0", "false", "no"):
        return False

    return sys.stdout.isatty()


class _ColoredConsoleRenderer:
    """Render log ra console có màu ANSI theo mức độ, xuống dòng từng trường để dễ đọc."""

    def __init__(self, *, colors: bool) -> None:
        self._colors = colors

    def _paint(self, code: str, text: str) -> str:
        return f"{code}{text}\x1b[0m" if self._colors else text

    def __call__(self, _logger, _method_name: str, event_dict: dict) -> str:
        data = dict(event_dict)
        ts = str(data.pop("timestamp", ""))
        level = str(data.pop("level", "info")).lower()
        event = str(data.pop("event", ""))
        msg = data.pop("msg", None)
        exc = data.pop("exception", None)
        stack = data.pop("stack", None)

        level_color, level_badge = _LEVEL_STYLES.get(level, ("\x1b[37m", level.upper()))
        header_parts = [
            self._paint("\x1b[2m", ts),
            self._paint(level_color, level_badge),
        ]
        event_text = self._paint("\x1b[1;97m", event)

        if msg and msg != event:
            event_text = f"{event_text}  ·  {self._paint('\x1b[36m', str(msg))}"
        header_parts.append(event_text)

        lines = [" ".join(header_parts)]
        meta_parts: list[str] = []

        for key, value in data.items():
            if key in _META_FIELDS:
                meta_parts.append(f"{key}={value}")
                continue

            if key in _ERROR_FIELDS:
                k_text = self._paint("\x1b[31m", f"{key:<12}")
                v_text = self._paint("\x1b[91m", str(value))
            elif key == "hint":
                k_text = self._paint("\x1b[33m", f"{key:<12}")
                v_text = self._paint("\x1b[33m", str(value))
            else:
                k_text = self._paint("\x1b[36m", f"{key:<12}")
                v_text = str(value)
            lines.append(f"    {k_text} = {v_text}")

        if meta_parts:
            lines.append(f"    {self._paint('\x1b[2m', ' · '.join(meta_parts))}")

        if stack:
            lines.append(self._paint("\x1b[2m", str(stack)))

        if exc:
            lines.append(self._paint("\x1b[31m", str(exc)))

        return "\n".join(lines)


def _configure_once() -> None:
    """Cấu hình structlog từ thiết lập của tiến trình ở lần ghi log đầu tiên."""
    global _configured

    if _configured:
        return
    _configured = True

    logging.basicConfig(level=settings.log_level, format="%(message)s")

    as_json = settings.log_format.lower() == "json"
    renderer = (
        structlog.processors.JSONRenderer(ensure_ascii=False)
        if as_json
        else _ColoredConsoleRenderer(colors=_use_colors())
    )

    structlog.configure(
        processors=[
            structlog.contextvars.merge_contextvars,
            structlog.processors.add_log_level,
            structlog.processors.TimeStamper(fmt="iso", utc=True),
            _add_service_field,
            _normalize_error_fields,
            _add_vietnamese_message,
            structlog.processors.StackInfoRenderer(),
            structlog.processors.dict_tracebacks if as_json else structlog.processors.format_exc_info,
            renderer,
        ],
        wrapper_class=structlog.make_filtering_bound_logger(
            logging.getLevelNamesMapping().get(settings.log_level.upper(), logging.INFO)
        ),
        logger_factory=structlog.PrintLoggerFactory(file=cast(TextIO, _tee)),
        cache_logger_on_first_use=True,
    )


def get_logger(name: str) -> structlog.typing.FilteringBoundLogger:
    """Tạo logger gắn với tên module gọi.

    Args:
        name: Tên module, thường truyền `__name__`.

    Returns:
        Logger đã có ngữ cảnh module và áp dụng mức log của tiến trình.
    """
    _configure_once()

    return structlog.get_logger(name).bind(logger=name)


def bind_request_context(**kwargs: object) -> None:
    """Gắn các trường ngữ cảnh vào mọi sự kiện của request hiện tại.

    Args:
        **kwargs: Các trường có tên, chẳng hạn `request_id`, cần ghi cùng sự kiện.
    """
    structlog.contextvars.bind_contextvars(**kwargs)


def clear_request_context() -> None:
    """Xoá ngữ cảnh log của request hiện tại trước khi nhận request mới."""
    structlog.contextvars.clear_contextvars()

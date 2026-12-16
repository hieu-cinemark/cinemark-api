"""Đọc dữ liệu tài khoản / proxy dán thô (bất kỳ định dạng nào) thành các dòng có cấu trúc, phục vụ
`POST /settings/import/parse`.

Chỉ trả bản xem trước để người vận hành sửa; việc ghi vào DB làm ở bước lưu riêng.
"""

from __future__ import annotations

from typing import Any

from app.ai.runtime import call_llm, parse_json_response
from app.core.constants import ImportTarget
from app.core.logging import get_logger

logger = get_logger(__name__)

ACCOUNT_FIELDS = ("account_id", "password", "totp_secret", "email", "email_password", "cookie", "user_agent", "token")
PROXY_FIELDS = ("proxy_url", "username", "password", "login_use_proxy")

_ACCOUNT_ALIASES = {
    "id": "account_id",
    "uid": "account_id",
    "user": "account_id",
    "userid": "account_id",
    "user_id": "account_id",
    "username": "account_id",
    "login": "account_id",
    "account": "account_id",
    "account_id": "account_id",
    "accountid": "account_id",
    "pass": "password",
    "pwd": "password",
    "passwd": "password",
    "password": "password",
    "mail": "email",
    "email": "email",
    "gmail": "email",
    "passmail": "email_password",
    "pass_mail": "email_password",
    "mailpass": "email_password",
    "mail_pass": "email_password",
    "emailpass": "email_password",
    "email_password": "email_password",
    "mailkp": "email_password",
    "totp": "totp_secret",
    "2fa": "totp_secret",
    "secret": "totp_secret",
    "totp_secret": "totp_secret",
    "cookie": "cookie",
    "cookies": "cookie",
    "ua": "user_agent",
    "useragent": "user_agent",
    "user_agent": "user_agent",
    "user-agent": "user_agent",
    "token": "token",
    "refresh_token": "token",
    "refreshtoken": "token",
    "odin": "token",
    "odin_id": "token",
    "device": "token",
    "device_id": "token",
    "clientid": "token",
    "client_id": "token",
}

_PROXY_ALIASES = {
    "proxy": "proxy_url",
    "proxy_url": "proxy_url",
    "host": "proxy_url",
    "url": "proxy_url",
    "ip": "proxy_url",
    "user": "username",
    "username": "username",
    "pass": "password",
    "pwd": "password",
    "password": "password",
}

from app.ai.prompts.import_parser import IMPORT_SYSTEM_PROMPTS as _SYSTEM_PROMPTS


def default_import_system_prompts() -> dict[str, str]:
    return {target: prompt for target, prompt in _SYSTEM_PROMPTS.items()}


_FIELDS: dict[ImportTarget, tuple[str, ...]] = {
    "accounts": ACCOUNT_FIELDS,
    "proxies": PROXY_FIELDS,
}
_MAX_TOKENS = 4000


def _normalize_column(name: str) -> str:
    """Chuẩn hoá `column`."""
    return "".join(ch for ch in name.strip().lower() if ch.isalnum() or ch == "_")


def _format_columns(format_hint: str, aliases: dict[str, str]) -> list[str | None] | None:
    """Dòng tiêu đề phân cách bằng pipe/tab/chấm phẩy như ID|PASS|MAIL|COOKIE. Trả về None
    nếu đây là văn bản mô tả tự do, vẫn cần AI."""
    hint = format_hint.strip()
    separator = "|" if "|" in hint else ("\t" if "\t" in hint else (";" if ";" in hint else None))

    if separator is None:
        return None
    parts = [p.strip() for p in hint.split(separator)]

    if len(parts) < 2:
        return None
    mapped: list[str | None] = []
    seen: set[str] = set()
    known = 0

    for part in parts:
        field = aliases.get(_normalize_column(part))

        if field and field not in seen:
            mapped.append(field)
            seen.add(field)
            known += 1
        else:
            mapped.append(None)

    if known < 2:
        return None

    return mapped


def _line_separator(format_hint: str) -> str:
    if "|" in format_hint:
        return "|"

    if "\t" in format_hint:
        return "\t"

    return ";"


def parse_delimited(target: ImportTarget, format_hint: str, content: str) -> list[dict[str, Any]] | None:
    """Phân tích trực tiếp dữ liệu theo cột phân tách khi nhận diện được định dạng, không cần gọi AI.

    Returns:
        Danh sách kết quả hoặc `None` khi không tạo được kết quả.
    """
    aliases = _ACCOUNT_ALIASES if target == "accounts" else _PROXY_ALIASES
    columns = _format_columns(format_hint, aliases)

    if columns is None:
        return None
    fields = _FIELDS[target]
    sep = _line_separator(format_hint)
    rows: list[dict[str, Any]] = []
    width = len(columns)

    for line_no, raw_line in enumerate(content.splitlines(), start=1):
        line = raw_line.strip()

        if not line:
            continue
        cells = line.split(sep)

        if len(cells) < 2:
            continue
        # Dòng có nhiều trường hơn FORMAT: báo người nhập thêm tên cột thay vì dồn phần thừa vào cột cuối.
        extra = [cell for cell in cells[width:] if cell.strip()]

        if extra:
            raise ValueError(
                f"Line {line_no} has {len(cells)} fields but FORMAT only has {width} columns ({format_hint.strip()}); "
                f"add names for the remaining columns to FORMAT (any name works for unused columns, e.g. BO_QUA)"
            )
        row: dict[str, Any] = {f: "" for f in fields}

        if target == "proxies":
            row["login_use_proxy"] = False

        for i, field in enumerate(columns):
            if field is None or i >= len(cells):
                continue
            row[field] = cells[i].strip()
        key = "account_id" if target == "accounts" else "proxy_url"

        if not row.get(key):
            continue
        rows.append(row)

    return rows or None


async def parse_import(target: ImportTarget, format_hint: str, content: str) -> list[dict[str, Any]]:
    """Trả về các dòng ứng viên - xem docstring module để biết vì sao hàm này không bao
    giờ tự ghi vào DB. Raise với mọi thứ không parse được thành JSON hoặc không phải
    mảng JSON; bên gọi (app/api/routes/settings/importing.py) đổi lỗi đó thành 4xx, yêu cầu
    người vận hành chỉnh FORMAT hoặc chia CONTENT thành lô nhỏ hơn, thay vì âm thầm
    trả về rỗng."""
    local = parse_delimited(target, format_hint, content)

    if local is not None:
        logger.info("import_parsed", target=target, row_count=len(local), source="delimited")

        return local

    system_prompt = _SYSTEM_PROMPTS[target]
    user_prompt = f"FORMAT:\n{format_hint.strip()}\n\nCONTENT:\n{content.strip()}"
    response = await call_llm(
        task=f"import_{target}",
        system_prompt=system_prompt,
        user_prompt=user_prompt,
        max_tokens=_MAX_TOKENS,
        force=True,
    )
    parsed = parse_json_response(response)

    if not isinstance(parsed, list):
        raise TypeError(f"Expected a JSON array of rows, got {type(parsed).__name__}")

    fields = _FIELDS[target]
    rows: list[dict[str, Any]] = []

    for item in parsed:
        if not isinstance(item, dict):
            continue
        row: dict[str, Any] = {f: str(item.get(f) or "") for f in fields}

        if target == "proxies":
            row["login_use_proxy"] = bool(item.get("login_use_proxy", False))
        rows.append(row)

    logger.info("import_parsed", target=target, row_count=len(rows), source="ai")

    return rows

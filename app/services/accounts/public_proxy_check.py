"""Kiểm tra proxy công khai mà proxy_settings đang trỏ tới (bình luận ẩn danh + dò Doc ID Facebook).

Sự cố 21/12/2026: proxy_settings vẫn trỏ tới proxy #43 / #54 đã bị xoá khi nhập lại danh sách proxy, spider-hub giữ hàng đợi
bình luận công khai nhiều ngày mà không ai biết. Module này là nguồn duy nhất của quy tắc "proxy công khai hợp lệ" (khớp với
spider-hub: spiders/facebook/auth/http_refresh.public_proxy), dùng ở 4 chỗ: lưu cài đặt, xoá proxy, GET cài đặt và cron cảnh báo.

Không bao giờ trả về / log username, password hay proxy_url - chỉ id và tên khoá.
"""

from __future__ import annotations

import hashlib
from typing import Any

from app.clients.utils.telegram import send_telegram_message
from app.core.constants import META_PLATFORMS
from app.core.logging import get_logger
from app.repositories.d1.config import d1_accounts
from app.services.accounts.config_db import proxy_settings as proxy_settings_db

logger = get_logger(__name__)

# Ba khoá của proxy_settings trỏ tới proxy công khai.
KEY_SINGLE = "public_comments_proxy_id"
KEY_LIST = "public_comments_proxy_ids"
KEY_DISCOVERY = "fb_public_discovery_proxy_id"
PUBLIC_PROXY_KEYS = (KEY_SINGLE, KEY_LIST, KEY_DISCOVERY)

PUBLIC_PLATFORM = "public"
# Khớp MAX_PUBLIC_COMMENT_WORKERS của spider-hub.
MAX_LIST_IDS = 8

CODE_MISSING = "missing"
CODE_DISABLED = "disabled"
CODE_WRONG_PLATFORM = "wrong_platform"
CODE_SHARED_WITH_META = "shared_with_meta"

# Mã làm spider-hub hỏng ngay (không có dòng / dùng chung đường ra với tài khoản Meta): lưu cài đặt mới bị từ chối.
BLOCKING_CODES = (CODE_MISSING, CODE_SHARED_WITH_META)

# Câu tiếng Việt cho log / Telegram; {proxy_id} và {key} được chèn vào.
_MESSAGES_VI = {
    CODE_MISSING: "Proxy #{proxy_id} (cài đặt {key}) không tồn tại - có thể đã bị xoá khi nhập lại danh sách proxy",
    CODE_DISABLED: "Proxy #{proxy_id} (cài đặt {key}) đang tắt",
    CODE_WRONG_PLATFORM: "Proxy #{proxy_id} (cài đặt {key}) không thuộc nền tảng public",
    CODE_SHARED_WITH_META: "Proxy #{proxy_id} (cài đặt {key}) dùng chung địa chỉ với proxy facebook/threads nên spider-hub từ chối",
}


def _problem(key: str, proxy_id: int, code: str) -> dict[str, Any]:
    """Một vấn đề có cấu trúc: khoá cài đặt, id proxy, mã lỗi và câu tiếng Việt."""

    return {
        "key": key,
        "proxy_id": proxy_id,
        "code": code,
        "message": _MESSAGES_VI[code].format(proxy_id=proxy_id, key=key),
    }


def parse_proxy_ids(raw: Any) -> list[int]:
    """Các id số nguyên trong chuỗi "42,43" (bỏ phần tử không phải số, trùng lặp), tối đa MAX_LIST_IDS - giống spider-hub."""
    ids: list[int] = []

    for part in str(raw or "").replace(";", ",").split(","):
        part = part.strip()

        if part.isascii() and part.isdigit() and int(part) not in ids:
            ids.append(int(part))

    return ids[:MAX_LIST_IDS]


def referenced_ids(values: dict[str, Any]) -> list[tuple[str, int]]:
    """Cặp (khoá, id proxy) mà cài đặt đang dùng. Khi danh sách public_comments_proxy_ids có giá trị thì spider-hub bỏ qua
    public_comments_proxy_id nên không kiểm tra khoá đó (tránh cảnh báo giả từ giá trị mặc định)."""
    pairs: list[tuple[str, int]] = []
    list_ids = parse_proxy_ids(values.get(KEY_LIST))

    if not list_ids:
        single = _as_int(values.get(KEY_SINGLE))

        if single is not None:
            pairs.append((KEY_SINGLE, single))

    for proxy_id in list_ids:
        pairs.append((KEY_LIST, proxy_id))
    discovery = _as_int(values.get(KEY_DISCOVERY))

    if discovery is not None:
        pairs.append((KEY_DISCOVERY, discovery))

    return pairs


def _as_int(value: Any) -> int | None:
    if isinstance(value, bool):
        return None

    try:
        number = int(value)
    except TypeError, ValueError:
        return None

    return number if number > 0 else None


def find_problems(values: dict[str, Any], proxies: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Đối chiếu các id proxy công khai trong `values` (giá trị hiệu lực của proxy_settings) với danh sách `proxies` (dòng
    platform_proxies). Hàm thuần, không đụng DB."""
    by_id = {int(row["id"]): row for row in proxies}
    meta_urls = {row["proxy_url"] for row in proxies if row.get("platform") in META_PLATFORMS and row.get("proxy_url")}
    problems: list[dict[str, Any]] = []

    for key, proxy_id in referenced_ids(values):
        row = by_id.get(proxy_id)

        if row is None:
            problems.append(_problem(key, proxy_id, CODE_MISSING))
            continue

        if not row.get("enabled"):
            problems.append(_problem(key, proxy_id, CODE_DISABLED))

        if row.get("platform") != PUBLIC_PLATFORM:
            problems.append(_problem(key, proxy_id, CODE_WRONG_PLATFORM))

        if row.get("proxy_url") in meta_urls:
            problems.append(_problem(key, proxy_id, CODE_SHARED_WITH_META))

    return problems


async def current_problems(stored: dict[str, Any] | None = None) -> list[dict[str, Any]]:
    """Vấn đề của proxy_settings đang lưu (hoặc `stored` nếu truyền vào) so với bảng platform_proxies hiện tại."""

    if stored is None:
        stored = (await proxy_settings_db.get_proxy_settings()).get("settings")
    values = proxy_settings_db.merge_proxy_settings(stored)

    return find_problems(values, await d1_accounts.list_proxies())


async def problems_for_new_settings(new_values: dict[str, Any]) -> list[dict[str, Any]]:
    """Vấn đề CHẶN (BLOCKING_CODES) của cài đặt sắp lưu, chỉ tính khoá mà giá trị đổi so với bản đang lưu - để giá trị cũ đã
    hỏng sẵn không chặn người vận hành lưu một cài đặt khác (nó vẫn hiện trong `warnings`)."""
    stored = (await proxy_settings_db.get_proxy_settings()).get("settings")
    old_values = proxy_settings_db.merge_proxy_settings(stored)
    changed = {key for key in PUBLIC_PROXY_KEYS if new_values.get(key) != old_values.get(key)}

    if not changed:
        return []
    problems = find_problems(new_values, await d1_accounts.list_proxies())

    return [p for p in problems if p["key"] in changed and p["code"] in BLOCKING_CODES]


async def settings_referencing(proxy_id: int) -> list[str]:
    """Khoá proxy_settings đang trỏ tới `proxy_id` (để chặn xoá / cảnh báo khi nhập lại)."""
    stored = (await proxy_settings_db.get_proxy_settings()).get("settings")
    values = proxy_settings_db.merge_proxy_settings(stored)
    keys: list[str] = []

    for key, referenced in referenced_ids(values):
        if referenced == proxy_id and key not in keys:
            keys.append(key)

    return keys


def problem_signature(problems: list[dict[str, Any]]) -> str:
    """Dấu vân tay ngắn của một tập vấn đề (khoá + id + mã), dùng để chống gửi lặp cảnh báo."""
    raw = "|".join(sorted(f"{p['key']}:{p['proxy_id']}:{p['code']}" for p in problems))

    return hashlib.sha1(raw.encode("utf-8"), usedforsecurity=False).hexdigest()[:12]


def alert_text(problems: list[dict[str, Any]]) -> str:
    """Nội dung cảnh báo Telegram (tiếng Anh như các cảnh báo khác): chỉ id proxy + mã, không có thông tin đăng nhập."""
    lines = [f"- {p['key']}: proxy #{p['proxy_id']} ({p['code']})" for p in problems]

    return (
        "⚠️ Public proxy settings are invalid - the anonymous Facebook comment queue may be held:\n"
        + "\n".join(lines)
        + "\nFix it in the dashboard: Settings > Proxy."
    )


async def alert(problems: list[dict[str, Any]]) -> None:
    """Log lỗi + gửi Telegram cho một tập vấn đề (người gọi đã chống gửi lặp)."""
    logger.error(
        "public_proxy_settings_invalid",
        count=len(problems),
        problems=[{"key": p["key"], "proxy_id": p["proxy_id"], "code": p["code"]} for p in problems],
    )
    await send_telegram_message(alert_text(problems))

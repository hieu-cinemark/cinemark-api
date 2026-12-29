"""Từ khoá nhiều hashtag (hàm thuần): "#HuyetThong #QuachNgocNgoan" nghĩa là bài phải có ĐỦ mọi hashtag (tên phim VÀ tên
diễn viên). Quy ước dùng chung với spider-hub: tách theo khoảng trắng và "+", phải có từ hai phần trở lên và MỌI phần đều mở
đầu bằng "#"; phần chuẩn hoá ra rỗng thì bỏ, còn dưới hai thì không tính. Mọi từ khoá khác ("#Huyết Thống",
"#HuyetThong+Quach Ngoc Ngoan") giữ nguyên cách xử lý cũ."""

from __future__ import annotations

import re
import unicodedata
from typing import Any

from app.core.text import fold_vietnamese

_TAG_SPLIT_RE = re.compile(r"[\s+]+")
_TEXT_TAG_RE = re.compile(r"#(\w+)")


def normalize_hashtag(tag: str | None) -> str:
    """Dạng so khớp của một hashtag: chữ thường, bỏ dấu tiếng Việt, đ thành d, chỉ giữ a-z và 0-9."""

    return re.sub(r"[^a-z0-9]", "", fold_vietnamese(tag))


def keyword_hashtags(keyword: str | None) -> list[str]:
    """Các hashtag (giữ nguyên dấu, không có "#") của một từ khoá NHIỀU hashtag; mọi từ khoá khác thì danh sách rỗng."""
    tokens = []

    for token in _TAG_SPLIT_RE.split(str(keyword or "").strip()):
        if token:
            tokens.append(token)

    if len(tokens) < 2:
        return []
    tags = []

    for token in tokens:
        if not token.startswith("#"):
            return []
        tag = token.lstrip("#")

        if normalize_hashtag(tag):
            tags.append(tag)

    if len(tags) < 2:
        return []

    return tags


def is_multi_hashtag(keyword: str | None) -> bool:
    """Từ khoá có từ hai hashtag trở lên không."""

    return bool(keyword_hashtags(keyword))


def query_hashtag(keyword: str, chosen: str | None = None) -> str:
    """Hashtag đem đi hỏi nền tảng (mỗi lần chỉ hỏi được một). Từ khoá một hashtag: chính nó. Từ khoá nhiều hashtag: `chosen`
    nếu đúng là một hashtag của từ khoá, không thì hashtag đầu tiên.

    Args:
        keyword: Từ khoá đã cấu hình.
        chosen: Hashtag đã chọn từ trước (mặc định `None`).
    """
    tags = keyword_hashtags(keyword)

    if not tags:
        return str(keyword).lstrip("#")

    if chosen in tags:
        return chosen

    return tags[0]


def text_hashtags(text: str | None) -> set[str]:
    """Các hashtag viết trong văn bản, ở dạng so khớp."""
    found = set()

    for tag in _TEXT_TAG_RE.findall(unicodedata.normalize("NFC", text or "")):
        found.add(normalize_hashtag(tag))
    found.discard("")

    return found


def video_hashtags(video: dict[str, Any]) -> set[str]:
    """Mọi hashtag (dạng so khớp) của một video TikTok dạng gốc: text_extra, cha_list / challenges và "#..." trong mô tả."""
    found = text_hashtags(video.get("desc"))

    for extra in [*(video.get("text_extra") or []), *(video.get("textExtra") or [])]:
        if isinstance(extra, dict):
            found.add(normalize_hashtag(extra.get("hashtag_name") or extra.get("hashtagName")))

    for challenge in [*(video.get("cha_list") or []), *(video.get("challenges") or [])]:
        if isinstance(challenge, dict):
            found.add(normalize_hashtag(challenge.get("cha_name") or challenge.get("title")))
    found.discard("")

    return found


def has_all_hashtags(keyword: str | None, found: set[str]) -> bool:
    """`found` (hashtag dạng so khớp) có đủ mọi hashtag của từ khoá không. Từ khoá không phải nhiều hashtag thì False."""
    tags = keyword_hashtags(keyword)

    if not tags:
        return False

    for tag in tags:
        if normalize_hashtag(tag) not in found:
            return False

    return True

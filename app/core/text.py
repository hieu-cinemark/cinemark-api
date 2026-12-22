"""Chuẩn hoá văn bản tiếng Việt dùng chung toàn hệ thống."""

from __future__ import annotations

import unicodedata
from collections.abc import Iterable


def strip_vietnamese(text: str | None) -> str:
    """Bỏ dấu tiếng Việt (NFD) và chuyển đ/Đ -> d/D, giữ nguyên hoa/thường và khoảng trắng.

    Args:
        text: Văn bản đầu vào.
    """

    if not text:
        return ""
    decomposed = unicodedata.normalize("NFD", text)
    without_marks = "".join(ch for ch in decomposed if not unicodedata.combining(ch))

    return without_marks.replace("đ", "d").replace("Đ", "D")


def fold_vietnamese(text: str | None) -> str:
    """Bỏ dấu tiếng Việt và chuyển về chữ thường.

    Args:
        text: Văn bản đầu vào.
    """

    return strip_vietnamese(text).lower()


def words_contain_compact(words: list[str], compact: str) -> bool:
    """Các từ LIÊN TIẾP trong `words` ghép lại đúng bằng `compact` (đầu và cuối đúng ranh giới từ); cho phép kéo dài chữ cuối
    kiểu nói ("Bò Sữa Bayyyy"). Dùng chung cho so khớp bỏ dấu (contains_compact) và giữ dấu (relevance_rules).

    Args:
        words: Các từ của bài, đã cùng dạng chuẩn hoá với `compact`.
        compact: Cụm cần tìm, viết liền.
    """

    for start in range(len(words)):
        if not compact.startswith(words[start]):
            continue
        built = ""

        for word in words[start:]:
            built += word

            if built == compact:
                return True

            # Kéo dài chữ cuối kiểu nói ("Bò Sữa Bayyyy", "NGƯỜIIIII") vẫn là tên phim.
            if built.startswith(compact) and not built[len(compact) :].strip(compact[-1]):
                return True

            if not compact.startswith(built):
                break

    return False


def contains_compact(spaced: str, compact: str, tags: Iterable[str] = ()) -> bool:
    """Dạng viết liền `compact` (đã bỏ dấu, bỏ khoảng trắng) có trong bài và KHÔNG bắt đầu/kết thúc giữa một từ.

    Trước 22/12/2026 các luật so chuỗi con trên văn bản đã bỏ hết khoảng trắng nên "đạt doanh" -> "datdoanh" chứa "datdo"
    (phim "Đất Đỏ"). Giờ chỉ khớp khi: (1) các từ LIÊN TIẾP của bài (`spaced` = normalize_title) ghép lại đúng bằng `compact`,
    đầu và cuối đúng ranh giới từ; hoặc (2) `compact` nằm trong một hashtag (`tags` = extract_hashtags - hashtag vốn viết dính
    liền: #datdo, #phimdatdo, #datdomovie).

    Args:
        spaced: Văn bản đã normalize_title (các từ cách nhau một dấu cách).
        compact: Cụm cần tìm, viết liền không dấu.
        tags: Các hashtag của bài ở dạng viết liền (extract_hashtags).
    """

    if not compact:
        return False

    if words_contain_compact(spaced.split(), compact):
        return True

    for tag in tags:
        if compact in tag:
            return True

    return False

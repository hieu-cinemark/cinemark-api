"""Khối "thông tin phim" chèn vào prompt (đạo diễn, diễn viên, nhà phát hành, logline, ngày ra rạp).

Giúp AI nhận ra tên người, nhân vật và biết phim đã chiếu hay chưa. Cột `cast` có thể là mảng JSON hoặc chuỗi "A, B";
`cast_list` đọc được cả hai.
"""

from __future__ import annotations

import re
from typing import Any

from app.core.jsonutil import loads_or_none

_SPLIT = re.compile(r"[,;\n]+")


def cast_list(raw: Any) -> list[str]:
    """Mảng JSON hoặc chuỗi "A, B; C" -> ["A", "B", "C"], bỏ "..." và phần tử rỗng, giữ thứ tự, không trùng.

    Args:
        raw: Giá trị thô từ nguồn dữ liệu.
    """

    if raw is None:
        return []

    if isinstance(raw, list):
        items: list[Any] = raw
    else:
        text = str(raw).strip()
        parsed = loads_or_none(text, source="movie_context.cast") if text else []
        items = parsed if isinstance(parsed, list) else _SPLIT.split(text)
    result: list[str] = []

    for item in items:
        name = str(item).strip().strip(".…").strip()

        if name and name not in result:
            result.append(name)

    return result


# Nhãn từng dòng của khối thông tin phim. Bản tiếng Việt dùng cho prompt LLM; bản tiếng Anh giữ nguyên cho spider-hub vì
# spider-hub (social_crawler/clients/ai.py `_film_names`) đọc các nhãn "target film", "director", "cast" và đuôi "(+N more)".
VI_LABELS = {
    "title": "PHIM MỤC TIÊU",
    "released_at": "Ngày khởi chiếu",
    "premiere_date": "Ngày chiếu sớm (suất chiếu sớm)",
    "director": "Đạo diễn",
    "cast": "Diễn viên",
    "distributor": "Nhà phát hành",
    "logline": "Tóm tắt",
}
SPIDER_LABELS = {
    "title": "TARGET FILM",
    "released_at": "Release date",
    "premiere_date": "Early screening (premiere) date",
    "director": "Director",
    "cast": "Cast",
    "distributor": "Distributor",
    "logline": "Logline",
}


def _build_block(
    movie: dict[str, Any], labels: dict[str, str], more_text: str, logline_chars: int, max_cast: int
) -> str:
    """Dựng `block`."""
    lines = [f"{labels['title']}: {movie.get('title') or ''}"]

    if movie.get("released_at"):
        lines.append(f"{labels['released_at']}: {str(movie['released_at'])[:10]}")

    if movie.get("premiere_date"):
        lines.append(f"{labels['premiere_date']}: {str(movie['premiere_date'])[:10]}")

    if movie.get("director"):
        lines.append(f"{labels['director']}: {str(movie['director'])[:200]}")
    cast = cast_list(movie.get("cast"))

    if cast:
        more = more_text.format(count=len(cast) - max_cast) if len(cast) > max_cast else ""
        lines.append(f"{labels['cast']}: {', '.join(cast[:max_cast])}{more}")

    if movie.get("distributor"):
        lines.append(f"{labels['distributor']}: {str(movie['distributor'])[:200]}")
    logline = " ".join(str(movie.get("description") or "").split())

    if logline and logline_chars:
        if len(logline) > logline_chars:
            logline = logline[:logline_chars].rstrip() + "…"
        lines.append(f"{labels['logline']}: {logline}")

    return "\n".join(lines)


def movie_context_block(movie: dict[str, Any], *, logline_chars: int = 400, max_cast: int = 12) -> str:
    """Các dòng "Nhãn: giá trị" (tiếng Việt) mô tả phim, bỏ dòng nào không có dữ liệu. Dòng đầu luôn là tên phim."""

    return _build_block(movie, VI_LABELS, " (+{count} người nữa)", logline_chars, max_cast)


def movie_context_block_for_spider(movie: dict[str, Any], *, logline_chars: int = 400, max_cast: int = 12) -> str:
    """Cùng nội dung nhưng nhãn tiếng Anh như cũ, gửi sang spider-hub qua Kafka (spider-hub parse các nhãn này)."""

    return _build_block(movie, SPIDER_LABELS, " (+{count} more)", logline_chars, max_cast)

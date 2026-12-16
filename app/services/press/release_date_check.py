"""Đối chiếu ngày chiếu của phim đang theo dõi với TMDB (vùng VN). Chỉ gợi ý để người dùng kiểm tra, không sửa dữ liệu.

Ghép phim theo tên (giữ nguyên dấu): tên TMDB (tiếng Việt hoặc tên gốc) phải trùng tên của mình, và năm chiếu lệch không quá
một năm - thà báo "không tìm thấy" còn hơn đối chiếu nhầm phim khác trùng tên.
"""

from __future__ import annotations

import asyncio
import re
import unicodedata
from datetime import date
from typing import Any

from app.clients.connectors import tmdb
from app.core.errors import UpstreamError

THEATRICAL = (2, 3)
PREMIERE = 1
_CONCURRENCY = 5


def title_key(title: str | None) -> str:
    """Khoá so tên: bỏ phần trong ngoặc, dấu câu, khoảng trắng; không phân biệt hoa thường; GIỮ dấu tiếng Việt.

    Args:
        title: Tiêu đề của mục đang xử lý.
    """
    text = unicodedata.normalize("NFC", str(title or "")).casefold()

    return re.sub(r"[\W_]+", "", re.sub(r"\(.*?\)", " ", text))


def search_text(title: str) -> str:
    """Tìm kiếm văn bản.

    Args:
        title: Tiêu đề của mục đang xử lý.
    """
    return re.sub(r"\(.*?\)", " ", title).strip() or title


def pick_match(results: list[dict[str, Any]], title: str, released_at: date) -> dict[str, Any] | None:
    """Phim TMDB trùng tên và gần ngày chiếu nhất (năm lệch tối đa 1).

    Returns:
        Bản ghi đã xử lý hoặc `None` khi không tạo được kết quả.
    """
    wanted = title_key(title)
    candidates = []

    for movie in results:
        if wanted not in (title_key(movie.get("title")), title_key(movie.get("original_title"))):
            continue

        try:
            found = date.fromisoformat(str(movie.get("release_date") or "")[:10])
        except ValueError:
            continue  # TMDB chưa có ngày chiếu: không đủ để ghép phim

        if abs(found.year - released_at.year) <= 1:
            candidates.append((abs((found - released_at).days), movie))

    return min(candidates, key=lambda item: item[0])[1] if candidates else None


def judge(ours: date, dates: list[dict[str, Any]]) -> dict[str, Any]:
    """match: trùng một ngày ra rạp. premiere: ngày của mình là ngày công chiếu / suất sớm. mismatch: khác cả hai.
    no_vn_date: TMDB chưa có ngày ra rạp ở VN."""
    theatrical = sorted({item["date"] for item in dates if item["type"] in THEATRICAL})
    premieres = sorted({item["date"] for item in dates if item["type"] == PREMIERE})
    mine = ours.isoformat()

    if mine in theatrical:
        status = "match"
    elif mine in premieres:
        status = "premiere"
    elif theatrical:
        status = "mismatch"
    else:
        status = "no_vn_date"

    return {"status": status, "theatrical": theatrical, "premieres": premieres}


async def check(movies: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """`movies`: [{id, title, released_at (date)}]. Một phim lỗi TMDB chỉ làm phim đó thành "error"."""
    gate = asyncio.Semaphore(_CONCURRENCY)

    async def one(movie: dict[str, Any]) -> dict[str, Any]:
        base = {"id": movie["id"], "title": movie["title"], "released_at": movie["released_at"].isoformat()}
        empty = {"tmdb_id": None, "theatrical": [], "premieres": []}
        async with gate:
            try:
                found = await tmdb.search(search_text(movie["title"]))
                match = pick_match(found["results"], movie["title"], movie["released_at"])
                if not match:
                    return {**base, **empty, "status": "not_found"}
                verdict = judge(movie["released_at"], await tmdb.release_dates(match["id"]))
            except UpstreamError:
                return {**base, **empty, "status": "error"}

        return {**base, "tmdb_id": match["id"], **verdict}

    return list(await asyncio.gather(*(one(movie) for movie in movies)))

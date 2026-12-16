"""Lấy tiếp các trang kết quả Google cho khối "Góc nhìn sau công chiếu".

Bản tin lưu trong D1 mới có trang đầu của mỗi nguồn (Google Search + Google News Light).
Module này gọi tiếp các trang sau và trả về phần bài MỚI, đánh số nguồn tiếp nối
bản đang lưu để số [1], [2] của Cinemark AI không bị lệch.
"""

import asyncio

from app.core.errors import AppError, NotFoundError, UpstreamError
from app.core.logging import get_logger
from app.repositories.d1.reports import press_reviews
from app.schemas.research import GoogleNewsRequest
from app.services.press import google_news, groups, relevance

logger = get_logger(__name__)

PAGE_SIZE = 10
MAX_PAGES = 6


def _params(base: dict, start: int) -> GoogleNewsRequest:
    """Dựng lại tham số tìm của trang đầu, chỉ đổi vị trí bắt đầu."""

    return GoogleNewsRequest(
        q=str(base.get("q") or ""),
        gl=str(base.get("gl") or "vn"),
        hl=str(base.get("hl") or "vi"),
        device=str(base.get("device") or "desktop"),
        start=start,
        no_cache=False,
    )


def _merge(existing: list[dict], incoming: list[dict], start_index: int) -> tuple[list[dict], list[dict], int]:
    """Ghép bài mới vào danh sách cũ.

    Trả về (danh sách đã gộp, danh sách chỉ gồm bài MỚI, số nguồn cuối cùng).
    Bài trùng link với bản đang lưu hoặc với trang trước bị bỏ qua.
    """
    seen = {groups.identity(item) for item in existing}
    merged = list(existing)
    added: list[dict] = []
    index = start_index

    for item in incoming:
        key = groups.identity(item)

        if not key or key in seen:
            continue
        seen.add(key)
        index += 1
        numbered = {**item, "source_index": index}
        merged.append(numbered)
        added.append(numbered)

    return merged, added, index


async def _empty() -> dict:
    """Nguồn đã hết trang: không gọi nữa."""

    return {}


async def _web_page(movie_id: str, params: GoogleNewsRequest) -> dict | None:
    """Một trang kết quả web (SearXNG tự host, hoặc SerpApi). None khi lỗi (SearXNG không chạy, hết quota, quá giờ): khi đó
    chỉ ngừng lật phần kết quả web, phần tin báo (Google News RSS, miễn phí) vẫn lật tiếp.

    Args:
        movie_id: Mã định danh phim.
        params: Các tham số kèm theo.
    """

    try:
        return await google_news.search_web(params)
    except AppError as exc:
        logger.warning("press_web_page_failed", movie_id=movie_id, start=params.start, error=exc)

        return None


def _has_next(data: dict) -> bool:
    """Còn trang kế tiếp (SerpApi, hoặc RSS còn bài - google_news.search_rss) thì mới đáng gọi tiếp.

    Returns:
        `True` khi điều kiện được thoả mãn, `False` trong trường hợp còn lại.
    """
    pagination = data.get("serpapi_pagination") or {}

    return bool(pagination.get("next_link"))


async def more_pages(movie_id: str, page: int, max_pages: int = MAX_PAGES, source_offset: int = 0) -> dict:
    """Trả về các bài MỚI của các trang kế tiếp (bắt đầu từ trang `page`, 1 = trang đầu).

    `hasMore` cho biết còn trang nữa không, để frontend gọi tiếp tới khi hết kết quả.
    `source_offset` là số bài đã giao ở các lượt trước, dùng để đánh số nguồn tiếp nối
    mà không phải tải lại các trang đã đọc.
    """
    snapshot = await press_reviews.load(movie_id)

    if not snapshot:
        raise NotFoundError("No press edition available to load more from", error_code="press_edition_missing")
    data = snapshot["data"]
    movie_title = str((data.get("analysis_input") or {}).get("movieTitle") or "")
    web_base = data.get("search_parameters") or {}
    news_base = data.get("news_search_parameters") or {}

    if not web_base.get("q") and not news_base.get("q"):
        raise UpstreamError(
            "The current press edition has no stored search query, so more pages cannot be loaded",
            error_code="press_query_missing",
        )

    organic = groups.flatten(data.get("organic_results", []))
    press = groups.flatten(data.get("news_results", []))
    all_sources = data.get("sources", []) or []
    next_index = max((int(item.get("source_index") or 0) for item in all_sources), default=0)
    # Số bài đã giao ở các lượt trước: nguồn tiếp nối phải đánh số sau cả phần đó.
    next_index += max(0, source_offset)

    added_organic: list[dict] = []
    added_press: list[dict] = []
    pages_read = 0
    # Mỗi trang là 2 lượt SerpApi trả phí và endpoint gọi được bằng GET: kẹp số trang, không tin tham số query.
    pages = min(max(1, max_pages), MAX_PAGES)
    # Nguồn nào đã báo hết trang thì thôi gọi nguồn đó (trước đây vẫn gọi cả hai tới khi CẢ HAI hết).
    # Bản tin không có phần Google Search (không key SerpApi) thì chỉ lật phần tin báo.
    web_more, news_more = bool(web_base.get("q")), bool(news_base.get("q"))

    for offset in range(max(1, page) - 1, max(1, page) - 1 + pages):
        start = offset * PAGE_SIZE
        web_data, news_data = await asyncio.gather(
            _web_page(movie_id, _params(web_base, start)) if web_more else _empty(),
            google_news.search(_params(news_base, start)) if news_more else _empty(),
        )
        web_failed = web_data is None
        web_data = web_data or {}
        web_items = groups.flatten(web_data.get("organic_results", []))
        news_items = groups.flatten(news_data.get("news_results", []))

        if movie_title:  # trang sau cũng phải đúng phim
            since = data.get("relevance_since")
            web_items = await relevance.keep_relevant(movie_title, web_items, since=since)
            news_items = await relevance.keep_relevant(movie_title, news_items, since=since)
        organic, new_organic, next_index = _merge(organic, web_items, next_index)
        press, new_press, next_index = _merge(press, news_items, next_index)
        added_organic.extend(new_organic)
        added_press.extend(new_press)
        pages_read += 1
        web_more = web_more and not web_failed and _has_next(web_data)
        news_more = news_more and _has_next(news_data)

        if not (web_more or news_more):
            break
    has_more = web_more or news_more

    return {
        "movieId": movie_id,
        "pagesRead": pages_read,
        "hasMore": has_more,
        "organic_results": added_organic,
        "news_results": added_press,
    }

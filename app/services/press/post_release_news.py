"""Lấy tin sau công chiếu mỗi 72 giờ và lưu D1. Worker đọc/phân tích trực tiếp từ DB."""

import asyncio
import uuid
from datetime import UTC, date, datetime, timedelta

from sqlalchemy import select

from app.clients.databases.d1 import d1_strict
from app.clients.databases.redis import REDIS_KEY_PREFIX, get_redis_client
from app.core.config import settings
from app.core.errors import ConflictError, NotFoundError, UpstreamError, ValidationError
from app.core.logging import get_logger
from app.core.time import VN_TZ
from app.repositories.d1.reports import press_reviews
from app.repositories.d1.sql import d1_exec
from app.repositories.d1.tables import movies
from app.schemas.research import GoogleNewsRequest
from app.services.press import google_news, groups, news_articles, relevance

logger = get_logger(__name__)
INTERVAL = timedelta(days=3)
MIN_NEWS_ON_TOPIC = 5
EXTRA_NEWS_PAGES = 3
PREFIX = REDIS_KEY_PREFIX + "post_release_news:v2:"
UNLOCK = "if redis.call('get', KEYS[1]) == ARGV[1] then return redis.call('del', KEYS[1]) else return 0 end"


def now() -> datetime:
    return datetime.now(UTC)


def released(value: str | None) -> bool:
    try:
        return bool(value) and date.fromisoformat(value[:10]) <= now().astimezone(VN_TZ).date()
    except ValueError, TypeError:
        return False


async def movie_for_news(movie_id: str) -> dict:
    """Lấy thông tin phim phục vụ việc tổng hợp tin sau công chiếu.

    Args:
        movie_id: Mã định danh phim.
    """
    with d1_strict():
        rows = await d1_exec(
            select(movies.c.id, movies.c.title, movies.c.released_at, movies.c.enabled)
            .where(movies.c.id == movie_id)
            .limit(1)
        )

    if not rows:
        raise NotFoundError("Movie not found", error_code="movie_not_found")
    movie = rows[0]

    if not movie.get("enabled") or not released(movie.get("released_at")):
        raise ValidationError(
            "News is only available for released movies that are being tracked", error_code="news_not_released"
        )

    return movie


async def cached(movie_id: str) -> dict | None:
    return await press_reviews.load(movie_id)


async def read_news(movie_id: str) -> dict | None:
    """Đọc `news`.

    Args:
        movie_id: Mã định danh phim.

    Returns:
        Bản ghi đã xử lý hoặc `None` khi không tạo được kết quả.
    """
    await movie_for_news(movie_id)

    return await cached(movie_id)


async def refresh_news(movie_id: str, *, force: bool = False) -> dict:
    """Lấy (hoặc dùng lại) tin sau công chiếu của một phim và lưu D1. Khoá Redis chống chạy trùng (đang có người chạy
    thì trả bản cache, không có thì `ConflictError`). Còn hạn (`nextRefreshAt`) và đúng phiên bản nhóm thì trả
    cache (bổ sung trích nội dung bài nếu bản cũ chưa có); `force=True` hoặc hết hạn thì tải lại, nhóm bài và lưu
    snapshot mới."""
    movie = await movie_for_news(movie_id)
    cache = get_redis_client()
    owner = uuid.uuid4().hex
    lock = PREFIX + movie_id + ":lock"

    if not await cache.set(lock, owner, nx=True, ex=600):
        old = await cached(movie_id)

        if old:
            return old
        raise ConflictError(
            "News for this movie is already loading; try again later", error_code="news_already_loading"
        )
    old = None

    try:
        old = await cached(movie_id)

        if (
            not force
            and old
            and old["data"].get("groups_version") == groups.GROUPS_VERSION
            and datetime.fromisoformat(old["nextRefreshAt"]) > now()
        ):
            if old["data"].get("extraction_version") != 1:
                previous_id = old["snapshotId"]
                old["data"]["analysis_sources"] = old["data"].get("analysis_sources", [])[: news_articles.MAX_ARTICLES]
                await news_articles.enrich(old["data"]["analysis_sources"])
                groups.sync_enriched(old["data"])
                old["data"]["analysis_input"] = news_articles.analysis_input(
                    movie["title"], old["data"]["analysis_sources"]
                )
                old["data"]["extraction_version"] = 1
                old["snapshotId"] = uuid.uuid4().hex
                old["analysis"] = None
                await press_reviews.update_extracted(old, previous_id)
                return await cached(movie_id) or old
            return old

        if not force and await cache.get(PREFIX + movie_id + ":retry"):
            if old:
                return old
            raise UpstreamError(
                "The previous news fetch did not succeed; try again later", error_code="news_fetch_failed"
            )
        # Giãn retry khi quota/mạng lỗi, không gọi lại ở mỗi nhịp scheduler.
        await cache.set(PREFIX + movie_id + ":retry", "1", ex=3600)
        name = relevance.search_title(movie["title"])
        query = f'phim "{name}" đánh giá'
        news_query = f'phim "{name}" review'
        # Chưa cấu hình nguồn kết quả web (SearXNG / key SerpApi) thì chỉ có phần tin báo (Google News RSS).
        data, press = await asyncio.gather(
            google_news.search_web(GoogleNewsRequest(q=query, no_cache=force))
            if google_news.web_search_available()
            else _no_web_results(),
            google_news.search(GoogleNewsRequest(q=news_query, no_cache=force)),
        )
        data["collection_queries"] = [query, news_query]
        since = relevance.published_since(movie.get("released_at"))
        data["relevance_since"] = since
        await _keep_this_movie(movie["title"], news_query, data, press, since)
        groups.select_groups(data, press)
        await news_articles.enrich(data["analysis_sources"])
        groups.sync_enriched(data)
        data["analysis_input"] = news_articles.analysis_input(movie["title"], data["analysis_sources"])
        data["extraction_version"] = 1
        snapshot = now()
        result = {
            "movieId": movie_id,
            "snapshotId": uuid.uuid4().hex,
            "generatedAt": snapshot.isoformat(),
            "nextRefreshAt": (snapshot + INTERVAL).isoformat(),
            "data": data,
            "analysis": None,
        }
        # Một snapshot mới vô hiệu hoá phân tích của snapshot cũ.
        await press_reviews.save(result)
        await cache.delete(PREFIX + movie_id + ":retry")

        return result
    except Exception:  # lỗi tìm tin giữ snapshot cũ để vẫn xem được
        if old:
            return old
        raise
    finally:
        await cache.eval(UNLOCK, 1, lock, owner)


async def _keep_this_movie(title: str, news_query: str, data: dict, press: dict, since: str | None = None) -> None:
    """Bỏ bài về phim khác (relevance). Còn ít tin đúng phim thì lật thêm trang tin (RSS miễn phí) cho đủ."""
    news_items = groups.flatten(press.get("news_results", []))
    aliases = relevance.title_aliases(title)
    next_start = google_news.RSS_PAGE_SIZE
    pagination = press.get("serpapi_pagination")

    while (
        settings.google_news_provider == "rss"
        and pagination
        and next_start <= google_news.RSS_PAGE_SIZE * EXTRA_NEWS_PAGES
        and sum(relevance.headline_matches(item, aliases) for item in news_items) < MIN_NEWS_ON_TOPIC
    ):
        page = await google_news.search(GoogleNewsRequest(q=news_query, start=next_start))
        news_items += groups.flatten(page.get("news_results", []))
        pagination = page.get("serpapi_pagination")
        next_start += google_news.RSS_PAGE_SIZE
    press["news_results"] = await relevance.keep_relevant(title, news_items, since=since)
    data["organic_results"] = await relevance.keep_relevant(
        title, groups.flatten(data.get("organic_results", [])), since=since
    )
    # top_stories của SerpApi không lọc được riêng; bỏ để không lẫn phim khác.
    data.pop("top_stories", None)


async def _no_web_results() -> dict:
    return {"organic_results": [], "search_parameters": {}}


async def tick() -> None:
    """Xử lý một nhịp cập nhật tin tức sau công chiếu."""
    if not settings.serpapi_api_key and settings.google_news_provider != "rss":
        return
    cache = get_redis_client()

    if not await cache.set(PREFIX + "schedule_scan:hybrid_full_page:v3", "1", nx=True, ex=3600):
        return
    with d1_strict():
        rows = await d1_exec(
            select(movies.c.id, movies.c.released_at).where(movies.c.enabled == 1, movies.c.released_at.is_not(None))
        )

    for movie in rows or []:
        if not released(movie.get("released_at")):
            continue

        try:
            await refresh_news(movie["id"])
        except Exception:  # noqa: BLE001 - một phim lỗi không chặn phim còn lại
            logger.warning("post_release_news_refresh_failed", movie_id=movie["id"])


_task: asyncio.Task | None = None


def start_tick() -> None:
    """Bắt đầu `tick`."""
    global _task

    async def run() -> None:
        try:
            await tick()
        except Exception:  # noqa: BLE001
            logger.warning("post_release_news_tick_failed")

    if _task is None or _task.done():
        _task = asyncio.create_task(run())


def stop() -> None:
    if _task is not None:
        _task.cancel()

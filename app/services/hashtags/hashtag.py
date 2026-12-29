"""Cào ngay một hashtag theo yêu cầu của người dùng (thêm mới hoặc cào lại) và báo tiến độ."""

from __future__ import annotations

import asyncio
import json
from datetime import UTC, datetime
from typing import Any

import httpx
from sqlalchemy import func, select

from app.clients.connectors.omar import OmarStop, map_video
from app.clients.databases.redis import REDIS_KEY_PREFIX, get_redis_client
from app.core.config import settings
from app.core.jsonutil import loads_or_none
from app.core.logging import get_logger
from app.domain.keywords import is_multi_hashtag, keyword_hashtags, query_hashtag
from app.repositories.d1.hashtags import hashtag_stats
from app.repositories.d1.movies.keywords import get_enabled_keywords
from app.repositories.d1.sql import d1_exec
from app.repositories.d1.tables import movies
from app.repositories.stats.stats_tables import keyword_daily
from app.services.accounts.config_db.omar import omar_api_key
from app.services.omar.budget import Pacer
from app.services.omar.fetch import (
    apply_query_tag,
    choose_query_tag,
    fetch_page,
    keep_matching_videos,
    publish_videos,
)
from app.services.omar.seen import count_cooccur

logger = get_logger(__name__)

STATE_KEY = f"{REDIS_KEY_PREFIX}omar:hashtag_state"

MAX_PAGE_FAILURES = 3

# Hashtag đang được cào riêng (crawl_hashtag_now) - lượt Omar bỏ qua để không cào trùng con trỏ.
manual_running: set[str] = set()

_manual_tasks: set[asyncio.Task] = set()

RESET_KEEP = ("video_count", "view_count", "info_at", "hashtag_id", "query_tag")


async def _crawl_hashtag_now(keyword: dict[str, Any]) -> None:
    """Thu thập `hashtag_now`.

    Args:
        keyword: Từ khoá cần xử lý.
    """
    kw_id = keyword["id"]
    api_key = await omar_api_key()

    if not api_key:
        return
    redis = get_redis_client()
    raw = await redis.hget(STATE_KEY, kw_id)
    entry = json.loads(raw) if raw else {}

    if entry.get("done_at"):
        kept_entry = {}

        for field_name in RESET_KEEP:
            if field_name in entry:
                kept_entry[field_name] = entry[field_name]
        entry = kept_entry
    entry.pop("missing_at", None)
    entry.setdefault("started_at", datetime.now(tz=UTC).isoformat())
    cursor = entry.get("cursor") or "0"
    stats: dict[str, Any] = {"pages": 0, "videos": 0, "published": 0, "skipped_seen": 0}
    pacer = Pacer(settings.omar_manual_requests_per_minute)
    failed = 0
    async with httpx.AsyncClient(timeout=httpx.Timeout(60.0)) as client:
        if is_multi_hashtag(keyword["keyword"]) and not entry.get("query_tag"):
            tags = keyword_hashtags(keyword["keyword"])

            try:
                tag, info = await choose_query_tag(client, pacer, api_key, tags, lambda: True)
            except OmarStop as exc:
                logger.error("omar_manual_stopped", hashtag=keyword["keyword"], error=exc)

                return
            # Không lấy được hashtag_info nào thì không lưu lựa chọn, lần sau chọn lại.
            if info:
                apply_query_tag(entry, tags, tag, info)
                cursor = entry.get("cursor") or "0"
        query_tag = query_hashtag(str(keyword["keyword"]), entry.get("query_tag"))

        while True:
            try:
                videos, following, hashtag_id = await fetch_page(
                    client, pacer, api_key, query_tag, cursor, entry.get("hashtag_id")
                )
            except OmarStop as exc:
                logger.error("omar_manual_stopped", hashtag=keyword["keyword"], error=exc)
                break
            except Exception as exc:  # noqa: BLE001 - thử lại đúng trang, lỗi liền thì để lượt Omar đi tiếp
                failed += 1
                logger.warning("omar_manual_page_failed", hashtag=keyword["keyword"], cursor=cursor, error=exc)
                if failed >= MAX_PAGE_FAILURES:
                    if cursor == "0" and not entry.get("pages"):
                        entry["missing_at"] = datetime.now(tz=UTC).isoformat()
                    break
                await asyncio.sleep(30 * failed)
                continue
            failed = 0
            if hashtag_id:
                entry["hashtag_id"] = hashtag_id
            matching = keep_matching_videos(str(keyword["keyword"]), videos, stats)
            mapped = [video for video in (map_video(item) for item in matching) if video is not None]
            stats["pages"] += 1
            stats["videos"] += len(mapped)
            await count_cooccur(str(keyword["keyword"]), kw_id, mapped)
            await publish_videos(mapped, kw_id, stats)
            entry["pages"] = int(entry.get("pages") or 0) + 1
            # Trang rỗng (0 video) coi như hết, kể cả khi Omar vẫn báo has_more/next_cursor - không có bước thử lại tạm
            # thời ở đây (khác run_omar_round trong omar_tiktok.py, có _handle_empty_page) nên lượt cào riêng này sẽ
            # LẶP MÃI nếu cứ đi theo next_cursor của một trang rỗng; cào lại từ đầu bắt lại được bất kỳ video nào bị bỏ sót.
            if following is None or not videos:
                entry.update(cursor=None, done_at=datetime.now(tz=UTC).isoformat())
                break
            cursor = following
            entry["cursor"] = cursor
            await redis.hset(STATE_KEY, kw_id, json.dumps(entry))
    await redis.hset(STATE_KEY, kw_id, json.dumps(entry))
    logger.info("omar_manual_finished", hashtag=keyword["keyword"], done=bool(entry.get("done_at")), **stats)


async def recrawl_hashtag_now(keyword: dict[str, Any]) -> bool:
    """Nút "Cào lại" của một hashtag ở tab Omar: xoá con trỏ / mốc xong của hashtag (giữ số liệu hashtag_info) rồi cào lại từ trang
    đầu ngay (crawl_hashtag_now). False khi hashtag đang được cào riêng - không đụng con trỏ đang chạy. Lượt Omar đang chạy sẽ
    bỏ qua hashtag này (xem manual_running); lượt sau thấy nó đã xong lại thì cào lại theo omar_recrawl_days như mọi hashtag.

    Args:
        keyword: Từ khoá cần xử lý.
    """
    kw_id = keyword["id"]

    if kw_id in manual_running:
        return False
    redis = get_redis_client()
    raw = await redis.hget(STATE_KEY, kw_id)
    entry = loads_or_none(raw, source="omar_hashtag.state")

    if not isinstance(entry, dict):
        entry = {}
    kept_entry = {}

    for field_name in RESET_KEEP:
        if field_name in entry:
            kept_entry[field_name] = entry[field_name]
    await redis.hset(STATE_KEY, kw_id, json.dumps(kept_entry))

    return crawl_hashtag_now(keyword)


def crawl_hashtag_now(keyword: dict[str, Any]) -> bool:
    """Cào NGAY một hashtag tới hết (ô "Thêm hashtag" ở tab Omar), độc lập với lượt đang chạy - lượt chế độ liên tục có
    thể kéo dài nhiều giờ và chỉ nạp danh sách hashtag lúc bắt đầu. False khi hashtag đang được cào riêng.

    Args:
        keyword: Từ khoá cần xử lý.
    """
    kw_id = keyword["id"]

    if kw_id in manual_running:
        return False
    manual_running.add(kw_id)

    async def run() -> None:
        try:
            await _crawl_hashtag_now(keyword)
        except Exception as exc:  # noqa: BLE001
            logger.error("omar_manual_failed", hashtag=keyword.get("keyword"), error=exc)
        finally:
            manual_running.discard(kw_id)

    task = asyncio.create_task(run())
    _manual_tasks.add(task)
    task.add_done_callback(_manual_tasks.discard)

    return True


async def _crawled_posts() -> dict[str, int]:
    """keyword_id -> số bài TikTok đã lưu (tổng bảng thống kê theo ngày, nhỏ hơn nhiều so với đếm bảng posts). Lỗi D1 thì
    rỗng: bảng tiến độ vẫn hiện, chỉ thiếu cột "đã cào"."""

    try:
        rows = await d1_exec(
            select(keyword_daily.c.keyword_id, func.sum(keyword_daily.c.posts).label("posts"))
            .where(keyword_daily.c.platform == "tiktok")
            .group_by(keyword_daily.c.keyword_id),
            quiet=True,
        )
    except Exception as exc:  # noqa: BLE001 - chỉ là số liệu phụ của bảng tiến độ
        logger.warning("omar_crawled_posts_failed", error=exc)

        return {}

    return {row["keyword_id"]: int(row["posts"] or 0) for row in rows or []}


async def _latest_scale() -> dict[str, dict[str, Any]]:
    try:
        return await hashtag_stats.latest_by_keyword()
    except Exception as exc:  # noqa: BLE001 - bảng bản chụp chưa tạo hoặc D1 lỗi: dùng số của hashtag_info
        logger.warning("omar_hashtag_scale_failed", error=exc)

        return {}


async def hashtag_progress() -> list[dict[str, Any]]:
    """Mỗi hashtag TikTok đang bật: tên, phim, số trang đã lấy, cursor, đã cào xong lúc nào (từ Redis omar:hashtag_state)."""
    keywords = []

    for enabled_keyword in await get_enabled_keywords(platform="tiktok"):
        if str(enabled_keyword["keyword"]).startswith("#"):
            keywords.append(enabled_keyword)
    titles = {}

    for movie_row in await d1_exec(select(movies.c.id, movies.c.title), quiet=True) or []:
        titles[movie_row["id"]] = movie_row["title"]
    raw = await get_redis_client().hgetall(STATE_KEY) or {}
    state = {}

    for key, value in raw.items():
        parsed = loads_or_none(value, source="omar_hashtag_state")

        if parsed is not None:
            if isinstance(key, bytes):
                state[key.decode()] = parsed
            else:
                state[key] = parsed
    crawled = await _crawled_posts()
    scale = await _latest_scale()
    out = []

    for keyword in keywords:
        entry = state.get(keyword["id"]) or {}
        snap = scale.get(keyword["id"]) or {}
        out.append(
            {
                "keyword_id": keyword["id"],
                "hashtag": keyword["keyword"],
                "movie": titles.get(keyword["movie_id"]),
                "pages": int(entry.get("pages") or 0),
                "cursor": entry.get("cursor"),
                "done_at": entry.get("done_at"),
                "fresh_at": entry.get("fresh_at"),
                # Tổng TikTok báo: bản chụp hằng ngày mới nhất (search_hashtags), chưa có thì số của hashtag_info.
                "video_count": snap.get("video_count") or entry.get("video_count"),
                "view_count": snap.get("view_count") or entry.get("view_count"),
                "scale_day": snap.get("day"),
                "crawled_posts": crawled.get(keyword["id"], 0),
                "info_at": entry.get("info_at"),
                "missing_at": entry.get("missing_at"),
            }
        )

    return sorted(out, key=lambda row: (row["done_at"] is not None, -row["pages"]))

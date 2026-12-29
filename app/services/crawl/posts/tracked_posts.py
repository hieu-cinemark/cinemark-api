"""Cào lại định kỳ (Facebook và TikTok mỗi 8 giờ) các bài booking đang theo dõi (bảng tracked_posts của D1 - trang "Theo dõi bài booking" của cinemark
nhập từ link Google Sheet, xem cinemark api/lib/trackedPosts.ts).

- TikTok: MỘT job post_detail cho mọi bài vào hàng đợi TikTok của spider-hub (Redis crawl_tiktok:queue): đọc từng bài KHÔNG
  đăng nhập (danh tính khách), gửi trọn bài lên raw_posts với source="tracked" + tracked_url, ingest tạo / cập nhật bài rồi
  ghi mã bài vào dòng theo dõi. Bài đã khớp chắc gửi kèm external_id.
- Facebook, bài đã có trong D1 (khớp CHẮC: match_kind = 'exact'): MỘT job post_metrics vào hàng đợi rảnh của spider-hub (Redis
  crawl_idle:facebook - chạy khi spider-hub không có việc khác hoặc trong giờ yên lặng Meta, vì job này không dùng tài
  khoản): đọc từng trang bài KHÔNG đăng nhập, chỉ cập nhật like/comment/share.
- Facebook, bài chưa có trong D1 hoặc mới khớp gần đúng (match_kind khác 'exact' - cùng page, ngày ±1, hay gán nhầm): cùng job post_metrics đó, dòng {url: link trong sheet, keyword_id} - spider-hub đọc trọn bài
  từ trang không đăng nhập, ingest tạo bài rồi ghi mã bài vào dòng theo dõi (link_tracked_post).
  Dự phòng cho trang không đọc được: bật facebook_page_feed_enabled (Settings › Proxy của dashboard) thì
  mỗi PAGE (chỉ ở lượt trong ngày đầu tiên, vì dùng tài khoản) một job page_feed qua Kafka crawl_requests như mọi job thường (không có làn ưu tiên), lùi tới bài cũ nhất đang
  theo dõi của page; chỉ spider-hub trên Mac (có đăng nhập) mới chạy. Page đang có job page_feed chờ trong hàng đợi thì bỏ
  qua để job không dồn khi Mac tắt.
- Bình luận Facebook: bài đã khớp mà số bình luận tăng (hoặc chưa cào bình luận lần nào) được xếp job bình luận không
  đăng nhập, tối đa TRACKED_COMMENTS_PER_RUN bài mỗi lượt.
  Page lấy từ link bài (facebook.com/<page>/posts/...), link bài đã khớp, hoặc dòng khác cùng tên page.
- Threads / group / trang cá nhân / YouTube: chưa cào (nhập số tay trên trang).

Ingest ép gán bài khớp danh sách theo dõi vào phim (tracked_keyword_for) - bỏ cổng tên phim/liên quan, vì người dùng đã
xác nhận đây là bài booking của phim. Theo dõi tới TRACK_DAYS_AFTER_RELEASE ngày sau công chiếu, tới khi bấm dừng, hoặc khi phim bị tắt (movies.enabled = 0).
"""

from __future__ import annotations

import json
import math
import re
import time
import uuid
from collections import defaultdict
from datetime import UTC, date, datetime, timedelta
from typing import Any
from urllib.parse import urlparse

from sqlalchemy import select, update

from app.clients.databases.redis import get_redis_client
from app.clients.utils import crawl_queues as queues
from app.clients.utils.kafka import publish_action_request
from app.core import locks
from app.core.jsonutil import loads_or_none
from app.core.logging import get_logger
from app.core.time import today_vn
from app.repositories.d1.movies.keywords import any_or_disabled_keyword_id, get_or_create_keyword
from app.repositories.d1.sql import d1_exec, json_values
from app.repositories.d1.tables import movies, posts
from app.repositories.d1.tables import (
    tracked_posts as tracked,  # bài theo dõi nhập từ sheet booking (cinemark tạo bảng)
)
from app.repositories.redis.task_queue import list_pending
from app.services.accounts.config_db.proxy_settings import crawl_setting
from app.services.crawl.posts.comment_planner import queue_tracked_comments

logger = get_logger(__name__)

TRACK_DAYS_AFTER_RELEASE = 30
# Số job bình luận tối đa mỗi lượt cào lại bài booking.
TRACKED_COMMENTS_PER_RUN = 30
IDLE_QUEUE_KEY = queues.IDLE_FACEBOOK
TIKTOK_QUEUE_KEY = queues.TIKTOK_QUEUE
_NOT_A_PAGE = {
    "photo",
    "photo.php",
    "reel",
    "reels",
    "watch",
    "groups",
    "share",
    "story.php",
    "permalink.php",
    "people",
    "videos",
}

# Ước số bài mỗi ngày của một page, dùng đoán số trang bảng tin cần đọc.
FB_POSTS_PER_DAY_GUESS = 4
FB_PAGE_FEED_MAX_PAGES = 150
FB_PAGE_FEED_MIN_PAGES = 20
FB_PAGE_FEED_DEFAULT_DAYS = 30
FB_PAGE_FEED_MAX_DAYS = 180

_FLIGHT = "tracked_posts:run_refresh"


def is_running() -> bool:
    """Đang có lượt cào lại bài theo dõi ở tiến trình này."""

    return locks.is_running(_FLIGHT)


async def _active_rows() -> list[dict[str, Any]]:
    """Dòng còn theo dõi: status active, phim đang bật trong bộ lọc phim và chưa quá TRACK_DAYS_AFTER_RELEASE ngày.
    Phim bị tắt thì ngừng cả cào lại lẫn gán bài ở ingest, dữ liệu theo dõi giữ nguyên."""
    try:
        rows = await d1_exec(
            select(tracked, movies.c.title.label("movie_title"), movies.c.released_at)
            .select_from(tracked.join(movies, movies.c.id == tracked.c.movie_id))
            .where(tracked.c.status == "active", movies.c.enabled == 1),
            quiet=True,
        )
    except Exception as exc:  # noqa: BLE001 - bảng chưa có (chưa ai nhập sheet) hoặc D1 lỗi: bỏ lượt này, lượt sau thử lại
        logger.warning("tracked_posts_load_failed", error=exc)

        return []
    today = today_vn()
    out = []

    for row in rows or []:
        released = str(row.get("released_at") or "")[:10]

        try:
            if released and date.fromisoformat(released) + timedelta(days=TRACK_DAYS_AFTER_RELEASE) < today:
                continue
        except ValueError:
            pass  # ngày phát hành sai định dạng: vẫn theo dõi bài
        out.append(row)

    return out


def _fb_page_slug(url: str | None) -> str | None:
    if not url or "facebook.com" not in url:
        return None
    parsed = urlparse(url)
    path = parsed.path.strip("/").split("/")

    if path and path[0].lower() == "profile.php":
        # Trang kiểu mới: giữ nguyên "profile.php?id=<id>" làm slug để lấy được page_id.
        match = re.search(r"(?:^|&)id=(\d{6,})", parsed.query)

        if match:
            return f"profile.php?id={match.group(1)}"

        return None

    if not path or not path[0] or path[0].lower() in _NOT_A_PAGE or path[0].endswith(".php"):
        return None

    return path[0]


async def _keyword_id(movie_id: str, platform: str, title: str) -> str | None:
    keyword = await get_or_create_keyword(movie_id, platform, title)

    return keyword["id"] if keyword else None


async def _queue_tiktok(rows: list[dict[str, Any]], stats: dict[str, Any]) -> set[str]:
    """Một job post_detail (không đăng nhập) cho mọi bài TikTok đang theo dõi. Bài đã khớp chắc gửi kèm external_id; mọi dòng
    đều mang keyword_id vì spider-hub gửi trọn bài. Trả về id các dòng KHÔNG xếp được (thiếu từ khoá, hoặc job lượt trước
    còn chờ) để không ghi last_queued_at.

    Args:
        rows: Các dòng theo dõi TikTok.
        stats: Số liệu của lượt, được ghi thêm.
    """
    detail_posts: list[dict[str, Any]] = []
    deferred: set[str] = set()
    job_row_ids: set[str] = set()  # dòng nằm trong job post_detail lượt này
    queued_urls: set[str] = set()
    movie_keywords: dict[str, str | None] = {}

    for row in rows:
        movie_id = row.get("movie_id") or ""

        if movie_id and movie_id not in movie_keywords:
            # Dòng đọc theo link không được tự bật tìm kiếm TikTok cho phim.
            movie_keywords[movie_id] = await any_or_disabled_keyword_id(movie_id, "tiktok")
        keyword_id = movie_keywords.get(movie_id)

        if not keyword_id:
            deferred.add(row.get("id"))
            continue
        job_row_ids.add(row.get("id"))

        if row["url"] in queued_urls:
            continue
        queued_urls.add(row["url"])
        post = {
            "url": row["url"],
            "keyword_id": keyword_id,
        }

        if row.get("match_kind") == "exact" and row.get("external_id"):
            post["external_id"] = row["external_id"]
        detail_posts.append(post)

    if not detail_posts:
        return deferred

    if await _has_pending_tracked_job(TIKTOK_QUEUE_KEY, "post_detail"):
        # Job lượt trước chưa chạy (spider-hub tắt / bận): không xếp chồng thêm.
        stats["tiktok_detail_skipped_pending"] = len(detail_posts)
        deferred.update(job_row_ids)

        return deferred
    request = {
        "platform": "tiktok",
        "type": "post_detail",
        "posts": detail_posts,
        "run_id": str(uuid.uuid4()),
        "bypass_drain": True,
        "published_at": time.time(),
        "priority": "tracked",
    }
    await get_redis_client().lpush(TIKTOK_QUEUE_KEY, json.dumps(request, ensure_ascii=False))
    stats["tiktok_detail_posts"] = len(detail_posts)

    return deferred


def _page_id_from_slug(slug: str) -> str | None:
    """Trang kiểu mới (profile.php?id=615...) hoặc slug toàn số mang sẵn id - đỡ tốn một request dò id."""
    match = re.search(r"[?&]id=(\d{6,})", slug or "")

    if match:
        return match.group(1)

    if re.fullmatch(r"\d{6,}", slug or ""):
        return slug

    return None


def _oldest_floor_day(row: dict[str, Any]) -> str:
    """Ngày làm mốc "bài cũ nhất" của một dòng theo dõi: ngày đăng; thiếu thì lấy ngày nhập sheet (created_at) nhưng
    lùi ít nhất FB_PAGE_FEED_DEFAULT_DAYS ngày; không dùng ngày công chiếu (bài booking đăng trước khi phim ra)."""
    posted = str(row.get("posted_date") or "")[:10]

    if posted:
        return posted
    default_day = today_vn() - timedelta(days=FB_PAGE_FEED_DEFAULT_DAYS)
    created = str(row.get("created_at") or "")[:10]

    try:
        created_day = date.fromisoformat(created)
    except ValueError:
        return default_day.isoformat()

    return min(created_day, default_day).isoformat()


def _page_feed_window(oldest_day: str) -> tuple[int, int]:
    """Từ ngày của bài cũ nhất trả về (since_days, max_pages) cho job page_feed."""
    try:
        since_days = max(3, (today_vn() - date.fromisoformat(oldest_day)).days + 2)
    except ValueError:
        since_days = FB_PAGE_FEED_DEFAULT_DAYS
    since_days = min(since_days, FB_PAGE_FEED_MAX_DAYS)
    max_pages = min(FB_PAGE_FEED_MAX_PAGES, max(FB_PAGE_FEED_MIN_PAGES, math.ceil(since_days * FB_POSTS_PER_DAY_GUESS)))

    return since_days, max_pages


async def _pending_page_feed_urls() -> set[str]:
    """page_url của các job page_feed Facebook đang chờ trong hàng đợi (lỗi đọc Redis -> coi như không có).

    Job chờ quá facebook_page_feed_max_age_hours thì bị spider-hub bỏ nên không tính (tránh chặn xếp lại mãi)."""
    max_age_hours = await crawl_setting("facebook_page_feed_max_age_hours")
    cutoff = 0.0

    if isinstance(max_age_hours, (int, float)) and not isinstance(max_age_hours, bool) and max_age_hours > 0:
        cutoff = time.time() - float(max_age_hours) * 3600

    try:
        pending = await list_pending("facebook")
    except Exception as exc:  # noqa: BLE001 - không đọc được hàng đợi: vẫn xếp, tệ nhất là trùng một job
        logger.warning("tracked_facebook_pending_check_failed", error=exc)

        return set()
    urls: set[str] = set()

    for item in pending:
        if item.get("type") != "page_feed" or not item.get("page_url"):
            continue

        try:
            queued_at = float(item.get("queued_at") or 0)
        except TypeError, ValueError:
            queued_at = 0.0

        if cutoff and queued_at and queued_at < cutoff:
            continue
        urls.add(str(item["page_url"]))

    return urls


async def _queue_facebook_page_feeds(
    oldest: dict[str, str], keyword_ids: dict[str, str | None], stats: dict[str, Any]
) -> None:
    """Mỗi page (slug) một job page_feed qua Kafka, lùi tới bài cũ nhất; bỏ page đang có job page_feed chờ."""
    pending_urls = await _pending_page_feed_urls()

    for slug in sorted(oldest):
        page_url = f"https://www.facebook.com/{slug}"

        if page_url in pending_urls:
            stats["facebook_pages_skipped_pending"] = stats.get("facebook_pages_skipped_pending", 0) + 1
            continue
        since_days, max_pages = _page_feed_window(oldest[slug])
        ok = await publish_action_request(
            "facebook",
            "page_feed",
            {
                "page_url": page_url,
                "page_id": _page_id_from_slug(slug),
                "keyword_id": keyword_ids.get(slug),
                "since_days": since_days,
                "max_pages": max_pages,
                "dedupe": "false",
                "run_id": str(uuid.uuid4()),
                "priority": "tracked",
            },
            bypass_drain=False,  # job hàng loạt theo lịch: nút Dừng của nền tảng phải huỷ được
        )

        if ok:
            stats["facebook_pages_queued"] = stats.get("facebook_pages_queued", 0) + 1
            logger.info(
                "tracked_facebook_page_feed_queued", page_url=page_url, since_days=since_days, max_pages=max_pages
            )


async def _has_pending_tracked_job(queue_key: str, job_type: str) -> bool:
    """Hàng đợi đã có job bài booking cùng loại đang chờ chưa (lỗi đọc Redis -> coi như chưa có).

    Args:
        queue_key: Khoá hàng đợi Redis.
        job_type: Loại job cần tìm.
    """
    try:
        raw_items = await get_redis_client().lrange(queue_key, 0, -1)
    except Exception as exc:  # noqa: BLE001 - không đọc được hàng đợi: vẫn xếp, tệ nhất là trùng một job
        logger.warning("tracked_queue_check_failed", queue=queue_key, error=exc)

        return False

    for raw in raw_items or []:
        item = loads_or_none(raw, source="tracked_queue")

        if item is None:
            continue

        if item.get("type") == job_type and item.get("priority") == "tracked":
            return True

    return False


async def _queue_facebook(rows: list[dict[str, Any]], stats: dict[str, Any], *, page_feed: bool = True) -> set[str]:
    """Một job post_metrics (không đăng nhập) cho cả bài đã khớp chắc trong D1 (chỉ cập nhật số) lẫn bài chưa có / khớp gần
    đúng (đọc trọn bài từ link sheet). page_feed=True và bật công tắc facebook_page_feed_enabled (dashboard) thì các bài
    sau còn được xếp thêm job page_feed mỗi page qua Kafka. Trả về id các dòng KHÔNG xếp được vào job post_metrics (thiếu từ khoá, hoặc job lượt
    trước còn chờ) để không ghi last_queued_at."""
    matched_urls: dict[str, str] = {}
    ids = [row["external_id"] for row in rows if row.get("external_id")]

    if ids:
        found = await d1_exec(
            select(posts.c.external_id, posts.c.url).where(
                posts.c.platform == "facebook", posts.c.external_id.in_(json_values(ids))
            ),
            quiet=True,
        )
        matched_urls.update({r["external_id"]: r["url"] for r in found or []})
    slug_by_name: dict[str, str] = {}
    slugs: list[str | None] = []

    for row in rows:
        slug = _fb_page_slug(row["url"]) or _fb_page_slug(matched_urls.get(row.get("external_id") or ""))
        slugs.append(slug)

        if slug and row.get("page"):
            slug_by_name.setdefault(row["page"].strip().lower(), slug)
    metrics_posts: list[dict[str, Any]] = []
    deferred: set[str] = set()  # dòng chưa có trong D1 và không xếp được
    unmatched = 0
    queued_urls: set[str] = set()
    job_row_ids: set[str] = set()  # dòng nằm trong job post_metrics lượt này
    movie_keywords: dict[str, str | None] = {}
    oldest: dict[str, str] = {}  # slug -> ngày của bài chưa có trong D1 cũ nhất của page
    page_movie: dict[str, tuple[str, str]] = {}  # slug -> (movie_id, tên phim) để lấy keyword_id

    for row, slug in zip(rows, slugs, strict=True):
        slug = slug or slug_by_name.get((row.get("page") or "").strip().lower())
        external_id = row.get("external_id") or ""
        known_url = matched_urls.get(external_id)

        # Khớp gần đúng chưa được xác nhận: đọc lại theo link sheet để link_tracked_post ghi đúng bài.
        if row.get("match_kind") != "exact":
            known_url = None

        if known_url:
            job_row_ids.add(row.get("id"))
            # Link đã lưu trong D1 (dạng chuẩn spider-hub tạo ra), không dùng link sheet (share/..., m.facebook...).
            metrics_posts.append(
                {
                    "external_id": external_id,
                    "url": known_url,
                    "page_url": f"https://www.facebook.com/{slug}" if slug else None,
                }
            )
        else:
            unmatched += 1
            movie_id = row.get("movie_id") or ""

            if movie_id and movie_id not in movie_keywords:
                # Dòng đọc theo link không được tự bật tìm kiếm Facebook cho phim.
                movie_keywords[movie_id] = await any_or_disabled_keyword_id(movie_id, "facebook")
            keyword_id = movie_keywords.get(movie_id)

            if not keyword_id:
                deferred.add(row.get("id"))
            else:
                job_row_ids.add(row.get("id"))

                if row["url"] not in queued_urls:
                    queued_urls.add(row["url"])
                    metrics_posts.append(
                        {
                            "url": row["url"],
                            "keyword_id": keyword_id,
                        }
                    )

            if slug:
                day = _oldest_floor_day(row)
                oldest[slug] = min(oldest.get(slug, day), day)
                page_movie.setdefault(slug, (row.get("movie_id") or "", row.get("movie_title") or ""))

        if not slug:
            if not known_url:
                stats["facebook_no_page"] = stats.get("facebook_no_page", 0) + 1
            continue
    has_pending = False

    if metrics_posts:
        has_pending = await _has_pending_tracked_job(IDLE_QUEUE_KEY, "post_metrics")

    if has_pending:
        # Job lượt trước chưa chạy (spider-hub tắt / bận): không xếp chồng thêm.
        stats["facebook_metrics_skipped_pending"] = len(metrics_posts)
        deferred.update(job_row_ids)
    elif metrics_posts:
        request = {
            "platform": "facebook",
            "type": "post_metrics",
            "posts": metrics_posts,
            "run_id": str(uuid.uuid4()),
            "bypass_drain": True,
            "published_at": time.time(),
            "priority": "tracked",
        }
        await get_redis_client().lpush(IDLE_QUEUE_KEY, json.dumps(request, ensure_ascii=False))
        stats["facebook_metrics_posts"] = len(metrics_posts)

        if queued_urls:
            stats["facebook_url_posts"] = len(queued_urls)

    if unmatched:
        stats["facebook_unmatched"] = unmatched

    confirmed_ids: list[str] = []

    for row in rows:
        if row.get("match_kind") == "exact" and row.get("external_id") in matched_urls:
            confirmed_ids.append(row["external_id"])
    commented = await queue_tracked_comments(confirmed_ids, limit=TRACKED_COMMENTS_PER_RUN)

    if commented:
        stats["facebook_comment_jobs"] = commented

    if page_feed and oldest and await crawl_setting("facebook_page_feed_enabled"):
        keyword_ids: dict[str, str | None] = {}

        for slug, (movie_id, title) in page_movie.items():
            keyword_ids[slug] = await _keyword_id(movie_id, "facebook", title) if movie_id else None
        await _queue_facebook_page_feeds(oldest, keyword_ids, stats)

    return deferred


async def run_refresh(*, daily: bool = True) -> dict[str, Any]:
    """Một lượt cào lại bài đang theo dõi. Facebook và TikTok (không đăng nhập) chạy ở mọi lượt; việc tốn tài khoản (page_feed
    Facebook) chỉ chạy khi daily=True - scheduler bật cờ này một lần mỗi ngày.

    Args:
        daily: Lượt này có gồm phần chỉ chạy mỗi ngày một lần không.
    """

    if not locks.try_enter(_FLIGHT):
        return {"skipped": 1}
    stats: dict[str, Any] = {}

    try:
        rows = [row for row in await _active_rows() if int(row.get("crawlable") or 0)]

        if not daily:
            rows = [row for row in rows if row["platform"] in ("facebook", "tiktok")]
        by_platform: dict[str, list[dict[str, Any]]] = defaultdict(list)

        for row in rows:
            by_platform[row["platform"]].append(row)
        stats["rows"] = {platform: len(items) for platform, items in by_platform.items()}
        deferred: set[str] = set()

        if by_platform.get("facebook"):
            deferred = await _queue_facebook(by_platform["facebook"], stats, page_feed=daily)

        if by_platform.get("tiktok"):
            deferred |= await _queue_tiktok(by_platform["tiktok"], stats)
        queued_at = datetime.now(tz=UTC).isoformat(timespec="seconds")

        if rows and daily and not deferred:
            enabled_movie_ids = select(movies.c.id).where(movies.c.enabled == 1)
            await d1_exec(
                update(tracked)
                .where(tracked.c.status == "active", tracked.c.movie_id.in_(enabled_movie_ids))
                .values(last_queued_at=queued_at),
                quiet=True,
            )
        elif rows:
            # Lượt trong ngày hoặc có dòng chưa xếp được thì ghi theo id: các dòng còn lại không được xếp.
            queued_ids = [row["id"] for row in rows if row["id"] not in deferred]
            await d1_exec(
                update(tracked).where(tracked.c.id.in_(json_values(queued_ids))).values(last_queued_at=queued_at),
                quiet=True,
            )
        logger.info("tracked_posts_refreshed", **stats)

        return stats
    finally:
        locks.leave(_FLIGHT)


# Ingest: ép gán bài theo dõi vào phim


async def link_tracked_post(platform: str, tracked_url: str, external_id: str) -> None:
    """Ghi mã bài vừa đọc từ link sheet vào dòng theo dõi: link ảnh / share / rút gọn không chứa mã bài nên cinemark không tự khớp
    được. Chỉ đụng các dòng có đúng link đó, nên mã khớp gần đúng được ghi đè, còn mã 'exact' của link khác giữ nguyên.

    Args:
        platform: Nền tảng của bài.
        tracked_url: Link đúng như trong sheet.
        external_id: Mã bài trên nền tảng.
    """
    await d1_exec(
        update(tracked)
        .where(tracked.c.platform == platform, tracked.c.url == tracked_url)
        .values(external_id=external_id, match_kind="exact"),
        quiet=True,
    )


_TOKEN_TTL_SECONDS = 300
_token_cache: tuple[float, dict[str, tuple[str, str]]] | None = None


def _link_tokens(text: str) -> set[str]:
    album = set(re.findall(r"set=a\.(\d+)", text))
    tokens = set(re.findall(r"pfbid[0-9A-Za-z]+", text)) | set(re.findall(r"(?<!\d)\d{9,}(?!\d)", text))

    return tokens - album


async def _tracked_tokens() -> dict[str, tuple[str, str]]:
    """mã trong link / mã bài đã khớp -> (movie_id, tên phim) của các bài đang theo dõi; cache vài phút."""
    global _token_cache
    now = time.monotonic()

    if _token_cache and now - _token_cache[0] < _TOKEN_TTL_SECONDS:
        return _token_cache[1]
    tokens: dict[str, tuple[str, str]] = {}

    for row in await _active_rows():
        for token in _link_tokens(f"{row['url']} {row.get('external_id') or ''}"):
            tokens[token] = (row["movie_id"], row["movie_title"])
    _token_cache = (now, tokens)

    return tokens


async def tracked_keyword_for(platform: str, payload: dict[str, Any]) -> str | None:
    """keyword_id của phim khi bài này là một bài booking đang theo dõi (khớp mã bài / mã trong link), không thì None.

    Args:
        platform: Nền tảng có dữ liệu cần xử lý.
        payload: Dữ liệu được chuyển cho thao tác.
    """
    tokens = await _tracked_tokens()

    if not tokens:
        return None
    text = " ".join(str(payload.get(k) or "") for k in ("post_id", "video_id", "url", "media_url"))

    for token in _link_tokens(text):
        if token in tokens:
            movie_id, title = tokens[token]
            return await _keyword_id(movie_id, platform, title)

    return None

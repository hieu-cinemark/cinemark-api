"""Kênh Threads làm nguồn cào (13/11/2026) - đọc không đăng nhập ở spider-hub (job threads_channel), không tốn tài khoản.

Kênh nằm chung bảng source_pages với trang Facebook (platform='threads', url https://www.threads.com/@handle), bật/tắt và
"Chạy ngay" như trang Facebook. Tìm kiếm và bình luận Threads vẫn đi qua tài khoản.

- fill_queue(): mỗi nhịp scheduler, hàng đợi crawl_public_pages:threads vơi thì nạp kênh tới hạn. Kênh của phim đọc mỗi
  threads_channel_interval_hours, kênh chung gấp đôi; lần đọc trước không có bài mới (spider-hub ghi
  threads_channel_last:<url>) thì giãn gấp đôi, tối đa x MAX_BACKOFF. Khoảng ngày lần sau chỉ phủ từ lần đọc trước.
- auto_add_authors(): mỗi ngày thêm các tác giả Threads có nhiều bài liên quan về >= 2 phim trong 30 ngày (kênh chung,
  added_by='auto_threads'), không qua AI - ingest vẫn lọc từng bài theo phim.
"""

from __future__ import annotations

import asyncio
import json
import re
import uuid
from datetime import UTC, datetime, timedelta
from typing import Any

from sqlalchemy import case, func, select, update
from sqlalchemy.dialects.sqlite import insert

from app.clients.databases.redis import REDIS_KEY_PREFIX, get_redis_client
from app.clients.utils import crawl_queues as queues
from app.core.config import settings
from app.core.constants import D1_MAX_PARAMS
from app.core.logging import get_logger
from app.core.time import DAY_SECONDS
from app.repositories.d1.movies.keywords import get_or_create_keyword
from app.repositories.d1.posts.post_filters import relevant_post
from app.repositories.d1.sql import d1_exec
from app.repositories.d1.tables import movies
from app.repositories.d1.tables import posts as posts_table
from app.repositories.redis.task_queue import enqueue_published
from app.services.accounts.config_db.proxy_settings import crawl_setting
from app.services.crawl.sources.source_pages import source_pages

logger = get_logger(__name__)

QUEUE_KEY = queues.PUBLIC_PAGES_THREADS
LAST_KEY_TMPL = f"{REDIS_KEY_PREFIX}threads_channel_last:{{url}}"
SINCE_DAYS = 30
MAX_BACKOFF = 8
# Mỗi nhịp scheduler chỉ có ~25 giây: xếp tối đa chừng này kênh một nhịp, phần còn lại nhịp sau (room vẫn còn).
MAX_QUEUE_PER_TICK = 20
# Số lượt lấy từ khoá phim (D1) chạy song song trong một nhịp.
KEYWORD_CONCURRENCY = 5
# Mỗi dòng trong UPDATE ... CASE tốn 3 tham số (id trong CASE, giá trị, id trong IN) - chia lô cho vừa D1_MAX_PARAMS.
BATCH_ROWS = D1_MAX_PARAMS // 3
SUGGEST_WINDOW_DAYS = 30
SUGGEST_MIN_POSTS = 3
SUGGEST_MIN_FILMS = 2
_POST_URL_HANDLE = re.compile(r"threads\.(?:com|net)/@([A-Za-z0-9._]{1,30})/post/", re.IGNORECASE)

_ENABLED_CHANNELS = (
    select(source_pages)
    .select_from(source_pages.outerjoin(movies, movies.c.id == source_pages.c.movie_id))
    .where(
        source_pages.c.platform == "threads",
        source_pages.c.enabled == 1,
        (source_pages.c.movie_id.is_(None)) | (movies.c.enabled == 1),
    )
)


async def _last_run(url: str) -> dict[str, Any]:
    try:
        raw = await get_redis_client().get(LAST_KEY_TMPL.format(url=url))

        return json.loads(raw) if raw else {}
    except Exception as exc:  # noqa: BLE001 - không đọc được thì coi như chưa có lần đọc nào
        logger.warning("threads_channel_last_run_read_failed", error=exc, url=url)

        return {}


def _interval(source: dict[str, Any]) -> timedelta:
    base = settings.threads_channel_interval_hours * (1 if source.get("movie_id") else 2)

    return timedelta(hours=base * min(MAX_BACKOFF, 2 ** int(source.get("quiet_runs") or 0)))


def _due(source: dict[str, Any], now: datetime) -> bool:
    try:
        return now - datetime.fromisoformat(str(source.get("last_queued_at") or "")) >= _interval(source)
    except ValueError:
        return True


def _queued_before(source: dict[str, Any], cutoff: datetime) -> bool:
    try:
        return datetime.fromisoformat(str(source.get("last_queued_at") or "")) <= cutoff
    except ValueError:
        return True


async def _set_column_batch(column: str, values: dict[str, Any]) -> bool:
    """Ghi cột `column` của nhiều kênh (id -> giá trị) bằng UPDATE ... CASE, mỗi lô BATCH_ROWS dòng một lần gọi D1.
    False nếu có lô lỗi (đã log), không ném lỗi để không làm hỏng cả nhịp."""
    ids = list(values)
    ok = True

    for start in range(0, len(ids), BATCH_ROWS):
        chunk = ids[start : start + BATCH_ROWS]
        stmt = (
            update(source_pages)
            .where(source_pages.c.id.in_(chunk))
            .values({column: case({source_id: values[source_id] for source_id in chunk}, value=source_pages.c.id)})
        )

        try:
            result = await d1_exec(stmt, quiet=True)
        except Exception as exc:  # noqa: BLE001 - ghi lỗi một lô không được làm hỏng cả nhịp
            logger.warning("threads_channels_write_failed", column=column, rows=len(chunk), error=exc)
            ok = False
            continue

        if result is None:
            logger.warning("threads_channels_write_failed", column=column, rows=len(chunk))
            ok = False

    return ok


async def _load_last_runs(sources: list[dict[str, Any]]) -> dict[str, dict[str, Any]]:
    """Đọc song song lần đọc trước (Redis) của mọi kênh: url -> dict."""
    results = await asyncio.gather(*[_last_run(source["url"]) for source in sources])
    last_runs: dict[str, dict[str, Any]] = {}

    for source, last in zip(sources, results):
        last_runs[source["url"]] = last

    return last_runs


async def _sync_quiet_runs(sources: list[dict[str, Any]], last_runs: dict[str, dict[str, Any]]) -> None:
    """Cập nhật quiet_runs / page_id theo lần đọc trước của spider-hub; gom thành vài UPDATE theo lô thay vì từng kênh."""
    new_page_ids: dict[str, str] = {}
    new_quiet: dict[str, int] = {}

    for source in sources:
        last = last_runs.get(source["url"]) or {}

        if not last or last.get("status") != "ok":
            continue
        quiet = 0 if int(last.get("new") or 0) > 0 else int(source.get("quiet_runs") or 0) + 1

        if last.get("user_id") and not source.get("page_id"):
            new_page_ids[source["id"]] = str(last["user_id"])
            source["page_id"] = str(last["user_id"])

        if quiet != int(source.get("quiet_runs") or 0):
            new_quiet[source["id"]] = quiet
            source["quiet_runs"] = quiet

    if new_page_ids:
        await _set_column_batch("page_id", new_page_ids)

    if new_quiet:
        await _set_column_batch("quiet_runs", new_quiet)


def _since_days(last: dict[str, Any], now: datetime) -> int:
    """Lần đọc trước xong (đã tới mốc / hết bài) thì chỉ đọc phần mới, cộng 2 ngày phòng bài đăng trễ."""
    if last.get("status") != "ok" or last.get("stop_reason") not in ("since", "exhausted") or not last.get("at"):
        return SINCE_DAYS

    return max(1, min(SINCE_DAYS, int((now.timestamp() - float(last["at"])) / DAY_SECONDS) + 2))


async def _load_movie_titles(movie_ids: list[str]) -> dict[str, str]:
    """Tên phim của mọi movie_id bằng MỘT query (IN), chia lô nếu quá nhiều tham số.

    Args:
        movie_ids: Danh sách mã định danh của phim.
    """
    titles: dict[str, str] = {}

    for start in range(0, len(movie_ids), D1_MAX_PARAMS):
        chunk = movie_ids[start : start + D1_MAX_PARAMS]
        rows = await d1_exec(select(movies.c.id, movies.c.title).where(movies.c.id.in_(chunk)), quiet=True) or []

        for row in rows:
            titles[row["id"]] = row["title"]

    return titles


async def _load_keyword_ids(movie_ids: list[str], titles: dict[str, str]) -> dict[str, str | None]:
    """Từ khoá Threads của từng phim (movie_id -> keyword_id), mỗi phim gọi get_or_create_keyword đúng 1 lần, chạy song song có giới hạn."""
    semaphore = asyncio.Semaphore(KEYWORD_CONCURRENCY)

    async def one(movie_id: str) -> str | None:
        title = titles.get(movie_id)

        if not title:
            return None

        async with semaphore:
            keyword = await get_or_create_keyword(movie_id, "threads", title)

        if keyword is None:
            return None

        return keyword["id"]

    results = await asyncio.gather(*[one(movie_id) for movie_id in movie_ids])
    keyword_ids: dict[str, str | None] = {}

    for movie_id, keyword_id in zip(movie_ids, results):
        keyword_ids[movie_id] = keyword_id

    return keyword_ids


async def _push_channel(
    source: dict[str, Any], now: datetime, keyword_ids: dict[str, str | None], last_runs: dict[str, dict[str, Any]]
) -> bool:
    """Xếp một kênh vào hàng đợi (chỉ Redis). last_queued_at do fill_queue ghi một lô cuối nhịp."""
    keyword_id = None

    if source.get("movie_id"):
        keyword_id = keyword_ids.get(source["movie_id"])

        if keyword_id is None:
            return False
    request = {
        "type": "threads_channel",
        "platform": "threads",
        "page_url": source["url"],
        # None với kênh chung - ingest tự tìm phim theo nội dung bài.
        "keyword_id": keyword_id,
        "since_days": _since_days(last_runs.get(source["url"]) or {}, now),
        "run_id": str(uuid.uuid4()),
        "published_at": now.timestamp(),
    }
    await enqueue_published(request)  # hiện trên trang Hàng đợi
    await get_redis_client().lpush(QUEUE_KEY, json.dumps(request, ensure_ascii=False))

    return True


async def queue_channel(source: dict[str, Any], now: datetime) -> bool:
    """Xếp MỘT kênh ngay ("Chạy ngay" ở trang nguồn) và ghi last_queued_at luôn.

    Args:
        source: Nguồn của dữ liệu hoặc yêu cầu.
        now: Thời điểm dùng làm mốc để tính toán.
    """
    keyword_ids: dict[str, str | None] = {}

    if source.get("movie_id"):
        titles = await _load_movie_titles([source["movie_id"]])
        keyword_ids = await _load_keyword_ids([source["movie_id"]], titles)
    last_runs = {source["url"]: await _last_run(source["url"])}

    if not await _push_channel(source, now, keyword_ids, last_runs):
        return False
    await _set_column_batch("last_queued_at", {source["id"]: now.isoformat()})

    return True


async def fill_queue(now: datetime | None = None) -> int:
    """Một nhịp scheduler: nạp tối đa MAX_QUEUE_PER_TICK kênh tới hạn / rảnh vào hàng đợi, trả về số kênh đã xếp.
    Mọi truy vấn D1 gom theo lô (quiet_runs, tên phim, last_queued_at) để nhịp nằm trong ngân sách thời gian.

    Args:
        now: Thời điểm dùng làm mốc để tính toán (mặc định `None`).
    """
    now = now or datetime.now(tz=UTC)

    if not settings.threads_channels_enabled:
        return 0
    room = int(await crawl_setting("threads_channels_queue_target")) - await get_redis_client().llen(QUEUE_KEY)

    if room <= 0:
        return 0
    due, idle = [], []
    continuous = bool(await crawl_setting("threads_channels_continuous"))
    min_gap = timedelta(minutes=settings.threads_channels_min_gap_minutes)
    rows = await d1_exec(_ENABLED_CHANNELS, quiet=True) or []
    last_runs = await _load_last_runs(rows)
    await _sync_quiet_runs(rows, last_runs)

    for row in rows:
        if _due(row, now):
            due.append(row)
        elif continuous and _queued_before(row, now - min_gap):
            idle.append(row)
    due.sort(
        key=lambda r: (int(r.get("quiet_runs") or 0), 0 if r.get("movie_id") else 1, str(r.get("last_queued_at") or ""))
    )
    # Chạy liên tục (16/11/2026): hết kênh tới hạn thì đọc tiếp kênh đọc lâu nhất (đã quá min_gap) thay vì để worker rảnh.
    idle.sort(key=lambda r: str(r.get("last_queued_at") or ""))
    picked = (due + idle)[: min(room, MAX_QUEUE_PER_TICK)]
    movie_ids = []

    for row in picked:
        if row.get("movie_id") and row["movie_id"] not in movie_ids:
            movie_ids.append(row["movie_id"])
    titles = await _load_movie_titles(movie_ids) if movie_ids else {}
    keyword_ids = await _load_keyword_ids(movie_ids, titles)
    queued = 0
    queued_at: dict[str, str] = {}

    for row in picked:
        if await _push_channel(row, now, keyword_ids, last_runs):
            queued += 1
            queued_at[row["id"]] = now.isoformat()

    if queued_at:
        await _set_column_batch("last_queued_at", queued_at)

    if queued:
        logger.info("threads_channels_queued", queued=queued, due=len(due), idle=len(idle))

    return queued


def handle_from_post_url(url: str | None) -> str | None:
    """Xử lý địa chỉ URL `from_post`.

    Args:
        url: Địa chỉ URL cần xử lý.
    """
    match = _POST_URL_HANDLE.search(url or "")

    return match.group(1).lower() if match else None


async def suggest_authors(limit: int | None = None) -> list[dict[str, Any]]:
    """Tác giả Threads nói về >= SUGGEST_MIN_FILMS phim đang theo dõi, >= SUGGEST_MIN_POSTS bài liên quan trong 30 ngày,
    chưa có trong danh sách - nhiều bài trước.

    Args:
        limit: Số mục tối đa cần lấy hoặc xử lý (mặc định `None`).
    """
    since = (datetime.now(tz=UTC) - timedelta(days=SUGGEST_WINDOW_DAYS)).isoformat()
    p = posts_table.alias("p")
    rows = (
        await d1_exec(
            select(p.c.movie_id, p.c.author, func.min(p.c.url).label("url"), func.count().label("posts"))
            .select_from(p.join(movies, movies.c.id == p.c.movie_id))
            .where(
                p.c.platform == "threads",
                movies.c.enabled == 1,
                p.c.posted_at >= since,
                relevant_post(p),
                p.c.author.is_not(None),
                p.c.author != "",
            )
            .group_by(p.c.movie_id, p.c.author),
            quiet=True,
            timeout=60.0,
        )
        or []
    )
    taken = {
        r["url"]
        for r in await d1_exec(select(source_pages.c.url).where(source_pages.c.platform == "threads"), quiet=True) or []
    }
    by_handle: dict[str, dict[str, Any]] = {}

    for row in rows:
        handle = handle_from_post_url(row.get("url"))

        if not handle:
            continue
        url = f"https://www.threads.com/@{handle}"

        if url in taken:
            continue
        entry = by_handle.setdefault(handle, {"url": url, "name": row["author"], "posts": 0, "films": set()})
        entry["posts"] += int(row["posts"] or 0)
        entry["films"].add(row["movie_id"])
    out = [
        {"url": e["url"], "name": e["name"], "posts": e["posts"], "films": len(e["films"])}
        for e in by_handle.values()
        if e["posts"] >= SUGGEST_MIN_POSTS and len(e["films"]) >= SUGGEST_MIN_FILMS
    ]
    out.sort(key=lambda e: (-e["films"], -e["posts"]))

    return out[:limit] if limit else out


async def auto_add_authors(*, dry_run: bool = False) -> int:
    """Thêm tối đa settings.threads_channels_auto_add kênh chung từ suggest_authors()."""
    limit = settings.threads_channels_auto_add

    if limit <= 0:
        return 0
    picks = await suggest_authors(limit)

    if dry_run:
        return len(picks)
    now = datetime.now(tz=UTC).isoformat()

    for pick in picks:
        await d1_exec(
            insert(source_pages).values(
                id=f"src_{uuid.uuid4()}",
                platform="threads",
                url=pick["url"],
                name=pick["name"],
                movie_id=None,
                enabled=1,
                created_at=now,
                added_by="auto_threads",
                ai_reason=f"{pick['posts']} bài liên quan về {pick['films']} phim trong {SUGGEST_WINDOW_DAYS} ngày",
            ),
            quiet=True,
        )

    if picks:
        logger.info("threads_channels_auto_added", added=len(picks))

    return len(picks)

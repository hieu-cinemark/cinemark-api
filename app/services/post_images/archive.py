"""Lưu ảnh bài viết mới thu lên R2 (khoá media/posts/<platform>/<YYYY-MM>/<post_id>/<n>.<ext>).

Không thêm cột D1 (DB scraper gần đầy). Trạng thái nằm ở Redis:
  - cursor `scraped_at` của bài cuối đã xét: lượt sau chỉ đọc bài mới hơn nên D1 không bị quét lại cả 3 ngày mỗi 10 phút;
  - `done:<post_id>` (TTL 7 ngày): 'ok' hoặc 'failed' (mọi ảnh chết hẳn: 403/404/không phải ảnh/quá to) - không thử lại;
  - `retry` (hash post_id -> số lần thử): lỗi tạm (timeout, 5xx, ghi R2 lỗi), thử lại tối đa MAX_ATTEMPTS lượt.
Nguồn sự thật về "ảnh đã có" là chính R2 (khoá suy ra từ post_id): chế độ backfill kiểm tra tiền tố trên R2 trước khi tải.
"""

from __future__ import annotations

import asyncio
import json
from datetime import UTC, datetime, timedelta
from typing import Any

import httpx
from sqlalchemy import func, or_, select

from app.clients.databases.lake import list_keys, put_object
from app.clients.databases.redis import REDIS_KEY_PREFIX, get_redis_client
from app.core.config import settings
from app.core.logging import get_logger
from app.repositories.d1.sql import d1_exec
from app.repositories.d1.tables import posts as posts_table
from app.services.post_images import fetch

logger = get_logger(__name__)

KEY = f"{REDIS_KEY_PREFIX}post_image_archive:"
STATE_TTL_SECONDS = 7 * 86400
RETRY_TTL_SECONDS = 86400
MAX_ATTEMPTS = 3
# Job chỉ đọc bài tới (bây giờ - READ_LAG_MINUTES), cursor lùi OVERLAP_MINUTES mỗi lượt (xem run_once).
READ_LAG_MINUTES = 2
OVERLAP_MINUTES = 5
BACKFILL_PAGE = 200
MAX_BACKFILL_PAGES = 50


async def archived_keys(platform: str, posted_at: str | None, scraped_at: str | None, post_id: str) -> list[str]:
    """Khoá R2 các ảnh đã lưu của một bài (cho code phân tích sau này), theo đúng tháng mà job đã dùng làm khoá.

    Args:
        platform: Nền tảng của bài.
        posted_at: Ngày đăng (posts.posted_at).
        scraped_at: Ngày thu (posts.scraped_at).
        post_id: posts.id.
    """

    month = fetch.month_of(posted_at, scraped_at)

    return sorted(await list_keys(fetch.post_prefix(platform, month, post_id)))


async def candidates(
    since: str,
    limit: int,
    *,
    after: str | None = None,
    before: str | None = None,
    until: str | None = None,
    newest_first: bool = False,
) -> list[dict[str, Any]]:
    """Bài vào hệ thống từ `since` (first_seen_at), quét theo scraped_at; gồm cả bài `uncertain`, chỉ loại `not_related`.

    Args:
        since: Mốc first_seen_at tối thiểu (cũng là mốc scraped_at khi không có `after`).
        limit: Số dòng tối đa.
        after: Chỉ lấy scraped_at > mốc này (cursor).
        before: Chỉ lấy scraped_at < mốc này (phân trang backfill).
        until: Chỉ lấy scraped_at <= mốc này (chừa vài phút cho bài đang ghi dở).
        newest_first: Mới nhất trước (backfill); mặc định cũ nhất trước (job theo cursor).
    """

    p = posts_table
    cover = func.json_extract(p.c.raw_json, "$.cover_url").label("raw_cover_url")
    # first_seen_at (lúc bài vào hệ thống, không đổi khi cào lại) chặn việc tải lại bài cũ được cào lại; nhưng cột này KHÔNG có
    # index, nên cursor / khoảng quét vẫn đi theo scraped_at (có index idx_posts_scraped_at). Bài cũ hơn `since` về first_seen_at
    # (và bài cũ chưa có first_seen_at) bị loại.
    stmt = select(p.c.id, p.c.platform, p.c.posted_at, p.c.scraped_at, p.c.media_json, cover).where(
        p.c.first_seen_at >= since,
        or_(p.c.relevance_label.is_(None), p.c.relevance_label != "not_related"),
    )

    if after is not None:
        stmt = stmt.where(p.c.scraped_at > after)
    else:
        stmt = stmt.where(p.c.scraped_at >= since)

    if before is not None:
        stmt = stmt.where(p.c.scraped_at < before)

    if until is not None:
        stmt = stmt.where(p.c.scraped_at <= until)

    if newest_first:
        stmt = stmt.order_by(p.c.scraped_at.desc())
    else:
        stmt = stmt.order_by(p.c.scraped_at.asc())
    rows = await d1_exec(stmt.limit(limit), timeout=60.0)

    return rows or []


async def rows_for_ids(post_ids: list[str]) -> list[dict[str, Any]]:
    """Bài theo danh sách id (các bài đang chờ thử lại)."""

    if not post_ids:
        return []
    p = posts_table
    cover = func.json_extract(p.c.raw_json, "$.cover_url").label("raw_cover_url")
    ids = func.json_each(json.dumps(post_ids)).table_valued("value")
    rows = await d1_exec(
        select(p.c.id, p.c.platform, p.c.posted_at, p.c.scraped_at, p.c.media_json, cover).select_from(
            p.join(ids, ids.c.value == p.c.id)
        ),
        timeout=60.0,
    )

    return rows or []


async def is_done(post_ids: list[str]) -> set[str]:
    """Các id đã có dấu `done` trong Redis."""

    if not post_ids:
        return set()
    values = await get_redis_client().mget([f"{KEY}done:{post_id}" for post_id in post_ids])

    return {post_id for post_id, value in zip(post_ids, values, strict=True) if value}


async def mark_done(post_id: str, outcome: str) -> None:
    """Đánh dấu bài đã xử lý xong ('ok' hoặc 'failed'), và gỡ khỏi hàng chờ thử lại."""
    redis = get_redis_client()
    await redis.set(f"{KEY}done:{post_id}", outcome, ex=STATE_TTL_SECONDS)
    await redis.hdel(f"{KEY}retry", post_id)


async def mark_retry(post_id: str) -> str:
    """Ghi nhận lỗi tạm. Trả 'retry' nếu còn được thử lại, 'failed' nếu đã quá MAX_ATTEMPTS (đã đánh dấu done)."""
    redis = get_redis_client()
    attempts = int(await redis.hincrby(f"{KEY}retry", post_id, 1))
    await redis.expire(f"{KEY}retry", RETRY_TTL_SECONDS)

    if attempts >= MAX_ATTEMPTS:
        await mark_done(post_id, "failed")

        return "failed"

    return "retry"


async def archive_post(client: httpx.AsyncClient, row: dict[str, Any]) -> tuple[str, int, int]:
    """Lưu ảnh của một bài lên R2. Trả (kết quả, số ảnh đã lưu, số byte).

    Kết quả: 'ok' (>= 1 ảnh), 'failed' (mọi ảnh chết hẳn), 'retry' (có lỗi tạm, chưa lưu được ảnh nào), 'noimage' (bài không có link ảnh).
    """

    urls = fetch.extract_image_urls(row.get("media_json"), row.get("raw_cover_url"))

    if not urls:
        return "noimage", 0, 0
    month = fetch.month_of(row.get("posted_at"), row.get("scraped_at"))
    saved = 0
    total_bytes = 0
    transient = False

    for url in urls:
        downloaded = await fetch.download_image(client, url)

        if downloaded.data is None:
            if not downloaded.permanent:
                transient = True
            logger.info(
                "post_image_archive_download_failed",
                post_id=row["id"],
                platform=row["platform"],
                reason=downloaded.reason,
                permanent=downloaded.permanent,
            )
            continue
        key = fetch.image_key(row["platform"], month, row["id"], saved, fetch.guess_ext(downloaded.content_type, url))

        try:
            await put_object(
                key,
                downloaded.data,
                content_type=downloaded.content_type,
                metadata={
                    "post_id": str(row["id"]),
                    "source_url_hash": fetch.url_hash(url),
                    "fetched_at": datetime.now(UTC).isoformat(timespec="seconds"),
                },
            )
        except Exception as exc:  # noqa: BLE001 - lỗi R2 là lỗi tạm, thử lại lượt sau
            transient = True
            logger.warning("post_image_archive_upload_failed", post_id=row["id"], error=exc)
            continue
        saved += 1
        total_bytes += len(downloaded.data)

    if saved > 0:
        return "ok", saved, total_bytes

    if transient:
        return "retry", 0, 0

    return "failed", 0, 0


async def _collect_backfill(since: str, limit: int, dry_run: bool) -> tuple[list[dict[str, Any]], int]:
    """Backfill: duyệt từ mới tới cũ theo trang, lọc bài đã xong, tới khi đủ `limit` bài cần làm hoặc hết bài. Trả (bài cần làm, số bài đã duyệt)."""

    todo: list[dict[str, Any]] = []
    scanned = 0
    before: str | None = None

    for _ in range(MAX_BACKFILL_PAGES):
        page = await candidates(since, BACKFILL_PAGE, before=before, newest_first=True)

        if not page:
            break
        scanned += len(page)
        done = await _done_or_none([row["id"] for row in page], dry_run)

        for row in page:
            if row["id"] not in done and len(todo) < limit:
                todo.append(row)

        if len(todo) >= limit or len(page) < BACKFILL_PAGE:
            break
        before = page[-1]["scraped_at"]

    return todo, scanned


async def _done_or_none(post_ids: list[str], dry_run: bool) -> set[str]:
    """`is_done`, nhưng khi chạy thử trên máy không có Redis thì coi như chưa bài nào xong (lỗi Redis ở lượt thật vẫn nổ)."""

    try:
        return await is_done(post_ids)
    except Exception:
        if not dry_run:
            raise

        return set()


async def _process_row(client: httpx.AsyncClient, row: dict[str, Any], stats: dict[str, int], check_r2: bool) -> None:
    """Xử lý một bài; MỌI lỗi (kể cả R2 / Redis) chỉ log và xếp thử lại, không được làm hỏng cả lượt."""

    try:
        if check_r2:
            month = fetch.month_of(row.get("posted_at"), row.get("scraped_at"))

            if await list_keys(fetch.post_prefix(row["platform"], month, row["id"])):
                await mark_done(row["id"], "ok")
                stats["posts_skipped"] += 1

                return
        result, images, size = await archive_post(client, row)

        if result == "ok":
            await mark_done(row["id"], "ok")
        elif result == "failed":
            await mark_done(row["id"], "failed")
        elif result == "noimage":
            await mark_done(row["id"], "noimage")
        elif result == "retry":
            result = await mark_retry(row["id"])
        stats[f"posts_{result}"] += 1
        stats["images"] += images
        stats["bytes"] += size
    except Exception as exc:  # noqa: BLE001 - một bài lỗi không được giết cả lượt
        logger.warning("post_image_archive_post_failed", post_id=row.get("id"), error=exc)
        stats["posts_error"] += 1

        try:
            await mark_retry(row["id"])
        except Exception as retry_exc:  # noqa: BLE001 - Redis hỏng: bài sẽ được cursor / lượt sau xét lại
            logger.warning("post_image_archive_post_failed", post_id=row.get("id"), error=retry_exc)


async def run_once(
    *, backfill_days: int | None = None, limit: int | None = None, dry_run: bool = False, check_r2: bool = False
) -> dict[str, int]:
    """Một lượt lưu ảnh. Mặc định (job): đọc bài mới hơn cursor Redis. `backfill_days` đặt: quét ngược N ngày, không đụng cursor.

    Job theo cursor chỉ đọc bài tới (bây giờ - READ_LAG_MINUTES) và lùi cursor OVERLAP_MINUTES mỗi lượt để không sót bài đang ghi
    dở; bài đọc lại đã có khoá `done` nên không tải lần hai. Cursor chỉ tiến theo bài đọc từ D1 (không theo bài chờ thử lại).

    Args:
        backfill_days: Quét ngược số ngày này (chế độ backfill); None = chế độ job theo cursor.
        limit: Số bài tối đa (mặc định post_image_archive_batch).
        dry_run: Chỉ liệt kê, không tải / ghi R2 / ghi Redis.
        check_r2: Hỏi R2 xem bài đã có ảnh chưa trước khi tải (dùng khi backfill).
    """

    redis = get_redis_client()
    limit = limit or settings.post_image_archive_batch
    now = datetime.now(UTC)
    floor = (now - timedelta(days=backfill_days or settings.post_image_archive_days)).isoformat()
    stats = {
        "candidates": 0,
        "posts_ok": 0,
        "posts_failed": 0,
        "posts_retry": 0,
        "posts_noimage": 0,
        "posts_skipped": 0,
        "posts_error": 0,
        "images": 0,
        "bytes": 0,
    }
    newest_fresh: str | None = None
    cursor: str | None = None

    if backfill_days is None:
        cursor = await redis.get(f"{KEY}cursor")
        after = floor

        if cursor:
            after = max(floor, (datetime.fromisoformat(cursor) - timedelta(minutes=OVERLAP_MINUTES)).isoformat())
        until = (now - timedelta(minutes=READ_LAG_MINUTES)).isoformat()
        fresh = await candidates(floor, limit, after=after, until=until)
        seen = {row["id"] for row in fresh}
        retry_ids = [post_id for post_id in await redis.hkeys(f"{KEY}retry") if post_id not in seen][:limit]
        retry_rows = await rows_for_ids(retry_ids)
        found = {row["id"] for row in retry_rows}

        for post_id in retry_ids:
            if post_id not in found:
                await redis.hdel(f"{KEY}retry", post_id)
        rows = fresh + retry_rows
        stats["candidates"] = len(rows)
        stamps = [row["scraped_at"] for row in fresh if row.get("scraped_at")]

        if stamps:
            newest_fresh = max(stamps)
        done = await _done_or_none([row["id"] for row in rows], dry_run)
        todo = []

        for row in rows:
            if row["id"] in done:
                stats["posts_skipped"] += 1
            else:
                todo.append(row)
    else:
        todo, stats["candidates"] = await _collect_backfill(floor, limit, dry_run)

    if dry_run:
        for row in todo[:10]:
            urls = fetch.extract_image_urls(row.get("media_json"), row.get("raw_cover_url"))
            logger.info("post_image_archive_preview", post_id=row["id"], platform=row["platform"], images=len(urls))
        stats["posts_noimage"] = sum(
            1 for row in todo if not fetch.extract_image_urls(row.get("media_json"), row.get("raw_cover_url"))
        )

        return stats
    sem = asyncio.Semaphore(settings.post_image_archive_concurrency)

    async with fetch.new_client() as client:

        async def work(row: dict[str, Any]) -> None:
            async with sem:
                await _process_row(client, row, stats, check_r2)

        await asyncio.gather(*(work(row) for row in todo))

    if backfill_days is None and newest_fresh and (not cursor or newest_fresh > cursor):
        await redis.set(f"{KEY}cursor", newest_fresh, ex=STATE_TTL_SECONDS)

    return stats


async def url_counts_by_platform(days: int, limit: int) -> dict[str, dict[str, int]]:
    """Thống kê chạy thử: theo nền tảng, số bài và số link ảnh tìm được trong `limit` bài mới nhất của `days` ngày."""
    since = (datetime.now(UTC) - timedelta(days=days)).isoformat()
    out: dict[str, dict[str, int]] = {}

    for row in await candidates(since, limit, newest_first=True):
        item = out.setdefault(row["platform"], {"posts": 0, "image_urls": 0, "posts_without_image": 0})
        count = len(fetch.extract_image_urls(row.get("media_json"), row.get("raw_cover_url")))
        item["posts"] += 1
        item["image_urls"] += count

        if count == 0:
            item["posts_without_image"] += 1

    return out

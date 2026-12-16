"""Hiệu quả từng từ khoá Facebook/Threads và tự điều chỉnh.

Đo 01-15/10/2026: một số từ khoá gần như chỉ đem về rác (Threads #QuyAnTang4 0%, Facebook "Mật Mã Đông Dương" 4%,
"Loạn Thế" 11%) trong khi từ khoá khác trên 90% - nhưng mọi từ khoá được cào như nhau, tốn tài khoản/proxy như nhau.

Hiệu quả = (bài khớp từ khoá / tên phim trong lúc cào) x (bài liên quan / bài đã lưu):
- vế đầu: bộ đếm spider-hub ghi ở Redis (spiders/keyword_filter.py save_yield) - bài lạc đề bị bỏ ngay trong spider nên
  không có trong D1;
- vế sau: bài lưu trong WINDOW_DAYS ngày qua có RELEVANT_POST_SQL (AI/quy tắc có thể vẫn chấm không liên quan).

Mỗi lượt cào theo lịch (scheduler/crawl_slots.trigger_platform) gọi plan_crawl:
- từ khoá có từ MIN_SAMPLE bài mà hiệu quả < PAUSE_BELOW -> tắt (enabled = 0), ghi lý do ở PAUSED_KEY (tab từ khoá
  thấy được, bật lại tay được). Không tắt từ khoá cuối cùng còn bật của phim trên nền tảng đó - chỉ giảm trang;
- hiệu quả < LOW_BELOW -> chỉ cào LOW_PAGES trang (trang đầu của tìm kiếm là phần tốt nhất);
- còn lại / chưa đủ mẫu -> mặc định của spider.
Từ khoá ÍT BÀI (76/150 từ khoá FB và 78/103 Threads ra <= 20 bài/tuần, 28 và 31 cái ra 0 bài) không bao giờ đủ
MIN_SAMPLE nên trước đây luôn được cào đủ trang (FB: cả lượt quét 60 ngày, 16 khoảng) - tốn request của tài khoản mà gần
như không có bài. Giờ: lưu < LOW_VOLUME_STORED bài trong WINDOW_DAYS ngày -> LOW_VOLUME_PAGES trang; 0 bài -> chỉ cào mỗi
ZERO_EVERY_DAYS ngày một lần (mỗi từ khoá một ngày lệch nhau để rải tải).
"""

from __future__ import annotations

import json
import zlib
from datetime import UTC, datetime, timedelta
from typing import Any

from sqlalchemy import case, func, select

from app.clients.databases.redis import REDIS_KEY_PREFIX, get_redis_client
from app.core.constants import META_PLATFORMS as PLATFORMS
from app.core.jsonutil import loads_or_none
from app.core.logging import get_logger
from app.repositories.d1.movies.keywords import enable_keyword
from app.repositories.d1.posts.post_filters import relevant_post
from app.repositories.d1.sql import d1_exec
from app.repositories.d1.tables import keywords as keywords_table
from app.repositories.d1.tables import posts

logger = get_logger(__name__)

WINDOW_DAYS = 14
MIN_SAMPLE = 150
PAUSE_BELOW = 0.10
LOW_BELOW = 0.40
LOW_PAGES = 20
# Từ khoá mới tạo chưa đủ ngày thì chưa đánh giá.
MIN_AGE = timedelta(days=3)
LOW_VOLUME_STORED = 30
LOW_VOLUME_PAGES = 5
ZERO_EVERY_DAYS = 3

YIELD_KEY_TMPL = f"{REDIS_KEY_PREFIX}keyword_yield:{{keyword_id}}:{{kind}}"
PAUSED_KEY = f"{REDIS_KEY_PREFIX}keyword_yield:paused"


async def _spider_counts(keyword_ids: list[str]) -> dict[str, tuple[int, int]]:
    if not keyword_ids:
        return {}
    redis = get_redis_client()
    pipe = redis.pipeline()

    for keyword_id in keyword_ids:
        pipe.get(YIELD_KEY_TMPL.format(keyword_id=keyword_id, kind="matched"))
        pipe.get(YIELD_KEY_TMPL.format(keyword_id=keyword_id, kind="dropped"))
    values = await pipe.execute()
    out: dict[str, tuple[int, int]] = {}

    for index, keyword_id in enumerate(keyword_ids):
        matched, dropped = int(values[2 * index] or 0), int(values[2 * index + 1] or 0)

        if matched or dropped:
            out[keyword_id] = (matched, dropped)

    return out


async def keyword_yields(platform: str) -> dict[str, dict[str, Any]]:
    """keyword_id -> {stored, relevant, matched, dropped, sample, ratio} cho các từ khoá của nền tảng (cả từ khoá đã tắt).

    Args:
        platform: Nền tảng có dữ liệu cần xử lý.
    """
    since = (datetime.now(tz=UTC) - timedelta(days=WINDOW_DAYS)).isoformat()
    p = posts.alias("p")
    rows = (
        await d1_exec(
            select(
                p.c.keyword_id,
                func.count().label("stored"),
                func.sum(case((relevant_post(p), 1), else_=0)).label("relevant"),
            )
            .where(p.c.platform == platform, p.c.scraped_at >= since, p.c.keyword_id.is_not(None))
            .group_by(p.c.keyword_id),
            quiet=True,
            timeout=60.0,
        )
        or []
    )
    keyword_rows = (
        await d1_exec(select(keywords_table.c.id).where(keywords_table.c.platform == platform), quiet=True) or []
    )
    ids = [str(row["id"]) for row in keyword_rows]
    spider = await _spider_counts(ids)
    stored = {str(row["keyword_id"]): (int(row["stored"] or 0), int(row["relevant"] or 0)) for row in rows}
    out: dict[str, dict[str, Any]] = {}

    for keyword_id in ids:
        saved, relevant = stored.get(keyword_id, (0, 0))
        matched, dropped = spider.get(keyword_id, (0, 0))
        stored_ratio = relevant / saved if saved else 1.0

        if matched + dropped:
            # Có bộ đếm spider: phần bị bỏ ở spider là rác, phần giữ lại còn bị AI/quy tắc lọc tiếp theo tỉ lệ ở D1.
            sample, ratio = matched + dropped, (matched / (matched + dropped)) * stored_ratio
        elif saved:
            sample, ratio = saved, stored_ratio  # lượt cào trước bản spider có bộ đếm - chỉ dựa vào D1
        else:
            continue
        out[keyword_id] = {
            "stored": saved,
            "relevant": relevant,
            "matched": matched,
            "dropped": dropped,
            "sample": sample,
            "ratio": round(ratio, 3),
        }

    return out


async def paused_keywords() -> dict[str, dict[str, Any]]:
    """Lấy các từ khoá đang tạm dừng thu thập."""
    raw = await get_redis_client().hgetall(PAUSED_KEY) or {}
    out = {}

    for key, value in raw.items():
        parsed = loads_or_none(value, source="keyword_paused")

        if parsed is not None:
            out[key.decode() if isinstance(key, bytes) else key] = parsed

    return out


async def plan_crawl(
    platform: str, keywords: list[dict[str, Any]], *, dry_run: bool = False
) -> tuple[list[dict[str, Any]], dict[str, int]]:
    """(từ khoá còn cào, keyword_id -> max_pages cho từ khoá kém). Tắt luôn từ khoá rác trong D1. Lỗi đo -> cào như cũ."""

    if platform not in PLATFORMS or not keywords:
        return keywords, {}

    try:
        yields = await keyword_yields(platform)
        created = {
            str(row["id"]): str(row.get("created_at") or "")
            for row in await d1_exec(
                select(keywords_table.c.id, keywords_table.c.created_at).where(
                    keywords_table.c.platform == platform, keywords_table.c.enabled == 1
                ),
                quiet=True,
            )
            or []
        }
    except Exception as exc:  # noqa: BLE001 - không đo được thì cào như cũ, không chặn lịch
        logger.warning("keyword_yield_failed", platform=platform, error=exc)

        return keywords, {}

    now = datetime.now(tz=UTC)
    per_movie: dict[str, int] = {}

    for keyword in keywords:
        per_movie[keyword["movie_id"]] = per_movie.get(keyword["movie_id"], 0) + 1

    keep: list[dict[str, Any]] = []
    pages: dict[str, int] = {}
    rank: dict[str, int] = {}
    skipped_zero = 0
    redis = get_redis_client()

    for keyword in keywords:
        stats = yields.get(str(keyword["id"]))

        try:
            made = datetime.fromisoformat(created.get(str(keyword["id"]), ""))
            old_enough = now - (made if made.tzinfo else made.replace(tzinfo=UTC)) >= MIN_AGE
        except ValueError:
            old_enough = True

        if not old_enough:
            rank[str(keyword["id"])] = -1  # từ khoá mới: chưa đo được, cho chạy sớm để có số liệu
            keep.append(keyword)
            continue
        rank[str(keyword["id"])] = -int((stats or {}).get("relevant") or 0)
        stored = stats["stored"] if stats else 0

        if stored == 0 and not _zero_yield_turn(str(keyword["id"]), now):
            skipped_zero += 1
            continue
        low_volume = stored < LOW_VOLUME_STORED

        if not stats or stats["sample"] < MIN_SAMPLE:
            if low_volume:
                pages[str(keyword["id"])] = LOW_VOLUME_PAGES
            keep.append(keyword)
            continue

        if stats["ratio"] < PAUSE_BELOW and per_movie[keyword["movie_id"]] > 1:
            per_movie[keyword["movie_id"]] -= 1
            entry = {"keyword": keyword["keyword"], "platform": platform, "at": now.isoformat(), **stats}
            if not dry_run:
                await enable_keyword(keyword["id"], False)
                await redis.hset(PAUSED_KEY, str(keyword["id"]), json.dumps(entry))
            logger.info("keyword_auto_paused", telegram=not dry_run, dry_run=dry_run, keyword_id=keyword["id"], **entry)
            continue

        if low_volume:
            pages[str(keyword["id"])] = LOW_VOLUME_PAGES
        elif stats["ratio"] < LOW_BELOW:
            pages[str(keyword["id"])] = LOW_PAGES
        keep.append(keyword)
    # tài khoản FB có hạn mức request/ngày - từ khoá ra nhiều bài liên quan nhất (WINDOW_DAYS) xếp hàng trước
    # để phần hạn mức đầu ngày dồn vào đó; từ khoá yếu ở cuối, hết hạn mức thì đợi lượt sau.
    keep.sort(key=lambda keyword: rank.get(str(keyword["id"]), 0))
    logger.info(
        "keyword_crawl_planned",
        platform=platform,
        keywords=len(keywords),
        crawled=len(keep),
        skipped_zero_yield=skipped_zero,
        reduced_pages=len(pages),
        dry_run=dry_run,
    )

    return keep, pages


def _zero_yield_turn(keyword_id: str, now: datetime) -> bool:
    """Từ khoá 0 bài chỉ được cào mỗi ZERO_EVERY_DAYS ngày một lần, lệch ngày theo keyword_id (ổn định giữa các lượt).

    Args:
        keyword_id: Mã định danh từ khoá.
        now: Thời điểm dùng làm mốc để tính toán.
    """

    return (now.toordinal() + zlib.crc32(keyword_id.encode())) % ZERO_EVERY_DAYS == 0

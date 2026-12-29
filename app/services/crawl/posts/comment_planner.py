"""Chọn bài để cào bình luận, chạy mỗi giờ theo từng phim đang theo dõi.

1. Bài nóng: bài 72 giờ gần đây xếp theo tốc độ tương tác, lấy `hot_per_movie` bài mỗi phim. Bài chưa quét thì quét
   `HOT_FIRST_PAGES` trang; bài đã quét được quét lại theo nhịp giảm dần khi số bình luận tăng đáng kể.
2. Mẫu phân tầng (2 lượt/ngày): chia bài 24 giờ theo khung 6 giờ x loại nguồn, lấy ngẫu nhiên `SAMPLE_PER_CELL` bài
   mỗi ô, để phần "khán giả nói gì" không bị bài quảng bá chi phối.
3. AI chọn: bài nhiều bình luận được chấm điểm (`comment_value`); điểm cao thì quét sâu, điểm thấp (minigame, quảng cáo)
   bị loại khỏi hai lớp trên.

`MAX_PUBLISH_PER_ROUND` (và `MAX_PUBLISH_BY_PLATFORM`) giới hạn số request mỗi nền tảng mỗi giờ. Trước khi đẩy job chỉ ghi lease
`comments_queued_at`; `comments_crawled_at` chỉ ghi khi spider-hub báo job xong, để job hỏng được thử lại.
"""

from __future__ import annotations

import json
import random
import re
import uuid
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any

from sqlalchemy import case, func, select, update

from app.clients.databases.redis import REDIS_KEY_PREFIX, get_redis_client
from app.clients.utils.kafka import publish_comments_crawl_request
from app.core.logging import get_logger
from app.core.text import fold_vietnamese
from app.core.time import VN_TZ
from app.repositories.d1.authors.author_reputation import reputable_authors
from app.repositories.d1.posts.post_filters import relevant_post
from app.repositories.d1.sql import d1_exec, json_values
from app.repositories.d1.tables import movies, posts
from app.services.accounts.config_db.proxy_settings import crawl_setting
from app.services.crawl.posts.comment_value import judge_new_posts, load_scores

logger = get_logger(__name__)

HOT_WINDOW = timedelta(hours=72)
SAMPLE_WINDOW = timedelta(hours=24)
HOT_FIRST_PAGES = 5
# Quét lại chỉ lấy 1 trang (nông nhưng dày: bài trẻ được quét lại mỗi 1-2 giờ, comment mới nằm ở trang đầu).
HOT_REFRESH_PAGES = 1
# Ghi đè theo nền tảng (số trang TRƯỚC khi nhân PAGE_MULTIPLIER): Threads quét lần đầu 3 x 2 = 6 trang (dùng tài khoản đăng nhập,
# không ép mạnh); Facebook giữ nguyên số trang cũ (5 lần đầu, 2 x 2 = 4 trang khi quét lại).
HOT_FIRST_PAGES_BY_PLATFORM = {"threads": 3}
HOT_REFRESH_PAGES_BY_PLATFORM = {"facebook": 2}
SAMPLE_PAGES = 2
SAMPLE_PER_CELL = 2
SAMPLE_SLOT_HOURS = 6
# Số request tối đa mỗi nền tảng mỗi giờ: mặc định 600, Threads (tài khoản đăng nhập) chỉ 200.
MAX_PUBLISH_PER_ROUND = 600
MAX_PUBLISH_BY_PLATFORM = {"threads": 200}
# Quét lại bài nóng: (tuổi bài tối đa, khoảng cách tối thiểu giữa hai lần quét). Mặc định (TikTok...) dày: bài <= 24 giờ mỗi 1 giờ,
# <= 72 giờ mỗi 4 giờ; Threads vừa phải; Facebook giữ nhịp cũ.
REFRESH_EVERY = ((timedelta(hours=24), timedelta(hours=1)), (timedelta(hours=72), timedelta(hours=4)))
REFRESH_EVERY_BY_PLATFORM = {
    "threads": ((timedelta(hours=24), timedelta(hours=2)), (timedelta(hours=72), timedelta(hours=8))),
    "facebook": ((timedelta(hours=24), timedelta(hours=3)), (timedelta(hours=72), timedelta(hours=12))),
}
# Số comment nền tảng báo phải tăng ít nhất chừng này (tuyệt đối hoặc tỷ lệ) mới đáng quét lại.
MIN_NEW_REPLIES = 5
MIN_NEW_REPLIES_RATIO = 0.1
# Ngưỡng số reply tối thiểu riêng của Threads (thấp hơn comments_min_count): bài Threads ít reply hơn hẳn và số reply chỉ
# được cập nhật khi tìm kiếm gặp lại bài, giữ ngưỡng chung thì gần như không bài nào được cào (29/12/2026).
THREADS_MIN_COMMENTS = 3
# reply_count của bài chỉ được cập nhật khi lượt crawl BÀI tìm lại đúng bài đó (lượt crawl comment không cập nhật nó),
# nên không thể chỉ dựa vào nó: bài dưới YOUNG_POST_AGE thì cứ YOUNG_REFRESH_EVERY (theo nền tảng) lại quét lại dù reply_count chưa đổi.
YOUNG_POST_AGE = timedelta(hours=24)
YOUNG_REFRESH_EVERY = timedelta(hours=1)
YOUNG_REFRESH_EVERY_BY_PLATFORM = {"threads": timedelta(hours=2), "facebook": timedelta(hours=6)}
# Phim "đang theo dõi": ra rạp trong khoảng này quanh hôm nay (cùng định nghĩa "đang chiếu" với trang Social Topic).
SHOWING_BEFORE = timedelta(days=60)
SHOWING_AFTER = timedelta(days=30)
# Lớp 3 (AI chọn): xét bài trong VALUE_WINDOW, quét bài điểm cao, bỏ bài điểm thấp khỏi mọi lớp.
VALUE_WINDOW = timedelta(days=7)
VALUE_PICK_SCORE = 70
VALUE_SKIP_SCORE = 20
VALUE_PER_MOVIE = 8
VALUE_PAGES = 5
# Nhân số trang theo nền tảng: Facebook Comet ~10 comment/trang, Threads cũng ít - cùng số trang với TikTok
# (20-50 comment/trang) thì bài FB/Threads chỉ được vài chục comment. Vừa phải vì tài khoản Facebook còn ít.
PAGE_MULTIPLIER = {"facebook": 2, "threads": 2}
# Lease xếp hàng: job thường báo kết thúc rồi nhả; chỉ khi mất luôn tín hiệu đó (consumer chết, message mất) mới phải chờ hết
# hạn này. Rộng hơn hàng tồn comment Facebook lâu nhất.
QUEUE_LEASE = timedelta(hours=24)
# Giữ đúng tên key của spider-hub (runtime/task_queue.py); mỗi nhịp scheduler xử lý tối đa từng này tín hiệu.
COMMENT_COMPLETIONS_KEY = f"{REDIS_KEY_PREFIX}comment_crawl_completions"
COMPLETIONS_PER_TICK = 100

SOURCE_OFFICIAL = "chinh_chu"
SOURCE_MEDIA = "trang_tin"
SOURCE_PERSONAL = "ca_nhan"


@dataclass(frozen=True)
class CrawlPick:
    """Bài viết được chọn kèm điều kiện thu thập bình luận."""

    post_id: str
    external_id: str
    url: str
    platform: str
    movie_id: str
    max_pages: int
    reason: str
    reply_count: int


def max_publish(platform: str) -> int:
    """Số request tối đa mỗi giờ của nền tảng.

    Args:
        platform: Nền tảng có dữ liệu cần xử lý.
    """

    return MAX_PUBLISH_BY_PLATFORM.get(platform, MAX_PUBLISH_PER_ROUND)


def first_pages(platform: str) -> int:
    """Số trang (trước khi nhân PAGE_MULTIPLIER) của lần quét đầu bài nóng.

    Args:
        platform: Nền tảng có dữ liệu cần xử lý.
    """

    return HOT_FIRST_PAGES_BY_PLATFORM.get(platform, HOT_FIRST_PAGES)


def refresh_pages(platform: str) -> int:
    """Số trang (trước khi nhân PAGE_MULTIPLIER) của lần quét lại bài nóng.

    Args:
        platform: Nền tảng có dữ liệu cần xử lý.
    """

    return HOT_REFRESH_PAGES_BY_PLATFORM.get(platform, HOT_REFRESH_PAGES)


def _plain(text: str | None) -> str:
    return re.sub(r"[^a-z0-9]", "", fold_vietnamese(text))


def _parse_time(value: str | None) -> datetime | None:
    """Phân tích thời gian.

    Returns:
        Thời điểm xác định được hoặc `None` khi không tạo được kết quả.
    """
    if not value:
        return None

    try:
        parsed = datetime.fromisoformat(value)
    except ValueError:
        return None

    return parsed if parsed.tzinfo else parsed.replace(tzinfo=UTC)


def _num(value: Any) -> int:
    try:
        return int(value or 0)
    except TypeError, ValueError:
        return 0


def enough_comments(rows: list[dict[str, Any]], min_count: int) -> list[dict[str, Any]]:
    """Bài đáng cào bình luận: ít nhất `min_count` bình luận theo số nền tảng báo (reply_count), tối thiểu 1. Bài ít bình luận
    tốn một job (và request của tài khoản) mà gần như không ra dữ liệu - bỏ ở mọi lượt tự động (18/11/2026).

    Args:
        rows: Danh sách bản ghi nguồn.
        min_count: Số lượng của `min`.
    """
    floor = max(1, int(min_count))

    return [row for row in rows if _num(row.get("reply_count")) >= floor]


def min_comments_for(platform: str, setting: int) -> int:
    """Số bình luận tối thiểu để một bài được xếp cào theo nền tảng.

    Args:
        platform: Nền tảng có dữ liệu cần xử lý.
        setting: Giá trị comments_min_count trên dashboard.
    """
    if platform == "threads":
        return min(int(setting), THREADS_MIN_COMMENTS)

    return int(setting)


def velocity(row: dict[str, Any], now: datetime) -> float:
    """Tương tác mỗi giờ kể từ lúc đăng (comment tính gấp 3 như engagement_score; tối thiểu 1 giờ để bài vừa
    đăng không thành vô hạn).

    Args:
        row: Một bản ghi nguồn.
        now: Thời điểm dùng làm mốc để tính toán.
    """
    posted = _parse_time(row.get("posted_at")) or now
    hours = max((now - posted).total_seconds() / 3600, 1.0)
    interactions = _num(row.get("like_count")) + 3 * _num(row.get("reply_count")) + _num(row.get("shares"))

    return interactions / hours


def queued_recently(row: dict[str, Any], now: datetime) -> bool:
    """Bài đã có job comment đang xếp hàng/đang chạy (lease còn hạn) - lượt này không xếp trùng.

    Args:
        row: Một bản ghi nguồn.
        now: Thời điểm dùng làm mốc để tính toán.
    """
    queued_at = _parse_time(row.get("comments_queued_at"))

    return queued_at is not None and now - queued_at < QUEUE_LEASE


def refresh_due(row: dict[str, Any], now: datetime) -> bool:
    """Bài nóng đã từng quét: đến lượt quét lại chưa? Theo tuổi bài (REFRESH_EVERY) và khi số comment nền tảng báo đã
    tăng đáng kể so với lần quét trước - riêng bài còn trẻ (YOUNG_POST_AGE) thì cứ YOUNG_REFRESH_EVERY quét lại.

    Args:
        row: Một bản ghi nguồn.
        now: Thời điểm dùng làm mốc để tính toán.
    """
    crawled_at = _parse_time(row.get("comments_crawled_at"))

    if crawled_at is None:
        return True
    posted = _parse_time(row.get("posted_at")) or crawled_at
    age = now - posted
    platform = str(row.get("platform") or "")
    schedule = REFRESH_EVERY_BY_PLATFORM.get(platform, REFRESH_EVERY)
    gap = next((every for max_age, every in schedule if age <= max_age), None)

    if gap is None or now - crawled_at < gap:
        return False

    if age <= YOUNG_POST_AGE and now - crawled_at >= YOUNG_REFRESH_EVERY_BY_PLATFORM.get(platform, YOUNG_REFRESH_EVERY):
        return True
    before = _num(row.get("comments_crawled_replies"))
    grown = _num(row.get("reply_count")) - before

    return grown >= max(MIN_NEW_REPLIES, before * MIN_NEW_REPLIES_RATIO)


def source_type(row: dict[str, Any], reputable: set[tuple[str, str]]) -> str:
    """Chính chủ: tên tài khoản chứa tên phim (vd. "traibuonnguoimovie"); trang tin: tác giả đã đăng về nhiều phim
    (author_reputation); còn lại: cá nhân."""
    title = _plain(row.get("movie_title"))
    author = row.get("author") or ""

    if len(title) >= 6 and title in _plain(author):
        return SOURCE_OFFICIAL

    if (row.get("platform"), author) in reputable:
        return SOURCE_MEDIA

    return SOURCE_PERSONAL


def pick_hot(rows: list[dict[str, Any]], *, per_movie: int, now: datetime) -> list[CrawlPick]:
    """Lớp 1: top `per_movie` bài theo tốc độ của mỗi phim, chỉ giữ bài chưa quét hoặc đến hạn quét lại."""
    by_movie: dict[str, list[dict[str, Any]]] = {}

    for row in rows:
        by_movie.setdefault(row["movie_id"], []).append(row)
    picks: list[CrawlPick] = []

    for movie_rows in by_movie.values():
        top = sorted(movie_rows, key=lambda r: velocity(r, now), reverse=True)[:per_movie]

        for row in top:
            if _num(row.get("reply_count")) <= 0 or not refresh_due(row, now):
                continue
            first = not row.get("comments_crawled_at")
            picks.append(
                CrawlPick(
                    post_id=row["id"],
                    external_id=row["external_id"],
                    url=row["url"],
                    platform=row["platform"],
                    movie_id=row["movie_id"],
                    max_pages=first_pages(row["platform"]) if first else refresh_pages(row["platform"]),
                    reason="hot" if first else "hot_refresh",
                    reply_count=_num(row.get("reply_count")),
                )
            )

    return picks


def pick_sample(
    rows: list[dict[str, Any]], *, now: datetime, reputable: set[tuple[str, str]], rng: random.Random | None = None
) -> list[CrawlPick]:
    """Lớp 2: mỗi phim, chia bài 24 giờ (có comment, chưa từng quét) theo khung SAMPLE_SLOT_HOURS giờ x loại nguồn,
    lấy ngẫu nhiên SAMPLE_PER_CELL bài mỗi ô."""
    rng = rng or random.Random()
    cells: dict[tuple[str, int, str], list[dict[str, Any]]] = {}

    for row in rows:
        if row.get("comments_crawled_at") or _num(row.get("reply_count")) <= 0:
            continue
        posted = _parse_time(row.get("posted_at"))

        if posted is None:
            continue
        slot = int((now - posted).total_seconds() // (SAMPLE_SLOT_HOURS * 3600))
        cells.setdefault((row["movie_id"], slot, source_type(row, reputable)), []).append(row)
    picks: list[CrawlPick] = []

    for key in sorted(cells):
        for row in rng.sample(cells[key], min(SAMPLE_PER_CELL, len(cells[key]))):
            picks.append(
                CrawlPick(
                    post_id=row["id"],
                    external_id=row["external_id"],
                    url=row["url"],
                    platform=row["platform"],
                    movie_id=row["movie_id"],
                    max_pages=SAMPLE_PAGES,
                    reason="sample",
                    reply_count=_num(row.get("reply_count")),
                )
            )

    return picks


def pick_valuable(
    rows: list[dict[str, Any]], scores: dict[str, int], *, per_movie: int, now: datetime
) -> list[CrawlPick]:
    """Lớp 3: mỗi phim, các bài AI chấm >= VALUE_PICK_SCORE - chưa quét thì quét sâu, đã quét thì quét lại khi đến hạn
    (refresh_due). Điểm cao trước, rồi nhiều comment trước."""
    by_movie: dict[str, list[dict[str, Any]]] = {}

    for row in rows:
        if scores.get(row["id"], -1) >= VALUE_PICK_SCORE and _num(row.get("reply_count")) > 0:
            by_movie.setdefault(row["movie_id"], []).append(row)
    picks: list[CrawlPick] = []

    for movie_rows in by_movie.values():
        ranked = sorted(movie_rows, key=lambda r: (scores[r["id"]], _num(r.get("reply_count"))), reverse=True)
        chosen = 0

        for row in ranked:
            if chosen >= per_movie:
                break
            first = not row.get("comments_crawled_at")
            if not first and not refresh_due(row, now):
                continue
            chosen += 1
            picks.append(
                CrawlPick(
                    post_id=row["id"],
                    external_id=row["external_id"],
                    url=row["url"],
                    platform=row["platform"],
                    movie_id=row["movie_id"],
                    max_pages=VALUE_PAGES if first else refresh_pages(row["platform"]),
                    reason="ai_value",
                    reply_count=_num(row.get("reply_count")),
                )
            )

    return picks


async def _candidates(platform: str, window: timedelta, now: datetime) -> list[dict[str, Any]]:
    """Bài liên quan, có URL, của các phim đang theo dõi, đăng trong `window`."""
    today = now.astimezone(VN_TZ).date()
    p = posts.alias("p")
    shares = (
        func.coalesce(p.c.repost_count, 0) + func.coalesce(p.c.reshare_count, 0) + func.coalesce(p.c.quote_count, 0)
    )
    rows = await d1_exec(
        select(
            *(p.c[name] for name in ("id", "external_id", "url", "platform", "movie_id", "author", "posted_at")),
            p.c.like_count,
            p.c.reply_count,
            shares.label("shares"),
            p.c.comments_crawled_at,
            p.c.comments_crawled_replies,
            p.c.comments_queued_at,
            movies.c.title.label("movie_title"),
            func.substr(p.c.content, 1, 400).label("content"),
        )
        .select_from(p.join(movies, movies.c.id == p.c.movie_id))
        .where(
            p.c.platform == platform,
            movies.c.enabled == 1,
            movies.c.released_at.between((today - SHOWING_BEFORE).isoformat(), (today + SHOWING_AFTER).isoformat()),
            p.c.posted_at >= (now - window).isoformat(),
            p.c.url.is_not(None),
            relevant_post(p),
        )
    )

    if rows is None:
        raise RuntimeError("comment_planner_select_failed")

    return rows


async def _mark_queued(pick: CrawlPick, now: datetime, run_id: str) -> bool:
    """Ghi lease TRƯỚC khi publish: job chạy nhanh có thể xong trước khi bước ghi này chạy, và ghi sau sẽ đè lên tín hiệu xong -
    bài đã quét lại mang lease 24 giờ. False khi D1 lỗi (không publish: không có lease thì lượt sau xếp trùng)."""
    result = await d1_exec(
        update(posts)
        .where(posts.c.id == pick.post_id)
        .values(
            comments_queued_at=now.isoformat(),
            comments_queued_replies=pick.reply_count,
            comments_queued_run_id=run_id,
            comments_crawl_reason=pick.reason,
        ),
        quiet=True,
    )

    return result is not None


_NO_LEASE = {"comments_queued_at": None, "comments_queued_replies": None, "comments_queued_run_id": None}


async def _release_queued(pick: CrawlPick, run_id: str) -> None:
    """Giải phóng `queued`."""
    await d1_exec(
        update(posts).where(posts.c.id == pick.post_id, posts.c.comments_queued_run_id == run_id).values(**_NO_LEASE),
        quiet=True,
    )


async def _apply_completion(item: dict[str, Any]) -> bool:
    """Job xong thì luôn ghi lần quét; bị bỏ qua / lỗi thì không. Lease chỉ nhả khi đúng run_id: tín hiệu muộn của job cũ, hay của
    một lần bấm tay trên dashboard, không được xoá lease của job khác còn đang xếp hàng. False khi D1 lỗi."""
    run_id = item.get("run_id")
    target = (posts.c.platform == item["platform"], posts.c.external_id == item["post_id"])

    if item.get("status") == "done":
        mine = posts.c.comments_queued_run_id == run_id

        def if_mine(value, otherwise):
            return case((mine, value), else_=otherwise)

        stmt = (
            update(posts)
            .where(*target)
            .values(
                comments_crawled_at=datetime.fromtimestamp(float(item["finished_at"]), tz=UTC).isoformat(),
                comments_crawled_replies=if_mine(
                    func.coalesce(posts.c.comments_queued_replies, posts.c.reply_count), posts.c.reply_count
                ),
                comments_queued_at=if_mine(None, posts.c.comments_queued_at),
                comments_queued_replies=if_mine(None, posts.c.comments_queued_replies),
                comments_queued_run_id=if_mine(None, posts.c.comments_queued_run_id),
            )
        )
    else:
        stmt = update(posts).where(*target, posts.c.comments_queued_run_id == run_id).values(**_NO_LEASE)

    return await d1_exec(stmt, quiet=True) is not None


async def apply_comment_completions() -> int:
    """Áp tín hiệu kết thúc job comment từ spider-hub lên D1, cũ nhất trước. Chỉ gỡ khỏi hàng sau khi D1 ghi xong, nên D1 lỗi
    thì tín hiệu còn nguyên cho nhịp sau. Ghi lại là vô hại."""
    redis = get_redis_client()
    applied = 0

    for _ in range(COMPLETIONS_PER_TICK):
        raw = await redis.lindex(COMMENT_COMPLETIONS_KEY, -1)

        if raw is None:
            break

        try:
            ok = await _apply_completion(json.loads(raw))
        except (ValueError, KeyError, TypeError) as exc:
            logger.warning("comment_completion_malformed", error=exc)
            ok = True
        else:
            if not ok:
                logger.warning("comment_completion_d1_failed", applied=applied)
                break
            applied += 1
        await redis.lrem(COMMENT_COMPLETIONS_KEY, -1, raw)

    if applied:
        logger.info("comment_completions_applied", applied=applied)

    return applied


async def run_comment_round(platform: str, *, hot_per_movie: int, with_sample: bool) -> dict[str, int]:
    """Một lượt mỗi giờ cho một nền tảng: lớp bài nóng, và lớp mẫu nếu `with_sample`. Trả về thống kê."""
    now = datetime.now(tz=UTC)
    loaded = await _candidates(platform, VALUE_WINDOW, now)
    min_count = min_comments_for(platform, int(await crawl_setting("comments_min_count")))
    all_rows = enough_comments(loaded, min_count)
    week_rows = [row for row in all_rows if not queued_recently(row, now)]
    scores: dict[str, int] = {}

    try:
        scores = await load_scores([row["id"] for row in week_rows if _num(row.get("reply_count")) > 0])
        scores.update(await judge_new_posts(week_rows, scores))
    except Exception as exc:  # noqa: BLE001 - không có điểm AI thì chạy như trước
        logger.warning("comment_value_unavailable", platform=platform, error=exc)
    # Bài AI chấm là rác comment (minigame tag bạn, quảng cáo) bị bỏ khỏi mọi lớp.
    usable = [row for row in week_rows if scores.get(row["id"], 100) >= VALUE_SKIP_SCORE]
    hot_rows = [row for row in usable if (_parse_time(row.get("posted_at")) or now) >= now - HOT_WINDOW]
    picks = pick_valuable(usable, scores, per_movie=VALUE_PER_MOVIE, now=now)
    chosen = {pick.post_id for pick in picks}
    picks += [pick for pick in pick_hot(hot_rows, per_movie=hot_per_movie, now=now) if pick.post_id not in chosen]

    if with_sample:
        chosen = {pick.post_id for pick in picks}
        sample_rows = [row for row in hot_rows if (_parse_time(row.get("posted_at")) or now) >= now - SAMPLE_WINDOW]
        picks += [
            pick
            for pick in pick_sample(sample_rows, now=now, reputable=await reputable_authors())
            if pick.post_id not in chosen
        ]
    picks = picks[: max_publish(platform)]
    published: list[CrawlPick] = []

    for pick in picks:
        run_id = str(uuid.uuid4())

        if not await _mark_queued(pick, now, run_id):
            logger.warning("comment_queue_lease_failed", platform=platform, post_id=pick.post_id)
            continue
        ok = await publish_comments_crawl_request(
            platform=platform,
            post_external_id=pick.external_id,
            post_url=pick.url,
            max_pages=pick.max_pages * PAGE_MULTIPLIER.get(platform, 1),
            bypass_drain=False,
            run_id=run_id,
        )

        if ok:
            published.append(pick)
        else:
            await _release_queued(pick, run_id)
    stats = {
        "candidates": len(hot_rows),
        "published": len(published),
        "hot": sum(1 for p in published if p.reason == "hot"),
        "hot_refresh": sum(1 for p in published if p.reason == "hot_refresh"),
        "sample": sum(1 for p in published if p.reason == "sample"),
        "ai_value": sum(1 for p in published if p.reason == "ai_value"),
        "skipped_low_value": len(week_rows) - len(usable),
        "skipped_queued": len(all_rows) - len(week_rows),
        "skipped_few_comments": len(loaded) - len(all_rows),
    }
    logger.info("comment_round_finished", platform=platform, with_sample=with_sample, **stats)

    return stats


async def queue_tracked_comments(external_ids: list[str], *, limit: int) -> int:
    """Job bình luận Facebook không đăng nhập cho bài booking đang theo dõi: bài có bình luận mà chưa cào lần nào, hoặc số
    bình luận đã tăng so với lần cào trước. Nhiều bình luận mới đi trước, tối đa `limit` job. Trả về số job đã gửi.

    Args:
        external_ids: Mã bài Facebook của các dòng theo dõi đã khớp.
        limit: Số job tối đa của lượt này.
    """
    if not external_ids:
        return 0
    now = datetime.now(tz=UTC)
    p = posts.alias("p")
    rows = await d1_exec(
        select(
            *(p.c[name] for name in ("id", "external_id", "url", "movie_id", "reply_count")),
            p.c.comments_crawled_at,
            p.c.comments_crawled_replies,
            p.c.comments_queued_at,
        ).where(
            p.c.platform == "facebook",
            p.c.external_id.in_(json_values(external_ids)),
            p.c.reply_count > 0,
            p.c.url.is_not(None),
        ),
        quiet=True,
    )
    due: list[tuple[int, dict[str, Any]]] = []

    for row in rows or []:
        # Bình luận công khai cần id bài dạng số.
        if not str(row["external_id"]).isdigit() or queued_recently(row, now):
            continue
        new_replies = _num(row.get("reply_count"))

        if row.get("comments_crawled_at"):
            new_replies -= _num(row.get("comments_crawled_replies"))

        if new_replies > 0:
            due.append((new_replies, row))
    due.sort(key=lambda item: item[0], reverse=True)
    published = 0

    for _new_replies, row in due[:limit]:
        pick = CrawlPick(
            post_id=row["id"],
            external_id=str(row["external_id"]),
            url=str(row["url"]),
            platform="facebook",
            movie_id=row["movie_id"],
            max_pages=first_pages("facebook"),
            reason="tracked",
            reply_count=_num(row.get("reply_count")),
        )
        run_id = str(uuid.uuid4())

        if not await _mark_queued(pick, now, run_id):
            continue
        ok = await publish_comments_crawl_request(
            platform="facebook",
            post_external_id=pick.external_id,
            post_url=pick.url,
            max_pages=pick.max_pages * PAGE_MULTIPLIER["facebook"],
            bypass_drain=False,
            run_id=run_id,
            access_mode="anonymous",
        )

        if ok:
            published += 1
        else:
            await _release_queued(pick, run_id)

    return published


# YouTube (13/11/2026): cào bình luận + trả lời của MỌI video liên quan (không chọn lọc bài nóng như nền tảng dùng tài khoản) -
# spider-hub đọc không tài khoản theo làn song song. Video chưa cào đi trước; video mới đăng được quét lại để lấy bình luận mới.
YOUTUBE_WINDOW = timedelta(days=90)
# Số bình luận tối đa mỗi job YouTube (spider-hub đọc `max_comments`, mặc định 1000): quét dày nhưng nông.
YOUTUBE_MAX_COMMENTS = 400
YOUTUBE_REFRESH = (
    (timedelta(days=3), timedelta(hours=4)),
    (timedelta(days=14), timedelta(days=1)),
    (YOUTUBE_WINDOW, timedelta(days=7)),
)


def youtube_due(row: dict[str, Any], now: datetime) -> bool:
    """Chọn các video YouTube đến hạn lấy bình luận.

    Args:
        row: Một bản ghi nguồn.
        now: Thời điểm dùng làm mốc để tính toán.
    """
    crawled = _parse_time(row.get("comments_crawled_at"))

    if crawled is None:
        return True
    age = now - (_parse_time(row.get("posted_at")) or now)

    for max_age, every in YOUTUBE_REFRESH:
        if age <= max_age:
            return now - crawled >= every

    return False


async def run_youtube_comment_round() -> dict[str, int]:
    """Chọn các video YouTube đủ điều kiện và đẩy job cào bình luận cho lượt hiện tại."""
    now = datetime.now(tz=UTC)
    rows = enough_comments(
        await _candidates("youtube", YOUTUBE_WINDOW, now), int(await crawl_setting("comments_min_count"))
    )
    due = [row for row in rows if not queued_recently(row, now) and youtube_due(row, now)]
    # Chưa cào trước, rồi video nhiều tương tác.
    due.sort(key=lambda row: (row.get("comments_crawled_at") is not None, -_num(row.get("like_count"))))
    published = 0

    for row in due[: int(await crawl_setting("youtube_comments_per_round"))]:
        pick = CrawlPick(
            post_id=row["id"],
            external_id=str(row["external_id"]),
            url=str(row["url"]),
            platform="youtube",
            movie_id=row["movie_id"],
            max_pages=0,
            reason="youtube_all",
            reply_count=_num(row.get("reply_count")),
        )
        run_id = str(uuid.uuid4())

        if not await _mark_queued(pick, now, run_id):
            continue

        if await publish_comments_crawl_request(
            platform="youtube",
            post_external_id=pick.external_id,
            post_url=pick.url,
            bypass_drain=False,
            run_id=run_id,
            max_comments=YOUTUBE_MAX_COMMENTS,
        ):
            published += 1
        else:
            await _release_queued(pick, run_id)
    stats = {"relevant": len(rows), "due": len(due), "published": published}
    logger.info("youtube_comment_round_finished", **stats)

    return stats

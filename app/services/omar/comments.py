"""Bình luận TikTok qua Omar API - mỗi ngày hoặc mỗi tuần (settings.omar_comments_cadence).

Mỗi ngày (hoặc từ thứ settings.omar_comments_weekday) lúc settings.omar_comments_time (giờ VN), enqueue_weekly_job lấy từ D1 cho mỗi
hashtag TikTok đang bật settings.omar_comments_top_per_hashtag video đăng trong 7 ngày qua, tương tác cao nhất (thích +
3 x bình luận + chia sẻ, chỉ bài liên quan và có ít nhất comments_min_count bình luận), rồi xếp vào hàng đợi Redis (omar:comments:jobs). Mỗi lượt
Omar (tiktok.run_omar_round) xử lý hàng đợi SONG SONG với phần hashtag cần cào (từ 19/11/2026): mỗi video lật /comments tới hết, bình luận nào có
trả lời thì lật /comment_replies tới hết. Con trỏ lưu sau mỗi trang - hết ngân sách / dừng / restart thì lượt sau đi
tiếp đúng chỗ; xong video thì xoá khỏi hàng đợi và đánh dấu posts.comments_crawled_* (lý do "omar_weekly").

Bình luận đi ĐÚNG đường của spider: topic raw_comments, key "tiktok:<comment_id>", cùng tên trường TikTokCommentItem
(map_comment là bản port của spiders/tiktok/features/comments/extract.py), chống trùng qua tập
tiktok:seen_comment_ids dùng chung với spider - bình luận spider đã gửi thì Omar không gửi lại và ngược lại."""

from __future__ import annotations

import asyncio
import json
import time
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING, Any

import httpx
from sqlalchemy import and_, delete, func, or_, select, update

from app.clients.connectors.omar import OmarStop, map_comment, next_cursor, omar_get
from app.clients.databases.redis import REDIS_KEY_PREFIX, get_redis_client
from app.clients.utils.kafka import publish_raw_comment
from app.core.config import settings
from app.core.jsonutil import loads_or_none
from app.core.locks import acquire_redis_lock
from app.core.logging import get_logger
from app.core.time import VN_TZ
from app.repositories.d1.movies.keywords import get_enabled_keywords
from app.repositories.d1.posts.post_filters import relevant_post
from app.repositories.d1.sql import d1_exec, d1_insert_many, json_values
from app.repositories.d1.tables import omar_comment_keywords as keyword_table
from app.repositories.d1.tables import omar_comment_options as options_table
from app.repositories.d1.tables import posts

if TYPE_CHECKING:
    from redis.typing import EncodableT, FieldT

    from app.services.omar.budget import Budget, Pacer

logger = get_logger(__name__)

JOBS_KEY = f"{REDIS_KEY_PREFIX}omar:comments:jobs"
WEEK_KEY = f"{REDIS_KEY_PREFIX}omar:comments:week"
LAST_JOB_KEY = f"{REDIS_KEY_PREFIX}omar:comments:last_job"
ENQUEUE_LOCK_KEY = f"{REDIS_KEY_PREFIX}omar:comments:enqueuing"
_SPIDER_SEEN_COMMENTS_KEY = f"{REDIS_KEY_PREFIX}tiktok:seen_comment_ids"
WINDOW = timedelta(days=7)
# Chặn vòng lặp vô tận nếu API cứ trả has_more (30 bình luận/trang -> 60.000 bình luận một video).
_MAX_PAGES_PER_VIDEO = 2000
_MAX_REPLY_PAGES = 200
# Video lỗi liên tiếp chừng này lần (qua các lượt) thì bỏ khỏi hàng đợi thay vì thử mãi.
MAX_JOB_ERRORS = 5
# Danh sách từ khoá hiện hành được đọc lại sau chừng này giây (kiểm tra job mỗi video mà không hỏi D1 liên tục).
_WANTED_CACHE_SECONDS = 60.0


def _daily() -> bool:
    """Lịch cào bình luận đang là mỗi ngày (settings.omar_comments_cadence = "daily") hay mỗi tuần. Trả về True/False."""

    return settings.omar_comments_cadence.strip().lower() == "daily"


def iso_week(now: datetime) -> str:
    """Mã của kỳ xếp hàng: ngày (YYYY-MM-DD) khi chạy mỗi ngày, tuần ISO (YYYY-Www) khi chạy mỗi tuần.

    Args:
        now: Thời điểm dùng làm mốc để tính toán.
    """

    if _daily():
        return now.date().isoformat()
    year, week, _ = now.isocalendar()

    return f"{year}-W{week:02d}"


def weekly_due(now: datetime) -> bool:
    """Đã qua mốc giờ của hôm nay (mỗi ngày) / mốc (thứ, giờ) của tuần này (mỗi tuần) chưa - bỏ lỡ mốc (API tắt) thì chạy
    bù khi bật lại trong kỳ.

    Args:
        now: Thời điểm dùng làm mốc để tính toán.
    """

    try:
        hour_text, minute_text = settings.omar_comments_time.split(":", 1)
        hour = int(hour_text)
        minute = int(minute_text)
    except ValueError:
        return False

    now_minutes = now.hour * 60 + now.minute
    due_minutes = hour * 60 + minute

    if _daily():
        return now_minutes >= due_minutes

    return (now.weekday(), now_minutes) >= (settings.omar_comments_weekday, due_minutes)


# Chạy mỗi ngày: bỏ video Omar đã cào hết mà chưa có thêm đủ bình luận. Chỉ tính lần cào của Omar (lý do "omar_..."):
# spider cũng ghi comments_crawled_* nhưng chỉ quét vài trang đầu (comment_planner), video đó vẫn cần Omar cào hết.
_POST = posts.alias("p")


def video_score(post_alias):
    """Thứ tự "nhiều tương tác" của video TikTok (bình luận nặng gấp 3). Trả về biểu thức SQL tính điểm từ bảng posts."""

    return (
        func.coalesce(post_alias.c.like_count, 0)
        + 3 * func.coalesce(post_alias.c.reply_count, 0)
        + func.coalesce(post_alias.c.repost_count, 0)
        + func.coalesce(post_alias.c.reshare_count, 0)
    )


_VIDEO_SCORE = video_score(_POST)


def _needs_crawl():
    """Điều kiện SQL: video chưa cào bằng Omar, hoặc bình luận đã tăng đủ (regrowth) từ lần cào trước."""
    crawled = func.coalesce(_POST.c.comments_crawled_replies, 0)

    return or_(
        func.coalesce(_POST.c.comments_crawl_reason, "").not_like("omar%"),
        and_(
            _POST.c.reply_count - crawled >= settings.omar_comments_regrowth_min,
            _POST.c.reply_count >= crawled * (1 + settings.omar_comments_regrowth_ratio),
        ),
    )


async def _min_comments() -> int:
    """Video có ít hơn chừng này bình luận thì không xếp hàng (proxy_settings comments_min_count, tối thiểu 1)."""
    from app.services.accounts.config_db.proxy_settings import crawl_setting

    return max(1, int(await crawl_setting("comments_min_count")))


async def _top_videos(keyword_ids: list[str], since: str, limit: int) -> dict[str, list[dict[str, Any]]]:
    """Top `limit` video theo tương tác của MỖI từ khoá, một truy vấn cho mọi từ khoá (ROW_NUMBER theo keyword_id).
    Trước 14/10/2026 là một truy vấn mỗi từ khoá chạy lần lượt: 147 hashtag ~140 giây, nút "Cào bình luận ngay" của
    dashboard hết giờ chờ 15 giây. Danh sách id truyền qua json_each (D1 giới hạn 100 tham số mỗi câu)."""

    if not keyword_ids:
        return {}
    row_rank = func.row_number().over(partition_by=_POST.c.keyword_id, order_by=_VIDEO_SCORE.desc()).label("rn")
    ranked = select(_POST.c.keyword_id, _POST.c.id, _POST.c.external_id, _POST.c.reply_count, row_rank).where(
        _POST.c.platform == "tiktok",
        _POST.c.keyword_id.in_(json_values(keyword_ids)),
        _POST.c.posted_at >= since,
        _POST.c.reply_count >= await _min_comments(),
        relevant_post(_POST),
    )

    if _daily():
        ranked = ranked.where(_needs_crawl())
    top = ranked.subquery()
    rows = (
        await d1_exec(
            select(top.c.keyword_id, top.c.id, top.c.external_id, top.c.reply_count)
            .where(top.c.rn <= limit)
            .order_by(top.c.keyword_id, top.c.rn),
            quiet=True,
            timeout=60.0,
        )
        or []
    )
    by_keyword: dict[str, list[dict[str, Any]]] = {}

    for row in rows:
        by_keyword.setdefault(str(row["keyword_id"]), []).append(row)

    return by_keyword


async def all_videos_enabled() -> bool:
    """Tuỳ chọn "toàn bộ video" ở tab Omar: ngoài top video 7 ngày, xếp hàng MỌI video có bình luận của các từ khoá đã
    chọn (mọi thời điểm) mà Omar chưa cào. Chỉ áp dụng cho từ khoá chọn tay - danh sách trống (mặc định mọi hashtag)
    thì bỏ qua, tránh xếp hàng hàng chục nghìn video một lúc."""
    rows = await d1_exec(select(options_table.c.value).where(options_table.c.key == "all_videos"), quiet=True) or []

    if not rows:
        return False

    return str(rows[0]["value"]) == "1"


async def set_all_videos(enabled: bool) -> bool:
    """Bật/tắt tuỳ chọn "toàn bộ video" ở tab Omar (lưu vào bảng tuỳ chọn). Trả về đúng giá trị enabled đã lưu."""

    if enabled:
        stored_value = "1"
    else:
        stored_value = "0"
    await d1_insert_many(options_table, [{"key": "all_videos", "value": stored_value}], conflict=["key"], quiet=True)
    logger.info("omar_comment_all_videos_set", enabled=enabled)

    return enabled


async def _all_videos(keyword_ids: list[str]) -> dict[str, list[dict[str, Any]]]:
    """Mọi video TikTok liên quan, có bình luận, của các từ khoá này mà Omar chưa cào xong (comments_crawl_reason không
    bắt đầu bằng "omar") - nhiều tương tác trước. Video Omar đã cào thì lịch tuần (top 7 ngày) lo phần bình luận mới.

    Args:
        keyword_ids: Danh sách mã định danh của từ khoá.
    """

    if not keyword_ids:
        return {}
    rows = (
        await d1_exec(
            select(_POST.c.keyword_id, _POST.c.id, _POST.c.external_id, _POST.c.reply_count)
            .where(
                _POST.c.platform == "tiktok",
                _POST.c.keyword_id.in_(json_values(keyword_ids)),
                _POST.c.reply_count >= await _min_comments(),
                relevant_post(_POST),
                or_(_POST.c.comments_crawl_reason.is_(None), _POST.c.comments_crawl_reason.not_like("omar%")),
            )
            .order_by(_POST.c.keyword_id, _VIDEO_SCORE.desc()),
            quiet=True,
            timeout=60.0,
        )
        or []
    )
    by_keyword: dict[str, list[dict[str, Any]]] = {}

    for row in rows:
        by_keyword.setdefault(str(row["keyword_id"]), []).append(row)

    return by_keyword


async def selected_keyword_ids() -> list[str]:
    """Từ khoá người dùng chọn để cào bình luận (tab Omar). Rỗng = mặc định: mọi hashtag TikTok đang bật."""
    rows = await d1_exec(select(keyword_table.c.keyword_id).order_by(keyword_table.c.created_at), quiet=True) or []

    return [str(row["keyword_id"]) for row in rows]


async def set_selected_keyword_ids(keyword_ids: list[str]) -> list[str]:
    """Thay toàn bộ danh sách (chỉ giữ id là từ khoá TikTok đang có). Danh sách rỗng = quay về mặc định.

    Args:
        keyword_ids: Danh sách mã định danh của từ khoá.
    """
    known = set()

    for keyword in await get_enabled_keywords(platform="tiktok"):
        known.add(str(keyword["id"]))
    known_ids = []

    for keyword_id in keyword_ids:
        if str(keyword_id) in known:
            known_ids.append(str(keyword_id))
    wanted = list(dict.fromkeys(known_ids))
    now = datetime.now(tz=UTC).isoformat()
    await d1_exec(delete(keyword_table), quiet=True)
    new_rows = []

    for keyword_id in wanted:
        new_rows.append({"keyword_id": keyword_id, "created_at": now})
    await d1_insert_many(keyword_table, new_rows, quiet=True)
    logger.info("omar_comment_keywords_set", count=len(wanted))

    return wanted


async def comment_keywords() -> list[dict[str, Any]]:
    """Từ khoá được cào bình luận ở lượt tới: danh sách đã chọn (cả từ khoá chữ, không chỉ hashtag TikTok
    cào được cả tìm kiếm từ khoá) hoặc mặc định mọi hashtag TikTok đang bật. Từ khoá đã chọn mà bị tắt thì bỏ qua."""
    enabled = await get_enabled_keywords(platform="tiktok")
    selected = set(await selected_keyword_ids())
    result = []

    for keyword in enabled:
        if selected:
            if str(keyword["id"]) in selected:
                result.append(keyword)
        elif str(keyword["keyword"]).startswith("#"):
            result.append(keyword)

    return result


def normalize_tag(name: Any) -> str:
    """Tên hashtag chuẩn hoá để so khớp: bỏ khoảng trắng và '#', chữ thường (giống cách job lưu `hashtag`).

    Args:
        name: Tên hashtag/từ khoá.
    """

    return str(name or "").strip().lstrip("#").lower()


async def wanted_keywords() -> tuple[set[str], set[str]]:
    """Từ khoá được cào bình luận hiện hành dưới dạng (tập id, tập tên chuẩn hoá) - cùng danh sách comment_keywords()."""
    ids = set()
    names = set()

    for keyword in await comment_keywords():
        ids.add(str(keyword["id"]))
        names.add(normalize_tag(keyword["keyword"]))

    return ids, names


def job_is_wanted(job: dict[str, Any], ids: set[str], names: set[str]) -> bool:
    """Job còn thuộc danh sách từ khoá hiện hành không. Job mới có keyword_id thì so theo id; job cũ so theo tên hashtag
    chuẩn hoá; job không có cả hai (rất cũ) thì giữ.

    Args:
        job: Job trong hàng đợi.
        ids: Tập id từ khoá hiện hành.
        names: Tập tên chuẩn hoá của từ khoá hiện hành.
    """

    if job.get("keyword_id") is not None:
        return str(job["keyword_id"]) in ids

    if job.get("hashtag"):
        return normalize_tag(job["hashtag"]) in names

    return True


async def purge_unwanted_jobs() -> int:
    """Xoá khỏi hàng đợi (omar:comments:jobs) các job không còn thuộc danh sách từ khoá hiện hành, rồi xoá mốc WEEK_KEY để
    lượt tới xếp hàng danh sách mới ngay (không đợi mốc ngày/tuần sau). Gọi sau khi đổi danh sách từ khoá. Trả về số job đã xoá."""
    ids, names = await wanted_keywords()
    redis = get_redis_client()
    removed = 0

    for video_id, value in list((await redis.hgetall(JOBS_KEY) or {}).items()):
        job = loads_or_none(value, source="omar_comment_jobs")

        if job is None or job_is_wanted(job, ids, names):
            continue

        if isinstance(video_id, bytes):
            video_id = video_id.decode()
        await redis.hdel(JOBS_KEY, video_id)
        removed += 1
    await redis.delete(WEEK_KEY)
    logger.info("omar_comments_jobs_purged", removed=removed, keywords=len(ids))

    return removed


async def _queued_video_ids(redis: Any) -> set[str]:
    """Id video còn trong hàng đợi Redis (chưa cào xong từ lượt trước).

    Args:
        redis: Client Redis dùng cho thao tác.
    """
    existing = set()

    for key in await redis.hkeys(JOBS_KEY) or []:
        if isinstance(key, bytes):
            existing.add(key.decode())
        else:
            existing.add(key)

    return existing


def _build_jobs(
    keywords: list[dict[str, Any]],
    top: dict[str, list[dict[str, Any]]],
    rest: dict[str, list[dict[str, Any]]],
    existing: set[str],
    job_reason: str,
) -> tuple[dict[FieldT, EncodableT], dict[str, int]]:
    """Job mới cho từng video chưa có trong hàng đợi (video trùng giữa các từ khoá chỉ lấy lần đầu). Trả về (jobs theo
    video_id, số video của mỗi từ khoá)."""
    per_hashtag = {}
    jobs: dict[FieldT, EncodableT] = {}

    for keyword in keywords:
        # Top 7 ngày trước (rank nhỏ = cào trước), rồi phần còn lại của tuỳ chọn "toàn bộ video".
        rows = top.get(str(keyword["id"]), []) + rest.get(str(keyword["id"]), [])
        per_hashtag[keyword["keyword"]] = len(rows)

        for rank, row in enumerate(rows):
            video_id = str(row.get("external_id") or "")
            if not video_id or video_id in existing or video_id in jobs:
                continue
            jobs[video_id] = json.dumps(
                {
                    "video_id": video_id,
                    "post_id": row["id"],
                    "hashtag": keyword["keyword"],
                    "keyword_id": str(keyword["id"]),
                    "rank": rank,
                    "reason": job_reason,
                    "reply_count": int(row.get("reply_count") or 0),
                    "cursor": "0",
                    "pages": 0,
                    "comments": 0,
                }
            )

    return jobs, per_hashtag


async def enqueue_weekly_job(*, week: str | None = None, trigger: str = "schedule") -> dict[str, Any]:
    """Xếp hàng top video tuần của các từ khoá cào bình luận (comment_keywords). Video trùng giữa các từ khoá chỉ xếp
    một lần; video còn trong hàng đợi từ tuần trước (chưa cào xong) được giữ nguyên con trỏ."""
    now = datetime.now(tz=UTC)
    since = (now - WINDOW).isoformat()
    keywords = await comment_keywords()
    redis = get_redis_client()
    existing = await _queued_video_ids(redis)
    added = 0
    keyword_ids = []

    for keyword in keywords:
        keyword_ids.append(str(keyword["id"]))
    top = await _top_videos(keyword_ids, since, settings.omar_comments_top_per_hashtag)
    all_videos = bool(await selected_keyword_ids()) and await all_videos_enabled()

    if all_videos:
        rest = await _all_videos(keyword_ids)
    else:
        rest = {}

    if _daily():
        job_reason = "omar_daily"
    else:
        job_reason = "omar_weekly"
    jobs, _per_hashtag = _build_jobs(keywords, top, rest, existing, job_reason)

    if jobs:
        await redis.hset(JOBS_KEY, mapping=jobs)
        added = len(jobs)
    # Chạy tay cũng tính là lượt của tuần này - mốc tuần không xếp hàng lại đúng những video đó.
    week = week or iso_week(now.astimezone(VN_TZ))
    await redis.set(WEEK_KEY, week, ex=14 * 24 * 3600)
    info = {
        "week": week,
        "trigger": trigger,
        "queued_at": now.isoformat(),
        "hashtags": len(keywords),
        "all_videos": all_videos,
        "videos": added,
        "kept_from_before": len(existing),
        "finished_at": None,
        "comments": 0,
        "replies": 0,
        "published": 0,
    }
    await redis.set(LAST_JOB_KEY, json.dumps(info))
    logged_info = {}

    for info_key, info_value in info.items():
        if info_key != "finished_at":
            logged_info[info_key] = info_value
    logger.info("omar_comments_enqueued", **logged_info)

    return info


async def weekly_enqueue_due(now_local: datetime) -> bool:
    """Gọi từ scheduler mỗi tick (phải nhanh - tick bị cắt sau 25 giây): tới mốc tuần, tuần này chưa xếp hàng và không có
    lượt xếp hàng nào đang chạy thì giữ khoá và trả True - bên gọi chạy enqueue_weekly_job ở nền (một truy vấn D1 mỗi
    hashtag, lâu hơn một tick nhiều). Khoá tự hết hạn sau 15 phút, nên xếp hàng lỗi thì tick sau thử lại."""

    if not weekly_due(now_local):
        return False
    redis = get_redis_client()

    if await redis.get(WEEK_KEY) == iso_week(now_local):
        return False

    return await acquire_redis_lock(ENQUEUE_LOCK_KEY, 15 * 60, value="1") is not None


async def pending_jobs() -> list[dict[str, Any]]:
    """Các video còn trong hàng đợi cào bình luận (bỏ mục JSON hỏng), xếp theo rank rồi số bình luận giảm dần. Trả về list
    job."""
    raw = await get_redis_client().hgetall(JOBS_KEY) or {}
    jobs = []

    for value in raw.values():
        job = loads_or_none(value, source="omar_comment_jobs")

        if job is not None:
            jobs.append(job)

    return sorted(jobs, key=lambda job: (job.get("rank", 0), -int(job.get("reply_count") or 0)))


async def job_status() -> dict[str, Any]:
    """Cho tab Omar: lần xếp hàng gần nhất + số video còn trong hàng đợi."""
    redis = get_redis_client()
    raw = await redis.get(LAST_JOB_KEY)
    last = json.loads(raw) if raw else None
    pending = await redis.hlen(JOBS_KEY)

    return {"last": last, "pending_videos": int(pending or 0)}


async def _update_last_job(**delta: int) -> None:
    """Cộng dồn số liệu (comments, replies, published...) vào bản ghi lượt xếp hàng gần nhất; hàng đợi hết thì đánh dấu
    finished_at. Không trả gì."""
    redis = get_redis_client()
    raw = await redis.get(LAST_JOB_KEY)

    if not raw:
        return
    info = json.loads(raw)

    for key, value in delta.items():
        info[key] = int(info.get(key) or 0) + value

    if not await redis.hlen(JOBS_KEY) and not info.get("finished_at"):
        info["finished_at"] = datetime.now(tz=UTC).isoformat()
    await redis.set(LAST_JOB_KEY, json.dumps(info))


async def _publish(video_id: str, comments: list[dict[str, Any]]) -> int:
    """Gửi các bình luận chưa có trong tập dedupe chung với spider. Trả số đã gửi."""

    if not comments:
        return 0
    redis = get_redis_client()
    pipe = redis.pipeline()

    for comment in comments:
        pipe.sadd(_SPIDER_SEEN_COMMENTS_KEY, comment["comment_id"])
    added = await pipe.execute()
    sent = 0

    for comment, is_new in zip(comments, added, strict=True):
        if not is_new:
            continue
        was_sent = await publish_raw_comment(
            key=f"tiktok:{comment['comment_id']}",
            value={"platform": "tiktok", "post_id": video_id, "video_id": video_id, **comment},
        )

        if was_sent:
            sent += 1
        else:
            await redis.srem(_SPIDER_SEEN_COMMENTS_KEY, comment["comment_id"])  # chưa tới Kafka: lần sau gửi lại

    return sent


def _map_comments(raw_comments: list[Any], parent_comment_id: str | None = None) -> list[dict[str, Any]]:
    """Map bình luận dạng gốc của TikTok sang dạng của spider, bỏ mục thiếu id."""
    mapped = []

    for raw_comment in raw_comments:
        if parent_comment_id is None:
            mapped_comment = map_comment(raw_comment)
        else:
            mapped_comment = map_comment(raw_comment, parent_comment_id=parent_comment_id)

        if mapped_comment:
            mapped.append(mapped_comment)

    return mapped


class _QueueRun:
    """Trạng thái dùng chung của một lượt cào hàng đợi bình luận: client/pacer/ngân sách/số liệu của lượt, và các OmarStop gặp
    phải (các worker song song dừng khi có một cái)."""

    def __init__(
        self,
        client: httpx.AsyncClient,
        pacer: Pacer,
        api_key: str,
        budget: Budget,
        stats: dict[str, Any],
        should_stop: Callable[[], bool],
    ) -> None:
        """Khởi tạo `_QueueRun`."""
        self.client = client
        self.pacer = pacer
        self.api_key = api_key
        self.budget = budget
        self.stats = stats
        self.should_stop = should_stop
        self.redis = get_redis_client()
        self.stopped: list[BaseException] = []
        self.wanted: tuple[set[str], set[str]] | None = None
        self.wanted_at = 0.0

    async def current_wanted(self) -> tuple[set[str], set[str]] | None:
        """Danh sách từ khoá hiện hành (id, tên), đọc lại sau mỗi _WANTED_CACHE_SECONDS giây. None khi không đọc được (giữ job)."""

        if self.wanted is not None and time.monotonic() - self.wanted_at < _WANTED_CACHE_SECONDS:
            return self.wanted

        try:
            self.wanted = await wanted_keywords()
            self.wanted_at = time.monotonic()
        except Exception as exc:  # noqa: BLE001 - không đọc được thì giữ job, lượt sau kiểm tra lại
            logger.warning("omar_comments_wanted_failed", error=exc)

            return self.wanted

        return self.wanted

    async def should_crawl(self, job: dict[str, Any]) -> bool:
        """Video này có nên cào bây giờ không: job còn trong hàng đợi (chưa bị xoá khi đổi danh sách từ khoá) và hashtag của nó
        còn thuộc danh sách hiện hành. Không thuộc danh sách thì xoá job. Job không có hashtag/keyword_id (cũ) thì cào."""
        video_id = job["video_id"]

        if await self.redis.hget(JOBS_KEY, video_id) is None:
            logger.info("omar_comments_job_skipped", video_id=video_id, reason="removed")

            return False

        if job.get("keyword_id") is None and not job.get("hashtag"):
            return True
        wanted = await self.current_wanted()

        if wanted is None:
            return True

        if job_is_wanted(job, wanted[0], wanted[1]):
            return True
        await self.redis.hdel(JOBS_KEY, video_id)
        logger.info("omar_comments_job_skipped", video_id=video_id, reason="keyword_not_selected")

        return False

    async def record_failure(self, job: dict[str, Any]) -> None:
        """Ghi một lần lỗi vào job; đủ MAX_JOB_ERRORS lần thì bỏ khỏi hàng đợi, chưa đủ thì giữ (kèm số lần lỗi) cho lượt sau."""
        job["errors"] = int(job.get("errors") or 0) + 1

        if job["errors"] >= MAX_JOB_ERRORS:
            await self.redis.hdel(JOBS_KEY, job["video_id"])
            logger.warning("omar_comments_job_dropped", video_id=job["video_id"], errors=job["errors"])

            return
        await self.redis.hset(JOBS_KEY, job["video_id"], json.dumps(job))

    def halted(self) -> bool:
        """Lượt phải dừng: đã có OmarStop, người gọi yêu cầu dừng, hoặc hết ngân sách."""

        return bool(self.stopped) or self.should_stop() or self.budget.exhausted

    async def get(self, path: str, params: dict[str, Any]) -> dict[str, Any] | None:
        """Một request Omar có tính ngân sách và số liệu. None khi hết ngân sách hoặc phản hồi không phải object."""

        if not self.budget.take():
            return None
        self.stats["requests"] += 1
        self.stats["comment_requests"] += 1
        data = await omar_get(self.client, self.pacer.wait, self.api_key, path, params)

        if isinstance(data, dict):
            return data

        return None

    async def replies_of(self, video_id: str, comment_id: str) -> bool:
        """Mọi trả lời của một bình luận. False khi hết ngân sách giữa chừng.

        Args:
            video_id: Mã định danh video.
            comment_id: Mã định danh bình luận.
        """
        cursor = "0"

        for _ in range(_MAX_REPLY_PAGES):
            if self.halted():
                return False
            data = await self.get("comment_replies", {"video": video_id, "comment_id": comment_id, "cursor": cursor})
            if data is None:
                return not self.budget.exhausted
            raw_replies = []
            for raw_reply in data.get("replies") or []:
                if isinstance(raw_reply, dict):
                    raw_replies.append(raw_reply)
            mapped = _map_comments(raw_replies, parent_comment_id=comment_id)
            self.stats["comment_replies"] += len(mapped)
            sent = await _publish(video_id, mapped)
            self.stats["comments_published"] += sent
            await _update_last_job(replies=len(mapped), published=sent)
            cursor = next_cursor(data)
            if cursor is None:
                return True

        return True

    async def crawl_page_replies(self, job: dict[str, Any], mapped: list[dict[str, Any]]) -> bool:
        """Lấy trả lời của các bình luận ở trang này. False khi hết ngân sách giữa chừng (lượt sau làm lại trang)."""
        video_id = job["video_id"]
        # Bình luận đã lấy hết trả lời ở trang này - hết ngân sách giữa trang thì lượt sau làm lại trang nhưng
        # bỏ qua chúng (bình luận đã gửi thì dedupe bỏ qua).
        replied = set(job.get("replied") or [])

        for comment in mapped:
            if int(comment["reply_count"] or 0) <= 0 or comment["comment_id"] in replied:
                continue
            if not await self.replies_of(video_id, comment["comment_id"]):
                return False
            replied.add(comment["comment_id"])
            job["replied"] = sorted(replied)
            await self.redis.hset(JOBS_KEY, video_id, json.dumps(job))

        return True

    async def finish_video(self, job: dict[str, Any]) -> None:
        """Video đã cào xong: bỏ khỏi hàng đợi và đánh dấu posts.comments_crawled_*."""
        video_id = job["video_id"]
        await self.redis.hdel(JOBS_KEY, video_id)
        self.stats["comment_videos"] += 1
        await _update_last_job()
        await d1_exec(
            update(posts)
            .where(posts.c.id == job["post_id"])
            .values(
                comments_crawled_at=datetime.now(tz=UTC).isoformat(),
                comments_crawled_replies=job.get("reply_count") or 0,
                comments_crawl_reason=job.get("reason") or "omar_weekly",
            ),
            quiet=True,
        )

    async def crawl(self, job: dict[str, Any]) -> None:
        """Lật hết các trang bình luận của một video (con trỏ lưu sau mỗi trang); hết ngân sách/dừng giữa chừng thì để
        nguyên trong hàng đợi cho lượt sau."""
        video_id = job["video_id"]
        cursor = str(job.get("cursor") or "0")

        for _ in range(_MAX_PAGES_PER_VIDEO - int(job.get("pages") or 0)):
            if self.halted():
                return
            data = await self.get("comments", {"video": video_id, "cursor": cursor})
            if data is None and self.budget.exhausted:
                return
            raw_comments = list((data or {}).get("comments") or [])
            mapped = _map_comments(raw_comments)
            self.stats["comments"] += len(mapped)
            sent = await _publish(video_id, mapped)
            self.stats["comments_published"] += sent
            await _update_last_job(comments=len(mapped), published=sent)
            if settings.omar_comments_replies and not await self.crawl_page_replies(job, mapped):
                return
            following = next_cursor(data or {})
            job.update(
                pages=int(job.get("pages") or 0) + 1, comments=int(job.get("comments") or 0) + len(mapped), replied=[]
            )
            if following is None:
                break
            cursor = following
            job["cursor"] = cursor
            await self.redis.hset(JOBS_KEY, video_id, json.dumps(job))
        await self.finish_video(job)

    async def worker(self, queue: asyncio.Queue[dict[str, Any]]) -> None:
        """Lấy video từ hàng đợi và cào cho tới khi hết video hoặc lượt phải dừng."""

        while not queue.empty() and not self.halted():
            job = queue.get_nowait()
            try:
                if not await self.should_crawl(job):
                    continue
                await self.crawl(job)
            except OmarStop as exc:
                self.stopped.append(exc)
            except Exception as exc:  # noqa: BLE001 - một video lỗi: giữ trong hàng đợi, lượt sau thử lại
                self.stats["failed"] += 1
                logger.warning("omar_comments_video_failed", video_id=job["video_id"], error=exc)

                try:
                    await self.record_failure(job)
                except Exception as save_exc:  # noqa: BLE001 - không ghi được số lần lỗi thì lượt sau đếm lại
                    logger.warning("omar_comments_video_failed", video_id=job["video_id"], error=save_exc)


async def process_queue(
    client: httpx.AsyncClient,
    pacer: Pacer,
    api_key: str,
    budget: Budget,
    stats: dict[str, Any],
    should_stop: Callable[[], bool],
    workers: int | None = None,
) -> None:
    """Cào bình luận các video trong hàng đợi trên `workers` (mặc định settings.omar_concurrency) worker song song (mỗi video một worker),
    trong `budget` dùng chung với lượt. OmarStop được ném ra cho run_omar_round dừng lượt."""
    jobs = await pending_jobs()

    if not jobs:
        return
    run = _QueueRun(client, pacer, api_key, budget, stats, should_stop)
    stats.update(comment_videos=0, comment_requests=0, comments=0, comment_replies=0, comments_published=0)
    queue: asyncio.Queue[dict[str, Any]] = asyncio.Queue()

    for job in jobs:
        queue.put_nowait(job)

    worker_count = max(1, min(workers or settings.omar_concurrency, len(jobs)))
    await asyncio.gather(*(run.worker(queue) for _ in range(worker_count)))
    logger.info(
        "omar_comments_processed",
        videos=stats["comment_videos"],
        requests=stats["comment_requests"],
        comments=stats["comments"],
        replies=stats["comment_replies"],
        published=stats["comments_published"],
        pending=await run.redis.hlen(JOBS_KEY),
    )

    if run.stopped:
        raise run.stopped[0]

"""Lượt quét cảm xúc comment chạy nền, bên trong ingest consumer.

handle_comment lưu comment với sentiment NULL; vòng lặp này cứ mỗi
SWEEP_INTERVAL_SECONDS lại lấy các comment gần đây chưa phân loại và phân loại theo
lô qua AI (app/ai/tasks/comments/sentiment.py), để một comment có nhãn trong vòng một hai
phút thay vì làm nghẽn việc ingest Kafka bằng mỗi comment một lời gọi LLM.

Lời gọi AI chạy từng lô một, nên lượt quét không bao giờ chiếm quá một chỗ trong
giới hạn song song của AI (app/ai/providers/client.py) so với phân loại độ liên quan của bài
lúc ingest. Một khoá Redis ngăn hai consumer đang chạy cùng phân loại một dòng.

scripts/jobs/backfill_comment_sentiment.py dùng lại classify_pending() cho hàng tồn cũ
hơn, nằm ngoài cửa sổ thời gian gần đây của lượt quét.

Từ 2026-10-08 lượt quét gắn nhãn cả NỘI DUNG BÀI liên quan tới phim (classify_pending_posts) - trên Threads cảm
nhận nằm ở chính bài nhiều hơn ở comment, nên bỏ qua bài là bỏ mất phần lớn tiếng nói khán giả ở đó.
"""

from __future__ import annotations

import asyncio
import json
import time
from collections import Counter
from datetime import UTC, datetime, timedelta
from typing import Any

from sqlalchemy import func, select, update

from app.ai.domain.aspects import clamp_stage, watched_from
from app.ai.tasks.comments.sentiment import BATCH_SIZE, CommentLabel, classify_comments
from app.clients.databases.d1 import d1_query
from app.clients.databases.redis import REDIS_KEY_PREFIX
from app.core.locks import acquire_redis_lock, release_redis_lock
from app.core.logging import get_logger
from app.repositories.d1.posts.post_filters import MIN_CONTENT_LENGTH, relevant_post
from app.repositories.d1.sql import d1_exec
from app.repositories.d1.tables import comments, movie_measure_settings, movies, posts

logger = get_logger(__name__)

SWEEP_INTERVAL_SECONDS = 60
SWEEP_MAX_ROWS = 200
# Chỉ comment gần đây: các dòng NULL cũ hơn là việc của script backfill, và cửa sổ này
# giới hạn thời gian một comment mà AI cứ lỗi mãi còn được thử lại.
SWEEP_WINDOW = timedelta(hours=48)
# Comment mà AI không trả về nhãn hợp lệ quá chừng này lần thì để lại cho script
# backfill thay vì chiếm chỗ ở mọi lượt quét.
MAX_ATTEMPTS = 3
_LOCK_KEY = f"{REDIS_KEY_PREFIX}comment_sentiment_sweep_lock"
_FILM_FIELDS = ("title", "director", "cast", "distributor", "released_at", "premiere_date", "description")
_LOCK_TTL_SECONDS = 600


def _film_columns(m: Any, s: Any) -> list[Any]:
    """Cột thông tin phim cho prompt: movies + ngày chiếu sớm (movie_measure_settings, NULL khi rỗng)."""

    return [
        *(m.c[name] for name in _FILM_FIELDS if name != "premiere_date"),
        func.nullif(s.c.premiere_date, "").label("premiere_date"),
    ]


def _clamp_stages(rows: list[dict[str, Any]], labels: list[CommentLabel | None]) -> list[CommentLabel | None]:
    """Kẹp stage 'da_xem' -> 'khac' khi bình luận/bài đăng trước mốc có thể đã xem của phim (chiếu sớm, không có thì
    khởi chiếu - 3 ngày), cho cả nhãn LLM lẫn nhãn từ cache Redis. Dòng không thuộc phim nào (không có title) giữ nguyên."""
    result: list[CommentLabel | None] = []

    for row, label in zip(rows, labels, strict=True):
        if label is not None and row.get("title"):
            stage = clamp_stage(
                label["stage"], row.get("posted_at"), watched_from(row.get("premiere_date"), row.get("released_at"))
            )
            label = {**label, "stage": stage}
        result.append(label)

    return result


async def _save(labels: dict[str, CommentLabel], *, insights_only: bool = False, table: str = "comments") -> int:
    """Một lệnh UPDATE cho cả lô bằng CASE id WHEN ... (tối đa BATCH_SIZE dòng x 3 cột x 2 tham số + id -
    thấp xa so với giới hạn 100 tham số mỗi câu lệnh của D1). insights_only: chỉ ghi khía cạnh/giai đoạn cho
    comment đã có sentiment (giữ nguyên nhãn cũ để tỉ lệ cảm xúc không đổi vì một lượt bổ sung)."""

    if not labels:
        return 0
    values = {
        "aspects": {cid: json.dumps(label["aspects"]) for cid, label in labels.items()},
        "audience_stage": {cid: label["stage"] for cid, label in labels.items()},
    }

    if not insights_only:
        values["sentiment"] = {cid: label["sentiment"] for cid, label in labels.items()}
    sets: list[str] = []
    params: list[str] = []

    for column, by_id in values.items():
        sets.append(f"{column} = CASE id {' '.join('WHEN ? THEN ?' for _ in by_id)} END")

        for cid, value in by_id.items():
            params.extend([cid, value])
    sets.append("insights_classified_at = CURRENT_TIMESTAMP")

    if not insights_only:
        sets.append("sentiment_classified_at = CURRENT_TIMESTAMP")
    ids = list(labels)
    # Dấu "+" chặn SQLite dùng index trên sentiment: có index (sentiment, scraped_at) là planner bỏ khoá chính, quét
    # mọi dòng sentiment IS NULL (~470k comment, đo 32 giây mỗi câu) - D1 nghẽn, ingest ghi lỗi 7429.
    guard = "+insights_classified_at IS NULL" if insights_only else "+sentiment IS NULL"
    result = await d1_query(
        f"UPDATE {table} SET {', '.join(sets)} WHERE id IN ({','.join('?' * len(ids))}) AND {guard}",
        [*params, *ids],
    )

    if result is None:
        logger.warning("comment_sentiment_save_failed", count=len(ids), insights_only=insights_only)

        return 0
    # Nhãn của comment không có nội dung (sticker/emoji/tag - rule_sentiment): ghi nguồn "rule" để dashboard bỏ khỏi tỉ
    # lệ cảm xúc. Câu riêng, chỉ vài id, để câu UPDATE chính không vượt 100 tham số của D1.
    rule_ids = [cid for cid, label in labels.items() if label.get("source") == "rule"]

    if rule_ids and not insights_only and table == "comments":
        await d1_exec(update(comments).where(comments.c.id.in_(rule_ids)).values(sentiment_source="rule"))
    # Nhãn ViSoBERT chỉ có cảm xúc: ghi nguồn và để insights_classified_at NULL - lượt bổ sung khía cạnh/giai đoạn
    # (classify_pending(insights_only=True), model quyết định của Bee) còn lấy được các dòng này.
    viso_ids = [cid for cid, label in labels.items() if label.get("source") == "visobert"]

    if viso_ids and not insights_only and table == "comments":
        await d1_exec(
            update(comments)
            .where(comments.c.id.in_(viso_ids))
            .values(sentiment_source="visobert", insights_classified_at=None)
        )

    return len(ids)


async def classify_pending(
    *,
    limit: int,
    since: datetime | None = None,
    before: datetime | None = None,
    platform: str | None = None,
    exclude: set[str] | frozenset[str] = frozenset(),
    dry_run: bool = False,
    insights_only: bool = False,
    movie_id: str | None = None,
) -> dict[str, Any]:
    """Phân loại tối đa `limit` comment có sentiment NULL, mới nhất trước, từng lô AI một,
    ghi mỗi lô ngay khi đã gắn nhãn. Trả về {"selected", "classified", "failed",
    "failed_ids", <label>: count...} - có failed_ids để chỗ gọi giới hạn số lần thử lại
    của từng comment.

    insights_only=True: thay vào đó lấy comment ĐÃ có sentiment nhưng chưa có khía cạnh/giai đoạn
    (insights_classified_at NULL - mọi comment trước 2026-10-07) và chỉ ghi khía cạnh/giai đoạn.
    movie_id giới hạn vào comment dưới bài của một phim."""
    c, p, m, s = comments.alias("c"), posts.alias("p"), movies.alias("m"), movie_measure_settings.alias("s")
    pending = (
        (c.c.sentiment.is_not(None), c.c.insights_classified_at.is_(None))
        if insights_only
        else (c.c.sentiment.is_(None),)
    )
    # Kèm thông tin phim của bài cha để AI nhận ra diễn viên/nhân vật và biết phim đã ra rạp chưa.
    query = (
        select(c.c.id, c.c.message, c.c.posted_at, *_film_columns(m, s))
        .select_from(
            c.outerjoin(p, p.c.id == c.c.post_id)
            .outerjoin(m, m.c.id == p.c.movie_id)
            .outerjoin(s, s.c.movie_id == p.c.movie_id)
        )
        .where(*pending, func.length(func.trim(c.c.message)) >= MIN_CONTENT_LENGTH)
        .order_by(c.c.scraped_at.desc())
        .limit(limit + len(exclude))
    )

    if movie_id:
        query = query.where(c.c.post_id.in_(select(posts.c.id).where(posts.c.movie_id == movie_id)))

    if since is not None:
        query = query.where(c.c.scraped_at >= since.astimezone(UTC).isoformat())  # scraped_at là ISO-8601 UTC

    if before is not None:
        query = query.where(c.c.scraped_at < before.astimezone(UTC).isoformat())

    if platform:
        query = query.where(c.c.platform == platform)
    rows = await d1_exec(query)

    if rows is None:
        raise RuntimeError("comment_sentiment_select_failed")
    rows = [row for row in rows if row["id"] not in exclude][:limit]

    # Đặt sẵn classified từ đầu: khi không có dòng nào thì vòng lặp không chạm tới nó, và
    # dict thường được trả về (khác Counter) sẽ lỗi khi thiếu key.
    stats: Counter[str] = Counter(selected=len(rows), classified=0)
    failed_ids: list[str] = []

    for start in range(0, len(rows), BATCH_SIZE):
        batch = rows[start : start + BATCH_SIZE]
        films = [{k: row.get(k) for k in _FILM_FIELDS} if row.get("title") else None for row in batch]
        labels = _clamp_stages(
            batch, await classify_comments([row["message"] for row in batch], films, home_model=not insights_only)
        )
        done = {row["id"]: label for row, label in zip(batch, labels, strict=True) if label is not None}
        failed_ids.extend(row["id"] for row, label in zip(batch, labels, strict=True) if label is None)
        stats.update(label["sentiment"] for label in done.values())
        stats["visobert"] += sum(1 for label in done.values() if label.get("source") == "visobert")
        stats["with_aspects"] += sum(1 for label in done.values() if label["aspects"])
        stats["classified"] += len(done) if dry_run else await _save(done, insights_only=insights_only)
    stats["failed"] = len(failed_ids)

    return {**stats, "failed_ids": failed_ids}


# Nội dung bài thường dài (caption + hashtag) - cắt bớt trước khi gửi AI; phần đầu là phần cảm nhận.
POST_TEXT_LIMIT = 1200
SWEEP_MAX_POSTS = 100
# bài quét mỗi 10 phút thay vì mỗi phút. Câu chọn bài chưa có nhãn duyệt cả 48 giờ bài (~10 nghìn dòng) dù
# chẳng còn bài nào chờ - 1.093 lượt/ngày đọc 10,6 triệu dòng D1. Bài về chậm hơn bình luận nhiều, chờ 10 phút không sao.
POST_SWEEP_EVERY_SECONDS = 600


async def classify_pending_posts(
    *,
    limit: int,
    since: datetime | None = None,
    exclude: set[str] | frozenset[str] = frozenset(),
    dry_run: bool = False,
    movie_id: str | None = None,
) -> dict[str, Any]:
    """Như classify_pending nhưng cho NỘI DUNG BÀI liên quan tới phim (RELEVANT_POST_SQL) chưa có nhãn - cùng bộ
    phân loại, cùng nhãn (sentiment/khía cạnh/giai đoạn), ghi vào các cột tương ứng của bảng posts."""
    p, m, s = posts.alias("p"), movies.alias("m"), movie_measure_settings.alias("s")
    query = (
        select(
            p.c.id,
            func.substr(p.c.content, 1, POST_TEXT_LIMIT).label("message"),
            p.c.posted_at,
            *_film_columns(m, s),
        )
        .select_from(p.outerjoin(m, m.c.id == p.c.movie_id).outerjoin(s, s.c.movie_id == p.c.movie_id))
        .where(p.c.sentiment.is_(None), relevant_post(p), func.length(func.trim(p.c.content)) >= MIN_CONTENT_LENGTH)
        .order_by(p.c.scraped_at.desc())
        .limit(limit + len(exclude))
    )

    if movie_id:
        query = query.where(p.c.movie_id == movie_id)

    if since is not None:
        query = query.where(p.c.scraped_at >= since.astimezone(UTC).isoformat())
    rows = await d1_exec(query)

    if rows is None:
        raise RuntimeError("post_sentiment_select_failed")
    rows = [row for row in rows if row["id"] not in exclude][:limit]
    stats: Counter[str] = Counter(selected=len(rows), classified=0)
    failed_ids: list[str] = []

    for start in range(0, len(rows), BATCH_SIZE):
        batch = rows[start : start + BATCH_SIZE]
        films = [{k: row.get(k) for k in _FILM_FIELDS} if row.get("title") else None for row in batch]
        labels = _clamp_stages(batch, await classify_comments([row["message"] for row in batch], films, kind="post"))
        done = {row["id"]: label for row, label in zip(batch, labels, strict=True) if label is not None}
        failed_ids.extend(row["id"] for row, label in zip(batch, labels, strict=True) if label is None)
        stats.update(label["sentiment"] for label in done.values())
        stats["classified"] += len(done) if dry_run else await _save(done, table="posts")
    stats["failed"] = len(failed_ids)

    return {**stats, "failed_ids": failed_ids}


async def _acquire_lock() -> tuple[bool, str | None]:
    """Giữ quyền sử dụng `lock`: (giành được, token để nhả). Không có Redis thì vẫn chạy (không khoá, token None)."""
    try:
        token = await acquire_redis_lock(_LOCK_KEY, _LOCK_TTL_SECONDS)
    except Exception as exc:  # noqa: BLE001 - không có Redis thì chạy không khoá (bình thường chỉ có một consumer)
        logger.warning("comment_sentiment_lock_unavailable", error=exc)

        return True, None

    return token is not None, token


async def _release_lock(token: str | None) -> None:
    """Giải phóng `lock` (token None = lượt chạy không khoá)."""
    if token is None:
        return

    try:
        await release_redis_lock(_LOCK_KEY, token)
    except Exception as exc:  # noqa: BLE001 - đằng nào TTL cũng làm nó hết hạn
        logger.debug("comment_sentiment_lock_release_failed", error=exc)


async def sweep_forever() -> None:
    """Không bao giờ trả về; mọi lỗi đều được log và thử lại ở vòng sau."""
    attempts: Counter[str] = Counter()
    post_attempts: Counter[str] = Counter()
    last_post_sweep = 0.0

    while True:
        full_batch = False

        try:
            acquired, lock_token = await _acquire_lock()

            if acquired:
                try:
                    exclude = {cid for cid, n in attempts.items() if n >= MAX_ATTEMPTS}
                    result = await classify_pending(
                        limit=SWEEP_MAX_ROWS, since=datetime.now(tz=UTC) - SWEEP_WINDOW, exclude=exclude
                    )
                    # Bài chỉ chạy khi comment không còn tồn (comment mới vẫn ưu tiên có nhãn trong một hai phút).
                    if (
                        result["selected"] < SWEEP_MAX_ROWS
                        and time.monotonic() - last_post_sweep >= POST_SWEEP_EVERY_SECONDS
                    ):
                        last_post_sweep = time.monotonic()
                        post_result = await classify_pending_posts(
                            limit=SWEEP_MAX_POSTS,
                            since=datetime.now(tz=UTC) - SWEEP_WINDOW,
                            exclude={pid for pid, n in post_attempts.items() if n >= MAX_ATTEMPTS},
                        )
                        post_failed = post_result.pop("failed_ids")
                        if post_result["classified"]:
                            post_attempts.update(post_failed)
                        if len(post_attempts) > 10_000:
                            post_attempts.clear()
                        if post_result["selected"]:
                            logger.info("post_sentiment_sweep_finished", **post_result)
                finally:
                    await _release_lock(lock_token)
                failed_ids = result.pop("failed_ids")
                # Chỉ tính lỗi cho comment khi AI đã gắn nhãn được các comment khác trong cùng vòng -
                # một vòng mà lô nào cũng lỗi nghĩa là AI sập/bị giới hạn, và không được loại bỏ mọi
                # thứ.
                if result["classified"]:
                    attempts.update(failed_ids)
                if len(attempts) > 10_000:  # giới hạn bộ nhớ; tệ nhất là thử lại thêm vài lần
                    attempts.clear()
                if result["selected"]:
                    logger.info("comment_sentiment_sweep_finished", **result)
                full_batch = result["selected"] >= SWEEP_MAX_ROWS and result["classified"] > 0
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # noqa: BLE001 - tiếp tục quét; ingest không được chết vì cảm xúc
            logger.warning("comment_sentiment_sweep_failed", error=exc)
        # Đầy một trang nghĩa là còn hàng tồn - chạy tiếp ngay.
        await asyncio.sleep(1 if full_batch else SWEEP_INTERVAL_SECONDS)

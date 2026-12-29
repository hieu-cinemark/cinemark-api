"""Đọc bài và bình luận spider-hub đẩy lên Kafka, phân loại và ghi D1. Chạy: `python -m app.workers.ingest_consumer.main`.

Mỗi message có ba kết cục: giữ, cố ý loại, hoặc lỗi thử lại được (D1, bài cha chưa có). Lỗi thử lại có giới hạn rồi
chuyển sang topic `ingest_dead_letters`; offset chỉ commit khi message đã có kết cục.

Hai vòng consumer độc lập cho `raw_posts` và `raw_comments` (để bài nhiều bình luận không chiếm chỗ của bài), mỗi vòng
xử lý song song có giới hạn. Cảm xúc bình luận gán ở task nền riêng (`sentiment_sweep`).
"""

from __future__ import annotations

import asyncio
import os
import time
from collections import defaultdict, deque
from collections.abc import Iterable
from datetime import UTC, datetime
from typing import Any

import orjson
from aiokafka import AIOKafkaConsumer, TopicPartition
from aiokafka.errors import KafkaError
from redis.exceptions import RedisError
from sqlalchemy import select

from app.ai.tasks.posts.post_relevance import classify_post_relevance
from app.clients.databases.d1 import D1Unavailable, d1_strict
from app.clients.databases.redis import REDIS_KEY_PREFIX, get_redis_client
from app.clients.utils.kafka import (
    publish_dead_letter,
    publish_ingest_decision,
    start_kafka_producer,
    stop_kafka_producer,
)
from app.clients.utils.telegram import send_telegram_message
from app.core.config import settings
from app.core.logging import enable_file_logging, get_logger
from app.domain.platforms import get_comment_mapper, get_post_mapper
from app.repositories.d1.comments.comments import CommentParentMissing, comment_repo
from app.repositories.d1.movies.keywords import add_keyword, get_keyword
from app.repositories.d1.movies.movies import MOVIE_CONTEXT_FIELDS
from app.repositories.d1.posts.post_matching import contains_keyword
from app.repositories.d1.posts.posts import post_repo
from app.repositories.d1.sql import d1_exec
from app.repositories.d1.tables import keywords
from app.repositories.d1.tables import movies as movies_table
from app.repositories.stats.hourly import bump_comment_dropped, bump_ingest_decision
from app.services.crawl.posts.tracked_posts import link_tracked_post, tracked_keyword_for
from app.services.relevance.decide import final_relevance
from app.services.relevance.relevance_rules import (
    BEFORE_CAMPAIGN_REASON,
    HASHTAG_ONLY_REASON,
    NO_MENTION_REASON,
    find_film,
    matches_multi_hashtag_keyword,
    mentions_distinct_keyword,
    mentions_film_manual,
    mentions_full_title_or_part,
    mentions_keyword_or_title,
    mentions_other_film,
    mentions_short_title,
    resolve_relevance,
    shared_hashtag_forms,
)
from app.services.relevance.text_rules import foreign_film_reason, foreign_language_reason, no_diacritics_reason
from app.services.relevance.transcript import transcript_has_film_context
from app.workers.ingest_consumer.sentiment_sweep import sweep_forever

logger = get_logger(__name__)

RAW_POSTS_TOPIC = "raw_posts"
RAW_COMMENTS_TOPIC = "raw_comments"
# Consumer group riêng (không phải một group "cinemark-api.ingest" dùng chung
# subscribe cả hai topic như trước đây) - xem docstring của _run_topic_consumer để biết
# vì sao một đợt dồn comment và một đợt dồn bài không được tranh nhau cùng ngân sách
# chạy song song.
CONSUMER_GROUP_POSTS = "cinemark-api.ingest.posts"
CONSUMER_GROUP_COMMENTS = "cinemark-api.ingest.comments"
# Group dùng chung duy nhất mà hai group này thay thế (xem docstring module). Ở lần
# chạy đầu tiên, cả hai group id mới đều chưa có offset nào được commit, nên nếu không
# chuyển offset từ group này sang thì chúng sẽ bắt đầu ở cuối mỗi topic
# (auto_offset_reset="latest" bên dưới) và bỏ qua những gì group cũ chưa xử lý.
_LEGACY_CONSUMER_GROUP = "cinemark-api.ingest"

# Số message xử lý song song mỗi topic. 24 đặt hồi mỗi bài chủ yếu chờ AI (gom lô); AI đã bỏ, nên cả 24 luồng
# đều ghi thẳng D1 (~5-7 lệnh mỗi bài) - 28/10/2026 đợt TikTok ~10k bài/giờ làm D1 trả "7429 overloaded" liên tục,
# dashboard không đọc được số liệu. Giảm xuống 8: Kafka giữ phần dư và ghi dần, không mất bài. Chỉnh qua env.
_POST_MESSAGE_CONCURRENCY = settings.ingest_post_concurrency
_COMMENT_MESSAGE_CONCURRENCY = settings.ingest_comment_concurrency

# Bài trang nguồn gắn phim và bài booking đang theo dõi: lưu thẳng là liên quan (xem _keep_source_post).
_KEPT_SOURCES = ("page", "tracked")
# Nền tảng áp luật phim nước ngoài (text_rules.foreign_film_reason); facebook không áp.
_FOREIGN_FILM_PLATFORMS = ("youtube", "tiktok", "threads")

# Một loạt bài bị loại âm thầm (chưa đăng ký mapper nền tảng, producer gửi payload sai
# định dạng, một từ khoá bị tắt/xoá giữa chừng) trước đây chỉ hiện thành một dòng log
# WARNING không ai theo dõi - đúng cách mà việc thiếu mapper của TikTok đã bị bỏ sót cho
# tới khi có người tình cờ xem dashboard. Phần này biến một loạt *kéo dài* của một lý
# do loại cụ thể thành cảnh báo Telegram, mà không báo động theo từng message một khi
# đã biết nền tảng đó đang hỏng.
DROP_ALERT_THRESHOLD = 10
# Cửa sổ trượt, không phải đếm cả đời - "10 bài bị loại trong giờ qua" là tín hiệu có
# ý nghĩa; "10 bài bị loại từ lúc key này xuất hiện lần đầu, có khi vài tuần trước" thì
# không. Reset bằng cách đặt lại TTL của key mỗi khi một cửa sổ mới bắt đầu (lần tăng
# đầu tiên sau khi hết hạn/tạo mới).
DROP_COUNTER_TTL_SECONDS = 3600

_DROP_ALERT_TEXT = {
    "mapper": "unregistered platform mapper (see app/domain/platforms.py)",
    "missing_keyword_id": "posts arriving with no keyword_id (producer bug?)",
    "unknown_keyword_id": "posts referencing an unknown/disabled keyword_id",
    "dead_letter": "messages moved to ingest_dead_letters after retries (scripts/tools/replay_ingest_dead_letters.py)",
}

# Lịch thử lại (giây nghỉ trước mỗi lần thử tiếp), hết thì chuyển sang ingest_dead_letters. Khoảng nghỉ không giữ chỗ semaphore,
# nhưng message vẫn nằm trong `pending` có trần của _run_topic_consumer: D1 sập thì vòng đọc tự chậm lại và phần còn lại nằm chờ
# trong Kafka, không đổ hết sang dead letter.
_INFRA_RETRY_DELAYS = (5.0, 30.0, 120.0, 300.0)
_PARENT_RETRY_DELAYS = (5.0, 15.0, 30.0)
_TIMEOUT_RETRY_DELAYS = (5.0,)
_UNEXPECTED_RETRY_DELAYS = (5.0,)
_DEAD_LETTER_RETRY_SECONDS = 60.0
# Tổng thời gian tối đa (giây) cho một lần xử lý một message (handle_post / handle_comment). Quá hạn thì huỷ lần đó và đi theo lịch thử lại
# rồi dead letter - không để một task treo (ví dụ AI trả dữ liệu nhỏ giọt) chặn offset commit của cả partition.
INGEST_MESSAGE_TIMEOUT_SECONDS = float(os.environ.get("INGEST_MESSAGE_TIMEOUT_SECONDS", "300"))
# Bài cha đã chờ hết lịch mà vẫn không có: các comment khác của cùng bài trong khoảng này đi thẳng dead letter, không chờ lại -
# một bài hàng trăm comment sẽ chiếm hết `pending` của topic comment.
_MISSING_PARENT_MEMO_SECONDS = 600.0
_missing_parents: dict[tuple[str, str], float] = {}


class IngestRetryable(Exception):
    """Chưa ghi được, không phải vì dữ liệu sai - message phải được thử lại, không được commit qua."""


class IngestWriteFailed(IngestRetryable):
    pass


class IngestTimeout(IngestRetryable):
    """Một lần xử lý message vượt INGEST_MESSAGE_TIMEOUT_SECONDS."""


class CommentParentNotReady(IngestRetryable):
    """raw_posts và raw_comments chạy độc lập nên comment có thể tới trước bài cha của nó."""

    def __init__(self, platform: str, post_id: str) -> None:
        """Khởi tạo `CommentParentNotReady`.

        Args:
            platform: Nền tảng có dữ liệu cần xử lý.
            post_id: Mã định danh bài viết.
        """
        super().__init__(f"{platform}:{post_id}")
        self.parent = (platform, post_id)


# Các phim đang theo dõi (tên phim cho relevance_rules.mentions_other_film, thông tin
# cho prompt của AI) - một bảng nhỏ chỉ đổi khi có người thêm phim, nên cache ngắn là
# đủ.
_TRACKED_MOVIES_TTL_SECONDS = 300.0
_tracked_movies_cache: tuple[float, dict[str, dict[str, Any]]] | None = None


async def tracked_movies() -> dict[str, dict[str, Any]]:
    """Lấy danh sách phim được theo dõi để xử lý bản ghi đầu vào."""
    global _tracked_movies_cache
    now = time.monotonic()

    if _tracked_movies_cache is not None and now - _tracked_movies_cache[0] < _TRACKED_MOVIES_TTL_SECONDS:
        return _tracked_movies_cache[1]
    # Chưa từng nạp được mà D1 lỗi thì để lỗi lan ra (message được thử lại): chạy tiếp với danh sách phim rỗng sẽ loại nhầm mọi
    # bài trang nguồn là source_page_no_film. Trước đây còn cache luôn danh sách rỗng đó 5 phút.
    try:
        rows = await d1_exec(
            select(
                movies_table.c.id,
                movies_table.c.slug,
                movies_table.c.origin,
                *(movies_table.c[f] for f in MOVIE_CONTEXT_FIELDS),
            ),
            quiet=True,
        )
        keyword_rows = await d1_exec(
            select(keywords.c.movie_id, keywords.c.keyword).where(keywords.c.enabled == 1).order_by(keywords.c.id),
            quiet=True,
        )
    except D1Unavailable as exc:
        logger.warning("tracked_movies_load_failed", error=exc)

        if _tracked_movies_cache:
            return _tracked_movies_cache[1]
        raise

    if rows is None:
        logger.warning("tracked_movies_load_failed", error="d1_query returned None")

        return _tracked_movies_cache[1] if _tracked_movies_cache else {}
    movies = {r["id"]: {**r, "keywords": []} for r in rows if r.get("title")}
    # Mọi từ khoá đang bật của mỗi phim, cho cổng mentions_keyword_or_title.
    for row in keyword_rows or []:
        if row["movie_id"] in movies and row.get("keyword"):
            movies[row["movie_id"]]["keywords"].append(row["keyword"])
    _tracked_movies_cache = (now, movies)

    return movies


_film_keyword_cache: dict[tuple[str, str], str | None] = {}


async def _route_post_to_film(
    content: str | None,
    posted_at: object = None,
    *,
    platform: str = "facebook",
    exclude_movie_id: str | None = None,
    strict: bool = True,
) -> str | None:
    """keyword_id (cùng nền tảng với bài) của phim đang theo dõi mà bài nêu tên (tên phim hoặc một từ khoá của phim),
    bỏ qua `exclude_movie_id`. Nhiều phim thì lấy phim có tên dài nhất khớp (cụ thể nhất). Không phim nào khớp đủ tên thì
    thử tên rút gọn quanh ngày công chiếu (mentions_short_title) - chỉ nhận khi đúng một phim khớp.

    Từ khoá phải cùng nền tảng: ingest tra từ khoá theo (id, nền tảng), từ khoá Facebook gắn cho bài TikTok/Threads làm
    bài bị bỏ với lý do unknown_keyword_id. Phim chưa có từ khoá trên nền tảng đó thì tạo một từ khoá TẮT (chỉ để gắn
    bài, không cào)."""
    movie = find_film(
        content,
        (await tracked_movies()).values(),
        posted_at,
        exclude_movie_id=exclude_movie_id,
        strict=strict,
        strict_slugs=settings.strict_relevance_movies,
        ambiguous_slugs=settings.ambiguous_title_movies,
    )

    if movie is None:
        return None
    cache_key = (movie["id"], platform)

    if cache_key not in _film_keyword_cache:
        k = keywords.c
        rows = await d1_exec(
            select(k.id)
            .where(k.movie_id == movie["id"], k.platform == platform)
            # từ khoá đúng tên phim trước, rồi từ khoá đang bật
            .order_by((k.keyword == movie.get("title")).desc(), k.enabled.desc())
            .limit(1),
            quiet=True,
        )

        if rows:
            _film_keyword_cache[cache_key] = rows[0]["id"]
        else:
            created = await add_keyword(movie["id"], platform, str(movie.get("title") or ""), enabled=False)
            if created:
                logger.info("route_keyword_created", movie_id=movie["id"], platform=platform, keyword_id=created)
            _film_keyword_cache[cache_key] = created

    return _film_keyword_cache[cache_key]


async def _reroute_to_other_film(
    payload: dict[str, Any], draft: dict[str, Any], *, platform: str, post_id: Any, keyword: dict[str, Any], why: str
) -> bool:
    """Bài tìm ra bằng từ khoá phim A nhưng nói về phim B đang theo dõi: xử lý lại như bài của B (đi lại mọi cổng của
    B) thay vì bỏ hay ẩn dưới A. True khi đã chuyển. Mỗi bài chỉ chuyển một lần (_rerouted)."""

    if payload.get("_rerouted"):
        return False
    other_keyword_id = await _route_post_to_film(
        draft.get("content"), draft.get("posted_at"), platform=platform, exclude_movie_id=keyword.get("movie_id")
    )

    if not other_keyword_id or other_keyword_id == payload.get("keyword_id"):
        return False
    logger.info(
        "post_rerouted_other_film", platform=platform, post_id=post_id, why=why, from_movie=keyword.get("movie_id")
    )
    await handle_post({**payload, "keyword_id": other_keyword_id, "_rerouted": True})

    return True


async def tracked_titles() -> list[str]:
    return [m["title"] for m in (await tracked_movies()).values()]


async def _note_drop(platform: str, reason: str, **context: Any) -> None:
    """Tăng nguyên tử bộ đếm cửa sổ trượt của (platform, reason) này và bắn đúng một cảnh
    báo Telegram ngay khi vượt DROP_ALERT_THRESHOLD - không phải mỗi message một lần sau
    đó, để sự cố đang kéo dài không spam kênh sau khi đã được báo."""
    client = get_redis_client()
    key = f"{REDIS_KEY_PREFIX}ingest_drop:{platform}:{reason}"
    count = await client.incr(key)

    if count == 1:
        await client.expire(key, DROP_COUNTER_TTL_SECONDS)

    if count == DROP_ALERT_THRESHOLD:
        details = " | ".join(f"{k}={v}" for k, v in context.items())
        await send_telegram_message(
            f"🚨 Ingest drop alert: {platform} - {_DROP_ALERT_TEXT[reason]}\n"
            f"{count} drops in the last {DROP_COUNTER_TTL_SECONDS // 60}m\n{details}"
        )


async def _decide(
    *, platform: str | None, post_id: Any, keyword_id: Any, decision: str, reason: str, **extra: Any
) -> None:
    """Mỗi bài một event trên topic ingest_decisions - được app/workers/lake_writer lưu lên
    lake R2, nên mọi quyết định giữ/loại và lý do đều có hồ sơ. Đồng thời cộng phễu ingest
    theo giờ cho dashboard (hourly.bump_ingest_decision)."""
    await bump_ingest_decision(platform, decision, reason)
    await publish_ingest_decision(
        {
            "post_id": post_id,
            "platform": platform,
            "keyword_id": keyword_id,
            "decision": decision,
            "reason": reason,
            "decided_at": datetime.now(UTC).isoformat(),
            **extra,
        }
    )


async def _drop(*, platform: str | None, post_id: Any, reason: str, keyword_id: Any = None, **extra: Any) -> None:
    """Ghi quyết định loại bài lên topic ingest_decisions. Không còn lưu gì trong D1 nữa:
    lake writer (app/workers/lake_writer/main.py) giữ payload thô từ raw_posts dưới
    bronze/entity=posts/ và quyết định này dưới bronze/entity=decisions/ - khi phát lại
    thì join hai bên theo post_id. Các bài bị loại từ trước khi có lake (bảng
    dropped_posts cũ của D1) được lưu trữ trên R2 dưới backfill/entity=dropped_posts/."""
    await _decide(platform=platform, post_id=post_id, keyword_id=keyword_id, decision="dropped", reason=reason, **extra)


async def _apply_metrics(platform: str, post_id: Any, payload: dict[str, Any]) -> None:
    """Message `kind=metrics`: chỉ cập nhật số liệu của bài đã có - không qua các cổng liên quan, không tạo bài mới. Hai nguồn
    của spider-hub: lượt xem reel Facebook từ tab Reels của trang (page_feed), và like/comment/share đọc trang bài không đăng
    nhập (job post_metrics - cào lại bài booking đang theo dõi).

    Args:
        platform: Nền tảng có dữ liệu cần xử lý.
        post_id: Mã định danh bài viết.
        payload: Dữ liệu được chuyển cho thao tác.
    """

    if post_id and payload.get("view_count"):
        await post_repo.update_post_views(str(platform), str(post_id), int(payload["view_count"]))

    if post_id and payload.get("reactions_count") is not None:
        await post_repo.update_post_engagement(
            str(platform),
            str(post_id),
            like_count=payload["reactions_count"],
            reply_count=payload.get("comments_count"),
            repost_count=payload.get("shares_count"),
        )


async def _attach_tracked_keyword(platform: str, payload: dict[str, Any]) -> dict[str, Any]:
    """Bài booking đang theo dõi (app/services/crawl/posts/tracked_posts.py): ép gán vào phim, lưu như bài trang nguồn của phim.
    Trả về payload đã gắn keyword_id + source=tracked, hoặc payload nguyên bản khi bài không thuộc danh sách theo dõi.

    Args:
        platform: Nền tảng có dữ liệu cần xử lý.
        payload: Dữ liệu được chuyển cho thao tác.
    """

    if payload.get("source") == "tracked":
        return payload
    tracked_keyword = await tracked_keyword_for(str(platform), payload)

    if tracked_keyword:
        return {**payload, "keyword_id": tracked_keyword, "source": "tracked"}

    return payload


async def _resolve_keyword_id(
    platform: str, post_id: Any, payload: dict[str, Any], mapper: Any
) -> tuple[Any, dict[str, Any]]:
    """Tìm keyword_id của bài. Bài trang nguồn chung (chưa gắn phim) được định tuyến theo tên phim trong nội dung.
    Trả về (keyword_id, payload); keyword_id là None khi bài đã bị loại (không nêu phim nào, hoặc thiếu keyword_id)."""
    keyword_id = payload.get("keyword_id")

    if not keyword_id and payload.get("source") == "page":
        # Trang nguồn CHUNG (CGV, trang review... - không gắn phim): tìm phim đang theo dõi mà bài nêu tên, rồi đi
        # qua đúng các cổng liên quan như bài tìm kiếm của phim đó. Không nêu phim nào thì bỏ.
        mapped = mapper(payload)
        keyword_id = await _route_post_to_film(
            mapped.get("content"), mapped.get("posted_at"), platform=platform, strict=False
        )

        if not keyword_id:
            await _drop(platform=platform, post_id=post_id, reason="source_page_no_film")
            return None, payload
        payload = {**payload, "keyword_id": keyword_id, "source": "page_shared"}

    if not keyword_id:
        logger.warning("post_missing_keyword_id", platform=platform, post_id=post_id)
        await _note_drop(platform, "missing_keyword_id", post_id=post_id)
        await _drop(platform=platform, post_id=post_id, reason="missing_keyword_id")

        return None, payload

    return keyword_id, payload


async def _load_keyword(platform: str, post_id: Any, keyword_id: Any) -> dict[str, Any] | None:
    """Từ khoá của bài (kể cả từ khoá đã tắt). Không có thì loại bài và trả về None.

    Args:
        platform: Nền tảng có dữ liệu cần xử lý.
        post_id: Mã định danh bài viết.
        keyword_id: Mã định danh từ khoá.
    """
    keyword = await get_keyword(keyword_id, platform=platform, include_disabled=True)

    if keyword is None:
        logger.warning("post_unknown_keyword_id", platform=platform, keyword_id=keyword_id, post_id=post_id)
        await _note_drop(platform, "unknown_keyword_id", post_id=post_id, keyword_id=keyword_id)
        await _drop(platform=platform, post_id=post_id, reason="unknown_keyword_id", keyword_id=keyword_id)

        return None

    return keyword


async def _map_draft(
    platform: str, post_id: Any, keyword_id: Any, payload: dict[str, Any], mapper: Any
) -> dict[str, Any] | None:
    """Map payload thô thành PostDraft. Thiếu external_id (không có khoá để upsert) thì loại bài và trả về None."""
    draft = mapper(payload)

    if not draft.get("external_id"):
        # Không có khoá để upsert - thử lại bao nhiêu lần cũng vậy.
        logger.warning("post_missing_external_id", platform=platform, keyword_id=keyword_id)
        await _drop(platform=platform, post_id=post_id, reason="missing_external_id", keyword_id=keyword_id)

        return None

    return draft


async def _foreign_film_rule(
    platform: str, payload: dict[str, Any], keyword: dict[str, Any], draft: dict[str, Any]
) -> str | None:
    """Lý do loại theo luật phim nước ngoài (text_rules.foreign_film_reason), None nếu giữ. Chỉ áp cho bài youtube, tiktok,
    threads của phim origin 'foreign'.
    """
    if platform not in _FOREIGN_FILM_PLATFORMS:
        return None

    movie = (await tracked_movies()).get(keyword.get("movie_id") or "")

    if movie is None or movie.get("origin") != "foreign":
        return None

    return foreign_film_reason(draft.get("content"), payload.get("text_language"))


async def _drop_by_language_rules(
    platform: str,
    post_id: Any,
    keyword_id: Any,
    payload: dict[str, Any],
    keyword: dict[str, Any],
    draft: dict[str, Any],
) -> bool:
    """Quy tắc ngôn ngữ chạy trước, trước khi lối tắt từ khoá bên dưới kịp nhận bài (xem
    app/services/relevance/relevance_rules.py cho các trường hợp đã đo). Mọi bài bị quy tắc loại
    đều đi qua _drop() và nằm trong luồng bronze/entity=decisions/ của lake, nên một lần
    quy tắc sai vẫn khôi phục được bằng cách phát lại file NDJSON ingest_decisions tương
    ứng. Bài trang nguồn gắn phim và bài booking đang theo dõi được giữ theo chủ đích nên không qua luật nào ở đây.
    True khi bài đã bị loại."""
    if payload.get("source") in _KEPT_SOURCES:
        return False

    foreign = foreign_language_reason(draft.get("content"), payload.get("text_language"))

    if not foreign:
        foreign = await _foreign_film_rule(platform, payload, keyword, draft)

    if foreign:
        logger.info(
            "post_dropped_foreign_language", platform=platform, post_id=post_id, keyword_id=keyword_id, rule=foreign
        )
        await _drop(platform=platform, post_id=post_id, reason="non_vietnamese", keyword_id=keyword_id, rule=foreign)

        return True

    if settings.relevance_rules_only:
        no_marks = no_diacritics_reason(draft.get("content"))

        if no_marks:
            logger.info("post_dropped_no_diacritics", platform=platform, post_id=post_id, keyword_id=keyword_id)
            await _drop(
                platform=platform, post_id=post_id, reason="non_vietnamese", keyword_id=keyword_id, rule=no_marks
            )
            return True

    return False


async def _persist_or_raise(
    *,
    platform: str,
    post_id: Any,
    keyword_id: Any,
    keyword: dict[str, Any],
    draft: dict[str, Any],
    ai_relevant: bool,
    relevance_label: str | None,
    relevance_confidence: float | None,
) -> None:
    """Ghi bài vào D1 qua post_repo.persist_post. Ghi lỗi thì ném IngestWriteFailed để vòng consumer thử lại."""
    persisted = await post_repo.persist_post(
        movie_id=keyword["movie_id"],
        keyword_id=keyword_id,
        keyword=keyword["keyword"],
        platform=platform,
        draft=draft,
        ai_relevant=ai_relevant,
        relevance_label=relevance_label,
        relevance_confidence=relevance_confidence,
    )

    if not persisted:
        raise IngestWriteFailed(f"persist_post {platform}:{post_id}")


async def _keep_source_post(
    platform: str,
    post_id: Any,
    keyword_id: Any,
    payload: dict[str, Any],
    keyword: dict[str, Any],
    draft: dict[str, Any],
) -> None:
    """Cào theo nguồn (spider facebook_page_feed, 2026-10-16): bài đăng trên trang nguồn đã gắn với phim (fanpage chính
    thức, nhà phát hành...) là về phim đó dù không nhắc tên ("Nó làm gì em chưa???" + ảnh) - bỏ cổng từ khoá/tên phim
    và AI, lưu là liên quan. Cũng không qua lọc ngôn ngữ."""
    await _persist_or_raise(
        platform=platform,
        post_id=post_id,
        keyword_id=keyword_id,
        keyword=keyword,
        draft=draft,
        ai_relevant=True,
        relevance_label="related",
        relevance_confidence=None,
    )
    logger.info("post_persisted", platform=platform, post_id=draft.get("external_id"), source=payload.get("source"))
    await _decide(
        platform=platform,
        post_id=post_id,
        keyword_id=keyword_id,
        decision="kept",
        reason="tracked" if payload.get("source") == "tracked" else "source_page",
        confidence=None,
        has_keyword=contains_keyword(draft.get("content"), keyword["keyword"]),
    )


async def _movie_of_keyword(keyword: dict[str, Any]) -> dict[str, Any]:
    """Phim đang theo dõi của từ khoá (kèm danh sách từ khoá của phim); chưa có trong danh sách thì chỉ có tên phim.

    Args:
        keyword: Từ khoá cần xử lý.
    """

    return (await tracked_movies()).get(keyword.get("movie_id") or "") or {"title": keyword.get("movie_title")}


async def _drop_off_topic(
    payload: dict[str, Any],
    draft: dict[str, Any],
    keyword: dict[str, Any],
    movie: dict[str, Any],
    *,
    platform: str,
    post_id: Any,
    keyword_id: Any,
) -> bool:
    """Bài phải chứa đầy đủ từ khoá (hoặc dạng hashtag của nó) hoặc đầy đủ tên phim - kết quả tìm kiếm của nền tảng có cả bài
    không hề nhắc tới phim, và AI từng gán "related" cho chúng (xem relevance_rules.mentions_keyword_or_title). Loại trước
    khi tốn lời gọi AI. Bài nêu phim khác đang theo dõi thì chuyển sang phim đó thay vì bỏ. True khi bài đã được xử lý
    (chuyển phim hoặc loại)."""
    movie_keywords = [keyword["keyword"], *movie.get("keywords", [])]
    mentions = mentions_film_manual if settings.relevance_rules_only else mentions_keyword_or_title

    if mentions(draft.get("content"), movie_keywords, keyword.get("movie_title")):
        return False

    if mentions_short_title(draft.get("content"), movie, draft.get("posted_at")):
        return False
    # Bài tìm ra bằng từ khoá phim A nhưng chỉ nói về phim B đang theo dõi: chuyển sang phim B thay vì bỏ (16/10/2026:
    # bài về Hộ Linh Tráng Sĩ tìm ra bằng từ khoá Án Mạng Xém Hoàn Hảo). Thử với mọi phim (kể cả tên 1-2 chữ, qua đúng
    # cổng tên/từ khoá của phim đó), không chỉ phim mentions_other_film nhận ra.
    if await _reroute_to_other_film(
        payload, draft, platform=platform, post_id=post_id, keyword=keyword, why="not_about_keyword_film"
    ):
        return True
    other_film = mentions_other_film(
        draft.get("content"), keyword.get("movie_title"), keyword["keyword"], await tracked_titles()
    )
    reason = "other_film" if other_film else "keyword_absent"
    logger.info(
        "post_dropped_other_film" if other_film else "post_dropped_keyword_absent",
        platform=platform,
        post_id=post_id,
        keyword_id=keyword_id,
        other_film=other_film,
    )
    await _drop(platform=platform, post_id=post_id, reason=reason, keyword_id=keyword_id, other_film=other_film)

    return True


async def _ask_ai_verdict(
    draft: dict[str, Any],
    keyword: dict[str, Any],
    movie: dict[str, Any],
    *,
    platform: str,
    strict: bool,
    has_keyword: bool,
) -> dict[str, Any] | None:
    """AI phân loại mọi bài đã qua được các quy tắc. Kiểm tra chuỗi con theo từ khoá chỉ là phương án dự phòng khi AI không
    đưa ra phán quyết - bị tắt trên dashboard, vượt settings.ai_post_relevance_daily_cap, hoặc lỗi - để một lần sự cố không
    bao giờ loại hay giấu đi những bài lẽ ra được giữ.

    settings.ai_ingest_relevance tắt: ingest không chờ AI (qwen có lúc 60-180 giây một lô, đủ làm Kafka tồn hàng chục nghìn
    message) - bài vào theo tín hiệu phim/từ khoá như lúc AI không kết luận, rồi scripts/jobs/relabel_post_relevance.py gán
    lại nhãn AI ở nền. Luật trước (model nhà trồng): bài có tín hiệu phim rõ (tên phim đủ / tên rút gọn quanh ngày chiếu /
    ngữ cảnh phim) thì kết luận luôn, không gọi AI - chỉ CA KHÓ mới tới model quyết định của Bee. Trả về None khi không có
    phán quyết của AI."""
    rule_relevant, _, _ = resolve_relevance(
        None,
        draft.get("content"),
        movie,
        has_keyword=has_keyword,
        strict=strict,
        full_title_rule=movie.get("slug") not in settings.ambiguous_title_movies,
        posted_at=draft.get("posted_at"),
        platform=platform,
    )
    # Phân loại bằng AI ngay ở ingest chỉ khi bật AI_INGEST_RELEVANCE (AI chậm, có lúc 60-180 giây một lô).
    if not settings.ai_ingest_relevance:
        return None

    if settings.relevance_rules_only:
        return None

    if rule_relevant is True:
        return None

    return await classify_post_relevance(
        content=draft.get("content"),
        movie=movie,
        keyword=keyword["keyword"],
        platform=platform,
        other_titles=await tracked_titles(),
        posted_at=draft.get("posted_at"),
    )


def names_full_title_signal(
    content: str | None, movie: dict[str, Any], *, strict: bool, other_titles: Iterable[str | None] = ()
) -> bool:
    """Bài có nêu đủ tên phim / số phần / từ khoá đặc trưng không - dùng để hạ not_related của model xuống uncertain (ingest và
    job gán lại nhãn dùng chung). Như resolve_relevance: phim "chặt" và phim tên mơ hồ không dùng các tín hiệu này."""

    full_title_rule = movie.get("slug") not in settings.ambiguous_title_movies

    other_titles = tuple(other_titles)
    shared_forms = shared_hashtag_forms(movie.get("title"), other_titles)

    if matches_multi_hashtag_keyword(content, movie.get("keywords") or (), movie.get("title"), shared_forms):
        return True

    if strict:
        return False

    if not full_title_rule:
        return False

    if mentions_full_title_or_part(content, movie):
        return True

    return mentions_distinct_keyword(content, movie, other_titles)


async def _hide_if_ai_not_related(
    payload: dict[str, Any],
    draft: dict[str, Any],
    keyword: dict[str, Any],
    verdict: dict[str, Any] | None,
    *,
    platform: str,
    post_id: Any,
    keyword_id: Any,
    has_keyword: bool,
    movie: dict[str, Any] | None = None,
    strict: bool = False,
    other_titles: tuple[str, ...] = (),
) -> bool:
    """AI nói not_related: chuyển sang phim khác nếu bài nêu phim đó, không thì lưu nhưng ẩn. True khi bài đã được xử lý.
    Ngoại lệ: bài nêu đủ tên phim / số phần / từ khoá đặc trưng (phim không "chặt", không mơ hồ) thì KHÔNG ẩn vội - model hay gán not_related cho bài
    ngắn hoặc tiếng nước ngoài về phim Hollywood ("Dune 3 Review") - nhãn của verdict hạ xuống "uncertain" (sửa ngay trong
    `verdict`, kèm cờ verdict["downgraded"]) và trả False để luật phim (resolve_relevance) quyết định tiếp; không có tín hiệu thì ẩn
    "not_related" như cũ."""

    if verdict is None:
        return False

    if verdict["label"] != "not_related":
        return False
    relevance_confidence = verdict["confidence"]

    if await _reroute_to_other_film(
        payload, draft, platform=platform, post_id=post_id, keyword=keyword, why="classifier_not_related"
    ):
        return True

    has_signal = names_full_title_signal(draft.get("content"), movie or {}, strict=strict, other_titles=other_titles)

    if has_signal:
        logger.info(
            "post_not_related_downgraded",
            platform=platform,
            post_id=post_id,
            keyword_id=keyword_id,
            has_keyword=has_keyword,
            confidence=relevance_confidence,
        )
        verdict["label"] = "uncertain"
        verdict["downgraded"] = True

        return False
    # Từ 17/10/2026 LƯU nhưng ẩn (nhãn not_related) thay vì bỏ: bộ phân loại loại nhầm khá nhiều bài thật (vd. "Xem QUỶ
    # ĂN TẠNG 4 chỉ từ 40.000Đ/vé"), bỏ đi là mất hẳn. Bài ẩn vẫn gán lại được (scripts/tools/relabel.py --mode lift-hidden); job
    # dọn bài not_related (app/services/relevance/cleanup.py) đã tắt trong Settings để không xoá chúng.
    logger.info(
        "post_hidden_irrelevant",
        platform=platform,
        post_id=post_id,
        keyword_id=keyword_id,
        has_keyword=has_keyword,
        confidence=relevance_confidence,
        reason=verdict["reason"],
    )
    await _persist_or_raise(
        platform=platform,
        post_id=post_id,
        keyword_id=keyword_id,
        keyword=keyword,
        draft=draft,
        ai_relevant=False,
        relevance_label="not_related",
        relevance_confidence=relevance_confidence,
    )
    await _decide(
        platform=platform,
        post_id=post_id,
        keyword_id=keyword_id,
        decision="kept",
        reason="ai_not_related_hidden",
        confidence=relevance_confidence,
        has_keyword=has_keyword,
    )

    return True


def _kept_reason(no_film_context: bool, context: str | None, relevance_label: str | None) -> str:
    """Lý do giữ bài ghi vào ingest_decisions: ai_related, context_<lý do> khi tín hiệu phim quyết định thay AI, hoặc
    no_verdict khi AI đứng ngoài (tắt, vượt hạn mức ngày, lỗi) và chỉ mình kiểm tra từ khoá quyết định."""

    if context in (BEFORE_CAMPAIGN_REASON, HASHTAG_ONLY_REASON, NO_MENTION_REASON):
        return context

    if no_film_context:
        return "no_film_context"

    if context:
        return f"context_{context}"

    if relevance_label:
        return f"ai_{relevance_label}"

    return "no_verdict"


async def handle_post(payload: dict[str, Any]) -> None:
    """Xử lý MỘT message bài từ Kafka `raw_posts` (xem luồng ở docs/FLOW.md mục 2.2): message `kind=metrics` chỉ cập
    nhật số liệu bài đã có; còn lại map payload thô -> `PostDraft`, tìm từ khoá/phim (bài theo dõi, bài trang nguồn
    chung), áp luật liên quan, chuyển phim khác nếu bài nêu phim khác, quyết định nhãn liên quan rồi ghi D1 và gửi
    dòng quyết định. Bài bị loại có chủ đích thì `_drop`; lỗi thử lại được thì ném lên cho vòng consumer xử lý.

    Args:
        payload: Dữ liệu được chuyển cho thao tác.
    """
    platform: str = payload.get("platform") or ""
    # Payload TikTok mang id ở trường video_id - không có phương án dự phòng này thì mọi
    # quyết định ingest của TikTok đều gửi đi với post_id=None và không bao giờ join lại
    # được với bài của nó trong bản lưu thô trên R2 (lake_writer, tầng bronze).
    post_id = payload.get("post_id") or payload.get("video_id")

    if payload.get("kind") == "metrics":
        await _apply_metrics(platform, post_id, payload)
        return

    payload = await _attach_tracked_keyword(platform, payload)

    mapper = get_post_mapper(platform)

    if mapper is None:
        logger.warning("post_unregistered_platform", platform=platform, post_id=post_id)
        await _note_drop(platform, "mapper", post_id=post_id)
        await _drop(platform=platform, post_id=post_id, reason="mapper")
        return

    keyword_id, payload = await _resolve_keyword_id(platform, post_id, payload, mapper)

    if not keyword_id:
        return

    keyword = await _load_keyword(platform, post_id, keyword_id)

    if keyword is None:
        return

    draft = await _map_draft(platform, post_id, keyword_id, payload, mapper)

    if draft is None:
        return

    if await _drop_by_language_rules(platform, post_id, keyword_id, payload, keyword, draft):
        return

    if payload.get("source") in _KEPT_SOURCES:
        await _keep_source_post(platform, post_id, keyword_id, payload, keyword, draft)

        # Bài đọc từ link trong sheet booking (job post_metrics / post_detail của spider-hub): ghi mã bài vào dòng theo dõi.
        if payload.get("tracked_url"):
            await link_tracked_post(platform, str(payload["tracked_url"]), str(draft["external_id"]))
        return

    movie = await _movie_of_keyword(keyword)
    # Phim "chặt" (cần tín hiệu gắn đúng phim): video có transcript nhắc phim đúng nghĩa phim chiếu rạp (tên phim cạnh từ điện
    # ảnh, tên đạo diễn/diễn viên...) thì coi như đủ tín hiệu, dù tiêu đề/mô tả không có (16/11/2026).
    strict = settings.is_strict_movie(movie.get("slug"), platform) and not transcript_has_film_context(draft, movie)

    if await _drop_off_topic(payload, draft, keyword, movie, platform=platform, post_id=post_id, keyword_id=keyword_id):
        return

    has_keyword = contains_keyword(draft.get("content"), keyword["keyword"])
    verdict = await _ask_ai_verdict(draft, keyword, movie, platform=platform, strict=strict, has_keyword=has_keyword)

    hide_other_titles: tuple[str, ...] = ()

    if verdict is not None and verdict["label"] == "not_related":
        hide_other_titles = tuple(await tracked_titles())

    if await _hide_if_ai_not_related(
        payload,
        draft,
        keyword,
        verdict,
        platform=platform,
        post_id=post_id,
        keyword_id=keyword_id,
        has_keyword=has_keyword,
        movie=movie,
        strict=strict,
        other_titles=hide_other_titles,
    ):
        return
    relevance_label = None
    relevance_confidence = None
    downgraded = False

    # Đọc nhãn SAU bước trên: not_related có từ khoá / tên phim đã được hạ xuống "uncertain".
    if verdict is not None:
        relevance_label = verdict["label"]
        relevance_confidence = verdict["confidence"]
        downgraded = bool(verdict.get("downgraded"))

    ai_relevant, relevance_label, context = final_relevance(
        draft,
        movie,
        relevance_label,
        relevance_confidence,
        platform=platform,
        strict=strict,
        has_keyword=has_keyword,
        keyword_text=keyword["keyword"],
        other_titles=hide_other_titles or tuple(await tracked_titles()),
    )
    no_film_context = ai_relevant is False

    # Đã hạ not_related -> uncertain mà luật phim cũng không nâng lên "liên quan": giữ nhãn gốc not_related như trước.
    if downgraded and ai_relevant is not True and relevance_label == "uncertain":
        relevance_label = "not_related"
    # Sắp lưu ẩn dưới phim A vì thiếu tín hiệu phim A: bài nêu phim khác đang theo dõi thì chuyển sang phim đó. Bài đã hạ nhãn
    # thì _hide_if_ai_not_related đã thử chuyển phim rồi, không thử lần hai.
    if (
        no_film_context
        and not downgraded
        and await _reroute_to_other_film(
            payload, draft, platform=platform, post_id=post_id, keyword=keyword, why="no_film_context"
        )
    ):
        return
    if context in (BEFORE_CAMPAIGN_REASON, HASHTAG_ONLY_REASON, NO_MENTION_REASON):
        logger.info("post_hidden_by_rule", platform=platform, post_id=post_id, keyword_id=keyword_id, reason=context)
    await _persist_or_raise(
        platform=platform,
        post_id=post_id,
        keyword_id=keyword_id,
        keyword=keyword,
        draft=draft,
        ai_relevant=ai_relevant,
        relevance_label=relevance_label,
        relevance_confidence=relevance_confidence,
    )
    logger.info("post_persisted", platform=platform, post_id=draft.get("external_id"))
    await _decide(
        platform=platform,
        post_id=post_id,
        keyword_id=keyword_id,
        decision="kept",
        reason=_kept_reason(no_film_context, context, relevance_label),
        confidence=relevance_confidence,
        has_keyword=has_keyword,
    )


async def handle_comment(payload: dict[str, Any]) -> None:
    """Xử lý bình luận.

    Bình luận Facebook không qua lọc ngôn ngữ: đo được gần như không có tiếng nước ngoài (~0%), trong khi câu viết tắt kiểu
    "dm bcvl" dễ bị loại nhầm. Ở các nền tảng khác, bình luận tiếng nước ngoài bị loại ngay sau khi map, TRƯỚC khi tra bài cha: không tốn lượt đọc D1, không dính
    CommentParentNotReady / retry / dead letter. Khác với bài viết, bình luận bị loại không được ghi vào lake nên không phát lại
    được; loại nhầm thì phải cào lại bình luận.

    Args:
        payload: Dữ liệu được chuyển cho thao tác.
    """
    platform: str = payload.get("platform") or ""
    external_post_id = payload.get("post_id")

    mapper = get_comment_mapper(platform)

    if mapper is None:
        # Không lưu trữ comment của nền tảng chưa đăng ký: bài cha (mang ngữ cảnh nội dung của
        # comment) đã được lưu bền vững và lấy lại được theo post_id, nên mất một comment của
        # nền tảng lạ không phải loại mất mát không khôi phục được như mất cả một bài.
        logger.warning("comment_unregistered_platform", platform=platform, post_id=external_post_id)
        return

    if not external_post_id:
        logger.warning("comment_without_post_id", platform=platform)
        return
    draft = mapper(payload)

    if not draft.get("external_id"):
        logger.warning("comment_missing_external_id", platform=platform, post_id=external_post_id)
        return
    foreign = None

    if platform != "facebook":
        foreign = foreign_language_reason(draft.get("message"), draft.get("comment_language"))

    if foreign:
        logger.info("comment_dropped_foreign_language", platform=platform, post_id=external_post_id, rule=foreign)
        await bump_comment_dropped(platform, "non_vietnamese")

        return
    post = await post_repo.get_post_by_external_id(platform, external_post_id)

    if post is None:
        # Bài chứa comment này chưa có trong D1 - có thể đang trên đường về ở raw_posts, hoặc sẽ không bao giờ có (ví dụ bị
        # content_too_short bỏ qua, xem persist_post). D1 KHÔNG có khoá ngoại post_id nên không có gì chặn comment mồ côi ở tầng
        # schema; persist_comment tự chặn bằng INSERT có điều kiện EXISTS. Ở đây chờ có giới hạn rồi chuyển sang dead letter.
        raise CommentParentNotReady(platform, str(external_post_id))
    # Ở đây sentiment vẫn là NULL - sentiment_sweep.py phân loại comment mới theo lô qua
    # AI trong vòng một hai phút.
    try:
        ok = await comment_repo.persist_comment(post_id=post["id"], platform=platform, draft=draft, sentiment=None)
    except CommentParentMissing as exc:
        # Bài cha biến mất giữa lúc tra và lúc chèn (vừa bị dọn) - đi chung đường chờ/dead letter với bài cha chưa về.
        raise CommentParentNotReady(platform, str(external_post_id)) from exc

    if not ok:
        raise IngestWriteFailed(f"persist_comment {platform}:{external_post_id}")
    logger.info("comment_persisted", platform=platform, post_id=external_post_id)


class _OffsetTracker:
    """Chỉ commit một offset khi mọi message tới và bao gồm nó đã thực sự xử lý xong -
    không theo bộ hẹn giờ mặc định của aiokafka, vốn commit dựa trên việc vòng
    `async for` đã duyệt tới đâu, bất kể task chạy song song cho message đó đã xong hay
    chưa. Không có cái này, một message được giao cho task còn đang chạy dở (ví dụ đang
    kẹt trong retry/backoff của AI) có thể bị bộ hẹn giờ commit offset trước khi task
    xong; crash trong khoảng đó là mất message vĩnh viễn, vì Kafka không giao lại một
    offset đã commit qua rồi. Message trong một partition được giao theo đúng thứ tự
    aiokafka trả ra, nên một hàng đợi offset đã giao theo từng partition cộng một tập các
    offset đã xong là đủ để tìm offset đã xong *liên tục* cao nhất - offset duy nhất an
    toàn để commit."""

    def __init__(self) -> None:
        """Khởi tạo `_OffsetTracker`."""
        self._dispatched: dict[TopicPartition, deque[int]] = defaultdict(deque)
        self._finished: dict[TopicPartition, set[int]] = defaultdict(set)

    def dispatched(self, tp: TopicPartition, offset: int) -> None:
        self._dispatched[tp].append(offset)

    def finished(self, tp: TopicPartition, offset: int) -> dict[TopicPartition, int]:
        """Đánh dấu một offset đã xong và trả về các mục {partition: next_offset} vừa trở nên an
        toàn để commit nhờ đó."""
        self._finished[tp].add(offset)
        queue = self._dispatched[tp]
        done = self._finished[tp]
        advanced = None

        while queue and queue[0] in done:
            done.discard(queue[0])
            advanced = queue.popleft()

        if advanced is None:
            return {}

        return {tp: advanced + 1}


def _retry_delays(exc: Exception) -> tuple[float, ...]:
    if isinstance(exc, CommentParentNotReady):
        return () if _missing_parents.get(exc.parent, 0.0) > time.monotonic() else _PARENT_RETRY_DELAYS

    if isinstance(exc, IngestTimeout):
        return _TIMEOUT_RETRY_DELAYS

    if isinstance(exc, (D1Unavailable, IngestWriteFailed, RedisError, KafkaError)):
        return _INFRA_RETRY_DELAYS

    return _UNEXPECTED_RETRY_DELAYS


def _failure_reason(exc: Exception) -> str:
    if isinstance(exc, CommentParentNotReady):
        return "comment_parent_missing"

    if isinstance(exc, IngestTimeout):
        return "ingest_timeout"

    if isinstance(exc, (D1Unavailable, IngestWriteFailed)):
        return "d1_write_failed"

    return "handler_error"


async def _dead_letter(message: Any, exc: Exception, attempts: int) -> None:
    """Chuyển message sang ingest_dead_letters. Chỉ trả về khi broker đã xác nhận: Kafka cũng hỏng thì giữ message ở đây và
    thử tiếp - offset của nó (và mọi offset sau nó) chưa commit, nên restart cũng không mất."""
    reason = _failure_reason(exc)
    payload = message.value if isinstance(message.value, dict) else {}
    platform = payload.get("platform") or ""
    post_id = payload.get("post_id") or payload.get("video_id")
    record = {
        "topic": message.topic,
        "partition": message.partition,
        "offset": message.offset,
        "reason": reason,
        "error": str(exc)[:500],
        "error_type": type(exc).__name__,
        "attempts": attempts,
        "dead_lettered_at": datetime.now(UTC).isoformat(),
        "payload": message.value,
    }
    key = f"{message.topic}:{message.partition}:{message.offset}"

    while not await publish_dead_letter(key, record):
        logger.error("ingest_dead_letter_blocked", key=key, retry_seconds=_DEAD_LETTER_RETRY_SECONDS)
        await asyncio.sleep(_DEAD_LETTER_RETRY_SECONDS)
    logger.error("ingest_message_dead_lettered", key=key, reason=reason, attempts=attempts, error=exc)

    if isinstance(exc, CommentParentNotReady):
        if len(_missing_parents) > 5000:
            _missing_parents.clear()
        _missing_parents[exc.parent] = time.monotonic() + _MISSING_PARENT_MEMO_SECONDS
    # Đã an toàn trong dead letter: lỗi của phần báo cáo bên dưới không được làm message đi lại từ đầu.
    try:
        await _note_drop(platform, "dead_letter", post_id=post_id, reason=reason)

        if message.topic == RAW_POSTS_TOPIC:
            await _drop(platform=platform, post_id=post_id, reason=reason, keyword_id=payload.get("keyword_id"))
    except Exception as report_exc:  # noqa: BLE001
        logger.warning("ingest_dead_letter_report_failed", key=key, error=report_exc)


async def _dispatch_message(message: Any) -> None:
    """Gọi handler theo topic của message."""
    if message.topic == RAW_POSTS_TOPIC:
        await handle_post(message.value)
    elif message.topic == RAW_COMMENTS_TOPIC:
        await handle_comment(message.value)


async def _handle_with_retries(message: Any, semaphore: asyncio.Semaphore) -> None:
    """Chạy handler tới khi message có kết cục: xử lý xong (giữ hoặc cố ý loại) hoặc đã nằm trong dead letter. d1_strict: lỗi
    D1 tạm thời raise thay vì trả None, nên không bị nhầm thành "không có từ khoá/bài cha" rồi loại luôn."""
    attempt = 0

    while True:
        try:
            async with semaphore:
                with d1_strict():
                    try:
                        await asyncio.wait_for(_dispatch_message(message), timeout=INGEST_MESSAGE_TIMEOUT_SECONDS)
                    except TimeoutError as timeout_exc:
                        logger.warning(
                            "ingest_message_timeout",
                            topic=message.topic,
                            offset=message.offset,
                            timeout_seconds=INGEST_MESSAGE_TIMEOUT_SECONDS,
                        )
                        raise IngestTimeout(
                            f"ingest_message_timeout_after_{INGEST_MESSAGE_TIMEOUT_SECONDS}s"
                        ) from timeout_exc
            return
        except Exception as exc:  # noqa: BLE001 - mọi lỗi xử lý một message đều đi qua _retry_delays để thử lại hoặc chuyển hàng lỗi
            delays = _retry_delays(exc)
            if attempt >= len(delays):
                await _dead_letter(message, exc, attempt + 1)
                return
            logger.warning(
                "ingest_message_retrying",
                topic=message.topic,
                offset=message.offset,
                attempt=attempt + 1,
                delay_seconds=delays[attempt],
                error_type=type(exc).__name__,
                error=exc,
            )
            await asyncio.sleep(delays[attempt])
            attempt += 1


async def _process_message(
    message: Any, semaphore: asyncio.Semaphore, tracker: _OffsetTracker, consumer: AIOKafkaConsumer
) -> None:
    tp = TopicPartition(message.topic, message.partition)
    # Bị huỷ giữa chừng (tắt tiến trình) thì CancelledError đi thẳng qua đây, offset không được đánh dấu xong và message được
    # giao lại lần chạy sau. persist_post/persist_comment là upsert nên chạy lại vô hại.
    await _handle_with_retries(message, semaphore)
    to_commit = tracker.finished(tp, message.offset)

    if to_commit:
        try:
            await consumer.commit(to_commit)
        except KafkaError as exc:
            logger.error("kafka_commit_failed", error=exc)


async def _seed_offsets_from_legacy_group(consumer: AIOKafkaConsumer, topic: str, group_id: str) -> None:
    """Migrate một lần cho việc tách group mô tả trong docstring module: với mỗi partition
    mà consumer (mới) này vừa được giao, nếu group mới chưa có offset đã commit nhưng
    group cinemark-api.ingest đã nghỉ hưu thì có, seek tới đó và commit - để sau khi tách
    thì tiếp tục từ chỗ consumer dùng chung cũ dừng lại thay vì phát lại cả topic.
    Partition mà group cũ cũng không có offset (cluster mới, hoặc consumer cũ chưa bao
    giờ tới đó) thì để nguyên và rơi về auto_offset_reset như bình thường."""
    assignment = consumer.assignment()

    if not assignment:
        return
    unseeded = [tp for tp in assignment if await consumer.committed(tp) is None]

    if not unseeded:
        return

    legacy = AIOKafkaConsumer(bootstrap_servers=settings.kafka_bootstrap_servers, group_id=_LEGACY_CONSUMER_GROUP)
    await legacy.start()

    try:
        seeded: dict[TopicPartition, int] = {}

        for tp in unseeded:
            offset = await legacy.committed(tp)
            if offset is not None:
                consumer.seek(tp, offset)
                seeded[tp] = offset
    finally:
        await legacy.stop()

    if seeded:
        await consumer.commit(seeded)
        logger.info(
            "ingest_consumer_offsets_migrated",
            topic=topic,
            group=group_id,
            partitions={f"{tp.topic}-{tp.partition}": offset for tp, offset in seeded.items()},
        )


async def _run_topic_consumer(topic: str, group_id: str, concurrency: int) -> None:
    """Một vòng lặp consumer độc lập cho một topic (bài hoặc comment) - raw_posts và
    raw_comments từng dùng chung một consumer group và một ngân sách chạy song song, nên
    một đợt dồn comment (một bài có thể có hàng trăm) xếp hàng sau đúng các chỗ semaphore
    mà bài cần, và ngược lại. Consumer group riêng cũng có nghĩa là lag của từng topic
    được thấy độc lập qua kafka-consumer-groups.sh, thay vì một con số trộn chung không
    nói được topic nào thực sự đang chậm."""
    consumer = AIOKafkaConsumer(
        topic,
        bootstrap_servers=settings.kafka_bootstrap_servers,
        group_id=group_id,
        value_deserializer=orjson.loads,
        # Group không có offset đã commit dùng được thì bắt đầu ở CUỐI, không phải đầu: ngày
        # 2026-09-29 một lần khôi phục Kafka làm cả hai group mất vị trí và "earliest" đã xếp
        # lại khoảng 264 nghìn message đã ingest để chạy qua AI và D1. Bỏ qua là kiểu lỗi rẻ
        # hơn - nếu cần phát lại gì, tự đặt lại offset của group bằng tay (hoặc đọc từ lake).
        auto_offset_reset="latest",
        # Commit thủ công theo từng message (xem _OffsetTracker) thay vì auto-commit theo bộ
        # hẹn giờ mặc định, vốn không gắn với việc task song song của message đó đã thực sự xong
        # hay chưa.
        enable_auto_commit=False,
        # Vòng đọc có thể đứng chờ `pending` hết chỗ suốt một lịch thử lại (vài lần 5 phút + backoff của d1_query). Mặc định
        # 5 phút là broker đẩy consumer khỏi group đúng lúc D1 đang lỗi.
        max_poll_interval_ms=1_800_000,
    )

    try:
        await consumer.start()
    except KafkaError as exc:
        logger.error("kafka_connection_error", topic=topic, error=exc)
        return

    try:
        await _seed_offsets_from_legacy_group(consumer, topic, group_id)
    except KafkaError as exc:
        logger.error("kafka_connection_error", topic=topic, error=exc)
        await consumer.stop()
        return

    logger.info("ingest_consumer_started", topic=topic, group=group_id, message_concurrency=concurrency)
    message_semaphore = asyncio.Semaphore(concurrency)
    tracker = _OffsetTracker()
    pending: set[asyncio.Task[None]] = set()

    try:
        async for message in consumer:
            tracker.dispatched(TopicPartition(message.topic, message.partition), message.offset)
            task = asyncio.create_task(_process_message(message, message_semaphore, tracker, consumer))
            pending.add(task)
            task.add_done_callback(pending.discard)
            # Trần cao hơn khá nhiều so với mức song song (không bằng nó) - semaphore vốn đã giới
            # hạn số task chạy *cùng lúc*; cái này chỉ ngăn bản thân `pending` phình ra không giới
            # hạn nếu vòng đọc Kafka đưa vào nhanh hơn tốc độ task xong.
            if len(pending) >= concurrency * 4:
                await asyncio.wait(pending, return_when=asyncio.FIRST_COMPLETED)
    except KafkaError as exc:
        logger.error("kafka_connection_error", topic=topic, error=exc)
    finally:
        # Không chờ các message đang trong khoảng nghỉ thử lại (có thể vài phút): chưa commit nên được giao lại lần chạy sau.
        for task in pending:
            task.cancel()

        if pending:
            await asyncio.wait(pending)
        await consumer.stop()
        logger.info("ingest_consumer_stopped", topic=topic)


async def run() -> None:
    """Chạy song song vòng lặp consumer của cả hai topic, cộng lượt quét cảm xúc comment,
    trong cùng một tiến trình này. Cùng kiểu "huỷ cái còn sống rồi raise lại" như run()
    trong crawl_request_consumer.py của spider-hub (xem docstring module đó để biết đầy
    đủ lý do) - nếu một vòng lặp thoát bất ngờ, vòng còn lại bị huỷ và tiến trình thoát
    với mã khác 0 để Restart=on-failure của systemd khởi động lại cả hai, thay vì để
    việc ingest của một topic âm thầm dừng mãi trong khi tiến trình trông vẫn "đang
    chạy"."""
    # Trước các vòng lặp: các quyết định publish lúc nó đang sập sẽ bị bỏ qua âm thầm.
    await start_kafka_producer()

    try:
        await _run_loops()
    finally:
        await stop_kafka_producer()


async def _run_loops() -> None:
    """Chạy `loops`."""
    loops = {
        asyncio.create_task(
            _run_topic_consumer(RAW_POSTS_TOPIC, CONSUMER_GROUP_POSTS, _POST_MESSAGE_CONCURRENCY), name="posts"
        ),
        asyncio.create_task(
            _run_topic_consumer(RAW_COMMENTS_TOPIC, CONSUMER_GROUP_COMMENTS, _COMMENT_MESSAGE_CONCURRENCY),
            name="comments",
        ),
        asyncio.create_task(sweep_forever(), name="sentiment_sweep"),
    }

    try:
        done, pending = await asyncio.wait(loops, return_when=asyncio.FIRST_COMPLETED)
    except asyncio.CancelledError, KeyboardInterrupt:
        for task in loops:
            task.cancel()
        await asyncio.gather(*loops, return_exceptions=True)
        logger.info("ingest_consumer_all_stopped")
        return

    for task in pending:
        task.cancel()

    if pending:
        await asyncio.gather(*pending, return_exceptions=True)

    finished = next(iter(done))
    exc = finished.exception()

    if exc is not None:
        logger.error("ingest_consumer_loop_crashed", loop=finished.get_name(), error=exc)
        raise exc
    logger.error("ingest_consumer_loop_exited_unexpectedly", loop=finished.get_name())


if __name__ == "__main__":
    # Trang Nhật ký của dashboard đọc file này (GET /logs/ingest).
    enable_file_logging(settings.ingest_consumer_log_path)
    asyncio.run(run())

"""Mọi thứ đọc/ghi bảng `comments` của D1 - xem docstring module của
app/repositories/d1/posts/posts.py để biết vì sao bảng này được tách riêng."""

from __future__ import annotations

import json
import uuid
from datetime import UTC, datetime
from typing import Any

from sqlalchemy import and_, exists, func, insert, literal, literal_column, or_, select, update

from app.clients.databases.d1 import _configured
from app.domain.platforms import CommentDraft
from app.repositories.d1.sql import d1_exec
from app.repositories.d1.tables import comments, keywords, movies, posts


class CommentParentMissing(Exception):
    """Bài cha của bình luận không còn trong D1 lúc chèn - chỗ gọi quyết định chờ thử lại hay bỏ."""

    def __init__(self, post_id: str) -> None:
        """Khởi tạo `CommentParentMissing`.

        Args:
            post_id: Id bài cha không tìm thấy.
        """
        super().__init__(f"parent post missing: {post_id}")
        self.post_id = post_id


# Quá số dòng này thì list_comments không trả thêm - đây là danh sách để admin xem
# lại, không phải feed phân trang như list_posts; một bài hiếm khi có quá vài trăm
# comment, đây chỉ là trần an toàn chống một response phình to mất kiểm soát.
MAX_COMMENTS_PER_POST = 500

# Khoá raw_json của comment còn được đọc: tệp đính kèm hiện trên dashboard. Bản đầy đủ nằm ở tầng bronze trên R2 (lake_writer).
COMMENT_RAW_KEEP = ("sticker_url", "gif", "image", "video")


def trim_comment_raw(raw: Any) -> dict[str, Any] | None:
    if not isinstance(raw, dict):
        return None

    return {key: raw[key] for key in COMMENT_RAW_KEEP if raw.get(key)} or None


# Comment + comment cha (reply) + bài + phim + từ khoá, cho các danh sách trên dashboard.
_C, _PARENT = comments.alias("c"), comments.alias("parent")
_P, _M, _K = posts.alias("p"), movies.alias("m"), keywords.alias("k")
# Ghép bình luận cha theo (platform, external_id) - có unique index comments_platform_external_id_unique. Trước 14/11/2026
# ghép theo (post_id, external_id), cặp cột không có index: mỗi dòng dò toàn bộ bình luận của bài (bài TikTok vài nghìn
# bình luận), một trang danh sách mất tới 35 giây và chặn D1. external_id là duy nhất trong một nền tảng nên kết quả như cũ.
_WITH_PARENT = _C.outerjoin(
    _PARENT,
    and_(
        _PARENT.c.platform == _C.c.platform,
        _PARENT.c.external_id == _C.c.parent_external_id,
        _PARENT.c.post_id == _C.c.post_id,
    ),
)
_COMMENT_FIELDS = [
    "id",
    "post_id",
    "platform",
    "external_id",
    "message",
    "author_name",
    "author_id",
    "author_url",
    "author_profile_picture",
    "reactions_count",
    "replies_count",
    "posted_at",
    "scraped_at",
    "parent_external_id",
]
_COMMENT_COLUMNS = (
    *(_C.c[name] for name in _COMMENT_FIELDS),
    _PARENT.c.message.label("parent_message"),
    _PARENT.c.author_name.label("parent_author_name"),
)
_FEED_FROM = (
    _WITH_PARENT.outerjoin(_P, _P.c.id == _C.c.post_id)
    .outerjoin(_M, _M.c.id == _P.c.movie_id)
    .outerjoin(_K, _K.c.id == _P.c.keyword_id)
)
_FEED_COLUMNS = (
    *_COMMENT_COLUMNS,
    _C.c.sentiment,
    _P.c.content.label("post_content"),
    _P.c.url.label("post_url"),
    _P.c.author.label("post_author"),
    _M.c.title.label("movie_title"),
    _K.c.keyword,
)


def _feed_filters(platform: str | None, movie_id: str | None, keyword_id: str | None, sentiment: str | None) -> list:
    """Bộ lọc không bắt buộc, cộng dồn, của list_all_comments / list_all_comments_cursor."""
    filters = []

    if platform:
        filters.append(_C.c.platform == platform)

    if movie_id:
        filters.append(_P.c.movie_id == movie_id)

    if keyword_id:
        filters.append(_P.c.keyword_id == keyword_id)

    if sentiment:
        filters.append(_C.c.sentiment == sentiment)

    return filters


class CommentRepository:
    """Giữ mọi query trên `comments`. Một instance cho cả tiến trình (`comment_repo` bên
    dưới), cùng dạng với PostRepository."""

    async def list_comments(self, post_id: str) -> list[dict[str, Any]]:
        """Mọi comment đã lưu của một bài (id D1, xem PostRepository.get_post ở trên), mới
        nhất trước - phục vụ GET /stats/posts/{post_id}/comments.

        Args:
            post_id: Mã định danh bài viết.
        """
        rows = await d1_exec(
            select(*_COMMENT_COLUMNS)
            .select_from(_WITH_PARENT)
            .where(_C.c.post_id == post_id)
            .order_by(_C.c.scraped_at.desc())
            .limit(MAX_COMMENTS_PER_POST)
        )
        rows = rows or []

        return rows

    async def list_all_comments(
        self,
        *,
        platform: str | None = None,
        movie_id: str | None = None,
        keyword_id: str | None = None,
        sentiment: str | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> tuple[list[dict[str, Any]], int]:
        """Feed comment phân trang trên mọi bài (thu thập gần nhất trước), join với bài cha để
        hiển thị - phục vụ tab xem lại "Comments" riêng, cùng dạng với
        PostRepository.list_posts ở trên. Mọi bộ lọc đều không bắt buộc và cộng dồn."""
        filters = _feed_filters(platform, movie_id, keyword_id, sentiment)
        rows = await d1_exec(
            select(*_FEED_COLUMNS)
            .select_from(_FEED_FROM)
            .where(*filters)
            .order_by(_C.c.scraped_at.desc())
            .limit(limit)
            .offset(offset),
            timeout=20.0 if sentiment else 10.0,
        )
        items = rows or []

        if sentiment and not movie_id and not keyword_id:
            n = len(items)
            total = offset + n + (limit if n == limit else 0)
        else:
            count_rows = await d1_exec(
                select(func.count().label("total"))
                .select_from(_C.outerjoin(_P, _P.c.id == _C.c.post_id))
                .where(*filters)
            )
            total = (count_rows[0]["total"] if count_rows else 0) or 0

        return items, total

    async def list_all_comments_cursor(
        self,
        *,
        platform: str | None = None,
        movie_id: str | None = None,
        keyword_id: str | None = None,
        sentiment: str | None = None,
        cursor: str | None = None,
        limit: int = 50,
    ) -> tuple[list[dict[str, Any]], str | None]:
        """Bản phân trang keyset tương đương list_all_comments - xem list_posts_cursor trong
        posts.py để biết đầy đủ lý do (đã xác nhận thực tế cùng kiểu chậm OFFSET+JOIN trên
        các join parent/post/movie/keyword của bảng này). `cursor` là chuỗi
        "<scraped_at>|<id>" không cần hiểu bên trong của dòng cuối trang trước; None là bắt
        đầu từ đầu. Không có tổng số - xem comment trong list_posts_cursor về việc đó là chủ
        đích, không phải thiếu sót."""
        filters = _feed_filters(platform, movie_id, keyword_id, sentiment)

        if cursor:
            cursor_scraped_at, _, cursor_id = cursor.partition("|")
            filters.append(
                or_(
                    _C.c.scraped_at < cursor_scraped_at,
                    and_(_C.c.scraped_at == cursor_scraped_at, _C.c.id < cursor_id),
                )
            )
        rows = await d1_exec(
            select(*_FEED_COLUMNS)
            .select_from(_FEED_FROM)
            .where(*filters)
            .order_by(_C.c.scraped_at.desc(), _C.c.id.desc())
            .limit(limit),
            timeout=20.0 if sentiment else 10.0,
        )
        items = rows or []
        next_cursor = f"{items[-1]['scraped_at']}|{items[-1]['id']}" if len(items) == limit else None

        return items, next_cursor

    async def persist_comment(
        self, *, post_id: str, platform: str, draft: CommentDraft, sentiment: str | None = None
    ) -> bool:
        """Upsert một comment đã crawl theo (platform, external_id) - cùng dạng với
        PostRepository.persist_post nhưng đơn giản hơn (comment không có lịch sử snapshot
        tương tác riêng, chỉ có số reaction/reply hiện tại).

        `sentiment` là nhãn do AI phân loại ("positive"/"negative"/"neutral") từ
        app.ai.tasks.comments.sentiment.classify_comments() (AI), đã được chỗ gọi xác định trước
        khi gọi hàm này - None nghĩa là hoặc chưa phân loại (message quá ngắn) hoặc lời gọi
        AI thất bại, và chỉ để cột là NULL thay vì chặn việc upsert.

        Không lưu link ảnh đại diện người bình luận (26/11/2026): cột author_profile_picture tốn ~0,6 GB trên D1 và
        báo cáo không dùng; cột giữ lại (luôn NULL) để API đọc không đổi."""

        if not _configured():
            return False

        external_id = draft.get("external_id")

        if not external_id:
            return False

        scraped_at = datetime.now(tz=UTC).isoformat()
        kept_raw = trim_comment_raw(draft.get("raw"))
        raw_json = json.dumps(kept_raw) if kept_raw else None
        sentiment_classified_at = scraped_at if sentiment is not None else None

        fields = {
            "message": draft.get("message"),
            "author_name": draft.get("author_name"),
            "author_id": draft.get("author_id"),
            "author_url": draft.get("author_url"),
            "reactions_count": draft.get("reactions_count") or 0,
            "replies_count": draft.get("replies_count") or 0,
            "posted_at": draft.get("posted_at"),
            "scraped_at": scraped_at,
            "raw_json": raw_json,
        }
        existing_rows = await d1_exec(
            select(comments.c.id).where(comments.c.platform == platform, comments.c.external_id == external_id)
        )

        if existing_rows:
            # Giữ giá trị đã có khi lần quét này không mang theo (COALESCE).
            written = await d1_exec(
                update(comments)
                .where(comments.c.id == existing_rows[0]["id"])
                .values(
                    **fields,
                    parent_external_id=func.coalesce(draft.get("parent_external_id"), comments.c.parent_external_id),
                    sentiment=func.coalesce(sentiment, comments.c.sentiment),
                    sentiment_classified_at=func.coalesce(sentiment_classified_at, comments.c.sentiment_classified_at),
                )
            )
        else:
            # INSERT ... SELECT ... WHERE EXISTS: chỉ chèn khi bài cha còn trong cùng câu lệnh (D1 không có khoá ngoại, trước đây
            # bài bị xoá giữa chừng để lại bình luận mồ côi). RETURNING cho biết có chèn được hay không.
            insert_values = {
                "id": f"comment_{uuid.uuid4()}",
                "post_id": post_id,
                "platform": platform,
                "external_id": external_id,
                "parent_external_id": draft.get("parent_external_id"),
                "first_seen_at": scraped_at,  # chỉ ghi lúc INSERT, các UPDATE không đụng tới
                "sentiment": sentiment,
                "sentiment_classified_at": sentiment_classified_at,
                **fields,
            }
            parent_exists = exists(select(literal_column("1")).select_from(posts).where(posts.c.id == post_id))
            written = await d1_exec(
                insert(comments)
                .from_select(
                    list(insert_values.keys()),
                    select(*[literal(value) for value in insert_values.values()]).where(parent_exists),
                )
                .returning(comments.c.id)
            )

            if written is not None and not written:
                raise CommentParentMissing(post_id)

        if written is None:
            return False
        parent = await d1_exec(select(posts.c.keyword_id).where(posts.c.id == post_id))
        from app.repositories.stats.summary import record_comment

        await record_comment(
            platform=platform,
            keyword_id=parent[0].get("keyword_id") if parent else None,
            scraped_at=scraped_at,
            is_new=not existing_rows,
        )

        return True


comment_repo = CommentRepository()

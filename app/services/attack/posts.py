"""Bài đăng công kích phim: bài tiêu cực (posts.sentiment = 'negative' hoặc có nhãn khía cạnh chê) của phim trong khung đang xét,
xếp theo tương tác. Tên trang giữ nguyên (không che) vì bài đăng công khai. Lưu vào attack_signals.signals_json dưới dấu hiệu
key = "posts" (KHÔNG phải dấu hiệu: không vào verdict, Worker tách riêng ra AttackCheck.posts)."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from typing import Any

from sqlalchemy import func, or_, select

from app.core.jsonutil import loads_or_none
from app.repositories.d1.posts.post_filters import MIN_CONTENT_LENGTH, engagement_score, relevant_post
from app.repositories.d1.posts.post_raw import _is_preview_image_url
from app.repositories.d1.sql import d1_exec, json_values
from app.repositories.d1.tables import comments as comments_table
from app.repositories.d1.tables import posts as posts_table

POSTS_KEY = "posts"
MAX_POSTS = 20
MAX_IMAGES = 2
TEXT_LIMIT = 240  # lưu gọn vì mỗi giờ một dòng attack_signals (D1 gần đầy)
# Nhãn khía cạnh chê có dạng "dien_vien:-" (xem report_data._aspect_tags): LIKE '%:-"%' khớp phần cuối của một thẻ.
NEGATIVE_ASPECT_LIKE = '%:-"%'


def post_image_urls(media_json: str | None, raw_cover: str | None, limit: int = MAX_IMAGES) -> list[str]:
    """Tối đa `limit` URL ảnh khác nhau của bài: ảnh gốc (bài ảnh) trước, rồi ảnh bìa / thumbnail. Video chỉ lấy ảnh bìa."""
    media = loads_or_none(media_json, source="attack_posts.media")

    if not isinstance(media, dict):
        media = {}
    media_type = str(media.get("media_type") or "").lower()
    is_photo = "photo" in media_type or "image" in media_type
    is_video = "video" in media_type or "short" in media_type
    candidates = [
        media.get("media_url") if is_photo else None,
        media.get("image_url"),
        media.get("cover_url"),
        raw_cover,
        media.get("thumbnail_url"),
        media.get("media_url") if not is_photo and not is_video else None,
    ]
    out: list[str] = []

    for url in candidates:
        if _is_preview_image_url(url) and url not in out:
            out.append(url)

    return out[:limit]


def post_evidence(row: dict[str, Any]) -> dict[str, Any]:
    """Một dòng bài đăng -> dict cùng hình với bằng chứng bình luận (comment_id = id bài) kèm kind='post', replies, shares.

    Args:
        row: Một bản ghi nguồn.
    """

    return {
        "comment_id": row["id"],
        "kind": "post",
        "author": row.get("author") or "",
        "platform": row.get("platform"),
        "post_url": row.get("url"),
        "posted_at": row.get("posted_at"),
        "text": (row.get("content") or "")[:TEXT_LIMIT],
        "likes": int(row.get("like_count") or 0),
        "replies": int(row.get("reply_count") or 0),
        "shares": int(row.get("repost_count") or 0) + int(row.get("reshare_count") or 0),
        "attachments": post_image_urls(row.get("media_json"), row.get("raw_cover_url")),
    }


def posts_signal_dict(posts: list[dict[str, Any]]) -> dict[str, Any]:
    """Dạng ghi vào signals_json: không bao giờ fired/strong để mọi nơi đọc danh sách dấu hiệu cũ (verdict, FE bản cũ) bỏ qua."""

    return {
        "key": POSTS_KEY,
        "fired": False,
        "strong": False,
        "score": float(len(posts)),
        "window": None,
        "evidence": posts,
        "detail": {},
    }


async def load_attack_posts(
    movie_id: str, now: datetime, hours: int = 48, limit: int = MAX_POSTS
) -> list[dict[str, Any]]:
    """Bài tiêu cực của phim đăng trong `hours` giờ trước `now`, xếp theo điểm tương tác giảm dần (tối đa `limit`)."""
    p = posts_table.alias("p")
    since = (now - timedelta(hours=hours)).astimezone(UTC).isoformat(timespec="seconds")
    until = now.astimezone(UTC).isoformat(timespec="seconds")
    at = func.coalesce(p.c.posted_at, p.c.scraped_at)
    stmt = (
        select(
            p.c.id,
            p.c.platform,
            p.c.url,
            p.c.author,
            func.substr(p.c.content, 1, 600).label("content"),
            p.c.like_count,
            p.c.reply_count,
            p.c.repost_count,
            p.c.reshare_count,
            p.c.posted_at,
            p.c.media_json,
            func.json_extract(p.c.raw_json, "$.cover_url").label("raw_cover_url"),
        )
        .where(
            p.c.movie_id == movie_id,
            relevant_post(p),
            func.coalesce(p.c.trend_post, 0) == 0,
            at >= since,
            at < until,
            func.length(func.trim(func.coalesce(p.c.content, ""))) >= MIN_CONTENT_LENGTH,
            or_(p.c.sentiment == "negative", p.c.aspects.like(NEGATIVE_ASPECT_LIKE)),
        )
        .order_by(engagement_score(p).desc())
        .limit(limit)
    )
    rows = await d1_exec(stmt, timeout=60.0)

    return [post_evidence(r) for r in rows or []]


def _evidence_lists(signals: list[dict[str, Any]]) -> list[list[dict[str, Any]]]:
    """Mọi danh sách bằng chứng bình luận trong kết quả: evidence của dấu hiệu và mẫu của nhóm khẳng định (claims)."""
    out = []

    for signal in signals:
        if signal.get("key") == POSTS_KEY:
            continue
        out.append(signal.get("evidence") or [])

        for claim in (signal.get("detail") or {}).get("claims") or []:
            out.append(claim.get("samples") or [])

    return out


async def attach_comment_images(signals: list[dict[str, Any]]) -> None:
    """Gắn `attachments` (tối đa 1 ảnh: sticker / gif / ảnh trong raw_json) vào bằng chứng bình luận, sửa tại chỗ. Một câu truy vấn
    theo id (vài chục dòng); lỗi D1 thì bỏ qua ảnh, không chặn lượt tính."""
    lists = _evidence_lists(signals)
    ids = sorted({item["comment_id"] for items in lists for item in items if item.get("comment_id")})

    if not ids:
        return
    c = comments_table
    rows = await d1_exec(
        select(
            c.c.id,
            func.coalesce(
                func.json_extract(c.c.raw_json, "$.sticker_url"),
                func.json_extract(c.c.raw_json, "$.gif"),
                func.json_extract(c.c.raw_json, "$.image"),
            ).label("url"),
        ).where(c.c.id.in_(json_values(ids))),
        timeout=30.0,
        quiet=True,
    )
    by_id = {r["id"]: r["url"] for r in rows or [] if isinstance(r.get("url"), str) and r["url"].startswith("http")}

    for items in lists:
        for item in items:
            url = by_id.get(item.get("comment_id"))
            if url:
                item["attachments"] = [url]

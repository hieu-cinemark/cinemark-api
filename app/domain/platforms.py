"""Danh sách đăng ký các nền tảng mạng xã hội mà service này biết cách kích hoạt crawl
và ingest bài - cùng kiểu registry với SPIDER_BY_PLATFORM (crawl_request_consumer.py)
của spider-hub và scrapers/registry.ts của cinemark-scraper, được giữ đồng bộ theo
quy ước chứ không qua code dùng chung nào giữa ba service.

Thêm một nền tảng mới ở đây nghĩa là:
1. Thêm mapper của nó bên dưới (payload Kafka thô -> PostDraft).
2. Bảo đảm crawl_request_consumer.py của spider-hub có mục SPIDER_BY_PLATFORM tương
   ứng, nếu không các lượt crawl được kích hoạt cho nó sẽ âm thầm biến mất (xem
   docstring get_keyword trong app/repositories/d1/movies/keywords.py).
3. Thêm router của nó (app/api/routes/<platform>.py, cùng dạng với facebook.py) và
   đăng ký trong app/main.py.
Không chỗ nào khác trong service này - app/repositories/d1/posts/posts.py,
app/workers/ingest_consumer, app/api/routes/platform_scraper.py - cần sửa."""

from __future__ import annotations

from collections.abc import Callable
from datetime import UTC, datetime
from typing import Any

# Dạng chuẩn hoá mà mọi mapper nền tảng bên dưới phải sinh ra - cùng các trường với
# kiểu PostDraft của cinemark-scraper (src/scrapers/types.ts), để persist_post() trong
# app/repositories/d1/posts/posts.py không phải tự biết trường riêng của nền tảng nào. `media`/`raw` ở
# đây là dict, chỉ mã hoá JSON lúc ghi vào D1.
PostDraft = dict[str, Any]


def _quoted_media(payload: dict[str, Any]) -> dict[str, Any] | None:
    quoted = payload.get("quoted")

    if not isinstance(quoted, dict):
        return None
    out = {key: quoted.get(key) for key in ("author", "content", "url", "media_url") if quoted.get(key)}

    return out or None


def _tracked_count(payload: dict[str, Any], key: str) -> int | None:
    """Số tương tác của bài. Bài booking đọc không đăng nhập (source=tracked) thiếu số (reel Facebook không có share, trang ảnh
    không có số của bài, ...) thì trả None để persist_post giữ số đã có; nguồn khác thiếu số tính là 0."""

    if payload.get("source") == "tracked" and payload.get(key) is None:
        return None

    return payload.get(key) or 0


def _map_facebook_post(payload: dict[str, Any]) -> PostDraft:
    """Tên trường FacebookPostItem của spider-hub -> PostDraft. Cùng cách ánh xạ mà scraper
    facebook.ts của cinemark-scraper dùng (reactions = likes, comments = replies, shares
    = reposts) - Facebook không có khái niệm quote/reshare riêng như Threads, nên các số
    đó giữ 0.

    Args:
        payload: Dữ liệu được chuyển cho thao tác.
    """
    timestamp = payload.get("timestamp")

    return {
        "external_id": payload.get("post_id"),
        "url": payload.get("url"),
        "author": payload.get("author_name"),
        "content": payload.get("message"),
        "media": {
            "media_type": payload.get("media_type"),
            "media_url": payload.get("media_url"),
            "cover_url": payload.get("cover_url"),
            "duration_seconds": payload.get("duration_seconds"),
            **({"quoted": quoted} if (quoted := _quoted_media(payload)) else {}),
        },
        "like_count": _tracked_count(payload, "reactions_count"),
        "reply_count": _tracked_count(payload, "comments_count"),
        "repost_count": _tracked_count(payload, "shares_count"),
        "quote_count": 0,
        "reshare_count": 0,
        # Bài video có view_count từ Feedback.video_view_count (spider-hub extract_post, 12/11/2026); reel lấy từ tab
        # Reels của trang (message kind="metrics", xem handle_post). Bài không phải video gửi None -> 0, và persist_post
        # giữ số đã có khi lần crawl lại gửi 0.
        "view_count": payload.get("view_count") or 0,
        "posted_at": datetime.fromtimestamp(timestamp, tz=UTC).isoformat() if timestamp else None,
        "raw": payload,
    }


def _map_threads_post(payload: dict[str, Any]) -> PostDraft:
    """Tên trường ThreadsPostItem của spider-hub -> PostDraft. Khác Facebook, Threads có số
    repost/quote thật của riêng nó (không gộp thành một con số "shares"), nên ánh xạ thẳng
    thay vì mặc định 0.

    Args:
        payload: Dữ liệu được chuyển cho thao tác.
    """
    timestamp = payload.get("timestamp")

    return {
        "external_id": payload.get("post_id"),
        "url": payload.get("url"),
        "author": payload.get("author_username") or payload.get("author_name"),
        "content": payload.get("message"),
        "media": {
            "media_type": payload.get("media_type"),
            "media_url": payload.get("media_url"),
            "cover_url": payload.get("cover_url"),
            **({"quoted": quoted} if (quoted := _quoted_media(payload)) else {}),
        },
        "like_count": payload.get("like_count") or 0,
        "reply_count": payload.get("reply_count") or 0,
        "repost_count": payload.get("repost_count") or 0,
        "quote_count": payload.get("quote_count") or 0,
        "reshare_count": 0,
        "view_count": 0,
        "posted_at": datetime.fromtimestamp(timestamp, tz=UTC).isoformat() if timestamp else None,
        "raw": payload,
    }


def _map_tiktok_post(payload: dict[str, Any]) -> PostDraft:
    """Tên trường TikTokVideoItem của spider-hub -> PostDraft. Khác Facebook/Threads, TikTok
    có sẵn số lượt phát/xem thật (không gộp vào likes như "reactions" của Facebook), nên
    view_count ánh xạ vào đó thay vì mặc định 0. TikTok không có khái niệm repost/quote
    tách khỏi số share, nên repost_count lấy số share còn quote_count/reshare_count giữ
    0, cùng lý do như shares -> repost_count của _map_facebook_post.

    Args:
        payload: Dữ liệu được chuyển cho thao tác.
    """
    timestamp = payload.get("create_time")

    return {
        "external_id": payload.get("video_id"),
        "url": payload.get("url"),
        "author": payload.get("author_username") or payload.get("author_name"),
        "content": payload.get("desc"),
        "media": {
            "media_type": "video",
            "media_url": payload.get("play_url"),
            "cover_url": payload.get("cover_url"),
            "play_url": payload.get("play_url"),
            "duration_seconds": payload.get("duration"),
        },
        "like_count": _tracked_count(payload, "like_count"),
        "reply_count": _tracked_count(payload, "comment_count"),
        "repost_count": _tracked_count(payload, "share_count"),
        "quote_count": 0,
        "reshare_count": 0,
        "view_count": payload.get("play_count") or 0,
        "posted_at": datetime.fromtimestamp(timestamp, tz=UTC).isoformat() if timestamp else None,
        "raw": payload,
    }


def _map_youtube_post(payload: dict[str, Any]) -> PostDraft:
    """Video YouTube từ spider-hub (consumer/jobs/youtube.py, 13/11/2026) -> PostDraft. Nội dung = tiêu đề + mô tả (bộ lọc
    liên quan đọc cả hai). create_time là ngày đăng chính xác từ API player; video chỉ có ngày tương đối thì là ước lượng.
    YouTube không có số share công khai. comment_count do spider-hub gửi kèm (có thể vắng khi không lấy được): có số (kể cả 0)
    thì reply_count = số đó, vắng/None thì reply_count = None để persist_post giữ số cũ (insert mới = 0).

    Args:
        payload: Dữ liệu được chuyển cho thao tác.
    """
    timestamp = payload.get("create_time")
    comment_count = payload.get("comment_count")
    title = (payload.get("title") or "").strip()
    description = (payload.get("description") or "").strip()

    return {
        "external_id": payload.get("video_id"),
        "url": payload.get("url"),
        "author": payload.get("channel_handle") or payload.get("channel_name"),
        "content": f"{title}\n\n{description}".strip() if description else title,
        "media": {
            "media_type": "short" if payload.get("is_short") else "video",
            "media_url": payload.get("url"),
            "cover_url": payload.get("thumbnail"),
            "duration_seconds": payload.get("duration_seconds"),
        },
        "like_count": payload.get("like_count") or 0,
        "reply_count": int(comment_count)
        if isinstance(comment_count, (int, float)) and not isinstance(comment_count, bool)
        else None,
        "repost_count": 0,
        "quote_count": 0,
        "reshare_count": 0,
        "view_count": payload.get("view_count") or 0,
        "posted_at": datetime.fromtimestamp(timestamp, tz=UTC).isoformat() if timestamp else None,
        # Phụ đề (16/11/2026) - persist_post ghi vào post_transcripts, không vào posts.raw_json.
        "transcript": payload.get("transcript") if isinstance(payload.get("transcript"), dict) else None,
        "raw": payload,
    }


PLATFORM_POST_MAPPERS: dict[str, Callable[[dict[str, Any]], PostDraft]] = {
    "facebook": _map_facebook_post,
    "threads": _map_threads_post,
    "tiktok": _map_tiktok_post,
    "youtube": _map_youtube_post,
}


def get_post_mapper(platform: str) -> Callable[[dict[str, Any]], PostDraft] | None:
    """Lấy `post_mapper`.

    Args:
        platform: Nền tảng có dữ liệu cần xử lý.

    Returns:
        Kết quả xử lý hoặc `None` khi không tạo được kết quả.
    """
    return PLATFORM_POST_MAPPERS.get(platform)


def registered_platforms() -> set[str]:
    return set(PLATFORM_POST_MAPPERS)


# Dạng chuẩn hoá mà mọi mapper comment bên dưới phải sinh ra - giống bảng comments của
# cinemark-scraper (src/db/schema.ts) theo cùng cách PostDraft giống bảng posts.
CommentDraft = dict[str, Any]


def _map_facebook_comment(payload: dict[str, Any]) -> CommentDraft:
    """Tên trường FacebookCommentItem của spider-hub -> CommentDraft (xem
    social_crawler/spiders/facebook/items.py bên đó).

    Args:
        payload: Dữ liệu được chuyển cho thao tác.
    """
    timestamp = payload.get("timestamp")

    return {
        "external_id": payload.get("comment_id"),
        "message": payload.get("message"),
        "author_name": payload.get("author_name"),
        "author_id": payload.get("author_id"),
        "author_url": payload.get("author_url"),
        "reactions_count": payload.get("reactions_count") or 0,
        "replies_count": payload.get("replies_count") or 0,
        "parent_external_id": payload.get("parent_comment_id"),
        "posted_at": datetime.fromtimestamp(timestamp, tz=UTC).isoformat() if timestamp else None,
        "raw": payload,
    }


def _map_threads_comment(payload: dict[str, Any]) -> CommentDraft:
    """Tên trường ThreadsCommentItem của spider-hub -> CommentDraft (xem
    social_crawler/spiders/threads/items.py bên đó). Threads không tách
    reactions/replies theo cách payload của Facebook đặt tên - "like_count"/"reply_count"
    ánh xạ thẳng vào cùng các cột reactions_count/replies_count. author_url không phải
    trường spider-hub lấy cho Threads (chỉ có username/name/id/avatar), nên được dựng ở
    đây từ username theo đúng cách author_url của ThreadsPostItem được dựng.

    Args:
        payload: Dữ liệu được chuyển cho thao tác.
    """
    timestamp = payload.get("timestamp")
    username = payload.get("author_username")

    return {
        "external_id": payload.get("reply_id"),
        "message": payload.get("message"),
        "author_name": payload.get("author_name") or username,
        "author_id": payload.get("author_id"),
        "author_url": f"https://www.threads.com/@{username}" if username else None,
        "reactions_count": payload.get("like_count") or 0,
        "replies_count": payload.get("reply_count") or 0,
        "parent_external_id": payload.get("parent_reply_id"),
        "posted_at": datetime.fromtimestamp(timestamp, tz=UTC).isoformat() if timestamp else None,
        "raw": payload,
    }


def _map_tiktok_comment(payload: dict[str, Any]) -> CommentDraft:
    """Tên trường TikTokCommentItem của spider-hub -> CommentDraft (xem
    social_crawler/spiders/tiktok/items.py bên đó).

    Args:
        payload: Dữ liệu được chuyển cho thao tác.
    """
    timestamp = payload.get("timestamp")
    username = payload.get("author_username")

    return {
        "external_id": payload.get("comment_id"),
        "message": payload.get("message"),
        # Chỉ đi theo draft để ingest lọc ngôn ngữ, không lưu vào D1.
        "comment_language": payload.get("comment_language"),
        "author_name": payload.get("author_name") or username,
        "author_id": payload.get("author_id"),
        "author_url": f"https://www.tiktok.com/@{username}" if username else None,
        "reactions_count": payload.get("like_count") or 0,
        "replies_count": payload.get("reply_count") or 0,
        "parent_external_id": payload.get("parent_comment_id"),
        "posted_at": datetime.fromtimestamp(timestamp, tz=UTC).isoformat() if timestamp else None,
        "raw": payload,
    }


def _map_youtube_comment(payload: dict[str, Any]) -> CommentDraft:
    """Bình luận YouTube từ spider-hub. YouTube chỉ cho thời gian tương đối ("2 ngày trước") - timestamp là ước lượng.

    Args:
        payload: Dữ liệu được chuyển cho thao tác.
    """
    timestamp = payload.get("timestamp")
    author = payload.get("author_name")

    return {
        "external_id": payload.get("comment_id"),
        "message": payload.get("message"),
        "author_name": author,
        "author_id": payload.get("author_id"),
        "author_url": f"https://www.youtube.com/{author}" if author and author.startswith("@") else None,
        "reactions_count": payload.get("like_count") or 0,
        "replies_count": payload.get("reply_count") or 0,
        "parent_external_id": payload.get("parent_comment_id"),
        "posted_at": datetime.fromtimestamp(timestamp, tz=UTC).isoformat() if timestamp else None,
        "raw": payload,
    }


PLATFORM_COMMENT_MAPPERS: dict[str, Callable[[dict[str, Any]], CommentDraft]] = {
    "facebook": _map_facebook_comment,
    "threads": _map_threads_comment,
    "tiktok": _map_tiktok_comment,
    "youtube": _map_youtube_comment,
}


def get_comment_mapper(platform: str) -> Callable[[dict[str, Any]], CommentDraft] | None:
    """Lấy `comment_mapper`.

    Args:
        platform: Nền tảng có dữ liệu cần xử lý.

    Returns:
        Kết quả xử lý hoặc `None` khi không tạo được kết quả.
    """
    return PLATFORM_COMMENT_MAPPERS.get(platform)


# Các nền tảng mà spider-hub thực sự có spider comment (xem COMMENTS_SPIDER_BY_PLATFORM
# trong crawl_request_consumer.py bên đó) - cùng tập với các key của
# PLATFORM_COMMENT_MAPPERS, đặt tên riêng vì các chỗ gọi như lịch crawl comment trong
# app/workers/scheduler/ quan tâm "comment của nền tảng này có crawl được không",
# không phải bản thân mapper.
COMMENT_CRAWL_PLATFORMS: set[str] = set(PLATFORM_COMMENT_MAPPERS.keys())

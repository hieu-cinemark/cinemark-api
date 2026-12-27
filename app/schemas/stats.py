from __future__ import annotations

from pydantic import BaseModel, ConfigDict, Field


# Chỉ số tổng hợp theo nền tảng.
class PlatformStat(BaseModel):
    platform: str
    count: int
    last_scraped_at: str | None = None
    count_today: int = 0
    count_prev: int = 0


class RelatedHashtag(BaseModel):
    id: str = ""
    title: str
    count: int = 0
    bfs_depth: int = 1


# Chỉ số khối lượng dữ liệu theo từ khoá.
class KeywordVolume(BaseModel):
    keyword_id: str
    movie_id: str = ""
    keyword: str
    platform: str
    enabled: bool
    movie_title: str | None = None
    posts_total: int = 0
    posts_today: int = 0
    posts_prev: int = 0
    comments_total: int = 0
    comments_today: int = 0
    comments_prev: int = 0
    last_scraped_at: str | None = None
    related_hashtags: list[RelatedHashtag] = []


class TimeseriesPoint(BaseModel):
    day: str
    platform: str
    count: int


# Số lượng bản ghi qua các bước xử lý đầu vào.
class IngestFunnel(BaseModel):
    platform: str
    received: int = 0
    new: int = 0
    updated: int = 0
    # lý do -> số bài (non_vietnamese, ai_irrelevant, other_film, d1_write_failed, ...)
    dropped: dict[str, int] = {}
    # lý do -> số bình luận bị loại ở ingest (non_vietnamese)
    comments_dropped: dict[str, int] = {}


# Một mốc thống kê theo giờ.
class HourlyPoint(BaseModel):
    # Đầu giờ theo UTC, ISO 8601 ("2026-10-05T08:00:00Z").
    hour: str
    platform: str
    posts: int = 0
    comments: int = 0


class QuotedPost(BaseModel):
    author: str | None = None
    content: str | None = None
    url: str | None = None
    media_url: str | None = None


# Bài viết đã chuẩn hoá cho API thống kê.
class Post(BaseModel):
    id: str
    platform: str
    external_id: str
    url: str | None = None
    author: str | None = None
    content: str | None = None
    media_type: str | int | None = None
    media_url: str | None = None
    like_count: int
    reply_count: int
    repost_count: int
    quote_count: int
    reshare_count: int
    view_count: int
    posted_at: str | None = None
    scraped_at: str
    keyword_match: bool
    keyword: str | None = None
    movie_title: str | None = None
    quoted: QuotedPost | None = None


class PostPage(BaseModel):
    """Phân trang keyset - không có `total`/`offset` (xem docstring của
    PostRepository.list_posts_cursor để biết lý do: OFFSET+JOIN chậm dần theo độ sâu
    trên D1 khi bảng lớn, và một thanh phân trang đánh số đằng nào cũng cần tổng số
    chính xác) - `nextCursor` là token trang kế tiếp không cần hiểu bên trong; None
    nghĩa là đây là trang cuối."""

    items: list[Post]
    nextCursor: str | None = None


# Bình luận đã chuẩn hoá cho API thống kê.
class Comment(BaseModel):
    id: str
    post_id: str
    platform: str
    external_id: str
    message: str | None = None
    author_name: str | None = None
    author_id: str | None = None
    author_url: str | None = None
    author_profile_picture: str | None = None
    reactions_count: int
    replies_count: int
    parent_external_id: str | None = None
    parent_message: str | None = None
    parent_author_name: str | None = None
    posted_at: str | None = None
    scraped_at: str
    sentiment: str | None = None


# Bình luận kèm thông tin của bài viết chứa bình luận đó.
class CommentWithPost(Comment):
    post_content: str | None = None
    post_url: str | None = None
    post_author: str | None = None
    movie_title: str | None = None
    keyword: str | None = None


class CommentPage(BaseModel):
    """Phân trang keyset - xem docstring của PostPage."""

    items: list[CommentWithPost]
    nextCursor: str | None = None


class MovieRangeTotals(BaseModel):
    """Tổng của một khoảng ngày (bảng tổng hợp theo ngày + prefix sum - app/services/stats/rollup/movie_series.py)."""

    model_config = ConfigDict(populate_by_name=True)

    from_day: str = Field(alias="from")
    to_day: str = Field(alias="to")
    # False: còn ngày đăng trong khoảng chưa có trong bảng tổng hợp bài - số bài có thể thiếu.
    complete: bool
    posts: dict[str, int]
    comments: dict[str, int]


class MovieTotals(MovieRangeTotals):
    movie_id: str
    previous: MovieRangeTotals | None = None

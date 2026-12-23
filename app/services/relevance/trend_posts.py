"""Bài "hưởng ứng trend" của một phim: người xem gắn hashtag phim vào nội dung của mình, vd. "Ngày mẹ đồng ý
#bosuabay" kèm ảnh cưới bố mẹ. Bình luận dưới các bài này nói về chuyện khác ("mẹ tui siêu đẹp"), nên không tính vào các chủ đề
của phim mà gom vào nhóm riêng: vẫn là tín hiệu lan toả.

Luật (sửa 03/12/2026: luật caption cũ "caption không nhắc phim và không có tên diễn viên -> trend" gắn nhầm khoảng 50% bài
TikTok, vì caption TikTok ngắn và review/bài của đoàn phim thường chỉ có hashtag nên đã bỏ hẳn):
- Một bài chỉ là trend khi cùng một câu caption (đã chuẩn hoá, bỏ hashtag) xuất hiện ở từ MIN_REPEAT_AUTHORS tác giả mà không có
  tên phim: bài cùng trào lưu vẫn hay kèm hashtag ca sĩ/diễn viên hát nhạc nền (#nguyenhung).
- Câu lặp là "của phim" (thoại, câu quảng bá), không tính trend, khi ít nhất một bài mang câu đó do tài khoản tier owned / pro /
  media (author_classifications) hoặc tài khoản có tên phim trong tên đăng.
- Bài của tác giả tier owned / pro / media (chính chủ, diễn viên/KOC, trang tin) và tài khoản có tên phim trong tên (page phim)
  không bao giờ là trend.
"""

from __future__ import annotations

import re
from collections import defaultdict
from datetime import UTC, datetime
from typing import Any

from sqlalchemy import func, select, update

from app.core.constants import PROTECTED_TIERS
from app.core.jsonutil import loads_or_none
from app.core.text import fold_vietnamese
from app.core.time import vn_day
from app.domain.channels import extract_handle
from app.repositories.d1.posts.author_tiers import load_author_tiers
from app.repositories.d1.posts.post_filters import relevant_post
from app.repositories.d1.sql import d1_exec, json_values
from app.repositories.d1.tables import movie_measure_settings, movies
from app.repositories.d1.tables import posts as posts_table

SHOWING_DAYS_AFTER_RELEASE = 30
MIN_REPEAT_AUTHORS = 3
MIN_TITLE_KEY = 5
UPDATE_CHUNK = 90  # D1 tối đa 100 tham số mỗi câu
_HASHTAG = re.compile(r"#\S+")


def _compact(text: str) -> str:
    """Giữ lại chỉ chữ a-z và số của text (đã bỏ dấu), bỏ khoảng trắng và ký tự khác. Trả về chuỗi liền.

    Args:
        text: Văn bản đầu vào.
    """

    return re.sub(r"[^a-z0-9]", "", text)


def title_keys(title: str) -> list[str]:
    """Các cách viết tên phim: cả tên và từng vế tách bởi ":", ngoặc, gạch ngang, bỏ số phần ở cuối. Caption hiếm khi viết đủ
    "Shaun the Sheep: Quái Lạ Ghé Nhà" hay "QUỶ ĂN TẠNG 4: HỔ TINH (Tee Yod)".

    Args:
        title: Tiêu đề của mục đang xử lý.
    """
    folded = fold_vietnamese(title)
    parts = [folded, *re.split(r"[:()\[\]\-–—|/]", folded)]
    keys = set()

    for part in parts:
        keys.add(_compact(part))
        keys.add(_compact(re.sub(r"\s*\d+\s*$", "", part)))
    long_keys = []

    for key in keys:
        if len(key) >= MIN_TITLE_KEY:
            long_keys.append(key)

    return sorted(long_keys)


def caption_key(content: str | None) -> str:
    """Caption bỏ hashtag, icon và dấu câu, để so hai bài có cùng câu không."""
    words = re.sub(r"[^a-z0-9 ]", " ", _HASHTAG.sub(" ", fold_vietnamese(content)))

    return " ".join(words.split())


def parse_cast(cast_json: str | None) -> list[str]:
    """Đọc danh sách tên diễn viên từ JSON; dữ liệu hỏng thì trả về list rỗng, bỏ mục không phải chuỗi hoặc trống."""
    names = loads_or_none(cast_json or "[]", source="trend_posts.cast")

    if not isinstance(names, list):
        return []
    result = []

    for name in names:
        if isinstance(name, str) and name.strip():
            result.append(name)

    return result


def _protected(post: dict[str, Any], keys: list[str]) -> bool:
    """Bài của tác giả tier owned / pro / media, hoặc tài khoản có tên phim trong tên đăng."""

    if post.get("tier") in PROTECTED_TIERS:
        return True
    author = _compact(fold_vietnamese(post.get("author")))

    for key in keys:
        if key in author:
            return True

    return False


def repeated_captions(posts: list[dict[str, Any]], title: str = "") -> set[str]:
    """Các câu caption từ >= MIN_REPEAT_AUTHORS tác giả, trừ câu có bài của tài khoản chính chủ / pro / media / page phim."""
    keys = title_keys(title) if title else []
    authors: dict[str, set[str]] = defaultdict(set)
    owned: set[str] = set()

    for post in posts:
        key = caption_key(post.get("content"))

        if key:
            authors[key].add(str(post.get("author") or ""))
            if _protected(post, keys):
                owned.add(key)
    repeated = set()

    for key, names in authors.items():
        if len(names) >= MIN_REPEAT_AUTHORS and key not in owned:
            repeated.add(key)

    return repeated


def is_trend_post(post: dict[str, Any], title: str, cast: list[str], repeated: set[str]) -> bool:
    """Bài có phải bài hưởng ứng trend không: không thuộc tài khoản được bảo vệ, caption không nhắc tên phim và nằm trong
    tập câu lặp. `cast` giữ lại cho tương thích chỗ gọi, luật mới không dùng tên diễn viên. Trả về True/False.

    Returns:
        `True` khi điều kiện được thoả mãn, `False` trong trường hợp còn lại.
    """
    keys = title_keys(title)

    if _protected(post, keys):
        return False
    key = caption_key(post.get("content"))

    for title_key in keys:
        if title_key in _compact(key):
            return False

    return key in repeated


async def showing_movies(now: datetime) -> list[dict[str, Any]]:
    """Các phim đang chiếu (bật, có ngày khởi chiếu, trong khoảng từ 120 ngày trước mốc mở tới SHOWING_DAYS_AFTER_RELEASE
    ngày sau khởi chiếu). Trả về list {id, title, cast_json}.

    Args:
        now: Thời điểm dùng làm mốc để tính toán.
    """
    today = vn_day(now)
    movie_alias = movies.alias("m")
    settings_alias = movie_measure_settings.alias("s")
    opening = func.coalesce(func.nullif(settings_alias.c.premiere_date, ""), movie_alias.c.released_at)
    rows = await d1_exec(
        select(movie_alias.c.id, movie_alias.c.title, movie_alias.c.cast.label("cast_json"))
        .select_from(movie_alias.outerjoin(settings_alias, settings_alias.c.movie_id == movie_alias.c.id))
        .where(
            movie_alias.c.enabled == 1,
            movie_alias.c.released_at.is_not(None),
            func.date(opening, "-120 day") <= func.date(today),
            func.date(movie_alias.c.released_at, f"+{SHOWING_DAYS_AFTER_RELEASE} day") >= func.date(today),
        ),
        quiet=True,
    )

    return rows or []


_YOUTUBE_HANDLE = re.compile(r"youtube\.com/@([^/?#]+)")


def author_handle(platform: str, author: str | None, url: str | None) -> str:
    """Handle tra hạng tác giả - như extractHandle của Worker. channels.extract_handle chưa có nhánh YouTube (handle '@ten' bỏ
    dấu @) nên thêm ở đây cho khớp."""

    if platform == "youtube":
        from_author = re.sub(r"^@+", "", (author or "").lower())

        if from_author:
            return from_author
        match = _YOUTUBE_HANDLE.search(url or "")

        if match:
            return match.group(1).lower()

        return ""

    return extract_handle(platform, author, url)


async def _attach_tiers(posts: list[dict[str, Any]]) -> None:
    """Gắn post["tier"] (tầng tác giả theo handle rollup) cho từng bài, tại chỗ. Đọc tầng lỗi thì raise RuntimeError."""
    handles = {}

    for post in posts:
        handles[post["id"]] = author_handle(post["platform"], post.get("author"), post.get("url"))
    handle_set = set()

    for handle in handles.values():
        if handle:
            handle_set.add(handle)
    tiers = await load_author_tiers(sorted(handle_set))  # theo lô 90 handle

    if tiers is None:
        raise RuntimeError("trend_posts_tier_read_failed")

    for post in posts:
        post["tier"] = tiers.get(handles[post["id"]])


async def mark_movie(movie: dict[str, Any], *, dry_run: bool = False) -> dict[str, Any]:
    """Quét mọi bài liên quan của phim, chỉ ghi các bài có nhãn đổi. Trả về {posts, trend, changed, trend_samples,
    other_samples}; đọc D1 lỗi thì raise RuntimeError."""
    post_alias = posts_table.alias("p")
    posts = await d1_exec(
        select(
            post_alias.c.id,
            post_alias.c.platform,
            post_alias.c.url,
            post_alias.c.author,
            func.substr(post_alias.c.content, 1, 400).label("content"),
            post_alias.c.trend_post,
        ).where(post_alias.c.movie_id == movie["id"], relevant_post(post_alias)),
        timeout=60.0,
        quiet=True,
    )

    if posts is None:
        raise RuntimeError("trend_posts_read_failed")

    await _attach_tiers(posts)

    cast = parse_cast(movie.get("cast_json"))
    repeated = repeated_captions(posts, movie["title"])
    flagged = []

    for post in posts:
        flagged.append((post, is_trend_post(post, movie["title"], cast, repeated)))

    changes: dict[int, list[str]] = {1: [], 0: []}

    for post, is_trend in flagged:
        if int(post.get("trend_post") or 0) != int(is_trend):
            changes[int(is_trend)].append(post["id"])

    if not dry_run:
        for value, ids in changes.items():
            for start in range(0, len(ids), UPDATE_CHUNK):
                chunk = ids[start : start + UPDATE_CHUNK]
                await d1_exec(
                    update(posts_table).where(posts_table.c.id.in_(json_values(chunk))).values(trend_post=value),
                    timeout=60.0,
                    quiet=True,
                )

    trend_samples = []
    other_samples = []

    for post, is_trend in flagged:
        if is_trend:
            trend_samples.append(post)
        else:
            other_samples.append(post)

    return {
        "posts": len(posts),
        "trend": len(trend_samples),
        "changed": len(changes[1]) + len(changes[0]),
        "trend_samples": trend_samples,
        "other_samples": other_samples,
    }


async def mark_showing_movies() -> int:
    """Gắn lại cờ trend_post cho mọi phim đang chiếu. Trả về tổng số bài đổi nhãn."""
    total = 0

    for movie in await showing_movies(datetime.now(tz=UTC)):
        total += (await mark_movie(movie))["changed"]

    return total

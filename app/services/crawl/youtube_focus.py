"""Ưu tiên hashtag cho YouTube (05/12/2026): tìm kiếm chữ của YouTube hay có rác ở cuối (karaoke, Minecraft, nhạc trùng tên phim
như "Đất Đỏ", "Loạn Thế") - 21.480 bài ẩn từ 13/11 mẫu ~90% là rác. Trang hashtag (spider-hub spiders/youtube/hashtag/) sạch hơn.

Phim đã có ít nhất một từ khoá hashtag "#..." đang bật thì bỏ từ khoá chữ của phim đó khỏi lượt xếp job (nhịp theo giờ lẫn nhịp
liên tục); phim chưa có hashtag nào vẫn tìm bằng chữ (spider-hub dừng sau YOUTUBE_MAX_CONSECUTIVE_JUNK bài rác liên tiếp). Bật
proxy_settings.youtube_text_search (dashboard) để cào lại cả tìm kiếm chữ.
"""

from __future__ import annotations

from typing import Any

from app.services.accounts.config_db.proxy_settings import crawl_setting


async def prefer_hashtag_keywords(keywords: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Danh sách từ khoá YouTube sau khi bỏ từ khoá chữ của phim đã có hashtag (giữ nguyên thứ tự)."""

    if await crawl_setting("youtube_text_search"):
        return keywords

    hashtag_movies = {kw.get("movie_id") for kw in keywords if str(kw.get("keyword") or "").strip().startswith("#")}
    hashtag_movies.discard(None)

    return [
        kw
        for kw in keywords
        if str(kw.get("keyword") or "").strip().startswith("#") or kw.get("movie_id") not in hashtag_movies
    ]

"""Ưu tiên hashtag cho YouTube: phim có hashtag thì bỏ từ khoá chữ, phim chưa có thì giữ, công tắc youtube_text_search bật lại."""

import asyncio

from app.services.hashtags import youtube_focus

KEYWORDS = [
    {"id": "a1", "movie_id": "A", "keyword": "Đất Đỏ"},
    {"id": "a2", "movie_id": "A", "keyword": "#datdo"},
    {"id": "b1", "movie_id": "B", "keyword": "Loạn Thế"},
    {"id": "c1", "movie_id": "C", "keyword": "Phim C"},
    {"id": "c2", "movie_id": "C", "keyword": "#phimc"},
    {"id": "d1", "keyword": "Không có movie_id"},
]


def _run(monkeypatch, text_search: bool):
    async def setting(name):
        assert name == "youtube_text_search"
        return text_search

    monkeypatch.setattr(youtube_focus, "crawl_setting", setting)
    return [kw["id"] for kw in asyncio.run(youtube_focus.prefer_hashtag_keywords(KEYWORDS))]


def test_movie_with_hashtag_keeps_only_hashtag(monkeypatch):
    assert _run(monkeypatch, False) == ["a2", "b1", "c2", "d1"]


def test_text_search_switch_keeps_everything(monkeypatch):
    assert _run(monkeypatch, True) == [kw["id"] for kw in KEYWORDS]

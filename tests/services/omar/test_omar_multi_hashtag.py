"""Từ khoá nhiều hashtag ("#A #B" = phải có đủ cả hai): helper, lọc video Omar, khớp lúc ingest và luật liên quan."""

import asyncio
import json
from unittest.mock import AsyncMock

import pytest

from app.domain.keywords import is_multi_hashtag, keyword_hashtags, normalize_hashtag, query_hashtag, video_hashtags
from app.repositories.d1.posts.post_matching import _keyword_match_parts, contains_keyword
from app.services.omar import fetch
from app.services.omar import tiktok as ot
from app.services.relevance.decide import final_relevance
from app.services.relevance.relevance_rules import (
    matches_multi_hashtag_keyword,
    mention_check,
    mentions_keyword_or_title,
    shared_hashtag_forms,
)
from app.workers.ingest_consumer.main import names_full_title_signal
from tests.support.omar_round import setup_omar_round

KEYWORD = "#HuyetThong #QuachNgocNgoan"
MOVIE = {"title": "Huyết Thống", "slug": "huyet-thong", "keywords": [KEYWORD], "released_at": "2026-12-01"}
BOTH = {"id": "both", "desc": "#huyếtthống #QuachNgocNgoan"}
ONE = {"id": "one", "desc": "chuyện nhà #HuyetThong"}


def test_helpers():
    assert keyword_hashtags(KEYWORD) == ["HuyetThong", "QuachNgocNgoan"]
    assert keyword_hashtags("#A+#B +  #C") == ["A", "B", "C"]
    assert keyword_hashtags("Huyết Thống") == []
    assert keyword_hashtags("#HuyetThong") == []
    assert normalize_hashtag("#Đất_Đỏ") == "datdo"
    assert is_multi_hashtag(KEYWORD) and not is_multi_hashtag("#HuyetThong")
    assert query_hashtag("#HuyetThong") == "HuyetThong"
    assert query_hashtag(KEYWORD) == "HuyetThong"
    assert query_hashtag(KEYWORD, "QuachNgocNgoan") == "QuachNgocNgoan"


def test_only_all_hashtag_tokens_make_a_multi_keyword():
    for keyword in ("#Huyết Thống", "#HuyetThong+Quach Ngoc Ngoan", "#A #_"):
        assert not is_multi_hashtag(keyword)
    old = "#HuyetThong+Quach Ngoc Ngoan"
    assert _keyword_match_parts(old) == ["#HuyetThong", "Quach Ngoc Ngoan"]
    assert contains_keyword("Xem phim #HuyetThong cua Quach Ngoc Ngoan", old)
    assert mentions_keyword_or_title("Xem phim #HuyetThong cua Quach Ngoc Ngoan", [old], None)
    assert _keyword_match_parts("#Huyết Thống") == ["#Huyết Thống"]


def test_override_needs_a_film_specific_tag():
    generic = "#phimviet #QuachNgocNgoan"
    movie = {**MOVIE, "keywords": [generic]}
    assert mention_check("#phimviet #QuachNgocNgoan", movie, [generic])[1] != "keyword_hashtags_all"
    # Hashtag trùng một từ khoá một hashtag của phim cũng là hashtag riêng.
    assert mention_check("#phimviet #QuachNgocNgoan", movie, [generic, "#phimviet"])[1] == "keyword_hashtags_all"


def test_override_ignores_the_shared_franchise_name():
    title = "Chị Chị Em Em 3"
    others = ["Chị Chị Em Em 2"]
    keyword = "#ChiChiEmEm #DienVienX"
    content = "#chichiemem #dienvienx"
    movie = {"title": title, "keywords": [keyword, "#ChiChiEmEm"]}
    shared = shared_hashtag_forms(title, others)
    assert "chichiemem" in shared
    assert not matches_multi_hashtag_keyword(content, movie["keywords"], title, shared)
    assert mention_check(content, movie, movie["keywords"], other_titles=others)[1] != "keyword_hashtags_all"
    assert not names_full_title_signal(content, movie, strict=True, other_titles=others)


@pytest.mark.parametrize("info_fails", [True, False])
def test_query_tag_is_only_saved_when_hashtag_info_answered(monkeypatch, info_fails):
    redis, calls, _ = setup_omar_round(
        monkeypatch,
        keywords=[{"id": "kw1", "keyword": KEYWORD, "movie_id": "m1"}],
        pages={("HuyetThong", "0"): ([BOTH], None, "h1")},
    )

    async def info(client, pacer, key, tag):
        if info_fails:
            raise RuntimeError("boom")

        return {"video_count": 5}

    monkeypatch.setattr(fetch, "fetch_hashtag_info", info)
    monkeypatch.setattr(ot, "publish_videos", AsyncMock())
    asyncio.run(ot.run_omar_round())
    assert calls == [("HuyetThong", "0")]
    assert ("query_tag" in json.loads(redis.state["kw1"])) is not info_fails


def test_video_hashtags_reads_every_source():
    video = {
        "desc": "xem #Một",
        "text_extra": [{"hashtag_name": "Hai"}],
        "textExtra": [{"hashtagName": "Ba"}],
        "cha_list": [{"cha_name": "Bốn"}],
        "challenges": [{"title": "Năm"}],
    }
    assert video_hashtags(video) == {"mot", "hai", "ba", "bon", "nam"}


def test_filtered_videos_are_counted_and_single_tag_keeps_everything():
    stats: dict = {}
    assert fetch.keep_matching_videos(KEYWORD, [BOTH, ONE], stats) == [BOTH]
    assert stats["filtered"] == 1
    assert fetch.keep_matching_videos("#HuyetThong", [BOTH, ONE], stats) == [BOTH, ONE]
    assert stats["filtered"] == 1


def test_round_queries_the_smaller_tag_and_publishes_only_matching_videos(monkeypatch):
    redis, calls, _ = setup_omar_round(
        monkeypatch,
        keywords=[{"id": "kw1", "keyword": KEYWORD, "movie_id": "m1"}],
        pages={("QuachNgocNgoan", "0"): ([BOTH, ONE], None, "h2")},
    )
    counts = {"HuyetThong": 500, "QuachNgocNgoan": 20}

    async def info(client, pacer, key, tag):
        return {"hashtag_id": tag, "video_count": counts[tag]}

    published: list = []

    async def publish(videos, kw_id, stats):
        published.extend(videos)

    monkeypatch.setattr(fetch, "fetch_hashtag_info", info)
    monkeypatch.setattr(ot, "publish_videos", publish)
    result = asyncio.run(ot.run_omar_round())
    assert calls == [("QuachNgocNgoan", "0")]
    assert published == [BOTH]
    assert result["filtered"] == 1 and result["requests"] == 3
    state = json.loads(redis.state["kw1"])
    assert state["query_tag"] == "QuachNgocNgoan" and state["done_at"]


def test_filtered_videos_are_not_claimed_as_seen(monkeypatch):
    claim = AsyncMock(return_value=set())
    monkeypatch.setattr(fetch, "claim_unseen", claim)
    kept = fetch.keep_matching_videos(KEYWORD, [BOTH, ONE], {})
    asyncio.run(fetch.publish_videos([{"video_id": video["id"]} for video in kept], "kw1", {}))
    assert claim.await_args.args[0] == ["both"]


def test_ingest_matching_needs_every_tag():
    assert contains_keyword("#HuyetThong #quachngocngoan", KEYWORD)
    assert not contains_keyword("#HuyetThong Quách Ngọc Ngoan", KEYWORD)
    assert not contains_keyword(ONE["desc"], KEYWORD)
    assert contains_keyword(ONE["desc"], "#HuyetThong")
    assert mentions_keyword_or_title("#aaaphim và #bbbdienvien", ["#AaaPhim #BbbDienVien"], None)
    assert not mentions_keyword_or_title("#aaaphim thôi", ["#AaaPhim #BbbDienVien"], None)


def test_post_with_all_tags_is_related_with_its_own_reason():
    assert mention_check(BOTH["desc"], MOVIE, [KEYWORD]) == (None, "keyword_hashtags_all")
    assert mention_check("#HuyetThong", MOVIE, [KEYWORD])[1] != "keyword_hashtags_all"
    result = final_relevance(
        {"content": BOTH["desc"]}, MOVIE, "uncertain", None, platform="tiktok", strict=True, has_keyword=True
    )
    assert result == (True, "related", "keyword_hashtags_all")


def test_single_tag_keyword_has_no_multi_reason():
    movie = {**MOVIE, "keywords": ["#HuyetThong"]}
    assert mention_check(BOTH["desc"], movie, ["#HuyetThong"])[1] != "keyword_hashtags_all"

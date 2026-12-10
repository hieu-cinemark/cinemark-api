"""Ghim hành vi handle_post (app/workers/ingest_consumer/main.py) cho đợt refactor 5.

Mỗi kịch bản chạy handle_post với D1/Kafka/AI giả, ghi lại theo đúng thứ tự mọi lời gọi (đối số), mọi dòng log và kết cục
(trả về / ngoại lệ), rồi so mã băm với bản chụp từ code gốc.
"""

import asyncio
import json
import os

import pytest

from app.core.config import settings
from app.workers.ingest_consumer import main
from tests.support.pin_helpers import FakeLogger, digest

TITLE = "Quỷ Ăn Tạng"
MOVIES = {
    "m1": {
        "id": "m1",
        "slug": "quy-an-tang",
        "title": TITLE,
        "keywords": [TITLE, "#quyantang"],
    },
    "m2": {
        "id": "m2",
        "slug": "ho-linh",
        "title": "Hộ Linh Tráng Sĩ",
        "keywords": ["Hộ Linh Tráng Sĩ"],
    },
    "m3": {
        "id": "m3",
        "slug": "mai",
        "title": "Mai Phim Tết",
        "keywords": ["Mai 2024"],
    },
}
KEYWORD_AI = {"id": "kw3", "movie_id": "m3", "keyword": "Mai 2024", "movie_title": "Mai Phim Tết"}
AI_TEXT = "xem mai 2024 chưa các bạn ơi hay lắm đó nha"
KEYWORD = {"id": "kw1", "movie_id": "m1", "keyword": TITLE, "movie_title": TITLE}
GOOD_TEXT = f"Hôm qua đi xem {TITLE} ở rạp, phim hay lắm mọi người nên đi xem nhé"
NO_KEYWORD_TEXT = "Hôm qua đi xem một bộ phim ở rạp, phim hay lắm mọi người nên đi xem nhé"
OTHER_FILM_TEXT = "Hôm qua đi xem Hộ Linh Tráng Sĩ ở rạp, phim hay lắm mọi người nên đi xem nhé"


def _run(
    payload,
    *,
    draft=None,
    keyword=KEYWORD,
    mapper=True,
    tracked_kw=None,
    routes=None,
    persist=None,
    verdict=None,
    flags=None,
    strict_slugs="",
    common_slugs="",
    monkeypatch,
):
    """Chạy handle_post một lần, trả về vết các lời gọi + kết cục."""
    events: list = []
    persist_results = list(persist if persist is not None else [True])
    route_results = list(routes or [])
    draft_value = draft if draft is not None else {"external_id": "e1", "content": GOOD_TEXT, "posted_at": None}

    async def tracked_keyword_for(platform, body):
        events.append(["tracked_keyword_for", platform, body])
        return tracked_kw

    def get_post_mapper(platform):
        events.append(["get_post_mapper", platform])
        if not mapper:
            return None

        def map_payload(body):
            events.append(["mapper", body])
            return dict(draft_value)

        return map_payload

    async def get_keyword(keyword_id, *, platform, include_disabled):
        events.append(["get_keyword", keyword_id, platform, include_disabled])
        return dict(keyword) if keyword else None

    async def tracked_movies():
        return MOVIES

    async def route(content, posted_at=None, **kwargs):
        events.append(["route", content, posted_at, kwargs])
        return route_results.pop(0) if route_results else None

    async def classify(**kwargs):
        events.append(["classify", {key: value for key, value in kwargs.items() if key != "movie"}])
        if isinstance(verdict, Exception):
            raise verdict
        return verdict

    async def persist_post(**kwargs):
        events.append(["persist_post", {key: value for key, value in kwargs.items()}])
        return persist_results.pop(0) if persist_results else True

    async def update_views(platform, post_id, views):
        events.append(["update_post_views", platform, post_id, views])

    async def update_engagement(platform, post_id, **kwargs):
        events.append(["update_post_engagement", platform, post_id, kwargs])

    async def decide(**kwargs):
        events.append(["decide", kwargs])

    async def drop(**kwargs):
        events.append(["drop", kwargs])

    async def note_drop(platform, reason, **context):
        events.append(["note_drop", platform, reason, context])

    monkeypatch.setattr(main, "logger", FakeLogger(events))
    monkeypatch.setattr(main, "tracked_keyword_for", tracked_keyword_for)
    monkeypatch.setattr(main, "get_post_mapper", get_post_mapper)
    monkeypatch.setattr(main, "get_keyword", get_keyword)
    monkeypatch.setattr(main, "tracked_movies", tracked_movies)
    monkeypatch.setattr(main, "_route_post_to_film", route)
    monkeypatch.setattr(main, "classify_post_relevance", classify)
    monkeypatch.setattr(main.post_repo, "persist_post", persist_post)
    monkeypatch.setattr(main.post_repo, "update_post_views", update_views)
    monkeypatch.setattr(main.post_repo, "update_post_engagement", update_engagement)
    monkeypatch.setattr(main, "_decide", decide)
    monkeypatch.setattr(main, "_drop", drop)
    monkeypatch.setattr(main, "_note_drop", note_drop)
    flag_values = {"relevance_rules_only": False, "ai_ingest_relevance": False}
    flag_values.update(flags or {})
    for name, value in flag_values.items():
        monkeypatch.setattr(settings, name, value)
    monkeypatch.setattr(settings, "strict_relevance_movie_slugs", strict_slugs)
    monkeypatch.setattr(settings, "common_phrase_movie_slugs", common_slugs)

    outcome = "returned"
    try:
        result = asyncio.run(main.handle_post(payload))
        events.append(["result", result])
    except Exception as exc:  # noqa: BLE001 - ghi lại để so sánh kiểu và nội dung ngoại lệ
        outcome = f"{type(exc).__name__}: {exc}"
    events.append(["outcome", outcome])
    return events


def _payload(**extra):
    base = {"platform": "tiktok", "post_id": "p1", "keyword_id": "kw1", "text_language": "vi"}
    base.update(extra)
    return base


# Mỗi kịch bản: (tên, hàm dựng kwargs cho _run).
SCENARIOS = {
    "metrics_views": lambda: {
        "payload": {"platform": "facebook", "kind": "metrics", "post_id": "9", "view_count": 6500}
    },
    "metrics_engagement": lambda: {
        "payload": {
            "platform": "facebook",
            "kind": "metrics",
            "post_id": "9",
            "reactions_count": 0,
            "comments_count": 3,
            "shares_count": 1,
        }
    },
    "metrics_both": lambda: {
        "payload": {"platform": "facebook", "kind": "metrics", "post_id": "9", "view_count": 5, "reactions_count": 7}
    },
    "metrics_nothing": lambda: {
        "payload": {"platform": "facebook", "kind": "metrics", "post_id": "9", "view_count": 0}
    },
    "metrics_no_post_id": lambda: {"payload": {"platform": "facebook", "kind": "metrics", "view_count": 4}},
    "mapper_missing": lambda: {"payload": _payload(video_id="v1"), "mapper": False},
    "mapper_missing_video_id": lambda: {
        "payload": {"platform": "tiktok", "video_id": "v1", "keyword_id": "kw1"},
        "mapper": False,
    },
    "page_no_film": lambda: {"payload": _payload(keyword_id=None, source="page"), "routes": [None]},
    "page_routed_kept": lambda: {"payload": _payload(keyword_id=None, source="page"), "routes": ["kw1"]},
    "missing_keyword_id": lambda: {"payload": _payload(keyword_id=None)},
    "unknown_keyword": lambda: {"payload": _payload(), "keyword": None},
    "missing_external_id": lambda: {"payload": _payload(), "draft": {"content": GOOD_TEXT}},
    "tracked_rewrites_payload": lambda: {"payload": _payload(), "tracked_kw": "kw1"},
    "tracked_ok": lambda: {"payload": _payload(source="tracked")},
    "tracked_persist_fails": lambda: {"payload": _payload(source="tracked"), "persist": [False]},
    "page_source_ok": lambda: {"payload": _payload(source="page")},
    "page_source_persist_fails": lambda: {"payload": _payload(source="page"), "persist": [False]},
    "foreign_language": lambda: {
        "payload": _payload(text_language="en"),
        "draft": {"external_id": "e1", "content": "this movie was really great, loved it so much", "posted_at": None},
    },
    "no_diacritics_rules_only": lambda: {
        "payload": _payload(),
        "draft": {
            "external_id": "e1",
            "content": "hom qua di xem phim o rap hay lam moi nguoi nen di xem",
            "posted_at": None,
        },
        "flags": {"relevance_rules_only": True},
    },
    "keyword_absent_dropped": lambda: {
        "payload": _payload(),
        "draft": {"external_id": "e1", "content": NO_KEYWORD_TEXT, "posted_at": None},
    },
    "other_film_dropped": lambda: {
        "payload": _payload(),
        "draft": {"external_id": "e1", "content": OTHER_FILM_TEXT, "posted_at": None},
    },
    "other_film_rerouted": lambda: {
        "payload": _payload(),
        "draft": {"external_id": "e1", "content": OTHER_FILM_TEXT, "posted_at": None},
        "routes": ["kw2"],
    },
    "other_film_reroute_same_keyword": lambda: {
        "payload": _payload(),
        "draft": {"external_id": "e1", "content": OTHER_FILM_TEXT, "posted_at": None},
        "routes": ["kw1"],
    },
    "rules_only_related": lambda: {"payload": _payload(), "flags": {"relevance_rules_only": True}},
    "rules_only_strict_no_context": lambda: {
        "payload": _payload(),
        "flags": {"relevance_rules_only": True},
        "strict_slugs": "quy-an-tang",
        "draft": {"external_id": "e1", "content": f"{TITLE} hay lắm nha", "posted_at": None},
        "routes": [None],
    },
    "rules_only_strict_no_context_rerouted": lambda: {
        "payload": _payload(),
        "flags": {"relevance_rules_only": True},
        "strict_slugs": "quy-an-tang",
        "draft": {"external_id": "e1", "content": f"{TITLE} hay lắm nha", "posted_at": None},
        "routes": ["kw2"],
    },
    "rules_only_strict_with_context": lambda: {
        "payload": _payload(),
        "flags": {"relevance_rules_only": True},
        "strict_slugs": "quy-an-tang",
        "draft": {"external_id": "e1", "content": f"Rạp chiếu phim {TITLE} suất chiếu hay lắm nha", "posted_at": None},
    },
    "default_rules_no_ai": lambda: {"payload": _payload()},
    "default_rules_persist_fails": lambda: {"payload": _payload(), "persist": [False]},
    "default_rules_no_hit_keyword": lambda: {
        "payload": _payload(),
        "draft": {"external_id": "e1", "content": f"xem #quyantang chưa các bạn ơi {TITLE.lower()}", "posted_at": None},
    },
    "common_phrase_hidden": lambda: {
        "payload": _payload(),
        "common_slugs": "quy-an-tang",
        "draft": {"external_id": "e1", "content": f"{TITLE} là một cụm từ thông dụng thôi", "posted_at": None},
        "routes": [None],
    },
    "ai_related": lambda: {
        "payload": _payload(),
        "flags": {"ai_ingest_relevance": True},
        "verdict": {"label": "related", "confidence": 0.93, "reason": "ok"},
        "draft": {"external_id": "e1", "content": AI_TEXT, "posted_at": None},
        "keyword": KEYWORD_AI,
    },
    "ai_uncertain": lambda: {
        "payload": _payload(),
        "flags": {"ai_ingest_relevance": True},
        "verdict": {"label": "uncertain", "confidence": 0.5, "reason": "?"},
        "draft": {"external_id": "e1", "content": AI_TEXT, "posted_at": None},
        "keyword": KEYWORD_AI,
    },
    "ai_not_related_hidden": lambda: {
        "payload": _payload(),
        "flags": {"ai_ingest_relevance": True},
        "verdict": {"label": "not_related", "confidence": 0.9, "reason": "quảng cáo"},
        "draft": {"external_id": "e1", "content": AI_TEXT, "posted_at": None},
        "keyword": KEYWORD_AI,
        "routes": [None],
    },
    "ai_not_related_persist_fails": lambda: {
        "payload": _payload(),
        "flags": {"ai_ingest_relevance": True},
        "verdict": {"label": "not_related", "confidence": 0.9, "reason": "quảng cáo"},
        "draft": {"external_id": "e1", "content": AI_TEXT, "posted_at": None},
        "keyword": KEYWORD_AI,
        "routes": [None],
        "persist": [False],
    },
    "ai_not_related_rerouted": lambda: {
        "payload": _payload(),
        "flags": {"ai_ingest_relevance": True},
        "verdict": {"label": "not_related", "confidence": 0.9, "reason": "quảng cáo"},
        "draft": {"external_id": "e1", "content": AI_TEXT, "posted_at": None},
        "keyword": KEYWORD_AI,
        "routes": ["kw2"],
    },
    "ai_classifier_raises": lambda: {
        "payload": _payload(),
        "flags": {"ai_ingest_relevance": True},
        "verdict": RuntimeError("bee down"),
        "draft": {"external_id": "e1", "content": AI_TEXT, "posted_at": None},
        "keyword": KEYWORD_AI,
    },
    "ai_no_verdict": lambda: {
        "payload": _payload(),
        "flags": {"ai_ingest_relevance": True},
        "verdict": None,
        "draft": {"external_id": "e1", "content": AI_TEXT, "posted_at": None},
        "keyword": KEYWORD_AI,
    },
    "rerouted_flag_blocks_second_reroute": lambda: {
        "payload": _payload(_rerouted=True),
        "flags": {"ai_ingest_relevance": True},
        "verdict": {"label": "not_related", "confidence": 0.9, "reason": "quảng cáo"},
        "draft": {"external_id": "e1", "content": AI_TEXT, "posted_at": None},
        "keyword": KEYWORD_AI,
        "routes": ["kw2"],
    },
}

PINS = {
    "ai_classifier_raises": "c42c63c40cca08d4",
    "ai_no_verdict": "3c160652c7150097",
    "ai_not_related_hidden": "6dbc8472b732f7ce",
    "ai_not_related_persist_fails": "0b99485905100b77",
    "ai_not_related_rerouted": "f886829f42c258a9",
    "ai_related": "fa05a7a77c889165",
    "ai_uncertain": "480c8b7c55583c1e",
    "common_phrase_hidden": "66e6de446d43b3c7",
    "default_rules_no_ai": "cdc01b18e5773964",
    "default_rules_no_hit_keyword": "e01720272f5f1b63",
    "default_rules_persist_fails": "46539dfc9687123d",
    "foreign_language": "b45c04c91f340e80",
    "keyword_absent_dropped": "cf3d0f2f92798cc2",
    "mapper_missing": "7c019eb1b8a65a2d",
    "mapper_missing_video_id": "9bd39a5a4ad6ad76",
    "metrics_both": "c6776e005c77e08f",
    "metrics_engagement": "c2c12d4bd6b9a0df",
    "metrics_no_post_id": "2097db4a6d34c3d5",
    "metrics_nothing": "2097db4a6d34c3d5",
    "metrics_views": "1ca5bd0b1cdf326a",
    "missing_external_id": "aa9e5b5deb93eb89",
    "missing_keyword_id": "1729add73a2f80ab",
    "no_diacritics_rules_only": "85c151c89ec490e6",
    "other_film_dropped": "b68dd1ddb3e25df2",
    "other_film_reroute_same_keyword": "b68dd1ddb3e25df2",
    "other_film_rerouted": "ecd551c60fb63682",
    "page_no_film": "f92cc5c0ddd1692a",
    "page_routed_kept": "8885863bb08b6271",
    "page_source_ok": "f42fb8afae0ffbda",
    "page_source_persist_fails": "351dc36869c53ae1",
    "rerouted_flag_blocks_second_reroute": "4f9e09c5ac114040",
    "rules_only_related": "7c4940a327de9b31",
    "rules_only_strict_no_context": "a8e1632817e206c9",
    "rules_only_strict_no_context_rerouted": "0f816f24f6671035",
    "rules_only_strict_with_context": "8f17f8e07ee05860",
    "tracked_ok": "c4f4a689804de2b4",
    "tracked_persist_fails": "c6919fe7d352eeb8",
    "tracked_rewrites_payload": "07f8a0a221b36591",
    "unknown_keyword": "dae0c0dbf5e773f5",
}


@pytest.mark.parametrize("name", sorted(SCENARIOS))
def test_handle_post_pin(name, monkeypatch):
    """Vết của kịch bản phải giống hệt bản chụp từ code gốc."""
    trace = _run(**SCENARIOS[name](), monkeypatch=monkeypatch)
    actual = digest(trace)
    if os.environ.get("PIN_DUMP"):
        print("==", name, actual)
        for event in trace:
            if event[0] != "mapper" and event[0] != "get_post_mapper":
                print("  ", json.dumps(event, ensure_ascii=False, default=repr)[:260])
    assert actual == PINS.get(name), f"PIN {name} {actual}\n{trace}"

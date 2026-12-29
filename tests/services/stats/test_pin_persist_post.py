"""Ghim hành vi PostRepository.persist_post (app/repositories/d1/posts/posts.py) cho đợt refactor 5.

D1, thời gian, uuid giả: mỗi kịch bản ghi lại các câu SQL (kèm tham số), log và lời gọi phụ (snapshot, transcript, thống kê)
theo thứ tự, rồi so mã băm với bản chụp từ code gốc. 29/12: chụp lại vì INSERT/UPDATE có thêm cột reactions_json, collect_count.
"""

import asyncio
import json
import os
from datetime import UTC, datetime
from types import SimpleNamespace

import pytest

from app.repositories.d1.posts import posts as posts_module
from app.repositories.d1.sql import compile_sql
from app.repositories.stats import summary
from tests.support.pin_helpers import FakeLogger, digest

FIXED_NOW = datetime(2026, 12, 7, 9, 30, tzinfo=UTC)
LONG_TEXT = "Hôm qua đi xem Quỷ Ăn Tạng ở rạp, phim hay lắm mọi người nên đi xem nhé"


class _FrozenDatetime(datetime):
    @classmethod
    def now(cls, tz=None):
        return FIXED_NOW


def _draft(**extra):
    base = {
        "external_id": "e1",
        "content": LONG_TEXT,
        "url": "https://x/e1",
        "author": "an",
        "posted_at": "2026-12-06T10:00:00+00:00",
        "media": {"images": ["a.jpg"]},
        "raw": {"title": "t"},
        "like_count": 5,
        "reply_count": 2,
        "repost_count": 1,
        "view_count": 100,
    }
    base.update(extra)
    return base


def _existing(**extra):
    base = {
        "id": "post_old",
        "like_count": 5,
        "reply_count": 2,
        "repost_count": 1,
        "quote_count": 0,
        "reshare_count": 0,
        "view_count": 100,
    }
    base.update(extra)
    return base


def _run(*, draft, d1_results, configured=True, platforms=("tiktok",), call=None, monkeypatch):
    events: list = []
    results = list(d1_results)

    async def fake_exec(stmt, **kwargs):
        sql, params = compile_sql(stmt)
        events.append(["d1", sql, params, kwargs])
        return results.pop(0)

    async def fake_snapshot(post_id, recorded_at, engagement):
        events.append(["snapshot", post_id, recorded_at, engagement])

    async def fake_transcript(platform, external_id, draft_value, relevance_label, keyword_match):
        events.append(["transcript", platform, external_id, relevance_label, keyword_match])

    async def fake_record_post(**kwargs):
        events.append(["record_post", kwargs])

    uuid_counter = iter(range(1, 100))
    monkeypatch.setattr(posts_module, "d1_exec", fake_exec)
    monkeypatch.setattr(posts_module, "_snapshot", fake_snapshot)
    monkeypatch.setattr(posts_module, "_save_transcript", fake_transcript)
    monkeypatch.setattr(posts_module, "_configured", lambda: configured)
    monkeypatch.setattr(posts_module, "registered_platforms", lambda: platforms)
    monkeypatch.setattr(posts_module, "datetime", _FrozenDatetime)
    monkeypatch.setattr(posts_module, "uuid", SimpleNamespace(uuid4=lambda: f"uuid{next(uuid_counter)}"))
    monkeypatch.setattr(posts_module, "logger", FakeLogger(events))
    monkeypatch.setattr(summary, "record_post", fake_record_post)

    arguments = {
        "movie_id": "m1",
        "keyword_id": "k1",
        "keyword": "Quỷ Ăn Tạng",
        "platform": "tiktok",
        "draft": draft,
    }
    arguments.update(call or {})
    try:
        result = asyncio.run(posts_module.post_repo.persist_post(**arguments))
        events.append(["result", result])
    except Exception as exc:  # noqa: BLE001 - ghi lại kiểu và nội dung ngoại lệ
        events.append(["raised", f"{type(exc).__name__}: {exc}"])
    events.append(["d1_left", len(results)])
    return events


SCENARIOS = {
    "not_configured": lambda: {"draft": _draft(), "d1_results": [], "configured": False},
    "unregistered_platform": lambda: {"draft": _draft(), "d1_results": [], "call": {"platform": "myspace"}},
    "no_external_id": lambda: {"draft": _draft(external_id=None), "d1_results": []},
    "empty_content": lambda: {"draft": _draft(content=None), "d1_results": []},
    "short_content": lambda: {"draft": _draft(content="  hay  "), "d1_results": []},
    "insert_ok_substring_match": lambda: {"draft": _draft(), "d1_results": [[], []]},
    "insert_ok_labeled": lambda: {
        "draft": _draft(media=None, raw=None),
        "d1_results": [[], []],
        "call": {"ai_relevant": False, "relevance_label": "not_related", "relevance_confidence": 0.8},
    },
    "insert_ok_ai_relevant_true": lambda: {
        "draft": _draft(like_count=None, transcript={"text": "x"}),
        "d1_results": [[], []],
        "call": {"ai_relevant": True, "relevance_label": "related", "relevance_confidence": 0.95},
    },
    "insert_fails": lambda: {"draft": _draft(), "d1_results": [[], None]},
    "select_returns_none": lambda: {"draft": _draft(), "d1_results": [None, []]},
    "update_unchanged": lambda: {"draft": _draft(), "d1_results": [[_existing()], []]},
    "update_changed": lambda: {"draft": _draft(like_count=9), "d1_results": [[_existing()], []]},
    "update_keeps_view_count": lambda: {
        "draft": _draft(view_count=0),
        "d1_results": [[_existing(view_count=777)], []],
    },
    "update_keeps_reply_count": lambda: {
        "draft": _draft(reply_count=None),
        "d1_results": [[_existing(reply_count=4)], []],
    },
    "update_reply_count_missing_key": lambda: {
        "draft": {key: value for key, value in _draft().items() if key != "reply_count"},
        "d1_results": [[_existing(reply_count=4)], []],
    },
    "update_labeled": lambda: {
        "draft": _draft(like_count=6),
        "d1_results": [[_existing()], []],
        "call": {"relevance_label": "uncertain", "relevance_confidence": 0.4, "ai_relevant": False},
    },
    "update_fails": lambda: {"draft": _draft(like_count=9), "d1_results": [[_existing()], None]},
}

PINS = {
    "empty_content": "5d535adb9508e914",
    "insert_fails": "b49541b725ef731b",
    "insert_ok_ai_relevant_true": "2b0f8359df3d9076",
    "insert_ok_labeled": "6c7f6aed024096f8",
    "insert_ok_substring_match": "016b4f611397bccc",
    "no_external_id": "12b95c19033f32e2",
    "not_configured": "12b95c19033f32e2",
    "select_returns_none": "016b4f611397bccc",
    "short_content": "5d535adb9508e914",
    "unregistered_platform": "12b95c19033f32e2",
    "update_changed": "db441189f1b1f327",
    "update_fails": "6e5f54918d8edd23",
    "update_keeps_reply_count": "c73572416f88258e",
    "update_keeps_view_count": "ea104d45def68d4a",
    "update_labeled": "9072ded55b2f6df9",
    "update_reply_count_missing_key": "c91711d38f621d76",
    "update_unchanged": "45d45bed330c5717",
}


@pytest.mark.parametrize("name", sorted(SCENARIOS))
def test_persist_post_pin(name, monkeypatch):
    """Vết của kịch bản phải giống hệt bản chụp từ code gốc."""
    trace = _run(**SCENARIOS[name](), monkeypatch=monkeypatch)
    actual = digest(trace)
    if os.environ.get("PIN_DUMP"):
        print("==", name, actual)
        for event in trace:
            print("  ", json.dumps(event, ensure_ascii=False, default=repr)[:330])
    assert actual == PINS.get(name), f"PIN {name} {actual}\n{trace}"

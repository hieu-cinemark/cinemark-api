"""Ghim hành vi enqueue_weekly_job (app/services/omar/omar_comments.py) cho đợt refactor 5.

Từ khoá, truy vấn video, Redis giả: mỗi kịch bản ghi lại đối số truyền cho các truy vấn, trạng thái Redis sau cùng (hàng đợi,
mốc tuần, bản ghi lượt), log và giá trị trả về, rồi so mã băm với bản chụp từ code gốc.
"""

import asyncio
import json
import os
from datetime import UTC, datetime

import pytest

from app.core.config import settings
from app.services.omar import omar_comments as oc
from tests.support.omar_queue import OmarQueueRedis
from tests.support.pin_helpers import FakeLogger, digest

FIXED_NOW = datetime(2026, 12, 7, 3, 0, tzinfo=UTC)


class _FrozenDatetime(datetime):
    @classmethod
    def now(cls, tz=None):
        return FIXED_NOW.astimezone(tz) if tz else FIXED_NOW


def _row(post_id, external_id, replies=5):
    return {"id": post_id, "external_id": external_id, "reply_count": replies}


KEYWORDS = [{"id": "k1", "keyword": "#phim"}, {"id": 2, "keyword": "tu khoa"}]


def _run(
    *,
    keywords=KEYWORDS,
    top=None,
    rest=None,
    selected=(),
    all_enabled=False,
    existing=(),
    cadence="daily",
    call=None,
    top_limit=2,
    byte_keys=False,
    monkeypatch,
):
    events: list = []
    redis = OmarQueueRedis()
    for video_id in existing:
        redis.hashes.setdefault(oc.JOBS_KEY, {})[video_id] = "{}"
    original_hkeys = redis.hkeys

    async def hkeys(key):
        keys = await original_hkeys(key)
        if byte_keys:
            return keys
        return [item.decode() for item in keys]

    redis.hkeys = hkeys
    original_set = redis.set

    async def set_value(key, value, **kwargs):
        events.append(["redis_set", key, value, kwargs])
        return await original_set(key, value, **kwargs)

    redis.set = set_value

    async def fake_keywords():
        return keywords

    async def fake_top(keyword_ids, since, limit):
        events.append(["top_videos", keyword_ids, since, limit])
        return top or {}

    async def fake_all(keyword_ids):
        events.append(["all_videos", keyword_ids])
        return rest or {}

    async def fake_selected():
        return list(selected)

    async def fake_all_enabled():
        return all_enabled

    monkeypatch.setattr(oc, "datetime", _FrozenDatetime)
    monkeypatch.setattr(oc, "get_redis_client", lambda: redis)
    monkeypatch.setattr(oc, "comment_keywords", fake_keywords)
    monkeypatch.setattr(oc, "_top_videos", fake_top)
    monkeypatch.setattr(oc, "_all_videos", fake_all)
    monkeypatch.setattr(oc, "selected_keyword_ids", fake_selected)
    monkeypatch.setattr(oc, "all_videos_enabled", fake_all_enabled)
    monkeypatch.setattr(oc, "logger", FakeLogger(events))
    monkeypatch.setattr(settings, "omar_comments_cadence", cadence)
    monkeypatch.setattr(settings, "omar_comments_top_per_hashtag", top_limit)

    try:
        events.append(["result", asyncio.run(oc.enqueue_weekly_job(**(call or {})))])
    except Exception as exc:  # noqa: BLE001 - ghi lại kiểu ngoại lệ
        events.append(["raised", f"{type(exc).__name__}: {exc}"])
    events.append(["jobs", dict(sorted(redis.hashes.get(oc.JOBS_KEY, {}).items()))])
    events.append(["values", dict(sorted(redis.values.items()))])
    return events


SCENARIOS = {
    "no_keywords": lambda: {"keywords": []},
    "top_only": lambda: {"top": {"k1": [_row("p1", "v1"), _row("p2", "v2", 9)], "2": [_row("p3", "v3")]}},
    "duplicate_video_across_keywords": lambda: {
        "top": {"k1": [_row("p1", "v1")], "2": [_row("p1", "v1"), _row("p3", "v3")]}
    },
    "skips_existing_and_empty_ids": lambda: {
        "top": {"k1": [_row("p1", "v1"), _row("p2", ""), {"id": "p4", "reply_count": None}], "2": [_row("p3", "v3")]},
        "existing": ["v1"],
    },
    "existing_bytes_keys": lambda: {"top": {"k1": [_row("p1", "v1")]}, "existing": ["v1"], "byte_keys": True},
    "all_videos_selected_and_enabled": lambda: {
        "top": {"k1": [_row("p1", "v1")]},
        "rest": {"k1": [_row("p5", "v5", 0)], "2": [_row("p6", "v6", 3)]},
        "selected": ["k1"],
        "all_enabled": True,
    },
    "all_videos_enabled_but_none_selected": lambda: {
        "top": {"k1": [_row("p1", "v1")]},
        "rest": {"k1": [_row("p5", "v5")]},
        "all_enabled": True,
    },
    "selected_but_all_videos_off": lambda: {
        "top": {"k1": [_row("p1", "v1")]},
        "rest": {"k1": [_row("p5", "v5")]},
        "selected": ["k1"],
    },
    "weekly_cadence_reason_and_week": lambda: {"top": {"k1": [_row("p1", "v1")]}, "cadence": "weekly"},
    "manual_trigger_and_week": lambda: {
        "top": {"k1": [_row("p1", "v1")]},
        "call": {"week": "2026-W49", "trigger": "manual"},
    },
    "nothing_to_add_keeps_queue_untouched": lambda: {"top": {"k1": [_row("p1", "v1")]}, "existing": ["v1", "vold"]},
    "reply_count_non_numeric_none": lambda: {"top": {"k1": [{"id": "p1", "external_id": "v1", "reply_count": None}]}},
}

PINS = {
    "all_videos_enabled_but_none_selected": "0df85e81f636bc2e",
    "all_videos_selected_and_enabled": "4c03ad0b4191a27b",
    "duplicate_video_across_keywords": "9201aef5788e4560",
    "existing_bytes_keys": "0015fd70431fe631",
    "manual_trigger_and_week": "ef60c29fec6c9bca",
    "no_keywords": "9b29dcb497abcfc8",
    "nothing_to_add_keeps_queue_untouched": "826c0bd22e852cd9",
    "reply_count_non_numeric_none": "fbbb073d12bb1995",
    "selected_but_all_videos_off": "0df85e81f636bc2e",
    "skips_existing_and_empty_ids": "a1dad67122b6280a",
    "top_only": "b474b312a73a5ead",
    "weekly_cadence_reason_and_week": "23e32c0826dad5de",
}


@pytest.mark.parametrize("name", sorted(SCENARIOS))
def test_enqueue_pin(name, monkeypatch):
    """Vết của kịch bản phải giống hệt bản chụp từ code gốc."""
    trace = _run(**SCENARIOS[name](), monkeypatch=monkeypatch)
    actual = digest(trace)
    if os.environ.get("PIN_DUMP"):
        print("==", name, actual)
        for event in trace:
            print("  ", json.dumps(event, ensure_ascii=False, default=repr)[:300])
    assert actual == PINS.get(name), f"PIN {name} {actual}\n{trace}"

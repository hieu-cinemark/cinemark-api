"""Ghim hành vi process_queue (app/services/omar/omar_comments.py) cho đợt refactor 5.

Omar API, Kafka, Redis, D1 giả: mỗi kịch bản ghi lại theo thứ tự lời gọi API (đường dẫn + tham số), lần gửi Kafka, câu SQL ghi
posts, trạng thái Redis cuối, số liệu `stats`, log và ngoại lệ, rồi so mã băm với bản chụp từ code gốc.
"""

import asyncio
import json
import os
from datetime import UTC, datetime

import pytest

from app.clients.connectors.omar import OmarStop
from app.core.config import settings
from app.services.omar import omar_comments as oc
from app.services.omar.omar_budget import Budget
from tests.support.omar_queue import OmarQueueRedis
from tests.support.pin_helpers import FakeLogger, digest

FIXED_NOW = datetime(2026, 12, 7, 3, 0, tzinfo=UTC)


class _FrozenDatetime(datetime):
    @classmethod
    def now(cls, tz=None):
        return FIXED_NOW


def _comment(cid, replies=0):
    return {"cid": cid, "text": f"bình luận {cid}", "reply_comment_total": replies, "user": {"uid": "u1"}}


def _job(video_id, **extra):
    base = {"video_id": video_id, "post_id": f"post_{video_id}", "rank": 0, "reply_count": 3}
    base.update(extra)
    return base


def _run(
    *,
    jobs,
    responses,
    limit=100,
    workers=1,
    replies=True,
    stop_after=None,
    bad_comment_ids=(),
    with_last_job=True,
    monkeypatch,
):
    events: list = []
    redis = OmarQueueRedis()
    for job in jobs:
        redis.hashes.setdefault(oc.JOBS_KEY, {})[job["video_id"]] = json.dumps(job)
    if with_last_job:
        redis.values[oc.LAST_JOB_KEY] = json.dumps({"comments": 0, "replies": 0, "published": 0, "finished_at": None})
    calls = {"count": 0}

    async def fake_omar_get(client, wait, api_key, path, params):
        events.append(["omar_get", path, params, api_key])
        response = responses.get(f"{path}:{params.get('video')}:{params.get('cursor')}:{params.get('comment_id')}")
        if isinstance(response, Exception):
            raise response
        return response

    async def fake_publish(key, value):
        events.append(["publish", key, value["comment_id"], value["post_id"]])
        return value["comment_id"] not in bad_comment_ids

    async def fake_d1_exec(stmt, **kwargs):
        compiled = stmt.compile()
        events.append(["d1", str(compiled), {key: str(value) for key, value in compiled.params.items()}, kwargs])
        return []

    def should_stop():
        calls["count"] += 1
        return stop_after is not None and calls["count"] > stop_after

    monkeypatch.setattr(oc, "omar_get", fake_omar_get)
    monkeypatch.setattr(oc, "publish_raw_comment", fake_publish)
    monkeypatch.setattr(oc, "d1_exec", fake_d1_exec)
    monkeypatch.setattr(oc, "get_redis_client", lambda: redis)
    monkeypatch.setattr(oc, "datetime", _FrozenDatetime)
    monkeypatch.setattr(oc, "logger", FakeLogger(events))
    monkeypatch.setattr(settings, "omar_comments_replies", replies)
    monkeypatch.setattr(settings, "omar_concurrency", 3)

    stats = {"requests": 0, "failed": 0}
    pacer = type("PacerStub", (), {"wait": staticmethod(lambda: None)})()
    outcome = "returned"
    try:
        asyncio.run(oc.process_queue(object(), pacer, "KEY", Budget(limit), stats, should_stop, workers))
    except Exception as exc:  # noqa: BLE001 - ghi lại kiểu ngoại lệ
        outcome = f"{type(exc).__name__}: {exc}"
    events.append(["outcome", outcome])
    events.append(["stats", dict(sorted(stats.items()))])
    events.append(
        ["jobs_left", {key: json.loads(value) for key, value in sorted(redis.hashes.get(oc.JOBS_KEY, {}).items())}]
    )
    events.append(["last_job", redis.values.get(oc.LAST_JOB_KEY)])
    events.append(["seen", sorted(redis.sets.get(oc._SPIDER_SEEN_COMMENTS_KEY, set()))])
    return events


def _page(*comments, next_cursor=None):
    data = {"comments": list(comments)}
    if next_cursor is not None:
        data["has_more"] = True
        data["next_cursor"] = next_cursor
    return data


def _replies_page(*replies, next_cursor=None):
    data = {"replies": list(replies)}
    if next_cursor is not None:
        data["has_more"] = True
        data["next_cursor"] = next_cursor
    return data


SCENARIOS = {
    "empty_queue": lambda: {"jobs": [], "responses": {}},
    "single_page_done": lambda: {
        "jobs": [_job("v1")],
        "responses": {"comments:v1:0:None": _page(_comment("c1"), _comment("c2"))},
    },
    "single_page_non_dict_response": lambda: {"jobs": [_job("v1")], "responses": {"comments:v1:0:None": ["x"]}},
    "unmappable_comment_skipped": lambda: {
        "jobs": [_job("v1")],
        "responses": {"comments:v1:0:None": _page({"text": "no id"}, _comment("c1"), "junk")},
    },
    "three_pages_cursor_saved": lambda: {
        "jobs": [_job("v1")],
        "responses": {
            "comments:v1:0:None": _page(_comment("c1"), next_cursor="20"),
            "comments:v1:20:None": _page(_comment("c2"), next_cursor="40"),
            "comments:v1:40:None": _page(_comment("c3")),
        },
        "bad_comment_ids": ("c2",),
    },
    "resume_from_cursor_and_pages": lambda: {
        "jobs": [_job("v1", cursor="40", pages=1999, comments=7)],
        "responses": {
            "comments:v1:40:None": _page(_comment("c3"), next_cursor="60"),
            "comments:v1:60:None": _page(_comment("c4")),
        },
    },
    "replies_fetched_and_paged": lambda: {
        "jobs": [_job("v1", reply_count=9)],
        "responses": {
            "comments:v1:0:None": _page(_comment("c1", replies=3), _comment("c2", replies=0)),
            "comment_replies:v1:0:c1": _replies_page(_comment("r1"), next_cursor="5"),
            "comment_replies:v1:5:c1": _replies_page(_comment("r2"), {"cid": ""}),
        },
    },
    "replies_disabled": lambda: {
        "jobs": [_job("v1")],
        "responses": {"comments:v1:0:None": _page(_comment("c1", replies=3))},
        "replies": False,
    },
    "replies_skip_already_replied": lambda: {
        "jobs": [_job("v1", replied=["c1"])],
        "responses": {
            "comments:v1:0:None": _page(_comment("c1", replies=3), _comment("c2", replies=1)),
            "comment_replies:v1:0:c2": _replies_page(_comment("r9")),
        },
    },
    "reply_request_returns_none": lambda: {
        "jobs": [_job("v1")],
        "responses": {"comments:v1:0:None": _page(_comment("c1", replies=3))},
    },
    "budget_exhausted_on_first_call": lambda: {
        "jobs": [_job("v1")],
        "responses": {"comments:v1:0:None": _page(_comment("c1"))},
        "limit": 0,
    },
    "budget_exhausted_mid_replies": lambda: {
        "jobs": [_job("v1")],
        "responses": {
            "comments:v1:0:None": _page(_comment("c1", replies=3), _comment("c2", replies=3)),
            "comment_replies:v1:0:c1": _replies_page(_comment("r1")),
        },
        "limit": 2,
    },
    "omar_stop_raised": lambda: {
        "jobs": [_job("v1"), _job("v2", rank=1)],
        "responses": {"comments:v1:0:None": OmarStop("quota")},
    },
    "generic_error_keeps_job": lambda: {
        "jobs": [_job("v1"), _job("v2", rank=1)],
        "responses": {
            "comments:v1:0:None": RuntimeError("boom"),
            "comments:v2:0:None": _page(_comment("c9")),
        },
    },
    "should_stop_before_start": lambda: {
        "jobs": [_job("v1")],
        "responses": {"comments:v1:0:None": _page(_comment("c1"))},
        "stop_after": 0,
    },
    "should_stop_between_pages": lambda: {
        "jobs": [_job("v1")],
        "responses": {
            "comments:v1:0:None": _page(_comment("c1"), next_cursor="20"),
            "comments:v1:20:None": _page(_comment("c2")),
        },
        "stop_after": 2,
    },
    "two_workers_three_jobs": lambda: {
        "jobs": [_job("v1"), _job("v2", rank=1), _job("v3", rank=2)],
        "responses": {
            "comments:v1:0:None": _page(_comment("a1")),
            "comments:v2:0:None": _page(_comment("b1")),
            "comments:v3:0:None": _page(_comment("c1")),
        },
        "workers": 2,
    },
    "default_workers_none": lambda: {
        "jobs": [_job("v1"), _job("v2", rank=1)],
        "responses": {
            "comments:v1:0:None": _page(_comment("a1")),
            "comments:v2:0:None": _page(_comment("b1")),
        },
        "workers": None,
    },
    "no_last_job_record": lambda: {
        "jobs": [_job("v1", reason="manual", reply_count=0)],
        "responses": {"comments:v1:0:None": _page(_comment("c1"))},
        "with_last_job": False,
    },
}

PINS = {
    "budget_exhausted_mid_replies": "967bdda51df37823",
    "budget_exhausted_on_first_call": "53e1cda311e2fb5d",
    "default_workers_none": "92a6be8d681cc585",
    "empty_queue": "246e7fe375c21ac0",
    "generic_error_keeps_job": "2f4e3efed81763dd",
    "no_last_job_record": "062c458572d3f328",
    "omar_stop_raised": "8ff3d2e0ab1c0d62",
    "replies_disabled": "67f8b1f689b2b730",
    "replies_fetched_and_paged": "d49f5adc8dfb03b3",
    "replies_skip_already_replied": "62a74484e634b31f",
    "reply_request_returns_none": "ba41fad657598dac",
    "resume_from_cursor_and_pages": "32edccdea50dc28b",
    "should_stop_before_start": "53e1cda311e2fb5d",
    "should_stop_between_pages": "bd57bd40ffd5fb45",
    "single_page_done": "149f290626712c2f",
    "single_page_non_dict_response": "22c13de81edf447a",
    "three_pages_cursor_saved": "0d071091604ede98",
    "two_workers_three_jobs": "c74961a697d91626",
    "unmappable_comment_skipped": "7e30ef286275d877",
}


@pytest.mark.parametrize("name", sorted(SCENARIOS))
def test_process_queue_pin(name, monkeypatch):
    """Vết của kịch bản phải giống hệt bản chụp từ code gốc."""
    trace = _run(**SCENARIOS[name](), monkeypatch=monkeypatch)
    actual = digest(trace)
    if os.environ.get("PIN_DUMP"):
        print("==", name, actual)
        for event in trace:
            print("  ", json.dumps(event, ensure_ascii=False, default=repr)[:260])
    assert actual == PINS.get(name), f"PIN {name} {actual}\n{trace}"

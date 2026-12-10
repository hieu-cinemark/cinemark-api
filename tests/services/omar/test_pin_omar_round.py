"""Ghim hành vi run_omar_round (app/services/omar/omar_tiktok.py) cho đợt refactor 5: kết quả trả về, thống kê, log và lời gọi
tạm dừng theo từng kịch bản (dùng lại phụ thuộc giả của tests/support/omar_round.py)."""

import asyncio
import json
import os
from unittest.mock import AsyncMock

import pytest

from app.services.omar import omar_tiktok as ot
from tests.support.omar_round import RAW, setup_omar_round
from tests.support.pin_helpers import FakeLogger, digest

_DAY = {"remaining": 100, "resets_in": 3600, "used": 0}


def _usage(day=None, limit=600):
    return {"day": _DAY if day is None else day, "minute": {"limit": limit}}


def _run(
    *,
    setup=None,
    live=None,
    stop=False,
    pause_raises=False,
    req_cap=0,
    hour_cap=0,
    share=None,
    limits=None,
    monkeypatch,
):
    events: list = []
    redis, calls, pause = setup_omar_round(monkeypatch, **(setup or {}))
    monkeypatch.setattr(ot, "logger", FakeLogger(events))
    monkeypatch.setattr(ot, "_stop_requested", stop)
    monkeypatch.setattr(ot, "omar_requests_cap", AsyncMock(return_value=req_cap))
    monkeypatch.setattr(ot.settings, "omar_requests_per_hour", hour_cap)
    if share is not None:
        monkeypatch.setattr(ot.settings, "omar_comments_budget_share", share)
    if limits is not None:
        monkeypatch.setattr(ot, "omar_limits", AsyncMock(return_value=limits))
    set_pause = AsyncMock()
    monkeypatch.setattr(ot, "set_pause", set_pause)
    if pause_raises:
        pause.side_effect = RuntimeError("redis down")
    try:
        result = asyncio.run(ot.run_omar_round(live))
        events.append(["result", result])
    except Exception as exc:  # noqa: BLE001 - ghi lại kiểu ngoại lệ
        events.append(["raised", f"{type(exc).__name__}: {exc}"])
    events.append(["calls", sorted(calls)])
    events.append(
        [
            "pause_calls",
            [
                [type(arg).__name__ if i == 2 else arg for i, arg in enumerate(call.args)]
                for call in pause.await_args_list
            ],
        ]
    )
    events.append(["set_pause", [[call.args[0], type(call.args[1]).__name__] for call in set_pause.await_args_list]])
    events.append(["state", {key: sorted(json.loads(value)) for key, value in sorted(redis.state.items())}])
    events.append(["live", None if live is None else dict(sorted(live.items()))])
    return events


SCENARIOS = {
    "normal": dict,
    "live_dict": lambda: {"live": {}},
    "no_key": lambda: {"setup": {"api_key": ""}},
    "no_keyword_with_hash": lambda: {"setup": {"keywords": [{"id": "kw9", "keyword": "plain", "movie_id": "m"}]}},
    "no_budget_sets_quota_pause": lambda: {"setup": {"usage": _usage({"remaining": 10, "resets_in": 600, "used": 90})}},
    "no_budget_without_reset": lambda: {"setup": {"usage": _usage({"remaining": 0, "used": 100})}},
    "usage_missing": lambda: {"setup": {"usage": {}}},
    "request_cap_lowers_per_minute": lambda: {"req_cap": 30},
    "hour_cap_applied": lambda: {"hour_cap": 20},
    "daily_cap_and_workers_from_limits": lambda: {"limits": {"daily_requests": 60, "concurrency": 1}},
    "comment_share_changes_budget": lambda: {"share": 0.5},
    "stop_requested_skips_pause": lambda: {"stop": True},
    "pause_failure_logged": lambda: {"pause_raises": True},
    "single_keyword": lambda: {
        "setup": {
            "keywords": [{"id": "kw2", "keyword": "#beta", "movie_id": "m2"}],
            "pages": {("beta", "0"): ([RAW, RAW], None, "h2")},
        }
    },
}

PINS = {
    "comment_share_changes_budget": "2463c9f9fb01edc6",
    "daily_cap_and_workers_from_limits": "d22b154c5fcfcc35",
    "hour_cap_applied": "2463c9f9fb01edc6",
    "live_dict": "6523fd25fa4c47b3",
    "no_budget_sets_quota_pause": "623fe1fb10a46a3e",
    "no_budget_without_reset": "08be5a60e40f3464",
    "no_key": "a962400c3ec36756",
    "no_keyword_with_hash": "0a8d80ee4e8079e5",
    "normal": "2463c9f9fb01edc6",
    "pause_failure_logged": "fe820dc04ac9eff3",
    "request_cap_lowers_per_minute": "361190e1960e6ff4",
    "single_keyword": "ab5952e34d4ea970",
    "stop_requested_skips_pause": "d3f8e0a53a39ec9e",
    "usage_missing": "2463c9f9fb01edc6",
}


@pytest.mark.parametrize("name", sorted(SCENARIOS))
def test_run_omar_round_pin(name, monkeypatch):
    """Vết của kịch bản phải giống hệt bản chụp từ code gốc."""
    trace = _run(**SCENARIOS[name](), monkeypatch=monkeypatch)
    actual = digest(trace)
    if os.environ.get("PIN_DUMP"):
        print("==", name, actual)
        for event in trace:
            print("  ", json.dumps(event, ensure_ascii=False, default=repr)[:300])
    assert actual == PINS.get(name), f"PIN {name} {actual}\n{trace}"

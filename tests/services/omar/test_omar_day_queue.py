"""Hashtag cào lại theo ngày VN (kể cả đổi ngày giữa lượt), dọn hàng đợi bình luận khi đổi từ khoá, và cờ chạy/dừng qua Redis
giữa hai "tiến trình" (web và scheduler)."""

import asyncio
import json
from datetime import UTC, datetime
from unittest.mock import AsyncMock

import pytest

from app.core.config import settings
from app.services.omar import comments as oc
from app.services.omar import control
from app.services.omar import tiktok as ot
from app.services.omar.budget import Budget
from app.workers.scheduler import omar as scheduler_omar
from tests.support.omar_queue import OmarQueueRedis
from tests.support.omar_round import FakeRedis, setup_omar_round


def _new_round(state, now):
    return ot._OmarRound(client=None, api_key="k", redis=None, state=state, stats={}, pacer=None, spend=None, now=now)


def test_hashtag_done_yesterday_evening_is_due_this_morning(monkeypatch):
    monkeypatch.setattr(settings, "omar_recrawl_days", 1)
    # 08:00 sáng 07/12 giờ VN = 01:00 UTC
    now = datetime(2026, 12, 7, 1, 0, tzinfo=UTC)
    state = {
        "evening": {"done_at": "2026-12-06T13:00:00+00:00"},  # 20:00 VN ngày 06/12
        "today": {"done_at": "2026-12-07T01:00:00+00:00"},  # 08:00 VN ngày 07/12
        "just_after_midnight": {"done_at": "2026-12-06T17:30:00+00:00"},  # 00:30 VN ngày 07/12
        "broken": {"done_at": "not a date"},
    }
    round_state = _new_round(state, now)
    results = {}

    for keyword_id in state:
        results[keyword_id] = round_state.todo({"id": keyword_id, "movie_id": "m"})
    assert results == {"evening": True, "today": False, "just_after_midnight": False, "broken": True}


def test_recrawl_days_counts_vn_calendar_days(monkeypatch):
    monkeypatch.setattr(settings, "omar_recrawl_days", 2)
    now = datetime(2026, 12, 7, 1, 0, tzinfo=UTC)
    round_state = _new_round(
        {"a": {"done_at": "2026-12-06T13:00:00+00:00"}, "b": {"done_at": "2026-12-05T13:00:00+00:00"}}, now
    )
    assert not round_state.todo({"id": "a"})
    assert round_state.todo({"id": "b"})


def test_round_replans_when_it_crosses_the_vn_midnight(monkeypatch):
    monkeypatch.setattr(settings, "omar_recrawl_days", 1)
    # Lượt bắt đầu 23:00 VN ngày 07/12 (16:00 UTC); beta xong 22:00 VN cùng ngày nên chưa tới hạn.
    clock = [datetime(2026, 12, 7, 16, 0, tzinfo=UTC)]
    beta_done = datetime(2026, 12, 7, 15, 0, tzinfo=UTC).isoformat()
    state = {"kw2": json.dumps({"done_at": beta_done, "pages": 1, "info_at": beta_done})}
    _redis, calls, _pause = setup_omar_round(monkeypatch, redis=FakeRedis(state))
    monkeypatch.setattr(ot, "_now_utc", lambda: clock[0])
    original_fetch = ot.fetch_page

    async def crossing_fetch(client, pacer, key, tag, cursor, hashtag_id=None):
        # Sau trang đầu của alpha thì đồng hồ qua 00:30 VN ngày 08/12 (17:30 UTC).
        clock[0] = datetime(2026, 12, 7, 17, 30, tzinfo=UTC)
        return await original_fetch(client, pacer, key, tag, cursor, hashtag_id)

    monkeypatch.setattr(ot, "fetch_page", crossing_fetch)
    live: dict = {}
    result = asyncio.run(ot.run_omar_round(live))
    assert ("alpha", "0") in calls and ("beta", "0") in calls
    assert result["replans"] == 1 and result["keywords"] == 2


def test_round_without_day_change_does_not_replan(monkeypatch):
    clock = [datetime(2026, 12, 7, 16, 0, tzinfo=UTC)]
    beta_done = datetime(2026, 12, 7, 15, 0, tzinfo=UTC).isoformat()
    state = {"kw2": json.dumps({"done_at": beta_done, "pages": 1, "info_at": beta_done})}
    _redis, calls, _pause = setup_omar_round(monkeypatch, redis=FakeRedis(state))
    monkeypatch.setattr(ot, "_now_utc", lambda: clock[0])
    result = asyncio.run(ot.run_omar_round({}))
    assert ("beta", "0") not in calls
    assert "replans" not in result


def _queue_world(monkeypatch, selected=("k1",)):
    redis = OmarQueueRedis()
    keywords = [{"id": "k1", "keyword": "#phim"}, {"id": "k2", "keyword": "#khac"}]
    selected_ids = list(selected)

    async def fake_enabled(platform=None):
        return keywords

    monkeypatch.setattr(oc, "get_redis_client", lambda: redis)
    monkeypatch.setattr(oc, "get_enabled_keywords", fake_enabled)
    monkeypatch.setattr(oc, "selected_keyword_ids", AsyncMock(return_value=selected_ids))

    return redis


def test_changing_the_keyword_list_removes_old_jobs_and_resets_the_week(monkeypatch):
    redis = _queue_world(monkeypatch)
    redis.hashes[oc.JOBS_KEY] = {
        "v1": json.dumps({"video_id": "v1", "hashtag": "#phim", "keyword_id": "k1"}),
        "v2": json.dumps({"video_id": "v2", "hashtag": "#khac", "keyword_id": "k2"}),
        "v3": json.dumps({"video_id": "v3", "hashtag": "#Khac"}),  # job cũ chưa có keyword_id
        "v4": json.dumps({"video_id": "v4", "hashtag": "PHIM"}),
    }
    redis.values[oc.WEEK_KEY] = "2026-12-07"
    removed = asyncio.run(oc.purge_unwanted_jobs())
    assert removed == 2
    assert sorted(redis.hashes[oc.JOBS_KEY]) == ["v1", "v4"]
    assert oc.WEEK_KEY not in redis.values


def test_empty_selection_keeps_every_enabled_hashtag(monkeypatch):
    redis = _queue_world(monkeypatch, selected=())
    redis.hashes[oc.JOBS_KEY] = {
        "v1": json.dumps({"video_id": "v1", "hashtag": "#phim", "keyword_id": "k1"}),
        "v2": json.dumps({"video_id": "v2", "hashtag": "#khac", "keyword_id": "k2"}),
        "v3": json.dumps({"video_id": "v3", "hashtag": "#da_tat", "keyword_id": "k9"}),
    }
    assert asyncio.run(oc.purge_unwanted_jobs()) == 1
    assert sorted(redis.hashes[oc.JOBS_KEY]) == ["v1", "v2"]


def test_new_jobs_carry_the_keyword_id():
    jobs, _ = oc._build_jobs(
        [{"id": "k1", "keyword": "#phim"}],
        {"k1": [{"id": "p1", "external_id": "v1", "reply_count": 2}]},
        {},
        set(),
        "omar_daily",
    )
    job = json.loads(jobs["v1"])
    assert job["keyword_id"] == "k1" and job["hashtag"] == "#phim"


def _run_queue(monkeypatch, redis, jobs, *, get_side_effect=None):
    calls = []

    async def fake_omar_get(client, wait, api_key, path, params):
        calls.append(params["video"])
        if get_side_effect is not None:
            raise get_side_effect

        return {"comments": []}

    monkeypatch.setattr(oc, "omar_get", fake_omar_get)
    monkeypatch.setattr(oc, "d1_exec", AsyncMock(return_value=[]))
    monkeypatch.setattr(oc, "pending_jobs", AsyncMock(return_value=jobs))
    stats = {"requests": 0, "failed": 0}
    pacer = type("PacerStub", (), {"wait": staticmethod(lambda: None)})()
    asyncio.run(oc.process_queue(object(), pacer, "KEY", Budget(100), stats, lambda: False, 1))

    return calls, stats


def test_process_queue_skips_jobs_that_left_the_selection_or_the_queue(monkeypatch):
    redis = _queue_world(monkeypatch)
    wanted = {"video_id": "v1", "post_id": "p1", "hashtag": "#phim", "keyword_id": "k1", "rank": 0}
    unselected = {"video_id": "v2", "post_id": "p2", "hashtag": "#khac", "keyword_id": "k2", "rank": 1}
    removed = {"video_id": "v3", "post_id": "p3", "hashtag": "#phim", "keyword_id": "k1", "rank": 2}
    redis.hashes[oc.JOBS_KEY] = {"v1": json.dumps(wanted), "v2": json.dumps(unselected)}
    calls, _stats = _run_queue(monkeypatch, redis, [wanted, unselected, removed])
    assert calls == ["v1"]
    # v1 xong thì bị xoá, v2 bị dọn vì không còn được chọn; v3 vốn đã không còn trong hàng đợi.
    assert redis.hashes[oc.JOBS_KEY] == {}


def test_failing_job_is_dropped_after_the_error_limit(monkeypatch):
    redis = _queue_world(monkeypatch)
    first = {"video_id": "v1", "post_id": "p1", "hashtag": "#phim", "keyword_id": "k1", "rank": 0}
    last = {
        "video_id": "v2",
        "post_id": "p2",
        "hashtag": "#phim",
        "keyword_id": "k1",
        "rank": 1,
        "errors": oc.MAX_JOB_ERRORS - 1,
    }
    redis.hashes[oc.JOBS_KEY] = {"v1": json.dumps(first), "v2": json.dumps(last)}
    _run_queue(monkeypatch, redis, [first, last], get_side_effect=RuntimeError("boom"))
    assert json.loads(redis.hashes[oc.JOBS_KEY]["v1"])["errors"] == 1
    assert "v2" not in redis.hashes[oc.JOBS_KEY]


class _ControlRedis:
    """Redis giả có TTL bỏ qua: đủ get/set/delete cho cờ điều khiển."""

    def __init__(self):
        self.values = {}

    async def get(self, key):
        return self.values.get(key)

    async def set(self, key, value, **kwargs):
        self.values[key] = value

        return True

    async def delete(self, key):
        self.values.pop(key, None)


@pytest.fixture
def control_world(monkeypatch):
    """Redis giả dùng chung cho control/tiktok/scheduler; trả lại nguyên trạng thái bộ nhớ của lượt sau mỗi test."""
    original = dict(ot._round)
    redis = _ControlRedis()
    monkeypatch.setattr(control, "get_redis_client", lambda: redis)
    monkeypatch.setattr(ot, "get_redis_client", lambda: redis)
    monkeypatch.setattr(control, "HEARTBEAT_SECONDS", 0.01)
    monkeypatch.setattr(ot, "_stop_requested", False)
    ot._round.update(running=False, started_at=None, trigger=None, finished_at=None, stats={})
    yield redis
    ot._round.clear()
    ot._round.update(original)


def test_stop_and_status_work_across_processes(monkeypatch, control_world):
    redis = control_world
    seen = {}

    async def fake_round(live=None):
        # "Tiến trình scheduler" đang chạy lượt: đợi cờ dừng do heartbeat đọc từ Redis.
        for _ in range(300):
            if ot._stop_requested:
                return {"stopped": "manual_stop"}
            await asyncio.sleep(0.01)

        return {"stopped": "timeout"}

    monkeypatch.setattr(ot, "run_omar_round", fake_round)

    async def scenario():
        assert ot.claim_round("schedule")
        task = asyncio.create_task(ot.run_omar_round_tracked("schedule"))

        while control.RUNNING_KEY not in redis.values:
            await asyncio.sleep(0.01)
        # Chuyển sang góc nhìn "tiến trình web": bộ nhớ của nó chưa từng có lượt nào.
        saved = dict(ot._round)
        ot._round.update(running=False, started_at=None, trigger=None)
        seen["running_anywhere"] = await ot.is_running_anywhere()
        status = await ot.round_status_full()
        seen["status_running"] = status["running"]
        seen["status_trigger"] = status["trigger"]
        seen["stopping"] = await ot.request_stop()
        ot._round.update(saved)
        result = await asyncio.wait_for(task, 5)
        seen["result"] = result
        seen["running_after"] = await ot.is_running_anywhere()
        seen["stop_after"] = await control.is_stop_requested()

    asyncio.run(scenario())
    assert seen["running_anywhere"] is True
    assert seen["status_running"] is True and seen["status_trigger"] == "schedule"
    assert seen["stopping"] is True
    assert seen["result"] == {"stopped": "manual_stop"}
    assert seen["running_after"] is False and seen["stop_after"] is False


def test_stop_without_any_running_round_returns_false(control_world):
    assert asyncio.run(ot.request_stop()) is False


def test_run_request_from_web_is_picked_up_by_the_scheduler_tick(monkeypatch, control_world):
    redis = control_world
    monkeypatch.setattr(scheduler_omar.settings, "scheduler_in_web", False)
    monkeypatch.setattr(scheduler_omar.comments, "weekly_enqueue_due", AsyncMock(return_value=False))
    spawned = []

    def fake_spawn(coro):
        spawned.append("spawned")
        coro.close()

    monkeypatch.setattr(scheduler_omar, "spawn", fake_spawn)
    monkeypatch.setattr(scheduler_omar, "get_redis_client", lambda: redis)
    # Web: không có lượt nào đang chạy -> chỉ đặt khoá yêu cầu, không tự chạy trong tiến trình web.
    assert asyncio.run(scheduler_omar.request_omar_run()) is True
    assert control.RUN_REQUEST_KEY in redis.values and not spawned
    # Scheduler: tick kế tiếp nhận yêu cầu và mở đúng một lượt thủ công.
    asyncio.run(scheduler_omar.omar_tick())
    assert spawned == ["spawned"] and control.RUN_REQUEST_KEY not in redis.values
    assert ot._round["running"] is True and ot._round["trigger"] == "manual"
    # Đang chạy (ở tiến trình nào cũng vậy) thì không nhận yêu cầu mới.
    assert asyncio.run(scheduler_omar.request_omar_run()) is False
    assert control.RUN_REQUEST_KEY not in redis.values

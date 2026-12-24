"""Đặc tả hành vi của run_omar_round (lượt cào hashtag TikTok qua Omar, gọi API trả phí): chạy với các phụ thuộc giả để mọi
thay đổi cấu trúc hàm này phải giữ nguyên số request, thống kê, trạng thái lưu Redis và các đường bỏ qua."""

import asyncio
import json
from unittest.mock import AsyncMock

from app.services.omar import tiktok as ot
from tests.support.omar_round import RAW, FakeRedis, setup_omar_round


def run(live=None):
    return asyncio.run(ot.run_omar_round(live))


def test_new_hashtags_are_crawled_to_the_end_and_state_is_saved(monkeypatch):
    redis, calls, pause = setup_omar_round(monkeypatch)
    result = run()
    assert sorted(calls) == [("alpha", "0"), ("alpha", "c1"), ("beta", "0")]
    assert result["finished"] == 2 and result["videos"] == 3 and result["published"] == 3
    assert result["keywords"] == 2 and result["pending_keywords"] == 0 and result["failed"] == 0
    # 3 trang + 2 lần làm mới hashtag_info; mỗi request trừ một đơn vị ngân sách
    assert result["requests"] == 5 and result["budget"] == 50  # 100 còn lại - 50 dự trữ chạy tay
    state = {k: json.loads(v) for k, v in redis.state.items()}
    assert state["kw1"]["done_at"] and state["kw1"]["cursor"] is None and state["kw1"]["pages"] == 2
    assert state["kw2"]["done_at"] and state["kw2"]["pages"] == 1
    assert state["kw1"]["video_count"] == 10 and state["kw1"]["hashtag_id"] == "h1"
    pause.assert_awaited_once()


def test_live_stats_dict_is_updated_in_place(monkeypatch):
    setup_omar_round(monkeypatch)
    live: dict = {}
    result = run(live)
    assert live["finished"] == 2 and live["requests"] == result["requests"]


def test_without_key_or_keywords_the_round_is_skipped(monkeypatch):
    setup_omar_round(monkeypatch, api_key="")
    assert run()["skipped"] == "no_key"
    setup_omar_round(monkeypatch, keywords=[{"id": "kw9", "keyword": "plain-no-hash", "movie_id": "m"}])
    assert run()["skipped"] == "no_keywords"


def test_no_budget_skips_the_round_and_sets_a_quota_pause(monkeypatch):
    setup_omar_round(
        monkeypatch, usage={"day": {"remaining": 10, "resets_in": 600, "used": 90}, "minute": {"limit": 600}}
    )
    set_pause = AsyncMock()
    monkeypatch.setattr(ot, "set_pause", set_pause)
    monkeypatch.setattr(ot.settings, "omar_daily_reserve", 50)
    result = run()
    assert result["skipped"] == "no_budget"
    assert set_pause.await_args.args[0] == "quota"


def test_finished_hashtag_is_not_recrawled_on_the_same_vn_day(monkeypatch):
    """Hashtag vừa xong hôm nay (ngày VN) thì chưa cào lại; quy tắc ngày VN chi tiết ở test_omar_day_queue.py."""
    from datetime import UTC, datetime

    done = {
        "kw1": json.dumps(
            {"done_at": datetime.now(tz=UTC).isoformat(), "pages": 4, "info_at": datetime.now(tz=UTC).isoformat()}
        )
    }
    _redis, calls, _ = setup_omar_round(monkeypatch, redis=FakeRedis(done))
    run()
    assert ("alpha", "0") not in calls and ("beta", "0") in calls


def test_first_page_error_on_a_never_crawled_hashtag_marks_it_missing(monkeypatch):
    """Hashtag chưa từng lấy được trang nào mà trang 1 lỗi = không có trên TikTok: đánh dấu missing, kiểm tra lại sau."""
    redis, calls, _ = setup_omar_round(monkeypatch)

    async def flaky(client, pacer, key, tag, cursor, hashtag_id=None):
        calls.append((tag, cursor))
        if tag == "beta":
            raise RuntimeError("boom")
        return ([RAW], None, "h1")

    monkeypatch.setattr(ot, "fetch_page", flaky)
    result = run()
    assert result["failed"] == 1 and result["missing"] == 1 and result["finished"] == 1
    state = {k: json.loads(v) for k, v in redis.state.items()}
    assert state["kw2"]["missing_at"] and "done_at" not in state["kw2"]
    assert state["kw1"]["done_at"]


def test_omar_stop_halts_the_round_and_is_reported(monkeypatch):
    setup_omar_round(monkeypatch)

    async def stop(*a, **k):
        raise ot.OmarStop("daily_limit: Daily limit reached")

    monkeypatch.setattr(ot, "fetch_page", stop)
    result = run()
    assert result["stopped"].startswith("daily_limit") and result["finished"] == 0


def test_empty_pages_mid_hashtag_are_retried_then_treated_as_a_normal_page(monkeypatch):
    redis, calls, _ = setup_omar_round(
        monkeypatch,
        keywords=[{"id": "kw1", "keyword": "#alpha", "movie_id": "m1"}],
        pages={
            ("alpha", "0"): ([RAW], "c1", "h1"),
            ("alpha", "c1"): ([], "c2", "h1"),
            ("alpha", "c2"): ([RAW], None, "h1"),
        },
    )
    monkeypatch.setattr(ot, "_EMPTY_RETRY_SECONDS", 0.0)
    result = run()
    # trang rỗng gọi lại 3 lần chờ + 1 lần chấp nhận (vẫn còn cursor), rồi tới trang cuối
    assert [c for c in calls if c[1] == "c1"] == [("alpha", "c1")] * 4
    assert result["empty_retries"] == 3 and result["finished"] == 1
    state = json.loads(redis.state["kw1"])
    assert state["done_at"] and state["pages"] == 3  # lần thử lại không tính là trang


def test_hashtag_that_stays_empty_without_cursor_is_left_for_the_next_round(monkeypatch):
    redis, _calls, _ = setup_omar_round(
        monkeypatch,
        keywords=[{"id": "kw1", "keyword": "#alpha", "movie_id": "m1"}],
        pages={("alpha", "0"): ([RAW], "c1", "h1"), ("alpha", "c1"): ([], None, "h1")},
    )
    monkeypatch.setattr(ot, "_EMPTY_RETRY_SECONDS", 0.0)
    result = run()
    state = json.loads(redis.state["kw1"])
    assert result["stalled"] == 1 and result["finished"] == 0
    assert state["cursor"] == "c1" and state["stalls"] == 1 and "done_at" not in state

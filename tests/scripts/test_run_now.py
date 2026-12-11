"""scripts/tools/run_now.py: tên job đủ, argparse đọc đúng tham số, mỗi job gọi đúng hàm dịch vụ (không gọi thật)."""

from __future__ import annotations

import argparse

import pytest

from scripts.tools import run_now

EXPECTED_JOBS = {
    "account_health",
    "volume_anomaly",
    "comment_round",
    "hashtag_stats",
    "youtube_hashtag_stats",
    "purge",
    "discover",
    "trend_posts",
}


def test_every_job_name_is_mapped() -> None:
    assert set(run_now.JOBS) == EXPECTED_JOBS


def test_parser_reads_job_and_options() -> None:
    args = run_now.build_parser().parse_args(
        ["comment_round", "--platform", "facebook", "--sample", "--hot-per-movie", "5"]
    )

    assert args.job == "comment_round"
    assert args.platform == "facebook"
    assert args.sample is True
    assert args.hot_per_movie == 5

    purge_args = run_now.build_parser().parse_args(["purge", "--dry-run", "--max-batches", "3"])
    assert purge_args.dry_run is True
    assert purge_args.max_batches == 3


def test_parser_rejects_unknown_job() -> None:
    with pytest.raises(SystemExit):
        run_now.build_parser().parse_args(["khong_co_job"])


async def test_simple_jobs_call_their_service_function(monkeypatch: pytest.MonkeyPatch) -> None:
    called: list[str] = []

    async def fake_health() -> None:
        called.append("health")

    async def fake_volume() -> None:
        called.append("volume")

    monkeypatch.setattr(run_now, "check_account_health", fake_health)
    monkeypatch.setattr(run_now, "check_volume_anomaly", fake_volume)

    await run_now.JOBS["account_health"](argparse.Namespace())
    await run_now.JOBS["volume_anomaly"](argparse.Namespace())

    assert called == ["health", "volume"]


async def test_comment_round_runs_every_platform_when_none_given(monkeypatch: pytest.MonkeyPatch) -> None:
    calls: list[tuple[str, int, bool]] = []

    async def fake_round(platform: str, *, hot_per_movie: int, with_sample: bool) -> dict:
        calls.append((platform, hot_per_movie, with_sample))
        return {}

    monkeypatch.setattr(run_now, "run_comment_round", fake_round)

    args = run_now.build_parser().parse_args(["comment_round", "--sample"])
    await run_now.JOBS["comment_round"](args)

    assert [call[0] for call in calls] == sorted(run_now.COMMENT_CRAWL_PLATFORMS)
    assert all(call[1] == 15 and call[2] is True for call in calls)


async def test_purge_dry_run_only_counts(monkeypatch: pytest.MonkeyPatch) -> None:
    seen: dict = {}

    async def fake_settings() -> dict:
        return {"grace_hours": 12}

    async def fake_purge(*, dry_run: bool, grace_hours: int) -> dict:
        seen["purge"] = (dry_run, grace_hours)
        return {"posts": 0}

    async def fake_run_purge(**_) -> dict:
        raise AssertionError("dry-run không được chạy run_purge")

    monkeypatch.setattr(run_now, "resolve_cleanup_settings", fake_settings)
    monkeypatch.setattr(run_now, "purge_irrelevant_posts", fake_purge)
    monkeypatch.setattr(run_now, "run_purge", fake_run_purge)

    await run_now.JOBS["purge"](run_now.build_parser().parse_args(["purge", "--dry-run"]))

    assert seen["purge"] == (True, 12)


async def test_discover_passes_options(monkeypatch: pytest.MonkeyPatch) -> None:
    seen: dict = {}

    async def fake_discovery(*, dry_run: bool, movie_id: str | None) -> list:
        seen["args"] = (dry_run, movie_id)
        return []

    monkeypatch.setattr(run_now, "run_query_discovery", fake_discovery)

    await run_now.JOBS["discover"](run_now.build_parser().parse_args(["discover", "--dry-run", "--movie-id", "m1"]))

    assert seen["args"] == (True, "m1")

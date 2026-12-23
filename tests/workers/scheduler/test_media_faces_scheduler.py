"""Test nhịp scheduler gom mặt: có backlog thì chạy lại sớm, hết backlog thì đợi TICK_EVERY."""

from __future__ import annotations

import pytest

from app.core import locks
from app.workers.scheduler import media_faces as sched


@pytest.fixture
def env(monkeypatch):
    """Giả lập đồng hồ, job và spawn (chạy runner ngay tại chỗ)."""
    state = {"now": 1000.0, "files": 3, "calls": 0}

    async def fake_run_tick():
        state["calls"] += 1
        return {"files": state["files"]}

    async def fake_claim(*args, **kwargs):
        return False

    spawned = []

    def fake_spawn(coro):
        spawned.append(coro)

    monkeypatch.setattr(sched.time, "monotonic", lambda: state["now"])
    monkeypatch.setattr(sched.job, "run_tick", fake_run_tick)
    monkeypatch.setattr(sched, "spawn", fake_spawn)
    monkeypatch.setattr(sched, "claim", fake_claim)
    monkeypatch.setattr(sched.settings, "media_faces_enabled", True)
    monkeypatch.setattr(sched.google_drive, "configured", lambda: True)
    locks._running.clear()
    sched._finished_at.clear()
    sched._backlog.clear()
    state["spawned"] = spawned
    return state


async def _tick(state) -> None:
    """Gọi một nhịp rồi chạy các runner đã spawn."""
    await sched.media_faces_tick()

    while state["spawned"]:
        await state["spawned"].pop()


async def test_backlog_runs_again_after_short_pause(env):
    await _tick(env)
    assert env["calls"] == 1

    env["now"] += 1
    await _tick(env)
    assert env["calls"] == 1

    env["now"] += sched.BACKLOG_PAUSE
    await _tick(env)
    assert env["calls"] == 2


async def test_no_backlog_waits_tick_every(env):
    env["files"] = 0
    await _tick(env)
    assert env["calls"] == 1

    env["now"] += sched.BACKLOG_PAUSE + 1
    await _tick(env)
    assert env["calls"] == 1

    env["now"] += sched.TICK_EVERY
    await _tick(env)
    assert env["calls"] == 2

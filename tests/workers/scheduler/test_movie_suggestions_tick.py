import asyncio

from app.core.config import settings
from app.workers.scheduler import movie_suggestions as scheduler


def _setup(monkeypatch, *, enabled=True, due=True):
    spawned = []
    claimed = set()

    async def fake_claim(name, ttl_seconds, value="1"):
        if name in claimed:
            return False
        claimed.add(name)

        return True

    monkeypatch.setattr(settings, "movie_suggestions_enabled", enabled)
    monkeypatch.setattr(settings, "movie_suggestions_time", "06:15")
    monkeypatch.setattr(scheduler, "claim", fake_claim)
    monkeypatch.setattr(scheduler, "is_due", lambda run_time, now: due)
    monkeypatch.setattr(scheduler, "spawn", lambda coro: spawned.append(coro))

    return spawned


def _close(spawned):
    for coro in spawned:
        coro.close()


def test_tick_does_nothing_when_disabled(monkeypatch):
    spawned = _setup(monkeypatch, enabled=False)
    asyncio.run(scheduler.movie_suggestions_tick())
    assert spawned == []


def test_tick_does_nothing_before_the_run_time(monkeypatch):
    spawned = _setup(monkeypatch, due=False)
    asyncio.run(scheduler.movie_suggestions_tick())
    assert spawned == []


def test_tick_runs_once_per_day(monkeypatch):
    spawned = _setup(monkeypatch)
    asyncio.run(scheduler.movie_suggestions_tick())
    asyncio.run(scheduler.movie_suggestions_tick())
    assert len(spawned) == 1
    _close(spawned)


def test_job_failure_is_logged_not_raised(monkeypatch):
    async def boom():
        raise RuntimeError("TMDB down")

    monkeypatch.setattr(scheduler.movie_suggestions, "run_once", boom)
    asyncio.run(scheduler._run_job())


def test_tick_is_registered():
    from app.workers.scheduler import TICKS

    assert "movie_suggestions" in [name for name, _tick, _alert in TICKS]

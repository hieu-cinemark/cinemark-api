"""spawn() log lỗi task nền, job ops không chạy chồng, job AI có khoá Redis chống hai tiến trình chạy cùng lúc."""

from __future__ import annotations

import asyncio

from app.core import locks
from app.workers.scheduler import ai_jobs, core, ops


def test_spawn_logs_exception_of_failed_task(monkeypatch):
    errors = []
    monkeypatch.setattr(core.logger, "error", lambda event, **kwargs: errors.append((event, kwargs)))

    async def boom() -> None:
        raise ValueError("boom")

    async def main() -> None:
        core.spawn(boom())
        await asyncio.sleep(0.05)

    asyncio.run(main())

    assert errors[0][0] == "scheduler_task_failed"
    assert isinstance(errors[0][1]["error"], ValueError)


def test_ops_job_skipped_while_previous_run_is_active():
    calls = []
    release_job = asyncio.Event

    async def main() -> None:
        gate = release_job()

        async def job() -> None:
            calls.append("run")
            await gate.wait()

        ops._spawn_once("unit_test_job", job)
        await asyncio.sleep(0.01)
        ops._spawn_once("unit_test_job", job)
        await asyncio.sleep(0.01)
        assert calls == ["run"]
        gate.set()
        await asyncio.sleep(0.01)
        ops._spawn_once("unit_test_job", job)
        await asyncio.sleep(0.01)
        gate.set()

    asyncio.run(main())

    assert calls == ["run", "run"]
    assert not locks.is_running("unit_test_job")


def test_ai_job_skipped_when_redis_lock_is_held(monkeypatch):
    ran = []

    async def claim(name, ttl, value="1"):
        return False

    async def job():
        ran.append(1)

    monkeypatch.setattr(ai_jobs, "claim", claim)
    locks._running.clear()
    asyncio.run(ai_jobs._run("unit_test_ai", job))

    assert ran == []
    assert not locks.is_running("ai_job:unit_test_ai")


def test_ai_job_releases_redis_lock_when_finished(monkeypatch):
    released = []
    claimed = []

    async def claim(name, ttl, value="1"):
        claimed.append((name, value))
        return True

    async def release(name, value="1"):
        released.append((name, value))

    async def job():
        return None

    monkeypatch.setattr(ai_jobs, "claim", claim)
    monkeypatch.setattr(ai_jobs, "release", release)
    locks._running.clear()

    async def main() -> None:
        await ai_jobs._run("unit_test_ai", job)
        await asyncio.sleep(0.05)

    asyncio.run(main())

    assert released == claimed
    assert not locks.is_running("ai_job:unit_test_ai")

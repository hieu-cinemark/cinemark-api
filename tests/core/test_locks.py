"""app/core/locks.py: khoá trong tiến trình (single_flight) và khoá Redis (token, nhả an toàn)."""

import asyncio

import pytest

from app.core import locks


class FakeRedis:
    """Redis giả chỉ có SET NX, GET và EVAL so token như _RELEASE_SCRIPT."""

    def __init__(self):
        self.data = {}

    async def set(self, key, value, nx=False, ex=None):
        if nx and key in self.data:
            return None
        self.data[key] = value

        return True

    async def eval(self, script, count, key, token):
        if self.data.get(key) == token:
            del self.data[key]

            return 1

        return 0


@pytest.fixture(autouse=True)
def clean(monkeypatch):
    locks._running.clear()
    fake = FakeRedis()
    monkeypatch.setattr(locks, "get_redis_client", lambda: fake)

    return fake


def test_single_flight_skips_second_run_and_releases_after_error():
    async def main():
        async with locks.single_flight("job") as first:
            assert first is True
            assert locks.is_running("job")

            async with locks.single_flight("job") as second:
                assert second is False
            # lượt thứ hai không được nhả cờ của lượt đầu
            assert locks.is_running("job")

        assert not locks.is_running("job")

        with pytest.raises(ValueError):
            async with locks.single_flight("job"):
                raise ValueError("boom")

        assert not locks.is_running("job")

    asyncio.run(main())


def test_redis_lock_is_exclusive_and_released(clean):
    async def main():
        async with locks.redis_lock("k", 60) as first:
            assert first is True

            async with locks.redis_lock("k", 60) as second:
                assert second is False
            assert "k" in clean.data

        assert "k" not in clean.data

    asyncio.run(main())


def test_release_does_not_delete_a_lock_taken_by_someone_else(clean):
    async def main():
        token = await locks.acquire_redis_lock("k", 60)
        clean.data["k"] = "other"  # khoá cũ hết hạn, tiến trình khác giành

        assert await locks.release_redis_lock("k", token) is False
        assert clean.data["k"] == "other"

    asyncio.run(main())


def test_fixed_value_is_kept_for_readers_of_the_key(clean):
    async def main():
        assert await locks.acquire_redis_lock("lease", 10, value="1") == "1"
        assert clean.data["lease"] == "1"
        assert await locks.acquire_redis_lock("lease", 10, value="1") is None

    asyncio.run(main())

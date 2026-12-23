"""Kiểm tra hàng đợi report trên Redis (app/services/reports/report_queue.py) và response của hai route generate-report."""

import asyncio

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from app.api.routes.connectors import movies as movies_routes
from app.core import locks
from app.core.errors import register_exception_handlers
from app.services.reports import report_queue as queue


class FakeRedis:
    """Redis giả chỉ có các lệnh hàng đợi report dùng (hash, list, set, set nx)."""

    def __init__(self):
        self.hashes = {}
        self.lists = {}
        self.sets = {}
        self.strings = {}
        self.ttls = {}
        self.fail_execute = None

    async def set(self, key, value, nx=False, ex=None):
        if nx and key in self.strings:
            return None
        self.strings[key] = value

        return True

    async def delete(self, key):
        self.strings.pop(key, None)

    async def eval(self, script, count, key, value):
        if self.strings.get(key) == value:
            self.strings.pop(key)

    async def hset(self, key, mapping=None):
        self.hashes.setdefault(key, {}).update(mapping or {})

    async def hgetall(self, key):
        return dict(self.hashes.get(key, {}))

    async def persist(self, key):
        self.ttls.pop(key, None)

    async def expire(self, key, seconds):
        self.ttls[key] = seconds

    async def rpush(self, key, value):
        self.lists.setdefault(key, []).append(value)

    async def lindex(self, key, index):
        items = self.lists.get(key, [])

        if index < len(items):
            return items[index]

        return None

    async def lrange(self, key, start, end):
        return list(self.lists.get(key, []))

    def pipeline(self, transaction=True):
        return FakePipeline(self)

    async def lpop(self, key):
        items = self.lists.get(key, [])

        if not items:
            return None

        return items.pop(0)

    async def sadd(self, key, value):
        self.sets.setdefault(key, set()).add(value)

    async def srem(self, key, value):
        self.sets.setdefault(key, set()).discard(value)

    async def smembers(self, key):
        return set(self.sets.get(key, set()))


class FakePipeline:
    """Pipeline giả: trước multi() lệnh chạy ngay (như sau WATCH), sau multi() lệnh được gom và chạy lúc execute()."""

    def __init__(self, fake):
        self.fake = fake
        self.buffered = []
        self.in_multi = False

    async def __aenter__(self):
        return self

    async def __aexit__(self, *exc):
        return False

    async def watch(self, *keys):
        return True

    async def unwatch(self):
        return True

    def multi(self):
        self.in_multi = True

    async def execute(self):
        if self.fake.fail_execute is not None:
            raise self.fake.fail_execute

        for name, args, kwargs in self.buffered:
            await getattr(self.fake, name)(*args, **kwargs)

        return []

    def __getattr__(self, name):
        method = getattr(self.fake, name)

        def call(*args, **kwargs):
            if self.in_multi:
                self.buffered.append((name, args, kwargs))

                return self

            return method(*args, **kwargs)

        return call


@pytest.fixture
def redis(monkeypatch):
    fake = FakeRedis()
    monkeypatch.setattr(queue, "get_redis_client", lambda: fake)
    monkeypatch.setattr(locks, "get_redis_client", lambda: fake)

    return fake


async def take(now):
    """Lấy job kế tiếp, trả (movie_id, run_id) hoặc None."""

    return await queue.take_next_job(now=now)


async def test_enqueue_is_idempotent_while_queued_or_running(redis):
    first = await queue.enqueue_report_job("m1")
    second = await queue.enqueue_report_job("m1")

    assert first["status"] == "queued"
    assert second["status"] == "queued"
    assert redis.lists[queue.QUEUE_KEY] == ["m1"]
    assert redis.ttls[queue.job_key("m1")] == queue.ACTIVE_TTL_SECONDS

    await take(100.0)
    third = await queue.enqueue_report_job("m1")

    assert third["status"] == "running"
    assert redis.lists[queue.QUEUE_KEY] == []


async def test_enqueue_with_lock_held_does_not_push_twice(redis):
    redis.strings[queue._lock_key("m1")] = "1"

    job = await queue.enqueue_report_job("m1")

    assert job["status"] == "queued"
    assert redis.lists.get(queue.QUEUE_KEY, []) == []


async def test_enqueue_again_after_finished(redis):
    await queue.enqueue_report_job("m1")
    _, run_id = await take(100.0)
    await queue._mark_finished("m1", run_id, "failed", "boom")

    job = await queue.enqueue_report_job("m1")

    assert job["status"] == "queued"
    assert job["attempts"] == 0
    assert redis.lists[queue.QUEUE_KEY] == ["m1"]


async def test_status_transitions_to_done_with_ttl(redis):
    await queue.enqueue_report_job("m1")
    movie_id, run_id = await take(100.0)
    running = await queue.get_report_job("m1")

    assert movie_id == "m1"
    assert running["status"] == "running"
    assert running["attempts"] == 1
    assert running["run_id"] == run_id
    assert running["lease_until"] == 100.0 + queue.LEASE_SECONDS

    await queue._mark_finished("m1", run_id, "done", "")
    done = await queue.get_report_job("m1")

    assert done["status"] == "done"
    assert done["error"] is None
    assert redis.ttls[queue.job_key("m1")] == queue.FINISHED_TTL_SECONDS
    assert redis.sets[queue.ACTIVE_SET_KEY] == set()


async def test_only_one_job_runs_at_a_time(redis):
    await queue.enqueue_report_job("m1")
    await queue.enqueue_report_job("m2")

    assert (await take(100.0))[0] == "m1"
    assert await take(110.0) is None
    assert redis.lists[queue.QUEUE_KEY] == ["m2"]


async def test_run_timeout_is_shorter_than_lease():
    assert queue.RUN_TIMEOUT_SECONDS < queue.LEASE_SECONDS


async def test_expired_lease_is_requeued_then_failed_after_max_attempts(redis):
    await queue.enqueue_report_job("m1")
    await take(100.0)

    # Hết lease lần 1 (attempts = 1 < 2): xếp lại rồi lấy ra chạy lần 2.
    later = 100.0 + queue.LEASE_SECONDS + 1
    assert (await take(later))[0] == "m1"
    assert (await queue.get_report_job("m1"))["attempts"] == 2

    # Hết lease lần 2 (attempts = 2): đánh dấu failed, không xếp lại.
    much_later = later + queue.LEASE_SECONDS + 1
    assert await take(much_later) is None

    job = await queue.get_report_job("m1")
    assert job["status"] == "failed"
    assert job["error"] == "lease_expired_too_many_attempts"
    assert redis.lists[queue.QUEUE_KEY] == []


async def test_old_run_cannot_overwrite_new_run_after_lease_expiry(redis):
    await queue.enqueue_report_job("m1")
    _, old_run_id = await take(100.0)

    later = 100.0 + queue.LEASE_SECONDS + 1
    _, new_run_id = await take(later)
    assert new_run_id != old_run_id

    # Lượt cũ thất bại muộn: không được ghi đè lượt mới.
    assert await queue._mark_finished("m1", old_run_id, "failed", "late failure") is False
    job = await queue.get_report_job("m1")
    assert job["status"] == "running"
    assert job["run_id"] == new_run_id

    assert await queue._mark_finished("m1", new_run_id, "done", "") is True
    assert (await queue.get_report_job("m1"))["status"] == "done"


async def test_cancelled_take_leaves_job_queued(redis):
    await queue.enqueue_report_job("m1")
    redis.fail_execute = asyncio.CancelledError()

    with pytest.raises(asyncio.CancelledError):
        await take(100.0)
    redis.fail_execute = None

    job = await queue.get_report_job("m1")
    assert job["status"] == "queued"
    assert redis.lists[queue.QUEUE_KEY] == ["m1"]
    assert (await take(101.0))[0] == "m1"


async def test_orphan_queued_job_is_repushed(redis):
    await queue.enqueue_report_job("m1")
    # Mô phỏng mất lệnh rpush: hash còn queued nhưng list rỗng.
    redis.lists[queue.QUEUE_KEY] = []
    queued_at = float((await queue.get_report_job("m1"))["queued_at"])

    # Chưa đủ lâu: chưa xếp lại.
    assert await take(queued_at + 60) is None
    assert redis.lists[queue.QUEUE_KEY] == []

    # Quá ORPHAN_QUEUED_SECONDS: đẩy lại và lấy ra chạy được ngay ở lượt sau.
    later = queued_at + queue.ORPHAN_QUEUED_SECONDS + 1
    await take(later)
    job = await queue.get_report_job("m1")
    assert job["status"] == "running"


async def test_run_report_job_records_provider_error(redis, monkeypatch):
    async def fake_movie(movie_id):
        return {"id": movie_id, "title": "T"}

    async def fake_generate(movie):
        return "topics_failed"

    monkeypatch.setattr(queue, "get_movie_for_report", fake_movie)
    monkeypatch.setattr(queue, "generate_report_for_movie", fake_generate)
    monkeypatch.setattr(queue, "get_last_provider_error", lambda: "PermissionDeniedError: Error code: 403")

    await queue.enqueue_report_job("m1")
    _, run_id = await take(100.0)
    await queue.run_report_job("m1", run_id)
    job = await queue.get_report_job("m1")

    assert job["status"] == "failed"
    assert job["error"] == "topics_failed: PermissionDeniedError: Error code: 403"


async def test_run_report_job_done_and_exception(redis, monkeypatch):
    async def fake_movie(movie_id):
        return {"id": movie_id, "title": "T"}

    results = ["generated", RuntimeError("provider exploded")]

    async def fake_generate(movie):
        outcome = results.pop(0)

        if isinstance(outcome, Exception):
            raise outcome

        return outcome

    monkeypatch.setattr(queue, "get_movie_for_report", fake_movie)
    monkeypatch.setattr(queue, "generate_report_for_movie", fake_generate)

    await queue.enqueue_report_job("m1")
    _, run_id = await take(100.0)
    await queue.run_report_job("m1", run_id)
    assert (await queue.get_report_job("m1"))["status"] == "done"

    await queue.enqueue_report_job("m1")
    _, run_id = await take(200.0)
    await queue.run_report_job("m1", run_id)
    failed = await queue.get_report_job("m1")

    assert failed["status"] == "failed"
    assert failed["error"] == "RuntimeError: provider exploded"


async def test_cancelled_run_requeues_job_without_counting_attempt(redis, monkeypatch):
    async def fake_movie(movie_id):
        return {"id": movie_id, "title": "T"}

    async def fake_generate(movie):
        raise asyncio.CancelledError()

    monkeypatch.setattr(queue, "get_movie_for_report", fake_movie)
    monkeypatch.setattr(queue, "generate_report_for_movie", fake_generate)

    await queue.enqueue_report_job("m1")
    _, run_id = await take(100.0)

    with pytest.raises(asyncio.CancelledError):
        await queue.run_report_job("m1", run_id)

    job = await queue.get_report_job("m1")
    assert job["status"] == "queued"
    assert job["attempts"] == 0
    assert job["run_id"] == ""
    assert redis.lists[queue.QUEUE_KEY] == ["m1"]


async def test_cancelled_run_of_old_run_does_not_requeue_new_run(redis, monkeypatch):
    await queue.enqueue_report_job("m1")
    _, old_run_id = await take(100.0)
    _, new_run_id = await take(100.0 + queue.LEASE_SECONDS + 1)

    assert await queue._release_job("m1", old_run_id, expired_before=None, count_attempt=False) is False
    assert (await queue.get_report_job("m1"))["run_id"] == new_run_id


def test_sanitize_error_truncates_and_strips_secrets():
    assert len(queue.sanitize_error("x " * 500)) == queue.MAX_ERROR_CHARS
    assert queue.sanitize_error("a\n  b") == "a b"
    assert queue.sanitize_error("insufficient_data") == "insufficient_data"
    assert queue.sanitize_error("lease_expired_too_many_attempts") == "lease_expired_too_many_attempts"

    raw = (
        "PermissionDeniedError: Error code: 403 - {'error': {'message': 'forbidden', 'code': 'no_access'}} "
        "see https://api.example.com/v1/chat?key=abc request_id req_8f3a2b1c9d key sk-abcdef123456 "
        "Bearer abc.def.ghi 0123456789abcdef0123456789abcdef"
    )
    cleaned = queue.sanitize_error(raw)

    assert cleaned.startswith("PermissionDeniedError: Error code: 403")
    assert "no_access" in cleaned
    assert "https://" not in cleaned
    assert "req_8f3a2b1c9d" not in cleaned
    assert "sk-abcdef123456" not in cleaned
    assert "abc.def.ghi" not in cleaned
    assert "0123456789abcdef0123456789abcdef" not in cleaned


@pytest.fixture
def client(redis, monkeypatch):
    async def fake_movie(movie_id):
        if movie_id == "missing":
            return None

        return {"id": movie_id, "title": "T"}

    monkeypatch.setattr(movies_routes, "get_movie_for_report", fake_movie)
    monkeypatch.setattr(movies_routes, "enqueue_report_job", queue.enqueue_report_job)
    monkeypatch.setattr(movies_routes, "get_report_job", queue.get_report_job)
    app = FastAPI()
    register_exception_handlers(app)
    app.include_router(movies_routes.router)

    return TestClient(app)


async def test_routes_response_shape(client, redis):
    assert client.get("/movies/m1/generate-report").json() == {"status": "not_found", "error": None}
    assert client.post("/movies/m1/generate-report").json() == {"status": "queued"}
    assert client.get("/movies/m1/generate-report").json() == {"status": "queued", "error": None}
    assert client.post("/movies/missing/generate-report").status_code == 404

    _, run_id = await take(100.0)
    assert client.get("/movies/m1/generate-report").json() == {"status": "running", "error": None}

    await queue._mark_finished("m1", run_id, "failed", "insufficient_data")
    body = client.get("/movies/m1/generate-report").json()
    assert body["status"] == "failed"
    assert "Chưa đủ bình luận" in body["error"]

    await queue.enqueue_report_job("m1")
    _, run_id = await take(200.0)
    await queue._mark_finished("m1", run_id, "failed", "topics_failed: PermissionDeniedError: Error code: 403")
    body = client.get("/movies/m1/generate-report").json()
    assert body["error"] == "Không tạo được report: topics_failed: PermissionDeniedError: Error code: 403"

    await queue.enqueue_report_job("m1")
    _, run_id = await take(300.0)
    await queue._mark_finished("m1", run_id, "done", "")
    assert client.get("/movies/m1/generate-report").json() == {"status": "done", "error": None}

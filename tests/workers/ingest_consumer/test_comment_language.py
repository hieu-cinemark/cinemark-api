"""handle_comment loại bình luận tiếng nước ngoài trước khi lưu và đếm vào phễu theo giờ."""

import asyncio

import pytest

from app.repositories.stats import hourly
from app.workers.ingest_consumer import main


class FakePipeline:
    def __init__(self, redis):
        self.redis = redis

    def hincrby(self, key, field, amount):
        self.redis.counts[field] = self.redis.counts.get(field, 0) + amount

    def expire(self, key, seconds):
        return None

    async def execute(self):
        return []


class FakeRedis:
    def __init__(self):
        self.counts = {}

    def pipeline(self):
        return FakePipeline(self)


@pytest.fixture
def env(monkeypatch):
    redis = FakeRedis()
    persisted = []
    lookups = []

    async def get_post(platform, external_id):
        lookups.append(external_id)

        return {"id": "post-1"}

    async def persist_comment(**kwargs):
        persisted.append(kwargs["draft"])

        return True

    monkeypatch.setattr(hourly, "get_redis_client", lambda: redis)
    monkeypatch.setattr(main.post_repo, "get_post_by_external_id", get_post)
    monkeypatch.setattr(main.comment_repo, "persist_comment", persist_comment)

    return redis, persisted, lookups


def _comment(message, **extra):
    payload = {"platform": "tiktok", "post_id": "v1", "comment_id": "c1", "message": message}
    payload.update(extra)

    return payload


def test_foreign_comment_is_dropped_and_counted(env):
    redis, persisted, lookups = env
    asyncio.run(
        main.handle_comment(
            _comment("Esta película es muy buena, la vi anoche con mis amigos y el héroe", comment_language="es")
        )
    )

    assert persisted == []
    # Bình luận nước ngoài bị loại trước khi tra bài cha: không tốn lượt đọc D1.
    assert lookups == []
    assert redis.counts == {"tiktok:comments_dropped.non_vietnamese": 1}


def test_foreign_comment_without_language_tag_is_dropped_by_langid(env):
    redis, persisted, lookups = env
    asyncio.run(main.handle_comment(_comment("Avengers Doomsday review: remember when you were a kid and watched it")))

    assert persisted == []
    assert lookups == []
    assert redis.counts == {"tiktok:comments_dropped.non_vietnamese": 1}


@pytest.mark.parametrize(
    "message, language",
    [
        ("Phim hay quá trời luôn", "en"),
        ("hay qua", "un"),
        ("phim hay lam ko xem la tiec", "vi"),
        ("🔥🔥🔥", None),
    ],
)
def test_vietnamese_or_short_comment_is_kept(env, message, language):
    redis, persisted, lookups = env
    asyncio.run(main.handle_comment(_comment(message, comment_language=language)))

    assert len(persisted) == 1
    assert lookups == ["v1"]
    assert redis.counts == {}


def test_comment_language_reaches_draft_from_omar_payload():
    from app.domain.platforms import get_comment_mapper

    draft = get_comment_mapper("tiktok")(_comment("hay", comment_language="en"))

    assert draft["comment_language"] == "en"


def test_funnel_reports_comments_dropped(monkeypatch):
    redis = FakeRedis()
    hour = hourly._hour_bucket(hourly.datetime.now(hourly.UTC))

    class Pipe:
        def __init__(self):
            self.n = 0

        def hgetall(self, key):
            self.n += 1

        async def execute(self):
            return [{"tiktok:comments_dropped.non_vietnamese": "3", "tiktok:received": "5"}] + [{}] * (self.n - 1)

    redis.pipeline = Pipe
    monkeypatch.setattr(hourly, "get_redis_client", lambda: redis)
    rows = asyncio.run(hourly.get_ingest_funnel(2))

    assert hour
    assert rows[0]["comments_dropped"] == {"non_vietnamese": 3}
    assert rows[0]["received"] == 5


def test_facebook_foreign_comment_is_kept(env):
    redis, persisted, _lookups = env
    asyncio.run(
        main.handle_comment(
            _comment("Avengers Doomsday review: remember when you were a kid and watched it", platform="facebook")
        )
    )

    assert len(persisted) == 1
    assert redis.counts == {}

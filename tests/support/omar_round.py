"""Dữ liệu mẫu và phụ thuộc giả để chạy một lượt Omar."""

from unittest.mock import AsyncMock

from app.services.omar import omar_tiktok as ot

RAW = {"id": "v"}


class FakeRedis:
    def __init__(self, state=None):
        self.state = dict(state or {})
        self.writes: list[tuple[str, str]] = []

    async def hgetall(self, key):
        return {k: v for k, v in self.state.items()}

    async def hset(self, key, field, value):
        self.state[field] = value
        self.writes.append((field, value))

    async def set(self, *a, **k):
        return True


class FakeClient:
    def __init__(self, *a, **k):
        pass

    async def __aenter__(self):
        return self

    async def __aexit__(self, *exc):
        return False


def setup_omar_round(monkeypatch, *, api_key="key", keywords=None, usage=None, pages=None, redis=None):
    redis = redis or FakeRedis()
    keywords = (
        keywords
        if keywords is not None
        else [
            {"id": "kw1", "keyword": "#alpha", "movie_id": "m1"},
            {"id": "kw2", "keyword": "#beta", "movie_id": "m2"},
        ]
    )
    pages = pages or {
        ("alpha", "0"): ([RAW], "c1", "h1"),
        ("alpha", "c1"): ([RAW], None, "h1"),
        ("beta", "0"): ([RAW], None, "h2"),
    }
    calls: list[tuple[str, str]] = []

    async def fetch_page(client, pacer, key, tag, cursor, hashtag_id=None):
        calls.append((tag, cursor))
        return pages[(tag, cursor)]

    async def publish(videos, kw_id, stats):
        stats["published"] = stats.get("published", 0) + len(videos)

    pause = AsyncMock()
    monkeypatch.setattr(ot, "get_omar_api_settings", AsyncMock(return_value={"api_key": api_key}))
    monkeypatch.setattr(ot, "get_enabled_keywords", AsyncMock(return_value=keywords))
    monkeypatch.setattr(ot, "get_redis_client", lambda: redis)
    monkeypatch.setattr(ot.httpx, "AsyncClient", FakeClient)
    monkeypatch.setattr(
        ot,
        "fetch_usage",
        AsyncMock(
            return_value=usage or {"day": {"remaining": 100, "resets_in": 3600, "used": 0}, "minute": {"limit": 600}}
        ),
    )
    monkeypatch.setattr(ot, "omar_limits", AsyncMock(return_value={"daily_requests": 0, "concurrency": 2}))
    monkeypatch.setattr(ot, "omar_requests_cap", AsyncMock(return_value=0))
    monkeypatch.setattr(ot, "_movie_priority", AsyncMock(return_value={"m1": 1.0, "m2": 5.0}))
    monkeypatch.setattr(ot, "fetch_page", fetch_page)
    monkeypatch.setattr(ot, "map_video", lambda raw: raw)
    monkeypatch.setattr(ot, "count_cooccur", AsyncMock())
    monkeypatch.setattr(ot, "publish_videos", publish)
    monkeypatch.setattr(ot, "fetch_hashtag_info", AsyncMock(return_value={"video_count": 10}))
    monkeypatch.setattr(ot.omar_comments, "process_queue", AsyncMock())
    monkeypatch.setattr(ot, "pause_after_round", pause)
    monkeypatch.setattr(ot, "_KEYWORD_GAP_SECONDS", 0.0)
    monkeypatch.setattr(ot, "_stop_requested", False)
    monkeypatch.setattr(ot, "manual_running", set())
    return redis, calls, pause

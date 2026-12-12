import asyncio
from datetime import UTC, datetime

from app.clients.utils import crawl_queues as queues
from app.services.crawl.posts import public_continuous as pc

NOW = datetime(2026, 11, 16, 8, 0, tzinfo=UTC)


class _Published(list):
    switch: dict


class _Redis:
    def __init__(self, lens: dict[str, int] | None = None, last: dict[str, str] | None = None):
        self.lens = lens or {}
        self.last = dict(last or {})

    async def llen(self, key):
        return self.lens.get(key, 0)

    async def hgetall(self, key):
        return dict(self.last)

    async def hset(self, key, field, value):
        self.last[field] = value


def _setup(monkeypatch, redis, keywords):
    published: _Published = _Published()

    async def publish(**kwargs):
        published.append(kwargs["keyword_id"])
        return True

    async def get_keywords(platform):
        assert platform == "youtube"
        return keywords

    async def ensure():
        return 0

    monkeypatch.setattr(pc, "get_redis_client", lambda: redis)
    monkeypatch.setattr(pc, "publish_crawl_request", publish)
    monkeypatch.setattr(pc, "get_enabled_keywords", get_keywords)
    monkeypatch.setattr("app.workers.scheduler.crawl_slots.ensure_youtube_keywords", ensure)
    switch = {"on": True}

    async def setting(name):
        assert name in ("youtube_continuous", "youtube_text_search")
        return switch["on"] if name == "youtube_continuous" else False

    monkeypatch.setattr(pc, "crawl_setting", setting)
    monkeypatch.setattr("app.services.hashtags.youtube_focus.crawl_setting", setting)
    monkeypatch.setattr(pc.settings, "youtube_continuous_batch", 2)
    monkeypatch.setattr(pc.settings, "youtube_continuous_min_gap_hours", 3)
    published.switch = switch
    return published


KEYWORDS = [{"id": f"k{i}", "keyword": f"Phim {i}"} for i in range(4)]


def test_queues_oldest_films_when_youtube_lanes_are_empty(monkeypatch):
    now = NOW.timestamp()
    # k0 vừa chạy 1 giờ trước (chưa đủ 3 giờ), k1 chạy 5 giờ trước, k2/k3 chưa từng chạy.
    redis = _Redis(last={"k0": str(now - 3600), "k1": str(now - 5 * 3600)})
    published = _setup(monkeypatch, redis, KEYWORDS)
    assert asyncio.run(pc.youtube_idle_tick(NOW)) == 2
    assert published == ["k2", "k3"]  # chưa từng chạy đi trước
    assert float(redis.last["k2"]) == now


def test_does_nothing_while_youtube_queue_has_work(monkeypatch):
    redis = _Redis(lens={pc.YOUTUBE_QUEUE_KEYS[1]: 5})
    published = _setup(monkeypatch, redis, KEYWORDS)
    assert asyncio.run(pc.youtube_idle_tick(NOW)) == 0
    assert published == []


def test_respects_switch_and_min_gap(monkeypatch):
    now = NOW.timestamp()
    redis = _Redis(last={k["id"]: str(now - 600) for k in KEYWORDS})
    published = _setup(monkeypatch, redis, KEYWORDS)
    assert asyncio.run(pc.youtube_idle_tick(NOW)) == 0  # mọi phim vừa chạy 10 phút trước
    published.switch["on"] = False
    redis.last = {}
    assert asyncio.run(pc.youtube_idle_tick(NOW)) == 0
    assert published == []


# --- TikTok (12/12/2026) ---


class _TikTokRedis(_Redis):
    """Redis giả: danh sách (llen) và khoá thường (scan_iter theo mẫu glob đơn giản có dấu * ở cuối)."""

    def __init__(self, lens=None, last=None, keys=None):
        super().__init__(lens, last)
        self.keys = list(keys or [])

    async def scan_iter(self, match, count=None):
        prefix = match.rstrip("*")
        for key in list(self.lens) + self.keys:
            if key.startswith(prefix):
                yield key


def _setup_tiktok(monkeypatch, redis, keywords):
    published = _Published()
    published_args: list[dict] = []

    async def publish(**kwargs):
        published.append(kwargs["keyword_id"])
        published_args.append(kwargs)
        return True

    async def get_keywords(platform):
        assert platform == "tiktok"
        return keywords

    async def plan(platform, kws):
        assert platform == "tiktok"
        return kws, {}

    switch = {"on": True}

    async def setting(name):
        assert name == "tiktok_continuous"
        return switch["on"]

    monkeypatch.setattr(pc, "get_redis_client", lambda: redis)
    monkeypatch.setattr(pc, "publish_crawl_request", publish)
    monkeypatch.setattr(pc, "get_enabled_keywords", get_keywords)
    monkeypatch.setattr(pc, "plan_keyword_crawl", plan)
    monkeypatch.setattr(pc, "crawl_setting", setting)
    monkeypatch.setattr(pc.settings, "tiktok_continuous_batch", 2)
    monkeypatch.setattr(pc.settings, "tiktok_continuous_min_gap_hours", 3)
    published.switch = switch
    published.args = published_args
    return published


def test_tiktok_queues_longest_waiting_keywords_when_idle(monkeypatch):
    now = NOW.timestamp()
    redis = _TikTokRedis(last={"k0": str(now - 3600), "k1": str(now - 5 * 3600)})
    published = _setup_tiktok(monkeypatch, redis, KEYWORDS)
    assert asyncio.run(pc.tiktok_idle_tick(NOW)) == 2
    assert published == ["k2", "k3"]  # chưa từng xếp đi trước, k1 (5 giờ) rồi mới tới k0 (1 giờ - chưa đủ gap)
    assert float(redis.last["k2"]) == now
    # Cùng dạng yêu cầu của crawl_slots: platform + keyword + keyword_id (+ max_pages khi từ khoá kém).
    assert published.args[0] == {"platform": "tiktok", "keyword": "Phim 2", "keyword_id": "k2", "max_pages": None}


def test_tiktok_skips_when_queue_processing_or_running_job_present(monkeypatch):
    for kwargs in (
        {"lens": {queues.TIKTOK_QUEUE: 3}},
        {"lens": {f"{queues.TIKTOK_QUEUE}:processing:vps-1": 1}},
        {"lens": {f"{queues.TIKTOK_QUEUE}:processing": 1}},  # khoá chung cũ
        {"keys": [f"{pc.REDIS_KEY_PREFIX}crawl_job:tiktok:lane2"]},
    ):
        redis = _TikTokRedis(**kwargs)
        published = _setup_tiktok(monkeypatch, redis, KEYWORDS)
        assert asyncio.run(pc.tiktok_idle_tick(NOW)) == 0, kwargs
        assert published == []


def test_tiktok_empty_processing_list_does_not_block(monkeypatch):
    redis = _TikTokRedis(lens={f"{queues.TIKTOK_QUEUE}:processing:vps-1": 0})
    published = _setup_tiktok(monkeypatch, redis, KEYWORDS)
    assert asyncio.run(pc.tiktok_idle_tick(NOW)) == 2
    assert published == ["k0", "k1"]


def test_tiktok_respects_min_gap_and_switch(monkeypatch):
    now = NOW.timestamp()
    redis = _TikTokRedis(last={k["id"]: str(now - 600) for k in KEYWORDS})
    published = _setup_tiktok(monkeypatch, redis, KEYWORDS)
    assert (
        asyncio.run(pc.tiktok_idle_tick(NOW)) == 0
    )  # mọi từ khoá vừa xếp 10 phút trước: không làm gì, không quay vòng
    published.switch["on"] = False
    redis.last = {}
    assert asyncio.run(pc.tiktok_idle_tick(NOW)) == 0
    assert published == []


def test_tiktok_running_keys_are_listed_for_dashboard(monkeypatch):
    from app.services.crawl.queue import crawl_jobs

    class _Client:
        async def scan_iter(self, match, count=None):
            assert match.endswith("crawl_job:tiktok:*")
            for lane in (2, 1):
                yield f"{crawl_jobs.REDIS_KEY_PREFIX}crawl_job:tiktok:lane{lane}"

    keys = asyncio.run(crawl_jobs._running_keys(_Client(), "tiktok"))
    assert keys == [
        f"{crawl_jobs.REDIS_KEY_PREFIX}crawl_job:tiktok",
        *[f"{crawl_jobs.REDIS_KEY_PREFIX}crawl_job:tiktok:lane{n}" for n in (1, 2)],
    ]

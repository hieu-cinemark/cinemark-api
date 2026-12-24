"""Test lưu ảnh bài viết lên R2: trích link theo nền tảng, chặn dung lượng / loại file, khoá R2, theo dõi done, lỗi và cờ bật."""

from __future__ import annotations

import json

import httpx
import pytest

from app.core import locks
from app.services.post_images import archive, fetch
from app.workers.scheduler import post_images as sched


def _media(**kwargs) -> str:
    return json.dumps(kwargs)


def test_extract_tiktok_cover_only():
    media = _media(
        media_type="video",
        media_url="https://v16.tiktokcdn.com/video/tos/a.mp4",
        cover_url="https://p16.tiktokcdn.com/c.jpeg",
    )
    assert fetch.extract_image_urls(media, None) == ["https://p16.tiktokcdn.com/c.jpeg"]


def test_extract_facebook_photo_and_cover_dedup():
    media = _media(
        media_type="photo", media_url="https://scontent.fbcdn.net/a.jpg", cover_url="https://scontent.fbcdn.net/b.jpg"
    )
    urls = fetch.extract_image_urls(media, "https://scontent.fbcdn.net/b.jpg")
    assert urls == ["https://scontent.fbcdn.net/a.jpg", "https://scontent.fbcdn.net/b.jpg"]


def test_extract_youtube_thumbnail_and_skip_watch_url():
    media = _media(
        media_type="video", media_url="https://www.youtube.com/watch?v=x", cover_url="https://i.ytimg.com/vi/x/hq.jpg"
    )
    assert fetch.extract_image_urls(media, None) == ["https://i.ytimg.com/vi/x/hq.jpg"]


def test_extract_threads_raw_cover_and_limit():
    urls = fetch.extract_image_urls(
        _media(media_type="photo", cover_url="https://scontent.cdninstagram.com/a.jpg"),
        "https://scontent.cdninstagram.com/r.jpg",
        limit=1,
    )
    assert len(urls) == 1


def test_extract_none_and_bad_json():
    assert fetch.extract_image_urls(None, None) == []
    assert fetch.extract_image_urls("{khong phai json", None) == []


def test_key_format_and_month():
    assert fetch.month_of("2026-12-24T01:00:00+00:00", None) == "2026-12"
    assert fetch.month_of(None, "2026-11-30T01:00:00") == "2026-11"
    assert fetch.month_of(None, None) == "unknown"
    assert fetch.image_key("tiktok", "2026-12", "p1", 2, "webp") == "media/posts/tiktok/2026-12/p1/2.webp"
    assert fetch.guess_ext("image/png; charset=x", "https://a/b") == "png"
    assert fetch.guess_ext("application/octet-stream", "https://a/b.webp?x=1") == "webp"
    assert fetch.guess_ext("", "https://a/b") == "jpg"


OK_URL = "https://scontent.fbcdn.net/a.jpg"


@pytest.fixture(autouse=True)
def public_dns(monkeypatch):
    """Giả DNS: mọi host trong allow-list trỏ IP công cộng, localhost trỏ 127.0.0.1."""

    async def fake(host):
        return host != "localhost"

    monkeypatch.setattr(fetch, "host_is_public", fake)


def _client(handler) -> httpx.AsyncClient:
    return httpx.AsyncClient(transport=httpx.MockTransport(handler))


async def test_download_ok():
    async with _client(lambda r: httpx.Response(200, content=b"abc", headers={"content-type": "image/jpeg"})) as c:
        result = await fetch.download_image(c, OK_URL)
    assert result.data == b"abc"


async def test_download_rejects_non_image_and_oversize():
    async with _client(lambda r: httpx.Response(200, content=b"x", headers={"content-type": "image/svg+xml"})) as c:
        assert (await fetch.download_image(c, OK_URL)).reason == "unsupported_type"
    async with _client(lambda r: httpx.Response(200, content=b"x" * 20, headers={"content-type": "image/jpeg"})) as c:
        result = await fetch.download_image(c, OK_URL, max_bytes=10)
    assert result.data is None
    assert result.permanent


async def test_download_status_classes():
    async with _client(lambda r: httpx.Response(403)) as c:
        assert (await fetch.download_image(c, OK_URL)).permanent
    async with _client(lambda r: httpx.Response(503)) as c:
        assert not (await fetch.download_image(c, OK_URL)).permanent

    def boom(request):
        raise httpx.ConnectTimeout("t")

    async with _client(boom) as c:
        assert not (await fetch.download_image(c, OK_URL)).permanent


class FakeRedis:
    def __init__(self):
        self.kv = {}
        self.hashes = {}

    async def set(self, key, value, ex=None):
        self.kv[key] = value

    async def get(self, key):
        return self.kv.get(key)

    async def mget(self, keys):
        return [self.kv.get(k) for k in keys]

    async def hdel(self, key, field):
        self.hashes.get(key, {}).pop(field, None)

    async def hincrby(self, key, field, n):
        h = self.hashes.setdefault(key, {})
        h[field] = h.get(field, 0) + n
        return h[field]

    async def hkeys(self, key):
        return list(self.hashes.get(key, {}))

    async def expire(self, key, ttl):
        return True


@pytest.fixture
def env(monkeypatch):
    redis = FakeRedis()
    monkeypatch.setattr(archive, "get_redis_client", lambda: redis)
    puts = []

    async def fake_put(key, body, content_type="x", metadata=None):
        puts.append((key, content_type, metadata))

    monkeypatch.setattr(archive, "put_object", fake_put)
    return {"redis": redis, "puts": puts}


ROW = {
    "id": "p1",
    "platform": "tiktok",
    "posted_at": "2026-12-24T01:00:00+00:00",
    "scraped_at": "2026-12-24T02:00:00+00:00",
    "media_json": json.dumps({"media_type": "video", "cover_url": "https://p16.tiktokcdn.com/c.jpeg"}),
    "raw_cover_url": None,
}


async def test_archive_post_ok_uploads_with_metadata(env):
    async with _client(lambda r: httpx.Response(200, content=b"img", headers={"content-type": "image/jpeg"})) as c:
        result = await archive.archive_post(c, ROW)
    assert result == ("ok", 1, 3)
    key, content_type, metadata = env["puts"][0]
    assert key == "media/posts/tiktok/2026-12/p1/0.jpg"
    assert content_type == "image/jpeg"
    assert metadata["post_id"] == "p1"
    assert len(metadata["source_url_hash"]) == 16
    assert "fetched_at" in metadata


async def test_archive_post_permanent_failure_and_transient(env):
    async with _client(lambda r: httpx.Response(404)) as c:
        assert (await archive.archive_post(c, ROW))[0] == "failed"
    async with _client(lambda r: httpx.Response(500)) as c:
        assert (await archive.archive_post(c, ROW))[0] == "retry"
    assert env["puts"] == []
    assert (await archive.archive_post(None, {**ROW, "media_json": "{}"}))[0] == "noimage"


async def test_done_and_retry_tracking(env):
    await archive.mark_done("p1", "ok")
    assert await archive.is_done(["p1", "p2"]) == {"p1"}
    assert await archive.mark_retry("p2") == "retry"
    assert await archive.mark_retry("p2") == "retry"
    assert await archive.mark_retry("p2") == "failed"
    assert "p2" in await archive.is_done(["p2"])


async def test_run_once_cursor_advances_and_skips_done(env, monkeypatch):
    rows = [ROW, {**ROW, "id": "p2", "scraped_at": "2026-12-24T03:00:00+00:00"}]

    async def fake_candidates(since, limit, **kwargs):
        return rows

    async def fake_ids(ids):
        return []

    monkeypatch.setattr(archive, "candidates", fake_candidates)
    monkeypatch.setattr(archive, "rows_for_ids", fake_ids)
    monkeypatch.setattr(
        archive.fetch,
        "new_client",
        lambda: _client(lambda r: httpx.Response(200, content=b"i", headers={"content-type": "image/png"})),
    )
    await archive.mark_done("p1", "ok")
    stats = await archive.run_once()
    assert stats["posts_ok"] == 1
    assert stats["posts_skipped"] == 1
    assert env["puts"][0][0].endswith("/p2/0.png")
    assert env["redis"].kv[f"{archive.KEY}cursor"] == "2026-12-24T03:00:00+00:00"


async def test_run_once_dry_run_writes_nothing(env, monkeypatch):
    async def fake_candidates(since, limit, **kwargs):
        return [ROW]

    monkeypatch.setattr(archive, "candidates", fake_candidates)
    stats = await archive.run_once(backfill_days=3, dry_run=True)
    assert stats["candidates"] == 1
    assert env["puts"] == []
    assert env["redis"].kv == {}


async def test_scheduler_gate(monkeypatch):
    spawned = []
    monkeypatch.setattr(sched, "spawn", lambda coro: (spawned.append(coro), coro.close()))

    async def claimed(*a, **k):
        return True

    monkeypatch.setattr(sched, "claim", claimed)
    monkeypatch.setattr(sched, "lake_configured", lambda: True)
    locks._running.clear()
    monkeypatch.setattr(sched.settings, "post_image_archive_enabled", False)
    await sched.post_image_archive_tick()
    assert spawned == []
    monkeypatch.setattr(sched.settings, "post_image_archive_enabled", True)
    await sched.post_image_archive_tick()
    assert len(spawned) == 1
    locks._running.clear()
    monkeypatch.setattr(sched, "lake_configured", lambda: False)
    await sched.post_image_archive_tick()
    assert len(spawned) == 1


async def test_candidates_query_uses_first_seen_and_keeps_uncertain(monkeypatch):
    captured = {}

    async def fake_exec(stmt, **kwargs):
        captured["sql"] = str(stmt.compile(compile_kwargs={"literal_binds": True}))
        return []

    monkeypatch.setattr(archive, "d1_exec", fake_exec)
    await archive.candidates("2026-12-21T00:00:00+00:00", 10, after="2026-12-22T00:00:00+00:00")
    sql = captured["sql"]
    assert "first_seen_at >= '2026-12-21T00:00:00+00:00'" in sql
    assert "scraped_at > '2026-12-22T00:00:00+00:00'" in sql
    assert "!= 'not_related'" in sql


def test_is_allowed_url_rejects_tricks():
    assert fetch.is_allowed_url("https://scontent.fbcdn.net/a.jpg")
    assert fetch.is_allowed_url("https://p16.tiktokcdn.com/a.jpeg")
    assert not fetch.is_allowed_url("http://scontent.fbcdn.net/a.jpg")
    assert not fetch.is_allowed_url("https://127.0.0.1/?x=fbcdn.net")
    assert not fetch.is_allowed_url("https://127.0.0.1/a.jpg#fbcdn.net")
    assert not fetch.is_allowed_url("https://user:pw@scontent.fbcdn.net/a.jpg")
    assert not fetch.is_allowed_url("https://scontent.fbcdn.net:8443/a.jpg")
    assert not fetch.is_allowed_url("https://evilfbcdn.net/a.jpg")
    assert not fetch.is_allowed_url("https://fbcdn.net.evil.com/a.jpg")
    assert not fetch.is_allowed_url("https://[::1/a.jpg")


def test_extract_drops_non_allowed():
    media = _media(
        media_type="photo", media_url="http://127.0.0.1/a.jpg?x=fbcdn.net", cover_url="https://scontent.fbcdn.net/b.jpg"
    )
    assert fetch.extract_image_urls(media, None) == ["https://scontent.fbcdn.net/b.jpg"]


async def test_download_malformed_urls_never_raise():
    async with _client(lambda r: httpx.Response(200)) as c:
        for url in ("https://[::1/a.jpg", "https://scontent.fbcdn.net:99999/a.jpg", "", "ht!tp://x"):
            result = await fetch.download_image(c, url)
            assert result.data is None
            assert result.permanent


async def test_download_stream_error_is_permanent():
    def boom(request):
        raise httpx.StreamConsumed()

    async with _client(boom) as c:
        assert (await fetch.download_image(c, OK_URL)).permanent


async def test_redirect_to_localhost_blocked_and_safe_redirect_followed():
    def handler(request):
        if request.url.host == "scontent.fbcdn.net":
            return httpx.Response(302, headers={"location": "https://localhost/secret.jpg"})
        return httpx.Response(200, content=b"x", headers={"content-type": "image/jpeg"})

    async with _client(handler) as c:
        result = await fetch.download_image(c, OK_URL)
    assert result.data is None
    assert result.reason == "url_not_allowed"

    def hop(request):
        if request.url.host == "scontent.fbcdn.net":
            return httpx.Response(302, headers={"location": "https://p16.tiktokcdn.com/b.jpg"})
        return httpx.Response(200, content=b"ok", headers={"content-type": "image/jpeg"})

    async with _client(hop) as c:
        assert (await fetch.download_image(c, OK_URL)).data == b"ok"


async def test_redirect_loop_and_private_host_blocked(monkeypatch):
    async with _client(lambda r: httpx.Response(302, headers={"location": OK_URL})) as c:
        assert (await fetch.download_image(c, OK_URL)).reason == "too_many_redirects"

    async def private(host):
        return False

    monkeypatch.setattr(fetch, "host_is_public", private)
    async with _client(lambda r: httpx.Response(200)) as c:
        assert (await fetch.download_image(c, OK_URL)).reason == "host_not_public"


async def test_host_is_public_real_check(monkeypatch):
    monkeypatch.undo()

    class Loop:
        def __init__(self, ip):
            self.ip = ip

        async def getaddrinfo(self, *a, **k):
            return [(2, 1, 6, "", (self.ip, 443))]

    import asyncio as aio

    for ip, expected in (
        ("127.0.0.1", False),
        ("10.0.0.5", False),
        ("169.254.1.1", False),
        ("224.0.0.1", False),
        ("8.8.8.8", True),
    ):
        monkeypatch.setattr(aio, "get_running_loop", lambda ip=ip: Loop(ip))
        assert await fetch.host_is_public("x.fbcdn.net") is expected
        monkeypatch.undo()


async def test_download_total_timeout(monkeypatch):
    monkeypatch.setattr(fetch, "DOWNLOAD_TIMEOUT_SECONDS", 0.05)

    async def slow(*a, **k):
        import asyncio as aio

        await aio.sleep(1)

    monkeypatch.setattr(fetch, "_fetch_following", slow)
    async with _client(lambda r: httpx.Response(200)) as c:
        result = await fetch.download_image(c, OK_URL)
    assert not result.permanent
    assert result.reason == "timeout"


async def test_one_bad_post_does_not_kill_run(env, monkeypatch):
    rows = [ROW, {**ROW, "id": "p2", "scraped_at": "2026-12-24T03:00:00+00:00"}]

    async def fake_candidates(*a, **k):
        return rows

    async def fake_ids(ids):
        return []

    real = archive.archive_post

    async def flaky(client, row):
        if row["id"] == "p1":
            raise RuntimeError("boom")
        return await real(client, row)

    monkeypatch.setattr(archive, "candidates", fake_candidates)
    monkeypatch.setattr(archive, "rows_for_ids", fake_ids)
    monkeypatch.setattr(archive, "archive_post", flaky)
    monkeypatch.setattr(
        archive.fetch,
        "new_client",
        lambda: _client(lambda r: httpx.Response(200, content=b"i", headers={"content-type": "image/png"})),
    )
    stats = await archive.run_once()
    assert stats["posts_error"] == 1
    assert stats["posts_ok"] == 1
    assert env["redis"].kv[f"{archive.KEY}cursor"] == "2026-12-24T03:00:00+00:00"


async def test_noimage_marked_done_and_cursor_ignores_retry_rows(env, monkeypatch):
    fresh = {**ROW, "id": "p3", "media_json": "{}", "scraped_at": "2026-12-24T03:00:00+00:00"}
    retry_row = {**ROW, "id": "p9", "scraped_at": "2026-12-25T09:00:00+00:00"}
    env["redis"].hashes[f"{archive.KEY}retry"] = {"p9": 1, "ghost": 1}

    async def fake_candidates(*a, **k):
        return [fresh]

    async def fake_ids(ids):
        return [retry_row]

    monkeypatch.setattr(archive, "candidates", fake_candidates)
    monkeypatch.setattr(archive, "rows_for_ids", fake_ids)
    monkeypatch.setattr(archive.fetch, "new_client", lambda: _client(lambda r: httpx.Response(404)))
    stats = await archive.run_once()
    assert stats["posts_noimage"] == 1
    assert env["redis"].kv[f"{archive.KEY}done:p3"] == "noimage"
    assert env["redis"].kv[f"{archive.KEY}cursor"] == "2026-12-24T03:00:00+00:00"
    assert "ghost" not in env["redis"].hashes[f"{archive.KEY}retry"]


async def test_backfill_paginates_and_skips_done(env, monkeypatch):
    monkeypatch.setattr(archive, "BACKFILL_PAGE", 2)
    pages = [
        [
            {**ROW, "id": "a", "scraped_at": "2026-12-24T09:00:00"},
            {**ROW, "id": "b", "scraped_at": "2026-12-24T08:00:00"},
        ],
        [
            {**ROW, "id": "c", "scraped_at": "2026-12-24T07:00:00"},
            {**ROW, "id": "d", "scraped_at": "2026-12-24T06:00:00"},
        ],
        [{**ROW, "id": "e", "scraped_at": "2026-12-24T05:00:00"}],
    ]
    befores = []

    async def fake_candidates(since, limit, **kw):
        befores.append(kw.get("before"))
        return pages[len(befores) - 1]

    monkeypatch.setattr(archive, "candidates", fake_candidates)
    await archive.mark_done("a", "ok")
    await archive.mark_done("b", "ok")
    todo, scanned = await archive._collect_backfill("2026-12-20", 3, False)
    assert [r["id"] for r in todo] == ["c", "d", "e"]
    assert scanned == 5
    assert befores == [None, "2026-12-24T08:00:00", "2026-12-24T06:00:00"]


async def test_check_r2_skips_existing(env, monkeypatch):
    async def fake_list(prefix):
        return [prefix + "0.jpg"]

    monkeypatch.setattr(archive, "list_keys", fake_list)
    stats = {"posts_skipped": 0, "posts_error": 0}
    await archive._process_row(None, ROW, stats, True)
    assert stats["posts_skipped"] == 1
    assert env["redis"].kv[f"{archive.KEY}done:p1"] == "ok"
    assert env["puts"] == []

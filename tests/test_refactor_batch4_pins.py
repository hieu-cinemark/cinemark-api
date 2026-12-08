"""Ghim hành vi cho các file đợt refactor 4 (đổi tên biến, làm phẳng logic): kết quả phải y hệt trước và sau khi sửa.

Mỗi kịch bản dựng dữ liệu cố định, chạy hàm, rồi so mã băm của kết quả (JSON đã sắp khoá) với giá trị chụp từ code gốc.
"""

import hashlib
import json
from datetime import UTC, datetime, timedelta

from app.services.attack.accounts import account_groups, account_signal
from app.services.attack.similar import similar_clusters
from tests.test_ai_jobs import world  # noqa: F401 - fixture dùng lại cho kịch bản review_angles

T0 = datetime(2026, 11, 17, 8, 0, tzinfo=UTC)
TEXT = "phim này dở quá không nên xem tốn tiền lắm luôn mọi người ơi"


def digest(value) -> str:
    """Mã băm ngắn của một giá trị JSON-hoá được (khoá sắp xếp, tuple thành list)."""
    text = json.dumps(value, sort_keys=True, ensure_ascii=False, default=str)
    return hashlib.sha256(text.encode()).hexdigest()[:16]


PINS = {
    "author_tier": "d52fabbc4b4d7056",
    "accuracy": "a021a90df1adf99e",
    "query_discovery": "9bd817341d2c7296",
    "similar": "476c07784428a3a9",
    "trend_posts": "699b29a67489f212",
    "omar_tiktok_plan": "b054b26ea37fe3ce",
    "omar_comments": "9611b2ae93dbfcdc",
    "review_angles_two_batches": "c409c8afb2f6b3c6",
    "review_angles_cache": "bcbe4c690dc925db",
    "google": "7e3fd671a5062fa3",
    "stratified_sample": "0a99cc912082f484",
    "pick_quotes": "21b4bb76366d3533",
    "account_groups": "d565b470a44b5020",
}


def check(name, value):
    """So mã băm của value với giá trị đã chụp trong PINS; sai thì báo mã thực tế."""
    actual = digest(value)
    assert actual == PINS[name], f"{name}: {actual}"


def _comment_row(index, author, post, minute, platform="facebook"):
    return {
        "id": f"c{index}",
        "author_id": author,
        "author_name": f"Nguyễn Văn {author}",
        "post_id": post,
        "post_url": f"https://www.facebook.com/page{post}/posts/1",
        "post_author": f"page{post}",
        "platform": platform,
        "posted_at": (T0 + timedelta(minutes=minute)).isoformat(),
        "message": TEXT,
        "likes": index % 3,
    }


def _campaign_rows():
    rows = []
    index = 0
    for post_number in range(5):
        for account_number in range(6):
            platform = "facebook"
            if account_number == 5:
                platform = "threads"
            rows.append(
                _comment_row(
                    index, f"acc{account_number}", f"p{post_number}", post_number * 60 + account_number * 3, platform
                )
            )
            index += 1
    # Nhiễu: tài khoản lẻ và dòng thiếu author_id
    rows.append(_comment_row(900, "loner", "p0", 400))
    rows.append({**_comment_row(901, "x", "p1", 5), "author_id": None})
    return rows


def test_account_groups_pin():
    rows = _campaign_rows()
    clusters = similar_clusters(rows, None)
    groups = account_groups(rows, clusters)
    signal = account_signal(rows, clusters)
    assert len(groups) == 1
    check("account_groups", {"groups": groups, "signal": signal.as_dict()})


def test_report_data_pure_helpers_pin():
    from app.repositories.d1 import report_data

    by_sentiment = {}
    for sentiment, size in (("positive", 30), ("negative", 17), ("neutral", 8), ("mixed", 1)):
        rows = []
        for number in range(size):
            rows.append({"id": f"{sentiment}{number}", "reactions_count": (number * 7) % 5})
        by_sentiment[sentiment] = rows
    sampled = {}
    for limit in (5, 20, 56, 100):
        sampled[limit] = report_data._stratified_sample(by_sentiment, limit)
    check("stratified_sample", sampled)


def test_report_data_quotes_pin():
    from app.repositories.d1 import report_data

    posts = {
        "p1": {"post_url": "u1", "post_content": "c1", "post_author": "a1", "platform": "facebook"},
        "p2": {},
        "p3": {"post_url": "u3"},
    }
    rows = [
        {"id": "1", "post_id": "p1", "message": "  quá ngắn  ", "reactions_count": 3},
        {"id": "2", "post_id": "p1", "message": "phim này hay thật sự đáng xem", "reactions_count": 2},
        {"id": "3", "post_id": "p1", "message": "một câu khác cùng bài viết đó", "reactions_count": None},
        {"id": "4", "post_id": "p2", "message": "bài khác nhau hoàn toàn  luôn nhé", "reactions_count": 1},
        {"id": "5", "post_id": "p3", "message": "bài thứ ba nữa nhưng bị cắt bớt", "reactions_count": 1},
    ]
    check("pick_quotes", [report_data._pick_quotes(rows, posts), report_data._pick_quotes(rows[:3], posts)])


def _google_handler(request):
    import httpx

    url = str(request.url)
    if "/rss/search" in url:
        body = (
            "<rss><channel>"
            "<item><title>Tiêu đề - Báo A</title><link>https://news.google.com/rss/articles/AAA?oc=5</link>"
            '<source url="https://baoa.vn">Báo A</source><pubDate>Mon, 01 Dec 2026 10:00:00 +0000</pubDate></item>'
            "<item><title>Không nguồn - Báo X</title><link>https://news.google.com/rss/articles/BBB</link></item>"
            "</channel></rss>"
        )
        return httpx.Response(200, text=body)
    if "/trending/rss" in url:
        body = (
            '<rss xmlns:ht="https://trends.google.com/trending/rss"><channel>'
            "<item><title> Phim A </title><ht:approx_traffic>200K+</ht:approx_traffic><pubDate>Mon, 01 Dec 2026 10:00:00 +0000</pubDate>"
            "<ht:news_item><ht:news_item_title> T1 </ht:news_item_title><ht:news_item_url>http://x/1</ht:news_item_url></ht:news_item>"
            "<ht:news_item><ht:news_item_title>T2</ht:news_item_title><ht:news_item_source>Báo</ht:news_item_source></ht:news_item></item>"
            "<item><title> </title></item><item><title>Phim B</title><pubDate>bad date</pubDate></item></channel></rss>"
        )
        return httpx.Response(200, text=body)
    if "complete/search" in url:
        return httpx.Response(200, json=["q", ["gợi ý 1", "", 5, "gợi ý 2"]])
    if "/trends/api/explore" in url:
        widgets = [
            {"id": "TIMESERIES", "request": {"a": 1}, "token": "tok1"},
            {"id": "RELATED_QUERIES_0", "request": {"b": 2}, "token": "tok2"},
        ]
        return httpx.Response(200, text=")]}'\n" + json.dumps({"widgets": widgets}))
    if "widgetdata/multiline" in url:
        data = {
            "default": {
                "timelineData": [
                    {"time": "100", "formattedTime": "Jan", "value": [10, 20], "isPartial": False},
                    {"formattedTime": "Feb", "value": [5], "isPartial": True},
                ],
                "averages": [7, 8],
            }
        }
        return httpx.Response(200, text=")]}'\n" + json.dumps(data))
    if "widgetdata/relatedsearches" in url:
        data = {
            "default": {
                "rankedList": [
                    {
                        "rankedKeyword": [
                            {"query": "a", "value": 100, "formattedValue": "100"},
                            {"query": "", "value": 1},
                        ]
                    },
                    {"rankedKeyword": [{"query": "b", "value": 5000, "formattedValue": "Breakout"}]},
                ]
            }
        }
        return httpx.Response(200, text=")]}'," + json.dumps(data))
    if "/rss/articles/" in url:
        return httpx.Response(200, text='<c data-n-a-ts="123" jsname="x" data-n-a-sg="SIG"></c>')
    if "batchexecute" in url:
        inner = json.dumps(["garturlres", "https://goc.example/bai"])
        chunk = json.dumps([["wrb.fr", "Fbv4je", inner]])
        return httpx.Response(200, text=")]}'\n\n12\n" + chunk)
    return httpx.Response(404)


def test_google_client_pin(monkeypatch):
    import asyncio

    import httpx

    from app.clients import google

    def fake_client():
        return httpx.AsyncClient(transport=httpx.MockTransport(_google_handler), follow_redirects=True)

    monkeypatch.setattr(google, "_client", fake_client)

    async def scenario():
        out = {}
        out["trending"] = await google.trending("vn")
        out["autocomplete"] = await google.autocomplete("phim", gl="VN")
        out["interest"] = await google.interest_over_time(["a", "b", "c", "d", "e", "f"])
        out["related"] = await google.related_queries("a")
        out["resolve"] = await google.resolve_news_link("https://news.google.com/rss/articles/CBMiXYZ?oc=5")
        out["resolve_id"] = await google.resolve_news_link("CBMiXYZ")
        items = [{"id": "CBMiXYZ", "google_link": "g1"}, {"google_link": "g2"}, {}]
        await google.resolve_links(items)
        out["links"] = items
        out["news"] = await google.news_search("phim", when="7d")
        return out

    # news_search gặp 404 -> UpstreamError; bắt riêng để pin cả nhánh lỗi
    async def run():
        try:
            return await scenario()
        except Exception as error:  # noqa: BLE001 - pin cả nhánh lỗi
            return {"error": type(error).__name__, "text": str(error)}

    result = asyncio.run(run())
    pieces = {
        "split": [
            google._split_title("Tiêu đề - Báo"),
            google._split_title(""),
            google._split_title("a - " + "b" * 70),
        ],
        "iso": [google._iso("Mon, 01 Dec 2026 10:00:00 +0000"), google._iso(None), google._iso("xxx")],
        "xssi": [google._strip_xssi(")]}',  [1]"), google._strip_xssi("abc")],
        "garturl": google._garturlreq("id1", "sg1", "123"),
        "garturl_text": google._garturlreq("id1", "sg1", "abc"),
        "widget": [
            google._widget([{"id": "X_1"}, {"id": "X"}], "X"),
            google._widget([{"id": "Y"}], "X"),
            google._widget([{"id": "X_2"}], "X"),
        ],
        "article": [
            google.article_id("https://news.google.com/rss/articles/AbC_-1?x"),
            google.article_id(None),
            google.article_id("nope"),
        ],
    }
    assert "error" not in result, result
    check("google", {"result": result, "pieces": pieces})


def _freeze_review_angles_clock(monkeypatch):
    """Cố định đồng hồ của review_angles (datetime.now và time.time) để mốc head/lateScanAt không đổi giữa các lần chạy."""
    from app.services.ai_jobs import review_angles

    class FrozenDatetime(datetime):
        @classmethod
        def now(cls, tz=None):
            return datetime(2026, 11, 4, 12, 0, tzinfo=tz or UTC)

    monkeypatch.setattr(review_angles, "datetime", FrozenDatetime)
    monkeypatch.setattr(review_angles.time, "time", lambda: 1_790_000_000.0)


def _clean_state(lake_files):
    """Bỏ trường thời gian chạy (updatedAt) khỏi các file R2 giả để so mã băm ổn định."""
    cleaned = {}
    for key, body in lake_files.items():
        value = json.loads(body)
        if isinstance(value, dict):
            value.pop("updatedAt", None)
        cleaned[key] = value
    return cleaned


async def test_review_angles_two_batches_pin(world, monkeypatch):  # noqa: F811
    from app.services.ai_jobs import review_angles

    _redis, lake, calls = world
    _freeze_review_angles_clock(monkeypatch)
    monkeypatch.setattr(review_angles, "BATCH_SIZE", 2)
    monkeypatch.setattr(review_angles, "MAX_ANGLES_PER_ASPECT", 1)
    names = ["Diễn xuất tự nhiên", "Diễn xuất rất tự nhiên", "Góc khác"]

    async def fake_ai(**kwargs):
        calls.append(kwargs)
        posts = json.loads(kwargs["user_prompt"])["posts"]
        name = names[min(len(calls) - 1, 2)]
        evidence = []
        for post in posts:
            evidence.append({"postId": post["id"], "quote": "Diễn xuất của Thu Trang"})
        return {
            "summary": "x",
            "angles": [{"name": name, "description": "mô tả", "aspect": "dien_xuat", "evidence": evidence}],
        }, "{}"

    monkeypatch.setattr(review_angles, "call_llm_json", fake_ai)
    results = []
    for _ in range(4):
        results.append(await review_angles.analyze_next_batch("m1"))
    check("review_angles_two_batches", {"results": results, "lake": _clean_state(lake), "calls": len(calls)})


async def test_review_angles_cache_hit_pin(world, monkeypatch):  # noqa: F811
    from app.services.ai_jobs import review_angles

    _redis, lake, calls = world
    _freeze_review_angles_clock(monkeypatch)
    first = await review_angles.analyze_next_batch("m1")
    state_key = "analysis/review-angles/v2/m1/state.json"
    del lake[state_key]  # đọc lại từ đầu: cùng lô, cùng catalog rỗng -> trúng cache Redis, không gọi AI nữa
    second = await review_angles.analyze_next_batch("m1")
    check("review_angles_cache", {"first": first, "second": second, "calls": len(calls), "lake": _clean_state(lake)})


class _OmarRedis:
    """Redis giả cho omar_comments: hash, giá trị, set và pipeline sadd."""

    def __init__(self):
        self.hashes = {}
        self.values = {}
        self.sets = {}

    async def hkeys(self, key):
        return [name.encode() for name in self.hashes.get(key, {})]

    async def hset(self, key, field=None, value=None, mapping=None):
        self.hashes.setdefault(key, {})
        if mapping:
            self.hashes[key].update(mapping)
        else:
            self.hashes[key][field] = value

    async def hgetall(self, key):
        return dict(self.hashes.get(key, {}))

    async def hlen(self, key):
        return len(self.hashes.get(key, {}))

    async def hdel(self, key, field):
        self.hashes.get(key, {}).pop(field, None)

    async def get(self, key):
        return self.values.get(key)

    async def set(self, key, value, **kwargs):
        self.values[key] = value
        return True

    async def srem(self, key, member):
        self.sets.setdefault(key, set()).discard(member)

    def pipeline(self):
        redis = self

        class Pipe:
            def __init__(self):
                self.members = []

            def sadd(self, key, member):
                self.members.append((key, member))

            async def execute(self):
                results = []
                for key, member in self.members:
                    seen = redis.sets.setdefault(key, set())
                    results.append(0 if member in seen else 1)
                    seen.add(member)
                return results

        return Pipe()


async def test_omar_comments_pin(monkeypatch):
    from app.core.config import settings
    from app.services.omar import omar_comments as oc

    redis = _OmarRedis()
    sql_log = []
    d1_rows = {"selected": [{"keyword_id": "k2"}, {"keyword_id": 3}], "options": [{"value": "1"}]}

    async def fake_d1_exec(stmt, **kwargs):
        compiled = stmt.compile()
        text_sql = str(compiled)
        sql_log.append([text_sql, {key: str(value) for key, value in compiled.params.items()}])
        if "FROM omar_comment_keywords" in text_sql:
            return d1_rows["selected"]
        if "FROM omar_comment_options" in text_sql:
            return d1_rows["options"]
        if "FROM (SELECT" in text_sql:
            return [
                {"keyword_id": "k1", "id": "p1", "external_id": "v1", "reply_count": 9},
                {"keyword_id": "k1", "id": "p2", "external_id": "v2", "reply_count": 4},
                {"keyword_id": 2, "id": "p3", "external_id": "v3", "reply_count": 1},
            ]
        if "ORDER BY p.keyword_id" in text_sql:
            return [{"keyword_id": "k9", "id": "p9", "external_id": "v9", "reply_count": 2}]
        return None

    inserted = []

    async def fake_insert_many(table, rows, **kwargs):
        inserted.append((table.name, rows, kwargs))

    async def fake_enabled_keywords(platform=None):
        return [
            {"id": "k1", "keyword": "#phim"},
            {"id": "k2", "keyword": "tu khoa"},
            {"id": 3, "keyword": "#khac"},
        ]

    async def fake_crawl_setting(name):
        return 0

    published = []

    async def fake_publish(key, value):
        published.append((key, value))
        return key != "tiktok:bad"

    class FrozenDatetime(datetime):
        @classmethod
        def now(cls, tz=None):
            return datetime(2026, 12, 7, 3, 0, tzinfo=tz or UTC)

    monkeypatch.setattr(oc, "datetime", FrozenDatetime)
    monkeypatch.setattr(oc, "get_redis_client", lambda: redis)
    monkeypatch.setattr(oc, "d1_exec", fake_d1_exec)
    monkeypatch.setattr(oc, "d1_insert_many", fake_insert_many)
    monkeypatch.setattr(oc, "get_enabled_keywords", fake_enabled_keywords)
    monkeypatch.setattr(oc, "publish_raw_comment", fake_publish)
    monkeypatch.setattr("app.services.accounts.config_db.proxy_settings.crawl_setting", fake_crawl_setting)
    monkeypatch.setattr(settings, "omar_comments_cadence", "daily")
    out = {}
    out["top_daily"] = await oc._top_videos(["k1", "k2"], "2026-12-01", 2)
    monkeypatch.setattr(settings, "omar_comments_cadence", "weekly")
    out["top_weekly"] = await oc._top_videos(["k1"], "2026-12-01", 1)
    out["top_empty"] = await oc._top_videos([], "x", 1)
    out["all_videos"] = await oc._all_videos(["k9"])
    out["all_empty"] = await oc._all_videos([])
    out["all_enabled"] = await oc.all_videos_enabled()
    d1_rows["options"] = []
    out["all_disabled"] = await oc.all_videos_enabled()
    out["set_all"] = await oc.set_all_videos(True)
    out["selected"] = await oc.selected_keyword_ids()
    out["set_selected"] = await oc.set_selected_keyword_ids(["k2", "k1", "zzz", "k2", 3])
    out["keywords_selected"] = [k["id"] for k in await oc.comment_keywords()]
    d1_rows["selected"] = []
    out["keywords_default"] = [k["id"] for k in await oc.comment_keywords()]
    out["score_sql"] = str(oc.video_score(oc._POST))
    out["needs_sql"] = str(oc._needs_crawl())

    redis.hashes[oc.JOBS_KEY] = {
        "v1": json.dumps({"video_id": "v1", "rank": 2, "reply_count": 5}),
        "v2": json.dumps({"video_id": "v2", "rank": 0, "reply_count": 1}),
        "v3": "not json {",
        "v4": json.dumps({"video_id": "v4", "rank": 0, "reply_count": 8}),
    }
    out["pending"] = await oc.pending_jobs()
    redis.values[oc.LAST_JOB_KEY] = json.dumps({"comments": 1, "replies": 0, "published": 0, "finished_at": None})
    out["status"] = await oc.job_status()
    await oc._update_last_job(comments=4, published=2)
    out["after_update"] = json.loads(redis.values[oc.LAST_JOB_KEY])
    redis.hashes[oc.JOBS_KEY] = {}
    await oc._update_last_job()
    out["after_finish"] = [
        json.loads(redis.values[oc.LAST_JOB_KEY])["comments"],
        bool(json.loads(redis.values[oc.LAST_JOB_KEY])["finished_at"]),
    ]
    out["publish_empty"] = await oc._publish("v1", [])
    comments = [{"comment_id": "a"}, {"comment_id": "bad"}, {"comment_id": "a"}, {"comment_id": "c"}]
    out["publish"] = [await oc._publish("v1", comments), published, sorted(redis.sets[oc._SPIDER_SEEN_COMMENTS_KEY])]
    redis.values.clear()
    redis.hashes.clear()
    info = await oc.enqueue_weekly_job(week="2026-W49", trigger="manual")
    info.pop("queued_at")
    out["enqueue"] = [
        info,
        {key: json.loads(value) for key, value in redis.hashes.get(oc.JOBS_KEY, {}).items()},
        redis.values.get(oc.WEEK_KEY),
    ]
    out["sql"] = sql_log
    out["inserted"] = inserted
    # chỉ giữ phần ổn định của inserted (bỏ created_at)
    out["inserted"] = [
        (name, [{k: v for k, v in row.items() if k != "created_at"} for row in rows], kw) for name, rows, kw in inserted
    ]
    assert out["top_daily"]["k1"][0]["id"] == "p1" and out["publish"][0] == 2 and len(sql_log) >= 6
    check("omar_comments", out)


async def test_omar_tiktok_plan_pin(monkeypatch):
    from unittest.mock import AsyncMock

    from app.core.config import settings
    from app.services.omar import omar_tiktok as ot

    now = datetime(2026, 12, 7, 3, 0, tzinfo=UTC)
    monkeypatch.setattr(settings, "omar_recrawl_days", 1)
    monkeypatch.setattr(settings, "omar_missing_recheck_hours", 24)
    monkeypatch.setattr(settings, "omar_recrawl_min_hours", 6)
    monkeypatch.setattr(settings, "omar_hashtag_info_days", 7)
    state = {
        "a": {"pages": 3, "done_at": "2026-12-01T00:00:00+00:00", "info_at": "2026-12-06T00:00:00+00:00"},
        "b": {"pages": 0},
        "c": {"pages": 2, "cursor": "9"},
        "d": {"done_at": "2026-12-07T01:00:00+00:00", "info_at": "2026-12-07T01:00:00+00:00"},
        "e": {"done_at": "2026-12-06T20:00:00+00:00", "info_at": "2026-12-07T01:00:00+00:00"},
        "f": {"missing_at": "2026-12-07T01:00:00+00:00"},
        "g": {"done_at": "2026-12-06T23:00:00+00:00", "missing_at": "2026-12-01T00:00:00+00:00"},
    }
    keywords = []
    for keyword_id, movie_id in (
        ("a", "m1"),
        ("b", "m2"),
        ("c", "m1"),
        ("d", "m3"),
        ("e", "m2"),
        ("f", "m1"),
        ("g", "m9"),
        ("h", "m1"),
    ):
        keywords.append({"id": keyword_id, "movie_id": movie_id, "keyword": "#" + keyword_id})
    round_state = ot._OmarRound(
        client=None, api_key="k", redis=None, state=state, stats={}, pacer=None, spend=None, now=now
    )
    priority = {"m1": 3.0, "m2": 1.0, "m3": 2.0}
    deep, fresh, stale = round_state.plan_keywords(keywords, priority)
    plan = {
        "deep": [item["id"] for item in deep],
        "fresh": [item["id"] for item in fresh],
        "stale": [item["id"] for item in stale],
        "todo": [round_state.todo(item) for item in keywords],
        "missing": [round_state.missing(item) for item in keywords],
        "entry": [round_state.entry_of(item) for item in keywords],
    }
    budgets = []
    for day, cap, reserve, hour_cap in (
        ({"remaining": None}, 0, 10, 400),
        ({"remaining": None}, 50, 10, 400),
        ({"remaining": 100, "resets_in": 30, "used": 20}, 0, 10, 400),
        ({"remaining": 100, "resets_in": None, "used": 20}, 60, 10, 400),
        ({"remaining": 100, "used": None}, 60, 200, 400),
        ({"remaining": "7", "resets_in": "5", "used": "90"}, 80, 0, 400),
    ):
        budgets.append(ot.plan_budget(day, daily_cap=cap, reserve=reserve, hour_cap=hour_cap))
    monkeypatch.setattr(
        ot,
        "d1_exec",
        AsyncMock(
            return_value=[
                {"id": "m1", "released_at": "2026-12-10"},
                {"id": "m2", "released_at": "2026-11-27T00:00:00"},
                {"id": "m3", "released_at": None},
                {"id": "m4", "released_at": "bad"},
                {"id": "m5", "released_at": "2026-12-07"},
            ]
        ),
    )
    monkeypatch.setattr(ot, "datetime", type("D", (datetime,), {"now": classmethod(lambda cls, tz=None: now)}))
    priority_out = await ot._movie_priority()
    check("omar_tiktok_plan", {"plan": plan, "budgets": budgets, "priority": priority_out})


class _SeenRedis:
    """Redis giả cho omar_seen: pipeline ghi lại lệnh, execute trả kết quả dựng sẵn."""

    def __init__(self, results=None):
        self.commands = []
        self.results = results or []
        self.counters = {}

    def pipeline(self):
        redis = self

        class Pipe:
            def sadd(self, *args):
                redis.commands.append(("sadd", *args))

            def set(self, *args, **kwargs):
                redis.commands.append(("set", *args, tuple(sorted(kwargs.items()))))

            def hincrby(self, *args):
                redis.commands.append(("hincrby", *args))

            def expire(self, *args):
                redis.commands.append(("expire", *args))

            async def execute(self):
                return redis.results

        return Pipe()


async def test_omar_seen_pin(monkeypatch):
    from app.core.config import settings
    from app.services.omar import omar_seen

    redis = _SeenRedis(results=[1, 1, 0, 1, 0, 0])
    monkeypatch.setattr(omar_seen, "get_redis_client", lambda: redis)
    monkeypatch.setattr(settings, "omar_republish_hours", 2)
    brand_new = set()
    fresh = await omar_seen.claim_unseen(["v1", "v2", "v3"], brand_new)
    assert fresh == {"v1", "v2"}  # v1 mới; v2 cũ nhưng quá hạn gửi lại; v3 cũ và chưa tới hạn
    assert brand_new == {"v1"}
    assert len(redis.commands) == 6 and redis.commands[1][0] == "set"

    monkeypatch.setattr(settings, "omar_republish_hours", 0)
    redis.results = [0, 1]
    brand_new = set()
    fresh = await omar_seen.claim_unseen(["a", "b"], brand_new)
    assert fresh == {"a", "b"} and brand_new == {"b"}  # ttl = 0: video cũ luôn được coi là đến hạn

    redis.commands.clear()
    videos = [
        {"hashtags": ["Phim", " phim ", "Moi", "ab", "x" * 61, "#", ""]},
        {"hashtags": ["moi", "Khac", None]},
        {"hashtags": None},
    ]
    await omar_seen.count_cooccur("#Phim", "k1", videos)
    key = omar_seen.OMAR_COOCCUR_KEY_TMPL.format(keyword_id="k1")
    increments = sorted(c for c in redis.commands if c[0] == "hincrby")  # thứ tự trong set không cố định
    assert increments == [("hincrby", key, "khac", 1), ("hincrby", key, "moi", 2), ("hincrby", key, "none", 1)]
    assert redis.commands[-1][0] == "expire"


async def test_omar_publish_and_progress_pin(monkeypatch):
    from unittest.mock import AsyncMock

    from app.clients.omar import _first_url, map_video
    from app.services.omar import omar_fetch, omar_hashtag

    sent = []

    async def fake_publish(key, value):
        sent.append(key)
        return key != "tiktok:v2"

    forgotten = []

    async def fake_forget(video_id):
        forgotten.append(video_id)

    async def fake_claim(ids, brand_new):
        brand_new.update(ids)
        return {"v1", "v2"}

    monkeypatch.setattr(omar_fetch, "publish_raw_post", fake_publish)
    monkeypatch.setattr(omar_fetch, "forget_seen", fake_forget)
    monkeypatch.setattr(omar_fetch, "claim_unseen", fake_claim)
    stats = {"published": 1}
    await omar_fetch.publish_videos([{"video_id": "v1"}, {"video_id": "v2"}, {"video_id": "v3"}], "k1", stats)
    assert stats == {"published": 2, "skipped_seen": 1} and sent == ["tiktok:v1", "tiktok:v2"] and forgotten == ["v2"]

    assert _first_url({"url_list": [1, "ftp://x", "http://a", "https://b"]}) == "http://a"
    assert _first_url({"url_list": []}) is None and _first_url(None) is None and _first_url({"url_list": None}) is None
    video = map_video(
        {
            "aweme_id": "9",
            "author": {"unique_id": "u"},
            "text_extra": [{"hashtag_name": "a"}, {"hashtag_name": ""}, "x", {"hashtag_name": "b"}, {}],
        }
    )
    assert video["hashtags"] == ["a", "b"]

    class FakeRedis:
        async def hgetall(self, key):
            return {
                b"k1": json.dumps({"pages": 3, "cursor": "5", "video_count": 7}),
                "k2": "{bad",
                "k3": json.dumps({"done_at": "x"}),
            }

    monkeypatch.setattr(omar_hashtag, "get_redis_client", lambda: FakeRedis())
    monkeypatch.setattr(
        omar_hashtag,
        "get_enabled_keywords",
        AsyncMock(
            return_value=[
                {"id": "k1", "keyword": "#a", "movie_id": "m1"},
                {"id": "k2", "keyword": "text", "movie_id": "m1"},
                {"id": "k3", "keyword": "#c", "movie_id": "m2"},
            ]
        ),
    )
    monkeypatch.setattr(omar_hashtag, "d1_exec", AsyncMock(return_value=[{"id": "m1", "title": "Phim 1"}]))
    monkeypatch.setattr(omar_hashtag, "_crawled_posts", AsyncMock(return_value={"k1": 4}))
    monkeypatch.setattr(omar_hashtag, "_latest_scale", AsyncMock(return_value={"k1": {"video_count": 99, "day": "d"}}))
    progress = await omar_hashtag.hashtag_progress()
    assert [row["keyword_id"] for row in progress] == ["k1", "k3"]  # chưa xong (k1) đứng trước; đã xong (k3) sau
    assert progress[0]["video_count"] == 99 and progress[0]["crawled_posts"] == 4 and progress[0]["movie"] == "Phim 1"
    assert progress[1]["movie"] is None and progress[1]["pages"] == 0 and progress[1]["done_at"] == "x"


async def test_trend_posts_mark_movie_pin(monkeypatch):
    from app.services.relevance import trend_posts

    sql_log = []
    posts = []
    for number in range(6):
        posts.append(
            {
                "id": f"p{number}",
                "platform": "tiktok",
                "url": f"https://www.tiktok.com/@user{number}/video/{number}",
                "author": f"user{number}",
                "content": "Ngày mẹ đồng ý #bosuabay" if number < 4 else "Review phim Bố Sửa Bay hay quá",
                "trend_post": 1 if number in (0, 5) else 0,
            }
        )
    posts[3]["author"] = "bosuabay.official"
    update_calls = []

    async def fake_d1_query(sql, params=None, **kwargs):
        return [{"name": "id"}, {"name": "trend_post"}]

    async def fake_d1_exec(stmt, **kwargs):
        text_sql = str(stmt.compile())
        compiled = stmt.compile()
        sql_log.append([text_sql, {key: str(value) for key, value in compiled.params.items()}])
        if text_sql.startswith("UPDATE"):
            update_calls.append([text_sql, {key: str(value) for key, value in compiled.params.items()}])
            return []
        return [dict(post) for post in posts]

    async def fake_tiers(handles):
        return {handle: "media" for handle in handles if handle.startswith("user5")}

    monkeypatch.setattr(trend_posts, "d1_query", fake_d1_query, raising=False)
    monkeypatch.setattr(trend_posts, "d1_exec", fake_d1_exec)
    monkeypatch.setattr(trend_posts, "_load_tiers", fake_tiers)
    movie = {"id": "m1", "title": "Bố Sửa Bay", "cast_json": json.dumps(["A", " ", 3])}
    dry = await trend_posts.mark_movie(movie, dry_run=True)
    real = await trend_posts.mark_movie(movie)
    check("trend_posts", {"dry": dry, "real": real, "updates": update_calls, "n_sql": len(sql_log)})


def test_similar_pin():
    import numpy as np

    from app.services.attack import similar

    rows = _campaign_rows()
    texts = ["Phim dở quá, @abc đừng xem http://x.vn", "phim do qua đừng xem!!!", "Tuyệt vời lắm luôn nhé mọi người"]
    for number in range(12):
        extra = _comment_row(100 + number, f"u{number % 7}", f"q{number % 3}", number * 4)
        extra["message"] = texts[number % 3]
        if number == 5:
            extra["posted_at"] = None
        rows.append(extra)
    generator = np.random.RandomState(7)
    base = generator.normal(size=(len(rows), 6))
    base[:20] = base[0] + generator.normal(scale=0.01, size=(20, 6))
    base[5] = 0
    vectors = base / np.maximum(np.linalg.norm(base, axis=1, keepdims=True), 1e-9)
    out = {
        "with_vectors": similar.similar_clusters(rows, vectors),
        "text_only": similar.similar_clusters(rows, None),
        "loose": similar.similar_clusters(rows, vectors, sim=0.5),
        "empty": similar.similar_clusters([], None),
        "signal": similar.similar_signal(rows, vectors).as_dict(),
        "signal_none": similar.similar_signal(rows[:3], None).as_dict(),
        "normalize": [similar.normalize(text) for text in texts + [None, "Đẹp lắm @x https://a.b"]],
        "burst": [
            similar._burst([T0 + timedelta(minutes=m) for m in (0, 30, 150, 151, 400)]),
            similar._burst([T0]),
        ],
    }
    assert out["with_vectors"] and out["text_only"]
    check("similar", out)


async def test_query_discovery_pin(monkeypatch):
    from app.services.discovery import query_discovery as qd

    now = datetime(2026, 12, 7, 3, 0, tzinfo=UTC)

    class FrozenDatetime(datetime):
        @classmethod
        def now(cls, tz=None):
            return now

    monkeypatch.setattr(qd, "datetime", FrozenDatetime)
    movies = [
        {
            "id": "m1",
            "title": "Alpha Beta (Ghost)",
            "released_at": "2026-12-20",
            "cast": json.dumps(["Nam A", "Nữ B", "C", "D"]),
        },
        {"id": "m2", "title": "Cũ Rích", "released_at": "2025-01-01", "cast": None},
        {"id": "m3", "title": "Gamma", "released_at": "2026-12-01", "cast": "X, Y"},
        {"id": "m4", "title": "Không Từ Khoá", "released_at": "bad", "cast": None},
        {"id": "m5", "title": "Delta", "released_at": "2026-12-05", "cast": None},
    ]
    keywords = [
        {"id": "k1", "movie_id": "m1", "platform": "facebook", "keyword": "phim Alpha Beta Ghost", "enabled": 1},
        {"id": "k2", "movie_id": "m1", "platform": "threads", "keyword": "alpha beta", "enabled": 1},
        {"id": "k3", "movie_id": "m3", "platform": "facebook", "keyword": "review Gamma", "enabled": 1},
        {"id": "k4", "movie_id": "m3", "platform": "tiktok", "keyword": "#gamma", "enabled": 1},
        {"id": "k5", "movie_id": "m5", "platform": "threads", "keyword": "Delta", "enabled": 1},
        {"id": "k6", "movie_id": "m5", "platform": "facebook", "keyword": "phim Delta", "enabled": 1},
        {"id": "k7", "movie_id": "m2", "platform": "facebook", "keyword": "cu", "enabled": 1},
    ]
    decisions = [
        {
            "movie_id": "m1",
            "tag": "facebook:reviewalphabetaghost",
            "display": "x",
            "status": "added",
            "verdict": "film",
            "confidence": 90,
            "decided_at": "2026-12-01",
        },
        {
            "movie_id": "m5",
            "tag": "facebook:reviewdelta",
            "display": "review Delta",
            "status": "added",
            "verdict": "film",
            "confidence": 88,
            "decided_at": "2026-12-01",
        },
        {
            "movie_id": "m3",
            "tag": "facebook:dituxemgamma",
            "display": "x",
            "status": "rejected",
            "verdict": "wrong",
            "confidence": 90,
            "decided_at": "2026-12-06",
        },
        {
            "movie_id": "m3",
            "tag": "facebook:oldrej",
            "display": "x",
            "status": "rejected",
            "verdict": "wrong",
            "confidence": 90,
            "decided_at": "2020-01-01",
        },
    ]
    log = []

    async def fake_d1_exec(stmt, **kwargs):
        if stmt is qd.ENABLED_MOVIES:
            return [dict(movie) for movie in movies]
        if stmt is qd.ALL_KEYWORDS:
            return [dict(keyword) for keyword in keywords]
        compiled = stmt.compile()
        text_sql = str(compiled)
        if (
            "hashtag_ai_decisions.movie_id, hashtag_ai_decisions.tag, hashtag_ai_decisions.display, hashtag_ai_decisions.status"
            in text_sql
        ):
            return [dict(decision) for decision in decisions]
        if "AS found" in text_sql:
            return [
                {
                    "movie_id": "m1",
                    "tag": "facebook:a",
                    "display": "a",
                    "source": "query",
                    "seen": 0,
                    "keyword_id": "k1",
                    "decided_at": "2026-12-06T10:00:00+00:00",
                    "found": 0,
                    "released_at": "2026-11-01",
                },
                {
                    "movie_id": "m1",
                    "tag": "threads:b",
                    "display": "b",
                    "source": "query",
                    "seen": 0,
                    "keyword_id": "k2",
                    "decided_at": "2026-11-20T10:00:00+00:00",
                    "found": 5,
                    "released_at": "2026-11-01",
                },
                {
                    "movie_id": "m3",
                    "tag": "facebook:c",
                    "display": "c",
                    "source": "query",
                    "seen": 0,
                    "keyword_id": "k3",
                    "decided_at": "2026-11-20T10:00:00+00:00",
                    "found": 1,
                    "released_at": "2026-11-01",
                },
                {
                    "movie_id": "m5",
                    "tag": "facebook:d",
                    "display": "d",
                    "source": "query",
                    "seen": 0,
                    "keyword_id": "k6",
                    "decided_at": "2026-12-06T10:00:00+00:00",
                    "found": 0,
                    "released_at": "2026-12-30",
                },
                {
                    "movie_id": "m3",
                    "tag": "facebook:e",
                    "display": "e",
                    "source": "query",
                    "seen": 0,
                    "keyword_id": "k8",
                    "decided_at": "2026-12-06T10:00:00+00:00",
                    "found": 0,
                    "released_at": None,
                },
            ]
        if "hashtag_ai_decisions.status" in text_sql and "keywords.enabled" in text_sql:
            return [
                {
                    "movie_id": "m5",
                    "tag": "threads:phimdelta",
                    "display": "phim Delta",
                    "source": "query",
                    "seen": 0,
                    "keyword_id": "k9",
                    "title": "Delta",
                },
                {
                    "movie_id": "m5",
                    "tag": "threads:xyz",
                    "display": "xyz",
                    "source": "query",
                    "seen": 0,
                    "keyword_id": "k10",
                    "title": "Delta",
                },
                {
                    "movie_id": "m5",
                    "tag": "facebook:xyz",
                    "display": "xyz",
                    "source": "query",
                    "seen": 0,
                    "keyword_id": "k11",
                    "title": "Delta",
                },
            ]
        if "posts" in text_sql:
            return [{"content": "  Bài   mẫu một  "}, {"content": None}, {"content": "Hai"}]
        log.append(["unknown sql", text_sql[:80]])
        return []

    async def fake_call_llm(task, system_prompt, user_prompt, max_tokens):
        log.append(["llm", task])
        if task == qd.GENERATE_TASK:
            return json.dumps(
                {
                    "queries": [
                        "Nam A Alpha",
                        "#hashtag",
                        "x",
                        "Cụm   này   hơi dài một chút",
                        "a b c d e f g h i",
                        "Alpha Beta Ghost",
                        5,
                    ]
                }
            )
        results = []
        queries = []
        for line in user_prompt.splitlines():
            if line.startswith("- "):
                queries.append(line[2:])
        for number, query in enumerate(queries):
            verdicts = ["film", "film", "ambiguous", "wrong", "film"]
            results.append(
                {
                    "query": query,
                    "verdict": verdicts[number % 5],
                    "confidence": 95 - number * 3 if number % 7 else "bad",
                    "reason": f"lý do {number}",
                }
            )
        results.append({"query": "", "verdict": "film"})
        results.append("không phải dict")
        return json.dumps({"results": results})

    async def fake_add_keyword(movie_id, platform, text):
        log.append(["add", movie_id, platform, text])
        return f"new-{platform}-{len(log)}"

    async def fake_enable(keyword_id, enabled):
        log.append(["enable", keyword_id, enabled])

    async def fake_record(movie_id, candidate, verdict, status, keyword_id):
        log.append(["record", movie_id, candidate, verdict, status, keyword_id])

    async def fake_yields(platform):
        if platform == "facebook":
            return {
                "k1": {"matched": 0, "dropped": 4, "sample": 80, "ratio": 0.1},
                "k3": {"matched": 2, "sample": 60, "ratio": 0.15},
            }
        raise RuntimeError("yield down")

    monkeypatch.setattr(qd, "d1_exec", fake_d1_exec)
    monkeypatch.setattr(qd, "call_llm", fake_call_llm)
    monkeypatch.setattr(qd, "add_keyword", fake_add_keyword)
    monkeypatch.setattr(qd, "enable_keyword", fake_enable)
    monkeypatch.setattr(qd, "record_decision", fake_record)
    monkeypatch.setattr(qd, "keyword_yields", fake_yields)

    out = {}
    out["candidates"] = [qd.candidate_queries(movie) for movie in movies]
    out["active"] = [qd._active(movie, now) for movie in movies]
    out["keys"] = [qd._key("Phim Đẹp Lắm!"), qd._search_title("QUỶ ĂN TẠNG 4: HỔ TINH (Tee Yod)")]
    out["sample"] = await qd._sample_posts("m1")
    out["generated"] = await qd._generate_queries(movies[0], ["a", "b"])
    out["ask"] = await qd._ask_ai(movies[0], ["phim Alpha", "review Alpha", "x"], ["Alpha Beta (Ghost)", "Other"])
    out["prune_dry"] = await qd._prune(True)
    out["revive_dry"] = await qd._revive_upcoming(True)
    out["backfill_dry"] = await qd._backfill_threads_templates(movies, keywords, decisions, now, True)
    log.append(["--- real ---"])
    out["prune"] = await qd._prune(False)
    out["revive"] = await qd._revive_upcoming(False)
    out["backfill"] = await qd._backfill_threads_templates(movies, keywords, decisions, now, False)
    log.append(["--- run ---"])
    out["run_dry"] = await qd.run_query_discovery(dry_run=True)
    out["run"] = await qd.run_query_discovery()
    out["run_movie"] = await qd.run_query_discovery(movie_id="m3")
    out["log"] = log
    assert not any(entry[0] == "unknown sql" for entry in log), log
    assert (
        any(entry[0] == "add" for entry in log) and out["run"]["added"] > 0 and out["prune"] > 0 and out["revive"] > 0
    )
    check("query_discovery", out)


def test_accuracy_pin():
    from app.ai.domain import accuracy

    aspects_pool = ["dien_xuat:+", "dien_xuat:-", "kich_ban:+", "kich_ban:-", "hinh_anh:+", "am_thanh:-", "dien_vien:+"]
    pairs = []
    labels = ["positive", "negative", "neutral"]
    for number in range(40):
        human_aspects = [aspects_pool[(number * 3 + step) % 7] for step in range(number % 3)]
        machine_aspects = [aspects_pool[(number * 5 + step) % 7] for step in range(number % 4)]
        machine_stage = ["hong", "da_xem", "khac"][number % 3]
        machine = {
            "sentiment": labels[(number * 7) % 3 if number % 5 else number % 3],
            "aspects": None if number % 9 == 0 else machine_aspects,
            "stage": machine_stage,
        }
        about = [True, False, None][number % 3]
        human = {
            "sentiment": labels[number % 3],
            "aspects": human_aspects,
            "stage": ["hóng", "da_xem", "khac"][number % 3],
        }
        if about is not None:
            human["about_film"] = about
        pairs.append({"human": human, "machine": machine})
    out = {
        "metrics": accuracy.compute_metrics(pairs),
        "empty": accuracy.compute_metrics([]),
        "f1": [
            accuracy._f1(0, 0, 0),
            accuracy._f1(0, 2, 0),
            accuracy._f1(3, 1, 2),
            accuracy._f1(0, 0, 4),
            accuracy._f1(5, 0, 0),
        ],
        "sentiments": [
            accuracy.parse_human_sentiment(value) for value in ("Khen", " + ", "Tiêu cực", "0", "zzz", None)
        ],
        "aspects": [
            accuracy.parse_human_aspects(value) for value in ("dien_xuat:+, kich_ban:-", "", None, "x:+;hinh_anh:-\n")
        ],
        "yes_no": [accuracy.parse_human_yes_no(value) for value in ("Có", "KHÔNG", "1", "0", "?", None)],
    }
    assert out["metrics"]["aspects_n"] > 0 and out["metrics"]["per_aspect"]
    check("accuracy", out)


def test_author_tier_pin():
    from app.ml import author_tier

    posts = []
    for number in range(9):
        posts.append(
            {
                "author": f"handle{number % 2}",
                "author_name": ["Tên Một", "Tên Hai", ""][number % 3],
                "author_signature": ["", "bio dài", "bio dài", "khác"][number % 4],
                "raw_followers": ["1200", "x", "", "50", None][number % 5],
                "content": ["phim hay quá", "  phim   hay quá ", "review phim #abc", "", None][number % 5],
                "movie_id": ["m1", "m2", None][number % 3],
                "keyword_id": ["k1", None, "k2"][number % 3],
                "like_count": [None, 3, 10][number % 3],
                "reply_count": [0, 1, None][number % 3],
                "view_count": [None, 100.0, 5][number % 3],
                "posted_at": ["2026-11-01T10:00:00", "2026-12-01T10:00:00", None][number % 3],
                "relevance_label": ["related", "", None, "not_related"][number % 4],
                author_tier.SIGNALS[0]: [True, 0, None, "true", "1"][number % 5],
            }
        )
    rows = []
    rows.append(author_tier.author_features("facebook", "handle0", posts, {"followers": 5000, "niche": "review"}))
    rows.append(author_tier.author_features("tiktok", "handle1", posts[:4]))
    rows.append(author_tier.author_features("threads", "empty", []))
    rows.append(author_tier.author_features("youtube", "nonum", [{"content": "x" * 20}], {"followers": None}))
    niches = ["review", "other"]
    matrix = author_tier.numeric_features(rows, niches)
    out = {
        "rows": rows,
        "matrix": [[round(float(value), 5) for value in line] for line in matrix.toarray()],
        "names": [author_tier.name_text(row) for row in rows],
        "captions": [author_tier.caption_text(row) for row in rows],
        "tiers": [
            author_tier.normalize_tier(value) for value in ("Fan", " OWNED ", None, "zzz", "pro", "media", "outsider")
        ],
        "median": [author_tier._median([1, 2, 4]), author_tier._median([])],
        "truthy": [author_tier._truthy(value) for value in (True, 1, "1", "true", "True", 0, "yes", None)],
        "confident": author_tier.confident([("a", 0.9), ("b", 0.5), ("c", 0.7)], 0.7),
        "empty_predict": author_tier.predict({}, []),
    }
    check("author_tier", out)

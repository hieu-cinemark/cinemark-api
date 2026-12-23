"""Bộ dữ liệu thử dùng chung của Review Angles."""

import json
import operator
import re

import pytest

from app.core import locks
from app.repositories.d1 import sql as d1_sql
from app.services.review_angles import review_angles


class FakeRedis:
    def __init__(self):
        self.data = {}

    async def set(self, key, value, nx=False, ex=None):
        if nx and key in self.data:
            return None
        self.data[key] = str(value)
        return True

    async def get(self, key):
        return self.data.get(key)

    async def delete(self, key):
        self.data.pop(key, None)

    async def eval(self, script, count, key, value):
        if self.data.get(key) == value:
            self.data.pop(key)

    async def exists(self, key):
        return int(key in self.data)

    async def incrby(self, key, n):
        self.data[key] = str(int(self.data.get(key, 0)) + n)
        return int(self.data[key])

    async def incr(self, key):
        return await self.incrby(key, 1)

    async def expire(self, key, ttl):
        return True


@pytest.fixture
def review_angles_world(monkeypatch):
    """Gắn Redis, Lake, D1 và AI giả cho các lượt phân tích Review Angles."""
    redis, lake, calls = FakeRedis(), {}, []
    rows = [
        {
            "id": f"p{i}",
            "platform": "facebook" if i % 2 else "tiktok",
            "posted_at": f"2026-11-03T0{i}:00:00+00:00",
            "author": f"Kênh {i}",
            "url": f"https://www.tiktok.com/@kenh{i}/video/{i}",
            "content": "Diễn xuất của Thu Trang rất tự nhiên." if i != 3 else "#bosuabay 🔥",
            "like_count": i,
        }
        for i in range(1, 5)
    ]

    async def fake_d1(sql, params=None, **kwargs):
        if "FROM movies AS m" in sql and "LIMIT" in sql:
            return [{"title": "Phim", "released_at": "2026-11-06", "premiere_date": "2026-11-03"}]
        if "json_each" in sql:
            wanted = set(json.loads(params[0]))
            return [r for r in rows if r["id"] in wanted]
        if "p.posted_at" in sql and "WHERE" in sql:
            # Ghép từng điều kiện posted_at (>=, >, <=, <) với tham số ngày theo thứ tự xuất hiện.
            ops = re.findall(r"p\.posted_at (>=|<=|>|<) \?", sql)
            dates = [v for v in params if isinstance(v, str) and v[:4].isdigit()]
            check = {">=": operator.ge, ">": operator.gt, "<=": operator.le, "<": operator.lt}
            found = [r for r in rows if all(check[op](r["posted_at"], d) for op, d in zip(ops, dates))]
            found.sort(key=lambda r: r["posted_at"], reverse="DESC" in sql)
            return [{k: r[k] for k in ("id", "platform", "posted_at")} for r in found]
        return []

    async def get_object(key):
        if key not in lake:
            from botocore.exceptions import ClientError

            raise ClientError({"Error": {"Code": "NoSuchKey"}}, "GetObject")
        return lake[key]

    async def put_object(key, body, content_type="x"):
        lake[key] = body

    async def fake_ai(**kwargs):
        calls.append(kwargs)
        posts = json.loads(kwargs["user_prompt"])["posts"]
        first = next(p for p in posts if "Diễn xuất" in p["caption"])
        return {
            "summary": "Ok.",
            "angles": [
                {
                    "name": "Diễn xuất tự nhiên",
                    "description": "d",
                    "aspect": "dien_xuat",
                    "evidence": [{"postId": first["id"], "quote": "Diễn xuất của Thu Trang"}],
                }
            ],
        }, "{}"

    monkeypatch.setattr(review_angles, "get_redis_client", lambda: redis)
    monkeypatch.setattr(locks, "get_redis_client", lambda: redis)
    monkeypatch.setattr(d1_sql, "d1_query", fake_d1)
    monkeypatch.setattr(review_angles.lake, "get_object", get_object)
    monkeypatch.setattr(review_angles.lake, "put_object", put_object)
    monkeypatch.setattr(review_angles, "call_llm_json", fake_ai)
    monkeypatch.setattr(review_angles, "vn_day", lambda at=None: "2026-11-10")
    review_angles._movies.clear()
    return redis, lake, calls

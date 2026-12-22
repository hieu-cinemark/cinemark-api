"""Tên hàng đợi Redis ở cinemark-api (app/clients/crawl_queues.py) phải khớp spider-hub - lệch là job nằm im không ai đọc.

Đọc mã nguồn spider-hub nằm cạnh repo này (../spider-hub); không có thì bỏ qua (CI một repo).
"""

import pytest

from app.clients.databases.redis import REDIS_KEY_PREFIX
from app.clients.utils import crawl_queues as q
from tests.support.paths import WORKSPACE_ROOT

HUB = WORKSPACE_ROOT / "spider-hub" / "social_crawler"

# khoá cinemark-api -> (file spider-hub, chuỗi phải có trong file)
EXPECTED = {
    q.PRIORITY_FACEBOOK: ("consumer/queues.py", 'PRIORITY_QUEUE_KEY_TMPL = "crawl_priority:{platform}"'),
    q.IDLE_FACEBOOK: ("consumer/queues.py", 'IDLE_QUEUE_KEY_TMPL = "crawl_idle:{platform}"'),
    q.PUBLIC_PAGES_FACEBOOK: ("consumer/queues.py", 'PUBLIC_PAGES_QUEUE_KEY = "crawl_public_pages:facebook"'),
    q.LOCAL_FACEBOOK: ("consumer/common.py", 'FACEBOOK_LOCAL_QUEUE_KEY = "crawl_local:facebook"'),
    q.PUBLIC_PAGES_THREADS: ("consumer/jobs/threads_channel.py", 'QUEUE_KEY = "crawl_public_pages:threads"'),
    q.THREADS_PROFILES: ("constants/threads.py", 'PROFILE_QUEUE_REDIS_KEY = "threads:profile_queue"'),
}


@pytest.mark.skipif(not HUB.is_dir(), reason="không có repo spider-hub cạnh cinemark-api")
@pytest.mark.parametrize("key", list(EXPECTED))
def test_queue_key_matches_spider_hub(key: str) -> None:
    path, needle = EXPECTED[key]
    assert needle in (HUB / path).read_text(encoding="utf-8")
    # chuỗi trong spider-hub là phần sau tiền tố Redis
    bare = key.removeprefix(REDIS_KEY_PREFIX)
    assert bare in needle.replace("{platform}", "facebook")


@pytest.mark.skipif(not HUB.is_dir(), reason="không có repo spider-hub cạnh cinemark-api")
def test_youtube_queue_keys_match_spider_hub() -> None:
    text = (HUB / "consumer/jobs/youtube.py").read_text(encoding="utf-8")
    for key in q.YOUTUBE_QUEUE_KEYS:
        assert key.removeprefix(REDIS_KEY_PREFIX) in text


@pytest.mark.skipif(not HUB.is_dir(), reason="không có repo spider-hub cạnh cinemark-api")
def test_kafka_topics_and_tiktok_queue_match_consumer():
    import ast

    from app.clients.utils import kafka

    def constants(relative_path):
        tree = ast.parse((HUB / relative_path).read_text())
        return {
            target.id: node.value.value
            for node in tree.body
            if isinstance(node, ast.Assign) and isinstance(node.value, ast.Constant)
            for target in node.targets
            if isinstance(target, ast.Name)
        }

    topics = constants("clients/kafka.py")
    assert kafka.CRAWL_REQUESTS_TOPIC == topics["CRAWL_REQUESTS_TOPIC"]
    assert kafka.FACEBOOK_PUBLIC_COMMENTS_TOPIC == topics["FACEBOOK_PUBLIC_COMMENTS_TOPIC"]
    assert q.TIKTOK_QUEUE == REDIS_KEY_PREFIX + constants("consumer/common.py")["TIKTOK_QUEUE_KEY"]

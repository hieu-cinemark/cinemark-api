import pytest

from app.core.config import settings


@pytest.fixture(autouse=True)
def _no_ops_alert_writes(monkeypatch):
    """Hook cảnh báo vận hành trong app/ai (ghi mốc ví AI vào Redis) tắt khi test - test riêng tự bật lại."""
    monkeypatch.setattr(settings, "ops_alerts_enabled", False)


@pytest.fixture(autouse=True)
def _no_real_telegram(monkeypatch):
    """Không test nào được gửi tin Telegram thật: `.env` của máy dev có token thật nên cảnh báo trong test từng bắn vào nhóm vận
    hành. Tắt ở tầng cấu hình của client - `telegram_enabled()` thành False; test cần Telegram thì tự mock `send_telegram_message`."""
    from app.clients.utils import telegram

    monkeypatch.setattr(telegram, "TELEGRAM_BOT_TOKEN", "")
    monkeypatch.setattr(telegram, "TELEGRAM_CHAT_ID", "")


@pytest.fixture(autouse=True)
def _no_visobert(monkeypatch):
    """Không nạp model ViSoBERT thật (374MB, có thể có sẵn ở máy dev) trong test - test riêng tự mock app.ml.visobert."""
    monkeypatch.setattr(settings, "visobert_enabled", False)
    monkeypatch.setattr(settings, "visobert_relevance_enabled", False)
    # Test sẵn có kiểm tra đường AI của bình luận; chế độ không-AI có test riêng (test_comment_home_only.py).
    monkeypatch.setattr(settings, "comment_ai_enabled", True)


@pytest.fixture(autouse=True)
def _no_real_redis(monkeypatch):
    """Không test nào được mở kết nối Redis thật: máy dev có sẵn Redis nên một test quên mock vẫn "pass" ở local rồi hỏng
    ở CI (hoặc âm thầm đọc/ghi state thật). Chặn ở tầng connect() để lộ ra ngay, kèm gợi ý mock. Test cần Redis giả thì dùng
    fakeredis hoặc monkeypatch lớp client - không bao giờ cần socket thật."""
    import redis.connection

    def _blocked(*args, **kwargs):
        raise RuntimeError(
            "Test mở kết nối Redis thật - mock get_redis_client / RedisCache (hoặc hàm gọi nó) trong test này."
        )

    monkeypatch.setattr(redis.connection.AbstractConnection, "connect", _blocked, raising=False)
    try:
        import redis.asyncio.connection as _aioconn

        monkeypatch.setattr(_aioconn.AbstractConnection, "connect", _blocked, raising=False)
    except ImportError:
        pass


@pytest.fixture(autouse=True)
def _no_real_d1_http(request, monkeypatch):
    """Không test nào được gọi HTTP API của Cloudflare D1 thật: `.env` máy dev có token thật nên một test quên mock từng có thể
    đọc/ghi D1 production. Chặn ở `_get_http_client` (mọi query lẻ lẫn batch từ xa đều đi qua đó). Test đã mock client riêng (patch
    `_get_http_client`/`_post_query`) vẫn ghi đè được fixture này; test thật sự cần client thật thì đánh dấu `@pytest.mark.real_d1_http`."""
    if request.node.get_closest_marker("real_d1_http"):
        return

    from app.clients.databases import d1

    async def _blocked(*args, **kwargs):
        raise RuntimeError("Test gọi HTTP D1 thật - mock d1_query / d1_exec (hoặc đánh dấu @pytest.mark.real_d1_http).")

    monkeypatch.setattr(d1, "_get_http_client", _blocked)

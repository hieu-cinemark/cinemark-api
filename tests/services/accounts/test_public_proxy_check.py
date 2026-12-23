"""Kiểm tra proxy công khai trong proxy_settings: hàm thuần, chặn lưu / xoá, cảnh báo ở GET và nhịp cron chống gửi lặp."""

import asyncio
from unittest.mock import AsyncMock

import pytest

from app.api.routes.settings import general
from app.core.errors import ConflictError, ValidationError
from app.schemas.settings import ProxySettings
from app.services.accounts import public_proxy_check as check
from app.workers.scheduler import ops


def _proxy(proxy_id, platform="public", url=None, enabled=True):
    return {
        "id": proxy_id,
        "platform": platform,
        "proxy_url": url or f"http://10.0.0.{proxy_id}:8000",
        "enabled": enabled,
        "username": "secret-user",
        "password": "secret-pass",
    }


def _values(**overrides):
    values = ProxySettings().model_dump()
    values.update(overrides)

    return values


def _codes(problems):
    return sorted((p["key"], p["proxy_id"], p["code"]) for p in problems)


def test_parse_proxy_ids_skips_garbage_and_duplicates():
    assert check.parse_proxy_ids("64, 65;66,x,64,-1,٣") == [64, 65, 66]
    assert check.parse_proxy_ids("") == []
    assert check.parse_proxy_ids(None) == []
    assert len(check.parse_proxy_ids(",".join(str(n) for n in range(1, 20)))) == check.MAX_LIST_IDS


def test_find_problems_reports_each_code():
    proxies = [
        _proxy(1),
        _proxy(2, enabled=False),
        _proxy(3, platform="tiktok"),
        _proxy(4, platform="facebook", url="http://meta:1"),
        _proxy(5, url="http://meta:1"),
    ]
    values = _values(
        public_comments_proxy_id=1,
        public_comments_proxy_ids="2,3,99",
        fb_public_discovery_proxy_id=5,
    )
    problems = check.find_problems(values, proxies)

    assert _codes(problems) == [
        ("fb_public_discovery_proxy_id", 5, "shared_with_meta"),
        ("public_comments_proxy_ids", 2, "disabled"),
        ("public_comments_proxy_ids", 3, "wrong_platform"),
        ("public_comments_proxy_ids", 99, "missing"),
    ]
    assert all(p["message"] for p in problems)


def test_single_id_ignored_when_list_is_set_and_clean_settings_have_no_problems():
    proxies = [_proxy(64), _proxy(66)]
    values = _values(public_comments_proxy_id=29, public_comments_proxy_ids="64", fb_public_discovery_proxy_id=66)

    assert check.find_problems(values, proxies) == []
    assert check.referenced_ids(values) == [("public_comments_proxy_ids", 64), ("fb_public_discovery_proxy_id", 66)]


def test_problems_never_contain_credentials_or_urls():
    problems = check.find_problems(_values(public_comments_proxy_id=4), [_proxy(4, platform="facebook")])
    text = repr(problems)

    assert "secret" not in text
    assert "10.0.0" not in text


def _patch_state(monkeypatch, stored, proxies):
    async def get_settings():
        return {"settings": stored, "updated_at": None}

    monkeypatch.setattr(check.proxy_settings_db, "get_proxy_settings", get_settings)
    monkeypatch.setattr(check.d1_accounts, "list_proxies", AsyncMock(return_value=proxies))


def test_save_rejects_changed_missing_proxy_but_allows_empty_and_unchanged(monkeypatch):
    _patch_state(monkeypatch, {"fb_public_discovery_proxy_id": 54}, [_proxy(64)])

    # Đổi sang id không tồn tại: chặn.
    bad = _values(public_comments_proxy_ids="64,77")
    assert _codes(asyncio.run(check.problems_for_new_settings(bad))) == [("public_comments_proxy_ids", 77, "missing")]
    # Rỗng: cho phép.
    assert asyncio.run(check.problems_for_new_settings(_values(public_comments_proxy_ids="64"))) == []
    # Giá trị cũ đã hỏng nhưng không đổi (54 không tồn tại, mặc định 29 cũng vậy): không chặn lưu cài đặt khác.
    unchanged = _values(fb_public_discovery_proxy_id=54, public_comments_proxy_ids="64")
    assert asyncio.run(check.problems_for_new_settings(unchanged)) == []


def test_put_route_returns_validation_error(monkeypatch):
    _patch_state(monkeypatch, {}, [_proxy(64)])
    payload = ProxySettings(public_comments_proxy_ids="64,77")

    with pytest.raises(ValidationError) as caught:
        asyncio.run(general.set_proxy_settings(payload))
    assert caught.value.error_code == "proxy_settings_public_proxy_invalid"
    assert "77" in caught.value.message


def test_delete_route_blocks_referenced_proxy_with_conflict(monkeypatch):
    _patch_state(monkeypatch, {"public_comments_proxy_ids": "64,65"}, [_proxy(64), _proxy(65)])
    delete = AsyncMock()
    monkeypatch.setattr(general.accounts_db, "delete_proxy", delete)

    with pytest.raises(ConflictError) as caught:
        asyncio.run(general.delete_proxy(64))
    assert caught.value.error_code == "proxy_in_use_by_settings"
    delete.assert_not_awaited()

    # Proxy không được tham chiếu thì xoá bình thường.
    assert asyncio.run(general.delete_proxy(200)) == {"ok": True}
    delete.assert_awaited_once_with(200)


def test_get_settings_exposes_warnings(monkeypatch):
    _patch_state(monkeypatch, {"public_comments_proxy_ids": "64,65"}, [_proxy(64)])
    out = asyncio.run(general.get_proxy_settings())

    assert [(w.key, w.proxy_id, w.code) for w in out.warnings if w.key == "public_comments_proxy_ids"] == [
        ("public_comments_proxy_ids", 65, "missing")
    ]


def test_scheduler_alerts_once_per_problem_set(monkeypatch):
    _patch_state(monkeypatch, {"public_comments_proxy_ids": "65"}, [_proxy(64)])
    seen: set[str] = set()

    async def fake_claim(name, ttl, value="1"):
        if name in seen:
            return False
        seen.add(name)

        return True

    sent = AsyncMock()
    monkeypatch.setattr(ops, "claim", fake_claim)
    monkeypatch.setattr(check, "send_telegram_message", sent)

    asyncio.run(ops._check_public_proxies())
    asyncio.run(ops._check_public_proxies())
    assert sent.await_count == 1
    assert "secret" not in sent.await_args.args[0]

    # Tập vấn đề khác -> cảnh báo lại.
    _patch_state(monkeypatch, {"public_comments_proxy_ids": "66"}, [_proxy(64)])
    asyncio.run(ops._check_public_proxies())
    assert sent.await_count == 2


def test_scheduler_silent_when_settings_are_fine(monkeypatch):
    _patch_state(monkeypatch, {"public_comments_proxy_ids": "64", "fb_public_discovery_proxy_id": 64}, [_proxy(64)])
    sent = AsyncMock()
    monkeypatch.setattr(check, "send_telegram_message", sent)

    asyncio.run(ops._check_public_proxies())
    sent.assert_not_awaited()

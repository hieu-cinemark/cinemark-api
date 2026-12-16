"""Pool (proxy_pools): CRUD + quy tắc thành viên chạy thật trên SQLite trong bộ nhớ (schema chép từ D1), gọi thẳng hàm route."""

import asyncio
import sqlite3

import pytest
from pydantic import ValidationError as PydanticValidationError

from app.api.routes.settings import general as account_routes
from app.api.routes.settings import pools as pool_routes
from app.core.errors import ConflictError, NotFoundError, UpstreamError, ValidationError
from app.repositories.d1.config import d1_store
from app.repositories.d1.sql import compile_sql
from app.schemas.settings import AccountCreate, AccountUpdate, ProxyCreate, ProxyUpdate
from app.schemas.settings.pools import ProxyPoolCreate, ProxyPoolMembers, ProxyPoolUpdate
from app.services.accounts.config_db import d1_accounts
from tests.support.d1_schema import create_config_schema


@pytest.fixture
def d1(monkeypatch):
    db = sqlite3.connect(":memory:")
    db.row_factory = sqlite3.Row
    create_config_schema(db)

    async def fake_exec(stmt, **kwargs):
        sql, params = compile_sql(stmt)
        cursor = db.execute(sql, params)
        rows = [] if cursor.description is None else [dict(r) for r in cursor.fetchall()]
        db.commit()
        return rows

    monkeypatch.setattr(d1_store, "d1_exec", fake_exec)
    d1_store.reset_for_tests()
    return db


def run(coro):
    return asyncio.run(coro)


def _account(platform="facebook", account_id="100", **extra):
    return run(d1_accounts.create_account({"platform": platform, "account_id": account_id, **extra}))


def _proxy(platform="facebook", proxy_url="http://1.1.1.1:80", **extra):
    return run(d1_accounts.create_proxy({"platform": platform, "proxy_url": proxy_url, **extra}))


def _create_pool(name="Nhóm A", platform="facebook", account_ids=(), proxy_ids=()):
    payload = ProxyPoolCreate(name=name, platform=platform, account_ids=list(account_ids), proxy_ids=list(proxy_ids))

    return run(pool_routes.create_proxy_pool(payload))


def test_create_pool_assigns_members_and_counts(d1):
    account = _account()
    proxy = _proxy()
    pool = _create_pool(account_ids=[account["id"]], proxy_ids=[proxy["id"]])

    assert pool.id.startswith("pool_") and pool.platform == "facebook"
    assert pool.account_count == 1 and pool.proxy_count == 1
    assert run(d1_accounts.get_account(account["id"]))["pool_id"] == pool.id
    assert run(d1_accounts.get_proxy(proxy["id"]))["pool_id"] == pool.id
    listed = run(pool_routes.list_proxy_pools(None))
    assert [(p.id, p.account_count, p.proxy_count) for p in listed] == [(pool.id, 1, 1)]


def test_create_pool_moves_members_out_of_other_pool(d1):
    account = _account()
    first = _create_pool(name="A", account_ids=[account["id"]])
    second = _create_pool(name="B", account_ids=[account["id"]])

    assert run(d1_accounts.get_account(account["id"]))["pool_id"] == second.id
    counts = {p.id: p.account_count for p in run(pool_routes.list_proxy_pools(None))}
    assert counts == {first.id: 0, second.id: 1}


def test_create_pool_rejects_other_platform_and_missing_members(d1):
    threads_account = _account(platform="threads", account_id="t1")
    facebook_proxy = _proxy()

    with pytest.raises(ValidationError):
        _create_pool(account_ids=[threads_account["id"]])

    with pytest.raises(NotFoundError):
        _create_pool(proxy_ids=[facebook_proxy["id"], 9999])

    # lỗi kiểm tra xảy ra trước khi ghi nên không có pool nào được tạo
    assert run(pool_routes.list_proxy_pools(None)) == []


def test_pool_name_is_unique_per_platform_only(d1):
    _create_pool(name="A", platform="facebook")
    _create_pool(name="A", platform="threads")

    with pytest.raises(ConflictError):
        _create_pool(name="A", platform="facebook")


def test_patch_pool_renames_and_checks_duplicate(d1):
    first = _create_pool(name="A")
    second = _create_pool(name="B")

    renamed = run(pool_routes.update_proxy_pool(first.id, ProxyPoolUpdate(name="C", note="ghi chú")))
    assert renamed.name == "C" and renamed.note == "ghi chú"

    with pytest.raises(ConflictError):
        run(pool_routes.update_proxy_pool(second.id, ProxyPoolUpdate(name="C")))

    with pytest.raises(NotFoundError):
        run(pool_routes.update_proxy_pool("pool_missing", ProxyPoolUpdate(name="X")))


def test_put_members_replaces_and_unassigns_removed(d1):
    keep = _account(account_id="1")
    drop = _account(account_id="2")
    newcomer = _account(account_id="3")
    proxy_keep = _proxy(proxy_url="http://1.1.1.1:1")
    proxy_drop = _proxy(proxy_url="http://1.1.1.1:2")
    pool = _create_pool(account_ids=[keep["id"], drop["id"]], proxy_ids=[proxy_keep["id"], proxy_drop["id"]])

    result = run(
        pool_routes.replace_proxy_pool_members(
            pool.id, ProxyPoolMembers(account_ids=[keep["id"], newcomer["id"]], proxy_ids=[proxy_keep["id"]])
        )
    )

    assert result.account_count == 2 and result.proxy_count == 1
    assert run(d1_accounts.get_account(drop["id"]))["pool_id"] is None
    assert run(d1_accounts.get_account(newcomer["id"]))["pool_id"] == pool.id
    assert run(d1_accounts.get_proxy(proxy_drop["id"]))["pool_id"] is None


def test_put_members_rejects_wrong_platform(d1):
    pool = _create_pool()
    other = _proxy(platform="tiktok", proxy_url="http://2.2.2.2:1")

    with pytest.raises(ValidationError):
        run(pool_routes.replace_proxy_pool_members(pool.id, ProxyPoolMembers(proxy_ids=[other["id"]])))


def test_delete_pool_unassigns_and_reports_counts(d1):
    account = _account()
    proxy = _proxy()
    pool = _create_pool(account_ids=[account["id"]], proxy_ids=[proxy["id"]])

    result = run(pool_routes.delete_proxy_pool(pool.id))

    assert result.accounts_without_pool == 1 and result.orphaned_accounts == 1 and result.proxies_without_pool == 1
    assert run(d1_accounts.get_account(account["id"]))["pool_id"] is None
    assert run(d1_accounts.get_proxy(proxy["id"]))["pool_id"] is None
    assert run(pool_routes.list_proxy_pools(None)) == []

    with pytest.raises(NotFoundError):
        run(pool_routes.delete_proxy_pool(pool.id))


def test_account_create_and_update_validate_pool(d1):
    pool = _create_pool(platform="facebook")

    created = run(account_routes.create_account(AccountCreate(platform="facebook", account_id="9", pool_id=pool.id)))
    assert created.pool_id == pool.id

    with pytest.raises(NotFoundError):
        run(account_routes.create_account(AccountCreate(platform="facebook", account_id="8", pool_id="pool_missing")))

    with pytest.raises(ValidationError):
        run(account_routes.create_account(AccountCreate(platform="threads", account_id="7", pool_id=pool.id)))

    cleared = run(account_routes.update_account(created.id, AccountUpdate(pool_id=None)))
    assert cleared.pool_id is None

    # không gửi pool_id thì giữ nguyên
    run(account_routes.update_account(created.id, AccountUpdate(pool_id=pool.id)))
    untouched = run(account_routes.update_account(created.id, AccountUpdate(email="x@y.com")))
    assert untouched.pool_id == pool.id


def test_proxy_create_and_update_validate_pool(d1):
    pool = _create_pool(platform="facebook")

    created = run(
        account_routes.create_proxy(ProxyCreate(platform="facebook", proxy_url="http://3.3.3.3:1", pool_id=pool.id))
    )
    assert created.pool_id == pool.id

    with pytest.raises(ValidationError):
        run(account_routes.update_proxy(created.id, ProxyUpdate(platform="tiktok", pool_id=pool.id)))

    # đổi nền tảng mà không nói gì tới pool: proxy bị gỡ khỏi pool cũ
    moved = run(account_routes.update_proxy(created.id, ProxyUpdate(platform="tiktok")))
    assert moved.platform == "tiktok" and moved.pool_id is None


def test_pool_schema_rules():
    with pytest.raises(PydanticValidationError):
        ProxyPoolCreate(name="   ", platform="facebook")

    with pytest.raises(PydanticValidationError):
        ProxyPoolCreate(name="A", platform="all")

    assert AccountCreate(platform="facebook", account_id="1", pool_id="  ").pool_id is None


def test_pool_routes_are_served_under_settings():
    from app.main import app

    paths = set(app.openapi()["paths"])
    assert "/settings/proxy-pools" in paths
    assert "/settings/proxy-pools/{pool_id}/members" in paths
    assert "/proxy-pools" not in paths


def _fail_on_nth_statement(monkeypatch, db, prefix, nth):
    """Thay fake D1: câu SQL bắt đầu bằng `prefix` lần thứ `nth` trả None (như d1_query khi D1 lỗi); IntegrityError cũng thành None."""
    calls = {"count": 0}

    async def failing_exec(stmt, **kwargs):
        sql, params = compile_sql(stmt)

        if sql.lstrip().upper().startswith(prefix):
            calls["count"] += 1

            if calls["count"] == nth:
                return None

        try:
            cursor = db.execute(sql, params)
        except sqlite3.IntegrityError:
            return None
        rows = [] if cursor.description is None else [dict(r) for r in cursor.fetchall()]
        db.commit()

        return rows

    monkeypatch.setattr(d1_store, "d1_exec", failing_exec)


def test_create_pool_rolls_back_when_member_update_fails(d1, monkeypatch):
    old_pool = _create_pool(name="Cũ")
    first = _account(account_id="1")
    second = _account(account_id="2")
    run(pool_routes.replace_proxy_pool_members(old_pool.id, ProxyPoolMembers(account_ids=[first["id"]], proxy_ids=[])))
    # UPDATE thứ 2 (gán nhóm account thứ hai trong lô) lỗi: lô gồm 2 account nằm trong 1 câu, nên cho proxy lỗi sau account.
    proxy = _proxy()
    _fail_on_nth_statement(monkeypatch, d1, "UPDATE PLATFORM_PROXIES", 1)

    with pytest.raises(UpstreamError):
        _create_pool(name="Mới", account_ids=[first["id"], second["id"]], proxy_ids=[proxy["id"]])

    # Account trở về pool cũ / không pool, pool mới bị xoá, tên được dùng lại.
    assert run(d1_accounts.get_account(first["id"]))["pool_id"] == old_pool.id
    assert run(d1_accounts.get_account(second["id"]))["pool_id"] is None
    assert [p.name for p in run(pool_routes.list_proxy_pools(None))] == ["Cũ"]


def test_create_pool_duplicate_name_race_becomes_conflict(d1, monkeypatch):
    from app.services.accounts.config_db import d1_pools

    original = d1_pools._ensure_name_free
    state = {"calls": 0}

    async def racing_check(platform, name, **kwargs):
        state["calls"] += 1

        if state["calls"] == 1:
            # Giả lập request khác chen vào ngay sau bước kiểm tra tên.
            d1.execute(
                "INSERT INTO proxy_pools (id, name, platform, note, created_at, updated_at) VALUES ('pool_x', ?, ?, NULL, 'n', 'n')",
                (name, platform),
            )
            d1.commit()

            return

        await original(platform, name, **kwargs)

    monkeypatch.setattr(d1_pools, "_ensure_name_free", racing_check)
    _fail_on_nth_statement(monkeypatch, d1, "NOPE", 1)

    with pytest.raises(ConflictError) as info:
        _create_pool(name="Trùng")

    assert info.value.error_code == "proxy_pool_name_duplicate"


def test_delete_pool_restores_members_when_delete_fails(d1, monkeypatch):
    account = _account()
    proxy = _proxy()
    pool = _create_pool(account_ids=[account["id"]], proxy_ids=[proxy["id"]])
    _fail_on_nth_statement(monkeypatch, d1, "DELETE", 1)

    with pytest.raises(UpstreamError):
        run(pool_routes.delete_proxy_pool(pool.id))

    assert run(d1_accounts.get_account(account["id"]))["pool_id"] == pool.id
    assert run(d1_accounts.get_proxy(proxy["id"]))["pool_id"] == pool.id
    assert [p.id for p in run(pool_routes.list_proxy_pools(None))] == [pool.id]


def _commit(payload):
    from app.api.routes.settings import importing

    return run(importing.import_commit(payload))


def test_import_commit_applies_validated_pool_and_strips_row_pool_id(d1):
    from app.schemas.settings import ImportCommitRequest

    pool = _create_pool(platform="facebook")
    rows = [
        {"proxy_url": "http://2.2.2.2:80", "pool_id": "pool_giả"},
        {"proxy_url": "http://3.3.3.3:80"},
    ]
    result = _commit(ImportCommitRequest(target="proxies", platform="facebook", rows=rows, pool_id=f" {pool.id} "))

    assert (result.created, result.failed, result.without_pool) == (2, 0, 0)
    assert {p["pool_id"] for p in run(d1_accounts.list_proxies("facebook"))} == {pool.id}


def test_import_commit_without_pool_ignores_row_pool_id_and_counts(d1):
    from app.schemas.settings import ImportCommitRequest

    rows = [{"proxy_url": "http://2.2.2.2:80", "pool_id": "pool_giả"}]
    result = _commit(ImportCommitRequest(target="proxies", platform="facebook", rows=rows))

    assert (result.created, result.without_pool) == (1, 1)
    assert [p["pool_id"] for p in run(d1_accounts.list_proxies("facebook"))] == [None]


def test_import_commit_rejects_wrong_platform_or_missing_pool(d1):
    from app.schemas.settings import ImportCommitRequest

    pool = _create_pool(platform="threads")
    rows = [{"proxy_url": "http://2.2.2.2:80"}]

    with pytest.raises(ValidationError):
        _commit(ImportCommitRequest(target="proxies", platform="facebook", rows=rows, pool_id=pool.id))

    with pytest.raises(NotFoundError):
        _commit(ImportCommitRequest(target="proxies", platform="facebook", rows=rows, pool_id="pool_none"))

    assert run(d1_accounts.list_proxies("facebook")) == []

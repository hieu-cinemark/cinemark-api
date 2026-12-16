"""Bản D1 của proxy_pools (database cinemark-config-db): nhóm tài khoản + proxy cùng một nền tảng.

Quy tắc: một pool thuộc đúng một nền tảng; một tài khoản / proxy thuộc tối đa một pool (cột pool_id, gán sang pool khác = chuyển);
tài khoản không có pool thì spider-hub không chạy. Mỗi câu SQL chạy nguyên tử trên D1, nhiều câu liền nhau KHÔNG nằm trong một
transaction - nên mọi kiểm tra (tồn tại, cùng nền tảng, trùng tên) làm TRƯỚC khi ghi.
Cột accounts.updated_at không bị chạm ở đây (spider-hub coi nó là "có cookie mới")."""

from __future__ import annotations

import uuid
from typing import Any

from sqlalchemy import delete, func, insert, select, update

from app.core.errors import ConflictError, NotFoundError, UpstreamError, ValidationError
from app.core.logging import get_logger
from app.repositories.d1.config.d1_store import _run, to_datetime
from app.repositories.d1.tables import platform_accounts, platform_proxies, proxy_pools
from app.services.accounts.config_db.d1_accounts import now_text

logger = get_logger(__name__)

_A = platform_accounts.c
_P = platform_proxies.c
_L = proxy_pools.c

_POOL_COLUMNS = (_L.id, _L.name, _L.platform, _L.note, _L.created_at, _L.updated_at)
# D1 giới hạn số tham số ràng buộc mỗi câu, nên cập nhật theo lô nhỏ.
_CHUNK_SIZE = 50


def _pool_row(raw: dict[str, Any]) -> dict[str, Any]:
    row = dict(raw)
    row["created_at"] = to_datetime(row.get("created_at"))
    row["updated_at"] = to_datetime(row.get("updated_at"))

    return row


def _chunks(values: list[int]) -> list[list[int]]:
    return [values[start : start + _CHUNK_SIZE] for start in range(0, len(values), _CHUNK_SIZE)]


def _unique(values: list[int]) -> list[int]:
    """Bỏ id trùng, giữ thứ tự."""
    seen: set[int] = set()
    result: list[int] = []

    for value in values:
        if value not in seen:
            seen.add(value)
            result.append(value)

    return result


async def _count_members(pool_id: str) -> tuple[int, int]:
    """Đếm `members`.

    Args:
        pool_id: Mã định danh của `pool`.
    """
    account_rows = await _run(
        select(func.count().label("n")).select_from(platform_accounts).where(_A.pool_id == pool_id)
    )
    proxy_rows = await _run(select(func.count().label("n")).select_from(platform_proxies).where(_P.pool_id == pool_id))

    return int(account_rows[0]["n"]), int(proxy_rows[0]["n"])


async def list_pools(platform: str | None = None) -> list[dict[str, Any]]:
    """Liệt kê `pools`.

    Args:
        platform: Nền tảng có dữ liệu cần xử lý (mặc định `None`).
    """
    account_count = select(func.count()).where(_A.pool_id == _L.id).correlate(proxy_pools).scalar_subquery()
    proxy_count = select(func.count()).where(_P.pool_id == _L.id).correlate(proxy_pools).scalar_subquery()
    stmt = select(*_POOL_COLUMNS, account_count.label("account_count"), proxy_count.label("proxy_count"))
    stmt = stmt.where(_L.platform == platform) if platform else stmt
    rows = await _run(stmt.order_by(_L.platform, _L.name))

    return [_pool_row(row) for row in rows]


async def get_pool(pool_id: str) -> dict[str, Any] | None:
    """Lấy `pool`.

    Args:
        pool_id: Mã định danh của `pool`.

    Returns:
        Bản ghi đã xử lý hoặc `None` khi không tạo được kết quả.
    """
    rows = await _run(select(*_POOL_COLUMNS).where(_L.id == pool_id))

    if not rows:
        return None
    row = _pool_row(rows[0])
    row["account_count"], row["proxy_count"] = await _count_members(pool_id)

    return row


async def require_pool(pool_id: str) -> dict[str, Any]:
    """Lấy cấu hình nhóm proxy hoặc báo lỗi nếu nhóm không tồn tại.

    Args:
        pool_id: Mã định danh của `pool`.
    """
    pool = await get_pool(pool_id)

    if pool is None:
        raise NotFoundError(f"Pool {pool_id} not found", error_code="proxy_pool_not_found", params={"pool_id": pool_id})

    return pool


async def ensure_pool_matches(pool_id: str, platform: str) -> None:
    """Pool phải tồn tại và cùng nền tảng với tài khoản / proxy được gán.

    Args:
        pool_id: Mã định danh của `pool`.
        platform: Nền tảng có dữ liệu cần xử lý.
    """
    pool = await require_pool(pool_id)

    if pool["platform"] != platform:
        raise ValidationError(
            f"Pool {pool_id} is for {pool['platform']}, not {platform}",
            error_code="proxy_pool_platform_mismatch",
            params={"pool_id": pool_id, "pool_platform": pool["platform"], "platform": platform},
        )


async def _ensure_name_free(platform: str, name: str, *, except_pool_id: str | None = None) -> None:
    rows = await _run(select(_L.id).where(_L.platform == platform, _L.name == name))

    for row in rows:
        if row["id"] != except_pool_id:
            raise ConflictError(
                f"Pool name {name} already exists for {platform}",
                error_code="proxy_pool_name_duplicate",
                params={"name": name, "platform": platform},
            )


async def _check_members(platform: str, account_ids: list[int], proxy_ids: list[int]) -> None:
    """Mọi id phải tồn tại và cùng nền tảng với pool; báo hết id sai trong một lỗi.

    Args:
        platform: Nền tảng có dữ liệu cần xử lý.
        account_ids: Danh sách mã định danh của tài khoản.
        proxy_ids: Danh sách mã định danh của proxy.
    """
    missing_accounts: list[int] = []
    wrong_accounts: list[int] = []
    missing_proxies: list[int] = []
    wrong_proxies: list[int] = []

    for chunk in _chunks(account_ids):
        found = {row["id"]: row["platform"] for row in await _run(select(_A.id, _A.platform).where(_A.id.in_(chunk)))}

        for account_id in chunk:
            if account_id not in found:
                missing_accounts.append(account_id)
            elif found[account_id] != platform:
                wrong_accounts.append(account_id)

    for chunk in _chunks(proxy_ids):
        found = {row["id"]: row["platform"] for row in await _run(select(_P.id, _P.platform).where(_P.id.in_(chunk)))}

        for proxy_id in chunk:
            if proxy_id not in found:
                missing_proxies.append(proxy_id)
            elif found[proxy_id] != platform:
                wrong_proxies.append(proxy_id)

    if missing_accounts or missing_proxies:
        raise NotFoundError(
            f"Members not found: accounts {missing_accounts}, proxies {missing_proxies}",
            error_code="proxy_pool_member_not_found",
            params={"account_ids": missing_accounts, "proxy_ids": missing_proxies},
        )

    if wrong_accounts or wrong_proxies:
        raise ValidationError(
            f"Members are not {platform}: accounts {wrong_accounts}, proxies {wrong_proxies}",
            error_code="proxy_pool_member_platform_mismatch",
            params={"platform": platform, "account_ids": wrong_accounts, "proxy_ids": wrong_proxies},
        )


async def _assign(pool_id: str | None, account_ids: list[int], proxy_ids: list[int]) -> None:
    """Đặt pool_id (None = gỡ) cho các dòng đã cho.

    Args:
        pool_id: Mã định danh của `pool`.
        account_ids: Danh sách mã định danh của tài khoản.
        proxy_ids: Danh sách mã định danh của proxy.
    """
    for chunk in _chunks(account_ids):
        await _run(update(platform_accounts).where(_A.id.in_(chunk)).values(pool_id=pool_id))

    for chunk in _chunks(proxy_ids):
        await _run(update(platform_proxies).where(_P.id.in_(chunk)).values(pool_id=pool_id))


async def _snapshot_pool_ids(
    account_ids: list[int], proxy_ids: list[int]
) -> tuple[dict[int, str | None], dict[int, str | None]]:
    """Ghi lại pool_id hiện tại của các thành viên để hoàn tác nếu việc gán giữa chừng bị lỗi.

    Args:
        account_ids: Danh sách mã định danh của tài khoản.
        proxy_ids: Danh sách mã định danh của proxy.
    """
    accounts: dict[int, str | None] = {}
    proxies: dict[int, str | None] = {}

    for chunk in _chunks(account_ids):
        for row in await _run(select(_A.id, _A.pool_id).where(_A.id.in_(chunk))):
            accounts[row["id"]] = row["pool_id"]

    for chunk in _chunks(proxy_ids):
        for row in await _run(select(_P.id, _P.pool_id).where(_P.id.in_(chunk))):
            proxies[row["id"]] = row["pool_id"]

    return accounts, proxies


async def _restore_pool_ids(accounts: dict[int, str | None], proxies: dict[int, str | None]) -> None:
    """Trả từng thành viên về pool cũ (gom theo pool cũ để ít câu SQL). Lỗi khi hoàn tác chỉ ghi log, không che lỗi gốc."""
    accounts_by_pool: dict[str | None, list[int]] = {}
    proxies_by_pool: dict[str | None, list[int]] = {}

    for account_id, old_pool_id in accounts.items():
        accounts_by_pool.setdefault(old_pool_id, []).append(account_id)

    for proxy_id, old_pool_id in proxies.items():
        proxies_by_pool.setdefault(old_pool_id, []).append(proxy_id)

    for old_pool_id in set(accounts_by_pool) | set(proxies_by_pool):
        try:
            await _assign(old_pool_id, accounts_by_pool.get(old_pool_id, []), proxies_by_pool.get(old_pool_id, []))
        except Exception as exc:  # noqa: BLE001 - hoàn tác theo khả năng, lỗi gốc vẫn được ném tiếp
            logger.warning("proxy_pool_restore_failed", pool_id=old_pool_id, error=exc)


async def create_pool(
    name: str, platform: str, note: str | None, account_ids: list[int], proxy_ids: list[int]
) -> dict[str, Any]:
    """Tạo pool rồi gán thành viên; gán lỗi giữa chừng thì hoàn tác (trả thành viên về pool cũ, xoá pool mới).
    Tạo trùng tên đồng thời được đổi thành ConflictError 409."""
    account_ids = _unique(account_ids)
    proxy_ids = _unique(proxy_ids)
    await _ensure_name_free(platform, name)
    await _check_members(platform, account_ids, proxy_ids)
    pool_id = f"pool_{uuid.uuid4().hex[:12]}"
    now = now_text()

    try:
        await _run(
            insert(proxy_pools).values(
                id=pool_id, name=name, platform=platform, note=note, created_at=now, updated_at=now
            )
        )
    except UpstreamError:
        # Lớp D1 chỉ trả None khi lỗi nên không phân biệt được vi phạm UNIQUE (platform, name) với lỗi mạng:
        # kiểm tra lại tên - nếu đã có (tạo trùng đồng thời) thì báo 409, còn không thì ném lại lỗi gốc.
        await _ensure_name_free(platform, name)
        raise

    previous_accounts, previous_proxies = await _snapshot_pool_ids(account_ids, proxy_ids)

    try:
        await _assign(pool_id, account_ids, proxy_ids)
    except Exception:
        # Gán thành viên lỗi giữa chừng: trả thành viên về pool cũ rồi xoá pool vừa tạo, tránh pool nửa vời.
        await _restore_pool_ids(previous_accounts, previous_proxies)

        try:
            await _run(delete(proxy_pools).where(_L.id == pool_id))
        except Exception as exc:  # noqa: BLE001 - lỗi gốc vẫn được ném tiếp
            logger.warning("proxy_pool_rollback_delete_failed", pool_id=pool_id, error=exc)
        raise

    logger.info(
        "proxy_pool_created",
        pool_id=pool_id,
        platform=platform,
        account_count=len(account_ids),
        proxy_count=len(proxy_ids),
    )

    return await require_pool(pool_id)


async def update_pool(pool_id: str, fields: dict[str, Any]) -> dict[str, Any]:
    """Cập nhật `pool`.

    Args:
        pool_id: Mã định danh của `pool`.
        fields: Các trường dữ liệu kèm theo.
    """
    pool = await require_pool(pool_id)
    values = {name: fields[name] for name in ("name", "note") if name in fields}

    if values.get("name") is None:
        values.pop("name", None)

    if not values:
        raise NotFoundError("No fields to update", error_code="no_fields_to_update")

    if "name" in values:
        await _ensure_name_free(pool["platform"], values["name"], except_pool_id=pool_id)
    await _run(update(proxy_pools).where(_L.id == pool_id).values(**values, updated_at=now_text()))

    return await require_pool(pool_id)


async def replace_members(pool_id: str, account_ids: list[int], proxy_ids: list[int]) -> dict[str, Any]:
    """Thay toàn bộ thành viên: ai vào thì được chuyển từ pool cũ sang, ai không còn trong danh sách thì pool_id = NULL.

    Args:
        pool_id: Mã định danh của `pool`.
        account_ids: Danh sách mã định danh của tài khoản.
        proxy_ids: Danh sách mã định danh của proxy.
    """
    pool = await require_pool(pool_id)
    account_ids = _unique(account_ids)
    proxy_ids = _unique(proxy_ids)
    await _check_members(pool["platform"], account_ids, proxy_ids)
    current_accounts = [row["id"] for row in await _run(select(_A.id).where(_A.pool_id == pool_id))]
    current_proxies = [row["id"] for row in await _run(select(_P.id).where(_P.pool_id == pool_id))]
    removed_accounts = [value for value in current_accounts if value not in account_ids]
    removed_proxies = [value for value in current_proxies if value not in proxy_ids]
    # Gán trước, gỡ sau: nếu D1 lỗi giữa chừng thì tối đa thừa thành viên, không có chuyện mất cả pool.
    await _assign(pool_id, account_ids, proxy_ids)
    await _assign(None, removed_accounts, removed_proxies)
    await _run(update(proxy_pools).where(_L.id == pool_id).values(updated_at=now_text()))
    logger.info(
        "proxy_pool_members_replaced",
        pool_id=pool_id,
        account_count=len(account_ids),
        proxy_count=len(proxy_ids),
        removed_accounts=len(removed_accounts),
        removed_proxies=len(removed_proxies),
    )

    return await require_pool(pool_id)


async def delete_pool(pool_id: str) -> dict[str, int]:
    """Gỡ mọi thành viên (pool_id = NULL) rồi xoá pool; trả số tài khoản / proxy bị bỏ lại không có pool.

    Args:
        pool_id: Mã định danh của `pool`.
    """
    await require_pool(pool_id)
    account_ids = [row["id"] for row in await _run(select(_A.id).where(_A.pool_id == pool_id))]
    proxy_ids = [row["id"] for row in await _run(select(_P.id).where(_P.pool_id == pool_id))]
    await _assign(None, account_ids, proxy_ids)

    try:
        await _run(delete(proxy_pools).where(_L.id == pool_id))
    except Exception:
        # D1 config không có batch nhiều câu và bảng không có khoá ngoại; xoá pool trước sẽ để lại pool_id mồ côi.
        # Cách đơn giản đúng: gỡ thành viên trước, nếu xoá pool lỗi thì gán thành viên về lại pool rồi ném lỗi gốc.
        await _assign(pool_id, account_ids, proxy_ids)
        raise
    logger.info(
        "proxy_pool_deleted",
        pool_id=pool_id,
        accounts_without_pool=len(account_ids),
        proxies_without_pool=len(proxy_ids),
    )

    return {"accounts_without_pool": len(account_ids), "proxies_without_pool": len(proxy_ids)}

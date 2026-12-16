"""Pool (nhóm tài khoản + proxy cùng nền tảng) của trang Settings: CRUD trên bảng proxy_pools ở D1 (xem
app/services/accounts/config_db/d1_pools.py). Tài khoản chỉ dùng proxy cùng pool; tài khoản không có pool thì spider-hub không chạy."""

from __future__ import annotations

from fastapi import APIRouter, Query

from app.schemas.settings.pools import (
    ProxyPoolCreate,
    ProxyPoolDeleteOut,
    ProxyPoolMembers,
    ProxyPoolOut,
    ProxyPoolUpdate,
)
from app.services.accounts.config_db import d1_pools as pools_db

router = APIRouter(tags=["settings"])


@router.get("/proxy-pools", response_model=list[ProxyPoolOut])
async def list_proxy_pools(platform: str | None = Query(default=None)) -> list[ProxyPoolOut]:
    """Liệt kê `proxy_pools`.

    Args:
        platform: Nền tảng có dữ liệu cần xử lý.
    """
    rows = await pools_db.list_pools(platform)

    return [ProxyPoolOut(**row) for row in rows]


@router.post("/proxy-pools", response_model=ProxyPoolOut)
async def create_proxy_pool(payload: ProxyPoolCreate) -> ProxyPoolOut:
    """Tạo pool và gán thành viên; tài khoản/proxy đang ở pool khác được chuyển sang pool mới.

    Args:
        payload: Dữ liệu được chuyển cho thao tác.
    """
    row = await pools_db.create_pool(
        payload.name, payload.platform, payload.note, payload.account_ids, payload.proxy_ids
    )

    return ProxyPoolOut(**row)


@router.patch("/proxy-pools/{pool_id}", response_model=ProxyPoolOut)
async def update_proxy_pool(pool_id: str, payload: ProxyPoolUpdate) -> ProxyPoolOut:
    """Cập nhật `proxy_pool`.

    Args:
        pool_id: Mã định danh của `pool`.
        payload: Dữ liệu được chuyển cho thao tác.
    """
    row = await pools_db.update_pool(pool_id, payload.model_dump(exclude_unset=True))

    return ProxyPoolOut(**row)


@router.put("/proxy-pools/{pool_id}/members", response_model=ProxyPoolOut)
async def replace_proxy_pool_members(pool_id: str, payload: ProxyPoolMembers) -> ProxyPoolOut:
    """Thay toàn bộ thành viên; ai bị bỏ khỏi danh sách được gỡ khỏi pool (pool_id = null).

    Args:
        pool_id: Mã định danh của `pool`.
        payload: Dữ liệu được chuyển cho thao tác.
    """
    row = await pools_db.replace_members(pool_id, payload.account_ids, payload.proxy_ids)

    return ProxyPoolOut(**row)


@router.delete("/proxy-pools/{pool_id}", response_model=ProxyPoolDeleteOut)
async def delete_proxy_pool(pool_id: str) -> ProxyPoolDeleteOut:
    """Xoá pool; thành viên bị gỡ (pool_id = null). Tài khoản vừa bị bỏ lại không có pool sẽ không chạy nữa.

    Args:
        pool_id: Mã định danh của `pool`.
    """
    counts = await pools_db.delete_pool(pool_id)

    return ProxyPoolDeleteOut(**counts, orphaned_accounts=counts["accounts_without_pool"])

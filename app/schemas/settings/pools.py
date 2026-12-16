"""Schema API của pool (proxy_pools): nhóm tài khoản + proxy cùng một nền tảng. Tài khoản chỉ được dùng proxy cùng pool."""

from __future__ import annotations

from datetime import datetime
from typing import Literal

from pydantic import BaseModel, Field, field_validator

# Nền tảng có tài khoản đăng nhập; một pool thuộc đúng MỘT nền tảng.
PoolPlatform = Literal["facebook", "threads", "tiktok", "youtube"]


def _clean_name(value: str) -> str:
    value = value.strip()

    if not value:
        raise ValueError("Pool name must not be blank")

    return value


# Thông tin và số liệu sử dụng của một nhóm proxy.
class ProxyPoolOut(BaseModel):
    id: str
    name: str
    platform: str
    note: str | None = None
    account_count: int = 0
    proxy_count: int = 0
    created_at: datetime
    updated_at: datetime


# Dữ liệu dùng để tạo một nhóm proxy.
class ProxyPoolCreate(BaseModel):
    name: str = Field(max_length=80)
    platform: PoolPlatform
    note: str | None = Field(default=None, max_length=500)
    # Id dòng (platform_accounts.id / platform_proxies.id) đưa vào pool; thành viên đang ở pool khác sẽ được chuyển sang.
    account_ids: list[int] = Field(default_factory=list)
    proxy_ids: list[int] = Field(default_factory=list)

    @field_validator("name")
    @classmethod
    def _name_not_blank(cls, value):
        return _clean_name(value)


# Các trường có thể chỉnh của một nhóm proxy.
class ProxyPoolUpdate(BaseModel):
    name: str | None = Field(default=None, max_length=80)
    note: str | None = Field(default=None, max_length=500)

    @field_validator("name")
    @classmethod
    def _name_not_blank(cls, value):
        if value is None:
            return None

        return _clean_name(value)


class ProxyPoolMembers(BaseModel):
    """Danh sách thành viên MỚI của pool (thay toàn bộ); ai không còn trong danh sách bị gỡ (pool_id = null)."""

    account_ids: list[int] = Field(default_factory=list)
    proxy_ids: list[int] = Field(default_factory=list)


# Kết quả của thao tác xoá nhóm proxy.
class ProxyPoolDeleteOut(BaseModel):
    ok: bool = True
    # Số tài khoản / proxy vừa bị gỡ khỏi pool; tài khoản không còn pool sẽ KHÔNG chạy cho tới khi được gán pool khác.
    accounts_without_pool: int
    # Trùng giá trị accounts_without_pool, giữ tên này cho dashboard.
    orphaned_accounts: int
    proxies_without_pool: int

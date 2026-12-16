"""Tài khoản, proxy, từ khoá lọc và nuôi phiên (schema API cài đặt)."""

from __future__ import annotations

from datetime import datetime
from typing import Any, Literal

from pydantic import BaseModel, Field, field_validator

FilterKeywordCategory = Literal["movie_relevant", "spam_offtopic"]
# Người vận hành tự đánh dấu, chỉ để phân biệt khi gán tài khoản: pool không đọc trường này. "rotating" là IP do
# nhà cung cấp đổi, "unknown" là chưa đo.
ProxyIpType = Literal["unknown", "static", "rotating"]


class AccountOut(BaseModel):
    """Một tài khoản nền tảng trả về dashboard. Các trường bí mật (mật khẩu, cookie, token, TOTP...) luôn rỗng ở đây
    (xem `masked`); giá trị thật chỉ lấy qua `GET /settings/accounts/{id}/credentials`. Các cột pool/cooldown do
    spider-hub ghi, ở đây chỉ đọc và đều cho phép null để một dòng cũ không làm cả danh sách lỗi 500."""

    id: int
    platform: str
    account_id: str
    password: str
    totp_secret: str
    cookie: str
    token: str
    email: str
    email_password: str
    enabled: bool
    created_at: datetime
    updated_at: datetime
    last_checked_at: datetime | None = None
    last_check_status: str | None = None
    # Ghi chú chẩn đoán mỗi khi tài khoản này bị tắt cứng - được xoá về null ở lần đăng nhập
    # thành công kế tiếp.
    last_check_note: str | None = None
    # Pool / circuit-breaker + ghim proxy cố định - do spider-hub ghi (services/pool.py,
    # db/accounts.py), ở đây chỉ đọc (xem config_db/d1_accounts.py, vốn
    # loại các cột này ra). pool_status là "active" | "checkpoint" (xem
    # db.record_account_outcome) - khác với last_check_status ở trên. Không bắt buộc dù cột
    # có NOT NULL DEFAULT trên D1 (xem config_db/d1_accounts.py): một dòng có từ
    # trước khi có default đó, hoặc được ghi qua đường không áp default, không được làm cả
    # danh sách tài khoản lỗi 500.
    pool_status: str | None = "active"
    cooldown_until: datetime | None = None
    consecutive_failures: int | None = 0
    last_used_at: datetime | None = None
    # Pool (nhóm tài khoản + proxy) mà tài khoản thuộc về; null = chưa có pool nên KHÔNG chạy (xem proxy_pools).
    pool_id: str | None = None
    # Client duy nhất được dùng phiên này (manual | browser | http); null = chưa khai báo, Facebook không gửi gì.
    # Tên các trường bí mật đang có giá trị. Các trường đó luôn trả về rỗng ở đây (xem
    # AccountOut.masked) - giá trị thật chỉ lấy qua GET /settings/accounts/{id}/credentials.
    secrets_set: list[str] = Field(default_factory=list)

    @classmethod
    def masked(cls, row: dict[str, Any]) -> AccountOut:
        """Che các trường thông tin xác thực trước khi trả bản ghi tài khoản.

        Args:
            row: Một bản ghi nguồn.
        """
        data = dict(row)
        # Danh sách tải bằng list_accounts(with_secrets=False) chỉ có cờ has_<trường>.
        data["secrets_set"] = [
            name for name in ACCOUNT_SECRET_FIELDS if data.pop(f"has_{name}", False) or data.get(name)
        ]

        for name in ACCOUNT_SECRET_FIELDS:
            data[name] = ""

        return cls(**data)


ACCOUNT_SECRET_FIELDS = ("password", "totp_secret", "cookie", "token", "email_password")


# Thông tin xác thực của tài khoản cho chức năng quản trị.
class AccountCredentialsOut(BaseModel):
    id: int
    password: str = ""
    totp_secret: str = ""
    # cookie không kèm mục useragent=...; UA đã giải mã nằm ở user_agent (app/services/accounts/user_agent.py).
    cookie: str = ""
    token: str = ""
    email_password: str = ""
    user_agent: str = ""


# Các trường client cung cấp khi tạo tài khoản thu thập.
class AccountCreate(BaseModel):
    platform: str
    account_id: str
    password: str = ""
    totp_secret: str = ""
    cookie: str = ""
    token: str = ""
    email: str = ""
    email_password: str = ""
    enabled: bool = True
    # UA trình duyệt đã tạo cookie (Facebook/Threads) - được ghép vào cookie dạng useragent=<base64>.
    user_agent: str = ""
    # Pool của tài khoản (phải cùng nền tảng); null = chưa có pool, tài khoản sẽ không chạy.
    pool_id: str | None = None

    @field_validator("pool_id")
    @classmethod
    def _blank_pool_is_none(cls, value):
        return _clean_pool_id(value)


class AccountSetEnabled(BaseModel):
    enabled: bool


# Các trường có thể cập nhật của tài khoản thu thập.
class AccountUpdate(BaseModel):
    account_id: str | None = None
    password: str | None = None
    totp_secret: str | None = None
    cookie: str | None = None
    token: str | None = None
    email: str | None = None
    email_password: str | None = None
    enabled: bool | None = None
    user_agent: str | None = None
    # Gửi pool_id = null để gỡ tài khoản khỏi pool; không gửi trường này thì giữ nguyên.
    pool_id: str | None = None

    @field_validator("pool_id")
    @classmethod
    def _blank_pool_is_none(cls, value):
        return _clean_pool_id(value)


# Thông tin proxy trả về từ API cài đặt.
class ProxyOut(BaseModel):
    id: int
    platform: str
    proxy_url: str
    username: str
    password: str
    login_use_proxy: bool
    ip_type: ProxyIpType = "unknown"
    enabled: bool
    created_at: datetime
    updated_at: datetime
    # Pool / circuit-breaker - do spider-hub ghi (db/proxies.py), ở đây chỉ đọc.
    # pool_status là "active" | "degraded". Không bắt buộc vì cùng lý do chưa migrate/chịu
    # được NULL như AccountOut ở trên.
    pool_status: str | None = "active"
    cooldown_until: datetime | None = None
    consecutive_failures: int | None = 0
    last_used_at: datetime | None = None
    # Nguồn proxy sở hữu dòng này (NULL = nhập tay/tĩnh) - xem
    # config_db.d1_accounts.list_proxies. Trước đó không có quan hệ này, code đoán chủ
    # quan bằng cách so proxy_url với token của từng gói.
    provider_key: str | None = None
    # Mã riêng của cổng này trong hệ thống nhà cung cấp - điền vào placeholder {ref} của
    # link reset (vd proxy_id của webtui).
    provider_ref: str | None = None
    # Lần nguồn đó được gọi gần nhất + kết quả ("ok" / "error: ...").
    provider_last_used_at: datetime | None = None
    provider_last_status: str | None = None
    # Pool mà proxy thuộc về; null = chưa thuộc pool nào nên không tài khoản nào dùng được.
    pool_id: str | None = None


def _clean_proxy_credential(value: str | None, field: str) -> str | None:
    """Bỏ khoảng trắng đầu/cuối; username không được chứa ":" (Basic auth tách user:pass ở dấu ":" đầu tiên). 16/11/2026
    proxy TikTok lưu username "leokelly130:" do tách sai dòng host:port:user:pass -> proxy trả 407 cả buổi."""

    if value is None:
        return None
    value = value.strip()

    if field == "username" and ":" in value:
        raise ValueError("Proxy username must not contain ':' - check how host:port:user:pass is split")

    return value


def _clean_pool_id(value: str | None) -> str | None:
    """Chuỗi rỗng / toàn khoảng trắng coi như không có pool."""

    if value is None:
        return None
    value = value.strip()

    if not value:
        return None

    return value


# Dữ liệu đầu vào để thêm proxy.
class ProxyCreate(BaseModel):
    platform: str = "all"
    proxy_url: str
    username: str = ""
    password: str = ""
    login_use_proxy: bool = False
    ip_type: ProxyIpType = "unknown"
    enabled: bool = True
    # Nguồn proxy sở hữu dòng này (NULL = nhập tay/tĩnh).
    provider_key: str | None = Field(default=None, max_length=64)
    # Mã riêng của cổng trong hệ thống nhà cung cấp (placeholder {ref} của link reset).
    provider_ref: str | None = Field(default=None, max_length=200)
    # Pool của proxy (phải cùng nền tảng); null = chưa thuộc pool nào.
    pool_id: str | None = None

    @field_validator("username", "password")
    @classmethod
    def _clean_credentials(cls, value, info):
        return _clean_proxy_credential(value, info.field_name)

    @field_validator("pool_id")
    @classmethod
    def _blank_pool_is_none(cls, value):
        return _clean_pool_id(value)


# Các trường có thể cập nhật của proxy.
class ProxyUpdate(BaseModel):
    platform: str | None = None
    proxy_url: str | None = None
    username: str | None = None
    password: str | None = None
    login_use_proxy: bool | None = None
    ip_type: ProxyIpType | None = None
    enabled: bool | None = None
    provider_key: str | None = Field(default=None, max_length=64)
    provider_ref: str | None = Field(default=None, max_length=200)
    # Gửi pool_id = null để gỡ proxy khỏi pool; không gửi trường này thì giữ nguyên.
    pool_id: str | None = None

    @field_validator("username", "password")
    @classmethod
    def _clean_credentials(cls, value, info):
        return _clean_proxy_credential(value, info.field_name)

    @field_validator("pool_id")
    @classmethod
    def _blank_pool_is_none(cls, value):
        return _clean_pool_id(value)


# Bản ghi từ khoá lọc và cấu hình liên quan.
class FilterKeywordOut(BaseModel):
    id: int
    keyword: str
    category: FilterKeywordCategory
    enabled: bool
    created_at: datetime
    updated_at: datetime


class FilterKeywordCreate(BaseModel):
    keyword: str
    category: FilterKeywordCategory
    enabled: bool = True


class FilterKeywordUpdate(BaseModel):
    keyword: str | None = None
    category: FilterKeywordCategory | None = None
    enabled: bool | None = None


class NurtureRequest(BaseModel):
    platform: Literal["threads", "all"] = "all"
    account_id: int | None = None
    visits: int = Field(default=3, ge=0, le=8)


class NurtureResponse(BaseModel):
    ok: bool
    queued: int


# Mã TOTP hiện tại cùng thông tin thời gian hiệu lực.
class TotpCodeResponse(BaseModel):
    # Mã 6 chữ số hiện tại, tính từ totp_secret đã lưu của chính tài khoản - đúng phép
    # tính mà mọi app authenticator làm. Hiển thị cho người tự hoàn tất đăng nhập *bằng
    # tay* (khi đăng nhập tự động của spider-hub không qua được) - endpoint này không bao
    # giờ tự gõ mã vào đâu cả.
    code: str
    expires_in_seconds: int

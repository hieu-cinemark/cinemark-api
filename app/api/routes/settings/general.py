"""Trang Settings của dashboard: CRUD trên các bảng platform_accounts /
platform_proxies ở D1 (xem app/services/accounts/config_db/) - chính là các
bảng mà spider-hub đọc để lấy thông tin đăng nhập và cấu hình proxy. Chỗ khác chỉ
đọc; đây là nơi duy nhất ghi vào các bảng đó."""

from __future__ import annotations

import binascii
import re
import time
from typing import Any

from fastapi import APIRouter, Query
from pyotp import TOTP

from app.api.routes.settings.cookies import record_cookie_saved, refuse_bad_cookie, with_user_agent
from app.clients.databases.redis import REDIS_KEY_PREFIX, get_redis_client
from app.clients.utils.kafka import publish_nurture_request, publish_tiktok_identity_reset
from app.core.constants import MANUAL_NURTURE_PLATFORMS as _NURTURE_PLATFORMS
from app.core.constants import META_PLATFORMS
from app.core.errors import ConflictError, NotFoundError, UpstreamError, ValidationError
from app.core.logging import get_logger
from app.repositories.d1.config import d1_accounts as accounts_db
from app.repositories.d1.config import d1_ops as config_ops
from app.repositories.d1.config import d1_pools as pools_db
from app.repositories.d1.config import d1_store
from app.schemas.settings import (
    ACCOUNT_SECRET_FIELDS,
    AccountCreate,
    AccountCredentialsOut,
    AccountOut,
    AccountSetEnabled,
    AccountUpdate,
    CommentScheduleOut,
    CommentScheduleUpdate,
    CrawlScheduleOut,
    CrawlScheduleUpdate,
    FilterKeywordCreate,
    FilterKeywordOut,
    FilterKeywordUpdate,
    NurtureRequest,
    NurtureResponse,
    ProxyCreate,
    ProxyOut,
    ProxyProviderOut,
    ProxyProviderUpdate,
    ProxySettings,
    ProxySettingsOut,
    ProxySettingWarning,
    ProxyUpdate,
    TotpCodeResponse,
    parse_run_times,
)
from app.services.accounts import public_proxy_check
from app.services.accounts.account_health import evaluate_account_health
from app.services.accounts.config_db import proxy_settings as proxy_settings_db
from app.services.accounts.platform_token import account_key as _account_key
from app.services.accounts.user_agent import merge_user_agent, split_user_agent

logger = get_logger(__name__)
router = APIRouter(prefix="/settings", tags=["settings"])


@router.get("/accounts", response_model=list[AccountOut])
async def list_accounts(platform: str | None = Query(default=None)) -> list[AccountOut]:
    """Liệt kê các tài khoản.

    Args:
        platform: Nền tảng có dữ liệu cần xử lý.
    """
    rows = await accounts_db.list_accounts(platform, with_secrets=False)

    return [AccountOut.masked(row) for row in rows]


@router.post("/accounts", response_model=AccountOut)
async def create_account(payload: AccountCreate) -> AccountOut:
    """Tạo tài khoản.

    Args:
        payload: Dữ liệu được chuyển cho thao tác.
    """
    fields = with_user_agent(payload.model_dump())
    refuse_bad_cookie(fields["platform"], fields["account_id"], fields.get("cookie") or "")

    if fields.get("pool_id"):
        await pools_db.ensure_pool_matches(fields["pool_id"], fields["platform"])
    row = await accounts_db.create_account(fields)
    await record_cookie_saved(row)

    return AccountOut.masked(row)


@router.patch("/accounts/{account_id}", response_model=AccountOut)
async def update_account(account_id: int, payload: AccountUpdate) -> AccountOut:
    """Cập nhật thông tin tài khoản cào; chuỗi rỗng ở các trường bí mật nghĩa là giữ nguyên giá trị cũ.

    Args:
        account_id: Mã định danh tài khoản.
        payload: Dữ liệu được chuyển cho thao tác.
    """
    changes = payload.model_dump(exclude_unset=True)
    # Danh sách tài khoản không còn trả giá trị bí mật (AccountOut.masked), nên form sửa
    # trên dashboard nhận về chuỗi rỗng - chuỗi rỗng ở đây nghĩa là "giữ nguyên", không
    # phải "xoá", để một lần lưu không vô tình xoá mật khẩu/cookie đang có.
    for name in ACCOUNT_SECRET_FIELDS:
        if changes.get(name) == "":
            changes.pop(name)
    # Ô User-Agent: trống = giữ nguyên (như các ô bí mật); có giá trị thì ghép vào cookie mới gửi lên, hoặc cookie
    # đang lưu. Form sửa nhận cookie đã tách UA (get_account_credentials), nên cookie mới gửi lên mà không kèm UA thì
    # giữ UA đang lưu.
    user_agent = (changes.pop("user_agent", None) or "").strip()

    if changes.get("pool_id"):
        pool_account = await accounts_db.get_account(account_id)

        if pool_account is None:
            raise NotFoundError(
                f"Account {account_id} not found.", error_code="account_not_found", params={"account_id": account_id}
            )
        await pools_db.ensure_pool_matches(changes["pool_id"], pool_account["platform"])

    if user_agent or "cookie" in changes:
        current = await accounts_db.get_account(account_id)

        if current is None:
            raise NotFoundError(
                f"Account {account_id} not found.", error_code="account_not_found", params={"account_id": account_id}
            )
        stored_cookie = current.get("cookie") or ""
        cookie = changes.get("cookie", stored_cookie)
        user_agent = user_agent or split_user_agent(cookie)[1] or split_user_agent(stored_cookie)[1]

        if user_agent:
            changes["cookie"] = merge_user_agent(cookie, user_agent)
        # Lưu lại đúng cookie cũ không phải cookie mới: không được làm spider-hub tưởng phiên đã được cứu.
        if changes.get("cookie") == stored_cookie:
            changes.pop("cookie")
        elif "cookie" in changes:
            refuse_bad_cookie(current["platform"], current["account_id"], changes["cookie"])

    if not changes:
        row = await accounts_db.get_account(account_id)

        if row is None:
            raise NotFoundError(
                f"Account {account_id} not found.", error_code="account_not_found", params={"account_id": account_id}
            )

        return AccountOut.masked(row)
    row = await accounts_db.update_account(account_id, changes)

    if "cookie" in changes:
        await record_cookie_saved(row)

    return AccountOut.masked(row)


@router.get("/accounts/{account_id}/credentials", response_model=AccountCredentialsOut)
async def get_account_credentials(account_id: int) -> AccountCredentialsOut:
    """Lấy `account_credentials`.

    Args:
        account_id: Mã định danh tài khoản.
    """
    row = await accounts_db.get_account(account_id)

    if row is None:
        raise NotFoundError(
            f"Account {account_id} not found.", error_code="account_not_found", params={"account_id": account_id}
        )
    logger.info("account_credentials_viewed", account_id=account_id)
    secrets = {name: row.get(name) or "" for name in ACCOUNT_SECRET_FIELDS}
    secrets["cookie"], user_agent = split_user_agent(secrets["cookie"])

    return AccountCredentialsOut(id=row["id"], user_agent=user_agent, **secrets)


# Key Redis của spider-hub gắn theo từng tài khoản (constants/facebook.py, constants/threads.py) - xoá cùng tài khoản.
_ACCOUNT_REDIS_KEYS = ("session_cache", "storage_state", "comments_query", "replies_query", "adaptive_interval")


@router.delete("/accounts/{account_id}")
async def delete_account(account_id: int) -> dict[str, bool]:
    """Xoá tài khoản.

    Args:
        account_id: Mã định danh tài khoản.
    """
    account = await accounts_db.get_account(account_id)
    await accounts_db.delete_account(account_id)

    if account is not None and account.get("platform") in META_PLATFORMS:
        # Không dọn thì session cache + con trỏ active_account của tài khoản đã xoá vẫn còn: token-status vẫn báo tài
        # khoản đó và crawler vẫn dùng tiếp session của nó.
        platform, key = account["platform"], _account_key(account).strip().lower()
        client = get_redis_client()
        await client.delete(*(f"{REDIS_KEY_PREFIX}{platform}:{name}:{key}" for name in _ACCOUNT_REDIS_KEYS))
        active_key = f"{REDIS_KEY_PREFIX}{platform}:active_account"

        if str((await client.get(active_key)) or "").strip('"').strip().lower() == key:
            await client.delete(active_key)
        logger.info("account_deleted_sessions_purged", platform=platform, account=key)

    return {"ok": True}


@router.post("/accounts/nurture", response_model=NurtureResponse)
async def nurture_accounts(payload: NurtureRequest) -> NurtureResponse:
    """Xếp hàng một lượt lướt bảng tin Threads bằng phiên đã lưu, không tự đăng nhập.
    Facebook không còn luồng nuôi; chỉ cần bật account và lịch crawl.

    Args:
        payload: Dữ liệu được chuyển cho thao tác.
    """
    targets: list[tuple[str, str | None]] = []

    if payload.account_id is not None:
        account = await accounts_db.get_account(payload.account_id)

        if account is None:
            raise NotFoundError(
                f"Account {payload.account_id} not found",
                error_code="account_not_found",
                params={"account_id": payload.account_id},
            )
        platform = account["platform"]

        if platform not in _NURTURE_PLATFORMS:
            raise ValidationError(
                "Session warm-up is only supported for Threads accounts", error_code="warmup_threads_only"
            )
        needle = _account_key(account)
        targets.append((platform, needle))
    else:
        platforms = _NURTURE_PLATFORMS if payload.platform == "all" else (payload.platform,)
        targets.extend((platform, None) for platform in platforms)

    queued = 0

    for platform, account_key in targets:
        ok = await publish_nurture_request(
            platform,
            account_key,
            visits=payload.visits,
        )

        if ok:
            queued += 1

    if queued == 0:
        raise UpstreamError("Could not queue session warm-up", error_code="warmup_queue_failed")

    return NurtureResponse(ok=True, queued=queued)


@router.post("/accounts/{account_id}/check", response_model=AccountOut)
async def check_account(account_id: int) -> AccountOut:
    """Kiểm tra sức khoẻ thụ động - đọc các tín hiệu spider-hub vốn đã duy trì (bộ đếm bị
    chặn trong Redis, cache session) thay vì gửi request mới tới nền tảng. Xem
    app/services/accounts/account_health.py.

    Args:
        account_id: Mã định danh tài khoản.
    """
    account = await accounts_db.get_account(account_id)

    if account is None:
        raise NotFoundError(
            f"Account {account_id} not found", error_code="account_not_found", params={"account_id": account_id}
        )
    status = await evaluate_account_health(account)
    row = await accounts_db.update_account_check_result(account_id, status=status)

    return AccountOut.masked(row)


@router.post("/accounts/{account_id}/totp-code", response_model=TotpCodeResponse)
async def get_totp_code(account_id: int) -> TotpCodeResponse:
    """Mã 2FA 6 chữ số hiện tại của tài khoản này, tính từ totp_secret đã lưu của nó -
    đúng phép tính mà một app authenticator làm. Dành cho người đang tự đăng nhập *bằng
    tay* khi việc đăng nhập tự động không qua được - họ vẫn đọc mã rồi tự gõ, endpoint
    này chỉ đỡ cho họ phải chạy `pyotp.TOTP(secret).now()` trong terminal.

    Args:
        account_id: Mã định danh tài khoản.
    """
    account = await accounts_db.get_account(account_id)

    if account is None:
        raise NotFoundError(
            f"Account {account_id} not found", error_code="account_not_found", params={"account_id": account_id}
        )
    # App/người bán thường cho secret dạng "ABCD EFGH ...", pyotp từ chối khoảng trắng.
    secret = "".join((account.get("totp_secret") or "").split())

    if not secret:
        raise ValidationError(
            f"Account {account_id} has no 2FA secret configured",
            error_code="account_totp_missing",
            params={"account_id": account_id},
        )
    totp = TOTP(secret)
    expires_in = totp.interval - (int(time.time()) % totp.interval)

    try:
        code = totp.now()
    except (binascii.Error, ValueError) as exc:
        raise ValidationError(
            f"Account {account_id} has an invalid 2FA secret",
            error_code="account_totp_invalid",
            params={"account_id": account_id},
        ) from exc

    return TotpCodeResponse(code=code, expires_in_seconds=expires_in)


@router.post("/accounts/{account_id}/enabled", response_model=AccountOut)
async def set_account_enabled(account_id: int, payload: AccountSetEnabled) -> AccountOut:
    """Nút bật/tắt tài khoản trên dashboard - bật lại cũng gỡ checkpoint/cooldown (xem
    config_db/accounts.set_account_enabled).

    Args:
        account_id: Mã định danh tài khoản.
        payload: Dữ liệu được chuyển cho thao tác.
    """
    row = await accounts_db.set_account_enabled(account_id, payload.enabled)
    await accounts_db.record_account_event(row, "account_enabled" if payload.enabled else "account_switched_off")

    return AccountOut.masked(row)


@router.post("/accounts/{account_id}/reset-cookies")
async def reset_tiktok_cookies(account_id: int) -> dict[str, bool]:
    """Kích hoạt việc lấy lại danh tính TikTok (device_id/odinId) chạy headless của
    spider-hub cho đúng một dòng tài khoản này - xem publish_tiktok_identity_reset
    trong app/clients/kafka.py. Chỉ dành cho TikTok: Facebook/Threads dùng các route
    token_refresh cho cả nền tảng (xem app/api/routes/token_refresh.py), chạy lại luồng
    bootstrap trình duyệt bằng mật khẩu/2FA của riêng chúng thay vì nhắm một dòng.

    Args:
        account_id: Mã định danh tài khoản.
    """
    account = await accounts_db.get_account(account_id)

    if account is None:
        raise NotFoundError(
            f"Account {account_id} not found", error_code="account_not_found", params={"account_id": account_id}
        )

    if account["platform"] != "tiktok":
        raise ValidationError(
            "Cookie reset is only supported for tiktok accounts", error_code="cookie_reset_tiktok_only"
        )
    ok = await publish_tiktok_identity_reset(account_id)

    return {"ok": ok}


@router.get("/proxies", response_model=list[ProxyOut])
async def list_proxies(platform: str | None = Query(default=None)) -> list[ProxyOut]:
    """Liệt kê `proxies`.

    Args:
        platform: Nền tảng có dữ liệu cần xử lý.
    """
    rows = await accounts_db.list_proxies(platform)

    return [ProxyOut(**row) for row in rows]


@router.post("/proxies", response_model=ProxyOut)
async def create_proxy(payload: ProxyCreate) -> ProxyOut:
    """Tạo proxy.

    Args:
        payload: Dữ liệu được chuyển cho thao tác.
    """
    fields = payload.model_dump()

    if fields.get("pool_id"):
        await pools_db.ensure_pool_matches(fields["pool_id"], fields["platform"])
    row = await accounts_db.create_proxy(fields)

    return ProxyOut(**row)


@router.patch("/proxies/{proxy_id}", response_model=ProxyOut)
async def update_proxy(proxy_id: int, payload: ProxyUpdate) -> ProxyOut:
    """Cập nhật proxy.

    Args:
        proxy_id: Mã định danh proxy.
        payload: Dữ liệu được chuyển cho thao tác.
    """
    changes = payload.model_dump(exclude_unset=True)

    if "pool_id" in changes or "platform" in changes:
        current = await accounts_db.get_proxy(proxy_id)

        if current is None:
            raise NotFoundError(
                f"Proxy {proxy_id} not found", error_code="proxy_not_found", params={"proxy_id": proxy_id}
            )
        new_platform = changes.get("platform") or current["platform"]

        if changes.get("pool_id"):
            await pools_db.ensure_pool_matches(changes["pool_id"], new_platform)
        elif "pool_id" not in changes and current.get("pool_id") and new_platform != current["platform"]:
            # Đổi nền tảng mà pool cũ thuộc nền tảng khác: gỡ proxy khỏi pool để không lệch quy tắc "cùng nền tảng".
            changes["pool_id"] = None
    row = await accounts_db.update_proxy(proxy_id, changes)

    return ProxyOut(**row)


@router.delete("/proxies/{proxy_id}")
async def delete_proxy(proxy_id: int) -> dict[str, bool]:
    """Xoá proxy.

    Args:
        proxy_id: Mã định danh proxy.
    """
    # Proxy còn được cài đặt proxy công khai trỏ tới thì từ chối (409) - xoá sẽ làm spider-hub giữ hàng đợi bình luận mà không ai biết.
    keys = await public_proxy_check.settings_referencing(proxy_id)

    if keys:
        raise ConflictError(
            f"Proxy {proxy_id} is still referenced by proxy settings: {', '.join(keys)}",
            error_code="proxy_in_use_by_settings",
            params={"proxy_id": proxy_id, "keys": ", ".join(keys)},
        )
    await accounts_db.delete_proxy(proxy_id)

    return {"ok": True}


async def _proxy_settings_out(row: dict) -> ProxySettingsOut:
    settings = row.get("settings") if isinstance(row.get("settings"), dict) else {}
    merged = proxy_settings_db.merge_proxy_settings(settings)

    try:
        problems = await public_proxy_check.current_problems(settings)
    except Exception as exc:  # noqa: BLE001 - không đọc được danh sách proxy thì vẫn trả cài đặt, chỉ thiếu cảnh báo
        logger.warning("public_proxy_check_failed", error=exc)
        problems = []

    return ProxySettingsOut(
        values=ProxySettings(**merged),
        defaults=ProxySettings(),
        updated_at=row.get("updated_at"),
        warnings=[ProxySettingWarning(**problem) for problem in problems],
    )


@router.get("/proxy", response_model=ProxySettingsOut)
async def get_proxy_settings() -> ProxySettingsOut:
    """Các tham số tinh chỉnh hành vi proxy mà spider-hub đọc (ghim proxy, cooldown, health
    check, nhịp gọi API của nhà cung cấp, backoff khi xếp hàng lại, số lần thử danh tính
    synthetic của TikTok)."""

    return await _proxy_settings_out(await proxy_settings_db.get_proxy_settings())


@router.put("/proxy", response_model=ProxySettingsOut)
async def set_proxy_settings(payload: ProxySettings) -> ProxySettingsOut:
    """Đặt `proxy_settings`.

    Args:
        payload: Dữ liệu được chuyển cho thao tác.
    """
    if payload.cooldown_base_minutes > payload.cooldown_max_minutes:
        raise ValidationError(
            "cooldown_base_minutes must not exceed cooldown_max_minutes", error_code="cooldown_range_invalid"
        )

    if payload.exhausted_backoff_base_seconds > payload.exhausted_backoff_max_seconds:
        raise ValidationError(
            "exhausted_backoff_base_seconds must not exceed exhausted_backoff_max_seconds",
            error_code="backoff_range_invalid",
        )
    # Proxy công khai phải tồn tại và không dùng chung địa chỉ với proxy facebook/threads (chỉ xét khoá vừa đổi).
    problems = await public_proxy_check.problems_for_new_settings(payload.model_dump())

    if problems:
        raise ValidationError(
            "Invalid public proxy: " + ", ".join(f"{p['key']}=#{p['proxy_id']} ({p['code']})" for p in problems),
            error_code="proxy_settings_public_proxy_invalid",
            params={"problems": ", ".join(f"{p['key']}=#{p['proxy_id']} ({p['code']})" for p in problems)},
        )
    row = await d1_store.upsert_proxy_settings(payload.model_dump())
    logger.info("proxy_settings_updated", **payload.model_dump())

    return await _proxy_settings_out(row)


def _proxy_provider_out(row: dict) -> ProxyProviderOut:
    return ProxyProviderOut(
        key=row["key"],
        api_url=row.get("api_url") or "",
        token_set=bool(row.get("token")),
        proxy_count=int(row.get("proxy_count") or 0),
        updated_at=row.get("updated_at"),
        last_used_at=row.get("last_used_at"),
        last_status=row.get("last_status"),
    )


@router.get("/proxy/providers", response_model=list[ProxyProviderOut])
async def list_proxy_providers() -> list[ProxyProviderOut]:
    """Các nguồn proxy của nhà cung cấp (dòng proxy_providers) - nơi duy nhất
    spider-hub đọc key của nhà cung cấp. Không bao giờ trả về key, chỉ cho biết đã
    lưu key hay chưa."""

    return [_proxy_provider_out(row) for row in await accounts_db.list_proxy_providers()]


@router.put("/proxy/providers/{key}", response_model=ProxyProviderOut)
async def set_proxy_provider(key: str, payload: ProxyProviderUpdate) -> ProxyProviderOut:
    """Upsert - có thể thêm nguồn proxy mới từ đây. Bỏ trống hoặc không gửi key thì
    giữ nguyên key đã lưu.

    Mỗi nguồn chỉ gồm 1 link reset + 1 key: link reset được gọi để xoay IP của cổng
    đã ghim, key đi trong placeholder {token}."""

    if not re.fullmatch(r"[a-z0-9_]{1,64}", key):
        raise ValidationError("provider key must be 1-64 chars of a-z, 0-9, _", error_code="provider_key_invalid")
    token = payload.token.strip() if payload.token and payload.token.strip() else None
    row = await accounts_db.upsert_proxy_provider(key, api_url=payload.api_url.strip(), token=token)
    logger.info("proxy_provider_updated", key=key, api_url=payload.api_url.strip(), token_changed=token is not None)

    return _proxy_provider_out(row)


@router.delete("/proxy/providers/{key}")
async def delete_proxy_provider(key: str) -> dict[str, bool]:
    """Xoá nguồn proxy. Nguồn đang được dùng (có dòng platform_proxies trỏ tới, hoặc là
    nguồn của tiktok_synthetic_provider) thì bị từ chối - xoá nó sẽ để những proxy đó mồ
    côi mà không ai hỏi."""
    await proxy_settings_db.delete_proxy_provider(key)
    logger.info("proxy_provider_deleted", key=key)

    return {"ok": True}


@router.get("/filter-keywords", response_model=list[FilterKeywordOut])
async def list_filter_keywords(category: str | None = Query(default=None)) -> list[FilterKeywordOut]:
    """Liệt kê `filter_keywords`."""
    rows = await config_ops.list_filter_keywords(category)

    return [FilterKeywordOut(**row) for row in rows]


@router.post("/filter-keywords", response_model=FilterKeywordOut)
async def create_filter_keyword(payload: FilterKeywordCreate) -> FilterKeywordOut:
    """Tạo `filter_keyword`.

    Args:
        payload: Dữ liệu được chuyển cho thao tác.
    """
    row = await config_ops.create_filter_keyword(payload.model_dump())

    return FilterKeywordOut(**row)


@router.patch("/filter-keywords/{keyword_id}", response_model=FilterKeywordOut)
async def update_filter_keyword(keyword_id: int, payload: FilterKeywordUpdate) -> FilterKeywordOut:
    """Cập nhật `filter_keyword`.

    Args:
        keyword_id: Mã định danh từ khoá.
        payload: Dữ liệu được chuyển cho thao tác.
    """
    row = await config_ops.update_filter_keyword(keyword_id, payload.model_dump(exclude_unset=True))

    return FilterKeywordOut(**row)


@router.delete("/filter-keywords/{keyword_id}")
async def delete_filter_keyword(keyword_id: int) -> dict[str, bool]:
    """Xoá `filter_keyword`.

    Args:
        keyword_id: Mã định danh từ khoá.
    """
    await config_ops.delete_filter_keyword(keyword_id)

    return {"ok": True}


@router.get("/crawl-schedule", response_model=list[CrawlScheduleOut])
async def list_crawl_schedule() -> list[CrawlScheduleOut]:
    """Liệt kê `crawl_schedule`."""
    rows = await config_ops.list_crawl_schedules()

    return [_crawl_schedule_out(row) for row in rows]


def _crawl_schedule_out(row: dict[str, Any]) -> CrawlScheduleOut:
    """Thu thập `schedule_out`.

    Args:
        row: Một bản ghi nguồn.
    """
    times = parse_run_times(row["run_time"]) or ["07:00"]

    return CrawlScheduleOut(**{**row, "run_time": times[0], "run_times": times})


@router.put("/crawl-schedule/{platform}", response_model=CrawlScheduleOut)
async def set_crawl_schedule(platform: str, payload: CrawlScheduleUpdate) -> CrawlScheduleOut:
    """Upsert - một nền tảng chưa có dòng nào cho tới khi lịch của nó được lưu lần đầu (xem
    app/workers/scheduler/, chỗ đó chỉ bỏ qua nền tảng chưa có dòng chứ không coi đó
    là "mỗi nửa đêm" hay một mặc định ngầm nào khác).

    Args:
        platform: Nền tảng có dữ liệu cần xử lý.
        payload: Dữ liệu được chuyển cho thao tác.
    """
    row = await config_ops.upsert_crawl_schedule(
        platform,
        run_time=",".join(payload.run_times or []),
        enabled=payload.enabled,
        nurture_before=payload.nurture_before and platform != "facebook",
        nurture_after=payload.nurture_after and platform != "facebook",
    )

    return _crawl_schedule_out(row)


@router.get("/comment-schedule", response_model=list[CommentScheduleOut])
async def list_comment_schedule() -> list[CommentScheduleOut]:
    """Liệt kê `comment_schedule`."""
    rows = await config_ops.list_comment_crawl_schedules()

    return [CommentScheduleOut(**row) for row in rows]


@router.put("/comment-schedule/{platform}", response_model=CommentScheduleOut)
async def set_comment_schedule(platform: str, payload: CommentScheduleUpdate) -> CommentScheduleOut:
    """Upsert - một nền tảng chưa có dòng ở đây cho tới khi lượt quét comment của nó được
    lưu lần đầu, giống /crawl-schedule/{platform} phía trên.

    Args:
        platform: Nền tảng có dữ liệu cần xử lý.
        payload: Dữ liệu được chuyển cho thao tác.
    """
    row = await config_ops.upsert_comment_crawl_schedule(
        platform, run_time=payload.run_time, enabled=payload.enabled, top_n=payload.top_n
    )

    return CommentScheduleOut(**row)


# Dọn bài không liên quan (app/services/relevance/cleanup.py)
# Cùng dạng với /settings/proxy: giá trị đã lưu được trộn lên trên mặc định của
# schema, nên một dòng có từ trước khi thêm trường mới (hoặc thiếu key) chỉ nhận giá
# trị mặc định cho key đó thay vì làm trang lỗi 500.

# Cấu hình Omar API (dev.omar-thing.site)
# Toggle dùng Omar API thay vì spider-hub cho crawl video/hashtag TikTok.
